// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

//! Scalar facts ABOUT a document: `JSON_VALID`, `JSON_TYPE`, `JSON_LENGTH`,
//! `JSON_KEYS`. (`JSON_SUM_CRC32` converts each element to a typed ARRAY
//! element first, which `crate::cast::eval_json_sum_crc32` owns.)
//!
//! Mirrors `builtinJSON{Valid*,Type,Length,Keys,Keys2Args}Sig` in
//! `pkg/expression/builtin_json.go` and `BinaryJSON.Type` /
//! `GetElemCount` in `pkg/types/json_binary_functions.go`.
//!
//! `JSON_VALID` is the odd one and deliberately so: Go resolves it to one of
//! THREE signatures at plan-build time from the argument's EvalType, and the
//! `Others` signature answers 0 without ever looking at the value. Every
//! other function here demands a real document and raises rather than
//! guessing. `JSON_DEPTH` and the storage sizes live in [`super::document`]
//! because they read BinaryJSON's encoded layout, not its value.

use tidb_go_jsonschema::{JsonSchema, ParseError, RuntimeError};

use super::value::parse_json_document_argument;
use crate::builtin_ext::BuiltinFuncCache;
use crate::expression::{ConstLevel, Expression};
use crate::{Columns, Datum, EvalError, JsonError};
use tidb_chunk::row::Row;

/// Per-signature cache and lazy evaluator for `JSON_SCHEMA_VALID`.
///
/// Clone deliberately starts empty, matching Go's
/// `builtinJSONSchemaValidSig.Clone`. The cache is keyed by the statement
/// context and admits `ConstOnlyInContext`, matching Go's
/// `builtinFuncCache[jsonschema.Schema]` consumer.
#[derive(Debug, Default)]
pub(crate) struct JsonSchemaCache(BuiltinFuncCache<Option<JsonSchema>>);

impl Clone for JsonSchemaCache {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl JsonSchemaCache {
    pub(crate) fn eval(
        &self,
        args: &[Expression],
        ctx: &dyn Columns,
        row: Row<'_>,
    ) -> Result<Datum, EvalError> {
        let [schema_arg, document_arg] = args else {
            return Err(EvalError::WrongParameterCount("json_schema_valid"));
        };
        let schema_value = schema_arg.eval_arg(ctx, row)?;
        if schema_value.is_null() {
            return Ok(Datum::Null);
        }

        if schema_arg.const_level() >= ConstLevel::ONLY_IN_CONTEXT {
            let schema = self
                .0
                .get_or_init_cache(ctx.context_id(), || {
                    let mut disabled = false;
                    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/expression/jsonSchemaValidDisableCacheRefresh", |_| {
                        disabled = true;
                    });
                    if disabled {
                        return Err(EvalError::Raw("Cache refresh disabled by failpoint".to_owned()));
                    }
                    prepare_json_schema(&schema_value)
                })?;
            let Some(schema) = schema.as_ref().as_ref() else {
                return Ok(Datum::Null);
            };
            return validate_json_schema(schema, &document_arg.eval_arg(ctx, row)?);
        }

        let schema = prepare_json_schema(&schema_value)?;
        let Some(schema) = schema.as_ref() else {
            return Ok(Datum::Null);
        };
        validate_json_schema(schema, &document_arg.eval_arg(ctx, row)?)
    }
}

/// Parses the schema argument. External references are only read when a
/// document reaches them, so a NULL document reads none.
fn prepare_json_schema(value: &Datum) -> Result<Option<JsonSchema>, EvalError> {
    let Some(schema) = parse_json_document_argument(value)? else {
        return Ok(None);
    };
    JsonSchema::parse(&schema).map(Some).map_err(|error| {
        EvalError::Json(JsonError::InvalidJsonType {
            argument: 1,
            function: "json_schema_valid",
            required: match error {
                ParseError::Type(_) => "object".to_owned(),
                ParseError::Keyword(text) => text,
            },
        })
    })
}

fn validate_json_schema(schema: &JsonSchema, document: &Datum) -> Result<Datum, EvalError> {
    let Some(document) = parse_json_document_argument(document)? else {
        return Ok(Datum::Null);
    };
    let valid = schema.is_valid(&document).map_err(|RuntimeError(text)| EvalError::Raw(text))?;
    Ok(Datum::Int(i64::from(valid)))
}

/// `JSON_VALID(arg)`, port of `builtinJSONValid{JSON,String,Others}Sig`.
/// String arguments are JSON documents; every non-string, non-JSON SQL value
/// is the Go `Others` signature and therefore returns zero rather than being
/// stringified.  `NULL` propagates.
/// Go `builtinJSONValidStringSig`: `json.Valid` over the string's bytes --
/// syntax only, at any depth up to 10000, with no UTF-8 or surrogate check
/// inside strings.
pub(super) fn json_valid_string(value: &Datum) -> Result<Datum, EvalError> {
    let text = crate::arg_eval_type::eval_string_bytes(value)?;
    Ok(text.map_or(Datum::Null, |text| {
        Datum::Int(i64::from(tidb_goruntime::go_json_scanner::valid(text)))
    }))
}

/// Go `builtinJSONValidJSONSig` and `builtinJSONValidOthersSig`: one answer
/// for every value but NULL.
pub(super) fn is_not_null(value: &Datum, answer: i64) -> Datum {
    if value.is_null() { Datum::Null } else { Datum::Int(answer) }
}
