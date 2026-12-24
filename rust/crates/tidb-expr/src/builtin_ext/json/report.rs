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

use serde_json::Value as Json;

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
pub(crate) struct JsonSchemaCache(BuiltinFuncCache<Option<PreparedJsonSchema>>);

#[derive(Debug)]
struct PreparedJsonSchema {
    schema: Json,
    validator: std::sync::OnceLock<Result<jsonschema::Validator, EvalError>>,
}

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

/// Parses and checks the schema argument without resolving external `$ref`s.
/// TiDB's qri-io validator does not fetch them until document validation, so a
/// NULL document still short-circuits without filesystem or network access.
fn prepare_json_schema(value: &Datum) -> Result<Option<PreparedJsonSchema>, EvalError> {
    let Some(schema) = parse_json_document_argument(value)? else {
        return Ok(None);
    };
    if !matches!(schema, Json::Object(_) | Json::Bool(_)) {
        return Err(EvalError::Json(JsonError::InvalidJsonType {
            argument: 1,
            function: "json_schema_valid",
            required: "object".to_owned(),
        }));
    }
    jsonschema::draft201909::meta::validate(&schema).map_err(|error| {
        invalid_json_schema(numeric_keyword_error(&error).unwrap_or_else(|| error.to_string()))
    })?;
    Ok(Some(PreparedJsonSchema {
        schema,
        validator: std::sync::OnceLock::new(),
    }))
}

/// Go's Schema.UnmarshalJSON wraps numeric type errors at each enclosing
/// keyword, omitting property names and array positions from the message.
fn numeric_keyword_error(error: &jsonschema::error::ValidationError<'_>) -> Option<String> {
    let kind = match error.instance().as_ref() {
        Json::Bool(_) => "bool",
        Json::String(_) => "string",
        Json::Array(_) => "array",
        Json::Object(_) => "object",
        Json::Null | Json::Number(_) => return None,
    };
    let mut path = error.instance_path().as_str().strip_prefix('/')?.split('/');
    let mut message = String::new();
    while let Some(keyword) = path.next() {
        let ty = match keyword {
            "properties" | "allOf" | "anyOf" | "oneOf" => {
                path.next()?;
                message.push_str(&format!("error unmarshaling {keyword} from json: "));
                continue;
            }
            "minimum" => "Minimum",
            "maximum" => "Maximum",
            "exclusiveMinimum" => "ExclusiveMinimum",
            "exclusiveMaximum" => "ExclusiveMaximum",
            "multipleOf" => "MultipleOf",
            _ => return None,
        };
        return Some(format!(
            "{message}error unmarshaling {keyword} from json: \
             json: cannot unmarshal {kind} into Go value of type jsonschema.{ty}"
        ));
    }
    None
}

/// The validator follows the draft 2019-09 standard, checked against its meta
/// schema. Go's qri-io library departs from it in ways not reproduced here: it
/// accepts keyword values the meta schema refuses (`"allOf": []`), knows
/// neither `definitions` nor `dependencies` nor the `uuid` and `duration`
/// formats, ignores `minContains: 0`, and reads every number as a double.
fn build_json_schema(schema: &Json) -> Result<jsonschema::Validator, EvalError> {
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .build()
        .map_err(invalid_json_schema)?;
    jsonschema::options()
        .with_draft(jsonschema::Draft::Draft201909)
        // qri-io's Draft2019_09 `Format` keyword is an assertion, while the
        // Rust validator follows the newer annotation default unless enabled.
        .should_validate_formats(true)
        // Go compiles `pattern` with RE2, which has no look-around.
        .with_pattern_options(jsonschema::PatternOptions::regex())
        .with_keyword("multipleOf", |_, divisor, _| {
            Ok(Box::new(MultipleOf(divisor.as_f64().unwrap_or(f64::NAN))))
        })
        .with_retriever(LocalSchemaRetriever { client })
        .build(schema)
        .map_err(invalid_json_schema)
}

/// qri-io's `MultipleOf`: the quotient of the two doubles is an integer, so
/// 4.35 is not a multiple of 0.01.
struct MultipleOf(f64);

impl MultipleOf {
    fn divides(&self, value: &Json) -> bool {
        value.as_f64().is_none_or(|value| {
            let quotient = value / self.0;
            (quotient as i64) as f64 == quotient
        })
    }
}

impl<'i> jsonschema::Keyword<'i> for MultipleOf {
    fn validate(&self, value: &'i Json) -> Result<(), jsonschema::ValidationError<'i>> {
        if self.divides(value) {
            return Ok(());
        }
        Err(jsonschema::ValidationError::custom(format!("must be a multiple of {}", self.0)))
    }

    fn is_valid(&self, value: &'i Json) -> bool {
        self.divides(value)
    }
}

struct LocalSchemaRetriever {
    client: reqwest::blocking::Client,
}

impl jsonschema::Retrieve for LocalSchemaRetriever {
    fn retrieve(
        &self,
        uri: &jsonschema::Uri<String>,
    ) -> Result<Json, Box<dyn std::error::Error + Send + Sync>> {
        match uri.scheme().as_str() {
            "http" | "https" => Ok(self.client.get(uri.as_str()).send()?.json()?),
            "file" => Ok(serde_json::from_reader(std::fs::File::open(
                uri.path().as_str(),
            )?)?),
            scheme => Err(format!("unsupported schema URI scheme: {scheme}").into()),
        }
    }
}

fn invalid_json_schema(error: impl ToString) -> EvalError {
    EvalError::Json(JsonError::InvalidJsonType {
        argument: 1,
        function: "json_schema_valid",
        required: error.to_string(),
    })
}

/// Validates the document, resolving external references only after the
/// document has survived the source NULL/parse boundary.
fn validate_json_schema(schema: &PreparedJsonSchema, document: &Datum) -> Result<Datum, EvalError> {
    let Some(document) = parse_json_document_argument(document)? else {
        return Ok(Datum::Null);
    };
    let validator = match schema
        .validator
        .get_or_init(|| build_json_schema(&schema.schema))
    {
        Ok(validator) => validator,
        Err(error) => return Err(error.clone()),
    };
    Ok(Datum::Int(i64::from(validator.is_valid(&document))))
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
        Datum::Int(i64::from(tidb_datatype::json_scanner::valid(text)))
    }))
}

/// Go `builtinJSONValidJSONSig` and `builtinJSONValidOthersSig`: one answer
/// for every value but NULL.
pub(super) fn is_not_null(value: &Datum, answer: i64) -> Datum {
    if value.is_null() { Datum::Null } else { Datum::Int(answer) }
}
