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

//! Thin builtin-family routing plus the non-family control functions and the
//! `[NOT] IN (list)` predicate. Called from `crate::eval_in`.


use crate::{Columns, Datum, EvalError};

/// Go `builtinBenchmarkSig.evalInt`'s first-argument `EvalInt` boundary.
pub(crate) fn benchmark_loop_count(
    value: Datum,
    source: Option<&tidb_datatype::FieldType>,
    ctx: &dyn Columns,
) -> Result<Option<i64>, EvalError> {
    match crate::cast::wrap_with_cast_as_int(&value, source, ctx)? {
        Datum::Null => Ok(None),
        Datum::Int(value) => Ok(Some(value)),
        Datum::UInt(value) => Ok(Some(value as i64)),
        _ => Err(EvalError::Unsupported("BENCHMARK loop count")),
    }
}

/// Go's `builtinBenchmarkSig` switch intentionally has no vector arm.
pub(crate) fn ensure_benchmark_eval_type(
    source: Option<&tidb_datatype::FieldType>,
) -> Result<(), EvalError> {
    if source
        .is_some_and(|field_type| field_type.eval_type() == tidb_datatype::EvalType::VectorFloat32)
    {
        return Err(EvalError::Unsupported(
            "VectorFloat32 is not supported for BENCHMARK()",
        ));
    }
    Ok(())
}

/// Go `handleTableName` under `inSequenceFunction`: the table `NEXTVAL`,
/// `LASTVAL` or `SETVAL` names must exist (1146) and be a sequence (1347). A
/// context without sequences checks nothing.
///
/// # Errors
///
/// The lookup's.
pub fn check_sequence_name(ctx: &dyn Columns, schema: &str, name: &str) -> Result<(), EvalError> {
    if ctx
        .get_optional_prop_provider(tidb_exprctx::OptionalEvalPropKey::SequenceOperator)
        .is_none()
    {
        return Ok(());
    }
    tidb_expropt::SequenceOperatorPropReader
        .get_sequence_operator(ctx, schema, name)
        .map(drop)
        .map_err(crate::builtin_ext::misc::opt_prop_error)
}

/// Go `getSchemaAndSequence` over a sequence builtin's first argument, the
/// text its `EvalString` answers: the name split at the dots into the
/// database and the sequence (`SETVAL(CONCAT('db.', name), n)`).
pub(crate) fn get_schema_and_sequence(value: &Datum) -> Result<Vec<String>, EvalError> {
    let name = match value {
        Datum::Bytes(bytes) => String::from_utf8(bytes.clone())
            .map_err(|_| EvalError::Unsupported("a sequence name must be text"))?,
        other => other
            .sql_string()
            .map_err(|_| EvalError::Unsupported("a sequence name must be text"))?,
    };
    let mut parts = name.split('.');
    let first = parts.next().unwrap_or_default().to_owned();
    Ok(match parts.next() {
        None => vec![first],
        Some(seq) => vec![first, seq.to_owned()],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::cell::RefCell;

    

    #[derive(Default)]
    struct PacketLimit {
        warnings: RefCell<Vec<(u16, String)>>,
    }

    impl Columns for PacketLimit {
        fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
            None
        }

        fn max_allowed_packet(&self) -> u64 {
            3
        }

        fn append_warning(&self, code: u16, message: &str) {
            self.warnings.borrow_mut().push((code, message.to_owned()));
        }
    }

    /// Go `TestInsertBinarySig`: all seven source rows, including the one
    /// result that crosses the signature's three-byte packet limit.
    #[test]
    fn test_insert_binary_sig() {
        let ctx = PacketLimit::default();
        let binary = |value: &str| Datum::new_bytes_datum(value.as_bytes().to_vec());
        let rows = [
            (
                [binary("abc"), Datum::Int(3), Datum::Int(-1), binary("d")],
                binary("abd"),
            ),
            (
                [binary("abc"), Datum::Int(3), Datum::Int(-1), binary("de")],
                Datum::Null,
            ),
            (
                [binary("abc"), Datum::Int(0), Datum::Int(-1), binary("d")],
                binary("abc"),
            ),
            (
                [Datum::Null, Datum::Int(3), Datum::Int(-1), binary("d")],
                Datum::Null,
            ),
            (
                [binary("abc"), Datum::Null, Datum::Int(-1), binary("d")],
                Datum::Null,
            ),
            (
                [binary("abc"), Datum::Int(3), Datum::Null, binary("d")],
                Datum::Null,
            ),
            (
                [binary("abc"), Datum::Int(3), Datum::Int(-1), Datum::Null],
                Datum::Null,
            ),
        ];

        for (args, expected) in rows {
            assert_eq!(
                crate::tests::eval_builtin_func("INSERT_FUNC", &args, &ctx)
                    .expect("INSERT must be dispatched")
                    .expect("source rows must evaluate"),
                expected
            );
        }

        assert_eq!(
            *ctx.warnings.borrow(),
            vec![(
                1301,
                "Result of insert() was larger than max_allowed_packet (3) - truncated".to_owned(),
            )]
        );
    }
}

