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

//! Shared expression-test helpers and non-math families. Math-source tests live
//! in `math.rs`, so extending `builtin_math.go` coverage does not touch this root.

use super::*;
use tidb_ast::{QueryStmt, SelectField, Stmt};
use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags};

use crate::column::Column;
use crate::expression::Expression;

mod advisory_get_lock_integration_source;
mod aggregation_arithmetic_cast_source;
mod benchmark_source;
mod binary_string_signature;
mod builtin_info_json_math_source;
pub(crate) mod builtin_math_misc_op_source;
mod builtin_string_time_source;
mod builtin_time_calendars_source;
mod builtin_vectorized_time_infra_source;
mod collation_compare;
mod compare;
mod compare_control_source;
mod compare_time_builtin_rows_source;
mod constant_test_go_tables_source;
mod context_override_values_source;
mod control;
mod builtin_convert_charset_source;
mod convert_using_signature_source;
pub(crate) mod crypto_encryption_source;
mod datetime;
mod etint_argument;
mod etstring_argument;
mod evaluator_binop;
mod evaluator_go_tables_source;
mod expression_null_const_source;
mod expr_to_pb_push_down_source;
mod expr_to_pb_source;
pub(crate) mod pb_code_matrix_source;
mod expression_with_null_source;
mod filter_extract_dnf_source;
mod find_in_set_lookup_source;
mod cast_class_source;
mod function_class_source;
mod function_traits_source;
mod go_arithmetic_values;
pub(crate) mod go_control_op_math_values;
mod go_string_values;
mod go_time_values;
mod hash_group_key_codec_matrix_source;
mod helper_current_timestamp_source;
mod ilike_info_cast_source;
mod info_metadata_source;
mod in_func_decimal_collation_source;
mod json_merge_patch_integration_source;
mod math;
mod operand_dispatch;
mod operator_signatures;
mod regexp_like;
mod regexp_vec_cache_source;
mod scalar_function_semantics_source;
mod setvar_getvar_values_getparam_source;
mod timestamp_weight_string_class_source;
mod util_filter_condition_source;
mod vectorizable_and_chunk_eval_source;
mod vector_float32_class_kernels_source;

/// `SELECT sql` of a session whose `character_set_connection` is gbk, as Go's
/// `ctx.GetSessionVars().SetSystemVar(vardef.CharacterSetConnection, "gbk")`.
pub(crate) fn eval_in_gbk(sql: &str) -> Result<Datum, EvalError> {
    struct GbkSession;

    impl crate::column_resolver::ColumnResolver for GbkSession {
        fn resolve(&self, _: &[tidb_ast::Name]) -> Option<(usize, tidb_datatype::FieldType, i64)> {
            None
        }

        fn time_zone(&self) -> tidb_timeutil::SessionTimeZone {
            tidb_timeutil::SessionTimeZone::utc()
        }

        fn connection_charset_info(&self) -> (&str, &str) {
            ("gbk", "gbk_bin")
        }
    }

    impl Columns for GbkSession {
        fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
            None
        }

        fn connection_charset_info(&self) -> (&str, &str) {
            ("gbk", "gbk_bin")
        }
    }

    let Stmt::Query(query) = tidb_parser::parse(&format!("SELECT {sql}")).expect("parse") else {
        panic!("expected query")
    };
    let QueryStmt::Select(select) = query.into_inner() else {
        panic!("expected SELECT")
    };
    let SelectField::Expr { expr, .. } = &select.fields[0] else {
        panic!("expected expression")
    };
    let rewritten = crate::column_resolver::rewrite_expr_resolved(expr, &GbkSession).expect("rewrite");
    let mut chunk = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
    chunk.set_num_virtual_rows(1);
    rewritten.eval(&GbkSession, chunk.get_row(0))
}

/// The type Go `datumsToConstants` (`evaluator_test.go:79`) gives a datum
/// through `kindToFieldType` (`:33`). It starts as Go's zero `FieldType` --
/// no charset, no collation -- takes the datum's collation when it is a
/// non-binary string type, and leaves flen and decimal unspecified.
pub(crate) fn kind_to_field_type(d: &Datum) -> tidb_datatype::FieldType {
    use tidb_datatype::{FieldType, FieldTypeCode as C, FieldTypeFlags, UNSPECIFIED_LENGTH};
    let code = match d {
        Datum::Null => C::Null,
        Datum::Int(_) | Datum::UInt(_) | Datum::MinNotNull | Datum::MaxValue => C::LongLong,
        Datum::Float32(_) | Datum::Real(_) => C::Double,
        Datum::String(_) | Datum::Bytes(_) | Datum::BinaryLiteral(_) => C::VarString,
        Datum::Enum(_, _) => C::Enum,
        Datum::Set(_, _) => C::Set,
        Datum::Decimal(_) => C::NewDecimal,
        Datum::Duration(_) => C::Duration,
        Datum::Time(_) => C::Datetime,
        Datum::Bit(_) => C::Bit,
        Datum::Json(_) => C::Json,
        // Go's vector tests type their constants themselves.
        Datum::VectorFloat32(_) => C::VectorFloat32,
        other => panic!("kindToFieldType has no mapping for {other:?}"),
    };
    let mut ft = FieldType::new(code);
    ft.set_charset_name("");
    ft.set_collation_name("");
    match d {
        Datum::UInt(_) => ft.add_flags(FieldTypeFlags::UNSIGNED),
        Datum::BinaryLiteral(_) => {
            ft.set_charset_name("binary");
            ft.set_collation_name("binary");
        }
        // `types.IsNonBinaryStr(&ft)`: `ft.SetCollate(d.Collation())`.
        Datum::String(value) => ft.set_collation_name(value.collation().name()),
        Datum::Bytes(_) => ft.set_collation_name("binary"),
        _ => {}
    }
    ft.set_flen(UNSPECIFIED_LENGTH);
    ft.set_decimal(UNSPECIFIED_LENGTH);
    ft
}

/// Go `datumsToConstants` (`evaluator_test.go:79`): one constant per datum,
/// typed by [`kind_to_field_type`].
pub(crate) fn datums_to_constants(datums: &[Datum]) -> Vec<crate::expression::Expression> {
    datums
        .iter()
        .map(|d| {
            crate::expression::Expression::Constant(crate::constant::Constant::new(
                d.clone(),
                kind_to_field_type(d),
            ))
        })
        .collect()
}

/// Go `TestFromUnixTime`'s door: `datumsToConstants(args)` and
/// `constants[0].GetType(ctx).SetDecimal(0)` on an integer timestamp.
pub(crate) fn from_unixtime(vals: &[Datum], cols: &dyn Columns) -> Result<Datum, EvalError> {
    let mut args = datums_to_constants(vals);
    if let Datum::Int(_) = &vals[0] {
        let mut tp = kind_to_field_type(&vals[0]);
        tp.set_decimal(0);
        args[0] = crate::expression::Expression::Constant(crate::constant::Constant::new(vals[0].clone(), tp));
    }
    eval_builtin_func_over("from_unixtime", args, cols).expect("the class accepts the argument count")
}

/// The door Go's builtin tests use: `funcs[name].getFunction(ctx,
/// datumsToConstants(args))` followed by `evalBuiltinFunc` over an empty
/// row. `None` when the class refuses the argument count.
pub(crate) fn eval_builtin_func(
    name: &str,
    vals: &[Datum],
    cols: &dyn Columns,
) -> Option<Result<Datum, EvalError>> {
    let name = name.to_ascii_lowercase();
    eval_builtin_func_over(&name, datums_to_constants(vals), cols)
}

/// [`eval_builtin_func`] over constants the test typed itself, as a Go test
/// that adjusts `datumsToConstants`' types before `getFunction` does.
pub(crate) fn eval_builtin_func_over(
    name: &str,
    args: Vec<crate::expression::Expression>,
    cols: &dyn Columns,
) -> Option<Result<Datum, EvalError>> {
    let (registered_name, _) = crate::builtin_registry::function_class(name)?;
    crate::builtin_registry::verify_args_wrapper(name, args.len()).ok()?;
    let class = crate::builtin::funcs(name)?;
    let f = match class.get_function(&crate::builtin::ColumnsBuildContext(cols), args) {
        Ok(f) => f,
        Err(error) => return Some(Err(error)),
    };
    let function = crate::new_function::scalar_function_of(
        registered_name,
        tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Unspecified),
        f,
    );
    let empty = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(&[], 1);
    Some(function.eval(cols, empty.get_row(0)))
}

/// Go `mock.NewContext()`: a statement context with a clock, whose flags are
/// `types.DefaultStmtFlags`: a truncation is an error.
pub(crate) struct MockContext;

impl Columns for MockContext {
    fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
        None
    }
    fn now(&self) -> Option<(i64, u32, i32)> {
        Some((1_700_000_000, 0, 0))
    }
    fn truncate_level(&self) -> tidb_exprctx::Level {
        tidb_exprctx::Level::Error
    }
}

/// [`eval_builtin_func`] for an argument count the class accepts.
pub(crate) fn builtin_in(name: &str, vals: &[Datum], cols: &dyn Columns) -> Result<Datum, EvalError> {
    eval_builtin_func(name, vals, cols).expect("the class accepts the argument count")
}

/// [`builtin_in`] outside a session.
pub(crate) fn builtin(name: &str, vals: &[Datum]) -> Result<Datum, EvalError> {
    builtin_in(name, vals, &NoColumns)
}

/// Parses and evaluates a constant expression to its label.
pub(crate) fn e(expr: &str) -> String {
    e_with(expr, &NoColumns)
}

fn e_with(expr: &str, cols: &dyn Columns) -> String {
    let stmt = tidb_parser::parse(&format!("select {expr}")).expect("parse");
    let Stmt::Query(query) = stmt else {
        panic!("not query")
    };
    let QueryStmt::Select(s) = query.into_inner() else {
        panic!("not select")
    };
    match &s.fields[0] {
        SelectField::Expr { expr, .. } => match eval_in(expr, cols) {
            Ok(v) => v.label(),
            Err(err) => format!("{err:?}"),
        },
        _ => panic!("no expr"),
    }
}

/// Parses a constant expression, rewrites it WITHOUT constant folding and
/// evaluates the built tree over a chunk row -- the per-row path live SQL
/// takes, where [`e`] folds the constant at build time.
pub(crate) fn chunk_e(expr: &str) -> String {
    chunk_e_with(expr, &NoColumns)
}

pub(super) fn chunk_e_with(expr: &str, ctx: &impl Columns) -> String {
    let stmt = tidb_parser::parse(&format!("select {expr}")).expect("parse");
    let Stmt::Query(query) = stmt else {
        panic!("not query")
    };
    let QueryStmt::Select(s) = query.into_inner() else {
        panic!("not select")
    };
    let SelectField::Expr { expr, .. } = &s.fields[0] else {
        panic!("no expr")
    };
    let rewritten = match crate::column_resolver::rewrite_expr(expr) {
        Ok(rewritten) => rewritten,
        Err(err) => return format!("{err:?}"),
    };
    let mut chunk = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
    chunk.set_num_virtual_rows(1);
    match rewritten.eval(ctx, chunk.get_row(0)) {
        Ok(value) => value.label(),
        Err(err) => format!("{err:?}"),
    }
}

/// Parses and evaluates a constant expression to its raw `Datum`.
pub(crate) fn v(expr: &str) -> Datum {
    let stmt = tidb_parser::parse(&format!("select {expr}")).expect("parse");
    let Stmt::Query(query) = stmt else {
        panic!("not query")
    };
    let QueryStmt::Select(s) = query.into_inner() else {
        panic!("not select")
    };
    match &s.fields[0] {
        SelectField::Expr { expr, .. } => eval(expr).expect("eval"),
        _ => panic!("no expr"),
    }
}

#[test]
fn json_schema_valid_rewrites_and_short_circuits_like_go() {
    assert_eq!(
        chunk_e(r#"json_schema_valid('{"required":["a"]}', '{"a":1}')"#),
        "INT:1"
    );
    assert_eq!(
        chunk_e(r#"json_schema_valid('{"required":["a"]}', '{}')"#),
        "INT:0"
    );
    // Go returns as soon as the schema argument is NULL, before evaluating
    // or converting the document argument.
    assert_eq!(
        chunk_e("json_schema_valid(NULL, concat('x', 1 / 0))"),
        "NULL"
    );
    // A DECIMAL document fails `verifyJSONArgsType` at build time, and the
    // NULL schema has already taken its type (`typeInferForNull`), so Go
    // names argument 1.
    assert_eq!(
        chunk_e("json_schema_valid(NULL, 1 / 0)"),
        r#"Json(InvalidTypeForJson { argument: 1, function: "json_schema_valid" })"#
    );
}

/// `BIN` receives an implicit `ETInt` argument in
/// `pkg/expression/builtin_string.go`. Keep the coercion boundary explicit:
/// the Go source-table test's non-empty string, integer, float, negative and
/// NULL rows all reach this same result domain. `TestBin`'s empty direct-datum
/// row is intentionally not recorded as source coverage yet: it expects
/// `NULL`, while `builtinCastStringAsIntSig` and the SQL oracle both produce
/// zero. The local Go test cannot currently execute because the arm64 linker
/// fails before running it, so the source-table contradiction remains visible
/// instead of being hidden by a synthetic special case.
#[test]
fn bin_follows_tidb_implicit_integer_coercion() {
    use crate::arg_eval_type::int_argument;
    for (input, want) in [
        ("'10'", "STR:1010"),
        ("'10.2'", "STR:1010"),
        ("'10aa'", "STR:1010"),
        ("'10.2aa'", "STR:1010"),
        ("'aaa'", "STR:0"),
        ("''", "STR:0"),
        ("10", "STR:1010"),
        // SQL decimal literals use TiDB's decimal-to-int half-up path.
        ("10.0", "STR:1010"),
        (
            "-1",
            "STR:1111111111111111111111111111111111111111111111111111111111111111",
        ),
        (
            "'-1'",
            "STR:1111111111111111111111111111111111111111111111111111111111111111",
        ),
        ("null", "NULL"),
    ] {
        assert_eq!(e(&format!("bin({input})")), want, "BIN({input})");
    }

    // A Go `float64` table datum selects `builtinCastRealAsIntSig`, whose
    // ties-to-even rule is distinct from decimal's half-up rule.
    assert_eq!(
        string_fn::bin(&int_argument(Datum::Real(10.0))).unwrap(),
        Datum::new_string_datum("1010".to_string())
    );
    assert_eq!(
        string_fn::bin(&int_argument(Datum::Real(10.5))).unwrap(),
        Datum::new_string_datum("1010".to_string())
    );
    assert_eq!(
        string_fn::bin(&int_argument(Datum::new_bytes_datum(b"10".to_vec()))).unwrap(),
        Datum::new_string_datum("1010".to_string())
    );
    assert_eq!(
        string_fn::bin(&int_argument(Datum::new_bytes_datum(vec![0xff]))).unwrap(),
        Datum::new_string_datum("0".to_string())
    );
}

/// Complete representable rows from `TestOrd` in
/// `pkg/expression/builtin_string_test.go`.  Text values fold the first
/// UTF-8 character's bytes, while binary values use only their first raw byte;
/// session charset conversion (the GBK rows in the source table) remains an
/// explicit partial boundary.
#[test]
fn ord_source_vectors_preserve_utf8_and_binary_bytes() {
    for (expr, want) in [
        ("ord('2')", "INT:50"),
        ("ord(2)", "INT:50"),
        ("ord('23')", "INT:50"),
        ("ord(23)", "INT:50"),
        ("ord(2.3)", "INT:50"),
        ("ord(NULL)", "NULL"),
        ("ord('')", "INT:0"),
        ("ord('你好')", "INT:14990752"),
        ("ord('にほん')", "INT:14909867"),
        ("ord('한국')", "INT:15570332"),
        ("ord('👍')", "INT:4036989325"),
        ("ord('א')", "INT:55184"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
    assert_eq!(
        builtin("ord", &[Datum::new_bytes_datum(vec![0xe4, 0xbd, 0xa0])]).unwrap(),
        Datum::Int(0xe4)
    );
    assert_eq!(
        builtin("ord", &[Datum::new_collation_string_datum(
            vec![0xe4, 0xbd, 0xa0],
            tidb_charset::Collation::Binary,
        )])
        .unwrap(),
        Datum::Int(0xe4)
    );
    assert_eq!(
        builtin("ord", &[Datum::new_bytes_datum(vec![0xff])]).unwrap(),
        Datum::Int(0xff)
    );
    for charset in ["ascii", "latin1"] {
        let mut field_type = tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::VarString);
        field_type.set_charset_name(charset);
        assert_eq!(
            string_fn::ord_with_type(&[Datum::new_string_datum("你")], Some(&field_type)).unwrap(),
            Datum::Int(0xe4),
            "{charset}",
        );
    }
}

/// Source scalar rows from `pkg/expression/builtin_string_test.go:1436
/// TestHexFunc`. `HEX` has two normal signatures: numbers use ETInt
/// conversion, while strings and hex literals preserve bytes. Session charset
/// conversion and the source's injected-error datum remain outside this
/// value-only evaluator.
#[test]
fn hex_source_vectors_preserve_numeric_and_byte_signatures() {
    for (input, want) in [
        ("'abc'", "STR:616263"),
        ("'你好'", "STR:E4BDA0E5A5BD"),
        ("12", "STR:C"),
        // Go's source table uses untyped Go floats. Scientific SQL literals
        // select this seed's matching Float value domain rather than Decimal.
        ("12.3e0", "STR:C"),
        ("12.8e0", "STR:D"),
        ("-1", "STR:FFFFFFFFFFFFFFFF"),
        ("-12.3e0", "STR:FFFFFFFFFFFFFFF4"),
        ("-12.8e0", "STR:FFFFFFFFFFFFFFF3"),
        ("0x0c", "STR:0C"),
        ("0x12", "STR:12"),
        (
            "cast('2017-01-01 12:01:01' as datetime)",
            "STR:323031372D30312D30312031323A30313A3031",
        ),
        ("cast('12:01:01' as time)", "STR:31323A30313A3031"),
        ("null", "NULL"),
        ("'🀁'", "STR:F09F8081"),
        (
            "'一忒(๑•ㅂ•)و✧'",
            "STR:E4B880E5BF9228E0B991E280A2E38582E280A229D988E29CA7",
        ),
    ] {
        assert_eq!(e(&format!("hex({input})")), want, "HEX({input})");
    }
}

/// Scalar rows from `pkg/expression/builtin_string_test.go:1508
/// TestUnhexFunc`. Go returns binary bytes even when the payload also happens
/// to be valid UTF-8; retaining `Bytes` rather than upgrading it to `String`
/// preserves that build-time type boundary.
#[test]
fn unhex_source_vectors_preserve_odd_digit_left_padding() {
    for (input, want) in [
        ("'4D7953514C'", Datum::new_bytes_datum(b"MySQL".to_vec())),
        ("'1267'", Datum::new_bytes_datum(b"\x12g".to_vec())),
        ("'126'", Datum::new_bytes_datum(b"\x01&".to_vec())),
        ("''", Datum::new_bytes_datum(Vec::new())),
        ("1267", Datum::new_bytes_datum(b"\x12g".to_vec())),
        ("126", Datum::new_bytes_datum(b"\x01&".to_vec())),
        ("1267.3", Datum::Null),
        ("'string'", Datum::Null),
        ("'你好'", Datum::Null),
        ("null", Datum::Null),
    ] {
        assert_eq!(v(&format!("unhex({input})")), want, "UNHEX({input})");
    }

    assert_eq!(v("unhex('FF00')"), Datum::new_bytes_datum(vec![0xff, 0]));
    // Go's ETString evaluator accepts arbitrary bytes.  Invalid UTF-8 is
    // therefore an invalid hex payload and returns NULL, rather than leaking
    // a Rust decoding error before `hex.DecodeString` gets to decide.
    assert_eq!(
        string_fn::unhex(&[Datum::new_bytes_datum(vec![0xff])]),
        Ok(Datum::Null)
    );
}

#[test]
fn vector_hex_keeps_selected_nulls_empty_values_and_integer_bits() {
    use crate::{
        column::Column, evaluator::EvaluatorSuite, expression::Expression,
        new_function::new_function_base,
    };
    use tidb_chunk::chunk::Chunk;
    use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags};

    let run = |name: &str, field: &FieldType, input: &mut Chunk| {
        let mut column = Column::new(1, field.clone());
        column.index = 0;
        let output = FieldType::new(FieldTypeCode::VarString);
        let expr = new_function_base(
            &NoColumns,
            name,
            output.clone(),
            vec![Expression::Column(column)],
        )
        .unwrap();
        let evaluator = EvaluatorSuite::new(vec![expr], false);
        let mut result = Chunk::new_chunk_with_capacity(&[output], input.num_rows());
        evaluator.run(&NoColumns, input, &mut result).unwrap();
        let column = result.column(0);
        (0..result.num_rows())
            .map(|row| (!column.is_null(row)).then(|| column.get_bytes(row).to_vec()))
            .collect::<Vec<_>>()
    };

    let string = FieldType::new(FieldTypeCode::VarString);
    let mut empty = Chunk::new_chunk_with_capacity(std::slice::from_ref(&string), 2);
    empty.append_bytes(0, b"");
    empty.append_null(0);
    empty.set_sel(Some(vec![1, 0, 0]));
    for name in ["hex", "unhex"] {
        assert_eq!(
            run(name, &string, &mut empty),
            vec![None, Some(vec![]), Some(vec![])]
        );
    }

    let mut digits = Chunk::new_chunk_with_capacity(std::slice::from_ref(&string), 3);
    digits.append_bytes(0, b"ABC");
    digits.append_bytes(0, b"A\xff");
    digits.append_bytes(0, b"ff00");
    digits.set_sel(Some(vec![2, 1, 0]));
    assert_eq!(
        run("unhex", &string, &mut digits),
        vec![Some(vec![0xff, 0]), None, Some(vec![0x0a, 0xbc])]
    );

    let mut unsigned = FieldType::new(FieldTypeCode::LongLong);
    unsigned.set_flag(FieldTypeFlags::UNSIGNED);
    let mut integers = Chunk::new_chunk_with_capacity(std::slice::from_ref(&unsigned), 3);
    integers.append_uint64(0, 0);
    integers.append_uint64(0, 0xabc);
    integers.append_uint64(0, u64::MAX);
    integers.set_sel(Some(vec![2, 0, 1]));
    assert_eq!(
        run("hex", &unsigned, &mut integers),
        vec![
            Some(b"FFFFFFFFFFFFFFFF".to_vec()),
            Some(b"0".to_vec()),
            Some(b"ABC".to_vec())
        ]
    );
}

/// Default-charset rows from `pkg/expression/builtin_string_test.go:1548
/// TestBitLength`. The current UTF-8 String domain deliberately does not
/// pretend to model the source table's GBK connection-charset conversion.
#[test]
fn bit_length_source_vectors_preserve_utf8_byte_count() {
    for (input, want) in [
        ("'hi'", "INT:16"),
        ("'你好'", "INT:48"),
        ("''", "INT:0"),
        ("'一二三'", "INT:72"),
        ("'一二三!'", "INT:80"),
    ] {
        assert_eq!(
            e(&format!("bit_length({input})")),
            want,
            "BIT_LENGTH({input})"
        );
    }

    // Go's len(val) counts binary bytes without UTF-8 validation.
    assert_eq!(
        string_fn::bit_length(&[Datum::new_bytes_datum(vec![0xff, 0x00])]).unwrap(),
        Datum::Int(16)
    );
}

/// Full UTF-8-value-domain vector from
/// `pkg/expression/builtin_string_test.go:2071 TestOct`.  The three source
/// binary-literal rows deliberately remain outside this table: a bit literal
/// selects Go's ETInt signature from its original AST shape, while this seed
/// has no byte-string/AST-context value domain for `b'11111111'`.
#[test]
fn oct_source_vectors_preserve_distinct_string_and_integer_signatures() {
    for (expr, want) in [
        ("oct('-2.7')", "STR:1777777777777777777776"),
        ("oct(-1.5e0)", "STR:1777777777777777777777"),
        ("oct(-1)", "STR:1777777777777777777777"),
        ("oct('0')", "STR:0"),
        ("oct('1')", "STR:1"),
        ("oct('8')", "STR:10"),
        ("oct('12')", "STR:14"),
        ("oct('20')", "STR:24"),
        ("oct('100')", "STR:144"),
        ("oct('1024')", "STR:2000"),
        ("oct('2048')", "STR:4000"),
        ("oct(1.0e0)", "STR:1"),
        ("oct(9.5e0)", "STR:11"),
        ("oct(13)", "STR:15"),
        ("oct(1025)", "STR:2001"),
        ("oct('8a8')", "STR:10"),
        ("oct('abc')", "STR:0"),
        (
            "oct('9999999999999999999999999')",
            "STR:1777777777777777777777",
        ),
        (
            "oct('-9999999999999999999999999')",
            "STR:1777777777777777777777",
        ),
        ("oct(null)", "NULL"),
        // Regression from builtinOctStringSig / issue #59446, also present
        // in tests/integrationtest/t/expression/builtin.test.
        ("oct('')", "NULL"),
        // The same upstream fixture keeps this distinct from an empty input:
        // whitespace makes a nonempty value whose numeric prefix is empty.
        ("oct(' ')", "STR:0"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }

    // `builtinOctStringSig` also receives binary values produced by another
    // ETString function.  Go's byte-prefix parser sees an invalid leading
    // byte as an empty numeric prefix and returns zero; it does not reject the
    // value merely because the byte sequence is not UTF-8.
    assert_eq!(e("oct(unhex('FF'))"), "STR:0");
    assert_eq!(
        string_fn::oct(&[Datum::new_bytes_datum(vec![0xff])]),
        Ok(Datum::new_string_datum("0".to_string()))
    );
}

#[test]
fn any_value_source_vectors_preserve_value_labels() {
    // pkg/expression/builtin_miscellaneous_test.go:240 TestAnyValue
    assert_eq!(e("any_value(null)"), "NULL");
    assert_eq!(e("any_value(1234)"), "INT:1234");
    assert_eq!(e("any_value(-153)"), "INT:-153");
    assert_eq!(e("any_value(cast(3.1415926 as double))"), "FLOAT:3.1415926");
    assert_eq!(e("any_value('Hello, World')"), "STR:Hello, World");
}

#[test]
fn unary_minus_source_vectors_preserve_uint_overflow_domain() {
    // pkg/expression/builtin_op_test.go:30 TestUnary
    assert_eq!(e("-9223372036854775809"), "DEC:-9223372036854775809");
    assert_eq!(e("-9223372036854775810"), "DEC:-9223372036854775810");
    assert_eq!(e("-9223372036854775808"), "INT:-9223372036854775808");
    assert_eq!(e("-(-9223372036854775808)"), "DEC:9223372036854775808");
}

#[test]
fn like_source_vectors_preserve_default_escape_semantics() {
    // pkg/expression/builtin_like_test.go:30 TestLike
    for (expr, want) in [
        ("'a' like ''", "INT:0"),
        ("'a' like 'a'", "INT:1"),
        ("'a' like 'b'", "INT:0"),
        ("'aA' like 'Aa'", "INT:0"),
        ("'aAb' like 'Aa%'", "INT:0"),
        ("'aAb' like 'aA_'", "INT:1"),
        ("'baab' like 'b_%b'", "INT:1"),
        ("'baab' like 'b%_b'", "INT:1"),
        ("'bab' like 'b_%b'", "INT:1"),
        ("'bab' like 'b%_b'", "INT:1"),
        ("'bb' like 'b_%b'", "INT:0"),
        ("'bb' like 'b%_b'", "INT:0"),
        ("'baabccc' like 'b_%b%'", "INT:1"),
        ("'a' like '\\\\a'", "INT:1"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
}

#[test]
fn like_preserves_invalid_utf8_source_bytes() {
    // Both Go wildcard implementations accept arbitrary string bytes: the
    // binary collation compares bytes, while utf8mb4_bin consumes malformed
    // bytes one at a time as RuneError. Converting either operand to a Rust
    // `String` turns these valid LIKE expressions into errors.
    for expression in ["0xff like 0xff", "0xff like '_'", "0xffff like '__'"] {
        assert_eq!(e(expression), "INT:1", "AST tier: {expression}");
        assert_eq!(chunk_e(expression), "INT:1", "chunk tier: {expression}");
    }
    assert_eq!(e("0xffff like '_'"), "INT:0");
    assert_eq!(chunk_e("0xffff like '_'"), "INT:0");
    assert_eq!(chunk_e("_binary 0xff like _binary 0xfe"), "INT:0");
    assert_eq!(chunk_e("_binary 0xff ilike _binary 0xfe"), "INT:0");
}

#[test]
fn ilike_uses_source_ascii_lowering_and_escape_rules() {
    // `pkg/expression/builtin_ilike_test.go::TestIlike`: TiDB lowers ASCII
    // bytes only, so Unicode case pairs remain distinct. An ASCII-letter
    // escape marker is preserved while the other pattern bytes are lowered.
    assert_eq!(e("'ü' ilike 'Ü'"), "INT:0");
    assert_eq!(e("'abc' ilike 'ABC' escape 'A'"), "INT:0");
}

#[test]
fn reverse_source_vectors_preserve_scalar_string_coercion() {
    // pkg/expression/builtin_string_test.go:689 TestReverse
    assert_eq!(e("reverse(null)"), "NULL");
    assert_eq!(e("reverse('abc')"), "STR:cba");
    assert_eq!(e("reverse('LIKE')"), "STR:EKIL");
    assert_eq!(e("reverse(123)"), "STR:321");
    assert_eq!(e("reverse('')"), "STR:");
}

/// Default-charset scalar rows from
/// `pkg/expression/builtin_string_test.go:107 TestASCII`. `ASCII` consumes
/// the first encoded byte, so the UTF-8 input intentionally returns `228`
/// (the first byte of `你`) rather than its Unicode scalar value. Connection
/// charset conversion and the source's injected-error datum require runtime
/// state outside this value-only evaluator; their omission is recorded in the
/// partial ledger evidence, not disguised by a Rust-only rule.
#[test]
fn ascii_source_vectors_preserve_first_byte_and_string_coercion() {
    for (expr, want) in [
        ("ascii('2')", "INT:50"),
        ("ascii(2)", "INT:50"),
        ("ascii('23')", "INT:50"),
        ("ascii(23)", "INT:50"),
        ("ascii(2.3)", "INT:50"),
        ("ascii(null)", "NULL"),
        ("ascii('')", "INT:0"),
        ("ascii('你好')", "INT:228"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }

    // Go's EvalString also accepts binary values. Keep this raw-byte case
    // separate from the SQL source table because the parser does not expose
    // an invalid-UTF-8 string literal in this seed value domain.
    assert_eq!(
        string_fn::ascii(&[Datum::new_bytes_datum(vec![0xff, 0x00])]).unwrap(),
        Datum::Int(255)
    );
}

/// Currently representable scalar rows from
/// `pkg/expression/builtin_string_test.go::TestLengthAndOctetLength`. The
/// source runs the identical table through both function names.
#[test]
fn length_and_octet_length_source_vectors_count_evaluated_bytes() {
    for function in ["length", "octet_length"] {
        for (argument, want) in [
            ("'abc'", "INT:3"),
            ("'你好'", "INT:6"),
            ("1", "INT:1"),
            ("3.14", "INT:4"),
            ("123.123", "INT:7"),
            ("0x01", "INT:1"),
            ("null", "NULL"),
        ] {
            let expression = format!("{function}({argument})");
            assert_eq!(e(&expression), want, "{expression}");
        }

        // A binary cast can retain an incomplete UTF-8 suffix.  LENGTH and
        // OCTET_LENGTH must count the raw bytes selected by Go's
        // `builtinLengthSig`, rather than trying to decode or count runes.
        let expression = format!("{function}(cast('你好world' as binary(5)))");
        assert_eq!(e(&expression), "INT:5", "{expression}");
    }
}

/// Default-charset scalar rows from
/// `pkg/expression/builtin_string_test.go:1635 TestCharLength`. Go selects
/// `builtinCharLengthUTF8Sig` for these non-binary arguments and counts runes
/// after ETString coercion. The source's second loop explicitly mutates the
/// argument FieldType to binary, selecting `builtinCharLengthBinarySig`; that
/// build-time distinction is covered by `build::tests`. This context-free AST
/// evaluator has no general type-inference pass, so it deliberately constructs
/// the deterministic default character signature instead.
#[test]
fn char_length_source_vectors_preserve_utf8_rune_count_and_coercion() {
    for (expr, want) in [
        ("char_length('33')", "INT:2"),
        ("char_length('你好')", "INT:2"),
        ("char_length(33)", "INT:2"),
        ("char_length(3.14)", "INT:4"),
        ("char_length(null)", "NULL"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
}

/// Public `eval` regression for Go's build-time `IsBinaryStr` selection.
/// These expected values were checked through the real `gorun` query path;
/// notably the identical UTF-8 bytes count as three for every binary source
/// form and one after an explicit character cast.
#[test]
fn char_length_public_eval_uses_source_field_type() {
    for (expression, want) in [
        ("char_length('你')", "INT:1"),
        ("char_length(0xE4BDA0)", "INT:3"),
        ("char_length(b'111001001011110110100000')", "INT:3"),
        ("char_length(cast('你' as binary))", "INT:3"),
        ("char_length(unhex('E4BDA0'))", "INT:3"),
        ("char_length(char(228,189,160))", "INT:3"),
        ("char_length(from_base64('5L2g'))", "INT:3"),
        ("char_length(0xF0288C28)", "INT:4"),
        ("char_length(unhex('F0288C28'))", "INT:4"),
        ("char_length(cast(0xE4BDA0 as char))", "INT:1"),
        ("char_length(elt(1, 0xE4BDA0, 'x'))", "INT:3"),
        ("character_length((0xE4BDA0))", "INT:3"),
    ] {
        assert_eq!(e(expression), want, "{expression}");
    }
}

#[test]
fn char_using_reaches_both_public_evaluators() {
    assert_eq!(e("char(65, 16740, 67.5 using utf8)"), "STR:AAdD");
    assert_eq!(chunk_e("char(65, 16740, 67.5 using utf8)"), "STR:AAdD");
}

#[test]
fn convert_using_invalid_binary_literal_is_null_in_both_evaluators() {
    for expression in [
        "convert(0x1e240 using utf8)",
        "convert(x'01e240' using utf8)",
    ] {
        assert_eq!(e(expression), "NULL", "AST evaluator: {expression}");
        assert_eq!(chunk_e(expression), "NULL", "chunk evaluator: {expression}");
    }
    for (expression, expected) in [
        ("convert(123 using utf8)", "STR:123"),
        ("convert(0x7e using binary)", "STR:~"),
        (
            "convert(0xe4b8ade696870a using utf8)",
            "STR:\u{4e2d}\u{6587}\n",
        ),
    ] {
        assert_eq!(e(expression), expected, "AST evaluator: {expression}");
        assert_eq!(
            chunk_e(expression),
            expected,
            "chunk evaluator: {expression}"
        );
    }
}

#[test]
fn elt_source_vectors_preserve_selector_and_result_coercion() {
    // pkg/expression/builtin_string_test.go:2443 TestElt
    assert_eq!(e("elt(1, 'Hej', 'ej', 'Heja', 'hej', 'foo')"), "STR:Hej");
    assert_eq!(e("elt(9, 'Hej', 'ej', 'Heja', 'hej', 'foo')"), "NULL");
    assert_eq!(
        e("elt(-1, 'Hej', 'ej', 'Heja', 'ej', 'hej', 'foo')"),
        "NULL"
    );
    assert_eq!(e("elt(0, 2, 3, 11, 1)"), "NULL");
    assert_eq!(e("elt(3, 2, 3, 11, 1)"), "STR:11");
    assert_eq!(e("elt(1.1e0, '2.1', '3.1', '11.1', '1.1')"), "STR:2.1");
}

#[test]
fn quote_source_vectors_preserve_byte_exact_escaping() {
    // pkg/expression/builtin_string_test.go:2528 TestQuote
    for (expr, want) in [
        ("quote(x'446f6e5c277421')", "STR:'Don\\\\\\'t!'"),
        ("quote(x'446f6e2774')", "STR:'Don\\'t'"),
        ("quote(x'446f6e22')", "STR:'Don\"'"),
        ("quote(x'446f6e5c22')", "STR:'Don\\\\\"'"),
        ("quote(x'5c27')", "STR:'\\\\\\''"),
        ("quote(x'5c22')", "STR:'\\\\\"'"),
        ("quote('萌萌哒(๑•ᴗ•๑)😊')", "STR:'萌萌哒(๑•ᴗ•๑)😊'"),
        ("quote('㍿㌍㍑㌫')", "STR:'㍿㌍㍑㌫'"),
        ("quote(x'001a')", "STR:'\\0\\Z'"),
        ("quote(null)", "STR:NULL"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
}

#[test]
fn make_set_source_vectors_preserve_signed_bit_masks() {
    // pkg/expression/builtin_string_test.go:2045 TestMakeSet
    assert_eq!(e("make_set(1, 'a', 'b', 'c')"), "STR:a");
    assert_eq!(
        e("make_set(5, 'hello', 'nice', 'world')"),
        "STR:hello,world"
    );
    assert_eq!(
        e("make_set(5, 'hello', 'nice', null, 'world')"),
        "STR:hello"
    );
    assert_eq!(e("make_set(0, 'a', 'b', 'c')"), "STR:");
    assert_eq!(e("make_set(null, 'a', 'b', 'c')"), "NULL");
    assert_eq!(
        e("make_set(-100, 'hello', 'nice', 'abc', 'world')"),
        "STR:abc,world"
    );
    assert_eq!(
        e("make_set(-1, 'hello', 'nice', 'abc', 'world')"),
        "STR:hello,nice,abc,world"
    );
}

/// Regression: `bits` evaluating to the UNSIGNED domain -- a bitwise OR's
/// result, confirmed via `gorun` (`MAKE_SET(1|4,'a','b','c')` is `'a,c'`) --
/// used to fall through `make_set`'s `Datum::Int`-only match and answer
/// `NULL` instead of reading the same bit pattern. More set bits than
/// strings (`31` against 3 arguments) simply has nothing to match past the
/// last one, confirmed via the same run.
#[test]
fn make_set_reads_unsigned_bits_too() {
    assert_eq!(e("make_set(1|4, 'a', 'b', 'c')"), "STR:a,c");
    assert_eq!(e("make_set(31, 'a', 'b', 'c')"), "STR:a,b,c");
}

#[test]
fn field_source_vectors_preserve_numeric_and_string_comparison_modes() {
    // pkg/expression/builtin_string_test.go:1712 TestField
    for (expr, want) in [
        ("field('ej', 'Hej', 'ej', 'Heja', 'hej', 'foo')", "INT:2"),
        ("field('fo', 'Hej', 'ej', 'Heja', 'hej', 'foo')", "INT:0"),
        (
            "field('ej', 'Hej', 'ej', 'Heja', 'ej', 'hej', 'foo')",
            "INT:2",
        ),
        ("field(1, 2, 3, 11, 1)", "INT:4"),
        ("field(null, 2, 3, 11, 1)", "INT:0"),
        ("field(1.1e0, 2.1e0, 3.1e0, 11.1e0, 1.1e0)", "INT:4"),
        ("field(1.1e0, '2.1', '3.1', '11.1', '1.1')", "INT:4"),
        ("field('1.1a', 2.1e0, 3.1e0, 11.1e0, 1.1e0)", "INT:4"),
        ("field(1.10, 0, 11e-1)", "INT:2"),
        ("field('abc', 0, 1, 11.1e0, 1.1e0)", "INT:1"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
}

#[test]
fn field_mixed_arguments_select_one_real_signature() {
    // pkg/expression/builtin_string.go:2822 fieldFunctionClass selects
    // builtinFieldRealSig for a list containing both strings and integers.
    // Every argument is therefore compared through EvalReal: '1' and '01'
    // are equal numerically, even though they are different text values.
    assert_eq!(e("field('1', '01', 1)"), "INT:1");
    assert_eq!(e("field('1', '1x', 1)"), "INT:1");
}

#[test]
fn pad_source_vectors_preserve_unicode_empty_and_overflow_rules() {
    // pkg/expression/builtin_string_test.go:1747 TestLpad and :1789 TestRpad
    for (expr, want) in [
        ("lpad('hi', 5, '?')", "STR:???hi"),
        ("lpad('hi', 1, '?')", "STR:h"),
        ("lpad('hi', 0, '?')", "STR:"),
        ("lpad('hi', -1, '?')", "NULL"),
        ("lpad('hi', 1, '')", "STR:h"),
        ("lpad('hi', 5, '')", "STR:"),
        ("lpad('hi', 5, 'ab')", "STR:abahi"),
        ("lpad('hi', 6, 'ab')", "STR:ababhi"),
        ("lpad('中文', 5, '字符')", "STR:字符字中文"),
        ("lpad('中文', 1, 'a')", "STR:中"),
        ("lpad('中文', -5, '字符')", "NULL"),
        ("lpad('中文', 10, '')", "STR:"),
        ("lpad('1', 4611686018427387904, '1')", "NULL"),
        ("rpad('hi', 5, '?')", "STR:hi???"),
        ("rpad('hi', 1, '?')", "STR:h"),
        ("rpad('hi', 0, '?')", "STR:"),
        ("rpad('hi', -1, '?')", "NULL"),
        ("rpad('hi', 1, '')", "STR:h"),
        ("rpad('hi', 5, '')", "STR:"),
        ("rpad('hi', 5, 'ab')", "STR:hiaba"),
        ("rpad('hi', 6, 'ab')", "STR:hiabab"),
        ("rpad('中文', 5, '字符')", "STR:中文字符字"),
        ("rpad('中文', 1, 'a')", "STR:中"),
        ("rpad('中文', -5, '字符')", "NULL"),
        ("rpad('中文', 10, '')", "STR:"),
        ("rpad('1', 4611686018427387904, '1')", "NULL"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
}

#[test]
fn right_and_rpad_sig_source_vectors_preserve_scalar_boundaries() {
    // `TestStringRight` (pkg/expression/builtin_string_test.go:2719) is the
    // character-valued RIGHT path; the binary assertion below keeps its
    // separate byte signature visible without pretending a Go chunk column
    // or session field type exists in this evaluator.
    for (expr, want) in [
        ("right('helloworld', 5)", "STR:world"),
        ("right('helloworld', 10)", "STR:helloworld"),
        ("right('helloworld', 11)", "STR:helloworld"),
        ("right('helloworld', -1)", "STR:"),
        ("right('', 2)", "STR:"),
        ("right(NULL, 2)", "NULL"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
    assert_eq!(
        v("right(unhex('6162FF'), 1)"),
        Datum::new_collation_string_datum(vec![0xff], tidb_charset::Collation::Binary),
    );
    assert_eq!(
        string_fn::str_take(
            &[
                Datum::new_collation_string_datum(
                    vec![0x61, 0x62, 0xff],
                    tidb_charset::Collation::Binary,
                ),
                Datum::Int(1),
            ],
            false,
            true,
        )
        .unwrap(),
        Datum::new_bytes_datum(vec![0xff])
    );

    // The scalar value row in `TestRpadSig` (source line 1831) is the same
    // rune-based path as the existing RPAD table; the warning-producing
    // max-packet/vectorized row remains an explicit partial boundary.
    assert_eq!(e("rpad('abc', 6, '123')"), "STR:abc123");
    assert_eq!(e("rpad(NULL, 6, '123')"), "NULL");
    assert_eq!(e("rpad('abc', 6, NULL)"), "NULL");
    assert_eq!(
        string_packet::pad(
            &[
                Datum::new_bytes_datum(b"ab".to_vec()),
                Datum::Int(3),
                Datum::new_bytes_datum(vec![0xff]),
            ],
            false,
            true,
            3,
            &NoColumns,
        )
        .unwrap(),
        Datum::new_bytes_datum(vec![b'a', b'b', 0xff])
    );
    assert_eq!(
        string_packet::pad(&[], false, false, 0, &NoColumns),
        Err(EvalError::Unsupported("bad LPAD/RPAD arguments"))
    );
}

#[test]
fn repeat_source_vectors_preserve_uint_count_and_packet_boundary() {
    // pkg/expression/builtin_string_test.go:495 TestRepeat
    assert_eq!(e("repeat('a', 2)"), "STR:aa");
    for (expr, expected_len) in [
        ("repeat('a', 16777217)", 16_777_217usize),
        ("repeat('a', 16777216)", 16_777_216usize),
    ] {
        match v(expr) {
            Datum::String(value) => {
                assert_eq!(value.bytes().len(), expected_len, "{expr}");
                assert_eq!(value.bytes().first(), Some(&b'a'));
                assert_eq!(value.bytes().last(), Some(&b'a'));
            }
            other => panic!("{expr} returned {other:?}"),
        }
    }
    assert_eq!(e("repeat('a', -1)"), "STR:");
    assert_eq!(e("repeat('a', 0)"), "STR:");
    assert_eq!(e("repeat('a', cast(0 as unsigned))"), "STR:");
    assert_eq!(e("repeat(null, 2)"), "NULL");
    assert_eq!(e("repeat('a', null)"), "NULL");

    // `TestRepeatSig` constructs a custom 1000-byte max_allowed_packet and
    // checks warning counts.  The value-only evaluator has no warning/session
    // channel; its default 64 MiB boundary still preserves the representable
    // positive and Unicode repeat rows from that source table.
    assert_eq!(e("repeat('a', 6)"), "STR:aaaaaa");
    assert_eq!(v("repeat('毅', 6)").label(), "STR:毅毅毅毅毅毅");
    assert_eq!(
        v("repeat('毅', 334)").label().len(),
        "STR:".len() + 334 * "毅".len()
    );
    assert_eq!(v("repeat('a', 2147483647)"), Datum::Null);
}

#[test]
fn arithmetic() {
    assert_eq!(e("1 + 2 * 3"), "INT:7");
    assert_eq!(e("(1 + 2) * 3"), "INT:9");
    assert_eq!(e("7 DIV 2"), "INT:3");
    assert_eq!(e("7 MOD 3"), "INT:1");
    assert_eq!(e("- -5"), "INT:5");
    assert_eq!(e("~0"), "UINT:18446744073709551615");
}

#[test]
fn comparisons() {
    assert_eq!(e("1 = 1"), "INT:1");
    assert_eq!(e("2 < 1"), "INT:0");
    assert_eq!(e("1 <> 2"), "INT:1");
    assert_eq!(e("5 <=> 5"), "INT:1");
    // `types.CompareInt` retains both signedness bits: negative signed
    // values sort below every UInt, while same raw bits are not equal.
    assert_eq!(e("18446744073709551615 > -1"), "INT:1");
    assert_eq!(e("18446744073709551615 = -1"), "INT:0");
}

#[test]
fn builtin_functions() {
    assert_eq!(e("abs(-5)"), "INT:5");
    assert_eq!(e("sign(-3)"), "INT:-1");
    assert_eq!(e("least(3, 1, 2)"), "INT:1");
    assert_eq!(e("greatest(1, 2, 3)"), "INT:3");
    assert_eq!(e("least(5, 3, NULL, 1)"), "NULL");
    assert_eq!(e("coalesce(NULL, NULL, 7)"), "INT:7");
    assert_eq!(e("if(0, 10, 20)"), "INT:20");
    assert_eq!(e("if(NULL, 10, 20)"), "INT:20");
    assert_eq!(e("ifnull(NULL, 5)"), "INT:5");
    assert_eq!(e("nullif(3, 3)"), "NULL");
    assert_eq!(e("nullif(3, 4)"), "INT:3");
    // Nested calls fold too.
    assert_eq!(e("greatest(abs(-1), sign(-4), 0)"), "INT:1");
}

#[test]
fn string_functions() {
    assert_eq!(e("'hello'"), "STR:hello");
    assert_eq!(e("concat('a', 'b', 'c')"), "STR:abc");
    assert_eq!(e("concat('x', NULL)"), "NULL");
    assert_eq!(e("length('héllo')"), "INT:6"); // bytes
    assert_eq!(e("length(unhex('FF00'))"), "INT:2"); // arbitrary bytes
    assert_eq!(e("octet_length(unhex('FF00'))"), "INT:2");
    assert_eq!(e("char_length('héllo')"), "INT:5"); // chars
    assert_eq!(e("upper('abc')"), "STR:ABC");
    assert_eq!(e("left('hello', 3)"), "STR:hel");
    assert_eq!(e("right('hello', 2)"), "STR:lo");
    assert_eq!(e("substring('hello', 2, 3)"), "STR:ell");
    assert_eq!(e("concat('n=', 5)"), "STR:n=5"); // int coerced
    assert_eq!(e("if(1, 'yes', 'no')"), "STR:yes");
}

/// Complete representable rows from `TestLower` and `TestUpper` in
/// `pkg/expression/builtin_string_test.go`.  The seed evaluator has the
/// default UTF-8 text signature and an explicit binary signature: session
/// charset conversion (including GBK) is a separate metadata boundary, while
/// raw binary bytes must remain unchanged rather than being UTF-8-decoded.
#[test]
fn lower_upper_source_vectors_preserve_case_and_binary_boundaries() {
    for (expr, want) in [
        ("lower(NULL)", "NULL"),
        ("lower('ab')", "STR:ab"),
        ("lower(1)", "STR:1"),
        ("lower('one week’s time TEST')", "STR:one week’s time test"),
        (
            "lower(\"one week's time TEST\")",
            "STR:one week's time test",
        ),
        ("lower('ABC测试DEF')", "STR:abc测试def"),
        ("lower('ABCテストDEF')", "STR:abcテストdef"),
        ("upper(NULL)", "NULL"),
        ("upper('ab')", "STR:AB"),
        ("upper(1)", "STR:1"),
        ("upper('one week’s time TEST')", "STR:ONE WEEK’S TIME TEST"),
        (
            "upper(\"one week's time TEST\")",
            "STR:ONE WEEK'S TIME TEST",
        ),
        ("upper('abc测试def')", "STR:ABC测试DEF"),
        ("upper('abcテストdef')", "STR:ABCテストDEF"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
    assert_eq!(
        builtin("lower", &[Datum::new_bytes_datum(vec![b'A', 0xff])]).unwrap(),
        Datum::new_bytes_datum(vec![b'A', 0xff])
    );
    assert_eq!(
        builtin("upper", &[Datum::new_bytes_datum(vec![b'a', 0xff])]).unwrap(),
        Datum::new_bytes_datum(vec![b'a', 0xff])
    );
}

/// Complete representable rows from `TestStrcmp` in
/// `pkg/expression/builtin_string_test.go`.  The Go source uses the selected
/// string collation; this seed keeps the default byte-wise comparison while
/// preserving ETString numeric coercion and arbitrary binary input.  Session
/// collation changes and the injected harness error remain explicit partial
/// boundaries.
#[test]
fn strcmp_source_vectors_preserve_coercion_and_nulls() {
    for (expr, want) in [
        ("strcmp('123', '123')", "INT:0"),
        ("strcmp('123', '1')", "INT:1"),
        ("strcmp('1', '123')", "INT:-1"),
        ("strcmp('123', '45')", "INT:-1"),
        ("strcmp(123, '123')", "INT:0"),
        ("strcmp('12.34', 12.34)", "INT:0"),
        ("strcmp(NULL, '123')", "NULL"),
        ("strcmp('123', NULL)", "NULL"),
        ("strcmp('', '123')", "INT:-1"),
        ("strcmp('123', '')", "INT:1"),
        ("strcmp('', '')", "INT:0"),
        ("strcmp('', NULL)", "NULL"),
        ("strcmp(NULL, '')", "NULL"),
        ("strcmp(NULL, NULL)", "NULL"),
        ("strcmp('123 ', '123')", "INT:0"),
        ("strcmp(123, '123 ')", "INT:0"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
    assert_eq!(
        builtin("strcmp", &[Datum::new_bytes_datum(vec![0xff]), Datum::new_bytes_datum(vec![0x00]),]).unwrap(),
        Datum::Int(1)
    );
    assert_eq!(
        builtin("strcmp", &[
            Datum::new_bytes_datum(b"a".to_vec()),
            Datum::new_bytes_datum(b"a ".to_vec()),
        ])
        .unwrap(),
        Datum::Int(-1)
    );
    assert_eq!(
        builtin("strcmp", &[
            Datum::new_string_datum("a ".to_string()),
            Datum::new_bytes_datum(b"a".to_vec()),
        ])
        .unwrap(),
        Datum::Int(1)
    );
}

/// Complete representable rows from `TestLeft` and `TestRight` in
/// `pkg/expression/builtin_string_test.go`.  Numeric-prefix count coercion,
/// Unicode character slicing, NULL propagation, and binary byte slicing are
/// all scalar value behavior; the injected Go error datum and FieldType/
/// warning state remain outside this evaluator.
#[test]
fn left_right_source_vectors_preserve_count_and_byte_boundaries() {
    for (expr, want) in [
        ("left('abcde', 3)", "STR:abc"),
        ("left('abcde', 0)", "STR:"),
        ("left('abcde', 1.2)", "STR:a"),
        ("left('abcde', 1.9)", "STR:ab"),
        ("left('abcde', -1)", "STR:"),
        ("left('abcde', 100)", "STR:abcde"),
        ("left('abcde', NULL)", "NULL"),
        ("left(NULL, 3)", "NULL"),
        ("left('abcde', '3')", "STR:abc"),
        ("left('abcde', 'a')", "STR:"),
        ("left(1234, 3)", "STR:123"),
        ("left(12.34, 3)", "STR:12."),
        ("right('abcde', 3)", "STR:cde"),
        ("right('abcde', 0)", "STR:"),
        ("right('abcde', 1.2)", "STR:e"),
        ("right('abcde', 1.9)", "STR:de"),
        ("right('abcde', -1)", "STR:"),
        ("right('abcde', 100)", "STR:abcde"),
        ("right('abcde', NULL)", "NULL"),
        ("right(NULL, 1)", "NULL"),
        ("right('abcde', '3')", "STR:cde"),
        ("right('abcde', 'a')", "STR:"),
        ("right(1234, 3)", "STR:234"),
        ("right(12.34, 3)", "STR:.34"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
    assert_eq!(
        v("left(unhex('0102'), 1)"),
        Datum::new_collation_string_datum(vec![0x01], tidb_charset::Collation::Binary),
    );
    assert_eq!(
        v("right(unhex('0102'), 1)"),
        Datum::new_collation_string_datum(vec![0x02], tidb_charset::Collation::Binary),
    );
    assert_eq!(e("left('你好世界', 2)"), "STR:你好");
    assert_eq!(e("right('你好世界', 2)"), "STR:世界");
}

/// Complete representable rows from `TestReplace` in
/// `pkg/expression/builtin_string_test.go`.  REPLACE evaluates every operand
/// through Go's byte-preserving `EvalString`; the direct binary assertion
/// keeps invalid UTF-8 and embedded NULs on that same path instead of forcing
/// a Rust text decode.
#[test]
fn replace_source_vectors_preserve_byte_coercion() {
    for (expr, want) in [
        (
            "replace('www.mysql.com', 'mysql', 'pingcap')",
            "STR:www.pingcap.com",
        ),
        ("replace('www.mysql.com', 'w', 1)", "STR:111.mysql.com"),
        ("replace(1234, 2, 55)", "STR:15534"),
        ("replace('', 'a', 'b')", "STR:"),
        ("replace('abc', '', 'd')", "STR:abc"),
        ("replace('aaa', 'a', '')", "STR:"),
        ("replace(NULL, 'a', 'b')", "NULL"),
        ("replace('a', NULL, 'b')", "NULL"),
        ("replace('a', 'b', NULL)", "NULL"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
    assert_eq!(
        string_fn::replace(&[
            Datum::new_bytes_datum(vec![0xff, 0x00, b'a']),
            Datum::new_bytes_datum(vec![0xff]),
            Datum::new_bytes_datum(vec![0xfe, b'b']),
        ])
        .unwrap(),
        Datum::new_bytes_datum(vec![0xfe, b'b', 0x00, b'a'])
    );
    assert!(string_fn::replace(&[
        Datum::new_string_datum("abc".to_string()),
        Datum::new_string_datum("a".to_string()),
    ])
    .is_err());
}

/// Complete representable rows from `TestSubstringIndex` in
/// `pkg/expression/builtin_string_test.go`.  The source signature is
/// `ETString, ETString, ETInt`, so string/decimal counts use the shared
/// numeric-prefix/rounding coercion rather than an integer-literal-only path.
#[test]
fn substring_index_source_vectors_preserve_count_and_bytes() {
    for (expr, want) in [
        (
            "substring_index('www.pingcap.com', '.', 2)",
            "STR:www.pingcap",
        ),
        (
            "substring_index('www.pingcap.com', '.', -2)",
            "STR:pingcap.com",
        ),
        ("substring_index('www.pingcap.com', '.', 0)", "STR:"),
        (
            "substring_index('www.pingcap.com', '.', 100)",
            "STR:www.pingcap.com",
        ),
        (
            "substring_index('www.pingcap.com', '.', -100)",
            "STR:www.pingcap.com",
        ),
        ("substring_index('www.pingcap.com', 'd', 0)", "STR:"),
        (
            "substring_index('www.pingcap.com', 'd', 1)",
            "STR:www.pingcap.com",
        ),
        (
            "substring_index('www.pingcap.com', 'd', -1)",
            "STR:www.pingcap.com",
        ),
        ("substring_index('www.pingcap.com', '', 0)", "STR:"),
        ("substring_index('www.pingcap.com', '', 1)", "STR:"),
        ("substring_index('www.pingcap.com', '', -1)", "STR:"),
        ("substring_index('www.pingcap.com', '', NULL)", "NULL"),
        ("substring_index('', '.', 0)", "STR:"),
        ("substring_index('', '.', 1)", "STR:"),
        ("substring_index('', '.', -1)", "STR:"),
        ("substring_index('aaaaa', 'aa', -1)", "STR:a"),
        ("substring_index('aaaaa', 'aa', -2)", "STR:aaa"),
        ("substring_index('ababa', 'aba', -1)", "STR:ba"),
        ("substring_index('::a::b::', '::', -2)", "STR:b::"),
        ("substring_index(NULL, '.', 1)", "NULL"),
        ("substring_index('www.pingcap.com', NULL, 1)", "NULL"),
        ("substring_index('www.pingcap.com', '.', NULL)", "NULL"),
        (
            "substring_index('www.pingcap.com', '.', '2')",
            "STR:www.pingcap",
        ),
        (
            "substring_index('www.pingcap.com', '.', 2.5)",
            "STR:www.pingcap.com",
        ),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
    assert_eq!(
        string_fn::substring_index(&[
            Datum::new_bytes_datum(b"a\xffb\xffc".to_vec()),
            Datum::new_bytes_datum(vec![0xff]),
            Datum::Int(-2),
        ])
        .unwrap(),
        Datum::new_bytes_datum(b"b\xffc".to_vec())
    );
    assert_eq!(
        string_fn::substring_index(&[
            Datum::new_string_datum("a".to_string()),
            Datum::new_string_datum(".".to_string()),
        ]),
        Err(EvalError::Unsupported("bad SUBSTRING_INDEX arity"))
    );
    assert_eq!(
        string_fn::substring_index(&[
            Datum::new_string_datum("a.b.c".to_string()),
            Datum::new_string_datum(".".to_string()),
            Datum::UInt(i64::MAX as u64 + 1),
        ])
        .unwrap(),
        Datum::new_string_datum("a.b.c".to_string())
    );
    assert_eq!(
        string_fn::substring_index(&[
            Datum::new_string_datum("a.b.c".to_string()),
            Datum::new_string_datum(".".to_string()),
            Datum::Int(i64::MIN),
        ])
        .unwrap(),
        Datum::new_string_datum("a.b.c".to_string())
    );
}

/// Complete scalar rows from `TestTrim`.  TRIM removes repeated whole byte
/// prefixes/suffixes, and only ASCII space is implicit for the one-argument
/// form; tabs, CR, and LF remain ordinary payload bytes exactly as in Go.
#[test]
fn trim_source_vectors_preserve_direction_and_whole_remstr() {
    use tidb_ast::TrimDirection;
    for (expr, want) in [
        ("trim('   bar   ')", "STR:bar"),
        ("trim('')", "STR:"),
        ("trim(NULL)", "NULL"),
        ("trim('x' from 'xxxbarxxx')", "STR:bar"),
        ("trim('x' from 'bar')", "STR:bar"),
        ("trim('' from '   bar   ')", "STR:   bar   "),
        ("trim('x' from '')", "STR:"),
        ("trim(NULL from 'bar')", "NULL"),
        ("trim('x' from NULL)", "NULL"),
        ("trim(leading 'x' from 'xxxbarxxx')", "STR:barxxx"),
        ("trim(trailing 'xyz' from 'barxxyz')", "STR:barx"),
        ("trim(both 'x' from 'xxxbarxxx')", "STR:bar"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
    assert_eq!(
        string_fn::trim_value(
            Some(b"\t   bar   \n".to_vec()),
            Some(b" ".to_vec()),
            TrimDirection::Both,
            false,
        ),
        Datum::new_string_datum(b"\t   bar   \n".to_vec())
    );
    assert_eq!(
        string_fn::trim_value(
            Some(b"\r   bar   \t".to_vec()),
            Some(b" ".to_vec()),
            TrimDirection::Both,
            false,
        ),
        Datum::new_string_datum(b"\r   bar   \t".to_vec())
    );
    assert_eq!(
        string_fn::trim_value(
            Some(b"   \tbar\n     ".to_vec()),
            Some(b" ".to_vec()),
            TrimDirection::Both,
            false,
        ),
        Datum::new_string_datum(b"\tbar\n".to_vec())
    );
    assert_eq!(
        string_fn::trim_value(
            Some(b"xxxbarxxx".to_vec()),
            Some(b"x".to_vec()),
            TrimDirection::Leading,
            false,
        ),
        Datum::new_string_datum("barxxx".to_string())
    );
    assert_eq!(
        string_fn::trim_value(
            Some(b"barxxyz".to_vec()),
            Some(b"xyz".to_vec()),
            TrimDirection::Trailing,
            false,
        ),
        Datum::new_string_datum("barx".to_string())
    );
    assert_eq!(
        string_fn::trim_value(
            Some(b"\x20\xff\x20".to_vec()),
            Some(vec![0x20]),
            TrimDirection::Both,
            true,
        ),
        Datum::new_bytes_datum(vec![0xff])
    );
    let repeated = b"aba".repeat(43);
    let value = [repeated.as_slice(), b"ba\xffab", &repeated].concat();
    assert_eq!(
        string_fn::trim_value(Some(value), Some(b"aba".to_vec()), TrimDirection::Both, true),
        Datum::new_bytes_datum(b"ba\xffab")
    );
    assert_eq!(
        string_fn::trim_value(Some(b"bar".to_vec()), None, TrimDirection::Both, false,),
        Datum::Null
    );
    assert_eq!(
        string_fn::trim_value(Some(b"bar".to_vec()), None, TrimDirection::Leading, false,),
        Datum::Null
    );
}

#[test]
fn trim_retains_large_binary_string_when_the_input_chunk_is_reused() {
    use crate::expression::Expression;

    let mut field = tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::VarString);
    field.set_charset_name("binary");
    field.set_collation_name("binary");
    let mut column = crate::column::Column::new(1, field.clone());
    column.index = 0;
    let expr = crate::new_function::new_function_base(
        &crate::NoColumns,
        "trim",
        field.clone(),
        vec![
            Expression::Column(column),
            Expression::Constant(crate::constant::Constant::new(
                Datum::new_string_datum("x"),
                field.clone(),
            )),
        ],
    )
    .unwrap();
    let mut chunk = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(&[field], 1);
    let payload = vec![0xff; 8192];
    chunk.append_bytes(0, &[b"x", payload.as_slice(), b"x"].concat());
    let row = chunk.get_row(0);
    let trimmed = expr.eval(&crate::NoColumns, row).unwrap();
    assert_eq!(
        trimmed.go_bytes().as_ptr(),
        row.try_borrow_var_bytes(0).unwrap()[1..].as_ptr()
    );

    chunk.reset();
    chunk.append_bytes(0, &vec![b'z'; payload.len() + 2]);
    assert_eq!(trimmed, Datum::new_string_datum(payload));
}

#[test]
fn scalar_space_trims_retain_selected_bytes_from_an_aliased_column() {
    use crate::expression::Expression;
    use tidb_charset::Collation;
    use tidb_datatype::{FieldType, FieldTypeCode};

    let field = FieldType::new(FieldTypeCode::VarString).with_collation(Collation::Binary);
    let mut column = crate::column::Column::new(1, field.clone());
    column.index = 1;
    let column = Expression::Column(column);
    let mut chunk =
        tidb_chunk::chunk::Chunk::new_chunk_with_capacity(&[field.clone(), field.clone()], 2);
    let middle = vec![0xff; 8192];
    let input = [b"  ".as_slice(), &middle, b" "].concat();
    chunk.append_bytes(0, &input);
    chunk.append_null(0);
    chunk.make_ref(0, 1);
    let base = chunk.get_row(0).get_bytes(1).as_ptr();

    let mut results = Vec::new();
    for (name, span) in [
        ("trim", 2..input.len() - 1),
        ("ltrim", 2..input.len()),
        ("rtrim", 0..input.len() - 1),
    ] {
        let expr = crate::new_function::new_function_base(
            &crate::NoColumns,
            name,
            field.clone(),
            vec![column.clone()],
        )
        .unwrap();
        let result = expr.eval(&crate::NoColumns, chunk.get_row(0)).unwrap();
        assert_eq!(
            result.go_bytes().as_ptr(),
            base.wrapping_add(span.start),
            "{name}"
        );
        if name != "trim" {
            assert_eq!(
                result,
                Datum::new_collation_string_datum(&input[span.clone()], Collation::Binary),
                "{name}"
            );
        }
        assert_eq!(
            expr.eval(&crate::NoColumns, chunk.get_row(1)).unwrap(),
            Datum::Null
        );
        results.push((result, span));
    }

    chunk.reset();
    chunk.append_bytes(0, &vec![b'z'; input.len()]);
    for (result, span) in results {
        assert_eq!(result.go_bytes(), &input[span]);
    }
}

#[test]
fn scalar_slices_retain_wide_binary_results_and_use_the_return_collation() {
    use crate::expression::Expression;
    use tidb_datatype::{FieldType, FieldTypeCode};

    let mut field = FieldType::new(FieldTypeCode::VarString);
    field.set_charset_name("binary");
    field.set_collation_name("binary");
    let mut column = crate::column::Column::new(1, field.clone());
    column.index = 1;
    let column = Expression::Column(column);
    let integer = |value| {
        Expression::Constant(crate::constant::Constant::new(
            Datum::Int(value),
            FieldType::new(FieldTypeCode::LongLong),
        ))
    };
    let delimiter = Expression::Constant(crate::constant::Constant::new(
        Datum::new_string_datum("|"),
        field.clone(),
    ));
    let fields = [field.clone(), field.clone()];
    let mut chunk = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(&fields, 2);
    let middle = vec![b'x'; tidb_chunk::column::Column::MIN_RETAINED_CELL_BYTES];
    let input = [b"\xff\x80|".as_slice(), &middle, b"|\0z\xff"].concat();
    chunk.append_bytes(0, &input);
    chunk.append_null(0);
    chunk.make_ref(0, 1);

    let binary_string = |bytes: &[u8]| {
        Datum::new_collation_string_datum(bytes, tidb_charset::Collation::Binary)
    };
    for (name, tail, expected) in [
        ("left", vec![integer(2)], binary_string(b"\xff\x80")),
        ("right", vec![integer(2)], binary_string(b"z\xff")),
        (
            "substring",
            vec![integer(2), integer(2)],
            binary_string(b"\x80|"),
        ),
        (
            "substring_index",
            vec![delimiter.clone(), integer(1)],
            binary_string(b"\xff\x80"),
        ),
    ] {
        let mut args = vec![column.clone()];
        args.extend(tail);
        let expr =
            crate::new_function::new_function_base(&crate::NoColumns, name, field.clone(), args)
                .unwrap();
        assert_eq!(
            expr.eval(&crate::NoColumns, chunk.get_row(0)).unwrap(),
            expected,
            "{name}"
        );
        assert_eq!(
            expr.eval(&crate::NoColumns, chunk.get_row(1)).unwrap(),
            Datum::Null,
            "{name}"
        );
    }

    let width = middle.len();
    let base = chunk.column(1).get_bytes(0).as_ptr();
    let mut snapshots = Vec::new();
    for (name, tail, range) in [
        ("left", vec![integer(width as i64)], 0..width),
        (
            "right",
            vec![integer(width as i64)],
            input.len() - width..input.len(),
        ),
        ("substring", vec![integer(2), integer(width as i64)], 1..1 + width),
        ("substring_index", vec![delimiter, integer(2)], 0..3 + width),
    ] {
        let mut args = vec![column.clone()];
        args.extend(tail);
        let expr =
            crate::new_function::new_function_base(&crate::NoColumns, name, field.clone(), args)
                .unwrap();
        let result = expr.eval(&crate::NoColumns, chunk.get_row(0)).unwrap();
        assert_eq!(result.go_bytes().as_ptr(), base.wrapping_add(range.start), "{name}");
        snapshots.push((result, range));
    }
    chunk.reset();
    chunk.append_bytes(0, &vec![b'z'; input.len()]);
    for (result, range) in snapshots {
        assert_eq!(result, binary_string(&input[range]));
    }
}

/// Scalar and binary rows from `pkg/expression/builtin_string_test.go:169
/// TestConcat`.  Go's `EvalString` boundary is byte-preserving: numeric
/// values stringify, any `NULL` propagates, and a binary/hex argument keeps
/// invalid UTF-8 octets in the result.  Date/time and injected-error rows in
/// the source table require value domains this seed evaluator does not yet
/// expose; the direct byte test keeps that boundary explicit instead of
/// decoding arbitrary bytes through UTF-8.
#[test]
fn concat_source_vectors_preserve_scalar_and_binary_coercion() {
    for (expr, want) in [
        ("concat(null)", "NULL"),
        (
            "concat('a', 'b', 1, 2, 1.1, 1.2, cast(1.1 as decimal(3, 1)))",
            "STR:ab121.11.21.1",
        ),
        ("concat('a', 'b', null, 'c')", "NULL"),
        ("concat(0xFF, 'a')", "STR_HEX:FF61"),
        ("concat('a', unhex('FF00'))", "STR_HEX:61FF00"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
    assert_eq!(
        string_fn::concat_with_context(&[Datum::new_bytes_datum(vec![0xff]), Datum::new_string_datum("a")], &NoColumns).unwrap(),
        Datum::new_string_datum(vec![0xff, b'a'])
    );
    assert!(string_fn::concat_with_context(&[], &NoColumns).is_err());
}

/// Scalar and separator rows from
/// `pkg/expression/builtin_string_test.go:273 TestConcatWS`.  `NULL` as the
/// separator propagates; later `NULL` values are skipped while empty strings
/// remain real fields.  The separator and values use the same byte-preserving
/// `EvalString` coercion as CONCAT.
#[test]
fn concat_ws_source_vectors_preserve_separator_and_null_rules() {
    for (expr, want) in [
        ("concat_ws(null, null)", "NULL"),
        ("concat_ws(null, 'a', 'b')", "NULL"),
        (
            "concat_ws(',', 'a', 'b', 'hello', '$^%')",
            "STR:a,b,hello,$^%",
        ),
        ("concat_ws('|', 'a', null, 'b', 'c')", "STR:a|b|c"),
        ("concat_ws(',', 'a', ',', 'b', 'c')", "STR:a,,,b,c"),
        (
            "concat_ws(',', 'a', 'b', 1, 2, 1.1, 0.11, cast(1.1 as decimal(3, 1)))",
            "STR:a,b,1,2,1.1,0.11,1.1",
        ),
        ("concat_ws(0x2c, 0x61, 'b')", "STR:a,b"),
        ("concat_ws(',', 'a', '')", "STR:a,"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
    assert_eq!(
        string_fn::concat_ws(&[
            Datum::new_bytes_datum(vec![b'|']),
            Datum::new_bytes_datum(vec![0xff]),
            Datum::Null,
            Datum::new_string_datum("b"),
        ])
        .unwrap(),
        Datum::new_string_datum(vec![0xff, b'|', b'b'])
    );
    assert!(string_fn::concat_ws(&[]).is_err());
    assert!(string_fn::concat_ws(&[Datum::new_string_datum(",")]).is_err());
}

#[test]
fn concat_signature_source_rows_preserve_scalar_results() {
    // `TestConcatSig` (pkg/expression/builtin_string_test.go:225) uses
    // chunk-column metadata to exercise max_allowed_packet warnings. Its
    // ordinary scalar rows still belong to the same byte-preserving CONCAT
    // evaluator and are asserted here; warning/session state stays partial.
    for (expr, want) in [
        ("concat('a', 'b')", "STR:ab"),
        ("concat('中', 'a')", "STR:中a"),
        ("concat('中文', 'a')", "STR:中文a"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }

    // `TestConcatWSSig` (source line 345) has the same vectorized warning
    // boundary. The value-domain rows are separator joins with Unicode text.
    for (expr, want) in [
        ("concat_ws(',', 'a', 'b')", "STR:a,b"),
        ("concat_ws(',', '中', 'a')", "STR:中,a"),
        ("concat_ws(',', '中文', 'a')", "STR:中文,a"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
}

#[test]
fn instr_source_vectors_preserve_string_coercion_and_nulls() {
    // pkg/expression/builtin_string_test.go:1968 TestInstr. INSTR(str,
    // substr) shares the same 1-indexed character position contract as the
    // two-argument LOCATE path, but this test exercises the public dispatch.
    for (expr, want) in [
        ("instr('foobarbar', 'bar')", "INT:4"),
        ("instr('xbar', 'foobar')", "INT:0"),
        ("instr(123456234, 234)", "INT:2"),
        ("instr(123456, 567)", "INT:0"),
        ("instr(1e10, 1e2)", "INT:1"),
        ("instr(1.234, '.234')", "INT:2"),
        ("instr(1.234, '')", "INT:1"),
        ("instr('', 123)", "INT:0"),
        ("instr('', '')", "INT:1"),
        ("instr('中文美好', '美好')", "INT:3"),
        ("instr('中文美好', '世界')", "INT:0"),
        ("instr('中文abc', 'a')", "INT:3"),
        ("instr('live long and prosper', 'long')", "INT:6"),
        ("instr('not binary string', 'binary')", "INT:5"),
        ("instr('upper case', 'upper')", "INT:1"),
        ("instr('UPPER CASE', 'CASE')", "INT:7"),
        ("instr('中文abc', 'abc')", "INT:3"),
        ("instr('foobar', NULL)", "NULL"),
        ("instr(NULL, 'foobar')", "NULL"),
        ("instr(NULL, NULL)", "NULL"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
    // Valid binary bytes still use the same position in this value domain;
    // invalid-byte/session collation signatures remain explicit boundaries.
    assert_eq!(e("instr(unhex('666f6f626172'), unhex('626172'))"), "INT:4");
}

#[test]
fn predicates() {
    // IN with a match / no match / negation.
    assert_eq!(e("2 in (1, 2, 3)"), "INT:1");
    assert_eq!(e("5 in (1, 2, 3)"), "INT:0");
    assert_eq!(e("5 not in (1, 2, 3)"), "INT:1");
    assert_eq!(e("'b' in ('a', 'b')"), "INT:1");
    // IN three-valued logic: a NULL in the list (no match) is NULL, but a
    // real match still wins over the NULL.
    assert_eq!(e("5 in (1, NULL, 3)"), "NULL");
    assert_eq!(e("1 in (1, NULL)"), "INT:1");
    assert_eq!(e("NULL in (1, 2)"), "NULL");
    // BETWEEN and NOT BETWEEN.
    assert_eq!(e("5 between 1 and 10"), "INT:1");
    assert_eq!(e("5 between 6 and 10"), "INT:0");
    assert_eq!(e("5 not between 6 and 10"), "INT:1");
    assert_eq!(e("NULL between 1 and 10"), "NULL");
    // IS always resolves to TRUE/FALSE, never NULL.
    assert_eq!(e("NULL is null"), "INT:1");
    assert_eq!(e("1 is null"), "INT:0");
    assert_eq!(e("1 is not null"), "INT:1");
    assert_eq!(e("1 is true"), "INT:1");
    assert_eq!(e("0 is true"), "INT:0");
    assert_eq!(e("NULL is true"), "INT:0");
    assert_eq!(e("NULL is not true"), "INT:1");
    assert_eq!(e("0 is false"), "INT:1");
}

/// Bounded value-only slice of `pkg/expression/builtin_other_test.go`'s
/// `TestRowFunc`/`TestInFunc` rows.  The Go function-class test constructs a
/// four-argument row signature (it does not evaluate a bare row), while the
/// production Rust evaluator intentionally gives `ROW(...)` meaning only as
/// a comparison/`IN` operand.  Keeping the row inside those SQL contexts
/// proves the same source shape without inventing a standalone row value
/// domain.  Temporal, duration, JSON, collation-metadata, and vectorized
/// signatures remain explicit partial boundaries below.
#[test]
fn builtin_other_row_and_in_source_vectors() {
    assert_eq!(
        e("row('1', 1.2, true, 120) = row('1', 1.2, true, 120)"),
        "INT:1"
    );
    assert_eq!(e("row(1, 2) <> row(1, 3)"), "INT:1");
    assert_eq!(e("row(NULL, 2) <=> row(NULL, 2)"), "INT:1");
    assert_eq!(e("row(NULL, 2) <=> row(NULL, 3)"), "INT:0");
    assert_eq!(e("row(1, NULL) <=> row(1, 2)"), "INT:0");
    assert_eq!(chunk_e("(NULL, 2) <=> (NULL, 2)"), "INT:1");
    assert_eq!(chunk_e("(NULL, 2) <=> (NULL, 3)"), "INT:0");
    assert_eq!(chunk_e("(1, 2) = (1, 2)"), "INT:1");
    assert_eq!(chunk_e("(1, 2) <> (1, 3)"), "INT:1");
    assert_eq!(chunk_e("(1, 2) < (1, 3)"), "INT:1");
    assert_eq!(chunk_e("(1, 3) <= (1, 3)"), "INT:1");
    assert_eq!(chunk_e("(1, 4) > (1, 3)"), "INT:1");
    assert_eq!(chunk_e("(1, 3) >= (1, 3)"), "INT:1");
    assert_eq!(chunk_e("(0, NULL) < (1, NULL)"), "INT:1");
    assert_eq!(chunk_e("(1, NULL) < (1, 2)"), "NULL");
    assert_eq!(chunk_e("(1, 2) = (1, 2, 3)"), "OperandColumns(2)");
    assert_eq!(chunk_e("(1, 2) in ((1, 2), (3, 4))"), "INT:1");
    assert_eq!(chunk_e("(1, 2) not in ((1, 2), (3, 4))"), "INT:0");
    assert_eq!(chunk_e("(1, 2) in ((1, 3), (3, 4))"), "INT:0");
    assert_eq!(chunk_e("(1, 2) in ((1, 2, 3))"), "OperandColumns(2)");

    // Integer, unsigned-boundary, float, decimal, string, and NULL rows
    // from TestInFunc all stay in the seed Datum domain.
    for (expr, want) in [
        ("1 in (1, 2, 3)", "INT:1"),
        ("1 in (0, 2, 3)", "INT:0"),
        ("1 in (NULL, 2, 3)", "NULL"),
        ("NULL in (NULL, 2, 3)", "NULL"),
        (
            "18446744073709551615 in (18446744073709551615, 2, 3)",
            "INT:1",
        ),
        ("-1 in (18446744073709551615, 2, 3)", "INT:0"),
        ("1.1e0 in (1.1e0, 1.2e0, 1.3e0)", "INT:1"),
        ("1.1e0 in (1.2e0, 1.3e0)", "INT:0"),
        ("123.121 in (123.122, 123.123)", "INT:0"),
        ("123.121 in (123.122, 123.121)", "INT:1"),
        ("'1.1' in ('1.1', '1.2', '1.3')", "INT:1"),
        ("'1.1' in ('1.2', '1.3')", "INT:0"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
}

/// The source `TestTypeConversion` asks `BuildGetVarFunction` to convert an
/// integer user variable to DECIMAL and DOUBLE.  Rust's seed evaluator does
/// not yet expose Go's build-time FieldType/function-class seam, so this test
/// keeps the same stored-user-variable values and verifies the production
/// CAST conversion path explicitly.  The evidence remains PARTIAL until
/// typed user-variable retrieval is represented by the session contract.
#[test]
fn builtin_other_type_conversion_source_scalars() {
    struct UserVar(Datum);

    impl Columns for UserVar {
        fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
            None
        }

        fn get_user_var_val(&self, name: &str) -> Option<Datum> {
            (name.eq_ignore_ascii_case("a")).then(|| self.0.clone())
        }
    }

    fn eval_user_expr(sql: &str, resolver: &UserVar) -> String {
        let stmt = tidb_parser::parse(&format!("select {sql}")).expect("parse");
        let Stmt::Query(query) = stmt else {
            panic!("not query")
        };
        let QueryStmt::Select(s) = query.into_inner() else {
            panic!("not select")
        };
        let SelectField::Expr { expr, .. } = &s.fields[0] else {
            panic!("not expression")
        };
        eval_in(expr, resolver).expect("evaluate").label()
    }

    let resolver = UserVar(Datum::Int(3));
    assert_eq!(eval_user_expr("cast(@a as decimal)", &resolver), "DEC:3");
    assert_eq!(eval_user_expr("cast(@a as double)", &resolver), "FLOAT:3");
}

#[test]
fn like_predicate() {
    // Anchored, prefix, suffix, and infix `%`.
    assert_eq!(e("'abc' like 'abc'"), "INT:1");
    assert_eq!(e("'abc' like 'a%'"), "INT:1");
    assert_eq!(e("'abc' like '%c'"), "INT:1");
    assert_eq!(e("'abc' like '%b%'"), "INT:1");
    assert_eq!(e("'abc' like 'a%d'"), "INT:0");
    // `_` matches exactly one character.
    assert_eq!(e("'abc' like 'a_c'"), "INT:1");
    assert_eq!(e("'abc' like 'a_'"), "INT:0");
    assert_eq!(e("'ac' like 'a_c'"), "INT:0");
    // Case-sensitive (utf8mb4_bin), and NOT LIKE.
    assert_eq!(e("'abc' like 'ABC'"), "INT:0");
    assert_eq!(e("'abc' not like 'a%'"), "INT:0");
    assert_eq!(e("'abc' not like 'x%'"), "INT:1");
    // NULL operands.
    assert_eq!(e("NULL like 'a%'"), "NULL");
    assert_eq!(e("'abc' like NULL"), "NULL");
    // Empty pattern matches only the empty string.
    assert_eq!(e("'' like ''"), "INT:1");
    assert_eq!(e("'a' like ''"), "INT:0");
    // A non-string operand, on EITHER side, is implicitly stringified
    // the same way `Datum::sql_string` renders it -- including a
    // `DECIMAL`'s declared scale (`12.50` stringifies to `"12.50"`,
    // not simplified to `"12.5"`).
    assert_eq!(e("2 like '2'"), "INT:1");
    assert_eq!(e("123 like '12%'"), "INT:1");
    assert_eq!(e("12.50 like '12.5'"), "INT:0");
    assert_eq!(e("12.50 like '12.50'"), "INT:1");
    assert_eq!(e("1.5e2 like '150'"), "INT:1");
    assert_eq!(e("-5 like '-5'"), "INT:1");
    assert_eq!(e("'2' like 2"), "INT:1");
    assert_eq!(e("123 like 12"), "INT:0");

    // The source matcher compiles an explicit ESCAPE byte exactly like
    // `pkg/util/stringutil.CompilePattern`: a custom byte quotes the next
    // character. ESCAPE '' passes byte zero to the source compiler: ordinary
    // escape characters become literals, while an embedded NUL still quotes
    // the following character. A trailing escape byte is retained as a
    // literal (the Go compiler leaves it in place when nothing follows).
    assert_eq!(e("'a' like '+a' escape '+'"), "INT:1");
    assert_eq!(e("'a+' like 'a+' escape '+'"), "INT:1");
    assert_eq!(e("'a+' like 'a++' escape '+'"), "INT:1");
    assert_eq!(e("'a' like 'a\\\\'"), "INT:0");
    assert_eq!(e("'a\\\\' like 'a\\\\'"), "INT:1");
    assert_eq!(e("'a' like 'a\\\\' escape ''"), "INT:0");
    assert_eq!(e("'a\\\\' like 'a\\\\' escape ''"), "INT:1");
    assert_eq!(e("'a_' like 'a\\0_' escape ''"), "INT:1");
}

#[test]
fn three_valued_logic() {
    assert_eq!(e("1 AND NULL"), "NULL");
    assert_eq!(e("0 AND NULL"), "INT:0");
    assert_eq!(e("1 OR NULL"), "INT:1");
    assert_eq!(e("0 OR NULL"), "NULL");
    assert_eq!(e("NOT NULL"), "NULL");
    assert_eq!(e("NULL <=> NULL"), "INT:1");
    assert_eq!(e("NULL <=> 1"), "INT:0");
    assert_eq!(e("NULL + 1"), "NULL");
}

/// Complete scalar source tables from `TestLogicAnd` (lines 127-146) and
/// `TestLogicOr` (lines 346-369) in `pkg/expression/builtin_op_test.go`.
/// The final injected-error row in each Go table uses an `errors.New` datum;
/// the seed evaluator deliberately has no error-valued `Datum`, so its
/// propagation contract is tracked as an explicit model boundary in the
/// porting ledger rather than fabricated as a SQL literal.
#[test]
fn logic_and_or_follow_tidb_source_tables() {
    for (sql, want) in [
        ("1 AND 1", "INT:1"),
        ("1 AND 0", "INT:0"),
        ("0 AND 1", "INT:0"),
        ("0 AND 0", "INT:0"),
        ("2 AND -1", "INT:1"),
        ("'a' AND '0'", "INT:0"),
        ("'a' AND '1'", "INT:0"),
        ("'1a' AND '0'", "INT:0"),
        ("'1a' AND '1'", "INT:1"),
        ("0 AND NULL", "INT:0"),
        ("NULL AND 0", "INT:0"),
        ("NULL AND 1", "NULL"),
        ("0.001 AND 0", "INT:0"),
        ("0.001 AND 1", "INT:1"),
        ("NULL AND 0.000", "INT:0"),
        ("NULL AND 0.001", "NULL"),
        ("0.000001 AND 0", "INT:0"),
        ("0.000001 AND 1", "INT:1"),
        ("0.000000 AND NULL", "INT:0"),
        ("0.000001 AND NULL", "NULL"),
        ("1 OR 1", "INT:1"),
        ("1 OR 0", "INT:1"),
        ("0 OR 1", "INT:1"),
        ("0 OR 0", "INT:0"),
        ("2 OR -1", "INT:1"),
        ("'a' OR '0'", "INT:0"),
        ("'a' OR '1'", "INT:1"),
        ("'1a' OR '0'", "INT:1"),
        ("'1a' OR '1'", "INT:1"),
        ("'0.0a' OR 0", "INT:0"),
        ("'0.0001a' OR 0", "INT:1"),
        ("1 OR NULL", "INT:1"),
        ("NULL OR 1", "INT:1"),
        ("NULL OR 0", "NULL"),
        ("0.000 OR 0", "INT:0"),
        ("0.001 OR 0", "INT:1"),
        ("NULL OR 0.000", "NULL"),
        ("NULL OR 0.001", "INT:1"),
        ("0.000000 OR 0", "INT:0"),
        ("0.000000 OR 1", "INT:1"),
        ("0.000000 OR NULL", "NULL"),
        ("0.000001 OR 0", "INT:1"),
        ("0.000001 OR 1", "INT:1"),
        ("0.000001 OR NULL", "INT:1"),
    ] {
        assert_eq!(e(sql), want, "{sql}");
    }
    assert!(tidb_parser::parse("select 1 AND").is_err());
    assert!(tidb_parser::parse("select 1 OR").is_err());
}

/// Source vectors from `TestLogicXor` in
/// `pkg/expression/builtin_op_test.go`: binary logical operators use ETInt
/// numeric-prefix coercion for strings, unlike ordinary string comparison.
#[test]
fn logic_xor_coerces_strings_and_preserves_three_valued_null() {
    for (sql, want) in [
        ("'a' XOR '0'", "INT:0"),
        ("'a' XOR '1'", "INT:1"),
        ("'1a' XOR '0'", "INT:1"),
        ("'1a' XOR '1'", "INT:0"),
        ("0.5000 XOR 0.4999", "INT:0"),
        ("0.5000 XOR 1.0", "INT:0"),
        ("0.4999 XOR 1.0", "INT:0"),
        ("NULL XOR 0.000", "NULL"),
        ("NULL XOR 0.001", "NULL"),
        ("0.000001 XOR 1", "INT:0"),
        ("0.000000 XOR NULL", "NULL"),
        ("0.000001 XOR NULL", "NULL"),
    ] {
        assert_eq!(e(sql), want, "{sql}");
    }
    // This guard proves ordinary string operators retain collation comparison
    // semantics after logical dispatch moved ahead of that branch.
    assert_eq!(e("'a' = '0'"), "INT:0");
    assert!(tidb_parser::parse("select 1 XOR").is_err());
}

/// Scalar rows from `pkg/expression/builtin_op_test.go`'s bitwise and unary
/// operator tables (`TestLeftShift`, `TestRightShift`, `TestBitXor`,
/// `TestBitOr`, `TestBitAnd`, `TestBitNeg`, and `TestUnaryNot`).  The Go
/// tables also inject an `errors.New` datum; the SQL evaluator has no error
/// value variant, so those rows remain an explicit non-SQL boundary.  Every
/// representable literal row is kept here so the source table cannot quietly
/// regress to a hand-picked happy path.
#[test]
fn bitwise_and_unary_source_vectors_match_tidb() {
    for (sql, want) in [
        // TestLeftShift.
        ("123 << 2", "UINT:492"),
        ("-123 << 2", "UINT:18446744073709551124"),
        ("NULL << 1", "NULL"),
        // TestRightShift.
        ("123 >> 2", "UINT:30"),
        ("-123 >> 2", "UINT:4611686018427387873"),
        ("NULL >> 1", "NULL"),
        // TestBitXor.
        ("123 ^ 321", "UINT:314"),
        ("-123 ^ 321", "UINT:18446744073709551300"),
        ("NULL ^ 1", "NULL"),
        // TestBitOr.
        ("123 | 321", "UINT:379"),
        ("-123 | 321", "UINT:18446744073709551557"),
        ("NULL | 1", "NULL"),
        // TestBitAnd.
        ("123 & 321", "UINT:65"),
        ("-123 & 321", "UINT:257"),
        ("NULL & 1", "NULL"),
        // TestBitNeg.
        ("~123", "UINT:18446744073709551492"),
        ("~-123", "UINT:122"),
        ("~NULL", "NULL"),
        // TestUnaryNot's numeric, string-prefix, decimal, and NULL rows.
        ("NOT 1", "INT:0"),
        ("NOT 0", "INT:1"),
        ("NOT 123", "INT:0"),
        ("NOT -123", "INT:0"),
        ("NOT '123'", "INT:0"),
        ("NOT 0.3e0", "INT:0"),
        ("NOT '0.3'", "INT:0"),
        ("NOT 0.3", "INT:0"),
        ("NOT NULL", "NULL"),
        // `!` is the alternate spelling of the same AST unary operator.
        ("!0", "INT:1"),
    ] {
        assert_eq!(e(sql), want, "{sql}");
    }
    assert!(tidb_parser::parse("select 1 <<").is_err());
    assert!(tidb_parser::parse("select 1 ^").is_err());
}

/// Scalar rows from `TestIsTrueOrFalse` in
/// `pkg/expression/builtin_op_test.go`.  TiDB builds these predicates over
/// the same numeric-prefix coercion as `EvalReal`: malformed text is zero,
/// while a non-zero decimal/real/string is true.  Typed duration/time/JSON
/// rows in the Go table require FieldType/session value domains and remain
/// explicit partial coverage rather than being replaced with SQL literals.
#[test]
fn is_true_and_false_source_vectors_use_numeric_prefix_truthiness() {
    for (sql, want) in [
        ("-12 IS TRUE", "INT:1"),
        ("-12 IS FALSE", "INT:0"),
        ("12 IS TRUE", "INT:1"),
        ("12 IS FALSE", "INT:0"),
        ("0 IS TRUE", "INT:0"),
        ("0 IS FALSE", "INT:1"),
        ("0.0e0 IS TRUE", "INT:0"),
        ("0.0e0 IS FALSE", "INT:1"),
        ("'aaa' IS TRUE", "INT:0"),
        ("'aaa' IS FALSE", "INT:1"),
        ("'' IS TRUE", "INT:0"),
        ("'' IS FALSE", "INT:1"),
        ("'0.3' IS TRUE", "INT:1"),
        ("'0.3' IS FALSE", "INT:0"),
        ("0.3e0 IS TRUE", "INT:1"),
        ("0.3e0 IS FALSE", "INT:0"),
        ("0.3 IS TRUE", "INT:1"),
        ("0.3 IS FALSE", "INT:0"),
        ("NULL IS TRUE", "INT:0"),
        ("NULL IS FALSE", "INT:0"),
    ] {
        assert_eq!(e(sql), want, "{sql}");
    }
}

#[test]
fn bitwise_and_div_by_zero() {
    assert_eq!(e("7 & 3"), "UINT:3");
    assert_eq!(e("1 << 4"), "UINT:16");
    assert_eq!(e("100 >> 2"), "UINT:25");
    // DIV / MOD by zero are NULL in MySQL.
    assert_eq!(e("10 DIV 0"), "NULL");
    assert_eq!(e("10 MOD 0"), "NULL");
}

#[test]
fn ast_integer_overflow_preserves_go_error_shape() {
    struct NoUnsignedSubtraction;

    impl Columns for NoUnsignedSubtraction {
        fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
            None
        }

        fn no_unsigned_subtraction(&self) -> bool {
            true
        }
    }

    assert_eq!(
        e("9223372036854775807 + 1"),
        "DataOutOfRange { value: \"BIGINT\", expression: \"(9223372036854775807 + 1)\" }"
    );
    assert_eq!(
        e("18446744073709551615 + 1"),
        "DataOutOfRange { value: \"BIGINT UNSIGNED\", expression: \"(18446744073709551615 + 1)\" }"
    );
    assert_eq!(
        e_with("0 - 18446744073709551615", &NoUnsignedSubtraction,),
        "DataOutOfRange { value: \"BIGINT\", expression: \"(0 - 18446744073709551615)\" }"
    );
}

#[test]
fn out_of_domain_is_unsupported() {
    // A user variable reference is NEVER an error (confirmed via
    // `gorun`: an unset/session-less `@x` reads as `NULL`, unlike
    // `@@sysvar`'s deliberately narrower, error-on-unknown-name
    // domain) — `eval`'s stateless `NoColumns` resolver has no
    // session at all, which `Columns::get_user_var_val`'s own default
    // collapses to the SAME `NULL` a real session's genuinely-unset
    // variable would give, not an error.
    assert_eq!(
        {
            let stmt = tidb_parser::parse("select @x").unwrap();
            let Stmt::Query(query) = stmt else {
                unreachable!()
            };
            let QueryStmt::Select(s) = query.into_inner() else {
                unreachable!()
            };
            let SelectField::Expr { expr, .. } = &s.fields[0] else {
                unreachable!()
            };
            eval(expr).unwrap()
        },
        Datum::Null
    );
    // An unsupported expression construct (a window function outside
    // its own evaluation context) is still a genuine error.
    assert!(matches!(
        {
            let stmt = tidb_parser::parse("select row_number() over ()").unwrap();
            let Stmt::Query(query) = stmt else {
                unreachable!()
            };
            let QueryStmt::Select(s) = query.into_inner() else {
                unreachable!()
            };
            let SelectField::Expr { expr, .. } = &s.fields[0] else {
                unreachable!()
            };
            eval(expr)
        },
        Err(EvalError::Unsupported(_))
    ));
}

#[test]
fn decimals() {
    // The literal's own scale is preserved verbatim; leading zeros in the
    // integer part are stripped; a numerically zero value never carries a
    // sign — MyDecimal's canonical string form.
    assert_eq!(e("3.14"), "DEC:3.14");
    assert_eq!(e("3.140"), "DEC:3.140");
    assert_eq!(e("010.500"), "DEC:10.500");
    assert_eq!(e("-0.0"), "DEC:0.0");
    assert_eq!(e(".5"), "DEC:0.5");
    assert_eq!(e("5."), "DEC:5");
    // Exact arithmetic: no float rounding error, unlike a binary float.
    assert_eq!(e("0.1 + 0.2"), "DEC:0.3");
    assert_eq!(e("3.14 + 2.1"), "DEC:5.24"); // scale = max(2, 1)
    assert_eq!(e("3.14 - 5"), "DEC:-1.86"); // Int promotes to decimal(0)
    assert_eq!(e("1.5 * 2"), "DEC:3.0"); // scale = 1 + 0
    assert_eq!(e("3.140 - 3.14"), "DEC:0.000"); // zero result: no sign
                                                // Equality ignores scale; ordering does not.
    assert_eq!(e("1.5 = 1.50"), "INT:1");
    assert_eq!(e("1.5 < 2"), "INT:1");
    // Truthiness (nonzero is truthy) is shared by NOT / IS TRUE|FALSE /
    // AND / OR / XOR.
    assert_eq!(e("not 0.0"), "INT:1");
    assert_eq!(e("0.0 is false"), "INT:1");
    assert_eq!(e("0.0 and 1"), "INT:0");
    // Builtins.
    assert_eq!(e("abs(-3.14)"), "DEC:3.14");
    assert_eq!(e("sign(-3.14)"), "INT:-1");
    assert_eq!(e("nullif(3.14, 3.140)"), "NULL"); // equal despite differing scale
    assert_eq!(e("least(1.5, 2.5, 0.5)"), "DEC:0.5");

    // DIV/MOD: exact via unsigned long division, truncating toward zero.
    // DIV's result is an Int; MOD's is a Decimal at max(scale_a, scale_b),
    // sign of the dividend.
    assert_eq!(e("3.14 div 2"), "INT:1");
    assert_eq!(e("3.14 mod 2"), "DEC:1.14");
    assert_eq!(e("-3.14 div 2"), "INT:-1"); // truncates toward zero, not floor
    assert_eq!(e("-3.14 mod 2"), "DEC:-1.14"); // remainder sign follows the dividend
    assert_eq!(e("5 div 2.5"), "INT:2"); // Int promotes to decimal
    assert_eq!(e("2.5 mod 5"), "DEC:2.5");
    assert_eq!(e("10 div 0.0"), "NULL"); // division by (decimal) zero
    assert_eq!(e("10 mod 0.0"), "NULL");
    // `/` grows the result scale by 4 past the DIVIDEND's own scale
    // (MySQL's div_precision_increment), regardless of the divisor's
    // own scale — confirmed via `goeval`, not assumed.
    assert_eq!(e("3.14 / 2"), "DEC:1.570000"); // scale 2+4=6
    assert_eq!(e("5 / 2.5"), "DEC:2.0000"); // scale 0+4=4, divisor's scale ignored
    assert_eq!(e("1.5 / 0"), "NULL"); // division by zero

    // Bitwise/shift: rounds to the nearest i64 first, ties away from
    // zero (not round-half-to-even), then applies the integer operator.
    assert_eq!(e("~3.14"), "UINT:18446744073709551612");
    assert_eq!(e("~3.5"), "UINT:18446744073709551611");
    assert_eq!(e("~2.5"), "UINT:18446744073709551612");
    assert_eq!(e("3.14 & 5"), "UINT:1");
    assert_eq!(e("3.14 << 1"), "UINT:6");
    assert_eq!(e("-1.5 & 3"), "UINT:2");
}

#[test]
fn floats() {
    // A literal round-trips via Rust's own f64 Display — confirmed
    // (by direct comparison, not assumed) to match Go's
    // strconv.FormatFloat(f, 'f', -1, 64) byte for byte across a wide
    // value range, so no custom formatting is needed, unlike Decimal.
    assert_eq!(e("1.5e2"), "FLOAT:150");
    assert_eq!(e("-1.5e2"), "FLOAT:-150");
    assert_eq!(e("-0.0e0"), "FLOAT:-0");
    // An Int or Decimal operand promotes to Float — the OPPOSITE
    // direction from how Decimal dominates Int (Float dominates
    // Decimal instead) — confirmed via goeval, not assumed: even a
    // Decimal-looking literal like `3.14` promotes once a Float is
    // anywhere in the expression.
    assert_eq!(e("1.5e2 + 1"), "FLOAT:151");
    assert_eq!(e("1.5e2 + 3.14"), "FLOAT:153.14");
    assert_eq!(e("1.5e2 / 2"), "FLOAT:75");
    assert_eq!(e("1.5e2 / 0"), "NULL");
    // A float literal that would overflow to infinity is rejected at
    // PARSE time (confirmed via godump restore: real TiDB rejects
    // `1e400`, the boundary is exactly f64::MAX), so an in-domain
    // Float value here is always finite by construction; an
    // ARITHMETIC result that overflows is instead a genuine
    // evaluation error (confirmed via goeval: `1e300 * 1e300`
    // errors, never silently becomes IEEE-754 infinity) — this is
    // the one case the differential corpus can't itself assert
    // (`ERR` goldens are skipped, not compared), so it's covered
    // directly here instead.
    assert_eq!(
        e("1e300 * 1e300"),
        "DataOutOfRange { value: \"DOUBLE\", expression: \"(1e+300 * 1e+300)\" }"
    );
    assert_eq!(e("1e-300 * 1e-300"), "FLOAT:0"); // underflow to zero is fine
                                                 // Bitwise/shift rounds to the nearest i64 first — but TIES TO
                                                 // EVEN, the OPPOSITE tie-breaking rule from Decimal's own `~`
                                                 // (ties away from zero) — confirmed via goeval, not assumed.
    assert_eq!(e("~2.5e0"), "UINT:18446744073709551613");
    assert_eq!(e("~3.5e0"), "UINT:18446744073709551611");
    // DIV truncates toward zero to an Int result, same as Int/Decimal.
    assert_eq!(e("1.007e2 div 3"), "INT:33");
    assert_eq!(e("-1.007e2 div 3"), "INT:-33");
    // LEAST/GREATEST promote their RESULT to the widest argument type
    // (a real bug caught by the differential corpus on the first
    // attempt, not assumed correct): the winning argument `2` is a
    // bare Int literal, but the result is still Float because
    // ANOTHER argument was Float.
    assert_eq!(e("least(1.5e2, 3.14, 2)"), "FLOAT:2");
    assert_eq!(e("greatest(1.5e2, 3.14, 2)"), "FLOAT:150");
    // NULLIF's equality reuses the same cross-type promotion, unlike
    // a hand-rolled same-type-only check.
    assert_eq!(e("nullif(150, 1.5e2)"), "NULL");
    assert_eq!(e("sign(0.0e0)"), "INT:0"); // unlike IEEE-754 signum, never 0
}

/// `TRANSLATE` was fully ported on both signatures and reachable from the AST
/// evaluator, but had no arm in the rewriter's result-type table, so the chunk
/// tier -- the one live SQL uses -- refused it outright. Go
/// `translateFunctionClass.getFunction` builds an `ETString` result whose flen
/// is argument 0's own. Captured from TiDB:
///
/// ```text
/// select translate('abcabc', 'ab', 'xy');  -> xycxyc
/// select translate('hello', 'lo', 'L');    -> heLL
/// ```
#[test]
fn translate_is_reachable_from_the_chunk_tier() {
    assert_eq!(chunk_e("translate('abcabc', 'ab', 'xy')"), "STR:xycxyc");
    assert_eq!(chunk_e("translate('hello', 'lo', 'L')"), "STR:heLL");
    assert_eq!(chunk_e("translate('中文测试', '中试', 'XY')"), "STR:X文测Y");
    assert_eq!(chunk_e("translate('abc', null, 'x')"), "NULL");
}

/// `WEIGHT_STRING` and `LOAD_FILE`, both previously refused outright.
///
/// `LOAD_FILE` is `builtinLoadFileSig.evalString`, which reads its argument
/// and then returns `"", true, nil` UNCONDITIONALLY -- TiDB has no
/// server-side file access, so every path is NULL and there is no
/// `secure_file_priv` policy to model. CAPTURED: `load_file('/etc/hosts')`
/// is NULL on a server whose own process can read that file.
///
/// `WEIGHT_STRING` is the collation SORT KEY surfaced to SQL -- what
/// `ORDER BY` actually compares. Every row below is CAPTURED from TiDB as
/// `HEX(...)`:
///
/// ```text
/// weight_string('a')                             -> 61
/// weight_string('A' collate utf8mb4_general_ci)  -> 0041
/// weight_string('ab' as char(1))                 -> 61
/// weight_string('ab' as char(4))                 -> 6162
/// weight_string('ab' as binary(4))               -> 61620000
/// weight_string('ab' as binary(1))               -> 61
/// weight_string('中')                             -> E4B8AD
/// weight_string(1) / weight_string(1 as char(2)) -> NULL
/// ```
///
/// `AS CHAR(4)` is `6162`, not `61622020`: the spaces are padded on before
/// the key is taken and `utf8mb4_bin` is PAD SPACE, so they are trimmed right
/// back off. `AS BINARY(4)` keeps its NUL padding because `binary` is not.
#[test]
fn weight_string_and_load_file_source_vectors() {
    for (sql, want) in [
        ("hex(weight_string('a'))", "STR:61"),
        (
            "hex(weight_string('A' collate utf8mb4_general_ci))",
            "STR:0041",
        ),
        ("hex(weight_string('ab' as char(1)))", "STR:61"),
        ("hex(weight_string('ab' as char(4)))", "STR:6162"),
        ("hex(weight_string('ab' as binary(4)))", "STR:61620000"),
        ("hex(weight_string('ab' as binary(1)))", "STR:61"),
        ("hex(weight_string('中'))", "STR:E4B8AD"),
        // `AS CHAR(n)` counts RUNES and `AS BINARY(n)` counts BYTES -- the
        // two truncate the same input to different places. CAPTURED.
        ("hex(weight_string('中文' as char(1)))", "STR:E4B8AD"),
        ("hex(weight_string('中文' as binary(1)))", "STR:E4"),
        // The same distinction on the PADDING side: 3 is past the two RUNES
        // but short of the six BYTES, so `AS CHAR(3)` pads rather than
        // truncates -- visible only under a NO PAD collation. CAPTURED.
        (
            "hex(weight_string('中文' collate utf8mb4_0900_bin as char(3)))",
            "STR:E4B8ADE6968720",
        ),
        // A NO PAD collation is where `AS CHAR(n)`'s padding SURVIVES the
        // key, which is what makes padding-before-keying observable at all:
        // under `utf8mb4_bin` (PAD SPACE) the spaces are trimmed back off.
        // CAPTURED from TiDB.
        (
            "hex(weight_string('ab' collate utf8mb4_0900_ai_ci as char(4)))",
            "STR:1C471C6002090209",
        ),
        (
            "hex(weight_string('ab' collate utf8mb4_0900_ai_ci))",
            "STR:1C471C60",
        ),
        (
            "hex(weight_string('ab' collate utf8mb4_0900_bin as char(4)))",
            "STR:61622020",
        ),
        ("hex(weight_string(cast('ab' as binary)))", "STR:6162"),
        // `AS BINARY` overrides the numeric NULL signature selected during
        // verification; the numeric value is stringified and padded.
        ("hex(weight_string(7 as binary(2)))", "STR:3700"),
        // `builtinWeightStringNullSig`: numeric arguments without an AS
        // clause, or with AS CHAR, remain NULL.
        ("weight_string(1)", "NULL"),
        ("weight_string(1 as char(2))", "NULL"),
        ("weight_string(null)", "NULL"),
        ("load_file('/etc/hosts')", "NULL"),
        ("load_file(null)", "NULL"),
    ] {
        assert_eq!(chunk_e(sql), want, "{sql}");
    }

    struct GeneralCi;
    impl Columns for GeneralCi {
        fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
            None
        }

        fn connection_charset_info(&self) -> (&str, &str) {
            ("utf8mb4", "utf8mb4_general_ci")
        }
    }
    // Non-string values first pass through `WrapWithCastAsString`; the
    // wrapped temporal value keys under this statement's connection
    // collation rather than the temporal type's binary metadata.
    // Go wraps the cast when the class builds the function, so the
    // connection collation is the build context's.
    impl crate::column_resolver::ColumnResolver for GeneralCi {
        fn resolve(&self, _: &[tidb_ast::Name]) -> Option<(usize, tidb_datatype::FieldType, i64)> {
            None
        }

        fn time_zone(&self) -> tidb_datatype::SessionTimeZone {
            Columns::time_zone(self)
        }

        fn connection_charset_info(&self) -> (&str, &str) {
            Columns::connection_charset_info(self)
        }
    }
    let Stmt::Query(query) =
        tidb_parser::parse("select hex(weight_string(cast(20190821 as date)))").expect("parse")
    else {
        panic!("not query")
    };
    let QueryStmt::Select(select) = query.into_inner() else {
        panic!("not select")
    };
    let SelectField::Expr { expr, .. } = &select.fields[0] else {
        panic!("no expr")
    };
    let rewritten = crate::column_resolver::rewrite_expr_resolved(expr, &GeneralCi).expect("rewrite");
    let mut chunk = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
    chunk.set_num_virtual_rows(1);
    assert_eq!(
        rewritten
            .eval(&GeneralCi, chunk.get_row(0))
            .expect("eval")
            .label(),
        "STR:0032003000310039002D00300038002D00320031"
    );

    assert_eq!(e("hex(weight_string('ab' as binary(4)))"), "STR:61620000");
    assert_eq!(
        e("hex(weight_string('A' collate utf8mb4_general_ci))"),
        "STR:0041"
    );
}

/// Hex/bit literals carry Go's `KindBinaryLiteral`, not `KindBytes`.
///
/// Go's `Datum.SetValue`/`SetValueWithDefaultCollation` route both
/// `HexLiteral` and `BitLiteral` through `SetBinaryLiteral`
/// (`pkg/types/datum.go:626-630`, comment: "Store as BinaryLiteral for Bit
/// and Hex literals"), and that kind is what a numeric context reads as an
/// unsigned INTEGER. Carrying it as `Datum::Bytes` did not merely refuse
/// arithmetic; three of these rows were silently WRONG values before the
/// kind was corrected (`-0x1A` was `-0`, `ABS(b'11')` was `0`, `0x1A > 25`
/// was `0`).
///
/// Every expected value is what `gorun` printed for the same statement, so
/// the AST tier is pinned to the engine and not to the chunk tier beside it.
#[test]
fn hex_and_bit_literals_are_binary_literals_in_a_numeric_context() {
    for (expr, want) in [
        ("0x1A + 1", "UINT:27"),
        // A BIT literal is SIGNED (`types.DefaultTypeForValue` adds
        // `UnsignedFlag` for Hex and Binary literals, not for Bit), so its
        // arithmetic answers INT where a hex literal's answers UINT.
        ("b'101' + 1", "INT:6"),
        ("abs(b'11')", "FLOAT:3"),
        ("0x1A > 25", "INT:1"),
        ("0xFF + 0", "UINT:255"),
        ("b'' + 0", "INT:0"),
        ("0x1A * 2", "UINT:52"),
        ("0x1A div 2", "UINT:13"),
        ("0x20000000000000 + 1", "UINT:9007199254740993"),
        ("b'11' + b'11'", "INT:6"),
        // The one literal whose top bit is set, where the signedness is a
        // different VALUE and not only a different label. Every row here is
        // what a real TiDB session answered.
        (
            "b'1111111111111111111111111111111111111111111111111111111111111111' + 0",
            "INT:-1",
        ),
        (
            "+b'1111111111111111111111111111111111111111111111111111111111111111' + 0",
            "INT:-1",
        ),
        (
            "b'1111111111111111111111111111111111111111111111111111111111111111' - 1",
            "INT:-2",
        ),
        (
            "b'1111111111111111111111111111111111111111111111111111111111111111' * -1",
            "INT:1",
        ),
        (
            "b'1111111111111111111111111111111111111111111111111111111111111111' div 2",
            "INT:0",
        ),
        (
            "b'1111111111111111111111111111111111111111111111111111111111111111' mod 3",
            "INT:-1",
        ),
        (
            "b'1111111111111111111111111111111111111111111111111111111111111111' + b'1'",
            "INT:0",
        ),
        ("x'ffffffffffffffff' + 0", "UINT:18446744073709551615"),
        // DIVISION and any DECIMAL/REAL operand keep the UNSIGNED reading:
        // `/` picks a decimal signature, so Go wraps the operand with
        // `WrapWithCastAsDecimal`, and `Datum.ToDecimal` reads the octets
        // unsigned whatever the field type says.
        (
            "b'1111111111111111111111111111111111111111111111111111111111111111' / 2",
            "DEC:9223372036854775807.5000",
        ),
        (
            "b'1111111111111111111111111111111111111111111111111111111111111111' + 0.0",
            "DEC:18446744073709551615.0",
        ),
        // A COMPARISON is a third rule again and is unchanged.
        (
            "b'1111111111111111111111111111111111111111111111111111111111111111' > 0",
            "INT:1",
        ),
        ("0x0A + 0x0A", "UINT:20"),
        // The string context is unchanged: a literal is still its octets.
        ("concat(0x41, 'x')", "STR:Ax"),
        ("hex(0x1A)", "STR:1A"),
        ("length(0x4142)", "INT:2"),
        ("char_length(0xF0288C28)", "INT:4"),
        ("char_length(0xE4BDA0)", "INT:3"),
        ("0x41 = 'A'", "INT:1"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
    // The CHUNK tier reads the same signedness off the operand's real
    // `FieldType` where this tier reads it off the AST node, so the two must
    // agree on the rows where the two literal forms diverge.
    for (expr, want) in [
        (
            "b'1111111111111111111111111111111111111111111111111111111111111111' + 0",
            "INT:-1",
        ),
        ("x'ffffffffffffffff' + 0", "UINT:18446744073709551615"),
        ("b'101' + 1", "INT:6"),
        ("0x1A + 1", "UINT:27"),
        // The introducer keeps KindBinaryLiteral but makes IsBinaryStr false,
        // so Go's numericContextResultType deliberately selects ETReal.
        ("_latin1 0x41 + 0", "FLOAT:65"),
        ("_latin1 b'1' + 0", "FLOAT:1"),
        (
            "+b'1111111111111111111111111111111111111111111111111111111111111111' + 0",
            "INT:-1",
        ),
    ] {
        assert_eq!(chunk_e(expr), want, "{expr} (chunk tier)");
    }
    // `-0x1A` is a BinaryLiteral in Go's unary-minus table and therefore
    // takes the REAL signature in both the AST and CHUNK evaluators.
    assert_eq!(e("-0x1A"), "FLOAT:-26");
    assert_eq!(chunk_e("-0x1A"), "FLOAT:-26");
}

/// `pkg/expression/builtin_string_test.go` `TestSoundex` (7844a33138d). The
/// expected values are what MySQL 8.0.46 returns.
#[test]
fn test_soundex() {
    use string_fn::{soundex, SoundexMode};
    assert_eq!(e("soundex(null)"), "NULL");
    assert_eq!(e("soundex('Hello')"), "STR:H400");
    assert_eq!(e("soundex(12345)"), "STR:");
    let text = |s: &str| String::from_utf8(soundex(s.as_bytes(), SoundexMode::Runes)).unwrap();
    for (input, expect) in [
        ("Hello", "H400"),
        ("Quadratically", "Q36324"),
        ("Ashcraft", "A2613"),
        ("Tymczak", "T520"),
        ("Pfister", "P236"),
        ("Robert", "R163"),
        ("Rupert", "R163"),
        ("Wright", "W623"),
        ("Rodgers", "R3262"),
        ("Jackson", "J500"),
        ("Supercalifragilisticexpialidocious", "S162416242321432"),
        // a vowel, H or W does not separate equal codes
        ("Bab", "B000"),
        ("Bbb", "B000"),
        ("Ahw", "A000"),
        // a result has at least four characters
        ("a", "A000"),
        ("b", "B000"),
        ("Abcd", "A123"),
        ("Abcdefg", "A12312"),
        // characters that are not letters are skipped, the first letter is upper cased
        ("", ""),
        ("12345", ""),
        ("-", ""),
        ("  1-ab", "A100"),
        ("0abc", "A120"),
        ("a b c", "A120"),
        ("a-", "A000"),
        ("Jack Daniels", "J3542"),
        ("hëllo wörld", "H4643"),
        // non ASCII letters keep their case, characters above U+00FF are all letters
        ("Ünïcode", "Ü523"),
        ("éa", "é000"),
        ("aé", "A000"),
        ("ßa", "ß000"),
        ("日本語", "日000"),
        ("€abc", "€120"),
        ("\u{1F600}abc", "\u{1F600}120"),
        ("١abc", "١120"),
        ("²abc", "A120"),
        // U+00C0 is the boundary: U+00D7 and U+00F7 are letters, U+00AA, U+00B5 and U+00BA are not
        ("×abc", "×120"),
        ("÷abc", "÷120"),
        ("ÿabc", "ÿ120"),
        ("ªabc", "A120"),
        ("µabc", "A120"),
        ("ºabc", "A120"),
    ] {
        assert_eq!(text(input), expect, "{input}");
    }
    // only the ASCII letters of a binary string are letters
    for (input, expect) in [
        (&b"Hello"[..], &b"H400"[..]),
        (&[0xC3, 0xA9, b'a', b'b', b'c'], b"A120"),
        (&[0xE9, b'a', b'b', b'c'], b"A120"),
        (&[0x80], b""),
    ] {
        assert_eq!(soundex(input, SoundexMode::Binary), expect, "{input:?}");
    }

    // A Latin-1 string is classified byte by byte with MySQL 8.0.46's latin1
    // table (strings/ctype-latin1.cc). A letter is kept as it is and has
    // code '0'; any other byte is skipped, so "abc" gives A120.
    let latin1_letter = |b: u8| matches!(b, 0x83 | 0x8A | 0x8C | 0x8E | 0x9A | 0x9C | 0x9E | 0x9F) || (b >= 0xC0 && b != 0xD7 && b != 0xF7);
    for b in 0x80..=0xFFu8 {
        let expect = if latin1_letter(b) { vec![b, b'1', b'2', b'0'] } else { b"A120".to_vec() };
        assert_eq!(soundex(&[b, b'a', b'b', b'c'], SoundexMode::Latin1), expect, "latin1 byte {b:#x}");
    }
}

/// One constant argument typed by its datum kind -- Go `kindToFieldType`
/// (`evaluator_test.go:33`).
pub(crate) fn const_arg(datum: Datum) -> Expression {
    let field_type = match &datum {
        Datum::Null => FieldType::new(FieldTypeCode::Null),
        Datum::Int(_) => FieldType::new(FieldTypeCode::LongLong),
        Datum::UInt(_) => FieldType::new(FieldTypeCode::LongLong).with_added_flags(FieldTypeFlags::UNSIGNED),
        Datum::Float32(_) | Datum::Real(_) => FieldType::new(FieldTypeCode::Double),
        Datum::String(_) | Datum::Bytes(_) => FieldType::new(FieldTypeCode::VarString),
        Datum::Decimal(_) => FieldType::new(FieldTypeCode::NewDecimal),
        other => panic!("no test mapping for {other:?}"),
    };
    Expression::Constant(crate::constant::Constant::new(datum, field_type))
}

pub(crate) fn empty_row() -> tidb_chunk::row::Row<'static> {
    let chunk = Box::leak(Box::new(tidb_chunk::chunk::Chunk::new_empty_chunk(&[])));
    chunk.get_row(0)
}

/// Go `function.(*ScalarFunction).Function.PbCode()`.
pub(crate) fn pb_code(function: &Expression) -> tidb_proto::tipb::ScalarFuncSig {
    match function {
        Expression::ScalarFunction(function) => function.pb_code(),
        _ => tidb_proto::tipb::ScalarFuncSig::Unspecified,
    }
}

/// Go `genColumn`.
pub(crate) fn gen_column(tp: FieldTypeCode, id: i64) -> Column {
    let mut column = Column::default();
    column.ret_type = Some(tidb_datatype::SharedFieldType::new(FieldType::new(tp)));
    column.id = id;
    column.index = id;
    column
}

pub(crate) fn parse_expr(sql_expr: &str) -> tidb_ast::Expr {
    let statement = tidb_parser::parse(&format!("SELECT {sql_expr}")).expect("parses");
    let tidb_ast::Stmt::Query(query) = statement else {
        panic!("expected a query")
    };
    let tidb_ast::QueryStmt::Select(select) = &*query else {
        panic!("expected a SELECT")
    };
    let tidb_ast::SelectField::Expr { expr, .. } = &select.fields.fields()[0] else {
        panic!("expected an expression field")
    };
    expr.clone()
}

/// Evaluates `sql` over one row of typed columns through the rewrite-then-
/// evaluate path a table-backed query takes. This is how an argument's FIELD
/// TYPE reaches operator dispatch from inside this crate: an `UNSIGNED`
/// flag or a declared width travels there, never on a `Datum`.
pub(crate) fn chunk_row_value(sql: &str, columns: &[(&str, FieldType, Datum)]) -> String {
    struct Resolver(Vec<(String, FieldType)>);
    impl crate::column_resolver::ColumnResolver for Resolver {
        fn resolve(&self, path: &[tidb_ast::Name]) -> Option<(usize, FieldType, i64)> {
            let name = path.last()?;
            let index = self.0.iter().position(|(n, _)| n == name)?;
            Some((index, self.0[index].1.clone(), index as i64 + 1))
        }
        fn time_zone(&self) -> tidb_datatype::SessionTimeZone {
            tidb_datatype::SessionTimeZone::utc()
        }
    }

    let resolver = Resolver(
        columns
            .iter()
            .map(|(name, ft, _)| ((*name).to_owned(), ft.clone()))
            .collect(),
    );
    let field_types: Vec<FieldType> = columns.iter().map(|(_, ft, _)| ft.clone()).collect();
    let stmt = tidb_parser::parse(&format!("select {sql}")).expect("parse");
    let Stmt::Query(query) = stmt else {
        panic!("not a query")
    };
    let QueryStmt::Select(select) = query.into_inner() else {
        panic!("not a select")
    };
    let SelectField::Expr { expr, .. } = &select.fields[0] else {
        panic!("no field expression")
    };
    let rewritten = match crate::column_resolver::rewrite_expr_resolved(expr, &resolver) {
        Ok(rewritten) => rewritten,
        Err(err) => return format!("{err:?}"),
    };
    let mut chunk = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(&field_types, 1);
    for (index, (_, _, value)) in columns.iter().enumerate() {
        chunk.append_datum(index, value);
    }
    match rewritten.eval(&tidb_exprctx::context::NoColumns, chunk.get_row(0)) {
        Ok(value) => value.label(),
        Err(err) => format!("{err:?}"),
    }
}
