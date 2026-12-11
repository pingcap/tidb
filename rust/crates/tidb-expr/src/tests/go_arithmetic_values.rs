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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Value-level ports of `pkg/expression/builtin_arithmetic_test.go`.
//!
//! Each case reaches the builtin through the SAME door Go's tests use:
//! `funcs[name].getFunction(ctx, datumsToConstants(...))` followed by one
//! evaluation over an empty row. `datums_to_constants` mirrors Go's
//! `evaluator_test.go:33` `kindToFieldType` exactly, because the SIGNATURE
//! selection (signed int / unsigned int / real / decimal) reads those field
//! types, not the datum kinds alone.

use super::*;
use tidb_datatype::{FieldType, FieldTypeCode as C, FieldTypeFlags};

use crate::expression::Expression;

/// Go `datumsToConstants` (`evaluator_test.go:79`) over `kindToFieldType`
/// (`:33`): one constant per datum, typed by its kind.
fn datums_to_constants(datums: &[Datum]) -> Vec<Expression> {
    datums
        .iter()
        .map(|d| {
            let ft = match d {
                Datum::Null => FieldType::new(C::Null),
                Datum::Int(_) => FieldType::new(C::LongLong),
                Datum::UInt(_) => {
                    FieldType::new(C::LongLong).with_added_flags(FieldTypeFlags::UNSIGNED)
                }
                Datum::Float32(_) | Datum::Real(_) => FieldType::new(C::Double),
                Datum::String(_) | Datum::Bytes(_) => FieldType::new(C::VarString),
                // Go's table continues past what the signed-numeric tables
                // needed: DECIMAL, DURATION and SET map their own types.
                Datum::Decimal(_) => FieldType::new(C::NewDecimal),
                Datum::Duration(_) => FieldType::new(C::Duration),
                Datum::Set(_, _) => FieldType::new(C::Set),
                other => panic!("kindToFieldType has no test mapping for {other:?}"),
            };
            Expression::Constant(crate::constant::Constant::new(d.clone(), ft))
        })
        .collect()
}

/// One evaluation of `name(args)` over an empty row, Go's
/// `getFunction` + `evalBuiltinFunc(sig, ctx, chunk.Row{})`. The return type
/// comes from the crate's own arithmetic inference -- Go's `getFunction`
/// computes exactly that type and the result is coerced into it.
fn go_eval(name: &str, args: &[Datum]) -> Result<Datum, crate::EvalError> {
    let exprs = datums_to_constants(args);
    assert_eq!(exprs.len(), 2, "binary arithmetic only");
    let ret_type = crate::builtin_arithmetic::infer_arithmetic_type(name, &exprs[0], &exprs[1])
        .unwrap_or_else(|| panic!("{name}: no inferred type"));
    let cols = tidb_exprctx::context::ZonedNoColumns(tidb_datatype::SessionTimeZone::utc());
    let function = crate::new_function::new_function_base(&cols, name, ret_type, exprs)?;
    let empty = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(&[], 1);
    function.eval(&cols, empty.get_row(0))
}

/// Go `testutil.DatumEqual` (`pkg/testkit/testutil/require.go:30`): the two
/// datums COMPARE equal under the binary collation -- kind-agnostic for
/// numbers, which is why Go's tables may write `float64(1)` where the
/// signature produced a DECIMAL.
fn datum_equal(actual: &Datum, expected: &Datum) -> bool {
    if actual.is_null() || expected.is_null() {
        return actual.is_null() && expected.is_null();
    }
    actual
        .compare(expected, tidb_charset::Collation::Binary)
        .map(|ordering| ordering == std::cmp::Ordering::Equal)
        .unwrap_or(false)
}

fn i(v: i64) -> Datum {
    Datum::Int(v)
}

fn u(v: u64) -> Datum {
    Datum::UInt(v)
}

fn r(v: f64) -> Datum {
    Datum::Real(v)
}

/// Go `TestArithmeticMinus` (`builtin_arithmetic_test.go:192`): signed ints
/// subtract in INT, floats subtract in REAL, any NULL makes NULL.
#[test]
fn go_test_arithmetic_minus() {
    assert_eq!(go_eval("minus", &[i(12), i(1)]).unwrap(), i(11));
    assert_eq!(
        go_eval("minus", &[r(1.01001), r(-0.01)]).unwrap(),
        r(1.02001)
    );
    for args in [
        vec![Datum::Null, r(-0.11101)],
        vec![r(1.01), Datum::Null],
        vec![Datum::Null, Datum::Null],
    ] {
        assert_eq!(go_eval("minus", &args).unwrap(), Datum::Null);
    }
}

/// Go `TestArithmeticMultiply` (`builtin_arithmetic_test.go:277`): INT*INT
/// overflow reports 1690 with Go's message shape; NULL propagates.
#[test]
fn go_test_arithmetic_multiply() {
    let cases: &[(Vec<Datum>, Datum, Option<&str>)] = &[
        (vec![i(11), i(11)], i(121), None),
        (
            vec![i(-1), i(i64::MIN)],
            Datum::Null,
            Some("BIGINT value is out of range in '(-1 * -9223372036854775808)'"),
        ),
        (
            vec![i(i64::MIN), i(-1)],
            Datum::Null,
            Some("BIGINT value is out of range in '(-9223372036854775808 * -1)'"),
        ),
        (vec![u(11), u(11)], u(121), None),
        (vec![r(11.0), r(11.0)], r(121.0), None),
        (vec![Datum::Null, r(-0.11101)], Datum::Null, None),
        (vec![r(1.01), Datum::Null], Datum::Null, None),
        (vec![Datum::Null, Datum::Null], Datum::Null, None),
    ];
    for (args, expected, error_part) in cases {
        match go_eval("mul", args) {
            Ok(value) => {
                assert!(error_part.is_none(), "{args:?}: unexpected success");
                assert!(datum_equal(&value, expected), "{args:?}: {value:?}");
            }
            Err(error) => {
                // Go's 1690 message: "BIGINT value is out of range in '(expr)'".
                // This tier carries it as DataOutOfRange { value, expression }.
                let text = match &error {
                    crate::EvalError::DataOutOfRange { value, expression } => {
                        format!("{value} value is out of range in '{expression}'")
                    }
                    other => format!("{other:?}"),
                };
                assert!(
                    text.contains(error_part.unwrap()),
                    "{args:?}: {text} does not contain {error_part:?}"
                );
            }
        }
    }
}

/// Go `TestArithmeticDivide` (`builtin_arithmetic_test.go:325`): division is
/// always REAL/DECIMAL-valued; zero divisors answer NULL.
#[test]
fn go_test_arithmetic_divide() {
    // (args, expected-label) -- labels sidestep Real formatting noise while
    // keeping the value comparison exact where Go compares exact literals.
    let cases: &[(Vec<Datum>, Datum)] = &[
        (vec![r(11.111_111_1), r(11.1)], r(1.001_001)),
        (vec![r(11.111_111_1), r(0.0)], Datum::Null),
        (vec![i(11), i(11)], r(1.0)),
        (vec![i(11), i(2)], r(5.5)),
        (vec![i(11), i(0)], Datum::Null),
        (vec![u(11), u(11)], r(1.0)),
        (vec![u(11), u(2)], r(5.5)),
        (vec![u(11), u(0)], Datum::Null),
        (vec![Datum::Null, r(-0.11101)], Datum::Null),
        (vec![r(1.01), Datum::Null], Datum::Null),
        (vec![Datum::Null, Datum::Null], Datum::Null),
    ];
    for (args, expected) in cases {
        let value = go_eval("div", args).unwrap_or_else(|error| panic!("{args:?}: {error:?}"));
        assert!(
            datum_equal(&value, expected),
            "{args:?}: {value:?} != {expected:?}"
        );
    }
}

/// Go `TestArithmeticIntDivide` (`builtin_arithmetic_test.go:409`): truncating
/// division over ints and decimals, NULL on zero divisor, and Go's 1690
/// overflow messages for extreme operands.
#[test]
fn go_test_arithmetic_int_divide() {
    let cases: &[(Vec<Datum>, Datum, Option<&str>)] = &[
        (vec![i(13), i(11)], i(1), None),
        (vec![i(-13), i(11)], i(-1), None),
        (vec![i(13), i(-11)], i(-1), None),
        (vec![i(-13), i(-11)], i(1), None),
        (vec![i(33), i(11)], i(3), None),
        (vec![i(-33), i(11)], i(-3), None),
        (vec![i(33), i(-11)], i(-3), None),
        (vec![i(-33), i(-11)], i(3), None),
        (vec![i(11), i(0)], Datum::Null, None),
        (vec![i(-11), i(0)], Datum::Null, None),
        (vec![r(11.01), r(1.1)], i(10), None),
        (vec![r(-11.01), r(1.1)], i(-10), None),
        (vec![r(11.01), r(-1.1)], i(-10), None),
        (vec![r(-11.01), r(-1.1)], i(10), None),
        (vec![Datum::Null, r(-0.11101)], Datum::Null, None),
        (vec![r(1.01), Datum::Null], Datum::Null, None),
        (vec![Datum::Null, i(-1001)], Datum::Null, None),
        (vec![i(101), Datum::Null], Datum::Null, None),
        (vec![Datum::Null, Datum::Null], Datum::Null, None),
        (
            vec![r(123_456_789_100_000.0), r(-0.00001)],
            Datum::Null,
            Some("BIGINT value is out of range in '(123456789100000 DIV -0.00001)'"),
        ),
        (
            vec![i(i64::MIN), r(-1.0)],
            Datum::Null,
            Some("BIGINT value is out of range in '(-9223372036854775808 DIV -1)'"),
        ),
        (vec![u(1), r(-2.0)], i(0), None),
        (
            vec![u(1), r(-1.0)],
            Datum::Null,
            Some("BIGINT UNSIGNED value is out of range in '(1 DIV -1)'"),
        ),
        // Go stamps the decimal DIV result unsigned when either operand is
        // unsigned, then reads the exact quotient through ToUint. This value
        // is above i64::MAX but still valid in BIGINT UNSIGNED.
        (
            vec![u(u64::MAX), Datum::Decimal(Decimal::from_literal("1.5"))],
            u(12_297_829_382_473_034_410),
            None,
        ),
        // A negative quotient remains an unsigned overflow, while a quotient
        // truncated from (-1, 0] is the source's special zero result.
        (
            vec![u(1), Datum::Decimal(Decimal::from_literal("-0.5"))],
            Datum::Null,
            Some("BIGINT UNSIGNED value is out of range in '(1 DIV -0.5)'"),
        ),
        (
            vec![u(1), Datum::Decimal(Decimal::from_literal("-2.0"))],
            u(0),
            None,
        ),
        (
            vec![u(u64::MAX), Datum::Decimal(Decimal::from_literal("0.5"))],
            Datum::Null,
            Some("BIGINT UNSIGNED value is out of range in '(18446744073709551615 DIV 0.5)'"),
        ),
    ];
    for (args, expected, error_part) in cases {
        match go_eval("intdiv", args) {
            Ok(value) => {
                assert!(error_part.is_none(), "{args:?}: unexpected success");
                assert!(datum_equal(&value, expected), "{args:?}: {value:?}");
            }
            Err(error) => {
                // Go's 1690 message: "BIGINT value is out of range in '(expr)'".
                // This tier carries it as DataOutOfRange { value, expression }.
                let text = match &error {
                    crate::EvalError::DataOutOfRange { value, expression } => {
                        format!("{value} value is out of range in '{expression}'")
                    }
                    other => format!("{other:?}"),
                };
                assert!(
                    text.contains(error_part.unwrap()),
                    "{args:?}: {text} does not contain {error_part:?}"
                );
            }
        }
    }
}

/// Go `TestArithmeticMod` (`builtin_arithmetic_test.go:510`): the sign follows
/// the DIVIDEND, zero divisors answer NULL, and mixed-sign combinations route
/// through the unsigned-aware signatures.
#[test]
fn go_test_arithmetic_mod() {
    let cases: &[(Vec<Datum>, Datum)] = &[
        (vec![i(13), i(11)], i(2)),
        (vec![i(13), i(0)], Datum::Null),
        (vec![u(13), i(0)], Datum::Null),
        (vec![i(13), u(0)], Datum::Null),
        (vec![u((i64::MAX as u64) + 1), i(i64::MIN)], i(0)),
        (vec![i(-22), u(10)], i(-2)),
        (vec![i(i64::MIN), u(3)], i(-2)),
        (vec![i(-13), i(11)], i(-2)),
        (vec![i(13), i(-11)], i(2)),
        (vec![i(-13), i(-11)], i(-2)),
    ];
    for (args, expected) in cases {
        let value = go_eval("mod", args).unwrap();
        assert!(
            datum_equal(&value, expected),
            "{args:?}: {value:?} != {expected:?}"
        );
    }
}

/// Go `TestArithmeticMod`'s four HYBRID-type rows (`builtin_arithmetic_test.go`):
/// a string rides StrToInt to its integer prefix on one side, stays REAL when
/// BOTH sides are strings (MySQL's rule), and Enum/Set/Duration operands
/// evaluate through their numeric values.
#[test]
fn go_test_arithmetic_mod_hybrid_operand_kinds() {
    let cases: &[(Vec<Datum>, Datum)] = &[
        (
            vec![Datum::new_string_datum("1231".to_string()), i(12)],
            i(7), // StrToInt("1231") % 12
        ),
        (
            vec![
                Datum::new_string_datum("1231".to_string()),
                Datum::new_string_datum("12".to_string()),
            ],
            r(7.0), // both strings force the REAL signature
        ),
        (
            vec![
                Datum::Duration(tidb_datatype::MySqlDuration::new(12, 34, 56, 0, 0).unwrap()),
                i(122),
            ],
            i(114), // duration reads as its packed clock 123456
        ),
        (
            vec![
                Datum::Set(
                    tidb_datatype::MysqlSet::new("abc", 7),
                    tidb_charset::Collation::Utf8Mb4Bin,
                ),
                Datum::new_string_datum("12".to_string()),
            ],
            r(7.0), // Set numeric value rides the REAL signature beside a string
        ),
    ];
    for (args, expected) in cases {
        let value = go_eval("mod", args).unwrap();
        assert!(
            datum_equal(&value, expected),
            "{args:?}: {value:?} != {expected:?}"
        );
    }
}

/// Captured from the pinned Go arithmetic builder and both typed evaluators.
#[test]
fn hybrid_arithmetic_uses_go_typed_numeric_arguments() {
    use crate::scalar_function::try_eval_numeric_batch;
    use tidb_charset::Collation;
    use tidb_datatype::{BinaryLiteral, MysqlEnum, MysqlSet};
    struct Strict;
    impl crate::Columns for Strict {
        fn get(&self, _: &[String]) -> Option<Datum> {
            None
        }
        fn truncate_level(&self) -> crate::ErrorLevel {
            crate::ErrorLevel::Error
        }
    }
    let cases = [
        ("literal_unsigned", "max", ["error"; 6]),
        (
            "literal_signed",
            "min",
            [
                "error",
                "9223372036854775807",
                "error",
                "-2.0000",
                "0",
                "-1",
            ],
        ),
        ("enum", "int", ["3", "1", "2", "2", "2", "0"]),
        ("set", "int", ["4", "2", "3", "3", "3", "0"]),
        (
            "set_precision",
            "int",
            [
                "9007199254740992",
                "9007199254740991",
                "9007199254740992",
                "9007199254740992",
                "9007199254740992",
                "0",
            ],
        ),
        ("set_overflow", "int", ["error"; 6]),
        ("bit_signed", "int", ["0", "-2", "-1", "-1.0000", "-1", "0"]),
        (
            "bit_unsigned",
            "int",
            [
                "error",
                "18446744073709551614",
                "18446744073709551615",
                "18446744073709551615.0000",
                "18446744073709551615",
                "0",
            ],
        ),
        (
            "literal_signed",
            "int",
            ["0", "-2", "-1", "18446744073709551615.0000", "-1", "0"],
        ),
        (
            "literal_unsigned",
            "int",
            [
                "error",
                "18446744073709551614",
                "18446744073709551615",
                "18446744073709551615.0000",
                "18446744073709551615",
                "0",
            ],
        ),
        ("literal_wide", "int", ["error"; 6]),
        (
            "set_precision",
            "real",
            [
                "9007199254740994",
                "9007199254740990",
                "13510798882111488",
                "6004799503160661",
                "6004799503160661",
                "0.5",
            ],
        ),
        (
            "set_precision",
            "decimal",
            [
                "9007199254740994",
                "9007199254740990",
                "13510798882111488",
                "6004799503160661",
                "6004799503160661",
                "0.5",
            ],
        ),
        (
            "bit_signed",
            "real",
            ["0.5", "-2.5", "-1.5", "-0.6666666666666666", "0", "-1"],
        ),
        (
            "bit_signed",
            "decimal",
            ["0.5", "-2.5", "-1.5", "-0.6667", "0", "-1.0"],
        ),
        (
            "literal_signed",
            "real",
            [
                "18446744073709552000",
                "18446744073709552000",
                "27670116110564327000",
                "12297829382473034000",
                "error",
                "1",
            ],
        ),
        (
            "literal_signed",
            "decimal",
            [
                "18446744073709551616.5",
                "18446744073709551613.5",
                "27670116110564327422.5",
                "12297829382473034410.0000",
                "error",
                "0.0",
            ],
        ),
        (
            "literal_unsigned",
            "real",
            [
                "18446744073709552000",
                "18446744073709552000",
                "27670116110564327000",
                "12297829382473034000",
                "12297829382473034410",
                "1",
            ],
        ),
        (
            "literal_unsigned",
            "decimal",
            [
                "18446744073709551616.5",
                "18446744073709551613.5",
                "27670116110564327422.5",
                "12297829382473034410.0000",
                "12297829382473034410",
                "0.0",
            ],
        ),
    ];
    let mut mismatches = Vec::new();
    for (name, rhs, expected) in cases {
        for (op_index, op) in ["plus", "minus", "mul", "div", "intdiv", "mod"]
            .into_iter()
            .enumerate()
        {
            if rhs == "max" && op != "mul" {
                continue;
            }
            for vectorized in [false, true] {
                let mut bytes = vec![255; 8];
                if name == "literal_wide" {
                    bytes.insert(0, 1);
                }
                let mut field = FieldType::new(match name {
                    "enum" => C::Enum,
                    "set" | "set_precision" | "set_overflow" => C::Set,
                    "bit_signed" | "bit_unsigned" => C::Bit,
                    _ => C::VarString,
                });
                let value = match name {
                    "enum" => Datum::Enum(MysqlEnum::new("999", 2), Collation::Binary),
                    "set" | "set_precision" | "set_overflow" => Datum::Set(
                        MysqlSet::new(
                            "999",
                            match name {
                                "set_precision" => 9007199254740993,
                                "set_overflow" => u64::MAX,
                                _ => 3,
                            },
                        ),
                        Collation::Binary,
                    ),
                    "bit_signed" | "bit_unsigned" => {
                        field.set_flen(64);
                        Datum::Bit(BinaryLiteral::from(bytes))
                    }
                    _ => {
                        field.set_charset_name("binary");
                        field.set_collation_name("binary");
                        Datum::BinaryLiteral(BinaryLiteral::from(bytes))
                    }
                };
                if matches!(name, "bit_unsigned" | "literal_unsigned" | "literal_wide") {
                    field.add_flags(FieldTypeFlags::UNSIGNED);
                }
                let column = |index, field| {
                    let mut c = crate::column::Column::new(index + 1, field);
                    c.index = index;
                    Expression::Column(c)
                };
                let left = if name.starts_with("literal") {
                    Expression::Constant(crate::constant::Constant::new(
                        value.clone(),
                        field.clone(),
                    ))
                } else {
                    column(0, field.clone())
                };
                let mut integer = FieldType::new(match rhs {
                    "real" | "max" => C::Double,
                    "decimal" => C::NewDecimal,
                    _ => C::LongLong,
                });
                let right_value = match rhs {
                    "real" => Datum::Real(1.5),
                    "max" => Datum::Real(f64::MAX),
                    "decimal" => {
                        integer.set_flen(2);
                        integer.set_decimal(1);
                        Datum::Decimal(Decimal::from_literal("1.5"))
                    }
                    "min" => Datum::Int(i64::MIN),
                    _ => Datum::Int(1),
                };
                let right = column(1, integer.clone());
                let output =
                    crate::builtin_arithmetic::infer_arithmetic_type(op, &left, &right).unwrap();
                let expr =
                    match crate::new_function::new_function(&Strict, op, output, vec![left, right])
                    {
                        Ok(expr) => expr,
                        Err(error) => {
                            mismatches
                                .push(format!("{name}/{rhs}/{op}/{vectorized}: build {error:?}"));
                            continue;
                        }
                    };
                let mut input =
                    tidb_chunk::chunk::Chunk::new_chunk_with_capacity(&[field, integer], 1);
                input.append_datum(0, &value);
                input.append_datum(1, &right_value);
                let result = if vectorized {
                    try_eval_numeric_batch(&expr, &Strict, &input).and_then(|batch| {
                        Ok(batch
                            .expect("hybrid numeric batch must be supported")
                            .remove(0))
                    })
                } else {
                    expr.eval(&Strict, input.get_row(0))
                };
                let actual = result
                    .map(|value| value.sql_string().unwrap())
                    .map_err(|error| match error {
                        crate::EvalError::Conversion(error) => {
                            let error = error.to_sql_error();
                            (error.code, error.message)
                        }
                        crate::EvalError::DataOutOfRange { value, expression } => (
                            1690,
                            format!("{value} value is out of range in '{expression}'"),
                        ),
                        other => (0, format!("{other:?}")),
                    });
                let wanted = if expected[op_index] != "error" {
                    Ok(expected[op_index].to_owned())
                } else {
                    Err(match name {
                    "literal_signed" if rhs == "min" => (1690, format!("BIGINT value is out of range in '(-1 {} Column#2)'", if op == "plus" { "+" } else { "*" })),
                    "literal_signed" => (1690, format!("BIGINT value is out of range in '(18446744073709551615 DIV {})'", if vectorized { "1.5" } else if rhs == "real" { "cast(Column#2, decimal(65,0) BINARY)" } else { "Column#2" })),
                    "set_overflow" => (1690, "constant 1.8446744073709552e+19 overflows bigint".to_owned()),
                    "literal_wide" => (1292, "Truncated incorrect BINARY value: '0x01ffffffffffffffff'".to_owned()),
                    "literal_unsigned" if rhs == "max" => (1690, "DOUBLE value is out of range in '(1.8446744073709552e+19 * Column#2)'".to_owned()),
                    "literal_unsigned" => (1690, "BIGINT UNSIGNED value is out of range in '(18446744073709551615 + Column#2)'".to_owned()),
                    _ => (1690, "BIGINT UNSIGNED value is out of range in '(Column#1 + Column#2)'".to_owned()),
                })
                };
                if actual != wanted {
                    mismatches.push(format!(
                        "{name}/{rhs}/{op}/{vectorized}: {actual:?}; want {wanted:?}"
                    ));
                }
            }
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

#[test]
fn hybrid_arithmetic_preserves_null_and_selection_order() {
    use crate::scalar_function::{try_eval_numeric_batch, ScalarFunction};
    let field = FieldType::new(C::Set);
    let column = |index| {
        let mut column = crate::column::Column::new(index + 1, field.clone());
        column.index = index;
        Expression::Column(column)
    };
    let datum = |number| {
        Datum::Set(
            tidb_datatype::MysqlSet::new("999", number),
            tidb_charset::Collation::Binary,
        )
    };
    for (op, expected) in [
        ("plus", "3"),
        ("minus", "-1"),
        ("mul", "2"),
        ("div", "0.5"),
        ("intdiv", "0"),
        ("mod", "1"),
    ] {
        for vectorized in [false, true] {
            for selected in [false, true] {
                let left = column(0);
                let right = column(1);
                let output =
                    crate::builtin_arithmetic::infer_arithmetic_type(op, &left, &right).unwrap();
                let expression = crate::new_function::new_function_base(
                    &crate::NoColumns,
                    op,
                    output,
                    vec![left, right],
                )
                .unwrap();
                let mut input = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(
                    &[field.clone(), field.clone()],
                    2,
                );
                input.append_null(0);
                input.append_datum(1, &datum(u64::MAX));
                if selected {
                    input.append_datum(0, &datum(1));
                    input.append_datum(1, &datum(2));
                    input.set_sel(Some(vec![1]));
                }
                let result = if vectorized {
                    try_eval_numeric_batch(&expression, &crate::NoColumns, &input)
                        .map(|batch| batch.unwrap().remove(0))
                } else {
                    expression.eval(&crate::NoColumns, input.get_row(0))
                };
                if selected {
                    assert_eq!(
                        result.unwrap().sql_string().unwrap(),
                        expected,
                        "{op}/{vectorized}"
                    );
                } else if vectorized || matches!(op, "plus" | "mod") {
                    let crate::EvalError::Conversion(error) = result.unwrap_err() else {
                        panic!("expected SET conversion overflow")
                    };
                    assert_eq!(
                        (
                            error.to_sql_error().code,
                            error.to_sql_error().message.as_str()
                        ),
                        (1690, "constant 1.8446744073709552e+19 overflows bigint")
                    );
                } else {
                    assert_eq!(result.unwrap(), Datum::Null, "{op}");
                }
            }
        }
    }
}

/// Pinned Go arithmetic values and conversion warnings for typed temporal/JSON columns.
#[test]
fn temporal_json_arithmetic_uses_go_numeric_casts() {
    use crate::scalar_function::{try_eval_numeric_batch, ScalarFunction};
    #[derive(Default)]
    struct Context(std::cell::RefCell<Vec<(u16, String)>>, bool);
    impl crate::Columns for Context {
        fn get(&self, _: &[String]) -> Option<Datum> {
            None
        }
        fn truncate_level(&self) -> crate::ErrorLevel {
            if self.1 {
                crate::ErrorLevel::Error
            } else {
                crate::ErrorLevel::Warn
            }
        }
        fn append_warning(&self, code: u16, message: &str) {
            self.0.borrow_mut().push((code, message.to_owned()));
        }
    }
    let cases = temporal_json_arithmetic_cases();
    let mut failures = Vec::new();
    for (name, expected) in cases {
        let (field, value) = temporal_json_arithmetic_fixture(name);
        for (index, op) in ["plus", "minus", "mul", "div", "intdiv", "mod"]
            .into_iter()
            .enumerate()
        {
            for vectorized in [false, true] {
                for strict in [false, true] {
                    let context = Context(Default::default(), strict);
                    let column = |index, field| {
                        let mut column = crate::column::Column::new(index + 1, field);
                        column.index = index;
                        Expression::Column(column)
                    };
                    let integer = FieldType::new(C::LongLong);
                    let left = column(0, field.clone());
                    let right = column(1, integer.clone());
                    let output =
                        crate::builtin_arithmetic::infer_arithmetic_type(op, &left, &right)
                            .unwrap();
                    let expr = crate::new_function::new_function_base(
                        &crate::NoColumns,
                        op,
                        output,
                        vec![left, right],
                    )
                    .unwrap();
                    let mut input = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(
                        &[field.clone(), integer],
                        1,
                    );
                    input.append_datum(0, &value);
                    input.append_int64(1, if name == "json_int" { 1 } else { 2 });
                    let result = if vectorized {
                        try_eval_numeric_batch(&expr, &context, &input).and_then(|batch| {
                            Ok(batch
                                .expect("typed numeric batch must be supported")
                                .remove(0))
                        })
                    } else {
                        expr.eval(&context, input.get_row(0))
                    };
                    let actual = result
                        .map(|value| value.sql_string().unwrap())
                        .map_err(|error| match error {
                            crate::EvalError::Conversion(error) => {
                                let error = error.to_sql_error();
                                (error.code, error.message)
                            }
                            crate::EvalError::TruncatedWrongValue(message) => (1292, message),
                            other => (0, format!("{other:?}")),
                        });
                    let warnings = match name {
                        "json_string" if op == "intdiv" => {
                            vec![(1265, "Data truncated for column '%s' at row %d".to_owned())]
                        }
                        "json_string" => {
                            vec![(1292, "Truncated incorrect DOUBLE value: '2tail'".to_owned())]
                        }
                        "json_null" | "json_object" => {
                            let class = if op == "intdiv" { "DECIMAL" } else { "FLOAT" };
                            let value = if name == "json_null" {
                                "null"
                            } else {
                                r#"{"a": 1}"#
                            };
                            vec![(
                                1292,
                                format!("Truncated incorrect {class} value: '{value}'"),
                            )]
                        }
                        _ => vec![],
                    };
                    let wanted = if strict && !warnings.is_empty() {
                        Err(warnings[0].clone())
                    } else {
                        Ok(expected[index].to_owned())
                    };
                    let warnings = if strict { vec![] } else { warnings };
                    if actual != wanted || *context.0.borrow() != warnings {
                        failures.push(format!("{name}/{op}/{vectorized}/{strict}: value={actual:?}, warnings={:?}; want {wanted:?}, {warnings:?}",context.0.borrow()));
                    }
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

fn temporal_json_arithmetic_cases() -> [(&'static str, [&'static str; 6]); 12] {
    [
        (
            "date",
            [
                "20240133",
                "20240129",
                "40480262",
                "10120065.5000",
                "10120065",
                "1",
            ],
        ),
        (
            "datetime0",
            [
                "20240131235961",
                "20240131235957",
                "40480262471918",
                "10120065617979.5000",
                "10120065617979",
                "1",
            ],
        ),
        (
            "datetime6",
            [
                "20240131235961.600001",
                "20240131235957.600001",
                "40480262471919.200002",
                "10120065617979.8000005000",
                "10120065617979",
                "1.600001",
            ],
        ),
        (
            "timestamp6",
            [
                "20240131235961.600001",
                "20240131235957.600001",
                "40480262471919.200002",
                "10120065617979.8000005000",
                "10120065617979",
                "1.600001",
            ],
        ),
        (
            "duration0",
            [
                "-123454",
                "-123458",
                "-246912",
                "-61728.0000",
                "-61728",
                "0",
            ],
        ),
        (
            "duration6",
            [
                "-123454.600001",
                "-123458.600001",
                "-246913.200002",
                "-61728.3000005000",
                "-61728",
                "-0.600001",
            ],
        ),
        (
            "json_int",
            [
                "9007199254740992",
                "9007199254740991",
                "9007199254740992",
                "9007199254740992",
                "9007199254740993",
                "0",
            ],
        ),
        ("json_float", ["2.3", "-1.7", "0.6", "0.15", "0", "0.3"]),
        ("json_string", ["4", "0", "4", "1", "1", "0"]),
        ("json_null", ["2", "-2", "0", "0", "0", "0"]),
        ("json_object", ["2", "-2", "0", "0", "0", "0"]),
        ("json_true", ["3", "-1", "2", "0.5", "0", "1"]),
    ]
}

fn temporal_json_arithmetic_fixture(name: &str) -> (FieldType, Datum) {
    use tidb_datatype::{BinaryJSON, MySqlDuration, Time, TimeType};
    let fsp = if name.ends_with('6') { 6 } else { 0 };
    let micro = if fsp > 0 { 600001 } else { 0 };
    let code = match name {
        "date" => C::Date,
        "datetime0" | "datetime6" => C::Datetime,
        "timestamp6" => C::Timestamp,
        "duration0" | "duration6" => C::Duration,
        _ => C::Json,
    };
    let mut field = FieldType::new(code);
    let value = match code {
        C::Date | C::Datetime | C::Timestamp => {
            let (hour, minute, second, kind) = match code {
                C::Date => (0, 0, 0, TimeType::Date),
                C::Timestamp => (23, 59, 59, TimeType::Timestamp),
                _ => (23, 59, 59, TimeType::DateTime),
            };
            field.set_decimal(fsp);
            field.set_flen(if fsp > 0 { 26 } else { 19 });
            Datum::Time(
                Time::from_date_checked(2024, 1, 31, hour, minute, second, micro, kind, fsp)
                    .unwrap(),
            )
        }
        C::Duration => {
            field.set_decimal(fsp);
            field.set_flen(10 + fsp);
            Datum::Duration(
                MySqlDuration::new(12, 34, 56, i64::from(micro), fsp)
                    .unwrap()
                    .negated(),
            )
        }
        _ => Datum::Json(
            BinaryJSON::parse(match name {
                "json_int" => "9007199254740993",
                "json_float" => "0.3",
                "json_string" => r#""2tail""#,
                "json_null" => "null",
                "json_object" => r#"{"a":1}"#,
                _ => "true",
            })
            .unwrap(),
        ),
    };
    (field, value)
}

#[test]
fn arithmetic_constant_casts_fold_before_evaluation_and_shape_result_metadata() {
    use crate::scalar_function::try_eval_numeric_batch;
    #[derive(Default)]
    struct Context(std::cell::RefCell<Vec<(u16, String)>>);
    impl crate::Columns for Context {
        fn get(&self, _: &[String]) -> Option<Datum> {
            None
        }
        fn truncate_level(&self) -> crate::ErrorLevel {
            crate::ErrorLevel::Warn
        }
        fn append_warning(&self, code: u16, message: &str) {
            self.0.borrow_mut().push((code, message.to_owned()));
        }
    }
    let metadata = [
        (
            "date",
            [
                (20, 0, "Int", 19, 0),
                (20, 0, "Int", 19, 0),
                (20, 0, "Int", 19, 0),
                (13, 4, "Decimal", 8, 0),
                (20, 0, "Int", 19, 0),
                (20, 0, "Int", 19, 0),
            ],
        ),
        (
            "datetime0",
            [
                (20, 0, "Int", 19, 0),
                (20, 0, "Int", 19, 0),
                (20, 0, "Int", 19, 0),
                (19, 4, "Decimal", 14, 0),
                (20, 0, "Int", 19, 0),
                (20, 0, "Int", 19, 0),
            ],
        ),
        (
            "datetime6",
            [
                (27, 6, "Decimal", 20, 6),
                (27, 6, "Decimal", 20, 6),
                (40, 6, "Decimal", 20, 6),
                (24, 10, "Decimal", 20, 6),
                (20, 0, "Decimal", 20, 6),
                (26, 6, "Decimal", 20, 6),
            ],
        ),
        (
            "timestamp6",
            [
                (27, 6, "Decimal", 20, 6),
                (27, 6, "Decimal", 20, 6),
                (40, 6, "Decimal", 20, 6),
                (24, 10, "Decimal", 20, 6),
                (20, 0, "Decimal", 20, 6),
                (26, 6, "Decimal", 20, 6),
            ],
        ),
        (
            "duration0",
            [
                (20, 0, "Int", 10, 0),
                (20, 0, "Int", 10, 0),
                (20, 0, "Int", 10, 0),
                (11, 4, "Decimal", 6, 0),
                (20, 0, "Int", 10, 0),
                (20, 0, "Int", 10, 0),
            ],
        ),
        (
            "duration6",
            [
                (27, 6, "Decimal", 12, 6),
                (27, 6, "Decimal", 12, 6),
                (32, 6, "Decimal", 12, 6),
                (16, 10, "Decimal", 12, 6),
                (20, 0, "Decimal", 12, 6),
                (20, 6, "Decimal", 12, 6),
            ],
        ),
        (
            "json_int",
            [
                (-1, -1, "Real", 23, -1),
                (-1, -1, "Real", 23, -1),
                (-1, -1, "Real", 23, -1),
                (23, -1, "Real", 23, -1),
                (20, 0, "Decimal", 16, 0),
                (-1, -1, "Real", 23, -1),
            ],
        ),
        (
            "json_float",
            [
                (-1, -1, "Real", 23, -1),
                (-1, -1, "Real", 23, -1),
                (-1, -1, "Real", 23, -1),
                (23, -1, "Real", 23, -1),
                (20, 0, "Decimal", 1, 1),
                (-1, -1, "Real", 23, -1),
            ],
        ),
        (
            "json_string",
            [
                (-1, -1, "Real", 23, -1),
                (-1, -1, "Real", 23, -1),
                (-1, -1, "Real", 23, -1),
                (23, -1, "Real", 23, -1),
                (20, 0, "Decimal", 1, 0),
                (-1, -1, "Real", 23, -1),
            ],
        ),
        (
            "json_null",
            [
                (-1, -1, "Real", 23, -1),
                (-1, -1, "Real", 23, -1),
                (-1, -1, "Real", 23, -1),
                (23, -1, "Real", 23, -1),
                (20, 0, "Decimal", 1, 0),
                (-1, -1, "Real", 23, -1),
            ],
        ),
        (
            "json_object",
            [
                (-1, -1, "Real", 23, -1),
                (-1, -1, "Real", 23, -1),
                (-1, -1, "Real", 23, -1),
                (23, -1, "Real", 23, -1),
                (20, 0, "Decimal", 1, 0),
                (-1, -1, "Real", 23, -1),
            ],
        ),
        (
            "json_true",
            [
                (-1, -1, "Real", 23, -1),
                (-1, -1, "Real", 23, -1),
                (-1, -1, "Real", 23, -1),
                (23, -1, "Real", 23, -1),
                (20, 0, "Decimal", 1, 0),
                (-1, -1, "Real", 23, -1),
            ],
        ),
    ];
    let mut failures = Vec::new();
    for ((name, values), (meta_name, meta)) in
        temporal_json_arithmetic_cases().into_iter().zip(metadata)
    {
        assert_eq!(name, meta_name);
        for (index, op) in ["plus", "minus", "mul", "div", "intdiv", "mod"]
            .into_iter()
            .enumerate()
        {
            for vectorized in [false, true] {
                let context = Context::default();
                let (field, value) = temporal_json_arithmetic_fixture(name);
                let integer = FieldType::new(C::LongLong);
                let mut right = crate::column::Column::new(2, integer.clone());
                right.index = 0;
                let expr = crate::new_function::new_function_base(
                    &context,
                    op,
                    integer.clone(),
                    vec![
                        Expression::Constant(crate::constant::Constant::new(value, field)),
                        Expression::Column(right),
                    ],
                )
                .unwrap();
                let Expression::ScalarFunction(function) = &expr else {
                    panic!("non-constant arithmetic must remain a function")
                };
                let ret = expr.static_type().unwrap();
                let arg = function.args[0].static_type().unwrap();
                let actual_meta = (
                    ret.flen(),
                    ret.decimal(),
                    format!("{:?}", arg.eval_type()),
                    arg.flen(),
                    arg.decimal(),
                );
                let wanted = meta[index];
                if actual_meta != (wanted.0, wanted.1, wanted.2.to_owned(), wanted.3, wanted.4) {
                    failures.push(format!(
                        "{name}/{op}: metadata {actual_meta:?}; want {wanted:?}"
                    ));
                }
                let build_warnings = std::mem::take(&mut *context.0.borrow_mut());
                let expected_warning = match name {
                    "json_string" if op == "intdiv" => {
                        Some((1265, "Data truncated for column '%s' at row %d".to_owned()))
                    }
                    "json_string" => {
                        Some((1292, "Truncated incorrect DOUBLE value: '2tail'".to_owned()))
                    }
                    "json_null" | "json_object" => Some((
                        1292,
                        format!(
                            "Truncated incorrect {} value: '{}'",
                            if op == "intdiv" { "DECIMAL" } else { "FLOAT" },
                            if name == "json_null" {
                                "null"
                            } else {
                                r#"{"a": 1}"#
                            }
                        ),
                    )),
                    _ => None,
                };
                if build_warnings != expected_warning.into_iter().collect::<Vec<_>>() {
                    failures.push(format!(
                        "{name}/{op}: wrong construction warnings {build_warnings:?}"
                    ));
                }
                let mut input = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(&[integer], 2);
                for _ in 0..2 {
                    input.append_int64(0, if name == "json_int" { 1 } else { 2 });
                }
                let results = if vectorized {
                    try_eval_numeric_batch(&expr, &context, &input)
                        .unwrap()
                        .unwrap()
                } else {
                    (0..2)
                        .map(|i| expr.eval(&context, input.get_row(i)).unwrap())
                        .collect()
                };
                let actual = results
                    .iter()
                    .map(|v| v.sql_string().unwrap())
                    .collect::<Vec<_>>();
                if actual != vec![values[index]; 2] || !context.0.borrow().is_empty() {
                    failures.push(format!(
                        "{name}/{op}/{vectorized}: values {actual:?}, runtime warnings {:?}",
                        context.0.borrow()
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn strict_scalar_decimal_precision_probes_preserve_runtime_evaluation() {
    use crate::scalar_function::ScalarFunction;
    #[derive(Default)]
    struct Context(std::cell::RefCell<Vec<(u16, String)>>, bool);
    impl crate::Columns for Context {
        fn get(&self, _: &[String]) -> Option<Datum> {
            None
        }
        fn truncate_level(&self) -> crate::ErrorLevel {
            if self.1 {
                crate::ErrorLevel::Error
            } else {
                crate::ErrorLevel::Warn
            }
        }
        fn append_warning(&self, code: u16, message: &str) {
            self.0.borrow_mut().push((code, message.to_owned()));
        }
    }
    let literal = |value, field| Expression::Constant(crate::constant::Constant::new(value, field));
    for (name, values) in [
        ("json_null", ["0", "0", "2"]),
        ("json_string", ["1", "1", "4"]),
        (
            "json_int",
            ["4503599627370496", "4503599627370496", "9007199254740994"],
        ),
        ("real_expr", ["0", "0.625", "3.25"]),
        ("string_expr", ["1", "1", "4"]),
        (
            "datetime_expr",
            [
                "10120065617979",
                "10120065617979.8000005000",
                "20240131235961.600001",
            ],
        ),
    ] {
        for strict in [false, true] {
            for (op, value) in ["intdiv", "div", "plus"].into_iter().zip(values) {
                let context = Context(Default::default(), strict);
                let left = match name {
                    "real_expr" => crate::new_function::new_function_base(
                        &crate::NoColumns,
                        "plus",
                        FieldType::new(C::Double),
                        vec![
                            literal(Datum::Real(1.25), FieldType::new(C::Double)),
                            literal(Datum::Real(0.0), FieldType::new(C::Double)),
                        ],
                    )
                    .unwrap()
                    .into_scalar_function()
                    .unwrap(),
                    "string_expr" => crate::new_function::new_function_base(
                        &crate::NoColumns,
                        "concat",
                        FieldType::new(C::VarString),
                        vec![
                            literal(
                                Datum::new_string_datum("2tail"),
                                FieldType::new(C::VarString),
                            ),
                            literal(Datum::new_string_datum(""), FieldType::new(C::VarString)),
                        ],
                    )
                    .unwrap()
                    .into_scalar_function()
                    .unwrap(),
                    "datetime_expr" => {
                        let (field, value) = temporal_json_arithmetic_fixture("datetime6");
                        crate::new_function::new_function_base(
                            &crate::NoColumns,
                            "ifnull",
                            field.clone(),
                            vec![literal(value, field.clone()), literal(Datum::Null, field)],
                        )
                        .unwrap()
                        .into_scalar_function()
                        .unwrap()
                    }
                    _ => {
                        let text = match name {
                            "json_null" => "null",
                            "json_string" => r#""2tail""#,
                            _ => "9007199254740993",
                        };
                        crate::builtin_cast::cast_function_for_test(
                            literal(Datum::new_string_datum(text), FieldType::new(C::VarString)),
                            FieldType::new(C::Json).with_added_flags(FieldTypeFlags::PARSE_TO_JSON),
                        )
                    }
                };
                let integer = FieldType::new(C::LongLong);
                let mut right = crate::column::Column::new(2, integer.clone());
                right.index = 0;
                let expr = crate::new_function::new_function_base(
                    &context,
                    op,
                    integer.clone(),
                    vec![Expression::ScalarFunction(left), Expression::Column(right)],
                )
                .unwrap();
                let Expression::ScalarFunction(function) = &expr else {
                    panic!("arithmetic must remain a function")
                };
                assert!(
                    matches!(function.args[0], Expression::ScalarFunction(_)),
                    "{name}/{op}"
                );
                let metadata = match (name, op) {
                    (_, "intdiv") => (20, 0),
                    ("datetime_expr", "div") => (24, 10),
                    ("datetime_expr", "plus") => (27, 6),
                    (_, "div") => (23, -1),
                    _ => (-1, -1),
                };
                let field = expr.static_type().unwrap();
                assert_eq!(
                    (field.flen(), field.decimal()),
                    metadata,
                    "{name}/{op}/{strict}"
                );
                let warning = match name {
                    "json_string" if op == "intdiv" => {
                        Some((1265, "Data truncated for column '%s' at row %d".to_owned()))
                    }
                    "json_string" | "string_expr" => Some((
                        1292,
                        format!(
                            "Truncated incorrect {} value: '2tail'",
                            if op == "intdiv" { "DECIMAL" } else { "DOUBLE" }
                        ),
                    )),
                    "json_null" => Some((
                        1292,
                        format!(
                            "Truncated incorrect {} value: 'null'",
                            if op == "intdiv" { "DECIMAL" } else { "FLOAT" }
                        ),
                    )),
                    _ => None,
                };
                let expected_build = if op == "intdiv" && !strict {
                    warning.clone().into_iter().collect::<Vec<_>>()
                } else {
                    vec![]
                };
                assert_eq!(
                    std::mem::take(&mut *context.0.borrow_mut()),
                    expected_build,
                    "{name}/{op}/{strict}"
                );
                let mut input = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(&[integer], 1);
                input.append_int64(0, 2);
                for _ in 0..2 {
                    let result = expr
                        .eval(&context, input.get_row(0))
                        .map(|value| value.sql_string().unwrap())
                        .map_err(|error| match error {
                            crate::EvalError::Conversion(error) => {
                                let error = error.to_sql_error();
                                (error.code, error.message)
                            }
                            crate::EvalError::TruncatedWrongValue(message) => (1292, message),
                            other => (0, format!("{other:?}")),
                        });
                    let expected = if strict && warning.is_some() {
                        Err(warning.clone().unwrap())
                    } else {
                        Ok(value.to_owned())
                    };
                    assert_eq!(result, expected, "{name}/{op}/{strict}");
                    let expected_warnings = if strict {
                        vec![]
                    } else {
                        warning.clone().into_iter().collect()
                    };
                    assert_eq!(
                        std::mem::take(&mut *context.0.borrow_mut()),
                        expected_warnings,
                        "{name}/{op}/{strict}"
                    );
                }
            }
        }
    }
}

#[test]
fn json_cast_arithmetic_batches_preserve_go_operand_passes() {
    use crate::scalar_function::{try_eval_numeric_batch, ScalarFunction};
    #[derive(Default)]
    struct Context(std::cell::RefCell<Vec<(u16, String)>>);
    impl crate::Columns for Context {
        fn get(&self, _: &[String]) -> Option<Datum> {
            None
        }
        fn truncate_level(&self) -> crate::ErrorLevel {
            crate::ErrorLevel::Warn
        }
        fn append_warning(&self, code: u16, message: &str) {
            self.0.borrow_mut().push((code, message.to_owned()));
        }
    }
    for kind in ["valid", "invalid", "null"] {
        for (op, expected_values) in [
            ("plus", ["5", "9"]),
            ("minus", ["-1", "1"]),
            ("mul", ["6", "20"]),
            ("div", ["0.6666666666666666", "1.25"]),
            ("intdiv", ["0", "1"]),
            ("mod", ["2", "1"]),
        ] {
            for vectorized in [false, true] {
                for selected in [false, true] {
                    let context = Context::default();
                    let string = FieldType::new(C::VarString);
                    let cast = |index| {
                        let mut column = crate::column::Column::new(index + 1, string.clone());
                        column.index = index;
                        Expression::ScalarFunction(crate::builtin_cast::cast_function_for_test(
                            Expression::Column(column),
                            FieldType::new(C::Json).with_added_flags(FieldTypeFlags::PARSE_TO_JSON),
                        ))
                    };
                    let expression = crate::new_function::new_function_base(
                        &context,
                        op,
                        FieldType::new(C::Double),
                        vec![cast(0), cast(1)],
                    )
                    .unwrap();
                    assert!(context.0.borrow().is_empty());
                    let mut input = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(
                        &[string.clone(), string],
                        2,
                    );
                    input.append_datum(0, &Datum::new_string_datum(r#""2tail""#));
                    input.append_datum(1, &Datum::new_string_datum(r#""3tail""#));
                    input.append_datum(
                        0,
                        &match kind {
                            "invalid" => Datum::new_string_datum("notjson"),
                            "null" => Datum::Null,
                            _ => Datum::new_string_datum(r#""5tail""#),
                        },
                    );
                    input.append_datum(
                        1,
                        &Datum::new_string_datum(if kind == "null" {
                            "notjson"
                        } else {
                            r#""4tail""#
                        }),
                    );
                    if selected {
                        input.set_sel(Some(vec![0]));
                    }
                    let result = if vectorized {
                        try_eval_numeric_batch(&expression, &context, &input).map(|values| {
                            values.expect("JSON cast arithmetic must use ordered batches")
                        })
                    } else {
                        (0..input.num_rows())
                            .map(|index| expression.eval(&context, input.get_row(index)))
                            .collect()
                    };
                    let fails = !selected
                        && (kind == "invalid"
                            || (kind == "null" && (vectorized || matches!(op, "plus" | "mod"))));
                    let label = format!("{kind}/{op}/{vectorized}/{selected}");
                    if fails {
                        assert_eq!(
                            result,
                            Err(crate::EvalError::Json(crate::JsonError::InvalidText)),
                            "{label}"
                        );
                    } else {
                        let values = result
                            .unwrap()
                            .iter()
                            .map(|value| {
                                if value.is_null() {
                                    "NULL".to_owned()
                                } else {
                                    value.sql_string().unwrap()
                                }
                            })
                            .collect::<Vec<_>>();
                        let expected = if selected {
                            vec![expected_values[0]]
                        } else if kind == "null" {
                            vec![expected_values[0], "NULL"]
                        } else {
                            expected_values.to_vec()
                        };
                        assert_eq!(values, expected, "{label}");
                    }
                    let inputs = if selected {
                        vec!["2tail", "3tail"]
                    } else if !vectorized {
                        if kind == "valid" {
                            vec!["2tail", "3tail", "5tail", "4tail"]
                        } else {
                            vec!["2tail", "3tail"]
                        }
                    } else {
                        match kind {
                            "invalid" => vec![],
                            "null" => vec!["2tail"],
                            _ => vec!["2tail", "5tail", "3tail", "4tail"],
                        }
                    };
                    let warnings = inputs
                        .into_iter()
                        .map(|text| {
                            if op == "intdiv" {
                                (1265, "Data truncated for column '%s' at row %d".to_owned())
                            } else {
                                (1292, format!("Truncated incorrect DOUBLE value: '{text}'"))
                            }
                        })
                        .collect::<Vec<_>>();
                    assert_eq!(*context.0.borrow(), warnings, "{label}");
                }
            }
        }
    }

    // The same admitted string signature also handles JSON string values
    // and binary opaque JSON; neither may be silently parsed as a document.
    for binary in [false, true] {
        for parse in [false, true] {
            for op in ["plus", "intdiv"] {
                for vectorized in [false, true] {
                    let context = Context::default();
                    let mut string = FieldType::new(C::VarString);
                    if binary {
                        string.set_charset_name("binary");
                        string.set_collation_name("binary");
                    }
                    let mut column = crate::column::Column::new(1, string.clone());
                    column.index = 0;
                    let mut json = FieldType::new(C::Json);
                    if parse {
                        json.add_flags(FieldTypeFlags::PARSE_TO_JSON);
                    }
                    let cast =
                        Expression::ScalarFunction(crate::builtin_cast::cast_function_for_test(
                            Expression::Column(column),
                            json,
                        ));
                    let right = Expression::Constant(crate::constant::Constant::new(
                        Datum::Int(2),
                        FieldType::new(C::LongLong),
                    ));
                    let expression = crate::new_function::new_function_base(
                        &context,
                        op,
                        FieldType::new(C::Double),
                        vec![cast, right],
                    )
                    .unwrap();
                    let mut input = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(&[string], 2);
                    input.append_datum(0, &Datum::new_string_datum("2"));
                    input.append_null(0);
                    let values = if vectorized {
                        try_eval_numeric_batch(&expression, &context, &input)
                            .unwrap()
                            .unwrap()
                    } else {
                        (0..2)
                            .map(|index| expression.eval(&context, input.get_row(index)).unwrap())
                            .collect()
                    };
                    let first = match (binary, op) {
                        (false, "plus") => "4",
                        (false, _) => "1",
                        (true, "plus") => "2",
                        _ => "0",
                    };
                    assert_eq!(values[0].sql_string().unwrap(), first);
                    assert!(values[1].is_null());
                    let warnings = if binary {
                        vec![(
                            1292,
                            format!(
                                "Truncated incorrect {} value: '\"base64:type253:Mg==\"'",
                                if op == "intdiv" { "DECIMAL" } else { "FLOAT" }
                            ),
                        )]
                    } else {
                        vec![]
                    };
                    assert_eq!(
                        *context.0.borrow(),
                        warnings,
                        "binary={binary}/parse={parse}/{op}/{vectorized}"
                    );
                }
            }
        }
    }
}

#[test]
fn json_cast_source_signatures_preserve_binary_types_in_both_modes() {
    use crate::scalar_function::{try_eval_numeric_batch, ScalarFunction};
    use tidb_charset::Collation;
    use tidb_datatype::{BinaryJSON, BinaryJSONValue, BinaryLiteral, MysqlEnum, MysqlSet};
    let cases = [
        ("int", 9, "-1"),
        ("uint", 10, "18446744073709551615"),
        ("year", 10, "2024"),
        ("boolean", 4, "true"),
        ("real", 11, "1.0"),
        ("float", 11, "0.10000000149011612"),
        ("decimal", 11, "1.0"),
        ("decimal_large", 11, "9.007199254740992e15"),
        ("date", 14, "\"2024-01-31\""),
        ("datetime", 15, "\"2024-01-31 23:59:59.000000\""),
        ("timestamp", 16, "\"2024-01-31 23:59:59.000000\""),
        ("duration", 17, "\"-12:34:56.000000\""),
        ("bit", 9, "-1"),
        ("bit_unsigned", 10, "18446744073709551615"),
        ("enum", 9, "123"),
        ("set", 9, "123"),
        ("json_uint", 10, "1"),
    ];
    let mut failures = vec![];
    for (name, code, text) in cases {
        let mut field = FieldType::new(C::LongLong);
        let value = match name {
            "int" => Datum::Int(-1),
            "uint" => {
                field.add_flags(FieldTypeFlags::UNSIGNED);
                Datum::UInt(u64::MAX)
            }
            "year" => {
                field = FieldType::new(C::Year);
                Datum::Int(2024)
            }
            "boolean" => {
                field.add_flags(FieldTypeFlags::IS_BOOLEAN);
                Datum::Int(2)
            }
            "real" => {
                field = FieldType::new(C::Double);
                Datum::Real(1.0)
            }
            "float" => {
                field = FieldType::new(C::Float);
                Datum::Float32(f64::from(0.1_f32))
            }
            "decimal" | "decimal_large" => {
                field = FieldType::new(C::NewDecimal);
                field.set_flen(20);
                field.set_decimal(1);
                Datum::Decimal(tidb_datatype::Decimal::from_literal(if name == "decimal" {
                    "1.0"
                } else {
                    "9007199254740993.0"
                }))
            }
            "date" | "datetime" | "duration" => {
                let fixture = temporal_json_arithmetic_fixture(match name {
                    "date" => "date",
                    "datetime" => "datetime0",
                    _ => "duration0",
                });
                field = fixture.0;
                fixture.1
            }
            "timestamp" => {
                field = FieldType::new(C::Timestamp);
                field.set_decimal(0);
                Datum::Time(
                    tidb_datatype::Time::from_date_checked(
                        2024,
                        1,
                        31,
                        23,
                        59,
                        59,
                        0,
                        tidb_datatype::TimeType::Timestamp,
                        0,
                    )
                    .unwrap(),
                )
            }
            "bit" | "bit_unsigned" => {
                field = FieldType::new(C::Bit);
                field.set_flen(64);
                if name == "bit_unsigned" {
                    field.add_flags(FieldTypeFlags::UNSIGNED)
                };
                Datum::Bit(BinaryLiteral::from(u64::MAX.to_be_bytes().to_vec()))
            }
            "enum" => {
                field = FieldType::new(C::Enum);
                Datum::Enum(MysqlEnum::new("123", 2), Collation::Utf8Mb4Bin)
            }
            "set" => {
                field = FieldType::new(C::Set);
                Datum::Set(MysqlSet::new("123", 2), Collation::Utf8Mb4Bin)
            }
            _ => {
                field = FieldType::new(C::Json);
                Datum::Json(BinaryJSON::from_typed_value(&BinaryJSONValue::Uint64(1)).unwrap())
            }
        };
        for parse_document in [false, true] {
            for vectorized in [false, true] {
                for selected in [false, true] {
                    let mut column = crate::column::Column::new(1, field.clone());
                    column.index = 0;
                    let mut expression =
                        Expression::ScalarFunction(crate::builtin_cast::cast_function_for_test(
                            Expression::Column(column),
                            FieldType::new(C::Json),
                        ));
                    if !parse_document {
                        crate::expr_util::disable_parse_json_flag_4_expr(&mut expression);
                    }
                    let mut input = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(
                        std::slice::from_ref(&field),
                        2,
                    );
                    input.append_datum(0, &value);
                    input.append_null(0);
                    if selected {
                        input.set_sel(Some(vec![1, 0]));
                    }
                    let result = if vectorized {
                        try_eval_numeric_batch(&expression, &crate::NoColumns, &input).and_then(
                            |values| {
                                values.ok_or(crate::EvalError::Unsupported("JSON batch declined"))
                            },
                        )
                    } else {
                        (0..2)
                            .map(|index| expression.eval(&crate::NoColumns, input.get_row(index)))
                            .collect()
                    };
                    let actual = result.map(|values| {
                        values
                            .into_iter()
                            .map(|value| match value {
                                Datum::Json(value) => {
                                    Ok(Some((value.type_code(), value.to_string())))
                                }
                                Datum::Null => Ok(None),
                                _ => Err("not JSON"),
                            })
                            .collect::<Result<Vec<_>, _>>()
                    });
                    let (code, text) = if !parse_document && matches!(name, "enum" | "set") {
                        (12, "\"123\"")
                    } else {
                        (code, text)
                    };
                    let mut expected = vec![Some((code, text.to_owned())), None];
                    if selected {
                        expected.reverse();
                    }
                    if actual != Ok(Ok(expected.clone())) {
                        failures.push(format!("{name}/parse={parse_document}/vec={vectorized}/sel={selected}: {actual:?}; expected {expected:?}"));
                    }
                }
            }
        }
    }

    let vector = FieldType::new(C::VectorFloat32);
    let mut column = crate::column::Column::new(1, vector.clone());
    column.index = 0;
    let expression = Expression::ScalarFunction(crate::builtin_cast::cast_function_for_test(
        Expression::Column(column),
        FieldType::new(C::Json),
    ));
    let mut input = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(&[vector], 1);
    input.append_null(0);
    let result = expression.eval(&crate::NoColumns, input.get_row(0));
    if result
        != Err(crate::EvalError::Vector(
            "cannot cast from vector to json".to_owned(),
        ))
    {
        failures.push(format!(
            "vector NULL cast must fail without reading the argument: {result:?}"
        ));
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
