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

//! The operators' signatures over constants, through Go's door
//! `funcs[op].getFunction(datumsToConstants(args))`: arithmetic
//! (`pkg/expression/builtin_arithmetic.go`), comparison
//! (`builtin_compare.go`) and unary minus (`builtin_op.go`).

use super::{builtin_in, eval_builtin_func_over};
use crate::constant::Constant;
use crate::expression::Expression;
use crate::scalar_function::binary_op_name;
use crate::coerce::{bytes_to_f64, to_f64_with_mysql_string};
use crate::{Datum, Decimal, EvalError, NoColumns};
use tidb_ast::BinaryOp;
use tidb_charset::Collation;
use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags, VectorFloat32};

fn eval_binary(op: BinaryOp, lhs: Datum, rhs: Datum) -> Result<Datum, EvalError> {
    eval_binary_in(op, lhs, rhs, &NoColumns)
}

fn eval_binary_in(
    op: BinaryOp,
    lhs: Datum,
    rhs: Datum,
    ctx: &dyn crate::Columns,
) -> Result<Datum, EvalError> {
    builtin_in(binary_op_name(op), &[lhs, rhs], ctx)
}

/// The 1690 error of `lhs op rhs` in the range of `class`.
fn out_of_range(class: &'static str, op: BinaryOp, lhs: &Datum, rhs: &Datum) -> EvalError {
    let text = |value: &Datum| value.sql_string().unwrap();
    let (lhs, rhs) = (text(lhs), text(rhs));
    EvalError::DataOutOfRange {
        value: class,
        expression: match op {
            BinaryOp::Plus => format!("({lhs} + {rhs})"),
            BinaryOp::Minus => format!("({lhs} - {rhs})"),
            BinaryOp::Mul => format!("({lhs} * {rhs})"),
            BinaryOp::Div => format!("({lhs} / {rhs})"),
            BinaryOp::IntDiv => format!("({lhs} DIV {rhs})"),
            _ => panic!("{op:?} has no overflow"),
        },
    }
}

/// [`out_of_range`] of an integer signature. Go's `types.DivInt64` family
/// writes DIV's operands as a pair.
fn int_out_of_range(op: BinaryOp, lhs: &Datum, rhs: &Datum) -> EvalError {
    let unsigned = matches!(lhs, Datum::UInt(_)) || matches!(rhs, Datum::UInt(_));
    let class = if unsigned { "BIGINT UNSIGNED" } else { "BIGINT" };
    if op != BinaryOp::IntDiv {
        return out_of_range(class, op, lhs, rhs);
    }
    EvalError::DataOutOfRange {
        value: class,
        expression: format!("({}, {})", lhs.sql_string().unwrap(), rhs.sql_string().unwrap()),
    }
}

fn vector(values: Vec<f32>) -> Datum {
    Datum::new_vector_float32(VectorFloat32::must_create(values))
}

#[test]
fn vector_arithmetic_uses_the_source_elementwise_signatures() {
    assert_eq!(
        eval_binary(
            BinaryOp::Plus,
            vector(vec![1.0, 2.0]),
            vector(vec![3.0, 4.0])
        ),
        Ok(vector(vec![4.0, 6.0]))
    );
    assert_eq!(
        eval_binary(
            BinaryOp::Minus,
            vector(vec![3.0, 4.0]),
            vector(vec![1.0, 2.0])
        ),
        Ok(vector(vec![2.0, 2.0]))
    );
    assert_eq!(
        eval_binary(
            BinaryOp::Mul,
            vector(vec![3.0, 4.0]),
            vector(vec![2.0, 0.5])
        ),
        Ok(vector(vec![6.0, 2.0]))
    );
    assert_eq!(
        eval_binary(BinaryOp::Plus, vector(vec![1.0]), Datum::Null),
        Ok(Datum::Null)
    );
    assert!(matches!(
        eval_binary(BinaryOp::Plus, vector(vec![1.0]), vector(vec![1.0, 2.0])),
        Err(EvalError::Vector(message)) if message == "vectors have different dimensions: 1 and 2"
    ));
}

#[test]
fn vector_comparisons_use_the_vector_signature_and_text_cast() {
    assert_eq!(
        eval_binary(
            BinaryOp::Eq,
            vector(vec![1.0, 2.0]),
            Datum::new_string_datum("[1,2]")
        ),
        Ok(Datum::Int(1))
    );
    assert_eq!(
        eval_binary(BinaryOp::Lt, vector(vec![1.0, 2.0]), vector(vec![1.0, 3.0])),
        Ok(Datum::Int(1))
    );
    assert_eq!(
        eval_binary(BinaryOp::Eq, vector(vec![1.0]), Datum::Null),
        Ok(Datum::Null)
    );
    assert_eq!(
        eval_binary(BinaryOp::NullEq, vector(vec![1.0]), Datum::Null),
        Ok(Datum::Int(0))
    );
}

/// A `Columns` resolver that keeps every warning it is handed, so a test
/// can assert the CODE, the exact MESSAGE, and the COUNT.
#[derive(Default)]
struct WarningLog(std::cell::RefCell<Vec<(u16, String)>>);

impl crate::Columns for WarningLog {
    fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
        None
    }
    fn append_warning(&self, code: u16, message: &str) {
        self.0.borrow_mut().push((code, message.to_owned()));
    }
}

impl WarningLog {
    fn taken(&self) -> Vec<(u16, String)> {
        self.0.take()
    }
}

struct TemporalContext {
    modes: tidb_datatype::DateModes,
    zone: tidb_datatype::SessionTimeZone,
    warnings: std::cell::RefCell<Vec<(u16, String)>>,
}

impl TemporalContext {
    fn new(modes: tidb_datatype::DateModes, zone: tidb_datatype::SessionTimeZone) -> Self {
        Self {
            modes,
            zone,
            warnings: std::cell::RefCell::new(Vec::new()),
        }
    }

    fn warnings(&self) -> Vec<(u16, String)> {
        self.warnings.borrow().clone()
    }
}

impl crate::Columns for TemporalContext {
    fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
        None
    }

    fn append_warning(&self, code: u16, message: &str) {
        self.warnings.borrow_mut().push((code, message.to_owned()));
    }

    fn date_modes(&self) -> tidb_datatype::DateModes {
        self.modes
    }

    fn time_zone(&self) -> tidb_datatype::SessionTimeZone {
        self.zone.clone()
    }
}

#[test]
fn time_comparison_uses_statement_date_modes_and_warning_sink() {
    let zone = tidb_datatype::SessionTimeZone::utc();
    let left = Datum::new_time(
        tidb_datatype::parse_datetime("2020-02-28", &zone, true, true)
            .unwrap()
            .time,
    );
    let right = Datum::new_string_datum("2020-02-31");
    let strict = TemporalContext::new(
        tidb_datatype::DateModes {
            no_zero_date: true,
            no_zero_in_date: true,
            allow_invalid_dates: false,
        },
        zone.clone(),
    );

    assert_eq!(
        eval_binary_in(
            BinaryOp::Lt,
            left.clone(),
            right.clone(),
            &strict,
        ),
        Ok(Datum::Null)
    );
    assert_eq!(
        strict.warnings(),
        vec![(1292, "Incorrect datetime value: '2020-2-31'".to_owned())]
    );

    let relaxed = TemporalContext::new(
        tidb_datatype::DateModes {
            no_zero_date: true,
            no_zero_in_date: true,
            allow_invalid_dates: true,
        },
        zone,
    );
    assert_eq!(
        eval_binary_in(
            BinaryOp::Lt,
            left,
            right,
            &relaxed,
        ),
        Ok(Datum::Int(1))
    );
    assert!(relaxed.warnings().is_empty());
}

#[test]
fn time_comparison_uses_statement_timezone_for_offset_text() {
    let utc = tidb_datatype::SessionTimeZone::utc();
    let plus_two = tidb_datatype::SessionTimeZone::Fixed {
        name: "+02:00".into(),
        offset_secs: 2 * 60 * 60,
    };
    let left = Datum::new_time(
        tidb_datatype::parse_datetime("2020-01-01 00:00:00", &utc, true, false)
            .unwrap()
            .time,
    );
    let right = Datum::new_string_datum("2020-01-01 00:00:00+01:00");
    let utc_ctx = TemporalContext::new(tidb_datatype::DateModes::default(), utc);
    assert_eq!(
        eval_binary_in(
            BinaryOp::Gt,
            left.clone(),
            right.clone(),
            &utc_ctx,
        ),
        Ok(Datum::Int(1))
    );

    let plus_two_ctx = TemporalContext::new(tidb_datatype::DateModes::default(), plus_two);
    assert_eq!(
        eval_binary_in(
            BinaryOp::Gt,
            left,
            right,
            &plus_two_ctx,
        ),
        Ok(Datum::Int(0))
    );
}

fn truncated(text: &str) -> (u16, String) {
    (1292, format!("Truncated incorrect DOUBLE value: '{text}'"))
}

/// The 1292 warning Go raises while coercing a string into the ETReal
/// domain, which this crate had no channel for until `Columns` was
/// threaded into the values-only dispatch.
///
/// Every expectation is a `gorun` capture against a real session, read off
/// `SHOW WARNINGS`. The three properties that matter are all pinned here,
/// because getting the value right while getting any of them wrong still
/// diverges on the recorded warning line:
///
///  * the CODE and the exact MESSAGE, including that the quoted text is
///    the TRIMMED operand;
///  * WHICH operands raise it -- a full numeric string, a trailing `.`,
///    a trailing `e`, and the EMPTY string all raise NOTHING, and the
///    empty string is silent only because the engine reaches this
///    coercion with `isFuncCast` set;
///  * the COUNT: one per coercion, never deduplicated, so a two-operand
///    expression over two bad strings raises TWO.
#[test]
fn string_to_real_coercion_raises_go_truncation_warnings() {
    let log = WarningLog::default();
    let s = |text: &str| Datum::new_string_datum(text.to_owned());

    assert_eq!(to_f64_with_mysql_string(&s("12abc"), &log), Ok(12.0));
    assert_eq!(log.taken(), vec![truncated("12abc")]);

    // The message names the operand AFTER `strings.TrimSpace`, and a
    // padded but otherwise complete number raises nothing at all.
    assert_eq!(to_f64_with_mysql_string(&s(" 12abc "), &log), Ok(12.0));
    assert_eq!(log.taken(), vec![truncated("12abc")]);
    assert_eq!(to_f64_with_mysql_string(&s(" 12 "), &log), Ok(12.0));
    assert_eq!(log.taken(), vec![]);

    // Silent rows. `12.` and `1e` are Go's own two "shorter prefix, no
    // error" returns from `getValidFloatPrefix`, and the empty string is
    // the `isFuncCast` exemption.
    for quiet in ["12", "12.5", "12.", "1e", ""] {
        assert!(to_f64_with_mysql_string(&s(quiet), &log).is_ok());
        assert_eq!(log.taken(), vec![], "{quiet:?}");
    }

    // A prefix with no digits at all still reads 0 and still warns, and
    // an out-of-range exponent saturates to f64::MAX with the SAME
    // message rather than a distinct overflow one.
    assert_eq!(to_f64_with_mysql_string(&s("abc"), &log), Ok(0.0));
    assert_eq!(log.taken(), vec![truncated("abc")]);
    assert_eq!(to_f64_with_mysql_string(&s("1e400"), &log), Ok(f64::MAX));
    assert_eq!(log.taken(), vec![truncated("1e400")]);

    // A comparison raises it only when the string actually meets a
    // NUMBER:  picks ETReal for that pair, while a
    // string/string comparison stays in the string domain and warns
    // nothing (captured both ways).
    assert_eq!(
        eval_binary_in(
            BinaryOp::Eq,
            s("12abc"),
            Datum::Int(12),
            &log,
        ),
        Ok(Datum::Int(1))
    );
    assert_eq!(log.taken(), vec![truncated("12abc")]);
    assert_eq!(
        eval_binary_in(
            BinaryOp::Eq,
            s("12abc"),
            s("3xyz"),
            &log,
        ),
        Ok(Datum::Int(0))
    );
    assert_eq!(log.taken(), vec![]);

    // One warning per coercion, never deduplicated: both arguments of a
    // two-argument builtin raise their own.
    assert_eq!(
        super::eval_builtin_func("POW", &[s("2abc"), s("3xyz")], &log)
            .expect("dispatches"),
        Ok(Datum::Real(8.0))
    );
    assert_eq!(log.taken(), vec![truncated("2abc"), truncated("3xyz")]);

    // The same sink serves every family that coerces, not just math:
    // FIELD, FORMAT, INTERVAL and FORMAT_BYTES each raise their own.
    assert!(super::builtin_in("field", &[Datum::Int(1), s("12abc")], &log).is_ok());
    assert_eq!(log.taken(), vec![truncated("12abc")]);
    assert!(crate::string_fn::format_num(&[s("12abc"), Datum::Int(2)], &log).is_ok());
    assert_eq!(log.taken(), vec![truncated("12abc")]);
    assert!(
        super::eval_builtin_func("INTERVAL", &[Datum::Int(1), s("12abc")], &log)
            .expect("dispatches")
            .is_ok()
    );
    assert_eq!(log.taken(), vec![truncated("12abc")]);
    assert!(
        super::eval_builtin_func("FORMAT_BYTES", &[s("12abc")], &log)
            .expect("dispatches")
            .is_ok()
    );
    assert_eq!(log.taken(), vec![truncated("12abc")]);
}

/// `MIN`/`MAX` over a `json` column -- TiDB's own issue-31640 case, whose
/// recorded answers are `min(a)` = `1` and `max(a)` = `[3, 4]` over
/// `'"a"','"B"','"c"','"D"','{"a":1}','1','{"b":2}','[1,2]','[3,4]'`
/// (`tests/integrationtest/r/expression/issues.result`). Aggregation
/// compares through `compare_datums` -> `eval_binary`, so before the JSON
/// arm existed both operands fell past every guard into the integer-only
/// path and its `unreachable!` ABORTED the process -- which is what made
/// `expression/issues` and `expression/json` crashing topics.
///
/// The ordering asserted here is Go `CompareBinaryJSON`'s type precedence
/// (number < string < object < array), not merely "does not panic": a JSON
/// comparison silently answering by some other rule would change which row
/// `MIN` returns.
#[test]
fn json_operands_compare_by_gos_json_type_precedence_instead_of_aborting() {
    use tidb_datatype::BinaryJSON;
    let json = |text: &str| Datum::Json(BinaryJSON::parse(text).unwrap());
    // Number is the lowest precedence, array the highest.
    for (lower, higher) in [
        ("1", r#""a""#),
        (r#""a""#, r#"{"a": 1}"#),
        (r#"{"a": 1}"#, "[1, 2]"),
        ("1", "[3, 4]"),
    ] {
        assert_eq!(
            eval_binary(BinaryOp::Lt, json(lower), json(higher)),
            Ok(Datum::Int(1)),
            "{lower} < {higher}"
        );
        assert_eq!(
            eval_binary(BinaryOp::Gt, json(lower), json(higher)),
            Ok(Datum::Int(0)),
            "{lower} > {higher}"
        );
    }
    // Within one type the values themselves order: `"B"` before `"a"` by
    // byte order, and `[1, 2]` before `[3, 4]` element-wise.
    assert_eq!(
        eval_binary(BinaryOp::Lt, json(r#""B""#), json(r#""a""#)),
        Ok(Datum::Int(1))
    );
    assert_eq!(
        eval_binary(BinaryOp::Lt, json("[1, 2]"), json("[3, 4]")),
        Ok(Datum::Int(1))
    );
    assert_eq!(
        eval_binary(BinaryOp::Eq, json(r#"{"a": 1}"#), json(r#"{"a": 1}"#)),
        Ok(Datum::Int(1))
    );
}

/// A vector compared with text casts the text to a vector.
#[test]
fn a_vector_compared_with_invalid_vector_text_is_an_error() {
    assert!(eval_binary(
        BinaryOp::Eq,
        vector(vec![1.0, 2.0]),
        Datum::new_string_datum("0"),
    )
    .is_err());
}

/// `Raw` values compare by their bytes.
#[test]
fn raw_values_compare_by_bytes() {
    use std::cmp::Ordering;
    let raw = || Datum::Raw(vec![0x08, 0x02]);
    for (other, order) in [
        (raw(), Ordering::Equal),
        (Datum::Bytes(vec![0x08, 0x02]), Ordering::Equal),
        (Datum::Bytes(vec![0x09]), Ordering::Less),
    ] {
        assert_eq!(crate::compare_datums(&raw(), &other), Ok(order));
    }
}

/// The kinds with no numeric value are errors for the functions that read a
/// number: TiDB errors on `SQRT(VEC_FROM_TEXT('[1,2]'))`, `FIELD(1, ...)`,
/// `INTERVAL(1, ...)`, `FORMAT_BYTES(...)` and `FORMAT(..., 2)` (each one
/// captured). The enum/ordinal controls beside them keep their VALUES.
#[test]
fn function_callers_reject_the_unclaimed_kinds_too() {
    use tidb_datatype::{MysqlEnum, VectorFloat32};
    let vector = || Datum::VectorFloat32(VectorFloat32::must_create(vec![1.0, 2.0]));
    assert!(to_f64_with_mysql_string(&vector(), &NoColumns).is_err());
    assert!(to_f64_with_mysql_string(&Datum::Raw(vec![0x08]), &NoColumns).is_err());
    // `Null` and the range sentinels are errors in Go's `ToFloat64` as
    // well, and are no longer an `unreachable!` betting on the caller.
    assert!(to_f64_with_mysql_string(&Datum::Null, &NoColumns).is_err());
    assert!(to_f64_with_mysql_string(&Datum::MaxValue, &NoColumns).is_err());

    for name in ["SQRT", "EXP", "LN", "SIN", "CEIL", "FLOOR"] {
        assert!(
            super::eval_builtin_func(name, &[vector()], &NoColumns)
                .expect("dispatches")
                .is_err(),
            "{name}(vector)"
        );
    }
    assert!(super::builtin_in("field", &[Datum::Int(1), vector()], &NoColumns).is_err());
    assert!(
        crate::string_fn::format_num(&[vector(), Datum::Int(2)], &NoColumns).is_err()
    );
    assert!(crate::string_fn::format_num(
        &[Datum::Raw(vec![0x08]), Datum::Int(2)],
        &NoColumns
    )
    .is_err());
    assert!(
        super::eval_builtin_func("FORMAT_BYTES", &[vector()], &NoColumns)
            .expect("dispatches")
            .is_err()
    );
    assert!(super::eval_builtin_func(
        "INTERVAL",
        &[Datum::Int(1), vector()],
        &NoColumns
    )
    .expect("dispatches")
    .is_err());

    // CONTROLS: the kinds that DO convert keep TiDB's value. `'8'` is
    // ordinal 2 of `enum('9','8','7')`, and `gorun` reads it as the
    // ordinal, never as the name -- `SQRT(e)` is `SQRT(2)`.
    let e = || Datum::Enum(MysqlEnum::new("8", 2), Collation::Utf8Mb4Bin);
    assert_eq!(to_f64_with_mysql_string(&e(), &NoColumns), Ok(2.0));
    assert_eq!(
        super::eval_builtin_func("SQRT", &[e()], &NoColumns).expect("dispatches"),
        Ok(Datum::Real(2.0f64.sqrt()))
    );
    // `FORMAT_BYTES(e)` is `2 bytes`, not `0 bytes`.
    assert_eq!(
        super::eval_builtin_func("FORMAT_BYTES", &[e()], &NoColumns)
            .expect("dispatches")
            .map(|value| value.sql_string().unwrap()),
        Ok("2 bytes".to_owned())
    );
    // `FORMAT` reads the same ETReal: TiDB answers `2.00` for the enum's
    // ordinal, and for a temporal argument it formats that argument's
    // NUMBER, never its text. `FORMAT(CAST('2021-01-01' AS DATETIME),2)`
    // is `20,210,101,000,000.00` (a DATE column, whose number carries no
    // time part, gives `20,210,101.00`) -- captured, where rendering the
    // text `'2021-01-01'` used to answer `2.00`.
    assert_eq!(
        crate::string_fn::format_num(&[e(), Datum::Int(2)], &NoColumns)
            .map(|value| value.sql_string().unwrap()),
        Ok("2.00".to_owned())
    );
    let date = Datum::Time(
        tidb_datatype::str_to_datetime("2021-01-01", 0, &tidb_go_zoneinfo::Location::UTC)
            .expect("literal date")
            .value,
    );
    assert_eq!(
        crate::string_fn::format_num(&[date, Datum::Int(2)], &NoColumns)
            .map(|value| value.sql_string().unwrap()),
        Ok("20,210,101,000,000.00".to_owned())
    );
}

/// `enum`/`set` comparisons, both halves of Go's split.
///
/// Against a NUMBER the ordinal is compared; against a STRING (or another
/// enum/set) the element NAME is, through the collator. Go's
/// `compareMysqlEnum`/`compareMysqlSet` make that split explicitly and
/// this evaluator made neither side of it: the numeric side reached
/// `null_safe_eq`'s `unreachable!` and ABORTED THE PROCESS on
/// `e <=> 2`, and the name side fell to the string-vs-numeric rule,
/// which read `'b'` as the numeric prefix `0.0` and answered `e = 'b'`
/// FALSE.
///
/// Every expectation below is a `gorun` capture over
/// `enum('a','b','c') e` holding `'b'`, a second `enum('b','z') e2` also
/// holding `'b'`, and `set('x','y') s` holding `'x'`.
#[test]
fn enum_and_set_compare_by_name_against_text_and_by_ordinal_against_numbers() {
    use tidb_datatype::{MysqlEnum, MysqlSet};
    // 'b' is ordinal 2 in enum('a','b','c') but ordinal 1 in enum('b','z').
    let e = || Datum::Enum(MysqlEnum::new("b", 2), Collation::Utf8Mb4Bin);
    let e2 = || Datum::Enum(MysqlEnum::new("b", 1), Collation::Utf8Mb4Bin);
    let s = || Datum::Set(MysqlSet::new("x", 1), Collation::Utf8Mb4Bin);
    let text = |t: &str| Datum::Bytes(t.as_bytes().to_vec());

    // Against text: by NAME. `e = e2` is the sharpest case -- ordinal 2
    // against ordinal 1, equal only because both spell "b".
    for (op, l, r, want) in [
        (BinaryOp::Eq, e(), text("b"), 1),
        (BinaryOp::NullEq, e(), text("b"), 1),
        (BinaryOp::Lt, e(), text("c"), 1),
        (BinaryOp::Eq, e(), text("zzz"), 0),
        (BinaryOp::Eq, e(), e2(), 1),
        (BinaryOp::Eq, s(), text("x"), 1),
    ] {
        assert_eq!(
            eval_binary(op, l.clone(), r.clone()),
            Ok(Datum::Int(want)),
            "{l:?} {op:?} {r:?}"
        );
    }

    // Against a number: by ORDINAL, and `<=>` never yields NULL.
    for (op, l, r, want) in [
        (BinaryOp::Eq, e(), Datum::Int(2), 1),
        (BinaryOp::NullEq, e(), Datum::Int(2), 1),
        (BinaryOp::NullEq, e(), Datum::Int(5), 0),
        (BinaryOp::NullEq, e(), Datum::Null, 0),
        (BinaryOp::NullEq, s(), Datum::Int(1), 1),
        (BinaryOp::Eq, s(), Datum::Int(1), 1),
    ] {
        assert_eq!(
            eval_binary(op, l.clone(), r.clone()),
            Ok(Datum::Int(want)),
            "{l:?} {op:?} {r:?}"
        );
    }

    // A BIT column stays numeric even against text -- `TypeBit`'s eval
    // type is ETInt -- so it deliberately gains no name arm. `b <=> 2`
    // is 1 where it used to abort.
    let bit = || Datum::Bit(tidb_datatype::BinaryLiteral::from(vec![0x02_u8]));
    assert_eq!(
        eval_binary(BinaryOp::NullEq, bit(), Datum::Int(2)),
        Ok(Datum::Int(1))
    );
    assert_eq!(
        eval_binary(BinaryOp::NullEq, bit(), Datum::Null),
        Ok(Datum::Int(0))
    );
}

#[test]
fn mixed_string_number_comparisons_use_mysql_real_prefix() {
    for (text, expected) in [
        ("123", 123.0),
        ("  -2.5tail", -2.5),
        (".5tail", 0.5),
        ("1e2tail", 100.0),
        ("1e", 1.0),
        ("not a number", 0.0),
    ] {
        assert_eq!(
            bytes_to_f64(text.as_bytes(), &NoColumns).unwrap(),
            expected,
            "{text}"
        );
    }
    assert_eq!(bytes_to_f64(b"1e999", &NoColumns).unwrap(), f64::MAX);
    assert_eq!(
        bytes_to_f64(b"-1e999", &NoColumns).unwrap(),
        -f64::MAX
    );
    // A `binary`/`latin1` payload is not UTF-8, and TiDB still reads its
    // numeric prefix: `SELECT ABS(0x3132FF)` answers 12, captured from a
    // running session. Reading it as 0.0 was a silent wrong answer.
    assert_eq!(
        bytes_to_f64(&[b'1', b'2', 0xFF], &NoColumns).unwrap(),
        12.0
    );
    assert_eq!(bytes_to_f64(&[0xFF], &NoColumns).unwrap(), 0.0);
    for datum in [
        Datum::Bytes(vec![b'4', 0xFF]),
        Datum::new_string_datum(vec![b'4', 0xFF]),
    ] {
        assert_eq!(to_f64_with_mysql_string(&datum, &NoColumns), Ok(4.0));
    }
    assert_eq!(
        eval_binary(
            BinaryOp::Eq,
            Datum::new_string_datum("12x".to_owned()),
            Datum::Int(12),
        ),
        Ok(Datum::Int(1))
    );
    assert_eq!(
        eval_binary(
            BinaryOp::NullEq,
            Datum::Null,
            Datum::new_string_datum("1".to_owned())
        ),
        Ok(Datum::Int(0))
    );
}

/// Int-vs-Decimal comparison is EXACT — both promote to Decimal (MySQL's
/// implicit rule), never lossily through `f64`. Two integers 1 apart that
/// share a single `f64` must still compare unequal. An explicit REAL operand,
/// by contrast, forces the lossy `f64` comparison (Real dominates Decimal in
/// the promotion hierarchy). goeval-verified: `... = ...806.0` -> 0 (decimal),
/// `... = ...806e0` -> 1 (real).
#[test]
fn int_vs_decimal_comparison_is_exact_not_lossy_through_f64() {
    let big_int = Datum::Int(9223372036854775807);
    let near_decimal = Datum::Decimal(Decimal::from_literal("9223372036854775806.0"));
    assert_eq!(
        eval_binary(BinaryOp::Eq, big_int.clone(), near_decimal.clone()),
        Ok(Datum::Int(0)),
        "differ by 1 -> not equal, despite sharing one f64"
    );
    assert_eq!(
        eval_binary(BinaryOp::Gt, big_int, near_decimal),
        Ok(Datum::Int(1))
    );
    // 2^53 + 1 vs 2^53 (the f64 integer-precision boundary) is also exact.
    assert_eq!(
        eval_binary(
            BinaryOp::Eq,
            Datum::Int(9007199254740993),
            Datum::Decimal(Decimal::from_literal("9007199254740992.0")),
        ),
        Ok(Datum::Int(0))
    );
    // Contrast: an explicit REAL operand IS lossy — both round to the same
    // f64 and compare equal, matching MySQL's Real-dominates hierarchy.
    assert_eq!(
        eval_binary(
            BinaryOp::Eq,
            Datum::Int(9223372036854775807),
            Datum::Real(9223372036854775806.0),
        ),
        Ok(Datum::Int(1)),
    );
}

/// Decimal `/` result scale = left-operand scale + `div_precision_increment`
/// (default 4), with the last digit ROUNDED (not truncated), trailing zeros
/// kept, and `/0` -> NULL. Authoritative goeval values, rendered through
/// `to_string` so the scale is checked, not just the value.
#[test]
fn decimal_division_scale_and_rounding_match_go() {
    fn div(l: Datum, r: Datum) -> String {
        match eval_binary(BinaryOp::Div, l, r) {
            Ok(Datum::Decimal(d)) => d.to_string(),
            Ok(Datum::Null) => "NULL".to_owned(),
            other => panic!("unexpected division result: {other:?}"),
        }
    }
    let dec = |t: &str| Datum::Decimal(Decimal::from_literal(t));
    assert_eq!(div(Datum::Int(1), Datum::Int(3)), "0.3333");
    assert_eq!(div(Datum::Int(2), Datum::Int(3)), "0.6667"); // last digit rounds up
    assert_eq!(div(dec("1.0"), Datum::Int(3)), "0.33333"); // scale 1 + 4
    assert_eq!(div(Datum::Int(10), Datum::Int(3)), "3.3333");
    assert_eq!(div(Datum::Int(7), Datum::Int(2)), "3.5000"); // trailing zeros kept
    assert_eq!(div(Datum::Int(1), Datum::Int(30000)), "0.0000");
    assert_eq!(div(Datum::Int(22), Datum::Int(7)), "3.1429"); // rounds up
    assert_eq!(div(dec("0.1"), dec("0.3")), "0.33333");
    assert_eq!(div(Datum::Int(5), Datum::Int(3)), "1.6667");
    assert_eq!(div(Datum::Int(1), Datum::Int(0)), "NULL".to_owned());
}

/// Go's decimal division keeps the quotient but sends a nine-word
/// fractional-buffer truncation through `HandleTruncate`.
#[test]
fn decimal_division_reports_codec_truncation_warning() {
    let left = Datum::Decimal(Decimal::from_literal(
        "10000000000000000000.000000000000000000000000000000",
    ));
    let right = Datum::Decimal(Decimal::from_literal("3.000000000000000000000000000000"));
    let warnings = WarningLog::default();
    let result =
        eval_binary_in(BinaryOp::Div, left, right, &warnings)
            .expect("decimal division remains a value with a warning");
    assert!(matches!(result, Datum::Decimal(_)));
    let warnings = warnings.taken();
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0].0, 1292);
    assert!(warnings[0]
        .1
        .starts_with("Truncated incorrect DECIMAL value: '"));
}

// Go TestDecimalErrOverflow. The executor layer maps this error class to
// errno 1690 / SQLSTATE 22003.
#[test]
fn test_decimal_err_overflow() {
    let positive = Decimal::from_signed_literal(&format!("81{}", "0".repeat(79)));
    let negative = positive.negate();
    let tenth = Decimal::from_literal("0.1");

    for (op, lhs, rhs) in [
        (BinaryOp::Plus, positive.clone(), positive.clone()),
        (BinaryOp::Minus, positive.clone(), negative),
        (BinaryOp::Mul, positive.clone(), positive.clone()),
        (BinaryOp::Div, positive, tenth),
    ] {
        let (lhs, rhs) = (Datum::Decimal(lhs), Datum::Decimal(rhs));
        assert_eq!(
            eval_binary(op, lhs.clone(), rhs.clone()),
            Err(out_of_range("DECIMAL", op, &lhs, &rhs)),
        );
    }
}

#[test]
fn signed_int_division_rejects_the_only_overflow_case() {
    assert_eq!(
        eval_binary(BinaryOp::IntDiv, Datum::Int(i64::MIN), Datum::Int(-1)),
        Err(int_out_of_range(BinaryOp::IntDiv, &Datum::Int(i64::MIN), &Datum::Int(-1)))
    );
    assert_eq!(
        eval_binary(BinaryOp::Mod, Datum::Int(i64::MIN), Datum::Int(-1)),
        Ok(Datum::Int(0))
    );
}

/// The coefficient optimization must preserve bounded DecimalDiv warnings
/// and integer conversion at its scale, precision and magnitude limits.
#[test]
fn decimal_integer_division_small_coefficients_match_bounded_kernel() {
    struct Precision(u32);
    impl crate::Columns for Precision {
        fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
            None
        }
        fn div_precision_increment(&self) -> u32 {
            self.0
        }
    }
    for scale in 0..=3 {
        for increment in [0, 1, 4, 30] {
            for (numerator, denominator) in [
                (0, 1),
                (1, 3),
                (-1, 3),
                (3, -1),
                (i128::from(i64::MIN), -1),
                (i128::from(u64::MAX), 1),
                (i128::from(u64::MAX), 3),
                (i128::MAX, 1),
                (-i128::MAX, 1),
            ] {
                let a = Decimal::from_scaled_i128(numerator, scale);
                let b = Decimal::from_scaled_i128(denominator, scale);
                let (quotient, warning) = a
                    .div_mysql_with_warning(
                        &b,
                        if increment == 0 { 4 } else { increment },
                    )
                    .unwrap();
                assert!(
                    warning.is_none(),
                    "{a} DIV {b} at increment {increment}: {warning:?}"
                );
                for unsigned in [false, true] {
                    let integer = if unsigned {
                        match quotient.to_u64_trunc() {
                            (_, Some(tidb_datatype::DecimalIntegerWarning::Overflow))
                                if quotient.to_i64_trunc()
                                    != (0, Some(tidb_datatype::DecimalIntegerWarning::Truncated)) =>
                            {
                                None
                            }
                            (value, _) => Some(Datum::UInt(value)),
                        }
                    } else {
                        match quotient.to_i64_trunc() {
                            (_, Some(tidb_datatype::DecimalIntegerWarning::Overflow)) => None,
                            (value, _) => Some(Datum::Int(value)),
                        }
                    };
                    let operands = [Datum::Decimal(a.clone()), Datum::Decimal(b.clone())];
                    let args = operands
                        .iter()
                        .map(|value| {
                            let mut field_type = FieldType::new(FieldTypeCode::NewDecimal);
                            if unsigned {
                                field_type.add_flags(FieldTypeFlags::UNSIGNED);
                            }
                            Expression::Constant(Constant::new(value.clone(), field_type))
                        })
                        .collect();
                    let class = if unsigned { "BIGINT UNSIGNED" } else { "BIGINT" };
                    assert_eq!(
                        eval_builtin_func_over("intdiv", args, &Precision(increment)),
                        Some(integer.ok_or_else(|| {
                            out_of_range(class, BinaryOp::IntDiv, &operands[0], &operands[1])
                        })),
                        "{a} DIV {b}/{increment}/{unsigned}"
                    );
                }
            }
        }
    }
}

/// Direct rows from `builtin_arithmetic_test.go::{TestArithmeticIntDivide,
/// TestArithmeticMod}` plus mixed numeric-domain regression cases.
#[test]
fn integer_division_matches_go_signedness_helpers() {
    for (lhs, rhs, expected) in [
        (Datum::Int(13), Datum::Int(11), Ok(Datum::Int(1))),
        (Datum::Int(-13), Datum::Int(11), Ok(Datum::Int(-1))),
        (Datum::UInt(13), Datum::UInt(11), Ok(Datum::UInt(1))),
        (Datum::UInt(13), Datum::Int(11), Ok(Datum::UInt(1))),
        (Datum::UInt(1), Datum::Int(-2), Ok(Datum::UInt(0))),
        (Datum::Int(13), Datum::UInt(11), Ok(Datum::UInt(1))),
        (Datum::Int(-1), Datum::UInt(11), Ok(Datum::UInt(0))),
        (Datum::Int(13), Datum::Int(0), Ok(Datum::Null)),
        (Datum::Real(0.3), Datum::Real(0.1), Ok(Datum::Int(3))),
        (Datum::Real(0.29), Datum::Real(0.01), Ok(Datum::Int(29))),
        (Datum::Null, Datum::Real(1.0), Ok(Datum::Null)),
        (Datum::Real(1.0), Datum::Null, Ok(Datum::Null)),
        (
            Datum::Decimal(Decimal::from_literal("9007199254740993")),
            Datum::Real(1.0),
            Ok(Datum::Int(9007199254740993)),
        ),
        (
            Datum::UInt(u64::MAX),
            Datum::Real(1.0),
            Ok(Datum::UInt(u64::MAX)),
        ),
        (Datum::Real(-0.5), Datum::UInt(1), Ok(Datum::UInt(0))),
        (Datum::Real(1.0), Datum::UInt(u64::MAX), Ok(Datum::UInt(0))),
    ] {
        assert_eq!(eval_binary(BinaryOp::IntDiv, lhs, rhs), expected);
    }
    let mut real = tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Double);
    real.set_flen(10);
    real.set_decimal(1);
    let args = [0.39, 0.1]
        .map(|value| Expression::Constant(Constant::new(Datum::Real(value), real.clone())))
        .to_vec();
    assert_eq!(
                eval_builtin_func_over("intdiv", args, &NoColumns).expect("dispatches"),
        Ok(Datum::Int(4))
    );
    assert_eq!(
        eval_binary(BinaryOp::IntDiv, Datum::UInt(1), Datum::Int(-1)),
        Err(int_out_of_range(BinaryOp::IntDiv, &Datum::UInt(1), &Datum::Int(-1)))
    );
    assert_eq!(
        eval_binary(BinaryOp::IntDiv, Datum::Int(-13), Datum::UInt(11)),
        Err(int_out_of_range(BinaryOp::IntDiv, &Datum::Int(-13), &Datum::UInt(11)))
    );
}

#[test]
fn integer_mod_preserves_go_dividend_sign_and_result_flag() {
    for (lhs, rhs, expected) in [
        (Datum::Int(13), Datum::Int(11), Datum::Int(2)),
        (Datum::Int(-13), Datum::Int(11), Datum::Int(-2)),
        (Datum::Int(13), Datum::Int(-11), Datum::Int(2)),
        (Datum::UInt(13), Datum::UInt(11), Datum::UInt(2)),
        (Datum::UInt(13), Datum::Int(-11), Datum::UInt(2)),
        (Datum::Int(-22), Datum::UInt(10), Datum::Int(-2)),
        (Datum::Int(i64::MIN), Datum::UInt(3), Datum::Int(-2)),
        (Datum::Int(13), Datum::Int(0), Datum::Null),
    ] {
        assert_eq!(eval_binary(BinaryOp::Mod, lhs, rhs), Ok(expected));
    }
}

/// `builtinArithmeticPlusIntSig`: integer `+` reports `ErrOverflow` in every
/// signedness case rather than silently adding the raw two's-complement bits.
/// (`-`/`*` overflow is tracked separately, behind Go-vector verification.)
#[test]
fn integer_plus_reports_overflow_like_go_instead_of_wrapping() {
    for (lhs, rhs, expected) in [
        // signed + signed
        (
            Datum::Int(i64::MAX),
            Datum::Int(1),
            None,
        ),
        (
            Datum::Int(i64::MIN),
            Datum::Int(-1),
            None,
        ),
        (
            Datum::Int(i64::MAX),
            Datum::Int(-1),
            Some(Datum::Int(i64::MAX - 1)),
        ),
        // unsigned + unsigned
        (
            Datum::UInt(u64::MAX),
            Datum::UInt(1),
            None,
        ),
        (
            Datum::UInt(u64::MAX),
            Datum::UInt(0),
            Some(Datum::UInt(u64::MAX)),
        ),
        // mixed -> unsigned result: a negative addend can underflow past 0,
        // and a positive addend can overflow past u64::MAX.
        (Datum::UInt(1), Datum::Int(-2), None),
        (Datum::UInt(5), Datum::Int(-2), Some(Datum::UInt(3))),
        (
            Datum::UInt(u64::MAX),
            Datum::Int(1),
            None,
        ),
        // commutative: signed + unsigned matches unsigned + signed.
        (Datum::Int(-2), Datum::UInt(5), Some(Datum::UInt(3))),
        (Datum::Int(-2), Datum::UInt(1), None),
    ] {
        let expected = expected.ok_or_else(|| int_out_of_range(BinaryOp::Plus, &lhs, &rhs));
        assert_eq!(eval_binary(BinaryOp::Plus, lhs, rhs), expected);
    }
}

/// Signed-signed `-`/`*` overflow is `ErrOverflow` (goeval-confirmed for the
/// signed domain: `-9223372036854775808 - 1` and `9223372036854775807 * 2`
/// both ERR); a non-overflowing signed result, including a negative, passes.
/// The unsigned/mixed cases have their own dedicated vector tests.
#[test]
fn signed_minus_and_mul_report_overflow_like_go() {
    for (op, lhs, rhs, expected) in [
        (
            BinaryOp::Minus,
            Datum::Int(i64::MIN),
            Datum::Int(1),
            None,
        ),
        (
            BinaryOp::Minus,
            Datum::Int(i64::MAX),
            Datum::Int(-1),
            None,
        ),
        (
            BinaryOp::Minus,
            Datum::Int(2),
            Datum::Int(5),
            Some(Datum::Int(-3)),
        ),
        (
            BinaryOp::Mul,
            Datum::Int(i64::MAX),
            Datum::Int(2),
            None,
        ),
        (
            BinaryOp::Mul,
            Datum::Int(i64::MIN),
            Datum::Int(-1),
            None,
        ),
        (
            BinaryOp::Mul,
            Datum::Int(-2),
            Datum::Int(3),
            Some(Datum::Int(-6)),
        ),
    ] {
        let expected = expected.ok_or_else(|| int_out_of_range(op, &lhs, &rhs));
        assert_eq!(eval_binary(op, lhs, rhs), expected);
    }
}

/// Unsigned/mixed `-` overflow, the literal `minus_overflows` port. Expected
/// values are the authoritative goeval results (goeval errors exactly when
/// TiDB does, and prints an unsigned result as its signed-bit form — so e.g.
/// `INT:9223372036854775807` is the unsigned value here). A non-overflowing
/// mixed/unsigned difference is UNSIGNED (result type lhs||rhs).
#[test]
fn unsigned_and_mixed_minus_match_go_overflow_check() {
    for (lhs, rhs, expected) in [
        // unsigned - unsigned
        (Datum::UInt(5), Datum::UInt(2), Some(Datum::UInt(3))),
        (Datum::UInt(2), Datum::UInt(5), None),
        (
            Datum::UInt(9223372036854775808),
            Datum::UInt(1),
            Some(Datum::UInt(9223372036854775807)),
        ),
        // unsigned - signed
        (Datum::UInt(5), Datum::Int(2), Some(Datum::UInt(3))),
        (Datum::UInt(2), Datum::Int(5), None),
        (Datum::UInt(2), Datum::Int(-5), Some(Datum::UInt(7))),
        (
            Datum::UInt(u64::MAX),
            Datum::Int(-1),
            None,
        ),
        // signed - unsigned
        (Datum::Int(5), Datum::UInt(2), Some(Datum::UInt(3))),
        (Datum::Int(2), Datum::UInt(5), None),
        (Datum::Int(-5), Datum::UInt(2), None),
        // corner: ua < ub yet the two's-complement res >= 0 (b's bits are a
        // huge unsigned), Go's inner `if res >= 0 { return true }`.
        (
            Datum::UInt(0),
            Datum::UInt(9223372036854775809),
            None,
        ),
        // s-u boundary: `uint64(a - MinInt64) == ub` does not overflow, but the
        // resulting difference is negative -> overflow.
        (
            Datum::Int(-1),
            Datum::UInt(9223372036854775807),
            None,
        ),
        // s-u that stays in range -> unsigned 0.
        (
            Datum::Int(9223372036854775807),
            Datum::UInt(9223372036854775807),
            Some(Datum::UInt(0)),
        ),
        // uu equal -> 0 (resUnsigned, no overflow).
        (
            Datum::UInt(u64::MAX),
            Datum::UInt(u64::MAX),
            Some(Datum::UInt(0)),
        ),
    ] {
        let expected = expected.ok_or_else(|| int_out_of_range(BinaryOp::Minus, &lhs, &rhs));
        assert_eq!(eval_binary(BinaryOp::Minus, lhs, rhs), expected);
    }
}

/// Unsigned/mixed `*` matches Go `builtinArithmeticMultiplyIntUnsignedSig`
/// (either operand unsigned -> unsigned result, multiplied as u64 bit
/// patterns, overflow when the product wraps). Authoritative goeval values;
/// an unsigned result prints as its signed-bit form (`u64::MAX` -> `INT:-1`).
#[test]
fn unsigned_and_mixed_mul_match_go_overflow_check() {
    for (lhs, rhs, expected) in [
        // unsigned * unsigned
        (Datum::UInt(3), Datum::UInt(4), Some(Datum::UInt(12))),
        (
            Datum::UInt(u64::MAX),
            Datum::UInt(1),
            Some(Datum::UInt(u64::MAX)),
        ),
        (Datum::UInt(0), Datum::UInt(5), Some(Datum::UInt(0))),
        (
            Datum::UInt(4294967296),
            Datum::UInt(4294967296),
            None,
        ),
        // 2^32 * (2^32 - 1) = 2^64 - 2^32, still within u64 (goeval INT:-4294967296).
        (
            Datum::UInt(4294967296),
            Datum::UInt(4294967295),
            Some(Datum::UInt(18446744069414584320)),
        ),
        // mixed (either operand unsigned -> unsigned result): a negative
        // operand's bits become a huge unsigned factor and overflow.
        (Datum::Int(3), Datum::UInt(4), Some(Datum::UInt(12))),
        (Datum::UInt(4), Datum::Int(3), Some(Datum::UInt(12))),
        (Datum::Int(-3), Datum::UInt(4), None),
        (Datum::UInt(4), Datum::Int(-3), None),
        (
            Datum::Int(-1),
            Datum::UInt(9223372036854775808),
            None,
        ),
    ] {
        let expected = expected.ok_or_else(|| int_out_of_range(BinaryOp::Mul, &lhs, &rhs));
        assert_eq!(eval_binary(BinaryOp::Mul, lhs, rhs), expected);
    }
}

#[test]
fn decimal_mul_uses_bounded_mydecimal_semantics() {
    let huge = Datum::Decimal(Decimal::from_signed_literal(&format!(
        "1{}",
        "0".repeat(60)
    )));
    assert_eq!(
        eval_binary(BinaryOp::Mul, huge.clone(), huge.clone()),
        Err(out_of_range("DECIMAL", BinaryOp::Mul, &huge, &huge))
    );

    let left = Datum::Decimal(Decimal::from_signed_literal(
        "-0.0000000000000000000000000000000000000000000000000017382578996420603",
    ));
    let right = Datum::Decimal(Decimal::from_signed_literal(
        "-13890436710184412000000000000000000000000000000000000000000000000000000000000",
    ));
    assert_eq!(
        eval_binary(BinaryOp::Mul, left, right),
        Ok(Datum::Decimal(Decimal::from_signed_literal(
            "0.000000000000000000000000000000"
        )))
    );
}

struct NoUnsignedSubtraction;

impl crate::Columns for NoUnsignedSubtraction {
    fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
        None
    }

    fn no_unsigned_subtraction(&self) -> bool {
        true
    }
}

#[test]
fn no_unsigned_subtraction_forces_the_signed_value_domain() {
    let (zero, one) = (Datum::UInt(0), Datum::Int(1));
    assert_eq!(
        eval_binary_in(BinaryOp::Minus, zero.clone(), one.clone(), &NoUnsignedSubtraction),
        Ok(Datum::Int(-1))
    );
    assert_eq!(
        eval_binary(BinaryOp::Minus, zero.clone(), one.clone()),
        Err(int_out_of_range(BinaryOp::Minus, &zero, &one))
    );
}

/// Go `TestBuiltinUnaryMinusIntSig` (`builtin_op_vec_test.go`), row by row.
/// `builtinUnaryMinusIntSig.evalInt` writes its overflow as `"-%v"` of the
/// value, so a signed one has two signs.
#[test]
fn test_builtin_unary_minus_int_sig() {
    let overflow = |expression: &str| {
        Err(EvalError::DataOutOfRange {
            value: "BIGINT",
            expression: expression.to_owned(),
        })
    };
    for (unsigned, value, expected) in [
        (false, Datum::Int(233_333), Ok(Datum::Int(-233_333))),
        (false, Datum::Int(i64::MIN), overflow("--9223372036854775808")),
        (false, Datum::Null, Ok(Datum::Null)),
        (true, Datum::UInt(233_333), Ok(Datum::Int(-233_333))),
        (true, Datum::UInt((1_u64 << 63) + 1), overflow("-9223372036854775809")),
        (true, Datum::Null, Ok(Datum::Null)),
    ] {
        let mut field_type = FieldType::new(FieldTypeCode::LongLong);
        if unsigned {
            field_type.add_flags(FieldTypeFlags::UNSIGNED);
        }
        // Over a column, since the class negates an overflowing constant as a
        // decimal.
        let mut input = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(&[field_type.clone()], 1);
        input.append_datum(0, &value);
        let mut column = crate::expression::Column::new(1, field_type);
        column.index = 0;
        let function = crate::new_function::new_function(
            &NoColumns,
            "unaryminus",
            FieldType::new(FieldTypeCode::Unspecified),
            vec![Expression::Column(column)],
        )
        .unwrap();
        assert_eq!(function.eval(&NoColumns, input.get_row(0)), expected);
    }
}
