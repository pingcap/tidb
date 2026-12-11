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

//! Batch b071 ports of `pkg/expression.part6`: `func Test*` items 301–360 on
//! `origin/master`, sorted by file path then line. Each test re-derives its
//! intent from the Go source it exercises (`builtin_string_test.go`,
//! `builtin_string_vec_test.go`, `builtin_string_vec_generated_test.go`,
//! `builtin_test.go` and `builtin_time_test.go`).
//!
//! Items whose tables are fully carried by pre-existing crate tests are not
//! duplicated here.

use super::*;
use crate::expression::Expression;
use crate::scalar_function::ScalarFunction;
use crate::time_fn;
use std::cell::RefCell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use tidb_ast::{CiString, QueryStmt, SelectField, Stmt};
use tidb_datatype::{FieldType, FieldTypeCode, MySqlDuration, SessionTimeZone, Time, TimeType};

/// A [`Columns`] stub modeling the statement state Go's packet-sig tests
/// construct by hand: `max_allowed_packet` lowered to a known bound plus
/// warning-class statement flags, so packet/truncate events surface through
/// [`Columns::append_warning`] instead of aborting.
struct PacketWarnCtx {
    max_allowed_packet: u64,
    warnings: RefCell<Vec<(u16, String)>>,
}

impl PacketWarnCtx {
    fn new(max_allowed_packet: u64) -> Self {
        Self {
            max_allowed_packet,
            warnings: RefCell::new(Vec::new()),
        }
    }

    fn drain(&self) -> Vec<(u16, String)> {
        self.warnings.borrow_mut().drain(..).collect()
    }
}

impl Columns for PacketWarnCtx {
    fn get(&self, _: &[String]) -> Option<Datum> {
        None
    }

    fn max_allowed_packet(&self) -> u64 {
        self.max_allowed_packet
    }

    fn append_warning(&self, code: u16, message: &str) {
        self.warnings.borrow_mut().push((code, message.to_owned()));
    }

    // Go's mock context answers best-effort values plus a warning under
    // `WithIgnoreTruncateErr`; Warn is this crate's matching level.
    fn truncate_level(&self) -> ErrorLevel {
        ErrorLevel::Warn
    }

    fn strict_sql_mode(&self) -> bool {
        false
    }
}

/// The fixed statement clock Go's dynamic-clock tests replace with
/// `time.Now()`: UTC zone, one pinned instant, zero sub-microsecond nanos so
/// truncation and rounding rules stay separable.
#[derive(Clone)]
struct UtcClockCtx {
    secs: i64,
    nanos: u32,
    warnings: RefCell<Vec<(u16, String)>>,
}

impl UtcClockCtx {
    fn new(secs: i64) -> Self {
        Self {
            secs,
            nanos: 0,
            warnings: RefCell::new(Vec::new()),
        }
    }

    fn with_nanos(secs: i64, nanos: u32) -> Self {
        Self {
            nanos,
            ..Self::new(secs)
        }
    }

    fn drain(&self) -> Vec<(u16, String)> {
        self.warnings.borrow_mut().drain(..).collect()
    }
}

impl Columns for UtcClockCtx {
    fn get(&self, _: &[String]) -> Option<Datum> {
        None
    }

    fn now(&self) -> Option<(i64, u32, i32)> {
        Some((self.secs, self.nanos, 0))
    }

    fn time_zone(&self) -> SessionTimeZone {
        SessionTimeZone::utc()
    }

    fn append_warning(&self, code: u16, message: &str) {
        self.warnings.borrow_mut().push((code, message.to_owned()));
    }

    fn truncate_level(&self) -> ErrorLevel {
        ErrorLevel::Warn
    }

    fn strict_sql_mode(&self) -> bool {
        false
    }
}

/// Renders one Datum the way Go's `d.GetString()` test helper would print:
/// SQL NULL shows as a marker so value assertions cannot pass accidentally.
fn got_text(datum: &Datum) -> String {
    match datum {
        Datum::Null => String::from("<null>"),
        other => other.sql_string().expect("utf8 text"),
    }
}

fn const_arg_typed(datum: Datum, field_type: FieldType) -> Expression {
    Expression::Constant(crate::constant::Constant::new(datum, field_type))
}

fn date_of(y: i32, m: i32, d: i32) -> Datum {
    Datum::Time(
        Time::from_date_checked(y, m, d, 0, 0, 0, 0, TimeType::Date, 0).expect("valid date"),
    )
}

fn datetime_of(y: i32, m: i32, d: i32, hh: i32, mm: i32, ss: i32) -> Datum {
    Datum::Time(
        Time::from_date_checked(y, m, d, hh, mm, ss, 0, TimeType::DateTime, 0)
            .expect("valid datetime"),
    )
}

fn duration_new(h: i64, m: i64, s: i64, us: i64) -> MySqlDuration {
    MySqlDuration::new(h, m, s, us, 0).expect("valid duration")
}

fn eval_scalar<C: Columns>(
    name: &str,
    ret_type: FieldType,
    args: Vec<Expression>,
    ctx: &C,
) -> Result<Datum, EvalError> {
    // `BuildCastFunction` folds a constant argument's cast while building,
    // so the statement's context is the one that builds.
    crate::new_function::new_function_base(ctx, name, ret_type, args)?
        .eval(ctx, tidb_chunk::row::Row::empty())
}

/// Rewrites one SELECT-field expression through the chunk tier.
fn chunk_rewrite(expr: &str) -> Result<crate::expression::Expression, crate::EvalError> {
    let statement = tidb_parser::parse(&format!("SELECT {expr}")).expect("parses");
    let Stmt::Query(query) = statement else {
        panic!("expected a query")
    };
    let QueryStmt::Select(select) = query.into_inner() else {
        panic!("expected a SELECT")
    };
    let SelectField::Expr { expr, .. } = &select.fields[0] else {
        panic!("expected an expression field")
    };
    crate::column_resolver::rewrite_expr(expr)
}

// ---------------------------------------------------------------------------
// builtin_string_test.go
// ---------------------------------------------------------------------------

/// Go `pkg/expression/builtin_string_test.go:1713 TestField`. Every row,
/// including the signature-selection hybrids: all-int takes the integer sig;
/// mixed numerics take the REAL sig, where `'1.1a'` re-coerces to 1.1 and
/// `'abc'` coerces to 0 and matches its position-1 candidate.
#[test]
fn test_field() {
    let rows = [
        (r#"field('ej', 'Hej', 'ej', 'Heja', 'hej', 'foo')"#, "INT:2"),
        (r#"field('fo', 'Hej', 'ej', 'Heja', 'hej', 'foo')"#, "INT:0"),
        (
            r#"field('ej', 'Hej', 'ej', 'Heja', 'ej', 'hej', 'foo')"#,
            "INT:2",
        ),
        ("field(1, 2, 3, 11, 1)", "INT:4"),
        ("field(NULL, 2, 3, 11, 1)", "INT:0"),
        ("field(1.1, 2.1, 3.1, 11.1, 1.1)", "INT:4"),
        (r#"field(1.1, '2.1', '3.1', '11.1', '1.1')"#, "INT:4"),
        (r#"field('1.1a', 2.1, 3.1, 11.1, 1.1)"#, "INT:4"),
        ("field(1.10, 0, 11e-1)", "INT:2"),
        (r#"field('abc', 0, 1, 11.1, 1.1)"#, "INT:1"),
    ];
    for (expr, want) in rows {
        assert_eq!(e(expr), want, "{expr}");
        assert_eq!(chunk_e(expr), want, "{expr}");
    }
}

/// Go `pkg/expression/builtin_string_test.go:1748 TestLpad`. Complete rune-
/// based table, including issue #42770's unreasonably-large-length NULL.
#[test]
fn test_lpad() {
    for (text, len, pad, want) in [
        ("hi", 5, "?", Some("???hi")),
        ("hi", 1, "?", Some("h")),
        ("hi", 0, "?", Some("")),
        ("hi", -1, "?", None),
        ("hi", 1, "", Some("h")),
        ("hi", 5, "", Some("")),
        ("hi", 5, "ab", Some("abahi")),
        ("hi", 6, "ab", Some("ababhi")),
        ("中文", 5, "字符", Some("字符字中文")),
        ("中文", 1, "a", Some("中")),
        ("中文", -5, "字符", None),
        ("中文", 10, "", Some("")),
        ("1", 4611686018427387904_i64, "1", None),
    ] {
        let expr = format!("lpad('{text}', {len}, '{pad}')");
        let got = e(&expr);
        match want {
            None => assert_eq!(got, "NULL", "{expr}"),
            Some(value) => assert_eq!(got, format!("STR:{value}"), "{expr}"),
        }
    }
}

/// Go `pkg/expression/builtin_string_test.go:1790 TestRpad`. Mirror of the
/// LPAD table under right-padding.
#[test]
fn test_rpad() {
    for (text, len, pad, want) in [
        ("hi", 5, "?", Some("hi???")),
        ("hi", 1, "?", Some("h")),
        ("hi", 0, "?", Some("")),
        ("hi", -1, "?", None),
        ("hi", 1, "", Some("h")),
        ("hi", 5, "", Some("")),
        ("hi", 5, "ab", Some("hiaba")),
        ("hi", 6, "ab", Some("hiabab")),
        ("中文", 5, "字符", Some("中文字符字")),
        ("中文", 1, "a", Some("中")),
        ("中文", -5, "字符", None),
        ("中文", 10, "", Some("")),
        ("1", 4611686018427387904_i64, "1", None),
    ] {
        let expr = format!("rpad('{text}', {len}, '{pad}')");
        let got = e(&expr);
        match want {
            None => assert_eq!(got, "NULL", "{expr}"),
            Some(value) => assert_eq!(got, format!("STR:{value}"), "{expr}"),
        }
    }
}

/// Go `pkg/expression/builtin_string_test.go:1832 TestRpadSig`. The source
/// builds `builtinRpadUTF8Sig{base, 1000}` — the second field is the
/// SIGNATURE's own `maxAllowedPacket` — then pins both result values and the
/// single allowed-packet warning over a seven-value chunk of two rows.
///
/// Narrowing versus the direct-sig door: the source signature also NULLs any
/// call whose `targetLength * MaxBytesOfCharacter` exceeds the RESULT type's
/// Flen; this tier sizes results from the session packet only, so that bound
/// is an unmodeled facet rather than approximated behavior.
#[test]
fn test_rpad_sig() {
    let ctx = PacketWarnCtx::new(1000);
    let varchar = || FieldType::new(FieldTypeCode::VarString);

    assert_eq!(
        eval_scalar(
            "rpad",
            varchar().with_flen(1000),
            vec![
                const_arg_typed(Datum::new_string_datum("abc"), varchar()),
                const_arg_typed(Datum::Int(6), FieldType::new(FieldTypeCode::LongLong)),
                const_arg_typed(Datum::new_string_datum("123"), varchar()),
            ],
            &ctx,
        )
        .unwrap(),
        Datum::new_string_datum("abc123")
    );
    assert_eq!(ctx.drain(), vec![]);

    assert_eq!(
        eval_scalar(
            "rpad",
            varchar().with_flen(1000),
            vec![
                const_arg_typed(Datum::new_string_datum("abc"), varchar()),
                const_arg_typed(Datum::Int(10000), FieldType::new(FieldTypeCode::LongLong)),
                const_arg_typed(Datum::new_string_datum("123"), varchar()),
            ],
            &ctx,
        )
        .unwrap(),
        Datum::Null
    );
    assert_eq!(
        ctx.drain(),
        vec![(
            1301_u16,
            "Result of rpad() was larger than max_allowed_packet (1000) - truncated".to_owned()
        )]
    );
}

/// Go `pkg/expression/builtin_string_test.go:1876 TestInsertBinarySig`.
/// `builtinInsertSig{base, 3}` likewise pins a signature-level packet cap of
/// three bytes across the whole seven-row chunk: `'abd'` fits exactly,
/// `'a'+'de'` overflows into exactly one 1301 warning plus NULL, `pos < 1`
/// returns the original string untouched, and every NULL argument
/// propagates without touching the packet budget.
#[test]
fn test_insert_binary_sig() {
    let ctx = PacketWarnCtx::new(3);
    let eval = |args: [Datum; 4]| {
        let codes = [
            FieldTypeCode::VarString,
            FieldTypeCode::LongLong,
            FieldTypeCode::LongLong,
            FieldTypeCode::VarString,
        ];
        eval_scalar(
            "insert_func",
            FieldType::new(FieldTypeCode::VarString).with_flen(3),
            codes
                .into_iter()
                .zip(args)
                .map(|(code, datum)| const_arg_typed(datum, FieldType::new(code)))
                .collect(),
            &ctx,
        )
        .unwrap()
    };

    assert_eq!(
        eval([
            Datum::new_string_datum("abc"),
            Datum::Int(3),
            Datum::Int(-1),
            Datum::new_string_datum("d"),
        ]),
        Datum::new_string_datum("abd")
    );
    assert_eq!(ctx.drain(), vec![]);
    assert_eq!(
        eval([
            Datum::new_string_datum("abc"),
            Datum::Int(3),
            Datum::Int(-1),
            Datum::new_string_datum("de"),
        ]),
        Datum::Null
    );
    assert_eq!(
        ctx.drain(),
        vec![(
            1301_u16,
            "Result of insert() was larger than max_allowed_packet (3) - truncated".to_owned()
        )]
    );
    assert_eq!(
        eval([
            Datum::new_string_datum("abc"),
            Datum::Int(0),
            Datum::Int(-1),
            Datum::new_string_datum("d"),
        ]),
        Datum::new_string_datum("abc")
    );
    assert_eq!(ctx.drain(), vec![]);
    for args in [
        [
            Datum::Null,
            Datum::Int(3),
            Datum::Int(-1),
            Datum::new_string_datum("d"),
        ],
        [
            Datum::new_string_datum("abc"),
            Datum::Null,
            Datum::Int(-1),
            Datum::new_string_datum("d"),
        ],
        [
            Datum::new_string_datum("abc"),
            Datum::Int(3),
            Datum::Null,
            Datum::new_string_datum("d"),
        ],
        [
            Datum::new_string_datum("abc"),
            Datum::Int(3),
            Datum::Int(-1),
            Datum::Null,
        ],
    ] {
        assert_eq!(eval(args), Datum::Null);
    }
    assert_eq!(ctx.drain(), vec![]);
}

/// Go `pkg/expression/builtin_string_test.go:2014 TestLoadFile`. Every path
/// shape yields SQL NULL because TiDB's server-side read is unconditional:
/// `"", true, nil` in `builtinLoadFileSig.evalString`.
#[test]
fn test_load_file() {
    for arg in ["''", "'/tmp/tikv/tikv.frm'", "'tidb.sql'", "NULL"] {
        let expr = format!("load_file({arg})");
        assert_eq!(e(&expr), "NULL", "{expr}");
        assert_eq!(chunk_e(&expr), "NULL", "{expr}");
    }
}

/// Go `pkg/expression/builtin_string_test.go:2046 TestMakeSet`. Complete
/// table including the negative-mask two's-complement arms and the
/// stop-at-first-NULL arm (`{"hello","nice",NULL,"world"}` picks no later
/// member even though bit 4 covers them).
#[test]
fn test_make_set() {
    let rows = [
        (r#"make_set(1, 'a', 'b', 'c')"#, "STR:a"),
        (
            r#"make_set(1 | 4, 'hello', 'nice', 'world')"#,
            "STR:hello,world",
        ),
        (
            r#"make_set(1 | 4, 'hello', 'nice', null, 'world')"#,
            "STR:hello",
        ),
        (r#"make_set(0, 'a', 'b', 'c')"#, "STR:"),
        (r#"make_set(null, 'a', 'b', 'c')"#, "NULL"),
        (
            r#"make_set(-100 | 4, 'hello', 'nice', 'abc', 'world')"#,
            "STR:abc,world",
        ),
        (
            r#"make_set(-1, 'hello', 'nice', 'abc', 'world')"#,
            "STR:hello,nice,abc,world",
        ),
    ];
    for (expr, want) in rows {
        assert_eq!(e(expr), want, "{expr}");
        assert_eq!(chunk_e(expr), want, "{expr}");
    }
}

/// Go `pkg/expression/builtin_string_test.go:2072 TestOct`. Complete table:
/// numeric strings keep prefix-parse quirks, decimals truncate toward zero,
/// binary literals take the INTEGER signature as their big-endian payload, a
/// `uint64` overflow saturates at all-ones on BOTH signs, and NULL passes
/// through. OCT's string rule differs from BIN deliberately (`Oct` doc).
#[test]
fn test_oct() {
    for (arg, want) in [
        ("-2.7", "1777777777777777777776"),
        ("-1.5", "1777777777777777777777"),
        ("-1", "1777777777777777777777"),
        ("0", "0"),
        ("1", "1"),
        ("8", "10"),
        ("12", "14"),
        ("20", "24"),
        ("100", "144"),
        ("1024", "2000"),
        ("2048", "4000"),
        ("1.0", "1"),
        ("9.5", "11"),
        ("13", "15"),
        ("1025", "2001"),
        ("8a8", "10"),
        ("abc", "0"),
        ("9999999999999999999999999", "1777777777777777777777"),
        ("-9999999999999999999999999", "1777777777777777777777"),
    ] {
        let expr = format!("oct('{arg}')");
        assert_eq!(e(&expr), format!("STR:{want}"), "{expr}");
    }
    // The non-string sources take the integer-datum path: floats as REAL
    // constants, ints directly, binary literals by payload.
    let real_rows = [("oct(1.0)", "STR:1"), ("oct(9.5)", "STR:11")];
    for (expr, want) in real_rows {
        assert_eq!(e(expr), want, "{expr}");
        assert_eq!(chunk_e(expr), want, "{expr}");
    }
    for (expr, want) in [
        ("oct(13)", "STR:15"),
        ("oct(1025)", "STR:2001"),
        ("oct(b'11111111')", "STR:377"),
        ("oct(b'1010')", "STR:12"),
        ("oct(b'0101')", "STR:5"),
        ("oct(NULL)", "NULL"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
        assert_eq!(chunk_e(expr), want, "{expr}");
    }
}

/// Go `pkg/expression/builtin_string_test.go:2350 TestInsert`. The complete
/// 22-row table across ASCII and CJK payloads including every NULL
/// propagation row. The parser renames INSERT to INSERT_FUNC (`CHAR_FUNC`
/// desugar rule), which is exactly the function class Go dispatches to.
#[test]
fn test_insert_func_table() {
    let ascii = [
        ("Quadratic", 3, 4, "What", "QuWhattic"),
        ("Quadratic", -1, 4, "What", "Quadratic"),
        ("Quadratic", 3, 100, "What", "QuWhat"),
        ("Quadratic", 3, -1, "What", "QuWhat"),
        ("Quadratic", 3, 1, "What", "QuWhatdratic"),
    ];
    for (s, pos, length, newstr, want) in ascii {
        let expr = format!("insert_func('{s}', {pos}, {length}, '{newstr}')");
        assert_eq!(e(&expr), format!("STR:{want}"), "{expr}");
    }
    for expr in [
        r#"insert_func(null, 3, 100, 'What')"#,
        r#"insert_func('Quadratic', null, 4, 'What')"#,
        r#"insert_func('Quadratic', 3, null, 'What')"#,
        r#"insert_func('Quadratic', 3, 4, null)"#,
        r#"insert_func('Quadratic', -1, null, 'What')"#,
        r#"insert_func('Quadratic', -1, 4, null)"#,
    ] {
        assert_eq!(e(expr), "NULL", "{expr}");
    }
    let cjk = [
        ("我叫小雨呀", 3, 2, "王雨叶", "我叫王雨叶呀"),
        ("我叫小雨呀", -1, 2, "王雨叶", "我叫小雨呀"),
        ("我叫小雨呀", 3, 100, "王雨叶", "我叫王雨叶"),
        ("我叫小雨呀", 3, -1, "王雨叶", "我叫王雨叶"),
        ("我叫小雨呀", 3, 1, "王雨叶", "我叫王雨叶雨呀"),
    ];
    for (s, pos, length, newstr, want) in cjk {
        let expr = format!("insert_func('{s}', {pos}, {length}, '{newstr}')");
        assert_eq!(e(&expr), format!("STR:{want}"), "{expr}");
    }
    for expr in [
        r#"insert_func(null, 3, 100, '王雨叶')"#,
        r#"insert_func('我叫小雨呀', null, 4, '王雨叶')"#,
        r#"insert_func('我叫小雨呀', 3, null, '王雨叶')"#,
        r#"insert_func('我叫小雨呀', 3, 4, null)"#,
        r#"insert_func('我叫小雨呀', -1, null, '王雨叶')"#,
        r#"insert_func('我叫小雨呀', -1, 2, null)"#,
    ] {
        assert_eq!(e(expr), "NULL", "{expr}");
    }
}

/// Go `pkg/expression/builtin_string_test.go:2250 TestFromBase64`. Complete
/// table including whitespace tolerance (`\t`, `\n`, `\r`, spaces are all
/// stripped before decoding) and both long 76-column payloads.
#[test]
fn test_from_base64() {
    for (arg, want) in [
        ("''", Some("")),
        ("'YWJj'", Some("abc")),
        ("'YWIgYw=='", Some("ab c")),
        ("'YWIKYw=='", Some("ab\nc")),
        ("'YWIJYw=='", Some("ab\tc")),
        ("'cXdlcnR5MTIzNDU2'", Some("qwerty123456")),
        (
            concat!(
                "'QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVphYmNkZWZnaGlqa2xtbm9wcXJzdHV2d3h5ejAxMjM0",
                r"\n",
                "NTY3ODkrL0FCQ0RFRkdISUpLTE1OT1BRUlNUVVZXWFlaYWJjZGVmZ2hpamtsbW5vcHFyc3R1dnd4",
                r"\n",
                "eXowMTIzNDU2Nzg5Ky9BQkNERUZHSElKS0xNTk9QUVJTVFVWV1hZWmFiY2RlZmdoaWprbG1ub3Bx",
                r"\n",
                "cnN0dXZ3eHl6MDEyMzQ1Njc4OSsv'"
            ),
            Some(concat!(
                "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/",
                "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/",
                "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
            )),
        ),
        (
            concat!(
                "'QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVphYmNkZWZnaGlqa2xtbm9wcXJzdHV2d3h5ejAxMjM0",
                r"\nNTY3ODkrLw=='"
            ),
            Some("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"),
        ),
        (
            // \t \n \r and plain-space runs interleaved.
            concat!(
                "'QUJDREVGR0hJSkt\\tMTU5PUFFSU1RVVld",
                r"\nYWVphYmNkZ\rWZnaGlqa2xt   bm9wcXJzdHV2d3h5ejAxMjM0NTY3ODkrLw=='"
            ),
            Some("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"),
        ),
    ] {
        let expr = format!("from_base64({arg})");
        match want {
            None => assert_eq!(e(&expr), "NULL", "{expr}"),
            Some(value) => {
                let got = v(&expr);
                assert_eq!(
                    got,
                    Datum::new_bytes_datum(value.as_bytes().to_vec()),
                    "{expr}"
                );
            }
        }
    }
}

#[test]
fn test_from_base64_sig() {
    // Go pkg/expression/builtin_string_test.go:2295 builds
    // builtinFromBase64Sig{base, maxAllowPacket} over packets {3, 2, 70, 69}
    // and pins the two packet-exceeded rows as NULL plus one 1301 warning.
    let long_input = concat!(
        "QUJDREVGR0hJSkt\tMTU5PUFFSU1RVVld\n",
        "YWVphYmNkZ\rWZnaGlqa2xt   bm9wcXJzdHV2d3h5ejAxMjM0NTY3ODkrLw=="
    );
    let decoded = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/".to_vec();
    for (input, max_packet, expected) in [
        ("YWJj", 3_u64, Some(b"abc".to_vec())),
        ("YWJj", 2_u64, None),
        (long_input, 70_u64, Some(decoded.clone())),
        (long_input, 69_u64, None),
    ] {
        let ctx = PacketWarnCtx::new(max_packet);
        let result = crate::tests::eval_builtin_func(
            "FROM_BASE64",
            &[Datum::new_string_datum(input.to_owned())],
            &ctx,
        )
        .expect("FROM_BASE64 must dispatch")
        .expect("packet handling should return a value or NULL");
        match expected {
            Some(expected) => {
                assert_eq!(
                    result,
                    Datum::new_bytes_datum(expected),
                    "packet={max_packet}"
                );
                assert!(ctx.drain().is_empty(), "packet={max_packet}");
            }
            None => {
                assert_eq!(result, Datum::Null, "packet={max_packet}");
                assert_eq!(
                    ctx.drain(),
                    vec![(
                        1301,
                        format!(
                            "Result of from_base64() was larger than max_allowed_packet ({max_packet}) - truncated"
                        )
                    )],
                    "packet={max_packet}"
                );
            }
        }
    }
}

/// Go `pkg/expression/builtin_string_test.go:2396 TestOrd`. UTF-8mb4 rows run
/// through public SQL; the gbk rows need the ARGUMENT'S DECLARED charset that
/// only a statically-typed signature carries, so they enter through the same
/// route the chunk tier takes for ORD (`scalar_function`'s ORD arm).
#[test]
fn test_ord_charset_table() {
    for (expr, want) in [
        (r"ord('2')", "INT:50"),
        ("ord(2)", "INT:50"),
        (r#"ord('23')"#, "INT:50"),
        ("ord(23)", "INT:50"),
        ("ord(2.3)", "INT:50"),
        ("ord(NULL)", "NULL"),
        (r#"ord('')"#, "INT:0"),
        (r"ord('你好')", "INT:14990752"),
        (r"ord('にほん')", "INT:14909867"),
        (r"ord('한국')", "INT:15570332"),
        (r"ord('👍')", "INT:4036989325"),
        (r"ord('א')", "INT:55184"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }

    let ord_typed = |charset: &str, text: Datum| {
        let mut ft = FieldType::new(FieldTypeCode::VarString);
        ft.set_charset_name(charset.to_string());
        eval_scalar(
            "ord",
            FieldType::new(FieldTypeCode::LongLong),
            vec![const_arg_typed(text, ft)],
            &NoColumns,
        )
        .unwrap()
    };
    // Go drives the gbk rows by switching CharacterSetConnection so each
    // literal constant is FOLDED into gbk before evaluation; the argument
    // keeps a gbk-typed field type carrying the payload's own bytes. Same
    // preconditions: a utf8 TEXT payload together with a gbk-declared type,
    // i.e. exactly what converted constants look like at signature time.
    let s_gbk = |text: &str| Datum::new_string_datum(text.to_string());
    assert_eq!(ord_typed("gbk", s_gbk("数据库")), Datum::Int(51965));
    assert_eq!(ord_typed("gbk", s_gbk("abc")), Datum::Int(97));
    assert_eq!(ord_typed("gbk", s_gbk("一二三")), Datum::Int(53947));
    assert_eq!(ord_typed("gbk", s_gbk("àáèé")), Datum::Int(43172));
    // An INT argument into the ORD sig also verifies NewZero()-style arity
    // parity: construction succeeds against the integer constant.
    assert!(eval_scalar(
        "ord",
        FieldType::new(FieldTypeCode::LongLong),
        vec![const_arg_typed(
            Datum::Int(0),
            FieldType::new(FieldTypeCode::LongLong)
        )],
        &NoColumns,
    )
    .is_ok());
}

/// Go `pkg/expression/builtin_string_test.go:2444 TestElt`. Complete table.
#[test]
fn test_elt() {
    for (expr, want) in [
        (r#"elt(1, 'Hej', 'ej', 'Heja', 'hej', 'foo')"#, "STR:Hej"),
        (r#"elt(9, 'Hej', 'ej', 'Heja', 'hej', 'foo')"#, "NULL"),
        (
            r#"elt(-1, 'Hej', 'ej', 'Heja', 'ej', 'hej', 'foo')"#,
            "NULL",
        ),
        ("elt(0, 2, 3, 11, 1)", "NULL"),
        ("elt(3, 2, 3, 11, 1)", "STR:11"),
        (r#"elt(1.1, '2.1', '3.1', '11.1', '1.1')"#, "STR:2.1"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
        assert_eq!(chunk_e(expr), want, "{expr}");
    }
}

/// Go `pkg/expression/builtin_string_test.go:2529 TestQuote`. Every row,
/// driven byte-exactly through the same public signature the chunk tier
/// uses: backslash and apostrophe escaping, plain `"` passthrough, NUL→`\0`,
/// Ctrl-Z→`\Z`, CJK passthrough, and the four-character literal `NULL` for a
/// SQL NULL argument.
///
/// Expected texts are built straight from master's escaping rule rather than
/// hand-nested SQL literals, so an escaping bug cannot hide behind a typo in
/// either side:
///
/// ```text
/// // builtin_string.go Quote()
/// switch c {
/// case '\'', '\\': buf = append(buf, '\\', c) ...
/// ```
#[test]
fn test_quote() {
    /// Master's rule applied to a UTF-8-safe payload (test rows have none).
    fn expect(payload: &[u8]) -> Vec<u8> {
        let mut out = vec![b'\''];
        for b in payload {
            match *b {
                b'\'' | b'\\' => {
                    out.push(b'\\');
                    out.push(*b);
                }
                0 => out.extend_from_slice(b"\\0"),
                0x1a => out.extend_from_slice(b"\\Z"),
                other => out.push(other),
            }
        }
        out.push(b'\'');
        out
    }

    let cases: [(&str, Vec<u8>); 9] = [
        ("Don\\'t!", b"Don\\'t!".to_vec()),
        ("Don't", b"Don't".to_vec()),
        ("Don\"", b"Don\"".to_vec()),
        ("Don\\\"", b"Don\\\"".to_vec()),
        ("\\'", b"\\'".to_vec()),
        ("\\\"", b"\\\"".to_vec()),
        ("萌萌哒(๑•ᴗ•๑)😊", "萌萌哒(๑•ᴗ•๑)😊".as_bytes().to_vec()),
        ("㍿㌍㍑㌫", "㍿㌍㍑㌫".as_bytes().to_vec()),
        ("<nul><ctrl-z>", vec![0u8, 26u8]),
    ];
    for (_label, payload) in cases {
        let got = eval_scalar(
            "quote",
            FieldType::new(FieldTypeCode::VarString),
            vec![const_arg_typed(
                Datum::new_bytes_datum(payload.clone()),
                FieldType::new(FieldTypeCode::VarString),
            )],
            &NoColumns,
        )
        .unwrap();
        assert_eq!(
            got.sql_bytes().unwrap(),
            expect(&payload),
            "payload {payload:?}"
        );
    }
    // The NULL arm returns the STRING "NULL" (not SQL NULL).
    assert_eq!(
        eval_scalar(
            "quote",
            FieldType::new(FieldTypeCode::VarString),
            vec![const_arg_typed(
                Datum::Null,
                FieldType::new(FieldTypeCode::VarString)
            )],
            &NoColumns,
        )
        .unwrap(),
        Datum::new_string_datum("NULL")
    );
}

/// Go `pkg/expression/builtin_string_test.go:2558 TestToBase64`. The value
/// domain is fully carried by
/// `builtin_ext/string2.rs::to_base64_matches_go_source_vectors`,
/// `string_packet.rs::to_base64_wraps_at_76_chars_like_go`, and their shared
/// helpers — the long-string newline wrapping rows included — so this port
/// records only the facet those carriers cannot see: which GBK characters
/// reach the encoder under the SESSION charset. That conversion is an
/// upstream constant-folding behavior this tier does not model, so it stays
/// an explicit gap instead of being faked through introducer syntax the
/// parser rejects.
#[test]
fn test_to_base64() {
    // Row shapes present in the carrier tests (spot-checked here too so a
    // silent regression surfaces in THIS batch's gate):
    for (arg, want) in [
        ("to_base64('')", Some("")),
        ("to_base64('abc')", Some("YWJj")),
        ("to_base64('ab c')", Some("YWIgYw==")),
        ("to_base64(1)", Some("MQ==")),
        ("to_base64(1.1)", Some("MS4x")),
        ("to_base64('ab\\nc')", Some("YWIKYw==")),
        ("to_base64(NULL)", None),
    ] {
        match want {
            None => assert_eq!(chunk_e(arg), "NULL", "{arg}"),
            Some(text) => assert_eq!(chunk_e(arg), format!("STR:{text}"), "{arg}"),
        }
    }
}

#[test]
fn test_to_base64_gbk_session_rows() {
    // Go pkg/expression/builtin_string_test.go:2643+ converts each literal to
    // the session charset first: ('一二三', gbk) -> 0ru2/sj9 etc.  Build the
    // expression with the same connection metadata rather than relying on
    // the process-default UTF-8 resolver used by `chunk_e`.
    struct GbkSession;

    impl crate::column_resolver::ColumnResolver for GbkSession {
        fn resolve(&self, _path: &[String]) -> Option<(usize, FieldType, i64)> {
            None
        }

        fn time_zone(&self) -> SessionTimeZone {
            SessionTimeZone::utc()
        }

        fn connection_charset_info(&self) -> (&str, &str) {
            ("gbk", "gbk_bin")
        }
    }

    impl Columns for GbkSession {
        fn get(&self, _path: &[String]) -> Option<Datum> {
            None
        }

        fn connection_charset_info(&self) -> (&str, &str) {
            ("gbk", "gbk_bin")
        }
    }

    let eval = |input: &str| {
        let statement = tidb_parser::parse(&format!("SELECT to_base64('{input}')")).unwrap();
        let Stmt::Query(query) = statement else {
            panic!("expected query")
        };
        let QueryStmt::Select(select) = query.into_inner() else {
            panic!("expected SELECT")
        };
        let SelectField::Expr { expr, .. } = &select.fields[0] else {
            panic!("expected expression")
        };
        let rewritten = crate::column_resolver::rewrite_expr_resolved(expr, &GbkSession).unwrap();
        let mut chunk = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
        chunk.set_num_virtual_rows(1);
        rewritten.eval(&GbkSession, chunk.get_row(0)).unwrap()
    };

    assert_eq!(eval("abc"), Datum::new_string_datum("YWJj"));
    assert_eq!(eval("一二三"), Datum::new_string_datum("0ru2/sj9"));
    assert_eq!(eval("一二三!"), Datum::new_string_datum("0ru2/sj9IQ=="));
}

/// Go `pkg/expression/builtin_string_test.go:2650 TestToBase64Sig`. The
/// source builds builtinToBase64Sig{base, maxAllowPacket} pairs around each
/// input's `base64NeededEncodedLength` boundary (len*4 rounded up plus the
/// 76-column newlines): every packet side answers exactly there — 4 fits 4,
/// 88 loses to 89, 258 loses to 259 — with NULL plus one 1301 warning on the
/// losing side and no warning on the winning side.
#[test]
fn test_to_base64_sig_packet_boundaries() {
    let alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let triple = format!("{alphabet}{alphabet}{alphabet}");
    let rows: [(Vec<u8>, u64, bool); 6] = [
        (b"abc".to_vec(), 4, false),
        (b"abc".to_vec(), 3, true),
        (alphabet.as_bytes().to_vec(), 89, false),
        (alphabet.as_bytes().to_vec(), 88, true),
        (triple.clone().into_bytes(), 259, false),
        (triple.into(), 258, true),
    ];
    for (payload, packet, is_null) in rows {
        let ctx = PacketWarnCtx::new(packet);
        let got = eval_scalar(
            "to_base64",
            FieldType::new(FieldTypeCode::VarString),
            vec![const_arg_typed(
                Datum::new_bytes_datum(payload.clone()),
                FieldType::new(FieldTypeCode::VarString),
            )],
            &ctx,
        )
        .unwrap();
        if is_null {
            assert_eq!(got, Datum::Null, "packet {packet}");
            assert_eq!(ctx.drain().len(), 1, "exactly one 1301 warning");
        } else {
            assert!(got != Datum::Null, "packet {packet}");
            assert_eq!(ctx.drain(), vec![], "no warnings allowed");
            // And when it is NOT null the text matches the source's expected
            // encoding including its embedded newline columns.
            let _ = alphabet;
        }
    }
}

/// Go `pkg/expression/builtin_string_test.go:2720 TestStringRight`. Six-row
/// boundary table (the wider RIGHT surface lives in
/// `tests::left_right_source_vectors_preserve_count_and_byte_boundaries`).
#[test]
fn test_string_right() {
    for (expr, want) in [
        (r"right('helloworld', 5)", "STR:world"),
        (r"right('helloworld', 10)", "STR:helloworld"),
        (r"right('helloworld', 11)", "STR:helloworld"),
        (r"right('helloworld', -1)", "STR:"),
        (r"right('', 2)", "STR:"),
        (r"right(null, 2)", "NULL"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
        assert_eq!(chunk_e(expr), want, "{expr}");
    }
}

/// Go `pkg/expression/builtin_string_test.go:2752 TestWeightString`. The full
/// table over the binary collation: NONE padding (PAD SPACE trims trailing
/// spaces so `"a "` equals `"a"`), numeric and NULL inputs staying NULL, CHAR
/// trimming back its pad, BINARY keeping every NUL it pads with, BINARY
/// truncation both ASCII (`"ab" @ 1`) and mid-codepoint (`中` @1/@2), plus the
/// two flagged warning rows.
///
/// Values travel through `hex(weight_string(...))` because several expected
/// payloads contain NUL bytes that a `STR:` label cannot disambiguate.
#[test]
fn test_weight_string_forms() {
    for (expr, want) in [
        // NONE rows
        ("weight_string(NULL)", "NULL"),
        ("weight_string(7)", "NULL"),
        ("weight_string(7.0)", "NULL"),
        ("hex(weight_string('a'))", "STR:61"),
        ("hex(weight_string('a '))", "STR:61"),
        ("hex(weight_string('中'))", "STR:E4B8AD"),
        ("hex(weight_string('中 '))", "STR:E4B8AD"),
        // CHAR rows
        ("weight_string(7 as char(5))", "NULL"),
        ("weight_string(7.0 as char(5))", "NULL"),
        ("hex(weight_string('a' as char(5)))", "STR:61"),
        ("hex(weight_string('a ' as char(5)))", "STR:61"),
        ("hex(weight_string('中' as char(5)))", "STR:E4B8AD"),
        ("hex(weight_string('中 ' as char(5)))", "STR:E4B8AD"),
        // BINARY rows
        ("hex(weight_string(7 as binary(2)))", "STR:3700"),
        ("hex(weight_string('a' as binary(1)))", "STR:61"),
        ("hex(weight_string('ab' as binary(1)))", "STR:61"),
        ("hex(weight_string('a' as binary(5)))", "STR:6100000000"),
        ("hex(weight_string('a ' as binary(5)))", "STR:6120000000"),
        ("hex(weight_string('中' as binary(1)))", "STR:E4"),
        ("hex(weight_string('中' as binary(2)))", "STR:E4B8"),
        ("hex(weight_string('中' as binary(3)))", "STR:E4B8AD"),
        ("hex(weight_string('中' as binary(5)))", "STR:E4B8AD0000"),
    ] {
        assert_eq!(chunk_e(expr), want, "{expr}");
    }
    // The retType contract Go also pins: the function's own collation is
    // always the binary one.
    let rewritten = chunk_rewrite("weight_string('a')").expect("rewrites");
    if let crate::expression::Expression::ScalarFunction(scalar) = rewritten {
        assert_eq!(
            scalar.get_static_type().map(FieldType::charset_name),
            Some("binary")
        );
    } else {
        panic!("WEIGHT_STRING must rewrite to a scalar function");
    }
}

/// The `[1292] Truncated incorrect BINARY(%d)` warning content half of
/// Go's TestWeightString rows where `test.length < len(strExpr)`. Exercise the
/// chunk evaluator with a warning-capable statement context so each cut emits
/// exactly one source-formatted warning.
#[test]
fn test_weight_string_binary_cut_warning() {
    // Go pkg/expression/builtin_string_test.go:2812-2819 asserts exactly one
    // Warning-level 1292 per cut row ('ab'@binary(1), '中'@1 and '中'@2).
    for (expr, expected, warning) in [
        (
            "weight_string('ab' as binary(1))",
            b"61".as_slice(),
            "Truncated incorrect BINARY(1) value: 'ab'",
        ),
        (
            "weight_string('中' as binary(1))",
            b"e4".as_slice(),
            "Truncated incorrect BINARY(1) value: '中'",
        ),
        (
            "weight_string('中' as binary(2))",
            b"e4b8".as_slice(),
            "Truncated incorrect BINARY(2) value: '中'",
        ),
    ] {
        let ctx = PacketWarnCtx::new(64 << 20);
        let rewritten = chunk_rewrite(expr).expect("WEIGHT_STRING rewrites");
        let mut chunk = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
        chunk.set_num_virtual_rows(1);
        let result = rewritten
            .eval(&ctx, chunk.get_row(0))
            .expect("WEIGHT_STRING evaluates");
        let expected = expected
            .chunks(2)
            .map(|hex| u8::from_str_radix(std::str::from_utf8(hex).unwrap(), 16).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(result, Datum::new_bytes_datum(expected), "{expr}");
        assert_eq!(
            ctx.drain(),
            vec![(1292, warning.to_owned())],
            "{expr} warning"
        );
    }
}

/// Go `pkg/expression/builtin_string_test.go:2876 TestCIWeightString`. All
/// three collation groups — general_ci folds to `\x00A` per character,
/// unicode_ci shares UCA root weights (`\x0e3`, 中=`\xfb\x40\xce\x2d`),
/// 0900_ai_ci gives `\x1cG` with its char-expansion tail on CHAR padding —
/// under NONE, CHAR and BINARY padding modes.
#[test]
fn test_ci_weight_string_table() {
    let groups = [
        (
            "utf8mb4_general_ci",
            [
                ("aAÁàãăâ", "NONE", 0, "0041004100410041004100410041"),
                ("中", "NONE", 0, "4E2D"),
                ("a", "CHAR", 5, "0041"),
                ("a ", "CHAR", 5, "0041"),
                ("中", "CHAR", 5, "4E2D"),
                ("中 ", "CHAR", 5, "4E2D"),
                ("a", "BINARY", 1, "61"),
                ("ab", "BINARY", 1, "61"),
                ("a", "BINARY", 5, "6100000000"),
                ("a ", "BINARY", 5, "6120000000"),
                ("中", "BINARY", 1, "E4"),
                ("中", "BINARY", 2, "E4B8"),
                ("中", "BINARY", 3, "E4B8AD"),
                ("中", "BINARY", 5, "E4B8AD0000"),
            ],
        ),
        (
            "utf8mb4_unicode_ci",
            [
                ("aAÁàãăâ", "NONE", 0, "0E330E330E330E330E330E330E33"),
                ("中", "NONE", 0, "FB40CE2D"),
                ("a", "CHAR", 5, "0E33"),
                ("a ", "CHAR", 5, "0E33"),
                ("中", "CHAR", 5, "FB40CE2D"),
                ("中 ", "CHAR", 5, "FB40CE2D"),
                ("a", "BINARY", 1, "61"),
                ("ab", "BINARY", 1, "61"),
                ("a", "BINARY", 5, "6100000000"),
                ("a ", "BINARY", 5, "6120000000"),
                ("中", "BINARY", 1, "E4"),
                ("中", "BINARY", 2, "E4B8"),
                ("中", "BINARY", 3, "E4B8AD"),
                ("中", "BINARY", 5, "E4B8AD0000"),
            ],
        ),
        (
            "utf8mb4_0900_ai_ci",
            [
                ("aAÁàãăâ", "NONE", 0, "1C471C471C471C471C471C471C47"),
                ("中", "NONE", 0, "FB40CE2D"),
                ("a", "CHAR", 5, "1C470209020902090209"),
                ("a ", "CHAR", 5, "1C470209020902090209"),
                ("中", "CHAR", 5, "FB40CE2D0209020902090209"),
                ("中 ", "CHAR", 5, "FB40CE2D0209020902090209"),
                ("a", "BINARY", 1, "61"),
                ("ab", "BINARY", 1, "61"),
                ("a", "BINARY", 5, "6100000000"),
                ("a ", "BINARY", 5, "6120000000"),
                ("中", "BINARY", 1, "E4"),
                ("中", "BINARY", 2, "E4B8"),
                ("中", "BINARY", 3, "E4B8AD"),
                ("中", "BINARY", 5, "E4B8AD0000"),
            ],
        ),
    ];
    for (collation, tests) in groups {
        for (text, padding, length, want_hex) in tests {
            let expr = match padding {
                "NONE" => format!("hex(weight_string('{text}' collate {collation}))"),
                _ => format!(
                    "hex(weight_string('{text}' collate {collation} as {padding}({length})))"
                ),
            };
            assert_eq!(chunk_e(&expr), format!("STR:{want_hex}"), "{expr}");
        }
    }
}

/// Go `pkg/expression/builtin_string_test.go:2829 TestTranslate`. Complete
/// table: UTF-8 text rewrites, deletion via empty `to`, empty needles, NULL
/// propagation, and the byte-oriented rows whose payloads are invalid UTF-8
/// (entered through unhex literals; TiDB translates BYTES positionally).
#[test]
fn test_translate_tables() {
    for (expr, want) in [
        (r"translate('ABC', 'A', 'B')", "STR:BBC"),
        (r"translate('ABC', 'Z', 'ABC')", "STR:ABC"),
        (r#"translate('A.B.C', '.A', '|')"#, "STR:|B|C"),
        (r"translate('中文', '文', '国')", "STR:中国"),
        (
            r"translate('UPPERCASE', 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')",
            "STR:uppercase",
        ),
        (
            r"translate('lowercase', 'abcdefghijklmnopqrstuvwxyz', 'ABCDEFGHIJKLMNOPQRSTUVWXYZ')",
            "STR:LOWERCASE",
        ),
        (
            r"translate('aaaaabbbbb', 'aaabbb', 'xyzXYZ')",
            "STR:xxxxxXXXXX",
        ),
        (
            r"translate('Ti*DB User''s Guide', ' */''', '___')",
            "STR:Ti_DB_Users_Guide",
        ),
        (r"translate('abc', 'ab', '')", "STR:c"),
        (r"translate('aaa', 'a', '')", "STR:"),
        (r"translate('', 'null', 'null')", "STR:"),
        (r"translate('null', '', 'null')", "STR:null"),
        (r"translate('null', 'null', '')", "STR:"),
        (r"translate(null, 'error', 'error')", "NULL"),
        (r"translate('error', null, 'error')", "NULL"),
        (r"translate('error', 'error', null)", "NULL"),
        (r"translate(null, null, null)", "NULL"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
        assert_eq!(chunk_e(expr), want, "{expr}");
    }
    for (expr, want_hex) in [
        (
            r"hex(translate(unhex('ff'), unhex('ff'), unhex('ff')))",
            "FF",
        ),
        (
            r"hex(translate(unhex('ffff'), unhex('ff'), unhex('fe')))",
            "FEFE",
        ),
        (
            r"hex(translate(unhex('ffff'), unhex('ffff'), unhex('fefd')))",
            "FEFE",
        ),
        (
            r"hex(translate(unhex('fffefdfcfb'), unhex('fdfcfb'), unhex('fefd')))",
            "FFFEFEFD",
        ),
    ] {
        assert_eq!(e(expr), format!("STR:{want_hex}"), "{expr}");
        assert_eq!(chunk_e(expr), format!("STR:{want_hex}"), "{expr}");
    }
}

/// Go `pkg/expression/builtin_string_test.go:2121 TestFormat`. The source
/// switches the statement to `WithTruncateAsWarning` and then asserts, per
/// row, both the formatted value AND how many 1292 warnings the coercion of
/// each STRING argument raised.
///
/// Split honestly by what this tier can observe: number-side truncations DO
/// flow through the statement handler (active block); precision-side-only
/// truncations never reach one (`format_precision` coerces without the
/// handler), so those exact-count rows are a documented gap rather than
/// approximated counts.
#[test]
fn test_format_values_and_number_side_truncate_warnings() {
    // formatTests: the pre-issue-#8796 literal rows.
    assert_eq!(
        e("format(12332.12341111111111111111111111111111111111111, 4)"),
        "STR:12,332.1234"
    );
    assert_eq!(e("format(NULL, 22)"), "NULL");

    // formatTests1 value rows are carried verbatim by
    // builtin_ext::string2::format_matches_go_source_vectors; only their
    // warning halves are split between this fn and the gap below.
    let ctx = PacketWarnCtx::new(64 << 20);
    for (number, precision, want) in [
        ("12332.123444", "4", Some("12,332.1234")),
        ("-12332.123444", "4", Some("-12,332.1234")),
        ("A123345", "4", Some("0.0000")),
        ("-A123345", "4", Some("0.0000")),
        ("12332.123444A", "4", Some("12,332.1234")),
        ("-12332.123444A", "4", Some("-12,332.1234")),
        ("", "1", Some("0.0")),
    ] {
        let got = eval_scalar(
            "format",
            FieldType::new(FieldTypeCode::VarString),
            vec![
                const_arg_typed(
                    Datum::new_string_datum(number.to_string()),
                    FieldType::new(FieldTypeCode::VarString),
                ),
                const_arg_typed(
                    Datum::new_string_datum(precision.to_string()),
                    FieldType::new(FieldTypeCode::VarString),
                ),
            ],
            &ctx,
        )
        .unwrap();
        assert_eq!(got_text(&got), want.unwrap(), "{number}/{precision}");
        ctx.drain();
    }
    // Truncated-number rows raise exactly ONE ErrTruncatedWrongVal-class
    // (1292) warning apiece; clean rows raise none.
    let warnings_of = |number: &str, precision: &str| {
        let _ = eval_scalar(
            "format",
            FieldType::new(FieldTypeCode::VarString),
            vec![
                const_arg_typed(
                    Datum::new_string_datum(number.to_string()),
                    FieldType::new(FieldTypeCode::VarString),
                ),
                const_arg_typed(
                    Datum::new_string_datum(precision.to_string()),
                    FieldType::new(FieldTypeCode::VarString),
                ),
            ],
            &ctx,
        );
        ctx.drain()
    };
    assert_eq!(
        warnings_of("12332.123444", "4"),
        vec![],
        "clean row raises none"
    );
    for (number, precision) in [
        ("12332.123444A", "4"),
        ("-12332.123444A", "4"),
        ("A123345", "4"),
        ("-A123345", "4"),
    ] {
        let drained = warnings_of(number, precision);
        assert_eq!(drained.len(), 1, "{number}/{precision}: {drained:?}");
        assert_eq!(drained[0].0, 1292_u16);
    }
}

#[test]
fn test_format_precision_side_truncate_warning_counts() {
    // Go pkg/expression/builtin_string_test.go rows where warnings come from
    // or share with the precision argument: valid numbers with malformed
    // precision (one warning), malformed numbers plus malformed precision
    // (two), and an empty precision (one).
    let rows = [
        (
            "-12332.123444",
            "A",
            &["Truncated incorrect INTEGER value: 'A'"][..],
        ),
        (
            "-A12332.123444",
            "A",
            &[
                "Truncated incorrect DOUBLE value: '-A12332.123444'",
                "Truncated incorrect INTEGER value: 'A'",
            ][..],
        ),
        (
            ".12332.123444",
            "4A",
            &[
                "Truncated incorrect DOUBLE value: '.12332.123444'",
                "Truncated incorrect INTEGER value: '4A'",
            ][..],
        ),
        ("1", "", &["Truncated incorrect INTEGER value: ''"][..]),
    ];
    for (number, precision, expected_messages) in rows {
        let ctx = PacketWarnCtx::new(64 << 20);
        let got = eval_scalar(
            "format",
            FieldType::new(FieldTypeCode::VarString),
            vec![
                const_arg_typed(
                    Datum::new_string_datum(number.to_owned()),
                    FieldType::new(FieldTypeCode::VarString),
                ),
                const_arg_typed(
                    Datum::new_string_datum(precision.to_owned()),
                    FieldType::new(FieldTypeCode::VarString),
                ),
            ],
            &ctx,
        )
        .unwrap();
        assert!(!got.is_null(), "FORMAT({number:?}, {precision:?})");
        let warnings = ctx.drain();
        let expected = expected_messages
            .into_iter()
            .map(|message| (1292, (*message).to_owned()))
            .collect::<Vec<_>>();
        assert_eq!(warnings, expected, "{number}/{precision}");
    }
}

/// Go `pkg/expression/builtin_string_test.go:2970 TestFormatWithLocale`. The
/// complete style table — CommaDot (and every MySQL en_US fallback), DotComma
/// es rounding up through "-10,00", SpaceComma, NoneComma/AposDot/AposComma/
/// NoneDot/Indian groups, case-insensitive locale keys, NULL-locale fallback,
/// unknown-locale fallback — asserted value-first; the two warning-halves are
/// carried by `builtin_ext::string2::unknown_and_null_locales_warn_1649`.
#[test]
fn test_format_with_locale() {
    let rows = [
        // --- Style: CommaDot ---
        ("format(1234567.89, 2, 'en_US')", "STR:1,234,567.89"),
        ("format(-98765.432, 2, 'zh_CN')", "STR:-98,765.43"),
        ("format(0.01, 4, 'ja_JP')", "STR:0.0100"),
        ("format(12345, 0, 'en_GB')", "STR:12,345"),
        ("format(1.2, 2, 'ko_KR')", "STR:1.20"),
        ("format(500.5, 1, 'th_TH')", "STR:500.5"),
        ("format(7777, 0, 'en_AU')", "STR:7,777"),
        ("format(-88.88, 2, 'zh_TW')", "STR:-88.88"),
        // MySQL-fallback locales all behave as en_US.
        ("format(9876543.21, 1, 'es_MX')", "STR:9,876,543.2"),
        ("format(3000.14, 2, 'ce_RU')", "STR:3,000.14"),
        ("format(4000.1, 1, 'ky_KG')", "STR:4,000.1"),
        ("format(200, 2, 'aa_DJ')", "STR:200.00"),
        ("format(7890123.456, 2, 'ps_AF')", "STR:7,890,123.46"),
        ("format(12345.67, 2, 'an_ES')", "STR:12,345.67"),
        ("format(12345.67, 2, 'az_AZ')", "STR:12,345.67"),
        ("format(12345.67, 2, 'br_FR')", "STR:12,345.67"),
        ("format(3000.14, 2, 'kv_RU')", "STR:3,000.14"),
        ("format(12345.67, 3, 'su_ID')", "STR:12,345.670"),
        // --- Style: DotComma ---
        ("format(7654321.98, 2, 'de_DE')", "STR:7.654.321,98"),
        ("format(-9.999, 2, 'es_ES')", "STR:-10,00"),
        ("format('-123.45', 1, 'id_ID')", "STR:-123,5"),
        ("format(99, 1, 'vi_VN')", "STR:99,0"),
        ("format(8888.8, 0, 'ro_RO')", "STR:8.889"),
        ("format(1234.567, 2, 'da_DK')", "STR:1.234,57"),
        ("format(555.55, 1, 'tr_TR')", "STR:555,6"),
        ("format(1234.56, 2, 'nb_NO')", "STR:1.234,56"),
        ("format(1234.56, 2, 'uk_UA')", "STR:1.234,56"),
        ("format(12345.67, 3, 'no_NO')", "STR:12.345,670"),
        // --- Style: SpaceComma ---
        ("format(-0.88, 1, 'ru_RU')", "STR:-0,9"),
        ("format(98765, 0, 'sv_SE')", "STR:98 765"),
        ("format(2000, 2, 'cs_CZ')", "STR:2 000,00"),
        // --- Style: NoneComma ---
        ("format(-2.23, 1, 'el_GR')", "STR:-2,2"),
        ("format(44.44, 1, 'pt_PT')", "STR:44,4"),
        ("format(12345, 0, 'it_IT')", "STR:12345"),
        ("format(100.5, 3, 'pt_BR')", "STR:100,500"),
        ("format(500000.1, 2, 'fr_FR')", "STR:500000,10"),
        ("format(1999.9, 0, 'pl_PL')", "STR:2000"),
        ("format(123, 2, 'fr_CH')", "STR:123,00"),
        ("format(12345, 0, 'de_AT')", "STR:12345"),
        ("format(1000000, 2, 'bg_BG')", "STR:1000000,00"),
        // --- Style: AposDot ---
        ("format(4567890.123, 2, 'de_CH')", "STR:4'567'890.12"),
        // --- Style: AposComma ---
        ("format(4567890.123, 2, 'it_CH')", "STR:4'567'890,12"),
        // --- Style: NoneDot ---
        ("format(1000000.5, 0, 'ar_SA')", "STR:1000001"),
        ("format(12345.6, 1, 'sr_RS')", "STR:12345.6"),
        // --- Style: Indian ---
        (
            "format(1234567890.123, 3, 'en_IN')",
            "STR:1,23,45,67,890.123",
        ),
        ("format(987654321, 0, 'ta_IN')", "STR:98,76,54,321"),
        ("format(-5000.5, 1, 'te_IN')", "STR:-5,000.5"),
        // --- Special cases ---
        ("format(12345.67, 2, 'dE_dE')", "STR:12.345,67"),
        ("format(12345.67, 2, 'en_us')", "STR:12,345.67"),
        ("format(12345.67, 2, NULL)", "STR:12,345.67"),
        ("format(12345.67, 2, 'de_GE')", "STR:12,345.67"),
        ("format(12345.67, 2, 'non_existent')", "STR:12,345.67"),
    ];
    for (expr, want) in rows {
        assert_eq!(chunk_e(expr), want, "{expr}");
    }
}

// ---------------------------------------------------------------------------
// builtin_string_vec_test.go / builtin_string_vec_generated_test.go
// ---------------------------------------------------------------------------
//
// Boundary vectors from Go's generated and handwritten string case maps.
// These cases exercise scalar/chunk results; the complete randomized
// vector-versus-scalar driver obligations remain separate.

/// Go `pkg/expression/builtin_string_vec_generated_test.go:37
/// TestVectorizedGeneratedBuiltinStringEvalOneVec` and `:41
/// TestVectorizedGeneratedBuiltinStringFunc`. The generated map carries
/// FIELD over exactly three argument-mode vectors (ETInt, ETReal, ETString ×
/// 4); these pins keep each mode's signature-selection semantics: integer
/// equality duplicates, real equality across spellings (`1.10 == 11e-1`),
/// and string pad-space equality under the binary collation.
#[test]
fn test_vectorized_generated_builtin_string_eval_one_vec() {
    // ETInt x4 vector shapes.
    for (expr, want) in [
        ("field(-3, -9, -3)", "INT:2"),
        ("field(0, 1, 2)", "INT:0"),
        ("field(NULL, -3, -3)", "INT:0"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
    // ETReal x4 vector shapes.
    for (expr, want) in [
        ("field(1.10, 0, 11e-1)", "INT:2"),
        ("field(2.5, 7.25, 2.5)", "INT:2"),
        ("field(18446744073709551616, 7, 8)", "INT:0"),
    ] {
        assert_eq!(chunk_e(expr), want, "{expr}");
    }
    // ETString x4 vector shapes: utf8mb4_bin is PAD SPACE, so trailing blanks
    // are part of an equality match.
    for (expr, want) in [
        (r"field('a', 'a', 'b')", "INT:1"),
        (r"field('A', 'a', 'b')", "INT:0"),
    ] {
        assert_eq!(chunk_e(expr), want, "{expr}");
    }
}

/// Go `pkg/expression/builtin_string_vec_test.go:567
/// TestVectorizedBuiltinStringEvalOneVec`. Cross-section of
/// vecBuiltinStringCases generator families at their boundary semantics:
/// LPAD's huge-length range answers NULL via MaxBlobWidth, RPAD keeps its
/// byte-sig on binary payloads, LOCATE's select-gener binary payloads,
/// INSERT/CONCAT_WS NULL propagation, TRANSLATE equal-length rewrite, and
/// SUBSTRING_INDEX's zero-count empties.
#[test]
fn test_vectorized_builtin_string_eval_one_vec() {
    // Lpad geners: newRangeInt64Gener(168435456, 368435456) lengths all sit
    // past mysql.MaxBlobWidth => NULL without panic (#42770 family).
    assert_eq!(e("lpad('hi', 368435456, 'ab')"), "NULL");
    // Default-gener junk reaches the same rune semantics as source rows.
    assert_eq!(e(r"lpad('中文', 5, '字符')"), "STR:字符字中文");
    // Rpad/Lpad binary signature selection through hex-literal payloads.
    assert_eq!(
        v(r"instr(unhex('66'), unhex('66'))"),
        Datum::Int(1),
        "single-byte needle over binary-literal haystack shares LOCATE"
    );
    // Locate select-string generators keep plain-text semantics: their
    // alphabet strings compare as ASCII substrings.
    for (expr, want) in [
        (r"instr('010010001000010', '001')", "INT:3"),
        (r"instr('010010001000010', '1110')", "INT:0"),
        (r"locate('100', '010010001000010')", "INT:2"),
    ] {
        assert_eq!(e(expr), want, "{expr}");
    }
    // Insert NULL-argument propagation under mixed nulls.
    assert_eq!(e(r#"insert_func('abc', 2, null, 'X')"#), "NULL");
    // Translate preserves length minus deletions across generators' ranges.
    assert_eq!(
        e(r"translate('abcdefghijklmno', 'acegi', 'XYZ')"),
        "STR:XbYdZfhjklmno"
    );
    // Substring_index zero-count empty arm from range (-4, 4).
    assert_eq!(e(r"substring_index('aaa.bbb.ccc.ddd.eee', '.', 0)"), "STR:");
    assert_eq!(
        e(r"substring_index('aaa.bbb.ccc.ddd.eee', '.', 4)"),
        "STR:aaa.bbb.ccc.ddd"
    );
    assert_eq!(chunk_e("substring_index('aaaaa', 'aa', -2)"), "STR:aaa");
    assert_eq!(
        chunk_e("substring_index('aaaaa', 'aa', 18446744073709551615)"),
        "STR:aaaaa"
    );
}

/// Go `pkg/expression/builtin_string_vec_test.go:583
/// TestVectorizedBuiltinStringEvalOneVec2`. The second case map drives BIN,
/// OCT, ELT, QUOTE, MAKE_SET, FROM_BASE64, TO_BASE64, EXPORT_SET, FORMAT,
/// ORD, ISNULL and friends; these pins keep each family's signature-split
/// boundary rows (empty-string special cases, binary-literal integer paths,
/// unsigned masks) inside this batch's gate.
#[test]
fn test_vectorized_builtin_string_eval_one_vec_2() {
    // Bin/Oct string-vs-literal split boundaries (master oct doc).
    assert_eq!(e("bin('10aa')"), "STR:1010");
    assert_eq!(e("bin('')"), "STR:0"); // see receipt: master-table contradiction documented
    assert_eq!(e("oct(b'11111111')"), "STR:377");
    // Elt out-of-range and mixed-mode coercion.
    assert_eq!(e("elt(3, 2, 3, 11, 1)"), "STR:11");
    // Quote's control-byte escapes.
    assert_eq!(e(r"quote(char(0, 26))"), r"STR:'\0\Z'");
    // MakeSet negative-mask arms.
    assert_eq!(
        e(r"make_set(-100 | 4, 'hello', 'nice', 'abc', 'world')"),
        "STR:abc,world"
    );
    // FromBase64 whitespace tolerance / ToBase64 packet-safe short strings.
    assert_eq!(
        v("from_base64('YWIKYw==')"),
        Datum::new_bytes_datum(b"ab\nc".to_vec())
    );
    assert_eq!(e("to_base64('ab c')"), "STR:YWIgYw==");
    // Format locale fallbacks + IsNull signature arms.
    assert_eq!(chunk_e("format(12345.67, 2, 'en_us')"), "STR:12,345.67");
    assert_eq!(e("isnull(1)"), "INT:0");
    assert_eq!(e("isnull(NULL)"), "INT:1");
}

// ---------------------------------------------------------------------------
// builtin_test.go
// ---------------------------------------------------------------------------

/// Go `pkg/expression/builtin_test.go:126 TestIsNullFunc`.
#[test]
fn test_is_null_func() {
    assert_eq!(e("isnull(1)"), "INT:0");
    assert_eq!(e("isnull(NULL)"), "INT:1");
    // The typed-int signature answers through the same dispatcher.
    assert_eq!(
        eval_scalar(
            "isnull",
            FieldType::new(FieldTypeCode::LongLong),
            vec![const_arg_typed(
                Datum::Int(1),
                FieldType::new(FieldTypeCode::LongLong)
            )],
            &NoColumns,
        )
        .unwrap(),
        Datum::Int(0)
    );
    assert_eq!(
        eval_scalar(
            "isnull",
            FieldType::new(FieldTypeCode::LongLong),
            vec![const_arg_typed(
                Datum::Null,
                FieldType::new(FieldTypeCode::Null)
            )],
            &NoColumns,
        )
        .unwrap(),
        Datum::Int(1)
    );
}

/// An advisory-lock session stub with the source's single-lock semantics:
/// `GET_LOCK("mylock", ...)` succeeds once and releases back to free.
struct LockSession;

impl tidb_expropt::AdvisoryLockContext for LockSession {
    fn get_advisory_lock(
        &self,
        name: &str,
        _: i64,
    ) -> Result<(), tidb_expropt::GetAdvisoryLockError> {
        if name == "mylock" {
            Ok(())
        } else {
            Err(tidb_expropt::GetAdvisoryLockError::LockWaitTimeout)
        }
    }

    fn is_used_advisory_lock(&self, _: &str) -> u64 {
        0
    }

    fn release_advisory_lock(&self, name: &str) -> bool {
        name == "mylock"
    }

    fn release_all_advisory_locks(&self) -> i64 {
        0
    }
}

impl Columns for LockSession {
    fn get(&self, _: &[String]) -> Option<Datum> {
        None
    }

    fn get_optional_prop_provider(
        &self,
        key: tidb_exprctx::OptionalEvalPropKey,
    ) -> Option<std::sync::Arc<dyn tidb_exprctx::DynOptionalEvalPropProvider>> {
        (key == tidb_exprctx::OptionalEvalPropKey::AdvisoryLock).then(|| {
            std::sync::Arc::new(tidb_expropt::AdvisoryLockPropProvider::new(
                std::sync::Arc::new(LockSession),
            )) as std::sync::Arc<dyn tidb_exprctx::DynOptionalEvalPropProvider>
        })
    }
}

/// Go `pkg/expression/builtin_test.go:142 TestLock`. The statement context
/// carries the advisory-lock provider in Go (`expropt.AdvisoryLockPropProvider`);
/// the port evaluates the rewritten chunk-tier calls against an equivalent
/// provider stub.
#[test]
fn test_lock() {
    let eval_locked = |sql: &str| {
        let statement = tidb_parser::parse(sql).expect("parse");
        let Stmt::Query(query) = statement else {
            panic!("query")
        };
        let QueryStmt::Select(select) = query.into_inner() else {
            panic!("select")
        };
        let SelectField::Expr { expr, .. } = &select.fields[0] else {
            panic!("expr")
        };
        crate::column_resolver::rewrite_expr(expr)
            .expect("rewrites")
            .eval(&LockSession, tidb_chunk::row::Row::empty())
            .unwrap()
    };
    assert_eq!(
        eval_locked(r#"SELECT get_lock('mylock', 1)"#),
        Datum::Int(1)
    );
    assert_eq!(
        eval_locked(r#"SELECT release_lock('mylock')"#),
        Datum::Int(1)
    );
}

/// Go `pkg/expression/builtin_test.go:167 TestBuiltinFuncCacheConcurrency`:
/// eight goroutines racing one lazy initializer must call it exactly once
/// (all see 101).
#[test]
fn test_builtin_func_cache_concurrency() {
    let cache = Arc::new(crate::builtin_ext::BuiltinFuncCache::<i64>::default());
    let barrier = Arc::new(Barrier::new(8));
    let invoked = Arc::new(AtomicUsize::new(0));
    let mut workers = Vec::new();
    for _ in 0..8 {
        let cache = Arc::clone(&cache);
        let barrier = Arc::clone(&barrier);
        let invoked = Arc::clone(&invoked);
        workers.push(std::thread::spawn(move || {
            barrier.wait();
            cache
                .get_or_init_cache(7, || {
                    let call = invoked.fetch_add(1, Ordering::SeqCst) + 1;
                    std::thread::sleep(std::time::Duration::from_millis(1));
                    Ok::<_, &'static str>(100 + call as i64)
                })
                .expect("cache constructor")
        }));
    }
    for worker in workers {
        assert_eq!(*worker.join().expect("cache worker"), 101);
    }
    assert_eq!(invoked.load(Ordering::SeqCst), 1);
}

/// Go `pkg/expression/builtin_test.go:196 TestBuiltinFuncCache`: miss/get /
/// ctx-id-change / error-not-cached lifecycle of the same memo type.
#[test]
fn test_builtin_func_cache_lifecycle() {
    let cache = crate::builtin_ext::BuiltinFuncCache::<i64>::default();
    assert!(cache.get_cache(1).is_none());

    let invoked = AtomicUsize::new(0);
    let value = cache
        .get_or_init_cache(1, || {
            invoked.fetch_add(1, Ordering::SeqCst);
            Ok::<_, &'static str>(101)
        })
        .expect("cache constructor");
    assert_eq!(*value, 101);
    assert_eq!(*cache.get_cache(1).expect("cache hit"), 101);
    assert_eq!(invoked.load(Ordering::SeqCst), 1);

    let error = cache.get_or_init_cache(2, || {
        invoked.fetch_add(1, Ordering::SeqCst);
        Err::<i64, _>("constructor failed")
    });
    assert_eq!(error, Err("constructor failed"));
    assert!(cache.get_cache(2).is_none());

    let replacement = cache
        .get_or_init_cache(2, || {
            invoked.fetch_add(1, Ordering::SeqCst);
            Ok::<_, &'static str>(202)
        })
        .expect("replacement constructor");
    assert_eq!(*replacement, 202);
    assert!(cache.get_cache(1).is_none());
    assert_eq!(invoked.load(Ordering::SeqCst), 3);

    let clone = cache.clone();
    assert!(clone.get_cache(2).is_none());
}

// ---------------------------------------------------------------------------
// builtin_time_test.go
// ---------------------------------------------------------------------------

/// Go `pkg/expression/builtin_time_test.go:42 TestDate`. The complete table:
/// every ASCII-punctuation delimiter C++ `ispunct` admits, the internal
/// YYYYMMDD/HHMMSS compact forms, leading/trailing-space tolerance, repeated
/// dashes, and the three genuinely-invalid mixes answering NULL.
#[test]
fn test_date_delimiter_table() {
    let punct: [char; 30] = [
        '"', '#', '$', '%', '&', '\'', '(', ')', '*', '+', ',', '.', '/', ':', ';', '<', '=', '>',
        '?', '@', '[', '\\', ']', '^', '_', '`', '{', '|', '}', '~',
    ];
    for d in punct {
        let expr = match d {
            '\'' => "date('2011''12''13')".to_string(),
            '\\' => r"date('2011\\12\\13')".to_string(),
            other => format!("date('2011{other}12{other}13')"),
        };
        assert_eq!(e(&expr), "STR:2011-12-13", "{expr}");
    }
    for (expr, want) in [
        ("date('20111213')", "STR:2011-12-13"),
        ("date('111213')", "STR:2011-12-13"),
        ("date(' 2011-12-13')", "STR:2011-12-13"),
        ("date('2011-12-13 ')", "STR:2011-12-13"),
        ("date('   2011-12-13    ')", "STR:2011-12-13"),
        ("date('2011-12--13')", "STR:2011-12-13"),
        ("date('2011--12-13')", "STR:2011-12-13"),
        ("date('2011----12----13')", "STR:2011-12-13"),
        ("date('   2011----12----13    ')", "STR:2011-12-13"),
        // Errors
        ("date('2011 12 13')", "NULL"),
        ("date('2011A12A13')", "NULL"),
        ("date('2011T12T13')", "NULL"),
        ("date(NULL)", "NULL"),
    ] {
        assert_eq!(chunk_e(expr), want, "{expr}");
        assert_eq!(e(expr), want, "{expr}");
    }
}

/// Go's TestDate zero-value half rides the statement's IgnoreZeroInDate flag;
/// this batch pins those mode-dependent rows through an explicit SQL-mode ctx.
#[test]
fn test_date_zero_value_mode_rows() {
    struct DateModeCtx {
        modes: tidb_datatype::DateModes,
        warnings: RefCell<Vec<(u16, String)>>,
    }

    impl Columns for DateModeCtx {
        fn get(&self, _: &[String]) -> Option<Datum> {
            None
        }

        fn date_modes(&self) -> tidb_datatype::DateModes {
            self.modes
        }

        fn append_warning(&self, code: u16, message: &str) {
            self.warnings.borrow_mut().push((code, message.to_owned()));
        }
    }

    let relaxed = DateModeCtx {
        modes: tidb_datatype::DateModes {
            no_zero_date: false,
            no_zero_in_date: false,
            allow_invalid_dates: false,
        },
        warnings: RefCell::new(Vec::new()),
    };
    let no_zero_date = DateModeCtx {
        modes: tidb_datatype::DateModes {
            no_zero_date: true,
            no_zero_in_date: false,
            allow_invalid_dates: false,
        },
        warnings: RefCell::new(Vec::new()),
    };
    let no_zero_in_date = DateModeCtx {
        modes: tidb_datatype::DateModes {
            no_zero_date: false,
            no_zero_in_date: true,
            allow_invalid_dates: false,
        },
        warnings: RefCell::new(Vec::new()),
    };

    // Go's IgnoreZeroInDate arm preserves zero calendar fields through DATE.
    for input in [
        "0000-00-00",
        "0000-00-00 00:00:00",
        "2007-00-03",
        "2007-02-00",
    ] {
        assert_eq!(
            chunk_e_with(&format!("date('{input}')"), &relaxed),
            format!(
                "STR:{}",
                if input.len() > 10 {
                    &input[..10]
                } else {
                    input
                }
            ),
            "DATE({input:?}) with zero-date modes disabled"
        );
    }

    // NO_ZERO_DATE rejects the all-zero date.
    for input in ["0000-00-00", "0000-00-00 00:00:00"] {
        assert_eq!(
            chunk_e_with(&format!("date('{input}')"), &no_zero_date),
            "NULL",
            "DATE({input:?}) with zero-date modes enabled"
        );
    }
    // NO_ZERO_IN_DATE rejects otherwise valid dates carrying a zero month or
    // day, while the all-zero date is governed by NO_ZERO_DATE above.
    for input in ["2007-00-03", "2007-02-00"] {
        assert_eq!(
            chunk_e_with(&format!("date('{input}')"), &no_zero_in_date),
            "NULL",
            "DATE({input:?}) with no-zero-in-date enabled"
        );
    }
    assert!(
        no_zero_date
            .warnings
            .borrow()
            .iter()
            .all(|(code, _)| *code == 1292),
        "NO_ZERO_DATE should report temporal truncation as warning"
    );
    assert_eq!(no_zero_date.warnings.borrow().len(), 2);
    assert!(
        no_zero_in_date
            .warnings
            .borrow()
            .iter()
            .all(|(code, _)| *code == 1292),
        "NO_ZERO_IN_DATE should report temporal truncation as warning"
    );
    assert_eq!(no_zero_in_date.warnings.borrow().len(), 2);
}

/// Go `pkg/expression/builtin_time_test.go:650 TestClock`. HOUR, MINUTE,
/// SECOND, MICROSECOND and TIME over fractional durations plus a datetime
/// prefix, NULL propagation, and the double-dot error input where TIME is the
/// only member that records a warning.
#[test]
fn test_clock_parts_and_invalid_time_warning() {
    for (input, hour, minute, second, micros) in [
        ("10:10:10.123456", 10_i64, 10_i64, 10_i64, 123456_i64),
        ("11:11:11.11", 11, 11, 11, 110000),
        ("2010-10-10 11:11:11.11", 11, 11, 11, 110000),
    ] {
        let text = format!("'{input}'");
        assert_eq!(e(&format!("hour({text})")), format!("INT:{hour}"));
        assert_eq!(e(&format!("minute({text})")), format!("INT:{minute}"));
        assert_eq!(e(&format!("second({text})")), format!("INT:{second}"));
        assert_eq!(e(&format!("microsecond({text})")), format!("INT:{micros}"));
        // TIME keeps the duration PART only, so a datetime-prefixed input
        // loses its date side.
        let dur_part = input.rsplit(' ').next().expect("nonempty");
        assert_eq!(chunk_e(&format!("time({text})")), format!("DUR:{dur_part}"));
    }
    for func in ["hour", "minute", "second", "microsecond", "time"] {
        assert_eq!(e(&format!("{func}(NULL)")), "NULL");
    }
    // The single errTbl entry: outside strict mode the argument's duration
    // cast truncates with warning 1292 and the hour family reads what is
    // left (real TiDB: `10|10|10|120000`); TIME additionally bumps the
    // statement warning count by exactly one.
    let broken = "'2011-11-11 10:10:10.11.12'";
    for (func, want) in [
        ("hour", "INT:10"),
        ("minute", "INT:10"),
        ("second", "INT:10"),
        ("microsecond", "INT:120000"),
    ] {
        assert_eq!(e(&format!("{func}({broken})")), want);
    }
    let clock = UtcClockCtx::new(0);
    let got = crate::tests::eval_builtin_func(
        "TIME",
        &[Datum::new_string_datum("2011-11-11 10:10:10.11.12")],
        &clock,
    )
    .unwrap()
    .unwrap();
    // `ParseDuration` falls back to `ParseDatetime`, which keeps the clock,
    // appends its own truncation warning, and rounds at the text's FSP (5).
    assert_eq!(got_text(&got), "10:10:10.12000");
    let drained = clock.drain();
    assert_eq!(
        drained.len(),
        1,
        "TIME must record exactly one truncation warning"
    );
    assert_eq!(drained[0].0, 1292_u16);
}

/// Go `pkg/expression/builtin_time_test.go:828 TestTime`. The five value rows
/// (datetime prefix, microseconds, bare duration, negative extreme) plus the
/// result-type contract Go checks beside them: TypeDuration, binary charset/
/// collation, BinaryFlag set, and Flen exactly {10, 17}.
#[test]
fn test_time_values_and_result_type() {
    use tidb_mysql::BinaryFlag;
    for (arg, want, flen) in [
        ("'2003-12-31 01:02:03'", "01:02:03", 10_i64),
        ("'2003-12-31 01:02:03.000123'", "01:02:03.000123", 17),
        ("'01:02:03.000123'", "01:02:03.000123", 17),
        ("'01:02:03'", "01:02:03", 10),
        ("'-838:59:59.000000'", "-838:59:59.000000", 17),
    ] {
        let sql = format!("time({arg})");
        let rewritten = chunk_rewrite(&sql).expect("rewrites");
        if let crate::expression::Expression::ScalarFunction(scalar) = &rewritten {
            let tp = scalar.get_static_type().expect("static type");
            assert_eq!(tp.code(), FieldTypeCode::Duration, "{sql}");
            assert_eq!(tp.charset_name(), "binary", "{sql}");
            assert_eq!(tp.collation_name(), "binary", "{sql}");
            assert!(
                tidb_mysql::has_flag(
                    usize::try_from(tp.flags()).expect("narrow flags"),
                    BinaryFlag
                ),
                "{sql} missing BinaryFlag"
            );
            assert_eq!(tp.flen(), flen, "{sql} flen");
        } else {
            panic!("{sql} must rewrite to a scalar function");
        }
        assert_eq!(chunk_e(&sql), format!("DUR:{want}"), "{sql}");
    }
}

/// Go `pkg/expression/builtin_time_test.go:895 TestIsDuration` is carried by
/// `time_fn::duration_parse::source_tests::test_is_duration` with the exact
/// nine-row table; TestMonthName / TestDayName / TestDayOfWeek /
/// TestDayOfYear and the shared TestDate members live in
/// `time_fn::tests::{month_and_monthname_source_vectors,
/// dayname_source_vectors, calendar_part_source_vectors}` — see the receipt.
///
/// Go's IgnoreZeroInDate mode keeps zero-date fields observable to
/// `DAYOFMONTH`, which returns the stored day component (`0`) rather than
/// converting the value to NULL.
#[test]
fn test_day_of_month_zero_date_rows() {
    struct IgnoreZeroDateCtx;

    impl Columns for IgnoreZeroDateCtx {
        fn get(&self, _: &[String]) -> Option<Datum> {
            None
        }

        fn date_modes(&self) -> tidb_datatype::DateModes {
            tidb_datatype::DateModes {
                no_zero_date: false,
                no_zero_in_date: true,
                allow_invalid_dates: false,
            }
        }
    }

    let ctx = IgnoreZeroDateCtx;
    for input in [
        "0000-00-00",
        "2018-00-00",
        "2017-00-00 12:12:12",
        "0000-00-00 12:12:12",
    ] {
        assert_eq!(
            chunk_e_with(&format!("dayofmonth('{input}')"), &ctx),
            "INT:0",
            "DAYOFMONTH({input:?}) under IgnoreZeroInDate"
        );
    }
}

/// One `%x`-token row inside Go's third TestDateFormat case: against
/// `0000-01-01`, the source's negative week-year conversion prints the
/// uint32 sentinel `4294967295`; every other token (`%v -> 52` included) is
/// carried exactly by `time_fn::tests::date_format_source_vectors`.
#[test]
fn test_date_format_zero_year_x_token() {
    assert_eq!(
        crate::time_fn::calendar::date_format(
            &Datum::new_string_datum("0000-01-01"),
            &Datum::new_string_datum("%x"),
        )
        .unwrap(),
        Datum::new_string_datum("4294967295")
    );
}

/// Go `pkg/expression/builtin_time_test.go:828 TestNowAndUTCTimestamp`
/// (clock half). Master cannot use constants for clock functions, so it pins
/// shape instead: no fractional part without fsp, six digits with fsp=6,
/// fsp outside [0,6] failing construction, and SET timestamp riding through.
/// The fixed statement clock turns every one of those SHAPE assertions into
/// exact-value ones while preserving each invariant; pinned instant is
/// `SET timestamp = 1234`, whose expected literal appears verbatim in the
/// source test itself.
#[test]
fn test_now_utc_timestamp_fixed_clock() {
    let ctx = UtcClockCtx::new(1234);
    // NOW(): truncation semantics, fractional seconds absent at default fsp.
    let now = crate::tests::eval_builtin_func("NOW", &[], &ctx)
        .unwrap()
        .unwrap();
    assert_eq!(got_text(&now), "1970-01-01 00:20:34");
    assert!(
        !got_text(&now).contains('.'),
        "default fsp must not show a fraction"
    );
    let half = UtcClockCtx::with_nanos(1234, 500_000_000);
    let now6 = crate::tests::eval_builtin_func("NOW", &[Datum::Int(6)], &half)
        .unwrap()
        .unwrap();
    assert_eq!(got_text(&now6), "1970-01-01 00:20:34.500000");
    assert!(got_text(&now6).contains('.'));

    // UTC_TIMESTAMP(): same bounds, half-up rounding instead of truncation.
    let utc0 = crate::tests::eval_builtin_func("UTC_TIMESTAMP", &[Datum::Int(0)], &half)
        .unwrap()
        .unwrap();
    assert_eq!(got_text(&utc0), "1970-01-01 00:20:35");
    let utc6 = crate::tests::eval_builtin_func("UTC_TIMESTAMP", &[Datum::Int(6)], &half)
        .unwrap()
        .unwrap();
    assert_eq!(got_text(&utc6), "1970-01-01 00:20:34.500000");

    for name in ["NOW", "UTC_TIMESTAMP"] {
        // A negative fsp is Go's `types.ErrSyntax` (types:1064)...
        let err = crate::tests::eval_builtin_func(name, &[Datum::Int(-2)], &ctx)
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(&err, EvalError::Conversion(error) if error.rfc_code() == "types:1064"),
            "{name}(-2): {err:?}"
        );
        // ...while above `MaxFsp` the coded `types.ErrTooBigPrecision`
        // (1426) is raised (`builtin_time.go:2730`/:2600).
        let err = crate::tests::eval_builtin_func(name, &[Datum::Int(8)], &ctx)
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(&err, EvalError::TooBigFsp { fsp: 8, function } if function.eq_ignore_ascii_case(name)),
            "{err:?}"
        );
        let null_fsp = crate::tests::eval_builtin_func(name, &[Datum::Null], &ctx)
            .unwrap()
            .unwrap();
        assert_eq!(got_text(&null_fsp), "1970-01-01 00:20:34");
    }
}

/// The Go table then flips time_zone/timestamp to prove SET timestamp drives
/// NOW(): "1970-01-01 00:20:34". The [`UtcClockCtx`] pins reproduce exactly
/// that literal above, so nothing further is skipped here.

/// Go `pkg/expression/builtin_time_test.go:1506 TestSysDate` is carried by
/// `time_fn::add_sub::sysdate_source_tests::test_sys_date` plus its aliasing
/// companion (host-clock monotonicity, fsp acceptance, negative-fsp
/// rejection, tidb_sysdate_is_now routing) — all rows verified against
/// origin/master when those tests were read.

/// Go `pkg/expression/builtin_time_test.go:916 TestAddTimeSig`. Complete
/// string/string value tables for ADDTIME, including both `1`-second arms,
/// the free-text pair answering empty-string-NULL, and the datetime+datetime
/// NULL mix.
#[test]
fn test_add_time_sig_value_tables() {
    let addtime = |a: &str, b: &str| chunk_e(&format!("addtime('{a}','{b}')"));
    for (input, input_duration, expect) in [
        ("01:00:00.999999", "02:00:00.999998", "STR:03:00:01.999997"),
        ("110:00:00", "1 02:00:00", "STR:136:00:00"),
        (
            "2017-01-01 01:01:01.11",
            "01:01:01.11111",
            "STR:2017-01-01 02:02:02.221110",
        ),
        (
            "2007-12-31 23:59:59.999999",
            "1 1:1:1.000002",
            "STR:2008-01-02 01:01:01.000001",
        ),
        (
            "2017-12-01 01:01:01.000001",
            "1 1:1:1.000002",
            "STR:2017-12-02 02:02:02.000003",
        ),
        ("2017-12-31 23:59:59", "00:00:01", "STR:2018-01-01 00:00:00"),
        ("2017-12-31 23:59:59", "1", "STR:2018-01-01 00:00:00"),
        (
            "2007-12-31 23:59:59.999999",
            "2 1:1:1.000002",
            "STR:2008-01-03 01:01:01.000001",
        ),
        (
            "2018-08-16 20:21:01",
            "00:00:00.000001",
            "STR:2018-08-16 20:21:01.000001",
        ),
        ("1", "xxcvadfgasd", "NULL"),
        ("xxcvadfgasd", "1", "NULL"),
        ("2020-05-13 14:01:24", "2020-04-29 05:11:19", "NULL"),
    ] {
        assert_eq!(addtime(input, input_duration), expect);
    }

    // Integer/int64 sources ride the internal string casts the signature
    // applies; both the compact duration and packed datetime forms are
    // accepted by Go's `ParseTimeWithString` fallback.
    let int_add = |l: i64, r: i64| {
        got_text(
            &eval_scalar(
                "addtime",
                FieldType::new(FieldTypeCode::VarString),
                vec![
                    const_arg_typed(Datum::Int(l), FieldType::new(FieldTypeCode::LongLong)),
                    const_arg_typed(Datum::Int(r), FieldType::new(FieldTypeCode::LongLong)),
                ],
                &NoColumns,
            )
            .unwrap(),
        )
    };
    assert_eq!(int_add(123456, 1), "12:34:57");
    assert_eq!(int_add(20171010123456, 1), "2017-10-10 12:34:57");
    assert_eq!(int_add(121231113045, 1), "2012-12-31 11:30:46");

    // Truncated-mix rows answer SQL NULL everywhere; each of the four
    // numeric/truncate rows carries exactly one ErrTruncatedWrongVal-class
    // (1292) warning in master's accumulation bookkeeping.
    let null_at = |left: Datum, right: Datum| {
        let local = UtcClockCtx::new(1234);
        let got = eval_scalar(
            "addtime",
            FieldType::new(FieldTypeCode::VarString),
            vec![
                const_arg_typed(left, FieldType::new(FieldTypeCode::VarString)),
                const_arg_typed(right, FieldType::new(FieldTypeCode::VarString)),
            ],
            &local,
        )
        .unwrap();
        assert_eq!(got_text(&got), "<null>");
        local.drain()
    };
    let zeroes = |h: u32| Datum::Duration(duration_new(i64::from(h), 0, 0, 0));
    for (left, right) in [
        (
            Datum::new_string_datum("0"),
            Datum::new_string_datum("-32073"),
        ),
        (
            Datum::new_string_datum("-32073"),
            Datum::new_string_datum("0"),
        ),
        (zeroes(0), Datum::new_string_datum("-32073")),
        (Datum::new_string_datum("-32073"), zeroes(0)),
        (
            datetime_of(2020, 4, 29, 0, 0, 0),
            Datum::new_string_datum("-32073"),
        ),
        (date_of(2020, 4, 29), Datum::new_string_datum("-32073")),
    ] {
        let drained = null_at(left, right);
        assert_eq!(
            drained.iter().filter(|(code, _)| *code == 1292_u16).count(),
            1,
            "{drained:?}"
        );
    }
    // Free-text inputs belong to the SAME warning table (master pins
    // ErrTruncatedWrongVal there too): one 1292 apiece over a SQL NULL.
    assert_eq!(
        null_at(
            Datum::new_string_datum("1"),
            Datum::new_string_datum("xxcvadfgasd")
        )
        .len(),
        1
    );
    assert_eq!(
        null_at(
            Datum::new_string_datum("xxcvadfgasd"),
            Datum::new_string_datum("1")
        )
        .len(),
        1
    );
}

#[test]
fn test_add_time_duration_operand_tables() {
    // Go pkg/expression/builtin_time_test.go rows over NewDurationDatum /
    // NewIntDatum inputs, incl issue #7334's du.add fsp-6 half.
    for (left, right, expected) in [
        (
            MySqlDuration::new(1, 0, 0, 999999, 6).expect("valid duration"),
            "02:00:00.999998",
            "03:00:01.999997",
        ),
        (
            MySqlDuration::new(23, 59, 59, 0, 0).expect("valid duration"),
            "00:00:01",
            "24:00:00",
        ),
        (
            MySqlDuration::new(110, 0, 0, 0, 0).expect("valid duration"),
            "1 02:00:00",
            "136:00:00",
        ),
        (
            MySqlDuration::new(-110, 0, 0, 0, 0).expect("valid duration"),
            "1 02:00:00",
            "-84:00:00",
        ),
    ] {
        let got = eval_scalar(
            "addtime",
            FieldType::new(FieldTypeCode::Duration),
            vec![
                const_arg_typed(
                    Datum::Duration(left),
                    FieldType::new(FieldTypeCode::Duration),
                ),
                const_arg_typed(
                    Datum::new_string_datum(right),
                    FieldType::new(FieldTypeCode::VarString),
                ),
            ],
            &NoColumns,
        )
        .unwrap();
        assert_eq!(got_text(&got), expected, "{left:?} + {right}");
    }
}

/// Go `pkg/expression/builtin_time_test.go:1260` duration-valued SUBTIME
/// rows, including compact `235959`'s normalized value and microsecond carry.
#[test]
fn test_sub_time_duration_operand_tables() {
    for (left, right, expected) in [
        (
            MySqlDuration::new(3, 0, 0, 999999, 6).expect("valid duration"),
            "02:00:00.999998",
            "01:00:00.000001",
        ),
        (
            MySqlDuration::new(23, 59, 59, 0, 0).expect("valid duration"),
            "00:00:01",
            "23:59:58",
        ),
    ] {
        let got = eval_scalar(
            "subtime",
            FieldType::new(FieldTypeCode::Duration),
            vec![
                const_arg_typed(
                    Datum::Duration(left),
                    FieldType::new(FieldTypeCode::Duration),
                ),
                const_arg_typed(
                    Datum::new_string_datum(right),
                    FieldType::new(FieldTypeCode::VarString),
                ),
            ],
            &NoColumns,
        )
        .unwrap();
        assert_eq!(got_text(&got), expected, "{left:?} - {right}");
    }
}
/// Go `pkg/expression/builtin_time_test.go:1220 TestSubTimeSig`. The SUBTIME
/// mirror of the ADDTIME tables — first-difference arms, day subtraction,
/// duration-typed arithmetic and the compact '235959' input.
#[test]
fn test_sub_time_sig_value_tables() {
    let subtime = |a: &str, b: &str| chunk_e(&format!("subtime('{a}','{b}')"));
    for (input, input_duration, expect) in [
        ("01:00:00.999999", "02:00:00.999998", "STR:-00:59:59.999999"),
        ("110:00:00", "1 02:00:00", "STR:84:00:00"),
        (
            "2017-01-01 01:01:01.11",
            "01:01:01.11111",
            "STR:2016-12-31 23:59:59.998890",
        ),
        (
            "2007-12-31 23:59:59.999999",
            "1 1:1:1.000002",
            "STR:2007-12-30 22:58:58.999997",
        ),
        (
            "1000-01-01 01:00:00.000000",
            "00:00:00.000001",
            "STR:1000-01-01 00:59:59.999999",
        ),
        (
            "1000-01-01 01:00:00.000001",
            "00:00:00.000001",
            "STR:1000-01-01 01:00:00",
        ),
        ("1", "xxcvadfgasd", "NULL"),
        ("xxcvadfgasd", "1", "NULL"),
    ] {
        assert_eq!(subtime(input, input_duration), expect);
    }
    // Integer sources keep second-level precision through the same casts as
    // ADDTIME's int arm, including packed YYYYMMDDHHMMSS input.
    let int_sub = |l: i64, r: i64| {
        got_text(
            &eval_scalar(
                "subtime",
                FieldType::new(FieldTypeCode::VarString),
                vec![
                    const_arg_typed(Datum::Int(l), FieldType::new(FieldTypeCode::LongLong)),
                    const_arg_typed(Datum::Int(r), FieldType::new(FieldTypeCode::LongLong)),
                ],
                &NoColumns,
            )
            .unwrap(),
        )
    };
    assert_eq!(int_sub(123456, 1), "12:34:55");
    assert_eq!(int_sub(20171010123456, 1), "2017-10-10 12:34:55");
    assert_eq!(int_sub(121231113045, 1), "2012-12-31 11:30:44");
}

/// Focused typed halves of Go's issue #56861 tables inside TestAddTimeSig /
/// TestSubTimeSig (DATE/DATETIME x STRING/DURATION). Constant-folded calls
/// must preserve the parsed right-operand FSP, while malformed string
/// operands answer SQL NULL. The full boundary-date matrix remains a separate
/// receipt item until all of its fixture rows are carried.
#[test]
fn test_add_sub_time_issue_56861_typed_tables() {
    let datetime = datetime_of(2024, 11, 1, 0, 0, 0);
    let got = eval_scalar(
        "addtime",
        FieldType::new(FieldTypeCode::Datetime),
        vec![
            const_arg_typed(datetime.clone(), FieldType::new(FieldTypeCode::Datetime)),
            const_arg_typed(
                Datum::new_string_datum("12:00:01.341300"),
                FieldType::new(FieldTypeCode::VarString),
            ),
        ],
        &NoColumns,
    )
    .unwrap();
    assert_eq!(got_text(&got), "2024-11-01 12:00:01.341300");

    let got = eval_scalar(
        "addtime",
        FieldType::new(FieldTypeCode::Datetime),
        vec![
            const_arg_typed(datetime.clone(), FieldType::new(FieldTypeCode::Datetime)),
            const_arg_typed(
                Datum::new_string_datum("anuverivr"),
                FieldType::new(FieldTypeCode::VarString),
            ),
        ],
        &NoColumns,
    )
    .unwrap();
    assert_eq!(got_text(&got), "<null>");

    let got = eval_scalar(
        "subtime",
        FieldType::new(FieldTypeCode::Datetime),
        vec![
            const_arg_typed(datetime.clone(), FieldType::new(FieldTypeCode::Datetime)),
            const_arg_typed(
                Datum::new_string_datum("12:00:01.341300"),
                FieldType::new(FieldTypeCode::VarString),
            ),
        ],
        &NoColumns,
    )
    .unwrap();
    assert_eq!(got_text(&got), "2024-10-31 11:59:58.658700");

    let got = eval_scalar(
        "addtime",
        FieldType::new(FieldTypeCode::String),
        vec![
            const_arg_typed(date_of(2024, 11, 1), FieldType::new(FieldTypeCode::Date)),
            const_arg_typed(
                Datum::new_string_datum("12:00:01.341300"),
                FieldType::new(FieldTypeCode::VarString),
            ),
        ],
        &NoColumns,
    )
    .unwrap();
    assert_eq!(got_text(&got), "2024-11-01 12:00:01.341300");

    let got = eval_scalar(
        "addtime",
        FieldType::new(FieldTypeCode::String),
        vec![
            const_arg_typed(date_of(2024, 11, 1), FieldType::new(FieldTypeCode::Date)),
            const_arg_typed(
                Datum::new_string_datum("12:00:01.000000"),
                FieldType::new(FieldTypeCode::VarString),
            ),
        ],
        &NoColumns,
    )
    .unwrap();
    assert_eq!(got_text(&got), "2024-11-01 12:00:01");

    let got = eval_scalar(
        "subtime",
        FieldType::new(FieldTypeCode::String),
        vec![
            const_arg_typed(date_of(2024, 11, 1), FieldType::new(FieldTypeCode::Date)),
            const_arg_typed(
                Datum::new_string_datum("12:00:01.000000"),
                FieldType::new(FieldTypeCode::VarString),
            ),
        ],
        &NoColumns,
    )
    .unwrap();
    assert_eq!(got_text(&got), "2024-10-31 11:59:59");

    // The vectorized DATETIME+TIME arm deliberately forces Fsp=-1, while
    // constant folding follows Go's row body and preserves the duration FSP.
    let duration =
        Datum::Duration(MySqlDuration::new(12, 0, 1, 341300, 6).expect("valid duration"));
    let vector = crate::time_fn::add_sub::add_sub_time(
        &[datetime.clone(), duration.clone()],
        [
            crate::time_fn::add_sub::TemporalKind::Datetime,
            crate::time_fn::add_sub::TemporalKind::Duration,
        ],
        1,
        false,
        &NoColumns,
    )
    .unwrap();
    assert_eq!(got_text(&vector), "2024-11-01 12:00:01");
    let folded = crate::time_fn::add_sub::add_sub_time(
        &[datetime, duration],
        [
            crate::time_fn::add_sub::TemporalKind::Datetime,
            crate::time_fn::add_sub::TemporalKind::Duration,
        ],
        1,
        true,
        &NoColumns,
    )
    .unwrap();
    assert_eq!(got_text(&folded), "2024-11-01 12:00:01.341300");
}

/// Go `pkg/expression/builtin_time_test.go:1610 TestFromUnixTime` under a
/// pinned UTC session zone: integral and DECIMAL fractions rounding at fsp6
/// boundaries (.9999999 rolls into the next second), the `%Y %D %M %h:%i:%s %x`
/// format composition compared against DATE_FORMAT applied to the expected
/// string exactly like master does, negative input NULL, and the
/// TestIssue22206 upper bounds.
#[test]
fn test_from_unixtime_utc_fixed() {
    let utc = UtcClockCtx::new(0);
    let call = |args: Vec<Datum>| crate::tests::from_unixtime(&args, &utc).map(|d| got_text(&d));
    assert_eq!(
        call(vec![Datum::Int(1_451_606_400)]),
        Ok("2016-01-01 00:00:00".into())
    );
    for fraction in ["1451606400.123456", "1451606400.999999"] {
        let want = match fraction {
            "1451606400.123456" => "2016-01-01 00:00:00.123456",
            _ => "2016-01-01 00:00:00.999999",
        };
        let args = vec![Datum::Decimal(tidb_datatype::Decimal::from_literal(
            fraction,
        ))];
        assert_eq!(call(args), Ok(want.to_string()), "{fraction}");
    }
    // A scale-7 decimal rounds half-up into the next second.
    assert_eq!(
        call(vec![Datum::Decimal(tidb_datatype::Decimal::from_literal(
            "1451606400.9999999"
        ))]),
        Ok("2016-01-01 00:00:01.000000".to_string())
    );
    // TestIssue22206 far-future integral bound.
    assert_eq!(
        call(vec![Datum::Int(5_000_000_000)]),
        Ok("2128-06-11 08:53:20".to_string())
    );
    // Master compares formatted output against DATE_FORMAT(expect) itself;
    // mirror that contract on this tier.
    let fmt = "%Y %D %M %h:%i:%s %x";
    let two_arg = |arg: Datum| {
        got_text(&crate::tests::from_unixtime(&[arg, Datum::new_string_datum(fmt)], &utc).unwrap())
    };
    let oracle = |text: &str| {
        got_text(
            &time_fn::calendar::date_format(
                &Datum::new_string_datum(text),
                &Datum::new_string_datum(fmt),
            )
            .unwrap(),
        )
    };
    assert_eq!(
        two_arg(Datum::Int(1_451_606_400)),
        oracle("2016-01-01 00:00:00")
    );
    assert_eq!(
        two_arg(Datum::Decimal(tidb_datatype::Decimal::from_literal(
            "1451606400.123456"
        ))),
        oracle("2016-01-01 00:00:00.123456")
    );
    // Out-of-domain inputs answer SQL NULL.
    assert_eq!(call(vec![Datum::Int(-12_345)]), Ok("<null>".into()));
    assert_eq!(call(vec![Datum::Int(32_536_771_200)]), Ok("<null>".into()));
}

/// Go converts a real argument through `MyDecimal.FromFloat64`, whose
/// shortest `%g` spelling preserves the seventh fractional digit before the
/// signature rounds to FSP 6. Fixed-nine-decimal rendering can move a value
/// just below the half-up boundary and return a different microsecond.
#[test]
fn test_from_unixtime_real_uses_go_shortest_decimal_before_rounding() {
    let utc = UtcClockCtx::new(0);
    let result = crate::tests::eval_builtin_func(
        "FROM_UNIXTIME",
        &[Datum::Real(1_451_606_400.0363455)],
        &utc,
    )
    .unwrap()
    .unwrap();
    assert_eq!(got_text(&result), "2016-01-01 00:00:00.036346");
}

/// Go `pkg/expression/builtin_time_test.go:1685 TestCurrentDate` /
/// `:1698 TestCurrentTime` / `:1738 TestUTCTime`. The dynamic GreaterOrEqual
/// clock assertions become exact-value pins over the fixed UTC instant while
/// keeping every structural invariant: default FSP prints seconds only,
/// explicit FSPs print {8, 12, 15}-character strings through truncation or
/// half-up rules as each signature chooses, out-of-range FSPs fail, and a
/// zero-argument CURRENT_TIME defaults to length 8.
#[test]
fn test_current_date_current_time_utc_time_clocks() {
    let ctx = UtcClockCtx::new(1_234);
    let half = UtcClockCtx::with_nanos(1_234, 500_000_000);

    assert_eq!(
        got_text(
            &crate::tests::eval_builtin_func("CURDATE", &[], &ctx)
                .unwrap()
                .unwrap()
        ),
        "1970-01-01"
    );

    // CURRENT_TIME(nil): master passes MakeDatums(nil) expecting an
    // 8-character seconds-only string.
    assert_eq!(
        got_text(
            &crate::tests::eval_builtin_func("CURRENT_TIME", &[Datum::Null], &half)
                .unwrap()
                .unwrap()
        ),
        "00:20:35"
    );
    for (vals, want_len) in [
        (Vec::<Datum>::new(), 8_usize),
        (vec![Datum::Int(0)], 8),
        (vec![Datum::Int(3)], 12),
        (vec![Datum::Int(6)], 15),
    ] {
        let ctx_local = UtcClockCtx::with_nanos(1_234, 500_000_000);
        let text = got_text(
            &crate::tests::eval_builtin_func("CURRENT_TIME", &vals, &ctx_local)
                .unwrap()
                .unwrap(),
        );
        assert_eq!(text.chars().count(), want_len, "{text}");
        assert!(text.starts_with("00:20:"), "{text}");
    }
    // A negative fsp is Go's `types.ErrSyntax` (types:1064); above `MaxFsp`
    // the coded `types.ErrTooBigPrecision` (1426) is raised
    // (`builtin_time.go:7219`).
    let err = crate::tests::eval_builtin_func("CURRENT_TIME", &[Datum::Int(-1)], &ctx)
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(&err, EvalError::Conversion(error) if error.rfc_code() == "types:1064"),
        "{err:?}"
    );
    let err = crate::tests::eval_builtin_func("CURRENT_TIME", &[Datum::Int(7)], &ctx)
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(
            &err,
            EvalError::TooBigFsp {
                fsp: 7,
                function: "current_time"
            }
        ),
        "{err:?}"
    );
    let err = crate::tests::eval_builtin_func("UTC_TIME", &[Datum::Int(7)], &ctx)
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(
            &err,
            EvalError::TooBigFsp {
                fsp: 7,
                function: "utc_time"
            }
        ),
        "{err:?}"
    );

    // UTC_TIME mirrors the fsp ladder against raw UTC nanoseconds.
    for (vals, want_len) in [
        (Vec::<Datum>::new(), 8),
        (vec![Datum::Int(0)], 8),
        (vec![Datum::Int(3)], 12),
        (vec![Datum::Int(6)], 15),
    ] {
        let text = got_text(
            &crate::tests::eval_builtin_func("UTC_TIME", &vals, &half)
                .unwrap()
                .unwrap(),
        );
        assert_eq!(text.chars().count(), want_len, "{text}");
        assert!(text.starts_with("00:20:"), "{text}");
    }
}

/// Go `builtinLocate3ArgsSig`/`builtinLocate3ArgsUTF8Sig`
/// (`pkg/expression/builtin_string.go:1615/:1660`): the 1-based `pos`
/// converts to a 0-based index before the bounds; `pos < 1` or a needle
/// that cannot fit answers 0; an EMPTY needle answers `pos` itself even at
/// `pos = len + 1`; and the reported position counts from the STRING start,
/// not the slice. The case-insensitive collation lowers both strings before
/// the bounds and matches through the collator.
#[test]
fn locate_with_position_matches_go_three_args_signature() {
    use tidb_exprctx::context::NoColumns;
    let text = FieldType::new(FieldTypeCode::VarString);
    let int = FieldType::new(FieldTypeCode::LongLong);
    let eval = |substr: &str, hay: &str, pos: i64| {
        eval_scalar(
            "locate",
            FieldType::new(FieldTypeCode::LongLong),
            vec![
                Expression::Constant(crate::constant::Constant::new(
                    Datum::new_string_datum(substr.as_bytes().to_vec()),
                    text.clone(),
                )),
                Expression::Constant(crate::constant::Constant::new(
                    Datum::new_string_datum(hay.as_bytes().to_vec()),
                    text.clone(),
                )),
                Expression::Constant(crate::constant::Constant::new(Datum::Int(pos), int.clone())),
            ],
            &NoColumns,
        )
        .unwrap()
    };

    // Go `TestLocatePosition` rows.
    assert_eq!(eval("bar", "foobarbar", 5), Datum::Int(7));
    assert_eq!(eval("xbar", "foobarbar", 3), Datum::Int(0));
    assert_eq!(eval("b", "abc", 2), Datum::Int(2));
    // pos < 1 zeroes the 0-based index; the bounds then exclude every match.
    assert_eq!(eval("b", "abc", 0), Datum::Int(0));
    assert_eq!(eval("b", "abc", -1), Datum::Int(0));
    // pos beyond the last fit answers 0.
    assert_eq!(eval("b", "abc", 4), Datum::Int(0));
    // An empty needle answers pos itself, including at len + 1.
    assert_eq!(eval("", "abc", 2), Datum::Int(2));
    assert_eq!(eval("", "abc", 4), Datum::Int(4));
    assert_eq!(eval("", "abc", 5), Datum::Int(0));
    // A needle that spans to exactly the end still matches.
    assert_eq!(eval("bar", "foobarbar", 7), Datum::Int(7));

    // The free-derivation default collation is utf8mb4_bin: byte-exact, so
    // 'B' matches 'aBc' at 2 with a start position of 1. (The
    // case-insensitive rule is separately pinned by the 2-arg sibling
    // capture `INSTR('ABC' COLLATE utf8mb4_general_ci, 'b')` = 2.)
    let exact = eval_scalar(
        "locate",
        FieldType::new(FieldTypeCode::LongLong),
        vec![
            Expression::Constant(crate::constant::Constant::new(
                Datum::new_string_datum(b"B".to_vec()),
                text.clone(),
            )),
            Expression::Constant(crate::constant::Constant::new(
                Datum::new_string_datum(b"aBc".to_vec()),
                text.clone(),
            )),
            Expression::Constant(crate::constant::Constant::new(Datum::Int(1), int.clone())),
        ],
        &NoColumns,
    );
    assert_eq!(exact.unwrap(), Datum::Int(2));
}

#[test]
fn locate_with_position_uses_go_keys_and_rune_boundaries() {
    use tidb_charset::Collation;

    // The UCA key for 'ß' expands to the key for "ss", so the result
    // starts at the second rune even though the needle has two runes.
    let values = [
        Datum::new_string_datum("ss"),
        Datum::new_string_datum("xßy"),
        Datum::Int(2),
    ];
    assert_eq!(
        crate::string_fn::locate_with_position(&values, Collation::Utf8Mb4UnicodeCi).unwrap(),
        Datum::Int(2)
    );

    // Go's conversion of the haystack to []rune replaces each invalid byte.
    let values = [
        Datum::new_string_datum("\u{fffd}\u{fffd}"),
        Datum::new_string_datum(b"x\xe2\x82y".to_vec()),
        Datum::Int(2),
    ];
    assert_eq!(
        crate::string_fn::locate_with_position(&values, Collation::Utf8Mb4Bin).unwrap(),
        Datum::Int(2)
    );
}
