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

//! `compare2` family builtins. Every builtin here is transcreated from its
//! implementation in `pkg/expression/builtin_*.go`, cited per function.

use std::net::{Ipv4Addr, Ipv6Addr};
use std::str::FromStr;

use tidb_datatype::{EvalType, FieldType, FieldTypeFlags};

use crate::coerce::{coerce_str, integer_cmp, integer_of};
use crate::{Datum, EvalError};

/// Go `GLCmpStringMode` (`pkg/expression/builtin_compare.go`): which of the
/// three ETString GREATEST/LEAST signatures `resolveType4Extremum` selected.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GlCmpStringMode {
    /// `GLCmpStringDirectly` -> `builtinGreatestStringSig`: compare the
    /// strings themselves, under the function's derived collation.
    Directly,
    /// `GLCmpStringAsDate` -> `builtinGreatestCmpStringAsTimeSig{cmpAsDate:
    /// true}`: parse every argument as a DATE and compare the re-rendered
    /// canonical text.
    AsDate,
    /// `GLCmpStringAsDatetime` -> the same signature with `cmpAsDate: false`,
    /// parsing every argument as a DATETIME.
    AsDatetime,
}

/// Go `doTimeConversionForGL` (`pkg/expression/builtin_compare.go`): parse one
/// GREATEST/LEAST argument as a DATE or DATETIME and re-render it as
/// `types.Time.String()`.
///
/// A value that does not parse keeps its ORIGINAL text: Go raises the invalid
/// time through `handleInvalidTimeError`, and in the non-erroring modes that
/// leaves `strVal` untouched. The zero date is NOT rejected here -- this is not
/// the cast path's `NO_ZERO_DATE` check -- so
/// `least(<a DATE>, '0000-00-00')` is `0000-00-00`, captured from TiDB.
/// Go `doTimeConversionForGL`: a string that parses as a time compares as
/// that time's text; one that does not stays itself after Go's
/// `handleInvalidTimeError` (a read's warning). `parseDatetime`'s own
/// truncation warning (`ErrTruncatedWrongVal`) is appended either way.
pub(crate) fn do_time_conversion_for_gl(
    cmp_as_date: bool,
    original: Vec<u8>,
    ctx: &dyn crate::Columns,
) -> Result<Vec<u8>, EvalError> {
    let value = &*tidb_goruntime::go_utf8_text(&original);
    let (kind, fsp) = if cmp_as_date {
        // `types.ParseDate` asks for `MinFsp`; a DATE carries no fraction.
        (tidb_datatype::TimeType::Date, 0)
    } else {
        // `types.ParseDatetime` asks for the literal's own fraction width.
        (
            tidb_datatype::TimeType::DateTime,
            i64::from(tidb_datatype::get_fsp(value)),
        )
    };
    let parsed = tidb_datatype::parse_time(
        value,
        kind,
        fsp,
        false,
        true,
        ctx.date_modes().allow_invalid_dates,
        &ctx.time_zone(),
    );
    match parsed {
        Ok(parsed) => {
            if parsed.truncated {
                ctx.append_warning(
                    tidb_errno::errcode::ErrTruncatedWrongValue,
                    &tidb_datatype::types_errors::truncated_wrong_value_text("datetime", &value),
                );
            }
            Ok(parsed.time.to_string().into_bytes())
        }
        Err(error) => {
            // Go `checkMonthDay` renders a calendar-invalid date from its
            // parsed parts, unpadded (`'2020-02-30'` reports `'2020-2-30'`);
            // a value that does not parse reports its own text.
            let shown = match error {
                // Go `handleInvalidTimeError` passes a `strconv` failure through.
                tidb_datatype::TimeError::Syntax(message) => return Err(EvalError::Raw(message)),
                tidb_datatype::TimeError::InvalidDate => tidb_datatype::parse_time(
                    value,
                    kind,
                    fsp,
                    false,
                    true,
                    true,
                    &ctx.time_zone(),
                )
                .map(|parsed| {
                    let core = parsed.time.core_time();
                    format!("{}-{}-{}", core.year(), core.month(), core.day())
                })
                .unwrap_or_else(|_| value.to_owned()),
                _ => value.to_owned(),
            };
            crate::cast::handle_invalid_time_error(
                ctx,
                tidb_errno::errcode::ErrTruncatedWrongValue,
                &tidb_datatype::types_errors::wrong_value_text("datetime", &shown),
            )?;
            Ok(original)
        }
    }
}

/// Evaluates `INTERVAL` directly from its argument expressions.
///
/// Go's integer and real signatures evaluate only the boundaries visited by
/// their linear or binary search. Keeping the arguments behind this closure
/// is therefore semantic: eagerly collecting every value would surface a
/// warning or error from a boundary that the search never reads.
pub(crate) fn interval_lazy(
    arg_types: &[Option<FieldType>],
    mut eval: impl FnMut(usize) -> Result<Datum, EvalError>,
    ctx: &dyn crate::Columns,
) -> Result<Datum, EvalError> {
    debug_assert!(arg_types.len() >= 2);
    let all_int = arg_types.iter().all(|field_type| {
        field_type
            .as_ref()
            .is_some_and(|ft| ft.eval_type() == EvalType::Int)
    });
    let has_nullable = arg_types.iter().any(|field_type| {
        field_type
            .as_ref()
            .is_none_or(|ft| !ft.has_flag(FieldTypeFlags::NOT_NULL))
    });

    if all_int {
        let read = |index: usize,
                    eval: &mut dyn FnMut(usize) -> Result<Datum, EvalError>|
         -> Result<Option<crate::coerce::Integer>, EvalError> {
            let value = eval(index)?;
            let value = crate::cast::wrap_with_cast_as_int(&value, arg_types[index].as_ref(), ctx)?;
            integer_of(&value)
        };
        let Some(target) = read(0, &mut eval)? else {
            return Ok(Datum::Int(-1));
        };
        let index = if has_nullable {
            let mut result = arg_types.len() - 1;
            for index in 1..arg_types.len() {
                if read(index, &mut eval)?
                    .is_some_and(|boundary| integer_cmp(target, boundary).is_lt())
                {
                    result = index - 1;
                    break;
                }
            }
            result
        } else {
            let (mut low, mut high) = (1, arg_types.len());
            while low < high {
                let middle = low + (high - low) / 2;
                if read(middle, &mut eval)?
                    .is_some_and(|boundary| integer_cmp(target, boundary).is_lt())
                {
                    high = middle;
                } else {
                    low = middle + 1;
                }
            }
            low - 1
        };
        return Ok(Datum::Int(index as i64));
    }

    let read = |index: usize,
                eval: &mut dyn FnMut(usize) -> Result<Datum, EvalError>|
     -> Result<Option<f64>, EvalError> {
        let value = eval(index)?;
        if value == Datum::Null {
            Ok(None)
        } else {
            interval_real(&value, ctx).map(Some)
        }
    };
    let Some(target) = read(0, &mut eval)? else {
        return Ok(Datum::Int(-1));
    };
    let index = if has_nullable {
        let mut result = arg_types.len() - 1;
        for index in 1..arg_types.len() {
            if read(index, &mut eval)?.is_some_and(|boundary| target < boundary) {
                result = index - 1;
                break;
            }
        }
        result
    } else {
        let (mut low, mut high) = (1, arg_types.len());
        while low < high {
            let middle = low + (high - low) / 2;
            if read(middle, &mut eval)?.is_some_and(|boundary| target < boundary) {
                high = middle;
            } else {
                low = middle + 1;
            }
        }
        low - 1
    };
    Ok(Datum::Int(index as i64))
}

/// TiDB's real signature evaluates every argument as `ETReal`, which is the
/// same coercion a comparison performs when a string meets a number -- down
/// to `INTERVAL('b', ...)` reading `'b'` as 0 (`TestIntervalFunc`). Sharing
/// that one port instead of keeping a second copy of the numeric-prefix rule
/// here is what makes an invalid-UTF-8 boundary read its prefix rather than
/// silently sort as zero.
fn interval_real(value: &Datum, ctx: &dyn crate::Columns) -> Result<f64, EvalError> {
    crate::coerce::to_f64_with_mysql_string(value, ctx)
}

/// `INET_ATON(expr)`: decimal dotted IPv4 to an unsigned 32-bit integer,
/// including TiDB/MySQL's one-, two-, and three-component shorthand. Port of
/// `builtinInetAtonSig.evalInt` in `pkg/expression/builtin_miscellaneous.go`.
/// Invalid non-NULL input is an evaluation error in TiDB's strict-context
/// unit test; this family has no matching generic SQL-error variant, so it is
/// surfaced as `Unsupported` until the frozen `EvalError` domain grows one.
pub(crate) fn inet_aton(value: &Datum) -> Result<Datum, EvalError> {
    let Some(text) = coerce_str(value)? else {
        return Ok(Datum::Null);
    };
    match inet_aton_bytes(text.as_bytes()) {
        Some(address) => Ok(Datum::UInt(address)),
        // Go `evalInt`: `errWrongValueForType("string", val, "inet_aton")`
        // (1411); its `vecEvalInt` is `builtin_miscellaneous_vec.rs`'s.
        None => Err(EvalError::WrongValueForType {
            value_class: "string",
            value: text,
            function: "inet_aton",
        }),
    }
}

/// Parses the address shared by the scalar and vectorized INET_ATON signatures.
pub(crate) fn inet_aton_bytes(text: &[u8]) -> Option<u64> {
    if text.is_empty() || text.last() == Some(&b'.') {
        return None;
    }
    let mut result = 0_u64;
    let mut byte_result = 0_u64;
    let mut dots = 0_u8;
    for &byte in text {
        match byte {
            b'0'..=b'9' => {
                byte_result = byte_result * 10 + u64::from(byte - b'0');
                if byte_result > 255 {
                    return None;
                }
            }
            b'.' => {
                dots += 1;
                if dots > 3 {
                    return None;
                }
                result = (result << 8) + byte_result;
                byte_result = 0;
            }
            _ => return None,
        }
    }
    if dots == 1 {
        result <<= 8;
    }
    if dots <= 2 {
        result <<= 8;
    }
    Some((result << 8) + byte_result)
}

/// `INET_NTOA(expr)`: unsigned 32-bit integer to canonical dotted IPv4.
/// Port of `builtinInetNtoaSig.evalString` in
/// `pkg/expression/builtin_miscellaneous.go`. The scalar domain has no
/// planning-time `ETInt` cast, so only its already-integer values are
/// representable faithfully; other types remain honestly unsupported.
pub(crate) fn inet_ntoa(value: &Datum, ctx: &dyn crate::Columns) -> Result<Datum, EvalError> {
    let value = match value {
        Datum::Null => return Ok(Datum::Null),
        Datum::Int(value) => *value as u64,
        Datum::UInt(value) => *value,
        // go's ETInt argument casts any non-NULL value first; the cast is a
        // real StrToInt, so a non-numeric string raises go's 1292 truncation
        // warning on its way to 0 ("0.0.0.0") — captured on the oracle for
        // `INET_NTOA('a')` inside a multi-function statement.
        other => {
            crate::cast::report_int_truncation(other, ctx)?;
            crate::cast::to_i64_signed(other) as u64
        }
    };
    let Ok(value) = u32::try_from(value) else {
        return Ok(Datum::Null);
    };
    Ok(Datum::new_string_datum(format!(
        "{}.{}.{}.{}",
        value >> 24,
        (value >> 16) & 0xff,
        (value >> 8) & 0xff,
        value & 0xff
    )))
}

/// `INET6_ATON(expr)`: parse an IPv4 or IPv6 spelling into the raw network
/// byte representation used by TiDB's binary `ETString` signature.  Go's
/// `net.ParseIP` always returns a 16-byte value for a colon-containing
/// spelling, including IPv4-mapped and IPv4-compatible forms; the source
/// then keeps the four-byte representation only for a plain dotted IPv4
/// input.  Port of `builtinInet6AtonSig.evalString` in
/// `pkg/expression/builtin_miscellaneous.go`.
pub(crate) fn inet6_aton(value: &Datum, ctx: &dyn crate::Columns) -> Result<Datum, EvalError> {
    let text = match value {
        Datum::Null => return Ok(Datum::Null),
        // `EvalString` in the Go signature preserves raw bytes.  IP syntax is
        // ASCII, so invalid UTF-8 is simply the same parse failure rather than
        // a lossy replacement conversion.
        Datum::String(value) => String::from_utf8_lossy(value.bytes()).into_owned(),
        Datum::Bytes(value) => String::from_utf8_lossy(value).into_owned(),
        _ => match coerce_str(value)? {
            Some(text) => text,
            None => return Ok(Datum::Null),
        },
    };
    match inet6_aton_text(&text) {
        Some(bytes) => Ok(bytes),
        // Go `evalString` (786bc8f76fd): an address `net.ParseIP` rejects,
        // the empty string included, is NULL with 1411 through
        // `errCtx.HandleError`.
        None => {
            crate::expression_errors::handle_wrong_value_for_type(ctx, &text, "inet6_aton")?;
            Ok(Datum::Null)
        }
    }
}

/// The address bytes, or `None` where Go's `net.ParseIP` is nil (the empty
/// string included).
pub(crate) fn inet6_aton_text(text: &str) -> Option<Datum> {
    // Keep the source's four-byte result only when the original spelling is
    // plain IPv4.  `Ipv6Addr::from_str` handles all colon-containing forms,
    // including embedded IPv4 and mapped IPv4, and its octets are exactly the
    // bytes Go copies from `ip.To16()`/`ip.To4()`.
    if !text.contains(':') {
        if let Ok(ip) = Ipv4Addr::from_str(text) {
            return Some(Datum::new_bytes_datum(ip.octets()));
        }
    }
    Ipv6Addr::from_str(text)
        .ok()
        .map(|ip| Datum::new_bytes_datum(ip.octets()))
}

/// `INET6_NTOA(expr)`: render a four- or sixteen-byte binary string as the
/// canonical textual IPv4/IPv6 spelling.  Go first asks `net.IP.String()` to
/// format the bytes and then prefixes a sixteen-byte mapped IPv4 result with
/// `::ffff:`; Rust's `Ipv6Addr` formatter emits that same canonical mapped
/// spelling.  Any other byte length is SQL `NULL`, matching the source's
/// `net.ParseIP(ip) == nil` branch.  Port of
/// `builtinInet6NtoaSig.evalString` in `pkg/expression/builtin_miscellaneous.go`.
pub(crate) fn inet6_ntoa(value: &Datum) -> Result<Datum, EvalError> {
    let Some(bytes) = crate::arg_eval_type::eval_string_bytes(value)? else {
        return Ok(Datum::Null);
    };
    match bytes.len() {
        4 => Ok(Datum::new_string_datum(
            Ipv4Addr::new(bytes[0], bytes[1], bytes[2], bytes[3]).to_string(),
        )),
        16 => Ok(Datum::new_string_datum(
            Ipv6Addr::from(<[u8; 16]>::try_from(bytes).unwrap()).to_string(),
        )),
        _ => Ok(Datum::Null),
    }
}

/// `IS_IPV4(expr)`: strict four-component decimal IPv4 predicate. Port of
/// `builtinIsIPv4Sig.evalInt` and its `isIPv4` helper in
/// `pkg/expression/builtin_miscellaneous.go`.
pub(crate) fn is_ipv4_value(value: &Datum) -> Result<Datum, EvalError> {
    let Some(value) = coerce_str(value)? else {
        return Ok(Datum::Null);
    };
    Ok(Datum::Int(i64::from(is_ipv4_bytes(value.as_bytes()))))
}

pub(crate) fn is_ipv4_bytes(value: &[u8]) -> bool {
    let mut dots = 0;
    let mut component = 0_isize;
    let mut previous_dot = true;
    for &byte in value {
        match byte {
            b'0'..=b'9' => {
                // Go accumulates in a signed machine word before it tests
                // the completed component.
                component = component
                    .wrapping_mul(10)
                    .wrapping_add(isize::from(byte - b'0'));
                previous_dot = false;
            }
            b'.' => {
                dots += 1;
                if dots > 3 || component > 255 || previous_dot {
                    return false;
                }
                component = 0;
                previous_dot = true;
            }
            _ => return false,
        }
    }
    dots == 3 && component <= 255 && !previous_dot
}

/// `IS_IPV4_MAPPED(expr)`: true only for a sixteen-byte binary payload whose
/// first twelve bytes are the IPv4-mapped prefix (`::ffff:`).  The Go
/// signature receives an ETString and tests the raw bytes directly; keeping
/// this helper byte-oriented is important because arbitrary SQL strings are
/// allowed to contain invalid UTF-8.  Port of
/// `builtinIsIPv4MappedSig.evalInt` in `pkg/expression/builtin_miscellaneous.go`.
pub(crate) fn is_ipv4_mapped_value(value: &Datum) -> Result<Datum, EvalError> {
    let Some(bytes) = crate::arg_eval_type::eval_string_bytes(value)? else {
        return Ok(Datum::Null);
    };
    let mapped = is_ipv4_mapped_bytes(bytes);
    Ok(Datum::Int(i64::from(mapped)))
}

pub(crate) fn is_ipv4_mapped_bytes(bytes: &[u8]) -> bool {
    bytes.len() == 16 && bytes[..12] == [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff]
}

/// `IS_IPV4_COMPAT(expr)`: true only for a sixteen-byte binary payload whose
/// first twelve bytes are all zero (`::/96`, excluding the mapped `::ffff:`
/// prefix by construction).  Port of `builtinIsIPv4CompatSig.evalInt` in
/// `pkg/expression/builtin_miscellaneous.go`.
pub(crate) fn is_ipv4_compat_value(value: &Datum) -> Result<Datum, EvalError> {
    let Some(bytes) = crate::arg_eval_type::eval_string_bytes(value)? else {
        return Ok(Datum::Null);
    };
    let compat = is_ipv4_compat_bytes(bytes);
    Ok(Datum::Int(i64::from(compat)))
}

pub(crate) fn is_ipv4_compat_bytes(bytes: &[u8]) -> bool {
    bytes.len() == 16 && bytes[..12] == [0; 12]
}

/// `IS_IPV6(expr)`: true for a parseable IPv6 address, including an IPv4
/// mapped spelling, but false for a pure IPv4 address. Port of
/// `builtinIsIPv6Sig.evalInt` in `pkg/expression/builtin_miscellaneous.go`.
pub(crate) fn is_ipv6_value(value: &Datum) -> Result<Datum, EvalError> {
    let Some(value) = coerce_str(value)? else {
        return Ok(Datum::Null);
    };
    Ok(Datum::Int(i64::from(
        Ipv6Addr::from_str(&value).is_ok(),
    )))
}

#[cfg(test)]
mod tests {
    use crate::tests::eval_builtin_func;
    use crate::Datum;
    use crate::Decimal;
    use tidb_datatype::VectorFloat32;

    fn call(name: &str, vals: &[Datum]) -> Datum {
        eval_builtin_func(name, vals, &crate::NoColumns)
            .expect("name/arity should dispatch to compare2")
            .expect("Go vector should evaluate")
    }

    fn s(value: &str) -> Datum {
        Datum::new_string_datum(value.to_string())
    }

    /// `TestIntervalFunc` vectors that fit the current signed `Datum` domain.
    #[test]
    fn interval_go_vectors() {
        let cases: &[(Vec<Datum>, i64)] = &[
            (vec![Datum::Null, Datum::Int(1), Datum::Int(2)], -1),
            (vec![Datum::Int(1), Datum::Int(2), Datum::Int(3)], 0),
            (vec![Datum::Int(2), Datum::Int(1), Datum::Int(3)], 1),
            (vec![Datum::Int(3), Datum::Int(1), Datum::Int(2)], 2),
            (vec![Datum::Int(0), s("b"), s("1"), s("2")], 1),
            (vec![s("a"), s("b"), s("1"), s("2")], 1),
            (
                vec![
                    Datum::Int(23),
                    Datum::Int(1),
                    Datum::Int(23),
                    Datum::Int(23),
                    Datum::Int(23),
                    Datum::Int(30),
                    Datum::Int(44),
                    Datum::Int(200),
                ],
                4,
            ),
            (
                vec![
                    Datum::Int(23),
                    Datum::Decimal(Decimal::from_literal("1.7")),
                    Datum::Decimal(Decimal::from_literal("15.3")),
                    Datum::Decimal(Decimal::from_literal("23.1")),
                    Datum::Int(30),
                    Datum::Int(44),
                    Datum::Int(200),
                ],
                2,
            ),
            (
                vec![
                    Datum::Int(9_007_199_254_740_992),
                    Datum::Int(9_007_199_254_740_993),
                ],
                0,
            ),
            (
                vec![
                    Datum::UInt(9_223_372_036_854_775_808),
                    Datum::UInt(9_223_372_036_854_775_809),
                ],
                0,
            ),
            (
                vec![Datum::Int(i64::MAX), Datum::UInt(9_223_372_036_854_775_808)],
                0,
            ),
            (
                vec![
                    Datum::Int(-9_223_372_036_854_775_807),
                    Datum::UInt(9_223_372_036_854_775_808),
                ],
                0,
            ),
            (
                vec![Datum::UInt(9_223_372_036_854_775_806), Datum::Int(i64::MAX)],
                0,
            ),
            (
                vec![
                    Datum::UInt(9_223_372_036_854_775_806),
                    Datum::Int(-9_223_372_036_854_775_807),
                ],
                1,
            ),
            (vec![Datum::Int(-1), Datum::Int(2333), Datum::Null], 0),
            (
                vec![Datum::Int(1), Datum::Null, Datum::Null, Datum::Null],
                3,
            ),
            (
                vec![
                    Datum::Int(1),
                    Datum::Null,
                    Datum::Null,
                    Datum::Null,
                    Datum::Int(2),
                ],
                3,
            ),
            (
                vec![Datum::Int(9_007_199_254_740_992), s("9007199254740993")],
                1,
            ),
            (
                vec![s("9007199254740992"), Datum::Int(9_007_199_254_740_993)],
                1,
            ),
            (vec![s("9007199254740992"), s("9007199254740993")], 1),
            // Go's StrToFloat saturates an overflowing real conversion to
            // MAXFLOAT (with truncation ignored by TestIntervalFunc). The
            // old Rust fallback returned zero, placing this target before a
            // 1e308 boundary instead of after it.
            (vec![s("1e999"), Datum::Real(1e308)], 1),
        ];
        for (args, want) in cases {
            assert_eq!(call("INTERVAL", args), Datum::Int(*want));
        }
    }

    /// `TestInetAton` exact valid/NULL vectors. Its malformed-input vectors
    /// assert a strict-context TiDB error, which is still an error here.
    #[test]
    fn inet_aton_go_vectors() {
        let cases = [
            (Datum::Null, Datum::Null),
            (s("255.255.255.255"), Datum::UInt(4_294_967_295)),
            (s("0.0.0.0"), Datum::UInt(0)),
            (s("127.0.0.1"), Datum::UInt(2_130_706_433)),
            (s("113.14.22.3"), Datum::UInt(1_896_748_547)),
            (s("127"), Datum::UInt(127)),
            (s("127.255"), Datum::UInt(2_130_706_687)),
            (s("127.2.1"), Datum::UInt(2_130_837_505)),
        ];
        for (arg, want) in cases {
            assert_eq!(call("INET_ATON", &[arg]), want);
        }
        // Go `vecEvalInt` answers NULL for a malformed input, `evalInt`
        // answers `errWrongValueForType`.
        for invalid in ["", "0.0.0.256", "127,256", "123.2.1.", "127.0.0.1.1"] {
            assert_eq!(
                eval_builtin_func("INET_ATON", &[s(invalid)], &crate::NoColumns).unwrap(),
                Err(crate::EvalError::WrongValueForType {
                    value_class: "string",
                    value: invalid.to_owned(),
                    function: "inet_aton",
                }),
                "INET_ATON({invalid:?})"
            );
        }
    }

    /// `TestInetNtoa` vectors, including values outside the IPv4 range.
    #[test]
    fn inet_ntoa_go_vectors() {
        let cases = [
            (
                Datum::Int(167_773_449),
                Datum::new_string_datum("10.0.5.9".to_string()),
            ),
            (
                Datum::Int(2_063_728_641),
                Datum::new_string_datum("123.2.0.1".to_string()),
            ),
            (Datum::Int(0), Datum::new_string_datum("0.0.0.0".to_string())),
            (Datum::Int(545_460_846_593), Datum::Null),
            (Datum::Int(-1), Datum::Null),
            (
                Datum::Int(4_294_967_295),
                Datum::new_string_datum("255.255.255.255".to_string()),
            ),
            (Datum::Null, Datum::Null),
        ];
        for (arg, want) in cases {
            assert_eq!(call("INET_NTOA", &[arg]), want);
        }
    }

    /// `TestInet6AtoN` exact source vectors.  The result is binary even when
    /// the input is ordinary dotted IPv4 text: a plain IPv4 spelling uses
    /// four bytes, while every colon-containing spelling uses sixteen.
    #[test]
    fn inet6_aton_go_vectors() {
        let cases = [
            ("0.0.0.0", Datum::new_bytes_datum([0, 0, 0, 0])),
            ("10.0.5.9", Datum::new_bytes_datum([0x0a, 0, 5, 9])),
            (
                "fdfe::5a55:caff:fefa:9089",
                Datum::new_bytes_datum([
                    0xfd, 0xfe, 0, 0, 0, 0, 0, 0, 0x5a, 0x55, 0xca, 0xff, 0xfe, 0xfa, 0x90, 0x89,
                ]),
            ),
            (
                "::ffff:1.2.3.4",
                Datum::new_bytes_datum([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 1, 2, 3, 4]),
            ),
            ("", Datum::Null),
            ("Not IP address", Datum::Null),
            ("1.0002.3.4", Datum::Null),
            ("1.2.256", Datum::Null),
            (
                "::ffff:255.255.255.255",
                Datum::new_bytes_datum([
                    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
                ]),
            ),
        ];
        for (text, want) in cases {
            match want {
                // Go 786bc8f76fd: NULL where `net.ParseIP` fails, with 1411
                // through `errCtx.HandleError`.
                Datum::Null => {
                    assert_eq!(
                        eval_builtin_func("INET6_ATON", &[s(text)], &crate::NoColumns).unwrap(),
                        Ok(Datum::Null)
                    );
                }
                want => assert_eq!(call("INET6_ATON", &[s(text)]), want),
            }
        }
        assert_eq!(call("INET6_ATON", &[Datum::Null]), Datum::Null);
    }

    /// `TestInet6NtoA` exact source vectors, including invalid byte lengths
    /// and the NULL input path.
    #[test]
    fn inet6_ntoa_go_vectors() {
        let cases = [
            (Datum::new_bytes_datum([0, 0, 0, 0]), "0.0.0.0"),
            (Datum::new_bytes_datum([0x0a, 0, 5, 9]), "10.0.5.9"),
            (
                Datum::new_bytes_datum([
                    0xfd, 0xfe, 0, 0, 0, 0, 0, 0, 0x5a, 0x55, 0xca, 0xff, 0xfe, 0xfa, 0x90, 0x89,
                ]),
                "fdfe::5a55:caff:fefa:9089",
            ),
            (
                Datum::new_bytes_datum([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 1, 2, 3, 4]),
                "::ffff:1.2.3.4",
            ),
            (
                Datum::new_bytes_datum([
                    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
                ]),
                "::ffff:255.255.255.255",
            ),
        ];
        for (value, want) in cases {
            assert_eq!(call("INET6_NTOA", &[value]), s(want));
        }
        for bytes in [Vec::new(), vec![0x0a, 0, 5], vec![0; 15]] {
            assert_eq!(call("INET6_NTOA", &[Datum::new_bytes_datum(bytes)]), Datum::Null);
        }
        assert_eq!(call("INET6_NTOA", &[Datum::Null]), Datum::Null);
    }

    /// `TestIsIPv4` and `TestIsIPv6` vectors, plus their NULL checks.
    #[test]
    fn is_ip_go_vectors() {
        for (ip, want) in [
            ("192.168.1.1", 1),
            ("255.255.255.255", 1),
            ("10.t.255.255", 0),
            ("10.1.2.3.4", 0),
            ("2001:250:207:0:0:eef2::1", 0),
            ("::ffff:1.2.3.4", 0),
            ("1...1", 0),
            ("192.168.1.", 0),
            (".168.1.2", 0),
            ("168.1.2", 0),
            ("1.2.3.4.5", 0),
        ] {
            assert_eq!(call("IS_IPV4", &[s(ip)]), Datum::Int(want));
        }
        assert_eq!(call("IS_IPV4", &[Datum::Null]), Datum::Null);
        for (ip, want) in [
            ("2001:250:207:0:0:eef2::1", 1),
            ("2001:0250:0207:0001:0000:0000:0000:ff02", 1),
            ("2001:250:207::eff2::1，", 0),
            ("192.168.1.1", 0),
            ("::ffff:1.2.3.4", 1),
        ] {
            assert_eq!(call("IS_IPV6", &[s(ip)]), Datum::Int(want));
        }
        assert_eq!(call("IS_IPV6", &[Datum::Null]), Datum::Null);
    }

    #[test]
    fn is_ipv4_wraps_components_at_go_int_width() {
        let overflow = 1_u128 << usize::BITS;
        assert_eq!(
            call("IS_IPV4", &[s(&format!("{overflow}.0.0.0"))]),
            Datum::Int(1)
        );
        assert_eq!(
            call("IS_IPV4", &[s(&format!("{}.0.0.0", overflow + 256))]),
            Datum::Int(0)
        );
    }

    /// `TestIsIPv4Mapped` and `TestIsIPv4Compat` operate on raw ETString
    /// bytes, not textual IPv6 spellings.  Keep every source row here,
    /// including the malformed lengths and the SQL NULL path.
    #[test]
    fn is_ipv4_binary_predicate_go_vectors() {
        let mapped_cases = [
            (vec![], 0),
            (vec![0x10, 0x10, 0x10, 0x10], 0),
            (
                vec![0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 1, 2, 3, 4],
                1,
            ),
            (
                vec![0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0xff, 0xff, 1, 2, 3, 4],
                0,
            ),
            (vec![0, 1, 2, 3, 4, 5, 6], 0),
            // Go's EvalString preserves arbitrary bytes; invalid UTF-8 is
            // still just a non-matching binary payload.
            (vec![0xff; 16], 0),
        ];
        for (bytes, want) in mapped_cases {
            assert_eq!(
                call("IS_IPV4_MAPPED", &[Datum::new_bytes_datum(bytes)]),
                Datum::Int(want)
            );
        }
        assert_eq!(call("IS_IPV4_MAPPED", &[Datum::Null]), Datum::Null);

        let compat_cases = [
            (vec![], 0),
            (vec![0x10, 0x10, 0x10, 0x10], 0),
            (vec![0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 2, 3, 4], 1),
            (vec![0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 1, 2, 3, 4], 0),
            (
                vec![0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0xff, 0xff, 1, 2, 3, 4],
                0,
            ),
            (vec![0, 1, 2, 3, 4, 5, 6], 0),
            (vec![0xff; 16], 0),
        ];
        for (bytes, want) in compat_cases {
            assert_eq!(
                call("IS_IPV4_COMPAT", &[Datum::new_bytes_datum(bytes)]),
                Datum::Int(want)
            );
        }
        assert_eq!(call("IS_IPV4_COMPAT", &[Datum::Null]), Datum::Null);
    }

    /// Go `TestIsNullFunc`; `builtin*IsNullSig.evalInt` in `builtin_op.go`
    /// has the same result for every represented eval type, so retain the
    /// source's integer/NULL rows and cover the other Rust datum families too.
    #[test]
    fn test_is_null_func() {
        for value in [
            Datum::Int(0),
            s(""),
            Datum::Decimal(Decimal::from_literal("0.0")),
            Datum::Real(0.0),
        ] {
            assert_eq!(call("ISNULL", &[value]), Datum::Int(0));
        }
        assert_eq!(call("ISNULL", &[Datum::Null]), Datum::Int(1));
    }

    /// LEAST/GREATEST print the SIGNATURE's scale, not the winner's own.
    ///
    /// Go aggregates the arguments' FieldTypes into one return type whose
    /// `Decimal` is the max over them and casts every argument to it, so an
    /// INTEGER argument that wins the comparison still prints a fraction.
    /// Every expectation is a verbatim capture from real TiDB.
    #[test]
    fn extremum_decimal_carries_the_aggregated_scale() {
        // As the rewriter folds: every argument, then its function.
        fn fold(expression: &mut crate::expression::Expression) {
            if let crate::expression::Expression::ScalarFunction(function) = expression {
                function.args.iter_mut().for_each(fold);
            }
            crate::fold_constant_in_mode(expression, &crate::NoColumns, crate::ConstantFoldMode::default());
        }
        // The folded constant is read as a decimal (Go
        // `Constant.EvalDecimal`), which pads it to the type's scale. Over a
        // column nothing pads: `LEAST(a, 2.5)` of 1 is `1` in Go too.
        let label = |sql: &str| {
            let statement = tidb_parser::parse(&format!("select {sql}")).expect("parse");
            let tidb_ast::Stmt::Query(query) = statement else { panic!("not a query") };
            let tidb_ast::QueryStmt::Select(select) = query.into_inner() else { panic!("not a select") };
            let tidb_ast::SelectField::Expr { expr, .. } = &select.fields[0] else { panic!("no expression") };
            let mut expression = crate::column_resolver::rewrite_expr(expr).expect("rewrite");
            fold(&mut expression);
            let mut chunk = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
            chunk.set_num_virtual_rows(1);
            let value = expression.eval(&crate::NoColumns, chunk.get_row(0)).expect("a value");
            value.sql_string().expect("a number renders")
        };
        for (sql, expected) in [
            // The winner is the INT and still carries the fraction.
            ("LEAST(1, 2.5)", "1.0"),
            ("LEAST(2.5, 1)", "1.0"),
            ("LEAST(1, 2.555)", "1.000"),
            ("LEAST(1, 2.50)", "1.00"),
            ("LEAST(-1, 2.5)", "-1.0"),
            ("GREATEST(3, 2.5)", "3.0"),
            ("GREATEST(1, 2.0)", "2.0"),
            // The MAX scale over ALL arguments, not the winner's.
            ("LEAST(1, 2.5, 3.25)", "1.00"),
            ("GREATEST(3, 2.55, 1)", "3.00"),
            ("GREATEST(2.5, 1.234)", "2.500"),
            ("LEAST(2.5, 1.234)", "1.234"),
            ("GREATEST(2.5, 1.2)", "2.5"),
            // No decimal argument at all keeps the integer domain.
            ("LEAST(1, 2)", "1"),
            // A signed/unsigned mix promotes to DECIMAL but to scale 0,
            // because neither argument carries a fraction.
            ("LEAST(1, cast(2 as unsigned))", "1"),
            ("GREATEST(1, cast(2 as unsigned))", "2"),
        ] {
            assert_eq!(label(sql), expected, "{sql}");
        }
        // The datum itself (Go `Constant.Eval`) is the winner's own: go
        // master stores '1' and '3' for `SET @a = LEAST(1, 2.5), @b =
        // GREATEST(3, 2.5)` and for an INSERT into a VARCHAR column.
        for (sql, expected) in [("LEAST(1, 2.5)", "1"), ("GREATEST(3, 2.5)", "3")] {
            assert_eq!(crate::tests::v(sql).sql_string().expect("a decimal renders"), expected, "{sql}");
        }
    }

    #[test]
    fn extremum_uses_the_vector_signature_when_either_argument_is_a_vector() {
        let vector = |values| Datum::new_vector_float32(VectorFloat32::must_create(values));
        assert_eq!(
            call(
                "GREATEST",
                &[vector(vec![1.0, 2.0]), Datum::new_string_datum("[1,3]")]
            ),
            // Go `mergeFieldType`: a vector and a string aggregate to VARCHAR.
            Datum::new_string_datum("[1,3]")
        );
        assert_eq!(
            call("LEAST", &[vector(vec![1.0, 3.0]), vector(vec![1.0, 2.0])]),
            vector(vec![1.0, 2.0])
        );

        let expression = tidb_ast::Expr::Func {
            name: "greatest".into(),
            args: vec![
                tidb_ast::Expr::Func {
                    name: "vec_from_text".into(),
                    args: vec![tidb_ast::Expr::String("[1,2]".to_owned())],
                    origin_position: 0,
                },
                tidb_ast::Expr::String("[1,3]".to_owned()),
            ],
            origin_position: 0,
        };
        // Go `mergeFieldType`: a vector and a string aggregate to VARCHAR, so
        // `resolveType4Extremum` picks the string signature.
        let rewritten =
            crate::column_resolver::rewrite_expr(&expression).expect("vector extremum rewrite");
        assert_eq!(
            rewritten
                .static_type()
                .expect("extremum return type")
                .eval_type(),
            tidb_datatype::EvalType::String
        );
    }
}
