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

//! The string builtins whose RESULT SIZE is checked against the session's
//! `max_allowed_packet` before the result is built.
//!
//! In Go these are exactly the signatures that capture
//! `ctx.GetEvalCtx().GetMaxAllowedPacket()` into a struct field while BUILDING
//! (`builtinSpaceSig`, `builtinRepeatSig`, `builtinLpadSig`/`builtinRpadSig`
//! and their UTF-8 twins, `builtinToBase64Sig`, `builtinWeightStringSig`),
//! and that answer NULL with warning 1301 rather than allocating. What they
//! share is that limit rather than any string semantics, which is why they sit
//! together here and not in `crate::string_fn`.
//!
//! [`crate::Columns::max_allowed_packet`] and
//! [`crate::Columns::handle_allowed_packet_overflowed`] are the one seam all
//! of them read.

use crate::coerce::{borrow_str_bytes, coerce_str_bytes};
use crate::string_signature::StrUnits;
use crate::{Datum, EvalError};
use tidb_mysql::consts::MaxBlobWidth;

/// [`repeat`] with Go's body choice: `vec_flen` is `Some(bf.tp.GetFlen())`
/// for `builtinRepeatSig.vecEvalString`, which after the packet check also
/// answers a silent NULL when `byteLength > flen/num` -- a check
/// `evalString` (the row body constant folding runs) does not have.
pub(crate) fn repeat_in_mode(
    vals: &[Datum],
    vec_flen: Option<i64>,
    ctx: &dyn crate::Columns,
) -> Result<Datum, EvalError> {
    let [value, count] = vals else {
        return Err(EvalError::Unsupported("bad REPEAT arity"));
    };
    let Some(value) = coerce_str_bytes(value)? else {
        return Ok(Datum::Null);
    };
    if *count == Datum::Null {
        return Ok(Datum::Null);
    }
    let count = crate::cast::to_i64_signed(count);
    let Some(output_len) = repeat_output_len(value.len(), count, vec_flen, ctx)? else {
        return Ok(Datum::Null);
    };
    let output = if output_len == 0 {
        Vec::new()
    } else {
        value.repeat(output_len / value.len())
    };
    Ok(Datum::new_string_datum(output))
}

pub(crate) fn repeat_output_len(
    width: usize,
    count: i64,
    vec_flen: Option<i64>,
    ctx: &dyn crate::Columns,
) -> Result<Option<usize>, EvalError> {
    if count <= 0 || width == 0 {
        return Ok(Some(0));
    }
    let count = count.min(i64::from(i32::MAX)) as usize;
    let Some(output_len) = width.checked_mul(count) else {
        crate::expression_errors::handle_allowed_packet_overflowed(ctx, "repeat")?;
        return Ok(None);
    };
    if output_len as u64 > ctx.max_allowed_packet() {
        crate::expression_errors::handle_allowed_packet_overflowed(ctx, "repeat")?;
        return Ok(None);
    }
    if vec_flen.is_some_and(|flen| flen < 0 || output_len as u64 > flen as u64) {
        return Ok(None);
    }
    Ok(Some(output_len))
}
/// `SPACE(n)`: a string of `n` spaces (empty for `n <= 0`); `NULL` if the
/// argument is `NULL`.  This is the `ETInt` signature from
/// `builtinSpaceSig.evalString` in `pkg/expression/builtin_string.go`, not
/// an integer-literal-only convenience: decimal arguments round away from
/// zero while float arguments round ties to even through the shared `EvalInt`
/// conversion.  TiDB returns `NULL` rather than allocating above
/// `mysql.MaxBlobWidth`, and warns 1301 above `max_allowed_packet`.
pub(crate) fn space(vals: &[Datum], ctx: &dyn crate::Columns) -> Result<Datum, EvalError> {
    let [value] = vals else {
        return Err(EvalError::Unsupported("bad SPACE arity"));
    };
    let Some(width) = crate::arg_eval_type::eval_int(value)? else {
        return Ok(Datum::Null);
    };
    let Some(width) = space_output_len(width, ctx)? else {
        return Ok(Datum::Null);
    };
    Ok(Datum::new_string_datum(vec![b' '; width]))
}

pub(crate) fn space_output_len(
    width: i64,
    ctx: &dyn crate::Columns,
) -> Result<Option<usize>, EvalError> {
    let width = width.max(0);
    // `builtinSpaceSig.evalString` checks the session packet limit BEFORE the
    // `mysql.MaxBlobWidth` result limit, and only the first of the two warns.
    if (width as u64) > ctx.max_allowed_packet() {
        crate::expression_errors::handle_allowed_packet_overflowed(ctx, "space")?;
        return Ok(None);
    }
    if width > MaxBlobWidth {
        return Ok(None);
    }
    Ok(Some(width as usize))
}
/// The length `LPAD`/`RPAD` make: `None` for a negative one, one above
/// `max_allowed_packet` (with warning 1301) and one whose result is longer
/// than the function's `flen`. The binary signatures count bytes, the others
/// characters of `mysql.MaxBytesOfCharacter` bytes each.
pub(crate) fn pad_output_len(
    len: i64,
    binary: bool,
    flen: i64,
    left: bool,
    ctx: &dyn crate::Columns,
) -> Result<Option<usize>, EvalError> {
    let unit = if binary { 1 } else { MAX_BYTES_OF_CHARACTER };
    // Go multiplies `uint64(targetLength)`, which wraps.
    if (len as u64).wrapping_mul(unit) > ctx.max_allowed_packet() {
        crate::expression_errors::handle_allowed_packet_overflowed(ctx, if left { "lpad" } else { "rpad" })?;
        return Ok(None);
    }
    let limit = if binary { flen } else { MaxBlobWidth.min(flen.div_euclid(unit as i64)) };
    Ok(usize::try_from(len).ok().filter(|_| len <= limit))
}

/// `LPAD(str, len, pad)` / `RPAD(str, len, pad)` of `builtinLpadSig`,
/// `builtinLpadUTF8Sig`, `builtinRpadSig` and `builtinRpadUTF8Sig` in
/// `pkg/expression/builtin_string.go`: pad or truncate `str` to `len` using
/// `pad` on the left/right. `NULL` for any `NULL` argument and for a `len`
/// [`pad_output_len`] refuses; an empty `pad` that can't reach `len` yields
/// the empty string.
pub(crate) fn pad(
    vals: &[Datum],
    left: bool,
    binary: bool,
    flen: i64,
    ctx: &dyn crate::Columns,
) -> Result<Datum, EvalError> {
    if vals.len() != 3 {
        return Err(EvalError::Unsupported("bad LPAD/RPAD arguments"));
    }
    // Go reads `str`, then `len`, and only then can warn.
    let Some(text) = StrUnits::of(&vals[0], binary)? else {
        return Ok(Datum::Null);
    };
    let Some(len) = crate::arg_eval_type::eval_int(&vals[1])? else {
        return Ok(Datum::Null);
    };
    let Some(len) = pad_output_len(len, binary, flen, left, ctx)? else {
        return Ok(Datum::Null);
    };
    let Some(pad) = StrUnits::of(&vals[2], binary)? else {
        return Ok(Datum::Null);
    };
    let Some(need) = len.checked_sub(text.len()).filter(|need| *need > 0) else {
        return Ok(text.pack(text.slice(0, len).to_vec()));
    };
    let width = pad.len();
    if width == 0 {
        return Ok(text.pack(Vec::new()));
    }
    let mut out = if left { Vec::new() } else { text.bytes().to_vec() };
    out.extend(pad.bytes().repeat(need / width));
    out.extend_from_slice(pad.slice(0, need % width));
    if left {
        out.extend_from_slice(text.bytes());
    }
    Ok(text.pack(out))
}
/// `WEIGHT_STRING(str [AS {CHAR|BINARY}(n)])`, ported from
/// `builtinWeightStringSig.evalString` in `pkg/expression/builtin_string.go`:
/// the collation SORT KEY of `str`, which is what `ORDER BY` actually
/// compares, surfaced to SQL.
///
/// `padding` is the `AS` clause: `Some((binary, n))`. The two paddings are
/// genuinely different operations, not one with a flag:
///
/// - `AS CHAR(n)` counts RUNES, pads with SPACES, and keys under the
///   ARGUMENT's own collation (`b.args[0].GetType(ctx).GetCollate()`, not the
///   function's -- the function's is forced to `binary`).
/// - `AS BINARY(n)` counts BYTES, pads with NUL, keys under `binary`, and
///   WARNS 1292 when it truncates.
///
/// CAPTURED from TiDB (`HEX` of each):
///
/// ```text
/// weight_string('a')                                -> 61
/// weight_string('A' collate utf8mb4_general_ci)     -> 0041
/// weight_string('ab' as char(1))                    -> 61
/// weight_string('ab' as char(4))                    -> 6162
/// weight_string('ab' as binary(4))                  -> 61620000
/// weight_string('ab' as binary(1))                  -> 61  + warning 1292
/// weight_string('中')                                -> E4B8AD
/// ```
///
/// `weight_string('ab' AS CHAR(4))` is `6162`, NOT `61622020`: the padding
/// spaces go in before the key, and `utf8mb4_bin` is PAD SPACE, so
/// `Collator::key` trims them right back off. That is the whole reason the
/// padding cannot be applied after keying.
///
/// A NUMERIC argument is `builtinWeightStringNullSig` -- always NULL -- and
/// is decided from the argument's FieldType by the CALLER, since Go decides it
/// while BUILDING the function.
pub(crate) fn weight_string(
    value: &Datum,
    padding: Option<(bool, i64)>,
    collation: tidb_charset::Collation,
    ctx: &dyn crate::Columns,
) -> Result<Datum, EvalError> {
    let Some(bytes) = coerce_str_bytes(value)? else {
        return Ok(Datum::Null);
    };
    let (bytes, collation) = match padding {
        None => (bytes, collation),
        Some((false, length)) => {
            let length = usize::try_from(length).unwrap_or(0);
            let runes: Vec<char> = String::from_utf8_lossy(&bytes).chars().collect();
            if length < runes.len() {
                (
                    runes[..length].iter().collect::<String>().into_bytes(),
                    collation,
                )
            } else {
                if (length - runes.len()) as u64 > ctx.max_allowed_packet() {
                    crate::expression_errors::handle_allowed_packet_overflowed(ctx, "weight_string")?;
                    return Ok(Datum::Null);
                }
                let mut padded = bytes;
                padded.extend(std::iter::repeat_n(b' ', length - runes.len()));
                (padded, collation)
            }
        }
        Some((true, length)) => {
            let length = usize::try_from(length).unwrap_or(0);
            if length < bytes.len() {
                ctx.append_go_warning(
                    &crate::expression_errors::ERR_TRUNCATED_WRONG_VALUE,
                    &tidb_datatype::types_errors::truncated_wrong_value_text(format_args!("BINARY({length})"), &String::from_utf8_lossy(&bytes)),
                );
                (bytes[..length].to_vec(), tidb_charset::Collation::Binary)
            } else {
                if (length - bytes.len()) as u64 > ctx.max_allowed_packet() {
                    // Go names this one `cast_as_binary`, not `weight_string`.
                    crate::expression_errors::handle_allowed_packet_overflowed(ctx, "cast_as_binary")?;
                    return Ok(Datum::Null);
                }
                let mut padded = bytes;
                padded.resize(length, 0);
                (padded, tidb_charset::Collation::Binary)
            }
        }
    };
    Ok(Datum::new_bytes_datum(
        tidb_datatype::get_collator(collation.name()).key(&bytes),
    ))
}
/// Go `mysql.MaxBytesOfCharacter`: the widest a single character can encode
/// to, which `builtinLpadUTF8Sig`/`builtinRpadUTF8Sig` multiply the requested
/// character count by before testing `max_allowed_packet`.
const MAX_BYTES_OF_CHARACTER: u64 = tidb_mysql::charset::MaxBytesOfCharacter as u64;
/// `TO_BASE64(str)`: standard base-64 encoding (with `=` padding) of the
/// argument's bytes.  `builtinToBase64Sig.evalString` in
/// `pkg/expression/builtin_string.go` inserts a newline after every 76
/// encoded characters; `NULL` propagates.  A result over `max_allowed_packet`
/// is NULL with warning 1301.
pub(crate) fn to_base64(vals: &[Datum], ctx: &dyn crate::Columns) -> Result<Datum, EvalError> {
    let Some(bytes) = borrow_str_bytes(&vals[0])? else {
        return Ok(Datum::Null);
    };
    // Go `base64NeededEncodedLength` then the packet check, both BEFORE any
    // encoding happens -- the point is not to allocate the oversized result.
    // Go's `-1`: the answer would overflow a signed `int`, NULL without a
    // packet warning.
    let needed = crate::builtin_string::base64_needed_encoded_length(bytes.len() as i64);
    if needed < 0 {
        return Ok(Datum::Null);
    }
    if needed as u64 > ctx.max_allowed_packet() {
        crate::expression_errors::handle_allowed_packet_overflowed(ctx, "to_base64")?;
        return Ok(Datum::Null);
    }
    let encoded: Vec<u8> = base64_simd::STANDARD.encode_type(bytes.as_ref());
    if encoded.len() <= 76 {
        return Ok(Datum::new_string_datum(encoded));
    }
    let (first, rest) = encoded.split_at(76);
    let mut wrapped = Vec::with_capacity(needed as usize);
    wrapped.extend_from_slice(first);
    for line in rest.chunks(76) {
        wrapped.push(b'\n');
        wrapped.extend_from_slice(line);
    }
    Ok(Datum::new_string_datum(wrapped))
}
#[cfg(test)]
mod space_tests {
    use tidb_mysql::consts::MaxBlobWidth;
    use super::{pad, space, to_base64};
    use crate::{Columns, Datum, Decimal, EvalError, NoColumns};

    /// A session whose `max_allowed_packet` is `limit` and that records the
    /// warnings the builtins raise. The warning is half of what is ported
    /// here: the oversized answer was ALREADY NULL, so a version that only
    /// returned NULL would pass every value assertion and still leave the
    /// client unable to tell a truncated result from a genuine one.
    #[derive(Default)]
    struct Packet {
        limit: u64,
        warnings: std::cell::RefCell<Vec<String>>,
    }

    impl Packet {
        fn new(limit: u64) -> Self {
            Self {
                limit,
                warnings: std::cell::RefCell::default(),
            }
        }
        fn warnings(&self) -> Vec<String> {
            self.warnings.borrow().clone()
        }
    }

    impl Columns for Packet {
        fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
            None
        }
        fn max_allowed_packet(&self) -> u64 {
            self.limit
        }
        fn append_warning(&self, code: u16, message: &str) {
            self.warnings.borrow_mut().push(format!("{code} {message}"));
        }
    }

    /// The whole `max_allowed_packet` family, each against the packet limit
    /// its Go source test uses.
    ///
    /// `TestSpaceSig` and `TestRepeatSig` both build their signature with a
    /// 1000-byte limit; `LPAD`/`RPAD`/`TO_BASE64` are the three that had NO
    /// packet check at all here. The message is Go's
    /// `ErrWarnAllowedPacketOverflowed` verbatim -- CAPTURED from TiDB at the
    /// default limit:
    ///
    /// ```text
    /// select space(70000000);  show warnings;
    ///   Warning 1301 Result of space() was larger than
    ///                max_allowed_packet (67108864) - truncated
    /// ```
    #[test]
    fn max_allowed_packet_overflow_is_null_with_warning_1301() {
        let over = |name: &str, result: Datum, ctx: &Packet| {
            assert_eq!(result, Datum::Null, "{name} over the packet limit is NULL");
            assert_eq!(
                ctx.warnings(),
                vec![format!(
                    "1301 Result of {name}() was larger than max_allowed_packet ({}) - truncated",
                    ctx.limit
                )],
                "{name} must warn exactly once"
            );
        };

        let ctx = Packet::new(1_000);
        assert_eq!(
            space(&[Datum::Int(6)], &ctx),
            Ok(Datum::new_string_datum("      ".to_string()))
        );
        assert!(
            ctx.warnings().is_empty(),
            "an in-budget result must not warn"
        );
        let ctx = Packet::new(1_000);
        over("space", space(&[Datum::Int(1_001)], &ctx).unwrap(), &ctx);

        let ctx = Packet::new(1_000);
        let repeated = crate::tests::builtin_in(
            "repeat",
            &[Datum::new_string_datum("a".to_string()), Datum::Int(1_001)],
            &ctx,
        );
        over("repeat", repeated.unwrap(), &ctx);

        // The rune signature multiplies the requested CHARACTER count by
        // `mysql.MaxBytesOfCharacter` (4) before the comparison, so 251
        // characters already exceed a 1000-byte packet while 250 do not.
        let lpad_args = |len: i64| {
            [
                Datum::new_string_datum("a".to_string()),
                Datum::Int(len),
                Datum::new_string_datum("x".to_string()),
            ]
        };
        let ctx = Packet::new(1_000);
        assert!(pad(&lpad_args(250), true, false, MaxBlobWidth, &ctx).unwrap() != Datum::Null);
        assert!(ctx.warnings().is_empty());
        let ctx = Packet::new(1_000);
        over("lpad", pad(&lpad_args(251), true, false, MaxBlobWidth, &ctx).unwrap(), &ctx);
        let ctx = Packet::new(1_000);
        over("rpad", pad(&lpad_args(251), false, false, MaxBlobWidth, &ctx).unwrap(), &ctx);

        // `base64NeededEncodedLength` is the 4/3 expansion plus one newline
        // per 76 output characters: 741 input bytes need exactly 1000 and fit,
        // 742 need 1005 and do not.
        let ctx = Packet::new(1_000);
        assert!(to_base64(&[Datum::new_string_datum("a".repeat(741))], &ctx).unwrap() != Datum::Null);
        assert!(ctx.warnings().is_empty());
        let ctx = Packet::new(1_000);
        over(
            "to_base64",
            to_base64(&[Datum::new_string_datum("a".repeat(742))], &ctx).unwrap(),
            &ctx,
        );
    }

    /// Complete scalar table from `TestSpace` in
    /// `pkg/expression/builtin_string_test.go`.  The Go test's injected
    /// `errors.New` input is a test harness error path, not a SQL value.
    #[test]
    fn space_matches_go_source_scalar_vectors() {
        use crate::arg_eval_type::int_argument;
        let cases = [
            (Datum::Int(0), Datum::new_string_datum(String::new())),
            (Datum::Int(3), Datum::new_string_datum("   ".to_string())),
            (Datum::Int(16_777_217), Datum::Null),
            (Datum::Int(-1), Datum::new_string_datum(String::new())),
            (
                Datum::new_string_datum("abc".to_string()),
                Datum::new_string_datum(String::new()),
            ),
            (
                Datum::new_string_datum("3".to_string()),
                Datum::new_string_datum("   ".to_string()),
            ),
            (Datum::Real(1.2), Datum::new_string_datum(" ".to_string())),
            (Datum::Real(1.9), Datum::new_string_datum("  ".to_string())),
            (Datum::Null, Datum::Null),
        ];
        for (input, want) in cases {
            assert_eq!(space(&[int_argument(input)], &NoColumns), Ok(want));
        }

        // EvalInt's decimal and FLOAT tie rules are intentionally different
        // in TiDB; retain that distinction at this function boundary.
        assert_eq!(
            space(&[int_argument(Datum::Decimal(Decimal::from_literal("2.5")))], &NoColumns),
            Ok(Datum::new_string_datum("   ".to_string()))
        );
        assert_eq!(
            space(&[int_argument(Datum::Real(2.5))], &NoColumns),
            Ok(Datum::new_string_datum("  ".to_string()))
        );
        assert_eq!(
            space(&[], &NoColumns),
            Err(EvalError::Unsupported("bad SPACE arity"))
        );
    }
    /// Go `lpadFunctionClass`/`rpadFunctionClass` content semantics: pad to
    /// the target length and TRUNCATE when the source is longer; the rune
    /// signature counts CHARACTERS (the binary one counts bytes); a
    /// negative target length yields NULL.
    #[test]
    fn pad_truncates_and_counts_characters_like_go() {
        let ctx = Packet::new(1_000);
        let args = |s: &str, len: i64, pad_str: &str| {
            [
                Datum::new_string_datum(s.to_string()),
                Datum::Int(len),
                Datum::new_string_datum(pad_str.to_string()),
            ]
        };
        // Truncation: the target length wins over the source.
        assert_eq!(
            pad(&args("hi", 1, "??"), true, false, MaxBlobWidth, &ctx).unwrap(),
            Datum::new_string_datum("h".to_string())
        );
        assert_eq!(
            pad(&args("hi", 1, "??"), false, false, MaxBlobWidth, &ctx).unwrap(),
            Datum::new_string_datum("h".to_string())
        );
        // Padding: `??` repeats left/right to the target length.
        assert_eq!(
            pad(&args("hi", 5, "??"), true, false, MaxBlobWidth, &ctx).unwrap(),
            Datum::new_string_datum("???hi".to_string())
        );
        assert_eq!(
            pad(&args("hi", 5, "??"), false, false, MaxBlobWidth, &ctx).unwrap(),
            Datum::new_string_datum("hi???".to_string())
        );
        // The rune signature counts CHARACTERS: `好` is one character even
        // though it is three bytes.
        assert_eq!(
            pad(&args("好", 2, "xy"), true, false, MaxBlobWidth, &ctx).unwrap(),
            Datum::new_string_datum("x好".to_string())
        );
        // Go `targetLength*4 > b.tp.GetFlen()`: a character is four bytes
        // wide, so `mysql.MaxBlobWidth` holds a quarter as many of them.
        let widest = MaxBlobWidth / 4;
        let ctx = Packet::new(64 << 20);
        assert!(pad(&args("hi", widest, "?"), true, false, MaxBlobWidth, &ctx).unwrap() != Datum::Null);
        assert_eq!(pad(&args("hi", widest + 1, "?"), true, false, MaxBlobWidth, &ctx).unwrap(), Datum::Null);
        // A negative target length yields NULL (Go's out-of-range arm).
        assert_eq!(pad(&args("hi", -1, "??"), true, false, MaxBlobWidth, &ctx).unwrap(), Datum::Null);
    }
}
#[cfg(test)]
mod to_base64_tests {
    use super::to_base64;
    use crate::{Columns, Datum, NoColumns};

    /// Length and newline count of `TO_BASE64` over `byte_count` `'a'` bytes.
    fn shape(byte_count: usize) -> (usize, usize) {
        match to_base64(&[Datum::new_bytes_datum(vec![b'a'; byte_count])], &NoColumns).unwrap() {
            Datum::String(text) => {
                let bytes = text.bytes();
                (bytes.len(), bytes.iter().filter(|&&b| b == b'\n').count())
            }
            other => panic!("expected a string, got {other:?}"),
        }
    }

    /// Go `builtinToBase64Sig` joins the encoded output into 76-char lines with
    /// `\n` (`splitToSubN` + `strings.Join`) ONLY when the length EXCEEDS 76, so
    /// exactly 76 gets no newline and there is never a trailing newline.
    /// goeval-verified `LENGTH(TO_BASE64(REPEAT('a', n)))`: 57 -> 76, 58 -> 81,
    /// 114 -> 153.
    #[test]
    fn to_base64_wraps_at_76_chars_like_go() {
        // 57 bytes -> exactly 76 base64 chars: no wrap, no newline.
        assert_eq!(shape(57), (76, 0));
        // 58 bytes -> 80 base64 chars -> "76\n4": one newline.
        assert_eq!(shape(58), (81, 1));
        // 114 bytes -> 152 base64 chars -> "76\n76": one newline, no trailing.
        assert_eq!(shape(114), (153, 1));
    }

    #[test]
    fn to_base64_null_is_null() {
        assert_eq!(to_base64(&[Datum::Null], &NoColumns).unwrap(), Datum::Null);
    }

    /// The `maxAllowPacket` rows of `TestToBase64Sig`
    /// (`pkg/expression/builtin_string_test.go:2649`) -- the only half of that
    /// test not already covered: its four value rows are asserted byte for byte
    /// by `builtin_ext::string2::tests::to_base64_matches_go_source_vectors`,
    /// including the 76-column wrap of the 64-char alphabet and its triple.
    ///
    /// Here: when the encoded result would exceed `max_allowed_packet`, Go
    /// returns NULL and warns `errWarnAllowedPacketOverflowed`. This layer
    /// used to have no `max_allowed_packet` seam at all and encoded anyway,
    /// so the whole row set was `#[ignore]`d.
    #[test]
    fn to_base64_source_max_allowed_packet_rows() {
        const ALPHABET: &str = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        struct Limit(u64);
        impl Columns for Limit {
            fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
                None
            }
            fn max_allowed_packet(&self) -> u64 {
                self.0
            }
        }
        for (input, max_allowed_packet) in [
            ("abc".to_owned(), 3u64),
            (ALPHABET.to_owned(), 88),
            (ALPHABET.repeat(3), 258),
        ] {
            assert_eq!(
                to_base64(
                    &[Datum::new_string_datum(input.clone())],
                    &Limit(max_allowed_packet)
                )
                .unwrap(),
                Datum::Null,
                "{input:?} over its max_allowed_packet must be NULL"
            );
        }
    }
}

#[cfg(test)]
mod weight_string_source_tests {
    use super::weight_string;
    use crate::{Datum, NoColumns};
    use tidb_charset::Collation;

    type SourceCase = (&'static str, Option<(bool, i64)>, &'static [u8]);

    fn check(collation: Collation, cases: &[SourceCase]) {
        for &(input, padding, expected) in cases {
            assert_eq!(
                weight_string(
                    &Datum::new_string_datum(input.to_string()),
                    padding,
                    collation,
                    &NoColumns,
                ),
                Ok(Datum::new_bytes_datum(expected.to_vec())),
                "{} {input:?} {padding:?}",
                collation.name()
            );
        }
    }

    /// Exact 42-row port of Go `TestCIWeightString` in
    /// `pkg/expression/builtin_string_test.go`. Expected values are the Go
    /// test's literal bytes, independent of Rust's collator implementation.
    #[test]
    fn test_ci_weight_string() {
        check(
            Collation::Utf8Mb4GeneralCi,
            &[
                ("aAÁàãăâ", None, b"\x00A\x00A\x00A\x00A\x00A\x00A\x00A"),
                ("中", None, b"\x4e\x2d"),
                ("a", Some((false, 5)), b"\x00A"),
                ("a ", Some((false, 5)), b"\x00A"),
                ("中", Some((false, 5)), b"\x4e\x2d"),
                ("中 ", Some((false, 5)), b"\x4e\x2d"),
                ("a", Some((true, 1)), b"a"),
                ("ab", Some((true, 1)), b"a"),
                ("a", Some((true, 5)), b"a\0\0\0\0"),
                ("a ", Some((true, 5)), b"a \0\0\0"),
                ("中", Some((true, 1)), b"\xe4"),
                ("中", Some((true, 2)), b"\xe4\xb8"),
                ("中", Some((true, 3)), "中".as_bytes()),
                ("中", Some((true, 5)), b"\xe4\xb8\xad\0\0"),
            ],
        );
        check(
            Collation::Utf8Mb4UnicodeCi,
            &[
                ("aAÁàãăâ", None, b"\x0e3\x0e3\x0e3\x0e3\x0e3\x0e3\x0e3"),
                ("中", None, b"\xfb\x40\xce\x2d"),
                ("a", Some((false, 5)), b"\x0e3"),
                ("a ", Some((false, 5)), b"\x0e3"),
                ("中", Some((false, 5)), b"\xfb\x40\xce\x2d"),
                ("中 ", Some((false, 5)), b"\xfb\x40\xce\x2d"),
                ("a", Some((true, 1)), b"a"),
                ("ab", Some((true, 1)), b"a"),
                ("a", Some((true, 5)), b"a\0\0\0\0"),
                ("a ", Some((true, 5)), b"a \0\0\0"),
                ("中", Some((true, 1)), b"\xe4"),
                ("中", Some((true, 2)), b"\xe4\xb8"),
                ("中", Some((true, 3)), "中".as_bytes()),
                ("中", Some((true, 5)), b"\xe4\xb8\xad\0\0"),
            ],
        );
        check(
            Collation::Utf8Mb40900AiCi,
            &[
                ("aAÁàãăâ", None, b"\x1cG\x1cG\x1cG\x1cG\x1cG\x1cG\x1cG"),
                ("中", None, b"\xfb\x40\xce\x2d"),
                (
                    "a",
                    Some((false, 5)),
                    b"\x1cG\x02\x09\x02\x09\x02\x09\x02\x09",
                ),
                (
                    "a ",
                    Some((false, 5)),
                    b"\x1cG\x02\x09\x02\x09\x02\x09\x02\x09",
                ),
                (
                    "中",
                    Some((false, 5)),
                    b"\xfb\x40\xce\x2d\x02\x09\x02\x09\x02\x09\x02\x09",
                ),
                (
                    "中 ",
                    Some((false, 5)),
                    b"\xfb\x40\xce\x2d\x02\x09\x02\x09\x02\x09\x02\x09",
                ),
                ("a", Some((true, 1)), b"a"),
                ("ab", Some((true, 1)), b"a"),
                ("a", Some((true, 5)), b"a\0\0\0\0"),
                ("a ", Some((true, 5)), b"a \0\0\0"),
                ("中", Some((true, 1)), b"\xe4"),
                ("中", Some((true, 2)), b"\xe4\xb8"),
                ("中", Some((true, 3)), "中".as_bytes()),
                ("中", Some((true, 5)), b"\xe4\xb8\xad\0\0"),
            ],
        );
    }
}
