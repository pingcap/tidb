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

use super::{decimal_bin_size, Decimal, DecimalError, MyDecimal, RoundMode};
use crate::mydecimal::WORD_BUF_LEN;

#[test]
fn test_from_int() {
    for (input, output) in [
        (-12_345, "-12345"),
        (-1, "-1"),
        (1, "1"),
        (-9_223_372_036_854_775_807, "-9223372036854775807"),
        (i64::MIN, "-9223372036854775808"),
    ] {
        assert_eq!(Decimal::from_int(input).to_string(), output);
    }
}

#[test]
fn test_from_uint() {
    for (input, output) in [
        (12_345, "12345"),
        (0, "0"),
        (u64::MAX, "18446744073709551615"),
    ] {
        assert_eq!(Decimal::from_uint(input).to_string(), output);
    }
}

#[test]
fn test_to_int() {
    for (input, output, warning) in [
        (
            "18446744073709551615",
            i64::MAX,
            Some(DecimalError::Overflow),
        ),
        ("-1", -1, None),
        ("1", 1, None),
        ("-1.23", -1, Some(DecimalError::Truncated)),
        ("-9223372036854775807", -9_223_372_036_854_775_807, None),
        ("-9223372036854775808", i64::MIN, None),
        (
            "9223372036854775808",
            i64::MAX,
            Some(DecimalError::Overflow),
        ),
        (
            "-9223372036854775809",
            i64::MIN,
            Some(DecimalError::Overflow),
        ),
    ] {
        assert_eq!(
            Decimal::from_literal(input).to_int(),
            (output, warning),
            "{input}"
        );
    }
}

#[test]
fn test_to_uint() {
    for (input, output, warning) in [
        ("12345", 12_345, None),
        ("0", 0, None),
        ("18446744073709551615", u64::MAX, None),
        (
            "18446744073709551616",
            u64::MAX,
            Some(DecimalError::Overflow),
        ),
        ("-1", 0, Some(DecimalError::Overflow)),
        ("1.23", 1, Some(DecimalError::Truncated)),
        (
            "9999999999999999999999999.000",
            u64::MAX,
            Some(DecimalError::Overflow),
        ),
    ] {
        assert_eq!(
            Decimal::from_literal(input).to_uint(),
            (output, warning),
            "{input}"
        );
    }
}

#[test]
fn test_from_float() {
    for (value, output) in [
        (12_345.0, "12345"),
        (123.45, "123.45"),
        (-123.45, "-123.45"),
        (0.000_123_450_000_987_65, "0.00012345000098765"),
        (1_234_500_009_876.5, "1234500009876.5"),
    ] {
        assert_eq!(Decimal::from_f64(value).unwrap().to_string(), output);
    }
}

#[test]
fn test_max_decimal() {
    for (precision, frac, output) in [
        (1, 1, "0.9"),
        (1, 0, "9"),
        (2, 1, "9.9"),
        (4, 2, "99.99"),
        (6, 3, "999.999"),
        (8, 4, "9999.9999"),
        (10, 5, "99999.99999"),
        (12, 6, "999999.999999"),
        (14, 7, "9999999.9999999"),
        (16, 8, "99999999.99999999"),
        (18, 9, "999999999.999999999"),
        (20, 10, "9999999999.9999999999"),
        (20, 20, "0.99999999999999999999"),
        (20, 0, "99999999999999999999"),
        (40, 20, "99999999999999999999.99999999999999999999"),
    ] {
        assert_eq!(
            Decimal::new_max_or_min_dec(false, precision, frac).to_string(),
            output
        );
    }
}

#[test]
fn test_max_or_min_my_decimal() {
    for (negative, precision, frac, output) in [
        (true, 2, 1, "-9.9"),
        (false, 1, 1, "0.9"),
        (true, 1, 0, "-9"),
        (false, 0, 0, "0"),
        (false, 4, 2, "99.99"),
    ] {
        assert_eq!(
            Decimal::new_max_or_min_dec(negative, precision, frac).to_string(),
            output
        );
    }
}

/// Exact source rows from `pkg/types/mydecimal_test.go::TestNegMyDecimal`.
///
/// The source-compatible parser has nine base-1e9 words (81 digits). The
/// longest integer row has 77 digits (nine words), while the fractional row
/// has 67 fractional digits (eight words) plus one integer word, so all three
/// values fit exactly.
#[test]
fn test_neg_my_decimal() {
    for (input, output) in [
        (
            "-0.0000000000000000000000000000000000000000000000000017382578996420603",
            "0.0000000000000000000000000000000000000000000000000017382578996420603",
        ),
        (
            "-13890436710184412000000000000000000000000000000000000000000000000000000000000",
            "13890436710184412000000000000000000000000000000000000000000000000000000000000",
        ),
        ("0", "0"),
    ] {
        let (decimal, warning) = Decimal::from_string(input);
        assert_eq!(
            warning, None,
            "FromString({input}) exceeded decimal capacity"
        );
        assert_eq!(decimal.negate().to_string(), output, "DecimalNeg({input})");
    }
}

/// Exact source `TestMarshalMyDecimal` cases using Go's word-buffer JSON
/// persistence shape rather than a rendered decimal string.
#[test]
fn test_marshal_my_decimal() {
    for input in [
        "12345",
        "12345.",
        ".00012345000098765",
        ".12345000098765",
        "-.000000012345000098765",
        "123E-2",
    ] {
        let expanded = crate::convert_scientific_notation(input).unwrap();
        let original = Decimal::from_literal(&expanded);
        let encoded = original.marshal_json();
        let decoded = Decimal::from(MyDecimal::unmarshal_json(&encoded).unwrap());
        assert_eq!(original, decoded, "{input}: {encoded}");
        let object = encoded.as_object().unwrap();
        assert!(object.get("DigitsInt").is_some());
        assert!(object.get("DigitsFrac").is_some());
        assert!(object.get("ResultFrac").is_some());
        assert_eq!(object.get("WordBuf").unwrap().as_array().unwrap().len(), 9);
    }
}

/// Complete equivalence groups from source `TestToHashKey`, including the
/// `ToHashKey` prefix versus `ToBin(PrecisionAndFrac)` relation.
#[test]
fn test_to_hash_key() {
    let groups: &[&[&str]] = &[
        &[
            "1.1",
            "1.1000",
            "1.1000000",
            "1.10000000000",
            "01.1",
            "0001.1",
            "001.1000000",
        ],
        &[
            "-1.1",
            "-1.1000",
            "-1.1000000",
            "-1.10000000000",
            "-01.1",
            "-0001.1",
            "-001.1000000",
        ],
        &[
            ".1",
            "0.1",
            "0.10",
            "000000.1",
            ".10000",
            "0000.10000",
            "000000000000000000.1",
        ],
        &[
            "0",
            "0000",
            ".0",
            ".00000",
            "00000.00000",
            "-0",
            "-0000",
            "-.0",
            "-.00000",
            "-00000.00000",
        ],
        &[
            ".123456789123456789",
            ".1234567891234567890",
            ".12345678912345678900",
            ".123456789123456789000",
            ".1234567891234567890000",
            "0.123456789123456789",
            ".1234567891234567890000000000",
            "0000000.123456789123456789000",
        ],
        &[
            "12345",
            "012345",
            "0012345",
            "0000012345",
            "0000000012345",
            "00000000000012345",
            "12345.",
            "12345.00",
            "12345.000000000",
            "000012345.0000",
        ],
        &[
            "123E5",
            "12300000",
            "00123E5",
            "000000123E5",
            "12300000.00000000",
        ],
        &[
            "123E-2",
            "1.23",
            "00000001.23",
            "1.2300000000000000",
            "000000001.23000000000000",
        ],
    ];
    for group in groups {
        let keys: Vec<Vec<u8>> = group
            .iter()
            .map(|input| {
                let expanded = crate::convert_scientific_notation(input).unwrap();
                Decimal::from_literal(&expanded)
                    .to_hash_key()
                    .unwrap()
                    .into_vec()
            })
            .collect();
        assert!(keys.iter().all(|key| key == &keys[0]), "{group:?}");
    }

    for group in groups {
        for input in *group {
            let expanded = crate::convert_scientific_notation(input).unwrap();
            let decimal = Decimal::from_literal(&expanded);
            let hash_key = decimal.to_hash_key().unwrap();
            assert_eq!(decimal.hash_key_size().unwrap(), hash_key.len(), "{input}");
            let (precision, frac) = decimal.precision_and_frac();
            assert!(!decimal.to_bin(precision, frac).unwrap().0.is_empty());
        }
    }
}

/// Source `pkg/types/mydecimal_test.go::TestToHashKey` (second half,
/// `binTests`): the hash key of a number (with its trailing digit-count byte
/// stripped) equals the ToBin encoding — at each variant's own precision/frac —
/// of every canonical rewrite in the paired group.
#[test]
fn test_to_hash_key_bin_tests() {
    let groups: &[(&[&str], &[&str])] = &[
        (
            &[
                "1.1",
                "1.1000",
                "1.10000000000",
                "01.1",
                "0001.1",
                "001.1000000",
            ],
            &["1.1", "0001.1", "01.1"],
        ),
        (
            &[
                "-1.1",
                "-1.1000",
                "-1.10000000000",
                "-01.1",
                "-0001.1",
                "-001.1000000",
            ],
            &["-1.1", "-0001.1", "-01.1"],
        ),
        (
            &[
                ".1",
                "0.1",
                "000000.1",
                ".10000",
                "0000.10000",
                "000000000000000000.1",
            ],
            &[".1", "0.1", "000000.1", "00.1"],
        ),
        (
            &[
                "0",
                "0000",
                ".0",
                ".00000",
                "00000.00000",
                "-0",
                "-0000",
                "-.0",
                "-.00000",
                "-00000.00000",
            ],
            &["0", "0000", "00", "-0", "-00", "-000000"],
        ),
        (
            &[
                ".123456789123456789",
                ".1234567891234567890",
                ".12345678912345678900",
                ".123456789123456789000",
                ".1234567891234567890000",
                "0.123456789123456789",
                ".1234567891234567890000000000",
                "0000000.123456789123456789000",
            ],
            &[
                ".123456789123456789",
                "0.123456789123456789",
                "0000.123456789123456789",
                "0000000.123456789123456789",
            ],
        ),
        (
            &[
                "12345",
                "012345",
                "0012345",
                "0000012345",
                "0000000012345",
                "00000000000012345",
                "12345.",
                "12345.00",
                "12345.000000000",
                "000012345.0000",
            ],
            &["12345", "012345", "000012345", "000000000000012345"],
        ),
        (
            &[
                "123E5",
                "12300000",
                "00123E5",
                "000000123E5",
                "12300000.00000000",
            ],
            &["12300000", "123E5", "00123E5", "0000000000123E5"],
        ),
        (
            &[
                "123E-2",
                "1.23",
                "00000001.23",
                "1.2300000000000000",
                "000000001.23000000000000",
            ],
            &["123E-2", "1.23", "000001.23", "0000000000001.23"],
        ),
    ];
    for (hash_numbers, bin_numbers) in groups {
        let mut keys: Vec<Vec<u8>> = Vec::new();
        for num in *hash_numbers {
            let expanded = crate::convert_scientific_notation(num).unwrap();
            let decimal = Decimal::from_literal(&expanded);
            let key = decimal.to_hash_key().unwrap();
            // Remove digit len: drop the trailing byte ToHashKey appends.
            keys.push(key[..key.len() - 1].to_vec());
        }
        for num in *bin_numbers {
            let expanded = crate::convert_scientific_notation(num).unwrap();
            let decimal = Decimal::from_literal(&expanded);
            // remove leading zeros but trailing zeros remain
            let (prec, frac) = decimal.precision_and_frac();
            let (key, _) = decimal.to_bin(prec, frac).unwrap();
            keys.push(key);
        }
        assert!(keys.iter().all(|key| key == &keys[0]), "{hash_numbers:?}");
    }
}

/// Vectors selected from TiDB's `pkg/types/mydecimal_test.go`: preserve
/// literal scale, canonicalize zero, and compare values independent of
/// their rendered scale.
#[test]
fn go_literal_and_comparison_vectors() {
    assert_eq!(Decimal::from_literal("010.500").to_string(), "10.500");
    assert_eq!(
        Decimal::from_literal(".00012345000098765").to_string(),
        "0.00012345000098765"
    );
    assert_eq!(Decimal::from_literal("0.0").negate().to_string(), "0.0");
    assert_eq!(Decimal::from_literal("1.5"), Decimal::from_literal("1.50"));
    assert!(Decimal::from_literal("1.1").negate() > Decimal::from_literal("1.2").negate());
}

/// Exact arithmetic and the division/remainder sign rules correspond to
/// `TestAddMyDecimal`, `TestMulMyDecimal`, and `TestDivModMyDecimal`.
#[test]
fn go_arithmetic_vectors() {
    assert_eq!(
        Decimal::from_literal(".00012345000098765")
            .add(&Decimal::from_literal("123.45"))
            .to_string(),
        "123.45012345000098765"
    );
    assert_eq!(
        Decimal::from_literal("123.456")
            .negate()
            .decimal_mul(&Decimal::from_literal("98765.4321"))
            .0
            .to_string(),
        "-12193185.1853376"
    );
    let (remainder, _) = Decimal::from_literal("3.14")
        .negate()
        .decimal_mod(&Decimal::from_literal("2"))
        .unwrap();
    assert_eq!(remainder.to_string(), "-1.14");
    assert_eq!(
        Decimal::from_literal("3.14")
            .decimal_div(&Decimal::from_literal("2"), 4)
            .unwrap()
            .0
            .to_string(),
        "1.570000"
    );
}

/// `DecimalDiv` stores whole base-1e9 fraction words while exposing only
/// `resultFrac`. This vector is the source-observed shape behind
/// `pkg/executor/test/executor_test.go:TestDecimalDivPrecisionIncrement`:
/// each scalar division displays seven digits, but AVG consumes the
/// hidden ninth digit from each operand before exposing fourteen digits.
#[test]
fn division_keeps_word_precision_beyond_display_scale() {
    let eight = Decimal::from_int(8);
    let nine = Decimal::from_int(9);
    let seven = Decimal::from_int(7);
    let first = eight.decimal_div(&seven, 7).unwrap().0;
    let second = nine.decimal_div(&seven, 7).unwrap().0;
    assert_eq!(first.to_string(), "1.1428571");
    assert_eq!(second.to_string(), "1.2857143");

    let (avg, _) = first.add(&second).decimal_div(&Decimal::from_int(2), 7).unwrap();
    assert_eq!(avg.to_string(), "1.21428571350000");
}

/// `TestRoundWithTruncate` and DECIMAL column coercion both rely on
/// half-away-from-zero rounding before the precision range check.
#[test]
fn go_rounding_and_precision_vectors() {
    assert_eq!(
        Decimal::from_literal("15.5")
            .negate()
            .round_to_scale(0)
            .to_string(),
        "-16"
    );
    assert_eq!(
        Decimal::from_literal("15.9")
            .negate()
            .round(0, RoundMode::Truncate)
            .0
            .to_string(),
        "-15"
    );
}

#[test]
fn storage_codec_accessors_preserve_hidden_division_precision() {
    let value = Decimal::from_literal("8")
        .decimal_div(&Decimal::from_literal("7"), 7)
        .unwrap()
        .0;

    assert_eq!(value.to_string(), "1.1428571");
    assert_eq!(value.scale(), 7);
    assert_eq!(value.storage_scale(), 9);
    assert_eq!(value.storage_string(), "1.142857142");
    assert!(!value.is_negative());
}

/// `pkg/util/chunk.AppendDatum` copies the datum's `*types.MyDecimal` into a
/// chunk cell. The value-layer bridge must therefore produce exactly the same
/// 40-byte layout as Go's `MyDecimal.FromString`, including hidden fraction
/// words retained beyond `resultFrac`.
#[test]
fn decimal_to_my_decimal_matches_go_layout() {
    for text in [
        "42",
        "0.000001",
        "-273.15",
        "123456789012345.67",
        "123456789012345678901234567890.123456789012345678",
    ] {
        let decimal = Decimal::from_literal(text);
        let direct = decimal.to_my_decimal();
        let (parsed, error) = MyDecimal::from_string(text.as_bytes());
        assert_eq!(error, None, "{text}");
        assert_eq!(direct.to_raw_bytes(), parsed.to_raw_bytes(), "{text}");
    }

    let decimal = Decimal::from_literal("8")
        .decimal_div(&Decimal::from_literal("7"), 7)
        .unwrap()
        .0;
    let direct = decimal.to_my_decimal();
    let (parsed, error) = MyDecimal::from_string(decimal.storage_string().as_bytes());
    assert_eq!(error, None);
    let parsed = parsed.with_result_frac(decimal.scale() as i8);
    assert_eq!(direct.to_raw_bytes(), parsed.to_raw_bytes());
    assert_eq!(direct.result_frac(), 7);
    assert_eq!(direct.digits_frac(), 9);
}

/// An integer part wider than the nine-word buffer takes Go `FromString`'s
/// `ErrOverflow` clamp: `digitsInt = 81`, `digitsFrac = 0`, and the digit-fill
/// loop consumes the LOW 81 integer digits (`pkg/types/mydecimal.go:447-453`,
/// `:460-472` at master `d152e4b78d`). The lossy bridge cell must be
/// byte-equal to the `MyDecimal` Go's own `FromString` builds from the same
/// text (Go's parser applies exactly this clamp when it lexes such a
/// literal).
#[test]
fn chunk_bridge_lossy_clamps_integer_overflow_like_go_from_string() {
    for text in [
        "9".repeat(100),
        format!("{}9", "9".repeat(81)),
        format!("1{}.5", "0".repeat(85)),
    ] {
        let value = Decimal::from_literal(&text);
        let lossy = value.to_my_decimal();
        let (go_cell, go_error) = MyDecimal::from_string(text.as_bytes());
        assert_eq!(
            go_error,
            Some(crate::mydecimal::DecimalError::Overflow),
            "{text}"
        );
        assert_eq!(
            lossy.to_raw_bytes(),
            go_cell.to_raw_bytes(),
            "{text}: cell must equal Go's FromString clamp (digitsInt=81, digitsFrac=0)"
        );
    }

    // The sign survives the clamp (a negative datum, not a magnitude).
    let negative = Decimal::from_literal(&format!("-{}", "7".repeat(90)));
    let lossy = negative.to_my_decimal();
    assert_eq!(
        String::from_utf8(lossy.to_string_bytes()).unwrap(),
        format!("-{}", "7".repeat(81))
    );
}

/// Fraction digits beyond the nine-word budget take Go `FromString`'s
/// `ErrTruncated` clamp: `digitsInt` is kept and `digitsFrac` becomes
/// `(9 - wordsInt) * 9`, consuming the LEADING kept fraction digits
/// (`pkg/types/mydecimal.go:447-453`, `:481-493`). `resultFrac` pins the
/// kept fraction (never above the visible scale) so the datum read-back
/// renders Go's `ToString` text instead of dropping the fraction.
#[test]
fn chunk_bridge_lossy_clamps_excess_fraction_like_go_from_string() {
    // 1 integer digit (1 word) -> 8 fraction words = 72 kept digits.
    let fraction = "3".repeat(101);
    let text = format!("2.{fraction}");
    let value = Decimal::from_literal(&text);
    let lossy = value.to_my_decimal();
    let (go_cell, go_error) = MyDecimal::from_string(text.as_bytes());
    assert_eq!(go_error, Some(crate::mydecimal::DecimalError::Truncated));
    assert_eq!(
        lossy.to_raw_bytes(),
        go_cell.to_raw_bytes(),
        "cell must equal Go's FromString clamp (digitsInt=1, digitsFrac=72)"
    );
    assert_eq!(
        String::from_utf8(lossy.to_string_bytes()).unwrap(),
        format!("2.{}", "3".repeat(72)),
        "displayed text must equal Go's ToString of its clamped cell"
    );
    assert_eq!(lossy.result_frac(), 72);
    assert_eq!(
        Decimal::from_my_decimal(&lossy).to_string(),
        format!("2.{}", "3".repeat(72))
    );
}

/// A clamped value whose kept digits are all zero renders `0`: Go master's
/// `FromString` normalizes the sign away when every word is zero
/// (`mydecimal.go:531-542`, `if allZero { d.negative = false }`), and the
/// leading-zero strip collapses the 81-digit buffer.
#[test]
fn chunk_bridge_lossy_zero_clamp_renders_like_go_to_string() {
    // 10^81: integer part needs 82 digits, low 81 kept digits are all zero.
    let value = Decimal::from_literal(&format!("1{}", "0".repeat(81)));
    let lossy = value.to_my_decimal();
    assert_eq!(String::from_utf8(lossy.to_string_bytes()).unwrap(), "0");
    let negative = Decimal::from_literal(&format!("-1{}", "0".repeat(81)));
    let lossy = negative.to_my_decimal();
    let (go_cell, go_error) = MyDecimal::from_string(format!("-1{}", "0".repeat(81)).as_bytes());
    assert_eq!(go_error, Some(crate::mydecimal::DecimalError::Overflow));
    assert_eq!(lossy.to_raw_bytes(), go_cell.to_raw_bytes());
    assert_eq!(String::from_utf8(lossy.to_string_bytes()).unwrap(), "0");
}


#[test]
fn decimal_write_bin_preserves_prefix_and_warning() {
    let value = Decimal::from_literal("-123456789.000000001");
    let mut actual = b"prefix".to_vec();
    let (payload, expected_warning) = value.to_bin(14, 5).unwrap();
    assert_eq!(expected_warning, Some(DecimalError::Truncated));
    let warning = value.write_bin(14, 5, &mut actual).unwrap();
    assert_eq!(warning, expected_warning);
    assert_eq!(&actual[..6], b"prefix");
    assert_eq!(&actual[6..], payload);
    assert_eq!(
        value.write_bin(14, -1, &mut actual),
        Err(DecimalError::BadNumber)
    );
    assert_eq!(&actual[6..], payload);
}

#[test]
fn decimal_from_bin_retains_low_digits_of_an_overwide_partial_word() {
    let (value, consumed, warning) = MyDecimal::from_bin(&[0x8a], 1, 0);
    assert_eq!(consumed, 1);
    assert_eq!(warning, None);
    assert_eq!(value.to_string_bytes(), b"0");
}

/// `work` with Go's `wordBufLen` lowered, as Go's tests do.
fn with_word_buf_len<T>(words: i32, work: impl FnOnce() -> T) -> T {
    let before = WORD_BUF_LEN.replace(words);
    let result = work();
    WORD_BUF_LEN.set(before);
    result
}

/// Parses a signed decimal literal for the codec tests: `from_literal` takes
/// sign-free text (the AST carries negation separately), so strip a leading `-`
/// and negate.
fn parse_signed(input: &str) -> Decimal {
    match input.strip_prefix('-') {
        Some(rest) => Decimal::from_literal(rest).negate(),
        None => Decimal::from_literal(input),
    }
}

fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Byte-exact vectors captured from TiDB's own `MyDecimal.ToBin`
/// (`pkg/types/mydecimal_test.go` `TestToBinFromBin` inputs, plus its illegal
/// precision/frac error cases): the Rust codec must emit the identical
/// memcmp-comparable bytes and the same soft truncation/overflow signal.
#[test]
fn go_to_bin_byte_vectors() {
    type Want = Result<Option<DecimalError>, DecimalError>;
    let ok = Ok(None);
    let trunc = Ok(Some(DecimalError::Truncated));
    let over = Ok(Some(DecimalError::Overflow));
    let bad: Want = Err(DecimalError::BadNumber);
    let cases: &[(&str, i32, i32, &str, Want)] = &[
        ("-10.55", 4, 2, "75c8", ok),
        (
            "0.0123456789012345678912345",
            30,
            25,
            "80000000bc614e35b7bf870087fdd9",
            ok,
        ),
        ("12345", 5, 0, "803039", ok),
        ("12345", 10, 3, "800030390000", ok),
        ("123.45", 10, 3, "8000007b01c2", ok),
        ("-123.45", 20, 10, "7fffffff84e52d8b7fff", ok),
        (".00012345000098765", 15, 14, "800001e23a000062", trunc),
        (".00012345000098765", 22, 20, "800001e23a000f120200", ok),
        (
            ".12345000098765",
            30,
            20,
            "8000000000075bb2903ade57d000",
            ok,
        ),
        (
            "-.000000012345000098765",
            30,
            20,
            "7ffffffffffffffff3eb6fb75db3",
            trunc,
        ),
        (
            "1234500009876.5",
            30,
            5,
            "80000000000004d21dcd8b9400c350",
            ok,
        ),
        ("111111111.11", 10, 2, "80a98ac70b", over),
        ("000000000.01", 7, 3, "8000000a", ok),
        ("123.4", 10, 2, "8000007b28", ok),
        ("1000", 3, 0, "8000", over),
        ("0.1", 1, 1, "81", ok),
        ("0.100", 1, 1, "81", trunc),
        ("0.1000", 1, 1, "81", trunc),
        ("0.10000", 1, 1, "81", trunc),
        ("0.100000", 1, 1, "81", trunc),
        ("0.1000000", 1, 1, "81", trunc),
        ("0.10", 1, 1, "81", trunc),
        (
            "0000000000000000000000000000000000000000000.000000000000123000000000000000",
            15,
            15,
            "8000000000007b",
            trunc,
        ),
        (
            "00000000000000000000000000000.00000000000012300",
            15,
            15,
            "8000000000007b",
            trunc,
        ),
        (
            "0000000000000000000000000000000000000000000.0000000000001234000000000000000",
            16,
            16,
            "80000000000004d2",
            trunc,
        ),
        (
            "00000000000000000000000000000.000000000000123400",
            16,
            16,
            "80000000000004d2",
            trunc,
        ),
        ("0.1", 2, 2, "8a", ok),
        ("0.10", 3, 3, "8064", ok),
        ("0.1", 3, 1, "8001", ok),
        (
            "0.0000000000001234",
            32,
            17,
            "800000000000000000000000003034",
            ok,
        ),
        ("0.0000000000001234", 20, 20, "800000000001e20800", ok),
        ("1", 82, 1, "", bad),
        ("1", -1, 1, "", bad),
        ("1", 10, 31, "", bad),
        ("1", 10, -1, "", bad),
    ];
    for (input, precision, frac, hex, want) in cases {
        let got = parse_signed(input).to_bin(*precision, *frac);
        match want {
            Ok(expected_warning) => {
                let (bytes, warning) = got
                    .unwrap_or_else(|e| panic!("{input} to_bin({precision},{frac}) failed: {e:?}"));
                assert_eq!(
                    to_hex(&bytes),
                    *hex,
                    "{input} to_bin({precision},{frac}) bytes"
                );
                assert_eq!(
                    warning, *expected_warning,
                    "{input} to_bin({precision},{frac}) warning"
                );
            }
            Err(expected) => {
                assert_eq!(
                    got.map(|(b, w)| (to_hex(&b), w)),
                    Err(*expected),
                    "{input} to_bin({precision},{frac}) should be a hard error"
                );
            }
        }
    }
}

/// `DecimalBinSize` vectors from TiDB `TestDecimalBinSize`.
#[test]
fn test_decimal_bin_size() {
    assert_eq!(decimal_bin_size(3, 1), Ok(2));
    assert_eq!(decimal_bin_size(-1, 0), Err(DecimalError::BadNumber));
    assert_eq!(decimal_bin_size(3, 5), Err(DecimalError::BadNumber));
}

/// The complete `TestToBinFromBin` round trip from TiDB
/// `pkg/types/mydecimal_test.go`: `FromString -> ToBin -> FromBin -> ToString`
/// must reproduce Go's exact rendered output (and `ToBin`'s soft
/// truncation/overflow), and `FromBin` must not error on any of these.
#[test]
fn test_to_bin_from_bin() {
    let none = None;
    let trunc = Some(DecimalError::Truncated);
    let over = Some(DecimalError::Overflow);
    // (input, precision, frac, rendered output, ToBin warning)
    let cases: &[(&str, i32, i32, &str, Option<DecimalError>)] = &[
        ("-10.55", 4, 2, "-10.55", none),
        (
            "0.0123456789012345678912345",
            30,
            25,
            "0.0123456789012345678912345",
            none,
        ),
        ("12345", 5, 0, "12345", none),
        ("12345", 10, 3, "12345.000", none),
        ("123.45", 10, 3, "123.450", none),
        ("-123.45", 20, 10, "-123.4500000000", none),
        (".00012345000098765", 15, 14, "0.00012345000098", trunc),
        (".00012345000098765", 22, 20, "0.00012345000098765000", none),
        (".12345000098765", 30, 20, "0.12345000098765000000", none),
        (
            "-.000000012345000098765",
            30,
            20,
            "-0.00000001234500009876",
            trunc,
        ),
        ("1234500009876.5", 30, 5, "1234500009876.50000", none),
        ("111111111.11", 10, 2, "11111111.11", over),
        ("000000000.01", 7, 3, "0.010", none),
        ("123.4", 10, 2, "123.40", none),
        ("1000", 3, 0, "0", over),
        ("0.1", 1, 1, "0.1", none),
        ("0.100", 1, 1, "0.1", trunc),
        ("0.1000", 1, 1, "0.1", trunc),
        ("0.10000", 1, 1, "0.1", trunc),
        ("0.100000", 1, 1, "0.1", trunc),
        ("0.1000000", 1, 1, "0.1", trunc),
        ("0.10", 1, 1, "0.1", trunc),
        (
            "0000000000000000000000000000000000000000000.000000000000123000000000000000",
            15,
            15,
            "0.000000000000123",
            trunc,
        ),
        (
            "00000000000000000000000000000.00000000000012300",
            15,
            15,
            "0.000000000000123",
            trunc,
        ),
        (
            "0000000000000000000000000000000000000000000.0000000000001234000000000000000",
            16,
            16,
            "0.0000000000001234",
            trunc,
        ),
        (
            "00000000000000000000000000000.000000000000123400",
            16,
            16,
            "0.0000000000001234",
            trunc,
        ),
        ("0.1", 2, 2, "0.10", none),
        ("0.10", 3, 3, "0.100", none),
        ("0.1", 3, 1, "0.1", none),
        ("0.0000000000001234", 32, 17, "0.00000000000012340", none),
        ("0.0000000000001234", 20, 20, "0.00000000000012340000", none),
    ];
    for (input, precision, frac, output, tobin_warn) in cases {
        let (bytes, warn) = parse_signed(input)
            .to_bin(*precision, *frac)
            .unwrap_or_else(|e| panic!("{input} to_bin({precision},{frac}) failed: {e:?}"));
        assert_eq!(
            warn, *tobin_warn,
            "{input} to_bin({precision},{frac}) warning"
        );
        let (decoded, _bin_size, from_warn) = MyDecimal::from_bin(&bytes, *precision, *frac);
        let decoded = Decimal::from(decoded);
        assert_eq!(from_warn, None, "{input} from_bin should not warn");
        assert_eq!(
            decoded.to_string(),
            *output,
            "{input} round-trip render at ({precision},{frac})"
        );
    }

    // TestToBinFromBin errTests: FromBin at illegal precision/frac. The bytes
    // come from ToBin(1,0) of zero; only the FromBin disposition is asserted.
    let (zero_bytes, _) = Decimal::from_literal("0").to_bin(1, 0).unwrap();
    assert!(
        matches!(MyDecimal::from_bin(&zero_bytes, 82, 1), (_, _, Some(DecimalError::Truncated))),
        "from_bin(_, 82, 1) should soft-truncate"
    );
    for (prec, frac) in [(-1, 1), (10, 31), (10, -1)] {
        assert_eq!(
            MyDecimal::from_bin(&zero_bytes, prec, frac),
            (MyDecimal::default(), 0, Some(DecimalError::BadNumber)),
            "from_bin(_, {prec}, {frac}) should be a hard error"
        );
    }
}

/// TiDB `TestRoundWithHalfEven` (which actually passes `ModeHalfUp` — round
/// half away from zero) from `pkg/types/mydecimal_test.go`. Exercises
/// `round_to_scale` across positive, zero, and negative scales, including full
/// carry propagation (`999999999` at scale -9 grows to `1000000000`).
#[test]
fn test_round_with_half_even() {
    let cases: &[(&str, i32, &str)] = &[
        ("123456789.987654321", 1, "123456790.0"),
        ("15.1", 0, "15"),
        ("15.5", 0, "16"),
        ("15.9", 0, "16"),
        ("-15.1", 0, "-15"),
        ("-15.5", 0, "-16"),
        ("-15.9", 0, "-16"),
        ("15.1", 1, "15.1"),
        ("-15.1", 1, "-15.1"),
        ("15.17", 1, "15.2"),
        ("15.4", -1, "20"),
        ("-15.4", -1, "-20"),
        ("5.4", -1, "10"),
        (".999", 0, "1"),
        ("999999999", -9, "1000000000"),
    ];
    for (input, scale, output) in cases {
        assert_eq!(
            parse_signed(input).round_to_scale(*scale).to_string(),
            *output,
            "round_to_scale({scale}) of {input}"
        );
    }
}

/// TiDB `TestRoundWithTruncate` (`ModeTruncate`) from
/// `pkg/types/mydecimal_test.go`. Exercises `truncate_to_scale` across positive,
/// zero, and negative scales.
#[test]
fn test_round_with_truncate() {
    let cases: &[(&str, i32, &str)] = &[
        ("123456789.987654321", 1, "123456789.9"),
        ("15.1", 0, "15"),
        ("15.5", 0, "15"),
        ("15.9", 0, "15"),
        ("-15.1", 0, "-15"),
        ("-15.5", 0, "-15"),
        ("-15.9", 0, "-15"),
        ("15.1", 1, "15.1"),
        ("-15.1", 1, "-15.1"),
        ("15.17", 1, "15.1"),
        ("15.4", -1, "10"),
        ("-15.4", -1, "-10"),
        ("5.4", -1, "0"),
        (".999", 0, "0"),
        ("999999999", -9, "0"),
    ];
    for (input, scale, output) in cases {
        assert_eq!(
            parse_signed(input).round(*scale, RoundMode::Truncate).0.to_string(),
            *output,
            "round({scale}, Truncate) of {input}"
        );
    }
}

/// Exact port of TiDB `TestRoundWithCeil`. The source's current
/// `ModeCeiling` behavior rounds discarded magnitude away from zero, including
/// the documented negative-value bug; transcreation preserves that behavior.
#[test]
fn test_round_with_ceil() {
    let cases: &[(&str, i32, &str)] = &[
        ("123456789.987654321", 1, "123456790.0"),
        ("15.1", 0, "16"),
        ("15.5", 0, "16"),
        ("15.9", 0, "16"),
        ("-15.1", 0, "-16"),
        ("-15.5", 0, "-16"),
        ("-15.9", 0, "-16"),
        ("15.1", 1, "15.1"),
        ("-15.1", 1, "-15.1"),
        ("15.17", 1, "15.2"),
        ("15.4", -1, "20"),
        ("-15.4", -1, "-20"),
        ("5.4", -1, "10"),
        (".999", 0, "1"),
        ("999999999", -9, "1000000000"),
    ];
    for (input, scale, output) in cases {
        assert_eq!(
            parse_signed(input)
                .round(*scale, RoundMode::Ceiling)
                .0
                .to_string(),
            *output,
            "round_ceiling_to_scale({scale}) of {input}"
        );
    }
}

/// Go's non-word-aligned `ModeCeiling` branch inspects only the first
/// discarded digit. A later non-zero tail therefore does not resurrect
/// `1.0001` when rounding to one fractional digit.
#[test]
fn decimal_round_ceiling_uses_one_digit_for_non_word_aligned_scale() {
    assert_eq!(
        parse_signed("1.0001").round(1, RoundMode::Ceiling)
                .0.to_string(),
        "1.0"
    );
    assert_eq!(
        parse_signed("1.0001").round(3, RoundMode::Ceiling)
                .0.to_string(),
        "1.001"
    );
    // A word-aligned cut still scans the complete discarded fraction, as Go
    // does in its separate branch.
    assert_eq!(
        parse_signed("1.000000001")
            .round(0, RoundMode::Ceiling)
                .0
            .to_string(),
        "2"
    );
}

/// Go's `ModeCeiling` looks at the first discarded digit only when the scale
/// is inside a word, which its source marks as a TODO.
#[test]
fn test_my_decimal_round_ceiling() {
    for (input, expected) in [("1.0001", "1.001"), ("-1.0001", "-1.001"), ("1.00001", "1.000")] {
        let (decimal, error) = MyDecimal::from_string(input.as_bytes());
        assert!(error.is_none(), "{input} parses");
        let mut rounded = MyDecimal::default();
        assert_eq!(
            decimal.round(&mut rounded, 3, RoundMode::Ceiling),
            None,
            "{input} rounds without a warning"
        );
        assert_eq!(
            String::from_utf8(rounded.to_string_bytes()).unwrap(),
            expected,
            "{input}"
        );
    }
}

/// Exact TiDB `TestMulMyDecimal`, including the fixed nine-word buffer's
/// truncation and overflow outcomes.
#[test]
fn test_mul_my_decimal() {
    let cases: &[(&str, &str, &str, Option<DecimalError>)] = &[
        ("12", "10", "120", None),
        ("-123.456", "98765.4321", "-12193185.1853376", None),
        (
            "-123456000000",
            "98765432100000",
            "-12193185185337600000000000",
            None,
        ),
        ("123456", "987654321", "121931851853376", None),
        ("123456", "9876543210", "1219318518533760", None),
        ("123", "0.01", "1.23", None),
        ("123", "0", "0", None),
        (
            "-0.0000000000000000000000000000000000000000000000000017382578996420603",
            "-13890436710184412000000000000000000000000000000000000000000000000000000000000",
            "0.000000000000000000000000000000",
            Some(DecimalError::Truncated),
        ),
        (
            "1000000000000000000000000000000000000000000000000000000000000",
            "1000000000000000000000000000000000000000000000000000000000000",
            "0",
            Some(DecimalError::Overflow),
        ),
        (
            "-1000000000000000000000000000000000000000000000000000000000000",
            "1000000000000000000000000000000000000000000000000000000000000",
            "-0",
            Some(DecimalError::Overflow),
        ),
        (
            "0.5999991229316",
            "0.918755041726043",
            "0.5512522192246113614062276588",
            None,
        ),
        (
            "0.5999991229317",
            "0.918755041726042",
            "0.5512522192247026369112773314",
            None,
        ),
        ("0.000", "-1", "0.000", None),
    ];
    for (a, b, product, warning) in cases {
        let (actual, actual_warning) = parse_signed(a).decimal_mul(&parse_signed(b));
        assert_eq!(actual_warning, *warning, "{a} * {b} warning");
        assert_eq!(actual.to_string(), *product, "{a} * {b}");
    }
}

/// Go's `DecimalMul` assigns the result sign before returning `ErrOverflow`,
/// so an overflowing product of opposite-signed operands renders as `-0`.
#[test]
fn decimal_mul_overflow_preserves_negative_zero() {
    let magnitude = "1".to_owned() + &"0".repeat(60);
    let (value, warning) = Decimal::from_literal(&format!("-{magnitude}"))
        .decimal_mul(&Decimal::from_literal(&magnitude));
    assert_eq!(warning, Some(DecimalError::Overflow));
    assert_eq!(value.to_string(), "-0");
    assert!(value.is_negative());
}

/// Exact source `TestShiftMyDecimal`, including the temporary two-word buffer
/// cases that distinguish truncation from overflow.
#[test]
fn test_shift_my_decimal() {
    for (input, shift, output) in [
        ("123.123", 1, "1231.23"),
        ("123457189.123123456789000", 1, "1234571891.23123456789"),
        ("123457189.123123456789000", 8, "12345718912312345.6789"),
        ("123457189.123123456789000", 9, "123457189123123456.789"),
        ("123457189.123123456789000", 10, "1234571891231234567.89"),
        (
            "123457189.123123456789000",
            17,
            "12345718912312345678900000",
        ),
        (
            "123457189.123123456789000",
            18,
            "123457189123123456789000000",
        ),
        (
            "123457189.123123456789000",
            19,
            "1234571891231234567890000000",
        ),
        (
            "123457189.123123456789000",
            26,
            "12345718912312345678900000000000000",
        ),
        (
            "123457189.123123456789000",
            27,
            "123457189123123456789000000000000000",
        ),
        (
            "123457189.123123456789000",
            28,
            "1234571891231234567890000000000000000",
        ),
        ("123", 1, "1230"),
        ("123", 10, "1230000000000"),
        (".123", 1, "1.23"),
        (".123", 10, "1230000000"),
        (".123", 14, "12300000000000"),
        ("000.000", 1000, "0"),
        ("123.123", -1, "12.3123"),
        (
            "123987654321.123456789000",
            -14,
            "0.00123987654321123456789",
        ),
    ] {
        let decimal = Decimal::from_literal(input);
        let (shifted, warning) = decimal.shift(shift);
        assert_eq!(warning, None, "{input} shift {shift}");
        assert_eq!(shifted.storage_string(), output, "{input} shift {shift}");
    }
    let decimal = Decimal::from_int(1);
    let (shifted, warning) = decimal.shift(1000);
    assert_eq!(warning, Some(DecimalError::Overflow));
    assert_eq!(shifted, decimal);

    for (input, shift, output, warning) in [
        ("123.123", -2, "1.23123", None),
        ("123.123", -15, "0.000000000000123123", None),
        (
            "123.123",
            -16,
            "0.000000000000012312",
            Some(DecimalError::Truncated),
        ),
        (
            "123.123",
            -20,
            "0.000000000000000001",
            Some(DecimalError::Truncated),
        ),
        ("123.123", -21, "0", Some(DecimalError::Truncated)),
        (".000000000123", 27, "123000000000000000", None),
        (
            ".000000000123",
            28,
            "0.000000000123",
            Some(DecimalError::Overflow),
        ),
        (
            "123456789.987654321",
            -1,
            "12345678.998765432",
            Some(DecimalError::Truncated),
        ),
        (
            "123456789.987654321",
            -8,
            "1.234567900",
            Some(DecimalError::Truncated),
        ),
        ("123456789.987654321", -9, "0.123456789987654321", None),
        (
            "123456789.987654321",
            1,
            "1234567900",
            Some(DecimalError::Truncated),
        ),
        ("123456789.987654321", 9, "123456789987654321", None),
        (
            "123456789.987654321",
            10,
            "123456789.987654321",
            Some(DecimalError::Overflow),
        ),
    ] {
        let decimal = Decimal::from_literal(input);
        let (shifted, actual_warning) = with_word_buf_len(2, || decimal.shift(shift));
        assert_eq!(actual_warning, warning, "{input} shift {shift}");
        assert_eq!(shifted.storage_string(), output, "{input} shift {shift}");
    }
}

/// Go continues after a clamped exponent parse so the exponent bound selects
/// overflow/truncation instead of leaking the intermediate bad-number error.
#[test]
fn parse_mysql_clamped_exponent_keeps_go_error_precedence() {
    let (positive, positive_error) = Decimal::from_string("1e9223372036854775808");
    assert_eq!(positive.to_string(), "9".repeat(81));
    assert_eq!(positive_error, Some(DecimalError::Overflow));

    let (negative, negative_error) = Decimal::from_string("1e-9223372036854775809");
    assert_eq!(negative.to_string(), "0");
    assert_eq!(negative_error, Some(DecimalError::Truncated));
}

/// Go discards a rounding carry when every original digit was shifted out of
/// the fixed nine-word decimal buffer.
#[test]
fn parse_mysql_shift_discards_carry_after_fraction_exhaustion() {
    let (value, error) = Decimal::from_string("9e-82");
    assert_eq!(value.to_string(), "0");
    assert_eq!(error, Some(DecimalError::Truncated));
}

#[test]
fn from_f64_uses_go_shortest_exponent_format() {
    let tiny = Decimal::from_f64(1e-73).expect("finite decimal");
    assert_eq!(tiny.to_string(), format!("0.{}1", "0".repeat(72)));

    let wide = Decimal::from_f64(1e81).expect("finite decimal");
    assert_eq!(wide.to_string(), "9".repeat(81));
}

/// Exact source `TestFromStringMyDecimal`, including exponent best-effort
/// parsing and the test-only one-word buffer.
#[test]
fn test_from_string_my_decimal() {
    for (input, output, error) in [
        ("12345", "12345", None),
        ("12345.", "12345", None),
        (
            "123.45.",
            "123.45",
            Some(DecimalError::Truncated),
        ),
        (
            "-123.45.",
            "-123.45",
            Some(DecimalError::Truncated),
        ),
        (".00012345000098765", "0.00012345000098765", None),
        (".12345000098765", "0.12345000098765", None),
        (
            "-.000000012345000098765",
            "-0.000000012345000098765",
            None,
        ),
        ("1234500009876.5", "1234500009876.5", None),
        ("123E5", "12300000", None),
        ("123E-2", "1.23", None),
        (
            "1e1073741823",
            "999999999999999999999999999999999999999999999999999999999999999999999999999999999",
            Some(DecimalError::Overflow),
        ),
        (
            "-1e1073741823",
            "-999999999999999999999999999999999999999999999999999999999999999999999999999999999",
            Some(DecimalError::Overflow),
        ),
        (
            "1e18446744073709551620",
            "0",
            Some(DecimalError::BadNumber),
        ),
        ("1e", "1", Some(DecimalError::Truncated)),
        ("1e001", "10", None),
        ("1e00", "1", None),
        ("1eabc", "1", Some(DecimalError::Truncated)),
        ("1e 1dddd ", "10", Some(DecimalError::Truncated)),
        ("1e - 1", "1", Some(DecimalError::Truncated)),
        ("1e -1", "0.1", None),
        (
            "0.00000000000000000000000000000000000000000000000000000000000000000000000000000000000000000",
            "0.000000000000000000000000000000000000000000000000000000000000000000000000",
            Some(DecimalError::Truncated),
        ),
        ("1asf", "1", Some(DecimalError::Truncated)),
        ("1.1.1.1.1", "1.1", Some(DecimalError::Truncated)),
        ("1  1", "1", Some(DecimalError::Truncated)),
        ("1  ", "1", None),
    ] {
        let (decimal, actual_error) = Decimal::from_string(input);
        assert_eq!(actual_error, error, "{input}");
        assert_eq!(decimal.to_string(), output, "{input}");
    }

    for (input, output, error) in [
        (
            "123450000098765",
            "98765",
            Some(DecimalError::Overflow),
        ),
        (
            "123450.000098765",
            "123450",
            Some(DecimalError::Truncated),
        ),
    ] {
        let (decimal, actual_error) = with_word_buf_len(1, || Decimal::from_string(input));
        assert_eq!(actual_error, error, "{input}");
        assert_eq!(decimal.to_string(), output, "{input}");
    }
}

/// Complete source `TestAddMyDecimal` row set.
#[test]
fn test_add_my_decimal() {
    for (left, right, output) in [
        (".00012345000098765", "123.45", "123.45012345000098765"),
        (".1", ".45", "0.55"),
        (
            "1234500009876.5",
            ".00012345000098765",
            "1234500009876.50012345000098765",
        ),
        ("9999909999999.5", ".555", "9999910000000.055"),
        ("99999999", "1", "100000000"),
        ("989999999", "1", "990000000"),
        ("999999999", "1", "1000000000"),
        ("12345", "123.45", "12468.45"),
        ("-12345", "-123.45", "-12468.45"),
        ("-12345", "123.45", "-12221.55"),
        ("12345", "-123.45", "12221.55"),
        ("123.45", "-12345", "-12221.55"),
        ("-123.45", "12345", "12221.55"),
        ("5", "-6.0", "-1.0"),
        ("-1234.1234", "1234.1234", "0.0000"),
    ] {
        let (actual, warning) = parse_signed(left).decimal_add(&parse_signed(right));
        assert_eq!(warning, None, "{left} + {right}");
        assert_eq!(actual.to_string(), output, "{left} + {right}");
    }
    let large_left = format!("2{}", "1".repeat(71));
    let large_right = "8".repeat(81);
    let large_output = format!("8888888890{}", "9".repeat(71));
    let (actual, warning) =
        Decimal::from_literal(&large_left).decimal_add(&Decimal::from_literal(&large_right));
    assert_eq!(warning, None);
    assert_eq!(actual.to_string(), large_output);
}

/// Go `doAdd` checks the leading base-1e9 word before adding the remaining
/// words. A full `999999999` leading word therefore reports overflow even when
/// the exact 81-digit result would still fit in the nine-word buffer.
#[test]
fn add_overflow_uses_go_leading_word_heuristic() {
    let left = format!("999999999{}", "0".repeat(72));
    let (actual, warning) = Decimal::from_literal(&left).decimal_add(&Decimal::from_int(1));

    assert_eq!(warning, Some(DecimalError::Overflow));
    assert_eq!(actual.to_string(), "9".repeat(81));

    // Opposite-sign DecimalAdd takes Go's doSub path, so the same leading
    // word must not spuriously trigger the add-only overflow precheck.
    let (actual, warning) =
        Decimal::from_literal(&format!("-{left}")).decimal_add(&Decimal::from_int(1));
    assert_eq!(warning, None);
    assert_eq!(actual.to_string(), format!("-999999998{}", "9".repeat(72)));
}

/// Operands with different storage scales stay on the integer fast path.
/// Go's `doAdd`/`doSub` align fractional word counts before adding; the
/// Rust fast path aligns by an exact power-of-ten scale-up, the same
/// zero-padding the digit-string path performs. Without it `1 - l_discount`
/// (a scale-0 integer against a DECIMAL(15,2) column) went through the
/// string path with several heap allocations per row.
#[test]
fn add_and_sub_align_storage_scales_on_the_fast_path() {
    let cases = [
        ("1", "0.05", "0.95", "1.05"),
        ("0.05", "1", "-0.95", "1.05"),
        ("12.5", "0.375", "12.125", "12.875"),
        ("-1", "0.999", "-1.999", "-0.001"),
        ("100", "0.001", "99.999", "100.001"),
        ("0.5", "0.5", "0.0", "1.0"),
        ("-0.25", "-1", "0.75", "-1.25"),
    ];
    for (left, right, difference, sum) in cases {
        let left = Decimal::from_literal(left);
        let right = Decimal::from_literal(right);
        let (actual_sub, warning) = left.decimal_sub(&right);
        assert_eq!(warning, None);
        assert_eq!(actual_sub.to_string(), difference, "{left} - {right}");
        let (actual_add, warning) = left.decimal_add(&right);
        assert_eq!(warning, None);
        assert_eq!(actual_add.to_string(), sum, "{left} + {right}");
    }
    // A coefficient that does not fit the integer path falls through to the
    // digit-string path and still produces the exact result.
    let wide = Decimal::from_literal(&format!("{}.5", "9".repeat(40)));
    let (actual, warning) = wide.decimal_add(&Decimal::from_literal("0.25"));
    assert_eq!(warning, None);
    assert_eq!(actual.to_string(), format!("{}.75", "9".repeat(40)));
}

/// Complete source `TestSubMyDecimal` row set.
#[test]
fn test_sub_my_decimal() {
    for (left, right, output) in [
        (".00012345000098765", "123.45", "-123.44987654999901235"),
        (
            "1234500009876.5",
            ".00012345000098765",
            "1234500009876.49987654999901235",
        ),
        ("9999900000000.5", ".555", "9999899999999.945"),
        ("1111.5551", "1111.555", "0.0001"),
        (".555", ".555", "0.000"),
        ("10000000", "1", "9999999"),
        ("1000001000", ".1", "1000000999.9"),
        ("1000000000", ".1", "999999999.9"),
        ("12345", "123.45", "12221.55"),
        ("-12345", "-123.45", "-12221.55"),
        ("123.45", "12345", "-12221.55"),
        ("-123.45", "-12345", "12221.55"),
        ("-12345", "123.45", "-12468.45"),
        ("12345", "-123.45", "12468.45"),
        ("12.12", "12.12", "0.00"),
    ] {
        let (actual, warning) = parse_signed(left).decimal_sub(&parse_signed(right));
        assert_eq!(warning, None, "{left} - {right}");
        assert_eq!(actual.to_string(), output, "{left} - {right}");
    }
}

/// Complete source `TestDivModMyDecimal` division, modulo, and scale rows.
#[test]
fn test_div_mod_my_decimal() {
    for (left, right, output) in [
        ("120", "10", "12.000000000"),
        ("123", "0.01", "12300.000000000"),
        ("120", "100000000000.00000", "0.000000001200000000"),
        ("-12193185.1853376", "98765.4321", "-123.456000000000000000"),
        ("121931851853376", "987654321", "123456.000000000"),
        ("0", "987", "0.00000"),
        ("1", "3", "0.333333333"),
        ("1.000000000000", "3", "0.333333333333333333"),
        ("1", "1", "1.000000000"),
        (
            "0.0123456789012345678912345",
            "9999999999",
            "0.000000000001234567890246913578148141",
        ),
        ("10.333000000", "12.34500", "0.837019036046982584042122316"),
        ("10.000000000060", "2", "5.000000000030000000"),
        ("51", "0.003430", "14868.804664723032069970"),
    ] {
        let actual = parse_signed(left)
            .decimal_div(&parse_signed(right), 5)
            .unwrap()
            .0;
        assert_eq!(actual.storage_string(), output, "{left} / {right}");
    }
    for numerator in [123, 0] {
        assert!(Decimal::from_int(numerator)
            .decimal_div(&Decimal::from_int(0), 5)
            .is_none());
    }

    for (left, right, output) in [
        ("1", "1", "1.0000"),
        ("1.00", "1", "1.000000"),
        ("1", "1.000", "1.0000"),
        ("2", "3", "0.6667"),
        ("51", "0.003430", "14868.8047"),
        ("0.000", "0.1", "0.0000000"),
    ] {
        let actual = parse_signed(left)
            .decimal_div(&parse_signed(right), 4)
            .unwrap()
            .0;
        assert_eq!(actual.to_string(), output, "{left} / {right}");
    }

    for (left, right, output) in [
        ("234", "10", "4"),
        ("234.567", "10.555", "2.357"),
        ("-234.567", "10.555", "-2.357"),
        ("234.567", "-10.555", "2.357"),
        ("99999999999999999999999999999999999999", "3", "0"),
        ("51", "0.003430", "0.002760"),
        ("0.0000000001", "1.0", "0.0000000001"),
        ("0.000", "0.1", "0.000"),
        ("1", "2.0", "1.0"),
        ("1.0", "2", "1.0"),
        ("2.23", "3", "2.23"),
    ] {
        let actual = parse_signed(left).decimal_mod(&parse_signed(right)).unwrap().0;
        assert_eq!(actual.to_string(), output, "{left} % {right}");
    }
}

/// Go's `DecimalDiv` clamps a quotient that needs more than the nine-word
/// decimal buffer and returns `ErrTruncated` alongside the retained value.
#[test]
fn decimal_division_clamps_fractional_words_at_the_codec_boundary() {
    let left = parse_signed("10000000000000000000.000000000000000000000000000000");
    let right = parse_signed("3.000000000000000000000000000000");
    let (value, warning) = left
        .decimal_div(&right, 4)
        .expect("nonzero divisor");
    assert_eq!(warning, Some(DecimalError::Truncated));
    let storage = value.storage_string();
    let (_, fraction) = storage
        .split_once('.')
        .expect("division keeps a fractional part");
    assert_eq!(fraction.len(), 54);
}

#[test]
fn decimal_division_caps_display_scale_when_fraction_words_run_out() {
    let left = parse_signed("94988407983821399442082961701976516120036455.8229349506262");
    let right = parse_signed("-0.0000000000000000000000000074");
    let (value, warning) = left.decimal_div(&right, 4).unwrap();
    assert_eq!(warning, Some(DecimalError::Truncated));
    assert_eq!(
        value.to_string(),
        "-12836271349165053978659859689456285962167088624720939273810810810810810.810810810"
    );
    assert_eq!(value.storage_scale(), 9);
}

#[test]
fn integer_division_fast_path_matches_decimal_long_division() {
    for (left, right, increment, expected) in [
        ("7", "3", 4, "2.3333"),
        ("-7", "3", 4, "-2.3333"),
        ("7", "-3", 4, "-2.3333"),
        ("123.45", "3", 4, "41.150000"),
        ("123456789", "37", 9, "3336669.972972972"),
        ("18446744073709551615", "7", 4, "2635249153387078802.1429"),
    ] {
        let lhs = parse_signed(left);
        let rhs = parse_signed(right);
        let fast = lhs.decimal_div(&rhs, increment).unwrap().0;
        assert_eq!(fast.to_string(), expected, "{left} / {right}");
    }
}

#[test]
fn fixed_scale_add_fast_path_preserves_sign_and_scale() {
    for (left, right, expected) in [
        ("12.34", "5.66", "18.00"),
        ("12.34", "-5.66", "6.68"),
        ("-12.34", "5.66", "-6.68"),
        ("-12.34", "-5.66", "-18.00"),
    ] {
        assert_eq!(
            Decimal::from_literal(left)
                .add(&Decimal::from_literal(right))
                .to_string(),
            expected,
            "{left} + {right}"
        );
    }
}

#[test]
fn fixed_scale_mul_fast_path_preserves_sign_and_scale() {
    for (left, right, expected) in [
        ("12.34", "5.66", "69.8444"),
        ("12.34", "-5.66", "-69.8444"),
        ("-12.34", "5.66", "-69.8444"),
        ("-12.34", "-5.66", "69.8444"),
    ] {
        let (value, warning) = Decimal::from_literal(left).decimal_mul(&Decimal::from_literal(right));
        assert_eq!(warning, None, "{left} * {right}");
        assert_eq!(value.to_string(), expected, "{left} * {right}");
    }
}

/// Go `pkg/types/mydecimal_test.go::TestReset` reuses an already-populated
/// output buffer for a second addition and requires the old digits to be
/// completely replaced. Rust returns an owned value instead of accepting an
/// output buffer, so the equivalent contract is that consecutive additions
/// remain independent and the second result equals a fresh calculation.
#[test]
fn test_reset() {
    let (first, first_warning) =
        parse_signed("38520.130741106671").decimal_add(&parse_signed("9863.944799797851"));
    assert_eq!(first_warning, None);
    assert_eq!(first.to_string(), "48384.075540904522");

    let left = parse_signed("121519.080207244");
    let right = parse_signed("54982.444519146");
    let (fresh, fresh_warning) = left.decimal_add(&right);
    assert_eq!(fresh_warning, None);
    assert_eq!(fresh.to_string(), "176501.524726390");

    let (replacement, replacement_warning) = left.decimal_add(&right);
    assert_eq!(replacement_warning, None);
    assert_eq!(replacement, fresh);
    assert_ne!(replacement, first);
}

/// Complete source `TestToFloat` input table. Rust and Go both require the
/// nearest IEEE-754 binary64 value, so numeric equality is the contract.
#[test]
fn test_to_float() {
    for (input, expected) in [
        ("12345", "12345"),
        ("123.45", "123.45"),
        ("-123.45", "-123.45"),
        ("0.00012345000098765", "0.00012345000098765"),
        ("1234500009876.5", "1234500009876.5"),
        ("1e39", "1e39"),
        ("1e-39", "1e-39"),
        ("1e00", "1"),
        ("1e001", "10"),
        ("-9223372036854775807", "-9223372036854775807"),
        ("-9223372036854775808", "-9223372036854775808"),
        ("18446744073709551615", "18446744073709551615"),
        ("123456789.987654321", "123456789.987654321"),
        ("1", "1"),
        ("+1", "1"),
        ("1e23", "1e+23"),
        ("1E23", "1e+23"),
        ("100000000000000000000000", "1e+23"),
        ("123456700", "1.234567e+08"),
        ("99999999999999974834176", "9.999999999999997e+22"),
        ("100000000000000000000001", "1.0000000000000001e+23"),
        ("100000000000000008388608", "1.0000000000000001e+23"),
        ("100000000000000016777215", "1.0000000000000001e+23"),
        ("100000000000000016777216", "1.0000000000000003e+23"),
        ("-1", "-1"),
        ("-0.1", "-0.1"),
        ("-0", "-0"),
        ("1e-20", "1e-20"),
        ("625e-3", "0.625"),
        ("0", "0"),
        ("22.222222222222222", "22.22222222222222"),
        (
            "1.00000000000000011102230246251565404236316680908203125",
            "1",
        ),
        (
            "1.00000000000000011102230246251565404236316680908203124",
            "1",
        ),
        (
            "1.00000000000000011102230246251565404236316680908203126",
            "1.0000000000000002",
        ),
        (
            "1.00000000000000033306690738754696212708950042724609375",
            "1.0000000000000004",
        ),
        ("1090544144181609348671888949248", "1.0905441441816093e+30"),
        ("1090544144181609348835077142190", "1.0905441441816094e+30"),
    ] {
        let (decimal, error) = Decimal::from_string(input);
        assert_eq!(error, None, "{input}");
        assert_eq!(
            decimal.to_f64(),
            expected.parse::<f64>().unwrap(),
            "{input}"
        );
    }
}

#[test]
fn source_from_parquet_array_two_complement_and_scale() {
    let mut positive = [0x04, 0xd2];
    let (decimal, warning) = MyDecimal::from_parquet_array(&mut positive, 2);
    assert_eq!(warning, None);
    assert_eq!(Decimal::from(decimal).to_string(), "12.34");

    let mut negative = [0xfb, 0x2e];
    let (decimal, warning) = MyDecimal::from_parquet_array(&mut negative, 2);
    assert_eq!(warning, None);
    assert_eq!(Decimal::from(decimal).to_string(), "-12.34");

    let mut integer = [0x04, 0xd2];
    let (decimal, warning) = MyDecimal::from_parquet_array(&mut integer, -2);
    assert_eq!(warning, None);
    assert_eq!(Decimal::from(decimal).to_string(), "123400");
}

/// Go normalizes the sign of a ZERO away on every value-producing path, so
/// `-0` and `0` are the same object with the same bytes and compare equal.
///
/// The audit hypothesis was the opposite -- that Go's explicit `negative bool`
/// makes `-0.0` and `0.0` byte-distinct, which would be a corruption-tier
/// divergence from this crate's structurally-unsigned zero. Measured against
/// `pkg/types` in this tree, it is not: `FromString` ends with
/// `if allZero { d.negative = false }`, `DecimalNeg` returns early on
/// `IsZero()` without flipping, and every arithmetic/rounding result that
/// reaches zero clears the flag itself. Verbatim capture, where `ToBin` is
/// taken at the value's own `PrecisionAndFrac()`:
///
/// ```text
/// FromString(-0)          String="0"     IsNeg=false prec=1 frac=0 ToBin=80
/// FromString(0)           String="0"     IsNeg=false prec=1 frac=0 ToBin=80
/// FromString(-0.0)        String="0.0"   IsNeg=false prec=1 frac=1 ToBin=80
/// FromString(-0.00)       String="0.00"  IsNeg=false prec=2 frac=2 ToBin=80
/// FromString(0.00)        String="0.00"  IsNeg=false prec=2 frac=2 ToBin=80
/// FromString(-0e0)        String="0"     IsNeg=false prec=1 frac=0 ToBin=80
/// FromFloat64(-0.0)       String="0"     IsNeg=false prec=1 frac=0 ToBin=80
/// DecimalNeg(0)           String="0"     IsNeg=false prec=1 frac=0 ToBin=80
/// DecimalNeg(0.00)        String="0.00"  IsNeg=false prec=2 frac=2 ToBin=80
/// FromInt(0)              String="0"     IsNeg=false prec=1 frac=0 ToBin=80
/// 5-5                     String="0"     IsNeg=false prec=1 frac=0 ToBin=80
/// -5 - -5                 String="0"     IsNeg=false prec=1 frac=0 ToBin=80
/// -5 * 0                  String="0"     IsNeg=false prec=1 frac=0 ToBin=80
/// -1.5 + 1.5              String="0.0"   IsNeg=false prec=1 frac=1 ToBin=80
/// Round(-0.4, 0, HalfUp)  String="0"     IsNeg=false prec=1 frac=0 ToBin=80
/// Trunc(-0.4, 0)          String="0"     IsNeg=false prec=1 frac=0 ToBin=80
/// Compare(x, y) == 0 for every pair drawn from the zeros above
/// ```
///
/// Both halves matter together: the bytes are identical AND the comparison is
/// equal, so a future "make negative zero representable" change cannot pass
/// this test by breaking either one alone.
#[test]
fn zero_carries_no_sign_on_every_go_value_path() {
    // Text and canonical bytes. `0x80` is the sign bit alone: a zero
    // magnitude with the POSITIVE sign, for every scale Go reported.
    for (text, rendered, precision, frac) in [
        ("-0", "0", 1, 0),
        ("0", "0", 1, 0),
        ("-0.0", "0.0", 1, 1),
        ("-0.00", "0.00", 2, 2),
        ("0.00", "0.00", 2, 2),
    ] {
        let value = Decimal::from_literal(text);
        assert_eq!(value.to_string(), rendered, "String() of {text}");
        assert!(!value.is_negative(), "sign survived on {text}");
        let (bin, warning) = value
            .to_bin(precision, frac)
            .unwrap_or_else(|error| panic!("ToBin({text}): {error:?}"));
        assert_eq!(bin, vec![0x80], "ToBin of {text}");
        assert!(warning.is_none(), "ToBin({text}) warned: {warning:?}");
    }

    // Sign-flipping and arithmetic that lands on zero.
    let zero = Decimal::from_literal("0");
    let five = Decimal::from_literal("5");
    let minus_five = Decimal::from_literal("-5");
    let produced: Vec<(&str, Decimal)> = vec![
        ("DecimalNeg(0)", zero.negate()),
        ("DecimalNeg(0.00)", Decimal::from_literal("0.00").negate()),
        ("FromInt(0)", Decimal::from_int(0)),
        ("FromFloat64(-0.0)", Decimal::from_f64(-0.0).expect("-0.0")),
        ("5-5", five.decimal_sub(&five).0),
        ("-5 - -5", minus_five.decimal_sub(&minus_five).0),
        ("-5 * 0", minus_five.decimal_mul(&zero).0),
        (
            "-1.5 + 1.5",
            Decimal::from_literal("-1.5")
                .decimal_add(&Decimal::from_literal("1.5"))
                .0,
        ),
        (
            "Round(-0.4, 0)",
            Decimal::from_literal("-0.4").round_to_scale(0),
        ),
        (
            "Trunc(-0.4, 0)",
            Decimal::from_literal("-0.4").round(0, RoundMode::Truncate).0,
        ),
    ];
    for (label, value) in &produced {
        assert!(value.is_zero(), "{label} is not zero: {value}");
        assert!(!value.is_negative(), "{label} kept a negative sign");
        assert!(
            !value.to_string().starts_with('-'),
            "{label} rendered a sign: {value}"
        );
        let (bin, _) = value
            .to_bin(1, 0)
            .unwrap_or_else(|e| panic!("{label}: {e:?}"));
        assert_eq!(bin, vec![0x80], "ToBin of {label}");
    }

    // Go's `Compare` returns 0 for every pair of these, including the
    // literal `-0` against the literal `0`.
    let mut all: Vec<(&str, Decimal)> = vec![
        ("-0", Decimal::from_literal("-0")),
        ("0", zero.clone()),
        ("-0.00", Decimal::from_literal("-0.00")),
    ];
    all.extend(produced);
    for (left_label, left) in &all {
        for (right_label, right) in &all {
            assert_eq!(
                left.cmp(right),
                std::cmp::Ordering::Equal,
                "Compare({left_label}, {right_label})"
            );
        }
    }
}

/// The one place Go keeps a negative zero, preserved only by raw decoders.
///
/// `FromBin` sets `d.negative = mask != 0` straight from the sign bit and only
/// resets to `zeroMyDecimal` when `digitsInt == 0 && digitsFrac == 0` -- so a
/// non-canonical payload whose sign bit is CLEAR over an all-zero magnitude
/// survives as a negative zero whenever `frac > 0`. Verbatim capture:
///
/// ```text
/// FromBin(7f,    prec=1, frac=0) -> String="0"      IsNeg=false  Compare(.,0)= 0
/// FromBin(80,    prec=1, frac=0) -> String="0"      IsNeg=false  Compare(.,0)= 0
/// FromBin(7f 00, prec=2, frac=2) -> String="-0.00"  IsNeg=true   Compare(.,0)=-1
/// ```
///
/// That last row is unreachable from TiDB itself: `ToBin` derives its mask
/// from a `MyDecimal` whose sign is already cleared on every value path (see
/// [`zero_carries_no_sign_on_every_go_value_path`]), so TiDB never WRITES
/// `0x7f` for a zero -- only a corrupt or foreign encoder can. Reproducing it
/// is why the raw decoder preserves the sign only when Go does, while ordinary
/// construction and arithmetic continue to normalize zero.
#[test]
fn from_bin_preserves_a_non_canonical_negative_zero_like_go() {
    // Agreed rows: canonical zero, and the `frac == 0` payload Go itself
    // normalizes via the `digitsInt == 0 && digitsFrac == 0` reset.
    for (bin, precision, frac, rendered) in [(vec![0x80_u8], 1, 0, "0"), (vec![0x7f_u8], 1, 0, "0")]
    {
        let value = Decimal::from(MyDecimal::from_bin(&bin, precision, frac).0);
        assert_eq!(value.to_string(), rendered, "FromBin({bin:x?})");
        assert!(!value.is_negative(), "FromBin({bin:x?}) kept a sign");
    }

    // Go keeps the sign when a non-zero fractional digit count prevents its
    // zero-reset branch.
    let (value, consumed, _) = MyDecimal::from_bin(&[0x7f, 0x00], 2, 2);
    let value = Decimal::from(value);
    assert_eq!(consumed, 1);
    assert_eq!(value.to_string(), "-0.00");
    assert!(value.is_zero());
    assert!(value.is_negative());
    assert_eq!(
        value.cmp(&Decimal::from_literal("0.00")),
        std::cmp::Ordering::Less,
    );
    assert_eq!(value.to_bin(2, 2).unwrap().0, [0x7f]);
}

/// Go's `MyDecimal.FromBin` zeroes the receiver but still reports the fixed
/// payload length when a legal `(precision, frac)` shape contains an invalid
/// word.
#[test]
fn from_bin_corrupt_word_keeps_go_zero_and_consumed_size() {
    // DECIMAL(10, 0): one leading digit byte followed by one 1e9 word. The
    // latter is outside Go's [0, 999999999] word range.
    let corrupt = [0x80, 0x3b, 0x9a, 0xca, 0x00];
    let bad = Some(DecimalError::BadNumber);
    assert_eq!(MyDecimal::from_bin(&corrupt, 10, 0), (MyDecimal::default(), 5, bad));
    // An illegal shape claims no payload bytes.
    assert_eq!(MyDecimal::from_bin(&[0x80], -1, 1), (MyDecimal::default(), 0, bad));
}

#[test]
fn from_bin_partial_fraction_matches_go_overflow() {
    // Go performs the partial-word multiplication in int32, including for
    // an out-of-range mantissa accepted after wrapping.
    let (packed, consumed, warning) = MyDecimal::from_bin(&[0xab], 1, 1);
    let mut expected = [0; crate::MYDECIMAL_STRUCT_SIZE];
    expected[..4].copy_from_slice(&[0, 1, 1, 0]);
    expected[4..8].copy_from_slice(&5_032_704_i32.to_ne_bytes());
    assert_eq!(packed.to_raw_bytes(), expected);
    assert_eq!((consumed, warning), (1, None));
    assert_eq!(Decimal::from(packed).to_string(), "0.0");
    assert_eq!(
        MyDecimal::from_bin(&[0xfe], 1, 1),
        (MyDecimal::default(), 1, Some(DecimalError::BadNumber))
    );
}

/// The previous pad-both-sides comparison, kept as the differential
/// reference for the allocation-free `Ord::cmp`: right-pad both coefficients
/// to the common storage scale and compare the equal-length digit strings,
/// reversing under a shared negative sign.
/// Mirrors `new_with_storage`'s normalization, because `Ord::cmp` only ever
/// sees constructed values: left-pad to the storage scale, strip excess
/// leading zeros back down to it, and drop the sign of an all-zero
/// coefficient.
fn normalize_parts((negative, digits, scale): (bool, &str, u32)) -> (bool, String, u32) {
    let mut d = digits.to_string();
    while (d.len() as u32) < scale {
        d.insert(0, '0');
    }
    let min_len = scale.max(1) as usize;
    while d.len() > min_len && d.starts_with('0') {
        d.remove(0);
    }
    let is_zero = d.bytes().all(|b| b == b'0');
    (negative && !is_zero, d, scale)
}

fn reference_cmp(raw_a: (bool, &str, u32), raw_b: (bool, &str, u32)) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let (a_negative, a_digits, a_scale) = normalize_parts(raw_a);
    let (b_negative, b_digits, b_scale) = normalize_parts(raw_b);
    if a_negative != b_negative {
        return if a_negative {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }
    let target = a_scale.max(b_scale);
    let pad = |digits: &str, scale: u32| -> String {
        let mut s = digits.to_string();
        s.push_str(&"0".repeat((target - scale) as usize));
        s
    };
    let a = pad(&a_digits, a_scale);
    let b = pad(&b_digits, b_scale);
    let aligned_len = a.len().max(b.len());
    let a_padded = format!("{a:0>aligned_len$}");
    let b_padded = format!("{b:0>aligned_len$}");
    let magnitude = a_padded.cmp(&b_padded);
    if a_negative {
        magnitude.reverse()
    } else {
        magnitude
    }
}

/// The value of a digit string whose last `storage_scale` digits are the
/// fraction, `scale` of them shown.
fn from_parts(negative: bool, digits: &str, scale: u32, storage_scale: u32) -> Decimal {
    let (_, digits, _) = normalize_parts((negative, digits, storage_scale));
    let (integer, fraction) = digits.split_at(digits.len() - storage_scale as usize);
    let sign = if negative { "-" } else { "" };
    Decimal::from_literal(&format!("{sign}{integer}.{fraction}"))
        .with_result_frac(scale as i8)
        .into()
}

/// Deterministic LCG so a failure reproduces exactly.
struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 11
    }
}

#[test]
fn ord_cmp_matches_the_pad_reference_across_shapes() {
    use std::cmp::Ordering;
    let mut rng = Lcg(0x5EED_1234_ABCD_0001);
    // A mix of hand shapes and generated ones: hidden division precision
    // (storage_scale > scale), excess leading zeros, single-digit zeros,
    // and long coefficients past the inline SmallVec capacity.
    let mut cases: Vec<(bool, String, u32, u32)> = vec![
        (false, "0".to_owned(), 0, 0),
        (false, "0".to_owned(), 2, 2),
        (true, "0".to_owned(), 3, 3),
        (false, "05".to_owned(), 1, 1),
        (false, "005".to_owned(), 2, 2),
        (true, "10".to_owned(), 0, 0),
        (false, "1000".to_owned(), 2, 4),
        (false, "1".to_owned(), 0, 4),
        (false, "999".to_owned(), 0, 9),
        (true, "500".to_owned(), 3, 6),
        (false, "31415926535897932384626433".to_owned(), 12, 12),
        (true, "271828182845904523536".to_owned(), 15, 21),
    ];
    for _ in 0..2000 {
        let len = 1 + (rng.next() % 28) as usize;
        let mut digits = String::with_capacity(len);
        for i in 0..len {
            let d = if i == 0 && rng.next() % 3 == 0 {
                b'0'
            } else {
                b'0' + (rng.next() % 10) as u8
            };
            digits.push(d as char);
        }
        // Keep the constructor invariant storage_scale >= scale while still
        // covering hidden division precision (storage_scale > scale).
        let scale = ((rng.next() % (len as u64 + 2)) as u32).min(len as u32);
        let storage_scale = (scale + (rng.next() % 6) as u32).min(len as u32);
        let negative = rng.next() % 2 == 0;
        cases.push((negative, digits, scale, storage_scale));
    }
    for (na, da, sa, ssa) in &cases {
        for (nb, db, sb, ssb) in &cases {
            let a = from_parts(*na, da, *sa, *ssa);
            let b = from_parts(*nb, db, *sb, *ssb);
            let expected = reference_cmp((*na, da, *ssa), (*nb, db, *ssb));
            let got = a.cmp(&b);
            assert_eq!(
                got, expected,
                "cmp({na}{da}|s{sa}/ss{ssa}, {nb}{db}|s{sb}/ss{ssb})"
            );
            // Eq/PartialOrd ride on Ord; spot-check consistency too.
            assert_eq!(got == Ordering::Equal, a == b);
        }
    }
}

#[test]
fn ord_cmp_keeps_go_documented_equalities() {
    use super::Decimal;
    // `1.5` and `1.50` are equal but render differently; zero never carries a
    // sign, so `-0` and `0` compare equal from either side.
    let one_half = Decimal::from_string("1.5").0;
    let one_fifty = Decimal::from_string("1.50").0;
    assert_eq!(one_half.cmp(&one_fifty), std::cmp::Ordering::Equal);
    let neg_zero = from_parts(true, "0", 2, 2);
    let zero = Decimal::from_string("0.00").0;
    assert_eq!(neg_zero.cmp(&zero), std::cmp::Ordering::Equal);
    assert_eq!(zero.cmp(&neg_zero), std::cmp::Ordering::Equal);
}

#[test]
fn to_bin_keeps_low_81_integer_digits_on_word_overflow() {
    use super::Decimal;

    let overwide = Decimal::from_literal(&format!("1{}", "0".repeat(81)));
    let (encoded, _) = overwide.to_bin(81, 0).unwrap();
    let (zero, _) = Decimal::from_literal("0").to_bin(81, 0).unwrap();
    assert_eq!(encoded, zero);
}

#[test]
fn decimal_round_to_int_accepts_negative_limit() {
    for (text, expected) in [
        ("-9223372036854775808", Some(i64::MIN)),
        ("-9223372036854775808.0", Some(i64::MIN)),
        ("-9223372036854775808.4", Some(i64::MIN)),
        ("-9223372036854775807.5", Some(i64::MIN)),
        ("-9223372036854775808.5", None),
        ("-9223372036854775809", None),
        ("9223372036854775807.4", Some(i64::MAX)),
        ("9223372036854775807.5", None),
        ("9223372036854775808", None),
        ("-0.5", Some(-1)),
        ("0.5", Some(1)),
    ] {
        let (value, error) = Decimal::from_string(text);
        assert!(error.is_none());
        let (integer, error) = value.round_to_int();
        assert_eq!(error.is_none().then_some(integer), expected, "{text}");
    }
}

/// Go `doDivMod` reserves the integer words from the operands' leading words:
/// 5000000000 / 5.5 is given ten digits, two words, though the quotient fills
/// one, so one of its eight fraction words is dropped.
#[test]
fn division_reserves_go_integer_words() {
    use crate::DecimalError::Truncated;
    let divide = |left: &str, right: &str| {
        Decimal::from_string(left)
            .0
            .decimal_div(&Decimal::from_string(right).0, 4)
            .unwrap()
    };
    let wide = format!("5000000000.{}", "0".repeat(30));
    let (value, warning) = divide(&wide, &format!("5.5{}", "0".repeat(29)));
    assert_eq!(warning, Some(Truncated));
    assert_eq!(value.to_string(), "909090909.090909090909090909090909090909");
    // The dividend's leading word is the smaller one, so one word is enough.
    let (_, warning) = divide(&wide, &format!("55.5{}", "0".repeat(29)));
    assert_eq!(warning, None);
    let (value, warning) = divide("1000000000", "5");
    assert_eq!((value.to_string().as_str(), warning), ("200000000.0000", None));
}

/// Go `MyDecimal.Round` returns `ErrTruncated` when the integer words leave no
/// room for the fraction, and when a carry takes a word from it.
#[test]
fn round_reports_the_word_limit() {
    use crate::DecimalError::Truncated;
    let nines = |count| Decimal::from_string(&"9".repeat(count)).0;
    assert_eq!(nines(65).round(10, RoundMode::HalfUp).1, Some(Truncated));
    assert_eq!(nines(65).round(30, RoundMode::Truncate).1, Some(Truncated));
    assert_eq!(
        nines(65).round_to_scale(9).to_string(),
        format!("{}.{}", "9".repeat(65), "0".repeat(9))
    );
    let carry = Decimal::from_string(&format!("{}.{}", "9".repeat(63), "9".repeat(18))).0;
    assert_eq!(carry.round(12, RoundMode::HalfUp).1, Some(Truncated));
    assert_eq!(nines(65).round_to_scale(-3).to_string(), format!("1{}", "0".repeat(65)));
    assert_eq!(Decimal::from_int(5).round_to_scale(30).to_string(), format!("5.{}", "0".repeat(30)));
}

/// Go `DecimalMul` of values whose product has no room for its 30 fraction
/// digits: `digitsFrac` is what the nine words hold, `resultFrac` stays 30.
/// Go's answers.
#[test]
fn a_truncated_product_keeps_its_stored_fraction() {
    let dec = |text: &str| Decimal::from_string(text).0;
    let check = |name: &str, value: &Decimal, string: &str, stored: &str, precision_and_frac: (i32, i32)| {
        for value in [value.clone(), Decimal::from_my_decimal(&value.to_my_decimal())] {
            assert_eq!(value.to_string(), string, "{name}");
            assert_eq!(value.storage_string(), stored, "{name}");
            assert_eq!(value.precision_and_frac(), precision_and_frac, "{name}");
        }
    };
    let product = "15241578753238836750495351551440329355144032935514.250877763907940987639079420";
    let zero = "0.000000000000000000000000000000";
    let (mul, warning) = dec("12345678901234567890123456789012345678901234567890").decimal_mul(&dec("1.234567890123456789012345678901"));
    assert_eq!(warning, Some(DecimalError::Truncated));
    check("mul", &mul, product, product, (77, 27));
    let (sub, _) = mul.decimal_sub(&mul);
    check("sub", &sub, zero, zero, (30, 30));
    let (add, _) = sub.decimal_add(&dec("0.1"));
    check("add", &add, "0.100000000000000000000000000000", "0.100000000000000000000000000000", (30, 30));
    let one_more = "15241578753238836750495351551440329355144032935515.250877763907940987639079420";
    let (add1, warning) = mul.decimal_add(&dec("1"));
    assert_eq!(warning, None);
    check("add1", &add1, one_more, one_more, (77, 27));
    assert_eq!(mul.round(30, RoundMode::HalfUp).1, Some(DecimalError::Truncated));
    let round5 = "15241578753238836750495351551440329355144032935514.25088";
    check("round5", &mul.round_to_scale(5), round5, round5, (55, 5));
}

/// Go's answers for random operands (`testdata/mydecimal_go.txt`): the bytes
/// left in the result, the error and both texts of every operation. An
/// operand may be a quotient, whose stored fraction is longer than its shown
/// one. `MYDECIMAL_VECTORS` names a longer recording.
#[test]
fn random_operations_match_go() {
    use crate::mydecimal::{decimal_add, decimal_div, decimal_mod, decimal_mul, decimal_sub};
    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }
    fn raw(value: &MyDecimal) -> String {
        let bytes = value.to_raw_bytes();
        let used = bytes.iter().rposition(|byte| *byte != 0).map_or(0, |last| last + 1);
        hex(&bytes[..used])
    }
    fn unhex(text: &str) -> Vec<u8> {
        text.as_bytes().chunks(2).map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap()).collect()
    }
    fn code(error: Option<DecimalError>) -> &'static str {
        match error {
            None => "-",
            Some(DecimalError::Truncated) => "T",
            Some(DecimalError::Overflow) => "O",
            Some(DecimalError::BadNumber) => "B",
            Some(DecimalError::DivByZero) => "Z",
            Some(DecimalError::TruncatedWrongValue) => "W",
        }
    }
    fn pair(text: &str) -> (i32, i32) {
        let (left, right) = text.split_once(',').unwrap();
        (left.parse().unwrap(), right.parse().unwrap())
    }
    let long = std::env::var("MYDECIMAL_VECTORS").ok().map(|path| std::fs::read_to_string(path).unwrap());
    let vectors = long.as_deref().unwrap_or(include_str!("../testdata/mydecimal_go.txt"));
    let mut differences = 0;
    for line in vectors.lines() {
        let mut fields = line.split(' ');
        let mut next = || fields.next().unwrap();
        let (x, y) = (next(), next());
        let (a, a_error) = MyDecimal::from_string(x.as_bytes());
        let (b, b_error) = MyDecimal::from_string(y.as_bytes());
        let mut check = |name: &str, actual: String, expected: &str| {
            if actual != expected {
                differences += 1;
                if differences <= 20 {
                    eprintln!("{x} {y} {name}\n  go:   {expected}\n  rust: {actual}");
                }
            }
        };
        check("a", format!("{}:{}", raw(&a), code(a_error)), next());
        check("b", format!("{}:{}", raw(&b), code(b_error)), next());
        let mut bytes = unhex(next());
        bytes.resize(crate::MYDECIMAL_STRUCT_SIZE, 0);
        let a = MyDecimal::from_raw_bytes_like_go(bytes.try_into().unwrap());
        let (mut encoded, mut shape) = (Vec::new(), (0, 0));
        for field in fields {
            let (name, expected) = field.split_once('=').unwrap();
            let split = name.find(|c: char| c == '-' || c.is_ascii_digit()).unwrap_or(name.len());
            let (operation, argument) = name.split_at(split);
            let mut to = MyDecimal::default();
            let error = match operation {
                "add" => decimal_add(&a, &b, &mut to),
                "sub" => decimal_sub(&a, &b, &mut to),
                "mul" => decimal_mul(&a, &b, &mut to),
                "div" => decimal_div(&a, &b, &mut to, argument.parse().unwrap()),
                "mod" => decimal_mod(&a, &b, &mut to),
                "shift" => {
                    to = a;
                    to.shift(argument.parse().unwrap())
                }
                "round" | "roundto" => {
                    let (frac, mode) = pair(argument);
                    let mode = match mode {
                        0 => RoundMode::Ceiling,
                        5 => RoundMode::HalfUp,
                        _ => RoundMode::Truncate,
                    };
                    if operation == "round" {
                        to = a;
                        to.round_in_place(frac, mode)
                    } else {
                        a.round(&mut to, frac, mode)
                    }
                }
                _ => {
                    let actual = match operation {
                        "cmp" => (a.compare(&b) as i8).to_string(),
                        "int" => format!("{}:{}", a.to_int().0, code(a.to_int().1)),
                        "uint" => format!("{}:{}", a.to_uint().0, code(a.to_uint().1)),
                        "float" => format!("{:016x}:{}", a.to_float64().0.to_bits(), code(a.to_float64().1)),
                        "hash" => match a.to_hash_key() {
                            Ok(key) => format!("{}:-:{}", hex(&key), a.hash_key_size().unwrap()),
                            // Go gives the caller a useless key as well.
                            Err(error) => {
                                let key = expected.split(':').next().unwrap();
                                format!("{key}:{}:{}", code(Some(error)), a.hash_key_size().unwrap())
                            }
                        },
                        "pf" => format!("{},{}", a.precision_and_frac().0, a.precision_and_frac().1),
                        "bin" => {
                            let (precision, frac) = pair(argument);
                            shape = (precision, frac);
                            let (bin, error) = a.to_bin(precision, frac).unwrap();
                            encoded = bin;
                            format!("{}:{}", hex(&encoded), code(error))
                        }
                        "from" => {
                            let (value, size, error) = MyDecimal::from_bin(&encoded, shape.0, shape.1);
                            format!("{}:{size}:{}", raw(&value), code(error))
                        }
                        "bad" => {
                            let input = expected.split(':').next().unwrap();
                            let (value, size, error) = MyDecimal::from_bin(&unhex(input), shape.0, shape.1);
                            format!("{input}:{}:{size}:{}", raw(&value), code(error))
                        }
                        "parquet" => {
                            let input = expected.split(':').next().unwrap();
                            let (value, error) = MyDecimal::from_parquet_array(&mut unhex(input), argument.parse().unwrap());
                            format!("{input}:{}:{}", raw(&value), code(error))
                        }
                        _ => panic!("unknown operation {name}"),
                    };
                    check(name, actual, expected);
                    continue;
                }
            };
            let mut actual = format!("{}:{}", raw(&to), code(error));
            // Go cannot print some overflowed products, which it drops.
            if !expected.ends_with("PANIC") {
                let texts = [to.to_result_string_bytes(), to.to_string_bytes()].map(|text| String::from_utf8(text).unwrap());
                actual = format!("{actual}:{}:{}", texts[0], texts[1]);
            }
            check(name, actual, expected.trim_end_matches(":PANIC"));
        }
    }
    assert_eq!(differences, 0);
}
