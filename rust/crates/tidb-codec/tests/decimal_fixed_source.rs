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

//! Fixed-schema rows from `pkg/util/codec/codec_test.go::TestDecimal`.

use std::cmp::Ordering;

use tidb_codec::{decode_decimal, decode_one, encode_decimal_fixed, CodecError, DECIMAL_FLAG};
use tidb_datatype::Decimal;

#[derive(Clone, Copy)]
enum SourceDecimal {
    Literal(&'static str),
    Int(i64),
    UInt(u64),
}

impl SourceDecimal {
    fn decimal(self) -> Decimal {
        match self {
            Self::Literal(value) => parse_decimal(value),
            Self::Int(value) => Decimal::from_int(value),
            Self::UInt(value) => Decimal::from_uint(value),
        }
    }
}

#[test]
fn fixed_precision_decimal_comparison_and_value_size_source_rows() {
    use SourceDecimal::{Int, Literal, UInt};

    let rows = [
        (Literal("1234"), Literal("123400"), Ordering::Less),
        (Literal("12340"), Literal("123400"), Ordering::Less),
        (Literal("1234"), Literal("1234.5"), Ordering::Less),
        (Literal("1234"), Literal("1234.0000"), Ordering::Equal),
        (Literal("1234"), Literal("12.34"), Ordering::Greater),
        (Literal("12.34"), Literal("12.35"), Ordering::Less),
        (Literal("0.12"), Literal("0.1234"), Ordering::Less),
        (Literal("0.1234"), Literal("12.3400"), Ordering::Less),
        (Literal("0.1234"), Literal("0.1235"), Ordering::Less),
        (Literal("0.123400"), Literal("12.34"), Ordering::Less),
        (Literal("12.34000"), Literal("12.34"), Ordering::Equal),
        (Literal("0.01234"), Literal("0.01235"), Ordering::Less),
        (Literal("0.1234"), Literal("0"), Ordering::Greater),
        (Literal("0.0000"), Literal("0"), Ordering::Equal),
        (Literal("0.0001"), Literal("0"), Ordering::Greater),
        (Literal("0.0001"), Literal("0.0000"), Ordering::Greater),
        (Literal("0"), Literal("-0.0000"), Ordering::Equal),
        (Literal("-0.0001"), Literal("0"), Ordering::Less),
        (Literal("-0.1234"), Literal("0"), Ordering::Less),
        (Literal("-0.1234"), Literal("-0.12"), Ordering::Less),
        (Literal("-0.12"), Literal("-0.1234"), Ordering::Greater),
        (Literal("-0.12"), Literal("-0.1200"), Ordering::Equal),
        (Literal("-0.1234"), Literal("0.1234"), Ordering::Less),
        (Literal("-1.234"), Literal("-12.34"), Ordering::Greater),
        (Literal("-0.1234"), Literal("-12.34"), Ordering::Greater),
        (Literal("-12.34"), Literal("1234"), Ordering::Less),
        (Literal("-12.34"), Literal("-12.35"), Ordering::Greater),
        (Literal("-0.01234"), Literal("-0.01235"), Ordering::Greater),
        (Literal("-1234"), Literal("-123400"), Ordering::Greater),
        (Literal("-12340"), Literal("-123400"), Ordering::Greater),
        (Int(-1), Int(1), Ordering::Less),
        (Int(i64::MAX), Int(i64::MIN), Ordering::Greater),
        (Int(i64::MAX), Int(i32::MAX.into()), Ordering::Greater),
        (Int(i32::MIN.into()), Int(i16::MAX.into()), Ordering::Less),
        (Int(i64::MIN), Int(i8::MAX.into()), Ordering::Less),
        (Int(0), Int(i8::MAX.into()), Ordering::Less),
        (Int(i8::MIN.into()), Int(0), Ordering::Less),
        (Int(i16::MIN.into()), Int(i16::MAX.into()), Ordering::Less),
        (Int(1), Int(-1), Ordering::Greater),
        (Int(1), Int(0), Ordering::Greater),
        (Int(-1), Int(0), Ordering::Less),
        (Int(0), Int(0), Ordering::Equal),
        (Int(i16::MAX.into()), Int(i16::MAX.into()), Ordering::Equal),
        (UInt(0), UInt(0), Ordering::Equal),
        (UInt(1), UInt(0), Ordering::Greater),
        (UInt(0), UInt(1), Ordering::Less),
        (
            UInt(u64::from(u8::MAX)),
            UInt(u64::from(u16::MAX)),
            Ordering::Less,
        ),
        (
            UInt(u64::from(u32::MAX)),
            UInt(i32::MAX as u64),
            Ordering::Greater,
        ),
        (
            UInt(u64::from(u8::MAX)),
            UInt(i8::MAX as u64),
            Ordering::Greater,
        ),
        (
            UInt(u64::from(u16::MAX)),
            UInt(i32::MAX as u64),
            Ordering::Less,
        ),
        (UInt(u64::MAX), UInt(i64::MAX as u64), Ordering::Greater),
        (
            UInt(i64::MAX as u64),
            UInt(u64::from(u32::MAX)),
            Ordering::Greater,
        ),
        (UInt(u64::MAX), UInt(0), Ordering::Greater),
        (UInt(0), UInt(u64::MAX), Ordering::Less),
    ];

    for (left, right, expected) in rows {
        let left = left.decimal();
        let right = right.decimal();
        let left_key = fixed_key(&left, 30, 6).unwrap();
        let right_key = fixed_key(&right, 30, 6).unwrap();
        assert_eq!(left_key.cmp(&right_key), expected);
        assert_eq!(left_key.len(), 17);
        assert_eq!(right_key.len(), 17);

        let (remain, decoded) = decode_one(&left_key).unwrap();
        assert!(remain.is_empty());
        assert_eq!(decoded.as_decimal(), Some(&left));
    }
}

#[test]
fn fixed_precision_float_derived_rows_are_ordered_and_sized() {
    let values = [
        -123.45,
        -123.40,
        -23.45,
        -1.43,
        -0.93,
        -0.4333,
        -0.068,
        -0.0099,
        0.0,
        0.001,
        0.0012,
        0.12,
        1.2,
        1.23,
        123.3,
        2424.242424,
    ];
    let encoded: Vec<Vec<u8>> = values
        .into_iter()
        .map(|value| {
            let decimal = parse_decimal(&value.to_string());
            let encoded = fixed_key(&decimal, 20, 6).unwrap();
            assert_eq!(encoded.len(), 13);
            encoded
        })
        .collect();
    assert!(encoded.windows(2).all(|pair| pair[0] <= pair[1]));
}

#[test]
fn truncation_and_overflow_are_typed_for_the_caller_error_context() {
    let decimal = parse_decimal("-123.123456789");
    assert_eq!(
        fixed_key(&decimal, 20, 5),
        Err(CodecError::DecimalTruncated)
    );
    assert_eq!(
        fixed_key(&decimal, 12, 10),
        Err(CodecError::DecimalOverflow)
    );

    // `MyDecimal.WriteBin` reports the 8 -> 9 scale regrouping because both
    // shapes occupy four bytes but the target changes a partial group into a
    // full group. Scale 10 grows the payload and is lossless without it.
    let regrouped = parse_decimal("0.12345678");
    let mut encoded = Vec::new();
    assert_eq!(
        encode_decimal_fixed(&mut encoded, &regrouped, 10, 9),
        Err(CodecError::DecimalTruncated)
    );
    assert_eq!(decode_decimal(&encoded).unwrap().1, regrouped);
    assert!(fixed_key(&regrouped, 11, 10).is_ok());
}

#[test]
fn invalid_signed_shape_preserves_go_partial_header_write() {
    let decimal = parse_decimal("1.5");
    let mut encoded = vec![0xaa];
    assert_eq!(
        encode_decimal_fixed(&mut encoded, &decimal, -1, -1),
        Err(CodecError::DecimalOutOfRange)
    );
    assert_eq!(encoded, [0xaa, 0xff, 0xff]);
}

#[test]
fn decimal_codec_and_frac_source_rows_round_trip_metadata_and_remainder() {
    // `pkg/util/codec/decimal_test.go::TestDecimalCodec` and `TestFrac`.
    let literals = [
        "123400", "1234", "12.34", "0.1234", "0.01234", "-0.1234", "-0.01234", "12.34", "-12.34",
        "0", "0", "0", "0", "3", "0.03",
    ];
    for literal in literals {
        let decimal = parse_decimal(literal);
        let mut encoded = vec![0xaa, 0xbb];
        encode_decimal_fixed(&mut encoded, &decimal, 0, 0).unwrap();
        let expected_precision = natural_precision(&decimal);
        assert_eq!(&encoded[..2], &[0xaa, 0xbb]);
        assert_eq!(usize::from(encoded[2]), expected_precision);
        assert_eq!(u32::from(encoded[3]), decimal.storage_scale());
        encoded.extend_from_slice(&[0xaa, 0xbb]);
        let (remain, decoded, precision, scale) = decode_decimal(&encoded[2..]).unwrap();
        assert_eq!(remain, &[0xaa, 0xbb]);
        assert_eq!(usize::from(precision), expected_precision);
        assert_eq!(u32::from(scale), decimal.storage_scale());
        assert_eq!(decoded, decimal);
        assert_eq!(decoded.to_string(), decimal.to_string());
    }
}

#[test]
fn decoded_negative_zero_preserves_sign_and_wire_bytes() {
    let encoded = [4, 4, 0x7f, 0xff];
    let (remain, decimal, precision, scale) = decode_decimal(&encoded).unwrap();
    assert!(remain.is_empty());
    assert_eq!((precision, scale), (4, 4));
    assert_eq!(decimal.to_string(), "-0.0000");

    let mut reencoded = Vec::new();
    encode_decimal_fixed(&mut reencoded, &decimal, 4, 4).unwrap();
    assert_eq!(reencoded, encoded);
}

#[test]
fn decimal_header_and_size_edge_cases_match_go() {
    let wide_fraction = [
        40, 35, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    ];
    let (_, decoded, precision, scale) = decode_decimal(&wide_fraction).unwrap();
    assert_eq!((precision, scale), (40, 35));
    assert_eq!(decoded.storage_scale(), 35);

    let forty_fraction_digits = parse_decimal(&format!("0.{}", "1".repeat(40)));
    let mut encoded = Vec::new();
    assert_eq!(
        encode_decimal_fixed(&mut encoded, &forty_fraction_digits, 0, 0),
        Err(CodecError::DecimalTruncated)
    );
    assert_eq!(encoded.len(), 21);

    let mut clamped = Vec::new();
    encode_decimal_fixed(&mut clamped, &parse_decimal("0.1"), 40, 31).unwrap();
    assert_eq!(&clamped[..2], &[40, 30]);
}

#[test]
fn malformed_decimal_shapes_panic_where_go_panics() {
    assert!(std::panic::catch_unwind(|| decode_decimal(&[0, 0, 0])).is_err());
    assert!(std::panic::catch_unwind(|| decode_decimal(&[1, 10, 0])).is_err());
    assert!(std::panic::catch_unwind(|| decode_decimal(&[20, 0, 0x80])).is_err());
}

fn fixed_key(decimal: &Decimal, precision: i64, scale: i64) -> Result<Vec<u8>, CodecError> {
    let mut output = vec![DECIMAL_FLAG];
    encode_decimal_fixed(&mut output, decimal, precision, scale)?;
    Ok(output)
}

fn parse_decimal(literal: &str) -> Decimal {
    match literal.strip_prefix('-') {
        Some(magnitude) => Decimal::from_literal(magnitude).negate(),
        None => Decimal::from_literal(literal),
    }
}

fn natural_precision(decimal: &Decimal) -> usize {
    let text = decimal.storage_string();
    let digits: String = text.chars().filter(char::is_ascii_digit).collect();
    let integer_end = digits.len() - decimal.storage_scale() as usize;
    (digits[..integer_end].trim_start_matches('0').len() + decimal.storage_scale() as usize).max(1)
}

/// A product that fills the nine words keeps fewer fraction digits than its
/// operands have together; Go's `EncodeDecimal(nil, d, 0, 0)` writes those.
#[test]
fn a_truncated_product_is_encoded_with_the_digits_it_kept() {
    for (left, right, expected) in [
        (
            "12345678901234567890123456789012345678901234567890",
            "1.234567890123456789012345678901",
            "4d1b803b89227f12d631dfcc9f14f43fd013a18f8801f68e5a0ef41743361e147b261793fc",
        ),
        (
            "12345678901234567890123456789012345678901234567890123456789012345",
            "1.234567890123456789012345678901",
            "4a098f0e6633010e3c5c0e1470c8df020b47491e01b8ed2cb953162fbd735a29350dc0",
        ),
        (
            "12345678901234567890123456789012345678901234567890",
            "1.2345678901234567890123",
            "4816803b89227f12d631dfcc9e2ef2362f1c895637387f719f02868afd3ad5cddb01d6",
        ),
    ] {
        let (left, right) = (parse_decimal(left), parse_decimal(right));
        let (product, _) = left.decimal_mul(&right);
        let mut encoded = Vec::new();
        let result = encode_decimal_fixed(&mut encoded, &product, 0, 0);
        let hex: String = encoded.iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!((hex.as_str(), result), (expected, Ok(())), "{left} * {right}");
    }
}
