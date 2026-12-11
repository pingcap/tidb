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

#![allow(missing_docs)]

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use tidb_format_textrow::append_format_float;
use tidb_format_textrow::format_text_value;
use tidb_format_textrow::result_encoder::ResultEncoder;
use tidb_format_textrow::TextColumn;
use tidb_format_textrow::TextFormatError;
use tidb_format_textrow::TextScalar;
use tidb_format_textrow::TYPE_DATE;
use tidb_format_textrow::TYPE_DATETIME;
use tidb_format_textrow::TYPE_DOUBLE;
use tidb_format_textrow::TYPE_DURATION;
use tidb_format_textrow::TYPE_FLOAT;
use tidb_format_textrow::TYPE_GEOMETRY;
use tidb_format_textrow::TYPE_LONGLONG;
use tidb_format_textrow::TYPE_NEW_DECIMAL;
use tidb_format_textrow::TYPE_TIMESTAMP;
use tidb_format_textrow::TYPE_YEAR;
use tidb_format_textrow::UNSIGNED_FLAG;
use tidb_server_internal_column::TYPE_ENUM;
use tidb_server_internal_column::TYPE_JSON;
use tidb_server_internal_column::TYPE_SET;
use tidb_server_internal_column::TYPE_TIDB_VECTOR_FLOAT32;

#[test]
fn test_append_format_float() {
    // Exact vectors from pkg/format/textrow/textrow_test.go::TestAppendFormatFloat.
    let cases = [
        (99999999999999999999.0, "1e20", -1, 64),
        (1e15, "1e15", -1, 64),
        (9e14, "900000000000000", -1, 64),
        (-9999999999999999.0, "-1e16", -1, 64),
        (999999999999999.0, "999999999999999", -1, 64),
        (0.000000000000001, "0.000000000000001", -1, 64),
        (0.0000000000000009, "9e-16", -1, 64),
        (-0.0000000000000009, "-9e-16", -1, 64),
        (0.11111, "0.111", 3, 64),
        (0.111_111_111_111_111_1, "0.11111111", -1, 32),
        (0.111_111_111_111_111_1, "0.1111111111111111", -1, 64),
        (0.0000000000000009, "9e-16", 3, 64),
        (0.0, "0", -1, 64),
        (
            -340282346638528860000000000000000000000.0,
            "-3.40282e38",
            -1,
            32,
        ),
        (-34028236.0, "-34028236.00", 2, 32),
        (-17976921.34, "-17976921.34", 2, 64),
        (-3.402823466e38, "-3.40282e38", -1, 32),
        (-1.7976931348623157e308, "-1.7976931348623157e308", -1, 64),
        (10.0e20, "1e21", -1, 32),
        (1e20, "1e20", -1, 32),
        (10.0, "10", -1, 32),
        (999999986991104.0, "1e15", -1, 32),
        (1e15, "1e15", -1, 32),
        (f64::INFINITY, "0", -1, 64),
        (f64::NEG_INFINITY, "0", -1, 64),
        (1e14, "100000000000000", -1, 64),
        (1e308, "1e308", -1, 64),
        (1.2345e120, "1.235e120", 3, 64),
    ];

    for (value, expected, precision, bit_size) in cases {
        let mut got = Vec::new();
        append_format_float(&mut got, value, precision, bit_size);
        assert_eq!(
            got,
            expected.as_bytes(),
            "value={value} precision={precision} bit_size={bit_size}"
        );
    }

    let mut prefixed = b"-0.00e+04:".to_vec();
    append_format_float(&mut prefixed, 1e20, 5, 64);
    assert_eq!(prefixed, b"-0.00e+04:1e20");
}

#[test]
fn source_scalar_formatter_keeps_numeric_and_byte_boundaries() {
    for type_code in [1, 2, 9, 3] {
        assert_eq!(
            format_text_value(TextColumn::new(type_code), TextScalar::Signed(-10)).unwrap(),
            Some(b"-10".to_vec()),
            "signed integer type={type_code}"
        );
    }
    assert_eq!(
        format_text_value(TextColumn::new(TYPE_LONGLONG), TextScalar::Signed(-10)).unwrap(),
        Some(b"-10".to_vec())
    );
    assert_eq!(
        format_text_value(
            TextColumn {
                type_code: TYPE_LONGLONG,
                flag: UNSIGNED_FLAG,
                ..TextColumn::new(TYPE_LONGLONG)
            },
            TextScalar::Unsigned(11),
        )
        .unwrap(),
        Some(b"11".to_vec())
    );
    assert_eq!(
        format_text_value(TextColumn::new(TYPE_YEAR), TextScalar::Signed(0)).unwrap(),
        Some(b"0000".to_vec())
    );
    for (decimal, expected) in [
        (b"-1.2300".as_slice(), b"-1.2300".as_slice()),
        (b"0.00".as_slice(), b"0.00".as_slice()),
    ] {
        assert_eq!(
            format_text_value(
                TextColumn::new(TYPE_NEW_DECIMAL),
                TextScalar::Decimal(decimal)
            )
            .unwrap(),
            Some(expected.to_vec()),
            "decimal={decimal:?}"
        );
    }
    assert_eq!(
        format_text_value(
            TextColumn {
                type_code: TYPE_DOUBLE,
                decimal: 2,
                ..TextColumn::new(TYPE_DOUBLE)
            },
            TextScalar::Float {
                value: 2.2,
                bit_size: 64,
            },
        )
        .unwrap(),
        Some(b"2.20".to_vec())
    );
    assert_eq!(
        format_text_value(
            TextColumn::new(tidb_server_internal_column::TYPE_VARCHAR),
            TextScalar::Bytes(&[0xff, 0]),
        )
        .unwrap(),
        Some(vec![0xff, 0])
    );
    assert_eq!(
        format_text_value(TextColumn::new(TYPE_FLOAT), TextScalar::Null).unwrap(),
        None
    );
}

#[test]
fn result_encoder_unknown_charset_keeps_go_binary_fallback() {
    // Go's FindEncodingTakeUTF8AsNoop falls back to the binary encoder for an
    // unregistered spelling (pkg/parser/charset/encoding.go:38-45). The
    // result path therefore preserves the source bytes instead of refusing
    // the encoder construction; this is also the behavior exercised by
    // pkg/format/textrow/result_encoder_test.go with "utf-8".
    let mut encoder = ResultEncoder::new("utf-8").expect("Go falls back to binary");
    assert_eq!(encoder.column_charset_id(47, true), 0);
    assert_eq!(
        encoder.encode_meta("一".as_bytes()).unwrap(),
        "一".as_bytes()
    );
    encoder
        .update_data_encoding(47)
        .expect("the source column charset is registered");
    assert_eq!(
        encoder.encode_data("一".as_bytes()).unwrap(),
        "一".as_bytes()
    );
}

#[test]
fn source_scalar_formatter_rejects_mismatched_and_invalid_branches() {
    assert_eq!(
        format_text_value(TextColumn::new(TYPE_NEW_DECIMAL), TextScalar::Signed(1)).unwrap_err(),
        TextFormatError::ScalarTypeMismatch(TYPE_NEW_DECIMAL)
    );
    assert_eq!(
        format_text_value(
            TextColumn::new(tidb_server_internal_column::TYPE_VARCHAR),
            TextScalar::Signed(1),
        )
        .unwrap_err(),
        TextFormatError::ScalarTypeMismatch(tidb_server_internal_column::TYPE_VARCHAR)
    );

    // The temporal branches are connected now, and they take their OWN
    // scalar: Go renders them with `Time.String()`/`Duration.String()` and
    // never runs the result encoder over the text, which is what lets this
    // charset-free leaf carry them. A `Bytes` scalar in a temporal column is
    // still a mismatch, so the two carriers cannot be confused.
    for type_code in [TYPE_DATE, TYPE_DATETIME, TYPE_TIMESTAMP, TYPE_DURATION] {
        assert_eq!(
            format_text_value(TextColumn::new(type_code), TextScalar::Bytes(b"12:00:00"))
                .unwrap_err(),
            TextFormatError::ScalarTypeMismatch(type_code),
            "temporal type={type_code}"
        );
        assert_eq!(
            format_text_value(
                TextColumn::new(type_code),
                TextScalar::Temporal(b"12:00:00")
            )
            .unwrap(),
            Some(b"12:00:00".to_vec()),
            "temporal type={type_code}"
        );
    }

    // The result-set stream owns charset conversion. The scalar formatter
    // therefore preserves the raw rendered bytes for all four string-shaped
    // branches and lets the stream apply the column/session policy once.
    for type_code in [TYPE_ENUM, TYPE_SET, TYPE_JSON, TYPE_TIDB_VECTOR_FLOAT32] {
        assert_eq!(
            format_text_value(TextColumn::new(type_code), TextScalar::Bytes(b"value")).unwrap(),
            Some(b"value".to_vec()),
            "string-shaped type={type_code}"
        );
    }
}

#[test]
fn test_format_value_text_invalid_type() {
    let error =
        format_text_value(TextColumn::new(TYPE_GEOMETRY), TextScalar::Signed(1)).unwrap_err();
    assert_eq!(error, TextFormatError::UnsupportedType(TYPE_GEOMETRY));
    assert!(error.to_string().contains("invalid column type"));
}

/// Go `dumpTextRow` reads an UNSIGNED BIGINT cell with `GetUint64` whatever
/// its producer appended -- `appendSplitRegionResultToChunk` appends an int64
/// to SPLIT TABLE's UNSIGNED `TOTAL_SPLIT_REGION` -- so a signed datum there
/// is written as its bits read unsigned, not refused.
#[test]
fn an_unsigned_bigint_column_reads_a_signed_datum_as_unsigned() {
    let column = TextColumn {
        type_code: TYPE_LONGLONG,
        flag: UNSIGNED_FLAG,
        ..TextColumn::new(TYPE_LONGLONG)
    };
    assert_eq!(
        tidb_format_textrow::format_datum_text(column, &tidb_datatype::Datum::Int(4)).unwrap(),
        Some(b"4".to_vec())
    );
    assert_eq!(
        tidb_format_textrow::format_datum_text(column, &tidb_datatype::Datum::Int(-1)).unwrap(),
        Some(b"18446744073709551615".to_vec())
    );
}
