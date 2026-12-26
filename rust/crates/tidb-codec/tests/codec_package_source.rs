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

//! Exact named obligations from every `pkg/util/codec/*_test.go` file.

use tidb_datatype::RuntimeCollator;
use std::cmp::Ordering;

use chrono::{FixedOffset, Utc};
use tidb_codec::*;
use tidb_datatype::{parse_datetime, BinaryJSON, BinaryLiteral, CoreTime, Datum, Decimal, FieldType, FieldTypeCode, FieldTypeFlags, MySqlDuration, SessionTimeZone, Time, TimeType, VectorFloat32};
use tidb_charset::Collation;

fn varchar(collation: Collation) -> FieldType {
    FieldType::new(FieldTypeCode::Varchar)
        .with_flen(255)
        .with_collation(collation)
}

fn key(value: &Datum) -> Vec<u8> {
    encode_key(std::slice::from_ref(value)).unwrap()
}

#[test]
fn test_fast_slow_fast_reverse() {
    let source: [u8; 18] = [1, 2, 3, 4, 5, 6, 7, 8, 255, 0, 0, 0, 0, 0, 0, 0, 0, 247];
    let mut descending = Vec::new();
    encode_bytes_desc(&mut descending, &[1, 2, 3, 4, 5, 6, 7, 8]);
    assert_eq!(
        descending,
        source.iter().map(|byte| !byte).collect::<Vec<_>>()
    );
}

#[test]
fn test_bytes_codec() {
    for (input, expected) in [
        (&[][..], vec![0, 0, 0, 0, 0, 0, 0, 0, 247]),
        (&[0][..], vec![0, 0, 0, 0, 0, 0, 0, 0, 248]),
        (&[1, 2, 3][..], vec![1, 2, 3, 0, 0, 0, 0, 0, 250]),
        (
            &[1, 2, 3, 4, 5, 6, 7, 8][..],
            vec![1, 2, 3, 4, 5, 6, 7, 8, 255, 0, 0, 0, 0, 0, 0, 0, 0, 247],
        ),
    ] {
        let mut encoded = Vec::new();
        encode_bytes(&mut encoded, input);
        assert_eq!(encoded, expected);
        assert_eq!(encoded_bytes_len(input.len()), encoded.len());
        assert_eq!(decode_bytes(&encoded).unwrap(), (&[][..], input.to_vec()));
        let mut descending = Vec::new();
        encode_bytes_desc(&mut descending, input);
        assert_eq!(
            decode_bytes_desc(&descending).unwrap(),
            (&[][..], input.to_vec())
        );
    }
    for malformed in [
        vec![1, 2, 3, 4],
        vec![0, 0, 0, 0, 0, 0, 0, 0, 246],
        vec![0, 0, 0, 0, 0, 0, 0, 1, 247],
    ] {
        assert!(decode_bytes(&malformed).is_err());
    }
}

#[test]
fn test_bytes_codec_ext() {
    for input in [vec![], vec![1, 2, 3], (1_u8..=9).collect()] {
        let mut raw = Vec::new();
        encode_bytes_ext(&mut raw, &input, true);
        assert_eq!(raw, input);
        let mut comparable = Vec::new();
        encode_bytes_ext(&mut comparable, &input, false);
        assert_eq!(decode_bytes(&comparable).unwrap().1, input);
    }
}

#[test]
fn test_decimal_codec() {
    for text in [
        "123400", "1234", "12.34", "0.1234", "0.01234", "-0.1234", "-0.01234", "-12.34", "0",
    ] {
        let value = Decimal::from_signed_literal(text);
        let mut encoded = Vec::new();
        encode_decimal_fixed(&mut encoded, &value, 0, 0).unwrap();
        let (remain, decoded, _, _) = decode_decimal(&encoded).unwrap();
        assert!(remain.is_empty());
        assert_eq!(decoded, value);
    }
}

#[test]
fn test_frac() {
    for value in [Decimal::from_int(3), Decimal::from_signed_literal("0.03")] {
        let mut encoded = Vec::new();
        encode_decimal_fixed(&mut encoded, &value, 0, 0).unwrap();
        assert_eq!(
            decode_decimal(&encoded).unwrap().1.to_string(),
            value.to_string()
        );
    }
}

#[test]
fn test_codec_key() {
    let rows = vec![
        vec![Datum::Int(1)],
        vec![
            Datum::Float32(1.0),
            Datum::Real(3.15),
            Datum::new_bytes_datum(b"123"),
            Datum::new_string_datum("123"),
        ],
        vec![
            Datum::UInt(1),
            Datum::Real(3.15),
            Datum::new_bytes_datum(b"123"),
            Datum::Int(-1),
        ],
        vec![Datum::Null],
        vec![
            Datum::new_binary_literal(BinaryLiteral::from_uint(100, None)),
            Datum::new_enum(tidb_datatype::MysqlEnum::new("a", 1), Collation::Binary),
        ],
    ];
    for row in rows {
        let encoded = encode_key(&row).unwrap();
        for new_collation in [false, true] {
            let encoder = Encoder::new(new_collation);
            let expected = encoder.encode_key(&row).unwrap();
            let mut reused = Vec::with_capacity(expected.len() + 1);
            // Go EncodeKey appends to its supplied slice, including when
            // index join encodes a composite key one datum at a time.
            for _ in 0..2 {
                reused.clear();
                reused.push(0x74);
                for datum in &row {
                    encoder
                        .append_key_in_timezone(&Utc, &mut reused, std::slice::from_ref(datum))
                        .unwrap();
                }
                assert_eq!(reused[0], 0x74);
                assert_eq!(&reused[1..], expected);
            }
        }
        assert_eq!(decode(&encoded, row.len()).unwrap().len(), row.len());
        let value = encode_value(&row).unwrap();
        assert_eq!(
            value.len(),
            row.iter()
                .map(estimate_value_size)
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
                .into_iter()
                .sum::<usize>()
        );
        assert_eq!(decode(&value, row.len()).unwrap().len(), row.len());
    }
    assert!(encode_key(&[Datum::new_raw(b"raw")]).is_err());
    assert!(encode_value(&[Datum::new_raw(b"raw")]).is_err());
}

#[test]
fn test_codec_key_compare() {
    let rows = [
        (Datum::Int(-1), Datum::Int(1), Ordering::Less),
        (Datum::Real(3.15), Datum::Real(3.12), Ordering::Greater),
        (
            Datum::new_string_datum("abc"),
            Datum::new_string_datum("abcd"),
            Ordering::Less,
        ),
        (Datum::Null, Datum::Int(0), Ordering::Less),
        (Datum::MinNotNull, Datum::MaxValue, Ordering::Less),
    ];
    for (left, right, expected) in rows {
        assert_eq!(key(&left).cmp(&key(&right)), expected);
    }
}

#[test]
fn test_number_codec() {
    for value in [i64::MIN, i32::MIN.into(), -1, 0, 1, i64::MAX] {
        let mut encoded = Vec::new();
        encode_int(&mut encoded, value);
        assert_eq!(decode_int(&encoded).unwrap(), (&[][..], value));
        encoded.clear();
        encode_varint(&mut encoded, value);
        assert_eq!(decode_varint(&encoded).unwrap(), (&[][..], value));
        encoded.clear();
        encode_comparable_varint(&mut encoded, value);
        let (_, decoded) = decode_comparable_varint(&encoded).unwrap();
        assert_eq!(decoded, value);
    }
    for value in [0, 1, u64::from(u32::MAX), u64::MAX] {
        let mut encoded = Vec::new();
        encode_uint(&mut encoded, value);
        assert_eq!(decode_uint(&encoded).unwrap(), (&[][..], value));
        encoded.clear();
        encode_uvarint(&mut encoded, value);
        assert_eq!(decode_uvarint(&encoded).unwrap(), (&[][..], value));
    }
}

#[test]
fn test_number_order() {
    for (left, right, expected) in [
        (-1, 1, Ordering::Less),
        (i64::MAX, i64::MIN, Ordering::Greater),
        (0, 0, Ordering::Equal),
    ] {
        let mut a = Vec::new();
        let mut b = Vec::new();
        encode_int(&mut a, left);
        encode_int(&mut b, right);
        assert_eq!(a.cmp(&b), expected);
        a.clear();
        b.clear();
        encode_comparable_varint(&mut a, left);
        encode_comparable_varint(&mut b, right);
        assert_eq!(a.cmp(&b), expected);
    }
}

#[test]
fn test_float_codec() {
    for value in [-1.0, 0.0, 1.0, f64::MAX, f64::NEG_INFINITY, f64::INFINITY] {
        let mut encoded = Vec::new();
        encode_float(&mut encoded, value);
        assert_eq!(decode_float(&encoded).unwrap(), (&[][..], value));
        encoded.clear();
        encode_float_desc(&mut encoded, value);
        assert_eq!(decode_float_desc(&encoded).unwrap(), (&[][..], value));
    }
}

#[test]
fn test_bytes() {
    for input in [
        vec![],
        vec![0, 1],
        vec![0xff, 0xff],
        b"hello world".to_vec(),
    ] {
        let mut encoded = Vec::new();
        encode_compact_bytes(&mut encoded, &input);
        assert_eq!(
            decode_compact_bytes(&encoded).unwrap(),
            (&[][..], input.as_slice())
        );
    }
}

#[test]
fn test_time() {
    let value = parse_datetime("2011-11-11 11:11:11", &Utc, true, false)
        .unwrap()
        .time;
    let mut encoded = Vec::new();
    encode_mysql_time(&Utc, value, None, &mut encoded).unwrap();
    let mut tagged = vec![UINT_FLAG];
    tagged.extend_from_slice(&encoded);
    let (_, decoded) = decode_as_date_time(&tagged, TimeType::DateTime, Some(&Utc)).unwrap();
    assert_eq!(decoded, Datum::new_time(value));
    let value_encoded = encode_value(&[Datum::new_time(value)]).unwrap();
    assert_eq!(value_encoded[0], UINT_FLAG);
    assert_eq!(value_encoded.len(), 9);
    assert_eq!(estimate_value_size(&Datum::new_time(value)).unwrap(), 9);

    let mut timestamp = parse_datetime("2011-11-11 11:11:11", &Utc, true, false)
        .unwrap()
        .time;
    timestamp.set_kind(TimeType::Timestamp);
    let east_eight = FixedOffset::east_opt(8 * 60 * 60).unwrap();
    let encoded = encode_value_in_timezone(&east_eight, &[Datum::new_time(timestamp)]).unwrap();
    assert_eq!(
        decode_one_typed_in_timezone(
            &encoded,
            &FieldType::new(FieldTypeCode::Timestamp),
            Some(&east_eight)
        )
        .unwrap()
        .1,
        Datum::new_time(timestamp)
    );
}

#[test]
fn encode_timestamp_in_utc_skips_timezone_validation() {
    let invalid = Time::new(
        CoreTime::from_date(2000, 2, 30, 0, 0, 0, 0),
        TimeType::Timestamp,
        0,
    )
    .unwrap();
    let mut encoded = Vec::new();
    encode_mysql_time(&Utc, invalid, None, &mut encoded).unwrap();
    assert_eq!(encoded.len(), 8);

    let east_eight = FixedOffset::east_opt(8 * 60 * 60).unwrap();
    assert_eq!(
        encode_mysql_time(&east_eight, invalid, None, &mut Vec::new()),
        Err(CodecError::InvalidMysqlTimestamp(invalid))
    );
    let mut prefix = vec![3, 128, 0, 0, 0, 0, 0, 0, 42];
    assert!(encode_mysql_time(&east_eight, invalid, None, &mut prefix).is_err());
    assert!(
        prefix.is_empty(),
        "Go returns nil on timestamp conversion errors"
    );
    let fixed_zero = FixedOffset::east_opt(0).unwrap();
    assert_eq!(
        encode_mysql_time(&fixed_zero, invalid, None, &mut Vec::new()),
        Err(CodecError::InvalidMysqlTimestamp(invalid))
    );
    let session_fixed_zero = SessionTimeZone::Fixed {
        name: "+00:00".into(),
        offset_secs: 0,
    };
    assert_eq!(
        encode_mysql_time(&session_fixed_zero, invalid, None, &mut Vec::new()),
        Err(CodecError::InvalidMysqlTimestamp(invalid))
    );
}

#[test]
fn test_duration() {
    for nanos in [-1, 0, 1, 3_600_000_000_000] {
        let value = Datum::new_duration(MySqlDuration::from_nanoseconds(nanos, 6).unwrap());
        let encoded = encode_key(std::slice::from_ref(&value)).unwrap();
        assert_eq!(decode_one(&encoded).unwrap().1, value);
    }
}

#[test]
fn test_decimal() {
    for text in ["-123.45", "0", "12.340", "999999999.999"] {
        let value = Datum::new_decimal(Decimal::from_signed_literal(text));
        let encoded = encode_key(std::slice::from_ref(&value)).unwrap();
        assert_eq!(decode_one(&encoded).unwrap().1, value);
    }
}

#[test]
fn test_json() {
    for text in ["null", "true", "1", "1.5", "\"abc\"", "[1,2]", "{\"a\":1}"] {
        let value = Datum::new_json(BinaryJSON::parse(text).unwrap());
        let encoded = encode_value(std::slice::from_ref(&value)).unwrap();
        assert_eq!(decode_one(&encoded).unwrap().1, value);
    }
}

#[test]
fn test_cut() {
    let values = vec![
        Datum::Null,
        Datum::Int(-1),
        Datum::UInt(1),
        Datum::Real(1.25),
        Datum::new_bytes_datum(b"abc"),
        Datum::new_decimal(Decimal::from_signed_literal("1.2")),
        Datum::new_duration(MySqlDuration::from_nanoseconds(1, 6).unwrap()),
        Datum::new_json(BinaryJSON::parse("[1]").unwrap()),
        Datum::new_vector_float32(VectorFloat32::parse("[1,2]").unwrap()),
    ];
    let encoded = encode_value(&values).unwrap();
    let mut remain = encoded.as_slice();
    for value in values {
        let (one, next) = cut_one(remain).unwrap();
        assert_eq!(decode_one(one).unwrap().1, value);
        remain = next;
    }
    assert!(remain.is_empty());
}

#[test]
fn test_cut_one_error() {
    assert!(cut_one(&[]).is_err());
    assert!(cut_one(&[UINT_FLAG, 0]).is_err());
    assert!(cut_one(&[COMPACT_BYTES_FLAG, 6, 1, 2]).is_err());
    assert!(cut_one(&[JSON_FLAG, 0x7f]).is_err());
}

#[test]
fn test_set_raw_values() {
    let encoded = encode_value(&[Datum::Int(1), Datum::new_string_datum("abc")]).unwrap();
    let values = set_raw_values(&encoded, 2).unwrap();
    assert_eq!(values.len(), 2);
    assert_eq!(
        values.iter().map(Datum::as_raw_bytes).collect::<Vec<_>>(),
        vec![Some(&encoded[..2]), Some(&encoded[2..]),]
    );
}

#[test]
fn test_decode_one_to_chunk() {
    let float = FieldType::new(FieldTypeCode::Float);
    let encoded = encode_value(&[Datum::Real(1.25)]).unwrap();
    assert_eq!(
        decode_one_typed(&encoded, &float).unwrap().1,
        Datum::Float32(1.25)
    );

    let enum_type = FieldType::new(FieldTypeCode::Enum)
        .with_elems(["a", "b"])
        .with_collation(Collation::Utf8Mb4Bin);
    let encoded = encode_value(&[Datum::UInt(2)]).unwrap();
    assert_eq!(
        decode_one_typed(&encoded, &enum_type).unwrap().1,
        Datum::new_enum(tidb_datatype::MysqlEnum::new("b", 2), Collation::Utf8Mb4Bin)
    );

    let decimal_type = FieldType::new(FieldTypeCode::NewDecimal).with_decimal(2);
    let encoded =
        encode_value(&[Datum::new_decimal(Decimal::from_signed_literal("1.235"))]).unwrap();
    assert_eq!(
        decode_one_typed(&encoded, &decimal_type).unwrap().1,
        Datum::new_decimal(Decimal::from_signed_literal("1.24"))
    );

    let duration_type = FieldType::new(FieldTypeCode::Duration).with_decimal(2);
    let encoded = encode_value(&[Datum::new_duration(
        MySqlDuration::from_nanoseconds(1_000_000_000, 6).unwrap(),
    )])
    .unwrap();
    assert_eq!(
        decode_one_typed(&encoded, &duration_type).unwrap().1,
        Datum::new_duration(MySqlDuration::from_nanoseconds(1_000_000_000, 2).unwrap())
    );
}

#[test]
fn decode_byte_cells_preserves_selection_suffix_and_errors() {
    let field = varchar(Collation::Utf8Mb4Bin);
    let mut chunk = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(
        std::slice::from_ref(&field),
        16,
    );
    chunk.set_sel(Some(Vec::new()));
    for flag in [BYTES_FLAG, COMPACT_BYTES_FLAG] {
        let encode = if flag == BYTES_FLAG { encode_bytes } else { encode_compact_bytes };
        for length in [0, 1, 7, 8, 31, 32, 33, 4096] {
            let expected: Vec<_> = (0..length).map(|index| (0xff - index) as u8).collect();
            let mut input = vec![flag];
            encode(&mut input, &expected);
            input.push(NIL_FLAG);
            let row = chunk.num_rows();
            assert_eq!(
                decode_one_to_chunk(&input, &mut chunk, 0, &field, Some(&Utc)).unwrap(),
                &[NIL_FLAG],
            );
            assert_eq!(chunk.get_row(row).get_bytes(0).as_ref(), expected);
        }
    }

    let bad_padding = [BYTES_FLAG, 0, 0, 0, 0, 0, 0, 0, 1, 247];
    assert_eq!(
        decode_one_to_chunk(&bad_padding, &mut chunk, 0, &field, Some(&Utc)),
        Err(CodecError::InvalidEncoding("invalid bytes padding")),
    );
    assert_eq!(
        decode_one_to_chunk(&[COMPACT_BYTES_FLAG, 4, 0xff], &mut chunk, 0, &field, Some(&Utc)),
        Err(CodecError::InsufficientBytes),
    );
    let selection: Vec<_> = (0..16).collect();
    assert_eq!(chunk.sel(), Some(selection.as_slice()));
}

#[test]
fn decode_packed_json_and_vectors_preserves_payload_and_validates_before_append() {
    let json = FieldType::new(FieldTypeCode::Json);
    let vector = FieldType::new(FieldTypeCode::VectorFloat32);
    let cases = [
        (
            json,
            &[JSON_FLAG, 0x0c, 2, 0xc3, 0xa9][..],
            &[JSON_FLAG, 0x0c, 1, 0xff][..],
            "invalid binary JSON",
        ),
        (
            vector,
            &[VECTOR_FLOAT32_FLAG, 1, 0, 0, 0, 1, 0, 0xc0, 0x7f][..],
            &[VECTOR_FLOAT32_FLAG, 2, 0, 0, 0, 1, 0, 0xc0, 0x7f][..],
            "invalid vector float32",
        ),
    ];
    for (field, valid, invalid, message) in cases {
        let mut chunk = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(
            std::slice::from_ref(&field), 2,
        );
        chunk.set_sel(Some(Vec::new()));
        let mut input = valid.to_vec();
        input.push(NIL_FLAG);
        let rest = decode_one_to_chunk(&input, &mut chunk, 0, &field, Some(&Utc)).unwrap();
        assert_eq!(rest, &[NIL_FLAG]);
        assert_eq!(chunk.get_row(0).get_raw(0).as_ref(), &valid[1..]);
        assert_eq!(
            decode_one_to_chunk(invalid, &mut chunk, 0, &field, Some(&Utc)),
            Err(CodecError::InvalidEncoding(message)),
        );
        assert_eq!(chunk.num_rows(), 1);
        assert_eq!(chunk.sel(), Some(&[0][..]));
    }
}

#[test]
fn default_json_decoder_reuses_only_checked_object_metadata() {
    let field = FieldType::new(FieldTypeCode::Json);
    let mut chunk = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(
        std::slice::from_ref(&field), 2,
    );
    let mut decoder = ChunkValueDecoder::default();
    let object = |offset| {
        let members = (0..32)
            .map(|index| format!(r#""key{index:02}":{}"#, index + offset))
            .collect::<Vec<_>>()
            .join(",");
        BinaryJSON::parse(&format!("{{{members}}}")).unwrap()
    };
    let encode = |value: BinaryJSON| encode_value(&[Datum::Json(value)]).unwrap();
    for value in [object(0), object(9)] {
        let mut input = encode(value.clone());
        input.push(NIL_FLAG);
        let rest = decoder.decode_one(&input, &mut chunk, 0, &field, Some(&Utc)).unwrap();
        assert_eq!(rest, &[NIL_FLAG]);
        assert_eq!(chunk.get_row(chunk.num_rows() - 1).get_json(0), value);
    }

    let input = encode(object(18));
    let key_offset = 2 + u32::from_le_bytes(input[10..14].try_into().unwrap()) as usize;
    let mut invalid = input.clone();
    invalid[key_offset] = 0xff;
    let mut invalid_offset = input.clone();
    let last_entry = 2 + 8 + 32 * 6 + 31 * 5;
    invalid_offset[last_entry + 1..last_entry + 5].copy_from_slice(&u32::MAX.to_le_bytes());
    let mut invalid_float = input.clone();
    let float_offset = u32::from_le_bytes(input[last_entry + 1..last_entry + 5].try_into().unwrap()) as usize;
    invalid_float[last_entry] = tidb_datatype::JSON_TYPE_CODE_FLOAT64;
    invalid_float[2 + float_offset..2 + float_offset + 8]
        .copy_from_slice(&f64::NAN.to_le_bytes());
    for broken in [invalid, invalid_offset, invalid_float] {
        assert_eq!(
            decoder.decode_one(&broken, &mut chunk, 0, &field, Some(&Utc)),
            Err(CodecError::InvalidEncoding("invalid binary JSON")),
        );
        assert_eq!(chunk.num_rows(), 2);
    }

    // A permissive wire layout may point a key into the integer payloads.
    // Reusing the preceding prefix for that layout would miss later damage.
    let first_entry = 2 + 8 + 32 * 6;
    let first_value = u32::from_le_bytes(input[first_entry + 1..first_entry + 5].try_into().unwrap());
    let mut overlapping = input;
    overlapping[10..14].copy_from_slice(&first_value.to_le_bytes());
    overlapping[14..16].copy_from_slice(&1_u16.to_le_bytes());
    overlapping.push(NIL_FLAG);
    let mut decoder = ChunkValueDecoder::default();
    assert_eq!(
        decoder.decode_one(&overlapping, &mut chunk, 0, &field, Some(&Utc)),
        Ok(&[NIL_FLAG][..]),
    );
    overlapping[2 + first_value as usize] = 0xff;
    assert_eq!(
        decoder.decode_one(&overlapping, &mut chunk, 0, &field, Some(&Utc)),
        Err(CodecError::InvalidEncoding("invalid binary JSON")),
    );
    assert_eq!(chunk.num_rows(), 3);
}

#[test]
fn decode_duration_cells_retains_fractional_precision_errors() {
    let field = FieldType::new(FieldTypeCode::Duration).with_decimal(-2);
    let mut chunk = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(
        std::slice::from_ref(&field), 1,
    );
    let mut encoded = vec![DURATION_FLAG];
    encode_int(&mut encoded, -123_456_789);
    assert_eq!(
        decode_one_to_chunk(&encoded, &mut chunk, 0, &field, Some(&Utc)),
        Err(CodecError::InvalidEncoding("invalid duration")),
    );
    assert_eq!(chunk.num_rows(), 0);
}

#[test]
fn test_decode_one_typed_bit_width_panics_like_go() {
    let mut bit = FieldType::new(FieldTypeCode::Bit);
    bit.set_flen(0);
    let encoded = encode_value(&[Datum::UInt(1)]).unwrap();
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        decode_one_typed(&encoded, &bit).unwrap();
    }))
    .expect_err("Go panics for an invalid binary-literal byte size");
    let message = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str));
    assert_eq!(message, Some("Invalid byteSize"));
}

#[test]
fn test_hash_group() {
    let values = [Datum::Int(1), Datum::Null, Datum::Int(-1)];
    let encoded = hash_group_key(&values, &FieldType::new(FieldTypeCode::LongLong)).unwrap();
    assert_eq!(encoded.len(), values.len());
    assert_eq!(encoded[1], [NIL_FLAG]);
    assert_ne!(encoded[0], encoded[2]);
    assert_eq!(
        hash_group_key(
            &[Datum::UInt(u64::MAX)],
            &FieldType::new(FieldTypeCode::LongLong)
        )
        .unwrap()[0][0],
        VARINT_FLAG
    );
}

#[test]
fn test_decode_range() {
    let mut encoded = encode_key(&[Datum::Int(1)]).unwrap();
    encoded.push(MAX_FLAG);
    let (values, remain) = decode_range(&encoded, 2, None, None).unwrap();
    assert!(remain.is_empty());
    assert_eq!(values, [Datum::Int(1), Datum::MaxValue]);
}

#[test]
fn test_decode_range_restores_index_field_types() {
    let mut date = parse_datetime("2011-11-11 00:00:00", &Utc, true, false)
        .unwrap()
        .time;
    date.set_kind(TimeType::Date);
    let datetime = parse_datetime("2011-11-11 11:11:11", &Utc, true, false)
        .unwrap()
        .time;
    let mut timestamp = datetime;
    timestamp.set_kind(TimeType::Timestamp);
    let float = 1.234_567_890_123_f64;
    let double = 9.876_543_210_987_f64;
    let east_eight = SessionTimeZone::Fixed {
        name: "+08:00".into(),
        offset_secs: 8 * 60 * 60,
    };
    let mut encoded = encode_key_in_timezone(
        &east_eight,
        &[
            Datum::new_time(date),
            Datum::new_time(datetime),
            Datum::new_time(timestamp),
            Datum::new_real(float),
            Datum::new_real(double),
        ],
    )
    .unwrap();
    encoded.push(MAX_FLAG);
    let field_types = [
        FieldTypeCode::Date,
        FieldTypeCode::Datetime,
        FieldTypeCode::Timestamp,
        FieldTypeCode::Float,
        FieldTypeCode::Double,
    ];

    let (values, remain) =
        decode_range(&encoded, 6, Some(&field_types), Some(&east_eight)).unwrap();
    assert!(remain.is_empty());
    assert_eq!(
        values,
        [
            Datum::new_time(date),
            Datum::new_time(datetime),
            Datum::new_time(timestamp),
            Datum::new_float32_from_f64(float),
            Datum::new_real(double),
            Datum::MaxValue,
        ]
    );

    let error = decode_range(&encoded, 6, Some(&field_types[..4]), Some(&east_eight)).unwrap_err();
    assert_eq!(
        error.values,
        [
            Datum::new_time(date),
            Datum::new_time(datetime),
            Datum::new_time(timestamp),
            Datum::new_float32_from_f64(float),
        ]
    );
    assert_eq!(error.remainder, &encoded[4 * 9..]);
    assert_eq!(
        error.error,
        CodecError::InvalidEncoding("invalid length of index columns")
    );

    let mut invalid_terminal = encode_key(&[Datum::Int(1)]).unwrap();
    invalid_terminal.push(0x42);
    let error = decode_range(&invalid_terminal, 2, None, None).unwrap_err();
    assert_eq!(error.values, [Datum::Int(1)]);
    assert_eq!(error.remainder, &[0x42]);
    assert_eq!(
        error.error,
        CodecError::InvalidEncoding("invalid encoded range flag")
    );
}

#[test]
fn test_hash_chunk_row() {
    let integer = FieldType::new(FieldTypeCode::LongLong);
    let string = varchar(Collation::Utf8Mb4GeneralCi);
    let left = [Datum::Int(1), Datum::new_string_datum("a")];
    let equal = [Datum::Int(1), Datum::new_string_datum("A ")];
    let different = [Datum::Int(2), Datum::new_string_datum("a")];
    assert!(equal_chunk_row(
        &left,
        &[integer.clone(), string.clone()],
        &[0, 1],
        &equal,
        &[integer.clone(), string.clone()],
        &[0, 1]
    )
    .unwrap());
    assert!(!equal_chunk_row(
        &left,
        &[integer.clone(), string.clone()],
        &[0, 1],
        &different,
        &[integer, string],
        &[0, 1]
    )
    .unwrap());
}

#[test]
fn test_hash_chunk_columns() {
    let rows = vec![vec![Datum::Int(1)], vec![Datum::Null], vec![Datum::Int(2)]];
    let (all, nulls) = hash_column(
        &rows,
        &FieldType::new(FieldTypeCode::LongLong),
        0,
        None,
        false,
    )
    .unwrap();
    assert!(all.iter().all(Option::is_some));
    assert_eq!(nulls, [false, true, false]);
    let (selected, _) = hash_column(
        &rows,
        &FieldType::new(FieldTypeCode::LongLong),
        0,
        Some(&[true, false, true]),
        false,
    )
    .unwrap();
    assert!(selected[1].is_none());
}

#[test]
fn test_datum_hash_equals() {
    for (left, right, equal) in [
        (Datum::Int(1), Datum::Int(1), true),
        (
            Datum::new_decimal(Decimal::from_signed_literal("1.0")),
            Datum::new_decimal(Decimal::from_signed_literal("1.0")),
            true,
        ),
        (Datum::new_bytes_datum(b"a"), Datum::new_bytes_datum(b"b"), false),
    ] {
        assert_eq!(hash_code(&left) == hash_code(&right), equal);
    }
}

#[test]
fn test_encoder_new_collation_enabled() {
    let lower = Datum::new_collation_string_datum("a", Collation::Utf8Mb4GeneralCi);
    let upper = Datum::new_collation_string_datum("A ", Collation::Utf8Mb4GeneralCi);
    assert_eq!(
        Encoder::new(true).encode_key(std::slice::from_ref(&lower)),
        Encoder::new(true).encode_key(std::slice::from_ref(&upper))
    );
    assert_ne!(
        Encoder::new(false).encode_key(std::slice::from_ref(&lower)),
        Encoder::new(false).encode_key(std::slice::from_ref(&upper))
    );
}

#[test]
fn encode_value_uses_raw_string_bytes_without_encoder_collation_mode() {
    let collated = Datum::new_collation_string_datum("A ", Collation::Utf8Mb4GeneralCi);
    let plain = Datum::new_string_datum("A ");
    assert_eq!(
        encode_value(std::slice::from_ref(&collated)).unwrap(),
        encode_value(std::slice::from_ref(&plain)).unwrap()
    );
}

#[test]
fn hash_code_uses_raw_string_bytes_without_encoder_collation_mode() {
    let collated = Datum::new_collation_string_datum("A ", Collation::Utf8Mb4GeneralCi);
    let plain = Datum::new_string_datum("A ");
    assert_eq!(hash_code(&collated), hash_code(&plain));
}

#[test]
fn test_hash_group_key_collation() {
    let field_type = varchar(Collation::Utf8Mb4GeneralCi);
    assert_eq!(
        hash_group_key(&[Datum::new_string_datum("a")], &field_type).unwrap(),
        hash_group_key(&[Datum::new_string_datum("A ")], &field_type).unwrap()
    );
}

#[test]
fn test_hash_chunk_row_collation() {
    let field_type = varchar(Collation::Utf8Mb4GeneralCi);
    assert!(equal_chunk_row(
        &[Datum::new_string_datum("a")],
        std::slice::from_ref(&field_type),
        &[0],
        &[Datum::new_string_datum("A ")],
        std::slice::from_ref(&field_type),
        &[0],
    )
    .unwrap());
}

#[test]
fn test_hash_chunk_columns_collation() {
    let rows = vec![vec![Datum::new_string_datum("a")], vec![Datum::new_string_datum("A ")]];
    let (hashes, _) =
        hash_column(&rows, &varchar(Collation::Utf8Mb4GeneralCi), 0, None, false).unwrap();
    assert_eq!(hashes[0], hashes[1]);
}

#[test]
fn source_collation_keys_use_exact_name_and_runtime_mode() {
    let canonical =
        FieldType::new(FieldTypeCode::Varchar).with_collation_name("utf8mb4_general_ci");
    assert_eq!(
        canonical.runtime_collator_with_mode(true).key(b"a"),
        canonical.runtime_collator_with_mode(true).key(b"A ")
    );
    assert_ne!(
        canonical.runtime_collator_with_mode(false).key(b"a"),
        canonical.runtime_collator_with_mode(false).key(b"A ")
    );
    assert_eq!(
        canonical
            .runtime_collator_with_mode(false)
            .key(&[0xff, 0xfe]),
        vec![0xff, 0xfe]
    );
    assert_eq!(
        convert_by_collation(b"A ", &canonical),
        canonical.runtime_collator().key(b"A ")
    );

    for exact_name in ["UTF8MB4_GENERAL_CI", "unknown_collation"] {
        let field_type = FieldType::new(FieldTypeCode::Varchar).with_collation_name(exact_name);
        assert_eq!(
            convert_by_collation(&[0xff, 0xfe], &field_type),
            field_type.runtime_collator().key(&[0xff, 0xfe])
        );
        assert_eq!(
            field_type
                .runtime_collator_with_mode(false)
                .key(&[0xff, 0xfe]),
            vec![0xff, 0xfe]
        );
    }
}

#[test]
fn source_serialize_keys_modes_and_nulls() {
    let rows = vec![
        vec![Datum::Int(-1), Datum::new_string_datum("abc")],
        vec![Datum::Null, Datum::new_string_datum("x")],
    ];
    let (keys, nulls) = serialize_keys(
        &rows,
        &[0, 1],
        &[
            FieldType::new(FieldTypeCode::LongLong),
            varchar(Collation::Utf8Mb4Bin),
        ],
        &[
            SerializeMode::NeedSignFlag,
            SerializeMode::KeepVarColumnLength,
        ],
        None,
    )
    .unwrap();
    assert_eq!(keys.len(), 2);
    assert_eq!(nulls, [false, true]);
    assert_eq!(keys[0][0], INT_FLAG);
    assert_eq!(u32::from_le_bytes(keys[0][9..13].try_into().unwrap()), 3);
}

#[test]
fn source_type_null_columns_follow_their_cells() {
    // Go `SerializeKeys` runs `canSkip` per cell: only a NULL cell marks its
    // row, and another cell is a valid key without bytes.
    let null_type = FieldType::new(FieldTypeCode::Null);
    let cell = Datum::new_bytes_datum(Vec::new());
    let rows = vec![vec![cell.clone()], vec![Datum::Null]];
    let (keys, nulls) =
        serialize_keys(&rows, &[0], std::slice::from_ref(&null_type), &[SerializeMode::Normal], None).unwrap();
    assert_eq!(keys, vec![Vec::<u8>::new(); 2]);
    assert_eq!(nulls, [false, true]);

    let mut columnar = tidb_codec::SerializedJoinKeys::default();
    let chunk = {
        let mut chunk = tidb_chunk::chunk::Chunk::new(std::slice::from_ref(&null_type), 2, 2);
        chunk.append_datum(0, &cell);
        chunk.append_datum(0, &Datum::Null);
        chunk
    };
    let mut nulls = Vec::new();
    tidb_codec::JoinKeyColumns {
        indices: vec![0],
        types: vec![null_type.clone()],
        modes: vec![SerializeMode::Normal],
    }
    .serialize(&chunk, &[0, 1], None, &mut nulls, &mut columnar)
    .unwrap();
    assert!(columnar[0].is_empty());
    assert_eq!(nulls, [false, true]);
    assert_eq!(columnar.active_rows(), [(0, 0)]);

    // Go `EncodeHashChunkRowIdx` has no arm for the type, and
    // `HashChunkSelected` takes every row of it as NULL.
    assert_eq!(encode_hash_datum(&Datum::Null, &null_type).unwrap().1, Vec::<u8>::new());
    assert_eq!(
        encode_hash_datum(&cell, &null_type).unwrap_err().to_string(),
        "unsupport column type for encode 6"
    );
    let (hashed, nulls) = hash_column(&rows, &null_type, 0, None, false).unwrap();
    assert_eq!(hashed[0], hashed[1]);
    assert_eq!(nulls, [true, true]);
}

#[test]
fn source_enum_set_hash_modes() {
    let enum_value = Datum::new_enum(
        tidb_datatype::MysqlEnum::new("A", 1),
        Collation::Utf8Mb4GeneralCi,
    );
    let enum_string = FieldType::new(FieldTypeCode::Enum)
        .with_elems(["A"])
        .with_collation(Collation::Utf8Mb4GeneralCi);
    let enum_integer = enum_string
        .clone()
        .with_flags(FieldTypeFlags::ENUM_SET_AS_INT);
    assert_eq!(
        encode_hash_datum(&enum_value, &enum_string).unwrap().0,
        COMPACT_BYTES_FLAG
    );
    assert_eq!(
        encode_hash_datum(&enum_value, &enum_integer).unwrap().0,
        UVARINT_FLAG
    );

    let raw_enum_type = FieldType::new(FieldTypeCode::Enum)
        .with_elems([vec![0xff]])
        .with_collation_name("binary");
    let raw_enum = Datum::new_enum(
        tidb_datatype::MysqlEnum::new(vec![0xff], 1),
        Collation::Binary,
    );
    assert_eq!(
        encode_hash_datum(&raw_enum, &raw_enum_type).unwrap(),
        (COMPACT_BYTES_FLAG, vec![0xff])
    );

    let raw_set_type = FieldType::new(FieldTypeCode::Set)
        .with_elems([vec![0xfe]])
        .with_collation_name("binary");
    let raw_set = Datum::new_set(
        tidb_datatype::MysqlSet::new(vec![0xfe], 1),
        Collation::Binary,
    );
    assert_eq!(
        encode_hash_datum(&raw_set, &raw_set_type).unwrap(),
        (COMPACT_BYTES_FLAG, vec![0xfe])
    );
}

/// Source `TestBenchDaily`: keep all six benchmark operations executable in
/// the ordinary test profile so benchmark drift is caught before measurement.
#[test]
fn test_bench_daily() {
    let values = (0..100).map(Datum::Int).collect::<Vec<_>>();
    let encoded = encode_value(&values).unwrap();
    assert_eq!(decode(&encoded, 100).unwrap().len(), 100);
    assert_eq!(decode(&encoded, 1).unwrap().len(), 100);

    let mut with_capacity = Vec::with_capacity(8);
    encode_int(&mut with_capacity, 10);
    let mut without_capacity = Vec::new();
    encode_int(&mut without_capacity, 10);
    assert_eq!(with_capacity, without_capacity);

    let decimal = Decimal::from_signed_literal("1211.1211113");
    let mut decimal_bytes = Vec::new();
    encode_decimal_fixed(&mut decimal_bytes, &decimal, 0, 0).unwrap();
    assert_eq!(decode_decimal(&decimal_bytes).unwrap().1, decimal);

    let mut raw = vec![BYTES_FLAG];
    encode_bytes(&mut raw, b"a");
    assert_eq!(
        decode_one_typed(&raw, &FieldType::new(FieldTypeCode::LongLong))
            .unwrap()
            .1,
        Datum::new_bytes_datum(b"a")
    );
}
