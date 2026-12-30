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

//! Source-shaped tests for the dependency-closed part of
//! `pkg/util/rowcodec/decoder.go`.

use tidb_rowcodec::{decode_raw_int, decode_raw_uint, encode_raw_int, encode_raw_uint, RawRowValue, RowDecodeError, RowDecoder, RowLayout, ROW_CODEC_VERSION, RowChecksumPolicy, encode_row};
use tidb_datatype::Datum;

/// Encodes a row whose values are already in their column's stored form.
fn encode(columns: &[(i64, Option<&[u8]>)], buffer: &mut Vec<u8>) {
    let ids: Vec<i64> = columns.iter().map(|(id, _)| *id).collect();
    let values: Vec<Datum> =
        columns.iter().map(|(_, value)| value.map_or(Datum::Null, |bytes| Datum::new_bytes_datum(bytes.to_vec()))).collect();
    encode_row(None, &ids, &values, &RowChecksumPolicy::None, buffer).unwrap();
}

#[test]
fn raw_decoder_looks_up_sorted_partitions_without_typed_schema_state() {
    let mut encoded = Vec::new();
    encode(&[(8, Some(b"right")), (2, None), (4, Some(b"left")), (1, None)], &mut encoded);
    encoded.extend_from_slice(b"suffix");

    let (decoder, remainder) = RowDecoder::parse(&encoded).expect("source row decoding");
    assert_eq!(remainder, b"suffix");
    assert!(matches!(
        decoder.column(4),
        Ok(RawRowValue::NotNull {
            index: 0,
            bytes
        }) if bytes == b"left"
    ));
    assert!(matches!(
        decoder.column(8),
        Ok(RawRowValue::NotNull {
            index: 1,
            bytes
        }) if bytes == b"right"
    ));
    assert_eq!(decoder.column(1), Ok(RawRowValue::Null));
    assert_eq!(decoder.column(2), Ok(RawRowValue::Null));
    assert_eq!(decoder.column(3), Ok(RawRowValue::Missing));
    assert_eq!(decoder.column(-1), Ok(RawRowValue::Missing));
    assert_eq!(
        decoder.layout().header(),
        RowLayout::parse(&encoded).unwrap().0.header()
    );
}

#[test]
fn raw_decoder_preserves_compact_signed_and_unsigned_widths() {
    let signed = [i64::MIN, -32_769, -129, -1, 0, 127, 128, 32_768, i64::MAX];
    for value in signed {
        let mut encoded = Vec::new();
        encode_raw_int(&mut encoded, value);
        assert_eq!(decode_raw_int(&encoded), Ok(value), "signed value {value}");
    }

    let unsigned = [0_u64, 255, 256, 65_535, 65_536, u64::MAX];
    for value in unsigned {
        let mut encoded = Vec::new();
        encode_raw_uint(&mut encoded, value);
        assert_eq!(
            decode_raw_uint(&encoded),
            Ok(value),
            "unsigned value {value}"
        );
    }
}

#[test]
fn raw_decoder_default_branch_ignores_bytes_after_eight() {
    let payload = [1, 2, 3, 4, 5, 6, 7, 8, 0xff];
    assert_eq!(decode_raw_int(&payload), Ok(0x0807_0605_0403_0201));
    assert_eq!(decode_raw_uint(&payload), Ok(0x0807_0605_0403_0201));
}

#[test]
#[should_panic]
fn raw_signed_decoder_short_default_branch_panics_like_go() {
    let _ = decode_raw_int(&[0; 3]);
}

#[test]
#[should_panic]
fn raw_unsigned_decoder_short_default_branch_panics_like_go() {
    let _ = decode_raw_uint(&[0; 7]);
}

#[test]
fn raw_decoder_keeps_row_layout_boundary_errors_typed() {
    assert_eq!(
        RowDecoder::parse(&[ROW_CODEC_VERSION - 1, 0, 0, 0, 0, 0]),
        Err(RowDecodeError::Layout(
            tidb_rowcodec::RowCodecError::InvalidCodecVersion {
                found: ROW_CODEC_VERSION - 1,
            }
        ))
    );

}

#[test]
#[should_panic]
fn raw_decoder_truncated_data_panics_like_go() {
    let mut truncated = vec![ROW_CODEC_VERSION, 0, 1, 0, 0, 0, 7];
    truncated.extend_from_slice(&1_u16.to_le_bytes());
    let _ = RowDecoder::parse(&truncated);
}
