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

//! Source-backed typed scalar checks for `pkg/util/codec.DecodeOne`.

use tidb_codec::{
    cut_one, decode_one, encode_bytes, encode_compact_bytes, encode_float, encode_int, encode_uint,
    encode_value, encode_varint, CodecError, BYTES_FLAG, COMPACT_BYTES_FLAG, DECIMAL_FLAG,
    FLOAT_FLAG, INT_FLAG, MAX_FLAG, NIL_FLAG, UINT_FLAG, UVARINT_FLAG, VARINT_FLAG,
};
use tidb_datatype::{BinaryJSON, Datum, Decimal, MySqlDuration, VectorFloat32};

fn decode(encoded: &[u8]) -> Result<Datum, CodecError> {
    let (remain, value) = decode_one(encoded)?;
    assert!(remain.is_empty());
    Ok(value)
}

#[test]
fn decode_one_source_scalar_rows_materialize_losslessly() {
    // Go source: pkg/util/codec/codec.go::DecodeOne (1342-1415).  The
    // schema-independent subset maps exactly to the currently ported Datum
    // variants; no temporal, JSON, vector, or enum/set conversion is guessed.
    assert_eq!(decode(&[NIL_FLAG]).unwrap(), Datum::Null);
    assert_eq!(
        decode(&[MAX_FLAG]),
        Err(CodecError::InvalidKeyFlag(MAX_FLAG))
    );

    let mut encoded = vec![INT_FLAG];
    encode_int(&mut encoded, -42);
    assert_eq!(decode(&encoded).unwrap(), Datum::new_int(-42));

    let mut encoded = vec![UINT_FLAG];
    encode_uint(&mut encoded, u64::MAX);
    assert_eq!(decode(&encoded).unwrap(), Datum::new_uint(u64::MAX));

    let mut encoded = vec![VARINT_FLAG];
    encode_varint(&mut encoded, -123);
    assert_eq!(decode(&encoded).unwrap(), Datum::new_int(-123));

    let encoded = vec![UVARINT_FLAG, 0xac, 0x02];
    assert_eq!(decode(&encoded).unwrap(), Datum::new_uint(300));

    let mut encoded = vec![FLOAT_FLAG];
    encode_float(&mut encoded, 1.25);
    assert_eq!(decode(&encoded).unwrap(), Datum::new_real(1.25));

    let mut encoded = vec![BYTES_FLAG];
    encode_bytes(&mut encoded, b"binary\0bytes");
    assert_eq!(
        decode(&encoded).unwrap(),
        Datum::new_bytes_datum(b"binary\0bytes")
    );

    let mut encoded = vec![COMPACT_BYTES_FLAG];
    encode_compact_bytes(&mut encoded, b"compact");
    assert_eq!(decode(&encoded).unwrap(), Datum::new_bytes_datum(b"compact"));

    let decimal = Decimal::from_literal("12.340");
    let mut encoded = vec![DECIMAL_FLAG];
    tidb_codec::encode_decimal_fixed(&mut encoded, &decimal, 5, 3).unwrap();
    assert_eq!(decode(&encoded).unwrap(), Datum::new_decimal(decimal));
}

#[test]
fn decode_one_source_rejects_malformed_typed_values() {
    assert_eq!(
        decode(&[tidb_codec::DURATION_FLAG, 0, 0, 0, 0, 0, 0, 0]),
        Err(CodecError::InsufficientBytes)
    );
    assert_eq!(
        decode(&[tidb_codec::JSON_FLAG]),
        Err(CodecError::InsufficientBytes)
    );
    assert_eq!(
        decode(&[INT_FLAG, 0, 0, 0, 0, 0, 0, 0]),
        Err(CodecError::InsufficientBytes)
    );
}

#[test]
fn decode_one_source_materializes_duration_json_and_vector() {
    let duration = MySqlDuration::from_raw_parts(1_230_000_000, 2);
    let json = BinaryJSON::parse(r#"{"n":7}"#).unwrap();
    let vector = VectorFloat32::must_create(vec![-1.25, 0.0, 3.5]);
    let values = [
        Datum::new_duration(duration),
        Datum::new_json(json.clone()),
        Datum::new_vector_float32(vector.clone()),
    ];
    let encoded = encode_value(&values).unwrap();

    let mut remain = encoded.as_slice();
    let mut decoded = Vec::new();
    while !remain.is_empty() {
        let (next, value) = decode_one(remain).unwrap();
        decoded.push(value);
        remain = next;
    }

    assert_eq!(
        decoded,
        vec![
            // Go DecodeOne deliberately restores duration values at MaxFsp.
            Datum::new_duration(MySqlDuration::from_raw_parts(1_230_000_000, 6)),
            Datum::new_json(json),
            Datum::new_vector_float32(vector),
        ]
    );
}

#[test]
fn cut_one_source_rejects_a_bare_max_sentinel() {
    assert_eq!(cut_one(&[MAX_FLAG]), Err(CodecError::InvalidKeyFlag(MAX_FLAG)));
}
