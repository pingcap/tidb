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

//! Source-derived checks for `types.PeekBytesAsJSON`.

use tidb_codec::{peek_bytes_as_json, CodecError};
use tidb_datatype::{
    JSON_TYPE_CODE_ARRAY, JSON_TYPE_CODE_DATE, JSON_TYPE_CODE_DURATION, JSON_TYPE_CODE_OBJECT,
    JSON_TYPE_CODE_OPAQUE,
};

#[test]
fn json_container_and_opaque_boundaries_follow_source_sizes() {
    // Empty large object: element-count=0, total-size=8 (the two uint32
    // header fields). The size excludes the type byte.
    let object = [JSON_TYPE_CODE_OBJECT, 0, 0, 0, 0, 8, 0, 0, 0];
    // Opaque values are type + opaque type id + uvarint length + bytes.
    let opaque = [JSON_TYPE_CODE_OPAQUE, 0xf5, 3, b'x', b'y', b'z'];
    // duration ::= uint64 uint32; date, datetime and timestamp are uint64.
    let duration = [&[JSON_TYPE_CODE_DURATION][..], &[0; 12]].concat();
    let date = [&[JSON_TYPE_CODE_DATE][..], &[0; 8]].concat();
    for document in [&object[..], &opaque, &duration, &date] {
        let followed = [document, &[1, 2]].concat();
        assert_eq!(peek_bytes_as_json(&followed), Ok(document.len()));
        assert_eq!(
            peek_bytes_as_json(&document[..document.len() - 1]),
            Err(CodecError::InsufficientBytes)
        );
    }
}

#[test]
fn json_boundaries_reject_unknown_or_short_physical_payloads() {
    assert_eq!(
        peek_bytes_as_json(&[JSON_TYPE_CODE_ARRAY, 0, 0, 0]),
        Err(CodecError::InsufficientBytes)
    );
    assert_eq!(
        peek_bytes_as_json(&[JSON_TYPE_CODE_OBJECT, 0, 0, 0, 0, 7, 0, 0, 0]),
        Err(CodecError::InvalidEncoding(
            "JSON container size is smaller than its header"
        ))
    );
    assert_eq!(
        peek_bytes_as_json(&[0xff]),
        Err(CodecError::InvalidEncoding("unknown JSON type code"))
    );
}

/// Go `pkg/types/json_binary_test.go::TestFunctions`' `PeekBytesAsJSON`
/// cases, and the length of each kind of document before other bytes.
#[test]
fn a_document_ends_where_its_length_says() {
    for document in ["null", "true", "1", "1.5", r#""hello""#, "[1,2]", r#"{"a":1}"#] {
        let mut encoded = tidb_datatype::BinaryJSON::parse(document).unwrap().encoded();
        let length = encoded.len();
        assert_eq!(peek_bytes_as_json(&encoded), Ok(length), "{document}");
        encoded.extend_from_slice(b"suffix");
        assert_eq!(peek_bytes_as_json(&encoded), Ok(length), "{document}");
    }
    assert!(peek_bytes_as_json(b"\\bfnrtuz0").is_err());
    assert!(peek_bytes_as_json(b"").is_err());
}
