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

//! Where an encoded `types.BinaryJSON` document ends.

use crate::CodecError;
use tidb_datatype::{
    JSON_TYPE_CODE_ARRAY, JSON_TYPE_CODE_DATE, JSON_TYPE_CODE_DATETIME, JSON_TYPE_CODE_DURATION,
    JSON_TYPE_CODE_FLOAT64, JSON_TYPE_CODE_INT64, JSON_TYPE_CODE_LITERAL, JSON_TYPE_CODE_OBJECT,
    JSON_TYPE_CODE_OPAQUE, JSON_TYPE_CODE_STRING, JSON_TYPE_CODE_TIMESTAMP, JSON_TYPE_CODE_UINT64,
};

/// Go `types.PeekBytesAsJSON`: the length of the BinaryJSON document at the
/// start of `input`, its type byte included.
#[inline]
pub fn peek_bytes_as_json(input: &[u8]) -> Result<usize, CodecError> {
    let &type_code = input.first().ok_or(CodecError::InsufficientBytes)?;
    let length = match type_code {
        JSON_TYPE_CODE_OBJECT | JSON_TYPE_CODE_ARRAY => {
            // `BinaryJSON.Value` stores element-count and total-size headers;
            // the total size includes those eight bytes but excludes type.
            let header = input.get(1..9).ok_or(CodecError::InsufficientBytes)?;
            let size = u32::from_le_bytes(
                header[4..8]
                    .try_into()
                    .expect("fixed-size JSON header slice"),
            ) as usize;
            if size < 8 {
                return Err(CodecError::InvalidEncoding(
                    "JSON container size is smaller than its header",
                ));
            }
            1 + size
        }
        JSON_TYPE_CODE_STRING => {
            1 + peek_prefixed_len(input.get(1..).unwrap_or_default())?
        }
        JSON_TYPE_CODE_INT64
        | JSON_TYPE_CODE_UINT64
        | JSON_TYPE_CODE_FLOAT64
        | JSON_TYPE_CODE_DATE
        | JSON_TYPE_CODE_DATETIME
        | JSON_TYPE_CODE_TIMESTAMP => 1 + 8,
        JSON_TYPE_CODE_LITERAL => 1 + 1,
        JSON_TYPE_CODE_OPAQUE => {
            1 + 1 + peek_prefixed_len(input.get(2..).ok_or(CodecError::InsufficientBytes)?)?
        }
        JSON_TYPE_CODE_DURATION => 1 + 12,
        _ => return Err(CodecError::InvalidEncoding("unknown JSON type code")),
    };
    if length > input.len() {
        return Err(CodecError::InsufficientBytes);
    }
    Ok(length)
}

/// The length of a value behind its `binary.Uvarint` length.
fn peek_prefixed_len(input: &[u8]) -> Result<usize, CodecError> {
    let (value, length) = crate::number::decode_uvarint(input)?;
    if length > value.len() as u64 {
        return Err(CodecError::InsufficientBytes);
    }
    Ok(input.len() - value.len() + length as usize)
}
