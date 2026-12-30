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

//! Dependency-closed encoding decisions from `pkg/util/rowcodec/encoder.go`.
//!
//! This module owns only the new-row metadata and opaque payload boundary. A
//! caller supplies already encoded bytes for each column; typed `Datum`
//! conversion, schema/time-zone handling, checksum handles, and error-policy
//! integration remain outside this leaf. Keeping those boundaries explicit is
//! important: a row byte layout is not a substitute for a typed row codec.

use crate::{ROW_CODEC_VERSION, ROW_FLAG_LARGE, ROW_HEADER_LEN};

pub(crate) fn row_header(
    large: bool,
    not_null_count: usize,
    null_count: usize,
) -> [u8; ROW_HEADER_LEN] {
    let flags = if large { ROW_FLAG_LARGE } else { 0 };
    let [not_null_lo, not_null_hi] = (not_null_count as u16).to_le_bytes();
    let [null_lo, null_hi] = (null_count as u16).to_le_bytes();
    [
        ROW_CODEC_VERSION,
        flags,
        not_null_lo,
        not_null_hi,
        null_lo,
        null_hi,
    ]
}

/// Appends the compact little-endian signed payload used by rowcodec.
///
/// This is deliberately distinct from [`tidb_codec::encode_int`], which is the
/// fixed-width mem-comparable key encoding. The rowcodec encoder chooses the
/// shortest 1/2/4/8-byte two's-complement representation.
pub fn encode_raw_int(buffer: &mut Vec<u8>, value: i64) {
    if let Ok(value) = i8::try_from(value) {
        buffer.push(value as u8);
    } else if let Ok(value) = i16::try_from(value) {
        buffer.extend_from_slice(&value.to_le_bytes());
    } else if let Ok(value) = i32::try_from(value) {
        buffer.extend_from_slice(&value.to_le_bytes());
    } else {
        buffer.extend_from_slice(&value.to_le_bytes());
    }
}

/// Appends the compact little-endian unsigned payload used by rowcodec.
///
/// This is deliberately distinct from [`tidb_codec::encode_uint`], which is the
/// fixed-width mem-comparable key encoding. The rowcodec encoder chooses the
/// shortest 1/2/4/8-byte representation.
pub fn encode_raw_uint(buffer: &mut Vec<u8>, value: u64) {
    if let Ok(value) = u8::try_from(value) {
        buffer.push(value);
    } else if let Ok(value) = u16::try_from(value) {
        buffer.extend_from_slice(&value.to_le_bytes());
    } else if let Ok(value) = u32::try_from(value) {
        buffer.extend_from_slice(&value.to_le_bytes());
    } else {
        buffer.extend_from_slice(&value.to_le_bytes());
    }
}
