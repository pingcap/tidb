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

//! Go `pkg/server/internal/dump`: the length-encoded integers and strings
//! the text protocol writes, and one text row's framing.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

/// The text-protocol marker for a SQL `NULL` value.
pub const NULL_MARKER: u8 = 0xfb;

/// Appends a MySQL length-encoded integer to `buffer`.
///
/// Values up to 250 use one byte. Larger values use the little-endian `0xfc`,
/// `0xfd`, or `0xfe` forms defined by the MySQL text protocol. The `0xfb`
/// marker is reserved for `NULL` and is therefore never emitted for an
/// integer.
#[inline]
pub fn append_length_encoded_int(buffer: &mut Vec<u8>, value: u64) {
    if value <= 250 {
        buffer.push(value as u8);
        return;
    }
    let (bytes, len) = length_encoded_int(value);
    buffer.extend_from_slice(&bytes[..len]);
}

/// Go `dump.LengthEncodedInt` on the stack: the bytes and how many are used.
#[inline]
#[must_use]
pub fn length_encoded_int(value: u64) -> ([u8; 9], usize) {
    let mut bytes = [0; 9];
    let (marker, len) = match value {
        0..=250 => {
            bytes[0] = value as u8;
            return (bytes, 1);
        }
        251..=0xffff => (0xfc, 3),
        0x1_0000..=0xff_ffff => (0xfd, 4),
        _ => (0xfe, 9),
    };
    bytes[0] = marker;
    bytes[1..len].copy_from_slice(&value.to_le_bytes()[..len - 1]);
    (bytes, len)
}

/// Appends an optional byte string in MySQL's length-encoded form.
pub fn append_length_encoded_bytes(buffer: &mut Vec<u8>, value: Option<&[u8]>) {
    match value {
        None => buffer.push(NULL_MARKER),
        Some(bytes) => {
            append_length_encoded_int(buffer, bytes.len() as u64);
            buffer.extend_from_slice(bytes);
        }
    }
}

/// Encodes one text-protocol row from already formatted value bytes.
///
/// Typed TiDB datum projection is owned by the server result writer, while
/// charset conversion is owned by the result-set stream. This primitive owns
/// only the wire framing around each already-formatted value, including SQL
/// `NULL`.
pub fn encode_text_row(values: &[Option<&[u8]>]) -> Vec<u8> {
    let mut encoded = Vec::new();
    for value in values {
        append_length_encoded_bytes(&mut encoded, *value);
    }
    encoded
}
