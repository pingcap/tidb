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

//! Go `pkg/server/internal/dump`: the length-encoded integers and strings and
//! the temporal values the wire protocol writes.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use tidb_datatype::{Time, TimeType};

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

/// Go `dump.LengthEncodedInt` on the stack: the bytes and how many are used,
/// which Go counts apart in `LengthEncodedIntSize`.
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

/// Go `LengthEncodedString` of the bytes `append` adds to `buffer`: the value
/// is written once, straight into the packet, behind its length.
#[inline]
pub fn append_length_encoded_with<R>(
    buffer: &mut Vec<u8>,
    append: impl FnOnce(&mut Vec<u8>) -> R,
) -> R {
    // One byte holds the length of a value of up to 250 bytes.
    let start = buffer.len();
    buffer.push(0);
    let result = append(buffer);
    let value_len = buffer.len() - start - 1;
    if value_len <= 250 {
        buffer[start] = value_len as u8;
    } else {
        let (prefix, prefix_len) = length_encoded_int(value_len as u64);
        let value_end = buffer.len();
        buffer.resize(value_end + prefix_len - 1, 0);
        buffer.copy_within(start + 1..value_end, start + prefix_len);
        buffer[start..start + prefix_len].copy_from_slice(&prefix[..prefix_len]);
    }
    result
}

/// Go `BinaryTime`: a TIME value of `nanoseconds` in the binary protocol.
pub fn binary_time(buffer: &mut Vec<u8>, nanoseconds: i64) {
    const MICROSECOND: i64 = 1_000;
    const SECOND: i64 = 1_000_000 * MICROSECOND;
    const MINUTE: i64 = 60 * SECOND;
    const HOUR: i64 = 60 * MINUTE;
    const DAY: i64 = 24 * HOUR;

    if nanoseconds == 0 {
        buffer.push(0);
        return;
    }
    let mut data = [0; 13];
    data[0] = 12;
    let mut dur = nanoseconds;
    if dur < 0 {
        data[1] = 1;
        dur = dur.wrapping_neg();
    }
    data[2] = (dur / DAY) as u8;
    dur %= DAY;
    data[6] = (dur / HOUR) as u8;
    dur %= HOUR;
    data[7] = (dur / MINUTE) as u8;
    dur %= MINUTE;
    data[8] = (dur / SECOND) as u8;
    dur %= SECOND;
    if dur == 0 {
        data[0] = 8;
        buffer.extend_from_slice(&data[..9]);
        return;
    }
    data[9..].copy_from_slice(&((dur / MICROSECOND) as u32).to_le_bytes());
    buffer.extend_from_slice(&data);
}

/// Go `BinaryDateTime`: a DATE, DATETIME or TIMESTAMP value in the binary
/// protocol, in the shortest form that keeps it. A DATE has no time part.
pub fn binary_date_time(buffer: &mut Vec<u8>, time: Time) {
    if time.is_zero() {
        buffer.push(0);
        return;
    }
    let core = time.core_time();
    let (hour, minute, second) = time.clock();
    let length = if time.kind() == TimeType::Date {
        4
    } else if core.microsecond() != 0 {
        11
    } else if (hour, minute, second) != (0, 0, 0) {
        7
    } else {
        4
    };
    let [year_low, year_high] = (core.year() as u16).to_le_bytes();
    let [us0, us1, us2, us3] = core.microsecond().to_le_bytes();
    let data = [
        length as u8,
        year_low,
        year_high,
        core.month(),
        core.day(),
        hour,
        minute,
        second,
        us0,
        us1,
        us2,
        us3,
    ];
    buffer.extend_from_slice(&data[..=length]);
}
