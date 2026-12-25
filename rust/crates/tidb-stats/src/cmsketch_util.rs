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

//! Go `pkg/statistics/cmsketch_util.go`: decoding an encoded TopN value.

use chrono::TimeZone;
use tidb_codec::decode_one;
use tidb_datatype::{Datum, FieldType};

/// Go `topNMetaToDatum` (a17d9ca1220): an index TopN value stays bytes; a
/// column value decodes in its flattened form (ENUM, SET and BIT as their
/// numeric value, times as a packed integer, `TypeFloat` as a float64) and
/// `Unflatten` restores the kind the column's own values carry, which
/// matters because Datum comparison dispatches on kind.
///
/// # Errors
///
/// The value does not decode, or does not unflatten into the field type.
pub fn top_n_meta_to_datum<TZ: TimeZone>(
    encoded_value: &[u8],
    field_type: &FieldType,
    is_index: bool,
    timezone: Option<&TZ>,
) -> Result<Datum, TopNDecodeError> {
    if is_index {
        return Ok(Datum::Bytes(encoded_value.to_vec()));
    }
    let datum = decode_one(encoded_value).map_err(TopNDecodeError::Codec)?.1;
    tidb_tablecodec::unflatten_datum_in_time_zone(datum, field_type, timezone).map_err(TopNDecodeError::Unflatten)
}

/// Go `DecodeColumnTopNValue`: a column's TopN value for a reader that needs
/// a string's comparison bytes, which stay as they are stored.
///
/// # Errors
///
/// As [`top_n_meta_to_datum`].
pub fn decode_column_top_n_value<TZ: TimeZone>(
    encoded: &[u8],
    field_type: &FieldType,
    timezone: Option<&TZ>,
) -> Result<Datum, TopNDecodeError> {
    let datum = decode_one(encoded).map_err(TopNDecodeError::Codec)?.1;
    if field_type.code().is_string() {
        return Ok(datum);
    }
    tidb_tablecodec::unflatten_datum_in_time_zone(datum, field_type, timezone).map_err(TopNDecodeError::Unflatten)
}

/// Why [`top_n_meta_to_datum`] failed.
#[derive(Debug)]
pub enum TopNDecodeError {
    /// Go `codec.DecodeOne`.
    Codec(tidb_codec::CodecError),
    /// Go `tablecodec.Unflatten`.
    Unflatten(tidb_tablecodec::TableRowError),
}

impl std::fmt::Display for TopNDecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Codec(error) => error.fmt(f),
            Self::Unflatten(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for TopNDecodeError {}
