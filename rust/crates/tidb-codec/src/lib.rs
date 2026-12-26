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

//! TiDB's dependency-closed mem-comparable scalar and datum-key codec.
//!
//! This crate translates the production formats consumed by row handles. It
//! intentionally contains no opaque fixture-only handle representation.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

mod bytes;
mod datum;
mod decimal;
mod duration;
mod error;
mod float;
mod join_keys;
mod json;
mod number;
mod package;
mod temporal;
mod value;

pub use bytes::{
    decode_bytes, decode_bytes_desc, decode_compact_bytes, encode_bytes, encode_bytes_desc,
    encode_bytes_ext, encode_compact_bytes, encoded_bytes_len, skip_bytes, split_cut_bytes,
};
pub use datum::{
    append_value_in_timezone, append_value_refs_in_timezone, cut_one, decode, decode_one,
    decode_range, encode_key, encode_key_in_timezone, encode_value,
    encode_value_as_bytes_in_timezone, encode_value_in_timezone, encode_value_in_timezone_with_error,
    encode_value_refs_in_timezone,
    estimate_value_size, hash_code,
    pre_realloc_size, pre_realloc_size_for_refs, DecodeRangeError,
    Encoder,
    BYTES_FLAG, COMPACT_BYTES_FLAG, DECIMAL_FLAG, DURATION_FLAG, FLOAT_FLAG, INT_FLAG, JSON_FLAG,
    MAX_FLAG, NIL_FLAG, UINT_FLAG, UVARINT_FLAG, VARINT_FLAG, VECTOR_FLOAT32_FLAG,
};
pub(crate) use decimal::decimal_encoded_len;
pub use decimal::{decode_decimal, encode_decimal_fixed};
pub use duration::{
    decode_duration, encode_duration, RawDuration, RawDurationParts, MAX_DURATION_FSP,
};
pub use error::CodecError;
pub use float::{decode_float, decode_float_desc, encode_float, encode_float_desc};
pub use join_keys::{JoinKeyColumns, SerializedJoinKeys};
pub use json::{
    decode_json, peek_json_len, RawJson, RawJsonTemporal, RawJsonTemporalKind,
    JSON_TYPE_CODE_ARRAY, JSON_TYPE_CODE_DATE, JSON_TYPE_CODE_DATETIME, JSON_TYPE_CODE_DURATION,
    JSON_TYPE_CODE_FLOAT64, JSON_TYPE_CODE_INT64, JSON_TYPE_CODE_LITERAL, JSON_TYPE_CODE_OBJECT,
    JSON_TYPE_CODE_OPAQUE, JSON_TYPE_CODE_STRING, JSON_TYPE_CODE_TIMESTAMP, JSON_TYPE_CODE_UINT64,
};
pub use number::{
    decode_cmp_uint_to_int, decode_comparable_uvarint, decode_comparable_varint, decode_int,
    decode_int_desc, decode_uint, decode_uint_desc, decode_uvarint, decode_varint,
    encode_comparable_uvarint, encode_comparable_varint, encode_int, encode_int_desc,
    encode_int_to_cmp_uint, encode_uint, encode_uint_desc, encode_uvarint, encode_varint,
};
pub use package::{
    append_hash_datum, append_hash_group_key_in_timezone, convert_by_collation, convert_by_collation_string,
    cut_column_id, decode_as_date_time, decode_as_float32, decode_one_to_chunk, decode_one_typed, ChunkValueDecoder,
    decode_one_typed_in_timezone, encode_hash_datum, encode_mysql_time, equal_chunk_row, hash_column,
    hash_group_key, hash_group_key_in_timezone, hash_row, serialize_keys, set_raw_values,
    HashColumnOutput, SerializeMode,
};
pub(crate) use package::{value_size_of_signed_int, value_size_of_unsigned_int};
pub use temporal::{decode_packed_time, encode_packed_time};
pub use value::{
    decode_default_row, decode_default_rows, decode_value, RawValue, VALUE_BYTES_FLAG,
    VALUE_COMPACT_BYTES_FLAG, VALUE_DECIMAL_FLAG, VALUE_DURATION_FLAG, VALUE_FLOAT_FLAG,
    VALUE_INT_FLAG, VALUE_JSON_FLAG, VALUE_MAX_FLAG, VALUE_NIL_FLAG, VALUE_UINT_FLAG,
    VALUE_UVARINT_FLAG, VALUE_VARINT_FLAG, VALUE_VECTOR_FLOAT32_FLAG,
};

#[cfg(test)]
mod tests;
