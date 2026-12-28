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

//! Canonical TiDB table, record, index, and meta-key codec.

use std::borrow::Cow;
use std::fmt;

use tidb_datatype::Datum;

use tidb_codec::{decode_bytes, decode_compact_bytes, BYTES_FLAG, COMPACT_BYTES_FLAG};
use tidb_codec::{decode_one, encode_key, INT_FLAG};
use tidb_codec::{decode_int, decode_uint, encode_int, encode_int_to_cmp_uint};
use tidb_codec::CodecError;


/// Leading byte of every encoded table record or index key.
pub const TABLE_PREFIX: &[u8] = b"t";
/// Leading byte of every encoded TiDB metadata key.
pub const META_PREFIX: &[u8] = b"m";
const RECORD_PREFIX: &[u8] = b"_r";
const INDEX_PREFIX: &[u8] = b"_i";
pub(crate) const ID_LEN: usize = 8;
const PREFIX_LEN: usize = 1 + ID_LEN + 2;
/// Go `kv.NewCommonHandle` zero-pads any shorter encoding to this length, and
/// `CommonHandle.Encoded()` hands the padded form to every key builder. A
/// record key therefore always reaches [`RECORD_ROW_KEY_LEN`], which is what
/// Go `DecodeRowKey` requires before it will look at the handle at all.
const MIN_COMMON_HANDLE_LEN: usize = 9;
/// Encoded byte length of a table record key with an integer handle.
pub const RECORD_ROW_KEY_LEN: usize = PREFIX_LEN + ID_LEN;
/// What [`append_index_key_prefix`] writes: the table's index prefix and the
/// index ID.
pub const INDEX_KEY_PREFIX_LEN: usize = PREFIX_LEN + ID_LEN;
/// Encoded byte length of `t{table_id}`, used as the table split key.
pub const TABLE_SPLIT_KEY_LEN: usize = 1 + ID_LEN;
const HASH_DATA_FLAG: u64 = b'h' as u64;

/// Maximum byte length of legacy index values.
pub const MAX_OLD_ENCODE_VALUE_LEN: usize = 9;
/// Marker appended to an untouched index value.
pub const UNCOMMITTED_INDEX_KV_FLAG: u8 = b'1';
/// High bits used for temporary index IDs.
pub const TEMP_INDEX_PREFIX: i64 = 0x7fff_0000_0000_0000;

/// Reports whether the key contains a temporary index ID.
pub fn is_temp_index_key(key: &[u8]) -> bool {
    let bytes: [u8; 8] = key[PREFIX_LEN..PREFIX_LEN + ID_LEN].try_into().unwrap();
    let index_id = tidb_codec::decode_cmp_uint_to_int(u64::from_be_bytes(bytes));
    TEMP_INDEX_PREFIX | index_id == index_id
}

/// Reports whether a key has the complete index-key prefix shape.
pub fn is_index_key(key: &[u8]) -> bool {
    key.len() > PREFIX_LEN && key.first() == Some(&b't') && key.get(10) == Some(&b'i')
}

/// Reports whether an index key/value pair represents an untouched write.
pub fn is_untouched_index_kv(key: &[u8], value: &[u8]) -> bool {
    if !is_index_key(key) {
        return false;
    }
    let Some(last) = value.last() else {
        return false;
    };
    if is_temp_index_key(key) {
        return *last == UNCOMMITTED_INDEX_KV_FLAG;
    }
    if value.len() <= MAX_OLD_ENCODE_VALUE_LEN {
        return matches!(value.len(), 1 | 4 | 9) && *last == UNCOMMITTED_INDEX_KV_FLAG;
    }
    let tail_len = usize::from(value[0]);
    if tail_len < 8 {
        tail_len >= 1 && *last == UNCOMMITTED_INDEX_KV_FLAG
    } else {
        tail_len == 9
    }
}

/// Structural failure while decoding a TiDB table or metadata key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TableKeyError {
    /// The key is neither a valid table record head nor index head.
    InvalidKey,
    /// The key does not contain a valid table record handle.
    InvalidRecordKey,
    /// The key does not contain a valid table index payload.
    InvalidIndexKey,
    /// The key does not follow TiDB's encoded metadata-key layout.
    InvalidMetaKey,
}

impl TableKeyError {
    /// MySQL error number used by Go's `dbterror.ClassXEval` mapping.
    pub const fn mysql_error_code(&self) -> u16 {
        match self {
            Self::InvalidKey => 8221,
            Self::InvalidRecordKey => 8045,
            Self::InvalidIndexKey => 8222,
            Self::InvalidMetaKey => 1105,
        }
    }
}

impl fmt::Display for TableKeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidKey => "invalid key",
            Self::InvalidRecordKey => "invalid record key",
            Self::InvalidIndexKey => "invalid index key",
            Self::InvalidMetaKey => "invalid meta key",
        })
    }
}

impl std::error::Error for TableKeyError {}

/// Decoded table-key namespace and identifiers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum KeyHead {
    /// A record-key namespace for one physical table.
    Record {
        /// Physical table identifier encoded in the key.
        table_id: i64,
    },
    /// An index-key namespace for one index of a physical table.
    Index {
        /// Physical table identifier encoded in the key.
        table_id: i64,
        /// Index identifier encoded after the index marker.
        index_id: i64,
    },
}

/// Wire-level row handle decoded from a table record key.
///
/// Runtime SQL/KV code uses `tidb_kv::Handle`; this closed representation
/// keeps dependency-leaf key diagnostics independent of the transaction crate.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RecordHandle {
    /// Signed integer row handle.
    Int(i64),
    /// Canonically encoded sequence of Datum values forming a common handle.
    Common(Vec<u8>),
    /// Physical partition ID paired with its underlying row handle.
    Partition {
        /// Physical partition identifier.
        partition_id: i64,
        /// Underlying integer or common handle.
        handle: Box<RecordHandle>,
    },
}

impl fmt::Display for RecordHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Int(value) => value.fmt(f),
            Self::Common(encoded) => {
                f.write_str("{")?;
                let mut separator = "";
                let mut remaining = encoded.as_slice();
                while !remaining.is_empty() {
                    let (remain, datum) = decode_one(remaining).map_err(|_| fmt::Error)?;
                    f.write_str(separator)?;
                    f.write_str(&datum.sql_string().map_err(|_| fmt::Error)?)?;
                    separator = ", ";
                    remaining = remain;
                }
                f.write_str("}")
            }
            Self::Partition {
                partition_id,
                handle,
            } => write!(f, "partition:{partition_id},{handle}"),
        }
    }
}

impl RecordHandle {
    /// Constructs a partition-aware handle.
    pub fn partition(partition_id: i64, handle: Self) -> Self {
        Self::Partition {
            partition_id,
            handle: Box::new(handle),
        }
    }

    /// Returns whether the underlying handle is an integer.
    pub const fn is_int(&self) -> bool {
        match self {
            Self::Int(_) => true,
            Self::Common(_) => false,
            Self::Partition { handle, .. } => handle.is_int(),
        }
    }

    /// Returns the underlying integer value.
    pub const fn int_value(&self) -> Option<i64> {
        match self {
            Self::Int(value) => Some(*value),
            Self::Common(_) => None,
            Self::Partition { handle, .. } => handle.int_value(),
        }
    }

    /// Returns the physical partition ID when present.
    pub const fn partition_id(&self) -> Option<i64> {
        match self {
            Self::Partition { partition_id, .. } => Some(*partition_id),
            _ => None,
        }
    }

    /// Returns the underlying non-partition handle.
    pub const fn inner(&self) -> &Self {
        match self {
            Self::Partition { handle, .. } => handle.inner(),
            other => other,
        }
    }

    /// Returns the source handle's persisted encoding.
    pub fn encoded(&self) -> Vec<u8> {
        encode_handle(self)
    }

    /// Returns encoded component columns for a common handle.
    pub fn encoded_columns(&self) -> Result<Vec<Vec<u8>>, TableKeyError> {
        match self.inner() {
            Self::Int(value) => {
                let mut encoded = Vec::with_capacity(ID_LEN + 1);
                encoded.push(INT_FLAG);
                encode_int(&mut encoded, *value);
                Ok(vec![encoded])
            }
            Self::Common(encoded) => {
                let mut columns = Vec::new();
                let mut remaining = encoded.as_slice();
                while !remaining.is_empty() {
                    // Same stop rule as Go `kv.NewCommonHandle`: the padding
                    // bytes are not columns.
                    if remaining[0] == 0 {
                        break;
                    }
                    let (column, tail) =
                        tidb_codec::cut_one(remaining).map_err(|_| TableKeyError::InvalidRecordKey)?;
                    columns.push(column.to_vec());
                    remaining = tail;
                }
                Ok(columns)
            }
            Self::Partition { .. } => unreachable!("inner removes partition wrappers"),
        }
    }
}

/// Encodes the `t{table_id}` prefix shared by record and index keys.
pub fn encode_table_prefix(table_id: i64) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + ID_LEN);
    key.extend_from_slice(TABLE_PREFIX);
    encode_int(&mut key, table_id);
    key
}

/// Go `DecodeTableID`: the table ID of a `t[table_id]...` key.
///
/// API V2 keys carry the four-byte `x + keyspace ID` prefix, which is removed
/// before applying the same decoder.
pub fn decode_table_id(key: &[u8]) -> i64 {
    let key = if key.first() == Some(&b'x') && key.len() >= 4 {
        &key[4..]
    } else {
        key
    };
    if !key.starts_with(TABLE_PREFIX) {
        return 0;
    }
    decode_int(&key[1..]).map_or(0, |(_, table_id)| table_id)
}

/// Go `GenTableRecordPrefix`: the `t[table_id]_r` table-record prefix.
pub fn gen_table_record_prefix(table_id: i64) -> Vec<u8> {
    record_key_prefix(table_id).to_vec()
}

fn record_key_prefix(table_id: i64) -> [u8; PREFIX_LEN] {
    let mut prefix = [0; PREFIX_LEN];
    prefix[0] = TABLE_PREFIX[0];
    prefix[1..1 + ID_LEN].copy_from_slice(&encode_int_to_cmp_uint(table_id).to_be_bytes());
    prefix[1 + ID_LEN..].copy_from_slice(RECORD_PREFIX);
    prefix
}

/// Go `EncodeRowKey`: one table row key from an already encoded handle.
pub fn encode_row_key(table_id: i64, encoded_handle: &[u8]) -> Vec<u8> {
    // Go sizes the buffer to `prefixLen + len(encodedHandle)` up front;
    // growing the 11-byte prefix for the handle would be a second allocation
    // per key.
    let mut key = Vec::with_capacity(PREFIX_LEN + encoded_handle.len());
    key.extend_from_slice(&record_key_prefix(table_id));
    key.extend_from_slice(encoded_handle);
    key
}

/// Generates the canonical table prefix for a physical table identifier.
pub fn gen_table_prefix(table_id: i64) -> Vec<u8> {
    encode_table_prefix(table_id)
}

/// Generates the `t{table_id}_i` prefix shared by every index of a table.
pub fn gen_table_index_prefix(table_id: i64) -> Vec<u8> {
    let mut key = Vec::with_capacity(PREFIX_LEN);
    append_table_index_prefix(&mut key, table_id);
    key
}

fn append_table_index_prefix(key: &mut Vec<u8>, table_id: i64) {
    key.extend_from_slice(TABLE_PREFIX);
    key.extend_from_slice(&encode_int_to_cmp_uint(table_id).to_be_bytes());
    key.extend_from_slice(INDEX_PREFIX);
}

/// Encodes a row key from a decoded source handle.
pub fn encode_row_key_with_handle(table_id: i64, handle: &RecordHandle) -> Vec<u8> {
    match handle {
        RecordHandle::Int(value) => encode_int_row_key(table_id, *value).to_vec(),
        RecordHandle::Common(encoded) => encode_row_key_with_common_handle(table_id, encoded),
        RecordHandle::Partition { handle, .. } => encode_row_key_with_handle(table_id, handle),
    }
}

/// Encodes the fixed-width record key for an integer handle.
pub fn encode_int_row_key(table_id: i64, handle: i64) -> [u8; RECORD_ROW_KEY_LEN] {
    let mut key = [0; RECORD_ROW_KEY_LEN];
    key[..PREFIX_LEN].copy_from_slice(&record_key_prefix(table_id));
    key[PREFIX_LEN..].copy_from_slice(&encode_int_to_cmp_uint(handle).to_be_bytes());
    key
}

/// Writes a common-handle row key into a caller-provided buffer.
/// Returns `None` if the buffer cannot hold the key.
#[inline]
pub fn encode_common_row_key_into<'a>(
    table_id: i64,
    handle: &[u8],
    buffer: &'a mut [u8],
) -> Option<&'a [u8]> {
    let key = buffer.get_mut(..PREFIX_LEN + handle.len().max(MIN_COMMON_HANDLE_LEN))?;
    let (prefix, encoded) = key.split_at_mut(PREFIX_LEN);
    prefix.copy_from_slice(&record_key_prefix(table_id));
    let (value, padding) = encoded.split_at_mut(handle.len());
    value.copy_from_slice(handle);
    padding.fill(0);
    Some(key)
}

/// Encodes a row key from common-handle bytes, padding a short handle.
pub fn encode_row_key_with_common_handle(table_id: i64, encoded: &[u8]) -> Vec<u8> {
    if encoded.len() >= MIN_COMMON_HANDLE_LEN {
        return encode_row_key(table_id, encoded);
    }
    let mut padded = [0; MIN_COMMON_HANDLE_LEN];
    padded[..encoded.len()].copy_from_slice(encoded);
    encode_row_key(table_id, &padded)
}

/// Returns the exact integer-handle key range for one physical table.
///
/// This is the direct equivalent of Go's `GetTableHandleKeyRange`: the lower
/// and upper keys are the table's record prefix followed by the
/// memcomparable encodings of `math.MinInt64` and `math.MaxInt64`.
pub fn get_table_handle_key_range(table_id: i64) -> (Vec<u8>, Vec<u8>) {
    (
        encode_row_key_with_handle(table_id, &RecordHandle::Int(i64::MIN)),
        encode_row_key_with_handle(table_id, &RecordHandle::Int(i64::MAX)),
    )
}

/// Appends a source handle to an already encoded table-record prefix.
pub fn encode_record_key(record_prefix: &[u8], handle: &RecordHandle) -> Vec<u8> {
    let record_prefix = match handle {
        RecordHandle::Partition { partition_id, .. } => {
            return encode_row_key(*partition_id, &encode_handle(handle));
        }
        _ => record_prefix,
    };
    if let RecordHandle::Int(value) = handle {
        let mut key = Vec::with_capacity(record_prefix.len() + ID_LEN);
        key.extend_from_slice(record_prefix);
        encode_int(&mut key, *value);
        return key;
    }
    let encoded = encode_handle(handle);
    let mut key = Vec::with_capacity(record_prefix.len() + encoded.len());
    key.extend_from_slice(record_prefix);
    key.extend_from_slice(&encoded);
    key
}

/// Encodes the complete prefix identifying one table index.
pub fn encode_table_index_prefix(table_id: i64, index_id: i64) -> Vec<u8> {
    encode_index_seek_key(table_id, index_id, &[])
}

/// Encodes an index seek key by appending canonical encoded index values.
pub fn encode_index_seek_key(table_id: i64, index_id: i64, encoded_values: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(PREFIX_LEN + ID_LEN + encoded_values.len());
    append_index_key_prefix(&mut key, table_id, index_id);
    key.extend_from_slice(encoded_values);
    key
}

/// The prefix [`encode_index_seek_key`] puts before the encoded values.
pub fn append_index_key_prefix(key: &mut Vec<u8>, table_id: i64, index_id: i64) {
    append_table_index_prefix(key, table_id);
    key.extend_from_slice(&encode_int_to_cmp_uint(index_id).to_be_bytes());
}

/// Extracts the index ID without validating the rest of the index key.
pub fn decode_index_id(key: &[u8]) -> Result<i64, TableKeyError> {
    let bytes = key
        .get(PREFIX_LEN..)
        .ok_or(TableKeyError::InvalidIndexKey)?;
    decode_int(bytes)
        .map(|(_, index_id)| index_id)
        .map_err(|_| TableKeyError::InvalidIndexKey)
}

/// Encodes one entry key of a non-unique secondary index over an integer handle.
///
/// Ported from Go `tablecodec.GenIndexKey`: the index prefix and id, then the
/// memcomparable key encoding of the indexed column values, then — because a
/// non-unique index must keep colliding values distinct — the row handle. Go
/// appends `codec.IntHandleFlag` (which is exactly the memcomparable int key
/// flag, [`INT_FLAG`]) followed by the memcomparable handle, so the suffix is
/// the key encoding of the handle datum. A unique index (whose handle lives in
/// the value, not the key) and a non-integer clustered handle are deliberately
/// not represented here.
pub fn encode_non_unique_index_key(
    table_id: i64,
    index_id: i64,
    indexed_values: &[Datum],
    handle: i64,
) -> Result<Vec<u8>, CodecError> {
    let mut encoded = encode_key(indexed_values)?;
    encoded.push(INT_FLAG);
    encode_int(&mut encoded, handle);
    Ok(encode_index_seek_key(table_id, index_id, &encoded))
}

/// The value byte of a non-unique secondary index entry over an integer handle.
///
/// Ported from Go `tablecodec.genIndexValueVersion0`: for a non-unique index
/// (`distinct == false`) over an integer handle, with no restored collation
/// data, no global-index partition id, and a touched write, every branch that
/// would grow the value is skipped, so it falls to the legacy encoding and emits
/// a single `'0'` byte — the handle lives in the key, not the value. Confirmed
/// byte-exact against real `GenIndexValuePortal`.
pub fn non_unique_index_value() -> Vec<u8> {
    vec![b'0']
}

/// Decodes whether a key addresses a table record or index and returns its IDs.
pub fn decode_key_head(key: &[u8]) -> Result<KeyHead, TableKeyError> {
    if !key.starts_with(TABLE_PREFIX) {
        return Err(TableKeyError::InvalidKey);
    }
    let (tail, table_id) = decode_int(&key[1..]).map_err(|_| TableKeyError::InvalidKey)?;
    if tail.starts_with(RECORD_PREFIX) {
        return Ok(KeyHead::Record { table_id });
    }
    let tail = tail
        .strip_prefix(INDEX_PREFIX)
        .ok_or(TableKeyError::InvalidKey)?;
    let (_, index_id) = decode_int(tail).map_err(|_| TableKeyError::InvalidKey)?;
    Ok(KeyHead::Index { table_id, index_id })
}

/// Decodes a table record key into its physical table ID and row handle.
pub fn decode_record_key(key: &[u8]) -> Result<(i64, RecordHandle), TableKeyError> {
    let KeyHead::Record { table_id } =
        decode_key_head(key).map_err(|_| TableKeyError::InvalidRecordKey)?
    else {
        return Err(TableKeyError::InvalidRecordKey);
    };
    if key.len() <= PREFIX_LEN {
        return Err(TableKeyError::InvalidRecordKey);
    }
    let encoded = &key[PREFIX_LEN..];
    if encoded.len() == ID_LEN {
        let (remain, handle) = decode_int(encoded).map_err(|_| TableKeyError::InvalidRecordKey)?;
        if remain.is_empty() {
            return Ok((table_id, RecordHandle::Int(handle)));
        }
    }
    validate_common_handle(encoded)?;
    Ok((table_id, RecordHandle::Common(encoded.to_vec())))
}

/// Decodes only the row handle portion of a table record key.
pub fn decode_row_key(key: &[u8]) -> Result<RecordHandle, TableKeyError> {
    // Rust `tidb-rs` is a standalone SQL node, so API V2 transaction keys are
    // always decoded at this boundary. Go makes the same removal through
    // `rowcodec.RemoveKeyspacePrefix` when next-generation keyspace mode or
    // test mode is active.
    let key = if key.first() == Some(&b'x') && key.len() >= 4 {
        &key[4..]
    } else {
        key
    };
    if key.len() < RECORD_ROW_KEY_LEN
        || key.first() != Some(&b't')
        || key.get(9..11) != Some(RECORD_PREFIX)
    {
        return Err(TableKeyError::InvalidKey);
    }
    let encoded = &key[PREFIX_LEN..];
    if encoded.len() == ID_LEN {
        let (remaining, handle) = decode_int(encoded).map_err(|_| TableKeyError::InvalidKey)?;
        if remaining.is_empty() {
            return Ok(RecordHandle::Int(handle));
        }
    }
    validate_common_handle(encoded).map_err(|_| TableKeyError::InvalidKey)?;
    Ok(RecordHandle::Common(encoded.to_vec()))
}

/// Decodes a table index key into table/index IDs and SQL-rendered values.
pub fn decode_index_key(key: &[u8]) -> Result<(i64, i64, Vec<String>), TableKeyError> {
    decode_index_key_with(key, owned_index_text)
}

/// Decodes the byte strings returned by Go `DecodeIndexKey`. Compact values
/// borrow the input, including values that are not valid UTF-8.
pub fn decode_index_key_bytes(key: &[u8]) -> Result<(i64, i64, Vec<Cow<'_, [u8]>>), TableKeyError> {
    decode_index_key_with(key, Ok)
}

fn decode_index_key_with<'a, T>(
    key: &'a [u8],
    project: impl Fn(Cow<'a, [u8]>) -> Result<T, TableKeyError>,
) -> Result<(i64, i64, Vec<T>), TableKeyError> {
    let KeyHead::Index { table_id, index_id } =
        decode_key_head(key).map_err(|_| TableKeyError::InvalidIndexKey)?
    else {
        return Err(TableKeyError::InvalidIndexKey);
    };
    let values = decode_index_values(&key[PREFIX_LEN + ID_LEN..], project)?;
    Ok((table_id, index_id, values))
}

/// Decodes a complete datum-key stream into source SQL strings.
pub fn decode_values_bytes_to_strings(values: &[u8]) -> Result<Vec<String>, TableKeyError> {
    decode_index_values(values, owned_index_text)
}

fn owned_index_text(bytes: Cow<'_, [u8]>) -> Result<String, TableKeyError> {
    match bytes {
        // Reuse the decode buffer for short or likely ASCII text. The full
        // conversion still validates every byte, including an unseen suffix.
        Cow::Owned(value) if value.get(..128).is_none_or(<[u8]>::is_ascii) => {
            String::from_utf8(value).map_err(|_| TableKeyError::InvalidIndexKey)
        }
        Cow::Borrowed(mut source) if source.len() >= 256 * 1024 => {
            // Copy each validated block while it is still in cache. A code point
            // can cross the block boundary, so validate the remainder together.
            let mut text = String::with_capacity(source.len());
            while let Some((block, rest)) = source.split_at_checked(32 * 1024) {
                let Ok(block) = simdutf8::basic::from_utf8(block) else {
                    break;
                };
                text.push_str(block);
                source = rest;
            }
            let tail = simdutf8::basic::from_utf8(source).map_err(|_| TableKeyError::InvalidIndexKey)?;
            text.push_str(tail);
            Ok(text)
        }
        bytes => simdutf8::basic::from_utf8(&bytes)
            .map(str::to_owned)
            .map_err(|_| TableKeyError::InvalidIndexKey),
    }
}

fn decode_index_values<'a, T>(
    mut values: &'a [u8],
    project: impl Fn(Cow<'a, [u8]>) -> Result<T, TableKeyError>,
) -> Result<Vec<T>, TableKeyError> {
    let mut decoded = Vec::new();
    while let Some((&flag, payload)) = values.split_first() {
        let (remain, bytes) = match flag {
            BYTES_FLAG => {
                let (remain, bytes) =
                    decode_bytes(payload).map_err(|_| TableKeyError::InvalidIndexKey)?;
                (remain, Cow::Owned(bytes))
            }
            COMPACT_BYTES_FLAG => {
                let (remain, bytes) =
                    decode_compact_bytes(payload).map_err(|_| TableKeyError::InvalidIndexKey)?;
                (remain, Cow::Borrowed(bytes))
            }
            _ => {
                let (remain, datum) =
                    decode_one(values).map_err(|_| TableKeyError::InvalidIndexKey)?;
                let bytes = datum.sql_bytes().map_err(|_| TableKeyError::InvalidIndexKey)?;
                (remain, Cow::Owned(bytes))
            }
        };
        decoded.push(project(bytes)?);
        values = remain;
    }
    Ok(decoded)
}

/// Decodes a hash-data metadata key into its metadata key and field bytes.
pub fn decode_meta_key(key: &[u8]) -> Result<(Vec<u8>, Vec<u8>), TableKeyError> {
    let tail = key
        .strip_prefix(META_PREFIX)
        .ok_or(TableKeyError::InvalidMetaKey)?;
    let (tail, meta_key) = decode_bytes(tail).map_err(|_| TableKeyError::InvalidMetaKey)?;
    let (tail, flag) = decode_uint(tail).map_err(|_| TableKeyError::InvalidMetaKey)?;
    if flag != HASH_DATA_FLAG {
        return Err(TableKeyError::InvalidMetaKey);
    }
    // Go DecodeMetaKey deliberately ignores bytes after the encoded field.
    let (_, field) = decode_bytes(tail).map_err(|_| TableKeyError::InvalidMetaKey)?;
    Ok((meta_key, field))
}

/// Encodes a structure hash-data metadata key and field.
pub fn encode_meta_key(key: &[u8], field: &[u8]) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(
        META_PREFIX.len()
            + tidb_codec::encoded_bytes_len(key.len())
            + ID_LEN
            + tidb_codec::encoded_bytes_len(field.len()),
    );
    encoded.extend_from_slice(META_PREFIX);
    tidb_codec::encode_bytes(&mut encoded, key);
    tidb_codec::encode_uint(&mut encoded, HASH_DATA_FLAG);
    tidb_codec::encode_bytes(&mut encoded, field);
    encoded
}

/// Encodes the prefix shared by every field of one structure hash-data key.
pub fn encode_meta_key_prefix(key: &[u8]) -> Vec<u8> {
    let mut encoded =
        Vec::with_capacity(META_PREFIX.len() + tidb_codec::encoded_bytes_len(key.len()) + ID_LEN);
    encoded.extend_from_slice(META_PREFIX);
    tidb_codec::encode_bytes(&mut encoded, key);
    tidb_codec::encode_uint(&mut encoded, HASH_DATA_FLAG);
    encoded
}

/// Returns the encoded record-handle bytes after the table record prefix.
pub fn cut_row_key_prefix(key: &[u8]) -> &[u8] {
    &key[PREFIX_LEN.min(key.len())..]
}

/// Returns the encoded index values after the complete table-index prefix.
pub fn cut_index_prefix(key: &[u8]) -> &[u8] {
    &(key[(PREFIX_LEN + ID_LEN).min(key.len())..])
}

/// Truncates a byte slice to at most one integer-handle record-key length.
pub fn truncate_to_row_key_len(key: &[u8]) -> &[u8] {
    &key[..RECORD_ROW_KEY_LEN.min(key.len())]
}

fn validate_common_handle(mut encoded: &[u8]) -> Result<(), TableKeyError> {
    while !encoded.is_empty() {
        // A zero byte at a datum boundary is Go's zero padding, not a NULL
        // column: `kv.NewCommonHandle` stops there instead of decoding it, and
        // a clustered handle column is never NULL, so the two never collide.
        if encoded[0] == 0 {
            break;
        }
        let (remain, _) = decode_one(encoded).map_err(|_| TableKeyError::InvalidRecordKey)?;
        encoded = remain;
    }
    Ok(())
}

fn encode_handle(handle: &RecordHandle) -> Vec<u8> {
    match handle {
        RecordHandle::Int(value) => {
            let mut encoded = Vec::with_capacity(ID_LEN);
            encode_int(&mut encoded, *value);
            encoded
        }
        RecordHandle::Common(encoded) => {
            let mut encoded = encoded.clone();
            if encoded.len() < MIN_COMMON_HANDLE_LEN {
                encoded.resize(MIN_COMMON_HANDLE_LEN, 0);
            }
            encoded
        }
        RecordHandle::Partition { handle, .. } => encode_handle(handle),
    }
}

/// Renders bytes as lowercase hexadecimal without separators.
pub use tidb_goruntime::go_hex::encode_to_string as hex;
