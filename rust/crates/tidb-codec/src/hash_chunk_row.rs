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

//! Go `codec.go`'s hashing and comparison of chunk rows: `HashChunkRow`,
//! `HashChunkSelected`, `HashChunkColumns` and `EqualChunkRow`.

use tidb_chunk::chunk::Chunk;
use tidb_chunk::row::Row;
use tidb_datatype::{Collator, FieldType, FieldTypeCode, FieldTypeFlags, MyDecimal, RuntimeCollator};

use crate::package::hash_datum_payload;
use crate::{
    CodecError, COMPACT_BYTES_FLAG, DECIMAL_FLAG, DURATION_FLAG, FLOAT_FLAG, FNV64_OFFSET_BASIS, FNV64_PRIME,
    NIL_FLAG, UVARINT_FLAG, VARINT_FLAG,
};

/// Go `fnv.New64()`'s state, `hash.Hash64`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Fnv64(u64);

impl Default for Fnv64 {
    fn default() -> Self {
        Self(FNV64_OFFSET_BASIS)
    }
}

impl Fnv64 {
    /// Go `Write`.
    #[inline]
    pub fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = self.0.wrapping_mul(FNV64_PRIME) ^ u64::from(byte);
        }
    }

    /// Go `Sum64`.
    #[must_use]
    pub fn sum64(self) -> u64 {
        self.0
    }
}

/// Whether a cell's stored bytes are all [`encode_raw_cell`] needs; any other
/// type is read as a datum.
fn is_raw_cell(tp: &FieldType) -> bool {
    use FieldTypeCode as T;
    matches!(
        tp.code(),
        T::Tiny | T::Short | T::Int24 | T::Long | T::LongLong | T::Year | T::Float | T::Double | T::Duration
            | T::NewDecimal | T::Varchar | T::VarString | T::String | T::Blob | T::TinyBlob | T::MediumBlob
            | T::LongBlob
    )
}

/// The flag and bytes Go hashes a cell of an [`is_raw_cell`] type by.
#[inline]
fn encode_raw_cell<R>(
    cell: &[u8],
    tp: &FieldType,
    collator: Collator,
    f: impl FnOnce(u8, &[u8]) -> R,
) -> Result<R, CodecError> {
    const WIDTH: CodecError = CodecError::InvalidEncoding("invalid width of a hashed cell");
    // For negative zero: -0's bytes differ from 0's.
    let float = |value: f64| (if value == 0.0 { 0.0 } else { value }).to_ne_bytes();
    Ok(match tp.code() {
        FieldTypeCode::Float => {
            let value = f32::from_ne_bytes(cell.try_into().map_err(|_| WIDTH)?);
            f(FLOAT_FLAG, &float(f64::from(value)))
        }
        FieldTypeCode::Double => f(FLOAT_FLAG, &float(f64::from_ne_bytes(cell.try_into().map_err(|_| WIDTH)?))),
        FieldTypeCode::Duration => f(DURATION_FLAG, cell),
        FieldTypeCode::NewDecimal => {
            // Only the value of the decimal counts, not its precision.
            let value = MyDecimal::from_raw_bytes(cell.try_into().map_err(|_| WIDTH)?).map_err(|_| WIDTH)?;
            f(DECIMAL_FLAG, &value.to_hash_key().map_err(|_| CodecError::DecimalOutOfRange)?)
        }
        FieldTypeCode::Tiny
        | FieldTypeCode::Short
        | FieldTypeCode::Int24
        | FieldTypeCode::Long
        | FieldTypeCode::LongLong
        | FieldTypeCode::Year => {
            let value = i64::from_ne_bytes(cell.try_into().map_err(|_| WIDTH)?);
            let signed = value < 0 && !tp.has_flag(FieldTypeFlags::UNSIGNED);
            f(if signed { VARINT_FLAG } else { UVARINT_FLAG }, cell)
        }
        _ => f(COMPACT_BYTES_FLAG, &collator.immutable_key(cell)),
    })
}

/// Go `EncodeHashChunkRowIdx`: calls `f` with the flag and bytes a cell is
/// hashed and compared by.
///
/// # Errors
///
/// The cell has no such bytes: a decimal with too many digits, or a value in a
/// column of type NULL.
pub fn encode_hash_chunk_row_idx<R>(
    row: Row<'_>,
    tp: &FieldType,
    idx: usize,
    f: impl FnOnce(u8, &[u8]) -> R,
) -> Result<R, CodecError> {
    if row.is_null(idx) {
        return Ok(f(NIL_FLAG, &[]));
    }
    if is_raw_cell(tp) {
        return encode_raw_cell(&row.get_raw(idx), tp, tp.runtime_collator(), f);
    }
    if tp.code() == FieldTypeCode::Null {
        return Err(CodecError::UnsupportedEncodeType(FieldTypeCode::Null.mysql_type()));
    }
    let datum = row
        .try_get_datum(idx, tp)
        .map_err(|_| CodecError::InvalidEncoding("invalid hashed cell"))?;
    let (flag, payload) = hash_datum_payload(&datum, tp)?;
    Ok(f(flag, payload.as_bytes()))
}

/// Go `HashChunkRow`: writes the columns `col_idx` of `row` to `w`. If two
/// rows are equal, the bytes written are too.
///
/// # Errors
///
/// See [`encode_hash_chunk_row_idx`].
pub fn hash_chunk_row(
    w: &mut Fnv64,
    row: Row<'_>,
    all_types: &[FieldType],
    col_idx: &[usize],
) -> Result<(), CodecError> {
    for (tp, &idx) in all_types.iter().zip(col_idx) {
        encode_hash_chunk_row_idx(row, tp, idx, |flag, bytes| {
            w.write(&[flag]);
            w.write(bytes);
        })?;
    }
    Ok(())
}

/// Go `HashChunkSelected`: writes column `col_idx` of every row that `sel`
/// selects to the row's hasher in `h`, and marks the rows that hold a NULL
/// there in `is_null` unless `ignore_null`. All three are indexed by the
/// chunk's logical rows.
///
/// # Errors
///
/// See [`encode_hash_chunk_row_idx`].
pub fn hash_chunk_selected(
    h: &mut [Fnv64],
    chk: &Chunk,
    tp: &FieldType,
    col_idx: usize,
    is_null: &mut [bool],
    sel: Option<&[bool]>,
    ignore_null: bool,
) -> Result<(), CodecError> {
    let column = chk.column(col_idx);
    let physical = chk.sel();
    // A column of type NULL is NULL in every row, whatever it holds.
    let always_null = tp.code() == FieldTypeCode::Null;
    let raw = is_raw_cell(tp).then(|| (column.raw_cells(), tp.runtime_collator()));
    for i in 0..chk.num_rows() {
        if sel.is_some_and(|sel| !sel[i]) {
            continue;
        }
        let at = physical.map_or(i, |physical| physical[i]);
        if always_null || column.is_null(at) {
            is_null[i] |= !ignore_null;
            h[i].write(&[NIL_FLAG]);
            continue;
        }
        let hash = |flag: u8, bytes: &[u8]| {
            h[i].write(&[flag]);
            h[i].write(bytes);
        };
        match &raw {
            Some((cells, collator)) => encode_raw_cell(cells.get(at), tp, *collator, hash)?,
            None => encode_hash_chunk_row_idx(chk.get_row(i), tp, col_idx, hash)?,
        }
    }
    Ok(())
}

/// Go `HashChunkColumns`: [`hash_chunk_selected`] over every row.
///
/// # Errors
///
/// See [`encode_hash_chunk_row_idx`].
pub fn hash_chunk_columns(
    h: &mut [Fnv64],
    chk: &Chunk,
    tp: &FieldType,
    col_idx: usize,
    is_null: &mut [bool],
) -> Result<(), CodecError> {
    hash_chunk_selected(h, chk, tp, col_idx, is_null, None, false)
}

/// Go `EqualChunkRow`: whether the columns `col_idx1` of `row1` equal the
/// columns `col_idx2` of `row2`.
///
/// # Errors
///
/// See [`encode_hash_chunk_row_idx`].
pub fn equal_chunk_row(
    row1: Row<'_>,
    all_types1: &[FieldType],
    col_idx1: &[usize],
    row2: Row<'_>,
    all_types2: &[FieldType],
    col_idx2: &[usize],
) -> Result<bool, CodecError> {
    if col_idx1.len() != col_idx2.len() {
        return Err(CodecError::InvalidEncoding("hash column count mismatch"));
    }
    for i in 0..col_idx1.len() {
        let equal = encode_hash_chunk_row_idx(row1, &all_types1[i], col_idx1[i], |flag1, bytes1| {
            encode_hash_chunk_row_idx(row2, &all_types2[i], col_idx2[i], |flag2, bytes2| {
                flag1 == flag2 && bytes1 == bytes2
            })
        })??;
        if !equal {
            return Ok(false);
        }
    }
    Ok(true)
}
