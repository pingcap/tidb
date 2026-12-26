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

//! `pkg/util/chunk/column.go`: the columnar `Column`.
//!
//! A `Column` stores one output column of a chunk. Fixed-length elements live
//! back-to-back in `data` (element `i` at `data[i*elem_len ..]`); a per-row
//! `null_bitmap` (bit 0 = null, 1 = not-null) records nullity; variable-length
//! columns additionally use `offsets`.
//!
//! Ported here: the fixed-length core -- the null bitmap and the
//! `int64`/`uint64`/`float32`/`float64` append/get path, plus `is_null`,
//! `is_fixed`, `rows`, `reset`, and `copy_construct`. Go writes fixed elements
//! through an `unsafe.Pointer` cast (native-endian); this port uses
//! `to_ne_bytes`/`from_ne_bytes`, which is the same in-memory layout on a given
//! target.
//!
//! Also ported: variable-length append/get (string/bytes via `offsets`) and the
//! `getFixedLen`/`NewColumn(FieldType)` type dispatch.
//!
//! Also ported: the typed append/get for Time (stored as the packed 8-byte
//! `types.Time` bit pattern, `Time::go_raw`) and Duration (stored as the
//! `int64` nanosecond count; fsp is supplied by the reader, matching Go
//! `AppendDuration`/`GetDuration`).
//!
//! `MyDecimal` cells use Go's raw
//! 40-byte in-memory `types.MyDecimal` struct
//! (`digitsInt`/`digitsFrac`/`resultFrac`/`negative` + 9 base-1e9 `int32`
//! words). The Rust `tidb_datatype::Decimal` is a decimal-digit-string
//! representation and cannot round-trip that 40-byte layout byte-for-byte;
//! the layout-faithful `MyDecimal` provided by `tidb-datatype`.
//!
//! Also ported: the Enum/Set name-value cells (Go `appendNameValue`/
//! `getNameValue`: the 8-byte native-endian value followed by the element
//! name, in one variable-length row).
//!
//! The resize/reserve/null-mutation families and JSON/VectorFloat32 typed
//! storage are implemented below. Go strings remain arbitrary bytes, so the
//! direct `GetString` surface returns [`GoString`] instead of Rust `str`.

use crate::go_append::GoAppend;
use bytes::Buf;
use tidb_datatype::{deserialize_vector_float32, BinaryJSON, Datum, EvalType, FieldType, FieldTypeCode, MyDecimal, MySqlDuration, MysqlEnum, MysqlSet, Time, VectorError, VectorFloat32, MYDECIMAL_STRUCT_SIZE};
use tidb_goruntime::GoString;
use tidb_goruntime::GoStringSource;

use crate::column_buffer::{ColumnBuffer, ColumnOffsets, OffsetSlice};
use crate::column_view::{ColumnBytes, INLINE_COPY_BYTES};
use crate::shared_bytes::{RetainedBytes, SharedBytes, SharedBytesRead};

/// Go `VarElemLen` (`= -1`): the sentinel element length of a variable-length
/// column.
pub const VAR_ELEM_LEN: i64 = -1;

/// Go `sizeTime` = `sizeof(types.Time)`. A `types.Time` is a single `CoreTime`
/// (`uint64`), so it is 8 bytes. (For chunk-codec cross-language fidelity this
/// must equal Go's `sizeTime`; it does.)
pub const SIZE_TIME: i64 = 8;

/// Go `types.MyDecimalStructSize` (`= 40`): the fixed element width of a
/// `NewDecimal` column.
pub const MY_DECIMAL_STRUCT_SIZE: i64 = 40;

/// Go `estimatedElemLen`: initial bytes reserved per variable-length row.
pub const ESTIMATED_ELEM_LEN: usize = 8;

/// Go's accepted 64-bit `Column` payload size, excluding backing allocations.
const GO_COLUMN_PAYLOAD_BYTES: i64 = 112;

/// Go `getFixedLen`: the fixed element width for a column of `field_type`, or
/// [`VAR_ELEM_LEN`] when the type is variable-length.
#[must_use]
pub fn get_fixed_len(field_type: &FieldType) -> i64 {
    match field_type.code() {
        FieldTypeCode::Float => 4,
        FieldTypeCode::Tiny
        | FieldTypeCode::Short
        | FieldTypeCode::Int24
        | FieldTypeCode::Long
        | FieldTypeCode::LongLong
        | FieldTypeCode::Double
        | FieldTypeCode::Year
        | FieldTypeCode::Duration => 8,
        FieldTypeCode::Date | FieldTypeCode::Datetime | FieldTypeCode::Timestamp => SIZE_TIME,
        FieldTypeCode::NewDecimal => MY_DECIMAL_STRUCT_SIZE,
        _ => VAR_ELEM_LEN,
    }
}

/// Go `chunk.Column`: a single columnar column of values.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Column {
    pub(crate) length: usize,
    /// Bit `i` records row `i`: 0 = null, 1 = not-null (Go `nullBitmap`).
    pub(crate) null_bitmap: ColumnBuffer<u8>,
    /// Row `i` of a variable-length column starts at `data[offsets[i]]`
    /// (Go `offsets`; empty for a fixed-length column).
    pub(crate) offsets: ColumnOffsets,
    /// The packed element bytes (Go `data`).
    pub(crate) data: SharedBytes,
    /// Scratch buffer sized to one fixed element. `None` identifies a
    /// variable-length column, including the zero-width fixed edge case.
    pub(crate) elem_buf: Option<Vec<u8>>,
    /// Go `avoidReusing`: keep this column out of the allocator's reuse pool.
    pub avoid_reusing: bool,
}

impl Column {
    /// Minimum width for the explicit retained-cell API.
    pub const MIN_RETAINED_CELL_BYTES: usize = 4096;
    #[cfg(target_endian = "little")]
    const MIN_RETAINED_VECTOR_BYTES: usize = 512;

    // Promote the packed data once so ordinary GetString reads of medium
    // cells can retain it instead of allocating and copying each value.
    const MIN_STRING_BACKING_BYTES: usize = 64;

    /// Whether a shallow row alias can update this column's packed bytes.
    pub fn has_mutably_shared_bytes(&self) -> bool {
        self.data.is_shared()
    }

    /// Go `Chunk.MemoryUsage`'s per-column term:
    /// `unsafe.Sizeof(*col) + cap(nullBitmap) + cap(offsets)*8 + cap(data) +
    /// cap(elemBuf)`.
    ///
    /// The public TiDB contract uses Go's accepted 64-bit payload constant;
    /// Rust layout and synchronization bookkeeping are implementation details.
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        let of = |n: usize| i64::try_from(n).unwrap_or(i64::MAX);
        GO_COLUMN_PAYLOAD_BYTES
            + of(self.null_bitmap.capacity())
            + of(self.offsets.capacity() * 8)
            + of(self.data.capacity())
            + of(self.elem_buf.as_ref().map_or(0, Vec::capacity))
    }

    /// Go `Chunk.UsedMemoryUsage`'s per-column term, using lengths rather than
    /// capacities so retained reusable allocation is excluded.
    pub(crate) fn used_memory_usage(&self) -> i64 {
        let of = |n: usize| i64::try_from(n).unwrap_or(i64::MAX);
        GO_COLUMN_PAYLOAD_BYTES
            + of(self.null_bitmap.len())
            + of(self.offsets.len() * 8)
            + of(self.data.len())
            + of(self.elem_buf.as_ref().map_or(0, Vec::len))
    }

    /// Go `newFixedLenColumn`: a fixed-length column whose elements are
    /// `elem_len` bytes, with initial data capacity for `capacity` rows.
    #[must_use]
    pub fn new_fixed_len_column(elem_len: usize, capacity: usize) -> Self {
        Column {
            elem_buf: Some(vec![0; elem_len]),
            data: SharedBytes::with_capacity(elem_len * capacity),
            null_bitmap: ColumnBuffer::with_capacity((capacity + 7) >> 3),
            offsets: ColumnOffsets::default(),
            length: 0,
            avoid_reusing: false,
        }
    }

    /// Go `NewColumn`: a column sized for `field_type`, with initial capacity
    /// for `capacity` rows.
    pub fn new_column(field_type: &FieldType, capacity: usize) -> Self {
        match get_fixed_len(field_type) {
            VAR_ELEM_LEN => Column::new_var_len_column(capacity),
            elem_len => Column::new_fixed_len_column(elem_len as usize, capacity),
        }
    }

    /// Go `newColumn(ts, capacity)`: a column whose element width is `type_size`
    /// ([`VAR_ELEM_LEN`] for a variable-length one), sized for `capacity` rows.
    ///
    /// This is the constructor `renewColumns` uses, where the shape comes from
    /// an existing column's `typeSize` rather than from a field type.
    #[must_use]
    pub fn new_column_with_type_size(type_size: i64, capacity: usize) -> Self {
        if type_size == VAR_ELEM_LEN {
            Column::new_var_len_column(capacity)
        } else {
            Column::new_fixed_len_column(type_size as usize, capacity)
        }
    }

    /// Go `NewEmptyColumn`: a column typed for `field_type` but with no
    /// preallocated data/bitmap capacity.
    pub fn new_empty_column(field_type: &FieldType) -> Self {
        match get_fixed_len(field_type) {
            VAR_ELEM_LEN => Column {
                offsets: vec![0].into(),
                ..Column::default()
            },
            elem_len => Column {
                elem_buf: Some(vec![0; elem_len as usize]),
                ..Column::default()
            },
        }
    }

    /// Go `newVarLenColumn`: a variable-length column. The leading `0` offset is
    /// always present so slicing `data` is uniform.
    #[must_use]
    pub fn new_var_len_column(capacity: usize) -> Self {
        let mut offsets = Vec::with_capacity(capacity + 1);
        offsets.go_push(0);
        let get_data_cap = ESTIMATED_ELEM_LEN
            .checked_mul(capacity)
            .expect("variable-length column capacity overflow");
        Column {
            elem_buf: None,
            data: SharedBytes::with_capacity(get_data_cap),
            null_bitmap: ColumnBuffer::with_capacity((capacity + 7) >> 3),
            offsets: offsets.into(),
            length: 0,
            avoid_reusing: false,
        }
    }

    /// Go `IsFixed`: whether elements have a fixed length (i.e. `elemBuf != nil`).
    pub fn is_fixed(&self) -> bool {
        self.elem_buf.is_some()
    }

    /// The cells of a variable-width column with owned storage, borrowed
    /// for repeated reads (a sort's comparisons): its bytes, offsets and
    /// null bitmap resolved once. `None` for a fixed-width column or one
    /// whose storage is shared.
    #[must_use]
    pub fn var_cells_view(&self) -> Option<VarCellsView<'_>> {
        if self.is_fixed() {
            return None;
        }
        Some(VarCellsView {
            data: self.data.try_borrow()?,
            offsets: self.offsets.as_slice(),
            nulls: &self.null_bitmap[..],
        })
    }

    /// Go `typeSize`: the fixed element size, or [`VAR_ELEM_LEN`] for var-length.
    #[must_use]
    pub fn type_size(&self) -> i64 {
        self.elem_buf
            .as_ref()
            .filter(|buffer| !buffer.is_empty())
            .map_or(VAR_ELEM_LEN, |buffer| buffer.len() as i64)
    }

    /// Go `GetNullBitmapCap`.
    pub fn get_null_bitmap_cap(&self) -> usize {
        self.null_bitmap.capacity()
    }

    /// Go `GetOffsetCap`.
    pub fn get_offset_cap(&self) -> usize {
        self.offsets.capacity()
    }

    /// Go `GetDataCap`.
    pub fn get_data_cap(&self) -> usize {
        self.data.capacity()
    }

    /// Go allocator's `cap(col.elemBuf)` type-eligibility check.
    #[must_use]
    pub(crate) fn elem_buffer_capacity(&self) -> usize {
        self.elem_buf.as_ref().map_or(0, Vec::capacity)
    }

    pub(crate) fn elem_buffer_len(&self) -> usize {
        self.elem_buf.as_ref().map_or(0, Vec::len)
    }

    /// Go `Rows`: the number of rows currently stored.
    pub fn rows(&self) -> usize {
        self.length
    }

    /// Go `IsNull`: whether row `row_idx` is null.
    #[inline]
    pub fn is_null(&self, row_idx: usize) -> bool {
        let null_byte = self.null_bitmap[row_idx / 8];
        null_byte & (1 << (row_idx & 7)) == 0
    }

    /// Go `appendNullBitmap`: extend the bitmap for the next row, marking it
    /// not-null when `not_null` is set (a null leaves the bit at 0).
    #[inline]
    pub fn append_null_bitmap(&mut self, not_null: bool) {
        append_null_bit(&mut self.null_bitmap, self.length, not_null);
    }

    /// Go `Reserve`: preserve current content while reserving additional
    /// bitmap/data/offset capacity.
    pub fn reserve(&mut self, more_null_bitmap: usize, more_data: usize, more_offsets: usize) {
        self.null_bitmap.reserve(more_null_bitmap);
        self.data.reserve(more_data);
        self.offsets.reserve(more_offsets);
    }

    /// Go `CalculateLenDeltaForAppendCellNTimesForNullBitMap`.
    pub fn calculate_len_delta_for_append_cell_n_times_for_null_bit_map(&self, times: usize) -> usize {
        ((self.length + times + 7) >> 3).saturating_sub(self.null_bitmap.len())
    }

    /// Go `CalculateLenDeltaForAppendCellNTimesForFixedElem`.
    pub fn calculate_len_delta_for_append_cell_n_times_for_fixed_elem(src: &Column, times: usize) -> usize {
        src.elem_buffer_len().saturating_mul(times)
    }

    /// Go `CalculateLenDeltaForAppendCellNTimesForVarElem`.
    pub fn calculate_len_delta_for_append_cell_n_times_for_var_elem(src: &Column, row: usize, times: usize) -> usize {
        let cell_len = usize::try_from(src.offsets.at(row + 1) - src.offsets.at(row))
            .expect("column offsets are non-decreasing");
        cell_len.saturating_mul(times)
    }

    /// Go `AppendCellNTimes`: append one source cell `times` times, preserving
    /// both bytes and nullity.
    pub fn append_cell_n_times(&mut self, src: &Column, row: usize, times: usize) {
        if times == 0 {
            return;
        }
        let fixed = self.is_fixed();
        let width = src.elem_buffer_len();
        let Self {
            data,
            null_bitmap,
            offsets,
            length,
            ..
        } = self;
        let appended = data.append_owned(|data| {
            let source_data = src.data.read();
            if times == 1 {
                append_null_bit(null_bitmap, *length, !src.is_null(row));
            } else {
                append_null_run(null_bitmap, *length, !src.is_null(row), times);
            }
            let (start, end) = if fixed {
                (row * width, (row + 1) * width)
            } else {
                (src.offsets.at(row) as usize, src.offsets.at(row + 1) as usize)
            };
            let cell = &source_data[start..end];
            if fixed {
                match width {
                    4 => append_fixed_copies::<4>(data, cell, times),
                    8 => append_fixed_copies::<8>(data, cell, times),
                    40 => append_fixed_copies::<40>(data, cell, times),
                    _ => {
                        for _ in 0..times {
                            data.go_extend_from_slice(cell);
                        }
                    }
                }
            } else {
                append_variable_copies(data, offsets, cell, times);
            }
            *length += times;
        });
        if appended {
            return;
        }

        self.append_cell_n_times_scalar(src, row, times);
    }

    /// Scalar copy-on-write fallback for `append_cell_n_times`.
    ///
    /// Keep this path deliberately close to Go's cell append. It is used only
    /// when the destination byte storage is shared or frozen; the ordinary
    /// owned path above handles all repetitions with one source read.
    fn append_cell_n_times_scalar(&mut self, src: &Column, row: usize, times: usize) {
        let not_null = !src.is_null(row);
        if times == 1 {
            self.append_null_bitmap(not_null);
        } else {
            self.append_multi_same_null_bitmap(not_null, times);
        }
        if self.is_fixed() {
            let elem_len = src.elem_buffer_len();
            let start = row * elem_len;
            for _ in 0..times {
                self.data
                    .extend_from_range(&src.data, start..start + elem_len);
            }
        } else {
            let start = usize::try_from(src.offsets.at(row)).expect("non-negative offset");
            let end = usize::try_from(src.offsets.at(row + 1)).expect("non-negative offset");
            for _ in 0..times {
                self.data.extend_from_range(&src.data, start..end);
                self.offsets.go_push(self.data.len() as i64);
            }
        }
        self.length += times;
    }

    /// Appends Go's source-row/count runs for one output column as a batch.
    /// The owned path borrows the source bytes once; shallow destinations
    /// retain Go's copy-on-write behavior through the scalar fallback.
    pub fn append_cell_runs<I>(&mut self, src: &Column, runs: I)
    where
        I: Iterator<Item = (usize, usize)> + Clone,
    {
        let fixed = self.is_fixed();
        let width = src.elem_buffer_len();
        let Self {
            data,
            null_bitmap,
            offsets,
            length,
            ..
        } = self;
        let appended = data.append_owned(|data| {
            let source_data = src.data.read();
            for (row, times) in runs.clone() {
                if times == 0 {
                    continue;
                }
                if times == 1 {
                    append_null_bit(null_bitmap, *length, !src.is_null(row));
                } else {
                    append_null_run(null_bitmap, *length, !src.is_null(row), times);
                }
                let (start, end) = if fixed {
                    (row * width, (row + 1) * width)
                } else {
                    (src.offsets.at(row) as usize, src.offsets.at(row + 1) as usize)
                };
                let cell = &source_data[start..end];
                if fixed {
                    match width {
                        4 => append_fixed_copies::<4>(data, cell, times),
                        8 => append_fixed_copies::<8>(data, cell, times),
                        40 => append_fixed_copies::<40>(data, cell, times),
                        _ => {
                            for _ in 0..times {
                                data.go_extend_from_slice(cell);
                            }
                        }
                    }
                } else {
                    append_variable_copies(data, offsets, cell, times);
                }
                *length += times;
            }
        });
        if !appended {
            for (row, times) in runs {
                self.append_cell_n_times_scalar(src, row, times);
            }
        }
    }

    /// Appends already-sliced raw cells in one column-wide pass.
    ///
    /// Go's join reconstruction keeps the destination column append-only while
    /// it visits a batch of build rows. Keep the backing vector and null
    /// bitmap borrowed once for that same pass instead of re-entering the
    /// single-cell `AppendCellFromRawData` path for every row.
    pub fn append_raw_cells<'a, I>(&mut self, cells: I)
    where
        I: Iterator<Item = (bool, &'a [u8])> + Clone,
    {
        let fixed = self.is_fixed();
        // Each cell is one Go append, so the buffers grow as Go's do. Keep
        // the appends inside `append_owned`: shallow/frozen views must
        // retain their copy-on-write fallback semantics.
        if cells.clone().next().is_none() {
            return;
        }
        let Self {
            data,
            null_bitmap,
            offsets,
            length,
            ..
        } = self;
        let appended = data.append_owned(|data| {
            for (not_null, cell) in cells.clone() {
                append_null_bit(null_bitmap, *length, not_null);
                data.go_extend_from_slice(cell);
                if !fixed {
                    offsets.go_push(data.len() as i64);
                }
                *length += 1;
            }
        });
        if appended {
            return;
        }
        for (not_null, cell) in cells {
            append_null_bit(null_bitmap, *length, not_null);
            data.go_extend_from_slice(cell);
            if !fixed {
                offsets.go_push(data.len() as i64);
            }
            *length += 1;
        }
    }

    /// Go `reset` (lowercase): drop all rows but keep the element type. A
    /// var-length column keeps its leading `0` offset.
    #[inline]
    pub fn reset(&mut self) {
        self.length = 0;
        self.null_bitmap.clear();
        if !self.offsets.is_empty() {
            self.offsets.truncate(1);
        } else if !self.is_fixed() {
            self.offsets.go_push(0);
        }
        self.data.reset();
    }

    /// Go exported `Reset(EvalType)`: clear the column and reset its physical
    /// element shape for the requested evaluation type.
    pub fn reset_for_eval_type(&mut self, eval_type: EvalType) {
        self.allocate_for_eval_type(eval_type, 0);
    }

    /// `Resize*(n, false)` for a fixed-width evaluation type, `Reserve*(n)`
    /// for a variable-width one: Go `genVecFromConstExpr` and builtins with
    /// their own result buffers.
    pub fn allocate_for_eval_type(&mut self, eval_type: EvalType, n: usize) {
        match eval_type {
            EvalType::Int => self.resize_int64(n, false),
            EvalType::Real => self.resize_float64(n, false),
            EvalType::Decimal => self.resize_decimal(n, false),
            EvalType::String => self.reserve_string(n),
            EvalType::Datetime | EvalType::Timestamp => self.resize_time(n, false),
            EvalType::Duration => self.resize_go_duration(n, false),
            EvalType::Json => self.reserve_json(n),
            EvalType::VectorFloat32 => self.reserve_vector_float32(n),
        }
    }

    /// Go `finishAppendFixed`: commit the scratch `elem_buf` as one not-null row.
    fn finish_append_fixed(&mut self) {
        self.data.go_extend_from_slice(
            self.elem_buf
                .as_deref()
                .expect("fixed append requires a fixed column"),
        );
        self.null_bitmap.append_set_bit(self.length);
        self.length += 1;
    }

    fn write_elem_buf(&mut self, bytes: &[u8]) {
        let elem_buf = self
            .elem_buf
            .as_mut()
            .expect("fixed append requires a fixed column");
        let copied = elem_buf.len().min(bytes.len());
        elem_buf[..copied].copy_from_slice(&bytes[..copied]);
    }

    /// Go `AppendInt64`.
    #[inline]
    pub fn append_int64(&mut self, value: i64) {
        self.append_fixed(value.to_ne_bytes());
    }

    /// Go `AppendUint64`.
    #[inline]
    pub fn append_uint64(&mut self, value: u64) {
        self.append_fixed(value.to_ne_bytes());
    }

    fn append_fixed<const N: usize>(&mut self, bytes: [u8; N]) {
        if let Some(buffer) = self.elem_buf.as_deref_mut().filter(|buffer| buffer.len() == N) {
            // Go keeps these bytes in the scratch element for the next NULL.
            buffer.copy_from_slice(&bytes);
            self.data.extend_from_array(&bytes);
            self.null_bitmap.append_set_bit(self.length);
            self.length += 1;
        } else {
            self.write_elem_buf(&bytes);
            self.finish_append_fixed();
        }
    }

    /// Go `AppendFloat32`.
    #[inline]
    pub fn append_float32(&mut self, value: f32) {
        self.append_fixed(value.to_ne_bytes());
    }

    /// Go `AppendFloat64`.
    pub fn append_float64(&mut self, value: f64) {
        self.write_elem_buf(&value.to_ne_bytes());
        self.finish_append_fixed();
    }

    /// Go `AppendTime`: append a `types.Time` value as one fixed 8-byte row.
    ///
    /// Go stores the raw in-memory `types.Time` (a single packed `uint64`
    /// `CoreTime` with the type/fsp metadata in the low 4 bits) via an
    /// `unsafe.Pointer` cast; `Time::go_raw` is that exact bit pattern.
    pub fn append_time(&mut self, t: Time) {
        self.write_elem_buf(&t.go_raw().to_ne_bytes());
        self.finish_append_fixed();
    }

    /// Go `AppendDuration`: append a duration as its `int64` nanosecond count
    /// (Go `int64(dur.Duration)`). Fsp is ignored, exactly as in Go.
    pub fn append_duration(&mut self, dur: MySqlDuration) {
        self.append_int64(dur.nanoseconds());
    }

    /// Go `AppendMyDecimal`: append a decimal as the raw 40-byte
    /// `types.MyDecimal` struct (Go writes it through `unsafe.Pointer`; the
    /// bytes are identical).
    pub fn append_my_decimal(&mut self, dec: &MyDecimal) {
        self.append_fixed(dec.to_raw_bytes());
    }

    /// Go `GetDecimal`: the decimal in the specific row.
    ///
    /// # Panics
    /// Panics if the stored bytes are not a valid `MyDecimal`; every value
    /// written by [`Column::append_my_decimal`] round-trips.
    pub fn get_my_decimal(&self, row_id: usize) -> MyDecimal {
        let bytes: [u8; MYDECIMAL_STRUCT_SIZE] = self.fixed_elem::<MYDECIMAL_STRUCT_SIZE>(row_id);
        MyDecimal::from_raw_bytes(bytes).expect("chunk decimal cell holds a valid MyDecimal")
    }

    /// Reads a fixed decimal cell directly as an i128 coefficient and scale.
    /// Values outside that representation return `None` so callers can fall
    /// back to [`Self::get_my_decimal`] without changing SQL semantics.
    #[must_use]
    pub fn get_my_decimal_i128_scaled(&self, row_id: usize) -> Option<(i128, u32)> {
        let start = row_id * MYDECIMAL_STRUCT_SIZE;
        let data = self.data.read();
        MyDecimal::i128_scaled_from_raw_bytes(&data[start..start + MYDECIMAL_STRUCT_SIZE])
    }

    /// Borrows the packed decimal bytes once for a columnar hot loop. The
    /// regular row accessor must reacquire the backing view for every row;
    /// count-only residual joins can safely keep one read view while they
    /// scan the complete chunk.
    pub fn with_my_decimal_data<R>(&self, f: impl FnOnce(&[u8]) -> R) -> R {
        f(self.data.read().as_ref())
    }

    /// Go `GetTime`: the `types.Time` in the specific row.
    ///
    /// # Panics
    /// Panics if the stored bits are not a valid packed `types.Time`; every
    /// value written by [`Column::append_time`] round-trips.
    pub fn get_time(&self, row_id: usize) -> Time {
        Time::from_go_raw(u64::from_ne_bytes(self.fixed_elem::<8>(row_id)))
            .expect("chunk Time cell holds a valid packed types.Time")
    }

    /// Go `GetDuration`: the duration in the specific row, with `fill_fsp`
    /// stamped on as the fractional-second precision (the column itself does
    /// not store fsp).
    ///
    pub fn get_duration(&self, row_id: usize, fill_fsp: i64) -> MySqlDuration {
        MySqlDuration::from_raw_parts(self.get_int64(row_id), fill_fsp)
    }

    /// Go `appendNameValue`: a name/value cell is the 8-byte native-endian
    /// `uint64` value followed by the name bytes, in one variable-length row.
    /// This is the layout `Column::get_name_value` and the chunk-codec
    /// decoder both read.
    fn append_name_value(&mut self, name: &[u8], value: u64) {
        debug_assert!(
            !self.is_fixed(),
            "append_name_value on a fixed-length column"
        );
        self.data.go_extend_from_slice(&value.to_ne_bytes());
        self.data.go_extend_from_slice(name);
        self.finish_append_var();
    }

    /// Go `AppendEnum`.
    pub fn append_enum(&mut self, value: &MysqlEnum) {
        self.append_name_value(value.name_bytes(), value.value());
    }

    /// Go `AppendSet`.
    pub fn append_set(&mut self, value: &MysqlSet) {
        self.append_name_value(value.name_bytes(), value.value());
    }

    /// Go `getNameValue`: an empty cell is the zero pair, exactly as in Go;
    /// otherwise the leading 8 bytes are the value and the rest is the name.
    ///
    /// # Panics
    /// Panics on a non-empty cell shorter than the 8-byte value prefix, which
    /// is not producible by [`Column::append_enum`]/[`Column::append_set`].
    #[must_use]
    pub fn get_name_value(&self, row_id: usize) -> (GoString, u64) {
        let cell = self.get_bytes(row_id);
        let (name, value) = name_value_parts(&cell);
        (GoString::from(name), value)
    }

    pub(crate) fn get_name_value_number(&self, row_id: usize) -> u64 {
        let data = self.data.read();
        name_value_parts(&data[self.var_byte_range(row_id)]).1
    }

    /// Go `GetEnum`.
    pub fn get_enum(&self, row_id: usize) -> MysqlEnum {
        let (name, value) = self.get_name_value(row_id);
        MysqlEnum::new(name, value)
    }

    /// Go `GetSet`.
    pub fn get_set(&self, row_id: usize) -> MysqlSet {
        let (name, value) = self.get_name_value(row_id);
        MysqlSet::new(name, value)
    }

    /// Go `AppendNull`: leave the null bit unset, then keep element positions
    /// consistent. A fixed column appends the scratch element. A variable
    /// column repeats the last offset.
    #[inline]
    pub fn append_null(&mut self) {
        self.append_null_bitmap(false);
        if let Some(bytes) = self.elem_buf.as_deref() {
            if let Ok(bytes) = <&[u8; 8]>::try_from(bytes) {
                self.data.extend_from_array(bytes);
            } else {
                self.data.go_extend_from_slice(bytes);
            }
        } else {
            self.offsets.go_push(self.offsets.at(self.length));
        }
        self.length += 1;
    }

    /// Go `AppendNNulls`.
    pub fn append_n_nulls(&mut self, n: usize) {
        if n == 0 {
            return;
        }
        self.append_multi_same_null_bitmap(false, n);
        if self.is_fixed() {
            for _ in 0..n {
                self.data.go_extend_from_slice(
                    self.elem_buf
                        .as_deref()
                        .expect("fixed column has an element buffer"),
                );
            }
        } else {
            let current = self.offsets.at(self.length);
            self.offsets.append_repeated_offset(current, n);
        }
        self.length += n;
    }

    /// Go `finishAppendVar`: commit the bytes appended to `data` as one not-null
    /// variable-length row (records the new end offset).
    fn finish_append_var(&mut self) {
        self.null_bitmap.append_set_bit(self.length);
        self.offsets.go_push(self.data.len() as i64);
        self.length += 1;
    }

    /// Go `AppendString`: append a string's bytes as one row.
    pub fn append_string(&mut self, value: impl GoStringSource) {
        debug_assert!(!self.is_fixed(), "append_string on a fixed-length column");
        self.append_bytes(value.as_go_bytes());
    }

    /// Go `AppendBytes`: append raw bytes as one row.
    #[inline]
    pub fn append_bytes(&mut self, bytes: &[u8]) {
        debug_assert!(!self.is_fixed(), "append_bytes on a fixed-length column");
        self.data.go_extend_from_slice(bytes);
        self.finish_append_bytes(bytes.len());
    }

    pub(crate) fn append_byte_array<const N: usize>(&mut self, bytes: &[u8; N]) {
        debug_assert!(!self.is_fixed(), "append_bytes on a fixed-length column");
        if N != 0 {
            self.data.extend_from_array(bytes);
        }
        self.finish_append_bytes(N);
    }

    pub(crate) fn try_append_prefixed_bytes<const N: usize>(
        &mut self,
        prefix: &[u8; N],
        payload: &[u8],
    ) -> bool {
        debug_assert!(!self.is_fixed(), "append_bytes on a fixed-length column");
        if !self.data.try_append_prefixed(prefix, payload) {
            return false;
        }
        self.finish_append_bytes(N + payload.len());
        true
    }

    fn finish_append_bytes(&mut self, len: usize) {
        if len >= Self::MIN_STRING_BACKING_BYTES {
            self.data.retain_for_slices();
        }
        self.finish_append_var();
    }

    /// Appends nullable byte rows from fragments. The length hint reserves space
    /// for one complete row before copying the fragments into the column.
    pub fn append_byte_rows<'a, I>(
        &mut self,
        mut rows: impl ExactSizeIterator<Item = Option<(usize, I)>>,
    ) where
        I: IntoIterator<Item = &'a [u8]>,
    {
        let result: Result<(), std::convert::Infallible> =
            self.try_append_byte_rows(rows.len(), |_, output| {
                let Some((width, fragments)) = rows.next().expect("byte row") else {
                    return Ok(false);
                };
                output.reserve(width);
                for fragment in fragments {
                    output.append(fragment);
                }
                Ok(true)
            });
        match result {
            Ok(()) => {}
            Err(never) => match never {},
        }
    }

    /// Replaces the column with strings supplied in fixed-size byte arrays.
    /// Each array's prefix defines the visible bytes of its row.
    /// If reading a row fails, completed rows remain in the column.
    pub fn try_write_short_string_rows<'a, const N: usize, E>(
        &mut self,
        rows: usize,
        mut read: impl FnMut(usize) -> Result<Option<(&'a [u8; N], usize)>, E>,
    ) -> Result<(), E> {
        assert!(N < Self::MIN_STRING_BACKING_BYTES);
        self.reserve_string_with_size_hint(rows, N);
        if rows == 0 {
            return Ok(());
        }
        let Self {
            data,
            null_bitmap,
            offsets,
            length,
            ..
        } = self;
        let mut outcome = Ok(());
        if data.append_owned(|data| {
            data.resize(rows * N, 0);
            extend_null_bitmap(null_bitmap, rows);
            let offsets = offsets.make_owned();
            offsets.resize(rows + 1, 0);
            let mut end = 0;
            for (row, offset) in offsets[1..].iter_mut().enumerate() {
                match read(row) {
                    Ok(Some((bytes, width))) => {
                        assert!(width <= N);
                        data[end..end + N].copy_from_slice(bytes);
                        end += width;
                        null_bitmap[row >> 3] |= 1 << (row & 7);
                    }
                    Ok(None) => {}
                    Err(err) => {
                        outcome = Err(err);
                        *length = row;
                        break;
                    }
                }
                *offset = end as i64;
            }
            if outcome.is_ok() {
                *length = rows;
            }
            data.truncate(end);
            offsets.truncate(*length + 1);
            null_bitmap.truncate((*length + 7) >> 3);
        }) {
            return outcome;
        }
        self.try_append_byte_rows(rows, |row, out| {
            if let Some((bytes, width)) = read(row)? {
                out.append(&bytes[..width]);
                Ok(true)
            } else {
                Ok(false)
            }
        })
    }

    /// Writes each row directly into the column when its backing is writable.
    /// A false return writes NULL. An error leaves completed rows in the column.
    #[inline]
    pub fn try_append_byte_rows<E>(
        &mut self,
        rows: usize,
        mut write: impl FnMut(usize, &mut ByteRow<'_>) -> Result<bool, E>,
    ) -> Result<(), E> {
        debug_assert!(!self.is_fixed());
        if rows == 0 {
            return Ok(());
        }
        let Self {
            data,
            null_bitmap,
            offsets,
            length,
            ..
        } = self;
        let mut retain = false;
        let mut error = None;
        if data.append_owned(|data| {
            extend_null_bitmap(null_bitmap, *length + rows);
            let offsets = offsets.make_owned();
            for row in 0..rows {
                let begin = data.len();
                let present = match write(row, &mut ByteRow(data)) {
                    Ok(present) => present,
                    Err(err) => {
                        data.truncate(begin);
                        error = Some(err);
                        break;
                    }
                };
                if !present {
                    data.truncate(begin);
                }
                null_bitmap[*length >> 3] |= u8::from(present) << (*length & 7);
                retain |= data.len() - begin >= Self::MIN_STRING_BACKING_BYTES;
                offsets.go_push(data.len() as i64);
                *length += 1;
            }
            null_bitmap.truncate((*length + 7) >> 3);
        }) {
            if retain {
                data.retain_for_slices();
            }
            return error.map_or(Ok(()), Err);
        }

        let mut value = Vec::new();
        for row in 0..rows {
            value.clear();
            if write(row, &mut ByteRow(&mut value))? {
                self.append_bytes(&value);
            } else {
                self.append_null();
            }
        }
        Ok(())
    }

    pub(crate) fn retain_cell_bytes(
        &self,
        row: usize,
        range: Option<std::ops::Range<usize>>,
    ) -> Option<RetainedBytes> {
        self.data.retained_slice(self.retained_cell_range(row, range)?)
    }

    pub(crate) fn try_snapshot_var_cell(&self, row: usize) -> Option<ColumnBytes<'static>> {
        let range = self.present_var_cell_range(row)?;
        if range.len() <= INLINE_COPY_BYTES {
            return Some(ColumnBytes::copied(self.data.read().get(range)?));
        }
        self.data.retained_slice(range).map(ColumnBytes::retained)
    }

    pub(crate) fn snapshot_var_bytes(&self, row: usize) -> ColumnBytes<'static> {
        let range = self.var_byte_range(row);
        if range.len() > INLINE_COPY_BYTES && row < self.length && !self.is_null(row) {
            if let Some(bytes) = self.data.retained_slice(range.clone()) {
                return ColumnBytes::retained(bytes);
            }
        }
        ColumnBytes::copied(&self.data.read()[range])
    }

    pub(crate) fn retain_data_for_alias(&mut self) {
        if self.is_fixed() || self.data.len() <= INLINE_COPY_BYTES {
            return;
        }
        // The aggregate size can prove a cell is too wide for an inline
        // snapshot. Inspect small columns directly, without making alias
        // creation scan every offset in a large column.
        let has_wide_cell = self.data.len() > self.length.saturating_mul(INLINE_COPY_BYTES)
            || self.length <= 8
                && (0..self.length).any(|row| {
                    self.offsets
                        .get(row)
                        .zip(self.offsets.get(row + 1))
                        .is_some_and(|(start, end)| end.saturating_sub(start) > INLINE_COPY_BYTES as i64)
                });
        if has_wide_cell {
            self.data.retain_for_slices();
        }
    }

    fn retained_cell_range(
        &self,
        row: usize,
        range: Option<std::ops::Range<usize>>,
    ) -> Option<std::ops::Range<usize>> {
        let std::ops::Range { start, end } = self.present_var_cell_range(row)?;
        let len = end.checked_sub(start)?;
        let range = range.unwrap_or(0..len);
        if range.len() < Self::MIN_RETAINED_CELL_BYTES || range.end > len {
            return None;
        }
        Some(start + range.start..start + range.end)
    }

    pub(crate) fn try_borrow_cell_bytes(&self, row: usize) -> Option<&[u8]> {
        self.borrow_cell_with_range(row).map(|(cell, _)| cell)
    }

    pub(crate) fn borrow_cell_with_range(
        &self,
        row: usize,
    ) -> Option<(&[u8], std::ops::Range<usize>)> {
        let range = self.present_var_cell_range(row)?;
        let bytes = self.data.try_borrow()?;
        Some((bytes.get(range.clone())?, range))
    }

    /// Borrows variable-width bytes after the caller has checked the null bit.
    pub(crate) fn borrow_nonnull_var_cell(&self, row: usize) -> Option<&[u8]> {
        self.data.try_borrow()?.get(self.var_byte_range(row))
    }

    /// Zero-copy borrow of the full backing byte slice when unshared.
    #[inline]
    pub fn borrow_var_data(&self) -> Option<&[u8]> {
        if self.is_fixed() {
            return None;
        }
        self.data.try_borrow()
    }

    /// Slices `data` (obtained from [`Self::borrow_var_data`]) to `row_id`'s cell.
    #[inline]
    pub fn slice_var_cell<'a>(&self, data: &'a [u8], row_id: usize) -> &'a [u8] {
        &data[self.var_byte_range(row_id)]
    }

    fn present_var_cell_range(&self, row: usize) -> Option<std::ops::Range<usize>> {
        if self.is_fixed() || row >= self.length || self.is_null(row) {
            return None;
        }
        self.offsets.as_slice().get_cell_range(row)
    }

    /// Go `AppendVectorFloat32`: append the vector's serialized little-endian
    /// image as one variable-length cell.
    pub fn append_vector_float32(&mut self, value: &VectorFloat32) {
        debug_assert!(
            !self.is_fixed(),
            "append_vector_float32 on a fixed-length column"
        );
        let width = value.serialized_size();
        if !self.data.append_owned(|data| {
            crate::go_append::go_grow(data, width);
            value.serialize_to(data);
        }) {
            self.data.go_extend_from_slice(&value.serialize());
        }
        self.finish_append_bytes(width);
    }

    /// Go `Column.AppendJSON`.
    pub fn append_json(&mut self, value: &tidb_datatype::BinaryJSON) {
        debug_assert!(!self.is_fixed(), "append_json on a fixed-length column");
        let width = 1 + value.value().len();
        self.data.append_json(value, width);
        self.finish_append_bytes(width);
    }

    pub(crate) fn append_checked_json_bytes(
        &mut self,
        encoded: &[u8],
        layout: tidb_datatype::EncodedJSONLayout,
    ) {
        let start = self.data.len();
        self.append_bytes(encoded);
        if encoded.len() >= Self::MIN_RETAINED_CELL_BYTES {
            self.data.remember_json_layout(start..self.data.len(), layout);
        }
    }

    /// Records a checked layout for a JSON value written through a byte row.
    /// The layout must belong to the exact type tag and payload at `row`.
    pub fn remember_json_layout(&mut self, row: usize, layout: tidb_datatype::EncodedJSONLayout) {
        self.data.remember_json_layout(self.var_byte_range(row), layout);
    }

    pub(crate) fn known_json_layout(&self, row: usize) -> Option<tidb_datatype::EncodedJSONLayout> {
        self.data.known_json_layout(&self.var_byte_range(row))
    }

    pub(crate) fn retain_json_slice(
        &self,
        row: usize,
        range: std::ops::Range<usize>,
    ) -> Option<(bytes::Bytes, Option<tidb_datatype::EncodedJSONLayout>)> {
        let bytes = self.data.retained_json_slice(self.retained_cell_range(row, Some(range))?)?;
        Some((bytes, self.known_json_layout(row)))
    }

    pub(crate) fn var_byte_range(&self, row_id: usize) -> std::ops::Range<usize> {
        self.offsets.cell_range(row_id)
    }

    /// Go `GetBytes`: the raw bytes of a variable-length row.
    ///
    /// TiDB strings are arbitrary byte sequences. The returned guard behaves
    /// like a byte slice while keeping shared storage stable for its borrow.
    pub fn get_bytes(&self, row_id: usize) -> ColumnBytes<'_> {
        ColumnBytes::borrowed(self.data.read(), self.var_byte_range(row_id))
    }

    /// Go `Column.GetString`, represented with [`GoString`] so arbitrary Go
    /// string bytes are not rejected as invalid UTF-8.
    #[inline]
    pub fn get_string(&self, row_id: usize) -> GoString {
        self.data.get_string(self.var_byte_range(row_id))
    }

    pub(crate) fn write_string_datum(
        &self,
        row_id: usize,
        collation: tidb_charset::Collation,
        datum: &mut tidb_datatype::Datum,
    ) {
        self.data.write_string_datum(
            self.var_byte_range(row_id),
            collation,
            Self::MIN_RETAINED_CELL_BYTES,
            datum,
        );
    }

    pub(crate) fn select_string_datum(
        &self,
        row: usize,
        collation: tidb_charset::Collation,
        select: impl FnOnce(&[u8]) -> std::ops::Range<usize>,
    ) -> Option<tidb_datatype::Datum> {
        if self.is_fixed() || row >= self.length {
            return None;
        }
        let mut datum = tidb_datatype::Datum::Null;
        if self.is_null(row) {
            return Some(datum);
        }
        let cell = self.var_byte_range(row);
        let bytes = self.data.read();
        let selected = select(&bytes[cell.clone()]);
        assert!(selected.start <= selected.end && selected.end <= cell.len());
        let selected = cell.start + selected.start..cell.start + selected.end;
        match bytes {
            SharedBytesRead::Owned(_) => self.data.write_string_datum(
                selected,
                collation,
                Self::MIN_RETAINED_CELL_BYTES,
                &mut datum,
            ),
            SharedBytesRead::Shared { .. } => datum.set_copied_string(&bytes[selected], collation),
        }
        Some(datum)
    }

    /// Go `GetJSON`: the cell's first byte is the JSON type code and the rest
    /// is the value, which is exactly what a `BinaryJSON` carries.
    pub fn get_json(&self, row_id: usize) -> BinaryJSON {
        self.json_cell(row_id, false)
            .expect("a JSON cell always carries its type code")
    }

    pub(crate) fn json_cell(&self, row_id: usize, checked: bool) -> Option<BinaryJSON> {
        let mut layout = None;
        if let Some(range) = self.retained_cell_range(row_id, None) {
            layout = if checked {
                self.data.cached_json_layout(range.clone())
            } else {
                self.data.known_json_layout(&range)
            };
            if let Some(mut cell) = self.data.retained_json_slice(range) {
                let type_code = cell[0];
                cell.advance(1);
                return Some(
                    BinaryJSON::from_shared_parts(type_code, cell).with_known_layout(layout),
                );
            }
        }
        let cell = self.get_bytes(row_id);
        let (&type_code, value) = cell.split_first()?;
        Some(BinaryJSON::from_encoded_parts(type_code, value).with_known_layout(layout))
    }

    /// Go `GetVectorFloat32`: deserialize one vector cell. A malformed cell
    /// panics, matching Go's `panic(err)` path. A valid leading vector is
    /// accepted even when the cell has a suffix, matching the source decoder.
    #[inline]
    pub fn get_vector_float32(&self, row_id: usize) -> VectorFloat32 {
        self.try_vector_cell(row_id)
            .unwrap_or_else(|error| panic!("invalid VectorFloat32 chunk cell: {error}"))
    }

    pub(crate) fn try_vector_cell(&self, row_id: usize) -> Result<VectorFloat32, VectorError> {
        let range = self.var_byte_range(row_id);
        if range.len() >= Self::MIN_RETAINED_CELL_BYTES {
            if let Some(vector) = self.data.retained_vector(range.clone()) {
                return vector;
            }
        } else {
            #[cfg(target_endian = "little")]
            if range.len() >= Self::MIN_RETAINED_VECTOR_BYTES {
                if let Some(vector) = self.data.retained_small_vector(range.clone()) {
                    return vector;
                }
            }
        }
        let bytes = self.data.read();
        deserialize_vector_float32(&bytes[range]).map(|(value, _)| value)
    }

    /// Go `GetRaw`: the raw element bytes of a row, for either column kind.
    pub fn get_raw(&self, row_id: usize) -> ColumnBytes<'_> {
        if self.is_fixed() {
            let elem_len = self.elem_buffer_len();
            let start = row_id * elem_len;
            ColumnBytes::borrowed(self.data.read(), start..start + elem_len)
        } else {
            self.get_bytes(row_id)
        }
    }

    /// The cells of this column for one whole pass. Go reads a cell as
    /// `c.data[c.offsets.at(i):c.offsets.at(i+1)]`; a row-wise consumer here
    /// (the join's row table builder) reads through this view so the shared
    /// data is borrowed once per pass instead of once per cell by
    /// [`Self::get_raw`].
    pub fn raw_cells(&self) -> RawCells<'_> {
        RawCells {
            column: self,
            data: self.data.read(),
            fixed_len: self.is_fixed().then(|| self.elem_buffer_len()),
        }
    }

    /// Borrows the offsets and payload of a variable-width column when
    /// reading it needs no shared data lock.
    pub fn try_variable_cells(&self) -> Option<VariableCells<'_>> {
        if self.is_fixed() || self.data.is_shared() {
            return None;
        }
        let SharedBytesRead::Owned(data) = self.data.read() else {
            return None;
        };
        Some(VariableCells {
            data,
            offsets: self.offsets.as_slice(),
        })
    }

    /// Go `GetRawLength`.
    pub fn get_raw_length(&self, row_id: usize) -> usize {
        if self.is_fixed() {
            self.elem_buffer_len()
        } else {
            usize::try_from(self.offsets.at(row_id + 1) - self.offsets.at(row_id))
                .expect("column offsets are non-decreasing")
        }
    }

    /// Go `SetRaw`: copy as many input bytes as fit in the existing cell.
    /// Short input preserves the old tail; long input is truncated.
    pub fn set_raw(&mut self, row_id: usize, bytes: &[u8]) {
        let start = usize::try_from(self.offsets.at(row_id)).expect("non-negative offset");
        let end = usize::try_from(self.offsets.at(row_id + 1)).expect("non-negative offset");
        self.data.copy_from_slice(start..end, bytes);
    }

    /// Reverses the bytes of each non-null variable-length cell in place.
    pub fn reverse_var_cells(&mut self, rows: usize) {
        if rows == 0 {
            return;
        }
        let offsets = self.offsets.slice(0..rows + 1);
        let bitmap = &self.null_bitmap;
        self.data.with_write(|data| {
            for row in 0..rows {
                if bitmap[row / 8] & (1 << (row % 8)) != 0 {
                    data[offsets.at(row) as usize..offsets.at(row + 1) as usize].reverse();
                }
            }
        });
    }

    /// Go `chunkRowColDatum` / `Row.DatumWithBuffer` for a standalone
    /// column: the typed cell of `row_id` as a datum.
    pub fn datum_with_buffer(&self, row_id: usize, field_type: &FieldType, datum: &mut Datum) {
        crate::row::DatumCell { column: self, row: row_id }.datum_with_buffer(field_type, datum);
    }

    /// Go `GetInt64`.
    #[inline]
    pub fn get_int64(&self, row_id: usize) -> i64 {
        i64::from_ne_bytes(self.fixed_elem::<8>(row_id))
    }

    /// Go `GetUint64`.
    #[inline]
    pub fn get_uint64(&self, row_id: usize) -> u64 {
        u64::from_ne_bytes(self.fixed_elem::<8>(row_id))
    }

    /// Go `GetFloat32`.
    #[inline]
    pub fn get_float32(&self, row_id: usize) -> f32 {
        f32::from_ne_bytes(self.fixed_elem::<4>(row_id))
    }

    /// Go `GetFloat64`.
    #[inline]
    pub fn get_float64(&self, row_id: usize) -> f64 {
        f64::from_ne_bytes(self.fixed_elem::<8>(row_id))
    }

    /// Mutate all `i64` cells through an aligned, borrow-scoped slice.
    /// Changes commit only on normal return; a panic leaves packed bytes unchanged.
    pub fn with_int64s_mut<R>(&mut self, mutate: impl FnOnce(&mut [i64]) -> R) -> R {
        self.with_typed_values_mut(
            8,
            |bytes| i64::from_ne_bytes(bytes.try_into().expect("eight bytes")),
            |value, encoded| encoded.extend_from_slice(&value.to_ne_bytes()),
            mutate,
        )
    }

    /// Mutate all `u64` cells through an aligned, borrow-scoped slice.
    /// Changes commit only on normal return; a panic leaves packed bytes unchanged.
    pub fn with_uint64s_mut<R>(&mut self, mutate: impl FnOnce(&mut [u64]) -> R) -> R {
        self.with_typed_values_mut(
            8,
            |bytes| u64::from_ne_bytes(bytes.try_into().expect("eight bytes")),
            |value, encoded| encoded.extend_from_slice(&value.to_ne_bytes()),
            mutate,
        )
    }

    /// Mutate all `f32` cells through an aligned, borrow-scoped slice.
    /// Changes commit only on normal return; a panic leaves packed bytes unchanged.
    pub fn with_float32s_mut<R>(&mut self, mutate: impl FnOnce(&mut [f32]) -> R) -> R {
        self.with_typed_values_mut(
            4,
            |bytes| f32::from_ne_bytes(bytes.try_into().expect("four bytes")),
            |value, encoded| encoded.extend_from_slice(&value.to_ne_bytes()),
            mutate,
        )
    }

    /// Mutate all `f64` cells through an aligned, borrow-scoped slice.
    /// Changes commit only on normal return; a panic leaves packed bytes unchanged.
    pub fn with_float64s_mut<R>(&mut self, mutate: impl FnOnce(&mut [f64]) -> R) -> R {
        self.with_typed_values_mut(
            8,
            |bytes| f64::from_ne_bytes(bytes.try_into().expect("eight bytes")),
            |value, encoded| encoded.extend_from_slice(&value.to_ne_bytes()),
            mutate,
        )
    }

    /// Mutate all Go duration nanosecond values through an aligned slice.
    /// Changes commit only on normal return; a panic leaves packed bytes unchanged.
    pub fn with_go_durations_mut<R>(&mut self, mutate: impl FnOnce(&mut [i64]) -> R) -> R {
        self.with_int64s_mut(mutate)
    }

    /// Mutate all decimal cells through decoded `MyDecimal` values.
    /// Changes commit only on normal return; a panic leaves packed bytes unchanged.
    pub fn with_decimals_mut<R>(&mut self, mutate: impl FnOnce(&mut [MyDecimal]) -> R) -> R {
        self.with_typed_values_mut(
            MYDECIMAL_STRUCT_SIZE,
            |bytes| {
                let raw: [u8; MYDECIMAL_STRUCT_SIZE] =
                    bytes.try_into().expect("decimal cell width");
                MyDecimal::from_raw_bytes(raw).expect("chunk decimal cell holds a valid MyDecimal")
            },
            |value, encoded| encoded.extend_from_slice(&value.to_raw_bytes()),
            mutate,
        )
    }

    /// Mutate all packed time cells through decoded `Time` values.
    /// Changes commit only on normal return; a panic leaves packed bytes unchanged.
    pub fn with_times_mut<R>(&mut self, mutate: impl FnOnce(&mut [Time]) -> R) -> R {
        self.with_typed_values_mut(
            SIZE_TIME as usize,
            |bytes| {
                let raw = u64::from_ne_bytes(bytes.try_into().expect("time cell width"));
                Time::from_go_raw(raw).expect("chunk Time cell holds a valid packed types.Time")
            },
            |value, encoded| encoded.extend_from_slice(&value.go_raw().to_ne_bytes()),
            mutate,
        )
    }

    /// Mutate one cell's bytes without retaining a lock across user code.
    /// Changes commit only on normal return; a panic leaves packed bytes unchanged.
    pub fn with_cell_bytes_mut<R>(
        &mut self,
        row_id: usize,
        mutate: impl FnOnce(&mut [u8]) -> R,
    ) -> R {
        let range = self.cell_byte_range(row_id);
        let mut cell = self.data.read()[range.clone()].to_vec();
        let result = mutate(&mut cell);
        self.data.copy_from_slice(range, &cell);
        result
    }

    /// Replaces the exact bytes of an existing cell without changing its null bit.
    pub fn set_cell_bytes(&mut self, row_id: usize, bytes: &[u8]) {
        let range = self.cell_byte_range(row_id);
        assert_eq!(range.len(), bytes.len(), "cell byte width mismatch");
        self.data.copy_from_slice(range, bytes);
    }

    /// Applies width-preserving ASCII case conversion to packed string bytes.
    pub fn map_ascii_case<const UPPER: bool>(&mut self) {
        assert!(!self.is_fixed());
        self.data.with_write(|bytes| {
            if UPPER {
                bytes.make_ascii_uppercase();
            } else {
                bytes.make_ascii_lowercase();
            }
        });
    }

    fn cell_byte_range(&self, row_id: usize) -> std::ops::Range<usize> {
        if self.is_fixed() {
            let width = self.elem_buffer_len();
            row_id * width..(row_id + 1) * width
        } else {
            usize::try_from(self.offsets.at(row_id)).expect("non-negative offset")
                ..usize::try_from(self.offsets.at(row_id + 1)).expect("non-negative offset")
        }
    }

    /// Transforms non-null fixed cells in row order. Returning `None` marks
    /// the cell null. Results already written are retained if the mapper fails.
    pub fn try_map_fixed_rows<const N: usize, E>(
        &mut self,
        mut map: impl FnMut([u8; N]) -> Result<Option<[u8; N]>, E>,
    ) -> Result<(), E> {
        self.with_fixed_cells_mut(|cells, bitmap| {
            for (row, cell) in cells.iter_mut().enumerate() {
                let bit = 1 << (row & 7);
                if bitmap[row >> 3] & bit == 0 {
                    continue;
                }
                if let Some(value) = map(*cell)? {
                    *cell = value;
                } else {
                    bitmap[row >> 3] &= !bit;
                }
            }
            Ok(())
        })
    }

    /// Updates packed fixed-width cells and their null bitmap without resizing.
    pub fn with_fixed_cells_mut<const N: usize, T>(
        &mut self,
        update: impl FnOnce(&mut [[u8; N]], &mut [u8]) -> T,
    ) -> T {
        assert!(self.is_fixed() && self.elem_buffer_len() == N && N != 0);
        if self.length == 0 {
            return update(&mut [], &mut []);
        }
        let bitmap = &mut self.null_bitmap;
        self.data
            .with_write(|bytes| update(bytes.as_chunks_mut::<N>().0, bitmap))
    }

    /// Maps the non-null Float64 cells in their existing packed allocation.
    pub fn map_float64_rows(&mut self, mut map: impl FnMut(f64) -> Option<f64>) {
        self.try_map_fixed_rows(|cell| {
            Ok::<_, std::convert::Infallible>(map(f64::from_ne_bytes(cell)).map(f64::to_ne_bytes))
        })
        .unwrap();
    }

    fn with_typed_values_mut<T, R>(
        &mut self,
        width: usize,
        mut decode: impl FnMut(&[u8]) -> T,
        mut encode: impl FnMut(&T, &mut Vec<u8>),
        mutate: impl FnOnce(&mut [T]) -> R,
    ) -> R {
        let byte_len = self
            .length
            .checked_mul(width)
            .expect("typed column view size overflow");
        let snapshot = self.data.snapshot();
        assert!(
            byte_len <= snapshot.len(),
            "typed column view exceeds packed data"
        );
        let mut values: Vec<T> = snapshot[..byte_len]
            .chunks_exact(width)
            .map(&mut decode)
            .collect();
        let result = mutate(&mut values);
        let mut encoded = Vec::with_capacity(byte_len);
        for value in &values {
            encode(value, &mut encoded);
        }
        assert_eq!(encoded.len(), byte_len, "typed encoder changed cell width");
        self.data.copy_from_slice(0..byte_len, &encoded);
        result
    }

    /// Go `resize`, shared by the exported fixed-width resize helpers.
    fn resize_fixed(&mut self, n: usize, type_size: usize, is_null: bool) {
        let data_len = n.checked_mul(type_size).expect("column size overflow");
        self.data.resize_preserving(data_len);
        if !is_null {
            self.data.fill(0);
        }

        // Go: `nullBitmap[:sizeNulls]` within its capacity, else
        // `make([]byte, sizeNulls)`.
        let size_nulls = (n + 7) >> 3;
        if size_nulls > self.null_bitmap.capacity() {
            self.null_bitmap = vec![0; size_nulls].into();
        } else {
            self.null_bitmap.resize(size_nulls, 0);
        }
        self.null_bitmap.fill(if is_null { 0 } else { 0xff });
        if !is_null && n & 7 != 0 {
            let last = self
                .null_bitmap
                .last_mut()
                .expect("non-zero row count has a bitmap byte");
            *last = ((1u16 << (n & 7)) - 1) as u8;
        }

        // Go re-slices `elemBuf` here.  In particular, resizing an existing
        // fixed-width column does not zero the append scratch buffer: a later
        // AppendNull copies the last scratch value into the null cell.  Rust's
        // `Vec::resize` preserves the bytes when the length is unchanged,
        // which is the ordinary same-evaluation-type path.
        self.elem_buf
            .get_or_insert_with(Vec::new)
            .resize(type_size, 0);
        // Go's fixed-width resize does not touch `offsets`.  A column that was
        // previously variable-width therefore retains that slice header; it
        // is reused if the column later becomes variable-width again.
        self.length = n;
    }

    /// Go `reserve`, shared by variable-width Reserve* helpers.
    fn reserve_var(&mut self, n: usize, estimated_size: usize) {
        let get_data_cap = n
            .checked_mul(estimated_size)
            .expect("column reserve size overflow");
        if self.data.capacity() < get_data_cap {
            self.data = SharedBytes::with_capacity(get_data_cap);
        } else {
            self.data.reset();
        }
        let bitmap_capacity = (n + 7) >> 3;
        if self.null_bitmap.capacity() < bitmap_capacity {
            self.null_bitmap = ColumnBuffer::with_capacity(bitmap_capacity);
        } else {
            self.null_bitmap.clear();
        }
        let get_offset_cap = n.checked_add(1).expect("offset capacity overflow");
        if self.offsets.capacity() < get_offset_cap {
            self.offsets = ColumnOffsets::with_capacity(get_offset_cap);
        }
        if self.offsets.is_empty() {
            self.offsets.go_push(0);
        } else {
            // Go uses `offsets[:1]`, preserving the first header word rather
            // than manufacturing a new zero when the backing is reusable.
            self.offsets.truncate(1);
        }
        self.elem_buf = None;
        self.length = 0;
    }

    /// Go `ResizeInt64`.
    pub fn resize_int64(&mut self, n: usize, is_null: bool) {
        self.resize_fixed(n, 8, is_null);
    }

    /// Replaces the column with nullable Int64 results, leaving the packed
    /// bytes of null rows as `ResizeInt64` would.
    pub fn write_int64_rows(&mut self, values: impl ExactSizeIterator<Item = Option<i64>>) {
        let rows = values.len();
        self.resize_int64(rows, false);
        if rows == 0 {
            return;
        }
        let bitmap = &mut self.null_bitmap;
        self.data.with_write(|bytes| {
            let (cells, _) = bytes.as_chunks_mut::<8>();
            for (row, (cell, value)) in cells.iter_mut().zip(values).enumerate() {
                if let Some(value) = value {
                    *cell = value.to_ne_bytes();
                } else {
                    bitmap[row / 8] &= !(1 << (row % 8));
                }
            }
        });
    }

    /// Go `ResizeUint64`.
    pub fn resize_uint64(&mut self, n: usize, is_null: bool) {
        self.resize_fixed(n, 8, is_null);
    }

    /// Go `ResizeFloat32`.
    pub fn resize_float32(&mut self, n: usize, is_null: bool) {
        self.resize_fixed(n, 4, is_null);
    }

    /// Go `ResizeFloat64`.
    pub fn resize_float64(&mut self, n: usize, is_null: bool) {
        self.resize_fixed(n, 8, is_null);
    }

    /// Go `ResizeDecimal`.
    pub fn resize_decimal(&mut self, n: usize, is_null: bool) {
        self.resize_fixed(n, MYDECIMAL_STRUCT_SIZE, is_null);
    }

    /// Go `ResizeGoDuration`.
    pub fn resize_go_duration(&mut self, n: usize, is_null: bool) {
        self.resize_fixed(n, 8, is_null);
    }

    /// Go `ResizeTime`.
    pub fn resize_time(&mut self, n: usize, is_null: bool) {
        self.resize_fixed(n, SIZE_TIME as usize, is_null);
    }

    /// Go `ReserveString`.
    pub fn reserve_string(&mut self, n: usize) {
        self.reserve_var(n, ESTIMATED_ELEM_LEN);
    }

    /// Go `ReserveStringWithSizeHint`.
    pub fn reserve_string_with_size_hint(&mut self, n: usize, size: usize) {
        self.reserve_var(n, size);
    }

    /// Go `ReserveBytes`.
    pub fn reserve_bytes(&mut self, n: usize) {
        self.reserve_var(n, ESTIMATED_ELEM_LEN);
    }

    /// Go `ReserveJSON`.
    pub fn reserve_json(&mut self, n: usize) {
        self.reserve_var(n, ESTIMATED_ELEM_LEN);
    }

    /// Go `ReserveVectorFloat32`.
    pub fn reserve_vector_float32(&mut self, n: usize) {
        self.reserve_var(n, ESTIMATED_ELEM_LEN);
    }

    /// Go `ReserveSet`.
    pub fn reserve_set(&mut self, n: usize) {
        self.reserve_var(n, ESTIMATED_ELEM_LEN);
    }

    /// Go `ReserveEnum`.
    pub fn reserve_enum(&mut self, n: usize) {
        self.reserve_var(n, ESTIMATED_ELEM_LEN);
    }

    /// Go `SetNull` (`is_null=true` clears the not-null bit).
    pub fn set_null(&mut self, row_id: usize, is_null: bool) {
        let mask = 1u8 << (row_id & 7);
        if is_null {
            self.null_bitmap[row_id >> 3] &= !mask;
        } else {
            self.null_bitmap[row_id >> 3] |= mask;
        }
    }

    /// Go `SetNulls`: set the half-open row range `[begin, end)`.
    pub fn set_nulls(&mut self, begin: usize, end: usize, is_null: bool) {
        assert!(begin <= end && end <= self.length);
        let aligned_begin = end.min(begin.next_multiple_of(8));
        let aligned_end = end & !7;

        for row in begin..aligned_begin {
            self.set_null(row, is_null);
        }
        if aligned_begin < aligned_end {
            self.null_bitmap[aligned_begin / 8..aligned_end / 8]
                .fill(if is_null { 0 } else { u8::MAX });
        }
        for row in aligned_begin.max(aligned_end)..end {
            self.set_null(row, is_null);
        }
    }

    /// Reads the `N` element bytes of a fixed-length row.
    fn fixed_elem<const N: usize>(&self, row_id: usize) -> [u8; N] {
        let start = row_id * N;
        self.data.read()[start..start + N]
            .try_into()
            .expect("fixed element")
    }

    /// Go `CopyConstruct` (the `dst == nil` branch): a deep copy.
    /// An exact copy whose buffers are as long as their contents: Rust's
    /// `Clone` of a column, which stands in for Go sharing one `*Column` and
    /// is not Go's `CopyConstruct`.
    pub(crate) fn clone_exact(&self) -> Column {
        self.clone_with_data(self.data.deep_copy())
    }

    /// Snapshots the metadata and retains the immutable backing of a wide column.
    pub fn try_read_snapshot(&self) -> Option<Column> {
        if self.data.len() < Self::MIN_RETAINED_CELL_BYTES {
            return None;
        }
        let bytes = self.data.retained_slice(0..self.data.len())?.into_bytes();
        let mut snapshot = self.clone_with_data(SharedBytes::from_bytes(bytes));
        snapshot.avoid_reusing = true;
        Some(snapshot)
    }

    fn clone_with_data(&self, data: SharedBytes) -> Column {
        Column {
            length: self.length,
            null_bitmap: self.null_bitmap.clone(),
            offsets: self.offsets.clone(),
            data,
            elem_buf: self.elem_buf.clone(),
            avoid_reusing: false,
        }
    }

    /// Go `CopyConstruct(nil)`: each buffer appended to a nil slice, so a
    /// copy's capacity is what one append from empty leaves.
    pub fn copy_construct(&self) -> Column {
        Column {
            length: self.length,
            null_bitmap: crate::go_append::go_appended(&self.null_bitmap).into(),
            offsets: {
                let mut offsets = ColumnOffsets::default();
                offsets.append_with_delta(self.offsets.as_slice(), 0);
                offsets
            },
            data: SharedBytes::from_vec(crate::go_append::go_appended(&self.data.read())),
            elem_buf: self.elem_buf.as_deref().map(crate::go_append::go_appended),
            // Go intentionally does not propagate `avoidReusing`: the copy
            // owns all buffers even when the source was a zero-copy codec
            // view, so it is safe to return to the allocator.
            avoid_reusing: false,
        }
    }

    /// Go `CopyConstruct(dst)` with a destination: each buffer is appended
    /// onto `dst`'s emptied one, so `dst` keeps its capacity or grows from it.
    pub fn copy_construct_to(&self, destination: &mut Column) {
        // Go's supplied-destination branch overwrites every data/shape field
        // but deliberately leaves `avoidReusing` untouched.
        destination.length = self.length;
        destination.null_bitmap.clear();
        destination.null_bitmap.go_extend_from_slice(&self.null_bitmap);
        destination.offsets.clear();
        destination.offsets.append_with_delta(self.offsets.as_slice(), 0);
        destination.data.overwrite_from(&self.data);
        if let Some(source) = &self.elem_buf {
            let scratch = destination.elem_buf.get_or_insert_default();
            scratch.clear();
            scratch.go_extend_from_slice(source);
        } else {
            destination.elem_buf = None;
        }
    }

    fn copy_construct_into(&self, destination: Option<Column>) -> Column {
        let Some(mut destination) = destination else {
            return self.copy_construct();
        };
        self.copy_construct_to(&mut destination);
        destination
    }

    /// Go `CopyReconstruct`: deep-copy only the selected rows, reusing `dst`
    /// storage when supplied. `None` selection is the ordinary deep-copy path.
    pub fn copy_reconstruct(&self, sel: Option<&[usize]>, dst: Option<Column>) -> Column {
        let Some(sel) = self.copy_reconstruct_selection(sel) else {
            return self.copy_construct_into(dst);
        };

        let mut destination =
            dst.unwrap_or_else(|| Column::new_column_with_type_size(self.type_size(), sel.len()));
        destination.reset();
        if self.is_fixed() {
            // Go allocates a fresh scratch element in this branch while
            // retaining dst.offsets and dst.avoidReusing.
            destination.elem_buf = Some(vec![0; self.elem_buffer_len()]);
        } else {
            destination.elem_buf = None;
            if destination.offsets.is_empty() {
                destination.offsets.go_push(0);
            }
        }
        destination.copy_rows_from(self, sel);
        destination
    }

    /// Selection used by Go `CopyReconstruct`. A full ascending selection
    /// copies the original column in physical order.
    pub fn copy_reconstruct_selection<'a>(&self, sel: Option<&'a [usize]>) -> Option<&'a [usize]> {
        sel.filter(|sel| sel.len() != self.length || sel.windows(2).any(|pair| pair[1] < pair[0]))
    }

    /// Go `appendCellByCell`: append `src`'s cell at `row_idx` (value and
    /// nullity) as a new row of this column. `self` and `src` must be the same
    /// element kind.
    pub(crate) fn append_cell_by_cell(&mut self, src: &Column, row_idx: usize) {
        self.append_null_bitmap(!src.is_null(row_idx));
        if src.is_fixed() {
            let elem_len = src.elem_buffer_len();
            let offset = row_idx * elem_len;
            let data = src.data.read();
            let cell = &data[offset..offset + elem_len];
            // Go appends the cell's bytes with `append(c.data, cell...)`; the
            // common widths copy as one compile-time-sized store here rather
            // than a runtime-length copy call per cell.
            match elem_len {
                8 => self
                    .data
                    .extend_from_array::<8>(cell.try_into().expect("an eight-byte cell")),
                4 => self
                    .data
                    .extend_from_array::<4>(cell.try_into().expect("a four-byte cell")),
                1 => self
                    .data
                    .extend_from_array::<1>(cell.try_into().expect("a one-byte cell")),
                _ => self.data.go_extend_from_slice(cell),
            }
        } else {
            let start = src.offsets.at(row_idx) as usize;
            let end = src.offsets.at(row_idx + 1) as usize;
            let data = src.data.read();
            self.data.go_extend_from_slice(&data[start..end]);
            self.offsets.go_push(self.data.len() as i64);
        }
        self.length += 1;
    }

    /// Uses the range copy when a row batch can keep its original capacities.
    pub(crate) fn append_range_if_fits(&mut self, src: &Column, begin: usize, end: usize) -> bool {
        let rows = end - begin;
        let bitmap_bytes = self.calculate_len_delta_for_append_cell_n_times_for_null_bit_map(rows);
        if bitmap_bytes > self.null_bitmap.capacity() - self.null_bitmap.len() {
            return false;
        }
        let data_bytes = if src.is_fixed() {
            rows * src.elem_buffer_len()
        } else {
            if rows > self.offsets.capacity() - self.offsets.len() {
                return false;
            }
            (src.offsets.at(end) - src.offsets.at(begin)) as usize
        };
        if data_bytes > self.data.capacity() - self.data.len() {
            return false;
        }
        self.append_range_from(src, begin, end);
        true
    }

    /// Appends a contiguous physical row range without re-entering the cell
    /// path for every value. Fixed-width data and null bits are copied in
    /// their natural column layout; variable-width offsets are rebased once
    /// after the payload copy.
    pub(crate) fn append_range_from(&mut self, src: &Column, begin: usize, end: usize) {
        assert!(begin <= end && end <= src.length);
        let rows = end - begin;
        if rows == 0 {
            return;
        }
        let destination_start_row = self.length;
        let destination_end_row = destination_start_row
            .checked_add(rows)
            .expect("column row count overflow");
        extend_null_bitmap(&mut self.null_bitmap, destination_end_row);
        self.append_null_bitmap_range(src, begin, rows, destination_start_row);
        if src.is_fixed() {
            let elem_len = src.elem_buffer_len();
            let start = begin
                .checked_mul(elem_len)
                .expect("fixed column offset overflow");
            let finish = end
                .checked_mul(elem_len)
                .expect("fixed column offset overflow");
            self.data.go_extend_from_slice(&src.data.read()[start..finish]);
        } else {
            let source_start = src.offsets.at(begin) as usize;
            let source_end = src.offsets.at(end) as usize;
            let destination_start = self.data.len();
            self.data
                .extend_from_slice(&src.data.read()[source_start..source_end]);
            if rows == 1 {
                self.offsets.go_push(self.data.len() as i64);
            } else {
                let delta = destination_start as i64 - source_start as i64;
                self.offsets
                    .append_row_offsets(src.offsets.slice(begin + 1..end + 1), delta);
            }
        }
        self.length = destination_end_row;
    }

    /// Appends physical rows from this column's existing prefix.
    pub(crate) fn append_own_range(&mut self, begin: usize, end: usize) {
        assert!(begin <= end && end <= self.length);
        if begin == end {
            return;
        }
        let rows = end - begin;
        let destination_end = self
            .length
            .checked_add(rows)
            .expect("column row count overflow");
        if self.is_fixed() {
            let width = self.elem_buffer_len();
            self.data.extend_from_within(begin * width..end * width);
        } else {
            let start = self.offsets.at(begin) as usize;
            let finish = self.offsets.at(end) as usize;
            let destination = self.data.len();
            self.data.extend_from_within(start..finish);
            if rows == 1 {
                self.offsets.go_push(self.data.len() as i64);
            } else {
                let delta = destination as i64 - start as i64;
                self.offsets.append_row_offsets_within(begin + 1..end + 1, delta);
            }
        }

        extend_null_bitmap(&mut self.null_bitmap, destination_end);
        if rows < 8 {
            copy_bitmap_bits_within(&mut self.null_bitmap, begin..end, self.length);
            self.length = destination_end;
            return;
        }
        let head = (8 - self.length % 8) % 8;
        copy_bitmap_bits_within(&mut self.null_bitmap, begin..begin + head, self.length);
        let full_bytes = (rows - head) / 8;
        if full_bytes != 0 {
            // Once the destination is byte-aligned, all the source bits
            // come from bytes before this split, even for a shifted copy.
            let (source, destination) = self.null_bitmap.split_at_mut((self.length + head) / 8);
            copy_bitmap_bytes(source, &mut destination[..full_bytes], begin + head);
        }
        let copied = head + full_bytes * 8;
        copy_bitmap_bits_within(
            &mut self.null_bitmap,
            begin + copied..end,
            self.length + copied,
        );
        self.length = destination_end;
    }

    /// Appends `rows` source null bits at `begin` to the destination bitmap.
    ///
    /// Handle the leading and trailing partial bytes individually and copy
    /// complete destination bytes together, shifting source bits if needed.
    fn append_null_bitmap_range(
        &mut self,
        src: &Column,
        begin: usize,
        rows: usize,
        destination_start: usize,
    ) {
        debug_assert!(rows > 0);
        if rows < 8 {
            for index in 0..rows {
                self.copy_null_bit(src, begin + index, destination_start + index);
            }
            return;
        }
        let head = (8 - destination_start % 8) % 8;
        for index in 0..head {
            self.copy_null_bit(src, begin + index, destination_start + index);
        }

        let full_bytes = (rows - head) / 8;
        if full_bytes > 0 {
            let byte_start = (destination_start + head) >> 3;
            copy_bitmap_bytes(
                &src.null_bitmap,
                &mut self.null_bitmap[byte_start..byte_start + full_bytes],
                begin + head,
            );
        }

        for index in head + full_bytes * 8..rows {
            self.copy_null_bit(src, begin + index, destination_start + index);
        }
    }

    fn copy_null_bit(&mut self, src: &Column, source_row: usize, destination_row: usize) {
        let source_mask = 1_u8 << (source_row & 7);
        let destination_mask = 1_u8 << (destination_row & 7);
        let source_not_null = src.null_bitmap[source_row >> 3] & source_mask != 0;
        let destination = &mut self.null_bitmap[destination_row >> 3];
        if source_not_null {
            *destination |= destination_mask;
        } else {
            *destination &= !destination_mask;
        }
    }

    /// Append one cell after its source owner has been unlocked. This is the
    /// same physical operation as [`Column::append_cell_from`], with nullity,
    /// shape, and bytes prepared while the source was borrowed.
    pub(crate) fn append_prepared_cell(
        &mut self,
        not_null: bool,
        source_is_fixed: bool,
        cell: &[u8],
    ) {
        self.append_null_bitmap(not_null);
        self.data.go_extend_from_slice(cell);
        if !source_is_fixed {
            self.offsets.go_push(self.data.len() as i64);
        }
        self.length += 1;
    }

    /// Go `diskFormatRow.toRow`'s not-null branch: append `cell` as one row's
    /// raw bytes, whichever kind of column this is.
    ///
    /// Go writes a fixed-length cell by pointing `elemBuf` at it and calling
    /// `finishAppendFixed`; the cell is the column's element length, so the
    /// result is the same as appending the bytes directly.
    pub(crate) fn append_raw_cell(&mut self, cell: &[u8]) {
        if self.is_fixed() {
            self.append_null_bitmap(true);
            self.data.go_extend_from_slice(cell);
            self.length += 1;
        } else {
            self.append_bytes(cell);
        }
    }

    /// Go `nullCount`: the number of null rows currently stored.
    #[must_use]
    pub fn null_count(&self) -> usize {
        let complete = self.length / 8;
        let remainder = self.length % 8;
        let mut not_null = self.null_bitmap[..complete]
            .iter()
            .map(|byte| byte.count_ones() as usize)
            .sum::<usize>();
        if remainder != 0 {
            let mask = (1 << remainder) - 1;
            not_null += (self.null_bitmap[complete] & mask).count_ones() as usize;
        }
        self.length - not_null
    }

    /// Go `MergeNulls`: the result row is not-null only when every input row
    /// is not-null.
    pub fn merge_nulls(&mut self, columns: &[&Column]) {
        assert!(self.is_fixed(), "result column should be fixed-length type");
        for column in columns {
            assert_eq!(
                self.length, column.length,
                "all merged columns must have the same length"
            );
        }
        for column in columns {
            for (left, right) in self.null_bitmap.iter_mut().zip(column.null_bitmap.iter()) {
                *left &= *right;
            }
        }
    }

    /// Go `DestroyDataForTest`: overwrite every occupied byte so tests can
    /// prove a supposed copy does not retain the source backing.
    pub fn destroy_data_for_test(&mut self) {
        for index in 0..self.data.len() {
            self.data
                .set(index, (index as u8).wrapping_mul(31).wrapping_add(0xa5));
        }
    }

    /// Go `ContainsVeryLargeElement`.
    pub fn contains_very_large_element(&self) -> bool {
        if self.length == 0 || self.is_fixed() {
            return false;
        }
        if self.offsets.at(self.length) <= i64::from(u32::MAX) {
            return false;
        }
        let offsets = self.offsets.slice(0..self.length + 1);
        (0..self.length).any(|row| offsets.at(row + 1) - offsets.at(row) > i64::from(u32::MAX))
    }

    /// Go `reconstruct`: compact this column in place so that row `n` becomes
    /// what row `sel[n]` used to be. `sel` must be ascending, which is what
    /// every caller (`Chunk.sel` filtering) produces; the compaction copies
    /// backwards over itself and relies on `dst <= src`.
    pub fn reconstruct(&mut self, sel: &[usize]) {
        self.reconstruct_selection(sel, selection_order_for_bitmap(sel));
    }

    /// Uses the ordering already checked by the chunk for its shared selection.
    pub(crate) fn reconstruct_selection(&mut self, sel: &[usize], increasing: Option<bool>) {
        if let [row] = sel {
            self.reconstruct_one(*row);
            return;
        }
        let wire = self.data.can_gather_wire_bytes();
        let increasing = increasing.unwrap_or_else(|| wire && selection_is_strictly_increasing(sel));
        if increasing && !sel.is_empty() {
            let prefix = sel.last() == Some(&(sel.len() - 1));
            if !prefix || !self.reconstruct_prefix(sel.len(), wire) {
                if wire {
                    self.reconstruct_frozen(sel);
                } else {
                    self.reconstruct_in_place::<true>(sel);
                }
            }
        } else {
            self.reconstruct_in_place::<false>(sel);
        }
        self.length = sel.len();

        // clean nullBitmap
        self.null_bitmap.truncate((sel.len() + 7) >> 3);
        let idx = sel.len() >> 3;
        if idx < self.null_bitmap.len() {
            let pos = sel.len() & 7;
            self.null_bitmap[idx] &= ((1u16 << pos) - 1) as u8;
        }
    }

    pub(crate) fn reconstruct_one(&mut self, row: usize) {
        let present = self.null_bitmap.bit_is_set(row);
        let range = if self.is_fixed() {
            let width = self.elem_buffer_len();
            // Go leaves the old destination bytes in a fixed-width NULL.
            let source = if present { row * width } else { 0 };
            source..source + width
        } else {
            let range = if present { self.var_byte_range(row) } else { 0..0 };
            self.offsets.reconstruct_one(range.len() as i64);
            range
        };
        self.data.reconstruct_one(range);
        self.length = 1;
        self.null_bitmap.set_prefix_end(1, u8::from(present));
    }

    fn reconstruct_in_place<const SORTED: bool>(&mut self, sel: &[usize]) {
        let fixed = self.is_fixed();
        let width = self.elem_buffer_len();
        let has_values = sel.iter().any(|&row| !self.is_null(row));
        let bitmap = &mut self.null_bitmap;
        if fixed {
            if has_values {
                self.data.with_write(|data| {
                    if width == 8 {
                        let cells = data.as_chunks_mut::<8>().0;
                        reconstruct_bitmap::<SORTED>(bitmap, sel, |dst, src, present| {
                            if present {
                                cells[dst] = cells[src];
                            }
                        });
                        return;
                    }
                    reconstruct_bitmap::<SORTED>(bitmap, sel, |dst, src, present| {
                        if present {
                            data.copy_within(src * width..(src + 1) * width, dst * width);
                        }
                    });
                });
            }
            self.data.truncate(sel.len() * width);
        } else {
            let mut tail = 0;
            if has_values {
                let offsets = self.offsets.make_owned();
                self.data.with_write(|data| {
                    reconstruct_bitmap::<SORTED>(bitmap, sel, |dst, src, present| {
                        if present {
                            let start = offsets[src] as usize;
                            let end = offsets[src + 1] as usize;
                            match end - start {
                                8..=15 => copy_cell_ends_within::<8>(data, start..end, tail),
                                16..=31 => copy_cell_ends_within::<16>(data, start..end, tail),
                                _ => data.copy_within(start..end, tail),
                            }
                            tail += end - start;
                        }
                        offsets[dst + 1] = tail as i64;
                    });
                });
            } else if !sel.is_empty() {
                self.offsets.make_owned()[1..=sel.len()].fill(0);
            }
            self.data.truncate(tail);
            self.offsets.truncate(sel.len() + 1);
        }
        if !has_values {
            bitmap[..sel.len().div_ceil(8)].fill(0);
        }
    }

    fn reconstruct_frozen(&mut self, sel: &[usize]) {
        let first = sel[0];
        let last = *sel.last().unwrap();
        if last - first == sel.len() - 1 && self.reconstruct_frozen_variable_range(first, last + 1) {
            return;
        }
        if sel.iter().all(|&row| self.is_null(row)) {
            let data_len = if self.is_fixed() {
                sel.len() * self.elem_buffer_len()
            } else {
                self.offsets.reconstruct_nulls(sel.len());
                0
            };
            self.null_bitmap[..sel.len().div_ceil(8)].fill(0);
            if !self.data.truncate_frozen_prefix(data_len) {
                self.data.truncate(data_len);
            }
            return;
        }
        let capacity = self.data.capacity();
        // Small dense outputs can use one backing allocation and the ordinary
        // compaction loop. A gathered output might need to grow again for the tail.
        if self.length <= 2048
            && capacity <= 32 * 1024
            && sel.len() >= self.length.div_ceil(2)
        {
            self.reconstruct_in_place::<true>(sel);
            return;
        }
        let input = self.data.read();
        let mut output = None;
        let final_len = if self.is_fixed() {
            let width = self.elem_buffer_len();
            let end = sel.len() * width;
            if width == 8 {
                let mut bytes = input[..end].to_vec();
                let cells = input.as_chunks::<8>().0;
                let destinations = bytes.as_chunks_mut::<8>().0;
                reconstruct_bitmap::<true>(&mut self.null_bitmap, sel, |dst, src, present| {
                    if present {
                        destinations[dst] = cells[src];
                    }
                });
                output = Some(bytes);
            } else {
                reconstruct_bitmap::<true>(
                    &mut self.null_bitmap,
                    sel,
                    |destination, source, present| {
                        if present {
                            // A fixed-width NULL in Go leaves its destination bytes intact.
                            let output = output.get_or_insert_with(|| input[..end].to_vec());
                            let start = source * width;
                            output[destination * width..(destination + 1) * width]
                                .copy_from_slice(&input[start..start + width]);
                        }
                    },
                );
            }
            end
        } else {
            let mut offsets = Vec::with_capacity(self.offsets.capacity());
            let source_offsets = self.offsets.as_slice();
            offsets.push(source_offsets.at(0));
            let mut tail = 0;
            let estimated_bytes = input.len() / self.length * sel.len();
            reconstruct_bitmap::<true>(
                &mut self.null_bitmap,
                sel,
                |destination, source, present| {
                    if present {
                        // Go has already written the start offset at an unchanged row index.
                        let start = if source == destination {
                            offsets[destination]
                        } else {
                            source_offsets.at(source)
                        } as usize;
                        let end = source_offsets.at(source + 1) as usize;
                        let cell = &input[start..end];
                        let output = output.get_or_insert_with(|| {
                            Vec::with_capacity(estimated_bytes.max(cell.len()))
                        });
                        let needed = tail + cell.len();
                        if needed > output.capacity() {
                            let grown = output.capacity().saturating_mul(2).min(capacity);
                            output.reserve_exact(grown.max(needed) - tail);
                        }
                        output.extend_from_slice(cell);
                        tail = output.len();
                    }
                    offsets.push(tail as i64);
                },
            );
            self.offsets = offsets.into();
            tail
        };
        drop(input);
        if let Some(output) = output {
            self.data.replace_with_gathered(output);
        } else if !self.data.truncate_frozen_prefix(final_len) {
            self.data.truncate(final_len);
        }
    }

    fn reconstruct_frozen_variable_range(&mut self, first: usize, end: usize) -> bool {
        if self.is_fixed() || self.offsets.at(0) != 0 {
            return false;
        }
        let offsets = self.offsets.as_slice();
        let start_byte = offsets.at(first);
        let end_byte = offsets.at(end);
        for row in first..end {
            if self.is_null(row) && offsets.at(row) != offsets.at(row + 1) {
                return false;
            }
        }
        let mut output = ColumnOffsets::with_capacity(self.offsets.capacity());
        output.append_with_delta(self.offsets.slice(first..end + 1), -start_byte);
        for (dst, src) in (first..end).enumerate() {
            let present = !self.is_null(src);
            set_bitmap_bit(&mut self.null_bitmap, dst, present);
        }
        self.data.select_frozen_range(start_byte as usize..end_byte as usize);
        self.offsets = output;
        true
    }

    fn reconstruct_prefix(&mut self, rows: usize, wire: bool) -> bool {
        if self.is_fixed() {
            let data_len = rows * self.elem_buffer_len();
            if wire {
                return self.data.truncate_frozen_prefix(data_len);
            }
            self.data.truncate(data_len);
            return true;
        }
        if self.offsets.at(0) != 0 {
            return false;
        }
        let mut contains_value = false;
        let offsets = self.offsets.as_slice();
        for (group, &byte) in self.null_bitmap[..rows.div_ceil(8)].iter().enumerate() {
            let first = group * 8;
            let mask = u8::MAX >> (8 - (rows - first).min(8));
            contains_value |= byte & mask != 0;
            let mut nulls = !byte & mask;
            while nulls != 0 {
                let row = first + nulls.trailing_zeros() as usize;
                // The compaction loop removes payload left behind by a NULL.
                if offsets.at(row) != offsets.at(row + 1) {
                    return false;
                }
                nulls &= nulls - 1;
            }
        }
        let data_len = offsets.at(rows) as usize;
        if !wire || !self.data.truncate_frozen_prefix(data_len) {
            if wire && contains_value {
                return false;
            }
            self.data.truncate(data_len);
        }
        self.offsets.truncate(rows + 1);
        true
    }

    /// Go `appendMultiSameNullBitmap`: extend the bitmap by `num` rows that all
    /// share the same nullity.
    pub(crate) fn append_multi_same_null_bitmap(&mut self, not_null: bool, num: usize) {
        append_null_run(&mut self.null_bitmap, self.length, not_null, num);
    }

    /// Go `CopyExpectedRowsWithRowIDFunc`: append to this column the rows of
    /// `src` in `start..end` whose `selected` flag equals `expected_result`,
    /// reading `src` at `row_id_fn(i)`.
    pub(crate) fn copy_expected_rows_with_row_id_func(
        &mut self,
        src: &Column,
        selected: &[bool],
        expected_result: bool,
        start: usize,
        end: usize,
        row_id_fn: impl Fn(usize) -> usize,
    ) {
        let mut row_ids = Vec::new();
        for (i, sel) in selected.iter().enumerate().take(end).skip(start) {
            if *sel == expected_result {
                row_ids.push(row_id_fn(i));
            }
        }
        self.copy_row_ids_from(src, row_ids.iter().copied());
    }

    /// Append arbitrary source rows in one column-wide pass.
    ///
    /// Go's `CopyRows` and `CopyExpectedRowsWithRowIDFunc` append one row at a
    /// time, and so does this, growing as Go's appends do; it borrows the
    /// source byte buffer once for the whole batch, keeping the copy-on-write
    /// fallback for shallow columns.
    pub(crate) fn copy_row_ids_from(
        &mut self,
        src: &Column,
        row_ids: impl ExactSizeIterator<Item = usize> + Clone,
    ) {
        if row_ids.len() == 0 {
            return;
        }
        if std::ptr::eq(self, src) {
            for row in row_ids {
                self.append_cell_by_cell(src, row);
            }
            return;
        }

        let fixed = src.is_fixed();
        debug_assert_eq!(self.is_fixed(), fixed);
        let width = src.elem_buffer_len();
        let source_data = src.data.read();
        let Self {
            data,
            null_bitmap,
            offsets,
            length,
            ..
        } = self;
        let appended = data.append_owned(|data| {
            for row in row_ids.clone() {
                append_null_bit(null_bitmap, *length, !src.is_null(row));
                let (start, end) = if fixed {
                    (row * width, (row + 1) * width)
                } else {
                    (src.offsets.at(row) as usize, src.offsets.at(row + 1) as usize)
                };
                data.go_extend_from_slice(&source_data[start..end]);
                if !fixed {
                    offsets.go_push(data.len() as i64);
                }
                *length += 1;
            }
        });
        if appended {
            return;
        }

        drop(source_data);
        for row in row_ids {
            self.append_cell_by_cell(src, row);
        }
    }

    /// Go `CopyRows`: append to this column the `src` rows named by `selected`.
    pub(crate) fn copy_selected_rows(&mut self, src: &Column, selected: &[bool]) {
        if std::ptr::eq(self, src) {
            for (row, &is_selected) in selected.iter().enumerate() {
                if is_selected {
                    self.append_cell_by_cell(src, row);
                }
            }
            return;
        }

        let fixed = src.is_fixed();
        debug_assert_eq!(self.is_fixed(), fixed);
        let width = src.elem_buffer_len();
        if !selected.contains(&true) {
            return;
        }

        let source_data = src.data.read();
        let Self {
            data,
            null_bitmap,
            offsets,
            length,
            ..
        } = self;
        let appended = data.append_owned(|data| {
            for (row, &is_selected) in selected.iter().enumerate() {
                if !is_selected {
                    continue;
                }
                append_null_bit(null_bitmap, *length, !src.is_null(row));
                let (start, end) = if fixed {
                    (row * width, (row + 1) * width)
                } else {
                    (src.offsets.at(row) as usize, src.offsets.at(row + 1) as usize)
                };
                data.go_extend_from_slice(&source_data[start..end]);
                if !fixed {
                    offsets.go_push(data.len() as i64);
                }
                *length += 1;
            }
        });
        if appended {
            return;
        }

        drop(source_data);
        for (row, &is_selected) in selected.iter().enumerate() {
            if is_selected {
                self.append_cell_by_cell(src, row);
            }
        }
    }

    pub(crate) fn copy_rows_from(&mut self, src: &Column, selected: &[usize]) {
        self.copy_row_ids_from(src, selected.iter().copied());
    }

    pub(crate) fn copy_selected_rows_within(&mut self, selected: &[bool]) {
        let original_length = self.length;
        let mut begin = 0;
        for run in selected.chunk_by(|left, right| left == right) {
            let end = begin + run.len();
            if run[0] {
                assert!(end <= original_length);
                self.append_own_range(begin, end);
            }
            begin = end;
        }
    }

    /// Go `copySameOuterRows`' per-column body: append `num_rows` copies of the
    /// `src` block that starts at `row_idx`. For a fixed-length column this is
    /// the contiguous run `row_idx..row_idx+num_rows`; Go relies on all outer
    /// rows in the source being identical, so the run reads as `num_rows`
    /// repeats of the same value.
    pub(crate) fn copy_same_rows_from(&mut self, src: &Column, row_idx: usize, num_rows: usize) {
        let (range, width) = src.same_rows_copy_span(row_idx, num_rows);
        self.data.extend_from_range(&src.data, range);
        self.finish_copy_same_rows(!src.is_null(row_idx), num_rows, width);
    }

    pub(crate) fn copy_same_rows_within(&mut self, row_idx: usize, num_rows: usize) {
        let (range, width) = self.same_rows_copy_span(row_idx, num_rows);
        self.data.extend_from_within(range);
        self.finish_copy_same_rows(!self.is_null(row_idx), num_rows, width);
    }

    fn same_rows_copy_span(
        &self,
        row_idx: usize,
        num_rows: usize,
    ) -> (std::ops::Range<usize>, Option<i64>) {
        if self.is_fixed() {
            let width = self.elem_buffer_len();
            (row_idx * width..(row_idx + num_rows) * width, None)
        } else {
            let start = self.offsets.at(row_idx);
            let end = self.offsets.at(row_idx + num_rows);
            let width = self.offsets.at(row_idx + 1) - start;
            (start as usize..end as usize, Some(width))
        }
    }

    fn finish_copy_same_rows(&mut self, not_null: bool, num_rows: usize, width: Option<i64>) {
        self.append_multi_same_null_bitmap(not_null, num_rows);
        self.length += num_rows;
        if let Some(width) = width {
            for _ in 0..num_rows {
                let last = self.offsets.at(self.offsets.len() - 1);
                self.offsets.go_push(last + width);
            }
        }
    }

    /// The row count as the crate's chunk-level copies track it.
    pub(crate) fn length(&self) -> usize {
        self.length
    }
}

fn append_fixed_copies<const N: usize>(data: &mut Vec<u8>, cell: &[u8], times: usize) {
    if times == 0 {
        return;
    }
    let cell: &[u8; N] = cell.try_into().expect("fixed cell width");
    // Go appends each copy (`AppendCellNTimes`).
    for _ in 0..times {
        data.go_extend_from_slice(cell);
    }
}

/// Repeats one variable-width cell, as Go's `AppendCellNTimes` appends the
/// cell and then its end offset for each copy.
fn append_variable_copies(data: &mut Vec<u8>, offsets: &mut ColumnOffsets, cell: &[u8], times: usize) {
    for _ in 0..times {
        data.go_extend_from_slice(cell);
        offsets.go_push(i64::try_from(data.len()).expect("column offset overflow"));
    }
}

fn append_null_bit(bitmap: &mut ColumnBuffer<u8>, length: usize, not_null: bool) {
    let index = length >> 3;
    if index >= bitmap.len() {
        bitmap.go_push(0);
    }
    if not_null {
        bitmap[index] |= 1 << (length & 7);
    }
}

fn copy_bitmap_bits_within(bitmap: &mut [u8], source: std::ops::Range<usize>, destination: usize) {
    for (source, destination) in source.zip(destination..) {
        let bit = (bitmap[source >> 3] >> (source & 7)) & 1;
        let byte = &mut bitmap[destination >> 3];
        let shift = destination & 7;
        *byte = (*byte & !(1 << shift)) | (bit << shift);
    }
}

fn copy_cell_ends_within<const N: usize>(
    bytes: &mut [u8],
    source: std::ops::Range<usize>,
    destination: usize,
) {
    // Read both ends before writing. A selected cell can overlap itself.
    let first: [u8; N] = bytes[source.start..source.start + N].try_into().unwrap();
    let last: [u8; N] = bytes[source.end - N..source.end].try_into().unwrap();
    let end = destination + source.len();
    bytes[destination..destination + N].copy_from_slice(&first);
    bytes[end - N..end].copy_from_slice(&last);
}

fn extend_null_bitmap(bitmap: &mut ColumnBuffer<u8>, rows: usize) {
    let needed = rows.div_ceil(8);
    let additional = needed.saturating_sub(bitmap.len());
    if additional > 1 && needed <= bitmap.capacity() {
        bitmap.resize(needed, 0);
    } else {
        // Keep Go's one-byte-at-a-time allocation sizes on growth.
        for _ in 0..additional {
            bitmap.go_push(0);
        }
    }
}

fn copy_bitmap_bytes(source: &[u8], destination: &mut [u8], start_bit: usize) {
    let byte = start_bit / 8;
    let shift = start_bit % 8;
    if shift == 0 {
        destination.copy_from_slice(&source[byte..byte + destination.len()]);
    } else {
        let source = &source[byte..byte + destination.len() + 1];
        for (out, pair) in destination.iter_mut().zip(source.windows(2)) {
            *out = (pair[0] >> shift) | (pair[1] << (8 - shift));
        }
    }
}

fn selection_is_strictly_increasing(selection: &[usize]) -> bool {
    selection.windows(2).all(|pair| pair[0] < pair[1])
}

pub(crate) fn selection_order_for_bitmap(selection: &[usize]) -> Option<bool> {
    (selection.len() >= 8).then(|| selection_is_strictly_increasing(selection))
}

fn set_bitmap_bit(bitmap: &mut [u8], row: usize, not_null: bool) {
    let byte = &mut bitmap[row >> 3];
    let shift = row & 7;
    *byte = (*byte & !(1 << shift)) | (u8::from(not_null) << shift);
}

fn reconstruct_bitmap<const SORTED: bool>(
    bitmap: &mut [u8],
    selection: &[usize],
    mut copy: impl FnMut(usize, usize, bool),
) {
    if SORTED {
        // An earlier destination cannot be a later source in a strictly
        // increasing selection. Accumulate one destination bitmap byte.
        for (group, rows) in selection.chunks(8).enumerate() {
            let mut bits = 0;
            for (index, &source) in rows.iter().enumerate() {
                let present = (bitmap[source >> 3] >> (source & 7)) & 1;
                copy(group * 8 + index, source, present != 0);
                bits |= present << index;
            }
            bitmap[group] = bits;
        }
    } else {
        for (destination, &source) in selection.iter().enumerate() {
            let present = bitmap[source >> 3] & (1 << (source & 7)) != 0;
            copy(destination, source, present);
            set_bitmap_bit(bitmap, destination, present);
        }
    }
}

fn append_null_run(bitmap: &mut ColumnBuffer<u8>, length: usize, not_null: bool, num: usize) {
    let num_new_bytes = ((length + num + 7) >> 3) - bitmap.len();
    let b = if not_null { 0xffu8 } else { 0u8 };
    for _ in 0..num_new_bytes {
        bitmap.go_push(b);
    }
    if !not_null {
        return;
    }
    let num_remaining_bits = length % 8;
    let bit_mask = !(((1u16 << num_remaining_bits) - 1) as u8);
    bitmap[length / 8] |= bit_mask;
    let num_redundant_bits = bitmap.len() * 8 - length - num;
    let bit_mask = ((1u16 << (8 - num_redundant_bits)) as u8).wrapping_sub(1);
    let last = bitmap.len() - 1;
    bitmap[last] &= bit_mask;
}

pub(crate) fn name_value_parts(cell: &[u8]) -> (&[u8], u64) {
    if cell.is_empty() {
        return (&[], 0);
    }
    let (value, name) = cell
        .split_first_chunk::<8>()
        .expect("a name/value cell carries its 8-byte value prefix");
    (name, u64::from_ne_bytes(*value))
}

/// Go `AppendCellFromRawData`: append one cell from a join row's packed raw
/// stream and return the offset immediately after it.
///
/// Fixed-width cells occupy exactly the destination column's element width.
/// Variable-width cells carry a native-endian uint32 length prefix followed by
/// that many payload bytes. Nullity is intentionally not changed; the join
/// probe appends its null bitmap bit separately before calling this function.
pub fn append_cell_from_raw_data(
    destination: &mut Column,
    row_data: &[u8],
    current_offset: usize,
) -> usize {
    if destination.is_fixed() {
        let width = destination.elem_buffer_len();
        let end = current_offset
            .checked_add(width)
            .expect("fixed raw-cell offset overflow");
        let cell = &row_data[current_offset..end];
        match width {
            4 => destination
                .data
                .extend_from_array::<4>(cell.try_into().expect("four-byte cell")),
            8 => destination
                .data
                .extend_from_array::<8>(cell.try_into().expect("eight-byte cell")),
            40 => destination
                .data
                .extend_from_array::<40>(cell.try_into().expect("decimal cell")),
            _ => destination.data.go_extend_from_slice(cell),
        }
        destination.length += 1;
        return end;
    }

    let length_end = current_offset
        .checked_add(4)
        .expect("variable raw-cell length offset overflow");
    let length = u32::from_ne_bytes(
        row_data[current_offset..length_end]
            .try_into()
            .expect("four-byte variable cell length"),
    ) as usize;
    let end = length_end
        .checked_add(length)
        .expect("variable raw-cell offset overflow");
    destination
        .data
        .extend_from_slice(&row_data[length_end..end]);
    destination.offsets.go_push(destination.data.len() as i64);
    destination.length += 1;
    end
}

#[cfg(test)]
#[path = "column_tests.rs"]
mod tests;

/// Append-only access to the byte payload of one variable-length column row.
pub struct ByteRow<'a>(&'a mut Vec<u8>);

impl ByteRow<'_> {
    /// Appends a zero-initialized region and lets the caller fill it in place.
    #[inline]
    pub fn append_sized(&mut self, size: usize, write: impl FnOnce(&mut [u8])) {
        let start = self.0.len();
        self.reserve(size);
        self.0.resize(start + size, 0);
        write(&mut self.0[start..]);
    }

    /// Grows the row for `additional` more bytes, as Go's `append` grows.
    #[inline]
    pub fn reserve(&mut self, additional: usize) {
        crate::go_append::go_grow(self.0, additional);
    }

    /// Appends `bytes` to the row.
    #[inline]
    pub fn append(&mut self, bytes: &[u8]) {
        self.reserve(bytes.len());
        match bytes {
            [byte] => self.0.push(*byte),
            [_, _] => self.0.extend_from_slice(bytes.first_chunk::<2>().unwrap()),
            [_, _, _, _] => self.0.extend_from_slice(bytes.first_chunk::<4>().unwrap()),
            [_, _, _, _, _, _, _, _] => self.0.extend_from_slice(bytes.first_chunk::<8>().unwrap()),
            _ => self.0.extend_from_slice(bytes),
        }
    }

    /// Appends exactly `width` bytes of the repeated nonempty pattern.
    #[inline]
    pub fn append_pattern(&mut self, pattern: &[u8], width: usize) {
        assert!(!pattern.is_empty());
        let start = self.0.len();
        if let [byte] = pattern {
            self.0.resize(start + width, *byte);
            return;
        }
        self.0
            .extend_from_slice(&pattern[..width.min(pattern.len())]);
        while self.0.len() - start < width {
            let written = self.0.len() - start;
            let copy = written.min(width - written);
            self.0.extend_from_within(start..start + copy);
        }
    }
}

/// See [`Column::raw_cells`].
pub struct RawCells<'a> {
    column: &'a Column,
    data: SharedBytesRead<'a>,
    fixed_len: Option<usize>,
}

/// The physical payloads of a variable-width column.
pub struct VariableCells<'a> {
    data: &'a [u8],
    offsets: OffsetSlice<'a>,
}

impl<'a> VariableCells<'a> {
    /// Borrows the payload of one physical row, including any NULL payload.
    #[inline]
    pub fn get(&self, row: usize) -> &'a [u8] {
        &self.data[self.offsets.cell_range(row)]
    }
}

impl RawCells<'_> {
    /// Packed row presence bits, with the first row in the low bit.
    #[inline]
    pub fn not_null_bitmap(&self) -> &[u8] {
        &self.column.null_bitmap
    }

    /// Returns the total byte length of the packed cell payload.
    #[inline]
    pub fn data_len(&self) -> usize {
        self.data.len()
    }

    /// Whether the packed payload contains only ASCII bytes.
    #[inline]
    pub fn is_ascii(&self) -> bool {
        self.data.is_ascii()
    }

    /// Views all packed cells of a fixed-width column.
    pub fn fixed_cells<const N: usize>(&self) -> &[[u8; N]] {
        assert_eq!(self.fixed_len, Some(N));
        self.data.as_chunks::<N>().0
    }

    /// Borrows the packed payload once for a loop over variable-width cells.
    pub fn variable_cells<'a>(&'a self) -> impl Fn(usize) -> &'a [u8] + 'a {
        assert!(self.fixed_len.is_none());
        let cells = VariableCells {
            data: &self.data,
            offsets: self.column.offsets.as_slice(),
        };
        move |row| cells.get(row)
    }

    /// Writes storage sizes for an unfiltered variable-width column.
    /// Null rows may still have bytes in the packed payload.
    pub fn write_variable_lengths<const SCALE: i64>(&self, values: &mut [[u8; 8]], bitmap: &[u8]) {
        assert!(self.fixed_len.is_none());
        match self.column.offsets.as_slice() {
            OffsetSlice::Words(offsets) => {
                for (out, [start, end]) in values.iter_mut().zip(offsets.array_windows()) {
                    *out = (end - start).wrapping_mul(SCALE).to_ne_bytes();
                }
            }
            OffsetSlice::Wire(offsets) => {
                for (out, [start, end]) in values.iter_mut().zip(offsets.array_windows()) {
                    let len = i64::from_ne_bytes(*end) - i64::from_ne_bytes(*start);
                    *out = len.wrapping_mul(SCALE).to_ne_bytes();
                }
            }
        }
        for (block, &present) in values.chunks_mut(8).zip(bitmap) {
            if present != u8::MAX {
                for (i, out) in block.iter_mut().enumerate() {
                    if present & (1 << i) == 0 {
                        *out = [0; 8];
                    }
                }
            }
        }
    }

    /// Borrows the payload when all variable-length rows have the given width.
    pub fn packed_byte_rows(&self, width: usize) -> Option<&[u8]> {
        if self.fixed_len.is_some() {
            return None;
        }
        let mut offsets = self.column.offsets.iter();
        let start = usize::try_from(offsets.next()?).ok()?;
        let end = start.checked_add(width.checked_mul(self.column.rows())?)?;
        let mut expected = start;
        if offsets.len() != self.column.rows()
            || !offsets.all(|offset| {
                expected += width;
                offset as usize == expected
            })
        {
            return None;
        }
        self.data.get(start..end)
    }

    /// Go `GetRaw` for one cell.
    #[inline]
    pub fn get(&self, row: usize) -> &[u8] {
        let range = match self.fixed_len {
            Some(len) => row * len..row * len + len,
            None => self.column.var_byte_range(row),
        };
        &self.data[range]
    }

    /// Go `IsNull` for one cell.
    #[inline]
    pub fn is_null(&self, row: usize) -> bool {
        self.column.is_null(row)
    }

    /// Go `GetJSON().GetElemDepth()` on a present JSON cell.
    #[inline]
    pub fn json_depth(&self, row: usize) -> Result<usize, tidb_datatype::BinaryJSONError> {
        let range = self.column.var_byte_range(row);
        let cell = &self.data[range.clone()];
        assert!(!cell.is_empty(), "a JSON cell always carries its type code");
        BinaryJSON::encoded_element_depth(cell, || self.json_layout(range))
    }

    /// Go `GetJSON().GetElemDepth()` for the SQL `JSON_DEPTH` expression.
    #[doc(hidden)]
    #[inline]
    pub fn json_depth_for_sql(&self, row: usize) -> Result<usize, tidb_datatype::BinaryJSONError> {
        let range = self.column.var_byte_range(row);
        let cell = &self.data[range.clone()];
        match cell.first() {
            Some(&tidb_datatype::JSON_TYPE_CODE_ARRAY | &tidb_datatype::JSON_TYPE_CODE_OBJECT) => {
                if cell.len() >= Column::MIN_RETAINED_CELL_BYTES {
                    self.column.data.cached_json_depth(&self.data, range)
                } else {
                    BinaryJSON::get_encoded_elem_depth(cell, || None)
                }
            }
            Some(_) => Ok(1),
            None => Err(tidb_datatype::BinaryJSONError::InvalidBinary),
        }
    }

    /// Go `GetJSON().GetKeys()` on a present JSON object. Other types
    /// produce the SQL NULL result without reading their payload.
    #[inline]
    pub fn json_object_keys(
        &self,
        row: usize,
    ) -> Result<Option<BinaryJSON>, tidb_datatype::BinaryJSONError> {
        let range = self.column.var_byte_range(row);
        let cell = &self.data[range.clone()];
        let code = *cell
            .first()
            .expect("a JSON cell always carries its type code");
        if code != tidb_datatype::JSON_TYPE_CODE_OBJECT {
            return Ok(None);
        }
        BinaryJSON::encoded_keys(cell, self.json_layout(range)).map(Some)
    }

    /// Gets layout metadata recorded for the cell, without validating its payload.
    #[inline]
    pub fn known_json_cell_layout(&self, row: usize) -> Option<tidb_datatype::EncodedJSONLayout> {
        self.column.known_json_layout(row)
    }

    /// Gets the checked layout of a present JSON cell, reusing a layout already
    /// recorded for the same range in the column when available.
    #[inline]
    pub fn checked_json_cell_layout(
        &self,
        row: usize,
    ) -> tidb_datatype::EncodedJSONLayout {
        let range = self.column.var_byte_range(row);
        self.json_layout(range.clone())
            .unwrap_or_else(|| BinaryJSON::check_encoded_layout(&self.data[range]))
    }

    fn json_layout(&self, range: std::ops::Range<usize>) -> Option<tidb_datatype::EncodedJSONLayout> {
        if range.len() < Column::MIN_RETAINED_CELL_BYTES {
            self.column.data.known_json_layout(&range)
        } else {
            self.column.data.cached_json_layout(range)
        }
    }
}


/// A variable-width column's cells borrowed once ([`Column::var_cells_view`]).
#[derive(Clone, Copy)]
pub struct VarCellsView<'a> {
    data: &'a [u8],
    offsets: crate::column_buffer::OffsetSlice<'a>,
    nulls: &'a [u8],
}

impl<'a> VarCellsView<'a> {
    /// Go `IsNull`.
    #[inline]
    #[must_use]
    pub fn is_null(&self, row: usize) -> bool {
        self.nulls[row / 8] & (1 << (row & 7)) == 0
    }

    /// The bytes of row `row`'s cell.
    #[inline]
    #[must_use]
    pub fn cell(&self, row: usize) -> &'a [u8] {
        &self.data[self.offsets.cell_range(row)]
    }
}

#[cfg(test)]
mod borrow_var_data_tests {
    use super::*;

    #[test]
    fn borrow_var_data_returns_none_for_fixed_column_and_slices_var_column() {
        let mut fixed = Column::new_fixed_len_column(8, 2);
        fixed.append_int64(42);
        assert!(fixed.borrow_var_data().is_none());

        let mut var = Column::new_var_len_column(2);
        var.append_string("alpha");
        var.append_string("beta");
        let data = var.borrow_var_data().expect("var column must borrow data");
        assert_eq!(var.slice_var_cell(data, 0), b"alpha");
        assert_eq!(var.slice_var_cell(data, 1), b"beta");
    }
}
