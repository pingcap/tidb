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

//! `pkg/util/chunk/codec.go`: the chunk<->bytes exchange format.
//!
//! This is NOT the row codec (`pkg/util/rowcodec`) that a KV value carries. It
//! is the columnar wire image a coprocessor or MPP response carries when the
//! DAG request asks for `EncodeType_TypeChunk`: per column, a little-endian
//! `uint32` row count, a little-endian `uint32` null count, the null bitmap
//! (only when something is null), the `length+1` native-endian `int64` offsets
//! (only for a variable-length column), and then the raw data bytes.
//!
//! Ported: `Codec` -- `Encode`, `Decode` and `DecodeToChunk` -- and the
//! incremental `Decoder` that drains an intermediate decoded chunk in
//! `RequiredRows` batches rounded to bitmap-byte boundaries.
//!
//! The accepted type-width helpers remain owned here as well. Column storage
//! shares [`get_fixed_len`] with the codec, while [`estimate_type_width`]
//! supplies the planner's type-only fallback without losing exact field-type
//! distinctions such as `NewDate` versus `Date`.

use crate::chunk::Chunk;
use crate::column::Column;
use crate::column_buffer::OffsetSlice;
use crate::go_append::GoAppend;
use crate::shared_bytes::SharedBytes;
use std::cell::OnceCell;
use std::error::Error;
use std::fmt;
use std::sync::Arc;
use tidb_datatype::{EvalType, FieldType, FieldTypeCode};

pub use crate::column::{get_fixed_len, VAR_ELEM_LEN};

struct SharedDecode<'a> {
    input: &'a bytes::Bytes,
    // String columns share one owner for the frame. Reading a string can
    // retain its byte range without allocating another owner.
    strings: OnceCell<Arc<bytes::Bytes>>,
}

/// Go `EstimateTypeWidth`: estimate one field's average value width from its
/// exact chunk representation and declared length.
#[must_use]
pub fn estimate_type_width(field_type: &FieldType) -> i64 {
    let fixed = get_fixed_len(field_type);
    if fixed != VAR_ELEM_LEN {
        return fixed;
    }

    let declared = field_type.flen();
    if declared <= 0 {
        return 32;
    }
    if declared <= 32 {
        return declared;
    }
    if declared < 1_000 {
        return 32 + (declared - 32) / 2;
    }
    32 + (1_000 - 32) / 2
}

/// A malformed TypeChunk wire image rejected by the checked codec boundary.
///
/// Source-shaped [`Codec::decode`] and [`Codec::decode_to_chunk`] still panic
/// for malformed trusted input. Network consumers use the checked method so a
/// bad response becomes a normal query error instead of unwinding the server.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CodecDecodeError {
    /// The image ended before one encoded section was complete.
    Truncated {
        /// Zero-based encoded column ordinal.
        ordinal: usize,
        /// Column section being decoded.
        section: &'static str,
        /// Bytes required for that section.
        needed: usize,
        /// Bytes still present in the image.
        remaining: usize,
    },
    /// The image contains more encoded columns than declared field types.
    MissingFieldType {
        /// Zero-based encoded column ordinal.
        ordinal: usize,
        /// Number of field types supplied to the codec.
        available: usize,
    },
    /// A declared null count exceeded the number of rows in the column.
    InvalidNullCount {
        /// Zero-based encoded column ordinal.
        ordinal: usize,
        /// Declared null count.
        null_count: usize,
        /// Declared row count.
        rows: usize,
    },
    /// A variable-column offset was negative, did not begin at zero, or moved
    /// backwards.
    InvalidOffset {
        /// Zero-based encoded column ordinal.
        ordinal: usize,
        /// Index within the offset table.
        offset_index: usize,
        /// Invalid signed offset.
        value: i64,
    },
    /// A variable-column final offset could not fit the target address space.
    DataLengthOutOfRange {
        /// Zero-based encoded column ordinal.
        ordinal: usize,
        /// Signed final offset read from the image.
        length: i64,
    },
    /// Fixed-width row count multiplication overflowed `usize`.
    DataLengthOverflow {
        /// Zero-based encoded column ordinal.
        ordinal: usize,
        /// Encoded row count.
        rows: usize,
        /// Fixed bytes per row.
        width: usize,
    },
}

impl fmt::Display for CodecDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated {
                ordinal,
                section,
                needed,
                remaining,
            } => write!(
                f,
                "TypeChunk column {ordinal} {section} needs {needed} bytes, but only {remaining} remain"
            ),
            Self::MissingFieldType { ordinal, available } => write!(
                f,
                "TypeChunk column {ordinal} has no field type; only {available} were supplied"
            ),
            Self::InvalidNullCount {
                ordinal,
                null_count,
                rows,
            } => write!(
                f,
                "TypeChunk column {ordinal} declares {null_count} NULLs for {rows} rows"
            ),
            Self::InvalidOffset {
                ordinal,
                offset_index,
                value,
            } => write!(
                f,
                "TypeChunk column {ordinal} has invalid offset {value} at index {offset_index}"
            ),
            Self::DataLengthOutOfRange { ordinal, length } => write!(
                f,
                "TypeChunk column {ordinal} final offset {length} does not fit this target"
            ),
            Self::DataLengthOverflow {
                ordinal,
                rows,
                width,
            } => write!(
                f,
                "TypeChunk column {ordinal} data length overflows for {rows} rows of width {width}"
            ),
        }
    }
}

impl Error for CodecDecodeError {}

/// Go `chunk.Codec`: encodes and decodes a [`Chunk`] as bytes.
///
/// The field types are consulted only when DECODING -- they say whether a
/// column is fixed-width and how wide, which the image itself does not record.
#[derive(Clone, Debug)]
pub struct Codec {
    col_types: Arc<[FieldType]>,
}

impl Codec {
    /// Go `NewCodec`.
    #[must_use]
    pub fn new(col_types: Vec<FieldType>) -> Codec {
        Codec {
            col_types: Arc::from(col_types),
        }
    }

    /// Creates a codec sharing field metadata with the response iterator.
    /// Go's `selectResult.respChunkDecoder` keeps one decoder per output
    /// channel; sharing this immutable schema avoids cloning every
    /// `FieldType` whenever a paged response is installed.
    #[must_use]
    pub fn new_shared(col_types: Arc<[FieldType]>) -> Codec {
        Codec { col_types }
    }

    /// Go `Encode`: the whole chunk as one byte image, column by column.
    ///
    /// The chunk's PHYSICAL rows are encoded; a selection vector is not part
    /// of the image, exactly as in Go.
    #[must_use]
    pub fn encode(&self, chunk: &Chunk) -> Vec<u8> {
        let mut buffer = Vec::with_capacity(usize::try_from(chunk.memory_usage()).unwrap_or(0));
        for column in chunk.column_slots() {
            let column = column.read();
            encode_column(&mut buffer, &column);
        }
        buffer
    }

    /// Go `Decode`: read a whole chunk out of `buffer`, one column per encoded
    /// block. The source loops until the buffer is exhausted, so the returned
    /// tail is empty for every valid image.
    ///
    /// # Panics
    /// Panics on a truncated image, or on more encoded columns than the codec
    /// has field types -- both are Go panics too (a slice bound and an index).
    #[must_use]
    pub fn decode<'a>(&self, buffer: &'a [u8]) -> (Chunk, &'a [u8]) {
        let mut columns = Vec::new();
        let mut remained = buffer;
        let mut ordinal = 0;
        while !remained.is_empty() {
            let mut column = Column::default();
            remained = self.decode_column(remained, &mut column, ordinal);
            columns.push(column);
            ordinal += 1;
        }
        let chunk = if columns.is_empty() {
            // Go starts with `&Chunk{}` and therefore preserves nil-column
            // zero-value semantics when the input itself is empty.
            Chunk::default()
        } else {
            Chunk::from_reusable_columns(columns, 0, 0)
        };
        (chunk, remained)
    }

    /// Go `DecodeToChunk`: read into `chunk`'s existing columns, returning the
    /// unconsumed tail.
    ///
    /// # Panics
    /// Panics on a truncated image, as Go does.
    pub fn decode_to_chunk<'a>(&self, buffer: &'a [u8], chunk: &mut Chunk) -> &'a [u8] {
        self.try_decode_to_chunk(buffer, chunk)
            .unwrap_or_else(|error| panic!("{error}"))
    }

    /// Checked [`Self::decode_to_chunk`] for untrusted response boundaries.
    ///
    /// Exactly the existing columns are decoded and the unconsumed suffix is
    /// returned. This is the source `DecodeToChunk` contract; callers decide
    /// whether the suffix belongs to a higher-level frame.
    pub fn try_decode_to_chunk<'a>(
        &self,
        buffer: &'a [u8],
        chunk: &mut Chunk,
    ) -> Result<&'a [u8], CodecDecodeError> {
        let mut remained = buffer;
        for ordinal in 0..chunk.columns.len() {
            let mut column = chunk.columns[ordinal].write();
            remained = self.try_decode_column(remained, &mut column, ordinal, None)?;
        }
        Ok(remained)
    }

    /// [`Self::try_decode_to_chunk`] over a shared buffer: each column's
    /// data and large variable offset tables are slices of `buffer`, as in
    /// Go's `decodeColumn`. The offsets are checked before retaining the slice.
    /// Returns the unconsumed suffix.
    pub fn try_decode_bytes_to_chunk(
        &self,
        buffer: &bytes::Bytes,
        chunk: &mut Chunk,
    ) -> Result<bytes::Bytes, CodecDecodeError> {
        let shared = SharedDecode {
            input: buffer,
            strings: OnceCell::new(),
        };
        let mut remained: &[u8] = buffer;
        for ordinal in 0..chunk.columns.len() {
            let mut column = chunk.columns[ordinal].write();
            remained = self.try_decode_column(remained, &mut column, ordinal, Some(&shared))?;
        }
        Ok(buffer.slice_ref(remained))
    }

    /// Go `decodeColumn`.
    fn decode_column<'a>(&self, buffer: &'a [u8], column: &mut Column, ordinal: usize) -> &'a [u8] {
        self.try_decode_column(buffer, column, ordinal, None)
            .unwrap_or_else(|error| panic!("{error}"))
    }

    /// `shared` is the buffer `buffer` is a suffix of, when the column may
    /// point at it instead of copying its data.
    fn try_decode_column<'a>(
        &self,
        buffer: &'a [u8],
        column: &mut Column,
        ordinal: usize,
        shared: Option<&SharedDecode<'_>>,
    ) -> Result<&'a [u8], CodecDecodeError> {
        let field_type = self
            .col_types
            .get(ordinal)
            .ok_or(CodecDecodeError::MissingFieldType {
                ordinal,
                available: self.col_types.len(),
            })?;
        let mut buffer = buffer;
        let header = take_prefix(&mut buffer, 8, ordinal, "header")?;
        let length = u32::from_le_bytes(header[..4].try_into().expect("four bytes")) as usize;
        let null_count = u32::from_le_bytes(header[4..8].try_into().expect("four bytes")) as usize;
        if null_count > length {
            return Err(CodecDecodeError::InvalidNullCount {
                ordinal,
                null_count,
                rows: length,
            });
        }
        column.length = length;

        if null_count > 0 {
            let num_null_bitmap_bytes = length.div_ceil(8);
            let bitmap = take_prefix(&mut buffer, num_null_bitmap_bytes, ordinal, "null bitmap")?;
            column.null_bitmap.replace(bitmap.iter().copied());
        } else {
            set_all_not_null(column);
        }

        let num_fixed_bytes = get_fixed_len(field_type);
        let num_data_bytes;
        if num_fixed_bytes == VAR_ELEM_LEN {
            let num_offset_bytes = (length + 1) * 8;
            let offset_bytes = take_prefix(&mut buffer, num_offset_bytes, ordinal, "offset table")?;
            let offsets = offset_bytes.as_chunks::<8>().0;
            // Small tables are cheap to copy into the decoder's existing
            // allocation and avoid another reference into the response.
            if let Some(shared) = shared.filter(|_| length >= 32) {
                if column.offsets.matches_wire(offset_bytes) && offsets[0] == [0; 8] {
                    // The same owned byte range was already validated. Check
                    // the leading zero because a clipped view can start later.
                    num_data_bytes = offset_data_len(offsets, ordinal)?;
                } else {
                    num_data_bytes = validate_offsets(offsets, ordinal)?;
                    column
                        .offsets
                        .replace_wire(shared.input.slice_ref(offset_bytes));
                }
            } else {
                num_data_bytes = validate_offsets(offsets, ordinal)?;
                column.offsets.replace_owned(offsets);
            }
        } else {
            let num_fixed_bytes = num_fixed_bytes as usize;
            num_data_bytes = num_fixed_bytes.checked_mul(length).ok_or(
                CodecDecodeError::DataLengthOverflow {
                    ordinal,
                    rows: length,
                    width: num_fixed_bytes,
                },
            )?;
            // Go grows `elemBuf` only when it is too small to hold one element;
            // an already-typed column (the `DecodeToChunk` case) keeps its own.
            if column.elem_buffer_capacity() < num_fixed_bytes {
                column.elem_buf = Some(vec![0; num_fixed_bytes]);
            }
        }

        let data = take_prefix(&mut buffer, num_data_bytes, ordinal, "data")?;
        // Go points the column at the gRPC response's own memory and sets
        // `avoidReusing` so the allocator will not retain it; a shared buffer
        // gets the same treatment here, the slice path copies.
        let wide = num_data_bytes >= Column::MIN_RETAINED_CELL_BYTES;
        match shared {
            Some(shared) if wide && field_type.code() == FieldTypeCode::VectorFloat32 => {
                column
                    .data
                    .replace_vector_bytes(shared.input.slice_ref(data));
            }
            Some(shared)
                if num_fixed_bytes == VAR_ELEM_LEN
                    && length > 1
                    && !data.is_empty()
                    && field_type.eval_type() == EvalType::String =>
            {
                let owner = shared
                    .strings
                    .get_or_init(|| Arc::new(shared.input.clone()));
                let end = shared.input.len() - buffer.len();
                column.data =
                    SharedBytes::from_string_bytes(Arc::clone(owner), end - data.len()..end);
            }
            Some(shared) => {
                column.data = SharedBytes::from_bytes(shared.input.slice_ref(data));
            }
            None => {
                let mut data = SharedBytes::from_vec(data.to_vec());
                if wide
                    && matches!(
                        field_type.code(),
                        FieldTypeCode::Json | FieldTypeCode::VectorFloat32
                    )
                {
                    data.retain_for_slices();
                }
                column.data = data;
            }
        }
        column.avoid_reusing = true;
        Ok(buffer)
    }
}

fn validate_offsets(offsets: &[[u8; 8]], ordinal: usize) -> Result<usize, CodecDecodeError> {
    let read = |value| i64::from_ne_bytes(value);
    let first = read(offsets[0]);
    if first != 0 {
        return Err(CodecDecodeError::InvalidOffset {
            ordinal,
            offset_index: 0,
            value: first,
        });
    }
    // Accumulate violations so the compiler can compare several adjacent
    // pairs at a time even if the table starts at an unaligned byte.
    let out_of_order = offsets_out_of_order(offsets);
    if out_of_order {
        let index = offsets
            .windows(2)
            .position(|pair| read(pair[1]) < read(pair[0]))
            .unwrap()
            + 1;
        return Err(CodecDecodeError::InvalidOffset {
            ordinal,
            offset_index: index,
            value: read(offsets[index]),
        });
    }
    offset_data_len(offsets, ordinal)
}

fn offsets_out_of_order(offsets: &[[u8; 8]]) -> bool {
    #[cfg(target_arch = "aarch64")]
    if offsets.len() > 16_384 {
        // Load each word once, carrying the last word into the next block.
        // Reduce violations per lane to keep the comparisons parallel.
        const LANES: usize = 24;
        let (blocks, tail) = offsets[1..].as_chunks::<LANES>();
        let mut previous = i64::from_ne_bytes(offsets[0]);
        // A failed comparison sets every bit in its lane's mask.
        let mut invalid = [0i64; LANES];
        for block in blocks {
            let next = block.map(i64::from_ne_bytes);
            invalid[0] |= -i64::from(next[0] < previous);
            for i in 1..LANES {
                invalid[i] |= -i64::from(next[i] < next[i - 1]);
            }
            previous = next[LANES - 1];
        }
        return invalid.into_iter().any(|lane| lane != 0)
            || offsets_out_of_order_tail(&offsets[offsets.len() - tail.len() - 1..]);
    }
    offsets_out_of_order_tail(offsets)
}

#[inline]
fn offsets_out_of_order_tail(offsets: &[[u8; 8]]) -> bool {
    let read = |value| i64::from_ne_bytes(value);
    match offsets {
        [_] => false,
        [first, last] => read(*last) < read(*first),
        _ => offsets[1..]
            .iter()
            .zip(offsets)
            .fold(false, |invalid, (&next, &previous)| {
                invalid | (read(next) < read(previous))
            }),
    }
}

#[inline]
fn offset_data_len(offsets: &[[u8; 8]], ordinal: usize) -> Result<usize, CodecDecodeError> {
    let length = i64::from_ne_bytes(offsets[offsets.len() - 1]);
    usize::try_from(length).map_err(|_| CodecDecodeError::DataLengthOutOfRange { ordinal, length })
}

fn take_prefix<'a>(
    buffer: &mut &'a [u8],
    length: usize,
    ordinal: usize,
    section: &'static str,
) -> Result<&'a [u8], CodecDecodeError> {
    if buffer.len() < length {
        return Err(CodecDecodeError::Truncated {
            ordinal,
            section,
            needed: length,
            remaining: buffer.len(),
        });
    }
    let (prefix, suffix) = buffer.split_at(length);
    *buffer = suffix;
    Ok(prefix)
}

/// Go `Decoder`: incrementally drains one decoded coprocessor chunk into
/// caller chunks.
#[derive(Debug)]
pub struct Decoder {
    intermediate: Chunk,
    codec: Codec,
    remained_rows: usize,
}

impl Decoder {
    /// Go `NewDecoder`.
    #[must_use]
    pub fn new(intermediate: Chunk, col_types: Vec<FieldType>) -> Self {
        Self {
            intermediate,
            codec: Codec::new(col_types),
            remained_rows: 0,
        }
    }

    /// Go `NewDecoder` over a codec that already carries the column types,
    /// which a response iterator shares across its responses.
    #[must_use]
    pub fn with_codec(intermediate: Chunk, codec: Codec) -> Self {
        Self {
            intermediate,
            codec,
            remained_rows: 0,
        }
    }

    /// Go `Decoder.Reset`: decode a complete TypeChunk image into the
    /// intermediate chunk and restart consumption at its first row.
    pub fn reset(&mut self, data: &[u8]) {
        let _remained = self.codec.decode_to_chunk(data, &mut self.intermediate);
        self.remained_rows = self.intermediate.num_rows();
    }

    /// Checked [`Self::reset`] over a shared response payload: the
    /// intermediate columns point into `data`, as Go's `decodeColumn` points
    /// them at the gRPC response.
    pub fn try_reset_bytes(&mut self, data: &bytes::Bytes) -> Result<(), CodecDecodeError> {
        let _remained = self
            .codec
            .try_decode_bytes_to_chunk(data, &mut self.intermediate)?;
        self.remained_rows = self.intermediate.num_rows();
        Ok(())
    }

    /// Go `Decoder.IsFinished`.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.remained_rows == 0
    }

    /// Go `Decoder.RemainedRows`.
    #[must_use]
    pub fn remained_rows(&self) -> usize {
        self.remained_rows
    }

    /// Go `Decoder.Decode`.
    ///
    /// The requested deficit is rounded UP to a multiple of eight so each
    /// non-final batch consumes complete source bitmap bytes. Consequently a
    /// target can grow by up to seven rows beyond `required_rows`, exactly as
    /// in Go; the next caller observes `is_full` and returns it immediately.
    ///
    /// # Panics
    /// Panics for an overfull target. Go's signed deficit becomes a negative
    /// slice length in that invalid state; this checked boundary prevents an
    /// unsigned wrap. An exactly-full non-empty target is valid and performs
    /// the source's zero-row bitmap-padding normalization without consuming
    /// the intermediate chunk.
    pub fn decode(&mut self, target: &mut Chunk) {
        let required_rows = target.required_rows();
        self.decode_with_required_rows(target, required_rows);
    }

    /// [`Self::decode`] for a caller that passes the target's `RequiredRows`
    /// beside the chunk, as the select result's `Next` does.
    pub fn decode_with_required_rows(&mut self, target: &mut Chunk, required_rows: usize) {
        assert!(
            target.num_rows() <= required_rows,
            "Decoder.Decode target exceeds RequiredRows"
        );
        let deficit = required_rows - target.num_rows();
        let rows = deficit
            .div_ceil(8)
            .saturating_mul(8)
            .min(self.remained_rows);
        for ordinal in 0..target.num_cols() {
            self.decode_column(target, ordinal, rows);
        }
        self.remained_rows -= rows;
    }

    fn decode_column(&mut self, target: &mut Chunk, ordinal: usize, rows: usize) {
        let type_size = get_fixed_len(&self.codec.col_types[ordinal]);
        let bitmap_bytes = rows.div_ceil(8);
        let variable = type_size == VAR_ELEM_LEN;
        if let (Some(source), Some(destination)) = (
            self.intermediate.columns[ordinal].owned_mut(),
            target.columns[ordinal].owned_mut(),
        ) {
            if !source.has_mutably_shared_bytes() || !destination.has_mutably_shared_bytes() {
                let data_bytes = if variable {
                    let start = source.offsets.at(0);
                    let data_bytes = variable_prefix_len(source, start, rows);
                    append_decoded_offsets(destination, start, source.offsets.slice(1..rows + 1));
                    source.offsets.advance(rows);
                    data_bytes
                } else {
                    fixed_prefix_len(type_size, rows)
                };
                append_decoded_bitmap(destination, rows, &source.null_bitmap[..bitmap_bytes]);
                destination
                    .data
                    .extend_from_range(&source.data, 0..data_bytes);
                source.null_bitmap.advance(bitmap_bytes);
                source.data.advance(data_bytes);
                return;
            }
        }

        // Snapshot aliased columns before taking the destination's write lock.
        let (start, offsets, bitmap, data) = {
            let mut source = self.intermediate.column_mut(ordinal);
            let (start, offsets, data_bytes) = if variable {
                let start = source.offsets.at(0);
                let data_bytes = variable_prefix_len(&source, start, rows);
                let offsets = source.offsets.slice(1..rows + 1).to_vec();
                source.offsets.advance(rows);
                (start, offsets, data_bytes)
            } else {
                (0, Vec::new(), fixed_prefix_len(type_size, rows))
            };
            let bitmap = source.null_bitmap[..bitmap_bytes].to_vec();
            source.null_bitmap.advance(bitmap_bytes);
            let data = source.data.take_prefix(data_bytes);
            (start, offsets, bitmap, data)
        };

        let mut destination = target.column_mut(ordinal);
        append_decoded_offsets(&mut destination, start, OffsetSlice::Words(&offsets));
        append_decoded_bitmap(&mut destination, rows, &bitmap);
        destination.data.extend_from_slice(&data);
    }

    /// Go `Decoder.ReuseIntermChk`: normalize the remaining variable offsets,
    /// then swap the intermediate columns directly into an empty target.
    pub fn reuse_interm_chk(&mut self, target: &mut Chunk) {
        for (ordinal, column) in self.intermediate.columns.iter_mut().enumerate() {
            let mut column = column.write();
            column.length = self.remained_rows;
            if get_fixed_len(&self.codec.col_types[ordinal]) == VAR_ELEM_LEN {
                let delta = column.offsets.at(0);
                if delta != 0 {
                    for offset in column.offsets.make_owned().iter_mut() {
                        *offset -= delta;
                    }
                }
            }
        }
        target.swap_columns(&mut self.intermediate);
        self.remained_rows = 0;
    }

    /// The decoded intermediate chunk, exposed for source-boundary tests and
    /// allocator state inspection.
    #[must_use]
    pub fn intermediate_chunk(&self) -> &Chunk {
        &self.intermediate
    }

    /// Consume the decoder and return its intermediate chunk. This is the
    /// ownership-safe adapter for Go's one-shot caller that retains the
    /// `*Chunk` passed to `NewDecoder` after `Reset`.
    #[must_use]
    pub fn into_intermediate_chunk(self) -> Chunk {
        self.intermediate
    }
}

fn variable_prefix_len(source: &Column, start: i64, rows: usize) -> usize {
    usize::try_from(source.offsets.at(rows) - start).expect("non-negative decoder data length")
}

fn fixed_prefix_len(type_size: i64, rows: usize) -> usize {
    usize::try_from(type_size)
        .expect("fixed width is positive")
        .checked_mul(rows)
        .expect("decoder data size overflow")
}

fn append_decoded_offsets(destination: &mut Column, start: i64, offsets: OffsetSlice<'_>) {
    if offsets.len() != 0 {
        let delta = destination.offsets.at(destination.length) - start;
        destination.offsets.append_with_delta(offsets, delta);
    }
}

fn append_decoded_bitmap(destination: &mut Column, rows: usize, bitmap: &[u8]) {
    if destination.length.is_multiple_of(8) {
        destination.null_bitmap.go_extend_from_slice(bitmap);
    } else {
        destination.append_multi_same_null_bitmap(false, rows);
        let bitmap_len = destination.null_bitmap.len();
        let bit_offset = destination.length % 8;
        let start_index = (destination.length - 1) >> 3;
        for (index, source_byte) in bitmap.iter().enumerate() {
            destination.null_bitmap[start_index + index] |= *source_byte << bit_offset;
            if start_index + index + 1 < bitmap_len {
                destination.null_bitmap[start_index + index + 1] |=
                    *source_byte >> (8 - bit_offset);
            }
        }
    }
    let redundant_bits = destination.null_bitmap.len() * 8 - destination.length - rows;
    let bit_mask = ((1u16 << (8 - redundant_bits)) as u8).wrapping_sub(1);
    let last = destination.null_bitmap.len() - 1;
    destination.null_bitmap[last] &= bit_mask;

    destination.length += rows;
}

/// Go `encodeColumn`.
fn encode_column(buffer: &mut Vec<u8>, column: &Column) {
    let length = column.length();
    buffer.extend_from_slice(&u32::try_from(length).unwrap_or(u32::MAX).to_le_bytes());

    let null_count = column.null_count();
    buffer.extend_from_slice(&u32::try_from(null_count).unwrap_or(u32::MAX).to_le_bytes());

    if null_count > 0 {
        buffer.extend_from_slice(&column.null_bitmap[..length.div_ceil(8)]);
    }

    if !column.is_fixed() {
        // Go reinterprets the `[]int64` as bytes and takes the first
        // `(length+1)*8` of them: the offsets that are actually in use.
        column.offsets.slice(0..length + 1).encode(buffer);
    }

    let data = column.data.read();
    buffer.extend_from_slice(data.as_ref());
}

/// Go `setAllNotNull`: a bitmap of all-ones, including the padding bits past
/// the last row.
fn set_all_not_null(column: &mut Column) {
    column.null_bitmap.clear();
    column
        .null_bitmap
        .resize(column.length.div_ceil(8), 0xff_u8);
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_datatype::{
        BinaryJSON, Datum, FieldTypeCode as C, MyDecimal, MySqlDuration, MysqlEnum, MysqlSet, Time,
        TimeType,
    };

    /// Hex dumps of `Codec.Encode`, produced by the REAL Go codec; see
    /// `rust/difftests/chunk-tests/fixtures/generate_chunk_codec_vectors.go`.
    const GO_VECTORS: &str =
        include_str!("../../../difftests/chunk-tests/fixtures/chunk_codec_vectors.tsv");

    fn go_bytes(name: &str) -> Vec<u8> {
        let text = GO_VECTORS
            .lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix('\t'))
            .unwrap_or_else(|| panic!("no Go fixture line for case {name}"));
        (0..text.len() / 2)
            .map(|i| u8::from_str_radix(&text[i * 2..i * 2 + 2], 16).expect("hex"))
            .collect()
    }

    fn ft(code: C) -> FieldType {
        FieldType::new(code)
    }

    fn int64_with_null() -> (Vec<FieldType>, Chunk) {
        let fields = vec![ft(C::LongLong)];
        let mut chunk = Chunk::new_chunk_with_capacity(&fields, 8);
        chunk.append_int64(0, 1);
        chunk.append_null(0);
        chunk.append_int64(0, -2);
        (fields, chunk)
    }

    fn varchar_with_null() -> (Vec<FieldType>, Chunk) {
        let fields = vec![ft(C::Varchar)];
        let mut chunk = Chunk::new_chunk_with_capacity(&fields, 8);
        chunk.append_string(0, "ab");
        chunk.append_null(0);
        chunk.append_string(0, "");
        chunk.append_string(0, "cdefg");
        (fields, chunk)
    }

    fn no_nulls() -> (Vec<FieldType>, Chunk) {
        let fields = vec![ft(C::LongLong)];
        let mut chunk = Chunk::new_chunk_with_capacity(&fields, 8);
        for i in 0..5i64 {
            chunk.append_int64(0, i);
        }
        (fields, chunk)
    }

    fn all_null_two_bitmap_bytes() -> (Vec<FieldType>, Chunk) {
        let fields = vec![ft(C::Varchar)];
        let mut chunk = Chunk::new_chunk_with_capacity(&fields, 16);
        for _ in 0..9 {
            chunk.append_null(0);
        }
        (fields, chunk)
    }

    fn zero_rows() -> (Vec<FieldType>, Chunk) {
        let fields = vec![ft(C::LongLong), ft(C::Varchar)];
        let chunk = Chunk::new_chunk_with_capacity(&fields, 8);
        (fields, chunk)
    }

    fn all_shapes() -> (Vec<FieldType>, Chunk) {
        let fields = vec![
            ft(C::Tiny),
            ft(C::Float),
            ft(C::Double),
            ft(C::Year),
            ft(C::Duration),
            ft(C::NewDecimal),
            ft(C::Datetime),
            ft(C::Varchar),
            ft(C::Blob),
            ft(C::Json),
            ft(C::Enum),
            ft(C::Set),
            ft(C::Bit),
        ];
        let mut chunk = Chunk::new_chunk_with_capacity(&fields, 8);
        for i in 0..3usize {
            let k = i as i64;
            chunk.append_int64(0, k);
            chunk.column_mut(1).append_float32(k as f32 + 0.5);
            chunk.append_float64(2, k as f64 + 0.25);
            chunk.append_int64(3, 2000 + k);
            chunk.append_duration(
                4,
                MySqlDuration::from_nanoseconds((k + 1) * 1_000_000_000, 0).expect("a duration"),
            );
            let (decimal, error) = MyDecimal::from_string(format!("{i}.25").as_bytes());
            assert!(error.is_none());
            chunk.append_my_decimal(5, &decimal);
            chunk.append_time(
                6,
                Time::new(
                    tidb_datatype::CoreTime::from_date(2024, 3, 17, 4, 5, i as u8, 0),
                    TimeType::DateTime,
                    0,
                )
                .expect("a datetime"),
            );
            chunk.append_string(7, format!("v{i}"));
            chunk.append_bytes(8, &[i as u8, i as u8 + 1]);
            chunk.append_json(9, &BinaryJSON::parse(&i.to_string()).expect("JSON"));
            chunk.append_enum(10, &MysqlEnum::new("e", i as u64));
            chunk.append_set(11, &MysqlSet::new("s", i as u64));
            chunk.append_bytes(12, &[0x80 + i as u8]);
        }
        for i in 0..fields.len() {
            chunk.append_null(i);
        }
        (fields, chunk)
    }

    fn cases() -> Vec<(&'static str, (Vec<FieldType>, Chunk))> {
        vec![
            ("int64_with_null", int64_with_null()),
            ("varchar_with_null", varchar_with_null()),
            ("no_nulls", no_nulls()),
            ("all_null_two_bitmap_bytes", all_null_two_bitmap_bytes()),
            ("zero_rows", zero_rows()),
            ("all_shapes", all_shapes()),
        ]
    }

    /// The encoder produces the exact bytes Go's `Codec.Encode` writes -- the
    /// omitted bitmap of an all-not-null column, the two-byte bitmap of a
    /// nine-row one, the offsets array of every variable-length column, and
    /// the stale scratch bytes a fixed-length NULL row carries.
    #[test]
    fn encoded_bytes_match_go() {
        for (name, (fields, chunk)) in cases() {
            let encoded = Codec::new(fields).encode(&chunk);
            assert_eq!(encoded, go_bytes(name), "{name}: bytes differ from Go");
        }
    }

    /// Decoding the GO bytes -- never this port's own output -- rebuilds the
    /// column shapes and cell values.
    #[test]
    fn decode_reads_the_go_image_back() {
        for (name, (fields, chunk)) in cases() {
            let image = go_bytes(name);
            let (decoded, remained) = Codec::new(fields.clone()).decode(&image);
            assert!(remained.is_empty(), "{name}: trailing bytes");
            assert_eq!(decoded.num_cols(), fields.len(), "{name}: column count");
            for (i, field) in fields.iter().enumerate() {
                let (expected, actual) = (chunk.column(i), decoded.column(i));
                assert_eq!(actual.rows(), expected.rows(), "{name} col {i}: rows");
                assert_eq!(
                    actual.is_fixed(),
                    get_fixed_len(field) != VAR_ELEM_LEN,
                    "{name} col {i}: shape"
                );
                for row in 0..expected.rows() {
                    assert_eq!(
                        actual.is_null(row),
                        expected.is_null(row),
                        "{name} col {i} row {row}: nullity"
                    );
                    assert_eq!(
                        actual.get_raw(row),
                        expected.get_raw(row),
                        "{name} col {i} row {row}: cell bytes"
                    );
                }
            }
        }
    }

    /// `DecodeToChunk` fills a chunk whose columns already exist, and reading
    /// the result back through `Row::get_datum` gives the values Go encoded.
    #[test]
    fn decode_to_chunk_fills_existing_columns() {
        let (fields, source) = all_shapes();
        let mut target = Chunk::new_chunk_with_capacity(&fields, 8);
        let image = go_bytes("all_shapes");
        let remained = Codec::new(fields.clone()).decode_to_chunk(&image, &mut target);
        assert!(remained.is_empty());
        assert_eq!(target.num_rows(), source.num_rows());
        for (i, field) in fields.iter().enumerate() {
            for row in 0..source.num_rows() {
                assert_eq!(
                    target.get_row(row).get_datum(i, field),
                    source.get_row(row).get_datum(i, field),
                    "col {i} row {row}"
                );
            }
        }
        // The last row of every column is the appended NULL.
        let last = source.num_rows() - 1;
        for (i, field) in fields.iter().enumerate() {
            assert_eq!(target.get_row(last).get_datum(i, field), Datum::Null);
        }
    }

    #[test]
    fn decode_reads_an_exact_single_column_image() {
        let (fields, _) = int64_with_null();
        let buffer = go_bytes("int64_with_null");
        let (chunk, remained) = Codec::new(fields).decode(&buffer);
        assert!(remained.is_empty());
        assert_eq!(chunk.column(0).rows(), 3);
        assert_eq!(chunk.column(0).get_int64(0), 1);
        assert!(chunk.column(0).is_null(1));
        assert_eq!(chunk.column(0).get_int64(2), -2);
    }

    #[test]
    fn decoding_empty_input_preserves_nil_column_state() {
        let (decoded, remained) = Codec::new(Vec::new()).decode(&[]);
        assert!(remained.is_empty());
        assert_eq!(decoded.num_cols(), 0);
        // Renewal is the public observer of Go nil versus non-nil empty
        // columns: only the literal nil state collapses to a zero-value chunk.
        let renewed = decoded.renew_with_capacity(7, 9);
        assert_eq!(renewed.capacity(), 0);
        assert_eq!(renewed.required_rows(), 0);
    }

    #[test]
    fn checked_decode_reports_remote_truncation_and_returns_the_suffix() {
        let fields = vec![ft(C::LongLong)];
        let mut target = Chunk::new_empty_chunk(&fields);
        assert_eq!(
            Codec::new(fields.clone()).try_decode_to_chunk(&[1, 2, 3], &mut target),
            Err(CodecDecodeError::Truncated {
                ordinal: 0,
                section: "header",
                needed: 8,
                remaining: 3,
            })
        );

        let mut invalid_null_count = Vec::new();
        invalid_null_count.extend_from_slice(&1_u32.to_le_bytes());
        invalid_null_count.extend_from_slice(&2_u32.to_le_bytes());
        assert_eq!(
            Codec::new(fields.clone()).try_decode_to_chunk(&invalid_null_count, &mut target),
            Err(CodecDecodeError::InvalidNullCount {
                ordinal: 0,
                null_count: 2,
                rows: 1,
            })
        );

        let variable_fields = vec![ft(C::Varchar)];
        let mut invalid_offsets = Vec::new();
        invalid_offsets.extend_from_slice(&1_u32.to_le_bytes());
        invalid_offsets.extend_from_slice(&0_u32.to_le_bytes());
        invalid_offsets.extend_from_slice(&0_i64.to_ne_bytes());
        invalid_offsets.extend_from_slice(&(-1_i64).to_ne_bytes());
        let mut variable_target = Chunk::new_empty_chunk(&variable_fields);
        assert_eq!(
            Codec::new(variable_fields).try_decode_to_chunk(&invalid_offsets, &mut variable_target),
            Err(CodecDecodeError::InvalidOffset {
                ordinal: 0,
                offset_index: 1,
                value: -1,
            })
        );

        let (_, source) = int64_with_null();
        let mut image = Codec::new(fields.clone()).encode(&source);
        image.extend_from_slice(&[0xde, 0xad]);
        let mut target = Chunk::new_empty_chunk(&fields);
        let suffix = Codec::new(fields)
            .try_decode_to_chunk(&image, &mut target)
            .unwrap();
        assert_eq!(suffix, [0xde, 0xad]);
        assert_eq!(target.num_rows(), source.num_rows());
    }

    #[test]
    fn estimate_type_width_uses_the_exact_chunk_type() {
        let fixed = FieldType::new(C::LongLong).with_flen(2_000);
        assert_eq!(estimate_type_width(&fixed), 8);

        for (flen, expected) in [
            (-1, 32),
            (31, 31),
            (32, 32),
            (33, 32),
            (999, 515),
            (2_000, 516),
        ] {
            let variable = FieldType::new(C::Varchar).with_flen(flen);
            assert_eq!(estimate_type_width(&variable), expected, "flen {flen}");
        }

        assert_eq!(estimate_type_width(&FieldType::new(C::Date)), 8);
        assert_eq!(estimate_type_width(&FieldType::new(C::NewDate)), 32);
    }

    fn decoder_source(rows: usize) -> (Vec<FieldType>, Chunk) {
        let fields = vec![ft(C::LongLong), ft(C::Varchar)];
        let mut chunk = Chunk::new_chunk_with_capacity(&fields, rows);
        for row in 0..rows {
            if row % 5 == 1 {
                chunk.append_null(0);
            } else {
                chunk.append_int64(0, row as i64 * 10);
            }
            if row % 4 == 2 {
                chunk.append_null(1);
            } else {
                chunk.append_string(1, format!("value-{row}"));
            }
        }
        (fields, chunk)
    }

    /// Go `Decoder.Decode`: a non-byte-aligned destination still receives a
    /// whole eight-row source bitmap batch, and both fixed data and
    /// variable offsets stay aligned with the resulting null bits.
    #[test]
    fn incremental_decoder_rounds_batches_and_merges_unaligned_bitmaps() {
        let (fields, source) = decoder_source(19);
        let image = Codec::new(fields.clone()).encode(&source);
        let intermediate = Chunk::new_chunk_with_capacity(&fields, 0);
        let mut decoder = Decoder::new(intermediate, fields.clone());
        decoder.reset(&image);
        assert_eq!(decoder.remained_rows(), 19);

        let mut target = Chunk::new(&fields, 3, 5);
        for value in [-3_i64, -2, -1] {
            target.append_int64(0, value);
            target.append_string(1, "prefix");
        }
        // Deficit is two, but Go rounds it to one complete bitmap byte.
        decoder.decode(&mut target);
        assert_eq!(target.num_rows(), 11);
        assert_eq!(decoder.remained_rows(), 11);
        for row in 0..8 {
            let got = target.get_row(row + 3);
            let want = source.get_row(row);
            assert_eq!(got.is_null(0), want.is_null(0));
            assert_eq!(got.is_null(1), want.is_null(1));
            if !want.is_null(0) {
                assert_eq!(got.get_int64(0), want.get_int64(0));
            }
            if !want.is_null(1) {
                assert_eq!(got.get_bytes(1), want.get_bytes(1));
            }
        }

        let mut second = Chunk::new(&fields, 8, 8);
        decoder.decode(&mut second);
        assert_eq!(second.num_rows(), 8);
        assert_eq!(decoder.remained_rows(), 3);
        for row in 0..8 {
            assert_eq!(
                second.get_row(row).get_datum(0, &fields[0]),
                source.get_row(row + 8).get_datum(0, &fields[0])
            );
            assert_eq!(
                second.get_row(row).get_datum(1, &fields[1]),
                source.get_row(row + 8).get_datum(1, &fields[1])
            );
        }
    }

    /// Go `Decoder.ReuseIntermChk`: after two batches have advanced a
    /// variable column's source slice, reuse rebases its first offset to zero
    /// and transfers only the three remaining rows.
    #[test]
    fn decoder_reuse_normalizes_consumed_variable_offsets() {
        let (fields, source) = decoder_source(19);
        let image = Codec::new(fields.clone()).encode(&source);
        let mut decoder = Decoder::new(Chunk::new_chunk_with_capacity(&fields, 0), fields.clone());
        decoder.reset(&image);

        for _ in 0..2 {
            let mut batch = Chunk::new(&fields, 8, 8);
            decoder.decode(&mut batch);
            assert_eq!(batch.num_rows(), 8);
        }
        assert_eq!(decoder.remained_rows(), 3);
        assert!(decoder.intermediate_chunk().column(1).offsets.at(0) > 0);

        let mut target = Chunk::new(&fields, 0, 64);
        decoder.reuse_interm_chk(&mut target);
        assert!(decoder.is_finished());
        assert_eq!(target.required_rows(), 64);
        assert_eq!(target.num_rows(), 3);
        assert_eq!(target.column(1).offsets.at(0), 0);
        for row in 0..3 {
            for (column, field) in fields.iter().enumerate().take(2) {
                assert_eq!(
                    target.get_row(row).get_datum(column, field),
                    source.get_row(row + 16).get_datum(column, field)
                );
            }
        }
        assert!(target.column(0).avoid_reusing);
        assert!(target.column(1).avoid_reusing);
    }

    #[test]
    fn decoded_strings_share_one_frame_owner_across_columns() {
        let fields = vec![FieldType::new(FieldTypeCode::VarString); 2];
        let codec = Codec::new(fields.clone());
        let mut source = Chunk::new_chunk_with_capacity(&fields, 2);
        source.append_bytes(0, b"a\xff");
        source.append_bytes(0, b"longer-left");
        source.append_bytes(1, b"right");
        source.append_bytes(1, b"");

        let input = bytes::Bytes::from(codec.encode(&source));
        let mut decoded = Chunk::new_chunk_with_capacity(&fields, 2);
        codec
            .try_decode_bytes_to_chunk(&input, &mut decoded)
            .unwrap();
        drop(input);

        let left = decoded.get_row(0).get_string(0);
        let right = decoded.get_row(0).get_string(1);
        assert!(left.backing_ptr_eq(&right));
        assert!(decoded.get_row(1).get_string(1).is_empty());
        decoded.reset();
        assert_eq!(left.as_bytes(), b"a\xff");
        assert_eq!(right.as_bytes(), b"right");
    }

    #[test]
    fn shared_decoder_retains_unaligned_offsets_through_reuse_and_mutation() {
        let (fields, source) = decoder_source(67);
        let codec = Codec::new(fields.clone());
        let image = bytes::Bytes::from(codec.encode(&source));
        let mut decoder = Decoder::with_codec(Chunk::new_empty_chunk(&fields), codec.clone());
        decoder.try_reset_bytes(&image).unwrap();
        // Both columns have nine bitmap bytes, so the variable offset table
        // starts at a non-word boundary.
        let table_start = 8 + 9 + 67 * 8 + 8 + 9;
        {
            let column = decoder.intermediate_chunk().column(1);
            let OffsetSlice::Wire(words) = column.offsets.as_slice() else {
                panic!("shared decoding copied the offset table");
            };
            assert_eq!(words.as_flattened().as_ptr(), image[table_start..].as_ptr());
        }

        let mut target = Chunk::new_empty_chunk(&fields);
        decoder.reuse_interm_chk(&mut target);
        assert_eq!(codec.encode(&target), image.as_ref());
        assert_eq!(
            target.get_row(65).get_bytes(1),
            source.get_row(65).get_bytes(1)
        );
        target.append_int64(0, 670);
        target.append_string(1, "appended");
        assert_eq!(target.get_row(67).get_bytes(1), b"appended");
        assert_eq!(image.as_ref(), codec.encode(&source));
        drop(image);
        assert_eq!(target.get_row(65).get_bytes(1), b"value-65");
    }

    #[test]
    fn shared_decoder_reports_the_first_decreasing_offset() {
        let fields = vec![ft(C::Varchar)];
        let mut image = vec![4, 0, 0, 0, 1, 0, 0, 0, 0b1101];
        for offset in [0_i64, 3, 3, 1, 2] {
            image.extend_from_slice(&offset.to_ne_bytes());
        }
        let mut decoder = Decoder::new(Chunk::new_empty_chunk(&fields), fields);
        assert_eq!(
            decoder.try_reset_bytes(&bytes::Bytes::from(image)),
            Err(CodecDecodeError::InvalidOffset {
                ordinal: 0,
                offset_index: 3,
                value: 1,
            })
        );
    }

    #[test]
    fn large_wire_offsets_report_the_first_decrease_across_blocks_and_tail() {
        const ROWS: usize = 16_387;
        let mut offsets: Vec<_> = (0..=ROWS)
            .map(|index| (index as i64 / 2).to_ne_bytes())
            .collect();
        assert_eq!(validate_offsets(&offsets, 2), Ok(ROWS / 2));

        for index in [1, 24, 25, 16_368, 16_369, ROWS - 1, ROWS] {
            let original = offsets[index];
            for value in [i64::MIN, i64::from_ne_bytes(offsets[index - 1]) - 1] {
                offsets[index] = value.to_ne_bytes();
                assert_eq!(
                    validate_offsets(&offsets, 2),
                    Err(CodecDecodeError::InvalidOffset {
                        ordinal: 2,
                        offset_index: index,
                        value,
                    })
                );
            }
            offsets[index] = original;
        }
    }

    #[test]
    fn shared_decoder_rechecks_replaced_large_offsets() {
        let fields = vec![ft(C::Varchar)];
        let codec = Codec::new(fields.clone());
        let mut source = Chunk::new_chunk_with_capacity(&fields, 32);
        for _ in 0..32 {
            source.append_bytes(0, b"value");
        }
        let image = bytes::Bytes::from(codec.encode(&source));
        let mut target = Chunk::new_empty_chunk(&fields);
        codec
            .try_decode_bytes_to_chunk(&image, &mut target)
            .unwrap();
        codec
            .try_decode_bytes_to_chunk(&image, &mut target)
            .unwrap();
        assert_eq!(codec.encode(&target), image.as_ref());

        let mut corrupted = image.to_vec();
        corrupted[24..32].copy_from_slice(&1_i64.to_ne_bytes());
        assert_eq!(
            codec.try_decode_bytes_to_chunk(&bytes::Bytes::from(corrupted), &mut target),
            Err(CodecDecodeError::InvalidOffset {
                ordinal: 0,
                offset_index: 2,
                value: 1,
            })
        );
    }

    #[test]
    fn decoder_reset_accepts_the_next_response_after_exhaustion() {
        let (fields, first) = decoder_source(3);
        let (_, second) = decoder_source(9);
        let codec = Codec::new(fields.clone());
        let mut decoder = Decoder::new(Chunk::new_chunk_with_capacity(&fields, 0), fields.clone());

        decoder.reset(&codec.encode(&first));
        let mut first_target = Chunk::new(&fields, 3, 3);
        decoder.decode(&mut first_target);
        assert!(decoder.is_finished());

        decoder.reset(&codec.encode(&second));
        assert_eq!(decoder.remained_rows(), 9);
        let mut second_target = Chunk::new(&fields, 9, 9);
        decoder.decode(&mut second_target);
        assert_eq!(second_target.num_rows(), 9);
        assert!(decoder.is_finished());
    }

    #[test]
    fn decoder_full_target_consumes_nothing_and_masks_padding() {
        let (fields, source) = decoder_source(1);
        let image = Codec::new(fields.clone()).encode(&source);
        let mut decoder = Decoder::new(Chunk::new_chunk_with_capacity(&fields, 0), fields.clone());
        decoder.reset(&image);
        let mut full = Chunk::new(&fields, 1, 1);
        full.append_int64(0, 1);
        full.append_string(1, "full");
        full.column_mut(0).null_bitmap[0] = 0xff;
        full.column_mut(1).null_bitmap[0] = 0xff;
        let remained = decoder.remained_rows();
        decoder.decode(&mut full);
        assert_eq!(decoder.remained_rows(), remained);
        assert_eq!(full.num_rows(), 1);
        assert_eq!(full.column(0).null_bitmap, vec![0x01]);
        assert_eq!(full.column(1).null_bitmap, vec![0x01]);
    }

    #[test]
    fn decoder_bulk_paths_cover_all_bitmap_alignments_and_deficits() {
        let (fields, source) = decoder_source(17);
        let image = Codec::new(fields.clone()).encode(&source);
        for prefix in 0..=8 {
            for deficit in [1usize, 7, 8, 9] {
                let mut decoder =
                    Decoder::new(Chunk::new_chunk_with_capacity(&fields, 0), fields.clone());
                decoder.reset(&image);
                let mut target = Chunk::new(&fields, prefix, prefix + deficit);
                for row in 0..prefix {
                    target.append_int64(0, -(row as i64) - 1);
                    target.append_string(1, "prefix");
                }
                decoder.decode(&mut target);
                let decoded = deficit.div_ceil(8).saturating_mul(8).min(17);
                assert_eq!(target.num_rows(), prefix + decoded);
                assert_eq!(decoder.remained_rows(), 17 - decoded);
                for row in 0..decoded {
                    for (column, field) in fields.iter().enumerate() {
                        assert_eq!(
                            target.get_row(prefix + row).get_datum(column, field),
                            source.get_row(row).get_datum(column, field),
                            "prefix={prefix} deficit={deficit} row={row} col={column}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn decoder_reset_ignores_decode_to_chunk_suffix_and_can_return_owner() {
        let (fields, source) = decoder_source(3);
        let mut image = Codec::new(fields.clone()).encode(&source);
        image.extend_from_slice(&[0xaa, 0xbb, 0xcc]);
        let mut decoder = Decoder::new(Chunk::new_chunk_with_capacity(&fields, 0), fields.clone());
        decoder.reset(&image);
        assert_eq!(decoder.remained_rows(), 3);
        let intermediate = decoder.into_intermediate_chunk();
        assert_eq!(intermediate.num_rows(), 3);
        for row in 0..3 {
            for (column, field) in fields.iter().enumerate() {
                assert_eq!(
                    intermediate.get_row(row).get_datum(column, field),
                    source.get_row(row).get_datum(column, field)
                );
            }
        }
    }

    /// Go `TestEstimateTypeWidth` (`pkg/util/chunk/codec_test.go`): the width
    /// table answers Go's exact numbers for fixed, small, large and unknown
    /// lengths.
    #[test]
    fn go_test_estimate_type_width() {
        use tidb_datatype::{FieldType, FieldTypeCode};
        let col_type = FieldType::new(FieldTypeCode::LongLong);
        assert_eq!(estimate_type_width(&col_type), 8);

        let col_type = FieldType::new(FieldTypeCode::String).with_flen(31);
        assert_eq!(estimate_type_width(&col_type), 31);

        let col_type = FieldType::new(FieldTypeCode::String).with_flen(999);
        assert_eq!(estimate_type_width(&col_type), 515);

        let col_type = FieldType::new(FieldTypeCode::String).with_flen(2000);
        assert_eq!(estimate_type_width(&col_type), 516);

        let col_type = FieldType::new(FieldTypeCode::String);
        assert_eq!(estimate_type_width(&col_type), 32);
    }

    /// Go `TestCodec` (`codec_test.go:26`): a six-column chunk with NULLs,
    /// ints, strings, decimals and JSON survives `Encode` -> `DecodeToChunk`
    /// with no remainder and identical values.
    #[test]
    fn go_test_codec() {
        let col_types = vec![
            ft(C::LongLong),
            ft(C::LongLong),
            ft(C::Varchar),
            ft(C::Varchar),
            ft(C::NewDecimal),
            ft(C::Json),
        ];
        let num_rows = 10usize;

        let mut old_chk = Chunk::new_chunk_with_capacity(&col_types, num_rows);
        for i in 0..num_rows {
            let text = format!("{i}.12345");
            let (decimal, error) = MyDecimal::from_string(text.as_bytes());
            assert!(error.is_none(), "well-formed decimal literal");
            old_chk.append_null(0);
            old_chk.append_int64(1, i as i64);
            old_chk.append_string(2, &text);
            old_chk.append_string(3, &text);
            old_chk.append_my_decimal(4, &decimal);
            old_chk.append_json(5, &BinaryJSON::parse(&text).expect("JSON"));
        }

        let codec = Codec::new(col_types.clone());
        let buffer = codec.encode(&old_chk);

        let mut new_chk = Chunk::new_chunk_with_capacity(&col_types, num_rows);
        let remained = codec.decode_to_chunk(&buffer, &mut new_chk);

        assert!(remained.is_empty());
        assert_eq!(new_chk.num_cols(), 6);
        assert_eq!(new_chk.num_rows(), num_rows);
        for i in 0..num_rows {
            let row = new_chk.get_row(i);
            let text = format!("{i}.12345");
            assert!(row.is_null(0));
            assert!(!row.is_null(1));
            assert!(!row.is_null(2));
            assert!(!row.is_null(3));
            assert!(!row.is_null(4));
            assert!(!row.is_null(5));

            assert_eq!(row.get_int64(1), i as i64);
            assert_eq!(row.get_string(2).as_bytes(), text.as_bytes());
            assert_eq!(row.get_string(3).as_bytes(), text.as_bytes());
            assert_eq!(row.get_my_decimal(4).to_string_bytes(), text.as_bytes());
            // Go: `string(row.GetJSON(5).GetString())` -- the STRING VALUE of
            // a string element, no quotes.
            assert_eq!(row.get_json(5).to_string(), text);
        }
    }
}
