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

//! Encoded-datum and protobuf boundaries from `pkg/statistics/fmsketch.go`.

use chrono::TimeZone;
use tidb_datatype::Datum;

use crate::fmsketch::NdvCounts;
use crate::{hash_bytes, FmSketch, MAX_SKETCH_SIZE};

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct FmSketchProto {
    pub mask: u64,
    pub hashset: Vec<u64>,
    /// tipb `multi_hashset`: the hashes a sampled sketch saw more than once.
    pub multi_hashset: Vec<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FmSketchCodecError {
    Truncated,
    VarintOverflow,
    InvalidWireType,
    /// Go "unsupported sampled NDV sketch format".
    UnsupportedSampledFormat,
    /// Go "invalid sampled NDV sketch payload".
    InvalidSampledPayload,
}

/// Go `sampledFMSketchMarker`: the zero byte, an invalid protobuf tag, so
/// legacy decoders reject a sampled sketch.
const SAMPLED_FM_SKETCH_MARKER: u8 = 0;
/// Go `sampledFMSketchVersion`.
const SAMPLED_FM_SKETCH_VERSION: u8 = 1;
/// Go `sampledFMSketchHeaderSize`.
const SAMPLED_FM_SKETCH_HEADER_SIZE: usize = 2;

fn encode_varint(mut value: u64, output: &mut Vec<u8>) {
    while value >= 0x80 {
        output.push((value as u8) | 0x80);
        value >>= 7;
    }
    output.push(value as u8);
}

fn read_varint(input: &[u8], cursor: &mut usize) -> Result<u64, FmSketchCodecError> {
    let mut value = 0_u64;
    for shift in (0..70).step_by(7) {
        let byte = *input.get(*cursor).ok_or(FmSketchCodecError::Truncated)?;
        *cursor += 1;
        if shift == 63 && byte > 1 {
            return Err(FmSketchCodecError::VarintOverflow);
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(FmSketchCodecError::VarintOverflow)
}

fn skip_field(
    field_number: u64,
    wire: u64,
    input: &[u8],
    cursor: &mut usize,
) -> Result<(), FmSketchCodecError> {
    let length = match wire {
        0 => return read_varint(input, cursor).map(|_| ()),
        1 => 8,
        2 => usize::try_from(read_varint(input, cursor)?)
            .map_err(|_| FmSketchCodecError::VarintOverflow)?,
        3 => loop {
            let tag = read_varint(input, cursor)?;
            let nested_field = tag >> 3;
            let nested_wire = tag & 7;
            if nested_field == 0 || i32::try_from(nested_field).is_err() {
                return Err(FmSketchCodecError::InvalidWireType);
            }
            if nested_wire == 4 {
                return if nested_field == field_number {
                    Ok(())
                } else {
                    Err(FmSketchCodecError::InvalidWireType)
                };
            }
            skip_field(nested_field, nested_wire, input, cursor)?;
        },
        4 => return Err(FmSketchCodecError::InvalidWireType),
        5 => 4,
        _ => return Err(FmSketchCodecError::InvalidWireType),
    };
    *cursor = cursor
        .checked_add(length)
        .filter(|end| *end <= input.len())
        .ok_or(FmSketchCodecError::Truncated)?;
    Ok(())
}

/// Go `FMSketchToProto`: a sampled sketch's hashes seen more than once go
/// to `multi_hashset`.
pub fn fm_sketch_to_proto(sketch: Option<&FmSketch>) -> FmSketchProto {
    sketch.map_or_else(FmSketchProto::default, |sketch| {
        let (hashset, multi_hashset) = sketch.sorted_hashes_by_repeat();
        FmSketchProto {
            mask: sketch.mask(),
            hashset,
            multi_hashset,
        }
    })
}

#[must_use]
pub fn fm_sketch_from_proto(proto: Option<&FmSketchProto>) -> Option<FmSketch> {
    proto.map(|proto| FmSketch::from_raw_parts(proto.mask, 0, proto.hashset.iter().copied()))
}

/// Inserts one caller-owned `codec.EncodeValue` result.
pub fn insert_encoded_value(sketch: &mut FmSketch, encoded: &[u8]) {
    sketch.insert_hash(hash_bytes(encoded).h1);
}

/// Hashes encoded row values in order, equivalent to Go's streaming writes.
pub fn insert_encoded_row<'a>(
    sketch: &mut FmSketch,
    encoded_values: impl IntoIterator<Item = &'a [u8]>,
) {
    let mut row = Vec::new();
    for encoded in encoded_values {
        row.extend_from_slice(encoded);
    }
    insert_encoded_value(sketch, &row);
}

/// Go `hashDatum`: encode one typed datum with the statement time zone, then
/// hash the exact `codec.EncodeValue` bytes.
pub fn hash_datum<TZ: TimeZone + 'static>(
    timezone: &TZ,
    value: &Datum,
) -> Result<u64, tidb_codec::CodecError> {
    hash_datum_with_error_policy(timezone, value, |_, error| Err(error))
}

/// Go `hashDatum` with the statement-context error policy made explicit.
///
/// `codec.EncodeValue` returns both partial bytes and an error. When Go's
/// `StatementContext.HandleError` downgrades that error to a warning, those
/// partial bytes are still hashed. Rust's codec returns only the error, so a
/// policy that chooses to continue must supply the exact partial bytes at
/// this boundary. A strict policy simply returns the error.
pub fn hash_datum_with_error_policy<TZ: TimeZone + 'static, E>(
    timezone: &TZ,
    value: &Datum,
    mut handle_error: impl FnMut(&Datum, tidb_codec::CodecError) -> Result<Vec<u8>, E>,
) -> Result<u64, E> {
    let encoded = match tidb_codec::encode_value_in_timezone(timezone, std::slice::from_ref(value))
    {
        Ok(encoded) => encoded,
        Err(error) => handle_error(value, error)?,
    };
    Ok(hash_bytes(&encoded).h1)
}

/// Go `hashRow`: stream each typed datum's value encoding into one hash.
pub fn hash_row<TZ: TimeZone + 'static>(
    timezone: &TZ,
    values: &[Datum],
) -> Result<u64, tidb_codec::CodecError> {
    hash_row_with_error_policy(timezone, values, |_, error| Err(error))
}

/// Go `hashRow` with its per-datum error-context decision exposed.
///
/// Successful values are encoded independently and concatenated, matching
/// the source's repeated reset/write sequence. A downgraded error contributes
/// the partial bytes returned by the policy, after which later values are
/// still encoded and hashed.
pub fn hash_row_with_error_policy<TZ: TimeZone + 'static, E>(
    timezone: &TZ,
    values: &[Datum],
    mut handle_error: impl FnMut(&Datum, tidb_codec::CodecError) -> Result<Vec<u8>, E>,
) -> Result<u64, E> {
    let mut encoded_row = Vec::new();
    for value in values {
        let encoded =
            match tidb_codec::encode_value_in_timezone(timezone, std::slice::from_ref(value)) {
                Ok(encoded) => encoded,
                Err(error) => handle_error(value, error)?,
            };
        encoded_row.extend_from_slice(&encoded);
    }
    Ok(hash_bytes(&encoded_row).h1)
}

/// Go `FMSketch.InsertValue` over a typed datum.
pub fn insert_value<TZ: TimeZone + 'static>(
    sketch: &mut FmSketch,
    timezone: &TZ,
    value: &Datum,
) -> Result<(), tidb_codec::CodecError> {
    sketch.insert_hash(hash_datum(timezone, value)?);
    Ok(())
}

/// Go `FMSketch.InsertValue` with an explicit statement error policy.
pub fn insert_value_with_error_policy<TZ: TimeZone + 'static, E>(
    sketch: &mut FmSketch,
    timezone: &TZ,
    value: &Datum,
    handle_error: impl FnMut(&Datum, tidb_codec::CodecError) -> Result<Vec<u8>, E>,
) -> Result<(), E> {
    sketch.insert_hash(hash_datum_with_error_policy(timezone, value, handle_error)?);
    Ok(())
}

/// Go `FMSketch.InsertRowValue` over typed row datums.
pub fn insert_row_value<TZ: TimeZone + 'static>(
    sketch: &mut FmSketch,
    timezone: &TZ,
    values: &[Datum],
) -> Result<(), tidb_codec::CodecError> {
    sketch.insert_hash(hash_row(timezone, values)?);
    Ok(())
}

/// Go `FMSketch.InsertRowValue` with an explicit per-datum error policy.
pub fn insert_row_value_with_error_policy<TZ: TimeZone + 'static, E>(
    sketch: &mut FmSketch,
    timezone: &TZ,
    values: &[Datum],
    handle_error: impl FnMut(&Datum, tidb_codec::CodecError) -> Result<Vec<u8>, E>,
) -> Result<(), E> {
    sketch.insert_hash(hash_row_with_error_policy(timezone, values, handle_error)?);
    Ok(())
}

#[must_use]
pub fn encode_fm_sketch(sketch: Option<&FmSketch>) -> Option<Vec<u8>> {
    let sketch = sketch?;
    if let Some(counts) = sketch.ndv_counts() {
        return Some(encode_sampled(sketch, counts));
    }
    Some(marshal_fm_sketch_proto(&fm_sketch_to_proto(Some(sketch))))
}

/// tipb `FMSketch.Marshal`.
fn marshal_fm_sketch_proto(proto: &FmSketchProto) -> Vec<u8> {
    let mut output = Vec::new();
    // Current generated tipb marks Mask non-nullable and always writes it.
    output.push(0x08);
    encode_varint(proto.mask, &mut output);
    for hash in &proto.hashset {
        output.push(0x10);
        encode_varint(*hash, &mut output);
    }
    for hash in &proto.multi_hashset {
        output.push(0x18);
        encode_varint(*hash, &mut output);
    }
    output
}

/// Go `encodeSampled` (6e7213df1bb): the marker, the version, then a
/// `RowSampleCollector` with the counts and the one sketch.
fn encode_sampled(sketch: &FmSketch, counts: NdvCounts) -> Vec<u8> {
    let mut output = vec![SAMPLED_FM_SKETCH_MARKER, SAMPLED_FM_SKETCH_VERSION];
    // null_counts = 2, count = 3, fm_sketch = 4, ndv_sample_count = 8.
    output.push(0x10);
    encode_varint(counts.nulls as u64, &mut output);
    output.push(0x18);
    encode_varint(counts.rows as u64, &mut output);
    let nested = marshal_fm_sketch_proto(&fm_sketch_to_proto(Some(sketch)));
    output.push(0x22);
    encode_varint(nested.len() as u64, &mut output);
    output.extend_from_slice(&nested);
    output.push(0x40);
    encode_varint(counts.samples as u64, &mut output);
    output
}

/// Reads a repeated varint field, packed or not.
fn read_repeated_varint(
    wire: u64,
    input: &[u8],
    cursor: &mut usize,
    out: &mut Vec<u64>,
) -> Result<(), FmSketchCodecError> {
    match wire {
        0 => out.push(read_varint(input, cursor)?),
        2 => {
            let length = usize::try_from(read_varint(input, cursor)?)
                .map_err(|_| FmSketchCodecError::VarintOverflow)?;
            let end = cursor
                .checked_add(length)
                .filter(|end| *end <= input.len())
                .ok_or(FmSketchCodecError::Truncated)?;
            while *cursor < end {
                out.push(read_varint(&input[..end], cursor)?);
            }
        }
        _ => return Err(FmSketchCodecError::InvalidWireType),
    }
    Ok(())
}

/// tipb `FMSketch.Unmarshal`.
fn unmarshal_fm_sketch_proto(data: &[u8]) -> Result<FmSketchProto, FmSketchCodecError> {
    let mut cursor = 0;
    let mut proto = FmSketchProto::default();
    while cursor < data.len() {
        let tag = read_varint(data, &mut cursor)?;
        let field_number = tag >> 3;
        let wire = tag & 7;
        if field_number == 0 || i32::try_from(field_number).is_err() {
            return Err(FmSketchCodecError::InvalidWireType);
        }
        match field_number {
            1 if wire == 0 => proto.mask = read_varint(data, &mut cursor)?,
            1 => return Err(FmSketchCodecError::InvalidWireType),
            2 => read_repeated_varint(wire, data, &mut cursor, &mut proto.hashset)?,
            3 => read_repeated_varint(wire, data, &mut cursor, &mut proto.multi_hashset)?,
            _ => skip_field(field_number, wire, data, &mut cursor)?,
        }
    }
    Ok(proto)
}

/// Go `decodeSampledFMSketch`.
fn decode_sampled_fm_sketch(data: &[u8]) -> Result<FmSketch, FmSketchCodecError> {
    if data.len() < SAMPLED_FM_SKETCH_HEADER_SIZE || data[1] != SAMPLED_FM_SKETCH_VERSION {
        return Err(FmSketchCodecError::UnsupportedSampledFormat);
    }
    let data = &data[SAMPLED_FM_SKETCH_HEADER_SIZE..];
    let (mut cursor, mut count, mut samples) = (0, 0_i64, None);
    let (mut null_counts, mut sketches) = (Vec::new(), Vec::new());
    while cursor < data.len() {
        let tag = read_varint(data, &mut cursor)?;
        let field_number = tag >> 3;
        let wire = tag & 7;
        if field_number == 0 || i32::try_from(field_number).is_err() {
            return Err(FmSketchCodecError::InvalidWireType);
        }
        match (field_number, wire) {
            (2, _) => read_repeated_varint(wire, data, &mut cursor, &mut null_counts)?,
            (3, 0) => count = read_varint(data, &mut cursor)? as i64,
            (4, 2) => {
                let length = usize::try_from(read_varint(data, &mut cursor)?)
                    .map_err(|_| FmSketchCodecError::VarintOverflow)?;
                let end = cursor
                    .checked_add(length)
                    .filter(|end| *end <= data.len())
                    .ok_or(FmSketchCodecError::Truncated)?;
                sketches.push(unmarshal_fm_sketch_proto(&data[cursor..end])?);
                cursor = end;
            }
            (8, 0) => samples = Some(read_varint(data, &mut cursor)? as i64),
            (3 | 4 | 8, _) => return Err(FmSketchCodecError::InvalidWireType),
            _ => skip_field(field_number, wire, data, &mut cursor)?,
        }
    }
    // Protobuf decoding can succeed with missing fields. This envelope
    // requires exactly one sketch and its sample and NULL counts.
    let (Some(samples), [sketch], [nulls]) = (samples, sketches.as_slice(), null_counts.as_slice())
    else {
        return Err(FmSketchCodecError::InvalidSampledPayload);
    };
    Ok(FmSketch::new_sampled(
        sketch.mask,
        &sketch.hashset,
        &sketch.multi_hashset,
        NdvCounts {
            rows: count,
            samples,
            nulls: *nulls as i64,
        },
    ))
}

pub fn decode_fm_sketch(data: Option<&[u8]>) -> Result<Option<FmSketch>, FmSketchCodecError> {
    let Some(data) = data else {
        return Ok(None);
    };
    // Sampled sketches start with zero, an invalid protobuf tag.
    if data.first() == Some(&SAMPLED_FM_SKETCH_MARKER) {
        return decode_sampled_fm_sketch(data).map(Some);
    }
    let mut cursor = 0;
    let mut proto = FmSketchProto::default();
    while cursor < data.len() {
        let tag = read_varint(data, &mut cursor)?;
        let field_number = tag >> 3;
        let wire = tag & 7;
        if field_number == 0 || i32::try_from(field_number).is_err() {
            return Err(FmSketchCodecError::InvalidWireType);
        }
        match field_number {
            1 if wire == 0 => proto.mask = read_varint(data, &mut cursor)?,
            1 => return Err(FmSketchCodecError::InvalidWireType),
            2 if wire == 0 => proto.hashset.push(read_varint(data, &mut cursor)?),
            2 if wire == 2 => {
                let length = usize::try_from(read_varint(data, &mut cursor)?)
                    .map_err(|_| FmSketchCodecError::VarintOverflow)?;
                let end = cursor
                    .checked_add(length)
                    .filter(|end| *end <= data.len())
                    .ok_or(FmSketchCodecError::Truncated)?;
                while cursor < end {
                    proto.hashset.push(read_varint(&data[..end], &mut cursor)?);
                }
            }
            2 => return Err(FmSketchCodecError::InvalidWireType),
            _ => skip_field(field_number, wire, data, &mut cursor)?,
        }
    }
    Ok(Some(FmSketch::from_raw_parts(
        proto.mask,
        MAX_SKETCH_SIZE,
        proto.hashset,
    )))
}
