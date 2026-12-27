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

use tidb_datatype::CollationCollator;
use crate::bytes::{encode_bytes, peek_bytes_len};
use crate::decimal::{decode_decimal, encode_decimal, peek_decimal_len};
use crate::float::{decode_float, encode_float};
use crate::number::{
    decode_int, decode_uint, decode_uvarint, decode_varint, encode_int, encode_uint,
    encode_uvarint, encode_varint,
};
use crate::CodecError;
use chrono::{TimeZone, Utc};
use std::borrow::{Borrow, Cow};
use std::fmt;
use tidb_datatype::{
    deserialize_vector_float32, peek_vector_float32, BinaryJSON, BinaryLiteralIntOutcome, Datum,
    FieldTypeCode, MySqlDuration, StringDatum, TimeType,
};

/// TiDB's SQL NULL tag.
pub const NIL_FLAG: u8 = 0;
/// TiDB's mem-comparable byte-string tag.
pub const BYTES_FLAG: u8 = 1;
/// TiDB's compact length-prefixed byte-string tag.
pub const COMPACT_BYTES_FLAG: u8 = 2;
/// TiDB's fixed mem-comparable signed-integer tag.
pub const INT_FLAG: u8 = 3;
/// TiDB's fixed mem-comparable unsigned-integer tag.
pub const UINT_FLAG: u8 = 4;
/// TiDB's fixed mem-comparable floating-point tag.
pub const FLOAT_FLAG: u8 = 5;
/// TiDB's packed mem-comparable decimal tag.
pub const DECIMAL_FLAG: u8 = 6;
/// TiDB's signed duration tag.
pub const DURATION_FLAG: u8 = 7;
/// TiDB's compact signed-integer tag.
pub const VARINT_FLAG: u8 = 8;
/// TiDB's compact unsigned-integer tag.
pub const UVARINT_FLAG: u8 = 9;
/// TiDB's binary JSON tag.
pub const JSON_FLAG: u8 = 10;
/// TiDB's vector-float32 tag.
pub const VECTOR_FLOAT32_FLAG: u8 = 20;
/// TiDB's maximum range-bound sentinel tag.
pub const MAX_FLAG: u8 = 250;
/// `PrefixNext(MAX_FLAG)`, accepted by Go `DecodeRange` as `MaxValue`.
const PREFIX_NEXT_MAX_FLAG: u8 = MAX_FLAG + 1;

/// A `DecodeRange` failure together with the values and undecoded suffix that
/// Go returns alongside the error.
#[derive(Debug, Clone, PartialEq)]
pub struct DecodeRangeError<'a> {
    /// Values decoded before the failing value or terminal flag.
    pub values: Vec<Datum>,
    /// Input beginning at the value or terminal flag that could not decode.
    pub remainder: &'a [u8],
    /// The underlying malformed-encoding error.
    pub error: CodecError,
}

impl fmt::Display for DecodeRangeError<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(formatter)
    }
}

impl std::error::Error for DecodeRangeError<'_> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// A key encoder with an immutable collation-compatibility mode.
///
/// This is the Rust equivalent of Go codec's `Encoder`. Keeping the mode in
/// the value avoids the process-global switch while still letting a server
/// loaded from an old cluster encode legacy raw string keys exactly.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Encoder {
    use_new_collation: bool,
}

impl Encoder {
    /// Creates an encoder for the cluster's persisted new-collation setting.
    pub const fn new(use_new_collation: bool) -> Self {
        Self { use_new_collation }
    }

    /// Returns the fixed collation mode used by this encoder.
    pub const fn use_new_collation(self) -> bool {
        self.use_new_collation
    }

    /// Encodes the dependency-closed `tidb-datatype` scalar domain as a TiDB key.
    pub fn encode_key(self, values: &[Datum]) -> Result<Vec<u8>, CodecError> {
        self.encode_key_in_timezone(&Utc, values)
    }

    /// Source `EncodeKey` with the session time zone used for timestamps.
    pub fn encode_key_in_timezone<TZ: TimeZone + 'static>(
        self,
        timezone: &TZ,
        values: &[Datum],
    ) -> Result<Vec<u8>, CodecError> {
        let mut output = Vec::with_capacity(pre_realloc_size(values, true).unwrap_or(0));
        self.append_key_in_timezone(timezone, &mut output, values)?;
        Ok(output)
    }

    /// Appends to a caller-owned key buffer, matching Go `Encoder.EncodeKey`.
    /// On error the buffer can contain an encoded prefix, as in Go.
    pub fn append_key_in_timezone<TZ: TimeZone + 'static>(
        self,
        timezone: &TZ,
        output: &mut Vec<u8>,
        values: &[Datum],
    ) -> Result<(), CodecError> {
        self.append_key_refs_in_timezone(timezone, output, values.iter())
    }

    /// Appends a sequence of borrowed datums in key order.
    pub fn append_key_refs_in_timezone<'a, TZ: TimeZone + 'static>(
        self,
        timezone: &TZ,
        output: &mut Vec<u8>,
        values: impl Clone + Iterator<Item = &'a Datum>,
    ) -> Result<(), CodecError> {
        if let Some(size) = pre_realloc_size_for_refs(values.clone(), true) {
            output.reserve(size);
        }
        for value in values {
            match value {
                Datum::Null => output.push(NIL_FLAG),
                Datum::MinNotNull => output.push(BYTES_FLAG),
                Datum::MaxValue => output.push(MAX_FLAG),
                Datum::Int(value) => {
                    output.push(INT_FLAG);
                    encode_int(output, *value);
                }
                Datum::UInt(value) => {
                    output.push(UINT_FLAG);
                    encode_uint(output, *value);
                }
                Datum::Decimal(value) => {
                    output.push(DECIMAL_FLAG);
                    encode_decimal(output, value)?;
                }
                Datum::Real(value) => {
                    output.push(FLOAT_FLAG);
                    encode_float(output, *value);
                }
                Datum::Float32(value) => {
                    output.push(FLOAT_FLAG);
                    encode_float(output, *value);
                }
                Datum::String(value) => {
                    output.push(BYTES_FLAG);
                    encode_bytes(output, &self.string_key(value));
                }
                Datum::Bytes(value) => {
                    output.push(BYTES_FLAG);
                    encode_bytes(output, value);
                }
                Datum::BinaryLiteral(value) | Datum::Bit(value) => {
                    output.push(UINT_FLAG);
                    encode_uint(output, binary_literal_uint(value)?);
                }
                Datum::Duration(value) => {
                    output.push(DURATION_FLAG);
                    encode_int(output, value.nanoseconds());
                }
                Datum::Enum(value, _) => {
                    output.push(UINT_FLAG);
                    encode_uint(output, value.value());
                }
                Datum::Set(value, _) => {
                    output.push(UINT_FLAG);
                    encode_uint(output, value.value());
                }
                Datum::Time(value) => {
                    output.push(UINT_FLAG);
                    crate::package::encode_mysql_time(timezone, *value, None, output)?;
                }
                Datum::Json(value) => {
                    output.push(JSON_FLAG);
                    value.append_encoded_to(output);
                }
                Datum::VectorFloat32(value) => {
                    output.push(VECTOR_FLOAT32_FLAG);
                    value.serialize_to(output);
                }
                Datum::Raw(_) => {
                    return Err(CodecError::InvalidEncoding("unsupported raw datum"));
                }
            }
        }
        Ok(())
    }

    fn string_key(self, value: &StringDatum) -> Cow<'_, [u8]> {
        if self.use_new_collation {
            value.collation().immutable_key(value.bytes())
        } else {
            Cow::Borrowed(value.bytes())
        }
    }
}

pub(crate) fn binary_literal_uint(literal: &tidb_datatype::BinaryLiteral) -> Result<u64, CodecError> {
    match literal.to_int() {
        BinaryLiteralIntOutcome::Exact(value) => Ok(value),
        BinaryLiteralIntOutcome::Truncated { .. } => {
            Err(CodecError::InvalidEncoding("binary literal exceeds uint64"))
        }
    }
}

/// Encodes a key with TiDB's default new-collation mode.
///
/// Servers opening a cluster whose persisted setting disables new collations
/// must construct [`Encoder::new(false)`] instead.
pub fn encode_key(values: &[Datum]) -> Result<Vec<u8>, CodecError> {
    Encoder::new(tidb_datatype::new_collation_enabled()).encode_key(values)
}

/// Go `preRealloc`: the buffer growth one `encode` needs, reserved up front
/// so a key is not grown once per datum. A vector, which Go sizes by its
/// serialized length, answers `None` here, as do the kinds Go's `default`
/// arm leaves the buffer as it is for.
pub fn pre_realloc_size(values: &[Datum], comparable: bool) -> Option<usize> {
    pre_realloc_size_for_refs(values.iter(), comparable)
}

/// Computes the same allocation hint for a sequence of borrowed datums.
pub fn pre_realloc_size_for_refs<'a>(
    values: impl Iterator<Item = &'a Datum>,
    comparable: bool,
) -> Option<usize> {
    const ENC_GROUP_SIZE: usize = 8;
    const MAX_VARINT_LEN64: usize = 10;
    let size_int = if comparable { 9 } else { 1 + MAX_VARINT_LEN64 };
    let size_bytes = |len: usize| {
        if comparable {
            1 + (len / ENC_GROUP_SIZE + 1) * (ENC_GROUP_SIZE + 1)
        } else {
            1 + MAX_VARINT_LEN64 + len
        }
    };
    let mut size = 0;
    for value in values {
        size += match value {
            Datum::Int(_)
            | Datum::UInt(_)
            | Datum::Enum(..)
            | Datum::Set(..)
            | Datum::Bit(_)
            | Datum::BinaryLiteral(_) => size_int,
            Datum::String(value) => size_bytes(value.bytes().len()),
            Datum::Bytes(value) | Datum::Raw(value) => size_bytes(value.len()),
            Datum::Time(_) | Datum::Duration(_) | Datum::Float32(_) | Datum::Real(_) => 9,
            Datum::Null | Datum::MinNotNull | Datum::MaxValue => 1,
            Datum::Json(value) => 2 + value.value().len(),
            // Go `1 + types.MyDecimalStructSize`.
            Datum::Decimal(_) => 1 + 40,
            _ => return None,
        };
    }
    Some(size)
}

/// Encodes keys with the source session time-zone contract.
pub fn encode_key_in_timezone<TZ: TimeZone + 'static>(
    timezone: &TZ,
    values: &[Datum],
) -> Result<Vec<u8>, CodecError> {
    Encoder::new(tidb_datatype::new_collation_enabled()).encode_key_in_timezone(timezone, values)
}

/// Encodes values through Go `EncodeValue`'s compact, non-order-preserving form.
pub fn encode_value(values: &[Datum]) -> Result<Vec<u8>, CodecError> {
    encode_value_in_timezone(&Utc, values)
}

/// Encodes values with the source session time-zone contract.
pub fn encode_value_in_timezone<TZ: TimeZone + 'static>(
    timezone: &TZ,
    values: &[Datum],
) -> Result<Vec<u8>, CodecError> {
    let (output, result) = encode_value_in_timezone_with_error(timezone, values);
    result.map(|()| output)
}

/// Encodes one value into immutable bytes for storage in a shared request.
pub fn encode_value_as_bytes_in_timezone<TZ: TimeZone + 'static>(
    timezone: &TZ,
    value: &Datum,
) -> Result<::bytes::Bytes, CodecError> {
    let mut output = Vec::with_capacity(estimate_value_size(value).unwrap_or_default());
    append_value_in_timezone(timezone, &mut output, value)?;
    Ok(output.into())
}

/// Appends a single compact datum to a caller-owned buffer.
#[inline]
pub fn append_value_in_timezone<TZ: TimeZone + 'static>(
    timezone: &TZ,
    output: &mut Vec<u8>,
    value: &Datum,
) -> Result<(), CodecError> {
    append_value_iter(timezone, output, std::iter::once(value))
}

/// Go `EncodeValue`'s `(b, err)`: a decimal that does not fit its shape
/// still encodes (truncated) and the encoding goes on; the bytes come back
/// beside the error for the caller's statement context to judge
/// (`sc.HandleError`).
pub fn encode_value_in_timezone_with_error<TZ: TimeZone + 'static>(
    timezone: &TZ,
    values: &[Datum],
) -> (Vec<u8>, Result<(), CodecError>) {
    encode_value_refs_with_error(timezone, values)
}

/// Encodes values held in separate storage through the same compact codec.
pub fn encode_value_refs_in_timezone<TZ: TimeZone + 'static>(
    timezone: &TZ,
    values: &[impl Borrow<Datum>],
) -> Result<Vec<u8>, CodecError> {
    let (output, result) = encode_value_refs_with_error(timezone, values);
    result.map(|()| output)
}

/// Appends compact values to a caller-owned buffer, preserving partial bytes on error.
pub fn append_value_refs_in_timezone<TZ: TimeZone + 'static>(
    timezone: &TZ,
    output: &mut Vec<u8>,
    values: &[impl Borrow<Datum>],
) -> Result<(), CodecError> {
    let values = values.iter().map(Borrow::borrow);
    let size = pre_realloc_size_for_refs(values.clone(), false).unwrap_or(0);
    if output.capacity() - output.len() < size {
        output.reserve(size);
    }
    append_value_iter(timezone, output, values)
}

fn encode_value_refs_with_error<TZ: TimeZone + 'static>(
    timezone: &TZ,
    values: &[impl Borrow<Datum>],
) -> (Vec<u8>, Result<(), CodecError>) {
    let values = values.iter().map(Borrow::borrow);
    let mut output = Vec::with_capacity(pre_realloc_size_for_refs(values.clone(), false).unwrap_or(0));
    let err = append_value_iter(timezone, &mut output, values);
    (output, err)
}

fn append_value_iter<'a, TZ: TimeZone + 'static>(
    timezone: &TZ,
    output: &mut Vec<u8>,
    values: impl Iterator<Item = &'a Datum>,
) -> Result<(), CodecError> {
    let mut err = Ok(());
    for value in values {
        match value {
            Datum::Null => output.push(NIL_FLAG),
            Datum::MinNotNull => output.push(BYTES_FLAG),
            Datum::MaxValue => output.push(MAX_FLAG),
            Datum::Int(value) => {
                output.push(VARINT_FLAG);
                encode_varint(output, *value);
            }
            Datum::UInt(value) => {
                output.push(UVARINT_FLAG);
                encode_uvarint(output, *value);
            }
            Datum::Decimal(value) => {
                output.push(DECIMAL_FLAG);
                err = encode_decimal(output, value);
            }
            Datum::Real(value) | Datum::Float32(value) => {
                output.push(FLOAT_FLAG);
                encode_float(output, *value);
            }
            Datum::String(value) => {
                output.push(COMPACT_BYTES_FLAG);
                crate::encode_compact_bytes(output, value.bytes());
            }
            Datum::Bytes(value) => {
                output.push(COMPACT_BYTES_FLAG);
                crate::encode_compact_bytes(output, value);
            }
            Datum::BinaryLiteral(value) | Datum::Bit(value) => {
                output.push(UVARINT_FLAG);
                encode_uvarint(output, binary_literal_uint(value)?);
            }
            Datum::Duration(value) => {
                output.push(DURATION_FLAG);
                encode_int(output, value.nanoseconds());
            }
            Datum::Enum(value, _) => {
                output.push(UVARINT_FLAG);
                encode_uvarint(output, value.value());
            }
            Datum::Set(value, _) => {
                output.push(UVARINT_FLAG);
                encode_uvarint(output, value.value());
            }
            Datum::Time(value) => {
                output.push(UINT_FLAG);
                crate::package::encode_mysql_time(timezone, *value, None, output)?;
            }
            Datum::Json(value) => {
                output.push(JSON_FLAG);
                value.append_encoded_to(output);
            }
            Datum::VectorFloat32(value) => {
                output.push(VECTOR_FLOAT32_FLAG);
                value.serialize_to(output);
            }
            Datum::Raw(_) => return Err(CodecError::UnsupportedDatum("raw")),
        }
    }
    err
}

/// Returns the exact length of one `EncodeValue` datum.
#[inline]
pub fn estimate_value_size(value: &Datum) -> Result<usize, CodecError> {
    match value {
        Datum::Int(value) => Ok(crate::value_size_of_signed_int(*value)),
        Datum::UInt(value) => Ok(crate::value_size_of_unsigned_int(*value)),
        Datum::Real(_) | Datum::Float32(_) | Datum::Time(_) | Datum::Duration(_) => Ok(9),
        Datum::String(value) => {
            Ok(crate::value_size_of_signed_int(value.bytes().len() as i64) + value.bytes().len())
        }
        Datum::Bytes(value) => {
            Ok(crate::value_size_of_signed_int(value.len() as i64) + value.len())
        }
        Datum::Decimal(value) => {
            let (precision, scale) = value.storage_shape();
            Ok(1 + crate::decimal_encoded_len(value, precision, scale)?)
        }
        Datum::Enum(value, _) => Ok(crate::value_size_of_unsigned_int(value.value())),
        Datum::Set(value, _) => Ok(crate::value_size_of_unsigned_int(value.value())),
        Datum::BinaryLiteral(value) | Datum::Bit(value) => Ok(crate::value_size_of_unsigned_int(
            binary_literal_uint(value)?,
        )),
        Datum::Json(value) => Ok(2 + value.value().len()),
        Datum::VectorFloat32(value) => Ok(1 + value.serialized_size()),
        Datum::Null | Datum::MinNotNull | Datum::MaxValue => Ok(1),
        Datum::Raw(_) => Err(CodecError::UnsupportedDatum("raw")),
    }
}

/// Encodes one datum through Go's lossless `HashCode`.
pub fn hash_code(value: &Datum) -> Vec<u8> {
    let mut output = Vec::new();
    match value {
        Datum::Int(value) => {
            output.push(VARINT_FLAG);
            encode_varint(&mut output, *value);
        }
        Datum::UInt(value) => {
            output.push(UVARINT_FLAG);
            encode_uvarint(&mut output, *value);
        }
        Datum::Real(value) | Datum::Float32(value) => {
            output.push(FLOAT_FLAG);
            encode_float(&mut output, *value);
        }
        Datum::String(value) => {
            output.push(COMPACT_BYTES_FLAG);
            crate::encode_compact_bytes(&mut output, value.bytes());
        }
        Datum::Bytes(value) => {
            output.push(COMPACT_BYTES_FLAG);
            crate::encode_compact_bytes(&mut output, value);
        }
        Datum::Time(value) => {
            output.push(UINT_FLAG);
            output.push(UINT_FLAG);
            encode_uint(&mut output, value.core_time().raw());
        }
        Datum::Duration(value) => {
            output.push(DURATION_FLAG);
            encode_int(&mut output, value.nanoseconds());
        }
        Datum::Decimal(value) => {
            output.push(DECIMAL_FLAG);
            let text = value.storage_string().into_bytes();
            output.push(COMPACT_BYTES_FLAG);
            crate::encode_compact_bytes(&mut output, &text);
        }
        Datum::Enum(value, _) => {
            output.push(UVARINT_FLAG);
            encode_uvarint(&mut output, value.value());
        }
        Datum::Set(value, _) => {
            output.push(UVARINT_FLAG);
            encode_uvarint(&mut output, value.value());
        }
        Datum::BinaryLiteral(value) | Datum::Bit(value) => {
            output.push(COMPACT_BYTES_FLAG);
            crate::encode_compact_bytes(&mut output, value.as_bytes());
        }
        Datum::Json(value) => {
            output.reserve(2 + value.value().len());
            output.push(JSON_FLAG);
            value.append_encoded_to(&mut output);
        }
        Datum::VectorFloat32(value) => {
            output.push(VECTOR_FLOAT32_FLAG);
            value.serialize_to(&mut output);
        }
        Datum::Null => output.push(NIL_FLAG),
        Datum::MinNotNull => output.push(BYTES_FLAG),
        Datum::MaxValue => output.push(MAX_FLAG),
        Datum::Raw(_) => {}
    }
    output
}

/// Decodes every datum in one `EncodeKey` or `EncodeValue` stream.
pub fn decode(mut input: &[u8], expected_values: usize) -> Result<Vec<Datum>, CodecError> {
    if input.is_empty() {
        return Err(CodecError::InvalidEncoding("invalid encoded key"));
    }
    let mut values = Vec::with_capacity(expected_values);
    while !input.is_empty() {
        let (remain, value) = decode_one(input)?;
        values.push(value);
        input = remain;
    }
    Ok(values)
}

/// Decodes one datum produced by TiDB's key codec.
pub fn decode_one(input: &[u8]) -> Result<(&[u8], Datum), CodecError> {
    let (&flag, payload) = input
        .split_first()
        .ok_or(CodecError::InvalidEncoding("invalid encoded key"))?;
    match flag {
        NIL_FLAG => Ok((payload, Datum::Null)),
        INT_FLAG => decode_int(payload).map(|(remain, value)| (remain, Datum::new_int(value))),
        UINT_FLAG => decode_uint(payload).map(|(remain, value)| (remain, Datum::new_uint(value))),
        VARINT_FLAG => {
            decode_varint(payload).map(|(remain, value)| (remain, Datum::new_int(value)))
        }
        UVARINT_FLAG => {
            decode_uvarint(payload).map(|(remain, value)| (remain, Datum::new_uint(value)))
        }
        FLOAT_FLAG => decode_float(payload).map(|(remain, value)| (remain, Datum::new_real(value))),
        BYTES_FLAG => {
            crate::decode_bytes(payload).map(|(remain, value)| (remain, Datum::new_bytes_datum(value)))
        }
        COMPACT_BYTES_FLAG => crate::decode_compact_bytes(payload)
            .map(|(remain, value)| (remain, Datum::new_bytes_datum(value))),
        // Go `DecodeOne`'s `decimalFlag`: the datum keeps the encoded
        // precision and frac (`SetLength`/`SetFrac`).
        DECIMAL_FLAG => decode_decimal(payload).map(|(remain, value, precision, scale)| {
            (
                remain,
                Datum::new_decimal(
                    value.with_declared_shape(i64::from(precision), i64::from(scale)),
                ),
            )
        }),
        DURATION_FLAG => decode_int(payload).and_then(|(remain, value)| {
            MySqlDuration::from_nanoseconds(value, 6)
                .map(|value| (remain, Datum::new_duration(value)))
                .map_err(|_| CodecError::InvalidEncoding("invalid duration"))
        }),
        JSON_FLAG => {
            let length = crate::peek_json_len(payload)?;
            let encoded = payload.get(..length).ok_or(CodecError::InsufficientBytes)?;
            let (&type_code, value) = encoded.split_first().ok_or(CodecError::InsufficientBytes)?;
            let json = BinaryJSON::from_raw(type_code, value.to_vec())
                .map_err(|_| CodecError::InvalidEncoding("invalid binary JSON"))?;
            Ok((&payload[length..], Datum::new_json(json)))
        }
        VECTOR_FLOAT32_FLAG => {
            let (value, remain) = deserialize_vector_float32(payload)
                .map_err(|_| CodecError::InvalidEncoding("invalid vector float32"))?;
            Ok((remain, Datum::new_vector_float32(value)))
        }
        _ => Err(CodecError::InvalidKeyFlag(flag)),
    }
}

/// Decodes Go `codec.DecodeRange`.
///
/// Unlike [`decode_one`], `DecodeRange` reserves a final bare `BYTES_FLAG` as
/// `MinNotNull` and a final `MAX_FLAG` (or its `PrefixNext` byte) as
/// `MaxValue`. A non-final `BYTES_FLAG` still starts an ordinary encoded byte
/// payload, so the two APIs must remain distinct.
///
/// `field_types == None` is Go's nil `idxColumnTypes` path. Otherwise the
/// index types restore temporal values and MySQL `FLOAT` after key encoding
/// erased that schema information. `timezone` is observed only for non-zero
/// timestamps.
pub fn decode_range<'a>(
    input: &'a [u8],
    expected_values: usize,
    field_types: Option<&[FieldTypeCode]>,
    timezone: Option<&tidb_datatype::SessionTimeZone>,
) -> Result<(Vec<Datum>, &'a [u8]), DecodeRangeError<'a>> {
    decode_range_with(input, expected_values, |input, index| {
        let Some(field_types) = field_types else {
            return decode_one(input);
        };
        let field_type = field_types.get(index).ok_or(CodecError::InvalidEncoding(
            "invalid length of index's columns",
        ))?;
        match field_type {
            FieldTypeCode::Date => {
                crate::package::decode_as_date_time(input, TimeType::Date, timezone)
            }
            FieldTypeCode::Datetime => {
                crate::package::decode_as_date_time(input, TimeType::DateTime, timezone)
            }
            FieldTypeCode::Timestamp => {
                crate::package::decode_as_date_time(input, TimeType::Timestamp, timezone)
            }
            FieldTypeCode::Float => crate::package::decode_as_float32(input),
            _ => decode_one(input),
        }
    })
}

fn decode_range_with<'a, F>(
    mut input: &'a [u8],
    expected_values: usize,
    mut decode_value: F,
) -> Result<(Vec<Datum>, &'a [u8]), DecodeRangeError<'a>>
where
    F: FnMut(&'a [u8], usize) -> Result<(&'a [u8], Datum), CodecError>,
{
    if input.is_empty() {
        return Err(DecodeRangeError {
            values: Vec::new(),
            remainder: input,
            error: CodecError::InvalidEncoding("invalid encoded key: length of key is zero"),
        });
    }

    let mut values = Vec::with_capacity(expected_values);
    let mut index = 0;
    while input.len() > 1 {
        let (remain, value) = match decode_value(input, index) {
            Ok(decoded) => decoded,
            Err(error) => {
                return Err(DecodeRangeError {
                    values,
                    remainder: input,
                    error,
                })
            }
        };
        values.push(value);
        input = remain;
        index += 1;
    }

    if let Some(&flag) = input.first() {
        let value = match flag {
            NIL_FLAG => Datum::Null,
            BYTES_FLAG => Datum::min_not_null_datum(),
            MAX_FLAG | PREFIX_NEXT_MAX_FLAG => Datum::max_value(),
            _ => {
                return Err(DecodeRangeError {
                    values,
                    remainder: input,
                    error: CodecError::InvalidKeyFlag(flag),
                })
            }
        };
        values.push(value);
    }
    Ok((values, &[]))
}

/// Cuts the first complete encoded datum without decoding its payload.
pub fn cut_one(input: &[u8]) -> Result<(&[u8], &[u8]), CodecError> {
    let length = peek_one_len(input)?;
    Ok((&input[..length], &input[length..]))
}

/// Returns the encoded length of the first complete datum.
fn peek_one_len(input: &[u8]) -> Result<usize, CodecError> {
    let (&flag, payload) = input
        .split_first()
        .ok_or(CodecError::InvalidEncoding("invalid encoded key"))?;
    let payload_len = match flag {
        NIL_FLAG => 0,
        INT_FLAG | UINT_FLAG | FLOAT_FLAG | DURATION_FLAG => 8,
        BYTES_FLAG => peek_bytes_len(payload, false)?,
        COMPACT_BYTES_FLAG => {
            let (remain, _) = crate::decode_compact_bytes(payload)?;
            payload.len() - remain.len()
        }
        DECIMAL_FLAG => peek_decimal_len(payload)?,
        VARINT_FLAG | UVARINT_FLAG => peek_varint_len(payload)?,
        JSON_FLAG => crate::peek_json_len(payload)?,
        VECTOR_FLOAT32_FLAG => peek_vector_float32(payload)
            .map_err(|_| CodecError::InvalidEncoding("invalid vector float32"))?,
        _ => return Err(CodecError::InvalidKeyFlag(flag)),
    };
    let total = payload_len + 1;
    if total > input.len() {
        return Err(CodecError::InvalidKeyLength { expected: total, actual: input.len() });
    }
    Ok(total)
}

fn peek_varint_len(input: &[u8]) -> Result<usize, CodecError> {
    for (index, byte) in input.iter().copied().enumerate() {
        if index == 10 || (index == 9 && (2..0x80).contains(&byte)) {
            return Err(CodecError::InvalidEncoding("value larger than 64 bits"));
        }
        if byte < 0x80 {
            return Ok(index + 1);
        }
    }
    Ok(0)
}
