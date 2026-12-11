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

//! Binary prepared-statement parameter splitting.
//!
//! Ported from Go `parseBinaryParams` (`pkg/server/conn_stmt_params.go`), which
//! is a *length splitter*: for each parameter it derives a byte length from the
//! declared type, slices that many raw bytes out of the `COM_STMT_EXECUTE`
//! value buffer, and tags them with the type / unsigned / NULL flags. It does
//! NOT interpret the bytes into a typed value — that is a separate downstream
//! step (Go `expression.ExecBinaryParam`), so this port needs no temporal or
//! decimal parser. Typed interpretation remains a downstream step, matching
//! Go's `expression.ExecBinaryParam` boundary.

use std::borrow::Cow;

use tidb_param::BinaryParam;
use tidb_server_internal_util::parse_length_encoded_int;

use tidb_charset::find_encoding_take_utf8_as_noop;
use tidb_charset::Encoding;
use tidb_charset::TransformOp;
use tidb_errno::errcode;

use tidb_format_textrow::TYPE_DATE;
use tidb_format_textrow::TYPE_DATETIME;
use tidb_format_textrow::TYPE_DOUBLE;
use tidb_format_textrow::TYPE_DURATION;
use tidb_format_textrow::TYPE_FLOAT;
use tidb_format_textrow::TYPE_GEOMETRY;
use tidb_format_textrow::TYPE_INT24;
use tidb_format_textrow::TYPE_LONG;
use tidb_format_textrow::TYPE_LONGLONG;
use tidb_format_textrow::TYPE_NEW_DECIMAL;
use tidb_format_textrow::TYPE_SHORT;
use tidb_format_textrow::TYPE_TIMESTAMP;
use tidb_format_textrow::TYPE_TINY;
use tidb_format_textrow::TYPE_YEAR;
use tidb_server_internal_column::TYPE_BIT;
use tidb_server_internal_column::TYPE_BLOB;
use tidb_server_internal_column::TYPE_ENUM;
use tidb_server_internal_column::TYPE_LONG_BLOB;
use tidb_server_internal_column::TYPE_MEDIUM_BLOB;
use tidb_server_internal_column::TYPE_SET;
use tidb_server_internal_column::TYPE_STRING;
use tidb_server_internal_column::TYPE_TINY_BLOB;
use tidb_server_internal_column::TYPE_VARCHAR;
use tidb_server_internal_column::TYPE_VAR_STRING;

/// MySQL `TypeNull` — a NULL parameter that carries no value bytes.
pub const TYPE_NULL: u8 = 6;
/// MySQL `TypeUnspecified` — decoded like a length-encoded string parameter.
pub const TYPE_UNSPECIFIED: u8 = 0;

/// The MySQL binary-protocol unsigned flag bit in a parameter's type pair.
const UNSIGNED_FLAG: u8 = 0x80;

/// A rejection from [`parse_binary_params`], mirroring Go's two error returns.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BinaryParamError {
    /// `mysql.ErrMalformPacket`: truncated header, missing length byte, a
    /// length-encoded integer that runs off the end, or a value length larger
    /// than the remaining buffer.
    MalformedPacket,
    /// `errUnknownFieldType`: a declared type this splitter does not model.
    UnknownFieldType {
        /// The unrecognized MySQL field-type code.
        type_code: u8,
    },
}

impl BinaryParamError {
    /// Returns the TiDB errno owned by this package error, when it has one.
    ///
    /// A malformed packet is a plain Go error and reaches the wire as the
    /// generic 1105 boundary. `ErrUnknownFieldType` is a `dbterror` identity
    /// owned by `pkg/param`, so callers must preserve its dedicated errno.
    #[must_use]
    pub const fn mysql_error_code(self) -> Option<u16> {
        match self {
            Self::MalformedPacket => None,
            Self::UnknownFieldType { .. } => Some(errcode::ErrUnknownFieldType),
        }
    }
}

impl std::fmt::Display for BinaryParamError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MalformedPacket => formatter.write_str(tidb_mysql::errors::ERR_MALFORM_PACKET),
            Self::UnknownFieldType { type_code } => {
                write!(formatter, "stmt unknown field type {type_code}")
            }
        }
    }
}

impl std::error::Error for BinaryParamError {}

/// Slices `length` value bytes starting at `pos`, mirroring Go
/// `takeBinaryParamValue`. Rejects a start past the end or a length larger than
/// the remaining buffer — the same guard that keeps an overflowing
/// length-encoded integer (for example `1 << 63`) from slicing out of bounds.
fn take_binary_param_value(
    param_values: &[u8],
    pos: usize,
    length: u64,
) -> Result<(&[u8], usize), BinaryParamError> {
    if pos > param_values.len() {
        return Err(BinaryParamError::MalformedPacket);
    }
    let remaining = (param_values.len() - pos) as u64;
    if length > remaining {
        return Err(BinaryParamError::MalformedPacket);
    }
    // `length <= remaining <= usize::MAX` here, so the cast cannot truncate.
    let end = pos + length as usize;
    Ok((&param_values[pos..end], end))
}

/// Splits a `COM_STMT_EXECUTE` value buffer into `param_count` raw parameters.
///
/// Ported whole from Go `parseBinaryParams`. For each parameter it, in order:
/// (1) honors a `COM_STMT_SEND_LONG_DATA` bound value (treated as BLOB, or the
/// declared TEXT/BLOB type); (2) applies the NULL bitmap, emitting a
/// `TYPE_NULL` parameter; (3) derives the value length from the declared type —
/// fixed widths for the integer/float family, one leading length byte for the
/// temporal family, and a length-encoded integer for the decimal/blob and
/// string families; (4) slices that many raw bytes.
///
/// `bound_params[i]` is the value delivered earlier via `COM_STMT_SEND_LONG_DATA`
/// for parameter `i`, or `None`. `param_types` is the two-bytes-per-parameter
/// `[type, flags]` vector; `null_bitmap` is the `COM_STMT_EXECUTE` NULL bitmap.
///
/// `input_charset` is the connection's client charset, applied to the string
/// group exactly as Go's `util.InputDecoder` is (see `decode_string_input`):
/// for `utf8mb4`/`utf8` it is the identity, and for a legacy charset such as
/// `gbk` the parameter's bytes are decoded to UTF-8 here, before any value
/// reaches the expression layer.
pub fn parse_binary_params(
    param_count: usize,
    bound_params: &[Option<&[u8]>],
    null_bitmap: &[u8],
    param_types: &[u8],
    param_values: &[u8],
    input_charset: &str,
) -> Result<Vec<BinaryParam>, BinaryParamError> {
    split_binary_params(
        param_count,
        bound_params.iter().map(|bound| bound.map(Cow::Borrowed)),
        null_bitmap,
        param_types,
        param_values,
        input_charset,
        Cow::into_owned,
    )
}

/// Splits parameters while borrowing values that need no charset conversion.
pub fn parse_binary_params_refs<'a>(
    param_count: usize,
    bound_params: &[Option<&'a [u8]>],
    null_bitmap: &[u8],
    param_types: &[u8],
    param_values: &'a [u8],
    input_charset: &str,
) -> Result<Vec<BinaryParam<Cow<'a, [u8]>>>, BinaryParamError> {
    split_binary_params(
        param_count,
        bound_params.iter().map(|bound| bound.map(Cow::Borrowed)),
        null_bitmap,
        param_types,
        param_values,
        input_charset,
        std::convert::identity,
    )
}

pub(crate) fn split_binary_params<'a, B>(
    param_count: usize,
    mut bound_params: impl Iterator<Item = Option<Cow<'a, [u8]>>>,
    null_bitmap: &[u8],
    param_types: &[u8],
    param_values: &'a [u8],
    input_charset: &str,
    materialize: impl Fn(Cow<'a, [u8]>) -> B,
) -> Result<Vec<BinaryParam<B>>, BinaryParamError> {
    let mut params = Vec::with_capacity(param_count);
    let mut pos = 0usize;
    let encoding = if input_charset.is_empty()
        || input_charset.eq_ignore_ascii_case("utf8mb4")
        || input_charset.eq_ignore_ascii_case("utf8")
        || input_charset.eq_ignore_ascii_case("utf8mb3")
        || input_charset.eq_ignore_ascii_case("binary")
    {
        Encoding::Binary
    } else {
        find_encoding_take_utf8_as_noop(input_charset)
    };

    for i in 0..param_count {
        // 1. A value already delivered via COM_STMT_SEND_LONG_DATA is used
        //    directly. It defaults to BLOB, refined to the declared TEXT/BLOB
        //    type when the paramTypes vector carries one.
        if let Some(mut val) = bound_params.next().flatten() {
            let mut tp = TYPE_BLOB;
            if (i << 1) + 1 < param_types.len() {
                let declared = param_types[i << 1];
                match declared {
                    TYPE_VARCHAR | TYPE_VAR_STRING | TYPE_STRING | TYPE_BIT => {
                        tp = declared;
                        val = decode_string_input(val, encoding);
                    }
                    TYPE_BLOB | TYPE_TINY_BLOB | TYPE_MEDIUM_BLOB | TYPE_LONG_BLOB => {
                        tp = declared;
                    }
                    _ => {}
                }
            }
            params.push(BinaryParam {
                tp,
                is_unsigned: false,
                is_null: false,
                val: materialize(val),
            });
            continue;
        }

        // 2. The NULL bitmap marks absent arguments. Checked after the bound
        //    check because some clients set the bit even for SEND_LONG_DATA.
        let bitmap_byte = null_bitmap
            .get(i >> 3)
            .copied()
            .ok_or(BinaryParamError::MalformedPacket)?;
        if bitmap_byte & (1 << (i % 8)) != 0 {
            params.push(BinaryParam {
                tp: TYPE_NULL,
                is_unsigned: false,
                is_null: false,
                val: materialize(Cow::Borrowed(&[])),
            });
            continue;
        }

        if (i << 1) + 1 >= param_types.len() {
            return Err(BinaryParamError::MalformedPacket);
        }
        let tp = param_types[i << 1];
        let is_unsigned = param_types[(i << 1) + 1] & UNSIGNED_FLAG != 0;

        let mut is_null = false;
        let mut decode_with_decoder = false;
        let length: u64 = match tp {
            TYPE_NULL => {
                is_null = true;
                0
            }
            TYPE_TINY => 1,
            TYPE_SHORT | TYPE_YEAR => 2,
            TYPE_INT24 | TYPE_LONG | TYPE_FLOAT => 4,
            TYPE_LONGLONG | TYPE_DOUBLE => 8,
            TYPE_DATE | TYPE_TIMESTAMP | TYPE_DATETIME | TYPE_DURATION => {
                // A temporal value is prefixed by one byte giving its length.
                let byte = param_values
                    .get(pos)
                    .copied()
                    .ok_or(BinaryParamError::MalformedPacket)?;
                pos += 1;
                u64::from(byte)
            }
            TYPE_NEW_DECIMAL | TYPE_BLOB | TYPE_TINY_BLOB | TYPE_MEDIUM_BLOB | TYPE_LONG_BLOB => {
                let tail = param_values
                    .get(pos..)
                    .ok_or(BinaryParamError::MalformedPacket)?;
                let (length, null, consumed) =
                    parse_length_encoded_int(tail).ok_or(BinaryParamError::MalformedPacket)?;
                is_null = null;
                pos += consumed;
                length
            }
            TYPE_UNSPECIFIED | TYPE_VARCHAR | TYPE_VAR_STRING | TYPE_STRING | TYPE_ENUM
            | TYPE_SET | TYPE_GEOMETRY | TYPE_BIT => {
                let tail = param_values
                    .get(pos..)
                    .ok_or(BinaryParamError::MalformedPacket)?;
                let (length, null, consumed) =
                    parse_length_encoded_int(tail).ok_or(BinaryParamError::MalformedPacket)?;
                is_null = null;
                pos += consumed;
                decode_with_decoder = true;
                length
            }
            _ => return Err(BinaryParamError::UnknownFieldType { type_code: tp }),
        };

        let (raw, next_pos) = take_binary_param_value(param_values, pos, length)?;
        let raw = Cow::Borrowed(raw);
        let val = if decode_with_decoder {
            decode_string_input(raw, encoding)
        } else {
            raw
        };
        params.push(BinaryParam {
            tp,
            is_unsigned,
            is_null,
            val: materialize(val),
        });
        pos = next_pos;
    }

    Ok(params)
}

/// Applies the string group's `InputDecoder`: source
/// `util.NewInputDecoder(chs).DecodeInput`, which is
/// `FindEncodingTakeUTF8AsNoop(chs)` transformed with `OpDecode`, keeping the
/// original bytes when the transform reports an error.
///
/// UTF-8 preserves the original buffer. Legacy charsets such as GBK may need
/// to allocate converted bytes. Decode errors retain the source bytes.
#[inline]
fn decode_string_input(val: Cow<'_, [u8]>, encoding: Encoding) -> Cow<'_, [u8]> {
    if matches!(encoding, Encoding::Binary) {
        return val;
    }
    match encoding.transform_cow(&val, TransformOp::DECODE) {
        (Cow::Owned(bytes), None) => Cow::Owned(bytes),
        _ => val,
    }
}
