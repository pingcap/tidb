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

use std::fmt;

/// A malformed or unsupported TiDB codec value.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum CodecError {
    /// More bytes are required to decode the declared value.
    InsufficientBytes,
    /// Go `DecodeCompactBytes`: the value is shorter than its length prefix.
    InsufficientCompactBytes(i64),
    /// The datum's flag byte is not one Go's codec knows.
    InvalidKeyFlag(u8),
    /// Go `DecodeAsFloat32`: the datum's flag is not the float flag.
    InvalidFloat32Flag(u8),
    /// Go `peek`: the first datum is longer than the input.
    InvalidKeyLength {
        /// The datum's encoded length.
        expected: usize,
        /// The input's length.
        actual: usize,
    },
    /// The marker byte of this encoded group is out of range.
    InvalidMarkerByte([u8; 9]),
    /// The padding of this last encoded group is not the padding byte.
    InvalidPaddingByte([u8; 9]),
    /// The input cannot be a canonical encoding for the requested type. The
    /// text is the message: Go's where Go has one.
    InvalidEncoding(&'static str),
    /// Timestamp timezone conversion failed. Keep the original wall-clock
    /// fields so statement callers can report Go's exact diagnostic.
    InvalidMysqlTimestamp(tidb_datatype::Time),
    /// The datum kind is not part of the dependency-closed codec domain.
    UnsupportedDatum(&'static str),
    /// An exact decimal is outside TiDB DECIMAL's production bounds.
    DecimalOutOfRange,
    /// Fractional digits were discarded to fit the requested schema scale.
    DecimalTruncated,
    /// Integer digits do not fit the requested schema precision and scale.
    DecimalOverflow,
    /// Go `SerializeKeys`: a join key column of this type code has no
    /// serialized form.
    UnsupportedJoinKeyType(u8),
    /// Go `EncodeHashChunkRowIdx`: a cell of this column type has no encoding.
    UnsupportedEncodeType(u8),
    /// The value tag needs a typed codec that has not crossed this boundary.
    UnsupportedValueTag(u8),
}

impl fmt::Display for CodecError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InsufficientBytes => formatter.write_str("insufficient bytes to decode value"),
            Self::InsufficientCompactBytes(length) => {
                write!(formatter, "insufficient bytes to decode value, expected length: {length}")
            }
            Self::InvalidKeyFlag(flag) => write!(formatter, "invalid encoded key flag {flag}"),
            Self::InvalidFloat32Flag(flag) => {
                write!(formatter, "invalid encoded key flag {flag} for DecodeAsFloat32")
            }
            Self::InvalidKeyLength { expected, actual } => {
                write!(formatter, "invalid encoded key, expected length: {expected}, actual length: {actual}")
            }
            Self::InvalidMarkerByte(group) => {
                write!(formatter, "invalid marker byte, group bytes {}", tidb_go_strconv::quote_bytes(group))
            }
            Self::InvalidPaddingByte(group) => {
                write!(formatter, "invalid padding byte, group bytes {}", tidb_go_strconv::quote_bytes(group))
            }
            Self::InvalidEncoding(message) => formatter.write_str(message),
            Self::InvalidMysqlTimestamp(_) => {
                formatter.write_str("invalid MySQL timestamp")
            }
            Self::UnsupportedDatum(kind) => write!(formatter, "unsupported datum kind: {kind}"),
            Self::DecimalOutOfRange => {
                formatter.write_str("decimal precision or scale is out of range")
            }
            Self::DecimalTruncated => {
                formatter.write_str("decimal fractional digits were truncated")
            }
            Self::DecimalOverflow => formatter.write_str("decimal integer digits overflow"),
            Self::UnsupportedJoinKeyType(code) => {
                write!(formatter, "unsupport column type for pre-alloc {code}")
            }
            Self::UnsupportedEncodeType(code) => {
                write!(formatter, "unsupport column type for encode {code}")
            }
            Self::UnsupportedValueTag(flag) => {
                write!(formatter, "unsupported encoded value tag {flag}")
            }
        }
    }
}

impl std::error::Error for CodecError {}
