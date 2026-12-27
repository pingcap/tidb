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

//! MySQL binary prepared-statement packet framing.
//!
//! Packet splitting uses [`tidb_param::BinaryParam`] as the one raw parameter
//! authority. Typed values are derived only after that split, matching Go's
//! `parseBinaryParams` -> `expression.ExecBinaryParam` boundary.

use std::borrow::Cow;
use tidb_param::PreparedValue;
use tidb_server_internal_column::ColumnInfo;
use crate::resultset::ResultSetOptions;
use tidb_server_internal_column::TYPE_BIT;
use tidb_server_internal_column::TYPE_BLOB;
use tidb_format_textrow::TYPE_DATE;
use tidb_format_textrow::TYPE_DATETIME;
use tidb_format_textrow::TYPE_DOUBLE;
use tidb_format_textrow::TYPE_DURATION;
use tidb_server_internal_column::TYPE_ENUM;
use tidb_format_textrow::TYPE_FLOAT;
use tidb_format_textrow::TYPE_GEOMETRY;
use tidb_format_textrow::TYPE_INT24;
use tidb_format_textrow::TYPE_LONG;
use tidb_format_textrow::TYPE_LONGLONG;
use tidb_server_internal_column::TYPE_LONG_BLOB;
use tidb_server_internal_column::TYPE_MEDIUM_BLOB;
use tidb_format_textrow::TYPE_NEW_DECIMAL;
use tidb_server_internal_column::TYPE_SET;
use tidb_format_textrow::TYPE_SHORT;
use tidb_server_internal_column::TYPE_STRING;
use tidb_format_textrow::TYPE_TIMESTAMP;
use tidb_format_textrow::TYPE_TINY;
use tidb_server_internal_column::TYPE_TINY_BLOB;
use crate::binary_params::TYPE_UNSPECIFIED;
use tidb_server_internal_column::TYPE_VARCHAR;
use tidb_server_internal_column::TYPE_VAR_STRING;
use tidb_format_textrow::TYPE_YEAR;
use crate::resultset::append_eof_packet;

/// MySQL binary-protocol type tag for a signed or unsigned 64-bit integer.
pub const MYSQL_TYPE_LONGLONG: u8 = 0x08;

/// MySQL binary-protocol parameter flag bit that marks an integer unsigned.
pub const MYSQL_UNSIGNED_FLAG: u8 = 0x80;

/// One remembered two-byte parameter type from `COM_STMT_EXECUTE`.
///
/// Go retains the packet's raw type vector on the prepared statement. Only
/// the unsigned bit is observable while values are interpreted, so the Rust
/// representation keeps the type code and that bit without inventing a
/// parallel enum of wire families.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PreparedParameterType {
    type_code: u8,
    is_unsigned: bool,
}

impl PreparedParameterType {
    /// Creates one remembered parameter type.
    #[must_use]
    pub const fn new(type_code: u8, is_unsigned: bool) -> Self {
        Self {
            type_code,
            is_unsigned,
        }
    }

    /// Returns the MySQL field type code supplied by the client.
    #[must_use]
    pub const fn type_code(self) -> u8 {
        self.type_code
    }

    /// Returns whether the packet set MySQL's unsigned flag bit.
    #[must_use]
    pub const fn is_unsigned(self) -> bool {
        self.is_unsigned
    }

    const fn wire_flags(self) -> u8 {
        if self.is_unsigned {
            MYSQL_UNSIGNED_FLAG
        } else {
            0
        }
    }
}


/// Whether an execute packet supplied a new parameter type vector.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PreparedParameterTypes {
    /// The packet supplied these types, which the owning connection may retain
    /// for a later type-reuse execute.
    New(Vec<PreparedParameterType>),
    /// The packet explicitly reused the connection-owned prior type vector.
    Reuse,
}

/// A decoded bounded `COM_STMT_EXECUTE` payload.
#[derive(Clone, Debug, PartialEq)]
pub struct PreparedStatementExecute {
    /// The per-connection statement handle selected by the client.
    pub statement_id: u32,
    /// The cursor flags after rejecting the unsupported update/scroll modes.
    pub cursor_flags: u8,
    /// Whether the packet supplied a new type vector or reused the prior one.
    pub parameter_types: PreparedParameterTypes,
    /// Typed values decoded using the new or supplied prior type vector.
    pub values: Vec<PreparedValue>,
}

/// Packet framing or bounded-type failures for prepared statements.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PreparedStatementError {
    /// The payload ended before a required field could be read.
    Truncated {
        /// Name of the field that was incomplete.
        field: &'static str,
        /// Minimum bytes required for that field at its packet position.
        required: usize,
        /// Bytes available from that packet position.
        available: usize,
    },
    /// A field had an invalid bounded value.
    InvalidField {
        /// Name of the invalid field.
        field: &'static str,
        /// Invalid value.
        value: u8,
    },
    /// Go `mysql.ErrMalformPacket`: an execute payload too short for its
    /// header, NULL bitmap or type vector, or a temporal parameter
    /// `expression.ExecBinaryParam` cannot read. It is a plain uncoded error,
    /// so the wire answer is 1105 with Go's exact message.
    MalformPacket,
    /// A statement handle was zero, which this bounded server never allocates.
    ZeroStatementId,
    /// The packet's cursor flags ask for an update or a scrollable cursor.
    UnsupportedCursorFlag(u8),
    /// The package-level raw parameter splitter rejected the value section.
    BinaryParameter(crate::binary_params::BinaryParamError),
    /// The packet contained bytes after every declared value was decoded.
    TrailingBytes {
        /// Number of unexpected bytes.
        bytes: usize,
    },
    /// A prepare response cannot represent this many metadata columns.
    MetadataCountOverflow {
        /// Which metadata group overflowed the protocol u16 field.
        field: &'static str,
        /// Actual count.
        count: usize,
    },
}

impl std::fmt::Display for PreparedStatementError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Truncated {
                field,
                required,
                available,
            } => write!(
                formatter,
                "truncated prepared-statement {field}: need {required} bytes, have {available}"
            ),
            Self::InvalidField { field, value } => {
                write!(formatter, "invalid prepared-statement {field}: {value}")
            }
            Self::MalformPacket => formatter.write_str("malform packet error"),
            Self::ZeroStatementId => formatter.write_str("prepared statement ID must be nonzero"),
            Self::UnsupportedCursorFlag(flag) => write!(
                formatter,
                "unsupported flag: {}",
                if flag & CURSOR_TYPE_FOR_UPDATE != 0 { "CursorTypeForUpdate" } else { "CursorTypeScrollable" }
            ),
            Self::BinaryParameter(error) => error.fmt(formatter),
            Self::TrailingBytes { bytes } => {
                write!(
                    formatter,
                    "prepared-statement packet has {bytes} trailing bytes"
                )
            }
            Self::MetadataCountOverflow { field, count } => write!(
                formatter,
                "prepared-statement {field} metadata count {count} exceeds u16"
            ),
        }
    }
}

impl std::error::Error for PreparedStatementError {}

/// The error as Go's handlers return it to `clientConn.writeError`.
impl From<&PreparedStatementError> for tidb_store_driver_error::sql_query_error::SqlQueryError {
    fn from(error: &PreparedStatementError) -> Self {
        use crate::binary_params::BinaryParamError;
        match error {
            PreparedStatementError::BinaryParameter(BinaryParamError::UnknownFieldType { .. }) => {
                let raised = crate::server_errors::ERR_UNKNOWN_FIELD_TYPE.gen_with_stack(error.to_string());
                Self::from(raised.to_sql_error()).with_identity(Some(raised.identity()))
            }
            PreparedStatementError::UnsupportedCursorFlag(flag) => {
                let format = if flag & CURSOR_TYPE_FOR_UPDATE != 0 {
                    "unsupported flag: CursorTypeForUpdate"
                } else {
                    "unsupported flag: CursorTypeScrollable"
                };
                crate::connection_writers::plain_mysql_error(&tidb_mysql::errors::SqlError::new_f(
                    tidb_errno::errcode::ErrUnknown,
                    format,
                    &[],
                    &[],
                ))
            }
            PreparedStatementError::Truncated { .. } => Self::unknown(tidb_mysql::errors::ERR_MALFORM_PACKET),
            error => Self::unknown(error.to_string()),
        }
    }
}

impl From<crate::binary_params::BinaryParamError> for PreparedStatementError {
    fn from(error: crate::binary_params::BinaryParamError) -> Self {
        Self::BinaryParameter(error)
    }
}

/// The header, bitmap, remembered types, and remaining value bytes of one
/// `COM_STMT_EXECUTE` packet.
///
/// Splitting the packet before interpreting values is load-bearing: Go saves
/// a newly supplied type vector on the statement before `parseBinaryParams`
/// can fail, so a later type-reuse execute observes the same vector.
pub struct PreparedStatementExecutePacket<'a> {
    statement_id: u32,
    cursor_flags: u8,
    parameter_count: usize,
    parameter_types: PreparedParameterTypes,
    types: Vec<PreparedParameterType>,
    null_bitmap: &'a [u8],
    parameter_values: &'a [u8],
}

impl<'a> PreparedStatementExecutePacket<'a> {
    /// Returns the statement handle carried by the packet.
    #[must_use]
    pub const fn statement_id(&self) -> u32 {
        self.statement_id
    }

    /// Returns whether this packet supplied a new remembered type vector.
    #[must_use]
    pub const fn parameter_types(&self) -> &PreparedParameterTypes {
        &self.parameter_types
    }

    /// Splits and interprets this packet's raw values through `BinaryParam`.
    pub fn decode(
        self,
        bound_params: &[Option<Vec<u8>>],
        input_charset: &str,
    ) -> Result<PreparedStatementExecute, PreparedStatementError> {
        self.decode_with_bound_params(
            bound_params.iter().map(|bound| bound.as_deref().map(Cow::Borrowed)),
            input_charset,
        )
    }

    pub(crate) fn decode_with_owned_bound_params(
        self,
        bound_params: Vec<Option<Vec<u8>>>,
        input_charset: &str,
    ) -> Result<PreparedStatementExecute, PreparedStatementError> {
        self.decode_with_bound_params(
            bound_params.into_iter().map(|bound| bound.map(Cow::Owned)),
            input_charset,
        )
    }

    fn decode_with_bound_params<'b>(
        self,
        bound_params: impl Iterator<Item = Option<Cow<'b, [u8]>>>,
        input_charset: &str,
    ) -> Result<PreparedStatementExecute, PreparedStatementError>
    where
        'a: 'b,
    {
        let mut encoded_stack = [0u8; 64];
        let mut encoded_heap = Vec::new();
        let encoded_types: &[u8] = if self.types.len() <= 32 {
            for (idx, parameter_type) in self.types.iter().enumerate() {
                encoded_stack[idx * 2] = parameter_type.type_code();
                encoded_stack[idx * 2 + 1] = parameter_type.wire_flags();
            }
            &encoded_stack[..self.types.len() * 2]
        } else {
            encoded_heap.reserve_exact(self.types.len() * 2);
            for parameter_type in &self.types {
                encoded_heap.push(parameter_type.type_code());
                encoded_heap.push(parameter_type.wire_flags());
            }
            &encoded_heap
        };
        let values = crate::binary_params::parse_binary_params(
            self.parameter_count,
            bound_params,
            self.null_bitmap,
            encoded_types,
            self.parameter_values,
            input_charset,
            std::convert::identity,
        )?
        .into_iter()
        .map(prepared_value_from_binary_param)
        .collect::<Result<Vec<_>, _>>()?;
        Ok(PreparedStatementExecute {
            statement_id: self.statement_id,
            cursor_flags: self.cursor_flags,
            parameter_types: self.parameter_types,
            values,
        })
    }
}

/// Splits the connection-owned part of one `COM_STMT_EXECUTE` packet.
///
/// The iteration count, unused NULL-bitmap padding, unrecognized type-flag
/// bits, and bytes after the declared values are ignored because Go ignores
/// them. Only the forward-only read cursor bit is observed; the two cursor
/// modes Go explicitly rejects remain errors. A packet that reuses types no
/// execute has sent carries none: only a parameter that needs its type is
/// then malformed (Go `parseBinaryParams`).
pub fn split_prepared_statement_execute<'a>(
    payload: &'a [u8],
    parameter_count: usize,
    previous_types: Option<&[PreparedParameterType]>,
) -> Result<PreparedStatementExecutePacket<'a>, PreparedStatementError> {
    // Go `handleStmtExecute` (`conn_stmt.go`): `if len(data) < 9` — id,
    // cursor flags, iteration count — the whole packet is malformed.
    if payload.len() < 9 {
        return Err(PreparedStatementError::MalformPacket);
    }
    let mut cursor = PacketCursor::new(payload);
    let statement_id = cursor.read_u32("statement ID")?;
    if statement_id == 0 {
        return Err(PreparedStatementError::ZeroStatementId);
    }
    let cursor_flags = cursor.read_u8("cursor flags")?;
    if cursor_flags & (CURSOR_TYPE_FOR_UPDATE | CURSOR_TYPE_SCROLLABLE) != 0 {
        return Err(PreparedStatementError::UnsupportedCursorFlag(cursor_flags));
    }
    let _iteration_count = cursor.read_u32("iteration count")?;

    if parameter_count == 0 {
        return Ok(PreparedStatementExecutePacket {
            statement_id,
            cursor_flags,
            parameter_count,
            parameter_types: PreparedParameterTypes::New(Vec::new()),
            types: Vec::new(),
            null_bitmap: &[],
            parameter_values: cursor.remaining_bytes(),
        });
    }

    let malformed = |_| PreparedStatementError::MalformPacket;
    let null_bitmap = cursor.read_exact(parameter_count.div_ceil(8), "null bitmap").map_err(malformed)?;
    let new_types = cursor.read_u8("new parameter bound flag").map_err(malformed)?;
    let (parameter_types, types) = if new_types == 1 {
        let encoded = cursor.read_exact(parameter_count * 2, "parameter type vector").map_err(malformed)?;
        let types: Vec<_> = encoded
            .chunks_exact(2)
            .map(|bytes| PreparedParameterType::new(bytes[0], bytes[1] & MYSQL_UNSIGNED_FLAG != 0))
            .collect();
        (PreparedParameterTypes::New(types.clone()), types)
    } else {
        (PreparedParameterTypes::Reuse, previous_types.unwrap_or_default().to_vec())
    };

    Ok(PreparedStatementExecutePacket {
        statement_id,
        cursor_flags,
        parameter_count,
        parameter_types,
        types,
        null_bitmap,
        parameter_values: cursor.remaining_bytes(),
    })
}

/// Decodes one execute packet using the default UTF-8 client charset.
pub fn decode_prepared_statement_execute(
    payload: &[u8],
    parameter_count: usize,
    previous_types: Option<&[PreparedParameterType]>,
) -> Result<PreparedStatementExecute, PreparedStatementError> {
    decode_prepared_statement_execute_with_bound_params(
        payload,
        parameter_count,
        previous_types,
        &[],
    )
}

/// Decodes one execute packet with `COM_STMT_SEND_LONG_DATA` buffers.
pub fn decode_prepared_statement_execute_with_bound_params(
    payload: &[u8],
    parameter_count: usize,
    previous_types: Option<&[PreparedParameterType]>,
    bound_params: &[Option<Vec<u8>>],
) -> Result<PreparedStatementExecute, PreparedStatementError> {
    split_prepared_statement_execute(payload, parameter_count, previous_types)?
        .decode(bound_params, "utf8mb4")
}

fn prepared_value_from_binary_param(
    parameter: tidb_param::BinaryParam<Cow<'_, [u8]>>,
) -> Result<PreparedValue, PreparedStatementError> {
    if parameter.tp == crate::binary_params::TYPE_NULL {
        return Ok(PreparedValue::Null);
    }
    if parameter.is_null {
        // Go's blob arm constructs a bytes datum from nil, whose observable
        // value is an empty byte string. String-like and decimal NULL markers
        // remain SQL NULL at the typed boundary.
        return Ok(
            if matches!(
                parameter.tp,
                TYPE_BLOB | TYPE_TINY_BLOB | TYPE_MEDIUM_BLOB | TYPE_LONG_BLOB
            ) {
                PreparedValue::Bytes(Vec::new())
            } else {
                PreparedValue::Null
            },
        );
    }
    let value = match parameter.tp {
        TYPE_TINY if parameter.is_unsigned => {
            PreparedValue::UnsignedLongLong(u64::from(parameter.val[0]))
        }
        TYPE_TINY => PreparedValue::SignedLongLong(i64::from(parameter.val[0] as i8)),
        TYPE_SHORT | TYPE_YEAR if parameter.is_unsigned => {
            PreparedValue::UnsignedLongLong(u64::from(u16::from_le_bytes(
                parameter.val[..2].try_into().expect("short width"),
            )))
        }
        TYPE_SHORT | TYPE_YEAR => PreparedValue::SignedLongLong(i64::from(i16::from_le_bytes(
            parameter.val[..2].try_into().expect("short width"),
        ))),
        TYPE_INT24 | TYPE_LONG if parameter.is_unsigned => {
            PreparedValue::UnsignedLongLong(u64::from(u32::from_le_bytes(
                parameter.val[..4].try_into().expect("long width"),
            )))
        }
        TYPE_INT24 | TYPE_LONG => PreparedValue::SignedLongLong(i64::from(i32::from_le_bytes(
            parameter.val[..4].try_into().expect("long width"),
        ))),
        TYPE_LONGLONG if parameter.is_unsigned => PreparedValue::UnsignedLongLong(
            u64::from_le_bytes(parameter.val[..8].try_into().expect("longlong width")),
        ),
        TYPE_LONGLONG => PreparedValue::SignedLongLong(i64::from_le_bytes(
            parameter.val[..8].try_into().expect("longlong width"),
        )),
        TYPE_FLOAT => PreparedValue::Float(f32::from_bits(u32::from_le_bytes(
            parameter.val[..4].try_into().expect("float width"),
        ))),
        TYPE_DOUBLE => PreparedValue::Double(f64::from_bits(u64::from_le_bytes(
            parameter.val[..8].try_into().expect("double width"),
        ))),
        TYPE_DATE => PreparedValue::Date(render_binary_datetime(&parameter.val)?),
        TYPE_DATETIME | TYPE_TIMESTAMP => {
            PreparedValue::Datetime(render_binary_datetime(&parameter.val)?)
        }
        TYPE_DURATION => PreparedValue::Duration {
            text: render_binary_duration(&parameter.val)?,
            fsp: if parameter.val.len() == 12 { 6 } else { 0 },
        },
        TYPE_NEW_DECIMAL => PreparedValue::Decimal(parameter.val.into_owned()),
        TYPE_BLOB | TYPE_TINY_BLOB | TYPE_MEDIUM_BLOB | TYPE_LONG_BLOB => {
            PreparedValue::Bytes(parameter.val.into_owned())
        }
        TYPE_UNSPECIFIED | TYPE_VARCHAR | TYPE_VAR_STRING | TYPE_STRING | TYPE_ENUM | TYPE_SET
        | TYPE_GEOMETRY | TYPE_BIT => PreparedValue::String(parameter.val.into_owned()),
        type_code => {
            return Err(crate::binary_params::BinaryParamError::UnknownFieldType { type_code }.into());
        }
    };
    Ok(value)
}

/// `CURSOR_TYPE_READ_ONLY`: the one cursor kind Go supports.
pub const CURSOR_TYPE_READ_ONLY: u8 = 0x01;
/// `CURSOR_TYPE_FOR_UPDATE`, which Go refuses.
const CURSOR_TYPE_FOR_UPDATE: u8 = 0x02;
/// `CURSOR_TYPE_SCROLLABLE`, which Go refuses.
const CURSOR_TYPE_SCROLLABLE: u8 = 0x04;

/// Maximum row count accepted from one `COM_STMT_FETCH` request.
///
/// Source: `pkg/server/internal/parse/parse.go::maxFetchSize`.
pub const MAX_STMT_FETCH_SIZE: u32 = 1024;

/// Decodes the eight-byte `COM_STMT_FETCH` payload: the statement id and the
/// requested row count. Go's `parse.StmtFetchCmd` rejects any other length as
/// a malformed packet.
pub fn decode_prepared_statement_fetch(
    payload: &[u8],
) -> Result<(u32, u32), PreparedStatementError> {
    if payload.len() != 8 {
        return Err(PreparedStatementError::Truncated {
            field: "COM_STMT_FETCH payload",
            required: 8,
            available: payload.len(),
        });
    }
    let statement_id = u32::from_le_bytes(payload[0..4].try_into().expect("four bytes"));
    let fetch_size =
        u32::from_le_bytes(payload[4..8].try_into().expect("four bytes")).min(MAX_STMT_FETCH_SIZE);
    Ok((statement_id, fetch_size))
}

/// One decoded `COM_STMT_SEND_LONG_DATA` command.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedStatementSendLongData {
    /// The prepared statement the chunk belongs to.
    pub statement_id: u32,
    /// The zero-based parameter the chunk is appended to.
    pub parameter_id: u16,
    /// The chunk itself: every byte after the six-byte header, which may be
    /// empty (Go stores an empty buffer to distinguish "bound to nothing"
    /// from "not bound").
    pub chunk: Vec<u8>,
}

/// Decodes a `COM_STMT_SEND_LONG_DATA` payload.
///
/// Go `handleStmtSendLongData` (`pkg/server/conn_stmt.go:610-625`): fewer than
/// six bytes is `mysql.ErrMalformPacket`; the first four are the statement ID
/// and the next two the parameter ID, both little-endian; everything after is
/// the payload, appended verbatim. No length field and no terminator -- the
/// packet boundary is the chunk boundary.
pub fn decode_prepared_statement_send_long_data(
    payload: &[u8],
) -> Result<PreparedStatementSendLongData, PreparedStatementError> {
    if payload.len() < 6 {
        return Err(PreparedStatementError::Truncated {
            field: "COM_STMT_SEND_LONG_DATA payload",
            required: 6,
            available: payload.len(),
        });
    }
    Ok(PreparedStatementSendLongData {
        statement_id: u32::from_le_bytes(payload[0..4].try_into().expect("four bytes")),
        parameter_id: u16::from_le_bytes(payload[4..6].try_into().expect("two bytes")),
        chunk: payload[6..].to_vec(),
    })
}

/// Decodes the statement ID that `COM_STMT_CLOSE` and `COM_STMT_RESET` start
/// with; Go reads the first four bytes and no more.
///
/// A successful decode intentionally returns no response payload: MySQL close
/// is silent, and the server registry alone owns idempotent handle removal.
pub fn decode_prepared_statement_close(payload: &[u8]) -> Result<u32, PreparedStatementError> {
    PacketCursor::new(payload).read_u32("statement ID")
}

/// Encodes a `COM_STMT_PREPARE` success response and its metadata packets.
///
/// The returned values are unframed packet payloads in wire order: success,
/// parameter definitions, optional parameter EOF, result definitions, and
/// optional result EOF. Packet sequence numbers remain the connection's job.
pub fn encode_prepared_statement_prepare_response(
    statement_id: u32,
    parameter_columns: &[ColumnInfo],
    result_columns: &[ColumnInfo],
    options: ResultSetOptions,
) -> Result<Vec<Vec<u8>>, PreparedStatementError> {
    if statement_id == 0 {
        return Err(PreparedStatementError::ZeroStatementId);
    }
    let parameter_count = u16::try_from(parameter_columns.len()).map_err(|_| {
        PreparedStatementError::MetadataCountOverflow {
            field: "parameter",
            count: parameter_columns.len(),
        }
    })?;
    let result_count = u16::try_from(result_columns.len()).map_err(|_| {
        PreparedStatementError::MetadataCountOverflow {
            field: "result",
            count: result_columns.len(),
        }
    })?;

    let mut packets = Vec::with_capacity(
        1 + parameter_columns.len()
            + result_columns.len()
            + usize::from(!options.deprecate_eof) * 2,
    );
    packets.push(prepare_ok_payload(
        statement_id,
        result_count,
        parameter_count,
    ));
    append_metadata_packets(&mut packets, parameter_columns, &options);
    append_metadata_packets(&mut packets, result_columns, &options);
    Ok(packets)
}

/// Go `binaryDate`/`binaryDateTime`/`binaryTimestamp`/`binaryTimestampWithTZ`:
/// the payload's own length picks how much of the date-time it carries, and
/// the text produced here is exactly what Go parses into its `Time` datum.
#[inline(never)] // seldom run: kept out of its hot caller
fn render_binary_datetime(payload: &[u8]) -> Result<String, PreparedStatementError> {
    let length = payload.len();
    // Go `types.ZeroDatetimeStr` for an empty payload.
    if length == 0 {
        return Ok("0000-00-00 00:00:00".to_owned());
    }
    if !matches!(length, 4 | 7 | 11 | 13) {
        return Err(PreparedStatementError::MalformPacket);
    }
    let mut cursor = PacketCursor::new(payload);
    let year = cursor.read_u16("temporal year")?;
    let month = cursor.read_u8("temporal month")?;
    let day = cursor.read_u8("temporal day")?;
    let mut rendered = format!("{year:04}-{month:02}-{day:02}");
    if length >= 7 {
        let hour = cursor.read_u8("temporal hour")?;
        let minute = cursor.read_u8("temporal minute")?;
        let second = cursor.read_u8("temporal second")?;
        rendered.push_str(&format!(" {hour:02}:{minute:02}:{second:02}"));
    }
    if length >= 11 {
        let microseconds = cursor.read_u32("temporal microseconds")?;
        rendered.push_str(&format!(".{microseconds:06}"));
    }
    if length == 13 {
        // Go renders the zone shift as +HH:MM, with the minutes always
        // positive even when the shift itself is negative.
        let shift_minutes = cursor.read_i16("temporal zone shift")?;
        let shift_hours = shift_minutes / 60;
        let shift_abs_minutes = (shift_minutes % 60).abs();
        rendered.push_str(&format!("{shift_hours:+03}:{shift_abs_minutes:02}"));
    }
    Ok(rendered)
}

/// Go `binaryDuration`/`binaryDurationWithMS`: a signed day/time span, whose
/// payload length says whether microseconds follow.
fn render_binary_duration(payload: &[u8]) -> Result<String, PreparedStatementError> {
    let length = payload.len();
    if length == 0 {
        return Ok("0".to_owned());
    }
    if !matches!(length, 8 | 12) {
        return Err(PreparedStatementError::MalformPacket);
    }
    let mut cursor = PacketCursor::new(payload);
    let negative = cursor.read_u8("duration sign")?;
    if negative > 1 {
        return Err(PreparedStatementError::MalformPacket);
    }
    let days = cursor.read_u32("duration days")?;
    let hours = cursor.read_u8("duration hours")?;
    let minutes = cursor.read_u8("duration minutes")?;
    let seconds = cursor.read_u8("duration seconds")?;
    let sign = if negative == 1 { "-" } else { "" };
    let mut rendered = format!("{sign}{days} {hours:02}:{minutes:02}:{seconds:02}");
    if length == 12 {
        let microseconds = cursor.read_u32("duration microseconds")?;
        rendered.push_str(&format!(".{microseconds:06}"));
    }
    Ok(rendered)
}

fn prepare_ok_payload(statement_id: u32, result_count: u16, parameter_count: u16) -> Vec<u8> {
    let mut payload = Vec::with_capacity(12);
    payload.push(0);
    payload.extend_from_slice(&statement_id.to_le_bytes());
    payload.extend_from_slice(&result_count.to_le_bytes());
    payload.extend_from_slice(&parameter_count.to_le_bytes());
    payload.push(0);
    payload.extend_from_slice(&0_u16.to_le_bytes());
    payload
}

fn append_metadata_packets(
    packets: &mut Vec<Vec<u8>>,
    columns: &[ColumnInfo],
    options: &ResultSetOptions,
) {
    if columns.is_empty() {
        return;
    }
    for column in columns {
        let mut payload = Vec::new();
        column.dump(&mut payload, &options.result_encoder);
        packets.push(payload);
    }
    if !options.deprecate_eof {
        let mut payload = Vec::new();
        append_eof_packet(&mut payload, options);
        packets.push(payload);
    }
}

struct PacketCursor<'a> {
    remaining: &'a [u8],
}

impl<'a> PacketCursor<'a> {
    const fn new(payload: &'a [u8]) -> Self {
        Self { remaining: payload }
    }

    fn read_u8(&mut self, field: &'static str) -> Result<u8, PreparedStatementError> {
        Ok(self.read_exact(1, field)?[0])
    }

    fn read_u32(&mut self, field: &'static str) -> Result<u32, PreparedStatementError> {
        let bytes = self.read_exact(4, field)?;
        Ok(u32::from_le_bytes(
            bytes.try_into().expect("four-byte slice"),
        ))
    }

    fn read_u16(&mut self, field: &'static str) -> Result<u16, PreparedStatementError> {
        Ok(u16::from_le_bytes(
            self.read_exact(2, field)?
                .try_into()
                .expect("two bytes were read"),
        ))
    }

    fn read_i16(&mut self, field: &'static str) -> Result<i16, PreparedStatementError> {
        let bytes = self.read_exact(2, field)?;
        Ok(i16::from_le_bytes(
            bytes.try_into().expect("two-byte slice"),
        ))
    }

    fn read_exact(
        &mut self,
        length: usize,
        field: &'static str,
    ) -> Result<&'a [u8], PreparedStatementError> {
        if self.remaining.len() < length {
            return Err(PreparedStatementError::Truncated {
                field,
                required: length,
                available: self.remaining.len(),
            });
        }
        let (head, tail) = self.remaining.split_at(length);
        self.remaining = tail;
        Ok(head)
    }

    const fn remaining_bytes(&self) -> &'a [u8] {
        self.remaining
    }
}
