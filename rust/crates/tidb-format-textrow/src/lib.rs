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

//! Source-shaped scalar formatting for the MySQL text protocol.
//!
//! This module owns the scalar formatting rules from
//! `pkg/format/textrow/textrow.go`. Charset conversion and TiDB `Datum`
//! projection stay at their existing owners: callers pass rendered bytes and
//! `tidb_server::resultset_stream::ResultSetStream` applies the column/session
//! charset policy exactly once.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod result_encoder;

use std::fmt;
use std::fmt::Write as _;

use tidb_mysql::{
    TypeBit as TYPE_BIT, TypeBlob as TYPE_BLOB, TypeEnum as TYPE_ENUM, TypeJSON as TYPE_JSON,
    TypeLongBlob as TYPE_LONG_BLOB, TypeMediumBlob as TYPE_MEDIUM_BLOB, TypeSet as TYPE_SET,
    TypeString as TYPE_STRING, TypeTiDBVectorFloat32 as TYPE_TIDB_VECTOR_FLOAT32,
    TypeTinyBlob as TYPE_TINY_BLOB, TypeVarString as TYPE_VAR_STRING,
    TypeVarchar as TYPE_VARCHAR,
};

// MySQL field-type codes consumed by the source `FormatValueText` switch.
/// MySQL's `TINYINT` type code.
pub const TYPE_TINY: u8 = 1;
/// MySQL's `SMALLINT` type code.
pub const TYPE_SHORT: u8 = 2;
/// MySQL's `INT` type code.
pub const TYPE_LONG: u8 = 3;
/// MySQL's `MEDIUMINT` type code.
pub const TYPE_INT24: u8 = 9;
/// MySQL's `FLOAT` type code.
pub const TYPE_FLOAT: u8 = 4;
/// MySQL's `DOUBLE` type code.
pub const TYPE_DOUBLE: u8 = 5;
/// MySQL's `NULL` type code (`mysql.TypeNull`).
pub const TYPE_NULL: u8 = 6;
/// MySQL's `BIGINT` type code.
pub const TYPE_LONGLONG: u8 = 8;
/// MySQL's `YEAR` type code.
pub const TYPE_YEAR: u8 = 13;

/// MySQL's `GEOMETRY` type code, retained for explicit unsupported errors.
pub const TYPE_GEOMETRY: u8 = 0xff;

/// MySQL's `UNSIGNED` flag in a column's field flags.
pub const UNSIGNED_FLAG: u16 = 1 << 5;

/// MySQL's `NOT_FIXED_DEC` marker used by TiDB for an unspecified decimal.
pub const NOT_FIXED_DECIMAL: u8 = 31;

/// MySQL's `NEWDECIMAL` type code.
pub const TYPE_NEW_DECIMAL: u8 = 0xf6;

/// MySQL's `DATE` type code.
pub const TYPE_DATE: u8 = 10;

/// MySQL's `TIMESTAMP` type code.
pub const TYPE_TIMESTAMP: u8 = 7;

/// MySQL's `DATETIME` type code.
pub const TYPE_DATETIME: u8 = 12;

/// MySQL's `TIME` type code.
pub const TYPE_DURATION: u8 = 11;

/// Source-shaped scalar values accepted by `FormatValueText`.
///
/// `Bytes` deliberately carries bytes rather than a Rust string. Go TiDB
/// permits arbitrary bytes in a string datum, and charset conversion belongs
/// to the session/result-encoder owner rather than this wire-format leaf.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum TextScalar<'a> {
    /// SQL NULL. The row encoder represents it with the protocol NULL marker.
    Null,
    /// A signed integer datum.
    Signed(i64),
    /// An unsigned integer datum.
    Unsigned(u64),
    /// A floating-point datum and the source width used for formatting.
    Float {
        /// Floating-point value represented as an `f64` transport value.
        value: f64,
        /// Either 32 or 64, matching Go `strconv.AppendFloat`'s bitSize.
        bit_size: u8,
    },
    /// The already-rendered decimal text produced by `Decimal::Display`.
    ///
    /// Keeping this as a byte slice leaves `tidb-protocol` independent from
    /// the datatype crate while preserving the source `MyDecimal.String()`
    /// contract. The datatype/session owner can pass
    /// `decimal.to_string().as_bytes()` without an intermediate UTF-8
    /// validation or numeric conversion.
    Decimal(&'a [u8]),
    /// Already-encoded bytes for string/blob-like values.
    Bytes(&'a [u8]),
    /// The already-rendered temporal text produced by Go `Time.String()` or
    /// `Duration.String()`.
    ///
    /// Go's `TypeDate`/`TypeDatetime`/`TypeTimestamp`/`TypeDuration` branches
    /// are the only string-shaped ones that do NOT touch the result encoder
    /// -- `hack.Slice(row.GetTime(idx).String())`, with no
    /// `UpdateDataEncoding`/`EncodeData` around it -- so the rendered text IS
    /// the wire bytes and this leaf can carry them without acquiring charset
    /// state. `Duration`'s own precision comes from `col.Decimal` at the
    /// `row.GetDuration(idx, int(col.Decimal))` call, i.e. before this point,
    /// which is why the column's `decimal` is not re-applied here.
    Temporal(&'a [u8]),
}

/// The column attributes needed by `FormatValueText`.
///
/// `table_is_empty` is the source-level `ColumnInfo.Table == ""` test. It is
/// kept as a boolean so this leaf does not invent table-name or identifier
/// semantics while still preserving the float precision rule.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TextColumn {
    /// MySQL field type code.
    pub type_code: u8,
    /// MySQL field flags, including [`UNSIGNED_FLAG`].
    pub flag: u16,
    /// Column decimal precision (`NOT_FIXED_DECIMAL` means unspecified).
    pub decimal: u8,
    /// Whether the source `ColumnInfo.Table` is empty.
    pub table_is_empty: bool,
}

impl TextColumn {
    /// Creates a source-shaped column with unspecified precision and no flags.
    pub const fn new(type_code: u8) -> Self {
        Self {
            type_code,
            flag: 0,
            decimal: NOT_FIXED_DECIMAL,
            table_is_empty: true,
        }
    }
}

/// Errors returned when a scalar cannot be represented by the source format.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TextFormatError {
    /// The Go formatter rejects this field type.
    UnsupportedType(u8),
    /// The supplied scalar does not match the source type branch.
    ScalarTypeMismatch(u8),
    /// A datum kind that is a RANGE SENTINEL, not a value any row carries:
    /// `MinNotNull`, `MaxValue`, and the undecoded `Raw`. Kept apart from
    /// [`Self::UnsupportedType`] because the column's type is not the
    /// problem, and saying so is what makes the failure diagnosable.
    NotARowValue(&'static str),
}

impl fmt::Display for TextFormatError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedType(type_code) => {
                write!(
                    formatter,
                    "invalid column type for text serialization: {type_code}"
                )
            }
            Self::NotARowValue(label) => {
                write!(formatter, "cannot render {label} as a SQL row")
            }
            Self::ScalarTypeMismatch(type_code) => {
                write!(
                    formatter,
                    "scalar does not match text column type: {type_code}"
                )
            }
        }
    }
}

impl std::error::Error for TextFormatError {}

/// Appends Go TiDB's `AppendFormatFloat` (`pkg/format/textrow`)
/// representation to `buffer`: `strconv.AppendFloat` in `'f'` form, or in
/// `'e'` form outside `[1e-15, 1e15)` with the exponent's `+` and the
/// mantissa's trailing zeros removed. The digits are Go's own
/// ([`tidb_goruntime::go_strconv`]).
pub fn append_format_float(buffer: &mut Vec<u8>, value: f64, precision: i32, bit_size: u8) {
    let abs_value = value.abs();
    if value.is_nan() || abs_value > f64::MAX {
        buffer.push(b'0');
        return;
    }
    let exponential = if bit_size == 32 {
        let abs_value = abs_value as f32;
        abs_value >= 1e15 || (abs_value != 0.0 && abs_value < 1e-15)
    } else {
        abs_value >= 1e15 || (abs_value != 0.0 && abs_value < 1e-15)
    };
    if !exponential {
        tidb_goruntime::go_strconv::append_float(
            buffer,
            value,
            b'f',
            precision,
            u32::from(bit_size),
        );
        return;
    }
    // Go `defaultMySQLPrec` for a FLOAT; then the `+` of the exponent and
    // the mantissa's trailing zeros (and a bare point) are removed.
    let precision = if bit_size == 32 { 5 } else { precision };
    let start = buffer.len();
    tidb_goruntime::go_strconv::append_float(buffer, value, b'e', precision, u32::from(bit_size));
    normalize_exponent(buffer, start);
}

/// Result of formatting a datum when the caller owns the final row buffer.
///
/// Numeric and temporal values are appended directly to that buffer. Byte
/// values remain owned so the result-charset encoder can consume them without
/// a second clone. This is the allocation shape of Go's `DumpTextRow`, which
/// appends formatted scalars to its packet buffer and passes string bytes to
/// `ResultEncoder.EncodeData` only when the column requires it.
#[derive(Debug)]
pub enum OwnedDatumText {
    /// SQL NULL; no value bytes were appended.
    Null,
    /// The value bytes were appended directly to the caller's buffer.
    Plain,
    /// String/blob-like bytes that still need result-charset handling.
    Bytes(Vec<u8>),
}

struct VecFormatWriter<'a>(&'a mut Vec<u8>);

impl std::fmt::Write for VecFormatWriter<'_> {
    fn write_str(&mut self, value: &str) -> std::fmt::Result {
        self.0.extend_from_slice(value.as_bytes());
        Ok(())
    }
}

fn append_unsigned(buffer: &mut Vec<u8>, value: u64) {
    if value < 10 {
        buffer.push(b'0' + value as u8);
    } else if value < 100 {
        let value = value as u8;
        buffer.extend_from_slice(&[b'0' + value / 10, b'0' + value % 10]);
    } else {
        buffer.extend_from_slice(itoa::Buffer::new().format(value).as_bytes());
    }
}

fn append_signed(buffer: &mut Vec<u8>, value: i64) {
    if value >= 0 {
        append_unsigned(buffer, value as u64);
        return;
    }
    if value >= -99 {
        let digits = (-value) as u8;
        if digits < 10 {
            buffer.extend_from_slice(&[b'-', b'0' + digits]);
        } else {
            buffer.extend_from_slice(&[b'-', b'0' + digits / 10, b'0' + digits % 10]);
        }
        return;
    }
    buffer.extend_from_slice(itoa::Buffer::new().format(value).as_bytes());
}

/// Appends one source-shaped scalar directly to `buffer`.
///
/// This is the non-allocating counterpart of [`format_text_value`]. It keeps
/// the same type validation and error partition, while allowing the server
/// result writer to length-frame the value in its final row packet.
pub fn append_text_value(
    buffer: &mut Vec<u8>,
    column: TextColumn,
    value: TextScalar<'_>,
) -> Result<bool, TextFormatError> {
    if matches!(value, TextScalar::Null) {
        return Ok(false);
    }

    match column.type_code {
        TYPE_TINY | TYPE_SHORT | TYPE_INT24 | TYPE_LONG => match value {
            TextScalar::Signed(value) => append_signed(buffer, value),
            _ => return Err(TextFormatError::ScalarTypeMismatch(column.type_code)),
        },
        TYPE_LONGLONG => {
            if column.flag & UNSIGNED_FLAG != 0 {
                match value {
                    TextScalar::Unsigned(value) => append_unsigned(buffer, value),
                    _ => return Err(TextFormatError::ScalarTypeMismatch(column.type_code)),
                }
            } else {
                match value {
                    TextScalar::Signed(value) => append_signed(buffer, value),
                    _ => return Err(TextFormatError::ScalarTypeMismatch(column.type_code)),
                }
            }
        }
        TYPE_NEW_DECIMAL => match value {
            TextScalar::Decimal(value) => buffer.extend_from_slice(value),
            _ => return Err(TextFormatError::ScalarTypeMismatch(column.type_code)),
        },
        TYPE_YEAR => match value {
            TextScalar::Signed(0) => buffer.extend_from_slice(b"0000"),
            TextScalar::Signed(value) => append_signed(buffer, value),
            _ => return Err(TextFormatError::ScalarTypeMismatch(column.type_code)),
        },
        TYPE_FLOAT | TYPE_DOUBLE => match value {
            TextScalar::Float { value, bit_size }
                if bit_size
                    == if column.type_code == TYPE_FLOAT {
                        32
                    } else {
                        64
                    } =>
            {
                append_format_float(buffer, value, float_precision(column), bit_size);
            }
            _ => return Err(TextFormatError::ScalarTypeMismatch(column.type_code)),
        },
        TYPE_STRING | TYPE_VAR_STRING | TYPE_VARCHAR | TYPE_BIT | TYPE_TINY_BLOB
        | TYPE_MEDIUM_BLOB | TYPE_LONG_BLOB | TYPE_BLOB => match value {
            TextScalar::Bytes(value) => buffer.extend_from_slice(value),
            _ => return Err(TextFormatError::ScalarTypeMismatch(column.type_code)),
        },
        TYPE_DATE | TYPE_DATETIME | TYPE_TIMESTAMP | TYPE_DURATION => match value {
            TextScalar::Temporal(value) => buffer.extend_from_slice(value),
            _ => return Err(TextFormatError::ScalarTypeMismatch(column.type_code)),
        },
        TYPE_ENUM | TYPE_SET | TYPE_JSON | TYPE_TIDB_VECTOR_FLOAT32 => match value {
            TextScalar::Bytes(value) => buffer.extend_from_slice(value),
            _ => return Err(TextFormatError::ScalarTypeMismatch(column.type_code)),
        },
        type_code => return Err(TextFormatError::UnsupportedType(type_code)),
    }
    Ok(true)
}

/// Formats an owned datum while retaining byte ownership for the result
/// encoder and appending scalar text directly to `buffer`.
pub fn append_datum_text_owned(
    buffer: &mut Vec<u8>,
    column: TextColumn,
    datum: tidb_datatype::Datum,
) -> Result<OwnedDatumText, TextFormatError> {
    use tidb_datatype::Datum;

    match datum {
        Datum::Null => Ok(OwnedDatumText::Null),
        Datum::MinNotNull => Err(TextFormatError::NotARowValue("MinNotNull")),
        Datum::MaxValue => Err(TextFormatError::NotARowValue("MaxValue")),
        Datum::Raw(_) => Err(TextFormatError::NotARowValue("Raw")),
        // Go `dumpTextRow` reads an UNSIGNED BIGINT cell with `GetUint64`
        // whatever its producer appended (`appendSplitRegionResultToChunk`
        // appends an int64 to one), so a signed datum is its bits as u64.
        Datum::Int(value)
            if column.type_code == TYPE_LONGLONG && column.flag & UNSIGNED_FLAG != 0 =>
        {
            append_text_value(buffer, column, TextScalar::Unsigned(value as u64))?;
            Ok(OwnedDatumText::Plain)
        }
        Datum::Int(value) => {
            append_text_value(buffer, column, TextScalar::Signed(value))?;
            Ok(OwnedDatumText::Plain)
        }
        Datum::UInt(value)
            if column.type_code == TYPE_LONGLONG && column.flag & UNSIGNED_FLAG != 0 =>
        {
            append_text_value(buffer, column, TextScalar::Unsigned(value))?;
            Ok(OwnedDatumText::Plain)
        }
        Datum::UInt(value) => {
            append_text_value(buffer, column, TextScalar::Signed(value as i64))?;
            Ok(OwnedDatumText::Plain)
        }
        Datum::Decimal(value) => {
            // Validate the column branch without manufacturing a temporary
            // decimal string, then stream Display directly into the packet.
            append_text_value(buffer, column, TextScalar::Decimal(&[]))?;
            write!(VecFormatWriter(buffer), "{value}").unwrap();
            Ok(OwnedDatumText::Plain)
        }
        Datum::Real(value) => {
            append_text_value(
                buffer,
                column,
                TextScalar::Float {
                    value,
                    bit_size: if column.type_code == TYPE_FLOAT {
                        32
                    } else {
                        64
                    },
                },
            )?;
            Ok(OwnedDatumText::Plain)
        }
        Datum::Float32(value) => {
            append_text_value(
                buffer,
                column,
                TextScalar::Float {
                    value,
                    bit_size: 32,
                },
            )?;
            Ok(OwnedDatumText::Plain)
        }
        Datum::String(value) => {
            append_text_value(buffer, column, TextScalar::Bytes(&[]))?;
            Ok(OwnedDatumText::Bytes(value.into_bytes()))
        }
        Datum::Bytes(value) => {
            append_text_value(buffer, column, TextScalar::Bytes(&[]))?;
            Ok(OwnedDatumText::Bytes(value))
        }
        Datum::BinaryLiteral(value) | Datum::Bit(value) => {
            append_text_value(buffer, column, TextScalar::Bytes(&[]))?;
            Ok(OwnedDatumText::Bytes(value.into_bytes()))
        }
        Datum::Duration(value) => {
            let value = tidb_datatype::MySqlDuration::from_nanoseconds(
                value.nanoseconds(),
                i64::from(column.decimal),
            )
            .map_err(|_| TextFormatError::ScalarTypeMismatch(column.type_code))?;
            append_text_value(buffer, column, TextScalar::Temporal(&[]))?;
            write!(VecFormatWriter(buffer), "{value}").unwrap();
            Ok(OwnedDatumText::Plain)
        }
        Datum::Enum(value, _) => {
            append_text_value(buffer, column, TextScalar::Bytes(&[]))?;
            Ok(OwnedDatumText::Bytes(value.name_bytes().to_vec()))
        }
        Datum::Set(value, _) => {
            append_text_value(buffer, column, TextScalar::Bytes(&[]))?;
            Ok(OwnedDatumText::Bytes(value.name_bytes().to_vec()))
        }
        Datum::Time(value) => {
            append_text_value(buffer, column, TextScalar::Temporal(&[]))?;
            write!(VecFormatWriter(buffer), "{value}").unwrap();
            Ok(OwnedDatumText::Plain)
        }
        Datum::Json(value) => {
            append_text_value(buffer, column, TextScalar::Bytes(&[]))?;
            Ok(OwnedDatumText::Bytes(value.to_string().into_bytes()))
        }
        Datum::VectorFloat32(value) => {
            append_text_value(buffer, column, TextScalar::Bytes(&[]))?;
            Ok(OwnedDatumText::Bytes(value.to_string().into_bytes()))
        }
    }
}

/// Formats one source-shaped scalar without claiming charset or Datum
/// semantics. The result is suitable for `tidb_server_internal_dump::encode_text_row`.
pub fn format_text_value(
    column: TextColumn,
    value: TextScalar<'_>,
) -> Result<Option<Vec<u8>>, TextFormatError> {
    let mut formatted = Vec::new();
    if append_text_value(&mut formatted, column, value)? {
        Ok(Some(formatted))
    } else {
        Ok(None)
    }
}

impl TextColumn {
    /// The protocol column a result column's declared type is, for
    /// [`format_datum_text`].
    ///
    /// `table_is_empty` is Go's `ColumnInfo.Table == ""`, which decides
    /// whether a fixed decimal precision is honoured -- a computed column has
    /// no source table and formats at full precision.
    #[must_use]
    pub fn from_field_type(field_type: &tidb_datatype::FieldType, table_is_empty: bool) -> Self {
        Self {
            type_code: field_type.code().mysql_type(),
            flag: field_type.flags() as u16,
            decimal: u8::try_from(field_type.decimal()).unwrap_or(NOT_FIXED_DECIMAL),
            table_is_empty,
        }
    }
}

/// The bytes a client receives for one `Datum` in a column of `column`'s
/// type: Go's `dumpTextRow` over one cell, and the ONE place a result value
/// becomes text.
///
/// Both the server's row writer and the recorded-output harness go through
/// here, because a recording captures exactly what mysql-tester read off the
/// wire. Rendering a cell any other way -- `Datum`'s own `to_bytes`, say --
/// agrees for most types and then quietly disagrees for the ones whose text
/// depends on the COLUMN rather than the value: a `FLOAT` prints
/// `2.77311e38` where the value alone prints every digit, and only the
/// column's declared width says which.
///
/// `Ok(None)` is SQL NULL, which the caller spells for its own protocol.
pub fn format_datum_text(
    column: TextColumn,
    datum: &tidb_datatype::Datum,
) -> Result<Option<Vec<u8>>, TextFormatError> {
    use tidb_datatype::Datum;
    match datum {
        Datum::Null => Ok(None),
        // None of these is a value a row can carry: two are range sentinels
        // and the third is an undecoded blob.
        Datum::MinNotNull => Err(TextFormatError::NotARowValue("MinNotNull")),
        Datum::MaxValue => Err(TextFormatError::NotARowValue("MaxValue")),
        Datum::Raw(_) => Err(TextFormatError::NotARowValue("Raw")),
        // Go `dumpTextRow` reads an UNSIGNED BIGINT cell with `GetUint64`
        // whatever its producer appended.
        Datum::Int(value)
            if column.type_code == TYPE_LONGLONG && column.flag & UNSIGNED_FLAG != 0 =>
        {
            format_text_value(column, TextScalar::Unsigned(*value as u64))
        }
        Datum::Int(value) => format_text_value(column, TextScalar::Signed(*value)),
        Datum::UInt(value)
            if column.type_code == TYPE_LONGLONG && column.flag & UNSIGNED_FLAG != 0 =>
        {
            format_text_value(column, TextScalar::Unsigned(*value))
        }
        Datum::UInt(value) => format_text_value(column, TextScalar::Signed(*value as i64)),
        // Go picks the float WIDTH from the column, not the value: a `FLOAT`
        // column formats at 32 bits even though the datum travels as an f64.
        Datum::Real(value) => format_text_value(
            column,
            TextScalar::Float {
                value: *value,
                bit_size: if column.type_code == TYPE_FLOAT {
                    32
                } else {
                    64
                },
            },
        ),
        Datum::Float32(value) => format_text_value(
            column,
            TextScalar::Float {
                value: *value,
                bit_size: 32,
            },
        ),
        Datum::Decimal(value) => {
            let value = value.to_string();
            format_text_value(column, TextScalar::Decimal(value.as_bytes()))
        }
        Datum::String(value) => format_text_value(column, TextScalar::Bytes(value.bytes())),
        Datum::Bytes(value) => format_text_value(column, TextScalar::Bytes(value)),
        Datum::BinaryLiteral(value) | Datum::Bit(value) => {
            format_text_value(column, TextScalar::Bytes(value.as_bytes()))
        }
        Datum::Duration(value) => {
            let value = tidb_datatype::MySqlDuration::from_nanoseconds(
                value.nanoseconds(),
                i64::from(column.decimal),
            )
            .map_err(|_| TextFormatError::ScalarTypeMismatch(column.type_code))?
            .to_string();
            format_text_value(column, TextScalar::Temporal(value.as_bytes()))
        }
        Datum::Enum(value, _) => format_text_value(column, TextScalar::Bytes(value.name_bytes())),
        Datum::Set(value, _) => format_text_value(column, TextScalar::Bytes(value.name_bytes())),
        Datum::Time(value) => {
            let value = value.to_string();
            format_text_value(column, TextScalar::Temporal(value.as_bytes()))
        }
        Datum::Json(value) => {
            let value = value.to_string();
            format_text_value(column, TextScalar::Bytes(value.as_bytes()))
        }
        Datum::VectorFloat32(value) => {
            let value = value.to_string();
            format_text_value(column, TextScalar::Bytes(value.as_bytes()))
        }
    }
}

fn float_precision(column: TextColumn) -> i32 {
    if column.decimal > 0 && column.decimal != NOT_FIXED_DECIMAL && column.table_is_empty {
        i32::from(column.decimal)
    } else {
        -1
    }
}

fn normalize_exponent(buffer: &mut Vec<u8>, start: usize) {
    let Some(exponent) = buffer[start..].iter().rposition(|&byte| byte == b'e') else {
        return;
    };
    let exponent = start + exponent;
    let mut mantissa_end = exponent;

    if buffer[exponent - 1] == b'0' {
        if let Some(dot) = buffer[start..exponent].iter().position(|&byte| byte == b'.') {
            let dot = start + dot;
            while mantissa_end > dot + 1 && buffer[mantissa_end - 1] == b'0' {
                mantissa_end -= 1;
            }
            if mantissa_end == dot + 1 {
                mantissa_end -= 1;
            }
        }
    }

    let has_plus = buffer[exponent + 1] == b'+';
    if mantissa_end != exponent || has_plus {
        let exponent_digits = exponent + 1 + usize::from(has_plus);
        buffer[mantissa_end] = b'e';
        buffer.copy_within(exponent_digits.., mantissa_end + 1);
        buffer.truncate(mantissa_end + 1 + buffer.len() - exponent_digits);
    }
}
