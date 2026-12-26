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

//! Go `pkg/format/textrow`: the text of one row value, in the result's
//! character set.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod result_encoder;

use std::borrow::Cow;
use std::io::Write as _;

use tidb_chunk::column::Column;
use tidb_datatype::BinaryJSON;
use result_encoder::{ResultEncoder, UTF8MB4_DEFAULT_COLLATION_ID};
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

/// Go `ColumnInfo`: the column attributes [`format_value_text`] needs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TextColumn {
    /// Go `Table == ""`: an expression result, whose fixed decimal precision
    /// a float is formatted with.
    pub table_is_empty: bool,
    /// The collation ID of the column's character set.
    pub charset: u16,
    /// MySQL field flags, including [`UNSIGNED_FLAG`].
    pub flag: u16,
    /// Column decimal precision (`NOT_FIXED_DECIMAL` means unspecified).
    pub decimal: u8,
    /// MySQL field type code.
    pub type_code: u8,
}

/// Go `ErrInvalidType`: [`format_value_text`] cannot serialize the column's
/// type.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InvalidTypeError;

impl std::fmt::Display for InvalidTypeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("invalid column type for text serialization")
    }
}

impl std::error::Error for InvalidTypeError {}

/// Appends Go TiDB's `AppendFormatFloat` (`pkg/format/textrow`)
/// representation to `buffer`: `strconv.AppendFloat` in `'f'` form, or in
/// `'e'` form outside `[1e-15, 1e15)` with the exponent's `+` and the
/// mantissa's trailing zeros removed. The digits are Go's own
/// ([`tidb_go_strconv`]).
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
        tidb_go_strconv::append_float(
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
    tidb_go_strconv::append_float(buffer, value, b'e', precision, u32::from(bit_size));
    normalize_exponent(buffer, start);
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

/// Go `FormatValueText`: appends the text of `values`' cell at `row` to
/// `buffer`, string-like types in the character set `encoder` selects. The
/// caller handles NULL.
///
/// # Errors
/// [`InvalidTypeError`] for a column type with no text form.
pub fn format_value_text(
    buffer: &mut Vec<u8>,
    values: &Column,
    row: usize,
    column: TextColumn,
    encoder: &mut ResultEncoder,
) -> Result<(), InvalidTypeError> {
    match column.type_code {
        TYPE_TINY | TYPE_SHORT | TYPE_INT24 | TYPE_LONG => {
            append_signed(buffer, values.get_int64(row));
        }
        TYPE_YEAR => match values.get_int64(row) {
            0 => buffer.extend_from_slice(b"0000"),
            year => append_signed(buffer, year),
        },
        TYPE_LONGLONG if column.flag & UNSIGNED_FLAG != 0 => {
            append_unsigned(buffer, values.get_uint64(row));
        }
        TYPE_LONGLONG => append_signed(buffer, values.get_int64(row)),
        TYPE_FLOAT => {
            let value = f64::from(values.get_float32(row));
            append_format_float(buffer, value, float_precision(column), 32);
        }
        TYPE_DOUBLE => {
            append_format_float(buffer, values.get_float64(row), float_precision(column), 64);
        }
        TYPE_NEW_DECIMAL => values.get_my_decimal(row).append_result_string_bytes(buffer),
        TYPE_DATE | TYPE_DATETIME | TYPE_TIMESTAMP => {
            let _ = write!(buffer, "{}", values.get_time(row));
        }
        TYPE_DURATION => {
            let _ = write!(buffer, "{}", values.get_duration(row, i64::from(column.decimal)));
        }
        _ => return append_string_value(buffer, values, row, column.type_code, column.charset, encoder),
    }
    Ok(())
}

/// The string-like arms Go's `FormatValueText` and `DumpBinaryRow` share: the
/// value's text through `UpdateDataEncoding` and `EncodeData`.
///
/// # Errors
/// [`InvalidTypeError`] when `type_code` is not a string-like type.
pub fn append_string_value(
    buffer: &mut Vec<u8>,
    values: &Column,
    row: usize,
    type_code: u8,
    charset: u16,
    encoder: &mut ResultEncoder,
) -> Result<(), InvalidTypeError> {
    let start = buffer.len();
    let charset = match type_code {
        TYPE_STRING | TYPE_VAR_STRING | TYPE_VARCHAR | TYPE_BIT | TYPE_TINY_BLOB
        | TYPE_MEDIUM_BLOB | TYPE_LONG_BLOB | TYPE_BLOB => {
            buffer.extend_from_slice(&values.get_bytes(row));
            charset
        }
        TYPE_ENUM => {
            buffer.extend_from_slice(values.get_enum(row).name_bytes());
            charset
        }
        TYPE_SET => {
            buffer.extend_from_slice(values.get_set(row).name_bytes());
            charset
        }
        // The collation of JSON type is always binary.
        // To be compatible with MySQL, here we treat it as utf-8.
        TYPE_JSON => {
            BinaryJSON::append_encoded_text(&values.get_bytes(row), buffer)
                .expect("a JSON cell always carries its type code");
            UTF8MB4_DEFAULT_COLLATION_ID
        }
        TYPE_TIDB_VECTOR_FLOAT32 => {
            let _ = write!(buffer, "{}", values.get_vector_float32(row));
            UTF8MB4_DEFAULT_COLLATION_ID
        }
        _ => return Err(InvalidTypeError),
    };
    if !encoder.can_skip_data_encoding(charset) {
        encoder.update_data_encoding(charset);
        if let Cow::Owned(encoded) = encoder.encode_data(&buffer[start..]) {
            buffer.truncate(start);
            buffer.extend_from_slice(&encoded);
        }
    }
    Ok(())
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
