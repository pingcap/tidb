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

//! Go `pkg/server/internal/column`: a result column's protocol metadata
//! (`Info`), its column-definition packet (`Dump`) and the row packets.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use tidb_chunk::row::Row;
use tidb_format_textrow::{
    append_string_value, format_value_text, result_encoder::ResultEncoder, TextColumn, TYPE_DATE,
    TYPE_DATETIME, TYPE_DOUBLE, TYPE_DURATION, TYPE_FLOAT, TYPE_INT24, TYPE_LONG, TYPE_LONGLONG,
    TYPE_NEW_DECIMAL, TYPE_SHORT, TYPE_TIMESTAMP, TYPE_TINY, TYPE_YEAR,
};
use tidb_server_internal_dump::{
    append_length_encoded_bytes, append_length_encoded_with, binary_date_time, binary_time,
    NULL_MARKER,
};
use tidb_terror::MysqlError;

/// Maximum byte length advertised for a column name by TiDB's server.
pub const MAX_COLUMN_NAME_SIZE: usize = 256;

/// MySQL `utf8mb4_bin`, TiDB's default metadata collation.
pub const DEFAULT_COLLATION_ID: u16 = 46;

/// MySQL `binary` collation.
pub const BINARY_DEFAULT_COLLATION_ID: u16 = 63;

/// Maximum advertised width for a LONG BLOB field.
pub const MAX_LONG_BLOB_WIDTH: u32 = 4_294_967_295;

/// MySQL field-type constants used by column metadata.
/// CHAR/STRING.
pub const TYPE_STRING: u8 = 0xfe;
/// VARCHAR.
pub const TYPE_VARCHAR: u8 = 15;
/// VAR_STRING.
pub const TYPE_VAR_STRING: u8 = 0xfd;
/// BIT.
pub const TYPE_BIT: u8 = 16;
/// Legacy NEWDATE.
pub const TYPE_NEW_DATE: u8 = 14;
/// JSON.
pub const TYPE_JSON: u8 = 0xf5;
/// ENUM.
pub const TYPE_ENUM: u8 = 0xf7;
/// SET.
pub const TYPE_SET: u8 = 0xf8;
/// TINY_BLOB.
pub const TYPE_TINY_BLOB: u8 = 0xf9;
/// MEDIUM_BLOB.
pub const TYPE_MEDIUM_BLOB: u8 = 0xfa;
/// LONG_BLOB.
pub const TYPE_LONG_BLOB: u8 = 0xfb;
/// BLOB.
pub const TYPE_BLOB: u8 = 0xfc;
/// TiDB's vector-float32 extension type.
pub const TYPE_TIDB_VECTOR_FLOAT32: u8 = 0xe1;

/// MySQL field flags used by `ColumnInfo`.
pub const BINARY_FLAG: u16 = 1 << 7;
/// ENUM field flag.
pub const ENUM_FLAG: u16 = 1 << 8;
/// SET field flag.
pub const SET_FLAG: u16 = 1 << 11;

/// A default value emitted by `COM_FIELD_LIST` column metadata.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ColumnDefault {
    /// Emit the protocol `NULL` marker.
    Null,
    /// Go TiDB treats `CURRENT_TIMESTAMP` as a protocol NULL default.
    CurrentTimestamp,
    /// Go TiDB treats `CURRENT_DATE` as a protocol NULL default.
    CurrentDate,
    /// Emit these bytes as a length-encoded default string.
    Bytes(Vec<u8>),
    /// Emit UTF-8 text as a length-encoded default string.
    Text(String),
}

/// The serialization-relevant fields of a text-protocol column definition.
///
/// The names are shared strings (Go's are immutable string views): a short
/// name is stored inline and a long one by reference count, so building the
/// column definitions of a result allocates nothing per column.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ColumnInfo {
    /// Database/schema name.
    pub schema: smol_str::SmolStr,
    /// Display table name.
    pub table: smol_str::SmolStr,
    /// Original table name.
    pub org_table: smol_str::SmolStr,
    /// Display column name.
    pub name: smol_str::SmolStr,
    /// Original column name.
    pub org_name: smol_str::SmolStr,
    /// Maximum field width advertised to the client.
    pub column_length: u32,
    /// Column charset/collation identifier.
    pub charset: u16,
    /// MySQL field flags.
    pub flag: u16,
    /// Number of decimal places.
    pub decimal: u8,
    /// MySQL field type code.
    pub type_code: u8,
    /// Optional default used by `dump_with_default`.
    pub default_value: Option<ColumnDefault>,
}

impl ColumnInfo {
    /// Appends a column definition without a default value.
    ///
    /// `encoder` is the connection's `@@character_set_results` policy, which
    /// Go's `Info.Dump` takes for the same reason: the identifier strings in
    /// this packet are METADATA and go out in the result charset, and the
    /// advertised collation id is the result charset's rather than the
    /// column's. Pass [`ResultEncoder::null`] for the unset state.
    pub fn dump(&self, buffer: &mut Vec<u8>, encoder: &ResultEncoder) {
        self.dump_inner(buffer, false, encoder);
    }

    /// Appends a column definition with a length-encoded default value.
    pub fn dump_with_default(&self, buffer: &mut Vec<u8>, encoder: &ResultEncoder) {
        self.dump_inner(buffer, true, encoder);
    }

    fn dump_inner(&self, buffer: &mut Vec<u8>, with_default: bool, encoder: &ResultEncoder) {
        append_length_encoded_bytes(buffer, Some(b"def"));
        // The source implementation truncates only `Name` and `OrgName` for
        // old-client compatibility.  Schema and table identifiers are sent
        // in full; applying the 256-byte alias limit to them changes the
        // metadata packet even though it looks superficially symmetric.
        let append_meta = |buffer: &mut Vec<u8>, bytes: &[u8]| {
            append_length_encoded_bytes(buffer, Some(&encoder.encode_meta(bytes)));
        };
        // A name taken from the client's SQL (an alias, a literal) carries a
        // byte that is not UTF-8 as its `raw_bytes` escape; Go's names are
        // those exact bytes.
        let schema_raw = tidb_hack::raw_bytes::str_to_bytes(&self.schema);
        let table_raw = tidb_hack::raw_bytes::str_to_bytes(&self.table);
        let org_table_raw = tidb_hack::raw_bytes::str_to_bytes(&self.org_table);
        let name_raw = tidb_hack::raw_bytes::str_to_bytes(&self.name);
        let org_name_raw = tidb_hack::raw_bytes::str_to_bytes(&self.org_name);
        append_meta(buffer, schema_raw.as_ref());
        append_meta(buffer, table_raw.as_ref());
        append_meta(buffer, org_table_raw.as_ref());
        append_meta(buffer, self.truncate_name(name_raw.as_ref()));
        append_meta(buffer, self.truncate_name(org_name_raw.as_ref()));

        buffer.push(0x0c);
        let charset_id = encoder.column_charset_id(
            self.dump_charset(),
            tidb_format_textrow::result_encoder::is_string_column_type(self.type_code),
        );
        buffer.extend_from_slice(&charset_id.to_le_bytes());
        buffer.extend_from_slice(&self.dump_length().to_le_bytes());
        buffer.push(dump_type(self.type_code));
        buffer.extend_from_slice(&dump_flag(self.type_code, self.flag).to_le_bytes());
        buffer.push(self.decimal);
        buffer.extend_from_slice(&[0, 0]);

        if with_default {
            match &self.default_value {
                None
                | Some(ColumnDefault::Null)
                | Some(ColumnDefault::CurrentTimestamp)
                | Some(ColumnDefault::CurrentDate) => append_length_encoded_bytes(buffer, None),
                Some(ColumnDefault::Bytes(bytes)) => {
                    append_length_encoded_bytes(buffer, Some(bytes));
                }
                Some(ColumnDefault::Text(text)) => {
                    append_length_encoded_bytes(buffer, Some(text.as_bytes()));
                }
            }
        }
    }

    /// Go `Info.toTextRow`.
    fn to_text_row(&self) -> TextColumn {
        TextColumn {
            table_is_empty: self.table.is_empty(),
            charset: self.charset,
            flag: self.flag,
            decimal: self.decimal,
            type_code: self.type_code,
        }
    }

    fn truncate_name<'a>(&self, name: &'a [u8]) -> &'a [u8] {
        &name[..name.len().min(MAX_COLUMN_NAME_SIZE)]
    }

    fn dump_charset(&self) -> u16 {
        if self.type_code == TYPE_TIDB_VECTOR_FLOAT32 {
            DEFAULT_COLLATION_ID
        } else {
            self.charset
        }
    }

    fn dump_length(&self) -> u32 {
        if self.type_code == TYPE_TIDB_VECTOR_FLOAT32 {
            MAX_LONG_BLOB_WIDTH
        } else {
            self.column_length
        }
    }
}

/// Appends a column definition without a default value.
pub fn dump_column(buffer: &mut Vec<u8>, column: &ColumnInfo, encoder: &ResultEncoder) {
    column.dump(buffer, encoder);
}

/// Appends a column definition including its default value.
pub fn dump_column_with_default(
    buffer: &mut Vec<u8>,
    column: &ColumnInfo,
    encoder: &ResultEncoder,
) {
    column.dump_with_default(buffer, encoder);
}

/// Go `DumpTextRow`: appends `row` in the text protocol, each value behind its
/// length.
///
/// # Errors
/// `ErrInvalidType` for a value of a type the protocol has no form for.
pub fn dump_text_row(
    buffer: &mut Vec<u8>,
    columns: &[ColumnInfo],
    row: Row<'_>,
    encoder: &mut ResultEncoder,
) -> Result<(), MysqlError> {
    assert_eq!(row.len(), columns.len(), "one value for each result column");
    let Some(chunk) = row.chunk() else {
        return Ok(());
    };
    for (column, values) in columns.iter().zip(chunk.column_reads()) {
        if values.is_null(row.idx()) {
            buffer.push(NULL_MARKER);
            continue;
        }
        append_length_encoded_with(buffer, |buffer| {
            format_value_text(buffer, &values, row.idx(), column.to_text_row(), encoder)
        })
        .map_err(|_| invalid_type(column.type_code))?;
    }
    Ok(())
}

/// Go `DumpBinaryRow`: appends `row` in the binary protocol, the NULLs in a
/// bitmap before the values.
///
/// # Errors
/// `ErrInvalidType` for a value of a type the protocol has no form for.
pub fn dump_binary_row(
    buffer: &mut Vec<u8>,
    columns: &[ColumnInfo],
    row: Row<'_>,
    encoder: &mut ResultEncoder,
) -> Result<(), MysqlError> {
    assert_eq!(row.len(), columns.len(), "one value for each result column");
    let null_bitmap = append_binary_row_header(buffer, columns.len());
    let Some(chunk) = row.chunk() else {
        return Ok(());
    };
    let idx = row.idx();
    for (index, (column, values)) in columns.iter().zip(chunk.column_reads()).enumerate() {
        if values.is_null(idx) {
            mark_null(&mut buffer[null_bitmap..], index);
            continue;
        }
        match column.type_code {
            TYPE_TINY => buffer.push(values.get_int64(idx) as u8),
            TYPE_SHORT | TYPE_YEAR => {
                buffer.extend_from_slice(&(values.get_int64(idx) as u16).to_le_bytes());
            }
            TYPE_INT24 | TYPE_LONG => {
                buffer.extend_from_slice(&(values.get_int64(idx) as u32).to_le_bytes());
            }
            TYPE_LONGLONG => buffer.extend_from_slice(&values.get_uint64(idx).to_le_bytes()),
            TYPE_FLOAT => {
                buffer.extend_from_slice(&values.get_float32(idx).to_bits().to_le_bytes());
            }
            TYPE_DOUBLE => {
                buffer.extend_from_slice(&values.get_float64(idx).to_bits().to_le_bytes());
            }
            TYPE_NEW_DECIMAL => append_length_encoded_with(buffer, |buffer| {
                values.get_my_decimal(idx).append_result_string_bytes(buffer);
            }),
            TYPE_DATE | TYPE_DATETIME | TYPE_TIMESTAMP => {
                binary_date_time(buffer, values.get_time(idx));
            }
            TYPE_DURATION => binary_time(buffer, values.get_duration(idx, 0).nanoseconds()),
            type_code => append_length_encoded_with(buffer, |buffer| {
                append_string_value(buffer, &values, idx, type_code, column.charset, encoder)
            })
            .map_err(|_| invalid_type(type_code))?,
        }
    }
    Ok(())
}

/// [`dump_binary_row`] of a row whose columns are all BIGINT, whose values are
/// written into space sized once.
pub fn dump_binary_bigint_row(buffer: &mut Vec<u8>, row: Row<'_>) {
    let null_bitmap = append_binary_row_header(buffer, row.len());
    let Some(chunk) = row.chunk() else {
        return;
    };
    let body = buffer.len();
    buffer.resize(body + row.len() * 8, 0);
    let (header, values) = buffer[null_bitmap..].split_at_mut(body - null_bitmap);
    let mut cells = values.as_chunks_mut::<8>().0.iter_mut();
    for (index, values) in chunk.column_reads().enumerate() {
        if values.is_null(row.idx()) {
            mark_null(header, index);
        } else {
            *cells.next().expect("space for one value per column") =
                values.get_uint64(row.idx()).to_le_bytes();
        }
    }
    let written = (row.len() - cells.len()) * 8;
    buffer.truncate(body + written);
}

/// Appends the OK header and an empty NULL bitmap; the bitmap's offset.
fn append_binary_row_header(buffer: &mut Vec<u8>, columns: usize) -> usize {
    buffer.push(0);
    let null_bitmap = buffer.len();
    buffer.resize(null_bitmap + (columns + 7 + 2) / 8, 0);
    null_bitmap
}

/// The bitmap's first two bits are reserved.
fn mark_null(null_bitmap: &mut [u8], column: usize) {
    null_bitmap[(column + 2) / 8] |= 1 << ((column + 2) % 8);
}

#[cold]
fn invalid_type(type_code: u8) -> MysqlError {
    MysqlError::from_terror(
        &tidb_server_err::ERR_INVALID_TYPE.gen_with_stack(format!("invalid type {type_code}")),
    )
}

/// Returns the metadata flags exposed for a MySQL field type.
pub fn dump_flag(type_code: u8, flag: u16) -> u16 {
    match type_code {
        TYPE_SET => flag | SET_FLAG,
        TYPE_ENUM => flag | ENUM_FLAG,
        TYPE_TIDB_VECTOR_FLOAT32 => flag & !BINARY_FLAG,
        _ => flag,
    }
}

/// Returns the type code advertised in metadata.
pub fn dump_type(type_code: u8) -> u8 {
    match type_code {
        TYPE_SET | TYPE_ENUM => TYPE_STRING,
        TYPE_TIDB_VECTOR_FLOAT32 => TYPE_LONG_BLOB,
        TYPE_TINY_BLOB | TYPE_MEDIUM_BLOB | TYPE_LONG_BLOB => TYPE_BLOB,
        _ => type_code,
    }
}
