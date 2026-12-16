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
//! (`Info`) and its column-definition packet (`Dump`).

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use tidb_server_internal_dump::append_length_encoded_bytes;
use tidb_format_textrow::result_encoder::ResultEncoder;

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
            match encoder.encode_meta_cow(bytes) {
                Ok(encoded) => append_length_encoded_bytes(buffer, Some(encoded.as_ref())),
                Err(_) => append_length_encoded_bytes(buffer, Some(bytes)),
            }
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
