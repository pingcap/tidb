// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use tidb_goruntime::go_hex::decode_string;
use std::collections::HashMap;


use serde_json::{Map, Number, Value};
use tidb_tablecodec::table_key::{decode_index_key, decode_key_head, decode_record_key, KeyHead};
use tidb_rowcodec::ColumnInfo;
use tidb_datatype::{Datum, FieldType, SessionTimeZone};
use tidb_hack::GoToLower;
use tidb_tablecodec::{decode_column_value, decode_index_kv_refs, HandleStatus};

use tidb_table::tables::TableCommon;

#[derive(Clone, Debug)]
struct DecodeColumn {
    id: i64,
    name: String,
    field_type: FieldType,
    is_pk_handle: bool,
}

#[derive(Clone, Debug)]
struct DecodeIndex {
    id: i64,
    columns: Vec<usize>,
}

#[derive(Clone, Debug)]
struct DecodeTable {
    logical_id: i64,
    partitioned: bool,
    columns: Vec<DecodeColumn>,
    common_handle_offsets: Vec<usize>,
    indexes: Vec<DecodeIndex>,
    use_new_collation: bool,
}

impl DecodeTable {
    fn of(table: &TableCommon) -> Self {
        Self {
            logical_id: table.table_id(),
            partitioned: table.partition().is_some(),
            columns: table
                .columns()
                .iter()
                .enumerate()
                .map(|(offset, column)| DecodeColumn {
                    id: column.read().id,
                    name: column.read().name.original().go_to_lower(),
                    field_type: column.read().field_type.clone(),
                    is_pk_handle: table.is_clustered_handle_column(offset),
                })
                .collect(),
            common_handle_offsets: table.common_handle_offsets().to_vec(),
            indexes: table
                .indexes()
                .iter()
                .map(|index| DecodeIndex { id: index.read().id, columns: index.column_offsets.clone() })
                .collect(),
            use_new_collation: table.use_new_collation(),
        }
    }
}

/// Why a key does not decode: the warning Go's `decodeKeyFromString` appends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodeKeyError {
    /// The MySQL error number, 1105 for a plain error.
    pub code: u16,
    /// The warning's text.
    pub message: String,
}

impl From<String> for DecodeKeyError {
    fn from(message: String) -> Self {
        Self { code: 1105, message }
    }
}

/// The tables of one catalog version, as `TIDB_DECODE_KEY` and
/// `TIDB_ENCODE_RECORD_KEY` / `TIDB_ENCODE_INDEX_KEY` look them up: the
/// catalog's own, so evaluation never locks the domain's catalog (planning may
/// hold it while it folds constants).
#[derive(Clone, Debug, Default)]
pub struct TidbDecodeKeySnapshot {
    databases: std::sync::Arc<crate::CatalogMap<std::sync::Arc<crate::Database>>>,
    /// `databases`' tables by their own and their partitions' IDs, indexed by
    /// the first lookup that needs one.
    by_id: tidb_goruntime::sync::OnceLock<std::sync::Arc<HashMap<i64, std::sync::Arc<TableCommon>>>>,
    lazy: Option<crate::infoschema_v2::InfoSchemaV2>,
}

impl TidbDecodeKeySnapshot {
    pub(crate) fn new(
        databases: std::sync::Arc<crate::CatalogMap<std::sync::Arc<crate::Database>>>,
        lazy: Option<crate::infoschema_v2::InfoSchemaV2>,
    ) -> Self {
        Self { databases, by_id: Default::default(), lazy }
    }

    /// Go `is.TableByName(db, table)` over this version: the table entry.
    #[must_use]
    pub fn table_by_name(&self, database: &str, table: &str) -> Option<std::sync::Arc<crate::TableEntry>> {
        let held = self.databases.get(&database.go_to_lower()).and_then(|held| held.tables.get(&table.go_to_lower()));
        if let Some(entry) = held {
            return Some(std::sync::Arc::clone(entry));
        }
        let reader = self.lazy.as_ref()?;
        reader.table_by_name(database, table, Some(false)).ok().map(|cached| std::sync::Arc::clone(&cached.table))
    }

    /// The table of this version whose ID, or whose partition's, is `id`; one
    /// the lazy reader would load is not among them.
    pub(crate) fn table_by_id(&self, id: i64) -> Option<&std::sync::Arc<TableCommon>> {
        self.by_id
            .get_or_init(|| {
                let mut by_id = HashMap::new();
                for entry in self.databases.values().flat_map(|database| database.tables.values()) {
                    let crate::TableEntry::Kv(table) = &**entry else { continue };
                    by_id.insert(table.table_id(), std::sync::Arc::clone(table));
                    if let Some(pi) = table.read_meta().get_partition_info() {
                        for id in pi.read().definitions.map_visible(|definition| definition.id) {
                            by_id.insert(id, std::sync::Arc::clone(table));
                        }
                    }
                }
                std::sync::Arc::new(by_id)
            })
            .get(&id)
    }

    /// Go `findTableByTblOrPartID`: the table a key's physical ID names.
    fn decode_table(&self, physical_table_id: i64) -> Option<DecodeTable> {
        if let Some(table) = self.table_by_id(physical_table_id) {
            return Some(DecodeTable::of(table));
        }
        let reader = self.lazy.as_ref()?;
        let logical_id = reader.table_id_by_partition_id(physical_table_id).unwrap_or(physical_table_id);
        match reader.table_by_id(logical_id, Some(false))?.table.as_ref() {
            crate::TableEntry::Kv(table) => Some(DecodeTable::of(table)),
            _ => None,
        }
    }

    /// Decodes the hexadecimal argument using the statement's catalog and time zone.
    ///
    /// # Errors
    /// The warning Go's `decodeKeyFromString` appends.
    pub fn decode(&self, input: &[u8], zone: &SessionTimeZone) -> Result<Vec<u8>, DecodeKeyError> {
        let mut key = decode_string(input).map_err(|_| {
            // Go names the key by the bytes before the first bad digit.
            invalid_key(&input.chunks(2).map_while(|pair| decode_string(pair).ok()).flatten().collect::<Vec<_>>())
        })?;
        if let Ok((_, decoded)) = tidb_codec::decode_bytes(&key) {
            key = decoded;
        }
        let physical_table_id = tidb_tablecodec::table_key::decode_table_id(&key);
        if physical_table_id <= 0 {
            return Err(invalid_key(&key).into());
        }
        let table = self.decode_table(physical_table_id);
        let table = table.as_ref();
        let output = if tidb_tablecodec::is_record_key(&key) {
            decode_record(&key, physical_table_id, table, zone)?
        } else if tidb_tablecodec::table_key::is_index_key(&key) {
            decode_index(&key, physical_table_id, table, zone)?
        } else if tidb_tablecodec::is_table_key(&key) {
            decode_table(physical_table_id, table)
        } else {
            return Err(invalid_key(&key).into());
        };
        serde_json::to_vec(&Value::Object(output)).map_err(|error| error.to_string().into())
    }
}

fn decode_record(
    key: &[u8],
    physical_table_id: i64,
    table: Option<&DecodeTable>,
    zone: &SessionTimeZone,
) -> Result<Map<String, Value>, DecodeKeyError> {
    let (_, handle) = decode_record_key(key).map_err(|error| DecodeKeyError {
        code: error.mysql_error_code(),
        message: invalid_record_key(key),
    })?;
    let mut output = Map::new();
    if let Some(value) = handle.int_value() {
        let table_id = add_table_ids(&mut output, physical_table_id, table);
        output.insert("table_id".to_owned(), Value::String(table_id.to_string()));
        let handle_name = table
            .and_then(|table| table.columns.iter().find(|column| column.is_pk_handle))
            .map_or("_tidb_rowid", |column| column.name.as_str());
        output.insert(handle_name.to_owned(), Value::Number(Number::from(value)));
        return Ok(output);
    }

    let Some(table) = table else {
        output.insert("handle".to_owned(), Value::String(handle.to_string()));
        output.insert(
            "table_id".to_owned(),
            Value::Number(Number::from(physical_table_id)),
        );
        return Ok(output);
    };
    if table.common_handle_offsets.is_empty() {
        return Err(format!(
            "primary key not found when decoding record key: {}",
            tidb_goruntime::go_hex::encode_uppercase_to_string(key)
        )
        .into());
    }
    let encoded = handle
        .encoded_columns()
        .map_err(|error| error.to_string())?;
    if encoded.len() != table.common_handle_offsets.len() {
        return Err("primary key length not match handle columns number in key".to_owned().into());
    }
    let mut values = Map::new();
    for (encoded, offset) in encoded.iter().zip(&table.common_handle_offsets) {
        let column = table.columns.get(*offset).ok_or_else(|| {
            format!(
                "column not found when decoding record key: {}",
                tidb_goruntime::go_hex::encode_uppercase_to_string(key)
            )
        })?;
        // Go `DecodeHandleToDatumMap`: the handle holds only the sort key.
        if column.field_type.need_restored_data_with_collation(table.use_new_collation) {
            continue;
        }
        let datum = decode_column_value(encoded, &column.field_type, Some(zone))
            .map_err(|error| error.to_string())?;
        values.insert(column.name.clone(), datum_json(&datum)?);
    }
    let table_id = add_table_ids(&mut output, physical_table_id, Some(table));
    output.insert("handle".to_owned(), Value::Object(values));
    output.insert("table_id".to_owned(), Value::Number(Number::from(table_id)));
    Ok(output)
}

fn decode_index(
    key: &[u8],
    physical_table_id: i64,
    table: Option<&DecodeTable>,
    zone: &SessionTimeZone,
) -> Result<Map<String, Value>, String> {
    let index_id = match decode_key_head(key) {
        Ok(KeyHead::Index { index_id, .. }) => index_id,
        _ => return Err(format!("invalid record/index key: {}", tidb_goruntime::go_hex::encode_uppercase_to_string(key))),
    };
    let mut output = Map::new();
    if let Some(table) = table {
        let index = table
            .indexes
            .iter()
            .find(|index| index.id == index_id)
            .ok_or_else(|| {
                format!(
                    "index not found when decoding index key: {}",
                    tidb_goruntime::go_hex::encode_uppercase_to_string(key)
                )
            })?;
        let columns = index
            .columns
            .iter()
            .map(|offset| {
                let column = table
                    .columns
                    .get(*offset)
                    .ok_or("invalid index column offset")?;
                Ok(ColumnInfo {
                    id: column.id,
                    is_pk_handle: column.is_pk_handle,
                    virtual_generated: false,
                    field_type: column.field_type.clone(),
                })
            })
            .collect::<Result<Vec<_>, &str>>()
            .map_err(str::to_owned)?;
        let encoded = decode_index_kv_refs(
            table.use_new_collation,
            key,
            &[0],
            columns.len(),
            HandleStatus::NotNeeded,
            &columns,
        )
        .map_err(|error| error.to_string())?;
        let mut values = Map::new();
        for ((encoded, offset), column) in encoded.iter().zip(&index.columns).zip(&columns) {
            let datum = decode_column_value(encoded, &column.field_type, Some(zone))
                .map_err(|error| error.to_string())?;
            let name = &table.columns[*offset].name;
            values.insert(name.clone(), datum_json(&datum)?);
        }
        let table_id = add_table_ids(&mut output, physical_table_id, Some(table));
        output.insert("index_id".to_owned(), Value::Number(Number::from(index_id)));
        output.insert("index_vals".to_owned(), Value::Object(values));
        output.insert("table_id".to_owned(), Value::Number(Number::from(table_id)));
        return Ok(output);
    }

    let (_, _, values) =
        decode_index_key(key).map_err(|_| format!("invalid index key: {}", tidb_goruntime::go_hex::encode_uppercase_to_string(key)))?;
    output.insert("index_id".to_owned(), Value::Number(Number::from(index_id)));
    output.insert("index_vals".to_owned(), Value::String(values.join(", ")));
    output.insert(
        "table_id".to_owned(),
        Value::Number(Number::from(physical_table_id)),
    );
    Ok(output)
}

fn decode_table(physical_table_id: i64, table: Option<&DecodeTable>) -> Map<String, Value> {
    let mut output = Map::new();
    let table_id = add_table_ids(&mut output, physical_table_id, table);
    output.insert("table_id".to_owned(), Value::Number(Number::from(table_id)));
    output
}

fn add_table_ids(
    output: &mut Map<String, Value>,
    physical_table_id: i64,
    table: Option<&DecodeTable>,
) -> i64 {
    let Some(table) = table else {
        return physical_table_id;
    };
    if table.partitioned {
        output.insert(
            "partition_id".to_owned(),
            Value::Number(Number::from(physical_table_id)),
        );
    }
    table.logical_id
}

fn datum_json(datum: &Datum) -> Result<Value, String> {
    if datum.is_null() {
        return Ok(Value::Null);
    }
    let bytes = datum.sql_bytes().map_err(|error| error.to_string())?;
    Ok(Value::String(String::from_utf8_lossy(&bytes).into_owned()))
}

/// Go `tablecodec.DecodeRecordKey`'s `errInvalidRecordKey` text: the key and,
/// for a common handle, why its first undecodable column fails.
fn invalid_record_key(key: &[u8]) -> String {
    let mut message = format!("invalid record key - \"{}\"", tidb_goruntime::go_hex::encode_uppercase_to_string(key).to_lowercase());
    let mut encoded = key.get((tidb_tablecodec::table_key::RECORD_ROW_KEY_LEN - 8)..).unwrap_or_default();
    while !encoded.is_empty() {
        match tidb_codec::decode_one(encoded) {
            Ok((remain, _)) => encoded = remain,
            Err(error) => {
                message.push_str(&format!(" {error}"));
                break;
            }
        }
    }
    message
}

fn invalid_key(key: &[u8]) -> String {
    format!("invalid key: {}", tidb_goruntime::go_hex::encode_uppercase_to_string(key))
}

#[cfg(test)]
mod tests {
    use super::*;

    const UTC: SessionTimeZone = SessionTimeZone::Fixed {
        name: std::borrow::Cow::Borrowed(""),
        offset_secs: 0,
    };

    fn decoded(input: &str) -> String {
        String::from_utf8(
            TidbDecodeKeySnapshot::default()
                .decode(input.as_bytes(), &UTC)
                .unwrap(),
        )
        .unwrap()
    }

    #[test]
    fn generic_go_vectors() {
        assert_eq!(
            decoded("74800000000000002B5F72800000000000A5D3"),
            r#"{"_tidb_rowid":42451,"table_id":"43"}"#
        );
        assert_eq!(
            decoded("74800000000000ffff5f7205bff199999999999a013131000000000000f9"),
            r#"{"handle":"{1.1, 11}","table_id":65535}"#
        );
        assert_eq!(
            decoded("7480000000000000695F698000000000000001038000000000004E20"),
            r#"{"index_id":1,"index_vals":"20000","table_id":105}"#
        );
        assert_eq!(
            decoded("7480000000000000FF4700000000000000F8"),
            r#"{"table_id":71}"#
        );
    }

    #[test]
    fn malformed_hex_reports_only_the_decoded_prefix() {
        assert_eq!(
            TidbDecodeKeySnapshot::default()
                .decode(b"7480xx", &UTC)
                .unwrap_err()
                .message,
            "invalid key: 7480"
        );
    }
}
