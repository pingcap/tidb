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

//! Go `pkg/ddl`'s reorganization diagnostics: `updateColumnWorker`'s
//! `reformatErrors` (`pkg/ddl/column.go`), for the column reorganization
//! ([`crate::table_backfill::KvTableBackfill::update_column_batch`]).

use tidb_datatype::Datum;

/// Go `ddlutil.GenKeyExistsErr`: the duplicated index entry as `ErrKeyExists`,
/// its values read back from the entry, or the raw key when it does not decode.
#[must_use]
pub fn gen_key_exists_err(
    mut key: &[u8],
    value: &[u8],
    index: &tidb_model::IndexInfo,
    table: &tidb_model::TableInfo,
) -> tidb_terror::TerrorError {
    // A leading 'x' is the keyspace prefix.
    if key.len() > 4
        && key[0] == b'x'
        && !tidb_config::config_tree::config::get_global_keyspace_name().is_empty()
    {
        key = &key[4..];
    }
    let index_name = format!("{}.{}", table.name.original(), index.name.original());
    let text = tidb_table::tables::index_entries::gen_index_value_from_index(
        tidb_datatype::new_collation_enabled(),
        key,
        value,
        table,
        index,
    )
    .map(|values| values.join(&b'-'))
    .unwrap_or_else(|error| {
        use tidb_goruntime::go_hex::encode_to_string;
        tidb_ddl_logutil::ddl_logger().warn(
            "decode index key value / column value failed",
            &[
                tidb_log::Field::string("index", index_name.as_str()),
                tidb_log::Field::string("key", encode_to_string(key)),
                tidb_log::Field::string("value", encode_to_string(value)),
                tidb_log::Field::string("error", error.into_mysql_error().to_string()),
            ],
        );
        key.to_vec()
    });
    tidb_kv::kv_errors::ERR_KEY_EXISTS
        .fast_gen_by_args(&[tidb_goruntime::decode_go_utf8_lossy(&text).into(), index_name.into()])
}

/// Go `updateColumnWorker.reformatErrors`: a truncation or too-long value
/// names the OLD column and the old value, as does an out-of-range one; other
/// errors keep their own text.
pub fn reformat_errors(
    error: tidb_terror::MysqlError,
    old_column: &str,
    old_value: &Datum,
) -> tidb_terror::MysqlError {
    let value = || {
        // Go prints the datum's bytes; one that is not UTF-8 reaches the
        // client as U+FFFD.
        old_value
            .sql_bytes()
            .map(|bytes| tidb_goruntime::decode_go_utf8_lossy(bytes.as_slice()))
            .unwrap_or_default()
    };
    match error.code {
        tidb_errno::errcode::WarnDataTruncated
        | tidb_errno::errcode::ErrDataTooLong => tidb_terror::MysqlError::from_terror(
            &tidb_datatype::types_errors::ERR_TRUNCATED.gen_with_stack(format!(
                "Data truncated for column '{old_column}', value is '{}'",
                value()
            )),
        ),
        tidb_errno::errcode::ErrWarnDataOutOfRange => {
            tidb_terror::MysqlError::from_terror(
                &tidb_datatype::types_errors::ERR_WARN_DATA_OUT_OF_RANGE.gen_with_stack(
                    format!(
                        "Out of range value for column '{old_column}', the value is '{}'",
                        value()
                    ),
                ),
            )
        }
        _ => error,
    }
}
