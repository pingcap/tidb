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

//! Complete Rust transcreation of Go `pkg/tablecodec`.
//!
//! The crate sits above the dependency-leaf datum codecs and canonical KV
//! handles, preserving Go's real `util/codec -> kv -> tablecodec` direction.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod table_key;
pub use table_index::{
    clone_datum_by_prefix_len, cut_index_key_refs, datum_with_prefix_len, decode_index_kv_refs,
    encode_truncated_index_key, encode_truncated_index_key_refs,
    generate_index_value_with_columns, skip_index_key_columns, IndexValueHandle,
    decode_current_temp_index_value, decode_index_values_from_columns, decode_temp_index_value_refs,
    render_index_values_from_columns, TempIndexValueElemRef,
};
pub mod tablecodec_errors;
mod table_index;
mod table_row;

pub use table_index::{common_pk_restored_column_ids, cut_common_handle, cut_index_key, cut_index_key_by_ids, decode_handle_in_index_key, decode_handle_in_index_value, decode_index_handle, decode_index_kv, decode_index_kv_ex, decode_int_handle_in_index_value, decode_temp_index_value, encode_handle_in_unique_index_value, filter_overwritten_temp_index_values, generate_index_key, generate_index_value, get_index_key_buffer, get_table_index_key_range, index_key_to_temp_index_key, index_kv_is_unique, index_value_version, is_record_key, is_table_key, split_index_value, temp_index_key_to_index_key, temp_index_value_is_untouched, truncate_index_value, cut_datum_by_prefix_len, reach_prefix_len, truncate_index_values, verify_table_ids_for_ranges, CutIndexValues, HandleStatus, IndexColumn, IndexInfo, IndexValueSegments, TableColumn, TableIndexError, TableInfo, TableKeyRange, TempIndexValue, TempIndexValueElem, TempIndexValueFlag, COMMON_HANDLE_FLAG, INDEX_ID_MASK, INDEX_VERSION_FLAG, PARTITION_ID_FLAG, RESTORE_DATA_FLAG, TEMP_INDEX_KEY_TYPE_BACKFILL, TEMP_INDEX_KEY_TYPE_DELETE, TEMP_INDEX_KEY_TYPE_MERGE, TEMP_INDEX_KEY_TYPE_NONE};
/// Go `tablecodec`'s package `init`: installs the table-ID decoder Go's `kv`
/// package calls through `kv.DecodeTableIDFunc` (the resource-group tagger
/// reads a request's table from its first key), which `kv` cannot import
/// itself. Rust has no package initializers, so every process that sends
/// tagged requests runs this once before the first; it is idempotent.
pub fn init() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        tidb_kv::set_decode_table_id_func(|key| {
            // Go's pre-check, which avoids the noise error log.
            if key.starts_with(table_key::TABLE_PREFIX)
                && key.len() >= table_key::TABLE_SPLIT_KEY_LEN
            {
                table_key::decode_table_id(key)
            } else {
                0
            }
        });
    });
}

pub use table_row::{
    cut_table_row, cut_table_row_refs, decode_column_value, decode_column_value_in_place,
    decode_column_value_into, decode_handle_to_datum_map, decode_owned_table_row_to_map,
    decode_table_row_into_map, decode_table_row_to_map, encode_old_table_row, encode_table_row,
    encode_table_row_with_values, encode_table_value, unflatten_datum, unflatten_datum_in_time_zone, unflatten_datums, TableRowError,
};
