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

//! Go `storage.TableSizeStats`'s estimates
//! (`pkg/statistics/handle/storage/table_size_stats.go`; Go master removed
//! the process-wide `cache.TableRowStatsCache` for it) over the statement's
//! catalog: what `information_schema.TABLES` and `PARTITIONS` report as
//! `TABLE_ROWS`, `AVG_ROW_LENGTH`, `DATA_LENGTH` and `INDEX_LENGTH`.
//!
//! Go reads `mysql.stats_meta.count` and the column histograms'
//! `tot_col_size`. The in-process store keeps both in the catalog's table
//! statistics, the same source `SHOW STATS_META` reads; a cluster node hands
//! in its per-statement reads as a [`TableRowStatsSnapshot`]. Either way the tables
//! walked are the statement's own schema.

use tidb_model::{SchemaState, TableInfo};
use tidb_datatype::{UNSPECIFIED_LENGTH, VAR_STORAGE_LEN};

/// `(rows, average row length, data length, index length)`.
pub type StorageEstimate = (u64, u64, u64, u64);

/// Go `cache.TableRowStatsCache`'s two maps as one refresh left them:
/// `stats_meta.count` per physical ID and `tot_col_size` per (physical ID,
/// column ID).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableRowStatsSnapshot {
    /// Go `tableRows`.
    pub table_rows: std::collections::HashMap<i64, u64>,
    /// Go `colLength`.
    pub column_lengths: std::collections::HashMap<(i64, i64), u64>,
}

fn average(data_length: u64, rows: u64) -> u64 {
    if rows == 0 {
        0
    } else {
        data_length / rows
    }
}

/// Where the estimates read a table's row count and column lengths: a
/// node's size cache, or a statistics handle.
pub trait TableSizeSource {
    /// Go `GetTableRows`: `stats_meta.count`, zero without a row.
    fn get_table_rows(&self, physical_id: i64) -> u64;
    /// Go `GetColLength`: the column histogram's `tot_col_size`.
    fn get_col_length(&self, physical_id: i64, column_id: i64) -> u64;
}

impl TableSizeSource for TableRowStatsSnapshot {
    fn get_table_rows(&self, physical_id: i64) -> u64 {
        self.table_rows.get(&physical_id).copied().unwrap_or(0)
    }

    fn get_col_length(&self, physical_id: i64, column_id: i64) -> u64 {
        self.column_lengths
            .get(&(physical_id, column_id))
            .copied()
            .unwrap_or(0)
    }
}

/// Go `TableSizeStats.EstimateDataLength`: a partitioned table sums its
/// partitions' rows and data, and adds their local index lengths to its own
/// global ones.
#[must_use]
pub fn estimate_data_length(source: &dyn TableSizeSource, table: &TableInfo) -> StorageEstimate {
    let mut rows = source.get_table_rows(table.id);
    let (mut data, mut index) = get_data_and_index_length(source, table, table.id, rows);
    if let Some(pi) = table.get_partition_info() {
        rows = 0;
        data = 0;
        for id in pi.read().definitions.map_visible(|definition| definition.id) {
            let partition_rows = source.get_table_rows(id);
            rows = rows.wrapping_add(partition_rows);
            let (partition_data, partition_index) =
                get_data_and_index_length(source, table, id, partition_rows);
            data = data.wrapping_add(partition_data);
            index = index.wrapping_add(partition_index);
        }
    }
    let average = average(data, rows);
    if table.is_sequence() {
        // A sequence is always 1 row regardless of stats.
        rows = 1;
    }
    (rows, average, data, index)
}

/// Go `TableSizeStats.GetDataAndIndexLength`: a fixed-width column costs its
/// storage width per row, a variable-width one its histogram's total size; an
/// index part costs its column's length, or its prefix per row. Global indexes
/// count at the table level, local ones per partition.
pub fn get_data_and_index_length(
    source: &dyn TableSizeSource,
    table: &TableInfo,
    physical_id: i64,
    rows: u64,
) -> (u64, u64) {
    let mut column_lengths = vec![0_u64; table.columns.len()];
    let mut data = 0_u64;
    for (offset, column) in table.columns.iter_deref().enumerate() {
        let column = column.read();
        if column.state != SchemaState::PUBLIC {
            continue;
        }
        let storage_length = column.field_type.storage_length();
        let length = if storage_length == VAR_STORAGE_LEN {
            source.get_col_length(physical_id, column.id)
        } else {
            rows.wrapping_mul(storage_length as u64)
        };
        data = data.wrapping_add(length);
        column_lengths[offset] = length;
    }
    let partitioned = table.get_partition_info().is_some();
    let mut index_length = 0_u64;
    for index in table.indices.iter_deref() {
        let index = index.read();
        if index.state != SchemaState::PUBLIC {
            continue;
        }
        if partitioned && index.global != (table.id == physical_id) {
            continue;
        }
        for index_column in index.columns.iter_deref() {
            let index_column = index_column.read();
            let length = if index_column.length == UNSPECIFIED_LENGTH {
                column_lengths[index_column.offset as usize]
            } else {
                rows.wrapping_mul(index_column.length as u64)
            };
            index_length = index_length.wrapping_add(length);
        }
    }
    (data, index_length)
}

/// Go `tableHistID`: the `(table_id, hist_id)` key of one variable-width
/// column's stored size.
pub type TableHistId = (i64, i64);

/// The restricted-storage boundary Go's information-schema reader reads its
/// size columns through.
pub trait TableStorageStatsProvider: Send + Sync {
    /// Go `storage.GetTableSizeStats`: the row counts of `physical_ids` --
    /// the statement's own tables and partitions -- from `mysql.stats_meta`
    /// and, when `need_col_length`, their column sizes from
    /// `mysql.stats_histograms` (issue 69818). Read per statement; a read
    /// failure is warning-only at the caller.
    fn load_table_row_stats(
        &self,
        physical_ids: &[i64],
        need_col_length: bool,
    ) -> Result<TableRowStatsSnapshot, String>;
}
