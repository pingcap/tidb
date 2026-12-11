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

use tidb_datatype::{UNSPECIFIED_LENGTH, VAR_STORAGE_LEN};
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_table::tables::TableCommon;

/// `(rows, average row length, data length, index length)`.
pub type StorageEstimate = (u64, u64, u64, u64);

/// One table's estimates: the logical table, then each partition.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableStorageEstimate {
    /// The logical table ID.
    pub table_id: i64,
    /// Go `EstimateDataLength` for the table.
    pub table: StorageEstimate,
    /// The per-partition values Go's `PARTITIONS` reader computes.
    pub partitions: Vec<(i64, StorageEstimate)>,
}

/// The estimates of every stored table in `catalog` -- the statement's own
/// schema -- from a node's size cache. Go's `TABLES` and `PARTITIONS`
/// readers walk the statement's InfoSchema and ask
/// `cache.TableRowStatsCache` for each physical ID.
#[must_use]
pub fn table_storage_estimates_from_row_stats(
    catalog: &SessionExtendedInfoSchema,
    row_stats: &TableRowStatsSnapshot,
) -> Vec<TableStorageEstimate> {
    estimates_from(catalog, row_stats)
}

/// Every physical table ID in `catalog`: each stored table and each of its
/// partitions, the IDs Go's readers refresh the size cache for
/// (`updateStatsCacheIfNeed`).
#[must_use]
pub fn physical_table_ids(catalog: &SessionExtendedInfoSchema) -> Vec<i64> {
    let mut ids = Vec::new();
    for database in catalog.database_names() {
        for name in catalog.table_names(&database).unwrap_or_default() {
            let Some(tidb_infoschema::TableEntry::Kv(table)) = catalog.table_in(&database, &name)
            else {
                continue;
            };
            ids.push(table.table_id());
            if let Some(pi) = table.meta().read().get_partition_info() {
                ids.extend(
                    pi.read()
                        .definitions
                        .map_visible(|definition| definition.id),
                );
            }
        }
    }
    ids
}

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

/// The estimates of every stored table in `catalog` from `source`.
#[must_use]
pub fn estimates_from(
    catalog: &SessionExtendedInfoSchema,
    source: &dyn TableSizeSource,
) -> Vec<TableStorageEstimate> {
    let stats = SizeStats { source };
    let mut estimates = Vec::new();
    for database in catalog.database_names() {
        for name in catalog.table_names(&database).unwrap_or_default() {
            let Some(tidb_infoschema::TableEntry::Kv(table)) = catalog.table_in(&database, &name)
            else {
                continue;
            };
            let partitions = table
                .meta()
                .read()
                .get_partition_info()
                .map(|pi| {
                    pi.read()
                        .definitions
                        .map_visible(|definition| definition.id)
                        .into_iter()
                        .map(|id| {
                            let rows = stats.table_rows(id);
                            let (data, index) = stats.data_and_index_length(table, id, rows);
                            (id, (rows, average(data, rows), data, index))
                        })
                        .collect()
                })
                .unwrap_or_default();
            estimates.push(TableStorageEstimate {
                table_id: table.table_id(),
                table: stats.estimate_data_length(table),
                partitions,
            });
        }
    }
    estimates
}

fn average(data_length: u64, rows: u64) -> u64 {
    if rows == 0 {
        0
    } else {
        data_length / rows
    }
}

/// Where Go's `GetTableRows` and `GetColLength` read from.
/// Where the estimates read a table's row count and column lengths: a
/// node's size cache, or a statistics handle.
pub trait TableSizeSource {
    /// Go `GetTableRows`: `stats_meta.count`, zero without a row.
    fn table_rows(&self, physical_id: i64) -> u64;
    /// Go `GetColLength`: the column histogram's `tot_col_size`.
    fn column_length(&self, physical_id: i64, column_id: i64) -> u64;
}

impl TableSizeSource for TableRowStatsSnapshot {
    fn table_rows(&self, physical_id: i64) -> u64 {
        self.table_rows.get(&physical_id).copied().unwrap_or(0)
    }

    fn column_length(&self, physical_id: i64, column_id: i64) -> u64 {
        self.column_lengths
            .get(&(physical_id, column_id))
            .copied()
            .unwrap_or(0)
    }
}

/// Go `TableSizeStats` over one size source.
struct SizeStats<'a> {
    source: &'a dyn TableSizeSource,
}

impl SizeStats<'_> {
    fn table_rows(&self, physical_id: i64) -> u64 {
        self.source.table_rows(physical_id)
    }

    fn column_length(&self, physical_id: i64, column_id: i64) -> u64 {
        self.source.column_length(physical_id, column_id)
    }

    /// Go `EstimateDataLength`: a partitioned table sums its partitions'
    /// rows and data, and adds their local index lengths to its own global
    /// ones.
    fn estimate_data_length(&self, table: &TableCommon) -> StorageEstimate {
        let mut rows = self.table_rows(table.table_id());
        let (mut data, mut index) = self.data_and_index_length(table, table.table_id(), rows);
        if let Some(pi) = table.meta().read().get_partition_info() {
            rows = 0;
            data = 0;
            for id in pi
                .read()
                .definitions
                .map_visible(|definition| definition.id)
            {
                let partition_rows = self.table_rows(id);
                rows = rows.wrapping_add(partition_rows);
                let (partition_data, partition_index) =
                    self.data_and_index_length(table, id, partition_rows);
                data = data.wrapping_add(partition_data);
                index = index.wrapping_add(partition_index);
            }
        }
        (rows, average(data, rows), data, index)
    }

    /// Go `GetDataAndIndexLength`: a fixed-width column costs its storage
    /// width per row, a variable-width one its histogram's total size; an
    /// index part costs its column's length, or its prefix per row. Global
    /// indexes count at the table level, local ones per partition.
    fn data_and_index_length(
        &self,
        table: &TableCommon,
        physical_id: i64,
        rows: u64,
    ) -> (u64, u64) {
        let mut column_lengths = vec![0_u64; table.columns().len()];
        let mut data = 0_u64;
        for (offset, column) in table.columns().iter().enumerate() {
            let storage_length = column.read().field_type.storage_length();
            let length = if storage_length == VAR_STORAGE_LEN {
                self.column_length(physical_id, column.read().id)
            } else {
                rows.wrapping_mul(storage_length as u64)
            };
            data = data.wrapping_add(length);
            column_lengths[offset] = length;
        }
        let partitioned = table.partition().is_some();
        let mut index = 0_u64;
        for kv_index in table.indexes() {
            if partitioned {
                if kv_index.read().global && table.table_id() != physical_id {
                    continue;
                }
                if !kv_index.read().global && table.table_id() == physical_id {
                    continue;
                }
            }
            for (position, offset) in kv_index.column_offsets.iter().enumerate() {
                let prefix = kv_index.prefix_length(position);
                let length = if prefix == UNSPECIFIED_LENGTH {
                    column_lengths.get(*offset).copied().unwrap_or(0)
                } else {
                    rows.wrapping_mul(prefix as u64)
                };
                index = index.wrapping_add(length);
            }
        }
        (data, index)
    }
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
