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

//! Go `physicalop.PhysPlanPartInfo` (`physical_plan_misc.go:79`).
//!
//! Go attaches one of these to a cop task, to the table scan under it and to
//! the reader above it, built from the DataSource (`buildPhysPlanPartInfo`,
//! `find_best_task.go:90`): `PruningConds` is `ds.AllConds` for EVERY table,
//! partitioned or not, and `Columns` / `ColumnNames` are the table's full
//! column list. Nothing in this port reads it for planning -- dynamic
//! partition access is retained separately -- but the plan cache charges a
//! plan for every copy it holds, so the same values are kept here and shared
//! behind an [`Arc`] the way Go shares the pointer.

use std::sync::Arc;

use tidb_datatype::{FieldName, IdentifierMetadata};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;

use tidb_planner_core_operator_logicalop::DataSource;

/// Go `unsafe.Sizeof(PhysPlanPartInfo{})`.
const GO_EMPTY_PARTITION_INFO_SIZE: i64 = 96;

/// Go `PhysPlanPartInfo`.
#[derive(Clone, Debug, Default)]
pub struct PhysPlanPartInfo {
    /// Go `PruningConds`: kept for a partitioned table, the only reader
    /// (the executor's partition pruning).
    pub pruning_conds: tidb_expr::expression::SharedConditions,
    /// `MemoryUsage` of Go's `PruningConds`, which the plan cache charges for
    /// every table, partitioned or not.
    pub pruning_conds_memory: i64,
    /// Go `PartitionNames`.
    pub partition_names: Vec<IdentifierMetadata>,
    /// Go `Columns`.
    pub columns: Arc<Vec<Column>>,
    /// Go `ColumnNames.MemoryUsage()`: the plan cache's charge for the names
    /// `rule.ReconstructTableColNames` builds, the only thing this port
    /// reads of them.
    pub column_names_memory: i64,
}

impl PhysPlanPartInfo {
    /// Go `buildPhysPlanPartInfo(ds)` (`find_best_task.go:90`) with
    /// `rule.ReconstructTableColNames` (`rule_partition_processor.go:460`):
    /// one name per table column, the extra handle, physical-table-id and
    /// commit-ts columns under their internal names.
    #[must_use]
    pub fn from_data_source(ds: &DataSource) -> Arc<Self> {
        let partitioned = ds
            .table_info
            .as_ref()
            .is_some_and(|info| info.read().get_partition_info().is_some());
        Arc::new(Self {
            pruning_conds: if partitioned { ds.all_conds.clone() } else { Default::default() },
            pruning_conds_memory: ds.all_conds.iter().map(Expression::memory_usage).sum(),
            partition_names: ds
                .partition_names
                .iter()
                .map(|name| IdentifierMetadata::new(name.as_str()))
                .collect(),
            columns: ds.table_columns.clone(),
            column_names_memory: reconstructed_names_memory(ds),
        })
    }

    /// Go `PhysPlanPartInfo.MemoryUsage` (`physical_plan_misc.go:136`).
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        GO_EMPTY_PARTITION_INFO_SIZE
            + self.pruning_conds_memory
            + self
                .partition_names
                .iter()
                .map(IdentifierMetadata::memory_usage)
                .sum::<i64>()
            + self.columns.iter().map(Column::memory_usage).sum::<i64>()
            + self.column_names_memory
    }
}

/// `MemoryUsage` of the names Go `rule.ReconstructTableColNames(ds)` builds
/// (`rule_partition_processor.go:462`), without building them: one name per
/// `TblCols` column with `DBName` and the table's name, the column's own
/// `CIStr` from `Table.DeletableCols()` for both column slots, and for the
/// extra handle, physical-table-id and commit-ts columns their internal name
/// and no `OrigTblName`. A column the table does not hold is Go's error, on
/// which `buildPhysPlanPartInfo` falls back to `ds.OutputNames()`.
fn reconstructed_names_memory(ds: &DataSource) -> i64 {
    // Go `CIStr.MemoryUsage`: two string headers plus both spellings.
    const CI_STR: i64 = 32;
    // `FieldName`'s three flags.
    const FLAGS: i64 = 3;
    let cistr = |original: &str, lower: &str| CI_STR + (original.len() + lower.len()) as i64;
    let lowered = |text: &str| cistr(text, &tidb_hack::go_to_lower_cow(text));
    let table_info = ds.table_info.as_ref().map(|info| info.read());
    let table = table_info
        .as_ref()
        .map_or(CI_STR, |info| cistr(info.name.original(), info.name.lowercase()));
    let database = lowered(&ds.db_name);
    // The table's columns in stored order: `TblCols` follows it, so a cursor
    // finds each name without building a map.
    let infos = table_info.as_ref().map(|info| &info.columns);
    let mut cursor = 0;
    let mut column_name = |id: i64| -> Option<i64> {
        let infos = infos?;
        let count = infos.len();
        for step in 0..count {
            let position = (cursor + step) % count;
            let column = infos.get(position)?;
            let column = column.read();
            if column.id == id {
                cursor = position + 1;
                return Some(cistr(column.name.original(), column.name.lowercase()));
            }
        }
        None
    };
    let mut sum = 0;
    for column in ds.table_columns.iter() {
        let extra = match column.id {
            tidb_model::column::EXTRA_HANDLE_ID => Some(tidb_model::column::EXTRA_HANDLE_NAME),
            tidb_model::column::EXTRA_PHYS_TBL_ID => Some(tidb_model::column::EXTRA_PHYS_TBL_ID_NAME),
            tidb_model::column::EXTRA_COMMIT_TS_ID => Some(tidb_model::column::EXTRA_COMMIT_TS_NAME),
            _ => None,
        };
        sum += match extra {
            Some(name) => CI_STR + 2 * lowered(name) + database + table + FLAGS,
            None => match column_name(column.id) {
                Some(name) => 2 * name + database + 2 * table + FLAGS,
                None => {
                    return ds
                        .base
                        .base
                        .output_names()
                        .iter()
                        .map(FieldName::memory_usage)
                        .sum();
                }
            },
        };
    }
    sum
}

/// Go `(*PhysPlanPartInfo).MemoryUsage` on a possibly nil pointer.
#[must_use]
pub fn part_info_memory_usage(info: Option<&Arc<PhysPlanPartInfo>>) -> i64 {
    info.map_or(0, |info| info.memory_usage())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `ReconstructTableColNames` names every `TblCols` column from
    /// `Table.DeletableCols()`, so a column that pruning dropped from
    /// `ds.Columns` is still charged under its own name.
    #[test]
    fn reconstructed_names_memory_covers_pruned_columns() {
        let mut ds = DataSource::new(Default::default(), 7, "T1");
        let infos: Vec<tidb_model::ColumnInfo> = ["Abc", "d"]
            .iter()
            .enumerate()
            .map(|(offset, name)| tidb_model::ColumnInfo {
                id: offset as i64 + 1,
                name: tidb_ast::CiString::new(*name),
                ..tidb_model::ColumnInfo::default()
            })
            .collect();
        let table_info = ds.table_info.clone().expect("DataSource::new sets the table info");
        table_info.write().columns = infos.into();
        // Pruning kept only the first column.
        ds.columns = table_info.read().columns.iter_deref().take(1).collect();
        let column = |id: i64| {
            let mut column = Column::default();
            column.id = id;
            column
        };
        ds.table_columns = Arc::new(vec![column(1), column(2), column(tidb_model::column::EXTRA_HANDLE_ID)]);
        ds.db_name = "Test".to_owned().into();

        let ci_str = |original: &str, lower: &str| 32 + (original.len() + lower.len()) as i64;
        let (database, table) = (ci_str("Test", "test"), ci_str("T1", "t1"));
        let ordinary = |original: &str, lower: &str| 2 * ci_str(original, lower) + database + 2 * table + 3;
        let handle = 32 + 2 * ci_str("_tidb_rowid", "_tidb_rowid") + database + table + 3;
        assert_eq!(
            PhysPlanPartInfo::from_data_source(&ds).column_names_memory,
            ordinary("Abc", "abc") + ordinary("d", "d") + handle,
        );
    }
}
