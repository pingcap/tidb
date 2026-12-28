// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `pruneAndBuildColPositionInfoForDelete`
//! (`pkg/planner/core/logical_plan_builder.go:5887`): the columns a DELETE's
//! read keeps, and where each written table's columns sit in a row of the
//! read (`physicalop.TblColPosInfo`), which an UPDATE's layout shares.
//!
//! The columns DELETE reads are the handle's and every index's, because
//! removing a record needs nothing else; the rest is pruned from the read, so
//! `delete from t` scans the narrowest covering index. Go declines for a
//! partitioned table, a partial index, a table with an MV log, and
//! (statement-wide) a table another table's foreign key references.

use tidb_model::TableInfoHolder;

use tidb_expr::schema::Schema;
use tidb_exprctx::Columns;
use tidb_hack::go_to_lower;

use tidb_infoschema::table_source::{SourceTable, TableSource};
use super::PlanBuilder;
use tidb_planner_core_operator_physicalop::physical_common_plans::{TblColPosInfo, WrittenTable};
use tidb_planner_util::handle_cols::HandleCols;

/// Go prunes over `DeletableCols()` / `DeletableIndices()`, the columns its
/// DELETE read carries. This read carries Go `Cols()` (the public columns, a
/// column's position its offset); the two agree only while every column is
/// public. During a schema change (a MODIFY COLUMN's changing column, a
/// column being added or dropped) the whole row is kept instead.
fn has_non_public_column(table: &SourceTable) -> bool {
    table
        .table
        .as_ref()
        .is_some_and(|stored| stored.deletable_columns().len() != table.columns.len())
}

/// Go `buildDataSource` reads a DELETE's `DeletableCols()` -- every column
/// -- and `pruneAndBuildColPositionInfoForDelete` then leaves only the
/// handle's and the indexes' columns, unless the table declines pruning (a
/// foreign key in the statement, a partitioned table, an MV log, a partial
/// index). Whether a column a running DDL has not published survives that
/// read, which this read (the public columns only) cannot show; Go
/// `isPointGetConvertableSchema` refuses a point read over such a column.
pub(crate) fn delete_read_keeps_non_public_column(
    table: &SourceTable,
    has_fk: bool,
) -> bool {
    let Some(info) = table.table_info.as_ref() else {
        return false;
    };
    let info = info.read();
    let non_public: Vec<usize> = info
        .columns
        .iter_deref()
        .enumerate()
        .filter(|(_, column)| column.read().state != tidb_model::SchemaState::PUBLIC)
        .map(|(offset, _)| offset)
        .collect();
    if non_public.is_empty() {
        return false;
    }
    if has_fk
        || table.is_partitioned()
        || table.has_mlog()
        || info.indices.iter_deref().any(|index| !index.read().condition_expr_string.is_empty())
    {
        return true;
    }
    let handle = info
        .pk_is_handle
        .then(|| info.get_pk_col_info())
        .flatten()
        .map(|column| column.read().offset as usize);
    non_public.into_iter().any(|offset| {
        Some(offset) == handle
            || info.indices.iter_deref().any(|index| {
                index.read().columns.iter_deref().any(|column| column.read().offset as usize == offset)
            })
    })
}

/// One table a DELETE removes rows from, as the statement named it: the
/// schema and name of the base table, and the name (alias, else table name)
/// its columns carry in the read, in lower case.
#[derive(Clone, Debug)]
pub struct DeleteTarget {
    /// The base table's schema.
    pub database: String,
    /// The base table's stored name.
    pub table: String,
    /// The alias, else the table name, lower-cased (Go `TblName.L`).
    pub visible: String,
}

/// What a DELETE's build is asked to prune its read for.
#[derive(Clone, Debug)]
pub struct DeleteTargets {
    /// The tables to delete from, one entry per distinct source.
    pub targets: Vec<DeleteTarget>,
    /// Whether any target is referenced by a foreign key (Go `hasFK`):
    /// no table is pruned then.
    pub has_fk: bool,
}

/// The column offsets a DELETE of `table` needs (Go
/// `pruneAndBuildSingleTableColPosInfoForDelete`): the handle's and the
/// indexes'. `None` where Go keeps every column
/// (`buildSingleTableColPosInfoForDelete`).
fn delete_needed_columns(table: &SourceTable, has_fk: bool) -> Option<Vec<bool>> {
    let indices = table.table_indices();
    if has_fk
        || table.is_partitioned()
        || table.has_mlog()
        || has_non_public_column(table)
        || indices.iter().any(|index| !index.read().condition_expr_string.is_empty())
    {
        return None;
    }
    let mut needed = vec![false; table.columns.len()];
    if table.pk_is_handle() {
        for offset in &table.handle_col_offsets() {
            needed[*offset] = true;
        }
    }
    for offset in &table.common_handle_col_offsets() {
        needed[*offset] = true;
    }
    for index in &indices {
        for column in index.read().columns.iter_deref() {
            needed[column.read().offset as usize] = true;
        }
    }
    Some(needed)
}

/// Go `initColPosInfo` and what follows it: where the columns of `table` and
/// its handle, at `run` in `schema`, sit in a row of the read once only the
/// columns in `keep` are left. `None` when the read does not carry the table's
/// handle or does not list its columns in order.
pub(super) fn tbl_col_pos_info(
    table: &SourceTable,
    schema: &Schema,
    run: &[usize],
    keep: &[bool],
) -> Option<TblColPosInfo> {
    let position_in_row = |position: usize| keep[position].then(|| keep[..position].iter().filter(|kept| **kept).count());
    let mut extra = None;
    let mut by_offset = vec![None; table.columns.len()];
    for &position in run {
        match schema.columns[position].id {
            tidb_model::column::EXTRA_HANDLE_ID => extra = Some(position),
            // Go always prunes `_tidb_commit_ts` and skips `_tidb_tid`
            // (attached by SelectLock on partitioned tables).
            super::EXTRA_COMMIT_TS_ID | tidb_model::column::EXTRA_PHYS_TBL_ID => {}
            id => {
                let offset = table.columns.iter().position(|column| column.read().id == id)?;
                by_offset[offset] = Some(position);
            }
        }
    }
    let handle = if table.pk_is_handle() {
        vec![by_offset[*table.handle_col_offsets().first()?]?]
    } else if table.is_common_handle() {
        table.common_handle_col_offsets().iter().map(|offset| by_offset[*offset]).collect::<Option<_>>()?
    } else {
        vec![extra?]
    };
    let handle = handle
        .into_iter()
        .map(|position| {
            let mut column = schema.columns[position].clone();
            column.index = position_in_row(position)? as i64;
            Some(column)
        })
        .collect::<Option<Vec<_>>>()?;
    let (kept, positions): (Vec<usize>, Vec<usize>) = by_offset
        .iter()
        .enumerate()
        .filter_map(|(offset, position)| Some((offset, position_in_row((*position)?)?)))
        .unzip();
    // A heap table without an index keeps `_tidb_rowid` alone.
    let start = positions.first().copied().unwrap_or(handle[0].index as usize);
    if !positions.iter().copied().eq(start..start + kept.len()) {
        return None;
    }
    Some(TblColPosInfo {
        tbl_id: table.table_id(),
        start,
        end: start + kept.len(),
        handle_cols: HandleCols::of_table(table.table_info.as_ref()?, handle.into())?,
        kept: (kept.len() < table.columns.len()).then(|| kept.into_boxed_slice()),
    })
}

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `pruneAndBuildColPositionInfoForDelete`: every target keeps the
    /// handle's and its indexes' columns while the other sources are read
    /// whole. Returns the per-column keep decision over `schema` and where
    /// each target sits in the pruned row.
    pub(super) fn prune_and_build_col_position_info_for_delete(
        &self,
        input: &DeleteTargets,
        schema: &Schema,
        names: &[tidb_datatype::FieldName],
    ) -> Option<(Vec<bool>, Vec<WrittenTable>)> {
        let mut keep: Vec<bool> = schema.columns.iter().map(|column| column.id != super::EXTRA_COMMIT_TS_ID).collect();
        let mut runs = Vec::with_capacity(input.targets.len());
        for target in &input.targets {
            let table = self.source.find_table(&target.database, &target.table)?;
            if table.is_memory_table {
                return None;
            }
            let database = go_to_lower(&target.database);
            let run: Vec<usize> = names
                .iter()
                .take(schema.columns.len())
                .enumerate()
                .filter(|(_, name)| {
                    name.names.table.lower == target.visible
                        && (name.names.database.lower.is_empty() || name.names.database.lower == database)
                })
                .map(|(position, _)| position)
                .collect();
            if let Some(needed) = delete_needed_columns(table, input.has_fk) {
                for &position in &run {
                    let id = schema.columns[position].id;
                    if let Some(offset) = table.columns.iter().position(|column| column.read().id == id) {
                        keep[position] = needed[offset];
                    }
                }
            }
            runs.push((table, run));
        }
        let written = input
            .targets
            .iter()
            .zip(runs)
            .map(|(target, (table, run))| {
                Some(WrittenTable {
                    database: table.db_name.as_str().into(),
                    table: table.table_name().into(),
                    alias: (target.visible != *table.table_name()).then(|| target.visible.as_str().into()),
                    partitions: Vec::new(),
                    col_pos: tbl_col_pos_info(table, schema, &run, &keep)?,
                })
            })
            .collect::<Option<Vec<_>>>()?;
        Some((keep, written))
    }
}
