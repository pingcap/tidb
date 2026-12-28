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

//! Go `pkg/executor/update.go`: `UpdateExec`, which writes the rows of one
//! table or of a join. The read, where each written table's columns sit in
//! one of its rows (`TblColPosInfos`), and every assignment's expression are
//! the planner's (`buildUpdate`).
//!
//! * **`SET`.** Every assignment reads the row as the statement found it, so
//!   `SET a = 100, b = a` stores the original `a` in `b`.
//! * **Rows an outer join did not match.** A target whose side of the joined
//!   row is all NULL has no row to write (`unmatchedOuterRow`).
//! * **A row reached twice.** Each target position writes a row's change
//!   once (`updatedRowKeys`); aliases of one table see each other's changes
//!   (`mergedRowData`).
//! * A `RETURNING` clause is parsed and ignored, as in Go.

use std::sync::Arc;

use tidb_datatype::Datum;
use tidb_driver_error::{DriverError, ExecError};
use tidb_expr::expression::Expression;
use tidb_infoschema::{SessionExtendedInfoSchema, TableEntry};
use tidb_planner_core_operator_physicalop::physical_common_plans::WrittenTable;
use tidb_planner_core_operator_physicalop::{ExecMemo, PhysicalDmlRoot, UpdateAssign};
use tidb_table::tables::{TableCommon, TableHandle};

use crate::driver::dml::update_record::UpdateRecords;
use crate::driver::dml::{kv_column_metadata, ColumnDefaultMeta, MLogTables, PreparedOnUpdateNow};
use crate::driver::write_cast::{handle_update_error, update_generated_offsets, GeneratedWrite};
use crate::insert_common::{CollectAllocatorStats, CollectSnapshotStats};

/// Go `UpdateExec`'s result: the rows it matched (its `setMessage` input)
/// and its foreign-key checks and cascades; its affected rows are the
/// statement's (`StmtCtx.AffectedRows`).
pub(crate) struct UpdateWritten {
    pub(crate) matched: u64,
    pub(crate) fk: crate::foreign_key::WithForeignKeyTrigger,
}

/// Go `UpdateExec.setMessage`, from its `Close`: `Changed` is the
/// statement's updated rows, its foreign-key cascades' included.
pub(crate) fn set_message(ctx: &crate::StmtContext, matched: u64) {
    ctx.set_message(format!(
        "Rows matched: {matched}  Changed: {}  Warnings: {}",
        ctx.updated_rows(),
        ctx.warning_count()
    ));
}

/// Go `updateRuntimeStats` as `UpdateExec.Close` registers it on its plan.
pub(crate) struct RegisteredUpdateRuntimeStats(pub(crate) UpdateRuntimeStats);

impl tidb_execdetails::RuntimeStats for RegisteredUpdateRuntimeStats {
    fn string(&self) -> String {
        self.0.string()
    }

    /// Go `updateRuntimeStats.Merge`: the snapshot stats; the allocator
    /// stats are kept, not merged.
    fn merge(&mut self, other: &dyn tidb_execdetails::RuntimeStats) {
        let Some(other) = other.as_any().downcast_ref::<Self>() else {
            return;
        };
        self.0.snapshot.merge(&other.0.snapshot);
    }

    /// Go `updateRuntimeStats.Clone`.
    fn clone_box(&self) -> Box<dyn tidb_execdetails::RuntimeStats> {
        Box::new(Self(UpdateRuntimeStats {
            snapshot: Arc::new((*self.0.snapshot).clone()),
            allocator: Arc::new(self.0.allocator.clone_stats()),
        }))
    }

    fn tp(&self) -> i32 {
        tidb_execdetails::TP_UPDATE_RUNTIME_STATS
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// Go `updateRuntimeStats` (`pkg/executor/update.go`): the RPCs an
/// `UpdateExec`'s snapshot sent while it wrote, and what its auto-ID
/// rebases did.
#[derive(Default)]
pub(crate) struct UpdateRuntimeStats {
    snapshot: Arc<tikv_client::SnapshotRuntimeStats>,
    allocator: Arc<tidb_autoid::AllocatorRuntimeStats>,
}

impl UpdateRuntimeStats {
    /// Go `updateRuntimeStats.String`.
    pub(crate) fn string(&self) -> String {
        [self.snapshot.to_string(), self.allocator.to_string()]
            .into_iter()
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// Go `UpdateExec.Next`'s `context.WithValue(ctx,
/// autoid.AllocatorRuntimeStatsCtxKey, e.stats.AllocatorRuntimeStats)` for
/// the whole update, its `snap.SetOption(kv.CollectRuntimeStats,
/// e.stats.SnapshotRuntimeStats)` once each source chunk is read
/// ([`Self::before_write`]), and `Close`'s reset of both.
pub(crate) struct CollectUpdateStats<'a> {
    ctx: &'a crate::StmtContext,
    stats: Option<&'a UpdateRuntimeStats>,
    snapshot: Option<CollectSnapshotStats<'a>>,
    _allocator: Option<CollectAllocatorStats<'a>>,
}

impl<'a> CollectUpdateStats<'a> {
    pub(crate) fn install(ctx: &'a crate::StmtContext, stats: Option<&'a UpdateRuntimeStats>) -> Self {
        let allocator = stats.map(|stats| CollectAllocatorStats::install(ctx, &stats.allocator));
        Self { ctx, stats, snapshot: None, _allocator: allocator }
    }

    /// The source rows are read: the writes that follow collect their
    /// snapshot RPCs into the update's stats.
    pub(crate) fn before_write(&mut self) {
        if let Some(stats) = self.stats {
            // The previous collection ends before the next one starts.
            self.snapshot = None;
            self.snapshot = Some(CollectSnapshotStats::install(self.ctx, &stats.snapshot));
        }
    }
}

/// How many times an UPDATE read a target's [`UpdateTableMeta`] in this
/// process.
#[cfg(any(test, feature = "test-util"))]
static UPDATE_TABLE_META_BUILDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How many times an UPDATE built its target's [`UpdateTableMeta`] in this
/// process (a cached plan over an unchanged table builds it once).
#[must_use]
#[cfg(any(test, feature = "test-util"))]
pub fn update_table_meta_builds() -> u64 {
    UPDATE_TABLE_META_BUILDS.load(std::sync::atomic::Ordering::Relaxed)
}

/// What an UPDATE reads off a table it writes: the table (Go
/// `tblID2table`'s) and its columns, which assignment offsets address.
struct UpdateTableMeta {
    table: Arc<TableCommon>,
    columns: Vec<ColumnDefaultMeta>,
}

/// The [`UpdateTableMeta`] of each target, the same for every execution of a
/// plan over the same tables: kept in the plan's [`ExecMemo`] and used again
/// while the catalog still holds those tables (row writes do not replace
/// them, a schema change does).
struct UpdateTableMetas(Vec<UpdateTableMeta>);

impl UpdateTableMetas {
    fn of(
        written: &[WrittenTable],
        catalog: &SessionExtendedInfoSchema,
        memo: &ExecMemo,
    ) -> Result<Arc<Self>, DriverError> {
        if let Some(kept) = memo.get::<Self>() {
            let same = kept.0.len() == written.len()
                && kept.0.iter().zip(written).all(|(meta, written)| {
                    matches!(
                        catalog.get_in(&written.database, &written.table),
                        Some(TableEntry::Kv(table)) if Arc::ptr_eq(table, &meta.table)
                    )
                });
            if same {
                return Ok(kept);
            }
        }
        let metas = written
            .iter()
            .map(|written| {
                #[cfg(any(test, feature = "test-util"))]
                UPDATE_TABLE_META_BUILDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let table = written_table(written, catalog)?;
                Ok(UpdateTableMeta {
                    table: Arc::clone(table),
                    columns: table.columns().iter().map(kv_column_metadata).collect(),
                })
            })
            .collect::<Result<_, DriverError>>()?;
        let metas = Arc::new(Self(metas));
        memo.set(Arc::clone(&metas));
        Ok(metas)
    }
}

/// The table a plan's [`WrittenTable`] names.
pub(crate) fn written_table<'a>(
    written: &WrittenTable,
    catalog: &'a SessionExtendedInfoSchema,
) -> Result<&'a Arc<TableCommon>, DriverError> {
    match catalog.get_in(&written.database, &written.table) {
        Some(TableEntry::Kv(table)) => Ok(table),
        Some(_) => Err(DriverError::unsupported("a written table is not a base table")),
        None => Err(DriverError::from(tidb_infoschema::err_table_not_exists(&written.database, &written.table))),
    }
}

/// The handle of `written`'s row in a row of the read.
pub(crate) fn build_handle(
    written: &WrittenTable,
    zone: &tidb_datatype::SessionTimeZone,
    row: &[Datum],
) -> Result<tidb_kv::Handle, DriverError> {
    let handle = written.col_pos.handle_cols.build_handle_by_datums(zone, row);
    handle.map_err(|error| crate::driver::dml::kv_write_error(tidb_table::tables::KvTableError::Encode(error.to_string())))
}

/// One entry of Go `UpdateExec.tblColPosInfos` with the state `UpdateExec`
/// keeps per position.
struct UpdateTarget<'a> {
    written: &'a WrittenTable,
    meta: &'a UpdateTableMeta,
    /// Go `assignFlag`: the table's columns the statement assigns through
    /// this position. Go leaves `_tidb_rowid` out as well.
    assigned: Vec<usize>,
    on_update_now: PreparedOnUpdateNow,
    selected_partitions: Option<Vec<i64>>,
    /// Go `multiUpdateOnSameTable`: this table's entry of
    /// [`UpdateExec::merged_row_data`] when several positions update it.
    merged_row_data: Option<usize>,
    /// Go `updatedRowKeys`: each row updated through this position, and
    /// whether the update changed it.
    updated_row_keys: tidb_kv::MemAwareHandleMap<bool>,
    /// Go `writeRows`: the rows first matched at this position.
    write_rows: usize,
    /// Go `handles`, `rowKeys`, `tableUpdatable`, `changed` and `matches` of
    /// the row at hand.
    handle: TableHandle,
    row_key: Option<tidb_kv::Handle>,
    updatable: bool,
    changed: bool,
    matches: bool,
}

/// Go `UpdateExec`.
struct UpdateExec<'a> {
    ctx: &'a crate::StmtContext,
    dml: &'a crate::adapter::exec_stmt::DmlExec,
    zone: tidb_datatype::SessionTimeZone,
    ignore_error: bool,
    /// Go `IsMultiTable`.
    is_multi_table: bool,
    targets: Vec<UpdateTarget<'a>>,
    /// Go `OrderedList`, the planner's assignments and their expressions.
    ordered_list: &'a [UpdateAssign],
    expressions: &'a [Option<Expression>],
    /// Go `mergedRowData`: each updated row of a table several positions
    /// update, as they left it.
    merged_row_data: Vec<tidb_kv::MemAwareHandleMap<Vec<Datum>>>,
    /// Go `virtualAssignmentsOffset < len(OrderedList)`.
    has_virtual_assignments: bool,
    /// Go `matched`: how many rows the statement matched.
    matched: u64,
    /// Go `globalRowIdx`.
    row_index: usize,
    collect_stats: CollectUpdateStats<'a>,
}

/// Go `executorBuilder.buildUpdate`, `UpdateExec.Next` and `Close`: writes
/// the rows `root`'s read delivers.
pub(crate) fn execute(
    update: &tidb_ast::UpdateStmt,
    root: &PhysicalDmlRoot,
    catalog: &mut SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    dml: &crate::adapter::exec_stmt::DmlExec,
) -> Result<UpdateWritten, DriverError> {
    let written = &*root.tbl_col_pos_infos;
    if written.is_empty() {
        return Err(DriverError::unsupported("an UPDATE plan names no table to write"));
    }
    let source = root
        .select_plan
        .as_ref()
        .ok_or_else(|| DriverError::unsupported("UPDATE has no retained physical child"))?;
    let collect_stats = CollectUpdateStats::install(ctx, dml.update_stats());
    let metas = UpdateTableMetas::of(written, catalog, &root.exec_memo)?;
    let mut exec = UpdateExec {
        ctx,
        dml,
        zone: ctx.session_zone(),
        ignore_error: update.ignore,
        is_multi_table: matches!(update.kind, tidb_ast::UpdateKind::Multi { .. }),
        targets: update_targets(written, &metas, &root.update_assigns)?,
        ordered_list: &root.update_assigns,
        expressions: &root.update_expressions,
        merged_row_data: Vec::new(),
        has_virtual_assignments: false,
        matched: 0,
        row_index: 0,
        collect_stats,
    };
    if exec.targets.len() > 1 {
        check_update_list(root, &metas)?;
        exec.find_tables_updated_twice();
    }
    let fk = std::cell::RefCell::new(crate::foreign_key::WithForeignKeyTrigger::build(&root.fk_triggers, catalog)?);
    fk.borrow().prepare_fk_cascade_context(ctx);
    // Go `buildUpdate`'s `wrapTableWithMLogIfExists`, per written table.
    let mlogs = MLogTables::wrap(
        catalog,
        written.iter().map(|written| (written.database.as_str(), written.table.as_str())),
        tidb_table::tables::mview_log::MLogSourceStmt::Update,
    )?;
    let mut records = UpdateRecords::new(&fk).with_mlogs(&mlogs);
    // Go `UpdateExec.updateRows`: each row is composed and written before the
    // next, and the source is asked for its next chunk only afterwards: row
    // 1's write error or `HandleBadNull` warning comes before row 2's cast
    // warning, and the source's `SelectLockExec` locks after the last chunk's
    // writes.
    crate::adapter::exec_stmt::execute_dml_source_writing(source, catalog, ctx, dml, |catalog, mut row, chunk_row| {
        exec.prepare(&row)?;
        let mut new_row = exec.compose_new_row(&row, chunk_row)?;
        exec.merge_non_generated(&mut row, &mut new_row)?;
        exec.exec(&mut records, catalog, &mut row, &mut new_row, chunk_row)?;
        exec.row_index += 1;
        Ok(())
    })?;
    drop(records);
    // Go `UpdateExec.Close`'s `recordWriteCPUWork` per target position.
    for target in &exec.targets {
        dml.record_write_cpu_work(&target.meta.table.read_meta(), target.write_rows);
    }
    let matched = exec.matched;
    Ok(UpdateWritten { matched, fk: fk.into_inner() })
}

fn update_targets<'a>(
    written: &'a [WrittenTable],
    metas: &'a UpdateTableMetas,
    assigns: &[UpdateAssign],
) -> Result<Vec<UpdateTarget<'a>>, DriverError> {
    // Sized here: a fallible `collect` would take room for four.
    let mut targets = Vec::with_capacity(written.len());
    for (position, (written, meta)) in written.iter().zip(&metas.0).enumerate() {
        let width = meta.columns.len();
        if written.col_pos.end - written.col_pos.start != width {
            return Err(DriverError::unsupported("an UPDATE's read does not carry its table's whole row"));
        }
        let mut assigned = Vec::with_capacity(assigns.len());
        assigned.extend(
            assigns
                .iter()
                .filter(|assign| assign.table == position && assign.column < width)
                .map(|assign| assign.column),
        );
        targets.push(UpdateTarget {
            written,
            meta,
            on_update_now: PreparedOnUpdateNow::new(&meta.columns, assigned.iter().copied())?,
            assigned,
            selected_partitions: crate::insert_common::selected_partition_ids(
                &written.partitions,
                &meta.table,
                &written.table,
            )?,
            merged_row_data: None,
            updated_row_keys: tidb_kv::MemAwareHandleMap::new(),
            write_rows: 0,
            handle: TableHandle::Int(0),
            row_key: None,
            updatable: false,
            changed: false,
            matches: false,
        });
    }
    Ok(targets)
}

/// Go `CheckUpdateList`: one table updated through two aliases may change
/// neither its primary key nor its partition columns through either of them
/// (`ER_MULTI_UPDATE_KEY_CONFLICT`, naming the first alias and the
/// conflicting one).
fn check_update_list(root: &PhysicalDmlRoot, metas: &UpdateTableMetas) -> Result<(), DriverError> {
    let mut updated: Vec<(&WrittenTable, bool)> = Vec::new();
    for (position, (written, meta)) in root.tbl_col_pos_infos.iter().zip(&metas.0).enumerate() {
        let partition = meta.table.partition();
        let mut update = false;
        let mut updates_key = false;
        for assign in root.update_assigns.iter().filter(|assign| assign.table == position) {
            let Some(column) = meta.columns.get(assign.column) else {
                continue;
            };
            update = true;
            updates_key |= column.field_type.has_flag(tidb_datatype::FieldTypeFlags::PRI_KEY)
                || partition.is_some_and(|partition| {
                    partition
                        .dependencies
                        .iter()
                        .any(|name| tidb_hack::GoCaseCompare::go_lower_eq(name.as_str(), column.name.original()))
                });
        }
        if !update {
            continue;
        }
        match updated.iter().find(|(other, _)| other.col_pos.tbl_id == written.col_pos.tbl_id) {
            None => updated.push((written, updates_key)),
            Some((other, other_updates_key)) if updates_key || *other_updates_key => {
                return Err(DriverError::from(tidb_plannererrors::ERR_MULTI_UPDATE_KEY_CONFLICT.gen_with_stack_by_args(
                    &[other.visible().into(), written.visible().into()],
                )));
            }
            Some(_) => {}
        }
    }
    Ok(())
}

/// What Go `buildUpdate` refuses once the read is built, for a plan that is
/// only reported.
pub(crate) fn check_for_explain(
    root: &PhysicalDmlRoot,
    catalog: &SessionExtendedInfoSchema,
) -> Result<(), DriverError> {
    if root.tbl_col_pos_infos.len() < 2 || root.update_assigns.is_empty() {
        return Ok(());
    }
    check_update_list(root, &*UpdateTableMetas::of(&root.tbl_col_pos_infos, catalog, &root.exec_memo)?)
}

impl UpdateExec<'_> {
    /// Go `UpdateExec.Next`'s `multiUpdateOnSameTable`, and whether the
    /// statement recomputes a generated column.
    fn find_tables_updated_twice(&mut self) {
        let position_of = |targets: &[UpdateTarget<'_>], tbl_id: i64| {
            let mut updating = targets
                .iter()
                .enumerate()
                .filter(|(_, target)| target.written.col_pos.tbl_id == tbl_id && !target.assigned.is_empty())
                .map(|(position, _)| position);
            let first = updating.next();
            updating.next().and(first)
        };
        for position in 0..self.targets.len() {
            if !self.targets[position].assigned.is_empty() {
                self.targets[position].merged_row_data =
                    position_of(&self.targets, self.targets[position].written.col_pos.tbl_id);
            }
        }
        if self.targets.iter().any(|target| target.merged_row_data.is_some()) {
            self.merged_row_data.resize_with(self.targets.len(), tidb_kv::MemAwareHandleMap::new);
            self.has_virtual_assignments = self
                .targets
                .iter()
                .any(|target| !update_generated_offsets(&target.meta.table, &target.assigned, false).is_empty());
        }
    }

    /// Go `UpdateExec.prepare`: which targets the row can update, the handle
    /// of each, and what the statement already did to it.
    fn prepare(&mut self, row: &[Datum]) -> Result<(), DriverError> {
        for target in &mut self.targets {
            let written = target.written;
            target.updatable = !target.assigned.is_empty() && !written.col_pos.unmatched_outer_row(row);
            if !target.updatable {
                continue;
            }
            let handle = build_handle(written, &self.zone, row)?;
            target.handle = TableHandle::from(&handle);
            target.row_key = target.partition_row_key(handle, row, self.is_multi_table, self.ctx);
            let updated = target.row_key.as_ref().and_then(|key| target.updated_row_keys.get(key).copied());
            target.changed = updated == Some(true);
            target.matches = updated.is_none();
        }
        Ok(())
    }

    /// Go `UpdateExec.composeNewRow` / `fastComposeNewRow`: the read's row
    /// with every assignment's value, each evaluated over the row as it was
    /// read. `_tidb_rowid` is evaluated, but is no column to write.
    fn compose_new_row(&self, row: &[Datum], chunk_row: tidb_chunk::row::Row<'_>) -> Result<Vec<Datum>, DriverError> {
        let mut new_row = row.to_vec();
        for assign in self.ordered_list {
            let target = &self.targets[assign.table];
            let column = target.meta.columns.get(assign.column);
            if column.is_some() && !target.updatable {
                continue;
            }
            // A generated column's own DEFAULT leaves it to its expression.
            let Some(expression) = &self.expressions[assign.expr] else {
                continue;
            };
            let value = expression
                .eval_datum(self.ctx, chunk_row)
                .map_err(|error| DriverError::Exec(ExecError::Eval(error)))?;
            let Some(column) = column else {
                continue;
            };
            new_row[target.written.col_pos.start + assign.column] =
                handle_update_error(value, &column.field_type, column.name.original(), self.row_index, self.ctx)?;
        }
        Ok(new_row)
    }

    /// Go `UpdateExec.mergeNonGenerated`: a row an earlier alias changed is
    /// read as that alias left it, and every alias's assignments join the
    /// merged row before any of them is written.
    fn merge_non_generated(&mut self, row: &mut [Datum], new_row: &mut [Datum]) -> Result<(), DriverError> {
        for target in &self.targets {
            let Some(merged) = target.merged_row_data.filter(|_| target.updatable && !target.changed) else {
                continue;
            };
            let rows = &mut self.merged_row_data[merged];
            let key = target.row_key.as_ref().expect("a joined row has its key");
            let range = target.written.col_pos.start..target.written.col_pos.end;
            let (old, new) = (&mut row[range.clone()], &mut new_row[range]);
            let merged = match rows.get(key) {
                Some(merged) => {
                    let mut merged = merged.clone();
                    for (offset, _) in target.meta.columns.iter().enumerate().filter(|(_, column)| !column.generated) {
                        old[offset] = merged[offset].clone();
                        if target.assigned.contains(&offset) {
                            merged[offset] = new[offset].clone();
                        } else {
                            new[offset] = merged[offset].clone();
                        }
                    }
                    merged
                }
                None => new.to_vec(),
            };
            set_merged_row(rows, key, merged, self.dml)?;
        }
        Ok(())
    }

    /// Go `UpdateExec.mergeGenerated`, before (`before_eval`) and after the
    /// target's generated columns are computed.
    fn merge_generated(
        &mut self,
        position: usize,
        row: &mut [Datum],
        new_row: &mut [Datum],
        before_eval: bool,
    ) -> Result<(), DriverError> {
        let target = &self.targets[position];
        let Some(merged) = target.merged_row_data.filter(|_| self.has_virtual_assignments) else {
            return Ok(());
        };
        let rows = &mut self.merged_row_data[merged];
        let key = target.row_key.as_ref().expect("a joined row has its key");
        let range = target.written.col_pos.start..target.written.col_pos.end;
        let (old, new) = (&mut row[range.clone()], &mut new_row[range]);
        let mut merged = rows.get(key).cloned().expect("the row's other columns merged first");
        for (offset, _) in target.meta.columns.iter().enumerate().filter(|(_, column)| column.generated) {
            if before_eval {
                old[offset] = merged[offset].clone();
                new[offset] = merged[offset].clone();
            } else {
                merged[offset] = new[offset].clone();
            }
        }
        set_merged_row(rows, key, merged, self.dml)
    }

    /// Go `UpdateExec.exec`: writes the row of each target the joined row
    /// still has to change.
    fn exec(
        &mut self,
        records: &mut UpdateRecords<'_>,
        catalog: &mut SessionExtendedInfoSchema,
        row: &mut [Datum],
        new_row: &mut [Datum],
        chunk_row: tidb_chunk::row::Row<'_>,
    ) -> Result<(), DriverError> {
        for position in 0..self.targets.len() {
            let target = &mut self.targets[position];
            if !target.updatable || target.changed {
                continue;
            }
            if target.matches {
                self.matched += 1;
                target.write_rows += 1;
            }
            self.merge_generated(position, row, new_row, true)?;
            self.collect_stats.before_write();
            let target = &self.targets[position];
            let range = target.written.col_pos.start..target.written.col_pos.end;
            let (old, new) = (&row[range.clone()], &mut new_row[range]);
            if target.on_update_now.reads_row() {
                target.on_update_now.apply(old, new, self.ctx, Some(chunk_row))?;
            }
            let outcome = records.write(
                catalog,
                &target.written.database,
                &target.written.table,
                &target.handle,
                old,
                new,
                target.selected_partitions.as_deref(),
                self.ignore_error,
                GeneratedWrite::Update { row_index: self.row_index },
                &target.assigned,
                self.ctx,
            )?;
            self.merge_generated(position, row, new_row, false)?;
            // A row `updateRecord` ignored, or whose duplicate key IGNORE
            // downgraded to a warning, is not entered: it matches again.
            if outcome.touched() {
                self.targets[position].record_updated_row(outcome.changed(), self.dml)?;
            }
        }
        Ok(())
    }
}

impl UpdateTarget<'_> {
    /// Go `UpdateExec.partitionRowKey`: what tracks a matched row. A
    /// partitioned table without a clustered index adds the partition to the
    /// handle, since `_tidb_rowid` is unique only within a partition after
    /// EXCHANGE PARTITION; a single-table UPDATE reads each of its rows once
    /// and tracks none (`None`). Aliases of a table share one table object
    /// holding only one alias's PARTITION () set, so the row is located
    /// without it; a row no partition accepts keeps its plain handle, and the
    /// write reports the error where UPDATE IGNORE handles it.
    fn partition_row_key(
        &self,
        handle: tidb_kv::Handle,
        row: &[Datum],
        is_multi_table: bool,
        ctx: &crate::StmtContext,
    ) -> Option<tidb_kv::Handle> {
        let table = &self.meta.table;
        if table.partition().is_none() || table.read_meta().has_clustered_index() {
            return Some(handle);
        }
        if !is_multi_table {
            return None;
        }
        let col_pos = &self.written.col_pos;
        Some(match table.locate_partition(&row[col_pos.start..col_pos.end], ctx) {
            Ok(physical_id) => tidb_kv::PartitionHandle::new(physical_id, Some(handle)).into(),
            Err(_) => handle,
        })
    }

    /// Go `UpdateExec.exec`'s `updatedRowKeys[content.Start].Set(...)`, whose
    /// growth -- and a new key's own `ExtraMemSize` -- is charged.
    fn record_updated_row(
        &mut self,
        changed: bool,
        dml: &crate::adapter::exec_stmt::DmlExec,
    ) -> Result<(), DriverError> {
        let Some(key) = self.row_key.take() else {
            return Ok(());
        };
        let extra = if self.matches { extra_mem_size(&key) } else { 0 };
        let mem_delta = self.updated_row_keys.set(key, changed) + extra;
        dml.mem_tracker.consume_checked(mem_delta).map_err(DriverError::from)
    }
}

fn extra_mem_size(key: &tidb_kv::Handle) -> i64 {
    i64::try_from(key.extra_mem_size()).unwrap_or(i64::MAX)
}

/// Keeps `merged` for `key`, charging the map's growth, the row and its key.
fn set_merged_row(
    rows: &mut tidb_kv::MemAwareHandleMap<Vec<Datum>>,
    key: &tidb_kv::Handle,
    merged: Vec<Datum>,
    dml: &crate::adapter::exec_stmt::DmlExec,
) -> Result<(), DriverError> {
    let mem_delta = tidb_datatype::estimated_mem_usage(&merged, 1) + extra_mem_size(key);
    let mem_delta = mem_delta + rows.set(key.clone(), merged);
    dml.mem_tracker.consume_checked(mem_delta).map_err(DriverError::from)
}
