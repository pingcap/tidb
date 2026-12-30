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

//! Go master `MViewCompleteDeltaApplyExec`
//! (`pkg/executor/mview_complete_delta_apply.go`) and its builder
//! (`mview_complete_delta_apply_bulder.go`): the COMPLETE DELTA APPLY diff
//! source, optimized with FULL OUTER JOIN on and the cascades planner off as
//! `buildRefreshMaterializedViewImplement` does, read chunk by chunk, each
//! row inserted into, deleted from or updated in the view (and its MV log,
//! when it has one) by its diff op.

use tidb_datatype::{Datum, FieldType};
use tidb_executor_mviewdeltamergeagg::TargetTable as _;
use tidb_model::{ColumnInfo, GoShared};
use tidb_planner::common_plans::MViewCompleteDeltaApply;
use tidb_planner::mview::{DIFF_OP_DELETE, DIFF_OP_INSERT, DIFF_OP_UPDATE};
use tidb_planner_util::handle_cols::HandleCols;

use super::mview_delta_merge_agg_builder::SessionTargetTable;
use super::{DriverError, SessionExtendedInfoSchema, TableEntry};
use crate::ExecError;

/// Go master `mviewCompleteDeltaApplyRuntimeStats`: the writer's time and
/// counts, under the operator's id in the statement's runtime stats.
#[derive(Clone, Copy, Debug, Default)]
struct DeltaApplyRuntimeStats {
    writer_time: std::time::Duration,
    writer: DeltaApplyWriterStats,
}

impl tidb_execdetails::RuntimeStats for DeltaApplyRuntimeStats {
    /// Go `mviewCompleteDeltaApplyRuntimeStats.String`.
    fn string(&self) -> String {
        format!(
            "mview_complete_delta_apply:{{writer:{{time:{}, chunks:{}, row_ops:{}, rows:{{insert:{}, update:{}, delete:{}}}}}}}",
            tidb_execdetails::format_duration(self.writer_time),
            self.writer.chunks,
            self.writer.row_ops,
            self.writer.insert_rows,
            self.writer.update_rows,
            self.writer.delete_rows
        )
    }

    fn merge(&mut self, other: &dyn tidb_execdetails::RuntimeStats) {
        if let Some(other) = other.as_any().downcast_ref::<Self>() {
            self.writer_time += other.writer_time;
            self.writer.chunks += other.writer.chunks;
            self.writer.row_ops += other.writer.row_ops;
            self.writer.insert_rows += other.writer.insert_rows;
            self.writer.update_rows += other.writer.update_rows;
            self.writer.delete_rows += other.writer.delete_rows;
        }
    }

    fn clone_box(&self) -> Box<dyn tidb_execdetails::RuntimeStats> {
        Box::new(*self)
    }

    fn tp(&self) -> i32 {
        tidb_execdetails::TP_MVIEW_COMPLETE_DELTA_APPLY_RUNTIME_STATS
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// Go master `mviewCompleteDeltaApplyWriterStats`: the statement's write
/// counts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DeltaApplyWriterStats {
    /// The diff chunks applied.
    pub chunks: i64,
    /// The diff rows applied.
    pub row_ops: i64,
    /// Rows inserted into the view.
    pub insert_rows: i64,
    /// Rows updated in the view.
    pub update_rows: i64,
    /// Rows deleted from the view.
    pub delete_rows: i64,
}

impl DeltaApplyWriterStats {
    /// Go `affectedRows`.
    #[must_use]
    pub fn affected_rows(self) -> u64 {
        u64::try_from(self.insert_rows + self.update_rows + self.delete_rows).unwrap_or_default()
    }

    /// Go `stmtMessage`.
    #[must_use]
    pub fn stmt_message(self) -> String {
        format!(
            "Rows inserted: {}  Updated: {}  Deleted: {}",
            self.insert_rows, self.update_rows, self.delete_rows
        )
    }
}

fn plain(message: impl Into<String>) -> DriverError {
    DriverError::Mysql(tidb_terror::MysqlError::unknown(message.into()))
}

/// A step of Go `buildRefreshMaterializedViewImplement`: the diff source optimized
/// with FULL OUTER JOIN enabled and the cascades planner off, its layout
/// checked against the view's.
fn diff_source_physical_plan(
    plan: &MViewCompleteDeltaApply,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<tidb_planner_core_operator_physicalop::PhysicalPlan, DriverError> {
    let plan_ctx = ctx.clone().with_full_outer_join(true).with_cascades_planner(false);
    let state = tidb_planner::optimize::PlanState::default();
    let hooks = super::planner_bridge::driver_hooks(catalog);
    let query = tidb_ast::QueryStmt::Select(Box::new(plan.diff.diff_source_select.clone()));
    let (_, physical) = tidb_planner::optimize::optimize_query(
        &state.parts(&hooks, catalog, current_db, &plan_ctx),
        &query,
        super::planner_bridge::BuildVisits::Discard,
    )
    .map_err(super::planner_error_to_driver)?;
    let source_len = physical.schema().map_or(0, |schema| schema.columns.len());
    plan.diff.validate_source_layout(source_len).map_err(plain)?;
    Ok(physical)
}

/// Go master `formatMViewDeltaMergeOffsets`.
fn format_offsets(offsets: &[usize]) -> String {
    format!("[{}]", offsets.iter().map(usize::to_string).collect::<Vec<_>>().join(","))
}

/// Go master `MViewCompleteDeltaApply.ExplainInfo`.
fn explain_info(diff: &tidb_planner::mview::CompleteDiffBuildResult) -> String {
    let at = |offsets: &[usize], mv_offset: usize| offsets.get(mv_offset).map_or(-1, |&offset| offset as i64);
    let at_all = |offsets: &[usize]| {
        let picked: Vec<String> = diff.group_key_mv_offsets.iter().map(|&mv| at(offsets, mv).to_string()).collect();
        format!("[{}]", picked.join(","))
    };
    let handle_cols = &diff.current_handle_cols;
    let handle =
        format_offsets(&(0..handle_cols.num_cols()).map(|i| handle_cols.get_col(i).index as usize).collect::<Vec<_>>());
    format!(
        "op_offset:{}, current_marker_offset:{}, recomputed_marker_offset:{}, current_group_keys_offset:{}, recomputed_group_keys_offset:{}, current_handle_offset:{}, current_row_offset:{}, recomputed_row_offset:{}",
        diff.op_col_offset,
        at(&diff.current_row_offsets, diff.marker_mv_offset),
        at(&diff.recomputed_row_offsets, diff.marker_mv_offset),
        at_all(&diff.current_row_offsets),
        at_all(&diff.recomputed_row_offsets),
        handle,
        format_offsets(&diff.current_row_offsets),
        format_offsets(&diff.recomputed_row_offsets),
    )
}

/// Go master's `MViewCompleteDeltaApply` physical plan: the operator over
/// its optimized diff source, as EXPLAIN shows it.
///
/// # Errors
///
/// The diff source fails to plan, or its layout disagrees with the view.
pub fn plan_mview_complete_delta_apply(
    plan: &MViewCompleteDeltaApply,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<tidb_planner_core_operator_physicalop::PhysicalPlan, DriverError> {
    let source = diff_source_physical_plan(plan, catalog, current_db, ctx)?;
    let plan_ids = tidb_planner_core_base::PlanIdAllocator::new();
    Ok(tidb_planner_core_operator_physicalop::PhysicalPlan::Dml(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalDmlRoot {
        base: tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(&plan_ids, "MViewCompleteDeltaApply", 0),
        go_operator: "MViewCompleteDeltaApply".to_owned(),
        explain_info: Some(explain_info(&plan.diff)),
        select_plan: Some(source),
        ..Default::default()
    })))
}

/// Go master `buildRefreshMaterializedViewImplement`'s COMPLETE DELTA APPLY
/// half after the plan builder: the diff source optimized, the plan's
/// source set.
///
/// # Errors
///
/// The diff source fails to plan, or its layout disagrees with the view.
pub fn optimize_mview_complete_delta_apply(
    plan: &mut MViewCompleteDeltaApply,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<(), DriverError> {
    plan.root = Some(plan_mview_complete_delta_apply(plan, catalog, current_db, ctx)?);
    Ok(())
}

/// Go master `MViewCompleteDeltaApplyExec`, its child read through `source`.
struct MViewCompleteDeltaApplyExec<'a> {
    source: super::DmlSourceCursor<'a>,
    /// Go `TargetTable`, wrapped with its log.
    target_table: SessionTargetTable<'a>,
    /// Go `TargetHandleCols`.
    target_handle_cols: &'a HandleCols,
    /// Go `OpColID`.
    op_col_id: usize,
    /// Go `CurrentWritableInputColIDs`.
    current_writable_input_col_ids: &'a [usize],
    /// Go `RecomputedWritableInputColIDs`.
    recomputed_writable_input_col_ids: &'a [usize],
    writable_field_types: Vec<FieldType>,
    compare_columns: Vec<CompareColumn>,
    old_row: Vec<Datum>,
    new_row: Vec<Datum>,
    touched: Vec<bool>,
    /// Go `updateRows`: the chunk's UPDATE rows.
    update_rows: Vec<usize>,
    /// Go `updateTouchedBitmap`: one bit per compared column of each of them.
    update_touched_bitmap: Vec<u8>,
    update_touched_stride: usize,
    runtime_stats: DeltaApplyRuntimeStats,
}

/// Go master `mviewCompleteDeltaCompareColumn`.
struct CompareColumn {
    writable_idx: usize,
    current_input_col_id: usize,
    recomputed_input_col_id: usize,
    not_null: bool,
}

/// Go master `buildMViewCompleteDeltaApply` and the executor it builds, run:
/// applies the view's diff rows and answers the write counts.
///
/// # Errors
///
/// The diff source fails to plan or run, its layout disagrees with the view,
/// or a row write fails.
pub fn run_mview_complete_delta_apply(
    plan: &MViewCompleteDeltaApply,
    catalog: &mut SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<DeltaApplyWriterStats, DriverError> {
    // Go `ExecStmt`: the statement's plan is the operator over its diff
    // source, published with the runtime stats its executors collect.
    let mut root = plan.root.clone().ok_or_else(|| plain("MViewCompleteDeltaApply: the plan is not optimized"))?;
    crate::explain::publish_physical_process_info(ctx, &root, catalog)?;
    crate::isolation_advise::update_for_update_ts(ctx, catalog)?;
    let dml = crate::adapter::exec_stmt::DmlExec::new(&root, ctx);
    let root_id = i64::from(root.id());
    let tidb_planner_core_operator_physicalop::PhysicalPlan::Dml(root_plan) = &mut root else {
        unreachable!("an MViewCompleteDeltaApply plan is a DML root")
    };
    let physical = root_plan.select_plan.as_mut().expect("the diff source");
    // Go `wrapTableWithMLogIfExists(target, tables.MLogSourceRefresh)`.
    let mlog = super::dml::wrap_table_with_mlog_if_exists(
        catalog,
        &plan.database,
        &plan.name,
        tidb_table::tables::mview_log::MLogSourceStmt::Refresh,
    )?;
    let mut exec = build_mview_complete_delta_apply(plan, physical, catalog, ctx, mlog.as_ref())?;
    let result = dml.next(|| exec.next());
    let closed = dml.close(|| exec.source.close());
    // Go `defer RuntimeStatsColl.RegisterStats(e.ID(), e.runtimeStats)`.
    let stats = exec.runtime_stats;
    if let Some(runtime) = ctx.executor_runtime_stats_source() {
        runtime.register_stats(root_id, Box::new(stats));
    }
    result?;
    closed?;
    Ok(stats.writer)
}

/// Go master `buildMViewCompleteDeltaApply` after its for-update timestamp.
/// The layout itself was checked against the source's schema when the plan
/// was optimized (Go `ValidateSourceLayout`).
fn build_mview_complete_delta_apply<'a>(
    plan: &'a MViewCompleteDeltaApply,
    source: &mut tidb_planner_core_operator_physicalop::PhysicalPlan,
    catalog: &'a mut SessionExtendedInfoSchema,
    ctx: &'a crate::StmtContext,
    mlog: Option<&'a std::cell::RefCell<tidb_table::tables::mview_log::MLogTable>>,
) -> Result<MViewCompleteDeltaApplyExec<'a>, DriverError> {
    let diff = &plan.diff;
    match catalog.get_in(&plan.database, &plan.name) {
        Some(TableEntry::Kv(kv)) if kv.read_meta().id == diff.mv_table_id => {}
        _ => {
            return Err(plain(format!(
                "MViewCompleteDeltaApply target table id {} not found in infoschema",
                diff.mv_table_id
            )))
        }
    }
    let source = crate::adapter::exec_stmt::build_dml_source(source, catalog, ctx)?;
    let target_table = SessionTargetTable::new(catalog, &plan.database, &plan.name, ctx, mlog);
    let public_len = target_table.public_col_count();
    if public_len != diff.mv_column_count {
        return Err(plain(format!(
            "MViewCompleteDeltaApply target public column count {public_len} != plan MV column count {}",
            diff.mv_column_count
        )));
    }
    let writable_cols = target_table.writable_cols();
    for ids in [&diff.current_row_offsets, &diff.recomputed_row_offsets] {
        check_mview_complete_delta_writable_cols(&writable_cols, public_len)?;
        validate_mview_complete_delta_writable_input_col_types(&writable_cols, source.ret_field_types(), ids)?;
    }
    let compare_columns = build_mview_complete_delta_compare_mappings(
        &writable_cols,
        &diff.group_key_mv_offsets,
        &diff.current_row_offsets,
        &diff.recomputed_row_offsets,
    );
    Ok(MViewCompleteDeltaApplyExec {
        source: super::DmlSourceCursor::open(source, ctx.statement_memory(), None, ctx.get_chunk_allocator())?,
        target_table,
        target_handle_cols: &diff.current_handle_cols,
        op_col_id: diff.op_col_offset,
        current_writable_input_col_ids: &diff.current_row_offsets,
        recomputed_writable_input_col_ids: &diff.recomputed_row_offsets,
        old_row: vec![Datum::Null; writable_cols.len()],
        new_row: vec![Datum::Null; writable_cols.len()],
        touched: vec![false; writable_cols.len()],
        writable_field_types: writable_cols.iter().map(|col| tidb_datatype::FieldType::clone(&col.read().field_type)).collect(),
        update_touched_stride: compare_columns.len().div_ceil(8),
        compare_columns,
        update_rows: Vec::new(),
        update_touched_bitmap: Vec::new(),
        runtime_stats: DeltaApplyRuntimeStats::default(),
    })
}

/// Go master `buildMViewCompleteDeltaWritableInputColIDs`: row buffers and
/// touched flags use writable ordinals as physical column offsets, so the
/// view's row offsets are the writable columns' input columns unchanged.
fn check_mview_complete_delta_writable_cols(writable_cols: &[GoShared<ColumnInfo>], public_len: usize) -> Result<(), DriverError> {
    if writable_cols.is_empty() {
        return Err(plain("MViewCompleteDeltaApply target table has no writable columns"));
    }
    if public_len != writable_cols.len() {
        return Err(plain("MViewCompleteDeltaApply does not support target table with non-public writable columns"));
    }
    for (i, col) in writable_cols.iter().enumerate() {
        let col = col.read();
        if col.offset != i as i64 {
            return Err(plain(format!(
                "MViewCompleteDeltaApply target writable column `{}` offset {} != writable ordinal {i}",
                col.name.original(), col.offset
            )));
        }
    }
    Ok(())
}

/// Go master `buildMViewCompleteDeltaCompareMappings`: every column outside
/// the group key is compared for an UPDATE.
fn build_mview_complete_delta_compare_mappings(
    writable_cols: &[GoShared<ColumnInfo>],
    group_key_offsets: &[usize],
    current_ids: &[usize],
    recomputed_ids: &[usize],
) -> Vec<CompareColumn> {
    writable_cols
        .iter()
        .enumerate()
        .filter(|(_, col)| !group_key_offsets.contains(&(col.read().offset as usize)))
        .map(|(writable_idx, col)| CompareColumn {
            writable_idx,
            current_input_col_id: current_ids[writable_idx],
            recomputed_input_col_id: recomputed_ids[writable_idx],
            not_null: tidb_mysql::types::has_not_null_flag(col.read().field_type.flags() as usize),
        })
        .collect()
}

/// Go master `validateMViewCompleteDeltaWritableInputColTypes`.
fn validate_mview_complete_delta_writable_input_col_types(
    writable_cols: &[GoShared<ColumnInfo>],
    child_types: &[FieldType],
    writable_input_col_ids: &[usize],
) -> Result<(), DriverError> {
    for (col, &input_col_id) in writable_cols.iter().zip(writable_input_col_ids) {
        let col = col.read();
        let input_tp = &child_types[input_col_id];
        if !tidb_executor_mviewdeltamergeagg::matches_output_type(&col.field_type, input_tp) {
            return Err(plain(format!(
                "MViewCompleteDeltaApply writable input col id {input_col_id} type mismatch, target col `{}` expects {} but input is {input_tp}",
                col.name.original(), col.field_type
            )));
        }
    }
    Ok(())
}

impl MViewCompleteDeltaApplyExec<'_> {
    /// Go `Next`: one call applies every chunk.
    fn next(&mut self) -> Result<(), DriverError> {
        let insert_size_hint_step = usize::try_from(self.target_table.shard_allocate_step()).unwrap_or(1).max(1);
        while self.source.next()? {
            let write_start = std::time::Instant::now();
            self.apply_chunk(insert_size_hint_step)?;
            self.runtime_stats.writer_time += write_start.elapsed();
        }
        Ok(())
    }

    /// Go `applyChunk`.
    fn apply_chunk(&mut self, insert_size_hint_step: usize) -> Result<(), ExecError> {
        let mut insert_remain = self.collect_chunk_update_rows()?;
        self.mark_chunk_update_touched_columns()?;
        let zone = self.target_table.time_zone();
        let rows = self.source.chunk().num_rows();
        self.runtime_stats.writer.chunks += 1;
        self.runtime_stats.writer.row_ops += rows as i64;

        let mut insert_ordinal = 0;
        let mut update_ordinal = 0;
        for row_idx in 0..rows {
            let input = self.source.chunk();
            let row = input.get_row(row_idx);
            match input.column(self.op_col_id).get_int64(row_idx) {
                DIFF_OP_INSERT => {
                    self.runtime_stats.writer.insert_rows += 1;
                    build_row(row, self.recomputed_writable_input_col_ids, &self.writable_field_types, &mut self.new_row);
                    self.target_table.cast_insert(&mut self.new_row)?;
                    let size_hint = if insert_ordinal % insert_size_hint_step == 0 {
                        insert_size_hint_step.min(insert_remain)
                    } else {
                        0
                    };
                    insert_ordinal += 1;
                    insert_remain -= 1;
                    self.target_table.add_record(&self.new_row, size_hint)?;
                }
                DIFF_OP_DELETE => {
                    self.runtime_stats.writer.delete_rows += 1;
                    build_row(row, self.current_writable_input_col_ids, &self.writable_field_types, &mut self.old_row);
                    let handle = self.target_handle_cols.build_handle(&zone, row).map_err(handle_error)?;
                    self.target_table.remove_record(&handle, &self.old_row)?;
                }
                DIFF_OP_UPDATE => {
                    let changed = build_touched_from_bitmap(
                        &self.compare_columns,
                        &self.update_touched_bitmap,
                        self.update_touched_stride,
                        update_ordinal,
                        &mut self.touched,
                    );
                    update_ordinal += 1;
                    if !changed {
                        continue;
                    }
                    // Go `buildUpdateRows`.
                    build_row(row, self.current_writable_input_col_ids, &self.writable_field_types, &mut self.old_row);
                    self.new_row.clone_from(&self.old_row);
                    for (writable_idx, _) in self.touched.iter().enumerate().filter(|(_, touched)| **touched) {
                        row.datum_with_buffer(
                            self.recomputed_writable_input_col_ids[writable_idx],
                            &self.writable_field_types[writable_idx],
                            &mut self.new_row[writable_idx],
                        );
                    }
                    if !self.target_table.cast_update(&self.old_row, &mut self.new_row, &mut self.touched)? {
                        continue;
                    }
                    self.runtime_stats.writer.update_rows += 1;
                    let handle = self.target_handle_cols.build_handle(&zone, row).map_err(handle_error)?;
                    self.target_table.update_record(&handle, &self.old_row, &self.new_row, &self.touched)?;
                }
                op => return Err(invalid_diff_op(op, row_idx)),
            }
        }
        Ok(())
    }

    /// Go `collectChunkUpdateRows`: the chunk's UPDATE rows collected and its
    /// INSERT rows counted, before any row is written.
    fn collect_chunk_update_rows(&mut self) -> Result<usize, ExecError> {
        self.update_rows.clear();
        let mut insert_remain = 0;
        let input = self.source.chunk();
        let ops = input.column(self.op_col_id);
        for row_idx in 0..input.num_rows() {
            match ops.get_int64(row_idx) {
                DIFF_OP_INSERT => insert_remain += 1,
                DIFF_OP_DELETE => {}
                DIFF_OP_UPDATE => self.update_rows.push(row_idx),
                op => return Err(invalid_diff_op(op, row_idx)),
            }
        }
        Ok(insert_remain)
    }

    /// Go `markChunkUpdateTouchedColumns`.
    fn mark_chunk_update_touched_columns(&mut self) -> Result<(), ExecError> {
        self.update_touched_bitmap.clear();
        self.update_touched_bitmap.resize(self.update_rows.len() * self.update_touched_stride, 0);
        let input = self.source.chunk();
        for (compare_idx, compare_col) in self.compare_columns.iter().enumerate() {
            tidb_executor_internal_util::mark_touched_rows_by_column(
                &self.update_rows,
                &mut self.update_touched_bitmap,
                self.update_touched_stride,
                compare_idx,
                &input.column(compare_col.current_input_col_id),
                &input.column(compare_col.recomputed_input_col_id),
                &self.writable_field_types[compare_col.writable_idx],
                compare_col.not_null,
                "COMPLETE DELTA APPLY",
            )?;
        }
        Ok(())
    }
}

fn invalid_diff_op(op: i64, row_idx: usize) -> ExecError {
    ExecError::internal(format!("MViewCompleteDeltaApply invalid diff op {op} at row {row_idx}"))
}

fn handle_error(error: tidb_planner_util::handle_cols::HandleColsError) -> ExecError {
    ExecError::internal(format!("{error:?}"))
}

/// Go `buildDeleteRow` / `buildInsertRow`: one row image of the diff row.
fn build_row(row: tidb_chunk::row::Row<'_>, col_ids: &[usize], types: &[FieldType], image: &mut [Datum]) {
    for ((&col_id, field_type), datum) in col_ids.iter().zip(types).zip(image) {
        row.datum_with_buffer(col_id, field_type, datum);
    }
}

/// Go `buildTouchedFromBitmap`: whether the UPDATE row changes a column.
fn build_touched_from_bitmap(
    compare_columns: &[CompareColumn],
    bitmap: &[u8],
    stride: usize,
    update_ordinal: usize,
    touched: &mut [bool],
) -> bool {
    let row_bits = &bitmap[update_ordinal * stride..][..stride];
    let mut changed = false;
    for (bit_pos, compare_col) in compare_columns.iter().enumerate() {
        let dirty = row_bits[bit_pos >> 3] & (1 << (bit_pos & 7)) != 0;
        touched[compare_col.writable_idx] = dirty;
        changed |= dirty;
    }
    changed
}
