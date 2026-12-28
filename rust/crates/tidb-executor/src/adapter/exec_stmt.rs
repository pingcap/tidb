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

//! Go `pkg/executor/adapter.go`'s `ExecStmt`: builds a statement's executor
//! tree from its physical plan and runs it.

use std::cell::RefCell;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use std::time::Duration;
use tidb_goruntime::time::Instant;
use tidb_executor_internal_exec::Executor;
use tidb_datatype::FieldType;
use tidb_datatype::FieldTypeCode;
use tidb_expr::column::Column;
use tidb_expr::schema::Schema;
use tidb_planner_core_operator_physicalop::PhysicalPlan;
use tidb_infoschema::SessionExtendedInfoSchema;
use crate::driver::DriverError;
use crate::builder::ExecutorBuilder;
use crate::internal_exec::PhysicalCallStats;
use crate::mem_table_retrieval::prepare_execution_plan;
use crate::point_get::{build_short_point_get, build_txn_point_get};

/// Go `UpdateExec` / `DeleteExec`'s own executor state, which this tier's
/// write drivers carry around the source they stream: the `memTracker` its
/// `Open` creates (`memory.NewTracker(e.ID(), -1)` attached to the statement
/// tracker) and, when runtime stats are collected, the `BasicRuntimeStats`
/// `exec.Open` / `exec.Next` / `exec.Close` record for the plan.
///
/// Building it is Go `Open`'s tracker creation and dropping it `Close`'s
/// deferred `memTracker.ReplaceBytesUsed(0)`; each is timed as that phase.
pub(crate) struct DmlExec {
    pub(crate) mem_tracker: tidb_variable::mem_quota::WriteMemory,
    /// Go `e.MaxChunkSize()`.
    pub(crate) max_chunk_size: usize,
    /// Go `e.AllocPool`, which `newDMLChildChunk` allocates the child chunk
    /// from.
    pub(crate) alloc_pool: Option<Arc<dyn tidb_chunk::alloc::Allocator>>,
    calls: Option<Mutex<PhysicalCallStats>>,
    /// Go `exec.Open` / `exec.Next` / `exec.Close`'s `BasicRuntimeStats` of
    /// the root in the statement's `RuntimeStatsColl`, which receives the
    /// one `Next` [`Self::calls`] adds up when the executor is dropped.
    runtime_stats: Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStats>>,
    /// The statement's `RuntimeStatsColl` and the root's plan id, which the
    /// executor's own stats groups register under.
    runtime_stats_source: Option<Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>>,
    plan_id: i64,
    /// Go `InsertValues.stats` of an `InsertExec` / `ReplaceExec` whose
    /// runtime stats are collected (`collectRuntimeStatsEnabled`).
    insert: Option<RefCell<crate::insert_common::InsertRuntimeStat>>,
    /// Go `UpdateExec.stats`, likewise.
    update: Option<crate::driver::dml::UpdateRuntimeStats>,
    /// Go `writeStats` (`InsertValues` / `UpdateExec` / `DeleteExec`):
    /// the processed DML work of this `Open`, when runtime stats are
    /// collected.
    write: Option<Mutex<tidb_execdetails::runtime_stats::WriteRuntimeStats>>,
}

impl DmlExec {
    /// Go `executorBuilder.buildUpdate` / `buildDelete` + `Open`'s tracker:
    /// the executor for the `Update_N` / `Delete_N` root `plan`, its basic
    /// stats registered under the plan when `runtime` collects them.
    pub(crate) fn new(
        plan: &PhysicalPlan,
        ctx: &crate::StmtContext,
    ) -> Self {
        let runtime_stats = ctx
            .executor_runtime_stats_source()
            .and_then(|source| source.for_executor(i64::from(plan.id())));
        let calls = runtime_stats
            .is_some()
            .then(|| Mutex::new(PhysicalCallStats::default()));
        // Go `Open`'s `memory.NewTracker(e.ID(), -1)` + `AttachTo`.
        let start = Instant::now();
        let mem_tracker = ctx.statement_memory().write_accountant(i64::from(plan.id()));
        // Go `InsertExec` / `ReplaceExec` / `UpdateExec` / `DeleteExec.Open`:
        // `if e.RuntimeStats() != nil { e.writeStats = ... }`; the MView
        // delta executors keep none.
        let writes_rows = matches!(
            plan,
            PhysicalPlan::Dml(root) if matches!(root.go_operator.as_str(), "Insert" | "Update" | "Delete")
        );
        let write = (writes_rows && runtime_stats.is_some())
            .then(|| Mutex::new(tidb_execdetails::runtime_stats::WriteRuntimeStats::default()));
        if let Some(calls) = &calls {
            calls.lock().unwrap().open += start.elapsed();
        }
        Self {
            mem_tracker,
            max_chunk_size: ctx.executor_chunk_sizes().1,
            alloc_pool: ctx.chunk_allocator(),
            calls,
            runtime_stats,
            runtime_stats_source: ctx.executor_runtime_stats_source().cloned(),
            plan_id: i64::from(plan.id()),
            insert: None,
            update: None,
            write,
        }
    }

    /// Go `recordWriteCPUWork`: counts each processed target row even when
    /// no KV value changes. Clustered primary keys are part of the row key;
    /// columnar indexes add no KV index work.
    #[expect(clippy::cast_precision_loss, reason = "Go float64(rows) * float64(factor)")]
    pub(crate) fn record_write_cpu_work(&self, table: &tidb_model::TableInfo, rows: usize) {
        let Some(write) = &self.write else {
            return;
        };
        if rows == 0 {
            return;
        }
        // Walked in place: the indexes are the table's, which every session
        // shares, and a handle cloned per index would count on their lines.
        let mut factor = 1_usize;
        let _ = table.indices.visit_deref(|_, index| {
            if !(index.is_columnar_index() || (table.is_common_handle && index.primary)) {
                factor += 1;
            }
            std::ops::ControlFlow::<()>::Continue(())
        });
        write.lock().unwrap().cpu_work += rows as f64 * factor as f64;
    }

    /// [`Self::new`] for an `InsertExec` / `ReplaceExec`, whose collected
    /// stats also carry Go's `InsertRuntimeStat`.
    pub(crate) fn new_insert(
        plan: &PhysicalPlan,
        ctx: &crate::StmtContext,
    ) -> Self {
        let mut dml = Self::new(plan, ctx);
        // Go `collectRuntimeStatsEnabled`: the statement collects runtime stats.
        if dml.runtime_stats.is_some() {
            dml.insert = Some(RefCell::new(crate::insert_common::InsertRuntimeStat::default()));
        }
        dml
    }

    /// [`Self::new`] for an `UpdateExec`, whose collected stats also carry
    /// Go's `updateRuntimeStats`.
    pub(crate) fn new_update(
        plan: &PhysicalPlan,
        ctx: &crate::StmtContext,
    ) -> Self {
        let mut dml = Self::new(plan, ctx);
        // Go `collectRuntimeStatsEnabled`: the statement collects runtime stats.
        if dml.runtime_stats.is_some() {
            dml.update = Some(crate::driver::dml::UpdateRuntimeStats::default());
        }
        dml
    }

    /// The `updateRuntimeStats` this executor's runtime stats carry.
    pub(crate) fn update_stats(&self) -> Option<&crate::driver::dml::UpdateRuntimeStats> {
        self.update.as_ref()
    }

    /// The `InsertRuntimeStat` this executor's runtime stats carry.
    pub(crate) fn insert_stats(&self) -> Option<&RefCell<crate::insert_common::InsertRuntimeStat>> {
        self.insert.as_ref()
    }

    /// Go `exec.Open(ctx, e)`: the executor's `Open`, which opens its child.
    pub(crate) fn open<T>(&self, open: impl FnOnce() -> T) -> T {
        self.record(open, |calls, elapsed| calls.open += elapsed)
    }

    /// Go `exec.Next(ctx, e, req)`: (part of) the one `Next` that reads the
    /// child and writes every row. A driver that opens or closes the child
    /// inside the region -- one that reads its whole source before writing --
    /// has that time recorded by [`Self::open`] / [`Self::close`], not here.
    /// As in Go, a panic in it is the statement's error.
    pub(crate) fn next<T>(&self, next: impl FnOnce() -> Result<T, DriverError>) -> Result<T, DriverError> {
        let next = || tidb_driver_error::panic_recovery::recover_panic(next, DriverError::from);
        let Some(calls) = &self.calls else {
            return next();
        };
        let lifecycle = |calls: &PhysicalCallStats| calls.open + calls.close;
        let before = lifecycle(&calls.lock().unwrap());
        let start = Instant::now();
        let result = next();
        let elapsed = start.elapsed();
        let mut calls = calls.lock().unwrap();
        let nested = lifecycle(&calls).saturating_sub(before);
        calls.next += elapsed.saturating_sub(nested);
        calls.loops = 1;
        result
    }

    /// Go `exec.Close(e)`: the executor's `Close`, which closes its child.
    pub(crate) fn close<T>(&self, close: impl FnOnce() -> T) -> T {
        self.record(close, |calls, elapsed| calls.close += elapsed)
    }

    /// The root's open, its one `Next` (no rows: a write returns none) and
    /// its close, into the statement's `RuntimeStatsColl`, when the executor
    /// is dropped (its close time includes detaching its tracker).
    fn flush_runtime_stats(&mut self) {
        let (Some(stats), Some(calls)) = (&self.runtime_stats, &self.calls) else {
            return;
        };
        let calls = *calls.lock().unwrap();
        stats.record_open(calls.open);
        stats.record_next(calls.next, 0);
        stats.record_close(calls.close);
        // Go `InsertExec.Close` / `UpdateExec.Close`'s deferred
        // `RuntimeStatsColl.RegisterStats(e.ID(), e.stats)`.
        let Some(source) = self.runtime_stats_source.as_ref() else {
            return;
        };
        if let Some(insert) = self.insert.take() {
            source.register_stats(
                self.plan_id,
                Box::new(crate::insert_common::RegisteredInsertRuntimeStat {
                    stat: Mutex::new(insert.into_inner()),
                    basic_time: calls.open + calls.next + calls.close,
                }),
            );
        }
        if let Some(update) = self.update.take() {
            source.register_stats(self.plan_id, Box::new(crate::driver::dml::RegisteredUpdateRuntimeStats(update)));
        }
        // Go `Close`'s first deferred registration, `writeStats`, runs last.
        if let Some(write) = &self.write {
            source.register_stats(self.plan_id, Box::new(*write.lock().unwrap()));
        }
    }

    fn record<T>(&self, run: impl FnOnce() -> T, add: impl FnOnce(&mut PhysicalCallStats, Duration)) -> T {
        let Some(calls) = &self.calls else {
            return run();
        };
        let start = Instant::now();
        let result = run();
        add(&mut calls.lock().unwrap(), start.elapsed());
        result
    }
}

impl Drop for DmlExec {
    fn drop(&mut self) {
        let start = Instant::now();
        self.mem_tracker.replace_bytes_used(0);
        if let Some(calls) = &self.calls {
            calls.lock().unwrap().close += start.elapsed();
        }
        self.flush_runtime_stats();
    }
}

/// Go `ExecuteStmt`'s `plannercore.IsTiFlashContained(stmt.Plan)`, recorded
/// for the session's telemetry count.
pub(crate) fn record_tiflash_contained(plan: &PhysicalPlan, ctx: &crate::StmtContext) {
    let (push_down, exchange_push_down) = tidb_planner::telemetry::is_tiflash_contained(plan);
    let mut ti = ctx.telemetry_info();
    ti.tiflash_push_down = push_down;
    ti.tiflash_exchange_push_down = exchange_push_down;
}

pub(crate) fn build(
    plan: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Box<dyn Executor>, DriverError> {
    // Go `executorBuilder.getSnapshotTS`: a reader outside a locking subtree
    // (and outside insert / update / delete) reads at the statement's read
    // timestamp; [`PhysicalPlan::Lock`] returns its subtree to the for-update
    // one.
    let read_ctx = ctx.statement_read_view();
    let ctx = read_ctx.as_ref().unwrap_or(ctx);
    ExecutorBuilder::new(catalog, ctx).build(plan)
}

fn schema_column_name(column: &Column, ordinal: usize) -> String {
    column
        .orig_name
        .rsplit('.')
        .find(|part| !part.is_empty())
        .map_or_else(|| format!("Column#{}", ordinal + 1), str::to_owned)
}

fn select_result_columns(
    select: &tidb_ast::SelectStmt,
    schema: &Schema,
    output_names: &[tidb_datatype::FieldName],
) -> crate::driver::ResultColumns {
    let fields = select.fields.fields();
    // Without a wildcard each expression names its own column. A wildcard's
    // name is not in the AST: it belongs to the relation the `*` expands to.
    // Go reads it from the logical plan's `OutputNames` captured before
    // optimization (`planner/optimize.go:525`), because projection
    // elimination can leave the physical root without the naming projection.
    let expressions = fields.iter().filter(|field| matches!(field, tidb_ast::SelectField::Expr { .. })).count();
    let mut expression_names = (expressions == schema.len()).then(|| {
        fields.iter().enumerate().filter_map(|(index, field)| match field {
            tidb_ast::SelectField::Expr { expr, alias } => Some(match alias {
                Some(alias) => alias.to_string(),
                None => tidb_planner::plan_builder::field_name::default_field_display_name(&select.fields, index, expr),
            }),
            tidb_ast::SelectField::Wildcard(_) => None,
        })
    });
    schema
        .columns
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let name = expression_names.as_mut().and_then(Iterator::next).unwrap_or_else(|| {
                output_names
                    .get(index)
                    .map(|field| field.names.column.original.to_string())
                    .filter(|name| !name.is_empty())
                    .unwrap_or_else(|| schema_column_name(column, index))
            });
            let field_type = column
                .ret_type
                .as_deref()
                .map_or_else(|| FieldType::new(FieldTypeCode::LongLong), tidb_datatype::FieldType::clone);
            (name, field_type)
        })
        .collect()
}

fn physical_result_columns(names: &[tidb_datatype::FieldName], schema: &Schema) -> crate::driver::ResultColumns {
    schema
        .columns
        .iter()
        .enumerate()
        .map(|(index, column)| {
            let name = names.get(index).map_or_else(
                || schema_column_name(column, index),
                |field| {
                    if field.names.column.original.is_empty() {
                        if field.names.column.lower.is_empty() {
                            schema_column_name(column, index)
                        } else {
                            field.names.column.lower.to_string()
                        }
                    } else {
                        field.names.column.original.to_string()
                    }
                },
            );
            let field_type = column
                .ret_type
                .as_deref()
                .map_or_else(|| FieldType::new(FieldTypeCode::LongLong), tidb_datatype::FieldType::clone);
            (name, field_type)
        })
        .collect()
}

/// The client result metadata of a query from its built plan's schema and
/// output names. PREPARE uses the same names and types as execution, without
/// asking the catalog layer to materialize virtual rows.
pub(crate) fn planned_result_columns(
    query: &tidb_ast::QueryStmt,
    schema: &Schema,
    output_names: &[tidb_datatype::FieldName],
) -> crate::driver::PlannedResultColumns {
    let columns = match query {
        tidb_ast::QueryStmt::Select(select) => select_result_columns(select, schema, output_names),
        tidb_ast::QueryStmt::SetOpr(_) => physical_result_columns(output_names, schema),
    };
    // The names `open_query` hands its record set (`recordSet.Fields()`).
    let names = output_names.iter().map(|name| name.names.clone()).collect();
    (columns.to_vec(), names)
}

/// Go's common query execution seam: both SELECT and set-operation logical
/// roots are already physical plans before executor construction begins.
pub(crate) fn open_query(
    query: &tidb_ast::QueryStmt,
    shared: &mut std::sync::Arc<PhysicalPlan>,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<crate::driver::RecordSet, DriverError> {
    // Mutated (copied first only if still shared) until published; the
    // process list then keeps a reference, as Go keeps the plan pointer.
    // Go `runStmt` -> `ExecStmt.Exec`: build the executor and open it --
    // or, for a prepared point get in autocommit (`stmt.PsStmt`, set when
    // `IsSafeToReusePointGetExecutor` holds and the plan is a
    // `PointGetPlan`), `ExecStmt.PointGet`.
    let short_point_get = matches!(&**shared, PhysicalPlan::PointGet(_))
        && ctx.is_prepared_execution()
        && !ctx.pessimistic_transaction()
        && !ctx.optimistic_transaction()
        && !ctx.is_staleness();
    if short_point_get {
        ctx.set_short_point_get();
        crate::driver::begin_point_get_region();
    } else {
        crate::driver::begin_run_stmt_region();
    }
    prepare_execution_plan(PhysicalPlan::make_unique(shared), catalog, ctx)?;
    crate::isolation_advise::advise_optimize_with_plan(ctx, shared, false);
    crate::explain::publish_shared_physical_process_info(ctx, shared, catalog)?;
    let physical: &PhysicalPlan = shared;
    let (root, keep) = if short_point_get {
        build_short_point_get(physical, catalog, ctx)?
    } else if matches!(physical, PhysicalPlan::PointGet(_)) && ctx.is_prepared_execution() && !ctx.is_staleness() {
        build_txn_point_get(physical, catalog, ctx)?
    } else {
        (build(physical, catalog, ctx)?, None)
    };
    let build_columns = || match query {
        tidb_ast::QueryStmt::Select(select) => {
            select_result_columns(select, root.schema(), physical.base().base.output_names())
        }
        tidb_ast::QueryStmt::SetOpr(_) => physical_result_columns(physical.output_names(), root.schema()),
    };
    // A kept point get's plan answers with the same columns every time.
    let columns = match &keep {
        Some(memo) => std::sync::Arc::clone(memo.columns.get_or_init(build_columns)),
        None => build_columns(),
    };
    // Go `recordSet.Fields()` reads the names captured before optimization.
    let output_names = physical.output_names_shared();
    let current_db = ctx.current_database_shared().cloned();
    crate::notify_before_executor_first_run(ctx)?;
    crate::adapter::check_select_for_update(physical, ctx)?;
    crate::driver::RecordSet::open(root, columns, ctx.statement_memory())
        .map(|record_set| record_set.with_output_names(output_names, current_db).with_point_get_memo(keep))
}

/// Go `runStmt` -> `ExecStmt.Exec` for a planned SHOW: the executor built
/// over the rows the session supplied, and opened.
pub(crate) fn open_show(
    physical: &mut PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<crate::driver::RecordSet, DriverError> {
    crate::driver::begin_run_stmt_region();
    prepare_execution_plan(physical, catalog, ctx)?;
    crate::explain::publish_physical_process_info(ctx, physical, catalog)?;
    let root = build(physical, catalog, ctx)?;
    let columns = physical_result_columns(physical.output_names(), root.schema());
    let output_names = physical.output_names_shared();
    let current_db = ctx.current_database_shared().cloned();
    crate::notify_before_executor_first_run(ctx)?;
    crate::driver::RecordSet::open(root, columns, ctx.statement_memory())
        .map(|record_set| record_set.with_output_names(output_names, current_db))
}

/// Builds and visits the retained child of an UPDATE or DELETE. Go's DML
/// executors consume this same physical child to obtain both the row values
/// and the handle columns used by the write. Runtime counters are collected
/// only for EXPLAIN ANALYZE; ordinary and cached execution use the identical
/// builder without the metering wrappers. The caller prepared the plan with
/// its DML root.
pub(crate) fn execute_dml_source(
    physical: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    dml: Option<&DmlExec>,
    charge_chunks: bool,
    visit: impl FnMut(Vec<tidb_datatype::Datum>) -> Result<(), DriverError>,
) -> Result<(), DriverError> {
    let root = build_prepared_dml_source(physical, catalog, ctx)?;
    let field_types = root.ret_field_types().to_vec();
    crate::driver::visit_executor_row_chunks(
        root,
        &field_types,
        &ctx.statement_memory(),
        dml,
        charge_chunks,
        visit,
    )
}

/// [`execute_dml_source`] for a statement that writes each row as the source
/// delivers it (Go `UpdateExec.updateRows`, `DeleteExec.deleteSingleTableByChunk`):
/// `visit` receives the catalog the write mutates. The source executor owns
/// what it read from the catalog while it was built, so the catalog is free
/// again for the rows' writes.
/// The caller prepared the write statement's DML root, which prepares this
/// source with it (Go's one `buildExecutor` per statement); the source is
/// only read here.
pub(crate) fn execute_dml_source_writing(
    physical: &PhysicalPlan,
    catalog: &mut SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    dml: &DmlExec,
    visit: impl FnMut(
        &mut SessionExtendedInfoSchema,
        Vec<tidb_datatype::Datum>,
        tidb_chunk::row::Row<'_>,
    ) -> Result<(), DriverError>,
) -> Result<(), DriverError> {
    let root = build_prepared_dml_source(physical, catalog, ctx)?;
    crate::driver::visit_executor_rows_writing(
        root,
        ctx,
        &ctx.statement_memory(),
        dml,
        catalog,
        visit,
    )
}

/// Builds a write statement's source executor for its driver to read
/// chunk by chunk (Go `insertRowsFromSelect`'s `selectExec`).
pub(crate) fn build_dml_source(
    physical: &mut PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Box<dyn Executor>, DriverError> {
    prepare_execution_plan(physical, catalog, ctx)?;
    build_prepared_dml_source(physical, catalog, ctx)
}

/// [`build_dml_source`] of a plan [`prepare_execution_plan`] already
/// prepared (with the DML root above it).
pub(crate) fn build_prepared_dml_source(
    physical: &PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<Box<dyn Executor>, DriverError> {
    let mut builder = ExecutorBuilder::new(catalog, ctx);
    builder.in_write_stmt = true;
    let root = builder.build(physical)?;
    crate::notify_before_executor_first_run(ctx)?;
    Ok(root)
}
