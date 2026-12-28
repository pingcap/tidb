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

//! The write paths: `INSERT` / `UPDATE` / `DELETE`, plus the column-default,
//! cast, row-ordering and `ON DUPLICATE KEY UPDATE` machinery they share.
//!
//! Mirrors Go's `PlanBuilder.buildInsert` / `buildUpdate` / `buildDelete` and
//! the `executor` package's `InsertExec` / `UpdateExec` / `DeleteExec`.

pub use tidb_planner::plan_cache::{PlanCacheExecution, PlanCacheStmt};
pub(crate) use tidb_planner::dml_optimize::*;
use super::*;
use crate::insert::InsertExec;
use crate::insert_common::{
    resolve_insert_target, InsertTargetLayout, InsertValues,
};
use crate::replace::ReplaceExec;
use crate::{delete, update};

mod defaults;
pub(crate) mod delete_record;
pub(crate) mod exchange_partition;
pub(crate) mod update_record;

use tidb_planner_core_operator_physicalop::FkTriggerNode;


pub(crate) use defaults::{
    column_metadata, kv_column_metadata, materialize_column_default,
    stored_column_metadata, ColumnDefaultMeta, DefaultUse, PreparedOnUpdateNow,
};

/// Parses and runs a plain `INSERT INTO t [(cols)] VALUES (...), ...` against
/// `catalog`, returning the number of inserted rows.
///
/// The shared table writer supports the normal insert
/// forms, including `REPLACE`, `IGNORE`, `ON DUPLICATE KEY UPDATE`, `SET`
/// syntax, query sources, and `PARTITION (...)` destination validation.
/// A `RETURNING` clause is parsed and silently ignored: Go's hand-written
/// parser stores it on the AST but the planner and executor never read it, so
/// the write runs normally and answers with a plain OK packet.
pub fn run_insert_on(
    sql: &str,
    catalog: &mut SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<u64, DriverError> {
    run_insert_in(sql, catalog, DEFAULT_DATABASE, ctx)
}

/// [`run_insert_on`] resolving unqualified names in `current_db`.
pub fn run_insert_in(
    sql: &str,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<u64, DriverError> {
    run_insert_reporting(sql, catalog, current_db, ctx).map(|outcome| outcome.0)
}

/// [`run_insert_in`], also reporting the first auto-increment id the statement
/// allocated, which is what MySQL answers with as `LAST_INSERT_ID`.
///
/// `None` when the statement allocated nothing: an explicit auto value or a
/// table with no auto column leaves the session's value untouched, which is
/// the behavior captured from TiDB.
pub fn run_insert_reporting(
    sql: &str,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<(u64, Option<u64>), DriverError> {
    let stmt = ctx.parse(sql)?;

    let insert = match &stmt {
        Stmt::Dml(dml) => match &**dml {
            tidb_ast::DmlStmt::Insert(insert) => insert,
            _ => return Err(DriverError::unsupported("only INSERT is supported here")),
        },
        _ => return Err(DriverError::unsupported("only INSERT is supported here")),
    };
    run_insert_stmt(insert, catalog, current_db, ctx)
}

/// [`run_insert_reporting`], starting from an already-parsed `InsertStmt`
/// rather than re-parsing a SQL string -- what `EXPLAIN ANALYZE INSERT`
/// needs (it already holds the parsed statement the `EXPLAIN` wraps, and
/// real `EXPLAIN ANALYZE` executes the wrapped statement, captured via
/// `pkg/executor`: an `EXPLAIN ANALYZE INSERT` really inserts the row).
pub fn run_insert_stmt(
    insert: &tidb_ast::InsertStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<(u64, Option<u64>), DriverError> {
    run_insert_stmt_with_physical(insert, catalog, current_db, ctx, None, None)
}

/// The ordinary INSERT executor with an optional already-selected physical
/// source. A fresh statement builds its `Insert.SelectPlan` here; a prepared
/// cache hit passes the child rebuilt by the shared cache visitor.
pub fn run_insert_stmt_with_physical(
    insert: &tidb_ast::InsertStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    physical_plan: Option<&mut std::sync::Arc<tidb_planner_core_operator_physicalop::PhysicalPlan>>,
    batch: Option<&mut super::batch_dml::BatchDml<'_>>,
) -> Result<(u64, Option<u64>), DriverError> {
    run_insert_stmt_with_physical_and_visits(insert, catalog, current_db, ctx, physical_plan, None, batch)
}

/// Go `InsertExec`: execute the plan and expressions of one build. EXPLAIN
/// ANALYZE hands its completed build in; a cache hit supplies its source.
pub(crate) fn run_insert_stmt_with_physical_and_visits(
    insert: &tidb_ast::InsertStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    physical_plan: Option<&mut std::sync::Arc<tidb_planner_core_operator_physicalop::PhysicalPlan>>,
    built: Option<PlannedInsert>,
    batch: Option<&mut super::batch_dml::BatchDml<'_>>,
) -> Result<(u64, Option<u64>), DriverError> {
    let Some(physical) = physical_plan else {
        let mut compiled = compile_insert_plan(insert, catalog, current_db, ctx)?;
        return run_compiled_insert(insert, catalog, current_db, ctx, &mut compiled, batch);
    };
    let optimize = super::start_optimize_region();
    // A cache hit's plan, or EXPLAIN ANALYZE's completed build. Its target
    // was resolved when the plan was built (Go `buildInsert`); the execution
    // below resolves the columns it writes.
    let check_visits = built.is_some();
    let planned = match built {
        Some(planned) => planned,
        None => {
            let expressions = match &**physical {
                tidb_planner_core_operator_physicalop::PhysicalPlan::Dml(root) =>
                    root.insert_expressions.clone(),
                _ => None,
            };
            let expressions = match expressions {
                Some(expressions) => expressions,
                None => std::sync::Arc::new(super::planner_bridge::cached_insert_expressions(&crate::driver::planner_bridge::driver_hooks(catalog), insert, physical, catalog, current_db, ctx,
                ).map_err(super::planner_error_to_driver)?),
            };
            PlannedInsert::new(expressions, physical, Vec::new(), Vec::new(), Vec::new())
        }
    };
    if check_visits {
        crate::table_privilege::check_plan_privilege(ctx, catalog, &planned.visits)?;
        tidb_planner::privilege_check::check_table_mode_check_tables(&planned.table_mode_check_tables)?;
    }
    optimize.end();
    execute_insert_plan(insert, catalog, current_db, ctx, physical, &planned, batch)
}

/// Go `Compiler.Compile` for an INSERT: `buildInsert`'s target resolution,
/// `planner.Optimize` and `CheckPrivilege` over the build's visit infos,
/// answering the plan [`run_compiled_insert`] executes.
///
/// # Errors
///
/// The build's refusals, the optimizer's and the privilege check's errors.
pub fn compile_insert_plan(
    insert: &tidb_ast::InsertStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<CompiledInsert, DriverError> {
    let layout = std::sync::Arc::new(resolve_insert_target(insert, catalog, current_db, ctx)?);
    let optimize = super::start_optimize_region();
    // Go `Optimize`'s warm-up: an INSERT has no fast plan (`optimize.go:361`).
    ctx.advise_txn_warmup();
    let (physical, planned) = build_insert_plan(&crate::driver::planner_bridge::driver_hooks(catalog), insert, catalog, current_db, ctx, false)?;
    crate::table_privilege::check_plan_privilege(ctx, catalog, &planned.visits)?;
    tidb_planner::privilege_check::check_table_mode_check_tables(&planned.table_mode_check_tables)?;
    optimize.end();
    // Go's `Insert` plan keeps its `Columns`: the execution reads the target
    // resolved here.
    layout.keep_in(&dml_root(&physical, "Insert")?.exec_memo);
    Ok(CompiledInsert { physical: std::sync::Arc::new(physical), planned })
}

/// An INSERT's final plan and the planner's expressions over its target, as
/// [`compile_insert_plan`] built them (Go's `ExecStmt.Plan`).
pub struct CompiledInsert {
    physical: std::sync::Arc<tidb_planner_core_operator_physicalop::PhysicalPlan>,
    planned: PlannedInsert,
}

/// Go `ExecStmt.Exec` for a compiled INSERT: the executor over the final
/// plan, run by `handleNoDelayExecutor`.
///
/// # Errors
///
/// The execution's errors.
pub fn run_compiled_insert(
    insert: &tidb_ast::InsertStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    compiled: &mut CompiledInsert,
    batch: Option<&mut super::batch_dml::BatchDml<'_>>,
) -> Result<(u64, Option<u64>), DriverError> {
    execute_insert_plan(insert, catalog, current_db, ctx, &mut compiled.physical, &compiled.planned, batch)
}

fn execute_insert_plan(
    insert: &tidb_ast::InsertStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    plan: &mut std::sync::Arc<tidb_planner_core_operator_physicalop::PhysicalPlan>,
    planned: &PlannedInsert,
    batch: Option<&mut super::batch_dml::BatchDml<'_>>,
) -> Result<(u64, Option<u64>), DriverError> {
    use tidb_planner_core_operator_physicalop::PhysicalPlan;
    crate::mem_table_retrieval::prepare_execution_plan(PhysicalPlan::make_unique(plan), catalog, ctx)?;
    crate::isolation_advise::advise_optimize_with_plan(ctx, plan, insert.replace || !insert.on_duplicate.is_empty());
    crate::explain::publish_shared_physical_process_info(ctx, plan, catalog)?;
    crate::isolation_advise::update_for_update_ts(ctx, catalog)?;
    // Go `runStmt` -> `handleNoDelayExecutor` -> the DML executor's `Next`.
    let _execution = super::begin_dml_execution(if insert.replace {
        "*executor.ReplaceExec.Next"
    } else {
        "*executor.InsertExec.Next"
    });
    let dml = crate::adapter::exec_stmt::DmlExec::new_insert(plan, ctx);
    let root = dml_root(plan, "Insert")?;
    let target_layout = InsertTargetLayout::of(insert, catalog, current_db, ctx, Some(&root.exec_memo))?;
    let mut fk_triggers = root.fk_triggers.clone();
    let written = dml.next(|| {
        run_insert_exec(
            insert,
            &target_layout,
            planned,
            catalog,
            ctx,
            root.select_plan.as_ref(),
            FkTriggerSite { triggers: &mut fk_triggers, plan_id: root.plan_id },
            &dml,
            batch,
        )
    });
    // `EXPLAIN ANALYZE` shows the cascades the statement built.
    if fk_triggers.iter().any(|trigger| !trigger.cascade_plans.is_empty()) {
        if let PhysicalPlan::Dml(root) = PhysicalPlan::make_unique(plan) {
            root.fk_triggers = fk_triggers;
        }
    }
    written
}

/// Go `PlanBuilder.buildInsert`: consume the planner's complete build,
/// preserving its visit infos and scalar subquery registration for callers.
pub(crate) fn build_insert_plan(
    hooks: &super::planner_bridge::DriverHooks<'_>,
    insert: &tidb_ast::InsertStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    use_plan_cache: bool,
) -> Result<(tidb_planner_core_operator_physicalop::PhysicalPlan, PlannedInsert), DriverError> {
    let (built, visits, scalar_subqueries, table_mode_check_tables) =
        super::planner_bridge::insert_plan(hooks, insert, catalog, current_db, ctx, use_plan_cache)
            .map_err(super::planner_error_to_driver)?;
    let mut physical = built;
    let tidb_planner_core_operator_physicalop::PhysicalPlan::Dml(root) = &mut physical else {
        unreachable!("build_insert returned a physical INSERT");
    };
    let expressions = root.insert_expressions.take().expect("a fresh INSERT has expressions");
    crate::explain::prepare_plan_for_explain(&mut physical, catalog, ctx)?;
    let planned = PlannedInsert::new(expressions, &physical, visits, scalar_subqueries, table_mode_check_tables);
    Ok((physical, planned))
}

/// The DML root of `plan`, which must be `operator`'s (Go's type assertion on
/// the statement's plan).
fn dml_root<'a>(
    plan: &'a tidb_planner_core_operator_physicalop::PhysicalPlan,
    operator: &str,
) -> Result<&'a tidb_planner_core_operator_physicalop::PhysicalDmlRoot, DriverError> {
    let tidb_planner_core_operator_physicalop::PhysicalPlan::Dml(root) = plan else {
        return Err(DriverError::unsupported(
            "DML execution has no physical root",
        ));
    };
    if root.go_operator != operator {
        return Err(DriverError::unsupported(
            "DML execution received the wrong physical root",
        ));
    }
    Ok(root)
}

/// Go `ExecStmt.handleForeignKeyTrigger` after an UPDATE or a DELETE: only a
/// statement with checks or cascades to run takes the plan for itself, which
/// records the cascades it built.
fn handle_plan_foreign_key_trigger(
    fk: crate::foreign_key::WithForeignKeyTrigger,
    plan: &mut std::sync::Arc<tidb_planner_core_operator_physicalop::PhysicalPlan>,
    catalog: &mut SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    batch: Option<&mut super::batch_dml::BatchDml<'_>>,
) -> Result<(), DriverError> {
    use tidb_planner_core_operator_physicalop::PhysicalPlan;
    if !fk.has_work() {
        return Ok(());
    }
    let PhysicalPlan::Dml(root) = PhysicalPlan::make_unique(plan) else {
        unreachable!("a written DML plan has a DML root");
    };
    let root = &mut **root;
    crate::foreign_key::handle_stmt_foreign_key_trigger(fk, &mut root.fk_triggers, root.plan_id, catalog, ctx, batch)
}

/// The foreign-key checks and cascades a DML plan selected, which its
/// statement runs once it wrote its rows (Go `handleStmtForeignKeyTrigger`),
/// and Go's `SessionVars.PlanID` after the plan, which the cascade plans the
/// statement builds continue.
pub(crate) struct FkTriggerSite<'a> {
    pub(crate) triggers: &'a mut Vec<FkTriggerNode>,
    pub(crate) plan_id: i32,
}

/// Go `handleForeignKeyCascade`'s `exec.Open` / `exec.Next` / `exec.Close`
/// of the cascade executor `fkc.b.build(p)` built: the statement runs, and
/// its own checks and cascades are returned for the next depth.
pub(crate) fn run_fk_cascade(
    stmt: &crate::foreign_key::FKCascadeStmt,
    plan: &mut tidb_planner_core_operator_physicalop::PhysicalPlan,
    catalog: &mut SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    batch: Option<&mut super::batch_dml::BatchDml<'_>>,
) -> Result<crate::foreign_key::WithForeignKeyTrigger, DriverError> {
    mark_dml_point_source_lock(plan, ctx.pessimistic_transaction());
    crate::mem_table_retrieval::prepare_execution_plan(plan, catalog, ctx)?;
    match stmt {
        crate::foreign_key::FKCascadeStmt::Delete(delete) => {
            let dml = crate::adapter::exec_stmt::DmlExec::new(plan, ctx);
            delete::execute(delete, dml_root(plan, "Delete")?, catalog, ctx, &dml, batch)
        }
        crate::foreign_key::FKCascadeStmt::Update(update) => {
            let dml = crate::adapter::exec_stmt::DmlExec::new_update(plan, ctx);
            let written = update::execute(update, dml_root(plan, "Update")?, catalog, ctx, &dml)?;
            update::set_message(ctx, written.matched);
            Ok(written.fk)
        }
    }
}

/// Go `GeneratePlanCacheStmtWithAST`'s `destBuilder.Build` for an INSERT,
/// UPDATE or DELETE: the statement's plan, built and discarded for the
/// `VisitInfos` its builder holds, which PREPARE (or a new non-prepared
/// plan-cache entry) keeps for `checkPreparedPriv`. Its build errors surface
/// ahead of that check, and its warnings are not the statement's.
/// `no_execution` is Go `PlanBuilderOptNoExecution`.
pub fn dml_visit_info(
    dml: &tidb_ast::DmlStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    no_execution: bool,
) -> Result<Vec<tidb_planner::plan_builder::visit_info::VisitInfo>, DriverError> {
    let warning_bookmark = ctx.warning_count();
    let visits = build_dml_visit_info(dml, catalog, current_db, ctx, no_execution);
    ctx.truncate_warnings(warning_bookmark);
    visits
}

fn build_dml_visit_info(
    dml: &tidb_ast::DmlStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    no_execution: bool,
) -> Result<Vec<tidb_planner::plan_builder::visit_info::VisitInfo>, DriverError> {
    use {multi_dml_physical_plan, MultiDmlRef};
    use super::planner_bridge::BuildVisits;
    let hooks = &super::planner_bridge::driver_hooks(catalog).with_no_execution(no_execution);
    let mut visits = Vec::new();
    let (operator, write, source, fk_spec) = match dml {
        tidb_ast::DmlStmt::Update(update) => match update_source_query(update) {
            Some(source) => (
                "Update",
                MultiDmlRef::Update(update),
                source,
                build_tbl_2_update_columns(update, current_db)?,
            ),
            None => {
                let write = MultiDmlRef::Update(update);
                multi_dml_physical_plan(hooks, write, catalog, current_db, ctx, BuildVisits::Collect(&mut visits))?;
                return Ok(visits);
            }
        },
        tidb_ast::DmlStmt::Delete(delete) => match delete_source_query(delete) {
            Some(source) => (
                "Delete",
                MultiDmlRef::Delete(delete),
                source,
                fk_spec_for_delete(delete, current_db)?,
            ),
            None => {
                let write = MultiDmlRef::Delete(delete);
                multi_dml_physical_plan(hooks, write, catalog, current_db, ctx, BuildVisits::Collect(&mut visits))?;
                return Ok(visits);
            }
        },
        // Go `buildInsert`: the source, then the VALUES lists and the ON
        // DUPLICATE assignments.
        tidb_ast::DmlStmt::Insert(insert) => {
            let (_, planned) = build_insert_plan(hooks, insert, catalog, current_db, ctx, false)?;
            return Ok(planned.visits);
        }
        _ => return Ok(visits),
    };
    physical_dml_plan_with_cache_mode(hooks, operator,
        Some(&source),
        Some(write),
        catalog,
        current_db,
        ctx,
        false,
        std::slice::from_ref(&fk_spec),
        None,
        BuildVisits::Collect(&mut visits),
        None,
    )?;
    Ok(visits)
}

/// Go `buildSelectPlanOfInsert`: once the select's width matches the target's,
/// a generated column among the targets is refused. The order is Go's own --
/// `insert into t (b) select * from t` over a generated `b` is a count error,
/// `insert into t select * from t` the generated-column one.
fn refuse_generated_insert_select_targets(layout: &InsertTargetLayout) -> Result<(), DriverError> {
    for &offset in &layout.target_offsets {
        if layout.generated_targets[offset] {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_BAD_GENERATED_COLUMN.gen_with_stack_by_args(&[
                    (layout.column_list[offset].0.clone()).into(),
                    layout.table_name.clone().into(),
                ]),
            ));
        }
    }
    Ok(())
}

/// Go's `buildInsert` checks the target and the width of every row before it
/// plans anything, so `EXPLAIN INSERT` refuses what the statement would. The
/// executor's own check lives in `execute_insert`, after the source ran.
pub(crate) fn validate_insert_for_explain(
    insert: &tidb_ast::InsertStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    select_width: Option<usize>,
) -> Result<(), DriverError> {
    let layout = resolve_insert_target(insert, catalog, current_db, ctx)?;
    let target_width = layout.target_offsets.len();
    if insert.source.is_some() {
        if select_width.is_some_and(|width| width != target_width) {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_WRONG_VALUE_COUNT_ON_ROW
                    .gen_with_stack_by_args(&[1.into()]),
            ));
        }
        return refuse_generated_insert_select_targets(&layout);
    }
    let names_a_column = insert.set_syntax || !insert.columns.is_empty();
    let mut previous_width = target_width;
    for (index, values) in insert.rows.iter().enumerate() {
        let width = values.len();
        let expected = if index == 0 { target_width } else { previous_width };
        if (index > 0 || names_a_column || width > 0) && width != expected {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_WRONG_VALUE_COUNT_ON_ROW
                    .gen_with_stack_by_args(&[(index + 1).into()]),
            ));
        }
        previous_width = width;
    }
    Ok(())
}

/// What `buildInsert` plans besides the source: each VALUES list as the
/// planner's expressions, the ON DUPLICATE KEY UPDATE assignments, and how many
/// of an `INSERT ... SELECT`'s outputs fill the insert.
pub(crate) struct PlannedInsert {
    /// Go `Insert.Lists` (the planner's expressions over the target, in the
    /// order of the statement's columns; a generated column's own DEFAULT has
    /// none), `Insert.OnDuplicate` over `Schema4OnDuplicate`, and
    /// `Insert.GenCols` (each generated column's expression over the table's
    /// complete stored row, per table column): the plan's, shared.
    pub(crate) expressions: std::sync::Arc<tidb_planner_core_operator_physicalop::InsertExpressions>,
    /// Go `actualColLen`.
    pub(crate) actual_col_len: Option<usize>,
    /// Go `SessionVars.MapScalarSubQ`, in this build's registration order.
    pub(crate) scalar_subqueries: Vec<std::sync::Arc<super::planner_bridge::ScalarSubqueryPlan>>,
    /// Go `PlanBuilder.GetVisitInfo`, in the order this builder collected it.
    pub(crate) visits: Vec<tidb_planner::plan_builder::visit_info::VisitInfo>,
    /// Go `PlanBuilder.GetTableModeCheckTables` (Go master 53dfbb9d6d): the
    /// tables a view in the statement expanded to, which `CheckTableMode`
    /// checks after `CheckPrivilege`.
    pub(crate) table_mode_check_tables: Vec<(String, tidb_model::TableMode)>,
}

impl PlannedInsert {
    /// Go `physicalop.Insert`: retain the expressions and source output width.
    fn new(
        expressions: std::sync::Arc<tidb_planner_core_operator_physicalop::InsertExpressions>,
        physical: &tidb_planner_core_operator_physicalop::PhysicalPlan,
        visits: Vec<tidb_planner::plan_builder::visit_info::VisitInfo>,
        scalar_subqueries: Vec<std::sync::Arc<super::planner_bridge::ScalarSubqueryPlan>>,
        table_mode_check_tables: Vec<(String, tidb_model::TableMode)>,
    ) -> Self {
        let actual_col_len = match physical {
            tidb_planner_core_operator_physicalop::PhysicalPlan::Dml(root) =>
                root.insert_select.as_ref().and_then(|output| output.actual_col_len),
            _ => None,
        };
        Self {
            expressions,
            actual_col_len,
            visits,
            scalar_subqueries,
            table_mode_check_tables,
        }
    }
}

/// The rows a `LOAD DATA` statement hands Go's `InsertValues`: each already
/// laid out in the statement's insert-column order, to be cast and filled by
/// `getRow` as an `INSERT ... SELECT` row is.
pub struct LoadDataRows<'a> {
    /// Go `encodeWorker.parserData2TableData`: the next row, or `None` at
    /// the end of the batch. It is pulled once per row so that a row's
    /// parse warnings precede its cast warnings, as Go encodes row by row.
    pub next_row: &'a mut dyn FnMut() -> Result<Option<Vec<Datum>>, DriverError>,
    /// Go `LoadDataController.Restrictive`: a strict SQL mode without
    /// `IGNORE`. Otherwise every value-level error is a warning
    /// (`setNonRestrictiveFlags`).
    pub restrictive: bool,
    /// How many file rows earlier batches encoded: Go's `rowCount` names a
    /// row by its place in the whole file.
    pub first_row: usize,
}

/// Go's statement counters a `LOAD DATA` message reports.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LoadDataCounts {
    /// `StmtCtx.RecordRows`.
    pub records: u64,
    /// `StmtCtx.DeletedRows`.
    pub deleted: u64,
    /// `StmtCtx.CopiedRows`.
    pub copied: u64,
}

/// Go `commitWorker.checkAndInsertOneBatch`: writes `LOAD DATA`'s rows
/// through the INSERT executor -- `batchCheckAndInsert` for IGNORE and
/// REPLACE, `addRecord` otherwise -- and answers Go's counters and the
/// first allocated id. `insert` names the table, the insert columns and the
/// duplicate action; it has no values of its own.
pub fn check_and_insert_one_batch(
    insert: &tidb_ast::InsertStmt,
    rows: LoadDataRows<'_>,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<(LoadDataCounts, Option<u64>), DriverError> {
    // Go `batchCheckAndInsert`'s and the normal arm's `Txn(true)`: the rows
    // are staged in an open transaction. A start timestamp of zero is an
    // activation that failed, which the second call reports.
    let store = crate::statement_store_ref(ctx);
    if store.start_ts() == 0 {
        store.stmt_for_update_ts()?;
    }
    let layout = resolve_insert_target(insert, catalog, current_db, ctx)?;
    let mlogs = MLogTables::wrap(
        catalog,
        [(layout.database.as_str(), layout.table_name.as_str())],
        tidb_table::tables::mview_log::MLogSourceStmt::LoadData,
    )?;
    // Go's LOAD DATA `InsertValues` carries no foreign-key checks.
    let fk = std::cell::RefCell::new(crate::foreign_key::WithForeignKeyTrigger::empty());
    let mut values =
        InsertValues::new(insert, &layout, None, Some(rows.restrictive), catalog, ctx, &fk, &mlogs, None)?;
    values.row_count = rows.first_row;
    let mut batch = Vec::new();
    while let Some(row) = (rows.next_row)()? {
        values.row_count += 1;
        batch.push(values.get_row(row)?);
    }
    values.record_rows = batch.len() as u64;
    if insert.replace || insert.ignore {
        values.batch_check_and_insert(&batch, insert.replace)?;
    } else {
        values.add_records(&batch)?;
    }
    crate::txn_may_flush(ctx)?;
    let counts = LoadDataCounts {
        records: values.record_rows,
        deleted: values.deleted_rows,
        copied: values.copied_rows,
    };
    Ok((counts, (values.last_insert_id != 0).then_some(values.last_insert_id)))
}

/// Go `executorBuilder.buildInsert` / `buildReplace`, the executor's `Open`,
/// `Next` and `Close`, and the statement's foreign-key checks and cascades.
#[allow(clippy::too_many_arguments)]
fn run_insert_exec(
    insert: &tidb_ast::InsertStmt,
    layout: &InsertTargetLayout,
    planned: &PlannedInsert,
    catalog: &mut SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    select_plan: Option<&tidb_planner_core_operator_physicalop::PhysicalPlan>,
    fk_site: FkTriggerSite<'_>,
    dml: &crate::adapter::exec_stmt::DmlExec,
    mut batch: Option<&mut super::batch_dml::BatchDml<'_>>,
) -> Result<(u64, Option<u64>), DriverError> {
    use tidb_table::tables::mview_log::MLogSourceStmt;
    let select_plan = match &insert.source {
        Some(_) => Some(
            select_plan
                .ok_or_else(|| DriverError::unsupported("INSERT SELECT has no retained physical child"))?,
        ),
        None => None,
    };
    let mlogs = MLogTables::wrap(
        catalog,
        [(layout.database.as_str(), layout.table_name.as_str())],
        if insert.replace { MLogSourceStmt::Replace } else { MLogSourceStmt::Insert },
    )?;
    let fk =
        std::cell::RefCell::new(crate::foreign_key::WithForeignKeyTrigger::build(fk_site.triggers, catalog)?);
    fk.borrow().prepare_fk_cascade_context(ctx);
    // The source reads the snapshot the statement started from
    // (`MemBuffer.SnapshotIter`), so it never sees the rows this statement
    // writes.
    let select_exec = select_plan
        .map(|plan| {
            let source_ctx = super::batch_dml::source_context(batch.as_deref(), ctx);
            crate::adapter::exec_stmt::build_prepared_dml_source(plan, catalog, source_ctx.as_ref().unwrap_or(ctx))
        })
        .transpose()?;
    let mut values =
        InsertValues::new(insert, layout, Some(planned), None, catalog, ctx, &fk, &mlogs, Some(dml))?;
    let mut source = select_exec
        .map(|exec| {
            super::DmlSourceCursor::open(exec, ctx.statement_memory(), Some(dml), ctx.chunk_allocator())
        })
        .transpose()?;
    if source.is_none() {
        crate::notify_before_executor_first_run(ctx)?;
    }
    if insert.replace {
        let mut exec = ReplaceExec { values: &mut values };
        exec.next(source.as_mut(), batch.as_deref_mut())?;
        exec.set_message(source.is_some());
    } else {
        // The fields the planner appended to the SELECT for ON DUPLICATE KEY
        // UPDATE.
        let extra_types = source
            .as_ref()
            .zip(planned.actual_col_len)
            .map_or(&[][..], |(source, actual)| source.field_types().get(actual..).unwrap_or_default())
            .to_vec();
        let mut exec = InsertExec::new(&mut values, planned, &extra_types)?;
        exec.next(source.as_mut(), batch.as_deref_mut())?;
        exec.set_message(source.is_some());
    }
    let last_insert_id = values.last_insert_id;
    if let Some(mut source) = source {
        crate::driver::log_no_delay_close(source.close());
    }
    crate::foreign_key::handle_stmt_foreign_key_trigger(
        fk.into_inner(),
        fk_site.triggers,
        fk_site.plan_id,
        catalog,
        ctx,
        batch,
    )?;
    Ok((ctx.affected_rows(), (last_insert_id != 0).then_some(last_insert_id)))
}

/// Go `executorBuilder.wrapTableWithMLogIfExists` over every table a
/// statement writes: the MV log of each written base table whose
/// `MaterializedViewBase` names one.
#[derive(Default)]
pub(crate) struct MLogTables(Vec<(String, String, std::cell::RefCell<tidb_table::tables::mview_log::MLogTable>)>);

impl MLogTables {
    pub(crate) fn wrap<'n>(
        catalog: &SessionExtendedInfoSchema,
        targets: impl IntoIterator<Item = (&'n str, &'n str)>,
        source: tidb_table::tables::mview_log::MLogSourceStmt,
    ) -> Result<Self, DriverError> {
        let mut wrapped = Self::default();
        for (database, name) in targets {
            if wrapped.get(database, name).is_some() {
                continue;
            }
            if let Some(mlog) = wrap_table_with_mlog_if_exists(catalog, database, name, source)? {
                wrapped.0.push((tidb_hack::go_to_lower(database), tidb_hack::go_to_lower(name), mlog));
            }
        }
        Ok(wrapped)
    }

    /// The MV log of the written table `database`.`name`.
    pub(crate) fn get(&self, database: &str, name: &str) -> Option<&std::cell::RefCell<tidb_table::tables::mview_log::MLogTable>> {
        if self.0.is_empty() {
            return None;
        }
        let (database, name) = (tidb_hack::go_to_lower_cow(database), tidb_hack::go_to_lower_cow(name));
        self.0.iter().find(|(d, n, _)| **d == *database && **n == *name).map(|(_, _, mlog)| mlog)
    }
}

pub(crate) fn wrap_table_with_mlog_if_exists(
    catalog: &SessionExtendedInfoSchema,
    database: &str,
    name: &str,
    source: tidb_table::tables::mview_log::MLogSourceStmt,
) -> Result<Option<std::cell::RefCell<tidb_table::tables::mview_log::MLogTable>>, DriverError> {
    let Some(TableEntry::Kv(kv)) = catalog.get_in(database, name) else {
        return Ok(None);
    };
    // The name is copied only for the error that reports it: a table with
    // no materialized view log (every write's case) allocates nothing.
    let (mlog_id, partitioned, table_id) = {
        let meta = kv.read_meta();
        (
            meta.materialized_view_base.as_ref().map_or(0, |base| base.read().mlog_id),
            meta.get_partition_info().is_some(),
            meta.id,
        )
    };
    if mlog_id == 0 {
        return Ok(None);
    }
    if partitioned {
        return Err(tidb_plannererrors::ERR_NOT_SUPPORTED_YET
            .gen_with_stack_by_args(&["materialized view log on partitioned tables".into()])
            .into());
    }
    let Some((_, mlog)) = catalog.table_by_id(mlog_id) else {
        let table_name = kv.read_meta().name.original().to_owned();
        return Err(kv_write_error(tidb_table::tables::KvTableError::Encode(format!(
            "cannot get materialized view log table id={mlog_id} (base={table_name} id={table_id})"
        ))));
    };
    tidb_table::tables::mview_log::wrap_table_with_materialized_view_log(kv, (**mlog).clone(), source)
        .map(|mlog| Some(std::cell::RefCell::new(mlog)))
        .map_err(kv_write_error)
}

/// The one rendering of a byte-backed write failure, so every write path
/// reports the same statement error for the same cause.
///
/// The generation arm is the reason this is shared rather than repeated: a
/// generated column's expression fails with an evaluation error that already
/// carries its own MySQL code (1365 for a zero divisor under
/// `ERROR_FOR_DIVISION_BY_ZERO`), and rendering it as a generic parse failure
/// would replace the code an application branches on.
pub fn kv_write_error(error: tidb_table::tables::KvTableError) -> DriverError {
    match error {
        tidb_table::tables::KvTableError::Storage(error) => error.into(),
        tidb_table::tables::KvTableError::Mysql(error) => {
            DriverError::Exec(crate::ExecError::Mysql(error))
        }
        tidb_table::tables::KvTableError::Generation {
            eval: Some(eval), ..
        } => DriverError::Exec(crate::ExecError::Eval(eval)),
        tidb_table::tables::KvTableError::PartitionEval(eval) => {
            DriverError::Exec(crate::ExecError::Eval(eval))
        }
        tidb_table::tables::KvTableError::CheckConstraint {
            eval: Some(eval), ..
        } => DriverError::Exec(crate::ExecError::Eval(eval)),
        other => DriverError::from(tidb_util::misc::syntax_error(format!(
            "row encode failed: {other:?}"
        ))),
    }
}

/// Applies Go's `ErrCtx.HandleError` rule for partition-routing failures on
/// `INSERT/UPDATE IGNORE`: report one warning and skip the row. Other write
/// failures retain their normal error identity.
pub(crate) fn handle_partition_write_error(
    error: DriverError,
    ignore: bool,
    ctx: &crate::StmtContext,
) -> Result<(), DriverError> {
    match error {
        // Go's `batchCheckAndInsert` (the IGNORE path) downgrades a violated
        // CHECK to a warning and skips the row, exactly like a duplicate key
        // (`insert_common.go:1364-1370`); a plain insert still fails the
        // statement from `addRecord`.
        error
            if ignore
                && (error.equal(&tidb_table::table_errors::ERR_NO_PARTITION_FOR_GIVEN_VALUE)
                    || error.equal(
                        &tidb_table::table_errors::ERR_ROW_DOES_NOT_MATCH_GIVEN_PARTITION_SET,
                    )
                    || error.equal(&tidb_table::table_errors::ERR_CHECK_CONSTRAINT_VIOLATED)) =>
        {
            let warning = error.to_mysql_error();
            ctx.append_mysql_error(tidb_context::WarningLevel::Warning, &warning);
            Ok(())
        }
        error => Err(error),
    }
}

/// Renders a table read failure while preserving the storage layer's
/// retryable-region signal as a transaction error instead of a parse error.
pub(crate) fn kv_read_error(operation: &str, error: tidb_table::tables::KvTableError) -> DriverError {
    match error {
        tidb_table::tables::KvTableError::Storage(error) => error.into(),
        // The table layer's own error (the mutation checker's
        // `ErrInconsistentIndexedValue`, `ErrTempTableFull`, ...) keeps the
        // identity Go returns it with.
        tidb_table::tables::KvTableError::Mysql(error) => DriverError::Exec(ExecError::Mysql(error)),
        // A generated column or partition expression's own error.
        tidb_table::tables::KvTableError::Generation {
            eval: Some(eval), ..
        } => DriverError::Exec(ExecError::Eval(eval)),
        tidb_table::tables::KvTableError::PartitionEval(eval) => DriverError::Exec(ExecError::Eval(eval)),
        // A row that could not be READ is a runtime storage/decode failure;
        // Go surfaces it through its generic 1105 path -- never a 1064, which
        // would tell the client its SQL TEXT was at fault.
        other => DriverError::Exec(ExecError::Internal(
            format!("{operation}: {other:?}").into(),
        )),
    }
}

/// Runs a single-table `UPDATE`, returning MySQL's affected-row count.
///
/// Go `executor.UpdateExec` + `updateRecord`: each row the `WHERE` selects is
/// re-evaluated with the `SET` assignments applied, and a row is written back
/// only when a column actually changed. The affected-row count is the number
/// of CHANGED rows, not the number matched -- an unchanged row is "touched"
/// instead, and a client that negotiated `CLIENT_FOUND_ROWS` sees those
/// successfully matched rows counted too.
///
/// Assignments are evaluated against the row's ORIGINAL values. Go constructs
/// the complete replacement row before it writes any assignment, so one `SET`
/// item cannot observe a previous item's new value.
///
/// Multi-table `UPDATE` lives in `multi_dml`, which reads a joined row
/// source carrying each target's row identity.
///
/// A changed primary-key handle moves the row and rewrites its secondary-index
/// entries. Single-table `ORDER BY`/`LIMIT` is supported (see
/// the retained physical read child).
pub fn run_update_on(
    sql: &str,
    catalog: &mut SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<u64, DriverError> {
    run_update_in(sql, catalog, DEFAULT_DATABASE, ctx)
}

/// [`run_update_on`] resolving unqualified names in `current_db`.
pub fn run_update_in(
    sql: &str,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<u64, DriverError> {
    let stmt = ctx.parse(sql)?;
    let update = match &stmt {
        Stmt::Dml(dml) => match &**dml {
            tidb_ast::DmlStmt::Update(update) => update,
            _ => return Err(DriverError::unsupported("only UPDATE is supported here")),
        },
        _ => return Err(DriverError::unsupported("only UPDATE is supported here")),
    };
    run_update_stmt(update, catalog, current_db, ctx)
}

/// [`run_update_in`]'s body, taking the already-parsed AST directly so
/// `explain::explain_analyze_update_stmt` (which already holds a parsed
/// `UpdateStmt` from the `EXPLAIN ANALYZE` wrapper) can execute the SAME
/// write path real `EXPLAIN ANALYZE UPDATE` runs, rather than re-deriving
/// it or re-parsing the statement text (which `explain`'s callers do not
/// keep around).
pub fn run_update_stmt(
    update: &tidb_ast::UpdateStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<u64, DriverError> {
    run_update_stmt_with_physical(update, catalog, current_db, ctx, None)
}

/// The ordinary UPDATE executor, optionally consuming the cached
/// `Update.SelectPlan` selected by the shared physical planner.
/// Go `Compiler.Compile` for an UPDATE: `buildUpdate`'s refusals,
/// `planner.Optimize` and `CheckPrivilege` over the build's visit infos,
/// answering the final plan [`run_update_stmt_with_physical`] executes.
///
/// # Errors
///
/// The build's refusals, the optimizer's and the privilege check's errors.
pub fn compile_update_plan(
    update: &tidb_ast::UpdateStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<std::sync::Arc<tidb_planner_core_operator_physicalop::PhysicalPlan>, DriverError> {
    // Go `buildUpdateLists` resolves a CTE target's assignment columns and
    // then refuses it (1288); `update_target_columns` takes the same steps.
    if let tidb_ast::UpdateKind::Single(table) = &update.kind {
        if super::planner_bridge::is_cte(update.with.as_ref(), table) {
            super::planner_bridge::update_target_columns(update, catalog, current_db, ctx)?;
            return Err(DriverError::from(
                tidb_plannererrors::ERR_NON_UPDATABLE_TABLE
                    .gen_with_stack_by_args(&[(table.name.join(".")).into(), "UPDATE".into()]),
            ));
        }
    }
    let source = update_source_query(update);
    // Go `planner.Optimize`.
    let optimize = super::start_optimize_region();
    let physical = match &update.kind {
            tidb_ast::UpdateKind::Single(_) => physical_dml_plan(&crate::driver::planner_bridge::driver_hooks(catalog), "Update",
                source.as_ref(),
                MultiDmlRef::Update(update),
                catalog,
                current_db,
                ctx,
                &build_tbl_2_update_columns(update, current_db)?,
            ),
            tidb_ast::UpdateKind::Multi { .. } => multi_dml_physical_plan(&crate::driver::planner_bridge::driver_hooks(catalog), MultiDmlRef::Update(update),
                catalog,
                current_db,
                ctx,
                super::planner_bridge::BuildVisits::Check,
            )
            .map(|(plan, _)| plan),
    }?;
    optimize.end();
    Ok(std::sync::Arc::new(physical))
}

/// Runs an UPDATE through its already optimized physical plan (Go
/// `UpdateExec`), compiling one when the caller has none. The process list
/// keeps a reference to the plan (Go's plan pointer), not a copy: the plan is
/// made unique once to prepare it, then only read.
pub fn run_update_stmt_with_physical(
    update: &tidb_ast::UpdateStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    physical_plan: Option<&mut std::sync::Arc<tidb_planner_core_operator_physicalop::PhysicalPlan>>,
) -> Result<u64, DriverError> {
    let Some(plan) = physical_plan else {
        let mut plan = compile_update_plan(update, catalog, current_db, ctx)?;
        return run_update_stmt_with_physical(update, catalog, current_db, ctx, Some(&mut plan));
    };
    if is_table_dual(plan) {
        crate::explain::publish_shared_physical_process_info(ctx, plan, catalog)?;
        return Ok(0);
    }
    prepare_update_plan(
        tidb_planner_core_operator_physicalop::PhysicalPlan::make_unique(plan),
        catalog,
        ctx,
    )?;
    crate::explain::publish_shared_physical_process_info(ctx, plan, catalog)?;
    let (written, _execution) = run_prepared_update(update, catalog, ctx, plan)?;
    // An UPDATE commits once: only INSERT and DELETE batch, and its
    // cascades are UPDATEs too.
    handle_plan_foreign_key_trigger(written.fk, plan, catalog, ctx, None)?;
    // Go `UpdateExec.setMessage` from its `Close`.
    update::set_message(ctx, written.matched);
    // Go reads `StmtCtx.AffectedRows` once the statement, its foreign-key
    // cascades included, has run.
    Ok(ctx.affected_rows())
}

/// Whether Go `tryUpdatePointPlan` / `tryDeletePointPlan` planned the whole
/// statement as a `PhysicalTableDual`: it writes no row and sets no message.
fn is_table_dual(plan: &tidb_planner_core_operator_physicalop::PhysicalPlan) -> bool {
    matches!(plan, tidb_planner_core_operator_physicalop::PhysicalPlan::TableDual(_))
}

/// Go `ExecStmt.buildExecutor`'s preparation of an UPDATE plan.
fn prepare_update_plan(
    plan: &mut tidb_planner_core_operator_physicalop::PhysicalPlan,
    catalog: &SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<(), DriverError> {
    mark_dml_point_source_lock(plan, ctx.pessimistic_transaction());
    crate::mem_table_retrieval::prepare_execution_plan(plan, catalog, ctx)?;
    crate::isolation_advise::advise_optimize_with_plan(ctx, plan, false);
    Ok(())
}

/// Go `handleNoDelayExecutor` over a prepared UPDATE plan, which it only
/// reads; returns the rows written and the execution's regions, which stay
/// open through the foreign-key cascades.
fn run_prepared_update(
    update: &tidb_ast::UpdateStmt,
    catalog: &mut SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    plan: &tidb_planner_core_operator_physicalop::PhysicalPlan,
) -> Result<(update::UpdateWritten, super::DmlExecutionRegions), DriverError> {
    crate::isolation_advise::update_for_update_ts(ctx, catalog)?;
    // Go `runStmt` -> `handleNoDelayExecutor` -> the DML executor's `Next`.
    let execution = super::begin_dml_execution("*executor.UpdateExec.Next");
    let dml = crate::adapter::exec_stmt::DmlExec::new_update(plan, ctx);
    let written = update::execute(update, dml_root(plan, "Update")?, catalog, ctx, &dml)?;
    Ok((written, execution))
}

pub use tidb_planner::point_get_plan::{handed_point_plan, PointPlanKind, PointPlanVal};

/// Go `prefetchPointPlanKeys` over one statement of a multi-statement query:
/// `TryFastPlan`'s point plan for it, which the statement is handed when it
/// runs (`PointPlanKey`), and, for a point UPDATE or DELETE (Go prefetches
/// no other statement's keys), the unique-index and row keys it reads.
pub fn prefetch_point_plan_keys(
    stmt: &tidb_ast::Stmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<(PointPlanVal, Option<(Vec<Vec<u8>>, Vec<Vec<u8>>)>), DriverError> {
    // The prefetch's `TryFastPlan` reports its conversion warnings into the
    // context the statement's `ResetContextOfStmt` then replaces.
    let point = try_point_plan(stmt, catalog, current_db, ctx);
    let keys = match (&point.plan, point.kind) {
        (Some(plan), PointPlanKind::Dml) => {
            Some(crate::point_get::point_plan_prefetch_keys(plan, catalog, ctx)?)
        }
        _ => None,
    };
    Ok((point, keys))
}

/// Go `TryFastPlan` over any statement, ahead of the statement's own
/// planning: its warnings are dropped, and an error is no plan.
pub fn try_point_plan(
    stmt: &tidb_ast::Stmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> PointPlanVal {
    let warning_bookmark = ctx.warning_count();
    let plan_ids = tidb_planner_core_base::PlanIdAllocator::new();
    let (kind, fast) = match stmt {
        tidb_ast::Stmt::Query(query) => match query.as_ref() {
            tidb_ast::QueryStmt::Select(select) => (
                PointPlanKind::Select,
                super::point_get_plan::try_fast_plan_checked(select, catalog, current_db, ctx, &|database, table| {
                    crate::table_privilege::check_fast_plan_privilege(
                        ctx,
                        catalog,
                        database,
                        table,
                        &[tidb_mysql::SelectPriv],
                    )
                }),
            ),
            tidb_ast::QueryStmt::SetOpr(_) => (PointPlanKind::Other, Ok(None)),
        },
        tidb_ast::Stmt::Dml(dml) => {
            let (source, write_privilege) = match dml.as_ref() {
                tidb_ast::DmlStmt::Update(update) if try_update_point_plan(update) => {
                    (update_source_query(update), tidb_mysql::UpdatePriv)
                }
                tidb_ast::DmlStmt::Delete(delete) => (delete_source_query(delete), tidb_mysql::DeletePriv),
                _ => (None, tidb_mysql::UpdatePriv),
            };
            match source {
                Some(tidb_ast::QueryStmt::Select(select)) => (
                    PointPlanKind::Dml,
                    super::point_get_plan::try_dml_point_plan(
                        &select,
                        catalog,
                        current_db,
                        ctx,
                        &plan_ids,
                        &|database, table| {
                            crate::table_privilege::check_fast_plan_privilege(
                                ctx,
                                catalog,
                                database,
                                table,
                                &[tidb_mysql::SelectPriv, write_privilege],
                            )
                        },
                    ),
                ),
                _ => (PointPlanKind::Other, Ok(None)),
            }
        }
        _ => (PointPlanKind::Other, Ok(None)),
    };
    ctx.truncate_warnings(warning_bookmark);
    // Go `TryFastPlan` answers no plan rather than an error.
    PointPlanVal { kind, plan: fast.ok().flatten(), plan_ids: plan_ids.current() }
}

/// Go `tryUpdatePointPlan` / `tryDeletePointPlan`: an UPDATE's or DELETE's
/// point source carries `Lock` in a pessimistic transaction, so its executor
/// locks the row inside `Next` before reading it (`PointGetExecutor.getAndLock`).
/// A cached plan is marked per execution, because the transaction mode of the
/// execution, not of the caching, decides it.
fn mark_dml_point_source_lock(plan: &mut tidb_planner_core_operator_physicalop::PhysicalPlan, pessimistic: bool) {
    use tidb_planner_core_operator_physicalop::PhysicalPlan;
    match plan {
        PhysicalPlan::Dml(root) => {
            if let Some(child) = root.select_plan.as_mut() {
                mark_dml_point_source_lock(child, pessimistic);
            }
        }
        PhysicalPlan::TableReader(reader) => {
            if let Some(child) = reader.table_plan.as_mut() {
                mark_dml_point_source_lock(child, pessimistic);
            }
        }
        PhysicalPlan::PointGet(point) if point.select_lock.is_none() => point.lock = pessimistic,
        PhysicalPlan::BatchPointGet(batch) if batch.select_lock.is_none() => {
            batch.lock = pessimistic;
        }
        _ => {}
    }
}

/// Runs a single-table `DELETE`, returning the number of removed rows.
///
/// Go `executor.DeleteExec`: every row the `WHERE` selects is removed, and the
/// affected-row count is simply that count.
///
/// `DELETE IGNORE` checks restrictions before each candidate row and
/// downgrades violations to warnings; ordinary checks see the final buffer.
///
/// `QUICK` is a parser-only storage hint in Go: neither its planner nor its
/// executor reads `DeleteStmt.Quick`, so it has the same row/count behavior
/// as plain `DELETE` here. Single-table `ORDER BY`/`LIMIT` is supported (see
/// the retained physical read child). A `RETURNING` clause is parsed and
/// silently ignored, matching Go, where the planner and executor never read
/// `DeleteStmt.Returning`.
pub fn run_delete_on(
    sql: &str,
    catalog: &mut SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
) -> Result<u64, DriverError> {
    run_delete_in(sql, catalog, DEFAULT_DATABASE, ctx)
}

/// [`run_delete_on`] resolving unqualified names in `current_db`.
pub fn run_delete_in(
    sql: &str,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<u64, DriverError> {
    let stmt = ctx.parse(sql)?;
    let delete = match &stmt {
        Stmt::Dml(dml) => match &**dml {
            tidb_ast::DmlStmt::Delete(delete) => delete,
            _ => return Err(DriverError::unsupported("only DELETE is supported here")),
        },
        _ => return Err(DriverError::unsupported("only DELETE is supported here")),
    };
    run_delete_stmt(delete, catalog, current_db, ctx)
}

/// [`run_delete_in`]'s body, taking the already-parsed AST directly -- see
/// [`run_update_stmt`]'s doc for why `explain::explain_analyze_delete_stmt`
/// needs this split.
pub fn run_delete_stmt(
    delete: &tidb_ast::DeleteStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<u64, DriverError> {
    run_delete_stmt_with_physical(delete, catalog, current_db, ctx, None, None)
}

/// Go `buildDelete`'s refusals of a single-table DELETE's target. The outer
/// error is a name without a database, which Go's preprocessor raises.
fn check_delete_target(
    delete: &tidb_ast::DeleteStmt,
    table_ref: &tidb_ast::TableRef,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<Result<(), tidb_planner_core_base::PlanError>, DriverError> {
    use tidb_planner_core_base::PlanError;
    // `isCTE(tblW)` comes first: a CTE shadows any table of its name.
    if super::planner_bridge::is_cte(delete.with.as_ref(), table_ref) {
        return Ok(Err(PlanError::from(
            tidb_plannererrors::ERR_NON_UPDATABLE_TABLE
                .gen_with_stack_by_args(&[(table_ref.name.join(".")).into(), "DELETE".into()]),
        )));
    }
    let (database, name) = single_table_name(table_ref, current_db)?;
    Ok(match catalog.get_in(&database, &name) {
        Some(TableEntry::View(_)) => {
            Err(PlanError::internal(format!("delete view {name} is not supported now")))
        }
        Some(TableEntry::Sequence(_)) => {
            Err(PlanError::internal(format!("delete sequence {name} is not supported now")))
        }
        Some(TableEntry::Kv(kv)) => tidb_planner::util::check_mview_updatable(
            &tidb_planner::util::MViewSessionVars::of(ctx),
            &kv.read_meta(),
            &name,
            "DELETE",
        ),
        _ => Ok(()),
    })
}

/// The ordinary DELETE executor, optionally consuming the cached
/// `Delete.SelectPlan` selected by the shared physical planner.
/// Go `Compiler.Compile` for a DELETE: `buildDelete`'s refusals,
/// `planner.Optimize` and `CheckPrivilege` over the build's visit infos,
/// answering the final plan [`run_delete_stmt_with_physical`] executes.
///
/// # Errors
///
/// The build's refusals, the optimizer's and the privilege check's errors.
pub fn compile_delete_plan(
    delete: &tidb_ast::DeleteStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<std::sync::Arc<tidb_planner_core_operator_physicalop::PhysicalPlan>, DriverError> {
    let source = delete_source_query(delete);
    if let (tidb_ast::DeleteKind::Single(table_ref), Some(source)) = (&delete.kind, &source) {
        if let Err(refusal) = check_delete_target(delete, table_ref, catalog, current_db, ctx)? {
            return Err(super::planner_error_to_driver(super::planner_bridge::refusal_after_source(
                &super::planner_bridge::driver_hooks(catalog),
                source,
                refusal,
                catalog,
                current_db,
                ctx,
            )));
        }
    }
    // Go `planner.Optimize`.
    let optimize = super::start_optimize_region();
    let physical = match &delete.kind {
            tidb_ast::DeleteKind::Single(_) => physical_dml_plan(&crate::driver::planner_bridge::driver_hooks(catalog), "Delete",
                source.as_ref(),
                MultiDmlRef::Delete(delete),
                catalog,
                current_db,
                ctx,
                &fk_spec_for_delete(delete, current_db)?,
            ),
            tidb_ast::DeleteKind::Multi { .. } => multi_dml_physical_plan(&crate::driver::planner_bridge::driver_hooks(catalog), MultiDmlRef::Delete(delete),
                catalog,
                current_db,
                ctx,
                super::planner_bridge::BuildVisits::Check,
            )
            .map(|(plan, _)| plan),
    }?;
    optimize.end();
    Ok(std::sync::Arc::new(physical))
}

/// Runs a DELETE through its already optimized physical plan (Go
/// `DeleteExec`).
pub fn run_delete_stmt_with_physical(
    delete: &tidb_ast::DeleteStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    physical_plan: Option<&mut std::sync::Arc<tidb_planner_core_operator_physicalop::PhysicalPlan>>,
    mut batch: Option<&mut super::batch_dml::BatchDml<'_>>,
) -> Result<u64, DriverError> {
    use tidb_planner_core_operator_physicalop::PhysicalPlan;
    let Some(plan) = physical_plan else {
        let mut plan = compile_delete_plan(delete, catalog, current_db, ctx)?;
        return run_delete_stmt_with_physical(delete, catalog, current_db, ctx, Some(&mut plan), batch);
    };
    if is_table_dual(plan) {
        crate::explain::publish_shared_physical_process_info(ctx, plan, catalog)?;
        return Ok(0);
    }
    let prepared = PhysicalPlan::make_unique(plan);
    mark_dml_point_source_lock(prepared, ctx.pessimistic_transaction());
    crate::mem_table_retrieval::prepare_execution_plan(prepared, catalog, ctx)?;
    crate::isolation_advise::advise_optimize_with_plan(ctx, prepared, false);
    crate::explain::publish_shared_physical_process_info(ctx, plan, catalog)?;
    crate::isolation_advise::update_for_update_ts(ctx, catalog)?;
    // Go `runStmt` -> `handleNoDelayExecutor` -> the DML executor's `Next`.
    let _execution = super::begin_dml_execution("*executor.DeleteExec.Next");
    let dml = crate::adapter::exec_stmt::DmlExec::new(plan, ctx);
    let fk = delete::execute(delete, dml_root(plan, "Delete")?, catalog, ctx, &dml, batch.as_deref_mut())?;
    handle_plan_foreign_key_trigger(fk, plan, catalog, ctx, batch)?;
    // Go reads `StmtCtx.AffectedRows` once the statement, its foreign-key
    // cascades included, has run.
    Ok(ctx.affected_rows())
}


/// A one-row chunk holding `row`, so an expression can be evaluated over it.
///
/// `field_types` is the SCHEMA the expression was built against, and it is
/// what decides the chunk's width. A row read straight from storage is wider
/// than that when the table has hidden expression-index columns; those are
/// the TAIL (see `tidb_ddl_build::expression_index`), and no expression a statement
/// can write is able to name one, so the visible prefix is exactly the row
/// the expression means.
pub(crate) fn row_chunk(
    row: &[Datum],
    field_types: &[FieldType],
) -> Result<tidb_chunk::chunk::Chunk, DriverError> {
    let mut chunk = tidb_chunk::chunk::Chunk::new_chunk_with_capacity(field_types, 1);
    for (i, value) in row.iter().take(field_types.len()).enumerate() {
        chunk.append_datum(i, value);
    }
    // A row SHORTER than the schema (a partially built one) still has to
    // present every column, or a reference to a trailing one reads off the
    // end.
    for i in row.len()..field_types.len() {
        chunk.append_datum(i, &Datum::Null);
    }
    Ok(chunk)
}

/// The integer a record handle reports as `_tidb_rowid`.
///
/// A partitioned heap table keys its rows by `(partition_id, handle)` and Go
/// reports the handle, which is why the same rowid recurs across partitions.
/// A common handle has no rowid at all, and the leaf never offers the column
/// for such a table.
pub(crate) fn extra_handle_value(handle: &tidb_table::tables::TableHandle) -> Option<i64> {
    fn integer(handle: &tidb_tablecodec::table_key::RecordHandle) -> Option<i64> {
        match handle {
            tidb_tablecodec::table_key::RecordHandle::Int(value) => Some(*value),
            tidb_tablecodec::table_key::RecordHandle::Partition { handle, .. } => integer(handle),
            tidb_tablecodec::table_key::RecordHandle::Common(_) => None,
        }
    }
    integer(&handle.record_handle())
}
