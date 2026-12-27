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

pub use tidb_planner::plan_cache::{PlanCacheExecution, PlanCacheStmt, build_prepared_dml_plan};
pub(crate) use tidb_planner::dml_optimize::*;
use super::*;
use tidb_table::tables::AutoRandomError;
use tidb_table::tables::AutoRandom;
use tidb_table::tables::AutoIncrement;
use tidb_autoid::AutoIdError;

mod defaults;
pub(crate) mod delete_record;
pub(crate) mod exchange_partition;
pub(crate) mod update_record;

use delete_record::DeleteRecords;
use tidb_planner_core_operator_physicalop::FkTriggerNode;
use update_record::UpdateRecords;


pub(crate) use defaults::{
    column_default, column_metadata, kv_column_metadata, materialize_column_default,
    stored_column_metadata, ColumnDefaultMeta, DefaultUse, PreparedOnUpdateNow,
    set_value_for_ref_column,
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
    super::physical_builder::prepare_execution_plan(PhysicalPlan::make_unique(plan), catalog, ctx)?;
    crate::isolation_advise::advise_optimize_with_plan(ctx, plan, insert.replace || !insert.on_duplicate.is_empty());
    crate::explain::publish_shared_physical_process_info(ctx, plan, catalog)?;
    crate::isolation_advise::update_for_update_ts(ctx, catalog)?;
    // Go `runStmt` -> `handleNoDelayExecutor` -> the DML executor's `Next`.
    let _execution = super::begin_dml_execution(if insert.replace {
        "*executor.ReplaceExec.Next"
    } else {
        "*executor.InsertExec.Next"
    });
    let dml = super::physical_builder::DmlExec::new_insert(plan, ctx);
    let root = dml_root(plan, "Insert")?;
    let target_layout = InsertTargetLayout::of(insert, catalog, current_db, ctx, Some(&root.exec_memo))?;
    let mut fk_triggers = root.fk_triggers.clone();
    let written = dml.next(|| {
        run_insert_rows(
            insert,
            &target_layout,
            Some(planned),
            catalog,
            ctx,
            root.select_plan.as_ref(),
            Some(FkTriggerSite { triggers: &mut fk_triggers, plan_id: root.plan_id }),
            None,
            Some(&dml),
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
    super::physical_builder::prepare_plan_for_explain(&mut physical, catalog, ctx)?;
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

/// Go `UpdateExec`'s result: the rows it matched (its `setMessage` input)
/// and its foreign-key checks and cascades; its affected rows are the
/// statement's (`StmtCtx.AffectedRows`).
pub(crate) struct UpdateWritten {
    pub(crate) matched: u64,
    pub(crate) fk: crate::foreign_key::WithForeignKeyTrigger,
}

/// Go `UpdateExec.setMessage`, from its `Close`: `Changed` is the
/// statement's updated rows, its foreign-key cascades' included.
pub(crate) fn set_update_message(ctx: &crate::StmtContext, matched: u64) {
    ctx.set_message(format!(
        "Rows matched: {matched}  Changed: {}  Warnings: {}",
        ctx.updated_rows(),
        ctx.warning_count()
    ));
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
    super::physical_builder::prepare_execution_plan(plan, catalog, ctx)?;
    match stmt {
        crate::foreign_key::FKCascadeStmt::Delete(delete) => {
            let current_db = cascade_database(&delete.kind_table())?;
            let dml = super::physical_builder::DmlExec::new(plan, ctx);
            let root = dml_root(plan, "Delete")?;
            let (_, fk) = run_delete_with_physical(
                delete,
                catalog,
                &current_db,
                ctx,
                root.select_plan.as_ref(),
                &root.fk_triggers,
                root.delete_col_pos.as_ref(),
                &root.delete_tables,
                &dml,
                batch,
            )?;
            Ok(fk)
        }
        crate::foreign_key::FKCascadeStmt::Update(update) => {
            let current_db = cascade_database(&update.kind_table())?;
            let dml = super::physical_builder::DmlExec::new_update(plan, ctx);
            let tidb_planner_core_operator_physicalop::PhysicalPlan::Dml(root) = plan else {
                return Err(DriverError::unsupported(
                    "UPDATE execution received a non-DML physical root",
                ));
            };
            let written = run_update_with_physical(
                update,
                catalog,
                &current_db,
                ctx,
                root.select_plan.as_ref(),
                Some(root.update_expressions.as_slice()),
                root.fk_triggers.as_slice(),
                (root.update_tables.as_slice(), root.update_assigns.as_slice()),
                &dml,
                Some(&root.exec_memo),
            )?;
            set_update_message(ctx, written.matched);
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
    use super::multi_dml::{multi_dml_physical_plan, MultiDmlRef};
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
        DmlKeep::Auto,
        BuildVisits::Collect(&mut visits),
        None,
    )?;
    Ok(visits)
}








struct InsertTargetLayout {
    /// The table the rest was read off.
    table: std::sync::Arc<tidb_table::tables::TableCommon>,
    database: String,
    table_name: String,
    column_list: Vec<(String, FieldType)>,
    target_offsets: Vec<usize>,
    generated_targets: Vec<bool>,
    column_meta: Vec<ColumnDefaultMeta>,
    /// Every column of the stored row, which ON DUPLICATE offsets address.
    stored_meta: Vec<ColumnDefaultMeta>,
    /// The stored offsets of the visible columns, in order.
    visible_offsets: Vec<usize>,
    /// Where `_tidb_rowid` sits in `column_list`, when the statement named
    /// it. Go appends the same pseudo-column at `len(tCols)` in `fillRow`
    /// and widens the row buffer by one (`initEvalBuffer`), so the value
    /// travels with the row and is taken off it as the record HANDLE rather
    /// than stored as a column.
    extra_handle_offset: Option<usize>,
}

/// Go's message for writing `_tidb_rowid` without `tidb_opt_write_row_id`,
/// raised as a plain error and so reaching the client as 1105.
pub(super) const WRITE_ROW_ID_REFUSED: &str =
    "insert, update and replace statements for _tidb_rowid are not supported";

/// Refuses a statement that names `_tidb_rowid` without
/// `tidb_opt_write_row_id`.
fn refuse_row_id_write(extra_handle_offset: Option<usize>, ctx: &crate::StmtContext) -> Result<(), DriverError> {
    if extra_handle_offset.is_some() && !ctx.allow_write_row_id() {
        return Err(DriverError::unsupported(WRITE_ROW_ID_REFUSED));
    }
    Ok(())
}

#[cfg(any(test, feature = "test-util"))]
static INSERT_TARGET_LAYOUT_BUILDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How many times an INSERT resolved its target's [`InsertTargetLayout`] in
/// this process (a cached plan over an unchanged table keeps it).
#[must_use]
#[cfg(any(test, feature = "test-util"))]
pub fn insert_target_layout_builds() -> u64 {
    INSERT_TARGET_LAYOUT_BUILDS.load(std::sync::atomic::Ordering::Relaxed)
}

impl InsertTargetLayout {
    /// [`resolve_insert_target`], kept in the plan's `memo` and used again
    /// while the catalog still holds the same table (Go's cached `Insert`
    /// plan keeps its `Columns`). What the session decides is checked every
    /// time: the `_tidb_rowid` switch here, and a materialized view's write
    /// check by never keeping such a table.
    fn of(
        insert: &tidb_ast::InsertStmt,
        catalog: &SessionExtendedInfoSchema,
        current_db: &str,
        ctx: &crate::StmtContext,
        memo: Option<&tidb_planner_core_operator_physicalop::ExecMemo>,
    ) -> Result<std::sync::Arc<Self>, DriverError> {
        if let Some(kept) = memo.and_then(|memo| memo.get::<Self>()) {
            let (database, name) = split_table_path(&insert.table, current_db)?;
            if matches!(catalog.get_in(database, name), Some(TableEntry::Kv(kv)) if std::sync::Arc::ptr_eq(kv, &kept.table)) {
                refuse_row_id_write(kept.extra_handle_offset, ctx)?;
                return Ok(kept);
            }
        }
        let layout = std::sync::Arc::new(resolve_insert_target(insert, catalog, current_db, ctx)?);
        if let Some(memo) = memo {
            layout.keep_in(memo);
        }
        Ok(layout)
    }

    fn keep_in(self: &std::sync::Arc<Self>, memo: &tidb_planner_core_operator_physicalop::ExecMemo) {
        let info = self.table.read_meta();
        if info.materialized_view.is_none()
            && info.materialized_view_log.is_none()
            && info.materialized_view_shadow.is_none()
        {
            memo.set(std::sync::Arc::clone(self));
        }
    }
}

/// Resolves everything owned by the INSERT target before an INSERT SELECT
/// source is executed. Go plans the target and rejects a view, sequence,
/// unknown field or generated target before opening the source executor; a
/// source with user-variable or sequence side effects must not run first.
fn resolve_insert_target(
    insert: &tidb_ast::InsertStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
) -> Result<InsertTargetLayout, DriverError> {
    // Go `getAffectCols` (`buildInsert`): the columns the statement writes,
    // `_tidb_rowid` among them for a heap table that names it. A view
    // or a sequence is refused there.
    let planned = super::planner_bridge::insert_target(insert, catalog, current_db, ctx)
        .map_err(super::planner_error_to_driver)?;
    let (database, table_name) = split_table_path(&insert.table, current_db)?;
    let (database, table_name) = (database.to_owned(), table_name.to_owned());
    let table = catalog.get_in(&database, &table_name).ok_or_else(|| {
        DriverError::from(
            tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                .gen_with_stack_by_args(&[(&database).into(), (&table_name).into()]),
        )
    })?;
    let TableEntry::Kv(kv) = table else {
        return Err(DriverError::Mysql(MysqlError::from_terror(
            &tidb_table::table_errors::ERR_UNSUPPORTED_OP.gen_with_stack_by_args(&[]),
        )));
    };
    #[cfg(any(test, feature = "test-util"))]
    INSERT_TARGET_LAYOUT_BUILDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tidb_planner::plan_builder::insert_values::InsertTarget {
        columns: column_list,
        generated: generated_targets,
        offsets: target_offsets,
        extra_handle_offset,
        ..
    } = planned;
    // Go `initInsertColumns`: `_tidb_rowid` is writable only under
    // `tidb_opt_write_row_id`.
    refuse_row_id_write(extra_handle_offset, ctx)?;
    let mut column_meta = column_metadata(table);
    // The pseudo-column carries the same shape as a stored one so every
    // per-target lookup below stays indexed the same way. It is never
    // generated, and its "default" is the NULL that means "allocate a
    // handle" (Go `adjustImplicitRowID`'s `!hasValue` branch).
    if extra_handle_offset.is_some() {
        column_meta.push(ColumnDefaultMeta {
            default_value: None,
            not_null: false,
            no_default_value: false,
            name: tidb_ast::CiString::new(tidb_model::column::EXTRA_HANDLE_NAME),
            field_type: FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            column_info_version: 0,
            generated: false,
        });
    }
    // Go `initInsertColumns`' `table.CheckOnce`, after the planner's checks:
    // a column named twice, in the column list or the SET form.
    for (position, &offset) in target_offsets.iter().enumerate() {
        if target_offsets[..position].contains(&offset) {
            return Err(DriverError::from(
                (&tidb_table::table_errors::ERR_DUPLICATE_COLUMN).gen_with_stack(format!(
                    "Column '{}' specified twice",
                    column_list[offset].0
                )),
            ));
        }
    }
    Ok(InsertTargetLayout {
        table: std::sync::Arc::clone(kv),
        stored_meta: kv.columns().iter().map(kv_column_metadata).collect(),
        visible_offsets: kv.visible_offsets().to_vec(),
        database,
        table_name,
        column_list,
        target_offsets,
        generated_targets,
        column_meta,
        extra_handle_offset,
    })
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
    expressions: std::sync::Arc<tidb_planner_core_operator_physicalop::InsertExpressions>,
    /// Go `actualColLen`.
    actual_col_len: Option<usize>,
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
    let mut counts = LoadDataCounts::default();
    // Go `batchCheckAndInsert`'s and the normal arm's `Txn(true)`: the rows
    // are staged in an open transaction. A start timestamp of zero is an
    // activation that failed, which the second call reports.
    let store = crate::statement_store_ref(ctx);
    if store.start_ts() == 0 {
        store.stmt_for_update_ts()?;
    }
    // Go's LOAD DATA `InsertValues` carries no foreign-key checks.
    let (_, first_allocated) = run_insert_rows(
        insert,
        &resolve_insert_target(insert, catalog, current_db, ctx)?,
        None,
        catalog,
        ctx,
        None,
        None,
        Some((rows, &mut counts)),
        None,
        // Go's LOAD DATA commits its own batches.
        None,
    )?;
    Ok((counts, first_allocated))
}

/// The table is re-borrowed per use rather than held across the loop,
/// because REPLACE's row removal runs the PARENT-side referential
/// operators, and those write the DEPENDENT tables the statement never
/// named -- reachable only from the catalog, not from this table.
fn target<'a>(
    catalog: &'a mut SessionExtendedInfoSchema,
    database: &str,
    table_name: &str,
) -> std::sync::Arc<tidb_table::tables::TableCommon> {
    // The shared table, as Go's `table.Table`: a row write does not
    // copy the catalog entry.
    match catalog.get_in(database, table_name) {
        Some(TableEntry::Kv(kv)) => std::sync::Arc::clone(kv),
        _ => unreachable!("INSERT through a view is refused above"),
    }
}

/// Go `InsertValues.removeRow`: removes the row a unique entry of the row to
/// be inserted names, unless both rows are the same (`true`); that one stays,
/// its keys locked as an unchanged row's.
#[allow(clippy::too_many_arguments)]
fn remove_row(
    catalog: &mut SessionExtendedInfoSchema,
    database: &str,
    table_name: &str,
    removals: &mut DeleteRecords<'_>,
    conflict: &tidb_table::tables::RowConflict,
    row: &[Datum],
    in_replace: bool,
    ignore: bool,
    ctx: &crate::StmtContext,
) -> Result<bool, DriverError> {
    let handle = &conflict.handle;
    let table = target(catalog, database, table_name);
    let existing = table
        .conflicting_row(crate::statement_store_ref(ctx), conflict, &old_row_decode_context(&table, database, ctx))
        .map_err(|e| kv_read_error("row read failed", e))
        .and_then(|row| {
            row.ok_or_else(|| {
                DriverError::from(tidb_terror::MysqlError::unknown(format!(
                    "can not be duplicated row, due to old row not found. handle {handle} not found"
                )))
            })
        })
        .inspect_err(|_| {
            tidb_logutil::bg_logger().error(
                "get old row failed when replace",
                &[
                    tidb_log::Field::string("handle", handle.to_string()),
                    tidb_log::Field::string("toBeInsertedRow", tidb_datatype::datums_to_str_no_err(row)),
                ],
            );
        })?;
    let identical = update_record::equal_datums_as_binary(&existing, row)?;
    if identical {
        let mut key_set = update_record::LOCK_ROW_KEY;
        if ctx.lock_unchanged_keys() {
            key_set |= update_record::LOCK_UNIQUE_KEYS;
        }
        update_record::add_unchanged_keys_for_lock_by_row(&table, handle, row, key_set, ctx)?;
    } else {
        removals.write(catalog, database, table_name, handle, &existing, ignore, ctx)?;
    }
    if in_replace {
        ctx.add_affected_rows(1);
    }
    Ok(identical)
}

/// Go `InsertValues.handleDuplicateKey` of a row that is not replaced: the
/// duplicate is a warning, and the key joins the pessimistic locks.
fn handle_duplicate_key(conflict: tidb_table::tables::RowConflict, ctx: &crate::StmtContext) {
    if ctx.pessimistic_transaction() && ctx.lock_unchanged_keys() {
        if let Some(keys) = ctx.selected_lock_keys() {
            keys.insert(conflict.key);
        }
    }
    let warning = kv_write_error(conflict.error).to_mysql_error();
    ctx.append_sql_warn(tidb_context::SqlWarn::from_error(
        tidb_context::WarningLevel::Warning,
        warning.code,
        warning.message.clone(),
        warning.identity,
    ));
}

#[allow(clippy::too_many_arguments)]
fn run_insert_rows(
    insert: &tidb_ast::InsertStmt,
    target_layout: &InsertTargetLayout,
    planned: Option<&PlannedInsert>,
    catalog: &mut SessionExtendedInfoSchema,
    ctx: &crate::StmtContext,
    physical_source: Option<&tidb_planner_core_operator_physicalop::PhysicalPlan>,
    fk_site: Option<FkTriggerSite<'_>>,
    load: Option<(LoadDataRows<'_>, &mut LoadDataCounts)>,
    dml: Option<&super::physical_builder::DmlExec>,
    mut batch: Option<&mut super::batch_dml::BatchDml<'_>>,
) -> Result<(u64, Option<u64>), DriverError> {
    let (mut load_rows, mut load_counts) = match load {
        Some((rows, counts)) => (Some(rows), Some(counts)),
        None => (None, None),
    };
    let load_restrictive = load_rows.as_ref().map(|rows| rows.restrictive);
    let load_first_row = load_rows.as_ref().map_or(0, |rows| rows.first_row);
    // Go reads value-level leniency off IGNORE for an INSERT and off
    // `Restrictive` for LOAD DATA, whose duplicate action is separate.
    let lenient = load_restrictive.map_or(insert.ignore, |restrictive| !restrictive);
    if insert.replace && !insert.on_duplicate.is_empty() {
        return Err(DriverError::unsupported("partitions are not supported yet"));
    }

    let (planned_lists, planned_on_duplicate, actual_col_len, planned_generated) = match planned {
        Some(planned) => (
            planned.expressions.lists.as_slice(),
            planned.expressions.on_duplicate.as_slice(),
            planned.actual_col_len,
            Some(planned.expressions.generated.as_slice()).filter(|generated| !generated.is_empty()),
        ),
        None => (&[][..], &[][..], None, None),
    };
    let eval_chunk = {
        let mut chunk = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
        chunk.set_num_virtual_rows(1);
        chunk
    };
    // The fields Go appended to the SELECT for the assignments, typed as the
    // source plan outputs them.
    let extra_types: Vec<FieldType> = match (physical_source.as_deref(), actual_col_len) {
        (Some(physical), Some(actual)) => physical
            .schema()
            .map(|schema| {
                schema
                    .columns
                    .iter()
                    .skip(actual)
                    .map(|column| {
                        column.ret_type.as_deref().map_or_else(|| FieldType::new(tidb_datatype::FieldTypeCode::Null), tidb_datatype::FieldType::clone)
                    })
                    .collect()
            })
            .unwrap_or_default(),
        _ => Vec::new(),
    };

    // Go `insertRowsFromSelect`: the source is read chunk by chunk, each
    // chunk's rows written before the next is read. It reads the snapshot the
    // statement started from (`MemBuffer.SnapshotIter`), so it never sees the
    // rows this statement writes.
    let mut source = match &insert.source {
        // LOAD DATA's rows arrive one at a time below.
        _ if load_rows.is_some() => None,
        Some(_) => {
            let physical = physical_source.ok_or_else(|| {
                DriverError::unsupported("INSERT SELECT has no retained physical child")
            })?;
            let source_ctx = super::batch_dml::source_context(batch.as_deref(), ctx);
            let source_ctx = source_ctx.as_ref().unwrap_or(ctx);
            let exec = super::physical_builder::build_prepared_dml_source(physical, catalog, source_ctx)?;
            Some(super::DmlSourceCursor::open(exec, ctx.statement_memory(), dml, ctx.chunk_allocator())?)
        }
        None => None,
    };
    // A VALUES list: no source query and no LOAD DATA rows.
    let values_insert = insert.source.is_none() && load_rows.is_none();

    let InsertTargetLayout {
        database,
        table_name,
        column_list,
        extra_handle_offset,
        target_offsets,
        generated_targets,
        column_meta,
        stored_meta,
        visible_offsets,
        table: _,
    } = target_layout;
    let extra_handle_offset = *extra_handle_offset;
    // EXCHANGE PARTITION's write-only state restricts the rows, against the
    // other table (resolved before the target is borrowed for the write).
    let exchange_check =
        exchange_partition::exchange_partition_check(catalog, &database, &table_name)?;
    let TableEntry::Kv(kv) = catalog
        .get_in(&database, &table_name)
        .ok_or(DriverError::unsupported("table not found in catalog"))?
    else {
        unreachable!("the INSERT target was validated before reading its source")
    };
    let is_ttl_table = kv.read_meta().ttl_info.is_some();

    // Go's planner wraps a partitioned INSERT target in
    // `partitionTableWithGivenSets`: names are resolved once, then every
    // completed row is routed normally and checked against this id set at the
    // table write boundary.  This is deliberately not a read restriction.
    let insert_partition_ids = if insert.partitions.is_empty() {
        None
    } else {
        let Some(_) = kv.partition() else {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_PARTITION_CLAUSE_ON_NONPARTITIONED
                    .gen_with_stack_by_args(&[]),
            ));
        };
        Some(
            tidb_planner_core_rule::rule_partition_processor::pruners::ids_for_selected_partitions(
                    &kv.read_meta().get_partition_info().expect("partitioned").read(),
                    &insert.partitions)
                .map_err(|partition| {
                    DriverError::from(
                        tidb_table::table_errors::ERR_UNKNOWN_PARTITION
                            .gen_with_stack_by_args(&[
                                partition.into(),
                                table_name.clone().into(),
                            ]),
                    )
                })?,
        )
    };

    let auto_increment_offset = kv.auto_increment_offset();
    // Until generation makes it a stored row, a row holds the visible
    // columns, where an auto-id column sits at its visible position.
    let visible_position =
        |stored: usize| visible_offsets.iter().position(|offset| *offset == stored);
    let auto_random_position = kv.auto_random().and_then(|spec| visible_position(spec.offset));
    let mut first_allocated: Option<u64> = None;

    // A source query supplies already-evaluated values; a VALUES list
    // supplies expressions. Both fill the same target offsets.
    if insert.source.is_none() {
        crate::notify_before_executor_first_run(ctx)?;
    }
    // Go `ResetContextOfStmt`'s `ast.InsertStmt` arm:
    //   ErrGroupBadNull  = error when !IgnoreErr && (strict || len(stmt.Lists) == 1)
    //   ErrGroupNoDefault = error when strict
    // `stmt.Lists` is the VALUES lists, so an `INSERT ... SELECT` is never
    // "single" no matter how many rows the query returns -- which is why the
    // count below reads the AST and not `row_count`.
    //
    // This is the ONE value-level rule `IGNORE` does not reach through
    // `strict` alone: the single-row promotion holds in every SQL mode, so an
    // `IGNORE` statement has to override it separately. Captured from TiDB,
    // `INSERT IGNORE INTO t(a INT NOT NULL) VALUES (NULL)` under the default
    // strict mode warns 1048 and stores `0`. Go's rule also needs
    // `tidb_enable_strict_not_null_check`, which the statement context
    // carries.
    // LOAD DATA keeps the default error level unless it is not restrictive
    // (`setNonRestrictiveFlags`); neither the one-row rule nor
    // `tidb_enable_strict_not_null_check` reaches it.
    let bad_null_level = crate::bad_null::NullLevel::from_is_error(match load_restrictive {
        Some(restrictive) => restrictive,
        None => {
            !ctx.ignore_err()
                && (ctx.strict() || insert.rows.len() == 1)
                && ctx.strict_not_null_check()
        }
    });

    // Go builds every VALUES list in the planner (`buildValuesListOfInsert`,
    // row-major and before execution), so the expressions -- explicit
    // DEFAULTs included -- arrive already lowered over the target.
    let prepared_value_rows: &[Vec<Option<Expression>>] = planned_lists;
    let mut previous_width = target_offsets.len();
    if values_insert && prepared_value_rows.len() != insert.rows.len() {
        return Err(DriverError::unsupported(
            "an INSERT's VALUES lists were not planned",
        ));
    }

    // Go resolves ON DUPLICATE after the VALUES lists and before execution
    // (`ResolveOnDuplicate`), so generated-column and DEFAULT errors were
    // visible at plan time even when no candidate row conflicts.
    let on_duplicate_assignments = planned_on_duplicate
        .iter()
        .map(|assignment| PreparedOnDuplicateAssignment {
            offset: assignment.offset,
            value: assignment.expr.clone(),
            lazy_error: assignment
                .lazy_error
                .clone()
                .map(super::planner_error_to_driver),
        })
        .collect::<Vec<_>>();
    let table_types = column_list.iter().map(|(_, field_type)| field_type.clone());
    let prepared_on_duplicate = PreparedOnDuplicate {
        // The duplicate row is a stored row, where each visible column sits
        // at its stored offset.
        on_update_now: PreparedOnUpdateNow::new(
            &stored_meta,
            on_duplicate_assignments
                .iter()
                .map(|assignment| visible_offsets[assignment.offset]),
        )?,
        visible_offsets: visible_offsets.clone(),
        assignments: on_duplicate_assignments,
        extra_handle: extra_handle_offset.is_some(),
        selected_partitions: insert_partition_ids.clone(),
        extra_len: extra_types.len(),
        row_types: table_types
            .clone()
            .chain(extra_types.iter().cloned())
            .chain(table_types)
            .collect(),
    };
    // Go `ResolveOnDuplicate` drops an assignment of DEFAULT to a generated
    // column, and the executor branches on `len(e.OnDuplicate) > 0`: a
    // statement whose every assignment was dropped is a plain INSERT, which
    // reports its duplicate.
    let has_on_duplicate = !prepared_on_duplicate.assignments.is_empty();

    // Go `buildInsert`'s `checkRefColumn`: a VALUES expression that names a
    // column of the row (a subquery's own columns aside) sets
    // `NeedFillDefaultValue`, and `evalRow` then starts every row from
    // `setValueForRefColumn` and evaluates into that buffer, so `SET a = 1,
    // b = a + 1` reads the `a` just written and `VALUES (a)` the default.
    let has_ref_cols = values_insert
        && insert
            .rows
            .iter()
            .flatten()
            .any(|value| value.flags() & tidb_ast::FLAG_HAS_REFERENCE != 0);
    let mut eval_buffer = has_ref_cols.then(|| {
        let field_types: Vec<FieldType> = column_meta
            .iter()
            .map(|meta| meta.field_type.clone())
            .collect();
        tidb_chunk::mutrow::MutRow::mut_row_from_types(&field_types)
    });
    // Go `getColDefaultValue`/`lazilyInitColDefaultValBuf`: with more than one
    // VALUES list a non-expression default is computed (and its 1364
    // warning raised) once, then reused for every later row.
    let cache_defaults = insert.source.is_none() && insert.rows.len() > 1;
    let mut default_cache: Vec<Option<Datum>> = vec![None; column_list.len()];
    let mem_tracker = insert_mem_tracker(dml, ctx);
    // Go `e.rowCount`: the rows of the batches already executed.
    let mut row_base = 0usize;
    let mut records = 0u64;
    // Go `StatementContext.CopiedRows`/`UpdatedRows`/`TouchedRows`, which the
    // `Records: ...` message reads.
    let mut copied: u64 = 0;
    let mut duplicates_touched: u64 = 0;
    let mut load_deleted: u64 = 0;
    // Go `InsertValues.fkChecks` / `fkCascades`; LOAD DATA builds none.
    let fk = std::cell::RefCell::new(match &fk_site {
        Some(site) => crate::foreign_key::WithForeignKeyTrigger::build(site.triggers, catalog)?,
        None => crate::foreign_key::WithForeignKeyTrigger::empty(),
    });
    fk.borrow().prepare_fk_cascade_context(ctx);
    // Go `batchCheckAndInsert` (INSERT IGNORE) checks a batch's rows before
    // it writes them, and adds them with `DupKeyCheckSkip`, which hands them
    // to no check; every other insert hands each added row to the checks.
    let fk_checks_batch = insert.ignore && !has_on_duplicate && !insert.replace;
    // Go `buildInsert` / LOAD DATA: the target's MV log, written by the
    // statement's AddRecord, UpdateRecord and RemoveRecord.
    let mlog_source = if load_rows.is_some() {
        tidb_table::tables::mview_log::MLogSourceStmt::LoadData
    } else if insert.replace {
        tidb_table::tables::mview_log::MLogSourceStmt::Replace
    } else {
        tidb_table::tables::mview_log::MLogSourceStmt::Insert
    };
    let mlogs = MLogTables::wrap(catalog, [(database.as_str(), table_name.as_str())], mlog_source)?;
    let mlog = mlogs.get(&database, &table_name);
    let mut updates = UpdateRecords::new(&fk).with_mlogs(&mlogs);
    let mut removals = DeleteRecords::new(&fk).with_mlogs(&mlogs);
    let insert_stats = dml.and_then(|dml| dml.insert_stats());
    let _collect_snapshot_stats =
        insert_stats.map(|stats| CollectInsertSnapshotStats::install(ctx, &stats.lock().unwrap()));
    let auto_id_call = tidb_tblctx::MutateContext::auto_id_call(ctx);
    // Go `InsertExec.exec`'s `CheckInsertTime`: the time each batch took
    // (REPLACE times only its prefetch).
    let mut batch_started: Option<std::time::Instant> = None;
    let finish_batch = |started: &mut Option<std::time::Instant>| {
        if let (Some(stats), Some(start)) = (insert_stats, started.take()) {
            if !insert.replace {
                stats.lock().unwrap().check_insert_time += start.elapsed();
            }
        }
    };
    // Go `InsertValues.insertRows` executes the whole VALUES list (or a LOAD
    // DATA batch) once; `insertRowsFromSelect` executes each source chunk.
    // Batch DML executes at each multiple of `tidb_dml_batch_size` rows too,
    // and commits there.
    let batch_size = batch.as_deref().and_then(super::batch_dml::BatchDml::insert_size);
    // The chunk's rows a full batch left for the next one, and the memory the
    // chunk holds until its last row is written.
    let mut chunk_rest: Option<Vec<Vec<Datum>>> = None;
    let mut mem_usage_of_chk = 0;
    loop {
        let rows_to_batch_end = batch_size.map(|size| size - row_base % size);
        let mut source_rows = match source.as_mut() {
            Some(cursor) => {
                let mut rows = match chunk_rest.take() {
                    Some(rows) => rows,
                    None => match cursor.next_chunk()? {
                        Some((rows, mem_usage)) => {
                            mem_tracker.consume_checked(mem_usage).map_err(DriverError::from)?;
                            mem_usage_of_chk = mem_usage;
                            rows
                        }
                        None => break,
                    },
                };
                chunk_rest = rows_to_batch_end
                    .filter(|&end| rows.len() > end)
                    .map(|end| rows.split_off(end));
                Some(rows)
            }
            None if load_rows.is_some() => Some(Vec::new()),
            None => None,
        };
        // The fields Go appended for ON DUPLICATE ride past the row's own values.
        let source_extras: Vec<Vec<Datum>> = match (source_rows.as_mut(), actual_col_len) {
            (Some(rows), Some(actual)) => rows
                .iter_mut()
                .map(|row| row.split_off(actual.min(row.len())))
                .collect(),
            _ => Vec::new(),
        };
        let value_rows = source_rows.as_deref().unwrap_or_default();
        // A VALUES list's rows of this batch follow the earlier batches'.
        let first_value_row = if values_insert { row_base } else { 0 };
        let row_count = source_rows.as_ref().map_or_else(
            || {
                let rest = insert.rows.len() - row_base;
                rows_to_batch_end.map_or(rest, |end| rest.min(end))
            },
            Vec::len,
        );
        if source.is_some() {
            // INSERT SELECT still performs the same arity check, but has no
            // AST values to lower.
            for (index, values) in value_rows.iter().enumerate() {
                let width = values.len();
                let expected = if index == 0 && row_base == 0 {
                    target_offsets.len()
                } else {
                    previous_width
                };
                if width != expected {
                    // Go's INSERT SELECT check (planbuilder.go:4474) always
                    // reports row 1.
                    return Err(DriverError::from(
                        tidb_plannererrors::ERR_WRONG_VALUE_COUNT_ON_ROW
                            .gen_with_stack_by_args(&[1.into()]),
                    ));
                }
                previous_width = width;
            }
        }
        let TableEntry::Kv(kv) = catalog
            .get_in(&database, &table_name)
            .ok_or(DriverError::unsupported("table not found in catalog"))?
        else {
            unreachable!("the INSERT target was validated before reading its source")
        };
        // One marker per staged row: after casting, a supplied zero under
        // NO_AUTO_VALUE_ON_ZERO remains zero while NULL and omitted values
        // still take an id. Keeping the supplied-ness beside the row
        // distinguishes the two zero values that the later allocator
        // otherwise cannot tell apart.
        let mut auto_rows: Vec<(usize, bool)> = Vec::new();
        // Per column of the row being built: whether it has a value.
        let mut assigned = vec![false; column_list.len()];
        let mut new_rows: Vec<Vec<Datum>> = Vec::with_capacity(row_count);
        // Go `buildValuesListOfInsert` checks arity in two steps: the FIRST row
        // against the target columns, and every later row against the one before
        // it. The first check is skipped when both the column list and the first
        // value list are empty, which is what makes `INSERT t VALUES ()` -- a row
        // of nothing but defaults -- legal; chaining the later rows to their
        // predecessor is then what still rejects `VALUES (), (1)`. An empty row
        // assigns nothing, so the default, auto-increment and NOT NULL rules
        // below fill the whole row.
        let mut index = 0;
        loop {
            let load_row = match load_rows.as_mut() {
                Some(load) => match (load.next_row)()? {
                    Some(row) => Some(row),
                    None => break,
                },
                None if index >= row_count => break,
                None => None,
            };
            let width = match source_rows.as_ref() {
                _ if load_row.is_some() => load_row.as_ref().map_or(0, Vec::len),
                Some(_) => value_rows.get(index).map_or(0, Vec::len),
                None => insert.rows[first_value_row + index].len(),
            };
            let mut row = vec![Datum::Null; column_list.len()];
            assigned.fill(false);
            if let Some(buffer) = eval_buffer.as_mut() {
                set_value_for_ref_column(
                    &column_meta,
                    extra_handle_offset,
                    &mut row,
                    &mut assigned,
                    ctx,
                    eval_chunk.get_row(0),
                )?;
                buffer.set_datums(&row);
            }
            // Go `evalRow` and `getRow` cast each value as it is produced, in the
            // statement's column order; the cast value is what a later
            // expression of the row reads.
            for (position, &offset) in target_offsets.iter().enumerate().take(width) {
                let value = match source_rows.as_ref() {
                    Some(_) if load_row.is_some() => load_row.as_ref().unwrap()[position].clone(),
                    Some(_) => value_rows[index][position].clone(),
                    None => match &prepared_value_rows[first_value_row + index][position] {
                        None => continue,
                        Some(expression) => {
                            let input = match eval_buffer.as_ref() {
                                Some(buffer) => buffer.to_row(),
                                None => eval_chunk.get_row(0),
                            };
                            expression
                                .eval_datum(ctx, input)
                                .map_err(|e| DriverError::Exec(ExecError::Eval(e)))?
                        }
                    },
                };
                // Go `evalRow` re-completes a VALUES row's cast warnings;
                // `getRow` leaves a selected row's as `CastValue` raised them.
                let cast = if load_restrictive.is_some() {
                    crate::driver::write_cast::cast_load_data_value_for_column
                } else if source_rows.is_some() {
                    crate::driver::write_cast::cast_selected_value_for_column
                } else {
                    cast_value_for_column
                };
                let value = match cast(
                    value,
                    &column_meta[offset].field_type,
                    column_meta[offset].name.original(),
                    load_first_row + row_base + new_rows.len(),
                    ctx,
                    lenient,
                ) {
                    Ok(value) => value,
                    // Go `InsertValues.handleErr` hands a row's cast error to
                    // the duplicate-key error group
                    // (`HandleErrorWithAlias(kv.ErrKeyExists, ...)`), a warning
                    // under IGNORE and in a LOAD DATA that is not restrictive;
                    // the row keeps the value the failed conversion returned.
                    Err(error) if lenient => {
                        let (rendered, value) = error.into_error_and_value();
                        ctx.append_sql_warn(tidb_context::SqlWarn::from_error(
                tidb_context::WarningLevel::Warning,
                rendered.code,
                rendered.message.clone(),
                rendered.identity,
            ));
                        value
                    }
                    Err(error) => return Err(error.into()),
                };
                if let Some(buffer) = eval_buffer.as_mut() {
                    buffer.set_datum(offset, &value);
                }
                row[offset] = value;
                assigned[offset] = true;
            }
            // Go fills the auto-increment column before the default and NOT NULL
            // rules run, so an omitted auto column never looks like a missing
            // value (`adjustAutoIncrementDatum` runs inside the row build).
            let mut auto_without_default = None;
            if let Some(offset) = auto_increment_offset.and_then(visible_position) {
                auto_without_default = (!assigned[offset] && column_meta[offset].no_default_value).then_some(offset);
                // An omitted or explicitly NULL auto column becomes the zero
                // marker, which allocation replaces; Go does this before the
                // NOT NULL check, so a NULL here is never a bad-null error.
                let supplied = assigned[offset] && row[offset] != Datum::Null;
                if !supplied {
                    row[offset] = crate::bad_null::get_zero_value(&column_meta[offset].field_type);
                }
                assigned[offset] = true;
                auto_rows.push((new_rows.len(), supplied));
            }
            // A generated column has a value source of its own, so it is neither
            // defaulted nor NULL-checked here: it counts as supplied, and the
            // expression fills it below. Without this a `NOT NULL` generated
            // column would raise ErrNoDefaultForField for a row Go accepts.
            for (offset, generated) in generated_targets.iter().enumerate() {
                if *generated {
                    assigned[offset] = true;
                    row[offset] = Datum::Null;
                }
            }
            // Go `fillRow` walks the columns in table order: an omitted column
            // takes its default (`fillColValue`, which can raise
            // ErrNoDefaultForField), then `HandleBadNull` checks the column,
            // before the next column is looked at -- so `INSERT IGNORE INTO t(a)
            // VALUES (NULL)` over `(a NOT NULL, b NOT NULL)` warns 1048-for-a,
            // then 1364-for-b. The statement's own values were cast in
            // `evalRow` before this, which is why their truncation warnings
            // (1406) precede every constraint warning (oracle-captured order).
            // A default has its column's type already and is stored as it is:
            // a zero date an older sql_mode let in raises nothing here.
            for offset in 0..row.len() {
                // Go `fillColValue`: an omitted auto-increment column whose
                // default was dropped, which IGNORE does not forgive.
                if auto_without_default == Some(offset) {
                    let error = tidb_table::table_errors::ERR_NO_DEFAULT_VALUE
                        .gen_with_stack_by_args(&[column_meta[offset].name.original().into()]);
                    if ctx.session_sql_mode().has_strict_mode() {
                        return Err(DriverError::from(error));
                    }
                    ctx.append_sql_warn(tidb_context::SqlWarn::raised(tidb_context::WarningLevel::Warning, error));
                }
                if auto_random_position == Some(offset) {
                    adjust_auto_random_datum(kv, &mut row[offset], assigned[offset], ctx, &mut first_allocated)?;
                    assigned[offset] = true;
                    continue;
                }
                if offset < column_list.len() && !assigned[offset] {
                    let cacheable = cache_defaults
                        && !matches!(
                            &column_meta[offset].default_value,
                            Some(tidb_table::column_default::ColumnDefault::Computed(computed))
                                if computed.is_expr()
                        );
                    row[offset] = match &default_cache[offset] {
                        Some(value) if cacheable => value.clone(),
                        _ => match column_default(&column_meta, offset, ctx, eval_chunk.get_row(0)) {
                            Ok(value) => {
                                if cacheable {
                                    default_cache[offset] = Some(value.clone());
                                }
                                value
                            }
                            // Go `fillColValue`: `handleErr` keeps the NULL
                            // beside the ignored error.
                            Err(error) if lenient => {
                                let rendered = error.to_mysql_error();
                                ctx.append_sql_warn(tidb_context::SqlWarn::from_error(
                                    tidb_context::WarningLevel::Warning,
                                    rendered.code,
                                    rendered.message.clone(),
                                    rendered.identity,
                                ));
                                assigned[offset] = true;
                                Datum::Null
                            }
                            Err(error) => return Err(error),
                        },
                    };
                }
                // Go `Column.HandleBadNull`: an explicit NULL in a NOT NULL
                // column is ErrColumnCantNull, a different error from omitting a
                // column that has no default; `bad_null_level` decides whether
                // it fails the statement. A generated column's value is not
                // built yet, so the NULL standing in for it is not the user's.
                if assigned[offset] && !generated_targets[offset] {
                    if load_restrictive.is_some() {
                        crate::bad_null::handle_bad_null_in_load_data(
                            &mut row[offset],
                            &column_meta[offset].field_type,
                            &column_list[offset].0,
                            bad_null_level,
                            load_first_row + row_base + new_rows.len() + 1,
                            ctx,
                        )?;
                    } else {
                        crate::bad_null::handle_bad_null(
                            &mut row[offset],
                            &column_meta[offset].field_type,
                            &column_list[offset].0,
                            bad_null_level,
                            ctx,
                        )?;
                    }
                }
            }
            {
                // The generated columns are computed from the finished row, so
                // the conflict lookup and the foreign-key check below see the
                // same values the write will store.
                // Go appends the extra handle after all writable columns. Keep it
                // outside generation, then append it after the complete hidden tail.
                let extra_handle = extra_handle_offset.map(|_| row.pop().expect("extra handle slot"));
                materialize_generated_for_write(
                    kv,
                    &mut row,
                    ctx,
                    GeneratedWrite::Insert {
                        // Go `getRow` fills every selected row as row 0.
                        row_index: if source_rows.is_some() { 0 } else { first_value_row + new_rows.len() },
                        null_level: bad_null_level,
                    },
                    planned_generated,
                )?;
                if let Some(handle) = extra_handle {
                    row.push(handle);
                }
            }
            // Go `fillRow` (`d3a10d865e6`): an exchanged standalone table's
            // row is checked against the partition once its generated columns
            // are filled; a table whose auto-increment ids are allocated after
            // the rows are built checks them then (`insertRows`).
            if auto_increment_offset.is_none() {
                if let Some(check) = &exchange_check {
                    check.check_row_for_exchange_partition(&row, ctx)?;
                }
            }
            // Go `partitionedTableAddRecord`: a row into the exchanged partition
            // passes the standalone table's constraints.
            if let Some(check) = &exchange_check {
                check.check_constraint_for_exchange_partition(kv, &row, ctx)?;
            }
            new_rows.push(row);
            index += 1;
        }
        // A LOAD DATA batch's size is what its source produced.
        let row_count = if load_restrictive.is_some() {
            index
        } else {
            row_count
        };
        let extra_handle_offset = extra_handle_offset.map(|_| kv.columns().len());
        // Go `InsertValues.insertRows`/`insertRowsFromSelect`, the consume that
        // sits immediately before `base.exec(ctx, rows)`:
        // `types.EstimatedMemUsage(rows[0], len(rows))` over the staged rows.
        // Accounting HERE, before a single row is written, is what makes a
        // cancelled INSERT leave the table exactly as it found it.
        let estimated = |rows: &[Vec<Datum>]| {
            rows.first()
                .map_or(0, |first| tidb_datatype::estimated_mem_usage(first, rows.len()))
        };
        let mem_usage_of_rows = estimated(&new_rows) + estimated(&source_extras);
        mem_tracker.consume_checked(mem_usage_of_rows).map_err(DriverError::from)?;
        {
            let kv: &tidb_table::tables::TableCommon = kv;
            if let Some(auto_offset) = auto_increment_offset {
                // The allocator lives on the table, so the ids are handed out here
                // rather than while the rows were being built.
                // Go `lazyAdjustAutoIncrementDatum` (a VALUES list): each run of
                // consecutive rows asking for an id is allocated at once
                // (`AllocBatchAutoIncrementValue`), after a replay's own ids.
                let batch_values = insert.source.is_none() && load_restrictive.is_none();
                let zero_is_explicit = ctx.auto_increment_zero_is_explicit();
                let mut run: std::collections::VecDeque<u64> = std::collections::VecDeque::new();
                // Go `handleErr`: IGNORE makes the allocator's failure a
                // warning, and the ids it did not hand out are 0. The AutoID
                // service's retry limit stays an error.
                let warned = |error: &AutoIdError| {
                    let error = match error {
                        AutoIdError::Exhausted if insert.ignore => kv.auto_id_exhausted_error(),
                        AutoIdError::Store(error)
                            if insert.ignore
                                && !error.is_rpc_retry_limit_error()
                                && ctx.statement_memory().check().is_ok() =>
                        {
                            error.clone().into()
                        }
                        _ => return false,
                    };
                    ctx.append_sql_warn(tidb_context::SqlWarn::from_error(
                        tidb_context::WarningLevel::Warning,
                        error.code,
                        error.message,
                        error.identity,
                    ));
                    true
                };
                for (position, (index, supplied)) in auto_rows.iter().enumerate() {
                    if *supplied
                        && ctx.auto_increment_zero_is_explicit()
                        && matches!(
                            new_rows[*index][auto_offset],
                            Datum::Int(0) | Datum::UInt(0)
                        )
                    {
                        continue;
                    }
                    // A full domain is Go's 1467; a counter whose home could not
                    // be reached is NOT that, and saying 1467 for it would report
                    // a table that has run out of ids when the ids are all still
                    // there.
                    // Go's replay hands the row back the id its losing attempt
                    // gave it (`RetryInfo`); outside a replay there is nothing to
                    // hand back and the counter is drawn from as usual. The cursor
                    // is read lazily so that a row carrying its OWN id does not
                    // consume from it -- see `adjust_auto_increment_datum`.
                    // Go fills a selected row's id as it reads the row
                    // (`adjustAutoIncrementDatum`, `lazyFillAutoID` off):
                    // `table.AllocAutoIncrementValue` per row. A VALUES list
                    // allocates its batch at once, with no such region.
                    let _alloc = (insert.source.is_some() && load_restrictive.is_none()).then(|| {
                        tidb_tracing::start_thread_region_ex("table.AllocAutoIncrementValue")
                    });
                    let mut preallocated = None;
                    let mut run_error = None;
                    let takes_id =
                        kv.row_takes_auto_increment_id(&new_rows[*index], zero_is_explicit && *supplied);
                    if batch_values && !ctx.auto_increment_retry_pending() && takes_id {
                        if run.is_empty() {
                            let count = 1 + auto_rows[position + 1..]
                                .iter()
                                .take_while(|(next, next_supplied)| {
                                    kv.row_takes_auto_increment_id(&new_rows[*next], zero_is_explicit && *next_supplied)
                                })
                                .count();
                            match kv.alloc_batch_auto_increment_value(
                                count as u64,
                                ctx.auto_increment_step(),
                                &auto_id_call,
                                Some(ctx as &dyn tidb_tblctx::MutateContext),
                            ) {
                                Ok((first, increment)) => {
                                    run.extend((0..count as u64).map(|k| first.wrapping_add(k.wrapping_mul(increment))));
                                }
                                Err(error) if warned(&error) => {
                                    run.extend(std::iter::repeat_n(0, count));
                                }
                                Err(error) => run_error = Some(error),
                            }
                        }
                        preallocated = run.pop_front();
                    }
                    let mut apply = |preallocated| {
                        kv.apply_auto_increment_in(
                            &mut new_rows[*index],
                            ctx.auto_increment_step(),
                            || ctx.reuse_auto_increment_id(),
                            preallocated,
                            &auto_id_call,
                            Some(ctx as &dyn tidb_tblctx::MutateContext),
                        )
                    };
                    let applied = match run_error {
                        Some(error) => Err(error),
                        None => match apply(preallocated) {
                            // An explicit id's failed rebase is returned.
                            Err(error) if takes_id && warned(&error) => apply(Some(0)),
                            applied => applied,
                        },
                    };
                    let outcome = match applied {
                        Ok(outcome) => outcome,
                        Err(error) => {
                            if let Err(killed) = ctx.statement_memory().check().map_err(ExecError::from) {
                                return Err(DriverError::Exec(killed));
                            }
                            match error {
                                AutoIdError::Exhausted => {
                                    return Err(DriverError::Mysql(kv.auto_id_exhausted_error()))
                                }
                                // An id that does not fit the COLUMN is not a full
                                // domain: Go `setDatumAutoIDAndCast` casts the
                                // allocated id, and the cast's 1690 names the value
                                // and type. Under IGNORE or a non-strict mode the
                                // cast warns and clamps instead; the clamped id may
                                // duplicate an existing one, which only an ON
                                // DUPLICATE KEY UPDATE may go on with (issue
                                // 38950). Otherwise it is 1467, which IGNORE's
                                // error context makes a warning that ends the
                                // statement (insert.go `insertRows`'s caller).
                                AutoIdError::OutOfRange { value, type_name } => {
                                    if ctx.strict() && !insert.ignore {
                                        return Err(DriverError::from(
                                            tidb_datatype::types_errors::ERR_OVERFLOW
                                                .gen_with_stack(format!(
                                                    "constant {} overflows {}",
                                                    value, type_name
                                                )),
                                        ));
                                    }
                                    ctx.append_sql_warn(tidb_context::SqlWarn::raised(
                                        tidb_context::WarningLevel::Warning,
                                        tidb_datatype::types_errors::ERR_OVERFLOW.gen_with_stack(
                                            format!("constant {value} overflows {type_name}"),
                                        ),
                                    ));
                                    if !has_on_duplicate {
                                        // `insertRowsFromSelect` and LOAD DATA
                                        // return it as it is.
                                        if !(insert.ignore && batch_values) {
                                            return Err(DriverError::from(
                                                tidb_autoid::autoid_errors::ERR_AUTOINC_READ_FAILED
                                                    .gen_with_stack_by_args(&[]),
                                            ));
                                        }
                                        ctx.append_sql_warn(tidb_context::SqlWarn::raised(
                                            tidb_context::WarningLevel::Warning,
                                            tidb_autoid::autoid_errors::ERR_AUTOINC_READ_FAILED
                                                .gen_with_stack_by_args(&[]),
                                        ));
                                        return Ok((0, None));
                                    }
                                    kv.set_datum_auto_id_and_cast(&mut new_rows[*index]);
                                    AutoIncrement::Allocated(value.parse::<i64>().unwrap_or_else(
                                        |_| value.parse::<u64>().map_or(0, |id| id as i64),
                                    ))
                                }
                                AutoIdError::Store(error) => {
                                    return Err(DriverError::from(tidb_terror::MysqlError::from(error)));
                                }
                            }
                        }
                    };
                    // Recorded whether it was drawn, handed back, or supplied by
                    // the row, so the NEXT attempt replays this attempt's
                    // assignment exactly. Go records in all three arms
                    // (`insert_common.go:902`, `:946`), and an explicit id left
                    // out of the list is what desynchronised the cursor.
                    if let Some(placed) = outcome.placed() {
                        ctx.record_auto_increment_id(placed);
                    }
                    match outcome {
                        AutoIncrement::Given(given) => {
                            // Go records the explicit value as `StmtCtx.InsertID`,
                            // and the LAST row's wins; the OK packet falls back to
                            // it when the statement published nothing.
                            ctx.record_given_insert_id(given);
                        }
                        // Go keeps the FIRST id the statement ALLOCATED. A reused
                        // one is deliberately not it: the replay's consume loop
                        // returns before `lastInsertID` is ever assigned, so the
                        // value a client read after the losing attempt is the one
                        // that survives.
                        AutoIncrement::Allocated(id) if first_allocated.is_none() && id != 0 => {
                            first_allocated = Some(id as u64);
                        }
                        AutoIncrement::Absent
                        | AutoIncrement::Reused(_)
                        | AutoIncrement::Allocated(_) => {}
                    }
                }
            }
            // Go `insertRows`' `checkRowsForExchangePartition` after
            // `lazyAdjustAutoIncrementDatum`.
            if auto_increment_offset.is_some() {
                if let Some(check) = &exchange_check {
                    for row in &new_rows {
                        check.check_row_for_exchange_partition(row, ctx)?;
                    }
                }
            }
        }
        // Go `optimizeDupKeyCheckForNormalInsert` (`pkg/executor/insert.go`):
        // the row write defers its duplicate key check to the pessimistic lock /
        // prewrite constraint check. REPLACE and ON DUPLICATE KEY UPDATE have
        // resolved their conflicts by then and add the row the same way.
        let lazy_dup_check =
            (!ctx.constraint_check_in_place() || ctx.pessimistic_lazy_dup_check()) && !insert.ignore;
        // Go resolves a conflict per row, before the row is written, only when
        // the statement needs the conflicting handle: REPLACE deletes every row
        // it collides with, ON DUPLICATE KEY UPDATE applies its assignments to
        // the first one, and IGNORE skips the row with the duplicate reported as
        // a warning. A normal INSERT does not consume that handle. Its
        // authoritative `addRecord`/index writes below perform the same one
        // existence check and retain the duplicate error, so probing here would
        // issue a redundant remote read for every row in a batch.
        let resolves_conflicts = insert.replace || has_on_duplicate || insert.ignore;
        // A normal INSERT into a clustered table with no secondary indexes can
        // prove all record keys absent in one BatchGet. Keep the proof narrow: a
        // heap handle allocation, partition routing, or a unique secondary key
        // has additional duplicate semantics that must stay on the row path.
        let skip_primary_duplicate_check =
            if !resolves_conflicts && !lazy_dup_check && extra_handle_offset.is_none() {
                match crate::with_statement_store_ref(ctx, &target(catalog, &database, &table_name), |table, store| {
                        table.all_clustered_insert_keys_absent(store, &new_rows, ctx)
                    })
                    .map_err(kv_write_error)?
                {
                    Some(absent) => absent,
                    None => false,
                }
            } else {
                false
            };
        // Go's LOAD DATA sets `ErrGroupNoMatchedPartition` to a warning, which
        // its IGNORE and REPLACE batch check (`getKeysNeedCheck`) honours.
        let partition_warns =
            (insert.ignore && !has_on_duplicate) || (load_restrictive.is_some() && insert.replace);
        // Go `batchUpdateDupRows`: `getKeysNeedCheck` warns of every row of the
        // batch without a partition, and `addRecord` then fails on the first.
        let warn_partition_errors = |catalog: &mut SessionExtendedInfoSchema, rows: &[Vec<Datum>]| {
            let table = target(catalog, &database, &table_name);
            for candidate in rows {
                let row = extra_handle_offset.map_or(&candidate[..], |offset| &candidate[..offset]);
                let checked = match &insert_partition_ids {
                    Some(partitions) => table.validate_insert_partitions(row, partitions, ctx),
                    None => table.locate_partition(row, ctx).map(|_| ()),
                };
                if let Err(error) = checked {
                    let _ = handle_partition_write_error(kv_write_error(error), true, ctx);
                }
            }
        };
        // Go `checkRows`' `ignored` marks of the batch's rows.
        let mut fk_ignored = vec![false; new_rows.len()];
        // Go `InsertExec.exec` / `ReplaceExec.exec` run once per batch.
        let batch_ends = [new_rows.len()];
        let mut batches = batch_ends.iter().copied().peekable();
        let mut batch_start = 0;
        let mut batch_check: Option<tidb_tracing::ThreadRegion> = None;
        // Generated columns belong to the writable row; the extra handle is
        // candidate identity and must not affect row equality or FK callbacks.
        fn split_candidate<'r>(
            candidate: &'r [Datum],
            extra_handle_offset: Option<usize>,
            ctx: &crate::StmtContext,
        ) -> (&'r [Datum], Option<i64>) {
            match extra_handle_offset {
                Some(offset) => (
                    &candidate[..offset],
                    candidate
                        .get(offset)
                        .and_then(|value| written_row_id(value, ctx)),
                ),
                None => (candidate, None),
            }
        }
        for (position, candidate) in new_rows.iter().enumerate() {
            if load_restrictive.is_none() && position == batch_start {
                if let Some(end) = batches.next() {
                    drop(batch_check.take());
                    finish_batch(&mut batch_started);
                    batch_started = insert_stats.map(|_| std::time::Instant::now());
                    let rows = new_rows[batch_start..end]
                        .iter()
                        .map(|candidate| split_candidate(candidate, extra_handle_offset, ctx).0)
                        .collect::<Vec<_>>();
                    // Go `InsertExec.exec` / `ReplaceExec.exec`, after
                    // `AddRecordRows`.
                    if let Some(dml) = dml {
                        record_write_cpu_work_in(dml, catalog, &database, &table_name, rows.len() as u64);
                    }
                    // Go `batchCheckAndInsert`: `fkc.checkRows` over the
                    // batch, before its duplicate checks.
                    if fk_checks_batch && fk.borrow().has_triggers(&database, &table_name) {
                        let mut checked: Vec<_> = rows
                            .iter()
                            .map(|row| crate::foreign_key::ToBeCheckedRow {
                                row: row.to_vec(),
                                ignored: false,
                            })
                            .collect();
                        fk.borrow_mut()
                            .check_rows(catalog, &database, &table_name, &mut checked, ctx)?;
                        for (offset, row) in checked.into_iter().enumerate() {
                            fk_ignored[batch_start + offset] = row.ignored;
                        }
                    }
                    batch_start = end;
                    // Go `InsertExec.exec`'s event; REPLACE logs none.
                    if !insert.replace {
                        tidb_tracing::thread_event(|| {
                            format!(
                                "insert {} rows into table `{}`",
                                rows.len(),
                                table_name.to_lowercase()
                            )
                        });
                    }
                    if resolves_conflicts {
                        let table = target(catalog, &database, &table_name);
                        let prefetch_start = std::time::Instant::now();
                        if has_on_duplicate || insert.replace {
                            // Go `prefetchDataCache` (none for a temporary table).
                            if !table.is_temporary() {
                                let _prefetch =
                                    tidb_tracing::start_thread_region("prefetchDataCache");
                                crate::with_statement_store_ref(ctx, &table, |table, store| {
                                        let values = table.prefetch_unique_indices(store, &rows, ctx)?;
                                        table.prefetch_conflicted_old_rows(store, &rows, &values, ctx)
                                    })
                                    .map_err(kv_write_error)?;
                            }
                            if let Some(stats) = insert_stats {
                                let mut stats = stats.lock().unwrap();
                                if insert.replace {
                                    stats.prefetch = prefetch_start.elapsed();
                                } else {
                                    stats.prefetch += prefetch_start.elapsed();
                                }
                            }
                        } else {
                            // Go `batchCheckAndInsert`, which IGNORE runs over
                            // the batch's rows.
                            batch_check = Some(tidb_tracing::start_thread_region(
                                "InsertValues.batchCheckAndInsert",
                            ));
                            if !table.is_temporary() {
                                crate::with_statement_store_ref(ctx, &table, |table, store| {
                                        table.prefetch_unique_indices(store, &rows, ctx)
                                    })
                                    .map_err(kv_write_error)?;
                            }
                            if let (Some(stats), Some(start)) = (insert_stats, batch_started) {
                                let mut stats = stats.lock().unwrap();
                                stats.fk_check_time += prefetch_start.saturating_duration_since(start);
                                stats.prefetch += prefetch_start.elapsed();
                            }
                        }
                    }
                }
            }
            // Go `batchCheckAndInsert`: a row a check rejected is skipped.
            if fk_ignored[position] {
                continue;
            }
            let (row, written_row_id): (&[Datum], Option<i64>) =
                split_candidate(candidate, extra_handle_offset, ctx);
            // Go's partition-qualified INSERT target is a table wrapper, so the
            // completed candidate is routed through the selected partition set
            // before duplicate-key resolution.  This prevents a row for p0 from
            // finding and updating a conflicting row when the statement names p1.
            if let Some(partitions) = &insert_partition_ids {
                if let Err(error) = target(catalog, &database, &table_name)
                    .validate_insert_partitions(row, partitions, ctx)
                {
                    if insert.ignore && has_on_duplicate {
                        warn_partition_errors(catalog, &new_rows[position..]);
                    }
                    handle_partition_write_error(kv_write_error(error), partition_warns, ctx)?;
                    continue;
                }
            }
            // A normal insert reads nothing here: Go's addRecord never resolves
            // conflicts it only reports.
            let conflicts = if !resolves_conflicts {
                Vec::new()
            } else {
                match crate::with_statement_store_ref(ctx, &target(catalog, &database, &table_name), |table, store| {
                    table.insert_row_conflicts(store, row, ctx)
                }) {
                    Ok(conflicts) => conflicts,
                    Err(error) => {
                        if insert.ignore && has_on_duplicate {
                            warn_partition_errors(catalog, &new_rows[position..]);
                        }
                        handle_partition_write_error(kv_write_error(error), partition_warns, ctx)?;
                        continue;
                    }
                }
            };
            if !conflicts.is_empty() {
                if insert.replace {
                    // Go `InsertValues.removeRow` (`insert_common.go`): a
                    // conflicting row IDENTICAL to the one being written is left
                    // in place -- not deleted and not rewritten -- and counts
                    // ONE, not the two a delete-plus-insert would. This is also
                    // the site `tidb_lock_unchanged_keys` governs, which is why
                    // Go's `TestInsertLockUnchangedKeys` drives it with
                    // `replace into t values (1)` over the same row.
                    let mut unchanged = false;
                    let mut conflicts = conflicts;
                    // Go `replaceRow` keeps on removing duplicated rows: a
                    // removal can expose another (a temporary index's
                    // history names the next handle).
                    'removing: while !conflicts.is_empty() {
                        for conflict in &conflicts {
                            // Go's LOAD DATA removes a record-key duplicate with
                            // `removeRow(inReplace=false)`: an identical row
                            // counts as copied, another as deleted.
                            let in_replace = load_restrictive.is_none() || !conflict.on_record_key;
                            unchanged = remove_row(
                                catalog,
                                &database,
                                &table_name,
                                &mut removals,
                                conflict,
                                row,
                                in_replace,
                                insert.ignore,
                                ctx,
                            )?;
                            if !in_replace {
                                *(if unchanged { &mut copied } else { &mut load_deleted }) += 1;
                            }
                            if unchanged {
                                break 'removing;
                            }
                        }
                        conflicts = crate::with_statement_store_ref(ctx, &target(catalog, &database, &table_name), |table, store| {
                                table.insert_row_conflicts(store, row, ctx)
                            })
                            .map_err(kv_write_error)?;
                    }
                    if unchanged {
                        continue;
                    }
                } else if has_on_duplicate {
                    // `VALUES(col)` and the assignments read the statement's
                    // visible columns, then the extra handle it wrote.
                    let sql_candidate = visible_offsets
                        .iter()
                        .map(|offset| &row[*offset])
                        .chain(extra_handle_offset.map(|offset| &candidate[offset]))
                        .cloned()
                        .collect::<Vec<_>>();
                    let candidate_values = sql_candidate.as_slice();
                    let applied = apply_on_duplicate(
                        catalog,
                        &database,
                        &conflicts[0],
                        candidate_values,
                        source_extras.get(position).map_or(&[][..], Vec::as_slice),
                        &prepared_on_duplicate,
                        &column_list,
                        position,
                        &table_name,
                        insert.ignore,
                        bad_null_level,
                        &mut updates,
                        ctx,
                    )?;
                    // `updateRecord` added the row's affected count.
                    duplicates_touched += u64::from(applied.touched);
                    // Go `doDupRowUpdate` (issue #55965): the OK packet's insert
                    // id is the updated row's AUTO_INCREMENT value when the
                    // statement has affected rows, and 0 otherwise.
                    if let Some(id) = applied.auto_increment {
                        ctx.record_given_insert_id(if ctx.affected_rows() > 0 { id } else { 0 });
                    }
                    continue;
                } else if insert.ignore {
                    let conflict = conflicts.into_iter().next().expect("a conflict was found");
                    handle_duplicate_key(conflict, ctx);
                    continue;
                }
            }
            // Go `InsertExec.exec`'s normal arm: every
            // `tidb_shard_allocate_step` rows, `addRecordWithAutoIDHint`
            // reserves the next rows' ids as one batch (`AddRecord`'s
            // `WithReserveAutoIDHint`); IGNORE, ON DUPLICATE KEY UPDATE and
            // REPLACE add their rows without the hint.
            let reserve_auto_id = if insert.ignore || has_on_duplicate || insert.replace {
                0
            } else {
                let size_hint_step = usize::try_from(ctx.shard_allocate_step()).unwrap_or(usize::MAX).max(1);
                if position % size_hint_step == 0 {
                    size_hint_step.min(new_rows.len() - position) as u64
                } else {
                    0
                }
            };
            // Go `mlogTable.AddRecord`: the REPLACE marker is consumed before
            // the base add, so a failed add cannot leak it to a later row.
            let had_removed_conflict = mlog.is_some_and(|mlog| mlog.borrow_mut().take_removed_conflict());
            let insert_result = if skip_primary_duplicate_check {
                crate::with_statement_store_ref(ctx, &target(catalog, &database, &table_name), |table, store| table.insert_row_with_row_id_checked_without_primary_duplicate_check(store, row,
                        written_row_id,
                        reserve_auto_id,
                        ctx,
                        lazy_dup_check,
                    ))
            } else {
                crate::with_statement_store_ref(ctx, &target(catalog, &database, &table_name), |table, store| table.insert_row_with_row_id_checked(store, row,
                    written_row_id,
                    reserve_auto_id,
                    ctx,
                    lazy_dup_check,
                ))
            };
            // Go `mlogTable.AddRecord`: the added row's MV log row.
            let insert_result = match (insert_result, mlog) {
                (Ok(handle), Some(mlog)) => {
                    let store = crate::statement_store(ctx);
                    mlog.borrow_mut()
                        .add_record(&*store, row, false, had_removed_conflict, lazy_dup_check, ctx)
                        .map(|()| handle)
                }
                (result, _) => result,
            };
            match insert_result {
                Ok(_) => {
                    // Go `addRecordWithAutoIDHint`: the statement's first
                    // allocated id is published once `AddRecord` took a row.
                    // A duplicate its deferred check finds later has
                    // published; a row outside every partition, one that
                    // breaks a CHECK, one IGNORE skipped and one sent to ON
                    // DUPLICATE KEY UPDATE have not.
                    ctx.add_affected_rows(1);
                    if let Some(allocated) = first_allocated {
                        ctx.publish_last_insert_id(allocated);
                    }
                    copied += 1;
                    // Go `addRecordWithAutoIDHint`'s `insertRowNeedToCheck`,
                    // unless `batchCheckAndInsert` checked the row.
                    if !fk_checks_batch {
                        fk.borrow_mut()
                            .insert_row_need_to_check(catalog, &database, &table_name, row, ctx)?;
                    }
                    if is_ttl_table {
                        ctx.add_insert_ttl_row();
                    }
                }
                Err(error) => {
                    let rendered = kv_write_error(error);
                    // Go's `batchCheckAndInsert` -- LOAD DATA's IGNORE and its
                    // REPLACE (`replace=true`) alike -- counts the row copied
                    // before `addRecord` and, in LOAD DATA, skips a violated
                    // CHECK without a warning.
                    if (insert.ignore || (load_restrictive.is_some() && insert.replace))
                        && rendered.equal(&tidb_table::table_errors::ERR_CHECK_CONSTRAINT_VIOLATED)
                    {
                        copied += 1;
                        if load_restrictive.is_some() {
                            continue;
                        }
                    }
                    // Go's per-row skip writes nothing and rewinds nothing;
                    // earlier conforming rows of the same statement survive.
                    // `batchUpdateDupRows`' `addRecord` returns its error.
                    handle_partition_write_error(rendered, insert.ignore && !has_on_duplicate, ctx)?;
                }
            }
        }
        finish_batch(&mut batch_started);
        // Go `InsertExec.exec` / `ReplaceExec.exec`'s `txn.MayFlush()` after
        // the batch's rows were written.
        crate::txn_may_flush(ctx)?;
        // Go releases the batch's rows, and the chunk they came from, once they
        // were written.
        let released_chk = if chunk_rest.is_none() { std::mem::take(&mut mem_usage_of_chk) } else { 0 };
        mem_tracker
            .consume_checked(-(mem_usage_of_rows + released_chk))
            .map_err(DriverError::from)?;
        records += row_count as u64;
        row_base += new_rows.len();
        if let (Some(batch), true) = (batch.as_deref_mut(), rows_to_batch_end == Some(row_count)) {
            batch.do_batch_insert(ctx, &database)?;
        }
        if source.is_none() && (load_restrictive.is_some() || row_base == insert.rows.len()) {
            break;
        }
    }
    if let Some(mut source) = source.take() {
        crate::driver::log_no_delay_close(source.close());
    }
    drop((updates, removals));
    // Go `InsertExec.exec` collects its snapshot's runtime stats only while
    // it writes a batch; the statement's foreign-key checks run after it.
    drop(_collect_snapshot_stats);
    if let Some(site) = fk_site {
        crate::foreign_key::handle_stmt_foreign_key_trigger(
            fk.into_inner(),
            site.triggers,
            site.plan_id,
            catalog,
            ctx,
            batch,
        )?;
    }
    // Go `InsertExec.setMessage` / `ReplaceExec.setMessage`: an
    // `INSERT ... SELECT` or a multi-row VALUES list reports
    // `Records: N  Duplicates: D  Warnings: W`.
    if let Some(counts) = load_counts.as_deref_mut() {
        *counts = LoadDataCounts {
            records,
            deleted: load_deleted,
            copied,
        };
        return Ok((ctx.affected_rows(), first_allocated));
    }
    if insert.source.is_some() || records > 1 {
        let duplicates = if insert.replace {
            ctx.affected_rows().saturating_sub(records)
        } else if insert.ignore {
            // Go `batchUpdateDupRows` counts no added row as copied, only what
            // `updateRecord` changed.
            records.saturating_sub(if has_on_duplicate { ctx.updated_rows() } else { copied })
        } else if ctx.client_found_rows() {
            duplicates_touched
        } else {
            // Go `stmtCtx.UpdatedRows()`, its cascades' updates included.
            ctx.updated_rows()
        };
        ctx.set_message(format!(
            "Records: {records}  Duplicates: {duplicates}  Warnings: {}",
            ctx.warning_count()
        ));
    }
    Ok((ctx.affected_rows(), first_allocated))
}

/// Go `adjustAutoRandomDatum`: one row's AUTO_RANDOM value. An omitted, NULL
/// or zero value takes an id; a written id must be allowed.
fn adjust_auto_random_datum(
    kv: &tidb_table::tables::TableCommon,
    value: &mut Datum,
    has_value: bool,
    ctx: &crate::StmtContext,
    first_allocated: &mut Option<u64>,
) -> Result<(), DriverError> {
    // The value has its column's type: a zero is one the statement wrote.
    if has_value && ctx.auto_increment_zero_is_explicit() && matches!(value, Datum::Int(0) | Datum::UInt(0)) {
        return Ok(());
    }
    let outcome = kv
        .apply_auto_random(
            value,
            ctx.auto_increment_step(),
            ctx.allow_auto_random_explicit_insert(),
            || ctx.reuse_auto_random_id(),
            ctx.next_row_id_shard(1),
        )
        .map_err(|error| match error {
            AutoRandomError::ExplicitInsertDisabled => DriverError::from(
                tidb_dbterror::ERR_INVALID_AUTO_RANDOM.gen_with_stack_by_args(&[
                    "Explicit insertion on auto_random column is disabled. Try to set @@allow_auto_random_explicit_insert = true.".into(),
                ]),
            ),
            AutoRandomError::AutoId(AutoIdError::Exhausted) => {
                DriverError::from(tidb_autoid::autoid_errors::ERR_AUTO_RAND_READ_FAILED.gen_with_stack_by_args(&[]))
            }
            AutoRandomError::AutoId(AutoIdError::OutOfRange { value, type_name }) => DriverError::from(
                tidb_datatype::types_errors::ERR_OVERFLOW
                    .gen_with_stack(format!("constant {value} overflows {type_name}")),
            ),
            AutoRandomError::AutoId(AutoIdError::Store(error)) => {
                DriverError::from(tidb_terror::MysqlError::from(error))
            }
            AutoRandomError::NotApplicable
            | AutoRandomError::RebaseOverflow { .. }
            | AutoRandomError::InvalidDefinition(_) => {
                unreachable!("row allocation does not rebase a table option")
            }
        })?;
    if let Some(placed) = outcome.placed() {
        ctx.record_auto_random_id(placed);
    }
    match outcome {
        AutoRandom::Given(given) => ctx.record_given_insert_id(given),
        AutoRandom::Allocated(id) => {
            first_allocated.get_or_insert(id);
        }
        AutoRandom::Absent | AutoRandom::Reused(_) => {}
    }
    Ok(())
}

/// Go `InsertValues.memTracker`: the `InsertExec` / `ReplaceExec`'s own
/// tracker, labelled by its plan ID. `LOAD DATA`'s rows have no plan.
fn insert_mem_tracker(
    dml: Option<&super::physical_builder::DmlExec>,
    ctx: &crate::StmtContext,
) -> tidb_variable::mem_quota::WriteMemory {
    dml.map_or_else(
        || ctx.statement_memory().write_accountant(mem_quota::label::INSERT),
        |dml| dml.mem_tracker.clone(),
    )
}

/// Go `InsertRuntimeStat` (`pkg/executor/insert_common.go`): the write
/// phases an `InsertExec` / `ReplaceExec` times, the RPCs its snapshot sent
/// while it wrote, and what its auto-ID allocations did.
#[derive(Default)]
pub(crate) struct InsertRuntimeStat {
    snapshot: Arc<tikv_client::SnapshotRuntimeStats>,
    allocator: Arc<tidb_autoid::AllocatorRuntimeStats>,
    check_insert_time: std::time::Duration,
    prefetch: std::time::Duration,
    fk_check_time: std::time::Duration,
}

impl InsertRuntimeStat {
    /// Go `InsertRuntimeStat.String`, whose `prepare` is the executor's
    /// `BasicRuntimeStats.GetTime()` (`basic_time`) less the insert's own.
    pub(crate) fn string(&self, basic_time: std::time::Duration) -> String {
        let format = |elapsed: std::time::Duration| {
            tidb_model::go_duration::format_explain_duration(
                i64::try_from(elapsed.as_nanos()).unwrap_or(i64::MAX),
            )
        };
        let rpc = self.snapshot.to_string();
        let allocator = self.allocator.to_string();
        if self.check_insert_time.is_zero() {
            // For replace statement.
            let mut text = allocator;
            if !self.prefetch.is_zero() {
                if !text.is_empty() {
                    text.push_str(", ");
                }
                text.push_str(&format!("prefetch: {}, rpc: {{{rpc}}}", format(self.prefetch)));
            }
            return text;
        }
        let prepare = format(basic_time.saturating_sub(self.check_insert_time));
        let mut text = if allocator.is_empty() {
            format!("prepare: {prepare}, ")
        } else {
            format!("prepare: {{total: {prepare}, {allocator}}}, ")
        };
        if !self.prefetch.is_zero() {
            text.push_str(&format!(
                "check_insert: {{total_time: {}, mem_insert_time: {}, prefetch: {}",
                format(self.check_insert_time),
                format(self.check_insert_time.saturating_sub(self.prefetch)),
                format(self.prefetch),
            ));
            if !self.fk_check_time.is_zero() {
                text.push_str(&format!(", fk_check: {}", format(self.fk_check_time)));
            }
            if !rpc.is_empty() {
                text.push_str(&format!(", rpc:{{{rpc}}}"));
            }
            text.push('}');
        } else {
            text.push_str(&format!("insert:{}", format(self.check_insert_time)));
            if !rpc.is_empty() {
                text.push_str(&format!(", rpc:{{{rpc}}}"));
            }
        }
        text
    }
}

/// Go `InsertExec.exec` / `ReplaceExec.exec`'s
/// `snapshot.SetOption(kv.CollectRuntimeStats, e.stats.SnapshotRuntimeStats)`
/// and its deferred reset: while it lives, the statement's snapshot collects
/// its RPCs into the insert's stats, and the auto-ID allocations of its rows
/// report there too (Go `InsertExec.Next`'s `context.WithValue(ctx,
/// autoid.AllocatorRuntimeStatsCtxKey, e.stats.AllocatorRuntimeStats)`).
struct CollectInsertSnapshotStats<'a> {
    ctx: &'a crate::StmtContext,
}

impl<'a> CollectInsertSnapshotStats<'a> {
    fn install(ctx: &'a crate::StmtContext, stats: &InsertRuntimeStat) -> Self {
        crate::statement_store_ref(ctx).set_snapshot_read_options(tidb_kv::SnapshotReadOptions {
            runtime_stats: Some(tidb_kv::SnapshotRuntimeStatsHandle(Arc::clone(&stats.snapshot))),
            ..ctx.snapshot_read_options(0.0)
        });
        ctx.set_allocator_runtime_stats(Some(Arc::clone(&stats.allocator)));
        Self { ctx }
    }
}

impl Drop for CollectInsertSnapshotStats<'_> {
    fn drop(&mut self) {
        self.ctx.set_allocator_runtime_stats(None);
        crate::statement_store_ref(self.ctx).clear_snapshot_runtime_stats();
    }
}

/// Go `InsertRuntimeStat` as `InsertExec.Close` registers it on its plan:
/// its `BasicRuntimeStats` is the executor's, whose time `prepare` reads.
pub(crate) struct RegisteredInsertRuntimeStat {
    pub(crate) stat: tidb_goruntime::sync::Mutex<InsertRuntimeStat>,
    pub(crate) basic_time: std::time::Duration,
}

impl tidb_execdetails::RuntimeStats for RegisteredInsertRuntimeStat {
    fn string(&self) -> String {
        self.stat.lock().unwrap().string(self.basic_time)
    }

    /// Go `InsertRuntimeStat.Merge`.
    fn merge(&mut self, other: &dyn tidb_execdetails::RuntimeStats) {
        let Some(other) = other.as_any().downcast_ref::<Self>() else {
            return;
        };
        let theirs = other.stat.lock().unwrap();
        let mut mine = self.stat.lock().unwrap();
        mine.snapshot.merge(&theirs.snapshot);
        mine.allocator.merge(&theirs.allocator);
        mine.prefetch += theirs.prefetch;
        mine.fk_check_time += theirs.fk_check_time;
        mine.check_insert_time += theirs.check_insert_time;
    }

    /// Go `InsertRuntimeStat.Clone`.
    fn clone_box(&self) -> Box<dyn tidb_execdetails::RuntimeStats> {
        let stat = self.stat.lock().unwrap();
        Box::new(Self {
            stat: tidb_goruntime::sync::Mutex::new(InsertRuntimeStat {
                snapshot: Arc::new((*stat.snapshot).clone()),
                allocator: Arc::new(stat.allocator.clone_stats()),
                check_insert_time: stat.check_insert_time,
                prefetch: stat.prefetch,
                fk_check_time: stat.fk_check_time,
            }),
            basic_time: self.basic_time,
        })
    }

    fn tp(&self) -> i32 {
        tidb_execdetails::TP_INSERT_RUNTIME_STAT
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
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
}

impl<'a> CollectUpdateStats<'a> {
    pub(crate) fn install(ctx: &'a crate::StmtContext, stats: Option<&'a UpdateRuntimeStats>) -> Self {
        if let Some(stats) = stats {
            ctx.set_allocator_runtime_stats(Some(Arc::clone(&stats.allocator)));
        }
        Self { ctx, stats }
    }

    /// The source rows are read: the writes that follow collect their
    /// snapshot RPCs into the update's stats.
    pub(crate) fn before_write(&self) {
        if let Some(stats) = self.stats {
            crate::statement_store_ref(self.ctx).set_snapshot_read_options(tidb_kv::SnapshotReadOptions {
                runtime_stats: Some(tidb_kv::SnapshotRuntimeStatsHandle(Arc::clone(&stats.snapshot))),
                ..self.ctx.snapshot_read_options(0.0)
            });
        }
    }
}

impl Drop for CollectUpdateStats<'_> {
    fn drop(&mut self) {
        if self.stats.is_some() {
            self.ctx.set_allocator_runtime_stats(None);
            crate::statement_store_ref(self.ctx).clear_snapshot_runtime_stats();
        }
    }
}

/// Go `adjustImplicitRowID`'s reading of a written `_tidb_rowid`: the handle
/// the statement asked for, or `None` for "allocate one".
///
/// Go decides it in two steps. A non-zero value is always the handle. A NULL
/// or a ZERO is normally "allocate", EXCEPT that the zero is kept when
/// `NO_AUTO_VALUE_ON_ZERO` is in the `sql_mode` -- Go's condition is
/// `d.IsNull() || SQLMode&ModeNoAutoValueOnZero == 0`, so with the mode set a
/// written zero falls past the allocation branch and is stored as handle 0.
/// The corpus asserts exactly that pair: the same
/// `insert t (a, _tidb_rowid) values (n, 0)` answers masked row id 0 with the
/// mode and 8 without it.
fn written_row_id(value: &Datum, ctx: &crate::StmtContext) -> Option<i64> {
    let written = match value {
        Datum::Int(value) => *value,
        Datum::UInt(value) => *value as i64,
        _ => return None,
    };
    (written != 0 || ctx.auto_increment_zero_is_explicit()).then_some(written)
}

/// The one rendering of a byte-backed write failure, so every write path
/// reports the same statement error for the same cause.
///
/// The generation arm is the reason this is shared rather than repeated: a
/// generated column's expression fails with an evaluation error that already
/// carries its own MySQL code (1365 for a zero divisor under
/// `ERROR_FOR_DIVISION_BY_ZERO`), and rendering it as a generic parse failure
/// would replace the code an application branches on.
/// Go `executorBuilder.wrapTableWithMLogIfExists`: the statement's MV log
/// writer for its target `database`.`name`, when the table's
/// `MaterializedViewBase` names an MV log.
/// Go `wrapTableWithMLogIfExists` over every table a statement writes: the
/// MV log wrapping each written base table that has one.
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

/// The driver error a table write's error reports.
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
fn handle_partition_write_error(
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
            ctx.append_sql_warn(tidb_context::SqlWarn::from_error(
                tidb_context::WarningLevel::Warning,
                warning.code,
                warning.message.clone(),
                warning.identity,
            ));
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

#[derive(Clone, Debug)]
pub(crate) struct PreparedOnDuplicateAssignment {
    offset: usize,
    /// Built over Go's `Schema4OnDuplicate`.
    value: Expression,
    /// Go `Assignment.LazyErr`: a scalar subquery's 1242 raised while the
    /// assignment was built, which only a row meeting a duplicate reports.
    lazy_error: Option<DriverError>,
}

struct PreparedOnDuplicate {
    extra_handle: bool,
    /// The stored offsets of the visible columns the assignments name.
    visible_offsets: Vec<usize>,
    assignments: Vec<PreparedOnDuplicateAssignment>,
    on_update_now: PreparedOnUpdateNow,
    selected_partitions: Option<Vec<i64>>,
    /// How many fields Go appended to the SELECT for the assignments.
    extra_len: usize,
    /// The types of Go's `row4Update`: stored row, appended fields, would-be
    /// row.
    row_types: Vec<FieldType>,
}

/// The context an old row is decoded under. An error of a virtual generated
/// column names the columns `schema.table.column`, as Go's `ColumnInfos2ColumnsAndNames`
/// names them; a table without one reads no name.
fn old_row_decode_context(
    table: &tidb_table::tables::TableCommon,
    database: &str,
    ctx: &crate::StmtContext,
) -> tidb_table::tables::RowDecodeContext {
    let decode = tidb_table::tables::RowDecodeContext::for_write(ctx);
    if table.columns().iter().any(|column| column.generated.as_ref().is_some_and(|generated| !generated.stored)) {
        return decode.with_qualifier(database, &table.name());
    }
    decode
}

/// Go `ON DUPLICATE KEY UPDATE`: applies the assignments to the row already
/// stored, and reports what the statement counts as affected.
///
/// Captured from TiDB: the assignments read the EXISTING row (`c = c + 1` on
/// a stored 10 gives 11, not the rejected value plus one), `VALUES(col)`
/// reads the row that would have been inserted, an update that changes
/// nothing counts 0 (or 1 under `CLIENT_FOUND_ROWS`), and one that changes
/// something counts 2.
fn apply_on_duplicate(
    catalog: &mut SessionExtendedInfoSchema,
    database: &str,
    conflict: &tidb_table::tables::RowConflict,
    candidate: &[Datum],
    extras: &[Datum],
    prepared: &PreparedOnDuplicate,
    column_list: &[(String, FieldType)],
    row_index: usize,
    target_table_name: &str,
    ignore: bool,
    null_level: crate::bad_null::NullLevel,
    updates: &mut UpdateRecords<'_>,
    ctx: &crate::StmtContext,
) -> Result<OnDuplicateApplied, DriverError> {
    let Some(TableEntry::Kv(table)) = catalog.get_in(database, target_table_name) else {
        unreachable!("ODKU targets a byte-backed table")
    };
    let auto_increment_offset = table.auto_increment_column_offset();
    let store = crate::statement_store(ctx);
    let handle = &conflict.handle;
    let existing = table
        .conflicting_row(
            &*store,
            conflict,
            &old_row_decode_context(table, database, ctx),
        )
        .map_err(|e| kv_read_error("row read failed", e))?
        .ok_or_else(|| {
            // A unique key names the handle, but the handle points to nothing.
            tidb_logutil::bg_logger().error(
                "get old row failed when insert on dup",
                &[
                    tidb_log::Field::string("uniqueKey", tidb_goruntime::go_hex::encode_to_string(&conflict.key)),
                    tidb_log::Field::string("handle", handle.to_string()),
                    tidb_log::Field::string("toBeInsertedRow", tidb_datatype::datums_to_str_no_err(candidate)),
                ],
            );
            DriverError::from(tidb_kv::kv_errors::ERR_NOT_EXIST.clone())
        })?;
    let field_types: Vec<FieldType> = column_list.iter().map(|(_, ft)| ft.clone()).collect();
    let extra_handle = prepared.extra_handle;
    let sql_row = |row: &[Datum]| {
        let mut values: Vec<Datum> =
            prepared.visible_offsets.iter().map(|offset| row[*offset].clone()).collect();
        if extra_handle {
            values.push(Datum::Int(
                extra_handle_value(handle).expect("heap row has an integer handle"),
            ));
        }
        values
    };
    // Go `doDupRowUpdate`: `VALUES(col)` reads `CurrInsertValues`, the
    // would-be row, and each assignment evaluates over `row4Update` -- the
    // stored row as the earlier assignments left it, the appended fields,
    // then the would-be row.
    let new_row = &candidate[..column_list.len().min(candidate.len())];
    ctx.set_current_insert_values(new_row.to_vec());
    let mut updated = existing.clone();
    let assigned = (|| {
        let mut completed_warnings = ctx.warning_count();
        for assignment in &prepared.assignments {
            if let Some(error) = &assignment.lazy_error {
                return Err(error.clone());
            }
            let mut row4_update = sql_row(&updated);
            row4_update.extend(
                extras
                    .iter()
                    .cloned()
                    .chain(std::iter::repeat(Datum::Null))
                    .take(prepared.extra_len),
            );
            row4_update.extend_from_slice(new_row);
            let chunk = row_chunk(&row4_update, &prepared.row_types)?;
            let value = assignment
                .value
                .eval_datum(ctx, chunk.get_row(0))
                .map_err(|e| DriverError::Exec(ExecError::Eval(e)))?;
            let value = cast_value_for_assignment(
                value,
                &field_types[assignment.offset],
                &column_list[assignment.offset].0,
                row_index,
                ctx,
            )?;
            crate::driver::write_cast::complete_new_warnings(
                ctx,
                completed_warnings,
                &value,
                &field_types[assignment.offset],
                &column_list[assignment.offset].0,
                row_index,
            );
            completed_warnings = ctx.warning_count();
            updated[prepared.visible_offsets[assignment.offset]] = value;
        }
        Ok::<(), DriverError>(())
    })();
    ctx.clear_current_insert_values();
    assigned?;
    let updated_chunk = row_chunk(&sql_row(&updated), &field_types)?;
    prepared
        .on_update_now
        .apply(&existing, &mut updated, ctx, Some(updated_chunk.get_row(0)))?;
    let outcome = updates.write(
        catalog,
        database,
        target_table_name,
        handle,
        &existing,
        &mut updated,
        prepared.selected_partitions.as_deref(),
        ignore,
        GeneratedWrite::OnDuplicate {
            row_index,
            null_level,
        },
        &prepared
            .assignments
            .iter()
            .map(|assignment| prepared.visible_offsets[assignment.offset])
            .collect::<Vec<_>>(),
        ctx,
    )?;
    Ok(OnDuplicateApplied {
        touched: outcome.touched(),
        // Go `doDupRowUpdate` returns before its insert-id step when
        // `updateRecord` ignored the row.
        auto_increment: if outcome.touched() {
            auto_increment_offset
                .and_then(|offset| updated.get(offset))
                .map(datum_bits_as_u64)
        } else {
            None
        },
    })
}

/// What one ON DUPLICATE KEY UPDATE row did.
#[derive(Default)]
struct OnDuplicateApplied {
    /// Go `TouchedRows`: the row was found (changed or not).
    touched: bool,
    /// The updated row's AUTO_INCREMENT value, when the table has one.
    auto_increment: Option<u64>,
}

/// Go `Datum.GetUint64` on an integer datum: its bits.
fn datum_bits_as_u64(value: &Datum) -> u64 {
    match value {
        Datum::Int(value) => *value as u64,
        Datum::UInt(value) => *value,
        _ => 0,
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
                super::multi_dml::MultiDmlRef::Update(update),
                catalog,
                current_db,
                ctx,
                &build_tbl_2_update_columns(update, current_db)?,
            ),
            tidb_ast::UpdateKind::Multi { .. } => super::multi_dml::multi_dml_physical_plan(&crate::driver::planner_bridge::driver_hooks(catalog), super::multi_dml::MultiDmlRef::Update(update),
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
    let (written, _execution) = run_prepared_update(update, catalog, current_db, ctx, plan)?;
    // An UPDATE commits once: only INSERT and DELETE batch, and its
    // cascades are UPDATEs too.
    handle_plan_foreign_key_trigger(written.fk, plan, catalog, ctx, None)?;
    // Go `UpdateExec.setMessage` from its `Close`.
    set_update_message(ctx, written.matched);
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
    super::physical_builder::prepare_execution_plan(plan, catalog, ctx)?;
    crate::isolation_advise::advise_optimize_with_plan(ctx, plan, false);
    Ok(())
}

/// Go `handleNoDelayExecutor` over a prepared UPDATE plan, which it only
/// reads; returns the rows written and the execution's regions, which stay
/// open through the foreign-key cascades.
fn run_prepared_update(
    update: &tidb_ast::UpdateStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    plan: &tidb_planner_core_operator_physicalop::PhysicalPlan,
) -> Result<(UpdateWritten, super::DmlExecutionRegions), DriverError> {
    crate::isolation_advise::update_for_update_ts(ctx, catalog)?;
    // Go `runStmt` -> `handleNoDelayExecutor` -> the DML executor's `Next`.
    let execution = super::begin_dml_execution("*executor.UpdateExec.Next");
    let dml = super::physical_builder::DmlExec::new_update(plan, ctx);
    let tidb_planner_core_operator_physicalop::PhysicalPlan::Dml(root) = plan else {
        return Err(DriverError::unsupported(
            "UPDATE execution received a non-DML physical root",
        ));
    };
    if !root.go_operator.eq_ignore_ascii_case("Update") {
        return Err(DriverError::unsupported(format!(
            "Update execution received a {} physical root",
            root.go_operator
        )));
    }
    let written = run_update_with_physical(
        update,
        catalog,
        current_db,
        ctx,
        root.select_plan.as_ref(),
        Some(root.update_expressions.as_slice()),
        root.fk_triggers.as_slice(),
        (root.update_tables.as_slice(), root.update_assigns.as_slice()),
        &dml,
        Some(&root.exec_memo),
    )?;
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
            Some(super::physical_builder::point_plan_prefetch_keys(plan, catalog, ctx)?)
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
                    super::point_get_plan::try_fast_dml_point_physical_plan_with_allocator(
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

/// [`run_update_stmt`], recording the plan it builds into `trace`.
///
/// The read plan is the one this function performs -- the `Point_Get`,
/// `TableRangeScan` or `TableFullScan` [`super::access::write_read_path`]
/// chose, with a `Selection` above it for the `WHERE`. Its `actRows` are
/// counted off the very read and predicate the update runs. The one access
/// path a write is still never offered is a non-unique INDEX; see `explain`'s
/// divergence 8.
fn run_update_with_physical(
    update: &tidb_ast::UpdateStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    physical_source: Option<&tidb_planner_core_operator_physicalop::PhysicalPlan>,
    planned_update_expressions: Option<&[Option<Expression>]>,
    fk_triggers: &[FkTriggerNode],
    multi_layout: (
        &[tidb_planner_core_operator_physicalop::UpdateTablePos],
        &[tidb_planner_core_operator_physicalop::UpdateAssign],
    ),
    dml: &super::physical_builder::DmlExec,
    memo: Option<&tidb_planner_core_operator_physicalop::ExecMemo>,
) -> Result<UpdateWritten, DriverError> {
    // A `RETURNING` clause is parsed and silently ignored, matching Go: the
    // planner and executor never read `UpdateStmt.Returning`. `StmtContext`
    // already carries `IgnoreErr`, so casts, bad NULLs, and other value-level
    // write checks use the same warning-and-coercion path as INSERT IGNORE.
    let table_ref = match &update.kind {
        tidb_ast::UpdateKind::Single(table_ref) => table_ref,
        // A multi-table write reads a joined row source that carries every
        // target's row identity, which is a different read path -- see
        // `multi_dml`'s shared metadata and row-identity owners.
        tidb_ast::UpdateKind::Multi { .. } => {
            return super::multi_dml::run_multi_update(
                update,
                catalog,
                ctx,
                physical_source,
                multi_layout,
                planned_update_expressions.unwrap_or_default(),
                fk_triggers,
                dml,
            );
        }
    };
    let collect_stats = CollectUpdateStats::install(ctx, dml.update_stats());
    let (database, name) = single_table_name(table_ref, current_db)?;
    let table = catalog.get_in(&database, &name).ok_or_else(|| {
        DriverError::from(
            tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                .gen_with_stack_by_args(&[(&database).into(), (&name).into()]),
        )
    })?;
    if !table_ref.partitions.is_empty() && !matches!(table, TableEntry::Kv(_)) {
        return Err(DriverError::from(
            tidb_table::table_errors::ERR_UNKNOWN_PARTITION.gen_with_stack_by_args(&[
                (table_ref.partitions[0].clone()).into(),
                name.to_owned().into(),
            ]),
        ));
    }
    match table {
        TableEntry::View(_) => {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_NON_UPDATABLE_TABLE
                    .gen_with_stack_by_args(&[name.to_owned().into(), "UPDATE".into()]),
            ))
        }
        TableEntry::Sequence(_) => {
            return Err(DriverError::unsupported(
                "UPDATE of a sequence is not a statement TiDB accepts",
            ))
        }
        _ => {}
    }
    let table_meta = UpdateTableMeta::of(table, memo);
    let UpdateTableMeta { stored_meta, visible_offsets, field_types, stored_handle_slot, .. } =
        &*table_meta;
    let stored_handle_slot = *stored_handle_slot;

    // Go `buildUpdateLists` resolved every SET item at plan time: the planner's
    // assignments name the target column of each expression.
    // Go builds every ordered-list expression in the planner
    // (`buildUpdateLists`, or the fast plan's `buildOrderedList`).
    let mut set_exprs = Vec::with_capacity(multi_layout.1.len());
    for assign in multi_layout.1 {
        let planned = planned_update_expressions
            .and_then(|expressions| expressions.get(assign.expr))
            .and_then(Option::as_ref)
            .ok_or_else(|| DriverError::unsupported("an UPDATE assignment was not planned"))?;
        set_exprs.push((assign.column, std::borrow::Cow::Borrowed(planned)));
    }
    let on_update_now =
        PreparedOnUpdateNow::new(&stored_meta, set_exprs.iter().map(|(offset, _)| *offset))?;

    // Finish the physical read before evaluating the predicate. The Apply's
    // inner query needs an immutable view of the complete statement snapshot,
    // including the target table itself, and no write is applied until every
    // replacement has been staged.
    let partition_ids = match catalog.get_in(&database, &name) {
        Some(TableEntry::Kv(kv)) if table_ref.partitions.is_empty() => None,
        Some(TableEntry::Kv(kv)) => {
            let Some(_) = kv.partition() else {
                return Err(DriverError::from(
                    tidb_table::table_errors::ERR_UNKNOWN_PARTITION.gen_with_stack_by_args(
                        &[
                            (table_ref.partitions[0].clone()).into(),
                            name.to_owned().into(),
                        ],
                    ),
                ));
            };
            Some(
                tidb_planner_core_rule::rule_partition_processor::pruners::ids_for_selected_partitions(
                    &kv.read_meta().get_partition_info().expect("partitioned").read(),
                    &table_ref.partitions)
                    .map_err(|partition| {
                        DriverError::from(
                            tidb_table::table_errors::ERR_UNKNOWN_PARTITION
                                .gen_with_stack_by_args(&[
                                    partition.into(),
                                    name.to_owned().into(),
                                ]),
                        )
                    })?,
            )
        }
        _ => None,
    };
    let physical = physical_source
        .ok_or_else(|| DriverError::unsupported("UPDATE has no retained physical child"))?;
    let mut matched = 0u64;
    let fk = std::cell::RefCell::new(crate::foreign_key::WithForeignKeyTrigger::build(
        fk_triggers,
        catalog,
    )?);
    fk.borrow().prepare_fk_cascade_context(ctx);
    // Go `buildUpdate`'s `wrapTableWithMLogIfExists`.
    let mlogs = MLogTables::wrap(
        catalog,
        [(database, name)],
        tidb_table::tables::mview_log::MLogSourceStmt::Update,
    )?;
    let mut records = UpdateRecords::new(&fk).with_mlogs(&mlogs);
    let writes_stored_columns = set_exprs
        .iter()
        .any(|(offset, _)| Some(*offset) != stored_handle_slot);
    // The SET columns, whose generated dependents Go's `buildUpdateLists`
    // appends to the ordered list.
    let assigned_offsets: Vec<usize> = set_exprs.iter().map(|(offset, _)| *offset).collect();
    // Go `UpdateExec.updatedRowKeys`: each handle the statement updated, and
    // whether the update changed it.
    let mut updated_row_keys = tidb_kv::MemAwareHandleMap::<bool>::new();
    // Go `UpdateExec.updateRows` composes each row and writes it before the
    // next, and asks its source for the next chunk only afterwards: row 1's
    // write error or `HandleBadNull` warning comes before row 2's cast
    // warning, and the source's `SelectLockExec` locks after the last chunk's
    // writes.
    let evaluator = UpdateRowEvaluator {
        field_types: &field_types,
        stored_meta: &stored_meta,
        visible_offsets: &visible_offsets,
        set_exprs: &set_exprs,
        ctx,
        on_update_now: &on_update_now,
        stored_handle_slot,
    };
    let mut row_index = 0usize;
    stream_physical_write_rows(
        physical,
        catalog,
        &database,
        &name,
        ctx,
        dml,
        None,
        |catalog, row, physical_row| {
            let handle = extra_handle_value(&row.id);
            let mut new_row = evaluator.compute(&row.stored, handle, physical_row, &mut matched)?;
            if !writes_stored_columns {
                return Ok(());
            }
            collect_stats.before_write();
            let outcome = records.write(
                catalog,
                &database,
                &name,
                &row.id,
                &row.stored,
                &mut new_row,
                partition_ids.as_deref(),
                update.ignore,
                GeneratedWrite::Update { row_index },
                &assigned_offsets,
                ctx,
            )?;
            row_index += 1;
            record_updated_row_key(&mut updated_row_keys, &row.id, outcome, dml)
        },
    )?;
    drop(records);
    if !writes_stored_columns {
        // Go assignFlag excludes the extra handle from each writable table range.
        matched = 0;
    }
    // Go `UpdateExec.Close`: the first matched rows of the target table.
    record_write_cpu_work_in(dml, catalog, &database, &name, matched);
    Ok(UpdateWritten {
        matched,
        fk: fk.into_inner(),
    })
}

/// Go `UpdateExec.exec` after `updateRecord`: a row it wrote, changed or not,
/// is entered in `updatedRowKeys`, whose growth -- and a new handle's own
/// `ExtraMemSize` -- the executor's tracker is charged. A row `updateRecord`
/// ignored, or whose duplicate key `IGNORE` downgraded, is not entered.
fn record_updated_row_key(
    updated_row_keys: &mut tidb_kv::MemAwareHandleMap<bool>,
    id: &TableHandle,
    outcome: update_record::UpdateOutcome,
    dml: &super::physical_builder::DmlExec,
) -> Result<(), DriverError> {
    if !outcome.touched() {
        return Ok(());
    }
    let handle = kv_handle(id)?;
    let exist = updated_row_keys.get(&handle).is_some();
    let extra = i64::try_from(handle.extra_mem_size()).unwrap_or(i64::MAX);
    let mut mem_delta = updated_row_keys.set(handle, outcome.changed());
    if !exist {
        mem_delta += extra;
    }
    dml.mem_tracker.consume_checked(mem_delta).map_err(DriverError::from)
}

/// The `kv.Handle` Go builds for a row identity (`HandleCols.BuildHandleByDatums`).
pub(crate) fn kv_handle(id: &TableHandle) -> Result<tidb_kv::Handle, DriverError> {
    Ok(match id {
        TableHandle::Int(value) => tidb_kv::Handle::from(tidb_kv::IntHandle::new(*value)),
        TableHandle::Common(encoded) => tidb_kv::Handle::from(
            tidb_kv::CommonHandle::new(encoded.clone())
                .map_err(|error| DriverError::unsupported(format!("bad common handle: {error:?}")))?,
        ),
    })
}

/// What an UPDATE reads off its target table, the same for every execution
/// of a plan over the same table: kept in the plan's [`ExecMemo`] and used
/// again while the catalog still holds that table (row writes no longer
/// replace it, a schema change does).
///
/// [`ExecMemo`]: tidb_planner_core_operator_physicalop::ExecMemo
#[cfg(any(test, feature = "test-util"))]
static UPDATE_TABLE_META_BUILDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How many times an UPDATE built its target's [`UpdateTableMeta`] in this
/// process (a cached plan over an unchanged table builds it once).
#[must_use]
#[cfg(any(test, feature = "test-util"))]
pub fn update_table_meta_builds() -> u64 {
    UPDATE_TABLE_META_BUILDS.load(std::sync::atomic::Ordering::Relaxed)
}

struct UpdateTableMeta {
    table: Option<std::sync::Arc<tidb_table::tables::TableCommon>>,
    /// Every column of the stored row, which assignment offsets address.
    stored_meta: Vec<ColumnDefaultMeta>,
    /// The stored offsets of the visible columns, in order.
    visible_offsets: Vec<usize>,
    /// The statement's columns' types, then the extra handle's.
    field_types: Vec<FieldType>,
    stored_handle_slot: Option<usize>,
}

impl UpdateTableMeta {
    fn of(
        table: &TableEntry,
        memo: Option<&tidb_planner_core_operator_physicalop::ExecMemo>,
    ) -> std::sync::Arc<Self> {
        let kv = match table {
            TableEntry::Kv(kv) => Some(kv),
            _ => None,
        };
        if let (Some(kv), Some(kept)) = (kv, memo.and_then(|memo| memo.get::<Self>())) {
            if kept.table.as_ref().is_some_and(|table| std::sync::Arc::ptr_eq(table, kv)) {
                return kept;
            }
        }
        let built = std::sync::Arc::new(Self::build(table, kv.cloned()));
        if let (Some(memo), Some(_)) = (memo, kv) {
            memo.set(std::sync::Arc::clone(&built));
        }
        built
    }

    fn build(table: &TableEntry, kv: Option<std::sync::Arc<tidb_table::tables::TableCommon>>) -> Self {
        #[cfg(any(test, feature = "test-util"))]
        UPDATE_TABLE_META_BUILDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut column_list = table.column_list();
        // Go exposes the heap handle to expressions and assignment admission,
        // independently of whether the WHERE or a value expression names it.
        // It remains outside the table's writable row.
        let extra_handle_slot = crate::driver::from::extra_handle_column(table).map(|column| {
            column_list.push(column);
            column_list.len() - 1
        });
        // The rows are stored rows and the planner's assignment offsets address
        // them (`TableInfo.Columns`, hidden columns included), with the extra
        // handle one past the last column; the statement's expressions read the
        // visible columns.
        let stored_meta = stored_column_metadata(table);
        let stored_handle_slot = extra_handle_slot.map(|_| stored_meta.len());
        let visible_offsets: Vec<usize> = match table {
            TableEntry::Kv(kv) => kv.visible_offsets().to_vec(),
            _ => (0..column_metadata(table).len()).collect(),
        };
        let field_types = column_list.into_iter().map(|(_, field_type)| field_type).collect();
        Self { table: kv, stored_meta, visible_offsets, field_types, stored_handle_slot }
    }
}

struct UpdateRowEvaluator<'a> {
    /// The statement's visible columns, then Go's extra handle column when
    /// the table has one.
    field_types: &'a [FieldType],
    /// Every column of the stored row, which `set_exprs` offsets address.
    stored_meta: &'a [ColumnDefaultMeta],
    /// The stored offsets of the visible columns, in order.
    visible_offsets: &'a [usize],
    set_exprs: &'a [(usize, std::borrow::Cow<'a, Expression>)],
    ctx: &'a crate::StmtContext,
    on_update_now: &'a PreparedOnUpdateNow,
    /// The extra handle's assignment offset, one past the stored row: Go
    /// evaluates it but stages no column for it.
    stored_handle_slot: Option<usize>,
}

impl UpdateRowEvaluator<'_> {
    /// Evaluates one selected row. The shared record owner decides whether
    /// it changed and retains unchanged selected rows for locking.
    fn compute(
        &self,
        row: &[Datum],
        handle: Option<i64>,
        physical_row: tidb_chunk::row::Row<'_>,
        matched: &mut u64,
    ) -> Result<Vec<Datum>, DriverError> {
        // The visible row the implicit clock evaluates over, built only when
        // the target has such a column.
        let clock_chunk = if self.on_update_now.reads_row() {
            let mut evaluated: Vec<Datum> =
                self.visible_offsets.iter().map(|offset| row[*offset].clone()).collect();
            if self.stored_handle_slot.is_some() {
                evaluated.push(handle.map_or(Datum::Null, Datum::Int));
            }
            Some(row_chunk(&evaluated, self.field_types)?)
        } else {
            None
        };
        // Matched rows include unchanged rows; the record owner separately
        // counts touched and affected rows.
        let row_index = *matched as usize;
        *matched += 1;
        // Every assignment reads the row as the statement found it, so
        // `SET a = 100, b = a` stores the ORIGINAL `a` in `b`, and
        // `SET c = a, a = b, b = c` rotates the three original values in one step.
        // Go builds the whole new row from the old one before writing any of it
        // (`executor.UpdateExec` composes `newRowData` off the fetched row), which
        // is why an earlier assignment is invisible to a later one. Evaluating
        // against the single unmodified `chunk` makes that the only reading there
        // is, rather than a rule the loop has to re-establish per assignment.
        let mut new_row = row.to_vec();
        for (offset, expr) in self.set_exprs {
            let value = expr
                .eval_datum(self.ctx, physical_row)
                .map_err(|error| DriverError::Exec(ExecError::Eval(error)))?;
            // ExtraHandleID has no column metadata in Go composeNewRow:
            // evaluate it, but neither cast it nor put it in the writable row.
            if self.stored_handle_slot == Some(*offset) {
                continue;
            }
            new_row[*offset] = handle_update_error(
                value,
                &self.stored_meta[*offset].field_type,
                self.stored_meta[*offset].name.original(),
                row_index,
                self.ctx,
            )?;
        }
        self.on_update_now
            .apply(row, &mut new_row, self.ctx, clock_chunk.as_ref().map(|chunk| chunk.get_row(0)))?;
        Ok(new_row)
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
                super::multi_dml::MultiDmlRef::Delete(delete),
                catalog,
                current_db,
                ctx,
                &fk_spec_for_delete(delete, current_db)?,
            ),
            tidb_ast::DeleteKind::Multi { .. } => super::multi_dml::multi_dml_physical_plan(&crate::driver::planner_bridge::driver_hooks(catalog), super::multi_dml::MultiDmlRef::Delete(delete),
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
    super::physical_builder::prepare_execution_plan(prepared, catalog, ctx)?;
    crate::isolation_advise::advise_optimize_with_plan(ctx, prepared, false);
    crate::explain::publish_shared_physical_process_info(ctx, plan, catalog)?;
    crate::isolation_advise::update_for_update_ts(ctx, catalog)?;
    // Go `runStmt` -> `handleNoDelayExecutor` -> the DML executor's `Next`.
    let _execution = super::begin_dml_execution("*executor.DeleteExec.Next");
    let dml = super::physical_builder::DmlExec::new(plan, ctx);
    let root = dml_root(plan, "Delete")?;
    let (_, fk) = run_delete_with_physical(
        delete,
        catalog,
        current_db,
        ctx,
        root.select_plan.as_ref(),
        &root.fk_triggers,
        root.delete_col_pos.as_ref(),
        &root.delete_tables,
        &dml,
        batch.as_deref_mut(),
    )?;
    handle_plan_foreign_key_trigger(fk, plan, catalog, ctx, batch)?;
    // Go reads `StmtCtx.AffectedRows` once the statement, its foreign-key
    // cascades included, has run.
    Ok(ctx.affected_rows())
}




fn run_delete_with_physical(
    delete: &tidb_ast::DeleteStmt,
    catalog: &mut SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &crate::StmtContext,
    physical_source: Option<&tidb_planner_core_operator_physicalop::PhysicalPlan>,
    fk_triggers: &[FkTriggerNode],
    delete_col_pos: Option<&tidb_planner_core_operator_physicalop::DeleteColPos>,
    delete_tables: &[tidb_planner_core_operator_physicalop::DeleteTablePos],
    dml: &super::physical_builder::DmlExec,
    mut batch: Option<&mut super::batch_dml::BatchDml<'_>>,
) -> Result<(u64, crate::foreign_key::WithForeignKeyTrigger), DriverError> {
    // `DELETE IGNORE` differs from a plain `DELETE` only in what it does with
    // a referential violation: Go downgrades it from a statement error to a
    // per-row skip with a warning. `QUICK` is parser-only and needs no branch.
    let table_ref = match &delete.kind {
        tidb_ast::DeleteKind::Single(table_ref) => table_ref,
        // See `multi_dml`'s shared metadata and row-identity owners.
        tidb_ast::DeleteKind::Multi { .. } => {
            return super::multi_dml::run_multi_delete(
                delete,
                catalog,
                ctx,
                physical_source,
                delete_tables,
                fk_triggers,
                dml,
            );
        }
    };
    let (database, name) = single_table_name(table_ref, current_db)?;
    if !table_ref.partitions.is_empty()
        && !matches!(catalog.get_in(&database, &name), Some(TableEntry::Kv(_)))
    {
        return Err(DriverError::from(
            tidb_table::table_errors::ERR_UNKNOWN_PARTITION.gen_with_stack_by_args(&[
                (table_ref.partitions[0].clone()).into(),
                name.to_owned().into(),
            ]),
        ));
    }
    let physical = physical_source
        .ok_or_else(|| DriverError::unsupported("DELETE has no retained physical child"))?;
    // Go `DeleteExec.deleteSingleTableByChunk` removes each chunk's rows
    // before asking its source for the next chunk.
    let fk = std::cell::RefCell::new(crate::foreign_key::WithForeignKeyTrigger::build(
        fk_triggers,
        catalog,
    )?);
    fk.borrow().prepare_fk_cascade_context(ctx);
    // Go `buildDelete`'s `wrapTableWithMLogIfExists`.
    let mlogs = MLogTables::wrap(
        catalog,
        [(database, name)],
        tidb_table::tables::mview_log::MLogSourceStmt::Delete,
    )?;
    let mut records = DeleteRecords::new(&fk).with_mlogs(&mlogs);
    // Go `deleteSingleTableByChunk`'s `recordWriteCPUWork` of each chunk's
    // rows, summed: the work is linear in them.
    let mut processed_rows = 0u64;
    let batch_size = batch.as_deref().and_then(super::batch_dml::BatchDml::delete_size);
    let source_ctx = super::batch_dml::source_context(batch.as_deref(), ctx);
    let mut row_count = 0;
    stream_physical_write_rows(
        physical,
        catalog,
        &database,
        &name,
        source_ctx.as_ref().unwrap_or(ctx),
        dml,
        delete_col_pos,
        |catalog, row, _| {
            if let (Some(batch), Some(size)) = (batch.as_deref_mut(), batch_size) {
                if row_count >= size {
                    batch.do_batch_delete(ctx, &database)?;
                    row_count = 0;
                }
            }
            processed_rows += 1;
            // Go `DeleteExec.removeRow`'s `AddAffectedRows(1)`.
            if records.write(
                catalog,
                &database,
                &name,
                &row.id,
                &row.stored,
                delete.ignore,
                ctx,
            )? {
                ctx.add_affected_rows(1);
                row_count += 1;
            }
            Ok(())
        },
    )?;
    drop(records);
    record_write_cpu_work_in(dml, catalog, &database, &name, processed_rows);
    Ok((ctx.affected_rows(), fk.into_inner()))
}

/// Fetches the records a single-table write will filter, through the read
/// path chosen for it.
///
/// One function for `UPDATE` and `DELETE` both, because the two statements
/// differ in what they do with a record and not in how they find one -- and
/// because a second copy of this dispatch is exactly how a write path comes
/// to read a different record set than the plan it printed.
///
/// A point get reads ONE key. `get_row_by_handle` is the same read
/// `PointGetExecutor` performs for a `SELECT`'s `Point_Get`, and it answers
/// `None` for a key no record carries -- Go's point get that finds nothing.
struct PhysicalWriteRow {
    id: TableHandle,
    stored: Vec<Datum>,
}

/// How a row of a single-table write's source becomes the record the write
/// changes: its handle, the stored columns, and the source's own row.
///
/// It owns what it needs of the table, so a write can apply each row to the
/// catalog while the source executor is still delivering the next ones.
struct PhysicalWriteShape {
    table: Arc<tidb_table::tables::TableCommon>,
    stored_width: usize,
    expected_width: usize,
    /// Where `_tidb_rowid` sits in a row of this read.
    extra_position: usize,
    /// The stored-column offsets a pruned DELETE read keeps (see
    /// [`DeletePruning`]); `None` when the read carries every column.
    kept: Option<Vec<usize>>,
}

impl PhysicalWriteShape {
    fn new(
        physical: &tidb_planner_core_operator_physicalop::PhysicalPlan,
        catalog: &SessionExtendedInfoSchema,
        database: &str,
        name: &str,
        pruning: Option<&tidb_planner_core_operator_physicalop::DeleteColPos>,
    ) -> Result<Self, DriverError> {
        let read_width = physical
            .schema()
            .ok_or_else(|| DriverError::unsupported("a physical write child has no schema"))?
            .columns
            .len();
        let table = catalog.get_in(database, name).ok_or_else(|| {
            DriverError::from(
                tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                    .gen_with_stack_by_args(&[(&database).into(), (&name).into()]),
            )
        })?;
        let TableEntry::Kv(table) = table else {
            return Err(DriverError::Mysql(MysqlError::from_terror(
                &tidb_table::table_errors::ERR_UNSUPPORTED_OP.gen_with_stack_by_args(&[]),
            )));
        };
        let stored_width = table.columns().len();
        let has_extra_handle =
            table.pk_handle_offset().is_none() && table.common_handle_offsets().is_empty();
        // A pruned DELETE read carries only the kept columns (see
        // [`DeletePruning`]); a plan cached before the decision changed carries
        // them all, which the row width tells apart.
        let pruning = pruning.filter(|pruning| read_width == pruning.width());
        let expected_width =
            pruning.map_or(stored_width + usize::from(has_extra_handle), |p| p.width());
        let extra_position = pruning.map_or(stored_width, |p| p.kept.len());
        Ok(Self {
            table: table.clone(),
            stored_width,
            expected_width,
            extra_position,
            kept: pruning.map(|pruning| pruning.kept.clone()),
        })
    }

    /// The cell holding the stored column at `offset`.
    fn cell(&self, row: &[Datum], offset: usize) -> Option<Datum> {
        match &self.kept {
            None => row.get(offset).cloned(),
            Some(kept) => kept
                .iter()
                .position(|kept| *kept == offset)
                .and_then(|position| row.get(position).cloned()),
        }
    }

    fn row(&self, mut row: Vec<Datum>, ctx: &crate::StmtContext) -> Result<PhysicalWriteRow, DriverError> {
        let table = &self.table;
        if row.len() < self.expected_width {
            return Err(DriverError::unsupported(format!(
                "a physical write child returned {} columns, expected at least {}",
                row.len(),
                self.expected_width
            )));
        }
        let id = if let Some(offset) = table.pk_handle_offset() {
            match self.cell(&row, offset) {
                Some(Datum::Int(value)) => tidb_table::tables::TableHandle::Int(value),
                Some(Datum::UInt(value)) => tidb_table::tables::TableHandle::Int(value as i64),
                _ => {
                    return Err(DriverError::unsupported(
                        "a physical write child returned an invalid integer handle",
                    ));
                }
            }
        } else if !table.common_handle_offsets().is_empty() {
            let values = table
                .common_handle_offsets()
                .iter()
                .map(|offset| {
                    self.cell(&row, *offset).ok_or_else(|| {
                        DriverError::unsupported(
                            "a physical write child dropped a common-handle column",
                        )
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            table
                .common_handle_of_values(&values, &ctx.session_zone())
                .map_err(kv_write_error)?
        } else {
            match row.get(self.extra_position) {
                Some(Datum::Int(value)) => tidb_table::tables::TableHandle::Int(*value),
                Some(Datum::UInt(value)) => tidb_table::tables::TableHandle::Int(*value as i64),
                _ => {
                    return Err(DriverError::unsupported(
                        "a physical write child returned no _tidb_rowid handle",
                    ));
                }
            }
        };
        // A pruned column is NULL here: removing a record reads only the
        // handle's and the indexes' columns.
        let stored = match &self.kept {
            None => {
                row.truncate(self.stored_width);
                row
            }
            Some(kept) => {
                let mut stored = vec![Datum::Null; self.stored_width];
                for (offset, value) in kept.iter().zip(row) {
                    stored[*offset] = value;
                }
                stored
            }
        };
        Ok(PhysicalWriteRow {
            id,
            stored,
        })
    }
}

/// Go `UpdateExec.updateRows` / `DeleteExec.deleteSingleTableByChunk`'s
/// loop: `apply` writes each row the source delivers before the source is
/// asked for the next chunk, so what the source does when it is drained (a
/// `SelectLockExec`'s lock) comes after the last chunk's writes. `dml` is the write executor the loop runs as.
/// Go `recordWriteCPUWork(e.writeStats, tbl, rows)` for the table the
/// catalog names `database`.`name`.
pub(crate) fn record_write_cpu_work_in(
    dml: &super::physical_builder::DmlExec,
    catalog: &SessionExtendedInfoSchema,
    database: &str,
    name: &str,
    rows: u64,
) {
    if let Some(TableEntry::Kv(table)) = catalog.get_in(database, name) {
        dml.record_write_cpu_work(&table.read_meta(), usize::try_from(rows).unwrap_or(usize::MAX));
    }
}

fn stream_physical_write_rows(
    physical: &tidb_planner_core_operator_physicalop::PhysicalPlan,
    catalog: &mut SessionExtendedInfoSchema,
    database: &str,
    name: &str,
    ctx: &crate::StmtContext,
    dml: &super::physical_builder::DmlExec,
    pruning: Option<&tidb_planner_core_operator_physicalop::DeleteColPos>,
    mut apply: impl FnMut(
        &mut SessionExtendedInfoSchema,
        PhysicalWriteRow,
        tidb_chunk::row::Row<'_>,
    ) -> Result<(), DriverError>,
) -> Result<(), DriverError> {
    let shape = PhysicalWriteShape::new(physical, catalog, database, name, pruning)?;
    super::physical_builder::execute_dml_source_writing(
        physical,
        catalog,
        ctx,
        dml,
        |catalog, row, chunk_row| {
            let row = shape.row(row, ctx)?;
            apply(catalog, row, chunk_row)
        },
    )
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
fn extra_handle_value(handle: &tidb_table::tables::TableHandle) -> Option<i64> {
    fn integer(handle: &tidb_tablecodec::table_key::RecordHandle) -> Option<i64> {
        match handle {
            tidb_tablecodec::table_key::RecordHandle::Int(value) => Some(*value),
            tidb_tablecodec::table_key::RecordHandle::Partition { handle, .. } => integer(handle),
            tidb_tablecodec::table_key::RecordHandle::Common(_) => None,
        }
    }
    integer(&handle.record_handle())
}
