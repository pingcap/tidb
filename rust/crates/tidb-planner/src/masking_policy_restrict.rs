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

//! Go `pkg/planner/core/masking_policy_restrict.go`: a masking policy's
//! `RESTRICT ON` operations (INSERT ... SELECT, UPDATE and DELETE sources)
//! refuse a write that copies a column the session reads masked.

use hashbrown::HashSet;

use tidb_ast::MaskingPolicyRestrictOps;
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_expr::simple_expr::{extract_columns, extract_cor_columns};
use tidb_exprctx::Columns;
use tidb_infoschema::table_source::TableSource;
use tidb_planner_core_base::PlanError;
use tidb_planner_core_operator_logicalop::LogicalPlan;

use crate::masking_policy_projection::masking_scalar_join_inputs;
use crate::plan_builder::PlanBuilder;

/// Go `maskingPolicySourceColumn`: a physical table column a plan output is
/// computed from.
#[derive(Clone)]
pub(crate) struct MaskingPolicySourceColumn {
    tbl_info: tidb_model::GoShared<tidb_model::TableInfo>,
    col_info: tidb_model::GoShared<tidb_model::ColumnInfo>,
}

/// Go `canCurrentSessionReadUnmaskedColumn`: the policy, its session-stable
/// deferred constants evaluated, leaves the column itself.
pub(crate) fn can_current_session_read_unmasked_column<C: Columns>(
    ctx: &C,
    column_ids: &tidb_planner_core_base::ColumnIdAllocator,
    time_zone: tidb_datatype::SessionTimeZone,
    policy: &tidb_model::MaskingPolicyInfo,
    tbl_info: &tidb_model::GoShared<tidb_model::TableInfo>,
    col_info: &tidb_model::GoShared<tidb_model::ColumnInfo>,
) -> Result<bool, PlanError> {
    let (mut expr, placeholder) =
        crate::masking_policy_expr_cache::get_masking_policy_expr(ctx, column_ids, time_zone, policy, tbl_info, col_info)?;
    fold_masking_policy_session_constants(ctx, &mut expr)?;
    Ok(matches!(&expr, Expression::Column(column) if column.unique_id == placeholder.unique_id))
}

/// Go `foldMaskingPolicySessionConstants`: evaluates the deferred constants
/// whose functions are session-stable, then folds.
fn fold_masking_policy_session_constants<C: Columns>(ctx: &C, expr: &mut Expression) -> Result<(), PlanError> {
    match expr {
        Expression::Constant(constant) => {
            if let Some(deferred) = constant
                .deferred_expr
                .as_deref()
                .filter(|deferred| crate::masking_policy_expr_cache::is_masking_policy_expr_cacheable(deferred))
            {
                let mut empty = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
                empty.set_num_virtual_rows(1);
                let value = deferred.eval(ctx, empty.get_row(0)).map_err(PlanError::eval)?;
                let ret_type = constant.ret_type.clone().expect("a deferred constant is typed");
                *expr = Expression::Constant(tidb_expr::constant::Constant::new(value, ret_type.into_inner()));
            }
        }
        Expression::ScalarFunction(function) => {
            for arg in &mut function.args {
                fold_masking_policy_session_constants(ctx, arg)?;
            }
            function.clean_hash_code();
            tidb_expr::fold_constant_in_mode(expr, ctx, tidb_expr::ConstantFoldMode::Normal);
        }
        _ => {}
    }
    Ok(())
}

/// The statement context the read recording marks.
pub(crate) trait MaskingReadRecorder {
    /// Go `StmtCtx.ReadsMaskedColumn`.
    fn reads_masked_column(&self) -> bool;
    /// Go `StmtCtx.SetRedactDiagnostics()`.
    fn set_redact_diagnostics(&self);
}

impl MaskingReadRecorder for tidb_sessionctx::StmtContext {
    fn reads_masked_column(&self) -> bool {
        tidb_sessionctx::StmtContext::reads_masked_column(self)
    }

    fn set_redact_diagnostics(&self) {
        tidb_sessionctx::StmtContext::set_redact_diagnostics(self);
    }
}

/// Go `recordMaskingPolicyRead`: the statement reads a column with an enabled
/// masking policy. If the policy masks the column for the current session,
/// the diagnostics of the statement are redacted: the statement evaluates
/// its predicates and other internal expressions on the original values,
/// which a warning or an error message would otherwise disclose.
fn record_masking_policy_read(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    ctx: &tidb_sessionctx::StmtContext,
    column_ids: &tidb_planner_core_base::ColumnIdAllocator,
    time_zone: &tidb_datatype::SessionTimeZone,
    tbl_info: &tidb_model::GoShared<tidb_model::TableInfo>,
    col_info: &tidb_model::GoShared<tidb_model::ColumnInfo>,
) -> Result<(), PlanError> {
    let (table_id, column_id) = (tbl_info.read().id, col_info.read().id);
    let Some(policy) = catalog
        .masking_policy_by_table_column(&tidb_gocontext::Context::background(), table_id, column_id)
        .map_err(PlanError::from)?
    else {
        return Ok(());
    };
    if policy.status != tidb_model::MaskingPolicyStatus::ENABLE {
        return Ok(());
    }
    ctx.record_masking_policy_check(tidb_stmtctx::masking_diagnostics::MaskingPolicyCheck {
        policy_id: policy.id,
        table_id,
        column_id,
        operation: MaskingPolicyRestrictOps::default(),
    });
    if MaskingReadRecorder::reads_masked_column(ctx) {
        return Ok(());
    }
    if !can_current_session_read_unmasked_column(ctx, column_ids, time_zone.clone(), &policy, tbl_info, col_info)? {
        MaskingReadRecorder::set_redact_diagnostics(ctx);
    }
    Ok(())
}

/// Go `recordMaskingPolicyColumnReads`: a virtual generated column is
/// evaluated from other columns of its row, so reading one reads the whole
/// row.
fn record_masking_policy_column_reads(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    ctx: &tidb_sessionctx::StmtContext,
    column_ids: &tidb_planner_core_base::ColumnIdAllocator,
    time_zone: &tidb_datatype::SessionTimeZone,
    tbl_info: &tidb_model::GoShared<tidb_model::TableInfo>,
    cols: &[tidb_model::GoShared<tidb_model::ColumnInfo>],
) -> Result<(), PlanError> {
    let reads_row = cols.iter().any(|col| {
        let col = col.read();
        col.is_generated() && !col.generated_stored
    });
    let table_columns;
    let cols = if reads_row {
        table_columns = tbl_info.read().columns.iter_deref().collect::<Vec<_>>();
        &table_columns[..]
    } else {
        cols
    };
    for col in cols {
        record_masking_policy_read(catalog, ctx, column_ids, time_zone, tbl_info, col)?;
    }
    Ok(())
}

/// Go `recordMaskingPolicyRowRead`: every column of a table whose rows the
/// statement reads as a whole.
pub(crate) fn record_masking_policy_row_read(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    ctx: &tidb_sessionctx::StmtContext,
    column_ids: &tidb_planner_core_base::ColumnIdAllocator,
    time_zone: &tidb_datatype::SessionTimeZone,
    tbl_info: &tidb_model::GoShared<tidb_model::TableInfo>,
) -> Result<(), PlanError> {
    if Columns::in_restricted_sql(ctx) || tbl_info.read().temp_table_type != tidb_model::TempTableType::default() {
        return Ok(());
    }
    if !catalog
        .has_masking_policies(&tidb_gocontext::Context::background())
        .map_err(PlanError::from)?
    {
        return Ok(());
    }
    let cols = tbl_info.read().columns.iter_deref().collect::<Vec<_>>();
    record_masking_policy_column_reads(catalog, ctx, column_ids, time_zone, tbl_info, &cols)
}

/// Go `recordMaskingPolicyReads`: the columns that the scans of an optimized
/// logical plan read. Column pruning has removed the columns that no operator
/// of the statement uses. A CTE is optimized, and so recorded, on its own.
pub(crate) fn record_masking_policy_reads(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    ctx: &tidb_sessionctx::StmtContext,
    column_ids: &tidb_planner_core_base::ColumnIdAllocator,
    time_zone: &tidb_datatype::SessionTimeZone,
    plan: &LogicalPlan,
) -> Result<(), PlanError> {
    if Columns::in_restricted_sql(ctx) {
        return Ok(());
    }
    type Sources<'p> = smallvec::SmallVec<[&'p tidb_planner_core_operator_logicalop::data_source::DataSource; 4]>;
    fn collect<'p>(plan: &'p LogicalPlan, sources: &mut Sources<'p>) {
        if let LogicalPlan::DataSource(ds) = plan {
            if ds.table_info.as_ref().is_some_and(|info| {
                info.read().temp_table_type == tidb_model::TempTableType::default()
            }) {
                sources.push(ds);
            }
        }
        for child in plan.children() {
            collect(child, sources);
        }
    }
    let mut sources = Sources::new();
    collect(plan, &mut sources);
    if sources.is_empty() {
        return Ok(());
    }
    if !catalog
        .has_masking_policies(&tidb_gocontext::Context::background())
        .map_err(PlanError::from)?
    {
        return Ok(());
    }
    for ds in sources {
        let tbl_info = ds.table_info.as_ref().expect("collected with a table");
        record_masking_policy_column_reads(catalog, ctx, column_ids, time_zone, tbl_info, &ds.columns)?;
    }
    Ok(())
}

/// Go `checkCachedMaskingPolicyAccess`: a reused plan decides for this
/// execution whether its diagnostics are redacted, and refuses an operation a
/// policy now restricts for the current identity.
///
/// # Errors
///
/// A binding the plan depends on changed (Go `ErrSchemaChanged`), or the
/// session may not run a restricted operation over the column.
#[inline(never)] // seldom run: kept out of its hot caller
pub fn check_cached_masking_policy_access(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    ctx: &tidb_sessionctx::StmtContext,
    checks: &[tidb_stmtctx::masking_diagnostics::MaskingPolicyCheck],
) -> Result<(), PlanError> {
    let background = tidb_gocontext::Context::background();
    let column_ids = tidb_planner_core_base::ColumnIdAllocator::new();
    for check in checks {
        let policy = catalog
            .masking_policy_by_table_column(&background, check.table_id, check.column_id)
            .map_err(PlanError::from)?;
        let Some(policy) = policy.filter(|policy| policy.id == check.policy_id) else {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_SCHEMA_CHANGED.gen_with_stack("masking policy binding changed"),
            ));
        };
        if policy.status != tidb_model::MaskingPolicyStatus::ENABLE {
            continue;
        }
        let restricted = policy.restrict_ops.intersects(check.operation);
        // A column that is only read decides whether diagnostics are redacted.
        if !restricted && (!check.operation.is_empty() || ctx.reads_masked_column()) {
            continue;
        }
        let Some(tbl_info) = catalog.table_info_by_id(check.table_id) else {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_SCHEMA_CHANGED.gen_with_stack("masking policy table changed"),
            ));
        };
        let col_info = tbl_info.read().columns.iter_deref().find(|col| col.read().id == check.column_id);
        let Some(col_info) = col_info else {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_SCHEMA_CHANGED.gen_with_stack("masking policy column changed"),
            ));
        };
        if can_current_session_read_unmasked_column(ctx, &column_ids, ctx.session_zone(), &policy, &tbl_info, &col_info)? {
            continue;
        }
        if restricted {
            let name = col_info.read().name.original().to_owned();
            return Err(PlanError::from(
                tidb_plannererrors::ERR_ACCESS_DENIED_TO_MASKED_COLUMN.gen_with_stack_by_args(&[name.into()]),
            ));
        }
        ctx.set_redact_diagnostics();
    }
    Ok(())
}

/// Go `core.CanReadUnmaskedColumn`: "whether the current session reads the
/// stored values of the column: it has no enabled masking policy, or its
/// policy leaves the column unmasked for this session."
///
/// # Errors
///
/// The policy's expression fails to build or evaluate.
pub fn can_read_unmasked_column(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    ctx: &tidb_sessionctx::StmtContext,
    tbl_info: &tidb_model::GoShared<tidb_model::TableInfo>,
    col_info: &tidb_model::GoShared<tidb_model::ColumnInfo>,
) -> Result<bool, PlanError> {
    let (table_id, column_id) = (tbl_info.read().id, col_info.read().id);
    let policy = catalog
        .masking_policy_by_table_column(&tidb_gocontext::Context::background(), table_id, column_id)
        .map_err(PlanError::from)?;
    let Some(policy) = policy.filter(|policy| policy.status == tidb_model::MaskingPolicyStatus::ENABLE) else {
        return Ok(true);
    };
    let column_ids = tidb_planner_core_base::ColumnIdAllocator::new();
    can_current_session_read_unmasked_column(ctx, &column_ids, ctx.session_zone(), &policy, tbl_info, col_info)
}

/// Go `RecordFastPlanMaskingPolicyReads`: the columns that a plan built by
/// `TryFastPlan` reads, recorded as the optimizer records the other plans'.
/// `false` if the plan cannot be used and normal planning is required.
/// `assignments` are a fast UPDATE's (Go `Update.OrderedList`).
pub(crate) fn record_fast_plan_masking_policy_reads(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    ctx: &tidb_sessionctx::StmtContext,
    column_ids: &tidb_planner_core_base::ColumnIdAllocator,
    time_zone: &tidb_datatype::SessionTimeZone,
    plan: &tidb_planner_core_operator_physicalop::PhysicalPlan,
    assignments: &[Option<Expression>],
) -> bool {
    use tidb_planner_core_operator_physicalop::PhysicalPlan;
    if Columns::in_restricted_sql(ctx) {
        return true;
    }
    let tbl_info = match plan {
        PhysicalPlan::PointGet(point) => point.tbl_info.clone(),
        PhysicalPlan::BatchPointGet(batch) => catalog.table_info_by_id(batch.table_id),
        _ => None,
    };
    let Some(tbl_info) =
        tbl_info.filter(|info| info.read().temp_table_type == tidb_model::TempTableType::default())
    else {
        return true;
    };
    if !catalog.masking_policies_loaded() {
        return false;
    }
    let background = tidb_gocontext::Context::background();
    match catalog.has_masking_policies(&background) {
        Ok(true) => {}
        Ok(false) => return true,
        Err(_) => return false,
    }
    let table_id = tbl_info.read().id;
    // A fast UPDATE skips the check of RESTRICT ON (UPDATE_SELECT) on its
    // assignments. Leave an assignment that reads a column with such a
    // policy to the normal planner, which checks it for the current identity.
    for assignment in assignments.iter().flatten() {
        for column in extract_columns(assignment) {
            match catalog.masking_policy_by_table_column(&background, table_id, column.id) {
                Err(_) => return false,
                Ok(Some(policy)) if policy.restrict_ops.intersects(MaskingPolicyRestrictOps::OP_UPDATE_SELECT) => {
                    return false;
                }
                Ok(_) => {}
            }
        }
    }
    let cols = {
        let info = tbl_info.read();
        plan.schema()
            .map(|schema| {
                schema
                    .columns
                    .iter()
                    .filter_map(|column| info.columns.iter_deref().find(|col| col.read().id == column.id))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default()
    };
    record_masking_policy_column_reads(catalog, ctx, column_ids, time_zone, &tbl_info, &cols).is_ok()
}

fn plan_id(plan: &LogicalPlan) -> i32 {
    plan.base().base.id()
}

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `PlanBuilder.checkMaskingPolicyRestrictOnSelectPlan`.
    pub(crate) fn check_masking_policy_restrict_on_select_plan(
        &mut self,
        plan: &LogicalPlan,
        op: MaskingPolicyRestrictOps,
    ) -> Result<(), PlanError> {
        if op.is_empty() || !self.masking_enabled(&[plan])? {
            return Ok(());
        }
        let mut checked = HashSet::new();
        for idx in 0..plan.schema_or_empty().len() {
            let sources = self.extract_masking_policy_source_columns(plan, idx, None);
            self.check_masking_policy_restrict_on_sources(&sources, op, &mut checked)?;
        }
        Ok(())
    }

    /// Go `PlanBuilder.checkMaskingPolicyRestrictOnAssignment`: RESTRICT ON
    /// (UPDATE_SELECT) for an UPDATE assignment that reads a protected column
    /// directly. Assigning a column to itself writes nothing new.
    pub(crate) fn check_masking_policy_restrict_on_assignment(
        &mut self,
        plan: &LogicalPlan,
        is_target: &dyn Fn(&Column) -> bool,
        expr: &Expression,
    ) -> Result<(), PlanError> {
        if let Expression::Column(col) = expr {
            if is_target(col) {
                return Ok(());
            }
        }
        if !self.masking_enabled(&[plan])? {
            return Ok(());
        }
        let sources = self.extract_masking_policy_source_columns(plan, 0, Some(expr));
        self.check_masking_policy_restrict_on_sources(
            &sources,
            MaskingPolicyRestrictOps::OP_UPDATE_SELECT,
            &mut HashSet::new(),
        )
    }

    /// Go `PlanBuilder.checkMaskingPolicyRestrictOnDuplicate`: "RESTRICT ON
    /// (UPDATE_SELECT) to the assignments of INSERT ... ON DUPLICATE KEY
    /// UPDATE that read a protected column of the existing row: they update
    /// that row like an UPDATE assignment. The values of the new row,
    /// constants and assigning a column to itself are not restricted."
    /// `assignments` pair each assigned column's unique id with its value.
    pub(crate) fn check_masking_policy_restrict_on_duplicate(
        &self,
        assignments: &[(i64, &Expression)],
        existing_row: Option<&InsertTargetColumns>,
    ) -> Result<(), PlanError> {
        let Some(existing_row) = existing_row else {
            return Ok(());
        };
        if assignments.is_empty() || self.ctx.in_restricted_sql() {
            return Ok(());
        }
        let mut sources = Vec::with_capacity(2);
        let mut append_source = |col: &Column| {
            if let Some((_, col_info)) = existing_row.columns.iter().find(|(id, _)| *id == col.unique_id) {
                if col_info.read().state == tidb_model::SchemaState::PUBLIC {
                    sources.push(MaskingPolicySourceColumn {
                        tbl_info: existing_row.tbl_info.clone(),
                        col_info: col_info.clone(),
                    });
                }
            }
        };
        for (target, expr) in assignments {
            if matches!(expr, Expression::Column(col) if col.unique_id == *target) {
                continue;
            }
            for col in extract_columns(expr) {
                append_source(&col);
            }
            for cor in extract_cor_columns(expr) {
                append_source(&cor.column);
            }
        }
        self.check_masking_policy_restrict_on_sources(
            &sources,
            MaskingPolicyRestrictOps::OP_UPDATE_SELECT,
            &mut HashSet::new(),
        )
    }

    /// Go `PlanBuilder.checkMaskingPolicyRestrictOnSources`: rejects the
    /// operation if the session reads any of the source columns masked under
    /// a policy that restricts it.
    fn check_masking_policy_restrict_on_sources(
        &self,
        sources: &[MaskingPolicySourceColumn],
        op: MaskingPolicyRestrictOps,
        checked: &mut HashSet<i64>,
    ) -> Result<(), PlanError> {
        for source in sources {
            let (table_id, column_id, column_name) = {
                let col = source.col_info.read();
                (source.tbl_info.read().id, col.id, col.name.original().to_owned())
            };
            let Some(policy) = self
                .source
                .masking_policy_by_table_column(table_id, column_id)
                .map_err(PlanError::from)?
            else {
                continue;
            };
            if policy.status != tidb_model::MaskingPolicyStatus::ENABLE
                || !policy.restrict_ops.intersects(op)
                || checked.contains(&policy.id)
            {
                continue;
            }
            if !self.can_current_session_read_unmasked_column(&policy, &source.tbl_info, &source.col_info)? {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_ACCESS_DENIED_TO_MASKED_COLUMN
                        .gen_with_stack_by_args(&[column_name.into()]),
                ));
            }
            self.ctx.record_masking_policy_check(policy.id, table_id, column_id, op);
            checked.insert(policy.id);
        }
        Ok(())
    }

    /// Go `canCurrentSessionReadUnmaskedColumn`.
    pub(crate) fn can_current_session_read_unmasked_column(
        &self,
        policy: &tidb_model::MaskingPolicyInfo,
        tbl_info: &tidb_model::GoShared<tidb_model::TableInfo>,
        col_info: &tidb_model::GoShared<tidb_model::ColumnInfo>,
    ) -> Result<bool, PlanError> {
        can_current_session_read_unmasked_column(
            self.ctx,
            self.column_ids,
            self.time_zone.clone(),
            policy,
            tbl_info,
            col_info,
        )
    }

    /// Go `PlanBuilder.extractMaskingPolicySourceColumns`: the table columns
    /// read by an output column of `plan` or, when `stored` is set, by that
    /// expression over `plan`. For `stored`, a column a masking projection has
    /// already masked is not a source: the expression receives its masked
    /// value.
    pub(crate) fn extract_masking_policy_source_columns(
        &self,
        plan: &LogicalPlan,
        output_col_idx: usize,
        stored: Option<&Expression>,
    ) -> Vec<MaskingPolicySourceColumn> {
        let mut walker = SourceWalker {
            masking_source_plans: &self.masking_source_plans,
            masking_outer_plans: &self.masking_outer_plans,
            stored: stored.is_some(),
            sources: Vec::new(),
            seen: HashSet::new(),
            visited: HashSet::new(),
            apply_outers: Vec::new(),
        };
        match stored {
            Some(expr) => walker.walk_expression(plan, expr),
            None => walker.walk_by_index(plan, output_col_idx),
        }
        walker.sources
    }
}

/// Go `insertPlan.TableSchema` with `insertPlan.Table.Meta()`: the columns of
/// the existing row that ON DUPLICATE KEY UPDATE reads, by their unique ids
/// in the assignments' schema. A temporary table has none.
pub(crate) struct InsertTargetColumns {
    pub(crate) tbl_info: tidb_model::GoShared<tidb_model::TableInfo>,
    pub(crate) columns: Vec<(i64, tidb_model::GoShared<tidb_model::ColumnInfo>)>,
}

/// A value a rewrite keeps in observable state (Go `checkMaskingStateWrite`'s
/// `stored`), by the columns it reads.
#[derive(Debug)]
pub(crate) struct PendingStateWrite {
    columns: Vec<Column>,
    /// The outer query's columns, read through correlated columns: they are
    /// checked against the enclosing block's plan, which reads them.
    correlated: Vec<Column>,
    shape: &'static str,
}

impl PendingStateWrite {
    /// `None` when `stored` reads no column, which Go does not check.
    pub(crate) fn of(stored: &Expression, shape: &'static str) -> Option<Self> {
        let columns = extract_columns(stored);
        let correlated: Vec<Column> = extract_cor_columns(stored).into_iter().map(|cor| cor.column).collect();
        (!columns.is_empty() || !correlated.is_empty()).then_some(Self {
            columns,
            correlated,
            shape,
        })
    }
}

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `PlanBuilder.checkMaskingPolicyStateWrite` for the values the
    /// rewrites over `plan` recorded: "rejects an expression that keeps the
    /// value of stored in observable state, such as session state or shared
    /// sequence state, when stored reads a column that is masked for the
    /// current session. Masking applies to the statement result only, so a
    /// later statement could read the original value back from that state.
    /// In ON DUPLICATE KEY UPDATE, the columns of insertPlan's table are read
    /// from the existing row rather than from p."
    ///
    /// Go checks each value while rewriting it, against the plan being
    /// rewritten; the Rust rewriter has no plan, so the values are checked
    /// once the plan they were rewritten over is complete, before the block's
    /// masking projection is built and before a subquery is evaluated.
    /// Columns of an outer query are left for the enclosing block.
    pub(crate) fn check_masking_state_writes(
        &mut self,
        plan: &LogicalPlan,
        insert_target: Option<&InsertTargetColumns>,
    ) -> Result<(), PlanError> {
        let pending = std::mem::take(&mut *self.pending_state_writes.borrow_mut());
        if pending.is_empty() || self.ctx.in_restricted_sql() {
            return Ok(());
        }
        let enabled = self.masking_enabled(&[plan])?;
        let mut deferred = Vec::new();
        for write in pending {
            let mut sources = if enabled {
                self.extract_stored_source_columns(plan, &write.columns)
            } else {
                Vec::new()
            };
            if let Some(target) = insert_target {
                for col in &write.columns {
                    if let Some((_, col_info)) = target.columns.iter().find(|(id, _)| *id == col.unique_id) {
                        sources.push(MaskingPolicySourceColumn {
                            tbl_info: target.tbl_info.clone(),
                            col_info: col_info.clone(),
                        });
                    }
                }
            }
            for source in &sources {
                let (table_id, column_id) = (source.tbl_info.read().id, source.col_info.read().id);
                let Some(policy) = self
                    .source
                    .masking_policy_by_table_column(table_id, column_id)
                    .map_err(PlanError::from)?
                else {
                    continue;
                };
                if policy.status != tidb_model::MaskingPolicyStatus::ENABLE {
                    continue;
                }
                if !self.can_current_session_read_unmasked_column(&policy, &source.tbl_info, &source.col_info)? {
                    return Err(crate::masking_policy_projection::MaskingError::NotPreserved(write.shape).into_plan_error());
                }
            }
            if !write.correlated.is_empty() {
                deferred.push(PendingStateWrite {
                    columns: write.correlated,
                    correlated: Vec::new(),
                    shape: write.shape,
                });
            }
        }
        self.pending_state_writes.borrow_mut().extend(deferred);
        Ok(())
    }

    /// Go `extractMaskingPolicySourceColumns(p, -1, stored)` over the
    /// columns `stored` reads.
    fn extract_stored_source_columns(&self, plan: &LogicalPlan, columns: &[Column]) -> Vec<MaskingPolicySourceColumn> {
        let mut walker = SourceWalker {
            masking_source_plans: &self.masking_source_plans,
            masking_outer_plans: &self.masking_outer_plans,
            stored: true,
            sources: Vec::new(),
            seen: HashSet::new(),
            visited: HashSet::new(),
            apply_outers: Vec::new(),
        };
        for column in columns {
            walker.walk_by_column(plan, column);
        }
        walker.sources
    }
}

struct SourceWalker<'w> {
    masking_source_plans: &'w HashSet<i32>,
    /// Go `b.maskingOuterPlans`.
    masking_outer_plans: &'w [Option<LogicalPlan>],
    stored: bool,
    sources: Vec<MaskingPolicySourceColumn>,
    seen: HashSet<(i64, i64)>,
    visited: HashSet<(i32, usize)>,
    /// Go `applyOuters`: the outer children of the Apply operators whose
    /// inner side is being walked, the sources of its correlated columns.
    apply_outers: Vec<LogicalPlan>,
}

impl SourceWalker<'_> {
    fn append_source(&mut self, ds: &tidb_planner_core_operator_logicalop::data_source::DataSource, col: &Column) {
        let Some(tbl_info) = &ds.table_info else {
            return;
        };
        let (table_id, col_info) = {
            let info = tbl_info.read();
            if info.temp_table_type != tidb_model::TempTableType::NONE {
                return;
            }
            (info.id, tidb_model::column::find_column_info_by_id(&info.columns, col.id))
        };
        let Some(col_info) = col_info else {
            return;
        };
        let column_id = {
            let info = col_info.read();
            if info.state != tidb_model::SchemaState::PUBLIC {
                return;
            }
            info.id
        };
        if self.seen.insert((table_id, column_id)) {
            self.sources.push(MaskingPolicySourceColumn {
                tbl_info: tbl_info.clone(),
                col_info,
            });
        }
    }

    fn walk_expression(&mut self, plan: &LogicalPlan, expr: &Expression) {
        for col in extract_columns(expr) {
            self.walk_by_column(plan, &col);
        }
        for cor in extract_cor_columns(expr) {
            for outer in self.masking_outer_plans.iter().flatten() {
                self.walk_by_column(outer, &cor.column);
            }
            for idx in (0..self.apply_outers.len()).rev() {
                let outer = self.apply_outers[idx].clone();
                self.walk_by_column(&outer, &cor.column);
            }
        }
    }

    fn walk_child(&mut self, plan: &LogicalPlan, child_idx: usize, walk: impl FnOnce(&mut Self, &LogicalPlan)) {
        let pushed = matches!(plan, LogicalPlan::Apply(_)) && child_idx == 1;
        if pushed {
            self.apply_outers.push(plan.children()[0].clone());
        }
        walk(self, &plan.children()[child_idx]);
        if pushed {
            self.apply_outers.pop();
        }
    }

    fn walk_by_index(&mut self, plan: &LogicalPlan, col_idx: usize) {
        let schema = plan.schema_or_empty();
        if col_idx >= schema.len() || !self.visited.insert((plan_id(plan), col_idx)) {
            return;
        }
        if self.masking_source_plans.contains(&plan_id(plan)) {
            // A masking projection: its source plan is its child, by position.
            if self.stored {
                if let LogicalPlan::Projection(proj) = plan {
                    if !matches!(proj.exprs.get(col_idx), Some(Expression::Column(_))) {
                        return;
                    }
                }
            }
            if let Some(child) = plan.children().first() {
                self.walk_by_index(child, col_idx);
            }
            return;
        }
        if let Some(inputs) = masking_scalar_join_inputs(plan, col_idx) {
            for input in &inputs {
                self.walk_expression(plan, input);
            }
            return;
        }
        match plan {
            LogicalPlan::DataSource(ds) => {
                self.append_source(ds, &schema.columns[col_idx]);
                return;
            }
            LogicalPlan::Projection(proj) if col_idx < proj.exprs.len() && !plan.children().is_empty() => {
                let expr = proj.exprs[col_idx].clone();
                self.walk_expression(&plan.children()[0], &expr);
                return;
            }
            LogicalPlan::Aggregation(aggregation) => {
                if let Some(agg) = aggregation.agg_funcs.get(col_idx) {
                    for arg in agg.base.args.clone() {
                        self.walk_expression(&plan.children()[0], &arg);
                    }
                }
                return;
            }
            LogicalPlan::Window(window) => {
                let child = &plan.children()[0];
                let child_len = child.schema_or_empty().len();
                if col_idx >= child_len {
                    if let Some(desc) = window.window_func_descs.get(col_idx - child_len) {
                        for arg in desc.base.args.clone() {
                            self.walk_expression(child, &arg);
                        }
                    }
                    return;
                }
            }
            LogicalPlan::UnionAll(_) => {
                for child in plan.children() {
                    self.walk_by_index(child, col_idx);
                }
                return;
            }
            LogicalPlan::CTE(cte) => {
                if let Some(class) = &cte.cte {
                    let (seed, recursive) = {
                        let guard = class.read().unwrap_or_else(std::sync::PoisonError::into_inner);
                        (guard.seed_part_logical_plan.clone(), guard.recursive_part_logical_plan.clone())
                    };
                    for part in [seed, recursive].into_iter().flatten() {
                        self.walk_by_index(&part, col_idx);
                    }
                }
                return;
            }
            _ => {}
        }
        let output_col = schema.columns[col_idx].clone();
        for child_idx in 0..plan.children().len() {
            let child_col_idx = plan.children()[child_idx].schema_or_empty().column_index(&output_col);
            if child_col_idx >= 0 {
                self.walk_child(plan, child_idx, |walker, child| walker.walk_by_index(child, child_col_idx as usize));
            }
        }
    }

    fn walk_by_column(&mut self, plan: &LogicalPlan, col: &Column) {
        let col_idx = plan.schema_or_empty().column_index(col);
        if col_idx >= 0 {
            self.walk_by_index(plan, col_idx as usize);
            return;
        }
        for child_idx in 0..plan.children().len() {
            self.walk_child(plan, child_idx, |walker, child| walker.walk_by_column(child, col));
        }
    }
}
