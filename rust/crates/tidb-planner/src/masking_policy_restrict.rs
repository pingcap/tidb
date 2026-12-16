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

use std::collections::HashSet;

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
        target_column_id: Option<i64>,
        expr: &Expression,
    ) -> Result<(), PlanError> {
        if let (Expression::Column(col), Some(target)) = (expr, target_column_id) {
            if col.id == target {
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
            checked.insert(policy.id);
        }
        Ok(())
    }

    /// Go `canCurrentSessionReadUnmaskedColumn`: the policy, its
    /// session-stable deferred constants evaluated, leaves the column itself.
    pub(crate) fn can_current_session_read_unmasked_column(
        &self,
        policy: &tidb_model::MaskingPolicyInfo,
        tbl_info: &tidb_model::GoShared<tidb_model::TableInfo>,
        col_info: &tidb_model::GoShared<tidb_model::ColumnInfo>,
    ) -> Result<bool, PlanError> {
        let (mut expr, placeholder) = self.get_masking_policy_expr(policy, tbl_info, col_info)?;
        self.fold_masking_policy_session_constants(&mut expr)?;
        Ok(matches!(&expr, Expression::Column(column) if column.unique_id == placeholder.unique_id))
    }

    /// Go `foldMaskingPolicySessionConstants`: evaluates the deferred
    /// constants whose functions are session-stable, then folds.
    fn fold_masking_policy_session_constants(&self, expr: &mut Expression) -> Result<(), PlanError> {
        match expr {
            Expression::Constant(constant) => {
                if let Some(deferred) = constant
                    .deferred_expr
                    .as_deref()
                    .filter(|deferred| crate::masking_policy_expr_cache::is_masking_policy_expr_cacheable(deferred))
                {
                    let mut empty = tidb_chunk::chunk::Chunk::new_empty_chunk(&[]);
                    empty.set_num_virtual_rows(1);
                    let value = deferred.eval(self.ctx, empty.get_row(0)).map_err(PlanError::eval)?;
                    let ret_type = constant.ret_type.clone().expect("a deferred constant is typed");
                    *expr = Expression::Constant(tidb_expr::constant::Constant::new(value, ret_type.into_inner()));
                }
            }
            Expression::ScalarFunction(function) => {
                for arg in &mut function.args {
                    self.fold_masking_policy_session_constants(arg)?;
                }
                function.clean_hash_code();
                tidb_expr::fold_constant_in_mode(expr, self.ctx, tidb_expr::ConstantFoldMode::Normal);
            }
            _ => {}
        }
        Ok(())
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

struct SourceWalker<'w> {
    masking_source_plans: &'w HashSet<i32>,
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
