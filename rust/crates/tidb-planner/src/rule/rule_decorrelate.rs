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

//! Go `pkg/planner/core/rule_decorrelate.go`, Go rule #5
//! (`DecorrelateSolver`).
//!
//! The rule walks the logical tree top-down and rewrites a `LogicalApply` into
//! a `LogicalJoin` once the operators that carry its correlated columns are
//! lifted out of the inner plan.

use std::collections::BTreeSet;

use tidb_expression_aggregation::names as agg_names;
use tidb_expression_aggregation::AggFuncDesc;
use tidb_datatype::{Datum, FieldType, FieldTypeCode, FieldTypeFlags, SharedFieldType};
use tidb_expr::column::{column_2_exprs, Column};
use tidb_expr::constant::Constant;
use tidb_expr::expr_util::substitute::{column_substitute, SubstituteOptions};
use tidb_expr::expression::Expression;
use tidb_expr::schema::{merge_schema, Schema};
use tidb_expr::simple_expr::{compose_cnf_condition, extract_columns, extract_cor_columns};
use tidb_exprctx::NoColumns;

use tidb_planner_core_base::LogicalJoinType;

use tidb_planner_core_operator_logicalop::aggregation::LogicalAggregation;
use tidb_planner_core_operator_logicalop::apply::LogicalApply;
use tidb_planner_core_operator_logicalop::projection::LogicalProjection;
use tidb_planner_core_operator_logicalop::plan_context::{LogicalOptRule, RuleContext};
use tidb_planner_core_operator_logicalop::selection::LogicalSelection;
use tidb_planner_core_operator_logicalop::BaseLogicalPlan;
use tidb_planner_core_operator_logicalop::{LogicalPlan};
use tidb_planner_core_base::{PlanError};
use tidb_planner_util::null_misc::reset_not_null_flag;

use crate::expression_rewriter::extract_cor_columns_by_schema_4_logical_plan;
use crate::plan_builder::from::find_join_full_schema;

/// What an aggregation whose correlated equalities became join keys
/// ([`DecorrelateSolver::pull_up_equal_conditions`]) still owes the outer rows
/// no group matches.
struct UnmatchedGroups {
    /// Go `defaultValueMap`: the aggregation's outputs that are not NULL over an
    /// empty input, with that value.
    default_values: Vec<(Column, Constant)>,
    /// The conditions the join carried before (typically HAVING). On the join
    /// they could not tell an empty group, which takes the default values, from
    /// one they filter out, which takes NULL; the projection above the join
    /// applies them instead.
    having_conds: Vec<Expression>,
}

/// Go `DecorrelateSolver`.
pub struct DecorrelateSolver;

impl DecorrelateSolver {
    /// Go `(*DecorrelateSolver).optimize` (`rule_decorrelate.go:253`).
    fn optimize(
        ctx: &RuleContext<'_>,
        plan: LogicalPlan,
        group_by_column: &mut BTreeSet<i64>,
    ) -> Result<LogicalPlan, PlanError> {
        if let LogicalPlan::Aggregation(aggregation) = &plan {
            for item in &aggregation.group_by_items {
                for column in extract_columns(item) {
                    group_by_column.insert(column.unique_id);
                }
            }
        }

        let mut plan = plan;
        if let Some(pruned) = Self::prune_redundant_apply(ctx, &mut plan, group_by_column) {
            return Ok(pruned);
        }
        match plan {
            LogicalPlan::Apply(apply) => Self::optimize_apply(ctx, apply, group_by_column),
            plan => Self::optimize_children(ctx, plan, group_by_column),
        }
    }

    /// Go `pruneRedundantApply` (`rule_decorrelate.go:143`): a Selection
    /// whose conditions simplify to TRUE over a LEFT OUTER (SEMI) Apply needs
    /// neither -- `WHERE 1 = 1 OR EXISTS(...)` reads only the outer side. The
    /// Selection and the whole chain of directly stacked Applies give way to
    /// the bottom outer child, unless an enclosing GROUP BY reads a column the
    /// Applies produced. It runs before the NO_DECORRELATE check, as in Go.
    fn prune_redundant_apply(
        ctx: &RuleContext<'_>,
        plan: &mut LogicalPlan,
        group_by_column: &BTreeSet<i64>,
    ) -> Option<LogicalPlan> {
        let LogicalPlan::Selection(selection) = &*plan else {
            return None;
        };
        let Some(LogicalPlan::Apply(apply)) = plan.children().first() else {
            return None;
        };
        if !matches!(
            apply.join.join_type,
            LogicalJoinType::LeftOuter | LogicalJoinType::LeftOuterSemi
        ) || apply.is_lateral
        {
            return None;
        }
        let simplified = tidb_planner_core_operator_logicalop::plan_context::apply_predicate_simplification(
            ctx,
            selection.conditions.clone(),
            true,
            None,
        );
        let true_selection = match simplified.as_slice() {
            [] => true,
            [only] => tidb_planner_core_rule::rule_predicate_simplification::is_true_predicate(ctx, only),
            _ => false,
        };
        if !true_selection {
            return None;
        }
        let top_apply = &plan.children()[0];
        let mut bottom = top_apply;
        while let LogicalPlan::Apply(_) = bottom {
            let child = &bottom.children()[0];
            if let LogicalPlan::Apply(next) = child {
                // Avoid pruning when the left-child chain contains a
                // filtering Apply. E.g., for `WHERE a IN (subq1) AND (b IN
                // (subq2) OR TRUE)`, the chain is: Selection(true) ->
                // Apply(LeftOuterSemiJoin) -> Apply(SemiJoin).
                if !matches!(
                    next.join.join_type,
                    LogicalJoinType::LeftOuter | LogicalJoinType::LeftOuterSemi
                ) {
                    return None;
                }
                // The IsLateral guard above only covers the topmost Apply,
                // but this walk drops every Apply it passes. A LATERAL Apply
                // nested below a prunable one may still return several rows
                // per outer row, so pruning the chain would lose them.
                if next.is_lateral {
                    return None;
                }
            }
            bottom = child;
        }
        if let (Some(apply_schema), Some(child_schema)) = (top_apply.schema(), bottom.schema()) {
            let contains = |schema: &Schema, id: i64| {
                schema.columns.iter().any(|column| column.unique_id == id)
            };
            if group_by_column
                .iter()
                .any(|&id| contains(apply_schema, id) && !contains(child_schema, id))
            {
                return None;
            }
        }
        let mut node = plan.base_mut().take_children().swap_remove(0);
        while let LogicalPlan::Apply(_) = node {
            node = node.base_mut().take_children().swap_remove(0);
        }
        Some(node)
    }

    /// The `LogicalApply` arm of Go's `optimize`: an uncorrelated apply is its
    /// join; otherwise the inner plan's top operator is lifted out where that
    /// keeps the result, and the apply optimized again.
    ///
    /// Out of the recursive walker, so that a tree level does not reserve the
    /// stack of every rewrite.
    fn optimize_apply(
        ctx: &RuleContext<'_>,
        mut apply: Box<LogicalApply>,
        group_by_column: &mut BTreeSet<i64>,
    ) -> Result<LogicalPlan, PlanError> {
        let mut children = apply.base_mut().take_children().into_iter();
        let (Some(outer_plan), Some(mut inner_plan)) = (children.next(), children.next()) else {
            return Err(PlanError::internal("an apply has two children"));
        };
        // "Use FullSchema when outer plan is a USING/NATURAL join, so we capture
        // correlated columns that reference the redundant (merged) join columns."
        // Only the correlated columns resolve against it: the apply's rows are
        // the outer plan's own columns.
        let full_schema = if apply.is_lateral {
            find_join_full_schema(&outer_plan).map(|(schema, _)| schema.clone())
        } else {
            None
        };
        let outer_schema = match full_schema {
            Some(schema) => schema,
            None => schema_of(&outer_plan)?.clone(),
        };
        apply.cor_cols = extract_cor_columns_by_schema_4_logical_plan(&mut inner_plan, &outer_schema);
        if apply.cor_cols.is_empty() {
            apply.base_mut().set_children(vec![outer_plan, inner_plan]);
            let mut join = apply.join;
            if ctx.eval_context.enable_alternative_logical_plans() {
                if let Some(signals) = ctx.eval_context.alternative_logical_plan_signals() {
                    signals.decorrelated_apply.store(true, std::sync::atomic::Ordering::Release);
                }
                join.from_decorrelated_apply = true;
            }
            return Self::optimize_children(ctx, LogicalPlan::Join(Box::new(join)), group_by_column);
        }
        let opts = SubstituteOptions::new(ctx.builder);
        let semi_family = matches!(
            apply.join.join_type,
            LogicalJoinType::Semi
                | LogicalJoinType::LeftOuterSemi
                | LogicalJoinType::AntiSemi
                | LogicalJoinType::AntiLeftOuterSemi
        );
        // Each arm either lifts the operator out and returns, or hands the inner
        // plan back for Go's `NoOptimize`.
        let inner_plan = match inner_plan {
            inner_plan if apply.no_decorrelate => inner_plan,
            LogicalPlan::Selection(mut selection) => {
                // "no matter what kind of join is, it's always right."
                let new_conds: Vec<_> = selection
                    .conditions
                    .iter()
                    .map(|condition| condition.decorrelate(Some(&outer_schema)))
                    .collect();
                let inner_plan = only_child(&mut selection.base)?;
                apply.join.attach_on_conds(&new_conds, schema_of(&outer_plan)?, schema_of(&inner_plan)?, &opts);
                return Self::optimize_over(ctx, apply, outer_plan, inner_plan, group_by_column);
            }
            LogicalPlan::MaxOneRow(mut one_row)
                if one_row.base.children().first().is_some_and(LogicalPlan::max_one_row) =>
            {
                let inner_plan = only_child(&mut one_row.base)?;
                return Self::optimize_over(ctx, apply, outer_plan, inner_plan, group_by_column);
            }
            LogicalPlan::Projection(mut proj) => {
                let outer_columns = schema_of(&outer_plan)?;
                let skipped = apply.join.join_type == LogicalJoinType::LeftOuter
                    && skip_decorrelate_projection_for_left_outer_apply(ctx, outer_columns, &proj);
                let proj_schema = proj.base.base.schema().cloned().unwrap_or_default();
                if skipped || apply.join.column_substitute_all(&proj_schema, &proj.exprs, outer_columns, &opts) {
                    LogicalPlan::Projection(proj)
                } else {
                    for expr in &mut proj.exprs {
                        *expr = expr.decorrelate(Some(&outer_schema));
                    }
                    apply.join.decorrelate(&outer_schema);
                    let inner_plan = only_child(&mut proj.base)?;
                    if semi_family {
                        return Self::optimize_over(ctx, apply, outer_plan, inner_plan, group_by_column);
                    }
                    let mut exprs = column_2_exprs(&outer_columns.columns);
                    exprs.append(&mut proj.exprs);
                    proj.exprs = exprs;
                    let apply_schema = merge_schema(Some(outer_columns), inner_plan.schema());
                    let base = &mut apply.base_mut().base;
                    proj.base.base.set_schema(base.schema().cloned());
                    base.set_schema(apply_schema);
                    let np = Self::optimize_over(ctx, apply, outer_plan, inner_plan, group_by_column)?;
                    proj.base.set_children(vec![np]);
                    return Ok(LogicalPlan::Projection(proj));
                }
            }
            LogicalPlan::Limit(mut limit)
                // "If apply is not SemiJoin, the output of it might be expanded
                // even though we are `limit 1`." "If subquery has some filter
                // condition, we will not optimize limit."
                if semi_family
                    && limit.offset == 0
                    && apply.join.left_conditions.is_empty()
                    && apply.join.right_conditions.is_empty()
                    && apply.join.other_conditions.is_empty()
                    && apply.join.equal_conditions.is_empty() =>
            {
                let inner_plan = only_child(&mut limit.base)?;
                return Self::optimize_over(ctx, apply, outer_plan, inner_plan, group_by_column);
            }
            LogicalPlan::Aggregation(mut agg) => {
                let outer_columns = schema_of(&outer_plan)?;
                let agg_child = agg.base.children().first().ok_or_else(|| PlanError::internal("an aggregation has a child"))?;
                if apply.can_pull_up_agg(outer_columns) && agg.can_pull_up(ctx.builder, schema_of(agg_child)?) {
                    let inner_plan = Self::pull_up_aggregation(&mut apply, outer_columns, &mut agg)?;
                    let np = Self::optimize_over(ctx, apply, outer_plan, inner_plan, group_by_column)?;
                    agg.base.set_children(vec![np]);
                    return Ok(LogicalPlan::Aggregation(agg));
                }
                let query_block_offset = agg.base.base.query_block_offset();
                let mut inner_plan = LogicalPlan::Aggregation(agg);
                let Some(unmatched) = Self::pull_up_equal_conditions(&mut apply, outer_columns, &mut inner_plan)? else {
                    apply.base_mut().set_children(vec![outer_plan, inner_plan]);
                    return Self::optimize_children(ctx, LogicalPlan::Apply(apply), group_by_column);
                };
                let outer_len = outer_columns.len();
                apply.base_mut().set_children(vec![outer_plan, inner_plan]);
                let p = if unmatched.default_values.is_empty() {
                    LogicalPlan::Apply(apply)
                } else {
                    Self::project_default_values(ctx, apply, outer_len, unmatched, query_block_offset)?
                };
                return Self::optimize(ctx, p, group_by_column);
            }
            LogicalPlan::Sort(mut sort) => {
                // "Since we only pull up Selection, Projection, Aggregation,
                // MaxOneRow, the top level Sort has no effect on the subquery's
                // result."
                let inner_plan = only_child(&mut sort.base)?;
                return Self::optimize_over(ctx, apply, outer_plan, inner_plan, group_by_column);
            }
            inner_plan => inner_plan,
        };
        apply.base_mut().set_children(vec![outer_plan, inner_plan]);
        Self::optimize_children(ctx, LogicalPlan::Apply(apply), group_by_column)
    }

    /// Go's `apply.SetChildren(outerPlan, innerPlan)` and `s.optimize(ctx, p,
    /// groupByColumn)`, with which every lifted operator ends.
    fn optimize_over(
        ctx: &RuleContext<'_>,
        mut apply: Box<LogicalApply>,
        outer_plan: LogicalPlan,
        inner_plan: LogicalPlan,
        group_by_column: &mut BTreeSet<i64>,
    ) -> Result<LogicalPlan, PlanError> {
        apply.base_mut().set_children(vec![outer_plan, inner_plan]);
        Self::optimize(ctx, LogicalPlan::Apply(apply), group_by_column)
    }

    /// Go `optimize`'s `apply.CanPullUpAgg() && agg.CanPullUp()` case: the whole
    /// aggregation moves above the apply, grouped by the outer plan's key and
    /// carrying its columns through `firstrow`. Answers the aggregation's child,
    /// the apply's new inner plan.
    fn pull_up_aggregation(
        apply: &mut LogicalApply,
        outer_columns: &Schema,
        agg: &mut LogicalAggregation,
    ) -> Result<LogicalPlan, PlanError> {
        let inner_plan = only_child(&mut agg.base)?;
        apply.join.join_type = LogicalJoinType::LeftOuter;
        agg.base.base.set_schema(apply.base().base.schema().cloned());
        agg.group_by_items = column_2_exprs(&outer_columns.pk_or_uk[0]).into();
        let mut new_agg_funcs = Vec::with_capacity(outer_columns.len() + agg.agg_funcs.len());
        let mut outer_cols_in_schema = Vec::with_capacity(outer_columns.len());
        for col in &outer_columns.columns {
            let (first, outer_col) = first_row(col)?;
            new_agg_funcs.push(first);
            outer_cols_in_schema.push(outer_col);
        }
        let mut apply_schema = merge_schema(Some(&Schema::new(outer_cols_in_schema)), inner_plan.schema())
            .ok_or_else(|| PlanError::internal("an aggregation's child has a schema"))?;
        // "Ensure all columns in agg.GroupByItems are in apply schema."
        for col in agg.get_group_by_cols() {
            if !apply_schema.contains(&col) {
                apply_schema.append(std::iter::once(col));
            }
        }
        let end = apply_schema.len();
        reset_not_null_flag(&mut apply_schema, outer_columns.len(), end);
        for func in agg.agg_funcs.iter() {
            let agg_args: Vec<_> = func
                .args()
                .iter()
                .map(|arg| match arg {
                    Expression::Column(col) => match apply_schema.column_index(col) {
                        -1 => arg.clone(),
                        idx => Expression::Column(apply_schema.columns[idx as usize].clone()),
                    },
                    Expression::ScalarFunction(func) => {
                        let mut func = func.clone();
                        if let Some(ret_type) = func.ret_type.as_deref_mut() {
                            ret_type.del_flag(FieldTypeFlags::NOT_NULL);
                        }
                        Expression::ScalarFunction(func)
                    }
                    _ => arg.clone(),
                })
                .collect();
            new_agg_funcs.push(
                AggFuncDesc::new(&NoColumns, func.name(), agg_args, func.has_distinct)
                    .map_err(|error| PlanError::internal(error.to_string()))?,
            );
        }
        agg.agg_funcs = new_agg_funcs.into();
        apply.base_mut().base.set_schema(Some(apply_schema));
        Ok(inner_plan)
    }

    /// Go `optimize`'s other aggregation case: "We can pull up the equal
    /// conditions below the aggregation as the join key of the apply, if only the
    /// equal conditions contain the correlated column of this apply." The inner
    /// side of each becomes a grouping column. `None` leaves the plan as it was.
    fn pull_up_equal_conditions(
        apply: &mut LogicalApply,
        outer_columns: &Schema,
        inner_plan: &mut LogicalPlan,
    ) -> Result<Option<UnmatchedGroups>, PlanError> {
        if apply.join.join_type != LogicalJoinType::LeftOuter {
            return Ok(None);
        }
        let Some(sel) = selection_below_aggregation(inner_plan) else {
            return Ok(None);
        };
        let apply_schema = apply.base().base.schema().cloned().unwrap_or_default();
        let mut eq_cond_with_cor_col = Vec::new();
        let mut remained_expr = Vec::new();
        for cond in &sel.conditions {
            match apply.de_cor_col_from_eq_expr(cond, &apply_schema) {
                Some(Expression::ScalarFunction(function)) => eq_cond_with_cor_col.push(function),
                _ => remained_expr.push(cond.clone()),
            }
        }
        if eq_cond_with_cor_col.is_empty() {
            return Ok(None);
        }
        let original_expr = std::mem::replace(&mut sel.conditions, remained_expr);
        apply.cor_cols = extract_cor_columns_by_schema_4_logical_plan(inner_plan, outer_columns);
        if !apply.cor_cols.is_empty() {
            if let Some(sel) = selection_below_aggregation(inner_plan) {
                sel.conditions = original_expr;
            }
            apply.cor_cols = extract_cor_columns_by_schema_4_logical_plan(inner_plan, outer_columns);
            return Ok(None);
        }
        let LogicalPlan::Aggregation(agg) = inner_plan else {
            return Ok(None);
        };
        // "The default values only describe a *scalar* aggregation, which yields
        // one row over an empty input. An aggregation carrying an explicit GROUP
        // BY yields no row at all for an outer row with no matching group, and the
        // outer join's NULL extension is then the correct answer."
        let default_values = if agg.group_by_items.is_empty() {
            Self::agg_default_value_map(agg)
        } else {
            Vec::new()
        };
        let join = &mut apply.join;
        let mut having_conds = Vec::new();
        if !default_values.is_empty() {
            having_conds.extend(join.equal_conditions.drain(..).map(Expression::ScalarFunction));
            having_conds.extend(join.na_eq_conditions.drain(..).map(Expression::ScalarFunction));
            having_conds.append(&mut join.left_conditions);
            having_conds.append(&mut join.right_conditions);
            having_conds.append(&mut join.other_conditions);
        }
        let mut group_by_cols = Schema::new(agg.get_group_by_cols());
        let mut schema = agg.base.base.schema().cloned().unwrap_or_default();
        for eq_cond in &eq_cond_with_cor_col {
            let Expression::Column(col) = &eq_cond.get_args()[1] else {
                return Err(PlanError::internal("a decorrelated equality's right side is a column"));
            };
            // "If the join key is not in the aggregation's schema, add first row
            // function."
            if !schema.contains(col) {
                let (new_func, carried) = first_row(col)?;
                agg.agg_funcs.push(new_func);
                schema.append(std::iter::once(carried));
            }
            // "If group by cols don't contain the join key, add it into this."
            if !group_by_cols.contains(col) {
                agg.group_by_items.push(Expression::Column(col.clone()));
                group_by_cols.append(std::iter::once(col.clone()));
            }
        }
        join.equal_conditions.extend(eq_cond_with_cor_col);
        agg.base.base.set_schema(Some(schema));
        // "The selection may be useless, check and remove it."
        if let Some(LogicalPlan::Selection(sel)) = agg.base.children_mut().first_mut() {
            if sel.conditions.is_empty() {
                let child = only_child(&mut sel.base)?;
                agg.base.set_children(vec![child]);
            }
        }
        Ok(Some(UnmatchedGroups { default_values, having_conds }))
    }

    /// Go `aggDefaultValueMap`: the aggregation's outputs that are not NULL over
    /// an empty input.
    fn agg_default_value_map(agg: &LogicalAggregation) -> Vec<(Column, Constant)> {
        let columns = agg.base.base.schema().map_or(&[][..], |schema| &schema.columns);
        agg.agg_funcs
            .iter()
            .zip(columns)
            .filter_map(|(func, column)| {
                let value = match func.name() {
                    agg_names::BIT_OR | agg_names::BIT_XOR | agg_names::COUNT => Constant::new_zero(),
                    agg_names::BIT_AND => Constant::new(
                        Datum::UInt(u64::MAX),
                        FieldType::new(FieldTypeCode::LongLong).with_flags(FieldTypeFlags::UNSIGNED),
                    ),
                    _ => return None,
                };
                Some((column.clone(), value))
            })
            .collect()
    }

    /// Go `optimize`'s projections above an apply whose aggregation has default
    /// values: `ifnull(agg, default)`, and with conditions moved off the join a
    /// second one that turns the inner columns NULL where they do not hold.
    fn project_default_values(
        ctx: &RuleContext<'_>,
        apply: Box<LogicalApply>,
        outer_len: usize,
        UnmatchedGroups { default_values, having_conds }: UnmatchedGroups,
        query_block_offset: i32,
    ) -> Result<LogicalPlan, PlanError> {
        let new_function = |name: &str, ret_type: Option<FieldType>, args: Vec<Expression>| {
            ctx.builder
                .new_function(name, ret_type, args)
                .map_err(|error| PlanError::internal(error.to_string()))
        };
        let new_projection = |exprs: Vec<Expression>, schema: Schema, child: LogicalPlan| {
            let base = BaseLogicalPlan::new(ctx.allocator, LogicalProjection::TYPE, query_block_offset);
            let mut proj = LogicalProjection::new(base, exprs);
            proj.base.base.set_schema(Some(schema));
            proj.base.set_children(vec![child]);
            LogicalPlan::Projection(Box::new(proj))
        };
        let schema = apply.base().base.schema().cloned().unwrap_or_default();
        let mut default_exprs = column_2_exprs(&schema.columns);
        let mut default_value_schema = Schema::default();
        let mut default_value_exprs = Vec::with_capacity(default_values.len());
        for (column, value) in default_values {
            let if_null = new_function(
                "ifnull",
                column.ret_type.clone().map(SharedFieldType::into_inner),
                vec![Expression::Column(column.clone()), Expression::Constant(value)],
            )?;
            // Column pruning keeps an aggregation's last output even when
            // nothing above reads it.
            if let Ok(pos) = usize::try_from(schema.column_index(&column)) {
                default_exprs[pos] = if_null.clone();
            }
            default_value_schema.append(std::iter::once(column));
            default_value_exprs.push(if_null);
        }
        if having_conds.is_empty() {
            return Ok(new_projection(default_exprs, schema, LogicalPlan::Apply(apply)));
        }
        // "Materialize HAVING conditions once to avoid evaluating it multiple
        // times when NULL-ifying every inner column."
        let opts = SubstituteOptions::new(ctx.builder);
        let having_items = having_conds
            .iter()
            .map(|cond| column_substitute(cond, &default_value_schema, &default_value_exprs, &opts))
            .collect();
        let having_expr = compose_cnf_condition(having_items)
            .ok_or_else(|| PlanError::internal("the moved conditions are not empty"))?;
        let having_type = having_expr
            .static_type()
            .cloned()
            .unwrap_or_else(|| FieldType::new(FieldTypeCode::LongLong));
        let having_col = Column::new(ctx.column_allocator.alloc(), having_type);
        let mut default_schema = schema.clone();
        default_schema.append(std::iter::once(having_col.clone()));
        default_exprs.push(having_expr);
        let default_proj = new_projection(default_exprs, default_schema, LogicalPlan::Apply(apply));

        let mut exprs = column_2_exprs(&schema.columns);
        for (column, expr) in schema.columns.iter().zip(&mut exprs).skip(outer_len) {
            let mut ret_type = column
                .ret_type
                .clone()
                .map_or_else(|| FieldType::new(FieldTypeCode::LongLong), SharedFieldType::into_inner);
            ret_type.del_flag(FieldTypeFlags::NOT_NULL);
            let null_val = Expression::Constant(Constant::new(Datum::Null, ret_type.clone()));
            *expr = new_function(
                "if",
                Some(ret_type),
                vec![Expression::Column(having_col.clone()), expr.clone(), null_val],
            )?;
        }
        Ok(new_projection(exprs, schema, default_proj))
    }

    /// Go's `NoOptimize` tail: recurse into every child.
    fn optimize_children(
        ctx: &RuleContext<'_>,
        mut plan: LogicalPlan,
        group_by_column: &mut BTreeSet<i64>,
    ) -> Result<LogicalPlan, PlanError> {
        // CTE's logical optimization is independent.
        if matches!(plan, LogicalPlan::CTE(_)) {
            return Ok(plan);
        }
        let children = plan.base_mut().take_children();
        let mut new_children = Vec::with_capacity(children.len());
        for child in children {
            new_children.push(Self::optimize(ctx, child, group_by_column)?);
        }
        plan.set_children(new_children);
        Ok(plan)
    }
}

/// A plan's schema; every operator of a built query has one.
fn schema_of(plan: &LogicalPlan) -> Result<&Schema, PlanError> {
    plan.schema().ok_or_else(|| PlanError::internal("a logical plan has a schema"))
}

/// Takes the child of an operator that is lifted out of the tree.
fn only_child(base: &mut BaseLogicalPlan) -> Result<LogicalPlan, PlanError> {
    base.take_children()
        .pop()
        .ok_or_else(|| PlanError::internal("the lifted operator has no child"))
}

/// The selection right below an aggregation.
fn selection_below_aggregation(plan: &mut LogicalPlan) -> Option<&mut LogicalSelection> {
    let LogicalPlan::Aggregation(agg) = plan else {
        return None;
    };
    match agg.base.children_mut().first_mut() {
        Some(LogicalPlan::Selection(sel)) => Some(sel),
        _ => None,
    }
}

/// `firstrow(col)`, and `col` as its output.
fn first_row(col: &Column) -> Result<(AggFuncDesc, Column), PlanError> {
    let func = AggFuncDesc::new(&NoColumns, agg_names::FIRST_ROW, vec![Expression::Column(col.clone())], false)
        .map_err(|error| PlanError::internal(error.to_string()))?;
    let mut output = col.clone();
    output.ret_type = Some(SharedFieldType::new(func.ret_type().clone()));
    Ok((func, output))
}

/// Go `skipDecorrelateProjectionForLeftOuterApply` (`rule_decorrelate.go:573`):
/// a projection over a left-outer apply must NOT be pulled up when every
/// output is a constant (the outer join would have to produce NULL instead),
/// or when every output reads only the OUTER side (the projection would then
/// be evaluated on unmatched rows and break the left-outer NULL extension).
fn skip_decorrelate_projection_for_left_outer_apply(
    ctx: &RuleContext<'_>,
    outer_schema: &Schema,
    projection: &LogicalProjection,
) -> bool {
    let all_const = !projection.exprs.is_empty()
        && projection
            .exprs
            .iter()
            .all(|expr| extract_cor_columns(expr).is_empty() && extract_columns(expr).is_empty());
    if all_const {
        return true;
    }
    // Go `outerPlan.Schema().ColumnsIndices(cols) != nil`: true when every
    // plain column of the expression is an outer one, vacuously so for an
    // expression with none (a correlated column only, as a lifted
    // `sum(outer.a)` reads), whose value the join cannot null-extend either.
    if projection.exprs.iter().any(|expr| {
        extract_columns(expr)
            .iter()
            .all(|column| outer_schema.contains(column))
    }) {
        return true;
    }
    // Go master d152e4b78d3: "Pulling the projection above the join means it
    // is evaluated on the null-extended rows too, so an expression over inner
    // columns must still produce NULL once those columns are NULL. A
    // non-null-preserving expression such as ifnull(b, 'z') or `b IS NULL`
    // would otherwise turn a non-match into a real value." The expressions
    // are written against the projection's input.
    let inner_schema = projection
        .base
        .children()
        .first()
        .and_then(LogicalPlan::schema)
        .cloned()
        .unwrap_or_default();
    let opts = SubstituteOptions::new(ctx.builder);
    projection.exprs.iter().any(|expr| {
        if tidb_expr::expr_util::extract::extract_column_set(std::slice::from_ref(expr)).is_empty() {
            return false;
        }
        match tidb_expr::expr_util::substitute::evaluate_expr_with_null(
            expr,
            &inner_schema,
            true,
            false,
            &opts,
        ) {
            Ok(Expression::Constant(constant)) => {
                constant.deferred_expr.is_some()
                    || constant.param_marker.is_some()
                    || !constant.value.is_null()
            }
            _ => true,
        }
    })
}

impl LogicalOptRule for DecorrelateSolver {
    #[allow(clippy::result_large_err)]
    fn optimize(
        &self,
        ctx: &RuleContext<'_>,
        plan: LogicalPlan,
    ) -> Result<(LogicalPlan, bool), (LogicalPlan, PlanError)> {
        Self::optimize(ctx, plan, &mut BTreeSet::new())
            .map(|plan| (plan, false))
            .map_err(|error| (LogicalPlan::rule_error_placeholder(), error))
    }

    fn name(&self) -> &'static str {
        "decorrelate"
    }
}
