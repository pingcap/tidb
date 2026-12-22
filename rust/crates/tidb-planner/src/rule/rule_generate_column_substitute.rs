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

//! Go `pkg/planner/core/rule_generate_column_substitute.go`.

use tidb_datatype::EvalType;
use tidb_expr::column::Column;
use tidb_expr::expr_util::predicates::maybe_over_optimized_4_plan_cache;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_expr::simple_expr::extract_columns;

use tidb_planner_core_operator_logicalop::plan_context::{LogicalOptRule, RuleContext};
use tidb_planner_core_operator_logicalop::{LogicalPlan};
use tidb_planner_core_base::{PlanError};

/// Go `GcSubstituter`.
pub struct GcSubstituter;

pub(crate) type Candidate = (Expression, Column);

/// Go `collectGenerateColumn`: every indexed virtual generated column under
/// `plan` (CTEs and TiFlash-preferring sources excepted) with its expression.
pub(crate) fn collect_generate_column(
    plan: &LogicalPlan,
    candidates: &mut Vec<Candidate>,
    enable_unsafe_substitute: bool,
) {
    if matches!(plan, LogicalPlan::CTE(_)) {
        return;
    }
    for child in plan.base().children() {
        collect_generate_column(child, candidates, enable_unsafe_substitute);
    }
    let LogicalPlan::DataSource(source) = plan else {
        return;
    };
    if source.prefer_store_type & tidb_planner_core_operator_logicalop::data_source::PREFER_TIFLASH != 0 {
        return;
    }
    let Some(schema) = source.base.base.schema() else {
        return;
    };
    for path in &source.all_possible_access_paths {
        let Some(index) = path.index_info() else {
            continue;
        };
        for part in index.read().columns.iter_deref() {
            let Some(column) = schema.columns.get(part.read().offset as usize) else {
                continue;
            };
            let Some(generated) = column.virtual_expr.as_deref() else {
                continue;
            };
            let (Some(column_type), Some(generated_type)) =
                (column.ret_type.as_deref(), generated.static_type())
            else {
                continue;
            };
            if !column_type.partial_equal(generated_type, enable_unsafe_substitute)
                || extract_columns(generated).is_empty()
            {
                continue;
            }
            add_generate_column(candidates, generated, column);
        }
    }
}

/// Go `addGenerateColumn` (dbbbaf900ca): records `column` as the
/// substitution target for its virtual expression. Several expression
/// indexes on one table may repeat the same expression, and DDL creates a
/// separate hidden generated column per index. Those columns are
/// interchangeable as substitution targets, so only one of them is kept:
/// the one with the smallest UniqueID, i.e. the one declared earliest on the
/// table, so the choice is stable across plan builds.
fn add_generate_column(candidates: &mut Vec<Candidate>, generated: &Expression, column: &Column) {
    if let Some(position) = candidates.iter().position(|(_, existing)| existing.equal_by_expr_and_id_column(column)) {
        if candidates[position].1.unique_id <= column.unique_id {
            return;
        }
        candidates.remove(position);
    }
    candidates.push((generated.clone(), column.clone()));
}

fn try_substitute(
    expression: &mut Expression,
    desired_type: EvalType,
    schema: &Schema,
    candidates: &[Candidate],
    context: &RuleContext<'_>,
) -> bool {
    for (candidate, column) in candidates {
        if expression.equal(candidate)
            && candidate
                .static_type()
                .is_some_and(|field_type| field_type.eval_type() == desired_type)
            && schema.column_index(column) >= 0
        {
            if maybe_over_optimized_4_plan_cache(
                context.use_plan_cache,
                std::slice::from_ref(expression),
            ) {
                if let Some(marker) = context.plan_cache_marker {
                    marker.set_skip_plan_cache(
                        "generated column substitution with mutable constants can affect index selection",
                    );
                }
            }
            *expression = Expression::Column(column.clone());
            return true;
        }
    }
    false
}

fn substitute_condition(
    condition: &mut Expression,
    schema: &Schema,
    candidates: &[Candidate],
    context: &RuleContext<'_>,
) -> bool {
    let Expression::ScalarFunction(function) = condition else {
        return false;
    };
    let mut changed = false;
    match function.func_name.lowercase() {
        "eq" | "lt" | "le" | "gt" | "ge" if function.args.len() == 2 => {
            let left_type = function.args[0].static_type().map(|ty| ty.eval_type());
            let right_type = function.args[1].static_type().map(|ty| ty.eval_type());
            if let Some(left_type) = left_type {
                changed |= try_substitute(
                    &mut function.args[1],
                    left_type,
                    schema,
                    candidates,
                    context,
                );
            }
            if let Some(right_type) = right_type {
                changed |= try_substitute(
                    &mut function.args[0],
                    right_type,
                    schema,
                    candidates,
                    context,
                );
            }
        }
        "in" if function.args.len() >= 2 => {
            let right_type = function.args[1].static_type().map(|ty| ty.eval_type());
            if let Some(right_type) = right_type {
                let same_type = function.args[1..].iter().all(|argument| {
                    argument
                        .static_type()
                        .is_some_and(|field_type| field_type.eval_type() == right_type)
                });
                if same_type {
                    changed |= try_substitute(
                        &mut function.args[0],
                        right_type,
                        schema,
                        candidates,
                        context,
                    );
                }
            }
        }
        "like" if function.args.len() >= 2 => {
            if let Some(right_type) = function.args[1].static_type().map(|ty| ty.eval_type()) {
                changed |= try_substitute(
                    &mut function.args[0],
                    right_type,
                    schema,
                    candidates,
                    context,
                );
            }
        }
        "or" | "and" if function.args.len() == 2 => {
            changed |= substitute_condition(&mut function.args[0], schema, candidates, context);
            changed |= substitute_condition(&mut function.args[1], schema, candidates, context);
        }
        "not" if function.args.len() == 1 => {
            changed |= substitute_condition(&mut function.args[0], schema, candidates, context);
        }
        _ => {}
    }
    if changed {
        function.invalidate_cached_arguments();
    }
    changed
}

fn substitute_plan(plan: &mut LogicalPlan, candidates: &[Candidate], context: &RuleContext<'_>) {
    match plan {
        LogicalPlan::Selection(selection) => {
            // Go passes `x.Schema()`, whose base body indexes `children[0]`
            // (`base_logical_plan.go:102`).
            let schema = selection.base.children()[0]
                .schema()
                .cloned()
                .unwrap_or_default();
            for condition in &mut selection.conditions {
                substitute_condition(condition, &schema, candidates, context);
            }
        }
        LogicalPlan::Projection(projection) => {
            // Go indexes the CHILD schema explicitly
            // (`x.Children()[0].Schema()`, rule body line 188) — not the
            // projection's own output schema.
            let schema = projection.base.children()[0]
                .schema()
                .cloned()
                .unwrap_or_default();
            for expression in &mut projection.exprs {
                if let Some(eval_type) = expression.static_type().map(|ty| ty.eval_type()) {
                    try_substitute(expression, eval_type, &schema, candidates, context);
                }
            }
        }
        LogicalPlan::Sort(sort) => {
            // Go passes `x.Schema()`, whose base body indexes `children[0]`.
            let schema = sort.base.children()[0]
                .schema()
                .cloned()
                .unwrap_or_default();
            for item in &mut sort.by_items {
                if let Some(eval_type) = item.expr.static_type().map(|ty| ty.eval_type()) {
                    try_substitute(&mut item.expr, eval_type, &schema, candidates, context);
                }
            }
        }
        LogicalPlan::Aggregation(aggregation) => {
            // Go passes `x.Schema()` — the aggregation's OWN producer schema;
            // children are never touched here.
            let schema = aggregation.base.base.schema().cloned().unwrap_or_default();
            for function in &mut aggregation.agg_funcs {
                for argument in &mut function.base.args {
                    if let Some(eval_type) = argument.static_type().map(|ty| ty.eval_type()) {
                        try_substitute(argument, eval_type, &schema, candidates, context);
                    }
                }
            }
            for item in &mut aggregation.group_by_items {
                if let Some(eval_type) = item.static_type().map(|ty| ty.eval_type()) {
                    try_substitute(item, eval_type, &schema, candidates, context);
                }
            }
        }
        _ => {}
    }
    for child in plan.base_mut().children_mut() {
        substitute_plan(child, candidates, context);
    }
}

impl LogicalOptRule for GcSubstituter {
    fn optimize(
        &self,
        context: &RuleContext<'_>,
        mut plan: LogicalPlan,
    ) -> Result<(LogicalPlan, bool), (LogicalPlan, PlanError)> {
        let mut candidates = Vec::new();
        collect_generate_column(&plan, &mut candidates, context.enable_unsafe_substitute);
        if !candidates.is_empty() {
            substitute_plan(&mut plan, &candidates, context);
        }
        // Pinned Go never changes `planChanged` from false.
        Ok((plan, false))
    }

    fn name(&self) -> &'static str {
        "generate_column_substitute"
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{catch_unwind, AssertUnwindSafe};

    use tidb_datatype::{FieldType, FieldTypeCode};
    use tidb_expr::column::Column;
    use tidb_expr::schema::Schema;

    use tidb_planner_core_operator_logicalop::aggregation::LogicalAggregation;
    use tidb_planner_core_operator_logicalop::projection::LogicalProjection;
    use crate::rule::rule_tests::test_context;
    use tidb_planner_core_operator_logicalop::selection::LogicalSelection;
    use tidb_planner_core_operator_logicalop::sort::LogicalSort;
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalPlan};
    use tidb_planner_core_base::PlanIdAllocator;

    use super::*;

    fn schema_of(unique_id: i64) -> Schema {
        Schema::new(vec![Column::new(
            unique_id,
            FieldType::new(FieldTypeCode::LongLong),
        )])
    }

    #[test]
    fn a_childless_selection_panics_when_substituting_like_go() {
        let allocator = PlanIdAllocator::default();
        let ctx = test_context(&allocator);
        let mut plan = LogicalPlan::Selection(Box::new(LogicalSelection::new(
            BaseLogicalPlan::with_id(1, LogicalSelection::TYPE, 0),
            Vec::new(),
        )));
        // Go passes `x.Schema()`, whose base body indexes `children[0]`.
        assert!(catch_unwind(AssertUnwindSafe(|| {
            substitute_plan(&mut plan, &[], &ctx)
        }))
        .is_err());
    }

    #[test]
    fn a_childless_projection_panics_when_substituting_like_go() {
        let allocator = PlanIdAllocator::default();
        let ctx = test_context(&allocator);
        let mut plan = LogicalPlan::Projection(Box::new(LogicalProjection::new(
            BaseLogicalPlan::with_id(1, LogicalProjection::TYPE, 0),
            Vec::new(),
        )));
        // Go indexes `x.Children()[0].Schema()` explicitly.
        assert!(catch_unwind(AssertUnwindSafe(|| {
            substitute_plan(&mut plan, &[], &ctx)
        }))
        .is_err());
    }

    #[test]
    fn a_childless_sort_panics_when_substituting_like_go() {
        let allocator = PlanIdAllocator::default();
        let ctx = test_context(&allocator);
        let mut plan = LogicalPlan::Sort(Box::new(LogicalSort::new(
            BaseLogicalPlan::with_id(1, LogicalSort::TYPE, 0),
            Vec::new(),
        )));
        assert!(catch_unwind(AssertUnwindSafe(|| {
            substitute_plan(&mut plan, &[], &ctx)
        }))
        .is_err());
    }

    #[test]
    fn an_aggregation_substitutes_against_its_own_schema_without_touching_children_like_go() {
        let allocator = PlanIdAllocator::default();
        let ctx = test_context(&allocator);
        let mut base = BaseLogicalPlan::with_id(1, LogicalAggregation::TYPE, 0);
        base.base.set_schema(Some(schema_of(9)));
        let mut plan =
            LogicalPlan::Aggregation(Box::new(LogicalAggregation::new(base, Vec::new(), Vec::new())));
        // Go reads the aggregation's OWN producer schema here; a childless
        // aggregation substitutes without panicking.
        substitute_plan(&mut plan, &[], &ctx);
    }
}
