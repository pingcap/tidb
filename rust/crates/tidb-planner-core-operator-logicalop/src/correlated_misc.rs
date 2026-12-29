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

//! Go `pkg/planner/util/coreusage/correlated_misc.go`: the correlated columns
//! of a logical plan's whole subtree.

use tidb_planner_core_base::PlanTree;
use tidb_expr::expression::{CorrelatedColumn, Expression};
use tidb_expr::schema::Schema;

use crate::LogicalPlan;

/// Go `coreusage.ExtractCorrelatedCols4LogicalPlan(p)`
/// (`correlated_misc.go:38`): every node's own correlated columns, whole
/// subtree, a parent before its children and those from left to right.
#[must_use]
pub fn extract_correlated_cols_4_logical_plan(plan: &LogicalPlan) -> Vec<CorrelatedColumn> {
    let mut result = Vec::new();
    plan.walk_preorder(&mut |node| result.extend(node.extract_correlated_cols()));
    result
}

/// Calls `visitor` with every correlated column of `expression`.
pub fn visit_expression_correlated_columns_mut(
    expression: &mut Expression,
    visitor: &mut impl FnMut(&mut CorrelatedColumn),
) {
    match expression {
        Expression::CorrelatedColumn(column) => visitor(column),
        Expression::ScalarFunction(function) => {
            for argument in &mut function.args {
                visit_expression_correlated_columns_mut(argument, visitor);
            }
        }
        Expression::Constant(constant) => {
            if let Some(expression) = constant.deferred_expr.as_deref_mut() {
                visit_expression_correlated_columns_mut(expression, visitor);
            }
        }
        _ => {}
    }
}

fn visit_logical_correlated_columns_mut(
    plan: &mut LogicalPlan,
    visitor: &mut impl FnMut(&mut CorrelatedColumn),
) {
    fn expressions(values: &mut [Expression], visitor: &mut impl FnMut(&mut CorrelatedColumn)) {
        for expression in values {
            visit_expression_correlated_columns_mut(expression, visitor);
        }
    }

    fn join(
        join: &mut crate::join::LogicalJoin,
        visitor: &mut impl FnMut(&mut CorrelatedColumn),
    ) {
        for function in &mut join.equal_conditions {
            for argument in &mut function.args {
                visit_expression_correlated_columns_mut(argument, visitor);
            }
        }
        expressions(&mut join.left_conditions, visitor);
        expressions(&mut join.right_conditions, visitor);
        expressions(&mut join.other_conditions, visitor);
    }

    match plan {
        LogicalPlan::Selection(op) => expressions(&mut op.conditions, visitor),
        LogicalPlan::Projection(op) => expressions(&mut op.exprs, visitor),
        LogicalPlan::Join(op) => join(op, visitor),
        LogicalPlan::Apply(op) => join(&mut op.join, visitor),
        LogicalPlan::Aggregation(op) => {
            expressions(&mut op.group_by_items, visitor);
            for function in &mut op.agg_funcs {
                expressions(&mut function.base.args, visitor);
                for item in &mut function.order_by_items {
                    visit_expression_correlated_columns_mut(&mut item.expr, visitor);
                }
            }
        }
        LogicalPlan::DataSource(op) => expressions(&mut op.pushed_down_conds, visitor),
        LogicalPlan::Sort(op) => {
            for item in &mut op.by_items {
                visit_expression_correlated_columns_mut(&mut item.expr, visitor);
            }
        }
        LogicalPlan::TopN(op) => {
            for item in &mut op.by_items {
                visit_expression_correlated_columns_mut(&mut item.expr, visitor);
            }
        }
        LogicalPlan::Window(op) => {
            for function in &mut op.window_func_descs {
                expressions(&mut function.base.args, visitor);
            }
            if let Some(frame) = &mut op.frame {
                for bound in [frame.start.as_mut(), frame.end.as_mut()]
                    .into_iter()
                    .flatten()
                {
                    expressions(&mut bound.calc_funcs, visitor);
                }
            }
        }
        LogicalPlan::CTE(op) => {
            if let Some(cte) = &op.cte {
                let mut cte = cte.write().unwrap();
                if let Some(seed) = &mut cte.seed_part_logical_plan {
                    visit_logical_correlated_columns_mut(seed, visitor);
                }
                if let Some(recursive) = &mut cte.recursive_part_logical_plan {
                    visit_logical_correlated_columns_mut(recursive, visitor);
                }
            }
        }
        LogicalPlan::Expand(op) => {
            if let Some(levels) = &mut op.level_exprs {
                for level in levels {
                    expressions(level, visitor);
                }
            }
        }
        _ => {}
    }
    for child in plan.base_mut().children_mut() {
        visit_logical_correlated_columns_mut(child, visitor);
    }
}

/// Go `ExtractCorColumnsBySchema4LogicalPlan(np, outerSchema)`
/// (`correlated_misc.go:57`): which of the inner plan's correlated columns the
/// IMMEDIATE outer plan supplies. A non-empty result is what makes a subquery
/// correlated at this level.
#[must_use]
pub fn extract_cor_columns_by_schema_4_logical_plan(
    plan: &mut LogicalPlan,
    outer_schema: &Schema,
) -> Vec<CorrelatedColumn> {
    extract_cor_columns_by_schema(|visitor| visit_logical_correlated_columns_mut(plan, &mut |column| visitor(column)), outer_schema, false)
}

/// Go `ExtractCorColumnsBySchema(corCols, schema, resolveIndex)`
/// (`correlated_misc.go:64`): the correlated columns `schema` supplies, in its
/// order, each with one new datum cell that every matching occurrence shares.
/// `visit` passes each occurrence to its argument.
pub fn extract_cor_columns_by_schema(
    visit: impl FnOnce(&mut dyn FnMut(&mut CorrelatedColumn)),
    schema: &Schema,
    resolve_index: bool,
) -> Vec<CorrelatedColumn> {
    let mut slots: Vec<Option<CorrelatedColumn>> = vec![None; schema.len()];
    visit(&mut |correlated| {
        let Ok(index) = usize::try_from(schema.column_index(&correlated.column)) else {
            return;
        };
        let slot = slots[index].get_or_insert_with(|| {
            let mut column = schema.columns[index].clone();
            if resolve_index {
                column.index = i64::try_from(index).expect("a schema length fits in i64");
            }
            CorrelatedColumn { column, data: Some(CorrelatedColumn::binding()) }
        });
        correlated.data.clone_from(&slot.data);
    });
    slots.into_iter().flatten().collect()
}
