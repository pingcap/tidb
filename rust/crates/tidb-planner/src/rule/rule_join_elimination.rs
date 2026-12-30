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

//! Go `pkg/planner/core/rule_join_elimination.go`.

use std::collections::HashSet;

use tidb_datatype::{Datum, FieldTypeFlags};
use tidb_expression_aggregation::names;
use tidb_expr::column::Column;
use tidb_expr::constant::Constant;
use tidb_expr::expr_util::extract::find_upper_bound;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_expr::simple_expr::extract_columns;

use crate::expression_rewriter::{
    extract_cor_columns_by_schema, extract_correlated_cols_4_logical_plan,
};
use tidb_planner_core_base::LogicalJoinType;

use tidb_planner_core_operator_logicalop::plan_context::{LogicalOptRule, RuleContext};
use tidb_planner_core_operator_logicalop::window::{BoundType, FrameType};
use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalAggregation, LogicalJoin, LogicalPlan, LogicalProjection};
use tidb_planner_core_base::{PlanError};

/// Go `OuterJoinEliminator`.
pub struct OuterJoinEliminator;

fn columns_from(expressions: impl IntoIterator<Item = Expression>) -> Vec<Column> {
    expressions
        .into_iter()
        .flat_map(|expression| extract_columns(&expression))
        .collect()
}

fn append_unique(target: &mut Vec<Column>, columns: impl IntoIterator<Item = Column>) {
    let mut seen = HashSet::new();
    for column in columns {
        if seen.insert(column.unique_id) {
            target.push(column);
        }
    }
}

fn build_outer_join_null_extended_projection(
    context: &RuleContext<'_>,
    join: &LogicalJoin,
    outer: LogicalPlan,
) -> LogicalPlan {
    let Some(join_schema) = join.base.base.schema().cloned() else {
        return outer;
    };
    let Some(outer_schema) = outer.schema() else {
        return outer;
    };
    let mut all_from_outer = true;
    let expressions = join_schema
        .columns
        .iter()
        .map(|column| {
            if outer_schema.contains(column) {
                Expression::Column(column.clone())
            } else {
                all_from_outer = false;
                let mut field_type = column
                    .ret_type
                    .clone()
                    .expect("logical schema column has RetType");
                field_type.del_flag(FieldTypeFlags::NOT_NULL);
                Expression::Constant(Constant::new(Datum::Null, field_type.into_inner()))
            }
        })
        .collect();
    if all_from_outer {
        return outer;
    }
    let mut base = BaseLogicalPlan::new(
        context.allocator,
        LogicalProjection::TYPE,
        join.base.base.query_block_offset(),
    );
    base.base.set_schema(Some(join_schema));
    base.base
        .set_output_names_shared(join.base.base.output_names_shared().cloned());
    base.set_children(vec![outer]);
    LogicalPlan::Projection(Box::new(LogicalProjection::new(base, expressions)))
}

fn extract_inner_join_keys(join: &LogicalJoin, inner_index: usize) -> (Schema, HashSet<i64>) {
    let mut keys = Vec::with_capacity(join.equal_conditions.len());
    let mut null_eq = HashSet::new();
    let inner_schema = join
        .base
        .children()
        .get(inner_index)
        .and_then(LogicalPlan::schema);
    for condition in &join.equal_conditions {
        let Some(column) = condition.args.iter().find_map(|argument| {
            let Expression::Column(column) = argument else {
                return None;
            };
            inner_schema
                .is_some_and(|schema| schema.contains(column))
                .then_some(column)
        }) else {
            continue;
        };
        if !tidb_expr::expr_util::extract::join_key_collation_compatible(condition, column) {
            continue;
        }
        keys.push(column.clone());
        if condition.func_name.lowercase() == "nulleq" {
            null_eq.insert(column.unique_id);
        }
    }
    (Schema::new(keys), null_eq)
}

fn is_col_eq_one(expression: &Expression, target: &Column) -> bool {
    let Expression::ScalarFunction(function) = expression else {
        return false;
    };
    if function.func_name.lowercase() != "eq" || function.args.len() != 2 {
        return false;
    }
    let matches = |column: &Expression, constant: &Expression| {
        matches!(column, Expression::Column(column) if column.unique_id == target.unique_id)
            && matches!(constant, Expression::Constant(constant) if constant.value == Datum::Int(1))
    };
    matches(&function.args[0], &function.args[1]) || matches(&function.args[1], &function.args[0])
}

fn is_selection_partitioned_row_number_window_one_unique(inner: &LogicalPlan, join_keys: &Schema) -> bool {
    let LogicalPlan::Selection(selection) = inner else {
        return false;
    };
    if selection.conditions.is_empty() {
        return false;
    }
    let [LogicalPlan::Window(window)] = selection.base.children() else {
        return false;
    };
    if window.window_func_descs.len() != 1 || window.window_func_descs[0].base.name != "row_number"
    {
        return false;
    }
    let Some(frame) = &window.frame else {
        return false;
    };
    if frame.frame_type != FrameType::Rows
        || frame.start.as_ref().map(|bound| bound.bound_type) != Some(BoundType::CurrentRow)
        || frame.end.as_ref().map(|bound| bound.bound_type) != Some(BoundType::CurrentRow)
    {
        return false;
    }
    let Some(schema) = window.base.base.schema() else {
        return false;
    };
    let [row_number] = window.get_window_result_columns(schema) else {
        return false;
    };
    let bounded = selection.conditions.iter().any(|condition| {
        is_col_eq_one(condition, row_number)
            || find_upper_bound(condition).is_some_and(|(column, upper)| {
                column.unique_id == row_number.unique_id && upper <= 1
            })
    });
    bounded
        && window
            .get_partition_by_cols()
            .iter()
            .all(|column| join_keys.contains(column))
}

fn is_inner_join_keys_contain_unique_key(
    inner: &LogicalPlan,
    join_keys: &Schema,
    null_eq: &HashSet<i64>,
) -> bool {
    if is_selection_partitioned_row_number_window_one_unique(inner, join_keys) {
        return true;
    }
    let Some(schema) = inner.schema() else {
        return false;
    };
    if schema
        .pk_or_uk
        .iter()
        .any(|key| key.iter().all(|column| join_keys.contains(column)))
    {
        return true;
    }
    schema.nullable_uk.iter().any(|key| {
        key.iter()
            .all(|column| join_keys.contains(column) && !null_eq.contains(&column.unique_id))
    })
}

/// Go `isInnerJoinKeysContainIndex` over `ds.AllPossibleAccessPaths`: a
/// unique index path (a common-handle table path's PRIMARY counts) whose
/// `IdxCols` are all join keys, none of them a nullable null-safe-equal key.
/// `IdxCols` is filled by `fillIndexPath` / the table-path fill when
/// statistics are derived; a path not filled yet has none and never matches.
fn is_inner_join_keys_contain_index(
    inner: &LogicalPlan,
    join_keys: &Schema,
    null_eq: &HashSet<i64>,
) -> bool {
    let LogicalPlan::DataSource(source) = inner else {
        return false;
    };
    source.all_possible_access_paths.iter().any(|path| {
        if path.is_int_handle_path {
            return false;
        }
        let Some(index) = &path.index else {
            return false;
        };
        if !index.read().unique || index.read().has_condition() {
            return false;
        }
        let idx_cols: Vec<&Column> = if path.is_table_path() {
            source
                .possible_access_paths
                .as_ref()
                .and_then(|_| source.tikv_table_path())
                .map(|table| table.idx_cols.iter().map(|(column, _)| column).collect())
                .unwrap_or_default()
        } else {
            let Some(path) = source.path_by_index_id(index.read().id) else {
                return false;
            };
            path.idx_cols.iter().map(|(column, _)| column).collect()
        };
        !idx_cols.is_empty()
            && idx_cols.iter().all(|column| {
                join_keys.contains(column)
                    && (column
                        .ret_type
                        .as_deref()
                        .is_some_and(|field_type| field_type.has_flag(FieldTypeFlags::NOT_NULL))
                        || !null_eq.contains(&column.unique_id))
            })
    })
}

fn try_to_eliminate_outer_join(
    context: &RuleContext<'_>,
    mut join: LogicalJoin,
    agg_columns: &[Column],
    parent_columns: &[Column],
) -> (LogicalPlan, bool) {
    let inner_index = match join.join_type {
        LogicalJoinType::LeftOuter => 1,
        LogicalJoinType::RightOuter => 0,
        _ => return (LogicalPlan::Join(Box::new(join)), false),
    };
    let outer_index = 1 ^ inner_index;
    let children = join.base.children();
    // Go indexes both children directly
    // (`rule_join_elimination.go:99-100`).
    let inner = &children[inner_index];
    let outer = &children[outer_index];
    if matches!(inner, LogicalPlan::TableDual(dual) if dual.row_count == 0) {
        let mut children = join.base.take_children();
        let outer = children.swap_remove(outer_index);
        return (build_outer_join_null_extended_projection(context, &join, outer), true);
    }
    // Go touches the outer schema only under `len(parentCols) > 0` and the
    // inner schema under `len(aggCols) > 0`; a nil schema panics there.
    // `IsColsAllFromOuterTable`, then `IsColFromInnerTable`.
    if !parent_columns.is_empty() {
        let outer_schema = outer
            .schema()
            .expect("outer join elimination requires the outer child schema");
        if parent_columns
            .iter()
            .any(|column| !outer_schema.contains(column))
        {
            return (LogicalPlan::Join(Box::new(join)), false);
        }
    }
    if !agg_columns.is_empty() {
        let inner_schema = inner
            .schema()
            .expect("outer join elimination requires the inner child schema");
        if agg_columns
            .iter()
            .all(|column| !inner_schema.contains(column))
        {
            let mut children = join.base.take_children();
            return (children.swap_remove(outer_index), true);
        }
    }
    let (join_keys, null_eq) = extract_inner_join_keys(&join, inner_index);
    if is_inner_join_keys_contain_unique_key(inner, &join_keys, &null_eq)
        || is_inner_join_keys_contain_index(inner, &join_keys, &null_eq)
    {
        let mut children = join.base.take_children();
        return (children.swap_remove(outer_index), true);
    }
    (LogicalPlan::Join(Box::new(join)), false)
}

fn get_dup_agnostic_agg_cols(aggregation: &LogicalAggregation) -> Vec<Column> {
    let mut columns = Vec::new();
    for function in &aggregation.agg_funcs {
        if !function.has_distinct
            && !matches!(
                function.name(),
                names::FIRST_ROW | names::MAX | names::MIN | names::APPROX_COUNT_DISTINCT
            )
        {
            return Vec::new();
        }
        for argument in function.args() {
            columns.extend(extract_columns(argument));
        }
    }
    columns
}

fn required_columns(
    context: &RuleContext<'_>,
    plan: &LogicalPlan,
    incoming: &[Column],
) -> Vec<Column> {
    match plan {
        LogicalPlan::Apply(apply) => {
            crate::plan_cost_ver2::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_ENABLE_NO_DECORRELATE_IN_SELECT);
            if context.enable_no_decorrelate_in_select {
                // Go indexes both children directly and derefs the left
                // schema (`rule_join_elimination.go:329`, `:337`).
                let left = &apply.join.base.children()[0];
                let left_schema = left
                    .schema()
                    .expect("apply required columns need the left child schema");
                let mut columns = incoming
                    .iter()
                    .filter(|column| left_schema.contains(column))
                    .cloned()
                    .collect();
                let right = &apply.join.base.children()[1];
                let mut cor_cols = extract_correlated_cols_4_logical_plan(right);
                append_unique(
                    &mut columns,
                    extract_cor_columns_by_schema(|visitor| cor_cols.iter_mut().for_each(visitor), left_schema, true)
                    .into_iter()
                    .map(|column| column.column),
                );
                columns
            } else {
                plan.schema()
                    .map_or_else(Vec::new, |schema| schema.columns.clone())
            }
        }
        LogicalPlan::Projection(projection) => {
            let mut columns = columns_from(projection.exprs.clone());
            if !projection.base.children().is_empty() {
                crate::plan_cost_ver2::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_ENABLE_NO_DECORRELATE_IN_SELECT);
            }
            if context.enable_no_decorrelate_in_select {
                if let Some(child) = projection.base.children().first() {
                    append_unique(
                        &mut columns,
                        extract_correlated_cols_4_logical_plan(child)
                            .into_iter()
                            .map(|column| column.column),
                    );
                }
            }
            columns
        }
        LogicalPlan::Aggregation(aggregation) => {
            let mut columns = columns_from(aggregation.group_by_items.clone());
            for function in &aggregation.agg_funcs {
                columns.extend(columns_from(function.args().to_vec()));
                columns.extend(columns_from(
                    function.order_by_items.iter().map(|item| item.expr.clone()),
                ));
            }
            columns
        }
        LogicalPlan::Join(join) => {
            let mut columns = plan
                .schema()
                .map_or_else(Vec::new, |schema| schema.columns.clone());
            columns.extend(columns_from(
                join.equal_conditions
                    .iter()
                    .cloned()
                    .map(Expression::from),
            ));
            columns.extend(columns_from(join.left_conditions.clone()));
            columns.extend(columns_from(join.right_conditions.clone()));
            columns.extend(columns_from(join.other_conditions.clone()));
            columns.extend(columns_from(
                join.na_eq_conditions
                    .iter()
                    .cloned()
                    .map(Expression::from),
            ));
            columns
        }
        _ => plan
            .schema()
            .map_or_else(Vec::new, |schema| schema.columns.clone()),
    }
}

fn do_optimize(
    context: &RuleContext<'_>,
    mut plan: LogicalPlan,
    agg_columns: Vec<Column>,
    parent_columns: Vec<Column>,
) -> LogicalPlan {
    if matches!(plan, LogicalPlan::CTE(_)) {
        return plan;
    }
    loop {
        let LogicalPlan::Join(join) = plan else {
            break;
        };
        let (rewritten, eliminated) = try_to_eliminate_outer_join(context, *join, &agg_columns, &parent_columns);
        plan = rewritten;
        if !eliminated {
            break;
        }
    }

    let child_parent_columns = required_columns(context, &plan, &parent_columns);
    let child_agg_columns = match &plan {
        LogicalPlan::Aggregation(aggregation) => get_dup_agnostic_agg_cols(aggregation),
        _ => agg_columns,
    };
    let children = plan
        .base_mut()
        .take_children()
        .into_iter()
        .map(|child| {
            do_optimize(
                context,
                child,
                child_agg_columns.clone(),
                child_parent_columns.clone(),
            )
        })
        .collect();
    plan.base_mut().set_children(children);
    plan
}

impl LogicalOptRule for OuterJoinEliminator {
    fn optimize(
        &self,
        context: &RuleContext<'_>,
        plan: LogicalPlan,
    ) -> Result<(LogicalPlan, bool), (LogicalPlan, PlanError)> {
        Ok((
            do_optimize(context, plan, Vec::new(), Vec::new()),
            false,
        ))
    }

    fn name(&self) -> &'static str {
        "outer_join_eliminate"
    }
}
