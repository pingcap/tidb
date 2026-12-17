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

//! Go `ProjectionEliminator` (`pkg/planner/core/rule_eliminate_projection.go`).

use std::collections::BTreeMap;

use tidb_datatype::FieldTypeFlags;
use tidb_expr::column::Column;
use tidb_expr::expr_util::predicates::exprs_has_side_effects;
use tidb_expr::expr_util::substitute::SubstituteOptions;
use tidb_expr::expression::{Expression, ScalarFunction};
use tidb_expr::schema::{merge_schema, Schema};

use tidb_planner_core_operator_logicalop::base_arms;
use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_core_base::PlanError;

use tidb_planner_core_operator_logicalop::fold::{fold_owned, Descend, OwnedRewrite};
use tidb_planner_core_operator_logicalop::plan_context::{LogicalOptRule, RuleContext};
use tidb_planner_core_operator_logicalop::LogicalPlan;

/// Go `replace map[string]*expression.Column`, keyed by `HashCode()`: the
/// column's cached code, which a column keeps after its unique id changes,
/// so it is not the unique id.
type ColumnReplacements = BTreeMap<Vec<u8>, Column>;

fn column_key(column: &Column) -> Vec<u8> {
    column.hash_code_bytes()
}

/// `replace`'s entry for `column`, looked up without building its key.
fn replacement_of<'r>(column: &Column, replace: &'r ColumnReplacements) -> Option<&'r Column> {
    let mut buffer = [0; 9];
    replace.get(column.hash_code_in(&mut buffer))
}

/// Go `ResolveColumnAndReplace`: replaces `column` in place, keeping its own
/// type and IN-operand mark; whether it was replaced.
fn resolve_column(column: &mut Column, replace: &ColumnReplacements) -> bool {
    let Some(replacement) = replacement_of(column, replace) else {
        return false;
    };
    let ret_type = column.ret_type.take();
    let in_operand = column.in_operand;
    *column = replacement.clone();
    column.ret_type = ret_type;
    column.in_operand = in_operand;
    true
}

/// Go `ResolveExprAndReplace`, in place; whether anything was replaced.
fn resolve_expression(expression: &mut Expression, replace: &ColumnReplacements) -> bool {
    match expression {
        Expression::Column(column) => resolve_column(column, replace),
        Expression::CorrelatedColumn(correlated) => resolve_column(&mut correlated.column, replace),
        Expression::ScalarFunction(function) => resolve_scalar_function(function, replace),
        Expression::Constant(_) | Expression::ScalarSubQuery(_) => false,
    }
}

fn resolve_scalar_function(function: &mut ScalarFunction, replace: &ColumnReplacements) -> bool {
    let mut changed = false;
    for argument in &mut function.args {
        changed |= resolve_expression(argument, replace);
    }
    if changed {
        function.invalidate_cached_arguments();
    }
    changed
}

fn replace_operator_expressions(plan: &mut LogicalPlan, replace: &ColumnReplacements) {
    match plan {
        LogicalPlan::Selection(selection) => {
            for expression in &mut selection.conditions {
                resolve_expression(expression, replace);
            }
        }
        LogicalPlan::Projection(projection) => {
            for expression in &mut projection.exprs {
                resolve_expression(expression, replace);
            }
        }
        LogicalPlan::Join(join) => replace_join_expressions(join, replace),
        LogicalPlan::Apply(apply) => {
            replace_join_expressions(&mut apply.join, replace);
            for correlated in &mut apply.cor_cols {
                resolve_column(&mut correlated.column, replace);
            }
        }
        LogicalPlan::Aggregation(aggregation) => {
            for function in &mut aggregation.agg_funcs {
                for argument in &mut function.base.args {
                    resolve_expression(argument, replace);
                }
                for item in &mut function.order_by_items {
                    resolve_expression(&mut item.expr, replace);
                }
            }
            for expression in &mut aggregation.group_by_items {
                resolve_expression(expression, replace);
            }
        }
        LogicalPlan::Sort(sort) => {
            for item in &mut sort.by_items {
                resolve_expression(&mut item.expr, replace);
            }
        }
        LogicalPlan::TopN(topn) => {
            for item in &mut topn.by_items {
                resolve_expression(&mut item.expr, replace);
            }
        }
        LogicalPlan::Window(window) => {
            for descriptor in &mut window.window_func_descs {
                for argument in &mut descriptor.base.args {
                    resolve_expression(argument, replace);
                }
            }
            for item in &mut window.partition_by {
                resolve_column(&mut item.col, replace);
            }
            for item in &mut window.order_by {
                resolve_column(&mut item.col, replace);
            }
            if let Some(frame) = &mut window.frame {
                for bound in [frame.start.as_mut(), frame.end.as_mut()]
                    .into_iter()
                    .flatten()
                {
                    for expression in &mut bound.calc_funcs {
                        resolve_expression(expression, replace);
                    }
                    for expression in &mut bound.compare_cols {
                        resolve_expression(expression, replace);
                    }
                }
            }
        }
        base_arms![
            Limit,
            UnionAll,
            PartitionUnionAll,
            CTE,
            CTETable,
            MaxOneRow,
            Lock,
            Sequence,
            UnionScan,
            TiKVSingleGather,
            TableScan,
            IndexScan,
            DataSource,
            TableDual,
            Expand,
            MemTable,
            Show,
            ShowDDLJobs,
        ] => {}
    }
}

fn replace_join_expressions(join: &mut tidb_planner_core_operator_logicalop::LogicalJoin, replace: &ColumnReplacements) {
    for condition in &mut join.equal_conditions {
        resolve_scalar_function(condition, replace);
    }
    for expressions in [
        &mut join.left_conditions,
        &mut join.right_conditions,
        &mut join.other_conditions,
    ] {
        for expression in expressions {
            resolve_expression(expression, replace);
        }
    }
}

fn replace_schema_columns(plan: &mut LogicalPlan, replace: &ColumnReplacements) {
    // Copy the shared schema only when one of its columns is replaced.
    let Some(mut schema) = plan
        .base()
        .base
        .schema()
        .filter(|schema| schema.columns.iter().any(|column| replacement_of(column, replace).is_some()))
        .cloned()
    else {
        return;
    };
    for column in &mut schema.columns {
        resolve_column(column, replace);
    }
    plan.base_mut().base.set_schema(Some(schema));
}

fn apply_schema(plan: &LogicalPlan, join_type: LogicalJoinType) -> Option<Schema> {
    // Go `BuildLogicalJoinSchema` (`logical_join.go:2243-2261`) indexes
    // `join.Children()[0]`/`[1]` directly and nil-derefs the left schema
    // everywhere except the Inner merge, whose `MergeSchema` absorbs nil.
    let left_schema = plan.children()[0].schema();
    match join_type {
        LogicalJoinType::Semi | LogicalJoinType::AntiSemi => Some(
            left_schema
                .cloned()
                .expect("apply join schema nil-derefs the left child schema"),
        ),
        LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi => {
            let mut schema = left_schema
                .cloned()
                .expect("apply join schema nil-derefs the left child schema");
            let own = plan
                .schema()
                .expect("apply join schema needs the apply's own schema");
            schema.columns.push(
                own.columns
                    .last()
                    .expect("apply join schema indexes its own trailing column")
                    .clone(),
            );
            Some(schema)
        }
        LogicalJoinType::Inner
        | LogicalJoinType::LeftOuter
        | LogicalJoinType::RightOuter
        | LogicalJoinType::FullOuter => {
            let mut schema = merge_schema(left_schema, plan.children()[1].schema())?;
            let total = schema.len();
            match join_type {
                LogicalJoinType::LeftOuter => {
                    let left_len = left_schema
                        .as_ref()
                        .expect("apply join schema nil-derefs the left schema for outer joins")
                        .len();
                    tidb_planner_util::null_misc::reset_not_null_flag(&mut schema, left_len, total);
                }
                LogicalJoinType::RightOuter => {
                    let left_len = left_schema
                        .as_ref()
                        .expect("apply join schema nil-derefs the left schema for outer joins")
                        .len();
                    tidb_planner_util::null_misc::reset_not_null_flag(&mut schema, 0, left_len);
                }
                LogicalJoinType::FullOuter => {
                    tidb_planner_util::null_misc::reset_not_null_flag(&mut schema, 0, total);
                }
                _ => {}
            }
            Some(schema)
        }
    }
}

fn expression_type_mut(expression: &mut Expression) -> Option<&mut tidb_datatype::FieldType> {
    match expression {
        Expression::Column(column) => column.ret_type.as_deref_mut(),
        Expression::Constant(constant) => constant.ret_type.as_deref_mut(),
        Expression::CorrelatedColumn(correlated) => correlated.column.ret_type.as_deref_mut(),
        Expression::ScalarFunction(function) => function.ret_type.as_deref_mut(),
        Expression::ScalarSubQuery(subquery) => subquery.constant.ret_type.as_deref_mut(),
    }
}

fn preserve_not_null_flag(source: &Expression, target: &mut Expression) {
    let not_null = source
        .static_type()
        .is_some_and(|field_type| field_type.has_flag(FieldTypeFlags::NOT_NULL));
    let Some(target_type) = expression_type_mut(target) else {
        return;
    };
    if not_null {
        target_type.add_flags(FieldTypeFlags::NOT_NULL);
    } else {
        target_type.del_flag(FieldTypeFlags::NOT_NULL);
    }
}

fn merge_adjacent_projections(
    mut projection: tidb_planner_core_operator_logicalop::LogicalProjection,
    builder: &dyn tidb_expr::expr_util::builder::FunctionBuilder,
) -> tidb_planner_core_operator_logicalop::LogicalProjection {
    let mut children = projection.base.take_children();
    let Some(child_plan) = children.pop() else {
        projection.base.set_children(children);
        return projection;
    };
    let LogicalPlan::Projection(mut child) = child_plan else {
        children.push(child_plan);
        projection.base.set_children(children);
        return projection;
    };
    if !children.is_empty() || exprs_has_side_effects(&child.exprs) {
        children.push(LogicalPlan::Projection(child));
        projection.base.set_children(children);
        return projection;
    }
    let child_schema = child.base.base.schema().cloned().unwrap_or_default();
    let options = SubstituteOptions::new(builder);
    for expression in &mut projection.exprs {
        let replaced =
            tidb_planner_core_rule_util::replace_column_of_expr(expression, &child.exprs, &child_schema);
        // go folds the merged expression with the LIVE statement context
        // (`FoldConstant` over `BuildContext`); the diagnostics belong to the
        // statement. The planner boundary resets the live list between
        // planning and execution, so -- exactly like every construction-time
        // fold -- the delta re-homes into the thread stash the record set
        // drains post-execution.
        let context = builder.fold_context();
        let bookmark = context.warning_count();
        let mut folded = tidb_expr::expr_util::fold::fold_constant(&replaced, context, &options);
        tidb_expr::constant_fold::move_live_warnings_to_stash(context, bookmark);
        preserve_not_null_flag(&replaced, &mut folded);
        *expression = folded;
    }
    projection.base.set_children(child.base.take_children());
    projection
}

struct ProjectionRewrite<'a> {
    builder: &'a dyn tidb_expr::expr_util::builder::FunctionBuilder,
    replace: ColumnReplacements,
    can_eliminate: Vec<bool>,
}

impl OwnedRewrite for ProjectionRewrite<'_> {
    type Down = bool;
    type Up = ();

    fn descend(&mut self, node: &mut LogicalPlan, can_eliminate: bool) -> Descend<bool, ()> {
        if matches!(node, LogicalPlan::CTE(_)) {
            return Descend::Stop(());
        }
        self.can_eliminate.push(can_eliminate);
        let child_flag = match node {
            LogicalPlan::UnionAll(_) => false,
            LogicalPlan::Aggregation(_) | LogicalPlan::Projection(_) | LogicalPlan::Window(_) => {
                true
            }
            base_arms![
                Selection,
                Join,
                Apply,
                Sort,
                Limit,
                TopN,
                PartitionUnionAll,
                CTETable,
                MaxOneRow,
                Lock,
                Sequence,
                UnionScan,
                TiKVSingleGather,
                TableScan,
                IndexScan,
                DataSource,
                TableDual,
                Expand,
                MemTable,
                Show,
                ShowDDLJobs,
            ] => can_eliminate,
            LogicalPlan::CTE(_) => unreachable!("CTE stopped above"),
        };
        Descend::Children(tidb_planner_core_operator_logicalop::fold::Downs::from_elem(child_flag, node.children().len()))
    }

    fn ascend(&mut self, mut node: LogicalPlan, _child_ups: tidb_planner_core_operator_logicalop::fold::Ups<()>) -> (LogicalPlan, ()) {
        let can_eliminate = self
            .can_eliminate
            .pop()
            .unwrap_or_else(|| unreachable!("every descended node records its flag"));

        if let LogicalPlan::Apply(apply) = &node {
            if let Some(schema) = apply_schema(&node, apply.join.join_type) {
                node.base_mut().base.set_schema(Some(schema));
            }
        } else {
            replace_schema_columns(&mut node, &self.replace);
        }
        replace_operator_expressions(&mut node, &self.replace);

        if let LogicalPlan::Projection(projection) = node {
            let mut projection = merge_adjacent_projections(*projection, self.builder);
            if can_eliminate && projection.can_be_eliminated_loose() {
                if let Some(schema) = projection.base.base.schema() {
                    for (column, expression) in schema.columns.iter().zip(projection.exprs.iter()) {
                        let Expression::Column(replacement) = expression else {
                            unreachable!("loose elimination admitted only columns")
                        };
                        self.replace.insert(column_key(column), replacement.clone());
                    }
                }
                if let Some(child) = projection.base.take_children().pop() {
                    return (child, ());
                }
            }
            return (LogicalPlan::Projection(Box::new(projection)), ());
        }
        (node, ())
    }
}

/// Go `ProjectionEliminator.eliminate` over the complete logical tree.
#[must_use]
pub fn eliminate_projections(
    plan: LogicalPlan,
    builder: &dyn tidb_expr::expr_util::builder::FunctionBuilder,
) -> LogicalPlan {
    let mut rewrite = ProjectionRewrite {
        builder,
        replace: BTreeMap::new(),
        can_eliminate: Vec::new(),
    };
    fold_owned(&mut rewrite, plan, false).0
}

/// Go `ProjectionEliminator`.
#[derive(Debug)]
pub struct ProjectionEliminator;

impl LogicalOptRule for ProjectionEliminator {
    #[allow(clippy::result_large_err)]
    fn optimize(
        &self,
        ctx: &RuleContext<'_>,
        plan: LogicalPlan,
    ) -> Result<(LogicalPlan, bool), (LogicalPlan, PlanError)> {
        Ok((eliminate_projections(plan, ctx.builder), false))
    }

    fn name(&self) -> &'static str {
        "projection_eliminate"
    }
}

#[cfg(test)]
mod tests {
    use tidb_datatype::{Datum, FieldType, FieldTypeCode};
    use tidb_expr::column::Column;
    use tidb_expr::constant::Constant;
    use tidb_expr::expression::Expression;
    use tidb_expr::schema::Schema;

    use super::eliminate_projections;
    use tidb_planner_core_operator_logicalop::aggregation::LogicalAggregation;
    use tidb_planner_core_operator_logicalop::projection::LogicalProjection;
    use tidb_planner_core_operator_logicalop::table_dual::LogicalTableDual;
    use tidb_planner_core_operator_logicalop::union_all::LogicalUnionAll;
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalPlan};

    fn column(unique_id: i64) -> Column {
        Column::new(unique_id, FieldType::new(FieldTypeCode::LongLong))
    }

    fn base(id: i32, tp: &str, columns: &[i64]) -> BaseLogicalPlan {
        let mut base = BaseLogicalPlan::with_id(id, tp, 0);
        base.base.set_schema(Some(Schema::new(
            columns.iter().copied().map(column).collect(),
        )));
        base
    }

    fn dual(id: i32, output: i64) -> LogicalPlan {
        LogicalPlan::TableDual(Box::new(LogicalTableDual::new(
            base(id, LogicalTableDual::TYPE, &[output]),
            1,
        )))
    }

    fn projection(id: i32, output: i64, expression: Expression, child: LogicalPlan) -> LogicalPlan {
        let mut base = base(id, LogicalProjection::TYPE, &[output]);
        base.set_children(vec![child]);
        LogicalPlan::Projection(Box::new(LogicalProjection::new(base, vec![expression])))
    }

    #[test]
    fn aggregate_eliminates_column_projection_and_rewrites_columns() {
        let child = projection(2, 2, Expression::Column(column(1)), dual(1, 1));
        let mut aggregate_base = base(3, LogicalAggregation::TYPE, &[2]);
        aggregate_base.set_children(vec![child]);
        let aggregate = LogicalPlan::Aggregation(Box::new(LogicalAggregation::new(
            aggregate_base,
            Vec::new(),
            vec![Expression::Column(column(2))],
        )));

        let LogicalPlan::Aggregation(aggregate) =
            eliminate_projections(aggregate, &crate::rule::rule_tests::TEST_BUILDER)
        else {
            panic!("the aggregate remains the root")
        };
        assert!(matches!(
            aggregate.base.children(),
            [LogicalPlan::TableDual(_)]
        ));
        let Expression::Column(group_by) = &aggregate.group_by_items[0] else {
            panic!("the group-by remains a column")
        };
        assert_eq!(group_by.unique_id, 1);
        assert_eq!(
            aggregate.base.base.schema().unwrap().columns[0].unique_id,
            1
        );
    }

    #[test]
    fn union_all_blocks_projection_elimination_in_its_children() {
        let child = projection(2, 2, Expression::Column(column(1)), dual(1, 1));
        let mut union_base = base(3, LogicalUnionAll::TYPE, &[2]);
        union_base.set_children(vec![child]);
        let union = LogicalPlan::UnionAll(Box::new(LogicalUnionAll::new(union_base)));

        let LogicalPlan::UnionAll(union) =
            eliminate_projections(union, &crate::rule::rule_tests::TEST_BUILDER)
        else {
            panic!("the union remains the root")
        };
        assert!(matches!(
            union.base.children(),
            [LogicalPlan::Projection(_)]
        ));
    }

    #[test]
    fn root_projection_is_not_eliminated() {
        let root = projection(2, 2, Expression::Column(column(1)), dual(1, 1));
        assert!(matches!(
            eliminate_projections(root, &crate::rule::rule_tests::TEST_BUILDER),
            LogicalPlan::Projection(_)
        ));
    }

    #[test]
    fn adjacent_projection_is_composed_before_elimination() {
        let constant = Expression::Constant(Constant::new(
            Datum::new_int(7),
            FieldType::new(FieldTypeCode::LongLong),
        ));
        let child = projection(2, 2, constant, dual(1, 1));
        let root = projection(3, 3, Expression::Column(column(2)), child);

        let LogicalPlan::Projection(root) =
            eliminate_projections(root, &crate::rule::rule_tests::TEST_BUILDER)
        else {
            panic!("the root projection is retained")
        };
        assert!(matches!(root.base.children(), [LogicalPlan::TableDual(_)]));
        let [Expression::Constant(constant)] = root.exprs.as_slice() else {
            panic!("the composed expression is the child's constant")
        };
        assert_eq!(constant.value, Datum::new_int(7));
    }
}

#[cfg(test)]
mod apply_schema_tests {
    

    use tidb_planner_core_base::LogicalJoinType;
    use tidb_planner_core_operator_logicalop::join::LogicalJoin;
    use tidb_planner_core_operator_logicalop::table_dual::LogicalTableDual;
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalPlan};

    use super::apply_schema;

    fn childless_join(join_type: LogicalJoinType) -> LogicalPlan {
        LogicalPlan::Join(Box::new(LogicalJoin::new(
            BaseLogicalPlan::with_id(1, "Join", 0),
            join_type,
        )))
    }

    #[test]
    fn a_childless_apply_join_panics_when_rebuilding_its_schema_like_go() {
        let plan = childless_join(LogicalJoinType::LeftOuter);
        // Go `BuildLogicalJoinSchema` indexes `join.Children()[0]`.
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            apply_schema(&plan, LogicalJoinType::LeftOuter)
        }))
        .is_err());
    }

    #[test]
    fn two_schemaless_children_merge_to_no_schema_like_go() {
        let mut base = BaseLogicalPlan::with_id(1, "Join", 0);
        base.set_children(vec![
            LogicalPlan::TableDual(Box::new(LogicalTableDual {
                base: BaseLogicalPlan::with_id(2, "TableDual", 0),
                row_count: 0,
            })),
            LogicalPlan::TableDual(Box::new(LogicalTableDual {
                base: BaseLogicalPlan::with_id(3, "TableDual", 0),
                row_count: 0,
            })),
        ]);
        let plan = LogicalPlan::Join(Box::new(LogicalJoin::new(base, LogicalJoinType::Inner)));
        // Go indexes both children, then `MergeSchema(nil, nil)` returns nil.
        assert!(apply_schema(&plan, LogicalJoinType::Inner).is_none());
    }
}
