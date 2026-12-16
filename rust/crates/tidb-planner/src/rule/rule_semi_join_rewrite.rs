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

//! Go `pkg/planner/core/rule_semi_join_rewrite.go` and
//! `logicalop.LogicalJoin.SemiJoinRewrite`.

use tidb_expression_aggregation::{AggFuncDesc, AggFunctionMode, BaseFuncDesc};
use tidb_expr::expr_util::substitute::SubstituteOptions;
use tidb_expr::expression::Expression;
use tidb_expr::schema::{merge_schema, Schema};

use tidb_hint::join_hint_flags::REWRITE_SEMI_JOIN as PREFER_REWRITE_SEMI_JOIN;
use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_core_operator_logicalop::aggregation::AGG_FUNC_FIRST_ROW;

use tidb_planner_core_operator_logicalop::plan_context::{LogicalOptRule, RuleContext};
use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalAggregation, LogicalPlan, LogicalProjection, LogicalSelection};
use tidb_planner_core_base::{PlanError};

/// Go `SemiJoinRewriter`.
pub struct SemiJoinRewriter;

fn rewrite_join(context: &RuleContext<'_>, mut join: tidb_planner_core_operator_logicalop::LogicalJoin) -> LogicalPlan {
    if !matches!(
        join.join_type,
        LogicalJoinType::Semi | LogicalJoinType::LeftOuterSemi
    ) || (join.prefer_join_type & PREFER_REWRITE_SEMI_JOIN == 0
        && !context.enable_semi_join_rewrite)
    {
        return LogicalPlan::Join(Box::new(join));
    }

    // Go consumes this hint bit at this rule even when a later applicability
    // check refuses the rewrite.
    join.prefer_join_type &= !PREFER_REWRITE_SEMI_JOIN;
    if join.join_type == LogicalJoinType::LeftOuterSemi {
        if let Some(sink) = context.hint_warning_sink {
            sink.set_hint_warning("SEMI_JOIN_REWRITE() is inapplicable for LeftOuterSemiJoin.");
        }
        return LogicalPlan::Join(Box::new(join));
    }
    if !join.left_conditions.is_empty() || !join.other_conditions.is_empty() {
        if let Some(sink) = context.hint_warning_sink {
            sink.set_hint_warning(
                "SEMI_JOIN_REWRITE() is inapplicable for SemiJoin with left conditions or other conditions.",
            );
        }
        return LogicalPlan::Join(Box::new(join));
    }

    // Go's implementation indexes the right argument as a column below. Keep
    // the original join intact if an independently-constructed Rust plan does
    // not satisfy that planner invariant.
    let Some(inner_columns) = join
        .equal_conditions
        .iter()
        .map(|condition| match condition.get_args().get(1) {
            Some(Expression::Column(column)) => Some(column.clone()),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
    else {
        return LogicalPlan::Join(Box::new(join));
    };

    let mut children = join.base.take_children();
    if children.len() != 2 {
        join.base.set_children(children);
        return LogicalPlan::Join(Box::new(join));
    }
    let right = children.pop().expect("two join children");
    let left = children.pop().expect("two join children");
    // Go `p.Children()[0].Schema().Clone()` nil-derefs on a schema-less child.
    let left_schema = left
        .schema()
        .cloned()
        .expect("semi join rewrite requires the outer child schema");
    let right_offset = right.query_block_offset();

    let right = if join.right_conditions.is_empty() {
        right
    } else {
        let mut selection = LogicalSelection::new(
            BaseLogicalPlan::new(context.allocator, LogicalSelection::TYPE, right_offset),
            join.right_conditions.clone(),
        );
        selection.base.set_children(vec![right]);
        LogicalPlan::Selection(Box::new(selection))
    };

    let mut agg_funcs = Vec::with_capacity(join.equal_conditions.len());
    let mut group_by_items = Vec::with_capacity(join.equal_conditions.len());
    let mut output_columns = Vec::with_capacity(join.equal_conditions.len());
    for inner_column in inner_columns {
        let expression = Expression::Column(inner_column.clone());
        let ret_type = inner_column.ret_type.clone().unwrap_or_else(|| {
            tidb_datatype::SharedFieldType::new(tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Unspecified))
        });
        agg_funcs.push(AggFuncDesc {
            base: BaseFuncDesc::from_parts(
                AGG_FUNC_FIRST_ROW.to_owned(),
                vec![expression.clone()],
                ret_type.into_inner(),
            ),
            mode: AggFunctionMode::Complete,
            has_distinct: false,
            order_by_items: Vec::new(),
            grouping_id: 0,
        });
        group_by_items.push(expression);
        output_columns.push(inner_column);
    }

    let mut aggregation = LogicalAggregation::new(
        BaseLogicalPlan::new(context.allocator, LogicalAggregation::TYPE, right_offset),
        agg_funcs,
        group_by_items,
    );
    aggregation.base.set_children(vec![right]);
    let mut aggregation_schema = Schema::new(output_columns);
    aggregation.build_self_key_info(&mut aggregation_schema);
    aggregation
        .base
        .base
        .set_schema(Some(aggregation_schema.clone()));

    let query_block_offset = join.base.base.query_block_offset();
    let mut inner_join = tidb_planner_core_operator_logicalop::LogicalJoin::new(
        BaseLogicalPlan::new(
            context.allocator,
            tidb_planner_core_operator_logicalop::LogicalJoin::TYPE,
            query_block_offset,
        ),
        LogicalJoinType::Inner,
    );
    inner_join.hint_info = join.hint_info;
    inner_join.internal_hint_info = join.internal_hint_info;
    inner_join.prefer_join_type = join.prefer_join_type;
    inner_join.prefer_join_order = join.prefer_join_order;
    inner_join.internal_prefer_join_order = join.internal_prefer_join_order;
    inner_join
        .base
        .set_children(vec![left, LogicalPlan::Aggregation(Box::new(aggregation))]);
    let merged = merge_schema(Some(&left_schema), Some(&aggregation_schema)).unwrap_or_default();
    inner_join.base.base.set_schema(Some(merged));
    inner_join.attach_on_conds(
        &join
            .equal_conditions
            .into_iter()
            .map(Expression::ScalarFunction)
            .collect::<Vec<_>>(),
        &left_schema,
        &aggregation_schema,
        &SubstituteOptions::new(context.builder),
    );

    let projection_exprs = left_schema
        .columns
        .iter()
        .cloned()
        .map(Expression::Column)
        .collect();
    let mut projection = LogicalProjection::new(
        BaseLogicalPlan::new(
            context.allocator,
            LogicalProjection::TYPE,
            query_block_offset,
        ),
        projection_exprs,
    );
    projection
        .base
        .set_children(vec![LogicalPlan::Join(Box::new(inner_join))]);
    projection.base.base.set_schema(Some(left_schema));
    LogicalPlan::Projection(Box::new(projection))
}

fn rewrite(context: &RuleContext<'_>, mut plan: LogicalPlan) -> LogicalPlan {
    if matches!(plan, LogicalPlan::CTE(_)) {
        return plan;
    }
    let children = plan
        .base_mut()
        .take_children()
        .into_iter()
        .map(|child| rewrite(context, child))
        .collect();
    plan.base_mut().set_children(children);
    match plan {
        LogicalPlan::Join(join) => rewrite_join(context, *join),
        other => other,
    }
}

impl LogicalOptRule for SemiJoinRewriter {
    fn optimize(
        &self,
        context: &RuleContext<'_>,
        plan: LogicalPlan,
    ) -> Result<(LogicalPlan, bool), (LogicalPlan, PlanError)> {
        // Pinned Go keeps `planChanged` false.
        Ok((rewrite(context, plan), false))
    }

    fn name(&self) -> &'static str {
        "semi_join_rewrite"
    }
}

#[cfg(test)]
mod tests {
    use tidb_goruntime::sync::Mutex;

    use tidb_ast::CiString;
    use tidb_datatype::{FieldType, FieldTypeCode};
    use tidb_expr::column::Column;
    use tidb_expr::scalar_function::ScalarFunction;

    use tidb_planner_core_operator_logicalop::plan_context::{HintWarningSink, LogicalOptRule};
    use crate::rule::rule_tests::test_context;
    use tidb_planner_core_operator_logicalop::{LogicalJoin, LogicalTableDual};
    use tidb_planner_core_base::{PlanIdAllocator};

    use super::*;

    fn column(id: i64) -> Column {
        let mut column = Column::default();
        column.id = id;
        column.unique_id = id;
        column.ret_type = Some(tidb_datatype::SharedFieldType::new(FieldType::new(FieldTypeCode::Long)));
        column
    }

    fn schema(ids: &[i64]) -> Schema {
        Schema::new(ids.iter().copied().map(column).collect())
    }

    fn dual(allocator: &PlanIdAllocator, ids: &[i64]) -> LogicalPlan {
        let mut base = BaseLogicalPlan::new(allocator, LogicalTableDual::TYPE, 0);
        base.base.set_schema(Some(schema(ids)));
        LogicalPlan::TableDual(Box::new(LogicalTableDual::new(base, 1)))
    }

    fn equal(left: i64, right: i64) -> ScalarFunction {
        tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "eq",
            FieldType::new(FieldTypeCode::Tiny),
            vec![
                Expression::Column(column(left)),
                Expression::Column(column(right)),
            ],
        ).unwrap().into_scalar_function().unwrap()
    }

    fn join(
        allocator: &PlanIdAllocator,
        join_type: LogicalJoinType,
        prefer_join_type: u32,
    ) -> LogicalPlan {
        let left = dual(allocator, &[1]);
        let right = dual(allocator, &[2]);
        let mut join = LogicalJoin::new(
            BaseLogicalPlan::new(allocator, LogicalJoin::TYPE, 0),
            join_type,
        );
        join.prefer_join_type = prefer_join_type;
        join.equal_conditions = vec![equal(1, 2)];
        join.base.set_children(vec![left, right]);
        join.base.base.set_schema(Some(schema(&[1])));
        LogicalPlan::Join(Box::new(join))
    }

    #[test]
    fn hinted_semi_join_becomes_projection_over_inner_join_and_grouping_aggregation() {
        let allocator = PlanIdAllocator::new();
        let context = test_context(&allocator);
        let (plan, changed) = SemiJoinRewriter
            .optimize(
                &context,
                join(&allocator, LogicalJoinType::Semi, PREFER_REWRITE_SEMI_JOIN),
            )
            .expect("rewrite succeeds");
        assert!(!changed, "pinned Go keeps planChanged false");

        let LogicalPlan::Projection(projection) = plan else {
            panic!("expected the identity Projection");
        };
        assert!(matches!(
            projection.exprs.as_slice(),
            [Expression::Column(column)] if column.unique_id == 1
        ));
        let [LogicalPlan::Join(inner_join)] = projection.base.children() else {
            panic!("expected an inner Join below the Projection");
        };
        assert_eq!(inner_join.join_type, LogicalJoinType::Inner);
        assert_eq!(inner_join.prefer_join_type & PREFER_REWRITE_SEMI_JOIN, 0);
        let [_, LogicalPlan::Aggregation(aggregation)] = inner_join.base.children() else {
            panic!("expected a grouping Aggregation as the inner child");
        };
        assert!(matches!(
            aggregation.group_by_items.as_slice(),
            [Expression::Column(column)] if column.unique_id == 2
        ));
        assert_eq!(aggregation.agg_funcs.len(), 1);
        assert_eq!(aggregation.agg_funcs[0].base.name, AGG_FUNC_FIRST_ROW);
    }

    /// Go `PreferRewriteSemiJoin` is `1 << 14`; `1 << 12` is `PreferBCJoin`,
    /// which a `BROADCAST_JOIN` hint naming the subquery's table sets on the
    /// semi join. That bit neither asks for the rewrite nor is consumed by it.
    #[test]
    fn a_broadcast_join_preference_is_not_a_rewrite_request() {
        let allocator = PlanIdAllocator::new();
        let context = test_context(&allocator);
        let bc_join = tidb_hint::join_hint_flags::BC_JOIN;
        let (plan, changed) = SemiJoinRewriter
            .optimize(&context, join(&allocator, LogicalJoinType::Semi, bc_join))
            .expect("rule runs");
        assert!(!changed);
        let LogicalPlan::Join(join) = plan else {
            panic!("an unhinted semi join stays a Join");
        };
        assert_eq!(join.join_type, LogicalJoinType::Semi);
        assert_eq!(join.prefer_join_type, bc_join);
    }

    #[derive(Default)]
    struct Warnings(Mutex<Vec<String>>);

    impl HintWarningSink for Warnings {
        fn set_hint_warning(&self, message: &str) {
            self.0
                .lock()
                .expect("warning lock")
                .push(message.to_owned());
        }

        fn set_hint_warning_from_error(&self, _code: u16, message: &str) {
            self.set_hint_warning(message);
        }
    }

    #[test]
    fn left_outer_semi_refusal_consumes_hint_and_emits_go_warning() {
        let allocator = PlanIdAllocator::new();
        let warnings = Warnings::default();
        let mut context = test_context(&allocator);
        context.hint_warning_sink = Some(&warnings);
        let (plan, changed) = SemiJoinRewriter
            .optimize(
                &context,
                join(
                    &allocator,
                    LogicalJoinType::LeftOuterSemi,
                    PREFER_REWRITE_SEMI_JOIN,
                ),
            )
            .expect("rule refuses without error");
        assert!(!changed);
        let LogicalPlan::Join(join) = plan else {
            panic!("refusal must preserve the Join");
        };
        assert_eq!(join.join_type, LogicalJoinType::LeftOuterSemi);
        assert_eq!(join.prefer_join_type & PREFER_REWRITE_SEMI_JOIN, 0);
        assert_eq!(
            *warnings.0.lock().expect("warning lock"),
            vec!["SEMI_JOIN_REWRITE() is inapplicable for LeftOuterSemiJoin."]
        );
    }
}
