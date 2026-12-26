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

use tidb_planner_core_base::PlanError;
use tidb_planner_core_operator_logicalop::plan_context::{LogicalOptRule, RuleContext};
use tidb_planner_core_operator_logicalop::LogicalPlan;

/// Go `SemiJoinRewriter`.
pub struct SemiJoinRewriter;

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
        LogicalPlan::Join(join) => join.semi_join_rewrite(context),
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

    use tidb_datatype::{FieldType, FieldTypeCode};
    use tidb_expr::column::Column;
    use tidb_expr::expression::Expression;
    use tidb_expr::scalar_function::ScalarFunction;
    use tidb_expr::schema::Schema;
    use tidb_planner_core_operator_logicalop::aggregation::AGG_FUNC_FIRST_ROW;
    use tidb_hint::join_hint_flags::REWRITE_SEMI_JOIN as PREFER_REWRITE_SEMI_JOIN;

    use tidb_planner_core_operator_logicalop::plan_context::{HintWarningSink, LogicalOptRule};
    use crate::rule::rule_tests::test_context;
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalJoin, LogicalTableDual};
    use tidb_planner_core_base::{LogicalJoinType, PlanIdAllocator};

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
        join.equal_conditions = vec![equal(1, 2).into()];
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
