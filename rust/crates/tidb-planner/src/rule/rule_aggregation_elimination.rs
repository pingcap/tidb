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

//! Go `AggregationEliminator`
//! (`pkg/planner/core/rule_aggregation_elimination.go`), Go rule #6.
//!
//! An aggregation grouped by a strong unique key has at most one input row
//! per group. Go replaces that aggregation with a projection whose expressions
//! preserve each aggregate's one-row semantics. This rule must run after
//! `BuildKeySolver`: making the decision anywhere below the logical planner
//! loses keys carried through projections, joins, and derived tables and can
//! reverse later physical-join choices.

use tidb_planner_core_operator_logicalop::base_arms;
use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_core_base::PlanError;
use tidb_datatype::{Datum, FieldType, FieldTypeFlags};
use tidb_expression_aggregation::{names, AggFuncDesc, AggFunctionMode};
use tidb_expr::column::Column;
use tidb_expr::constant::Constant;
use tidb_expr::expr_util::builder::tiny_int_type;
use tidb_expr::expr_util::extract::extract_columns_map_from_expressions;
use tidb_expr::expression::Expression;
use tidb_expr::simple_expr::compose_dnf_condition;

use tidb_planner_core_operator_logicalop::fold::{fold_owned, Descend, OwnedRewrite, RewriteFailure};
use tidb_planner_core_operator_logicalop::projection::LogicalProjection;
use tidb_planner_core_operator_logicalop::plan_context::{LogicalOptRule, RuleContext};
use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalAggregation, LogicalPlan};

fn covers_key(columns: &[Column], key: &[Column]) -> bool {
    key.iter().all(|key_column| {
        columns
            .iter()
            .any(|column| column.unique_id == key_column.unique_id)
    })
}

fn eliminate_distinct(aggregation: &mut LogicalAggregation) {
    for function in &mut aggregation.agg_funcs {
        if !function.has_distinct {
            continue;
        }
        let Some(columns) = function
            .args()
            .iter()
            .map(|argument| argument.as_column().cloned())
            .collect::<Option<Vec<_>>>()
        else {
            continue;
        };
        // Go indexes `agg.Children()[0].Schema()` inside this per-function
        // branch and derefs `PKOrUK`/`NullableUK`
        // (`rule_aggregation_elimination.go:111`/`:117`).
        let child_schema = aggregation
            .base
            .children()
            .first()
            .and_then(LogicalPlan::schema)
            .expect("distinct elimination nil-derefs the child schema");
        if child_schema
            .pk_or_uk
            .iter()
            .chain(&child_schema.nullable_uk)
            .any(|key| covers_key(&columns, key))
        {
            function.has_distinct = false;
        }
    }
}

fn wrap_cast(
    ctx: &RuleContext<'_>,
    argument: Expression,
    target: &FieldType,
) -> Result<Expression, PlanError> {
    if argument
        .static_type()
        .is_some_and(|source| source.equal(target))
    {
        return Ok(argument);
    }
    ctx.builder
        .build_cast(argument, Some(target.clone()), false)
        .map_err(|error| PlanError::internal(error.to_string()))
}

fn rewrite_count(
    ctx: &RuleContext<'_>,
    arguments: &[Expression],
    target: &FieldType,
) -> Result<Expression, PlanError> {
    let mut null_tests = Vec::with_capacity(arguments.len());
    for argument in arguments {
        if argument
            .static_type()
            .is_some_and(|field_type| field_type.has_flag(FieldTypeFlags::NOT_NULL))
        {
            null_tests.push(Expression::Constant(Constant::new_zero()));
        } else {
            null_tests.push(
                ctx.builder
                    .new_function("isnull", Some(tiny_int_type()), vec![argument.clone()])
                    .map_err(|error| PlanError::internal(error.to_string()))?,
            );
        }
    }
    let any_null = compose_dnf_condition(null_tests)
        .unwrap_or_else(|| Expression::Constant(Constant::new_zero()));
    ctx.builder
        .new_function(
            "if",
            Some(target.clone()),
            vec![
                any_null,
                Expression::Constant(Constant::new_zero()),
                Expression::Constant(Constant::new_one()),
            ],
        )
        .map_err(|error| PlanError::internal(error.to_string()))
}

fn rewrite_bit_function(
    ctx: &RuleContext<'_>,
    function_name: &str,
    argument: Expression,
    target: &FieldType,
) -> Result<Expression, PlanError> {
    let signed = tidb_expr::wrap_cast::wrap_with_cast_as_int(
        &tidb_expr::wrap_cast::ColumnsBuildContext(ctx.eval_context),
        argument,
        None,
    )
        .map_err(|error| PlanError::internal(format!("cannot build integer cast: {error:?}")))?;
    let cast = wrap_cast(ctx, signed, target)?;
    let fallback = if function_name == names::BIT_AND {
        Expression::Constant(Constant::new(Datum::UInt(u64::MAX), target.clone()))
    } else {
        Expression::Constant(Constant::new_zero())
    };
    ctx.builder
        .new_function("ifnull", Some(target.clone()), vec![cast, fallback])
        .map_err(|error| PlanError::internal(error.to_string()))
}

fn is_binary_literal(expression: &Expression) -> bool {
    matches!(expression, Expression::Constant(constant) if matches!(constant.value, Datum::BinaryLiteral(_)))
}

/// Go `rewriteExpr`.
fn rewrite_expr(
    ctx: &RuleContext<'_>,
    function: &AggFuncDesc,
) -> Result<Option<Expression>, PlanError> {
    // Go `rewriteExpr` reads `aggFunc.Args[0]` unguarded
    // (`rule_aggregation_elimination.go:196`).
    let first_argument = function.args()[0].clone();
    let expression = match function.name() {
        names::COUNT => {
            if function.mode == AggFunctionMode::Final
                && function.args().len() == 1
                && first_argument
                    .static_type()
                    .is_some_and(|field_type| field_type.has_flag(FieldTypeFlags::NOT_NULL))
            {
                wrap_cast(ctx, first_argument, function.ret_type())?
            } else {
                rewrite_count(ctx, function.args(), function.ret_type())?
            }
        }
        names::MAX | names::MIN => {
            if is_binary_literal(&first_argument) {
                return Ok(None);
            }
            wrap_cast(ctx, first_argument, function.ret_type())?
        }
        names::SUM | names::SUM_INT | names::AVG | names::FIRST_ROW => {
            wrap_cast(ctx, first_argument, function.ret_type())?
        }
        names::BIT_AND | names::BIT_OR | names::BIT_XOR => {
            rewrite_bit_function(ctx, function.name(), first_argument, function.ret_type())?
        }
        // Go rejects GROUP_CONCAT before attempting a rewrite, because the
        // projection would bypass group_concat_max_len truncation.
        names::GROUP_CONCAT => return Ok(None),
        _ => return Ok(None),
    };
    Ok(Some(expression))
}

/// Go `CheckCanConvertAggToProj`: refuse when an aggregate argument can be
/// NULL-filled by the outer join's inner side — the projection rewrite would
/// mis-count those NULL rows.
fn check_can_convert_agg_to_proj(agg: &LogicalAggregation, child: &LogicalPlan) -> bool {
    let LogicalPlan::Join(join) = child else {
        return true;
    };
    let may_null_child = match join.join_type {
        LogicalJoinType::LeftOuter => &join.base.children()[1],
        LogicalJoinType::RightOuter => &join.base.children()[0],
        _ => return true,
    };
    let may_null_schema = may_null_child.schema_or_empty();
    agg.agg_funcs.iter().all(|func| {
        extract_columns_map_from_expressions(Some(&|column: &Column| may_null_schema.contains(column)), func.args())
            .is_empty()
    })
}

/// Go `ConvertAggToProj`: the projection that answers `agg` when each of its
/// groups is one row, without its child. `None` when a function has no
/// one-row form; the projection's plan id is spent either way, as in Go.
pub(super) fn convert_agg_to_proj(
    ctx: &RuleContext<'_>,
    agg: &LogicalAggregation,
) -> Result<Option<Box<LogicalProjection>>, PlanError> {
    let mut base = BaseLogicalPlan::new(ctx.allocator, LogicalProjection::TYPE, agg.base.base.query_block_offset());
    let expressions = agg.agg_funcs.iter().map(|func| rewrite_expr(ctx, func)).collect::<Result<Option<Vec<_>>, _>>()?;
    let Some(expressions) = expressions else {
        return Ok(None);
    };
    base.base.set_schema_shared(agg.base.base.schema_shared().cloned());
    Ok(Some(Box::new(LogicalProjection::new(base, expressions))))
}

/// Go `aggregationEliminateChecker.tryToEliminateAggregation`, with the
/// checker's `oldAggEliminationCheck`: the projection to put over `child` in
/// place of `agg`. `child` is the aggregation's current child, which Go reads
/// through the plan pointer.
pub(super) fn try_to_eliminate_aggregation(
    ctx: &RuleContext<'_>,
    agg: &LogicalAggregation,
    child: &LogicalPlan,
    old_agg_elimination_check: bool,
) -> Result<Option<Box<LogicalProjection>>, PlanError> {
    // TODO(issue #9968): Actually, we can rewrite GROUP_CONCAT when all the
    // arguments it accepts are promised to be NOT-NULL. BUT, GROUP_CONCAT
    // should truncate the final result according to `group_concat_max_len`. To
    // ensure the correctness of the result, we close its elimination here.
    if agg.agg_funcs.iter().any(|func| func.name() == names::GROUP_CONCAT) {
        return Ok(None);
    }
    let group_by_cols = agg.get_group_by_cols();
    // GroupByCols has unique key, so this aggregation can be removed.
    let covered_by_unique_key = child.schema_or_empty().pk_or_uk.iter().any(|key| covers_key(&group_by_cols, key));
    if !covered_by_unique_key || (old_agg_elimination_check && !check_can_convert_agg_to_proj(agg, child)) {
        return Ok(None);
    }
    convert_agg_to_proj(ctx, agg)
}

/// `proj` over `child`.
pub(super) fn projection_over(mut proj: Box<LogicalProjection>, child: LogicalPlan) -> LogicalPlan {
    proj.base.set_children(vec![child]);
    LogicalPlan::Projection(proj)
}

fn is_distinct_only_aggregation(aggregation: &LogicalAggregation) -> bool {
    !aggregation.group_by_items.is_empty()
        && aggregation.agg_funcs.iter().all(|function| {
            function.name() == names::FIRST_ROW
                && !function.has_distinct
                && function.order_by_items.is_empty()
                && function.args().len() == 1
        })
        && aggregation
            .base
            .children()
            .first()
            .is_some_and(|child| !crate::expression_rewriter::has_limit(child))
}

struct AggregationEliminate<'a, 'ctx> {
    ctx: &'a RuleContext<'ctx>,
    failure: RewriteFailure,
}

impl OwnedRewrite for AggregationEliminate<'_, '_> {
    type Down = ();
    type Up = bool;

    fn descend(&mut self, node: &mut LogicalPlan, (): ()) -> Descend<(), bool> {
        match node {
            base_arms![
                Selection,
                Projection,
                Join,
                Apply,
                Aggregation,
                Sort,
                Limit,
                TopN,
                UnionAll,
                PartitionUnionAll,
                Window,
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
            ] => Descend::Children((0..node.children().len()).map(|_| ()).collect()),
        }
    }

    fn ascend(&mut self, mut node: LogicalPlan, child_ups: tidb_planner_core_operator_logicalop::fold::Ups<bool>) -> (LogicalPlan, bool) {
        let child_changed = child_ups.into_iter().any(|changed| changed);

        if let LogicalPlan::Apply(apply) = &mut node {
            let semi = matches!(
                apply.join.join_type,
                LogicalJoinType::Semi
                    | LogicalJoinType::AntiSemi
                    | LogicalJoinType::LeftOuterSemi
                    | LogicalJoinType::AntiLeftOuterSemi
            );
            if semi
                && apply
                    .base()
                    .children()
                    .get(1)
                    .is_some_and(|child| matches!(child, LogicalPlan::Aggregation(aggregation) if is_distinct_only_aggregation(aggregation)))
            {
                let mut children = apply.base_mut().take_children();
                let mut inner = children.remove(1);
                let replacement = inner
                    .base_mut()
                    .take_children()
                    .into_iter()
                    .next()
                    .unwrap_or(inner);
                children.push(replacement);
                apply.base_mut().set_children(children);
                return (node, true);
            }
        }

        let LogicalPlan::Aggregation(mut aggregation) = node else {
            return (node, child_changed);
        };
        eliminate_distinct(&mut aggregation);
        match try_to_eliminate_aggregation(self.ctx, &aggregation, &aggregation.base.children()[0], false) {
            Ok(Some(proj)) => {
                let child = aggregation.base.take_children().remove(0);
                // Go returns the children's `planChanged` value here; replacing
                // the aggregation itself does not set it.
                (projection_over(proj, child), child_changed)
            }
            Ok(None) => (LogicalPlan::Aggregation(aggregation), child_changed),
            Err(error) => {
                self.failure.record(error);
                (LogicalPlan::Aggregation(aggregation), child_changed)
            }
        }
    }
}

/// Go `AggregationEliminator` (`rule_aggregation_elimination.go:276`).
#[derive(Debug)]
pub struct AggregationEliminator;

impl LogicalOptRule for AggregationEliminator {
    #[allow(clippy::result_large_err)]
    fn optimize(
        &self,
        ctx: &RuleContext<'_>,
        plan: LogicalPlan,
    ) -> Result<(LogicalPlan, bool), (LogicalPlan, PlanError)> {
        let mut rewrite = AggregationEliminate {
            ctx,
            failure: RewriteFailure::default(),
        };
        let result = fold_owned(&mut rewrite, plan, ());
        match rewrite.failure.take() {
            Some(error) => Err((result.0, error)),
            None => Ok(result),
        }
    }

    fn name(&self) -> &'static str {
        "aggregation_eliminate"
    }
}
