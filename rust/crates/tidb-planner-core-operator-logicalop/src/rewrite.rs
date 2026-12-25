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

//! The tree-level halves of the four rules this crate runs: predicate
//! pushdown, column pruning, TopN pushdown and key-info building.
//!
//! Every operator's LOCAL half already lives on the operator (see
//! `super::<operator>`); what lives here is the RECURSION and the
//! child-replacement that Go writes inline in each `PredicatePushDown` /
//! `PruneColumns` / `PushDownTopN` method body. None of it recurses: each
//! function is one [`super::fold::fold_owned`] call.
//!
//! # The stash discipline
//!
//! Several operators compute at DESCEND time a value that only ASCEND needs —
//! `LogicalJoin`'s `ret`, `LogicalSelection`'s unpushable conditions,
//! `LogicalJoin`'s parent used-column set. The fold does not carry it, because
//! it does not need to: descends happen in DFS pre-order and ascends in
//! post-order, which is exactly a stack discipline. Each rewriter keeps its
//! own `Vec` and pushes in `descend`, pops in `ascend`.

use tidb_expression_aggregation::ByItems;
use tidb_expr::column::Column;
use tidb_expr::constant::Constant;
use tidb_expr::expr_util::normal_form::{expr_from_schema, split_cnf_items};
use tidb_expr::expr_util::predicates::is_mutable_effects_expr;
use tidb_expr::expr_util::substitute::{SubstituteOptions, column_substitute};
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_expr::simple_expr::{compose_cnf_condition, column_refs};

use tidb_planner_cardinality::join::{
    FullJoinRowCountInput, estimate_full_join_row_count,
};
use tidb_planner_core_base::ColumnIdAllocator;
use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_core_base::PlanError;
use tidb_planner_property::stats_info::StatsInfo;

use super::fold::{Descend, OwnedRewrite, RewriteFailure, fold_owned};
use super::plan_context::{RuleContext, add_selection, apply_predicate_simplification, conds_to_table_dual};
use super::schema_producer;
use super::{
    BaseLogicalPlan, LogicalExpand, LogicalLimit, LogicalMaxOneRow, LogicalPlan, LogicalProjection,
    LogicalSort, LogicalTableDual, LogicalTopN, LogicalUnionAll, LogicalUnionScan,
};

/// The schema an operator effectively exposes, materialized.
///
/// Go's `LogicalSchemaProducer.Schema()` MEMOISES the child's schema into the
/// operator; here the memo is skipped and the answer is recomputed, which is
/// the same value. See [`schema_producer::materialized_schema`].
fn effective_schema(node: &LogicalPlan) -> std::sync::Arc<Schema> {
    node.schema_shared().cloned().unwrap_or_default()
}

/// The schemas of `node`'s children, in child order (inline for the one or
/// two children almost every node has).
fn child_schemas(node: &LogicalPlan) -> smallvec::SmallVec<[std::sync::Arc<Schema>; 2]> {
    node.children().iter().map(effective_schema).collect()
}

/// Go `BuildLogicalJoinSchema` (`logical_join.go:2229`), the body of
/// `LogicalJoin.MergeSchema`: a semi join outputs the left child's schema,
/// while a left-outer-semi join appends the marker column the join already
/// carries as its last output.
fn build_logical_join_schema(
    join_type: LogicalJoinType,
    children: &[std::sync::Arc<Schema>],
    own: Option<&Schema>,
) -> Schema {
    let left = children.first().map(|schema| (**schema).clone()).unwrap_or_default();
    match join_type {
        LogicalJoinType::Semi | LogicalJoinType::AntiSemi => left,
        LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi => {
            let mut schema = left;
            if let Some(last) = own.and_then(|schema| schema.columns.last()).cloned() {
                schema.append([last]);
            }
            schema
        }
        _ => {
            let mut merged = Vec::new();
            for schema in children {
                merged.extend(schema.columns.iter().cloned());
            }
            let mut schema = Schema::new(merged);
            // Go resets the NOT NULL flag of the null-supplying side: its
            // columns can be NULL in the join's output whatever the table
            // declares, which is what lets a parent join derive
            // `IS NOT NULL` for them and a null-rejecting predicate turn
            // the outer join into an inner one.
            let left_len = left.columns.len();
            let end = schema.columns.len();
            match join_type {
                LogicalJoinType::LeftOuter => {
                    tidb_planner_util::null_misc::reset_not_null_flag(&mut schema, left_len, end);
                }
                LogicalJoinType::RightOuter => {
                    tidb_planner_util::null_misc::reset_not_null_flag(&mut schema, 0, left_len);
                }
                _ => {}
            }
            schema
        }
    }
}

/// The schema a child can resolve for column pruning.  A coalesced
/// `USING`/`NATURAL` join exposes its redundant qualified columns through
/// `FullSchema`; transparent selections preserve that capability, while a
/// projection is a derived-table boundary and must stay on its visible
/// schema.
fn used_column_schema(node: &LogicalPlan) -> Option<&Schema> {
    match node {
        LogicalPlan::Join(join) => join.full_schema.as_ref().or_else(|| node.schema()),
        LogicalPlan::Apply(apply) => apply.join.full_schema.as_ref().or_else(|| node.schema()),
        LogicalPlan::Selection(selection) => selection
            .base
            .children()
            .first()
            .map_or_else(|| node.schema(), used_column_schema),
        LogicalPlan::Limit(_)
        | LogicalPlan::TopN(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::MaxOneRow(_)
        | LogicalPlan::UnionScan(_)
        | LogicalPlan::Lock(_) => node
            .children()
            .first()
            .map_or_else(|| node.schema(), used_column_schema),
        _ => node.schema(),
    }
}

/// Go `getAllJoinLeaf`: DataSource, Aggregation, and Projection each start a
/// new leaf schema; every other operator contributes the leaves of its children.
fn all_join_leaf_schemas(node: &LogicalPlan) -> Vec<std::sync::Arc<Schema>> {
    match node {
        LogicalPlan::DataSource(_) | LogicalPlan::Aggregation(_) | LogicalPlan::Projection(_) => {
            vec![effective_schema(node)]
        }
        _ => node
            .children()
            .iter()
            .flat_map(all_join_leaf_schemas)
            .collect(),
    }
}

/// Go `LogicalJoin.getProj`: make a child projection that initially exposes
/// the child's complete schema through identity expressions.
pub fn get_proj(
    ctx: &RuleContext<'_>,
    child: &mut LogicalPlan,
) -> Result<(), PlanError> {
    if matches!(child, LogicalPlan::Projection(_)) {
        return Ok(());
    }
    wrap_with_projection(ctx, child)
}

/// The pass-through projection of [`get_proj`], over whatever `child` is. As
/// Go's, it has no names of its own: they are the child's when they are asked
/// for, which static partition pruning may have replaced by a nameless union.
pub fn wrap_with_projection(
    ctx: &RuleContext<'_>,
    child: &mut LogicalPlan,
) -> Result<(), PlanError> {
    let schema = child
        .schema_shared()
        .cloned()
        .ok_or_else(|| PlanError::internal("LogicalJoin.getProj: child has no schema"))?;
    let expressions = schema
        .columns
        .iter()
        .cloned()
        .map(Expression::Column)
        .collect();
    let query_block_offset = child.base().base.query_block_offset();
    let owned = std::mem::replace(child, LogicalPlan::TableDual(Box::new(LogicalTableDual::default())));
    let mut projection = LogicalProjection::new(
        BaseLogicalPlan::new(ctx.allocator, "Projection", query_block_offset),
        expressions,
    );
    projection.base.base.set_schema_shared(Some(schema));
    projection.base.set_children(vec![owned]);
    *child = LogicalPlan::Projection(Box::new(projection));
    Ok(())
}

/// Go `LogicalProjection.AppendExpr`, used only by `updateEQCond`.
pub fn append_expr(
    ctx: &RuleContext<'_>,
    child: &mut LogicalPlan,
    expression: Expression,
) -> Result<Column, PlanError> {
    if let Expression::Column(column) = expression {
        return Ok(column);
    }
    let LogicalPlan::Projection(projection) = child else {
        return Err(PlanError::internal(
            "LogicalProjection.AppendExpr: join child is not a projection",
        ));
    };
    let schema = projection
        .base
        .base
        .schema()
        .cloned()
        .ok_or_else(|| PlanError::internal("LogicalProjection.AppendExpr: missing schema"))?;
    let expression = column_substitute(
        &expression,
        &schema,
        &projection.exprs,
        &SubstituteOptions::new(ctx.builder),
    );
    let ret_type = expression.static_type().cloned().ok_or_else(|| {
        PlanError::internal("LogicalProjection.AppendExpr: expression has no static type")
    })?;
    let mut column = Column::new(ctx.column_allocator.alloc(), ret_type);
    // Go `AppendExpr`: the new column keeps the expression's coercibility and
    // repertoire, so a `COLLATE`d join key stays EXPLICIT on the projection
    // output and the rebuilt equality compares under that collation.
    column
        .collation
        .set_coercibility(tidb_expr::collation_derive::coercibility_of(&expression));
    column
        .collation
        .set_repertoire(tidb_expr::collation_derive::repertoire_of(&expression));
    projection.exprs.push(expression);
    let mut schema = schema;
    schema.columns.push(column.clone());
    projection.base.base.set_schema(Some(schema));
    Ok(column)
}

/// Go `logicalop.InjectExpr`: make sure `plan` is a projection and append a
/// non-column expression in the child's expression space.
pub fn inject_expr(
    ctx: &RuleContext<'_>,
    mut plan: LogicalPlan,
    expression: Expression,
) -> Result<(LogicalPlan, Column), PlanError> {
    if let Expression::Column(column) = expression {
        return Ok((plan, column));
    }
    get_proj(ctx, &mut plan)?;
    let column = append_expr(ctx, &mut plan, expression)?;
    Ok((plan, column))
}

fn build_join_equality(
    ctx: &RuleContext<'_>,
    left: Column,
    right: Column,
) -> Result<tidb_expr::expression::SharedScalarFunction, PlanError> {
    let expression = ctx
        .builder
        .new_function(
            "eq",
            Some(tidb_expr::expr_util::builder::tiny_int_type()),
            vec![Expression::Column(left), Expression::Column(right)],
        )
        .map_err(|error| PlanError::internal(error.to_string()))?;
    let Expression::ScalarFunction(function) = expression else {
        return Err(PlanError::internal(
            "LogicalJoin.updateEQCond: equality is not a scalar function",
        ));
    };
    Ok(function)
}

/// Go `LogicalJoin.updateEQCond`'s normal-equality half.
///
/// Predicate pushdown can leave `expr(left) = expr(right)` in
/// `OtherConditions`. Physical joins require `column = column`, so Go moves
/// those conditions into `EqualConditions`, materializing either expression
/// under a child projection when necessary. This is also the prerequisite for
/// `JoinKeyTypeCastRewriter`: its input is the pair of DOUBLE projection
/// columns created here, never a bare INT/VARCHAR comparison.
fn update_join_equal_conditions(
    ctx: &RuleContext<'_>,
    join: &mut super::LogicalJoin,
    is_apply: bool,
) -> Result<(), PlanError> {
    let [left_schema, right_schema] = join
        .base
        .children()
        .iter()
        .map(effective_schema)
        .collect::<Vec<std::sync::Arc<Schema>>>()
        .try_into()
        .map_err(|_| PlanError::internal("LogicalJoin.updateEQCond needs two children"))?;

    // Step 1: promote a plain `col op col` EQ condition sitting in
    // `OtherConditions` into a real join key, on either side.
    let mut extracted = Vec::new();
    let mut remove = vec![false; join.other_conditions.len()];
    for index in (0..join.other_conditions.len()).rev() {
        let condition = &join.other_conditions[index];
        let Expression::ScalarFunction(function) = condition else {
            continue;
        };
        if function.func_name.lowercase() != "eq" || super::join::is_eq_cond_from_in(condition) {
            continue;
        }
        let [left, right] = function.args.as_slice() else {
            continue;
        };
        let pair = if expr_from_schema(left, &left_schema) && expr_from_schema(right, &right_schema)
        {
            Some((left.clone(), right.clone()))
        } else if expr_from_schema(left, &right_schema) && expr_from_schema(right, &left_schema) {
            Some((right.clone(), left.clone()))
        } else {
            None
        };
        if let Some(pair) = pair {
            remove[index] = true;
            extracted.push(pair);
        }
    }
    if !extracted.is_empty() {
        join.other_conditions = std::mem::take(&mut join.other_conditions)
            .into_iter()
            .enumerate()
            .filter_map(|(index, condition)| (!remove[index]).then_some(condition))
            .collect();
        adjust_key_form(ctx, join, extracted, false)?;
    }

    // step2: if no normal EqualConditions were extracted, try to extract IN
    // equalities from OtherConditions into NAEQConditions for null-aware semi
    // joins (e510c50c933).
    //
    // Keep LeftOuterSemiJoin LogicalApply on its existing path: Apply
    // evaluates each outer row directly and moves any NA keys back into other
    // conditions anyway.
    if is_apply && join.join_type == LogicalJoinType::LeftOuterSemi {
        return Ok(());
    }
    // If regular EqualConditions (e.g. a correlation predicate) already
    // supply hash keys, leave IN comparisons in OtherConditions instead of
    // mixing normal and NA keys.
    let can_use_na_keys = matches!(
        join.join_type,
        LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiSemi | LogicalJoinType::AntiLeftOuterSemi
    );
    if !can_use_na_keys || !join.equal_conditions.is_empty() || !ctx.enable_null_aware_anti_join {
        return Ok(());
    }
    // All IN equalities must move into NAEQConditions together: null-aware
    // joins evaluate remaining OtherConditions as subquery WHERE filters, so
    // splitting a multi-column IN across NAEQConditions and OtherConditions
    // would break three-valued IN semantics.
    let mut na_extracted = Vec::with_capacity(join.other_conditions.len());
    let mut other_cond = Vec::with_capacity(join.other_conditions.len());
    for condition in &join.other_conditions {
        if !super::join::is_eq_cond_from_in(condition) {
            other_cond.push(condition.clone());
            continue;
        }
        let Expression::ScalarFunction(function) = condition else {
            unreachable!("an EQ condition from IN is a scalar function");
        };
        let [mut left, mut right] = [function.args[0].clone(), function.args[1].clone()];
        if !expr_from_schema(&left, &left_schema) || !expr_from_schema(&right, &right_schema) {
            std::mem::swap(&mut left, &mut right);
            if !expr_from_schema(&left, &left_schema) || !expr_from_schema(&right, &right_schema) {
                // Decorrelation can turn l.b IN (SELECT r.b + l.a FROM r)
                // into an equality whose right operand needs both children.
                return Ok(());
            }
        }
        if is_mutable_effects_expr(&left) || is_mutable_effects_expr(&right) {
            return Ok(());
        }
        na_extracted.push((left, right));
    }
    join.other_conditions = other_cond;
    adjust_key_form(ctx, join, na_extracted, true)?;
    Ok(())
}

/// Go's `adjustKeyForm` closure inside `updateEQCond`
/// (`logical_join.go:1788`): materialize each extracted key pair as a plain
/// column on its own child (through a projection when it is not already
/// one), then route the rebuilt equality to `EqualConditions` or
/// `NAEQConditions` depending on `is_na` -- unless either side has mutable
/// effects, in which case it goes back to `OtherConditions` regardless.
fn adjust_key_form(
    ctx: &RuleContext<'_>,
    join: &mut super::LogicalJoin,
    extracted: Vec<(Expression, Expression)>,
    is_na: bool,
) -> Result<(), PlanError> {
    if extracted.is_empty() {
        return Ok(());
    }
    let mut left_projection = extracted
        .iter()
        .any(|(left, _)| !matches!(left, Expression::Column(_)));
    let mut right_projection = extracted
        .iter()
        .any(|(_, right)| !matches!(right, Expression::Column(_)));
    if left_projection {
        get_proj(ctx, &mut join.base.children_mut()[0])?;
    }
    if right_projection {
        get_proj(ctx, &mut join.base.children_mut()[1])?;
    }

    for (left_expression, right_expression) in extracted {
        let keep_as_other =
            is_mutable_effects_expr(&left_expression) || is_mutable_effects_expr(&right_expression);
        if let (Some(left), Some(right)) =
            (extract_cast_source_column(&left_expression), extract_cast_source_column(&right_expression))
        {
            append_implicit_join_key_conversion_warning(ctx, left, right);
        }
        let mut left_key = if left_projection {
            append_expr(ctx, &mut join.base.children_mut()[0], left_expression)?
        } else {
            let Expression::Column(column) = left_expression else {
                unreachable!("projection need was computed from every extracted key")
            };
            column
        };
        let mut right_key = if right_projection {
            append_expr(ctx, &mut join.base.children_mut()[1], right_expression)?
        } else {
            let Expression::Column(column) = right_expression else {
                unreachable!("projection need was computed from every extracted key")
            };
            column
        };

        let mut equality = build_join_equality(ctx, left_key.clone(), right_key.clone())?;
        // Go `updateEQCond`: an equality the comparison had to cast is not
        // `col = col`.
        if tidb_expr::expr_util::extract::is_col_op_col(&equality).is_none()
            && (is_cast_wrapped_join_key(&equality.args[0], &left_key)
                || is_cast_wrapped_join_key(&equality.args[1], &right_key))
        {
            append_implicit_join_key_conversion_warning(ctx, &left_key, &right_key);
        }
        if !matches!(equality.args.first(), Some(Expression::Column(_))) {
            if !left_projection {
                get_proj(ctx, &mut join.base.children_mut()[0])?;
                left_projection = true;
            }
            left_key = append_expr(
                ctx,
                &mut join.base.children_mut()[0],
                equality.args[0].clone(),
            )?;
        } else if let Expression::Column(column) = &equality.args[0] {
            left_key = column.clone();
        }
        if !matches!(equality.args.get(1), Some(Expression::Column(_))) {
            if !right_projection {
                get_proj(ctx, &mut join.base.children_mut()[1])?;
                right_projection = true;
            }
            right_key = append_expr(
                ctx,
                &mut join.base.children_mut()[1],
                equality.args[1].clone(),
            )?;
        } else if let Expression::Column(column) = &equality.args[1] {
            right_key = column.clone();
        }
        if !matches!(
            equality.args.as_slice(),
            [Expression::Column(_), Expression::Column(_)]
        ) {
            equality = build_join_equality(ctx, left_key, right_key)?;
        }
        if keep_as_other {
            join.other_conditions
                .push(Expression::ScalarFunction(equality.into()));
        } else if is_na {
            join.na_eq_conditions.push(equality);
        } else {
            join.equal_conditions.push(equality);
        }
    }
    Ok(())
}

/// Go `isCastWrappedJoinKey`: `expr` is `cast(original)`.
fn is_cast_wrapped_join_key(expr: &Expression, original: &tidb_expr::column::Column) -> bool {
    // Go `Column.EqualColumn`: the same unique ID.
    extract_cast_source_column(expr).is_some_and(|column| column.unique_id == original.unique_id)
}

/// Go `extractCastSourceColumn`: the column `cast(column)` converts.
fn extract_cast_source_column(expr: &Expression) -> Option<&tidb_expr::column::Column> {
    let Expression::ScalarFunction(function) = expr else {
        return None;
    };
    if function.func_name.lowercase() != "cast" {
        return None;
    }
    match function.get_args().first() {
        Some(Expression::Column(column)) => Some(column),
        _ => None,
    }
}

/// Go `LogicalJoin.appendImplicitJoinKeyConversionWarning`: the planner's
/// advice that a converted join key may make indexes unusable.
fn append_implicit_join_key_conversion_warning(
    ctx: &RuleContext<'_>,
    left: &tidb_expr::column::Column,
    right: &tidb_expr::column::Column,
) {
    // Go `Column.StringWithCtx(evalCtx, errors.RedactLogDisable)`.
    let text = |column: &tidb_expr::column::Column| {
        if column.orig_name.is_empty() {
            format!("Column#{}", column.unique_id)
        } else {
            column.orig_name.to_string()
        }
    };
    // Go `StmtCtx.AppendWarning`: the planner's advice.
    ctx.eval_context.append_advice_warning(
        1105, // Go `errors.NewNoStackErrorf`: ErrUnknown.
        &format!(
            "Implicit type or collation conversion on join keys ({} = {}) may make indexes unusable",
            text(left),
            text(right)
        ),
    );
}

fn update_join_equal_conditions_in_plan(
    ctx: &RuleContext<'_>,
    plan: &mut LogicalPlan,
) -> Result<bool, PlanError> {
    match plan {
        LogicalPlan::Join(join) => {
            update_join_equal_conditions(ctx, join, false)?;
            Ok(true)
        }
        LogicalPlan::Apply(apply) => {
            update_join_equal_conditions(ctx, &mut apply.join, true)?;
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// Replaces `node`'s OWN schema, when it has one.
///
/// An operator with no schema of its own reads its child's; writing there
/// would be writing into the child, which Go never does from these rules.
fn set_own_schema(node: &mut LogicalPlan, schema: std::sync::Arc<Schema>) {
    if node.base().base.schema().is_some() {
        node.base_mut().base.set_schema_shared(Some(schema));
    }
}

// ***************************************************************************
// Predicate pushdown — Go rule #13, `PPDSolver`
// ***************************************************************************

/// What an operator's `descend` left for its `ascend`, and which of Go's three
/// tail shapes that `ascend` takes.
enum PendingPredicates {
    /// Go's `BaseLogicalPlan.PredicatePushDown` tail
    /// (`base_logical_plan.go:128`): each child's leftover becomes a
    /// `LogicalSelection` above it via `logicalop.AddSelection`, and the
    /// carried vector is what this node reports upward.
    AddSelection(Vec<Expression>),
    /// `LogicalSequence`'s tail: the child's leftover keeps travelling upward,
    /// joined with what this node could not push.
    PassThrough(Vec<Expression>),
    /// `LogicalUnionScan`'s tail: as [`Self::PassThrough`], but a child that
    /// became a `LogicalTableDual` replaces the node.
    UnionScan(Vec<Expression>),
    /// Go `BaseLogicalPlan.PredicatePushDown`'s tail
    /// (`base_logical_plan.go:128`): the child's leftovers are attached as a
    /// `Selection` ABOVE the child (`AddSelection(p.self, newChild, rest, 0)`)
    /// and only the node's OWN leftovers travel upward. A projection's
    /// substituted predicates reference columns of its CHILD, so keeping them
    /// above the projection would leave those columns unavailable.
    AttachBelow(Vec<Expression>),
    /// `LogicalSelection.PredicatePushDown`'s own tail
    /// (`logical_selection.go:96`), which either absorbs the leftover into its
    /// own conditions, collapses to a `LogicalTableDual`, or disappears.
    Selection(Vec<Expression>),
}

struct PredicatePushDown<'a, 'ctx> {
    ctx: &'a RuleContext<'ctx>,
    failure: RewriteFailure,
    stash: Vec<PendingPredicates>,
}

impl OwnedRewrite for PredicatePushDown<'_, '_> {
    type Down = Vec<Expression>;
    type Up = Vec<Expression>;

    #[allow(clippy::too_many_lines)]
    fn descend(
        &mut self,
        node: &mut LogicalPlan,
        predicates: Vec<Expression>,
    ) -> Descend<Self::Down, Self::Up> {
        let child_count = node.children().len();
        let schemas = child_schemas(node);
        let all_join_leaf = all_join_leaf_schemas(node);
        let own_schema = effective_schema(node);
        let names = node.base().base.output_names_shared().cloned().unwrap_or_default();
        let query_block_offset = node.base().base.query_block_offset();
        match node {
            // Go `LogicalSelection.PredicatePushDown` (`logical_selection.go:96`).
            LogicalPlan::Selection(op) => {
                let conditions = std::mem::take(&mut op.conditions);
                op.conditions = apply_predicate_simplification(self.ctx, conditions, false, None);
                let (can_push, cannot_push) =
                    super::LogicalSelection::split_set_get_var_func(&op.conditions);
                self.stash.push(PendingPredicates::Selection(cannot_push));
                let mut down = can_push;
                down.extend(predicates);
                Descend::Children(crate::fold::Downs::from_iter([down]))
            }
            // Go `LogicalProjection.PredicatePushDown` (`logical_projection.go:82`).
            LogicalPlan::Projection(op) => {
                if op
                    .exprs
                    .iter()
                    .any(tidb_expr::expr_util::predicates::has_assign_set_var_func)
                {
                    // `BaseLogicalPlan.PredicatePushDown(nil)`: nothing goes
                    // down and every predicate stays above.
                    self.stash.push(PendingPredicates::AddSelection(predicates));
                    return Descend::Children(crate::fold::Downs::from_iter([Vec::new()]));
                }
                let opts = SubstituteOptions::new(self.ctx.builder);
                let (can_push, cannot_push) =
                    op.break_down_predicates(&predicates, &own_schema, &opts);
                self.stash.push(PendingPredicates::AttachBelow(cannot_push));
                Descend::Children(crate::fold::Downs::from_iter([can_push]))
            }
            // Go `LogicalJoin.PredicatePushDown` (`logical_join.go:171`).
            LogicalPlan::Join(op) => {
                let opts = SubstituteOptions::new(self.ctx.builder);
                let left_schema = schemas.first().unwrap_or(&own_schema);
                let right_schema = schemas.get(1).unwrap_or(&own_schema);
                let split = op.predicate_push_down_local(
                    predicates,
                    left_schema,
                    right_schema,
                    &all_join_leaf,
                    &opts,
                    |conds, propagate_constant, valid| {
                        super::plan_context::apply_predicate_simplification_for_join(
                            self.ctx,
                            conds,
                            left_schema,
                            right_schema,
                            propagate_constant,
                            valid,
                        )
                    },
                    |join_conditions,
                     filter_conditions,
                     outer_schema,
                     inner_schema,
                     null_sensitive,
                     valid| {
                        super::join::propagate_constant_for_outer_join(
                            self.ctx,
                            join_conditions,
                            filter_conditions,
                            outer_schema,
                            inner_schema,
                            null_sensitive,
                            valid,
                        )
                    },
                    |conditions| super::join::propagate_constant(self.ctx, conditions, None),
                );
                if let Some(conds) = &split.dual_conditions {
                    if let Some(dual) =
                        conds_to_table_dual(self.ctx, conds, Some(&own_schema), query_block_offset)
                    {
                        *node = dual;
                        return Descend::Stop(Vec::new());
                    }
                }
                self.stash.push(PendingPredicates::AddSelection(split.ret));
                Descend::Children(crate::fold::Downs::from_iter([split.left_cond, split.right_cond]))
            }
            // Go method promotion: `LogicalApply` embeds `LogicalJoin`, so
            // `LogicalJoin.PredicatePushDown` wins over the embedded
            // `BaseLogicalPlan` method even though logical_apply.go does not
            // spell out another override.
            LogicalPlan::Apply(op) => {
                let opts = SubstituteOptions::new(self.ctx.builder);
                let left_schema = schemas.first().unwrap_or(&own_schema);
                let right_schema = schemas.get(1).unwrap_or(&own_schema);
                let split = op.join.predicate_push_down_local(
                    predicates,
                    left_schema,
                    right_schema,
                    &all_join_leaf,
                    &opts,
                    |conds, propagate_constant, valid| {
                        super::plan_context::apply_predicate_simplification_for_join(
                            self.ctx,
                            conds,
                            left_schema,
                            right_schema,
                            propagate_constant,
                            valid,
                        )
                    },
                    |join_conditions,
                     filter_conditions,
                     outer_schema,
                     inner_schema,
                     null_sensitive,
                     valid| {
                        super::join::propagate_constant_for_outer_join(
                            self.ctx,
                            join_conditions,
                            filter_conditions,
                            outer_schema,
                            inner_schema,
                            null_sensitive,
                            valid,
                        )
                    },
                    |conditions| super::join::propagate_constant(self.ctx, conditions, None),
                );
                if let Some(conds) = &split.dual_conditions {
                    if let Some(dual) =
                        conds_to_table_dual(self.ctx, conds, Some(&own_schema), query_block_offset)
                    {
                        *node = dual;
                        return Descend::Stop(Vec::new());
                    }
                }
                self.stash.push(PendingPredicates::AddSelection(split.ret));
                Descend::Children(crate::fold::Downs::from_iter([split.left_cond, split.right_cond]))
            }
            // Go `LogicalAggregation.PredicatePushDown`
            // (`logical_aggregation.go:113`).
            LogicalPlan::Aggregation(op) => {
                let opts = SubstituteOptions::new(self.ctx.builder);
                let (to_push, ret) = op.split_cond_for_aggregation(&own_schema, &predicates, &opts);
                self.stash.push(PendingPredicates::AddSelection(ret));
                Descend::Children(crate::fold::Downs::from_iter([to_push]))
            }
            // Go `LogicalWindow.PredicatePushDown` (`logical_window.go:112`).
            LogicalPlan::Window(op) => {
                let (can_push, cannot_push) = op.predicate_push_down(&predicates);
                self.stash
                    .push(PendingPredicates::AddSelection(cannot_push));
                Descend::Children(crate::fold::Downs::from_iter([can_push]))
            }
            // Go `LogicalUnionScan.PredicatePushDown`
            // (`logical_union_scan.go:70`).
            // The child's leftovers travel upward with the virtual-column
            // predicates (`retainedPredicates = append(retainedPredicates,
            // predicatesWithVCol...)`), so the parent Selection stays above
            // the union scan; the union scan's own conditions, for the added
            // rows only, are the predicates it pushed.
            LogicalPlan::UnionScan(op) => {
                let split = LogicalUnionScan::predicate_push_down(&predicates);
                op.conditions = split.without_virtual_column.clone();
                self.stash
                    .push(PendingPredicates::UnionScan(split.with_virtual_column));
                Descend::Children(crate::fold::Downs::from_iter([split.without_virtual_column]))
            }
            // Go `LogicalUnionAll.PredicatePushDown`
            // (`logical_union_all.go:66`): every branch gets the whole set and
            // nothing is retained above.
            LogicalPlan::UnionAll(_) | LogicalPlan::PartitionUnionAll(_) => {
                self.stash.push(PendingPredicates::AddSelection(
                    LogicalUnionAll::predicate_push_down_local(),
                ));
                Descend::Children(crate::fold::Downs::from_elem(predicates, child_count))
            }
            // Go `LogicalLimit.PredicatePushDown` (`logical_limit.go:73`) and
            // `LogicalMaxOneRow.PredicatePushDown`
            // (`logical_max_one_row.go:60`): both forbid every condition.
            LogicalPlan::Limit(_) => {
                self.stash.push(PendingPredicates::AddSelection(
                    LogicalLimit::predicate_push_down(predicates),
                ));
                Descend::Children(crate::fold::Downs::from_iter([Vec::new()]))
            }
            LogicalPlan::MaxOneRow(_) => {
                self.stash.push(PendingPredicates::AddSelection(
                    LogicalMaxOneRow::predicate_push_down(predicates),
                ));
                Descend::Children(crate::fold::Downs::from_iter([Vec::new()]))
            }
            // Go `LogicalExpand.PredicatePushDown` (`logical_expand.go:75`).
            LogicalPlan::Expand(op) => {
                let retained = op.predicate_push_down(predicates);
                self.stash.push(PendingPredicates::AddSelection(retained));
                Descend::Children(crate::fold::Downs::from_iter([Vec::new()]))
            }
            // Go `LogicalSequence.PredicatePushDown` (`logical_sequence.go:60`):
            // only the LAST child, which is the main query, sees them.
            LogicalPlan::Sequence(_) => {
                self.stash.push(PendingPredicates::PassThrough(Vec::new()));
                let mut downs: crate::fold::Downs<_> = crate::fold::Downs::from_elem(Vec::new(), child_count);
                if let Some(index) = super::LogicalSequence::predicate_push_down_child(child_count)
                {
                    if let Some(slot) = downs.get_mut(index) {
                        *slot = predicates;
                    }
                }
                Descend::Children(downs)
            }
            // Go `DataSource.PredicatePushDown` (`logical_datasource.go:185`).
            //
            // Go first simplifies the predicates, records ALL of them in
            // `AllConds`, and checks `Conds2TableDual` over that list BEFORE
            // splitting with
            // `expression.PushDownExprs(pushDownCtx, predicates, kv.UnSpecified)`.
            // The dual check has to come first: a constant-NULL comparison such
            // as `gt(cast(col), NULL)` is pushable, so checking only the
            // leftover would let it reach the scan instead of collapsing the
            // source to an empty `TableDual`.
            //
            // Admission uses the published statement policy before ranges and
            // statistics are derived for any datasource candidate.
            LogicalPlan::DataSource(op) => {
                let predicates = apply_predicate_simplification(self.ctx, predicates, true, None);
                // Go adds the `tidb_shard()` prefix for shard indexes here.
                let predicates = op.add_prefix_4_shard_indexes(
                    self.ctx.eval_context,
                    predicates,
                    self.ctx.estimator_options.regard_null_as_point,
                );
                if let Some(dual) = conds_to_table_dual(
                    self.ctx,
                    &predicates,
                    Some(&own_schema),
                    query_block_offset,
                ) {
                    *node = dual;
                    return Descend::Stop(Vec::new());
                }
                Descend::Stop(op.predicate_push_down_local(
                    predicates,
                    &self.ctx.expr_pushdown_blacklist,
                    self.ctx.in_explain_stmt.then_some(self.ctx.eval_context),
                ))
            }
            // Go `LogicalTableDual.PredicatePushDown`
            // (`logical_table_dual.go:73`).
            LogicalPlan::TableDual(_) => {
                Descend::Stop(LogicalTableDual::predicate_push_down(predicates))
            }
            // Go `LogicalMemTable.PredicatePushDown` (`logical_mem_table.go:62`).
            LogicalPlan::MemTable(op) => Descend::Stop(op.predicate_push_down(
                self.ctx.eval_context,
                &own_schema,
                &names,
                predicates,
            )),
            // Go `LogicalShow.PredicatePushDown` (`logical_show.go:118`).
            LogicalPlan::Show(op) => {
                Descend::Stop(op.predicate_push_down(&own_schema, &names, predicates))
            }
            // Go `LogicalCTE.PredicatePushDown` (`logical_cte.go:96`). The
            // predicates still remain above this reference, while a resolved
            // CNF copy is accumulated on the shared class so its seed can be
            // optimized once against the DNF of every consumer.
            LogicalPlan::CTE(op) => {
                use super::cte::CtePredicatePushDown;

                // A storage-only CTE is a `LogicalSequence` producer, and Go's
                // `LogicalSequence.PredicatePushDown` pushes into the last
                // child only: Go never runs this body for it, so it records
                // nothing on the shared class (the consumers' predicates
                // alone shape the seed's Selection).
                if op.only_used_as_storage {
                    return Descend::Stop(predicates);
                }
                let decision = op.predicate_push_down(&predicates);
                let mut seed_predicates: Option<Vec<Expression>> = None;
                if let Some(class) = &op.cte {
                    let mut class = class.write().unwrap();
                    let recorded = match decision {
                        CtePredicatePushDown::Unsupported => None,
                        CtePredicatePushDown::RecordAlwaysTrue => {
                            Some(Expression::Constant(Constant::new_one()))
                        }
                        CtePredicatePushDown::Record(predicates) => compose_cnf_condition(
                            predicates
                                .into_iter()
                                .map(|predicate| {
                                    tidb_planner_core_rule_util::resolve_expr_and_replace(
                                        &predicate,
                                        &class.column_map,
                                    )
                                })
                                .collect(),
                        ),
                    };
                    if let Some(recorded) = recorded {
                        // The seed's subtree receives the translated copy: GO
                        // pushes the consumer predicates THROUGH the CTE
                        // boundary into the seed (q1's seed-scan Selection
                        // with not(isnull(sr_store_sk)) at the seed's own row
                        // count), while the predicates also remain above this
                        // reference (q1's consumer-level Selections).
                        seed_predicates = Some(vec![recorded.clone()]);
                        class.push_down_predicates.push(recorded);
                    }
                }
                // Go returns `predicates` unchanged in EVERY branch of
                // `LogicalCTE.PredicatePushDown`: the predicates remain above
                // the reference, and the copy recorded on the shared class is
                // consumed later by `LogicalCTE.DeriveStats`, which attaches
                // the DNF-extracted Selection above the seed and re-optimises
                // it (planner_bridge `optimize_cte_class`). Descending here
                // is impossible anyway: a reference node has no children, so
                // the fold would resize the child predicates away and drop
                // both the copy and the parent's Selection.
                let _ = seed_predicates;
                Descend::Stop(predicates)
            }
            // Go's base body: everything goes to `children[0]`, nothing comes
            // back up.
            base_arms![
                Sort,
                TopN,
                Lock,
                CTETable,
                TiKVSingleGather,
                TableScan,
                IndexScan,
                ShowDDLJobs,
            ] => {
                self.stash.push(PendingPredicates::AddSelection(Vec::new()));
                if child_count == 0 {
                    self.stash.pop();
                    return Descend::Stop(predicates);
                }
                let mut downs: crate::fold::Downs<_> = crate::fold::Downs::from_elem(Vec::new(), child_count);
                downs[0] = predicates;
                Descend::Children(downs)
            }
        }
    }

    fn ascend(
        &mut self,
        mut node: LogicalPlan,
        child_ups: crate::fold::Ups<Self::Up>,
    ) -> (LogicalPlan, Self::Up) {
        let Some(pending) = self.stash.pop() else {
            return (node, Vec::new());
        };
        let query_block_offset = node.base().base.query_block_offset();
        match pending {
            PendingPredicates::AddSelection(ret) => {
                let children = node.base_mut().take_children();
                let rebuilt = children
                    .into_iter()
                    .zip(child_ups)
                    .map(|(child, leftover)| {
                        add_selection(self.ctx, child, leftover, query_block_offset)
                    })
                    .collect();
                node.set_children(rebuilt);
                match update_join_equal_conditions_in_plan(self.ctx, &mut node) {
                    Ok(true) => {
                        // Go calls `BuildKeyInfoPortal(p)` immediately after
                        // `updateEQCond`; the inserted projections changed the
                        // schemas and key identities this join consumes.
                        node =
                            build_key_info_portal_with_allocator(node, self.ctx.column_allocator);
                    }
                    Ok(false) => {}
                    Err(error) => self.failure.record(error),
                }
                if let LogicalPlan::Join(join) = node {
                    node = join.semi_join_rewrite(self.ctx);
                }
                (node, ret)
            }
            PendingPredicates::UnionScan(_) if matches!(node.children(), [LogicalPlan::TableDual(_)]) => {
                let dual = node.base_mut().take_children().remove(0);
                (dual, Vec::new())
            }
            PendingPredicates::PassThrough(mut extra) | PendingPredicates::UnionScan(mut extra) => {
                let mut up: Vec<Expression> = child_ups.into_iter().flatten().collect();
                up.append(&mut extra);
                (node, up)
            }
            PendingPredicates::AttachBelow(extra) => {
                let children = node.base_mut().take_children();
                let rebuilt = children
                    .into_iter()
                    .zip(child_ups)
                    .map(|(child, leftover)| {
                        add_selection(self.ctx, child, leftover, query_block_offset)
                    })
                    .collect();
                node.set_children(rebuilt);
                (node, extra)
            }
            PendingPredicates::Selection(cannot_push) => {
                let mut ret: Vec<Expression> = child_ups.into_iter().flatten().collect();
                ret.extend(cannot_push);
                let own_schema = effective_schema(&node);
                if ret.is_empty() {
                    // Go: `p.Conditions = p.Conditions[:0]; return nil, child`.
                    let mut children = node.base_mut().take_children();
                    if children.is_empty() {
                        return (node, Vec::new());
                    }
                    let child = children.remove(0);
                    node.dismantle();
                    return (child, Vec::new());
                }
                let simplified = apply_predicate_simplification(self.ctx, ret, true, None);
                if let Some(dual) = conds_to_table_dual(
                    self.ctx,
                    &simplified,
                    Some(&own_schema),
                    query_block_offset,
                ) {
                    node.dismantle();
                    return (dual, Vec::new());
                }
                if let LogicalPlan::Selection(op) = &mut node {
                    op.conditions = simplified;
                }
                (node, Vec::new())
            }
        }
    }
}

/// Go `base.LogicalPlan.PredicatePushDown(predicates)` over a whole tree, Go
/// rule #13's body.
///
/// Returns the rewritten plan, the predicates that could not be pushed at all,
/// and the first failure any operator recorded — see [`super::fold`] for why
/// the failure travels beside the plan rather than instead of it.
#[must_use]
pub fn predicate_push_down(
    ctx: &RuleContext<'_>,
    plan: LogicalPlan,
    predicates: Vec<Expression>,
) -> (LogicalPlan, Vec<Expression>, Option<PlanError>) {
    let mut rewrite = PredicatePushDown {
        ctx,
        failure: RewriteFailure::default(),
        stash: Vec::new(),
    };
    let (plan, remaining) = fold_owned(&mut rewrite, plan, predicates);
    (plan, remaining, rewrite.failure.take())
}

// ***************************************************************************
// Column pruning — Go rules #1 and #29, `rule.ColumnPruner`
// ***************************************************************************

/// What an operator's `descend` left for its `ascend`.
enum PendingColumns {
    /// Nothing to do on the way up.
    Nothing,
    /// `LogicalJoin` / `LogicalApply`: re-merge the two child schemas and
    /// inline-project down to the parent's set.
    MergeSchema(Vec<Column>),
    /// `LogicalLimit`: rebuild this operator's schema from the pruned child's.
    RebuildFromChild(Vec<Column>),
    /// `LogicalProjection`: replace this node by its child when every
    /// projected expression was pruned away.
    ProjectionEmptied,
    /// `LogicalWindow` / `LogicalTopN`: rebuild the schema from the pruned
    /// child plus the columns snapshotted on the way down — the parent's set
    /// for a TopN, this window's own result columns for a window.
    RebuildWithOwnColumns(Vec<Column>),
    /// `LogicalUnionAll`: add Go's identity projection above a child that
    /// retained condition-only columns after the union schema was pruned.
    RepairUnionChildren(bool),
    /// `DataSource` under an enforced MPP plan: a projection of the parent's
    /// columns goes above a source that keeps more for its filters.
    ProjectParentColumns(Vec<Column>),
}

struct PruneColumns<'a, 'ctx> {
    ctx: &'a RuleContext<'ctx>,
    failure: RewriteFailure,
    stash: Vec<PendingColumns>,
}

impl PruneColumns<'_, '_> {
    #[allow(clippy::too_many_lines)]
    fn descend_with_schema(
        &mut self,
        node: &mut LogicalPlan,
        parent_used_cols: Vec<Column>,
        own_schema: &mut std::sync::Arc<Schema>,
    ) -> Descend<Vec<Column>, ()> {
        let child_count = node.children().len();
        let child_is_table_dual =
            matches!(node.children().first(), Some(LogicalPlan::TableDual(_)));
        let schemas = child_schemas(node);
        // Go `LogicalApply.PruneColumns` (`logical_apply.go:112`) drops a
        // scalar subquery's left outer apply whose inner columns nothing
        // uses, and prunes the outer child in its place with the parent's
        // columns; the inner child is never pruned.
        let eliminate_apply = matches!(
            &*node,
            LogicalPlan::Apply(op) if op.can_eliminate_apply(
                self.ctx.allow_eliminate_apply,
                op.join.extract_used_cols(&parent_used_cols).1.is_empty(),
            )
        );
        if eliminate_apply {
            let mut children = node.base_mut().take_children();
            let outer = children.remove(0);
            std::mem::replace(node, outer).dismantle();
            for inner in children {
                inner.dismantle();
            }
            return Descend::Reenter(parent_used_cols);
        }
        match node {
            // Go `LogicalSelection.PruneColumns` (`logical_selection.go:127`).
            LogicalPlan::Selection(op) => {
                self.stash.push(PendingColumns::Nothing);
                Descend::Children(crate::fold::Downs::from_iter([op.child_used_cols(&parent_used_cols)]))
            }
            // Go `LogicalProjection.PruneColumns` (`logical_projection.go:105`).
            LogicalPlan::Projection(op) => {
                // Go's `LogicalTableDual` escape: an all-pruned projection
                // over a dual is KEPT and reset to a single zero column,
                // because the dual owns no output columns of its own. Go
                // returns `p, nil` there, so the dual is not pruned either.
                if !op.exprs.is_empty()
                    && child_is_table_dual
                    && op.all_outputs_pruned(&parent_used_cols, &**own_schema)
                {
                    let zero = Expression::Constant(Constant::new_zero());
                    let ret_type = zero.static_type().cloned().unwrap_or_else(|| {
                        tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Tiny)
                    });
                    op.exprs.truncate(1);
                    op.exprs[0] = zero;
                    let column = Column::new(self.ctx.column_allocator.alloc(), ret_type);
                    std::sync::Arc::make_mut(own_schema).columns.truncate(1);
                    std::sync::Arc::make_mut(own_schema).columns[0] = column;
                    
                    return Descend::Stop(());
                }
                let (child_used, emptied) =
                    op.prune_columns_local(&parent_used_cols, std::sync::Arc::make_mut(own_schema));
                
                self.stash.push(if emptied {
                    PendingColumns::ProjectionEmptied
                } else {
                    PendingColumns::Nothing
                });
                Descend::Children(crate::fold::Downs::from_iter([child_used]))
            }
            // Go `LogicalJoin.PruneColumns` (`logical_join.go:339`).
            LogicalPlan::Join(op) => {
                let (left, right) = op.extract_used_cols(&parent_used_cols);
                self.stash
                    .push(PendingColumns::MergeSchema(parent_used_cols));
                Descend::Children(crate::fold::Downs::from_iter([left, right]))
            }
            // Go `LogicalApply.PruneColumns` (`logical_apply.go:118`).
            LogicalPlan::Apply(op) => {
                let (outer, inner) = op.join.extract_used_cols(&parent_used_cols);
                self.stash
                    .push(PendingColumns::MergeSchema(parent_used_cols));
                Descend::InnerFirst { outer, inner }
            }
            // Go `LogicalAggregation.PruneColumns` (`logical_aggregation.go:113`).
            LogicalPlan::Aggregation(op) => {
                let child_used = op.prune_columns_local(&parent_used_cols, std::sync::Arc::make_mut(own_schema));
                // The local helper marks its repair output; Go allocates it
                // from the statement's plan-column sequence at this point.
                for column in &mut std::sync::Arc::make_mut(own_schema).columns {
                    if column.unique_id == i64::MIN {
                        column.unique_id = self.ctx.column_allocator.alloc();
                    }
                }
                
                self.stash.push(PendingColumns::Nothing);
                Descend::Children(crate::fold::Downs::from_iter([child_used]))
            }
            // Go `LogicalSort.PruneColumns` (`logical_sort.go:66`).
            LogicalPlan::Sort(op) => {
                self.stash.push(PendingColumns::Nothing);
                Descend::Children(crate::fold::Downs::from_iter([op.prune_columns_local(parent_used_cols)]))
            }
            // Go `LogicalTopN.PruneColumns` (`logical_top_n.go:79`).
            LogicalPlan::TopN(op) => {
                let child_used = op.prune_columns_local(parent_used_cols.clone());
                self.stash
                    .push(PendingColumns::RebuildWithOwnColumns(parent_used_cols));
                Descend::Children(crate::fold::Downs::from_iter([child_used]))
            }
            // Go `LogicalLimit.PruneColumns` (`logical_limit.go:85`), whose
            // schema is rebuilt from the pruned child on the way up.
            LogicalPlan::Limit(_) => {
                self.stash
                    .push(PendingColumns::RebuildFromChild(parent_used_cols.clone()));
                Descend::Children(crate::fold::Downs::from_iter([parent_used_cols]))
            }
            // Go `LogicalWindow.PruneColumns` (`logical_window.go:352`).
            LogicalPlan::Window(op) => {
                let window_columns = op.get_window_result_columns(&**own_schema).to_vec();
                let child_used = op.prune_columns_local(&parent_used_cols, &**own_schema);
                self.stash
                    .push(PendingColumns::RebuildWithOwnColumns(window_columns));
                Descend::Children(crate::fold::Downs::from_iter([child_used]))
            }
            // Go `LogicalExpand.PruneColumns` (`logical_expand.go:95`).
            LogicalPlan::Expand(op) => {
                let widened = op.prune_columns_local(&parent_used_cols);
                LogicalExpand::prune_schema(std::sync::Arc::make_mut(own_schema), &widened);
                
                self.stash.push(PendingColumns::Nothing);
                Descend::Children(crate::fold::Downs::from_iter([widened]))
            }
            // Go `LogicalUnionScan.PruneColumns` (`logical_union_scan.go:88`).
            // Go's `LogicalUnionScan.Schema()` dynamically delegates to its
            // child, so use the child's live schema (which may have gained
            // `_tidb_tid` from `buildSelectLock` after `UnionScan` was built).
            LogicalPlan::UnionScan(op) => {
                let child_schema = op
                    .base
                    .children()
                    .first()
                    .and_then(used_column_schema)
                    .unwrap_or(&**own_schema);
                let child_used = op.prune_columns_local(&parent_used_cols, child_schema);
                self.stash
                    .push(PendingColumns::RebuildFromChild(parent_used_cols));
                Descend::Children(crate::fold::Downs::from_iter([child_used]))
            }
            // Go `LogicalLock.PruneColumns` (`logical_lock.go:76`).
            LogicalPlan::Lock(op) => {
                self.stash.push(PendingColumns::Nothing);
                Descend::Children(crate::fold::Downs::from_iter([op.prune_columns_local(parent_used_cols)]))
            }
            // Go `LogicalUnionAll.PruneColumns` (`logical_union_all.go:59`).
            LogicalPlan::UnionAll(_) | LogicalPlan::PartitionUnionAll(_) => {
                let pruning =
                    LogicalUnionAll::prune_columns_local(&parent_used_cols, std::sync::Arc::make_mut(own_schema));
                
                self.stash
                    .push(PendingColumns::RepairUnionChildren(pruning.has_been_used));
                Descend::Children(crate::fold::Downs::from_elem(pruning.child_used_cols, child_count))
            }
            // Go `LogicalMemTable.PruneColumns` (`logical_mem_table.go:80`).
            LogicalPlan::MemTable(op) => {
                let pruned = op.prune_columns(std::sync::Arc::make_mut(own_schema), &parent_used_cols);
                
                // Go deletes the output name with each pruned column, which
                // keeps the names aligned for the extractor's `findColumn`.
                if !pruned.is_empty() {
                    let mut names = node.base().base.output_names().to_vec();
                    for position in pruned {
                        if position < names.len() {
                            names.remove(position);
                        }
                    }
                    node.base_mut().base.set_output_names(names);
                }
                Descend::Stop(())
            }
            // Go `LogicalTableDual.PruneColumns` (`logical_table_dual.go:80`).
            LogicalPlan::TableDual(_) => {
                LogicalTableDual::prune_columns(std::sync::Arc::make_mut(own_schema), &parent_used_cols);
                
                Descend::Stop(())
            }
            // Go `DataSource.PruneColumns` (`logical_datasource.go:200`).
            //
            // NARROWING: when pruning empties the schema Go forces one handle
            // column back in, which needs the catalogue's handle definition;
            // the local half reports the emptied case and the repair is the
            // catalogue-owning batch's.
            LogicalPlan::DataSource(op) => {
                let add_one_handle =
                    op.prune_columns_local(&parent_used_cols, std::sync::Arc::make_mut(own_schema));
                // The refresh reads the pruned schema, whose positions are
                // those of the pruned column list.
                op.base.base.set_schema_shared(Some(own_schema.clone()));
                op.refresh_single_scan_of_index_paths(self.ctx.opt_prefix_index_single_scan);
                // The data source holds all the filters on this table, and
                // the columns they use stay in its schema even if its parent
                // does not need them, so a projection prunes them. Limited to
                // MPP tasks, because TiKV can't benefit from it. If the parent
                // needs no column, the smallest one is kept without one.
                if !add_one_handle
                    && own_schema.len() > parent_used_cols.len()
                    && !parent_used_cols.is_empty()
                    && self.ctx.mpp_enforced
                    && op.has_tiflash_replica_info()
                {
                    self.stash.push(PendingColumns::ProjectParentColumns(parent_used_cols));
                    return Descend::Children(crate::fold::Downs::new());
                }
                Descend::Stop(())
            }
            // Go `LogicalCTE.PruneColumns` (`logical_cte.go:132`), whose whole
            // body is `return p, nil` — the seed is optimized as its own plan.
            LogicalPlan::CTE(_) => Descend::Stop(()),
            // Go `LogicalSequence.PruneColumns` (`logical_sequence.go:70`):
            // only the last child is pruned.
            LogicalPlan::Sequence(_) => {
                self.stash.push(PendingColumns::Nothing);
                let mut downs: crate::fold::Downs<Vec<Column>> = schemas
                    .iter()
                    .map(|schema| schema.columns.clone())
                    .collect();
                if let Some(index) = super::LogicalSequence::prune_columns_child(child_count) {
                    if let Some(slot) = downs.get_mut(index) {
                        *slot = parent_used_cols;
                    }
                }
                Descend::Children(downs)
            }
            // Go's base body (`base_logical_plan.go:171`): forward the set to
            // `children[0]` unchanged.
            base_arms![
                MaxOneRow,
                CTETable,
                TiKVSingleGather,
                TableScan,
                IndexScan,
                Show,
                ShowDDLJobs,
            ] => {
                if child_count == 0 {
                    return Descend::Stop(());
                }
                self.stash.push(PendingColumns::Nothing);
                let mut downs: crate::fold::Downs<_> = crate::fold::Downs::from_elem(Vec::new(), child_count);
                downs[0] = parent_used_cols;
                Descend::Children(downs)
            }
        }
    }
}

impl OwnedRewrite for PruneColumns<'_, '_> {
    type Down = Vec<Column>;
    type Up = ();

    fn descend(
        &mut self,
        node: &mut LogicalPlan,
        parent_used_cols: Vec<Column>,
    ) -> Descend<Self::Down, Self::Up> {
        // The node's own schema handle is taken out for the whole descent so
        // pruning changes it in place (Go changes `p.Schema()` itself);
        // copying it per node was a schema copy per node per pass. Only the
        // passed handle is read below, never the node's.
        // Operators whose arms prune through the passed handle give theirs
        // up for the descent; the others change their own schema through
        // `self` and keep it, and the passed handle is a clone written back
        // only when an arm changed it.
        let had_schema = node.schema_shared().is_some();
        let takes = matches!(
            node,
            LogicalPlan::Projection(_)
                | LogicalPlan::Aggregation(_)
                | LogicalPlan::Window(_)
                | LogicalPlan::UnionScan(_)
                | LogicalPlan::UnionAll(_)
                | LogicalPlan::PartitionUnionAll(_)
                | LogicalPlan::MemTable(_)
                | LogicalPlan::TableDual(_)
                | LogicalPlan::DataSource(_)
        );
        let (mut own_schema, original) = if takes {
            (node.base_mut().base.take_schema_shared().unwrap_or_default(), None)
        } else {
            let own = effective_schema(node);
            (std::sync::Arc::clone(&own), Some(own))
        };
        let descend = self.descend_with_schema(node, parent_used_cols, &mut own_schema);
        // A `Reenter` replaced the node by its child, whose own schema
        // stayed in place; the taken one belonged to the dropped node.
        let changed = original.as_ref().is_none_or(|original| !std::sync::Arc::ptr_eq(original, &own_schema));
        if had_schema && changed && !matches!(descend, Descend::Reenter(_)) {
            node.base_mut().base.set_schema_shared(Some(own_schema));
        }
        descend
    }

    fn inner_rewritten(
        &mut self,
        node: &mut LogicalPlan,
        outer: &LogicalPlan,
        inner: &mut LogicalPlan,
        outer_down: &mut Self::Down,
    ) {
        if let LogicalPlan::Apply(op) = node {
            op.refresh_cor_cols(outer, inner, outer_down);
        }
    }

    fn ascend(
        &mut self,
        mut node: LogicalPlan,
        _child_ups: crate::fold::Ups<Self::Up>,
    ) -> (LogicalPlan, Self::Up) {
        let Some(pending) = self.stash.pop() else {
            return (node, ());
        };
        let schemas = child_schemas(&node);
        match pending {
            PendingColumns::Nothing => (node, ()),
            PendingColumns::ProjectParentColumns(parent_used_cols) => {
                let base = &node.base().base;
                let mut projection = LogicalProjection::new(
                    BaseLogicalPlan::new(self.ctx.allocator, LogicalProjection::TYPE, base.query_block_offset()),
                    parent_used_cols.iter().cloned().map(Expression::Column).collect(),
                );
                projection.base.base.set_stats_shared(base.stats_shared().cloned());
                projection.base.base.set_schema(Some(Schema::new(parent_used_cols)));
                projection.base.set_children(vec![node]);
                (LogicalPlan::Projection(Box::new(projection)), ())
            }
            PendingColumns::ProjectionEmptied => {
                // Go: "If its columns are all pruned, we directly use its
                // child." (`logical_projection.go:139`)
                let mut children = node.base_mut().take_children();
                if children.is_empty() {
                    return (node, ());
                }
                let child = children.remove(0);
                node.dismantle();
                (child, ())
            }
            PendingColumns::MergeSchema(parent_used_cols) => {
                // Go `p.MergeSchema()` (`BuildLogicalJoinSchema`) then, for a
                // join only, `p.InlineProjection(parentUsedCols)`. A
                // left-outer-semi join re-appends its marker column before
                // inlining (`logical_join.go:339`), which is what keeps the
                // appended boolean alive after pruning. `LogicalApply`
                // (`logical_apply.go:140`) stops at `MergeSchema`: its
                // executor emits every column of both children.
                let own_schema = node.base().base.schema().cloned();
                if let LogicalPlan::Apply(op) = &node {
                    let schema =
                        build_logical_join_schema(op.join.join_type, &schemas, own_schema.as_ref());
                    set_own_schema(&mut node, std::sync::Arc::new(schema));
                    return (node, ());
                }
                let mut parent_used_cols = parent_used_cols;
                let mut schema = match &node {
                    LogicalPlan::Join(op) => {
                        build_logical_join_schema(op.join_type, &schemas, own_schema.as_ref())
                    }
                    LogicalPlan::Apply(op) => {
                        build_logical_join_schema(op.join.join_type, &schemas, own_schema.as_ref())
                    }
                    _ => {
                        let mut merged = Vec::new();
                        for schema in &schemas {
                            merged.extend(schema.columns.iter().cloned());
                        }
                        Schema::new(merged)
                    }
                };
                if matches!(
                    &node,
                    LogicalPlan::Join(op)
                        if matches!(
                            op.join_type,
                            LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi
                        )
                ) || matches!(
                    &node,
                    LogicalPlan::Apply(op)
                        if matches!(
                            op.join.join_type,
                            LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi
                        )
                ) {
                    if let Some(last) = schema.columns.last().cloned() {
                        parent_used_cols.push(last);
                    }
                }
                schema_producer::inline_projection(&mut schema, &parent_used_cols);
                set_own_schema(&mut node, std::sync::Arc::new(schema));
                (node, ())
            }
            PendingColumns::RebuildFromChild(parent_used_cols) => {
                // Go `LogicalLimit.PruneColumns` indexes `p.Children()[0]`
                // (`logical_limit.go:87`); a childless node panics there.
                let child_schema = schemas
                    .first()
                    .cloned()
                    .expect("column pruning requires the child schema");
                if let LogicalPlan::Limit(op) = &mut node {
                    op.prune_columns_local(&parent_used_cols, &child_schema);
                } else if matches!(node, LogicalPlan::UnionScan(_)) {
                    // Go's `LogicalUnionScan` has no schema of its own: it
                    // reads its child's, which keeps the handle and partition
                    // id columns the union scan asked the child to retain.
                    set_own_schema(&mut node, child_schema);
                } else {
                    let mut schema = child_schema;
                    schema_producer::inline_projection(std::sync::Arc::make_mut(&mut schema), &parent_used_cols);
                    set_own_schema(&mut node, schema);
                }
                (node, ())
            }
            PendingColumns::RebuildWithOwnColumns(snapshot) => {
                // Same Go `Children()[0]` boundary as `RebuildFromChild`.
                let child_schema = schemas
                    .first()
                    .cloned()
                    .expect("column pruning requires the child schema");
                let rebuilt = match &mut node {
                    LogicalPlan::TopN(op) => {
                        Some(op.rebuild_schema_after_pruning(&snapshot, &child_schema))
                    }
                    LogicalPlan::Window(op) => {
                        Some(op.rebuild_schema_after_pruning(&child_schema, &snapshot))
                    }
                    // Only those two operators ever stash this shape.
                    other => {
                        debug_assert!(false, "unexpected rebuild for {}", other.base().base.tp());
                        None
                    }
                };
                if let Some(schema) = rebuilt {
                    set_own_schema(&mut node, std::sync::Arc::new(schema));
                }
                (node, ())
            }
            PendingColumns::RepairUnionChildren(has_been_used) => {
                if !has_been_used {
                    return (node, ());
                }
                let Some(schema) = node.schema().cloned() else {
                    return (node, ());
                };
                let query_block_offset = node.base().base.query_block_offset();
                let children = node.base_mut().take_children();
                let children = children
                    .into_iter()
                    .map(|child| {
                        if !LogicalUnionAll::child_needs_pruning_projection(
                            schema.columns.len(),
                            child
                                .schema()
                                .map_or(0, |child_schema| child_schema.columns.len()),
                        ) {
                            return child;
                        }
                        let expressions = schema
                            .columns
                            .iter()
                            .cloned()
                            .map(Expression::Column)
                            .collect();
                        let mut projection = LogicalProjection::new(
                            BaseLogicalPlan::new(
                                self.ctx.allocator,
                                LogicalProjection::TYPE,
                                query_block_offset,
                            ),
                            expressions,
                        );
                        projection.base.base.set_schema(Some(schema.clone()));
                        projection.base.set_children(vec![child]);
                        LogicalPlan::Projection(Box::new(projection))
                    })
                    .collect();
                node.set_children(children);
                (node, ())
            }
        }
    }
}

/// Go `base.LogicalPlan.PruneColumns(parentUsedCols)` over a whole tree, Go
/// rules #1 and #29's body.
#[must_use]
pub fn prune_columns(
    ctx: &RuleContext<'_>,
    plan: LogicalPlan,
    parent_used_cols: Vec<Column>,
) -> (LogicalPlan, Option<PlanError>) {
    let mut rewrite = PruneColumns {
        ctx,
        failure: RewriteFailure::default(),
        stash: Vec::new(),
    };
    let (plan, ()) = fold_owned(&mut rewrite, plan, parent_used_cols);
    (plan, rewrite.failure.take())
}

// ***************************************************************************
// TopN pushdown — Go rule #21, `PushDownTopNOptimizer`
// ***************************************************************************

/// What an operator's `descend` left for its `ascend`.
enum PendingTopN {
    /// Nothing to re-attach; the TopN travelled into the child, or there was
    /// none.
    Nothing,
    /// Re-attach this TopN ABOVE the node on the way up — Go's
    /// `topN.AttachChild(p)`.
    Reattach(Box<LogicalTopN>),
    /// Go `topnEliminated` WITH order (`logical_join.go:456-463`): an outer
    /// join absorbed a by-item TopN whose inner side is unique, so only the
    /// ORDER survives above the join as a plain `LogicalSort`.
    ReattachAsSort(Vec<ByItems>),
    /// Go bodies that RETURN THE CHILD (`LogicalLimit.PushDownTopN`,
    /// `LogicalSort.PushDownTopN`): this operator disappears; an optional
    /// TopN re-attaches above the surviving child.
    ReplaceWithChild(Option<Box<LogicalTopN>>),
}

struct PushDownTopN<'a> {
    stash: Vec<PendingTopN>,
    allocator: &'a tidb_planner_core_base::PlanIdAllocator,
    /// Go `SCtx().GetExprCtx()`: the builder the projection arm substitutes
    /// and constant-folds by-items through.
    builder: &'a dyn tidb_expr::expr_util::builder::FunctionBuilder,
}

impl PushDownTopN<'_> {
    /// Go `LogicalJoin.PushDownTopN`, which `LogicalApply` is promoted.
    fn push_down_topn_to_join(
        &mut self,
        op: &super::LogicalJoin,
        topn: Option<Box<LogicalTopN>>,
        child_count: usize,
    ) -> Descend<Option<Box<LogicalTopN>>, ()> {
        let outer_idx = match op.join_type {
            LogicalJoinType::LeftOuter
            | LogicalJoinType::LeftOuterSemi
            | LogicalJoinType::AntiLeftOuterSemi => Some(0usize),
            LogicalJoinType::RightOuter => Some(1usize),
            LogicalJoinType::Inner
            | LogicalJoinType::Semi
            | LogicalJoinType::AntiSemi
            | LogicalJoinType::FullOuter => None,
        };
        let Some(outer_idx) = outer_idx else {
            self.stash.push(match topn {
                Some(inner_topn) => PendingTopN::Reattach(inner_topn),
                None => PendingTopN::Nothing,
            });
            return Descend::Children(crate::fold::Downs::from_elem(None, child_count));
        };
        let Some(topn) = topn else {
            self.stash.push(PendingTopN::Nothing);
            return Descend::Children(crate::fold::Downs::from_elem(None, child_count));
        };
        let topn = *topn;
        let children = op.base.children();
        let child_schema = children
            .get(outer_idx)
            .and_then(super::LogicalPlan::schema)
            .map(|schema| schema.to_owned());
        // "for _, by := range topN.ByItems": every by-item column must
        // survive in the preserved child's schema, else the TopN
        // cannot enter that child and just re-attaches above.
        let by_item_cols_fit_child = child_schema.as_ref().is_some_and(|schema| {
            topn.by_items.iter().all(|item| {
                column_refs(&item.expr)
                    .iter()
                    .all(|col| schema.contains(col))
            })
        });
        if !by_item_cols_fit_child {
            self.stash.push(PendingTopN::Reattach(Box::new(topn)));
            if child_count == 0 {
                return Descend::Stop(());
            }
            return Descend::Children(crate::fold::Downs::from_elem(None, child_count));
        }
        let inner_idx = 1 - outer_idx;
        let (left_keys, right_keys, _is_null_eq, has_null_eq) = op.get_join_keys();
        let inner_keys = if outer_idx == 0 {
            right_keys
        } else {
            left_keys
        };
        let inner_unique = children
            .get(inner_idx)
            .and_then(super::LogicalPlan::schema)
            .is_some_and(|schema| {
                schema.is_unique(true, &inner_keys)
                    || (!has_null_eq && schema.is_unique(false, &inner_keys))
            });
        let (count, offset) = if inner_unique {
            (topn.count, topn.offset)
        } else {
            (topn.count + topn.offset, 0)
        };
        let mut pushed = topn.clone();
        pushed.count = count;
        pushed.offset = offset;
        self.stash
            .push(if inner_unique && topn.by_items.is_empty() {
                PendingTopN::Nothing
            } else if inner_unique {
                PendingTopN::ReattachAsSort(topn.by_items.clone())
            } else {
                PendingTopN::Reattach(Box::new(topn))
            });
        if child_count == 0 {
            return Descend::Stop(());
        }
        let mut downs: crate::fold::Downs<Option<Box<LogicalTopN>>> = crate::fold::Downs::from_elem(None, child_count);
        if let Some(slot) = downs.get_mut(outer_idx) {
            *slot = Some(Box::new(pushed));
        }
        Descend::Children(downs)
    }
}

impl OwnedRewrite for PushDownTopN<'_> {
    type Down = Option<Box<LogicalTopN>>;
    type Up = ();

    fn descend(
        &mut self,
        node: &mut LogicalPlan,
        topn: Self::Down,
    ) -> Descend<Self::Down, Self::Up> {
        let child_count = node.children().len();
        match node {
            // Go `LogicalSort.PushDownTopN` (`logical_sort.go:88`): a Sort with
            // a TopN above it is ABSORBED by that TopN, which takes the Sort's
            // order when it has none of its own.
            LogicalPlan::Sort(op) => {
                // "if topN == nil" the base body keeps the sort; otherwise the
                // SORT ITSELF disappears — its order merges into an incoming
                // limit-shaped TopN, and a real TopN simply swallows it
                // ("If a TopN is pushed down, this sort is useless.").
                match topn {
                    None => {
                        self.stash.push(PendingTopN::Nothing);
                        Descend::Children(crate::fold::Downs::from_iter([None]))
                    }
                    Some(mut incoming) => {
                        if incoming.is_limit() {
                            incoming.by_items = op.by_items.clone();
                        }
                        // Go returns `ls.Children()[0].PushDownTopN(topN)`:
                        // the Sort disappears and the TopN keeps travelling
                        // through the child instead of being reattached to an
                        // untouched subtree.
                        self.stash.push(PendingTopN::ReplaceWithChild(None));
                        Descend::Children(crate::fold::Downs::from_iter([Some(incoming)]))
                    }
                }
            }
            // Go `LogicalLimit.PushDownTopN` (`logical_limit.go:106`): the
            // limit CONVERTS to a TopN and travels INTO the child; only an
            // incoming TopN from above re-attaches here. The limit operator
            // itself never survives.
            LogicalPlan::Limit(op) => {
                let converted = op.convert_to_top_n(self.allocator);
                // Go returns the CONVERTED-and-pushed CHILD in every case —
                // the limit operator itself never survives.
                self.stash.push(PendingTopN::ReplaceWithChild(topn));
                Descend::Children(crate::fold::Downs::from_elem(Some(Box::new(converted)), child_count.max(1)))
            }
            // Go `LogicalUnionAll.PushDownTopN` (`logical_union_all.go:159`): a
            // COPY that keeps `count + offset` rows enters each branch, and the
            // original stays above. Go builds each branch's copy with its own
            // `LogicalTopN{...}.Init`, so every copy draws a plan id.
            LogicalPlan::UnionAll(_) | LogicalPlan::PartitionUnionAll(_) => match topn {
                Some(topn) => {
                    let per_child = (0..child_count)
                        .map(|_| {
                            Some(Box::new(LogicalUnionAll::push_down_topn_for_child(
                                &topn,
                                self.allocator,
                            )))
                        })
                        .collect();
                    self.stash.push(PendingTopN::Reattach(topn));
                    Descend::Children(per_child)
                }
                None => {
                    self.stash.push(PendingTopN::Nothing);
                    Descend::Children(crate::fold::Downs::from_elem(None, child_count))
                }
            },
            // Go `LogicalLock.PushDownTopN` (`logical_lock.go:96`): a lock TiDB
            // does not implement lets the TopN through.
            LogicalPlan::Lock(_) => {
                let pushes = super::LogicalLock::pushes_topn_into_child(topn.is_some());
                if pushes {
                    self.stash.push(PendingTopN::Nothing);
                    Descend::Children(crate::fold::Downs::from_iter([topn]))
                } else {
                    self.stash
                        .push(topn.map_or(PendingTopN::Nothing, PendingTopN::Reattach));
                    Descend::Children(crate::fold::Downs::from_iter([None]))
                }
            }
            // Go `LogicalMemTable.PushDownTopN` (`logical_mem_table.go:114`):
            // the TopN is ALWAYS re-attached; only hints travel inward, to the
            // extractor.
            LogicalPlan::MemTable(op) => {
                if let Some(topn) = &topn {
                    let hints = op.push_down_topn(topn);
                    op.apply_topn_hints(hints);
                }
                self.stash
                    .push(topn.map_or(PendingTopN::Nothing, PendingTopN::Reattach));
                // Ascend must run to re-attach above this leaf.
                Descend::Children(crate::fold::Downs::new())
            }
            // Go `LogicalCTE.PushDownTopN` (`logical_cte.go:139`): a TopN never
            // enters a CTE.
            LogicalPlan::CTE(_) => {
                self.stash
                    .push(topn.map_or(PendingTopN::Nothing, PendingTopN::Reattach));
                // Ascend must run to re-attach above this node.
                Descend::Children(crate::fold::Downs::new())
            }
            // Go's base body, `pushDownTopNForBaseLogicalPlan`
            // (`logical_plans_misc.go:110`): every child is rewritten with NO
            // TopN, and the incoming one is re-attached above this node.
            //
            // Go `LogicalProjection.PushDownTopN` (`logical_projection.go:183`):
            // by-items substitute through the projection's expressions and the
            // TopN continues BELOW — the projection stays where it is. Set-var
            // projections and non-immutable orders take the base body.
            LogicalPlan::Projection(op) => {
                let Some(incoming) = topn else {
                    self.stash.push(PendingTopN::Nothing);
                    return Descend::Children(crate::fold::Downs::from_elem(None, child_count.max(1)));
                };
                // A source-less correlated SELECT can have a zero-column
                // Selection over TableDual. Keep the limit above its output
                // projection: pushing it below would create a schema-owning
                // Limit with zero columns, violating ColumnPruner's invariant.
                // The projection is the owner that produces those values.
                // A TableDual child is the exception: `AttachChild` folds
                // the TopN into it (`dual.RowCount = min(rows - offset,
                // count)`), so no schema-owning Limit is created.
                let child_has_no_columns = op.base.children().first().is_some_and(|child| {
                    !matches!(child, LogicalPlan::TableDual(_))
                        && child.schema().is_none_or(Schema::is_empty)
                });
                // Go `slices.ContainsFunc(p.Exprs, HasAssignSetVarFunc)`: only
                // an assignment of a computed value pins the TopN above; a
                // plain `@v := col` lets it through.
                if child_has_no_columns
                    || op
                        .exprs
                        .iter()
                        .any(tidb_expr::expr_util::predicates::has_assign_set_var_func)
                {
                    self.stash.push(PendingTopN::Reattach(incoming));
                    return Descend::Children(crate::fold::Downs::from_elem(None, child_count));
                }
                // Go passes the projection's OWN `p.Schema()` to
                // `ColumnSubstitute` (`logical_projection.go:196`); a nil
                // schema would deref there.
                let own_schema = op
                    .base
                    .base
                    .schema()
                    .cloned()
                    .expect("TopN push-down needs the projection's own schema");
                let opts = SubstituteOptions::new(self.builder);
                let mut substituted_items = Vec::with_capacity(incoming.by_items.len());
                for item in &incoming.by_items {
                    let substituted = tidb_expr::expr_util::fold::fold_constant(
                        &tidb_expr::expr_util::substitute::column_substitute(
                            &item.expr,
                            &own_schema,
                            &op.exprs,
                            &opts,
                        ),
                        &tidb_exprctx::NoColumns,
                        &opts,
                    );
                    // "if the order-by expression is un-deterministic like
                    // 'order by rand()', stop pushing down."
                    if !tidb_expr::expr_util::predicates::is_immutable_func(&substituted) {
                        self.stash.push(PendingTopN::Reattach(incoming));
                        return Descend::Children(crate::fold::Downs::from_elem(None, child_count));
                    }
                    substituted_items.push(substituted);
                }
                // A column with ID 0 that only THIS projection produces cannot
                // enter the child; keep the TopN above.
                // Go indexes `p.Children()[0].Schema()` before `Contains`
                // (`logical_projection.go:207`).
                let child_schema = op.base.children()[0].schema();
                let blocked_by_projection = substituted_items.iter().any(|expr| {
                    column_refs(expr).iter().any(|col| {
                        col.id == 0
                            && own_schema.contains(col)
                            && !child_schema.is_some_and(|schema| schema.contains(col))
                    })
                });
                if blocked_by_projection {
                    self.stash.push(PendingTopN::Reattach(incoming));
                    return Descend::Children(crate::fold::Downs::from_elem(None, child_count));
                }
                // Drop meaningless constant sort items.
                let mut pushed = *incoming;
                pushed.by_items = pushed
                    .by_items
                    .into_iter()
                    .zip(substituted_items)
                    .filter_map(|(mut item, substituted)| {
                        if matches!(substituted, Expression::Constant(_)) {
                            return None;
                        }
                        item.expr = substituted;
                        Some(item)
                    })
                    .collect();
                self.stash.push(PendingTopN::Nothing);
                Descend::Children(crate::fold::Downs::from_elem(Some(Box::new(pushed)), child_count))
            }
            // Go `LogicalJoin.PushDownTopN` (`logical_join.go:428`): a TopN
            // over an OUTER join descends into the PRESERVED side — the other
            // side and every non-outer join type take the base body. When the
            // inner side is unique on the join key, each preserved-side row
            // keeps its own output row, so the offset travels down too and the
            // join ELIMINATES the TopN (a by-item-only sort stays above).
            // `LogicalApply` embeds `LogicalJoin` and takes the same body.
            LogicalPlan::Join(op) => self.push_down_topn_to_join(op, topn, child_count),
            LogicalPlan::Apply(op) => self.push_down_topn_to_join(&op.join, topn, child_count),
            base_arms![
                Selection,
                TopN,
                Aggregation,
                Window,
                Expand,
                UnionScan,
                MaxOneRow,
                Sequence,
                CTETable,
                TiKVSingleGather,
                TableScan,
                IndexScan,
                DataSource,
                TableDual,
                Show,
                ShowDDLJobs,
            ] => {
                self.stash
                    .push(topn.map_or(PendingTopN::Nothing, PendingTopN::Reattach));
                // An EMPTY Children vector still parks the node, so ascend
                // runs and re-attaches the TopN above a leaf.
                Descend::Children(crate::fold::Downs::from_elem(None, child_count))
            }
        }
    }

    fn ascend(
        &mut self,
        mut node: LogicalPlan,
        _child_ups: crate::fold::Ups<Self::Up>,
    ) -> (LogicalPlan, Self::Up) {
        match self.stash.pop() {
            Some(PendingTopN::Reattach(topn)) => (topn.attach_child(node, self.allocator), ()),
            Some(PendingTopN::ReattachAsSort(by_items)) => {
                // "Add a sort if the topN has order by items."
                let mut sort = LogicalSort::new(
                    BaseLogicalPlan::new(
                        self.allocator,
                        LogicalSort::TYPE,
                        node.query_block_offset(),
                    ),
                    by_items,
                );
                sort.base.set_children(vec![node]);
                (LogicalPlan::Sort(Box::new(sort)), ())
            }
            // Go bodies that return the child: swap this operator out for its
            // single child, optionally with a TopN re-attached above it.
            Some(PendingTopN::ReplaceWithChild(topn)) => {
                let mut children = node.base_mut().take_children();
                let child = children.pop().unwrap_or(node);
                match topn {
                    Some(topn) => (topn.attach_child(child, self.allocator), ()),
                    None => (child, ()),
                }
            }
            Some(PendingTopN::Nothing) | None => (node, ()),
        }
    }
}


/// Go `base.LogicalPlan.PushDownTopN(topN)` over a whole tree, Go rule #21's
/// body.
#[must_use]
pub fn push_down_topn_with_builder(
    builder: &dyn tidb_expr::expr_util::builder::FunctionBuilder,
    allocator: &tidb_planner_core_base::PlanIdAllocator,
    plan: LogicalPlan,
    topn: Option<LogicalTopN>,
) -> LogicalPlan {
    let mut rewrite = PushDownTopN {
        stash: Vec::new(),
        allocator,
        builder,
    };
    let (plan, ()) = fold_owned(&mut rewrite, plan, topn.map(Box::new));
    plan
}

// ***************************************************************************
// Key info — Go rule #3, `rule.BuildKeySolver`
// ***************************************************************************

struct BuildKeyInfo<'a> {
    /// Go `LogicalProjection.buildSchemaByExprs` allocates a fresh plan
    /// column for every computed expression while deriving key metadata.
    /// The identity is only a temporary matching placeholder, but the
    /// allocation is statement-visible and must advance Go's column stream.
    column_allocator: Option<&'a ColumnIdAllocator>,
}

impl OwnedRewrite for BuildKeyInfo<'_> {
    type Down = ();
    type Up = ();

    fn descend(&mut self, node: &mut LogicalPlan, (): ()) -> Descend<(), ()> {
        Descend::Children(crate::fold::Downs::from_elem((), node.children().len()))
    }

    fn ascend(&mut self, mut node: LogicalPlan, _child_ups: crate::fold::Ups<()>) -> (LogicalPlan, ()) {
        let child_schemas = child_schemas(&node);
        // The node's own handle, taken out so the key update is in place (Go
        // writes `p.Schema().Keys`); the builders never read the node's own
        // schema, only the one passed here.
        let own = node.base_mut().base.take_schema_shared();
        let had_schema = own.is_some();
        let mut self_schema = own.unwrap_or_default();
        node.build_key_info(std::sync::Arc::make_mut(&mut self_schema), &child_schemas);
        if had_schema {
            node.base_mut().base.set_schema_shared(Some(self_schema));
        }
        if let (Some(allocator), LogicalPlan::Projection(projection)) =
            (self.column_allocator, &node)
        {
            for expression in &projection.exprs {
                if !matches!(expression, Expression::Column(_)) {
                    allocator.alloc();
                }
            }
        }
        (node, ())
    }
}

/// Go `ruleutil.BuildKeyInfoPortal(lp)` (`rule/util/misc.go:222`): the
/// post-order recursion that Go rule #3's whole body is.
///
/// Go's `childSchemaSlicePool` is a `sync.Pool` reuse of the per-node child
/// schema slice; it is an allocation optimization with no semantic content and
/// is not modelled.
#[must_use]
pub fn build_key_info_portal(plan: LogicalPlan) -> LogicalPlan {
    let (plan, ()) = fold_owned(
        &mut BuildKeyInfo {
            column_allocator: None,
        },
        plan,
        (),
    );
    plan
}

/// Go `BuildKeyInfoPortal` with the statement's `AllocPlanColumnID` stream.
///
/// Production optimizer calls use this form so `buildSchemaByExprs`'s
/// temporary computed-column allocations remain visible to later rules.
#[must_use]
pub fn build_key_info_portal_with_allocator(
    plan: LogicalPlan,
    column_allocator: &ColumnIdAllocator,
) -> LogicalPlan {
    let (plan, ()) = fold_owned(
        &mut BuildKeyInfo {
            column_allocator: Some(column_allocator),
        },
        plan,
        (),
    );
    plan
}

/// Go `expression.SplitCNFItems` over a predicate list, flattened.
///
/// Used by the aggregation split; kept here rather than on the operator
/// because it is the driver's flattening, not the operator's decision.
#[must_use]
pub fn split_cnf(predicates: &[Expression]) -> Vec<Expression> {
    predicates.iter().flat_map(split_cnf_items).collect()
}

// ---------------------------------------------------------------------------
// Go `RecursiveDeriveStats`: the post-order statistics derivation driver.
// ---------------------------------------------------------------------------

/// Go `BaseLogicalPlan.RecursiveDeriveStats(colGroups)`
/// (`base_logical_plan.go`): derive every child bottom-up, then hand this
/// node's `DeriveStats` the children's profiles, schemas, and reload flags.
///
/// The recursion is [`fold_owned`], so a 60k-deep chain derives without
/// touching the host stack. `Down` is Go's `cumColGroups` — each node passes
/// `ExtractColGroups`' answer to every child — and `Up` is Go's
/// `(*StatsInfo, bool)` return, with the error travelling in the
/// [`RewriteFailure`] slot as the module header prescribes.
///
/// # Fidelity boundaries, each named at its arm
///
/// * Operators whose Go `DeriveStats` override is not yet ported REFUSE with
///   an error naming the Go symbol, rather than falling back to the base
///   body. The base body would silently adopt the child's row count — for
///   the two scans that means fabricating an estimate, so they refuse until
///   the access-path/selectivity machinery lands. Refusing is the safe
///   direction.
/// * `LogicalCTE` refuses by construction: Go derives a CTE's stats by
///   running `utilfuncp.DoOptimize` over the seed and reading the OPTIMIZED
///   seed's physical plan (`logical_cte.go`), which no stats-only walk can
///   reproduce honestly.
/// * `SessionVars.TiDBOptJoinReorderThreshold` and
///   `SessionVars.RiskGroupNDVSkewRatio` arrive as parameters;
///   `DefTiDBOptJoinReorderThreshold` is `0`, which is what
///   [`LogicalPlan::recursive_derive_stats`] passes.
/// What a `DeriveStats` walk reads off Go's `p.SCtx()`, handed to every
/// operator's derivation and to core's [`DataSourceStatsDeriver`].
pub struct DeriveStatsEnv<'a> {
    /// Go `expression.DefaultExprPushDownBlacklist`, read while deriving ranges.
    pub expr_pushdown_blacklist: &'a tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    /// The statement's evaluation context (Go `SCtx().GetExprCtx().GetEvalCtx()`).
    pub eval_context: &'a dyn tidb_exprctx::Columns,
    /// Go `SCtx().GetExprCtx()`'s construction half.
    pub builder: &'a dyn tidb_expr::expr_util::FunctionBuilder,
    /// The session's estimator switches (Go `SessionVars` risk ratios and objective).
    pub estimator_options: &'a tidb_planner_cardinality::row_count_estimator::EstimatorOptions,
    /// Go `SCtx().GetSessionVars().TiDBOptJoinReorderThreshold`, read by
    /// `cardinality.EstimateFullJoinRowCount`.
    pub join_reorder_threshold: i32,
    /// Go `SCtx().GetSessionVars().RiskGroupNDVSkewRatio`, read by
    /// `cardinality.EstimateColsNDVWithMatchedLen`.
    pub group_ndv_skew_ratio: f64,
    /// Go `SessionVars.RiskScaleNDVSkewRatio`.
    pub scale_ndv_skew_ratio: f64,
    /// Go `SessionVars.OptPrefixIndexSingleScan`.
    pub opt_prefix_index_single_scan: bool,
    /// Go `SessionVars.GetEnableIndexMerge()`.
    pub index_merge_enabled: bool,
    /// Go `StmtCtx.UseCache()`.
    pub use_plan_cache: bool,
    /// Go `SessionVars.RangeMaxSize`; zero means unlimited.
    pub range_max_size: i64,
    /// Go `SessionVars.SelectivityFactor`.
    pub selectivity_factor: f64,
    /// The statement's ranger fallback handler.
    pub range_fallback_handler: Option<&'a tidb_context::RangeFallbackHandler>,
    /// The rule context whose [`CteOptimizer`](super::plan_context::CteOptimizer)
    /// `LogicalCTE.DeriveStats` runs lazily; `None` for the context-free
    /// entry points, where an unoptimized CTE class refuses.
    pub rule_context: Option<&'a RuleContext<'a>>,
}

impl DeriveStatsEnv<'_> {
    /// Go `sctx.SetSkipPlanCache` for the ranger, gated on `UseCache` as
    /// Go's tracker is.
    #[must_use]
    pub fn plan_cache_marker(&self) -> Option<&dyn tidb_planner_core_base::PlanCacheMarker> {
        self.rule_context
            .and_then(|context| context.plan_cache_marker)
            .filter(|_| self.use_plan_cache)
    }
}

/// Go `utilfuncp.DeriveStats4DataSource`, which `core` fills with
/// `deriveStats4DataSource` (`core/stats.go`): a `DataSource`'s statistics
/// from its pushed-down conditions, then its access paths
/// (`derivePathStatsAndTryHeuristics`, `generateIndexMergePath`).
pub trait DataSourceStatsDeriver {
    /// Derives `source`'s statistics and, when they are new or its paths are
    /// absent, its access paths.
    ///
    /// # Errors
    ///
    /// The derivation's planner error.
    fn derive_stats_4_data_source(
        &self,
        source: &mut super::data_source::DataSource,
        self_schema: &Schema,
        source_had_stats: bool,
        env: &DeriveStatsEnv<'_>,
    ) -> Result<(StatsInfo, bool), PlanError>;
}

struct DeriveStatsFold<'a> {
    env: DeriveStatsEnv<'a>,
    /// The first failure, per the module header's first-failure discipline.
    failure: RewriteFailure,
    data_source_stats: &'a dyn DataSourceStatsDeriver,
    /// The cascades memo's derivation (`GroupExpression.DeriveLogicalProp`):
    /// each operator's `DeriveStats` sees nil reloads and no column groups,
    /// where `RecursiveDeriveStats` hands down `ExtractColGroups` and
    /// passes each child's reload flag up.
    memo: bool,
}

/// What one `ascend` arm decided.
enum StatsOutcome {
    /// The operator's own override ran (or refused).
    Done(Result<(StatsInfo, bool), PlanError>),
    /// Go inherits `BaseLogicalPlan.DeriveStats`; run the enum's base body.
    Base,
}

/// A refusal naming the unported Go symbol. Deriving THROUGH an operator
/// whose override is missing would fabricate a row count silently, which is
/// the wrong-answer direction; a named error is the safe one.
fn unported_stats(go_symbol: &str) -> Result<(StatsInfo, bool), PlanError> {
    Err(PlanError::internal(format!(
        "recursive_derive_stats: {go_symbol} is not ported; \
         deriving through it would fabricate a row count"
    )))
}

/// The arity failure Go cannot reach (its callers guarantee child count); the
/// ported operators answer `None` there, which becomes a loud error here.
fn stats_arity(go_symbol: &str) -> PlanError {
    PlanError::internal(format!(
        "recursive_derive_stats: {go_symbol} saw the wrong child count"
    ))
}


impl OwnedRewrite for DeriveStatsFold<'_> {
    /// Go's `cumColGroups`, one copy per child.
    type Down = Vec<Vec<tidb_expr::column::Column>>;
    /// Go's `(*property.StatsInfo, bool)` return, plus the node's
    /// materialized schema. Go's `LogicalSchemaProducer.Schema()` MEMOISES a
    /// schema-less operator's answer into the node; this walk must not write
    /// schemas, so the memo travels UP the fold instead — otherwise asking a
    /// 60k-deep schema-less chain for its schema would recurse the host
    /// stack.
    type Up = (StatsInfo, bool, std::sync::Arc<Schema>);

    fn descend(
        &mut self,
        node: &mut LogicalPlan,
        down: Self::Down,
    ) -> Descend<Self::Down, Self::Up> {
        if self.failure.is_failed() {
            // Dead walk: the fold pads missing downs with Default, and every
            // ascend below short-circuits.
            return Descend::Children(crate::fold::Downs::new());
        }
        // Go: `cumColGroups := p.self.ExtractColGroups(colGroups)`, handed to
        // EVERY child.
        let cum = if self.memo { Vec::new() } else { node.extract_col_groups(&down) };
        Descend::Children(crate::fold::Downs::from_elem(cum, node.children().len()))
    }

    fn ascend(
        &mut self,
        mut node: LogicalPlan,
        child_ups: crate::fold::Ups<Self::Up>,
    ) -> (LogicalPlan, Self::Up) {
        let dead = || {
            (
                StatsInfo::new(0.0, std::iter::empty()),
                true,
                std::sync::Arc::default(),
            )
        };
        if self.failure.is_failed() {
            return (node, dead());
        }
        // The children's reports are moved apart, not copied (inline for
        // the one or two children almost every node has).
        let mut child_stats: smallvec::SmallVec<[StatsInfo; 2]> = smallvec::SmallVec::with_capacity(child_ups.len());
        let mut reloads: smallvec::SmallVec<[bool; 2]> = smallvec::SmallVec::new();
        let mut child_schemas: smallvec::SmallVec<[std::sync::Arc<Schema>; 2]> = smallvec::SmallVec::with_capacity(child_ups.len());
        for (stats, reload, schema) in child_ups {
            child_stats.push(stats);
            if !self.memo {
                reloads.push(reload);
            }
            child_schemas.push(schema);
        }
        // Go `p.self.Schema()`, memoised: own schema, else the single
        // child's, carried up by the fold rather than recomputed by a
        // recursive walk.
        // Shared, not copied: the node's own handle, else its single child's.
        let self_schema: std::sync::Arc<Schema> = match (node.schema_shared(), child_schemas.as_slice()) {
            (Some(own), _) => std::sync::Arc::clone(own),
            (None, [only]) => std::sync::Arc::clone(only),
            (None, _) => std::sync::Arc::default(),
        };

        let source_had_stats = node.base().base.stats_info().is_some();
        let outcome = match &mut node {
            // -- Overrides that exist in this port -------------------------
            LogicalPlan::DataSource(op) => StatsOutcome::Done(
                self.data_source_stats.derive_stats_4_data_source(
                    op,
                    &self_schema,
                    source_had_stats,
                    &self.env,
                ),
            ),
            LogicalPlan::Selection(op) => StatsOutcome::Done(
                op.derive_stats_with_scale_ndv_skew_ratio(&child_stats, &reloads, self.env.scale_ndv_skew_ratio)
                    .ok_or_else(|| stats_arity("LogicalSelection.DeriveStats")),
            ),
            LogicalPlan::Projection(op) => StatsOutcome::Done(
                op.derive_stats_with_group_ndv_skew_ratio(
                    &child_stats,
                    &self_schema,
                    &reloads,
                    self.env.group_ndv_skew_ratio,
                )
                .ok_or_else(|| stats_arity("LogicalProjection.DeriveStats")),
            ),
            LogicalPlan::Join(op) => {
                // Go `logical_join.go` DeriveStats: EqualCondOutCnt is
                // computed from the children BEFORE the per-join-type
                // branches, with `is_cartesian = (0 == len(p.EqualConditions))`
                // and nil NA-key slices.
                match (child_stats.first(), child_stats.get(1)) {
                    (Some(left), Some(right)) => {
                        let (left_keys, right_keys, _, _) = op.get_join_keys();
                        let input = FullJoinRowCountInput {
                            left_row_count: left.row_count(),
                            right_row_count: right.row_count(),
                            is_cartesian: op.equal_conditions.is_empty(),
                            left_join_keys: tidb_planner_cardinality::join::join_key_estimate(
                                &left_keys,
                                left,
                                self.env.group_ndv_skew_ratio,
                            ),
                            right_join_keys: tidb_planner_cardinality::join::join_key_estimate(
                                &right_keys,
                                right,
                                self.env.group_ndv_skew_ratio,
                            ),
                            // Go passes `nil, nil` for the NA keys here.
                            left_non_equi_keys: tidb_planner_cardinality::join::join_key_estimate(
                                &[],
                                left,
                                self.env.group_ndv_skew_ratio,
                            ),
                            right_non_equi_keys: tidb_planner_cardinality::join::join_key_estimate(
                                &[],
                                right,
                                self.env.group_ndv_skew_ratio,
                            ),
                            join_reorder_threshold: self.env.join_reorder_threshold,
                        };
                        let equal_cond_out_cnt = estimate_full_join_row_count(&input);
                        StatsOutcome::Done(
                            op.derive_stats(
                                &child_stats,
                                &self_schema,
                                equal_cond_out_cnt,
                                &reloads,
                            )
                            .ok_or_else(|| stats_arity("LogicalJoin.DeriveStats")),
                        )
                    }
                    _ => StatsOutcome::Done(Err(stats_arity("LogicalJoin.DeriveStats"))),
                }
            }
            LogicalPlan::Apply(op) => {
                let outer_len = child_schemas
                    .first()
                    .map_or(0, |schema| schema.columns.len());
                // Go `LogicalApply.DeriveStats` (c0e41374901): a keyed LATERAL
                // estimates the full join; a keyless one is the product of the
                // two sides (`derive_stats` with `None`), correlated or not.
                let lateral_row_count = if op.needs_lateral_row_count_estimate() {
                    match (child_stats.first(), child_stats.get(1)) {
                        (Some(left), Some(right)) => {
                            let (left_keys, right_keys, _, _) = op.join.get_join_keys();
                            let input = FullJoinRowCountInput {
                                left_row_count: left.row_count(),
                                right_row_count: right.row_count(),
                                // Go passes `false` for IsCartesian after
                                // confirming that the left key slice is
                                // non-empty, even when other equal-condition
                                // shapes are present.
                                is_cartesian: false,
                                left_join_keys: tidb_planner_cardinality::join::join_key_estimate(
                                    &left_keys,
                                    left,
                                    self.env.group_ndv_skew_ratio,
                                ),
                                right_join_keys: tidb_planner_cardinality::join::join_key_estimate(
                                    &right_keys,
                                    right,
                                    self.env.group_ndv_skew_ratio,
                                ),
                                // Go passes nil NA keys for LogicalApply.
                                left_non_equi_keys: tidb_planner_cardinality::join::join_key_estimate(
                                    &[],
                                    left,
                                    self.env.group_ndv_skew_ratio,
                                ),
                                right_non_equi_keys: tidb_planner_cardinality::join::join_key_estimate(
                                    &[],
                                    right,
                                    self.env.group_ndv_skew_ratio,
                                ),
                                join_reorder_threshold: self.env.join_reorder_threshold,
                            };
                            Some(estimate_full_join_row_count(&input))
                        }
                        _ => None,
                    }
                } else {
                    None
                };
                let result = if op.needs_lateral_row_count_estimate() && lateral_row_count.is_none()
                {
                    Err(stats_arity("LogicalApply.DeriveStats"))
                } else {
                    op.derive_stats(
                        &child_stats,
                        &self_schema,
                        outer_len,
                        lateral_row_count,
                        &reloads,
                    )
                    .ok_or_else(|| stats_arity("LogicalApply.DeriveStats"))
                };
                StatsOutcome::Done(result)
            }
            LogicalPlan::Aggregation(op) => StatsOutcome::Done(
                op.derive_stats_with_group_ndv_skew_ratio(
                    &child_stats,
                    &self_schema,
                    &reloads,
                    self.env.group_ndv_skew_ratio,
                )
                .ok_or_else(|| stats_arity("LogicalAggregation.DeriveStats")),
            ),
            LogicalPlan::Limit(op) => StatsOutcome::Done(
                op.derive_stats(&child_stats, &reloads)
                    .ok_or_else(|| stats_arity("LogicalLimit.DeriveStats")),
            ),
            LogicalPlan::UnionAll(op) => {
                StatsOutcome::Done(Ok(op.derive_stats(&child_stats, &self_schema, &reloads)))
            }
            // Go `LogicalPartitionUnionAll` embeds `LogicalUnionAll` and
            // inherits its DeriveStats (`logical_partition_union_all.go`).
            LogicalPlan::PartitionUnionAll(op) => StatsOutcome::Done(Ok(op
                .union_all
                .derive_stats(&child_stats, &self_schema, &reloads))),
            LogicalPlan::Window(op) => StatsOutcome::Done(
                op.derive_stats(&child_stats, &self_schema, &reloads)
                    .ok_or_else(|| stats_arity("LogicalWindow.DeriveStats")),
            ),
            LogicalPlan::MaxOneRow(op) => {
                StatsOutcome::Done(Ok(op.derive_stats(&self_schema, &reloads)))
            }
            LogicalPlan::Sequence(op) => StatsOutcome::Done(
                op.derive_stats(&child_stats, &reloads)
                    .ok_or_else(|| stats_arity("LogicalSequence.DeriveStats")),
            ),
            LogicalPlan::TableDual(op) => {
                StatsOutcome::Done(Ok(op.derive_stats(&self_schema, &reloads)))
            }
            LogicalPlan::MemTable(op) => {
                // Go builds `statistics.PseudoTable(p.TableInfo, ..)` and
                // reads its `RealtimeCount`, which is `PseudoRowCount = 10000`
                // (`statistics/table.go:42`) for every pseudo table.
                const PSEUDO_ROW_COUNT: f64 = 10_000.0;
                StatsOutcome::Done(Ok(op.derive_stats(
                    &self_schema,
                    &reloads,
                    PSEUDO_ROW_COUNT,
                )))
            }
            LogicalPlan::Show(op) => {
                StatsOutcome::Done(Ok(op.derive_stats(&self_schema, &reloads)))
            }
            LogicalPlan::ShowDDLJobs(op) => {
                StatsOutcome::Done(Ok(op.derive_stats(&self_schema, &reloads)))
            }

            LogicalPlan::TopN(op) => StatsOutcome::Done(
                op.derive_stats(&child_stats, &reloads)
                    .ok_or_else(|| stats_arity("LogicalTopN.DeriveStats")),
            ),
            LogicalPlan::CTETable(op) => {
                StatsOutcome::Done(op.derive_stats(&reloads).ok_or_else(|| {
                    // Go carries a nil SeedStat into a later nil-deref;
                    // failing here is the loud spelling of the same absence.
                    PlanError::internal(
                        "LogicalCTETable.DeriveStats: SeedStat is nil — the owning \
                         LogicalCTE has not derived (or its stats path is refused)",
                    )
                }))
            }

            LogicalPlan::CTE(op) => {
                let class = op
                    .cte
                    .clone()
                    .ok_or_else(|| PlanError::internal("LogicalCTE.DeriveStats: CTEClass is nil"));
                let reload = reloads.len() == 1 && reloads[0];
                let rule_context = self.env.rule_context;
                StatsOutcome::Done(class.and_then(|class| {
                    // Go `logical_cte.go:172`: kept stats short-circuit
                    // before the class is ever optimized.
                    if !reload {
                        if let Some(existing) = op.base.base.stats_info() {
                            return Ok((existing.clone(), false));
                        }
                    }
                    // Go: `if p.Cte.SeedPartPhysicalPlan == nil { ... DoOptimize }`
                    // -- the class is optimized HERE, the first time any
                    // reference's statistics are needed, with whatever
                    // predicates the references have recorded by then.
                    if class.read().unwrap().seed_part_physical_plan.is_none() {
                        let optimizer = rule_context
                            .and_then(|context| context.cte_optimizer.map(|o| (o, context)));
                        if let Some((optimizer, context)) = optimizer {
                            optimizer.optimize_cte(&class, op.seed_stat.as_ref(), context)?;
                        }
                    }
                    let class = class.read().unwrap();
                    let seed_plan = class.seed_part_physical_plan.as_deref().ok_or_else(|| {
                        PlanError::internal("LogicalCTE.DeriveStats: seed physical plan is nil")
                    })?;
                    let seed_stats = seed_plan.stats_info().cloned().ok_or_else(|| {
                        PlanError::internal("LogicalCTE.DeriveStats: seed stats are nil")
                    })?;
                    let seed_schema = class
                        .seed_part_logical_plan
                        .as_deref()
                        .and_then(LogicalPlan::schema)
                        .cloned()
                        .ok_or_else(|| {
                            PlanError::internal("LogicalCTE.DeriveStats: seed schema is nil")
                        })?;
                    // Go reads `RecursivePartLogicalPlan.StatsInfo()`: the
                    // logical root, whose projection the physical plan may
                    // have eliminated.
                    let recursive = match (
                        class.recursive_part_physical_plan.as_deref(),
                        class.recursive_part_logical_plan.as_deref(),
                    ) {
                        (Some(_), Some(logical)) => Some((
                            logical.stats_info().cloned().ok_or_else(|| {
                                PlanError::internal(
                                    "LogicalCTE.DeriveStats: recursive stats are nil",
                                )
                            })?,
                            logical.schema().cloned().ok_or_else(|| {
                                PlanError::internal(
                                    "LogicalCTE.DeriveStats: recursive schema is nil",
                                )
                            })?,
                        )),
                        (None, None) => None,
                        _ => {
                            return Err(PlanError::internal(
                                "LogicalCTE.DeriveStats: recursive logical/physical plans disagree",
                            ));
                        }
                    };
                    // Go `if p.OnlyUsedAsStorage { p.SetChildren(p.Cte.SeedPartLogicalPlan) }`:
                    // a shared CTE's producer plans its seed as its child.
                    let storage_child = if op.only_used_as_storage {
                        class.seed_part_logical_plan.as_deref().cloned()
                    } else {
                        None
                    };
                    drop(class);
                    if let Some(child) = storage_child {
                        op.base.set_children(vec![child]);
                    }
                    Ok(op.derive_stats(
                        &seed_stats,
                        &seed_schema,
                        recursive.as_ref().map(|(stats, schema)| (stats, schema)),
                        &self_schema,
                        None,
                        &reloads,
                    ))
                }))
            }
            // -- Go overrides NOT yet ported: refuse, never fall through ---
            LogicalPlan::TableScan(_) => StatsOutcome::Done(unported_stats(
                "deriveStats4LogicalTableScan (core/stats.go): needs \
                 deriveStatsByFilter and ranger.BuildTableRange — the \
                 access-path/selectivity machinery",
            )),
            LogicalPlan::IndexScan(_) => StatsOutcome::Done(unported_stats(
                "deriveStats4LogicalIndexScan (core/stats.go): needs \
                 deriveStatsByFilter, ranger.FullRange and \
                 util.IndexInfo2Cols — the access-path/selectivity machinery",
            )),
            // -- Go inherits the base body ---------------------------------
            // `logical_expand.go:133` says so explicitly; the others have no
            // DeriveStats in their files.
            LogicalPlan::Sort(_)
            | LogicalPlan::Lock(_)
            | LogicalPlan::UnionScan(_)
            | LogicalPlan::TiKVSingleGather(_)
            | LogicalPlan::Expand(_) => StatsOutcome::Base,
        };

        let result = match outcome {
            StatsOutcome::Done(result) => result,
            StatsOutcome::Base => {
                node.derive_stats(&child_stats, &self_schema, &child_schemas, &reloads)
            }
        };
        match result {
            Ok((stats, reload)) => (node, (stats, reload, self_schema)),
            Err(error) => {
                self.failure.record(error);
                (node, dead())
            }
        }
    }
}

/// Go `RecursiveDeriveStats(colGroups)` at tree level: derives and WRITES the
/// statistics onto every node (each operator's body calls its own
/// `set_stats`), and returns the root's `(profile, reload)` answer.
pub fn recursive_derive_stats(
    plan: LogicalPlan,
    col_groups: Vec<Vec<tidb_expr::column::Column>>,
    join_reorder_threshold: i32,
    data_source_stats: &dyn DataSourceStatsDeriver,
) -> (LogicalPlan, Result<(StatsInfo, bool), PlanError>) {
    recursive_derive_stats_with_range_quota(
        plan,
        col_groups,
        data_source_stats,
        join_reorder_threshold,
        true,
        tidb_vardef::defaults::DEF_TIDB_ENABLE_INDEX_MERGE,
        false,
        64 * 1024 * 1024,
        tidb_planner_core_cost::SELECTION_FACTOR,
        None,
        &tidb_expr::expr_util::RealFunctionBuilder::new(&tidb_exprctx::NoColumns),
        &tidb_exprctx::NoColumns,
        &tidb_planner_cardinality::row_count_estimator::EstimatorOptions::default(),
        tidb_vardef::defaults::DEF_OPT_RISK_GROUP_NDV_SKEW_RATIO,
        tidb_planner_cardinality::derive_stats::DEF_SCALE_NDV_SKEW_RATIO,
        &Default::default(),
        None,
        false,
    )
}

/// Derives stats using the session settings shared by logical optimization.
pub fn recursive_derive_stats_with_context(
    plan: LogicalPlan,
    col_groups: Vec<Vec<tidb_expr::column::Column>>,
    context: &RuleContext<'_>,
) -> (LogicalPlan, Result<(StatsInfo, bool), PlanError>) {
    derive_stats_with_context(plan, col_groups, context, false)
}

/// The cascades memo's per-group-expression derivation
/// (`GroupExpression.DeriveLogicalProp`, `memo/group_expr.go`) over the
/// whole tree, bottom-up as `Memo.CopyIn` reaches each operator: every
/// operator's `DeriveStats` runs with nil reloads and no column groups.
pub fn memo_derive_stats_with_context(
    plan: LogicalPlan,
    context: &RuleContext<'_>,
) -> (LogicalPlan, Result<(StatsInfo, bool), PlanError>) {
    derive_stats_with_context(plan, Vec::new(), context, true)
}

fn derive_stats_with_context(
    plan: LogicalPlan,
    col_groups: Vec<Vec<tidb_expr::column::Column>>,
    context: &RuleContext<'_>,
    memo: bool,
) -> (LogicalPlan, Result<(StatsInfo, bool), PlanError>) {
    recursive_derive_stats_with_range_quota(
        plan,
        col_groups,
        context.data_source_stats,
        context.join_reorder_threshold,
        context.opt_prefix_index_single_scan,
        context.index_merge_enabled,
        context.use_plan_cache,
        context.range_max_size,
        context.selectivity_factor,
        context.range_fallback_handler,
        context.builder,
        context.eval_context,
        &context.estimator_options,
        context.group_ndv_skew_ratio,
        context.scale_ndv_skew_ratio,
        &context.expr_pushdown_blacklist,
        Some(context),
        memo,
    )
}

fn recursive_derive_stats_with_range_quota(
    plan: LogicalPlan,
    col_groups: Vec<Vec<tidb_expr::column::Column>>,
    data_source_stats: &dyn DataSourceStatsDeriver,
    join_reorder_threshold: i32,
    opt_prefix_index_single_scan: bool,
    index_merge_enabled: bool,
    use_plan_cache: bool,
    range_max_size: i64,
    selectivity_factor: f64,
    range_fallback_handler: Option<&tidb_context::RangeFallbackHandler>,
    builder: &dyn tidb_expr::expr_util::FunctionBuilder,
    eval_context: &dyn tidb_exprctx::Columns,
    estimator_options: &tidb_planner_cardinality::row_count_estimator::EstimatorOptions,
    group_ndv_skew_ratio: f64,
    scale_ndv_skew_ratio: f64,
    expr_pushdown_blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    rule_context: Option<&RuleContext<'_>>,
    memo: bool,
) -> (LogicalPlan, Result<(StatsInfo, bool), PlanError>) {
    let mut fold = DeriveStatsFold {
        env: DeriveStatsEnv {
            expr_pushdown_blacklist,
            builder,
            eval_context,
            estimator_options,
            join_reorder_threshold,
            group_ndv_skew_ratio,
            scale_ndv_skew_ratio,
            opt_prefix_index_single_scan,
            index_merge_enabled,
            use_plan_cache,
            range_max_size,
            selectivity_factor,
            range_fallback_handler,
            rule_context,
            },
        failure: RewriteFailure::default(),
        data_source_stats,
        memo,
    };
    let (plan, (stats, reload, _schema)) = fold_owned(&mut fold, plan, col_groups);
    match fold.failure.take() {
        Some(error) => (plan, Err(error)),
        None => (plan, Ok((stats, reload))),
    }
}
