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

//! The subqueries inside an expression, each lowered into the plan before the
//! expression is rewritten: Go's `expressionRewriter` does it on the way
//! through the expression (`handleScalarSubquery`, `handleCompareSubquery`,
//! `handleInSubquery`, `handleExistSubquery`).

use std::any::Any;
use std::borrow::Cow;
use std::collections::BTreeMap;

use tidb_ast::{BinaryOp, Expr, QueryStmt, Visitable as _};
use tidb_datatype::FieldName;
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_infoschema::table_source::TableSource;
use tidb_planner_core_base::PlanError;
use tidb_planner_core_operator_logicalop::LogicalPlan;

use super::marker::{MarkerKind, PlanMarker};
use super::{compare_op_from_binary, window, PlanBuilder, SubqueryKind};
use crate::expression_rewriter::leave::masking_state_write_func_args;
use crate::expression_rewriter::{ClauseCode, ScalarSubqueryOutcome, SubQueryCtx};

impl<S: TableSource> PlanBuilder<'_, S> {
    /// Lowers every subquery in `expr`: each is planned with the current plan
    /// as its enclosing scope and replaced by the column its Apply produces,
    /// and that Apply is the plan the next subquery sees. `markers` bind what
    /// the caller already took out of `expr` (aggregates, hidden ORDER BY
    /// columns, window results). The answer says whether there was one.
    pub(super) fn lower_scalar_subqueries(
        &mut self,
        plan: LogicalPlan,
        expr: &mut Cow<'_, Expr>,
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
    ) -> Result<(LogicalPlan, bool), PlanError> {
        self.lower_scalar_subqueries_below(plan, expr, markers, false)
    }

    /// [`Self::lower_scalar_subqueries`]; `below_expression` says that `expr`
    /// is an operand, so no `IN` in it decides a filter by itself.
    pub(super) fn lower_scalar_subqueries_below(
        &mut self,
        plan: LogicalPlan,
        expr: &mut Cow<'_, Expr>,
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
        below_expression: bool,
    ) -> Result<(LogicalPlan, bool), PlanError> {
        // An expression without a subquery has nothing to lower.
        if !window::has_subquery(expr) {
            return Ok((plan, false));
        }
        let mut ancestors = Vec::with_capacity(16);
        if below_expression {
            ancestors.push(Ancestor { connective: false, state_write: false });
        }
        let masked_before = self.mask_scalar_subquery_value;
        let mut lowerer = Lowerer { builder: self, plan: Ok(plan), changed: false, ancestors, markers };
        expr.to_mut().accept(&mut lowerer);
        let Lowerer { builder, plan, changed, .. } = lowerer;
        // A failed lowering stops entering expressions it still leaves.
        builder.mask_scalar_subquery_value = masked_before;
        Ok((plan?, changed))
    }
}

/// What Go reads of one entry of `er.astNodeStack`.
#[derive(Clone, Copy)]
struct Ancestor {
    /// A parenthesis, `AND` or `OR`.
    connective: bool,
    /// Go `enterMaskingStateWrite`: the expression keeps its argument in
    /// observable state.
    state_write: bool,
}

impl Ancestor {
    fn of(expr: &Expr) -> Self {
        Self {
            connective: matches!(expr, Expr::Paren(_) | Expr::Binary(BinaryOp::LogicAnd | BinaryOp::LogicOr, ..)),
            state_write: match expr {
                Expr::Assign { .. } => true,
                Expr::Func { name, args, .. } => !args.is_empty() && masking_state_write_func_args(name).is_some(),
                _ => false,
            },
        }
    }
}

/// How an expression reads its subquery.
#[derive(Clone, Copy)]
enum Form<'e> {
    Scalar,
    Compare { op: BinaryOp, left: &'e Expr, all: bool },
    In { left: &'e Expr, not: bool },
    Exists { not: bool },
}

impl<'e> Form<'e> {
    /// The subquery `expr` itself reads, not one below it.
    fn of(expr: &'e Expr) -> Option<(&'e QueryStmt, Self)> {
        if let Some((left, subquery, not)) = expr.in_subquery() {
            return Some((subquery, Self::In { left, not }));
        }
        match expr {
            Expr::Subquery(query) => Some((query, Self::Scalar)),
            Expr::CompareSubquery { op, left, all, subquery } => {
                Some((subquery, Self::Compare { op: *op, left, all: *all }))
            }
            Expr::Exists { subquery, not } => Some((subquery, Self::Exists { not: *not })),
            _ => None,
        }
    }

    /// The operand compared with the subquery's rows.
    fn left(self) -> Option<&'e Expr> {
        match self {
            Self::Compare { left, .. } | Self::In { left, .. } => Some(left),
            Self::Scalar | Self::Exists { .. } => None,
        }
    }

    fn ctx(self) -> SubQueryCtx {
        match self {
            Self::Scalar => SubQueryCtx::Scalar,
            Self::Compare { .. } => SubQueryCtx::Compare,
            Self::In { .. } => SubQueryCtx::In,
            Self::Exists { .. } => SubQueryCtx::Exists,
        }
    }
}

/// The walk over one expression.
struct Lowerer<'a, 'plan, S: TableSource> {
    builder: &'a mut PlanBuilder<'plan, S>,
    /// The plan under the expression, or why the walk stopped.
    plan: Result<LogicalPlan, PlanError>,
    changed: bool,
    /// Go `er.astNodeStack`: the expression being entered is the last.
    ancestors: Vec<Ancestor>,
    markers: &'a BTreeMap<MarkerKind, Vec<Column>>,
}

impl<S: TableSource> tidb_ast::Visitor for Lowerer<'_, '_, S> {
    fn enter(&mut self, node: &mut dyn Any) -> bool {
        if self.plan.is_err() {
            return true;
        }
        let Some(expr) = node.downcast_mut::<Expr>() else {
            return false;
        };
        let ancestor = Ancestor::of(expr);
        // Go `enterMaskingStateWrite`: "A scalar subquery in the argument is a
        // stored value and masks its own result, as in SET and DO."
        self.builder.mask_scalar_subquery_value += usize::from(ancestor.state_write);
        self.ancestors.push(ancestor);
        let Some((query, form)) = Form::of(expr) else {
            return false;
        };
        let outer = std::mem::replace(&mut self.plan, Err(PlanError::internal("subquery lowering lost its outer plan")));
        self.plan = outer.and_then(|outer| self.lower(outer, query, form)).map(|(plan, result)| {
            *expr = result;
            self.changed = true;
            plan
        });
        true
    }

    fn leave(&mut self, node: &mut dyn Any) -> bool {
        if node.is::<Expr>() && self.ancestors.pop().is_some_and(|ancestor| ancestor.state_write) {
            self.builder.mask_scalar_subquery_value -= 1;
        }
        true
    }
}

impl<S: TableSource> Lowerer<'_, '_, S> {
    /// Go `canTreatInSubqueryAsExistsForFilter`: in a WHERE/HAVING chain of
    /// only `AND`/`OR`/parentheses the `IN` behaves like `EXISTS` for the
    /// filter.
    fn can_treat_in_subquery_as_exists_for_filter(&self) -> bool {
        matches!(self.builder.cur_clause, ClauseCode::Where | ClauseCode::Having)
            && self.ancestors.split_last().is_some_and(|(_, above)| above.iter().all(|a| a.connective))
    }

    /// The plan with `query` applied to `outer`, and the expression that reads
    /// its result.
    fn lower(&mut self, outer: LogicalPlan, query: &QueryStmt, form: Form<'_>) -> Result<(LogicalPlan, Expr), PlanError> {
        let treat_as_exists = self.can_treat_in_subquery_as_exists_for_filter();
        let (outcome, published) =
            self.builder.apply_subquery(outer, query, form, self.markers, true, treat_as_exists)?;
        match outcome {
            ScalarSubqueryOutcome::Applied(applied) => {
                let result = result_expr(&applied, published)?;
                Ok((applied, result))
            }
            // Go `er.ctxStackAppend(newCols[0], types.EmptyName)`: the folded
            // constant IS the expression. Its marker resolves to it as a
            // column's does to the Apply's output.
            ScalarSubqueryOutcome::EvaluateSeparately { outer, inner } => {
                let value = self.builder.evaluate_applied_subquery(&inner, form)?;
                let index = self.builder.subquery_constants.len();
                self.builder.subquery_constants.push(value);
                Ok((outer, PlanMarker::new(MarkerKind::Constant, index).as_expr()))
            }
        }
    }
}

impl<S: TableSource> PlanBuilder<'_, S> {
    /// Go's filter-context arms of `expressionRewriter.Enter`: a direct
    /// quantified, IN, or EXISTS predicate replaces the outer plan with the
    /// semi-apply/join produced by the corresponding handler. What it still
    /// has to compare goes to `conditions`.
    pub(super) fn lower_filter_subquery(
        &mut self,
        outer: LogicalPlan,
        expression: &Expr,
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
        conditions: &mut Vec<Expression>,
    ) -> Result<(LogicalPlan, bool), PlanError> {
        let Some((query, form)) = Form::of(expression).filter(|(_, form)| !matches!(form, Form::Scalar)) else {
            return Ok((outer, false));
        };
        let (outcome, published) = self.apply_subquery(outer, query, form, markers, false, true)?;
        let plan = match outcome {
            ScalarSubqueryOutcome::Applied(plan) => {
                // Go's = ANY / != ALL handlers force scalar mode and publish
                // an auxiliary boolean. buildSelection must still filter it.
                conditions.extend(published);
                plan
            }
            ScalarSubqueryOutcome::EvaluateSeparately { outer, inner } => {
                // Go pushes the evaluated 1/0 (or, under non-eval EXPLAIN, the
                // `ScalarSubQueryExpr`) onto `ctxStack`; `buildSelection`
                // folds a constant only after every conjunct is rewritten
                // (`logical_plan_builder.go:1386`).
                conditions.push(self.evaluate_applied_subquery(&inner, form)?);
                outer
            }
        };
        Ok((plan, true))
    }

    /// Go `handleScalarSubquery`, `handleCompareSubquery`, `handleInSubquery`
    /// and `handleExistSubquery` with what they do first: `query` built under
    /// `outer` and applied to it, and the expression it published in scalar
    /// mode, asked for (`as_scalar`) or forced by the handler.
    fn apply_subquery(
        &mut self,
        outer: LogicalPlan,
        query: &QueryStmt,
        form: Form<'_>,
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
        as_scalar: bool,
        treat_as_exists: bool,
    ) -> Result<(ScalarSubqueryOutcome, Option<Expression>), PlanError> {
        // Go visits the left operand first, so a subquery inside it is lowered
        // against the enclosing plan before the quantified one
        // (`(select c1 from t2 limit 1) = any (select c1 from t1)`).
        let (outer, left) = match form.left() {
            Some(left) => {
                let (outer, left) = self.rewrite_quantified_left(outer, left, markers)?;
                (outer, Some(left))
            }
            None => (outer, None),
        };
        let (inner, hint_flags) = self.build_expression_subquery(&outer, query, form.ctx())?;
        let inner = match form {
            Form::Scalar => self.mask_scalar_subquery(inner, &outer)?,
            Form::Compare { .. } | Form::In { .. } => self.mask_subquery_result(inner, &outer)?,
            Form::Exists { .. } => inner,
        };
        let mut rewriter = self.expression_rewriter();
        rewriter.as_scalar = as_scalar;
        if let Some(left) = &left {
            rewriter.ctx_stack_append(left.clone(), FieldName::default());
        }
        let outcome = match (form, &left) {
            (Form::Compare { op, all, .. }, Some(left)) => {
                let op = compare_op_from_binary(op)
                    .ok_or_else(|| PlanError::internal("invalid quantified comparison operator"))?;
                ScalarSubqueryOutcome::Applied(rewriter.handle_compare_subquery(outer, left, inner, op, all, hint_flags)?)
            }
            (Form::In { not, .. }, Some(left)) => ScalarSubqueryOutcome::Applied(rewriter.handle_in_subquery(
                outer,
                left,
                inner,
                not,
                as_scalar,
                hint_flags,
                treat_as_exists,
            )?),
            (Form::Exists { not }, _) => rewriter.handle_exist_subquery(outer, inner, not, hint_flags)?,
            _ => rewriter.handle_scalar_subquery(outer, inner, hint_flags)?,
        };
        let published = match &outcome {
            ScalarSubqueryOutcome::Applied(_) if rewriter.as_scalar => Some(rewriter.ctx_stack.pop().ok_or_else(|| {
                PlanError::internal("subquery lowering did not publish its result")
            })?),
            _ => None,
        };
        Ok((outcome, published))
    }

    /// The value of a subquery that reads nothing of its outer plan.
    fn evaluate_applied_subquery(&mut self, inner: &LogicalPlan, form: Form<'_>) -> Result<Expression, PlanError> {
        match form {
            Form::Exists { not } => self.evaluate_subquery(inner, SubqueryKind::Exists, not),
            _ => self.evaluate_subquery(inner, SubqueryKind::Scalar, false),
        }
    }
}

/// The markers of what a subquery published: its column in `applied`, or the
/// columns of `row(...)` when it has several, which the enclosing predicate
/// compares as a row.
fn result_expr(applied: &LogicalPlan, published: Option<Expression>) -> Result<Expr, PlanError> {
    let columns = match &published {
        Some(Expression::ScalarFunction(row)) if row.func_name.lowercase() == "row" => row.args.as_slice(),
        Some(column) => std::slice::from_ref(column),
        None => &[],
    };
    let mut markers = columns
        .iter()
        .map(|column| {
            let Expression::Column(column) = column else {
                return Err(PlanError::internal("subquery lowering did not publish its result column"));
            };
            applied
                .schema()
                .and_then(|schema| schema.columns.iter().position(|candidate| candidate.unique_id == column.unique_id))
                .map(|index| PlanMarker::new(MarkerKind::Column, index).as_expr())
                .ok_or_else(|| PlanError::internal("subquery result is absent from its schema"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    match markers.len() {
        0 => Err(PlanError::internal("subquery lowering did not publish its result column")),
        1 => Ok(markers.remove(0)),
        _ => Ok(Expr::Row(markers)),
    }
}
