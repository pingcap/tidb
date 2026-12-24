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

//! `GROUP BY`, aggregation, `HAVING` and `DISTINCT`.
//!
//! Go sources, by symbol:
//!
//! | Rust | Go `logical_plan_builder.go` |
//! | --- | --- |
//! | [`PlanBuilder::build_aggregation`] | `buildAggregation` (:255) |
//! | [`PlanBuilder::build_distinct`] | `buildDistinct` (:1966) |
//! | [`PlanBuilder::resolve_gby_exprs`] | `resolveGbyExprs` (:4030) + `gbyResolver.Enter`/`Leave` (:3379/:3401) |
//! | [`PlanBuilder::rewrite_gby_exprs`] | `rewriteGbyExprs` (:4066) |
//! | [`PlanBuilder::extract_agg_funcs_in_exprs`] | `extractAggFuncsInExprs` (:2982) |
//! | [`PlanBuilder::extract_agg_funcs_in_select_fields`] | `extractAggFuncsInSelectFields` (:2996) |
//! | [`PlanBuilder::extract_agg_funcs_in_by_items`] | `extractAggFuncsInByItems` (:3011) |
//! | [`PlanBuilder::extract_correlated_agg_funcs`] | `extractCorrelatedAggFuncs` (:3021) |
//! | [`PlanBuilder::resolve_correlated_aggregates`] | `resolveCorrelatedAggregates` (:3306) + `correlatedAggregateResolver` (:3137-3305) |
//! | [`PlanBuilder::resolve_having_and_order_by`] | `resolveHavingAndOrderBy` (:2905) + `havingWindowAndOrderbyExprResolver` (:2661/:2686/:2784) |
//! | [`resolve_from_select_fields`] | `resolveFromSelectFields` (:2607) |
//! | [`PlanBuilder::build_sort_with_check`] | `buildSortWithCheck` (:2403) |
//!
//! `checkOnlyFullGroupBy` and `checkOrderByInDistinct` are in
//! [`super::only_full_group_by`]; `buildExpand` and the `ROLLUP` machinery are
//! in [`super::expand`].
//!
//! # 1. THE MARKER SCHEME, as this batch's main consumer
//!
//! [`super::marker`]'s header names 6c as the batch that must use the ratified
//! kinds and no new side table. It does. The binding, kind by kind:
//!
//! | Go map | [`MarkerKind`] | index means | bound by |
//! | --- | --- | --- | --- |
//! | `aggMapper` / `totalMap` | [`Agg`](MarkerKind::Agg) | position in the extracted aggregate list | [`agg_marker_columns`] |
//! | `havingMap` | [`Having`](MarkerKind::Having) | position in the extracted aggregate list | [`agg_marker_columns`] |
//! | `colMapper` | [`Column`](MarkerKind::Column) | select-list field index | the projection's schema |
//! | `orderMap` | [`OrderBy`](MarkerKind::OrderBy) | select-list field index | the projection's schema |
//! | `correlatedAggMapper` | [`CorrelatedAgg`](MarkerKind::CorrelatedAgg) | index into [`PlanBuilder::correlated_agg_columns`] | that vector |
//!
//! The `Agg`/`Having` binding is the one that needs a word. Go's map value
//! starts as the aggregate's position in `aggFuncList` and is REMAPPED after
//! the aggregation is built:
//!
//! ```text
//! p, aggIndexMap, err = b.buildAggregation(...)
//! for agg, idx := range totalMap { totalMap[agg] = aggIndexMap[idx] }   // :4514
//! ```
//!
//! because `buildAggregation` COMBINES identical aggregates onto one output
//! column. [`PlanBuilder::build_aggregation`] returns that same
//! `aggIndexMap` as a `Vec<usize>`, and [`agg_marker_columns`] composes it
//! with the aggregation's schema to give the column vector a marker index
//! looks up — which is spec rule 4 with Go's own remap folded in, not a
//! second scheme.
//!
//! # 2. HAVING is a Selection ABOVE the Projection
//!
//! Go's `buildSelect` (`:4533`) builds the projection and only then
//!
//! ```text
//! if sel.Having != nil {
//!     b.curClause = havingClause
//!     p, err = b.buildSelection(ctx, p, sel.Having.Expr, havingMap)
//! }
//! ```
//!
//! so the filter reads the PROJECTION's output, which is what makes
//! `select a+1 as b from t having b > 0` resolve `b` at all. That shape is
//! reproduced literally: [`super::PlanBuilder::build_selection`] is called
//! with the projection as its child and [`MarkerKind::Having`] bound. This is
//! also the exact point at which `tidb-executor`'s `driver/having.rs` diverges
//! — its own header says it evaluates the projection LAST, over source rows —
//! so that file is deliberately NOT harvested; only its name resolution
//! transfers, and that already lives in `driver/clause_resolve.rs`, which 6a
//! took.
//!
//! # 3. Narrowings, by exact blocking Go symbol
//!
//! * `aggOrderByResolver` (`:301`), which resolves a `GROUP_CONCAT`'s
//!   `ORDER BY` positions against the call's OWN argument list. `tidb_ast`
//!   already parses that clause into [`tidb_ast::Expr::GroupConcat`]'s
//!   `order_by`, and the positional arm is ported inline in
//!   [`PlanBuilder::build_aggregation`]; the `*ast.PositionExpr` /
//!   `ParamMarkerExpr` arms of the resolver are not, because neither node has
//!   a `tidb_ast` counterpart on this path.
//! * `findJoinFullSchema(p)` (`:645`) in `resolveGbyExprs` (`:4037`) and in
//!   `buildAggregation`'s second `firstrow` loop (`:379`). 6b landed it as
//!   [`super::from::find_join_full_schema`] and both call sites use it.
//! * `driver.ParamMarkerExpr` and `expression.ConstructPositionExpr`
//!   (`gbyResolver.Enter`, `:3383`). A parameter marker as a top-level
//!   GROUP BY item is a POSITION when its value is a small uint, which needs
//!   the execute-time binding this crate has no access to — the same boundary
//!   [`super::PlanBuilder::build_limit`] already names. A bare integer
//!   literal IS handled, since that is the written form.
//! * `expression.ExtractCorColumns` over a subquery's built plan
//!   (`extractCorrelatedAggFuncs`, `:3030`) needs the plan-carrying rewrite,
//!   which is [`super::PlanBuilder::expression_rewriter`]'s seam and not
//!   [`super::PlanBuilder::rewrite_scalar`]'s.
//!   [`PlanBuilder::extract_correlated_agg_funcs`] therefore decides
//!   correlation SYNTACTICALLY: an aggregate every one of whose column
//!   arguments fails to resolve in the current scope but resolves in an outer
//!   one is correlated, which is Go's `len(corCols) > 0 && len(cols) == 0`
//!   over the same two scopes.
//! * `addAliasName` (`:4141`) and the other `canExpandAST` AST writes are in
//!   [`super::create_view`].

use std::collections::BTreeMap;

use tidb_ast::{Expr, GroupByItem, OrderItem, SelectStmt};
use tidb_datatype::{FieldName, FieldType, FieldTypeCode};
use tidb_expression_aggregation::{names as agg_names, AggFuncDesc, ByItems};
use tidb_expr::column::Column;
use tidb_expr::expression::{CorrelatedColumn, Expression};
use tidb_expr::schema::Schema;
use tidb_expr::simple_expr::{extract_columns, extract_cor_columns};
use tidb_exprctx::Columns;

use tidb_infoschema::table_source::TableSource;
use super::marker::{self, MarkerKind, PlanMarker};
use super::{
    find_field_name, hide_rewrite_columns, snapshot_schema_and_names, PlanBuilder, ProjectionField,
};
use crate::expression_rewriter::ClauseCode;
use tidb_planner_core_operator_logicalop::aggregation::LogicalAggregation;
use tidb_planner_core_rule::flags;
use tidb_planner_core_operator_logicalop::LogicalPlan;
use tidb_planner_core_base::PlanError;

// ***** the generic AST traversal every resolver below is written over *****

/// Visits every [`Expr`] of a clause, outermost first, with `f` free to
/// REPLACE the node it is given; returning `true` from `f` skips that node's
/// children.
///
/// Go's resolvers are `ast.Visitor`s over a pointer graph, so a `Leave` that
/// returns a different node rewrites the parent's field in place. This is the
/// value-typed equivalent, and it is what lets every marker substitution below
/// be a single in-place write rather than a rebuild of the enclosing
/// expression.
pub fn visit_exprs(expr: &mut Expr, f: &mut impl FnMut(&mut Expr) -> bool) {
    struct Walker<'f, F> {
        f: &'f mut F,
    }
    impl<F: FnMut(&mut Expr) -> bool> tidb_ast::Visitor for Walker<'_, F> {
        fn enter(&mut self, node: &mut dyn std::any::Any) -> bool {
            // Expression flags and extractors in Go are scoped to one query
            // block: an Expr::Subquery carries HAS_SUBQUERY, but it does not
            // inherit HAS_AGG/HAS_WINDOW from the query below it. Stop at the
            // QueryStmt boundary while still visiting the left-hand value of
            // IN/compare subqueries.
            if node.is::<tidb_ast::QueryStmt>() {
                return true;
            }
            node.downcast_mut::<Expr>()
                .is_some_and(|expr| (self.f)(expr))
        }
        fn leave(&mut self, _node: &mut dyn std::any::Any) -> bool {
            true
        }
    }
    let mut walker = Walker { f };
    tidb_ast::Visitable::accept(expr, &mut walker);
}

/// [`visit_exprs`] without the mutation, over the expression in place.
pub fn walk_exprs(expr: &Expr, f: &mut impl FnMut(&Expr) -> bool) {
    struct Walker<'f, F> {
        f: &'f mut F,
    }
    impl<F: FnMut(&Expr) -> bool> tidb_ast::VisitorRef for Walker<'_, F> {
        fn enter(&mut self, node: &dyn std::any::Any) -> bool {
            // As `visit_exprs`: stop at the QueryStmt boundary.
            if node.is::<tidb_ast::QueryStmt>() {
                return true;
            }
            node.downcast_ref::<Expr>().is_some_and(|expr| (self.f)(expr))
        }
        fn leave(&mut self, _node: &dyn std::any::Any) -> bool {
            true
        }
    }
    let mut walker = Walker { f };
    tidb_ast::Visitable::accept_ref(expr, &mut walker);
}

/// Whether `expr` IS an aggregate call — Go's `*ast.AggregateFuncExpr` test.
#[must_use]
pub fn is_aggregate_call(expr: &Expr) -> bool {
    matches!(expr, Expr::Aggregate { .. } | Expr::GroupConcat { .. })
}

/// Whether `expr` contains a window call anywhere — Go `ast.HasWindowFlag`.
#[must_use]
pub fn has_window_flag(expr: &Expr) -> bool {
    let mut found = false;
    walk_exprs(expr, &mut |node| {
        if matches!(node, Expr::Window { .. }) {
            found = true;
            return true;
        }
        false
    });
    found
}

// ***** the aggregate extractors *****

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `AggregateFuncExtractor` as `extractAggFuncsInExprs` drives it
    /// (`logical_plan_builder.go:2982`): collect every aggregate call, and
    /// substitute a [`MarkerKind::Agg`] marker for it.
    ///
    /// Go's extractor SKIPS an aggregate already claimed by
    /// `b.correlatedAggMapper` (`skipAggMap`), because that one belongs to an
    /// OUTER query block and was built there. Here such a node already carries
    /// a [`MarkerKind::CorrelatedAgg`] marker and so is no longer an
    /// `Expr::Aggregate` at all, which is the same skip by construction.
    ///
    /// Nesting: Go's extractor returns `true` from `Enter` on an aggregate, so
    /// an aggregate INSIDE an aggregate is never separately collected. The
    /// `true` returned below is that.
    pub fn extract_agg_funcs_in_exprs(&self, exprs: &mut [Expr]) -> Vec<Expr> {
        let mut found = Vec::new();
        for expr in exprs {
            visit_exprs(expr, &mut |node| {
                if !is_aggregate_call(node) {
                    return false;
                }
                let replaced =
                    marker::substitute(node, PlanMarker::new(MarkerKind::Agg, found.len()));
                found.push(replaced);
                true
            });
        }
        found
    }

    /// Go `extractAggFuncsInSelectFields(fields)`
    /// (`logical_plan_builder.go:2996`).
    pub fn extract_agg_funcs_in_select_fields(&self, fields: &mut [ProjectionField]) -> Vec<Expr> {
        let mut exprs: Vec<Expr> = fields.iter().map(|field| field.expr.clone()).collect();
        let found = self.extract_agg_funcs_in_exprs(&mut exprs);
        for (field, expr) in fields.iter_mut().zip(exprs) {
            field.expr = expr;
        }
        found
    }

    /// Go `extractAggFuncsInByItems(byItems)`
    /// (`logical_plan_builder.go:3011`).
    pub fn extract_agg_funcs_in_by_items(&self, items: &mut [OrderItem]) -> Vec<Expr> {
        let mut exprs: Vec<Expr> = items.iter().map(|item| item.expr.clone()).collect();
        let found = self.extract_agg_funcs_in_exprs(&mut exprs);
        for (item, expr) in items.iter_mut().zip(exprs) {
            item.expr = expr;
        }
        found
    }

    /// Go `extractCorrelatedAggFuncs(ctx, p, aggFuncs)`
    /// (`logical_plan_builder.go:3021`): the aggregates whose arguments read
    /// ONLY outer columns, which therefore belong to the outer query block.
    ///
    /// Go's test is `len(corCols) > 0 && len(cols) == 0` over the BUILT
    /// arguments. See this module's narrowing for why the same test is made
    /// against the two name scopes rather than against a built plan.
    #[must_use]
    pub fn extract_correlated_agg_funcs(
        &self,
        agg_funcs: &[Expr],
        names: &[FieldName],
    ) -> Vec<usize> {
        // "If decorrelation is disabled, don't extract correlated aggregates"
        // (`:3035`).
        if self.no_decorrelate {
            return Vec::new();
        }
        let mut outer = Vec::new();
        for (position, agg) in agg_funcs.iter().enumerate() {
            let mut has_inner = false;
            let mut has_outer = false;
            walk_exprs(agg, &mut |node| {
                let Expr::Column(path) = node else {
                    return false;
                };
                if find_field_name(names, path).is_some() {
                    has_inner = true;
                } else if self
                    .outer_names
                    .iter()
                    .any(|scope| find_field_name(scope, path).is_some())
                {
                    has_outer = true;
                }
                true
            });
            if has_outer && !has_inner {
                outer.push(position);
            }
        }
        outer
    }

    /// Go `resolveCorrelatedAggregates(ctx, sel, p)`
    /// (`logical_plan_builder.go:3306`), over `correlatedAggregateResolver`
    /// (`:3137-3305`).
    ///
    /// An aggregate written inside a SUBQUERY but reading only THIS block's
    /// columns must be evaluated HERE — `select (select count(a)) from t`
    /// counts `t`'s rows. Go's resolver descends into every subquery of the
    /// select list, the HAVING and the ORDER BY, lifts such aggregates into
    /// the select list as auxiliary fields, and records the field index in
    /// `correlatedAggMap` so the subquery's own build finds the already-built
    /// column.
    ///
    /// Here the lift is the same, and the record is a
    /// [`MarkerKind::CorrelatedAgg`] marker substituted for the aggregate
    /// INSIDE the subquery, indexing [`PlanBuilder::correlated_agg_columns`].
    /// The auxiliary field carries Go's `sel_subq_agg_<n>` alias.
    ///
    /// # Errors
    ///
    /// None on this path; the signature matches its Go sibling so the caller's
    /// `?` chain is uniform.
    pub fn resolve_correlated_aggregates(
        &mut self,
        fields: &mut Vec<ProjectionField>,
        having: Option<&mut Expr>,
        order_by: &mut [OrderItem],
        names: &std::sync::Arc<Vec<FieldName>>,
        outer_schema: &std::sync::Arc<Schema>,
    ) -> Result<Vec<Expr>, PlanError> {
        let mut lifted = Vec::new();
        let mut clauses: Vec<&mut Expr> = Vec::new();
        // Go visits the select list, then HAVING, then ORDER BY, in that
        // order; the marker indices below follow it.
        let mut field_exprs: Vec<Expr> = fields.iter().map(|field| field.expr.clone()).collect();
        for expr in &mut field_exprs {
            clauses.push(expr);
        }
        if let Some(having) = having {
            clauses.push(having);
        }
        for item in order_by.iter_mut() {
            clauses.push(&mut item.expr);
        }

        // Markers number `correlatedAggMapper` slots across the statement.
        let slot_base = self.correlated_agg_columns.len();
        let mut error_slot = None;
        for clause in clauses {
            visit_exprs(clause, &mut |node| {
                // Only a SUBQUERY's interior is Go's concern here: an
                // aggregate written directly in this block is the ordinary
                // extractor's. Go's resolver enters every `SelectStmt`, so
                // EXISTS, IN and quantified-comparison subqueries count too.
                let Some(subquery) = subquery_of(node) else {
                    return false;
                };
                let mut inner = (**subquery).clone();
                let mut scopes = Vec::new();
                if let Err(error) = self.lift_correlated_aggregates_in_query(
                    &mut inner,
                    (outer_schema, names),
                    &mut scopes,
                    slot_base,
                    &mut lifted,
                ) {
                    // The visitor API has no Result channel. Preserve the
                    // first planner error and stop this subtree; it is
                    // returned immediately after the walk.
                    error_slot.get_or_insert(error);
                    return true;
                }
                **subquery_of(node).expect("matched above") = inner;
                true
            });
            if let Some(error) = error_slot.take() {
                return Err(error);
            }
        }
        for (index, expr) in field_exprs.into_iter().enumerate() {
            fields[index].expr = expr;
        }

        // `:3350` each lifted aggregate becomes an auxiliary select field, and
        // its marker index is the position in `correlated_agg_columns` the
        // aggregation will later fill.
        let mut appended = Vec::with_capacity(lifted.len());
        for agg in lifted {
            let position = fields.len();
            fields.push(ProjectionField {
                default_name: None,
                window_spec_column: false,
                expr: agg.clone(),
                column_reference: false,
                alias: Some(format!("sel_subq_agg_{position}")),
                text: None,
                hidden: true,
            });
            if self.can_expand_ast {
                // Go keeps the aggregate in the subquery's AST; the marker
                // that replaced it here is this builder's.
                self.expanded_correlated_aggs
                    .insert(self.correlated_agg_columns.len(), agg.clone());
            }
            self.correlated_agg_columns
                .push(CorrelatedColumn::default());
            appended.push(agg);
        }
        Ok(appended)
    }

    /// Builds only a scalar subquery's local FROM scope, matching the first
    /// phase of Go `correlatedAggregateResolver.resolveSelect`. Aggregate
    /// ownership cannot be inferred from spelling: an unqualified `a` in
    /// `SELECT SUM(a) FROM t` is local when `t.a` exists, even if the outer
    /// block also has an `a`.
    fn subquery_source_scope(
        &mut self,
        select: &SelectStmt,
    ) -> Result<(std::sync::Arc<Schema>, std::sync::Arc<Vec<FieldName>>), PlanError> {
        let handle_depth = self.handle_helper.depth();
        let cte_depth = self.outer_ctes.len();
        let result = (|| {
            if let Some(with) = &select.with {
                let query = tidb_ast::QueryStmt::Select(Box::new(select.clone()));
                self.build_with(with, &super::cte::update_cte_consumer_count(&query, with))?;
            }
            self.build_table_refs(select.from.as_ref())
        })();
        while self.handle_helper.depth() > handle_depth {
            self.handle_helper.pop_map();
        }
        self.outer_ctes.truncate(cte_depth);
        let plan = result?;
        let schema = plan.schema_shared().cloned().unwrap_or_default();
        let names = plan.output_names_shared().cloned().unwrap_or_default();
        plan.dismantle();
        Ok((schema, names))
    }
}

/// The query a subquery-carrying expression holds: `(SELECT ...)`, `EXISTS`,
/// `IN (SELECT ...)` and `<op> ANY|ALL (SELECT ...)`.
fn subquery_of(expr: &mut Expr) -> Option<&mut tidb_ast::NodeBox<tidb_ast::QueryStmt>> {
    match expr {
        Expr::Subquery(subquery)
        | Expr::Exists { subquery, .. }
        | Expr::InSubquery { subquery, .. }
        | Expr::CompareSubquery { subquery, .. } => Some(subquery),
        _ => None,
    }
}

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `correlatedAggregateResolver.Enter` over one nested query: a
    /// set operation's every SELECT is entered.
    fn lift_correlated_aggregates_in_query(
        &mut self,
        query: &mut tidb_ast::QueryStmt,
        outer: (&std::sync::Arc<Schema>, &std::sync::Arc<Vec<FieldName>>),
        scopes: &mut Vec<(std::sync::Arc<Schema>, std::sync::Arc<Vec<FieldName>>)>,
        slot_base: usize,
        lifted: &mut Vec<Expr>,
    ) -> Result<(), PlanError> {
        match query {
            tidb_ast::QueryStmt::Select(select) => {
                self.lift_correlated_aggregates_in_select(select, outer, scopes, slot_base, lifted)
            }
            tidb_ast::QueryStmt::SetOpr(set_opr) => {
                self.lift_correlated_aggregates_in_set_opr(set_opr, outer, scopes, slot_base, lifted)
            }
        }
    }

    fn lift_correlated_aggregates_in_set_opr(
        &mut self,
        set_opr: &mut tidb_ast::SetOprStmt,
        outer: (&std::sync::Arc<Schema>, &std::sync::Arc<Vec<FieldName>>),
        scopes: &mut Vec<(std::sync::Arc<Schema>, std::sync::Arc<Vec<FieldName>>)>,
        slot_base: usize,
        lifted: &mut Vec<Expr>,
    ) -> Result<(), PlanError> {
        for term in &mut set_opr.terms {
            match &mut term.body {
                tidb_ast::SetOprTermBody::Select(select) => {
                    self.lift_correlated_aggregates_in_select(select, outer, scopes, slot_base, lifted)?;
                }
                tidb_ast::SetOprTermBody::Nested(nested) => {
                    self.lift_correlated_aggregates_in_set_opr(nested, outer, scopes, slot_base, lifted)?;
                }
            }
        }
        Ok(())
    }

    /// Go `correlatedAggregateResolver.resolveSelect` (`:3163`), with its
    /// recursive `resolveCorrelatedAggregates` folded in: an aggregate in
    /// `select` -- or in any query nested in it, FROM-derived tables included
    /// -- bubbles out one level at a time while every column it reads
    /// resolves outside that level (`extractCorrelatedAggFuncs`: correlated
    /// columns and no plain ones). The ones that reach the CURRENT block
    /// (`outer`) are replaced by a [`MarkerKind::CorrelatedAgg`] marker and
    /// handed back to be lifted; the rest stay for the level that owns their
    /// columns, whose own build resolves them.
    fn lift_correlated_aggregates_in_select(
        &mut self,
        select: &mut SelectStmt,
        outer: (&std::sync::Arc<Schema>, &std::sync::Arc<Vec<FieldName>>),
        scopes: &mut Vec<(std::sync::Arc<Schema>, std::sync::Arc<Vec<FieldName>>)>,
        slot_base: usize,
        lifted: &mut Vec<Expr>,
    ) -> Result<(), PlanError> {
        // The scope stack Go's `Enter` pushed: the current block, then every
        // level between it and this SELECT. The sources are built before
        // any marker enters this SELECT's derived tables -- a marker resolves
        // only once the current block's aggregation fills its slot.
        let depth = self.outer_schemas.len();
        self.outer_schemas.push(outer.0.clone());
        self.outer_names.push(outer.1.clone());
        for (schema, names) in scopes.iter() {
            self.outer_schemas.push(schema.clone());
            self.outer_names.push(names.clone());
        }
        let own = self.subquery_source_scope(select);
        self.outer_schemas.truncate(depth);
        self.outer_names.truncate(depth);
        let own = own?;
        // Go `collectFromTableRefs`: a FROM-derived table sees the levels
        // around this SELECT but not this SELECT's own sources.
        if let Some(from) = select.from.as_mut() {
            self.lift_correlated_aggregates_in_join(from, outer, scopes, slot_base, lifted)?;
        }

        let mut clauses: Vec<&mut Expr> = Vec::new();
        for field in select.fields.fields_mut() {
            if let tidb_ast::SelectField::Expr { expr, .. } = field {
                clauses.push(expr);
            }
        }
        if let Some(having) = select.having.as_mut() {
            clauses.push(having);
        }
        for item in select.order_by.iter_mut() {
            clauses.push(&mut item.expr);
        }
        if let Some(where_clause) = select.where_clause.as_mut() {
            clauses.push(where_clause);
        }
        for item in select.group_by.iter_mut() {
            clauses.push(&mut item.expr);
        }
        scopes.push(own);
        let mut result = Ok(());
        for clause in clauses {
            result =
                self.lift_correlated_aggregates_in_expr(clause, outer, scopes, slot_base, lifted);
            if result.is_err() {
                break;
            }
        }
        scopes.pop();
        result
    }

    /// One clause of [`Self::lift_correlated_aggregates_in_select`], in Go's
    /// order: `extractCorrelatedAggFuncs` walks the aggregates as
    /// `AggregateFuncExtractor` collects them -- innermost first -- and maps
    /// each one it has seen to -1, which the rewrite of an enclosing
    /// aggregate's arguments reads as a NULL constant. So an aggregate's own
    /// arguments are lifted first, and it is lifted itself only if what is
    /// left of them reads the current block (`(select sum(count(a)))` lifts
    /// `count(a)` and keeps the `sum`). A query in an argument is entered too
    /// (`sum((select count(a)))`).
    fn lift_correlated_aggregates_in_expr(
        &mut self,
        expr: &mut Expr,
        outer: (&std::sync::Arc<Schema>, &std::sync::Arc<Vec<FieldName>>),
        scopes: &mut Vec<(std::sync::Arc<Schema>, std::sync::Arc<Vec<FieldName>>)>,
        slot_base: usize,
        lifted: &mut Vec<Expr>,
    ) -> Result<(), PlanError> {
        let mut error_slot = None;
        visit_exprs(expr, &mut |node| {
            if error_slot.is_some() {
                return true;
            }
            if is_aggregate_call(node) {
                let operands: Vec<&mut Expr> = match node {
                    Expr::Aggregate { args, .. } => args.iter_mut().collect(),
                    Expr::GroupConcat { args, order_by, .. } => args
                        .iter_mut()
                        .chain(order_by.iter_mut().map(|item| &mut item.expr))
                        .collect(),
                    _ => Vec::new(),
                };
                for operand in operands {
                    if let Err(error) = self.lift_correlated_aggregates_in_expr(
                        operand, outer, scopes, slot_base, lifted,
                    ) {
                        error_slot = Some(error);
                        return true;
                    }
                }
                if belongs_to_the_current_block(node, outer.1, scopes, &self.outer_names) {
                    let replaced = marker::substitute(
                        node,
                        PlanMarker::new(MarkerKind::CorrelatedAgg, slot_base + lifted.len()),
                    );
                    lifted.push(replaced);
                }
                return true;
            }
            let Some(subquery) = subquery_of(node) else {
                return false;
            };
            if let Err(error) =
                self.lift_correlated_aggregates_in_query(subquery, outer, scopes, slot_base, lifted)
            {
                error_slot = Some(error);
            }
            true
        });
        match error_slot {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// The FROM tree's derived tables (and the subqueries of its ON
    /// conditions), each a nested level.
    fn lift_correlated_aggregates_in_join(
        &mut self,
        join: &mut tidb_ast::Join,
        outer: (&std::sync::Arc<Schema>, &std::sync::Arc<Vec<FieldName>>),
        scopes: &mut Vec<(std::sync::Arc<Schema>, std::sync::Arc<Vec<FieldName>>)>,
        slot_base: usize,
        lifted: &mut Vec<Expr>,
    ) -> Result<(), PlanError> {
        let mut nodes = vec![&mut join.left];
        if let Some(right) = join.right.as_mut() {
            nodes.push(right);
        }
        for node in nodes {
            match node {
                tidb_ast::JoinNode::Table(_) => {}
                tidb_ast::JoinNode::Derived { subquery, .. } => {
                    self.lift_correlated_aggregates_in_query(subquery, outer, scopes, slot_base, lifted)?;
                }
                tidb_ast::JoinNode::Join(inner) => {
                    self.lift_correlated_aggregates_in_join(inner, outer, scopes, slot_base, lifted)?;
                }
            }
        }
        if let Some(on) = join.on.as_mut() {
            let mut error_slot = None;
            visit_exprs(on, &mut |node| {
                let Some(subquery) = subquery_of(node) else {
                    return false;
                };
                if let Err(error) = self.lift_correlated_aggregates_in_query(
                    subquery, outer, scopes, slot_base, lifted,
                ) {
                    error_slot.get_or_insert(error);
                }
                true
            });
            if let Some(error) = error_slot {
                return Err(error);
            }
        }
        Ok(())
    }
}

/// Go `extractCorrelatedAggFuncs`' test at every level up to the current
/// block: the aggregate belongs to the innermost block that owns a column its
/// ARGUMENTS read, by SQL's innermost-first rule. That is the current one
/// when a column resolves in its `current_names`, none in a nested level of
/// `scopes`, and any other in the blocks around it (`outer_names`). A nested
/// aggregate (lifted to a marker or not) reads nothing: Go rewrites it as the
/// NULL its -1 `aggMapper` slot stands for.
fn belongs_to_the_current_block(
    aggregate: &Expr,
    current_names: &[FieldName],
    scopes: &[(std::sync::Arc<Schema>, std::sync::Arc<Vec<FieldName>>)],
    outer_names: &[std::sync::Arc<Vec<FieldName>>],
) -> bool {
    let args: &[Expr] = match aggregate {
        Expr::Aggregate { args, .. } | Expr::GroupConcat { args, .. } => args,
        _ => return false,
    };
    let mut reads_current = false;
    let mut reads_no_nested = true;
    for arg in args {
        walk_exprs(arg, &mut |inner| {
            if is_aggregate_call(inner) || PlanMarker::from_expr(inner).is_some() {
                return true;
            }
            let Expr::Column(path) = inner else {
                return false;
            };
            if scopes
                .iter()
                .rev()
                .any(|(_, names)| find_field_name(names, path).is_some())
            {
                reads_no_nested = false;
            } else if find_field_name(current_names, path).is_some() {
                reads_current = true;
            } else if !outer_names.iter().any(|names| find_field_name(names, path).is_some()) {
                reads_no_nested = false;
            }
            true
        });
    }
    reads_current && reads_no_nested
}

// ***** GROUP BY resolution *****

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `resolveGbyExprs(p, gby, fields)`
    /// (`logical_plan_builder.go:4030`), over `gbyResolver.Enter`/`Leave`
    /// (`:3379`/`:3401`).
    ///
    /// A GROUP BY item is resolved against the SOURCE scope first and the
    /// select list second — the reverse of ORDER BY. Go's rule, restated:
    ///
    /// * a bare integer is a 1-based select-list POSITION (`:3436`), and it is
    ///   an error for that field to contain an aggregate or a window call;
    /// * an unqualified column that the source scope knows, or that appears
    ///   INSIDE a larger expression (`inExpr`), stays a column;
    /// * otherwise a select-list alias wins and the item BECOMES that field's
    ///   expression — which is why `select a+1 as b from t group by b` groups
    ///   by `a+1` and not by an output column.
    ///
    /// # Errors
    ///
    /// `ErrWrongGroupField` for a position naming an aggregate or window
    /// field, `ErrUnknownColumn` for a position out of range, and
    /// `ErrIllegalReference` for an alias naming an aggregate or window field.
    pub fn resolve_gby_exprs(
        &mut self,
        group_by: &[GroupByItem],
        fields: &[ProjectionField],
        names: &[FieldName],
    ) -> Result<Vec<Expr>, PlanError> {
        self.cur_clause = ClauseCode::GroupBy;
        let mut resolved = Vec::with_capacity(group_by.len());
        for item in group_by {
            let mut expr = item.expr.clone();
            // Go ValueExpr stores booleans as int64, and parser ByItem
            // converts that value to a position before group resolution.
            if let Expr::Bool(value) = expr {
                expr = Expr::Int(tidb_ast::ToSmolStr::to_smolstr(&usize::from(value)));
            }
            // `gbyResolver.Enter`'s `exprDepth == 1` test: only a TOP-LEVEL
            // integer is a position.
            if let Expr::Int(digits) = &expr {
                let position: usize = digits
                    .parse()
                    .map_err(|_| PlanError::internal("Unknown column in 'group statement'"))?;
                let field = fields.get(position.wrapping_sub(1)).ok_or_else(|| {
                    PlanError::internal(format!("Unknown column '{position}' in 'group statement'"))
                })?;
                if aggregate_anywhere(&field.expr) || has_window_flag(&field.expr) {
                    let label = field
                        .alias
                        .clone()
                        .or_else(|| field.text.clone())
                        .unwrap_or_default();
                    return Err(PlanError::from(
                        tidb_plannererrors::ERR_WRONG_GROUP_FIELD
                            .gen_with_stack_by_args(&[label.into()]),
                    ));
                }
                resolved.push(field.expr.clone());
                continue;
            }
            // `gbyResolver.Leave`'s `*ast.ColumnNameExpr` arm. `in_expr` is
            // Go's flag for "this column is nested inside a larger
            // expression", which suppresses the select-list fallback.
            let mut error = None;
            let top_level = matches!(expr, Expr::Column(_));
            visit_exprs(&mut expr, &mut |node| {
                let Expr::Column(path) = node else {
                    // Go sets `inExpr` on any node that is not a value, a
                    // column, or parentheses; a nested column below such a
                    // node is resolved against the source only.
                    return false;
                };
                let in_source = find_field_name(names, path).is_some();
                if in_source && !top_level {
                    return true;
                }
                // Go consults the select list for a top-level name even when
                // the source has it, and reports an ambiguous list as the
                // GROUP BY name in 'group statement'.
                let index = match resolve_from_select_fields(path, fields, false) {
                    Ok(index) => index,
                    Err(_) => {
                        error = Some(PlanError::from(
                            tidb_plannererrors::ERR_AMBIGUOUS.gen_with_stack_by_args(
                                &[
                                    (path
                                        .last()
                                        .map(|name| tidb_mysql::to_lowercase(name))
                                        .unwrap_or_default())
                                    .into(),
                                    "group statement".into(),
                                ],
                            ),
                        ));
                        return true;
                    }
                };
                if in_source {
                    return true;
                }
                let Some(index) = index else {
                    return true;
                };
                let field = &fields[index];
                if aggregate_anywhere(&field.expr) {
                    error = Some(PlanError::from(
                        tidb_plannererrors::ERR_ILLEGAL_REFERENCE
                            .gen_with_stack_by_args(&[
                                (path.last().map(ToString::to_string).unwrap_or_default()).into(),
                                "reference to group function".into(),
                            ]),
                    ));
                } else if has_window_flag(&field.expr) {
                    error = Some(PlanError::from(
                        tidb_plannererrors::ERR_ILLEGAL_REFERENCE
                            .gen_with_stack_by_args(&[
                                (path.last().map(ToString::to_string).unwrap_or_default()).into(),
                                "reference to window function".into(),
                            ]),
                    ));
                } else {
                    *node = field.expr.clone();
                }
                true
            });
            if let Some(error) = error {
                return Err(error);
            }
            resolved.push(expr);
        }
        Ok(resolved)
    }

    /// Go `rewriteGbyExprs(ctx, p, gby, items)`
    /// (`logical_plan_builder.go:4066`): build each resolved item against the
    /// child plan.
    ///
    /// # Errors
    ///
    /// The expression build error for any item.
    pub fn rewrite_gby_exprs(
        &mut self,
        items: &[Expr],
        schema: &Schema,
        names: &[FieldName],
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
    ) -> Result<Vec<Expression>, PlanError> {
        items
            .iter()
            .map(|item| self.rewrite_scalar(item, schema, names, markers))
            .collect()
    }

    /// Plan-aware GROUP BY rewriting, retaining qualified columns hidden by a
    /// coalesced `USING`/`NATURAL` join in its `FullSchema` lookup.
    ///
    /// Go `resolveGbyExprs` rewrites each item with `b.rewrite(ctx, expr, p,
    /// nil, true)` and keeps the plan it returns, so a subquery in an item --
    /// `GROUP BY aa` over `SELECT (SELECT ...) aa` -- is lowered against the
    /// source plan first, before the WHERE selection is built over it.
    pub fn rewrite_gby_exprs_with_plan(
        &mut self,
        items: &[Expr],
        mut plan: LogicalPlan,
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
    ) -> Result<(LogicalPlan, Vec<Expression>), PlanError> {
        let mut rewritten = Vec::with_capacity(items.len());
        for item in items {
            let mut item = Self::clause_scratch(item);
            let (lowered_plan, lowered) = self.lower_scalar_subqueries(plan, &mut item)?;
            plan = lowered_plan;
            let expression = if lowered {
                let mut markers = markers.clone();
                markers.insert(
                    MarkerKind::Column,
                    snapshot_schema_and_names(&plan).0.columns.clone(),
                );
                self.rewrite_scalar_with_plan(&item, &plan, &markers)?
            } else {
                self.rewrite_scalar_with_plan(&item, &plan, markers)?
            };
            rewritten.push(expression);
        }
        Ok((plan, rewritten))
    }
}

/// Go `resolveFromSelectFields(v, fields, ignoreAsName)`
/// (`logical_plan_builder.go:2607`): the select-list index an unqualified name
/// resolves to.
///
/// Go's precedence, and the one `tidb-executor`'s `driver/clause_resolve.rs`
/// already got right: an ALIAS match wins outright; among fields that ARE the
/// same column, the first wins and a genuinely different column with the same
/// name is ambiguous (Go raises `ErrAmbiguous`, which here is `None` — the
/// caller falls through to source resolution and reports the column).
/// An AUXILIARY field is never matched, which is Go's `field.Auxiliary`
/// continue and is what [`ProjectionField::hidden`] carries.
#[must_use]
pub fn resolve_from_select_fields(
    path: &[tidb_ast::Name],
    fields: &[ProjectionField],
    ignore_as_name: bool,
) -> Result<Option<usize>, PlanError> {
    let [name] = path else {
        return Ok(None);
    };
    let mut matched: Option<usize> = None;
    for (index, field) in fields.iter().enumerate() {
        if field.hidden {
            continue;
        }
        // Go `matchField`: an alias decides unless ignored; a column field
        // matches its name, and a function call its written text (issue
        // 7331, `group by `concat(k1,k2)``).
        let by_expression = |field: &ProjectionField| match &field.expr {
            Expr::Column(p) => p
                .last()
                .is_some_and(|last| super::lower_name_matches(last, name)),
            Expr::Func { .. } => field
                .text
                .as_deref()
                .is_some_and(|text| super::lower_name_matches(text, name)),
            _ => false,
        };
        let matches = if ignore_as_name {
            by_expression(field)
        } else {
            match &field.alias {
                Some(alias) => super::lower_name_matches(alias, name),
                None => by_expression(field),
            }
        };
        if !matches {
            continue;
        }
        // A field that is NOT a column resolves immediately; Go returns `i`
        // without the ambiguity bookkeeping.
        let Expr::Column(current) = &field.expr else {
            return Ok(Some(index));
        };
        match matched {
            None => matched = Some(index),
            Some(previous) => {
                let Expr::Column(earlier) = &fields[previous].expr else {
                    continue;
                };
                // Go: ambiguous unless one name is a PREFIX-qualified form of
                // the other (`Name.Match`), naming the later column.
                if !column_paths_match(earlier, current) {
                    return Err(PlanError::from(
                        tidb_plannererrors::ERR_AMBIGUOUS.gen_with_stack_by_args(&[
                            (current
                                .last()
                                .map(|name| tidb_mysql::to_lowercase(name))
                                .unwrap_or_default())
                            .into(),
                            "field list".into(),
                        ]),
                    ));
                }
            }
        }
    }
    Ok(matched)
}

/// Go `ast.ColumnName.Match`: two written names denote the same column when
/// every qualifier both of them carry agrees.
fn column_paths_match(left: &[tidb_ast::Name], right: &[tidb_ast::Name]) -> bool {
    let mut pairs = left.iter().rev().zip(right.iter().rev());
    pairs.all(|(l, r)| super::lower_name_matches(l, r))
}

/// Whether `expr` contains an aggregate call anywhere.
#[must_use]
pub fn aggregate_anywhere(expr: &Expr) -> bool {
    let mut found = false;
    walk_exprs(expr, &mut |node| {
        if is_aggregate_call(node) {
            found = true;
            return true;
        }
        false
    });
    found
}

// ***** HAVING and ORDER BY resolution *****

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `resolveHavingAndOrderBy(ctx, sel, p)`
    /// (`logical_plan_builder.go:2905`)'s HAVING half, over
    /// `havingWindowAndOrderbyExprResolver.Leave` (`:2784`). 6a already landed
    /// the ORDER BY half as [`PlanBuilder::resolve_order_by`].
    ///
    /// Two things happen to the HAVING clause, and both are marker
    /// substitutions:
    ///
    /// * every AGGREGATE call becomes an auxiliary select field named
    ///   `sel_agg_<n>` and is replaced by a [`MarkerKind::Having`] marker —
    ///   Go's `aggMapper[v] = len(a.selectFields)`. It must become a field
    ///   because `having sum(b) < 0` over `select a+1 as b` has to build
    ///   `sum(a+1)`, which is only possible before the projection exists;
    /// * every COLUMN reference resolves SELECT-LIST FIRST (`resolveFieldsFirst`
    ///   is `true` for HAVING outside an aggregate) and becomes a
    ///   [`MarkerKind::Column`] marker on that field's index.
    ///
    /// A column inside a HAVING aggregate is the opposite: Go replaces the
    /// node with `a.selectFields[index].Expr` outright (`:2896`), because the
    /// aggregate is going to be built over SOURCE columns. That arm is here
    /// too.
    ///
    /// Returns the aggregates lifted out of HAVING, in the order their markers
    /// index.
    ///
    /// # Errors
    ///
    /// `ErrWindowInvalidWindowFuncUse` for a window call written in HAVING,
    /// `ErrWindowInvalidWindowFuncAliasUse` for the alias of a select field
    /// that contains one, and `ErrUnknownColumn` for a name no scope resolves.
    pub fn resolve_having_and_order_by(
        &mut self,
        having: &mut Expr,
        fields: &mut Vec<ProjectionField>,
        names: &[FieldName],
        gby_exprs: &[Expr],
    ) -> Result<Vec<Expr>, PlanError> {
        self.cur_clause = ClauseCode::Having;
        let mut aggregates = Vec::new();
        let mut error = None;

        // Pass 1: the aggregates. Done first so that pass 2's select-list
        // resolution sees the auxiliary fields Go's single traversal appends
        // as it goes.
        visit_exprs(having, &mut |node| {
            if let Expr::Window { name, .. } = node {
                error = Some(PlanError::from(
                    tidb_plannererrors::ERR_WINDOW_INVALID_WINDOW_FUNC_USE
                        .gen_with_stack_by_args(&[(name).to_ascii_lowercase().into()]),
                ));
                return true;
            }
            if !is_aggregate_call(node) {
                return false;
            }
            let mut agg =
                marker::substitute(node, PlanMarker::new(MarkerKind::Having, aggregates.len()));
            // `:2896` inside an aggregate, a select-list name stands for that
            // field's EXPRESSION, not for its output column.
            visit_exprs(&mut agg, &mut |inner| {
                let Expr::Column(path) = inner else {
                    return false;
                };
                if find_field_name(names, path).is_some() {
                    return true;
                }
                match resolve_from_select_fields(path, fields, false) {
                    Ok(Some(index)) => *inner = fields[index].expr.clone(),
                    Ok(None) => {}
                    Err(ambiguous) => error = Some(ambiguous),
                }
                true
            });
            aggregates.push(agg);
            true
        });
        if let Some(error) = error {
            return Err(error);
        }

        // Pass 2: the bare columns.
        let old_len = fields.len();
        visit_exprs(having, &mut |node| {
            if !matches!(node, Expr::Column(_)) {
                return false;
            }
            if PlanMarker::from_expr(node).is_some() {
                return true;
            }
            let Expr::Column(path) = &*node else {
                return true;
            };
            let path = path.clone();
            // Go `havingWindowAndOrderbyExprResolver.Leave`'s GROUP BY check
            // (`logical_plan_builder.go:2882`): when the name matches a GROUP
            // BY item, `resolveFieldsFirst` becomes false, so the name is
            // resolved through the SOURCE plan and `resolveFromPlan` appends
            // an auxiliary select field for it. That is what keeps
            // `select count(*) from t group by a having a > 1` working even
            // though `a` is not selected: the aggregation carries it as a
            // hidden `firstrow()` column.
            let matches_group_by = gby_exprs.iter().any(
                |item| matches!(item, Expr::Column(grouped) if column_paths_match(grouped, &path)),
            );
            if matches_group_by {
                if let Some(source) = find_field_name(names, &path) {
                    let name = &names[source];
                    let mut canonical_path = tidb_ast::NamePath::new();
                    if !name.names.database.original.is_empty() {
                        canonical_path.push(name.names.database.original.as_str());
                    }
                    if !name.names.table.original.is_empty() {
                        canonical_path.push(name.names.table.original.as_str());
                    }
                    canonical_path.push(name.names.column.original.as_str());
                    let canonical = Expr::Column(canonical_path.clone());
                    // Go `resolveFromPlan`'s final loop: ANY select field (the
                    // list's own or an auxiliary one appended earlier) that is
                    // this column is reused; only a column nothing selects
                    // gets a new auxiliary field.
                    let index = match fields.iter().position(|field| {
                        matches!(&field.expr, Expr::Column(candidate)
                            if column_paths_match(candidate, &canonical_path))
                    }) {
                        Some(position) => position,
                        None => {
                            fields.push(ProjectionField {
                                default_name: None,
                                window_spec_column: false,
                                expr: canonical,
                                column_reference: true,
                                alias: None,
                                text: None,
                                hidden: true,
                            });
                            fields.len() - 1
                        }
                    };
                    marker::substitute(node, PlanMarker::new(MarkerKind::Column, index));
                    return true;
                }
            }
            // `resolveFieldsFirst`: HAVING resolves the select list first.
            match resolve_from_select_fields(&path, &fields[..old_len], false) {
                Ok(Some(index)) => {
                    if has_window_flag(&fields[index].expr) {
                        error = Some(PlanError::from(
                            tidb_plannererrors::ERR_WINDOW_INVALID_WINDOW_FUNC_ALIAS_USE
                                .gen_with_stack_by_args(&[path.last().map_or("", |name| name.as_ref()).into()]),
                        ));
                        return true;
                    }
                    marker::substitute(node, PlanMarker::new(MarkerKind::Column, index));
                    return true;
                }
                Ok(None) => {}
                Err(ambiguous) => {
                    error = Some(ambiguous);
                    return true;
                }
            }
            // `:2841` "For SQLs like: select a from t b having b.a" — a
            // QUALIFIED name the select list does not name may still resolve
            // through the source plan, but Go then requires a SELECT FIELD
            // holding that source column (`resolveFromPlan`'s final loop over
            // `selectFields`). An UNQUALIFIED name never falls back, and a
            // qualified source column the select list does not project is
            // 1054.
            if path.len() > 1 && find_field_name(names, &path).is_some() {
                if let Some(index) = fields[..old_len].iter().position(|field| {
                    !field.hidden
                        && matches!(&field.expr, Expr::Column(candidate)
                            if column_paths_match(candidate, &path))
                }) {
                    marker::substitute(node, PlanMarker::new(MarkerKind::Column, index));
                    return true;
                }
            }
            // `:2861` an UNQUALIFIED name the select list does not name by
            // alias matches a field's own column, the alias ignored
            // (`resolveFromSelectFields(v, a.selectFields, true)`): `select c1
            // as a from t having c1 = 1` compares the selected `c1`.
            if path.len() == 1 {
                match resolve_from_select_fields(&path, &fields[..old_len], true) {
                    Ok(Some(index)) => {
                        marker::substitute(node, PlanMarker::new(MarkerKind::Column, index));
                        return true;
                    }
                    Ok(None) => {}
                    Err(ambiguous) => {
                        error = Some(ambiguous);
                        return true;
                    }
                }
            }
            // `:2887` a name no scope knows may still be a CORRELATED column,
            // which the rewriter resolves against `outer_names`; only a name
            // NO scope knows is an error.
            if !self
                .outer_names
                .iter()
                .any(|scope| find_field_name(scope, &path).is_some())
            {
                error = Some(PlanError::from(
                    tidb_plannererrors::ERR_UNKNOWN_COLUMN.gen_with_stack_by_args(&[
                        tidb_hack::go_to_lower(path.join(".")).into(),
                        "having clause".into(),
                    ]),
                ));
            }
            true
        });
        match error {
            Some(error) => Err(error),
            None => Ok(aggregates),
        }
    }
}

// ***** buildAggregation *****

/// The [`MarkerKind::Agg`] / [`MarkerKind::Having`] column vector: Go's
/// `for agg, idx := range totalMap { totalMap[agg] = aggIndexMap[idx] }`
/// (`logical_plan_builder.go:4514`) composed with the aggregation's schema.
///
/// Entry `i` is the output column of the `i`-th EXTRACTED aggregate, which is
/// the schema column `agg_index_map[i]` — a different index whenever
/// [`PlanBuilder::build_aggregation`] combined two identical calls.
#[must_use]
pub fn agg_marker_columns(agg_index_map: &[usize], schema: &Schema) -> Vec<Column> {
    agg_index_map
        .iter()
        .filter_map(|position| {
            let mut column = schema.columns.get(*position)?.clone();
            column.index = *position as i64;
            Some(column)
        })
        .collect()
}

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `rewriteWithPreprocess` over one aggregate operand (an argument or
    /// a `GROUP_CONCAT` ORDER BY item): it is rewritten like any other
    /// expression, so a scalar subquery nested inside it inserts an Apply
    /// into the child plan and is replaced by the Apply's output column.
    /// `schema`/`names` follow the child plan the lowering leaves.
    fn rewrite_aggregate_operand(
        &mut self,
        plan: LogicalPlan,
        operand: &Expr,
        schema: &mut std::sync::Arc<Schema>,
        names: &mut std::sync::Arc<Vec<FieldName>>,
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
    ) -> Result<(LogicalPlan, Expression), PlanError> {
        let mut scratch = Self::clause_scratch(operand);
        let plan_len = plan.schema().map_or(0, Schema::len);
        let (mut plan, lowered) = self.lower_scalar_subqueries(plan, &mut scratch)?;
        if !lowered {
            let built = self.rewrite_scalar(operand, schema, names, markers)?;
            return Ok((plan, built));
        }
        hide_rewrite_columns(&mut plan, plan_len);
        let (next_schema, next_names) = snapshot_schema_and_names(&plan);
        *schema = next_schema;
        *names = next_names;
        // The lowering substituted a `#col#<index>` marker for the subquery
        // node, so the rewrite needs the Column marker bound to the refreshed
        // child schema exactly as the select-list path binds it.
        let mut current_markers = markers.clone();
        current_markers.insert(MarkerKind::Column, schema.columns.clone());
        let built = self.rewrite_scalar_with_plan(&scratch, &plan, &current_markers)?;
        Ok((plan, built))
    }

    /// Go `buildAggregation(ctx, p, aggFuncList, gbyItems, correlatedAggMap)`
    /// (`logical_plan_builder.go:255`).
    ///
    /// Returns the aggregation and Go's `aggIndexMap`: for each entry of
    /// `agg_funcs`, the index of the output column it landed on. Feed it to
    /// [`agg_marker_columns`] to bind [`MarkerKind::Agg`].
    ///
    /// The schema is Go's, in Go's order: one column per DISTINCT aggregate
    /// first, then one `firstrow()` per child column. That second half is what
    /// makes `select a, count(*) from t group by a` able to report `a` at all,
    /// and it is why the aggregation's schema is WIDER than the select list.
    ///
    /// # Errors
    ///
    /// The argument build error, or the aggregate's own type-inference error
    /// (`aggregation.NewAggFuncDesc`).
    pub fn build_aggregation(
        &mut self,
        mut plan: LogicalPlan,
        agg_funcs: &[Expr],
        group_by_items: Vec<Expression>,
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
        arg_clauses: &[super::ClauseCode],
    ) -> Result<(LogicalPlan, Vec<usize>), PlanError> {
        self.opt_flag |= flags::BUILD_KEY_INFO
            | flags::PUSH_DOWN_AGG
            | flags::MAX_MIN_ELIMINATE
            | flags::PUSH_DOWN_TOPN
            | flags::PREDICATE_PUSH_DOWN
            | flags::ELIMINATE_AGG
            | flags::ELIMINATE_PROJECTION;
        if self.enable_skew_distinct_agg {
            self.opt_flag |= flags::SKEW_DISTINCT_AGG;
        }
        // Go: "flag it if cte contain aggregation".
        self.mark_cte_recursive_forbidden_operator();
        // Rule 3 of [`super`]: both snapshots precede every move of `plan`.
        // They are refreshed when an aggregate argument lowers a subquery,
        // because the lowering inserts an Apply into the child.
        let (mut schema, mut names) = snapshot_schema_and_names(&plan);
        // `:275` a `ROLLUP` block's Expand supplies the extra group keys
        // when it is this aggregation's child (`p.(*logicalop.LogicalExpand)`).
        let rollup_expand = matches!(plan, LogicalPlan::Expand(_))
            .then(|| self.current_block_expand.clone())
            .flatten();

        // The aggregates, then one `firstrow()` per child column (`:366`).
        let outputs = agg_funcs.len() + schema.columns.len();
        let mut descriptors: Vec<AggFuncDesc> = Vec::with_capacity(outputs);
        let mut schema_columns: Vec<Column> = Vec::with_capacity(outputs);
        let mut output_names: Vec<FieldName> = Vec::with_capacity(outputs);
        let mut agg_index_map: Vec<usize> = Vec::with_capacity(agg_funcs.len());
        let mut all_aggs_first_row = true;

        for (agg_index, agg) in agg_funcs.iter().enumerate() {
            let (name, args, distinct, order_by, separator) = decompose_aggregate(agg)?;
            let mut built_args = tidb_hack::shared::ListItems::with_capacity(args.len() + usize::from(separator.is_some()));
            // Go: "curClause is left over from an earlier clause here. An
            // aggregate only used by HAVING or ORDER BY takes the arguments as
            // that clause does; the output of any other aggregate is a result
            // of the query block."
            let arg_clause = arg_clauses.get(agg_index).copied().unwrap_or(super::ClauseCode::FieldList);
            for arg in args {
                let saved = self.scalar_subquery_clause.replace(arg_clause);
                let rewritten = self.rewrite_aggregate_operand(plan, arg, &mut schema, &mut names, markers);
                self.scalar_subquery_clause = saved;
                let (next_plan, built) = rewritten?;
                plan = next_plan;
                built_args.push(built);
            }
            if let Some(separator) = separator {
                let mut field_type = FieldType::parser(FieldTypeCode::VarString);
                field_type.set_charset_name(separator.charset.clone());
                field_type.set_collation_name(separator.collation.clone());
                built_args.push(Expression::Constant(tidb_expr::constant::Constant::new(
                    tidb_datatype::Datum::new_string_datum(separator.value.as_bytes()),
                    field_type,
                )));
            }
            let mut descriptor = AggFuncDesc::new(self.ctx, &name, built_args, distinct)
                .map_err(agg_desc_error)?;
            if descriptor.name() != agg_names::FIRST_ROW {
                all_aggs_first_row = false;
            }
            // `:294` the aggregate's own ORDER BY (`GROUP_CONCAT`), whose
            // positional items index the call's OWN argument list.
            for item in order_by {
                // Go `aggOrderByResolver`: an integer literal, or an EXECUTE
                // parameter holding an integer (`canParamMarkerBePositionExpr`),
                // is a 1-based position into the call's arguments, and one
                // out of range is 1054 naming the literal or `?`.
                let position = match &item.expr {
                    Expr::Int(digits) => Some((
                        digits.parse::<usize>().unwrap_or(usize::MAX),
                        digits.to_string(),
                    )),
                    Expr::ParamMarker { state, .. } => state.read(|state| {
                        match state.value.as_ref().and_then(|value| value.downcast_ref::<tidb_datatype::Datum>()) {
                            Some(tidb_datatype::Datum::Int(value)) if *value >= 0 => Some((
                                usize::try_from(*value).unwrap_or(usize::MAX),
                                "?".to_owned(),
                            )),
                            Some(tidb_datatype::Datum::UInt(value)) => Some((
                                usize::try_from(*value).unwrap_or(usize::MAX),
                                "?".to_owned(),
                            )),
                            _ => None,
                        }
                    }),
                    _ => None,
                };
                let resolved = match position {
                    Some((position, text)) => {
                        args.get(position.wrapping_sub(1)).cloned().ok_or_else(|| {
                            PlanError::from(
                                tidb_plannererrors::ERR_UNKNOWN_COLUMN
                                    .gen_with_stack_by_args(&[
                                        tidb_hack::go_to_lower(text).into(),
                                        "order clause".into(),
                                    ]),
                            )
                        })?
                    }
                    None => item.expr.clone(),
                };
                // Go: the aggregate's ORDER BY items are sort keys.
                let saved = self.scalar_subquery_clause.replace(super::ClauseCode::OrderBy);
                let rewritten = self.rewrite_aggregate_operand(plan, &resolved, &mut schema, &mut names, markers);
                self.scalar_subquery_clause = saved;
                let (next_plan, built) = rewritten?;
                plan = next_plan;
                descriptor
                    .order_by_items
                    .push(ByItems::new(built, item.desc));
            }

            // `:322` "combine identical aggregate functions".
            match descriptors
                .iter()
                .position(|existing| existing.equal(&descriptor))
            {
                Some(position) => agg_index_map.push(position),
                None => {
                    agg_index_map.push(descriptors.len());
                    let mut column =
                        Column::new(self.column_ids.alloc(), descriptor.ret_type().clone());
                    column.index = schema_columns.len() as i64;
                    schema_columns.push(column);
                    // Go appends `types.EmptyName`.
                    output_names.push(FieldName::default());
                    descriptors.push(descriptor);
                }
            }
        }

        // `:366` one `firstrow()` per child column, so the aggregate can still
        // report every column the child had.
        for (index, column) in schema.columns.iter().enumerate() {
            let descriptor = AggFuncDesc::new(
                self.ctx,
                agg_names::FIRST_ROW,
                [Expression::Column(column.clone())],
                false,
            )
            .map_err(|error| PlanError::internal(format!("{error}")))?;
            let mut output = column.clone();
            // `firstrow` answers its argument's type: the column's own shared
            // type, as Go's `RetTp` is the argument's `GetType()`.
            set_ret_type(&mut output, descriptor.ret_type());
            output.index = schema_columns.len() as i64;
            schema_columns.push(output);
            output_names.push(names.get(index).cloned().unwrap_or_default());
            descriptors.push(descriptor);
        }
        // `:378` `findJoinFullSchema`: a USING/NATURAL join keeps its
        // redundant columns only in `FullSchema`, so each one the child
        // schema lacks is reported through its own `firstrow()` as well, and
        // `t2.a` still resolves above the aggregate.
        if let Some((full_schema, full_names)) = super::from::find_join_full_schema(&plan) {
            for (index, column) in full_schema.columns.iter().enumerate() {
                if schema.contains(column) {
                    continue;
                }
                let descriptor = AggFuncDesc::new(
                    self.ctx,
                    agg_names::FIRST_ROW,
                    [Expression::Column(column.clone())],
                    false,
                )
                .map_err(|error| PlanError::internal(format!("{error}")))?;
                let mut output = column.clone();
                output.ret_type = Some(tidb_datatype::SharedFieldType::new(descriptor.ret_type().clone()));
                output.index = schema_columns.len() as i64;
                schema_columns.push(output);
                output_names.push(full_names.get(index).cloned().unwrap_or_default());
                descriptors.push(descriptor);
            }
        }

        // `:401` `UpdateNotNullFlag4RetType`: an aggregate over a possibly
        // EMPTY group answers NULL, so the NOT NULL flag has to come off
        // unless a GROUP BY guarantees the group is non-empty.
        let has_group_by = !group_by_items.is_empty();
        for (index, descriptor) in descriptors.iter_mut().enumerate() {
            descriptor
                .update_not_null_flag_4_ret_type(has_group_by, all_aggs_first_row)
                .map_err(|error| PlanError::internal(format!("{error}")))?;
            if let Some(column) = schema_columns.get_mut(index) {
                set_ret_type(column, descriptor.ret_type());
            }
        }

        // `:414` a ROLLUP block groups additionally by the Expand's generated
        // columns, which is what separates the super-aggregate rows.
        let mut group_by_items = group_by_items;
        if let Some(expand) = &rollup_expand {
            if let Some(gid) = &expand.grouping_id_col {
                group_by_items.push(Expression::Column(gid.clone()));
            }
            if let Some(gpos) = &expand.grouping_pos_col {
                group_by_items.push(Expression::Column(gpos.clone()));
            }
        }

        let mut aggregation = LogicalAggregation::new(
            self.base(LogicalAggregation::TYPE),
            descriptors,
            group_by_items,
        );
        aggregation.prefer_agg_type = self.hints.prefer_agg_type;
        aggregation.prefer_agg_to_cop = self.hints.prefer_agg_to_cop;
        aggregation.base.set_children(vec![plan]);
        aggregation
            .base
            .base
            .set_schema(Some(Schema::new(schema_columns)));
        aggregation.base.base.set_output_names(output_names);
        Ok((LogicalPlan::Aggregation(Box::new(aggregation)), agg_index_map))
    }

    /// Go `buildDistinct(child, length)` (`logical_plan_builder.go:1966`): a
    /// `LogicalAggregation` that groups by the first `length` child columns
    /// and reports every child column through `firstrow()`.
    ///
    /// `length` is `oldLen` — the select list WITHOUT the auxiliary ORDER BY /
    /// HAVING columns — so `select distinct a from t order by b` de-duplicates
    /// on `a` alone while `b` still reaches the sort.
    ///
    /// A survey of the crate confirmed nothing prior to this batch built one:
    /// 6a's `build_select` refuses `DISTINCT` with this exact Go symbol, and
    /// `tidb-executor`'s driver de-duplicates ROWS at execution rather than
    /// building an operator. So this is written here rather than reused.
    ///
    /// # Errors
    ///
    /// The `firstrow()` type-inference error.
    pub fn build_distinct(
        &mut self,
        child: LogicalPlan,
        length: usize,
    ) -> Result<LogicalPlan, PlanError> {
        self.opt_flag |= flags::BUILD_KEY_INFO | flags::PUSH_DOWN_AGG;
        // Go: "flag it if cte contain distinct".
        self.mark_cte_recursive_forbidden_operator();
        let (schema, names) = snapshot_schema_and_names(&child);

        let group_by_items = schema
            .columns
            .iter()
            .take(length)
            .cloned()
            .map(Expression::Column)
            .collect();
        let mut descriptors = Vec::with_capacity(schema.columns.len());
        let mut columns = Vec::with_capacity(schema.columns.len());
        for column in &schema.columns {
            let descriptor = AggFuncDesc::new(
                self.ctx,
                agg_names::FIRST_ROW,
                [Expression::Column(column.clone())],
                false,
            )
            .map_err(|error| PlanError::internal(format!("{error}")))?;
            // "Distinct will be rewritten as first_row, we reset the type here
            // since the return type of first_row is not always the same as the
            // column arg of first_row." (`:1994`)
            let mut output = column.clone();
            output.ret_type = Some(tidb_datatype::SharedFieldType::new(descriptor.ret_type().clone()));
            columns.push(output);
            descriptors.push(descriptor);
        }

        let mut aggregation = LogicalAggregation::new(
            self.base(LogicalAggregation::TYPE),
            descriptors,
            group_by_items,
        );
        aggregation.prefer_agg_type = self.hints.prefer_agg_type;
        aggregation.prefer_agg_to_cop = self.hints.prefer_agg_to_cop;
        aggregation.base.set_children(vec![child]);
        aggregation.base.base.set_schema(Some(Schema::new(columns)));
        aggregation.base.base.set_output_names_shared(Some(names));
        Ok(LogicalPlan::Aggregation(Box::new(aggregation)))
    }

    /// Go `buildSortWithCheck(ctx, p, byItems, aggMapper, windowMapper,
    /// projExprs, oldLen, hasDistinct)` (`logical_plan_builder.go:2403`).
    ///
    /// Go's own body is `buildSort` plus two extra steps per item:
    /// `b.replaceGroupingFunc(it)` and, under `DISTINCT`,
    /// `b.checkOrderByInDistinct(...)`. Both are here, the second as
    /// [`PlanBuilder::check_order_by_in_distinct_ast`], which the caller runs
    /// over the whole clause before this — see that method for why the check
    /// is on the AST.
    ///
    /// # Errors
    ///
    /// [`PlanBuilder::build_sort`]'s errors, plus 3065 / 3066 from the
    /// `DISTINCT` check.
    pub fn build_sort_with_check(
        &mut self,
        plan: LogicalPlan,
        items: &[OrderItem],
        markers: &BTreeMap<MarkerKind, Vec<Column>>,
        select: &SelectStmt,
        names: &[FieldName],
    ) -> Result<LogicalPlan, PlanError> {
        self.check_order_by_in_distinct_ast(select, names)?;
        let sorted = self.build_sort(plan, items, markers)?;
        Ok(self.replace_grouping_func_in_sort(sorted))
    }
}

/// The `(name, args, distinct, order_by)` of an aggregate call node, in the
/// shape `aggregation.NewAggFuncDesc` takes.
///
/// Go reads `aggFunc.F`, `aggFunc.Args`, `aggFunc.Distinct` and
/// `aggFunc.Order` off one `*ast.AggregateFuncExpr`; `tidb_ast` splits
/// `GROUP_CONCAT` into its own variant because its arity and separator differ,
/// so the two are recombined here.
///
/// `GROUP_CONCAT`'s separator is Go's LAST argument — which is exactly why
/// `buildAggregation` writes `trueArgs := aggFunc.Args[:len(aggFunc.Args)-1]`
/// before resolving the `ORDER BY` positions (`:295`).
type DecomposedAggregate<'a> = (
    String,
    &'a [Expr],
    bool,
    &'a [OrderItem],
    Option<&'a tidb_ast::TypedString>,
);

fn decompose_aggregate(agg: &Expr) -> Result<DecomposedAggregate<'_>, PlanError> {
    match agg {
        Expr::Aggregate {
            name,
            written: _,
            distinct,
            args,
        } => Ok((name.to_ascii_lowercase(), args, *distinct, &[], None)),
        Expr::GroupConcat {
            written: _,
            distinct,
            args,
            order_by,
            separator,
        } => Ok((
            agg_names::GROUP_CONCAT.to_owned(),
            args,
            *distinct,
            order_by,
            Some(separator),
        )),
        other => Err(PlanError::internal(format!(
            "not an aggregate function: {}",
            other.restore()
        ))),
    }
}

/// Go's `expression.ExtractColumns` / `ExtractCorColumns` pair as the
/// aggregation's own consumers use them; re-exported here so a caller need not
/// reach into `tidb_expr` for the two halves separately.
#[must_use]
pub fn columns_and_correlated(expr: &Expression) -> (Vec<Column>, Vec<CorrelatedColumn>) {
    (extract_columns(expr), extract_cor_columns(expr))
}

/// Go returns an aggregate descriptor's `error` as the plan's: the
/// expression error it wraps, or its plain `errors.New` / `errors.Errorf`
/// (1105) as written.
fn agg_desc_error(error: tidb_expression_aggregation::AggDescError) -> PlanError {
    match error {
        tidb_expression_aggregation::AggDescError::Expr(eval) => PlanError::eval(eval),
        other => PlanError::from(tidb_terror::MysqlError::unknown(other.to_string())),
    }
}

/// Sets `column`'s type to `ret_type`, keeping the shared handle it already
/// holds when the type is the same (Go shares the `*FieldType`).
fn set_ret_type(column: &mut Column, ret_type: &tidb_datatype::FieldType) {
    if column.ret_type.as_deref() != Some(ret_type) {
        column.ret_type = Some(tidb_datatype::SharedFieldType::new(ret_type.clone()));
    }
}
