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

//! Go `havingWindowAndOrderbyExprResolver` (`logical_plan_builder.go`): the
//! one resolver of the names HAVING, ORDER BY and window functions read.
//!
//! Those clauses are built ABOVE the select list's projection, so every
//! column, aggregate and window function they hold must be one of its fields.
//! The resolver finds the field a name means, appends a hidden one for a
//! source column no field is, and leaves a [`PlanMarker`] in its place:
//!
//! | Go | marker | indexes |
//! | --- | --- | --- |
//! | `colMapper[v]` | [`MarkerKind::Column`] | the projection |
//! | `havingMap[agg]` | [`MarkerKind::Having`] | HAVING's aggregates |
//! | `orderMap[agg]`, a `sel_window_N` | [`MarkerKind::OrderBy`] | the projection |
//! | `windowAggMap[agg]` | [`MarkerKind::Column`] | the projection |
//!
//! A column inside an aggregate is no field of its own: the aggregate is
//! built over the source, so the name becomes the expression of the select
//! field it means, or the source column's.

use tidb_ast::{Expr, WindowDef, WindowOver};
use tidb_datatype::FieldName;
use tidb_exprctx::Columns;
use tidb_infoschema::table_source::TableSource;
use tidb_planner_core_base::PlanError;
use tidb_planner_core_operator_logicalop::LogicalPlan;

use super::aggregation::{
    column_paths_match, has_window_flag, is_aggregate_call, resolve_from_select_fields, visit_exprs,
};
use super::marker::{self, MarkerKind, PlanMarker};
use super::{field_is_column, field_name_ambiguity, find_field_name, item_position, PlanBuilder, ProjectionField};
use crate::expression_rewriter::ClauseCode;

pub(super) struct HavingWindowAndOrderbyExprResolver<'a> {
    /// The block's source: FROM, with what GROUP BY's subqueries added.
    plan: &'a LogicalPlan,
    fields: &'a mut Vec<ProjectionField>,
    gby_exprs: &'a [Expr],
    outer_names: &'a [std::sync::Arc<Vec<FieldName>>],
    /// Go `curClause`.
    clause: ClauseCode,
    /// Go `inExpr`: the node is part of a larger expression.
    in_expr: bool,
    /// Go `inAggFunc`.
    in_agg: bool,
    /// Go `inWindowFunc || inWindowSpec`.
    in_window: bool,
    /// Whether this walks a `WINDOW name AS (...)` definition.
    in_named_spec: bool,
    /// HAVING's aggregates, in the order of their markers.
    having_aggs: Vec<Expr>,
}

impl<'a> HavingWindowAndOrderbyExprResolver<'a> {
    fn new(
        plan: &'a LogicalPlan,
        fields: &'a mut Vec<ProjectionField>,
        gby_exprs: &'a [Expr],
        outer_names: &'a [std::sync::Arc<Vec<FieldName>>],
        clause: ClauseCode,
    ) -> Self {
        Self {
            plan,
            fields,
            gby_exprs,
            outer_names,
            clause,
            in_expr: false,
            in_agg: false,
            in_window: false,
            in_named_spec: false,
            having_aggs: Vec::new(),
        }
    }

    fn resolve(&mut self, expr: &mut Expr) -> Result<(), PlanError> {
        let mut result = Ok(());
        visit_exprs(expr, &mut |node| {
            if result.is_ok() {
                match self.enter(node) {
                    Ok(skip_children) => return skip_children,
                    Err(error) => result = Err(error),
                }
            }
            true
        });
        result
    }

    /// Resolves `node`; whether its children are done with.
    fn enter(&mut self, node: &mut Expr) -> Result<bool, PlanError> {
        // An earlier pass bound this node.
        if PlanMarker::from_expr(node).is_some() {
            return Ok(true);
        }
        match node {
            Expr::Column(_) => self.resolve_column(node).map(|()| true),
            Expr::ParamMarker { .. } | Expr::Subquery(_) | Expr::Exists { .. } => Ok(true),
            Expr::Window { .. } if !self.in_agg => self.resolve_window(node).map(|()| true),
            node if is_aggregate_call(node) && !self.in_agg => {
                self.in_agg = true;
                let resolved = self.resolve(node);
                self.in_agg = false;
                resolved?;
                self.lift_aggregate(node);
                Ok(true)
            }
            _ => {
                self.in_expr = true;
                Ok(false)
            }
        }
    }

    fn lift_aggregate(&mut self, node: &mut Expr) {
        if self.clause == ClauseCode::Having {
            let marker = PlanMarker::new(MarkerKind::Having, self.having_aggs.len());
            self.having_aggs.push(marker::substitute(node, marker));
            return;
        }
        let kind = if self.clause == ClauseCode::OrderBy { MarkerKind::OrderBy } else { MarkerKind::Column };
        let index = self.fields.len();
        let aggregate = marker::substitute(node, PlanMarker::new(kind, index));
        self.append(aggregate, Some(format!("sel_agg_{index}")));
    }

    fn resolve_window(&mut self, node: &mut Expr) -> Result<(), PlanError> {
        let Expr::Window { name, args, over, .. } = &mut *node else {
            return Ok(());
        };
        let clause = self.clause;
        let nested = std::mem::replace(&mut self.in_window, true);
        for arg in args {
            self.resolve(arg)?;
        }
        if let WindowOver::Def(def) = over {
            self.resolve_window_spec(def)?;
        }
        self.clause = clause;
        self.in_window = nested;
        match clause {
            ClauseCode::Having => Err(PlanError::from(
                tidb_plannererrors::ERR_WINDOW_INVALID_WINDOW_FUNC_USE
                    .gen_with_stack_by_args(&[name.to_ascii_lowercase().into()]),
            )),
            ClauseCode::OrderBy => {
                let index = self.fields.len();
                let window = marker::substitute(node, PlanMarker::new(MarkerKind::OrderBy, index));
                self.append(window, Some(format!("sel_window_{index}")));
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// The partition and order items of a window specification, each in its
    /// own clause.
    fn resolve_window_spec(&mut self, def: &mut WindowDef) -> Result<(), PlanError> {
        self.clause = ClauseCode::PartitionBy;
        for item in &mut def.spec.partition_by {
            self.resolve(&mut item.expr)?;
        }
        self.clause = ClauseCode::WindowOrderBy;
        for item in &mut def.spec.order_by {
            self.resolve(&mut item.expr)?;
        }
        Ok(())
    }

    /// Go `Leave`'s `*ast.ColumnNameExpr` arm.
    fn resolve_column(&mut self, node: &mut Expr) -> Result<(), PlanError> {
        let Expr::Column(path) = &*node else {
            return Ok(());
        };
        let path = path.clone();
        let mut fields_first = !(self.in_agg
            || self.in_window
            || (self.clause == ClauseCode::OrderBy && self.in_expr)
            || self.clause == ClauseCode::FieldList);
        if !self.in_agg && self.clause != ClauseCode::OrderBy {
            fields_first &= !self.gby_exprs.iter().any(
                |item| matches!(item, Expr::Column(grouped) if column_paths_match(grouped, &path)),
            );
        }
        let index = if fields_first {
            match self.select_field(&path)? {
                Some(index) => Some(index),
                None if self.clause == ClauseCode::OrderBy => match self.source_name(&path)? {
                    Some(name) => Some(self.source_field(name)),
                    None => None,
                },
                // `select a from t b having b.a`: a source column, but only
                // one the select list holds.
                None if path.len() > 1 => self
                    .source_name(&path)?
                    .and_then(|name| self.fields.iter().position(|field| field_is_column(field, name)))
                    .filter(|index| !self.fields[*index].hidden),
                None => resolve_from_select_fields(&path, self.fields, true)?,
            }
        } else {
            // "We should ignore the err when resolving from schema. Because we
            // could resolve successfully when considering select fields."
            match self.source_name(&path) {
                Ok(Some(name)) if self.in_agg => {
                    // Go `resolveFromPlan` takes the select field that names
                    // the column before a hidden one: `a` of the select list
                    // stands for the `t2.a` a USING join merged away.
                    *node = self
                        .fields
                        .iter()
                        .find(|field| field_is_column(field, name))
                        .map_or_else(|| source_column(name), |field| field.expr.clone());
                    return Ok(());
                }
                Ok(Some(name)) => Some(self.source_field(name)),
                _ if matches!(self.clause, ClauseCode::FieldList | ClauseCode::WindowOrderBy | ClauseCode::PartitionBy) => {
                    None
                }
                _ => self.select_field(&path)?,
            }
        };
        let Some(index) = index else {
            // "If we can't find it any where, it may be a correlated columns."
            for names in self.outer_names {
                if find_name(names, &path)?.is_some() {
                    return Ok(());
                }
            }
            return Err(PlanError::from(
                tidb_plannererrors::ERR_UNKNOWN_COLUMN
                    .gen_with_stack_by_args(&[path.join(".").into(), self.clause.message().into()]),
            ));
        };
        if self.in_agg {
            *node = self.fields[index].expr.clone();
        } else {
            marker::substitute(node, PlanMarker::new(MarkerKind::Column, index));
        }
        Ok(())
    }

    /// The select field `path` names, which HAVING may not read through the
    /// alias of a window function.
    fn select_field(&self, path: &[tidb_ast::Name]) -> Result<Option<usize>, PlanError> {
        let index = resolve_from_select_fields(path, self.fields, false)?;
        if let Some(index) = index.filter(|_| self.clause == ClauseCode::Having) {
            if has_window_flag(&self.fields[index].expr) {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_WINDOW_INVALID_WINDOW_FUNC_ALIAS_USE
                        .gen_with_stack_by_args(&[path.last().map_or("", |name| name.as_ref()).into()]),
                ));
            }
        }
        Ok(index)
    }

    /// Go `resolveFromPlan`'s lookup: the source column `path` names. The
    /// columns a USING/NATURAL join merged away are only in its `FullNames`;
    /// one is read as the output column it was merged into.
    fn source_name(&self, path: &[tidb_ast::Name]) -> Result<Option<&'a FieldName>, PlanError> {
        let mut plan = self.plan;
        loop {
            let names = plan.output_names();
            let join = match plan {
                LogicalPlan::Join(join) => Some(&**join),
                LogicalPlan::Apply(apply) => Some(&apply.join),
                _ => None,
            };
            let (index, names, schema) = match find_name(names, path)? {
                Some(index) => (index, names, plan.schema()),
                None => match (plan, join) {
                    (
                        LogicalPlan::Limit(_)
                        | LogicalPlan::Selection(_)
                        | LogicalPlan::TopN(_)
                        | LogicalPlan::Sort(_)
                        | LogicalPlan::MaxOneRow(_),
                        _,
                    ) => {
                        plan = &plan.children()[0];
                        continue;
                    }
                    (_, Some(join)) => match find_name(&join.full_names, path)? {
                        Some(index) => (index, join.full_names.as_slice(), join.full_schema.as_ref()),
                        None => return Ok(None),
                    },
                    _ => return Ok(None),
                },
            };
            let name = &names[index];
            if !name.redundant || name.names.original_table.lower.is_empty() {
                return Ok(Some(name));
            }
            let merged = join
                .zip(schema)
                .zip(plan.schema())
                .and_then(|((join, schema), output)| {
                    join.resolve_redundant_column(&schema.columns[index], output, plan.output_names())
                })
                .and_then(|(_, name)| name);
            return Ok(Some(merged.unwrap_or(name)));
        }
    }

    /// Go `resolveFromPlan`'s field: the one that is the source column
    /// `name`, else a hidden one appended for it.
    fn source_field(&mut self, name: &FieldName) -> usize {
        self.fields.iter().position(|field| field_is_column(field, name)).unwrap_or_else(|| {
            self.append(source_column(name), None);
            self.fields.len() - 1
        })
    }

    fn append(&mut self, expr: Expr, alias: Option<String>) {
        self.fields.push(ProjectionField {
            default_name: None,
            window_spec_column: self.in_named_spec && alias.is_none(),
            column_reference: matches!(expr, Expr::Column(_)),
            expr,
            alias,
            text: None,
            hidden: true,
        });
    }
}

/// Go `expression.FindFieldName`: 1052 for a name of several columns.
fn find_name(names: &[FieldName], path: &[tidb_ast::Name]) -> Result<Option<usize>, PlanError> {
    let index = find_field_name(names, path);
    if index.is_none() {
        if let Some(name) = field_name_ambiguity(names, path) {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_AMBIGUOUS
                    .gen_with_stack_by_args(&[tidb_mysql::to_lowercase(&name).into(), "field list".into()]),
            ));
        }
    }
    Ok(index)
}

/// The reference to a source column by its full name.
pub(super) fn source_column(name: &FieldName) -> Expr {
    let names = &name.names;
    let table = names.table.original.as_str();
    let database = if table.is_empty() { "" } else { names.database.original.as_str() };
    Expr::Column(tidb_ast::name_path(
        [database, table, names.column.original.as_str()].into_iter().filter(|part| !part.is_empty()),
    ))
}

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `resolveHavingAndOrderBy`'s HAVING half. Returns the aggregates
    /// lifted out of it, which the block's aggregation computes.
    ///
    /// # Errors
    ///
    /// 1052 and 1054 for a name, 3593 for a window function in HAVING and
    /// 3594 for the alias of one.
    pub(super) fn resolve_having(
        &self,
        plan: &LogicalPlan,
        having: &mut Expr,
        fields: &mut Vec<ProjectionField>,
        gby_exprs: &[Expr],
    ) -> Result<Vec<Expr>, PlanError> {
        let mut resolver =
            HavingWindowAndOrderbyExprResolver::new(plan, fields, gby_exprs, &self.outer_names, ClauseCode::Having);
        resolver.resolve(having)?;
        Ok(resolver.having_aggs)
    }

    /// Go `resolveHavingAndOrderBy`'s ORDER BY half, with the items
    /// `resolveWindowFunction` resolves (the ones that hold a window
    /// function).
    ///
    /// # Errors
    ///
    /// 1052 and 1054 for a name.
    pub(super) fn resolve_order_by(
        &self,
        plan: &LogicalPlan,
        items: &[tidb_ast::OrderItem],
        fields: &mut Vec<ProjectionField>,
    ) -> Result<Vec<Expr>, PlanError> {
        let mut resolver =
            HavingWindowAndOrderbyExprResolver::new(plan, fields, &[], &self.outer_names, ClauseCode::OrderBy);
        items
            .iter()
            .map(|item| {
                let mut expr = item.expr.clone();
                // A position is `build_sort`'s.
                if item_position(&expr).is_none() {
                    resolver.in_expr = false;
                    resolver.resolve(&mut expr)?;
                }
                Ok(expr)
            })
            .collect()
    }

    /// Go `resolveWindowFunction`: the select fields that hold a window
    /// function, then every `WINDOW` definition, used or not.
    ///
    /// Go runs this before `resolveHavingAndOrderBy`; only the order of the
    /// hidden fields differs.
    ///
    /// # Errors
    ///
    /// 1054 for a name neither this block nor an outer one has.
    pub(super) fn resolve_window_function(
        &self,
        plan: &LogicalPlan,
        windows: &mut [(String, WindowDef)],
        fields: &mut Vec<ProjectionField>,
    ) -> Result<(), PlanError> {
        let select_len = fields.len();
        let mut resolver =
            HavingWindowAndOrderbyExprResolver::new(plan, fields, &[], &self.outer_names, ClauseCode::FieldList);
        for position in 0..select_len {
            if !has_window_flag(&resolver.fields[position].expr) {
                continue;
            }
            let mut expr = resolver.fields[position].expr.clone();
            resolver.clause = ClauseCode::FieldList;
            resolver.resolve(&mut expr)?;
            resolver.fields[position].expr = expr;
        }
        resolver.in_window = true;
        resolver.in_named_spec = true;
        for (_, def) in windows {
            resolver.resolve_window_spec(def)?;
        }
        Ok(())
    }
}
