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

//! `GROUP BY ... WITH ROLLUP`: the `LogicalExpand` build.
//!
//! Go sources, by symbol:
//!
//! | Rust | Go `logical_plan_builder.go` |
//! | --- | --- |
//! | [`PlanBuilder::build_expand`] | `buildExpand` (:144) |
//! | [`PlanBuilder::replace_grouping_func`] | `replaceGroupingFunc` (:1723) + `resolveGroupingTraverseAction` (:1700) |
//! | [`PlanBuilder::implicit_project_grouping_set_cols`] | `implicitProjectGroupingSetCols` (:1734) |
//! | [`build_expand_field_name`] | `buildExpandFieldName` (:1509) |
//!
//! # What ROLLUP actually is, once
//!
//! `GROUP BY a, b, c WITH ROLLUP` reports the four groupings `{}`, `{a}`,
//! `{a,b}`, `{a,b,c}`. Go does NOT compute four aggregates: it REPLICATES each
//! source row once per grouping set, NULLing the columns that set does not
//! group by, tags the copy with a `gid`, and then runs ONE aggregation grouped
//! additionally by `gid`. [`tidb_planner_core_operator_logicalop::expand::LogicalExpand`] is the
//! replicator, and this file is the only thing in the crate that builds one.
//!
//! `tidb-executor`'s `driver/grouping.rs:221` `run_rollup_aggregate` solves the
//! same problem by re-running the aggregate once per prefix at RUNTIME. That
//! decision does not transfer — the IR wants the operator — and this file does
//! not use it. What DOES transfer is `grouping.rs:65-164`
//! (`replace_grouping_expr`, `grouping_call_args`, `grouping_arg_positions`),
//! the `GROUPING()` argument resolution, which is
//! [`PlanBuilder::replace_grouping_func`] here over
//! [`tidb_planner_core_operator_logicalop::expand::LogicalExpand::resolve_grouping_func_args_in_group_by`].
//!
//! # Notes
//!
//! * `expression.AdjustNullabilityFromGroupingSets(rollupGroupingSets,
//!   expandSchema)` narrows the `RetType` the Expand schema shares (Go's
//!   `Schema.Clone` is shallow about it) with the projection below and the
//!   distinct group-by columns, so the builder applies its rule to every
//!   copy (`tidb_expr::grouping_sets` has the function itself).

use std::collections::BTreeSet;

use tidb_datatype::{
    FieldName, FieldNameMetadata, FieldType, FieldTypeCode, FieldTypeFlags, IdentifierMetadata,
};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;

use std::sync::Arc;
use tidb_exprctx::EvalError;
use tidb_infoschema::table_source::TableSource;
use super::{snapshot_schema_and_names, PlanBuilder};
use tidb_expr::grouping_sets::{
    adjust_nullability_from_grouping_sets, deduplicate_gby_expression, restore_gby_expression, rollup_grouping_sets,
};
use tidb_expr::GroupingMode;
use tidb_planner_core_operator_logicalop::expand::LogicalExpand;
use tidb_planner_core_operator_logicalop::projection::LogicalProjection;
use tidb_planner_core_rule::flags;
use tidb_planner_core_operator_logicalop::LogicalPlan;
use tidb_planner_core_base::PlanError;

/// Go `buildExpandFieldName(ctx, expr, name, genName)`
/// (`logical_plan_builder.go:1509`).
///
/// Three shapes, and the prefix is the whole point: a generated column takes
/// its own `gid_`/`gpos_` label, a projected COLUMN keeps its origin names but
/// gets `ex_`-prefixed visible ones (because its nullability changed and it is
/// no longer the same column), and anything else is `ex_` plus the restored
/// expression.
#[must_use]
pub fn build_expand_field_name(
    expr_text: &str,
    origin: Option<&FieldName>,
    gen_name: &str,
) -> FieldName {
    if !gen_name.is_empty() {
        return FieldName::new(FieldNameMetadata {
            column: IdentifierMetadata::new(expr_text),
            ..FieldNameMetadata::default()
        });
    }
    match origin {
        Some(origin) => FieldName::new(FieldNameMetadata {
            table: IdentifierMetadata::from_original(tidb_ast::format_name!("ex_{}", origin.names.table.original)),
            original_table: origin.names.original_table.clone(),
            column: IdentifierMetadata::from_original(tidb_ast::format_name!("ex_{}", origin.names.column.original)),
            original_column: origin.names.original_column.clone(),
            database: origin.names.database.clone(),
        }),
        None => FieldName::new(FieldNameMetadata {
            column: IdentifierMetadata::from_original(tidb_ast::format_name!("ex_{expr_text}")),
            ..FieldNameMetadata::default()
        }),
    }
}

/// Go's `gid` / `gpos` type: `LONGLONG UNSIGNED NOT NULL`.
fn grouping_id_type() -> FieldType {
    let mut ret_type = FieldType::new(FieldTypeCode::LongLong);
    ret_type.set_flag(ret_type.flags() | FieldTypeFlags::UNSIGNED | FieldTypeFlags::NOT_NULL);
    ret_type
}

impl<S: TableSource> PlanBuilder<'_, S> {
    /// Go `buildExpand(p, gbyItems)` (`logical_plan_builder.go:144`).
    ///
    /// Builds TWO operators: a projection that materialises every distinct
    /// group-by expression as a fresh column (so that a rolled-up `a+b` has
    /// something to be NULLed), and the `LogicalExpand` above it. Returns the
    /// Expand and Go's `newGbyItems` — the group-by list rewritten onto those
    /// fresh columns, which is what [`PlanBuilder::build_aggregation`] then
    /// groups by.
    ///
    /// Registers the Expand in [`PlanBuilder::current_block_expand`], which is
    /// Go's `b.currentBlockExpand = expand` and what
    /// [`PlanBuilder::replace_grouping_func`] and
    /// [`PlanBuilder::implicit_project_grouping_set_cols`] read.
    ///
    /// # Errors
    ///
    /// None on this path; the signature matches its Go sibling.
    pub fn build_expand(
        &mut self,
        plan: LogicalPlan,
        gby_items: Vec<Expression>,
    ) -> Result<(LogicalPlan, Vec<Expression>), PlanError> {
        self.opt_flag |= flags::RESOLVE_EXPAND;
        let (schema, names) = snapshot_schema_and_names(&plan);
        let mut names = names.to_vec();

        // `:149` the projection below: the child's own columns, then one fresh
        // column per DISTINCT group-by expression.
        let (distinct_gby_exprs, ref_positions) = deduplicate_gby_expression(&gby_items);
        let mut proj_exprs: Vec<Expression> = schema
            .columns
            .iter()
            .cloned()
            .map(Expression::Column)
            .collect();
        let mut proj_columns = schema.columns.clone();
        let mut distinct_gby_cols = Vec::with_capacity(distinct_gby_exprs.len());
        let mut distinct_gby_col_names = Vec::with_capacity(distinct_gby_exprs.len());

        for expr in &distinct_gby_exprs {
            proj_exprs.push(expr.clone());
            let origin = match expr {
                Expression::Column(column) => schema
                    .columns
                    .iter()
                    .position(|candidate| candidate.unique_id == column.unique_id)
                    .and_then(|index| names.get(index)),
                _ => None,
            };
            let name = build_expand_field_name(
                &tidb_expr::scalar_function::string_with_ctx(expr, self.ctx).unwrap_or_default(),
                origin,
                "",
            );
            // `:174` "since we will change the nullability of source col, proj
            // it with a new col id."
            let ret_type = expr
                .static_type()
                .cloned()
                .unwrap_or_else(|| FieldType::new(FieldTypeCode::LongLong));
            let mut column = Column::new(self.column_ids.alloc(), ret_type);
            column.index = proj_columns.len() as i64;
            distinct_gby_col_names.push(name.clone());
            names.push(name);
            proj_columns.push(column.clone());
            distinct_gby_cols.push(column);
        }

        let mut projection = LogicalProjection::new(self.base(LogicalProjection::TYPE), proj_exprs);
        projection.proj4_expand = true;
        projection.base.set_children(vec![plan]);
        projection
            .base
            .base
            .set_schema(Some(Schema::new(proj_columns.clone())));
        projection.base.base.set_output_names(names.clone());

        let new_gby_items = restore_gby_expression(&distinct_gby_cols, &ref_positions);
        let grouping_sets = rollup_grouping_sets(&new_gby_items);

        // `:196` `AdjustNullabilityFromGroupingSets`. Go's `Schema.Clone` is
        // shallow about `RetType`, so narrowing the Expand schema's grouping
        // columns also narrows the very columns the projection below, the
        // grouping sets, and every later reader (the aggregation's group-by
        // items, the select fields, a view's column types) hold: they all
        // see the NULLABLE type, not just the Expand's own schema.
        let mut expand_columns = proj_columns;
        adjust_nullability_from_grouping_sets(&grouping_sets, expand_columns.iter_mut().chain(&mut distinct_gby_cols));
        // Rebuild what cloned the columns before they were narrowed.
        let new_gby_items = restore_gby_expression(&distinct_gby_cols, &ref_positions);
        let grouping_sets = rollup_grouping_sets(&new_gby_items);
        projection
            .base
            .base
            .set_schema(Some(Schema::new(expand_columns.clone())));

        let mut expand = LogicalExpand::new(self.base(LogicalExpand::TYPE));
        // `:210` "if we want to use bitAnd for the quick computation of
        // grouping function, then the maximum capacity of num of grouping is
        // about 64."
        expand.grouping_mode = Some(if grouping_sets.len() > 64 {
            GroupingMode::NumericSet
        } else {
            GroupingMode::BitAnd
        });
        expand.rollup_grouping_sets = grouping_sets;
        expand.set_distinct_size();
        expand.distinct_group_by_col = distinct_gby_cols;
        expand.distinct_gby_col_names = distinct_gby_col_names;
        expand.distinct_gby_exprs = distinct_gby_exprs;

        // `:219` the generated `gid`, and `gpos` when two grouping sets are
        // duplicates of each other.
        let has_duplicate_grouping_set =
            expand.rollup_grouping_sets.len() as i64 != expand.distinct_size;
        let mut gid = Column::new(self.column_ids.alloc(), grouping_id_type());
        gid.orig_name = tidb_ast::Name::new_static("gid");
        gid.index = expand_columns.len() as i64;
        expand_columns.push(gid.clone());
        expand.extra_grouping_col_names.push("gid".to_owned());
        let gid_name = build_expand_field_name("gid", None, "gid_");
        names.push(gid_name.clone());
        expand.gid_name = Some(gid_name);
        expand.gid = Some(Box::new(gid));
        if has_duplicate_grouping_set {
            let mut gpos = Column::new(self.column_ids.alloc(), grouping_id_type());
            gpos.orig_name = tidb_ast::Name::new_static("gpos");
            gpos.index = expand_columns.len() as i64;
            expand_columns.push(gpos.clone());
            expand.extra_grouping_col_names.push("gpos".to_owned());
            let gpos_name = build_expand_field_name("gpos", None, "gpos_");
            names.push(gpos_name.clone());
            expand.gpos_name = Some(gpos_name);
            expand.gpos = Some(Box::new(gpos));
        }

        // `:245` "register current rollup Expand operator in current select
        // block."
        self.current_block_expand = Some(Arc::new(expand.clone()));

        expand
            .base
            .set_children(vec![LogicalPlan::Projection(Box::new(projection))]);
        expand
            .base
            .base
            .set_schema(Some(Schema::new(expand_columns)));
        expand.base.base.set_output_names(names);

        Ok((LogicalPlan::Expand(Box::new(expand)), new_gby_items))
    }

    /// Go `replaceGroupingFunc(expr)` (`logical_plan_builder.go:1723`), over
    /// `resolveGroupingTraverseAction` (`:1700`).
    ///
    /// Two jobs on one traversal, and Go's comment at `:1707` is the reason
    /// the ORDER matters: a scalar function tries to substitute itself as a
    /// WHOLE group-by expression first (`select a+1 ... group by a+1` resolves
    /// `a+1` to the projected column `c`), and only if that fails does it
    /// recurse into its arguments (`select a+1 ... group by a` resolves to
    /// `a'+1` over the projected `a'`).
    ///
    /// A block with no Expand returns the expression untouched, which is Go's
    /// first line.
    #[must_use]
    pub fn replace_grouping_func(&self, expr: Expression) -> Expression {
        let Some(block) = &self.current_block_expand else {
            return expr;
        };
        replace_grouping_expr(expr, block)
    }

    /// Go `implicitProjectGroupingSetCols(projSchema, projNames, projExprs)`
    /// (`logical_plan_builder.go:1734`): a grouping column the select list did
    /// not project is projected ANYWAY, then `gid` and `gpos`.
    ///
    /// They must survive the projection because a later `ORDER BY a+1` over
    /// `group by a+1 with rollup` resolves to the grouping-set column, not to
    /// the source one. Anything unused is removed again by column pruning,
    /// which is Go's own note.
    pub fn implicit_project_grouping_set_cols(
        &self,
        columns: &mut Vec<Column>,
        names: &mut Vec<FieldName>,
        exprs: &mut Vec<Expression>,
    ) {
        let Some(block) = &self.current_block_expand else {
            return;
        };
        let projected: BTreeSet<i64> = columns.iter().map(|column| column.unique_id).collect();
        for (grouping_col, name) in block.distinct_group_by_col.iter().zip(&block.distinct_gby_col_names) {
            if projected.contains(&grouping_col.unique_id) {
                continue;
            }
            columns.push(grouping_col.clone());
            exprs.push(Expression::Column(grouping_col.clone()));
            names.push(name.clone());
        }
        for (column, name) in [(&block.gid, &block.gid_name), (&block.gpos, &block.gpos_name)] {
            let (Some(column), Some(name)) = (column, name) else { continue };
            columns.push(Column::clone(column));
            exprs.push(Expression::Column(Column::clone(column)));
            names.push(name.clone());
        }
    }
}

/// Go `resolveGroupingTraverseAction.Transform` (`logical_plan_builder.go:1692`).
///
/// Go matches by `CanonicalHashCode`, which for a column fills its lazy
/// `hashcode` cache. The column keeps that cache when the projection reuses
/// it as its output column, and `buildSelect`'s trailing projection clones it
/// before reallocating the `UniqueID`. The projection eliminator then resolves
/// the clone through the stale cache back to the original column. So the
/// column returned here keeps its populated cache, as Go's does.
fn replace_grouping_expr(mut expr: Expression, block: &LogicalExpand) -> Expression {
    match &mut expr {
        Expression::Column(column) => {
            column.hash_code();
        }
        // "select 1 in (select t2.a from t group by t2.a, b with rollup) from
        // t2": a correlated group-by item resolves the same way.
        Expression::CorrelatedColumn(column) => {
            column.hash_code();
        }
        Expression::ScalarFunction(_) => {}
        // "constant just keep it real: select 1 from t group by a, b with rollup."
        // Go's `default: res = expr` keeps any other node.
        Expression::Constant(_) | Expression::ScalarSubQuery(_) => return expr,
    }
    match block.try_substitute_expr_with_grouping_set_col(expr) {
        // "scalar function just try to resolve itself first, then if not
        // changed, trying resolve its children."
        (Expression::ScalarFunction(mut function), false) => {
            function.args = std::mem::take(&mut function.args)
                .into_iter()
                .map(|arg| replace_grouping_expr(arg, block))
                .collect();
            // Go `InPlaceTransformer.Transform`: "The source of a function is
            // kept in step with its arguments."
            function.transform_substitute_source(|arg| replace_grouping_expr(arg, block));
            Expression::ScalarFunction(function)
        }
        (expr, _) => expr,
    }
}

/// Go's `ast.Grouping` rewrite over `rollExpand`: the arguments resolve to
/// GROUP BY columns whose marks become the function's metadata; only the
/// generated grouping id is evaluated per row.
pub(super) fn roll_expand_grouping(
    roll_expand: &LogicalExpand,
    args: &[Expression],
) -> Result<tidb_expr::column_resolver::RollExpandGrouping, EvalError> {
    if args.len() > 64 {
        return Err(EvalError::TooManyGroupingArguments);
    }
    let resolved_cols = roll_expand.resolve_grouping_func_args_in_group_by(args)?;
    Ok(tidb_expr::column_resolver::RollExpandGrouping {
        gid: roll_expand
            .gid
            .as_deref()
            .cloned()
            .ok_or(EvalError::Unsupported("ROLLUP Expand has no grouping id"))?,
        grouping_mode: roll_expand
            .grouping_mode
            .ok_or(EvalError::Unsupported("ROLLUP Expand has no grouping mode"))?,
        grouping_marks: roll_expand.generate_grouping_marks(&resolved_cols),
    })
}
