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

//! Go `pkg/planner/cardinality/selectivity.go`: `Selectivity` over one
//! table's `HistColl`, with `getMaskAndRanges`, `findPrefixOfIndex` and
//! `GetSelectivityByFilter`.
//!
//! One estimator serves analyzed and pseudo collections alike, as in Go:
//! `GetRowCountByColumnRanges` and `GetRowCountByIndexRanges` fall back to
//! the pseudo row counts themselves when the statistics are invalid.
//!
//! A multi-valued index is estimated as Go's `getMaskAndSelectivityForMVIndex`
//! does, through the access-path generator's own `CollectFilters4MVIndex` and
//! `BuildPartialPaths4MVIndex` halves.

use tidb_expr::column::Column;
use tidb_expr::constant::Constant;
use tidb_expr::expression::{Expression, ScalarFunction};
use tidb_planner_property::stats_info::HistCollExt as _;

use super::pseudo::{hist_coll_pseudo_selectivity, PSEUDO_EQUAL_RATE};
use super::row_count_estimator::{
    get_index_row_count, get_row_count_by_column_ranges, ColumnRange, EstimationError,
    EstimatorOptions,
};
use crate::row_count_estimator::IndexEstimationPins;
use crate::selectivity_greedy::{get_usable_sets_by_greedy, StatsNode, StatsNodeType};
use tidb_planner_property::stats_info::HistColl;
use tidb_ranger::points::{ExpressionEvaluator, PointBuilderError};
use tidb_ranger::Range;

/// The `PlanContext` state `Selectivity` reads.
pub struct SelectivityContext<'a> {
    /// Session estimator inputs, including `SelectivityFactor` and
    /// `DefaultStrMatchSelectivity`.
    pub options: &'a EstimatorOptions,
    /// Constant evaluation in the statement's expression context.
    pub evaluate: &'a ExpressionEvaluator<'a>,
    /// Records a range-memory fallback the way the ranger context does.
    pub range_fallback_handler: Option<&'a tidb_context::RangeFallbackHandler>,
    /// `ExprCtx.IsUseCache()`, consulted by `MaybeOverOptimized4PlanCache`.
    pub use_plan_cache: bool,
    /// Go `recordUsedItemStatsStatus`: told of every column (by its
    /// `ColumnInfo` ID, `false`) and index (`true`) the estimate consults.
    pub record_used_item: Option<&'a dyn Fn(i64, bool)>,
    /// Go `sctx.SetSkipPlanCache` from the ranger calls the estimate makes;
    /// `None` unless the statement uses the plan cache.
    pub plan_cache_marker: Option<&'a dyn tidb_planner_core_base::PlanCacheMarker>,
    /// Go's `CollectFilters4MVIndex` and `BuildPartialPaths4MVIndex`, which
    /// `planner/core` registers for this package (`core_init.go`).
    pub mv_index: &'a dyn MvIndexFilters,
}

/// The multi-valued index matching `planner/core` performs for the estimator
/// (Go `cardinality.CollectFilters4MVIndex` / `BuildPartialPaths4MVIndex`).
pub trait MvIndexFilters {
    /// The filters that can access the index (`collectFilters4MVIndex`'s first
    /// result).
    fn collect_access_filters(
        &self,
        evaluate: &ExpressionEvaluator<'_>,
        filters: &[Expression],
        idx_cols: &[Column],
        declared_lengths: &[i64],
    ) -> Vec<Expression>;
    /// The partial paths' filter sets and whether they intersect
    /// (`buildPartialPaths4MVIndex`).
    fn partial_access_filters(
        &self,
        evaluate: &ExpressionEvaluator<'_>,
        access_filters: &[Expression],
        idx_cols: &[Column],
    ) -> Result<Option<(Vec<Vec<Expression>>, bool)>, tidb_exprctx::EvalError>;
    /// The index columns' lengths as the partial paths read them.
    fn column_lengths(&self, idx_cols: &[Column], declared_lengths: &[i64]) -> Vec<i64>;
}

/// An estimator with no multi-valued index matching registered: no filter
/// accesses a multi-valued index, so such an index adds no estimate.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoMvIndexFilters;

impl MvIndexFilters for NoMvIndexFilters {
    fn collect_access_filters(
        &self,
        _evaluate: &ExpressionEvaluator<'_>,
        _filters: &[Expression],
        _idx_cols: &[Column],
        _declared_lengths: &[i64],
    ) -> Vec<Expression> {
        Vec::new()
    }

    fn partial_access_filters(
        &self,
        _evaluate: &ExpressionEvaluator<'_>,
        _access_filters: &[Expression],
        _idx_cols: &[Column],
    ) -> Result<Option<(Vec<Vec<Expression>>, bool)>, tidb_exprctx::EvalError> {
        Ok(None)
    }

    fn column_lengths(&self, _idx_cols: &[Column], declared_lengths: &[i64]) -> Vec<i64> {
        declared_lengths.to_vec()
    }
}

/// The parts of a filled access path (Go `cachedPath`) that
/// `findPrefixOfIndexByCol` and `getMaskAndRanges` read.
#[derive(Clone, Copy, Debug)]
pub struct CachedPath<'a> {
    pub idx_cols: &'a [(Column, i64)],
    pub ranges: &'a [Range],
    pub access_conds: &'a [Expression],
    pub table_filters: &'a [Expression],
    pub is_dnf_cond: bool,
    pub min_access_conds_for_dnf_cond: i64,
    /// Go `AccessPath.IsCommonHandlePath`.
    pub is_common_handle_path: bool,
}

/// Go `Selectivity`'s `filledPaths`, keyed as its `id2Paths`: each possible
/// access path that carries an index. A common-handle table path carries its
/// PRIMARY index with no `IdxCols` until `deriveCommonHandleTablePathStats`.
pub type FilledPaths<'a> = std::collections::BTreeMap<i64, CachedPath<'a>>;

impl<'a> SelectivityContext<'a> {
    /// A context with no range-fallback recorder and plan caching off.
    pub fn new(
        options: &'a EstimatorOptions,
        evaluate: &'a ExpressionEvaluator<'a>,
        mv_index: &'a dyn MvIndexFilters,
    ) -> Self {
        Self {
            options,
            evaluate,
            mv_index,
            range_fallback_handler: None,
            use_plan_cache: false,
            record_used_item: None,
            plan_cache_marker: None,
        }
    }

    /// Forwards a ranger's `SetSkipPlanCache` reason to the statement.
    fn skip_plan_cache(&self, reason: Option<&str>) {
        if let (Some(marker), Some(reason)) = (self.plan_cache_marker, reason) {
            marker.set_skip_plan_cache(reason);
        }
    }

    fn record_used_item(&self, item_id: i64, is_index: bool) {
        // Go skips `_tidb_rowid` (ID -1) and other non-positive IDs.
        if item_id > 0 {
            if let Some(record) = self.record_used_item {
                record(item_id, is_index);
            }
        }
    }
}

/// Go `Selectivity(ctx, coll, exprs, filledPaths)`.
pub fn selectivity(
    ctx: &SelectivityContext<'_>,
    coll: &HistColl,
    exprs: &[Expression],
    filled_paths: Option<&FilledPaths<'_>>,
) -> Result<f64, EstimationError> {
    let realtime = coll.realtime_count();
    if realtime == 0 || exprs.is_empty() {
        return Ok(1.0);
    }
    let realtime = realtime as f64;
    if exprs.len() > 63 || coll.has_no_column_or_index() {
        let ret = hist_coll_pseudo_selectivity(coll, exprs, ctx.options.selectivity_factor);
        tidb_variable::relevant_opt::record_relevant_opt_var(
            tidb_vardef::tidb_vars::TIDB_OPT_SELECTIVITY_FACTOR,
        );
        return Ok(ret);
    }

    let mut ret = 1.0_f64;
    let mut remained: Vec<Expression> = Vec::with_capacity(exprs.len());
    // Deal with the correlated column.
    for expr in exprs {
        let Some(column) = is_col_eq_cor_col(expr) else {
            remained.push(expr.clone());
            continue;
        };
        let ndv = coll
            .histogram_for_estimation(column.unique_id)
            .map_or(0, |stats| crate::read(&stats).histogram.ndv);
        ret *= if ndv > 0 {
            1.0 / ndv as f64
        } else {
            1.0 / PSEUDO_EQUAL_RATE
        };
    }

    let mut extracted = tidb_expr::simple_expr::extract_columns_from_expressions(&remained, None);
    extracted.sort_by_key(|column| column.id);
    extracted.dedup_by_key(|column| column.id);

    let mut nodes: Vec<StatsNode> = Vec::new();
    // The base columns that `virtual_column_stats_nodes` has handled: true
    // when its nodes cover the conditions on the virtual columns over them.
    let mut covered_bases: std::collections::HashMap<i64, bool> = std::collections::HashMap::new();
    for column in &extracted {
        // For an expression index only the index statistics are used.
        if column.is_hidden && column.virtual_expr.is_some() {
            continue;
        }
        // Go master #69726: "JSON columns have no column statistics (ANALYZE
        // builds none; only multi-valued indexes over them are analyzed), so
        // they contribute no selectivity. Skip them to avoid recording a
        // meaningless, stats-load-timing-dependent status that surfaces as
        // stats:partial[<json col>:...]."
        if column
            .ret_type
            .as_ref()
            .is_some_and(|ft| ft.eval_type() == tidb_datatype::EvalType::Json)
        {
            continue;
        }
        // Go master e55756b2312: conditions on a virtual generated column
        // without statistics are estimated from its base column's.
        let (virtual_nodes, handled) = crate::virtual_column::virtual_column_stats_nodes(
            ctx,
            coll,
            column,
            &remained,
            &mut covered_bases,
        );
        if handled {
            nodes.extend(virtual_nodes);
            continue;
        }
        if !coll.has_column(column.unique_id) {
            if !column.is_hidden {
                ctx.record_used_item(column.id, false);
            }
            continue;
        }
        let Some(field_type) = column.ret_type.as_ref() else {
            continue;
        };
        let (mask, ranges) = column_mask_and_ranges(ctx, &remained, column, field_type)?;
        ctx.record_used_item(column.id, false);
        let is_handle = column_is_handle(coll, column);
        let column_stats = coll.histogram_for_estimation(column.unique_id);
        let column_stats = column_stats.as_ref().map(|stats| crate::read(stats));
        let estimate = get_row_count_by_column_ranges(
            column_stats.as_deref(),
            &ranges,
            field_type.collation(),
            coll.realtime_count,
            coll.modify_count,
            is_handle,
            ctx.options,
        )?;
        let node_type = if is_handle {
            StatsNodeType::PrimaryKey
        } else {
            StatsNodeType::Column
        };
        nodes.push(StatsNode {
            selectivity: estimate.est / realtime,
            ..StatsNode::new(node_type, column.unique_id, mask, 1)
        });
    }

    for index_id in coll.index_ids() {
        // `idx.Info`: whether it is multi-valued and its key columns' prefix
        // lengths, read once.
        let info = coll.index_info(index_id).map(|info| {
            let info = info.read();
            (
                info.mv_index,
                info.columns
                    .iter_deref()
                    .map(|column| column.read().length)
                    .collect::<Vec<_>>(),
            )
        });
        if let Some((_, column_lengths)) = info.as_ref().filter(|(mv_index, _)| *mv_index) {
            if let Some((selectivity, mask)) =
                mask_and_selectivity_for_mv_index(ctx, coll, index_id, column_lengths, &remained)
            {
                nodes.push(StatsNode {
                    selectivity,
                    ..StatsNode::new(StatsNodeType::Index, index_id, mask, column_lengths.len())
                });
            }
            continue;
        }
        let info = info.as_ref().map(|(_, column_lengths)| column_lengths);
        // Go `findPrefixOfIndexByCol`: a possible path decides by its own
        // `IdxCols`; an index without one by `Idx2ColUniqueIDs`.
        let filled_path = filled_paths.and_then(|paths| paths.get(&index_id));
        // Go master 781f73cb132: "The table path is filled after this
        // estimate. Rebuild its ranges using only full-length leading
        // columns: truncated bounds cannot be compared with the full values
        // in column statistics."
        let rebuild_common_handle =
            filled_path.is_some_and(|path| path.is_common_handle_path && path.idx_cols.is_empty());
        let filled_path = if rebuild_common_handle {
            None
        } else {
            filled_path
        };
        let mut index_columns = match filled_path {
            Some(path) => find_prefix_of_index_by_col(&extracted, path.idx_cols),
            None => find_prefix_of_index(&extracted, coll.index_columns(index_id)),
        };
        if index_columns.is_empty() {
            continue;
        }
        // Go: "Without usable primary-key statistics, keep the existing
        // column estimate instead of introducing a pseudo index estimate
        // here."
        if rebuild_common_handle
            && (coll.pseudo
                || coll
                    .index_histogram(index_id)
                    .is_none_or(|index| crate::read(&index).total_row_count() == 0.0))
        {
            continue;
        }
        let declared = info.map_or(index_columns.len(), Vec::len);
        let mut lengths: Vec<i64> = Vec::with_capacity(index_columns.len());
        for position in 0..index_columns.len().min(declared) {
            let mut length = info
                .and_then(|lengths| lengths.get(position).copied())
                .unwrap_or(tidb_ranger::checker::UNSPECIFIED_LENGTH);
            if rebuild_common_handle {
                length = index_column_length(length, &index_columns[position]);
                if length != tidb_ranger::checker::UNSPECIFIED_LENGTH {
                    index_columns.truncate(position);
                    break;
                }
            }
            lengths.push(length);
        }
        if index_columns.is_empty() {
            continue;
        }
        // Go master 70cff7d9f66: the found columns can outnumber the index's
        // own, because the key stores the handle after the index columns --
        // one column for an int handle, possibly several for a clustered
        // common handle. Every appended column needs its own length entry,
        // at full length: these lengths only shape the ranges built for
        // estimation, which compare against the handle columns' untruncated
        // statistics. A filled path's ranges come from the path instead.
        lengths.resize(
            index_columns.len().max(lengths.len()),
            tidb_ranger::checker::UNSPECIFIED_LENGTH,
        );
        // Go `getMaskAndRanges`: a filled access path's own ranges and
        // conditions (`cachedPath`), or ranges built here.
        let detached;
        let (ranges, access_conds, remained_conds, is_dnf_cond, min_access_conds_for_dnf_cond) =
            match filled_path {
                Some(path) => (
                    path.ranges,
                    path.access_conds,
                    path.table_filters,
                    path.is_dnf_cond,
                    path.min_access_conds_for_dnf_cond,
                ),
                None => {
                    detached = detach_index_range(ctx, &remained, &index_columns, &lengths)?;
                    (
                        detached.ranges.as_slice(),
                        detached.access_conds.as_slice(),
                        detached.remained_conds.as_slice(),
                        detached.is_dnf_cond,
                        detached.min_access_conds_for_dnf_cond,
                    )
                }
            };
        let (mask, partial_cover, min_access_conditions_for_dnf) =
            if is_dnf_cond && !access_conds.is_empty() {
                (
                    1,
                    !remained_conds.is_empty(),
                    i32::try_from(min_access_conds_for_dnf_cond).unwrap_or(i32::MAX),
                )
            } else {
                (covered_mask(&remained, access_conds), false, 0)
            };
        ctx.record_used_item(index_id, true);
        let estimate = get_row_count_by_index_ranges(
            coll,
            index_id,
            ranges,
            &index_columns,
            ctx.options,
            &|column_id| ctx.record_used_item(column_id, false),
        )?
        .est;
        nodes.push(StatsNode {
            selectivity: estimate / realtime,
            partial_cover,
            min_access_conditions_for_dnf,
            ..StatsNode::new(
                StatsNodeType::Index,
                index_id,
                mask,
                info.map_or(coll.index_columns(index_id).len(), Vec::len),
            )
        });
    }

    // The full set; `remained` holds at most 63 conditions.
    let mut mask: i64 = (1_i64 << remained.len()) - 1;
    for set in get_usable_sets_by_greedy(&mut nodes) {
        mask &= !set.mask;
        ret *= set.selectivity;
        // Only part of a DNF became access conditions; the residual takes
        // another selection factor.
        if set.partial_cover {
            ret *= ctx.options.selectivity_factor;
        }
    }

    // `FTSMysqlMatchAgainst` is opaque to the stats engine, so Go estimates
    // it as the ILIKE expression it stands for; a failed substitution keeps
    // the builtin itself.
    let fts_substitutes: Vec<Option<Expression>> = remained
        .iter()
        .map(|expr| match expr {
            Expression::ScalarFunction(function)
                if function.func_name.lowercase() == "match_against" =>
            {
                tidb_expr::fts::build_fts_to_i_like_expression_from_builtin(
                    &tidb_exprctx::NoColumns,
                    function,
                )
                .ok()
            }
            _ => None,
        })
        .collect();
    let mut not_covered_constants: Vec<(usize, &Constant)> = Vec::new();
    let mut not_covered_dnf: Vec<(usize, &ScalarFunction)> = Vec::new();
    let mut not_covered_str_match: Vec<(usize, &Expression)> = Vec::new();
    let mut not_covered_negate_str_match: Vec<(usize, &Expression)> = Vec::new();
    let mut not_covered_other = false;
    if mask > 0 {
        for (offset, expr) in remained.iter().enumerate() {
            if mask & (1 << offset) == 0 {
                continue;
            }
            match expr {
                Expression::Constant(constant) => {
                    not_covered_constants.push((offset, constant));
                    continue;
                }
                Expression::ScalarFunction(function) => match function.func_name.lowercase() {
                    "or" => {
                        not_covered_dnf.push((offset, function));
                        continue;
                    }
                    "like" | "ilike" | "regexp" | "regexp_like" => {
                        not_covered_str_match.push((offset, expr));
                        continue;
                    }
                    "match_against" => {
                        match &fts_substitutes[offset] {
                            // `AGAINST(NULL)` and an empty search are constant
                            // false to the stats engine.
                            Some(Expression::Constant(constant)) => {
                                not_covered_constants.push((offset, constant));
                            }
                            Some(substitute @ Expression::ScalarFunction(_)) => {
                                not_covered_str_match.push((offset, substitute));
                            }
                            _ => not_covered_str_match.push((offset, expr)),
                        }
                        continue;
                    }
                    "not" => {
                        if let Some(Expression::ScalarFunction(inner)) = function
                            .args
                            .first()
                            .map(tidb_expr::expr_util::predicates::get_expr_inside_is_truth)
                        {
                            if matches!(
                                inner.func_name.lowercase(),
                                "like" | "ilike" | "regexp" | "regexp_like"
                            ) {
                                not_covered_negate_str_match.push((offset, expr));
                                continue;
                            }
                        }
                    }
                    _ => {}
                },
                _ => {}
            }
            not_covered_other = true;
        }
    }

    // Try to cover the remaining constants.
    not_covered_constants.retain(|(offset, constant)| {
        let expr = Expression::Constant((*constant).clone());
        if tidb_expr::expr_util::predicates::maybe_over_optimized_4_plan_cache(
            ctx.use_plan_cache,
            std::slice::from_ref(&expr),
        ) {
            return true;
        }
        if constant.value.is_null() {
            ret = 0.0;
            mask &= !(1 << offset);
            return false;
        }
        match constant.value.to_bool() {
            Ok(converted) => {
                if converted.value == 0 {
                    ret = 0.0;
                }
                mask &= !(1 << offset);
                false
            }
            Err(_) => true,
        }
    });

    // Cover the remaining DNF conditions under the independence assumption:
    // sel(A or B) = sel(A) + sel(B) - sel(A) * sel(B).
    not_covered_dnf.retain(|(offset, function)| {
        let condition = Expression::ScalarFunction((*function).clone());
        if tidb_expr::simple_expr::extract_columns(&condition)
            .iter()
            .any(|column| !coll.has_column(column.unique_id))
        {
            return true;
        }
        let items = tidb_ranger::detacher::merge_dnf_items_4_col(
            &tidb_expr::expr_util::normal_form::flatten_dnf_conditions(function),
            ctx.options.opt_prefix_index_single_scan,
        );
        if items.len() <= 1 {
            return true;
        }
        let mut dnf_selectivity = 0.0_f64;
        for item in &items {
            if matches!(item, Expression::CorrelatedColumn(_)) {
                continue;
            }
            let cnf = match item {
                Expression::ScalarFunction(scalar) if scalar.func_name.lowercase() == "and" => {
                    tidb_expr::expr_util::normal_form::flatten_cnf_conditions(scalar)
                }
                _ => vec![item.clone()],
            };
            let current =
                selectivity(ctx, coll, &cnf, None).unwrap_or(ctx.options.selectivity_factor);
            dnf_selectivity = dnf_selectivity + current - dnf_selectivity * current;
        }
        if dnf_selectivity != 0.0 {
            ret *= dnf_selectivity;
            mask &= !(1 << offset);
            return false;
        }
        true
    });

    // Cover the remaining string matches by evaluating them over TopN.
    if ctx.options.enable_eval_top_n_estimation_for_str_match() {
        for list in [
            &mut not_covered_str_match,
            &mut not_covered_negate_str_match,
        ] {
            list.retain(|(offset, condition)| {
                match get_selectivity_by_filter(ctx, coll, condition) {
                    Ok(Some(filter_selectivity)) => {
                        ret *= filter_selectivity;
                        mask &= !(1 << offset);
                        false
                    }
                    _ => true,
                }
            });
        }
    }

    // Whatever is still uncovered takes the minimum default selectivity of
    // its kinds, once.
    if mask > 0 {
        let mut min_selectivity = 1.0_f64;
        if !not_covered_constants.is_empty() || !not_covered_dnf.is_empty() || not_covered_other {
            min_selectivity = min_selectivity.min(ctx.options.selectivity_factor);
        }
        for (_, condition) in &not_covered_str_match {
            min_selectivity =
                min_selectivity.min(str_match_default_selectivity(ctx, condition, false));
        }
        for (_, condition) in &not_covered_negate_str_match {
            min_selectivity =
                min_selectivity.min(str_match_default_selectivity(ctx, condition, true));
        }
        ret *= min_selectivity;
        tidb_variable::relevant_opt::record_relevant_opt_var(
            tidb_vardef::tidb_vars::TIDB_OPT_SELECTIVITY_FACTOR,
        );
    }

    // Don't allow the result to be less than one row.
    Ok(ret.max(1.0 / realtime))
}

/// Go `isColEqCorCol`: `col = correlated` in either order.
fn is_col_eq_cor_col(expr: &Expression) -> Option<&Column> {
    let Expression::ScalarFunction(function) = expr else {
        return None;
    };
    if function.func_name.lowercase() != "eq" {
        return None;
    }
    match function.args.as_slice() {
        [Expression::Column(column), Expression::CorrelatedColumn(_)]
        | [Expression::CorrelatedColumn(_), Expression::Column(column)] => Some(column),
        _ => None,
    }
}

/// Go `colStats.IsHandle`: the table's single integer handle (`PKIsHandle`
/// and the column's `PriKeyFlag`, as the loader and `PseudoTable` set it).
pub(crate) fn column_is_handle(coll: &HistColl, column: &Column) -> bool {
    coll.column(column.unique_id)
        .is_some_and(|stats| stats.is_handle)
}

/// Go `getMaskAndRanges(..., ranger.ColumnRangeType, ...)`.
fn column_mask_and_ranges(
    ctx: &SelectivityContext<'_>,
    exprs: &[Expression],
    column: &Column,
    field_type: &tidb_datatype::FieldType,
) -> Result<(i64, Vec<ColumnRange>), EstimationError> {
    let access: Vec<Expression> = tidb_ranger::detacher::extract_access_conditions_for_column(
        exprs,
        column,
        ctx.options.opt_prefix_index_single_scan,
    )
    .into_iter()
    .cloned()
    .collect();
    let built = tidb_ranger::ranger::build_column_range_in(
        &access,
        field_type,
        tidb_ranger::checker::UNSPECIFIED_LENGTH,
        ctx.options.range_max_size,
        ctx.evaluate,
    )?;
    ctx.skip_plan_cache(built.skip_plan_cache_reason.as_deref());
    if !built.remained_conds.is_empty() {
        if let Some(handler) = ctx.range_fallback_handler {
            handler.record_range_fallback(ctx.options.range_max_size);
        }
    }
    let ranges = built
        .ranges
        .iter()
        .map(|range| {
            ColumnRange::new(
                range.low_val[0].clone(),
                range.high_val[0].clone(),
                range.low_exclude,
                range.high_exclude,
            )
        })
        .collect();
    Ok((covered_mask(exprs, built.access_conds), ranges))
}

/// Go `ranger.DetachCondAndBuildRangeForIndex` under the session's range
/// memory quota.
fn detach_index_range(
    ctx: &SelectivityContext<'_>,
    exprs: &[Expression],
    columns: &[Column],
    lengths: &[i64],
) -> Result<tidb_ranger::detacher::DetachRangeResult, PointBuilderError> {
    let evaluate = ctx.evaluate;
    let detached = match ctx.range_fallback_handler {
        Some(handler) => tidb_ranger::detacher::detach_index_range_with_fallback_handler_in(
            exprs,
            columns,
            lengths,
            ctx.options.range_max_size,
            handler,
            evaluate,
            ctx.options.ranger_options(),
        ),
        None => tidb_ranger::detacher::detach_cond_and_build_range_for_index_in(
            exprs,
            columns,
            lengths,
            ctx.options.range_max_size,
            evaluate,
            ctx.options.ranger_options(),
        ),
    }?;
    ctx.skip_plan_cache(detached.skip_plan_cache_reason.as_deref());
    Ok(detached)
}

/// Go `getMaskAndSelectivityForMVIndex`: the selectivity of the IndexMerge
/// partial paths the MV index would serve for `exprs`, and the mask of the
/// conditions they cover. `None` where Go returns `ok == false`, including
/// every error on the way.
fn mask_and_selectivity_for_mv_index(
    ctx: &SelectivityContext<'_>,
    coll: &HistColl,
    index_id: i64,
    column_lengths: &[i64],
    exprs: &[Expression],
) -> Option<(f64, i64)> {
    let cols = coll.mv_index_columns(index_id);
    if cols.is_empty() {
        return None;
    }
    let access_conds =
        ctx.mv_index
            .collect_access_filters(ctx.evaluate, exprs, cols, column_lengths);
    let (filter_sets, is_intersection) = ctx
        .mv_index
        .partial_access_filters(ctx.evaluate, &access_conds, cols)
        .ok()??;
    let lengths = ctx.mv_index.column_lengths(cols, column_lengths);
    let realtime = coll.realtime_count as f64;
    // Go `CalcTotalSelectivityForMVIdxPath`: each partial reads the virtual
    // column, so its selectivity is over the table's realtime count.
    let mut total = if is_intersection { 1.0 } else { 0.0 };
    for filters in filter_sets {
        // Go `buildPartialPath4MVIndex`: every filter must become an access
        // condition.
        let detached = detach_index_range(ctx, &filters, cols, &lengths).ok()?;
        if detached.access_conds.len() != filters.len() || !detached.remained_conds.is_empty() {
            return None;
        }
        ctx.record_used_item(index_id, true);
        let count = get_row_count_by_index_ranges(
            coll,
            index_id,
            &detached.ranges,
            cols,
            ctx.options,
            &|column_id| ctx.record_used_item(column_id, false),
        )
        .ok()?
        .est;
        let selectivity = (count / realtime).clamp(0.0, 1.0);
        total = if is_intersection {
            total * selectivity
        } else {
            (selectivity + total) - total * selectivity
        };
    }
    Some((total, covered_mask(exprs, &access_conds)))
}

/// The `exprs[i].Equal(accessConds[j])` mask `getMaskAndRanges` returns.
fn covered_mask(exprs: &[Expression], access: &[Expression]) -> i64 {
    exprs
        .iter()
        .enumerate()
        .filter(|(_, expr)| tidb_expr::expr_util::predicates::contains(access, expr))
        .fold(0, |mask, (offset, _)| mask | (1 << offset))
}

/// Go `planutil.IndexColumnLength`: the prefix length for range building; an
/// explicit length covering the entire column is an unspecified length.
fn index_column_length(length: i64, column: &Column) -> i64 {
    let full = column.ret_type.as_ref().map(|ty| i64::from(ty.flen()));
    if length != tidb_ranger::checker::UNSPECIFIED_LENGTH && Some(length) == full {
        return tidb_ranger::checker::UNSPECIFIED_LENGTH;
    }
    length
}

/// Go `findPrefixOfIndex`: the index's leading columns that appear among
/// `columns`, stopping at the first one that does not.
/// Go `findPrefixOfIndexByCol` with a cached path: the extracted columns
/// matching the path's `IdxCols` in order, by UniqueID or by virtual
/// expression, stopping at the first index column none matches.
fn find_prefix_of_index_by_col(columns: &[Column], index_columns: &[(Column, i64)]) -> Vec<Column> {
    let mut prefix = Vec::with_capacity(index_columns.len());
    for (index_column, _) in index_columns {
        match columns
            .iter()
            .find(|column| column.equal_by_expr_and_id_column(index_column))
        {
            Some(column) => prefix.push(column.clone()),
            None => break,
        }
    }
    prefix
}

fn find_prefix_of_index(columns: &[Column], index_column_ids: &[i64]) -> Vec<Column> {
    let mut prefix = Vec::with_capacity(index_column_ids.len());
    for id in index_column_ids {
        match columns.iter().find(|column| column.unique_id == *id) {
            Some(column) => prefix.push(column.clone()),
            None => break,
        }
    }
    prefix
}

/// Go `GetRowCountByIndexRanges(sctx, coll, idxID, ranges, idxCols)`.
/// `record_column` is Go's `recordUsedItemStatsStatus` for a column (by its
/// column id) the estimate reads through `GetRowCountByColumnRanges`.
pub fn get_row_count_by_index_ranges(
    coll: &HistColl,
    index_id: i64,
    ranges: &[Range],
    index_columns: &[Column],
    options: &EstimatorOptions,
    record_column: &dyn Fn(i64),
) -> Result<tidb_stats::RowEstimate, EstimationError> {
    let mut pins = IndexEstimationPins::default();
    // `hasColumnStats`, the partial-statistics estimate and the virtual-column
    // check read `idxCols`; an index the collection does not hold still has
    // them.
    let valid_columns = index_columns
        .iter()
        .map(|column| column.unique_id)
        .collect::<Vec<_>>();
    let main = pins.pin(coll, index_id, Some(&valid_columns));
    let mut recursive_handles = Vec::new();
    for id in coll.index_columns(index_id) {
        let mut candidates = Vec::new();
        for candidate in coll.index_ids_for_column(*id) {
            candidates.push(pins.pin(coll, *candidate, None));
        }
        recursive_handles.push(candidates);
    }
    let guards = pins.read();
    let stats = guards.stats(main);
    let recursive = recursive_handles
        .iter()
        .map(|candidates| {
            candidates
                .iter()
                .map(|candidate| guards.stats(*candidate))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let virtual_columns = index_columns
        .iter()
        .map(|column| column.virtual_expr.is_some())
        .collect::<Vec<_>>();
    let record_position = |position: usize| {
        if let Some(column) = index_columns.get(position) {
            record_column(column.id);
        }
    };
    get_index_row_count(
        &stats,
        &virtual_columns,
        &recursive,
        ranges,
        options,
        &record_position,
    )
}

/// Go `AdjustRowCountForAppendedHandleColumns` (`row_count_index.go`, Go
/// master 12d24af9894): a non-unique index's key ends with the handle, so
/// ranges built over the index columns plus the appended handle columns
/// carry handle predicates the index statistics cannot see. The estimate
/// over the ranges pruned to the `declared_col_cnt` index columns
/// (`prefix_count`) is damped by each fully bound handle column's
/// selectivity with exponential backoff, and capped at the number of point
/// ranges when every range pins the index columns and the whole handle.
#[must_use]
pub fn adjust_row_count_for_appended_handle_columns(
    coll: &HistColl,
    ranges: &[Range],
    idx_cols_with_handle: &[Column],
    declared_col_cnt: usize,
    prefix_count: tidb_stats::RowEstimate,
    options: &EstimatorOptions,
) -> tidb_stats::RowEstimate {
    let realtime_count = coll.realtime_count() as f64;
    if realtime_count <= 0.0 || ranges.is_empty() || idx_cols_with_handle.len() <= declared_col_cnt
    {
        return prefix_count;
    }
    let mut sels = Vec::with_capacity(idx_cols_with_handle.len() - declared_col_cnt);
    for (dim, col) in idx_cols_with_handle
        .iter()
        .enumerate()
        .skip(declared_col_cnt)
    {
        // Go `ColumnStatsIsInvalid(coll.GetCol(col.UniqueID), ...)`.
        let Some(column_stats) = coll.histogram_for_estimation(col.unique_id) else {
            continue;
        };
        let mut col_ranges = Vec::with_capacity(ranges.len());
        let mut all_bound = true;
        for ran in ranges {
            if ran.low_val.len() <= dim || ran.high_val.len() <= dim {
                // Some range does not constrain this dimension, so the column
                // is not bound across the whole path and must not contribute
                // selectivity.
                all_bound = false;
                break;
            }
            col_ranges.push(Range {
                low_val: vec![ran.low_val[dim].clone()].into(),
                high_val: vec![ran.high_val[dim].clone()].into(),
                collators: ran.collators.get(dim).cloned().into_iter().collect(),
                // The exclusion flags of a multi-column range apply to its
                // last dimension.
                low_exclude: ran.low_exclude && dim == ran.low_val.len() - 1,
                high_exclude: ran.high_exclude && dim == ran.high_val.len() - 1,
            });
        }
        if !all_bound {
            continue;
        }
        // Ranges that differ only in earlier dimensions repeat the same handle
        // bound; merge them so the column row count is not summed once per
        // range.
        let Ok(merged) = tidb_ranger::ranger::union_ranges(col_ranges, false) else {
            continue;
        };
        let column_ranges = merged
            .iter()
            .map(|range| {
                ColumnRange::new(
                    range.low_val[0].clone(),
                    range.high_val[0].clone(),
                    range.low_exclude,
                    range.high_exclude,
                )
            })
            .collect::<Vec<_>>();
        // Go reads the collator each range carries for the dimension.
        let Some(collation) = ranges[0]
            .collators
            .get(dim)
            .cloned()
            .or_else(|| col.ret_type.as_ref().map(|ft| ft.collation()))
        else {
            continue;
        };
        let is_handle = coll
            .column(col.unique_id)
            .is_some_and(|stats| stats.is_handle);
        let stats = crate::read(&column_stats);
        let Ok(count) = get_row_count_by_column_ranges(
            Some(&stats),
            &column_ranges,
            collation,
            coll.realtime_count(),
            coll.modify_count(),
            is_handle,
            options,
        ) else {
            continue;
        };
        let sel = count.est / realtime_count;
        if sel > 0.0 && sel < 1.0 {
            sels.push(sel);
        }
    }
    let mut adjusted = prefix_count;
    if !sels.is_empty() {
        sels.sort_by(f64::total_cmp);
        let mut factor = 1.0;
        let mut indep_factor = 1.0;
        for (i, &sel) in sels.iter().enumerate() {
            indep_factor *= sel;
            // The prefix estimate occupies the full-weight slot, so the i-th
            // handle selectivity gets weight 1/2^(i+1).
            if i + 1 < crate::MAX_EXPONENTIAL_BACKOFF_COLS {
                let mut sel = sel;
                for _ in 0..=i {
                    sel = sel.sqrt();
                }
                factor *= sel;
            }
        }
        adjusted.est *= factor;
        // Damping should not push the estimate below 1 row unless the prefix
        // estimate is already < 1.
        adjusted.est = adjusted.est.max(prefix_count.est.min(1.0));
        // Full independence gives the most optimistic count; the unadjusted
        // prefix estimate remains the upper bound in MaxEst.
        adjusted.min_est = (adjusted.min_est * indep_factor).min(adjusted.est);
    }
    // A point range over the declared columns plus the full handle identifies
    // at most one row, because the physical key of a non-unique index ends
    // with the complete handle and is therefore unique.
    let full_points = ranges.iter().all(|ran| {
        ran.low_val.len() == idx_cols_with_handle.len()
            && ran.high_val.len() == idx_cols_with_handle.len()
            && ran.is_point(options.regard_null_as_point)
    });
    if full_points {
        let point_cap = ranges.len() as f64;
        adjusted.est = adjusted.est.min(point_cap);
        adjusted.min_est = adjusted.min_est.min(adjusted.est);
        adjusted.max_est = adjusted.max_est.min(point_cap);
    }
    adjusted
}

/// Go `GetSelectivityByFilter`: a single-column filter evaluated over the
/// stats-version-2 TopN values, the histogram bucket bounds and NULL.
/// `None` is Go's `ok == false`.
pub fn get_selectivity_by_filter(
    ctx: &SelectivityContext<'_>,
    coll: &HistColl,
    filter: &Expression,
) -> Result<Option<f64>, EstimationError> {
    if tidb_expr::expr_util::predicates::is_mutable_effects_expr(filter)
        || tidb_expr::expr_util::predicates::contain_correlated_column(std::slice::from_ref(filter))
    {
        return Ok(None);
    }
    let columns = tidb_expr::simple_expr::extract_columns(filter);
    let [column] = columns.as_slice() else {
        return Ok(None);
    };
    let Some(field_type) = column.ret_type.as_ref() else {
        return Ok(None);
    };
    // For a "new collation" string column the stats hold sort keys, so the
    // expression cannot be evaluated on them. A LIKE can still be matched
    // against the keys directly.
    let mut key_matcher = None;
    if field_type.is_string()
        && tidb_datatype::new_collation_enabled()
        && !tidb_datatype::is_bin_collation(field_type.collation_name())
    {
        key_matcher = new_sort_key_like_matcher(ctx, filter, column);
        if key_matcher.is_none() {
            return Ok(None);
        }
    }
    let Some(available) = find_available_stats_for_col(coll, column.unique_id) else {
        return Ok(None);
    };
    let is_index = matches!(available, AvailableStats::Index(_));
    let guard = available.read();
    let stats = guard.stats();
    // Only stats version 2 guarantees TopN + histogram + NULL covers all.
    if stats.stats_ver != 2 {
        return Ok(None);
    }
    let topn_total = stats
        .topn
        .map_or(0, tidb_stats::cmsketch::TopN::total_count) as f64;
    let hist_total = stats.histogram.not_null_count();
    let null_count = stats.histogram.null_count;
    let total = topn_total + hist_total + null_count as f64;

    let keeps = |value: &tidb_datatype::Datum| -> Result<bool, EstimationError> {
        let substituted = substitute_column(filter, column.unique_id, value, field_type);
        let result = ctx
            .evaluate
            .eval(&substituted)
            .map_err(PointBuilderError::Eval)?;
        if result.is_null() {
            return Ok(false);
        }
        Ok(result.to_bool()?.value != 0)
    };

    let mut topn_selected = 0_u64;
    if let Some(topn) = stats.topn {
        for entry in topn.entries() {
            let (_, value) = tidb_codec::decode_one(&entry.encoded)?;
            let selected = match &key_matcher {
                Some(matcher) => matcher.is_match(value.go_bytes()),
                None => keeps(&value)?,
            };
            if selected {
                topn_selected += entry.count;
            }
        }
    }
    // The bounds of an index histogram are encoded index keys, like the TopN
    // values.
    let bound_keeps = |bound: &tidb_datatype::Datum| -> Result<bool, EstimationError> {
        let Some(matcher) = &key_matcher else {
            return keeps(bound);
        };
        if is_index {
            let (_, value) = tidb_codec::decode_one(bound.go_bytes())?;
            return Ok(matcher.is_match(value.go_bytes()));
        }
        Ok(matcher.is_match(bound.go_bytes()))
    };
    let topn_selectivity = topn_selected as f64 / total;

    let mut hist_selectivity = 0.0;
    if hist_total > 0.0 {
        let buckets = &stats.histogram.buckets;
        let mut repeat_total = 0_i64;
        let mut repeat_selected = 0_i64;
        let mut lower_bound_matches = 0_i64;
        for bucket in buckets {
            repeat_total += bucket.repeat;
            if bound_keeps(&bucket.lower_bound)? {
                lower_bound_matches += 1;
            }
            if bound_keeps(&bucket.upper_bound)? {
                repeat_selected += bucket.repeat;
            }
        }
        let upper_bounds_ratio = (repeat_total as f64 / hist_total).min(1.0);
        let lower_bounds_ratio = 1.0 - upper_bounds_ratio;
        let upper_bounds_selectivity = if repeat_total > 0 {
            repeat_selected as f64 / repeat_total as f64
        } else {
            0.0
        };
        let lower_bounds_selectivity = lower_bound_matches as f64 / buckets.len() as f64;
        hist_selectivity = (lower_bounds_selectivity * lower_bounds_ratio
            + upper_bounds_selectivity * upper_bounds_ratio)
            * (hist_total / total);
    }

    if key_matcher.is_some() {
        // Neither LIKE nor NOT LIKE is true for NULL.
        return Ok(Some(topn_selectivity + hist_selectivity));
    }
    // An error here does not fail the estimate; it only zeroes the NULL part.
    let null_selectivity = match keeps(&tidb_datatype::Datum::Null) {
        Ok(true) => null_count as f64 / total,
        _ => 0.0,
    };
    Ok(Some(topn_selectivity + hist_selectivity + null_selectivity))
}

/// Go `sortKeyLikeMatcher`: `col [NOT] LIKE 'pattern'` evaluated on the sort
/// keys kept in the stats of a string column with a non-binary collation.
struct SortKeyLikeMatcher {
    pattern: tidb_datatype::sort_key_pattern::SortKeyPattern,
    negate: bool,
}

impl SortKeyLikeMatcher {
    /// Go `match`.
    fn is_match(&self, key: &[u8]) -> bool {
        self.pattern.do_match(key) != self.negate
    }
}

/// Go `newSortKeyLikeMatcher`: `None` unless `filter` is `col [NOT] LIKE
/// const [ESCAPE const]` compared under col's own collation, and that
/// collation supports matching on sort keys.
fn new_sort_key_like_matcher(
    ctx: &SelectivityContext<'_>,
    filter: &Expression,
    column: &Column,
) -> Option<SortKeyLikeMatcher> {
    let mut function: &ScalarFunction = match filter {
        Expression::ScalarFunction(function) => function,
        _ => return None,
    };
    let mut negate = false;
    if function.func_name.lowercase() == "not" {
        negate = true;
        let Some(Expression::ScalarFunction(inner)) = function.args.first() else {
            return None;
        };
        function = inner;
    }
    // Not ILIKE: it lower-cases ASCII letters and then compares under the
    // binary collation, so 'é' does not match '%e%' although both have the
    // same general_ci weight.
    if function.func_name.lowercase() != "like" || function.args.len() != 3 {
        return None;
    }
    match &function.args[0] {
        Expression::Column(arg) if arg.unique_id == column.unique_id => {}
        _ => return None,
    }
    let column_collation = column.ret_type.as_ref()?.collation_name();
    if function.collation.charset_and_collation().1 != column_collation {
        return None;
    }
    let (pattern, escape) = const_like_pattern(ctx, function)?;
    let mut sort_key_pattern =
        tidb_datatype::sort_key_pattern::new_sort_key_pattern(column_collation)?;
    sort_key_pattern.compile(&pattern, escape);
    Some(SortKeyLikeMatcher {
        pattern: sort_key_pattern,
        negate,
    })
}

/// Go `constLikePattern`: the pattern and escape character of a LIKE or
/// ILIKE whose pattern and escape arguments are non-NULL constants.
fn const_like_pattern(ctx: &SelectivityContext<'_>, like: &ScalarFunction) -> Option<(String, u8)> {
    let [_, pattern_arg @ Expression::Constant(_), escape_arg @ Expression::Constant(_)] =
        like.args.as_slice()
    else {
        return None;
    };
    let pattern = ctx.evaluate.eval(pattern_arg).ok()?;
    if pattern.is_null() {
        return None;
    }
    let escape = ctx.evaluate.eval(escape_arg).ok()?;
    if escape.is_null() {
        return None;
    }
    let escape = escape.to_i64().ok()?.value;
    Some((
        String::from_utf8_lossy(pattern.go_bytes()).into_owned(),
        escape as u8,
    ))
}

/// Go `likeExtraCharSelectivity`: applied for every literal character after
/// the first.
const LIKE_EXTRA_CHAR_SELECTIVITY: f64 = 0.3;
/// Go `likeAnyCharSelectivity`: applied for every `_`.
const LIKE_ANY_CHAR_SELECTIVITY: f64 = 0.9;

/// Go `likePatternSelectivity`: a guess from the pattern alone, for patterns
/// that cannot be checked against statistics. An empty pattern uses the
/// default string match selectivity, a non-empty one without a literal
/// character (`%`) filters nothing, one literal character gets the general
/// default, and every further literal makes a match less likely. Where the
/// `%` wildcards are does not change the guess.
fn like_pattern_selectivity(pattern: &str, escape: u8) -> f64 {
    if pattern.is_empty() {
        // Without statistics, retain the default selectivity for empty
        // strings.
        return 0.1;
    }
    let (_, pat_types) = tidb_stringutil::compile_pattern_inner(pattern, escape);
    let mut selectivity = 1.0;
    let mut seen_literal = false;
    for pat_type in pat_types {
        match pat_type {
            tidb_stringutil::PatternType::Match => {
                selectivity *= if seen_literal {
                    LIKE_EXTRA_CHAR_SELECTIVITY
                } else {
                    tidb_vardef::defaults::DEF_OPT_SELECTIVITY_FACTOR
                };
                seen_literal = true;
            }
            tidb_stringutil::PatternType::One => selectivity *= LIKE_ANY_CHAR_SELECTIVITY,
            tidb_stringutil::PatternType::Any => {}
        }
    }
    selectivity
}

/// Go `strMatchDefaultSelectivity`: the selectivity of a string matching
/// condition statistics could not estimate. `condition` is the condition,
/// or `NOT(condition)` when `negate`. With TopN-assisted estimation enabled,
/// a LIKE with a constant pattern is guessed from the pattern; everything
/// else gets the session default.
fn str_match_default_selectivity(
    ctx: &SelectivityContext<'_>,
    condition: &Expression,
    negate: bool,
) -> f64 {
    if ctx.options.enable_eval_top_n_estimation_for_str_match() {
        let like = match condition {
            Expression::ScalarFunction(function) if negate => function
                .args
                .first()
                .map(tidb_expr::expr_util::predicates::get_expr_inside_is_truth),
            other => Some(other),
        };
        if let Some(Expression::ScalarFunction(like)) = like {
            if matches!(like.func_name.lowercase(), "like" | "ilike") {
                if let Some((pattern, escape)) = const_like_pattern(ctx, like) {
                    let selectivity = like_pattern_selectivity(&pattern, escape);
                    return if negate {
                        1.0 - selectivity
                    } else {
                        selectivity
                    };
                }
            }
        }
    }
    if negate {
        ctx.options.get_negate_str_match_default_selectivity()
    } else {
        ctx.options.get_str_match_default_selectivity()
    }
}

/// The statistics object `findAvailableStatsForCol` settles on.
enum AvailableStats {
    Column(tidb_stats::SharedColumn),
    Index(tidb_stats::SharedIndex),
}

/// [`AvailableStats`] read-locked.
enum AvailableStatsGuard<'a> {
    Column(std::sync::RwLockReadGuard<'a, tidb_stats::column::Column>),
    Index(std::sync::RwLockReadGuard<'a, tidb_stats::index::Index>),
}

/// The parts of the available statistics a filter selectivity reads.
struct FilterStats<'a> {
    stats_ver: i64,
    histogram: &'a tidb_stats::histogram::Histogram,
    topn: Option<&'a tidb_stats::cmsketch::TopN>,
}

impl AvailableStats {
    fn read(&self) -> AvailableStatsGuard<'_> {
        match self {
            Self::Column(column) => AvailableStatsGuard::Column(crate::read(column)),
            Self::Index(index) => AvailableStatsGuard::Index(crate::read(index)),
        }
    }
}

impl AvailableStatsGuard<'_> {
    fn stats(&self) -> FilterStats<'_> {
        match self {
            Self::Column(column) => FilterStats {
                stats_ver: column.stats_version,
                histogram: &column.histogram,
                topn: column.top_n.as_ref(),
            },
            Self::Index(index) => FilterStats {
                stats_ver: index.stats_version,
                histogram: &index.histogram,
                topn: index.top_n.as_ref(),
            },
        }
    }
}

/// Go `findAvailableStatsForCol(...)` returning the column's own statistics
/// (`isIndex == false`), as `canEstimateFromBaseColumn` asks.
pub(crate) fn find_available_column_stats(coll: &HistColl, unique_id: i64) -> bool {
    matches!(
        find_available_stats_for_col(coll, unique_id),
        Some(AvailableStats::Column(_))
    )
}

/// Go `findAvailableStatsForCol`: the column's own fully loaded statistics,
/// else a fully loaded single-column, non-prefix index on it.
fn find_available_stats_for_col(coll: &HistColl, unique_id: i64) -> Option<AvailableStats> {
    if let Some(column) = coll
        .histogram_for_estimation(unique_id)
        .filter(|_| coll.column_is_full_load(unique_id))
    {
        return Some(AvailableStats::Column(column));
    }
    coll.index_ids().into_iter().find_map(|index_id| {
        if coll.index_columns(index_id) != [unique_id] {
            return None;
        }
        let prefix = coll
            .index_info(index_id)
            .and_then(|info| {
                info.read()
                    .columns
                    .get(0)
                    .map(|column| column.read().length)
            })
            .is_some_and(|length| length != tidb_ranger::checker::UNSPECIFIED_LENGTH);
        if prefix || coll.pseudo || !coll.index_is_full_load(index_id) {
            return None;
        }
        let index = coll
            .index_histogram(index_id)
            .filter(|index| crate::read(index).total_row_count() != 0.0)?;
        Some(AvailableStats::Index(index))
    })
}

/// `filter` with the column `unique_id` replaced by `value`: Go evaluates the
/// filter over a one-column chunk holding the value; a constant of the
/// column's type is the same input to every builtin.
pub(crate) fn substitute_column(
    filter: &Expression,
    unique_id: i64,
    value: &tidb_datatype::Datum,
    field_type: &tidb_datatype::FieldType,
) -> Expression {
    match filter {
        Expression::Column(column) if column.unique_id == unique_id => {
            Expression::Constant(Constant::new(value.clone(), field_type.clone()))
        }
        Expression::ScalarFunction(function) => {
            let mut function = function.clone();
            for arg in &mut function.args {
                *arg = substitute_column(arg, unique_id, value, field_type);
            }
            Expression::ScalarFunction(function)
        }
        other => other.clone(),
    }
}

/// `GetRowCountByIndexRanges` over a `HistColl`, the call `fillIndexPath`'s
/// `detachCondAndBuildRangeForPath` makes for every filled index path.
#[cfg(test)]
mod index_range_estimate_tests {
    use std::sync::Arc;
    use tidb_planner_property::stats_info::loaded_hist_coll_for_test;

    use tidb_charset::Collation;
    use tidb_datatype::{Datum, FieldType, FieldTypeCode};
    use tidb_expr::column::Column;
    use tidb_stats::{Bucket, Histogram, TopN};

    use super::get_row_count_by_index_ranges;
    use crate::row_count_estimator::EstimatorOptions;
    use tidb_ranger::Range;

    fn column(unique_id: i64) -> Column {
        Column::new(unique_id, FieldType::new(FieldTypeCode::LongLong))
    }

    fn range(low: Vec<Datum>, high: Vec<Datum>) -> Range {
        Range {
            collators: vec![Collation::Binary; low.len()],
            low_val: low.into(),
            high_val: high.into(),
            low_exclude: false,
            high_exclude: false,
        }
    }

    fn two_column_histogram(
        id: i64,
        first_low: i64,
        first_high: i64,
    ) -> Arc<tidb_stats::index::Index> {
        Arc::new(tidb_stats::index::Index {
            histogram: Histogram {
                id,
                ndv: 100,
                buckets: vec![Bucket {
                    count: 1_000,
                    repeat: 1,
                    ndv: 100,
                    lower_bound: Datum::Bytes(
                        tidb_codec::encode_key(&[Datum::Int(first_low), Datum::Int(1)]).unwrap(),
                    ),
                    upper_bound: Datum::Bytes(
                        tidb_codec::encode_key(&[Datum::Int(first_high), Datum::Int(100)]).unwrap(),
                    ),
                }]
                .into(),
                ..Histogram::default()
            },
            top_n: None,
            cmsketch: None,
            stats_version: 2,
            info: Some(tidb_model::GoShared::new(tidb_model::IndexInfo {
                columns: (vec![String::new(); 2])
                    .into_iter()
                    .map(|name: String| tidb_model::IndexColumn {
                        name: tidb_ast::CiString::new(name),
                        ..Default::default()
                    })
                    .collect::<Vec<_>>()
                    .into(),
                ..tidb_model::IndexInfo::default()
            })),
            ..Default::default()
        })
    }

    /// Go `ColUniqueID2IdxIDs` only maps an index to the column it LEADS
    /// with: a byte histogram cannot answer a standalone bound on a later key
    /// column, so only an index leading with the missing column contributes.
    #[test]
    fn recursive_index_statistics_only_estimate_the_leading_column() {
        let columns = [column(1), column(2)];
        let ranges = [range(
            vec![Datum::Int(1), Datum::Int(2)],
            vec![Datum::Int(1), Datum::Int(8)],
        )];
        let options = EstimatorOptions::default();
        let collection = |indexes: &[(i64, Vec<i64>)]| {
            loaded_hist_coll_for_test(
                false,
                1_000,
                0,
                [],
                indexes.iter().map(|(id, columns)| {
                    let histogram = two_column_histogram(
                        *id,
                        if *id == 7 { 1 } else { 1_000 },
                        if *id == 7 { 100 } else { 2_000 },
                    );
                    (*id, Arc::unwrap_or_clone(histogram), columns.clone())
                }),
            )
        };
        let baseline = get_row_count_by_index_ranges(
            &collection(&[(7, vec![1, 2])]),
            7,
            &ranges,
            &columns,
            &options,
            &|_| {},
        )
        .unwrap();
        let with_nonleading = get_row_count_by_index_ranges(
            &collection(&[(7, vec![1, 2]), (1, vec![3, 2])]),
            7,
            &ranges,
            &columns,
            &options,
            &|_| {},
        )
        .unwrap();
        assert_eq!(with_nonleading.est, baseline.est);
        assert_eq!(with_nonleading.min_est, baseline.min_est);
        assert_eq!(with_nonleading.max_est, baseline.max_est);
        let with_leading = get_row_count_by_index_ranges(
            &collection(&[(7, vec![1, 2]), (1, vec![3, 2]), (2, vec![2, 3])]),
            7,
            &ranges,
            &columns,
            &options,
            &|_| {},
        )
        .unwrap();
        // Two contributing columns activate Go's index-NDV bound: 1000 / 100.
        assert_eq!(with_leading.max_est, 10.0);
        assert_ne!(with_leading.max_est, baseline.max_est);
    }

    /// A one-column bound on a two-column index whose TopN holds only
    /// `(v, v)` pairs: an absent value is estimated from the modify count.
    #[test]
    fn unknown_values_in_composite_index_ranges_match_go() {
        let mut topn = TopN::new(10);
        for value in 0..10 {
            let encoded = tidb_codec::encode_key(&[Datum::Int(value), Datum::Int(value)]).unwrap();
            topn.append(&encoded, 1);
        }
        topn.sort();
        let index = Arc::new(tidb_stats::index::Index {
            histogram: Histogram {
                id: 7,
                ndv: 10,
                ..Default::default()
            },
            top_n: Some(topn),
            cmsketch: None,
            stats_version: 2,
            info: Some(tidb_model::GoShared::new(tidb_model::IndexInfo {
                columns: (vec![String::new(); 2])
                    .into_iter()
                    .map(|name: String| tidb_model::IndexColumn {
                        name: tidb_ast::CiString::new(name),
                        ..Default::default()
                    })
                    .collect::<Vec<_>>()
                    .into(),
                ..tidb_model::IndexInfo::default()
            })),
            ..Default::default()
        });
        let collection = loaded_hist_coll_for_test(
            false,
            20,
            10,
            [],
            [(7, Arc::unwrap_or_clone(index), vec![1, 2])],
        );
        let columns = [column(1), column(2)];
        let estimate = |low, high| {
            get_row_count_by_index_ranges(
                &collection,
                7,
                &[range(vec![Datum::Int(low)], vec![Datum::Int(high)])],
                &columns,
                &EstimatorOptions::default(),
                &|_| {},
            )
            .unwrap()
            .est
        };
        assert_eq!(estimate(30, 30), 1.0);
        assert_eq!(estimate(9, 30), 2.0);
    }

    /// Go `canSkipIndexEstimation`: a full range over an ordinary index
    /// includes every table row, so the realtime count answers it even when
    /// the index histogram counts fewer entries; a not-null range does not
    /// take that shortcut.
    #[test]
    fn a_full_index_range_is_the_realtime_row_count() {
        let index = Arc::new(tidb_stats::index::Index {
            histogram: Histogram {
                id: 7,
                ndv: 50,
                null_count: 10,
                buckets: vec![Bucket {
                    count: 50,
                    repeat: 1,
                    ndv: 50,
                    lower_bound: Datum::Bytes(tidb_codec::encode_key(&[Datum::Int(1)]).unwrap()),
                    upper_bound: Datum::Bytes(tidb_codec::encode_key(&[Datum::Int(50)]).unwrap()),
                }]
                .into(),
                ..Default::default()
            },
            top_n: None,
            cmsketch: None,
            stats_version: 2,
            info: Some(tidb_model::GoShared::new(tidb_model::IndexInfo {
                columns: (vec![String::new(); 1])
                    .into_iter()
                    .map(|name: String| tidb_model::IndexColumn {
                        name: tidb_ast::CiString::new(name),
                        ..Default::default()
                    })
                    .collect::<Vec<_>>()
                    .into(),
                ..tidb_model::IndexInfo::default()
            })),
            ..Default::default()
        });
        let collection = loaded_hist_coll_for_test(
            false,
            80,
            0,
            [],
            [(7, Arc::unwrap_or_clone(index), vec![1])],
        );
        let columns = [column(1)];
        let estimate = |low: Datum, high: Datum| {
            get_row_count_by_index_ranges(
                &collection,
                7,
                &[range(vec![low], vec![high])],
                &columns,
                &EstimatorOptions::default(),
                &|_| {},
            )
            .unwrap()
            .est
        };
        assert_eq!(estimate(Datum::Null, Datum::MaxValue), 80.0);
        assert_ne!(estimate(Datum::MinNotNull, Datum::MaxValue), 80.0);
        assert_ne!(estimate(Datum::Int(1), Datum::Int(10)), 80.0);
    }
}
