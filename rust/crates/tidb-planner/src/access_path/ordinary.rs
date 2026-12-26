// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Range/filter derivation shared by ordinary and index-merge alternatives.

use tidb_planner_property::stats_info::HistCollExt as _;
use tidb_planner_util::path::AccessPath;
use super::AccessPathDerivationContext;
use tidb_planner_core_operator_logicalop::DataSource;
use tidb_planner_core_base::PlanError;
use tidb_expr::{column::Column, expression::Expression};

pub(crate) fn filter_selectivity(
    source: &DataSource,
    conditions: &[Expression],
    context: &AccessPathDerivationContext<'_>,
) -> f64 {
    if conditions.is_empty() {
        return 1.0;
    }
    let Some(stats) = &source.table_stats else {
        return tidb_planner_core_cost::SELECTION_FACTOR;
    };
    let record_used_item = |item_id, is_index| {
        source.record_used_item(context.used_stats_recorder, item_id, is_index);
    };
    crate::stats::analyzed_filter_selectivity_in(
        stats.hist_coll().map(std::convert::AsRef::as_ref),
        conditions,
        context,
        None,
        Some(&record_used_item),
    )
        .unwrap_or(tidb_planner_core_cost::SELECTION_FACTOR)
}

/// Go `fillIndexPath` with its `detachCondAndBuildRangeForPath`: fills
/// `path` in place with `FullIdxCols`, `IdxCols` (the appended clustered
/// handle included), the ranges, the access conditions, and every remaining
/// condition as a table filter. Ordinary paths and OR branch alternatives
/// use the same detacher.
pub(crate) fn fill_index_path(
    source: &DataSource,
    path: &mut AccessPath,
    conditions: &[Expression],
    context: &AccessPathDerivationContext<'_>,
) -> Result<(), PlanError> {
    let index = path.index.clone().expect("an index path reads its index");
    let index = &index;
    let mut full_columns = source.index_info_2_full_cols(index);
    let mut columns = full_columns
        .iter()
        .map_while(Clone::clone)
        .collect::<Vec<_>>();
    let suffix = source.handle_cols_to_append(index, &full_columns);
    full_columns.extend(suffix.iter().cloned().map(Some));
    columns.extend(suffix);
    let detached = if conditions.is_empty() || columns.is_empty() {
        tidb_ranger::detacher::DetachRangeResult {
            ranges: tidb_ranger::points::full_range(),
            remained_conds: conditions.to_vec(),
            ..Default::default()
        }
    } else {
        // Inline for an index's few columns: the detach reads them as slices.
        let (cols, lengths): (smallvec::SmallVec<[_; 4]>, smallvec::SmallVec<[_; 4]>) = columns.iter().cloned().unzip();
        context
            .detach_index_range(conditions, &cols, &lengths)
            .map_err(|error| match error {
                tidb_ranger::points::PointBuilderError::Eval(error) => error.into(),
                tidb_ranger::points::PointBuilderError::Value(error) => PlanError::from(
                    tidb_plannererrors::ERR_INTERNAL
                        .gen_with_stack_by_args(&[(error.to_string()).into()]),
                ),
                tidb_ranger::points::PointBuilderError::Unsupported(message) => PlanError::from(
                    tidb_plannererrors::ERR_UNSUPPORTED_TYPE.gen_with_stack(message),
                ),
                // Go returns `ConvertTo`'s typed error as it is.
                tidb_ranger::points::PointBuilderError::Terror(error) => PlanError::from(error),
                // Go's `errInvalidTimestampRange` never leaves the ranger: it becomes
                // a range fallback there.
                error @ tidb_ranger::points::PointBuilderError::InvalidTimestampRange => PlanError::from(
                    tidb_plannererrors::ERR_INTERNAL.gen_with_stack_by_args(&[error.to_string().into()]),
                ),
            })?
    };
    path.full_idx_cols = Some(full_columns);
    path.idx_cols = columns;
    path.ranges = detached.ranges.into();
    path.access_conds = detached.access_conds.into();
    path.eq_cond_count = detached.eq_cond_count;
    path.eq_or_in_cond_count = detached.eq_or_in_count;
    path.is_dnf_cond = detached.is_dnf_cond;
    path.min_access_conds_for_dnf_cond = detached.min_access_conds_for_dnf_cond;
    path.index_filters = Default::default();
    path.table_filters = detached.remained_conds.into();
    path.count_after_index = None;
    path.correlated_access_count = 0;
    // Go `detachCondAndBuildRangeForPath`: `ConstCols[i] = ColumnValues[i]
    // != nil`.
    path.const_cols = (0..path.idx_cols.len())
        .map(|i| detached.column_values.get(i).is_some_and(Option::is_some))
        .collect();
    Ok(())
}

/// Go `scaleCorColCountAfterAccess`: scales the min/max row estimates by the
/// same factor the correlated equalities applied to CountAfterAccess. Those
/// equalities cannot become ranges at plan time, so CountAfterAccess is
/// re-derived by dividing by each correlated column's NDV while the min/max
/// still describe the pre-split ranges; left alone, a path that started from
/// a full range keeps a table-sized max next to a one-row estimate, and
/// skyline pruning's risk comparison drops it before cost is considered.
/// Scaling rather than collapsing keeps the spread the other predicates
/// contributed.
fn scale_cor_col_count_after_access(
    count_after_access: f64,
    min_count_after_access: &mut f64,
    max_count_after_access: &mut f64,
    count_before_split: f64,
) {
    if count_before_split <= 0.0 {
        *min_count_after_access = count_after_access;
        *max_count_after_access = count_after_access;
        return;
    }
    let scale = count_after_access / count_before_split;
    *min_count_after_access *= scale;
    *max_count_after_access *= scale;
}

/// Go `deriveStats4DataSource`'s loop: `fillIndexPath` for every index path
/// in `AllPossibleAccessPaths`, ahead of `deriveStatsByFilter`, whose
/// `Selectivity` takes these paths' ranges as they are.
pub(crate) fn fill_index_paths(
    source: &mut DataSource,
    context: &AccessPathDerivationContext<'_>,
) -> Result<(), PlanError> {
    for position in 0..source.all_possible_access_paths.len() {
        if source.all_possible_access_paths[position].is_table_path() {
            continue;
        }
        source.derive_access_path(position, |source, path| {
            fill_index_path(source, path, &source.pushed_down_conds, context)
        })?;
    }
    Ok(())
}

/// Go `splitIndexFilterConditions` as `deriveIndexPathStats` applies it:
/// the table filters the index covers move to `IndexFilters`.
pub(crate) fn split_index_filter_conditions(
    source: &DataSource,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    path: &mut AccessPath,
    prefix_single_scan: bool,
) {
    let (index_filters, table_filters): (Vec<_>, Vec<_>) =
        std::mem::take(&mut path.table_filters)
            .into_iter()
            .partition(|condition| {
                tidb_planner_core_operator_logicalop::data_source::index_covers_condition(
                    source,
                    index,
                    condition,
                    prefix_single_scan,
                )
            });
    path.index_filters.extend(index_filters);
    path.table_filters = table_filters.into();
}

/// Go `deriveIndexPathStats` / `deriveCommonHandleTablePathStats`: when every
/// access condition is an equality or IN, `SplitCorColAccessCondFromFilters`
/// extends the access prefix with `index_col = correlated_col` filters (and
/// at most one closing correlated range) whose ranges the executor rebuilds
/// for every outer row. Returns the conditions that move, the `remained` ones
/// left when any does, and the positions of the full-length columns the
/// equalities pin, for [`mark_const_cols`].
fn split_correlated_access(
    context: &AccessPathDerivationContext<'_>,
    access_count: usize,
    remained: &[Expression],
    eq_or_in_count: usize,
    columns: &[(Column, i64)],
) -> (Vec<Expression>, Vec<Expression>, Vec<usize>) {
    if columns.is_empty() || eq_or_in_count != access_count {
        return Default::default();
    }
    let (cols, lengths): (Vec<_>, Vec<_>) = columns.iter().cloned().unzip();
    let split = tidb_planner_core_operator_logicalop::data_source_paths::split_correlated_access_conditions(
        remained,
        &cols,
        &lengths,
        eq_or_in_count,
    );
    if let (false, Some(marker)) = (split.0.is_empty(), context.plan_cache_marker) {
        marker.set_skip_plan_cache("Correlated subquery is not cached currently");
    }
    split
}

/// Go `markConstCol`: the columns at `positions` hold one value.
fn mark_const_cols(path: &mut AccessPath, positions: Vec<usize>) {
    for position in positions {
        if path.const_cols.is_empty() {
            path.const_cols = vec![false; path.idx_cols.len()];
        }
        path.const_cols[position] = true;
    }
}

/// Go's CountAfterAccess for an access prefix extended by correlated
/// conditions: pseudo statistics answer `PseudoAvgCountPerValue`; otherwise
/// each moved column divides the count by its NDV scaled to the selected
/// fraction of the table (never below one).
pub(crate) fn correlated_access_count_after_access(
    source: &DataSource,
    count_after_access: f64,
    access_columns: &[Column],
) -> f64 {
    let Some(stats) = source.table_stats.as_deref() else {
        return count_after_access;
    };
    let hist = stats.hist_coll();
    let realtime = hist.map_or(stats.row_count(), |hist| hist.realtime_count() as f64);
    if hist.is_none_or(|hist| hist.pseudo) {
        return tidb_planner_cardinality::pseudo::pseudo_avg_count_per_value(realtime);
    }
    let selectivity = count_after_access / realtime;
    let mut count = count_after_access;
    for column in access_columns {
        // Go `cardinality.EstimateColumnNDV`, which the table profile's
        // column NDVs hold.
        let mut ndv = stats.col_ndv(column.unique_id);
        if ndv <= 0.0 {
            ndv = realtime * tidb_planner_cardinality::derive_stats::DISTINCT_FACTOR;
        }
        count /= (ndv * selectivity).max(1.0);
    }
    count
}

/// Go `deriveIndexPathStats` over an index path `fill_index_paths` filled.
pub(crate) fn derive_index_path_stats(
    source: &DataSource,
    path: &mut AccessPath,
    context: &AccessPathDerivationContext<'_>,
    prefix_single_scan: bool,
) -> Result<(), PlanError> {
    let index = path
        .index_info()
        .cloned()
        .expect("an index path reads its index");
    let index = &index;
    // Go `deriveStats4DataSource` filled every index path before
    // `deriveStatsByFilter` (`fill_index_paths`).
    // Go `deriveIndexPathStats`: with every access condition an equality or
    // IN, `SplitCorColAccessCondFromFilters` extends the access prefix.
    let (moved, remained, pinned) = split_correlated_access(
        context,
        path.access_conds.len(),
        &path.table_filters,
        path.eq_or_in_cond_count,
        &path.idx_cols,
    );
    path.correlated_access_count = moved.len();
    mark_const_cols(path, pinned);
    if !moved.is_empty() {
        path.access_conds.extend(moved);
        path.table_filters = remained.into();
    }
    split_index_filter_conditions(source, index, path, prefix_single_scan);
    let idx_cols = &path.idx_cols;
    // Go `detachCondAndBuildRangeForPath`: the path's `CountAfterAccess`
    // and its bounds come from the index's statistics over the ranges
    // just built; a path with no usable key column keeps the realtime
    // row count `fillIndexPath` started from.
    let derived = if idx_cols.is_empty() {
        let realtime = source
            .table_stats
            .as_deref()
            .and_then(|stats| stats.hist_coll())
            .map_or(0.0, |hist| hist.realtime_count() as f64);
        tidb_stats::RowEstimate::new(realtime, 0.0, 0.0)
    } else {
        super::index_merge::estimate_index_ranges(
            source,
            index,
            &path.ranges,
            idx_cols,
            context,
        )?
    };
    let index_filters = &path.index_filters;
    // Go adjusts access rows before computing CountAfterIndex, preserving
    // the old count as the lower risk bound. Both ordinary and cloned
    // intersection paths must see the same adjusted estimate.
    let correlated_columns = idx_cols
        [path.eq_or_in_cond_count..path.eq_or_in_cond_count + path.correlated_access_count]
        .iter()
        .map(|(column, _)| column.clone())
        .collect::<Vec<_>>();
    let estimate = Some(derived)
        .map(|mut estimate| {
            if !correlated_columns.is_empty() {
                let count_before_split = estimate.est;
                estimate.est = correlated_access_count_after_access(
                    source,
                    estimate.est,
                    &correlated_columns,
                );
                scale_cor_col_count_after_access(
                    estimate.est,
                    &mut estimate.min_est,
                    &mut estimate.max_est,
                    count_before_split,
                );
            }
            if let (Some(filtered), Some(table)) =
                (source.base.base.stats_info(), source.table_stats.as_deref())
            {
                if estimate.est + tidb_planner_core_cost::TOLERANCE_FACTOR < filtered.row_count()
                    && super::index_merge::path_ranges_include_appended_handle(path)
                {
                    // Go `adjustCountAfterAccess`: "the handle predicates were
                    // credited with deliberately damped exponential backoff, so
                    // falling below the independence-leaning stats.RowCount is
                    // expected ... Align to stats.RowCount without the
                    // SelectionFactor penalty."
                    estimate.min_est = if estimate.min_est > 0.0 {
                        estimate.min_est.min(estimate.est)
                    } else {
                        estimate.est
                    };
                    estimate.est = filtered.row_count();
                    estimate.max_est = estimate.max_est.max(estimate.est);
                } else if estimate.est + tidb_planner_core_cost::TOLERANCE_FACTOR < filtered.row_count() {
                    estimate.min_est = if estimate.min_est > 0.0 {
                        estimate.min_est.min(estimate.est)
                    } else {
                        estimate.est
                    };
                    estimate.est = (filtered.row_count()
                        / tidb_planner_core_cost::SELECTION_FACTOR)
                        .min(table.row_count());
                    estimate.max_est = estimate.max_est.max(estimate.est);
                }
            }
            estimate
        });
    let count_after_index = estimate.map(|estimate| {
        if index_filters.is_empty() {
            estimate.est
        } else {
            (estimate.est * filter_selectivity(source, index_filters, context)).max(
                source
                    .base
                    .base
                    .stats_info()
                    .map_or(0.0, |stats| stats.row_count()),
            )
        }
    });
    path.row_estimate = estimate;
    path.count_after_index = count_after_index;
    Ok(())
}

/// Go `GetPKIsHandleCol` (or the `_tidb_rowid` handle) and the type the
/// integer ranger converts handle ranges to.
pub(crate) fn table_path_handle(source: &DataSource) -> (Option<&Column>, tidb_datatype::SharedFieldType) {
    let handle_column = source
        .base
        .base
        .schema()
        .and_then(|schema| source.get_pk_is_handle_col(schema))
        .or_else(|| {
            source
                .handle_cols
                .first()
                .filter(|column| column.id == tidb_model::column::EXTRA_HANDLE_ID)
        });
    let handle_type = handle_column
        .and_then(|column| column.ret_type.clone())
        .unwrap_or_else(|| tidb_datatype::SharedFieldType::new(tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong)));
    (handle_column, handle_type)
}

/// Go `AccessPath.IsFullScanRange`: whether some range of `path` reads the
/// whole table.
pub(crate) fn is_full_scan_range(source: &DataSource, path: &AccessPath) -> bool {
    let unsigned_int_handle =
        path.is_int_handle_path && source.pk_is_handle() && table_path_handle(source).1.is_unsigned();
    tidb_ranger::types::has_full_range(&path.ranges, unsigned_int_handle)
}

/// Derive a table alternative from its own conditions without applying the
/// ordinary datasource output-count lower bound to merge partials: `path`'s
/// `IdxCols` (a common handle's), ranges, access conditions and
/// `TableFilters`. A common-handle path carries its PRIMARY index.
pub(crate) fn detach_table_path(
    source: &DataSource,
    path: &mut AccessPath,
    conditions: &[Expression],
    context: &AccessPathDerivationContext<'_>,
    correlated_access: bool,
) -> Result<(), PlanError> {
    let (handle_column, handle_type) = table_path_handle(source);
    // Go `detachCondAndBuildRangeForPath` builds index ranges only for a
    // common-handle path (`path.IsCommonHandlePath`), over its `Index`.
    let primary_index = path.index.clone().filter(|_| path.is_common_handle_path);
    let primary_index = primary_index.as_ref();
    let common_index = primary_index;
    let common_columns =
        common_index.map_or_else(Vec::new, |index| source.index_range_columns(index));
    let map_error = |error| match error {
        tidb_ranger::points::PointBuilderError::Eval(error) => PlanError::from(error),
        tidb_ranger::points::PointBuilderError::Value(error) => PlanError::from(
            tidb_plannererrors::ERR_INTERNAL
                .gen_with_stack_by_args(&[(error.to_string()).into()]),
        ),
        tidb_ranger::points::PointBuilderError::Unsupported(message) => PlanError::from(
            tidb_plannererrors::ERR_UNSUPPORTED_TYPE.gen_with_stack(message),
        ),
        // Go returns `ConvertTo`'s typed error as it is.
        tidb_ranger::points::PointBuilderError::Terror(error) => PlanError::from(error),
        // Go's `errInvalidTimestampRange` never leaves the ranger: it becomes
        // a range fallback there.
        error @ tidb_ranger::points::PointBuilderError::InvalidTimestampRange => PlanError::from(
            tidb_plannererrors::ERR_INTERNAL.gen_with_stack_by_args(&[error.to_string().into()]),
        ),
    };
    let mut correlated_access_count = 0;
    let mut pinned_cols = Vec::new();
    let detached = if common_index.is_some() {
        if conditions.is_empty() || common_columns.is_empty() {
            tidb_ranger::detacher::DetachRangeResult {
                ranges: tidb_ranger::points::full_not_null_range(),
                remained_conds: conditions.to_vec(),
                ..Default::default()
            }
        } else {
            let (columns, lengths): (Vec<_>, Vec<_>) = common_columns.iter().cloned().unzip();
            let mut detached = context
                .detach_index_range(conditions, &columns, &lengths)
                .map_err(map_error)?;
            if correlated_access {
                let (moved, remained, pinned) = split_correlated_access(
                    context,
                    detached.access_conds.len(),
                    &detached.remained_conds,
                    detached.eq_or_in_count,
                    &common_columns,
                );
                (correlated_access_count, pinned_cols) = (moved.len(), pinned);
                if !moved.is_empty() {
                    detached.access_conds.extend(moved);
                    detached.remained_conds = remained;
                }
            }
            detached
        }
    } else {
        let (mut access, mut remained) = match handle_column.as_ref() {
            Some(handle) => tidb_ranger::detacher::detach_conds_for_column(conditions, handle, true),
            None => (Vec::new(), conditions.to_vec()),
        };
        let built = tidb_ranger::ranger::build_table_range_in(
            &access,
            &handle_type,
            context.range_max_size,
            context.expression_evaluator,
        )
        .map_err(map_error)?;
        if let (Some(marker), Some(reason)) = (
            context.plan_cache_marker,
            built.skip_plan_cache_reason.as_deref(),
        ) {
            marker.set_skip_plan_cache(reason);
        }
        if !built.remained_conds.is_empty() {
            if let Some(handler) = context.range_fallback_handler {
                handler.record_range_fallback(context.range_max_size);
            }
        }
        remained.extend_from_slice(built.remained_conds);
        let ranges = built.ranges;
        let kept = built.access_conds.len();
        // Go `deriveTablePathStats`: with no access condition, the first
        // `pk = correlated_col` filter becomes the access condition; the
        // executor rebuilds its range for each outer row.
        if correlated_access && access.is_empty() {
            if let Some(handle) = handle_column.as_ref() {
                if let Some(position) =
                    remained.iter().position(|condition| is_handle_eq_correlated(condition, handle))
                {
                    access.push(remained.remove(position));
                    correlated_access_count = 1;
                }
            }
        } else {
            access.truncate(kept);
        }
        tidb_ranger::detacher::DetachRangeResult {
            ranges,
            access_conds: access,
            remained_conds: remained,
            ..Default::default()
        }
    };
    // Go `detachCondAndBuildRangeForPath` fills `ConstCols` for the
    // common-handle path it builds ranges for.
    path.const_cols = if common_index.is_some() {
        (0..common_columns.len())
            .map(|i| detached.column_values.get(i).is_some_and(Option::is_some))
            .collect()
    } else {
        Vec::new()
    };
    path.idx_cols = common_columns;
    mark_const_cols(path, pinned_cols);
    path.ranges = detached.ranges.into();
    path.access_conds = detached.access_conds.into();
    path.eq_cond_count = detached.eq_cond_count;
    path.eq_or_in_cond_count = detached.eq_or_in_count;
    path.is_dnf_cond = detached.is_dnf_cond;
    path.min_access_conds_for_dnf_cond = detached.min_access_conds_for_dnf_cond;
    path.table_filters = detached.remained_conds.into();
    path.correlated_access_count = correlated_access_count;
    path.row_estimate = None;
    Ok(())
}

/// `eq(handle, correlated_col)` in either argument order.
fn is_handle_eq_correlated(condition: &Expression, handle: &Column) -> bool {
    let Expression::ScalarFunction(function) = condition else {
        return false;
    };
    if function.func_name.lowercase() != "eq" {
        return false;
    }
    match function.args.as_slice() {
        [Expression::Column(column), Expression::CorrelatedColumn(_)]
        | [Expression::CorrelatedColumn(_), Expression::Column(column)] => {
            column.unique_id == handle.unique_id
        }
        _ => false,
    }
}

/// Go `pruneEstimateRange` (`core/stats.go:450-469`): each range cut to its
/// first `keep_columns` columns, its exclusivity kept and no union taken, the
/// ranges `detachCondAndBuildRangeForPath` estimates once an appended handle
/// follows the declared index columns.
pub(crate) fn prune_estimate_range(
    ranges: &[tidb_ranger::Range],
    keep_columns: usize,
) -> Result<tidb_ranger::types::Ranges, tidb_codec::CodecError> {
    // Go master 94b834d94b6: truncating a bound widens it to the whole
    // prefix, so a bound that lost values becomes inclusive (otherwise
    // `(10 1, 10 +inf]` would collapse to the empty `(10, 10]`), and ranges
    // that collapse to the same prefix are merged so the prefix rows are not
    // counted once per pruned range.
    let estimate_ranges = ranges
        .iter()
        .map(|range| {
            let width = keep_columns.min(range.low_val.len());
            tidb_ranger::Range {
                low_val: range.low_val[..width].to_vec().into(),
                high_val: range.high_val[..width].to_vec().into(),
                collators: tidb_ranger::types::Collators::from_slice(&range.collators[..width.min(range.collators.len())]),
                low_exclude: range.low_exclude && range.low_val.len() <= keep_columns,
                high_exclude: range.high_exclude && range.high_val.len() <= keep_columns,
            }
        })
        .collect();
    tidb_ranger::ranger::union_ranges(estimate_ranges, false)
}

/// Go `deriveTablePathStats` / `deriveCommonHandleTablePathStats` over the
/// pushed conditions, filling `path` and its `CountAfterAccess` bounds.
pub(crate) fn fill_table_path(
    source: &DataSource,
    path: &mut AccessPath,
    context: &AccessPathDerivationContext<'_>,
) -> Result<(), PlanError> {
    detach_table_path(source, path, &source.pushed_down_conds, context, true)?;
    // Go `deriveTablePathStats` branches on `path.IsCommonHandlePath`.
    let common_index = path.index.clone().filter(|_| path.is_common_handle_path);
    let common_index = common_index.as_ref();
    // Go `deriveTablePathStats` answers one row for a correlated integer
    // handle and returns before `adjustCountAfterAccess`.
    if common_index.is_none() && path.correlated_access_count > 0 {
        path.row_estimate = Some(tidb_stats::RowEstimate::new(1.0, 0.0, 0.0));
        return Ok(());
    }
    let stats = source
        .table_stats
        .as_deref()
        .or_else(|| source.base.base.stats_info());
    let mut count_after_access = stats.map(|stats| stats.row_count());
    // Go `deriveCommonHandleTablePathStats`: with any condition, the PRIMARY
    // index's statistics over the ranges `detachCondAndBuildRangeForPath`
    // built, which also set the path's bounds.
    let common_estimate = match common_index {
        Some(index) if !source.pushed_down_conds.is_empty() && !path.idx_cols.is_empty() => {
            Some(super::index_merge::estimate_index_ranges(
                source,
                index,
                &path.ranges,
                &path.idx_cols,
                context,
            )?)
        }
        _ => None,
    };
    match common_index {
        Some(_) if !path.access_conds.is_empty() => {
            count_after_access = common_estimate.map(|estimate| estimate.est).or(count_after_access);
        }
        None if !source.pushed_down_conds.is_empty() => {
            count_after_access = Some(estimate_int_table_path(source, path, context)?);
        }
        _ => {}
    }
    let mut count_before_split = None;
    if path.correlated_access_count > 0 {
        let first = path.eq_or_in_cond_count;
        let columns = path.idx_cols[first..first + path.correlated_access_count]
            .iter()
            .map(|(column, _)| column.clone())
            .collect::<Vec<_>>();
        count_before_split = count_after_access;
        count_after_access = count_after_access
            .map(|count| correlated_access_count_after_access(source, count, &columns));
    }
    let estimate = common_estimate;
    let mut min_count_after_access = estimate.map_or(0.0, |estimate| estimate.min_est);
    let mut max_count_after_access = estimate.map_or(0.0, |estimate| estimate.max_est);
    if let (Some(before), Some(count)) = (count_before_split, count_after_access) {
        scale_cor_col_count_after_access(
            count,
            &mut min_count_after_access,
            &mut max_count_after_access,
            before,
        );
    }
    if let (Some(count), Some(filtered), Some(table)) = (
        count_after_access.as_mut(),
        source.base.base.stats_info(),
        stats,
    ) {
        if *count + tidb_planner_core_cost::TOLERANCE_FACTOR < filtered.row_count() {
            min_count_after_access = if min_count_after_access > 0.0 {
                min_count_after_access.min(*count)
            } else {
                *count
            };
            *count = (filtered.row_count() / tidb_planner_core_cost::SELECTION_FACTOR)
                .min(table.row_count());
            max_count_after_access = max_count_after_access.max(*count);
        }
    }
    path.row_estimate = count_after_access.map(|count| {
        tidb_stats::RowEstimate::new(count, min_count_after_access, max_count_after_access)
    });
    Ok(())
}

/// Estimate an integer table path from its own typed ranges and the source
/// histogram population. Merge partials must not reuse another path's count.
pub(crate) fn estimate_int_table_path(
    source: &DataSource,
    path: &AccessPath,
    context: &AccessPathDerivationContext<'_>,
) -> Result<f64, PlanError> {
    let Some(stats) = source
        .table_stats
        .as_deref()
        .or_else(|| source.base.base.stats_info())
    else {
        return Ok(path.ranges.len() as f64);
    };
    // Go `deriveTablePathStats`: a path without access conditions reads the
    // whole table, but a partitioned table still asks its handle's statistics.
    let (handle_column, handle_type) = table_path_handle(source);
    let Some(handle_id) = handle_column.as_ref().map(|column| column.id) else {
        return Ok(stats.row_count());
    };
    let partitioned =
        source.table_info.as_ref().is_some_and(|info| info.read().get_partition_info().is_some());
    if path.access_conds.is_empty() && !path.ranges.is_empty() && !partitioned {
        return Ok(stats.row_count());
    }
    source.record_used_item(context.used_stats_recorder, handle_id, false);
    let hist = stats.hist_coll();
    let column = handle_column
        .as_ref()
        .and_then(|column| hist?.histogram_for_estimation(column.unique_id));
    let ranges = path
        .ranges
        .iter()
        .map(|range| {
            tidb_planner_cardinality::row_count_estimator::ColumnRange::new(
                range.low_val[0].clone(),
                range.high_val[0].clone(),
                range.low_exclude,
                range.high_exclude,
            )
        })
        .collect::<Vec<_>>();
    tidb_planner_cardinality::row_count_estimator::get_row_count_by_column_ranges(
        column.as_deref(),
        &ranges,
        handle_type.collation(),
        hist.map_or(stats.row_count() as i64, |hist| hist.realtime_count()),
        hist.map_or(0, |hist| hist.modify_count()),
        true,
        &context.estimator_options,
    )
    .map(|estimate| estimate.est)
    .map_err(|error| {
        PlanError::from(
            tidb_plannererrors::ERR_INTERNAL
                .gen_with_stack_by_args(&[(error.to_string()).into()]),
        )
    })
}
