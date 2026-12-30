// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Logical OR access alternatives from Go `indexmerge_path.go`.
//!
//! Derivation consumes expression, range and statistics inputs only. Physical
//! property convergence and task construction belong to `find_best_task`.

use tidb_model::TableInfoHolder;
use tidb_planner_util::path::{AccessPath, SharedAccessPath};
use super::AccessPathDerivationContext;
use tidb_planner_core_operator_logicalop::DataSource;
use tidb_planner_core_base::PlanError;
use tidb_expr::expression::Expression;

/// Go `isInIndexMergeHints`. Go passes the index's `Name.L` and compares
/// with `strings.EqualFold` against each hint name as written.
pub(crate) fn is_in_index_merge_hints(ds: &DataSource, index_name: &str) -> bool {
    if ds.index_merge_hints.is_empty() {
        return true;
    }
    let index_name = tidb_mysql::to_lowercase(index_name);
    ds.index_merge_hints.iter().any(|hint| {
        hint.index_names.is_empty()
            || hint
                .index_names
                .iter()
                .any(|name| tidb_mysql::equal_fold(&index_name, name))
    })
}

/// Go `isSpecifiedInIndexMergeHints`: the normal-index intersection path only
/// considers indexes named by a USE_INDEX_MERGE hint, even if another merge
/// hint has no explicit index list.
pub(crate) fn is_specified_in_index_merge_hints(ds: &DataSource, index_name: &str) -> bool {
    let index_name = tidb_mysql::to_lowercase(index_name);
    ds.index_merge_hints.iter().any(|hint| {
        !hint.index_names.is_empty()
            && hint
                .index_names
                .iter()
                .any(|name| tidb_mysql::equal_fold(&index_name, name))
    })
}

/// Go's union and intersection generators both walk the ordinary
/// session-filtered `PossibleAccessPaths` list; these are its index paths'
/// `path.Index`, in path order.
pub(crate) fn enumerated_indexes(
    ds: &DataSource,
) -> impl Iterator<Item = &tidb_model::GoShared<tidb_model::IndexInfo>> {
    ds.possible_paths_or_all()
        .into_iter()
        .filter_map(tidb_planner_util::path::AccessPath::index_info)
}

/// Go `estimateCountAfterAccessForIndexMergeOR`: the rows the union of the
/// decided partial paths reads, from the predicates they evaluate before the
/// row-ID probe. With an MV partial the paths unite by
/// `CalcTotalSelectivityForMVIdxPath`.
pub(crate) fn estimate_count_after_access_for_index_merge_or(
    ds: &DataSource,
    decided_partial_paths: &[SharedAccessPath],
    ctx: &AccessPathDerivationContext<'_>,
) -> f64 {
    let rows = || decided_partial_paths.iter().map(|path| path.count_after_access().unwrap_or(0.0));
    let Some(stats) = &ds.table_stats else {
        return rows().sum();
    };
    if decided_partial_paths.iter().any(|path| is_mv_index_path(path)) {
        return stats.row_count() * super::mv_index::calc_total_selectivity_for_mv_idx_path(ds, decided_partial_paths, false);
    }
    let access_conds = decided_partial_paths
        .iter()
        .filter_map(|path| {
            tidb_expr::simple_expr::compose_cnf_condition(
                path.access_conds.iter().chain(&path.index_filters).cloned().collect(),
            )
        })
        .collect();
    match tidb_expr::simple_expr::compose_dnf_condition(access_conds) {
        // The union never reads more than its partial paths do together, but
        // the selectivity of the disjunction may say so.
        Some(access_dnf) => (stats.row_count() * super::ordinary::filter_selectivity(ds, &[access_dnf], ctx))
            .min(sum_row_count_4_index_merge_or(decided_partial_paths)),
        None => rows().sum(),
    }
}

/// Go `sumRowCount4IndexMergeOR`.
fn sum_row_count_4_index_merge_or(partial_paths: &[SharedAccessPath]) -> f64 {
    partial_paths.iter().map(|path| rows_after_index_filters(path)).sum()
}

/// The rows a partial path hands to the table lookup: those left after its
/// index filters, when it has any.
fn rows_after_index_filters(path: &AccessPath) -> f64 {
    if path.index_filters.is_empty() { path.count_after_access() } else { path.count_after_index }.unwrap_or_default()
}

/// Go `isMVIndexPath`.
pub(crate) fn is_mv_index_path(path: &AccessPath) -> bool {
    path.index_info().is_some_and(|index| index.read().mv_index)
}

/// Go `cmpAlternatives`: an alternative that reads only points or nothing
/// comes first, then the one whose largest path reads fewer rows.
pub(crate) fn cmp_alternatives(
    ds: &DataSource,
    left: &[SharedAccessPath],
    right: &[SharedAccessPath],
) -> std::cmp::Ordering {
    let table_info = ds.table_info.as_ref().expect("a data source reads a table");
    let all_point_or_empty_range = |paths: &[SharedAccessPath]| {
        paths.iter().all(|path| {
            path.ranges.is_empty()
                || (path.index_info().is_none_or(|index| index.read().unique) && path.only_point_range(table_info))
        })
    };
    let max_row_count = |paths: &[SharedAccessPath]| {
        paths
            .iter()
            .map(|path| rows_after_index_filters(path))
            .fold(0.0, f64::max)
    };
    all_point_or_empty_range(right)
        .cmp(&all_point_or_empty_range(left))
        .then_with(|| max_row_count(left).total_cmp(&max_row_count(right)))
}

/// Go `detachCondAndBuildRangeForPath`'s `CountAfterAccess`
/// (`core/stats.go:425-447`): the appended handle is trimmed from `IdxCols`
/// and each range pruned to the declared columns before
/// `GetRowCountByIndexRanges`.
pub(super) fn estimate_partial_index_ranges(
    ds: &DataSource,
    path: &AccessPath,
    ctx: &AccessPathDerivationContext<'_>,
) -> Result<f64, PlanError> {
    let index = path.index.as_ref().expect("a partial index path reads its index");
    estimate_index_ranges(ds, index, &path.ranges, &path.idx_cols, ctx)
        .map(|estimate| estimate.est)
}

/// A comparison error of a row estimate, as the planner's internal error.
fn estimate_error(error: impl std::fmt::Display) -> PlanError {
    PlanError::from(tidb_plannererrors::ERR_INTERNAL.gen_with_stack_by_args(&[error.to_string().into()]))
}

/// Go `detachCondAndBuildRangeForPath`'s `GetRowCountByIndexRanges` over
/// `ranges` of `source_index`, whose usable key columns are `columns`.
///
/// Go `detachCondAndBuildRangeForPath`'s estimate (and
/// `buildPrunedRangeAccessPath`'s): the ranges are pruned to the declared
/// index columns when they reach into the appended handle columns, and the
/// handle predicates are then credited by
/// `AdjustRowCountForAppendedHandleColumns` (Go master 12d24af9894).
pub(crate) fn estimate_index_ranges(
    ds: &DataSource,
    source_index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    execution_ranges: &tidb_ranger::types::Ranges,
    columns: &[(tidb_expr::column::Column, i64)],
    ctx: &AccessPathDerivationContext<'_>,
) -> Result<tidb_stats::RowEstimate, PlanError> {
    let declared = source_index.read().columns.len();
    // Go `GetRowCountByIndexRanges` records the index it reads before any
    // fast path (`row_count_index.go:48`).
    ds.record_used_item(ctx.used_stats_recorder, source_index.read().id, true);
    // Go: "Non-unique index paths may append handle columns in
    // `path.IdxCols` for execution ranges. Rebuild estimation ranges with the
    // same column set used in row-count estimation."
    let need_prune_estimate_range = columns.len() > declared
        && execution_ranges
            .iter()
            .any(|range| range.low_val.len() > declared || range.high_val.len() > declared);
    let pruned;
    let ranges = if need_prune_estimate_range {
        pruned = super::ordinary::prune_estimate_range(execution_ranges, declared).map_err(estimate_error)?;
        &pruned
    } else {
        execution_ranges
    };
    let Some(hist) = ds.table_stats.as_deref().and_then(|stats| stats.hist_coll()) else {
        // Go's table always carries a collection; a profile without one
        // keeps the pseudo rate.
        return Ok(tidb_stats::default_row_est(
            tidb_planner_cardinality::pseudo::get_pseudo_row_count_by_index_ranges(
                ranges,
                ds.table_stats
                    .as_deref()
                    .map_or(ranges.len() as f64, |stats| stats.row_count()),
                source_index.read().unique.then_some(source_index.read().columns.len()),
            )
            .map_err(estimate_error)?,
        ));
    };
    let declared_columns = columns
        .iter()
        .take(declared)
        .map(|(column, _)| column.clone())
        .collect::<Vec<_>>();
    let count = tidb_planner_cardinality::selectivity::get_row_count_by_index_ranges(
        hist,
        source_index.read().id,
        ranges,
        &declared_columns,
        &ctx.estimator_options,
        &|column_id| ds.record_used_item(ctx.used_stats_recorder, column_id, false),
    )
    .map_err(estimate_error)?;
    if !need_prune_estimate_range {
        return Ok(count);
    }
    // Go: "The pruned estimate gives the appended handle predicates no
    // credit; damp it with the handle columns' selectivities."
    let idx_cols = columns.iter().map(|(column, _)| column.clone()).collect::<Vec<_>>();
    Ok(tidb_planner_cardinality::selectivity::adjust_row_count_for_appended_handle_columns(
        hist,
        execution_ranges,
        &idx_cols,
        declared,
        count,
        &ctx.estimator_options,
    ))
}

/// Go `pathRangesIncludeAppendedHandle`: whether the ranges of a non-unique
/// index path extend past the declared index columns into the appended
/// handle columns.
pub(crate) fn path_ranges_include_appended_handle(path: &AccessPath) -> bool {
    let Some(index) = path.index.as_ref() else {
        return false;
    };
    let declared = index.read().columns.len();
    if path.idx_cols.len() <= declared {
        return false;
    }
    path.ranges
        .iter()
        .any(|range| range.low_val.len() > declared || range.high_val.len() > declared)
}

/// Go `generateNormalIndexPartialPath4And`.
pub(crate) fn generate_normal_index_partial_path_4_and(
    ds: &DataSource,
    ctx: &AccessPathDerivationContext<'_>,
    used_access: &mut std::collections::HashMap<Vec<u8>, Expression>,
) -> Vec<tidb_planner_util::path::SharedAccessPath> {
    generate_and_index_merge_for_normal_index(ds, ctx, used_access)
        .map(|path| path.partial_index_paths)
        .unwrap_or_default()
}

/// Go `generateANDIndexMerge4NormalIndex`: the hinted intersection over
/// ordinary indexes. Composed with MV partials (`used_access` non-empty), a
/// path whose access conditions an MV partial already covers is skipped and
/// one path suffices.
pub(crate) fn generate_and_index_merge_4_normal_index(
    ds: &DataSource,
    ctx: &AccessPathDerivationContext<'_>,
) -> Result<Option<AccessPath>, PlanError> {
    Ok(generate_and_index_merge_for_normal_index(
        ds,
        ctx,
        &mut std::collections::HashMap::new(),
    ))
}

fn generate_and_index_merge_for_normal_index(
    ds: &DataSource,
    ctx: &AccessPathDerivationContext<'_>,
    used_access: &mut std::collections::HashMap<Vec<u8>, Expression>,
) -> Option<AccessPath> {
    use std::collections::HashSet;
    if ds.is_local_temporary()
        || !ds
            .index_merge_hints
            .iter()
            .any(|hint| !hint.index_names.is_empty())
    {
        return None;
    }
    let composed_with_mv_index = !used_access.is_empty();
    let mut partials = Vec::new();
    let mut final_filters = Vec::new();
    let mut partial_filters = Vec::new();
    let mut covered = HashSet::new();
    for index in enumerated_indexes(ds) {
        if index.read().mv_index
            || index.read().is_columnar_index()
            || !is_specified_in_index_merge_hints(ds, index.read().name.original())
        {
            continue;
        }
        let Some(mut path) = ds.path_by_index_id(index.read().id).cloned() else {
            continue;
        };
        if tidb_ranger::types::has_full_range(&path.ranges, false) {
            continue;
        }
        if composed_with_mv_index {
            // For `(1 member of a) and c = 1 and d = 2` over mv(c, a), idx(c)
            // and idx(c, d), idx(c)'s access is already covered by the MV
            // partial; idx(c, d) adds `d = 2`.
            let access_hashes = path
                .access_conds
                .iter()
                .map(Expression::hash_code_bytes)
                .collect::<Vec<_>>();
            if access_hashes.iter().all(|hash| used_access.contains_key(hash)) {
                continue;
            }
            for (hash, access) in access_hashes.into_iter().zip(&path.access_conds) {
                used_access.entry(hash).or_insert_with(|| access.clone());
            }
        }
        // Go clones ordinary paths and retains only pushable index filters.
        // A prefix recheck can occur in access conditions AND table filters;
        // it must never be marked covered merely by the access condition.
        let mut not_covered = path.table_filters.clone();
        path.index_filters.items_mut().retain(|condition| {
            let pushable =
                ctx.can_exprs_push_down_tikv(std::slice::from_ref(condition));
            if !pushable {
                not_covered.push(condition.clone());
            }
            pushable
        });
        let covered_conditions = path.access_conds.iter().chain(&path.index_filters);
        let not_covered_hashes = not_covered
            .iter()
            .map(Expression::hash_code_bytes)
            .collect::<HashSet<_>>();
        for condition in covered_conditions {
            let hash = condition.hash_code_bytes();
            if !not_covered_hashes.contains(&hash) {
                covered.insert(hash);
            }
            partial_filters.push(condition.clone());
        }
        final_filters.extend(not_covered);
        partials.push(path.into());
    }
    // Even a single normal path can be composed with MV partials.
    if partials.is_empty() || (partials.len() == 1 && !composed_with_mv_index) {
        return None;
    }
    final_filters.retain(|condition| covered.insert(condition.hash_code_bytes()));
    if tidb_expr::expr_util::predicates::maybe_over_optimized_4_plan_cache(
        ctx.plan_cache_marker.is_some(),
        &partial_filters,
    ) {
        final_filters.extend(partial_filters.iter().cloned());
    }
    let count_after_access = ds
        .table_stats
        .as_deref()
        .map_or(0.0, |stats| stats.row_count())
        * super::ordinary::filter_selectivity(ds, &partial_filters, ctx);
    Some(AccessPath {
        partial_index_paths: partials,
        row_estimate: Some(tidb_stats::RowEstimate::new(
            count_after_access,
            count_after_access,
            count_after_access,
        )),
        table_filters: final_filters.into(),
        index_merge_is_intersection: true,
        ..AccessPath::default()
    })
}
