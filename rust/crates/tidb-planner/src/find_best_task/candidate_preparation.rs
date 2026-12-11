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

//! Ordinary candidate admission and skyline comparison before physical allocation.

use super::candidate::CandidateMetrics;
use super::dispatch::{
    index_path_matches_order, match_partial_order_property, table_path_matches_order,
    DispatchContext,
};
use tidb_planner_core_operator_logicalop::{data_source::index_path_is_single_scan, DataSource};
use tidb_planner_property::{PhysicalProperty, TaskType};
use tidb_planner_util::path::AccessPath;

pub(super) struct PreparedOrdinaryPaths<'a> {
    pub paths: Vec<&'a AccessPath>,
    /// Per path, in `paths` order: Go `skylinePruning`'s preferRange inputs,
    /// `(is a preferred range scan, is kept regardless)`.
    pub range_flags: Vec<(bool, bool)>,
    pub idx_missing_stats: bool,
    /// Go `skylinePruning`'s early answer: a path whose ranges are empty is
    /// the only candidate, whatever came before it.
    pub empty_range: bool,
}

/// The ordinary (non-merge) candidates of Go's skyline pruning over the
/// logically derived paths, which `derivePathStatsAndTryHeuristics` has
/// already pruned. `None` means this request does not enumerate ordinary paths:
/// an index-join probe prices only the path its rules choose, and a source that
/// logical derivation never reached (a hand-built planner unit-test source)
/// keeps every path unpruned.
pub(super) fn prepare_ordinary_paths<'a>(
    ds: &DataSource,
    paths: &[&'a AccessPath],
    prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
    table_pseudo: bool,
) -> Option<PreparedOrdinaryPaths<'a>> {
    if prop.index_join_prop.is_some() {
        return None;
    }
    ds.possible_access_paths.as_ref()?;
    let mut candidates = Vec::new();
    for &path in paths {
        if path.store_type != tidb_kv::store_type::StoreType::TiFlash && prop.is_flash_prop() {
            continue;
        }
        // Go: "if we already know the range of the scan is empty, just
        // return a TableDual".
        if path.ranges.is_empty() {
            return Some(PreparedOrdinaryPaths {
                paths: vec![path],
                range_flags: vec![(false, false)],
                idx_missing_stats: false,
                empty_range: true,
            });
        }
        let metrics = match path.index_info() {
            None if !path.is_tiflash_path() => {
                if prop.partial_order_info.is_some() {
                    continue;
                }
                let table = ds.tikv_table_path()?;
                let columns = tidb_planner_util::column_length::Col2Len::from_pairs(
                    table.access_conds.iter().flat_map(|condition| {
                        tidb_expr::simple_expr::extract_columns(condition)
                            .into_iter()
                            .map(|column| (column.unique_id, -1))
                    }),
                );
                table.row_estimate.map(|estimate| CandidateMetrics {
                    access_columns: columns,
                    index_columns: Default::default(),
                    table_path: true,
                    single_scan: true,
                    pseudo: table_pseudo,
                    matches_property: table_path_matches_order(ds, prop, Some(&table.ranges))
                        .matched(),
                    eq_or_in_count: super::candidate::equality_facts(
                        &table.access_conds,
                        table.eq_or_in_cond_count,
                        table.is_dnf_cond,
                        table.min_access_conds_for_dnf_cond,
                    )
                    .0,
                    range_count: table.ranges.len(),
                    count_after_access: estimate.est,
                    count_after_index: 0.0,
                    min_count_after_access: estimate.min_est,
                    max_count_after_access: estimate.max_est,
                    ..Default::default()
                })
            }
            Some(index) => {
                // Go `convertToIndexScan`: a multi-valued index is read only
                // through IndexMerge, so it is no ordinary candidate (and its
                // logical derivation fills no ordinary path).
                if index.read().mv_index {
                    continue;
                }
                let state = ds.path_by_index_id(index.read().id)?;
                let partial = prop
                    .partial_order_info
                    .as_ref()
                    .and_then(|info| match_partial_order_property(ds, index, info));
                if prop.partial_order_info.is_some() && partial.is_none() {
                    continue;
                }
                if ctx.partial_ordered_index_for_topn
                    && partial.is_some()
                    && path.forced
                    && !path.force_no_keep_order
                {
                    ctx.forced_partial_order_paths
                        .insert((std::ptr::from_ref(ds).addr(), index.read().id));
                }
                let single_scan = state.is_single_scan.unwrap_or_else(|| {
                    index_path_is_single_scan(ds, index, ctx.opt_prefix_index_single_scan)
                });
                // Go `skylinePruning` (15c040c615d): a partial index whose
                // `IS NOT NULL` predicate is guaranteed by membership is a
                // covered, single-scan candidate (`getIndexCandidate`'s
                // `readerSchema`), and is kept.
                let reader_schema = ds.not_null_index_schema(state);
                let single_scan = single_scan || reader_schema.is_some();
                if state.access_conds.is_empty()
                    && prop.is_sort_item_empty()
                    && !path.forced
                    && !single_scan
                    && reader_schema.is_none()
                    && partial.is_none()
                {
                    continue;
                }
                super::candidate::get_index_candidate(
                    ds,
                    index,
                    state,
                    single_scan,
                    index_path_matches_order(ds, index, prop, Some(&state.ranges)).matched(),
                )
            }
            None => None,
        };
        let flags = range_scan_flags(ds, path, prop, ctx, metrics.as_ref());
        candidates.push((path, metrics, flags));
    }
    // Go `skylinePruning` reads `GetAllowPreferRangeScan`.
    crate::plan_cost_ver2::record_relevant_opt_var(
        tidb_vardef::tidb_vars::TIDB_OPT_PREFER_RANGE_SCAN,
    );
    let mut skyline = Vec::new();
    let mut idx_missing_stats = false;
    for candidate in candidates {
        let (_, missing, _) = super::candidate::insert_skyline_candidate(
            &mut skyline,
            candidate,
            |candidate| candidate.1.as_ref(),
            table_pseudo,
            prop.expected_cnt,
            ctx.index_join_skyline_threshold,
            ctx.range_max_count,
            ds.table_stats
                .as_ref()
                .map_or(0.0, |stats| stats.row_count()),
        );
        idx_missing_stats |= missing;
    }
    Some(PreparedOrdinaryPaths {
        range_flags: skyline.iter().map(|candidate| candidate.2).collect(),
        paths: skyline.into_iter().map(|candidate| candidate.0).collect(),
        idx_missing_stats,
        empty_range: false,
    })
}

/// Go `skylinePruning`'s per-candidate preferRange inputs: whether the path is
/// a range scan worth preferring (`!isFullRange`, and either an equal/IN
/// predicate, more filtering in the index than against the table, or a single
/// scan that serves the required order) and whether it is kept regardless
/// (forced, global or multi-valued). The same rule the conversion loop applies
/// once a task is built; computing it here lets the filter run before any
/// plan id is drawn, as in Go.
fn range_scan_flags(
    ds: &DataSource,
    path: &AccessPath,
    prop: &PhysicalProperty,
    ctx: &DispatchContext<'_>,
    metrics: Option<&CandidateMetrics>,
) -> (bool, bool) {
    if ds.possible_access_paths.is_none() {
        return (false, false);
    }
    let prefer_merge = !ds.index_merge_hints.is_empty() || ctx.prefer_index_merge_by_fix_control;
    match path.index_info() {
        None if !path.is_tiflash_path() => {
            let Some(table) = ds.tikv_table_path() else {
                return (false, false);
            };
            // A table path is always a single scan; like an index path it is
            // a preferred range scan only when it serves the required order.
            (
                (prop.is_sort_item_empty()
                    || metrics.is_some_and(|metrics| metrics.matches_property))
                    && !tidb_ranger::types::has_full_range(
                        &table.ranges,
                        ds.table_scan_penalty_input().unsigned_int_handle,
                    ),
                path.forced,
            )
        }
        Some(index) => {
            let Some(filled) = ds.path_by_index_id(index.read().id) else {
                return (false, false);
            };
            let single_scan = metrics.is_some_and(|metrics| metrics.single_scan);
            let matches_property = metrics.is_some_and(|metrics| metrics.matches_property);
            // Go `c.eqOrInCount`: the candidate's own count, which a DNF
            // condition derives from its minimum access conditions.
            let (eq_or_in_count, _) = super::candidate::equality_facts(
                &filled.access_conds,
                filled.eq_or_in_cond_count,
                filled.is_dnf_cond,
                filled.min_access_conds_for_dnf_cond,
            );
            let index_filters =
                eq_or_in_count > 0 || filled.table_filters.len() < filled.index_filters.len();
            (
                (prefer_merge
                    || ((single_scan || index_filters)
                        && (prop.is_sort_item_empty() || matches_property)))
                    && !tidb_ranger::types::has_full_range(&filled.ranges, false),
                path.forced || index.read().global || index.read().mv_index,
            )
        }
        None => (false, true),
    }
}

pub(super) enum PreparedMerge<'a> {
    Union(super::index_merge_union::ConvergedUnionPath<'a>),
    IndexMerge(&'a AccessPath),
}

pub(super) struct PreparedDataSourcePaths<'a> {
    pub ordinary: Option<PreparedOrdinaryPaths<'a>>,
    pub merges: Vec<PreparedMerge<'a>>,
    /// Each merge's position in the retained path list, in `merges` order.
    pub merge_positions: Vec<usize>,
}

/// Go `skylinePruning`: every path's candidate before converting any path --
/// a union of alternatives converges (`convergeIndexMergeCandidate`), a
/// finished merge path matches the property (`getIndexMergeCandidate`), and
/// the ordinary paths are pruned against each other.
pub(super) fn prepare_access_paths<'a>(
    ds: &'a DataSource,
    paths: &[&'a AccessPath],
    prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
    table_pseudo: bool,
) -> PreparedDataSourcePaths<'a> {
    let ordinary = prepare_ordinary_paths(ds, paths, prop, ctx, table_pseudo);
    let mut merges = Vec::new();
    let mut merge_positions = Vec::new();
    // Go admits ordered unions only when all converged partials match.
    // Intersection still cannot provide the required order.
    if matches!(prop.task_tp, TaskType::Root | TaskType::CopMultiRead)
        && prop.index_join_prop.is_none()
        && prop.skip_scan_info.is_none()
        && !ordinary.as_ref().is_some_and(|paths| paths.empty_range)
    {
        if let Some(paths) = ds.possible_paths() {
            for (position, path) in paths.into_iter().enumerate() {
                if !path.partial_alternative_index_paths.is_empty() {
                    if let Some(path) = super::index_merge_union::converge_union_index_merge_path(
                        ds, path, prop, ctx,
                    ) {
                        merges.push(PreparedMerge::Union(path));
                        merge_positions.push(position);
                    }
                } else if !path.partial_index_paths.is_empty() {
                    // Go `isMatchPropForIndexMerge` refuses an order to an
                    // intersection; a finished union converges as Go's
                    // `getIndexMergeCandidate` matches it.
                    if !path.index_merge_is_intersection {
                        if let Some(path) =
                            super::index_merge_union::converge_finished_index_merge_path(
                                ds, path, prop,
                            )
                        {
                            merges.push(PreparedMerge::Union(path));
                            merge_positions.push(position);
                        }
                    } else if prop.is_sort_item_empty() {
                        merges.push(PreparedMerge::IndexMerge(path));
                        merge_positions.push(position);
                    }
                }
            }
        }
    }
    let mut ordinary = ordinary;
    // Go `skylinePruning`'s closing preferRange filter: once several
    // candidates include a preferred range scan, only the preferred ones and
    // the paths kept regardless remain. It runs on the candidate list, before
    // any of them is converted into a physical plan.
    if let Some(prepared) = ordinary.as_mut() {
        let prefer_merge =
            !ds.index_merge_hints.is_empty() || ctx.prefer_index_merge_by_fix_control;
        let prefer_range = ctx.prefer_range_scan
            && prop.index_join_prop.is_none()
            && (prefer_merge
                || prepared.idx_missing_stats
                || table_pseudo
                || ds
                    .table_stats
                    .as_ref()
                    .or_else(|| ds.base.base.stats_info())
                    .is_none_or(|stats| stats.row_count() < 1.0));
        let has_range_scan_path = prepared.range_flags.iter().any(|(preferred, _)| *preferred)
            || (prefer_merge && !merges.is_empty());
        // Go logs the fix control only when a candidate has several ranges.
        if prefer_range
            && prepared.paths.len() + merges.len() > 1
            && prepared.paths.iter().any(|path| path.ranges.len() > 1)
        {
            tidb_variable::relevant_opt::record_relevant_opt_fix(tidb_fixcontrol::FIX_52869);
        }
        if prefer_range
            && prepared.paths.len() + merges.len() > 1
            && has_range_scan_path
            && !prepared.empty_range
        {
            let mut keep = prepared
                .range_flags
                .iter()
                .map(|(preferred, kept)| *preferred || *kept);
            prepared.paths.retain(|_| keep.next().unwrap_or(true));
            prepared
                .range_flags
                .retain(|(preferred, kept)| *preferred || *kept);
            if !prefer_merge {
                merges.clear();
                merge_positions.clear();
            }
        }
    }
    PreparedDataSourcePaths {
        ordinary,
        merges,
        merge_positions,
    }
}
