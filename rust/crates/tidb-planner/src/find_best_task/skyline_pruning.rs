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

//! Which access paths of a data source are worth costing for a property:
//! the candidate and skyline-pruning half of Go `find_best_task.go`.

use tidb_model::TableInfoHolder;
use tidb_planner_core_operator_physicalop::enforce::MppWarningSink;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_kv::store_type::StoreType;
use tidb_planner_core_operator_logicalop::DataSource;
use tidb_planner_property::{PartialOrderMatchResult, PhysicalPropMatchResult, PhysicalProperty};
use tidb_planner_util::path::{AccessPath, SharedAccessPath};

use super::candidate::{equality_facts, get_col2_len_from_access_conds, index_metrics, insert_skyline_candidate, CandidateMetrics};
use super::dispatch::{match_partial_order_property, DispatchContext};
use super::match_property::{match_property, OrderMatch};
use crate::access_path::index_merge::{cmp_alternatives, estimate_count_after_access_for_index_merge_or, is_mv_index_path};
use crate::access_path::ordinary::is_full_scan_range;

/// A candidate's path: one of the data source's own, or one made for this
/// property -- a converged index merge, a covered partial index or a pruned
/// range.
pub(super) enum CandidateAccessPath<'a> {
    Borrowed(&'a AccessPath),
    Owned(SharedAccessPath),
}

impl std::ops::Deref for CandidateAccessPath<'_> {
    type Target = AccessPath;

    fn deref(&self) -> &AccessPath {
        match self {
            Self::Borrowed(path) => path,
            Self::Owned(path) => path,
        }
    }
}

/// Go `candidatePath`.
pub(super) struct CandidatePath<'a> {
    pub path: CandidateAccessPath<'a>,
    /// The facts `compareCandidates` reads, derived from `path` once.
    pub metrics: CandidateMetrics,
    /// Go `matchPropResult` and `matchedSortCols`.
    pub match_prop_result: OrderMatch,
    /// Go `matchWithAdvisorySortItems`: an index merge's partial paths were
    /// matched against the advisory sort items.
    pub match_with_advisory_sort_items: bool,
    /// Go `partialPathMatchResults`: one answer per partial path, or none
    /// when a finished index merge does not match.
    pub partial_path_match_results: Vec<OrderMatch>,
    /// Go `partialOrderMatchResult`; `None` when nothing matched.
    pub partial_order_match_result: Option<PartialOrderMatchResult>,
    /// Go `notNullIndexReaderSchema`.
    pub not_null_index_reader_schema: Option<Schema>,
    /// Go `isFullRange`.
    pub is_full_range: bool,
    /// Go `skipScanPrefixColumnCount`; positive for a Skip Scan candidate,
    /// whose `skipScanNDV` is in `metrics`.
    pub skip_scan_prefix_column_count: usize,
    /// Go `skipScanHinted`.
    pub skip_scan_hinted: bool,
}

impl<'a> CandidatePath<'a> {
    /// Go `&candidatePath{path: path}`.
    fn new(path: CandidateAccessPath<'a>) -> Self {
        Self {
            path,
            metrics: CandidateMetrics::default(),
            match_prop_result: OrderMatch::NOT_MATCHED,
            match_with_advisory_sort_items: false,
            partial_path_match_results: Vec::new(),
            partial_order_match_result: None,
            not_null_index_reader_schema: None,
            is_full_range: false,
            skip_scan_prefix_column_count: 0,
            skip_scan_hinted: false,
        }
    }

    /// An index merge's candidate: its partial paths are estimated on their
    /// own, so only its row count and order take part in comparisons.
    fn index_merge(path: CandidateAccessPath<'a>, matched: PhysicalPropMatchResult) -> Self {
        Self {
            metrics: CandidateMetrics {
                partial_paths: true,
                matches_property: matched.matched(),
                count_after_access: path.count_after_access().unwrap_or_default(),
                ..Default::default()
            },
            match_prop_result: OrderMatch { result: matched, ..OrderMatch::NOT_MATCHED },
            ..Self::new(path)
        }
    }
}

/// Go `getTableCandidate`.
fn get_table_candidate<'a>(
    ds: &DataSource,
    path: &'a AccessPath,
    prop: &PhysicalProperty,
    table_pseudo: bool,
) -> CandidatePath<'a> {
    let match_prop_result = match_property(ds, path, prop);
    let estimate = path.row_estimate.unwrap_or_default();
    CandidatePath {
        metrics: CandidateMetrics {
            access_columns: get_col2_len_from_access_conds(path),
            table_path: true,
            single_scan: true,
            tiflash: path.is_tiflash_path(),
            pseudo: table_pseudo,
            matches_property: match_prop_result.matched(),
            eq_or_in_count: equality_facts(
                &path.access_conds,
                path.eq_or_in_cond_count,
                path.is_dnf_cond,
                path.min_access_conds_for_dnf_cond,
            )
            .0,
            range_count: path.ranges.len(),
            count_after_access: estimate.est,
            min_count_after_access: estimate.min_est,
            max_count_after_access: estimate.max_est,
            ..Default::default()
        },
        match_prop_result,
        is_full_range: is_full_scan_range(ds, path),
        ..CandidatePath::new(CandidateAccessPath::Borrowed(path))
    }
}

/// Go `getIndexCandidate`.
fn get_index_candidate<'a>(
    ds: &DataSource,
    path: CandidateAccessPath<'a>,
    prop: &PhysicalProperty,
    reader_schema: Option<Schema>,
    ctx: &DispatchContext<'_>,
) -> CandidatePath<'a> {
    let path = if reader_schema.is_some() {
        // IndexJoin and IndexMerge keep the shared path and its residual filter.
        let mut covered = AccessPath::clone(&path);
        covered.is_single_scan = Some(true);
        covered.table_filters.clear();
        CandidateAccessPath::Owned(covered.into())
    } else {
        path
    };
    let match_prop_result = match_property(ds, &path, prop);
    CandidatePath {
        metrics: index_metrics(ds, &path, match_prop_result.matched()),
        match_prop_result,
        partial_order_match_result: partial_order_match(ds, &path, prop, ctx),
        not_null_index_reader_schema: reader_schema,
        is_full_range: is_full_scan_range(ds, &path),
        ..CandidatePath::new(path)
    }
}

/// How `path` serves the partial order `prop` asks for, when partially
/// ordered indexes may serve a TopN.
fn partial_order_match(
    ds: &DataSource,
    path: &AccessPath,
    prop: &PhysicalProperty,
    ctx: &DispatchContext<'_>,
) -> Option<PartialOrderMatchResult> {
    let info = prop.partial_order_info.as_ref().filter(|_| ctx.sctx.is_partial_ordered_index_for_top_n_enabled())?;
    match_partial_order_property(ds, path.index_info()?, info)
}

/// The property carrying the advisory sort items as its sort items (Go
/// `hintsProp`), when `prop` asks for no order but has some.
fn advisory_prop(prop: &PhysicalProperty) -> Option<PhysicalProperty> {
    (prop.is_sort_item_empty() && !prop.advisory_sort_items.is_empty()).then(|| {
        let mut hints_prop = prop.clone_essential_fields();
        hints_prop.sort_items.clone_from(&prop.advisory_sort_items);
        hints_prop
    })
}

/// `matchProperty` over several paths that must all match.
fn all_match_property(ds: &DataSource, paths: &[SharedAccessPath], prop: &PhysicalProperty) -> Option<Vec<OrderMatch>> {
    paths.iter().map(|path| Some(match_property(ds, path, prop)).filter(OrderMatch::matched)).collect()
}

/// Go `matchPropForIndexMergeAlternatives`: decides, for this property, which
/// alternative each OR branch of a union index merge reads, and builds the
/// concrete merge over them, with `matchProperty`'s answer per partial path,
/// whether those answers are about the advisory sort items, and whether the
/// merge serves the required order.
///
/// - Under a required order, every branch needs an alternative whose paths
///   all match it.
/// - Without one but with advisory sort items, a branch prefers the
///   alternatives that match those, so that a Limit can be pushed down.
/// - Otherwise every alternative qualifies.
///
/// Among the qualifying alternatives of a branch the fewest rows win. With
/// the branches `{pk, index1}` and `{pk, index2}` this may choose `pk` twice,
/// which reads one index only and gives no index merge.
fn match_prop_for_index_merge_alternatives(
    ds: &DataSource,
    path: &AccessPath,
    prop: &PhysicalProperty,
    ctx: &DispatchContext<'_>,
) -> Option<(AccessPath, Vec<OrderMatch>, bool, PhysicalPropMatchResult)> {
    // The index merge reader does not merge an intersection in order, and its
    // merge sort does not support NULLs-high order.
    if path.index_merge_is_intersection || prop.has_nulls_high() || !prop.all_same_order().0 {
        return None;
    }
    let no_sort_item = prop.is_sort_item_empty();
    let hints_prop = advisory_prop(prop);

    // step1: match the property from all the index partial alternative paths.
    let mut determined_index_partial_paths = Vec::with_capacity(path.partial_alternative_index_paths.len());
    let mut partial_path_match_results = Vec::with_capacity(path.partial_alternative_index_paths.len());
    let mut use_mv_index = false;
    let mut used_index = None;
    let mut several_indexes = false;
    for one_or_branch in &path.partial_alternative_index_paths {
        let best_matching = |prop: &PhysicalProperty| {
            one_or_branch
                .iter()
                .filter_map(|alternative| Some((alternative, all_match_property(ds, alternative, prop)?)))
                .min_by(|left, right| cmp_matched_alternatives(ds, left.0, right.0))
        };
        let unordered = || {
            let alternative = one_or_branch.iter().min_by(|left, right| cmp_matched_alternatives(ds, left, right))?;
            Some((alternative, vec![OrderMatch::NOT_MATCHED; alternative.len()]))
        };
        let (alternative, orders) = if no_sort_item {
            hints_prop.as_ref().and_then(best_matching).or_else(unordered)?
        } else {
            best_matching(prop)?
        };
        // Record the chosen index, to avoid reading a single index for all
        // partial paths. A multi-valued index is not affected by that rule.
        let index_id = alternative[0].index_info().map(|index| index.read().id);
        several_indexes |= *used_index.get_or_insert(index_id) != index_id;
        use_mv_index |= is_mv_index_path(&alternative[0]);
        determined_index_partial_paths.extend(alternative.iter().cloned());
        partial_path_match_results.extend(orders);
    }
    // The index merge hints pruned the other paths already, so they lift the
    // single-index limitation.
    if !several_indexes && !use_mv_index && ds.index_merge_hints.is_empty() {
        return None;
    }

    // Some top-level AND filters have already been used to build every chosen
    // partial path: `a = 1 AND (b = 2 OR c = 3)` over the indexes (a,b) and
    // (a,c) needs no global Selection.
    let mut table_filters: Vec<Expression> = path
        .table_filters
        .iter()
        .filter(|filter| !index_merge_top_level_filter_covered(ds, filter, &determined_index_partial_paths, ctx))
        .cloned()
        .collect();
    // Part of the OR condition may not be evaluated by the partial paths; it
    // is a table filter again then.
    if path.keep_index_merge_or_source_filter
        || determined_index_partial_paths.iter().any(|path| path.keep_index_merge_or_source_filter)
    {
        table_filters.extend(path.index_merge_or_source_filter.clone());
    }

    // step2: a new concrete index merge path, and its row count.
    let count_after_access = estimate_count_after_access_for_index_merge_or(
        ds,
        &determined_index_partial_paths,
        &ctx.access_path_derivation_context(),
    );
    let index_merge_path = AccessPath {
        index_merge_access_mv_index: use_mv_index,
        noncacheable_reason: determined_index_partial_paths.iter().find_map(|path| path.noncacheable_reason.clone()),
        partial_index_paths: determined_index_partial_paths,
        table_filters: table_filters.into(),
        row_estimate: Some(tidb_stats::default_row_est(count_after_access)),
        ..AccessPath::default()
    };
    // Without a required order the partial paths were chosen by row count.
    let matched = if no_sort_item { PhysicalPropMatchResult::NotMatched } else { PhysicalPropMatchResult::Matched };
    Some((index_merge_path, partial_path_match_results, hints_prop.is_some(), matched))
}

/// The order of matching alternatives: Go `cmpAlternatives`, then a global
/// index before a local one.
fn cmp_matched_alternatives(
    ds: &DataSource,
    left: &[SharedAccessPath],
    right: &[SharedAccessPath],
) -> std::cmp::Ordering {
    let is_global = |alternative: &[SharedAccessPath]| {
        alternative[0].index_info().is_some_and(|index| index.read().global)
    };
    cmp_alternatives(ds, left, right).then_with(|| is_global(right).cmp(&is_global(left)))
}

/// Go `indexMergeTopLevelFilterCovered`.
fn index_merge_top_level_filter_covered(
    ds: &DataSource,
    filter: &Expression,
    partial_paths: &[SharedAccessPath],
    ctx: &DispatchContext<'_>,
) -> bool {
    !tidb_expr::expr_util::maybe_over_optimized_4_plan_cache(tidb_exprctx::Columns::use_plan_cache(ctx.sctx), std::slice::from_ref(filter))
        && partial_paths.iter().all(|path| index_merge_partial_path_covers_filter(ds, path, filter, ctx))
}

/// Go `indexMergePartialPathCoversFilter`: only a normal index partial path
/// carrying the exact predicate in its access conditions covers it. Filters
/// handled by table or MV paths, or by residual table filters, still need the
/// global Selection.
fn index_merge_partial_path_covers_filter(
    ds: &DataSource,
    partial_path: &AccessPath,
    filter: &Expression,
    ctx: &DispatchContext<'_>,
) -> bool {
    let Some(index) = partial_path.index_info().filter(|index| !index.read().mv_index) else {
        return false;
    };
    let contains = |conditions: &[Expression]| {
        conditions.iter().any(|condition| condition.hash_code_bytes() == filter.hash_code_bytes())
    };
    contains(&partial_path.access_conds)
        && !contains(&partial_path.table_filters)
        && tidb_planner_core_operator_logicalop::data_source::index_covers_condition(
            ds,
            index,
            filter,
            ctx.sctx.opt_prefix_index_single_scan(),
        )
}

/// Go `isMatchPropForIndexMerge`: `matchProperty`'s answer per partial path
/// of a finished index merge, when all of them match.
fn is_match_prop_for_index_merge(ds: &DataSource, path: &AccessPath, prop: &PhysicalProperty) -> Option<Vec<OrderMatch>> {
    if path.index_merge_is_intersection || prop.has_nulls_high() || !prop.all_same_order().0 {
        return None;
    }
    all_match_property(ds, &path.partial_index_paths, prop)
}

/// Go `convergeIndexMergeCandidate`.
fn converge_index_merge_candidate<'a>(
    ds: &DataSource,
    path: &AccessPath,
    prop: &PhysicalProperty,
    ctx: &DispatchContext<'_>,
) -> Option<CandidatePath<'a>> {
    let (possible_path, partial_match_results, match_with_advisory, matched) =
        match_prop_for_index_merge_alternatives(ds, path, prop, ctx)?;
    Some(CandidatePath {
        match_with_advisory_sort_items: match_with_advisory,
        partial_path_match_results: partial_match_results,
        ..CandidatePath::index_merge(CandidateAccessPath::Owned(possible_path.into()), matched)
    })
}

/// Go `getIndexMergeCandidate`.
fn get_index_merge_candidate<'a>(ds: &DataSource, path: &'a AccessPath, prop: &PhysicalProperty) -> CandidatePath<'a> {
    // Without a required order but with advisory sort items, check which
    // partial paths satisfy those, for Limit pushdown. There are no real sort
    // items then, so the merge itself matches nothing.
    let hints_prop = advisory_prop(prop).filter(|_| !path.index_merge_is_intersection);
    let partial_match_results = is_match_prop_for_index_merge(ds, path, hints_prop.as_ref().unwrap_or(prop));
    let matched = if hints_prop.is_none() && partial_match_results.is_some() {
        PhysicalPropMatchResult::Matched
    } else {
        PhysicalPropMatchResult::NotMatched
    };
    CandidatePath {
        match_with_advisory_sort_items: hints_prop.is_some(),
        partial_path_match_results: partial_match_results.unwrap_or_default(),
        ..CandidatePath::index_merge(CandidateAccessPath::Borrowed(path), matched)
    }
}

/// Go `skylinePruning`: the candidates worth costing. A path is pruned only
/// if another is not worse in any factor and better in at least one. A
/// matching path marked by a Skip Scan hint takes precedence over the others.
pub(super) fn skyline_pruning<'a>(
    ds: &DataSource,
    paths: &[&'a AccessPath],
    prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
) -> Vec<CandidatePath<'a>> {
    use super::skip_scan;
    let skip_ndv = if prop.skip_scan_info.is_some() {
        if !skip_scan::skip_scan_skyline_checking(ds, prop, ctx.isolation_read.tikv) {
            skip_scan::warn_skip_scan_before_path_matching(
                ds,
                "the query does not meet the Skip Scan requirements",
                Some(ctx.sctx),
            );
            return Vec::new();
        }
        let ndv = skip_scan::estimate_skip_scan_ndv(ds, &prop.sort_items, ctx.session.group_ndv_skew_ratio);
        if ndv <= 0.0 || ndv.is_nan() {
            skip_scan::warn_skip_scan_before_path_matching(
                ds,
                "statistics for the grouping columns are unavailable",
                Some(ctx.sctx),
            );
            return Vec::new();
        }
        Some(ndv)
    } else {
        None
    };
    let table_rows = ds.table_stats.as_deref().map_or(0.0, |stats| stats.row_count());
    let table_pseudo = ds
        .table_stats
        .as_deref()
        .and_then(tidb_planner_property::stats_info::StatsInfo::hist_coll)
        .is_none_or(|hist| hist.pseudo);
    let mut candidates = Vec::with_capacity(paths.len());
    let mut idx_missing_stats = false;
    // Go `GetAllowPreferRangeScan`: the master switch of index preferencing.
    crate::plan_cost_ver2::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_PREFER_RANGE_SCAN);
    for &path in paths {
        // We should check whether the possible access path is valid first.
        if path.store_type != StoreType::TiFlash && prop.is_flash_prop() {
            continue;
        }
        if skip_ndv.is_some() {
            let (matched, matches_ignoring_order) = skip_scan::matches_skip_scan(ds, path, prop);
            if !matched {
                if path.force_skip_scan && !matches_ignoring_order {
                    MppWarningSink::set_hint_warning(ctx.sctx, 
                        "skip_scan is inapplicable because the index cannot match the skip scan query pattern",
                    );
                }
                continue;
            }
        }
        if !path.partial_alternative_index_paths.is_empty() {
            // An OR index merge: determine every partial path for this property.
            candidates.extend(converge_index_merge_candidate(ds, path, prop, ctx));
            continue;
        }
        if !path.partial_index_paths.is_empty() {
            candidates.push(get_index_merge_candidate(ds, path, prop));
            continue;
        }
        // If we already know the range of the scan is empty, just return a TableDual.
        if path.ranges.is_empty() {
            return vec![CandidatePath::new(CandidateAccessPath::Borrowed(path))];
        }
        let mut current_candidate = if path.is_table_path() {
            if prop.partial_order_info.is_some() {
                // A table path does not serve a partial order yet.
                continue;
            }
            get_table_candidate(ds, path, prop, table_pseudo)
        } else {
            // Check if this path can be used for partial order optimization.
            let wants_partial_order = ctx.sctx.is_partial_ordered_index_for_top_n_enabled() && prop.partial_order_info.is_some();
            if wants_partial_order {
                if partial_order_match(ds, path, prop, ctx).is_none() {
                    continue;
                }
                // A forced index that matches serves the partial order only.
                // `NO_ORDER_INDEX` keeps it an ordinary forced index.
                if path.forced && !path.force_no_keep_order {
                    ctx.force_partial_order(ds, path);
                }
            }
            // An index is considered when it has access conditions, there is
            // an order to match, it is forced, or it covers the columns read.
            let reader_schema = ds.not_null_index_schema(path);
            let keep_index = !path.access_conds.is_empty()
                || !prop.is_sort_item_empty()
                || path.forced
                || path.is_single_scan == Some(true)
                || reader_schema.is_some()
                || wants_partial_order;
            if !keep_index {
                continue;
            }
            get_index_candidate(ds, CandidateAccessPath::Borrowed(path), prop, reader_schema, ctx)
        };
        if skip_ndv.is_some() {
            current_candidate.skip_scan_prefix_column_count = prop.sort_items.len();
            current_candidate.metrics.skip_scan_ndv = skip_ndv;
            if path.force_skip_scan {
                current_candidate.skip_scan_hinted = true;
                return vec![current_candidate];
            }
        }
        idx_missing_stats |= insert_skyline_candidate(
            &mut candidates,
            current_candidate,
            |candidate: &CandidatePath<'_>| &candidate.metrics,
            table_pseudo,
            prop.expected_cnt,
            ctx.sctx.optimizer_fix_control().get_int_with_default(tidb_fixcontrol::FIX_45132, 1000) as f64,
            ctx.sctx.range_max_count(),
            table_rows,
        );
    }

    // Go `rule.ShouldPreferIndexMerge`: a forced index merge is kept.
    let prefer_merge = !ds.index_merge_hints.is_empty() || ctx.sctx.optimizer_fix_control().get_bool_with_default(tidb_fixcontrol::FIX_52869, false);
    let prefer_range =
        ctx.sctx.get_allow_prefer_range_scan() && (prefer_merge || idx_missing_stats || table_pseudo || table_rows < 1.0);
    if prefer_range && candidates.len() > 1 {
        if candidates.iter().any(|candidate| candidate.path.ranges.len() > 1) {
            tidb_variable::relevant_opt::record_relevant_opt_fix(tidb_fixcontrol::FIX_52869, "OFF");
        }
        // TiFlash, forced, multi-valued and global paths are kept. Among the
        // others a range scan removes the full scans.
        let is_kept = |candidate: &CandidatePath<'_>| {
            let path = &candidate.path;
            path.forced
                || path.store_type == StoreType::TiFlash
                || path.index.as_ref().is_some_and(|index| {
                    let index = index.read();
                    index.global || index.mv_index
                })
        };
        // Prefer plans with equal/IN predicates, or with more filtering in
        // the index than against the table.
        let is_range_scan = |candidate: &CandidatePath<'_>| {
            let index_filters = candidate.metrics.eq_or_in_count > 0
                || candidate.path.table_filters.len() < candidate.path.index_filters.len();
            !candidate.is_full_range
                && (prefer_merge
                    || ((candidate.metrics.single_scan || index_filters)
                        && (prop.is_sort_item_empty() || candidate.match_prop_result.matched())))
        };
        if candidates.iter().any(|candidate| !is_kept(candidate) && is_range_scan(candidate)) {
            candidates.retain(|candidate| is_kept(candidate) || is_range_scan(candidate));
        }
    }
    candidates
}

/// Go `getPruningInfo`: the note naming the candidates left when pruning
/// removed any of the data source's paths.
pub(super) fn get_pruning_info(
    ds: &DataSource,
    path_count: usize,
    candidates: &[CandidatePath<'_>],
    prop: &PhysicalProperty,
) -> Option<String> {
    use std::fmt::Write as _;
    // For a TableDual there is nothing to report.
    if candidates.len() == path_count || matches!(candidates, [candidate] if candidate.path.ranges.is_empty()) {
        return None;
    }
    let table_name =
        ds.table_as_name.clone().filter(|name| !name.is_empty()).unwrap_or_else(|| ds.table_name());
    // Go `getSimplePathName`.
    let write_path = |out: &mut String, path: &AccessPath| match path.index_info() {
        Some(index) => out.push_str(index.read().name.original()),
        None => {
            out.push_str(&table_name);
            if path.is_tiflash_path() {
                out.push_str("(tiflash)");
            }
        }
    };
    let mut message = String::with_capacity(128);
    message.push('[');
    for (position, candidate) in candidates.iter().enumerate() {
        if position > 0 {
            message.push(',');
        }
        if candidate.path.partial_index_paths.is_empty() {
            write_path(&mut message, &candidate.path);
            continue;
        }
        message.push_str("IndexMerge{");
        for (position, partial) in candidate.path.partial_index_paths.iter().enumerate() {
            if position > 0 {
                message.push(',');
            }
            write_path(&mut message, partial);
        }
        message.push('}');
    }
    message.push_str("] remain after pruning paths for ");
    message.push_str(&table_name);
    message.push_str(" given Prop{SortItems: [");
    for (position, item) in prop.sort_items.iter().enumerate() {
        if position > 0 {
            message.push(' ');
        }
        // Go's sort item is the DataSource's own column, which carries the
        // original name.
        let mut item = std::borrow::Cow::Borrowed(item);
        if item.col.orig_name.is_empty() {
            let columns = ds.base.base.schema().into_iter().flat_map(|schema| &schema.columns);
            if let Some(column) =
                columns.chain(ds.table_columns.iter()).find(|column| column.unique_id == item.col.unique_id)
            {
                item.to_mut().col.orig_name.clone_from(&column.orig_name);
            }
        }
        let _ = write!(message, "{item}");
    }
    message.push_str("], TaskTp: ");
    message.push_str(prop.task_tp.as_str());
    message.push('}');
    Some(message)
}

/// Go `buildPrunedRangeAccessPath` (Go master 1c0793ea576): a path over the
/// same index whose ranges use only its first `cutoff` index columns, so the
/// dropped IN-lists become filters. `Ok(None)` when the cutoff leaves nothing
/// to prune or the ranges are empty; the error is the ranger's.
/// `unique_point_lookup` says `original` probes single unique keys, whose
/// CountAfterAccess reflects the probe count (at most one row per key,
/// including misses) rather than the matching rows (bb878540a95).
fn build_pruned_range_access_path(
    ds: &DataSource,
    original: &AccessPath,
    cutoff: usize,
    unique_point_lookup: bool,
    ctx: &DispatchContext<'_>,
) -> Result<Option<AccessPath>, String> {
    if cutoff >= original.idx_cols.len() || cutoff < 1 {
        return Ok(None);
    }
    let Some(index) = original.index.clone() else {
        return Ok(None);
    };
    let derivation = ctx.access_path_derivation_context();
    let (columns, lengths): (Vec<_>, Vec<_>) = original.idx_cols[..cutoff].iter().cloned().unzip();
    let detached = derivation
        .detach_index_range(&ds.pushed_down_conds, &columns, &lengths)
        .map_err(|error| error.to_string())?;
    if detached.ranges.is_empty() {
        return Ok(None);
    }
    // The hint and plan-cache state carry over, so the pruned alternative
    // obeys the same constraints as the path it was derived from.
    let mut pruned = original.clone();
    pruned.ranges = detached.ranges.into();
    pruned.access_conds = detached.access_conds.into();
    pruned.eq_cond_count = detached.eq_cond_count;
    pruned.eq_or_in_cond_count = detached.eq_or_in_count;
    pruned.is_dnf_cond = detached.is_dnf_cond;
    pruned.min_access_conds_for_dnf_cond = 0;
    pruned.correlated_access_count = 0;
    pruned.const_cols = (0..original.idx_cols.len())
        .map(|i| detached.column_values.get(i).is_some_and(Option::is_some))
        .collect();
    // Go `splitIndexFilterConditions`: the remaining conditions the index
    // covers are index filters, the rest table filters.
    let (index_filters, table_filters): (Vec<_>, Vec<_>) =
        detached.remained_conds.into_iter().partition(|condition| {
            tidb_planner_core_operator_logicalop::data_source::index_covers_condition(
                ds,
                &index,
                condition,
                derivation.opt_prefix_index_single_scan,
            )
        });
    pruned.index_filters = index_filters.into();
    pruned.table_filters = table_filters.into();
    // As in `detachCondAndBuildRangeForPath`, the estimate reads the index
    // statistics over the ranges projected to the declared index columns.
    let count = crate::access_path::index_merge::estimate_index_ranges(
        ds,
        &index,
        &pruned.ranges,
        &pruned.idx_cols,
        &derivation,
    )
    .map_err(|error| error.to_string())?;
    let filtered_rows = ds.base.base.stats_info().map_or(0.0, |stats| stats.row_count());
    let (count_after_access, filtered_lower_bound) = if unique_point_lookup {
        // A sparse prefix can scan fewer rows than there are probes (where max
        // would inflate the scan cost), while a dense prefix can scan many more
        // (where min would undercount it). Use the prefix estimate directly and
        // cap the post-filter floor so CountAfterIndex cannot exceed
        // CountAfterAccess.
        (count.est, filtered_rows.min(count.est))
    } else {
        // Prefix ranges are a superset of the original ranges, so they cannot
        // return fewer rows. Floor by the original path's CountAfterAccess,
        // which already passed through adjustCountAfterAccess; adjusting again
        // would charge the selection factor penalty twice whenever summed
        // per-range estimates exceed the coarser prefix estimate.
        (count.est.max(original.count_after_access().unwrap_or(0.0)), filtered_rows)
    };
    pruned.row_estimate = Some(tidb_stats::RowEstimate::new(
        count_after_access,
        count.min_est,
        count.max_est.max(count_after_access),
    ));
    pruned.count_after_index = Some(if pruned.index_filters.is_empty() {
        count_after_access
    } else {
        (count_after_access * crate::access_path::ordinary::filter_selectivity(ds, &pruned.index_filters, &derivation))
            .max(filtered_lower_bound)
    });
    Ok(Some(pruned))
}

/// Go `prunedRangeMaxRowsPerSavedSeek`: how many rows a pruned-range
/// alternative may scan, at its upper-bound row estimate, for each seek it
/// saves. The cost model charges a seek as roughly 30 rows
/// (`rangeSeekCostVer2`), so this allows about three times the break-even
/// scan before the alternative is rejected regardless of its estimated cost.
const PRUNED_RANGE_MAX_ROWS_PER_SAVED_SEEK: f64 = 100.0;

/// Go `appendPrunedRangeCandidates`: for each index candidate that survived
/// skyline pruning, alternatives that build ranges on a shorter prefix of its
/// EqOrIn columns, trading seeks for scanned rows. The derived paths go
/// through the same task conversion and cost comparison as every other
/// candidate. Eligibility: a strong equality prefix (EqCondCount > 1) or at
/// least 2 IN-list columns.
pub(super) fn append_pruned_range_candidates(
    ds: &DataSource,
    prop: &PhysicalProperty,
    candidates: &mut Vec<CandidatePath<'_>>,
    ctx: &DispatchContext<'_>,
) {
    // Range pruning applies to ordinary index scans.
    if prop.skip_scan_info.is_some()
        || ds.prefer_store_type & tidb_planner_core_operator_logicalop::data_source::PREFER_TIFLASH != 0
        || ds.sample_info.is_some()
    {
        return;
    }
    for position in 0..candidates.len() {
        let candidate = &candidates[position];
        let path = &*candidate.path;
        let Some(index) = path.index.as_ref() else {
            continue;
        };
        if !path.partial_index_paths.is_empty()
            || path.is_table_path()
            || path.is_dnf_cond
            || index.read().mv_index
            || path.eq_or_in_cond_count <= path.eq_cond_count
            || path.ranges.len() <= 1
        {
            continue;
        }
        // Count actual IN-list columns using ConstCols: a column in the
        // EqOrIn prefix that is not constant is an IN-list column. This
        // handles `a IN (1,2) AND b = 1 AND c IN (1,2)`, where EqCondCount =
        // 0 but b is an equality.
        let in_list_count = (0..path.eq_or_in_cond_count)
            .filter(|&i| path.const_cols.get(i) == Some(&false))
            .count();
        if (path.eq_cond_count <= 1 && in_list_count < 2) || !index_has_analyzed_stats(ds, index) {
            continue;
        }
        // Full-key ranges on a unique index match at most one row each and
        // can become a [Batch]PointGet, so shortening them normally adds scan
        // work for no benefit. Above a positive RangeMaxCount, still consider
        // shorter prefixes in case probing many missing keys costs more than
        // scanning a prefix.
        tidb_variable::relevant_opt::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_RANGE_MAX_COUNT);
        let threshold = usize::try_from(ctx.sctx.range_max_count()).unwrap_or(0);
        if index.read().unique
            && ranges_cover_all_index_columns(path, index)
            && (threshold == 0 || path.ranges.len() <= threshold)
        {
            continue;
        }
        let covered = candidate.not_null_index_reader_schema.is_some();
        let mut derived = Vec::new();
        let unique_point_lookup = super::dispatch::is_point_get_path(path);
        for cutoff in path.eq_cond_count.max(1)..path.eq_or_in_cond_count {
            // The pruned path is only an optional alternative: if building it
            // fails, log it and keep the original path.
            let pruned = match build_pruned_range_access_path(ds, path, cutoff, unique_point_lookup, ctx) {
                Ok(pruned) => pruned,
                Err(error) => {
                    // Go `logSkippedPrunedRangePath`.
                    tracing::debug!(index = %index.read().name.original(), cutoff, %error, "skip pruned-range alternative");
                    continue;
                }
            };
            let Some(mut pruned) = pruned.filter(|pruned| pruned.ranges.len() < path.ranges.len()) else {
                continue;
            };
            // Safeguard: the dropped columns may be selective, and the cost
            // comparison trusts the row estimate. Reject the alternative if,
            // at its upper-bound estimate, it scans too many rows for the
            // seeks it saves.
            let saved_seeks = (path.ranges.len() - pruned.ranges.len()) as f64;
            if pruned.row_estimate.is_some_and(|estimate| {
                estimate.max_est > saved_seeks * PRUNED_RANGE_MAX_ROWS_PER_SAVED_SEEK
            }) {
                continue;
            }
            if covered {
                // The shorter range has a new set of residual filters.
                pruned.is_single_scan = Some(false);
            }
            let reader_schema = ds.not_null_index_schema(&pruned);
            let pruned = get_index_candidate(ds, CandidateAccessPath::Owned(pruned.into()), prop, reader_schema, ctx);
            // Skyline pruning guarantees the original path matches a required
            // partial order, but dropping range columns can break that match.
            if prop.partial_order_info.is_some() && pruned.partial_order_match_result.is_none() {
                continue;
            }
            derived.push(pruned);
        }
        candidates.append(&mut derived);
    }
}

/// Go `rangesCoverAllIndexColumns`: whether every range of `path` fixes all
/// columns of its index.
fn ranges_cover_all_index_columns(
    path: &AccessPath,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
) -> bool {
    let columns = index.read().columns.len();
    path.ranges.iter().all(|range| range.low_val.len() == columns)
}

/// Go `indexHasAnalyzedStats`: the row estimates that decide between the
/// original and the pruned ranges come from the index histogram, and are
/// not reliable enough to trade seeks for scanned rows without it.
fn index_has_analyzed_stats(
    ds: &DataSource,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
) -> bool {
    let Some(table) = ds.statistic_table.as_ref().filter(|table| !table.hist_coll.pseudo) else {
        return false;
    };
    table.hist_coll.get_index(index.read().id).is_some_and(|stats| {
        stats.is_analyzed()
    })
}
