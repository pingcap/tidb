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

//! Physical property convergence and cop-task conversion for ordinary OR
//! alternatives derived by `access_path::index_merge`.

use crate::access_path::index_merge::compare_alternatives;

use tidb_planner_util::path::AccessPath;
use crate::access_path::index_merge::is_mv_alternative;
use crate::find_best_task::dispatch::DispatchContext;
use tidb_planner_core_operator_logicalop::DataSource;
use tidb_planner_core_operator_physicalop::PhysicalPlan;
use tidb_planner_core_base::PlanError;
use tidb_planner_core_operator_physicalop::task::Task;
use tidb_expr::expression::Expression;
use tidb_planner_cardinality::derive_stats::StatsInfoScale;

#[cfg(test)]
/// Go `generateIndexMergePath`'s union candidate for a DataSource whose
/// pushed conditions are exactly one top-level OR. Returns `None` when the
/// form does not apply or any disjunct lacks a range-producing partial.
pub fn build_union_index_merge_task(
    ds: &DataSource,
    ctx: &mut DispatchContext<'_>,
) -> Result<Option<Task>, PlanError> {
    crate::access_path::indexmerge_unfinished_path::generate_or_index_merge(ds, &ctx.access_path_derivation_context())?
        .into_iter()
        .next()
        .map(|path| {
            build_prepared_union_index_merge_task(
                ds,
                &path,
                &tidb_planner_property::PhysicalProperty::default(),
                ctx,
            )
        })
        .transpose()
}

/// Go `matchProperty` over one partial path: `None` when it cannot deliver
/// the order, else the group-by columns of its merge sort (empty when the
/// path is ordered outright).
fn partial_matches_order(
    ds: &DataSource,
    partial: &[tidb_planner_util::path::SharedAccessPath],
    items: &[tidb_planner_property::SortItem],
) -> Option<Vec<usize>> {
    let first = items.first()?;
    if items.iter().any(|item| item.desc != first.desc) {
        return None;
    }
    // Go `matchProperty` reads the partial's plan-time ranges. A partial
    // whose own access conditions are correlated has its ranges rebuilt per
    // outer row (in Go they are full ranges at plan time), so it keeps its
    // order only outright; a correlated condition elsewhere (a table filter,
    // an index filter on top of constant ranges) leaves the range groups
    // valid, as in Go.
    let allow_groups = |access_conds: &[tidb_expr::expression::Expression]| {
        !tidb_expr::expr_util::predicates::contain_correlated_column(access_conds)
    };
    let lead = &partial[0];
    if is_mv_alternative(partial) {
        // Go `isMatchPropForIndexMerge`: every MV partial path must match,
        // its equality on the array value fixing that key position.
        let index = lead.index_info().expect("an MV alternative reads its index");
        return partial
            .iter()
            .all(|path| {
                index_partial_matches_order(ds, index, path, items, false)
                    .is_some()
            })
            .then(Vec::new);
    }
    if lead.is_table_path() {
        // Go `matchProperty` over a table path: the integer handle alone, or
        // a clustered common handle's key columns (its `IdxCols`) after the
        // prefix its ranges pin.
        if ds.handle_is_int {
            return (items.len() == 1
                && ds
                    .handle_cols
                    .first()
                    .is_some_and(|column| column.unique_id == first.col.unique_id))
            .then(Vec::new);
        }
        if !ds.is_common_handle()
            || ds.tikv_table_path().is_some_and(|path| path.force_no_keep_order)
        {
            return None;
        }
        return key_columns_match_order(
            &lead.idx_cols,
            &lead.ranges,
            items,
            allow_groups(&lead.access_conds),
        );
    }
    index_partial_matches_order(
        ds,
        lead.index_info().expect("an index alternative reads its index"),
        lead,
        items,
        allow_groups(&lead.access_conds),
    )
}

/// Go `isMatchProp` over one index partial path: the sort columns follow
/// the key after a prefix every range pins to one value.
fn index_partial_matches_order(
    ds: &DataSource,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    path: &AccessPath,
    items: &[tidb_planner_property::SortItem],
    allow_groups: bool,
) -> Option<Vec<usize>> {
    if ds.path_by_index_id(index.read().id).is_some_and(|path| path.force_no_keep_order) {
        return None;
    }
    // Match the same normalized key layout used by ordinary ranges,
    // including eligible appended handles after fixed declared keys.
    key_columns_match_order(&path.idx_cols, &path.ranges, items, allow_groups)
}

/// Go `isMatchProp` over one partial path's key columns: each sort column
/// is a full-length key column reached after columns every range pins to a
/// single value (Case 2) or to one value per range (Case 3, the group-by
/// columns of a merge sort over the range groups).
fn key_columns_match_order(
    columns: &[(tidb_expr::column::Column, i64)],
    ranges: &[tidb_ranger::types::Range],
    items: &[tidb_planner_property::SortItem],
    allow_groups: bool,
) -> Option<Vec<usize>> {
    key_columns_match_order_with_cols(columns, ranges, items, allow_groups).map(|(groups, _)| groups)
}

/// [`key_columns_match_order`] with Go `matchProperty`'s second answer: the
/// key columns that satisfied the sort items, in sort-item order.
fn key_columns_match_order_with_cols(
    columns: &[(tidb_expr::column::Column, i64)],
    ranges: &[tidb_ranger::types::Range],
    items: &[tidb_planner_property::SortItem],
    allow_groups: bool,
) -> Option<(Vec<usize>, Vec<tidb_expr::column::Column>)> {
    let mut matched_cols = Vec::with_capacity(items.len());
    let mut offset = 0;
    let mut group_by_col_idxs = Vec::new();
    for item in items {
        let mut found = false;
        while let Some((column, length)) = columns.get(offset) {
            let position = offset;
            offset += 1;
            let full_length = *length < 0
                || column
                    .ret_type
                    .as_deref()
                    .is_some_and(|ty| ty.flen() == *length);
            if full_length && super::dispatch::sort_item_matches_index_column(&item.col, column) {
                found = true;
                matched_cols.push(column.clone());
                break;
            }
            let fixed = ranges.first().and_then(|range| range.low_val.get(position));
            if fixed.is_some_and(|value| {
                ranges.iter().all(|range| {
                    range.low_val.get(position) == Some(value)
                        && range.high_val.get(position) == Some(value)
                })
            }) {
                continue;
            }
            let point_per_range = !ranges.is_empty()
                && ranges.iter().all(|range| {
                    range.low_val.len() > position
                        && range.high_val.len() > position
                        && range.low_val[position]
                            .compare(&range.high_val[position], range.collators[position])
                            .is_ok_and(|order| order == std::cmp::Ordering::Equal)
                });
            if !(allow_groups && point_per_range) {
                return None;
            }
            group_by_col_idxs.push(position);
        }
        if !found {
            return None;
        }
    }
    if !group_by_col_idxs.is_empty()
        && super::dispatch::property_range_groups(ranges, &group_by_col_idxs)?.is_empty()
    {
        group_by_col_idxs.clear();
    }
    Some((group_by_col_idxs, matched_cols))
}

/// Go `convertToIndexMergeScan` (dbbbaf900ca): each partial index has its
/// own generated-column IDs, so an ordered partial index scan sorts by the
/// key columns that satisfied its ordering (`matchedSortCols`).
fn partial_index_by_items(
    path: &AccessPath,
    by_items: &[tidb_expression_aggregation::ByItems],
) -> Vec<tidb_expression_aggregation::ByItems> {
    let items: Option<Vec<tidb_planner_property::SortItem>> = by_items
        .iter()
        .map(|item| {
            item.expr.as_column().map(|col| tidb_planner_property::SortItem { col: col.clone(), desc: item.desc })
        })
        .collect();
    let matched = items.and_then(|items| key_columns_match_order_with_cols(&path.idx_cols, &path.ranges, &items, true));
    match matched {
        Some((_, cols)) if cols.len() == by_items.len() => by_items
            .iter()
            .zip(cols)
            .map(|(item, col)| tidb_expression_aggregation::ByItems {
                expr: tidb_expr::expression::Expression::Column(col),
                desc: item.desc,
            })
            .collect(),
        _ => by_items.to_vec(),
    }
}

#[cfg(test)]
pub(super) fn build_prepared_union_index_merge_task(
    ds: &DataSource,
    path: &AccessPath,
    prop: &tidb_planner_property::PhysicalProperty,
    ctx: &DispatchContext<'_>,
) -> Result<Task, PlanError> {
    let Some(path) = converge_union_index_merge_path(ds, path, prop, ctx) else {
        return Ok(Task::invalid_task());
    };
    build_converged_union_index_merge_task(ds, &path, ctx)
}

pub(super) fn converge_union_index_merge_path<'a>(
    ds: &DataSource,
    path: &'a AccessPath,
    prop: &tidb_planner_property::PhysicalProperty,
    ctx: &DispatchContext<'_>,
) -> Option<ConvergedUnionPath<'a>> {
    use tidb_planner_property::PhysicalPropMatchResult;
    let advisory = prop.sort_items.is_empty()
        && !prop.advisory_sort_items.is_empty()
        && prop
            .advisory_sort_items
            .iter()
            .all(|item| item.desc == prop.advisory_sort_items[0].desc);
    let sort_items = if advisory {
        &prop.advisory_sort_items
    } else {
        &prop.sort_items
    };
    let source_filter = path
        .index_merge_or_source_filter
        .as_ref()
        .expect("a union index merge keeps its source OR filter");
    let mut partials = Vec::with_capacity(path.partial_alternative_index_paths.len());
    let mut partial_matches = Vec::with_capacity(path.partial_alternative_index_paths.len());
    let mut partial_groups = Vec::with_capacity(path.partial_alternative_index_paths.len());
    for branch in &path.partial_alternative_index_paths {
        let matched = branch
            .iter()
            .map(Vec::as_slice)
            .filter_map(|partial| {
                partial_matches_order(ds, partial, sort_items).map(|groups| (partial, groups))
            })
            .min_by(|left, right| compare_alternatives(left.0, right.0, true));
        let (partial, result, groups) = if let Some((partial, groups)) = matched {
            let result = if groups.is_empty() {
                PhysicalPropMatchResult::Matched
            } else {
                PhysicalPropMatchResult::MatchedNeedMergeSort
            };
            (partial, result, groups)
        } else {
            if !prop.sort_items.is_empty() {
                return None;
            }
            (
                branch
                    .iter()
                    .map(Vec::as_slice)
                    .min_by(|left, right| compare_alternatives(left, right, true))
                    .expect("prepared branches are nonempty"),
                PhysicalPropMatchResult::NotMatched,
                Vec::new(),
            )
        };
        partials.push(partial);
        partial_matches.push(result);
        partial_groups.push(groups);
    }
    let desc = sort_items.first().is_some_and(|item| item.desc);
    let total_rows = crate::access_path::index_merge::estimate_union_access(
        ds,
        &partials,
        &ctx.access_path_derivation_context(),
    );
    let index_id = |partial: &[tidb_planner_util::path::SharedAccessPath]| partial[0].index_info().map_or(-1, |index| index.read().id);
    if ds.index_merge_hints.is_empty()
        && partials.first().is_some_and(|first| {
            partials
                .iter()
                .all(|partial| index_id(partial) == index_id(first))
        })
    {
        return None;
    }
    let mut table_filters = path
        .table_filters
        .iter()
        .filter(|filter| {
            if tidb_expr::expr_util::maybe_over_optimized_4_plan_cache(
                ctx.use_plan_cache,
                std::slice::from_ref(*filter),
            ) {
                return true;
            }
            !partials.iter().all(|partial| {
                // Go `indexMergePartialPathCoversFilter`: "Be conservative: only
                // remove a filter when a normal index partial path carries the
                // exact predicate in AccessConds. Filters handled by table/MV
                // paths ... still need the global Selection."
                let lead = &partial[0];
                if lead.is_table_path() || is_mv_alternative(partial) {
                    return false;
                }
                let index = lead.index_info().expect("an index alternative reads its index");
                tidb_planner_core_operator_logicalop::data_source::index_covers_condition(
                    ds,
                    index,
                    filter,
                    ctx.opt_prefix_index_single_scan,
                ) && !lead.table_filters.iter().any(|condition| {
                    condition.hash_code_bytes() == filter.hash_code_bytes()
                }) && lead.access_conds.iter().any(|condition| {
                    condition.hash_code_bytes() == filter.hash_code_bytes()
                })
            })
        })
        .cloned()
        .collect::<Vec<_>>();
    if tidb_expr::expr_util::maybe_over_optimized_4_plan_cache(
        ctx.use_plan_cache,
        std::slice::from_ref(source_filter),
    ) || partials
        .iter()
        .flat_map(|partial| partial.iter())
        .any(|path| path.keep_index_merge_or_source_filter)
    {
        table_filters.push(source_filter.clone());
    }
    // Go `useMVIndex`: a chosen MV alternative marks the converged path.
    let access_mv_index = partials.iter().any(|partial| is_mv_alternative(partial));
    Some(ConvergedUnionPath {
        partials,
        partial_matches,
        partial_groups,
        advisory,
        desc,
        total_rows,
        partial_expected_cnt: partial_scan_expected_cnt(prop, &table_filters),
        table_filters,
        expected_cnt: prop.expected_cnt,
        by_items: sort_by_items(ds, &prop.sort_items),
        partial_by_items: sort_by_items(ds, sort_items),
        access_mv_index,
        mv_covered_conds: Vec::new(),
    })
}

/// The reader's sort items, over the data source's own table columns.
fn sort_by_items(
    ds: &DataSource,
    sort_items: &[tidb_planner_property::SortItem],
) -> Vec<tidb_expression_aggregation::ByItems> {
    sort_items
        .iter()
        .map(|item| {
            let column = ds
                .table_columns
                .iter()
                .find(|column| column.unique_id == item.col.unique_id)
                .unwrap_or(&item.col);
            tidb_expression_aggregation::ByItems {
                expr: Expression::Column(column.clone()),
                desc: item.desc,
            }
        })
        .collect()
}

/// Go `getIndexMergeCandidate` over a finished (non-intersection) union
/// path: `isMatchPropForIndexMerge` matches every partial path against the
/// sort items (or, with none, the advisory ones), and Go
/// `convertToIndexMergeScan` refuses a required order a partial cannot
/// deliver. Each partial path is its own converged partial.
pub(super) fn converge_finished_index_merge_path<'a>(
    ds: &DataSource,
    path: &'a AccessPath,
    prop: &tidb_planner_property::PhysicalProperty,
) -> Option<ConvergedUnionPath<'a>> {
    use tidb_planner_property::PhysicalPropMatchResult;
    debug_assert!(!path.index_merge_is_intersection);
    let all_same_order =
        |items: &[tidb_planner_property::SortItem]| items.iter().all(|item| item.desc == items[0].desc);
    let advisory = prop.is_sort_item_empty()
        && !prop.advisory_sort_items.is_empty()
        && all_same_order(&prop.advisory_sort_items);
    let sort_items = if advisory {
        &prop.advisory_sort_items
    } else {
        &prop.sort_items
    };
    let partials: Vec<&[tidb_planner_util::path::SharedAccessPath]> =
        path.partial_index_paths.iter().map(std::slice::from_ref).collect();
    let matched = if sort_items.is_empty() || !all_same_order(sort_items) {
        None
    } else {
        partials
            .iter()
            .map(|partial| partial_matches_order(ds, partial, sort_items))
            .collect::<Option<Vec<_>>>()
    };
    if matched.is_none() && !prop.is_sort_item_empty() {
        return None;
    }
    let (partial_matches, partial_groups) = match matched {
        Some(groups) => groups
            .into_iter()
            .map(|groups| {
                let result = if groups.is_empty() {
                    PhysicalPropMatchResult::Matched
                } else {
                    PhysicalPropMatchResult::MatchedNeedMergeSort
                };
                (result, groups)
            })
            .unzip(),
        None => (vec![PhysicalPropMatchResult::NotMatched; partials.len()], vec![Vec::new(); partials.len()]),
    };
    Some(ConvergedUnionPath {
        partials,
        partial_matches,
        partial_groups,
        advisory,
        desc: sort_items.first().is_some_and(|item| item.desc),
        total_rows: path.count_after_access().unwrap_or(0.0),
        table_filters: path.table_filters.to_vec(),
        expected_cnt: prop.expected_cnt,
        partial_expected_cnt: partial_scan_expected_cnt(prop, &path.table_filters),
        by_items: sort_by_items(ds, &prop.sort_items),
        partial_by_items: sort_by_items(ds, sort_items),
        access_mv_index: path.index_merge_access_mv_index,
        mv_covered_conds: path.index_merge_mv_covered_conds.clone(),
    })
}

impl<'a> ConvergedUnionPath<'a> {
    /// The converged partial accesses, in OR-list order.
    pub(super) fn partials(&self) -> &[&'a [tidb_planner_util::path::SharedAccessPath]] {
        &self.partials
    }
}

pub(super) struct ConvergedUnionPath<'a> {
    partials: Vec<&'a [tidb_planner_util::path::SharedAccessPath]>,
    partial_matches: Vec<tidb_planner_property::PhysicalPropMatchResult>,
    /// Go `GroupByColIdxs` of each partial path, empty when it is ordered
    /// outright or unordered.
    partial_groups: Vec<Vec<usize>>,
    advisory: bool,
    desc: bool,
    total_rows: f64,
    table_filters: Vec<Expression>,
    expected_cnt: f64,
    /// Go `partialScanProp.ExpectedCnt`: the partial scans' expected count.
    partial_expected_cnt: f64,
    /// The reader's order: Go `prop.SortItems`, empty under an advisory
    /// match (`matchPropResult = PropNotMatched`, so `KeepOrder` is false).
    by_items: Vec<tidb_expression_aggregation::ByItems>,
    /// A matched partial's order: Go `convertToIndexMergeScan`'s
    /// `effectiveProp`, the advisory items under an advisory match.
    partial_by_items: Vec<tidb_expression_aggregation::ByItems>,
    /// Go `IndexMergeAccessMVIndex`.
    access_mv_index: bool,
    /// Go `IndexMergeMVCoveredConds`.
    mv_covered_conds: Vec<Expression>,
}

// Go's partial scans and merge table probe scale the original table profile,
// just like ordinary scans. Keeping HistColl is essential: its presence changes
// row-size costing even for pseudo statistics.
pub(super) fn merge_scan_stats(
    ds: &DataSource,
    rows: f64,
    ctx: &DispatchContext<'_>,
) -> tidb_planner_property::stats_info::StatsInfo {
    ds.table_stats
        .as_ref()
        .map(|stats| stats.scale_by_expect_cnt(rows, ctx.skew_ratio))
        .unwrap_or_else(|| tidb_planner_property::stats_info::StatsInfo::new(rows, []))
}

/// Go `convertToIndexMergeScan`'s `partialScanProp` (Go master 507265f23b):
/// an ordered union consumes all its partial scans before its first lookup,
/// so under a limit they expect every row, unless the reader is a cop task
/// without residual table filters, which embeds the parent's limit. The
/// table lookups keep the limit's expected count: they can stop early.
fn partial_scan_expected_cnt(prop: &tidb_planner_property::PhysicalProperty, table_filters: &[Expression]) -> f64 {
    if !prop.is_sort_item_empty()
        && prop.expected_cnt < f64::MAX
        && (prop.task_tp == tidb_planner_property::TaskType::Root || !table_filters.is_empty())
    {
        f64::MAX
    } else {
        prop.expected_cnt
    }
}

pub(super) fn build_converged_union_index_merge_task(
    ds: &DataSource,
    path: &ConvergedUnionPath<'_>,
    ctx: &DispatchContext<'_>,
) -> Result<Task, PlanError> {
    let ConvergedUnionPath {
        partials,
        partial_matches,
        partial_groups,
        advisory,
        desc,
        total_rows,
        table_filters,
        expected_cnt,
        partial_expected_cnt,
        by_items,
        partial_by_items,
        access_mv_index,
        mv_covered_conds,
    } = path;
    let (advisory, desc, mut total_rows) = (*advisory, *desc, *total_rows);
    let datasource_rows = ds.base.base.stats_info().map(|stats| stats.row_count());
    if let Some(rows) = datasource_rows {
        if expected_cnt + tidb_planner_core_cost::TOLERANCE_FACTOR < rows {
            total_rows *= expected_cnt / rows;
        }
    }
    // Expected-count scaling uses the selected partial's retained filters,
    // just as ordinary index scans do.
    let partial_rows = |rows, matched: bool, table: bool, has_filters: bool| {
        let Some(datasource_rows) = datasource_rows else {
            return rows;
        };
        let min_selectivity = ds.access_path_min_selectivity;
        if !table
            && super::dispatch::ignore_index_scan_expected_count(
                ctx.ordering_index_selectivity_threshold,
                min_selectivity,
                has_filters,
            )
        {
            return rows;
        }
        let mut adjusted = super::dispatch::adjust_index_scan_count_by_expected(
            rows,
            *partial_expected_cnt,
            datasource_rows,
            has_filters && !table,
            ctx.ordering_index_selectivity_ratio,
        );
        if table && matched && rows > adjusted {
            // Go `AdjustRowCountForTableScanByLimit`'s ordered branch.
            crate::plan_cost_ver2::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_ORDERING_IDX_SEL_RATIO);
        }
        if table && matched && ctx.ordering_index_selectivity_ratio > 0.0 {
            adjusted += (rows - adjusted).max(0.0) * ctx.ordering_index_selectivity_ratio;
        }
        adjusted
    };
    let mut partial_plans_raw = Vec::with_capacity(partials.len());
    // Go `globalRemainingFilters`: each partial's unpushable conditions, in
    // partial order, ahead of the table scan's own.
    let mut partial_remaining = Vec::new();
    for ((partial, matched), groups) in partials
        .iter()
        .copied()
        .zip(partial_matches)
        .zip(partial_groups)
    {
        let lead = &partial[0];
        if lead.is_table_path() {
            let rows = &lead.count_after_access().unwrap_or(0.0);
            let ranges = &lead.ranges;
            let mut schema_columns = partial_handle_columns(ds, ctx)?;
            // Go `overwritePartialTableScanSchema`: the scan reads its handle
            // columns (`ts.Columns = infoCols`).
            let mut columns = schema_column_infos(ds, &schema_columns);
            // Go `convertToPartialTableScan`: the partition id rides
            // along an ordered partial of a dynamically pruned table.
            if matched.matched() && keeps_phys_tbl_id(ds) {
                super::dispatch::add_extra_phys_tbl_id_column(ctx, &mut columns, &mut schema_columns);
            }
            // Go PhysicalTableScan.TP: IsFullScan holds for no ranges too.
            let unsigned_int_handle = ds.pk_is_handle()
                && crate::access_path::ordinary::table_path_handle(ds).1.is_unsigned();
            let scan_kind = if ranges
                .iter()
                .all(|range| range.is_full_range(unsigned_int_handle))
            {
                tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableScanKind::Full
            } else {
                tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableScanKind::Range
            };
            let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
                ctx.allocator,
                scan_kind.plan_type(),
                ds.base.base.query_block_offset(),
            );
            base.base.set_stats(Some(merge_scan_stats(
                ds,
                partial_rows(
                    *rows,
                    matched.matched(),
                    true,
                    !lead.table_filters.is_empty(),
                ),
                ctx,
            )));
            base.base
                .set_schema(Some(tidb_expr::schema::Schema::new(schema_columns)));
            partial_plans_raw.push(PhysicalPlan::TableScan(
                tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableScan {
                    // Go `UsedStatsInfo = GetUsedStatsInfo(false).GetUsedInfo(id)`.
                    used_stats_info: ctx.used_stats_recorder.and_then(|recorder| recorder.used_info(ds.physical_table_id)),
                    handle_idx: Vec::new(),
                    range_info: String::new(),
                    table: ds.table_info.clone(),
                    columns,
                    is_mpp_or_batch_cop: false,
                    // Go `convertToPartialTableScan`: `ts.ByItems = byItems`
                    // when the order matches.
                    by_items: if matched.matched() { partial_by_items.clone() } else { Vec::new() },
                    group_by_col_idxs: groups.clone(),
                    grouped_ranges: super::dispatch::grouped_ranges(ranges, &groups)
                        .map_err(PlanError::internal)?,
                    base,
                    physical_table_id: ds.physical_table_id,
                    is_partition: ds.partition_def_idx.is_some(),
                    tbl_col_hists: ds.tbl_col_hists.clone(),
                    table_as_name: ds.table_as_name.clone(),
                    dynamic_partition_access: ds.dynamic_partition_access.clone(),
                    tbl_cols: ds.table_columns.clone(),
                    store_type: tidb_kv::store_type::StoreType::TiKv,
                    keep_order: matched.matched(),
                    desc,
                    ranges: ranges.clone(),
                    access_condition: lead.access_conds.clone(),
                    table_scan_penalty: ds.table_scan_penalty_input(),
                    tikv_pushdown: None,
                    db_name: ds.db_name.clone(),
                    table_name: ds.table_name(),
                    handle_cols: super::dispatch::data_source_handle_cols(ds),
                    is_temporary: ds.is_temporary(),
                    prop: None,
                    plan_part_info: None,
                    filter_condition: Default::default(),
                    late_materialization_filter_condition: Vec::new(),
                    late_materialization_selectivity: 0.0,
                    used_columnar_indexes: Vec::new(),
                    resolved_descriptor: Some(
                        tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableDescriptor::new(
                            ds.physical_table_id,
                            !ds.common_handle_cols.is_empty(),
                            scan_kind,
                            tidb_planner_core_operator_logicalop::data_source_paths::TableScanExplainIdSuffix::IncludePlanId,
                        ),
                    ),
                    skip_scan: false,
                    skip_scan_prefix_column_count: 0,
                    skip_scan_hinted: false,
                }),
            ));
            let scan = partial_plans_raw
                .pop()
                .expect("partial scan was just built");
            // Go convertToPartialTableScan removes residuals referring
            // to columns lost when the partial schema becomes handles.
            let filters = lead
                .table_filters
                .iter()
                .filter(|condition| {
                    tidb_expr::simple_expr::extract_columns(condition)
                        .iter()
                        .all(|column| {
                            scan.schema().is_some_and(|schema| {
                                schema
                                    .columns
                                    .iter()
                                    .any(|handle| handle.unique_id == column.unique_id)
                            })
                        })
                })
                .cloned()
                .collect::<Vec<_>>();
            if filters.is_empty() {
                partial_plans_raw.push(scan);
            } else {
                let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
                    ctx.allocator,
                    "Selection",
                    ds.base.base.query_block_offset(),
                );
                base.base.set_schema_shared(scan.schema_shared().cloned());
                let ratio = crate::access_path::ordinary::filter_selectivity(
                    ds,
                    &filters,
                    &ctx.access_path_derivation_context(),
                );
                base.base.set_stats(
                    scan.stats_info()
                        .map(|stats| stats.scale(ratio, ctx.skew_ratio)),
                );
                base.set_children(vec![scan]);
                partial_plans_raw.push(PhysicalPlan::Selection(
                    tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalSelection {
                        base,
                        conditions: filters.into(),
                        from_data_source: true,
                    }),
                ));
            }
        } else if is_mv_alternative(partial) {
            // Go builds one partial scan per path of the MV alternative.
            let index = lead.index_info().expect("an MV alternative reads its index");
            for path in partial {
                let scan_rows = partial_rows(
                    path.count_after_access().unwrap_or(0.0),
                    matched.matched(),
                    false,
                    !path.index_filters.is_empty(),
                );
                partial_remaining.extend(push_index_partial(
                    ds,
                    ctx,
                    index,
                    path,
                    path.count_after_access().unwrap_or(0.0),
                    scan_rows,
                    matched.matched(),
                    desc,
                    &[],
                    partial_by_items,
                    &mut partial_plans_raw,
                )?);
            }
        } else {
            let index = lead.index_info().expect("an index alternative reads its index");
            let rows = &lead.count_after_access().unwrap_or(0.0);
            let scan_rows =
                partial_rows(*rows, matched.matched(), false, !lead.index_filters.is_empty());
            partial_remaining.extend(push_index_partial(
                ds,
                ctx,
                index,
                lead,
                *rows,
                scan_rows,
                matched.matched(),
                desc,
                groups,
                partial_by_items,
                &mut partial_plans_raw,
            )?);
        }
    }

    if can_build_single_mv_index_only_index_merge(ds, *access_mv_index, partials, table_filters, ctx) {
        // Go 44174cf4745: no table scan; table filters (none, by the check)
        // can only be evaluated at root.
        let mut root_task_conds = partial_remaining;
        root_task_conds.extend(table_filters.iter().cloned());
        return Ok(Task::Cop(Box::new(tidb_planner_core_operator_physicalop::task::CopTask {
            phys_plan_part_info: Some(tidb_planner_core_operator_physicalop::PhysPlanPartInfo::from_data_source(ds)),
            table_plan: None,
            idx_merge_part_plans: partial_plans_raw,
            keep_order: !by_items.is_empty(),
            idx_merge_access_mv_index: *access_mv_index,
            idx_merge_mv_covered_conds: mv_covered_conds.clone(),
            idx_merge_order: Some(tidb_planner_core_operator_physicalop::task::IndexMergeOrder {
                advisory,
                partial_matches: partial_matches.clone(),
                by_items: by_items.clone(),
            }),
            stats_context: ctx.task_stats_context(ds, &root_task_conds),
            root_task_conds,
            index_plan_finished: true,
            common_handle_cols: ds.common_handle_cols.clone(),
            ..Default::default()
        })));
    }
    let table_plan = Some({
        let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
            ctx.allocator,
            "TableRowIDScan",
            ds.base.base.query_block_offset(),
        );
        base.base
            .set_stats(Some(merge_scan_stats(ds, total_rows, ctx)));
        base.base.set_schema(Some(tidb_expr::schema::Schema::new(
            ds.base
                .base
                .schema()
                .map(|schema| schema.columns.clone())
                .unwrap_or_default(),
        )));
        Box::new(PhysicalPlan::TableScan(
            tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableScan {
                // Go `BuildIndexMergeTableScan`: `UsedStatsInfo = GetUsedStatsInfo(false).GetUsedInfo(id)`.
                used_stats_info: ctx.used_stats_recorder.and_then(|recorder| recorder.used_info(ds.physical_table_id)),
                handle_idx: Vec::new(),
                range_info: String::new(),
                table: ds.table_info.clone(),
                columns: ds.columns.clone(),
                is_mpp_or_batch_cop: false,
                by_items: Vec::new(),
                group_by_col_idxs: Vec::new(),
                grouped_ranges: Vec::new(),
                base,
                physical_table_id: ds.physical_table_id,
                is_partition: ds.partition_def_idx.is_some(),
                tbl_col_hists: ds.tbl_col_hists.clone(),
                table_as_name: ds.table_as_name.clone(),
                dynamic_partition_access: ds.dynamic_partition_access.clone(),
                tbl_cols: ds.table_columns.clone(),
                store_type: tidb_kv::store_type::StoreType::TiKv,
                keep_order: false,
                desc: false,
                ranges: tidb_ranger::types::Ranges::new().into(),
                access_condition: Default::default(),
                table_scan_penalty: ds.table_scan_penalty_input(),
                tikv_pushdown: None,
                db_name: ds.db_name.clone(),
                table_name: ds.table_name(),
                handle_cols: index_merge_table_scan_handle_cols(ds, ctx),
                is_temporary: ds.is_temporary(),
                prop: None,
                plan_part_info: None,
                filter_condition: Default::default(),
                late_materialization_filter_condition: Vec::new(),
                late_materialization_selectivity: 0.0,
                used_columnar_indexes: Vec::new(),
                resolved_descriptor: Some(tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableDescriptor::new(
                    ds.physical_table_id,
                    !ds.common_handle_cols.is_empty(),
                    tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableScanKind::RowId,
                    tidb_planner_core_operator_logicalop::data_source_paths::TableScanExplainIdSuffix::IncludePlanId,
                )),
                skip_scan: false,
                skip_scan_prefix_column_count: 0,
                skip_scan_hinted: false,
            }),
        ))
    });

    let (pushed_filters, table_remaining) = tidb_planner_core_operator_physicalop::pushdown::split_index_merge_table_filters(
        table_filters.clone(),
        &ctx.expr_pushdown_blacklist,
        &tidb_planner_core_operator_physicalop::enforce::push_down_reporter(ctx.mpp_warning_sink),
    );
    let mut table_plan = table_plan;
    // Go `BuildIndexMergeTableScan`: an ordered merge reads the row handle
    // (and the partition id of a dynamically pruned table) the merge sorts
    // and routes by; any column it appends is projected away above the
    // reader (`NeedExtraProj`). A residual root filter returns before this.
    let extra_columns_added = !by_items.is_empty()
        && table_remaining.is_empty()
        && append_index_merge_scan_columns(ds, ctx, table_plan.as_deref_mut());
    let mut root_task_conds = partial_remaining;
    root_task_conds.extend(table_remaining);
    let mut table_plan = table_plan;
    let index_plan_finished = !pushed_filters.is_empty();
    if !pushed_filters.is_empty() {
        let scan = table_plan.take().expect("union table probe exists");
        let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
            ctx.allocator,
            "Selection",
            ds.base.base.query_block_offset(),
        );
        base.base.set_schema_shared(scan.schema_shared().cloned());
        let selectivity = crate::access_path::ordinary::filter_selectivity(
            ds,
            &pushed_filters,
            &ctx.access_path_derivation_context(),
        );
        base.base.set_stats(
            scan.stats_info()
                .map(|stats| stats.scale(selectivity, ctx.skew_ratio)),
        );
        base.set_children(vec![*scan]);
        table_plan = Some(Box::new(PhysicalPlan::Selection(
            tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalSelection {
                base,
                conditions: pushed_filters.into(),
                from_data_source: true,
            }),
        )));
    }

    Ok(Task::Cop(Box::new(tidb_planner_core_operator_physicalop::task::CopTask {
        phys_plan_part_info: Some(tidb_planner_core_operator_physicalop::PhysPlanPartInfo::from_data_source(ds)),
        table_plan,
        idx_merge_part_plans: partial_plans_raw,
        keep_order: !by_items.is_empty(),
        need_extra_proj: extra_columns_added,
        origin_schema: extra_columns_added
            .then(|| ds.base.base.schema().cloned())
            .flatten(),
        idx_merge_order: Some(tidb_planner_core_operator_physicalop::task::IndexMergeOrder {
            advisory,
            partial_matches: partial_matches.clone(),
            by_items: by_items.clone(),
        }),
        idx_merge_access_mv_index: *access_mv_index,
        idx_merge_mv_covered_conds: mv_covered_conds.clone(),
        stats_context: ctx.task_stats_context(ds, &root_task_conds),
        root_task_conds,
        index_plan_finished,
        common_handle_cols: ds.common_handle_cols.clone(),
        ..Default::default()
    })))
}

/// Go `canBuildSingleMVIndexOnlyIndexMerge`: a union index merge over one
/// multi-valued partial path that covers every predicate and every selected
/// column needs no table side. Limited to a plain EXPLAIN until the executor
/// supports it.
fn can_build_single_mv_index_only_index_merge(
    ds: &DataSource,
    access_mv_index: bool,
    partials: &[&[tidb_planner_util::path::SharedAccessPath]],
    table_filters: &[Expression],
    ctx: &DispatchContext<'_>,
) -> bool {
    if !ctx.in_plain_explain || !access_mv_index {
        return false;
    }
    let [[partial]] = partials else {
        return false;
    };
    let Some(index) = partial.index_info().filter(|index| index.read().mv_index) else {
        return false;
    };
    // Requirement 1: all predicates are covered by the partial index path.
    if !table_filters.is_empty() {
        return false;
    }
    // Requirement 2: selected columns are covered by this partial index path.
    let selected = ds
        .cols_requiring_full_len
        .clone()
        .or_else(|| ds.base.base.schema().map(|schema| schema.columns.clone()))
        .unwrap_or_default();
    selected.iter().all(|column| {
        tidb_planner_core_operator_logicalop::data_source::index_covers_expression_column(ds, index, column, false)
    })
}

/// Go `setIndexMergeTableScanHandleCols`: the data source's handle columns,
/// or, once column pruning dropped them, the primary key's (Go
/// `UnMutableHandleCols`), else a fresh `_tidb_rowid`
/// (`NewExtraHandleSchemaCol`); a cluster table without a handle has none.
pub(super) fn index_merge_table_scan_handle_cols(
    ds: &DataSource,
    ctx: &DispatchContext<'_>,
) -> Option<tidb_planner_util::handle_cols::HandleCols> {
    if let Some(handle_cols) = super::dispatch::data_source_handle_cols(ds) {
        return Some(handle_cols);
    }
    let table_info = ds.table_info.as_ref()?.read().clone();
    let by_id = |id: i64| ds.table_columns.iter().find(|column| column.id == id).cloned();
    if table_info.pk_is_handle {
        let pk = table_info.get_pk_col_info()?;
        let id = pk.read().id;
        return Some(tidb_planner_util::handle_cols::HandleCols::Int(tidb_planner_util::handle_cols::IntHandleCols {
            col: by_id(id)?,
        }));
    }
    if table_info.is_common_handle {
        let primary = table_info.indices.iter_deref().find(|index| index.read().primary)?;
        let columns = primary
            .read()
            .columns
            .iter_deref()
            .map(|index_column| {
                let offset = usize::try_from(index_column.read().offset).ok()?;
                let id = table_info.columns.get(offset)?.read().id;
                by_id(id)
            })
            .collect::<Option<Vec<_>>>()?;
        return super::dispatch::common_handle_cols(ds, columns);
    }
    if ds.is_cluster_table {
        return None;
    }
    let mut extra = tidb_expr::column::Column::new(
        ctx.column_ids.map(|ids| ids.alloc()).unwrap_or_default(),
        tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong)
            .with_flags(tidb_datatype::FieldTypeFlags::NOT_NULL | tidb_datatype::FieldTypeFlags::PRI_KEY),
    );
    extra.id = tidb_planner_core_operator_logicalop::data_source::EXTRA_HANDLE_ID;
    extra.orig_name = tidb_ast::Name::new_static("_tidb_rowid");
    Some(tidb_planner_util::handle_cols::HandleCols::Int(tidb_planner_util::handle_cols::IntHandleCols { col: extra }))
}

/// The column infos of `columns`: the table's own, `_tidb_rowid`'s
/// (`NewExtraHandleColInfo`) or `_tidb_tid`'s (`NewExtraPhysTblIDColInfo`).
fn schema_column_infos(
    ds: &DataSource,
    columns: &[tidb_expr::column::Column],
) -> Vec<tidb_model::GoShared<tidb_model::ColumnInfo>> {
    columns
        .iter()
        .filter_map(|column| match column.id {
            tidb_planner_core_operator_logicalop::data_source::EXTRA_HANDLE_ID => {
                Some(tidb_model::GoShared::new(tidb_model::ColumnInfo::new_extra_handle_col_info()))
            }
            tidb_model::column::EXTRA_PHYS_TBL_ID => {
                Some(tidb_model::GoShared::new(tidb_model::ColumnInfo::new_extra_phys_tbl_id_col_info()))
            }
            id => ds
                .table_info
                .as_ref()
                .and_then(|table| table.read().columns.iter_deref().find(|info| info.read().id == id))
                .map(|info| tidb_model::GoShared::new(info.read().clone())),
        })
        .collect()
}

/// Go `BuildIndexMergeTableScan`'s ordered-scan columns: the handle the merge
/// orders by (absent from the schema when column pruning dropped it) and the
/// partition id. Reports whether any column was added.
fn append_index_merge_scan_columns(
    ds: &DataSource,
    ctx: &DispatchContext<'_>,
    scan: Option<&mut PhysicalPlan>,
) -> bool {
    let Some(scan) = scan else {
        return false;
    };
    let Some(shared) = scan.base_mut().base.schema_shared() else {
        return false;
    };
    let mut schema = shared.as_ref().clone();
    let original_len = schema.columns.len();
    let mut added = false;
    let contains = |schema: &tidb_expr::schema::Schema, column: &tidb_expr::column::Column| {
        schema
            .columns
            .iter()
            .any(|existing| existing.unique_id == column.unique_id)
    };
    // Go reads the handle from the table (`ts.Table`) and its columns from
    // `ts.TblCols`, never from the data source's pruned handle columns.
    let table_info = ds.table_info.as_ref().map(|table| table.read());
    if let Some(table_info) = table_info.as_ref().filter(|table| table.pk_is_handle) {
        // Go `expression.ColInfo2Col(ts.TblCols, ts.Table.GetPkColInfo())`.
        let pk_id = table_info.get_pk_col_info().map(|pk| pk.read().id);
        if let Some(pk) = ds.table_columns.iter().find(|column| Some(column.id) == pk_id) {
            if !contains(&schema, pk) {
                schema.columns.push(pk.clone());
                added = true;
            }
        }
    } else if let Some(table_info) = table_info.as_ref().filter(|table| table.is_common_handle) {
        // Go `ts.TblCols[idxCol.Offset]` over `ts.Table.GetPrimaryKey()`.
        if let Some(primary) = table_info.get_primary_key() {
            for index_column in primary.read().columns.iter_deref() {
                let column = usize::try_from(index_column.read().offset)
                    .ok()
                    .and_then(|offset| ds.table_columns.get(offset));
                if let Some(column) = column {
                    if !contains(&schema, column) {
                        schema.columns.push(column.clone());
                        added = true;
                    }
                }
            }
        }
    } else if let Some(handle) = match &*scan {
        // Go `ts.HandleCols != nil && !ts.Schema().Contains(ts.HandleCols.GetCol(0))`.
        tidb_planner_core_operator_physicalop::PhysicalPlan::TableScan(ts) => {
            ts.handle_cols.as_ref().map(|handle_cols| handle_cols.get_col(0).clone())
        }
        _ => None,
    } {
        if !contains(&schema, &handle) {
            schema.columns.push(handle);
            added = true;
        }
    }
    // Go appends each added column's info to `ts.Columns` (the table
    // column, `NewExtraHandleColInfo`), then `AddExtraPhysTblIDColumn`'s.
    if let tidb_planner_core_operator_physicalop::PhysicalPlan::TableScan(ts) = &mut *scan {
        for column in &schema.columns[original_len..] {
            let info = match column.id {
                tidb_planner_core_operator_logicalop::data_source::EXTRA_HANDLE_ID => {
                    tidb_model::ColumnInfo::new_extra_handle_col_info()
                }
                id => match ds
                    .table_info
                    .as_ref()
                    .and_then(|table| table.read().columns.iter_deref().find(|info| info.read().id == id))
                {
                    Some(info) => info.read().clone(),
                    None => continue,
                },
            };
            ts.columns.push(tidb_model::GoShared::new(info));
        }
        if keeps_phys_tbl_id(ds) {
            added |= super::dispatch::add_extra_phys_tbl_id_column(ctx, &mut ts.columns, &mut schema.columns);
        }
    }
    scan.base_mut().base.set_schema(Some(schema));
    added
}

/// Go `GetOriginalPhysicalIndexScan`'s `Columns: sliceutil.DeepClone(ds.Columns)`.
pub(super) fn data_source_column_infos(ds: &DataSource) -> Vec<tidb_model::GoShared<tidb_model::ColumnInfo>> {
    ds.columns.iter().map(|column| tidb_model::GoShared::new(column.read().clone())).collect()
}

/// Go `ts.Table.GetPartitionInfo() != nil && UseDynamicPartitionPrune()`.
fn keeps_phys_tbl_id(ds: &DataSource) -> bool {
    !ds.partition_definition_ids().is_empty() && ds.dynamic_partition_access.is_some()
}

/// Go `ConvertToPartialIndexScan`, one index partial of an index merge: its IndexRangeScan, under a Selection for
/// its index filters or a global index's partition filter.
#[allow(clippy::too_many_arguments)]
pub(super) fn push_index_partial(
    ds: &DataSource,
    ctx: &DispatchContext<'_>,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    path: &AccessPath,
    rows: f64,
    scan_rows: f64,
    matched: bool,
    desc: bool,
    group_by_col_idxs: &[usize],
    by_items: &[tidb_expression_aggregation::ByItems],
    partial_plans_raw: &mut Vec<PhysicalPlan>,
) -> Result<Vec<tidb_expr::expression::Expression>, PlanError> {
    let ranges = &path.ranges;
    let source_index = index;
    let mut schema_columns = partial_index_schema(ds, path, ctx)?;
    // Go `ConvertToPartialIndexScan`: an ordered partial of a dynamically
    // pruned partitioned table also reads each entry's partition id, unless
    // a global index already carries it.
    let mut columns = data_source_column_infos(ds);
    if matched && keeps_phys_tbl_id(ds) && !source_index.read().global {
        super::dispatch::add_extra_phys_tbl_id_column(ctx, &mut columns, &mut schema_columns);
    }
    // Go GetScanRowSize prices the physical index schema once.
    let cost_columns = schema_columns.clone();
    let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
        ctx.allocator,
        "IndexRangeScan",
        ds.base.base.query_block_offset(),
    );
    base.base.set_stats(Some(merge_scan_stats(ds, scan_rows, ctx)));
    // Go `is.SetNoncacheableReason(path.NoncacheableReason)`.
    if let Some(reason) = &path.noncacheable_reason {
        base.base.set_noncacheable_reason(reason.clone());
    }
    base.base
        .set_schema(Some(tidb_expr::schema::Schema::new(schema_columns)));
    partial_plans_raw.push(PhysicalPlan::IndexScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalIndexScan {
        // Go `UsedStatsInfo = GetUsedStatsInfo(false).GetUsedInfo(id)`.
        used_stats_info: ctx.used_stats_recorder.and_then(|recorder| recorder.used_info(ds.physical_table_id)),
        range_info: String::new(),
        table: ds.table_info.clone(),
        index: Some(source_index.clone()),
        columns,
        need_common_handle: ds.is_common_handle(),
        // Go `ConvertToPartialIndexScan`: "Add sort items for index scan for
        // merge-sort operation between partitions or range groups."
        by_items: if matched { partial_index_by_items(path, by_items) } else { Vec::new() },
        group_by_col_idxs: group_by_col_idxs.to_vec(),
        grouped_ranges: super::dispatch::grouped_ranges(ranges, group_by_col_idxs)
            .map_err(PlanError::internal)?,
        base,
        physical_table_id: ds.physical_table_id,
        is_partition: ds.partition_def_idx.is_some(),
        tbl_col_hists: ds.tbl_col_hists.clone(),
        table_as_name: ds.table_as_name.clone(),
        dynamic_partition_access: ds.dynamic_partition_access.clone(),
        cost_columns,
        data_source_schema: ds.base.base.schema().cloned().map(Box::new),
        index_id: source_index.read().id,
        index_name: source_index.read().name.original().to_owned(),
        keep_order: matched,
        desc,
        ranges: ranges.clone(),
        access_condition: path.access_conds.clone(),
        idx_cols: path.idx_cols.iter().map(|(column, _)| column.clone()).collect(),
        idx_col_lens: path.idx_cols.iter().map(|(_, length)| *length).collect(),
        covering_ranges: Vec::new(),
        tikv_pushdown: None,
        db_name: ds.db_name.clone(),
        is_temporary: ds.is_temporary(),
        // Go's partial scan keeps the data source's required property (the
        // default one for an unordered read) and the integer handle column.
        prop: Some(Box::new(tidb_planner_property::PhysicalProperty::default())),
        pk_is_handle_col: ds.pk_is_handle().then(|| ds.handle_cols.first().cloned()).flatten(),
        skip_scan: false,
        skip_scan_prefix_column_count: 0,
        skip_scan_hinted: false,
    })));
    let global_partition_filter = super::dispatch::add_selection_condition_for_global_index(
        ctx.allocator,
        ds,
        source_index,
        partial_plans_raw.last().and_then(PhysicalPlan::schema),
    );
    // Go `ConvertToPartialIndexScan`: only the conditions TiKV can evaluate
    // stay on the partial (`extractFiltersForIndexMerge`); the Selection is
    // built even when none can, and the rest return to the root task.
    let mut remaining = Vec::new();
    if !path.index_filters.is_empty() || global_partition_filter.is_some() {
        let (pushed, rest) = tidb_planner_core_operator_physicalop::pushdown::extract_filters_for_index_merge(
            path
                .index_filters
                .iter()
                .cloned()
                .chain(global_partition_filter)
                .collect(),
            &ctx.expr_pushdown_blacklist,
            &tidb_planner_core_operator_physicalop::enforce::push_down_reporter(ctx.mpp_warning_sink),
        );
        remaining = rest;
        let scan = partial_plans_raw
            .pop()
            .expect("partial scan was just built");
        let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
            ctx.allocator,
            "Selection",
            ds.base.base.query_block_offset(),
        );
        base.base.set_schema_shared(scan.schema_shared().cloned());
        let ratio = if rows > 0.0 {
            path.count_after_index.unwrap_or(rows) / rows
        } else {
            0.0
        };
        base.base.set_stats(
            scan.stats_info()
                .map(|stats| stats.scale(ratio, ctx.skew_ratio)),
        );
        base.set_children(vec![scan]);
        partial_plans_raw.push(PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalSelection {
            base,
            conditions: pushed.into(),
            from_data_source: true,
        })));
    }
    Ok(remaining)
}


/// Go `ConvertToPartialIndexScan`'s `InitSchema` over a merge partial's
/// path: always a double read.
fn partial_index_schema(
    ds: &DataSource,
    path: &AccessPath,
    ctx: &DispatchContext<'_>,
) -> Result<Vec<tidb_expr::column::Column>, PlanError> {
    let index = path.index_info().expect("an index merge partial reads an index");
    index_scan_schema(ds, index, path, ctx, true, None)
}

/// Go `PhysicalIndexScan.InitSchema(append(path.FullIdxCols,
/// ds.CommonHandleCols...), isDoubleRead)`: the path's `IdxCols`, then each
/// remaining index column from `FullIdxCols` or, pruned, a fresh column of
/// the table's; a common handle's columns; else the data source's integer
/// handle; a double read's or global index's `_tidb_rowid` when no handle was
/// set; a global index's partition id; and the data source's partition id.
pub(super) fn index_scan_schema(
    ds: &DataSource,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    path: &AccessPath,
    ctx: &DispatchContext<'_>,
    is_double_read: bool,
    data_source_schema: Option<&tidb_expr::schema::Schema>,
) -> Result<Vec<tidb_expr::column::Column>, PlanError> {
    let table = ds
        .table_info
        .as_ref()
        .ok_or_else(|| PlanError::internal("index scan schema requires the table"))?
        .read();
    let idx_expr_cols: Vec<Option<tidb_expr::column::Column>> = path
        .full_idx_cols
        .iter()
        .flatten()
        .map(|column| column.as_ref().map(|(column, _)| column.clone()))
        .chain(ds.common_handle_cols.iter().cloned().map(Some))
        .collect();
    let idx_cols: Vec<tidb_expr::column::Column> = path.idx_cols.iter().map(|(column, _)| column.clone()).collect();
    tidb_planner_core_operator_physicalop::PhysicalIndexScan::init_schema_columns(
        &idx_cols,
        &index.read(),
        &table,
        &ds.columns,
        // Go `is.DataSourceSchema`, a partial index's narrower reader
        // schema when one covers the path (15c040c615d).
        data_source_schema.or(ds.base.base.schema()),
        &idx_expr_cols,
        is_double_read,
        &|| {
            ctx.column_ids
                .map(|ids| ids.alloc())
                .ok_or_else(|| PlanError::internal("index scan schema requires the statement column allocator"))
        },
    )
}

/// Go `PhysicalIndexScan.InitSchema` and `overwritePartialTableScanSchema`:
/// a partial access must return a handle even after logical column pruning.
fn partial_handle_columns(
    ds: &DataSource,
    ctx: &DispatchContext<'_>,
) -> Result<Vec<tidb_expr::column::Column>, PlanError> {
    if !ds.handle_cols.is_empty() {
        return Ok(ds.handle_cols.clone());
    }
    if !ds.common_handle_cols.is_empty() {
        return Ok(ds.common_handle_cols.clone());
    }
    if ds.pk_is_handle() {
        if let Some(column) = ds.table_columns.iter().find(|column| {
            column
                .ret_type
                .as_deref()
                .is_some_and(|ty| ty.has_flag(tidb_datatype::FieldTypeFlags::PRI_KEY))
        }) {
            return Ok(vec![column.clone()]);
        }
        return Err(PlanError::internal(
            "index merge has no primary handle column",
        ));
    }
    Ok(vec![extra_column(
        ctx,
        tidb_model::column::EXTRA_HANDLE_ID,
        tidb_model::column::EXTRA_HANDLE_NAME,
    )?])
}

fn extra_column(
    ctx: &DispatchContext<'_>,
    id: i64,
    name: &str,
) -> Result<tidb_expr::column::Column, PlanError> {
    let ids = ctx.column_ids.ok_or_else(|| {
        PlanError::internal("index scan schema requires the statement column allocator")
    })?;
    let mut column = tidb_expr::column::Column::new(
        ids.alloc(),
        tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
    );
    column.id = id;
    column.orig_name = tidb_ast::Name::new(name);
    Ok(column)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access_path::index_merge::{is_in_index_merge_hints, is_specified_in_index_merge_hints};
    use crate::access_path::indexmerge_unfinished_path::generate_or_index_merge;

    #[test]
    fn named_intersection_hint_does_not_make_other_merge_hints_wildcards() {
        use tidb_planner_core_operator_logicalop::data_source::DataSourceIndexMergeHint;

        let ds = DataSource {
            index_merge_hints: vec![
                DataSourceIndexMergeHint::default(),
                DataSourceIndexMergeHint {
                    index_names: vec!["idx_a".into()],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        assert!(is_in_index_merge_hints(&ds, "idx_b"));
        assert!(is_specified_in_index_merge_hints(&ds, "IDX_A"));
        assert!(!is_specified_in_index_merge_hints(&ds, "idx_b"));
    }

    /// Go `isInIndexMergeHints`/`isSpecifiedInIndexMergeHints` compare the
    /// index's `Name.L` with each hint name by `strings.EqualFold`: `SIDX`
    /// names `ſidx` (the long s folds with `s`), `ÉX` names `éx`, and `İDX`
    /// names nothing, since `İ` folds only with itself and `Name.L` of `İdx`
    /// is `idx`.
    #[test]
    fn index_merge_hint_names_compare_by_equal_fold() {
        use tidb_planner_core_operator_logicalop::data_source::DataSourceIndexMergeHint;

        let hinted = |name: &str| DataSource {
            index_merge_hints: vec![DataSourceIndexMergeHint {
                index_names: vec![name.into()],
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(is_in_index_merge_hints(&hinted("SIDX"), "ſidx"));
        assert!(is_specified_in_index_merge_hints(&hinted("SIDX"), "ſidx"));
        assert!(is_specified_in_index_merge_hints(&hinted("ÉX"), "éx"));
        assert!(!is_in_index_merge_hints(&hinted("İDX"), "İdx"));
        assert!(!is_specified_in_index_merge_hints(&hinted("İDX"), "İdx"));
    }

    /// Go PhysicalIndexScan.InitSchema, reached by the union candidates in
    /// TestIndexMergePathGeneration: pruning cannot change physical key layout.

    /// Go `fillIndexPath`'s `IdxCols` and `FullIdxCols` over the data source.
    fn filled_index_path(ds: &DataSource, index: &tidb_model::GoShared<tidb_model::IndexInfo>) -> AccessPath {
        let idx_cols = ds.index_range_columns(index);
        let mut full_idx_cols = ds.index_info_2_full_cols(index);
        full_idx_cols.extend(idx_cols.iter().skip(index.read().columns.len()).cloned().map(Some));
        AccessPath { index: Some(index.clone()), idx_cols, full_idx_cols: Some(full_idx_cols), ..Default::default() }
    }

    #[test]
    fn index_merge_restores_index_columns_and_handle_suffix() {
        use tidb_planner_core_operator_logicalop::{BaseLogicalPlan};
        use tidb_datatype::{Datum, FieldType, FieldTypeCode};
        use tidb_expr::column::Column;
        use tidb_expr::constant::Constant;
        use tidb_expr::schema::Schema;

        let ty = FieldType::new(FieldTypeCode::LongLong);
        let column = |id| {
            let mut col = Column::new(id + 100, ty.clone());
            col.id = id;
            col
        };
        let a = column(1);
        let b = column(2);
        let mut base = BaseLogicalPlan::with_id(1, "DataSource", 0);
        base.base.set_schema(Some(Schema::new(vec![a.clone()])));
        let eq = |value| {
            tidb_expr::new_function_base(
                &tidb_exprctx::NoColumns,
                "eq",
                ty.clone(),
                vec![
                    Expression::Column(a.clone()),
                    Expression::Constant(Constant::new(Datum::Int(value), ty.clone())),
                ],
            ).unwrap()
        };
        let ds = DataSource {
            table_info: Some(tidb_model::GoShared::new(tidb_model::TableInfo { is_common_handle: true, indices: tidb_model::GoSharedPointerSlice::from_handles((vec![tidb_model::GoShared::new(tidb_model::IndexInfo {
                id: 7,
                global: true,
                columns: vec![
                    tidb_model::IndexColumn {
                        name: tidb_ast::CiString::new("a"),
                        offset: 0,
                        length: -1,
                        ..tidb_model::IndexColumn::default()
                    },
                    tidb_model::IndexColumn {
                        name: tidb_ast::CiString::new("b"),
                        offset: 1,
                        length: -1,
                        ..tidb_model::IndexColumn::default()
                    },
                ].into(),
                ..tidb_model::IndexInfo::default()
            })]).into_iter().map(Some).collect()),
            // Go `Table.Columns`, which `InitSchema` reads a pruned index
            // column's ID and type from.
            columns: tidb_model::GoSharedPointerSlice::from_handles(
                [(1, "a"), (2, "b")]
                    .into_iter()
                    .map(|(id, name)| {
                        Some(tidb_model::GoShared::new(tidb_model::ColumnInfo {
                            id,
                            name: tidb_ast::CiString::new(name),
                            field_type: ty.clone(),
                            ..tidb_model::ColumnInfo::default()
                        }))
                    })
                    .collect(),
            ),
            ..tidb_model::TableInfo::default() })),
            base,
            table_columns: std::sync::Arc::new(vec![a.clone(), b]),
            columns: vec![tidb_model::GoShared::new({
                    let mut info = tidb_model::ColumnInfo {
                        id: 1,
                        name: tidb_ast::CiString::new("a"),
                        state: tidb_model::SchemaState::PUBLIC,
                        ..tidb_model::ColumnInfo::default()
                    };
                    info.add_flag(u64::from(tidb_datatype::FieldTypeFlags::PRI_KEY));
                    info.add_flag(u64::from(tidb_datatype::FieldTypeFlags::NOT_NULL));
                    info
                })],
            index_merge_hints: vec![Default::default()],
            common_handle_cols: vec![a.clone()],
            pushed_down_conds: vec![tidb_expr::new_function_base(
                &tidb_exprctx::NoColumns,
                "or",
                ty.clone(),
                vec![eq(1), eq(2)],
            ).unwrap()].into(),
            ..Default::default()
        };
        // Go's `AllConds` contains every pushed condition.
        let ds = DataSource {
            all_conds: ds.pushed_down_conds.clone(),
            all_possible_access_paths: vec![tidb_planner_util::path::AccessPath::index_path(ds.table_indices()[0].clone()).into()],
            ..ds
        };
        let allocator = tidb_planner_core_base::PlanIdAllocator::new();
        let derivation = crate::access_path::AccessPathDerivationContext {
            opt_prefix_index_single_scan: true,
            expr_pushdown_blacklist: &Default::default(),
            selectivity_factor: tidb_planner_core_cost::SELECTION_FACTOR,
            estimator_options: Default::default(),
            range_max_size: 64 * 1024 * 1024,
            range_fallback_handler: None,
            expression_evaluator: &tidb_ranger::points::evaluate_static,
            plan_cache_marker: None,
            used_stats_recorder: None,
            push_down_warning_sink: None,
        };
        let plan_id_before = allocator.current();
        // Go `buildIntoAccessPath`: a union reading through one index is no
        // index merge.
        assert!(generate_or_index_merge(&ds, &derivation)
            .unwrap()
            .is_empty());
        assert_eq!(
            allocator.current(),
            plan_id_before,
            "logical preparation must not allocate physical plans"
        );
        // Both (a,b) and (a) can serve each branch. Logical preparation must
        // retain both; an ordering property may need the longer alternative.
        let mut choices = ds.clone();
        let shorter = tidb_model::GoShared::new(choices.table_indices()[0].read().clone_like_go());
        {
            let mut info = shorter.write();
            info.id = 8;
            let len = info.columns.len();
            info.columns.delete_go(1, len);
        }
        { let mut indexes = choices.table_indices().to_vec(); indexes.push(shorter); choices.set_table_indices(indexes); }
        choices
            .all_possible_access_paths
            .push(tidb_planner_util::path::AccessPath::index_path(choices.table_indices()[1].clone()).into());
        let alternatives = generate_or_index_merge(&choices, &derivation)
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        assert!(alternatives.count_after_access().unwrap() >= 0.0);
        assert_eq!(alternatives.partial_alternative_index_paths.len(), 2);
        assert!(alternatives
            .partial_alternative_index_paths
            .iter()
            .all(|branch| branch.len() == 2));
        assert_eq!(allocator.current(), plan_id_before);
        let b = choices.table_columns[1].clone();
        choices.columns.push(tidb_model::GoShared::new({
                let info = tidb_model::ColumnInfo {
                    id: b.id,
                    name: tidb_ast::CiString::new("b"),
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::ColumnInfo::default()
                };
                info
            }));
        choices
            .base
            .base
            .set_schema(Some(Schema::new(choices.table_columns.to_vec())));
        let mut multiple_or = choices.clone();
        let eq_b = |value| tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "eq", ty.clone(), vec![Expression::Column(b.clone()),
                Expression::Constant(Constant::new(Datum::Int(value), ty.clone()))],
        ).unwrap();
        // Go `buildIntoAccessPath` needs two access objects: with no index
        // led by `b`, an OR over `b` builds no merge.
        let only_b = {
            let mut only_b = choices.clone();
            only_b.pushed_down_conds = vec![tidb_expr::new_function_base(
                &tidb_exprctx::NoColumns,
                "or", ty.clone(), vec![eq_b(1), eq_b(2)],
            ).unwrap()].into();
            only_b.all_conds = only_b.pushed_down_conds.clone();
            only_b
        };
        assert!(generate_or_index_merge(&only_b, &derivation)
            .unwrap()
            .is_empty());
        // Two indexes led by `b` serve the second OR.
        for (id, columns) in [(9, vec!["b"]), (10, vec!["b", "a"])] {
            { let mut indexes = multiple_or.table_indices().to_vec(); indexes.push(tidb_model::GoShared::new(tidb_model::IndexInfo {
                id: id,
                global: true,
                columns: (columns
                    .into_iter()
                    .map(|name| tidb_model::IndexColumn {
                        name: tidb_ast::CiString::new(name),
                        offset: (usize::from(name == "b")) as i64,
                        length: -1,
                        ..tidb_model::IndexColumn::default()
                    })
                    .collect::<Vec<_>>()).into(),
                ..tidb_model::IndexInfo::default()
            })); multiple_or.set_table_indices(indexes); }
            multiple_or
                .all_possible_access_paths
                .push(tidb_planner_util::path::AccessPath::index_path(multiple_or.table_indices().last().unwrap().clone()).into());
        }
        multiple_or.pushed_down_conds.push(tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "or", ty.clone(), vec![eq_b(1), eq_b(2)],
        ).unwrap());
        multiple_or.all_conds = multiple_or.pushed_down_conds.clone();
        let candidates = generate_or_index_merge(&multiple_or, &derivation).unwrap();
        assert_eq!(candidates.len(), 2, "each top-level OR retains its own candidate");
        assert_ne!(
            candidates[0].index_merge_or_source_filter.as_ref().unwrap().canonical_hash_code(),
            candidates[1].index_merge_or_source_filter.as_ref().unwrap().canonical_hash_code()
        );
        let advisory = tidb_planner_property::PhysicalProperty {
            advisory_sort_items: vec![tidb_planner_property::SortItem::from_unique_id(b.unique_id, false)],
            ..Default::default()
        };
        let mut logical_source = choices.clone();
        logical_source.table_stats = Some(
            tidb_planner_property::stats_info::StatsInfo::new(1000.0, [])
                .with_hist_coll(tidb_planner_property::stats_info::loaded_hist_coll_for_test(true, 1000, 0, [], [])),
        );
        logical_source
            .base
            .base
            .set_stats(Some(tidb_planner_property::stats_info::StatsInfo::new(2.0, [])));
        logical_source.index_merge_hints = vec![Default::default()];
        let mut logical = tidb_planner_core_operator_logicalop::LogicalPlan::DataSource(Box::new(logical_source));
        let rule_context = crate::rule::rule_tests::test_context(&allocator);
        logical
            .recursive_derive_stats_with_context(&[], &rule_context)
            .unwrap();
        let tidb_planner_core_operator_logicalop::LogicalPlan::DataSource(derived_source) = &logical else {
            unreachable!()
        };
        assert!(
            derived_source
                .possible_paths()
                .is_some_and(|mut paths| paths.len() > 0
                    && paths.all(|path| !path.partial_alternative_index_paths.is_empty())),
            "logical derivation must retain hinted merge alternatives even with cached row statistics"
        );
        assert_eq!(
            allocator.current(),
            plan_id_before,
            "candidate derivation allocates no physical plans"
        );
        assert_eq!(derived_source.access_path_min_selectivity, 0.0,
            "Go reads unset CountAfterIndex for an unfinished union at this stage");
        let mut cloned_source = derived_source.clone_shallow();
        cloned_source
            .possible_access_paths
            .as_mut()
            .unwrap()
            .clear();
        assert!(
            !derived_source
                .possible_access_paths
                .as_ref()
                .unwrap()
                .is_empty(),
            "each datasource clone owns its candidates"
        );
        let mut rewritten_source = derived_source.clone_shallow();
        rewritten_source.predicate_push_down_local(vec![eq(3)], &Default::default(), None);
        assert!(
            rewritten_source.possible_access_paths.is_none(),
            "a new predicate set invalidates retained candidates"
        );
        let column_ids = tidb_planner_core_base::ColumnIdAllocator::new();
        let coster = crate::find_best_task::coster::Ver2Coster::default();
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0).with_column_ids(&column_ids);
        let mut unhinted = ds.clone();
        unhinted.index_merge_hints.clear();
        assert!(build_union_index_merge_task(&unhinted, &mut ctx)
                .unwrap()
                .is_none_or(|task| task.invalid()),
            "Go builds no union whose branches all use one index");
        let must_not_evaluate =
            |_: &Expression| -> Result<tidb_datatype::Datum, tidb_exprctx::EvalError> {
                panic!("physical property search must consume logical ranges")
            };
        // Go recomputes OR cardinality after choosing property-compatible
        // alternatives. That statistics pass can evaluate constants; it must
        // still retain the logical alternatives and allocate no physical plan.
        let physical_context = DispatchContext::new(&allocator, &coster, 1.0)
            .with_column_ids(&column_ids);
        let before_convergence = allocator.current();
        let prepared = super::super::candidate_preparation::prepare_access_paths(
            derived_source, &[], &advisory, &mut ctx, false,
        );
        assert_eq!(prepared.merges.len(), 1);
        assert_eq!(allocator.current(), before_convergence,
            "merge convergence must finish before physical allocation");
        let retained = derived_source.possible_paths_or_all();
        let retained_union = retained[0];
        assert!(!retained_union.partial_alternative_index_paths.is_empty());
        for property in [
            &advisory,
            &tidb_planner_property::PhysicalProperty::default(),
        ] {
            let task = build_prepared_union_index_merge_task(
                derived_source,
                retained_union,
                property,
                &physical_context,
            )
            .unwrap();
            let Task::Cop(cop) = task else {
                panic!("merge conversion must produce a cop task");
            };
            for scan in cop
                .idx_merge_part_plans
                .iter()
                .chain(cop.table_plan.as_deref())
            {
                assert_eq!(
                    scan.stats_info().unwrap().hist_coll().map(std::sync::Arc::as_ptr),
                    derived_source
                        .table_stats
                        .as_ref()
                        .unwrap()
                        .hist_coll()
                        .map(std::sync::Arc::as_ptr),
                    "merge scans retain the same table profile as ordinary scans"
                );
            }
        }
        assert!(
            retained_union
                .partial_alternative_index_paths
                .iter()
                .all(|branch| branch.len() == 2),
            "physical convergence must not destroy another property's alternatives"
        );
        let mut ordinary_source = choices.clone();
        ordinary_source.table_stats = Some(tidb_planner_property::stats_info::StatsInfo::new(1000.0, []));
        ordinary_source
            .base
            .base
            .set_stats(Some(tidb_planner_property::stats_info::StatsInfo::new(2.0, [])));
        ordinary_source.pushed_down_conds = vec![eq(1)].into();
        ordinary_source.all_conds = ordinary_source.pushed_down_conds.clone();
        ordinary_source.index_merge_hints.clear();
        for path in &mut ordinary_source.all_possible_access_paths {
            if path.index_info().is_some() {
                path.row_estimate = Some(tidb_stats::RowEstimate::new(100.0, 0.0, 0.0));
            }
        }
        let mut ordinary = tidb_planner_core_operator_logicalop::LogicalPlan::DataSource(Box::new(ordinary_source));
        ordinary
            .recursive_derive_stats_with_context(&[], &rule_context)
            .unwrap();
        let mut ordinary_context = DispatchContext::new(&allocator, &coster, 1.0)
            .with_column_ids(&column_ids)
            .with_expression_evaluator(&must_not_evaluate);
        let before_ordinary = allocator.current();
        let ordinary_task = crate::find_best_task::dispatch::find_best_task(
            &ordinary,
            &tidb_planner_property::PhysicalProperty::default(),
            &mut ordinary_context,
        )
        .unwrap();
        assert!(
            !ordinary_task.invalid(),
            "ordinary property search must reuse logical ranges"
        );
        let ordinary_allocations = allocator.current() - before_ordinary;
        let mut surviving_only = ordinary.clone();
        let tidb_planner_core_operator_logicalop::LogicalPlan::DataSource(surviving_source) = &mut surviving_only else {
            unreachable!()
        };
        let first_index = surviving_source.table_indices()[0].clone();
        let all = surviving_source.all_possible_access_paths.clone();
        surviving_source
            .possible_access_paths
            .as_mut()
            .unwrap()
            .retain(|path| match path {
                tidb_planner_core_operator_logicalop::data_source::PossibleAccessPath::Shared(position) => all
                    [*position]
                    .index_info()
                    .is_some_and(|index| index.ptr_eq(&first_index)),
                tidb_planner_core_operator_logicalop::data_source::PossibleAccessPath::IndexMerge(_) => false,
            });
        let before_survivor = allocator.current();
        let mut survivor_context = DispatchContext::new(&allocator, &coster, 1.0)
            .with_column_ids(&column_ids)
            .with_expression_evaluator(&must_not_evaluate);
        let survivor_task = crate::find_best_task::dispatch::find_best_task(
            &surviving_only,
            &tidb_planner_property::PhysicalProperty::default(),
            &mut survivor_context,
        )
        .unwrap();
        assert!(!survivor_task.invalid());
        assert_eq!(
            ordinary_allocations,
            allocator.current() - before_survivor,
            "a skyline-dominated index must not allocate a physical task"
        );
        let mut table_source = choices.clone();
        table_source.table_stats = Some(tidb_planner_property::stats_info::StatsInfo::new(1000.0, []));
        table_source.pushed_down_conds = vec![eq(1)].into();
        table_source.all_conds = table_source.pushed_down_conds.clone();
        table_source.index_merge_hints.clear();
        let detached = tidb_model::GoShared::new(table_source.table_indices()[0].read().clone_like_go());
        let mut indexes = table_source.table_indices().to_vec();
        indexes[0] = detached;
        table_source.set_table_indices(indexes);
        table_source.table_indices()[0].write().primary = true;
        table_source.table_indices()[0].write().unique = true;
        table_source.all_possible_access_paths = vec![tidb_planner_util::path::AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, true, Some(table_source.table_indices()[0].clone())).into()];
        let mut table = tidb_planner_core_operator_logicalop::LogicalPlan::DataSource(Box::new(table_source));
        table
            .recursive_derive_stats_with_context(&[], &rule_context)
            .unwrap();
        let mut table_context = DispatchContext::new(&allocator, &coster, 1.0)
            .with_column_ids(&column_ids)
            .with_expression_evaluator(&must_not_evaluate);
        let table_task = crate::find_best_task::dispatch::find_best_task(
            &table,
            &tidb_planner_property::PhysicalProperty::default(),
            &mut table_context,
        )
        .unwrap();
        assert!(
            !table_task.invalid(),
            "table property search must reuse logical handle ranges"
        );
        // Restoring the datasource schema changes the derivation inputs.
        // Rebuild candidates instead of reading a later schema during costing.
        let alternatives = generate_or_index_merge(&choices, &derivation)
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        let ordered =
            build_prepared_union_index_merge_task(&choices, &alternatives, &advisory, &ctx)
                .unwrap();
        let Task::Cop(cop) = ordered else {
            panic!("merge must remain a cop task");
        };
        assert!(
            cop.idx_merge_order
                .as_ref()
                .unwrap()
                .partial_matches
                .iter()
                .all(|matched| matched.matched())
        );
        assert!(cop.idx_merge_part_plans.iter().all(|plan| matches!(plan, PhysicalPlan::IndexScan(scan) if scan.index_id == 7 && scan.keep_order)));
        let mut unavailable_index = ds.clone();
        unavailable_index.all_possible_access_paths.clear();
        assert!(
            build_union_index_merge_task(&unavailable_index, &mut ctx)
                .unwrap()
                .is_none()
        );
        let mut local_temporary = ds.clone();
        local_temporary.set_is_local_temporary(true);
        assert!(build_union_index_merge_task(&local_temporary, &mut ctx)
            .unwrap()
            .is_none());
        // A global index over a common handle: the pruned `b` comes back as
        // a fresh column, then the handle and the physical-table id.
        let columns = partial_index_schema(&ds, &filled_index_path(&ds, &ds.table_indices()[0]), &ctx).unwrap();
        assert_eq!(
            columns.iter().map(|column| column.id).collect::<Vec<_>>(),
            vec![1, 2, 1, tidb_model::column::EXTRA_PHYS_TBL_ID]
        );
        assert_ne!(columns[1].unique_id, ds.table_columns[1].unique_id);
        let mut ds = ds;
        ds.set_is_common_handle(false);
        ds.common_handle_cols.clear();
        let detached = tidb_model::GoShared::new(ds.table_indices()[0].read().clone_like_go());
        let mut indexes = ds.table_indices().to_vec();
        indexes[0] = detached;
        ds.set_table_indices(indexes);
        ds.table_indices()[0].write().global = false;
        for (pk_is_handle, expected) in [(false, vec![1, 2, -1]), (true, vec![1, 2, 1])] {
            ds.set_pk_is_handle(pk_is_handle);
            let columns = partial_index_schema(&ds, &filled_index_path(&ds, &ds.table_indices()[0]), &ctx).unwrap();
            assert_eq!(
                columns.iter().map(|column| column.id).collect::<Vec<_>>(),
                expected
            );
        }
        ds.columns.clear();
        let inherited = extra_column(
            &ctx,
            tidb_model::column::EXTRA_PHYS_TBL_ID,
            tidb_model::column::EXTRA_PHYS_TBL_ID_NAME,
        )
        .unwrap();
        ds.base
            .base
            .set_schema(Some(Schema::new(vec![inherited.clone()])));
        ds.table_indices()[0].write().global = true;
        let columns = partial_index_schema(&ds, &filled_index_path(&ds, &ds.table_indices()[0]), &ctx).unwrap();
        assert_eq!(
            columns.iter().map(|column| column.id).collect::<Vec<_>>(),
            vec![1, 2, -1, -3]
        );
        assert_eq!(columns.last().unwrap().unique_id, inherited.unique_id);

        // Regression test: when column pruning drops a PKIsHandle primary key
        // from `ds.handle_cols`, ordered IndexMerge must still append the PK
        // column from `ds.table_columns` so `PhysicalIndexMergeReader::resolve_indices`
        // can bind `handle_cols`.
        let mut pruned_pk_ds = choices.clone();
        pruned_pk_ds.set_is_common_handle(false);
        pruned_pk_ds.set_pk_is_handle(true);
        pruned_pk_ds.handle_cols.clear();
        pruned_pk_ds.common_handle_cols.clear();
        // Keep only non-PK column `b` (index 1) in the pruned schema.
        let non_pk_col = pruned_pk_ds.table_columns[1].clone();
        pruned_pk_ds.base.base.set_schema(Some(Schema::new(vec![non_pk_col.clone()])));
        let pk_col_id = pruned_pk_ds.table_columns[0].id;
        let pk_unique_id = pruned_pk_ds.table_columns[0].unique_id;
        if let Some(table) = pruned_pk_ds.table_info.as_mut() {
            let mut cloned = table.read().clone_like_go();
            cloned.pk_is_handle = true;
            cloned.is_common_handle = false;
            if let Some(col_info) = cloned.columns.iter_deref().find(|c| c.read().id == pk_col_id) {
                col_info.write().field_type.add_flags(tidb_datatype::FieldTypeFlags::PRI_KEY);
            }
            *table = tidb_model::GoShared::new(cloned);
        }
        let mut scan_base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
            &allocator,
            "TableRowIDScan",
            0,
        );
        scan_base.base.set_schema(Some(Schema::new(vec![non_pk_col])));
        let mut scan = PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableScan {
            base: scan_base,
            table: pruned_pk_ds.table_info.clone(),
            handle_cols: index_merge_table_scan_handle_cols(&pruned_pk_ds, &ctx),
            ..Default::default()
        }));
        assert!(
            append_index_merge_scan_columns(&pruned_pk_ds, &ctx, Some(&mut scan)),
            "ordered IndexMerge must append pruned PKIsHandle column"
        );
        let appended_schema = scan.schema().expect("table scan schema");
        assert!(
            appended_schema.columns.iter().any(|c| c.unique_id == pk_unique_id),
            "pruned PK column must be present in table scan schema for HandleCols::resolve_indices"
        );
    }
}
