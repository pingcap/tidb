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

//! Go `exhaust_physical_plans.go`'s index-join inner side: the scan a
//! DataSource answers an `IndexJoinProp` with. The ranges come from the join
//! keys (`index_join_path.go`), the row counts from the join's own estimate
//! of the rows one outer row meets.

use tidb_model::TableInfoHolder;
use tidb_expr::column::Column;
use tidb_expr::expression::{Expression, SharedConditions};
use tidb_planner_cardinality::derive_stats::{ScaleByExpectCnt, StatsInfoScale};
use tidb_planner_core_base::PlanError;
use tidb_planner_core_operator_logicalop::data_source::{index_covers_condition, TableScanPenaltyInput};
use tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableScanKind;
use tidb_planner_core_operator_logicalop::DataSource;
use tidb_planner_core_operator_physicalop::enforce::get_expr_ctx;
use tidb_planner_core_operator_physicalop::pushdown::split_large_in_list_filters_for_index_join_probe;
use tidb_planner_core_operator_physicalop::range_rebuild::PointRangeRebuild;
use tidb_planner_core_operator_physicalop::task::{CopTask, IndexJoinInfo, Task};
use tidb_planner_property::stats_info::{HistCollExt, StatsInfo};
use tidb_planner_property::task_type::TaskType;
use tidb_planner_property::{IndexJoinRuntimeProp, PhysicalPropMatchResult, PhysicalProperty};
use tidb_planner_util::path::AccessPath;
use tidb_ranger::types::{Ranges, SharedRanges};

use super::dispatch::DispatchContext;
use super::index_join_path::{
    get_best_index_join_path_result_by_prop, index_join_int_pk_range_info, IndexJoinPathResult,
};
use super::match_property::match_property;
use super::scan::{
    add_pushed_down_selection_4_physical_index_scan, add_pushed_down_selection_4_physical_table_scan,
    append_common_handle_cols, append_extra_handle_col, new_lookup_table_scan, new_physical_index_scan,
    new_physical_table_scan, table_descriptor, IndexScanFilters,
};

/// Go `getBestIndexJoinInnerTaskByProp` (`index_join_path.go`): the best
/// inner child task of an index join from `ds`.
///
/// # Errors
/// The scan schema's or the root conversion's failure.
pub(super) fn get_best_index_join_inner_task_by_prop(
    ds: &DataSource,
    runtime: &IndexJoinRuntimeProp,
    prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
) -> Result<Task, PlanError> {
    let inner_cop_task = if runtime.table_range_scan {
        build_data_source_2_table_scan_by_index_join_prop(ds, runtime, prop, ctx)
    } else {
        build_data_source_2_index_scan_by_index_join_prop(ds, runtime, prop, ctx)?
    };
    let Some(inner_cop_task) = inner_cop_task else {
        return Ok(Task::invalid_task());
    };
    // This path bypasses normal property enforcement. An ordered parent such
    // as StreamAgg must not consume a probe task that cannot preserve the
    // required order.
    if !prop.is_sort_item_empty() && !inner_cop_task.keep_order {
        return Ok(Task::invalid_task());
    }
    let task = Task::Cop(Box::new(inner_cop_task));
    if prop.task_tp == TaskType::Root {
        return task.into_root_task_in(ctx.allocator, ctx.expression_evaluator);
    }
    Ok(task)
}

/// Whether the probe reads in the order `prop` asks for, and backward.
fn probe_order(ds: &DataSource, path: &AccessPath, prop: &PhysicalProperty) -> (bool, bool) {
    if prop.is_sort_item_empty() || match_property(ds, path, prop).result != PhysicalPropMatchResult::Matched {
        return (false, false);
    }
    (true, prop.sort_items[0].desc)
}

/// Go `buildDataSource2IndexScanByIndexJoinProp`.
fn build_data_source_2_index_scan_by_index_join_prop(
    ds: &DataSource,
    runtime: &IndexJoinRuntimeProp,
    prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
) -> Result<Option<CopTask>, PlanError> {
    let index_valid = |path: &AccessPath| {
        !path.is_table_path()
            && path.partial_index_paths.is_empty()
            && path.partial_alternative_index_paths.is_empty()
            // Go `IsIndexJoinUnapplicable`: a prefix scan of an MV index can
            // return many index rows and break the handle-unique attribute.
            // Partial index paths that remain here have already passed
            // predicate checking.
            && !path.index.as_ref().is_some_and(|index| index.read().mv_index)
    };
    let Some(result) = get_best_index_join_path_result_by_prop(ds, runtime, ctx, index_valid) else {
        return Ok(None);
    };
    let (keep_order, desc) = probe_order(ds, result.path, prop);
    let Some(mut cop) = construct_ds_2_index_scan_task(ds, &result, runtime, keep_order, desc, ctx)? else {
        return Ok(None);
    };
    complete_index_join_feed_back_info(&mut cop, ds, &result, runtime);
    Ok(Some(cop))
}

/// Go `buildDataSource2TableScanByIndexJoinProp`: a probe by the handle.
fn build_data_source_2_table_scan_by_index_join_prop(
    ds: &DataSource,
    runtime: &IndexJoinRuntimeProp,
    prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
) -> Option<CopTask> {
    let table_path = ds.possible_paths()?.find(|path| path.is_tikv_table_path())?;
    if ds.is_common_handle() {
        // For common handle tables, choose the matching path and ranges first.
        let result = get_best_index_join_path_result_by_prop(ds, runtime, ctx, AccessPath::is_tikv_table_path)?;
        let (keep_order, desc) = probe_order(ds, result.path, prop);
        let mut cop = construct_ds_2_table_scan_task(
            ds,
            TableProbe {
                ranges: result.core.ranges.clone().into(),
                filter_conds: result.core.chosen_remained.clone().into(),
                access_conds: &result.core.chosen_access,
                range_info: result.range_info.clone(),
                keep_order,
                desc,
                row_count: runtime.avg_inner_row_count,
                access_rows_floor: index_join_probe_access_rows_floor(ds, runtime, &result, ctx),
                max_one_row: result.max_one_row,
            },
            ctx,
        )?;
        complete_index_join_feed_back_info(&mut cop, ds, &result, runtime);
        return Some(cop);
    }
    let int_pk = get_index_join_int_pk_path_info(ds, runtime)?;
    let (keep_order, desc) = probe_order(ds, table_path, prop);
    let range_info = index_join_int_pk_range_info(get_expr_ctx(ctx.mpp_warning_sink), &int_pk.outer_join_keys);
    let mut cop = construct_ds_2_table_scan_task(
        ds,
        TableProbe {
            ranges: int_pk.ranges.into(),
            filter_conds: ds.pushed_down_conds.clone(),
            access_conds: &[],
            range_info: range_info.clone(),
            keep_order,
            desc,
            row_count: runtime.avg_inner_row_count,
            // The int handle is a single-column unique key, so the join key
            // fully decides the range and no rows-after-access floor applies.
            access_rows_floor: 0.0,
            // For IntHandle (integer primary key), it's always a unique match.
            max_one_row: true,
        },
        ctx,
    )?;
    cop.index_join_info = Some(Box::new(IndexJoinInfo {
        range_info,
        table_id: ds.physical_table_id,
        index_id: None,
        // pk col doesn't have mutableRanges: the index join handles it as an
        // empty range.
        ranges: Ranges::new(),
        idx_col_lens: Vec::new(),
        key_off2_idx_off: int_pk.key_off2_idx_off,
        range_rebuild: None,
        compare_filters: None,
    }));
    Some(cop)
}

/// What `getIndexJoinIntPKPathInfo` answers.
struct IntPkPathInfo {
    key_off2_idx_off: Vec<i64>,
    /// Go `newOuterJoinKeys`: the outer keys joined to the handle.
    outer_join_keys: Vec<Column>,
    ranges: Ranges,
}

/// Go `getIndexJoinIntPKPathInfo` (`index_join_path.go`): an integer handle
/// probes by the inner key that IS the handle.
fn get_index_join_int_pk_path_info(ds: &DataSource, runtime: &IndexJoinRuntimeProp) -> Option<IntPkPathInfo> {
    let pk_col = ds.get_pk_is_handle_col(ds.base.base.schema()?)?;
    let key_off2_idx_off = runtime
        .inner_join_keys
        .iter()
        .map(|key| if key.unique_id == pk_col.unique_id { 0 } else { -1 })
        .collect::<Vec<i64>>();
    let outer_join_keys = key_off2_idx_off
        .iter()
        .zip(&runtime.outer_join_keys)
        .filter(|(off, _)| **off == 0)
        .map(|(_, key)| key.clone())
        .collect::<Vec<_>>();
    let unsigned = pk_col.ret_type.as_deref().is_some_and(tidb_datatype::FieldType::is_unsigned);
    key_off2_idx_off.contains(&0).then(|| IntPkPathInfo {
        key_off2_idx_off,
        outer_join_keys,
        ranges: tidb_ranger::points::full_int_range(unsigned),
    })
}

/// Go `completeIndexJoinFeedBackInfo`: the template ranges, the reversed key
/// mapping and the comparison-range manager travel up to the index join.
fn complete_index_join_feed_back_info(
    inner_task: &mut CopTask,
    ds: &DataSource,
    result: &IndexJoinPathResult<'_>,
    runtime: &IndexJoinRuntimeProp,
) {
    // "reverse idxOff2KeyOff as keyOff2IdxOff"
    let mut key_off2_idx_off = vec![-1; runtime.inner_join_keys.len()];
    for (idx_off, key_off) in result.core.idx_off2_key_off.iter().enumerate() {
        if let Some(slot) = usize::try_from(*key_off).ok().and_then(|key| key_off2_idx_off.get_mut(key)) {
            *slot = idx_off as i64;
        }
    }
    inner_task.index_join_info = Some(Box::new(IndexJoinInfo {
        range_info: result.range_info.clone(),
        table_id: ds.physical_table_id,
        index_id: result.path.index_info().map(|index| index.read().id),
        ranges: result.core.ranges.clone(),
        idx_col_lens: result.path.idx_cols.iter().map(|(_, length)| *length).collect(),
        key_off2_idx_off,
        range_rebuild: result.rebuild.clone().map(|rebuild| PointRangeRebuild::IndexJoin(Box::new(rebuild))),
        compare_filters: result.core.last_col_manager.clone(),
    }));
}

/// Go `indexJoinProbeAccessRowsFloor` (19a41f0d4a3): a lower bound on the
/// rows-after-access of an index join probe-side scan, or 0 when no
/// adjustment applies. The row count passed to the inner scan tasks is
/// derived from the join output cardinality, which accounts for ALL
/// equality join conditions. When the chosen path builds ranges from only a
/// subset of the join keys, the remaining equality conditions are evaluated
/// at the join rather than at the scan, so each probe still reads every row
/// matching the used key prefix: approximately (total row count / NDV of
/// the used EQ columns).
fn index_join_probe_access_rows_floor(
    ds: &DataSource,
    runtime: &IndexJoinRuntimeProp,
    result: &IndexJoinPathResult<'_>,
    ctx: &DispatchContext<'_>,
) -> f64 {
    let Some(table_stats) = ds.table_stats.as_deref() else {
        return 0.0;
    };
    if result.eq_used_cols_ndv <= 0.0 {
        return 0.0;
    }
    // A range on the last used column narrows the scan beyond the EQ prefix,
    // so the EQ-prefix NDV would overestimate the scanned rows.
    if result.core.last_col_is_range || result.core.last_col_manager.is_some() {
        return 0.0;
    }
    let used_keys = result
        .core
        .idx_off2_key_off
        .iter()
        .take(result.core.used_cols_len)
        .filter(|key_off| **key_off >= 0)
        .collect::<std::collections::BTreeSet<_>>();
    if used_keys.len() >= runtime.inner_join_keys.len() {
        return 0.0;
    }
    // This adjustment shares the Fix44855 switch with the NDV-based upper
    // bound, but defaults to ON: setting 44855:OFF disables both.
    tidb_variable::relevant_opt::record_relevant_opt_fix(tidb_fixcontrol::FIX_44855, "ON");
    if !ctx.index_join_access_rows_floor {
        return 0.0;
    }
    table_stats.row_count() / result.eq_used_cols_ndv
}

/// `cardinality.Selectivity(ctx, ds.TableStats.HistColl, filters,
/// ds.PossibleAccessPaths)`, or `cost.SelectionFactor` when it answers
/// nothing usable.
fn probe_selectivity(ds: &DataSource, ctx: &DispatchContext<'_>, filters: &[Expression]) -> f64 {
    if filters.is_empty() {
        return 1.0;
    }
    let record_used_item = |item_id, is_index| ds.record_used_item(ctx.used_stats_recorder, item_id, is_index);
    crate::stats::analyzed_filter_selectivity_in(
        ds.table_stats.as_deref().and_then(|stats| stats.hist_coll()).map(std::convert::AsRef::as_ref),
        filters,
        &ctx.access_path_derivation_context(),
        Some(&ds.possible_filled_paths()),
        Some(&record_used_item),
    )
    .filter(|selectivity| *selectivity > 0.0)
    .unwrap_or(tidb_planner_core_cost::SELECTION_FACTOR)
}

/// `constructDS2TableScanTask`'s arguments.
struct TableProbe<'a> {
    ranges: SharedRanges,
    filter_conds: SharedConditions,
    access_conds: &'a [Expression],
    range_info: String,
    keep_order: bool,
    desc: bool,
    row_count: f64,
    access_rows_floor: f64,
    max_one_row: bool,
}

/// Go `constructDS2TableScanTask`: the inner table scan task for index join.
fn construct_ds_2_table_scan_task(
    ds: &DataSource,
    probe: TableProbe<'_>,
    ctx: &mut DispatchContext<'_>,
) -> Option<CopTask> {
    // If the inner task need to keep order, the partition table reader can't
    // satisfy it.
    if probe.keep_order && !ds.partition_definition_ids().is_empty() {
        return None;
    }
    let mut ts = new_physical_table_scan(ds, probe.ranges, ctx);
    ts.range_info = probe.range_info;
    ts.keep_order = probe.keep_order;
    ts.desc = probe.desc;
    ts.resolved_descriptor = Some(table_descriptor(ds, ResolvedTableScanKind::Range));
    // Go `getTableScanPenalty` reads `PlanPartInfo.PruningConds`, which
    // `buildPhysPlanPartInfo` sets to `ds.AllConds`.
    ts.table_scan_penalty =
        TableScanPenaltyInput { has_partition_scan: !ds.all_conds.is_empty(), ..ds.table_scan_penalty_input() };
    // rowCount is computed from result row count of join, which has already
    // accounted the filters on DataSource, i.e, rowCount equals to
    // `countAfterAccess * selectivity`.
    let selectivity = probe_selectivity(ds, ctx, &probe.filter_conds);
    let row_count = if probe.row_count > 0.0 { probe.row_count } else { 1.0 };
    // The ranges only encode the join keys this path can use; equality
    // conditions on the remaining join keys are evaluated at the join, so the
    // scan reads at least the rows matching the used prefix.
    let count_after_access = (row_count / selectivity).max(probe.access_rows_floor);
    // Only apply the 1-row limit when we can guarantee at most one row per
    // outer row. For prefix scans (e.g., only matching first column of a
    // composite PK), we trust the statistical estimation.
    let final_row_count = if probe.max_one_row { count_after_access.min(1.0) } else { count_after_access };
    // NDV would not be used in cost computation of IndexJoin, set leave it as
    // default nil.
    let stats = StatsInfo::new(final_row_count, [])
        .with_stats_version(ds.base.base.stats_info().map_or(0, StatsInfo::stats_version));
    let selection_stats = stats.scale(selectivity, ctx.skew_ratio);
    ts.base.base.set_stats(Some(stats));
    let phys_plan_part_info = ctx.phys_plan_part_info(ds);
    ts.plan_part_info = Some(std::sync::Arc::clone(&phys_plan_part_info));
    // Predicates that contain very large IN-lists and are not part of range
    // construction can be expensive to execute in coprocessor.
    let (filter_condition, root_task_conds) = split_large_in_list_filters_for_index_join_probe(probe.filter_conds);
    // Keep explicit probe-side selections for access predicates to preserve
    // the previous plan shape, only the ones fully evaluable on the inner
    // schema.
    let inner_only_access_conds = probe
        .access_conds
        .iter()
        .filter(|condition| {
            ds.base
                .base
                .schema()
                .is_some_and(|schema| tidb_expr::expr_util::normal_form::expr_from_schema(condition, schema))
        })
        .cloned()
        .collect::<Vec<_>>();
    ts.filter_condition = if inner_only_access_conds.is_empty() {
        filter_condition
    } else {
        tidb_ranger::detacher::append_conditions_if_not_exist(filter_condition.into(), &inner_only_access_conds).into()
    };
    let mut cop = CopTask {
        index_plan_finished: true,
        keep_order: ts.keep_order,
        phys_plan_part_info: Some(phys_plan_part_info),
        root_task_conds,
        ..CopTask::default()
    };
    add_pushed_down_selection_4_physical_table_scan(ts, &mut cop, ds, Some(selection_stats.into()), ctx);
    cop.stats_context = ctx.task_stats_context(ds, &cop.root_task_conds);
    Some(cop)
}

/// Go `constructDS2IndexScanTask`: the inner index scan task for index join.
fn construct_ds_2_index_scan_task(
    ds: &DataSource,
    result: &IndexJoinPathResult<'_>,
    runtime: &IndexJoinRuntimeProp,
    keep_order: bool,
    desc: bool,
    ctx: &mut DispatchContext<'_>,
) -> Result<Option<CopTask>, PlanError> {
    // If the inner task need to keep order, the partition table reader can't
    // satisfy it.
    if keep_order && !ds.partition_definition_ids().is_empty() {
        return Ok(None);
    }
    let path = result.path;
    let Some(index) = path.index.as_ref() else {
        return Ok(None);
    };
    let is_single_scan = path.is_single_scan == Some(true);
    let mut is = new_physical_index_scan(
        ds,
        ctx,
        path,
        result.core.ranges.clone().into(),
        Default::default(),
        !is_single_scan,
        None,
    )?;
    is.range_info = result.range_info.clone();
    is.keep_order = keep_order;
    is.desc = desc;
    let mut cop = CopTask {
        keep_order,
        phys_plan_part_info: Some(ctx.phys_plan_part_info(ds)),
        ..CopTask::default()
    };
    if !is_single_scan {
        let mut ts = new_lookup_table_scan(ds, ctx);
        cop.need_extra_proj = append_common_handle_cols(ds, &mut ts);
        // If inner cop task need keep order, the extraHandleCol should be set.
        if keep_order && !ds.is_common_handle() {
            let (extra_handle_col, is_new) = append_extra_handle_col(ds, ctx, &mut ts);
            cop.extra_handle_col = Some(extra_handle_col);
            cop.need_extra_proj |= is_new;
        }
        if cop.need_extra_proj {
            cop.origin_schema = ds.base.base.schema().cloned();
        }
        cop.common_handle_cols = ds.common_handle_cols.clone();
        cop.table_plan = Some(tidb_planner_core_operator_physicalop::PhysicalPlan::TableScan(
            tidb_planner_core_operator_physicalop::PlanBox::new(ts),
        ));
    }
    // Go `splitIndexFilterConditions`.
    let (index_conds, table_conds): (Vec<_>, Vec<_>) = result
        .core
        .chosen_remained
        .iter()
        .cloned()
        .partition(|condition| index_covers_condition(ds, index, condition, ctx.opt_prefix_index_single_scan));

    // Because we are estimating an average row count of the inner side
    // corresponding to each row from the outer side, the estimated row count
    // of the IndexScan should be no larger than (total row count / NDV of
    // join key columns).
    tidb_variable::relevant_opt::record_relevant_opt_fix(tidb_fixcontrol::FIX_44855, "OFF");
    let row_count_upper_bound = ds
        .table_stats
        .as_deref()
        .filter(|_| ctx.index_join_row_count_upper_bound)
        .and_then(|stats| {
            // Only columns that are used to probe as join key, and are not a
            // prefix column in the index.
            let used_col_ids = result
                .core
                .idx_off2_key_off
                .iter()
                .zip(path.full_idx_cols.iter().flatten())
                .filter(|(key_off, _)| **key_off >= 0)
                .filter_map(|(_, column)| column.as_ref())
                .filter(|(_, length)| *length == tidb_datatype::UNSPECIFIED_LENGTH)
                .map(|(column, _)| column.unique_id)
                .collect::<Vec<_>>();
            let join_key_ndv = stats.hist_coll()?.ndv_lower_bound(&used_col_ids)?;
            (join_key_ndv > 0).then(|| stats.row_count() / join_key_ndv as f64)
        })
        .filter(|bound| *bound > 0.0);
    let max_one_row = result.max_one_row;
    let bounded = |count: f64| {
        let count = row_count_upper_bound.map_or(count, |bound| count.min(bound));
        if max_one_row {
            count.min(1.0)
        } else {
            count
        }
    };
    let row_count = bounded(runtime.avg_inner_row_count);
    // Assume equal conditions used by index join and other conditions are
    // independent: rowCount equals to `countAfterIndex * selectivity`.
    let mut count_after_index = row_count;
    if !table_conds.is_empty() {
        count_after_index = bounded(row_count / probe_selectivity(ds, ctx, &table_conds));
    }
    let mut count_after_access = count_after_index;
    if !index_conds.is_empty() {
        count_after_access = bounded(count_after_index / probe_selectivity(ds, ctx, &index_conds));
    }
    // The ranges only encode the join keys this path can use; equality
    // conditions on the remaining join keys are evaluated at the join, so the
    // scan reads at least the rows matching the used prefix.
    let access_rows_floor = index_join_probe_access_rows_floor(ds, runtime, result, ctx);
    if !max_one_row && access_rows_floor > count_after_access {
        let scale = if count_after_access > 0.0 { count_after_index / count_after_access } else { 1.0 };
        count_after_access = access_rows_floor;
        count_after_index = access_rows_floor * scale;
    }
    let scaled = |count| ds.table_stats.as_ref().map(|stats| stats.scale_by_expect_cnt(count, ctx.skew_ratio));
    is.base.base.set_stats_shared(scaled(count_after_access));

    // Only apply this gate to residual filters (not range builders) for
    // IndexJoin probe side.
    let (index_filters, root_task_index_conds) = split_large_in_list_filters_for_index_join_probe(index_conds.into());
    let (table_filters, root_task_table_conds) = split_large_in_list_filters_for_index_join_probe(table_conds.into());
    cop.root_task_conds.extend(root_task_index_conds);
    cop.root_task_conds.extend(root_task_table_conds);
    add_pushed_down_selection_4_physical_index_scan(
        is,
        &mut cop,
        ds,
        IndexScanFilters { index_filters, table_filters, count_after_index, count_after_access },
        scaled(row_count),
        ctx,
    );
    cop.stats_context = ctx.task_stats_context(ds, &cop.root_task_conds);
    Ok(Some(cop))
}
