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

//! The scans a DataSource's candidate paths become (Go
//! `find_best_task.go`'s `convertToTableScan`, `convertToIndexScan` and
//! `convertToSampleTable`).

use tidb_model::TableInfoHolder;
use tidb_hack::shared::Shared;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_kv::store_type::StoreType;
use tidb_planner_cardinality::derive_stats::{ScaleByExpectCnt, StatsInfoScale};
use tidb_planner_core_base::PlanError;
use tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableScanKind;
use tidb_planner_core_operator_logicalop::DataSource;
use tidb_planner_core_operator_physicalop::enforce::push_down_reporter;
use tidb_planner_core_operator_physicalop::pushdown::split_scan_filters;
use tidb_planner_core_operator_physicalop::task::{CopTask, MppTask, RootTask, Task};
use tidb_planner_core_operator_physicalop::{
    build_full_text_index_extra, build_vector_index_extra, BasePhysicalPlan, PhysicalIndexScan, PhysicalPlan,
    PhysicalTableSample, PhysicalTableScan, PlanBox,
};
use tidb_planner_property::stats_info::{derive_limit_stats, StatsInfo};
use tidb_planner_property::{MppPartitionType, PhysicalPropMatchResult, PhysicalProperty, TaskType};
use tidb_planner_tablesampler::TableSampleInfo;
use tidb_planner_util::path::AccessPath;

use super::dispatch::{
    add_extra_phys_tbl_id_column, adjust_index_scan_count_by_expected, adjust_row_count_for_table_scan_by_limit,
    ignore_index_scan_expected_count, sort_items_to_by_items, DispatchContext,
};
use super::scan::{
    add_pushed_down_selection_4_physical_index_scan, add_pushed_down_selection_4_physical_table_scan,
    append_common_handle_cols, append_extra_handle_col, new_lookup_table_scan, new_physical_index_scan,
    new_physical_table_scan, new_selection, pushed_down_selection_conditions, table_descriptor, IndexScanFilters,
};
use super::skip_scan::apply_skip_scan_to_cop_task;
use super::skyline_pruning::CandidatePath;
use crate::access_path::ordinary::table_path_handle;

/// `ds.StatsInfo().ScaleByExpectCnt(prop.ExpectedCnt)`: what the filters of
/// a scan leave for `prop`.
fn filtered_stats(ds: &DataSource, prop: &PhysicalProperty, ctx: &DispatchContext<'_>) -> Option<Shared<StatsInfo>> {
    ds.base.base.stats_shared().map(|stats| stats.scale_by_expect_cnt(prop.expected_cnt, ctx.skew_ratio))
}

/// Whether `ds` reads the partitions of its table in one scan.
pub(super) fn prunes_partitions_dynamically(ds: &DataSource) -> bool {
    !ds.partition_definition_ids().is_empty() && ds.dynamic_partition_access.is_some()
}

/// Go `AddExtraPhysTblIDColumn` over a scan's own columns and schema.
fn add_extra_phys_tbl_id(
    ctx: &DispatchContext<'_>,
    base: &mut BasePhysicalPlan,
    columns: &mut Vec<tidb_model::GoShared<tidb_model::ColumnInfo>>,
) -> bool {
    let mut schema = base.base.schema().cloned().unwrap_or_default();
    let added = add_extra_phys_tbl_id_column(ctx, columns, &mut schema.columns);
    if added {
        base.base.set_schema(Some(schema));
    }
    added
}

/// [`add_extra_phys_tbl_id`] for an index scan, which is priced by its
/// schema.
pub(super) fn add_extra_phys_tbl_id_to_index_scan(ctx: &DispatchContext<'_>, is: &mut PhysicalIndexScan) {
    if add_extra_phys_tbl_id(ctx, &mut is.base, &mut is.columns) {
        is.cost_columns = is.base.base.schema().map(|schema| schema.columns.clone()).unwrap_or_default();
    }
}

/// [`add_extra_phys_tbl_id`] for a table scan; reports whether the column
/// was added.
pub(super) fn add_extra_phys_tbl_id_to_table_scan(ctx: &DispatchContext<'_>, ts: &mut PhysicalTableScan) -> bool {
    add_extra_phys_tbl_id(ctx, &mut ts.base, &mut ts.columns)
}

/// Go `GetOriginalPhysicalTableScan`: the scan of `path` for `prop` before
/// its filters are placed, and the rows it reads.
pub(super) fn get_original_physical_table_scan(
    ds: &DataSource,
    prop: &PhysicalProperty,
    path: &AccessPath,
    is_match_prop: bool,
    ctx: &DispatchContext<'_>,
) -> (PhysicalTableScan, f64) {
    let mut ts = new_physical_table_scan(ds, path.ranges.clone(), ctx);
    // Go `getPossibleAccessPaths`: TiDB serves a cluster table.
    ts.store_type = if ds.is_cluster_table { StoreType::TiDb } else { path.store_type };
    ts.access_condition = path.access_conds.clone();
    ts.filter_condition = path.table_filters.clone();
    ts.prop = Some(Box::new(prop.clone()));
    ts.used_columnar_indexes.extend(ds.fts_push_down.as_ref().map(build_full_text_index_extra));
    // Go `PhysicalTableScan.TP` names a full scan by its ranges, whatever
    // conditions produced them.
    let unsigned_int_handle = ds.pk_is_handle() && table_path_handle(ds).1.is_unsigned();
    let reads_all = path.ranges.iter().all(|range| range.is_full_range(unsigned_int_handle));
    ts.resolved_descriptor = Some(table_descriptor(
        ds,
        if reads_all { ResolvedTableScanKind::Full } else { ResolvedTableScanKind::Range },
    ));
    let desc = is_match_prop && prop.sort_items.first().is_some_and(|item| item.desc);
    let table_stats = ds.table_stats.as_ref().or_else(|| ds.base.base.stats_shared());
    let mut row_count =
        path.count_after_access().unwrap_or_else(|| table_stats.map_or(0.0, |stats| stats.row_count()));
    let orig_row_count = ds.base.base.stats_info().map_or(0.0, StatsInfo::row_count);
    // Add an arbitrary tolerance factor to account for comparison with
    // floating point.
    if prop.expected_cnt + tidb_planner_core_cost::TOLERANCE_FACTOR < orig_row_count
        || (is_match_prop && orig_row_count.min(prop.expected_cnt) < row_count && !path.access_conds.is_empty())
    {
        row_count =
            adjust_row_count_for_table_scan_by_limit(ds, path, row_count, prop.expected_cnt, is_match_prop, desc, ctx);
    }
    ts.base.base.set_stats_shared(table_stats.map(|stats| stats.scale_by_expect_cnt(row_count, ctx.skew_ratio)));
    if is_match_prop && prop.vector_prop.search_info.is_none() {
        ts.desc = desc;
        ts.keep_order = true;
    }
    (ts, row_count)
}

/// Go `GetOriginalPhysicalIndexScan`: the scan of `path` for `prop` before
/// its filters are placed. `data_source_schema` is the narrower schema a
/// covered partial index reads.
pub(super) fn get_original_physical_index_scan(
    ds: &DataSource,
    prop: &PhysicalProperty,
    path: &AccessPath,
    is_match_prop: bool,
    is_single_scan: bool,
    data_source_schema: Option<Schema>,
    ctx: &DispatchContext<'_>,
) -> Result<PhysicalIndexScan, PlanError> {
    let mut is = new_physical_index_scan(
        ds,
        ctx,
        path,
        path.ranges.clone(),
        path.access_conds.clone(),
        !is_single_scan,
        data_source_schema,
    )?;
    is.prop = Some(Box::new(prop.clone()));
    let table_stats = ds.table_stats.as_ref().or_else(|| ds.base.base.stats_shared());
    let table_rows = table_stats.map_or(0.0, |stats| stats.row_count());
    let mut row_count = path.count_after_access().unwrap_or(table_rows);
    let ds_rows = ds.base.base.stats_info().map_or(0.0, StatsInfo::row_count);
    let has_filters = !path.index_filters.is_empty() || !path.table_filters.is_empty();
    if (is_match_prop || prop.is_sort_item_empty())
        && prop.expected_cnt < ds_rows
        && !ignore_index_scan_expected_count(
            ctx.ordering_index_selectivity_threshold,
            ds.access_path_min_selectivity,
            has_filters,
        )
    {
        row_count = adjust_index_scan_count_by_expected(
            row_count,
            prop.expected_cnt,
            ds_rows,
            has_filters,
            ctx.ordering_index_selectivity_ratio,
        );
    }
    // ScaleByExpectCnt only allows to scale the row count smaller than the
    // table total row count. But an MV index range scan can read more index
    // rows than the table has rows.
    let reads_mv_index = path.index.as_ref().is_some_and(|index| index.read().mv_index);
    is.base.base.set_stats_shared(table_stats.map(|stats| {
        if reads_mv_index && row_count > table_rows {
            stats.scale(row_count / table_rows, ctx.skew_ratio).into()
        } else {
            stats.scale_by_expect_cnt(row_count, ctx.skew_ratio)
        }
    }));
    // The order comes from SortItems or from PartialOrderInfo.
    if prop.need_keep_order() {
        is.desc = prop.sort_desc_for_keep_order();
        is.keep_order = true;
    }
    Ok(is)
}

/// The task `prop` asks for, made of a finished cop task.
fn finish_cop_task(prop: &PhysicalProperty, cop: CopTask, ctx: &DispatchContext<'_>) -> Result<Task, PlanError> {
    let task = Task::Cop(Box::new(cop));
    if prop.task_tp == TaskType::Root {
        return task.into_root_task_in(ctx.allocator, ctx.expression_evaluator);
    }
    Ok(task)
}

/// Go `applySkipScanToCopTask`: whether the task can be a Skip Scan, when
/// `candidate` is one.
fn apply_skip_scan(candidate: &CandidatePath<'_>, cop: &mut CopTask) -> bool {
    apply_skip_scan_to_cop_task(
        candidate.skip_scan_prefix_column_count,
        candidate.metrics.skip_scan_ndv.unwrap_or(0.0),
        candidate.skip_scan_hinted,
        cop,
    )
}

/// Go `convertToIndexScan`: an `IndexReader`, or an `IndexLookUp` when
/// `candidate`'s index does not cover what the DataSource reads.
pub(super) fn convert_to_index_scan(
    ds: &DataSource,
    prop: &PhysicalProperty,
    candidate: &CandidatePath<'_>,
    accesses_commit_ts: bool,
    ctx: &mut DispatchContext<'_>,
) -> Result<Task, PlanError> {
    let path = &*candidate.path;
    let is_single_scan = path.is_single_scan == Some(true);
    let index = path.index.as_ref().ok_or_else(|| PlanError::internal("an index scan reads an index path"))?;
    let is_global = index.read().global;
    let matched = candidate.match_prop_result.matched();
    let need_keep_order = prop.need_keep_order();
    let refused = (is_single_scan && accesses_commit_ts)
        // Different index rows of an MV index may return the same _row_id,
        // which only IndexMerge handles.
        || index.read().mv_index
        // The parent requires the other kind of read.
        || prop.task_tp == if is_single_scan { TaskType::CopMultiRead } else { TaskType::CopSingleRead }
        || (!prop.is_sort_item_empty() && !matched)
        // An `ORDER_INDEX` or `NO_ORDER_INDEX` hint asks for the other.
        || (!need_keep_order && path.force_keep_order)
        || (need_keep_order && path.force_no_keep_order)
        // A forced partial order drops the full-order and unordered reads.
        // Whether the index serves the required one was decided by the
        // skyline pruning.
        || (prop.partial_order_info.is_none() && ctx.is_partial_order_forced(ds, path));
    if refused {
        return Ok(Task::invalid_task());
    }
    let mut is = get_original_physical_index_scan(
        ds,
        prop,
        path,
        matched,
        is_single_scan,
        candidate.not_null_index_reader_schema.clone(),
        ctx,
    )?;
    let mut cop = CopTask {
        expect_cnt: prop.expected_cnt as u64,
        partial_order_match_result: candidate.partial_order_match_result.clone(),
        phys_plan_part_info: Some(ctx.phys_plan_part_info(ds)),
        keep_order: need_keep_order,
        ..CopTask::default()
    };
    // A double read: the table side reads the handles the index side finds.
    let mut lookup = (!is_single_scan).then(|| new_lookup_table_scan(ds, ctx));
    if let Some(ts) = lookup.as_mut() {
        cop.index_lookup_push_down_by = path.index_lookup_push_down_by;
        cop.common_handle_cols.clone_from(&ds.common_handle_cols);
        cop.need_extra_proj = append_common_handle_cols(ds, ts);
    }
    if need_keep_order {
        if let Some(ts) = lookup.as_mut().filter(|_| !ds.is_common_handle()) {
            let (column, is_new) = append_extra_handle_col(ds, ctx, ts);
            cop.extra_handle_col = Some(column);
            cop.need_extra_proj |= is_new;
        }
        // The merge sort keeps the order between partitions (a local index),
        // between range groups (PropMatchedNeedMergeSort), or both.
        let order = &candidate.match_prop_result;
        let merges_ranges = order.result == PhysicalPropMatchResult::MatchedNeedMergeSort;
        if (!ds.partition_definition_ids().is_empty() && !is_global) || merges_ranges {
            is.by_items = sort_items_to_by_items(&prop.get_sort_items_for_keep_order());
            if !is_single_scan && prop.partial_order_info.is_none() {
                // IndexLookUp merges index-side rows, so it orders by the
                // full-length columns `matchProperty` selected. IndexReader
                // merges output rows; a partial-order plan uses the original
                // keys, which may be prefixes.
                for (item, column) in is.by_items.iter_mut().zip(&order.matched_cols) {
                    item.expr = Expression::Column(column.clone());
                }
            }
        }
        if merges_ranges {
            is.grouped_ranges.clone_from(&order.grouped_ranges);
            is.group_by_col_idxs.clone_from(&order.group_by_col_idxs);
            is.nulls_high_col_idxs.clone_from(&order.nulls_high_col_idxs);
        }
        if let Some(ts) = lookup.as_mut().filter(|_| prunes_partitions_dynamically(ds)) {
            if !is_global {
                add_extra_phys_tbl_id_to_index_scan(ctx, &mut is);
            }
            // The table side of a global index needs the partition id too.
            cop.need_extra_proj |= add_extra_phys_tbl_id_to_table_scan(ctx, ts);
        }
    }
    if cop.need_extra_proj {
        cop.origin_schema = ds.base.base.schema().cloned();
    }
    cop.table_plan = lookup.map(|ts| PhysicalPlan::TableScan(PlanBox::new(ts)));
    let count_after_access = path.count_after_access().unwrap_or(0.0);
    let filters = IndexScanFilters {
        index_filters: path.index_filters.clone(),
        table_filters: path.table_filters.clone(),
        count_after_index: path.count_after_index.unwrap_or(count_after_access),
        count_after_access,
    };
    add_pushed_down_selection_4_physical_index_scan(is, &mut cop, ds, filters, filtered_stats(ds, prop, ctx), ctx);
    cop.stats_context = ctx.task_stats_context(ds, &cop.root_task_conds);
    if !apply_skip_scan(candidate, &mut cop) {
        return Ok(Task::invalid_task());
    }
    finish_cop_task(prop, cop, ctx)
}

/// Go `convertToTableScan`: a table read from TiKV, or from TiFlash as a
/// cop or an MPP task.
pub(super) fn convert_to_table_scan(
    ds: &DataSource,
    prop: &PhysicalProperty,
    candidate: &CandidatePath<'_>,
    ctx: &mut DispatchContext<'_>,
) -> Result<Task, PlanError> {
    let path = &*candidate.path;
    let order = &candidate.match_prop_result;
    let matched = order.matched();
    let sorted = !prop.is_sort_item_empty();
    if prop.task_tp == TaskType::CopMultiRead
        || (sorted && !matched)
        || (!sorted && path.force_keep_order)
        || (sorted && path.force_no_keep_order)
    {
        return Ok(Task::invalid_task());
    }
    let (mut ts, _) = get_original_physical_table_scan(ds, prop, path, matched, ctx);
    let partitioned = !ds.partition_definition_ids().is_empty();
    let is_tiflash_path = ds.has_tiflash() && ts.store_type == StoreType::TiFlash;
    // In disaggregated TiFlash mode only MPP is allowed: a root task has to
    // be an MPP task converted to the root one.
    let only_mpp = is_tiflash_path && (ctx.disaggregated_tiflash || ctx.tiflash_cop_banned);
    let can_mpp_convert_to_root = only_mpp && ctx.mpp_allowed && prop.task_tp == TaskType::Root;
    let use_mpp = prop.task_tp == TaskType::Mpp || can_mpp_convert_to_root;
    let vector_index = path.index.as_ref().filter(|index| index.read().vector_info.is_some());

    // Fast checks. TiFlash's fast mode does not keep the order of a scan.
    if is_tiflash_path && ts.keep_order && (ts.desc || ctx.tiflash_fast_scan) {
        return Ok(Task::invalid_task());
    }
    let refused = if use_mpp {
        ts.keep_order || prop.mpp_partition_tp != MppPartitionType::Any || (vector_index.is_some() && !matched)
    } else {
        // A scan of a partitioned table on TiFlash can't keep order.
        only_mpp || (is_tiflash_path && matched && partitioned)
    };
    if refused {
        return Ok(Task::invalid_task());
    }
    let phys_plan_part_info = ctx.phys_plan_part_info(ds);
    ts.plan_part_info = Some(std::sync::Arc::clone(&phys_plan_part_info));
    // Go `getTableScanPenalty` reads `PlanPartInfo.PruningConds`, which
    // `buildPhysPlanPartInfo` sets to `ds.AllConds`.
    ts.table_scan_penalty.has_partition_scan = !ds.all_conds.is_empty();

    if use_mpp {
        if let Some(index) = vector_index {
            use_vector_index(ds, prop, index, &mut ts);
        }
        let virtual_column =
            ds.base.base.schema().and_then(|schema| schema.columns.iter().find(|column| column.virtual_expr.is_some()));
        if let Some(column) = virtual_column {
            if let Some(sink) = ctx.mpp_warning_sink {
                sink.raise_mpp_warning(format_args!(
                    "MPP mode may be blocked because column `{}` is a virtual column which is not supported now.",
                    column.orig_name
                ));
            }
            if !can_mpp_convert_to_root {
                return Ok(Task::invalid_task());
            }
        }
        let mpp = add_pushed_down_selection_to_mpp_task_4_physical_table_scan(ts, ds, prop, ctx);
        if prop.task_tp == TaskType::Mpp {
            // Filters TiFlash cannot evaluate need a root task.
            let refused = !mpp.root_task_conds.is_empty();
            return Ok(if refused { Task::invalid_task() } else { Task::Mpp(Box::new(mpp)) });
        }
        // Such as when the build side of a HashJoin is a Projection TiFlash
        // cannot evaluate: the join runs in TiDB, the scan still on TiFlash.
        return Task::Mpp(Box::new(mpp)).into_root_task_in(ctx.allocator, ctx.expression_evaluator);
    }

    let mut cop = CopTask {
        index_plan_finished: true,
        keep_order: matched,
        expect_cnt: prop.expected_cnt as u64,
        phys_plan_part_info: Some(phys_plan_part_info),
        ..CopTask::default()
    };
    let merges_ranges = order.result == PhysicalPropMatchResult::MatchedNeedMergeSort;
    if matched && (partitioned || merges_ranges) {
        ts.by_items = sort_items_to_by_items(&prop.sort_items);
    }
    if merges_ranges {
        ts.grouped_ranges.clone_from(&order.grouped_ranges);
        ts.group_by_col_idxs.clone_from(&order.group_by_col_idxs);
    }
    add_pushed_down_selection_4_physical_table_scan(ts, &mut cop, ds, filtered_stats(ds, prop, ctx), ctx);
    if prop.is_flash_prop() && !cop.root_task_conds.is_empty() {
        return Ok(Task::invalid_task());
    }
    cop.stats_context = ctx.task_stats_context(ds, &cop.root_task_conds);
    if !apply_skip_scan(candidate, &mut cop) {
        return Ok(Task::invalid_task());
    }
    finish_cop_task(prop, cop, ctx)
}

/// `convertToTableScan` over a vector index: the index answers the TopN's
/// ANN query, so the scan reads at most TopK rows.
fn use_vector_index(
    ds: &DataSource,
    prop: &PhysicalProperty,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    ts: &mut PhysicalTableScan,
) {
    let column_name = index.read().columns.get(0).and_then(|column| {
        let offset = usize::try_from(column.read().offset).ok()?;
        ds.table_info.as_ref()?.read().columns.get(offset).map(|column| column.read().name.lowercase().to_owned())
    });
    if let Some(extra) = column_name.and_then(|name| build_vector_index_extra(index, &prop.vector_prop, &name)) {
        ts.used_columnar_indexes.push(extra);
        let stats = ts
            .base
            .base
            .stats_info()
            .map(|stats| derive_limit_stats(stats, f64::from(prop.vector_prop.top_k)));
        ts.base.base.set_stats(stats);
    }
}

/// Go `addPushedDownSelectionToMppTask4PhysicalTableScan`: the MPP task over
/// `ts`, whose `RootTaskConds` are the filters TiFlash cannot evaluate.
fn add_pushed_down_selection_to_mpp_task_4_physical_table_scan(
    mut ts: PhysicalTableScan,
    ds: &DataSource,
    prop: &PhysicalProperty,
    ctx: &DispatchContext<'_>,
) -> MppTask {
    let (pushed, root_task_conds) = split_scan_filters(
        std::mem::take(&mut ts.filter_condition),
        ts.store_type,
        &ctx.expr_pushdown_blacklist,
        &push_down_reporter(ctx.mpp_warning_sink),
    );
    ts.filter_condition = pushed;
    let conditions = pushed_down_selection_conditions(&mut ts, ds, ctx);
    let scan = PhysicalPlan::TableScan(PlanBox::new(ts));
    let plan = if conditions.is_empty() {
        scan
    } else {
        new_selection(ds, ctx, conditions, filtered_stats(ds, prop, ctx), scan)
    };
    let mut mpp = MppTask::new(plan, MppPartitionType::Any, [])
        .with_stats_context(ctx.task_stats_context(ds, &root_task_conds));
    mpp.root_task_conds = root_task_conds;
    mpp
}

/// Go `convertToSampleTable`.
pub(super) fn convert_to_sample_table(
    ds: &DataSource,
    sample_info: &TableSampleInfo,
    prop: &PhysicalProperty,
    candidate: &CandidatePath<'_>,
    ctx: &DispatchContext<'_>,
) -> Task {
    // A sampled read answers in no order.
    if prop.task_tp == TaskType::CopMultiRead
        || !prop.is_sort_item_empty()
        || candidate.match_prop_result.matched()
    {
        return Task::invalid_task();
    }
    let mut base = BasePhysicalPlan::new(ctx.allocator, "TableSample", ds.base.base.query_block_offset());
    base.base.set_schema_shared(ds.base.base.schema_shared().cloned());
    base.base.set_stats(Some(StatsInfo::new(1.0, [])));
    let mut root = RootTask::default();
    root.set_plan(PhysicalPlan::TableSample(PlanBox::new(PhysicalTableSample {
        base,
        table_sample_info: sample_info.clone(),
        table_info: ds.table_info.clone(),
        physical_table_id: ds.physical_table_id,
        desc: false,
    })));
    Task::Root(root)
}
