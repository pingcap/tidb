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

//! The point reads of a DataSource (Go `find_best_task.go`'s
//! `convertToPointGet` and `convertToBatchPointGet`), and when a candidate
//! can become one.

use tidb_model::TableInfoHolder;
use std::sync::Arc;

use tidb_kv::store_type::StoreType;
use tidb_planner_cardinality::derive_stats::ScaleByExpectCnt;
use tidb_planner_core_operator_logicalop::DataSource;
use tidb_planner_core_operator_physicalop::enforce::get_expr_ctx;
use tidb_planner_core_operator_physicalop::range_rebuild::{IndexRangeRebuild, PointRangeRebuild};
use tidb_planner_core_operator_physicalop::task::{expand_virtual_column_schema, Task};
use tidb_planner_core_operator_physicalop::{
    BasePhysicalPlan, BatchPointGetPlan, PhysicalPlan, PlanBox, PointAccessCols, PointGetPartition, PointGetPlan,
};
use tidb_planner_property::{PhysicalPropMatchResult, PhysicalProperty, TaskType};
use tidb_planner_util::path::AccessPath;

use super::dispatch::{
    accesses_extra_commit_ts_column, is_point_get_convertable_schema, ranges_of_single_partition, table_range_rebuild,
    DispatchContext,
};
use super::scan::new_selection;
use super::skyline_pruning::CandidatePath;
use crate::access_path::ordinary::table_path_handle;

/// Whether every range of `path` names one row by a unique key, so that the
/// path can be read as a `[Batch]PointGet` (Go
/// `findBestTask4LogicalDataSource`'s `canConvertPointGet`).
pub(super) fn can_convert_point_get(
    ds: &DataSource,
    prop: &PhysicalProperty,
    path: &AccessPath,
    ctx: &DispatchContext<'_>,
) -> bool {
    let ranges = &path.ranges;
    if ctx.sctx.optimizer_fix_control().get_bool_with_default(tidb_fixcontrol::FIX_52592, false)
        || prop.skip_scan_info.is_some()
        || ranges.is_empty()
        || path.store_type != StoreType::TiKv
        // Its paths are Go's `kv.TiDB` ones.
        || ds.is_cluster_table
        || accesses_extra_commit_ts_column(ds)
        || !is_point_get_convertable_schema(ds, ranges.len() == 1)
    {
        return false;
    }
    if !path.is_int_handle_path {
        // Prefix indexes give no [batch] point get, and neither does an MV
        // index or a range that leaves some column of the index open.
        let Some(index) = path.index.as_ref() else {
            return false;
        };
        let index = index.read();
        if index.mv_index
            || !index.unique
            || index.has_prefix_index()
            || ranges.iter().any(|range| range.low_val.len() != index.columns.len())
        {
            return false;
        }
    }
    if let Some(table) = ds.table_info.as_ref().filter(|_| !ds.partition_definition_ids().is_empty()) {
        if !crate::point_get_plan::partitioned_batch_point_get_allowed(
            &table.read(),
            ranges.len(),
            ds.dynamic_partition_access.is_some(),
        ) {
            return false;
        }
        // A partitioned table can't use `_tidb_rowid` for a point get unless
        // one partition is explicitly specified.
        if path.is_int_handle_path && !ds.pk_is_handle() && ds.partition_names.len() != 1 {
            return false;
        }
    }
    // Unique indexes can have duplicated NULL rows.
    ranges.iter().all(tidb_ranger::types::Range::is_point_non_nullable)
}

/// Whether the task `prop` asks for reads as many times as `path` does.
fn read_type_matches(prop: &PhysicalProperty, path: &AccessPath) -> bool {
    match prop.task_tp {
        TaskType::CopMultiRead => path.is_single_scan != Some(true),
        TaskType::CopSingleRead => path.is_single_scan == Some(true),
        _ => true,
    }
}

/// `Init` of both point plans: the DataSource's schema with the columns its
/// virtual ones read, and at most one row per key.
fn new_point_base(
    ds: &DataSource,
    path: &AccessPath,
    plan_type: &'static str,
    ctx: &DispatchContext<'_>,
) -> BasePhysicalPlan {
    let mut base = BasePhysicalPlan::new(ctx.allocator, plan_type, ds.base.base.query_block_offset());
    if let Some(reason) = &path.noncacheable_reason {
        base.base.set_noncacheable_reason(reason.clone());
    }
    base.base.set_schema(ds.base.base.schema().cloned().map(|mut schema| {
        expand_virtual_column_schema(&mut schema);
        schema
    }));
    let keys = path.ranges.len() as f64;
    let access_cnt = path.count_after_access().map_or(keys, |count| count.min(keys));
    base.base.set_stats_shared(
        ds.table_stats
            .as_ref()
            .or_else(|| ds.base.base.stats_shared())
            .map(|stats| stats.scale_by_expect_cnt(access_cnt, ctx.session.scale_ndv_skew_ratio)),
    );
    base
}

/// The columns the point plan's cost reads (Go `SetAccessCols`).
fn point_access_cols(ds: &DataSource, path: &AccessPath) -> PointAccessCols {
    if path.is_int_handle_path {
        PointAccessCols::Row(ds.table_columns.clone())
    } else if path.is_single_scan == Some(true) {
        PointAccessCols::Index(Arc::new(path.idx_cols.iter().map(|(column, _)| column.clone()).collect()))
    } else {
        PointAccessCols::Index(ds.table_columns.clone())
    }
}

/// The access conditions a cached point plan rebuilds its keys from.
fn point_range_rebuild(ds: &DataSource, path: &AccessPath) -> Option<PointRangeRebuild> {
    if path.is_table_path() {
        return table_range_rebuild(ds, path, &path.access_conds).map(PointRangeRebuild::Table);
    }
    if path.access_conds.is_empty() {
        return None;
    }
    let (columns, lengths) = path.idx_cols.iter().cloned().unzip();
    Some(PointRangeRebuild::Index(IndexRangeRebuild::new(path.access_conds.to_vec(), columns, lengths)))
}

/// The id of the secondary index the point plan reads.
fn point_index_id(path: &AccessPath) -> Option<i64> {
    path.index.as_ref().filter(|_| !path.is_table_path()).map(|index| index.read().id)
}

/// The root task over `point` with the conditions its keys do not decide.
fn point_get_task(
    ds: &DataSource,
    prop: &PhysicalProperty,
    path: &AccessPath,
    point: PhysicalPlan,
    ctx: &DispatchContext<'_>,
) -> Task {
    let conditions = if path.index_filters.is_empty() {
        path.table_filters.clone()
    } else {
        path.index_filters.iter().chain(path.table_filters.iter()).cloned().collect()
    };
    let plan = if conditions.is_empty() {
        point
    } else {
        let stats =
            ds.base.base.stats_shared().map(|stats| stats.scale_by_expect_cnt(prop.expected_cnt, ctx.session.scale_ndv_skew_ratio));
        new_selection(ds, ctx, conditions, stats, point)
    };
    Task::root(plan)
}

/// Go `convertToPointGet`.
pub(super) fn convert_to_point_get(
    ds: &DataSource,
    prop: &PhysicalProperty,
    candidate: &CandidatePath<'_>,
    ctx: &DispatchContext<'_>,
) -> Task {
    let path = &*candidate.path;
    if !prop.is_sort_item_empty() && !candidate.match_prop_result.matched()
        || !read_type_matches(prop, path)
        || tidb_metadef::is_mem_db(&tidb_hack::go_to_lower_cow(&ds.db_name))
    {
        return Task::invalid_task();
    }
    let base = new_point_base(ds, path, "Point_Get", ctx);
    if path.is_int_handle_path && table_path_handle(ds).0.is_none() {
        return Task::invalid_task();
    }
    // The executor routes the key to its partition, or a global index does;
    // the named partitions bound where it may be.
    let reads_whole_table = !ds.partition_definition_ids().is_empty() && ds.physical_table_id == ds.table_id();
    let routed = reads_whole_table || (!path.is_table_path() && !ds.partition_names.is_empty());
    let point = PhysicalPlan::PointGet(PlanBox::new(PointGetPlan {
        masking_exprs: None,
        base,
        tbl_info: ds.table_info.clone(),
        table_id: ds.physical_table_id,
        partition: routed
            .then(|| PointGetPartition { names: ds.partition_names.clone(), partition_idx: None }),
        index_id: point_index_id(path),
        access_cols: Some(point_access_cols(ds, path)),
        ranges: path.ranges.clone().into_inner(),
        range_rebuild: point_range_rebuild(ds, path),
        lock: false,
        select_lock: None,
        exec_memo: Default::default(),
    }));
    point_get_task(ds, prop, path, point, ctx)
}

/// Go `convertToBatchPointGet`.
pub(super) fn convert_to_batch_point_get(
    ds: &DataSource,
    prop: &PhysicalProperty,
    candidate: &CandidatePath<'_>,
    ctx: &DispatchContext<'_>,
) -> Task {
    let path = &*candidate.path;
    // A batch point get does not satisfy the order with an extra merge sort.
    let keep_order = !prop.is_sort_item_empty();
    if keep_order && candidate.match_prop_result.result != PhysicalPropMatchResult::Matched
        || !read_type_matches(prop, path)
    {
        return Task::invalid_task();
    }
    let base = new_point_base(ds, path, "Batch_Point_Get", ctx);
    let (handle_column, handle_type) = table_path_handle(ds);
    if path.is_int_handle_path && handle_column.is_none() {
        return Task::invalid_task();
    }
    let ranges = ranges_of_single_partition(
        ds,
        ds.physical_table_id,
        path.ranges.clone().into_inner(),
        get_expr_ctx(Some(ctx.sctx)),
        |table| match (table.pk_handle_offset(), &path.index) {
            (Some(offset), _) if path.is_int_handle_path => vec![offset],
            (_, Some(index)) => {
                index.read().columns.iter_deref().map(|column| column.read().offset as usize).collect()
            }
            _ => Vec::new(),
        },
    );
    let point = PhysicalPlan::BatchPointGet(PlanBox::new(BatchPointGetPlan {
        masking_exprs: None,
        exec_memo: Default::default(),
        base,
        table_id: ds.physical_table_id,
        index_id: point_index_id(path),
        access_cols: Some(point_access_cols(ds, path)),
        ranges,
        unsigned_handle: path.is_int_handle_path && handle_type.is_unsigned(),
        partition_ids: None,
        partition_names: ds.partition_names.clone(),
        range_rebuild: point_range_rebuild(ds, path),
        keep_order,
        desc: prop.sort_items.first().is_some_and(|item| item.desc),
        select_lock: None,
        lock: false,
    }));
    point_get_task(ds, prop, path, point, ctx)
}
