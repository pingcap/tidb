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

//! The physical scans of a DataSource and the filters pushed down onto them,
//! shared by the ordinary converters (`convertToTableScan`,
//! `convertToIndexScan`) and the index join's inner builders
//! (`constructDS2TableScanTask`, `constructDS2IndexScanTask`).

use tidb_hack::shared::Shared;
use tidb_expr::expression::{Expression, SharedConditions};
use tidb_expr::schema::Schema;
use tidb_kv::store_type::StoreType;
use tidb_planner_cardinality::derive_stats::ScaleByExpectCnt;
use tidb_planner_core_base::PlanError;
use tidb_planner_core_operator_logicalop::data_source_paths::{
    ResolvedTableDescriptor, ResolvedTableScanKind, TableScanExplainIdSuffix,
};
use tidb_planner_core_operator_logicalop::DataSource;
use tidb_planner_core_operator_physicalop::enforce::push_down_reporter;
use tidb_planner_core_operator_physicalop::pushdown::{
    split_pushable_filters, split_scan_filters, split_virtual_column_filters,
};
use tidb_planner_core_operator_physicalop::task::CopTask;
use tidb_planner_core_operator_physicalop::tiflash_predicate_push_down;
use tidb_planner_core_operator_physicalop::{
    BasePhysicalPlan, PhysicalIndexScan, PhysicalPlan, PhysicalSelection, PhysicalTableScan, PlanBox,
};
use tidb_planner_property::stats_info::StatsInfo;
use tidb_planner_util::path::AccessPath;
use tidb_ranger::types::SharedRanges;

use super::dispatch::{add_selection_condition_for_global_index, data_source_handle_cols, DispatchContext};
use super::convert_index_merge::{data_source_column_infos, index_scan_schema};

/// The descriptor a TiKV scan of `ds` lowers from.
pub(super) fn table_descriptor(ds: &DataSource, scan_kind: ResolvedTableScanKind) -> ResolvedTableDescriptor {
    ResolvedTableDescriptor::new(
        ds.physical_table_id,
        ds.is_common_handle(),
        scan_kind,
        TableScanExplainIdSuffix::IncludePlanId,
    )
}

/// `PhysicalTableScan{...}.Init(ds.SCtx(), ds.QueryBlockOffset())` with the
/// fields every table scan of `ds` takes from it, over `ranges`; the caller
/// sets the rest. Every field is written once here: a default to update from
/// would build lists only to drop them.
pub(super) fn new_physical_table_scan(
    ds: &DataSource,
    ranges: SharedRanges,
    ctx: &DispatchContext<'_>,
) -> PhysicalTableScan {
    let mut base = BasePhysicalPlan::new(ctx.allocator, "TableScan", ds.base.base.query_block_offset());
    base.base.set_schema_shared(ds.base.base.schema_shared().cloned());
    PhysicalTableScan {
        base,
        table: ds.table_info.clone(),
        columns: ds.columns.clone(),
        table_as_name: ds.table_as_name.clone(),
        db_name: ds.db_name.clone(),
        table_name: ds.table_name(),
        physical_table_id: ds.physical_table_id,
        is_partition: ds.partition_def_idx.is_some(),
        dynamic_partition_access: ds.dynamic_partition_access.clone(),
        tbl_cols: ds.table_columns.clone(),
        tbl_col_hists: ds.tbl_col_hists.clone(),
        store_type: StoreType::TiKv,
        handle_cols: data_source_handle_cols(ds),
        is_temporary: ds.is_temporary(),
        // Go `UsedStatsInfo = GetUsedStatsInfo(false).GetUsedInfo(id)`.
        used_stats_info: ctx.used_stats_recorder.and_then(|recorder| recorder.used_info(ds.physical_table_id)),
        table_scan_penalty: ds.table_scan_penalty_input(),
        resolved_descriptor: Some(table_descriptor(ds, ResolvedTableScanKind::RowId)),
        ranges,
        handle_idx: Vec::new(),
        is_mpp_or_batch_cop: false,
        keep_order: false,
        desc: false,
        skip_scan: false,
        skip_scan_prefix_column_count: 0,
        skip_scan_hinted: false,
        group_by_col_idxs: Vec::new(),
        grouped_ranges: Vec::new(),
        by_items: Vec::new(),
        access_condition: Default::default(),
        range_info: String::new(),
        tikv_pushdown: None,
        plan_part_info: None,
        filter_condition: Default::default(),
        late_materialization_filter_condition: Vec::new(),
        late_materialization_selectivity: 0.0,
        used_columnar_indexes: Vec::new(),
        runtime_filter_list: Vec::new(),
        prop: None,
    }
}

/// The table side of an index lookup, which reads by the handles the index
/// side finds. Only its `StatsVersion` is known here: `FinishIndexPlan` fills
/// in the rest.
pub(super) fn new_lookup_table_scan(ds: &DataSource, ctx: &DispatchContext<'_>) -> PhysicalTableScan {
    let mut ts = new_physical_table_scan(ds, Default::default(), ctx);
    let stats_version = ds.table_stats.as_deref().map_or(0, StatsInfo::stats_version);
    ts.base.base.set_stats(Some(StatsInfo::new(0.0, []).with_stats_version(stats_version)));
    ts
}

/// A lookup over a common-handle table returns every handle column: the ones
/// the DataSource's schema lacks join the table scan. Reports whether any
/// did, which a projection above then removes (`NeedExtraProj`).
pub(super) fn append_common_handle_cols(ds: &DataSource, ts: &mut PhysicalTableScan) -> bool {
    let mut schema = ts.base.base.schema().cloned().unwrap_or_default();
    let output_width = schema.columns.len();
    for column in &ds.common_handle_cols {
        if schema.column_index(column) < 0 {
            schema.columns.push(column.clone());
            ts.columns.push(tidb_model::GoShared::new(column.to_info()));
        }
    }
    let appended = schema.columns.len() > output_width;
    if appended {
        ts.base.base.set_schema(Some(schema));
    }
    appended
}

/// Go `PhysicalTableScan.AppendExtraHandleCol(ds)`: the handle column a
/// keep-order lookup reads, and whether it had to be added to the scan.
pub(super) fn append_extra_handle_col(
    ds: &DataSource,
    ctx: &DispatchContext<'_>,
    ts: &mut PhysicalTableScan,
) -> (tidb_expr::column::Column, bool) {
    let next_id = ts
        .base
        .base
        .schema()
        .map_or(0, |schema| schema.columns.iter().map(|column| column.unique_id).max().unwrap_or(0))
        + 1;
    ts.append_extra_handle_col(&ds.handle_cols, || {
        let mut extra = tidb_expr::column::Column::new(
            ctx.column_ids.map_or(next_id, |ids| ids.alloc()),
            tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong)
                .with_flags(tidb_datatype::FieldTypeFlags::NOT_NULL | tidb_datatype::FieldTypeFlags::PRI_KEY),
        );
        extra.id = tidb_planner_core_operator_logicalop::data_source::EXTRA_HANDLE_ID;
        extra.orig_name = "_tidb_rowid".into();
        extra
    })
}

/// `PhysicalIndexScan{...}.Init(ds.SCtx(), ds.QueryBlockOffset())` over
/// `path`'s index with `InitSchema` applied, reading `ranges`; the caller sets
/// the order and the statistics. `data_source_schema` is the narrower schema a
/// covered partial index reads (`notNullIndexReaderSchema`).
pub(super) fn new_physical_index_scan(
    ds: &DataSource,
    ctx: &DispatchContext<'_>,
    path: &AccessPath,
    ranges: SharedRanges,
    access_condition: SharedConditions,
    is_double_read: bool,
    data_source_schema: Option<Schema>,
) -> Result<PhysicalIndexScan, PlanError> {
    let index = path.index.as_ref().ok_or_else(|| PlanError::internal("an index scan reads an index path"))?;
    let mut base = BasePhysicalPlan::new(ctx.allocator, "IndexScan", ds.base.base.query_block_offset());
    if let Some(reason) = &path.noncacheable_reason {
        base.base.set_noncacheable_reason(reason.clone());
    }
    let schema = index_scan_schema(ds, index, path, ctx, is_double_read, data_source_schema.as_ref())?;
    base.base.set_schema(Some(Schema::new(schema.clone())));
    let (idx_cols, idx_col_lens) = path.idx_cols.iter().cloned().unzip();
    let (index_id, index_name) = {
        let info = index.read();
        (info.id, info.name.original_name())
    };
    Ok(PhysicalIndexScan {
        base,
        table: ds.table_info.clone(),
        index: Some(index.clone()),
        index_id,
        index_name,
        columns: data_source_column_infos(ds),
        // Go `InitSchema`'s `p.NeedCommonHandle = p.Table.IsCommonHandle`.
        need_common_handle: ds.is_common_handle(),
        physical_table_id: ds.physical_table_id,
        is_partition: ds.partition_def_idx.is_some(),
        dynamic_partition_access: ds.dynamic_partition_access.clone(),
        tbl_col_hists: ds.tbl_col_hists.clone(),
        table_as_name: ds.table_as_name.clone(),
        db_name: ds.db_name.clone(),
        // Go `getPlanCostVer24PhysicalIndexScan` prices the scan's own
        // physical schema.
        cost_columns: schema,
        data_source_schema: data_source_schema.or_else(|| ds.base.base.schema().cloned()).map(Box::new),
        idx_cols,
        idx_col_lens,
        pk_is_handle_col: ds.pk_is_handle().then(|| ds.handle_cols.first().cloned()).flatten(),
        is_temporary: ds.is_temporary(),
        used_stats_info: ctx.used_stats_recorder.and_then(|recorder| recorder.used_info(ds.physical_table_id)),
        ranges,
        access_condition,
        keep_order: false,
        desc: false,
        skip_scan: false,
        skip_scan_prefix_column_count: 0,
        skip_scan_hinted: false,
        group_by_col_idxs: Vec::new(),
        nulls_high_col_idxs: Vec::new(),
        grouped_ranges: Vec::new(),
        by_items: Vec::new(),
        range_info: String::new(),
        covering_ranges: Vec::new(),
        tikv_pushdown: None,
        prop: None,
    })
}

/// `PhysicalSelection{Conditions: conditions}.Init(ctx, stats, offset)` over
/// `child`.
pub(super) fn new_selection(
    ds: &DataSource,
    ctx: &DispatchContext<'_>,
    conditions: SharedConditions,
    stats: Option<Shared<StatsInfo>>,
    child: PhysicalPlan,
) -> PhysicalPlan {
    let mut base = BasePhysicalPlan::new(ctx.allocator, "Selection", ds.base.base.query_block_offset());
    base.base.set_schema_shared(child.schema_shared().cloned());
    base.base.set_stats_shared(stats);
    base.set_children(vec![child]);
    PhysicalPlan::Selection(PlanBox::new(PhysicalSelection { base, conditions, from_data_source: false }))
}

/// The conditions of Go `PhysicalTableScan.BuildPushedDownSelection`: of the
/// filters `ts` was given, a TiFlash scan takes some for late
/// materialization and leaves the Selection above it the rest.
pub(super) fn pushed_down_selection_conditions(
    ts: &mut PhysicalTableScan,
    ds: &DataSource,
    ctx: &DispatchContext<'_>,
) -> SharedConditions {
    if ts.store_type != StoreType::TiFlash || ts.filter_condition.is_empty() {
        return ts.filter_condition.clone();
    }
    let table_stats = ds.table_stats.as_deref().or_else(|| ds.base.base.stats_info());
    tiflash_predicate_push_down::handle_tiflash_predicate_push_down(
        ts,
        table_stats.and_then(StatsInfo::hist_coll).map_or(0, |hist_coll| hist_coll.realtime_count),
        &ds.ast_index_hints,
        ctx.enable_late_materialization,
        &ds.tiflash_lm_filter_column_ids,
        &|conditions| {
            crate::stats::analyzed_filter_selectivity_with_evaluator(
                table_stats?,
                conditions,
                &ctx.estimator_options,
                ctx.expression_evaluator,
            )
        },
        ctx.skew_ratio,
    );
    tiflash_predicate_push_down::conditions_after_late_materialization(ts).into()
}

/// Go `addPushedDownSelection4PhysicalTableScan`: the filters the storage
/// cannot evaluate join the task's `RootTaskConds`, the others stay in
/// `ts.FilterCondition` and in the Selection over the scan. `stats` is that
/// Selection's, unless some filter stayed at the root.
pub(super) fn add_pushed_down_selection_4_physical_table_scan(
    mut ts: PhysicalTableScan,
    cop: &mut CopTask,
    ds: &DataSource,
    stats: Option<Shared<StatsInfo>>,
    ctx: &DispatchContext<'_>,
) {
    let (pushed, root_task_conds) = split_scan_filters(
        std::mem::take(&mut ts.filter_condition),
        ts.store_type,
        &ctx.expr_pushdown_blacklist,
        &push_down_reporter(ctx.mpp_warning_sink),
    );
    // Large IN lists an index join's probe side keeps were collected before.
    cop.root_task_conds.extend(root_task_conds);
    ts.filter_condition = pushed;
    let pushed = pushed_down_selection_conditions(&mut ts, ds, ctx);
    let scan = PhysicalPlan::TableScan(PlanBox::new(ts));
    let plan = if pushed.is_empty() {
        scan
    } else {
        let stats = if cop.root_task_conds.is_empty() {
            stats
        } else {
            ctx.pushed_filter_stats(ds, scan.stats_info(), &pushed)
        };
        new_selection(ds, ctx, pushed, stats, scan)
    };
    cop.table_plan = Some(plan);
}

/// The `AccessPath` fields `addPushedDownSelection4PhysicalIndexScan` reads.
pub(super) struct IndexScanFilters {
    pub(super) index_filters: SharedConditions,
    pub(super) table_filters: SharedConditions,
    pub(super) count_after_index: f64,
    pub(super) count_after_access: f64,
}

/// Go `addPushedDownSelection4PhysicalIndexScan`: places the index filters
/// over the index scan and the table filters over the lookup's table side
/// (`cop.table_plan`, set for a double read), and collects the ones TiKV
/// cannot evaluate in `RootTaskConds`. `final_stats` is the table
/// Selection's, unless some filter stayed at the root.
pub(super) fn add_pushed_down_selection_4_physical_index_scan(
    is: PhysicalIndexScan,
    cop: &mut CopTask,
    ds: &DataSource,
    filters: IndexScanFilters,
    final_stats: Option<Shared<StatsInfo>>,
    ctx: &DispatchContext<'_>,
) {
    let (table_conds, root_task_conds) = split_virtual_column_filters(filters.table_filters);
    cop.root_task_conds.extend(root_task_conds);
    // One `util.GetPushDownCtx` reports both splits' refusals.
    let report = push_down_reporter(ctx.mpp_warning_sink);
    let (index_conds, root_task_conds) =
        split_pushable_filters(filters.index_filters, StoreType::TiKv, &ctx.expr_pushdown_blacklist, &report);
    cop.root_task_conds.extend(root_task_conds);
    let table_conds = if cop.table_plan.is_some() {
        let (table_conds, root_task_conds) =
            split_pushable_filters(table_conds, StoreType::TiKv, &ctx.expr_pushdown_blacklist, &report);
        cop.root_task_conds.extend(root_task_conds);
        table_conds
    } else {
        // A covering index's leftover filter (an unsigned handle's, which
        // the index key cannot decide) stays above the reader.
        cop.root_task_conds.extend(table_conds);
        SharedConditions::default()
    };

    let partition_filter = is
        .index
        .as_ref()
        .and_then(|index| add_selection_condition_for_global_index(ctx.allocator, ds, index, is.base.base.schema()));
    let index_conds: SharedConditions = match partition_filter {
        Some(filter) => index_conds.into_iter().chain(std::iter::once::<Expression>(filter)).collect(),
        None => index_conds,
    };
    let scan = PhysicalPlan::IndexScan(PlanBox::new(is));
    let index_plan = if index_conds.is_empty() {
        scan
    } else {
        let selectivity = if filters.count_after_access > 0.0 {
            filters.count_after_index / filters.count_after_access
        } else {
            0.0
        };
        let count = scan.stats_info().map_or(0.0, StatsInfo::row_count) * selectivity;
        let stats = ds.table_stats.as_ref().map(|stats| stats.scale_by_expect_cnt(count, ctx.skew_ratio));
        new_selection(ds, ctx, index_conds, stats, scan)
    };
    cop.index_plan = Some(index_plan);

    if !table_conds.is_empty() {
        cop.finish_index_plan();
        if let Some(table_plan) = cop.table_plan.take() {
            let stats = if cop.root_task_conds.is_empty() {
                final_stats
            } else {
                ctx.pushed_filter_stats(ds, table_plan.stats_info(), &table_conds)
            };
            cop.table_plan = Some(new_selection(ds, ctx, table_conds, stats, table_plan));
        }
    }
}
