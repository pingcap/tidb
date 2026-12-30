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

//! The index merges of a DataSource (Go `find_best_task.go`'s
//! `convertToIndexMergeScan`): the partial scans, the table scan that reads
//! the handles they find, and the filters between them.

use tidb_model::TableInfoHolder;
use tidb_hack::shared::Shared;
use tidb_expr::expression::{Expression, SharedConditions};
use tidb_expression_aggregation::ByItems;
use tidb_planner_cardinality::derive_stats::ScaleByExpectCnt;
use tidb_planner_core_base::PlanError;
use tidb_planner_core_operator_logicalop::DataSource;
use tidb_planner_core_operator_physicalop::enforce::push_down_reporter;
use tidb_planner_core_operator_physicalop::pushdown::{extract_filters_for_index_merge, split_index_merge_table_filters};
use tidb_planner_core_operator_physicalop::task::{CopTask, IndexMergeOrder, Task};
use tidb_planner_core_operator_physicalop::{PhysicalPlan, PhysicalTableScan, PlanBox};
use tidb_planner_property::stats_info::StatsInfo;
use tidb_planner_property::{PhysicalPropMatchResult, PhysicalProperty, SortItem, TaskType};
use tidb_planner_util::path::AccessPath;

use super::convert_scan::{
    add_extra_phys_tbl_id, add_extra_phys_tbl_id_to_table_scan, get_original_physical_index_scan,
    get_original_physical_table_scan, prunes_partitions_dynamically,
};
use super::dispatch::{add_selection_condition_for_global_index, DispatchContext};
use super::match_property::OrderMatch;
use super::scan::{new_physical_table_scan, new_selection};
use super::skyline_pruning::CandidatePath;
use crate::access_path::ordinary::filter_selectivity;

/// Go `convertToIndexMergeScan`: the task of a merge whose partial paths are
/// all determined. A task other than the root one cannot take filters TiKV
/// does not evaluate.
pub(super) fn convert_to_index_merge_scan(
    ds: &DataSource,
    prop: &PhysicalProperty,
    candidate: &CandidatePath<'_>,
    accesses_commit_ts: bool,
    ctx: &mut DispatchContext<'_>,
) -> Result<Task, PlanError> {
    let path = &*candidate.path;
    let sorted = !prop.is_sort_item_empty();
    let is_root = prop.task_tp == TaskType::Root;
    if accesses_commit_ts
        || prop.is_flash_prop()
        || prop.task_tp == TaskType::CopSingleRead
        || (sorted && !candidate.match_prop_result.matched())
        // The order cannot be pushed to an intersection's index side yet.
        || (sorted && path.index_merge_is_intersection)
    {
        return Ok(Task::invalid_task());
    }
    let mut refused_for_test = false;
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/planner/core/forceIndexMergeKeepOrder", |_| {
        refused_for_test = !path.index_merge_is_intersection && !sorted;
    });
    if refused_for_test {
        return Ok(Task::invalid_task());
    }

    // An ordered union consumes all partial scans before its first lookup:
    // only a cop task without residual table filters can embed the parent's
    // limit. The table lookups can still stop early.
    let unlimited_prop = (sorted && prop.expected_cnt < f64::MAX && (is_root || !path.table_filters.is_empty()))
        .then(|| PhysicalProperty { expected_cnt: f64::MAX, ..prop.clone_essential_fields() });
    let partial_scan_prop = unlimited_prop.as_ref().unwrap_or(prop);
    let advisory_prop = candidate.match_with_advisory_sort_items.then(|| {
        let mut advisory = prop.clone_essential_fields();
        advisory.sort_items.clone_from(&prop.advisory_sort_items);
        advisory
    });

    let mut partial_plans = Vec::with_capacity(path.partial_index_paths.len());
    let mut root_task_conds = Vec::new();
    let not_matched = OrderMatch::NOT_MATCHED;
    for (position, partial_path) in path.partial_index_paths.iter().enumerate() {
        let order = candidate.partial_path_match_results.get(position).unwrap_or(&not_matched);
        // Under advisory sort items a matching partial path matches those.
        let effective_prop = advisory_prop.as_ref().filter(|_| order.matched()).unwrap_or(partial_scan_prop);
        if partial_path.is_table_path() {
            partial_plans.push(convert_to_partial_table_scan(ds, effective_prop, partial_path, order, ctx)?);
            continue;
        }
        let (plan, remaining_filters) = convert_to_partial_index_scan(ds, effective_prop, partial_path, order, ctx)?;
        if !is_root && !remaining_filters.is_empty() {
            return Ok(Task::invalid_task());
        }
        partial_plans.push(plan);
        root_task_conds.extend(remaining_filters);
    }

    let mut total_row_count = path.count_after_access().unwrap_or(0.0);
    // Add an arbitrary tolerance factor to account for comparison with
    // floating point.
    let ds_rows = ds.base.base.stats_info().map_or(0.0, StatsInfo::row_count);
    if prop.expected_cnt + tidb_planner_core_cost::TOLERANCE_FACTOR < ds_rows {
        total_row_count *= prop.expected_cnt / ds_rows;
    }
    let keep_order = candidate.match_prop_result.result == PhysicalPropMatchResult::Matched;
    let mut cop = CopTask {
        phys_plan_part_info: Some(ctx.phys_plan_part_info(ds)),
        idx_merge_part_plans: partial_plans,
        keep_order,
        idx_merge_is_intersection: path.index_merge_is_intersection,
        idx_merge_access_mv_index: path.index_merge_access_mv_index,
        idx_merge_mv_covered_conds: path.index_merge_mv_covered_conds.clone(),
        idx_merge_order: Some(IndexMergeOrder {
            advisory: candidate.match_with_advisory_sort_items,
            partial_matches: candidate.partial_path_match_results.iter().map(|order| order.result).collect(),
            by_items: reader_by_items(ds, &prop.sort_items),
        }),
        common_handle_cols: ds.common_handle_cols.clone(),
        ..CopTask::default()
    };
    if can_build_single_mv_index_only_index_merge(ds, path, ctx) {
        // Without a table side the table filters are evaluated at the root.
        root_task_conds.extend(path.table_filters.iter().cloned());
    } else {
        let table_side = build_index_merge_table_scan(ds, &path.table_filters, total_row_count, keep_order, ctx);
        if !is_root && !table_side.remaining_filters.is_empty() {
            return Ok(Task::invalid_task());
        }
        root_task_conds.extend(table_side.remaining_filters);
        if table_side.more_column {
            cop.need_extra_proj = true;
            cop.origin_schema = ds.base.base.schema().cloned();
        }
        cop.table_plan = Some(table_side.plan);
    }
    cop.stats_context = ctx.task_stats_context(ds, &root_task_conds);
    cop.root_task_conds = root_task_conds;
    // A pure table scan can still take what the parent pushes to the index
    // side, such as a Limit.
    cop.index_plan_finished = is_root || !matches!(cop.table_plan.as_ref(), Some(PhysicalPlan::TableScan(_)));
    let task = Task::Cop(Box::new(cop));
    if is_root {
        return task.into_root_task_in(ctx.allocator, ctx.expression_evaluator, Some(ctx.sctx));
    }
    Ok(task)
}

/// The order the reader's handles are merged in, over the table's columns.
fn reader_by_items(ds: &DataSource, sort_items: &[SortItem]) -> Vec<ByItems> {
    sort_items
        .iter()
        .map(|item| {
            let column =
                ds.table_columns.iter().find(|column| column.unique_id == item.col.unique_id).unwrap_or(&item.col);
            ByItems::new(Expression::Column(column.clone()), item.desc)
        })
        .collect()
}

/// The order a matching partial scan keeps (Go `convertToIndexMergeScan`'s
/// `byItems`). Each partial index has its own generated-column ids, so an
/// index scan orders by the columns that matched `prop`.
fn partial_scan_by_items(prop: &PhysicalProperty, path: &AccessPath, order: &OrderMatch) -> Vec<ByItems> {
    let matched_cols = if path.is_table_path() { &[][..] } else { &order.matched_cols[..] };
    prop.sort_items
        .iter()
        .enumerate()
        .map(|(position, item)| {
            let column = matched_cols.get(position).unwrap_or(&item.col);
            ByItems::new(Expression::Column(column.clone()), item.desc)
        })
        .collect()
}

/// Go `convertToPartialTableScan`: a partial scan reading the handles of
/// the rows in `path`'s ranges.
fn convert_to_partial_table_scan(
    ds: &DataSource,
    prop: &PhysicalProperty,
    path: &AccessPath,
    order: &OrderMatch,
    ctx: &DispatchContext<'_>,
) -> Result<PhysicalPlan, PlanError> {
    let (mut ts, row_count) = get_original_physical_table_scan(ds, prop, path, order.matched(), ctx);
    // Go `overwritePartialTableScanSchema`.
    let handle_columns = partial_handle_columns(ds, ctx)?;
    ts.columns = schema_column_infos(ds, &handle_columns).into();
    let schema = tidb_expr::schema::Schema::new(handle_columns);
    // Only the filters over what the scan reads remain effective.
    let conditions: SharedConditions = std::mem::take(&mut ts.filter_condition)
        .into_iter()
        .filter(|condition| {
            !tidb_expr::expr_util::has_column_with_condition(condition, &|column| schema.column_index(column) < 0)
        })
        .collect();
    ts.base.base.set_schema(Some(schema));
    if order.matched() {
        if prunes_partitions_dynamically(ds) {
            add_extra_phys_tbl_id_to_table_scan(ctx, &mut ts);
        }
        ts.by_items = partial_scan_by_items(prop, path, order);
        ts.grouped_ranges.clone_from(&order.grouped_ranges);
        ts.group_by_col_idxs.clone_from(&order.group_by_col_idxs);
    }
    ts.filter_condition = conditions.clone();
    let stats = selection_stats(ds, ts.base.base.stats_shared(), &conditions, row_count, ctx);
    let scan = PhysicalPlan::TableScan(PlanBox::new(ts));
    Ok(if conditions.is_empty() { scan } else { new_selection(ds, ctx, conditions, stats, scan) })
}

/// `input.ScaleByExpectCnt(selectivity of conditions * row_count)`.
fn selection_stats(
    ds: &DataSource,
    input: Option<&Shared<StatsInfo>>,
    conditions: &[Expression],
    row_count: f64,
    ctx: &DispatchContext<'_>,
) -> Option<Shared<StatsInfo>> {
    if conditions.is_empty() {
        return None;
    }
    let selectivity = filter_selectivity(ds, conditions, &ctx.access_path_derivation_context());
    input.map(|stats| stats.scale_by_expect_cnt(selectivity * row_count, ctx.session.scale_ndv_skew_ratio))
}

/// Go `ConvertToPartialIndexScan`: a partial scan of `path`'s index with the
/// index filters TiKV evaluates, and the filters it does not.
fn convert_to_partial_index_scan(
    ds: &DataSource,
    prop: &PhysicalProperty,
    path: &AccessPath,
    order: &OrderMatch,
    ctx: &DispatchContext<'_>,
) -> Result<(PhysicalPlan, Vec<Expression>), PlanError> {
    let mut is = get_original_physical_index_scan(ds, prop, path, order.matched(), false, None, ctx)?;
    let index = path.index.as_ref().ok_or_else(|| PlanError::internal("a partial index scan reads an index path"))?;
    if order.matched() {
        if !index.read().global && prunes_partitions_dynamically(ds) {
            add_extra_phys_tbl_id(ctx, &mut is.base, &mut is.columns);
        }
        // The merge sort between partitions or range groups.
        is.by_items = partial_scan_by_items(prop, path, order);
        is.grouped_ranges.clone_from(&order.grouped_ranges);
        is.group_by_col_idxs.clone_from(&order.group_by_col_idxs);
    }
    // The DataSource's schema has no partition id column, so the filter over
    // a global index's partitions belongs to the storage.
    let partition_filter = add_selection_condition_for_global_index(ctx.allocator, ds, index, is.base.base.schema());
    let index_conds: Vec<Expression> = path.index_filters.iter().cloned().chain(partition_filter).collect();
    let row_count = is.base.base.stats_info().map_or(0.0, StatsInfo::row_count);
    let scan = PhysicalPlan::IndexScan(PlanBox::new(is));
    if index_conds.is_empty() {
        return Ok((scan, Vec::new()));
    }
    let (pushed_filters, remaining_filters) = extract_filters_for_index_merge(
        index_conds,
        ctx.sctx.expr_pushdown_blacklist(),
        &push_down_reporter(Some(ctx.sctx)),
    );
    let count_after_access = path.count_after_access().unwrap_or(0.0);
    let selectivity = if count_after_access > 0.0 {
        path.count_after_index.unwrap_or(count_after_access) / count_after_access
    } else {
        0.0
    };
    let stats = StatsInfo::new(row_count * selectivity, [])
        .with_stats_version(ds.table_stats.as_deref().map_or(0, StatsInfo::stats_version));
    // The Selection is there even when it keeps no condition.
    Ok((new_selection(ds, ctx, pushed_filters.into(), Some(stats.into()), scan), remaining_filters))
}

/// What Go `BuildIndexMergeTableScan` returns.
struct IndexMergeTableSide {
    plan: PhysicalPlan,
    /// The filters TiKV cannot evaluate.
    remaining_filters: Vec<Expression>,
    /// Whether the scan reads columns the DataSource does not return.
    more_column: bool,
}

/// Go `BuildIndexMergeTableScan`: the scan of the rows whose handles the
/// partial scans found, with the filters TiKV evaluates.
fn build_index_merge_table_scan(
    ds: &DataSource,
    table_filters: &[Expression],
    total_row_count: f64,
    match_prop: bool,
    ctx: &DispatchContext<'_>,
) -> IndexMergeTableSide {
    let mut ts = new_physical_table_scan(ds, Default::default(), ctx);
    ts.handle_cols = set_index_merge_table_scan_handle_cols(ds, ctx);
    ts.base
        .base
        .set_stats_shared(ds.table_stats.as_ref().map(|stats| stats.scale_by_expect_cnt(total_row_count, ctx.session.scale_ndv_skew_ratio)));
    let (pushed_filters, remaining_filters) = split_index_merge_table_filters(
        table_filters.to_vec(),
        ctx.sctx.expr_pushdown_blacklist(),
        &push_down_reporter(Some(ctx.sctx)),
    );
    // An ordered merge reads the columns it sorts and routes by.
    let more_column = match_prop && append_index_merge_scan_columns(ds, ctx, &mut ts);
    let stats = selection_stats(ds, ts.base.base.stats_shared(), &pushed_filters, total_row_count, ctx);
    let scan = PhysicalPlan::TableScan(PlanBox::new(ts));
    let plan = if pushed_filters.is_empty() {
        scan
    } else {
        new_selection(ds, ctx, pushed_filters.into(), stats, scan)
    };
    IndexMergeTableSide { plan, remaining_filters, more_column }
}

/// Go `canBuildSingleMVIndexOnlyIndexMerge`: a union index merge over one
/// multi-valued partial path that covers every predicate and every selected
/// column needs no table side. Limited to a plain EXPLAIN until the executor
/// supports it.
fn can_build_single_mv_index_only_index_merge(ds: &DataSource, path: &AccessPath, ctx: &DispatchContext<'_>) -> bool {
    if !ctx.sctx.in_explain_stmt() || ctx.sctx.in_explain_analyze_stmt() || path.index_merge_is_intersection || !path.index_merge_access_mv_index {
        return false;
    }
    let [partial] = &path.partial_index_paths[..] else {
        return false;
    };
    let Some(index) = partial.index_info().filter(|index| index.read().mv_index) else {
        return false;
    };
    // Requirement 1: all predicates are covered by the partial index path.
    if !path.table_filters.is_empty() {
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
pub(super) fn set_index_merge_table_scan_handle_cols(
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
        return super::dispatch::common_handle_cols(ds, columns.into());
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
        .map(|column| match column.id {
            tidb_planner_core_operator_logicalop::data_source::EXTRA_HANDLE_ID => {
                tidb_model::GoShared::new(tidb_model::ColumnInfo::new_extra_handle_col_info())
            }
            id => ds
                .table_info
                .as_ref()
                .and_then(|table| table.read().columns.iter_deref().find(|info| info.read().id == id))
                .map_or_else(
                    || tidb_model::GoShared::new(column.to_info()),
                    |info| tidb_model::GoShared::new(info.read().clone()),
                ),
        })
        .collect()
}

/// Go `BuildIndexMergeTableScan`'s ordered-scan columns: the handle the merge
/// orders by (absent from the schema when column pruning dropped it) and the
/// partition id. Reports whether any column was added.
fn append_index_merge_scan_columns(
    ds: &DataSource,
    ctx: &DispatchContext<'_>,
    ts: &mut PhysicalTableScan,
) -> bool {
    let Some(mut schema) = ts.base.base.schema().cloned() else {
        return false;
    };
    let original_len = schema.columns.len();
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
                    }
                }
            }
        }
    } else if let Some(handle_cols) = &ts.handle_cols {
        let handle = handle_cols.get_col(0);
        if !contains(&schema, handle) {
            schema.columns.push(handle.clone());
        }
    } else if let Some(column) = ds.table_columns.first().filter(|_| ds.is_cluster_table) {
        // A cluster table without a handle uses its first column, as
        // `preferKeyColumnFromTable` does.
        if !contains(&schema, column) {
            schema.columns.push(column.clone());
        }
    }
    let mut added = schema.columns.len() > original_len;
    // Go appends each added column's info to `ts.Columns`.
    ts.columns.extend(schema_column_infos(ds, &schema.columns[original_len..]));
    ts.base.base.set_schema(Some(schema));
    // The merge routes each row to its partition.
    if prunes_partitions_dynamically(ds) {
        added |= add_extra_phys_tbl_id_to_table_scan(ctx, ts);
    }
    added
}

pub(super) fn data_source_column_infos(ds: &DataSource) -> Vec<tidb_model::GoShared<tidb_model::ColumnInfo>> {
    ds.columns.iter().map(|column| tidb_model::GoShared::new(column.read().clone())).collect()
}

/// Go `ConvertToPartialIndexScan`'s `InitSchema` over a merge partial's
/// path: always a double read.
#[cfg(test)]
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
        if let Some(column) = ds.un_mutable_int_handle() {
            return Ok(vec![column.clone()]);
        }
        return Err(PlanError::internal(
            "index merge has no primary handle column",
        ));
    }
    if ds.is_cluster_table {
        // A cluster table is a memory table without `_tidb_rowid`.
        return Ok(ds.base.base.schema().and_then(|schema| schema.columns.first().cloned()).into_iter().collect());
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

    /// The task of `path` for `prop`, its partial paths determined by the
    /// property as a search determines them.
    fn merge_task(ds: &DataSource, path: &AccessPath, prop: &PhysicalProperty, ctx: &mut DispatchContext<'_>) -> Task {
        let candidates = super::super::skyline_pruning::skyline_pruning(ds, &[path], prop, ctx);
        let [candidate] = &candidates[..] else {
            return Task::invalid_task();
        };
        convert_to_index_merge_scan(ds, prop, candidate, false, ctx).unwrap()
    }

    /// The task of the first OR index merge of `ds`.
    fn or_index_merge_task(ds: &DataSource, prop: &PhysicalProperty, ctx: &mut DispatchContext<'_>) -> Option<Task> {
        let paths = generate_or_index_merge(ds, &ctx.access_path_derivation_context()).unwrap();
        paths.first().map(|path| merge_task(ds, path, prop, ctx))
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
                })].into(),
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
                .with_hist_coll(tidb_planner_property::stats_info::loaded_hist_coll_for_test(true, 1000, 0, [], [])).into(),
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
        let sctx = tidb_sessionctx::StmtContext::for_query();
        let mut ctx = DispatchContext::new(&sctx, &allocator, &coster).with_column_ids(&column_ids);
        // A merge that keeps its cop task.
        let double_read = PhysicalProperty { task_tp: TaskType::CopMultiRead, ..Default::default() };
        let advisory = PhysicalProperty { task_tp: TaskType::CopMultiRead, ..advisory };
        let mut unhinted = ds.clone();
        unhinted.index_merge_hints.clear();
        assert!(or_index_merge_task(&unhinted, &double_read, &mut ctx).is_none_or(|task| task.invalid()),
            "Go builds no union whose branches all use one index");
        let must_not_evaluate =
            |_: &Expression| -> Result<tidb_datatype::Datum, tidb_exprctx::EvalError> {
                panic!("physical property search must consume logical ranges")
            };
        // Go recomputes OR cardinality after choosing property-compatible
        // alternatives. That statistics pass can evaluate constants; it must
        // still retain the logical alternatives and allocate no physical plan.
        let before_convergence = allocator.current();
        let paths = derived_source.possible_paths().unwrap().collect::<Vec<_>>();
        let candidates =
            super::super::skyline_pruning::skyline_pruning(derived_source, &paths, &advisory, &mut ctx);
        assert_eq!(candidates.len(), 1);
        assert_eq!(allocator.current(), before_convergence,
            "merge convergence must finish before physical allocation");
        let retained_union = paths[0];
        assert!(!retained_union.partial_alternative_index_paths.is_empty());
        for property in [&advisory, &double_read] {
            let task = merge_task(derived_source, retained_union, property, &mut ctx);
            let Task::Cop(cop) = task else {
                panic!("merge conversion must produce a cop task");
            };
            for scan in cop
                .idx_merge_part_plans
                .iter()
                .chain(cop.table_plan.as_ref())
            {
                assert_eq!(
                    scan.stats_info().unwrap().hist_coll().map(std::sync::Arc::as_ptr),
                    derived_source
                        .table_stats
                        .as_deref()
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
        ordinary_source.table_stats = Some(tidb_planner_property::stats_info::StatsInfo::new(1000.0, []).into());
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
        let sctx = tidb_sessionctx::StmtContext::for_query();
        let mut ordinary_context = DispatchContext::new(&sctx, &allocator, &coster)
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
        let sctx = tidb_sessionctx::StmtContext::for_query();
        let mut survivor_context = DispatchContext::new(&sctx, &allocator, &coster)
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
        table_source.table_stats = Some(tidb_planner_property::stats_info::StatsInfo::new(1000.0, []).into());
        table_source.pushed_down_conds = vec![eq(1)].into();
        table_source.all_conds = table_source.pushed_down_conds.clone();
        table_source.index_merge_hints.clear();
        let detached = tidb_model::GoShared::new(table_source.table_indices()[0].read().clone_like_go());
        let mut indexes = table_source.table_indices().to_vec();
        indexes[0] = detached;
        table_source.set_table_indices(indexes);
        table_source.table_indices()[0].write().primary = true;
        table_source.table_indices()[0].write().unique = true;
        table_source.all_possible_access_paths = vec![tidb_planner_util::path::AccessPath::fill_content_for_table_path(tidb_kv::store_type::StoreType::TiKv, true, Some(table_source.table_indices()[0].clone())).into()];
        let mut table = tidb_planner_core_operator_logicalop::LogicalPlan::DataSource(Box::new(table_source));
        table
            .recursive_derive_stats_with_context(&[], &rule_context)
            .unwrap();
        let sctx = tidb_sessionctx::StmtContext::for_query();
        let mut table_context = DispatchContext::new(&sctx, &allocator, &coster)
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
            merge_task(&choices, &alternatives, &advisory, &mut ctx);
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
        assert!(or_index_merge_task(&unavailable_index, &double_read, &mut ctx).is_none());
        let mut local_temporary = ds.clone();
        local_temporary.set_is_local_temporary(true);
        assert!(or_index_merge_task(&local_temporary, &double_read, &mut ctx).is_none());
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
        let mut scan = PhysicalTableScan {
            base: scan_base,
            table: pruned_pk_ds.table_info.clone(),
            handle_cols: set_index_merge_table_scan_handle_cols(&pruned_pk_ds, &ctx),
            ..Default::default()
        };
        assert!(
            append_index_merge_scan_columns(&pruned_pk_ds, &ctx, &mut scan),
            "ordered IndexMerge must append pruned PKIsHandle column"
        );
        let appended_schema = scan.base.base.schema().expect("table scan schema");
        assert!(
            appended_schema.columns.iter().any(|c| c.unique_id == pk_unique_id),
            "pruned PK column must be present in table scan schema for HandleCols::resolve_indices"
        );
    }
}
