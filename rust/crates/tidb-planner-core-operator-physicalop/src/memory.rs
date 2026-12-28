// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `PhysicalPlan.MemoryUsage` for every operator
//! (`pkg/planner/core/operator/physicalop/*.go`).
//!
//! The plan cache refuses a plan whose `MemoryUsage()` exceeds
//! `tidb_plan_cache_max_plan_size` (`plan_cacheable_checker.go:588`), so the
//! number has to be the one Go computes, not the weight of this port's own
//! layouts. Each constant is Go's `unsafe.Sizeof` on 64-bit and each term is
//! the one Go sums, including the places where Go counts the same data twice
//! (a reader's `PlanPartInfo` and its scan's, the scan's filter conditions and
//! the Selection's) and the one place where it counts nothing
//! (`PhysicalIndexReader` discards `IndexPlan.MemoryUsage()`).
//!
//! Go charges slice CAPACITIES; every list in this port is built exact-sized,
//! so lengths stand in for them.

use tidb_expression_aggregation::{AggFuncDesc, ByItems};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_expr::grouping_sets::GroupingSet;
use tidb_size::{
    SIZE_OF_BOOL, SIZE_OF_FLOAT64, SIZE_OF_INT, SIZE_OF_INT32, SIZE_OF_INTERFACE, SIZE_OF_MAP,
    SIZE_OF_POINTER, SIZE_OF_SLICE, SIZE_OF_STRING, SIZE_OF_UINT64, SIZE_OF_UINT8,
};

use super::part_info::part_info_memory_usage;
use super::{BasePhysicalPlan, PhysicalPlan, PhysicalTableScan};
use tidb_planner_property::{ColumnSortItem, MppPartitionColumn, PhysicalProperty};

/// Go `emptyPhysicalTableScanSize`.
pub const GO_EMPTY_PHYSICAL_TABLE_SCAN_SIZE: i64 = 712;
/// Go `emptyPhysicalIndexScanSize`.
pub const GO_EMPTY_PHYSICAL_INDEX_SCAN_SIZE: i64 = 608;
/// Go `emptyPointGetPlanSize`.
pub const GO_EMPTY_POINT_GET_PLAN_SIZE: i64 = 504;
/// Go `emptyBatchPointGetPlanSize`.
pub const GO_EMPTY_BATCH_POINT_GET_PLAN_SIZE: i64 = 568;
/// Go `model.EmptyColumnInfoSize`.
pub const GO_EMPTY_COLUMN_INFO_SIZE: i64 = 344;
/// Go `pushedDownLimitSize`.
const GO_PUSHED_DOWN_LIMIT_SIZE: i64 = 16;
/// Go `unsafe.Sizeof(ast.SelectLockInfo{})`.
const GO_SELECT_LOCK_INFO_SIZE: i64 = 40;

/// Go `CIStr.MemoryUsage` for one spelling.
fn ci_str_memory_usage(name: &str) -> i64 {
    let ci = tidb_ast::CiString::new(name);
    SIZE_OF_STRING * 2 + (ci.original().len() + ci.lowercase().len()) as i64
}

fn exprs_memory_usage(exprs: &[Expression]) -> i64 {
    exprs.iter().map(Expression::memory_usage).sum()
}

/// Go `maskingExprsMemoryUsage`.
fn masking_exprs_memory_usage(exprs: Option<&Vec<Expression>>) -> i64 {
    exprs.map_or(0, |exprs| exprs.len() as i64 * SIZE_OF_INTERFACE + exprs_memory_usage(exprs))
}

fn columns_memory_usage(columns: &[Column]) -> i64 {
    columns.iter().map(Column::memory_usage).sum()
}

/// Go `property.SortItem.MemoryUsage`.
fn sort_items_memory_usage(items: &[ColumnSortItem]) -> i64 {
    items
        .iter()
        .map(|item| SIZE_OF_BOOL + item.col.memory_usage())
        .sum()
}

fn mpp_columns_memory_usage(columns: &[MppPartitionColumn]) -> i64 {
    columns
        .iter()
        .map(|column| SIZE_OF_INT32 + column.col.memory_usage())
        .sum()
}

impl BasePhysicalPlan {
    /// Go `BasePhysicalPlan.MemoryUsage` (`base_physical_plan.go:268`) WITHOUT
    /// the children, which [`PhysicalPlan::memory_usage`] walks: the embedded
    /// plan, the required-property list, the children slice (one slot more
    /// than it holds, as Go's `cap(children)+1`), three scalars, and every
    /// required property.
    #[must_use]
    pub fn go_memory_usage(&self) -> i64 {
        self.base.memory_usage()
            + SIZE_OF_SLICE
            + self.children_req_props.len() as i64 * SIZE_OF_POINTER
            + SIZE_OF_SLICE
            + (self.children.len() as i64 + 1) * SIZE_OF_INTERFACE
            + SIZE_OF_FLOAT64
            + SIZE_OF_UINT64
            + SIZE_OF_BOOL
            + self
                .children_req_props
                .iter()
                .flatten()
                .map(PhysicalProperty::go_memory_usage)
                .sum::<i64>()
    }

    /// Go `PhysicalSchemaProducer.MemoryUsage` (`physical_schema_producer.go`):
    /// the base plus one pointer (the schema itself is NOT charged).
    #[must_use]
    pub fn go_schema_producer_memory_usage(&self) -> i64 {
        self.go_memory_usage() + SIZE_OF_POINTER
    }

    /// Go `SimpleSchemaProducer.MemoryUsage`: the plan, the schema and its
    /// names (point gets and DML roots embed this one, which charges the
    /// schema).
    fn go_simple_schema_producer_memory_usage(&self) -> i64 {
        SIZE_OF_POINTER
            + SIZE_OF_SLICE
            + self.base.memory_usage()
            + self.base.schema().map_or(0, |schema| schema.memory_usage())
            + names_memory_usage(self)
    }
}

/// Go `Plan.MemoryUsage` of a subtree including everything a reader owns:
/// the whole of what `plan.MemoryUsage()` returns for Go's operator.
fn subtree_usage(node: &PhysicalPlan) -> i64 {
    node.memory_usage()
}

/// The sum of `subtree_usage` over every node of a pushed-down chain: Go's
/// flattened `IndexPlans` / `TablePlans` lists hold each node, and each
/// node's `MemoryUsage()` already includes its children.
fn flat_usage(node: &PhysicalPlan) -> i64 {
    subtree_usage(node) + node.children().iter().map(flat_usage).sum::<i64>()
}

fn optional_subtree_usage(node: Option<&PhysicalPlan>) -> i64 {
    node.map_or(0, subtree_usage)
}

/// Go's `TableAsName` is always a non-nil `*CIStr`: the alias when one was
/// written, an empty name otherwise.
fn table_as_name_memory_usage(name: Option<&str>) -> i64 {
    ci_str_memory_usage(name.unwrap_or(""))
}

fn prop_memory_usage(prop: Option<&Box<PhysicalProperty>>) -> i64 {
    prop.map_or(0, |prop| prop.go_memory_usage())
}

/// Go's interface call `plan.MemoryUsage()` for the node's own bytes: the
/// methods below leave out the children, which [`PhysicalPlan::memory_usage`]
/// walks, and count the pushed-down plans a reader owns. SHOW, a memory table
/// and the other plans Go never caches count their schema producer alone.
pub(super) fn node_memory_usage(node: &PhysicalPlan) -> i64 {
    match node {
        PhysicalPlan::Selection(op) => op.memory_usage(),
        PhysicalPlan::Projection(op) => op.memory_usage(),
        PhysicalPlan::TableReader(op) => op.memory_usage(),
        PhysicalPlan::IndexReader(op) => op.memory_usage(),
        PhysicalPlan::IndexLookUpReader(op) => op.memory_usage(),
        PhysicalPlan::IndexMergeReader(op) => op.memory_usage(),
        PhysicalPlan::UnionScan(op) => op.memory_usage(),
        PhysicalPlan::TopN(op) => op.memory_usage(),
        PhysicalPlan::Limit(op) => op.memory_usage(),
        PhysicalPlan::HashAgg(op) => op.memory_usage(),
        PhysicalPlan::StreamAgg(op) => op.memory_usage(),
        PhysicalPlan::UnionAll(op) => op.memory_usage(),
        PhysicalPlan::MaxOneRow(op) => op.memory_usage(),
        PhysicalPlan::TableDual(op) => op.memory_usage(),
        PhysicalPlan::Lock(op) => op.memory_usage(),
        PhysicalPlan::Window(op) => op.memory_usage(),
        PhysicalPlan::PointGet(op) => op.memory_usage(),
        PhysicalPlan::BatchPointGet(op) => op.memory_usage(),
        PhysicalPlan::CTE(op) => op.memory_usage(),
        PhysicalPlan::CTEStorage(op) => op.memory_usage(),
        PhysicalPlan::CTETable(op) => op.memory_usage(),
        PhysicalPlan::Dml(op) => op.memory_usage(),
        PhysicalPlan::ShuffleReceiver(op) => op.memory_usage(),
        PhysicalPlan::ExchangeReceiver(op) => op.memory_usage(),
        PhysicalPlan::TableScan(op) => op.memory_usage(),
        PhysicalPlan::IndexScan(op) => op.memory_usage(),
        PhysicalPlan::Sort(op) => op.memory_usage(),
        PhysicalPlan::Shuffle(op) => op.memory_usage(),
        PhysicalPlan::TableSample(op) => op.memory_usage(),
        PhysicalPlan::HashJoin(op) => op.memory_usage(),
        PhysicalPlan::MergeJoin(op) => op.memory_usage(),
        PhysicalPlan::IndexJoin(op) => op.memory_usage(),
        PhysicalPlan::IndexHashJoin(op) => op.memory_usage(),
        PhysicalPlan::Apply(op) => op.memory_usage(),
        PhysicalPlan::NominalSort(op) => op.memory_usage(),
        PhysicalPlan::ExchangeSender(op) => op.memory_usage(),
        PhysicalPlan::Expand(op) => op.memory_usage(),
        PhysicalPlan::CTESink(op) => op.memory_usage(),
        PhysicalPlan::CTESource(op) => op.memory_usage(),
        PhysicalPlan::LocalIndexLookUp(op) => op.memory_usage(),
        PhysicalPlan::ShowDDLJobs(op) => op.memory_usage(),
        other => other.base().go_schema_producer_memory_usage(),
    }
}

impl super::PhysicalSelection {
    /// Go `PhysicalSelection.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_memory_usage() + SIZE_OF_BOOL + exprs_memory_usage(&self.conditions)
    }
}

impl super::PhysicalProjection {
    /// Go `PhysicalProjection.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_memory_usage() + SIZE_OF_BOOL * 2 + exprs_memory_usage(&self.exprs)
    }
}

impl super::PhysicalTableReader {
    /// Go `PhysicalTableReader.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage()
            + SIZE_OF_UINT8 * 2
            + SIZE_OF_BOOL
            + part_info_memory_usage(self.plan_part_info.as_ref())
            + optional_subtree_usage(self.table_plan.as_ref())
            + mpp_scan_infos_usage(self.table_plan.as_ref())
    }
}

impl super::PhysicalIndexReader {
    /// Go `PhysicalIndexReader.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage()
            + part_info_memory_usage(self.plan_part_info.as_ref())
            // Go computes `IndexPlan.MemoryUsage()` and drops the result.
            + self.index_plan.as_ref().map_or(0, flat_usage)
            + columns_memory_usage(&self.output_columns)
    }
}

impl super::PhysicalIndexLookUpReader {
    /// Go `PhysicalIndexLookUpReader.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage()
            + SIZE_OF_BOOL * 3
            + part_info_memory_usage(self.plan_part_info.as_ref())
            + SIZE_OF_UINT64
            + SIZE_OF_INT * self.index_plans().1.len() as i64
            + optional_subtree_usage(self.index_plan.as_ref())
            + optional_subtree_usage(self.table_plan.as_ref())
            + self.extra_handle_col.as_ref().map_or(0, Column::memory_usage)
            + self.pushed_limit.map_or(0, |_| GO_PUSHED_DOWN_LIMIT_SIZE)
            + columns_memory_usage(&self.common_handle_cols)
    }
}

impl super::PhysicalIndexMergeReader {
    /// Go `PhysicalIndexMergeReader.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage()
            + part_info_memory_usage(self.plan_part_info.as_ref())
            + optional_subtree_usage(self.table_plan.as_ref())
            // `PartialPlans`, the flattened chains.
            + self.partial_plans_raw.iter().map(flat_usage).sum::<i64>()
            // `TablePlans`, the flattened table chain.
            + self.table_plan.as_ref().map_or(0, flat_usage)
            // `PartialPlansRaw`.
            + self.partial_plans_raw.iter().map(subtree_usage).sum::<i64>()
    }
}

impl super::PhysicalUnionScan {
    /// Go `PhysicalUnionScan.MemoryUsage`: the base, one slice, the handle
    /// columns and every condition.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_memory_usage()
            + SIZE_OF_SLICE
            + columns_memory_usage(&self.handle_cols)
            + exprs_memory_usage(&self.conditions)
    }
}

impl super::PhysicalTopN {
    /// Go `PhysicalTopN.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_memory_usage()
            + SIZE_OF_SLICE
            + self.by_items.len() as i64 * SIZE_OF_POINTER
            + SIZE_OF_UINT64 * 2
            + SIZE_OF_POINTER
            + SIZE_OF_INT
            + self.by_items.iter().map(ByItems::memory_usage).sum::<i64>()
            + self.partition_by
                .iter()
                .map(|item| SIZE_OF_BOOL + item.col.memory_usage())
                .sum::<i64>()
    }
}

impl super::PhysicalLimit {
    /// Go `PhysicalLimit.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage()
            + SIZE_OF_UINT64 * 2
            + SIZE_OF_POINTER
            + SIZE_OF_INT
    }
}

impl super::PhysicalHashAgg {
    /// Go `PhysicalHashAgg.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage()
            + SIZE_OF_INT
            + self.agg_funcs
                .iter()
                .map(AggFuncDesc::memory_usage)
                .sum::<i64>()
            + exprs_memory_usage(&self.group_by_items)
            + mpp_columns_memory_usage(&self.mpp_partition_cols)
    }
}

impl super::PhysicalStreamAgg {
    /// Go `PhysicalStreamAgg.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage()
            + SIZE_OF_INT
            + self.agg_funcs
                .iter()
                .map(AggFuncDesc::memory_usage)
                .sum::<i64>()
            + exprs_memory_usage(&self.group_by_items)
    }
}

impl super::PhysicalUnionAll {
    /// Go `PhysicalUnionAll.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage() + SIZE_OF_BOOL
    }
}

impl super::PhysicalMaxOneRow {
    /// Go `PhysicalMaxOneRow.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_memory_usage()
    }
}

impl super::PhysicalTableDual {
    /// Go `PhysicalTableDual.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage() + SIZE_OF_INT + SIZE_OF_SLICE
            + names_memory_usage_with_slots(self.base.base.output_names())
    }
}

impl super::PhysicalLock {
    /// Go `PhysicalLock.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_memory_usage()
            + SIZE_OF_POINTER
            + SIZE_OF_MAP * 2
            + GO_SELECT_LOCK_INFO_SIZE
            + self.tbl_id2_handle
                .values()
                .map(|vals| {
                    tidb_size::SIZE_OF_INT64
                        + SIZE_OF_SLICE
                        + vals.capacity() as i64 * SIZE_OF_INTERFACE
                        + vals.iter().map(tidb_planner_util::handle_cols::HandleCols::memory_usage).sum::<i64>()
                })
                .sum::<i64>()
            + self.tbl_id2_phys_tbl_id_col
                .values()
                .map(|col| {
                    tidb_size::SIZE_OF_INT64 + SIZE_OF_POINTER + col.memory_usage()
                })
                .sum::<i64>()
    }
}

impl super::PhysicalWindow {
    /// Go `PhysicalWindow.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage()
            + SIZE_OF_SLICE * 3
            + self.window_func_descs.len() as i64 * SIZE_OF_POINTER
            + SIZE_OF_UINT8
            + self.window_func_descs
                .iter()
                .map(|desc| desc.base.memory_usage())
                .sum::<i64>()
            + sort_items_memory_usage(&self.partition_by)
            + sort_items_memory_usage(&self.order_by)
    }
}

impl super::PointGetPlan {
    /// Go `PointGetPlan.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        // `PointGetPlan` embeds the plan, not a schema producer: it charges
        // its schema and its output names itself.
        GO_EMPTY_POINT_GET_PLAN_SIZE
            + self.base.base.memory_usage()
            + self.base
                .base
                .schema()
                .map_or(0, |schema| schema.memory_usage())
            + point_plan_db_name_len(&self.base)
            + (point_plan_name_count(&self.base) + 1) * SIZE_OF_POINTER
            + names_memory_usage_without_slots(&self.base)
            + point_plan_keys_usage(self.range_rebuild.as_ref(), self.index_id.is_none(), false)
            + masking_exprs_memory_usage(self.masking_exprs.as_ref())
    }
}

impl super::BatchPointGetPlan {
    /// Go `BatchPointGetPlan.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        GO_EMPTY_BATCH_POINT_GET_PLAN_SIZE
            + self.base.go_simple_schema_producer_memory_usage()
            + point_plan_db_name_len(&self.base)
            + point_plan_keys_usage(self.range_rebuild.as_ref(), self.index_id.is_none(), true)
            + masking_exprs_memory_usage(self.masking_exprs.as_ref())
    }
}

impl super::PhysicalCTE {
    /// Go `PhysicalCTE.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage() + ci_str_memory_usage(&self.cte_as_name)
            + subtree_usage(&self.seed_plan)
            + optional_subtree_usage(self.recur_plan.as_ref())
            + self.cte.read().unwrap().memory_usage()
    }
}

impl super::PhysicalCTEStorage {
    /// Go `PhysicalCTEStorage.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage() + ci_str_memory_usage(&self.cte_as_name)
            + self.cte.read().unwrap().memory_usage()
    }
}

impl super::PhysicalCTETable {
    /// Go `PhysicalCTETable.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage() + SIZE_OF_INT
    }
}

impl super::PhysicalDmlRoot {
    /// Go `Insert` / `Update` / `Delete` `.MemoryUsage`, over what this one
    /// root keeps of them.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_memory_usage()
            + (self.fk_triggers.capacity() * std::mem::size_of::<super::FkTriggerNode>()) as i64
            + self
                .fk_triggers
                .iter()
                .map(|node| {
                    (node.access.capacity()
                        + node.info.capacity()
                        + node.child_database.capacity()
                        + node.child_table.capacity()
                        + node.parent_database.capacity()
                        + node.parent_table.capacity()
                        + node.fk_string.capacity()
                        + (node.child_offsets.capacity() + node.parent_offsets.capacity())
                            * std::mem::size_of::<usize>()) as i64
                })
                .sum::<i64>()
            + optional_subtree_usage(self.select_plan.as_ref())
    }
}

impl super::shuffle::PhysicalShuffleReceiverStub {
    /// Go `PhysicalShuffleReceiverStub.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage()
            + SIZE_OF_POINTER + SIZE_OF_INTERFACE
            + self.data_source.memory_usage()
    }
}

impl super::PhysicalExchangeReceiver {
    /// Go `PhysicalExchangeReceiver.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_memory_usage()
            + SIZE_OF_SLICE * 2
            + self.tasks.len() as i64 * SIZE_OF_POINTER
    }
}

impl PhysicalTableScan {
    /// Go `PhysicalTableScan.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        GO_EMPTY_PHYSICAL_TABLE_SCAN_SIZE
            + self.base.go_schema_producer_memory_usage()
            + ci_str_memory_usage(&self.db_name)
            + part_info_memory_usage(self.plan_part_info.as_ref())
            + table_as_name_memory_usage(self.table_as_name.as_deref())
            + prop_memory_usage(self.prop.as_ref())
            + exprs_memory_usage(&self.access_condition)
            + exprs_memory_usage(&self.filter_condition)
            + exprs_memory_usage(&self.late_materialization_filter_condition)
            + self.ranges.iter().map(|range| range.mem_usage()).sum::<i64>()
            + columns_memory_usage(&self.tbl_cols)
    }
}

impl super::PhysicalIndexScan {
    /// Go `PhysicalIndexScan.MemoryUsage`, without `GenExprs`, which this
    /// port does not keep on the scan.
    pub(crate) fn memory_usage(&self) -> i64 {
        let (access_conditions, index_columns) =
            (exprs_memory_usage(&self.access_condition), columns_memory_usage(&self.idx_cols));
        GO_EMPTY_PHYSICAL_INDEX_SCAN_SIZE
            + self.base.go_schema_producer_memory_usage()
            // `IdxColLens`.
            + self.idx_col_lens.len() as i64 * SIZE_OF_INT
            + ci_str_memory_usage(&self.db_name)
            + self.columns.len() as i64 * GO_EMPTY_COLUMN_INFO_SIZE
            + table_as_name_memory_usage(self.table_as_name.as_deref())
            + self.pk_is_handle_col.as_ref().map_or(0, Column::memory_usage)
            + prop_memory_usage(self.prop.as_ref())
            + self.data_source_schema.as_ref().map_or(0, |schema| schema.memory_usage())
            + access_conditions
            + index_columns
            + self.ranges.iter().map(|range| range.mem_usage()).sum::<i64>()
    }
}

impl super::shuffle::PhysicalShuffle {
    /// Go `PhysicalShuffle.MemoryUsage`: the `Tails` and `DataSources` plans
    /// are counted with their whole subtrees, on top of the child tree the
    /// base walk already covers.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_memory_usage()
            + SIZE_OF_INT * 2
            + SIZE_OF_SLICE * (3 + self.by_item_arrays.len() as i64)
            + (self.tails.len() + self.data_sources.len()) as i64 * SIZE_OF_INTERFACE
            + self
                .tails
                .iter()
                .chain(&self.data_sources)
                .filter_map(|id| self.referenced_plan(*id).ok())
                .map(subtree_usage)
                .sum::<i64>()
            + self
                .by_item_arrays
                .iter()
                .map(|items| items.len() as i64 * SIZE_OF_INTERFACE + exprs_memory_usage(items))
                .sum::<i64>()
    }
}

impl super::NominalSort {
    /// Go `NominalSort.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_memory_usage()
            + SIZE_OF_SLICE
            + self.by_items.len() as i64 * SIZE_OF_POINTER
            + SIZE_OF_BOOL
            + self.by_items.iter().map(ByItems::memory_usage).sum::<i64>()
    }
}

impl super::PhysicalExchangeSender {
    /// Go `PhysicalExchangeSender.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_memory_usage()
            + SIZE_OF_SLICE * 3
            + SIZE_OF_INT32
            + (self.target_tasks.len() + self.hash_cols.len() + self.tasks.len()) as i64 * SIZE_OF_POINTER
            + mpp_columns_memory_usage(&self.hash_cols)
    }
}

impl super::expand::PhysicalExpand {
    /// Go `PhysicalExpand.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage()
            + SIZE_OF_SLICE
            + self.grouping_sets.len() as i64 * SIZE_OF_POINTER
            + self.grouping_sets.iter().map(GroupingSet::memory_usage).sum::<i64>()
            + self.grouping_id_col.as_ref().map_or(0, Column::memory_usage)
    }
}

impl super::PhysicalCTESink {
    /// Go `PhysicalCTESink.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_memory_usage()
            + SIZE_OF_INT
            + SIZE_OF_INT32 * 2
            + SIZE_OF_SLICE * 2
            + (self.target_tasks.len() + self.tasks.len()) as i64 * SIZE_OF_POINTER
    }
}

impl super::PhysicalCTESource {
    /// Go `PhysicalCTESource.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage() + SIZE_OF_INT + SIZE_OF_INT32 * 2
    }
}

impl super::PhysicalLocalIndexLookUp {
    /// Go `PhysicalLocalIndexLookUp.MemoryUsage`: its struct holds one slice
    /// beside the schema producer.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage()
            + SIZE_OF_SLICE
            + self.index_handle_offsets.len() as i64 * SIZE_OF_INT32
    }
}

impl super::PhysicalShowDDLJobs {
    /// Go `PhysicalShowDDLJobs.MemoryUsage`.
    pub(crate) fn memory_usage(&self) -> i64 {
        self.base.go_schema_producer_memory_usage() + tidb_size::SIZE_OF_INT64
    }
}

/// The key material of a fast point plan: the handle's field type, or an
/// index key's datums (`IndexValues`) and column types (`ColsFieldType` /
/// `IndexColTypes`). A `Handles` slot costs an interface in a batch.
fn point_plan_keys_usage(
    rebuild: Option<&crate::range_rebuild::PointRangeRebuild>,
    is_handle: bool,
    is_batch: bool,
) -> i64 {
    use crate::range_rebuild::PointRangeRebuild;
    let Some(PointRangeRebuild::Constants(constants)) = rebuild else {
        return 0;
    };
    let types: i64 = constants
        .field_types
        .iter()
        .map(|field_type| field_type.memory_usage() as i64)
        .sum();
    if is_handle {
        let handles = if is_batch {
            constants.rows.len() as i64 * SIZE_OF_INTERFACE
        } else {
            0
        };
        return handles
            + constants
                .field_types
                .first()
                .map_or(0, |ft| ft.memory_usage() as i64);
    }
    let rows: Vec<_> = if is_batch {
        constants.rows.iter().collect()
    } else {
        constants.rows.first().into_iter().collect()
    };
    let values: i64 = rows
        .iter()
        .flat_map(|row| row.iter())
        .map(|key| key.value.mem_usage())
        .sum();
    values + types
}

/// A fast point plan is built without output names in this port; Go's
/// `PointGetPlan.outputNames` / `SimpleSchemaProducer.names` hold one
/// `FieldName` per schema column, so the same bytes are rebuilt from each
/// column's `db.table.column` spelling when no names were kept.
/// Returns `(name count, name bytes, database-name length)`.
fn point_plan_names(base: &BasePhysicalPlan) -> (i64, i64, i64) {
    let names = base.base.output_names();
    if !names.is_empty() {
        return (
            names.len() as i64,
            names
                .iter()
                .map(tidb_datatype::FieldName::memory_usage)
                .sum(),
            names[0].names.database.original.len() as i64,
        );
    }
    let Some(schema) = base.base.schema() else {
        return (0, 0, 0);
    };
    let ci = |text: &str| SIZE_OF_STRING * 2 + (text.len() * 2) as i64;
    let mut bytes = 0;
    let mut database_len = 0;
    for column in &schema.columns {
        let mut parts = column.orig_name.rsplitn(3, '.');
        let name = parts.next().unwrap_or("");
        let table = parts.next().unwrap_or("");
        let database = parts.next().unwrap_or("");
        database_len = database.len() as i64;
        bytes += ci(table) + ci(name) + ci(database) + ci(table) + ci(name) + SIZE_OF_BOOL * 3;
    }
    (schema.columns.len() as i64, bytes, database_len)
}

fn point_plan_db_name_len(base: &BasePhysicalPlan) -> i64 {
    point_plan_names(base).2
}

fn names_memory_usage_without_slots(base: &BasePhysicalPlan) -> i64 {
    point_plan_names(base).1
}

fn point_plan_name_count(base: &BasePhysicalPlan) -> i64 {
    point_plan_names(base).0
}

/// Go's `cap(names)*size.SizeOfPointer` and every name's bytes.
fn names_memory_usage_with_slots(names: &[tidb_datatype::FieldName]) -> i64 {
    names.len() as i64 * SIZE_OF_POINTER + names.iter().map(tidb_datatype::FieldName::memory_usage).sum::<i64>()
}

fn names_memory_usage(base: &BasePhysicalPlan) -> i64 {
    let (count, bytes, _) = point_plan_names(base);
    count * SIZE_OF_POINTER + bytes
}

/// Go `PhysicalSort.MemoryUsage` (`physical_sort.go`): the physical base, the
/// order items, and the partial-sort flag.
pub(super) fn sort_memory_usage(op: &super::PhysicalSort) -> i64 {
    op.base.go_memory_usage()
        + SIZE_OF_SLICE
        + op.by_items.len() as i64 * SIZE_OF_POINTER
        + SIZE_OF_BOOL
        + op.by_items.iter().map(ByItems::memory_usage).sum::<i64>()
}

/// Go `collectPartitionInfosFromMPPPlan`: an MPP reader keeps a
/// `TableScanAndPartitionInfo` per scan (its partition info and the scan
/// again), which a TiKV reader does not.
fn mpp_scan_infos_usage(table_plan: Option<&PhysicalPlan>) -> i64 {
    fn walk(node: &PhysicalPlan, total: &mut i64) {
        if let PhysicalPlan::TableScan(scan) = node {
            *total += part_info_memory_usage(scan.plan_part_info.as_ref()) + scan.memory_usage();
            return;
        }
        for child in node.children() {
            walk(child, total);
        }
    }
    let mut total = 0;
    if let Some(PhysicalPlan::ExchangeSender(_)) = table_plan {
        if let Some(plan) = table_plan {
            walk(plan, &mut total);
        }
    }
    total
}

impl PhysicalPlan {
    /// One row of [`Self::memory_breakdown`].
    ///
    /// Diagnostic: the same walk Go's probe prints (`MEMOP depth type usage
    /// own`), so each operator's bytes can be compared with Go's one by one.
    #[must_use]
    pub fn memory_breakdown(&self) -> Vec<(usize, String, i64, i64)> {
        fn walk(node: &PhysicalPlan, depth: usize, out: &mut Vec<(usize, String, i64, i64)>) {
            let usage = node.memory_usage();
            let own = usage
                - node
                    .children()
                    .iter()
                    .map(PhysicalPlan::memory_usage)
                    .sum::<i64>();
            let name = node.base().base.tp().to_owned();
            out.push((depth, name, usage, own));
            for child in node.children() {
                walk(child, depth + 1, out);
            }
            match node {
                PhysicalPlan::TableReader(reader) => {
                    if let Some(plan) = reader.table_plan.as_ref() {
                        walk(plan, depth + 1, out);
                    }
                }
                PhysicalPlan::IndexReader(reader) => {
                    if let Some(plan) = reader.index_plan.as_ref() {
                        walk(plan, depth + 1, out);
                    }
                }
                PhysicalPlan::IndexLookUpReader(reader) => {
                    if let Some(plan) = reader.index_plan.as_ref() {
                        walk(plan, depth + 1, out);
                    }
                    if let Some(plan) = reader.table_plan.as_ref() {
                        walk(plan, depth + 1, out);
                    }
                }
                PhysicalPlan::IndexMergeReader(reader) => {
                    if let Some(plan) = reader.table_plan.as_ref() {
                        walk(plan, depth + 1, out);
                    }
                    for plan in &reader.partial_plans_raw {
                        walk(plan, depth + 1, out);
                    }
                }
                _ => {}
            }
        }
        let mut out = Vec::new();
        walk(self, 0, &mut out);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::super::*;
    use super::*;
    use tidb_datatype::{FieldType, FieldTypeCode};

    fn column(id: i64) -> Column {
        Column::new(id, FieldType::new(FieldTypeCode::LongLong))
    }

    fn cte_sink() -> PhysicalCTESink {
        PhysicalCTESink {
            base: BasePhysicalPlan::default(),
            id_for_storage: 1,
            target_tasks: Vec::new(),
            tasks: Vec::new(),
            compression_mode: tidb_vardef::modes::ExchangeCompressionMode::default(),
        }
    }

    /// Each operator's own terms beyond its base, by Go's `MemoryUsage`.
    #[test]
    fn every_operator_counts_its_own_fields() {
        let base = BasePhysicalPlan::default();
        let (plain, schema) = (base.go_memory_usage(), base.go_schema_producer_memory_usage());
        let col = column(1).memory_usage();

        let sender = PhysicalExchangeSender {
            hash_cols: vec![MppPartitionColumn { col: column(1), collate_id: 63 }],
            ..Default::default()
        };
        assert_eq!(sender.memory_usage(), plain + 24 * 3 + 4 + 8 + (4 + col));

        let sets: tidb_expr::grouping_sets::GroupingSets =
            tidb_expr::grouping_sets::rollup_grouping_sets(&[Expression::Column(column(1))]);
        let set_bytes: i64 = sets.iter().map(GroupingSet::memory_usage).sum();
        let expand = expand::PhysicalExpand {
            grouping_id_col: Some(column(2)),
            grouping_sets: sets,
            ..Default::default()
        };
        assert_eq!(expand.memory_usage(), schema + 24 + 2 * 8 + set_bytes + col);

        assert_eq!(cte_sink().memory_usage(), plain + 8 + 4 * 2 + 24 * 2);
        let source = PhysicalCTESource { base: BasePhysicalPlan::default(), id_for_storage: 1 };
        assert_eq!(source.memory_usage(), schema + 8 + 4 * 2);
        assert_eq!(PhysicalShowDDLJobs::default().memory_usage(), schema + 8);
        assert_eq!(NominalSort::default().memory_usage(), plain + 24 + 1);
        let local = PhysicalLocalIndexLookUp { index_handle_offsets: vec![0, 1], ..Default::default() };
        assert_eq!(local.memory_usage(), schema + 24 + 4 * 2);

        let look_up = PhysicalIndexLookUpReader::default();
        let with_handle = PhysicalIndexLookUpReader { extra_handle_col: Some(column(1)), ..Default::default() };
        assert_eq!(with_handle.memory_usage() - look_up.memory_usage(), col);
    }

    /// The plan walk asks the operator, not only its base.
    #[test]
    fn a_plan_counts_its_operators_own_bytes() {
        let sink = cte_sink();
        let own = sink.memory_usage();
        assert_eq!(PhysicalPlan::CTESink(PlanBox::new(sink)).memory_usage(), own);
    }
}
