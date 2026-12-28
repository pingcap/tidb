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

//! Go `pkg/planner/core/operator/physicalop/physical_indexlookup.go`.

use tidb_planner_core_base::{PlanError, PlanIdAllocator};
use tidb_planner_core_operator_logicalop::data_source::EXTRA_HANDLE_ID;

use crate::{BasePhysicalPlan, PhysicalPlan, PlanBox};

/// Go `physicalop.PhysicalLocalIndexLookUp`: the TiKV-side junction between
/// an index subtree and the cloned table scan used for the local lookup.
#[derive(Clone, Debug, Default)]
pub struct PhysicalLocalIndexLookUp {
    /// The shared physical base. Its two children are the index subtree and
    /// the cloned table scan, in that order.
    pub base: BasePhysicalPlan,
    /// Go `IndexHandleOffsets`, positions in the index subtree output schema.
    pub index_handle_offsets: Vec<u32>,
}

impl PhysicalLocalIndexLookUp {
    /// Go `PhysicalLocalIndexLookUp.Init`.
    fn init(
        allocator: &PlanIdAllocator,
        index_handle_offsets: Vec<u32>,
        index_plan: PhysicalPlan,
        table_scan: PhysicalPlan,
        offset: i32,
    ) -> Self {
        let mut base = BasePhysicalPlan::new(allocator, "LocalIndexLookUp", offset);
        base.base.set_stats_shared(table_scan.stats_shared().cloned());
        base.base.set_schema_shared(table_scan.schema_shared().cloned());
        base.set_children(vec![index_plan, table_scan]);
        Self { base, index_handle_offsets }
    }
}

/// Go `resetPlanIDRecursively`.
fn reset_plan_id_recursively(allocator: &PlanIdAllocator, plan: &mut PhysicalPlan) {
    plan.base_mut().base.set_id(allocator.alloc());
    for child in plan.base_mut().children_mut() {
        reset_plan_id_recursively(allocator, child);
    }
}

/// Go `buildPushDownIndexLookUpPlan`: a copy of the table plan whose scan is
/// replaced by the local lookup over `index_plan`.
pub(crate) fn build_push_down_index_look_up_plan(
    allocator: &PlanIdAllocator,
    index_plan: &PhysicalPlan,
    table_plan: &PhysicalPlan,
    is_common_handle: bool,
) -> Result<PhysicalPlan, PlanError> {
    let query_block_offset = table_plan.query_block_offset();
    let mut table_plan = table_plan.deep_clone();
    reset_plan_id_recursively(allocator, &mut table_plan);
    let mut index_handle_offsets = Vec::new();
    if !is_common_handle {
        // A common handle is read from the index value directly. An int
        // handle is the last column of the index schema, but for the
        // appended ones with a negative ID, such as ExtraPhysTblID.
        let offset = index_plan
            .schema()
            .and_then(|schema| {
                schema.columns.iter().rposition(|column| column.id >= 0 || column.id == EXTRA_HANDLE_ID)
            })
            .ok_or_else(|| PlanError::internal("cannot find handle column in index schema"))?;
        index_handle_offsets.push(u32::try_from(offset).expect("a schema offset fits in u32"));
    }
    // Go `detachRootTableScanPlan`, writing the local lookup in the scan's
    // place.
    let mut scan = &mut table_plan;
    while !scan.children().is_empty() {
        scan = &mut scan.base_mut().children_mut()[0];
    }
    if !matches!(scan, PhysicalPlan::TableScan(_)) {
        return Err(PlanError::internal("the table plan of an index lookup must end in a table scan"));
    }
    *scan = PhysicalPlan::LocalIndexLookUp(PlanBox::new(PhysicalLocalIndexLookUp::init(
        allocator,
        index_handle_offsets,
        index_plan.clone(),
        scan.clone(),
        query_block_offset,
    )));
    Ok(table_plan)
}
