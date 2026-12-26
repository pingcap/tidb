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

//! Go `pkg/planner/core/operator/physicalop/physical_calc_found_rows.go`.

use tidb_planner_core_base::PlanIdAllocator;
use tidb_planner_property::{PhysicalProperty, TaskType};

use crate::{BasePhysicalPlan, PhysicalPlan};

/// Go `PhysicalCalcFoundRows`: streams data and obtains its unlimited count
/// before EOF. Both children belong to one statement and one plan-cache
/// entry; no execution state or count is retained in the plan. Only child 0
/// produces client results.
#[derive(Clone, Debug, Default)]
pub struct PhysicalCalcFoundRows {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
}

impl PhysicalCalcFoundRows {
    /// Go `plancodec.TypeCalcFoundRows`.
    pub const TYPE: &'static str = tidb_plancodec::TYPE_CALC_FOUND_ROWS;

    /// Go `NewPhysicalCalcFoundRows`: joins independently optimized data and
    /// count plans.
    #[must_use]
    pub fn new(allocator: &PlanIdAllocator, data: PhysicalPlan, count: PhysicalPlan) -> PhysicalPlan {
        let mut base = BasePhysicalPlan::init(
            allocator,
            Self::TYPE,
            data.query_block_offset(),
            data.stats_shared().cloned(),
            Vec::new(),
        );
        base.base.set_output_names_shared(data.base().base.output_names_shared().cloned());
        let root = || PhysicalProperty {
            task_tp: TaskType::Root,
            expected_cnt: 0.0,
            ..PhysicalProperty::default()
        };
        base.set_children_req_props(vec![Some(root()), Some(root())]);
        base.set_children(vec![data, count]);
        PhysicalPlan::CalcFoundRows(crate::PlanBox::new(Self { base }))
    }
}
