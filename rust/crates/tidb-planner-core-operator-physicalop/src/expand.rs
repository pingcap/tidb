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

//! Go `pkg/planner/core/operator/physicalop/physical_expand.go`:
//! `PhysicalExpand`, which replicates its input per grouping set. A rollup's
//! carries level projections (`LevelExprs`, the V2 form); the 3-stage
//! multi-distinct aggregate's carries only `GroupingSets` and the grouping-id
//! column (the V1 form).

use super::{BasePhysicalPlan, ExhaustContext, PhysicalPlan};
use tidb_planner_core_operator_logicalop::LogicalExpand;
use tidb_planner_property::{MppPartitionType, PhysicalProperty, TaskType};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_expr::grouping_sets::GroupingSets;

/// Go `PhysicalExpand`.
#[derive(Clone, Debug, Default)]
pub struct PhysicalExpand {
    /// Shared physical operator state.
    pub base: BasePhysicalPlan,
    /// Go `GroupingIDCol`: the generated grouping-id column of the V1 form.
    pub grouping_id_col: Option<Column>,
    /// Go `GroupingSets`.
    pub grouping_sets: GroupingSets,
    /// Go `LevelExprs`: one projection per grouping set (the V2 form).
    pub level_exprs: Vec<Vec<Expression>>,
    /// Go `ExtraGroupingColNames`: the generated columns' names.
    pub extra_grouping_col_names: Vec<String>,
}

/// Go `ExhaustPhysicalPlans4LogicalExpand`. No candidate under a required
/// order: a sort enforcer may still be added (`false`).
#[must_use]
pub fn exhaust_physical_plans_4_logical_expand(
    expand: &LogicalExpand,
    prop: &PhysicalProperty,
    ctx: &ExhaustContext<'_>,
) -> (Vec<PhysicalPlan>, bool) {
    // under the mpp task type, if the sort item is not empty, refuse it, cause expanded data doesn't support any sort items.
    if !prop.is_sort_item_empty() {
        return (Vec::new(), false);
    }
    // RootTaskType means expand should be run at TiDB node, MPPTaskType at TiFlash node.
    if !matches!(prop.task_tp, TaskType::Root | TaskType::Mpp) {
        return (Vec::new(), true);
    }
    // Request an unconstrained child partition. Attach2MPPTask checks which actual keys survive Expand.
    if prop.task_tp == TaskType::Mpp && prop.mpp_partition_tp != MppPartitionType::Any {
        return (Vec::new(), true);
    }
    let mut physical_expands = Vec::with_capacity(5);
    // for property.RootTaskType and property.MppTaskType with no partition option, we can give an MPP Expand.
    // we just remove whether subtree can be pushed to tiFlash check, and left child handle itself.
    if ctx.mpp_allowed {
        physical_expands.push(new_physical_expand(expand, prop, TaskType::Mpp, ctx));
        // when the MppTaskType is required, we can return the physical plan directly.
        if prop.task_tp == TaskType::Mpp {
            return (physical_expands, true);
        }
    }
    // for property.RootTaskType, we can give a TiDB Expand.
    for task_tp in [TaskType::CopSingleRead, TaskType::CopMultiRead, TaskType::Mpp, TaskType::Root] {
        physical_expands.push(new_physical_expand(expand, prop, task_tp, ctx));
    }
    (physical_expands, true)
}

/// Go `PhysicalExpand{…}.Init(…)` over a logical Expand, with its schema.
fn new_physical_expand(
    expand: &LogicalExpand,
    prop: &PhysicalProperty,
    task_tp: TaskType,
    ctx: &ExhaustContext<'_>,
) -> PhysicalPlan {
    let mut base = BasePhysicalPlan::init(
        ctx.allocator,
        "Expand",
        expand.base.base.query_block_offset(),
        ctx.scale_by_expect_cnt(&expand.base, prop),
        vec![Some(PhysicalProperty { task_tp, ..prop.clone_essential_fields() })],
    );
    base.base.set_schema_shared(expand.base.base.schema_shared().cloned());
    PhysicalPlan::Expand(crate::PlanBox::new(PhysicalExpand {
        base,
        grouping_id_col: None,
        grouping_sets: expand.rollup_grouping_sets.clone(),
        level_exprs: expand.level_exprs.clone().expect("ResolveExpand generates grouping levels"),
        extra_grouping_col_names: expand.extra_grouping_col_names.clone(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_planner_core_base::PlanIdAllocator;
    use tidb_planner_core_operator_logicalop::BaseLogicalPlan;

    #[test]
    fn expand_candidates_match_source_task_requirements() {
        let mut expand = LogicalExpand::new(BaseLogicalPlan::with_id(1, "Expand", 0));
        expand.level_exprs = Some(vec![vec![]]);
        let allocator = PlanIdAllocator::default();
        let mut prop = PhysicalProperty::default();
        let exhaust = |prop: &PhysicalProperty, mpp_allowed| {
            let sctx = tidb_sessionctx::StmtContext::for_query();
            let ctx = ExhaustContext { mpp_allowed, ..ExhaustContext::new(&sctx, &allocator) };
            exhaust_physical_plans_4_logical_expand(&expand, prop, &ctx).0
        };
        let plans = exhaust(&prop, false);
        let tasks: Vec<_> = plans
            .iter()
            .map(|plan| plan.base().child_req_prop(0).unwrap().task_tp)
            .collect();
        assert_eq!(
            tasks,
            [
                TaskType::CopSingleRead,
                TaskType::CopMultiRead,
                TaskType::Mpp,
                TaskType::Root
            ]
        );
        assert_eq!(exhaust(&prop, true).len(), 5);
        prop.task_tp = TaskType::Mpp;
        assert_eq!(exhaust(&prop, true).len(), 1);
        prop.mpp_partition_tp = MppPartitionType::Hash;
        assert!(exhaust(&prop, true).is_empty());
        prop.task_tp = TaskType::CopSingleRead;
        assert!(exhaust(&prop, true).is_empty());
    }
}
