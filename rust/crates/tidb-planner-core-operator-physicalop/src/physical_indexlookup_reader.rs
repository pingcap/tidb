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

//! Go `pkg/planner/core/operator/physicalop/physical_indexlookup_reader.go`.

use tidb_expr::column::Column;
use tidb_planner_cardinality::derive_stats::StatsInfoScale;
use tidb_planner_core_base::{PlanError, PlanIdAllocator};
use tidb_planner_util::path::IndexLookUpPushDownByType;

use crate::enforce::MppWarningSink;
use crate::physical_indexlookup::build_push_down_index_look_up_plan;
use crate::task::{CopTask, RootTask};
use crate::{
    flatten_list_push_down_plan, flatten_tree_push_down_plan, BasePhysicalPlan, PhysPlanPartInfo,
    PhysicalPlan, PhysicalProjection, PlanBox, PushedDownLimit,
};

/// Go `physicalop.PhysicalIndexLookUpReader`
/// (`physical_indexlookup_reader.go:33`): the double read — the index side
/// finds row ids, the table side reads the rows back — born by
/// `BuildIndexLookUpTask` (`:284`).
#[derive(Clone, Debug, Default)]
pub struct PhysicalIndexLookUpReader {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `IndexPlan`.
    pub index_plan: Option<PhysicalPlan>,
    /// Go `TablePlan`.
    pub table_plan: Option<PhysicalPlan>,
    /// Go `ExtraHandleCol`: the table side's int handle a keep-order read
    /// sorts its rows back into index order by.
    pub extra_handle_col: Option<Column>,
    /// Go `CommonHandleCols`.
    pub common_handle_cols: Vec<Column>,
    /// Go `IndexLookUpPushDown`, true after `tryPushDownLookUp` succeeds.
    pub index_look_up_push_down: bool,
    /// Go `KeepOrder`.
    pub keep_order: bool,
    /// Go `ExpectedCnt`, from the cop task's `ExpectCnt` — the paging
    /// decision in the ver2 cost reads it.
    pub expected_cnt: u64,
    /// Go `Paging`, selected by the reader cost path when paging is enabled
    /// and `ExpectedCnt` is at most `paging.Threshold`.
    pub paging: bool,
    /// Go `PushedLimit` (`physicalop.PushedDownLimit`), sunk by
    /// `sinkIntoIndexLookUp` after conversion.
    pub pushed_limit: Option<PushedDownLimit>,
    /// Go `PlanPartInfo`.
    pub plan_part_info: Option<std::sync::Arc<PhysPlanPartInfo>>,
}

impl PhysicalIndexLookUpReader {
    /// Go `PhysicalIndexLookUpReader.Init`.
    #[must_use]
    pub fn init(
        mut self,
        allocator: &PlanIdAllocator,
        offset: i32,
        index_look_up_push_down_by: IndexLookUpPushDownByType,
        session: Option<&dyn MppWarningSink>,
    ) -> Self {
        self.base = BasePhysicalPlan::new(allocator, "IndexLookUp", offset);
        if let Some(table_plan) = &self.table_plan {
            self.base.base.set_schema_shared(table_plan.schema_shared().cloned());
            self.base.base.set_stats_shared(table_plan.stats_shared().cloned());
        }
        self.try_push_down_look_up(allocator, index_look_up_push_down_by, session);
        self
    }

    /// Go `tryPushDownLookUp`: the lookup is done in TiKV when the path asks
    /// for it.
    fn try_push_down_look_up(
        &mut self,
        allocator: &PlanIdAllocator,
        tp: IndexLookUpPushDownByType,
        session: Option<&dyn MppWarningSink>,
    ) {
        if tp == IndexLookUpPushDownByType::None {
            return;
        }
        if self.keep_order {
            // The keep order is only known once the plan is built, so
            // `checkIndexLookUpPushDownSupported` cannot refuse it.
            if let (IndexLookUpPushDownByType::Hint, Some(session)) = (tp, session) {
                session.set_hint_warning(
                    "hint INDEX_LOOKUP_PUSHDOWN is inapplicable, keep order is not supported.",
                );
            }
            return;
        }
        let (Some(index_plan), Some(table_plan)) = (&mut self.index_plan, &mut self.table_plan) else {
            return;
        };
        match build_push_down_index_look_up_plan(
            allocator,
            index_plan,
            table_plan,
            !self.common_handle_cols.is_empty(),
        ) {
            Ok(index_look_up_plan) => *index_plan = index_look_up_plan,
            Err(error) => {
                // This should not happen; the original plan still works.
                tidb_logutil::bg_logger()
                    .warn("try to push down index lookup failed", &[tidb_logutil::zap_error(&error)]);
                return;
            }
        }
        // It is hard to estimate how many rows can be looked up locally, so
        // the rows TiDB looks up are shown as none and the reader's are the
        // index plan's.
        reset_row_count_as_zero_recursively(table_plan);
        self.base.base.set_stats_shared(index_plan.stats_shared().cloned());
        self.index_look_up_push_down = true;
    }

    /// Go `IndexPlans` and `IndexPlansUnNatureOrders`
    /// (`FlattenTreePushDownPlan(p.IndexPlan)` in `Init`): the index side's
    /// operators in post order -- Go's list holds the tree's own operators,
    /// as this view does -- and the parent of each child whose parent is
    /// not the next entry.
    #[must_use]
    pub fn index_plans(&self) -> (Vec<&PhysicalPlan>, std::collections::BTreeMap<usize, usize>) {
        self.index_plan
            .as_ref()
            .map(flatten_tree_push_down_plan)
            .unwrap_or_default()
    }

    /// Go `TablePlans` (`FlattenListPushDownPlan(p.TablePlan)` in `Init`):
    /// the table side's operators, leaf first.
    #[must_use]
    pub fn table_plans(&self) -> Vec<&PhysicalPlan> {
        self.table_plan
            .as_ref()
            .map(flatten_list_push_down_plan)
            .unwrap_or_default()
    }
}

/// Go `resetRowCountAsZeroRecursively`.
fn reset_row_count_as_zero_recursively(plan: &mut PhysicalPlan) {
    let stats = plan.stats_info().map(|stats| stats.scale(0.0, 1.0));
    plan.base_mut().base.set_stats(stats);
    for child in plan.base_mut().children_mut() {
        reset_row_count_as_zero_recursively(child);
    }
}

/// Go `BuildIndexLookUpTask`: the double read of a cop task as a root task.
/// The projection onto the task's original schema is left out when the table
/// side already holds a pushed partial aggregate, whose schema the final one
/// reads.
pub(crate) fn build_index_look_up_task(
    allocator: &PlanIdAllocator,
    mut t: CopTask,
    session: Option<&dyn MppWarningSink>,
) -> Result<RootTask, PlanError> {
    let offset = t.table_plan.as_ref().map_or(0, PhysicalPlan::query_block_offset);
    let agg_pushed_down =
        matches!(t.table_plan, Some(PhysicalPlan::HashAgg(_) | PhysicalPlan::StreamAgg(_)));
    let reader = PhysicalIndexLookUpReader {
        table_plan: t.table_plan.take(),
        index_plan: t.index_plan.take(),
        extra_handle_col: t.extra_handle_col.take(),
        common_handle_cols: std::mem::take(&mut t.common_handle_cols),
        expected_cnt: t.expect_cnt,
        keep_order: t.keep_order,
        plan_part_info: t.phys_plan_part_info.take(),
        ..PhysicalIndexLookUpReader::default()
    }
    .init(allocator, offset, t.index_lookup_push_down_by, session);
    let mut plan = PhysicalPlan::IndexLookUpReader(PlanBox::new(reader));
    if t.need_extra_proj && !agg_pushed_down {
        let schema = t
            .origin_schema
            .take()
            .ok_or_else(|| PlanError::internal("NeedExtraProj requires the cop task's OriginSchema"))?;
        plan = PhysicalPlan::Projection(PlanBox::new(PhysicalProjection::of_columns(plan, schema, allocator)));
    }
    let mut new_task = RootTask::default();
    new_task.set_plan(plan);
    new_task.index_join_info = t.index_join_info.take();
    if t.warnings.warning_count() > 0 {
        new_task.warnings.copy_of(&t.warnings);
    }
    Ok(new_task)
}
