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

//! Go `pkg/planner/core/operator/physicalop/physical_window.go`.

use tidb_kv::store_type::StoreType;
use tidb_planner_core_operator_logicalop::{window, LogicalWindow};
use tidb_planner_property::{MppPartitionType, PhysicalProperty, TaskType};

use crate::enforce::{get_expr_ctx, push_down_reporter};
use crate::exhaust_context::ExhaustContext;
use crate::{BasePhysicalPlan, ColumnSortItem, PhysicalPlan};

/// Go `physicalop.PhysicalWindow` (`physical_window.go:38`).
#[derive(Clone, Debug, Default)]
pub struct PhysicalWindow {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `WindowFuncDescs`, one per trailing schema column.
    pub window_func_descs: Vec<tidb_expression_aggregation::WindowFuncDesc>,
    /// Go `PartitionBy`.
    pub partition_by: Vec<ColumnSortItem>,
    /// Go `OrderBy`.
    pub order_by: Vec<ColumnSortItem>,
    /// Go `Frame`.
    pub frame: Option<window::WindowFrame>,
    /// Go `StoreTp`: TiFlash for the window an MPP task runs.
    pub store_tp: StoreType,
}

/// Go `WindowFuncDesc.CanPushDownToTiFlash` (`window_func.go:145`).
fn window_func_can_push_down_to_tiflash(
    desc: &tidb_expression_aggregation::WindowFuncDesc,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    report: &dyn Fn(String),
) -> bool {
    tidb_expr::infer_pushdown::can_exprs_push_down_reporting(
        &desc.base.args,
        StoreType::TiFlash,
        blacklist,
        report,
    ) && matches!(
        desc.base.name.as_str(),
        "row_number"
            | "rank"
            | "dense_rank"
            | "lead"
            | "lag"
            | "first_value"
            | "last_value"
            | "sum"
            | "count"
            | "avg"
            | "max"
            | "min"
    )
}

/// Go `tryToGetMppWindows` (`physical_window.go:340`).
fn try_to_get_mpp_windows(
    window: &LogicalWindow,
    prop: &PhysicalProperty,
    ctx: &ExhaustContext<'_>,
) -> Vec<PhysicalPlan> {
    let raise = |message: &str| ctx.raise_warning_when_mpp_enforced(message);
    let blacklist = ctx.sctx.expr_pushdown_blacklist();
    let report = push_down_reporter(Some(ctx.sctx));
    if !prop.is_sort_item_all_for_partition() {
        return Vec::new();
    }
    if prop.task_tp != TaskType::Root && prop.task_tp != TaskType::Mpp {
        return Vec::new();
    }
    if prop.mpp_partition_tp == MppPartitionType::Broadcast {
        return Vec::new();
    }
    let mut all_supported = true;
    for desc in &window.window_func_descs {
        if !window_func_can_push_down_to_tiflash(desc, blacklist, &report) {
            raise(&format!(
                "MPP mode may be blocked because window function `{}` or its arguments are not supported now.",
                desc.base.name
            ));
            all_supported = false;
        } else if !tidb_expr::infer_pushdown::is_push_down_enabled(
            blacklist,
            &desc.base.name,
            StoreType::TiFlash,
        ) {
            raise(&format!(
                "MPP mode may be blocked because window function `{}` is blocked by blacklist, check `table mysql.expr_pushdown_blacklist;` for more information.",
                desc.base.name
            ));
            return Vec::new();
        }
    }
    if !all_supported {
        return Vec::new();
    }
    if let Some(frame) = window
        .frame
        .as_ref()
        .filter(|frame| frame.frame_type == window::FrameType::Ranges)
    {
        let bounds = [frame.start.as_ref(), frame.end.as_ref()];
        let expr_ctx = get_expr_ctx(Some(ctx.sctx));
        let zone = expr_ctx.time_zone();
        let pc = tidb_expr::expr_to_pb::PbConverter::new(expr_ctx, false, &zone);
        for bound in bounds.into_iter().flatten() {
            if let Err(error) = tidb_expr::expr_to_pb::expressions_to_pb_list(&pc, &bound.calc_funcs) {
                raise(&format!(
                    "MPP mode may be blocked because window function frame can't be pushed down, because {error}"
                ));
                return Vec::new();
            }
            if !tidb_expr::infer_pushdown::can_exprs_push_down_reporting(
                &bound.calc_funcs,
                StoreType::TiFlash,
                blacklist,
                &report,
            ) {
                raise("MPP mode may be blocked because window function frame can't be pushed down");
                return Vec::new();
            }
        }
        if !bounds
            .into_iter()
            .flatten()
            .all(|bound| window.check_comparison_for_tiflash(bound))
        {
            raise("MPP mode may be blocked because window function frame can't be pushed down, because Duration vs Datetime is invalid comparison as TiFlash can't handle it so far.");
            return Vec::new();
        }
    }

    let by_items: Vec<tidb_planner_property::SortItem> = window
        .partition_by
        .iter()
        .chain(&window.order_by)
        .map(|item| tidb_planner_property::SortItem::new(item.col.clone(), item.desc))
        .collect();
    let mut child_prop = PhysicalProperty {
        expected_cnt: f64::MAX,
        can_add_enforcer: true,
        sort_items: by_items.clone(),
        task_tp: TaskType::Mpp,
        sort_items_for_partition: by_items,
        cte_producer_status: prop.cte_producer_status,
        ..PhysicalProperty::default()
    };
    if !prop.is_prefix(&child_prop) {
        return Vec::new();
    }
    if window.partition_by.is_empty() {
        child_prop.mpp_partition_tp = MppPartitionType::SinglePartition;
    } else {
        // Go `LogicalWindow.GetPartitionKeys`.
        let mut partition_cols: Vec<tidb_planner_property::MppPartitionColumn> = window
            .partition_by
            .iter()
            .map(|item| tidb_planner_property::MppPartitionColumn::from_column(item.col.clone()))
            .collect();
        // Match the parent's required partition.
        if prop.mpp_partition_tp == MppPartitionType::Hash {
            match prop.is_subset_of(&partition_cols) {
                Some(matches) if !matches.is_empty() => {
                    partition_cols = tidb_planner_property::choose_partition_keys(&partition_cols, &matches);
                }
                _ => return Vec::new(),
            }
        }
        child_prop.mpp_partition_tp = MppPartitionType::Hash;
        child_prop.mpp_partition_cols = partition_cols;
    }
    if prop.mpp_partition_tp == MppPartitionType::SinglePartition
        && child_prop.mpp_partition_tp != MppPartitionType::SinglePartition
    {
        return Vec::new();
    }
    vec![physical_window(window, prop, child_prop, StoreType::TiFlash, ctx)]
}

fn physical_window(
    window: &LogicalWindow,
    prop: &PhysicalProperty,
    child_prop: PhysicalProperty,
    store_tp: StoreType,
    ctx: &ExhaustContext<'_>,
) -> PhysicalPlan {
    let mut base = BasePhysicalPlan::init(
        ctx.allocator,
        LogicalWindow::TYPE,
        window.base.base.query_block_offset(),
        ctx.scale_by_expect_cnt(&window.base, prop),
        vec![Some(child_prop)],
    );
    base.base.set_schema_shared(window.base.base.schema_shared().cloned());
    PhysicalPlan::Window(crate::PlanBox::new(PhysicalWindow {
        base,
        window_func_descs: window.window_func_descs.clone(),
        partition_by: window.partition_by.clone(),
        order_by: window.order_by.clone(),
        frame: window.frame.clone(),
        store_tp,
    }))
}

/// Go `ExhaustPhysicalPlans4LogicalWindow`: the MPP windows when MPP may be
/// used, then -- unless the parent needs an MPP task -- the TiDB window, whose
/// child is read in the `PartitionBy ++ OrderBy` order.
#[must_use]
pub fn exhaust_physical_plans_4_logical_window(
    window: &LogicalWindow,
    prop: &PhysicalProperty,
    ctx: &ExhaustContext<'_>,
) -> Vec<PhysicalPlan> {
    // we lift the p.CanPushToCop(tiFlash) check here.
    let mut windows = if ctx.mpp_allowed && ctx.should_check_tiflash_push_down(window.base.has_tiflash()) {
        try_to_get_mpp_windows(window, prop, ctx)
    } else {
        Vec::new()
    };
    // if there needs a mpp task, we don't generate tidb window function.
    if prop.task_tp == TaskType::Mpp {
        return windows;
    }
    let mut by_items = window.partition_by.clone();
    by_items.extend(window.order_by.iter().cloned());
    let child_prop = PhysicalProperty {
        sort_items: by_items
            .iter()
            .map(|item| tidb_planner_property::SortItem::new(item.col.clone(), item.desc))
            .collect(),
        task_tp: TaskType::Root,
        expected_cnt: f64::MAX,
        can_add_enforcer: true,
        cte_producer_status: prop.cte_producer_status,
        no_cop_push_down: prop.no_cop_push_down,
        ..PhysicalProperty::default()
    };
    if !prop.is_prefix(&child_prop) {
        return Vec::new();
    }
    windows.push(physical_window(window, prop, child_prop, StoreType::TiKv, ctx));
    windows
}
