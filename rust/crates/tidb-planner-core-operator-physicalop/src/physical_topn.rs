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

//! Go `pkg/planner/core/operator/physicalop/physical_topn.go`.

use tidb_expr::expression::Expression;
use tidb_planner_core_operator_logicalop::{LogicalPlan, LogicalTopN};
use tidb_planner_property::{interpret_vector_search_expr, PartialOrderInfo, PhysicalProperty, SortItem, TaskType};

use crate::exhaust_context::ExhaustContext;
use crate::{get_phys_limits, match_items, BasePhysicalPlan, PhysicalPlan, PlanBox};

/// Go `physicalop.PhysicalTopN` (`physical_topn.go:37`), the planning
/// slice: expression-borne `ByItems`, the K-heap partition order, the
/// offset/count pair, and partial-order prefix-index metadata.
#[derive(Clone, Debug, Default)]
pub struct PhysicalTopN {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `ByItems`.
    pub by_items: Vec<tidb_expression_aggregation::ByItems>,
    /// Go `PartitionBy`.
    pub partition_by: Vec<tidb_planner_property::SortItem>,
    /// Go `Offset`.
    pub offset: u64,
    /// Go `Count`.
    pub count: u64,
    /// Go `PrefixCol`, by `UniqueID`; `None` when partial-order prefix-index
    /// optimization is unused.
    pub prefix_col: Option<i64>,
    /// Go `PrefixLen`, in bytes.
    pub prefix_len: usize,
}

/// Go `ExhaustPhysicalPlans4LogicalTopN`: PhysicalTopN and PhysicalLimit are
/// in different slices, so we can support preferring a specific LIMIT or TopN
/// within one slice. For example, among all LIMIT tasks, we prefer the one
/// pushed down to TiKV. Then we compare the preferred task from each slice by
/// their actual cost.
#[must_use]
pub fn exhaust_physical_plans_4_logical_top_n(
    lt: &LogicalTopN,
    prop: &PhysicalProperty,
    ctx: &ExhaustContext<'_>,
) -> (Vec<Vec<PhysicalPlan>>, bool) {
    if !match_items(prop, &lt.by_items) {
        return (Vec::new(), true);
    }
    (vec![get_phys_top_n(lt, prop, ctx), get_phys_limits(lt, prop, ctx)], true)
}

/// Go `PhysicalTopN{…}.Init(…)` over a logical TopN, with its schema.
fn new_physical_top_n(lt: &LogicalTopN, child_prop: PhysicalProperty, ctx: &ExhaustContext<'_>) -> PhysicalPlan {
    let mut base = BasePhysicalPlan::init(
        ctx.allocator,
        LogicalTopN::TYPE,
        lt.base.base.query_block_offset(),
        lt.base.base.stats_shared().cloned(),
        vec![Some(child_prop)],
    );
    base.base.set_schema_shared(lt.base.schema_or_child_schema().cloned());
    PhysicalPlan::TopN(PlanBox::new(PhysicalTopN {
        base,
        by_items: lt.by_items.clone(),
        partition_by: lt.partition_by.clone(),
        offset: lt.offset,
        count: lt.count,
        prefix_col: None,
        prefix_len: 0,
    }))
}

/// The order `lt` asks for when every item is a plain column.
fn column_order(lt: &LogicalTopN) -> Option<Vec<SortItem>> {
    lt.by_items
        .iter()
        .map(|item| match &item.expr {
            Expression::Column(column) => Some(SortItem::new(column.clone(), item.desc)),
            _ => None,
        })
        .collect()
}

/// Go `getPhysTopN`.
fn get_phys_top_n(lt: &LogicalTopN, prop: &PhysicalProperty, ctx: &ExhaustContext<'_>) -> Vec<PhysicalPlan> {
    let child_prop = |task_tp| PhysicalProperty {
        task_tp,
        expected_cnt: f64::MAX,
        cte_producer_status: prop.cte_producer_status,
        no_cop_push_down: prop.no_cop_push_down,
        ..PhysicalProperty::default()
    };
    // Generate candidate plans for partial order optimization using prefix index FIRST.
    // This is important because when use_index hint is used with a prefix index,
    // we need to set ForcePartialOrder flag before other candidates are evaluated.
    // Otherwise, normal TopN plans without partial order optimization might be selected.
    let mut ret = Vec::with_capacity(6);
    if can_use_partial_order_4_top_n(lt, ctx) {
        ret.extend(get_phys_top_n_with_partial_order_property(lt, child_prop(TaskType::CopMultiRead), ctx));
    }
    // When TopN is directly above a DataSource, set AdvisorySortItems so that
    // IndexMerge can prefer partial paths that satisfy the ORDER BY.
    // This enables pushing Limit to ordered partial paths.
    let data_source = match lt.base.children().first() {
        Some(LogicalPlan::DataSource(ds)) => Some(ds),
        _ => None,
    };
    let advisory_sort_items = data_source.and_then(|_| column_order(lt)).filter(|items| !items.is_empty());
    // topN should always generate rootTaskType for:
    // case1: after v7.5, since tiFlash Cop has been banned, mppTaskType may return invalid task when there are some root conditions.
    // case2: for index merge case which can only be run in root type, topN and limit can't be pushed to the inside index merge when it's an intersection.
    // note: don't change the task enumeration order here.
    ret.push(new_physical_top_n(lt, child_prop(TaskType::CopSingleRead), ctx));
    ret.push(new_physical_top_n(lt, child_prop(TaskType::CopMultiRead), ctx));
    // The AdvisorySortItems optimization may not fully succeed (e.g. the global filter blocks the LIMIT pushdown),
    // in this case, it may generate a plan with unnecessary `keep order: true`. So we add this plan as an extra
    // candidate instead of replacing the original plan.
    if let Some(advisory_sort_items) = advisory_sort_items {
        let advisory = PhysicalProperty { advisory_sort_items, ..child_prop(TaskType::CopMultiRead) };
        ret.push(new_physical_top_n(lt, advisory, ctx));
    }
    ret.push(new_physical_top_n(lt, child_prop(TaskType::Root), ctx));
    if !ctx.mpp_allowed {
        return ret;
    }
    ret.push(new_physical_top_n(lt, child_prop(TaskType::Mpp), ctx));

    // If we can generate MPP task and there's vector distance function in the order by column.
    // We will try to generate a property for possible vector indexes.
    let [item] = lt.by_items.as_slice() else {
        return ret;
    };
    let Some(vs_info) = interpret_vector_search_expr(&item.expr) else {
        return ret;
    };
    // Currently vector index only accept ascending order.
    if item.desc {
        return ret;
    }
    // Currently, we only deal with the case the TopN is directly above a DataSource,
    // and reject any filters.
    if data_source.is_none_or(|ds| !ds.pushed_down_conds.is_empty()) {
        return ret;
    }
    let mut result_prop = PhysicalProperty { no_cop_push_down: false, ..child_prop(TaskType::Mpp) };
    result_prop.vector_prop.search_info = Some(Box::new(vs_info));
    result_prop.vector_prop.top_k = (lt.count + lt.offset) as u32;
    ret.push(new_physical_top_n(lt, result_prop, ctx));
    ret
}

/// Go `getPhysTopNWithPartialOrderProperty`: ORDER BY must be simple column
/// references for partial order optimization.
fn get_phys_top_n_with_partial_order_property(
    lt: &LogicalTopN,
    child_prop: PhysicalProperty,
    ctx: &ExhaustContext<'_>,
) -> Option<PhysicalPlan> {
    let partial_order_info = Some(PartialOrderInfo { sort_items: column_order(lt)? });
    Some(new_physical_top_n(lt, PhysicalProperty { partial_order_info, ..child_prop }, ctx))
}

/// Go `canUsePartialOrder4TopN`.
fn can_use_partial_order_4_top_n(lt: &LogicalTopN, ctx: &ExhaustContext<'_>) -> bool {
    tidb_variable::relevant_opt::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_PARTIAL_ORDERED_INDEX_FOR_TOP_N);
    ctx.sctx.is_partial_ordered_index_for_top_n_enabled()
        && !lt.by_items.is_empty()
        && lt.base.children().first().is_some_and(check_partial_order_pattern)
}

/// Go `checkPartialOrderPattern`: only selections and projections (whose
/// columns `TryToGetChildProp` checks) between the TopN and its table.
fn check_partial_order_pattern(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::DataSource(_) => true,
        LogicalPlan::Selection(_) | LogicalPlan::Projection(_) => {
            matches!(plan.children(), [child] if check_partial_order_pattern(child))
        }
        _ => false,
    }
}
