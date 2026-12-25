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

//! The physical plan tree.
//!
//! Go sources:
//! * `pkg/planner/core/base/plan_base.go` — the `PhysicalPlan` interface
//!   (lines 97-168) and `PhysicalJoin` (375-380).
//! * `pkg/planner/core/operator/physicalop/base_physical_plan.go` — the
//!   `BasePhysicalPlan` struct and its default bodies (lines 120-371).
//!
//! SEED of `pkg/planner/core`: the tree and its method surface land here; the
//! operator set does not. The closed-enum rationale is the same as
//! [`tidb_planner_core_operator_logicalop`]'s and is argued there.
//!
//! # Narrowings, by name
//!
//! * `Attach2Task(...Task) Task`. `base.Task` (`pkg/planner/core/task.go`) is
//!   not transcreated. The method keeps its place in the surface as a `todo`
//!   rather than being typed against a placeholder task.
//! * `ToPB(ctx, storeType) (*tipb.Executor, error)`. The `tipb` executor
//!   protobuf is owned by `tidb-proto`, but the per-operator conversion is a
//!   later batch; Go's own base body is an error return
//!   (`"plan %s fails converts to PB"`), which is what this returns.
//! * `probeParents` is carried, but `GetEstRowCountForDisplay` and
//!   `GetActualProbeCnt` need `utilfuncp.GetEstimatedProbeCntFromProbeParents`
//!   and the runtime stats collector, neither of which is here.
//! * `MemoryUsage` returns a source-shaped estimate over the Rust layout; see
//!   [`tidb_planner_core_base`].

#![recursion_limit = "256"]

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;
#[cfg(test)]
mod physical_sort_tests;

pub mod task;
pub mod to_pb;
pub mod enforce;
pub mod final_mode_agg;
pub mod fragment;
pub mod fk_plan;
pub mod physical_calc_found_rows;
pub mod physical_table_reader;
pub mod pushdown;

mod memory;
pub mod part_info;
pub mod runtime_filter;
pub mod range_rebuild;
pub mod tiflash_predicate_push_down;
pub use part_info::PhysPlanPartInfo;
use tidb_planner_property::stats_info::HistCollExt as _;
use tidb_planner_cardinality::derive_stats::StatsInfoScale;
pub mod shuffle;
pub mod single_scan_index_join;
pub mod storage_engine_usage;
pub use shuffle::{PhysicalShuffle, PhysicalShuffleReceiverStub};

use tidb_expr::expression::Expression;
use tidb_expr::expression::{Column, CorrelatedColumn};
use tidb_expr::schema::Schema;

use tidb_planner_costusage::{CostVer2, PlanCostOption};
use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_property::{
    choose_partition_keys, ColumnSortItem, MppPartitionColumn, MppPartitionType, PhysicalProperty,
    TaskType,
};
use crate::physical_table_reader::{
    MissingTableDescriptorError, ReadReqType, TableScanCountError,
};
use tidb_planner_core_base::{BasePlan, PlanError, PlanIdAllocator};
use tidb_planner_property::stats_info::StatsInfo;
use crate::task::{RootTask, Task};

/// Go `physicalop.BasePhysicalPlan` (`base_physical_plan.go:120`).
///
/// The `Self base.PhysicalPlan` back-pointer is dropped for the same reason
/// as [`tidb_planner_core_operator_logicalop::BaseLogicalPlan`]'s: an enum dispatches on its
/// variant.
#[derive(Clone, Debug, Default)]
pub struct BasePhysicalPlan {
    /// Go's embedded `baseimpl.Plan`.
    pub base: BasePlan,
    /// Go `children`.
    children: Vec<PhysicalPlan>,
    /// Go `childrenReqProps`, `plan-cache-clone:"shallow"`: the property each
    /// child was planned under.
    children_req_props: Vec<Option<PhysicalProperty>>,
    /// Go `PlanCostInit`.
    pub plan_cost_init: bool,
    /// Go `PlanCost`, the model-ver1 cost.
    pub plan_cost: f64,
    /// Go `PlanCostVer2`, `plan-cache-clone:"shallow"`, with the
    /// `PlanCostInit` that guards it (see [`PlanCostVer2Cache`]).
    pub plan_cost_ver2: PlanCostVer2Cache,
    /// Go `probeParents`: the index joins and applies with this operator on
    /// their inner side, which is what makes a `StatsInfo` row count a
    /// per-probe rather than a total count.
    probe_parents: Vec<i32>,
    /// Go `TiFlashFineGrainedShuffleStreamCount`.
    pub tiflash_fine_grained_shuffle_stream_count: u64,
}

/// A physical operator as the plan tree holds it: Go's `*PhysicalXxx`
/// pointer. A clone shares the operator; a write through [`DerefMut`]
/// copies only that operator when another plan still shares it (its children
/// stay shared), so plans keep value semantics while candidate tasks, cached
/// plans and the process list share subtrees as Go's pointers do.
///
/// [`DerefMut`]: std::ops::DerefMut
pub struct PlanBox<T>(tidb_hack::shared::Shared<T>);

impl<T> PlanBox<T> {
    /// Holds `op` unshared.
    pub fn new(op: T) -> Self {
        Self(tidb_hack::shared::Shared::new(op))
    }

    /// The operator by value: moved out when unshared, copied otherwise.
    pub fn into_inner(this: Self) -> T
    where
        T: Clone,
    {
        this.0.into_inner()
    }

    /// Whether `a` and `b` are the same operator.
    pub fn ptr_eq(a: &Self, b: &Self) -> bool {
        a.0.ptr_eq(&b.0)
    }
}

impl<T> Clone for PlanBox<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> std::ops::Deref for PlanBox<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T: Clone> std::ops::DerefMut for PlanBox<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for PlanBox<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&*self.0, formatter)
    }
}

impl<T: Default> Default for PlanBox<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

/// Go `PlanCostInit` + `PlanCostVer2`: `GetPlanCostVer2` stores the cost on
/// the operator the first time it prices it, and every later pricing returns
/// that cost unless `CostFlagRecalculate` is set. Go writes the fields through
/// the operator pointer the task holds; pricing here reads the plan through a
/// shared reference, so the cache is interior-mutable. A clone copies the
/// cached cost, as Go's shallow copy does.
#[derive(Debug, Default)]
pub struct PlanCostVer2Cache(tidb_goruntime::sync::Mutex<Option<CostVer2>>);

impl PlanCostVer2Cache {
    /// The cached cost, `None` while `PlanCostInit` is false.
    #[must_use]
    pub fn get(&self) -> Option<CostVer2> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
    }

    /// Go `p.PlanCostVer2 = cost; p.PlanCostInit = true`.
    pub fn set(&self, cost: CostVer2) {
        *self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(cost);
    }
}

impl Clone for PlanCostVer2Cache {
    fn clone(&self) -> Self {
        Self(tidb_goruntime::sync::Mutex::new(self.get()))
    }
}

impl BasePhysicalPlan {
    /// Go `NewBasePhysicalPlan(ctx, tp, self, offset)` (`base_physical_plan.go:366`).
    #[must_use]
    pub fn new(
        allocator: &PlanIdAllocator,
        tp: impl Into<tidb_ast::Name>,
        query_block_offset: i32,
    ) -> Self {
        Self {
            base: BasePlan::new(allocator, tp, query_block_offset),
            ..Self::default()
        }
    }

    /// A base with a caller-chosen plan id; see [`BasePlan::with_id`].
    #[must_use]
    pub fn with_id(id: i32, tp: impl Into<tidb_ast::Name>, query_block_offset: i32) -> Self {
        Self {
            base: BasePlan::with_id(id, tp, query_block_offset),
            ..Self::default()
        }
    }

    /// Go `Children()` (`<7th>`).
    #[must_use]
    pub fn children(&self) -> &[PhysicalPlan] {
        &self.children
    }

    /// Mutable access to the child vector.
    pub const fn children_mut(&mut self) -> &mut Vec<PhysicalPlan> {
        &mut self.children
    }

    /// Go `SetChildren(...)` (`<8th>`).
    pub fn set_children(&mut self, children: Vec<PhysicalPlan>) {
        self.children = children;
    }

    /// Go `SetChild(i, child)` (`<9th>`); indexing preserves Go's panic on an
    /// out-of-range index while returning the replaced child for valid slots.
    pub fn set_child(&mut self, i: usize, child: PhysicalPlan) -> Option<PhysicalPlan> {
        Some(std::mem::replace(&mut self.children[i], child))
    }

    /// Takes the children, leaving the node childless.
    #[must_use]
    pub fn take_children(&mut self) -> Vec<PhysicalPlan> {
        std::mem::take(&mut self.children)
    }

    /// Go `GetChildReqProps(idx)` (`<4th>`).
    #[must_use]
    pub fn child_req_prop(&self, idx: usize) -> Option<&PhysicalProperty> {
        self.children_req_props[idx].as_ref()
    }

    /// Go `len(p.childrenReqProps) > 0 && p.childrenReqProps[0] != nil`: the
    /// first child's required property, if any was recorded.
    #[must_use]
    pub fn first_child_req_prop(&self) -> Option<&PhysicalProperty> {
        self.children_req_props.first().and_then(Option::as_ref)
    }

    /// Go `SetChildrenReqProps(reqProps)` (`base_physical_plan.go:356`).
    pub fn set_children_req_props(&mut self, props: Vec<Option<PhysicalProperty>>) {
        self.children_req_props = props;
    }

    /// Go `SetXthChildReqProps(x, reqProps)` (`base_physical_plan.go:361`).
    pub fn set_xth_child_req_props(&mut self, x: usize, prop: Option<PhysicalProperty>) {
        self.children_req_props[x] = prop;
    }

    /// Go `SetProbeParents(probeParents)` (`<17th>`), carried as plan ids
    /// because the parents are aliases into a tree this crate owns by value.
    pub fn set_probe_parents(&mut self, probe_parents: Vec<i32>) {
        self.probe_parents = probe_parents;
    }

    /// The recorded probe-parent plan ids.
    #[must_use]
    pub fn probe_parents(&self) -> &[i32] {
        &self.probe_parents
    }

    /// Go `BasePhysicalPlan.ExplainInfo()`, which overrides `baseimpl.Plan`'s
    /// `"N/A"` with the empty string (`base_physical_plan.go:145`).
    #[must_use]
    pub const fn explain_info() -> &'static str {
        ""
    }

    /// Go `ExplainNormalizedInfo()` (`<13th>`), whose base body is empty.
    #[must_use]
    pub const fn explain_normalized_info() -> &'static str {
        ""
    }
}

/// Go `physicalop.PhysicalSelection` (`physical_selection.go`, whole file):
/// a filter.
#[derive(Clone, Debug, Default)]
pub struct PhysicalSelection {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `Conditions`: the CNF conjuncts this filter applies.
    pub conditions: tidb_expr::expression::SharedConditions,
    /// Go `FromDataSource`: "whether this Selection is from a DataSource",
    /// read only by the cost model for compatibility (Go names issue
    /// #36243 for its planned removal).
    pub from_data_source: bool,
}

/// Go `ExhaustPhysicalPlans4LogicalSelection` (`physical_selection.go:54`):
/// one root-side Selection per admitted child property, its stats scaled to
/// the parent's expected count.
///
/// Go builds up to TWO child properties. The second is the MPP property,
/// admitted only when `canPushDownToTiFlash` — a guard over TiFlash
/// replicas (`GetHasTiFlash`), virtual columns, and
/// `expression.CanExprsPushDown`.
/// `admitIndexJoinProps` narrows the same way: with no index-join property
/// on the ported [`PhysicalProperty`], Go's function returns the property
/// list unchanged, which is this body.
#[must_use]
pub fn exhaust_physical_plans_4_logical_selection(
    p: &tidb_planner_core_operator_logicalop::LogicalSelection,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
) -> Vec<PhysicalPlan> {
    exhaust_physical_plans_4_logical_selection_with_mpp(
        p,
        prop,
        allocator,
        skew_ratio,
        false,
        &Default::default(),
        true,
        &|_| {},
    )
}

/// MPP-aware form of [`exhaust_physical_plans_4_logical_selection`].
#[must_use]
pub fn exhaust_physical_plans_4_logical_selection_with_mpp(
    p: &tidb_planner_core_operator_logicalop::LogicalSelection,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
    mpp_allowed: bool,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    tiflash_in_isolation_read: bool,
    report: &dyn Fn(String),
) -> Vec<PhysicalPlan> {
    let mut child_prop = prop.clone_essential_fields();
    child_prop.index_join_prop = prop.index_join_prop.clone();
    let stats = p
        .base
        .base
        .stats_info()
        .map(|stats| stats.scale_by_expect_cnt(prop.expected_cnt, skew_ratio));
    let contains_virtual_column = p.conditions.iter().any(|expr| {
        tidb_expr::simple_expr::any_column(expr, &|column| column.virtual_expr.is_some())
    });
    let mut child_props = vec![child_prop];
    // we lift the p.CanPushDown(kv.TiFlash) check here, which may depend on the children.
    // Guard with TiFlash availability to avoid emitting TiFlash pushdown warnings when no TiFlash path exists.
    let can_push_down_to_tiflash = p.base.has_tiflash()
        && tiflash_in_isolation_read
        && !contains_virtual_column
        && tidb_expr::infer_pushdown::can_exprs_push_down_reporting(
            &p.conditions,
            tidb_kv::store_type::StoreType::TiFlash,
            blacklist,
            report,
        );
    if prop.task_tp != TaskType::Mpp && mpp_allowed && can_push_down_to_tiflash
    {
        let mut mpp_prop = prop.clone_essential_fields();
        mpp_prop.task_tp = TaskType::Mpp;
        mpp_prop.index_join_prop = prop.index_join_prop.clone();
        child_props.push(mpp_prop);
    }
    child_props
        .into_iter()
        .map(|child_prop| {
            let mut base = BasePhysicalPlan::new(
                allocator,
                tidb_planner_core_operator_logicalop::LogicalSelection::TYPE,
                p.base.base.query_block_offset(),
            );
            base.base.set_stats(stats.clone());
            base.set_children_req_props(vec![Some(child_prop)]);
            PhysicalPlan::Selection(crate::PlanBox::new(PhysicalSelection {
                base,
                conditions: p.conditions.clone().into(),
                from_data_source: false,
            }))
        })
        .collect()
}

/// Go `ExhaustPhysicalPlans4LogicalUnionScan` (`physical_union_scan.go:41`):
/// one `PhysicalUnionScan` whose child is asked for the same property -- the
/// keep-order requirement is passed straight down because the union-scan
/// executor reads the underlying reader's order. A TiFlash property is
/// refused (the caller raises Go's MPP warning).
pub fn exhaust_physical_plans_4_logical_union_scan(
    p: &tidb_planner_core_operator_logicalop::LogicalUnionScan,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
) -> Vec<PhysicalPlan> {
    let mut child_prop = prop.clone_essential_fields();
    child_prop.index_join_prop = prop.index_join_prop.clone();
    let mut base = BasePhysicalPlan::new(
        allocator,
        tidb_planner_core_operator_logicalop::LogicalUnionScan::TYPE,
        p.base.base.query_block_offset(),
    );
    base.base.set_stats_shared(p.base.base.stats_shared().cloned());
    base.set_children_req_props(vec![Some(child_prop)]);
    vec![PhysicalPlan::UnionScan(crate::PlanBox::new(PhysicalUnionScan {
        base,
        conditions: p.conditions.clone().into(),
        handle_cols: p.handle_cols.clone(),
    }))]
}

/// Go `physicalop.PhysicalProjection` (`physical_projection.go`, whole
/// file).
#[derive(Clone, Debug, Default)]
pub struct PhysicalProjection {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `Exprs`: one expression per output column, in schema order.
    pub exprs: Vec<tidb_expr::expression::Expression>,
    /// Go `CalculateNoDelay`.
    pub calculate_no_delay: bool,
    /// Go `AvoidColumnEvaluator`, "ONLY used to avoid building
    /// columnEvaluator for the expressions of Projection which is child of
    /// Union operator" (issue #8141).
    pub avoid_column_evaluator: bool,
}

/// Go `ExhaustPhysicalPlans4LogicalProjection` (`physical_projection.go:49`):
/// one root-side Projection per admitted child property, its stats scaled
/// to the parent's expected count and its schema the logical projection's.
///
/// `TryToGetChildProp` decides admission: a required order that runs
/// through a computed expression cannot cross a projection, and the
/// enumeration returns empty. The TiFlash candidate follows Go's replica and
/// expression gates. The TiKV candidate follows Go's `AllowProjectionPushDown`,
/// expression-pushdown, virtual-column, and performance-benefit gates.
#[must_use]
pub fn exhaust_physical_plans_4_logical_projection(
    p: &tidb_planner_core_operator_logicalop::LogicalProjection,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
    allow_projection_push_down: bool,
) -> Vec<PhysicalPlan> {
    exhaust_physical_plans_4_logical_projection_with_mpp(
        p,
        prop,
        allocator,
        skew_ratio,
        allow_projection_push_down,
        false,
        &Default::default(),
        true,
        &|_| {},
    )
}

/// MPP-aware form of [`exhaust_physical_plans_4_logical_projection`].
#[must_use]
pub fn exhaust_physical_plans_4_logical_projection_with_mpp(
    p: &tidb_planner_core_operator_logicalop::LogicalProjection,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
    allow_projection_push_down: bool,
    mpp_allowed: bool,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    tiflash_in_isolation_read: bool,
    report: &dyn Fn(String),
) -> Vec<PhysicalPlan> {
    let Some(child_prop) = p.try_to_get_child_prop(prop) else {
        return Vec::new();
    };
    let stats = p
        .base
        .base
        .stats_info()
        .map(|stats| stats.scale_by_expect_cnt(prop.expected_cnt, skew_ratio));
    let mut child_props = vec![child_prop.clone()];
    // lift the recursive check of canPushToCop(tiFlash)
    if child_prop.skip_scan_info.is_none()
        && p.base.has_tiflash()
        && tiflash_in_isolation_read
        && child_prop.task_tp != TaskType::Mpp
        && mpp_allowed
        && tidb_expr::infer_pushdown::can_exprs_push_down_reporting(
            &p.exprs,
            tidb_kv::store_type::StoreType::TiFlash,
            blacklist,
            report,
        )
    {
        let mut mpp_prop = child_prop.clone_essential_fields();
        mpp_prop.task_tp = TaskType::Mpp;
        mpp_prop.index_join_prop = prop.index_join_prop.clone();
        child_props.push(mpp_prop);
    }
    let child_schema_len = p
        .base
        .children()
        .first()
        .and_then(tidb_planner_core_operator_logicalop::LogicalPlan::schema)
        .map_or(0, Schema::len);
    let contains_virtual_column = p.exprs.iter().any(|expr| {
        tidb_expr::simple_expr::any_column(expr, &|column| column.virtual_expr.is_some())
    });
    // lift the recursive check of canPushToCop(tikv)
    if child_prop.task_tp != TaskType::CopSingleRead
        && allow_projection_push_down
        && tidb_expr::infer_pushdown::can_exprs_push_down_reporting(
            &p.exprs,
            tidb_kv::store_type::StoreType::TiKv,
            blacklist,
            report,
        )
        && !contains_virtual_column
        && tidb_expr::expr_util::projection_benefits_from_pushed_down(&p.exprs, child_schema_len)
    {
        let mut cop_prop = child_prop.clone_essential_fields();
        cop_prop.task_tp = TaskType::CopSingleRead;
        cop_prop.skip_scan_info = child_prop.skip_scan_info.clone();
        child_props.push(cop_prop);
    }

    child_props
        .into_iter()
        .map(|mut child_prop| {
            child_prop.index_join_prop = prop.index_join_prop.clone();
            let mut base = BasePhysicalPlan::new(
                allocator,
                tidb_planner_core_operator_logicalop::LogicalProjection::TYPE,
                p.base.base.query_block_offset(),
            );
            base.base.set_stats(stats.clone());
            base.base.set_schema_shared(p.base.base.schema_shared().cloned());
            base.set_children_req_props(vec![Some(child_prop)]);
            PhysicalPlan::Projection(crate::PlanBox::new(PhysicalProjection {
                base,
                exprs: p.exprs.clone(),
                calculate_no_delay: p.calculate_no_delay,
                avoid_column_evaluator: false,
            }))
        })
        .collect()
}

impl PhysicalProjection {
    /// Go `RequiresSkipScan`: whether the projection was planned over a skip
    /// scan subtree.
    #[must_use]
    pub fn requires_skip_scan(&self) -> bool {
        self.base.first_child_req_prop().is_some_and(|prop| prop.skip_scan_info.is_some())
    }
}

/// Go `physicalop.PhysicalHashJoin`.
#[derive(Clone, Debug)]
pub struct PhysicalHashJoin {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `PhysicalHashJoin.Concurrency`, copied from the session when this
    /// candidate is created and retained as part of the cached plan.
    pub concurrency: usize,
    /// Go `BasePhysicalJoin.JoinType`.
    pub join_type: LogicalJoinType,
    /// Go `BasePhysicalJoin.InnerChildIdx`.
    pub inner_child_idx: usize,
    /// Go `PhysicalHashJoin.UseOuterToBuild`.
    pub use_outer_to_build: bool,
    /// Go `BasePhysicalJoin.LeftJoinKeys`.
    pub left_join_keys: Vec<tidb_expr::column::Column>,
    /// Go `BasePhysicalJoin.RightJoinKeys`.
    pub right_join_keys: Vec<tidb_expr::column::Column>,
    /// Go `BasePhysicalJoin.IsNullEQ`, aligned with the join keys.
    pub is_null_eq: Vec<bool>,
    /// Go `PhysicalHashJoin.EqualConditions`, retained as expressions in
    /// addition to the derived hash keys because Apply evaluates them against
    /// the merged child schema.
    pub equal_conditions: Vec<tidb_expr::expression::SharedScalarFunction>,
    /// Go `PhysicalHashJoin.NAEqualConditions`.
    pub na_equal_conditions: Vec<tidb_expr::expression::SharedScalarFunction>,
    /// Go `BasePhysicalJoin.LeftConditions`.
    pub left_conditions: Vec<tidb_expr::expression::Expression>,
    /// Go `BasePhysicalJoin.RightConditions`.
    pub right_conditions: Vec<tidb_expr::expression::Expression>,
    /// Go `BasePhysicalJoin.OtherConditions`.
    pub other_conditions: Vec<tidb_expr::expression::Expression>,
    /// Go `BasePhysicalJoin.DefaultValues`, used to pad the inner side of an
    /// outer join when the planner supplied non-NULL defaults.
    pub default_values: Vec<tidb_datatype::Datum>,
    /// Go `StoreTp`: TiFlash for a join an MPP task runs.
    pub store_tp: tidb_kv::store_type::StoreType,
    /// Go `MppShuffleJoin`: an MPP join whose sides are hash-exchanged
    /// rather than one side broadcast.
    pub mpp_shuffle_join: bool,
    /// Go `runtimeFilterList`: the filters built from this join's build side.
    pub runtime_filter_list: Vec<runtime_filter::RuntimeFilter>,
}

/// Go `emptyBasePhysicalJoinSize` (`base_physical_join.go:143`):
/// `unsafe.Sizeof(BasePhysicalJoin{})` on 64-bit, the constant every join
/// node's `MemoryUsage` starts from. It is Go's number, not this port's
/// layout, because the sum is the plan cache's admission and eviction
/// contract (the same convention as `tidb_expr::memory_usage`).
pub const GO_EMPTY_BASE_PHYSICAL_JOIN_SIZE: i64 = 488;
/// Go `emptyColWithCmpFuncManagerSize` (`physical_index_join.go:332`):
/// `unsafe.Sizeof(ColWithCmpFuncManager{})`.
pub const GO_EMPTY_COL_WITH_CMP_FUNC_MANAGER_SIZE: i64 = 120;

/// Go `BasePhysicalJoin.MemoryUsage` (`base_physical_join.go:146-186`) over
/// the fields this port's join nodes carry. Go's slice capacities are the
/// lengths (every list is built exact-sized).
fn base_physical_join_memory_usage(
    base: &BasePhysicalPlan,
    key_lists: &[&[tidb_expr::column::Column]],
    is_null_eq: &[bool],
    condition_lists: &[&[tidb_expr::expression::Expression]],
    default_values: &[tidb_datatype::Datum],
) -> i64 {
    use tidb_size::{SIZE_OF_BOOL, SIZE_OF_INTERFACE, SIZE_OF_POINTER};
    let conditions = condition_lists.iter().map(|list| list.len()).sum::<usize>() as i64;
    let keys = key_lists.iter().map(|list| list.len()).sum::<usize>() as i64;
    let mut sum = GO_EMPTY_BASE_PHYSICAL_JOIN_SIZE
        + base.go_schema_producer_memory_usage()
        + is_null_eq.len() as i64 * SIZE_OF_BOOL
        + conditions * SIZE_OF_INTERFACE
        + keys * SIZE_OF_POINTER
        + default_values.len() as i64 * tidb_datatype::EMPTY_DATUM_SIZE;
    for list in condition_lists {
        sum += list.iter().map(|c| c.memory_usage()).sum::<i64>();
    }
    for list in key_lists {
        sum += list.iter().map(|k| k.memory_usage()).sum::<i64>();
    }
    for value in default_values {
        sum += value.mem_usage();
    }
    sum
}

impl PhysicalHashJoin {
    /// Go `PhysicalHashJoin.RightIsBuildSide`.
    #[must_use]
    pub const fn right_is_build_side(&self) -> bool {
        if self.use_outer_to_build { self.inner_child_idx == 0 } else { self.inner_child_idx != 0 }
    }

    /// Go `PhysicalHashJoin.MemoryUsage` (`physical_hash_join.go:354-368`):
    /// the join base, the node's own scalars, and every `EqualConditions` /
    /// `NAEqualConditions` function.
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        use tidb_size::{SIZE_OF_BOOL, SIZE_OF_SLICE, SIZE_OF_UINT, SIZE_OF_UINT8};
        base_physical_join_memory_usage(
            &self.base,
            &[
                self.left_join_keys.as_slice(),
                self.right_join_keys.as_slice(),
            ],
            &self.is_null_eq,
            &[
                self.left_conditions.as_slice(),
                self.right_conditions.as_slice(),
                self.other_conditions.as_slice(),
            ],
            &self.default_values,
        ) + SIZE_OF_UINT
            + SIZE_OF_SLICE
            + SIZE_OF_BOOL * 2
            + SIZE_OF_UINT8
            + self
                .equal_conditions
                .iter()
                .chain(&self.na_equal_conditions)
                .map(|f| f.memory_usage())
                .sum::<i64>()
    }
}

impl PhysicalMergeJoin {
    /// Go `initCompareFuncs`: one `GetCmpFunction` per key pair.
    pub fn init_compare_funcs(&mut self) {
        self.compare_funcs = self
            .left_join_keys
            .iter()
            .zip(&self.right_join_keys)
            .map(|(left, right)| {
                tidb_expr::builtin_compare::get_cmp_function(
                    &tidb_expr::expression::Expression::Column(left.clone()),
                    &tidb_expr::expression::Expression::Column(right.clone()),
                )
            })
            .collect();
    }

    /// Go `PhysicalMergeJoin.MemoryUsage` (`physical_merge_join.go:340-347`):
    /// the join base plus one `CompareFunc` per key pair.
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        use tidb_size::{SIZE_OF_BOOL, SIZE_OF_FUNC, SIZE_OF_SLICE};
        base_physical_join_memory_usage(
            &self.base,
            &[
                self.left_join_keys.as_slice(),
                self.right_join_keys.as_slice(),
            ],
            &self.is_null_eq,
            &[
                self.left_conditions.as_slice(),
                self.right_conditions.as_slice(),
                self.other_conditions.as_slice(),
            ],
            &self.default_values,
        ) + SIZE_OF_SLICE
            + self.left_join_keys.len() as i64 * SIZE_OF_FUNC
            + SIZE_OF_BOOL
    }
}

impl PhysicalIndexJoin {
    /// Go `PhysicalIndexJoin.MemoryUsage` (`physical_index_join.go:111-125`).
    /// Go's `InnerPlan` is a child here, charged by the subtree walk.
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        use tidb_size::{SIZE_OF_INT, SIZE_OF_INTERFACE, SIZE_OF_POINTER, SIZE_OF_SLICE};
        let mut sum = base_physical_join_memory_usage(
            &self.base,
            &[
                self.left_join_keys.as_slice(),
                self.right_join_keys.as_slice(),
                self.outer_join_keys.as_slice(),
                self.inner_join_keys.as_slice(),
            ],
            &self.is_null_eq,
            &[
                self.left_conditions.as_slice(),
                self.right_conditions.as_slice(),
                self.other_conditions.as_slice(),
            ],
            &self.default_values,
        ) + SIZE_OF_INTERFACE * 2
            + SIZE_OF_SLICE * 4
            + (self.key_off2_idx_off.len() + self.idx_col_lens.len()) as i64 * SIZE_OF_INT
            + SIZE_OF_POINTER;
        if let Some(filters) = &self.compare_filters {
            sum += filters.memory_usage();
        }
        sum
    }
}

impl PhysicalIndexHashJoin {
    /// Go `PhysicalIndexHashJoin.MemoryUsage`: the index join and
    /// `KeepOuterOrder`.
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        self.physical_index_join.memory_usage() + tidb_size::SIZE_OF_BOOL
    }
}

impl PhysicalApply {
    /// Go `PhysicalApply.MemoryUsage` (`physical_apply.go:111-122`): the
    /// embedded hash join plus the outer schema's correlated columns.
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        use tidb_size::{SIZE_OF_BOOL, SIZE_OF_POINTER, SIZE_OF_SLICE};
        self.hash_join.memory_usage()
            + SIZE_OF_BOOL * 3
            + SIZE_OF_SLICE
            + self.outer_schema.len() as i64 * SIZE_OF_POINTER
            + self
                .outer_schema
                .iter()
                .map(|c| c.memory_usage())
                .sum::<i64>()
    }
}

/// Go `physicalop.PhysicalMergeJoin`.
#[derive(Clone, Debug)]
pub struct PhysicalMergeJoin {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `BasePhysicalJoin.JoinType`.
    pub join_type: LogicalJoinType,
    /// Go `BasePhysicalJoin.LeftJoinKeys`, in merge order.
    pub left_join_keys: Vec<tidb_expr::column::Column>,
    /// Go `BasePhysicalJoin.RightJoinKeys`, in merge order.
    pub right_join_keys: Vec<tidb_expr::column::Column>,
    /// Go `BasePhysicalJoin.IsNullEQ`, aligned with the merge keys.
    pub is_null_eq: Vec<bool>,
    /// Go `BasePhysicalJoin.LeftConditions`.
    pub left_conditions: Vec<tidb_expr::expression::Expression>,
    /// Go `BasePhysicalJoin.RightConditions`.
    pub right_conditions: Vec<tidb_expr::expression::Expression>,
    /// Go `BasePhysicalJoin.OtherConditions`.
    pub other_conditions: Vec<tidb_expr::expression::Expression>,
    /// Go `BasePhysicalJoin.DefaultValues`, used to pad the inner side of an
    /// outer join when the planner supplied non-NULL defaults.
    pub default_values: Vec<tidb_datatype::Datum>,
    /// Go `PhysicalMergeJoin.Desc`.
    pub desc: bool,
    /// Go `PhysicalMergeJoin.CompareFuncs` (`initCompareFuncs`).
    pub compare_funcs: Vec<tidb_expr::builtin_compare::CompareFunc>,
}

impl Default for PhysicalMergeJoin {
    fn default() -> Self {
        Self {
            base: BasePhysicalPlan::default(),
            join_type: LogicalJoinType::Inner,
            left_join_keys: Vec::new(),
            right_join_keys: Vec::new(),
            is_null_eq: Vec::new(),
            left_conditions: Vec::new(),
            right_conditions: Vec::new(),
            other_conditions: Vec::new(),
            default_values: Vec::new(),
            desc: false,
            compare_funcs: Vec::new(),
        }
    }
}

/// The cache-rebuild slice shared by Go's `PhysicalIndexJoin`,
/// `PhysicalIndexHashJoin`, and `PhysicalIndexMergeJoin`.
///
/// Index-join ranges are mutable: execute-time parameters rebuild the range
/// template and the resulting ranges must also be copied into the inner
/// reader's pushed-down scan.  Keeping that state on the physical node makes
/// cached replay independent of another optimizer pass.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IndexJoinCompareOp {
    /// `ge`.
    Ge,
    /// `gt`.
    Gt,
    /// `lt`.
    Lt,
    /// `le`.
    Le,
}

impl IndexJoinCompareOp {
    /// The Go `OpType` entry: the comparison's function name after
    /// `index_join_path.go:677-685` normalized it to `target_col op arg`
    /// (`symmetricOp` when the target column was the right operand).
    #[must_use]
    pub const fn go_name(self) -> &'static str {
        match self {
            Self::Ge => "ge",
            Self::Gt => "gt",
            Self::Lt => "lt",
            Self::Le => "le",
        }
    }
}

/// Go `ColWithCmpFuncManager`, retained on `PhysicalIndexJoin` after its
/// inner access path is completed.
#[derive(Clone, Debug)]
pub struct ColWithCmpFuncManager {
    /// Go `TargetCol`.
    pub target_col: tidb_expr::column::Column,
    /// The target column's offset in the selected index/common-handle key.
    pub target_index_offset: usize,
    /// Go `ColLength`.
    pub col_length: i64,
    /// Go `OpType`, normalized to `target_col op arg`.
    pub ops: Vec<IndexJoinCompareOp>,
    /// Go `opArg`, evaluated against one outer row per probe.
    pub args: Vec<tidb_expr::expression::Expression>,
}

impl ColWithCmpFuncManager {
    /// Go `ColWithCmpFuncManager.BuildRangesByRow`, over the values the
    /// `opArg`s take on one outer row (the index join evaluates them when it
    /// builds the task's lookup contents): `TargetCol op TmpConstant` for
    /// each op, through `ranger.BuildColumnRange` with no memory limit.
    ///
    /// # Errors
    /// The values do not align with the ops, or the range cannot be built.
    pub fn build_ranges_by_row(
        &self,
        args: &[tidb_datatype::Datum],
    ) -> Result<tidb_ranger::types::Ranges, PlanError> {
        if args.len() != self.ops.len() {
            return Err(PlanError::internal("an index join's comparison values do not align with its operators"));
        }
        let target_type = self
            .target_col
            .ret_type
            .clone()
            .ok_or_else(|| PlanError::internal("an index join's comparison target has no type"))?;
        let target = tidb_expr::expression::Expression::Column(self.target_col.clone());
        let exprs = self
            .ops
            .iter()
            .zip(args)
            .map(|(op, value)| {
                tidb_expr::new_function_base(
                    &tidb_exprctx::NoColumns,
                    op.go_name(),
                    tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Tiny),
                    vec![
                        target.clone(),
                        tidb_expr::expression::Expression::Constant(tidb_expr::constant::Constant::new(
                            value.clone(),
                            target_type.clone().into_inner(),
                        )),
                    ],
                )
                .map_err(|error| PlanError::internal(format!("{error:?}")))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let ranges = tidb_ranger::ranger::build_column_range(&exprs, &target_type, self.col_length, 0)
            .map_err(|error| PlanError::internal(format!("{error:?}")))?;
        Ok(ranges.ranges)
    }

    /// Go `ColWithCmpFuncManager.MemoryUsage` (`physical_index_join.go:335-358`).
    ///
    /// Go's manager also keeps what `AppendNewExpr` (`:261-272`) built for
    /// each op: one `TmpConstant` (a `Constant` carrying only the target
    /// column's type), the `AffectedColSchema` of the distinct columns the
    /// args reference, and one `compareFuncs` entry per such column. This
    /// port derives those at probe time instead of storing them, so they are
    /// charged here as Go allocates them.
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        use tidb_size::SIZE_OF_FUNC;
        let affected = self
            .args
            .iter()
            .flat_map(tidb_expr::simple_expr::extract_columns)
            .map(|column| (column.unique_id, column))
            .collect::<std::collections::BTreeMap<_, _>>();
        let affected_schema = tidb_expr::schema::Schema::new(affected.into_values().collect());
        let mut tmp_constant = tidb_expr::constant::Constant::default();
        tmp_constant.ret_type = self.target_col.ret_type.clone();
        GO_EMPTY_COL_WITH_CMP_FUNC_MANAGER_SIZE
            + affected_schema.columns.len() as i64 * SIZE_OF_FUNC
            + self.target_col.memory_usage()
            + affected_schema.memory_usage()
            + self
                .ops
                .iter()
                .map(|op| op.go_name().len() as i64)
                .sum::<i64>()
            + self.args.iter().map(|arg| arg.memory_usage()).sum::<i64>()
            + self.ops.len() as i64 * tmp_constant.memory_usage()
    }
}

/// Go `PhysicalIndexJoin`, including the completed inner-path feedback used
/// by both fresh execution and cached-plan rebuilds.
#[derive(Clone, Debug)]
pub struct PhysicalIndexJoin {
    /// The shared physical base and its two ordinary children.
    pub base: BasePhysicalPlan,
    /// Go `BasePhysicalJoin.JoinType`.
    pub join_type: LogicalJoinType,
    /// Go `BasePhysicalJoin.InnerChildIdx`.
    pub inner_child_idx: usize,
    /// The table selected by the inner data source while answering the
    /// index-join runtime property. Go transports the complete choice through
    /// `IndexJoinInfo`; this identity lets the executor lower the chosen
    /// physical access after logical join reorder has changed child ordinals.
    pub inner_access_table_id: Option<i64>,
    /// The selected secondary index. `None` denotes a table/common-handle
    /// probe.
    pub inner_access_index_id: Option<i64>,
    /// Go `BasePhysicalJoin.LeftJoinKeys`.
    pub left_join_keys: Vec<tidb_expr::column::Column>,
    /// Go `BasePhysicalJoin.RightJoinKeys`.
    pub right_join_keys: Vec<tidb_expr::column::Column>,
    /// Go `BasePhysicalJoin.OuterJoinKeys`, narrowed by
    /// `completePhysicalIndexJoin` to keys admitted by the chosen inner path.
    pub outer_join_keys: Vec<tidb_expr::column::Column>,
    /// Go `BasePhysicalJoin.InnerJoinKeys`, narrowed with
    /// [`Self::outer_join_keys`].
    pub inner_join_keys: Vec<tidb_expr::column::Column>,
    /// Go `BasePhysicalJoin.IsNullEQ`, aligned with the completed lookup keys.
    pub is_null_eq: Vec<bool>,
    /// Go `BasePhysicalJoin.LeftConditions`.
    pub left_conditions: Vec<tidb_expr::expression::Expression>,
    /// Go `BasePhysicalJoin.RightConditions`.
    pub right_conditions: Vec<tidb_expr::expression::Expression>,
    /// Go `BasePhysicalJoin.OtherConditions`, including equalities the chosen
    /// lookup access cannot use.
    pub other_conditions: Vec<tidb_expr::expression::Expression>,
    /// Go `BasePhysicalJoin.DefaultValues`.
    pub default_values: Vec<tidb_datatype::Datum>,
    /// Go `PhysicalIndexJoin.OuterHashKeys`.
    pub outer_hash_keys: Vec<tidb_expr::column::Column>,
    /// Go `PhysicalIndexJoin.InnerHashKeys`.
    pub inner_hash_keys: Vec<tidb_expr::column::Column>,
    /// Go's static-enumeration `EqualConditions`; consumed and cleared by
    /// `completePhysicalIndexJoin` after the inner task returns feedback.
    pub equal_conditions: Vec<tidb_expr::expression::SharedScalarFunction>,
    /// The current mutable ranges owned by the index join.
    pub ranges: tidb_ranger::types::Ranges,
    /// Go `PhysicalIndexJoin.KeyOff2IdxOff`.
    pub key_off2_idx_off: Vec<i64>,
    /// Go `PhysicalIndexJoin.IdxColLens`.
    pub idx_col_lens: Vec<i64>,
    /// Go `PhysicalIndexJoin.CompareFilters`.
    pub compare_filters: Option<ColWithCmpFuncManager>,
    /// Parameter-dependent range metadata retained for cache rebuilding.
    pub range_rebuild: Option<crate::range_rebuild::PointRangeRebuild>,
    /// Go `PhysicalIndexJoin.FromDecorrelatedApply`: this index join keeps
    /// the original outer side of a join an apply was decorrelated into.
    pub from_decorrelated_apply: bool,
}

impl Default for PhysicalIndexJoin {
    fn default() -> Self {
        Self {
            base: BasePhysicalPlan::default(),
            join_type: LogicalJoinType::Inner,
            inner_child_idx: 1,
            inner_access_table_id: None,
            inner_access_index_id: None,
            left_join_keys: Vec::new(),
            right_join_keys: Vec::new(),
            outer_join_keys: Vec::new(),
            inner_join_keys: Vec::new(),
            is_null_eq: Vec::new(),
            left_conditions: Vec::new(),
            right_conditions: Vec::new(),
            other_conditions: Vec::new(),
            default_values: Vec::new(),
            outer_hash_keys: Vec::new(),
            inner_hash_keys: Vec::new(),
            equal_conditions: Vec::new(),
            ranges: tidb_ranger::types::Ranges::default(),
            key_off2_idx_off: Vec::new(),
            idx_col_lens: Vec::new(),
            compare_filters: None,
            range_rebuild: None,
            from_decorrelated_apply: false,
        }
    }
}

impl Default for PhysicalHashJoin {
    fn default() -> Self {
        Self {
            base: BasePhysicalPlan::default(),
            concurrency: 5,
            join_type: LogicalJoinType::Inner,
            inner_child_idx: 1,
            use_outer_to_build: false,
            left_join_keys: Vec::new(),
            right_join_keys: Vec::new(),
            is_null_eq: Vec::new(),
            equal_conditions: Vec::new(),
            na_equal_conditions: Vec::new(),
            left_conditions: Vec::new(),
            right_conditions: Vec::new(),
            other_conditions: Vec::new(),
            default_values: Vec::new(),
            store_tp: tidb_kv::store_type::StoreType::TiKv,
            mpp_shuffle_join: false,
            runtime_filter_list: Vec::new(),
        }
    }
}

/// Go `physicalop.PhysicalSort`.
#[derive(Clone, Debug, Default)]
pub struct PhysicalSort {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `ByItems` (`util.ByItems{Expr, Desc}`). PhysicalSort retains the
    /// complete expressions; only NominalSort narrows them to a physical
    /// column-order property.
    pub by_items: Vec<tidb_expression_aggregation::ByItems>,
    /// Go `IsPartialSort`: sort within one partition's data rather than
    /// globally; `EnforceProperty` sets it from
    /// `prop.IsSortItemAllForPartition()`.
    pub is_partial_sort: bool,
}

impl PhysicalSort {
    /// Go `PhysicalSort.MemoryUsage`: the physical base plus the owned order
    /// items and the partial-sort flag.
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        memory::sort_memory_usage(self)
    }
}

/// Go `ExhaustPhysicalPlans4LogicalSort` for the root task. A physical Sort
/// requests an unordered root child and does the work itself; a column-only
/// NominalSort requests the written order from its child and disappears when
/// that child can provide it. Costing both is what lets an ordered scan or
/// StreamAgg win without an executor-side ORDER BY heuristic.
#[must_use]
pub fn exhaust_physical_plans_4_logical_sort(
    sort: &tidb_planner_core_operator_logicalop::LogicalSort,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
) -> Vec<PhysicalPlan> {
    match prop.task_tp {
        TaskType::Root => {
            if !match_items(prop, &sort.by_items) {
                return Vec::new();
            }
            let mut plans = Vec::with_capacity(2);
            plans.push(get_physical_sort(sort, prop, allocator, skew_ratio));
            if let Some(nominal) = get_nominal_sort(sort, prop, allocator, skew_ratio) {
                plans.push(nominal);
            }
            plans
        }
        // Go: "just enumerate mpp task type requirement for child".
        TaskType::Mpp => get_nominal_sort_simple(sort, prop, allocator, skew_ratio)
            .into_iter()
            .collect(),
        _ => Vec::new(),
    }
}

/// The sort's base at `prop`'s expected count (Go `ls.StatsInfo().
/// ScaleByExpectCnt(..., expectedCnt)` and `Init`'s query block).
fn sort_base(
    sort: &tidb_planner_core_operator_logicalop::LogicalSort,
    expected_cnt: f64,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
    child_prop: PhysicalProperty,
) -> BasePhysicalPlan {
    let stats = sort
        .base
        .base
        .stats_info()
        .map(|stats| stats.scale_by_expect_cnt(expected_cnt, skew_ratio));
    let mut base = BasePhysicalPlan::new(
        allocator,
        tidb_planner_core_operator_logicalop::LogicalSort::TYPE,
        sort.base.base.query_block_offset(),
    );
    base.base.set_stats(stats);
    base.base.set_schema_shared(sort.base.schema_or_child_schema().cloned());
    base.set_children_req_props(vec![Some(child_prop)]);
    base
}

/// Go `getPhysicalSort`: requests an unordered child and sorts itself.
fn get_physical_sort(
    sort: &tidb_planner_core_operator_logicalop::LogicalSort,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
) -> PhysicalPlan {
    let child_prop = PhysicalProperty {
        task_tp: prop.task_tp,
        expected_cnt: f64::MAX,
        cte_producer_status: prop.cte_producer_status,
        no_cop_push_down: prop.no_cop_push_down,
        ..PhysicalProperty::default()
    };
    PhysicalPlan::Sort(crate::PlanBox::new(PhysicalSort {
        base: sort_base(sort, prop.expected_cnt, allocator, skew_ratio, child_prop),
        by_items: sort.by_items.clone(),
        is_partial_sort: false,
    }))
}

/// Go `getNominalSort`: requests the written order (a column, or the single
/// column a `+`/`-` chain follows) from the child.
fn get_nominal_sort(
    sort: &tidb_planner_core_operator_logicalop::LogicalSort,
    req_prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
) -> Option<PhysicalPlan> {
    let (sort_items, only_column) = get_prop_by_order_by_items_contain_scalar_func(&sort.by_items)?;
    let child_prop = PhysicalProperty {
        expected_cnt: req_prop.expected_cnt,
        sort_items,
        no_cop_push_down: req_prop.no_cop_push_down,
        ..PhysicalProperty::default()
    };
    Some(PhysicalPlan::NominalSort(crate::PlanBox::new(NominalSort {
        base: sort_base(sort, child_prop.expected_cnt, allocator, skew_ratio, child_prop),
        by_items: sort.by_items.clone(),
        only_column,
    })))
}

/// Go `getNominalSortSimple`: the MPP arm, columns only.
fn get_nominal_sort_simple(
    sort: &tidb_planner_core_operator_logicalop::LogicalSort,
    req_prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
) -> Option<PhysicalPlan> {
    let (sort_items, only_column) = get_prop_by_order_by_items_contain_scalar_func(&sort.by_items)?;
    if !only_column {
        return None;
    }
    let mut child_prop = req_prop.clone_essential_fields();
    child_prop.sort_items = sort_items;
    Some(PhysicalPlan::NominalSort(crate::PlanBox::new(NominalSort {
        base: sort_base(sort, req_prop.expected_cnt, allocator, skew_ratio, child_prop),
        by_items: sort.by_items.clone(),
        only_column: true,
    })))
}

/// Go `GetPropByOrderByItemsContainScalarFunc`: the sort property a column
/// or a `+`/`-` chain over one column asks of the child (`None` when an item
/// is neither), and whether every item was a bare column. Reversing the
/// value order does not reverse the NULL order (`-NULL` is NULL), so
/// `-c DESC` over a nullable column is `c ASC` with NULLs high.
#[must_use]
pub fn get_prop_by_order_by_items_contain_scalar_func(
    items: &[tidb_expression_aggregation::ByItems],
) -> Option<(Vec<tidb_planner_property::SortItem>, bool)> {
    let mut prop_items = Vec::with_capacity(items.len());
    let mut only_column = true;
    let mut rest = items;
    while let Some((item, tail)) = rest.split_first() {
        if let Some((pair, tail)) = match_is_null_pair(rest) {
            prop_items.push(pair);
            rest = tail;
            continue;
        }
        rest = tail;
        match &item.expr {
            tidb_expr::expression::Expression::Column(column) => {
                prop_items.push(tidb_planner_property::SortItem::new(column.clone(), item.desc));
            }
            tidb_expr::expression::Expression::ScalarFunction(function) => {
                let (column, desc) = function.get_single_column(item.desc)?;
                // The column's order decides the expression's ties only when
                // distinct values keep distinct results; otherwise the later
                // items must break them.
                if !tail.is_empty() && may_tie_distinct_values(function) {
                    return None;
                }
                let not_null = column
                    .ret_type
                    .as_deref()
                    .is_some_and(|ft| ft.has_flag(tidb_datatype::FieldTypeFlags::NOT_NULL));
                let mut sort_item = tidb_planner_property::SortItem::new(column, desc);
                sort_item.nulls_high = desc != item.desc && !not_null;
                prop_items.push(sort_item);
                only_column = false;
            }
            _ => return None,
        }
    }
    Some((prop_items, only_column))
}

/// Go `mayTieDistinctValues`: whether a function over a single column can map
/// distinct values of it to one result. Adding a constant to a floating-point
/// value can (`1+1e20 = 2+1e20`); negation and integer or decimal arithmetic,
/// exact or an overflow error, cannot.
fn may_tie_distinct_values(function: &tidb_expr::scalar_function::ScalarFunction) -> bool {
    let rounds = matches!(function.func_name.lowercase(), "plus" | "minus")
        && function.ret_type.as_deref().is_some_and(|tp| tp.eval_type() == tidb_datatype::EvalType::Real);
    rounds
        || function.get_args().iter().any(|arg| {
            matches!(arg, tidb_expr::expression::Expression::ScalarFunction(function) if may_tie_distinct_values(function))
        })
}

/// Go `physicalop.PhysicalLimit` (`physical_limit.go`, whole file).
///
/// `ExplainInfo`'s partition-by rendering and `ToPB` follow the enum's
/// standing narrowings; `attach2Task4PhysicalLimit`'s root arm lives in
/// core's `attach2Task` (`task_attach`).
#[derive(Clone, Debug, Default)]
pub struct PhysicalLimit {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `PartitionBy`: the enhanced-TopN partition order.
    pub partition_by: Vec<tidb_planner_property::SortItem>,
    /// Go `Offset`.
    pub offset: u64,
    /// Go `Count`.
    pub count: u64,
    /// Go `PrefixCol`, the prefix-index column for partial-order
    /// optimization, by its `UniqueID`; `None` when unused.
    pub prefix_col: Option<i64>,
    /// Go `PrefixLen`, the prefix length in bytes; 0 when unused.
    pub prefix_len: usize,
}

/// Redaction modes used by Go physical Limit and TopN explain rendering.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RedactMode {
    /// `errors.RedactLogDisable`: render actual values.
    Disable,
    /// `errors.RedactLogMarker`: wrap values in redaction markers.
    Marker,
    /// `errors.RedactLogEnable`: replace values with `?`.
    Enable,
    /// An unrecognized mode; Go emits no value portion.
    Other,
}

impl PhysicalLimit {
    fn explained_column(&self, unique_id: i64) -> &str {
        self.base
            .base
            .schema()
            .and_then(|schema| {
                schema
                    .columns
                    .iter()
                    .find(|column| column.unique_id == unique_id)
            })
            .map(|column| column.orig_name.as_str())
            .filter(|name| !name.is_empty())
            .unwrap_or("?")
    }

    /// Go `PhysicalLimit.ExplainInfo`, rendered from this wired operator's
    /// typed partition and prefix-column identities.
    #[must_use]
    pub fn explain_info(&self, redact: RedactMode) -> String {
        let mut result = String::new();
        if !self.partition_by.is_empty() {
            result.push_str("partition by ");
            for (index, item) in self.partition_by.iter().enumerate() {
                if index > 0 {
                    result.push_str(", ");
                }
                result.push_str(self.explained_column(item.col.unique_id));
            }
            result.push_str(", ");
        }
        match redact {
            RedactMode::Disable => {
                result.push_str(&format!("offset:{}, count:{}", self.offset, self.count));
                if let Some(prefix_col) = self.prefix_col {
                    result.push_str(&format!(
                        ", prefix_col:{}, prefix_len:{}",
                        self.explained_column(prefix_col),
                        self.prefix_len
                    ));
                }
            }
            RedactMode::Marker => {
                result.push_str(&format!("offset:‹{}›, count:‹{}›", self.offset, self.count));
                if let Some(prefix_col) = self.prefix_col {
                    result.push_str(&format!(
                        ", prefix_col:‹{}›, prefix_len:‹{}›",
                        self.explained_column(prefix_col),
                        self.prefix_len
                    ));
                }
            }
            RedactMode::Enable => {
                result.push_str("offset:?, count:?");
                if self.prefix_col.is_some() {
                    result.push_str(", prefix_col:?, prefix_len:?");
                }
            }
            RedactMode::Other => {}
        }
        result
    }
}

/// Go `ExhaustPhysicalPlans4LogicalLimit` (`physical_limit.go:53`): a limit
/// admits no required order; otherwise it enumerates ONE candidate per task
/// type — cop-single, cop-multi, root, in Go's fixed order — each with the
/// child property `{TaskTp, ExpectedCnt: Count + Offset}` and the logical
/// limit's stats, schema and partition order.
///
/// Go appends an MPP candidate when `util.ShouldCheckTiFlashPushDown`
/// (the plan has TiFlash and TiFlash is an isolation read engine) and the
/// session allows MPP. Every child property also preserves the parent's
/// `CTEProducerStatus` and `NoCopPushDown` requirements.
#[must_use]
pub fn exhaust_physical_plans_4_logical_limit(
    p: &tidb_planner_core_operator_logicalop::LogicalLimit,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    tiflash_in_isolation_read: bool,
    mpp_allowed: bool,
) -> Vec<PhysicalPlan> {
    if !prop.is_sort_item_empty() {
        return Vec::new();
    }
    let mut all_task_types = vec![
        TaskType::CopSingleRead,
        TaskType::CopMultiRead,
        TaskType::Root,
    ];
    // lift the recursive check of canPushToCop(tiFlash)
    if p.base.has_tiflash() && tiflash_in_isolation_read && mpp_allowed {
        all_task_types.push(TaskType::Mpp);
    }
    let mut ret = Vec::with_capacity(all_task_types.len());
    for tp in all_task_types {
        let result_prop = PhysicalProperty {
            task_tp: tp,
            expected_cnt: p.count.wrapping_add(p.offset) as f64,
            cte_producer_status: prop.cte_producer_status,
            no_cop_push_down: prop.no_cop_push_down,
            ..PhysicalProperty::default()
        };
        let mut base = BasePhysicalPlan::new(
            allocator,
            tidb_planner_core_operator_logicalop::LogicalLimit::TYPE,
            p.base.base.query_block_offset(),
        );
        base.base.set_stats_shared(p.base.base.stats_shared().cloned());
        base.base.set_schema_shared(p.base.schema_or_child_schema().cloned());
        base.set_children_req_props(vec![Some(result_prop.clone())]);
        ret.push(PhysicalPlan::Limit(crate::PlanBox::new(PhysicalLimit {
            base,
            partition_by: p.partition_by.clone(),
            offset: p.offset,
            count: p.count,
            prefix_col: None,
            prefix_len: 0,
        })));
    }
    ret
}

/// Go `physicalop.ColumnarIndexExtra`: the extra information for a columnar
/// index a table scan uses.
#[derive(Clone, Debug)]
pub struct ColumnarIndexExtra {
    /// Go `IndexInfo`.
    pub index_info: tidb_model::GoShared<tidb_model::IndexInfo>,
    /// Go `QueryInfo`.
    pub query_info: tidb_proto::tipb::ColumnarIndexInfo,
}

/// Go `buildInvertedIndexExtra`.
#[must_use]
pub fn build_inverted_index_extra(index_info: &tidb_model::GoShared<tidb_model::IndexInfo>) -> ColumnarIndexExtra {
    let (index_id, column_id) = {
        let index = index_info.read();
        (index.id, index.inverted_info.as_ref().map_or(0, |info| info.read().column_id))
    };
    ColumnarIndexExtra {
        index_info: index_info.clone(),
        query_info: tidb_proto::tipb::ColumnarIndexInfo {
            index_type: Some(tidb_proto::tipb::ColumnarIndexType::TypeInverted as i32),
            index: Some(tidb_proto::tipb::columnar_index_info::Index::InvertedQueryInfo(
                tidb_proto::tipb::InvertedQueryInfo { index_id: Some(index_id), column_id: Some(column_id) },
            )),
        },
    }
}

/// Go `buildFullTextIndexExtra`.
#[must_use]
pub fn build_full_text_index_extra(
    fts_push_down: &tidb_planner_core_operator_logicalop::data_source::FtsPushDown,
) -> ColumnarIndexExtra {
    use tidb_proto::tipb;
    ColumnarIndexExtra {
        index_info: fts_push_down.index_info.clone(),
        query_info: tipb::ColumnarIndexInfo {
            index_type: Some(tipb::ColumnarIndexType::TypeFulltext as i32),
            index: Some(tipb::columnar_index_info::Index::FtsQueryInfo(
                fts_push_down.query_info.clone(),
            )),
        },
    }
}

/// Go `buildVectorIndexExtra` (`columnar_index_utils.go`): the ANN query a
/// TiFlash scan runs over a vector index for a TopN's vector property.
#[must_use]
pub fn build_vector_index_extra(
    index_info: &tidb_model::GoShared<tidb_model::IndexInfo>,
    vector_prop: &tidb_planner_property::VectorProperty,
    column_name: &str,
) -> Option<ColumnarIndexExtra> {
    use tidb_proto::tipb;
    let vs = vector_prop.search_info.as_ref()?;
    let metric = tidb_model::indexable_fn_name_to_distance_metric(&vs.distance_fn_name.to_lowercase())?;
    let distance_metric = tipb::VectorDistanceMetric::from_str_name(metric)? as i32;
    let mut ref_vec = Vec::new();
    vs.vector.serialize_to(&mut ref_vec);
    Some(ColumnarIndexExtra {
        index_info: index_info.clone(),
        query_info: tipb::ColumnarIndexInfo {
            index_type: Some(tipb::ColumnarIndexType::TypeVector as i32),
            index: Some(tipb::columnar_index_info::Index::AnnQueryInfo(tipb::AnnQueryInfo {
                query_type: Some(tipb::AnnQueryType::OrderBy as i32),
                distance_metric: Some(distance_metric),
                top_k: Some(vector_prop.top_k),
                column_name: Some(column_name.to_owned()),
                index_id: Some(index_info.read().id),
                ref_vec_f32: Some(ref_vec),
                column: Some(tidb_util::misc::column_to_proto(&vs.column.to_info(), false, true)),
                ..tipb::AnnQueryInfo::default()
            })),
        },
    })
}

/// Go `physicalop.PhysicalTableScan`.
#[derive(Clone, Debug, Default)]
pub struct PhysicalTableScan {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `Table`: the scanned table's `*model.TableInfo`.
    pub table: Option<tidb_model::GoShared<tidb_model::TableInfo>>,
    /// Go `Columns`: the scanned columns' `*model.ColumnInfo`s.
    pub columns: Vec<tidb_model::GoShared<tidb_model::ColumnInfo>>,
    /// Go `HandleIdx`: the handle columns' offsets in `Columns`, which only
    /// an `ADMIN CHECK` lookup's table scan sets
    /// (`buildPhysicalIndexLookUpReader`).
    pub handle_idx: Vec<usize>,
    /// Go `IsMPPOrBatchCop`: the scan's reader reads through MPP or a batch
    /// request (used for TiFlash `PartitionTableScan`).
    pub is_mpp_or_batch_cop: bool,
    /// Go `PhysicalTableID`: the partition read, or the table.
    pub physical_table_id: i64,
    /// Go `isPartition` (`ds.PartitionDefIdx != nil`): a static-prune
    /// partition read, whose `ToPB` names the partition.
    pub is_partition: bool,
    /// Go `TableAsName`: the query-visible alias, when one was written.
    pub table_as_name: Option<tidb_ast::Name>,
    /// Dynamic partition access selected for the reader above this scan.
    pub dynamic_partition_access: Option<tidb_planner_core_access::DynamicPartitionAccessObject>,
    /// Go `TblCols`: all original table columns used by scan costing.
    pub tbl_cols: std::sync::Arc<Vec<Column>>,
    /// Go `TblColHists`: the data source's statistics of every table
    /// column, which `GetScanRowSize` prices the scan's rows by.
    pub tbl_col_hists: Option<std::sync::Arc<tidb_planner_property::stats_info::TableColHists>>,
    /// Go `StoreType`: which engine serves this scan. `CopTask.GetStoreType`
    /// reads it at the leaf.
    pub store_type: tidb_kv::store_type::StoreType,
    /// Go `KeepOrder`: the scan delivers handle order.
    pub keep_order: bool,
    /// Go `Desc`: the scan runs backward.
    pub desc: bool,
    /// Go `SkipScan`: asks TiKV to skip repeated leading common-handle
    /// prefixes.
    pub skip_scan: bool,
    /// Go `SkipScanPrefixColumnCount`: the leading key columns of the
    /// skip-scan prefix.
    pub skip_scan_prefix_column_count: usize,
    /// Go `SkipScanHinted`: an explicit `SKIP_SCAN` hint chose this scan.
    pub skip_scan_hinted: bool,
    /// Go `Ranges`: the scan's key ranges (`ranger.Ranges`). Empty means
    /// the builder predates range filling and reads as the full scan.
    pub ranges: tidb_ranger::types::SharedRanges,
    /// Go `GroupByColIdxs`: the range columns each range holds one constant
    /// of. Non-empty means the reader splits `ranges` into groups that agree
    /// on those columns (`GroupRangesByCols`), reads each group in order and
    /// merge-sorts the groups by the scan property's items. The groups are
    /// derived again from rebuilt ranges, as Go's plan-cache rebuild does.
    pub group_by_col_idxs: Vec<usize>,
    /// Go `GroupedRanges`: `ranges` grouped by `group_by_col_idxs`
    /// (`GroupRangesByCols`), empty without them.
    pub grouped_ranges: Vec<tidb_ranger::types::Ranges>,
    /// Go `ByItems`: the sort items a keep-order read merge-sorts its range
    /// groups (and, for a local index, its partitions) by.
    pub by_items: Vec<tidb_expression_aggregation::ByItems>,
    /// Go `AccessCondition`: the conditions the ranges were built from,
    /// re-detached on a plan-cache hit (`buildRangeForTableScan`) and over
    /// each outer row when correlated (`ResolveCorrelatedColumns`).
    pub access_condition: tidb_expr::expression::SharedConditions,
    /// Go `RangeInfo`: an index join's probe scan's ranges, decided by the
    /// outer row (`indexJoinPathRangeInfo` / `indexJoinIntPKRangeInfo`).
    pub range_info: String,
    /// Go `getTableScanPenalty`'s table/session inputs.
    pub table_scan_penalty: tidb_planner_core_operator_logicalop::data_source::TableScanPenaltyInput,
    /// Schema-resolved fields consumed by the TiKV protobuf lowering path.
    /// Go reads these values from this operator's `Table` and `Columns`.
    pub tikv_pushdown: Option<tidb_planner_core_operator_logicalop::tikv_scan_spec::TiKvTableScanSpec>,
    /// The resolved table metadata behind Go's `Table` pointer. The Rust
    /// schema boundary retains only the fields needed by this scan.
    pub resolved_descriptor: Option<tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableDescriptor>,
    /// Go `PlanPartInfo` (`copTask.PhysPlanPartInfo`, shared with the reader
    /// above): kept so the plan cache charges what Go charges.
    pub plan_part_info: Option<std::sync::Arc<PhysPlanPartInfo>>,
    /// Go `FilterCondition`: the conditions evaluated at the scan, which Go
    /// also hands to the pushed-down Selection.
    pub filter_condition: tidb_expr::expression::SharedConditions,
    /// Go `LateMaterializationFilterCondition`: the filter conditions a
    /// TiFlash scan evaluates while it reads (late materialization).
    pub late_materialization_filter_condition: Vec<Expression>,
    /// Go `LateMaterializationSelectivity`.
    pub late_materialization_selectivity: f64,
    /// Go `UsedColumnarIndexes`: the columnar indexes the scan uses.
    pub used_columnar_indexes: Vec<ColumnarIndexExtra>,
    /// Go `runtimeFilterList`: the filters this TiFlash scan applies.
    pub runtime_filter_list: Vec<runtime_filter::RuntimeFilter>,
    /// Go `UsedStatsInfo`: the statement's used-statistics entry for this
    /// physical table, kept by pointer (a cached plan's copy shares it).
    pub used_stats_info: Option<tidb_stmtctx::used_stats::SharedUsedStatsInfo>,
    /// Go `DBName`.
    pub db_name: tidb_ast::Name,
    /// Go `Table.Name.O`: the scan's own table spelling, which a cluster
    /// (TiDB-store) scan prints as its access object.
    pub table_name: tidb_ast::Name,
    /// Go `HandleCols`: the data source's handle columns (an index merge's
    /// table scan always has them, `setIndexMergeTableScanHandleCols`).
    /// `None` when the table has no usable handle (pruned away, or a cluster
    /// table without a primary key).
    pub handle_cols: Option<tidb_planner_util::handle_cols::HandleCols>,
    /// Go `Prop`: the property the scan was planned under (nil for a lookup's
    /// row-id side).
    pub prop: Option<Box<PhysicalProperty>>,
    /// Go `isTemporaryTable(ts.Table)`: scans of a temporary table cost
    /// `tidb_temp_table_factor` (0) instead of the TiKV factors.
    pub is_temporary: bool,
}

/// Go `physicalop.PhysicalUnionScan` (`physical_union_scan.go:30`): the root
/// operator that merges the open transaction's own rows (and a local temporary
/// table's rows) into what the reader below returns. `Conditions` apply to the
/// rows the transaction added, not to the snapshot rows the child filtered.
#[derive(Clone, Debug, Default)]
pub struct PhysicalUnionScan {
    /// The shared physical base; the reader is the sole child.
    pub base: BasePhysicalPlan,
    /// Go `Conditions`.
    pub conditions: tidb_expr::expression::SharedConditions,
    /// Go `HandleCols`' columns.
    pub handle_cols: Vec<Column>,
}

/// Go `physicalop.PhysicalTableSample`: a root leaf that returns the first
/// record from every storage-region range.
#[derive(Clone, Debug)]
pub struct PhysicalTableSample {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `TableSampleInfo`.
    pub table_sample_info: tidb_planner_tablesampler::TableSampleInfo,
    /// Go `TableInfo` (`ds.Table`): the sampled table's metadata.
    pub table_info: Option<tidb_model::GoShared<tidb_model::TableInfo>>,
    /// Go `PhysicalTableID`.
    pub physical_table_id: i64,
    /// Go `Desc`.
    pub desc: bool,
}

impl PhysicalTableSample {
    /// Go `PhysicalTableSample.MemoryUsage`: the schema producer, the
    /// `TableInfo` interface and `Desc` (Go counts no `PhysicalTableID`),
    /// plus the sample info.
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        self.base
            .go_schema_producer_memory_usage()
            .saturating_add(tidb_size::SIZE_OF_INTERFACE)
            .saturating_add(tidb_size::SIZE_OF_BOOL)
            .saturating_add(self.table_sample_info.memory_usage())
    }
}

/// Go `physicalop.PhysicalMemTable`: a root-side scan of a virtual table.
#[derive(Clone, Debug, Default)]
pub struct PhysicalMemTable {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `DBName.O`.
    pub db_name: tidb_ast::Name,
    /// Go `Table`.
    pub table: tidb_model::GoShared<tidb_model::TableInfo>,
    /// Go `Columns`, after logical memory-table column pruning.
    pub columns: Vec<tidb_planner_core_operator_logicalop::mem_table::MemTableColumn>,
    /// Go `QueryTimeRange`.
    pub query_time_range: tidb_planner_core_operator_logicalop::mem_table::QueryTimeRange,
    /// Go `Extractor`, carried from the logical scan after it claimed its
    /// predicates.
    pub extractor: Option<Box<dyn tidb_planner_core_base::MemTablePredicateExtractor>>,
}

impl PhysicalTableScan {
    /// Go `PhysicalTableScan.AppendExtraHandleCol`: a reader that keeps order
    /// needs the handle from its table scan -- the DataSource's int handle
    /// when it has one, else `new_handle_col` appended to the scan (`true`).
    pub fn append_extra_handle_col(
        &mut self,
        handle_cols: &[Column],
        new_handle_col: impl FnOnce() -> Column,
    ) -> (Column, bool) {
        if let Some(handle_col) = handle_cols.first() {
            return (handle_col.clone(), false);
        }
        let handle_col = new_handle_col();
        let mut schema = self.base.base.schema().cloned().unwrap_or_default();
        schema.columns.push(handle_col.clone());
        self.base.base.set_schema(Some(schema));
        self.columns
            .push(tidb_model::GoShared::new(tidb_model::ColumnInfo::new_extra_handle_col_info()));
        (handle_col, true)
    }

    /// Go `PhysicalTableScan.HasFullTextIndexPushDown`.
    #[must_use]
    pub fn has_full_text_index_push_down(&self) -> bool {
        self.used_columnar_indexes.iter().any(|idx| {
            idx.query_info.index_type == Some(tidb_proto::tipb::ColumnarIndexType::TypeFulltext as i32)
        })
    }

    /// Initializes one wired table scan from its resolved TiKV fields.
    #[must_use]
    pub fn init(
        plan_id: i32,
        query_block_offset: i32,
        pushdown: tidb_planner_core_operator_logicalop::tikv_scan_spec::TiKvTableScanSpec,
    ) -> Self {
        Self {
            base: BasePhysicalPlan::with_id(plan_id, "TableScan", query_block_offset),
            physical_table_id: pushdown.table_id,
            keep_order: pushdown.keep_order,
            desc: pushdown.desc,
            tikv_pushdown: Some(pushdown),
            ..Self::default()
        }
    }

    /// Installs Go `CountAfterAccess` as this physical operator's statistics.
    pub fn try_with_source_estimated_rows(mut self, rows: f64) -> Option<Self> {
        if !rows.is_finite() || rows < 0.0 {
            return None;
        }
        self.base.base.set_stats(Some(StatsInfo::new(rows, [])));
        Some(self)
    }

    /// Returns the pre-resolved TiKV scan fields, when this plan is executable
    /// by the bounded TiKV DAG path.
    #[must_use]
    pub const fn pushdown(&self) -> Option<&tidb_planner_core_operator_logicalop::tikv_scan_spec::TiKvTableScanSpec> {
        self.tikv_pushdown.as_ref()
    }

    /// Returns the source-authoritative table descriptor.
    #[must_use]
    pub const fn descriptor(&self) -> Option<tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableDescriptor> {
        self.resolved_descriptor
    }

    /// Returns the source-resolved full/range scan kind.
    #[must_use]
    pub const fn scan_kind(&self) -> Option<tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableScanKind> {
        match self.resolved_descriptor {
            Some(descriptor) => Some(descriptor.scan_kind()),
            None => None,
        }
    }

    /// Returns Go's bounded `PhysicalTableScan.ExplainID` result.
    #[must_use]
    pub fn resolved_explain_id(&self, ignore_suffix: bool) -> Option<String> {
        let descriptor = self.resolved_descriptor?;
        let plan_type = descriptor.scan_kind().plan_type();
        Some(match (ignore_suffix, descriptor.explain_id_suffix()) {
            (true, _) => plan_type.to_owned(),
            (false, tidb_planner_core_operator_logicalop::data_source_paths::TableScanExplainIdSuffix::IncludePlanId) => {
                format!("{plan_type}_{}", self.base.base.id())
            }
            (false, tidb_planner_core_operator_logicalop::data_source_paths::TableScanExplainIdSuffix::Omit) => plan_type.to_owned(),
        })
    }

    /// Returns whether the source table uses a common handle.
    #[must_use]
    pub const fn resolved_is_common_handle(&self) -> Option<bool> {
        match self.resolved_descriptor {
            Some(descriptor) => Some(descriptor.is_common_handle()),
            None => None,
        }
    }

    /// Returns source `CountAfterAccess` attached by task construction.
    #[must_use]
    pub fn estimated_rows(&self) -> Option<f64> {
        self.base.base.stats_info().map(StatsInfo::row_count)
    }
}

/// Go `physicalop.PhysicalTableDual` (`physical_table_dual.go`, whole
/// file): the physical operator of dual — `RowCount` rows (0 or 1) from no
/// table. Go's private `names` field ("Dual may be inited when building
/// point get plan. So it needs to hold names for itself") is this port's
/// [`tidb_planner_core_base::BasePlan`] `output_names`, which every operator
/// already carries — `OutputNames`/`SetOutputNames` are its accessors, not
/// a second field. `MemoryUsage` follows the enum's standing narrowing.
#[derive(Clone, Debug, Default)]
pub struct PhysicalTableDual {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `RowCount`.
    pub row_count: usize,
}

impl PhysicalTableDual {
    /// Constructs the wired physical dual from its already-initialized base.
    ///
    /// Go's `PhysicalTableDual.Init` initializes this same base before the
    /// row count is installed. Keeping construction here prevents bounded
    /// datasource paths from inventing a second TableDual representation.
    #[must_use]
    pub const fn new(base: BasePhysicalPlan, row_count: usize) -> Self {
        Self { base, row_count }
    }

    /// Go `plancodec.TypeDual` stored by `PhysicalTableDual.Init`.
    #[must_use]
    pub fn plan_type(&self) -> &str {
        self.base.base.tp()
    }

    /// The query-block offset installed by `PhysicalTableDual.Init`.
    #[must_use]
    pub const fn query_block_offset(&self) -> i32 {
        self.base.base.query_block_offset()
    }

    /// Go `PhysicalTableDual.RowCount`.
    #[must_use]
    pub const fn row_count(&self) -> usize {
        self.row_count
    }

    /// Go `PhysicalTableDual.ExplainInfo()`: `rows:N`, overriding the base
    /// body's empty string.
    #[must_use]
    pub fn explain_info(&self) -> String {
        format!("rows:{}", self.row_count)
    }
}

/// Go `findBestTask4LogicalTableDual` (`physical_table_dual.go:79`): a dual
/// is born directly inside its own root task, never priced or attached.
///
/// The body is Go's: a required order over more than one row cannot be
/// promised, so it answers the invalid task; a 0- or 1-row dual satisfies
/// any order vacuously. The built plan carries the logical dual's stats,
/// query-block offset, schema, and output names.
///
/// `prop.IndexJoinProp != nil` returns the invalid task in Go ("even enforce
/// hint can not work with this"), as it does here. `base.GetGEAndLogicalOp`
/// is cascades-enumeration plumbing for reading the operator out of a group
/// expression; the operator arrives here directly.
///
/// `findBestTask4LogicalMockDatasource` (same file) is NOT ported:
/// `logicalop.MockDataSource` is benchmark scaffolding this crate's logical
/// enum does not carry.
#[must_use]
pub fn find_best_task_4_logical_table_dual(
    p: &tidb_planner_core_operator_logicalop::LogicalTableDual,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
) -> Task {
    if prop.index_join_prop.is_some() || (!prop.is_sort_item_empty() && p.row_count > 1) {
        return Task::invalid_task();
    }
    let mut base = BasePhysicalPlan::new(
        allocator,
        tidb_planner_core_operator_logicalop::LogicalTableDual::TYPE,
        p.base.base.query_block_offset(),
    );
    base.base.set_stats_shared(p.base.base.stats_shared().cloned());
    // Go's TableDual always carries a non-nil (possibly empty) schema once
    // the logical build derives one; the Rust logical dual's `None` means
    // the same empty schema, and projection elimination derefs the child's
    // schema, so the physical copy materialises the empty default.
    base.base
        .set_schema_shared(Some(p.base.base.schema_shared().cloned().unwrap_or_default()));
    base.base
        .set_output_names_shared(p.base.base.output_names_shared().cloned());
    let dual = PhysicalPlan::TableDual(crate::PlanBox::new(PhysicalTableDual {
        base,
        row_count: p.row_count,
    }));
    let mut root = RootTask::default();
    root.set_plan(dual);
    Task::Root(root)
}

/// Go `physicalop.PhysicalMaxOneRow` (`physical_max_one_row.go`, whole
/// file): the physical operator of maxOneRow — assert at most one child row.
/// The struct is exactly its base; the file's other bodies land as
/// [`exhaust_physical_plans_4_logical_max_one_row`] and the default
/// `Attach2Task` arm in core's `attach2Task` (`task_attach`). `Clone` and
/// `MemoryUsage` follow the enum's standing narrowings (the copy impl and
/// no memory accounting).
#[derive(Clone, Debug, Default)]
pub struct PhysicalMaxOneRow {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
}

/// Go `physicalop.NominalSort` (`nominal_sort.go`, whole file): "a fake
/// operator that will not appear in final physical operator tree. It will be
/// eliminated or converted to Projection." Its `Init` stamps
/// `plancodec.TypeSort`, so its explain name is `Sort`.
///
/// `ResolveIndices` (`resolveIndicesForSort`) rewrites `ByItems` expressions
/// against the child schema; the enum world carries a by-item as the
/// column's `UniqueID`, which needs no resolution — the narrowing the
/// enum's [`PhysicalSort`] already made.
#[derive(Clone, Debug, Default)]
pub struct NominalSort {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `ByItems`, kept (issue #11653) so the NominalSorts that convert to
    /// Projections can check whether their scalar functions are out of
    /// bounds.
    pub by_items: Vec<tidb_expression_aggregation::ByItems>,
    /// Go `OnlyColumn`: every by-item is a bare column, and `Attach2Task`
    /// then drops the operator entirely.
    pub only_column: bool,
}

/// Go `ExhaustPhysicalPlans4LogicalMaxOneRow` (`physical_max_one_row.go:59`):
/// a `MaxOneRow` admits no required order and no TiFlash property; otherwise
/// it enumerates exactly one `PhysicalMaxOneRow` whose child property caps
/// `ExpectedCnt` at 2 — one row to keep, one to prove the violation.
///
/// Go's second return value is `true` (enumeration complete) in both arms
/// and its error is always nil, so the return narrows to the plan list.
/// The refusing arm's `RaiseWarningWhenMPPEnforced` is the dispatcher's,
/// which holds the warning sink.
#[must_use]
pub fn exhaust_physical_plans_4_logical_max_one_row(
    p: &tidb_planner_core_operator_logicalop::LogicalMaxOneRow,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
) -> Vec<PhysicalPlan> {
    if !prop.is_sort_item_empty() || prop.task_tp == tidb_planner_property::task_type::TaskType::Mpp {
        return Vec::new();
    }
    let mut base = BasePhysicalPlan::new(
        allocator,
        tidb_planner_core_operator_logicalop::LogicalMaxOneRow::TYPE,
        p.base.base.query_block_offset(),
    );
    base.base.set_stats_shared(p.base.base.stats_shared().cloned());
    base.set_children_req_props(vec![Some(PhysicalProperty {
        expected_cnt: 2.0,
        cte_producer_status: prop.cte_producer_status,
        no_cop_push_down: prop.no_cop_push_down,
        ..PhysicalProperty::default()
    })]);
    vec![PhysicalPlan::MaxOneRow(crate::PlanBox::new(PhysicalMaxOneRow { base }))]
}

/// Go `physicalop.PhysicalCTEStorage` (`type PhysicalCTEStorage
/// PhysicalCTE`): the CTE producer of an MPP shared CTE, a `Sequence`'s
/// earlier child, whose seed is its child rather than a field.
#[derive(Clone, Debug)]
pub struct PhysicalCTEStorage {
    /// The shared physical base; its one child is the seed's physical plan.
    pub base: BasePhysicalPlan,
    /// Go `CteAsName`.
    pub cte_as_name: String,
    /// Go `CteName`.
    pub cte_name: String,
    /// Go `CTE`: the same class retained by the logical plan and every physical clone.
    pub cte: std::sync::Arc<tidb_goruntime::sync::RwLock<tidb_planner_core_operator_logicalop::cte::CteClass>>,
}

impl PhysicalCTEStorage {
    /// Go `PhysicalCTEStorage.ExplainInfo`.
    #[must_use]
    pub fn explain_info() -> &'static str {
        "Non-Recursive CTE Storage"
    }

    /// Go `PhysicalCTEStorage.ExplainID`: `CTE_<IDForStorage>`.
    #[must_use]
    pub fn explain_id(&self) -> String {
        format!("CTE_{}", self.cte.read().unwrap().id_for_storage)
    }
}

/// Go `physicalop.PhysicalCTESink`: the root of an MPP shared CTE's producer
/// fragment, writing the producer's rows into TiFlash's CTE storage
/// (`tipb.CTESink`). Unlike an exchange sender it opens no tunnel; its
/// target tasks exist for the `MPPSink` contract only.
#[derive(Clone, Debug)]
pub struct PhysicalCTESink {
    /// The shared physical base; its one child is the producer's plan.
    pub base: BasePhysicalPlan,
    /// Go `IDForStorage`: the CTE storage id.
    pub id_for_storage: i32,
    /// Go `TargetTasks`.
    pub target_tasks: Vec<MppTask>,
    /// Go `Tasks`: the tasks of this sink's own fragment.
    pub tasks: Vec<MppTask>,
    /// Go `CompressionMode`.
    pub compression_mode: tidb_vardef::modes::ExchangeCompressionMode,
    /// Go `CteSinkNum`, filled by `fillLocalCTECounts`.
    pub cte_sink_num: u32,
    /// Go `CteSourceNum`, filled by `fillLocalCTECounts`.
    pub cte_source_num: u32,
}

impl PhysicalCTESink {
    /// Go `PhysicalCTESink{IDForStorage}.Init(ctx, stats)`: the sink over
    /// `child` (a `PhysicalCTEStorage`'s producer plan), whose schema is the
    /// child's (Go's `BasePhysicalPlan.Schema()`).
    #[must_use]
    pub fn new(
        allocator: &PlanIdAllocator,
        id_for_storage: i32,
        stats: Option<StatsInfo>,
        child: PhysicalPlan,
    ) -> Self {
        let mut base = BasePhysicalPlan::new(allocator, tidb_plancodec::TYPE_PHYSICAL_CTE_SINK, 0);
        base.base.set_stats(stats);
        base.base.set_schema_shared(child.schema_shared().cloned());
        base.set_children(vec![child]);
        Self {
            base,
            id_for_storage,
            target_tasks: Vec::new(),
            tasks: Vec::new(),
            compression_mode: tidb_vardef::modes::ExchangeCompressionMode::NONE,
            cte_sink_num: 0,
            cte_source_num: 0,
        }
    }
}

/// Go `physicalop.PhysicalCTESource`: a CTE reader's leaf in an MPP
/// fragment, reading TiFlash's CTE storage (`tipb.CTESource`); its schema is
/// the producer's output.
#[derive(Clone, Debug)]
pub struct PhysicalCTESource {
    /// The shared physical base (Go's `PhysicalSchemaProducer`).
    pub base: BasePhysicalPlan,
    /// Go `IDForStorage`: the CTE storage id.
    pub id_for_storage: i32,
    /// Go `CteSinkNum`, filled by `fillLocalCTECounts`.
    pub cte_sink_num: u32,
    /// Go `CteSourceNum`, filled by `fillLocalCTECounts`.
    pub cte_source_num: u32,
}

impl PhysicalCTESource {
    /// Go `PhysicalCTESource{IDForStorage}.Init(ctx, stats, schema)`.
    #[must_use]
    pub fn new(
        allocator: &PlanIdAllocator,
        id_for_storage: i32,
        stats: Option<StatsInfo>,
        schema: tidb_expr::schema::Schema,
    ) -> Self {
        let mut base = BasePhysicalPlan::new(allocator, tidb_plancodec::TYPE_PHYSICAL_CTE_SOURCE, 0);
        base.base.set_stats(stats);
        base.base.set_schema(Some(schema));
        Self { base, id_for_storage, cte_sink_num: 0, cte_source_num: 0 }
    }
}

/// Go `physicalop.PhysicalCTE`: a CTE reader plus the shared producer plans
/// used to populate its statement-local storage. Seed and recursive plans are
/// owned fields rather than ordinary children, matching Go's tree shape and
/// cache-clone/rebuild traversal.
#[derive(Clone, Debug)]
pub struct PhysicalCTE {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `SeedPlan`.
    pub seed_plan: Box<PhysicalPlan>,
    /// Go `RecurPlan`.
    pub recur_plan: Option<Box<PhysicalPlan>>,
    /// Go `CteAsName`.
    pub cte_as_name: String,
    /// Go `CteName`.
    pub cte_name: String,
    /// Go `CTE`: the same class retained by the logical plan and every physical clone.
    pub cte: std::sync::Arc<tidb_goruntime::sync::RwLock<tidb_planner_core_operator_logicalop::cte::CteClass>>,
}

impl PhysicalCTE {
    /// Go `PhysicalCTE.OperatorInfo`.
    #[must_use]
    pub fn operator_info(&self) -> String {
        format!("data:CTE_{}", self.cte.read().unwrap().id_for_storage)
    }
}

/// Go `findBestTask4LogicalCTE` (`physical_cte.go`): the physical seed and
/// recursive plans were selected while `LogicalCTE.DeriveStats` optimized the
/// CTE class. This override therefore wraps those already-selected plans in a
/// root `PhysicalCTE`; it does not enumerate or rebuild the producer here.
///
/// As in Go, an index-join runtime property is rejected unconditionally, a
/// non-root requirement is invalid in this TiKV-only implementation, and an
/// order is accepted only when the caller permits a Sort enforcer.
pub fn find_best_task_4_logical_cte(
    p: &tidb_planner_core_operator_logicalop::LogicalCTE,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    evaluate: &tidb_ranger::points::ExpressionEvaluator<'_>,
    mpp_warning_sink: Option<&dyn crate::enforce::MppWarningSink>,
    attacher: &dyn crate::task::TaskAttacher,
    self_satisfies_task_type: bool,
) -> Result<Task, PlanError> {
    if prop.index_join_prop.is_some() {
        // even enforce hint can not work with this.
        return Ok(Task::invalid_task());
    }
    // Go `checkOpSelfSatisfyPropTaskTypeRequirement`.
    if !self_satisfies_task_type {
        return Ok(Task::invalid_task());
    }
    if !prop.is_sort_item_empty() && !prop.can_add_enforcer {
        return Ok(Task::invalid_task());
    }
    let class = p
        .cte
        .as_ref()
        .ok_or_else(|| PlanError::internal("findBestTask4LogicalCTE: CTEClass is nil"))?
        .read().unwrap();
    let seed_plan = class
        .seed_part_physical_plan
        .as_deref()
        .and_then(|plan| plan.as_any().downcast_ref::<PhysicalPlan>())
        .ok_or_else(|| PlanError::internal("findBestTask4LogicalCTE: seed physical plan is nil"))?;
    // Go master `physical_cte.go:60` names the CTE scan node with
    // `plancodec.TypeCTE`, which master defines as "CTEFullScan"
    // (`plancodec/id.go:131`) — the `CTE` spelling is the CTEDefinition row.
    let mut base = BasePhysicalPlan::new(
        allocator,
        tidb_plancodec::TYPE_CTE_FULL_SCAN,
        p.base.base.query_block_offset(),
    );
    base.base.set_stats_shared(p.base.base.stats_shared().cloned());
    base.base.set_schema_shared(p.base.base.schema_shared().cloned());
    base.base
        .set_output_names_shared(p.base.base.output_names_shared().cloned());
    let physical = PhysicalPlan::CTE(crate::PlanBox::new(PhysicalCTE {
        base,
        seed_plan: Box::new(seed_plan.deep_clone()),
        recur_plan: class
            .recursive_part_physical_plan
            .as_deref()
            .and_then(|plan| plan.as_any().downcast_ref::<PhysicalPlan>())
            .map(PhysicalPlan::deep_clone)
            .map(Box::new),
        cte: p.cte.as_ref().unwrap().clone(),
        cte_as_name: p.cte_as_name.clone(),
        cte_name: p.cte_name.clone(),
    }));
    drop(class);

    let task = if prop.is_flash_prop()
        && prop.cte_producer_status == tidb_planner_property::CteProducerStatus::AllCteCanMpp
    {
        let mut partition_tp = prop.mpp_partition_tp;
        let mut partition_cols = prop.mpp_partition_cols.clone();
        if prop.mpp_partition_tp != tidb_planner_property::MppPartitionType::Any {
            if !prop.can_add_enforcer {
                return Ok(Task::invalid_task());
            }
            // The shared CTE storage/source itself is not tied to one
            // consumer's distribution requirement: the reader is AnyType and
            // the consumer-side enforcer adds the required exchange above it.
            partition_tp = tidb_planner_property::MppPartitionType::Any;
            partition_cols = Vec::new();
        }
        Task::Mpp(Box::new(crate::task::MppTask::new_with_hash_cols(physical, partition_tp, partition_cols, Vec::new())))
    } else {
        let mut root = RootTask::default();
        root.set_plan(physical);
        Task::Root(root)
    };
    if prop.can_add_enforcer {
        crate::enforce::enforce_property_in(prop, task, allocator, evaluate, mpp_warning_sink, attacher, None)
    } else {
        Ok(task)
    }
}

/// Go `physicalop.PhysicalCTETable` (`physical_cte_table.go`, whole file):
/// the reader of one CTE's storage inside its recursive part. Its Go `Init`
/// is the odd one out — `baseimpl.NewBasePlan(ctx, TypeCTETable, 0)`
/// directly, always query-block offset 0 and no child properties.
/// `MemoryUsage` follows the enum's standing narrowing.
#[derive(Clone, Debug, Default)]
pub struct PhysicalCTETable {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `IDForStorage`: which CTE storage this table reads.
    pub id_for_storage: i32,
}

impl PhysicalCTETable {
    /// Go `PhysicalCTETable.ExplainInfo()`: `Scan on CTE_N`.
    #[must_use]
    pub fn explain_info(&self) -> String {
        format!("Scan on CTE_{}", self.id_for_storage)
    }
}

/// Go `findBestTask4LogicalCTETable` (`physical_cte_table.go:56`): like the
/// dual, a CTE table is born directly inside its own root task — but unlike
/// the dual it can promise NO order at all, so ANY required sort answers
/// the invalid task. The built plan carries the logical table's stats,
/// schema, and `IDForStorage`, at Go's fixed query-block offset 0.
///
/// The `prop.IndexJoinProp != nil` arm rejects before the required-order gate,
/// exactly as [`find_best_task_4_logical_table_dual`] does.
#[must_use]
pub fn find_best_task_4_logical_cte_table(
    p: &tidb_planner_core_operator_logicalop::LogicalCTETable,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
) -> Task {
    if prop.index_join_prop.is_some() || !prop.is_sort_item_empty() {
        return Task::invalid_task();
    }
    let mut base = BasePhysicalPlan::new(allocator, tidb_planner_core_operator_logicalop::LogicalCTETable::TYPE, 0);
    base.base.set_stats_shared(p.base.base.stats_shared().cloned());
    base.base.set_schema_shared(p.base.base.schema_shared().cloned());
    let cte_table = PhysicalPlan::CTETable(crate::PlanBox::new(PhysicalCTETable {
        base,
        id_for_storage: p.id_for_storage,
    }));
    let mut root = RootTask::default();
    root.set_plan(cte_table);
    Task::Root(root)
}

/// Go `physicalop.PhysicalShow` (`physical_show.go`, whole file with
/// [`PhysicalShowDDLJobs`]): the physical form of a `SHOW ...` statement.
/// Its Go `Init` pins two quirks reproduced here: query-block offset 0, and
/// pseudo stats of exactly one row — "Just use pseudo stats to avoid
/// panic." `Extractor base.ShowPredicateExtractor` narrows to the one form
/// [`tidb_planner_core_operator_logicalop::LogicalShow`] installs. `MemoryUsage` follows the
/// enum's standing narrowing.
#[derive(Clone, Debug, Default)]
pub struct PhysicalShow {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go's embedded `logicalop.ShowContents`.
    pub contents: tidb_planner_core_operator_logicalop::ShowContents,
    /// Go `Extractor`, in the one ported form.
    pub extractor: Option<Box<dyn tidb_planner_core_base::ShowPredicateExtractor>>,
}

/// Go `physicalop.PhysicalShowDDLJobs` (`physical_show.go:53`): the
/// physical form of `ADMIN SHOW DDL JOBS`. Same offset-0 and one-row
/// pseudo-stats quirks as [`PhysicalShow`].
#[derive(Clone, Debug, Default)]
pub struct PhysicalShowDDLJobs {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `JobNumber`.
    pub job_number: i64,
}

/// Go `findBestTask4LogicalShow` (`physical_show.go:91`): a show is born
/// directly inside its own root task — any required sort answers the
/// invalid task, and the built plan carries the logical show's contents,
/// extractor and schema over Go's fixed one-row pseudo stats.
///
/// The `prop.IndexJoinProp != nil` arm rejects before the required-order gate,
/// exactly as [`find_best_task_4_logical_table_dual`] does.
#[must_use]
pub fn find_best_task_4_logical_show(
    p: &tidb_planner_core_operator_logicalop::LogicalShow,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
) -> Task {
    if prop.index_join_prop.is_some() || !prop.is_sort_item_empty() {
        return Task::invalid_task();
    }
    let mut base = BasePhysicalPlan::new(allocator, tidb_planner_core_operator_logicalop::LogicalShow::TYPE, 0);
    base.base.set_stats(Some(StatsInfo::new(1.0, [])));
    base.base.set_schema_shared(p.base.base.schema_shared().cloned());
    let show = PhysicalPlan::Show(crate::PlanBox::new(PhysicalShow {
        base,
        contents: p.contents.clone(),
        extractor: p.extractor.clone(),
    }));
    let mut root = RootTask::default();
    root.set_plan(show);
    Task::Root(root)
}

/// Go `findBestTask4LogicalShowDDLJobs` (`physical_show.go:75`): the
/// `ADMIN SHOW DDL JOBS` twin of [`find_best_task_4_logical_show`], same
/// body over `JobNumber`.
#[must_use]
pub fn find_best_task_4_logical_show_ddl_jobs(
    p: &tidb_planner_core_operator_logicalop::LogicalShowDDLJobs,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
) -> Task {
    if prop.index_join_prop.is_some() || !prop.is_sort_item_empty() {
        return Task::invalid_task();
    }
    let mut base = BasePhysicalPlan::new(allocator, tidb_planner_core_operator_logicalop::LogicalShowDDLJobs::TYPE, 0);
    base.base.set_stats(Some(StatsInfo::new(1.0, [])));
    base.base.set_schema_shared(p.base.base.schema_shared().cloned());
    let show = PhysicalPlan::ShowDDLJobs(crate::PlanBox::new(PhysicalShowDDLJobs {
        base,
        job_number: p.job_number,
    }));
    let mut root = RootTask::default();
    root.set_plan(show);
    Task::Root(root)
}

/// Go `physicalop.PhysicalLock` (`physical_lock.go`, whole file): the
/// physical operator of `SELECT ... FOR UPDATE`. Go's `Init` fixes the
/// query-block offset at 0. The `Lock *ast.SelectLockInfo` pointer narrows
/// to its decision-bearing pair — [`tidb_planner_core_operator_logicalop::SelectLockType`] and
/// `WaitSec` — the same narrowing [`tidb_planner_core_operator_logicalop::LogicalLock`] made.
/// `ResolveIndices` and `MemoryUsage` follow the enum's standing
/// narrowings.
#[derive(Clone, Debug, Default)]
pub struct PhysicalLock {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `Lock`.
    pub lock: tidb_planner_core_operator_logicalop::lock::SelectLockInfo,
    /// Go `TblID2Handle`: each table's handles.
    pub tbl_id2_handle: std::collections::BTreeMap<i64, Vec<tidb_planner_util::handle_cols::HandleCols>>,
    /// Go `TblID2PhysTblIDCol`.
    pub tbl_id2_phys_tbl_id_col: std::collections::BTreeMap<i64, tidb_expr::column::Column>,
}

impl PhysicalLock {
    /// Go `PhysicalLock.ExplainInfo()`: `{LockType.String()} {WaitSec}` —
    /// note Go prints the wait seconds unconditionally, even for lock types
    /// that carry none.
    #[must_use]
    pub fn explain_info(&self) -> String {
        format!("{} {}", self.lock.lock_type, self.lock.wait_sec)
    }
}

/// Go `ExhaustPhysicalPlans4LogicalLock` (`physical_lock.go:44`): one
/// root-side Lock over the essential child property, its stats scaled to
/// the parent's expected count. The `IsFlashProp` arm returns empty exactly
/// as Go's does. Its `RaiseWarningWhenMPPEnforced` is unreachable in Go:
/// `findBestTask`'s self check refuses a Lock under the MPP property first,
/// with the `SelectLock` warning.
#[must_use]
pub fn exhaust_physical_plans_4_logical_lock(
    p: &tidb_planner_core_operator_logicalop::LogicalLock,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
) -> Vec<PhysicalPlan> {
    if prop.task_tp == TaskType::Mpp {
        return Vec::new();
    }
    let child_prop = prop.clone_essential_fields();
    let stats = p
        .base
        .base
        .stats_info()
        .map(|stats| stats.scale_by_expect_cnt(prop.expected_cnt, skew_ratio));
    let mut base = BasePhysicalPlan::new(allocator, tidb_planner_core_operator_logicalop::LogicalLock::TYPE, 0);
    base.base.set_stats(stats);
    base.set_children_req_props(vec![Some(child_prop)]);
    vec![PhysicalPlan::Lock(crate::PlanBox::new(PhysicalLock {
        base,
        lock: p.lock.clone(),
        tbl_id2_handle: p.tbl_id2_handle.clone(),
        tbl_id2_phys_tbl_id_col: p.tbl_id2_phys_tbl_id_col.clone(),
    }))]
}

/// Go `physicalop.PhysicalUnionAll` (`physical_union_all.go`, whole file):
/// bag union of its children. `Mpp` marks the MPP-mode candidate; with no
/// TiFlash tier every candidate here is the root-mode one, so it is always
/// false (the field is carried because Go's `Attach2Task` and cost bodies
/// read it).
#[derive(Clone, Debug, Default)]
pub struct PhysicalUnionAll {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `Mpp`.
    pub mpp: bool,
}

/// Go `ExhaustPhysicalPlans4LogicalUnionAll` (`physical_union_all.go:77`):
/// a union promises no order (Go's own TODO notes a merge-sort future), so
/// a required sort enumerates nothing; otherwise ONE candidate whose every
/// child property carries the parent's expected count, over scaled stats
/// and the union's schema.
///
/// Under an MPP parent property with no partition requirement the one
/// candidate is the MPP-mode union over MPP children (`mpp_allowed` is Go's
/// `IsMPPAllowed`); under a root one the extra `mppUA` follows it.
/// Every child property preserves the parent's `CTEProducerStatus` and
/// `NoCopPushDown` requirements.
#[must_use]
pub fn exhaust_physical_plans_4_logical_union_all(
    p: &tidb_planner_core_operator_logicalop::LogicalUnionAll,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
    mpp_allowed: bool,
) -> Vec<PhysicalPlan> {
    // TODO: UnionAll can not pass any order, but we can change it to sort merge to keep order.
    if !prop.is_sort_item_empty() || (prop.is_flash_prop() && prop.task_tp != TaskType::Mpp) {
        return Vec::new();
    }
    // TODO: UnionAll can pass partition info, but for briefness, we prevent it from pushing down.
    if prop.task_tp == TaskType::Mpp && prop.mpp_partition_tp != MppPartitionType::Any {
        return Vec::new();
    }
    let mpp = mpp_allowed && prop.task_tp == TaskType::Mpp;
    let ch_req_props: Vec<Option<PhysicalProperty>> = (0..p.base.child_len())
        .map(|_| {
            Some(PhysicalProperty {
                expected_cnt: prop.expected_cnt,
                task_tp: if mpp { TaskType::Mpp } else { TaskType::Root },
                cte_producer_status: prop.cte_producer_status,
                no_cop_push_down: prop.no_cop_push_down,
                ..PhysicalProperty::default()
            })
        })
        .collect();
    let stats = p
        .base
        .base
        .stats_info()
        .map(|stats| stats.scale_by_expect_cnt(prop.expected_cnt, skew_ratio));
    let mut base = BasePhysicalPlan::new(
        allocator,
        tidb_planner_core_operator_logicalop::LogicalUnionAll::TYPE,
        p.base.base.query_block_offset(),
    );
    base.base.set_stats(stats.clone());
    base.base.set_schema_shared(p.base.base.schema_shared().cloned());
    base.set_children_req_props(ch_req_props);
    let mut plans = vec![PhysicalPlan::UnionAll(crate::PlanBox::new(PhysicalUnionAll { base, mpp }))];
    // Go `ExhaustPhysicalPlans4LogicalUnionAll`: with MPP allowed and a root
    // requirement, a second `PhysicalUnionAll{Mpp: true}` candidate is
    // constructed right after the root one (its children are then refused by
    // the non-root early return, consuming no further plan ids).
    if mpp_allowed && prop.task_tp == TaskType::Root {
        let mpp_ch_req_props: Vec<Option<PhysicalProperty>> = (0..p.base.child_len())
            .map(|_| {
                Some(PhysicalProperty {
                    expected_cnt: prop.expected_cnt,
                    task_tp: TaskType::Mpp,
                    cte_producer_status: prop.cte_producer_status,
                    no_cop_push_down: prop.no_cop_push_down,
                    ..PhysicalProperty::default()
                })
            })
            .collect();
        let mut mpp_base = BasePhysicalPlan::new(
            allocator,
            tidb_planner_core_operator_logicalop::LogicalUnionAll::TYPE,
            p.base.base.query_block_offset(),
        );
        mpp_base.base.set_stats(stats);
        mpp_base.base.set_schema_shared(p.base.base.schema_shared().cloned());
        mpp_base.set_children_req_props(mpp_ch_req_props);
        plans.push(PhysicalPlan::UnionAll(crate::PlanBox::new(PhysicalUnionAll {
            base: mpp_base,
            mpp: true,
        })));
    }
    plans
}

/// Go `ExhaustPhysicalPlans4LogicalPartitionUnionAll`
/// (`physical_union_all.go:125`): the union-all enumeration with every
/// candidate's plan type re-stamped `PartitionUnion`.
#[must_use]
pub fn exhaust_physical_plans_4_logical_partition_union_all(
    p: &tidb_planner_core_operator_logicalop::LogicalPartitionUnionAll,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
    mpp_allowed: bool,
) -> Vec<PhysicalPlan> {
    let mut plans = exhaust_physical_plans_4_logical_union_all(
        &p.union_all,
        prop,
        allocator,
        skew_ratio,
        mpp_allowed,
    );
    for plan in &mut plans {
        plan.base_mut()
            .base
            .set_tp(tidb_planner_core_operator_logicalop::LogicalPartitionUnionAll::TYPE);
    }
    plans
}

/// Go `physicalop.PhysicalSequence` (`physical_sequence.go`, whole file):
/// "the physical node for CTE storages" — every child but the last is a
/// CTE producer, the last is the main query, and the sequence's schema is
/// the LAST child's. `ExplainInfo` is the fixed string `Sequence Node`;
/// `Attach2Task` lives in core/task.go and refuses by name in
/// core's `attach2Task` (`task_attach`).
#[derive(Clone, Debug, Default)]
pub struct PhysicalSequence {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
}

impl PhysicalSequence {
    /// Go `PhysicalSequence.ExplainInfo()`: the fixed `Sequence Node`.
    #[must_use]
    pub const fn explain_info() -> &'static str {
        "Sequence Node"
    }
}

/// Go `ExhaustPhysicalPlans4LogicalSequence` (`physical_sequence.go:95`):
/// under a root property, ONE candidate whose producers are each planned
/// under `{RootTaskType, MaxFloat64, SomeCTEFailedMpp}` and whose main
/// query gets the parent's essential property with `SomeCTEFailedMpp`
/// stamped on it — the stamp is what stops an MPP plan from forming under
/// a producer that cannot run MPP.
///
/// Go's MPP-property arm (`AllCTECanMpp` + a second all-MPP candidate
/// beside the root one) narrows away with the TiFlash tier, as in
/// [`exhaust_physical_plans_4_logical_limit`]; under an MPP parent
/// property Go returns nothing when `SomeCTEFailedMpp`, and an MPP parent
/// property cannot arise here at all.
#[must_use]
pub fn exhaust_physical_plans_4_logical_sequence(
    p: &tidb_planner_core_operator_logicalop::LogicalSequence,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    mpp_allowed: bool,
) -> Vec<PhysicalPlan> {
    use tidb_planner_property::{CteProducerStatus, MppPartitionType};
    let mut possible_children_props: Vec<(PhysicalProperty, PhysicalProperty)> = Vec::with_capacity(2);
    let mut any_type = PhysicalProperty {
        task_tp: TaskType::Mpp,
        expected_cnt: f64::MAX,
        mpp_partition_tp: MppPartitionType::Any,
        can_add_enforcer: true,
        cte_producer_status: prop.cte_producer_status,
        no_cop_push_down: prop.no_cop_push_down,
        ..PhysicalProperty::default()
    };
    if prop.task_tp == TaskType::Mpp {
        if prop.cte_producer_status == CteProducerStatus::SomeCteFailedMpp {
            return Vec::new();
        }
        any_type.cte_producer_status = CteProducerStatus::AllCteCanMpp;
        possible_children_props.push((any_type.clone(), prop.clone_essential_fields()));
    } else {
        let mut copied = prop.clone_essential_fields();
        copied.cte_producer_status = CteProducerStatus::SomeCteFailedMpp;
        possible_children_props.push((
            PhysicalProperty {
                task_tp: TaskType::Root,
                expected_cnt: f64::MAX,
                cte_producer_status: CteProducerStatus::SomeCteFailedMpp,
                ..PhysicalProperty::default()
            },
            copied,
        ));
    }
    if prop.task_tp != TaskType::Mpp
        && prop.cte_producer_status != CteProducerStatus::SomeCteFailedMpp
        && mpp_allowed
        && prop.is_sort_item_empty()
    {
        possible_children_props.push((any_type.clone(), any_type.clone_essential_fields()));
    }
    let seq_schema = p
        .base
        .children()
        .last()
        .and_then(tidb_planner_core_operator_logicalop::LogicalPlan::schema)
        .cloned();
    let child_len = p.base.child_len();
    possible_children_props
        .into_iter()
        .map(|(producer, main)| {
            let mut child_reqs: Vec<Option<PhysicalProperty>> = (0..child_len.saturating_sub(1))
                .map(|_| Some(producer.clone_essential_fields()))
                .collect();
            child_reqs.push(Some(main));
            let mut base = BasePhysicalPlan::new(
                allocator,
                tidb_planner_core_operator_logicalop::LogicalSequence::TYPE,
                p.base.base.query_block_offset(),
            );
            base.base.set_stats_shared(p.base.base.stats_shared().cloned());
            base.base.set_schema(seq_schema.clone());
            base.set_children_req_props(child_reqs);
            PhysicalPlan::Sequence(crate::PlanBox::new(PhysicalSequence { base }))
        })
        .collect()
}

/// Go `ExhaustPhysicalPlans4LogicalCTE`: a storage-only CTE (an MPP shared
/// CTE's producer, whose seed is its child) becomes a [`PhysicalCTEStorage`]
/// asking its child for the parent's essential property.
#[must_use]
pub fn exhaust_physical_plans_4_logical_cte(
    p: &tidb_planner_core_operator_logicalop::LogicalCTE,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
) -> Vec<PhysicalPlan> {
    let mut base = BasePhysicalPlan::new(allocator, "CTE", p.base.base.query_block_offset());
    base.base.set_stats_shared(p.base.base.stats_shared().cloned());
    base.base.set_schema_shared(p.base.base.schema_shared().cloned());
    base.set_children_req_props(vec![Some(prop.clone_essential_fields())]);
    vec![PhysicalPlan::CTEStorage(crate::PlanBox::new(PhysicalCTEStorage {
        base,
        cte: p.cte.clone().expect("LogicalCTE.Cte for CTE storage"),
        cte_as_name: p.cte_as_name.clone(),
        cte_name: p.cte_name.clone(),
    }))]
}

/// Go `physicalop.PhysicalApply` (`physical_apply.go`, whole file): the
/// correlated nested-loop join, embedding [`PhysicalHashJoin`] exactly as
/// Go embeds it. Go's `PhysicalJoinImplement() bool { return false }`
/// override — which UN-implements the `base.PhysicalJoin` interface an
/// embedded hash join would otherwise satisfy — has no enum counterpart to
/// override: an `Apply` variant simply is not a join variant, which is the
/// same fact stated structurally. `GetCost`/ver1/ver2 delegate to
/// core-cost bodies (`utilfuncp`) and follow the enum's cost narrowings;
/// `Attach2Task4PhysicalApply` lives in core's `attach2Task` (`task_attach`). Go's
/// `ExtractCorrelatedCols` override is reproduced by [`PhysicalPlan`]: it is
/// the hash join's extraction minus columns supplied by the outer child.
#[derive(Clone, Debug, Default)]
pub struct PhysicalApply {
    /// Go's embedded `PhysicalHashJoin`.
    pub hash_join: PhysicalHashJoin,
    /// Go `CanUseCache`: whether the inner side may be memoized per outer
    /// correlation value.
    pub can_use_cache: bool,
    /// Go `Concurrency`.
    pub concurrency: usize,
    /// Go `KeepOrder`: parallel apply must emit rows in outer order.
    pub keep_order: bool,
    /// Go `OuterSchema`: the correlated columns the inner side reads.
    pub outer_schema: Vec<CorrelatedColumn>,
    /// Go `NoDecorrelate`: the apply stayed undecorrelated because of a
    /// `no_decorrelate` hint (read by EXPLAIN EXPLORE).
    pub no_decorrelate: bool,
}

/// Go `BuildPhysicalJoinSchema(joinType, join)`
/// (`base_physical_join.go:190`): the schema a physical join exposes, from
/// its children's — semi joins keep the left schema; the left-outer-semi
/// pair appends the join's own trailing bool column; everything else is the
/// merged pair with the outer side's opposite half made nullable.
///
/// `None` answers a child without a schema, where Go would nil-deref.
#[must_use]
pub fn build_physical_join_schema(
    join_type: LogicalJoinType,
    join: &PhysicalPlan,
) -> Option<Schema> {
    // Go indexes `join.Children()[0]` and `[1]` directly
    // (`base_physical_join.go:191`/`:204`), nil-derefs `leftSchema` in
    // `Clone()` and the outer-join `Len()` reads, and indexes its own
    // trailing column unguarded.
    let left_schema = join.children()[0].schema();
    match join_type {
        LogicalJoinType::Semi | LogicalJoinType::AntiSemi => Some(
            left_schema
                .cloned()
                .expect("physical join schema nil-derefs the left child schema"),
        ),
        LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi => {
            let mut new_schema = left_schema
                .cloned()
                .expect("physical join schema nil-derefs the left child schema");
            let own = join
                .schema()
                .expect("physical join schema needs the join's own schema");
            new_schema.columns.push(
                own.columns
                    .last()
                    .expect("physical join schema indexes its own trailing column")
                    .clone(),
            );
            Some(new_schema)
        }
        LogicalJoinType::Inner
        | LogicalJoinType::LeftOuter
        | LogicalJoinType::RightOuter
        | LogicalJoinType::FullOuter => {
            let mut new_schema =
                tidb_expr::schema::merge_schema(left_schema, join.children()[1].schema())?;
            let total = new_schema.len();
            match join_type {
                LogicalJoinType::LeftOuter => {
                    let left_len = left_schema
                        .as_ref()
                        .expect("physical join schema nil-derefs the left schema for outer joins")
                        .len();
                    tidb_planner_util::null_misc::reset_not_null_flag(
                        &mut new_schema,
                        left_len,
                        total,
                    );
                }
                LogicalJoinType::RightOuter => {
                    let left_len = left_schema
                        .as_ref()
                        .expect("physical join schema nil-derefs the left schema for outer joins")
                        .len();
                    tidb_planner_util::null_misc::reset_not_null_flag(&mut new_schema, 0, left_len);
                }
                LogicalJoinType::FullOuter => {
                    tidb_planner_util::null_misc::reset_not_null_flag(&mut new_schema, 0, total);
                }
                _ => {}
            }
            Some(new_schema)
        }
    }
}

/// Go `tipb.ExchangeType`: the data exchange shape an MPP fragment's
/// sender uses to hand rows to the next tier.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ExchangeType {
    /// Go `ExchangeType_PassThrough`: every row goes to one target task.
    #[default]
    PassThrough,
    /// Go `ExchangeType_Broadcast`: every row goes to every target task.
    Broadcast,
    /// Go `ExchangeType_Hash`: rows are partitioned by [`Self::hash_cols`].
    Hash,
}

/// Go `physicalop.PhysicalExchangeSender`
/// (`pkg/planner/core/operator/physicalop/physical_exchange_sender.go`):
/// the last operator of an MPP fragment, shipping its child's rows to the
/// consumer tier.
#[derive(Clone, Debug, Default)]
pub struct PhysicalExchangeSender {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `ExchangeType`.
    pub exchange_type: ExchangeType,
    /// Go `HashCols`: the hash-exchange keys; empty unless
    /// [`Self::exchange_type`] is [`ExchangeType::Hash`].
    pub hash_cols: Vec<tidb_planner_property::MppPartitionColumn>,
    /// Go `CompressionMode`, which `EnforceExchangerImpl` chooses from the
    /// session (`ChooseMppExchangeCompressionMode`).
    pub compression_mode: tidb_vardef::modes::ExchangeCompressionMode,
    /// Go `TargetTasks`: the tasks this sender sends to, filled by fragment
    /// generation.
    pub target_tasks: Vec<MppTask>,
    /// Go `Tasks`: the mpp tasks of this sender's own fragment.
    pub tasks: Vec<MppTask>,
}

impl PhysicalExchangeSender {
    /// Go `PhysicalExchangeSender.ExplainInfo` (`physical_exchange_sender.go:107`):
    /// `ExchangeType: PassThrough|Broadcast|HashPartition`, a non-NONE
    /// compression mode, the hash columns when the type is hash, and the
    /// fine-grained shuffle stream count. Go's `tasks:` suffix only renders
    /// once dispatch has populated the target list.
    #[must_use]
    pub fn explain_info(&self, ctx: &dyn tidb_exprctx::Columns, ignore_suffix: bool) -> String {
        let mut info = String::from("ExchangeType: ");
        info.push_str(match self.exchange_type {
            ExchangeType::PassThrough => "PassThrough",
            ExchangeType::Broadcast => "Broadcast",
            ExchangeType::Hash => "HashPartition",
        });
        if self.compression_mode != tidb_vardef::modes::ExchangeCompressionMode::NONE {
            info.push_str(", Compression: ");
            info.push_str(self.compression_mode.name());
        }
        if self.exchange_type == ExchangeType::Hash {
            info.push_str(", Hash Cols: ");
            info.push_str(&String::from_utf8_lossy(
                &tidb_planner_property::explain_column_list(ctx, &self.hash_cols),
            ));
        }
        let stream_count = self.base.tiflash_fine_grained_shuffle_stream_count;
        if stream_count > 0 {
            info.push_str(&format!(", stream_count: {stream_count}"));
        }
        let _ = ignore_suffix;
        info
    }
}

/// Go `*kv.MPPTask` as the fragments hold it: a task whose `Meta` is any
/// `kv.MPPTaskMeta` (a store's task, or the coordinator's address).
pub type MppTask = std::sync::Arc<tidb_kv::MppTask<std::sync::Arc<dyn tidb_kv::MppTaskLocation>>>;

/// Go `physicalop.PhysicalExchangeReceiver` (`physical_exchange_receiver.go`):
/// the passive side of an MPP exchange. Its sender is the sole physical child;
/// fragment generation fills its tasks.
#[derive(Clone, Debug, Default)]
pub struct PhysicalExchangeReceiver {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `Tasks`: the tasks of the fragment whose sender feeds this
    /// receiver.
    pub tasks: Vec<MppTask>,
}

impl PhysicalExchangeReceiver {
    /// Go `PhysicalExchangeReceiver.ExplainInfo`.
    #[must_use]
    pub fn explain_info(&self) -> String {
        let count = self.base.tiflash_fine_grained_shuffle_stream_count;
        if count > 0 {
            format!("stream_count: {count}")
        } else {
            String::new()
        }
    }
}

/// Go `physicalop.PhysicalTableReader` (the reader half of
/// `convertToRootTaskImpl`'s table branch, `task_base.go:571`): the
/// TiDB-side operator that reads a pushed-down table plan's results. The
/// cop-side plan hangs off [`Self::table_plan`], NOT the child list —
/// exactly Go's `TablePlan` field, whose tree lives in another execution
/// tier.
#[derive(Clone, Debug, Default)]
pub struct PhysicalTableReader {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `TablePlan`: the pushed-down side.
    pub table_plan: Option<Box<PhysicalPlan>>,
    /// Go `StoreType`, read off the bottom `PhysicalTableScan`.
    pub store_type: tidb_kv::store_type::StoreType,
    /// Go `IsCommonHandle`, read off the scan's table.
    pub is_common_handle: bool,
    /// Go `ReadReqType`.
    pub read_req_type: ReadReqType,
    /// Go `PlanPartInfo`.
    pub plan_part_info: Option<std::sync::Arc<PhysPlanPartInfo>>,
    /// Go `TableScanAndPartitionInfos`: an MPP reader's table scans with
    /// their partition pruning metadata (`collectPartitionInfosFromMPPPlan`).
    pub table_scan_and_partition_infos: Vec<TableScanAndPartitionInfo>,
    /// What the executor derives from this plan alone, shared by every
    /// copy of it (a cached plan's executions compute it once).
    pub exec_memo: SharedExecMemo,
}

/// Go `TableScanAndPartitionInfo`.
#[derive(Clone, Debug)]
pub struct TableScanAndPartitionInfo {
    /// Go `TableScan`.
    pub table_scan: PhysicalTableScan,
    /// Go `PhysPlanPartInfo`.
    pub phys_plan_part_info: Option<std::sync::Arc<PhysPlanPartInfo>>,
}

impl PhysicalTableReader {
    /// Go `TablePlans` (`FlattenListPushDownPlan(p.TablePlan)` in `Init`): the
    /// pushed operators, leaf first -- Go's list holds the tree's own
    /// operators, as this view does.
    #[must_use]
    pub fn table_plans(&self) -> Vec<&PhysicalPlan> {
        self.table_plan
            .as_deref()
            .map(flatten_list_push_down_plan)
            .unwrap_or_default()
    }

    /// Converts one table-side Cop task into Go's root TableReader shape.
    pub fn from_table_scan(
        table_scan: PhysicalTableScan,
    ) -> Result<Self, MissingTableDescriptorError> {
        let is_common_handle = table_scan
            .resolved_is_common_handle()
            .ok_or(MissingTableDescriptorError)?;
        table_scan
            .resolved_explain_id(false)
            .ok_or(MissingTableDescriptorError)?;
        let mut base = BasePhysicalPlan::with_id(
            table_scan.base.base.id(),
            "TableReader",
            table_scan.base.base.query_block_offset(),
        );
        base.base
            .set_stats_shared(table_scan.base.base.stats_shared().cloned());
        base.base.set_schema_shared(table_scan.base.base.schema_shared().cloned());
        let store_type = table_scan.store_type;
        let plan_part_info = table_scan.plan_part_info.clone();
        Ok(Self {
            base,
            table_plan: Some(Box::new(PhysicalPlan::TableScan(crate::PlanBox::new(table_scan)))),
            store_type,
            is_common_handle,
            read_req_type: ReadReqType::Cop,
            plan_part_info,
            table_scan_and_partition_infos: Vec::new(),
            exec_memo: Default::default(),
        })
    }

    /// Returns every table scan in the pushed-down tree, matching Go's
    /// `GetTableScans` over the flattened plan.
    #[must_use]
    pub fn table_scans(&self) -> Vec<&PhysicalTableScan> {
        fn collect<'a>(plan: &'a PhysicalPlan, scans: &mut Vec<&'a PhysicalTableScan>) {
            if let PhysicalPlan::TableScan(scan) = plan {
                scans.push(scan);
            }
            for child in plan.children() {
                collect(child, scans);
            }
        }
        let mut scans = Vec::new();
        if let Some(plan) = self.table_plan.as_deref() {
            collect(plan, &mut scans);
        }
        scans
    }

    /// Returns the sole table scan or Go's cardinality error.
    pub fn table_scan(&self) -> Result<&PhysicalTableScan, TableScanCountError> {
        let scans = self.table_scans();
        if scans.len() == 1 {
            Ok(scans[0])
        } else {
            Err(TableScanCountError::new(scans.len()))
        }
    }

    /// Returns the sole table scan in the pushed-down tree, if present.
    #[must_use]
    pub fn table_scan_plan(&self) -> Option<&PhysicalTableScan> {
        self.table_scan().ok()
    }

    /// Go plan-codec identity.
    #[must_use]
    pub fn plan_type(&self) -> &str {
        self.base.base.tp()
    }

    /// Query-block offset installed by `Init`.
    #[must_use]
    pub const fn query_block_offset(&self) -> i32 {
        self.base.base.query_block_offset()
    }

    /// Go `ReadReqType.Name`.
    #[must_use]
    pub const fn read_req_name(&self) -> &'static str {
        self.read_req_type.name()
    }

    /// Go `IsCommonHandle`.
    #[must_use]
    pub const fn is_common_handle(&self) -> bool {
        self.is_common_handle
    }

    /// The pushed-down root's explain identity.
    #[must_use]
    pub fn table_plan_explain(&self, ignore_suffix: bool) -> Option<String> {
        match self.table_plan.as_deref()? {
            PhysicalPlan::TableScan(scan) => scan.resolved_explain_id(ignore_suffix),
            plan => Some(plan.explain_id(ignore_suffix)),
        }
    }

    /// Go `ExplainInfo` (`physical_table_reader.go:258`): an MPP reader
    /// prefixes the pushed-down explain id with the session's
    /// `ChooseMppVersion()`, `mpp_version`.
    #[must_use]
    pub fn explain_info(&self, ignore_suffix: bool, mpp_version: tidb_kv::MppVersion) -> String {
        let data = format!(
            "data:{}",
            self.table_plan_explain(ignore_suffix).unwrap_or_default()
        );
        if self.read_req_type == ReadReqType::Mpp {
            return format!("MppVersion: {}, {data}", mpp_version.as_i64());
        }
        data
    }

    /// Go `ExplainNormalizedInfo`.
    #[must_use]
    pub const fn explain_normalized_info(&self) -> &'static str {
        ""
    }

    /// Go `OperatorInfo`.
    #[must_use]
    pub fn operator_info(&self, ignore_suffix: bool) -> String {
        format!(
            "data:{}",
            self.table_plan_explain(ignore_suffix).unwrap_or_default()
        )
    }
}

/// Go `physicalop.PhysicalIndexScan`'s planning slice: which index the scan
/// reads and how. The full Go struct carries ranges/columns/histograms; the
/// enum's slice carries what the dispatcher's admission and the reader
/// conversion decide on, like [`PhysicalTableScan`]'s slice.
#[derive(Clone, Debug, Default)]
pub struct PhysicalIndexScan {
    /// Go `UsedStatsInfo`: the statement's used-statistics entry for this
    /// physical table, kept by pointer (a cached plan's copy shares it).
    pub used_stats_info: Option<tidb_stmtctx::used_stats::SharedUsedStatsInfo>,
    /// Output schema before index columns and the handle are added.
    pub data_source_schema: Option<Box<Schema>>,
    /// Go `Table`: the scanned table's metadata.
    pub table: Option<tidb_model::GoShared<tidb_model::TableInfo>>,
    /// Go `Index`: the scanned index's metadata.
    pub index: Option<tidb_model::GoShared<tidb_model::IndexInfo>>,
    /// Go `Columns`: the data source's column infos, and the partition id's
    /// when `AddExtraPhysTblIDColumn` appended it.
    pub columns: Vec<tidb_model::GoShared<tidb_model::ColumnInfo>>,
    /// Go `NeedCommonHandle`: `InitSchema`'s `p.Table.IsCommonHandle`.
    pub need_common_handle: bool,
    /// Go `TblColHists`: the data source's statistics of every table
    /// column, which `GetScanRowSize` prices the scan's rows by.
    pub tbl_col_hists: Option<std::sync::Arc<tidb_planner_property::stats_info::TableColHists>>,
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `PhysicalTableID`: the partition read, or the table.
    pub physical_table_id: i64,
    /// Go `isPartition` (`ds.PartitionDefIdx != nil`): a static-prune
    /// partition read, whose `ToPB` names the partition.
    pub is_partition: bool,
    /// Go `TableAsName`: the query-visible alias, when one was written.
    pub table_as_name: Option<tidb_ast::Name>,
    /// Dynamic partition access selected for the reader above this scan.
    pub dynamic_partition_access: Option<tidb_planner_core_access::DynamicPartitionAccessObject>,
    /// Go's physical index-scan schema used by scan costing: all index
    /// columns plus the encoded handle when it is not already present.
    pub cost_columns: Vec<Column>,
    /// Go `Index.ID`.
    pub index_id: i64,
    /// Go `Index.Name.O`, for explain identity.
    pub index_name: String,
    /// Go `KeepOrder`.
    pub keep_order: bool,
    /// Go `Desc`.
    pub desc: bool,
    /// Go `SkipScan`: asks TiKV to skip repeated leading index-key prefixes.
    pub skip_scan: bool,
    /// Go `SkipScanPrefixColumnCount`: the leading key columns of the
    /// skip-scan prefix.
    pub skip_scan_prefix_column_count: usize,
    /// Go `SkipScanHinted`: an explicit `SKIP_SCAN` hint chose this scan.
    pub skip_scan_hinted: bool,
    /// Go `Ranges` (`ranger.Ranges`); empty reads as the full range.
    pub ranges: tidb_ranger::types::SharedRanges,
    /// Go `GroupByColIdxs`; see [`PhysicalTableScan::group_by_col_idxs`].
    pub group_by_col_idxs: Vec<usize>,
    /// Go `NullsHighColIdxs`: the index columns whose NULL ranges are split
    /// into groups of their own, so that the merge sort returns NULLs last.
    pub nulls_high_col_idxs: Vec<usize>,
    /// Go `GroupedRanges`; see [`PhysicalTableScan::grouped_ranges`].
    pub grouped_ranges: Vec<tidb_ranger::types::Ranges>,
    /// Go `ByItems`: the sort items a keep-order read merge-sorts its range
    /// groups (and, for a local index, its partitions) by.
    pub by_items: Vec<tidb_expression_aggregation::ByItems>,
    /// Go `AccessCondition`: the conditions the ranges were built from,
    /// re-detached on a plan-cache hit (`buildRangeForIndexScan`) and over
    /// each outer row when correlated (`rebuildIndexRanges`).
    pub access_condition: tidb_expr::expression::SharedConditions,
    /// Go `RangeInfo`: an index join's probe scan's ranges, decided by the
    /// outer row (`indexJoinPathRangeInfo`).
    pub range_info: String,
    /// Go `IdxCols`: the index's usable leading columns.
    pub idx_cols: Vec<tidb_expr::column::Column>,
    /// Go `IdxColLens`: each of `idx_cols`' prefix length.
    pub idx_col_lens: Vec<i64>,
    /// Normalized source ranges used by the bounded `checkCoverIndex` bridge.
    /// They represent the same Go `Ranges` as [`Self::ranges`] until that
    /// cardinality adapter consumes the full ranger type.
    pub covering_ranges: Vec<tidb_planner_cardinality::index_range_policy::IndexRangeShape>,
    /// Schema-validated fields consumed by TiKV protobuf lowering.
    pub tikv_pushdown: Option<tidb_planner_core_operator_logicalop::tikv_scan_spec::ValidatedIndexPushdown>,
    /// Go `DBName`.
    pub db_name: tidb_ast::Name,
    /// Go `Prop`.
    pub prop: Option<Box<PhysicalProperty>>,
    /// Go `PkIsHandleCol`: the integer primary key that is the row handle.
    pub pk_is_handle_col: Option<Column>,
    /// Go `isTemporaryTable(is.Table)`.
    pub is_temporary: bool,
}

impl PhysicalIndexScan {
    /// Go `PhysicalIndexScan.InitSchema(idxExprCols, isDoubleRead)`'s
    /// columns: the scan's `IdxCols`, then each remaining index column from
    /// `idx_expr_cols` or, absent there, a fresh column of the table's; a
    /// common handle's columns; else the handle column of `columns` found in
    /// `data_source_schema`; a double read's or global index's
    /// `_tidb_rowid` when no handle was set; a global index's partition id;
    /// and the data source's partition id.
    ///
    /// # Errors
    /// An index column absent from the table, or the allocator's failure.
    #[allow(clippy::too_many_arguments)]
    pub fn init_schema_columns(
        idx_cols: &[Column],
        index: &tidb_model::IndexInfo,
        table: &tidb_model::TableInfo,
        columns: &[tidb_model::GoShared<tidb_model::ColumnInfo>],
        data_source_schema: Option<&Schema>,
        idx_expr_cols: &[Option<Column>],
        is_double_read: bool,
        alloc_plan_column_id: &dyn Fn() -> Result<i64, PlanError>,
    ) -> Result<Vec<Column>, PlanError> {
        // Go master f994e8da277: `IdxCols` may exceed the declared index
        // columns when handle columns were appended (one for an int handle,
        // possibly several for a common handle).
        let mut index_cols: Vec<Column> = Vec::with_capacity(idx_cols.len().max(index.columns.len()) + 1);
        index_cols.extend(idx_cols.iter().cloned());
        for i in idx_cols.len()..index.columns.len() {
            if let Some(Some(column)) = idx_expr_cols.get(i) {
                index_cols.push(column.clone());
            } else {
                // TODO: try to reuse the col generated when building the DataSource.
                let table_column = index
                    .columns
                    .get(i)
                    .and_then(|column| usize::try_from(column.read().offset).ok())
                    .and_then(|offset| table.columns.get(offset))
                    .ok_or_else(|| PlanError::internal("index column is absent from immutable table metadata"))?;
                let table_column = table_column.read();
                let mut column = Column::new(alloc_plan_column_id()?, table_column.field_type.clone());
                column.id = table_column.id;
                index_cols.push(column);
            }
        }
        // `fillIndexPath` may have appended the full common-handle suffix to
        // `IdxCols`, in which case the columns already end with the handle;
        // otherwise the handle segment is appended verbatim, complete even
        // when a handle column repeats a declared index column, because the
        // executor addresses the handle right after the declared columns.
        if table.is_common_handle && idx_cols.len() <= index.columns.len() {
            index_cols.extend(idx_expr_cols.iter().skip(index.columns.len()).flatten().cloned());
        }
        let mut set_handle = index_cols.len() > index.columns.len();
        if !set_handle {
            for col in columns {
                let col = col.read();
                if (col.field_type.has_flag(tidb_datatype::FieldTypeFlags::PRI_KEY) && table.pk_is_handle)
                    || col.id == tidb_model::column::EXTRA_HANDLE_ID
                {
                    let Some(handle_col) =
                        data_source_schema.and_then(|schema| tidb_expr::column::column_by_id(&schema.columns, col.id))
                    else {
                        continue;
                    };
                    index_cols.push(handle_col.clone());
                    set_handle = true;
                    break;
                }
            }
        }
        // If `dataSouceSchema` contains `model.ExtraPhysTblID`, we should add it into `indexScan.schema`
        let extra_phys_tbl_col = data_source_schema.and_then(|schema| {
            schema
                .columns
                .iter()
                .find(|column| column.id == tidb_model::column::EXTRA_PHYS_TBL_ID)
                .cloned()
        });
        let extra_column = |id: i64, name: &str| -> Result<Column, PlanError> {
            let mut column = Column::new(
                alloc_plan_column_id()?,
                tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            );
            column.id = id;
            column.orig_name = tidb_ast::Name::new(name);
            Ok(column)
        };
        if is_double_read || index.global {
            // If it's double read case, the first index must return handle. So we should add extra handle column
            // if there isn't a handle column.
            if !set_handle && !table.is_common_handle {
                index_cols.push(extra_column(tidb_model::column::EXTRA_HANDLE_ID, tidb_model::column::EXTRA_HANDLE_NAME)?);
            }
            // If it's global index, handle and PhysTblID columns has to be added, so that needed pids can be filtered.
            if index.global && extra_phys_tbl_col.is_none() {
                index_cols.push(extra_column(tidb_model::column::EXTRA_PHYS_TBL_ID, tidb_model::column::EXTRA_PHYS_TBL_ID_NAME)?);
            }
        }
        if let Some(column) = extra_phys_tbl_col {
            index_cols.push(column);
        }
        Ok(index_cols)
    }

    /// Go `PhysicalIndexScan.InitSchema(idxExprCols, isDoubleRead)`.
    ///
    /// # Errors
    /// A scan without its table or index, or [`Self::init_schema_columns`]'s.
    pub fn init_schema(
        &mut self,
        idx_expr_cols: &[Option<Column>],
        is_double_read: bool,
        alloc_plan_column_id: &dyn Fn() -> Result<i64, PlanError>,
    ) -> Result<(), PlanError> {
        let table = self.table.as_ref().ok_or_else(|| PlanError::internal("an index scan has no table"))?.read();
        let index = self.index.as_ref().ok_or_else(|| PlanError::internal("an index scan has no index"))?.read();
        self.need_common_handle = table.is_common_handle;
        let columns = Self::init_schema_columns(
            &self.idx_cols,
            &index,
            &table,
            &self.columns,
            self.data_source_schema.as_deref(),
            idx_expr_cols,
            is_double_read,
            alloc_plan_column_id,
        )?;
        drop((table, index));
        self.base.base.set_schema(Some(Schema::new(columns)));
        Ok(())
    }

    /// Go `PhysicalIndexScan.ExplainID`: the operator identity follows the
    /// resolved range shape instead of the generic construction-time type.
    #[must_use]
    pub fn resolved_explain_id(&self, ignore_suffix: bool) -> String {
        let plan_type = if self.is_full_scan() {
            "IndexFullScan"
        } else {
            "IndexRangeScan"
        };
        if ignore_suffix {
            plan_type.to_owned()
        } else {
            format!("{plan_type}_{}", self.base.base.id())
        }
    }

    /// Initializes one wired index scan from the source candidate and
    /// `CountAfterAccess` used by task comparison.
    #[must_use]
    pub fn init(
        plan_id: i32,
        query_block_offset: i32,
        candidate: &tidb_planner_cardinality::live_index_optimizer::LiveIndexCandidate,
        count_after_access: f64,
    ) -> Self {
        let choice = tidb_planner_cardinality::live_index_optimizer::live_index_choice(
            candidate,
            count_after_access,
        );
        let mut base = BasePhysicalPlan::with_id(plan_id, "IndexScan", query_block_offset);
        base.base.set_stats(Some(StatsInfo::new(choice.rows, [])));
        base.plan_cost_init = true;
        base.plan_cost = choice.cost;
        Self {
            base,
            index_id: choice.index_id,
            covering_ranges: candidate.ranges.clone(),
            ..Self::default()
        }
    }

    /// Validates and attaches schema-resolved TiKV fields.
    pub fn try_with_pushdown(
        mut self,
        descriptor: tidb_planner_core_operator_logicalop::tikv_scan_spec::ResolvedIndexDescriptor,
        pushdown: tidb_planner_core_operator_logicalop::tikv_scan_spec::TiKvIndexScanSpec,
    ) -> Result<Self, tidb_planner_core_operator_logicalop::tikv_scan_spec::IndexPushdownMetadataError> {
        self.tikv_pushdown = Some(tidb_planner_core_operator_logicalop::tikv_scan_spec::ValidatedIndexPushdown::new(
            self.index_id,
            descriptor,
            pushdown,
        )?);
        Ok(self)
    }

    /// Returns the row count installed in the physical operator's statistics.
    #[must_use]
    pub fn estimated_rows(&self) -> f64 {
        self.base
            .base
            .stats_info()
            .map_or(0.0, StatsInfo::row_count)
    }

    /// Go `Index.ID`.
    #[must_use]
    pub const fn index_id(&self) -> i64 {
        self.index_id
    }

    /// Returns the task-comparison cost stored on the physical base.
    #[must_use]
    pub const fn cost(&self) -> f64 {
        self.base.plan_cost
    }

    /// Returns normalized range endpoints used by `checkCoverIndex`.
    #[must_use]
    pub fn ranges(&self) -> &[tidb_planner_cardinality::index_range_policy::IndexRangeShape] {
        &self.covering_ranges
    }

    /// Returns the schema-validated TiKV fields, if supplied.
    #[must_use]
    pub const fn pushdown(&self) -> Option<&tidb_planner_core_operator_logicalop::tikv_scan_spec::TiKvIndexScanSpec> {
        match self.tikv_pushdown.as_ref() {
            Some(pushdown) => Some(pushdown.spec()),
            None => None,
        }
    }
}

/// Go `physicalop.PhysicalIndexReader` (`physical_index_reader.go:34`): the
/// TiDB-side operator over a pushed-down index plan, born by
/// `convertToRootTaskImpl`'s index branch (`task_base.go:563`). The
/// pushed-down side hangs off [`Self::index_plan`], not the child list —
/// [`PhysicalTableReader`]'s own shape.
#[derive(Clone, Debug, Default)]
pub struct PhysicalIndexReader {
    /// Go OutputColumns, bound against the pushed index plan.
    pub output_columns: Vec<Column>,
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `IndexPlan`.
    pub index_plan: Option<Box<PhysicalPlan>>,
    /// Go `PlanPartInfo`.
    pub plan_part_info: Option<std::sync::Arc<PhysPlanPartInfo>>,
}

impl PhysicalIndexReader {
    /// Go `IndexPlans` (`FlattenListPushDownPlan(p.indexPlan)` in
    /// `SetChildren`): the pushed operators, leaf first -- Go's list holds
    /// the tree's own operators, as this view does.
    #[must_use]
    pub fn index_plans(&self) -> Vec<&PhysicalPlan> {
        self.index_plan
            .as_deref()
            .map(flatten_list_push_down_plan)
            .unwrap_or_default()
    }
}

/// Go `physicalop.PhysicalIndexLookUpReader`
/// (`physical_indexlookup_reader.go:33`): the double read — the index side
/// finds row ids, the table side reads the rows back — born by
/// `BuildIndexLookUpTask` (`:284`).
#[derive(Clone, Debug, Default)]
pub struct PhysicalIndexLookUpReader {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `IndexPlan`.
    pub index_plan: Option<Box<PhysicalPlan>>,
    /// Go `TablePlan`.
    pub table_plan: Option<Box<PhysicalPlan>>,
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
    /// Go `IndexPlans` and `IndexPlansUnNatureOrders`
    /// (`FlattenTreePushDownPlan(p.IndexPlan)` in `Init`): the index side's
    /// operators in post order -- Go's list holds the tree's own operators,
    /// as this view does -- and the parent of each child whose parent is
    /// not the next entry.
    #[must_use]
    pub fn index_plans(&self) -> (Vec<&PhysicalPlan>, std::collections::BTreeMap<usize, usize>) {
        self.index_plan
            .as_deref()
            .map(flatten_tree_push_down_plan)
            .unwrap_or_default()
    }

    /// Go `TablePlans` (`FlattenListPushDownPlan(p.TablePlan)` in `Init`):
    /// the table side's operators, leaf first.
    #[must_use]
    pub fn table_plans(&self) -> Vec<&PhysicalPlan> {
        self.table_plan
            .as_deref()
            .map(flatten_list_push_down_plan)
            .unwrap_or_default()
    }
}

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

/// Go `setMppOrBatchCopForTableScan`: every table scan below `cur_plan`
/// reads through MPP or a batch request.
pub fn set_mpp_or_batch_cop_for_table_scan(cur_plan: &mut PhysicalPlan) {
    if let PhysicalPlan::TableScan(ts) = cur_plan {
        ts.is_mpp_or_batch_cop = true;
    }
    let mut children = cur_plan.base_mut().take_children();
    for child in &mut children {
        set_mpp_or_batch_cop_for_table_scan(child);
    }
    cur_plan.base_mut().set_children(children);
}

/// Go `FlattenListPushDownPlan`: flatten a unary pushed-down plan leaf first.
/// Go's list holds the tree's own operators, as this one borrows them.
#[must_use]
pub fn flatten_list_push_down_plan(plan: &PhysicalPlan) -> Vec<&PhysicalPlan> {
    let mut plans = Vec::new();
    let mut stack = vec![plan];
    while let Some(current) = stack.pop() {
        plans.push(current);
        for child in current.children().iter().rev() {
            stack.push(child);
        }
    }
    plans.reverse();
    plans
}

/// Go `FlattenTreePushDownPlan`: post-order DFS plus the child-to-parent map
/// required when a multi-child parent's position is not the child's index + 1.
/// Go's list holds the tree's own operators, as this one borrows them.
#[must_use]
pub fn flatten_tree_push_down_plan(
    plan: &PhysicalPlan,
) -> (Vec<&PhysicalPlan>, std::collections::BTreeMap<usize, usize>) {
    fn flatten<'p>(
        plan: &'p PhysicalPlan,
        plans: &mut Vec<&'p PhysicalPlan>,
        un_natural_orders: &mut std::collections::BTreeMap<usize, usize>,
    ) {
        let multiple_children = plan.children().len() > 1;
        let mut child_indices = Vec::with_capacity(plan.children().len());
        for child in plan.children() {
            flatten(child, plans, un_natural_orders);
            if multiple_children {
                child_indices.push(plans.len() - 1);
            }
        }
        plans.push(plan);
        let parent_index = plans.len() - 1;
        for child_index in child_indices {
            if parent_index != child_index + 1 {
                un_natural_orders.insert(child_index, parent_index);
            }
        }
    }

    let mut plans = Vec::new();
    let mut un_natural_orders = std::collections::BTreeMap::new();
    flatten(plan, &mut plans, &mut un_natural_orders);
    (plans, un_natural_orders)
}

/// Go `PointGetPlan.accessCols`: the columns a point read fetches, which its
/// row size counts. Go sizes them as an index row whenever the plan has an
/// `IndexInfo`, a clustered primary key's lookup included.
#[derive(Clone, Debug)]
pub enum PointAccessCols {
    /// A lookup by integer handle.
    Row(std::sync::Arc<Vec<tidb_expr::column::Column>>),
    /// A lookup by unique index or by clustered primary key.
    Index(std::sync::Arc<Vec<tidb_expr::column::Column>>),
}

/// Go `physicalop.PointGetPlan`: one table-handle or unique-index key read.
/// The runtime-specific decoder and lock state stay outside the reusable plan;
/// this node retains the chosen key shape and its execute-time range source.
#[derive(Clone, Debug, Default)]
pub struct PointGetPlan {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// The selected table.
    pub table_id: i64,
    /// Go `PointGetPlan.TblInfo`.
    pub tbl_info: Option<tidb_model::GoShared<tidb_model::TableInfo>>,
    /// Dynamic partition routing; `table_id` remains the logical table ID.
    pub partition: Option<PointGetPartition>,
    /// The selected index, or `None` for a table handle.
    pub index_id: Option<i64>,
    /// Go `PointGetPlan.accessCols`: `None` identifies the statement-level
    /// fast-plan path, while `Some` identifies an optimizer-created point
    /// plan whose lookup contributes network cost.
    pub access_cols: Option<PointAccessCols>,
    /// The single point range represented by this plan.
    pub ranges: tidb_ranger::types::Ranges,
    /// Parameter-dependent range metadata retained for cache rebuilding.
    pub range_rebuild: Option<crate::range_rebuild::PointRangeRebuild>,
    /// Go `PointGetPlan.Lock`: the enclosing UPDATE/DELETE, or a locking
    /// SELECT inside a transaction, locks the row it reads; rendered as the
    /// `lock` operator detail.
    pub lock: bool,
    /// The lock a locking SELECT takes (Go `LockInfo` / `LockWaitTime`),
    /// which the executor applies around this read. `None` for a write's
    /// point plan, whose statement locks its rows itself.
    pub select_lock: Option<(tidb_planner_core_operator_logicalop::SelectLockType, u64)>,
    /// Go `MaskingExprs`: the masking expressions of the output columns, which
    /// the executor evaluates over each row it reads.
    pub masking_exprs: Option<Vec<tidb_expr::expression::Expression>>,
    /// What the executor derives from this plan alone, not from an
    /// execution's parameters (its row decoder), shared by every copy of the
    /// plan: Go keeps the point-get executor with the cached plan
    /// (`PlanCacheStmt.PointGet.Executor`).
    pub exec_memo: SharedExecMemo,
}

/// Go `PointGetPlan.PartitionNames` and its execution-time `PartitionIdx`.
#[derive(Clone, Debug, Default)]
pub struct PointGetPartition {
    /// Explicit PARTITION restrictions, independent of the current key.
    pub names: Vec<String>,
    /// Go `PartitionIdx`, set by `PrunePartitions` at execution: the
    /// readable partition's definition ordinal, `-1` when the bound key has
    /// no match, unset when pruning picks none (a global index, or a named
    /// partition the running DDL hides).
    pub partition_idx: Option<isize>,
}

/// Go `physicalop.BatchPointGetPlan`: a fixed-shape set of point keys.
#[derive(Clone, Debug, Default)]
pub struct BatchPointGetPlan {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// The selected table.
    pub table_id: i64,
    /// The selected index, or `None` for table handles.
    pub index_id: Option<i64>,
    /// Go `BatchPointGetPlan.accessCols`; see [`PointGetPlan::access_cols`].
    pub access_cols: Option<PointAccessCols>,
    /// Go `UnsignedHandle` (`physical_batch_point_get.go`): the table handle
    /// column is unsigned, so `handle:` values print as their uint64 reading
    /// (`strconv.FormatUint`), never the signed reinterpretation.
    pub unsigned_handle: bool,
    /// One range per retained point key.
    pub ranges: tidb_ranger::types::Ranges,
    /// Go `PartitionIdxs`, set by `PrunePartitionsAndValues` at execution:
    /// the partition each retained range reads, as its physical id. Empty
    /// when no key has a partition: the read answers nothing.
    pub partition_ids: Option<Vec<i64>>,
    /// Go `BatchPointGetPlan.PartitionNames`: the PARTITION clause, which a
    /// global index applies to the partition each entry records.
    pub partition_names: Vec<String>,
    /// Parameter-dependent range metadata retained for cache rebuilding.
    pub range_rebuild: Option<crate::range_rebuild::PointRangeRebuild>,
    /// Go `KeepOrder`.
    pub keep_order: bool,
    /// Go `Desc`.
    pub desc: bool,
    /// Go `BatchPointGetPlan.Lock`: a locking SELECT inside a transaction
    /// locks the rows it reads; rendered as the `lock` operator detail.
    pub lock: bool,
    /// See [`PointGetPlan::select_lock`].
    pub select_lock: Option<(tidb_planner_core_operator_logicalop::SelectLockType, u64)>,
    /// Go `MaskingExprs`: the masking expressions of the output columns, which
    /// the executor evaluates over each row it reads.
    pub masking_exprs: Option<Vec<tidb_expr::expression::Expression>>,
    /// [`PointGetPlan::exec_memo`].
    pub exec_memo: SharedExecMemo,
}

/// Go `physicalop.PhysicalIndexMergeReader`. Each partial access path owns a
/// raw pushed-down plan tree; flattening that tree is an executor-protocol
/// concern, not a second physical representation.
#[derive(Clone, Debug, Default)]
pub struct PhysicalIndexMergeReader {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `PartialPlansRaw`.
    pub partial_plans_raw: Vec<PhysicalPlan>,
    /// Go `TablePlan`.
    pub table_plan: Option<Box<PhysicalPlan>>,
    /// Go `IsIntersectionType`.
    pub is_intersection_type: bool,
    /// Go `AccessMVIndex`.
    pub access_mv_index: bool,
    /// Go `PushedLimit`.
    pub pushed_limit: Option<PushedDownLimit>,
    /// Go `ByItems`.
    pub by_items: Vec<tidb_expression_aggregation::ByItems>,
    /// Go `KeepOrder`.
    pub keep_order: bool,
    /// Go `PlanPartInfo`.
    pub plan_part_info: Option<std::sync::Arc<PhysPlanPartInfo>>,
    /// Go `HandleCols`: the table scan's (`Init`), resolved over the
    /// reader's schema when `KeepOrder` (`ResolveIndices`).
    pub handle_cols: Option<tidb_planner_util::handle_cols::HandleCols>,
}

/// Go `ExtractCorColumns` over each access condition: whether one reads a
/// correlated column.
fn have_cor_col(access_condition: &[Expression]) -> bool {
    access_condition
        .iter()
        .any(|cond| !tidb_expr::simple_expr::extract_cor_columns(cond).is_empty())
}

impl PhysicalTableScan {
    /// Go `haveCorCol`.
    #[must_use]
    pub fn have_cor_col(&self) -> bool {
        have_cor_col(&self.access_condition)
    }

    /// Go `IsFullScan`. Go's `RangeInfo` (an index join's inner scan's) is
    /// not carried; the plan-cache check that asks reads index merge
    /// partials, which never have one.
    #[must_use]
    pub fn is_full_scan(&self) -> bool {
        if self.have_cor_col() {
            return false;
        }
        let unsigned_int_handle = self.table.as_ref().is_some_and(|table| {
            let table = table.read();
            table.pk_is_handle
                && table
                    .get_pk_col_info()
                    .is_some_and(|pk_col_info| pk_col_info.read().field_type.has_flag(tidb_datatype::FieldTypeFlags::UNSIGNED))
        });
        self.ranges.iter().all(|ran| ran.is_full_range(unsigned_int_handle))
    }
}

impl PhysicalIndexScan {
    /// Go `PhysicalIndexScan.IsPointGetByUniqueKey`: one non-nullable point
    /// range over every column of a unique index.
    #[must_use]
    pub fn is_point_get_by_unique_key(&self) -> bool {
        self.ranges.len() == 1
            && self.index.as_ref().is_some_and(|index| {
                let index = index.read();
                index.unique && self.ranges[0].low_val.len() == index.columns.len()
            })
            && self.ranges[0].is_point_non_nullable()
    }

    /// Go `haveCorCol`.
    #[must_use]
    pub fn have_cor_col(&self) -> bool {
        have_cor_col(&self.access_condition)
    }

    /// Go `IsFullScan`: every range is full, and none is decided at run time.
    #[must_use]
    pub fn is_full_scan(&self) -> bool {
        if !self.range_info.is_empty() || self.have_cor_col() {
            return false;
        }
        self.ranges.iter().all(|ran| ran.is_full_range(false))
    }
}

impl PhysicalIndexMergeReader {
    /// Go `PartialPlans` (`FlattenListPushDownPlan` of each
    /// `PartialPlansRaw` in `Init`): each partial side's operators, leaf
    /// first -- Go's lists hold the trees' own operators, as these views do.
    #[must_use]
    pub fn partial_plans(&self) -> Vec<Vec<&PhysicalPlan>> {
        self.partial_plans_raw
            .iter()
            .map(flatten_list_push_down_plan)
            .collect()
    }

    /// Go `TablePlans` (`FlattenListPushDownPlan(p.TablePlan)` in `Init`).
    #[must_use]
    pub fn table_plans(&self) -> Vec<&PhysicalPlan> {
        self.table_plan
            .as_deref()
            .map(flatten_list_push_down_plan)
            .unwrap_or_default()
    }

    /// Go `Init`'s `p.TablePlans[0].(*PhysicalTableScan).HandleCols`: the
    /// handle columns of the table plan's scan.
    #[must_use]
    pub fn table_plan_handle_cols(table_plan: Option<&PhysicalPlan>) -> Option<tidb_planner_util::handle_cols::HandleCols> {
        let mut plan = table_plan?;
        loop {
            match plan {
                PhysicalPlan::TableScan(ts) => return ts.handle_cols.clone(),
                _ => plan = plan.children().first()?,
            }
        }
    }
}

/// Go `physicalop.TblColPosInfo` for a single-table DELETE whose read was
/// pruned (`pruneAndBuildColPositionInfoForDelete`): which stored columns the
/// read carries, in table order, and whether the hidden `_tidb_rowid` handle
/// follows them (a table whose handle is neither an integer primary key nor a
/// common handle).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteColPos {
    /// The stored-column offsets the read keeps, in table order.
    pub kept: Vec<usize>,
    /// Whether `_tidb_rowid` follows the kept columns.
    pub extra_handle: bool,
}

impl DeleteColPos {
    /// The width of a pruned read's row.
    #[must_use]
    pub fn width(&self) -> usize {
        self.kept.len() + usize::from(self.extra_handle)
    }
}

/// How `DeleteExec` finds a deleted table's handle in a row of the read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeleteHandle {
    /// An integer handle (a primary key that is the handle, or `_tidb_rowid`):
    /// the position of its column in the row.
    Int(usize),
    /// A clustered common handle: the positions of its columns, in handle
    /// order.
    Common(Vec<usize>),
    /// The hidden `_tidb_rowid` of a table with neither of the above.
    Extra(usize),
}

/// Go `physicalop.TblColPosInfo` of one table a multi-table DELETE removes
/// rows from: where its stored columns and its handle sit in a row of the
/// (pruned) read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteTablePos {
    /// Go `TblID`.
    pub table_id: i64,
    /// The base table's schema.
    pub database: String,
    /// The base table's stored name.
    pub table: String,
    /// The number of stored columns the table has.
    pub stored_width: usize,
    /// `(row position, table column offset)` of each stored column the read
    /// carries; a column the pruning removed is absent.
    pub columns: Vec<(usize, usize)>,
    /// Go `HandleCols`, resolved to row positions.
    pub handle: DeleteHandle,
}

/// Go `physicalop.TblColPosInfo` of one table a multi-table UPDATE writes:
/// where its columns and handle sit in a row of the (pruned) read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpdateTablePos {
    /// Go `TblID`.
    pub table_id: i64,
    /// The base table's schema.
    pub database: String,
    /// The base table's stored name.
    pub table: String,
    /// The name the statement qualifies the source with (the alias, else the
    /// table name), as written.
    pub visible: String,
    /// The number of stored columns the table has.
    pub stored_width: usize,
    /// `(row position, table column offset)` of every stored column; an
    /// updated alias keeps its whole row in the read.
    pub columns: Vec<(usize, usize)>,
    /// Go `HandleCols`, resolved to row positions.
    pub handle: DeleteHandle,
    /// The partitions a `PARTITION (...)` clause on the reference names.
    pub partitions: Vec<String>,
}

/// One assignment of a multi-table UPDATE (Go `expression.Assignment`): the
/// updated table, its column offset (`stored_width` for `_tidb_rowid`), and
/// the index of the value in [`PhysicalDmlRoot::update_expressions`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UpdateAssign {
    /// Index into [`PhysicalDmlRoot::update_tables`].
    pub table: usize,
    /// The table column's offset.
    pub column: usize,
    /// Index into the assignments' expressions.
    pub expr: usize,
}

/// One `ON DUPLICATE KEY UPDATE` assignment (Go `expression.Assignment`).
#[derive(Clone, Debug)]
pub struct OnDuplicateAssign {
    /// The target column's position in the target table.
    pub offset: usize,
    /// The value, over `Schema4OnDuplicate`.
    pub expr: Expression,
    /// Go `Assignment.LazyErr`: a scalar subquery's 1242 raised while the
    /// assignment was built, which only a row meeting a duplicate reports.
    pub lazy_error: Option<tidb_planner_core_base::PlanError>,
}

/// Go `physicalop.Insert`'s VALUES, ON DUPLICATE and generated expressions.
#[derive(Clone, Debug, Default)]
pub struct InsertExpressions {
    /// Go `Insert.Lists`, in insert-column order.
    pub lists: Vec<Vec<Option<Expression>>>,
    /// Go `Insert.OnDuplicate`, over Schema4OnDuplicate.
    pub on_duplicate: Vec<OnDuplicateAssign>,
    /// Go `Insert.GenCols`, in stored-column order.
    pub generated: Vec<Option<Expression>>,
}

/// The cached physical root of an INSERT/UPDATE/DELETE whose source is a
/// SELECT. Go's rebuild visitor descends into `SelectPlan` and otherwise has
/// no DML-local range state to update.
#[derive(Clone, Debug, Default)]
pub struct PhysicalDmlRoot {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go operator identity (`Insert`, `Update`, or `Delete`).
    pub go_operator: String,
    /// The operator's `ExplainInfo` where Go's has one (Go master
    /// `MViewCompleteDeltaApply`); `N/A` otherwise.
    pub explain_info: Option<String>,
    /// The DML source plan, when present.
    pub select_plan: Option<Box<PhysicalPlan>>,
    /// Go master `MViewDeltaMerge.FullUpdateInnerSource`: the MIN / MAX
    /// fallback's lookup child, EXPLAIN's second child after the source.
    pub full_update_inner: Option<Box<PhysicalPlan>>,
    /// Go `Update.OrderedList` expressions whose scalar subqueries inserted
    /// Apply operators into `select_plan`. Non-subquery SET expressions are
    /// evaluated by the ordinary Update executor and remain `None` here.
    pub update_expressions: Vec<Option<Expression>>,
    /// Go FK checks and cascades selected by the DML builder, in EXPLAIN
    /// order. Execution consumes the same resolved policies.
    pub fk_triggers: Vec<FkTriggerNode>,
    /// Go `Delete.TblColPosInfos` of a pruned single-table DELETE.
    pub delete_col_pos: Option<DeleteColPos>,
    /// Go `Delete.TblColPosInfos` of a multi-table DELETE, one per table
    /// named in the statement's target list.
    pub delete_tables: Vec<DeleteTablePos>,
    /// Go `tryUpdatePointPlan`: `update_expressions` is the fast point plan's
    /// ordered list, already cast to the target columns by
    /// `buildOrderedList`.
    pub fast_update_list: bool,
    /// Go `Update.TblColPosInfos` of a multi-table UPDATE, one per updated
    /// alias in the read's order.
    pub update_tables: Vec<UpdateTablePos>,
    /// A multi-table UPDATE's assignments (Go `Update.OrderedList`).
    pub update_assigns: Vec<UpdateAssign>,
    /// What the planner decided about an `INSERT ... SELECT`'s source: the
    /// names of its outputs and how many of them fill the insert.
    pub insert_select: Option<InsertSelectOutput>,
    /// Go `Insert.Lists`/`OnDuplicate`/`GenCols`: the expressions of the
    /// INSERT's build, shared by every execution of a cached plan (prepared
    /// parameters are marker constants read at evaluation, as Go's).
    pub insert_expressions: Option<std::sync::Arc<InsertExpressions>>,
    /// Go `SessionVars.PlanID` once the statement's plan was built: where a
    /// foreign-key cascade's plan, built while the statement runs, continues
    /// the statement's plan ids.
    pub plan_id: i32,
    /// What the executor derives from this plan and its target table, kept
    /// for the plan's next execution (Go's executors read `t.Cols()` in
    /// place; the port's derive owned metadata, which this keeps).
    pub exec_memo: ExecMemo,
}

/// A slot where an executor keeps what it derived from a (cached) plan.
/// Copies of the plan start empty; the executor validates what it finds.
#[derive(Default)]
pub struct ExecMemo(std::sync::Mutex<Option<std::sync::Arc<dyn std::any::Any + Send + Sync>>>);

impl ExecMemo {
    /// The value kept, when it is a `T`.
    #[must_use]
    pub fn get<T: std::any::Any + Send + Sync>(&self) -> Option<std::sync::Arc<T>> {
        let kept = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()?;
        kept.downcast::<T>().ok()
    }

    /// Reads the value kept, when it is a `T`, in place.
    pub fn read<T: std::any::Any + Send + Sync, R>(&self, read: impl FnOnce(&T) -> R) -> Option<R> {
        let kept = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        kept.as_ref()?.downcast_ref::<T>().map(read)
    }

    /// Keeps `value`, replacing what was kept.
    pub fn set<T: std::any::Any + Send + Sync>(&self, value: std::sync::Arc<T>) {
        *self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(value);
    }
}

/// An [`ExecMemo`] every copy of its plan shares, for what an executor
/// derives from the plan alone; the executor still validates what it finds.
#[derive(Clone, Default)]
pub struct SharedExecMemo(pub std::sync::Arc<ExecMemo>);

impl std::ops::Deref for SharedExecMemo {
    type Target = ExecMemo;

    fn deref(&self) -> &ExecMemo {
        &self.0
    }
}

impl std::fmt::Debug for SharedExecMemo {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SharedExecMemo")
    }
}

impl Clone for ExecMemo {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl std::fmt::Debug for ExecMemo {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ExecMemo")
    }
}

/// The operation selected by Go's BuildOn{Insert,Update,Delete}FKTriggers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FkTriggerKind {
    /// A modified child key must exist in the parent.
    ChildCheck,
    /// A withdrawn parent key must have no child references.
    ParentCheck,
    /// A withdrawn parent key changes the referencing rows.
    Cascade {
        /// DELETE rather than UPDATE of the parent.
        on_delete: bool,
        /// SET NULL rather than CASCADE.
        set_null: bool,
    },
}

/// One Go FKCheck or FKCascade policy, retained by both execution and EXPLAIN.
#[derive(Clone, Debug)]
pub struct FkTriggerNode {
    /// The plan id allocated at Init time.
    pub id: i32,
    /// Go operator identity.
    pub operator: &'static str,
    /// Go AccessObject text.
    pub access: String,
    /// Go OperatorInfo text.
    pub info: String,
    /// The check or cascade chosen during planning.
    pub kind: FkTriggerKind,
    /// The declaring schema.
    pub child_database: String,
    /// The declaring table.
    pub child_table: String,
    /// The referenced schema.
    pub parent_database: String,
    /// The referenced table.
    pub parent_table: String,
    /// Declaring columns resolved in the statement schema.
    pub child_offsets: Vec<usize>,
    /// Referenced columns resolved in the statement schema.
    pub parent_offsets: Vec<usize>,
    /// Selected index ID; None denotes the integer clustered record handle.
    pub lookup_index: Option<i64>,
    /// Go `fk.String(db, table)`, the argument of the check's `FailedErr`
    /// (`ErrNoReferencedRow2` / `ErrRowIsReferenced2`).
    pub fk_string: String,
    /// Go `FKCheck.IdxIsPrimaryKey`: the checked key is the record key, an
    /// integer handle (`lookup_index` `None`) or a clustered primary key.
    pub idx_is_primary_key: bool,
    /// Go `FKCheck.IdxIsExclusive`: the constraint covers every column of
    /// the key, so a value names one key rather than a key prefix.
    pub idx_is_exclusive: bool,
    /// Go `FKCascade.CascadePlans`: the cascade statements' plans, filled
    /// while the statement runs, so only `EXPLAIN ANALYZE` shows them.
    pub cascade_plans: Vec<Box<PhysicalPlan>>,
}

/// Go `physicalop.PushedDownLimit`.
#[derive(Clone, Copy, Debug)]
pub struct PushedDownLimit {
    /// Go `Offset`.
    pub offset: u64,
    /// Go `Count`.
    pub count: u64,
}

/// The sort item the front of a by-item list asks for, with the items after
/// it: an `ISNULL(col), col` pair is one item ([`match_is_null_pair`]), a bare
/// column is another, and anything else none.
fn next_sort_item(
    items: &[tidb_expression_aggregation::ByItems],
) -> Option<(tidb_planner_property::SortItem, &[tidb_expression_aggregation::ByItems])> {
    match_is_null_pair(items).or_else(|| {
        let (item, rest) = items.split_first()?;
        Some((tidb_planner_property::SortItem::new(item.expr.as_column()?.clone(), item.desc), rest))
    })
}

/// Go `GetPropByOrderByItems` (`physical_sort.go`): the sort property a
/// by-item list implies — every item must be a bare column ("In order to
/// simplify the problem, we only consider the case that all expression are
/// columns") or the NULL indicator before one, else no property can be
/// derived.
#[must_use]
pub fn get_prop_by_order_by_items(
    items: &[tidb_expression_aggregation::ByItems],
) -> Option<Vec<tidb_planner_property::SortItem>> {
    let mut prop_items = Vec::with_capacity(items.len());
    let mut rest = items;
    while !rest.is_empty() {
        let (item, tail) = next_sort_item(rest)?;
        prop_items.push(item);
        rest = tail;
    }
    Some(prop_items)
}

/// Go `MatchItems` (`physical_sort.go`): whether the required order is a
/// PREFIX of the by-item list. The items are converted as
/// [`get_prop_by_order_by_items`] does, so an `ISNULL(col), col` pair matches a
/// single NULLs-high (or plain) sort item on `col`. Only the prefix the
/// property requires is converted, so later items that are not columns do not
/// prevent a match.
#[must_use]
pub fn match_items(prop: &PhysicalProperty, items: &[tidb_expression_aggregation::ByItems]) -> bool {
    let mut rest = items;
    prop.sort_items.iter().all(|required| {
        let Some((item, tail)) = next_sort_item(rest) else {
            return false;
        };
        rest = tail;
        item.desc == required.desc
            && item.nulls_high == required.nulls_high
            && item.col.unique_id == required.col.unique_id
    })
}

/// Go `matchIsNullPair`: whether the first two items are a NULL indicator of
/// `col` followed by `col`, such as `ISNULL(col), col` or
/// `CASE WHEN col IS NULL THEN 1 ELSE 0 END, col`, the usual ways to write
/// NULLS LAST in MySQL (see [`null_indicator`]). The pair orders exactly like
/// `col` alone, except that NULLs sort high when the indicator puts NULLs in
/// the same place as a NULLs-high order of `col` would.
fn match_is_null_pair(
    items: &[tidb_expression_aggregation::ByItems],
) -> Option<(tidb_planner_property::SortItem, &[tidb_expression_aggregation::ByItems])> {
    let [indicator, value, rest @ ..] = items else {
        return None;
    };
    let (col, high_for_null) = null_indicator(&indicator.expr)?;
    if value.expr.as_column()?.unique_id != col.unique_id {
        return None;
    }
    // NULLs come last iff the indicator gives them the higher key in an ASC
    // item, or the lower key in a DESC item. A NULLs-high order of col puts
    // NULLs last iff col is ASC.
    let nulls_last = high_for_null != indicator.desc;
    let item = tidb_planner_property::SortItem {
        col: col.clone(),
        desc: value.desc,
        nulls_high: nulls_last != value.desc,
    };
    Some((item, rest))
}

/// Go `nullIndicator`: the column of an expression that takes exactly two
/// distinct values, one for the rows where the column is NULL and another for
/// the rest, and whether the value for NULL rows is the higher one in sort
/// order. It accepts:
///   - `ISNULL(col)` and `NOT(ISNULL(col))`, that is `col IS [NOT] NULL`;
///   - `CASE WHEN c THEN x [ELSE y] END` and `IF(c, x, y)`, where `c` is one of
///     the above and `x`, `y` are distinct literals. A missing ELSE is NULL,
///     which sorts lowest.
fn null_indicator(expr: &tidb_expr::expression::Expression) -> Option<(&tidb_expr::column::Column, bool)> {
    if let Some(test) = null_test(expr) {
        // TRUE (1) sorts higher than FALSE (0).
        return Some(test);
    }
    let tidb_expr::expression::Expression::ScalarFunction(function) = expr else {
        return None;
    };
    let ret_type = function.ret_type.as_deref()?;
    let (test, then_value, else_value) = match (function.func_name.lowercase(), function.args.as_slice()) {
        ("case" | "if", [test, then_value, else_value]) => (test, then_value, literal_for_order(else_value, ret_type)?),
        ("case", [test, then_value]) => (test, then_value, tidb_datatype::Datum::Null),
        _ => return None,
    };
    let (col, true_for_null) = null_test(test)?;
    let order = literal_for_order(then_value, ret_type)?.compare(&else_value, ret_type.collation()).ok()?;
    // The NULL rows get the THEN value when the condition is true for them.
    order.is_ne().then_some((col, order.is_gt() == true_for_null))
}

/// Go `nullTest`: the column of `col IS NULL` or `col IS NOT NULL`, and
/// whether the test is true for the rows where it is NULL.
fn null_test(expr: &tidb_expr::expression::Expression) -> Option<(&tidb_expr::column::Column, bool)> {
    let tidb_expr::expression::Expression::ScalarFunction(function) = expr else {
        return None;
    };
    match (function.func_name.lowercase(), function.args.as_slice()) {
        ("isnull", [argument]) => Some((argument.as_column()?, true)),
        ("not", [tidb_expr::expression::Expression::ScalarFunction(inner)]) if inner.func_name.lowercase() == "isnull" => {
            Some((inner.args.first()?.as_column()?, false))
        }
        _ => None,
    }
}

/// Go `literalForOrder`: the value of an expression that is a literal of the
/// same evaluation type as the CASE/IF result, so that comparing the two branch
/// values gives the order the result is sorted in. Parameters of prepared
/// statements are rejected, so a cached plan does not depend on their values.
fn literal_for_order(
    expr: &tidb_expr::expression::Expression,
    ret_type: &tidb_datatype::FieldType,
) -> Option<tidb_datatype::Datum> {
    use tidb_datatype::{Datum, EvalType};
    let tidb_expr::expression::Expression::Constant(constant) = expr else {
        return None;
    };
    if constant.param_marker.is_some() || constant.deferred_expr.is_some() {
        return None;
    }
    if matches!(constant.value, Datum::Null) {
        return Some(Datum::Null);
    }
    let eval_type = ret_type.eval_type();
    if constant.ret_type.as_deref()?.eval_type() != eval_type {
        return None;
    }
    match (eval_type, &constant.value) {
        // Hex and bit literals compare as numbers, ignoring leading zero bytes,
        // but CASE/IF evaluates them as strings that keep those bytes.
        (EvalType::String, Datum::BinaryLiteral(literal) | Datum::Bit(literal)) => {
            Some(Datum::Bytes(literal.as_bytes().to_vec()))
        }
        // A FLOAT result is materialized as float32, which can make distinct
        // float64 literals equal. Rounding preserves order, so comparing the
        // rounded values is conservative.
        (EvalType::Real, Datum::Real(value)) if ret_type.code() == tidb_datatype::FieldTypeCode::Float => {
            Some(Datum::Real(f64::from(*value as f32)))
        }
        (EvalType::Int | EvalType::Decimal | EvalType::String | EvalType::Real, value) => Some(value.clone()),
        _ => None,
    }
}

/// Go `getPhysLimits` (`physical_limit.go:198`): TopN's LIMIT half — when
/// the by-items derive a sort property, one Limit candidate per task type
/// whose CHILD property carries that ORDER and the `Count + Offset` cap, so
/// the keep-order paths serve it and the Limit attach's push-down finishes
/// the job. MPP and the TopN half's own operators are separate slices.
#[must_use]
pub fn get_phys_limits(
    topn: &tidb_planner_core_operator_logicalop::LogicalTopN,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
) -> Vec<PhysicalPlan> {
    let Some(sort_items) = get_prop_by_order_by_items(&topn.by_items) else {
        return Vec::new();
    };
    let all_task_types = [
        TaskType::CopSingleRead,
        TaskType::CopMultiRead,
        TaskType::Root,
    ];
    let mut ret = Vec::with_capacity(all_task_types.len());
    for tp in all_task_types {
        let result_prop = PhysicalProperty {
            task_tp: tp,
            expected_cnt: topn.count.wrapping_add(topn.offset) as f64,
            sort_items: sort_items.clone(),
            cte_producer_status: prop.cte_producer_status,
            no_cop_push_down: prop.no_cop_push_down,
            ..PhysicalProperty::default()
        };
        let mut base = BasePhysicalPlan::new(
            allocator,
            tidb_planner_core_operator_logicalop::LogicalLimit::TYPE,
            topn.base.base.query_block_offset(),
        );
        base.base.set_stats_shared(topn.base.base.stats_shared().cloned());
        base.base.set_schema_shared(topn.base.schema_or_child_schema().cloned());
        base.set_children_req_props(vec![Some(result_prop.clone())]);
        ret.push(PhysicalPlan::Limit(crate::PlanBox::new(PhysicalLimit {
            base,
            partition_by: topn.partition_by.clone(),
            offset: topn.offset,
            count: topn.count,
            prefix_col: None,
            prefix_len: 0,
        })));
    }
    ret
}

/// Go `physicalop.PhysicalTopN` (`physical_topn.go:37`), the planning
/// slice: expression-borne `ByItems`, the K-heap partition order, the
/// offset/count pair, and partial-order prefix-index metadata.
#[derive(Clone, Debug)]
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
    /// Go `SessionVars.AllowProjectionPushDown`, captured when the
    /// candidate is enumerated so Attach2Task can apply the TiKV heavy
    /// function projection gate at the same boundary as Go.
    pub allow_projection_push_down: bool,
    /// Go fix-control 56318, captured with the candidate. Heavy-function
    /// TopN reuse is enabled by default and can be disabled per statement.
    pub heavy_function_optimize: bool,
}

impl Default for PhysicalTopN {
    fn default() -> Self {
        Self {
            base: BasePhysicalPlan::default(),
            by_items: Vec::new(),
            partition_by: Vec::new(),
            offset: 0,
            count: 0,
            prefix_col: None,
            prefix_len: 0,
            allow_projection_push_down: true,
            heavy_function_optimize: true,
        }
    }
}

/// Go `getPhysTopN` (`physical_topn.go:272`), the core loop: one TopN
/// candidate per task type — cop-single, cop-multi, root, Go's fixed order
/// — each child property `{tp, MaxFloat64}` (the TopN itself caps rows, so
/// the child is uncapped). The MPP arm narrows with the tier; the
/// advisory-sort-items and prefix-index partial-order candidates narrow
/// with ranger, each named in `physical_topn.go`.
#[must_use]
pub fn get_phys_top_n(
    topn: &tidb_planner_core_operator_logicalop::LogicalTopN,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    mpp_allowed: bool,
    allow_projection_push_down: bool,
    heavy_function_optimize: bool,
    partial_ordered_index_for_topn: bool,
) -> Vec<PhysicalPlan> {
    let mut all_task_types = vec![
        TaskType::CopSingleRead,
        TaskType::CopMultiRead,
        TaskType::Root,
    ];
    if mpp_allowed {
        all_task_types.push(TaskType::Mpp);
    }
    let advisory_sort_items = matches!(
        topn.base.children().first(),
        Some(tidb_planner_core_operator_logicalop::LogicalPlan::DataSource(_))
    )
    .then(|| {
        topn.by_items
            .iter()
            .map(|item| match &item.expr {
                tidb_expr::expression::Expression::Column(column) => Some(
                    tidb_planner_property::SortItem::new(column.clone(), item.desc),
                ),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()
    })
    .flatten()
    .filter(|items| !items.is_empty());
    let mut ret = Vec::with_capacity(all_task_types.len() + 2);
    if partial_ordered_index_for_topn
        && can_use_partial_order_topn(topn)
        && !topn.by_items.is_empty()
    {
        let sort_items = topn
            .by_items
            .iter()
            .map(|item| match &item.expr {
                tidb_expr::expression::Expression::Column(column) => Some(
                    tidb_planner_property::SortItem::new(column.clone(), item.desc),
                ),
                _ => None,
            })
            .collect::<Option<Vec<_>>>();
        if let Some(sort_items) = sort_items {
            let result_prop = PhysicalProperty {
                task_tp: TaskType::CopMultiRead,
                expected_cnt: f64::MAX,
                cte_producer_status: prop.cte_producer_status,
                no_cop_push_down: prop.no_cop_push_down,
                partial_order_info: Some(tidb_planner_property::PartialOrderInfo { sort_items }),
                ..PhysicalProperty::default()
            };
            let mut base = BasePhysicalPlan::new(
                allocator,
                tidb_planner_core_operator_logicalop::LogicalTopN::TYPE,
                topn.base.base.query_block_offset(),
            );
            base.base.set_stats_shared(topn.base.base.stats_shared().cloned());
            base.base.set_schema_shared(topn.base.schema_or_child_schema().cloned());
            base.set_children_req_props(vec![Some(result_prop)]);
            ret.push(PhysicalPlan::TopN(crate::PlanBox::new(PhysicalTopN {
                base,
                by_items: topn.by_items.clone(),
                partition_by: topn.partition_by.clone(),
                offset: topn.offset,
                count: topn.count,
                prefix_col: None,
                prefix_len: 0,
                allow_projection_push_down,
                heavy_function_optimize,
            })));
        }
    }
    for tp in all_task_types {
        let result_prop = PhysicalProperty {
            task_tp: tp,
            expected_cnt: f64::MAX,
            cte_producer_status: prop.cte_producer_status,
            no_cop_push_down: prop.no_cop_push_down,
            ..PhysicalProperty::default()
        };
        let mut base = BasePhysicalPlan::new(
            allocator,
            tidb_planner_core_operator_logicalop::LogicalTopN::TYPE,
            topn.base.base.query_block_offset(),
        );
        base.base.set_stats_shared(topn.base.base.stats_shared().cloned());
        base.base.set_schema_shared(topn.base.schema_or_child_schema().cloned());
        base.set_children_req_props(vec![Some(result_prop.clone())]);
        ret.push(PhysicalPlan::TopN(crate::PlanBox::new(PhysicalTopN {
            base,
            by_items: topn.by_items.clone(),
            partition_by: topn.partition_by.clone(),
            offset: topn.offset,
            count: topn.count,
            prefix_col: None,
            prefix_len: 0,
            allow_projection_push_down,
            heavy_function_optimize,
        })));
        if tp == TaskType::CopMultiRead {
            if let Some(advisory_sort_items) = &advisory_sort_items {
                let mut advisory_prop = result_prop.clone_essential_fields();
                advisory_prop.advisory_sort_items = advisory_sort_items.clone();
                let mut base = BasePhysicalPlan::new(
                    allocator,
                    tidb_planner_core_operator_logicalop::LogicalTopN::TYPE,
                    topn.base.base.query_block_offset(),
                );
                base.base.set_stats_shared(topn.base.base.stats_shared().cloned());
                base.base.set_schema_shared(topn.base.schema_or_child_schema().cloned());
                base.set_children_req_props(vec![Some(advisory_prop)]);
                ret.push(PhysicalPlan::TopN(crate::PlanBox::new(PhysicalTopN {
                    base,
                    by_items: topn.by_items.clone(),
                    partition_by: topn.partition_by.clone(),
                    offset: topn.offset,
                    count: topn.count,
                    prefix_col: None,
                    prefix_len: 0,
                    allow_projection_push_down,
                    heavy_function_optimize,
                })));
            }
        }
    }
    // If we can generate MPP task and there's vector distance function in the
    // order by column, we try to generate a property for possible vector
    // indexes: one ascending distance over a DataSource with no filters.
    if mpp_allowed && topn.by_items.len() == 1 && !topn.by_items[0].desc {
        if let (Some(vs), Some(tidb_planner_core_operator_logicalop::LogicalPlan::DataSource(ds))) = (
            tidb_planner_property::interpret_vector_search_expr(&topn.by_items[0].expr),
            topn.base.children().first(),
        ) {
            if ds.pushed_down_conds.is_empty() {
                let mut result_prop = PhysicalProperty {
                    task_tp: TaskType::Mpp,
                    expected_cnt: f64::MAX,
                    cte_producer_status: prop.cte_producer_status,
                    ..PhysicalProperty::default()
                };
                result_prop.vector_prop.search_info = Some(Box::new(vs));
                result_prop.vector_prop.top_k = (topn.count + topn.offset) as u32;
                let mut base = BasePhysicalPlan::new(
                    allocator,
                    tidb_planner_core_operator_logicalop::LogicalTopN::TYPE,
                    topn.base.base.query_block_offset(),
                );
                base.base.set_stats_shared(topn.base.base.stats_shared().cloned());
                base.base.set_schema_shared(topn.base.schema_or_child_schema().cloned());
                base.set_children_req_props(vec![Some(result_prop)]);
                ret.push(PhysicalPlan::TopN(crate::PlanBox::new(PhysicalTopN {
                    base,
                    by_items: topn.by_items.clone(),
                    partition_by: topn.partition_by.clone(),
                    offset: topn.offset,
                    count: topn.count,
                    prefix_col: None,
                    prefix_len: 0,
                    allow_projection_push_down,
                    heavy_function_optimize,
                })));
            }
        }
    }
    ret
}

/// Go `canUsePartialOrder4TopN`/`checkPartialOrderPattern`: prefix-index
/// ordering is only admitted through Selection/Projection wrappers directly
/// above one DataSource. The projection itself transforms the partial-order
/// columns when the child property is requested.
fn can_use_partial_order_topn(topn: &tidb_planner_core_operator_logicalop::LogicalTopN) -> bool {
    fn supported(plan: Option<&tidb_planner_core_operator_logicalop::LogicalPlan>) -> bool {
        match plan {
            Some(tidb_planner_core_operator_logicalop::LogicalPlan::DataSource(_)) => true,
            Some(tidb_planner_core_operator_logicalop::LogicalPlan::Selection(selection))
                if selection.base.children().len() == 1 =>
            {
                supported(selection.base.children().first())
            }
            Some(tidb_planner_core_operator_logicalop::LogicalPlan::Projection(projection))
                if projection.base.children().len() == 1 =>
            {
                supported(projection.base.children().first())
            }
            _ => false,
        }
    }
    supported(topn.base.children().first())
}

/// Go `AggMppRunMode` (`base_physical_agg.go:40`).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum AggMppRunMode {
    /// The aggregate is a TiKV/root aggregate, not an MPP-specialized one.
    #[default]
    NoMpp,
    /// One aggregate phase; the child must already have the group partition.
    Mpp1Phase,
    /// Partial aggregation, hash exchange, then final aggregation.
    Mpp2Phase,
    /// Partial aggregation in TiFlash and final aggregation in TiDB.
    MppTiDB,
    /// Scalar aggregation whose final result is gathered to one MPP worker.
    MppScalar,
}

/// Go `physicalop.PhysicalHashAgg` (`physical_hash_agg.go:33`), the
/// aggregate descriptors, grouping expressions, and MPP run contract.
#[derive(Clone, Debug)]
pub struct PhysicalHashAgg {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `AggFuncs`.
    pub agg_funcs: tidb_hack::shared::SharedList<tidb_expression_aggregation::AggFuncDesc>,
    /// Go `GroupByItems`.
    pub group_by_items: tidb_hack::shared::SharedList<tidb_expr::expression::Expression>,
    /// Go `BasePhysicalAgg.MppRunMode`.
    pub mpp_run_mode: AggMppRunMode,
    /// Go `BasePhysicalAgg.MppPartitionCols`.
    pub mpp_partition_cols: Vec<tidb_planner_property::MppPartitionColumn>,
    /// Go `SessionVars.Enable3StageDistinctAgg`, captured on the MPP
    /// candidate before attachment mutates its aggregate descriptors.
    pub enable_3_stage_distinct_agg: bool,
    /// Go `SessionVars.Enable3StageMultiDistinctAgg`.
    pub enable_3_stage_multi_distinct_agg: bool,
    /// Go `PhysicalHashAgg.TiflashPreAggMode`.
    pub tiflash_pre_agg_mode: String,
}

impl Default for PhysicalHashAgg {
    fn default() -> Self {
        Self {
            base: BasePhysicalPlan::default(),
            agg_funcs: Default::default(),
            group_by_items: Default::default(),
            mpp_run_mode: AggMppRunMode::default(),
            mpp_partition_cols: Vec::new(),
            enable_3_stage_distinct_agg: true,
            enable_3_stage_multi_distinct_agg: false,
            // Go leaves the per-plan field empty until MPP attachment assigns
            // the session's pre-aggregation mode to the partial stage.
            tiflash_pre_agg_mode: String::new(),
        }
    }
}

/// Go `admitIndexJoinPropForAgg` (`base_physical_plan.go`, master
/// 9e298833cf8): `admitIndexJoinProp` for an aggregation on the inner side
/// of an index join. The join's other conditions in IndexJoinProp are only
/// used to build runtime ranges (e.g. `a.c2 > t1.c2` on index(c1, c2)). A
/// range on a column that is not a direct GROUP BY column would filter rows
/// below the aggregation and split groups, so such conditions are dropped
/// from the child prop. They are still evaluated by the index join above the
/// aggregation, and equality-only access paths remain available.
fn admit_index_join_prop_for_agg(
    prop: &PhysicalProperty,
    la: &tidb_planner_core_operator_logicalop::LogicalAggregation,
) -> Option<std::sync::Arc<tidb_planner_property::IndexJoinRuntimeProp>> {
    let mut child = prop.index_join_prop.clone()?;
    if child.other_conditions.is_empty() {
        return Some(child);
    }
    let group_by_cols: std::collections::HashSet<i64> = la
        .group_by_items
        .iter()
        .filter_map(|item| match item {
            tidb_expr::expression::Expression::Column(col) => Some(col.unique_id),
            _ => None,
        })
        .collect();
    let schema = la.base.base.schema();
    std::sync::Arc::make_mut(&mut child).other_conditions.retain(|cond| {
        tidb_expr::simple_expr::column_refs(cond).iter().all(|col| {
            // columns from the outer side.
            !schema.is_some_and(|schema| schema.contains(col)) || group_by_cols.contains(&col.unique_id)
        })
    });
    Some(child)
}

/// Go `getHashAggs` (`physical_hash_agg.go:52`), the root/cop loop: a hash
/// aggregate promises no order, so a required sort enumerates nothing; one
/// candidate per task type — cop-single, cop-multi, root — each child
/// property `{tp, MaxFloat64}` and the aggregate's stats scaled to the
/// parent's expected count. `NoCopPushDown` restricts to root when set.
/// The MPP arms (`checkCanPushDownToMPP`, `tryToGetMppHashAggs`) and the
/// MPP hint warnings narrow with the tier; `admitIndexJoinProp` narrows
/// with the runtime property, both named.
#[must_use]
pub fn get_hash_aggs(
    agg: &tidb_planner_core_operator_logicalop::LogicalAggregation,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
) -> Vec<PhysicalPlan> {
    get_hash_aggs_with_mpp(agg, prop, allocator, skew_ratio, false, false)
}

/// MPP-aware form of [`get_hash_aggs`].
#[must_use]
pub fn get_hash_aggs_with_mpp(
    agg: &tidb_planner_core_operator_logicalop::LogicalAggregation,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
    mpp_allowed: bool,
    enable_skew_distinct_agg: bool,
) -> Vec<PhysicalPlan> {
    get_hash_aggs_with_mpp_options(
        agg,
        prop,
        allocator,
        skew_ratio,
        mpp_allowed,
        enable_skew_distinct_agg,
        true,
        false,
        tidb_vardef::defaults::DEF_TIFLASH_PRE_AGG_MODE,
        &Default::default(),
        true,
        None,
    )
}

/// MPP-aware hash aggregation enumeration with the statement switches that
/// Go carries on `SessionVars` into `PhysicalHashAgg`.
#[must_use]
pub fn get_hash_aggs_with_mpp_options(
    agg: &tidb_planner_core_operator_logicalop::LogicalAggregation,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
    mpp_allowed: bool,
    enable_skew_distinct_agg: bool,
    enable_3_stage_distinct_agg: bool,
    enable_3_stage_multi_distinct_agg: bool,
    tiflash_pre_agg_mode: &str,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    tiflash_in_isolation_read: bool,
    session: Option<&dyn enforce::MppWarningSink>,
) -> Vec<PhysicalPlan> {
    if !prop.is_sort_item_empty() {
        return Vec::new();
    }
    let report = enforce::push_down_reporter(session);
    // Go `ShouldCheckTiFlashPushDown`: a TiFlash replica the session may read.
    let can_push_down_to_mpp =
        agg.base.has_tiflash() && tiflash_in_isolation_read && check_agg_can_push_mpp(agg, blacklist, &report);
    if prop.task_tp == TaskType::Mpp && !can_push_down_to_mpp {
        return Vec::new();
    }
    // lift the recursive check of canPushToCop(tiFlash)
    let can_push_mpp = can_push_down_to_mpp && mpp_allowed;
    if !can_push_mpp {
        // Go keeps the message of the last hint.
        let hint = if agg.prefer_agg_type & tidb_hint::PREFER_MPP_2_PHASE_AGG != 0 {
            Some("MPP_2PHASE_AGG")
        } else if agg.prefer_agg_type & tidb_hint::PREFER_MPP_1_PHASE_AGG != 0 {
            Some("MPP_1PHASE_AGG")
        } else {
            None
        };
        if let (Some(hint), Some(session)) = (hint, session) {
            session.set_hint_warning(&format!(
                "The agg can not push down to the MPP side, the {hint}() hint is invalid"
            ));
        }
    }
    let task_types: &[TaskType] = if prop.is_flash_prop() {
        &[TaskType::Mpp]
    } else if prop.no_cop_push_down {
        // Go `admitIndexJoinTypes` (base_physical_plan.go:412): with an
        // index-join runtime prop the Mpp task type is dropped but CSR, CMR
        // and Root are all still enumerated — getHashAggs RUNS for the
        // index-join inner agg (nightly W52 ledger: three ctor burns per
        // prop variant).
        &[TaskType::Root]
    } else {
        &[
            TaskType::CopSingleRead,
            TaskType::CopMultiRead,
            TaskType::Root,
        ]
    };
    let mut hash_aggs = Vec::with_capacity(task_types.len() + 4);
    for &tp in task_types {
        // MPP candidates are built by `get_mpp_hash_aggs` below so the
        // run-mode and TiFlash validity checks stay in one place.
        if tp == TaskType::Mpp {
            continue;
        }
        let child_prop = PhysicalProperty {
            task_tp: tp,
            expected_cnt: f64::MAX,
            cte_producer_status: prop.cte_producer_status,
            no_cop_push_down: prop.no_cop_push_down,
            // mainly to fill indexJoinProp to childProp.
            index_join_prop: admit_index_join_prop_for_agg(prop, agg),
            ..PhysicalProperty::default()
        };
        let stats = agg
            .base
            .base
            .stats_info()
            .map(|stats| stats.scale_by_expect_cnt(prop.expected_cnt, skew_ratio));
        let mut base =
            BasePhysicalPlan::new(allocator, "HashAgg", agg.base.base.query_block_offset());
        base.base.set_stats(stats);
        base.base.set_schema_shared(agg.base.base.schema_shared().cloned());
        base.set_children_req_props(vec![Some(child_prop)]);
        hash_aggs.push(PhysicalPlan::HashAgg(crate::PlanBox::new(PhysicalHashAgg {
            base,
            agg_funcs: agg.agg_funcs.clone(),
            group_by_items: agg.group_by_items.clone(),
            ..PhysicalHashAgg::default()
        })));
    }

    // Go `getHashAggs` admits the TiFlash candidates only when the
    // statement allows MPP, the logical subtree has a TiFlash replica, and
    // every aggregate/group expression is accepted by the TiFlash pushdown
    // contract.  Keep this gate before constructing candidates so a plan
    // cannot become MPP merely because its parent asks for that task type.
    if can_push_mpp && prop.index_join_prop.is_none() {
        hash_aggs.extend(get_mpp_hash_aggs(
            agg,
            prop,
            allocator,
            skew_ratio,
            enable_skew_distinct_agg,
            enable_3_stage_distinct_agg,
            enable_3_stage_multi_distinct_agg,
            tiflash_pre_agg_mode,
        ));
    }
    hash_aggs
}

/// Go `checkCanPushDownToMPP` plus the TiFlash half of
/// `CheckAggCanPushCop`.  The caller has already established the TiFlash
/// replica and MPP session gates.
fn check_agg_can_push_mpp(
    agg: &tidb_planner_core_operator_logicalop::LogicalAggregation,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    report: &dyn Fn(String),
) -> bool {
    crate::final_mode_agg::check_can_push_down_to_mpp(&agg.agg_funcs, &agg.group_by_items, blacklist, report)
}

fn get_mpp_hash_aggs(
    agg: &tidb_planner_core_operator_logicalop::LogicalAggregation,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
    enable_skew_distinct_agg: bool,
    enable_3_stage_distinct_agg: bool,
    enable_3_stage_multi_distinct_agg: bool,
    tiflash_pre_agg_mode: &str,
) -> Vec<PhysicalPlan> {
    let has_final_agg = agg
        .agg_funcs
        .first()
        .is_some_and(|function| function.mode == tidb_expression_aggregation::AggFunctionMode::Final);
    let contains_max_min_count = final_mode_agg::contains_max_min_count_agg(&agg.agg_funcs);
    let stats = agg
        .base
        .base
        .stats_info()
        .map(|stats| stats.scale_by_expect_cnt(prop.expected_cnt, skew_ratio));
    let mut result = Vec::new();
    let build = |child_prop: PhysicalProperty,
                 mode: AggMppRunMode,
                 partition_cols: Vec<MppPartitionColumn>| {
        let mut base =
            BasePhysicalPlan::new(allocator, "HashAgg", agg.base.base.query_block_offset());
        base.base.set_stats(stats.clone());
        base.base.set_schema_shared(agg.base.base.schema_shared().cloned());
        base.set_children_req_props(vec![Some(child_prop)]);
        let mut agg_funcs = agg.agg_funcs.clone();
        if mode == AggMppRunMode::Mpp1Phase {
            adjust_final_count_for_mpp(&mut agg_funcs);
        }
        PhysicalPlan::HashAgg(crate::PlanBox::new(PhysicalHashAgg {
            base,
            agg_funcs,
            group_by_items: agg.group_by_items.clone(),
            mpp_run_mode: mode,
            mpp_partition_cols: partition_cols,
            enable_3_stage_distinct_agg,
            enable_3_stage_multi_distinct_agg,
            tiflash_pre_agg_mode: tiflash_pre_agg_mode.to_owned(),
        }))
    };

    // Go checks `validMppAgg` on the aggregates that run whole in TiFlash
    // (1-phase and 2-phase) only; the `MppTiDB` and `MppScalar` candidates
    // are appended as they are.
    let mut push_candidate =
        |child_prop: PhysicalProperty,
         mode: AggMppRunMode,
         partition_cols: Vec<MppPartitionColumn>| {
            let candidate = build(child_prop, mode, partition_cols);
            let valid = match (&candidate, mode) {
                (
                    PhysicalPlan::HashAgg(agg),
                    AggMppRunMode::Mpp1Phase | AggMppRunMode::Mpp2Phase,
                ) => valid_mpp_agg(&agg.agg_funcs),
                _ => true,
            };
            if valid {
                result.push(candidate);
            }
        };

    let potential = agg.get_potential_partition_keys();
    let partition_cols = match prop.mpp_partition_tp {
        MppPartitionType::Any => potential.clone(),
        MppPartitionType::Hash => {
            let Some(matches) = prop.is_subset_of(&potential) else {
                return Vec::new();
            };
            choose_partition_keys(&potential, &matches)
        }
        MppPartitionType::Broadcast
        | MppPartitionType::SinglePartition
        | MppPartitionType::Unknown(_) => return Vec::new(),
    };
    if !agg.group_by_items.is_empty() {
        // Go's one-phase candidate requires a non-empty group partition.  A
        // required hash property is carried to the child so the generic
        // enforcer can add an exchange when the scan does not provide it.
        if !partition_cols.is_empty() && !enable_skew_distinct_agg {
            let child_prop = PhysicalProperty {
                task_tp: TaskType::Mpp,
                expected_cnt: f64::MAX,
                mpp_partition_tp: MppPartitionType::Hash,
                mpp_partition_cols: partition_cols.clone(),
                can_add_enforcer: true,
                cte_producer_status: prop.cte_producer_status,
                no_cop_push_down: prop.no_cop_push_down,
                ..PhysicalProperty::default()
            };
            push_candidate(child_prop, AggMppRunMode::Mpp1Phase, Vec::new());
        }
        // "Final agg and max_count/min_count can't be split into multi-stage
        // aggregate, so exit early."
        if has_final_agg || contains_max_min_count {
            return result;
        }

        // Two-phase MPP aggregation leaves the child layout unconstrained;
        // attachment inserts the hash exchange between partial and final.
        let child_prop = PhysicalProperty {
            task_tp: TaskType::Mpp,
            expected_cnt: f64::MAX,
            cte_producer_status: prop.cte_producer_status,
            no_cop_push_down: prop.no_cop_push_down,
            ..PhysicalProperty::default()
        };
        push_candidate(child_prop.clone(), AggMppRunMode::Mpp2Phase, partition_cols);
        if prop.task_tp == TaskType::Root {
            push_candidate(child_prop, AggMppRunMode::MppTiDB, Vec::new());
        }
    } else if !has_final_agg {
        let child_prop = PhysicalProperty {
            task_tp: TaskType::Mpp,
            expected_cnt: f64::MAX,
            cte_producer_status: prop.cte_producer_status,
            no_cop_push_down: prop.no_cop_push_down,
            ..PhysicalProperty::default()
        };
        let mode = if agg.has_distinct() || agg.has_order_by() || contains_max_min_count {
            AggMppRunMode::MppScalar
        } else {
            AggMppRunMode::MppTiDB
        };
        push_candidate(child_prop, mode, Vec::new());
    }

    let preferred_mode = if agg.prefer_agg_type & tidb_hint::PREFER_MPP_1_PHASE_AGG != 0 {
        Some(AggMppRunMode::Mpp1Phase)
    } else if agg.prefer_agg_type & tidb_hint::PREFER_MPP_2_PHASE_AGG != 0 {
        Some(AggMppRunMode::Mpp2Phase)
    } else {
        None
    };
    if let Some(preferred_mode) = preferred_mode {
        result.retain(|plan| matches!(plan, PhysicalPlan::HashAgg(agg) if agg.mpp_run_mode == preferred_mode));
    }
    result
}

/// Go `finalAggAdjust` (`physical_hash_agg.go:133`): MPP one-phase final
/// COUNT descriptors are represented as SUM because TiFlash's final mode
/// consumes the partial count contract.
fn adjust_final_count_for_mpp(agg_funcs: &mut [tidb_expression_aggregation::AggFuncDesc]) {
    for function in agg_funcs {
        if function.mode == tidb_expression_aggregation::AggFunctionMode::Final
            && function.name() == tidb_expression_aggregation::names::COUNT
        {
            let return_type = function.base.ret_type.clone();
            function.base.name = tidb_expression_aggregation::names::SUM.into();
            function.has_distinct = false;
            function.order_by_items.clear();
            function.base.type_infer_4_final_count(&return_type);
        }
    }
}

/// Go `validMppAgg` (`physical_hash_agg.go:157`): TiFlash requires all
/// aggregate descriptors in one physical operator to use either final/complete
/// mode or a non-final mode, never a mixture.
fn valid_mpp_agg(agg_funcs: &[tidb_expression_aggregation::AggFuncDesc]) -> bool {
    let Some(first) = agg_funcs.first() else {
        return false;
    };
    let first_is_final = matches!(
        first.mode,
        tidb_expression_aggregation::AggFunctionMode::Final
            | tidb_expression_aggregation::AggFunctionMode::Complete
    );
    agg_funcs.iter().skip(1).all(|function| {
        matches!(
            function.mode,
            tidb_expression_aggregation::AggFunctionMode::Final
                | tidb_expression_aggregation::AggFunctionMode::Complete
        ) == first_is_final
    })
}

/// Go `physicalop.PhysicalStreamAgg` (planning slice): the order-riding
/// aggregate.
#[derive(Clone, Debug, Default)]
pub struct PhysicalStreamAgg {
    /// The shared physical base.
    pub base: BasePhysicalPlan,
    /// Go `AggFuncs`.
    pub agg_funcs: tidb_hack::shared::SharedList<tidb_expression_aggregation::AggFuncDesc>,
    /// Go `GroupByItems`.
    pub group_by_items: tidb_hack::shared::SharedList<tidb_expr::expression::Expression>,
}

/// Go `getStreamAggs` (`physical_stream_agg.go:89`): stream aggregates ride
/// a child order that COVERS the group-by columns. Go's gates, in order: an
/// MPP (flash) property refuses; a mixed-direction property refuses; a
/// Final-mode aggregate refuses; a group-by that is not all bare columns
/// refuses ("group by a + b is not interested in any order"); then one
/// candidate per possible child order that the required property prefixes,
/// per task type — cop-single and root (a double read cannot promise the
/// order, Go's own comment).
///
/// Narrowings by name: `admitIndexJoinProp`/`Types`, the
/// distinct push-down gate (`AllowDistinctAggPushDown` defaults OFF, so a
/// distinct aggregate is root-only), and the `STREAM_AGG`-hint enforced
/// candidates (`getEnforcedStreamAggs`).
#[must_use]
pub fn get_stream_aggs(
    agg: &tidb_planner_core_operator_logicalop::LogicalAggregation,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
    prefer_agg_type: u32,
    allow_distinct_agg_push_down: bool,
    skip_scan_session: &dyn Fn() -> bool,
) -> Option<Vec<PhysicalPlan>> {
    // TODO: support CopTiFlash task type in stream agg
    if prop.is_flash_prop() {
        return None;
    }
    let (all, desc) = prop.all_same_order();
    if !all {
        return None;
    }
    if agg
        .agg_funcs
        .iter()
        .any(|func| func.mode == tidb_expression_aggregation::AggFunctionMode::Final)
    {
        return None;
    }
    let group_by_cols = agg.get_group_by_cols();
    // Go's column pruning removes constant group-by items WITHOUT a
    // placeholder, so a group-less aggregate reaches this check with
    // GroupByItems empty and enumerates StreamAgg (`count(1)` over a table
    // scan plans StreamAgg, not HashAgg -- TPC-DS q41). The port keeps a
    // `Constant(1)` placeholder; treating it as the group-less shape keeps
    // the source check's meaning (the single-column group-bys still need
    // one ordering column per item).
    let group_less = group_by_cols.is_empty()
        && agg
            .group_by_items
            .iter()
            .all(|item| matches!(item, tidb_expr::expression::Expression::Constant(_)));
    if !group_less && group_by_cols.len() != agg.group_by_items.len() {
        return None;
    }
    let row_count = agg
        .base
        .base
        .stats_info()
        .map_or(1.0, |stats| stats.row_count());
    let expected = if row_count > 0.0 {
        (prop.expected_cnt * agg.input_count / row_count).max(prop.expected_cnt)
    } else {
        prop.expected_cnt
    };
    // Go (5d9691285f3): `!DisableSkipScan && HasOnlyFullGroupBy() &&
    // GetEnableSkipScan()`, the switch read last because the getter records it
    // as relevant to the plan.
    let mut enable_skip_scan =
        !group_by_cols.is_empty() && prop.index_join_prop.is_none() && skip_scan_session();
    let (mut skip_target, mut skip_desc) = (None, false);
    if enable_skip_scan {
        (skip_target, skip_desc, enable_skip_scan) =
            get_skip_scan_agg_requirement(&agg.agg_funcs, &group_by_cols, desc);
    }
    let mut stream_aggs = Vec::new();
    let mut skip_scan_aggs = Vec::new();
    for possible in &agg.possible_properties.orders {
        if possible.len() < group_by_cols.len() {
            continue;
        }
        let group_order = &possible[..group_by_cols.len()];
        let child_sort: Vec<tidb_planner_property::SortItem> = group_order
            .iter()
            .map(|col| tidb_planner_property::SortItem::new(col.clone(), desc))
            .collect();
        let child_prop_probe = PhysicalProperty {
            sort_items: child_sort.clone(),
            ..PhysicalProperty::default()
        };
        if !prop.is_prefix(&child_prop_probe) {
            continue;
        }
        // aggregation has a special case that it can be pushed down to TiKV which is indicated by the prop.NoCopPushDown
        let task_types: &[TaskType] = if prop.no_cop_push_down {
            &[TaskType::Root]
        } else {
            &[TaskType::CopSingleRead, TaskType::Root]
        };
        if agg.has_distinct() && allow_distinct_agg_push_down && !agg.distinct_args_meets_property() {
            // if distinct agg push down is allowed, while the distinct args doesn't meet the required property, continue
            // to next possible property check.
            continue;
        }
        for &tp in task_types {
            let child_prop = PhysicalProperty {
                task_tp: tp,
                expected_cnt: expected,
                sort_items: child_sort.clone(),
                no_cop_push_down: prop.no_cop_push_down,
                index_join_prop: admit_index_join_prop_for_agg(prop, agg),
                ..PhysicalProperty::default()
            };
            let make_stream_agg = |child: PhysicalProperty| {
                let stats = agg
                    .base
                    .base
                    .stats_info()
                    .map(|stats| stats.scale_by_expect_cnt(prop.expected_cnt, skew_ratio));
                let mut base =
                    BasePhysicalPlan::new(allocator, "StreamAgg", agg.base.base.query_block_offset());
                base.base.set_stats(stats);
                base.base.set_schema_shared(agg.base.base.schema_shared().cloned());
                base.set_children_req_props(vec![Some(child)]);
                PhysicalPlan::StreamAgg(crate::PlanBox::new(PhysicalStreamAgg {
                    base,
                    agg_funcs: agg.agg_funcs.clone(),
                    group_by_items: agg.group_by_items.clone(),
                }))
            };
            // Go 5d9691285f3: a second candidate asks its child for a skip
            // scan over the grouping key, in the direction the aggregates need.
            let skip_req = enable_skip_scan.then(|| {
                let mut req = child_prop.clone();
                req.sort_items = group_order
                    .iter()
                    .map(|col| tidb_planner_property::SortItem::new(col.clone(), skip_desc))
                    .collect();
                req
            });
            stream_aggs.push(make_stream_agg(child_prop));
            if let Some(mut req) = skip_req {
                if prop.is_prefix(&req) {
                    req.skip_scan_info =
                        Some(Box::new(tidb_planner_property::SkipScanInfo { target_col: skip_target.clone() }));
                    skip_scan_aggs.push(make_stream_agg(req));
                }
            }
        }
    }
    // Keep ordinary scans first when the costs tie.
    stream_aggs.append(&mut skip_scan_aggs);
    // Go appends `getEnforcedStreamAggs` when STREAM_AGG is present. The
    // child's `CanAddEnforcer` is the essential difference: findBestTask may
    // install the group-key Sort below the StreamAgg when no access path
    // delivers that order naturally.
    if prefer_agg_type & tidb_hint::PREFER_STREAM_AGG != 0
        && prop.index_join_prop.is_none()
    {
        let child_sort = group_by_cols
            .iter()
            .map(|column| tidb_planner_property::SortItem::new(column.clone(), desc))
            .collect::<Vec<_>>();
        let child_prop_probe = PhysicalProperty {
            sort_items: child_sort.clone(),
            ..PhysicalProperty::default()
        };
        if prop.is_prefix(&child_prop_probe) {
            for tp in [
                TaskType::CopSingleRead,
                TaskType::CopMultiRead,
                TaskType::Root,
            ] {
                let child_prop = PhysicalProperty {
                    task_tp: tp,
                    expected_cnt: expected,
                    sort_items: child_sort.clone(),
                    can_add_enforcer: true,
                    no_cop_push_down: prop.no_cop_push_down,
                    index_join_prop: admit_index_join_prop_for_agg(prop, agg),
                    ..PhysicalProperty::default()
                };
                let stats = agg
                    .base
                    .base
                    .stats_info()
                    .map(|stats| stats.scale_by_expect_cnt(prop.expected_cnt, skew_ratio));
                let mut base = BasePhysicalPlan::new(
                    allocator,
                    "StreamAgg",
                    agg.base.base.query_block_offset(),
                );
                base.base.set_stats(stats);
                base.base.set_schema_shared(agg.base.base.schema_shared().cloned());
                base.set_children_req_props(vec![Some(child_prop)]);
                stream_aggs.push(PhysicalPlan::StreamAgg(crate::PlanBox::new(PhysicalStreamAgg {
                    base,
                    agg_funcs: agg.agg_funcs.clone(),
                    group_by_items: agg.group_by_items.clone(),
                })));
            }
        }
    }
    Some(stream_aggs)
}

/// Go `getSkipScanAggRequirement` (5d9691285f3): whether the aggregates can
/// read one representative row per grouping prefix, and if so the target
/// column after the prefix and the scan direction.
///
/// 1. Only MIN, MAX and FIRST_ROW, without DISTINCT or an aggregate ORDER BY.
/// 2. Each over one non-virtual column.
/// 3. All arguments outside GROUP BY refer to the same target column.
/// 4. MIN and MAX on the target cannot be combined.
/// 5. MIN and MAX on the target cannot use ENUM, SET or TIMESTAMP.
/// 6. The scan matcher checks the grouping columns form a full-length
///    leftmost key prefix.
///
/// With an index on `(a, b)`, `SELECT a, MIN(b) FROM t GROUP BY a` groups on
/// `a`, targets `b` and needs an ascending scan. Aggregates on grouping
/// columns take any representative row: `SELECT a, MIN(a) FROM t GROUP BY a`
/// has no target and keeps `desc`.
#[must_use]
pub fn get_skip_scan_agg_requirement(
    aggs: &[tidb_expression_aggregation::AggFuncDesc],
    group_by: &[tidb_expr::column::Column],
    mut desc: bool,
) -> (Option<tidb_expr::column::Column>, bool, bool) {
    use tidb_planner_core_operator_logicalop::aggregation::{AGG_FUNC_FIRST_ROW, AGG_FUNC_MAX, AGG_FUNC_MIN};
    let mut target: Option<tidb_expr::column::Column> = None;
    let (mut has_min, mut has_max) = (false, false);
    for agg in aggs {
        let name = agg.base.name.as_str();
        if name != AGG_FUNC_MIN && name != AGG_FUNC_MAX && name != AGG_FUNC_FIRST_ROW {
            return (None, false, false);
        }
        if agg.has_distinct || !agg.order_by_items.is_empty() || agg.base.args.len() != 1 {
            return (None, false, false);
        }
        let Some(col) = agg.base.args[0].as_column() else {
            return (None, false, false);
        };
        if col.virtual_expr.is_some() {
            return (None, false, false);
        }
        if group_by.iter().any(|group| group.unique_id == col.unique_id) {
            // Aggregates on grouping keys can use any representative row.
            continue;
        }
        if target.as_ref().is_some_and(|target| target.unique_id != col.unique_id) {
            return (None, false, false);
        }
        target = Some(col.clone());
        if name != AGG_FUNC_FIRST_ROW {
            // ENUM and SET extrema use name order; TIMESTAMP extrema can
            // compare local times whose order differs from the UTC index
            // order at DST transitions.
            if col.ret_type.as_deref().is_some_and(|tp| {
                matches!(
                    tp.code(),
                    tidb_datatype::FieldTypeCode::Enum
                        | tidb_datatype::FieldTypeCode::Set
                        | tidb_datatype::FieldTypeCode::Timestamp
                )
            }) {
                return (None, false, false);
            }
            has_min |= name == AGG_FUNC_MIN;
            has_max |= name == AGG_FUNC_MAX;
        }
    }
    if has_min && has_max {
        return (None, false, false);
    }
    if has_min || has_max {
        desc = has_max;
    }
    (target, desc, true)
}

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
    pub frame: Option<tidb_planner_core_operator_logicalop::window::WindowFrame>,
    /// Go `StoreTp`: TiFlash for the window an MPP task runs.
    pub store_tp: tidb_kv::store_type::StoreType,
}

/// Go `WindowFuncDesc.CanPushDownToTiFlash` (`window_func.go:145`).
fn window_func_can_push_down_to_tiflash(
    desc: &tidb_expression_aggregation::WindowFuncDesc,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    report: &dyn Fn(String),
) -> bool {
    tidb_expr::infer_pushdown::can_exprs_push_down_reporting(
        &desc.base.args,
        tidb_kv::store_type::StoreType::TiFlash,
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
    window: &tidb_planner_core_operator_logicalop::LogicalWindow,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    warnings: Option<&dyn enforce::MppWarningSink>,
) -> Vec<PhysicalPlan> {
    use tidb_planner_property::MppPartitionType;
    let raise = |message: &str| {
        if let Some(sink) = warnings {
            sink.raise_mpp_warning(message);
        }
    };
    let report = enforce::push_down_reporter(warnings);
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
            tidb_kv::store_type::StoreType::TiFlash,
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
        .filter(|frame| frame.frame_type == tidb_planner_core_operator_logicalop::window::FrameType::Ranges)
    {
        let bounds = [frame.start.as_ref(), frame.end.as_ref()];
        let expr_ctx = enforce::get_expr_ctx(warnings);
        let zone = expr_ctx.time_zone();
        let pc = tidb_expr::expr_to_pb::PbConverter::new(expr_ctx, false, &zone);
        for bound in bounds.into_iter().flatten() {
            if let Err(expr) = tidb_expr::expr_to_pb::expressions_to_pb_list(&pc, &bound.calc_funcs) {
                let text = tidb_expr::explain::physical_expression_text_with_columns(
                    expr_ctx,
                    expr,
                    &[],
                    tidb_expr::explain::ExpressionTextStyle::StringWithCtx(tidb_expr::explain::RedactionMode::Disabled),
                )
                .unwrap_or_default();
                raise(&format!(
                    "MPP mode may be blocked because window function frame can't be pushed down, because [planner:1815]expression {text} cannot be pushed down"
                ));
                return Vec::new();
            }
            if !tidb_expr::infer_pushdown::can_exprs_push_down_reporting(
                &bound.calc_funcs,
                tidb_kv::store_type::StoreType::TiFlash,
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
            .map(|item| tidb_planner_property::MppPartitionColumn {
                col: item.col.clone(),
                collate_id: item
                    .col
                    .get_static_type()
                    .map_or(-1, |field_type| {
                        tidb_planner_property::get_collate_id_by_name_for_partition(field_type.collation_name())
                    }),
            })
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
    vec![physical_window(
        window,
        prop,
        allocator,
        skew_ratio,
        child_prop,
        tidb_kv::store_type::StoreType::TiFlash,
    )]
}

fn physical_window(
    window: &tidb_planner_core_operator_logicalop::LogicalWindow,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
    child_prop: PhysicalProperty,
    store_tp: tidb_kv::store_type::StoreType,
) -> PhysicalPlan {
    let stats = window
        .base
        .base
        .stats_info()
        .map(|stats| stats.scale_by_expect_cnt(prop.expected_cnt, skew_ratio));
    let mut base = BasePhysicalPlan::new(
        allocator,
        tidb_planner_core_operator_logicalop::LogicalWindow::TYPE,
        window.base.base.query_block_offset(),
    );
    base.base.set_stats(stats);
    base.base.set_schema_shared(window.base.base.schema_shared().cloned());
    base.set_children_req_props(vec![Some(child_prop)]);
    PhysicalPlan::Window(crate::PlanBox::new(PhysicalWindow {
        base,
        window_func_descs: window.window_func_descs.clone(),
        partition_by: window.partition_by.clone(),
        order_by: window.order_by.clone(),
        frame: window.frame.clone(),
        store_tp,
    }))
}

/// Go `physicalop.ExhaustPhysicalPlans4LogicalWindow`
/// (`physical_window.go:448`): the MPP windows when MPP may be used, then
/// -- unless the parent needs an MPP task -- the TiDB-side window, which
/// rides the `PartitionBy ++ OrderBy` child order and refuses when the
/// required property is not a prefix of it.
#[must_use]
pub fn exhaust_physical_plans_4_logical_window(
    window: &tidb_planner_core_operator_logicalop::LogicalWindow,
    prop: &PhysicalProperty,
    allocator: &PlanIdAllocator,
    skew_ratio: f64,
    mpp_allowed: bool,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    warnings: Option<&dyn enforce::MppWarningSink>,
) -> Vec<PhysicalPlan> {
    let mut windows = Vec::new();
    if mpp_allowed && window.base.has_tiflash() {
        windows.extend(try_to_get_mpp_windows(window, prop, allocator, skew_ratio, blacklist, warnings));
    }
    // A parent that needs an MPP task takes no TiDB window.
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
        return windows;
    }
    windows.push(physical_window(
        window,
        prop,
        allocator,
        skew_ratio,
        child_prop,
        tidb_kv::store_type::StoreType::TiKv,
    ));
    windows
}

/// Which index-join operator an enumeration candidate builds (Go's
/// `constructIndexJoin` / `constructIndexHashJoin`), the `indexJoinType` the
/// cost model reads. Go's planner never builds a `PhysicalIndexMergeJoin`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IndexJoinKind {
    /// `IndexJoin`: the hash table is built over ALL probe rows.
    IndexJoin,
    /// `IndexHashJoin`: the hash table is built over the build side.
    IndexHashJoin,
}

/// Go `PhysicalIndexHashJoin` (`physical_index_hash_join.go`): an index join
/// whose executor hashes each inner batch, optionally keeping the outer
/// order.
#[derive(Clone, Debug, Default)]
pub struct PhysicalIndexHashJoin {
    /// Go's embedded `PhysicalIndexJoin`.
    pub physical_index_join: PhysicalIndexJoin,
    /// Go `KeepOuterOrder`.
    pub keep_outer_order: bool,
}

/// What the planner knows of an `INSERT ... SELECT`'s source once it is
/// built: the names of the (possibly extended) SELECT's outputs, and how many
/// of them fill the insert.
#[derive(Clone, Debug, Default)]
pub struct InsertSelectOutput {
    /// Go `selectPlan.OutputNames()`.
    pub names: Vec<tidb_datatype::FieldName>,
    /// Go `actualColLen`: the SELECT's own width when it was extended for the
    /// assignments; `None` when it was not.
    pub actual_col_len: Option<usize>,
}

/// Go `base.PhysicalPlan`: a tree of physical operators.
#[derive(Clone, Debug)]
pub enum PhysicalPlan {
    /// Go `physicalop.PhysicalShuffle`.
    Shuffle(PlanBox<PhysicalShuffle>),
    /// Go `physicalop.PhysicalShuffleReceiverStub`.
    ShuffleReceiver(PlanBox<PhysicalShuffleReceiverStub>),
    /// Grouping-level projections for ROLLUP.
    Expand(PlanBox<expand::PhysicalExpand>),
    /// Go `physicalop.PhysicalSelection`.
    Selection(PlanBox<PhysicalSelection>),
    /// Go `physicalop.PhysicalProjection`.
    Projection(PlanBox<PhysicalProjection>),
    /// Go `physicalop.PhysicalHashJoin`.
    HashJoin(PlanBox<PhysicalHashJoin>),
    /// Go `physicalop.PhysicalMergeJoin`.
    MergeJoin(PlanBox<PhysicalMergeJoin>),
    /// Go's three index-join execution variants, which share cache-rebuild
    /// behavior.
    IndexJoin(PlanBox<PhysicalIndexJoin>),
    /// Go `physicalop.PhysicalIndexHashJoin`.
    IndexHashJoin(PlanBox<PhysicalIndexHashJoin>),
    /// Go `physicalop.PhysicalSort`.
    Sort(PlanBox<PhysicalSort>),
    /// Go `physicalop.PhysicalLimit`.
    Limit(PlanBox<PhysicalLimit>),
    /// Go `physicalop.PhysicalTableScan`.
    TableScan(PlanBox<PhysicalTableScan>),
    /// Go `physicalop.PhysicalTableSample`.
    TableSample(PlanBox<PhysicalTableSample>),
    /// Go `physicalop.PhysicalMemTable`.
    MemTable(PlanBox<PhysicalMemTable>),
    /// Go `physicalop.PhysicalTableDual`.
    TableDual(PlanBox<PhysicalTableDual>),
    /// Go `physicalop.PhysicalMaxOneRow`.
    MaxOneRow(PlanBox<PhysicalMaxOneRow>),
    /// Go `physicalop.NominalSort`.
    NominalSort(PlanBox<NominalSort>),
    /// Go `physicalop.PhysicalCTE`.
    CTE(PlanBox<PhysicalCTE>),
    /// Go `physicalop.PhysicalCTEStorage`.
    CTEStorage(PlanBox<PhysicalCTEStorage>),
    /// Go `physicalop.PhysicalCTESink`.
    CTESink(PlanBox<PhysicalCTESink>),
    /// Go `physicalop.PhysicalCTESource`.
    CTESource(PlanBox<PhysicalCTESource>),
    /// Go `physicalop.PhysicalCTETable`.
    CTETable(PlanBox<PhysicalCTETable>),
    /// Go `physicalop.PhysicalShow`.
    Show(PlanBox<PhysicalShow>),
    /// Go `physicalop.PhysicalShowDDLJobs`.
    ShowDDLJobs(PlanBox<PhysicalShowDDLJobs>),
    /// Go `physicalop.PhysicalLock`.
    Lock(PlanBox<PhysicalLock>),
    /// Go `physicalop.PhysicalUnionAll`.
    UnionAll(PlanBox<PhysicalUnionAll>),
    /// Go `physicalop.PhysicalSequence`.
    Sequence(PlanBox<PhysicalSequence>),
    /// Go `physicalop.PhysicalCalcFoundRows`.
    CalcFoundRows(PlanBox<physical_calc_found_rows::PhysicalCalcFoundRows>),
    /// Go `physicalop.PhysicalApply`.
    Apply(PlanBox<PhysicalApply>),
    /// Go `physicalop.PhysicalTableReader`.
    TableReader(PlanBox<PhysicalTableReader>),
    /// Go `physicalop.PhysicalExchangeSender`.
    ExchangeSender(PlanBox<PhysicalExchangeSender>),
    /// Go `physicalop.PhysicalExchangeReceiver`.
    ExchangeReceiver(PlanBox<PhysicalExchangeReceiver>),
    /// Go `physicalop.PhysicalIndexScan` (planning slice).
    IndexScan(PlanBox<PhysicalIndexScan>),
    /// Go `physicalop.PhysicalIndexReader`.
    IndexReader(PlanBox<PhysicalIndexReader>),
    /// Go `PhysicalIndexLookUpReader`.
    IndexLookUpReader(PlanBox<PhysicalIndexLookUpReader>),
    /// Go `physicalop.PhysicalLocalIndexLookUp`.
    LocalIndexLookUp(PlanBox<PhysicalLocalIndexLookUp>),
    /// Go `physicalop.PointGetPlan`.
    PointGet(PlanBox<PointGetPlan>),
    /// Go `physicalop.BatchPointGetPlan`.
    BatchPointGet(PlanBox<BatchPointGetPlan>),
    /// Go `physicalop.PhysicalIndexMergeReader`.
    IndexMergeReader(PlanBox<PhysicalIndexMergeReader>),
    /// Go `Insert`/`Update`/`Delete` cached roots.
    Dml(PlanBox<PhysicalDmlRoot>),
    /// Go `physicalop.PhysicalTopN` (planning slice).
    TopN(PlanBox<PhysicalTopN>),
    /// Go `physicalop.PhysicalHashAgg` (planning slice).
    HashAgg(PlanBox<PhysicalHashAgg>),
    /// Go `physicalop.PhysicalStreamAgg` (planning slice).
    StreamAgg(PlanBox<PhysicalStreamAgg>),
    /// Go `physicalop.PhysicalWindow`.
    Window(PlanBox<PhysicalWindow>),
    /// Go `physicalop.PhysicalUnionScan`.
    UnionScan(PlanBox<PhysicalUnionScan>),
}

impl tidb_planner_core_base::PhysicalPlanHandle for PhysicalPlan {
    /// Go `base.PhysicalPlan.MemoryUsage`.
    fn memory_usage(&self) -> i64 {
        PhysicalPlan::memory_usage(self)
    }

    fn stats_info(&self) -> Option<&StatsInfo> {
        PhysicalPlan::stats_info(self)
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl PhysicalPlan {
    /// The `PhysicalIndexJoin` an `IndexJoin` node is, or an `IndexHashJoin`
    /// embeds (Go's `PhysicalIndexHashJoin` embeds `PhysicalIndexJoin`).
    #[must_use]
    pub fn index_join(&self) -> Option<&PhysicalIndexJoin> {
        match self {
            Self::IndexJoin(join) => Some(join),
            Self::IndexHashJoin(hash) => Some(&hash.physical_index_join),
            _ => None,
        }
    }

    /// [`Self::index_join`], mutably.
    pub fn index_join_mut(&mut self) -> Option<&mut PhysicalIndexJoin> {
        match self {
            Self::IndexJoin(join) => Some(join),
            Self::IndexHashJoin(hash) => Some(&mut hash.physical_index_join),
            _ => None,
        }
    }

    /// The shared physical base of whichever operator this is.
    #[must_use]
    pub fn base(&self) -> &BasePhysicalPlan {
        match self {
            Self::Shuffle(op) => &op.base,
            Self::ShuffleReceiver(op) => &op.base,
            Self::Expand(op) => &op.base,
            Self::Selection(op) => &op.base,
            Self::Projection(op) => &op.base,
            Self::HashJoin(op) => &op.base,
            Self::MergeJoin(op) => &op.base,
            Self::IndexJoin(op) => &op.base,
            Self::IndexHashJoin(op) => &op.physical_index_join.base,
            Self::Sort(op) => &op.base,
            Self::Limit(op) => &op.base,
            Self::TableScan(op) => &op.base,
            Self::TableSample(op) => &op.base,
            Self::MemTable(op) => &op.base,
            Self::TableDual(op) => &op.base,
            Self::MaxOneRow(op) => &op.base,
            Self::NominalSort(op) => &op.base,
            Self::CTE(op) => &op.base,
            Self::CTEStorage(op) => &op.base,
            Self::CTESink(op) => &op.base,
            Self::CTESource(op) => &op.base,
            Self::CTETable(op) => &op.base,
            Self::Show(op) => &op.base,
            Self::ShowDDLJobs(op) => &op.base,
            Self::Lock(op) => &op.base,
            Self::UnionAll(op) => &op.base,
            Self::Sequence(op) => &op.base,
            Self::CalcFoundRows(op) => &op.base,
            Self::Apply(op) => &op.hash_join.base,
            Self::TableReader(op) => &op.base,
            Self::ExchangeSender(op) => &op.base,
            Self::ExchangeReceiver(op) => &op.base,
            Self::IndexScan(op) => &op.base,
            Self::IndexReader(op) => &op.base,
            Self::IndexLookUpReader(op) => &op.base,
            Self::LocalIndexLookUp(op) => &op.base,
            Self::PointGet(op) => &op.base,
            Self::BatchPointGet(op) => &op.base,
            Self::IndexMergeReader(op) => &op.base,
            Self::Dml(op) => &op.base,
            Self::TopN(op) => &op.base,
            Self::HashAgg(op) => &op.base,
            Self::StreamAgg(op) => &op.base,
            Self::Window(op) => &op.base,
            Self::UnionScan(op) => &op.base,
        }
    }

    /// The shared physical base, mutably.
    pub fn base_mut(&mut self) -> &mut BasePhysicalPlan {
        match self {
            Self::Shuffle(op) => &mut op.base,
            Self::ShuffleReceiver(op) => &mut op.base,
            Self::Expand(op) => &mut op.base,
            Self::Selection(op) => &mut op.base,
            Self::Projection(op) => &mut op.base,
            Self::HashJoin(op) => &mut op.base,
            Self::MergeJoin(op) => &mut op.base,
            Self::IndexJoin(op) => &mut op.base,
            Self::IndexHashJoin(op) => &mut op.physical_index_join.base,
            Self::Sort(op) => &mut op.base,
            Self::Limit(op) => &mut op.base,
            Self::TableScan(op) => &mut op.base,
            Self::TableSample(op) => &mut op.base,
            Self::MemTable(op) => &mut op.base,
            Self::TableDual(op) => &mut op.base,
            Self::MaxOneRow(op) => &mut op.base,
            Self::NominalSort(op) => &mut op.base,
            Self::CTE(op) => &mut op.base,
            Self::CTEStorage(op) => &mut op.base,
            Self::CTESink(op) => &mut op.base,
            Self::CTESource(op) => &mut op.base,
            Self::CTETable(op) => &mut op.base,
            Self::Show(op) => &mut op.base,
            Self::ShowDDLJobs(op) => &mut op.base,
            Self::Lock(op) => &mut op.base,
            Self::UnionAll(op) => &mut op.base,
            Self::Sequence(op) => &mut op.base,
            Self::CalcFoundRows(op) => &mut op.base,
            Self::Apply(op) => &mut op.hash_join.base,
            Self::TableReader(op) => &mut op.base,
            Self::ExchangeSender(op) => &mut op.base,
            Self::ExchangeReceiver(op) => &mut op.base,
            Self::IndexScan(op) => &mut op.base,
            Self::IndexReader(op) => &mut op.base,
            Self::IndexLookUpReader(op) => &mut op.base,
            Self::LocalIndexLookUp(op) => &mut op.base,
            Self::PointGet(op) => &mut op.base,
            Self::BatchPointGet(op) => &mut op.base,
            Self::IndexMergeReader(op) => &mut op.base,
            Self::Dml(op) => &mut op.base,
            Self::TopN(op) => &mut op.base,
            Self::HashAgg(op) => &mut op.base,
            Self::StreamAgg(op) => &mut op.base,
            Self::Window(op) => &mut op.base,
            Self::UnionScan(op) => &mut op.base,
        }
    }

    // ***** base.Plan members, forwarded *****

    /// Go `Plan.ID()`.
    #[must_use]
    pub fn id(&self) -> i32 {
        self.base().base.id()
    }

    /// Go `Plan.TP()`.
    #[must_use]
    pub fn tp(&self) -> &str {
        self.base().base.tp()
    }

    /// Go `Plan.ExplainID(...)`.
    #[must_use]
    pub fn explain_id(&self, ignore_suffix: bool) -> String {
        match self {
            Self::TableScan(scan) => scan
                .resolved_explain_id(ignore_suffix)
                .unwrap_or_else(|| self.base().base.explain_id(ignore_suffix)),
            Self::IndexScan(scan) => scan.resolved_explain_id(ignore_suffix),
            _ => self.base().base.explain_id(ignore_suffix),
        }
    }

    /// Go `Plan.QueryBlockOffset()`.
    #[must_use]
    pub fn query_block_offset(&self) -> i32 {
        self.base().base.query_block_offset()
    }

    /// Go `BasePhysicalPlan.Schema()` (`base_physical_plan.go:150`): the
    /// operator's own schema, else the first child's. `PhysicalSequence`
    /// overrides Go's base method and uses its last child (the main query)
    /// when children have been attached. During physical-plan construction a
    /// sequence may carry only its stamped schema, so preserve that own value
    /// while it is still childless.
    #[must_use]
    pub fn schema(&self) -> Option<&Schema> {
        let mut node = self;
        loop {
            if let Self::Sequence(_) = node {
                if let Some(child) = node.children().last() {
                    node = child;
                    continue;
                }
                return node.base().base.schema();
            }
            if let Some(schema) = node.base().base.schema() {
                return Some(schema);
            }
            node = node.children().first()?;
        }
    }

    /// [`Self::schema`] as the shared value the operator holds, so an
    /// executor built from it need not copy it.
    #[must_use]
    pub fn schema_shared(&self) -> Option<&std::sync::Arc<Schema>> {
        let mut node = self;
        loop {
            if let Self::Sequence(_) = node {
                if let Some(child) = node.children().last() {
                    node = child;
                    continue;
                }
                return node.base().base.schema_shared();
            }
            if let Some(schema) = node.base().base.schema_shared() {
                return Some(schema);
            }
            node = node.children().first()?;
        }
    }

    /// Go `Plan.StatsInfo()` (`<11th>`, inherited from `baseimpl.Plan`).
    #[must_use]
    pub fn stats_info(&self) -> Option<&StatsInfo> {
        self.base().base.stats_info()
    }

    /// [`Self::stats_info`] as the shared handle (Go's stats pointer).
    #[must_use]
    pub fn stats_shared(&self) -> Option<&tidb_hack::shared::Shared<StatsInfo>> {
        self.base().base.stats_shared()
    }

    /// Go reader GetAvgRowSize using the output schema and the underlying
    /// scan's full histogram collection (`physicalop.GetTblStats`).
    #[must_use]
    pub fn cop_avg_row_size(&self, encoded_key: bool, enable_chunk_rpc: bool) -> f64 {
        use tidb_planner_cardinality::row_size::{get_avg_row_size, RowSizeColumn};
        let hist = self.get_tbl_stats();
        let columns: Vec<_> = self
            .schema()
            .into_iter()
            .flat_map(|schema| &schema.columns)
            .map(|column| RowSizeColumn {
                stats: hist.and_then(|hist| hist.column(column.unique_id)),
                estimated_width: 0.0,
            })
            .collect();
        get_avg_row_size(
            &columns,
            hist.is_none_or(|hist| hist.pseudo()),
            hist.map_or(0, |hist| hist.realtime_count()),
            encoded_key,
            false,
            enable_chunk_rpc,
        )
    }

    /// Go `GetTblStats`: the `TblColHists` of the scan at the bottom of a
    /// cop task's plan, which holds every column before pruning.
    #[must_use]
    pub fn get_tbl_stats(&self) -> Option<&tidb_planner_property::stats_info::HistColl> {
        match self {
            Self::TableScan(x) => x.tbl_col_hists.as_deref().map(tidb_planner_property::stats_info::TableColHists::get),
            Self::IndexScan(x) => x.tbl_col_hists.as_deref().map(tidb_planner_property::stats_info::TableColHists::get),
            _ => self.children().first()?.get_tbl_stats(),
        }
    }

    /// Go PointGetPlan/BatchPointGetPlan.GetAvgRowSize; fast plans have no accessCols.
    #[must_use]
    pub fn point_avg_row_size(&self, enable_chunk_rpc: bool) -> f64 {
        use tidb_planner_cardinality::row_size::{
            get_index_avg_row_size, get_table_avg_row_size, RowSizeColumn, RowSizeStore,
        };
        let access_cols = match self {
            Self::PointGet(point) => &point.access_cols,
            Self::BatchPointGet(point) => &point.access_cols,
            _ => return 0.0,
        };
        let (columns, by_index) = match access_cols {
            None => return 0.0,
            Some(PointAccessCols::Row(columns)) => (columns, false),
            Some(PointAccessCols::Index(columns)) => (columns, true),
        };
        let hist = self.stats_info().and_then(StatsInfo::hist_coll);
        let columns: Vec<_> = columns
            .iter()
            .map(|column| RowSizeColumn {
                stats: hist.and_then(|hist| hist.column(column.unique_id)),
                estimated_width: 0.0,
            })
            .collect();
        let pseudo = hist.is_none_or(|hist| hist.pseudo());
        let count = hist.map_or(0, |hist| hist.realtime_count());
        if by_index {
            get_index_avg_row_size(&columns, pseudo, count, true, enable_chunk_rpc)
        } else {
            get_table_avg_row_size(
                &columns,
                pseudo,
                count,
                RowSizeStore::TiKv,
                true,
                enable_chunk_rpc,
            )
        }
    }

    /// Go reader GetNetDataSize, before splitting into region tasks.
    #[must_use]
    pub fn cop_net_data_size(&self, encoded_key: bool, enable_chunk_rpc: bool) -> f64 {
        self.stats_count().unwrap_or(0.0) * self.cop_avg_row_size(encoded_key, enable_chunk_rpc)
    }

    /// Go `SetStats(s)` (`<12th>`).
    pub fn set_stats(&mut self, stats: Option<StatsInfo>) {
        self.base_mut().base.set_stats(stats);
    }

    // ***** base.PhysicalPlan members *****

    /// Go `GetPlanCostVer1(taskType, option)` (`<0th>`).
    ///
    /// The base body is dependency-closed and ported whole: the operator
    /// itself costs nothing, so the plan cost is the sum of the children's,
    /// computed once and cached unless `CostFlagRecalculate` is set.
    pub fn get_plan_cost_ver1(
        &mut self,
        task_type: TaskType,
        option: PlanCostOption,
        recalculate: bool,
    ) -> Result<f64, PlanError> {
        // Neither is read by the base body: the operator itself is free, so
        // the task type and the trace options only matter to the per-operator
        // overrides a later batch adds. They stay in the signature because Go
        // dispatches through it.
        let _ = (task_type, option);

        // Go recurses; this is the same computation over an explicit stack,
        // in two passes so the read of the children and the write of the
        // cache never borrow the tree at once. A cached node is a leaf for
        // both passes, exactly as Go's early return makes it.
        let costs = {
            let mut nodes: Vec<(&Self, Option<usize>)> = Vec::new();
            let mut stack: Vec<(&Self, Option<usize>)> = vec![(&*self, None)];
            while let Some((node, parent)) = stack.pop() {
                let index = nodes.len();
                nodes.push((node, parent));
                if node.base().plan_cost_init && !recalculate {
                    continue;
                }
                for child in node.children().iter().rev() {
                    stack.push((child, Some(index)));
                }
            }
            let mut costs = vec![0.0_f64; nodes.len()];
            for index in (0..nodes.len()).rev() {
                let (node, parent) = nodes[index];
                if node.base().plan_cost_init && !recalculate {
                    costs[index] = node.base().plan_cost;
                }
                if let Some(parent) = parent {
                    costs[parent] += costs[index];
                }
            }
            costs
        };

        let total = costs.first().copied().unwrap_or(0.0);
        let mut index = 0_usize;
        let mut stack: Vec<&mut Self> = vec![self];
        while let Some(node) = stack.pop() {
            let cached = node.base().plan_cost_init && !recalculate;
            if !cached {
                node.base_mut().plan_cost = costs[index];
                node.base_mut().plan_cost_init = true;
            }
            index += 1;
            if cached {
                continue;
            }
            for child in node.base_mut().children_mut().iter_mut().rev() {
                stack.push(child);
            }
        }
        Ok(total)
    }

    // Go `Attach2Task(...Task) Task` (`<2nd>`) lives at
    // core's `attach2Task` (`task_attach`), beside the task representation it
    // composes onto.

    // Go `ToPB(ctx, storeType)` (`<3rd>`) lives in `to_pb.rs`.

    /// Go `GetChildReqProps(idx)` (`<4th>`).
    #[must_use]
    pub fn child_req_prop(&self, idx: usize) -> Option<&PhysicalProperty> {
        self.base().child_req_prop(idx)
    }

    /// Go `StatsCount()` (`<5th>`): `StatsInfo().RowCount`. Go dereferences a
    /// possibly-nil pointer; `None` stands for that missing profile.
    #[must_use]
    pub fn stats_count(&self) -> Option<f64> {
        self.stats_info().map(StatsInfo::row_count)
    }

    /// Go `ExtractCorrelatedCols()` (`<6th>`), including every physical
    /// operator override in the retained enum. Reader overrides recurse into
    /// their pushed-down plan fields because those plans are not ordinary
    /// children in either Go or Rust.
    #[must_use]
    pub fn extract_correlated_cols(&self) -> Vec<CorrelatedColumn> {
        fn expressions<'a>(
            result: &mut Vec<CorrelatedColumn>,
            values: impl IntoIterator<Item = &'a tidb_expr::expression::Expression>,
        ) {
            for expression in values {
                result.extend(tidb_expr::simple_expr::extract_cor_columns(expression));
            }
        }

        fn hash_join_conditions(join: &PhysicalHashJoin, result: &mut Vec<CorrelatedColumn>) {
            for condition in join
                .equal_conditions
                .iter()
                .chain(&join.na_equal_conditions)
            {
                result.extend(tidb_expr::simple_expr::extract_cor_columns(
                    &tidb_expr::expression::Expression::ScalarFunction(condition.clone()),
                ));
            }
            expressions(result, &join.left_conditions);
            expressions(result, &join.right_conditions);
            expressions(result, &join.other_conditions);
        }

        fn aggregation_conditions(
            functions: &[tidb_expression_aggregation::AggFuncDesc],
            group_by: &[tidb_expr::expression::Expression],
            result: &mut Vec<CorrelatedColumn>,
        ) {
            expressions(result, group_by);
            for function in functions {
                expressions(result, function.args());
            }
        }

        let mut result = Vec::new();
        match self {
            Self::Window(op) => {
                for function in &op.window_func_descs {
                    expressions(&mut result, &function.base.args);
                }
                if let Some(frame) = &op.frame {
                    for bound in frame.start.iter().chain(frame.end.iter()) {
                        expressions(&mut result, &bound.calc_funcs);
                    }
                }
            }
            Self::Selection(op) => expressions(&mut result, &op.conditions),
            // Go `PhysicalUnionScan.ExtractCorrelatedCols`.
            Self::UnionScan(op) => expressions(&mut result, &op.conditions),
            Self::Projection(op) => expressions(&mut result, &op.exprs),
            Self::HashJoin(op) => hash_join_conditions(op, &mut result),
            Self::MergeJoin(op) => {
                expressions(&mut result, &op.left_conditions);
                expressions(&mut result, &op.right_conditions);
                expressions(&mut result, &op.other_conditions);
            }
            Self::IndexJoin(op) => {
                expressions(&mut result, &op.left_conditions);
                expressions(&mut result, &op.right_conditions);
                expressions(&mut result, &op.other_conditions);
            }
            Self::IndexHashJoin(hash) => {
                let op = &hash.physical_index_join;
                expressions(&mut result, &op.left_conditions);
                expressions(&mut result, &op.right_conditions);
                expressions(&mut result, &op.other_conditions);
            }
            Self::Sort(op) => expressions(&mut result, op.by_items.iter().map(|item| &item.expr)),
            Self::Apply(op) => {
                hash_join_conditions(&op.hash_join, &mut result);
                if let Some(outer_schema) = self.children().first().and_then(Self::schema) {
                    result.retain(|column| !outer_schema.contains(&column.column));
                }
            }
            Self::TableScan(op) => {
                expressions(&mut result, &op.access_condition);
                expressions(&mut result, &op.late_materialization_filter_condition);
            }
            Self::IndexScan(op) => expressions(&mut result, &op.access_condition),
            Self::TableReader(op) => {
                if let Some(plan) = op.table_plan.as_deref() {
                    result.extend(extract_correlated_cols_4_physical_plan(plan));
                }
            }
            Self::IndexReader(op) => {
                if let Some(plan) = op.index_plan.as_deref() {
                    result.extend(extract_correlated_cols_4_physical_plan(plan));
                }
            }
            Self::IndexLookUpReader(op) => {
                if let Some(plan) = op.table_plan.as_deref() {
                    result.extend(extract_correlated_cols_4_physical_plan(plan));
                }
                if let Some(plan) = op.index_plan.as_deref() {
                    result.extend(extract_correlated_cols_4_physical_plan(plan));
                }
            }
            Self::IndexMergeReader(op) => {
                if let Some(plan) = op.table_plan.as_deref() {
                    result.extend(extract_correlated_cols_4_physical_plan(plan));
                }
                for plan in &op.partial_plans_raw {
                    result.extend(extract_correlated_cols_4_physical_plan(plan));
                }
            }
            Self::TopN(op) => expressions(&mut result, op.by_items.iter().map(|item| &item.expr)),
            Self::HashAgg(op) => {
                aggregation_conditions(&op.agg_funcs, &op.group_by_items, &mut result);
            }
            Self::StreamAgg(op) => {
                aggregation_conditions(&op.agg_funcs, &op.group_by_items, &mut result);
            }
            // Go `PhysicalCTE.ExtractCorrelatedCols`: the seed and recursive
            // plans hang off the node, not its children.
            Self::CTE(op) => {
                result.extend(extract_correlated_cols_4_physical_plan(&op.seed_plan));
                if let Some(recursive) = op.recur_plan.as_deref() {
                    result.extend(extract_correlated_cols_4_physical_plan(recursive));
                }
            }
            _ => {}
        }
        result
    }

    /// Go `Children()` (`<7th>`).
    #[must_use]
    pub fn children(&self) -> &[Self] {
        self.base().children()
    }

    /// Go `SetChildren(...)` (`<8th>`).
    pub fn set_children(&mut self, children: Vec<Self>) {
        self.base_mut().set_children(children);
    }

    /// Go `SetChild(i, child)` (`<9th>`); returns the replaced child.
    pub fn set_child(&mut self, i: usize, child: Self) -> Option<Self> {
        self.base_mut().set_child(i, child)
    }

    /// Go `ExplainNormalizedInfo()` (`<13th>`).
    #[must_use]
    pub fn explain_normalized_info(&self) -> &'static str {
        BasePhysicalPlan::explain_normalized_info()
    }

    /// Go `Clone(newCtx)` (`<14th>`).
    ///
    /// Go's base body REFUSES (`"%T doesn't support cloning"`) because a
    /// shallow copy of a physical plan aliases its children into two trees.
    /// Go's `Clone` builds fresh operators; [`Self::deep_clone`] does too,
    /// with every node's own caches. (`Clone` shares operators copy-on-write.)
    #[must_use]
    pub fn clone_plan(&self) -> Self {
        self.deep_clone()
    }

    /// Go `MemoryUsage()` (`<16th>`): the node's own bytes plus its children's
    /// and, for a reader, the push-down plans it owns. The per-operator terms
    /// are in [`memory`](self::memory); this walks the children with an
    /// explicit stack.
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        let mut total = 0;
        let mut stack = vec![self];
        while let Some(node) = stack.pop() {
            total += memory::go_node_memory_usage(node);
            for child in node.children() {
                stack.push(child);
            }
        }
        total
    }

    /// Go `SetProbeParents(...)` (`<17th>`).
    pub fn set_probe_parents(&mut self, probe_parents: Vec<i32>) {
        self.base_mut().set_probe_parents(probe_parents);
    }

    /// Go `GetEstRowCountForDisplay()` (`<18th>`): the StatsInfo row count
    /// scaled by the probe parents' estimated probe count.
    ///
    /// A `todo`: the scaling factor is
    /// `utilfuncp.GetEstimatedProbeCntFromProbeParents`, which reads the
    /// parents' own stats. With no probe parents the factor is 1, so that
    /// case is answered rather than deferred.
    #[must_use]
    pub fn get_est_row_count_for_display(&self) -> Option<f64> {
        if self.base().probe_parents().is_empty() {
            return self.stats_count();
        }
        None
    }

    /// Go `GetActualProbeCnt(statsColl)` (`<19th>`). The runtime stats
    /// collector is `pkg/util/execdetails`, outside this crate.
    #[must_use]
    pub fn actual_probe_cnt(&self) -> Option<i64> {
        if self.base().probe_parents().is_empty() {
            return Some(1);
        }
        None
    }

    /// Go `PhysicalJoin.GetJoinType()` (`plan_base.go:379`), answered only by
    /// the operators that implement `PhysicalJoin`. Go deliberately excludes
    /// `PhysicalApply` from that interface, and so does this.
    #[must_use]
    pub fn join_type(&self) -> Option<LogicalJoinType> {
        match self {
            Self::HashJoin(join) => Some(join.join_type),
            Self::MergeJoin(join) => Some(join.join_type),
            Self::IndexJoin(join) => Some(join.join_type),
            Self::IndexHashJoin(join) => Some(join.physical_index_join.join_type),
            _ => None,
        }
    }

    /// The index join an index-join operator is or embeds: Go's
    /// `*PhysicalIndexJoin`, alone or inside a `*PhysicalIndexHashJoin`.
    #[must_use]
    pub fn as_index_join(&self) -> Option<&PhysicalIndexJoin> {
        match self {
            Self::IndexJoin(join) => Some(join),
            Self::IndexHashJoin(join) => Some(&join.physical_index_join),
            _ => None,
        }
    }

    /// [`Self::as_index_join`], mutably.
    pub fn as_index_join_mut(&mut self) -> Option<&mut PhysicalIndexJoin> {
        match self {
            Self::IndexJoin(join) => Some(join),
            Self::IndexHashJoin(join) => Some(&mut join.physical_index_join),
            _ => None,
        }
    }

    /// Go `PhysicalJoin.GetInnerChildIdx()` (`plan_base.go:378`).
    #[must_use]
    pub fn inner_child_idx(&self) -> Option<usize> {
        match self {
            Self::HashJoin(join) => Some(join.inner_child_idx),
            Self::IndexJoin(join) => Some(join.inner_child_idx),
            Self::IndexHashJoin(join) => Some(join.physical_index_join.inner_child_idx),
            _ => None,
        }
    }

    // ***** depth-safe tree utilities *****

    /// This node with its OWN fields copied and NO children; see
    /// [`tidb_planner_core_operator_logicalop::LogicalPlan::clone_shallow`].
    #[must_use]
    pub fn clone_shallow(&self) -> Self {
        /// Each operator's copy is its own function: a plan has a few
        /// kinds, and one frame with every kind's fields serves none.
        #[inline(never)]
        fn own<T>(copy: impl FnOnce() -> T) -> crate::PlanBox<T> {
            crate::PlanBox::new(copy())
        }
        fn index_join_of(op: &PhysicalIndexJoin) -> PhysicalIndexJoin {
            PhysicalIndexJoin {
                base: base_of(&op.base),
                join_type: op.join_type,
                inner_child_idx: op.inner_child_idx,
                inner_access_table_id: op.inner_access_table_id,
                from_decorrelated_apply: op.from_decorrelated_apply,
                inner_access_index_id: op.inner_access_index_id,
                left_join_keys: op.left_join_keys.clone(),
                right_join_keys: op.right_join_keys.clone(),
                outer_join_keys: op.outer_join_keys.clone(),
                inner_join_keys: op.inner_join_keys.clone(),
                is_null_eq: op.is_null_eq.clone(),
                left_conditions: op.left_conditions.clone(),
                right_conditions: op.right_conditions.clone(),
                other_conditions: op.other_conditions.clone(),
                default_values: op.default_values.clone(),
                outer_hash_keys: op.outer_hash_keys.clone(),
                inner_hash_keys: op.inner_hash_keys.clone(),
                equal_conditions: op.equal_conditions.clone(),
                ranges: op.ranges.clone(),
                key_off2_idx_off: op.key_off2_idx_off.clone(),
                idx_col_lens: op.idx_col_lens.clone(),
                compare_filters: op.compare_filters.clone(),
                range_rebuild: op.range_rebuild.clone(),
                        }
        }
        fn base_of(base: &BasePhysicalPlan) -> BasePhysicalPlan {
            BasePhysicalPlan {
                base: base.base.clone(),
                children: Vec::new(),
                children_req_props: base.children_req_props.clone(),
                plan_cost_init: base.plan_cost_init,
                plan_cost: base.plan_cost,
                plan_cost_ver2: base.plan_cost_ver2.clone(),
                probe_parents: base.probe_parents.clone(),
                tiflash_fine_grained_shuffle_stream_count: base
                    .tiflash_fine_grained_shuffle_stream_count,
            }
        }
        match self {
            Self::Selection(op) => Self::Selection(own(|| PhysicalSelection {
                base: base_of(&op.base),
                conditions: op.conditions.clone(),
                from_data_source: op.from_data_source,
            })),
            Self::Projection(op) => Self::Projection(own(|| PhysicalProjection {
                base: base_of(&op.base),
                exprs: op.exprs.clone(),
                calculate_no_delay: op.calculate_no_delay,
                avoid_column_evaluator: op.avoid_column_evaluator,
            })),
            Self::HashJoin(op) => Self::HashJoin(own(|| PhysicalHashJoin {
                base: base_of(&op.base),
                concurrency: op.concurrency,
                join_type: op.join_type,
                inner_child_idx: op.inner_child_idx,
                use_outer_to_build: op.use_outer_to_build,
                left_join_keys: op.left_join_keys.clone(),
                right_join_keys: op.right_join_keys.clone(),
                is_null_eq: op.is_null_eq.clone(),
                equal_conditions: op.equal_conditions.clone(),
                na_equal_conditions: op.na_equal_conditions.clone(),
                left_conditions: op.left_conditions.clone(),
                right_conditions: op.right_conditions.clone(),
                other_conditions: op.other_conditions.clone(),
                default_values: op.default_values.clone(),
                store_tp: op.store_tp,
                mpp_shuffle_join: op.mpp_shuffle_join,
                runtime_filter_list: op.runtime_filter_list.clone(),
            })),
            Self::MergeJoin(op) => Self::MergeJoin(own(|| PhysicalMergeJoin {
                base: base_of(&op.base),
                join_type: op.join_type,
                left_join_keys: op.left_join_keys.clone(),
                right_join_keys: op.right_join_keys.clone(),
                is_null_eq: op.is_null_eq.clone(),
                left_conditions: op.left_conditions.clone(),
                right_conditions: op.right_conditions.clone(),
                other_conditions: op.other_conditions.clone(),
                default_values: op.default_values.clone(),
                desc: op.desc,
                compare_funcs: op.compare_funcs.clone(),
            })),
            Self::IndexJoin(op) => Self::IndexJoin(own(|| index_join_of(op))),
            Self::IndexHashJoin(op) => Self::IndexHashJoin(own(|| PhysicalIndexHashJoin {
                physical_index_join: index_join_of(&op.physical_index_join),
                keep_outer_order: op.keep_outer_order,
            })),
            Self::Sort(op) => Self::Sort(own(|| PhysicalSort {
                base: base_of(&op.base),
                by_items: op.by_items.clone(),
                is_partial_sort: op.is_partial_sort,
            })),
            Self::Limit(op) => Self::Limit(own(|| PhysicalLimit {
                base: base_of(&op.base),
                partition_by: op.partition_by.clone(),
                offset: op.offset,
                count: op.count,
                prefix_col: op.prefix_col,
                prefix_len: op.prefix_len,
            })),
            Self::TableScan(op) => Self::TableScan(own(|| PhysicalTableScan {
                table: op.table.clone(),
                columns: op.columns.clone(),
                handle_idx: op.handle_idx.clone(),
                is_mpp_or_batch_cop: op.is_mpp_or_batch_cop,
                group_by_col_idxs: op.group_by_col_idxs.clone(),
                grouped_ranges: op.grouped_ranges.clone(),
                by_items: op.by_items.clone(),
                base: base_of(&op.base),
                keep_order: op.keep_order,
                desc: op.desc,
                skip_scan: op.skip_scan,
                skip_scan_prefix_column_count: op.skip_scan_prefix_column_count,
                skip_scan_hinted: op.skip_scan_hinted,
                physical_table_id: op.physical_table_id,
                is_partition: op.is_partition,
                tbl_col_hists: op.tbl_col_hists.clone(),
                table_as_name: op.table_as_name.clone(),
                dynamic_partition_access: op.dynamic_partition_access.clone(),
                tbl_cols: op.tbl_cols.clone(),
                store_type: op.store_type,
                ranges: op.ranges.clone(),
                access_condition: op.access_condition.clone(),
                range_info: op.range_info.clone(),
                table_scan_penalty: op.table_scan_penalty,
                tikv_pushdown: op.tikv_pushdown.clone(),
                resolved_descriptor: op.resolved_descriptor,
                plan_part_info: op.plan_part_info.clone(),
                filter_condition: op.filter_condition.clone(),
                late_materialization_filter_condition: op.late_materialization_filter_condition.clone(),
                late_materialization_selectivity: op.late_materialization_selectivity,
                used_columnar_indexes: op.used_columnar_indexes.clone(),
                runtime_filter_list: op.runtime_filter_list.clone(),
                // Go `plan-cache-clone:"shallow"`.
                used_stats_info: op.used_stats_info.clone(),
                db_name: op.db_name.clone(),
                table_name: op.table_name.clone(),
                handle_cols: op.handle_cols.clone(),
                prop: op.prop.clone(),
                is_temporary: op.is_temporary,
            })),
            Self::TableSample(op) => Self::TableSample(own(|| PhysicalTableSample {
                base: base_of(&op.base),
                table_sample_info: op.table_sample_info.clone(),
                table_info: op.table_info.clone(),
                physical_table_id: op.physical_table_id,
                desc: op.desc,
            })),
            Self::MemTable(op) => Self::MemTable(own(|| PhysicalMemTable {
                base: base_of(&op.base),
                db_name: op.db_name.clone(),
                table: op.table.clone(),
                columns: op.columns.clone(),
                query_time_range: op.query_time_range.clone(),
                extractor: op.extractor.clone(),
            })),
            Self::TableDual(op) => Self::TableDual(own(|| PhysicalTableDual {
                base: base_of(&op.base),
                row_count: op.row_count,
            })),
            Self::MaxOneRow(op) => Self::MaxOneRow(own(|| PhysicalMaxOneRow {
                base: base_of(&op.base),
            })),
            Self::NominalSort(op) => Self::NominalSort(own(|| NominalSort {
                base: base_of(&op.base),
                by_items: op.by_items.clone(),
                only_column: op.only_column,
            })),
            Self::CTE(op) => Self::CTE(own(|| PhysicalCTE {
                base: base_of(&op.base),
                seed_plan: Box::new(op.seed_plan.deep_clone()),
                recur_plan: op
                    .recur_plan
                    .as_deref()
                    .map(PhysicalPlan::deep_clone)
                    .map(Box::new),
                cte: op.cte.clone(),
                cte_as_name: op.cte_as_name.clone(),
                cte_name: op.cte_name.clone(),
            })),
            Self::CTEStorage(op) => Self::CTEStorage(own(|| PhysicalCTEStorage {
                base: base_of(&op.base),
                cte: op.cte.clone(),
                cte_as_name: op.cte_as_name.clone(),
                cte_name: op.cte_name.clone(),
            })),
            Self::CTESink(op) => Self::CTESink(own(|| PhysicalCTESink {
                base: base_of(&op.base),
                id_for_storage: op.id_for_storage,
                // Go's `Clone` leaves the tasks to fragment generation.
                target_tasks: Vec::new(),
                tasks: Vec::new(),
                compression_mode: op.compression_mode,
                cte_sink_num: op.cte_sink_num,
                cte_source_num: op.cte_source_num,
            })),
            Self::CTESource(op) => Self::CTESource(own(|| PhysicalCTESource {
                base: base_of(&op.base),
                id_for_storage: op.id_for_storage,
                cte_sink_num: op.cte_sink_num,
                cte_source_num: op.cte_source_num,
            })),
            Self::CTETable(op) => Self::CTETable(own(|| PhysicalCTETable {
                base: base_of(&op.base),
                id_for_storage: op.id_for_storage,
            })),
            Self::Show(op) => Self::Show(own(|| PhysicalShow {
                base: base_of(&op.base),
                contents: op.contents.clone(),
                extractor: op.extractor.clone(),
            })),
            Self::ShowDDLJobs(op) => Self::ShowDDLJobs(own(|| PhysicalShowDDLJobs {
                base: base_of(&op.base),
                job_number: op.job_number,
            })),
            Self::Lock(op) => Self::Lock(own(|| PhysicalLock {
                base: base_of(&op.base),
                lock: op.lock.clone(),
                tbl_id2_handle: op.tbl_id2_handle.clone(),
                tbl_id2_phys_tbl_id_col: op.tbl_id2_phys_tbl_id_col.clone(),
            })),
            Self::UnionAll(op) => Self::UnionAll(own(|| PhysicalUnionAll {
                base: base_of(&op.base),
                mpp: op.mpp,
            })),
            Self::Sequence(op) => Self::Sequence(own(|| PhysicalSequence {
                base: base_of(&op.base),
            })),
            Self::CalcFoundRows(op) => Self::CalcFoundRows(own(|| physical_calc_found_rows::PhysicalCalcFoundRows {
                base: base_of(&op.base),
            })),
            Self::Apply(op) => Self::Apply(own(|| PhysicalApply {
                hash_join: PhysicalHashJoin {
                    base: base_of(&op.hash_join.base),
                    concurrency: op.hash_join.concurrency,
                    join_type: op.hash_join.join_type,
                    inner_child_idx: op.hash_join.inner_child_idx,
                    use_outer_to_build: op.hash_join.use_outer_to_build,
                    left_join_keys: op.hash_join.left_join_keys.clone(),
                    right_join_keys: op.hash_join.right_join_keys.clone(),
                    is_null_eq: op.hash_join.is_null_eq.clone(),
                    equal_conditions: op.hash_join.equal_conditions.clone(),
                    na_equal_conditions: op.hash_join.na_equal_conditions.clone(),
                    left_conditions: op.hash_join.left_conditions.clone(),
                    right_conditions: op.hash_join.right_conditions.clone(),
                    other_conditions: op.hash_join.other_conditions.clone(),
                    default_values: op.hash_join.default_values.clone(),
                    store_tp: Default::default(),
                    mpp_shuffle_join: false,
                    runtime_filter_list: Vec::new(),
                },
                can_use_cache: op.can_use_cache,
                concurrency: op.concurrency,
                keep_order: op.keep_order,
                outer_schema: op.outer_schema.clone(),
                no_decorrelate: op.no_decorrelate,
            })),
            Self::TableReader(op) => Self::TableReader(own(|| PhysicalTableReader {
                base: base_of(&op.base),
                table_plan: op.table_plan.clone(),
                store_type: op.store_type,
                is_common_handle: op.is_common_handle,
                read_req_type: op.read_req_type,
                plan_part_info: op.plan_part_info.clone(),
                table_scan_and_partition_infos: op.table_scan_and_partition_infos.clone(),
                exec_memo: Default::default(),
            })),
            Self::ExchangeSender(op) => Self::ExchangeSender(own(|| PhysicalExchangeSender {
                base: base_of(&op.base),
                exchange_type: op.exchange_type,
                hash_cols: op.hash_cols.clone(),
                compression_mode: op.compression_mode,
                // Go's `Clone` leaves `TargetTasks` (and the receiver's
                // `Tasks`) to fragment generation.
                target_tasks: Vec::new(),
                tasks: Vec::new(),
            })),
            Self::ExchangeReceiver(op) => Self::ExchangeReceiver(own(|| PhysicalExchangeReceiver {
                base: base_of(&op.base),
                tasks: Vec::new(),
            })),
            Self::IndexScan(op) => Self::IndexScan(own(|| PhysicalIndexScan {
                // Go `plan-cache-clone:"shallow"`.
                used_stats_info: op.used_stats_info.clone(),
                columns: op.columns.clone(),
                need_common_handle: op.need_common_handle,
                table: op.table.clone(),
                index: op.index.clone(),
                group_by_col_idxs: op.group_by_col_idxs.clone(),
                nulls_high_col_idxs: op.nulls_high_col_idxs.clone(),
                grouped_ranges: op.grouped_ranges.clone(),
                by_items: op.by_items.clone(),
                data_source_schema: op.data_source_schema.clone(),
                base: base_of(&op.base),
                physical_table_id: op.physical_table_id,
                is_partition: op.is_partition,
                tbl_col_hists: op.tbl_col_hists.clone(),
                table_as_name: op.table_as_name.clone(),
                dynamic_partition_access: op.dynamic_partition_access.clone(),
                cost_columns: op.cost_columns.clone(),
                index_id: op.index_id,
                index_name: op.index_name.clone(),
                keep_order: op.keep_order,
                desc: op.desc,
                skip_scan: op.skip_scan,
                skip_scan_prefix_column_count: op.skip_scan_prefix_column_count,
                skip_scan_hinted: op.skip_scan_hinted,
                ranges: op.ranges.clone(),
                access_condition: op.access_condition.clone(),
                range_info: op.range_info.clone(),
                idx_cols: op.idx_cols.clone(),
                idx_col_lens: op.idx_col_lens.clone(),
                covering_ranges: op.covering_ranges.clone(),
                tikv_pushdown: op.tikv_pushdown.clone(),
                db_name: op.db_name.clone(),
                prop: op.prop.clone(),
                pk_is_handle_col: op.pk_is_handle_col.clone(),
                is_temporary: op.is_temporary,
            })),
            Self::IndexReader(op) => Self::IndexReader(own(|| PhysicalIndexReader {
                output_columns: op.output_columns.clone(),
                base: base_of(&op.base),
                index_plan: op.index_plan.clone(),
                plan_part_info: op.plan_part_info.clone(),
            })),
            Self::IndexLookUpReader(op) => Self::IndexLookUpReader(own(|| PhysicalIndexLookUpReader {
                base: base_of(&op.base),
                index_plan: op.index_plan.clone(),
                table_plan: op.table_plan.clone(),
                extra_handle_col: op.extra_handle_col.clone(),
                common_handle_cols: op.common_handle_cols.clone(),
                index_look_up_push_down: op.index_look_up_push_down,
                keep_order: op.keep_order,
                expected_cnt: op.expected_cnt,
                paging: op.paging,
                pushed_limit: op.pushed_limit,
                plan_part_info: op.plan_part_info.clone(),
            })),
            Self::LocalIndexLookUp(op) => Self::LocalIndexLookUp(own(|| PhysicalLocalIndexLookUp {
                base: base_of(&op.base),
                index_handle_offsets: op.index_handle_offsets.clone(),
            })),
            Self::PointGet(op) => Self::PointGet(own(|| PointGetPlan {
                base: base_of(&op.base),
                table_id: op.table_id,
                tbl_info: op.tbl_info.clone(),
                partition: op.partition.clone(),
                index_id: op.index_id,
                access_cols: op.access_cols.clone(),
                ranges: op.ranges.clone(),
                range_rebuild: op.range_rebuild.clone(),
                lock: op.lock,
                select_lock: op.select_lock,
                masking_exprs: op.masking_exprs.clone(),
                exec_memo: op.exec_memo.clone(),
            })),
            Self::BatchPointGet(op) => Self::BatchPointGet(own(|| BatchPointGetPlan {
                base: base_of(&op.base),
                table_id: op.table_id,
                index_id: op.index_id,
                access_cols: op.access_cols.clone(),
                ranges: op.ranges.clone(),
                partition_ids: op.partition_ids.clone(),
                partition_names: op.partition_names.clone(),
                unsigned_handle: op.unsigned_handle,
                range_rebuild: op.range_rebuild.clone(),
                keep_order: op.keep_order,
                desc: op.desc,
                lock: op.lock,
                select_lock: op.select_lock,
                masking_exprs: op.masking_exprs.clone(),
                exec_memo: op.exec_memo.clone(),
            })),
            Self::IndexMergeReader(op) => Self::IndexMergeReader(own(|| PhysicalIndexMergeReader {
                base: base_of(&op.base),
                partial_plans_raw: op.partial_plans_raw.clone(),
                table_plan: op.table_plan.clone(),
                is_intersection_type: op.is_intersection_type,
                access_mv_index: op.access_mv_index,
                pushed_limit: op.pushed_limit,
                by_items: op.by_items.clone(),
                keep_order: op.keep_order,
                plan_part_info: op.plan_part_info.clone(),
                handle_cols: op.handle_cols.clone(),
            })),
            Self::Dml(op) => Self::Dml(own(|| PhysicalDmlRoot {
                base: base_of(&op.base),
                go_operator: op.go_operator.clone(),
                explain_info: op.explain_info.clone(),
                select_plan: op.select_plan.clone(),
                full_update_inner: op.full_update_inner.clone(),
                update_expressions: op.update_expressions.clone(),
                fk_triggers: op.fk_triggers.clone(),
                delete_col_pos: op.delete_col_pos.clone(),
                delete_tables: op.delete_tables.clone(),
                fast_update_list: op.fast_update_list,
                update_tables: op.update_tables.clone(),
                update_assigns: op.update_assigns.clone(),
                insert_select: op.insert_select.clone(),
                insert_expressions: op.insert_expressions.clone(),
                plan_id: op.plan_id,
                exec_memo: ExecMemo::default(),
            })),
            Self::TopN(op) => Self::TopN(own(|| PhysicalTopN {
                base: base_of(&op.base),
                by_items: op.by_items.clone(),
                partition_by: op.partition_by.clone(),
                offset: op.offset,
                count: op.count,
                prefix_col: op.prefix_col,
                prefix_len: op.prefix_len,
                allow_projection_push_down: op.allow_projection_push_down,
                heavy_function_optimize: op.heavy_function_optimize,
            })),
            Self::HashAgg(op) => Self::HashAgg(own(|| PhysicalHashAgg {
                base: base_of(&op.base),
                agg_funcs: op.agg_funcs.clone(),
                group_by_items: op.group_by_items.clone(),
                mpp_run_mode: op.mpp_run_mode,
                mpp_partition_cols: op.mpp_partition_cols.clone(),
                enable_3_stage_distinct_agg: op.enable_3_stage_distinct_agg,
                enable_3_stage_multi_distinct_agg: op.enable_3_stage_multi_distinct_agg,
                tiflash_pre_agg_mode: op.tiflash_pre_agg_mode.clone(),
            })),
            Self::StreamAgg(op) => Self::StreamAgg(own(|| PhysicalStreamAgg {
                base: base_of(&op.base),
                agg_funcs: op.agg_funcs.clone(),
                group_by_items: op.group_by_items.clone(),
            })),
            Self::ShuffleReceiver(op) => Self::ShuffleReceiver(own(|| PhysicalShuffleReceiverStub {
                base: base_of(&op.base),
                data_source: op.data_source.clone(),
                receiver: tidb_goruntime::sync::Mutex::new(op.receiver.lock().unwrap().clone()),
            })),
            Self::Shuffle(op) => Self::Shuffle(own(|| PhysicalShuffle {
                base: base_of(&op.base),
                concurrency: op.concurrency,
                tails: op.tails.clone(),
                data_sources: op.data_sources.clone(),
                splitter_type: op.splitter_type,
                by_item_arrays: op.by_item_arrays.clone(),
            })),
            Self::UnionScan(op) => Self::UnionScan(own(|| PhysicalUnionScan {
                base: base_of(&op.base),
                conditions: op.conditions.clone(),
                handle_cols: op.handle_cols.clone(),
            })),
            Self::Window(op) => Self::Window(own(|| PhysicalWindow {
                base: base_of(&op.base),
                window_func_descs: op.window_func_descs.clone(),
                partition_by: op.partition_by.clone(),
                order_by: op.order_by.clone(),
                frame: op.frame.clone(),
                store_tp: op.store_tp,
            })),
            Self::Expand(op) => Self::Expand(own(|| expand::PhysicalExpand {
                base: base_of(&op.base),
                grouping_id_col: op.grouping_id_col.clone(),
                grouping_sets: op.grouping_sets.clone(),
                level_exprs: op.level_exprs.clone(),
                extra_grouping_col_names: op.extra_grouping_col_names.clone(),
            })),
        }
    }

    /// How many plan trees [`Self::deep_clone`] has copied in this process
    /// (a statement path that shares its plan copies none).
    #[must_use]
    pub fn deep_clone_count() -> u64 {
        DEEP_CLONES.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Copy-on-write access to a shared plan: `plan` itself when nothing else
    /// holds it, else a [`Self::deep_clone`] (no recursion) put in its place.
    /// A cached plan is rebuilt in place for each execution while the process
    /// list keeps the previous execution's tree only if someone still reads
    /// it (Go shares the plan pointer).
    pub fn make_unique(plan: &mut std::sync::Arc<Self>) -> &mut Self {
        if std::sync::Arc::get_mut(plan).is_none() {
            *plan = std::sync::Arc::new(plan.deep_clone());
        }
        std::sync::Arc::get_mut(plan).expect("a fresh copy is unique")
    }

    /// A deep copy of this subtree, built without recursion; see
    /// [`tidb_planner_core_operator_logicalop::LogicalPlan::deep_clone`]. This is what
    /// [`Self::clone_plan`] (Go `Clone`) should be reached through when the
    /// depth is not known to be small.
    #[must_use]
    pub fn deep_clone(&self) -> Self {
        DEEP_CLONES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        enum Step<'a> {
            Enter(&'a PhysicalPlan),
            Exit(&'a PhysicalPlan),
        }
        let mut work = vec![Step::Enter(self)];
        let mut done: Vec<Self> = Vec::new();
        while let Some(step) = work.pop() {
            match step {
                Step::Enter(node) => {
                    work.push(Step::Exit(node));
                    for child in node.children().iter().rev() {
                        work.push(Step::Enter(child));
                    }
                }
                Step::Exit(node) => {
                    let cloned_children = done.split_off(done.len() - node.children().len());
                    let mut copy = node.clone_shallow();
                    copy.set_children(cloned_children);
                    done.push(copy);
                }
            }
        }
        done.pop().unwrap_or_else(|| self.clone_shallow())
    }

    /// Visits every node in pre-order using an explicit stack.
    pub fn walk_preorder(&self, visitor: &mut impl FnMut(&Self)) {
        let mut stack = vec![self];
        while let Some(node) = stack.pop() {
            visitor(node);
            for child in node.children().iter().rev() {
                stack.push(child);
            }
        }
    }

    /// The number of nodes in this subtree, counted without recursion.
    #[must_use]
    pub fn plan_count(&self) -> usize {
        let mut count = 0;
        self.walk_preorder(&mut |_| count += 1);
        count
    }

    /// Tears the subtree down iteratively; see [`tidb_planner_core_operator_logicalop::LogicalPlan::dismantle`].
    pub fn dismantle(mut self) {
        let mut stack = Vec::new();
        loop {
            stack.append(&mut self.base_mut().take_children());
            match stack.pop() {
                Some(next) => self = next,
                None => break,
            }
        }
    }
}

/// The plans below `plan`. A shuffle's source counts as one: Go
/// `buildShuffle` puts the receiver in its place only while it builds the
/// executors, where [`shuffle::install_receivers`] has already done so.
fn children_and_shuffle_source(plan: &PhysicalPlan) -> impl Iterator<Item = &PhysicalPlan> {
    let source = match plan {
        PhysicalPlan::ShuffleReceiver(receiver) => Some(receiver.data_source.as_ref()),
        _ => None,
    };
    plan.children().iter().chain(source)
}

/// Go `coreusage.ExtractCorrelatedCols4PhysicalPlan`: collect the current
/// operator's correlated expressions and then every ordinary child. Reader
/// operators recurse into their pushed-down plan fields in their own
/// [`PhysicalPlan::extract_correlated_cols`] override.
#[must_use]
pub fn extract_correlated_cols_4_physical_plan(plan: &PhysicalPlan) -> Vec<CorrelatedColumn> {
    let mut result = plan.extract_correlated_cols();
    for child in children_and_shuffle_source(plan) {
        result.extend(extract_correlated_cols_4_physical_plan(child));
    }
    result
}

/// Go `ExtractOuterApplyCorrelatedCols` (`rule_decorrelate.go:59`): the
/// correlated columns of `plan` that an Apply above it binds, leaving out
/// those an Apply inside `plan` binds itself.
#[must_use]
pub fn extract_outer_apply_correlated_cols(plan: &PhysicalPlan) -> Vec<CorrelatedColumn> {
    extract_outer_apply_correlated_cols_helper(plan).0
}

fn extract_outer_apply_correlated_cols_helper(
    plan: &PhysicalPlan,
) -> (Vec<CorrelatedColumn>, Vec<Schema>) {
    let mut all_cor_cols = plan.extract_correlated_cols();
    let mut all_outer_schemas = Vec::new();
    let mut children: Vec<&PhysicalPlan> = children_and_shuffle_source(plan).collect();
    match plan {
        PhysicalPlan::Apply(apply) => {
            let outer = if apply.hash_join.inner_child_idx == 0 {
                plan.children().get(1)
            } else {
                plan.children().first()
            };
            if let Some(schema) = outer.and_then(PhysicalPlan::schema) {
                all_outer_schemas.push(schema.clone());
            }
        }
        PhysicalPlan::CTE(cte) => {
            children = std::iter::once(cte.seed_plan.as_ref())
                .chain(cte.recur_plan.as_deref())
                .collect();
        }
        _ => {}
    }
    for child in children {
        let (child_cor_cols, child_outer_schemas) = extract_outer_apply_correlated_cols_helper(child);
        all_cor_cols.extend(child_cor_cols);
        all_outer_schemas.extend(child_outer_schemas);
    }
    let result = all_cor_cols
        .into_iter()
        .filter(|cor_col| {
            !all_outer_schemas
                .iter()
                .any(|schema| schema.column_index(&cor_col.column) != -1)
        })
        .collect();
    (result, all_outer_schemas)
}

fn visit_expression_correlated_columns_mut(
    expression: &mut tidb_expr::expression::Expression,
    visitor: &mut impl FnMut(&mut CorrelatedColumn),
) {
    match expression {
        tidb_expr::expression::Expression::CorrelatedColumn(column) => visitor(column),
        tidb_expr::expression::Expression::ScalarFunction(function) => {
            for argument in &mut function.args {
                visit_expression_correlated_columns_mut(argument, visitor);
            }
        }
        tidb_expr::expression::Expression::Constant(constant) => {
            if let Some(expression) = constant.deferred_expr.as_deref_mut() {
                visit_expression_correlated_columns_mut(expression, visitor);
            }
        }
        _ => {}
    }
}

fn visit_physical_correlated_columns_mut(
    plan: &mut PhysicalPlan,
    visitor: &mut impl FnMut(&mut CorrelatedColumn),
) {
    fn expressions(
        values: &mut [tidb_expr::expression::Expression],
        visitor: &mut impl FnMut(&mut CorrelatedColumn),
    ) {
        for expression in values {
            visit_expression_correlated_columns_mut(expression, visitor);
        }
    }

    fn scalar_functions(
        values: &mut [tidb_expr::expression::SharedScalarFunction],
        visitor: &mut impl FnMut(&mut CorrelatedColumn),
    ) {
        for function in values {
            for argument in &mut function.args {
                visit_expression_correlated_columns_mut(argument, visitor);
            }
        }
    }

    fn hash_join(join: &mut PhysicalHashJoin, visitor: &mut impl FnMut(&mut CorrelatedColumn)) {
        scalar_functions(&mut join.equal_conditions, visitor);
        scalar_functions(&mut join.na_equal_conditions, visitor);
        expressions(&mut join.left_conditions, visitor);
        expressions(&mut join.right_conditions, visitor);
        expressions(&mut join.other_conditions, visitor);
    }

    fn aggregation(
        functions: &mut [tidb_expression_aggregation::AggFuncDesc],
        group_by: &mut [tidb_expr::expression::Expression],
        visitor: &mut impl FnMut(&mut CorrelatedColumn),
    ) {
        expressions(group_by, visitor);
        for function in functions {
            expressions(&mut function.base.args, visitor);
        }
    }

    match plan {
        PhysicalPlan::Selection(op) => expressions(&mut op.conditions, visitor),
        PhysicalPlan::UnionScan(op) => expressions(&mut op.conditions, visitor),
        PhysicalPlan::Projection(op) => expressions(&mut op.exprs, visitor),
        PhysicalPlan::Expand(op) => {
            for grouping_set in op.grouping_sets.iter_mut() {
                for grouping_exprs in grouping_set.iter_mut() {
                    expressions(grouping_exprs, visitor);
                }
            }
            for level in &mut op.level_exprs {
                expressions(level, visitor);
            }
        }
        PhysicalPlan::HashJoin(op) => hash_join(op, visitor),
        PhysicalPlan::MergeJoin(op) => {
            expressions(&mut op.left_conditions, visitor);
            expressions(&mut op.right_conditions, visitor);
            expressions(&mut op.other_conditions, visitor);
        }
        PhysicalPlan::IndexJoin(op) => {
            expressions(&mut op.left_conditions, visitor);
            expressions(&mut op.right_conditions, visitor);
            expressions(&mut op.other_conditions, visitor);
        }
        PhysicalPlan::IndexHashJoin(hash) => {
            let op = &mut hash.physical_index_join;
            expressions(&mut op.left_conditions, visitor);
            expressions(&mut op.right_conditions, visitor);
            expressions(&mut op.other_conditions, visitor);
        }
        PhysicalPlan::Sort(op) => {
            for item in &mut op.by_items {
                visit_expression_correlated_columns_mut(&mut item.expr, visitor);
            }
        }
        PhysicalPlan::Apply(op) => {
            hash_join(&mut op.hash_join, visitor);
            for column in &mut op.outer_schema {
                visitor(column);
            }
        }
        PhysicalPlan::TableScan(op) => {
            expressions(&mut op.access_condition, visitor);
            expressions(&mut op.late_materialization_filter_condition, visitor);
        }
        PhysicalPlan::IndexScan(op) => expressions(&mut op.access_condition, visitor),
        PhysicalPlan::TableReader(op) => {
            if let Some(plan) = op.table_plan.as_deref_mut() {
                visit_physical_correlated_columns_mut(plan, visitor);
            }
        }
        PhysicalPlan::IndexReader(op) => {
            if let Some(plan) = op.index_plan.as_deref_mut() {
                visit_physical_correlated_columns_mut(plan, visitor);
            }
        }
        PhysicalPlan::IndexLookUpReader(op) => {
            if let Some(plan) = op.table_plan.as_deref_mut() {
                visit_physical_correlated_columns_mut(plan, visitor);
            }
            if let Some(plan) = op.index_plan.as_deref_mut() {
                visit_physical_correlated_columns_mut(plan, visitor);
            }
        }
        PhysicalPlan::IndexMergeReader(op) => {
            if let Some(plan) = op.table_plan.as_deref_mut() {
                visit_physical_correlated_columns_mut(plan, visitor);
            }
            for plan in &mut op.partial_plans_raw {
                visit_physical_correlated_columns_mut(plan, visitor);
            }
        }
        PhysicalPlan::TopN(op) => {
            for item in &mut op.by_items {
                visit_expression_correlated_columns_mut(&mut item.expr, visitor);
            }
        }
        PhysicalPlan::HashAgg(op) => {
            let op = &mut **op;
            aggregation(&mut op.agg_funcs, &mut op.group_by_items, visitor);
        }
        PhysicalPlan::StreamAgg(op) => {
            let op = &mut **op;
            aggregation(&mut op.agg_funcs, &mut op.group_by_items, visitor);
        }
        PhysicalPlan::Window(op) => {
            for function in &mut op.window_func_descs {
                expressions(&mut function.base.args, visitor);
            }
            if let Some(frame) = &mut op.frame {
                for bound in frame.start.iter_mut().chain(frame.end.iter_mut()) {
                    expressions(&mut bound.calc_funcs, visitor);
                    expressions(&mut bound.compare_cols, visitor);
                }
            }
        }
        PhysicalPlan::CTE(op) => {
            visit_physical_correlated_columns_mut(&mut op.seed_plan, visitor);
            if let Some(recursive) = op.recur_plan.as_deref_mut() {
                visit_physical_correlated_columns_mut(recursive, visitor);
            }
        }
        PhysicalPlan::ShuffleReceiver(op) => visit_physical_correlated_columns_mut(&mut op.data_source, visitor),
        _ => {}
    }
    for child in plan.base_mut().children_mut() {
        visit_physical_correlated_columns_mut(child, visitor);
    }
}

/// Go `coreusage.ExtractCorColumnsBySchema4PhysicalPlan`: collect the inner
/// plan's correlated columns, allocate one shared datum cell per matching
/// outer-schema position, point every occurrence at that cell, and resolve
/// the returned correlated columns to their outer-row offsets.
pub fn extract_cor_columns_by_schema_4_physical_plan(
    plan: &mut PhysicalPlan,
    schema: &Schema,
) -> Vec<CorrelatedColumn> {
    let extracted = extract_correlated_cols_4_physical_plan(plan);
    let mut slots: Vec<Option<CorrelatedColumn>> = vec![None; schema.len()];
    let mut bindings = std::collections::BTreeMap::new();
    for correlated in extracted {
        let index = schema.column_index(&correlated.column);
        if index < 0 {
            continue;
        }
        let index = usize::try_from(index).expect("a schema position is non-negative");
        if slots[index].is_none() {
            let binding = CorrelatedColumn::binding();
            let mut column = schema.columns[index].clone();
            column.index = i64::try_from(index).expect("a schema length fits in i64");
            bindings.insert(column.unique_id, binding.clone());
            slots[index] = Some(CorrelatedColumn {
                column,
                data: Some(binding),
            });
        }
    }
    visit_physical_correlated_columns_mut(plan, &mut |correlated| {
        if let Some(binding) = bindings.get(&correlated.column.unique_id) {
            correlated.data = Some(binding.clone());
        }
    });
    slots.into_iter().flatten().collect()
}

pub mod expand;


/// Clone eligibility for an independently owned Apply worker executor tree.
/// Go `SafeClone`: the `%T doesn't support cloning` error of the first
/// operator, in Go's clone order (an operator, its children, then a CTE's
/// seed and recursive plans), whose type implements no `Clone`.
///
/// # Errors
///
/// Go's clone error text.
pub fn safe_clone(plan: &PhysicalPlan) -> Result<(), String> {
    let uncloneable = match plan {
        PhysicalPlan::Shuffle(_) => "PhysicalShuffle",
        PhysicalPlan::ShuffleReceiver(_) => "PhysicalShuffleReceiverStub",
        PhysicalPlan::TableSample(_) => "PhysicalTableSample",
        PhysicalPlan::MemTable(_) => "PhysicalMemTable",
        PhysicalPlan::TableDual(_) => "PhysicalTableDual",
        PhysicalPlan::NominalSort(_) => "NominalSort",
        PhysicalPlan::Show(_) => "PhysicalShow",
        PhysicalPlan::ShowDDLJobs(_) => "PhysicalShowDDLJobs",
        PhysicalPlan::Lock(_) => "PhysicalLock",
        PhysicalPlan::PointGet(_) => "PointGetPlan",
        PhysicalPlan::BatchPointGet(_) => "BatchPointGetPlan",
        PhysicalPlan::IndexMergeReader(_) => "PhysicalIndexMergeReader",
        PhysicalPlan::UnionScan(_) => "PhysicalUnionScan",
        PhysicalPlan::Dml(dml) => dml.go_operator.as_str(),
        // Go's `PhysicalCTETable.Init` sets no `Self`, so the base `Clone`
        // formats a nil `%T`.
        PhysicalPlan::CTETable(_) => return Err("<nil> doesn't support cloning".to_owned()),
        _ => {
            plan.children().iter().try_for_each(safe_clone)?;
            if let PhysicalPlan::CTE(cte) = plan {
                safe_clone(&cte.seed_plan)?;
                if let Some(recursive) = &cte.recur_plan {
                    safe_clone(recursive)?;
                }
            }
            return Ok(());
        }
    };
    Err(format!("*physicalop.{uncloneable} doesn't support cloning"))
}

/// Clone every correlated binding cell once, preserving internal aliasing
/// while isolating nested Apply owners. External bindings start at the current
/// datum; the worker builder then rebinds its own outer schema to fresh cells.
pub fn clone_for_apply_worker(plan: &PhysicalPlan) -> PhysicalPlan {
    let mut cloned = plan.deep_clone();
    let mut bindings = std::collections::HashMap::new();
    visit_physical_correlated_columns_mut(&mut cloned, &mut |column| {
        if let Some(old) = &column.data {
            let identity = std::sync::Arc::as_ptr(old).addr();
            let binding = bindings.entry(identity).or_insert_with(|| {
                std::sync::Arc::new(tidb_goruntime::sync::RwLock::new(
                    old.read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .clone(),
                ))
            });
            column.data = Some(binding.clone());
        }
    });
    cloned
}

/// Bind correlated expressions owned by Apply filters/Joiner to the same
/// execution-local cells as that worker's inner physical tree.
pub fn rebind_apply_worker_expressions(
    expressions: &mut [tidb_expr::expression::Expression],
    columns: &[CorrelatedColumn],
) {
    for expression in expressions {
        visit_expression_correlated_columns_mut(expression, &mut |correlation| {
            if let Some(column) = columns
                .iter()
                .find(|column| column.column.unique_id == correlation.column.unique_id)
            {
                correlation.data.clone_from(&column.data);
            }
        });
    }
}

static DEEP_CLONES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
