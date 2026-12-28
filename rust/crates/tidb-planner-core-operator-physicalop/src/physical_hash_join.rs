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

//! Go `pkg/planner/core/operator/physicalop/physical_hash_join.go`.

use tidb_datatype::Datum;
use tidb_expr::column::Column;
use tidb_expr::expression::{Expression, SharedScalarFunction};
use tidb_hack::shared::Shared;
use tidb_kv::store_type::StoreType;
use tidb_planner_core_base::LogicalJoinType;
use tidb_planner_core_operator_logicalop::LogicalJoin;
use tidb_planner_property::stats_info::StatsInfo;
use tidb_planner_property::PhysicalProperty;

use crate::exhaust_context::ExhaustContext;
use crate::{base_physical_join_memory_usage, runtime_filter, BasePhysicalPlan};

/// Go `CanUseHashJoinV2`: capability, not query size or workload. Go's switch
/// leaves a full outer join on V1.
#[must_use]
pub fn can_use_hash_join_v2(
    join_type: LogicalJoinType,
    left_join_keys: &[Column],
    is_null_eq: &[bool],
    has_na_join_keys: bool,
) -> bool {
    if !is_ga_for_hash_join_v2(join_type, left_join_keys, is_null_eq, has_na_join_keys)
        && !tidb_executor_join_joinversion::use_hash_join_v2_for_non_ga_join()
    {
        return false;
    }
    // Neither a null aware join, nor a cross join, nor NullEQ is supported yet.
    join_type != LogicalJoinType::FullOuter
        && !has_na_join_keys
        && !left_join_keys.is_empty()
        && !is_null_eq.contains(&true)
}

/// Go `IsGAForHashJoinV2`.
fn is_ga_for_hash_join_v2(
    join_type: LogicalJoinType,
    left_join_keys: &[Column],
    is_null_eq: &[bool],
    has_na_join_keys: bool,
) -> bool {
    !has_na_join_keys
        && !left_join_keys.is_empty()
        && !is_null_eq.contains(&true)
        && matches!(
            join_type,
            LogicalJoinType::Inner
                | LogicalJoinType::LeftOuter
                | LogicalJoinType::RightOuter
                | LogicalJoinType::Semi
                | LogicalJoinType::AntiSemi
        )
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
    pub left_join_keys: Vec<Column>,
    /// Go `BasePhysicalJoin.RightJoinKeys`.
    pub right_join_keys: Vec<Column>,
    /// Go `BasePhysicalJoin.IsNullEQ`, aligned with the join keys.
    pub is_null_eq: Vec<bool>,
    /// Go `PhysicalHashJoin.EqualConditions`, retained as expressions in
    /// addition to the derived hash keys because Apply evaluates them against
    /// the merged child schema.
    pub equal_conditions: Vec<SharedScalarFunction>,
    /// Go `PhysicalHashJoin.NAEqualConditions`.
    pub na_equal_conditions: Vec<SharedScalarFunction>,
    /// Go `BasePhysicalJoin.LeftConditions`.
    pub left_conditions: Vec<Expression>,
    /// Go `BasePhysicalJoin.RightConditions`.
    pub right_conditions: Vec<Expression>,
    /// Go `BasePhysicalJoin.OtherConditions`.
    pub other_conditions: Vec<Expression>,
    /// Go `BasePhysicalJoin.DefaultValues`, used to pad the inner side of an
    /// outer join when the planner supplied non-NULL defaults.
    pub default_values: Vec<Datum>,
    /// Go `StoreTp`: TiFlash for a join an MPP task runs.
    pub store_tp: StoreType,
    /// Go `MppShuffleJoin`: an MPP join whose sides are hash-exchanged
    /// rather than one side broadcast.
    pub mpp_shuffle_join: bool,
    /// Go `runtimeFilterList`: the filters built from this join's build side.
    pub runtime_filter_list: Vec<runtime_filter::RuntimeFilter>,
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
            store_tp: StoreType::TiKv,
            mpp_shuffle_join: false,
            runtime_filter_list: Vec::new(),
        }
    }
}

/// Go `NewPhysicalHashJoin`, with the schema its callers set.
#[must_use]
pub fn new_physical_hash_join(
    p: &LogicalJoin,
    inner_idx: usize,
    use_outer_to_build: bool,
    new_stats: Option<Shared<StatsInfo>>,
    child_props: [PhysicalProperty; 2],
    ctx: &ExhaustContext<'_>,
) -> PhysicalHashJoin {
    let (left_join_keys, right_join_keys, is_null_eq, _) = p.get_join_keys();
    let mut base = BasePhysicalPlan::init(
        ctx.allocator,
        "HashJoin",
        p.base.base.query_block_offset(),
        new_stats,
        child_props.into_iter().map(Some).collect(),
    );
    base.base.set_schema_shared(p.base.base.schema_shared().cloned());
    PhysicalHashJoin {
        base,
        concurrency: ctx.hash_join_concurrency,
        join_type: p.join_type,
        inner_child_idx: inner_idx,
        use_outer_to_build,
        left_join_keys,
        right_join_keys,
        is_null_eq,
        equal_conditions: p.equal_conditions.clone(),
        na_equal_conditions: p.na_eq_conditions.clone(),
        left_conditions: p.left_conditions.clone(),
        right_conditions: p.right_conditions.clone(),
        other_conditions: p.other_conditions.clone(),
        default_values: p.default_values.clone(),
        ..PhysicalHashJoin::default()
    }
}

impl PhysicalHashJoin {
    /// Go `PhysicalHashJoin.CanUseHashJoinV2`.
    #[must_use]
    pub fn can_use_hash_join_v2(&self) -> bool {
        can_use_hash_join_v2(self.join_type, &self.left_join_keys, &self.is_null_eq, !self.na_equal_conditions.is_empty())
    }

    /// Go `physicalop.IsGAForHashJoinV2` of this join.
    #[must_use]
    pub fn is_ga_for_hash_join_v2(&self) -> bool {
        is_ga_for_hash_join_v2(self.join_type, &self.left_join_keys, &self.is_null_eq, !self.na_equal_conditions.is_empty())
    }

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
