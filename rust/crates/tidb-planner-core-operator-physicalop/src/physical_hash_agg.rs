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

//! Go `pkg/planner/core/operator/physicalop/physical_hash_agg.go`.

use tidb_expression_aggregation::{names, AggFuncDesc, AggFunctionMode};
use tidb_hack::shared::Shared;
use tidb_planner_core_base::PlanIdAllocator;
use tidb_planner_core_operator_logicalop::LogicalAggregation;
use tidb_planner_property::stats_info::StatsInfo;
use tidb_planner_property::{choose_partition_keys, MppPartitionType, PhysicalProperty, TaskType};

use crate::base_physical_agg::{admit_index_join_prop_for_agg, AggMppRunMode};
use crate::enforce::push_down_reporter;
use crate::exhaust_context::ExhaustContext;
use crate::final_mode_agg::{check_can_push_down_to_mpp, contains_max_min_count_agg};
use crate::{BasePhysicalPlan, PhysicalPlan, PlanBox};

/// Go `physicalop.PhysicalHashAgg` (`physical_hash_agg.go:33`), the
/// aggregate descriptors, grouping expressions, and MPP run contract.
#[derive(Clone, Debug, Default)]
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
    /// Go `PhysicalHashAgg.TiflashPreAggMode`, set when the aggregate is
    /// attached: only a partial aggregate below an exchange has one.
    pub tiflash_pre_agg_mode: String,
}

/// Go `NewPhysicalHashAgg`, with the schema its callers set.
fn new_physical_hash_agg(
    la: &LogicalAggregation,
    new_stats: Option<Shared<StatsInfo>>,
    child_prop: PhysicalProperty,
    allocator: &PlanIdAllocator,
) -> PhysicalHashAgg {
    let mut base =
        BasePhysicalPlan::init(allocator, "HashAgg", la.base.base.query_block_offset(), new_stats, vec![Some(child_prop)]);
    base.base.set_schema_shared(la.base.base.schema_shared().cloned());
    PhysicalHashAgg {
        base,
        agg_funcs: la.agg_funcs.clone(),
        group_by_items: la.group_by_items.clone(),
        ..PhysicalHashAgg::default()
    }
}

/// Go `getHashAggs`: a hash aggregate promises no order; one candidate per
/// task type its child may answer with, the MPP ones by
/// [`try_to_get_mpp_hash_aggs`].
#[must_use]
pub fn get_hash_aggs(
    la: &LogicalAggregation,
    prop: &PhysicalProperty,
    prefer_agg_type: u32,
    ctx: &ExhaustContext<'_>,
) -> Vec<PhysicalPlan> {
    if !prop.is_sort_item_empty() {
        return Vec::new();
    }
    let can_push_down_to_mpp = ctx.should_check_tiflash_push_down(la.base.has_tiflash())
        && check_can_push_down_to_mpp(&la.agg_funcs, &la.group_by_items, ctx.sctx.expr_pushdown_blacklist(), &push_down_reporter(Some(ctx.sctx)));
    if prop.task_tp == TaskType::Mpp && !can_push_down_to_mpp {
        return Vec::new();
    }
    // lift the recursive check of canPushToCop(tiFlash)
    let can_push_down_to_mpp = can_push_down_to_mpp && ctx.mpp_allowed;
    if !can_push_down_to_mpp {
        // The message of the last hint is the one reported.
        for (hint, name) in [
            (tidb_hint::PREFER_MPP_2_PHASE_AGG, "MPP_2PHASE_AGG"),
            (tidb_hint::PREFER_MPP_1_PHASE_AGG, "MPP_1PHASE_AGG"),
        ] {
            if prefer_agg_type & hint != 0 {
                ctx.set_hint_warning(&format!(
                    "The agg can not push down to the MPP side, the {name}() hint is invalid"
                ));
                break;
            }
        }
    }
    let task_types: &[TaskType] = if prop.is_flash_prop() {
        &[TaskType::Mpp]
    } else if prop.no_cop_push_down {
        // aggregation has a special case that it can be pushed down to TiKV which is indicated by the prop.NoCopPushDown
        &[TaskType::Root, TaskType::Mpp]
    } else {
        &[TaskType::CopSingleRead, TaskType::CopMultiRead, TaskType::Root, TaskType::Mpp]
    };
    // Go sizes the list by `GetAllPossibleChildTaskTypes`.
    let mut hash_aggs = Vec::with_capacity(task_types.len() + 2);
    for &task_tp in task_types {
        if task_tp == TaskType::Mpp {
            // Go `admitIndexJoinTypes`: an index join's runtime property
            // reaches root and cop tasks only.
            if can_push_down_to_mpp && prop.index_join_prop.is_none() {
                hash_aggs.extend(try_to_get_mpp_hash_aggs(la, prop, prefer_agg_type, ctx));
            }
            continue;
        }
        let child_prop = PhysicalProperty {
            task_tp,
            expected_cnt: f64::MAX,
            cte_producer_status: prop.cte_producer_status,
            no_cop_push_down: prop.no_cop_push_down,
            // mainly to fill indexJoinProp to childProp.
            index_join_prop: admit_index_join_prop_for_agg(prop, la),
            ..PhysicalProperty::default()
        };
        let agg = new_physical_hash_agg(la, ctx.scale_by_expect_cnt(&la.base, prop), child_prop, ctx.allocator);
        hash_aggs.push(PhysicalPlan::HashAgg(PlanBox::new(agg)));
    }
    hash_aggs
}

/// Go `tryToGetMppHashAggs`.
fn try_to_get_mpp_hash_aggs(
    la: &LogicalAggregation,
    prop: &PhysicalProperty,
    prefer_agg_type: u32,
    ctx: &ExhaustContext<'_>,
) -> Vec<PhysicalPlan> {
    if !prop.is_sort_item_empty()
        || !matches!(prop.task_tp, TaskType::Root | TaskType::Mpp)
        || prop.mpp_partition_tp == MppPartitionType::Broadcast
    {
        return Vec::new();
    }
    // Is this aggregate a final stage aggregate?
    // Final agg can't be split into multi-stage aggregate
    let has_final_agg = la.agg_funcs.first().is_some_and(|function| function.mode == AggFunctionMode::Final);
    let contains_max_min_count = contains_max_min_count_agg(&la.agg_funcs);
    let mpp_agg = |child_prop: PhysicalProperty, mpp_run_mode: AggMppRunMode| PhysicalHashAgg {
        mpp_run_mode,
        ..new_physical_hash_agg(la, ctx.scale_by_expect_cnt(&la.base, prop), child_prop, ctx.allocator)
    };
    let any_partition = || PhysicalProperty {
        task_tp: TaskType::Mpp,
        expected_cnt: f64::MAX,
        cte_producer_status: prop.cte_producer_status,
        no_cop_push_down: prop.no_cop_push_down,
        ..PhysicalProperty::default()
    };
    let mut hash_aggs = Vec::with_capacity(3);
    if !la.group_by_items.is_empty() {
        let mut partition_cols = la.get_potential_partition_keys();
        // trying to match the required partitions.
        match prop.mpp_partition_tp {
            MppPartitionType::Any => {}
            MppPartitionType::Hash => match prop.is_subset_of(&partition_cols) {
                // partition key required by upper layer is subset of current layout.
                Some(matches) if !matches.is_empty() => {
                    partition_cols = choose_partition_keys(&partition_cols, &matches);
                }
                _ => return Vec::new(),
            },
            _ => return Vec::new(),
        }
        // 1-phase agg
        // If there are no available partition cols, but still have group by items, that means group by items are all expressions or constants.
        // To avoid mess, we don't do any one-phase aggregation in this case.
        // If this is a skew distinct group agg, skip generating 1-phase agg, because skew data will cause performance issue
        if !partition_cols.is_empty() {
            tidb_variable::relevant_opt::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_SKEW_DISTINCT_AGG);
        }
        if !partition_cols.is_empty() && !ctx.sctx.enable_skew_distinct_agg() {
            let child_prop = PhysicalProperty {
                mpp_partition_tp: MppPartitionType::Hash,
                mpp_partition_cols: partition_cols.clone(),
                can_add_enforcer: true,
                ..any_partition()
            };
            let mut agg = mpp_agg(child_prop, AggMppRunMode::Mpp1Phase);
            final_agg_adjust(&mut agg.agg_funcs);
            if valid_mpp_agg(&agg.agg_funcs) {
                hash_aggs.push(agg);
            }
        }
        // Final agg and max_count/min_count can't be split into multi-stage aggregate, so exit early.
        if has_final_agg || contains_max_min_count {
            return hash_aggs.into_iter().map(|agg| PhysicalPlan::HashAgg(PlanBox::new(agg))).collect();
        }
        // 2-phase agg
        // no partition property down, record partition cols inside agg itself, enforce shuffler latter.
        let mut agg = mpp_agg(any_partition(), AggMppRunMode::Mpp2Phase);
        agg.mpp_partition_cols = partition_cols;
        if valid_mpp_agg(&agg.agg_funcs) {
            hash_aggs.push(agg);
        }
        // agg runs on TiDB with a partial agg on TiFlash if possible
        if prop.task_tp == TaskType::Root {
            hash_aggs.push(mpp_agg(any_partition(), AggMppRunMode::MppTiDB));
        }
    } else if !has_final_agg {
        // mpp scalar mode means the data will be pass through to only one tiFlash node at last.
        let mode = if la.has_distinct() || la.has_order_by() || contains_max_min_count {
            AggMppRunMode::MppScalar
        } else {
            AggMppRunMode::MppTiDB
        };
        hash_aggs.push(mpp_agg(any_partition(), mode));
    }

    // handle MPP Agg hints
    if prefer_agg_type & tidb_hint::PREFER_MPP_1_PHASE_AGG != 0 {
        hash_aggs.retain(|agg| agg.mpp_run_mode == AggMppRunMode::Mpp1Phase);
    } else if prefer_agg_type & tidb_hint::PREFER_MPP_2_PHASE_AGG != 0 {
        hash_aggs.retain(|agg| agg.mpp_run_mode == AggMppRunMode::Mpp2Phase);
    }
    hash_aggs.into_iter().map(|agg| PhysicalPlan::HashAgg(PlanBox::new(agg))).collect()
}

/// Go `tryToGetMppHashAggs`' `finalAggAdjust`: a final COUNT becomes a SUM
/// of the partial counts; TiDB tells the mode itself, TiFlash does not.
fn final_agg_adjust(agg_funcs: &mut [AggFuncDesc]) {
    for function in agg_funcs {
        if function.mode == AggFunctionMode::Final && function.name() == names::COUNT {
            let return_type = function.base.ret_type.clone();
            function.base.name = names::SUM.into();
            function.has_distinct = false;
            function.order_by_items.clear();
            function.base.type_infer_4_final_count(&return_type);
        }
    }
}

/// Go `tryToGetMppHashAggs`' `validMppAgg`: TiFlash runs the functions of one
/// aggregate all final or all not.
fn valid_mpp_agg(agg_funcs: &[AggFuncDesc]) -> bool {
    let is_final_agg =
        |function: &AggFuncDesc| matches!(function.mode, AggFunctionMode::Final | AggFunctionMode::Complete);
    agg_funcs
        .split_first()
        .is_some_and(|(first, rest)| rest.iter().all(|function| is_final_agg(function) == is_final_agg(first)))
}
