// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `pkg/planner/core/exhaust_physical_plans.go`: the physical plans a
//! logical operator may become under a required property, and an index join's
//! inner side: the scan a DataSource answers an `IndexJoinProp` with. The ranges come from the join
//! keys (`index_join_path.go`), the row counts from the join's own estimate
//! of the rows one outer row meets.

use std::sync::Arc;

use tidb_hint::join_hint_flags;
use tidb_model::TableInfoHolder;
use tidb_expr::column::Column;
use tidb_expr::expression::{Expression, SharedConditions};
use tidb_planner_cardinality::derive_stats::{
    estimate_cols_ndv_with_matched_len_and_skew_ratio, ScaleByExpectCnt, StatsInfoScale,
};
use tidb_planner_core_base::{LogicalJoinType, PlanError};
use tidb_planner_core_operator_logicalop::data_source::{index_covers_condition, TableScanPenaltyInput};
use tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableScanKind;
use tidb_planner_core_operator_logicalop::{DataSource, LogicalApply, LogicalJoin, LogicalPlan};
use tidb_planner_core_operator_physicalop::enforce::get_expr_ctx;
use tidb_planner_core_operator_physicalop::expand::exhaust_physical_plans_4_logical_expand;
use tidb_planner_core_operator_physicalop::pushdown::split_large_in_list_filters_for_index_join_probe;
use tidb_planner_core_operator_physicalop::range_rebuild::PointRangeRebuild;
use tidb_planner_core_operator_physicalop::task::{CopTask, IndexJoinInfo, Task};
use tidb_planner_core_operator_physicalop::{
    calc_child_expected_cnt, can_use_hash_join_v2, exhaust_physical_plans_4_logical_aggregation,
    exhaust_physical_plans_4_logical_cte, exhaust_physical_plans_4_logical_limit,
    exhaust_physical_plans_4_logical_lock, exhaust_physical_plans_4_logical_max_one_row,
    exhaust_physical_plans_4_logical_partition_union_all, exhaust_physical_plans_4_logical_projection,
    exhaust_physical_plans_4_logical_selection, exhaust_physical_plans_4_logical_sequence,
    exhaust_physical_plans_4_logical_sort, exhaust_physical_plans_4_logical_top_n,
    exhaust_physical_plans_4_logical_union_all, exhaust_physical_plans_4_logical_union_scan,
    exhaust_physical_plans_4_logical_window, get_merge_join, new_physical_hash_join, should_skip_hash_join,
    BasePhysicalPlan, ExhaustContext, PhysicalApply, PhysicalHashJoin, PhysicalIndexHashJoin, PhysicalIndexJoin,
    PhysicalPlan, PlanBox,
};
use tidb_planner_property::stats_info::{HistCollExt, StatsInfo};
use tidb_planner_property::task_type::TaskType;
use tidb_planner_property::{IndexJoinRuntimeProp, MppPartitionType, PhysicalPropMatchResult, PhysicalProperty};
use tidb_planner_util::path::AccessPath;
use tidb_ranger::types::{Ranges, SharedRanges};

use super::dispatch::DispatchContext;
use super::index_join_path::{
    get_best_index_join_path_result_by_prop, index_join_int_pk_range_info, IndexJoinPathResult,
};
use super::match_property::match_property;
use super::mpp_join::{
    can_try_mpp_join_for_join, has_mpp_join_hints, is_join_hint_supported_in_mpp_mode, prefer_mpp_bcj,
    try_to_get_mpp_hash_join,
};
use super::scan::{
    add_pushed_down_selection_4_physical_index_scan, add_pushed_down_selection_4_physical_table_scan,
    append_common_handle_cols, append_extra_handle_col, new_lookup_table_scan, new_physical_index_scan,
    new_physical_table_scan, table_descriptor, IndexScanFilters,
};

/// Go `exhaustPhysicalPlans`: the physical plans `plan` may become under
/// `prop`, in slices the search compares one after the other, and whether a
/// hint can work with `prop` (Go's `hintWorksWithProp`): when it can not, the
/// caller enumerates again with an enforced order.
pub(super) fn exhaust_physical_plans(
    plan: &LogicalPlan,
    prop: &PhysicalProperty,
    ctx: &DispatchContext<'_>,
) -> Result<(Vec<Vec<PhysicalPlan>>, bool), PlanError> {
    let exhaust_ctx = &ctx.exhaust_context();
    let (plans, hint_can_work) = match plan {
        LogicalPlan::Selection(op) => (exhaust_physical_plans_4_logical_selection(op, prop, exhaust_ctx), true),
        LogicalPlan::Projection(op) => (exhaust_physical_plans_4_logical_projection(op, prop, exhaust_ctx), true),
        LogicalPlan::Sort(op) => (exhaust_physical_plans_4_logical_sort(op, prop, exhaust_ctx), true),
        LogicalPlan::Limit(op) => (exhaust_physical_plans_4_logical_limit(op, prop, exhaust_ctx), true),
        LogicalPlan::UnionScan(op) => (exhaust_physical_plans_4_logical_union_scan(op, prop, exhaust_ctx), true),
        LogicalPlan::Lock(op) => (exhaust_physical_plans_4_logical_lock(op, prop, exhaust_ctx), true),
        LogicalPlan::MaxOneRow(op) => (exhaust_physical_plans_4_logical_max_one_row(op, prop, exhaust_ctx), true),
        LogicalPlan::UnionAll(op) => (exhaust_physical_plans_4_logical_union_all(op, prop, exhaust_ctx), true),
        LogicalPlan::PartitionUnionAll(op) => {
            (exhaust_physical_plans_4_logical_partition_union_all(op, prop, exhaust_ctx), true)
        }
        LogicalPlan::Sequence(op) => (exhaust_physical_plans_4_logical_sequence(op, prop, exhaust_ctx), true),
        LogicalPlan::CTE(op) => (exhaust_physical_plans_4_logical_cte(op, prop, exhaust_ctx), true),
        LogicalPlan::Window(op) => (exhaust_physical_plans_4_logical_window(op, prop, exhaust_ctx), true),
        LogicalPlan::Expand(op) => exhaust_physical_plans_4_logical_expand(op, prop, exhaust_ctx),
        LogicalPlan::Aggregation(op) => exhaust_physical_plans_4_logical_aggregation(op, prop, exhaust_ctx),
        LogicalPlan::TopN(op) => return Ok(exhaust_physical_plans_4_logical_top_n(op, prop, exhaust_ctx)),
        LogicalPlan::Join(op) => match without_conflicting_mpp_hints(op, ctx) {
            Some(unhinted) => exhaust_physical_plans_4_logical_join(&unhinted, prop, ctx),
            None => exhaust_physical_plans_4_logical_join(plan, prop, ctx),
        },
        LogicalPlan::Apply(op) => (exhaust_physical_plans_4_logical_apply(op, prop, ctx), true),
        other => {
            return Err(PlanError::internal(format!(
                "exhaustPhysicalPlans over {} is not ported to the dispatcher",
                other.tp()
            )));
        }
    };
    Ok((vec![plans], hint_can_work))
}

/// The head of Go's `exhaustPhysicalPlans4LogicalJoin`: an MPP join hint next
/// to a join method MPP does not run makes every hint of the join invalid. Go
/// clears `PreferJoinType` for good; this answers the join without its hints.
fn without_conflicting_mpp_hints(p: &LogicalJoin, ctx: &DispatchContext<'_>) -> Option<LogicalPlan> {
    if is_join_hint_supported_in_mpp_mode(p.prefer_join_type) || !has_mpp_join_hints(p.prefer_join_type) {
        return None;
    }
    let ctx = ctx.exhaust_context();
    if ctx.reset_hints(p.base.base.id()) {
        ctx.set_hint_warning(
            "The MPP join hints are in conflict, and you can only specify join method hints that are currently supported by MPP mode now",
        );
    }
    Some(LogicalPlan::Join(Box::new(LogicalJoin { prefer_join_type: 0, ..p.clone() })))
}

/// Go `exhaustPhysicalPlans4LogicalJoin`: "If a hint is given and can not
/// work", the second answer is false. `plan` is a `LogicalPlan::Join`.
fn exhaust_physical_plans_4_logical_join(
    plan: &LogicalPlan,
    prop: &PhysicalProperty,
    ctx: &DispatchContext<'_>,
) -> (Vec<PhysicalPlan>, bool) {
    let LogicalPlan::Join(p) = plan else {
        unreachable!("the plan is a join");
    };
    let exhaust_ctx = &ctx.exhaust_context();
    if !is_join_hint_supported_in_mpp_mode(p.prefer_join_type) {
        exhaust_ctx.raise_warning_when_mpp_enforced(
            "MPP mode may be blocked because you have used hint to specify a join algorithm which is not supported by mpp now.",
        );
        if prop.is_flash_prop() {
            return (Vec::new(), false);
        }
    }
    if prop.mpp_partition_tp == MppPartitionType::Broadcast {
        return (Vec::new(), false);
    }
    let mut joins = Vec::with_capacity(8);
    // we lift the p.canPushToCop(tiFlash) check here, because we want to generate all the plans to be decided by the attachment layer.
    if prop.index_join_prop.is_none() {
        if can_try_mpp_join_for_join(plan, ctx) {
            if has_mpp_join_hints(p.prefer_join_type) {
                // Both shapes; the attachment picks the hinted one.
                joins.extend(try_to_get_mpp_hash_join(p, plan, prop, true, p.prefer_join_type, ctx));
                joins.extend(try_to_get_mpp_hash_join(p, plan, prop, false, p.prefer_join_type, ctx));
            } else {
                let use_bcj = prefer_mpp_bcj(p, plan, ctx);
                joins.extend(try_to_get_mpp_hash_join(p, plan, prop, use_bcj, p.prefer_join_type, ctx));
            }
        } else if p.prefer_any(&[join_hint_flags::BC_JOIN]) {
            // One warning: with both hints Go reports the broadcast one.
            exhaust_ctx
                .set_hint_warning("The join can not push down to the MPP side, the broadcast_join() hint is invalid");
        } else if p.prefer_any(&[join_hint_flags::SHUFFLE_JOIN]) {
            exhaust_ctx
                .set_hint_warning("The join can not push down to the MPP side, the shuffle_join() hint is invalid");
        }
        if prop.is_flash_prop() {
            return (joins, true);
        }
    }

    // Neither a full outer join nor a null-aware join has a merge join.
    let full_outer = p.join_type == LogicalJoinType::FullOuter;
    if (full_outer || p.is_naaj()) && p.prefer_any(&[join_hint_flags::MERGE_JOIN]) {
        let tables = p.hint_info.as_ref().and_then(|hints| {
            hints.canonical.as_ref().map(|canonical| canonical.read().unwrap().sort_merge_join.clone())
        });
        let tables = tables.unwrap_or_default();
        exhaust_ctx.set_hint_warning(&format!(
            "Optimizer Hint {} or {} is inapplicable",
            tidb_hint::restore_2_join_hint("merge_join", &tables),
            tidb_hint::restore_2_join_hint("tidb_smj", &tables),
        ));
    }
    let (hash_joins, forced) = get_hash_joins(p, prop, ctx);
    if full_outer {
        // Non-MPP full outer join keeps the phase-1 restriction: root HashJoin v1 only.
        let hint_works = forced && !hash_joins.is_empty();
        joins.extend(hash_joins);
        let hint_can_work = hint_works || (p.prefer_join_type == 0 && !joins.is_empty());
        return (joins, hint_can_work);
    }
    if forced && !hash_joins.is_empty() {
        return (hash_joins, true);
    }

    if !p.is_naaj() && prop.index_join_prop.is_none() {
        // naaj and index join inner side need the hash join only.
        // Extracting the join's FDs walks both children and, for a DataSource,
        // every column and unique index of the table, so they are computed
        // lazily, at most once per call.
        let constant_cols = std::cell::OnceCell::new();
        let get_constant_cols = || {
            constant_cols
                .get_or_init(|| ctx.extract_fd(plan).constant_cols())
                .clone()
        };
        let merge_joins = get_merge_join(p, prop, &get_constant_cols, exhaust_ctx);
        if p.prefer_any(&[join_hint_flags::MERGE_JOIN]) && !merge_joins.is_empty() {
            return (merge_joins, true);
        }
        joins.extend(merge_joins);

        let enable_ratio_prune = !hash_joins.is_empty() && !has_force_index_join_family_hint(p);
        let mut index_joins = try_to_enumerate_index_join(p, prop, enable_ratio_prune, ctx);
        let mut only_index_hash_join = false;
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/planner/core/MockOnlyEnableIndexHashJoinV2", |value| {
            only_index_hash_join = value.bool() && !ctx.in_restricted_sql;
        });
        if only_index_hash_join {
            index_joins.retain(|join| matches!(join, PhysicalPlan::IndexHashJoin(_)));
            return (index_joins, true);
        }
        joins.extend(index_joins);
    }

    joins.extend(hash_joins);
    // If we reach here, it means we have a hint that doesn't work.
    // It might be affected by the required property, so we enforce this property and try the hint again.
    (joins, p.prefer_join_type == 0)
}

/// Go `getHashJoins`: the hash joins, one per build side the join type and
/// the hints allow, and whether a hint forces them.
fn get_hash_joins(p: &LogicalJoin, prop: &PhysicalProperty, ctx: &DispatchContext<'_>) -> (Vec<PhysicalPlan>, bool) {
    // hash join doesn't promise any orders
    if !prop.is_sort_item_empty() {
        return (Vec::new(), false);
    }
    let exhaust_ctx = &ctx.exhaust_context();
    let mut force_left_to_build =
        p.prefer_any(&[join_hint_flags::LEFT_AS_HJ_BUILD, join_hint_flags::RIGHT_AS_HJ_PROBE]);
    let mut force_right_to_build =
        p.prefer_any(&[join_hint_flags::RIGHT_AS_HJ_BUILD, join_hint_flags::LEFT_AS_HJ_PROBE]);
    if force_left_to_build && force_right_to_build {
        exhaust_ctx.set_hint_warning(
            "Conflicting HASH_JOIN_BUILD and HASH_JOIN_PROBE hints detected. \
             Both sides cannot be specified to use the same table. Please review the hints",
        );
        force_left_to_build = false;
        force_right_to_build = false;
    }
    // (inner child, build the outer side)
    let shapes: &[(usize, bool)] = match p.join_type {
        LogicalJoinType::Semi | LogicalJoinType::AntiSemi => {
            let (left_join_keys, _, is_null_eq, _) = p.get_join_keys();
            if ctx.use_hash_join_v2 && can_use_hash_join_v2(p.join_type, &left_join_keys, &is_null_eq, p.is_naaj()) {
                &[(1, false), (1, true)]
            } else {
                if force_left_to_build || force_right_to_build {
                    exhaust_ctx.set_hint_warning(&format!(
                        "The HASH_JOIN_BUILD and HASH_JOIN_PROBE hints are not supported for {} \
                         with hash join version 1. Please remove these hints",
                        p.join_type.string()
                    ));
                    force_left_to_build = false;
                    force_right_to_build = false;
                }
                &[(1, false)]
            }
        }
        LogicalJoinType::LeftOuterSemi | LogicalJoinType::AntiLeftOuterSemi => {
            if force_left_to_build || force_right_to_build {
                exhaust_ctx.set_hint_warning(&format!(
                    "HASH_JOIN_BUILD and HASH_JOIN_PROBE hints are not supported for {} \
                     because the build side is fixed. Please remove these hints",
                    p.join_type.string()
                ));
                force_left_to_build = false;
                force_right_to_build = false;
            }
            &[(1, false)]
        }
        LogicalJoinType::LeftOuter => &[(1, false), (1, true)],
        LogicalJoinType::RightOuter => &[(0, true), (0, false)],
        LogicalJoinType::Inner | LogicalJoinType::FullOuter => &[(1, false), (0, false)],
    };
    let mut joins = Vec::with_capacity(shapes.len());
    for &(inner_idx, use_outer_to_build) in shapes {
        let builds_left = (inner_idx == 0) != use_outer_to_build;
        if if builds_left { force_right_to_build } else { force_left_to_build } {
            continue;
        }
        let hash_joins = get_hash_join(p, prop, inner_idx, use_outer_to_build, exhaust_ctx);
        joins.extend(hash_joins.into_iter().map(|join| PhysicalPlan::HashJoin(PlanBox::new(join))));
    }

    let forced = p.prefer_any(&[join_hint_flags::HASH_JOIN]) || force_left_to_build || force_right_to_build;
    let should_skip_hash_join = should_skip_hash_join(p, exhaust_ctx);
    if !forced && should_skip_hash_join && !p.is_naaj() {
        return (Vec::new(), false);
    }
    if forced && should_skip_hash_join {
        exhaust_ctx.set_hint_warning(
            "A conflict between the HASH_JOIN hint and the NO_HASH_JOIN hint, \
             or the tidb_opt_enable_hash_join system variable, the HASH_JOIN hint will take precedence.",
        );
    }
    (joins, forced)
}

/// Go `getHashJoin`: one hash join, or under an index join's runtime property
/// one per child that may hold the data source it is for.
fn get_hash_join(
    p: &LogicalJoin,
    prop: &PhysicalProperty,
    inner_idx: usize,
    use_outer_to_build: bool,
    ctx: &ExhaustContext<'_>,
) -> Vec<PhysicalHashJoin> {
    let join_rows = p.base.base.stats_info().map_or(0.0, StatsInfo::row_count);
    let hash_join = |index_join_child: Option<usize>| {
        let mut child_props = [0, 1].map(|child_idx| PhysicalProperty {
            expected_cnt: f64::MAX,
            cte_producer_status: prop.cte_producer_status,
            no_cop_push_down: prop.no_cop_push_down,
            index_join_prop: prop.index_join_prop.clone().filter(|_| index_join_child == Some(child_idx)),
            ..PhysicalProperty::default()
        });
        if prop.expected_cnt < join_rows {
            let exp_cnt_scale = prop.expected_cnt / join_rows;
            child_props[1 - inner_idx].expected_cnt = child_row_count(p, 1 - inner_idx) * exp_cnt_scale;
        }
        let stats = ctx.scale_by_expect_cnt(&p.base, prop);
        new_physical_hash_join(p, inner_idx, use_outer_to_build, stats, child_props, ctx)
    };
    if prop.index_join_prop.is_some() {
        // enumeration for push index join prop to one side.
        return vec![hash_join(Some(0)), hash_join(Some(1))];
    }
    vec![hash_join(None)]
}

fn child_row_count(p: &LogicalJoin, child_idx: usize) -> f64 {
    p.base.children().get(child_idx).and_then(LogicalPlan::stats_info).map_or(0.0, StatsInfo::row_count)
}

/// Go `constructIndexJoinStatic`. The probe side's ranges and row counts are
/// filled in once its task is built.
fn construct_index_join_static(
    p: &LogicalJoin,
    prop: &PhysicalProperty,
    outer_idx: usize,
    index_join_prop: &Arc<IndexJoinRuntimeProp>,
    ctx: &ExhaustContext<'_>,
) -> PhysicalIndexJoin {
    let (left_join_keys, right_join_keys, is_null_eq, _) = p.get_join_keys();
    let join_rows = p.base.base.stats_info().map_or(0.0, StatsInfo::row_count);
    let outer_prop = PhysicalProperty {
        // for outer side, pass through the order property.
        expected_cnt: calc_child_expected_cnt(
            ctx,
            prop.expected_cnt,
            !prop.is_sort_item_empty(),
            child_row_count(p, outer_idx),
            join_rows,
        ),
        sort_items: prop.sort_items.clone(),
        cte_producer_status: prop.cte_producer_status,
        no_cop_push_down: prop.no_cop_push_down,
        ..PhysicalProperty::default()
    };
    // The inner child keeps an empty order and takes the runtime property.
    let inner_prop = PhysicalProperty {
        expected_cnt: f64::MAX,
        cte_producer_status: prop.cte_producer_status,
        index_join_prop: Some(index_join_prop.clone()),
        no_cop_push_down: prop.no_cop_push_down,
        ..PhysicalProperty::default()
    };
    let child_props =
        if outer_idx == 0 { vec![Some(outer_prop), Some(inner_prop)] } else { vec![Some(inner_prop), Some(outer_prop)] };
    let mut base = BasePhysicalPlan::init(
        ctx.allocator,
        "IndexJoin",
        p.base.base.query_block_offset(),
        ctx.scale_by_expect_cnt(&p.base, prop),
        child_props,
    );
    base.base.set_schema_shared(p.base.base.schema_shared().cloned());
    PhysicalIndexJoin {
        base,
        join_type: p.join_type,
        inner_child_idx: 1 - outer_idx,
        // Only the applied side of a decorrelated Apply may be the probe side
        // the flag speaks of.
        from_decorrelated_apply: p.from_decorrelated_apply && outer_idx == 0,
        left_join_keys,
        right_join_keys,
        outer_join_keys: index_join_prop.outer_join_keys.clone(),
        inner_join_keys: index_join_prop.inner_join_keys.clone(),
        is_null_eq,
        left_conditions: p.left_conditions.clone(),
        right_conditions: p.right_conditions.clone(),
        other_conditions: p.other_conditions.clone(),
        default_values: p.default_values.clone(),
        equal_conditions: p.equal_conditions.clone(),
        ..PhysicalIndexJoin::default()
    }
}

/// Go `constructIndexHashJoinStatic`: an index join whose `Init` as an index
/// hash join draws a plan id of its own.
fn construct_index_hash_join_static(
    p: &LogicalJoin,
    prop: &PhysicalProperty,
    outer_idx: usize,
    index_join_prop: &Arc<IndexJoinRuntimeProp>,
    ctx: &ExhaustContext<'_>,
) -> PhysicalIndexHashJoin {
    let mut physical_index_join = construct_index_join_static(p, prop, outer_idx, index_join_prop, ctx);
    physical_index_join.base.base.init_as(ctx.allocator, "IndexHashJoin");
    PhysicalIndexHashJoin {
        physical_index_join,
        // Prop is empty means that the parent operator does not need the
        // join operator to provide any promise of the output order.
        keep_outer_order: !prop.is_sort_item_empty(),
    }
}

/// Go `enumerateIndexJoinByOuterIdx`: the index join and the index hash join,
/// each over a table range scan and over an index scan of the inner child.
fn enumerate_index_join_by_outer_idx(
    p: &LogicalJoin,
    prop: &PhysicalProperty,
    outer_idx: usize,
    enable_ratio_prune: bool,
    ctx: &DispatchContext<'_>,
) -> Vec<PhysicalPlan> {
    let children = p.base.children();
    let (Some(outer), Some(inner)) = (children.get(outer_idx), children.get(1 - outer_idx)) else {
        return Vec::new();
    };
    // An index join cannot promise an order over a column the inner side owns.
    let (all, _) = prop.all_same_order();
    if !all || !outer.schema().is_some_and(|schema| prop.all_cols_from_schema(schema)) {
        return Vec::new();
    }
    // computed the avgInnerRowCnt
    let build_rows = child_row_count(p, outer_idx);
    let avg_inner_row_count = if build_rows > 0.0 { p.equal_cond_out_cnt / build_rows } else { 0.0 };
    if enable_ratio_prune
        && should_prune_index_join_by_scan_ratio(
            ctx.index_join_max_scan_rows_ratio,
            build_rows,
            avg_inner_row_count,
            outer.stats_info(),
            inner.stats_info(),
        )
    {
        return Vec::new();
    }
    let (left_join_keys, right_join_keys, _, _) = p.get_join_keys();
    let (outer_join_keys, inner_join_keys) =
        if outer_idx == 0 { (left_join_keys, right_join_keys) } else { (right_join_keys, left_join_keys) };
    // for pk path
    let index_join_prop_ts = Arc::new(IndexJoinRuntimeProp {
        other_conditions: p.other_conditions.clone(),
        inner_join_keys,
        outer_join_keys,
        avg_inner_row_count,
        table_range_scan: true,
    });
    // for normal index path
    let index_join_prop_is =
        Arc::new(IndexJoinRuntimeProp { table_range_scan: false, ..IndexJoinRuntimeProp::clone(&index_join_prop_ts) });
    let exhaust_ctx = &ctx.exhaust_context();
    let probes = [&index_join_prop_ts, &index_join_prop_is];
    let index_joins = probes.map(|index_join_prop| {
        let join = construct_index_join_static(p, prop, outer_idx, index_join_prop, exhaust_ctx);
        PhysicalPlan::IndexJoin(PlanBox::new(join))
    });
    let index_hash_joins = probes.map(|index_join_prop| {
        let join = construct_index_hash_join_static(p, prop, outer_idx, index_join_prop, exhaust_ctx);
        PhysicalPlan::IndexHashJoin(PlanBox::new(join))
    });
    index_joins.into_iter().chain(index_hash_joins).collect()
}

/// Go `indexJoinPruneMinProbeRows` / `indexJoinPruneMinBuildRows`.
const INDEX_JOIN_PRUNE_MIN_PROBE_ROWS: f64 = 100_000.0;
const INDEX_JOIN_PRUNE_MIN_BUILD_ROWS: f64 = 100.0;

/// Go `shouldPruneIndexJoinByScanRatio`: an index join whose scan volume
/// (`buildRows + buildRows*probeRowsOne`) reaches `threshold` times a hash
/// join's (`buildRows + innerFullScanRows`) is not enumerated, once both
/// sides have real statistics and the inputs are past Go's minimal gates.
fn should_prune_index_join_by_scan_ratio(
    threshold: f64,
    build_rows: f64,
    probe_rows_one: f64,
    build: Option<&StatsInfo>,
    probe: Option<&StatsInfo>,
) -> bool {
    if threshold <= 0.0 || build_rows < INDEX_JOIN_PRUNE_MIN_BUILD_ROWS {
        return false;
    }
    if has_pseudo_stats_for_index_join_prune(build) || has_pseudo_stats_for_index_join_prune(probe) {
        return false;
    }
    let inner_full_scan_rows = get_probe_full_scan_rows_for_index_join_prune(probe);
    if inner_full_scan_rows <= 0.0 {
        return false;
    }
    let index_join_probe_rows = build_rows * probe_rows_one;
    if index_join_probe_rows < INDEX_JOIN_PRUNE_MIN_PROBE_ROWS {
        return false;
    }
    let index_join_scan_rows = build_rows + index_join_probe_rows;
    let hash_join_scan_rows = build_rows + inner_full_scan_rows;
    if hash_join_scan_rows <= 0.0 {
        return false;
    }
    index_join_scan_rows / hash_join_scan_rows >= threshold
}

/// Go `hasPseudoStatsForIndexJoinPrune`.
fn has_pseudo_stats_for_index_join_prune(stats: Option<&StatsInfo>) -> bool {
    stats.and_then(StatsInfo::hist_coll).is_none_or(|coll| coll.pseudo())
}

/// Go `getProbeFullScanRowsForIndexJoinPrune`.
fn get_probe_full_scan_rows_for_index_join_prune(stats: Option<&StatsInfo>) -> f64 {
    stats.and_then(StatsInfo::hist_coll).map_or(0.0, |coll| coll.realtime_count().max(0) as f64)
}

/// Go `tryToEnumerateIndexJoin`: the index joins of every side that may be
/// the outer one. An index join reads its inner side once per outer row, so a
/// preserved side can never be the inner one.
fn try_to_enumerate_index_join(
    p: &LogicalJoin,
    prop: &PhysicalProperty,
    enable_ratio_prune: bool,
    ctx: &DispatchContext<'_>,
) -> Vec<PhysicalPlan> {
    // supportLeftOuter and supportRightOuter indicates whether this type of join supports the left side or right side to be the outer side.
    let outer_sides: &[usize] = match p.join_type {
        LogicalJoinType::Semi
        | LogicalJoinType::AntiSemi
        | LogicalJoinType::LeftOuterSemi
        | LogicalJoinType::AntiLeftOuterSemi
        | LogicalJoinType::LeftOuter => &[0],
        LogicalJoinType::RightOuter => &[1],
        LogicalJoinType::Inner => &[0, 1],
        LogicalJoinType::FullOuter => &[],
    };
    let mut candidates = Vec::with_capacity(4 * outer_sides.len());
    for &outer_idx in outer_sides {
        candidates.extend(enumerate_index_join_by_outer_idx(p, prop, outer_idx, enable_ratio_prune, ctx));
    }

    // Handle hints and variables about index join.
    // The priority is: force hints like TIDB_INLJ > filter hints like NO_INDEX_JOIN > variables.
    // Handle hints conflict first.
    for (force, filter, message) in [
        (
            [join_hint_flags::LEFT_AS_INLJ_INNER, join_hint_flags::RIGHT_AS_INLJ_INNER],
            join_hint_flags::NO_INDEX_JOIN,
            "Some INL_JOIN and NO_INDEX_JOIN hints conflict, NO_INDEX_JOIN may be ignored",
        ),
        (
            [join_hint_flags::LEFT_AS_INLHJ_INNER, join_hint_flags::RIGHT_AS_INLHJ_INNER],
            join_hint_flags::NO_INDEX_HASH_JOIN,
            "Some INL_HASH_JOIN and NO_INDEX_HASH_JOIN hints conflict, NO_INDEX_HASH_JOIN may be ignored",
        ),
        (
            [join_hint_flags::LEFT_AS_INLMJ_INNER, join_hint_flags::RIGHT_AS_INLMJ_INNER],
            join_hint_flags::NO_INDEX_MERGE_JOIN,
            "Some INL_MERGE_JOIN and NO_INDEX_MERGE_JOIN hints conflict, NO_INDEX_MERGE_JOIN may be ignored",
        ),
    ] {
        if p.prefer_any(&force) && p.prefer_any(&[filter]) {
            ctx.exhaust_context().set_hint_warning(message);
        }
    }
    handle_filter_index_join_hints(p, &mut candidates);
    candidates
}

/// Go `hasForceIndexJoinFamilyHint`.
fn has_force_index_join_family_hint(p: &LogicalJoin) -> bool {
    p.prefer_any(&[
        join_hint_flags::RIGHT_AS_INLJ_INNER,
        join_hint_flags::RIGHT_AS_INLHJ_INNER,
        join_hint_flags::RIGHT_AS_INLMJ_INNER,
        join_hint_flags::LEFT_AS_INLJ_INNER,
        join_hint_flags::LEFT_AS_INLHJ_INNER,
        join_hint_flags::LEFT_AS_INLMJ_INNER,
    ])
}

/// Go `handleFilterIndexJoinHints`: NO_INDEX_JOIN and NO_INDEX_HASH_JOIN drop
/// the joins they name. The force hints are applied after the children are
/// optimized (Go `preferIndexJoinFamily`).
fn handle_filter_index_join_hints(p: &LogicalJoin, candidates: &mut Vec<PhysicalPlan>) {
    candidates.retain(|candidate| match candidate {
        PhysicalPlan::IndexHashJoin(_) => !p.prefer_any(&[join_hint_flags::NO_INDEX_HASH_JOIN]),
        _ => !p.prefer_any(&[join_hint_flags::NO_INDEX_JOIN]),
    });
}

/// Go `exhaustPhysicalPlans4LogicalApply`: an Apply can keep only an order
/// its outer child supplies, and never runs as MPP.
fn exhaust_physical_plans_4_logical_apply(
    la: &LogicalApply,
    prop: &PhysicalProperty,
    ctx: &DispatchContext<'_>,
) -> Vec<PhysicalPlan> {
    let exhaust_ctx = &ctx.exhaust_context();
    let outer = la.base().children().first();
    let keeps_order =
        outer.and_then(LogicalPlan::schema).is_some_and(|schema| prop.all_cols_from_schema(schema));
    if !keeps_order || prop.is_flash_prop() {
        exhaust_ctx.raise_warning_when_mpp_enforced(
            "MPP mode may be blocked because operator `Apply` is not supported now.",
        );
        return Vec::new();
    }
    // Go `GetHashJoin`.
    let join = get_hash_join(&la.join, prop, 1, false, exhaust_ctx).swap_remove(0);

    // The inner plan runs once per outer row and the cache is looked up once per run, so the
    // distinct correlated values have to be compared against the number of outer rows. The rows
    // the Apply itself emits are not that number: a LATERAL join can return several rows per
    // outer row, which would overstate the ratio and enable a cache that cannot hit.
    let outer_stats = outer.and_then(LogicalPlan::stats_info);
    let can_use_cache = ctx.apply_cache_capacity > 0
        && outer_stats.is_some_and(|stats| {
            if stats.row_count() == 0.0 {
                return false;
            }
            let columns: Vec<i64> = la.cor_cols.iter().map(|column| column.column.unique_id).collect();
            let (ndv, _) =
                estimate_cols_ndv_with_matched_len_and_skew_ratio(&columns, stats, ctx.group_ndv_skew_ratio);
            // for example, if there are 100 outer rows and the number of distinct values of these
            // correlated columns are 70, then we can assume 30 rows can hit the cache so the cache
            // hit ratio is 1 - (70/100) = 0.3
            1.0 - ndv / stats.row_count() > 0.1
        });

    // When the parent requires ordering, compute the expected outer row count
    // accounting for the ordering index selectivity ratio, so that ordered
    // scans model the extra outer rows that may need to be read before the
    // inner side produces enough matching rows (same logic used by IndexJoin).
    let outer_expected_cnt = if prop.is_sort_item_empty() {
        f64::MAX
    } else {
        calc_child_expected_cnt(
            exhaust_ctx,
            prop.expected_cnt,
            true,
            outer_stats.map_or(0.0, StatsInfo::row_count),
            la.base().base.stats_info().map_or(0.0, StatsInfo::row_count),
        )
    };
    let outer_prop = PhysicalProperty {
        expected_cnt: outer_expected_cnt,
        sort_items: prop.sort_items.clone(),
        cte_producer_status: prop.cte_producer_status,
        no_cop_push_down: true,
        ..PhysicalProperty::default()
    };
    let inner_prop = PhysicalProperty {
        expected_cnt: f64::MAX,
        cte_producer_status: prop.cte_producer_status,
        no_cop_push_down: prop.no_cop_push_down,
        ..PhysicalProperty::default()
    };
    let mut base = BasePhysicalPlan::init(
        ctx.allocator,
        LogicalApply::TYPE,
        la.base().base.query_block_offset(),
        exhaust_ctx.scale_by_expect_cnt(la.base(), prop),
        vec![Some(outer_prop), Some(inner_prop)],
    );
    base.base.set_schema_shared(la.base().base.schema_shared().cloned());
    vec![PhysicalPlan::Apply(PlanBox::new(PhysicalApply {
        hash_join: PhysicalHashJoin { base, ..join },
        outer_schema: la.cor_cols.clone(),
        can_use_cache,
        no_decorrelate: la.no_decorrelate,
        ..PhysicalApply::default()
    }))]
}

/// Go `getBestIndexJoinInnerTaskByProp` (`index_join_path.go`): the best
/// inner child task of an index join from `ds`.
///
/// # Errors
/// The scan schema's or the root conversion's failure.
pub(super) fn get_best_index_join_inner_task_by_prop(
    ds: &DataSource,
    runtime: &IndexJoinRuntimeProp,
    prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
) -> Result<Task, PlanError> {
    let inner_cop_task = if runtime.table_range_scan {
        build_data_source_2_table_scan_by_index_join_prop(ds, runtime, prop, ctx)
    } else {
        build_data_source_2_index_scan_by_index_join_prop(ds, runtime, prop, ctx)?
    };
    let Some(inner_cop_task) = inner_cop_task else {
        return Ok(Task::invalid_task());
    };
    // This path bypasses normal property enforcement. An ordered parent such
    // as StreamAgg must not consume a probe task that cannot preserve the
    // required order.
    if !prop.is_sort_item_empty() && !inner_cop_task.keep_order {
        return Ok(Task::invalid_task());
    }
    let task = Task::Cop(Box::new(inner_cop_task));
    if prop.task_tp == TaskType::Root {
        return task.into_root_task_in(ctx.allocator, ctx.expression_evaluator);
    }
    Ok(task)
}

/// Whether the probe reads in the order `prop` asks for, and backward.
fn probe_order(ds: &DataSource, path: &AccessPath, prop: &PhysicalProperty) -> (bool, bool) {
    if prop.is_sort_item_empty() || match_property(ds, path, prop).result != PhysicalPropMatchResult::Matched {
        return (false, false);
    }
    (true, prop.sort_items[0].desc)
}

/// Go `buildDataSource2IndexScanByIndexJoinProp`.
fn build_data_source_2_index_scan_by_index_join_prop(
    ds: &DataSource,
    runtime: &IndexJoinRuntimeProp,
    prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
) -> Result<Option<CopTask>, PlanError> {
    let index_valid = |path: &AccessPath| {
        !path.is_table_path()
            && path.partial_index_paths.is_empty()
            && path.partial_alternative_index_paths.is_empty()
            // Go `IsIndexJoinUnapplicable`: a prefix scan of an MV index can
            // return many index rows and break the handle-unique attribute.
            // Partial index paths that remain here have already passed
            // predicate checking.
            && !path.index.as_ref().is_some_and(|index| index.read().mv_index)
    };
    let Some(result) = get_best_index_join_path_result_by_prop(ds, runtime, ctx, index_valid) else {
        return Ok(None);
    };
    let (keep_order, desc) = probe_order(ds, result.path, prop);
    let Some(mut cop) = construct_ds_2_index_scan_task(ds, &result, runtime, keep_order, desc, ctx)? else {
        return Ok(None);
    };
    complete_index_join_feed_back_info(&mut cop, ds, &result, runtime);
    Ok(Some(cop))
}

/// Go `buildDataSource2TableScanByIndexJoinProp`: a probe by the handle.
fn build_data_source_2_table_scan_by_index_join_prop(
    ds: &DataSource,
    runtime: &IndexJoinRuntimeProp,
    prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
) -> Option<CopTask> {
    let table_path = ds.possible_paths()?.find(|path| path.is_tikv_table_path())?;
    if ds.is_common_handle() {
        // For common handle tables, choose the matching path and ranges first.
        let result = get_best_index_join_path_result_by_prop(ds, runtime, ctx, AccessPath::is_tikv_table_path)?;
        let (keep_order, desc) = probe_order(ds, result.path, prop);
        let mut cop = construct_ds_2_table_scan_task(
            ds,
            TableProbe {
                ranges: result.core.ranges.clone().into(),
                filter_conds: result.core.chosen_remained.clone().into(),
                access_conds: &result.core.chosen_access,
                range_info: result.range_info.clone(),
                keep_order,
                desc,
                row_count: runtime.avg_inner_row_count,
                access_rows_floor: index_join_probe_access_rows_floor(ds, runtime, &result, ctx),
                max_one_row: result.max_one_row,
            },
            ctx,
        )?;
        complete_index_join_feed_back_info(&mut cop, ds, &result, runtime);
        return Some(cop);
    }
    let int_pk = get_index_join_int_pk_path_info(ds, runtime)?;
    let (keep_order, desc) = probe_order(ds, table_path, prop);
    let range_info = index_join_int_pk_range_info(get_expr_ctx(ctx.mpp_warning_sink), &int_pk.outer_join_keys);
    let mut cop = construct_ds_2_table_scan_task(
        ds,
        TableProbe {
            ranges: int_pk.ranges.into(),
            filter_conds: ds.pushed_down_conds.clone(),
            access_conds: &[],
            range_info: range_info.clone(),
            keep_order,
            desc,
            row_count: runtime.avg_inner_row_count,
            // The int handle is a single-column unique key, so the join key
            // fully decides the range and no rows-after-access floor applies.
            access_rows_floor: 0.0,
            // For IntHandle (integer primary key), it's always a unique match.
            max_one_row: true,
        },
        ctx,
    )?;
    cop.index_join_info = Some(Box::new(IndexJoinInfo {
        range_info,
        table_id: ds.physical_table_id,
        index_id: None,
        // pk col doesn't have mutableRanges: the index join handles it as an
        // empty range.
        ranges: Ranges::new(),
        idx_col_lens: Vec::new(),
        key_off2_idx_off: int_pk.key_off2_idx_off,
        range_rebuild: None,
        compare_filters: None,
    }));
    Some(cop)
}

/// What `getIndexJoinIntPKPathInfo` answers.
struct IntPkPathInfo {
    key_off2_idx_off: Vec<i64>,
    /// Go `newOuterJoinKeys`: the outer keys joined to the handle.
    outer_join_keys: Vec<Column>,
    ranges: Ranges,
}

/// Go `getIndexJoinIntPKPathInfo` (`index_join_path.go`): an integer handle
/// probes by the inner key that IS the handle.
fn get_index_join_int_pk_path_info(ds: &DataSource, runtime: &IndexJoinRuntimeProp) -> Option<IntPkPathInfo> {
    let pk_col = ds.get_pk_is_handle_col(ds.base.base.schema()?)?;
    let key_off2_idx_off = runtime
        .inner_join_keys
        .iter()
        .map(|key| if key.unique_id == pk_col.unique_id { 0 } else { -1 })
        .collect::<Vec<i64>>();
    let outer_join_keys = key_off2_idx_off
        .iter()
        .zip(&runtime.outer_join_keys)
        .filter(|(off, _)| **off == 0)
        .map(|(_, key)| key.clone())
        .collect::<Vec<_>>();
    let unsigned = pk_col.ret_type.as_deref().is_some_and(tidb_datatype::FieldType::is_unsigned);
    key_off2_idx_off.contains(&0).then(|| IntPkPathInfo {
        key_off2_idx_off,
        outer_join_keys,
        ranges: tidb_ranger::points::full_int_range(unsigned),
    })
}

/// Go `completeIndexJoinFeedBackInfo`: the template ranges, the reversed key
/// mapping and the comparison-range manager travel up to the index join.
fn complete_index_join_feed_back_info(
    inner_task: &mut CopTask,
    ds: &DataSource,
    result: &IndexJoinPathResult<'_>,
    runtime: &IndexJoinRuntimeProp,
) {
    // "reverse idxOff2KeyOff as keyOff2IdxOff"
    let mut key_off2_idx_off = vec![-1; runtime.inner_join_keys.len()];
    for (idx_off, key_off) in result.core.idx_off2_key_off.iter().enumerate() {
        if let Some(slot) = usize::try_from(*key_off).ok().and_then(|key| key_off2_idx_off.get_mut(key)) {
            *slot = idx_off as i64;
        }
    }
    inner_task.index_join_info = Some(Box::new(IndexJoinInfo {
        range_info: result.range_info.clone(),
        table_id: ds.physical_table_id,
        index_id: result.path.index_info().map(|index| index.read().id),
        ranges: result.core.ranges.clone(),
        idx_col_lens: result.path.idx_cols.iter().map(|(_, length)| *length).collect(),
        key_off2_idx_off,
        range_rebuild: result.rebuild.clone().map(|rebuild| PointRangeRebuild::IndexJoin(Box::new(rebuild))),
        compare_filters: result.core.last_col_manager.clone(),
    }));
}

/// Go `indexJoinProbeAccessRowsFloor` (19a41f0d4a3): a lower bound on the
/// rows-after-access of an index join probe-side scan, or 0 when no
/// adjustment applies. The row count passed to the inner scan tasks is
/// derived from the join output cardinality, which accounts for ALL
/// equality join conditions. When the chosen path builds ranges from only a
/// subset of the join keys, the remaining equality conditions are evaluated
/// at the join rather than at the scan, so each probe still reads every row
/// matching the used key prefix: approximately (total row count / NDV of
/// the used EQ columns).
fn index_join_probe_access_rows_floor(
    ds: &DataSource,
    runtime: &IndexJoinRuntimeProp,
    result: &IndexJoinPathResult<'_>,
    ctx: &DispatchContext<'_>,
) -> f64 {
    let Some(table_stats) = ds.table_stats.as_deref() else {
        return 0.0;
    };
    if result.eq_used_cols_ndv <= 0.0 {
        return 0.0;
    }
    // A range on the last used column narrows the scan beyond the EQ prefix,
    // so the EQ-prefix NDV would overestimate the scanned rows.
    if result.core.last_col_is_range || result.core.last_col_manager.is_some() {
        return 0.0;
    }
    let used_keys = result
        .core
        .idx_off2_key_off
        .iter()
        .take(result.core.used_cols_len)
        .filter(|key_off| **key_off >= 0)
        .collect::<std::collections::BTreeSet<_>>();
    if used_keys.len() >= runtime.inner_join_keys.len() {
        return 0.0;
    }
    // This adjustment shares the Fix44855 switch with the NDV-based upper
    // bound, but defaults to ON: setting 44855:OFF disables both.
    tidb_variable::relevant_opt::record_relevant_opt_fix(tidb_fixcontrol::FIX_44855, "ON");
    if !ctx.index_join_access_rows_floor {
        return 0.0;
    }
    table_stats.row_count() / result.eq_used_cols_ndv
}

/// `cardinality.Selectivity(ctx, ds.TableStats.HistColl, filters,
/// ds.PossibleAccessPaths)`, or `cost.SelectionFactor` when it answers
/// nothing usable.
fn probe_selectivity(ds: &DataSource, ctx: &DispatchContext<'_>, filters: &[Expression]) -> f64 {
    if filters.is_empty() {
        return 1.0;
    }
    let record_used_item = |item_id, is_index| ds.record_used_item(ctx.used_stats_recorder, item_id, is_index);
    crate::stats::analyzed_filter_selectivity_in(
        ds.table_stats.as_deref().and_then(|stats| stats.hist_coll()).map(std::convert::AsRef::as_ref),
        filters,
        &ctx.access_path_derivation_context(),
        Some(&ds.possible_filled_paths()),
        Some(&record_used_item),
    )
    .filter(|selectivity| *selectivity > 0.0)
    .unwrap_or(tidb_planner_core_cost::SELECTION_FACTOR)
}

/// `constructDS2TableScanTask`'s arguments.
struct TableProbe<'a> {
    ranges: SharedRanges,
    filter_conds: SharedConditions,
    access_conds: &'a [Expression],
    range_info: String,
    keep_order: bool,
    desc: bool,
    row_count: f64,
    access_rows_floor: f64,
    max_one_row: bool,
}

/// Go `constructDS2TableScanTask`: the inner table scan task for index join.
fn construct_ds_2_table_scan_task(
    ds: &DataSource,
    probe: TableProbe<'_>,
    ctx: &mut DispatchContext<'_>,
) -> Option<CopTask> {
    // If the inner task need to keep order, the partition table reader can't
    // satisfy it.
    if probe.keep_order && !ds.partition_definition_ids().is_empty() {
        return None;
    }
    let mut ts = new_physical_table_scan(ds, probe.ranges, ctx);
    ts.range_info = probe.range_info;
    ts.keep_order = probe.keep_order;
    ts.desc = probe.desc;
    ts.resolved_descriptor = Some(table_descriptor(ds, ResolvedTableScanKind::Range));
    // Go `getTableScanPenalty` reads `PlanPartInfo.PruningConds`, which
    // `buildPhysPlanPartInfo` sets to `ds.AllConds`.
    ts.table_scan_penalty =
        TableScanPenaltyInput { has_partition_scan: !ds.all_conds.is_empty(), ..ds.table_scan_penalty_input() };
    // rowCount is computed from result row count of join, which has already
    // accounted the filters on DataSource, i.e, rowCount equals to
    // `countAfterAccess * selectivity`.
    let selectivity = probe_selectivity(ds, ctx, &probe.filter_conds);
    let row_count = if probe.row_count > 0.0 { probe.row_count } else { 1.0 };
    // The ranges only encode the join keys this path can use; equality
    // conditions on the remaining join keys are evaluated at the join, so the
    // scan reads at least the rows matching the used prefix.
    let count_after_access = (row_count / selectivity).max(probe.access_rows_floor);
    // Only apply the 1-row limit when we can guarantee at most one row per
    // outer row. For prefix scans (e.g., only matching first column of a
    // composite PK), we trust the statistical estimation.
    let final_row_count = if probe.max_one_row { count_after_access.min(1.0) } else { count_after_access };
    // NDV would not be used in cost computation of IndexJoin, set leave it as
    // default nil.
    let stats = StatsInfo::new(final_row_count, [])
        .with_stats_version(ds.base.base.stats_info().map_or(0, StatsInfo::stats_version));
    let selection_stats = stats.scale(selectivity, ctx.skew_ratio);
    ts.base.base.set_stats(Some(stats));
    let phys_plan_part_info = ctx.phys_plan_part_info(ds);
    ts.plan_part_info = Some(std::sync::Arc::clone(&phys_plan_part_info));
    // Predicates that contain very large IN-lists and are not part of range
    // construction can be expensive to execute in coprocessor.
    let (filter_condition, root_task_conds) = split_large_in_list_filters_for_index_join_probe(probe.filter_conds);
    // Keep explicit probe-side selections for access predicates to preserve
    // the previous plan shape, only the ones fully evaluable on the inner
    // schema.
    let inner_only_access_conds = probe
        .access_conds
        .iter()
        .filter(|condition| {
            ds.base
                .base
                .schema()
                .is_some_and(|schema| tidb_expr::expr_util::normal_form::expr_from_schema(condition, schema))
        })
        .cloned()
        .collect::<Vec<_>>();
    ts.filter_condition = if inner_only_access_conds.is_empty() {
        filter_condition
    } else {
        tidb_ranger::detacher::append_conditions_if_not_exist(filter_condition.into(), &inner_only_access_conds).into()
    };
    let mut cop = CopTask {
        index_plan_finished: true,
        keep_order: ts.keep_order,
        phys_plan_part_info: Some(phys_plan_part_info),
        root_task_conds,
        ..CopTask::default()
    };
    add_pushed_down_selection_4_physical_table_scan(ts, &mut cop, ds, Some(selection_stats.into()), ctx);
    cop.stats_context = ctx.task_stats_context(ds, &cop.root_task_conds);
    Some(cop)
}

/// Go `constructDS2IndexScanTask`: the inner index scan task for index join.
fn construct_ds_2_index_scan_task(
    ds: &DataSource,
    result: &IndexJoinPathResult<'_>,
    runtime: &IndexJoinRuntimeProp,
    keep_order: bool,
    desc: bool,
    ctx: &mut DispatchContext<'_>,
) -> Result<Option<CopTask>, PlanError> {
    // If the inner task need to keep order, the partition table reader can't
    // satisfy it.
    if keep_order && !ds.partition_definition_ids().is_empty() {
        return Ok(None);
    }
    let path = result.path;
    let Some(index) = path.index.as_ref() else {
        return Ok(None);
    };
    let is_single_scan = path.is_single_scan == Some(true);
    let mut is = new_physical_index_scan(
        ds,
        ctx,
        path,
        result.core.ranges.clone().into(),
        Default::default(),
        !is_single_scan,
        None,
    )?;
    is.range_info = result.range_info.clone();
    is.keep_order = keep_order;
    is.desc = desc;
    let mut cop = CopTask {
        keep_order,
        phys_plan_part_info: Some(ctx.phys_plan_part_info(ds)),
        ..CopTask::default()
    };
    if !is_single_scan {
        let mut ts = new_lookup_table_scan(ds, ctx);
        cop.need_extra_proj = append_common_handle_cols(ds, &mut ts);
        // If inner cop task need keep order, the extraHandleCol should be set.
        if keep_order && !ds.is_common_handle() {
            let (extra_handle_col, is_new) = append_extra_handle_col(ds, ctx, &mut ts);
            cop.extra_handle_col = Some(extra_handle_col);
            cop.need_extra_proj |= is_new;
        }
        if cop.need_extra_proj {
            cop.origin_schema = ds.base.base.schema().cloned();
        }
        cop.common_handle_cols = ds.common_handle_cols.clone();
        cop.table_plan = Some(tidb_planner_core_operator_physicalop::PhysicalPlan::TableScan(
            tidb_planner_core_operator_physicalop::PlanBox::new(ts),
        ));
    }
    // Go `splitIndexFilterConditions`.
    let (index_conds, table_conds): (Vec<_>, Vec<_>) = result
        .core
        .chosen_remained
        .iter()
        .cloned()
        .partition(|condition| index_covers_condition(ds, index, condition, ctx.opt_prefix_index_single_scan));

    // Because we are estimating an average row count of the inner side
    // corresponding to each row from the outer side, the estimated row count
    // of the IndexScan should be no larger than (total row count / NDV of
    // join key columns).
    tidb_variable::relevant_opt::record_relevant_opt_fix(tidb_fixcontrol::FIX_44855, "OFF");
    let row_count_upper_bound = ds
        .table_stats
        .as_deref()
        .filter(|_| ctx.index_join_row_count_upper_bound)
        .and_then(|stats| {
            // Only columns that are used to probe as join key, and are not a
            // prefix column in the index.
            let used_col_ids = result
                .core
                .idx_off2_key_off
                .iter()
                .zip(path.full_idx_cols.iter().flatten())
                .filter(|(key_off, _)| **key_off >= 0)
                .filter_map(|(_, column)| column.as_ref())
                .filter(|(_, length)| *length == tidb_datatype::UNSPECIFIED_LENGTH)
                .map(|(column, _)| column.unique_id)
                .collect::<Vec<_>>();
            let join_key_ndv = stats.hist_coll()?.ndv_lower_bound(&used_col_ids)?;
            (join_key_ndv > 0).then(|| stats.row_count() / join_key_ndv as f64)
        })
        .filter(|bound| *bound > 0.0);
    let max_one_row = result.max_one_row;
    let bounded = |count: f64| {
        let count = row_count_upper_bound.map_or(count, |bound| count.min(bound));
        if max_one_row {
            count.min(1.0)
        } else {
            count
        }
    };
    let row_count = bounded(runtime.avg_inner_row_count);
    // Assume equal conditions used by index join and other conditions are
    // independent: rowCount equals to `countAfterIndex * selectivity`.
    let mut count_after_index = row_count;
    if !table_conds.is_empty() {
        count_after_index = bounded(row_count / probe_selectivity(ds, ctx, &table_conds));
    }
    let mut count_after_access = count_after_index;
    if !index_conds.is_empty() {
        count_after_access = bounded(count_after_index / probe_selectivity(ds, ctx, &index_conds));
    }
    // The ranges only encode the join keys this path can use; equality
    // conditions on the remaining join keys are evaluated at the join, so the
    // scan reads at least the rows matching the used prefix.
    let access_rows_floor = index_join_probe_access_rows_floor(ds, runtime, result, ctx);
    if !max_one_row && access_rows_floor > count_after_access {
        let scale = if count_after_access > 0.0 { count_after_index / count_after_access } else { 1.0 };
        count_after_access = access_rows_floor;
        count_after_index = access_rows_floor * scale;
    }
    let scaled = |count| ds.table_stats.as_ref().map(|stats| stats.scale_by_expect_cnt(count, ctx.skew_ratio));
    is.base.base.set_stats_shared(scaled(count_after_access));

    // Only apply this gate to residual filters (not range builders) for
    // IndexJoin probe side.
    let (index_filters, root_task_index_conds) = split_large_in_list_filters_for_index_join_probe(index_conds.into());
    let (table_filters, root_task_table_conds) = split_large_in_list_filters_for_index_join_probe(table_conds.into());
    cop.root_task_conds.extend(root_task_index_conds);
    cop.root_task_conds.extend(root_task_table_conds);
    add_pushed_down_selection_4_physical_index_scan(
        is,
        &mut cop,
        ds,
        IndexScanFilters { index_filters, table_filters, count_after_index, count_after_access },
        scaled(row_count),
        ctx,
    );
    cop.stats_context = ctx.task_stats_context(ds, &cop.root_task_conds);
    Ok(Some(cop))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::find_best_task::dispatch::TaskCoster;
    use tidb_datatype::{FieldType, FieldTypeCode};
    use tidb_planner_core_base::PlanIdAllocator;
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, LogicalTableDual};
    use tidb_planner_property::CteProducerStatus;

    struct NoCost;
    impl TaskCoster for NoCost {
        fn task_cost(&self, _: &Task) -> Result<f64, PlanError> {
            Ok(0.0)
        }
    }

    /// `l join r on l.#1 = r.#2`, each side in its key's order when `ordered`.
    fn join(allocator: &PlanIdAllocator, ordered: bool, prefer_join_type: u32) -> LogicalPlan {
        let key = |id| Column::new(id, FieldType::new(FieldTypeCode::LongLong));
        let children = [1, 2].map(|id| {
            let mut base = BaseLogicalPlan::new(allocator, LogicalTableDual::TYPE, 0);
            base.base.set_stats(Some(StatsInfo::new(10.0, [])));
            base.base.set_schema(Some(tidb_expr::schema::Schema::new(vec![key(id)])));
            LogicalPlan::TableDual(LogicalTableDual::new(base, 1).into())
        });
        let mut base = BaseLogicalPlan::new(allocator, LogicalJoin::TYPE, 0);
        base.base.set_stats(Some(StatsInfo::new(10.0, [])));
        base.set_children(children.into());
        let equal = tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "eq",
            FieldType::new(FieldTypeCode::Tiny),
            vec![Expression::Column(key(1)), Expression::Column(key(2))],
        );
        let properties = |id| if ordered { vec![vec![key(id)]] } else { Vec::new() };
        LogicalPlan::Join(Box::new(LogicalJoin {
            base,
            equal_conditions: vec![equal.unwrap().into_scalar_function().unwrap().into()],
            left_properties: properties(1),
            right_properties: properties(2),
            prefer_join_type,
            ..LogicalJoin::default()
        }))
    }

    fn candidates(join: &LogicalPlan, prop: &PhysicalProperty, allocator: &PlanIdAllocator) -> Vec<PhysicalPlan> {
        let ctx = DispatchContext::new(allocator, &NoCost, 1.0);
        exhaust_physical_plans(join, prop, &ctx).unwrap().0.into_iter().flatten().collect()
    }

    #[test]
    fn natural_merge_join_does_not_require_parent_order() {
        let allocator = PlanIdAllocator::new();
        let merge_joins = |ordered| {
            let mut plans = candidates(&join(&allocator, ordered, 0), &PhysicalProperty::default(), &allocator);
            plans.retain(|plan| matches!(plan, PhysicalPlan::MergeJoin(_)));
            plans
        };
        let natural = merge_joins(true);
        assert_eq!(natural.len(), 1);
        for (child, key) in [1, 2].into_iter().enumerate() {
            let child = natural[0].base().child_req_prop(child).unwrap();
            let order: Vec<_> = child.sort_items.iter().map(|item| (item.col.unique_id, item.desc)).collect();
            assert_eq!(order, [(key, false)]);
            assert!(!child.can_add_enforcer);
        }
        assert!(merge_joins(false).is_empty(), "an unordered parent does not authorize enforced child sorts");
    }

    /// Go's `getEnforcedMergeJoin` alone leaves `CTEProducerStatus` out of
    /// what it asks of its children.
    #[test]
    fn join_candidates_keep_the_cte_and_no_cop_requirements() {
        let allocator = PlanIdAllocator::new();
        let prop = PhysicalProperty {
            cte_producer_status: CteProducerStatus::AllCteCanMpp,
            no_cop_push_down: true,
            ..PhysicalProperty::default()
        };
        let plans = candidates(&join(&allocator, true, 0), &prop, &allocator);
        let shapes: Vec<_> = plans
            .iter()
            .map(|plan| {
                let table_range_scan = (0..2)
                    .find_map(|child| plan.base().child_req_prop(child).unwrap().index_join_prop.as_ref())
                    .map(|index_join_prop| index_join_prop.table_range_scan);
                match plan {
                    PhysicalPlan::MergeJoin(_) => ("merge", 0, table_range_scan),
                    PhysicalPlan::IndexJoin(join) => ("index", join.inner_child_idx, table_range_scan),
                    PhysicalPlan::IndexHashJoin(join) => {
                        ("index hash", join.physical_index_join.inner_child_idx, table_range_scan)
                    }
                    PhysicalPlan::HashJoin(join) => ("hash", join.inner_child_idx, table_range_scan),
                    other => panic!("not a join: {other:?}"),
                }
            })
            .collect();
        let index_joins = |inner| {
            ["index", "index hash"].into_iter().flat_map(move |kind| [true, false].map(|table| (kind, inner, Some(table))))
        };
        let expected: Vec<_> = [("merge", 0, None)]
            .into_iter()
            .chain(index_joins(1))
            .chain(index_joins(0))
            .chain([("hash", 1, None), ("hash", 0, None)])
            .collect();
        assert_eq!(shapes, expected);
        let enforced = candidates(&join(&allocator, false, join_hint_flags::MERGE_JOIN), &prop, &allocator);
        assert_eq!(enforced.len(), 1);
        for (plans, status) in [(plans, CteProducerStatus::AllCteCanMpp), (enforced, CteProducerStatus::default())] {
            for plan in plans {
                for child in 0..2 {
                    let child = plan.base().child_req_prop(child).unwrap();
                    assert_eq!(child.cte_producer_status, status);
                    assert!(child.no_cop_push_down);
                }
            }
        }
    }

    /// Go `shouldPruneIndexJoinByScanRatio`: off at 0, off under pseudo or
    /// tiny inputs, and on once the index join's scan volume reaches the
    /// threshold times the hash join's.
    #[test]
    fn index_join_scan_ratio_prune_follows_go() {
        use tidb_planner_property::stats_info::loaded_hist_coll_for_test;
        let stats = |rows: f64, realtime: i64, pseudo: bool| {
            StatsInfo::new(rows, [])
                .with_hist_coll(loaded_hist_coll_for_test(pseudo, realtime, 0, [], []))
        };
        let build = stats(1_000.0, 1_000, false);
        let probe = stats(10_000.0, 10_000, false);
        // 1000 outer rows x 200 probe rows each = 200,000 index-join probe
        // rows against a 10,000-row inner full scan.
        let prune = |threshold, build: &StatsInfo, probe: &StatsInfo| {
            should_prune_index_join_by_scan_ratio(threshold, build.row_count(), 200.0, Some(build), Some(probe))
        };
        assert!(!prune(0.0, &build, &probe));
        assert!(prune(0.8, &build, &probe));
        // (1000 + 200000) / (1000 + 10000) = 18.27...
        assert!(!prune(20.0, &build, &probe));
        assert!(!prune(0.8, &stats(1_000.0, 1_000, true), &probe));
        assert!(!prune(0.8, &build, &stats(10_000.0, 10_000, true)));
        assert!(!prune(0.8, &stats(50.0, 50, false), &probe));
        assert!(!should_prune_index_join_by_scan_ratio(0.8, 1_000.0, 50.0, Some(&build), Some(&probe)));
    }
}
