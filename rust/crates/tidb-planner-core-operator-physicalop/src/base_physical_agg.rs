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

//! Go `pkg/planner/core/operator/physicalop/base_physical_agg.go`: what the
//! hash and stream aggregates share when a logical aggregate is enumerated.

use tidb_planner_core_operator_logicalop::LogicalAggregation;
use tidb_planner_property::PhysicalProperty;

use crate::exhaust_context::ExhaustContext;
use crate::physical_hash_agg::get_hash_aggs;
use crate::physical_stream_agg::get_stream_aggs;
use crate::PhysicalPlan;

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

/// Go `ExhaustPhysicalPlans4LogicalAggregation`: the hash aggregates alone
/// under HASH_AGG, the stream aggregates alone under STREAM_AGG, else both in
/// that order.
#[must_use]
pub fn exhaust_physical_plans_4_logical_aggregation(
    la: &LogicalAggregation,
    prop: &PhysicalProperty,
    ctx: &ExhaustContext<'_>,
) -> (Vec<PhysicalPlan>, bool) {
    let prefer_agg_type = reset_hint_if_conflicted(la, ctx);
    let prefer_hash = prefer_agg_type & tidb_hint::PREFER_HASH_AGG != 0;
    let prefer_stream = prefer_agg_type & tidb_hint::PREFER_STREAM_AGG != 0;
    let mut aggs = get_hash_aggs(la, prop, prefer_agg_type, ctx);
    if !aggs.is_empty() && prefer_hash {
        return (aggs, true);
    }
    match get_stream_aggs(la, prop, prefer_agg_type, ctx) {
        Some(stream_aggs) if !stream_aggs.is_empty() && prefer_stream => return (stream_aggs, true),
        Some(stream_aggs) => aggs.extend(stream_aggs),
        // Go's nil: no stream aggregate can serve `prop` at all.
        None if prefer_stream && !prop.is_sort_item_empty() => {
            ctx.set_hint_warning("Optimizer Hint STREAM_AGG is inapplicable");
        }
        None => {}
    }
    (aggs, !(prefer_stream || prefer_hash))
}

/// Go `LogicalAggregation.ResetHintIfConflicted`: the aggregate's hints,
/// all of them cleared once HASH_AGG meets STREAM_AGG.
fn reset_hint_if_conflicted(la: &LogicalAggregation, ctx: &ExhaustContext<'_>) -> u32 {
    let both = tidb_hint::PREFER_HASH_AGG | tidb_hint::PREFER_STREAM_AGG;
    if la.prefer_agg_type & both != both {
        return la.prefer_agg_type;
    }
    if ctx.reset_hints(la.base.base.id()) {
        ctx.set_hint_warning("Optimizer aggregation hints are conflicted");
    }
    0
}

/// Go `admitIndexJoinPropForAgg` (`base_physical_plan.go`, master
/// 9e298833cf8): `admitIndexJoinProp` for an aggregation on the inner side
/// of an index join. The join's other conditions in IndexJoinProp are only
/// used to build runtime ranges (e.g. `a.c2 > t1.c2` on index(c1, c2)). A
/// range on a column that is not a direct GROUP BY column would filter rows
/// below the aggregation and split groups, so such conditions are dropped
/// from the child prop. They are still evaluated by the index join above the
/// aggregation, and equality-only access paths remain available.
pub(crate) fn admit_index_join_prop_for_agg(
    prop: &PhysicalProperty,
    la: &LogicalAggregation,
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
