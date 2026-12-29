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

//! Go `pkg/planner/core/operator/physicalop/physical_stream_agg.go`.

use tidb_expr::column::Column;
use tidb_expression_aggregation::AggFunctionMode;
use tidb_planner_core_operator_logicalop::LogicalAggregation;
use tidb_planner_property::{PhysicalProperty, SkipScanInfo, SortItem, TaskType};

use crate::base_physical_agg::admit_index_join_prop_for_agg;
use crate::exhaust_context::ExhaustContext;
use crate::{BasePhysicalPlan, PhysicalPlan, PlanBox};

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

/// Go `buildStreamAgg`.
fn build_stream_agg(
    la: &LogicalAggregation,
    prop: &PhysicalProperty,
    child_prop: PhysicalProperty,
    ctx: &ExhaustContext<'_>,
) -> PhysicalPlan {
    let mut base = BasePhysicalPlan::init(
        ctx.allocator,
        "StreamAgg",
        la.base.base.query_block_offset(),
        ctx.scale_by_expect_cnt(&la.base, prop),
        vec![Some(child_prop)],
    );
    base.base.set_schema_shared(la.base.base.schema_shared().cloned());
    PhysicalPlan::StreamAgg(PlanBox::new(PhysicalStreamAgg {
        base,
        agg_funcs: la.agg_funcs.clone(),
        group_by_items: la.group_by_items.clone(),
    }))
}

/// What both kinds of stream aggregate ask of their child, before its task
/// type: its rows in `sort_cols`' order.
fn stream_agg_child_prop(la: &LogicalAggregation, prop: &PhysicalProperty, sort_cols: &[Column], desc: bool) -> PhysicalProperty {
    let row_count = la.base.base.stats_info().map_or(1.0, |stats| stats.row_count());
    PhysicalProperty {
        expected_cnt: (prop.expected_cnt * la.input_count / row_count).max(prop.expected_cnt),
        sort_items: sort_cols.iter().map(|col| SortItem::new(col.clone(), desc)).collect(),
        no_cop_push_down: prop.no_cop_push_down,
        index_join_prop: admit_index_join_prop_for_agg(prop, la),
        ..PhysicalProperty::default()
    }
}

/// Go `getStreamAggs`: a stream aggregate reads its child in an order that
/// covers the GROUP BY columns. `None` is Go's nil: no stream aggregate can
/// serve `prop` at all.
#[must_use]
pub fn get_stream_aggs(
    la: &LogicalAggregation,
    prop: &PhysicalProperty,
    prefer_agg_type: u32,
    ctx: &ExhaustContext<'_>,
) -> Option<Vec<PhysicalPlan>> {
    // TODO: support CopTiFlash task type in stream agg
    if prop.is_flash_prop() {
        return None;
    }
    let (all, desc) = prop.all_same_order();
    if !all {
        return None;
    }
    if la.agg_funcs.iter().any(|func| func.mode == AggFunctionMode::Final) {
        return None;
    }
    // group by a + b is not interested in any order.
    let group_by_cols = la.get_group_by_cols();
    if group_by_cols.len() != la.group_by_items.len() {
        return None;
    }
    // Go (5d9691285f3): the switch is read last because the getter records it
    // as relevant to the plan.
    let mut skip_scan = None;
    if !ctx.sctx.disable_skip_scan()
        && prop.index_join_prop.is_none()
        && !group_by_cols.is_empty()
        && ctx.sctx.only_full_group_by()
        && ctx.get_enable_skip_scan()
    {
        if let (target_col, scan_desc, true) = get_skip_scan_agg_requirement(&la.agg_funcs, &group_by_cols, desc) {
            skip_scan = Some((SkipScanInfo { target_col }, scan_desc));
        }
    }
    // aggregation has a special case that it can be pushed down to TiKV which is indicated by the prop.NoCopPushDown
    //
    // The table read of "CopDoubleReadTaskType" can't promises the sort
    // property that the stream aggregation required, no need to consider.
    let task_types: &[TaskType] =
        if prop.no_cop_push_down { &[TaskType::Root] } else { &[TaskType::CopSingleRead, TaskType::Root] };
    let mut stream_aggs = Vec::new();
    let mut skip_scan_aggs = Vec::new();
    for possible_child_property in &la.possible_properties.orders {
        let Some(group_order) = possible_child_property.get(..group_by_cols.len()) else {
            continue;
        };
        let child_prop = stream_agg_child_prop(la, prop, group_order, desc);
        if !prop.is_prefix(&child_prop) {
            continue;
        }
        if la.has_distinct() {
            tidb_variable::relevant_opt::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_DISTINCT_AGG_PUSH_DOWN);
        }
        if la.has_distinct() && ctx.sctx.allow_distinct_agg_push_down() && !la.distinct_args_meets_property() {
            // if distinct agg push down is allowed, while the distinct args doesn't meet the required property, continue
            // to next possible property check.
            continue;
        }
        // A second candidate asks the child for a skip scan over the grouping
        // key, in the direction the aggregates need.
        let skip_child_prop = skip_scan.as_ref().and_then(|(info, skip_desc)| {
            let child = stream_agg_child_prop(la, prop, group_order, *skip_desc);
            prop.is_prefix(&child)
                .then(|| PhysicalProperty { skip_scan_info: Some(Box::new(info.clone())), ..child })
        });
        for &task_tp in task_types {
            stream_aggs.push(build_stream_agg(la, prop, PhysicalProperty { task_tp, ..child_prop.clone() }, ctx));
            if let Some(child) = &skip_child_prop {
                skip_scan_aggs.push(build_stream_agg(la, prop, PhysicalProperty { task_tp, ..child.clone() }, ctx));
            }
        }
    }
    // Keep ordinary scans first when the costs tie.
    stream_aggs.append(&mut skip_scan_aggs);
    // If STREAM_AGG hint is existed, it should consider enforce stream aggregation,
    // because we can't trust possibleChildProperty completely.
    if prefer_agg_type & tidb_hint::PREFER_STREAM_AGG != 0 {
        stream_aggs.extend(get_enforced_stream_aggs(la, prop, &group_by_cols, ctx));
    }
    Some(stream_aggs)
}

/// Go `getEnforcedStreamAggs`: the child may sort itself into the grouping
/// order.
fn get_enforced_stream_aggs(
    la: &LogicalAggregation,
    prop: &PhysicalProperty,
    group_by_cols: &[Column],
    ctx: &ExhaustContext<'_>,
) -> Vec<PhysicalPlan> {
    if prop.index_join_prop.is_some() {
        // since this stream agg is in the inner side of an index join, the
        // enforced sort operator couldn't be built by executor layer now.
        return Vec::new();
    }
    let (_, desc) = prop.all_same_order();
    let child_prop =
        PhysicalProperty { can_add_enforcer: true, ..stream_agg_child_prop(la, prop, group_by_cols, desc) };
    if !prop.is_prefix(&child_prop) {
        return Vec::new();
    }
    [TaskType::CopSingleRead, TaskType::CopMultiRead, TaskType::Root]
        .into_iter()
        .map(|task_tp| build_stream_agg(la, prop, PhysicalProperty { task_tp, ..child_prop.clone() }, ctx))
        .collect()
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
    group_by: &[Column],
    mut desc: bool,
) -> (Option<Column>, bool, bool) {
    use tidb_planner_core_operator_logicalop::aggregation::{AGG_FUNC_FIRST_ROW, AGG_FUNC_MAX, AGG_FUNC_MIN};
    let mut target: Option<Column> = None;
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
