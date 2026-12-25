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

//! The aggregate partial/final split: Go `BuildFinalModeAggregation`
//! (`pkg/planner/core/operator/physicalop/base_physical_agg.go:600`) and its
//! helpers `RemoveUnnecessaryFirstRow` (`:460`), `genFirstRowAggForGroupBy`
//! (`:441`), and `computePartialCursorOffset` (`:507`).
//!
//! Go splits one complete aggregation into a PARTIAL half that the
//! coprocessor runs next to the scan and a FINAL half that merges partial
//! results at the root. The split rewrites the descriptors: `avg` becomes
//! `count`+`sum` below and a division above, a distinct argument becomes a
//! pushed group-by column, and the final half's arguments become the
//! partial half's output schema columns.
//!
//! Go keys `firstRowFuncMap` by descriptor POINTER; descriptors here are
//! values, so the map is `partial index -> final index`, carried alongside
//! the two halves and consumed by [`remove_unnecessary_first_row`] exactly
//! where Go consumes the pointer map.

use std::collections::{HashMap, HashSet};

use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags};
use tidb_expression_aggregation::{
    names, need_count, need_value, AggFuncDesc, AggFunctionMode, ByItems,
};
use tidb_expr::column::Column;
use tidb_expr::grouping_sets::{GroupingExprs, GroupingSet, GroupingSets};
use tidb_expr::constant::Constant;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_exprctx::Columns;

use tidb_planner_property::stats_info::GroupNdv;
use tidb_planner_core_base::ColumnIdAllocator;
use tidb_planner_property::stats_info::StatsInfo;
use tidb_planner_cardinality::derive_stats::StatsInfoScale;

/// Go `AggInfo` (`base_physical_agg.go:592`): the descriptor triple either
/// half of a split carries.
#[derive(Clone, Debug, Default)]
pub struct AggInfo {
    /// Go `AggFuncs`.
    pub agg_funcs: Vec<AggFuncDesc>,
    /// Go `GroupByItems`.
    pub group_by_items: Vec<Expression>,
    /// Go `Schema`.
    pub schema: Schema,
}

/// Go `firstRowFuncMap`: each partial `firstrow`'s position with the
/// position of the final one it merges into.
pub type FirstRowFuncMap = smallvec::SmallVec<[(usize, usize); 4]>;

/// The split's product: both halves plus the firstrow pairing Go returns as
/// `firstRowFuncMap` (partial-index -> final-index here, pointer map there).
#[derive(Debug)]
pub struct FinalModeSplit {
    /// The half pushed toward the source.
    pub partial: AggInfo,
    /// The half kept at the root.
    pub final_agg: AggInfo,
    /// Which partial `firstrow` merges into which final `firstrow`.
    pub first_row_func_map: FirstRowFuncMap,
}

/// The three physical aggregation stages Go builds for a scalar single
/// `COUNT(DISTINCT column)` aggregate. The partial stage keeps the distinct
/// key in its group-by, the middle stage evaluates the local distinct/count
/// merge, and the final stage gathers the middle results into one worker.
#[derive(Debug)]
pub struct ThreeStageAggSplit {
    /// The source-side partial aggregate.
    pub partial: crate::PhysicalPlan,
    /// The hash-partitioned middle aggregate.
    pub middle: crate::PhysicalPlan,
    /// The single-partition final aggregate.
    pub final_agg: crate::PhysicalPlan,
    /// The columns used by the partial-to-middle hash exchange.
    pub partition_cols: Vec<tidb_planner_property::MppPartitionColumn>,
}

/// The physical pieces Go's multi-distinct scalar MPP rewrite inserts around
/// the ordinary partial/final split: Expand plus the conditional projection
/// below the partial aggregate, followed by middle and final aggregates.
#[derive(Debug)]
pub struct MultiDistinctThreeStageAggSplit {
    /// Replicates each input row once per distinct argument set.
    pub expand: crate::PhysicalPlan,
    /// Selects each ordinary aggregate's target grouping set.
    pub partial_projection: crate::PhysicalPlan,
    /// The source-side partial aggregate.
    pub partial: crate::PhysicalPlan,
    /// The hash-partitioned middle aggregate.
    pub middle: crate::PhysicalPlan,
    /// The single-partition final aggregate.
    pub final_agg: crate::PhysicalPlan,
    /// The columns used by the partial-to-middle hash exchange.
    pub partition_cols: Vec<tidb_planner_property::MppPartitionColumn>,
}

/// Go `BasePhysicalAgg.canUse3Stage4SingleDistinctAgg` (`base_physical_agg.go:403`).
///
/// The three-stage rewrite is deliberately narrow: one distinct COUNT, no
/// grouping set, no aggregate-local ordering, complete input descriptors, and
/// column arguments of the distinct COUNT only. Unsupported shapes stay on Go's ordinary scalar
/// two-stage path.
#[must_use]
pub fn can_use_3_stage_4_single_distinct_agg(
    agg_funcs: &[AggFuncDesc],
    group_by_items: &[Expression],
    enable_3_stage_distinct_agg: bool,
) -> bool {
    if !enable_3_stage_distinct_agg || !group_by_items.is_empty() {
        return false;
    }
    let mut distinct_count = 0;
    for function in agg_funcs {
        if function.has_distinct {
            distinct_count += 1;
            if distinct_count > 1 || function.name() != names::COUNT {
                return false;
            }
            if function
                .base
                .args
                .iter()
                .any(|argument| !matches!(argument, Expression::Column(_)))
            {
                return false;
            }
        } else if function.base.args.len() > 1 {
            return false;
        }
        if !function.order_by_items.is_empty() || function.mode != AggFunctionMode::Complete {
            return false;
        }
    }
    distinct_count == 1
}

/// Go `BasePhysicalAgg.canUse3Stage4MultiDistinctAgg`: the grouping sets of
/// a scalar aggregate's `count(distinct ...)`s when the 3-stage multi-distinct
/// rewrite applies, each aggregate's one-based `GroupingID` set to the set it
/// reads (cleared again when the rewrite does not apply).
pub fn can_use_3_stage_4_multi_distinct_agg(
    agg_funcs: &mut [AggFuncDesc],
    group_by_items: &[Expression],
    enable_3_stage_distinct_agg: bool,
    enable_3_stage_multi_distinct_agg: bool,
    append_warning: &mut dyn FnMut(&str),
) -> Option<GroupingSets> {
    if !enable_3_stage_distinct_agg || !enable_3_stage_multi_distinct_agg || !group_by_items.is_empty() {
        return None;
    }
    let grouping_sets = can_use_3_stage_4_multi_distinct_agg_inner(agg_funcs, append_warning);
    if grouping_sets.is_none() {
        // some clean work.
        for fun in agg_funcs.iter_mut() {
            fun.grouping_id = 0;
        }
    }
    grouping_sets
}

fn can_use_3_stage_4_multi_distinct_agg_inner(
    agg_funcs: &mut [AggFuncDesc],
    append_warning: &mut dyn FnMut(&str),
) -> Option<GroupingSets> {
    let mut grouping_sets = GroupingSets(Vec::with_capacity(2));
    for fun in agg_funcs.iter_mut() {
        if fun.has_distinct {
            if fun.name() != names::COUNT {
                // now only for multi count(distinct x)
                return None;
            }
            // bail out when args are not simple column, see GitHub issue #35417
            if fun.base.args.iter().any(|arg| !matches!(arg, Expression::Column(_))) {
                return None;
            }
            // here it's a valid count distinct agg with normal column args, collecting its distinct expr.
            grouping_sets.push(GroupingSet(vec![GroupingExprs(fun.base.args.to_vec())]));
            // groupingID now is the offset of target grouping in GroupingSets.
            fun.grouping_id = grouping_sets.len() as i32;
        } else if fun.base.args.len() > 1 {
            return None;
        }
        // banned group_concat(x order by y)
        if !fun.order_by_items.is_empty() || fun.mode != AggFunctionMode::Complete {
            return None;
        }
    }
    let compressed = grouping_sets.merge();
    if compressed.len() != grouping_sets.len() {
        append_warning("Some grouping sets should be merged");
        return None;
    }
    if grouping_sets.need_clone_column() {
        // todo: column clone haven't implemented.
        return None;
    }
    if grouping_sets.len() > 1 {
        // fill the grouping ID for normal agg.
        for fun in agg_funcs.iter_mut() {
            if fun.grouping_id == 0 {
                // the grouping ID hasn't set. find the targeting grouping set.
                let grouping_set_offset = grouping_sets.target_one(&fun.base.args);
                if grouping_set_offset == -1 {
                    append_warning("couldn't find a proper group set for normal agg");
                    return None;
                }
                // starting with 1
                fun.grouping_id = grouping_set_offset + 1;
            }
        }
        return Some(grouping_sets);
    }
    None
}


/// Go `adjust3StagePhaseAgg`'s single-distinct branch (`task.go:1840`).
///
/// `new_partial_aggregate_mpp` has already produced the source partial and
/// the ordinary final descriptor. This function clones that final descriptor
/// into the middle phase, changes the distinct COUNT to a SUM in the final
/// phase, and remaps ordinary aggregate arguments through the middle schema.
pub fn adjust_three_stage_single_distinct(
    partial: crate::PhysicalPlan,
    final_agg: crate::PhysicalPlan,
    column_ids: &ColumnIdAllocator,
    plan_ids: &tidb_planner_core_base::PlanIdAllocator,
) -> Result<Option<ThreeStageAggSplit>, tidb_planner_core_base::PlanError> {
    use crate::{PhysicalHashAgg, PhysicalPlan};

    let PhysicalPlan::HashAgg(mut final_hash) = final_agg else {
        return Ok(None);
    };
    let PhysicalPlan::HashAgg(partial_hash) = &partial else {
        return Ok(None);
    };
    let Some(distinct_pos) = final_hash
        .agg_funcs
        .iter()
        .position(|function| function.has_distinct)
    else {
        return Ok(None);
    };
    if final_hash
        .agg_funcs
        .iter()
        .filter(|function| function.has_distinct)
        .count()
        != 1
    {
        return Ok(None);
    }

    let mut partition_cols = Vec::with_capacity(partial_hash.group_by_items.len());
    for item in &partial_hash.group_by_items {
        let Expression::Column(column) = item else {
            return Ok(None);
        };
        let collate_id = column
            .get_static_type()
            .map(|field_type| {
                tidb_planner_property::get_collate_id_by_name_for_partition(field_type.collation_name())
            })
            .unwrap_or(-1);
        partition_cols.push(tidb_planner_property::MppPartitionColumn {
            col: column.clone(),
            collate_id,
        });
    }
    if partition_cols.is_empty() {
        return Ok(None);
    }

    // The source Clone allocates a fresh plan identity for the middle phase;
    // its child is attached later by `attach_plan_2_task`.
    let mut middle_hash = PhysicalHashAgg {
        base: final_hash.base.clone(),
        agg_funcs: final_hash.agg_funcs.clone(),
        group_by_items: final_hash.group_by_items.clone(),
        mpp_run_mode: final_hash.mpp_run_mode,
        mpp_partition_cols: final_hash.mpp_partition_cols.clone(),
        enable_3_stage_distinct_agg: final_hash.enable_3_stage_distinct_agg,
        enable_3_stage_multi_distinct_agg: final_hash.enable_3_stage_multi_distinct_agg,
        tiflash_pre_agg_mode: final_hash.tiflash_pre_agg_mode.clone(),
    };
    middle_hash.base.base.set_id(plan_ids.alloc());
    middle_hash.base.set_children_req_props(vec![Some(
        tidb_planner_property::PhysicalProperty::default(),
    )]);

    let mut middle_schema = Schema::default();
    let mut ordinary_arg_map = std::collections::HashMap::new();
    for (index, function) in middle_hash.agg_funcs.iter_mut().enumerate() {
        let output = Column::new(column_ids.alloc(), function.base.ret_type.clone());
        if index != distinct_pos {
            let Some(Expression::Column(argument)) = function.base.args.first() else {
                return Ok(None);
            };
            ordinary_arg_map.insert(argument.unique_id, output.clone());
            function.mode = AggFunctionMode::Partial2;
        } else {
            function.mode = AggFunctionMode::Partial1;
        }
        middle_schema.columns.push(output);
    }
    middle_hash
        .base
        .base
        .set_schema(Some(middle_schema.clone()));

    for (index, function) in final_hash.agg_funcs.iter_mut().enumerate() {
        if index == distinct_pos {
            // Go's middle distinct result is merged by SUM at the final
            // single-partition stage.
            function.base.name = names::SUM.into();
            function.has_distinct = false;
            function.base.args = vec![Expression::Column(middle_schema.columns[index].clone())].into();
        } else {
            let mut remapped = Vec::with_capacity(function.base.args.len());
            for argument in &function.base.args {
                let Expression::Column(column) = argument else {
                    return Ok(None);
                };
                let Some(mapped) = ordinary_arg_map.get(&column.unique_id) else {
                    return Ok(None);
                };
                remapped.push(Expression::Column(mapped.clone()));
            }
            function.base.args = remapped.into();
        }
        function.mode = AggFunctionMode::Final;
    }
    final_hash.base.set_children_req_props(vec![Some(
        tidb_planner_property::PhysicalProperty::default(),
    )]);

    Ok(Some(ThreeStageAggSplit {
        partial,
        middle: PhysicalPlan::HashAgg(crate::PlanBox::new(middle_hash)),
        final_agg: PhysicalPlan::HashAgg(final_hash),
        partition_cols,
    }))
}

/// Go `adjust3StagePhaseAgg`'s grouping-set branch
/// (`task.go:1905-2030`). It materializes the grouping-set expansion and the
/// conditional projection below the partial aggregate, then rewrites the
/// middle and final descriptors over the same output-column contract.
pub fn adjust_three_stage_multi_distinct(
    partial: crate::PhysicalPlan,
    final_agg: crate::PhysicalPlan,
    child: &crate::PhysicalPlan,
    grouping_sets: &GroupingSets,
    column_ids: &ColumnIdAllocator,
    plan_ids: &tidb_planner_core_base::PlanIdAllocator,
) -> Result<Option<MultiDistinctThreeStageAggSplit>, tidb_planner_core_base::PlanError> {
    adjust_three_stage_multi_distinct_with_group_ndv_skew_ratio(
        partial,
        final_agg,
        child,
        grouping_sets,
        column_ids,
        plan_ids,
        tidb_vardef::defaults::DEF_OPT_RISK_GROUP_NDV_SKEW_RATIO,
    )
}

/// Builds the three-stage MPP rewrite using the statement's group-NDV ratio.
pub fn adjust_three_stage_multi_distinct_with_group_ndv_skew_ratio(
    partial: crate::PhysicalPlan,
    final_agg: crate::PhysicalPlan,
    child: &crate::PhysicalPlan,
    grouping_sets: &GroupingSets,
    column_ids: &ColumnIdAllocator,
    plan_ids: &tidb_planner_core_base::PlanIdAllocator,
    group_ndv_skew_ratio: f64,
) -> Result<Option<MultiDistinctThreeStageAggSplit>, tidb_planner_core_base::PlanError> {
    use crate::expand::PhysicalExpand;
    use crate::{BasePhysicalPlan, PhysicalHashAgg, PhysicalPlan, PhysicalProjection};
    use tidb_expr::expr_util::{FunctionBuilder, RealFunctionBuilder};

    let PhysicalPlan::HashAgg(mut final_hash) = final_agg else {
        return Ok(None);
    };
    let PhysicalPlan::HashAgg(mut partial_hash) = partial else {
        return Ok(None);
    };
    let child_schema = child.schema().cloned().unwrap_or_default();

    // generate a new column as groupingID to identify which this row is targeting for.
    let mut gid_type = FieldType::new(FieldTypeCode::LongLong);
    gid_type.set_flag(gid_type.flags() | FieldTypeFlags::UNSIGNED | FieldTypeFlags::NOT_NULL);
    let mut grouping_id_col = Column::new(column_ids.alloc(), gid_type.clone());
    grouping_id_col.index = child_schema.columns.len() as i64;

    // append the physical expand op with groupingID column.
    let mut expand_schema_columns = child_schema.columns.clone();
    expand_schema_columns.push(grouping_id_col.clone());
    let expand_schema = Schema::new(expand_schema_columns.clone());
    let mut expand_base = BasePhysicalPlan::new(
        plan_ids,
        "Expand",
        child.query_block_offset(),
    );
    // Go adjust3StagePhaseAgg clones via Scale(1), then changes only rows:
    // replicated grouping-set rows do not introduce new distinct values.
    let expanded_stats = child.stats_info().map(|stats| {
        let mut expanded = stats.scale(1.0, 1.0);
        expanded.set_row_count(stats.row_count() * grouping_sets.len() as f64);
        expanded
    });
    expand_base.base.set_stats(expanded_stats.clone());
    expand_base.base.set_schema(Some(expand_schema.clone()));
    let expand = PhysicalPlan::Expand(crate::PlanBox::new(PhysicalExpand {
        base: expand_base,
        grouping_id_col: Some(grouping_id_col.clone()),
        grouping_sets: grouping_sets.clone(),
        ..PhysicalExpand::default()
    }));
    // Go clones the final aggregate into the middle one with a new base plan
    // (its plan id) before it builds `proj4Partial`.
    let middle_id = plan_ids.alloc();

    partial_hash
        .group_by_items
        .push(Expression::Column(grouping_id_col.clone()));
    if let Some(schema) = partial_hash.base.base.schema().cloned() {
        let mut schema = schema;
        schema.columns.push(grouping_id_col.clone());
        partial_hash.base.base.set_schema(Some(schema));
    }
    scale_three_stage_multi_distinct_stats(
        &mut partial_hash,
        grouping_sets,
        &grouping_id_col,
        expanded_stats.as_ref(),
        group_ndv_skew_ratio,
    );

    let eval_ctx = tidb_exprctx::ZonedNoColumns(tidb_datatype::SessionTimeZone::utc());
    let builder = RealFunctionBuilder::new(&eval_ctx);
    let mut projection_exprs = expand_schema
        .columns
        .iter()
        .cloned()
        .map(Expression::Column)
        .collect::<Vec<_>>();
    let mut projection_columns = expand_schema.columns.clone();
    for function in &mut partial_hash.agg_funcs {
        if function.has_distinct {
            continue;
        }
        let Some(argument) = function.base.args.first().cloned() else {
            return Ok(None);
        };
        let Some(grouping_id) = (function.grouping_id > 0).then_some(function.grouping_id) else {
            return Ok(None);
        };
        let argument_type = argument.static_type().cloned();
        let mut null = Constant::new_null();
        null.ret_type = argument.static_type().cloned().map(tidb_datatype::SharedFieldType::new);
        let condition = builder
            .new_function(
                "eq",
                None,
                vec![
                    Expression::Column(grouping_id_col.clone()),
                    Expression::Constant(Constant::new(
                        tidb_datatype::Datum::UInt(grouping_id as u64),
                        gid_type.clone(),
                    )),
                ],
            )
            .map_err(|error| tidb_planner_core_base::PlanError::internal(error.to_string()))?;
        let case_when = builder
            .new_function(
                "case",
                argument.static_type().cloned(),
                vec![condition, argument, Expression::Constant(null)],
            )
            .map_err(|error| tidb_planner_core_base::PlanError::internal(error.to_string()))?;
        // Go `caseWhenProjCol.RetType = fun.Args[0].GetType(ectx)`.
        let mut case_column = Column::new(
            column_ids.alloc(),
            argument_type.unwrap_or_else(|| FieldType::new(FieldTypeCode::LongLong)),
        );
        case_column.index = projection_exprs.len() as i64;
        projection_exprs.push(case_when);
        projection_columns.push(case_column.clone());
        function.base.args[0] = Expression::Column(case_column);
    }
    let mut projection_base = BasePhysicalPlan::new(
        plan_ids,
        "Projection",
        child.query_block_offset(),
    );
    projection_base.base.set_stats(expanded_stats);
    projection_base
        .base
        .set_schema(Some(Schema::new(projection_columns)));
    let partial_projection = PhysicalPlan::Projection(crate::PlanBox::new(PhysicalProjection {
        base: projection_base,
        exprs: projection_exprs,
        ..Default::default()
    }));

    let mut middle_hash = PhysicalHashAgg {
        base: final_hash.base.clone(),
        agg_funcs: final_hash.agg_funcs.clone(),
        group_by_items: final_hash.group_by_items.clone(),
        mpp_run_mode: final_hash.mpp_run_mode,
        mpp_partition_cols: final_hash.mpp_partition_cols.clone(),
        enable_3_stage_distinct_agg: final_hash.enable_3_stage_distinct_agg,
        enable_3_stage_multi_distinct_agg: final_hash.enable_3_stage_multi_distinct_agg,
        tiflash_pre_agg_mode: final_hash.tiflash_pre_agg_mode.clone(),
    };
    middle_hash.base.base.set_id(middle_id);
    middle_hash.base.set_children_req_props(vec![Some(
        tidb_planner_property::PhysicalProperty::default(),
    )]);

    let mut middle_schema = Schema::default();
    let mut ordinary_arg_map = HashMap::new();
    for function in &mut middle_hash.agg_funcs {
        let output = Column::new(column_ids.alloc(), function.base.ret_type.clone());
        if function.has_distinct {
            function.mode = AggFunctionMode::Partial1;
        } else {
            let Some(Expression::Column(argument)) = function.base.args.first() else {
                return Ok(None);
            };
            ordinary_arg_map.insert(argument.unique_id, output.clone());
            function.mode = AggFunctionMode::Partial2;
        }
        middle_schema.columns.push(output);
    }
    middle_hash
        .base
        .base
        .set_schema(Some(middle_schema.clone()));

    for (index, function) in final_hash.agg_funcs.iter_mut().enumerate() {
        if function.has_distinct {
            function.base.name = names::SUM.into();
            function.has_distinct = false;
            function.base.args = vec![Expression::Column(middle_schema.columns[index].clone())].into();
        } else {
            let mut remapped = Vec::with_capacity(function.base.args.len());
            for argument in &function.base.args {
                let Expression::Column(column) = argument else {
                    return Ok(None);
                };
                let Some(mapped) = ordinary_arg_map.get(&column.unique_id) else {
                    return Ok(None);
                };
                remapped.push(Expression::Column(mapped.clone()));
            }
            function.base.args = remapped.into();
        }
        function.mode = AggFunctionMode::Final;
        function.grouping_id = 0;
    }
    final_hash.base.set_children_req_props(vec![Some(
        tidb_planner_property::PhysicalProperty::default(),
    )]);

    let partition_cols = partial_hash
        .group_by_items
        .iter()
        .filter_map(|item| match item {
            Expression::Column(column) => Some(tidb_planner_property::MppPartitionColumn {
                collate_id: column
                    .get_static_type()
                    .map(|field_type| {
                        tidb_planner_property::get_collate_id_by_name_for_partition(
                            field_type.collation_name(),
                        )
                    })
                    .unwrap_or(-1),
                col: column.clone(),
            }),
            _ => None,
        })
        .collect();
    Ok(Some(MultiDistinctThreeStageAggSplit {
        expand,
        partial_projection,
        partial: PhysicalPlan::HashAgg(partial_hash),
        middle: PhysicalPlan::HashAgg(crate::PlanBox::new(middle_hash)),
        final_agg: PhysicalPlan::HashAgg(final_hash),
        partition_cols,
    }))
}

/// Mirrors Go `scaleStats4GroupingSets`: the Expand rows are replicated, but
/// the partial aggregate's output cardinality is the sum of the NDV for each
/// grouping layout. Existing composite NDVs are adjusted for the grouping
/// columns that become NULL in each layout and all other profile metadata is
/// retained.
fn scale_three_stage_multi_distinct_stats(
    partial: &mut crate::PhysicalHashAgg,
    grouping_sets: &GroupingSets,
    grouping_id_col: &Column,
    child_stats: Option<&StatsInfo>,
    group_ndv_skew_ratio: f64,
) {
    let Some(child_stats) = child_stats else {
        return;
    };
    // Go `groupingSet.ExtractCols`, in order.
    let grouping_sets: Vec<Vec<Column>> = grouping_sets
        .iter()
        .map(|grouping_set| {
            let mut cols = Vec::new();
            grouping_set.extract_cols(&mut cols);
            cols
        })
        .collect();
    let grouping_ids: HashSet<_> = grouping_sets
        .iter()
        .flat_map(|set| set.iter().map(|column| column.unique_id))
        .collect();
    let mut normal_group_ids = Vec::new();
    for item in &partial.group_by_items {
        for column in tidb_expr::simple_expr::column_refs(item) {
            if column.unique_id != grouping_id_col.unique_id
                && !grouping_ids.contains(&column.unique_id)
            {
                normal_group_ids.push(column.unique_id);
            }
        }
    }

    let sum_ndv = grouping_sets
        .iter()
        .map(|set| {
            let mut ids: Vec<_> = set.iter().map(|column| column.unique_id).collect();
            ids.extend(normal_group_ids.iter().copied());
            tidb_planner_cardinality::derive_stats::
                estimate_cols_ndv_with_matched_len_and_skew_ratio(
                    &ids,
                    child_stats,
                    group_ndv_skew_ratio,
                )
                .0
        })
        .sum::<f64>();
    let col_ndvs: Vec<(i64, f64)> = partial
        .base
        .base
        .stats_info()
        .map(|stats| stats.col_ndvs().keys().map(|id| (*id, sum_ndv)).collect())
        .unwrap_or_default();

    let group_ndvs = partial
        .base
        .base
        .stats_info()
        .map(|stats| {
            stats
                .group_ndvs()
                .iter()
                .map(|group| {
                    let mut ndv = group.ndv;
                    let mut intersection_ids = Vec::new();
                    for (index, column_id) in group.columns.iter().enumerate() {
                        if grouping_ids.contains(column_id) {
                            let before_len = intersection_ids.len();
                            intersection_ids.extend_from_slice(&group.columns[index..]);
                            let (increment, _) = tidb_planner_cardinality::derive_stats::
                                estimate_cols_ndv_with_matched_len_and_skew_ratio(
                                    &intersection_ids,
                                    child_stats,
                                    group_ndv_skew_ratio,
                                );
                            ndv += increment;
                            intersection_ids.truncate(before_len);
                        }
                        intersection_ids.push(*column_id);
                    }
                    GroupNdv {
                        columns: group.columns.clone(),
                        ndv,
                    }
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let Some(old_stats) = partial.base.base.stats_info() else {
        return;
    };
    let mut new_stats = StatsInfo::new(sum_ndv, col_ndvs)
        .with_stats_version(old_stats.stats_version())
        .with_group_ndvs(group_ndvs);
    if let Some(hist_coll) = old_stats.hist_coll().cloned() {
        new_stats = new_stats.with_hist_coll(hist_coll);
    }
    partial.base.base.set_stats(Some(new_stats));
}

/// Go `BasePhysicalAgg.ConvertAvgForMPP` (`base_physical_agg.go:209`).
///
/// TiFlash's MPP aggregation contract exposes AVG as a COUNT/SUM pair and
/// reconstructs the original AVG in a projection above the aggregate.  This
/// mutates the supplied physical HashAgg to the pair and returns that
/// projection.  A non-AVG aggregate returns `None` without changing the
/// plan.
pub fn convert_avg_for_mpp(
    plan: &mut crate::PhysicalPlan,
    alloc: &ColumnIdAllocator,
    plan_ids: &tidb_planner_core_base::PlanIdAllocator,
) -> Result<Option<crate::PhysicalProjection>, tidb_planner_core_base::PlanError> {
    use crate::{BasePhysicalPlan, PhysicalPlan, PhysicalProjection};
    use tidb_expression_aggregation::names;
    use tidb_expr::expr_util::{FunctionBuilder, RealFunctionBuilder};

    let PhysicalPlan::HashAgg(agg) = plan else {
        return Ok(None);
    };
    let Some(original_schema) = agg.base.base.schema().cloned() else {
        return Ok(None);
    };
    // Go: no avg leaves the aggregation alone -- except a final (or
    // complete) aggregation, which always gets the projection, because
    // TiFlash's aggregation output (aggregates plus group-by columns) is not
    // TiDB's final schema.
    let is_final_agg = agg.agg_funcs.first().is_some_and(|function| {
        matches!(function.mode, AggFunctionMode::Final | AggFunctionMode::Complete)
    });
    if !is_final_agg
        && !agg
            .agg_funcs
            .iter()
            .any(|function| function.name() == names::AVG)
    {
        return Ok(None);
    }

    let ctx = tidb_exprctx::ZonedNoColumns(tidb_datatype::SessionTimeZone::utc());
    let builder = RealFunctionBuilder::new(&ctx);
    let mut new_schema = Schema {
        columns: Vec::with_capacity(original_schema.columns.len() + agg.agg_funcs.len()),
        pk_or_uk: original_schema.pk_or_uk.clone(),
        nullable_uk: original_schema.nullable_uk.clone(),
    };
    let mut new_agg_funcs = Vec::with_capacity(agg.agg_funcs.len() * 2);
    let mut projection_exprs = Vec::with_capacity(original_schema.columns.len());

    for (index, function) in agg.agg_funcs.iter().enumerate() {
        let Some(output_column) = original_schema.columns.get(index) else {
            return Ok(None);
        };
        if function.name() != names::AVG {
            new_agg_funcs.push(function.clone());
            new_schema.columns.push(output_column.clone());
            projection_exprs.push(Expression::Column(output_column.clone()));
            continue;
        }

        let mut count = function.clone();
        count.base.name = names::COUNT.into();
        if count.base.type_infer(&ctx).is_err() {
            return Ok(None);
        }
        let count_column = Column::new(alloc.alloc(), count.base.ret_type.clone());

        let mut sum = function.clone();
        sum.base.name = names::SUM.into();
        if sum
            .base
            .type_infer_4_avg_sum(&function.base.ret_type)
            .is_err()
        {
            return Ok(None);
        }
        let mut sum_column = output_column.clone();
        sum_column.ret_type = Some(tidb_datatype::SharedFieldType::new(sum.base.ret_type.clone()));

        new_agg_funcs.push(count);
        new_agg_funcs.push(sum);
        new_schema.columns.push(count_column.clone());
        new_schema.columns.push(sum_column.clone());

        let count_expr = Expression::Column(count_column.clone());
        let zero = Expression::Constant(tidb_expr::constant::Constant::new_zero());
        let condition = builder
            .new_function("eq", None, vec![count_expr.clone(), zero])
            .map_err(|error| tidb_planner_core_base::PlanError::internal(error.to_string()))?;
        let denominator = builder
            .new_function(
                "case",
                None,
                vec![
                    condition,
                    Expression::Constant(tidb_expr::constant::Constant::new_one()),
                    count_expr,
                ],
            )
            .map_err(|error| tidb_planner_core_base::PlanError::internal(error.to_string()))?;
        let quotient = builder
            .new_function(
                "div",
                Some(
                    output_column.ret_type.as_deref().map_or_else(|| function.base.ret_type.clone(), tidb_datatype::FieldType::clone),
                ),
                vec![Expression::Column(sum_column), denominator],
            )
            .map_err(|error| tidb_planner_core_base::PlanError::internal(error.to_string()))?;
        projection_exprs.push(quotient);
    }
    for output_column in original_schema.columns.iter().skip(agg.agg_funcs.len()) {
        projection_exprs.push(Expression::Column(output_column.clone()));
    }

    agg.agg_funcs = new_agg_funcs.into();
    agg.base.base.set_schema(Some(new_schema));
    let mut projection_base =
        BasePhysicalPlan::new(plan_ids, "Projection", agg.base.base.query_block_offset());
    projection_base
        .base
        .set_stats_shared(agg.base.base.stats_shared().cloned());
    projection_base
        .base
        .set_schema(Some(original_schema.clone()));
    if let Some(prop) = agg.base.child_req_prop(0) {
        projection_base.set_children_req_props(vec![Some(prop.clone_essential_fields())]);
    }
    Ok(Some(PhysicalProjection {
        base: projection_base,
        exprs: projection_exprs,
        calculate_no_delay: false,
        avoid_column_evaluator: false,
    }))
}

/// Go `genFirstRowAggForGroupBy` (`:441`): one `firstrow(item)` per group-by
/// item, for the TiDB-cop case whose executor does not output group-by
/// values.
pub fn gen_first_row_agg_for_group_by(
    ctx: &impl Columns,
    group_by_items: &[Expression],
) -> Result<Vec<AggFuncDesc>, tidb_expression_aggregation::AggDescError> {
    let mut agg_funcs = Vec::with_capacity(group_by_items.len());
    for group_by in group_by_items {
        agg_funcs.push(AggFuncDesc::new(
            ctx,
            names::FIRST_ROW,
            vec![group_by.clone()],
            false,
        )?);
    }
    Ok(agg_funcs)
}

/// Go `computePartialCursorOffset` (`:507`).
fn compute_partial_cursor_offset(name: &str) -> usize {
    let mut offset = 0;
    if need_count(name) {
        offset += 1;
    }
    if need_value(name) {
        offset += 1;
    }
    if name == names::APPROX_COUNT_DISTINCT {
        offset += 1;
    }
    offset
}

/// Go `RemoveUnnecessaryFirstRow` (`:460`): a partial `firstrow(expr)` whose
/// argument already IS a group-by item is dropped — its value arrives through
/// the group-by schema — and the FINAL firstrow's argument is redirected to
/// the final group-by column. Returns the surviving partial functions;
/// `final_agg_funcs` is mutated exactly where Go writes through
/// `firstRowFuncMap`.
pub fn remove_unnecessary_first_row(
    final_agg_funcs: &mut [AggFuncDesc],
    final_gby_items: &[Expression],
    partial_agg_funcs: Vec<AggFuncDesc>,
    partial_gby_items: &[Expression],
    partial_schema: &mut Schema,
    first_row_func_map: &[(usize, usize)],
) -> Vec<AggFuncDesc> {
    let mut partial_cursor = 0;
    let mut new_agg_funcs = Vec::with_capacity(partial_agg_funcs.len());
    for (partial_index, agg_func) in partial_agg_funcs.into_iter().enumerate() {
        if agg_func.name() == names::FIRST_ROW {
            let mut can_optimize = false;
            for (j, gby_expr) in partial_gby_items.iter().enumerate() {
                if j >= final_gby_items.len() {
                    // After distinct push, the partial group-by can be longer
                    // than the final one (`select a, count(distinct a)`); the
                    // root task's firstrow cannot be removed.
                    break;
                }
                // A constant group-by item is skipped: for
                // `SELECT DISTINCT SQRT(1)` the `firstrow(SQRT(1))` must
                // stay.
                if matches!(gby_expr, Expression::Constant(_)) {
                    continue;
                }
                if gby_expr.equal(&agg_func.base.args[0]) {
                    can_optimize = true;
                    if let Some((_, final_index)) = first_row_func_map.iter().find(|(partial, _)| *partial == partial_index) {
                        final_agg_funcs[*final_index].base.args[0] = final_gby_items[j].clone();
                    }
                    break;
                }
            }
            if can_optimize {
                partial_schema.columns.remove(partial_cursor);
                continue;
            }
        }
        partial_cursor += compute_partial_cursor_offset(agg_func.name());
        new_agg_funcs.push(agg_func);
    }
    new_agg_funcs
}

/// Go's `types.NewFieldType(mysql.TypeLonglong)` count column: `Flen` 21,
/// binary charset and collation.
fn count_column_type() -> FieldType {
    let mut ft = FieldType::new(FieldTypeCode::LongLong);
    ft.set_flen(21);
    ft.set_charset_name("binary");
    ft.set_collation_name("binary");
    ft
}

/// Go's `mysql.TypeString` sketch column for `approx_count_distinct`:
/// binary charset/collation plus `NotNullFlag`.
fn approx_count_distinct_column_type() -> FieldType {
    let mut ft = FieldType::new(FieldTypeCode::String);
    ft.set_charset_name("binary");
    ft.set_collation_name("binary");
    ft.set_flag(ft.flags() | tidb_datatype::FieldTypeFlags::NOT_NULL);
    ft
}

/// The mutable split state Go's `getDistinctExpr` closure captures.
struct DistinctState<'a> {
    partial: &'a mut AggInfo,
    partial_gby_schema: &'a mut Schema,
    partial_cursor: &'a mut usize,
}

/// Go `getDistinctExpr` (`:668`): route one distinct argument through the
/// partial group-by, allocating a column for it if it is not one already,
/// and — outside cop, or for group_concat order-by items — a `firstrow` to
/// carry it.
fn get_distinct_expr(
    ctx: &impl Columns,
    alloc: &ColumnIdAllocator,
    state: &mut DistinctState<'_>,
    distinct_arg: &Expression,
    only_add_first_row: bool,
    partial_is_cop: bool,
) -> Expression {
    let mut ret: Option<Expression> = None;
    // 1. An argument already in the group-by list, with the exact type,
    //    reuses that group-by column.
    for (j, gby_expr) in state.partial.group_by_items.iter().enumerate() {
        let types_equal = match (gby_expr.static_type(), distinct_arg.static_type()) {
            (Some(left), Some(right)) => left.equal(right),
            _ => false,
        };
        if gby_expr.equal(distinct_arg) && types_equal {
            ret = Some(Expression::Column(
                state.partial_gby_schema.columns[j].clone(),
            ));
            break;
        }
    }
    if ret.is_none() {
        let gby_col = if let Expression::Column(col) = distinct_arg {
            col.clone()
        } else {
            Column::new(
                alloc.alloc(),
                distinct_arg
                    .static_type()
                    .cloned()
                    .unwrap_or_else(|| FieldType::new(FieldTypeCode::LongLong)),
            )
        };
        // 2. Add the group-by item if needed.
        if !only_add_first_row {
            state.partial.group_by_items.push(distinct_arg.clone());
            state.partial_gby_schema.append([gby_col.clone()]);
            ret = Some(Expression::Column(gby_col.clone()));
        }
        // 3. Add `firstrow()` if needed: a cop partial outputs group-by
        //    values through its schema, so the firstrow is redundant there;
        //    group_concat order-by items always take one.
        if !partial_is_cop || only_add_first_row {
            let first_row =
                AggFuncDesc::new(ctx, names::FIRST_ROW, vec![distinct_arg.clone()], false)
                    .unwrap_or_else(|error| {
                        // Go: `panic("NewAggFuncDesc FirstRow meets error: " + ...)`.
                        panic!("NewAggFuncDesc FirstRow meets error: {error:?}")
                    });
            let mut new_col = gby_col;
            new_col.ret_type = Some(tidb_datatype::SharedFieldType::new(first_row.base.ret_type.clone()));
            state.partial.agg_funcs.push(first_row);
            state.partial.schema.append([new_col.clone()]);
            if only_add_first_row {
                ret = Some(Expression::Column(new_col));
            }
            *state.partial_cursor += 1;
        }
    }
    ret.expect("getDistinctExpr always resolves through one of its three steps")
}

/// Go `BuildFinalModeAggregation` (`:600`). `None` is Go's
/// `partial == nil, final == original` return: the aggregation must run in
/// ONE phase (group_concat with order-by but no distinct, or a failed
/// avg-split type inference).
///
/// `partial_is_cop` and `is_mpp_task` carry Go's meanings; the live callers
/// in this port pass `(true, false)`, but every branch both flags gate is
/// ported.
#[allow(clippy::too_many_lines)] // Go's own comment: "This for loop is ugly".
pub fn build_final_mode_aggregation(
    ctx: &impl Columns,
    alloc: &ColumnIdAllocator,
    original: &AggInfo,
    partial_is_cop: bool,
    is_mpp_task: bool,
) -> Option<FinalModeSplit> {
    build_final_mode_aggregation_of(
        ctx,
        alloc,
        AggInfoRef {
            agg_funcs: &original.agg_funcs,
            group_by_items: &original.group_by_items,
            schema: &original.schema,
        },
        partial_is_cop,
        is_mpp_task,
    )
}

/// [`AggInfo`] borrowed from the aggregate being split: Go passes the
/// operator's own slices.
#[derive(Clone, Copy)]
pub struct AggInfoRef<'a> {
    /// Go `AggFuncs`.
    pub agg_funcs: &'a [AggFuncDesc],
    /// Go `GroupByItems`.
    pub group_by_items: &'a [Expression],
    /// Go `Schema`.
    pub schema: &'a Schema,
}

/// [`build_final_mode_aggregation`] over borrowed parts.
pub fn build_final_mode_aggregation_of(
    ctx: &impl Columns,
    alloc: &ColumnIdAllocator,
    original: AggInfoRef<'_>,
    partial_is_cop: bool,
    is_mpp_task: bool,
) -> Option<FinalModeSplit> {
    let mut first_row_func_map = FirstRowFuncMap::new();
    let mut partial = AggInfo {
        agg_funcs: Vec::with_capacity(original.agg_funcs.len()),
        group_by_items: original.group_by_items.to_vec(),
        schema: Schema::default(),
    };
    let mut partial_cursor = 0usize;
    let mut final_agg = AggInfo {
        agg_funcs: Vec::with_capacity(original.agg_funcs.len()),
        group_by_items: Vec::with_capacity(original.group_by_items.len()),
        schema: original.schema.clone(),
    };

    let mut partial_gby_schema = Schema::default();
    // Add group-by columns: an expression that is not already a column gets a
    // fresh plan column carrying its type.
    for gby_expr in &partial.group_by_items {
        let gby_col = if let Expression::Column(col) = gby_expr {
            col.clone()
        } else {
            Column::new(
                alloc.alloc(),
                gby_expr
                    .static_type()
                    .cloned()
                    .unwrap_or_else(|| FieldType::new(FieldTypeCode::LongLong)),
            )
        };
        partial_gby_schema.append([gby_col.clone()]);
        final_agg.group_by_items.push(Expression::Column(gby_col));
    }

    for (i, agg_func) in original.agg_funcs.iter().enumerate() {
        // Go builds `finalAggFunc` field by field; the base fields land at
        // the end of the loop body exactly as Go's trailing assignments do.
        let mut final_name = agg_func.base.name.clone();
        let mut final_mode = AggFunctionMode::Complete;
        let mut final_has_distinct = false;
        let mut final_order_by_items = agg_func.order_by_items.clone();
        let mut final_grouping_id = 0;
        let mut args = tidb_hack::shared::ListItems::<Expression>::with_capacity(agg_func.base.args.len());
        if agg_func.has_distinct {
            // eg: SELECT COUNT(DISTINCT a), SUM(b) FROM t GROUP BY c —
            // the cop half groups by (c, a) and the root keeps the distinct
            // aggregate over the pushed column.
            let mut state = DistinctState {
                partial: &mut partial,
                partial_gby_schema: &mut partial_gby_schema,
                partial_cursor: &mut partial_cursor,
            };
            let arg_count = agg_func.base.args.len();
            for (j, distinct_arg) in agg_func.base.args.iter().enumerate() {
                // The last arg of group_concat is the separator: it goes to
                // the final half untouched.
                if agg_func.name() == names::GROUP_CONCAT && j + 1 == arg_count {
                    args.push(distinct_arg.clone());
                    continue;
                }
                args.push(get_distinct_expr(
                    ctx,
                    alloc,
                    &mut state,
                    distinct_arg,
                    false,
                    partial_is_cop,
                ));
            }

            let mut by_items = Vec::with_capacity(agg_func.order_by_items.len());
            for by_item in &agg_func.order_by_items {
                by_items.push(ByItems::new(
                    get_distinct_expr(ctx, alloc, &mut state, &by_item.expr, true, partial_is_cop),
                    by_item.desc,
                ));
            }

            if is_mpp_task && agg_func.grouping_id > 0 {
                // Keep the groupingID, else the split final aggregate loses
                // its grouping info.
                final_grouping_id = agg_func.grouping_id;
            }

            final_order_by_items = by_items;
            final_has_distinct = agg_func.has_distinct;
            // If the original mode is already partial (an Agg above a
            // PartitionUnion), the final becomes Partial2.
            if agg_func.mode == AggFunctionMode::Complete {
                final_mode = AggFunctionMode::Complete;
            } else if matches!(
                agg_func.mode,
                AggFunctionMode::Partial1 | AggFunctionMode::Partial2
            ) {
                final_mode = AggFunctionMode::Partial2;
            }
        } else {
            if agg_func.name() == names::GROUP_CONCAT && !agg_func.order_by_items.is_empty() {
                // group_concat with order-by but without distinct runs in one
                // phase only.
                return None;
            }
            // The variance/stddev family keeps a (count, sum, variance)
            // partial state that neither `NeedCount` nor `NeedValue` exposes,
            // so a two-phase split would leave the final descriptor without
            // an argument. Run it in one phase, as the executor's
            // `AggState::update` requires.
            if matches!(
                agg_func.name(),
                names::VAR_POP | names::VAR_SAMP | names::STDDEV_POP | names::STDDEV_SAMP
            ) {
                return None;
            }
            if need_count(&final_name) {
                if is_mpp_task && final_name == names::COUNT {
                    // For MPP the final count() merges by sum().
                    final_name = names::SUM.into();
                } else {
                    partial
                        .schema
                        .append([Column::new(alloc.alloc(), count_column_type())]);
                    args.push(Expression::Column(
                        partial.schema.columns[partial_cursor].clone(),
                    ));
                    partial_cursor += 1;
                }
            }
            if final_name == names::APPROX_COUNT_DISTINCT {
                partial.schema.append([Column::new(
                    alloc.alloc(),
                    approx_count_distinct_column_type(),
                )]);
                args.push(Expression::Column(
                    partial.schema.columns[partial_cursor].clone(),
                ));
                partial_cursor += 1;
            }
            if need_value(&final_name) {
                // Go's max_count/min_count partial state is [count,
                // extrema value].  The extrema column must retain the
                // original argument type (including charset/collation), not
                // the aggregate's count-shaped return type; the final
                // descriptor compares this column as the same value type.
                let value_ret_type =
                    if matches!(final_name.as_str(), names::MAX_COUNT | names::MIN_COUNT) {
                        agg_func
                            .base
                            .args
                            .first()
                            .and_then(Expression::static_type)
                            .cloned()
                            .unwrap_or_else(|| {
                                original.schema.columns[i].ret_type.as_deref().map_or_else(|| FieldType::new(FieldTypeCode::LongLong), tidb_datatype::FieldType::clone)
                            })
                    } else {
                        original.schema.columns[i].ret_type.as_deref().map_or_else(|| FieldType::new(FieldTypeCode::LongLong), tidb_datatype::FieldType::clone)
                    };
                partial
                    .schema
                    .append([Column::new(alloc.alloc(), value_ret_type)]);
                args.push(Expression::Column(
                    partial.schema.columns[partial_cursor].clone(),
                ));
                partial_cursor += 1;
            }
            if agg_func.name() == names::AVG {
                let mut cnt_agg = agg_func.clone();
                cnt_agg.base.name = names::COUNT.into();
                if cnt_agg.base.type_infer(ctx).is_err() {
                    // must not happen (Go's comment) — one phase.
                    return None;
                }
                partial.schema.columns[partial_cursor - 2].ret_type =
                    Some(tidb_datatype::SharedFieldType::new(cnt_agg.base.ret_type.clone()));
                // Deep clone, to avoid sharing the arguments.
                let mut sum_agg = agg_func.clone();
                sum_agg.base.name = names::SUM.into();
                if sum_agg
                    .base
                    .type_infer_4_avg_sum(&agg_func.base.ret_type)
                    .is_err()
                {
                    return None;
                }
                partial.schema.columns[partial_cursor - 1].ret_type =
                    Some(tidb_datatype::SharedFieldType::new(sum_agg.base.ret_type.clone()));
                partial.agg_funcs.push(cnt_agg);
                partial.agg_funcs.push(sum_agg);
            } else if agg_func.name() == names::APPROX_COUNT_DISTINCT
                || agg_func.name() == names::GROUP_CONCAT
            {
                let mut new_agg_func = agg_func.clone();
                new_agg_func.base.ret_type = partial.schema.columns[partial_cursor - 1].ret_type.as_deref().map_or_else(|| FieldType::new(FieldTypeCode::LongLong), tidb_datatype::FieldType::clone);
                partial.agg_funcs.push(new_agg_func);
                if agg_func.name() == names::GROUP_CONCAT {
                    // Append the trailing separator arg.
                    args.push(agg_func.base.args[agg_func.base.args.len() - 1].clone());
                }
            } else {
                // Other descriptors just split into two identical halves.
                let partial_func_desc = agg_func.clone();
                if agg_func.name() == names::FIRST_ROW {
                    first_row_func_map.push((partial.agg_funcs.len(), i));
                }
                partial.agg_funcs.push(partial_func_desc);
            }

            if agg_func.mode == AggFunctionMode::Complete {
                final_mode = AggFunctionMode::Final;
            } else if matches!(
                agg_func.mode,
                AggFunctionMode::Partial1 | AggFunctionMode::Partial2
            ) {
                final_mode = AggFunctionMode::Partial2;
            }
            if is_mpp_task && agg_func.grouping_id > 0 {
                final_grouping_id = agg_func.grouping_id;
            }
        }

        final_agg.agg_funcs.push(AggFuncDesc {
            base: tidb_expression_aggregation::BaseFuncDesc {
                name: final_name,
                args: args.into(),
                ret_type: agg_func.base.ret_type.clone(),
            },
            mode: final_mode,
            has_distinct: final_has_distinct,
            order_by_items: final_order_by_items,
            grouping_id: final_grouping_id,
        });
    }
    partial
        .schema
        .append(partial_gby_schema.columns.iter().cloned());
    if partial_is_cop {
        for func in &mut partial.agg_funcs {
            func.mode = AggFunctionMode::Partial1;
        }
    }
    Some(FinalModeSplit {
        partial,
        final_agg,
        first_row_func_map,
    })
}



/// Go `CheckAggCanPushCop` (`base_physical_agg.go:522`) for the TiKV store.
///
/// Ported checks, in Go's order: virtual/correlated columns in arguments,
/// `CheckAggPushDown` (with the default empty push-down blacklist Go reads
/// from the session), argument pushability, order-by-item pushability, and
/// the same two group-by checks. Go's final `AggFuncToPBExpr != nil` probe
/// includes the client request capability check from `pkg/kv/checker.go`:
/// having a PB mapping alone does not make JSON or variance aggregates
/// pushable.
#[must_use]
pub fn check_agg_can_push_cop_tikv(
    agg_funcs: &[AggFuncDesc],
    group_by_items: &[Expression],
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    report: &dyn Fn(String),
) -> bool {
    check_agg_can_push_cop(
        agg_funcs,
        group_by_items,
        tidb_kv::store_type::StoreType::TiKv,
        blacklist,
        report,
    )
}

/// Go `CheckAggCanPushCop` for a task served by `store`. Each refusal is
/// reported (`report`: Go's push-down context, the statement's warnings under
/// EXPLAIN and its extra warnings otherwise), the push-down checks' own
/// refusals first, then `Aggregation can not be pushed to <store> because
/// <reason>`.
#[must_use]
pub fn check_agg_can_push_cop(
    agg_funcs: &[AggFuncDesc],
    group_by_items: &[Expression],
    store: tidb_kv::store_type::StoreType,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    report: &dyn Fn(String),
) -> bool {
    let mut ret = true;
    let mut reason = String::new();
    for agg_func in agg_funcs {
        // if the aggFunc contain VirtualColumn or CorrelatedColumn, it can not be pushed down.
        if tidb_expr::expr_util::predicates::contain_virtual_column(&agg_func.base.args)
            || tidb_expr::expr_util::predicates::contain_correlated_column(&agg_func.base.args)
        {
            reason = format!(
                "expressions of AggFunc `{}` contain virtual column or correlated column, which is not supported now",
                agg_func.name()
            );
            ret = false;
            break;
        }
        if !tidb_expression_aggregation::check_agg_push_down(agg_func, store, blacklist) {
            reason = format!("AggFunc `{}` is not supported now", agg_func.name());
            ret = false;
            break;
        }
        if !tidb_expr::infer_pushdown::can_exprs_push_down_with_extra_info(
            &agg_func.base.args,
            store,
            blacklist,
            agg_func.name() == "sum",
            report,
        ) {
            reason = format!("arguments of AggFunc `{}` contains unsupported exprs", agg_func.name());
            ret = false;
            break;
        }
        if !agg_func.order_by_items.is_empty() {
            let exprs: Vec<Expression> = agg_func
                .order_by_items
                .iter()
                .map(|item| item.expr.clone())
                .collect();
            if !tidb_expr::infer_pushdown::can_exprs_push_down_reporting(&exprs, store, blacklist, report) {
                reason = format!(
                    "arguments of AggFunc `{}` contains unsupported exprs in order-by clause",
                    agg_func.name()
                );
                ret = false;
                break;
            }
        }
        // AggFuncToPBExpr asks RequestTypeSupportedChecker before encoding.
        // Keep its aggregate set here; CheckAggPushDown applies store limits.
        if !matches!(
            agg_func.name(),
            names::COUNT
                | names::FIRST_ROW
                | names::MAX
                | names::MIN
                | names::SUM
                | names::AVG
                | names::SUM_INT
                | names::MAX_COUNT
                | names::MIN_COUNT
                | names::BIT_XOR
                | names::BIT_AND
                | names::BIT_OR
                | names::APPROX_COUNT_DISTINCT
                | names::GROUP_CONCAT
        ) {
            reason = format!("AggFunc `{}` can not be converted to pb expr", agg_func.name());
            ret = false;
            break;
        }
    }
    if ret && tidb_expr::expr_util::predicates::contain_virtual_column(group_by_items) {
        reason = "groupByItems contain virtual columns, which is not supported now".to_owned();
        ret = false;
    }
    if ret && !tidb_expr::infer_pushdown::can_exprs_push_down_reporting(group_by_items, store, blacklist, report) {
        reason = "groupByItems contain unsupported exprs".to_owned();
        ret = false;
    }
    if !ret {
        let storage_name = if store == tidb_kv::store_type::StoreType::Unspecified {
            "storage layer"
        } else {
            store.name()
        };
        report(format!("Aggregation can not be pushed to {storage_name} because {reason}"));
    }
    ret
}

/// Go `checkCanPushDownToMPP`: MPP does not support DISTINCT except for
/// COUNT and GROUP_CONCAT, nor APPROX_COUNT_DISTINCT; the rest is
/// `CheckAggCanPushCop(TiFlash)`.
#[must_use]
pub fn check_can_push_down_to_mpp(
    agg_funcs: &[AggFuncDesc],
    group_by_items: &[Expression],
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    report: &dyn Fn(String),
) -> bool {
    let has_unsupported_distinct = agg_funcs.iter().any(|agg| {
        // MPP does not support distinct except count distinct now
        (agg.has_distinct && agg.name() != names::COUNT && agg.name() != names::GROUP_CONCAT)
            // MPP does not support AggFuncApproxCountDistinct now
            || agg.name() == names::APPROX_COUNT_DISTINCT
    });
    if has_unsupported_distinct {
        report(
            "Aggregation can not be pushed to storage layer in mpp mode because it contains agg function with distinct"
                .to_owned(),
        );
        return false;
    }
    check_agg_can_push_cop(agg_funcs, group_by_items, tidb_kv::store_type::StoreType::TiFlash, blacklist, report)
}

/// Go `BasePhysicalAgg.NewPartialAggregate` (`base_physical_agg.go:279`) for
/// a TiKV cop task: `(None, plan)` is Go's `(nil, p.Self)` — the aggregate
/// stays whole — and `(Some(partial), final)` is the split, the partial
/// keeping the original plan's id and stats (Go mutates `p` into it) and the
/// final sharing those stats above it and receiving a fresh physical-plan ID.
///
/// The `copTaskType == kv.TiDB` firstrow-appending arm is not reachable: the
/// only caller hands TiKV cop tasks. Go's expression context is consulted
/// ONLY for argument types during `TypeInfer` on this path, which is why a
/// column-free context is exact here.
pub fn new_partial_aggregate(
    ctx: &impl Columns,
    alloc: &ColumnIdAllocator,
    plan: crate::PhysicalPlan,
    plan_ids: &tidb_planner_core_base::PlanIdAllocator,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    report: &dyn Fn(String),
) -> Result<
    (
        Option<crate::PhysicalPlan>,
        crate::PhysicalPlan,
    ),
    tidb_planner_core_base::PlanError,
> {
    new_partial_aggregate_with_mode(ctx, alloc, plan, plan_ids, false, blacklist, report)
}

/// Go `BasePhysicalAgg.NewPartialAggregate(kv.TiFlash, true)` for an MPP
/// fragment.  The MPP split keeps DISTINCT forms that TiFlash supports and
/// changes a final COUNT merge into SUM through
/// [`build_final_mode_aggregation`].
pub fn new_partial_aggregate_mpp(
    ctx: &impl Columns,
    alloc: &ColumnIdAllocator,
    plan: crate::PhysicalPlan,
    plan_ids: &tidb_planner_core_base::PlanIdAllocator,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    report: &dyn Fn(String),
) -> Result<
    (
        Option<crate::PhysicalPlan>,
        crate::PhysicalPlan,
    ),
    tidb_planner_core_base::PlanError,
> {
    new_partial_aggregate_for_store(ctx, alloc, plan, plan_ids, tidb_kv::store_type::StoreType::TiFlash, true, blacklist, report)
}

/// Go `BasePhysicalAgg.NewPartialAggregate(kv.TiDB, false)` for a cop task
/// served by TiDB (a cluster table's scan).
pub fn new_partial_aggregate_tidb(
    ctx: &impl Columns,
    alloc: &ColumnIdAllocator,
    plan: crate::PhysicalPlan,
    plan_ids: &tidb_planner_core_base::PlanIdAllocator,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    report: &dyn Fn(String),
) -> Result<
    (
        Option<crate::PhysicalPlan>,
        crate::PhysicalPlan,
    ),
    tidb_planner_core_base::PlanError,
> {
    new_partial_aggregate_for_store(ctx, alloc, plan, plan_ids, tidb_kv::store_type::StoreType::TiDb, false, blacklist, report)
}

/// Go `NewPartialAggregate(kv.TiFlash, false)` for the MPP-TiDB mode: the
/// partial runs in TiFlash, but its final descriptor remains a normal COUNT
/// merge because TiDB, rather than TiFlash, owns that final stage.
pub fn new_partial_aggregate_mpp_tidb(
    ctx: &impl Columns,
    alloc: &ColumnIdAllocator,
    plan: crate::PhysicalPlan,
    plan_ids: &tidb_planner_core_base::PlanIdAllocator,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    report: &dyn Fn(String),
) -> Result<
    (
        Option<crate::PhysicalPlan>,
        crate::PhysicalPlan,
    ),
    tidb_planner_core_base::PlanError,
> {
    new_partial_aggregate_for_store(ctx, alloc, plan, plan_ids, tidb_kv::store_type::StoreType::TiFlash, false, blacklist, report)
}

fn new_partial_aggregate_with_mode(
    ctx: &impl Columns,
    alloc: &ColumnIdAllocator,
    plan: crate::PhysicalPlan,
    plan_ids: &tidb_planner_core_base::PlanIdAllocator,
    is_mpp: bool,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    report: &dyn Fn(String),
) -> Result<
    (
        Option<crate::PhysicalPlan>,
        crate::PhysicalPlan,
    ),
    tidb_planner_core_base::PlanError,
> {
    new_partial_aggregate_for_store(ctx, alloc, plan, plan_ids, tidb_kv::store_type::StoreType::TiKv, is_mpp, blacklist, report)
}

/// Go `containsMaxMinCountAgg` (`base_physical_agg.go:525`).
pub(crate) fn contains_max_min_count_agg(agg_funcs: &[AggFuncDesc]) -> bool {
    agg_funcs
        .iter()
        .any(|agg_func| tidb_expression_aggregation::is_max_min_count(agg_func.name()))
}

fn new_partial_aggregate_for_store(
    ctx: &impl Columns,
    alloc: &ColumnIdAllocator,
    plan: crate::PhysicalPlan,
    plan_ids: &tidb_planner_core_base::PlanIdAllocator,
    store: tidb_kv::store_type::StoreType,
    is_mpp: bool,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    report: &dyn Fn(String),
) -> Result<
    (
        Option<crate::PhysicalPlan>,
        crate::PhysicalPlan,
    ),
    tidb_planner_core_base::PlanError,
> {
    use crate::PhysicalPlan;
    let (agg_funcs, group_by_items, is_stream, mpp_run_mode) = match &plan {
        PhysicalPlan::HashAgg(agg) => (
            &agg.agg_funcs,
            &agg.group_by_items,
            false,
            Some(agg.mpp_run_mode),
        ),
        PhysicalPlan::StreamAgg(agg) => (&agg.agg_funcs, &agg.group_by_items, true, None),
        _ => {
            return Err(tidb_planner_core_base::PlanError::internal(
                "NewPartialAggregate over a non-aggregate plan",
            ))
        }
    };
    // Check if this aggregation can push down.
    let can_push = check_agg_can_push_cop(agg_funcs, group_by_items, store, blacklist, report);
    if !can_push {
        return Ok((None, plan));
    }
    // max_count/min_count currently support only one-stage execution on TiFlash.
    // Do not split them into partial/final here.
    if store == tidb_kv::store_type::StoreType::TiFlash && contains_max_min_count_agg(agg_funcs) {
        return Ok((None, plan));
    }
    let no_schema = Schema::default();
    let original = AggInfoRef {
        agg_funcs,
        group_by_items,
        schema: plan.schema().unwrap_or(&no_schema),
    };
    let Some(mut split) = build_final_mode_aggregation_of(ctx, alloc, original, true, is_mpp) else {
        return Ok((None, plan));
    };
    // A stream aggregate whose split grew the group-by (a pushed distinct
    // argument) cannot keep its order contract: stay whole.
    if is_stream && split.partial.group_by_items.len() != split.final_agg.group_by_items.len() {
        return Ok((None, plan));
    }
    // Remove unnecessary FirstRow.
    let partial_funcs = std::mem::take(&mut split.partial.agg_funcs);
    split.partial.agg_funcs = remove_unnecessary_first_row(
        &mut split.final_agg.agg_funcs,
        &split.final_agg.group_by_items,
        partial_funcs,
        &split.partial.group_by_items,
        &mut split.partial.schema,
        &split.first_row_func_map,
    );
    if store == tidb_kv::store_type::StoreType::TiDb {
        // Go: "since TiDB coprocessor reuse the TiDB executor, and TiDB
        // aggregation executor won't output the group by value, so we need
        // add `firstrow` aggregation function to output the group by value."
        let Ok(first_rows) = gen_first_row_agg_for_group_by(ctx, &split.partial.group_by_items)
        else {
            return Ok((None, plan));
        };
        split.partial.agg_funcs.extend(first_rows);
    }
    // Go mutates `p` into the partial half (same plan id, same stats) and
    // Init's a NEW final of the same kind above it, with
    // `ExpectedCnt: math.MaxFloat64` and `p`'s stats.
    let mut final_base =
        crate::BasePhysicalPlan::new(plan_ids, plan.tp(), plan.query_block_offset());
    final_base.base.set_stats_shared(plan.stats_shared().cloned());
    final_base.set_children_req_props(vec![Some(
        tidb_planner_property::PhysicalProperty::default(),
    )]);
    let mut final_plan = match &plan {
        PhysicalPlan::HashAgg(_) => PhysicalPlan::HashAgg(crate::PlanBox::new(crate::PhysicalHashAgg {
            base: final_base,
            agg_funcs: Default::default(),
            group_by_items: Default::default(),
            mpp_run_mode: mpp_run_mode.unwrap_or_default(),
            ..Default::default()
        })),
        PhysicalPlan::StreamAgg(_) => PhysicalPlan::StreamAgg(crate::PlanBox::new(crate::PhysicalStreamAgg {
            base: final_base,
            agg_funcs: Default::default(),
            group_by_items: Default::default(),
        })),
        _ => unreachable!("the aggregate variant was checked above"),
    };
    // The partial half is `plan` itself (Go mutates `p`): no other handle
    // shares it, so the writes below do not copy it.
    let mut partial = plan;
    match (&mut partial, &mut final_plan) {
        (PhysicalPlan::HashAgg(part), PhysicalPlan::HashAgg(fin)) => {
            part.agg_funcs = split.partial.agg_funcs.into();
            part.group_by_items = split.partial.group_by_items.into();
            part.base.base.set_schema(Some(split.partial.schema));
            fin.agg_funcs = split.final_agg.agg_funcs.into();
            fin.group_by_items = split.final_agg.group_by_items.into();
            fin.base.base.set_schema(Some(split.final_agg.schema));
        }
        (PhysicalPlan::StreamAgg(part), PhysicalPlan::StreamAgg(fin)) => {
            part.agg_funcs = split.partial.agg_funcs.into();
            part.group_by_items = split.partial.group_by_items.into();
            part.base.base.set_schema(Some(split.partial.schema));
            fin.agg_funcs = split.final_agg.agg_funcs.into();
            fin.group_by_items = split.final_agg.group_by_items.into();
            fin.base.base.set_schema(Some(split.final_agg.schema));
        }
        _ => unreachable!("both halves clone from the same variant"),
    }
    Ok((Some(partial), final_plan))
}
#[cfg(test)]
mod tests {
    use super::*;
    use tidb_exprctx::ZonedNoColumns;
    use tidb_datatype::SessionTimeZone;

    fn ctx() -> ZonedNoColumns {
        ZonedNoColumns(SessionTimeZone::utc())
    }

    fn bigint_col(unique_id: i64) -> Column {
        Column::new(unique_id, FieldType::new(FieldTypeCode::LongLong))
    }

    fn agg(name: &str, arg: &Column, distinct: bool) -> AggFuncDesc {
        AggFuncDesc::new(
            &ctx(),
            name,
            vec![Expression::Column(arg.clone())],
            distinct,
        )
        .expect("descriptor")
    }

    #[test]
    fn aggregate_admission_uses_published_policy_for_each_store_and_expression() {
        use tidb_expr::infer_pushdown::blacklist_store_mask;
        let a = bigint_col(1);
        let sum = agg(names::SUM, &a, false);
        let blacklist = HashMap::from([("sum".into(), blacklist_store_mask("tikv"))]);
        assert!(!check_agg_can_push_cop_tikv(std::slice::from_ref(&sum), &[], &blacklist, &|_| {}));
        assert!(check_can_push_down_to_mpp(std::slice::from_ref(&sum), &[], &blacklist, &|_| {}));
        let blacklist = HashMap::from([("sum".into(), blacklist_store_mask("tiflash"))]);
        assert!(check_agg_can_push_cop_tikv(std::slice::from_ref(&sum), &[], &blacklist, &|_| {}));
        assert!(!check_can_push_down_to_mpp(std::slice::from_ref(&sum), &[], &blacklist, &|_| {}));
        let expr = tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "gt", FieldType::new(FieldTypeCode::LongLong),
            vec![Expression::Column(a.clone()), Expression::Column(a.clone())],
        ).unwrap();
        let count = AggFuncDesc::new(&ctx(), names::COUNT, vec![expr.clone()], false).unwrap();
        let blacklist = HashMap::from([("gt.gtint".into(), blacklist_store_mask("tikv,tiflash,tidb"))]);
        for check in [check_agg_can_push_cop_tikv, check_can_push_down_to_mpp] {
            assert!(check(std::slice::from_ref(&count), &[], &Default::default(), &|_| {}));
            assert!(!check(std::slice::from_ref(&count), &[], &blacklist, &|_| {}));
            assert!(!check(std::slice::from_ref(&sum), std::slice::from_ref(&expr), &blacklist, &|_| {}));
        }
    }

    #[test]
    fn cop_aggregation_requires_client_request_support() {
        let a = bigint_col(1);
        for name in [
            names::JSON_ARRAYAGG,
            names::JSON_OBJECTAGG,
            names::VAR_POP,
            names::VAR_SAMP,
            names::STDDEV_POP,
            names::STDDEV_SAMP,
        ] {
            let args = if name == names::JSON_OBJECTAGG {
                vec![Expression::Column(a.clone()), Expression::Column(a.clone())]
            } else {
                vec![Expression::Column(a.clone())]
            };
            let descriptor = AggFuncDesc::new(&ctx(), name, args, false).unwrap();
            assert!(!check_agg_can_push_cop_tikv(&[descriptor], &[], &Default::default(), &|_| {}), "{name}");
        }
        for name in [names::COUNT, names::SUM, names::AVG, names::MIN, names::MAX] {
            assert!(
                check_agg_can_push_cop_tikv(&[agg(name, &a, false)], &[], &Default::default(), &|_| {}),
                "{name}"
            );
        }
    }

    /// Go `CanUse3Stage4SingleDistinctAgg`: the session switch decides, and an
    /// ordinary aggregate may take any argument.
    #[test]
    fn three_stages_follow_the_switch_and_take_any_ordinary_argument() {
        let a = bigint_col(1);
        let distinct = agg(names::COUNT, &a, true);
        let computed = tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "plus", FieldType::new(FieldTypeCode::LongLong),
            vec![Expression::Column(a.clone()), Expression::Column(a.clone())],
        ).unwrap();
        let sum = AggFuncDesc::new(&ctx(), names::SUM, vec![computed.clone()], false).unwrap();
        let funcs = [distinct.clone(), sum];
        assert!(can_use_3_stage_4_single_distinct_agg(&funcs, &[], true));
        assert!(!can_use_3_stage_4_single_distinct_agg(&funcs, &[], false));
        // The distinct aggregate still needs a column.
        let distinct = AggFuncDesc::new(&ctx(), names::COUNT, vec![computed], true).unwrap();
        assert!(!can_use_3_stage_4_single_distinct_agg(&[distinct], &[], true));
    }

    /// `select count(b) from t group by a`, cop split: the partial half
    /// keeps `count(b)` in Partial1 mode, its schema is the count column
    /// then the group-by column, and the final half counts THE COUNT COLUMN
    /// in Final mode over the aliased group-by column.
    #[test]
    fn a_plain_count_splits_into_partial1_below_and_final_above() {
        let a = bigint_col(1);
        let b = bigint_col(2);
        let alloc = ColumnIdAllocator::new();
        alloc.alloc(); // ids 1, 2 are taken by the test columns
        alloc.alloc();
        let count = agg(names::COUNT, &b, false);
        let original = AggInfo {
            schema: Schema::new(vec![Column::new(10, count.base.ret_type.clone())]),
            agg_funcs: vec![count],
            group_by_items: vec![Expression::Column(a.clone())],
        };
        let split = build_final_mode_aggregation(&ctx(), &alloc, &original, true, false)
            .expect("two-phase");

        assert_eq!(split.partial.agg_funcs.len(), 1);
        assert_eq!(split.partial.agg_funcs[0].name(), names::COUNT);
        assert_eq!(split.partial.agg_funcs[0].mode, AggFunctionMode::Partial1);
        // Schema: [count-out, group-by a].
        assert_eq!(split.partial.schema.columns.len(), 2);
        assert_eq!(split.partial.schema.columns[1].unique_id, a.unique_id);

        assert_eq!(split.final_agg.agg_funcs.len(), 1);
        let final_count = &split.final_agg.agg_funcs[0];
        assert_eq!(final_count.name(), names::COUNT);
        assert_eq!(final_count.mode, AggFunctionMode::Final);
        // Its argument IS the partial count output column.
        let Expression::Column(arg) = &final_count.base.args[0] else {
            panic!("final count must read the partial output column");
        };
        assert_eq!(arg.unique_id, split.partial.schema.columns[0].unique_id);
        // The final group-by is the group-by COLUMN, reused as-is.
        let Expression::Column(gby) = &split.final_agg.group_by_items[0] else {
            panic!("column group-by stays a column");
        };
        assert_eq!(gby.unique_id, a.unique_id);
    }

    /// `avg(b)` splits into partial `count(b)` + `sum(b)`; the final avg
    /// reads both partial output columns (Go's NeedCount + NeedValue pair).
    #[test]
    fn an_avg_splits_into_count_plus_sum_below() {
        let b = bigint_col(1);
        let alloc = ColumnIdAllocator::new();
        alloc.alloc();
        let avg = agg(names::AVG, &b, false);
        let original = AggInfo {
            schema: Schema::new(vec![Column::new(10, avg.base.ret_type.clone())]),
            agg_funcs: vec![avg],
            group_by_items: Vec::new(),
        };
        let split = build_final_mode_aggregation(&ctx(), &alloc, &original, true, false)
            .expect("two-phase");
        let names_below: Vec<&str> = split
            .partial
            .agg_funcs
            .iter()
            .map(AggFuncDesc::name)
            .collect();
        assert_eq!(names_below, [names::COUNT, names::SUM]);
        assert_eq!(split.final_agg.agg_funcs[0].name(), names::AVG);
        assert_eq!(split.final_agg.agg_funcs[0].base.args.len(), 2);
    }

    /// Go `NewPartialAggregate`: TiFlash runs max_count/min_count in one
    /// stage, so the MPP split leaves the aggregate whole; max still splits.
    #[test]
    fn tiflash_keeps_max_min_count_in_one_stage() {
        let input = bigint_col(1);
        for (name, splits) in [(names::MAX, true), (names::MAX_COUNT, false), (names::MIN_COUNT, false)] {
            let descriptor = agg(name, &input, false);
            let output = Column::new(20, descriptor.base.ret_type.clone());
            let plan_ids = tidb_planner_core_base::PlanIdAllocator::new();
            let column_ids = ColumnIdAllocator::new();
            column_ids.alloc();
            let mut base = crate::BasePhysicalPlan::new(&plan_ids, "HashAgg", 0);
            base.base.set_schema(Some(Schema::new(vec![output])));
            let plan = crate::PhysicalPlan::HashAgg(crate::PlanBox::new(crate::PhysicalHashAgg {
                base,
                agg_funcs: vec![descriptor].into(),
                group_by_items: Vec::new().into(),
                ..Default::default()
            }));
            let (partial, _) =
                new_partial_aggregate_mpp(&ctx(), &column_ids, plan, &plan_ids, &Default::default(), &|_| {})
                    .expect("split");
            assert_eq!(partial.is_some(), splits, "{name}");
        }
    }

    #[test]
    fn mpp_avg_conversion_exposes_count_sum_and_division_projection() {
        let input = bigint_col(1);
        let avg = agg(names::AVG, &input, false);
        let output = Column::new(20, avg.base.ret_type.clone());
        let plan_ids = tidb_planner_core_base::PlanIdAllocator::new();
        let column_ids = ColumnIdAllocator::new();
        let mut base = crate::BasePhysicalPlan::new(&plan_ids, "HashAgg", 0);
        base.base
            .set_schema(Some(Schema::new(vec![output.clone()])));
        base.set_children_req_props(vec![Some(
            tidb_planner_property::PhysicalProperty::default(),
        )]);
        let mut plan = crate::PhysicalPlan::HashAgg(crate::PlanBox::new(crate::PhysicalHashAgg {
            base,
            agg_funcs: vec![avg].into(),
            group_by_items: Vec::new().into(),
            ..Default::default()
        }));

        let projection = convert_avg_for_mpp(&mut plan, &column_ids, &plan_ids)
            .expect("AVG conversion")
            .expect("AVG must be rewritten for MPP");
        let crate::PhysicalPlan::HashAgg(agg) = plan else {
            panic!("AVG conversion must retain a HashAgg");
        };
        assert_eq!(
            agg.agg_funcs
                .iter()
                .map(AggFuncDesc::name)
                .collect::<Vec<_>>(),
            [names::COUNT, names::SUM]
        );
        assert_eq!(agg.base.base.schema().expect("MPP schema").len(), 2);
        assert_eq!(projection.exprs.len(), 1);
        let Expression::ScalarFunction(function) = &projection.exprs[0] else {
            panic!("AVG projection must divide SUM by COUNT");
        };
        assert_eq!(function.func_name.lowercase(), "div");
    }

    /// `select a, count(b) group by a`: the partial `firstrow(a)` duplicates
    /// the group-by output, so `remove_unnecessary_first_row` drops it, its
    /// schema column goes too, and the FINAL firstrow's argument is
    /// redirected to the final group-by column (Go `:460`'s example).
    #[test]
    fn a_group_by_first_row_is_removed_and_redirected() {
        let a = bigint_col(1);
        let b = bigint_col(2);
        let alloc = ColumnIdAllocator::new();
        alloc.alloc();
        alloc.alloc();
        let first_row = agg(names::FIRST_ROW, &a, false);
        let count = agg(names::COUNT, &b, false);
        let original = AggInfo {
            schema: Schema::new(vec![
                Column::new(10, first_row.base.ret_type.clone()),
                Column::new(11, count.base.ret_type.clone()),
            ]),
            agg_funcs: vec![first_row, count],
            group_by_items: vec![Expression::Column(a.clone())],
        };
        let mut split = build_final_mode_aggregation(&ctx(), &alloc, &original, true, false)
            .expect("two-phase");
        assert_eq!(split.partial.agg_funcs.len(), 2);
        let schema_before = split.partial.schema.columns.len();

        let partial_funcs = std::mem::take(&mut split.partial.agg_funcs);
        let kept = remove_unnecessary_first_row(
            &mut split.final_agg.agg_funcs,
            &split.final_agg.group_by_items,
            partial_funcs,
            &split.partial.group_by_items,
            &mut split.partial.schema,
            &split.first_row_func_map,
        );
        // Only the count survives below.
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].name(), names::COUNT);
        assert_eq!(split.partial.schema.columns.len(), schema_before - 1);
        // The final firstrow now reads the final group-by column.
        let final_first_row = &split.final_agg.agg_funcs[0];
        assert_eq!(final_first_row.name(), names::FIRST_ROW);
        assert!(final_first_row.base.args[0].equal(&split.final_agg.group_by_items[0]));
    }

    /// `count(distinct a) group by c`, cop split (Go's own worked example at
    /// `:657`): the cop half groups by (c, a) with NO aggregate functions,
    /// and the root keeps `count(distinct ...)` over the pushed column.
    #[test]
    fn a_distinct_count_pushes_its_argument_into_the_partial_group_by() {
        let a = bigint_col(1);
        let c = bigint_col(2);
        let alloc = ColumnIdAllocator::new();
        alloc.alloc();
        alloc.alloc();
        let count = agg(names::COUNT, &a, true);
        let original = AggInfo {
            schema: Schema::new(vec![Column::new(10, count.base.ret_type.clone())]),
            agg_funcs: vec![count],
            group_by_items: vec![Expression::Column(c.clone())],
        };
        let split = build_final_mode_aggregation(&ctx(), &alloc, &original, true, false)
            .expect("two-phase");
        // A cop partial outputs group-by values through its schema: no
        // firstrow is added, so no partial functions at all.
        assert!(split.partial.agg_funcs.is_empty());
        assert_eq!(split.partial.group_by_items.len(), 2);
        assert!(split.partial.group_by_items[1].equal(&Expression::Column(a.clone())));
        let final_count = &split.final_agg.agg_funcs[0];
        assert!(final_count.has_distinct);
        assert_eq!(final_count.mode, AggFunctionMode::Complete);
        // Its argument is the group-by column for a, not a itself... which
        // for a plain column IS the same column reference.
        assert!(final_count.base.args[0].equal(&Expression::Column(a)));
    }

    /// group_concat with order-by but WITHOUT distinct runs in one phase
    /// only: Go returns `(nil, original)`, here `None`.
    #[test]
    fn a_sorted_group_concat_without_distinct_refuses_to_split() {
        let a = bigint_col(1);
        let b = bigint_col(2);
        let alloc = ColumnIdAllocator::new();
        alloc.alloc();
        alloc.alloc();
        let mut concat = agg(names::GROUP_CONCAT, &a, false);
        concat
            .order_by_items
            .push(ByItems::new(Expression::Column(b), false));
        let original = AggInfo {
            schema: Schema::new(vec![Column::new(10, concat.base.ret_type.clone())]),
            agg_funcs: vec![concat],
            group_by_items: Vec::new(),
        };
        assert!(build_final_mode_aggregation(&ctx(), &alloc, &original, true, false).is_none());
    }

    #[test]
    fn multi_distinct_admission_matches_go_grouping_set_targeting() {
        let a = bigint_col(1);
        let b = bigint_col(2);
        let c = bigint_col(3);
        let funcs = vec![
            agg(names::COUNT, &a, true),
            agg(names::COUNT, &b, true),
            agg(names::COUNT, &c, false),
        ];
        let no_warning = &mut |message: &str| panic!("unexpected warning {message}");
        let mut marked = funcs.clone();
        let grouping_sets = can_use_3_stage_4_multi_distinct_agg(&mut marked, &[], true, true, no_warning)
            .expect("two independent distinct layouts are admissible");
        assert_eq!(grouping_sets.len(), 2);
        assert_eq!(
            marked
                .iter()
                .map(|function| function.grouping_id)
                .collect::<Vec<_>>(),
            [1, 2, 1]
        );
        assert!(can_use_3_stage_4_multi_distinct_agg(&mut funcs.clone(), &[], false, true, no_warning).is_none());
        assert!(can_use_3_stage_4_multi_distinct_agg(&mut funcs.clone(), &[], true, false, no_warning).is_none());

        let overlapping = vec![
            AggFuncDesc::new(
                &ctx(),
                names::COUNT,
                vec![Expression::Column(a), Expression::Column(b.clone())],
                true,
            )
            .expect("multi-column distinct descriptor"),
            agg(names::COUNT, &b, true),
        ];
        // {a,b} and {b} merge into one set: Go warns and refuses, and clears
        // the grouping ids it set.
        let mut warnings = Vec::new();
        let mut overlapping = overlapping;
        assert!(can_use_3_stage_4_multi_distinct_agg(&mut overlapping, &[], true, true, &mut |message: &str| {
            warnings.push(message.to_owned())
        })
        .is_none());
        assert_eq!(warnings, ["Some grouping sets should be merged"]);
        assert!(overlapping.iter().all(|function| function.grouping_id == 0));
    }
}
