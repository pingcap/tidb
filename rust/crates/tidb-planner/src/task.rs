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

//! Go `pkg/planner/core/task.go`: how each physical operator attaches to the
//! tasks of its children, and the helpers that takes. Go's operators reach
//! these bodies through `utilfuncp.Attach2Task4X`; the task types are
//! `tidb_planner_core_operator_physicalop::task`'s (Go `physicalop/task_base.go`).

use std::collections::HashMap;

use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_expr::grouping_sets::GroupingSets;
use tidb_expr::infer_pushdown::ExprPushDownBlacklist;
use tidb_expr::schema::Schema;
use tidb_expression_aggregation::{names, AggFunctionMode};
use tidb_hack::shared::Shared;
use tidb_kv::store_type::StoreType;
use tidb_planner_cardinality::derive_stats::{ScaleByExpectCnt, StatsInfoScale};
use tidb_planner_core_base::{ColumnIdAllocator, LogicalJoinType, PlanError, PlanIdAllocator};
use tidb_planner_core_operator_physicalop::enforce::{push_down_reporter, MppWarningSink};
use tidb_planner_core_operator_physicalop::expand::PhysicalExpand;
use tidb_planner_core_operator_physicalop::final_mode_agg::{
    contains_max_min_count_agg, convert_avg_for_mpp, new_partial_aggregate, scale_3_stage_for_distinct_agg,
};
use tidb_planner_core_operator_physicalop::task::*;
use tidb_planner_core_operator_physicalop::{
    build_physical_join_schema, AggMppRunMode, BasePhysicalPlan, NominalSort, PhysicalApply, PhysicalCTEStorage,
    PhysicalHashAgg, PhysicalHashJoin, PhysicalIndexHashJoin, PhysicalIndexJoin, PhysicalLimit, PhysicalMergeJoin,
    PhysicalPlan, PhysicalProjection, PhysicalSelection, PhysicalSequence, PhysicalSort, PhysicalStreamAgg,
    PhysicalTopN, PhysicalUnionAll, PhysicalUnionScan, PhysicalWindow, PlanBox, PushedDownLimit,
};
use tidb_planner_property::stats_info::{GroupNdv, StatsInfo};
use tidb_planner_property::{MppPartitionColumn, MppPartitionType, PhysicalProperty, SortItem, TaskType};
use tidb_ranger::points::ExpressionEvaluator;

use crate::find_best_task::skip_scan::set_skip_scan_rows;

#[cfg(test)]
mod tests;

/// What Go's attach functions read from the operator's `p.SCtx()`.
#[derive(Clone, Copy)]
pub(crate) struct AttachContext<'a> {
    /// Go `SessionVars.AllocPlanColumnID`.
    pub column_ids: Option<&'a ColumnIdAllocator>,
    /// Go `SessionVars.PlanID`.
    pub allocator: &'a PlanIdAllocator,
    /// The statement's evaluator of constant expressions.
    pub evaluate: &'a ExpressionEvaluator<'a>,
    /// Go `util.GetPushDownCtx`'s blacklist.
    pub blacklist: &'a ExprPushDownBlacklist,
    /// The statement's session, for warnings and exchange settings.
    pub session: Option<&'a dyn MppWarningSink>,
    /// Go `SessionVars.RiskGroupNDVSkewRatio`.
    pub group_ndv_skew_ratio: f64,
    /// Go `SessionVars.Enable3StageDistinctAgg`.
    pub enable_3_stage_distinct_agg: bool,
    /// Go `SessionVars.Enable3StageMultiDistinctAgg`.
    pub enable_3_stage_multi_distinct_agg: bool,
    /// Go `SessionVars.TiFlashPreAggMode`.
    pub tiflash_pre_agg_mode: &'a str,
    /// Go `SessionVars.AllowProjectionPushDown`.
    pub allow_projection_push_down: bool,
    /// Go's fix control 56318: a TopN reuses the result of a heavy function.
    pub heavy_function_optimize: bool,
}

impl<'a> AttachContext<'a> {
    /// The context of a session with Go's default settings.
    pub(crate) fn new(
        column_ids: Option<&'a ColumnIdAllocator>,
        allocator: &'a PlanIdAllocator,
        evaluate: &'a ExpressionEvaluator<'a>,
        blacklist: &'a ExprPushDownBlacklist,
    ) -> Self {
        Self {
            column_ids,
            allocator,
            evaluate,
            blacklist,
            session: None,
            group_ndv_skew_ratio: tidb_vardef::defaults::DEF_OPT_RISK_GROUP_NDV_SKEW_RATIO,
            enable_3_stage_distinct_agg: true,
            enable_3_stage_multi_distinct_agg: false,
            tiflash_pre_agg_mode: tidb_vardef::defaults::DEF_TIFLASH_PRE_AGG_MODE,
            allow_projection_push_down: true,
            heavy_function_optimize: true,
        }
    }

    fn column_ids(&self) -> Result<&'a ColumnIdAllocator, PlanError> {
        self.column_ids.ok_or_else(|| PlanError::internal("the attachment needs the statement's column ids"))
    }

    /// Go `Task.ConvertToRootTask`.
    fn convert_to_root_task(&self, task: Task) -> Result<RootTask, PlanError> {
        match task.into_root_task_in(self.allocator, self.evaluate, self.session)? {
            Task::Root(root) => Ok(root),
            _ => Err(PlanError::internal("ConvertToRootTask answered a task that is not a root task")),
        }
    }

    /// Go `expression.CanExprsPushDown(util.GetPushDownCtx(p.SCtx()), ...)`.
    fn can_exprs_push_down(&self, exprs: &[Expression], store: StoreType) -> bool {
        tidb_expr::infer_pushdown::can_exprs_push_down_reporting(
            exprs,
            store,
            self.blacklist,
            &push_down_reporter(self.session),
        )
    }

    /// Go `p.NewPartialAggregate(copTaskType, isMPPTask)`.
    fn split_aggregate(
        &self,
        plan: PhysicalPlan,
        store: StoreType,
        is_mpp: bool,
    ) -> Result<(Option<PhysicalPlan>, PhysicalPlan), PlanError> {
        // Go reads only argument types from the expression context here.
        let ctx = tidb_exprctx::ZonedNoColumns(tidb_datatype::SessionTimeZone::utc());
        new_partial_aggregate(
            &ctx,
            self.column_ids()?,
            plan,
            self.allocator,
            store,
            is_mpp,
            self.blacklist,
            &push_down_reporter(self.session),
        )
    }

    /// Go `mpp.EnforceExchanger(prop, nil)`; `None` is Go's invalid task.
    fn enforce_exchanger(&self, mpp: &MppTask, prop: &PhysicalProperty) -> Result<Option<Box<MppTask>>, PlanError> {
        let mpp = mpp.enforce_exchanger(prop, self.allocator, self.session, None)?;
        Ok(mpp.plan.is_some().then_some(mpp))
    }

    /// Go `mpp.EnforceExchangerImpl(prop)`; `None` is Go's invalid task.
    fn enforce_exchanger_impl(
        &self,
        mpp: &MppTask,
        prop: &PhysicalProperty,
    ) -> Result<Option<Box<MppTask>>, PlanError> {
        let mpp = mpp.enforce_exchanger_impl(prop, self.allocator, self.session)?;
        Ok(mpp.plan.is_some().then_some(mpp))
    }
}

/// Core's `attach2Task`, registered for the operators (Go `core_init.go`'s
/// `utilfuncp.Attach2Task4X`).
#[derive(Clone, Copy, Debug, Default)]
pub struct CoreTaskAttacher;

impl TaskAttacher for CoreTaskAttacher {
    fn attach2_task(
        &self,
        plan: PhysicalPlan,
        tasks: Vec<Task>,
        allocator: &PlanIdAllocator,
        evaluate: &ExpressionEvaluator<'_>,
    ) -> Result<Task, PlanError> {
        let blacklist = ExprPushDownBlacklist::default();
        attach2_task(&AttachContext::new(None, allocator, evaluate, &blacklist), plan, tasks)
    }
}

/// Go `PhysicalPlan.Attach2Task`: `plan` over the tasks of its children.
///
/// The caller hands over owned candidate tasks. Go copies the task headers
/// and shares the plans; a caller that keeps a candidate uses `Task::copy`.
pub(crate) fn attach2_task(ctx: &AttachContext<'_>, plan: PhysicalPlan, tasks: Vec<Task>) -> Result<Task, PlanError> {
    let mut tasks = tasks.into_iter();
    let mut next = || tasks.next().ok_or_else(|| PlanError::internal("attach2_task: a child task is missing"));
    match plan {
        PhysicalPlan::UnionScan(p) => attach2_task_4_physical_union_scan(ctx, p, next()?),
        PhysicalPlan::Apply(p) => attach2_task_4_physical_apply(ctx, p, next()?, next()?),
        PhysicalPlan::IndexHashJoin(p) => index_hash_join_attach_2_task(ctx, p, next()?, next()?),
        PhysicalPlan::IndexJoin(p) => index_join_attach_2_task(ctx, p, next()?, next()?),
        PhysicalPlan::HashJoin(p) => attach2_task_4_physical_hash_join(ctx, p, next()?, next()?),
        PhysicalPlan::MergeJoin(p) => attach2_task_4_physical_merge_join(ctx, p, next()?, next()?),
        PhysicalPlan::Limit(p) => attach2_task_4_physical_limit(ctx, p, next()?),
        PhysicalPlan::Sort(p) => Ok(attach2_task_4_physical_sort(p, next()?)),
        PhysicalPlan::NominalSort(p) => Ok(attach2_task_4_nominal_sort(p, next()?)),
        PhysicalPlan::TopN(p) => attach2_task_4_physical_top_n(ctx, p, next()?),
        PhysicalPlan::Projection(p) => attach2_task_4_physical_projection(ctx, p, next()?),
        PhysicalPlan::Expand(p) => attach2_task_4_physical_expand(ctx, p, next()?),
        PhysicalPlan::UnionAll(p) => attach2_task_4_physical_union_all(ctx, p, tasks.collect()),
        PhysicalPlan::Selection(p) => attach2_task_4_physical_selection(ctx, p, next()?),
        PhysicalPlan::StreamAgg(p) => attach2_task_4_physical_stream_agg(ctx, p, next()?),
        PhysicalPlan::HashAgg(p) => attach2_task_4_physical_hash_agg(ctx, p, next()?),
        PhysicalPlan::Window(p) => attach2_task_4_physical_window(ctx, p, next()?),
        PhysicalPlan::CTEStorage(p) => attach2_task_4_physical_cte_storage(ctx, p, next()?),
        PhysicalPlan::Sequence(p) => attach2_task_4_physical_sequence(p, tasks.collect()),
        // Go `BasePhysicalPlan.Attach2Task`, the default.
        plan @ (PhysicalPlan::MaxOneRow(_)
        | PhysicalPlan::Lock(_)
        | PhysicalPlan::Shuffle(_)
        | PhysicalPlan::ShuffleReceiver(_)) => {
            base_attach2_task(ctx, plan, next()?)
        }
        plan @ PhysicalPlan::ExchangeReceiver(_) => Ok(attach_plan_2_task(plan, next()?)),
        // Born inside a task, at its conversion to a root task, at MPP
        // fragment generation, or after physical optimization.
        plan @ (PhysicalPlan::TableScan(_)
        | PhysicalPlan::TableSample(_)
        | PhysicalPlan::TableDual(_)
        | PhysicalPlan::TableReader(_)
        | PhysicalPlan::IndexScan(_)
        | PhysicalPlan::IndexReader(_)
        | PhysicalPlan::IndexLookUpReader(_)
        | PhysicalPlan::LocalIndexLookUp(_)
        | PhysicalPlan::IndexMergeReader(_)
        | PhysicalPlan::PointGet(_)
        | PhysicalPlan::BatchPointGet(_)
        | PhysicalPlan::ExchangeSender(_)
        | PhysicalPlan::CTESink(_)
        | PhysicalPlan::CTESource(_)
        | PhysicalPlan::CTE(_)
        | PhysicalPlan::CTETable(_)
        | PhysicalPlan::MemTable(_)
        | PhysicalPlan::Show(_)
        | PhysicalPlan::ShowDDLJobs(_)
        | PhysicalPlan::CalcFoundRows(_)
        | PhysicalPlan::Dml(_)) => {
            Err(PlanError::internal(format!("a {} is never attached to a task", plan.base().base.tp())))
        }
    }
}

/// Go `BasePhysicalPlan.Attach2Task`: over the child as a root task.
fn base_attach2_task(ctx: &AttachContext<'_>, plan: PhysicalPlan, task: Task) -> Result<Task, PlanError> {
    Ok(attach_plan_2_task(plan, Task::Root(ctx.convert_to_root_task(task)?)))
}

/// Go `HeavyFunctionNameMap`: functions that are expensive enough to be
/// computed once, in a projection below the pushed TopN.
const HEAVY_FUNCTION_NAME_MAP: &[&str] = &[
    "vec_cosine_distance",
    "vec_l1_distance",
    "vec_l2_distance",
    "vec_negative_inner_product",
    "vec_dims",
    "vec_l2_norm",
    "fts_match_word",
];

/// Go `attachPlan2Task`: `plan` over the task's plan. A cop task takes it on
/// the half that is still open: the index half before `FinishIndexPlan`, the
/// table half after it.
#[must_use]
pub fn attach_plan_2_task(mut plan: PhysicalPlan, mut task: Task) -> Task {
    inherit_stats_from_bottom_task_for_index_join_inner(&mut plan, &task);
    let slot = match &mut task {
        Task::Root(root) => {
            plan.base_mut().set_children(root.take_plan().into_iter().collect());
            root.set_plan(plan);
            return task;
        }
        Task::Mpp(mpp) => &mut mpp.plan,
        Task::Cop(cop) if cop.index_plan_finished => &mut cop.table_plan,
        Task::Cop(cop) => &mut cop.index_plan,
    };
    plan.base_mut().set_children(slot.take().into_iter().collect());
    *slot = Some(plan);
    task
}

/// The plans of the child tasks, moved into the operator above them.
fn take_children(children: &mut [&mut RootTask]) -> Result<Vec<PhysicalPlan>, PlanError> {
    children
        .iter_mut()
        .map(|child| child.take_plan().ok_or_else(|| PlanError::internal("a child task has no plan")))
        .collect()
}

/// A new root task of a join, with the warnings of its children.
fn new_root_task(plan: PhysicalPlan, children: [&RootTask; 2]) -> RootTask {
    let mut root = RootTask::default();
    root.set_plan(plan);
    root.warnings.copy_from(children.map(|child| &child.warnings));
    root
}

/// Go `attach2Task4PhysicalUnionScan`: a projection the child carries is
/// pulled above the union scan, because the executor cannot build one
/// underneath: `unionScan -> selection -> projection` becomes `projection ->
/// unionScan -> selection`, and `unionScan -> projection` becomes
/// `projection -> unionScan`.
fn attach2_task_4_physical_union_scan(
    ctx: &AttachContext<'_>,
    mut p: PlanBox<PhysicalUnionScan>,
    task: Task,
) -> Result<Task, PlanError> {
    let mut root = ctx.convert_to_root_task(task)?;
    let Some(mut child) = root.take_plan() else {
        return Err(PlanError::internal("a child task has no plan"));
    };
    p.base.base.set_stats_shared(child.stats_shared().cloned());
    let is_projection = |plan: &PhysicalPlan| matches!(plan, PhysicalPlan::Projection(_));
    let projection = if matches!(&child, PhysicalPlan::Selection(_)) && child.children().first().is_some_and(is_projection)
    {
        let mut projection = child.base_mut().children_mut().remove(0);
        child.base_mut().set_children(projection.base_mut().take_children());
        p.base.set_children(vec![child]);
        Some(projection)
    } else if is_projection(&child) {
        p.base.set_children(child.base_mut().take_children());
        Some(child)
    } else {
        root.set_plan(child);
        return Ok(attach_plan_2_task(PhysicalPlan::UnionScan(p), Task::Root(root)));
    };
    root.set_plan(PhysicalPlan::UnionScan(p));
    let task = Task::Root(root);
    Ok(match projection {
        Some(projection) => attach_plan_2_task(projection, task),
        None => task,
    })
}

/// Go `attach2Task4PhysicalApply`.
fn attach2_task_4_physical_apply(
    ctx: &AttachContext<'_>,
    p: PlanBox<PhysicalApply>,
    left: Task,
    right: Task,
) -> Result<Task, PlanError> {
    let mut left = ctx.convert_to_root_task(left)?;
    let mut right = ctx.convert_to_root_task(right)?;
    let join_type = p.hash_join.join_type;
    let mut plan = PhysicalPlan::Apply(p);
    plan.base_mut().set_children(take_children(&mut [&mut left, &mut right])?);
    let schema = build_physical_join_schema(join_type, &plan);
    plan.base_mut().base.set_schema(schema);
    Ok(Task::Root(new_root_task(plan, [&left, &right])))
}

/// The children and warnings of Go's `indexHashJoinAttach2Task` and
/// `indexJoinAttach2Task`: the outer task converts first.
fn attach_index_join_children(
    ctx: &AttachContext<'_>,
    join: &mut PhysicalIndexJoin,
    left: Task,
    right: Task,
) -> Result<RootTask, PlanError> {
    let inner_is_right = join.inner_child_idx == 1;
    let (outer, inner) = if inner_is_right { (left, right) } else { (right, left) };
    let mut outer = ctx.convert_to_root_task(outer)?;
    let mut inner = ctx.convert_to_root_task(inner)?;
    let info = inner
        .index_join_info
        .take()
        .ok_or_else(|| PlanError::internal("the inner task of an index join has no access path"))?;
    complete_physical_index_join(join, *info, inner.get_plan(), outer.get_plan())?;
    join.base.set_children(if inner_is_right {
        take_children(&mut [&mut outer, &mut inner])?
    } else {
        take_children(&mut [&mut inner, &mut outer])?
    });
    let mut root = RootTask::default();
    root.warnings.copy_from([&outer.warnings, &inner.warnings]);
    Ok(root)
}

/// Go `indexHashJoinAttach2Task`.
fn index_hash_join_attach_2_task(
    ctx: &AttachContext<'_>,
    mut p: PlanBox<PhysicalIndexHashJoin>,
    left: Task,
    right: Task,
) -> Result<Task, PlanError> {
    let mut root = attach_index_join_children(ctx, &mut p.physical_index_join, left, right)?;
    root.set_plan(PhysicalPlan::IndexHashJoin(p));
    Ok(Task::Root(root))
}

/// Go `indexJoinAttach2Task`.
fn index_join_attach_2_task(
    ctx: &AttachContext<'_>,
    mut p: PlanBox<PhysicalIndexJoin>,
    left: Task,
    right: Task,
) -> Result<Task, PlanError> {
    let mut root = attach_index_join_children(ctx, &mut p, left, right)?;
    if p.from_decorrelated_apply {
        // Go `StmtCtx.MarkAlternativeLogicalPlanSameOrderIndexJoin`.
        if let Some(signals) = ctx.session.and_then(|session| session.get_expr_ctx().alternative_logical_plan_signals()) {
            signals.same_order_index_join.store(true, std::sync::atomic::Ordering::Release);
        }
    }
    root.set_plan(PhysicalPlan::IndexJoin(p));
    Ok(Task::Root(root))
}

/// Go `completePhysicalIndexJoin`: consume the inner task's access feedback,
/// retain only lookup-capable equalities as join keys, and move every unused
/// equality into the residual condition list.
fn complete_physical_index_join(
    join: &mut PhysicalIndexJoin,
    info: IndexJoinInfo,
    inner_plan: &PhysicalPlan,
    outer_plan: &PhysicalPlan,
) -> Result<(), PlanError> {
    if info.key_off2_idx_off.len() != join.inner_join_keys.len()
        || join.inner_join_keys.len() != join.outer_join_keys.len()
        || join.inner_join_keys.len() != join.is_null_eq.len()
    {
        return Err(PlanError::internal(
            "completePhysicalIndexJoin received misaligned lookup-key feedback",
        ));
    }
    let mut new_inner_keys = Vec::with_capacity(join.inner_join_keys.len());
    let mut new_outer_keys = Vec::with_capacity(join.outer_join_keys.len());
    let mut new_is_null_eq = Vec::with_capacity(join.is_null_eq.len());
    let mut new_key_off = Vec::with_capacity(info.key_off2_idx_off.len());
    let mut other_conditions = std::mem::take(&mut join.other_conditions);
    for (key_off, idx_off) in info.key_off2_idx_off.iter().copied().enumerate() {
        if idx_off < 0 {
            let equality = join.equal_conditions.get(key_off).cloned().ok_or_else(|| {
                PlanError::internal("completePhysicalIndexJoin cannot restore an unused equality")
            })?;
            other_conditions.push(tidb_expr::expression::Expression::ScalarFunction(equality));
            continue;
        }
        new_inner_keys.push(join.inner_join_keys[key_off].clone());
        new_outer_keys.push(join.outer_join_keys[key_off].clone());
        new_is_null_eq.push(join.is_null_eq[key_off]);
        new_key_off.push(idx_off);
    }

    let mut outer_hash_keys = new_outer_keys.clone();
    let mut inner_hash_keys = new_inner_keys.clone();
    // Go's `completePhysicalIndexJoin` runs this extraction with
    // `extractOtherEQ` hardcoded `true` at both of its call sites
    // (`indexJoinAttach2Task`, `indexHashJoinAttach2Task`), so a plain
    // `IndexJoin` batches its outer rows into a hash map for lookup dedup
    // exactly as `IndexHashJoin` does.
    {
        let outer_schema = outer_plan.schema().ok_or_else(|| {
            PlanError::internal("completePhysicalIndexJoin outer child has no schema")
        })?;
        let inner_schema = inner_plan.schema().ok_or_else(|| {
            PlanError::internal("completePhysicalIndexJoin inner child has no schema")
        })?;
        for index in (0..other_conditions.len()).rev() {
            let tidb_expr::expression::Expression::ScalarFunction(function) =
                &other_conditions[index]
            else {
                continue;
            };
            if function.func_name.lowercase() != "eq" {
                continue;
            }
            let Some((left, right)) = tidb_expr::expr_util::is_col_op_col(function) else {
                continue;
            };
            if left.in_operand || right.in_operand {
                continue;
            }
            if outer_schema.contains(left) && inner_schema.contains(right) {
                outer_hash_keys.push(left.clone());
                inner_hash_keys.push(right.clone());
            } else if inner_schema.contains(left) && outer_schema.contains(right) {
                outer_hash_keys.push(right.clone());
                inner_hash_keys.push(left.clone());
            }
            other_conditions.remove(index);
        }
    }

    join.inner_access_table_id = Some(info.table_id);
    join.inner_access_index_id = info.index_id;
    join.ranges = info.ranges;
    join.idx_col_lens = info.idx_col_lens;
    join.compare_filters = info.compare_filters;
    join.key_off2_idx_off = new_key_off;
    join.inner_join_keys = new_inner_keys;
    join.outer_join_keys = new_outer_keys;
    join.is_null_eq = new_is_null_eq;
    join.other_conditions = other_conditions;
    join.outer_hash_keys = outer_hash_keys;
    join.inner_hash_keys = inner_hash_keys;
    join.equal_conditions.clear();
    // Go `mutableIndexJoinRange` when the path has a static template;
    // otherwise the join's ranges are immutable for the plan cache.
    join.range_rebuild = info.range_rebuild;
    let (left, right) = if join.inner_child_idx == 0 {
        (&join.inner_join_keys, &join.outer_join_keys)
    } else {
        (&join.outer_join_keys, &join.inner_join_keys)
    };
    join.left_join_keys.clone_from(left);
    join.right_join_keys.clone_from(right);
    Ok(())
}

/// Go `attach2Task4PhysicalHashJoin`: the right child converts first.
fn attach2_task_4_physical_hash_join(
    ctx: &AttachContext<'_>,
    mut p: PlanBox<PhysicalHashJoin>,
    left: Task,
    right: Task,
) -> Result<Task, PlanError> {
    if p.store_tp == StoreType::TiFlash {
        return attach2_task_for_tiflash_4_physical_hash_join(ctx, p, left, right);
    }
    let mut right = ctx.convert_to_root_task(right)?;
    let mut left = ctx.convert_to_root_task(left)?;
    p.base.set_children(take_children(&mut [&mut left, &mut right])?);
    let mut root = new_root_task(PhysicalPlan::HashJoin(p), [&right, &left]);
    root.index_join_info = right.index_join_info.take().or(left.index_join_info.take());
    Ok(Task::Root(root))
}

/// Go `attach2TaskForTiFlash4PhysicalHashJoin`.
fn attach2_task_for_tiflash_4_physical_hash_join(
    ctx: &AttachContext<'_>,
    p: PlanBox<PhysicalHashJoin>,
    left: Task,
    right: Task,
) -> Result<Task, PlanError> {
    if !matches!((&left, &right), (Task::Cop(_), Task::Cop(_))) {
        return attach2_task_for_mpp_4_physical_hash_join(ctx, p, left, right);
    }
    let mut right = ctx.convert_to_root_task(right)?;
    let mut left = ctx.convert_to_root_task(left)?;
    let join_type = p.join_type;
    let mut plan = PhysicalPlan::HashJoin(p);
    plan.base_mut().set_children(take_children(&mut [&mut left, &mut right])?);
    let schema = build_physical_join_schema(join_type, &plan);
    plan.base_mut().base.set_schema(schema);
    Ok(Task::Root(new_root_task(plan, [&right, &left])))
}

/// Go `needConvert` (`task.go`): TiFlash joins need partition keys of
/// exactly one type, where TiDB only needs one type family.
fn need_convert(tp: &tidb_datatype::FieldType, target: &tidb_datatype::FieldType) -> bool {
    use tidb_datatype::FieldTypeCode;
    // Every string type is one type in TiFlash.
    if tp.code().is_string() && target.code().is_string() {
        return false;
    }
    if tp.code() != target.code() {
        return true;
    }
    if tp.code() != FieldTypeCode::NewDecimal {
        return false;
    }
    if tp.decimal() != target.decimal() {
        return true;
    }
    // TiFlash has four decimal implementations by precision.
    let (a, b) = (tp.flen(), target.flen());
    let same_band = |low: i64, high: i64| a >= low && a <= high && b >= low && b <= high;
    !(same_band(0, 9) || (a > 9 && a <= 18 && b > 9 && b <= 18) || (a > 18 && a <= 38 && b > 18 && b <= 38) || (a > 38 && a <= 65 && b > 38 && b <= 65))
}

/// Go `negotiateCommonType`.
fn negotiate_common_type(
    left: &tidb_datatype::FieldType,
    right: &tidb_datatype::FieldType,
) -> (tidb_datatype::FieldType, bool, bool) {
    use tidb_datatype::FieldTypeCode;
    let mut common = tidb_datatype::agg_field_type(&[left.clone(), right.clone()]);
    if common.code() == FieldTypeCode::NewDecimal {
        let (mut left_extend, mut right_extend) = (0, 0);
        let mut common_decimal = right.decimal();
        if left.decimal() < right.decimal() {
            left_extend = right.decimal() - left.decimal();
        } else if left.decimal() > right.decimal() {
            right_extend = left.decimal() - right.decimal();
            common_decimal = left.decimal();
        }
        let common_flen = (left.flen() + left_extend).max(right.flen() + right_extend);
        common.set_decimal_under_limit(common_decimal);
        common.set_flen_under_limit(common_flen);
    } else if (need_convert(left, &common) || need_convert(right, &common))
        && common.code().is_integer_type()
    {
        // TiFlash and MySQL cast to an integer only as Int64.
        common.set_code(FieldTypeCode::LongLong);
        common.set_flen(tidb_mysql::consts::MaxIntWidth);
    }
    let (left_convert, right_convert) =
        (need_convert(left, &common), need_convert(right, &common));
    (common, left_convert, right_convert)
}

/// Go `getProj`: a projection of every column of `p`.
fn get_proj(ctx: &AttachContext<'_>, p: PhysicalPlan) -> PhysicalProjection {
    let schema = p.schema().cloned().unwrap_or_default();
    PhysicalProjection::of_columns(p, schema, ctx.allocator)
}

/// Go `appendExpr`: `expr` as one more output of `proj`.
fn append_expr(ctx: &AttachContext<'_>, proj: &mut PhysicalProjection, expr: Expression) -> Result<Column, PlanError> {
    let ret_type = expr
        .static_type()
        .cloned()
        .ok_or_else(|| PlanError::internal("a cast partition key has no type"))?;
    let column = Column::new(ctx.column_ids()?.alloc(), ret_type);
    column.collation.set_coercibility(tidb_expr::collation_derive::coercibility_of(&expr));
    proj.exprs.push(expr);
    proj.base.base.append_schema_column(column.clone());
    Ok(column)
}

/// Go `convertPartitionKeysIfNeed4PhysicalHashJoin`: where a shuffle join's
/// partition keys differ in type, cast them in a projection below a new
/// hash exchange on that side.
fn convert_partition_keys_if_need_4_physical_hash_join(
    ctx: &AttachContext<'_>,
    left: Box<MppTask>,
    right: Box<MppTask>,
) -> Result<(Box<MppTask>, Box<MppTask>), PlanError> {
    let mut left_types = Vec::with_capacity(left.hash_cols().len());
    let mut right_types = Vec::with_capacity(right.hash_cols().len());
    for (l, r) in left.hash_cols().iter().zip(right.hash_cols()) {
        let (Some(l_type), Some(r_type)) = (l.col.get_static_type(), r.col.get_static_type()) else {
            left_types.push(None);
            right_types.push(None);
            continue;
        };
        let (common, l_convert, r_convert) = negotiate_common_type(l_type, r_type);
        left_types.push(l_convert.then(|| common.clone()));
        right_types.push(r_convert.then_some(common));
    }
    let left = convert_partition_keys(ctx, left, left_types)?;
    let right = convert_partition_keys(ctx, right, right_types)?;
    Ok((left, right))
}

/// One side of [`convert_partition_keys_if_need_4_physical_hash_join`]:
/// `types` holds the type a key needs, `None` for a key that stays.
fn convert_partition_keys(
    ctx: &AttachContext<'_>,
    mut task: Box<MppTask>,
    types: Vec<Option<tidb_datatype::FieldType>>,
) -> Result<Box<MppTask>, PlanError> {
    if types.iter().all(Option::is_none) {
        return Ok(task);
    }
    let mut plan = task.plan.take().ok_or_else(|| PlanError::internal("MPP join side has no plan"))?;
    // Below an existing exchange: the new one replaces it.
    if let PhysicalPlan::ExchangeReceiver(receiver) = &plan {
        if let Some(below) = receiver.base.children().first().and_then(|sender| sender.children().first()) {
            plan = below.clone();
        }
    }
    let mut proj = get_proj(ctx, plan);
    let mut partition_cols = task.hash_cols().to_vec();
    for (key, target) in partition_cols.iter_mut().zip(types) {
        let Some(mut target) = target else {
            continue;
        };
        target.set_flag(key.col.get_static_type().map(tidb_datatype::FieldType::flags).unwrap_or_default());
        let expr_ctx = tidb_planner_core_operator_physicalop::enforce::get_expr_ctx(ctx.session);
        let cast = tidb_expr::wrap_cast::build_cast_function(
            &tidb_expr::wrap_cast::ColumnsBuildContext(expr_ctx),
            Expression::Column(key.col.clone()),
            target,
        )
        .map_err(|error| PlanError::internal(format!("{error:?}")))?;
        key.col = append_expr(ctx, &mut proj, cast)?;
    }
    task.plan = Some(PhysicalPlan::Projection(PlanBox::new(proj)));
    task.enforce_exchanger(&mpp_property(MppPartitionType::Hash, partition_cols), ctx.allocator, ctx.session, None)
}

/// Go `enforceExchangerByBackup4PhysicalHashJoin`: exchange optimization
/// dropped hash columns on one side; restore them from the property the join
/// required of it.
fn enforce_exchanger_by_backup_4_physical_hash_join(
    ctx: &AttachContext<'_>,
    p: &PhysicalHashJoin,
    task: &MppTask,
    idx: usize,
    expected_cols: usize,
) -> Result<Option<Box<MppTask>>, PlanError> {
    match p.base.child_req_prop(idx) {
        Some(prop) if prop.mpp_partition_cols.len() == expected_cols => ctx.enforce_exchanger_impl(task, prop),
        _ => Ok(None),
    }
}

/// Go `attach2TaskForMpp4PhysicalHashJoin`.
fn attach2_task_for_mpp_4_physical_hash_join(
    ctx: &AttachContext<'_>,
    p: PlanBox<PhysicalHashJoin>,
    left: Task,
    right: Task,
) -> Result<Task, PlanError> {
    let (Task::Mpp(mut left), Task::Mpp(mut right)) = (left, right) else {
        return Ok(Task::invalid_task());
    };
    if p.mpp_shuffle_join {
        let (left_cols, right_cols) = (left.hash_cols().len(), right.hash_cols().len());
        if left_cols == 0 || right_cols == 0 {
            return Ok(Task::invalid_task());
        }
        if left_cols != right_cols {
            let (side, idx) = if left_cols < right_cols { (&mut left, 0) } else { (&mut right, 1) };
            let expected_cols = left_cols.max(right_cols);
            match enforce_exchanger_by_backup_4_physical_hash_join(ctx, &p, side, idx, expected_cols)? {
                Some(task) => *side = task,
                None => return Ok(Task::invalid_task()),
            }
        }
        (left, right) = convert_partition_keys_if_need_4_physical_hash_join(ctx, left, right)?;
    }
    // The outer task passes its partition to the join: the probe side of an
    // inner join, the outer side of a left/right outer join, the left of a
    // semi join. "For full outer join, both sides are preserved, so neither
    // side's partition property can be passed to the join result. Use
    // AnyType instead" (Go master #70562).
    let (join_type, inner_child_idx) = (p.join_type, p.inner_child_idx);
    let (partition_type, hash_cols) = match join_type {
        LogicalJoinType::FullOuter => (MppPartitionType::Any, Vec::new()),
        LogicalJoinType::Inner if inner_child_idx == 0 => (right.partition_type(), right.hash_cols().to_vec()),
        LogicalJoinType::RightOuter => (right.partition_type(), right.hash_cols().to_vec()),
        _ => (left.partition_type(), left.hash_cols().to_vec()),
    };
    let (Some(left_plan), Some(right_plan)) = (left.plan.take(), right.plan.take()) else {
        return Err(PlanError::internal("MPP join: a child task has no plan"));
    };
    let mut plan = PhysicalPlan::HashJoin(p);
    plan.base_mut().set_children(vec![left_plan, right_plan]);
    // TiFlash computes a join's output as the full join schema; a pruned
    // schema is restored by a projection above (keeping the hash columns).
    let pruned_schema = plan.schema().cloned().unwrap_or_default();
    let default_schema = build_physical_join_schema(join_type, &plan).unwrap_or_default();
    let projection = if pruned_schema.columns.len() < default_schema.columns.len() {
        let mut base = BasePhysicalPlan::init(
            ctx.allocator,
            "Projection",
            plan.query_block_offset(),
            plan.stats_shared().cloned(),
            Vec::new(),
        );
        let (exprs, schema) = if pruned_schema.columns.is_empty() && hash_cols.is_empty() {
            let one = Expression::Constant(tidb_expr::constant::Constant::new_one());
            let ret_type = one
                .static_type()
                .cloned()
                .unwrap_or_else(|| tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong));
            (vec![one], Schema::new(vec![Column::new(ctx.column_ids()?.alloc(), ret_type)]))
        } else {
            let mut schema = pruned_schema;
            for hash_col in &hash_cols {
                let index = default_schema.column_index(&hash_col.col);
                if let (false, Ok(index)) = (schema.contains(&hash_col.col), usize::try_from(index)) {
                    schema.columns.push(default_schema.columns[index].clone());
                }
            }
            (tidb_expr::column::column_2_exprs(&schema.columns), schema)
        };
        base.base.set_schema(Some(schema));
        Some(PhysicalProjection { base, exprs, ..Default::default() })
    } else {
        None
    };
    plan.base_mut().base.set_schema(Some(default_schema));
    let task = Task::Mpp(Box::new(MppTask::new_with_hash_cols(
        plan,
        partition_type,
        hash_cols,
        [right.warnings, left.warnings],
    )));
    Ok(match projection {
        Some(projection) => attach_plan_2_task(PhysicalPlan::Projection(PlanBox::new(projection)), task),
        None => task,
    })
}

/// Go `attach2Task4PhysicalMergeJoin`: the left child converts first.
fn attach2_task_4_physical_merge_join(
    ctx: &AttachContext<'_>,
    mut p: PlanBox<PhysicalMergeJoin>,
    left: Task,
    right: Task,
) -> Result<Task, PlanError> {
    let mut left = ctx.convert_to_root_task(left)?;
    let mut right = ctx.convert_to_root_task(right)?;
    p.base.set_children(take_children(&mut [&mut left, &mut right])?);
    Ok(Task::Root(new_root_task(PhysicalPlan::MergeJoin(p), [&right, &left])))
}

/// The Limit Go pushes below a root Limit or TopN: `count` rows of `child`,
/// whose schema it shares.
fn pushed_down_limit(
    ctx: &AttachContext<'_>,
    child: &PhysicalPlan,
    query_block_offset: i32,
    partition_by: Vec<SortItem>,
    count: u64,
) -> PhysicalLimit {
    let stats = child.stats_info().map(|stats| Shared::new(stats.derive_limit_stats(count as f64)));
    let mut base = BasePhysicalPlan::init(ctx.allocator, "Limit", query_block_offset, stats, Vec::new());
    base.base.set_schema_shared(child.schema_shared().cloned());
    PhysicalLimit { base, partition_by, offset: 0, count, prefix_col: None, prefix_len: 0 }
}

/// Go `attach2Task4PhysicalLimit`: a cop or MPP child takes a Limit of
/// `offset + count` rows, and the root keeps the real one, unless the reader
/// absorbs it. For an index merge the Limit goes to the table side of an
/// intersection, which must finish the membership test first, and to each
/// partial of a union.
fn attach2_task_4_physical_limit(
    ctx: &AttachContext<'_>,
    p: PlanBox<PhysicalLimit>,
    task: Task,
) -> Result<Task, PlanError> {
    let push = |child: &PhysicalPlan| {
        let count = p.offset.wrapping_add(p.count);
        pushed_down_limit(ctx, child, p.base.base.query_block_offset(), p.partition_by.clone(), count)
    };
    let push_over = |child: PhysicalPlan| {
        let mut limit = push(&child);
        limit.base.set_children(vec![child]);
        PhysicalPlan::Limit(PlanBox::new(limit))
    };
    let mut sunk = false;
    let root = match task {
        Task::Cop(mut cop) if !cop.idx_merge_part_plans.is_empty() => {
            if cop.root_task_conds.is_empty() {
                if cop.index_plan_finished && (cop.idx_merge_is_intersection || !cop.keep_order) {
                    cop.table_plan = cop.table_plan.take().map(push_over);
                } else if !cop.index_plan_finished && !cop.idx_merge_is_intersection {
                    cop.idx_merge_part_plans =
                        std::mem::take(&mut cop.idx_merge_part_plans).into_iter().map(push_over).collect();
                }
            }
            let mut root = ctx.convert_to_root_task(Task::Cop(cop))?;
            sunk = sink_into_index_merge(ctx, &p, &mut root);
            root
        }
        Task::Cop(cop) => {
            // A double read that keeps the index order is limited by its
            // index side only.
            let pushable = (!cop.keep_order || !cop.index_plan_finished || cop.index_plan.is_none())
                && cop.root_task_conds.is_empty();
            let pushed = if pushable { cop.plan().map(push) } else { None };
            let mut task = Task::Cop(cop);
            if let Some(limit) = pushed {
                task = attach_plan_2_task(PhysicalPlan::Limit(PlanBox::new(limit)), task);
            }
            let mut root = ctx.convert_to_root_task(task)?;
            sunk = sink_into_index_look_up(ctx, &p, &mut root);
            root
        }
        Task::Mpp(mpp) => {
            let limit = push(mpp.plan().ok_or_else(|| PlanError::internal("a child task has no plan"))?);
            ctx.convert_to_root_task(attach_plan_2_task(PhysicalPlan::Limit(PlanBox::new(limit)), Task::Mpp(mpp)))?
        }
        task => ctx.convert_to_root_task(task)?,
    };
    // Skip a Limit with a partition on the root: it is a derived TopN, and
    // the window function will take care of the filter.
    if sunk || !p.partition_by.is_empty() {
        return Ok(Task::Root(root));
    }
    Ok(attach_plan_2_task(PhysicalPlan::Limit(p), Task::Root(root)))
}

/// Go `sinkIntoIndexLookUp`: a root Limit sinks into the index lookup reader
/// (directly or under one Projection) as its `PushedLimit`, which cuts the
/// double read short, when the table side is a bare table scan. The reader,
/// the projection and a scan with more rows take the Limit's statistics.
fn sink_into_index_look_up(ctx: &AttachContext<'_>, p: &PhysicalLimit, root: &mut RootTask) -> bool {
    let Some(mut plan) = root.take_plan() else {
        return false;
    };
    let stats = p.base.base.stats_shared().cloned();
    let sink = |reader: &mut PhysicalPlan| {
        let PhysicalPlan::IndexLookUpReader(reader) = reader else {
            return None;
        };
        // A Selection on the table side must see every row.
        let Some(PhysicalPlan::TableScan(scan)) = &mut reader.table_plan else {
            return None;
        };
        if let (Some(origin), Some(limit)) = (scan.base.base.stats_info(), p.base.base.stats_info()) {
            if origin.row_count() >= limit.row_count() {
                // Go keeps the original stats version.
                let stats = limit.clone().with_stats_version(origin.stats_version());
                scan.base.base.set_stats(Some(stats));
            }
        }
        reader.pushed_limit = Some(PushedDownLimit { offset: p.offset, count: p.count });
        reader.base.base.set_stats_shared(stats.clone());
        Some(reader.base.base.schema().map_or(0, Schema::len))
    };
    let reader_columns = if let PhysicalPlan::Projection(projection) = &mut plan {
        let columns = projection.base.children_mut().first_mut().and_then(sink);
        if columns.is_some() {
            projection.base.base.set_stats_shared(stats.clone());
        }
        columns
    } else {
        sink(&mut plan)
    };
    // The reader may read more columns than the Limit outputs, for an order
    // that the projection above it dropped.
    if reader_columns.is_some_and(|columns| columns != p.base.base.schema().map_or(0, Schema::len)) {
        plan = project_limit_schema(ctx, p, plan);
    }
    root.set_plan(plan);
    reader_columns.is_some()
}

/// The projection Go's `sinkIntoIndexLookUp` and `sinkIntoIndexMerge` put
/// above a reader whose columns are not the Limit's.
fn project_limit_schema(ctx: &AttachContext<'_>, p: &PhysicalLimit, plan: PhysicalPlan) -> PhysicalPlan {
    let mut base = BasePhysicalPlan::init(
        ctx.allocator,
        "Projection",
        p.base.base.query_block_offset(),
        p.base.base.stats_shared().cloned(),
        Vec::new(),
    );
    base.base.set_schema_shared(p.base.base.schema_shared().cloned());
    base.set_children(vec![plan]);
    let exprs = p.base.base.schema().map_or_else(Vec::new, |schema| tidb_expr::column::column_2_exprs(&schema.columns));
    PhysicalPlan::Projection(PlanBox::new(PhysicalProjection { base, exprs, ..Default::default() }))
}

/// Go `sinkIntoIndexMerge`: the Limit cuts the handles, when the table side
/// is a bare table scan: a root Selection or table filter must run before.
fn sink_into_index_merge(ctx: &AttachContext<'_>, p: &PhysicalLimit, root: &mut RootTask) -> bool {
    let Some(mut plan) = root.take_plan() else {
        return false;
    };
    let reader = match &mut plan {
        PhysicalPlan::Projection(projection) => projection.base.children_mut().first_mut(),
        plan => Some(plan),
    };
    let sunk = match reader {
        Some(PhysicalPlan::IndexMergeReader(reader))
            if matches!(reader.table_plan.as_ref(), Some(PhysicalPlan::TableScan(_))) =>
        {
            reader.pushed_limit = Some(PushedDownLimit { offset: p.offset, count: p.count });
            true
        }
        _ => false,
    };
    if sunk {
        let columns = |schema: Option<&Schema>| -> Vec<i64> {
            schema.map_or_else(Vec::new, |schema| schema.columns.iter().map(|column| column.unique_id).collect())
        };
        if columns(p.base.base.schema()) != columns(plan.schema()) {
            plan = project_limit_schema(ctx, p, plan);
        }
    }
    root.set_plan(plan);
    sunk
}

/// Go `attach2Task4PhysicalSort`.
fn attach2_task_4_physical_sort(p: PlanBox<PhysicalSort>, task: Task) -> Task {
    attach_plan_2_task(PhysicalPlan::Sort(p), task)
}

/// Go `attach2Task4NominalSort`.
fn attach2_task_4_nominal_sort(p: PlanBox<NominalSort>, task: Task) -> Task {
    if p.only_column {
        return task;
    }
    attach_plan_2_task(PhysicalPlan::NominalSort(p), task)
}

/// Go `getPushedDownTopN`: the TopN to push over `child_plan`, and the
/// global TopN that reuses what it computed.
///
/// A by-item that is a heavy function is computed once, in a projection
/// below the pushed TopN; both TopNs then order by its column.
fn get_pushed_down_top_n(
    ctx: &AttachContext<'_>,
    p: &PhysicalTopN,
    mut child_plan: PhysicalPlan,
    store_tp: StoreType,
) -> Result<(PhysicalPlan, Option<PhysicalTopN>), PlanError> {
    let count = p.offset.wrapping_add(p.count);
    let stats = child_plan.stats_info().map(|stats| Shared::new(stats.derive_limit_stats(count as f64)));
    let init = |tp: &'static str| {
        let child_req_props = vec![p.base.child_req_prop(0).cloned()];
        BasePhysicalPlan::init(ctx.allocator, tp, p.base.base.query_block_offset(), stats.clone(), child_req_props)
    };
    let new_top_n = || PhysicalTopN {
        base: init("TopN"),
        by_items: p.by_items.clone(),
        partition_by: p.partition_by.clone(),
        offset: 0,
        count,
        prefix_col: None,
        prefix_len: 0,
    };
    let heavy: Vec<usize> = (0..p.by_items.len()).filter(|&index| contain_heavy_function(&p.by_items[index].expr)).collect();
    // TiKV computes the projection only when it may be pushed.
    let reuse = ctx.heavy_function_optimize
        && !heavy.is_empty()
        && (store_tp != StoreType::TiKv || ctx.allow_projection_push_down);
    if !reuse {
        let mut top_n = new_top_n();
        top_n.base.base.set_schema_shared(child_plan.schema_shared().cloned());
        top_n.base.set_children(vec![child_plan]);
        return Ok((PhysicalPlan::TopN(PlanBox::new(top_n)), None));
    }

    let column_ids = ctx.column_ids()?;
    let mut global = p.clone();
    let mut schema = p.base.base.schema().cloned().unwrap_or_default();
    let mut exprs = tidb_expr::column::column_2_exprs(&schema.columns);
    for &index in &heavy {
        let expr = p.by_items[index].expr.clone();
        let ret_type = expr
            .static_type()
            .cloned()
            .ok_or_else(|| PlanError::internal("a heavy function has no type"))?;
        let mut distance = Column::new(column_ids.alloc(), ret_type);
        distance.index = exprs.len() as i64;
        exprs.push(expr);
        global.by_items[index].expr = Expression::Column(distance.clone());
        schema.columns.push(distance);
    }
    let mut projection = PhysicalProjection { base: init("Projection"), exprs, ..Default::default() };
    projection.base.base.set_schema(Some(schema.clone()));
    let mut top_n = new_top_n();
    top_n.by_items.clone_from(&global.by_items);
    top_n.base.base.set_schema(Some(schema));
    // The scan can return the distance itself only when the first by-item is
    // the vector distance, so that the vector index can be chosen.
    let from_index = heavy == [0]
        && try_return_distance_from_index(&mut top_n, &mut global, &mut child_plan, &projection, column_ids);
    if !from_index {
        projection.base.set_children(vec![child_plan]);
        child_plan = PhysicalPlan::Projection(PlanBox::new(projection));
    }
    top_n.base.set_children(vec![child_plan]);
    Ok((PhysicalPlan::TopN(PlanBox::new(top_n)), Some(global)))
}

/// Go `tryReturnDistanceFromIndex` (`core/task.go:988-1079`): when the
/// child is a table scan reading a vector index and the vector column is
/// used only by the distance, the scan drops the vector column and returns
/// the distance as a virtual column, which both TopNs order by.
fn try_return_distance_from_index(
    local: &mut tidb_planner_core_operator_physicalop::PhysicalTopN,
    global: &mut tidb_planner_core_operator_physicalop::PhysicalTopN,
    child_plan: &mut PhysicalPlan,
    proj: &tidb_planner_core_operator_physicalop::PhysicalProjection,
    column_ids: &tidb_planner_core_base::ColumnIdAllocator,
) -> bool {
    use tidb_proto::tipb;
    let PhysicalPlan::TableScan(table_scan) = child_plan else {
        return false;
    };
    let Expression::Column(order_by_col) = &local.by_items[0].expr else {
        return false;
    };
    let Some(ann_index) = table_scan.used_columnar_indexes.iter().position(|idx| {
        matches!(idx.query_info.index, Some(tipb::columnar_index_info::Index::AnnQueryInfo(_)))
    }) else {
        return false;
    };
    let Some(tipb::columnar_index_info::Index::AnnQueryInfo(ann_query_info)) =
        &table_scan.used_columnar_indexes[ann_index].query_info.index
    else {
        unreachable!("the position matched an ANN query");
    };
    let vector_column_id = ann_query_info.column.as_ref().map_or(0, |column| column.column_id());

    // If the vector column is only used in the VectorSearch and no where
    // else, then it can be eliminated in TableScan.
    let Ok(order_by_index) = usize::try_from(order_by_col.index) else {
        return false;
    };
    if order_by_index >= proj.exprs.len() {
        return false;
    }
    let vec_column_in_use = proj.exprs.iter().enumerate().any(|(idx, expr)| {
        idx != order_by_index
            && tidb_expr::expr_util::predicates::has_column_with_condition(expr, &|col| {
                col.id == vector_column_id
            })
    });
    if vec_column_in_use {
        return false;
    }

    // Remove the vector column in order to read the distance directly by
    // the virtual distance column.
    let Some(vector_idx) = table_scan.columns.iter().position(|col| col.read().id == vector_column_id) else {
        return false;
    };
    let virtual_distance_col_info = tidb_model::ColumnInfo {
        id: tidb_model::column::VIRTUAL_COL_VEC_SEARCH_DISTANCE_ID,
        field_type: tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Float),
        offset: table_scan.columns.len() as i64 - 1,
        ..Default::default()
    };
    let mut virtual_distance_col = tidb_expr::column::Column::new(
        column_ids.alloc(),
        tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Float),
    );

    // Set EnableDistanceProj to modify TiFlash's read process.
    if let Some(tipb::columnar_index_info::Index::AnnQueryInfo(ann_query_info)) =
        &mut table_scan.used_columnar_indexes[ann_index].query_info.index
    {
        ann_query_info.enable_distance_proj = Some(true);
    }

    // Append the distance column to the last position in columns and schema.
    table_scan.columns.remove(vector_idx);
    table_scan.columns.push(tidb_model::GoShared::new(virtual_distance_col_info));
    let mut schema = table_scan.base.base.schema().cloned().unwrap_or_default();
    schema.columns.remove(vector_idx);
    virtual_distance_col.index = schema.columns.len() as i64;
    schema.columns.push(virtual_distance_col.clone());
    table_scan.base.base.set_schema(Some(schema.clone()));

    // The pushed TopN's child is now the table scan, not the projection.
    local.base.base.set_schema(Some(schema));
    local.by_items[0].expr = Expression::Column(virtual_distance_col.clone());
    global.by_items[0].expr = Expression::Column(virtual_distance_col);
    true
}

/// Go `ContainHeavyFunction`.
fn contain_heavy_function(expr: &Expression) -> bool {
    let Expression::ScalarFunction(function) = expr else {
        return false;
    };
    HEAVY_FUNCTION_NAME_MAP.contains(&function.func_name.lowercase()) || function.args.iter().any(contain_heavy_function)
}

/// Go `canPushToIndexPlan` (`core/task.go`): every referenced column must be
/// supplied by the open index half as a full, non-prefix column.
fn can_push_to_index_plan(
    index_plan: Option<&PhysicalPlan>,
    columns: &[tidb_expr::column::Column],
) -> bool {
    let Some(schema) = index_plan.and_then(PhysicalPlan::schema) else {
        return false;
    };
    columns.iter().all(|column| {
        let position = schema.column_index(column);
        position >= 0 && !schema.columns[position as usize].is_prefix
    })
}

/// Go `canExpressionConvertedToPB`.
fn can_expression_converted_to_pb(ctx: &AttachContext<'_>, by_exprs: &[Expression], store_tp: StoreType) -> bool {
    ctx.can_exprs_push_down(by_exprs, store_tp)
}

/// Go `containVirtualColumn`: whether the by-items name a virtual generated
/// column of `plan`'s schema. A column with an ID above 0 can be resolved by
/// the data source.
fn contain_virtual_column(by_exprs: &[Expression], plan: &PhysicalPlan) -> bool {
    let Some(schema) = plan.schema() else {
        return false;
    };
    let is_virtual = |id: i64| {
        schema.columns.iter().any(|column| column.id > 0 && column.id == id && column.virtual_expr.is_some())
    };
    by_exprs
        .iter()
        .any(|expr| tidb_expr::simple_expr::column_refs(expr).into_iter().any(|column| is_virtual(column.id)))
}

/// Go `canPushDownToTiKV`.
fn can_push_down_to_tikv(ctx: &AttachContext<'_>, by_exprs: &[Expression], cop: &CopTask) -> bool {
    if !can_expression_converted_to_pb(ctx, by_exprs, StoreType::TiKv) || !cop.root_task_conds.is_empty() {
        return false;
    }
    if !cop.index_plan_finished && !cop.idx_merge_part_plans.is_empty() {
        return !cop.idx_merge_part_plans.iter().any(|partial| contain_virtual_column(by_exprs, partial));
    }
    !cop.plan().is_some_and(|plan| contain_virtual_column(by_exprs, plan))
}

/// Go `canPushDownToTiFlash`.
fn can_push_down_to_tiflash(ctx: &AttachContext<'_>, by_exprs: &[Expression], mpp: &MppTask) -> bool {
    can_expression_converted_to_pb(ctx, by_exprs, StoreType::TiFlash)
        && mpp.plan().is_some_and(|plan| !contain_virtual_column(by_exprs, plan))
}

/// Go `pushLimitDownToTiDBCop` (`core/task.go`, tidb#51723): for
/// `CLUSTER_SLOW_QUERY` only, `TopN -> TableReader -> TableFullScan[cop]`
/// becomes `TopN -> TableReader -> Limit[cop] -> scan[cop] + keepOrder`, when
/// the TopN sorts by exactly the table's handle column. Returns the finished
/// task, or the untouched cop task back when the shape does not apply.
fn push_limit_down_to_tidb_cop(
    ctx: &AttachContext<'_>,
    topn: &PhysicalTopN,
    mut cop: Box<CopTask>,
) -> Result<Result<Task, Box<CopTask>>, PlanError> {
    if cop.index_plan.is_some() || cop.table_plan.is_none() {
        return Ok(Err(cop));
    }
    // Walk to the leaf, remembering whether a Selection sits right above it.
    let mut selectivity_source: Option<f64> = None;
    let desc = {
        let Some(table_plan) = cop.table_plan.as_ref() else {
            return Ok(Err(cop));
        };
        let mut node = table_plan;
        let mut selection_rows = None;
        while let Some(child) = node.children().first() {
            selection_rows = matches!(node, PhysicalPlan::Selection(_))
                .then(|| node.stats_info().map(tidb_planner_property::stats_info::StatsInfo::row_count))
                .flatten();
            node = child;
        }
        let PhysicalPlan::TableScan(scan) = node else {
            return Ok(Err(cop));
        };
        if scan.table_name != "CLUSTER_SLOW_QUERY" {
            return Ok(Err(cop));
        }
        let Some(sort_items) = tidb_planner_core_operator_physicalop::get_prop_by_order_by_items(&topn.by_items) else {
            return Ok(Err(cop));
        };
        // "For cluster tables, HandleCols may be nil."
        let Some(handle) = scan.handle_cols.as_ref().map(|handle_cols| handle_cols.get_col(0).unique_id) else {
            return Ok(Err(cop));
        };
        let [item] = sort_items.as_slice() else {
            return Ok(Err(cop));
        };
        if item.nulls_high || item.col.unique_id != handle {
            return Ok(Err(cop));
        }
        let scan_rows = node.stats_info().map_or(0.0, tidb_planner_property::stats_info::StatsInfo::row_count);
        if let Some(rows) = selection_rows {
            if scan_rows > 0.0 {
                selectivity_source = Some(rows / scan_rows);
            }
        }
        item.desc
    };
    let skew_ratio = cop.stats_context.scale_ndv_skew_ratio;
    // The scan keeps the handle order, descending when the TopN is.
    fn mark_scan(plan: &mut PhysicalPlan, desc: bool) {
        match plan {
            PhysicalPlan::TableScan(scan) => {
                scan.desc = desc;
                scan.keep_order = true;
            }
            other => {
                if let Some(child) = other.base_mut().children_mut().first_mut() {
                    mark_scan(child, desc);
                }
            }
        }
    }
    let mut table_plan = cop.table_plan.take().expect("the table plan was checked above");
    mark_scan(&mut table_plan, desc);
    let new_count = topn.offset.wrapping_add(topn.count);
    let mut limit = pushed_down_limit(ctx, &table_plan, topn.base.base.query_block_offset(), Vec::new(), new_count);
    // The limit's child is the (cloned) table plan: scale its top node's
    // statistics to the pushed row count, then the scan's back up by the
    // selection's selectivity.
    let scaled = table_plan
        .stats_shared()
        .map(|stats| stats.scale_by_expect_cnt(new_count as f64, skew_ratio));
    table_plan.base_mut().base.set_stats_shared(scaled);
    if let Some(selectivity) = selectivity_source.filter(|s| *s > 0.0 && *s < 1.0) {
        let scaled_row_count = table_plan
            .stats_info()
            .map_or(0.0, tidb_planner_property::stats_info::StatsInfo::row_count)
            / selectivity;
        fn rescale_scan(plan: &mut PhysicalPlan, expect: f64, skew_ratio: f64) {
            match plan {
                PhysicalPlan::TableScan(_) => {
                    let scaled = plan
                        .stats_shared()
                        .map(|stats| stats.scale_by_expect_cnt(expect, skew_ratio));
                    plan.base_mut().base.set_stats_shared(scaled);
                }
                other => {
                    if let Some(child) = other.base_mut().children_mut().first_mut() {
                        rescale_scan(child, expect, skew_ratio);
                    }
                }
            }
        }
        rescale_scan(&mut table_plan, scaled_row_count, skew_ratio);
    }
    limit.base.set_children(vec![table_plan]);
    cop.table_plan = Some(PhysicalPlan::Limit(PlanBox::new(limit)));
    let top_n = PhysicalPlan::TopN(PlanBox::new(topn.clone()));
    base_attach2_task(ctx, top_n, Task::Cop(cop)).map(Ok)
}

/// Go `attach2Task4PhysicalTopN`: a cop or MPP child takes a TopN of
/// `offset + count` rows, and the root keeps the real one.
fn attach2_task_4_physical_top_n(
    ctx: &AttachContext<'_>,
    p: PlanBox<PhysicalTopN>,
    task: Task,
) -> Result<Task, PlanError> {
    let (task, global) = match task {
        Task::Cop(cop) if cop.partial_order_match_result.as_ref().is_some_and(|result| result.matched) => {
            return handle_partial_order_top_n(ctx, p, cop);
        }
        Task::Cop(mut cop) => {
            let by_exprs: Vec<_> = p.by_items.iter().map(|item| item.expr.clone()).collect();
            let cols = tidb_expr::simple_expr::extract_columns_from_expressions(&by_exprs, None);
            if !cols.is_empty() && cop.get_store_type() == StoreType::TiDb && cop.root_task_conds.is_empty() {
                match push_limit_down_to_tidb_cop(ctx, &p, cop)? {
                    Ok(task) => return Ok(task),
                    Err(unchanged) => cop = unchanged,
                }
            }
            if cols.is_empty() || !can_push_down_to_tikv(ctx, &by_exprs, &cop) {
                (Task::Cop(cop), None)
            } else {
                // Some partials of an index merge give the order: they take a
                // Limit, the others a TopN. When all of them do, the Limit
                // that `attach2Task4PhysicalLimit` pushes is the better plan.
                let some_partial_is_unordered = cop
                    .idx_merge_order
                    .as_ref()
                    .is_some_and(|order| order.advisory && !order.partial_matches.iter().all(|result| result.matched()));
                if !cop.index_plan_finished && !cop.idx_merge_is_intersection && some_partial_is_unordered {
                    return handle_advisory_sort_items_for_index_merge(ctx, p, cop, &cols);
                }
                let global = push_top_n_to_cop(ctx, &p, &mut cop, &by_exprs, &cols)?;
                (Task::Cop(cop), global)
            }
        }
        Task::Mpp(mut mpp) => {
            let by_exprs: Vec<_> = p.by_items.iter().map(|item| item.expr.clone()).collect();
            let need_push_down = by_exprs.iter().any(|expr| !tidb_expr::simple_expr::column_refs(expr).is_empty());
            let mut global = None;
            if need_push_down && can_push_down_to_tiflash(ctx, &by_exprs, &mpp) {
                if let Some(child) = mpp.plan.take() {
                    let (pushed, new_global) = get_pushed_down_top_n(ctx, &p, child, StoreType::TiFlash)?;
                    mpp.plan = Some(pushed);
                    global = new_global;
                }
            }
            (Task::Mpp(mpp), global)
        }
        task => (task, None),
    };
    // Skip a TopN with a partition on the root: it is derived from a window
    // function, which will take care of the filter. Go answers the task as it
    // was before the conversion, which has taken its plan IDs by then.
    if !p.partition_by.is_empty() {
        ctx.convert_to_root_task(task.copy())?;
        return Ok(task);
    }
    let root = ctx.convert_to_root_task(task)?;
    Ok(attach_plan_2_task(PhysicalPlan::TopN(global.map_or(p, PlanBox::new)), Task::Root(root)))
}

/// The push of Go's `attach2Task4PhysicalTopN` to a cop task: over the index
/// plan when it has every by-item column, else over the table plan. The TopN
/// stays at the root when there is no table side after the index plan is
/// finished (a virtual generated column covered by an expression index), or
/// when a by-item is a virtual column of the table side: the index side may
/// not keep the global order then, and a TopN on the table side could stop
/// too early.
fn push_top_n_to_cop(
    ctx: &AttachContext<'_>,
    p: &PhysicalTopN,
    cop: &mut CopTask,
    by_exprs: &[Expression],
    cols: &[Column],
) -> Result<Option<PhysicalTopN>, PlanError> {
    let store_tp = cop.get_store_type();
    let half = if !cop.index_plan_finished && can_push_to_index_plan(cop.index_plan.as_ref(), cols) {
        &mut cop.index_plan
    } else {
        cop.finish_index_plan();
        if cop.table_plan.as_ref().is_none_or(|plan| contain_virtual_column(by_exprs, plan)) {
            return Ok(None);
        }
        &mut cop.table_plan
    };
    let Some(child) = half.take() else {
        return Ok(None);
    };
    let (pushed, global) = get_pushed_down_top_n(ctx, p, child, store_tp)?;
    *half = Some(pushed);
    Ok(global)
}

/// Go `handlePartialOrderTopN`: a prefix index gives a partial order. The
/// root TopN keeps the prefix, even with a partition, and a Limit with the
/// prefix cuts the index scan when it can be pushed to the index side.
fn handle_partial_order_top_n(
    ctx: &AttachContext<'_>,
    mut p: PlanBox<PhysicalTopN>,
    mut cop: Box<CopTask>,
) -> Result<Task, PlanError> {
    let Some(match_result) = cop.partial_order_match_result.take() else {
        return Ok(Task::invalid_task());
    };
    // A projection may have remapped the columns; the unique ID stays.
    let prefix_col = match_result.prefix_col.as_ref().map(|column| column.unique_id);
    p.prefix_len = match_result.prefix_len;
    p.prefix_col = prefix_col
        .filter(|id| p.base.base.schema().is_some_and(|schema| schema.columns.iter().any(|column| column.unique_id == *id)));
    if p.prefix_col.is_none() {
        return Ok(Task::invalid_task());
    }
    if cop.idx_merge_part_plans.is_empty() && !cop.index_plan_finished && cop.root_task_conds.is_empty() {
        if let Some(index_plan) = cop.index_plan.take() {
            let count = p.count.wrapping_add(p.offset);
            let mut limit =
                pushed_down_limit(ctx, &index_plan, p.base.base.query_block_offset(), Vec::new(), count);
            limit.prefix_col = p.prefix_col;
            limit.prefix_len = p.prefix_len;
            limit.base.set_children(vec![index_plan]);
            cop.index_plan = Some(PhysicalPlan::Limit(PlanBox::new(limit)));
        }
    }
    base_attach2_task(ctx, PhysicalPlan::TopN(p), Task::Cop(cop))
}

/// Go `handleAdvisorySortItemsForIndexMerge`: a partial that gives the order
/// takes a Limit, another one that has the columns a TopN, and so does the
/// table side. The root TopN merges them.
fn handle_advisory_sort_items_for_index_merge(
    ctx: &AttachContext<'_>,
    p: PlanBox<PhysicalTopN>,
    mut cop: Box<CopTask>,
    cols: &[Column],
) -> Result<Task, PlanError> {
    let store_tp = cop.get_store_type();
    let count = p.offset.wrapping_add(p.count);
    let matches = cop.idx_merge_order.as_ref().map_or(&[][..], |order| &order.partial_matches);
    if matches.len() != cop.idx_merge_part_plans.len() {
        return Err(PlanError::internal("the match results of an index merge are not those of its partials"));
    }
    let mut partials = Vec::with_capacity(matches.len());
    for (partial, result) in std::mem::take(&mut cop.idx_merge_part_plans).into_iter().zip(matches) {
        partials.push(if result.matched() {
            let offset = p.base.base.query_block_offset();
            let mut limit = pushed_down_limit(ctx, &partial, offset, p.partition_by.clone(), count);
            limit.base.set_children(vec![partial]);
            PhysicalPlan::Limit(PlanBox::new(limit))
        } else if can_push_to_index_plan(Some(&partial), cols) {
            get_pushed_down_top_n(ctx, &p, partial, store_tp)?.0
        } else {
            partial
        });
    }
    cop.idx_merge_part_plans = partials;
    if let Some(table) = cop.table_plan.take() {
        cop.table_plan = Some(get_pushed_down_top_n(ctx, &p, table, store_tp)?.0);
    }
    let root = Task::Root(ctx.convert_to_root_task(Task::Cop(cop))?);
    if !p.partition_by.is_empty() {
        return Ok(root);
    }
    Ok(attach_plan_2_task(PhysicalPlan::TopN(p), root))
}

/// Go `attach2Task4PhysicalProjection`. Over a double read the projection
/// goes to the index side when that has its columns, else to the table side.
fn attach2_task_4_physical_projection(
    ctx: &AttachContext<'_>,
    p: PlanBox<PhysicalProjection>,
    task: Task,
) -> Result<Task, PlanError> {
    let task = match task {
        Task::Cop(mut cop)
            if cop.root_task_conds.is_empty()
                && cop.idx_merge_part_plans.is_empty()
                && ctx.can_exprs_push_down(&p.exprs, cop.get_store_type()) =>
        {
            if !cop.index_plan_finished {
                let cols = tidb_expr::simple_expr::extract_columns_from_expressions(&p.exprs, None);
                if !can_push_to_index_plan(cop.index_plan.as_ref(), &cols) {
                    cop.finish_index_plan();
                }
            }
            let mut plan = PhysicalPlan::Projection(p);
            if cop.skip_scan {
                set_skip_scan_rows(&mut plan, cop.plan().and_then(PhysicalPlan::stats_count).unwrap_or(0.0));
            }
            return Ok(attach_plan_2_task(plan, Task::Cop(cop)));
        }
        Task::Mpp(mpp) if ctx.can_exprs_push_down(&p.exprs, StoreType::TiFlash) => {
            return Ok(projection_attach_2_mpp_task(p, mpp));
        }
        task => Task::Root(ctx.convert_to_root_task(task)?),
    };
    let requires_skip_scan = p.requires_skip_scan();
    let mut plan = PhysicalPlan::Projection(p);
    if requires_skip_scan {
        set_skip_scan_rows(&mut plan, task.plan().and_then(PhysicalPlan::stats_count).unwrap_or(0.0));
    }
    Ok(attach_plan_2_task(plan, task))
}

/// Go `PhysicalProjection.Attach2MPPTask` (90606ad7e57): the projection keeps
/// a hash distribution only when every key survives unchanged. A child that
/// met a hash requirement with an equivalent key the projection drops is
/// refused, so the requirement is enforced above the projection.
fn projection_attach_2_mpp_task(p: PlanBox<PhysicalProjection>, mut mpp: Box<MppTask>) -> Task {
    let lost_key = mpp.part_tp == MppPartitionType::Hash
        && p.base
            .base
            .schema()
            .is_some_and(|schema| !mpp.hash_cols.iter().all(|key| key.is_projected_unchanged(schema, &p.exprs)));
    if lost_key {
        if p.base.first_child_req_prop().is_some_and(|prop| prop.mpp_partition_tp == MppPartitionType::Hash) {
            return Task::invalid_task();
        }
        mpp.part_tp = MppPartitionType::Any;
        mpp.hash_cols.clear();
    }
    attach_plan_2_task(PhysicalPlan::Projection(p), Task::Mpp(mpp))
}

/// Go `attach2Task4PhysicalExpand`.
fn attach2_task_4_physical_expand(
    ctx: &AttachContext<'_>,
    p: PlanBox<PhysicalExpand>,
    task: Task,
) -> Result<Task, PlanError> {
    match task {
        Task::Mpp(mpp) => Ok(expand_attach_2_mpp_task(p, mpp)),
        task => base_attach2_task(ctx, PhysicalPlan::Expand(p), task),
    }
}

/// Go `PhysicalExpand.Attach2MPPTask` (90606ad7e57): hash partitioning
/// survives only when every level passes every hash key through.
fn expand_attach_2_mpp_task(p: PlanBox<PhysicalExpand>, mut mpp: Box<MppTask>) -> Task {
    if mpp.part_tp == MppPartitionType::Hash && !mpp.hash_cols.iter().all(|key| expand_preserves_hash_key(&p, &key.col)) {
        mpp.part_tp = MppPartitionType::Any;
        mpp.hash_cols.clear();
    }
    attach_plan_2_task(PhysicalPlan::Expand(p), Task::Mpp(mpp))
}

/// Go `preservesHashKey`: the legacy grouping-sets Expand has no explicit
/// per-level projections and keeps no key.
fn expand_preserves_hash_key(
    expand: &tidb_planner_core_operator_physicalop::expand::PhysicalExpand,
    key: &tidb_expr::column::Column,
) -> bool {
    let Some(idx) = expand.base.base.schema().and_then(|schema| usize::try_from(schema.column_index(key)).ok()) else {
        return false;
    };
    !expand.level_exprs.is_empty()
        && expand.level_exprs.iter().all(|level| level.get(idx).is_some_and(|expr| key.equal_column(expr)))
}

/// Go `attach2MppTasks4PhysicalUnionAll`: one MPP task over the plans of the
/// children, all of which must be MPP tasks.
fn attach2_mpp_tasks_4_physical_union_all(mut p: PlanBox<PhysicalUnionAll>, tasks: Vec<Task>) -> Task {
    let mut stats_context = None;
    let mut children = Vec::with_capacity(tasks.len());
    for task in tasks {
        let Task::Mpp(mut mpp) = task else {
            return Task::invalid_task();
        };
        let Some(child) = mpp.plan.take() else {
            return Task::invalid_task();
        };
        children.push(child);
        stats_context.get_or_insert(mpp.stats_context);
    }
    let Some(stats_context) = stats_context else {
        return Task::invalid_task();
    };
    p.base.set_children(children);
    let task = MppTask::new(PhysicalPlan::UnionAll(p), MppPartitionType::Any, []);
    Task::Mpp(Box::new(task.with_stats_context(stats_context)))
}

/// Go `attach2Task4PhysicalUnionAll`.
fn attach2_task_4_physical_union_all(
    ctx: &AttachContext<'_>,
    mut p: PlanBox<PhysicalUnionAll>,
    tasks: Vec<Task>,
) -> Result<Task, PlanError> {
    if tasks.iter().any(|task| matches!(task, Task::Mpp(_))) {
        // A PartitionUnion cannot be pushed down to TiFlash.
        if p.base.base.tp() == "PartitionUnion" {
            return Ok(Task::invalid_task());
        }
        return Ok(attach2_mpp_tasks_4_physical_union_all(p, tasks));
    }
    let mut children = Vec::with_capacity(tasks.len());
    for task in tasks {
        children.append(&mut take_children(&mut [&mut ctx.convert_to_root_task(task)?])?);
    }
    p.base.set_children(children);
    Ok(Task::root(PhysicalPlan::UnionAll(p)))
}

/// Go `attach2Task4PhysicalSelection`: only an MPP child takes the
/// conditions; what a cop child can run rides on its data source.
fn attach2_task_4_physical_selection(
    ctx: &AttachContext<'_>,
    p: PlanBox<PhysicalSelection>,
    task: Task,
) -> Result<Task, PlanError> {
    if matches!(task, Task::Mpp(_)) && ctx.can_exprs_push_down(&p.conditions, StoreType::TiFlash) {
        return Ok(attach_plan_2_task(PhysicalPlan::Selection(p), task));
    }
    let root = ctx.convert_to_root_task(task)?;
    let conds = remove_mv_index_covered_conds(&p.conditions, &root);
    if conds.is_empty() {
        return Ok(Task::Root(root));
    }
    if conds.len() == p.conditions.len() {
        return Ok(attach_plan_2_task(PhysicalPlan::Selection(p), Task::Root(root)));
    }
    // Go builds a new Selection rather than change p, which may also be
    // attached to other child tasks.
    let mut base = BasePhysicalPlan::init(
        ctx.allocator,
        "Selection",
        p.base.base.query_block_offset(),
        p.base.base.stats_shared().cloned(),
        Vec::new(),
    );
    base.base.set_schema_shared(p.base.base.schema_shared().cloned());
    let selection = PhysicalSelection { base, conditions: conds.into(), from_data_source: p.from_data_source };
    Ok(attach_plan_2_task(PhysicalPlan::Selection(PlanBox::new(selection)), Task::Root(root)))
}

/// Go `removeMVIndexCoveredConds`: `conds` without the conditions the
/// IndexMergeReader under `task` already enforces exactly through MV index
/// ranges. These cannot be pushed down to TiKV (`JSON_OVERLAPS(j->'$.a',
/// '[1, 2]')`), so they stay in a Selection above the DataSource even when
/// the MV index consumes them. They are removed only when the reader is
/// reached through Projections and Selections, which add no rows; a
/// UnionScan, for one, adds uncommitted rows that did not come through the
/// index.
fn remove_mv_index_covered_conds(conds: &[Expression], root: &RootTask) -> Vec<Expression> {
    if root.idx_merge_mv_covered_conds.is_empty() {
        return conds.to_vec();
    }
    let mut plan = root.get_plan();
    loop {
        match plan {
            PhysicalPlan::IndexMergeReader(_) => break,
            PhysicalPlan::Projection(_) | PhysicalPlan::Selection(_) => {
                let Some(child) = plan.children().first() else {
                    return conds.to_vec();
                };
                plan = child;
            }
            _ => return conds.to_vec(),
        }
    }
    let hash = |condition: &Expression| condition.clone().hash_code().to_vec();
    let covered: std::collections::HashSet<Vec<u8>> = root.idx_merge_mv_covered_conds.iter().map(hash).collect();
    conds.iter().filter(|condition| !covered.contains(&hash(condition))).cloned().collect()
}

/// Go `inheritStatsFromBottomElemForIndexJoinInner`: an operator above the
/// inner side of an index join describes the result of one probe, not the
/// whole input it was estimated for.
fn inherit_stats_from_bottom_elem_for_index_join_inner(
    p: &mut PhysicalPlan,
    has_index_join_info: bool,
    stats: Option<&StatsInfo>,
) {
    if has_index_join_info && p.as_index_join().is_none() {
        p.base_mut().base.set_stats(stats.map(|stats| stats.scale(1.0, 1.0)));
    }
}

/// Go `inheritStatsFromBottomTaskForIndexJoinInner`.
fn inherit_stats_from_bottom_task_for_index_join_inner(p: &mut PhysicalPlan, task: &Task) {
    let has_index_join_info = match task {
        Task::Root(root) => root.index_join_info.is_some(),
        Task::Cop(cop) => cop.index_join_info.is_some(),
        Task::Mpp(_) => false,
    };
    let stats = task.plan().and_then(PhysicalPlan::stats_info);
    inherit_stats_from_bottom_elem_for_index_join_inner(p, has_index_join_info, stats);
}

/// The partial half of an aggregate over a cop task (Go
/// `attach2Task4PhysicalStreamAgg` and `attach2Task4PhysicalHashAgg`): over
/// the table side of a double read, whose index side is finished, or over
/// the index side.
fn push_partial_agg_to_cop(cop: &mut CopTask, mut partial: PhysicalPlan) -> Result<(), PlanError> {
    let has_index_join_info = cop.index_join_info.is_some();
    let half = if cop.table_plan.is_some() {
        cop.finish_index_plan();
        // The final aggregate gives the schema of the data source, which an
        // extra projection above the reader would break.
        cop.need_extra_proj = false;
        &mut cop.table_plan
    } else {
        &mut cop.index_plan
    };
    let child = half.take().ok_or_else(|| PlanError::internal("a child task has no plan"))?;
    inherit_stats_from_bottom_elem_for_index_join_inner(&mut partial, has_index_join_info, child.stats_info());
    partial.base_mut().set_children(vec![child]);
    *half = Some(partial);
    Ok(())
}

/// Go `attach2Task4PhysicalStreamAgg`.
fn attach2_task_4_physical_stream_agg(
    ctx: &AttachContext<'_>,
    p: PlanBox<PhysicalStreamAgg>,
    task: Task,
) -> Result<Task, PlanError> {
    let Task::Cop(mut cop) = task else {
        return base_attach2_task(ctx, PhysicalPlan::StreamAgg(p), task);
    };
    // The aggregate does not cross a double read that keeps the order (the
    // second read is ordered by handle), filters that run in TiDB, or an
    // index merge.
    if (cop.index_plan.is_some() && cop.table_plan.is_some() && cop.keep_order)
        || !cop.root_task_conds.is_empty()
        || !cop.idx_merge_part_plans.is_empty()
    {
        // A skip scan must feed a pushed-down partial aggregate.
        if cop.skip_scan {
            return Ok(Task::invalid_task());
        }
        return base_attach2_task(ctx, PhysicalPlan::StreamAgg(p), Task::Cop(cop));
    }
    let store_type = cop.get_store_type();
    // TiFlash does not support stream aggregation.
    if store_type == StoreType::TiFlash && !p.group_by_items.is_empty() {
        return Ok(Task::invalid_task());
    }
    let (partial, final_agg) = ctx.split_aggregate(PhysicalPlan::StreamAgg(p), store_type, false)?;
    match partial {
        None if cop.skip_scan => return Ok(Task::invalid_task()),
        None => {}
        Some(mut partial) => {
            if cop.skip_scan {
                let rows = cop.plan().and_then(PhysicalPlan::stats_count).unwrap_or(0.0);
                if partial.stats_count().unwrap_or(0.0) > rows {
                    set_skip_scan_rows(&mut partial, rows);
                }
            }
            push_partial_agg_to_cop(&mut cop, partial)?;
        }
    }
    base_attach2_task(ctx, final_agg, Task::Cop(cop))
}

/// The property an exchange below an aggregate or join gives.
fn mpp_property(partition_tp: MppPartitionType, partition_cols: Vec<MppPartitionColumn>) -> PhysicalProperty {
    PhysicalProperty {
        task_tp: TaskType::Mpp,
        expected_cnt: f64::MAX,
        mpp_partition_tp: partition_tp,
        mpp_partition_cols: partition_cols,
        ..PhysicalProperty::default()
    }
}

/// The partition key of a group-by item; `None` when it is not a column.
fn mpp_partition_column(item: &Expression) -> Option<MppPartitionColumn> {
    match item {
        Expression::Column(column) => Some(MppPartitionColumn::from_column(column.clone())),
        _ => None,
    }
}

/// `proj` over the task when the aggregate needs it.
fn attach_projection(proj: Option<PhysicalProjection>, task: Task) -> Task {
    match proj {
        Some(proj) => attach_plan_2_task(PhysicalPlan::Projection(PlanBox::new(proj)), task),
        None => task,
    }
}

/// Go `attach2TaskForMpp1Phase`: the whole aggregate runs above a child that
/// has the partition it needs.
fn attach2_task_for_mpp_1_phase(
    ctx: &AttachContext<'_>,
    p: PlanBox<PhysicalHashAgg>,
    mpp: Box<MppTask>,
) -> Result<Task, PlanError> {
    let mut plan = PhysicalPlan::HashAgg(p);
    let proj = convert_avg_for_mpp(&mut plan, ctx.column_ids()?, ctx.allocator)?;
    Ok(attach_projection(proj, attach_plan_2_task(plan, Task::Mpp(mpp))))
}

/// Mirrors Go `scaleStats4GroupingSets`: the Expand rows are replicated, but
/// the partial aggregate's output cardinality is the sum of the NDV for each
/// grouping layout. Existing composite NDVs are adjusted for the grouping
/// columns that become NULL in each layout and all other profile metadata is
/// retained.
fn scale_stats_4_grouping_sets(
    partial: &mut PhysicalHashAgg,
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
    let grouping_ids: std::collections::HashSet<_> = grouping_sets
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

/// The aggregates of Go's `adjust3StagePhaseAgg` and the task they go over.
struct ThreeStagePhaseAgg {
    final_agg: PhysicalPlan,
    middle: Option<PhysicalPlan>,
    partial: Option<PhysicalPlan>,
    proj_4_partial: Option<PhysicalProjection>,
    mpp: Box<MppTask>,
}

/// Go `adjust3StagePhaseAgg`: `count(distinct a), count(distinct b),
/// count(c)` in three stages:
///
/// ```text
/// HashAgg sum(#1), sum(#2), sum(#3)                                      -> final agg
///  +- Exchange Passthrough
///      +- HashAgg count(distinct a) #1, count(distinct b) #2, sum(#4) #3 -> middle agg
///          +- Exchange HashPartition by a,b,groupingID
///              +- HashAgg count(c) #4, group by a,b,groupingID           -> partial agg
///                  +- Expand {<a>}, {<b>}                                -> expand
///                      +- TableScan foo
/// ```
///
/// One distinct aggregate needs no Expand. `None` is Go's error.
fn adjust_3_stage_phase_agg(
    ctx: &AttachContext<'_>,
    partial: Option<PhysicalPlan>,
    final_agg: PhysicalPlan,
    can_use_3_stage_agg: bool,
    grouping_sets: Option<GroupingSets>,
    mut mpp: Box<MppTask>,
) -> Result<Option<ThreeStagePhaseAgg>, PlanError> {
    let (mut partial, mut final_agg) = match (partial, final_agg) {
        (Some(PhysicalPlan::HashAgg(partial)), PhysicalPlan::HashAgg(final_agg)) if can_use_3_stage_agg => {
            (partial, final_agg)
        }
        (partial, final_agg) => {
            return Ok(Some(ThreeStagePhaseAgg { final_agg, middle: None, partial, proj_4_partial: None, mpp }));
        }
    };
    // Go's `Clone` keeps the plan ID of the final aggregate.
    let mut middle = PhysicalHashAgg::clone(&final_agg);
    let mut proj_4_partial = None;
    if let Some(grouping_sets) = grouping_sets {
        let (expand, grouping_id_col) = expand_4_grouping_sets(ctx, &grouping_sets, &mpp)?;
        let Task::Mpp(expanded) = expand_attach_2_mpp_task(PlanBox::new(expand), mpp) else {
            return Ok(None);
        };
        mpp = expanded;
        middle.base.base.set_id(ctx.allocator.alloc());
        let proj = adjust_partial_agg_4_grouping_sets(ctx, &mut partial, &grouping_sets, &grouping_id_col, &mpp)?;
        proj_4_partial = Some(proj);
    }

    let mut middle_schema = Schema::default();
    // The middle aggregate's output for each column the final one reads.
    let mut schema_map = HashMap::with_capacity(middle.agg_funcs.len());
    for function in &mut middle.agg_funcs {
        let column = Column::new(ctx.column_ids()?.alloc(), function.base.ret_type.clone());
        if function.has_distinct {
            // A distinct count reads every group, not only its own: it
            // ignores the NULLs of the others.
            function.mode = AggFunctionMode::Partial1;
        } else {
            function.mode = AggFunctionMode::Partial2;
            let Some(Expression::Column(original)) = function.base.args.first() else {
                return Ok(None);
            };
            schema_map.insert(original.unique_id, column.clone());
        }
        middle_schema.columns.push(column);
    }
    for (function, middle_column) in final_agg.agg_funcs.iter_mut().zip(&middle_schema.columns) {
        let mut args = Vec::with_capacity(1);
        if function.has_distinct {
            function.base.name = names::SUM.into();
            function.has_distinct = false;
            args.push(Expression::Column(middle_column.clone()));
        } else {
            for arg in &function.base.args {
                let Expression::Column(column) = arg else {
                    return Ok(None);
                };
                let Some(column) = schema_map.get(&column.unique_id) else {
                    return Ok(None);
                };
                args.push(Expression::Column(column.clone()));
            }
        }
        function.mode = AggFunctionMode::Final;
        function.base.args = args.into();
        function.grouping_id = 0;
    }
    middle.base.base.set_schema(Some(middle_schema));
    Ok(Some(ThreeStagePhaseAgg {
        final_agg: PhysicalPlan::HashAgg(final_agg),
        middle: Some(PhysicalPlan::HashAgg(PlanBox::new(middle))),
        partial: Some(PhysicalPlan::HashAgg(partial)),
        proj_4_partial,
        mpp,
    }))
}

/// The Expand of [`adjust_3_stage_phase_agg`] over `mpp`, and its grouping ID
/// column, which says which grouping set a row is for. It repeats every row
/// but adds no distinct values.
fn expand_4_grouping_sets(
    ctx: &AttachContext<'_>,
    grouping_sets: &GroupingSets,
    mpp: &MppTask,
) -> Result<(PhysicalExpand, Column), PlanError> {
    let child = mpp.plan().ok_or_else(|| PlanError::internal("a child task has no plan"))?;
    let stats = child.stats_info().map(|stats| {
        let mut expanded = stats.scale(1.0, 1.0);
        expanded.set_row_count(stats.row_count() * grouping_sets.len() as f64);
        Shared::new(expanded)
    });
    let mut base = BasePhysicalPlan::init(ctx.allocator, "Expand", child.query_block_offset(), stats, Vec::new());
    let mut tp = tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong);
    tp.set_flag(tp.flags() | tidb_datatype::FieldTypeFlags::UNSIGNED | tidb_datatype::FieldTypeFlags::NOT_NULL);
    let mut grouping_id_col = Column::new(ctx.column_ids()?.alloc(), tp);
    let mut schema = child.schema().cloned().unwrap_or_default();
    grouping_id_col.index = schema.columns.len() as i64;
    schema.columns.push(grouping_id_col.clone());
    base.base.set_schema(Some(schema));
    let expand = PhysicalExpand {
        base,
        grouping_id_col: Some(grouping_id_col.clone()),
        grouping_sets: grouping_sets.clone(),
        ..PhysicalExpand::default()
    };
    Ok((expand, grouping_id_col))
}

/// The partial step of [`adjust_3_stage_phase_agg`] over grouping sets: the
/// partial aggregate also groups by the grouping ID, and an aggregate that is
/// not distinct reads only the rows of its own group, through a `case when`
/// of the projection answered here.
fn adjust_partial_agg_4_grouping_sets(
    ctx: &AttachContext<'_>,
    partial: &mut PhysicalHashAgg,
    grouping_sets: &GroupingSets,
    grouping_id_col: &Column,
    mpp: &MppTask,
) -> Result<PhysicalProjection, PlanError> {
    use tidb_expr::constant::Constant;
    use tidb_expr::expr_util::{FunctionBuilder, RealFunctionBuilder};

    let child = mpp.plan().ok_or_else(|| PlanError::internal("a child task has no plan"))?;
    let mut base = BasePhysicalPlan::init(
        ctx.allocator,
        "Projection",
        child.query_block_offset(),
        child.stats_shared().cloned(),
        Vec::new(),
    );
    let mut schema = child.schema().cloned().unwrap_or_default();
    let mut exprs = tidb_expr::column::column_2_exprs(&schema.columns);

    partial.group_by_items.push(Expression::Column(grouping_id_col.clone()));
    partial.base.base.append_schema_column(grouping_id_col.clone());
    scale_stats_4_grouping_sets(partial, grouping_sets, grouping_id_col, child.stats_info(), ctx.group_ndv_skew_ratio);

    let eval_ctx = tidb_exprctx::ZonedNoColumns(tidb_datatype::SessionTimeZone::utc());
    let builder = RealFunctionBuilder::new(&eval_ctx);
    let new_function = |name: &str, tp: Option<tidb_datatype::FieldType>, args: Vec<Expression>| {
        builder.new_function(name, tp, args).map_err(|error| PlanError::internal(error.to_string()))
    };
    let untyped = || PlanError::internal("a column of a partial aggregate has no type");
    let id_type = grouping_id_col.get_static_type().cloned().ok_or_else(untyped)?;
    for function in partial.agg_funcs.iter_mut().filter(|function| !function.has_distinct) {
        let Some(arg) = function.base.args.first().cloned() else {
            return Err(PlanError::internal("a partial aggregate has no argument"));
        };
        let tp = arg.static_type().cloned().ok_or_else(untyped)?;
        let group = tidb_datatype::Datum::UInt(function.grouping_id as u64);
        let is_group = new_function(
            "eq",
            None,
            vec![
                Expression::Column(grouping_id_col.clone()),
                Expression::Constant(Constant::new(group, id_type.clone())),
            ],
        )?;
        let mut null = Constant::new_null();
        null.ret_type = Some(tidb_datatype::SharedFieldType::new(tp.clone()));
        let case_when = new_function("case", Some(tp.clone()), vec![is_group, arg, Expression::Constant(null)])?;
        let mut column = Column::new(ctx.column_ids()?.alloc(), tp);
        column.index = exprs.len() as i64;
        exprs.push(case_when);
        schema.columns.push(column.clone());
        function.base.args[0] = Expression::Column(column);
    }
    base.base.set_schema(Some(schema));
    Ok(PhysicalProjection { base, exprs, ..Default::default() })
}

/// [`attach_plan_2_task`] over an MPP task.
fn attach_plan_2_mpp_task(plan: PhysicalPlan, mpp: Box<MppTask>) -> Box<MppTask> {
    match attach_plan_2_task(plan, Task::Mpp(mpp)) {
        Task::Mpp(mpp) => mpp,
        _ => unreachable!("attachPlan2Task keeps the kind of the task"),
    }
}

/// Go sets `TiflashPreAggMode` only on the partial aggregate of a split, and
/// only when the exchange above it has partition columns.
fn set_tiflash_pre_agg_mode(ctx: &AttachContext<'_>, partial: &mut PhysicalPlan, partition_cols: &[MppPartitionColumn]) {
    if let (PhysicalPlan::HashAgg(partial), false) = (partial, partition_cols.is_empty()) {
        partial.tiflash_pre_agg_mode = ctx.tiflash_pre_agg_mode.to_owned();
    }
}

fn group_by_items(plan: &PhysicalPlan) -> &[Expression] {
    match plan {
        PhysicalPlan::HashAgg(agg) => &agg.group_by_items,
        _ => &[],
    }
}

/// Go `attach2TaskForMpp`.
fn attach2_task_for_mpp(
    ctx: &AttachContext<'_>,
    mut p: PlanBox<PhysicalHashAgg>,
    mut mpp: Box<MppTask>,
) -> Result<Task, PlanError> {
    match p.mpp_run_mode {
        AggMppRunMode::NoMpp => Ok(Task::invalid_task()),
        AggMppRunMode::Mpp1Phase => attach2_task_for_mpp_1_phase(ctx, p, mpp),
        AggMppRunMode::Mpp2Phase => {
            let mut partition_cols = p.mpp_partition_cols.clone();
            let mut plan = PhysicalPlan::HashAgg(p);
            let proj = convert_avg_for_mpp(&mut plan, ctx.column_ids()?, ctx.allocator)?;
            let (Some(mut partial), final_agg) = ctx.split_aggregate(plan, StoreType::TiFlash, true)? else {
                return Ok(Task::invalid_task());
            };
            if partition_cols.is_empty() {
                let Some(cols) = group_by_items(&final_agg).iter().map(mpp_partition_column).collect() else {
                    return Ok(Task::invalid_task());
                };
                partition_cols = cols;
            }
            set_tiflash_pre_agg_mode(ctx, &mut partial, &partition_cols);
            let mpp = attach_plan_2_mpp_task(partial, mpp);
            let prop = mpp_property(MppPartitionType::Hash, partition_cols);
            let Some(mpp) = ctx.enforce_exchanger_impl(&mpp, &prop)? else {
                return Ok(Task::invalid_task());
            };
            Ok(attach_projection(proj, attach_plan_2_task(final_agg, Task::Mpp(mpp))))
        }
        AggMppRunMode::MppTiDB => {
            let (partial, final_agg) =
                ctx.split_aggregate(PhysicalPlan::HashAgg(p), StoreType::TiFlash, false)?;
            if let Some(partial) = partial {
                mpp = attach_plan_2_mpp_task(partial, mpp);
            }
            base_attach2_task(ctx, final_agg, Task::Mpp(mpp))
        }
        AggMppRunMode::MppScalar => {
            let prop = mpp_property(MppPartitionType::SinglePartition, Vec::new());
            let need_enforce_exchanger =
                tidb_planner_property::need_enforce_exchanger(mpp.partition_type(), mpp.hash_cols(), &prop, None);
            if contains_max_min_count_agg(&p.agg_funcs) && need_enforce_exchanger {
                // They have no partial form: one phase over one partition.
                return match ctx.enforce_exchanger(&mpp, &prop)? {
                    Some(mpp) => attach2_task_for_mpp_1_phase(ctx, p, mpp),
                    None => Ok(Task::invalid_task()),
                };
            }
            if !need_enforce_exchanger {
                return attach2_task_for_mpp_1_phase(ctx, p, mpp);
            }
            // The check must see the aggregate before it is split.
            let (can_use_3_stage_agg, grouping_sets) = scale_3_stage_for_distinct_agg(
                &mut p,
                ctx.enable_3_stage_distinct_agg,
                ctx.enable_3_stage_multi_distinct_agg,
                &mut |message| {
                    if let Some(session) = ctx.session {
                        session.append_warning(message);
                    }
                },
            );
            let mut plan = PhysicalPlan::HashAgg(p);
            let proj = convert_avg_for_mpp(&mut plan, ctx.column_ids()?, ctx.allocator)?;
            let (partial, final_agg) = ctx.split_aggregate(plan, StoreType::TiFlash, true)?;
            let Some(split) =
                adjust_3_stage_phase_agg(ctx, partial, final_agg, can_use_3_stage_agg, grouping_sets, mpp)?
            else {
                return Ok(Task::invalid_task());
            };
            attach_3_stage_phase_agg(ctx, split, proj, &prop)
        }
    }
}

/// The attachments of Go's `attach2TaskForMpp` for a scalar aggregate that
/// was split: each stage over its exchange, and a projection on top.
fn attach_3_stage_phase_agg(
    ctx: &AttachContext<'_>,
    split: ThreeStagePhaseAgg,
    proj: Option<PhysicalProjection>,
    single_partition: &PhysicalProperty,
) -> Result<Task, PlanError> {
    let ThreeStagePhaseAgg { final_agg, middle, partial, proj_4_partial, mut mpp } = split;
    if let Some(proj) = proj_4_partial {
        mpp = attach_plan_2_mpp_task(PhysicalPlan::Projection(PlanBox::new(proj)), mpp);
    }
    let mut partition_cols = Vec::new();
    if let Some(mut partial) = partial {
        if middle.is_some() {
            partition_cols.extend(group_by_items(&partial).iter().filter_map(mpp_partition_column));
            set_tiflash_pre_agg_mode(ctx, &mut partial, &partition_cols);
        }
        mpp = attach_plan_2_mpp_task(partial, mpp);
    }
    if let Some(middle) = middle {
        let prop = mpp_property(MppPartitionType::Hash, partition_cols);
        // Go attaches the middle aggregate to the invalid task of a refused
        // exchange, and panics.
        let Some(exchanged) = ctx.enforce_exchanger(&mpp, &prop)? else {
            return Ok(Task::invalid_task());
        };
        mpp = attach_plan_2_mpp_task(middle, exchanged);
    }
    let Some(mpp) = ctx.enforce_exchanger(&mpp, single_partition)? else {
        return Ok(Task::invalid_task());
    };
    let proj = proj.unwrap_or_else(|| {
        let mut base = BasePhysicalPlan::init(
            ctx.allocator,
            "Projection",
            final_agg.query_block_offset(),
            final_agg.stats_shared().cloned(),
            Vec::new(),
        );
        base.base.set_schema_shared(final_agg.schema_shared().cloned());
        let exprs = final_agg.schema().map_or_else(Vec::new, |schema| tidb_expr::column::column_2_exprs(&schema.columns));
        PhysicalProjection { base, exprs, ..Default::default() }
    });
    Ok(attach_projection(Some(proj), attach_plan_2_task(final_agg, Task::Mpp(mpp))))
}

/// Go `attach2Task4PhysicalHashAgg`.
fn attach2_task_4_physical_hash_agg(
    ctx: &AttachContext<'_>,
    p: PlanBox<PhysicalHashAgg>,
    task: Task,
) -> Result<Task, PlanError> {
    match task {
        Task::Cop(mut cop) if cop.root_task_conds.is_empty() && cop.idx_merge_part_plans.is_empty() => {
            let store_type = cop.get_store_type();
            let (partial, final_agg) = ctx.split_aggregate(PhysicalPlan::HashAgg(p), store_type, false)?;
            if let Some(partial) = partial {
                push_partial_agg_to_cop(&mut cop, partial)?;
            }
            base_attach2_task(ctx, final_agg, Task::Cop(cop))
        }
        Task::Mpp(mpp) => attach2_task_for_mpp(ctx, p, mpp),
        task => base_attach2_task(ctx, PhysicalPlan::HashAgg(p), task),
    }
}

/// Go `attach2TaskForMPP4PhysicalWindow`: TiFlash's join has another schema
/// than TiDB's, so the window takes the columns of its child, then those of
/// its own functions.
fn attach2_task_for_mpp_4_physical_window(mut p: PlanBox<PhysicalWindow>, mpp: Box<MppTask>) -> Task {
    let window_func_count = p.window_func_descs.len();
    let child_schema = mpp.plan().and_then(PhysicalPlan::schema);
    if let Some(schema) = p.base.base.schema() {
        let window_columns = schema.columns[schema.columns.len() - window_func_count..].to_vec();
        let merged = tidb_expr::schema::merge_schema(child_schema, Some(&Schema::new(window_columns)));
        p.base.base.set_schema(merged);
    }
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/planner/core/CheckMPPWindowSchemaLength", |_| {
        let len = |schema: Option<&Schema>| schema.map_or(0, Schema::len);
        if len(p.base.base.schema()) != len(child_schema) + window_func_count {
            panic!("mpp physical window has incorrect schema length");
        }
    });
    attach_plan_2_task(PhysicalPlan::Window(p), Task::Mpp(mpp))
}

/// Go `attach2Task4PhysicalWindow`.
fn attach2_task_4_physical_window(
    ctx: &AttachContext<'_>,
    p: PlanBox<PhysicalWindow>,
    task: Task,
) -> Result<Task, PlanError> {
    match task {
        Task::Mpp(mpp) if p.store_tp == StoreType::TiFlash => Ok(attach2_task_for_mpp_4_physical_window(p, mpp)),
        task => base_attach2_task(ctx, PhysicalPlan::Window(p), task),
    }
}

/// Go `attach2Task4PhysicalCTEStorage`.
fn attach2_task_4_physical_cte_storage(
    ctx: &AttachContext<'_>,
    p: PlanBox<PhysicalCTEStorage>,
    task: Task,
) -> Result<Task, PlanError> {
    match task {
        task @ Task::Mpp(_) => Ok(attach_plan_2_task(PhysicalPlan::CTEStorage(p), task)),
        task => base_attach2_task(ctx, PhysicalPlan::CTEStorage(p), task),
    }
}

/// Go `attach2Task4PhysicalSequence`: when a child is not an MPP task, the
/// last child's task answers and the producers are wired elsewhere.
fn attach2_task_4_physical_sequence(
    mut p: PlanBox<PhysicalSequence>,
    mut tasks: Vec<Task>,
) -> Result<Task, PlanError> {
    let missing = || PlanError::internal("attach2_task: a child task is missing");
    if tasks.iter().any(|task| !matches!(task, Task::Mpp(_))) {
        return tasks.pop().ok_or_else(missing);
    }
    let Some(Task::Mpp(last)) = tasks.last() else {
        return Err(missing());
    };
    let (partition_type, hash_cols) = (last.partition_type(), last.hash_cols.clone());
    let stats_context = last.stats_context.clone();
    let mut children = Vec::with_capacity(tasks.len());
    let mut warnings = Vec::with_capacity(tasks.len());
    for task in tasks {
        let Task::Mpp(mut mpp) = task else { continue };
        let Some(child) = mpp.plan.take() else {
            return Ok(Task::invalid_task());
        };
        children.push(child);
        warnings.push(mpp.warnings);
    }
    p.base.set_children(children);
    let task = MppTask::new_with_hash_cols(PhysicalPlan::Sequence(p), partition_type, hash_cols, warnings);
    Ok(Task::Mpp(Box::new(task.with_stats_context(stats_context))))
}
