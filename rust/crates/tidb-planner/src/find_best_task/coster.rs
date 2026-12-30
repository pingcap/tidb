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

//! The production [`TaskCoster`]: Go `getPlanCost` over a built plan. The
//! operators' own formulas are [`crate::plan_cost_ver2`]'s, or
//! [`crate::plan_cost_ver1`]'s when the session runs cost model version 1.

use tidb_planner_costusage::CostVer2;
use tidb_planner_core_operator_physicalop::PhysicalPlan;
use tidb_planner_core_base::PlanError;
use crate::plan_cost_ver2::{CostFactorVars, CostSessionOpts, Ver2Factors};
use tidb_planner_core_operator_physicalop::task::Task;
use tidb_planner_property::task_type::TaskType;

use super::dispatch::TaskCoster;

/// The statement-local session and factor state read by cost model v2.
///
/// Go reads these values from `SessionVars` while recursively pricing the
/// selected physical-plan candidates. Keeping the snapshot beside the real
/// physical-plan coster avoids the former executor-local `Candidate` tree.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CostEnv {
    /// Go `costVer2Factors`.
    pub factors: Ver2Factors,
    /// The per-operator `tidb_opt_*_cost_factor` multipliers.
    pub cost_factors: CostFactorVars,
    /// Concurrency, quota, paging, and size variables used by the formulas.
    pub session: CostSessionOpts,
    /// Go `CostModelVersion == 1`'s factors: `Some` prices plans with
    /// `GetPlanCostVer1` (`getPlanCost`), `None` with version 2.
    pub ver1: Option<crate::plan_cost_ver1::Ver1Factors>,
}

/// The default-factor coster.
#[derive(Clone, Default)]
pub struct Ver2Coster {
    pub(crate) factors: Ver2Factors,
    pub(crate) session_factors: CostFactorVars,
    pub(crate) session: CostSessionOpts,
    /// Go `SessionVars.GetAllowPreferRangeScan()`, read by `getTableScanPenalty`.
    pub(crate) allow_prefer_range_scan: bool,
    /// Go `StatementContext.GetIndexForce()`, read by `getTableScanPenalty`.
    pub(crate) index_force: bool,
    cost_option: Option<tidb_planner_costusage::PlanCostOption>,
    /// Go `getPlanCost`'s version switch (see [`CostEnv::ver1`]).
    ver1: Option<crate::plan_cost_ver1::Ver1Factors>,
    // Go stores costs on physical nodes. EXPLAIN uses a temporary cache over
    // its immutable retained tree so child rendering reuses recursive costs.
    explain_costs: Option<std::rc::Rc<std::cell::RefCell<hashbrown::HashMap<usize, CostVer2>>>>,
    /// Go `CostFlagUseTrueCardinality`: the rows of each node of the tree
    /// being explained, by address.
    actual_rows: Option<std::rc::Rc<hashbrown::HashMap<usize, ActualRows>>>,
}

/// The rows one operator returned, from the statement's `RuntimeStatsColl`.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ActualRows {
    /// Go `getOperatorActRows`.
    pub(crate) total: f64,
    /// Go `getOperatorActRows / GetActualProbeCnt`.
    pub(crate) per_probe: f64,
}

/// Records `plan`'s tree under `probes`, Go `GetActualProbeCnt`: the product of
/// the rows every enclosing index join or apply read from its outer child
/// (`propagateProbeParents`).
fn collect_actual_rows(
    plan: &PhysicalPlan,
    probes: i64,
    stats: &dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource,
    rows: &mut hashbrown::HashMap<usize, ActualRows>,
) {
    let id = i64::from(plan.id());
    let root = stats.plan_act_rows(id);
    let total = root.or_else(|| stats.cop_runtime_info(id).map(|cop| cop.act_rows)).unwrap_or_default() as f64;
    let per_probe = if probes == 0 { 0.0 } else { (total / probes as f64).max(0.0) };
    rows.insert(std::ptr::from_ref(plan) as usize, ActualRows { total, per_probe });
    let inner_child_idx = match plan {
        PhysicalPlan::IndexJoin(_) | PhysicalPlan::IndexHashJoin(_) => plan.get_inner_child_idx(),
        PhysicalPlan::Apply(apply) => Some(apply.hash_join.inner_child_idx),
        _ => None,
    };
    for (idx, child) in plan.children().iter().enumerate() {
        let mut child_probes = probes;
        if inner_child_idx == Some(idx) {
            let outer = i64::from(plan.children()[1 - idx].id());
            child_probes *= stats
                .cop_runtime_info(outer)
                .map(|cop| cop.act_rows)
                .or_else(|| stats.plan_act_rows(outer))
                .unwrap_or(1);
        }
        collect_actual_rows(child, child_probes, stats, rows);
    }
    let pushed = match plan {
        PhysicalPlan::TableReader(reader) => vec![reader.table_plan.as_ref()],
        PhysicalPlan::IndexReader(reader) => vec![reader.index_plan.as_ref()],
        PhysicalPlan::IndexLookUpReader(reader) => vec![reader.index_plan.as_ref(), reader.table_plan.as_ref()],
        PhysicalPlan::IndexMergeReader(reader) => {
            reader.partial_plans_raw.iter().map(Some).chain([reader.table_plan.as_ref()]).collect()
        }
        PhysicalPlan::ShuffleReceiver(receiver) => vec![Some(&receiver.data_source)],
        _ => Vec::new(),
    };
    for child in pushed.into_iter().flatten() {
        collect_actual_rows(child, probes, stats, rows);
    }
}

impl TaskCoster for Ver2Coster {
    fn task_cost(&self, task: &Task) -> Result<f64, PlanError> {
        let cost = match task {
            Task::Root(_) => task
                .plan()
                .map_or(f64::MAX, |plan| self.get_plan_cost(plan, TaskType::Root, None).value()),
            Task::Mpp(_) => task
                .plan()
                .map_or(f64::MAX, |plan| self.get_plan_cost(plan, TaskType::Mpp, None).value()),
            Task::Cop(cop) => match (&cop.index_plan, &cop.table_plan) {
                // Go `getTaskPlanCost` handles an index lookup specially: only
                // the index side until it is finished, then both sides (the
                // table side through `getPlanCost(cop.TablePlan, ...)`,
                // without `isChildOfINL`).
                (Some(index), Some(table)) if cop.index_plan_finished => {
                    tidb_planner_costusage::sum_cost_ver2(&[
                        self.get_plan_cost(index, TaskType::CopMultiRead, None),
                        self.get_plan_cost(table, TaskType::CopMultiRead, None),
                    ])
                    .value()
                }
                (Some(index), Some(_)) => self.get_plan_cost(index, TaskType::CopMultiRead, None).value(),
                _ => {
                    // Go: "TiFlash can run cop task as well, check whether this
                    // cop task will run on TiKV or TiFlash."
                    let mut task_type = TaskType::CopSingleRead;
                    if let Some(table) = cop.table_plan.as_ref() {
                        let mut leaf = table;
                        while let Some(child) = leaf.children().first() {
                            leaf = child;
                        }
                        if let PhysicalPlan::TableScan(scan) = leaf {
                            if scan.store_type == tidb_kv::store_type::StoreType::TiFlash {
                                task_type = TaskType::Mpp;
                            }
                        }
                    }
                    let partial_cost = || {
                        cop.idx_merge_part_plans
                            .iter()
                            .map(|partial| self.get_plan_cost(partial, task_type, None).value())
                            .sum::<f64>()
                    };
                    match task.plan() {
                        // Go: "t.plan() == nil in index merge COP case, it
                        // means indexPlanFinished is false".
                        None => partial_cost(),
                        Some(plan) => {
                            let index_partial_cost = if cop.index_plan_finished && !cop.idx_merge_part_plans.is_empty() {
                                partial_cost()
                            } else {
                                0.0
                            };
                            self.get_plan_cost(plan, task_type, None).value() + index_partial_cost
                        }
                    }
                }
            },
        };
        Ok(cost)
    }
}

impl Ver2Coster {
    /// Cost native tasks with the current optimizer session options.
    #[must_use]
    pub fn new(
        factors: Ver2Factors,
        session_factors: CostFactorVars,
        session: CostSessionOpts,
    ) -> Self {
        Self {
            factors,
            session_factors,
            session,
            allow_prefer_range_scan: tidb_vardef::defaults::DEF_OPT_PREFER_RANGE_SCAN,
            index_force: false,
            cost_option: None,
            ver1: None,
            explain_costs: None,
            actual_rows: None,
        }
    }

    /// Builds the physical-plan coster from one statement's session snapshot.
    #[must_use]
    pub fn from_env(env: &CostEnv) -> Self {
        Self {
            factors: env.factors.clone(),
            session_factors: env.cost_factors.clone(),
            session: env.session.clone(),
            allow_prefer_range_scan: tidb_vardef::defaults::DEF_OPT_PREFER_RANGE_SCAN,
            index_force: false,
            cost_option: None,
            ver1: env.ver1.clone(),
            explain_costs: None,
            actual_rows: None,
        }
    }

    /// The cost model of the statement `ctx` belongs to.
    #[must_use]
    pub fn of_statement(ctx: &tidb_sessionctx::StmtContext) -> Self {
        Self::from_env(crate::stmt_ctx::PlannerStmtCtx::optimizer_cost_env(ctx))
            .with_scan_penalty_vars(ctx.get_allow_prefer_range_scan(), ctx.get_index_force())
    }

    /// The statement's `tidb_opt_prefer_range_scan` and `StmtCtx.IndexForce`,
    /// which Go's `getTableScanPenalty` reads at cost time.
    #[must_use]
    pub fn with_scan_penalty_vars(mut self, allow_prefer_range_scan: bool, index_force: bool) -> Self {
        self.allow_prefer_range_scan = allow_prefer_range_scan;
        self.index_force = index_force;
        self
    }

    /// Cache costs while rendering one immutable retained plan forest.
    /// Create a fresh coster for each EXPLAIN; do not reuse it after the forest
    /// is changed or dropped. Node addresses preserve identity across readers.
    #[must_use]
    pub fn with_explain_cache(mut self) -> Self {
        self.explain_costs = Some(Default::default());
        self
    }

    /// Prices one physical plan with the same recursive operator dispatch the
    /// volcano task comparison uses. The standalone physical-plan API has no
    /// session owner in Rust, so callers that have a statement snapshot use
    /// [`Self::from_env`] first; the default constructor retains Go's default
    /// factor/session values for detached plans and unit tests.
    #[must_use]
    pub fn plan_cost(
        &self,
        plan: &PhysicalPlan,
        task_type: TaskType,
        is_child_of_inl: bool,
    ) -> CostVer2 {
        self.get_plan_cost(plan, task_type, Some(is_child_of_inl))
    }

    /// The cost option the coster traces under, when tracing.
    pub fn cost_option(&self) -> Option<&tidb_planner_costusage::PlanCostOption> {
        self.cost_option.as_ref()
    }

    /// `CostFlagRecalculate` bypasses a plan's cached cost.
    pub(crate) fn recalculates(&self) -> bool {
        self.cost_option().is_some_and(|option| {
            tidb_planner_costusage::has_cost_flag(
                option.cost_flag(),
                tidb_planner_costusage::COST_FLAG_RECALCULATE,
            )
        })
    }

    /// Go `getPlanCost` under `EXPLAIN FORMAT='cost_trace'` (`trace`): every
    /// cost keeps the formula it was computed by.
    #[must_use]
    pub fn with_cost_trace(self, trace: bool) -> Self {
        if !trace {
            return self;
        }
        let mut option = tidb_planner_costusage::PlanCostOption::new();
        option.with_cost_flag(tidb_planner_costusage::COST_FLAG_TRACE);
        self.with_cost_option(option)
    }

    /// Pins Go's `PlanCostOption` for every pricing this coster performs.
    pub fn with_cost_option(mut self, option: tidb_planner_costusage::PlanCostOption) -> Self {
        self.cost_option = Some(option);
        self
    }

    /// Go `getCardinality`. Version 2 reads a non-positive estimate as one
    /// row: 0 est-row can lead to 0 operator cost which makes plan choice
    /// unstable.
    pub(crate) fn get_cardinality(&self, plan: &PhysicalPlan) -> f64 {
        match self.actual_rows(plan) {
            Some(actual) => actual.per_probe,
            None if self.ver1.is_some() => plan.stats_count().unwrap_or(0.0),
            None => plan.stats_count().filter(|rows| *rows > 0.0).unwrap_or(1.0),
        }
    }

    /// What `plan` returned, when the coster prices by true cardinality.
    pub(crate) fn actual_rows(&self, plan: &PhysicalPlan) -> Option<ActualRows> {
        let rows = self.actual_rows.as_ref()?;
        Some(rows.get(&(std::ptr::from_ref(plan) as usize)).copied().unwrap_or_default())
    }

    /// Prices `root` by the rows its operators returned (Go
    /// `CostFlagUseTrueCardinality`), so the coster serves this tree alone.
    #[must_use]
    pub fn with_actual_rows(
        mut self,
        root: &PhysicalPlan,
        stats: &dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource,
    ) -> Self {
        let mut rows = hashbrown::HashMap::new();
        collect_actual_rows(root, 1, stats, &mut rows);
        self.actual_rows = Some(std::rc::Rc::new(rows));
        self
    }

    /// Go `getPlanCost`, each operator's cost computed once.
    /// `is_child_of_inl` is Go's variadic `isChildOfINL`.
    pub(crate) fn get_plan_cost(&self, plan: &PhysicalPlan, task_type: TaskType, is_child_of_inl: Option<bool>) -> CostVer2 {
        // Go `GetPlanCostVer2`: "if p.PlanCostInit && !hasCostFlag(option.CostFlag,
        // CostFlagRecalculate) { return p.PlanCostVer2 }". A plan costed while it
        // was enumerated keeps that cost, so an operator injected afterwards
        // (`InjectExtraProjection`) is priced against its children but never
        // adds to its ancestors' displayed cost.
        if !self.recalculates() {
            if let Some(cost) = plan.base().plan_cost_ver2.get() {
                return cost;
            }
        }
        let key = std::ptr::from_ref(plan) as usize;
        if let Some(cache) = &self.explain_costs {
            if let Some(cost) = cache.borrow().get(&key) {
                return cost.clone();
            }
        }
        // Go `getPlanCost`: version 1 unless the session runs version 2.
        let cost = match &self.ver1 {
            Some(factors) => tidb_planner_costusage::cost_ver2_of_value(self.get_plan_cost_ver1(plan, task_type, factors)),
            None => self.get_plan_cost_ver2(plan, task_type, is_child_of_inl),
        };
        if let Some(cache) = &self.explain_costs {
            cache.borrow_mut().insert(key, cost.clone());
        }
        // Go: "p.PlanCostVer2 = ...; p.PlanCostInit = true", on every pricing,
        // so a cop task priced by `getTaskPlanCost` keeps that cost when the
        // reader built from it prices it again.
        plan.base().plan_cost_ver2.set(cost.clone());
        cost
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_planner_core_operator_physicalop::{
        BasePhysicalPlan, PhysicalCTE, PhysicalPlan, PointGetPlan, PhysicalTableDual,
        PhysicalUnionAll,
    };
    use tidb_planner_core_base::PlanIdAllocator;
    use tidb_planner_property::stats_info::StatsInfo;
    use tidb_datatype::{FieldType, FieldTypeCode};
    use tidb_expr::column::Column;
    use tidb_expr::schema::Schema;

    fn point(id: i32, access_cols: bool) -> PhysicalPlan {
        let mut base = BasePhysicalPlan::with_id(id, "Point_Get", 0);
        base.base.set_stats(Some(StatsInfo::new(1.0, [])));
        let column = Column::new(id.into(), FieldType::new(FieldTypeCode::LongLong));
        base.base
            .set_schema(Some(Schema::new(vec![column.clone()])));
        PhysicalPlan::PointGet(tidb_planner_core_operator_physicalop::PlanBox::new(PointGetPlan {
            masking_exprs: None,
            base,
            lock: false,
            table_id: i64::from(id),
            tbl_info: None,
            partition: None,
            index_id: None,
            access_cols: access_cols.then_some(tidb_planner_core_operator_physicalop::PointAccessCols::Row(std::sync::Arc::new(vec![column]))),
            ranges: Vec::new(),
            range_rebuild: None,
            select_lock: None,
            exec_memo: Default::default(),
        }))
    }

    fn root(plan: PhysicalPlan) -> Task {
        let mut task = tidb_planner_core_operator_physicalop::task::RootTask::default();
        task.set_plan(plan);
        Task::Root(task)
    }

    #[test]
    fn explain_cache_retains_reader_context_without_repricing_children() {
        let mut base = BasePhysicalPlan::with_id(1, "TableScan", 0);
        base.base.set_stats(Some(StatsInfo::new(100.0, [])));
        base.base.set_schema(Some(Schema::new(vec![Column::new(
            1, FieldType::new(FieldTypeCode::LongLong),
        )])));
        let scan = PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableScan {
            base,
            ..Default::default()
        }));
        let plan = PhysicalPlan::TableReader(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableReader {
            table_plan: Some(scan),
            ..Default::default()
        }));
        let coster = Ver2Coster::default().with_explain_cache();
        let root_cost = coster.plan_cost(&plan, TaskType::Root, false).value();
        let PhysicalPlan::TableReader(reader) = &plan else { unreachable!() };
        let scan = reader.table_plan.as_ref().unwrap();
        let scan_key = std::ptr::from_ref(scan) as usize;
        let cached = coster.explain_costs.as_ref().unwrap().borrow()[&scan_key].value();
        assert_eq!(coster.plan_cost(scan, TaskType::Root, false).value(), cached);
        assert_eq!(coster.explain_costs.as_ref().unwrap().borrow().len(), 2);
        assert_eq!(root_cost, Ver2Coster::default().plan_cost(&plan, TaskType::Root, false).value());
    }

    #[test]
    fn enumeration_costs_stay_on_the_plan_until_recalculation() {
        let allocator = PlanIdAllocator::new();
        let mut union_base = BasePhysicalPlan::new(&allocator, "Union", 0);
        union_base.set_children(vec![point(3, true), point(4, true)]);
        let mut union = PhysicalPlan::UnionAll(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalUnionAll {
            base: union_base,
            mpp: false,
        }));
        let coster = Ver2Coster::default();
        let priced = coster.plan_cost(&union, TaskType::Root, false).value();
        let recorded = union.base().plan_cost_ver2.get().expect("recorded cost").value();
        assert_eq!(recorded, priced);
        assert!(recorded > 0.0);
        // Go `GetPlanCostVer2`: an operator put under it after enumeration
        // (`InjectExtraProjection`) does not move the cost EXPLAIN shows.
        union.base_mut().children_mut()[1] = point(5, false);
        assert_eq!(coster.plan_cost(&union, TaskType::Root, false).value(), recorded);
        let recalculated = coster
            .with_cost_option(
                *tidb_planner_costusage::PlanCostOption::new()
                    .with_cost_flag(tidb_planner_costusage::COST_FLAG_RECALCULATE),
            )
            .plan_cost(&union, TaskType::Root, false)
            .value();
        assert_ne!(recalculated, recorded);
    }

    /// Go `getTaskPlanCost`: a single-read cop task whose leaf is a TiFlash
    /// scan is priced as `MppTaskType`, and its operators keep that cost.
    #[test]
    fn tiflash_cop_task_is_priced_as_mpp() {
        let mut base = BasePhysicalPlan::with_id(1, "TableScan", 0);
        base.base.set_stats(Some(StatsInfo::new(100.0, [])));
        base.base.set_schema(Some(Schema::new(vec![Column::new(
            1, FieldType::new(FieldTypeCode::LongLong),
        )])));
        let scan = || {
            let mut topn_base = BasePhysicalPlan::with_id(2, "TopN", 0);
            topn_base.base.set_stats(Some(StatsInfo::new(10.0, [])));
            topn_base.base.set_schema_shared(base.base.schema_shared().cloned());
            topn_base.set_children(vec![PhysicalPlan::TableScan(
                tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableScan {
                    base: base.clone(),
                    store_type: tidb_kv::store_type::StoreType::TiFlash,
                    ..Default::default()
                }),
            )]);
            PhysicalPlan::TopN(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTopN {
                base: topn_base,
                count: 10,
                ..Default::default()
            }))
        };
        let coster = Ver2Coster::default();
        let cop = Task::Cop(Box::new(tidb_planner_core_operator_physicalop::task::CopTask {
            table_plan: Some(scan()),
            index_plan_finished: true,
            ..Default::default()
        }));
        let cost = coster.task_cost(&cop).unwrap();
        assert_eq!(cost, Ver2Coster::default().plan_cost(&scan(), TaskType::Mpp, false).value());
        assert_ne!(cost, Ver2Coster::default().plan_cost(&scan(), TaskType::CopSingleRead, false).value());
    }

    /// Go `getTaskPlanCost` prices an index-lookup cop task's row-id scan
    /// without `isChildOfINL` and the scan keeps that cost (`PlanCostInit`),
    /// so the `IndexLookUpReader` later built from the task reuses it instead
    /// of the row-id formula, which skips the `MinNumRows` clamp.
    #[test]
    fn index_lookup_reader_reuses_the_cop_task_cost_of_its_table_side() {
        fn scan(index: bool) -> PhysicalPlan {
            let mut base = BasePhysicalPlan::with_id(if index { 1 } else { 2 }, "Scan", 0);
            base.base.set_stats(Some(StatsInfo::new(0.5, [])));
            base.base.set_schema(Some(Schema::new(vec![Column::new(
                1, FieldType::new(FieldTypeCode::LongLong),
            )])));
            if index {
                PhysicalPlan::IndexScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalIndexScan {
                    base,
                    ..Default::default()
                }))
            } else {
                PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableScan {
                    base,
                    ..Default::default()
                }))
            }
        }
        fn reader(index: PhysicalPlan, table: PhysicalPlan) -> PhysicalPlan {
            PhysicalPlan::IndexLookUpReader(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalIndexLookUpReader {
                index_plan: Some(index),
                table_plan: Some(table),
                ..Default::default()
            }))
        }
        let coster = Ver2Coster::default();
        let cop = Task::Cop(Box::new(tidb_planner_core_operator_physicalop::task::CopTask {
            index_plan: Some(scan(true)),
            table_plan: Some(scan(false)),
            index_plan_finished: true,
            ..Default::default()
        }));
        coster.task_cost(&cop).unwrap();
        let Task::Cop(cop) = cop else { unreachable!() };
        let table = cop.table_plan.unwrap();
        let task_priced = table.base().plan_cost_ver2.get().expect("priced by the task").value();
        let row_id_priced = coster.plan_cost(&scan(false), TaskType::CopMultiRead, true).value();
        assert_ne!(task_priced, row_id_priced);

        let from_task = reader(cop.index_plan.unwrap(), table);
        let fresh = reader(scan(true), scan(false));
        let from_task_cost = coster.plan_cost(&from_task, TaskType::Root, false).value();
        let fresh_cost = coster.plan_cost(&fresh, TaskType::Root, false).value();
        let PhysicalPlan::IndexLookUpReader(built) = &from_task else { unreachable!() };
        let table = built.table_plan.as_ref().unwrap();
        assert_eq!(table.base().plan_cost_ver2.get().unwrap().value(), task_priced);
        assert_ne!(from_task_cost, fresh_cost);
    }

    #[test]
    fn merge_cop_cost_follows_index_and_table_phases() {
        let coster = Ver2Coster::default();
        let partial = point(1, true);
        let table = point(2, true);
        let partial_cost = coster.get_plan_cost(&partial, TaskType::CopSingleRead, None).value();
        let table_cost = coster.get_plan_cost(&table, TaskType::CopSingleRead, None).value();
        assert!(partial_cost > 0.0 && table_cost > 0.0);
        let mut cop = tidb_planner_core_operator_physicalop::task::CopTask {
            idx_merge_part_plans: vec![partial.clone(), partial],
            table_plan: Some(table),
            ..Default::default()
        };
        // Go getTaskPlanCost handles a nil live plan as unfinished merge:
        // all partial work counts, while table work starts in the next phase.
        assert!(cop.plan().is_none());
        assert_eq!(
            coster.task_cost(&Task::Cop(Box::new(cop.clone()))).unwrap(),
            2.0 * partial_cost
        );
        cop.finish_index_plan();
        assert_eq!(
            coster.task_cost(&Task::Cop(Box::new(cop))).unwrap(),
            2.0 * partial_cost + table_cost
        );
    }

    #[test]
    fn package_specific_ver2_operators_use_their_go_cost_bodies() {
        let coster = Ver2Coster::default();
        let fast = coster
            .task_cost(&root(point(1, false)))
            .expect("fast point plan cost");
        let point_cost = coster
            .task_cost(&root(point(2, true)))
            .expect("optimizer point plan cost");
        assert_eq!(fast, 0.0);
        assert!(point_cost > 0.0);

        let allocator = PlanIdAllocator::new();
        let mut union_base = BasePhysicalPlan::new(&allocator, "Union", 0);
        union_base.set_children(vec![point(3, true), point(4, true)]);
        let union = PhysicalPlan::UnionAll(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalUnionAll {
            base: union_base,
            mpp: false,
        }));
        let union_cost = coster.task_cost(&root(union)).expect("union-all cost");
        assert!((union_cost - point_cost * 2.0 / 5.0).abs() < 1e-9);

        let mut cte_base = BasePhysicalPlan::new(&allocator, "CTE", 0);
        cte_base.base.set_stats(Some(StatsInfo::new(10.0, [])));
        cte_base.base.set_schema(Some(Schema::new(vec![Column::new(
            10,
            FieldType::new(FieldTypeCode::LongLong),
        )])));
        let cte = PhysicalPlan::CTE(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalCTE {
            base: cte_base,
            seed_plan: PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(PhysicalTableDual {
                base: BasePhysicalPlan::new(&allocator, "TableDual", 0),
                row_count: 0,
            })),
            recur_plan: None,

            cte_as_name: String::new(),
            cte_name: String::new(),

            cte: std::sync::Arc::new(tidb_goruntime::sync::RwLock::new(
                tidb_planner_core_operator_logicalop::cte::CteClass {
                    id_for_storage: 1,
                    is_distinct: false,
                    has_limit: false,
                    limit_beg: 0,
                    limit_end: 0,
                    ..Default::default()
                },
            )),
        }));
        let cte_cost = coster.task_cost(&root(cte)).expect("cte cost");
        assert!(cte_cost > 0.0);

        let mut option = tidb_planner_costusage::PlanCostOption::new();
        option.with_cost_flag(tidb_planner_costusage::COST_FLAG_TRACE);
        let detached = point(5, true);
        // Go `GetPlanCostVer2` on a detached plan: the default factors.
        let traced =
            Ver2Coster::default().with_cost_option(option).plan_cost(&detached, TaskType::Root, false);
        assert!(traced.trace().is_some());
    }
}
