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

//! The GENERAL `findBestTask` dispatcher: Go's volcano search over
//! `(logical operator, required property)` for the whole ported operator
//! set, not only joins.
//!
//! Go sources, ported body by body:
//! * `findBestTask` (`pkg/planner/core/find_best_task.go:605`) — the
//!   memoized entry: the task-map lookup, the non-root task-type gate, the
//!   un-enforced exhaust, the enforcer branch re-exhausting under the empty
//!   property, and the two-pass enumeration.
//! * `enumeratePhysicalPlans4Task` (`:112`) and its helper (`:156`) — the
//!   candidate loop: plan every child under the candidate's child property,
//!   attach, convert to root, enforce.
//! * `compareTaskCost` (`:479`) / `getTaskPlanCost` (`:498`) — an invalid
//!   task prices at `MaxFloat64` and never wins; pricing itself arrives
//!   through [`TaskCoster`], which keeps cost inputs at the dispatch boundary:
//!   the cost formulas live in [`crate::plan_cost_ver2`] but the profile
//!   inputs are the caller's.
//!
//! # Narrowings, each naming its Go symbol
//!
//! * `checkOpSelfSatisfyPropTaskTypeRequirement` and the MPP property
//!   fields the enforcer branch resets: no TiFlash tier.
//! * The task map is keyed by the property's ESSENTIAL fields
//!   ([`task_key`]) per plan id, standing in for Go's `prop.HashCode()`
//!   over fields this port does not carry.
//!
//! # Operator routing
//!
//! Go gives some operators their own `findBestTask` override instead of an
//! exhaust: the dual, the CTE table, and the two shows are born directly in
//! root tasks. [`find_best_task`] routes them to those ported bodies first,
//! exactly as Go's function-pointer wiring does. `DataSource` and
//! `LogicalMemTable` use their own source-specific task builders.
//! Joins refuse toward [`crate::find_best_task`]'s own specialized search,
//! which owns candidate enumeration for them.

use tidb_planner_property::stats_info::HistCollExt as _;
use hashbrown::{HashMap, HashSet};

use tidb_planner_core_operator_physicalop::enforce::enforce_property_in;
use tidb_planner_core_operator_logicalop::LogicalPlan;
use tidb_planner_core_operator_physicalop::{self, PhysicalPlan};
use tidb_planner_property::PhysicalProperty;
use tidb_planner_core_base::{PlanError, PlanIdAllocator};
use tidb_planner_core_operator_physicalop::task::Task;
use tidb_planner_property::task_type::TaskType;
use tidb_planner_cardinality::derive_stats::{ScaleByExpectCnt, StatsInfoScale};

/// Go `getTaskPlanCost`'s pricing half: what a built task costs.
///
/// Cost formulas are in [`crate::plan_cost_ver2`], while row counts and factor
/// profiles are supplied by the caller.
pub trait TaskCoster {
    /// The task's plan cost; called only on VALID tasks — the invalid-task
    /// `MaxFloat64` arm is [`compare_task_cost`]'s own, as in Go.
    fn task_cost(&self, task: &Task) -> Result<f64, PlanError>;
}

/// Go `compareTaskCost` (`find_best_task.go:479`): whether `cur` beats
/// `best`. An invalid current task never wins; an invalid best always
/// loses; otherwise strictly-lower cost wins.
pub fn compare_task_cost(
    coster: &dyn TaskCoster,
    cur: &Task,
    best: &Task,
) -> Result<bool, PlanError> {
    // Go prices both tasks (`getTaskPlanCost`) before it looks at their
    // validity, so the first candidate a search meets is priced too.
    let cur_cost = (!cur.invalid()).then(|| coster.task_cost(cur)).transpose()?;
    let best_cost = (!best.invalid()).then(|| coster.task_cost(best)).transpose()?;
    match (cur_cost, best_cost) {
        (None, _) => Ok(false),
        (_, None) => Ok(true),
        (Some(cur), Some(best)) => Ok(cur < best),
    }
}

/// Everything one search shares: the id allocator the built operators draw
/// from, the coster, the NDV skew ratio the stats scaling reads, and Go's
/// per-operator task map.
pub struct DispatchContext<'a> {
    /// Published expression policy used throughout physical task attachment.
    pub expr_pushdown_blacklist: tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    /// Session inputs to Go's histogram cardinality estimators.
    pub estimator_options: tidb_planner_cardinality::row_count_estimator::EstimatorOptions,
    /// Session controls for Go's correlated scan-limit estimator.
    pub correlation_options: tidb_planner_cardinality::cross_estimation::CorrelationOptions,
    /// The plan id allocator for built physical operators.
    pub allocator: &'a PlanIdAllocator,
    /// The pricing seam.
    pub coster: &'a dyn TaskCoster,
    /// The `tidb_opt_scale_ndv_skew_ratio` the NDV scaling reads; 1.0 is Go's default.
    pub skew_ratio: f64,
    /// Session range memory limit used during initial access-path construction.
    pub range_max_size: i64,
    /// Go `SessionVars.SelectivityFactor`, the pseudo estimator's starting
    /// factor (`tidb_opt_selectivity_factor`).
    pub selectivity_factor: f64,
    /// Statement warning and plan-cache fallback state.
    pub range_fallback_handler: Option<&'a tidb_context::RangeFallbackHandler>,
    /// Go `StmtCtx.MemTracker`, which `indexJoinPathBuildTmpRange` charges.
    pub stmt_mem_tracker: Option<std::sync::Arc<tidb_memory::Tracker>>,
    /// Statement parameter values, warnings and coercion settings used by ranger.
    pub expression_evaluator: &'a tidb_ranger::points::ExpressionEvaluator<'a>,
    /// Go `recordUsedItemStatsStatus`'s statement: the physical phase's
    /// cardinality estimates record every statistics item they read, as Go's
    /// `cardinality` calls do.
    pub used_stats_recorder: Option<&'a dyn tidb_planner_core_operator_logicalop::plan_context::UsedStatsRecorder>,
    /// Go `SessionVars.OptOrderingIdxSelRatio`, used by the ordered LIMIT
    /// row-count adjustment for table and index scans.
    pub ordering_index_selectivity_ratio: f64,
    /// Go `SessionVars.IndexJoinMaxScanRowsRatio`: index joins whose scan
    /// volume against a hash join's reaches it are pruned (0 disables).
    pub index_join_max_scan_rows_ratio: f64,
    /// Go `SessionVars.OptOrderingIdxSelThresh`, which can disable expected-
    /// count adjustment when any datasource path is sufficiently selective.
    pub ordering_index_selectivity_threshold: f64,
    /// Go `SessionVars.AllowProjectionPushDown`, used when Projection
    /// enumerates its TiKV coprocessor candidate.
    pub allow_projection_push_down: bool,
    /// Go `SessionVars.AllowDistinctAggPushDown`: a DISTINCT aggregate
    /// prefers its cop candidate (`applyLogicalAggregationHint`) and a
    /// stream aggregate skips the orders its distinct args do not meet.
    pub allow_distinct_agg_push_down: bool,
    /// Go fix-control 56318, which enables the heavy-function TopN rewrite.
    pub heavy_function_optimize: bool,
    /// Go `SessionVars.EnableINLJoinInnerMultiPattern`
    /// (`tidb_enable_inl_join_inner_multi_pattern`, default ON): whether
    /// Selection, Projection, an inner-type Join, or a matching Aggregation
    /// may sit between an index join's inner `DataSource` and the join
    /// itself. Read by [`admits_index_join_inner_child_pattern`].
    pub enable_inl_join_inner_multi_pattern: bool,
    /// Go `SessionVars.LimitPushDownThreshold`, used by TopN's normal
    /// coprocessor preference. A physical Limit always prefers cop.
    pub limit_push_down_threshold: u64,
    /// Go `SessionVars.EnablePaging`. Reader costing writes the selected
    /// paging mode back onto `PhysicalIndexLookUpReader`.
    pub enable_paging: bool,
    /// Go `SessionVars.HashJoinConcurrency()`, stamped onto every hash-join
    /// candidate by `NewPhysicalHashJoin`.
    pub hash_join_concurrency: usize,
    /// Go `SessionVars.InRestrictedSQL`, which the test failpoints skip.
    pub in_restricted_sql: bool,
    /// Go `StmtCtx.InExplainStmt && !StmtCtx.InExplainAnalyzeStmt`: a plain
    /// EXPLAIN, which never executes the plan it builds.
    pub in_plain_explain: bool,
    /// Resolved session settings for the shuffle rewrite.
    pub shuffle_options: crate::shuffle_optimize::ShuffleOptions,
    /// Go `SessionVars.RiskGroupNDVSkewRatio` for cardinality estimates.
    pub group_ndv_skew_ratio: f64,
    /// Go `SessionVars.UseHashJoinV2`; see `CostSessionOpts::use_hash_join_v2`.
    pub use_hash_join_v2: bool,
    /// Go `SessionVars.DisableHashJoin` (`tidb_opt_enable_hash_join` off),
    /// which `ShouldSkipHashJoin` reads.
    pub disable_hash_join: bool,
    /// Go `SessionVars.MemQuotaApplyCache`, used by
    /// `exhaustPhysicalPlans4LogicalApply` after estimating the correlated
    /// value hit ratio.
    pub apply_cache_capacity: i64,
    /// Go Fix44855's separate NDV upper bound, disabled by default.
    pub index_join_row_count_upper_bound: bool,
    /// Go Fix44855's rows-after-access floor for a probe whose ranges use
    /// only some of the join keys (19a41f0d4a3), enabled unless the fix is
    /// explicitly OFF.
    pub index_join_access_rows_floor: bool,
    /// Whether normal optimization may convert scans to PointGet/BatchPointGet.
    /// Go fix 52592 disables both conversions when enabled by the session.
    pub enable_point_get_conversion: bool,
    /// Go `fixcontrol.Fix45132`: the row-count ratio at which skyline pruning
    /// prefers one access path over another, for DataSource and IndexJoin
    /// inner paths alike. A non-positive value disables the empirical rule,
    /// matching Go's fix-control getter.
    pub index_join_skyline_threshold: f64,
    /// Go `SessionVars.RangeMaxCount`, read by `compareEqOrIn`.
    pub range_max_count: i64,
    /// Go `SessionVars.IsMPPAllowed()`, which controls MPP candidates.
    pub mpp_allowed: bool,
    /// Go `SessionVars.IsTiFlashCopBanned()`.
    pub tiflash_cop_banned: bool,
    /// Go `SessionVars.TiFlashFastScan`.
    pub tiflash_fast_scan: bool,
    /// Go `SessionVars.EnableLateMaterialization`
    /// (`tidb_opt_enable_late_materialization`).
    pub enable_late_materialization: bool,
    /// Go `config.GetGlobalConfig().DisaggregatedTiFlash`.
    pub disaggregated_tiflash: bool,
    /// Go `SessionVars.AllowBatchCop`.
    pub allow_batch_cop: i64,
    /// Go `SessionVars`' MPP join switches.
    pub mpp_join: crate::plan_cost_ver2::MppJoinSession,
    /// Go `SCtx().GetMPPClient().GetMPPStoreCount()`.
    pub get_mpp_store_count: &'a dyn Fn() -> Result<usize, String>,
    /// Go `GetIsolationReadEngines()` holds TiFlash.
    pub tiflash_in_isolation_read: bool,
    /// Go `StmtCtx.TiFlashEngineRemovedDueToStrictSQLMode`.
    pub tiflash_engine_removed_due_to_strict_sql_mode: bool,
    /// Go `SessionVars.EnableChunkRPC`, which `GetAvgRowSize` reads.
    pub enable_chunk_rpc: bool,
    /// Go `SessionVars.EnableSkewDistinctAgg`, which disables one-phase MPP
    /// aggregation so skew-aware distinct rewrites can retain their exchange.
    pub enable_skew_distinct_agg: bool,
    /// Go `SessionVars.Enable3StageDistinctAgg`.
    pub enable_3_stage_distinct_agg: bool,
    /// Go `SessionVars.Enable3StageMultiDistinctAgg`.
    pub enable_3_stage_multi_distinct_agg: bool,
    /// Go `SessionVars.TiFlashPreAggMode`.
    pub tiflash_pre_agg_mode: String,
    /// Go `SessionVars.IsPartialOrderedIndexForTopNEnabled`.
    pub partial_ordered_index_for_topn: bool,
    /// Go SessionVars.OptPrefixIndexSingleScan.
    pub opt_prefix_index_single_scan: bool,
    /// Go `SessionVars.EnableSkipScan` (`tidb_opt_enable_skip_scan`), read
    /// through [`Self::get_enable_skip_scan`] as Go's `GetEnableSkipScan`.
    pub enable_skip_scan: bool,
    /// Go `SessionVars.SQLMode.HasOnlyFullGroupBy()`.
    pub only_full_group_by: bool,
    /// Go `StmtCtx.DisableSkipScan`.
    pub disable_skip_scan: bool,
    /// Go `SessionVars.TxnCtx.IsExplicit`.
    pub txn_is_explicit: bool,
    /// Go `SessionVars.GetIsolationReadEngines()`.
    pub isolation_read: crate::access_path::IsolationRead,
    /// Statement-context sink for Go's enforced-MPP refusal warnings.
    pub mpp_warning_sink: Option<&'a dyn tidb_planner_core_operator_physicalop::enforce::MppWarningSink>,
    /// Go `StmtCtx.SetSkipPlanCache` for decisions physical optimization
    /// makes; `None` drops them.
    pub plan_cache_marker: Option<&'a dyn tidb_planner_core_base::PlanCacheMarker>,
    /// Go `ExprCtx.IsUseCache()`: the statement is planned for the plan cache.
    pub use_plan_cache: bool,
    /// Go fix control 44830: the wider safe Batch/PointGet shapes.
    pub fix_44830: bool,
    /// Go `SessionVars.GetAllowPreferRangeScan()` (`tidb_opt_prefer_range_scan`,
    /// default ON): under unreliable statistics a range-scan path carrying an
    /// `=`/`IN` prefix wins over a full table scan even when its estimated
    /// cost is higher.
    pub prefer_range_scan: bool,
    /// Go fix control 52869 (default false): `skylinePruning`'s
    /// `preferMerge`.
    pub prefer_index_merge_by_fix_control: bool,
    /// Go `exploreEnforcedPlan`: fix control 46177, default true.
    pub explore_enforced_plan: bool,
    /// Go `BaseLogicalPlan.taskMap`, keyed by the logical plan object and
    /// property. Numeric plan IDs are explain identities and are deliberately
    /// shared by static-partition DataSource copies.
    /// The key is the plan's address followed by the property's hash code.
    task_map: HashMap<Box<[u8]>, Task>,
    /// The reused buffer a task-map key is encoded into for the lookup.
    task_key: Vec<u8>,
    /// Go `buildPhysPlanPartInfo(ds)` by data source object: every property
    /// asked of one data source shares the value.
    part_infos: Vec<(usize, std::sync::Arc<tidb_planner_core_operator_physicalop::PhysPlanPartInfo>)>,
    /// Go AccessPath.ForcePartialOrder survives the partial candidate search.
    /// DataSource object identity keeps separate table occurrences independent.
    forced_partial_order_paths: HashSet<(usize, i64)>,
    /// Aggregations and joins whose conflicting hints were already reset: Go
    /// clears `PreferAggType` / `PreferJoinType` on the first exhaust, so it
    /// warns once and nothing reads the hints afterwards.
    hint_reset_plans: std::cell::RefCell<HashSet<i32>>,
    /// Go `SessionVars.AllocPlanColumnID`: the column-id allocator the
    /// aggregate partial/final split draws fresh columns from. `None` keeps
    /// pre-split searches working; a search that can push aggregates sets it
    /// through [`DispatchContext::with_column_ids`].
    pub column_ids: Option<&'a tidb_planner_core_base::ColumnIdAllocator>,
}

impl<'a> DispatchContext<'a> {
    /// Go's `PreferAggType = 0` / `PreferJoinType = 0` on the logical plan
    /// `id`; true the first time.
    pub(super) fn reset_hints(&self, id: i32) -> bool {
        self.hint_reset_plans.borrow_mut().insert(id)
    }

    /// Go `LogicalJoin.PreferJoinType`, 0 once a conflict reset it.
    pub(super) fn prefer_join_type(&self, join: &tidb_planner_core_operator_logicalop::LogicalJoin) -> u32 {
        if join.prefer_join_type == 0 || self.hint_reset_plans.borrow().contains(&join.base.base.id()) {
            0
        } else {
            join.prefer_join_type
        }
    }

    /// Marks `path` as one that only serves a partial order (Go
    /// `path.ForcePartialOrder = true`), for the rest of the search.
    pub(super) fn force_partial_order(
        &mut self,
        ds: &tidb_planner_core_operator_logicalop::DataSource,
        path: &tidb_planner_util::path::AccessPath,
    ) {
        self.forced_partial_order_paths.extend(partial_order_path_key(ds, path));
    }

    /// Go `path.ForcePartialOrder`.
    pub(super) fn is_partial_order_forced(
        &self,
        ds: &tidb_planner_core_operator_logicalop::DataSource,
        path: &tidb_planner_util::path::AccessPath,
    ) -> bool {
        !self.forced_partial_order_paths.is_empty()
            && partial_order_path_key(ds, path).is_some_and(|key| self.forced_partial_order_paths.contains(&key))
    }

    /// Go `buildPhysPlanPartInfo(ds)`, built once per search.
    pub(super) fn phys_plan_part_info(
        &mut self,
        ds: &tidb_planner_core_operator_logicalop::DataSource,
    ) -> std::sync::Arc<tidb_planner_core_operator_physicalop::PhysPlanPartInfo> {
        let identity = std::ptr::from_ref(ds) as usize;
        if let Some((_, info)) = self.part_infos.iter().find(|(source, _)| *source == identity) {
            return info.clone();
        }
        let info = tidb_planner_core_operator_physicalop::PhysPlanPartInfo::from_data_source(ds);
        self.part_infos.push((identity, info.clone()));
        info
    }

    /// A fresh search context.
    #[must_use]
    pub fn new(
        allocator: &'a PlanIdAllocator,
        coster: &'a dyn TaskCoster,
        skew_ratio: f64,
    ) -> Self {
        Self {
            expr_pushdown_blacklist: Default::default(),
            estimator_options: Default::default(),
            correlation_options: Default::default(),
            allocator,
            coster,
            skew_ratio,
            range_max_size: 64 * 1024 * 1024,
            // Go `vardef.DefOptSelectivityFactor`.
            selectivity_factor: tidb_planner_core_cost::SELECTION_FACTOR,
            range_fallback_handler: None,
            stmt_mem_tracker: None,
            expression_evaluator: &tidb_ranger::points::evaluate_static,
            used_stats_recorder: None,
            ordering_index_selectivity_ratio: 0.01,
            index_join_max_scan_rows_ratio: 0.0,
            ordering_index_selectivity_threshold:
                tidb_vardef::defaults::DEF_TIDB_OPT_ORDERING_IDX_SEL_THRESH,
            allow_projection_push_down: true,
            allow_distinct_agg_push_down: false,
            heavy_function_optimize: true,
            // Go `vardef.DefTiDBEnableINLJoinMultiPattern` is true.
            enable_inl_join_inner_multi_pattern: true,
            // Go `vardef.DefOptLimitPushDownThreshold`.
            limit_push_down_threshold: 5_000,
            enable_paging: true,
            in_plain_explain: false,
            hash_join_concurrency: 5,
            in_restricted_sql: false,
            shuffle_options: Default::default(),
            group_ndv_skew_ratio: tidb_vardef::defaults::DEF_OPT_RISK_GROUP_NDV_SKEW_RATIO,
            use_hash_join_v2: true,
            disable_hash_join: false,
            apply_cache_capacity: 0,
            index_join_row_count_upper_bound: false,
            index_join_access_rows_floor: true,
            enable_point_get_conversion: true,
            index_join_skyline_threshold: 1_000.0,
            range_max_count: tidb_vardef::defaults::DEF_TIDB_OPT_RANGE_MAX_COUNT,
            // Go `vardef.DefTiDBAllowMPPExecution` is true.
            mpp_allowed: true,
            // Go `DefTiDBAllowTiFlashCop` is false.
            tiflash_cop_banned: true,
            tiflash_fast_scan: false,
            // Go `DefTiDBOptEnableLateMaterialization`.
            enable_late_materialization: true,
            disaggregated_tiflash: false,
            allow_batch_cop: 1,
            mpp_join: crate::plan_cost_ver2::MppJoinSession::default(),
            get_mpp_store_count: &|| Err("the store has no MPP client".to_owned()),
            tiflash_in_isolation_read: true,
            tiflash_engine_removed_due_to_strict_sql_mode: false,
            enable_chunk_rpc: true,
            enable_skew_distinct_agg: false,
            enable_3_stage_distinct_agg: true,
            enable_3_stage_multi_distinct_agg: false,
            tiflash_pre_agg_mode: tidb_vardef::defaults::DEF_TIFLASH_PRE_AGG_MODE.to_owned(),
            partial_ordered_index_for_topn: false,
            opt_prefix_index_single_scan: true,
            enable_skip_scan: false,
            only_full_group_by: true,
            disable_skip_scan: false,
            txn_is_explicit: false,
            isolation_read: crate::access_path::IsolationRead::default(),
            mpp_warning_sink: None,
            plan_cache_marker: None,
            use_plan_cache: false,
            fix_44830: false,
            // Go `tidb_opt_prefer_range_scan` defaults ON.
            prefer_range_scan: true,
            prefer_index_merge_by_fix_control: false,
            explore_enforced_plan: true,
            task_map: HashMap::new(),
            task_key: Vec::with_capacity(64),
            part_infos: Vec::new(),
            forced_partial_order_paths: HashSet::new(),
            hint_reset_plans: std::cell::RefCell::new(HashSet::new()),
            column_ids: None,
        }
    }

    /// Uses the session's resolved histogram-estimator options.
    #[must_use]
    pub fn with_estimator_options(
        mut self,
        options: tidb_planner_cardinality::row_count_estimator::EstimatorOptions,
    ) -> Self {
        self.estimator_options = options;
        self
    }

    /// Estimate only the predicates retained in the remote scan.
    pub(super) fn pushed_filter_stats(
        &self,
        source: &tidb_planner_core_operator_logicalop::DataSource,
        input: Option<&tidb_planner_property::stats_info::StatsInfo>,
        filters: &[tidb_expr::expression::Expression],
    ) -> Option<tidb_hack::shared::Shared<tidb_planner_property::stats_info::StatsInfo>> {
        let record_used_item =
            |item_id, is_index| source.record_used_item(self.used_stats_recorder, item_id, is_index);
        // Go `addPushedDownSelection4Physical{Table,Index}Scan`:
        // `cardinality.Selectivity(ctx, copTask.TblColHists, conds, nil)`.
        let selectivity = crate::stats::analyzed_filter_selectivity_in(
            source.tbl_col_hists.as_deref().map(tidb_planner_property::stats_info::TableColHists::get),
            filters,
            &self.access_path_derivation_context(),
            None,
            Some(&record_used_item),
        )
        .unwrap_or(self.selectivity_factor);
        input.map(|stats| stats.scale(selectivity, self.skew_ratio).into())
    }

    /// Retain the same statement settings for ordinary and merge task conversion.
    pub(crate) fn task_stats_context(
        &self,
        source: &tidb_planner_core_operator_logicalop::DataSource,
        root_filters: &[tidb_expr::expression::Expression],
    ) -> tidb_planner_core_operator_physicalop::task::TaskStatsContext {
        tidb_planner_core_operator_physicalop::task::TaskStatsContext {
            tbl_col_hists: source.tbl_col_hists.clone().filter(|_| !root_filters.is_empty()),
            estimator_options: self.estimator_options.clone(),
            scale_ndv_skew_ratio: self.skew_ratio,
            mv_index_filters: Some(&crate::access_path::mv_index::PlannerMvIndexFilters),
            allow_batch_cop: self.allow_batch_cop,
        }
    }

    /// Uses the session's group-NDV blend ratio.
    #[must_use]
    pub const fn with_group_ndv_skew_ratio(mut self, ratio: f64) -> Self {
        self.group_ndv_skew_ratio = ratio;
        self
    }

    /// Uses the session's correlation-adjustment settings.
    #[must_use]
    pub const fn with_correlation_options(
        mut self,
        options: tidb_planner_cardinality::cross_estimation::CorrelationOptions,
    ) -> Self {
        self.correlation_options = options;
        self
    }

    pub(crate) fn access_path_derivation_context(
        &self,
    ) -> crate::access_path::AccessPathDerivationContext<'_> {
        crate::access_path::AccessPathDerivationContext {
            opt_prefix_index_single_scan: self.opt_prefix_index_single_scan,
            expr_pushdown_blacklist: &self.expr_pushdown_blacklist,
            selectivity_factor: self.selectivity_factor,
            estimator_options: self.estimator_options.clone(),
            range_max_size: self.range_max_size,
            range_fallback_handler: self.range_fallback_handler,
            expression_evaluator: self.expression_evaluator,
            plan_cache_marker: self.plan_cache_marker.filter(|_| self.use_plan_cache),
            used_stats_recorder: self.used_stats_recorder,
            push_down_warning_sink: self.mpp_warning_sink.map(|sink| sink as _),
        }
    }

    /// Records the statistics items the physical phase's estimates read.
    #[must_use]
    pub fn with_used_stats_recorder(
        mut self,
        recorder: &'a dyn tidb_planner_core_operator_logicalop::plan_context::UsedStatsRecorder,
    ) -> Self {
        self.used_stats_recorder = Some(recorder);
        self
    }

    /// Attach `tidb_opt_selectivity_factor`, the pseudo estimator's start.
    #[must_use]
    pub const fn with_selectivity_factor(mut self, selectivity_factor: f64) -> Self {
        self.selectivity_factor = selectivity_factor;
        self
    }

    /// Use the live statement evaluator for every candidate's range bounds.
    #[must_use]
    pub fn with_expression_evaluator(
        mut self,
        evaluator: &'a tidb_ranger::points::ExpressionEvaluator<'a>,
    ) -> Self {
        self.expression_evaluator = evaluator;
        self
    }

    /// Attach the statement's range quota and shared fallback state.
    #[must_use]
    pub const fn with_range_quota(
        mut self,
        quota: i64,
        handler: &'a tidb_context::RangeFallbackHandler,
    ) -> Self {
        self.range_max_size = quota;
        self.range_fallback_handler = Some(handler);
        self
    }

    /// Attach the statement memory tracker (Go `StmtCtx.MemTracker`).
    #[must_use]
    pub fn with_stmt_mem_tracker(mut self, tracker: std::sync::Arc<tidb_memory::Tracker>) -> Self {
        self.stmt_mem_tracker = Some(tracker);
        self
    }

    /// The same context with the statement's ordering-index selectivity
    /// ratio attached.
    #[must_use]
    pub const fn with_ordering_index_selectivity_ratio(mut self, ratio: f64) -> Self {
        self.ordering_index_selectivity_ratio = ratio;
        self
    }

    /// The dispatch context with Go's `IndexJoinMaxScanRowsRatio` attached.
    #[must_use]
    pub const fn with_index_join_max_scan_rows_ratio(mut self, ratio: f64) -> Self {
        self.index_join_max_scan_rows_ratio = ratio;
        self
    }

    /// Attaches `tidb_opt_ordering_index_selectivity_threshold`.
    #[must_use]
    pub const fn with_ordering_index_selectivity_threshold(mut self, threshold: f64) -> Self {
        self.ordering_index_selectivity_threshold = threshold;
        self
    }

    /// The same context with the session's projection-pushdown switch.
    #[must_use]
    pub const fn with_projection_push_down(mut self, allow: bool) -> Self {
        self.allow_projection_push_down = allow;
        self
    }

    /// The same context with the session's distinct-aggregate pushdown switch.
    #[must_use]
    pub const fn with_distinct_agg_push_down(mut self, allow: bool) -> Self {
        self.allow_distinct_agg_push_down = allow;
        self
    }

    /// Sets Go fix-control 56318 for heavy-function TopN planning.
    pub const fn with_heavy_function_optimize(mut self, enabled: bool) -> Self {
        self.heavy_function_optimize = enabled;
        self
    }

    /// The same context with the session's index-join inner multi-pattern
    /// switch (`tidb_enable_inl_join_inner_multi_pattern`).
    #[must_use]
    pub const fn with_inl_join_inner_multi_pattern(mut self, enable: bool) -> Self {
        self.enable_inl_join_inner_multi_pattern = enable;
        self
    }

    /// The same context with the session's TopN pushdown threshold.
    #[must_use]
    pub const fn with_limit_push_down_threshold(mut self, threshold: u64) -> Self {
        self.limit_push_down_threshold = threshold;
        self
    }

    /// The same context in a plain EXPLAIN (Go `StmtCtx.InExplainStmt &&
    /// !InExplainAnalyzeStmt`).
    #[must_use]
    pub const fn with_plain_explain(mut self, in_plain_explain: bool) -> Self {
        self.in_plain_explain = in_plain_explain;
        self
    }

    /// The same context with the session's coprocessor-paging switch.
    #[must_use]
    pub const fn with_paging(mut self, enable: bool) -> Self {
        self.enable_paging = enable;
        self
    }

    /// The same context with the resolved hash-join concurrency.
    #[must_use]
    pub const fn with_use_hash_join_v2(mut self, enabled: bool) -> Self {
        self.use_hash_join_v2 = enabled;
        self
    }

    /// Sets Go `SessionVars.DisableHashJoin`.
    #[must_use]
    pub const fn with_disable_hash_join(mut self, disabled: bool) -> Self {
        self.disable_hash_join = disabled;
        self
    }

    /// Go `SessionVars.HashJoinConcurrency()`.
    pub const fn with_hash_join_concurrency(mut self, concurrency: usize) -> Self {
        self.hash_join_concurrency = concurrency;
        self
    }

    /// The same context for a restricted (internal) statement.
    #[must_use]
    pub const fn with_in_restricted_sql(mut self, in_restricted_sql: bool) -> Self {
        self.in_restricted_sql = in_restricted_sql;
        self
    }

    /// The same context with Go's per-session Apply-cache quota.
    #[must_use]
    pub const fn with_apply_cache_capacity(mut self, capacity: i64) -> Self {
        self.apply_cache_capacity = capacity;
        self
    }

    /// Uses the session's Fix44855 value with the access-rows floor's
    /// default (true).
    #[must_use]
    pub const fn with_index_join_access_rows_floor(mut self, enabled: bool) -> Self {
        self.index_join_access_rows_floor = enabled;
        self
    }

    /// Uses the session's Fix44855 value with the upper-bound default (false).
    #[must_use]
    pub const fn with_index_join_row_count_upper_bound(mut self, enabled: bool) -> Self {
        self.index_join_row_count_upper_bound = enabled;
        self
    }

    /// Sets the statement's snapshot of Go `SessionVars.RangeMaxCount` (`tidb_opt_range_max_count`), read by
    /// `compareEqOrIn`; zero disables the threshold.
    #[must_use]
    pub const fn with_range_max_count(mut self, count: i64) -> Self {
        self.range_max_count = count;
        self
    }

    /// Uses the session's resolved Fix45132 ratio for IndexJoin skyline
    /// pruning. Values at or below zero disable the empirical comparison.
    #[must_use]
    pub const fn with_index_join_skyline_threshold(mut self, threshold: f64) -> Self {
        self.index_join_skyline_threshold = threshold;
        self
    }

    /// Carries the session's resolved Go fix 52592 conversion permission.
    #[must_use]
    pub const fn with_point_get_conversion(mut self, enabled: bool) -> Self {
        self.enable_point_get_conversion = enabled;
        self
    }

    /// The same context with Go's resolved `IsMPPAllowed()` value.
    #[must_use]
    pub const fn with_mpp_allowed(mut self, allowed: bool) -> Self {
        self.mpp_allowed = allowed;
        self
    }

    /// Go `GetMPPClient().GetMPPStoreCount()` of the statement's store.
    #[must_use]
    pub fn with_mpp_store_count(mut self, get_mpp_store_count: &'a dyn Fn() -> Result<usize, String>) -> Self {
        self.get_mpp_store_count = get_mpp_store_count;
        self
    }

    /// Go's MPP join inputs: the session switches, TiFlash in
    /// `IsolationReadEngines`, the strict-mode TiFlash removal and
    /// `EnableChunkRPC`.
    #[must_use]
    pub const fn with_mpp_join_inputs(
        mut self,
        session: crate::plan_cost_ver2::MppJoinSession,
        tiflash_in_isolation_read: bool,
        tiflash_engine_removed_due_to_strict_sql_mode: bool,
        enable_chunk_rpc: bool,
    ) -> Self {
        self.mpp_join = session;
        self.tiflash_in_isolation_read = tiflash_in_isolation_read;
        self.tiflash_engine_removed_due_to_strict_sql_mode = tiflash_engine_removed_due_to_strict_sql_mode;
        self.enable_chunk_rpc = enable_chunk_rpc;
        self
    }

    /// Go `IsTiFlashCopBanned()`, `TiFlashFastScan`, `AllowBatchCop` and
    /// the disaggregated-TiFlash configuration.
    #[must_use]
    pub const fn with_tiflash_switches(
        mut self,
        cop_banned: bool,
        fast_scan: bool,
        allow_batch_cop: i64,
        disaggregated: bool,
    ) -> Self {
        self.tiflash_cop_banned = cop_banned;
        self.tiflash_fast_scan = fast_scan;
        self.allow_batch_cop = allow_batch_cop;
        self.disaggregated_tiflash = disaggregated;
        self
    }

    /// Go `SessionVars.EnableLateMaterialization`.
    #[must_use]
    pub const fn with_enable_late_materialization(mut self, enabled: bool) -> Self {
        self.enable_late_materialization = enabled;
        self
    }

    /// Carries Go's `EnableSkewDistinctAgg` session switch into physical
    /// aggregation enumeration.
    #[must_use]
    pub const fn with_enable_skew_distinct_agg(mut self, enabled: bool) -> Self {
        self.enable_skew_distinct_agg = enabled;
        self
    }

    /// Carries Go's three-stage distinct aggregate switch into physical
    /// aggregation enumeration and attachment.
    #[must_use]
    pub const fn with_enable_3_stage_distinct_agg(mut self, enabled: bool) -> Self {
        self.enable_3_stage_distinct_agg = enabled;
        self
    }

    /// Carries Go's three-stage multi-distinct aggregate switch.
    #[must_use]
    pub const fn with_enable_3_stage_multi_distinct_agg(mut self, enabled: bool) -> Self {
        self.enable_3_stage_multi_distinct_agg = enabled;
        self
    }

    /// Carries Go's TiFlash hash-aggregate pre-aggregation mode.
    #[must_use]
    pub fn with_tiflash_pre_agg_mode(mut self, mode: impl Into<String>) -> Self {
        self.tiflash_pre_agg_mode = mode.into();
        self
    }

    /// Carries the session's prefix-index partial-order TopN switch.
    #[must_use]
    pub const fn with_partial_ordered_index_for_topn(mut self, enabled: bool) -> Self {
        self.partial_ordered_index_for_topn = enabled;
        self
    }

    /// Carries the session's prefix-index single-scan switch.
    #[must_use]
    pub const fn with_opt_prefix_index_single_scan(mut self, enabled: bool) -> Self {
        self.opt_prefix_index_single_scan = enabled;
        self
    }

    /// Carries the session's skip-scan switch and `ONLY_FULL_GROUP_BY`, and
    /// the statement's `NO_SKIP_SCAN()`.
    #[must_use]
    pub const fn with_skip_scan_session(
        mut self,
        enable_skip_scan: bool,
        only_full_group_by: bool,
        disable_skip_scan: bool,
    ) -> Self {
        self.enable_skip_scan = enable_skip_scan;
        self.only_full_group_by = only_full_group_by;
        self.disable_skip_scan = disable_skip_scan;
        self
    }

    /// Go `SessionVars.GetEnableSkipScan`: the switch, recorded as relevant
    /// to the plan.
    #[must_use]
    pub fn get_enable_skip_scan(&self) -> bool {
        tidb_variable::relevant_opt::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_ENABLE_SKIP_SCAN);
        self.enable_skip_scan
    }

    /// Installs the session state `findBestTask4LogicalDataSource` reads for
    /// a FOR UPDATE read.
    #[must_use]
    pub fn with_for_update_read_session(
        mut self,
        txn_is_explicit: bool,
        isolation_read: crate::access_path::IsolationRead,
    ) -> Self {
        self.txn_is_explicit = txn_is_explicit;
        self.isolation_read = isolation_read;
        self
    }

    /// Attach the session statement-context sink used by physical refusal
    /// warnings. The planner remains usable without a session in unit tests.
    #[must_use]
    pub const fn with_mpp_warning_sink(mut self, sink: &'a dyn tidb_planner_core_operator_physicalop::enforce::MppWarningSink) -> Self {
        self.mpp_warning_sink = Some(sink);
        self
    }

    /// The statement's plan-cache state: whether it is planned for the cache,
    /// where a skip reason goes, and fix control 44830.
    #[must_use]
    pub const fn with_plan_cache(
        mut self,
        use_plan_cache: bool,
        marker: &'a dyn tidb_planner_core_base::PlanCacheMarker,
        fix_44830: bool,
    ) -> Self {
        self.use_plan_cache = use_plan_cache;
        self.plan_cache_marker = Some(marker);
        self.fix_44830 = fix_44830;
        self
    }

    /// Go `findBestTask4DS`: "Batch/PointGet plans may be over-optimized, like
    /// `a>=1(?) and a<=1(?)` --> `a=1` --> PointGet(a=1). For safety, prevent
    /// these plans from the plan cache here."
    fn skip_over_optimized_point_get(
        &self,
        access_conds: &[tidb_expr::expression::Expression],
        range_width: usize,
        range_count: usize,
    ) {
        if tidb_expr::expr_util::predicates::maybe_over_optimized_4_plan_cache(
            self.use_plan_cache,
            access_conds,
        ) && !crate::plan_cache_rebuild::is_safe_point_get_path_4_plan_cache(
            access_conds,
            range_width,
            range_count,
            self.fix_44830,
        ) {
            if let Some(marker) = self.plan_cache_marker {
                marker.set_skip_plan_cache("Batch/PointGet plans may be over-optimized");
            }
        }
    }

    /// Go `SessionVars.GetAllowPreferRangeScan()`.
    #[must_use]
    pub const fn with_allow_prefer_range_scan(mut self, value: bool) -> Self {
        self.prefer_range_scan = value;
        self
    }

    /// Go fix control 52869, read by `skylinePruning`.
    #[must_use]
    pub const fn with_prefer_index_merge_by_fix_control(mut self, value: bool) -> Self {
        self.prefer_index_merge_by_fix_control = value;
        self
    }

    /// Go fix control 46177, read by `exploreEnforcedPlan`.
    #[must_use]
    pub const fn with_explore_enforced_plan(mut self, value: bool) -> Self {
        self.explore_enforced_plan = value;
        self
    }

    /// The same context with the session's column-id allocator attached.
    #[must_use]
    pub fn with_column_ids(
        mut self,
        column_ids: &'a tidb_planner_core_base::ColumnIdAllocator,
    ) -> Self {
        self.column_ids = Some(column_ids);
        self
    }
}

/// Go memoizes the complete physical-property hash, not a formatted subset.
/// The task-map key of `plan` under `prop`, written over `key`.
fn task_key(key: &mut Vec<u8>, plan: &LogicalPlan, prop: &PhysicalProperty) {
    key.clear();
    key.extend_from_slice(&std::ptr::from_ref(plan).addr().to_ne_bytes());
    prop.write_hash_code(key);
}

/// Go `tryToEnumerateIndexJoin`'s warnings: "force hints like TIDB_INLJ > filter
/// hints like NO_INDEX_JOIN".
fn warn_conflicting_index_join_hints(
    op: &tidb_planner_core_operator_logicalop::LogicalJoin,
    sink: &dyn tidb_planner_core_operator_physicalop::enforce::MppWarningSink,
) {
    use tidb_hint::join_hint_flags as hint;
    for (force, filter, message) in [
        (
            [hint::LEFT_AS_INLJ_INNER, hint::RIGHT_AS_INLJ_INNER],
            hint::NO_INDEX_JOIN,
            "Some INL_JOIN and NO_INDEX_JOIN hints conflict, NO_INDEX_JOIN may be ignored",
        ),
        (
            [hint::LEFT_AS_INLHJ_INNER, hint::RIGHT_AS_INLHJ_INNER],
            hint::NO_INDEX_HASH_JOIN,
            "Some INL_HASH_JOIN and NO_INDEX_HASH_JOIN hints conflict, NO_INDEX_HASH_JOIN may be ignored",
        ),
        (
            [hint::LEFT_AS_INLMJ_INNER, hint::RIGHT_AS_INLMJ_INNER],
            hint::NO_INDEX_MERGE_JOIN,
            "Some INL_MERGE_JOIN and NO_INDEX_MERGE_JOIN hints conflict, NO_INDEX_MERGE_JOIN may be ignored",
        ),
    ] {
        if op.prefer_any(&force) && op.prefer_any(&[filter]) {
            sink.set_hint_warning(message);
        }
    }
}

fn exhaust_physical_plans(
    plan: &LogicalPlan,
    prop: &PhysicalProperty,
    ctx: &DispatchContext<'_>,
) -> Result<(Vec<Vec<PhysicalPlan>>, bool), PlanError> {
    // Go also returns hintWorksWithProp: candidates may exist while none
    // satisfies the hint. The caller then retries with an enforced order.
    let one = |plans: Vec<PhysicalPlan>| {
        let slices = if plans.is_empty() {
            Vec::new()
        } else {
            vec![plans]
        };
        (slices, true)
    };
    match plan {
        LogicalPlan::Selection(op) => Ok(one(
            tidb_planner_core_operator_physicalop::exhaust_physical_plans_4_logical_selection_with_mpp(
                op,
                prop,
                ctx.allocator,
                ctx.skew_ratio,
                ctx.mpp_allowed,
                &ctx.expr_pushdown_blacklist,
                ctx.tiflash_in_isolation_read,
                &tidb_planner_core_operator_physicalop::enforce::push_down_reporter(ctx.mpp_warning_sink),
            ),
        )),
        LogicalPlan::Projection(op) => Ok(one(
            tidb_planner_core_operator_physicalop::exhaust_physical_plans_4_logical_projection_with_mpp(
                op,
                prop,
                ctx.allocator,
                ctx.skew_ratio,
                ctx.allow_projection_push_down,
                ctx.mpp_allowed,
                &ctx.expr_pushdown_blacklist,
                ctx.tiflash_in_isolation_read,
                &tidb_planner_core_operator_physicalop::enforce::push_down_reporter(ctx.mpp_warning_sink),
            ),
        )),
        LogicalPlan::Sort(op) => Ok(one(tidb_planner_core_operator_physicalop::exhaust_physical_plans_4_logical_sort(
            op,
            prop,
            ctx.allocator,
            ctx.skew_ratio,
        ))),
        LogicalPlan::Limit(op) => Ok(one(tidb_planner_core_operator_physicalop::exhaust_physical_plans_4_logical_limit(
            op,
            prop,
            ctx.allocator,
            ctx.tiflash_in_isolation_read,
            ctx.mpp_allowed,
        ))),
        // Go `ExhaustPhysicalPlans4LogicalUnionScan`: a TiFlash property cannot
        // be met (the union scan is a root operator), and says so.
        LogicalPlan::UnionScan(op) => {
            if prop.is_flash_prop() {
                if let Some(sink) = ctx.mpp_warning_sink {
                    sink.raise_mpp_warning(
                        format_args!("MPP mode may be blocked because operator `UnionScan` is not supported now."),
                    );
                }
                return Ok((Vec::new(), true));
            }
            Ok(one(tidb_planner_core_operator_physicalop::exhaust_physical_plans_4_logical_union_scan(
                op,
                prop,
                ctx.allocator,
            )))
        }
        LogicalPlan::Lock(op) => Ok(one(tidb_planner_core_operator_physicalop::exhaust_physical_plans_4_logical_lock(
            op,
            prop,
            ctx.allocator,
            ctx.skew_ratio,
        ))),
        LogicalPlan::MaxOneRow(op) => {
            if !prop.is_sort_item_empty() || prop.is_flash_prop() {
                if let Some(sink) = ctx.mpp_warning_sink {
                    sink.raise_mpp_warning(
                        format_args!("MPP mode may be blocked because operator `MaxOneRow` is not supported now."),
                    );
                }
            }
            Ok(one(tidb_planner_core_operator_physicalop::exhaust_physical_plans_4_logical_max_one_row(
                op,
                prop,
                ctx.allocator,
            )))
        }
        LogicalPlan::UnionAll(op) => Ok(one(tidb_planner_core_operator_physicalop::exhaust_physical_plans_4_logical_union_all(
            op,
            prop,
            ctx.allocator,
            ctx.skew_ratio,
            ctx.mpp_allowed,
        ))),
        LogicalPlan::PartitionUnionAll(op) => Ok(one(
            tidb_planner_core_operator_physicalop::exhaust_physical_plans_4_logical_partition_union_all(
                op,
                prop,
                ctx.allocator,
                ctx.skew_ratio,
                ctx.mpp_allowed,
            ),
        )),
        LogicalPlan::Sequence(op) => Ok(one(tidb_planner_core_operator_physicalop::exhaust_physical_plans_4_logical_sequence(
            op,
            prop,
            ctx.allocator,
            ctx.mpp_allowed,
        ))),
        LogicalPlan::CTE(op) => Ok(one(tidb_planner_core_operator_physicalop::exhaust_physical_plans_4_logical_cte(
            op,
            prop,
            ctx.allocator,
        ))),
        LogicalPlan::TopN(op) => {
            // `ExhaustPhysicalPlans4LogicalTopN` (`physical_topn.go:55`):
            // admitted only when the required order matches the by-items
            // (`MatchItems`); TWO preference slices — the TopN operators
            // and the LIMIT half. The TopN half needs the expression-borne
            // push-down machinery (`getPhysTopN`/`CanExprsPushDown`) and
            // refuses as an EMPTY slice here, named; the LIMIT half rides
            // the keep-order paths (`getPhysLimits`).
            if !tidb_planner_core_operator_physicalop::match_items(prop, &op.by_items) {
                return Ok((Vec::new(), true));
            }
            // Go's two preference slices, in order: the TopN operators
            // (`getPhysTopN`), then the LIMIT half (`getPhysLimits`).
            let mut slices = Vec::with_capacity(2);
            let topns = tidb_planner_core_operator_physicalop::get_phys_top_n(
                op,
                prop,
                ctx.allocator,
                ctx.mpp_allowed,
                ctx.allow_projection_push_down,
                ctx.heavy_function_optimize,
                ctx.partial_ordered_index_for_topn,
            );
            if !topns.is_empty() {
                slices.push(topns);
            }
            let limits = tidb_planner_core_operator_physicalop::get_phys_limits(op, prop, ctx.allocator);
            if !limits.is_empty() {
                slices.push(limits);
            }
            Ok((slices, true))
        }
        LogicalPlan::Expand(op) => Ok((
            vec![tidb_planner_core_operator_physicalop::expand::exhaust(
                op,
                prop,
                ctx.allocator,
                ctx.skew_ratio,
                ctx.mpp_allowed,
            )],
            prop.sort_items.is_empty(),
        )),
        LogicalPlan::Window(op) => Ok(one(tidb_planner_core_operator_physicalop::exhaust_physical_plans_4_logical_window(
            op,
            prop,
            ctx.allocator,
            ctx.skew_ratio,
            ctx.mpp_allowed,
            &ctx.expr_pushdown_blacklist,
            ctx.mpp_warning_sink,
        ))),
        LogicalPlan::Aggregation(op) => {
            // `ExhaustPhysicalPlans4LogicalAggregation`
            // (`base_physical_agg.go:935`): Go enumerates HashAgg first and
            // immediately returns it when HASH_AGG applies, then enumerates
            // StreamAgg and immediately returns it when STREAM_AGG applies.
            // With no applicable hint both families share one cost search in
            // that same hash-then-stream order.
            // Go `LogicalAggregation.ResetHintIfConflicted`.
            let mut prefer_agg_type = op.prefer_agg_type;
            let both = tidb_hint::PREFER_HASH_AGG
                | tidb_hint::PREFER_STREAM_AGG;
            if prefer_agg_type & both == both {
                if ctx.reset_hints(op.base.base.id()) {
                    if let Some(sink) = ctx.mpp_warning_sink {
                        sink.set_hint_warning("Optimizer aggregation hints are conflicted");
                    }
                }
                prefer_agg_type = 0;
            }
            let prefer_hash = prefer_agg_type & tidb_hint::PREFER_HASH_AGG != 0;
            let prefer_stream =
                prefer_agg_type & tidb_hint::PREFER_STREAM_AGG != 0;
            let mut hash_aggs = tidb_planner_core_operator_physicalop::get_hash_aggs_with_mpp_options(
                op,
                prop,
                ctx.allocator,
                ctx.skew_ratio,
                ctx.mpp_allowed,
                ctx.enable_skew_distinct_agg,
                ctx.enable_3_stage_distinct_agg,
                ctx.enable_3_stage_multi_distinct_agg,
                &ctx.tiflash_pre_agg_mode,
                &ctx.expr_pushdown_blacklist,
                ctx.tiflash_in_isolation_read,
                ctx.mpp_warning_sink,
            );
            if !hash_aggs.is_empty() && prefer_hash {
                return Ok((vec![hash_aggs], true));
            }
            let stream_aggs = tidb_planner_core_operator_physicalop::get_stream_aggs(
                op,
                prop,
                ctx.allocator,
                ctx.skew_ratio,
                prefer_agg_type,
                ctx.allow_distinct_agg_push_down,
                &|| !ctx.disable_skip_scan && ctx.only_full_group_by && ctx.get_enable_skip_scan(),
            );
            // Go's nil: a stream aggregation can not serve `prop` at all.
            if stream_aggs.is_none() && prefer_stream && !prop.is_sort_item_empty() {
                if let Some(sink) = ctx.mpp_warning_sink {
                    sink.set_hint_warning("Optimizer Hint STREAM_AGG is inapplicable");
                }
            }
            let stream_aggs = stream_aggs.unwrap_or_default();
            if !stream_aggs.is_empty() && prefer_stream {
                return Ok((vec![stream_aggs], true));
            }
            hash_aggs.extend(stream_aggs);
            Ok((one(hash_aggs).0, !(prefer_hash || prefer_stream)))
        }
        LogicalPlan::Join(op) => {
            use crate::find_best_task::JoinStrategy;
            use tidb_hint::join_hint_flags;

            // Go's MPP head runs before `getHashJoins`; a hint conflict
            // clears the join's hints for everything after it.
            let mut prefer_join_type = ctx.prefer_join_type(op);
            let mpp_joins = match super::mpp_join::mpp_join_head(op, plan, prop, &mut prefer_join_type, ctx) {
                super::mpp_join::MppJoinHead::Return(joins, hint_can_work) => return Ok((one(joins).0, hint_can_work)),
                super::mpp_join::MppJoinHead::Continue(joins) => joins,
            };
            let unhinted;
            let (op, plan) = if prefer_join_type == op.prefer_join_type {
                (op, plan)
            } else {
                let mut cleared = op.clone();
                cleared.prefer_join_type = prefer_join_type;
                unhinted = LogicalPlan::Join(cleared);
                let LogicalPlan::Join(cleared) = &unhinted else {
                    unreachable!("just built a join");
                };
                (cleared, &unhinted)
            };
            let reduced = crate::find_best_task::project_one_join(op, plan)?;
            let (left_columns, right_columns, is_null_eq, _) = op.get_join_keys();
            let column = |columns: &[tidb_expr::column::Column], id: i64| {
                columns
                    .iter()
                    .find(|column| column.unique_id == id)
                    .cloned()
            };
            let mut joins = Vec::new();
            // Go master (e510c50c933): neither a full outer join nor a
            // null-aware join has a merge join; MERGE_JOIN is reported as
            // inapplicable past the MPP early returns, before `getHashJoins`.
            if (op.join_type == tidb_planner_core_base::LogicalJoinType::FullOuter || op.is_naaj())
                && !(prop.index_join_prop.is_none() && prop.is_flash_prop())
                && op.prefer_any(&[join_hint_flags::MERGE_JOIN])
            {
                if let Some(sink) = ctx.mpp_warning_sink {
                    let tables = op.hint_info.as_ref().map(|hints| {
                        hints.canonical.as_ref().map(|canonical| canonical.read().unwrap().sort_merge_join.clone())
                    });
                    let tables = tables.flatten().unwrap_or_default();
                    sink.set_hint_warning(&format!(
                        "Optimizer Hint {} or {} is inapplicable",
                        tidb_hint::restore_2_join_hint("merge_join", &tables),
                        tidb_hint::restore_2_join_hint("tidb_smj", &tables),
                    ));
                }
            }
            // Go `getHashJoins` resolves the hash-join hints (warning as it
            // drops them) each time the join is enumerated under a property
            // it reaches: past the MPP early returns, asking for no order.
            let hash_hints = if prop.is_sort_item_empty() && !prop.is_flash_prop() {
                let sink = ctx.mpp_warning_sink;
                crate::find_best_task::resolve_hash_join_hints(
                    &reduced,
                    op.prefer_join_type,
                    ctx.use_hash_join_v2,
                    ctx.disable_hash_join,
                    &mut |message| {
                        if let Some(sink) = sink {
                            sink.set_hint_warning(&message);
                        }
                    },
                )
            } else {
                crate::find_best_task::HashJoinHints::default()
            };
            // Burn/construct hash candidates first (`getHashJoins` runs before
            // `tryToEnumerateIndexJoin` in Go), then the merge/index family.
            // Go `ShouldSkipHashJoin`, which `GetMergeJoin` reads whatever the
            // required property.
            let skip_hash_join =
                op.prefer_any(&[join_hint_flags::NO_HASH_JOIN]) || ctx.disable_hash_join;
            if reduced.no_merge
                && reduced.force_merge
                && prop.index_join_prop.is_none()
                && !reduced.has_na_keys
            {
                if let Some(sink) = ctx.mpp_warning_sink {
                    sink.set_hint_warning(
                        "Some MERGE_JOIN and NO_MERGE_JOIN hints conflict, NO_MERGE_JOIN is ignored",
                    );
                }
            }
            // Go `enumerateIndexJoinByOuterIdx`'s ratio prune, per outer side:
            // `buildRows` the outer child's rows, `avgInnerRowCnt` the
            // equal-condition output per outer row. A forced index-join
            // family hint keeps every index join (`hasForceIndexJoinFamilyHint`).
            let force_index_join_family = op.prefer_any(&[
                join_hint_flags::RIGHT_AS_INLJ_INNER,
                join_hint_flags::RIGHT_AS_INLHJ_INNER,
                join_hint_flags::RIGHT_AS_INLMJ_INNER,
                join_hint_flags::LEFT_AS_INLJ_INNER,
                join_hint_flags::LEFT_AS_INLHJ_INNER,
                join_hint_flags::LEFT_AS_INLMJ_INNER,
            ]);
            let index_join_scan_ratio_pruned: [bool; 2] = std::array::from_fn(|outer_idx| {
                if force_index_join_family {
                    return false;
                }
                let build = plan.children().get(outer_idx).and_then(LogicalPlan::stats_info);
                let probe = plan.children().get(1 - outer_idx).and_then(LogicalPlan::stats_info);
                let build_rows =
                    build.map_or(0.0, tidb_planner_property::stats_info::StatsInfo::row_count);
                let avg_inner_row_count = if build_rows > 0.0 {
                    op.equal_cond_out_cnt / build_rows
                } else {
                    0.0
                };
                crate::find_best_task::should_prune_index_join_by_scan_ratio(
                    ctx.index_join_max_scan_rows_ratio,
                    build_rows,
                    avg_inner_row_count,
                    build,
                    probe,
                )
            });
            // Go `GetMergeJoin`: "Extracting the join's FDs walks both
            // children and, for a DataSource, every column and unique index of
            // the table, which is costly for wide tables. ... compute them
            // lazily, at most once per call."
            let constant_cols = std::cell::OnceCell::new();
            let get_constant_cols = || constant_cols.get_or_init(|| plan.extract_fd(ctx.expression_evaluator.expr_ctx()).constant_cols()).clone();
            let all_join_candidates = crate::find_best_task::exhaust_join(
                &reduced,
                prop,
                ctx.use_hash_join_v2,
                (hash_hints.force_left, hash_hints.force_right),
                skip_hash_join,
                hash_hints.forced,
                index_join_scan_ratio_pruned,
                &get_constant_cols,
            );
            // A forced hash join or a preferred merge join returns before the
            // index joins are enumerated.
            if op.prefer_join_type != 0
                && prop.index_join_prop.is_none()
                && !prop.is_flash_prop()
                && op.join_type != tidb_planner_core_base::LogicalJoinType::FullOuter
                && !op.is_naaj()
                && !all_join_candidates.iter().any(|candidate| match candidate.strategy {
                    JoinStrategy::Hash(_) => hash_hints.forced,
                    JoinStrategy::Merge { .. } => op.prefer_any(&[join_hint_flags::MERGE_JOIN]),
                    JoinStrategy::Index { .. } => false,
                })
            {
                if let Some(sink) = ctx.mpp_warning_sink {
                    warn_conflicting_index_join_hints(op, sink);
                }
            }
            let (hash_candidates, other_candidates): (Vec<_>, Vec<_>) = all_join_candidates
                .into_iter()
                .partition(|candidate| matches!(candidate.strategy, JoinStrategy::Hash(_)));
            for candidate in hash_candidates.into_iter().chain(other_candidates.into_iter())
            {
                let strategy = candidate.strategy.clone();
                // Go keeps an index join candidate of the unhinted side: force
                // hints are applied after the children are optimized
                // (`preferIndexJoinFamily`), so its inner task is still built.
                let filtered = match &strategy {
                    // Go: `if !forced && shouldSkipHashJoin && !p.IsNAAJ()
                    // { return nil }`, after the hash joins were constructed
                    // (ids spent): hash join is the only implementation of a
                    // null-aware join (e510c50c933).
                    JoinStrategy::Hash(_) => {
                        if !hash_hints.forced && hash_hints.skip && !op.is_naaj() {
                            let _ = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
                                ctx.allocator,
                                op.base.base.tp(),
                                op.base.base.query_block_offset(),
                            );
                            continue;
                        }
                        false
                    }
                    // NO_MERGE_JOIN was applied by `exhaust_join`.
                    JoinStrategy::Merge { .. } => false,
                    JoinStrategy::Index { kind, .. } => match kind {
                        tidb_planner_core_operator_physicalop::IndexJoinKind::IndexJoin => {
                            op.prefer_any(&[join_hint_flags::NO_INDEX_JOIN])
                        }
                        tidb_planner_core_operator_physicalop::IndexJoinKind::IndexHashJoin => {
                            op.prefer_any(&[join_hint_flags::NO_INDEX_HASH_JOIN])
                        }
                    },
                };
                if filtered {
                    // Go `handleFilterIndexJoinHints` drops an index join
                    // AFTER `tryToEnumerateIndexJoin` constructed it.
                    burn_index_join_candidate_ids(ctx, op, &strategy);
                    continue;
                }
                if candidate.discarded {
                    // Constructed, then dropped by the enumeration's early
                    // return: only the plan id remains.
                    let _ = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
                        ctx.allocator,
                        op.base.base.tp(),
                        op.base.base.query_block_offset(),
                    );
                    continue;
                }
                let mut child_props = candidate.child_props;
                if matches!(&strategy, JoinStrategy::Merge { .. })
                    && !child_props[0].can_add_enforcer
                {
                    // GetMergeJoin adjusts naturally ordered children; Go's
                    // getEnforcedMergeJoin deliberately keeps unbounded inputs.
                    let join_rows = op.base.base.stats_info().map_or(
                        0.0, tidb_planner_property::stats_info::StatsInfo::row_count,
                    );
                    if prop.expected_cnt < join_rows {
                        // Go master 8a7de761279: a semi/anti-semi join acts as
                        // a filter on its outer side, so its ordered children
                        // take the ordering penalty even when the parent (a
                        // bare LIMIT) requires no order.
                        let apply_ordering_penalty = !prop.is_sort_item_empty()
                            || matches!(
                                op.join_type,
                                tidb_planner_core_base::LogicalJoinType::Semi
                                    | tidb_planner_core_base::LogicalJoinType::AntiSemi
                            );
                        for (child_prop, child) in child_props.iter_mut().zip(plan.children()) {
                            let child_rows = child.stats_info().map_or(
                                0.0, tidb_planner_property::stats_info::StatsInfo::row_count,
                            );
                            child_prop.expected_cnt = calc_child_expected_cnt(
                                prop.expected_cnt,
                                apply_ordering_penalty,
                                child_rows,
                                join_rows,
                                ctx.ordering_index_selectivity_ratio,
                            );
                        }
                    }
                }
                if let JoinStrategy::Hash(shape) = &strategy {
                    // Go `getHashJoin`'s `adjustStatsAndGetJoin`: a parent that
                    // wants fewer rows than the join estimates asks the OUTER
                    // child for the same fraction of its own rows.
                    let join_rows = op.base.base.stats_info().map_or(
                        0.0, tidb_planner_property::stats_info::StatsInfo::row_count,
                    );
                    if prop.expected_cnt < join_rows {
                        let outer_rows = plan
                            .children()
                            .get(1 - shape.inner_idx)
                            .and_then(LogicalPlan::stats_info)
                            .map_or(0.0, tidb_planner_property::stats_info::StatsInfo::row_count);
                        child_props[1 - shape.inner_idx].expected_cnt =
                            outer_rows * (prop.expected_cnt / join_rows);
                    }
                }
                if let JoinStrategy::Index {
                    outer_idx,
                    table_range_scan,
                    ..
                } = &strategy
                {
                    let inner_idx = 1 - *outer_idx;
                    let (outer_join_keys, inner_join_keys) = if *outer_idx == 0 {
                        (left_columns.clone(), right_columns.clone())
                    } else {
                        (right_columns.clone(), left_columns.clone())
                    };
                    let outer_rows = plan
                        .children()
                        .get(*outer_idx)
                        .and_then(LogicalPlan::stats_info)
                        .map_or(0.0, tidb_planner_property::stats_info::StatsInfo::row_count);
                    // Go `enumerateIndexJoinByOuterIdx`: `avgInnerRowCnt =
                    // p.EqualCondOutCnt / buildRows`. The equal-condition
                    // output is what the per-outer-row probe sees; the join's
                    // own profile is already scaled by every OTHER condition.
                    let joined_rows = op.equal_cond_out_cnt;
                    // Go `constructIndexJoin` (`exhaust_physical_plans.go`):
                    // the outer side's expectation is
                    // `CalcChildExpectedCnt(prop, outerRows, joinRows)`, i.e.
                    // unbounded unless the join is asked for fewer rows than
                    // it estimates, and scaled in proportion when it is. The
                    // enumerator's placeholder handed the join's own
                    // expectation to the outer scan, which (under a
                    // MaxOneRow's expectation of 2 grown through a stream
                    // aggregate) clipped an 800k-row scan to 64k rows and
                    // let an IndexJoin underprice the hash join Go picks.
                    let join_rows = op
                        .base
                        .base
                        .stats_info()
                        .map_or(0.0, tidb_planner_property::stats_info::StatsInfo::row_count);
                    child_props[*outer_idx].expected_cnt = calc_child_expected_cnt(
                        prop.expected_cnt,
                        !prop.is_sort_item_empty(),
                        outer_rows,
                        join_rows,
                        ctx.ordering_index_selectivity_ratio,
                    );
                    child_props[inner_idx].index_join_prop =
                        Some(std::sync::Arc::new(tidb_planner_property::IndexJoinRuntimeProp {
                            other_conditions: op.other_conditions.clone(),
                            outer_join_keys,
                            inner_join_keys,
                            avg_inner_row_count: if outer_rows > 0.0 {
                                joined_rows / outer_rows
                            } else {
                                0.0
                            },
                            table_range_scan: *table_range_scan,
                        }));
                }
                // Go `constructIndexHashJoinStatic`: the embedded
                // `PhysicalIndexJoin` is constructed first and then re-wrapped
                // as an `IndexHashJoin` whose `Init` consumes another plan id
                // without the traced constructor. Burn the embedded id so the
                // ledger matches (R35: two ids per IHJ candidate).
                if matches!(
                    &strategy,
                    JoinStrategy::Index {
                        kind: tidb_planner_core_operator_physicalop::IndexJoinKind::IndexHashJoin,
                        ..
                    }
                ) {
                    let _embedded = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
                        ctx.allocator,
                        "IndexJoin",
                        op.base.base.query_block_offset(),
                    );
                }
                let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
                    ctx.allocator,
                    op.base.base.tp(),
                    op.base.base.query_block_offset(),
                );
                // GO prices every join candidate with the parent's expected
                // count folded in: GetMergeJoin/GetMergeJoin callers and the
                // hash/index-join static constructors all Init with
                // `statsInfo.ScaleByExpectCnt(vars, prop.ExpectedCnt)`
                // (exhaust_physical_plans.go:223/340, physical_merge_join.go:62).
                // Without the scaling an anti-semi join's ×0.8 logical stats
                // stayed unscaled and the displayed rows diverged from GO's
                // expectation-scaled ones (q78: 115203811.2 vs 144004764).
                base.base.set_stats_shared(
                    op.base
                        .base
                        .stats_shared()
                        .map(|stats| stats.scale_by_expect_cnt(prop.expected_cnt, ctx.skew_ratio)),
                );
                base.base.set_schema_shared(op.base.base.schema_shared().cloned());
                base.set_children_req_props(child_props.into_iter().map(Some).collect());
                let physical = match strategy {
                    JoinStrategy::Hash(shape) => {
                        PhysicalPlan::HashJoin(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalHashJoin {
                            runtime_filter_list: Vec::new(),
                            base: {
                                let mut base = base;
                                // Go's `Init` stores the physical join's own TP.
                                base.base.set_tp("HashJoin");
                                base
                            },
                            concurrency: ctx.hash_join_concurrency,
                            join_type: op.join_type,
                            inner_child_idx: shape.inner_idx,
                            use_outer_to_build: shape.use_outer_to_build,
                            left_join_keys: left_columns.clone(),
                            right_join_keys: right_columns.clone(),
                            is_null_eq: is_null_eq.clone(),
                            equal_conditions: op.equal_conditions.clone(),
                            na_equal_conditions: op.na_eq_conditions.clone(),
                            left_conditions: op.left_conditions.clone(),
                            right_conditions: op.right_conditions.clone(),
                            other_conditions: op.other_conditions.clone(),
                            default_values: op.default_values.clone(),
                            store_tp: Default::default(),
                            mpp_shuffle_join: false,
                        }))
                    }
                    JoinStrategy::Merge {
                        left_keys,
                        right_keys,
                        desc,
                    } => {
                        let Some(left_join_keys) = left_keys
                            .into_iter()
                            .map(|key| column(&left_columns, key.unique_id))
                            .collect::<Option<Vec<_>>>()
                        else {
                            continue;
                        };
                        let Some(right_join_keys) = right_keys
                            .into_iter()
                            .map(|key| column(&right_columns, key.unique_id))
                            .collect::<Option<Vec<_>>>()
                        else {
                            continue;
                        };
                        // Go `getEnforcedMergeJoin`: a keyless merge join (the
                        // keys' collations conflict) evaluates its equal
                        // conditions as other conditions.
                        let mut other_conditions = op.other_conditions.clone();
                        if left_join_keys.is_empty() {
                            other_conditions.extend(
                                op.equal_conditions
                                    .iter()
                                    .cloned()
                                    .map(tidb_expr::expression::Expression::from),
                            );
                        }
                        let mut merge_join = tidb_planner_core_operator_physicalop::PhysicalMergeJoin {
                            base: {
                                let mut base = base;
                                // Go's `Init` stores the physical join's own TP.
                                base.base.set_tp("MergeJoin");
                                base
                            },
                            join_type: op.join_type,
                            left_join_keys,
                            right_join_keys,
                            is_null_eq: Vec::new(),
                            left_conditions: op.left_conditions.clone(),
                            right_conditions: op.right_conditions.clone(),
                            other_conditions,
                            default_values: op.default_values.clone(),
                            desc,
                            compare_funcs: Vec::new(),
                        };
                        merge_join.init_compare_funcs();
                        PhysicalPlan::MergeJoin(tidb_planner_core_operator_physicalop::PlanBox::new(merge_join))
                    }
                    JoinStrategy::Index {
                        outer_idx,
                        kind,
                        keep_outer_order,
                        ..
                    } => {
                        let (outer_join_keys, inner_join_keys) = if outer_idx == 0 {
                            (left_columns.clone(), right_columns.clone())
                        } else {
                            (right_columns.clone(), left_columns.clone())
                        };
                        let physical_index_join = tidb_planner_core_operator_physicalop::PhysicalIndexJoin {
                            base: {
                                let mut base = base;
                                // Go's `Init` stores the physical join's own TP.
                                base.base.set_tp(match kind {
                                    tidb_planner_core_operator_physicalop::IndexJoinKind::IndexJoin => "IndexJoin",
                                    tidb_planner_core_operator_physicalop::IndexJoinKind::IndexHashJoin => "IndexHashJoin",
                                });
                                base
                            },
                            join_type: op.join_type,
                            inner_child_idx: 1 - outer_idx,
                            inner_access_table_id: None,
                            inner_access_index_id: None,
                            from_decorrelated_apply: op.from_decorrelated_apply && outer_idx == 0,
                            left_join_keys: left_columns.clone(),
                            right_join_keys: right_columns.clone(),
                            outer_join_keys,
                            inner_join_keys,
                            is_null_eq: is_null_eq.clone(),
                            left_conditions: op.left_conditions.clone(),
                            right_conditions: op.right_conditions.clone(),
                            other_conditions: op.other_conditions.clone(),
                            default_values: op.default_values.clone(),
                            outer_hash_keys: Vec::new(),
                            inner_hash_keys: Vec::new(),
                            equal_conditions: op.equal_conditions.clone(),
                            ranges: tidb_ranger::types::Ranges::default(),
                            key_off2_idx_off: Vec::new(),
                            idx_col_lens: Vec::new(),
                            compare_filters: None,
                            range_rebuild: None,
                        };
                        // Go `constructIndexJoin` / `constructIndexHashJoin`.
                        match kind {
                            tidb_planner_core_operator_physicalop::IndexJoinKind::IndexJoin => {
                                PhysicalPlan::IndexJoin(tidb_planner_core_operator_physicalop::PlanBox::new(physical_index_join))
                            }
                            tidb_planner_core_operator_physicalop::IndexJoinKind::IndexHashJoin => {
                                PhysicalPlan::IndexHashJoin(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalIndexHashJoin {
                                    physical_index_join,
                                    keep_outer_order,
                                }))
                            }
                        }
                    }
                };
                joins.push(physical);
            }
            // Go constructs the hash-join candidates BEFORE the index-join
            // family (`getHashJoins` runs first in
            // `exhaustPhysicalPlans4LogicalJoin`), so their plan ids are lower;
            // the returned list still processes merge/index candidates first
            // (`joins = append(joins, mergeJoins/indexJoins...)` then hash).
            // Partition the constructed plans the same way: hashes burned
            // first above, processing order non-hash first here.
            let (hashes, others): (Vec<_>, Vec<_>) = joins
                .into_iter()
                .partition(|candidate| matches!(candidate, PhysicalPlan::HashJoin(_)));
            if !reduced.has_na_keys && prop.index_join_prop.is_none() {
                let mut only_index_hash_join = false;
                tidb_failpoint::inject("github.com/pingcap/tidb/pkg/planner/core/MockOnlyEnableIndexHashJoinV2", |value| {
                    only_index_hash_join = value.bool() && !ctx.in_restricted_sql;
                });
                if only_index_hash_join {
                    let index_hash_joins = others
                        .into_iter()
                        .filter(|candidate| matches!(candidate, PhysicalPlan::IndexHashJoin(_)))
                        .collect();
                    return Ok(one(index_hash_joins));
                }
            }
            // Go: the MPP joins first, then merge and index joins, then hash.
            let mut joins = mpp_joins;
            joins.extend(others);
            joins.extend(hashes);
            // Go returns a forced HashJoin/MergeJoin family immediately
            // (`if forced && len(hashJoins) > 0`, then PreferMergeJoin).
            // IndexJoin hints remain undecided until the inner task builds.
            let tidb_hash_join = |candidate: &PhysicalPlan| {
                matches!(candidate, PhysicalPlan::HashJoin(join)
                    if join.store_tp != tidb_kv::store_type::StoreType::TiFlash)
            };
            for hash in [true, false] {
                if joins.iter().any(|candidate| {
                    if hash {
                        hash_hints.forced && tidb_hash_join(candidate)
                    } else {
                        matches!(candidate, PhysicalPlan::MergeJoin(_))
                            && logical_join_hint_applies(ctx, plan, candidate)
                    }
                }) {
                    joins.retain(|candidate| {
                        if hash {
                            tidb_hash_join(candidate)
                        } else {
                            matches!(candidate, PhysicalPlan::MergeJoin(_))
                        }
                    });
                    return Ok(one(joins));
                }
            }
            Ok((one(joins).0, op.prefer_join_type == 0))
        }
        LogicalPlan::Apply(op) => {
            // Go `exhaustPhysicalPlans4LogicalApply`: Apply can preserve only
            // an order supplied by its OUTER child and never runs as MPP.
            let outer_schema = plan
                .children()
                .first()
                .and_then(LogicalPlan::schema)
                .ok_or_else(|| PlanError::internal("LogicalApply has no outer schema"))?;
            if prop.task_tp == TaskType::Mpp
                || !prop.sort_items.iter().all(|item| {
                    outer_schema
                        .columns
                        .iter()
                        .any(|column| column.unique_id == item.col.unique_id)
                })
            {
                if let Some(sink) = ctx.mpp_warning_sink {
                    sink.raise_mpp_warning(
                        format_args!("MPP mode may be blocked because operator `Apply` is not supported now."),
                    );
                }
                return Ok((Vec::new(), true));
            }

            let outer_stats = plan.children().first().and_then(LogicalPlan::stats_info);
            let outer_rows = outer_stats.map_or(0.0, tidb_planner_property::stats_info::StatsInfo::row_count);
            let stats = op.base().base.stats_shared().cloned();
            let apply_rows = stats
                .as_deref()
                .map_or(0.0, tidb_planner_property::stats_info::StatsInfo::row_count);
            // Go only adjusts an Apply's outer requirement for ordered output.
            // Reuse the same helper as index and natural merge joins.
            let outer_expected_cnt = if prop.is_sort_item_empty() {
                f64::MAX
            } else {
                calc_child_expected_cnt(
                    prop.expected_cnt, true, outer_rows, apply_rows, ctx.ordering_index_selectivity_ratio,
                )
            };
            let outer_prop = PhysicalProperty {
                sort_items: prop.sort_items.clone(),
                task_tp: TaskType::Root,
                expected_cnt: outer_expected_cnt,
                can_add_enforcer: false,
                mpp_partition_cols: Vec::new(),
                mpp_partition_tp: Default::default(),
                sort_items_for_partition: Vec::new(),
                cte_producer_status: prop.cte_producer_status,
                vector_prop: Default::default(),
                no_cop_push_down: true,
                advisory_sort_items: Vec::new(),
                index_join_prop: None,
                partial_order_info: prop.partial_order_info.clone(),
                skip_scan_info: None,
            };
            let inner_prop = PhysicalProperty {
                cte_producer_status: prop.cte_producer_status,
                no_cop_push_down: prop.no_cop_push_down,
                ..PhysicalProperty::default()
            };

            // Cache hits reuse correlated keys across outer rows. Apply output
            // may shrink (semi join) or multiply (LATERAL), so it is not the
            // population whose NDV determines reuse.
            let can_use_cache = outer_stats.is_some_and(|stats| {
                if stats.row_count() == 0.0 || ctx.apply_cache_capacity <= 0 {
                    return false;
                }
                let ids = op
                    .cor_cols
                    .iter()
                    .map(|column| column.column.unique_id)
                    .collect::<Vec<_>>();
                let (ndv, _) = tidb_planner_cardinality::derive_stats::
                    estimate_cols_ndv_with_matched_len_and_skew_ratio(
                        &ids,
                        stats,
                        ctx.group_ndv_skew_ratio,
                    );
                1.0 - ndv / stats.row_count() > 0.1
            });
            let (left_join_keys, right_join_keys, is_null_eq, _) = op.join.get_join_keys();
            // Go `GetHashJoin` builds the hash join the Apply embeds: one per
            // index-join-pushed side with an index join prop, else one, and
            // `PhysicalApply.Init` then draws a fresh id of its own.
            let hash_joins_built = if prop.index_join_prop.is_some() { 2 } else { 1 };
            for _ in 0..hash_joins_built {
                ctx.allocator.alloc();
            }
            let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
                ctx.allocator,
                tidb_planner_core_operator_logicalop::LogicalApply::TYPE,
                op.base().base.query_block_offset(),
            );
            base.base.set_stats_shared(
                stats.map(|stats| stats.scale_by_expect_cnt(prop.expected_cnt, ctx.skew_ratio)),
            );
            base.base.set_schema_shared(op.base().base.schema_shared().cloned());
            base.set_children_req_props(vec![Some(outer_prop), Some(inner_prop)]);
            let apply = tidb_planner_core_operator_physicalop::PhysicalApply {
                hash_join: tidb_planner_core_operator_physicalop::PhysicalHashJoin {
                    runtime_filter_list: Vec::new(),
                    base,
                    concurrency: ctx.hash_join_concurrency,
                    join_type: op.join.join_type,
                    inner_child_idx: 1,
                    use_outer_to_build: false,
                    left_join_keys,
                    right_join_keys,
                    is_null_eq,
                    equal_conditions: op.join.equal_conditions.clone(),
                    na_equal_conditions: op.join.na_eq_conditions.clone(),
                    left_conditions: op.join.left_conditions.clone(),
                    right_conditions: op.join.right_conditions.clone(),
                    other_conditions: op.join.other_conditions.clone(),
                    default_values: op.join.default_values.clone(),
                    store_tp: Default::default(),
                    mpp_shuffle_join: false,
                },
                can_use_cache,
                concurrency: 0,
                // Go sets `KeepOrder` in postOptimize `enableParallelApply`.
                keep_order: false,
                outer_schema: op.cor_cols.clone(),
                no_decorrelate: op.no_decorrelate,
            };
            Ok(one(vec![PhysicalPlan::Apply(tidb_planner_core_operator_physicalop::PlanBox::new(apply))]))
        }
        other => Err(PlanError::internal(format!(
            "exhaustPhysicalPlans over {} is not ported to the dispatcher",
            other.tp()
        ))),
    }
}

/// Go `findBestTask` (`find_best_task.go:605`) over the enum world.
pub fn find_best_task(
    plan: &LogicalPlan,
    prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
) -> Result<Task, PlanError> {
    // Operators with their own findBestTask override are routed first, as
    // Go's function-pointer wiring does. They are born in root tasks and
    // are never memoized poorly: the general tail below still stores them.
    let memoized = !has_own_unmemoized_find_best_task(plan);
    if memoized {
        task_key(&mut ctx.task_key, plan, prop);
        if let Some(cached) = ctx.task_map.get(ctx.task_key.as_slice()) {
            return Ok(cached.copy());
        }
    }
    let best = find_best_task_uncached(plan, prop, ctx, None)?;
    let best = finish_best_task(best, prop, ctx);
    if memoized {
        // The search above reused the buffer for its children's keys.
        task_key(&mut ctx.task_key, plan, prop);
        ctx.task_map.insert(Box::from(ctx.task_key.as_slice()), best.copy());
    }
    Ok(best)
}

/// A group expression of the cascades memo whose operator is being
/// implemented: Go's `GroupExpression` as `findBestTask`'s `super`, whose
/// children are its input groups.
#[derive(Clone, Copy)]
pub(crate) struct GroupExpressionRef<'m> {
    memo: &'m crate::cascades::memo::Memo<'m>,
    ge: crate::cascades::memo::GeId,
}

/// Go `physicalop.FindBestTask(ge, prop)` for a memo group expression: the
/// operator's search with each child task taken from its input group
/// (`impl.ImplementGroupAndCost`), and no operator task map -- the group
/// memoizes its best task instead ("only get the physical cache from
/// logicalOp under volcano mode").
///
/// # Errors
///
/// The physical search's failure.
pub(crate) fn find_best_task_4_group_expression(
    memo: &crate::cascades::memo::Memo<'_>,
    ge: crate::cascades::memo::GeId,
    prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
) -> Result<Task, PlanError> {
    let plan = memo.ge(ge).get_wrapped_logical_plan();
    let best = find_best_task_uncached(plan, prop, ctx, Some(GroupExpressionRef { memo, ge }))?;
    Ok(finish_best_task(best, prop, ctx))
}

fn finish_best_task(mut best: Task, prop: &PhysicalProperty, ctx: &DispatchContext<'_>) -> Task {
    // `IndexJoinProp` is not merely a costing hint: Go's selected inner task
    // must return `IndexJoinInfo` from the access path that accepted the
    // runtime probe. A structurally valid task that lost this bottom-up
    // receipt is not an index-join inner candidate. Mark it invalid here so
    // enumeration can continue with MergeJoin/HashJoin instead of aborting
    // later in `completePhysicalIndexJoin`.
    if prop.index_join_prop.is_some() && !task_has_index_join_info(&best) {
        best = Task::invalid_task();
    }
    if let Some(plan) = best.plan_mut() {
        apply_reader_cost_side_effects(plan, ctx.enable_paging);
    }
    best
}

/// Go `physicalop.FindBestTask` routes these operators to their own
/// `findBestTask4Logical*` before the generic `findBestTask`, and none of those
/// calls `GetTask`/`StoreTask`: every parent enumeration builds the operator
/// again and draws a fresh plan id. (`DataSource` keeps its own cache, which
/// the memo here stands in for.)
fn has_own_unmemoized_find_best_task(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableDual(_)
        | LogicalPlan::CTETable(_)
        | LogicalPlan::Show(_)
        | LogicalPlan::ShowDDLJobs(_)
        | LogicalPlan::MemTable(_) => true,
        LogicalPlan::CTE(op) => op.base.children().is_empty(),
        _ => false,
    }
}

/// Go's lookup-reader cost functions set `PhysicalIndexLookUpReader.Paging`
/// on the winning physical tree. The Rust coster is deliberately read-only,
/// so apply that same cost side effect before memoizing the selected task.
/// Whether [`apply_reader_cost_side_effects`] would change anything under
/// `plan`: only an index lookup's paging flag changes, so a subtree without
/// one is left untouched (a write would copy operators the search's other
/// candidates still share).
fn reader_cost_side_effects_pending(plan: &PhysicalPlan, enable_paging: bool) -> bool {
    let pending = match plan {
        PhysicalPlan::TableReader(reader) => reader
            .table_plan
            .as_ref()
            .is_some_and(|child| reader_cost_side_effects_pending(child, enable_paging)),
        PhysicalPlan::IndexReader(reader) => reader
            .index_plan
            .as_ref()
            .is_some_and(|child| reader_cost_side_effects_pending(child, enable_paging)),
        PhysicalPlan::IndexLookUpReader(reader) => {
            reader.paging
                != (enable_paging && reader.expected_cnt > 0 && reader.expected_cnt <= tidb_paging::THRESHOLD)
                || reader
                    .index_plan
                    .as_ref()
                    .is_some_and(|child| reader_cost_side_effects_pending(child, enable_paging))
                || reader
                    .table_plan
                    .as_ref()
                    .is_some_and(|child| reader_cost_side_effects_pending(child, enable_paging))
        }
        PhysicalPlan::IndexMergeReader(reader) => {
            reader
                .partial_plans_raw
                .iter()
                .any(|child| reader_cost_side_effects_pending(child, enable_paging))
                || reader
                    .table_plan
                    .as_ref()
                    .is_some_and(|child| reader_cost_side_effects_pending(child, enable_paging))
        }
        _ => false,
    };
    pending
        || plan
            .children()
            .iter()
            .any(|child| reader_cost_side_effects_pending(child, enable_paging))
}

fn apply_reader_cost_side_effects(plan: &mut PhysicalPlan, enable_paging: bool) {
    if !reader_cost_side_effects_pending(plan, enable_paging) {
        return;
    }
    match plan {
        PhysicalPlan::TableReader(reader) => {
            if let Some(child) = reader.table_plan.as_mut() {
                apply_reader_cost_side_effects(child, enable_paging);
            }
        }
        PhysicalPlan::IndexReader(reader) => {
            if let Some(child) = reader.index_plan.as_mut() {
                apply_reader_cost_side_effects(child, enable_paging);
            }
        }
        PhysicalPlan::IndexLookUpReader(reader) => {
            reader.paging = enable_paging
                && reader.expected_cnt > 0
                && reader.expected_cnt <= tidb_paging::THRESHOLD;
            if let Some(child) = reader.index_plan.as_mut() {
                apply_reader_cost_side_effects(child, enable_paging);
            }
            if let Some(child) = reader.table_plan.as_mut() {
                apply_reader_cost_side_effects(child, enable_paging);
            }
        }
        PhysicalPlan::IndexMergeReader(reader) => {
            for child in &mut reader.partial_plans_raw {
                apply_reader_cost_side_effects(child, enable_paging);
            }
            if let Some(child) = reader.table_plan.as_mut() {
                apply_reader_cost_side_effects(child, enable_paging);
            }
        }
        _ => {}
    }
    for child in plan.base_mut().children_mut() {
        apply_reader_cost_side_effects(child, enable_paging);
    }
}

fn task_has_index_join_info(task: &Task) -> bool {
    match task {
        Task::Root(root) => root.index_join_info.is_some(),
        Task::Cop(cop) => cop.index_join_info.is_some(),
        Task::Mpp(_) => false,
    }
}

/// Go `admitIndexJoinInnerChildPattern` (`exhaust_physical_plans.go:645`):
/// whether `plan` may appear on the inner side of an index join. `DataSource`
/// is unconditionally admitted here (barring a TiFlash-preferred read, which
/// this port's TiFlash-less DataSource never carries); Selection, Projection,
/// an inner-type Join and a group-key-matching Aggregation are admitted only
/// when `multi_pattern` (Go's `tidb_enable_inl_join_inner_multi_pattern`,
/// default ON) holds; everything else, including Sort/Limit/TopN/Window and
/// any non-inner Join, is refused -- Go's own comment: "index join inner side
/// couldn't allow join, sort, limit, because they are Optimization Fence."
fn admits_index_join_inner_child_pattern(
    plan: &LogicalPlan,
    property: &tidb_planner_property::IndexJoinRuntimeProp,
    multi_pattern: bool,
) -> bool {
    match plan {
        LogicalPlan::DataSource(ds) => {
            ds.prefer_store_type & tidb_planner_core_operator_logicalop::data_source::PREFER_TIFLASH == 0
        }
        LogicalPlan::Selection(_) | LogicalPlan::Projection(_) => multi_pattern,
        LogicalPlan::Join(join) => {
            multi_pattern && join.join_type == tidb_planner_core_base::LogicalJoinType::Inner
        }
        LogicalPlan::Aggregation(agg) => {
            if !multi_pattern {
                return false;
            }
            // Go `checkIndexJoinInnerTaskWithAgg`: an inner join key that
            // reaches the DataSource must be a bare GROUP BY column, so
            // grouping cannot split rows the probe expects to find intact.
            let groups = agg.get_group_by_cols();
            let mut child = plan;
            let schema = loop {
                if let LogicalPlan::DataSource(ds) = child {
                    break ds.base.base.schema();
                }
                let [next] = child.children() else {
                    return false;
                };
                child = next;
            };
            let Some(schema) = schema else {
                return false;
            };
            property
                .inner_join_keys()
                .iter()
                .filter(|key| schema.contains(key))
                .all(|key| {
                    groups
                        .iter()
                        .any(|column| column.unique_id == key.unique_id)
                })
        }
        LogicalPlan::UnionScan(_) => true,
        _ => false,
    }
}

/// Go builds every index join candidate (`constructIndexJoinStatic` /
/// `constructIndexHashJoinStatic`) before any hint drops it, so a dropped
/// candidate has still spent its plan ids: one, plus the embedded
/// `PhysicalIndexJoin` of an index hash join.
fn burn_index_join_candidate_ids(
    ctx: &DispatchContext<'_>,
    join: &tidb_planner_core_operator_logicalop::LogicalJoin,
    strategy: &crate::find_best_task::JoinStrategy,
) {
    let crate::find_best_task::JoinStrategy::Index { kind, .. } = strategy else {
        return;
    };
    let query_block_offset = join.base.base.query_block_offset();
    if matches!(kind, tidb_planner_core_operator_physicalop::IndexJoinKind::IndexHashJoin) {
        let _ = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(ctx.allocator, "IndexJoin", query_block_offset);
    }
    let _ = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(ctx.allocator, join.base.base.tp(), query_block_offset);
}

/// Go `logicalop.CanSelfBeingPushedToCopImpl(lp, storeTp)` for the operators
/// that reach the generic `findBestTask` (a `DataSource` answers for itself).
/// `tiflash` is `storeTp == kv.TiFlash`; TiKV pushes none of these. An operator
/// outside the list raises the enforced-MPP warning, whatever the store.
fn can_self_be_pushed_to_cop(plan: &LogicalPlan, tiflash: bool, ctx: &DispatchContext<'_>) -> bool {
    match plan {
        LogicalPlan::UnionAll(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Projection(_)
        | LogicalPlan::Sequence(_)
        | LogicalPlan::Expand(_)
        | LogicalPlan::Selection(_)
        | LogicalPlan::Join(_)
        | LogicalPlan::Window(_) => tiflash,
        LogicalPlan::Aggregation(aggregation) => tiflash && !aggregation.no_cop_push_down,
        // "currently logicalLimit and logicalTopN can not be fully pushed
        // down to tiFlash" (issues/61961).
        LogicalPlan::Limit(_) | LogicalPlan::TopN(_) => false,
        LogicalPlan::CTE(cte) => {
            tiflash
                && cte.cte.as_ref().is_none_or(|class| {
                    class.read().unwrap().recursive_part_logical_plan.is_none()
                })
        }
        other => {
            if let Some(sink) = ctx.mpp_warning_sink {
                sink.raise_mpp_warning(format_args!(
                    "MPP mode may be blocked because operator `{}` is not supported now.",
                    other.tp()
                ));
            }
            false
        }
    }
}

fn find_best_task_uncached(
    plan: &LogicalPlan,
    prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
    ge: Option<GroupExpressionRef<'_>>,
) -> Result<Task, PlanError> {
    // Go `physicalop.FindBestTask` (5d9691285f3): a skip-scan request reaches
    // only a DataSource, through projections, with nothing to enforce.
    if prop.skip_scan_info.is_some()
        && (prop.can_add_enforcer
            || prop.index_join_prop.is_some()
            || prop.is_sort_item_empty()
            || !matches!(plan, LogicalPlan::DataSource(_) | LogicalPlan::Projection(_)))
    {
        return Ok(Task::invalid_task());
    }
    match plan {
        LogicalPlan::TableDual(op) => {
            return Ok(tidb_planner_core_operator_physicalop::find_best_task_4_logical_table_dual(
                op,
                prop,
                ctx.allocator,
            ));
        }
        LogicalPlan::CTETable(op) => {
            return Ok(tidb_planner_core_operator_physicalop::find_best_task_4_logical_cte_table(
                op,
                prop,
                ctx.allocator,
            ));
        }
        LogicalPlan::CTE(op) if op.base.children().is_empty() => {
            // Go `checkOpSelfSatisfyPropTaskTypeRequirement`.
            let self_satisfies_task_type = match prop.task_tp {
                TaskType::Mpp => can_self_be_pushed_to_cop(plan, true, ctx),
                TaskType::CopSingleRead | TaskType::CopMultiRead => can_self_be_pushed_to_cop(plan, false, ctx),
                _ => true,
            };
            return tidb_planner_core_operator_physicalop::find_best_task_4_logical_cte(
                op,
                prop,
                ctx.allocator,
                ctx.expression_evaluator,
                ctx.mpp_warning_sink,
                &crate::task_attach::CoreTaskAttacher,
                self_satisfies_task_type,
            );
        }
        LogicalPlan::Show(op) => {
            return Ok(tidb_planner_core_operator_physicalop::find_best_task_4_logical_show(
                op,
                prop,
                ctx.allocator,
            ));
        }
        LogicalPlan::ShowDDLJobs(op) => {
            return Ok(tidb_planner_core_operator_physicalop::find_best_task_4_logical_show_ddl_jobs(
                op,
                prop,
                ctx.allocator,
            ));
        }
        LogicalPlan::DataSource(op) => {
            return find_best_task_4_logical_data_source(op, prop, ctx);
        }
        LogicalPlan::MemTable(op) => {
            return find_best_task_4_logical_mem_table(plan, op, prop, ctx);
        }
        _ => {}
    }

    // `findBestTask` (`find_best_task.go:624`): before anything else, an
    // operator asked to serve as an index join's inner side must match one
    // of Go's admitted walk-through patterns (Selection, Projection, an
    // inner-type Join, a group-key-matching Aggregation, or UnionScan --
    // `admitIndexJoinInnerChildPattern`). Everything else (Sort, Limit,
    // TopN, Window, a non-inner Join, ...) is an "optimization fence" and is
    // refused immediately, even before `exhaustPhysicalPlans` runs, exactly
    // as Go's own comment states. `DataSource` has its own override above
    // and never reaches this generic tail.
    if let Some(index_join_prop) = prop.index_join_prop.as_ref() {
        if !admits_index_join_inner_child_pattern(
            plan,
            index_join_prop,
            ctx.enable_inl_join_inner_multi_pattern,
        ) {
            return Ok(Task::invalid_task());
        }
    }

    // Go `checkOpSelfSatisfyPropTaskTypeRequirement`: before anything else, an
    // operator asked for a coprocessor or MPP task must itself be pushable
    // (`CanSelfBeingPushedToCopImpl`). An operator it does not list raises the
    // enforced-MPP warning and the search answers the invalid task.
    if matches!(
        prop.task_tp,
        TaskType::CopSingleRead | TaskType::CopMultiRead | TaskType::Mpp
    ) && !can_self_be_pushed_to_cop(plan, prop.task_tp == TaskType::Mpp, ctx)
    {
        return Ok(Task::invalid_task());
    }

    // `prop.TaskTp != RootTaskType && !IsFlashProp()`: a cop requirement is
    // the invalid task, Go's own early answer ("Currently all plan cannot
    // totally push down to TiKV"). A flash (MPP) requirement is NOT refused
    // here: `LogicalExpand` hands its child an MPP property whenever the
    // session allows MPP, and Go enumerates that child's physical candidates
    // (allocating their plan ids) before the source finds no replica.
    // A skip-scan request passes through: its projection asks a cop child.
    if prop.task_tp != TaskType::Root && !prop.is_flash_prop() && prop.skip_scan_info.is_none() {
        return Ok(Task::invalid_task());
    }

    let mut can_add_enforcer = prop.can_add_enforcer;

    let mut new_prop = prop.clone_essential_fields();
    // Go restores `IndexJoinProp` immediately after
    // `CloneEssentialFields`, whose contract deliberately omits it. The
    // operator-specific `admitIndexJoinProp(s)` functions then decide which
    // child may inherit it.
    new_prop.index_join_prop = prop.index_join_prop.clone();
    // Enumeration still uses the same request and needs its scan constraints.
    new_prop.skip_scan_info = prop.skip_scan_info.clone();
    // Go `canPassNullsHighProp`: whether the operator passes a NULLs-high sort
    // property (`SortItem::nulls_high`) to its child unchanged. Operators that
    // order or merge rows themselves (merge join, stream agg, union scan...)
    // only know the default NULL order, so they must not receive one.
    let can_pass_nulls_high = matches!(plan, LogicalPlan::Selection(_) | LogicalPlan::Projection(_));
    let (mut plans_fits_prop, hint_works_with_prop) = if new_prop.has_nulls_high() && !can_pass_nulls_high {
        (Vec::new(), true)
    } else {
        exhaust_physical_plans(plan, &new_prop, ctx)?
    };
    if !hint_works_with_prop
        && !new_prop.is_sort_item_empty()
        && new_prop.index_join_prop.is_none()
        && new_prop.skip_scan_info.is_none()
    {
        can_add_enforcer = true;
    }

    let plans_need_enforce = if can_add_enforcer {
        let mut empty = new_prop;
        empty.sort_items = Vec::new();
        empty.sort_items_for_partition = Vec::new();
        empty.expected_cnt = f64::MAX;
        empty.mpp_partition_cols.clear();
        empty.mpp_partition_tp = Default::default();
        let (mut enforced, hint_can_work) = exhaust_physical_plans(plan, &empty, ctx)?;
        // IndexJoin hint applicability is known only after child tasks build.
        let contains_index_join = |slices: &[Vec<PhysicalPlan>]| {
            slices
                .iter()
                .flatten()
                .any(|p| p.as_index_join().is_some())
        };
        if !contains_index_join(&plans_fits_prop) && !contains_index_join(&enforced) {
            if hint_can_work && !hint_works_with_prop {
                plans_fits_prop.clear();
            }
            if !hint_can_work && !hint_works_with_prop && !prop.can_add_enforcer {
                enforced.clear();
            }
        }
        enforced
    } else {
        Vec::new()
    };

    let (best_task, preferred) =
        enumerate_physical_plans_4_task(plan, plans_fits_prop, prop, false, ctx, ge)?;
    if preferred && !best_task.invalid() {
        return Ok(best_task);
    }
    let (cur_task, preferred) =
        enumerate_physical_plans_4_task(plan, plans_need_enforce, prop, true, ctx, ge)?;
    if (preferred && !cur_task.invalid()) || compare_task_cost(ctx.coster, &cur_task, &best_task)? {
        return Ok(cur_task);
    }
    Ok(best_task)
}

fn find_best_task_4_logical_mem_table(
    logical: &LogicalPlan,
    mem_table: &tidb_planner_core_operator_logicalop::LogicalMemTable,
    prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
) -> Result<Task, PlanError> {
    if prop.index_join_prop.is_some()
        || prop.mpp_partition_tp != tidb_planner_property::MppPartitionType::Any
    {
        return Ok(Task::invalid_task());
    }

    if prop.can_add_enforcer {
        let mut direct_prop = prop.clone();
        direct_prop.can_add_enforcer = false;
        let direct = find_best_task(logical, &direct_prop, ctx)?;
        if !direct.invalid() {
            return Ok(direct);
        }

        let mut unordered_prop = direct_prop;
        unordered_prop.sort_items.clear();
        let unordered = find_best_task(logical, &unordered_prop, ctx)?;
        return enforce_property_in(
            prop,
            unordered,
            ctx.allocator,
            ctx.expression_evaluator,
            ctx.mpp_warning_sink,
            &crate::task_attach::CoreTaskAttacher,
            None,
        );
    }

    if !prop.sort_items.is_empty() {
        return Ok(Task::invalid_task());
    }

    let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
        ctx.allocator,
        tidb_planner_core_operator_logicalop::LogicalMemTable::TYPE,
        mem_table.base.base.query_block_offset(),
    );
    base.base
        .set_stats_shared(mem_table.base.base.stats_shared().cloned());
    base.base.set_schema_shared(mem_table.base.base.schema_shared().cloned());
    // Go's `buildMemTable` preserves the logical source's output names on the
    // physical scan. The result-field adapter uses these names for wildcard
    // queries; without them, virtual INFORMATION_SCHEMA tables expose
    // synthetic `Column#N` headers instead of their declared columns.
    base.base
        .set_output_names_shared(mem_table.base.base.output_names_shared().cloned());
    let physical = PhysicalPlan::MemTable(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalMemTable {
        base,
        db_name: mem_table.db_name.clone().into(),
        table: mem_table.table_info.clone(),
        columns: mem_table.columns.clone(),
        query_time_range: mem_table.query_time_range.clone(),
        extractor: mem_table.extractor.clone(),
    }));
    let mut root = tidb_planner_core_operator_physicalop::task::RootTask::default();
    root.set_plan(physical);
    Ok(Task::Root(root))
}

/// Go `tryToGetDualTask` (`find_best_task.go:749`): a pushed-down constant
/// that evaluates false turns the whole source into a dual — Go's
/// `WHERE FALSE` short-circuit, before any path is considered.
///
/// Go runs `expression.EvalBool`, which coerces EVERY constant type; this
/// port answers the spellings the rewriter produces for a constant-false
/// predicate — integer zero and NULL — and leaves other constant types
/// unshort-circuited rather than mis-coercing them (the source still plans,
/// just without the dual fast path).
pub(super) fn try_to_get_dual_task(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    ctx: &DispatchContext<'_>,
) -> Option<Task> {
    use tidb_expr::expression::Expression;
    for cond in &ds.pushed_down_conds {
        let Expression::Constant(constant) = cond else {
            continue;
        };
        if constant.deferred_expr.is_some() || constant.param_marker.is_some() {
            continue;
        }
        let is_false = matches!(constant.value, tidb_datatype::Datum::Null)
            || constant.value.as_int() == Some(0);
        if is_false {
            return Some(empty_range_dual_task(ds, ctx));
        }
    }
    None
}

/// Go's empty-range branch returns an uncacheable `PhysicalTableDual` before
/// converting the selected access path into a scan.  Keep the same shape for
/// both constant-false predicates and ranger-proven empty ranges.
pub(super) fn empty_range_dual_task(ds: &tidb_planner_core_operator_logicalop::DataSource, ctx: &DispatchContext<'_>) -> Task {
    let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
        ctx.allocator,
        tidb_planner_core_operator_logicalop::LogicalTableDual::TYPE,
        ds.base.base.query_block_offset(),
    );
    base.base.set_stats_shared(ds.base.base.stats_shared().cloned());
    base.base.set_schema_shared(ds.base.base.schema_shared().cloned());
    let dual = PhysicalPlan::TableDual(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableDual { base, row_count: 0 }));
    let mut root = tidb_planner_core_operator_physicalop::task::RootTask::default();
    root.set_plan(dual);
    Task::Root(root)
}

/// Go's `[]*util.ByItems` built from a property's sort items.
pub(super) fn sort_items_to_by_items(items: &[tidb_planner_property::SortItem]) -> Vec<tidb_expression_aggregation::ByItems> {
    items
        .iter()
        .map(|item| tidb_expression_aggregation::ByItems {
            expr: tidb_expr::expression::Expression::Column(item.col.clone()),
            desc: item.desc,
            nulls_high: item.nulls_high,
        })
        .collect()
}

/// Go `BatchPointGetPlan.PrunePartitionsAndValues` under `SinglePartition`: a
/// batch over one partition reads only the keys that route to it. The
/// partition may hold rows of other keys (EXCHANGE PARTITION WITHOUT
/// VALIDATION), which are not its to return. `offsets` names the key's columns.
pub(super) fn ranges_of_single_partition(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    physical_id: i64,
    mut ranges: tidb_ranger::types::Ranges,
    ctx: &dyn tidb_exprctx::Columns,
    offsets: impl FnOnce(&tidb_table::tables::TableCommon) -> Vec<usize>,
) -> tidb_ranger::types::Ranges {
    let Some(table) = ds.table.as_ref().filter(|table| physical_id != ds.table_id() && table.partition().is_some()) else {
        return ranges;
    };
    let offsets = offsets(table);
    // `_tidb_rowid` names no column, so every key stays: it says nothing of
    // its row's partition. (Go routes it as the first column's value and
    // loses the rows that disagree.)
    if offsets.is_empty() {
        return ranges;
    }
    let mut row = vec![tidb_datatype::Datum::Null; table.columns().len()];
    ranges.retain(|range| {
        for (offset, value) in offsets.iter().zip(&range.low_val) {
            row[*offset] = value.clone();
        }
        matches!(table.row_partition_route(&row, ctx), Ok(Some((_, id))) if id == physical_id)
    });
    ranges
}

/// Go `AddExtraPhysTblIDColumn`: appends the partition id an index entry or
/// row belongs to -- its info to `columns`, its column to `schema` -- unless
/// `columns` already holds it. Reports whether a column was added.
pub(super) fn add_extra_phys_tbl_id_column(
    ctx: &DispatchContext<'_>,
    columns: &mut Vec<tidb_model::GoShared<tidb_model::ColumnInfo>>,
    schema: &mut Vec<tidb_expr::column::Column>,
) -> bool {
    // Not adding the ExtraPhysTblID if already exists
    if columns
        .iter()
        .any(|column| column.read().id == tidb_model::column::EXTRA_PHYS_TBL_ID)
    {
        return false;
    }
    columns.push(tidb_model::GoShared::new(tidb_model::ColumnInfo::new_extra_phys_tbl_id_col_info()));
    let mut column = tidb_expr::column::Column::new(
        ctx.column_ids.map(|ids| ids.alloc()).unwrap_or_default(),
        tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
    );
    column.id = tidb_model::column::EXTRA_PHYS_TBL_ID;
    column.orig_name = tidb_ast::Name::new_static("_tidb_tid");
    schema.push(column);
    true
}

/// Go `ds.HandleCols` as `util.HandleCols`: the integer handle's column, or
/// the clustered key's columns under the table's primary index; `None` once
/// column pruning dropped the handle.
pub(super) fn data_source_handle_cols(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
) -> Option<tidb_planner_util::handle_cols::HandleCols> {
    let first = ds.handle_cols.first()?;
    if ds.handle_is_int {
        return Some(tidb_planner_util::handle_cols::HandleCols::Int(tidb_planner_util::handle_cols::IntHandleCols {
            col: first.clone(),
        }));
    }
    common_handle_cols(ds, ds.handle_cols.clone())
}

/// Go `util.NewCommonHandleCols` over the table's primary index.
pub(crate) fn common_handle_cols(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    columns: Vec<tidb_expr::column::Column>,
) -> Option<tidb_planner_util::handle_cols::HandleCols> {
    let tbl_info = ds.table_info.clone()?;
    let idx_info = tbl_info.read().indices.iter_deref().find(|index| index.read().primary)?;
    Some(tidb_planner_util::handle_cols::HandleCols::Common(tidb_planner_util::handle_cols::CommonHandleCols {
        tbl_info,
        idx_info,
        columns,
    }))
}

/// Go `hasV0NewCollationStringHandle`.
/// Go `PhysicalIndexScan.AddSelectionConditionForGlobalIndex`
/// (`physical_index_scan.go:443`): a global index holds every partition's
/// entries, so its scan keeps only the partitions the statement reads --
/// `in(_tidb_tid, ids)` over the partition id each entry records, or the
/// impossible id -1 when none survive. A full partition set keeps out the
/// partitions an in-flight TRUNCATE / DROP / ADD PARTITION hides
/// (`not(in(_tidb_tid, IDsInDDLToIgnore))`), and adds nothing when none is.
///
/// Go reaches the surviving set through `partitionpruning.PartitionPruning`,
/// whose HASH and plain RANGE pruners `PlanID.Add(1)` before parsing the
/// partition expression (`generateHashPartitionExpr`,
/// `MakePartitionByFnCol`): every global index scan over such a table spends
/// one plan id here, whatever survives.
pub(super) fn add_selection_condition_for_global_index(
    allocator: &PlanIdAllocator,
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    scan_schema: Option<&tidb_expr::schema::Schema>,
) -> Option<tidb_expr::expression::Expression> {
    use tidb_expr::expression::Expression;
    if !index.read().global {
        return None;
    }
    let column = scan_schema?
        .columns
        .iter()
        .find(|column| column.id == tidb_model::column::EXTRA_PHYS_TBL_ID)?
        .clone();
    let spends_plan_id = ds
        .table_info
        .as_ref()
        .and_then(|info| info.read().get_partition_info())
        .is_some_and(|partition| {
            let partition = partition.read();
            partition.partition_type == tidb_ast::PartitionType::HASH
                || (partition.partition_type == tidb_ast::PartitionType::RANGE && partition.columns.is_empty())
        });
    if spends_plan_id {
        allocator.alloc();
    }
    let access = ds.dynamic_partition_access.as_ref()?;
    // Go `pInfo.IDsInDDLToIgnore()`.
    let ignored: Vec<i64> = ds
        .table_info
        .as_ref()
        .and_then(|info| info.read().get_partition_info())
        .map(|partition| partition.read().ids_in_ddl_to_ignore().snapshot())
        .unwrap_or_default();
    let long_long = tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong);
    let constant = |id: i64| {
        Expression::Constant(tidb_expr::constant::Constant::new(
            tidb_datatype::Datum::Int(id),
            long_long.clone(),
        ))
    };
    if access.all_partitions {
        // Go: "Filter away partitions that may exists in Global Index, but
        // should not be seen."
        if ignored.is_empty() {
            return None;
        }
        let mut args = vec![Expression::Column(column)];
        args.extend(ignored.into_iter().map(constant));
        let condition =
            tidb_expr::new_function_internal(&tidb_exprctx::NoColumns, "in", long_long.clone(), args)?;
        return tidb_expr::new_function_internal(
            &tidb_exprctx::NoColumns,
            "not",
            long_long,
            vec![condition],
        );
    }
    let ids = access
        .partitions
        .iter()
        .filter_map(|name| {
            ds.partition_definition_names()
                .iter()
                .position(|candidate| tidb_mysql::lowercase_equal(candidate, name))
                .and_then(|position| ds.partition_definition_ids().get(position).copied())
        })
        // Go's `ignoreMap`: a partition the DDL hides is never read.
        .filter(|id| !ignored.contains(id))
        .collect::<Vec<_>>();
    let mut args = vec![Expression::Column(column)];
    if ids.is_empty() {
        args.push(constant(-1));
    } else {
        args.extend(ids.into_iter().map(constant));
    }
    tidb_expr::new_function_internal(&tidb_exprctx::NoColumns, "in", long_long, args)
}

/// Go `matchPartialOrderProperty` (`find_best_task.go:1260`). A prefix index
/// can provide the requested TopN prefix only when all index-definition
/// columns line up with the ORDER BY columns, the final definition column is
/// a prefix column, and no earlier definition column is truncated.
pub(super) fn match_partial_order_property(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    partial: &tidb_planner_property::PartialOrderInfo,
) -> Option<tidb_planner_property::PartialOrderMatchResult> {
    if partial.sort_items.is_empty() || !partial.all_same_order().0 {
        return None;
    }
    let index_columns = &index.read().columns;
    if index_columns.is_empty() || index_columns.len() > partial.sort_items.len() {
        return None;
    }
    if index_columns.iter_deref().last()?.read().length == tidb_datatype::UNSPECIFIED_LENGTH {
        return None;
    }
    let mut prefix = None;
    for (position, index_column) in index_columns.iter_deref().enumerate() {
        let column = ds.schema_column_for_index_column(&index_column.read())?;
        let order = partial.sort_items.get(position)?;
        if column.unique_id != order.col.unique_id {
            return None;
        }
        // Go IndexInfo2FullCols normalizes a declared full-length prefix.
        let length = if column
            .ret_type
            .as_deref()
            .is_some_and(|field_type| field_type.flen() == index_column.read().length)
        {
            tidb_datatype::UNSPECIFIED_LENGTH
        } else {
            index_column.read().length
        };
        if length != tidb_datatype::UNSPECIFIED_LENGTH {
            if position + 1 != index_columns.len() {
                return None;
            }
            prefix = Some((column.clone(), length));
        }
    }
    let Some((prefix_col, prefix_len)) = prefix else {
        return None;
    };
    Some(tidb_planner_property::PartialOrderMatchResult {
        matched: true,
        prefix_col: Some(prefix_col),
        prefix_len: usize::try_from(prefix_len).ok()?,
    })
}

/// Go `isPointGetPath`.
pub(super) fn is_point_get_path(path: &tidb_planner_util::path::AccessPath) -> bool {
    if path.ranges.is_empty() {
        return false;
    }
    if !path.is_int_handle_path {
        let Some(index) = &path.index else {
            return false;
        };
        let index = index.read();
        if !index.unique || index.has_prefix_index() {
            return false;
        }
        let idx_cols_len = index.columns.len();
        if path.ranges.iter().any(|ran| ran.low_val.len() != idx_cols_len) {
            return false;
        }
    }
    path.ranges.iter().all(tidb_ranger::types::Range::is_point_non_nullable)
}

fn find_best_task_4_logical_data_source(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
) -> Result<Task, PlanError> {
    // IndexJoinProp takes Go's earlier, dedicated runtime-range return and
    // therefore never enters the enforcer branch.
    if let Some(runtime) = &prop.index_join_prop {
        return super::exhaust_physical_plans::get_best_index_join_inner_task_by_prop(ds, runtime, prop, ctx);
    }
    // Go `findBestTask4LogicalDataSource` handles `CanAddEnforcer` inside
    // the DataSource override, before entering the path loop.  First price
    // the property without the enforcer (Go re-enters through
    // `physicalop.FindBestTask`, where a required MPP partitioning is
    // invalid).  Then clear the order and the MPP partition requirement,
    // price the best path, and enforce the original property above it.
    // This branch is what makes `getEnforcedStreamAggs`' sorted child
    // property executable when no access path naturally provides the group
    // order.
    if !prop.can_add_enforcer {
        if prop.mpp_partition_tp != tidb_planner_property::MppPartitionType::Any {
            return Ok(Task::invalid_task());
        }
        return find_best_task_4_logical_data_source_without_enforcer(ds, prop, ctx);
    }
    let mut direct_prop = prop.clone();
    direct_prop.can_add_enforcer = false;
    let direct = find_best_task_4_logical_data_source(ds, &direct_prop, ctx)?;
    if !direct.invalid() && !ctx.explore_enforced_plan {
        return Ok(direct);
    }

    // Go clears the order and the MPP partition requirement alike; the
    // enforcer adds both back.
    let mut unordered_prop = prop.clone();
    unordered_prop.can_add_enforcer = false;
    unordered_prop.sort_items.clear();
    unordered_prop.mpp_partition_tp = tidb_planner_property::MppPartitionType::Any;
    let unordered = find_best_task_4_logical_data_source_without_enforcer(ds, &unordered_prop, ctx)?;
    let enforced = enforce_property_in(
        prop,
        unordered,
        ctx.allocator,
        ctx.expression_evaluator,
        ctx.mpp_warning_sink,
        &crate::task_attach::CoreTaskAttacher,
        None,
    )?;
    // Go `validateTableSamplePlan`: a sampled read answers in no order, and
    // the order an enforcer would add is refused.
    if ds.sample_info.is_some()
        && !enforced.invalid()
        && !matches!(enforced.plan(), Some(PhysicalPlan::TableSample(_)))
    {
        return Err(PlanError::from(
            tidb_expr::expression_errors::ERR_INVALID_TABLE_SAMPLE.gen_with_stack_by_args(&["plan not supported".into()]),
        ));
    }
    if compare_task_cost(ctx.coster, &direct, &enforced)? {
        return Ok(direct);
    }
    Ok(enforced)
}

fn filter_column_correlation(
    stats: &tidb_planner_property::stats_info::StatsInfo,
    filters: &[tidb_expr::expression::Expression],
    threshold: f64,
) -> (usize, Option<tidb_expr::column::Column>, f64) {
    let mut columns = std::collections::BTreeMap::new();
    for filter in filters {
        for column in tidb_expr::simple_expr::extract_columns(filter) {
            columns.entry(column.unique_id).or_insert(column);
        }
    }

    let column_count = columns.len();
    let mut max_correlation = 0.0_f64;
    let mut most_correlated_column = None;
    let mut found_histogram = false;
    if let Some(hist_coll) = stats.hist_coll() {
        for unique_id in columns.keys() {
            let Some(histogram) = hist_coll.histogram(*unique_id) else {
                continue;
            };
            let correlation = histogram
                .histogram
                .correlation;
            if !found_histogram || max_correlation.abs() < correlation.abs() {
                max_correlation = correlation;
                most_correlated_column = columns.get(unique_id).cloned();
                found_histogram = true;
            }
        }
    }
    let correlation_column = (column_count == 1 && max_correlation.abs() >= threshold)
        .then_some(most_correlated_column)
        .flatten();
    (column_count, correlation_column, max_correlation)
}

/// Applies Go's `AdjustRowCountForIndexScanByLimit` uniform scan estimate and
/// residual-filter ordering ratio. The caller decides whether this physical
/// index path is eligible for expected-count adjustment.
pub(super) fn adjust_index_scan_count_by_expected(
    count_after_access: f64,
    expected_count: f64,
    datasource_rows: f64,
    has_residual_filters: bool,
    ordering_ratio: f64,
) -> f64 {
    if expected_count >= datasource_rows {
        return count_after_access;
    }
    // Go `AdjustRowCountForIndexScanByLimit` records the ratio whenever it
    // runs.
    crate::plan_cost_ver2::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_ORDERING_IDX_SEL_RATIO);
    if count_after_access <= 0.0 {
        return count_after_access;
    }
    let selectivity = datasource_rows / count_after_access;
    let mut row_count = count_after_access.min(expected_count / selectivity);
    if count_after_access > row_count && ordering_ratio > 0.0 && has_residual_filters {
        row_count += (count_after_access - row_count) * ordering_ratio;
    }
    row_count
}

pub(super) fn ignore_index_scan_expected_count(
    ordering_index_selectivity_threshold: f64,
    access_path_min_selectivity: f64,
    has_residual_filters: bool,
) -> bool {
    ordering_index_selectivity_threshold != 0.0
        && access_path_min_selectivity <= ordering_index_selectivity_threshold
        && has_residual_filters
}

#[cfg(test)]
mod index_scan_limit_adjustment_tests {
    use super::{adjust_index_scan_count_by_expected, ignore_index_scan_expected_count};

    #[test]
    fn residual_filter_ratio_applies_when_go_adjusts_an_unordered_index_scan() {
        // Go invokes AdjustRowCountForIndexScanByLimit for sort-empty
        // properties as well as matched ordering properties. Its final ratio
        // adjustment depends on residual filters, not on IsMatchProp.
        let with_residual = adjust_index_scan_count_by_expected(100.0, 10.0, 100.0, true, 0.2);
        let without_residual = adjust_index_scan_count_by_expected(100.0, 10.0, 100.0, false, 0.2);

        assert!((with_residual - 28.0).abs() < 1e-12);
        assert_eq!(without_residual, 10.0);
        assert_eq!(
            adjust_index_scan_count_by_expected(100.0, 100.0, 100.0, true, 0.2),
            100.0
        );
    }

    #[test]
    fn selective_access_path_disables_limit_adjustment_only_with_residual_filters() {
        let adjusted = |threshold, path_selectivity, has_residual_filters| {
            if ignore_index_scan_expected_count(
                threshold,
                path_selectivity,
                has_residual_filters,
            ) {
                100.0
            } else {
                adjust_index_scan_count_by_expected(
                    100.0,
                    10.0,
                    100.0,
                    has_residual_filters,
                    0.2,
                )
            }
        };

        // Go leaves the access estimate untouched if any path is selective
        // and this index scan still evaluates filters after range access.
        assert_eq!(adjusted(0.1, 0.05, true), 100.0);
        // A disabled threshold, a nonselective path, or no residual filter
        // keeps the ordinary expected-count cost adjustment.
        assert_eq!(adjusted(0.0, 0.05, true), 28.0);
        assert_eq!(adjusted(0.1, 0.2, true), 28.0);
        assert_eq!(adjusted(0.1, 0.05, false), 10.0);
    }
}

#[cfg(test)]
mod correlation_tests {
    use super::filter_column_correlation;
    use tidb_planner_property::stats_info::StatsInfo;
    use std::sync::Arc;
    use tidb_datatype::{FieldType, FieldTypeCode};
    use tidb_expr::column::Column;
    use tidb_expr::expression::Expression;
    use tidb_stats::histogram::Histogram;

    #[test]
    fn filter_correlation_uses_unique_columns_and_largest_loaded_correlation() {
        let column_a = Column::new(7, FieldType::new(FieldTypeCode::LongLong));
        let column_b = Column::new(8, FieldType::new(FieldTypeCode::LongLong));
        let histogram = |id, correlation| {
            Arc::new(tidb_stats::column::Column {
                histogram: Histogram {
                    id,
                    correlation,
                    ..Histogram::default()
                },
                top_n: None,
                cmsketch: None,
                stats_version: 2,
                ..Default::default()
            })
        };
        let stats = StatsInfo::new(100.0, []).with_hist_coll(
            tidb_planner_property::stats_info::loaded_hist_coll_for_test(false, 100, 0, [(7, std::sync::Arc::unwrap_or_clone(histogram(7, 0.4))), (8, std::sync::Arc::unwrap_or_clone(histogram(8, -0.9)))], []),
        );

        let (both_count, both_column, largest) = filter_column_correlation(
            &stats,
            &[
                Expression::Column(column_a.clone()),
                Expression::Column(column_b.clone()),
            ],
            0.9,
        );
        assert_eq!(both_count, 2);
        assert!(both_column.is_none());
        assert_eq!(largest, -0.9);

        let (one_count, one_column, one_correlation) = filter_column_correlation(
            &stats,
            &[
                Expression::Column(column_a.clone()),
                Expression::Column(column_a),
            ],
            0.9,
        );
        assert_eq!(one_count, 1);
        assert!(one_column.is_none());
        assert_eq!(one_correlation, 0.4);

        let (one_count, one_column, one_correlation) =
            filter_column_correlation(&stats, &[Expression::Column(column_b)], 0.9);
        assert_eq!(one_count, 1);
        assert_eq!(one_column.map(|column| column.unique_id), Some(8));
        assert_eq!(one_correlation, -0.9);
    }
}

#[cfg(test)]
mod cross_estimate_dispatch_tests {
    use super::{
        DispatchContext, PhysicalProperty, Task, TaskType,
        find_best_task_4_logical_data_source_without_enforcer,
    };
    use tidb_planner_util::path::AccessPath;
    use crate::find_best_task::coster::Ver2Coster;
    use tidb_planner_core_operator_logicalop::{BaseLogicalPlan, DataSource};
    use tidb_planner_core_base::PlanIdAllocator;
    use tidb_planner_property::stats_info::StatsInfo;
    use std::sync::Arc;
    use tidb_datatype::{Datum, FieldType, FieldTypeCode};
    use tidb_expr::column::Column;
    use tidb_expr::constant::Constant;
    use tidb_expr::expression::Expression;
    use tidb_expr::schema::Schema;
    use tidb_stats::histogram::Histogram;

    #[test]
    fn table_limit_costing_uses_cross_estimation_for_one_correlated_filter() {
        let allocator = PlanIdAllocator::new();
        let coster = Ver2Coster::default();
        let mut context = DispatchContext::new(&allocator, &coster, 1.0);
        let mut handle_type = FieldType::new(FieldTypeCode::LongLong);
        handle_type.set_flag(handle_type.flags() | tidb_datatype::FieldTypeFlags::PRI_KEY);
        let handle = Column::new(1, handle_type);
        let filtered = Column::new(2, FieldType::new(FieldTypeCode::LongLong));
        let filter = tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "eq",
            FieldType::new(FieldTypeCode::LongLong),
            vec![
                Expression::Column(filtered.clone()),
                Expression::Constant(Constant::new(
                    Datum::Int(50),
                    FieldType::new(FieldTypeCode::LongLong),
                )),
            ],
        ).unwrap();
        let histogram = Arc::new(tidb_stats::column::Column {
            histogram: Histogram {
                id: 2,
                ndv: 100,
                correlation: 0.95,
                buckets: vec![tidb_stats::Bucket {
                    count: 100,
                    repeat: 1,
                    ndv: 100,
                    lower_bound: Datum::Int(1),
                    upper_bound: Datum::Int(100),
                }].into(),
                ..Histogram::default()
            },
            top_n: None,
            cmsketch: None,
            stats_version: 2,
            ..Default::default()
        });
        let hist_coll = tidb_planner_property::stats_info::loaded_hist_coll_for_test(false, 100, 0, [(2, std::sync::Arc::unwrap_or_clone(histogram))], []);
        let stats = StatsInfo::new(100.0, []).with_hist_coll(hist_coll.clone());
        let expected_cross_count =
            tidb_planner_cardinality::cross_estimation::cross_estimate_row_count(
                &hist_coll,
                &hist_coll,
                std::slice::from_ref(&filter),
                &filtered,
                0.95,
                1.0,
                100.0,
                false,
                0,
                &tidb_ranger::points::evaluate_static,
                Default::default(),
            );
        let mut base = BaseLogicalPlan::new(&allocator, DataSource::TYPE, 0);
        base.base.set_stats(Some(stats.clone()));
        base.base
            .set_schema(Some(Schema::new(vec![handle.clone(), filtered.clone()])));
        let source = DataSource {
            table_info: Some(tidb_model::GoShared::new(tidb_model::TableInfo { pk_is_handle: true, ..tidb_model::TableInfo::default() })),
            base,
            physical_table_id: 7,
            columns: vec![
                tidb_model::GoShared::new({
                        let mut info = tidb_model::ColumnInfo {
                            id: 1,
                            name: tidb_ast::CiString::new("pk"),
                            state: tidb_model::SchemaState::PUBLIC,
                            ..tidb_model::ColumnInfo::default()
                        };
                        info.add_flag(u64::from(tidb_datatype::FieldTypeFlags::PRI_KEY));
                        info.add_flag(u64::from(tidb_datatype::FieldTypeFlags::NOT_NULL));
                        info
                    }),
                tidb_model::GoShared::new({
                        let info = tidb_model::ColumnInfo {
                            id: 2,
                            name: tidb_ast::CiString::new("a"),
                            state: tidb_model::SchemaState::PUBLIC,
                            ..tidb_model::ColumnInfo::default()
                        };
                        info
                    }),
            ].into(),
            table_columns: std::sync::Arc::new(vec![handle, filtered]),
            handle_cols: vec![Column::new(1, FieldType::new(FieldTypeCode::LongLong))],
            handle_is_int: true,
            pushed_down_conds: vec![filter].into(),
            all_possible_access_paths: vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
            table_stats: Some(stats.into()),
            ..DataSource::default()
        };
        let source = crate::find_best_task::test_fixtures::derive_paths(source);
        let property = PhysicalProperty {
            task_tp: TaskType::CopSingleRead,
            expected_cnt: 1.0,
            ..PhysicalProperty::default()
        };

        let task =
            find_best_task_4_logical_data_source_without_enforcer(&source, &property, &mut context)
                .expect("the table scan candidate is built");
        let Task::Cop(cop) = task else {
            panic!("the single-read table path remains a cop task");
        };
        let mut node = cop.table_plan.as_ref().expect("table plan");
        while !matches!(node, tidb_planner_core_operator_physicalop::PhysicalPlan::TableScan(_)) {
            node = node.children().first().expect("table scan below selection");
        }
        let tidb_planner_core_operator_physicalop::PhysicalPlan::TableScan(scan) = node else {
            unreachable!();
        };
        let estimated_rows = scan.base.base.stats_info().expect("scan stats").row_count();
        assert!(
            estimated_rows > 1.0 && estimated_rows < 100.0,
            "cross-estimation should price a prefix of the table, got {estimated_rows}"
        );
        assert!(expected_cross_count.1);
        assert!(
            (estimated_rows - expected_cross_count.0).abs() < 1e-9,
            "dispatcher must apply Go's cross estimate: expected {}, got {estimated_rows}",
            expected_cross_count.0
        );
    }
}

/// The key of `path` in `DispatchContext::forced_partial_order_paths`.
fn partial_order_path_key(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    path: &tidb_planner_util::path::AccessPath,
) -> Option<(usize, i64)> {
    path.index.as_ref().map(|index| (std::ptr::from_ref(ds).addr(), index.read().id))
}

/// The access paths `ds` may read through. An explicit transaction's
/// `FOR UPDATE` read takes them from the isolation-read engines again, and
/// no TiFlash one when the row can be a point get (#39543).
fn candidate_access_paths<'a>(
    ds: &'a tidb_planner_core_operator_logicalop::DataSource,
    prop: &PhysicalProperty,
    ctx: &DispatchContext<'_>,
) -> Result<Vec<&'a tidb_planner_util::path::AccessPath>, PlanError> {
    let mut paths: Vec<_> = ds
        .possible_paths()
        .ok_or_else(|| PlanError::internal("find_best_task: DataSource.possible_access_paths is not derived"))?
        .collect();
    if prop.skip_scan_info.is_none() && ds.is_for_update_read && ctx.txn_is_explicit && ctx.isolation_read.tikv {
        let has_point_get_path = paths.iter().any(|path| is_point_get_path(path));
        crate::access_path::filter_path_by_isolation_read(
            &mut paths,
            &ds.table_name(),
            &ds.db_name,
            &ctx.isolation_read,
            ctx.mpp_warning_sink,
        )?;
        if has_point_get_path {
            paths.retain(|path| path.store_type != tidb_kv::store_type::StoreType::TiFlash);
        }
    }
    Ok(paths)
}

/// Go `findBestTask4LogicalDataSource` below the enforcer: the cheapest task
/// among the candidates of `ds` for `prop`.
fn find_best_task_4_logical_data_source_without_enforcer(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
) -> Result<Task, PlanError> {
    let paths = candidate_access_paths(ds, prop, ctx)?;
    if let Some(dual) = try_to_get_dual_task(ds, ctx) {
        return Ok(dual);
    }
    let mut candidates = super::skyline_pruning::skyline_pruning(ds, &paths, prop, ctx);
    // Only a statement that collects notes reads it.
    let pruning_info = ctx
        .mpp_warning_sink
        .and_then(|_| super::skyline_pruning::get_pruning_info(ds, paths.len(), &candidates, prop));
    super::skyline_pruning::append_pruned_range_candidates(ds, prop, &mut candidates, ctx);
    let mut best = Task::invalid_task();
    for candidate in &candidates {
        // If we already know the range of the scan is empty, just return a
        // TableDual.
        let path = &*candidate.path;
        if path.partial_index_paths.is_empty() && path.ranges.is_empty() {
            if tidb_expr::expr_util::maybe_over_optimized_4_plan_cache(ctx.use_plan_cache, &path.access_conds) {
                if let Some(marker) = ctx.plan_cache_marker {
                    marker.set_skip_plan_cache("get a TableDual plan");
                }
            }
            best = empty_range_dual_task(ds, ctx);
            break;
        }
        if super::convert_point_get::can_convert_point_get(ds, prop, path, ctx) {
            let task = if path.ranges.len() == 1 {
                super::convert_point_get::convert_to_point_get(ds, prop, candidate, ctx)
            } else {
                super::convert_point_get::convert_to_batch_point_get(ds, prop, candidate, ctx)
            };
            if !task.invalid() {
                ctx.skip_over_optimized_point_get(&path.access_conds, path.ranges[0].low_val.len(), path.ranges.len());
            }
            if compare_task_cost(ctx.coster, &task, &best)? {
                best = task;
                continue;
            }
        }
        let task = convert_to_scan(ds, prop, candidate, ctx)?;
        if compare_task_cost(ctx.coster, &task, &best)? {
            best = task;
        }
    }
    if let (Some(info), Some(sink)) = (pruning_info.filter(|_| !best.invalid()), ctx.mpp_warning_sink) {
        sink.append_planner_note(info);
    }
    Ok(best)
}

/// The scan task of one candidate, invalid when a storage hint or the
/// kind of read rules the candidate out.
fn convert_to_scan(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    prop: &PhysicalProperty,
    candidate: &super::skyline_pruning::CandidatePath<'_>,
    ctx: &mut DispatchContext<'_>,
) -> Result<Task, PlanError> {
    use tidb_kv::store_type::StoreType;
    use tidb_planner_core_operator_logicalop::data_source::{PREFER_TIFLASH, PREFER_TIKV};
    let path = &*candidate.path;
    let prefers_tiflash = ds.prefer_store_type & PREFER_TIFLASH != 0;
    let is_tiflash = path.store_type == StoreType::TiFlash;
    let refused_by_hint = ds.prefer_store_type & PREFER_TIKV != 0 && is_tiflash;
    if !path.partial_index_paths.is_empty() {
        if refused_by_hint || (prefers_tiflash && (path.store_type == StoreType::TiKv || ctx.mpp_allowed)) {
            return Ok(Task::invalid_task());
        }
        return super::convert_index_merge::convert_to_index_merge_scan(
            ds,
            prop,
            candidate,
            accesses_extra_commit_ts_column(ds),
            ctx,
        );
    }
    if path.is_table_path() {
        if refused_by_hint
            || (prefers_tiflash && path.store_type == StoreType::TiKv)
            || (is_tiflash && !ds.has_tiflash())
        {
            return Ok(Task::invalid_task());
        }
        return match &ds.sample_info {
            Some(sample_info) => {
                Ok(super::convert_scan::convert_to_sample_table(ds, sample_info, prop, candidate, ctx))
            }
            None => super::convert_scan::convert_to_table_scan(ds, prop, candidate, ctx),
        };
    }
    // Neither TiFlash nor TABLESAMPLE supports an index scan.
    if prefers_tiflash || ds.sample_info.is_some() {
        return Ok(Task::invalid_task());
    }
    super::convert_scan::convert_to_index_scan(ds, prop, candidate, accesses_extra_commit_ts_column(ds), ctx)
}

/// Go `PhysicalTableScan.AccessCondition`, which a cached plan rebuilds the
/// scan's ranges from: an integer handle's, or a common handle's over the
/// path's index columns.
pub(super) fn table_range_rebuild(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    path: &tidb_planner_util::path::AccessPath,
    access_conds: &[tidb_expr::expression::Expression],
) -> Option<tidb_planner_core_operator_physicalop::range_rebuild::TableRangeRebuild> {
    use tidb_planner_core_operator_physicalop::range_rebuild::TableRangeRebuild;
    if access_conds.is_empty() {
        return None;
    }
    if path.index.is_some() {
        let (columns, lengths) = path.idx_cols.iter().cloned().unzip();
        return Some(TableRangeRebuild::common_handle(access_conds.to_vec(), columns, lengths));
    }
    let (_, handle_type) = crate::access_path::ordinary::table_path_handle(ds);
    let unsigned = handle_type.is_unsigned();
    Some(TableRangeRebuild::int_handle(access_conds.to_vec(), handle_type, unsigned))
}

/// Go `AdjustRowCountForTableScanByLimit`: the rows the scan of `path`,
/// `count_after_access` at most, reads until it has found `expected_cnt`.
pub(super) fn adjust_row_count_for_table_scan_by_limit(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    path: &tidb_planner_util::path::AccessPath,
    count_after_access: f64,
    expected_cnt: f64,
    is_match_prop: bool,
    desc: bool,
    ctx: &DispatchContext<'_>,
) -> f64 {
    let mut row_count = count_after_access;
    let ds_rows = ds.base.base.stats_info().map_or(0.0, |stats| stats.row_count());
    if expected_cnt < ds_rows {
        let selectivity = ds_rows / count_after_access;
        let uniform_est = count_after_access.min(expected_cnt / selectivity);
        let (corr_est, ok, correlation) =
            cross_estimate_table_row_count(ds, path, count_after_access, expected_cnt, desc, ctx);
        if ok {
            // To reduce the risk of the correlation adjustment, the larger
            // estimate counts.
            row_count = uniform_est.max(corr_est);
        } else if correlation.abs() < 1.0 {
            let correlation_factor = (1.0 - correlation.abs()).powf(ctx.correlation_options.exponent as f64);
            row_count = count_after_access.min(uniform_est / correlation_factor);
        }
    }
    if is_match_prop && count_after_access > row_count {
        // The first row may only be found after scanning more of the range.
        crate::plan_cost_ver2::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_ORDERING_IDX_SEL_RATIO);
        if ctx.ordering_index_selectivity_ratio > 0.0 {
            row_count += (count_after_access - row_count) * ctx.ordering_index_selectivity_ratio;
        }
    }
    row_count
}

/// Go `crossEstimateTableRowCount`: the rows read until `expected_cnt` rows
/// are found, by the histogram of a filter column whose order correlates
/// with the handle's; whether there is such an estimate; and the
/// correlation.
fn cross_estimate_table_row_count(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    path: &tidb_planner_util::path::AccessPath,
    count_after_access: f64,
    expected_cnt: f64,
    desc: bool,
    ctx: &DispatchContext<'_>,
) -> (f64, bool, f64) {
    let options = ctx.correlation_options;
    let Some(table_stats) = ds.table_stats.as_deref().filter(|stats| {
        options.enabled && !path.table_filters.is_empty() && !stats.hist_coll().is_some_and(|hist| hist.pseudo)
    }) else {
        return (0.0, false, 0.0);
    };
    let (column_count, column, correlation) =
        filter_column_correlation(table_stats, &path.table_filters, options.threshold);
    // The histogram reflects the value distribution of the whole table.
    let (Some(column), Some(source), Some(table)) = (
        column.filter(|_| column_count == 1 && path.access_conds.is_empty()),
        ds.base.base.stats_info().and_then(|stats| stats.hist_coll()),
        table_stats.hist_coll(),
    ) else {
        return (0.0, false, correlation);
    };
    tidb_planner_cardinality::cross_estimation::cross_estimate_row_count(
        source,
        table,
        &path.table_filters,
        &column,
        correlation,
        expected_cnt,
        count_after_access,
        desc,
        ctx.range_max_size,
        ctx.expression_evaluator,
        ctx.estimator_options.clone(),
    )
}

/// Go `isPointGetConvertableSchema`: every column the source reads must be
/// public -- a DML source reads the columns a running DDL has not published
/// yet (Go `WritableCols` / `DeletableCols`), and then the scan stays under
/// its `SelectLock`. The extra partition-id column a lock or union scan adds
/// carries no public state; a single point read supplies it from its key
/// (e5c382810a7), a batch cannot.
pub(super) fn is_point_get_convertable_schema(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    single_point: bool,
) -> bool {
    !ds.dml_reads_non_public_columns
        && ds.columns.iter().all(|column| {
            let column = column.read();
            column.name.lowercase() == tidb_model::column::EXTRA_HANDLE_NAME
                || (single_point && column.id == tidb_model::column::EXTRA_PHYS_TBL_ID)
                || column.state == tidb_model::SchemaState::PUBLIC
        })
}

/// Go `accessesExtraCommitTSColumn`.
pub(super) fn accesses_extra_commit_ts_column(ds: &tidb_planner_core_operator_logicalop::DataSource) -> bool {
    ds.base
        .base
        .schema()
        .is_some_and(|schema| schema.columns.iter().any(|column| column.id == crate::plan_builder::EXTRA_COMMIT_TS_ID))
}

#[derive(Default)]
struct EnumerateState {
    topn_cop_exists: bool,
    limit_cop_exists: bool,
}

/// One child's best task: its operator child, or a memo expression's input
/// group (`impl.ImplementGroupAndCost`); `None` when the group answers none.
fn find_child_task(
    plan: &LogicalPlan,
    index: usize,
    child_prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
    ge: Option<GroupExpressionRef<'_>>,
) -> Result<Option<Task>, PlanError> {
    match ge {
        None => find_best_task(&plan.children()[index], child_prop, ctx).map(Some),
        Some(ge) => {
            let child_group = ge.memo.ge(ge.ge).inputs[index];
            crate::cascades::impl_and_cost::implement_group_and_cost(ge.memo, child_group, child_prop, f64::MAX, ctx)
        }
    }
}

/// Go `iterateChildPlan4LogicalSequence`: the producers one by one, each
/// a valid task of the required type (an MPP sequence stops at the first
/// non-MPP producer), then the main query under the last property with
/// `AllCTECanMpp` when it is a flash property, which must then be MPP.
/// `None` skips this physical candidate.
fn iterate_child_plan_4_logical_sequence(
    plan: &LogicalPlan,
    pp: &PhysicalPlan,
    prop: &PhysicalProperty,
    child_len: usize,
    ctx: &mut DispatchContext<'_>,
    ge: Option<GroupExpressionRef<'_>>,
) -> Result<Option<Vec<Task>>, PlanError> {
    let last_idx = child_len.saturating_sub(1);
    let mut child_tasks = Vec::with_capacity(child_len);
    for j in 0..last_idx {
        let Some(child_prop) = pp.base().child_req_prop(j).cloned() else {
            return Ok(None);
        };
        let Some(child_task) = find_child_task(plan, j, &child_prop, ctx, ge)? else {
            return Ok(None);
        };
        if !task_type_satisfied(&child_prop, &child_task) {
            // If the task type is not satisfied, we should skip this plan.
            return Ok(None);
        }
        if child_task.invalid() {
            return Ok(None);
        }
        if !matches!(child_task, Task::Mpp(_)) && prop.is_flash_prop() {
            break;
        }
        child_tasks.push(child_task);
    }
    // This check makes sure that there is no invalid child task.
    if child_tasks.len() != last_idx {
        return Ok(None);
    }
    let Some(mut last_child_prop) = pp.base().child_req_prop(last_idx).map(PhysicalProperty::clone_essential_fields) else {
        return Ok(None);
    };
    if last_child_prop.is_flash_prop() {
        last_child_prop.cte_producer_status = tidb_planner_property::CteProducerStatus::AllCteCanMpp;
    }
    let Some(last_child_task) = find_child_task(plan, last_idx, &last_child_prop, ctx, ge)? else {
        return Ok(None);
    };
    if last_child_task.invalid() {
        return Ok(None);
    }
    if !matches!(last_child_task, Task::Mpp(_))
        && last_child_prop.cte_producer_status == tidb_planner_property::CteProducerStatus::AllCteCanMpp
    {
        return Ok(None);
    }
    child_tasks.push(last_child_task);
    Ok(Some(child_tasks))
}

/// Go `enumeratePhysicalPlans4Task` + helper (`find_best_task.go:112,156`):
/// preserve preference slices, hint priority, and the normal cop preference
/// for pushed TopN/Limit candidates while comparing peers by cost.
fn enumerate_physical_plans_4_task(
    plan: &LogicalPlan,
    physical_plans_slice: Vec<Vec<PhysicalPlan>>,
    prop: &PhysicalProperty,
    add_enforcer: bool,
    ctx: &mut DispatchContext<'_>,
    ge: Option<GroupExpressionRef<'_>>,
) -> Result<(Task, bool), PlanError> {
    if physical_plans_slice.is_empty() {
        return Ok((Task::invalid_task(), false));
    }
    let mut outer_normal_task = Task::invalid_task();
    let mut outer_hint_task = Task::invalid_task();
    for ops in physical_plans_slice {
        let mut normal_iter_task = Task::invalid_task();
        let mut normal_prefer_task = Task::invalid_task();
        let mut hint_task = Task::invalid_task();
        let mut state = EnumerateState::default();
        // Only an MPP exchange reads the dependencies, so only an MPP
        // property derives them.
        let fd = (add_enforcer
            && prop.task_tp == TaskType::Mpp
            && !ops.is_empty()
            && !plan.children().is_empty()
            && matches!(plan, LogicalPlan::Join(_) | LogicalPlan::Aggregation(_)))
        .then(|| {
            plan.extract_fd(tidb_planner_core_operator_physicalop::enforce::get_expr_ctx(ctx.mpp_warning_sink))
        });
        for pp in ops {
            let child_len = ge.map_or(plan.children().len(), |ge| ge.memo.ge(ge.ge).inputs_len());
            let child_tasks = if matches!(plan, LogicalPlan::Sequence(_)) {
                // Go `iterateChildPlan4LogicalSequence` /
                // `iterateChildPlan4LogicalSequenceGE`.
                match iterate_child_plan_4_logical_sequence(plan, &pp, prop, child_len, ctx, ge)? {
                    Some(child_tasks) => child_tasks,
                    None => continue,
                }
            } else {
                // Go `iteratePhysicalPlan4BaseLogical` over the operator's
                // children, or `iteratePhysicalPlan4GroupExpression` over a
                // memo expression's input groups.
                let mut child_tasks = Vec::with_capacity(child_len);
                for i in 0..child_len {
                    let Some(child_prop) = pp.base().child_req_prop(i) else {
                        break;
                    };
                    let child_prop = child_prop.clone();
                    let child_task = match ge {
                        None => find_best_task(&plan.children()[i], &child_prop, ctx)?,
                        Some(ge) => {
                            let child_group = ge.memo.ge(ge.ge).inputs[i];
                            match crate::cascades::impl_and_cost::implement_group_and_cost(
                                ge.memo,
                                child_group,
                                &child_prop,
                                f64::MAX,
                                ctx,
                            )? {
                                Some(task) => task,
                                None => break,
                            }
                        }
                    };
                    if child_task.invalid() || !task_type_satisfied(&child_prop, &child_task) {
                        break;
                    }
                    child_tasks.push(child_task);
                }
                // "This check makes sure that there is no invalid child task."
                if child_tasks.len() != child_len {
                    continue;
                }
                child_tasks
            };
            let child_is_cop = matches!(child_tasks.first(), Some(Task::Cop(_)));
            let child_is_root = matches!(child_tasks.first(), Some(Task::Root(_)));
            let child_is_mpp = matches!(child_tasks.first(), Some(Task::Mpp(_)));
            // Merge hints have already restricted the datasource candidates.
            // Promoting only root readers here would discard a hinted merge's
            // cop task before its parent can push LIMIT into the partials.
            let hint_applicable =
                logical_hint_applies(
                    ctx,
                    plan,
                    &pp,
                    child_is_cop,
                    child_is_root,
                    child_is_mpp,
                    ctx.allow_distinct_agg_push_down,
                );
            let normally_preferred = normal_preference_applies(
                plan,
                &pp,
                child_is_cop,
                child_is_root,
                child_is_mpp,
                ctx.limit_push_down_threshold,
                &mut state,
            );
            // The candidate itself becomes the task's operator (Go attaches
            // `pp`); it is fresh from `exhaustPhysicalPlans`, so no other
            // handle shares it, and it takes its children from the tasks.
            let is_nominal_sort = matches!(pp, PhysicalPlan::NominalSort(_));
            let decorrelated_index_join =
                matches!(&pp, PhysicalPlan::IndexJoin(join) if join.from_decorrelated_apply);
            let mut pp = pp;
            drop(pp.base_mut().take_children());
            let mut cur_task = match crate::task_attach::attach2_task_in(
                pp,
                child_tasks,
                ctx.column_ids,
                ctx.allocator,
                ctx.group_ndv_skew_ratio,
                ctx.expression_evaluator,
                &ctx.expr_pushdown_blacklist,
                ctx.mpp_warning_sink,
            ) {
                Ok(task) => {
                    // Go `indexJoinAttach2Task`.
                    if decorrelated_index_join {
                        if let Some(signals) = ctx
                            .mpp_warning_sink
                            .and_then(|sink| sink.get_expr_ctx().alternative_logical_plan_signals())
                        {
                            signals
                                .same_order_index_join
                                .store(true, std::sync::atomic::Ordering::Release);
                        }
                    }
                    task
                }
                // An unported attach body refuses; Go has no such arm, so a
                // refusal must SURFACE rather than silently skip a
                // candidate Go would have priced.
                Err(error) => return Err(error),
            };
            if cur_task.invalid() {
                continue;
            }
            if !matches!(cur_task, Task::Root(_)) && prop.task_tp == TaskType::Root {
                cur_task = cur_task.convert_to_root_task_in(ctx.allocator, ctx.expression_evaluator)?;
            }
            // Go `applySkipScanHint`.
            let hint_applicable =
                hint_applicable || cur_task.plan().is_some_and(super::skip_scan::has_hinted_skip_scan);
            if add_enforcer {
                cur_task = enforce_property_in(
                    prop,
                    cur_task,
                    ctx.allocator,
                    ctx.expression_evaluator,
                    ctx.mpp_warning_sink,
                    &crate::task_attach::CoreTaskAttacher,
                    fd.as_ref(),
                )?;
            }
            // A column-only NominalSort returns its ordered child task directly.
            // Rewriting that child here would invalidate the ORDER BY contract
            // whose enforcement the nominal node has just discharged.
            if !is_nominal_sort
                && !matches!(cur_task, Task::Mpp(_))
                && prop.is_sort_item_empty()
            {
                cur_task = crate::shuffle_optimize::optimize_by_shuffle_in(
                    cur_task,
                    ctx.shuffle_options,
                    ctx.allocator,
                    ctx.expression_evaluator,
                )?;
            }
            if hint_applicable {
                if hint_task.invalid() || compare_task_cost(ctx.coster, &cur_task, &hint_task)? {
                    hint_task = cur_task;
                }
            } else if hint_task.invalid() && normally_preferred {
                if normal_prefer_task.invalid()
                    || compare_task_cost(ctx.coster, &cur_task, &normal_prefer_task)?
                {
                    normal_prefer_task = cur_task;
                }
            } else if hint_task.invalid() && normal_prefer_task.invalid() {
                if normal_iter_task.invalid()
                    || compare_task_cost(ctx.coster, &cur_task, &normal_iter_task)?
                {
                    normal_iter_task = cur_task;
                }
            }
        }
        let (mut slice_task, slice_is_hint) = if !hint_task.invalid() {
            (hint_task, true)
        } else if !normal_prefer_task.invalid() {
            (normal_prefer_task, false)
        } else {
            (normal_iter_task, false)
        };
        // "It means there is no hint or hint is not applicable. So record
        // hint warning if necessary."
        if !slice_is_hint && !slice_task.invalid() {
            if let Some(warning) = record_warnings(plan, prop, add_enforcer, ctx) {
                slice_task.append_warning(warning);
            }
        }
        if slice_is_hint {
            if outer_hint_task.invalid()
                || compare_task_cost(ctx.coster, &slice_task, &outer_hint_task)?
            {
                outer_hint_task = slice_task;
            }
        } else if outer_normal_task.invalid()
            || compare_task_cost(ctx.coster, &slice_task, &outer_normal_task)?
        {
            outer_normal_task = slice_task;
        }
    }
    if outer_hint_task.invalid() {
        Ok((outer_normal_task, false))
    } else {
        Ok((outer_hint_task, true))
    }
}

/// Go `recordWarnings` (`exhaust_physical_plans.go:1332`): the warning an
/// operator records when none of its hinted physical plans was applicable.
fn record_warnings(
    plan: &LogicalPlan,
    prop: &PhysicalProperty,
    in_enforce: bool,
    ctx: &DispatchContext<'_>,
) -> Option<String> {
    match plan {
        LogicalPlan::Aggregation(aggregation) => aggregation
            .prefer_agg_to_cop
            .then(|| "Optimizer Hint AGG_TO_COP is inapplicable".to_owned()),
        LogicalPlan::TopN(topn) => topn
            .prefer_limit_to_cop
            .then(|| "Optimizer Hint LIMIT_TO_COP is inapplicable".to_owned()),
        LogicalPlan::Limit(limit) => limit
            .prefer_limit_to_cop
            .then(|| "Optimizer Hint LIMIT_TO_COP is inapplicable".to_owned()),
        LogicalPlan::Join(join) => record_index_join_hint_warnings(join, plan, prop, in_enforce, ctx),
        _ => None,
    }
}

/// Go `recordIndexJoinHintWarnings` (`exhaust_physical_plans.go:1460`).
fn record_index_join_hint_warnings(
    join: &tidb_planner_core_operator_logicalop::LogicalJoin,
    plan: &LogicalPlan,
    prop: &PhysicalProperty,
    in_enforce: bool,
    ctx: &DispatchContext<'_>,
) -> Option<String> {
    use tidb_hint::join_hint_flags as hint;
    if ctx.prefer_join_type(join) == 0 {
        return None;
    }
    // handle mpp join hints first.
    if join.prefer_any(&[hint::SHUFFLE_JOIN, hint::BC_JOIN]) {
        // "When MPP join enumeration is skipped because the subtree has no
        // usable TiFlash path, exhaustPhysicalPlans4LogicalJoin has already
        // recorded the hint warning directly."
        if prop.index_join_prop.is_none() && !super::mpp_join::can_try_mpp_join_for_join(plan, ctx) {
            return None;
        }
        let hint = if join.prefer_any(&[hint::SHUFFLE_JOIN]) { "shuffle_join" } else { "broadcast_join" };
        return Some(format!("The join can not push down to the MPP side, the {hint}() hint is invalid"));
    }
    if !join.prefer_any(&[
        hint::RIGHT_AS_INLJ_INNER,
        hint::RIGHT_AS_INLHJ_INNER,
        hint::RIGHT_AS_INLMJ_INNER,
        hint::LEFT_AS_INLJ_INNER,
        hint::LEFT_AS_INLHJ_INNER,
        hint::LEFT_AS_INLMJ_INNER,
    ]) {
        return None;
    }
    // "If the required property is not empty, we will enforce it and try the
    // hint again. So we only need to generate warning message when the
    // property is empty" -- or inside the enforced enumeration.
    if !prop.is_sort_item_empty() && !in_enforce {
        return None;
    }
    let canonical = join
        .hint_info
        .as_ref()
        .and_then(|hints| hints.canonical.as_ref())
        .map(|canonical| canonical.read().unwrap().index_join.clone())
        .unwrap_or_default();
    let mut message = if join.prefer_any(&[hint::LEFT_AS_INLJ_INNER, hint::RIGHT_AS_INLJ_INNER]) {
        format!(
            "Optimizer Hint {} or {} is inapplicable",
            tidb_hint::restore_2_join_hint("inl_join", &canonical.inlj_tables),
            tidb_hint::restore_2_join_hint("tidb_inlj", &canonical.inlj_tables),
        )
    } else if join.prefer_any(&[hint::LEFT_AS_INLHJ_INNER, hint::RIGHT_AS_INLHJ_INNER]) {
        format!(
            "Optimizer Hint {} is inapplicable",
            tidb_hint::restore_2_join_hint("inl_hash_join", &canonical.inlhj_tables),
        )
    } else {
        format!(
            "Optimizer Hint {} is inapplicable",
            tidb_hint::restore_2_join_hint("inl_merge_join", &canonical.inlmj_tables),
        )
    };
    // "Append inapplicable reason."
    if join.equal_conditions.is_empty() {
        message.push_str(" without column equal ON condition");
    }
    Some(message)
}

fn task_type_satisfied(required: &PhysicalProperty, task: &Task) -> bool {
    match required.task_tp {
        TaskType::Root => matches!(task, Task::Root(_) | Task::Cop(_) | Task::Mpp(_)),
        TaskType::CopSingleRead | TaskType::CopMultiRead => matches!(task, Task::Cop(_)),
        TaskType::Mpp => matches!(task, Task::Mpp(_)),
        TaskType::Unknown(_) => false,
    }
}

fn logical_hint_applies(
    ctx: &DispatchContext<'_>,
    plan: &LogicalPlan,
    physical: &PhysicalPlan,
    child_is_cop: bool,
    child_is_root: bool,
    child_is_mpp: bool,
    allow_distinct_agg_push_down: bool,
) -> bool {
    if logical_join_hint_applies(ctx, plan, physical) {
        return true;
    }
    match plan {
        LogicalPlan::TopN(topn) => topn.prefer_limit_to_cop && child_is_cop,
        LogicalPlan::Limit(limit) => limit.prefer_limit_to_cop && child_is_cop,
        // Go `applyLogicalAggregationHint`: "when AllowDistinctAggPushDown
        // is true, we will not consider root task type as before"; off, a
        // DISTINCT aggregate prefers the candidate over a root or MPP child
        // task, "the same behavior as before like types := {RootTask} only".
        LogicalPlan::Aggregation(aggregation) if aggregation.has_distinct() => {
            if allow_distinct_agg_push_down {
                child_is_cop
            } else {
                child_is_root || child_is_mpp
            }
        }
        LogicalPlan::Aggregation(aggregation) => aggregation.prefer_agg_to_cop && child_is_cop,
        _ => false,
    }
}

fn normal_preference_applies(
    plan: &LogicalPlan,
    physical: &PhysicalPlan,
    child_is_cop: bool,
    child_is_root: bool,
    child_is_mpp: bool,
    limit_push_down_threshold: u64,
    state: &mut EnumerateState,
) -> bool {
    let meets_threshold = match plan {
        LogicalPlan::Limit(_) => true,
        LogicalPlan::TopN(topn) => {
            matches!(physical, PhysicalPlan::Limit(_))
                || topn.count.saturating_add(topn.offset) <= limit_push_down_threshold
        }
        _ => false,
    };
    if !meets_threshold {
        return false;
    }
    let cop_exists = if matches!(physical, PhysicalPlan::TopN(_)) {
        &mut state.topn_cop_exists
    } else {
        &mut state.limit_cop_exists
    };
    if *cop_exists {
        return child_is_cop || child_is_mpp;
    }
    if child_is_cop {
        *cop_exists = true;
        return true;
    }
    child_is_root || child_is_mpp
}

/// Go `applyLogicalJoinHint`: a hint becomes applicable only after the
/// candidate and both child tasks have been built successfully.  A valid
/// hinted task outranks ordinary candidates regardless of cost; multiple
/// valid hinted tasks still compare by cost.
fn logical_join_hint_applies(ctx: &DispatchContext<'_>, plan: &LogicalPlan, physical: &PhysicalPlan) -> bool {
    use tidb_hint::join_hint_flags as hint;
    let LogicalPlan::Join(join) = plan else {
        return false;
    };
    if ctx.prefer_join_type(join) == 0 {
        return false;
    }
    match physical {
        PhysicalPlan::MergeJoin(_) => join.prefer_any(&[hint::MERGE_JOIN]),
        PhysicalPlan::IndexJoin(index) => {
            let inner_is_left = index.inner_child_idx == 0;
            (inner_is_left && join.prefer_any(&[hint::LEFT_AS_INLJ_INNER]))
                || (!inner_is_left && join.prefer_any(&[hint::RIGHT_AS_INLJ_INNER]))
        }
        PhysicalPlan::IndexHashJoin(index) => {
            let inner_is_left = index.physical_index_join.inner_child_idx == 0;
            (inner_is_left && join.prefer_any(&[hint::LEFT_AS_INLHJ_INNER]))
                || (!inner_is_left && join.prefer_any(&[hint::RIGHT_AS_INLHJ_INNER]))
        }
        PhysicalPlan::HashJoin(hash) => {
            let mut force_left_to_build =
                join.prefer_any(&[hint::LEFT_AS_HJ_BUILD, hint::RIGHT_AS_HJ_PROBE]);
            let mut force_right_to_build =
                join.prefer_any(&[hint::RIGHT_AS_HJ_BUILD, hint::LEFT_AS_HJ_PROBE]);
            if force_left_to_build && force_right_to_build {
                force_left_to_build = false;
                force_right_to_build = false;
            }
            // Go `preferHashJoin`: "the priority is: shuffle join / broadcast
            // join > normal hash join"; the build side hints of an MPP join
            // are handled in the enumeration phase.
            let shuffle = join.prefer_any(&[hint::SHUFFLE_JOIN]);
            if shuffle || join.prefer_any(&[hint::BC_JOIN]) {
                return hash.store_tp == tidb_kv::store_type::StoreType::TiFlash
                    && hash.mpp_shuffle_join == shuffle
                    && plan.base().has_tiflash();
            }
            let hash_hint = join.prefer_any(&[hint::HASH_JOIN]);
            if hash_hint && !force_left_to_build && !force_right_to_build {
                return true;
            }
            (force_left_to_build && hash.inner_child_idx == 0)
                || (force_right_to_build && hash.inner_child_idx == 1)
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use tidb_planner_core_operator_logicalop::data_source::{index_covers_condition, index_path_is_single_scan};
    use super::super::match_property::match_property;
    // Go's coverage for this loop is planner-integration bound (casetest
    // plans); these pin the transcreated control flow over a fixture coster.

    use super::*;
    use crate::find_best_task::test_fixtures::{derive_paths, derive_paths_in, derived_source};
    use tidb_planner_core_operator_logicalop::mem_table::MemTableColumn;
    use tidb_planner_core_operator_logicalop::{
        BaseLogicalPlan, LogicalMaxOneRow, LogicalMemTable, LogicalSelection, LogicalTableDual,
    };
    use tidb_planner_property::SortItem;
    use tidb_planner_property::stats_info::StatsInfo;
    use std::cell::RefCell;
    use tidb_datatype::{
        FieldName, FieldNameMetadata, FieldType, FieldTypeCode, IdentifierMetadata,
    };
    use tidb_expr::column::Column;
    use tidb_expr::schema::Schema;

    struct CountCoster;
    impl TaskCoster for CountCoster {
        fn task_cost(&self, task: &Task) -> Result<f64, PlanError> {
            fn count(plan: &PhysicalPlan) -> f64 {
                1.0 + plan.children().iter().map(count).sum::<f64>()
            }
            Ok(task.plan().map_or(f64::MAX, count))
        }
    }

    struct RecordingMppWarningSink(RefCell<Vec<String>>);

    impl tidb_planner_core_operator_logicalop::plan_context::PushDownWarningSink for RecordingMppWarningSink {
        fn append_push_down_warning(&self, message: &str) {
            self.0.borrow_mut().push(message.to_owned());
        }
    }

    impl tidb_planner_core_operator_physicalop::enforce::MppWarningSink for RecordingMppWarningSink {
        fn get_expr_ctx(&self) -> &dyn tidb_exprctx::Columns {
            &tidb_exprctx::NoColumns
        }

        fn raise_mpp_warning(&self, message: std::fmt::Arguments<'_>) {
            self.0.borrow_mut().push(message.to_string());
        }

        fn set_hint_warning(&self, message: &str) {
            self.0.borrow_mut().push(message.to_owned());
        }

        fn has_warning(&self, message: &str) -> bool {
            self.0.borrow().iter().any(|warning| warning == message)
        }

        fn append_warning(&self, message: &str) {
            self.0.borrow_mut().push(message.to_owned());
        }

        fn append_planner_note(&self, _message: String) {}

        fn new_collation_enabled(&self) -> bool {
            true
        }

        fn hash_exchange_with_new_collation(&self) -> bool {
            true
        }

        fn mpp_exchange_compression_mode(&self) -> tidb_vardef::modes::ExchangeCompressionMode {
            tidb_vardef::modes::ExchangeCompressionMode::NONE
        }
    }

    #[test]
    fn table_dual_is_rebuilt_for_every_enumeration_like_go() {
        // Go `FindBestTask` hands a `LogicalTableDual` to its own
        // `findBestTask4LogicalTableDual`, which never calls `StoreTask`, so
        // each parent candidate draws a new plan id for the same property.
        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let mut dual_base = BaseLogicalPlan::new(&allocator, LogicalTableDual::TYPE, 0);
        dual_base.base.set_stats(Some(StatsInfo::new(0.0, [])));
        let logical = LogicalPlan::TableDual(Box::new(LogicalTableDual::new(dual_base, 0)));
        let prop = PhysicalProperty::default();
        let mut ids = Vec::new();
        for _ in 0..3 {
            let task = find_best_task(&logical, &prop, &mut ctx).expect("table dual task");
            ids.push(task.plan().expect("physical plan").base().base.id());
        }
        assert_eq!(ids, [2, 3, 4]);
    }

    /// Go `findBestTask` checks the operator itself first
    /// (`checkOpSelfSatisfyPropTaskTypeRequirement`): a Lock under the MPP
    /// property is refused there, with the `SelectLock` warning, before
    /// `ExhaustPhysicalPlans4LogicalLock`'s own `Lock` warning can run.
    #[test]
    fn lock_under_a_tiflash_property_raises_the_select_lock_warning_like_go() {
        use tidb_planner_core_operator_logicalop::{LogicalLock, SelectLockType};
        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let sink = RecordingMppWarningSink(RefCell::new(Vec::new()));
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0).with_mpp_warning_sink(&sink);
        let mut base = BaseLogicalPlan::new(&allocator, LogicalLock::TYPE, 0);
        base.base.set_stats(Some(StatsInfo::new(1.0, [])));
        let logical = LogicalPlan::Lock(Box::new(LogicalLock::new(base, tidb_planner_core_operator_logicalop::lock::SelectLockInfo { lock_type: SelectLockType::ForUpdate, ..Default::default() })));
        let mpp = PhysicalProperty {
            task_tp: TaskType::Mpp,
            ..PhysicalProperty::default()
        };
        assert!(find_best_task(&logical, &mpp, &mut ctx).expect("a search result").invalid());
        assert_eq!(
            sink.0.borrow().as_slice(),
            ["MPP mode may be blocked because operator `SelectLock` is not supported now."]
        );
    }

    #[test]
    fn max_one_row_refusal_raises_the_source_warning_once_per_refusal() {
        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let sink = RecordingMppWarningSink(RefCell::new(Vec::new()));
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0).with_mpp_warning_sink(&sink);
        let mut base = BaseLogicalPlan::new(&allocator, LogicalMaxOneRow::TYPE, 0);
        let mut dual_base = BaseLogicalPlan::new(&allocator, LogicalTableDual::TYPE, 0);
        dual_base.base.set_stats(Some(StatsInfo::new(1.0, [])));
        base.set_children(vec![LogicalPlan::TableDual(Box::new(LogicalTableDual::new(
            dual_base, 1,
        )))]);
        let logical = LogicalPlan::MaxOneRow(Box::new(LogicalMaxOneRow::new(base)));

        let ordered = PhysicalProperty::new(TaskType::Root, &tidb_planner_property::columns_with_unique_ids(&[1]), false, f64::MAX, false);
        assert!(
            find_best_task(&logical, &ordered, &mut ctx)
                .expect("ordered refusal is a valid search result")
                .invalid()
        );
        assert_eq!(
            sink.0.borrow().as_slice(),
            ["MPP mode may be blocked because operator `MaxOneRow` is not supported now."]
        );

        let mpp = PhysicalProperty {
            task_tp: TaskType::Mpp,
            ..PhysicalProperty::default()
        };
        assert!(
            find_best_task(&logical, &mpp, &mut ctx)
                .expect("MPP refusal is a valid search result")
                .invalid()
        );
        assert_eq!(sink.0.borrow().len(), 2);

        let cop = PhysicalProperty {
            task_tp: TaskType::CopSingleRead,
            ..PhysicalProperty::default()
        };
        assert!(
            find_best_task(&logical, &cop, &mut ctx)
                .expect("cop refusal is a valid search result")
                .invalid()
        );
        assert_eq!(sink.0.borrow().len(), 3);

        let root = find_best_task(&logical, &PhysicalProperty::default(), &mut ctx)
            .expect("root MaxOneRow remains supported");
        assert!(!root.invalid());
        assert_eq!(sink.0.borrow().len(), 3);
    }

    fn dual(allocator: &PlanIdAllocator, rows: f64) -> LogicalPlan {
        let mut base = BaseLogicalPlan::new(allocator, LogicalTableDual::TYPE, 0);
        base.base.set_stats(Some(StatsInfo::new(rows, [])));
        LogicalPlan::TableDual(Box::new(LogicalTableDual::new(base, 1)))
    }

    #[test]
    fn a_mem_table_physical_plan_keeps_declared_output_names() {
        // Go's `buildMemTable` carries the information-schema field names from
        // the logical source into the physical scan. Losing them makes a
        // wildcard query expose synthetic `Column#N` headers.
        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let mut base = BaseLogicalPlan::new(&allocator, LogicalMemTable::TYPE, 0);
        let names = ["GRANTEE", "TABLE_SCHEMA"]
            .into_iter()
            .map(|name| {
                FieldName::new(FieldNameMetadata {
                    column: IdentifierMetadata::new(name),
                    ..FieldNameMetadata::default()
                })
            })
            .collect::<Vec<_>>();
        base.base.set_schema(Some(Schema::new(vec![
            Column::new(1, FieldType::new(FieldTypeCode::LongLong)),
            Column::new(2, FieldType::new(FieldTypeCode::LongLong)),
        ])));
        base.base.set_output_names(names.clone());
        let mut mem = LogicalMemTable::new(
            base,
            "information_schema",
            tidb_model::GoShared::new(tidb_model::TableInfo {
                name: tidb_ast::CiString::new("SCHEMA_PRIVILEGES".to_owned()),
                ..tidb_model::TableInfo::default()
            }),
        );
        mem.columns = vec![
            MemTableColumn {
                id: 1,
                name: "GRANTEE".to_owned(),
            },
            MemTableColumn {
                id: 2,
                name: "TABLE_SCHEMA".to_owned(),
            },
        ];
        let logical = LogicalPlan::MemTable(Box::new(mem));

        let task = find_best_task(&logical, &PhysicalProperty::default(), &mut ctx).expect("plans");
        let Some(PhysicalPlan::MemTable(physical)) = task.plan() else {
            panic!("expected a physical memory table");
        };
        assert_eq!(physical.base.base.output_names(), names);
    }

    #[test]
    fn a_selection_over_a_dual_plans_end_to_end() {
        // The dispatcher's whole loop on the smallest real tree: exhaust the
        // selection, recurse into the dual (its own findBestTask override),
        // attach, and answer a root task.
        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let mut base = BaseLogicalPlan::new(&allocator, LogicalSelection::TYPE, 0);
        base.base.set_stats(Some(StatsInfo::new(10.0, [])));
        base.set_children(vec![dual(&allocator, 10.0)]);
        let selection = LogicalPlan::Selection(Box::new(LogicalSelection::new(base, vec![tidb_expr::expression::Expression::Constant(tidb_expr::constant::Constant::new(tidb_datatype::Datum::Int(1), tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong)))])));

        let task =
            find_best_task(&selection, &PhysicalProperty::default(), &mut ctx).expect("plans");
        let plan = task.plan().expect("a plan");
        assert!(matches!(plan, PhysicalPlan::Selection(_)));
        assert!(matches!(
            plan.children().first(),
            Some(PhysicalPlan::TableDual(_))
        ));
    }

    #[test]
    fn a_one_row_dual_satisfies_the_order_without_a_sort() {
        // The fits-prop pass wins WITHOUT an enforcer: a Selection passes
        // the required order down (`CloneEssentialFields` keeps SortItems)
        // and a 1-row dual satisfies any order vacuously
        // (`findBestTask4LogicalTableDual`), so Go's cheaper sort-free plan
        // is the answer even with `CanAddEnforcer` set.
        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let mut base = BaseLogicalPlan::new(&allocator, LogicalSelection::TYPE, 0);
        base.base.set_stats(Some(StatsInfo::new(10.0, [])));
        base.set_children(vec![dual(&allocator, 1.0)]);
        let selection = LogicalPlan::Selection(Box::new(LogicalSelection::new(base, vec![tidb_expr::expression::Expression::Constant(tidb_expr::constant::Constant::new(tidb_datatype::Datum::Int(1), tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong)))])));

        let prop = PhysicalProperty {
            sort_items: vec![SortItem::from_unique_id(7, false)],
            can_add_enforcer: true,
            ..PhysicalProperty::default()
        };
        let task = find_best_task(&selection, &prop, &mut ctx).expect("plans");
        let plan = task.plan().expect("a plan");
        assert!(
            matches!(plan, PhysicalPlan::Selection(_)),
            "no Sort: the order rode down to the 1-row dual, got {plan:?}"
        );
    }

    #[test]
    fn an_unsatisfiable_order_is_enforced_with_a_sort_on_top() {
        // A CTE table refuses EVERY required order
        // (`findBestTask4LogicalCTETable`), so the fits-prop pass dies at
        // the child and the ENFORCED branch — empty-property re-exhaust
        // plus `EnforceProperty` — produces the Sort that wins by validity.
        use tidb_planner_core_operator_logicalop::LogicalCTETable;
        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let cte = {
            let mut base = BaseLogicalPlan::new(&allocator, LogicalCTETable::TYPE, 0);
            base.base.set_stats(Some(StatsInfo::new(4.0, [])));
            LogicalPlan::CTETable(Box::new(LogicalCTETable {
                base,
                seed_stat: None,
                name: "c".to_owned(),
                id_for_storage: 1,
                seed_schema: None,
            }))
        };
        let mut base = BaseLogicalPlan::new(&allocator, LogicalSelection::TYPE, 0);
        base.base.set_stats(Some(StatsInfo::new(4.0, [])));
        base.set_children(vec![cte]);
        let selection = LogicalPlan::Selection(Box::new(LogicalSelection::new(base, vec![tidb_expr::expression::Expression::Constant(tidb_expr::constant::Constant::new(tidb_datatype::Datum::Int(1), tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong)))])));

        let prop = PhysicalProperty {
            sort_items: vec![SortItem::from_unique_id(7, false)],
            can_add_enforcer: true,
            ..PhysicalProperty::default()
        };
        let task = find_best_task(&selection, &prop, &mut ctx).expect("plans");
        let plan = task.plan().expect("a plan");
        assert!(
            matches!(plan, PhysicalPlan::Sort(_)),
            "the enforcer Sort tops the plan, got {plan:?}"
        );
        assert!(matches!(
            plan.children().first(),
            Some(PhysicalPlan::Selection(_))
        ));
        assert!(matches!(
            plan.children()[0].children().first(),
            Some(PhysicalPlan::CTETable(_))
        ));
    }

    #[test]
    fn a_data_source_plans_a_table_reader_through_the_dispatcher() {
        // The table-path slice end to end: DataSource -> TableScan in a cop
        // task -> convertToRootTaskImpl's reader -> the Selection attaches
        // above it. The first table query plannable start to finish.
        use tidb_planner_util::path::AccessPath;
        use tidb_planner_core_operator_logicalop::DataSource;

        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let source = {
            let mut base = BaseLogicalPlan::new(&allocator, "DataSource", 0);
            base.base.set_stats(Some(StatsInfo::new(50.0, [])));
            base.base
                .set_schema(Some(tidb_expr::schema::Schema::default()));
            derived_source(DataSource {
                base,
                physical_table_id: 42,
                all_possible_access_paths: vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
                ..DataSource::default()
            })
        };
        let mut base = BaseLogicalPlan::new(&allocator, LogicalSelection::TYPE, 0);
        base.base.set_stats(Some(StatsInfo::new(10.0, [])));
        base.set_children(vec![source]);
        let selection = LogicalPlan::Selection(Box::new(LogicalSelection::new(base, vec![tidb_expr::expression::Expression::Constant(tidb_expr::constant::Constant::new(tidb_datatype::Datum::Int(1), tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong)))])));

        let task =
            find_best_task(&selection, &PhysicalProperty::default(), &mut ctx).expect("plans");
        let plan = task.plan().expect("a plan");
        assert!(matches!(plan, PhysicalPlan::Selection(_)));
        let Some(PhysicalPlan::TableReader(reader)) = plan.children().first() else {
            panic!(
                "a TableReader under the selection, got {:?}",
                plan.children()
            );
        };
        let Some(PhysicalPlan::TableScan(scan)) = reader.table_plan.as_ref() else {
            panic!("the scan hangs off TablePlan");
        };
        assert_eq!(scan.physical_table_id, 42);
    }

    fn apply_candidate_with_outer_stats(
        outer_ndv: f64,
        apply_rows: f64,
        ordered: bool,
    ) -> tidb_planner_core_operator_physicalop::PhysicalApply {
        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let ctx = DispatchContext::new(&allocator, &coster, 1.0)
            .with_apply_cache_capacity(1024)
            .with_ordering_index_selectivity_ratio(0.5);
        let column = tidb_expr::column::Column::new(
            1, tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
        );
        let mut outer = dual(&allocator, 100.0);
        outer.base_mut().base.set_schema(Some(tidb_expr::schema::Schema::new(vec![column.clone()])));
        outer.base_mut().base.set_stats(Some(StatsInfo::new(100.0, [(1, outer_ndv)])));
        let mut base = BaseLogicalPlan::new(&allocator, "Apply", 0);
        base.base.set_schema_shared(outer.schema_shared().cloned());
        base.base.set_stats(Some(StatsInfo::new(apply_rows, [(1, outer_ndv)])));
        base.set_children(vec![outer, dual(&allocator, 10.0)]);
        let mut apply = tidb_planner_core_operator_logicalop::LogicalApply::new(base, tidb_planner_core_base::LogicalJoinType::Inner);
        apply.is_lateral = true;
        apply.cor_cols = vec![tidb_expr::column::CorrelatedColumn::new(column)];
        let prop = PhysicalProperty {
            expected_cnt: 5.0,
            sort_items: if ordered { vec![SortItem::from_unique_id(1, false)] } else { vec![] },
            ..Default::default()
        };
        let (mut candidates, _) = exhaust_physical_plans(&LogicalPlan::Apply(Box::new(apply)), &prop, &ctx).unwrap();
        let PhysicalPlan::Apply(apply) = candidates.remove(0).remove(0) else { panic!("Apply candidate") };
        tidb_planner_core_operator_physicalop::PlanBox::into_inner(apply)
    }

    #[test]
    fn apply_cache_eligibility_uses_outer_input_not_apply_output() {
        assert!(!apply_candidate_with_outer_stats(100.0, 1000.0, true).can_use_cache);
        assert!(apply_candidate_with_outer_stats(70.0, 10.0, true).can_use_cache);
    }

    #[test]
    fn unordered_apply_keeps_outer_expected_count_unbounded() {
        let unordered = apply_candidate_with_outer_stats(70.0, 10.0, false);
        let ordered = apply_candidate_with_outer_stats(70.0, 10.0, true);
        assert_eq!(unordered.hash_join.base.child_req_prop(0).unwrap().expected_cnt, f64::MAX);
        assert_eq!(ordered.hash_join.base.child_req_prop(0).unwrap().expected_cnt, 95.0);
    }

    #[test]
    fn a_hash_join_candidate_retains_the_sessions_concurrency() {
        // Go `NewPhysicalHashJoin` copies
        // `SessionVars.HashJoinConcurrency()` onto every candidate, and the
        // plan cost later reads the candidate field. This must not fall back
        // to the default after the shared physical tree is cached or cloned.
        use tidb_planner_core_operator_logicalop::LogicalJoin;

        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0).with_hash_join_concurrency(13);
        let mut base = BaseLogicalPlan::new(&allocator, LogicalJoin::TYPE, 0);
        base.base.set_stats(Some(StatsInfo::new(5.0, [])));
        base.set_children(vec![dual(&allocator, 10.0), dual(&allocator, 20.0)]);
        let join = LogicalPlan::Join(Box::new(LogicalJoin {
            base,
            ..LogicalJoin::default()
        }));

        let task = find_best_task(&join, &PhysicalProperty::default(), &mut ctx).expect("plans");
        let Some(PhysicalPlan::HashJoin(hash_join)) = task.plan() else {
            panic!("a hash join candidate, got {:?}", task.plan());
        };
        assert_eq!(hash_join.concurrency, 13);
        let cloned = task.plan().expect("plan").clone_shallow();
        let PhysicalPlan::HashJoin(cloned) = cloned else {
            unreachable!();
        };
        assert_eq!(cloned.concurrency, 13, "cached-plan clones retain it");
    }

    #[test]
    fn index_join_probe_average_preserves_fractional_outer_rows() {
        use tidb_planner_core_operator_logicalop::LogicalJoin;
        use tidb_expr::expression::Expression;

        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let left = Column::new(1, FieldType::new(FieldTypeCode::LongLong));
        let right = Column::new(2, FieldType::new(FieldTypeCode::LongLong));
        for outer_rows in [0.8, 0.0] {
            let mut outer = dual(&allocator, outer_rows);
            outer
                .base_mut()
                .base
                .set_schema(Some(Schema::new(vec![left.clone()])));
            let mut inner = dual(&allocator, 8.0);
            inner
                .base_mut()
                .base
                .set_schema(Some(Schema::new(vec![right.clone()])));
            let mut base = BaseLogicalPlan::new(&allocator, LogicalJoin::TYPE, 0);
            base.base.set_stats(Some(StatsInfo::new(0.8, [])));
            base.set_children(vec![outer, inner]);
            let join = LogicalPlan::Join(Box::new(LogicalJoin {
                base,
                equal_cond_out_cnt: 0.8,
                left_properties: vec![vec![left.clone()]],
                right_properties: vec![vec![right.clone()]],
                equal_conditions: vec![tidb_expr::new_function_base(
                    &tidb_exprctx::NoColumns,
                    "eq",
                    FieldType::new(FieldTypeCode::Tiny),
                    vec![
                        Expression::Column(left.clone()),
                        Expression::Column(right.clone()),
                    ],
                ).unwrap().into_scalar_function().unwrap().into()],
                ..LogicalJoin::default()
            }));
            let (candidates, _) =
                exhaust_physical_plans(&join, &PhysicalProperty::default(), &ctx).unwrap();
            let mut checked = 0;
            for candidate in candidates.iter().flatten() {
                let Some(runtime) = candidate
                    .base()
                    .child_req_prop(1)
                    .and_then(|prop| prop.index_join_prop.as_ref())
                else {
                    continue;
                };
                assert_eq!(
                    runtime.avg_inner_row_count,
                    if outer_rows > 0.0 { 1.0 } else { 0.0 }
                );
                checked += 1;
            }
            assert!(checked > 0, "must inspect actual IndexJoin candidates");
        }
    }

    #[test]
    fn a_false_pushed_constant_short_circuits_into_a_dual() {
        // `tryToGetDualTask` (`find_best_task.go:749`): WHERE FALSE never
        // touches a path.
        use tidb_planner_core_operator_logicalop::DataSource;
        use tidb_datatype::Datum;
        use tidb_expr::constant::Constant;
        use tidb_expr::expression::Expression;

        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let source = {
            let mut base = BaseLogicalPlan::new(&allocator, "DataSource", 0);
            base.base.set_stats(Some(StatsInfo::new(50.0, [])));
            derived_source(DataSource {
                base,
                pushed_down_conds: vec![Expression::Constant(Constant::new(
                    Datum::Int(0),
                    tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
                ))].into(),
                ..DataSource::default()
            })
        };
        let task =
            find_best_task(&source, &PhysicalProperty::default(), &mut ctx).expect("answers");
        assert!(
            matches!(task.plan(), Some(PhysicalPlan::TableDual(_))),
            "the dual short-circuit, got {:?}",
            task.plan()
        );
    }

    /// The public column of an integer primary key that is the handle.
    fn handle_column_info() -> tidb_model::GoShared<tidb_model::ColumnInfo> {
        let mut info = tidb_model::ColumnInfo { id: 1, state: tidb_model::SchemaState::PUBLIC, ..Default::default() };
        info.field_type = tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong);
        info.field_type.add_flags(tidb_datatype::FieldTypeFlags::PRI_KEY);
        tidb_model::GoShared::new(info)
    }

    #[test]
    fn a_handle_ordered_requirement_admits_a_keep_order_scan() {
        // `matchProperty`'s int-handle arm (`find_best_task.go:1082`): ONE
        // sort item on the pk-is-handle column admits the scan with
        // KeepOrder (and Desc for a descending item); any other order
        // refuses.
        use tidb_planner_util::path::AccessPath;
        use tidb_planner_core_operator_logicalop::DataSource;
        use tidb_datatype::{FieldType, FieldTypeCode};
        use tidb_expr::column::Column;

        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let source = |ctx_alloc: &PlanIdAllocator| {
            let mut base = BaseLogicalPlan::new(ctx_alloc, "DataSource", 0);
            base.base.set_stats(Some(StatsInfo::new(50.0, [])));
            let handle = Column::new(9, FieldType::new(FieldTypeCode::LongLong));
            base.base.set_schema(Some(Schema { columns: vec![handle.clone()], ..Schema::default() }));
            derived_source(DataSource {
            table_info: Some(tidb_model::GoShared::new(tidb_model::TableInfo { pk_is_handle: true, ..tidb_model::TableInfo::default() })),
                base,
                handle_is_int: true,
                columns: vec![handle_column_info()].into(),
                handle_cols: vec![handle],
                all_possible_access_paths: vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
                ..DataSource::default()
            })
        };

        // ORDER BY pk DESC: admitted, KeepOrder + Desc.
        let prop = PhysicalProperty::new(TaskType::Root, &tidb_planner_property::columns_with_unique_ids(&[9]), true, f64::MAX, false);
        let task = find_best_task(&source(&allocator), &prop, &mut ctx).expect("plans");
        let Some(PhysicalPlan::TableReader(reader)) = task.plan() else {
            panic!("a TableReader, got {:?}", task.plan());
        };
        let Some(PhysicalPlan::TableScan(scan)) = reader.table_plan.as_ref() else {
            panic!("the scan hangs off TablePlan");
        };
        assert!(scan.keep_order && scan.desc);

        // ORDER BY a non-handle column: refused.
        let prop = PhysicalProperty::new(TaskType::Root, &tidb_planner_property::columns_with_unique_ids(&[1]), false, f64::MAX, false);
        let task = find_best_task(&source(&allocator), &prop, &mut ctx).expect("answers");
        assert!(task.invalid());
    }

    #[test]
    fn read_from_storage_tiflash_selects_the_tiflash_table_path() {
        use tidb_planner_util::path::AccessPath;
        use tidb_planner_core_operator_logicalop::DataSource;
        use tidb_planner_core_operator_logicalop::data_source::PREFER_TIFLASH;

        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let mut base = BaseLogicalPlan::new(&allocator, "DataSource", 0);
        base.base.set_stats(Some(StatsInfo::new(50.0, [])));
        let mut ds = DataSource {
            base,
            physical_table_id: 7,
            all_possible_access_paths: vec![
                AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into(),
                // Go `deriveTablePathStats` without conditions: the full
                // integer range.
                AccessPath {
                    ranges: tidb_ranger::points::full_int_range(false).into(),
                    ..AccessPath::table_path(tidb_kv::store_type::StoreType::TiFlash, false, None)
                }.into(),
            ],
            prefer_store_type: PREFER_TIFLASH,
            ..DataSource::default()
        };
        ds.set_tiflash_replica(Some(tidb_model::TiFlashReplicaInfo {
            count: 1,
            available: true,
            ..Default::default()
        }));
        let source = derived_source(ds);

        let task = find_best_task(&source, &PhysicalProperty::default(), &mut ctx).expect("plans");
        let Some(PhysicalPlan::TableReader(reader)) = task.plan() else {
            panic!("a TableReader, got {:?}", task.plan());
        };
        assert_eq!(
            reader.store_type,
            tidb_kv::store_type::StoreType::TiFlash
        );
        // Go `adjustReadReqType` (`physical_table_reader.go:299`): a TiFlash
        // reader whose table plan is an ExchangeSender reads through MPP, and
        // the single-fragment root shape is
        // TableReader -> ExchangeSender(PassThrough) -> TableScan
        // (`GenerateRootMPPTasks`, `fragment.go:167`).
        assert_eq!(
            reader.read_req_type,
            tidb_planner_core_operator_physicalop::physical_table_reader::ReadReqType::Mpp
        );
        let Some(PhysicalPlan::ExchangeSender(sender)) = reader.table_plan.as_ref() else {
            panic!("the TiFlash fragment hangs off TablePlan");
        };
        assert_eq!(
            sender.exchange_type,
            tidb_planner_core_operator_physicalop::ExchangeType::PassThrough
        );
        let Some(PhysicalPlan::TableScan(scan)) = sender.base.children().first() else {
            panic!("the TiFlash scan hangs off the exchange sender");
        };
        assert_eq!(
            scan.store_type,
            tidb_kv::store_type::StoreType::TiFlash
        );
    }

    #[test]
    fn pushed_conditions_become_scan_ranges() {
        // The ranger wire-in: `WHERE pk > 5` on the int handle fills the
        // table scan's ranges with `(5, +inf]`; an indexed `b = 7` fills
        // the index scan's ranges with the point.
        use tidb_planner_util::path::AccessPath;
        use tidb_planner_core_operator_logicalop::DataSource;
        use tidb_datatype::{Datum, FieldType, FieldTypeCode};
        use tidb_expr::column::Column;
        use tidb_expr::constant::Constant;
        use tidb_expr::expression::Expression;
        use tidb_expr::schema::Schema;

        let allocator = PlanIdAllocator::new();
        let coster = crate::find_best_task::coster::Ver2Coster::default();
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let pk = Column::new(11, {
            let mut ft = FieldType::new(FieldTypeCode::LongLong);
            ft.set_flag(ft.flags() | tidb_datatype::FieldTypeFlags::PRI_KEY);
            ft
        });
        let b = Column::new(12, FieldType::new(FieldTypeCode::LongLong));
        let cmp = |name: &str, col: &Column, v: i64| {
            tidb_expr::new_function_base(
                &tidb_exprctx::NoColumns,
                name,
                FieldType::new(FieldTypeCode::LongLong),
                vec![
                    Expression::Column(col.clone()),
                    Expression::Constant(Constant::new(
                        Datum::Int(v),
                        FieldType::new(FieldTypeCode::LongLong),
                    )),
                ],
            ).unwrap()
        };
        let build = |conds: Vec<Expression>, paths: Vec<tidb_planner_util::path::SharedAccessPath>| {
            let mut base = BaseLogicalPlan::new(&allocator, "DataSource", 0);
            base.base.set_stats(Some(StatsInfo::new(100.0, [])));
            let mut schema = Schema::default();
            schema.columns = vec![pk.clone(), b.clone()];
            base.base.set_schema(Some(schema));
            derived_source(DataSource {
            table_info: Some(tidb_model::GoShared::new(tidb_model::TableInfo { pk_is_handle: true, indices: tidb_model::GoSharedPointerSlice::from_handles((vec![tidb_model::GoShared::new(tidb_model::IndexInfo {
                    id: 3,
                    name: tidb_ast::CiString::new("ib"),
                    columns: vec![tidb_model::IndexColumn {
                        name: tidb_ast::CiString::new("b"),
                        offset: 1,
                        length: -1,
                        ..tidb_model::IndexColumn::default()
                    }].into(),
                    ..tidb_model::IndexInfo::default()
                })]).into_iter().map(Some).collect()), ..tidb_model::TableInfo::default() })),
                base,
                physical_table_id: 7,
                columns: vec![
                    tidb_model::GoShared::new({
                            let mut info = tidb_model::ColumnInfo {
                                id: 1,
                                name: tidb_ast::CiString::new("pk"),
                                state: tidb_model::SchemaState::PUBLIC,
                                ..tidb_model::ColumnInfo::default()
                            };
                            info.add_flag(u64::from(tidb_datatype::FieldTypeFlags::PRI_KEY));
                            info.add_flag(u64::from(tidb_datatype::FieldTypeFlags::NOT_NULL));
                            info
                        }),
                    tidb_model::GoShared::new({
                            let info = tidb_model::ColumnInfo {
                                id: 2,
                                name: tidb_ast::CiString::new("b"),
                                state: tidb_model::SchemaState::PUBLIC,
                                ..tidb_model::ColumnInfo::default()
                            };
                            info
                        }),
                ].into(),
                pushed_down_conds: conds.into(),
                all_possible_access_paths: paths,
                ..DataSource::default()
            })
        };

        // Table path with pk > 5.
        let source = build(
            vec![cmp("gt", &pk, 5)],
            vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
        );
        let task = find_best_task(&source, &PhysicalProperty::default(), &mut ctx).expect("plans");
        let Some(PhysicalPlan::TableReader(reader)) = task.plan() else {
            panic!("a TableReader, got {:?}", task.plan());
        };
        let scan = match reader.table_plan.as_ref() {
            Some(PhysicalPlan::TableScan(scan)) => scan,
            Some(PhysicalPlan::Selection(selection)) => {
                let Some(PhysicalPlan::TableScan(scan)) = selection.base.children().first() else {
                    panic!("the residual selection's scan");
                };
                scan
            }
            other => panic!("the scan, got {other:?}"),
        };
        assert_eq!(scan.ranges.len(), 1);
        assert_eq!(scan.ranges[0].to_display_string(), "(5,+inf]");
        assert!(!tidb_ranger::types::has_full_range(&scan.ranges, false));
        // Go's `adjustCountAfterAccess` raises the pseudo range estimate to
        // the logical DataSource row count when the access estimate is lower.
        let scanned = scan.base.base.stats_info().expect("stats").row_count();
        assert!((scanned - 100.0).abs() < 1e-9, "{scanned}");

        // A predicate on an ordinary column is residual to the table path.
        // It must not be interpreted as an integer-handle point/range merely
        // because it was pushed into the DataSource.
        let source = build(
            vec![cmp("eq", &b, 7)],
            vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
        );
        let task = find_best_task(&source, &PhysicalProperty::default(), &mut ctx).expect("plans");
        let Some(PhysicalPlan::TableReader(reader)) = task.plan() else {
            panic!("a TableReader, got {:?}", task.plan());
        };
        let scan = match reader.table_plan.as_ref() {
            Some(PhysicalPlan::TableScan(scan)) => scan,
            Some(PhysicalPlan::Selection(selection)) => {
                let Some(PhysicalPlan::TableScan(scan)) = selection.base.children().first() else {
                    panic!("the residual selection's scan");
                };
                scan
            }
            other => panic!("the scan, got {other:?}"),
        };
        assert!(tidb_ranger::types::has_full_range(&scan.ranges, false));
        assert_eq!(
            scan.base.base.stats_info().expect("stats").row_count(),
            100.0,
            "a non-handle predicate must not scale table-range cardinality",
        );
        assert!(scan.access_condition.is_empty());

        // Go's ranger reads PlanCacheParams, not Constant.Value saved at
        // PREPARE. Cover both table ranges and index detachment in this funnel.
        struct Parameters(Datum);
        impl tidb_exprctx::Columns for Parameters {
            fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
                None
            }
            fn param_value(&self, order: usize) -> Result<Datum, tidb_exprctx::EvalError> {
                std::slice::from_ref(&self.0).get(order).cloned().ok_or(
                    tidb_exprctx::EvalError::Unsupported("unbound prepared parameter"),
                )
            }
        }
        let mut parameter_predicate = cmp("gt", &pk, 0);
        let Expression::ScalarFunction(comparison) = &mut parameter_predicate else {
            unreachable!()
        };
        let Expression::Constant(parameter) = &mut comparison.args[1] else {
            unreachable!()
        };
        parameter.param_marker = Some(tidb_expr::constant::ParamMarker { order: 0 });
        for value in [5, 9] {
            let parameters = Parameters(Datum::Int(value));
            let evaluate =
                |expression: &Expression| tidb_expr::eval_expression_once(expression, &parameters);
            let mut context =
                DispatchContext::new(&allocator, &coster, 1.0).with_expression_evaluator(&evaluate);
            let source = build(
                vec![parameter_predicate.clone()],
                vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
            );
            let LogicalPlan::DataSource(source) = source else { unreachable!() };
            let source = LogicalPlan::DataSource(Box::new(derive_paths_in(*source, &parameters)));
            let task = find_best_task(&source, &PhysicalProperty::default(), &mut context).unwrap();
            let Some(PhysicalPlan::TableReader(reader)) = task.plan() else {
                panic!("table reader")
            };
            let mut scan = reader.table_plan.as_ref().unwrap();
            while let [child] = scan.children() {
                scan = child;
            }
            let PhysicalPlan::TableScan(scan) = scan else {
                panic!("table scan")
            };
            assert_eq!(
                scan.ranges[0].to_display_string(),
                format!("({value},+inf]")
            );
            let detached = context
                .access_path_derivation_context()
            .detach_index_range(
                    std::slice::from_ref(&parameter_predicate),
                    std::slice::from_ref(&pk),
                    &[-1],
                )
                .unwrap();
            assert_eq!(
                detached.ranges[0].to_display_string(),
                format!("({value},+inf]")
            );
        }
    }

    /// Go master `HandleColsToAppend` (f994e8da277): a complete non-unique
    /// secondary index on a clustered table is followed by the whole common
    /// handle with its lengths; a handle column the index already holds
    /// suppresses the append.
    #[test]
    fn a_common_handle_is_appended_to_a_non_unique_index_path() {
        use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags};
        let ty = FieldType::new(FieldTypeCode::LongLong);
        let declared = tidb_expr::column::Column::new(1, ty);
        let mut binary = FieldType::new(FieldTypeCode::VarString);
        binary.add_flags(FieldTypeFlags::BINARY);
        let handle = tidb_expr::column::Column::new(2, binary);
        let source = tidb_planner_core_operator_logicalop::DataSource {
            table_info: Some(tidb_model::GoShared::new(tidb_model::TableInfo { common_handle_version: 0, is_common_handle: true, ..tidb_model::TableInfo::default() })),
            common_handle_cols: vec![handle],
            common_handle_lens: vec![3],
            ..Default::default()
        };
        let index = tidb_model::GoShared::new(tidb_model::IndexInfo {
            columns: vec![tidb_model::IndexColumn {
                name: tidb_ast::CiString::new("a"),
                offset: 0,
                length: -1,
                ..tidb_model::IndexColumn::default()
            }].into(),
            ..tidb_model::IndexInfo::default()
        });
        let prefix = vec![Some((declared, -1))];
        let appended = source.handle_cols_to_append(&index, &prefix);
        assert_eq!(
            appended.iter().map(|(column, length)| (column.unique_id, *length)).collect::<Vec<_>>(),
            vec![(2, 3)]
        );
        // The index already holds the handle column: nothing is appended.
        let overlapping = vec![Some((source.common_handle_cols[0].clone(), -1))];
        assert!(source.handle_cols_to_append(&index, &overlapping).is_empty());
    }

    #[test]
    fn a_secondary_index_range_reaches_into_the_appended_common_handle() {
        // Go master `HandleColsToAppend` (f994e8da277) appends the clustered
        // common handle (b, c) to the non-unique `ia(a)`, so the tuple
        // comparison becomes ranges over (a, b, c) with no filter left: Go's
        // `TestCommonHandleIndexRangesWithTupleCompare` prints
        // `range:(1 2 3,1 2 +inf], (1 2,1 +inf], (1,+inf]`.
        use tidb_planner_core_operator_logicalop::DataSource;
        use tidb_datatype::{Datum, FieldType, FieldTypeCode, UNSPECIFIED_LENGTH};
        use tidb_expr::constant::Constant;
        use tidb_expr::expression::Expression;

        let column = |unique_id| Column::new(unique_id, FieldType::new(FieldTypeCode::LongLong));
        let (a, b, c) = (column(11), column(12), column(13));
        let cmp = |name: &str, left: &Column, value: i64| {
            tidb_expr::new_function_base(
                &tidb_exprctx::NoColumns,
                name,
                FieldType::new(FieldTypeCode::LongLong),
                vec![
                    Expression::Column(left.clone()),
                    Expression::Constant(Constant::new(
                        Datum::Int(value),
                        FieldType::new(FieldTypeCode::LongLong),
                    )),
                ],
            ).unwrap()
        };
        let and = |items: Vec<Expression>| {
            tidb_expr::simple_expr::compose_cnf_condition(items).expect("non-empty CNF")
        };
        let cond = tidb_expr::simple_expr::compose_dnf_condition(vec![
            cmp("gt", &a, 1),
            and(vec![cmp("eq", &a, 1), cmp("gt", &b, 2)]),
            and(vec![cmp("eq", &a, 1), cmp("eq", &b, 2), cmp("gt", &c, 3)]),
        ])
        .expect("non-empty DNF");

        let allocator = PlanIdAllocator::new();
        let coster = crate::find_best_task::coster::Ver2Coster::default();
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let mut base = BaseLogicalPlan::new(&allocator, "DataSource", 0);
        base.base.set_stats(Some(StatsInfo::new(
            100.0,
            [(11, 100.0), (12, 100.0), (13, 100.0)],
        )));
        base.base
            .set_schema(Some(Schema::new(vec![a.clone(), b.clone(), c.clone()])));
        let index_0 = tidb_model::GoShared::new(tidb_model::IndexInfo {
                id: 3,
                name: tidb_ast::CiString::new("ia"),
                columns: vec![tidb_model::IndexColumn {
                    name: tidb_ast::CiString::new("a"),
                    offset: 0,
                    length: UNSPECIFIED_LENGTH,
                    ..tidb_model::IndexColumn::default()
                }].into(),
                ..tidb_model::IndexInfo::default()
            });
        let source = derived_source({ let mut fixture = DataSource {
            table_info: Some(tidb_model::GoShared::new(tidb_model::TableInfo { is_common_handle: true, indices: tidb_model::GoSharedPointerSlice::from_handles((vec![index_0.clone()]).into_iter().map(Some).collect()), ..tidb_model::TableInfo::default() })),
            base,
            physical_table_id: 7,
            handle_is_int: false,
            columns: vec![
                tidb_model::GoShared::new({
                        let info = tidb_model::ColumnInfo {
                            id: 1,
                            name: tidb_ast::CiString::new("a"),
                            state: tidb_model::SchemaState::PUBLIC,
                            ..tidb_model::ColumnInfo::default()
                        };
                        info
                    }),
                tidb_model::GoShared::new({
                        let info = tidb_model::ColumnInfo {
                            id: 2,
                            name: tidb_ast::CiString::new("b"),
                            state: tidb_model::SchemaState::PUBLIC,
                            ..tidb_model::ColumnInfo::default()
                        };
                        info
                    }),
                tidb_model::GoShared::new({
                        let info = tidb_model::ColumnInfo {
                            id: 3,
                            name: tidb_ast::CiString::new("c"),
                            state: tidb_model::SchemaState::PUBLIC,
                            ..tidb_model::ColumnInfo::default()
                        };
                        info
                    }),
            ].into(),
            common_handle_cols: vec![b, c],
            common_handle_lens: vec![UNSPECIFIED_LENGTH; 2],
            pushed_down_conds: vec![cond].into(),
            all_possible_access_paths: vec![tidb_planner_util::path::AccessPath::index_path(index_0.clone()).into()],
            ..DataSource::default()
        }; fixture.set_table_id(7); fixture });
        let task = find_best_task(&source, &PhysicalProperty::default(), &mut ctx).expect("plans");

        let index_plan = match task.plan().expect("physical plan") {
            PhysicalPlan::IndexLookUpReader(reader) => reader.index_plan.as_ref(),
            PhysicalPlan::IndexReader(reader) => reader.index_plan.as_ref(),
            other => panic!("expected an index reader, got {other:?}"),
        };
        let Some(PhysicalPlan::IndexScan(scan)) = index_plan else {
            panic!("expected the index scan with no filter above it, got {index_plan:?}");
        };
        let rendered = scan
            .ranges
            .iter()
            .map(tidb_ranger::types::Range::to_display_string)
            .collect::<Vec<_>>();
        assert_eq!(rendered, ["(1 2 3,1 2 +inf]", "(1 2,1 +inf]", "(1,+inf]"]);
    }

    /// Go `DataSource.PruneColumns` changes the schema and the column list
    /// together before it asks which indexes cover the source again.
    #[test]
    fn pruning_after_statistics_checks_index_coverage_on_the_pruned_schema() {
        use tidb_planner_core_operator_logicalop::DataSource;
        let allocator = PlanIdAllocator::new();
        let names = ["x", "a", "b"];
        let columns: Vec<Column> = (1..=3)
            .map(|id| {
                let mut column = Column::new(id, FieldType::new(FieldTypeCode::LongLong));
                column.id = id;
                column
            })
            .collect();
        let index = tidb_model::GoShared::new(tidb_model::IndexInfo {
            columns: vec![tidb_model::IndexColumn {
                name: tidb_ast::CiString::new("b"),
                offset: 2,
                length: -1,
                ..tidb_model::IndexColumn::default()
            }]
            .into(),
            ..tidb_model::IndexInfo::default()
        });
        let mut ds = DataSource {
            columns: names
                .iter()
                .zip(1..)
                .map(|(name, id)| {
                    tidb_model::GoShared::new(tidb_model::ColumnInfo {
                        id,
                        name: tidb_ast::CiString::new(*name),
                        state: tidb_model::SchemaState::PUBLIC,
                        ..tidb_model::ColumnInfo::default()
                    })
                })
                .collect(),
            ..DataSource::default()
        };
        ds.base.base.set_schema(Some(tidb_expr::schema::Schema::new(columns.clone())));
        ds.base.base.set_stats(Some(StatsInfo::new(10.0, [])));
        ds.all_possible_access_paths = vec![tidb_planner_util::path::AccessPath::index_path(index).into()];
        let context = crate::rule::rule_tests::test_context(&allocator);
        let (plan, error) = tidb_planner_core_operator_logicalop::rewrite::prune_columns(
            &context,
            LogicalPlan::DataSource(Box::new(ds)),
            vec![columns[2].clone()],
        );
        assert!(error.is_none());
        let LogicalPlan::DataSource(source) = &plan else {
            unreachable!()
        };
        assert_eq!(source.columns.len(), 1);
        assert_eq!(source.base.base.schema().map(|schema| schema.columns.len()), Some(1));
        assert_eq!(source.path_by_index_id(0).and_then(|path| path.is_single_scan), Some(true));
    }

    #[test]
    fn prefix_single_scan_distinguishes_unpruned_full_values_and_null_arguments() {
        use tidb_planner_core_operator_logicalop::data_source::{DataSource};
        use tidb_expr::expression::Expression;
        let allocator = PlanIdAllocator::new();
        let a = Column::new(11, FieldType::new(FieldTypeCode::Varchar).with_flen(20));
        let b = Column::new(12, FieldType::new(FieldTypeCode::LongLong));
        let mut base = BaseLogicalPlan::new(&allocator, "DataSource", 0);
        base.base
            .set_schema(Some(Schema::new(vec![a.clone(), b.clone()])));
        let mut ds = DataSource {
            base,
            columns: vec![
                tidb_model::GoShared::new({
                        let info = tidb_model::ColumnInfo {
                            id: 1,
                            name: tidb_ast::CiString::new("a"),
                            state: tidb_model::SchemaState::PUBLIC,
                            ..tidb_model::ColumnInfo::default()
                        };
                        info
                    }),
                tidb_model::GoShared::new({
                        let info = tidb_model::ColumnInfo {
                            id: 2,
                            name: tidb_ast::CiString::new("b"),
                            state: tidb_model::SchemaState::PUBLIC,
                            ..tidb_model::ColumnInfo::default()
                        };
                        info
                    }),
            ].into(),
            ..DataSource::default()
        };
        let index = tidb_model::GoShared::new(tidb_model::IndexInfo {
            columns: vec![
                tidb_model::IndexColumn {
                    name: tidb_ast::CiString::new("a"),
                    offset: 0,
                    length: 2,
                    ..tidb_model::IndexColumn::default()
                },
                tidb_model::IndexColumn {
                    name: tidb_ast::CiString::new("b"),
                    offset: 1,
                    length: -1,
                    ..tidb_model::IndexColumn::default()
                },
            ].into(),
            ..tidb_model::IndexInfo::default()
        });
        let call = |name: &str, args| {
            tidb_expr::new_function_base(
                &tidb_exprctx::NoColumns,
                name,
                FieldType::new(FieldTypeCode::LongLong),
                args,
            ).unwrap()
        };
        let null = call("isnull", vec![Expression::Column(a.clone())]);
        assert!(
            !index_path_is_single_scan(&ds, &index, true),
            "an unpruned nil list requires full schema coverage"
        );
        ds.cols_requiring_full_len = Some(Vec::new());
        assert!(index_path_is_single_scan(&ds, &index, true));
        assert!(!index_path_is_single_scan(&ds, &index, false));
        ds.cols_requiring_full_len = Some(vec![b.clone()]);
        for (condition, covered) in [
            (null.clone(), true),
            (call("not", vec![null.clone()]), true),
            (call("or", vec![null.clone(), Expression::Column(b)]), true),
            (
                call("or", vec![null.clone(), Expression::Column(a.clone())]),
                false,
            ),
            (
                call(
                    "isnull",
                    vec![call("length", vec![Expression::Column(a.clone())])],
                ),
                false,
            ),
        ] {
            assert_eq!(
                index_covers_condition(&ds, &index, &condition, true),
                covered
            );
            assert!(!index_covers_condition(&ds, &index, &condition, false));
            ds.all_conds = vec![condition].into();
            assert_eq!(index_path_is_single_scan(&ds, &index, true), covered);
        }
        ds.all_conds = vec![null].into();
        ds.cols_requiring_full_len = Some(vec![a]);
        assert!(
            !index_path_is_single_scan(&ds, &index, true),
            "full parent output cannot use a prefix"
        );

        ds.all_possible_access_paths = vec![tidb_planner_util::path::AccessPath::index_path(index.clone()).into()];
        ds.set_table_indices(vec![index]);
        ds.table_stats = Some(StatsInfo::new(10.0, []).into());
        let mut plan = LogicalPlan::DataSource(Box::new(ds));
        let context = crate::rule::rule_tests::test_context(&allocator);
        plan.recursive_derive_stats_with_context(&[], &context)
            .unwrap();
        let LogicalPlan::DataSource(source) = &mut plan else {
            unreachable!()
        };
        assert_eq!(
            source
                .path_by_index_id(0)
                .and_then(|path| path.is_single_scan),
            Some(false)
        );
        let estimate = source.path_by_index_id(0).unwrap().row_estimate;
        assert!(estimate.is_some(), "derivation fills the index path's estimate");
        source.cols_requiring_full_len = Some(Vec::new());
        plan.recursive_derive_stats_with_context(&[], &context)
            .unwrap();
        let LogicalPlan::DataSource(source) = &mut plan else {
            unreachable!()
        };
        assert_eq!(
            source.path_by_index_id(0).and_then(|path| path.is_single_scan),
            Some(false),
            "final pruning must not change the path retained by join reorder"
        );
        assert_eq!(
            source.clone_shallow().path_by_index_id(0).unwrap().row_estimate,
            source.path_by_index_id(0).unwrap().row_estimate
        );
        assert_eq!(
            source.clone_shallow().path_by_index_id(0).unwrap().is_single_scan,
            source.path_by_index_id(0).unwrap().is_single_scan
        );
        let mut cloned = source.clone_shallow();
        cloned.path_by_index_id_mut(0).unwrap().row_estimate = None;
        assert_eq!(
            source.path_by_index_id(0).unwrap().row_estimate,
            estimate,
            "a cloned datasource owns its derived state"
        );
        source.base.base.set_stats(None);
        plan.recursive_derive_stats_with_context(&[], &context)
            .unwrap();
        let LogicalPlan::DataSource(source) = &mut plan else {
            unreachable!()
        };
        assert_eq!(
            source.path_by_index_id(0).and_then(|path| path.is_single_scan),
            Some(true),
            "reinitialized statistics derive a new path from current requirements"
        );
        assert_eq!(
            source.path_by_index_id(0).unwrap().row_estimate,
            estimate,
            "covering derivation preserves access estimates and risk bounds"
        );
        source.base.base.set_stats(None);
        let mut context = context;
        context.opt_prefix_index_single_scan = false;
        plan.recursive_derive_stats_with_context(&[], &context)
            .unwrap();
        let LogicalPlan::DataSource(source) = &plan else {
            unreachable!()
        };
        assert_eq!(
            source
                .path_by_index_id(0)
                .and_then(|path| path.is_single_scan),
            Some(false)
        );
    }

    #[test]
    fn a_non_covering_index_plans_the_lookup_double_read() {
        // `IsSingleScan` end to end: with the catalog's column list filled,
        // an index that lacks a schema column is NOT a single scan, so its
        // cop task carries BOTH halves and converts through
        // `BuildIndexLookUpTask` — while a covering index still plans the
        // plain IndexReader.
        use tidb_planner_util::path::AccessPath;
        use tidb_planner_core_operator_logicalop::DataSource;
        use tidb_datatype::{FieldType, FieldTypeCode};
        use tidb_expr::column::Column;
        use tidb_expr::schema::Schema;

        let allocator = PlanIdAllocator::new();
        let coster = crate::find_best_task::coster::Ver2Coster::default();
        let column_ids = tidb_planner_core_base::ColumnIdAllocator::new();
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0).with_column_ids(&column_ids);
        let build = |index_columns: Vec<tidb_model::IndexColumn>| {
            let mut base = BaseLogicalPlan::new(&allocator, "DataSource", 0);
            let idx_cols = index_columns
                .iter()
                .map(|column| {
                    (Column::new(11 + i64::from(column.offset), FieldType::new(FieldTypeCode::LongLong)), i64::from(column.length))
                })
                .collect();
            base.base.set_stats(Some(StatsInfo::new(50.0, [])));
            let index_0 = tidb_model::GoShared::new(tidb_model::IndexInfo {
                    id: 3,
                    name: tidb_ast::CiString::new("ib"),
                    columns: (index_columns).into(),
                    ..tidb_model::IndexInfo::default()
                });
            let mut schema = Schema::default();
            schema.columns = vec![
                Column::new(11, FieldType::new(FieldTypeCode::LongLong)),
                Column::new(12, FieldType::new(FieldTypeCode::LongLong)),
            ];
            base.base.set_schema(Some(schema));
            derived_source(DataSource {
            table_info: Some(tidb_model::GoShared::new(tidb_model::TableInfo { indices: tidb_model::GoSharedPointerSlice::from_handles((vec![index_0.clone()]).into_iter().map(Some).collect()), ..tidb_model::TableInfo::default() })),
                base,
                physical_table_id: 7,
                columns: vec![
                    tidb_model::GoShared::new({
                            let info = tidb_model::ColumnInfo {
                                id: 1,
                                name: tidb_ast::CiString::new("a"),
                                state: tidb_model::SchemaState::PUBLIC,
                                ..tidb_model::ColumnInfo::default()
                            };
                            info
                        }),
                    tidb_model::GoShared::new({
                            let info = tidb_model::ColumnInfo {
                                id: 2,
                                name: tidb_ast::CiString::new("b"),
                                state: tidb_model::SchemaState::PUBLIC,
                                ..tidb_model::ColumnInfo::default()
                            };
                            info
                        }),
                ].into(),
                all_possible_access_paths: vec![
                    AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into(),
                    AccessPath { idx_cols, ..AccessPath::index_path(index_0.clone()) }.into(),
                ],
                ..DataSource::default()
            })
        };
        let order_by_b = PhysicalProperty::new(TaskType::Root, &tidb_planner_property::columns_with_unique_ids(&[12]), false, f64::MAX, false);

        // Index on (b) alone: column `a` is uncovered — the double read
        // plans, its index side keeping the order and its table side reading
        // the rows back.
        let narrow = build(vec![tidb_model::IndexColumn {
            name: tidb_ast::CiString::new("b"),
            offset: 1,
            length: -1,
            ..tidb_model::IndexColumn::default()
        }]);
        let task = find_best_task(&narrow, &order_by_b, &mut ctx).expect("plans");
        let reader = task.plan().and_then(|plan| match plan {
            PhysicalPlan::Projection(_) => plan.children().first(),
            _ => Some(plan),
        });
        let Some(PhysicalPlan::IndexLookUpReader(lookup)) = reader else {
            panic!("an IndexLookUpReader, got {:?}", task.plan());
        };
        assert!(lookup.keep_order, "the double read carries the order");
        assert!(
            matches!(lookup.index_plan.as_ref(), Some(PhysicalPlan::IndexScan(scan)) if scan.keep_order),
            "the index side keeps order"
        );
        assert!(
            matches!(
                lookup.table_plan.as_ref(),
                Some(PhysicalPlan::TableScan(_))
            ),
            "the table side reads rows back"
        );

        // Index on (b, a): covering, the reader plans as before.
        let covering = build(vec![
            tidb_model::IndexColumn {
                name: tidb_ast::CiString::new("b"),
                offset: 1,
                length: -1,
                ..tidb_model::IndexColumn::default()
            },
            tidb_model::IndexColumn {
                name: tidb_ast::CiString::new("a"),
                offset: 0,
                length: -1,
                ..tidb_model::IndexColumn::default()
            },
        ]);
        let task = find_best_task(&covering, &order_by_b, &mut ctx).expect("plans");
        assert!(
            matches!(task.plan(), Some(PhysicalPlan::IndexReader(_))),
            "got {:?}",
            task.plan()
        );

        // A PREFIX index column neither covers its own column
        // (`isIndexColsCoveringCol` requires full length) nor carries an
        // order (`isMatchProp` walks `FullIdxCols`): the ordered property
        // has no server at all.
        let prefix = build(vec![
            tidb_model::IndexColumn {
                name: tidb_ast::CiString::new("b"),
                offset: 1,
                length: 10,
                ..tidb_model::IndexColumn::default()
            },
            tidb_model::IndexColumn {
                name: tidb_ast::CiString::new("a"),
                offset: 0,
                length: -1,
                ..tidb_model::IndexColumn::default()
            },
        ]);
        let task = find_best_task(&prefix, &order_by_b, &mut ctx).expect("answers");
        assert!(task.invalid(), "a prefix column serves no order");

        // Go DataSource.handleCoveringColumn: the secondary index carries
        // the common primary key even when it is not a declared index part.
        let LogicalPlan::DataSource(mut common) = narrow else {
            unreachable!()
        };
        common.set_is_common_handle(true);
        common.common_handle_cols = vec![common.base.base.schema().unwrap().columns[0].clone()];
        common.common_handle_lens = vec![-1];
        assert!(index_path_is_single_scan(&common, &common.table_indices()[0], true));
        common.common_handle_lens = vec![1];
        assert!(!index_path_is_single_scan(
            &common,
            &common.table_indices()[0],
            true
        ));
    }

    #[test]
    fn a_prefix_index_matches_partial_order_and_carries_the_match_result() {
        use tidb_planner_core_operator_logicalop::DataSource;
        use tidb_datatype::{FieldType, FieldTypeCode};

        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let mut field_type = FieldType::new(FieldTypeCode::Varchar);
        field_type.set_flen(20);
        let column = Column::new(11, field_type);
        let mut base = BaseLogicalPlan::new(&allocator, DataSource::TYPE, 0);
        base.base.set_stats(Some(StatsInfo::new(100.0, [])));
        base.base
            .set_schema(Some(Schema::new(vec![column.clone()])));
        let index_0 = tidb_model::GoShared::new(tidb_model::IndexInfo {
                id: 3,
                name: tidb_ast::CiString::new("ia_prefix"),
                columns: vec![tidb_model::IndexColumn {
                    name: tidb_ast::CiString::new("a"),
                    offset: 0,
                    length: 4,
                    ..tidb_model::IndexColumn::default()
                }].into(),
                ..tidb_model::IndexInfo::default()
            });
        let mut source = DataSource {
            table_info: Some(tidb_model::GoShared::new(tidb_model::TableInfo { indices: tidb_model::GoSharedPointerSlice::from_handles((vec![index_0.clone()]).into_iter().map(Some).collect()), ..tidb_model::TableInfo::default() })),
            base,
            physical_table_id: 7,
            columns: vec![tidb_model::GoShared::new({
                    let info = tidb_model::ColumnInfo {
                        id: 1,
                        name: tidb_ast::CiString::new("a"),
                        state: tidb_model::SchemaState::PUBLIC,
                        ..tidb_model::ColumnInfo::default()
                    };
                    info
                })].into(),
            all_possible_access_paths: vec![tidb_planner_util::path::AccessPath::index_path(index_0.clone()).into()],
            ..DataSource::default()
        };
        source = derive_paths(source);
        let partial = PhysicalProperty {
            task_tp: TaskType::CopMultiRead,
            partial_order_info: Some(tidb_planner_property::PartialOrderInfo {
                sort_items: vec![SortItem::new(column.clone(), false)],
            }),
            ..PhysicalProperty::default()
        };
        let column_ids = tidb_planner_core_base::ColumnIdAllocator::new();
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0)
            .with_column_ids(&column_ids)
            .with_partial_ordered_index_for_topn(true);
        let task =
            find_best_task_4_logical_data_source_without_enforcer(&source, &partial, &mut ctx)
                .expect("partial-order index path plans");
        let task_kind = match &task {
            Task::Root(_) => "root",
            Task::Cop(_) => "cop",
            Task::Mpp(_) => "mpp",
        };
        let Task::Cop(cop) = task else {
            panic!("the partial-order child remains a cop task, got {task_kind}");
        };
        assert!(cop.keep_order);
        let result = cop
            .partial_order_match_result
            .expect("the prefix match is carried to attach2Task");
        assert!(result.matched);
        assert_eq!(result.prefix_col.expect("prefix column").unique_id, 11);
        assert_eq!(result.prefix_len, 4);
        assert!(matches!(
            cop.index_plan.as_ref(),
            Some(PhysicalPlan::IndexScan(scan)) if scan.keep_order && !scan.desc
        ));

        let full_length = tidb_model::GoShared::new(source.table_indices()[0].read().clone_like_go());
        full_length.read().columns.get(0).unwrap().write().length = 20;
        assert!(
            match_partial_order_property(
                &source,
                &full_length,
                partial.partial_order_info.as_ref().unwrap(),
            )
            .is_none(),
            "a declared prefix at the full field length is not truncated"
        );

        for (force_order, force_no_order, valid) in [(true, false, true), (false, true, false)] {
            source.all_possible_access_paths[0].force_keep_order = force_order;
            source.all_possible_access_paths[0].force_no_keep_order = force_no_order;
            let task =
                find_best_task_4_logical_data_source_without_enforcer(&source, &partial, &mut ctx)
                    .unwrap();
            assert_eq!(
                !task.invalid(),
                valid,
                "order hint: {force_order}, no-order hint: {force_no_order}"
            );
        }

        // Master marks matching forced paths during the partial-order search,
        // before ordinary TopN candidates are costed. NO_ORDER_INDEX and an
        // unmatched property must preserve ordinary forced-index behavior.
        source.all_possible_access_paths[0].force_keep_order = false;
        for (forced, no_order, matches) in [
            (true, false, true),
            (false, false, true),
            (true, true, true),
            (true, false, false),
        ] {
            source.all_possible_access_paths[0].forced = forced;
            source.all_possible_access_paths[0].force_no_keep_order = no_order;
            let mut partial = partial.clone();
            if !matches {
                partial.partial_order_info.as_mut().unwrap().sort_items[0]
                    .col
                    .unique_id = 99;
            }
            let mut ctx = DispatchContext::new(&allocator, &coster, 1.0)
                .with_column_ids(&column_ids)
                .with_partial_ordered_index_for_topn(true);
            let _ =
                find_best_task_4_logical_data_source_without_enforcer(&source, &partial, &mut ctx)
                    .unwrap();
            let ordinary = PhysicalProperty {
                task_tp: TaskType::CopMultiRead,
                ..PhysicalProperty::default()
            };
            let task =
                find_best_task_4_logical_data_source_without_enforcer(&source, &ordinary, &mut ctx)
                    .unwrap();
            assert_eq!(
                task.invalid(),
                !forced || (!no_order && matches),
                "forced={forced}, no-order={no_order}, matched={matches}"
            );
        }

        // Separate occurrences can share a Go plan ID and an index ID. A
        // mark on one occurrence must not affect an already-existing other.
        source.all_possible_access_paths[0].forced = true;
        source.all_possible_access_paths[0].force_no_keep_order = false;
        let other = source.clone();
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0)
            .with_column_ids(&column_ids)
            .with_partial_ordered_index_for_topn(true);
        let _ = find_best_task_4_logical_data_source_without_enforcer(&source, &partial, &mut ctx)
            .unwrap();
        let ordinary = PhysicalProperty {
            task_tp: TaskType::CopMultiRead,
            ..PhysicalProperty::default()
        };
        assert!(
            !find_best_task_4_logical_data_source_without_enforcer(&other, &ordinary, &mut ctx)
                .unwrap()
                .invalid()
        );

        // Skyline marks the path even when CopMultiRead conversion is later
        // refused because the common handle makes the index covering.
        let mut covering = source.clone();
        covering.set_is_common_handle(true);
        covering.set_common_handle_version(1);
        covering.common_handle_cols = covering.base.base.schema().unwrap().columns.clone();
        covering.common_handle_lens = vec![-1];
        let covering = derive_paths(covering);
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0)
            .with_column_ids(&column_ids)
            .with_partial_ordered_index_for_topn(true);
        assert!(
            find_best_task_4_logical_data_source_without_enforcer(&covering, &partial, &mut ctx)
                .unwrap()
                .invalid()
        );
        let single = PhysicalProperty {
            task_tp: TaskType::CopSingleRead,
            ..PhysicalProperty::default()
        };
        assert!(
            find_best_task_4_logical_data_source_without_enforcer(&covering, &single, &mut ctx)
                .unwrap()
                .invalid()
        );

        // Go returns an empty-range dual before matching order or marking
        // forced paths. An impossible predicate needs no index ordering.
        let filter_column = source.base.base.schema().unwrap().columns[0].clone();
        let mut equality = tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "eq",
            FieldType::new(FieldTypeCode::LongLong),
            vec![
                tidb_expr::expression::Expression::Column(filter_column.clone()),
                tidb_expr::expression::Expression::Constant(tidb_expr::constant::Constant::new(
                    tidb_datatype::Datum::Null,
                    FieldType::new(FieldTypeCode::Varchar),
                )),
            ],
        ).unwrap().into_scalar_function().unwrap();
        equality.collation.set_charset_and_collation(
            "utf8mb4",
            filter_column.ret_type.as_deref().unwrap().collation_name(),
        );
        source.pushed_down_conds =
            vec![tidb_expr::expression::Expression::ScalarFunction(equality.into())].into();
        let source = derive_paths(source);
        let mut unmatched = partial.clone();
        unmatched.partial_order_info.as_mut().unwrap().sort_items[0]
            .col
            .unique_id = 99;
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0)
            .with_column_ids(&column_ids)
            .with_partial_ordered_index_for_topn(true);
        let empty =
            find_best_task_4_logical_data_source_without_enforcer(&source, &unmatched, &mut ctx)
                .unwrap();
        assert!(matches!(empty.plan(), Some(PhysicalPlan::TableDual(dual)) if dual.row_count == 0));
    }

    #[test]
    fn a_constant_index_prefix_is_skipped_when_matching_order() {
        use tidb_planner_core_operator_logicalop::DataSource;
        use tidb_datatype::{Datum, FieldType, FieldTypeCode};
        use tidb_expr::column::Column;
        use tidb_expr::constant::Constant;
        use tidb_expr::expression::Expression;
        use tidb_expr::schema::Schema;

        let a = Column::new(11, FieldType::new(FieldTypeCode::LongLong));
        let b = Column::new(12, FieldType::new(FieldTypeCode::LongLong));
        let mut base = BaseLogicalPlan::with_id(1, "DataSource", 0);
        base.base.set_stats(Some(StatsInfo::new(100.0, [])));
        base.base.set_schema(Some(Schema::new(vec![a.clone(), b])));
        let mut source = DataSource {
            table_info: Some(tidb_model::GoShared::new(tidb_model::TableInfo { indices: tidb_model::GoSharedPointerSlice::from_handles((vec![tidb_model::GoShared::new(tidb_model::IndexInfo {
                columns: vec![
                    tidb_model::IndexColumn {
                        name: tidb_ast::CiString::new("a"),
                        offset: 0,
                        length: -1,
                        ..tidb_model::IndexColumn::default()
                    },
                    tidb_model::IndexColumn {
                        name: tidb_ast::CiString::new("b"),
                        offset: 1,
                        length: -1,
                        ..tidb_model::IndexColumn::default()
                    },
                ].into(),
                ..tidb_model::IndexInfo::default()
            })]).into_iter().map(Some).collect()), ..tidb_model::TableInfo::default() })),
            base,
            columns: vec![
                tidb_model::GoShared::new({
                        let info = tidb_model::ColumnInfo {
                            id: 1,
                            name: tidb_ast::CiString::new("a"),
                            state: tidb_model::SchemaState::PUBLIC,
                            ..tidb_model::ColumnInfo::default()
                        };
                        info
                    }),
                tidb_model::GoShared::new({
                        let info = tidb_model::ColumnInfo {
                            id: 2,
                            name: tidb_ast::CiString::new("b"),
                            state: tidb_model::SchemaState::PUBLIC,
                            ..tidb_model::ColumnInfo::default()
                        };
                        info
                    }),
            ].into(),
            pushed_down_conds: vec![tidb_expr::new_function_base(
                &tidb_exprctx::NoColumns,
                "eq",
                FieldType::new(FieldTypeCode::LongLong),
                vec![
                    Expression::Column(a),
                    Expression::Constant(Constant::new(
                        Datum::Int(1),
                        FieldType::new(FieldTypeCode::LongLong),
                    )),
                ],
            ).unwrap()].into(),
            ..DataSource::default()
        };
        // Go `path.ConstCols`: `a = 1` pins the path's first column.
        let mut path = tidb_planner_util::path::AccessPath::index_path(source.table_indices()[0].clone());
        path.const_cols = vec![true, false];
        path.idx_cols = source.index_range_columns(&source.table_indices()[0]);
        source.all_possible_access_paths = vec![path.into()];
        let order_by_b = PhysicalProperty::new(TaskType::Root, &tidb_planner_property::columns_with_unique_ids(&[12]), false, f64::MAX, false);

        assert!(match_property(&source, &source.all_possible_access_paths[0], &order_by_b).matched());
    }

    #[test]
    fn a_constant_common_handle_prefix_is_skipped_when_matching_order() {
        use tidb_planner_core_operator_logicalop::DataSource;
        use tidb_datatype::{Datum, FieldType, FieldTypeCode, UNSPECIFIED_LENGTH};
        use tidb_expr::column::Column;
        use tidb_expr::constant::Constant;
        use tidb_expr::expression::Expression;
        use tidb_expr::schema::Schema;

        let warehouse = Column::new(11, FieldType::new(FieldTypeCode::LongLong));
        let district = Column::new(12, FieldType::new(FieldTypeCode::LongLong));
        let mut base = BaseLogicalPlan::with_id(1, "DataSource", 0);
        base.base
            .set_schema(Some(Schema::new(vec![warehouse.clone(), district.clone()])));
        let mut source = DataSource {
            base,
            pushed_down_conds: vec![tidb_expr::new_function_base(
                &tidb_exprctx::NoColumns,
                "eq",
                FieldType::new(FieldTypeCode::LongLong),
                vec![
                    Expression::Column(warehouse.clone()),
                    Expression::Constant(Constant::new(
                        Datum::Int(1),
                        FieldType::new(FieldTypeCode::LongLong),
                    )),
                ],
            ).unwrap()].into(),
            common_handle_cols: vec![warehouse, district],
            common_handle_lens: vec![UNSPECIFIED_LENGTH; 2],
            ..DataSource::default()
        };
        // Go `path.ConstCols` of the common-handle table path: `warehouse =
        // 1` pins its first column.
        let mut path = tidb_planner_util::path::AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, true, None);
        path.const_cols = vec![true, false];
        path.idx_cols = source.common_handle_cols.iter().cloned().map(|column| (column, UNSPECIFIED_LENGTH)).collect();
        source.all_possible_access_paths = vec![path.into()];
        let order_by_district =
            PhysicalProperty::new(TaskType::Root, &tidb_planner_property::columns_with_unique_ids(&[12]), false, f64::MAX, false);

        assert!(match_property(&source, &source.all_possible_access_paths[0], &order_by_district).matched());
    }

    #[test]
    fn a_limit_pushes_its_partial_half_into_the_reader() {
        // The single-read push-down chain end to end
        // (`attach2Task4PhysicalLimit`, `task.go:619`): the Limit's cop
        // child property reaches the DataSource, which answers the raw COP
        // task; the attach pushes a partial limit — Count = Offset + Count,
        // offset removed — under the reader, and the ROOT limit above keeps
        // the offset. `derive_limit_stats`' recorded verdict ("awaiting
        // core/task.go") is hereby closed: its Go caller arrived.
        use tidb_planner_util::path::AccessPath;
        use tidb_planner_core_operator_logicalop::{DataSource, LogicalLimit};

        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let source = {
            let mut base = BaseLogicalPlan::new(&allocator, "DataSource", 0);
            base.base.set_stats(Some(StatsInfo::new(100.0, [])));
            base.base
                .set_schema(Some(tidb_expr::schema::Schema::default()));
            derived_source(DataSource {
                base,
                physical_table_id: 5,
                all_possible_access_paths: vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
                ..DataSource::default()
            })
        };
        let mut base = BaseLogicalPlan::new(&allocator, LogicalLimit::TYPE, 0);
        base.base.set_stats(Some(StatsInfo::new(7.0, [])));
        base.set_children(vec![source]);
        let limit = LogicalPlan::Limit(Box::new(LogicalLimit::new(base, 2, 5)));

        let task = find_best_task(&limit, &PhysicalProperty::default(), &mut ctx).expect("plans");
        let plan = task.plan().expect("a plan");
        let PhysicalPlan::Limit(root_limit) = plan else {
            panic!("the root Limit tops the plan, got {plan:?}");
        };
        assert_eq!((root_limit.offset, root_limit.count), (2, 5));
        let Some(PhysicalPlan::TableReader(reader)) = plan.children().first() else {
            panic!(
                "a TableReader under the root limit, got {:?}",
                plan.children()
            );
        };
        let Some(PhysicalPlan::Limit(pushed)) = reader.table_plan.as_ref() else {
            panic!("the pushed partial limit inside the reader");
        };
        assert_eq!(
            (pushed.offset, pushed.count),
            (0, 7),
            "offset removed, Count = Offset + Count"
        );
        assert!(
            (pushed.base.base.stats_info().expect("stats").row_count() - 7.0).abs() < f64::EPSILON,
            "DeriveLimitStats caps the pushed profile at the new count"
        );
        assert!(matches!(
            pushed.base.children().first(),
            Some(PhysicalPlan::TableScan(_))
        ));
    }

    #[test]
    fn a_topn_over_the_handle_plans_as_a_keep_order_limit_chain() {
        // TopN's LIMIT half end to end (`getPhysLimits`,
        // `physical_limit.go:198`): ORDER BY pk LIMIT plans the keep-order
        // scan through the child property's order, the pushed partial limit
        // inside the reader, and the root limit above — no Sort anywhere.
        use tidb_planner_util::path::AccessPath;
        use tidb_planner_core_operator_logicalop::{DataSource, LogicalTopN};
        use tidb_datatype::{FieldType, FieldTypeCode};
        use tidb_expression_aggregation::ByItems;
        use tidb_expr::column::Column;
        use tidb_expr::expression::Expression;

        let allocator = PlanIdAllocator::new();
        let coster = crate::find_best_task::coster::Ver2Coster::default();
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let source = {
            let mut base = BaseLogicalPlan::new(&allocator, "DataSource", 0);
            base.base.set_stats(Some(StatsInfo::new(100.0, [])));
            let handle = Column::new(9, FieldType::new(FieldTypeCode::LongLong));
            base.base.set_schema(Some(Schema { columns: vec![handle.clone()], ..Schema::default() }));
            derived_source(DataSource {
            table_info: Some(tidb_model::GoShared::new(tidb_model::TableInfo { pk_is_handle: true, ..tidb_model::TableInfo::default() })),
                base,
                physical_table_id: 5,
                handle_is_int: true,
                columns: vec![handle_column_info()].into(),
                handle_cols: vec![handle],
                all_possible_access_paths: vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
                ..DataSource::default()
            })
        };
        let mut base = BaseLogicalPlan::new(&allocator, LogicalTopN::TYPE, 0);
        base.base.set_stats(Some(StatsInfo::new(3.0, [])));
        base.set_children(vec![source]);
        let topn = LogicalPlan::TopN(Box::new(LogicalTopN {
            base,
            by_items: vec![ByItems::new(
                Expression::Column(Column::new(9, FieldType::new(FieldTypeCode::LongLong))),
                false,
            )],
            offset: 1,
            count: 2,
            ..LogicalTopN::default()
        }));

        let task = find_best_task(&topn, &PhysicalProperty::default(), &mut ctx).expect("plans");
        let plan = task.plan().expect("a plan");
        let PhysicalPlan::Limit(root_limit) = plan else {
            panic!("the root Limit tops the plan, got {plan:?}");
        };
        assert_eq!((root_limit.offset, root_limit.count), (1, 2));
        let Some(PhysicalPlan::TableReader(reader)) = plan.children().first() else {
            panic!("a TableReader, got {:?}", plan.children());
        };
        let Some(PhysicalPlan::Limit(pushed)) = reader.table_plan.as_ref() else {
            panic!("the pushed partial limit inside the reader");
        };
        assert_eq!((pushed.offset, pushed.count), (0, 3));
        let Some(PhysicalPlan::TableScan(scan)) = pushed.base.children().first() else {
            panic!("the scan under the pushed limit");
        };
        assert!(scan.keep_order, "the child property's order rode down");
    }

    #[test]
    fn a_topn_pushes_its_partial_half_and_wins_over_the_limit_slice() {
        // Batches 33-34 end to end: ORDER BY a non-handle column LIMIT n
        // cannot ride keep-order (the LIMIT slice dies at the child), so
        // the TOPN slice wins — the pushed partial TopN sits inside the
        // reader (`getPushedDownTopN`'s simple half: Count = Offset +
        // Count, offset removed, DeriveLimitStats) and the root TopN keeps
        // the offset. Go's exact plan for this query shape.
        use tidb_planner_util::path::AccessPath;
        use tidb_planner_core_operator_logicalop::{DataSource, LogicalTopN};
        use tidb_datatype::{FieldType, FieldTypeCode};
        use tidb_expression_aggregation::ByItems;
        use tidb_expr::column::Column;
        use tidb_expr::expression::Expression;

        let allocator = PlanIdAllocator::new();
        let coster = crate::find_best_task::coster::Ver2Coster::default();
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let source = {
            let mut base = BaseLogicalPlan::new(&allocator, "DataSource", 0);
            base.base.set_stats(Some(StatsInfo::new(100.0, [])));
            base.base
                .set_schema(Some(tidb_expr::schema::Schema::default()));
            derived_source(DataSource {
                base,
                physical_table_id: 5,
                all_possible_access_paths: vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
                ..DataSource::default()
            })
        };
        let mut base = BaseLogicalPlan::new(&allocator, LogicalTopN::TYPE, 0);
        base.base.set_stats(Some(StatsInfo::new(4.0, [])));
        base.set_children(vec![source]);
        let topn = LogicalPlan::TopN(Box::new(LogicalTopN {
            base,
            by_items: vec![ByItems::new(
                Expression::Column(Column::new(77, FieldType::new(FieldTypeCode::LongLong))),
                true,
            )],
            offset: 1,
            count: 3,
            ..LogicalTopN::default()
        }));

        let task = find_best_task(&topn, &PhysicalProperty::default(), &mut ctx).expect("plans");
        let plan = task.plan().expect("a plan");
        let PhysicalPlan::TopN(root_topn) = plan else {
            panic!("the root TopN tops the plan, got {plan:?}");
        };
        assert_eq!((root_topn.offset, root_topn.count), (1, 3));
        let Some(PhysicalPlan::TableReader(reader)) = plan.children().first() else {
            panic!("a TableReader, got {:?}", plan.children());
        };
        let Some(PhysicalPlan::TopN(pushed)) = reader.table_plan.as_ref() else {
            panic!("the pushed partial TopN inside the reader");
        };
        assert_eq!((pushed.offset, pushed.count), (0, 4));
        assert!(
            (pushed.base.base.stats_info().expect("stats").row_count() - 4.0).abs() < f64::EPSILON,
            "DeriveLimitStats caps the pushed profile"
        );
    }

    #[test]
    fn an_aggregate_plans_above_the_reader() {
        // GROUP BY over a table, end to end: the cop arm of
        // `attach2Task4PhysicalHashAgg` now SPLITS — the partial half rides
        // inside the TableReader next to the scan, and the final half
        // merges above it.
        use tidb_planner_util::path::AccessPath;
        use tidb_planner_core_operator_logicalop::{DataSource, LogicalAggregation};

        let allocator = PlanIdAllocator::new();
        let coster = crate::find_best_task::coster::Ver2Coster::default();
        let column_ids = tidb_planner_core_base::ColumnIdAllocator::new();
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0).with_column_ids(&column_ids);
        let source = {
            let mut base = BaseLogicalPlan::new(&allocator, "DataSource", 0);
            base.base.set_stats(Some(StatsInfo::new(100.0, [])));
            base.base
                .set_schema(Some(tidb_expr::schema::Schema::default()));
            derived_source(DataSource {
                base,
                physical_table_id: 5,
                all_possible_access_paths: vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
                ..DataSource::default()
            })
        };
        let mut base = BaseLogicalPlan::new(&allocator, "HashAgg", 0);
        base.base.set_stats(Some(StatsInfo::new(10.0, [])));
        base.set_children(vec![source]);
        let agg = LogicalPlan::Aggregation(Box::new(LogicalAggregation {
            base,
            ..LogicalAggregation::default()
        }));

        let task = find_best_task(&agg, &PhysicalProperty::default(), &mut ctx).expect("plans");
        let plan = task.plan().expect("a plan");
        assert!(matches!(plan, PhysicalPlan::HashAgg(_)), "got {plan:?}");
        let Some(PhysicalPlan::TableReader(reader)) = plan.children().first() else {
            panic!("a TableReader, got {:?}", plan.children());
        };
        let Some(PhysicalPlan::HashAgg(_)) = reader.table_plan.as_ref() else {
            panic!("the partial aggregate rides inside the reader");
        };

        // A required order enumerates nothing (getHashAggs' first gate);
        // with CanAddEnforcer the enforcer branch sorts ABOVE the agg.
        let prop = PhysicalProperty {
            sort_items: vec![tidb_planner_property::SortItem::from_unique_id(1, false)],
            can_add_enforcer: true,
            ..PhysicalProperty::default()
        };
        let task = find_best_task(&agg, &prop, &mut ctx).expect("plans");
        let plan = task.plan().expect("a plan");
        assert!(matches!(plan, PhysicalPlan::Sort(_)), "got {plan:?}");
        assert!(matches!(
            plan.children().first(),
            Some(PhysicalPlan::HashAgg(_))
        ));

        // Go findBestTask retries without the order when the hint cannot
        // satisfy it, even if the parent did not permit an enforcer.
        let prop = PhysicalProperty {
            can_add_enforcer: false,
            ..prop
        };
        assert!(find_best_task(&agg, &prop, &mut ctx).unwrap().invalid());
        let LogicalPlan::Aggregation(mut hinted) = agg.clone() else {
            unreachable!();
        };
        hinted.prefer_agg_type = tidb_hint::PREFER_HASH_AGG;
        let hinted = LogicalPlan::Aggregation(hinted);
        let task = find_best_task(&hinted, &prop, &mut ctx).expect("hinted plans");
        let plan = task.plan().expect("HASH_AGG requires a sorted hash plan");
        assert!(matches!(plan, PhysicalPlan::Sort(_)), "got {plan:?}");
        assert!(matches!(
            plan.children().first(),
            Some(PhysicalPlan::HashAgg(_))
        ));
    }

    #[test]
    fn a_global_aggregate_costs_stream_and_hash_over_the_same_child() {
        use tidb_planner_util::path::AccessPath;
        use tidb_planner_core_operator_logicalop::{DataSource, LogicalAggregation};
        use tidb_planner_core_base::PossiblePropertiesInfo;

        let allocator = PlanIdAllocator::new();
        let coster = crate::find_best_task::coster::Ver2Coster::default();
        let column_ids = tidb_planner_core_base::ColumnIdAllocator::new();
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0).with_column_ids(&column_ids);
        let source = {
            let mut base = BaseLogicalPlan::new(&allocator, "DataSource", 0);
            base.base.set_stats(Some(StatsInfo::new(250.0, [])));
            base.base
                .set_schema(Some(tidb_expr::schema::Schema::default()));
            derived_source(DataSource {
                base,
                physical_table_id: 5,
                all_possible_access_paths: vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
                ..DataSource::default()
            })
        };
        let mut base = BaseLogicalPlan::new(&allocator, "Aggregation", 0);
        base.base.set_stats(Some(StatsInfo::new(1.0, [])));
        base.set_children(vec![source]);
        let agg = LogicalPlan::Aggregation(Box::new(LogicalAggregation {
            base,
            input_count: 250.0,
            possible_properties: PossiblePropertiesInfo {
                orders: vec![Vec::new()],
                has_tiflash: false,
            },
            ..LogicalAggregation::default()
        }));

        let task = find_best_task(&agg, &PhysicalProperty::default(), &mut ctx).expect("plans");
        let plan = task.plan().expect("a plan");
        assert!(
            matches!(plan, PhysicalPlan::StreamAgg(_)),
            "Go's global StreamAgg avoids HashAgg's fixed start cost: {plan:?}"
        );
        let Some(PhysicalPlan::TableReader(reader)) = plan.children().first() else {
            panic!(
                "a TableReader under the global aggregate: {:?}",
                plan.children()
            );
        };
        assert!(
            matches!(
                reader.table_plan.as_ref(),
                Some(PhysicalPlan::StreamAgg(_))
            ),
            "the partial stage keeps the same family"
        );
    }

    #[test]
    fn a_non_root_requirement_is_the_invalid_task() {
        // Go's early answer: "Currently all plan cannot totally push down
        // to TiKV."
        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let selection = {
            let mut base = BaseLogicalPlan::new(&allocator, LogicalSelection::TYPE, 0);
            base.set_children(vec![dual(&allocator, 1.0)]);
            LogicalPlan::Selection(Box::new(LogicalSelection::new(base, Vec::new())))
        };
        let prop = PhysicalProperty {
            task_tp: tidb_planner_property::task_type::TaskType::CopSingleRead,
            ..PhysicalProperty::default()
        };
        let task = find_best_task(&selection, &prop, &mut ctx).expect("answers");
        assert!(task.invalid());
    }

    #[test]
    fn the_task_map_memoizes_per_plan_and_property() {
        // Go's taskMap lookup: the second ask answers from the map. Pinned
        // by planning twice and checking the map holds the selection. Its
        // `TableDual` child is not stored: Go's own `findBestTask4LogicalTableDual`
        // never calls `StoreTask`.
        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let selection = {
            let mut base = BaseLogicalPlan::new(&allocator, LogicalSelection::TYPE, 0);
            base.base.set_stats(Some(StatsInfo::new(10.0, [])));
            base.set_children(vec![dual(&allocator, 1.0)]);
            LogicalPlan::Selection(Box::new(LogicalSelection::new(base, Vec::new())))
        };
        let first =
            find_best_task(&selection, &PhysicalProperty::default(), &mut ctx).expect("plans");
        let entries = ctx.task_map.len();
        assert_eq!(entries, 1, "only the selection is stored, not its table dual");
        let second = find_best_task(&selection, &PhysicalProperty::default(), &mut ctx)
            .expect("answers from the map");
        assert_eq!(ctx.task_map.len(), entries, "no new entries on a hit");
        assert_eq!(
            format!("{:?}", first.plan().map(super::PhysicalPlan::tp)),
            format!("{:?}", second.plan().map(super::PhysicalPlan::tp)),
        );
    }

    #[test]
    fn the_task_map_distinguishes_nodes_that_share_a_go_plan_id() {
        // Go's static partition processor shallow-copies a DataSource and
        // deliberately retains its numeric plan ID. Go's task map belongs to
        // each plan object, so equal IDs must not alias one Rust memo entry.
        let allocator = PlanIdAllocator::new();
        let coster = CountCoster;
        let mut ctx = DispatchContext::new(&allocator, &coster, 1.0);
        let make_dual = |rows: usize| {
            let mut base = BaseLogicalPlan::with_id(77, LogicalTableDual::TYPE, 0);
            base.base.set_stats(Some(StatsInfo::new(rows as f64, [])));
            LogicalPlan::TableDual(Box::new(LogicalTableDual::new(base, rows)))
        };
        let first = make_dual(1);
        let second = make_dual(3);

        let first_task = find_best_task(&first, &PhysicalProperty::default(), &mut ctx)
            .expect("the first node plans");
        let second_task = find_best_task(&second, &PhysicalProperty::default(), &mut ctx)
            .expect("the second node plans independently");
        assert!(matches!(
            first_task.plan(),
            Some(PhysicalPlan::TableDual(dual)) if dual.row_count == 1
        ));
        assert!(matches!(
            second_task.plan(),
            Some(PhysicalPlan::TableDual(dual)) if dual.row_count == 3
        ));
    }

    /// Go `admitIndexJoinInnerChildPattern` (`exhaust_physical_plans.go:645`),
    /// branch by branch: `DataSource` (barring a TiFlash-preferred read),
    /// Selection/Projection/an inner Join/a matching Aggregation gated on
    /// `multi_pattern`, `UnionScan` unconditionally, everything else (the
    /// `Sort` used here stands in for the whole "Optimization Fence" set --
    /// Sort, Limit, TopN, Window, a non-inner Join) always refused.
    #[test]
    fn admits_index_join_inner_child_pattern_matches_go() {
        use tidb_planner_core_base::LogicalJoinType;
        use tidb_planner_core_operator_logicalop::{
            DataSource, LogicalAggregation, LogicalJoin, LogicalSort, LogicalUnionScan,
            data_source::PREFER_TIFLASH,
        };
        use tidb_datatype::{FieldType, FieldTypeCode};
        use tidb_expr::column::Column;
        use tidb_expr::expression::Expression;
        use tidb_expr::schema::Schema;

        let allocator = PlanIdAllocator::new();
        let col = |id: i64| Column::new(id, FieldType::new(FieldTypeCode::LongLong));
        let runtime_prop = |inner_keys: Vec<Column>| {
            tidb_planner_property::IndexJoinRuntimeProp::new(
                Vec::new(),
                Vec::new(),
                inner_keys,
                1.0,
                false,
            )
        };

        // DataSource: admitted regardless of `multi_pattern`, refused only
        // when it prefers a TiFlash read.
        let mut ds_base = BaseLogicalPlan::new(&allocator, "DataSource", 0);
        ds_base.base.set_schema(Some(Schema::new(vec![col(1)])));
        let plain_ds = LogicalPlan::DataSource(Box::new(DataSource {
            base: ds_base.clone(),
            ..Default::default()
        }));
        let prop = runtime_prop(vec![col(1)]);
        assert!(admits_index_join_inner_child_pattern(
            &plain_ds, &prop, false
        ));
        assert!(admits_index_join_inner_child_pattern(
            &plain_ds, &prop, true
        ));
        let tiflash_ds = LogicalPlan::DataSource(Box::new(DataSource {
            base: ds_base,
            prefer_store_type: PREFER_TIFLASH,
            ..Default::default()
        }));
        assert!(!admits_index_join_inner_child_pattern(
            &tiflash_ds,
            &prop,
            false
        ));

        // Selection / Projection: gated on `multi_pattern` alone.
        let mut sel_base = BaseLogicalPlan::new(&allocator, LogicalSelection::TYPE, 0);
        sel_base.set_children(vec![plain_ds.clone()]);
        let selection = LogicalPlan::Selection(Box::new(LogicalSelection::new(sel_base, Vec::new())));
        assert!(!admits_index_join_inner_child_pattern(
            &selection, &prop, false
        ));
        assert!(admits_index_join_inner_child_pattern(
            &selection, &prop, true
        ));

        // Join: gated on BOTH `multi_pattern` and `JoinType == Inner`.
        let mut inner_join_base = BaseLogicalPlan::new(&allocator, LogicalJoin::TYPE, 0);
        inner_join_base.set_children(vec![plain_ds.clone(), plain_ds.clone()]);
        let inner_join =
            LogicalPlan::Join(Box::new(LogicalJoin::new(inner_join_base, LogicalJoinType::Inner)));
        assert!(!admits_index_join_inner_child_pattern(
            &inner_join,
            &prop,
            false
        ));
        assert!(admits_index_join_inner_child_pattern(
            &inner_join,
            &prop,
            true
        ));

        let mut outer_join_base = BaseLogicalPlan::new(&allocator, LogicalJoin::TYPE, 0);
        outer_join_base.set_children(vec![plain_ds.clone(), plain_ds.clone()]);
        let outer_join = LogicalPlan::Join(Box::new(LogicalJoin::new(
            outer_join_base,
            LogicalJoinType::LeftOuter,
        )));
        assert!(
            !admits_index_join_inner_child_pattern(&outer_join, &prop, true),
            "a non-inner join is refused even with multi_pattern on -- Go's \
             own comment names join as an Optimization Fence"
        );

        // Aggregation: gated on `multi_pattern`, AND every inner join key
        // that reaches the DataSource must be a bare GROUP BY column.
        let mut agg_base = BaseLogicalPlan::new(&allocator, LogicalAggregation::TYPE, 0);
        agg_base.set_children(vec![plain_ds.clone()]);
        let matching_agg = LogicalPlan::Aggregation(Box::new(LogicalAggregation::new(
            agg_base,
            Vec::new(),
            vec![Expression::Column(col(1))],
        )));
        assert!(!admits_index_join_inner_child_pattern(
            &matching_agg,
            &prop,
            false
        ));
        assert!(admits_index_join_inner_child_pattern(
            &matching_agg,
            &prop,
            true
        ));

        let mut mismatched_agg_base = BaseLogicalPlan::new(&allocator, LogicalAggregation::TYPE, 0);
        mismatched_agg_base.set_children(vec![plain_ds.clone()]);
        let mismatched_agg = LogicalPlan::Aggregation(Box::new(LogicalAggregation::new(
            mismatched_agg_base,
            Vec::new(),
            vec![Expression::Column(col(2))],
        )));
        assert!(
            !admits_index_join_inner_child_pattern(&mismatched_agg, &prop, true),
            "the inner join key is not a GROUP BY column, so grouping may \
             split rows the probe expects intact -- Go `checkIndexJoinInnerTaskWithAgg`"
        );

        // Go #71767: a column nested in GROUP BY is not a grouping key.
        let mut expression_agg = matching_agg.clone();
        if let LogicalPlan::Aggregation(agg) = &mut expression_agg {
            agg.group_by_items = vec![Expression::ScalarFunction(
                tidb_expr::new_function_base(
                    &tidb_exprctx::NoColumns,
                    "mod",
                    FieldType::new(FieldTypeCode::LongLong),
                    vec![Expression::Column(col(1)), Expression::Column(col(2))],
                ).unwrap().into_scalar_function().unwrap().into(),
            )].into();
        }
        assert!(
            !admits_index_join_inner_child_pattern(&expression_agg, &prop, true),
            "GROUP BY expressions must not split one group into per-key probes"
        );

        // UnionScan: unconditionally admitted.
        let mut union_scan_base = BaseLogicalPlan::new(&allocator, LogicalUnionScan::TYPE, 0);
        union_scan_base.set_children(vec![plain_ds.clone()]);
        let union_scan = LogicalPlan::UnionScan(Box::new(LogicalUnionScan::new(union_scan_base, Vec::new())));
        assert!(admits_index_join_inner_child_pattern(
            &union_scan,
            &prop,
            false
        ));

        // Everything else -- Sort stands in for the whole Optimization Fence
        // set (Sort, Limit, TopN, Window, a non-inner Join) -- is refused
        // even with multi_pattern on.
        let mut sort_base = BaseLogicalPlan::new(&allocator, "Sort", 0);
        sort_base.set_children(vec![plain_ds]);
        let sort = LogicalPlan::Sort(Box::new(LogicalSort {
            base: sort_base,
            by_items: Vec::new(),
        }));
        assert!(!admits_index_join_inner_child_pattern(&sort, &prop, true));
    }
}

/// Go `physicalop.CalcChildExpectedCnt` (`physical_utils.go`): what a join
/// or apply asks of its outer child when the parent wants fewer rows than
/// the operator estimates. Unbounded unless `prop.expected_cnt` is below the
/// operator's own estimate (or, under an ordering requirement with
/// `tidb_opt_ordering_index_selectivity_ratio` set, below the child's), then
/// the child's rows scaled in the same proportion plus the ordered rows that
/// must be read before the first match.
fn calc_child_expected_cnt(
    expected_cnt: f64,
    apply_ordering_penalty: bool,
    child_rows: f64,
    estimated_rows: f64,
    ordering_ratio: f64,
) -> f64 {
    // Go master 8a7de761279: the ordering penalty (`rowsToMeetFirst`) is the
    // caller's choice, not only an ordered parent's.
    let ordered = apply_ordering_penalty;
    if ordered {
        crate::plan_cost_ver2::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_ORDERING_IDX_SEL_RATIO);
    }
    let ratio = if ordered { ordering_ratio } else { 0.0 };
    if expected_cnt < estimated_rows
        || (ordered
            && ratio > 0.0
            && child_rows > estimated_rows
            && expected_cnt < child_rows
            && estimated_rows > 0.0)
    {
        let rows_to_meet_first = if ordered && ratio > 0.0 {
            ((child_rows - estimated_rows) * ratio).max(0.0)
        } else {
            0.0
        };
        return child_rows * (expected_cnt / estimated_rows) + rows_to_meet_first;
    }
    f64::MAX
}
