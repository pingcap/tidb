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
use tidb_planner_core_operator_logicalop::data_source::{index_covers_condition, index_path_is_single_scan};
use hashbrown::{HashMap, HashSet};

use tidb_planner_core_operator_physicalop::enforce::enforce_property_in;
use tidb_planner_core_operator_logicalop::LogicalPlan;
use tidb_planner_core_operator_physicalop::{self, PhysicalPlan};
use tidb_planner_property::PhysicalProperty;
use tidb_planner_core_base::{PlanError, PlanIdAllocator};
use tidb_planner_core_operator_physicalop::task::Task;
use tidb_planner_property::task_type::TaskType;
use tidb_planner_cardinality::derive_stats::StatsInfoScale;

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
    pub(super) forced_partial_order_paths: HashSet<(usize, i64)>,
    /// Aggregations whose conflicting hints were already reset: Go clears
    /// `PreferAggType` on the first exhaust, so it warns once.
    hint_reset_aggregations: std::cell::RefCell<HashSet<i32>>,
    /// Go `SessionVars.AllocPlanColumnID`: the column-id allocator the
    /// aggregate partial/final split draws fresh columns from. `None` keeps
    /// pre-split searches working; a search that can push aggregates sets it
    /// through [`DispatchContext::with_column_ids`].
    pub column_ids: Option<&'a tidb_planner_core_base::ColumnIdAllocator>,
}

impl<'a> DispatchContext<'a> {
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
            hint_reset_aggregations: std::cell::RefCell::new(HashSet::new()),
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
    fn pushed_filter_stats(
        &self,
        source: &tidb_planner_core_operator_logicalop::DataSource,
        input: Option<&tidb_planner_property::stats_info::StatsInfo>,
        filters: &[tidb_expr::expression::Expression],
    ) -> Option<tidb_planner_property::stats_info::StatsInfo> {
        let record_used_item =
            |item_id, is_index| source.record_used_item(self.used_stats_recorder, item_id, is_index);
        let selectivity = source
            .table_stats
            .as_ref()
            .and_then(|stats| {
                crate::stats::analyzed_filter_selectivity_in(
                    stats,
                    filters,
                    &self.access_path_derivation_context(),
                    None,
                    Some(&record_used_item),
                )
            })
            .unwrap_or(self.selectivity_factor);
        input.map(|stats| stats.scale(selectivity, self.skew_ratio))
    }

    /// Retain the same statement settings for ordinary and merge task conversion.
    pub(crate) fn task_stats_context(
        &self,
        source: &tidb_planner_core_operator_logicalop::DataSource,
        root_filters: &[tidb_expr::expression::Expression],
    ) -> tidb_planner_core_operator_physicalop::task::TaskStatsContext {
        tidb_planner_core_operator_physicalop::task::TaskStatsContext {
            root_filter_stats: if root_filters.is_empty() {
                None
            } else {
                source.table_stats.clone().map(std::sync::Arc::new)
            },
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

    pub(crate) fn detach_index_range(
        &self,
        conditions: &[tidb_expr::expression::Expression],
        columns: &[tidb_expr::column::Column],
        lengths: &[i64],
    ) -> Result<tidb_ranger::detacher::DetachRangeResult, tidb_ranger::points::PointBuilderError>
    {
        self.access_path_derivation_context()
            .detach_index_range(conditions, columns, lengths)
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
                        "MPP mode may be blocked because operator `UnionScan` is not supported now.",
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
                        "MPP mode may be blocked because operator `MaxOneRow` is not supported now.",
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
                if ctx
                    .hint_reset_aggregations
                    .borrow_mut()
                    .insert(op.base.base.id())
                {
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
                &tidb_planner_core_operator_physicalop::enforce::push_down_reporter(ctx.mpp_warning_sink),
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
            let mut prefer_join_type = op.prefer_join_type;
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
                base.base.set_stats(
                    op.base
                        .base
                        .stats_info()
                        .map(|stats| stats.scale_by_expect_cnt(prop.expected_cnt, ctx.skew_ratio))
                        .or_else(|| op.base.base.stats_info().cloned()),
                );
                base.base.set_schema_shared(op.base.base.schema_shared().cloned());
                base.set_children_req_props(child_props.into_iter().map(Some).collect());
                let physical = match strategy {
                    JoinStrategy::Hash(shape) => {
                        PhysicalPlan::HashJoin(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalHashJoin {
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
                            && logical_join_hint_applies(plan, candidate)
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
                        "MPP mode may be blocked because operator `Apply` is not supported now.",
                    );
                }
                return Ok((Vec::new(), true));
            }

            let outer_stats = plan.children().first().and_then(LogicalPlan::stats_info);
            let outer_rows = outer_stats.map_or(0.0, tidb_planner_property::stats_info::StatsInfo::row_count);
            let stats = op.base().base.stats_info().cloned();
            let apply_rows = stats
                .as_ref()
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
            base.base.set_stats(
                stats.map(|stats| stats.scale_by_expect_cnt(prop.expected_cnt, ctx.skew_ratio)),
            );
            base.base.set_schema_shared(op.base().base.schema_shared().cloned());
            base.set_children_req_props(vec![Some(outer_prop), Some(inner_prop)]);
            let apply = tidb_planner_core_operator_physicalop::PhysicalApply {
                hash_join: tidb_planner_core_operator_physicalop::PhysicalHashJoin {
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
            .as_deref()
            .is_some_and(|child| reader_cost_side_effects_pending(child, enable_paging)),
        PhysicalPlan::IndexReader(reader) => reader
            .index_plan
            .as_deref()
            .is_some_and(|child| reader_cost_side_effects_pending(child, enable_paging)),
        PhysicalPlan::IndexLookUpReader(reader) => {
            reader.paging
                != (enable_paging && reader.expected_cnt > 0 && reader.expected_cnt <= tidb_paging::THRESHOLD)
                || reader
                    .index_plan
                    .as_deref()
                    .is_some_and(|child| reader_cost_side_effects_pending(child, enable_paging))
                || reader
                    .table_plan
                    .as_deref()
                    .is_some_and(|child| reader_cost_side_effects_pending(child, enable_paging))
        }
        PhysicalPlan::IndexMergeReader(reader) => {
            reader
                .partial_plans_raw
                .iter()
                .any(|child| reader_cost_side_effects_pending(child, enable_paging))
                || reader
                    .table_plan
                    .as_deref()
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
            if let Some(child) = reader.table_plan.as_deref_mut() {
                apply_reader_cost_side_effects(child, enable_paging);
            }
        }
        PhysicalPlan::IndexReader(reader) => {
            if let Some(child) = reader.index_plan.as_deref_mut() {
                apply_reader_cost_side_effects(child, enable_paging);
            }
        }
        PhysicalPlan::IndexLookUpReader(reader) => {
            reader.paging = enable_paging
                && reader.expected_cnt > 0
                && reader.expected_cnt <= tidb_paging::THRESHOLD;
            if let Some(child) = reader.index_plan.as_deref_mut() {
                apply_reader_cost_side_effects(child, enable_paging);
            }
            if let Some(child) = reader.table_plan.as_deref_mut() {
                apply_reader_cost_side_effects(child, enable_paging);
            }
        }
        PhysicalPlan::IndexMergeReader(reader) => {
            for child in &mut reader.partial_plans_raw {
                apply_reader_cost_side_effects(child, enable_paging);
            }
            if let Some(child) = reader.table_plan.as_deref_mut() {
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
                sink.raise_mpp_warning(&format!(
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
    let (mut plans_fits_prop, hint_works_with_prop) = exhaust_physical_plans(plan, &new_prop, ctx)?;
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
fn try_to_get_dual_task(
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
fn empty_range_dual_task(ds: &tidb_planner_core_operator_logicalop::DataSource, ctx: &DispatchContext<'_>) -> Task {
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
fn sort_items_to_by_items(items: &[tidb_planner_property::SortItem]) -> Vec<tidb_expression_aggregation::ByItems> {
    items
        .iter()
        .map(|item| tidb_expression_aggregation::ByItems {
            expr: tidb_expr::expression::Expression::Column(item.col.clone()),
            desc: item.desc,
        })
        .collect()
}

/// Go `matchProperty`'s verdict for one access path: whether it delivers the
/// required order, and the index columns whose per-range constants force the
/// reader to merge-sort the range groups (`AccessPath.GroupByColIdxs`) and
/// those groups (`AccessPath.GroupedRanges`).
pub(super) struct OrderMatch {
    pub result: tidb_planner_property::PhysicalPropMatchResult,
    pub group_by_col_idxs: Vec<usize>,
    pub grouped_ranges: Vec<tidb_ranger::types::Ranges>,
    /// Go `matchProperty`'s second answer (dbbbaf900ca): the index columns
    /// satisfying the sort items, in sort-item order; empty for a failed
    /// match and for the integer-handle path.
    pub matched_cols: Vec<tidb_expr::column::Column>,
}

impl OrderMatch {
    pub(super) const NOT_MATCHED: Self = Self {
        result: tidb_planner_property::PhysicalPropMatchResult::NotMatched,
        group_by_col_idxs: Vec::new(),
        grouped_ranges: Vec::new(),
        matched_cols: Vec::new(),
    };

    pub(super) fn matched(&self) -> bool {
        self.result.matched()
    }

    /// Go `convertToBatchPointGet`: "we don't try to satisfy the sort
    /// property with an extra merge sort", which more than one point needs.
    fn allows_point_get(&self, points: usize) -> bool {
        points == 1
            || self.result != tidb_planner_property::PhysicalPropMatchResult::MatchedNeedMergeSort
    }
}

/// Go `BatchPointGetPlan.PrunePartitionsAndValues` under `SinglePartition`: a
/// batch over one partition reads only the keys that route to it. The
/// partition may hold rows of other keys (EXCHANGE PARTITION WITHOUT
/// VALIDATION), which are not its to return. `offsets` names the key's columns.
fn ranges_of_single_partition(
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

/// Go `matchProperty`'s sort-item walk over `idxCols` (Cases 1-4) and the
/// `GroupRangesByCols` group cap. `columns` carries each column with its
/// prefix length, `fixed` the columns an equality condition pins (Go
/// `ConstCols`).
fn match_sort_items(
    columns: &[(tidb_expr::column::Column, i64)],
    const_cols: &[bool],
    prop: &PhysicalProperty,
    ranges: Option<&tidb_ranger::types::Ranges>,
) -> OrderMatch {
    if columns.len() < prop.sort_items.len() {
        return OrderMatch::NOT_MATCHED;
    }
    let mut matched_cols = Vec::with_capacity(prop.sort_items.len());
    let mut group_by_col_idxs = Vec::new();
    let mut col_idx = 0;
    for item in &prop.sort_items {
        let mut found = false;
        while let Some((column, length)) = columns.get(col_idx) {
            // Case 1: the index column satisfies this sort item.
            if *length == tidb_datatype::UNSPECIFIED_LENGTH && sort_item_matches_index_column(&item.col, column) {
                found = true;
                matched_cols.push(column.clone());
                col_idx += 1;
                break;
            }
            // Case 2: the accessed range on this index column is a single
            // constant value (Go `path.ConstCols[colIdx]`); skip it.
            if const_cols.get(col_idx).copied().unwrap_or(false) {
                col_idx += 1;
                continue;
            }
            // Case 3: a constant in each range respectively; skip the column
            // but record it, because the ranges must be read as groups and
            // merge-sorted.
            let all_ranges_point = ranges.is_some_and(|ranges| ranges.iter().all(|range| {
                range.low_val.len() > col_idx
                    && range.high_val.len() > col_idx
                    && range.low_val[col_idx]
                        .compare(&range.high_val[col_idx], range.collators[col_idx])
                        .is_ok_and(|order| order == std::cmp::Ordering::Equal)
            }));
            if all_ranges_point {
                group_by_col_idxs.push(col_idx);
                col_idx += 1;
                continue;
            }
            // Case 4: this path cannot satisfy the sort item.
            return OrderMatch::NOT_MATCHED;
        }
        if !found {
            return OrderMatch::NOT_MATCHED;
        }
    }
    if group_by_col_idxs.is_empty() {
        return OrderMatch {
            result: tidb_planner_property::PhysicalPropMatchResult::Matched,
            group_by_col_idxs: Vec::new(),
            grouped_ranges: Vec::new(),
            matched_cols,
        };
    }
    // A skip scan reads the prefix in order; it cannot merge-sort range groups.
    if prop.skip_scan_info.is_some() {
        return OrderMatch::NOT_MATCHED;
    }
    match property_range_groups(ranges.map_or(&[][..], |ranges| &ranges[..]), &group_by_col_idxs) {
        None => OrderMatch::NOT_MATCHED,
        Some(groups) if groups.is_empty() => OrderMatch {
            result: tidb_planner_property::PhysicalPropMatchResult::Matched,
            group_by_col_idxs: Vec::new(),
            grouped_ranges: Vec::new(),
            matched_cols,
        },
        Some(grouped_ranges) => OrderMatch {
            result: tidb_planner_property::PhysicalPropMatchResult::MatchedNeedMergeSort,
            group_by_col_idxs,
            grouped_ranges,
            matched_cols,
        },
    }
}

/// Go `matchProperty`'s Case 1 test (dbbbaf900ca): the index column is the
/// sort column, or -- `EqualByExprAndID`, since several expression indexes
/// repeating one expression each own a hidden generated column and the sort
/// item was substituted with only one of them -- a generated column of the
/// same expression with the same nullability (INSERT IGNORE can coerce NULL
/// to a zero value in a NOT NULL generated column, so equal expressions
/// alone do not guarantee equal ordering).
pub(super) fn sort_item_matches_index_column(
    sort_col: &tidb_expr::column::Column,
    index_col: &tidb_expr::column::Column,
) -> bool {
    let not_null = |column: &tidb_expr::column::Column| {
        column
            .ret_type
            .as_deref()
            .is_some_and(|field_type| field_type.has_flag(tidb_datatype::FieldTypeFlags::NOT_NULL))
    };
    sort_col.unique_id == index_col.unique_id
        || (not_null(sort_col) == not_null(index_col) && sort_col.equal_by_expr_and_id_column(index_col))
}

/// Go `GroupRangesByCols` plus `matchProperty`'s `maxGroupCount`: the range
/// groups the ranges form on the group-by columns (ranges that agree on them
/// are one group, keyed by the value encoding with collation ignored).
/// `None` means the path cannot take the merge sort -- the encoding failed,
/// or Go's cap is exceeded. Multiple ranges fit one cop task but groups are
/// forced apart, so the cap bounds that overhead.
pub(super) fn property_range_groups(
    ranges: &[tidb_ranger::types::Range],
    group_by_col_idxs: &[usize],
) -> Option<Vec<tidb_ranger::types::Ranges>> {
    // Multiple ranges can be put into one cop task. But when we group them,
    // they are forced to be split into multiple cop tasks. This can cause
    // large overhead besides the merge sort operation itself.
    const MAX_GROUP_COUNT: usize = 2048;
    let groups = group_ranges_by_cols(ranges, group_by_col_idxs).ok()?;
    (groups.len() <= MAX_GROUP_COUNT).then_some(groups)
}

/// Go `GroupRangesByCols`: ranges that agree on the group-by columns form
/// one group. Go collects a map's values, so its group order is
/// unspecified; the first-appearance order used here is one valid order.
///
/// The grouping holds only where those columns have one value in each range.
/// New parameters can break that: `c = ? OR c = ?` has two point ranges for
/// (1, 3) and one range [1,2] for (1, 2).
///
/// # Errors
/// A range that is not a point on a group column, with which a cached plan is
/// abandoned and the statement planned again; or a value that does not encode.
pub fn group_ranges_by_cols(
    ranges: &[tidb_ranger::types::Range],
    group_by_col_idxs: &[usize],
) -> Result<Vec<tidb_ranger::types::Ranges>, String> {
    let mut positions: hashbrown::HashMap<Vec<u8>, usize> = hashbrown::HashMap::new();
    let mut groups: Vec<tidb_ranger::types::Ranges> = Vec::new();
    for range in ranges {
        let datums = group_by_col_idxs
            .iter()
            .map(|&index| {
                range_col_is_point(range, index)
                    .then(|| range.low_val[index].clone())
                    .ok_or_else(|| format!("unexpected range {} when grouping by index column {index}", range.to_display_string()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        // We just use it to group the values, so any time zone is ok.
        let key = tidb_codec::encode_value(&datums).map_err(|error| format!("{error:?}"))?;
        let position = *positions.entry(key).or_insert_with(|| {
            groups.push(Vec::new());
            groups.len() - 1
        });
        groups[position].push(range.clone());
    }
    Ok(groups)
}

/// Go `rangeColIsPoint`: whether the range restricts index column `index` to
/// one value.
fn range_col_is_point(range: &tidb_ranger::types::Range, index: usize) -> bool {
    let (Some(low), Some(high)) = (range.low_val.get(index), range.high_val.get(index)) else {
        return false;
    };
    let collation = range.collators.get(index).copied().unwrap_or(tidb_charset::Collation::Binary);
    matches!(low.compare(high, collation), Ok(std::cmp::Ordering::Equal))
}

/// The ranges Case 3 may group. A correlated access condition's ranges are
/// rebuilt per outer row at execution, so the plan-time groups would be stale;
/// such a path keeps the Sort instead.
fn grouping_ranges<'a>(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    ranges: Option<&'a tidb_ranger::types::Ranges>,
) -> Option<&'a tidb_ranger::types::Ranges> {
    ranges.filter(|_| {
        !tidb_expr::expr_util::predicates::contain_correlated_column(&ds.pushed_down_conds)
    })
}

/// Whether the table handle columns deliver the required order. Go
/// `matchProperty` checks integer handles directly and common-handle prefixes
/// through the schema columns retained after pruning.
pub(super) fn table_path_matches_order(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    prop: &PhysicalProperty,
    ranges: Option<&tidb_ranger::types::Ranges>,
) -> OrderMatch {
    // Go `matchProperty`: "TableScan with cluster table can't keep order."
    if ds.is_cluster_table && !prop.sort_items.is_empty() {
        return OrderMatch::NOT_MATCHED;
    }
    if ds.handle_is_int {
        let Some(pk_col) = ds.handle_cols.first() else {
            return OrderMatch::NOT_MATCHED;
        };
        let [item] = prop.sort_items.as_slice() else {
            return OrderMatch::NOT_MATCHED;
        };
        if item.col.unique_id != pk_col.unique_id {
            return OrderMatch::NOT_MATCHED;
        }
        // Go: the integer-handle path returns no column mapping.
        return OrderMatch {
            result: tidb_planner_property::PhysicalPropMatchResult::Matched,
            group_by_col_idxs: Vec::new(),
            grouped_ranges: Vec::new(),
            matched_cols: Vec::new(),
        };
    }
    let (all_same, _) = prop.all_same_order();
    if !all_same || prop.sort_items.is_empty() {
        return OrderMatch::NOT_MATCHED;
    }
    let columns = ds
        .common_handle_cols
        .iter()
        .zip(&ds.common_handle_lens)
        .map(|(column, length)| (column.clone(), *length))
        .collect::<Vec<_>>();
    // Go `path.ConstCols` of the common-handle table path
    // (`detachCondAndBuildRangeForPath`, `markConstCol`), by position.
    let const_cols = match ds.tikv_table_path() {
        Some(path) => columns
            .iter()
            .enumerate()
            .map(|(position, (column, _))| {
                path.const_cols.get(position).copied().unwrap_or(false)
                    || path.const_col_ids.contains(&column.unique_id)
            })
            .collect(),
        None => Vec::new(),
    };
    match_sort_items(&columns, &const_cols, prop, grouping_ranges(ds, ranges))
}

pub(super) fn index_path_matches_order(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    prop: &PhysicalProperty,
    ranges: Option<&tidb_ranger::types::Ranges>,
) -> OrderMatch {
    let (all_same, _) = prop.all_same_order();
    if prop.is_sort_item_empty() || !all_same {
        return OrderMatch::NOT_MATCHED;
    }
    // Go's `idxCols`: the leading resolved index columns plus the integer
    // handle `fillIndexPath` appends to a non-unique index, whose entries
    // really are ordered by (index columns, handle).
    let mut columns = ds.index_range_columns(index);
    // A non-unique secondary index on a common-handle table stores
    // (index columns, handle columns); Go extends `idxCols` with the handle
    // columns the index does not hold -- except where a v0 handle keeps
    // collation sort keys instead of values.
    if !index.read().unique
        && !index.read().primary
        && !ds.common_handle_cols.is_empty()
        && ds.index_info_2_full_cols(index).iter().all(Option::is_some)
        && !ds.has_v0_new_collation_string_handle()
    {
        for (handle, length) in ds.common_handle_cols.iter().zip(&ds.common_handle_lens) {
            if !columns
                .iter()
                .any(|(column, _)| column.unique_id == handle.unique_id)
            {
                columns.push((handle.clone(), *length));
            }
        }
    }
    // Go `path.ConstCols`: the ranger's single values and `markConstCol`'s
    // marks, by position in the path's `IdxCols`.
    let const_cols = match ds.path_by_index_id(index.read().id) {
        Some(path) => columns
            .iter()
            .enumerate()
            .map(|(position, (column, _))| {
                path.const_cols.get(position).copied().unwrap_or(false)
                    || path.const_col_ids.contains(&column.unique_id)
            })
            .collect(),
        None => Vec::new(),
    };
    match_sort_items(&columns, &const_cols, prop, grouping_ranges(ds, ranges))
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

/// Go's `GroupedRanges` rebuild (`if len(GroupByColIdxs) > 0 {
/// GroupedRanges, err = GroupRangesByCols(...) }`): the ranges grouped by
/// `group_by_col_idxs`, empty without them.
///
/// # Errors
/// [`group_ranges_by_cols`]'s.
pub fn grouped_ranges(
    ranges: &[tidb_ranger::types::Range],
    group_by_col_idxs: &[usize],
) -> Result<Vec<tidb_ranger::types::Ranges>, String> {
    if group_by_col_idxs.is_empty() {
        return Ok(Vec::new());
    }
    group_ranges_by_cols(ranges, group_by_col_idxs)
}

/// Go `ds.HandleCols` as `util.HandleCols`: the integer handle's column, or
/// the clustered key's columns under the table's primary index; `None` once
/// column pruning dropped the handle.
pub(crate) fn data_source_handle_cols(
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
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    runtime: &tidb_planner_property::IndexJoinRuntimeProp,
    result: Option<&IndexJoinPathResult>,
    ctx: &DispatchContext<'_>,
) -> f64 {
    let Some(result) = result else {
        return 0.0;
    };
    let Some(table_stats) = ds.table_stats.as_ref() else {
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
    let mut used_keys = std::collections::BTreeSet::new();
    for (idx_off, key_off) in result.core.idx_off2_key_off.iter().enumerate() {
        if idx_off >= result.core.used_cols_len {
            break;
        }
        if *key_off >= 0 {
            used_keys.insert(*key_off);
        }
    }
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

/// Go `indexJoinPathResult`: one inner path's index-join build together with
/// what `indexJoinPathCompare` and the inner task read from the DataSource.
pub(super) struct IndexJoinPathResult {
    /// Position of the path in the enumerated path list.
    position: usize,
    core: super::index_join_path::IndexJoinPathCore,
    /// Go `candidate`; the common handle path is its own only candidate.
    candidate: Option<crate::find_best_task::candidate::CandidateMetrics>,
    /// Go `eqUsedColsNDV`.
    eq_used_cols_ndv: f64,
    /// Go `chosenPath.IdxColLens`.
    idx_col_lens: Vec<i64>,
    /// Go `chosenPath.FullIdxCols` and `FullIdxColLens`, `None` for a
    /// pruned column.
    full_idx_cols: Vec<Option<(tidb_expr::column::Column, i64)>>,
    /// Go `indexJoinPathGetRangeInfoAndMaxOneRow`'s `rangeInfo` and
    /// `maxOneRow`.
    range_info: String,
    max_one_row: bool,
    /// Go `mutableIndexJoinRange`, set when the accesses hold parameters.
    rebuild: Option<tidb_planner_core_operator_physicalop::range_rebuild::IndexJoinPathRebuild>,
}

/// What building one inner path for an index join answers.
enum IndexJoinPathAnswer {
    NotApplicable,
    EmptyRange,
    Built(IndexJoinPathResult),
}

fn index_join_range_env<'a>(
    ctx: &'a DispatchContext<'_>,
) -> super::index_join_path::IndexJoinRangeEnv<'a> {
    super::index_join_path::IndexJoinRangeEnv {
        range_max_size: ctx.range_max_size,
        fallback_handler: ctx.range_fallback_handler,
        mem_tracker: ctx.stmt_mem_tracker.as_ref(),
        opt_prefix_index_single_scan: ctx.opt_prefix_index_single_scan,
        evaluate: ctx.expression_evaluator,
        plan_cache_marker: ctx.plan_cache_marker.filter(|_| ctx.use_plan_cache),
    }
}

/// Go `getBestIndexJoinPathResultByProp`'s per-path step: build the path's
/// index-join probe and, for an index path, its skyline candidate
/// (`getIndexCandidateForIndexJoin`) and equality-prefix NDV.
fn build_index_join_path_result(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    path: &tidb_planner_util::path::AccessPath,
    position: usize,
    runtime: &tidb_planner_property::IndexJoinRuntimeProp,
    ctx: &DispatchContext<'_>,
) -> Result<IndexJoinPathAnswer, PlanError> {
    let Some(inner_schema) = ds.base.base.schema() else {
        return Ok(IndexJoinPathAnswer::NotApplicable);
    };
    let source_index = match path.index_info() {
        Some(source_index) => {
            // Go `IsIndexJoinUnapplicable`: an MV index is reachable only
            // through IndexMerge. A partial index path that remains here has
            // already passed its predicate check (b7806e885b0).
            if source_index.read().mv_index {
                return Ok(IndexJoinPathAnswer::NotApplicable);
            }
            Some(source_index)
        }
        None if path.is_tikv_table_path() && !ds.handle_is_int => None,
        None => return Ok(IndexJoinPathAnswer::NotApplicable),
    };
    let (idx_cols, idx_col_lens): (Vec<_>, Vec<_>) = match source_index {
        Some(index) => ds.index_range_columns(index).into_iter().unzip(),
        None => (ds.common_handle_cols.clone(), ds.common_handle_lens.clone()),
    };
    let info = super::index_join_path::IndexJoinPathInfo {
        other_conditions: &runtime.other_conditions,
        outer_join_keys: &runtime.outer_join_keys,
        inner_join_keys: &runtime.inner_join_keys,
        inner_pushed_conditions: &ds.pushed_down_conds,
        inner_schema,
    };
    let core = match super::index_join_path::index_join_path_build(
        info,
        &idx_cols,
        &idx_col_lens,
        index_join_range_env(ctx),
    )? {
        super::index_join_path::IndexJoinPathOutcome::NotApplicable => {
            return Ok(IndexJoinPathAnswer::NotApplicable)
        }
        super::index_join_path::IndexJoinPathOutcome::EmptyRange => {
            return Ok(IndexJoinPathAnswer::EmptyRange)
        }
        super::index_join_path::IndexJoinPathOutcome::Built(core) => core,
    };
    let full_idx_cols = match source_index {
        // Go `fillIndexPath` appends the handle to `FullIdxCols` exactly when
        // it appends it to `IdxCols`.
        Some(index) => {
            let mut full = ds.index_info_2_full_cols(index);
            let suffix = ds.handle_cols_to_append(index, &full);
            full.extend(suffix.into_iter().map(Some));
            full
        }
        None => idx_cols
            .iter()
            .cloned()
            .zip(idx_col_lens.iter().copied())
            .map(Some)
            .collect(),
    };
    // A clustered primary key is unique by definition.
    let unique = source_index.is_none_or(|index| index.read().unique);
    let range_info = super::index_join_path::index_join_path_range_info(
        tidb_planner_core_operator_physicalop::enforce::get_expr_ctx(ctx.mpp_warning_sink),
        &runtime.outer_join_keys,
        &idx_cols,
        &core,
    );
    let max_one_row =
        super::index_join_path::index_join_path_max_one_row(&core, unique, full_idx_cols.len());
    // Go `indexJoinPathConstructResult`: the NDV reads the table's own
    // statistics, unless they are pseudo.
    let eq_used_cols_ndv = ds
        .table_stats
        .as_ref()
        .filter(|stats| stats.stats_version() != 0)
        .map_or(0.0, |stats| {
            let columns = idx_cols[..core.eq_used_cols_len.min(idx_cols.len())]
                .iter()
                .map(|column| column.unique_id)
                .collect::<Vec<_>>();
            tidb_planner_cardinality::derive_stats::estimate_cols_ndv_with_matched_len_and_skew_ratio(
                &columns,
                stats,
                ctx.group_ndv_skew_ratio,
            )
            .0
        });
    let candidate = source_index.map(|source_index| {
        index_join_candidate(ds, source_index, &idx_cols, &idx_col_lens, &full_idx_cols, &core, ctx)
    });
    let rebuild = tidb_expr::expr_util::predicates::maybe_over_optimized_4_plan_cache(
        true,
        &core.chosen_access,
    )
    .then(|| {
        super::index_join_path::index_join_path_rebuild(
            info,
            &idx_cols,
            &idx_col_lens,
            ctx.opt_prefix_index_single_scan,
        )
    });
    Ok(IndexJoinPathAnswer::Built(IndexJoinPathResult {
        position,
        core,
        candidate,
        eq_used_cols_ndv,
        idx_col_lens,
        full_idx_cols,
        range_info,
        max_one_row,
        rebuild,
    }))
}

/// Go `getIndexCandidateForIndexJoin` (`find_best_task.go:1712`): the
/// DataSource cannot see the join keys, so every column the index join uses
/// joins both coverage maps, and the equality count is that width.
fn index_join_candidate(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    source_index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    idx_cols: &[tidb_expr::column::Column],
    idx_col_lens: &[i64],
    full_idx_cols: &[Option<(tidb_expr::column::Column, i64)>],
    core: &super::index_join_path::IndexJoinPathCore,
    ctx: &DispatchContext<'_>,
) -> crate::find_best_task::candidate::CandidateMetrics {
    let state = ds.path_by_index_id(source_index.read().id);
    let mut candidate = state
        .and_then(|state| {
            let single_scan = state.is_single_scan.unwrap_or_else(|| {
                index_path_is_single_scan(ds, source_index, ctx.opt_prefix_index_single_scan)
            });
            crate::find_best_task::candidate::get_index_candidate(
                ds,
                source_index,
                state,
                single_scan,
                false,
            )
        })
        .unwrap_or_default();
    for (column, length) in idx_cols.iter().zip(idx_col_lens).take(core.index_join_cols) {
        candidate.access_columns.insert(column.unique_id, *length);
        candidate.index_columns.insert(column.unique_id, *length);
    }
    // Go evaluates `hasStatsForEstimation` in `compareCandidates`, over the
    // widened access map.
    candidate.pseudo = !crate::find_best_task::candidate::has_stats_for_estimation(
        ds,
        source_index.read().id,
        idx_cols,
        &candidate.access_columns,
    );
    candidate.eq_or_in_count = core.index_join_cols;
    candidate.index_join_cols = core.index_join_cols;
    (candidate.count_after_access_4_index_join, candidate.count_after_access_4_index_join_ok) =
        super::index_join_path::index_join_path_count_after_access_4_compare(
            candidate.count_after_access,
            ds.table_stats.as_ref(),
            full_idx_cols,
            &state.map_or_else(Vec::new, |path| {
                // Go `path.ConstCols`: the ranger's single values and
                // `markConstCol`'s marks, by index position.
                (0..full_idx_cols.len())
                    .map(|position| {
                        path.const_cols.get(position).copied().unwrap_or(false)
                            || path
                                .idx_cols
                                .get(position)
                                .is_some_and(|(column, _)| path.const_col_ids.contains(&column.unique_id))
                    })
                    .collect()
            }),
            &core.idx_off2_key_off,
            core.index_join_cols,
        );
    candidate.range_count = core.ranges.len();
    candidate.matches_property = false;
    // Go `isFullIndexMatch` reads the static EqOrInCondCount with the widened
    // index-condition map.
    let static_eq_or_in = state.map_or(0, |state| state.eq_or_in_cond_count);
    candidate.full_index_match =
        static_eq_or_in > 0 && candidate.index_columns.len() >= source_index.read().columns.len();
    candidate
}

/// Go `getBestIndexJoinPathResultByProp` (`index_join_path.go:795`) for the
/// index prop: walk the possible index paths in order, build each one's
/// index-join result and keep the winner of `indexJoinPathCompare`. An empty
/// range on any path answers no index join at all.
fn choose_index_join_index_path(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    paths: &[&tidb_planner_util::path::AccessPath],
    runtime: &tidb_planner_property::IndexJoinRuntimeProp,
    ctx: &DispatchContext<'_>,
    table_pseudo: bool,
) -> Option<IndexJoinPathResult> {
    let mut best: Option<IndexJoinPathResult> = None;
    for (position, path) in paths.iter().enumerate() {
        if !!path.is_table_path() {
            continue;
        }
        // Go logs a failed build and moves to the next path.
        match build_index_join_path_result(ds, path, position, runtime, ctx) {
            Ok(IndexJoinPathAnswer::EmptyRange) => return None,
            Ok(IndexJoinPathAnswer::Built(result)) => {
                if index_join_path_compare(best.as_ref(), &result, ctx, table_pseudo) {
                    best = Some(result);
                }
            }
            Ok(IndexJoinPathAnswer::NotApplicable) | Err(_) => {}
        }
    }
    best
}

/// Go `buildDataSource2TableScanByIndexJoinProp`'s common handle step: the
/// common handle path is the only candidate (`IsCommonHandlePath`).
fn choose_index_join_common_handle_path(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    paths: &[&tidb_planner_util::path::AccessPath],
    runtime: &tidb_planner_property::IndexJoinRuntimeProp,
    ctx: &DispatchContext<'_>,
) -> Option<IndexJoinPathResult> {
    let (position, path) = paths.iter().enumerate().find(|(_, path)| {
        path.is_tikv_table_path()
    })?;
    match build_index_join_path_result(ds, path, position, runtime, ctx) {
        Ok(IndexJoinPathAnswer::Built(result)) => Some(result),
        _ => None,
    }
}

/// Go `indexJoinPathCompare` (`index_join_path.go:293`): reuse skyline
/// pruning's `compareCandidates` under an unconstrained property, and fall
/// back to `indexJoinPathCmp4UnComparableOnes` when it names no winner.
fn index_join_path_compare(
    best: Option<&IndexJoinPathResult>,
    current: &IndexJoinPathResult,
    ctx: &DispatchContext<'_>,
    table_pseudo: bool,
) -> bool {
    if current.core.ranges.is_empty() {
        return false;
    }
    let Some(best) = best else {
        return true;
    };
    if let (Some(current_candidate), Some(best_candidate)) = (&current.candidate, &best.candidate) {
        let comparison = crate::find_best_task::candidate::compare_candidates(
            current_candidate,
            best_candidate,
            table_pseudo,
            f64::MAX,
            ctx.index_join_skyline_threshold,
            ctx.range_max_count,
        );
        match comparison.ordering {
            1 => return true,
            -1 => return false,
            _ => {}
        }
    }
    // Go `indexJoinPathCmp4UnComparableOnes`.
    if !is_ndv_close(current.eq_used_cols_ndv, best.eq_used_cols_ndv) {
        return current.eq_used_cols_ndv > best.eq_used_cols_ndv;
    }
    if current.core.used_cols_len != best.core.used_cols_len {
        return current.core.used_cols_len > best.core.used_cols_len;
    }
    let cover = |result: &IndexJoinPathResult| {
        result.core.idx_off2_key_off.iter().filter(|off| **off != -1).count()
    };
    let cover_diff = cover(current) as i64 - cover(best) as i64;
    if cover_diff != 0 {
        return cover_diff > 0;
    }
    current.eq_used_cols_ndv > best.eq_used_cols_ndv
}

/// Go `isNDVClose` (`index_join_path.go:379`).
fn is_ndv_close(lhs: f64, rhs: f64) -> bool {
    if lhs == 0.0 || rhs == 0.0 {
        return lhs == rhs;
    }
    const NDV_FLOOR: f64 = 20.0;
    const NDV_DIFF_THRESHOLD: f64 = 200.0;
    let min = lhs.min(rhs);
    let max = lhs.max(rhs);
    let diff = (lhs - rhs).abs();
    if max <= NDV_FLOOR {
        return true;
    }
    if diff < NDV_DIFF_THRESHOLD && min >= NDV_FLOOR {
        return true;
    }
    diff / max < 0.2
}

/// Go `completeIndexJoinFeedBackInfo` for a path built by
/// `indexJoinPathBuild`: the template ranges, the reversed key mapping and
/// the comparison-range manager travel up to the index join.
fn index_join_info_from_result(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    result: &IndexJoinPathResult,
    runtime: &tidb_planner_property::IndexJoinRuntimeProp,
    index_id: Option<i64>,
) -> tidb_planner_core_operator_physicalop::task::IndexJoinInfo {
    // "reverse idxOff2KeyOff as keyOff2IdxOff"
    let mut key_off2_idx_off = vec![-1; runtime.inner_join_keys.len()];
    for (idx_off, key_off) in result.core.idx_off2_key_off.iter().enumerate() {
        if let Some(slot) = usize::try_from(*key_off).ok().and_then(|key| key_off2_idx_off.get_mut(key)) {
            *slot = idx_off as i64;
        }
    }
    tidb_planner_core_operator_physicalop::task::IndexJoinInfo {
        range_info: result.range_info.clone(),
        table_id: ds.physical_table_id,
        index_id,
        ranges: result.core.ranges.clone(),
        idx_col_lens: result.idx_col_lens.clone(),
        key_off2_idx_off,
        range_rebuild: result
            .rebuild
            .clone()
            .map(|rebuild| tidb_planner_core_operator_physicalop::range_rebuild::PointRangeRebuild::IndexJoin(Box::new(rebuild))),
        compare_filters: result.core.last_col_manager.clone(),
    }
}

/// Go `getIndexJoinIntPKPathInfo` (`index_join_path.go:743`): an integer
/// handle probes by the inner key that IS the handle. Its ranges are the
/// "global var(ranges) which will be handled as empty range".
fn index_join_int_pk_info(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    runtime: &tidb_planner_property::IndexJoinRuntimeProp,
    ectx: &dyn tidb_exprctx::Columns,
) -> Option<tidb_planner_core_operator_physicalop::task::IndexJoinInfo> {
    let pk_col = ds.handle_cols.first()?;
    let key_off2_idx_off = runtime
        .inner_join_keys
        .iter()
        .map(|key| if key.unique_id == pk_col.unique_id { 0 } else { -1 })
        .collect::<Vec<i64>>();
    // Go `getIndexJoinIntPKPathInfo`'s `newOuterJoinKeys`: the outer keys
    // joined to the handle.
    let new_outer_join_keys = key_off2_idx_off
        .iter()
        .zip(&runtime.outer_join_keys)
        .filter(|(off, _)| **off == 0)
        .map(|(_, key)| key.clone())
        .collect::<Vec<_>>();
    key_off2_idx_off.contains(&0).then(|| tidb_planner_core_operator_physicalop::task::IndexJoinInfo {
        range_info: super::index_join_path::index_join_int_pk_range_info(ectx, &new_outer_join_keys),
        table_id: ds.physical_table_id,
        index_id: None,
        ranges: Vec::new(),
        idx_col_lens: Vec::new(),
        key_off2_idx_off,
        range_rebuild: None,
        compare_filters: None,
    })
}

/// Go `splitLargeInListFiltersForIndexJoinProbe` as the index join's probe
/// scans call it: the filters the scan may push down, then those TiDB keeps.
fn keep_large_in_lists(
    prop: &PhysicalProperty,
    filters: tidb_expr::expression::SharedConditions,
) -> (tidb_expr::expression::SharedConditions, Vec<tidb_expr::expression::Expression>) {
    if prop.index_join_prop.is_none() {
        return (filters, Vec::new());
    }
    tidb_planner_core_operator_physicalop::pushdown::split_large_in_list_filters_for_index_join_probe(filters)
}

/// Go `isPointGetPath`.
fn is_point_get_path(path: &tidb_planner_util::path::AccessPath) -> bool {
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
    if prop.index_join_prop.is_some() {
        return find_best_task_4_logical_data_source_without_enforcer(ds, prop, ctx);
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
    )?;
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
            ],
            table_columns: std::sync::Arc::new(vec![handle, filtered]),
            handle_cols: vec![Column::new(1, FieldType::new(FieldTypeCode::LongLong))],
            handle_is_int: true,
            pushed_down_conds: vec![filter].into(),
            all_possible_access_paths: vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
            table_stats: Some(stats),
            ..DataSource::default()
        };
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
        let mut node = cop.table_plan.as_deref().expect("table plan");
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

fn find_best_task_4_logical_data_source_without_enforcer(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
) -> Result<Task, PlanError> {
    let mut pruning_info = None;
    let task = find_best_task_4_logical_data_source_paths(ds, prop, ctx, &mut pruning_info)?;
    // Go's deferred `getPruningInfo` note, raised only for a valid task.
    if let (Some(info), false, Some(sink)) = (pruning_info, task.invalid(), ctx.mpp_warning_sink) {
        sink.append_planner_note(info);
    }
    Ok(task)
}

/// Go `adjustCountAfterAccess`: a path count after access below the data
/// source's rows (by more than the tolerance) is raised to the rows over the
/// selection factor, at most the table's.
fn adjust_count_after_access(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    table_stats: Option<&tidb_planner_property::stats_info::StatsInfo>,
    count_after_access: Option<&mut f64>,
) {
    if let (Some(count), Some(ds_stats), Some(base_stats)) =
        (count_after_access, ds.base.base.stats_info(), table_stats)
    {
        if *count + tidb_planner_core_cost::TOLERANCE_FACTOR < ds_stats.row_count() {
            *count = (ds_stats.row_count() / tidb_planner_core_cost::SELECTION_FACTOR)
                .min(base_stats.row_count());
        }
    }
}

/// Go `PhysicalTableScan.AccessCondition`, which a cached plan rebuilds the
/// scan's ranges from: an integer handle's, or a common handle's over the
/// path's index columns.
fn table_range_rebuild(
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

/// Go `getOriginalPhysicalTableScan`'s stats (`find_best_task.go`): the
/// table stats scaled to the path's `CountAfterAccess`, or, under an
/// expected count below the data source's rows,
/// `AdjustRowCountForTableScanByLimit`'s estimate. Go builds every table
/// scan through it, the TiFlash one included.
#[allow(clippy::too_many_arguments)]
fn original_table_scan_stats(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    prop: &PhysicalProperty,
    ctx: &DispatchContext<'_>,
    table_stats: Option<&tidb_planner_property::stats_info::StatsInfo>,
    count_after_access: Option<f64>,
    keep_order: bool,
    desc: bool,
    table_filters: &[tidb_expr::expression::Expression],
    table_access_conds: &[tidb_expr::expression::Expression],
) -> Option<tidb_planner_property::stats_info::StatsInfo> {
    let mut stats = table_stats.map(|stats| {
        stats.scale_by_expect_cnt(
            count_after_access.unwrap_or_else(|| stats.row_count()),
            ctx.skew_ratio,
        )
    });
    if prop.index_join_prop.is_none() {
        if let (Some(path_stats), Some(ds_stats), Some(table_stats)) = (
            stats.as_ref(),
            ds.base.base.stats_info(),
            ds.table_stats.as_ref(),
        ) {
            let count_after_access = path_stats.row_count();
            let original_row_count = ds_stats.row_count();
            if prop.expected_cnt + tidb_planner_core_cost::TOLERANCE_FACTOR
                < original_row_count
                || (keep_order
                    && original_row_count.min(prop.expected_cnt) < count_after_access
                    && !table_access_conds.is_empty())
            {
                let mut row_count = count_after_access;
                if prop.expected_cnt < original_row_count {
                    let selectivity = original_row_count / count_after_access;
                    let uniform_est =
                        count_after_access.min(prop.expected_cnt / selectivity);
                    let correlation_options = ctx.correlation_options;
                    let (column_count, correlation_column, correlation) =
                        if correlation_options.enabled
                            && !table_filters.is_empty()
                            && !table_stats
                                .hist_coll()
                                .is_some_and(|hist| hist.pseudo)
                        {
                            filter_column_correlation(
                                table_stats,
                                table_filters,
                                correlation_options.threshold,
                            )
                        } else {
                            (0, None, 0.0)
                        };
                    let abs_correlation = correlation.abs();
                    let cross_estimate = if column_count == 1
                        && correlation_column.is_some()
                        && table_access_conds.is_empty()
                    {
                        let source_hist_coll = ds
                            .base
                            .base
                            .stats_info()
                            .and_then(|stats| stats.hist_coll());
                        let table_hist_coll = table_stats.hist_coll();
                        match (source_hist_coll, table_hist_coll, correlation_column) {
                            (Some(source), Some(table), Some(column)) => Some(
                                tidb_planner_cardinality::cross_estimation::cross_estimate_row_count(
                                    source,
                                    table,
                                    table_filters,
                                    &column,
                                    correlation,
                                    prop.expected_cnt,
                                    count_after_access,
                                    desc,
                                    ctx.range_max_size,
                                    ctx.expression_evaluator,
                                    ctx.estimator_options.clone(),
                                ),
                            ),
                            _ => None,
                        }
                    } else {
                        None
                    };
                    let (cross_count, cross_ok, fallback_correlation) =
                        cross_estimate.unwrap_or((0.0, false, correlation));
                    if cross_ok {
                        row_count = uniform_est.max(cross_count);
                    } else if fallback_correlation.abs() < 1.0 {
                        let correlation_factor = (1.0 - abs_correlation)
                            .powf(correlation_options.exponent as f64);
                        row_count =
                            count_after_access.min(uniform_est / correlation_factor);
                    }
                }
                if keep_order && count_after_access > row_count {
                    crate::plan_cost_ver2::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_ORDERING_IDX_SEL_RATIO);
                    let ratio = ctx.ordering_index_selectivity_ratio;
                    if ratio > 0.0 {
                        row_count += (count_after_access - row_count).max(0.0) * ratio;
                    }
                }
                stats =
                    Some(table_stats.scale_by_expect_cnt(row_count, ctx.skew_ratio));
            }
        }
    }    stats
}

fn find_best_task_4_logical_data_source_paths(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    prop: &PhysicalProperty,
    ctx: &mut DispatchContext<'_>,
    pruning_info: &mut Option<String>,
) -> Result<Task, PlanError> {
    // Go's DataSource findBestTask serves both COP property kinds. The
    // single-read property admits table and covering-index scans; the
    // multi-read property admits only a non-covering index path whose COP
    // task still owns both the index and table halves. Aggregation needs the
    // latter so `attach2Task4PhysicalHashAgg` can put its partial stage on
    // the lookup's table half before converting the task to root.
    // An MPP property is answered by the TiFlash path's MPP task as built.
    let cop_answer = match prop.task_tp {
        TaskType::Root => false,
        TaskType::CopSingleRead | TaskType::CopMultiRead | TaskType::Mpp => true,
        _ => return Ok(Task::invalid_task()),
    };
    let cop_multi_read = prop.task_tp == TaskType::CopMultiRead;
    let table_pseudo = ds
        .table_stats
        .as_ref()
        .or_else(|| ds.base.base.stats_info())
        .and_then(tidb_planner_property::stats_info::StatsInfo::hist_coll)
        .is_none_or(|hist| hist.pseudo);
    if let Some(dual) = try_to_get_dual_task(ds, ctx) {
        return Ok(dual);
    }
    if let Some(sample_info) = &ds.sample_info {
        if prop.task_tp != TaskType::Root || !prop.is_sort_item_empty() {
            return Ok(Task::invalid_task());
        }
        if !ds
            .all_possible_access_paths
            .iter()
            .any(|path| path.is_tikv_table_path())
        {
            return Ok(Task::invalid_task());
        }
        let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
            ctx.allocator,
            "TableSample",
            ds.base.base.query_block_offset(),
        );
        base.base.set_schema_shared(ds.base.base.schema_shared().cloned());
        base.base
            .set_stats(Some(tidb_planner_property::stats_info::StatsInfo::new(1.0, [])));
        let mut root = tidb_planner_core_operator_physicalop::task::RootTask::default();
        root.set_plan(PhysicalPlan::TableSample(
            tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableSample {
                base,
                table_sample_info: sample_info.clone(),
                table_info: ds.table_info.clone(),
                physical_table_id: ds.physical_table_id,
                desc: false,
            }),
        ));
        return Ok(Task::Root(root));
    }
    // Go `skylinePruning` (5d9691285f3): a skip-scan request needs a plain
    // TiKV read of an analyzed table, priced at the grouping prefix's NDV.
    let skip_scan_ndv = if prop.skip_scan_info.is_some() {
        if !super::skip_scan::skip_scan_skyline_checking(ds, prop, ctx.isolation_read.tikv) {
            super::skip_scan::warn_skip_scan_before_path_matching(
                ds,
                "the query does not meet the Skip Scan requirements",
                ctx.mpp_warning_sink,
            );
            return Ok(Task::invalid_task());
        }
        let ndv = super::skip_scan::estimate_skip_scan_ndv(ds, &prop.sort_items, ctx.group_ndv_skew_ratio);
        if !(ndv > 0.0) {
            super::skip_scan::warn_skip_scan_before_path_matching(
                ds,
                "statistics for the grouping columns are unavailable",
                ctx.mpp_warning_sink,
            );
            return Ok(Task::invalid_task());
        }
        Some(ndv)
    } else {
        None
    };
    // Per-path admission, the shape of Go's candidate loop: an empty
    // property admits every path unordered; a required order admits the
    // paths that MATCH it — the int-handle arm for the table path
    // (`matchProperty:1082`), the basic prefix arm for an index
    // (`matchProperty:1095`) — and the admitted scan carries
    // `KeepOrder`/`Desc` (`convertToTableScan:2834`).
    let for_update_filter = ds.is_for_update_read && ctx.txn_is_explicit && ctx.isolation_read.tikv;
    let mut possible_paths = if for_update_filter { ds.possible_paths_or_all() } else { Vec::new() };
    if for_update_filter {
        let has_point_get_path = possible_paths.iter().any(|path| is_point_get_path(path));
        crate::access_path::filter_path_by_isolation_read(
            &mut possible_paths,
            &ds.table_name(),
            &ds.db_name,
            &ctx.isolation_read,
            ctx.mpp_warning_sink,
        )?;
        if has_point_get_path {
            // "if the path is the point get range path with for update
            // lock, we should forbid tiflash as it's store path (#39543)"
            possible_paths.retain(|path| !path.is_tiflash_path());
        }
    }
    let ordinary = |path: &&tidb_planner_util::path::AccessPath| {
        path.partial_index_paths.is_empty() && path.partial_alternative_index_paths.is_empty()
    };
    // Declared first: `ordinary_paths` borrows from it.
    let pruned_paths;
    let mut ordinary_paths: super::candidate_preparation::CostedPaths<'_> = if for_update_filter {
        possible_paths.into_iter().filter(ordinary).collect()
    } else {
        ds.possible_paths_or_all_iter().filter(ordinary).collect()
    };
    // Go `skylinePruning`: a skip-scan request keeps the matching paths.
    let skip_scan_hinted = skip_scan_ndv.is_some()
        && super::skip_scan::retain_skip_scan_paths(ds, &mut ordinary_paths, prop, ctx.mpp_warning_sink);
    let preparation = super::candidate_preparation::prepare_access_paths(
        ds, &ordinary_paths, prop, ctx, table_pseudo,
    );
    let merge_candidates = preparation.merges;
    let merge_positions = preparation.merge_positions;
    let preparation = preparation.ordinary;
    if let Some(prepared_paths) = &preparation {
        // Go `getPruningInfo` says nothing for a TableDual's empty range.
        // Only a statement with a note sink reads it (Go appends it to the
        // statement's notes).
        if let Some(derived) = ds
            .possible_paths()
            .filter(|_| !prepared_paths.empty_range && ctx.mpp_warning_sink.is_some())
        {
            *pruning_info = pruning_info_message(
                ds,
                derived,
                &prepared_paths.paths,
                &merge_candidates,
                &merge_positions,
                prop,
            );
        }
    }
    let mut empty_range = false;
    // Go `appendPrunedRangeCandidates` (1c0793ea576): the skyline survivors'
    // shorter-prefix alternatives follow them.
    if let Some(preparation) = preparation {
        ordinary_paths = preparation.paths;
        empty_range = preparation.empty_range;
        // Range pruning applies to ordinary index scans.
        if !empty_range && skip_scan_ndv.is_none() {
            pruned_paths = super::candidate::append_pruned_range_candidates(ds, &ordinary_paths, ctx);
            ordinary_paths.extend(pruned_paths.iter().map(|path| &**path));
        }
    }
    let access_path_min_selectivity = ds.access_path_min_selectivity;
    let ordered = !prop.is_sort_item_empty();
    let partial_order = prop.partial_order_info.as_ref();
    let desc = if ordered {
        prop.sort_items[0].desc
    } else {
        partial_order.map_or(false, |info| info.all_same_order().1)
    };
    let mut best = Task::invalid_task();
    let mut ordinary_candidates = smallvec::SmallVec::<[Task; 4]>::new();
    // Go `getBestIndexJoinInnerTaskByProp`: an index-join probe prices only
    // the path its rules choose -- the common handle path or the integer
    // handle for a table-range probe, the `indexJoinPathCompare` winner of
    // the index paths otherwise.
    let index_join_result = prop.index_join_prop.as_ref().and_then(|runtime| {
        if !runtime.table_range_scan {
            choose_index_join_index_path(ds, &ordinary_paths, runtime, ctx, table_pseudo)
        } else if ds.handle_is_int {
            None
        } else {
            choose_index_join_common_handle_path(ds, &ordinary_paths, runtime, ctx)
        }
    });
    // Go `buildPhysPlanPartInfo(ds)`: one value shared by the cop task, its
    // table scan and the reader above (Go shares the pointer).
    let phys_plan_part_info = ctx.phys_plan_part_info(ds);
    'paths: for (path_position, path) in ordinary_paths.iter().enumerate() {
        // Go `skylinePruning`: an MPP (flash) property takes TiFlash paths only.
        if prop.is_flash_prop() && !path.is_tiflash_path() {
            continue;
        }
        // Go skips a path the storage hint excludes only after the point
        // conversion ("prefer tiflash, while current table path is tikv,
        // skip it"): a hinted-away TiKV path still becomes a PointGet.
        let skipped_by_store_hint = (ds.prefer_store_type
            & tidb_planner_core_operator_logicalop::data_source::PREFER_TIFLASH
            != 0
            && !path.is_tiflash_path())
            || (ds.prefer_store_type & tidb_planner_core_operator_logicalop::data_source::PREFER_TIKV != 0
                && path.is_tiflash_path());
        if let Some(runtime) = &prop.index_join_prop {
            let admitted = if path.is_tikv_table_path() && runtime.table_range_scan && ds.handle_is_int {
                index_join_int_pk_info(ds, runtime, tidb_planner_core_operator_physicalop::enforce::get_expr_ctx(ctx.mpp_warning_sink)).is_some()
            } else {
                index_join_result
                    .as_ref()
                    .is_some_and(|result| result.position == path_position)
            };
            if !admitted {
                continue;
            }
        }
        let cop = match path.index_info() {
            None if !path.is_tiflash_path() => 'table_path: {
                let primary_index = &path.index;
                if partial_order.is_some() {
                    // Go's skyline pruning deliberately omits table paths for
                    // partial-order TopN; a full table scan cannot provide the
                    // prefix order required by the executor.
                    continue 'paths;
                }
                // Go `convertToTableScan` refuses a scan against an order
                // hint; `convertToPointGet`, tried first, does not look at it.
                let order_refused = (!ordered && path.force_keep_order)
                    || (ordered && path.force_no_keep_order);
                // Go `getBestIndexJoinInnerTaskByProp` builds the inner cop task
                // whatever single/multi-read kind the parent asked for; only a
                // root request converts it afterwards.
                // Go `convertToTableScan` / `convertToIndexScan` refuse a path
                // whose single or double read does not fit a COP property only
                // after `skylinePruning` compared it: the refused path still
                // takes part in the pruning and the preferRange filter.
                let read_type_refused = cop_multi_read && prop.index_join_prop.is_none();
                let keep_order = ordered;
                let order_match = if keep_order {
                    let ranges = ds
                        .possible_access_paths
                        .as_ref()
                        .and_then(|_| ds.tikv_table_path())
                        .filter(|_| prop.index_join_prop.is_none())
                        .map(|path| &*path.ranges);
                    let order_match = table_path_matches_order(ds, prop, ranges);
                    if !order_match.matched() {
                        continue 'paths;
                    }
                    order_match
                } else {
                    OrderMatch::NOT_MATCHED
                };
                // Go `constructDS2TableScanTask`: "If the inner task need to
                // keep order, the partition table reader can't satisfy it."
                if keep_order
                    && prop.index_join_prop.is_some()
                    && !ds.partition_definition_ids().is_empty()
                {
                    continue 'paths;
                }
                let fallback_table_path;
                let table_path = if let Some(path) = ds
                    .possible_access_paths
                    .as_ref()
                    .and_then(|_| ds.tikv_table_path())
                    .filter(|_| prop.index_join_prop.is_none())
                {
                    path
                } else {
                    let mut filled = tidb_planner_util::path::AccessPath::clone(path);
                    crate::access_path::ordinary::fill_table_path(
                        ds,
                        &mut filled,
                        &ctx.access_path_derivation_context(),
                    )?;
                    fallback_table_path = filled;
                    &fallback_table_path
                };
                let (handle_column, handle_type) = crate::access_path::ordinary::table_path_handle(ds);
                let handle_type = &handle_type;
                let common_handle = primary_index.as_ref();
                // Go `buildDataSource2TableScanByIndexJoinProp`: a common
                // handle probes through its `indexJoinPathBuild` result, an
                // integer handle through the full integer range with every
                // pushed condition as a filter (`getIndexJoinIntPKPathInfo`).
                let (ranges, table_access_conds, mut table_filters) = match &prop.index_join_prop {
                    None => {
                        let ranges = table_path.ranges.clone();
                        if ranges.is_empty() {
                            return Ok(empty_range_dual_task(ds, ctx));
                        }
                        (
                            ranges,
                            table_path.access_conds.clone(),
                            table_path.table_filters.clone(),
                        )
                    }
                    Some(_) => match &index_join_result {
                        Some(result) => (
                            result.core.ranges.clone().into(),
                            result.core.chosen_access.clone().into(),
                            result.core.chosen_remained.clone().into(),
                        ),
                        None => (
                            tidb_ranger::points::full_int_range(handle_type.is_unsigned()).into(),
                            Default::default(),
                            ds.pushed_down_conds.clone(),
                        ),
                    },
                };
                // Go `constructDS2TableScanTask` computes the residual
                // selectivity from `chosenRemained` BEFORE the inner-only
                // access conditions are re-attached to the Selection.
                let residual_table_filters = table_filters.clone();
                if prop.index_join_prop.is_some() {
                    // "Keep explicit probe-side selections for access
                    // predicates to preserve the previous plan shape", only
                    // the ones fully evaluable on the inner schema.
                    if let Some(schema) = ds.base.base.schema() {
                        let inner_only = table_access_conds
                            .iter()
                            .filter(|condition| {
                                tidb_expr::expr_util::normal_form::expr_from_schema(condition, schema)
                            })
                            .cloned()
                            .collect::<Vec<_>>();
                        table_filters = tidb_ranger::detacher::append_conditions_if_not_exist(
                            table_filters.into(),
                            &inner_only,
                        ).into();
                    }
                }
                let table_stats = ds
                    .table_stats
                    .clone()
                    .or_else(|| ds.base.base.stats_info().cloned());
                let mut count_after_access = table_path.count_after_access();
                // Go `deriveTablePathStats` returns before
                // `adjustCountAfterAccess` for a correlated integer handle.
                let correlated_int_handle =
                    common_handle.is_none() && table_path.correlated_access_count > 0;
                if !correlated_int_handle {
                    adjust_count_after_access(ds, table_stats.as_ref(), count_after_access.as_mut());
                }
                if read_type_refused {
                    continue 'paths;
                }
                // Go tries the point/batch point conversion BEFORE
                // `convertToTableScan` (`find_best_task.go:2247`); a winning
                // point get never builds the scan, so the scan's plan id is
                // drawn only once the point block below has passed.
                let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::with_id(
                    0,
                    "TableScan",
                    ds.base.base.query_block_offset(),
                );
                base.base.set_schema_shared(ds.base.base.schema_shared().cloned());
                let mut stats = original_table_scan_stats(
                    ds,
                    prop,
                    ctx,
                    table_stats.as_ref(),
                    count_after_access,
                    keep_order,
                    desc,
                    &table_filters,
                    &table_access_conds,
                );
                let probe_selectivity =
                    if prop.index_join_prop.is_none() || residual_table_filters.is_empty() {
                        1.0
                    } else {
                        table_stats
                        .as_ref()
                        .and_then(|stats| {
                            // Go passes ds.PossibleAccessPaths; once derived,
                            // each path's IdxCols equal Idx2ColUniqueIDs.
                            crate::stats::analyzed_filter_selectivity_in(
                                stats,
                                &residual_table_filters,
                                &ctx.access_path_derivation_context(),
                                None,
                                None,
                            )
                        })
                        .filter(|value| *value > 0.0)
                        .unwrap_or(tidb_planner_core_cost::SELECTION_FACTOR)
                    };
                if let Some(runtime) = &prop.index_join_prop {
                    // Go `constructDS2TableScanTask`: the runtime row count is
                    // the per-outer-row average, capped at one row for a
                    // complete unique equality probe.
                    let output_rows = if runtime.avg_inner_row_count > 0.0 {
                        runtime.avg_inner_row_count
                    } else {
                        1.0
                    };
                    let mut runtime_rows = output_rows / probe_selectivity;
                    // The ranges only encode the join keys this path can use;
                    // equality conditions on the remaining join keys are
                    // evaluated at the join, so the scan reads at least the
                    // rows matching the used prefix. The int handle is a
                    // single-column unique key, so no floor applies to it.
                    runtime_rows = runtime_rows.max(index_join_probe_access_rows_floor(
                        ds,
                        runtime,
                        index_join_result.as_ref(),
                        ctx,
                    ));
                    // "For IntHandle (integer primary key), it's always a
                    // unique match."
                    if index_join_result.as_ref().is_none_or(|result| result.max_one_row) {
                        runtime_rows = runtime_rows.min(1.0);
                    }
                    // Go `constructDS2TableScanTask` (`exhaust_physical_plans.go:865`)
                    // sets a FRESH StatsInfo: RowCount + StatsVersion only --
                    // "NDV would not be used in cost computation of IndexJoin, set
                    // leave it as default nil". No HistColl survives, so the v2
                    // row size prices the probe reader from type widths; keeping
                    // the scaled table stats here made probe_row_size diverge
                    // (q50: 78.92 vs go's 40) and flipped IndexJoin to
                    // IndexHashJoin.
                    stats = Some(
                        tidb_planner_property::stats_info::StatsInfo::new(runtime_rows, []).with_stats_version(
                            ds.base
                                .base
                                .stats_info()
                                .map_or(0, |stats| stats.stats_version()),
                        ),
                    );
                }
                base.base.set_stats(stats.clone());
                let explicit_physical_id = match ds.partition_names.as_slice() {
                    [name] => ds
                        .partition_definition_names()
                        .iter()
                        .position(|definition| tidb_mysql::lowercase_equal(definition, name))
                        .and_then(|index| ds.partition_definition_ids().get(index).copied()),
                    _ => None,
                };
                // Go `canConvertPointGet`: an integer handle, or a complete
                // non-prefix UNIQUE common handle whose range covers every key
                // column.
                let point_handle_ok = common_handle.map_or(handle_column.is_some(), |index| {
                    index.read().unique
                        && !tidb_ranger::ranger::has_prefix(
                            &index
                                .read().columns
                                .iter_deref()
                                .map(|column| column.read().length)
                                .collect::<Vec<_>>(),
                        )
                        && ranges
                            .iter()
                            .all(|range| range.low_val.len() == index.read().columns.len())
                });
                let convertable_schema = is_point_get_convertable_schema(ds, ranges.len() == 1);
                if prop.index_join_prop.is_none()
                    && order_match.allows_point_get(ranges.len())
                    && ctx.enable_point_get_conversion
                    && convertable_schema
                    // Go: a point get cannot read the commit timestamp.
                    && !accesses_extra_commit_ts_column(ds)
                    && point_handle_ok
                    // Go `convertToPointGet`: `metadef.IsMemDB(ds.DBName.L)`.
                    && !tidb_metadef::is_mem_db(&tidb_hack::go_to_lower_cow(&ds.db_name))
                    // Go disallows ordinary partitioned batches in dynamic
                    // prune mode, including an explicit PARTITION(p), and
                    // without a HASH/KEY column under static pruning.
                    && ds.table_info.as_ref().is_none_or(|table| {
                        crate::point_get_plan::partitioned_batch_point_get_allowed(
                            &table.read(),
                            ranges.len(),
                            ds.dynamic_partition_access.is_some(),
                        )
                    })
                    && !ranges.is_empty()
                    && ranges.iter().all(|range| {
                        !range.low_exclude
                            && !range.high_exclude
                            && range.low_val == range.high_val
                            && range.low_val.iter().all(|value| !value.is_null())
                    })
                    // Go: a partitioned table cannot turn `_tidb_rowid` into a
                    // point get unless one partition is named.
                    && (ds.partition_definition_ids().is_empty()
                        || ds.pk_is_handle()
                        || common_handle.is_some()
                        || ds.partition_names.len() == 1)
                    && (ds.partition_definition_ids().is_empty()
                        || ds.physical_table_id != ds.table_id()
                        || explicit_physical_id.is_some()
                        || (ranges.len() == 1 && (ds.pk_is_handle() || common_handle.is_some())))
                {
                    let mut point_base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
                        ctx.allocator,
                        if ranges.len() == 1 {
                            "Point_Get"
                        } else {
                            "Batch_Point_Get"
                        },
                        ds.base.base.query_block_offset(),
                    );
                    // Go `PointGetPlan.Init` / `BatchPointGetPlan.Init`:
                    // `ExpandVirtualColumn` adds a virtual column's dependencies.
                    point_base.base.set_schema(ds.base.base.schema().cloned().map(|mut schema| {
                        tidb_planner_core_operator_physicalop::task::expand_virtual_column_schema(&mut schema);
                        schema
                    }));
                    // Go caps PointGet at one row and BatchPointGet at the
                    // number of point ranges (convertToBatchPointGet).
                    point_base.base.set_stats(
                        table_stats
                            .as_ref()
                            .map(|table_stats| {
                                table_stats.scale_by_expect_cnt(
                                    count_after_access
                                        .unwrap_or(ranges.len() as f64)
                                        .min(ranges.len() as f64),
                                    ctx.skew_ratio,
                                )
                            })
                            .or(stats),
                    );
                    ctx.skip_over_optimized_point_get(
                        &table_access_conds,
                        ranges.first().map_or(0, |range| range.low_val.len()),
                        ranges.len(),
                    );
                    // Go `PointGetPlan.PrunePartitions` picks the partition
                    // at execution, including `_tidb_rowid` + one named
                    // partition (which a running DDL may hide).
                    let routed_partition = !ds.partition_definition_ids().is_empty()
                        && ds.physical_table_id == ds.table_id()
                        && (ds.pk_is_handle() || common_handle.is_some() || explicit_physical_id.is_some());
                    let mut point = if ranges.len() == 1 {
                        PhysicalPlan::PointGet(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PointGetPlan {
                            masking_exprs: None,
                            base: point_base,
                            tbl_info: ds.table_info.clone(),
                            table_id: ds.physical_table_id,
                            partition: routed_partition
                            .then(|| tidb_planner_core_operator_physicalop::PointGetPartition {
                                names: ds.partition_names.clone(),
                                partition_idx: None,
                            }),
                            index_id: None,
                            access_cols: Some(ds.table_columns.clone()),
                            ranges: ranges.into_inner(),
                            range_rebuild: table_range_rebuild(ds, table_path, &table_access_conds)
                                .map(tidb_planner_core_operator_physicalop::range_rebuild::PointRangeRebuild::Table),
                            lock: false,
                            select_lock: None,
                            exec_memo: Default::default(),
                        }))
                    } else {
                        PhysicalPlan::BatchPointGet(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::BatchPointGetPlan {
                            masking_exprs: None,
                            exec_memo: Default::default(),
                            base: point_base,
                            table_id: explicit_physical_id.unwrap_or(ds.physical_table_id),
                            index_id: None,
                            access_cols: Some(ds.table_columns.clone()),
                            ranges: ranges_of_single_partition(
                                ds,
                                explicit_physical_id.unwrap_or(ds.physical_table_id),
                                ranges.into_inner(),
                                tidb_planner_core_operator_physicalop::enforce::get_expr_ctx(ctx.mpp_warning_sink),
                                |table| match table.pk_handle_offset() {
                                    Some(offset) => vec![offset],
                                    None => table.common_handle_offsets().to_vec(),
                                },
                            ),
                            unsigned_handle: handle_type.is_unsigned(),
                            partition_ids: None,
                            partition_names: ds.partition_names.clone(),
                            range_rebuild: table_range_rebuild(ds, table_path, &table_access_conds)
                                .map(tidb_planner_core_operator_physicalop::range_rebuild::PointRangeRebuild::Table),
                            keep_order,
                            desc,
                            select_lock: None,
                            lock: false,
                        }))
                    };
                    if !table_filters.is_empty() {
                        let mut selection_base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
                            ctx.allocator,
                            "Selection",
                            ds.base.base.query_block_offset(),
                        );
                        // Go's Selection reports its child's (expanded) schema.
                        selection_base.base.set_schema_shared(point.schema_shared().cloned());
                        // Go reuses the datasource's final filtered profile;
                        // residual conditions have already contributed to it.
                        selection_base.base.set_stats(
                            ds.base.base.stats_info().map(|stats| {
                                stats.scale_by_expect_cnt(prop.expected_cnt, ctx.skew_ratio)
                            }),
                        );
                        selection_base.set_children(vec![point]);
                        point = PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalSelection {
                            base: selection_base,
                            conditions: table_filters,
                            // Go sets `FromDataSource` only on `RootTaskConds`' selection.
                            from_data_source: false,
                        }));
                    }
                    let mut root = tidb_planner_core_operator_physicalop::task::RootTask::default();
                    root.set_plan(point);
                    // Go compares the point task with the best so far
                    // (`compareTaskCost(pointGetTask, t)`).
                    break 'table_path Task::Root(root);
                }
                if skipped_by_store_hint || order_refused {
                    continue 'paths;
                }
                base.base.set_id(ctx.allocator.alloc());
                let (table_filters, mut root_task_conds) = keep_large_in_lists(prop, table_filters);
                let (table_filters, refused_filters) = tidb_planner_core_operator_physicalop::pushdown::split_scan_filters(
                    table_filters, tidb_kv::store_type::StoreType::TiKv,
                    &ctx.expr_pushdown_blacklist,
                    &tidb_planner_core_operator_physicalop::enforce::push_down_reporter(ctx.mpp_warning_sink),
                );
                let has_refused_filters = !refused_filters.is_empty();
                root_task_conds.extend(refused_filters);
                // Go `PhysicalTableScan.IsFullScan`: `len(p.RangeInfo) > 0 ||
                // p.haveCorCol()` short-circuits to "not full" before the
                // ranges are even inspected. An index-join inner probe's
                // access condition is built against the outer row's join key
                // (a correlated column), so `haveCorCol()` is always true
                // there regardless of what the plan-time placeholder range
                // happens to look like -- an int-handle placeholder
                // (`full_int_range`) and a common-handle one (`full_range`)
                // are equally "whatever the outer row supplies", but only the
                // former happened to fail `is_full_range`'s boundary check,
                // so gate on the index-join probe directly rather than on
                // that coincidence. Outside an index join, the name is
                // decided by the RANGES, not by whether an access condition
                // exists: a predicate on a handle component can leave every
                // per-partition range full (this table's `part > 199999`
                // after partition pruning), and Go still renders
                // `TableFullScan`.
                let unsigned_int_handle = ds.pk_is_handle() && handle_type.is_unsigned();
                let scan_kind = if prop.index_join_prop.is_some()
                    || !ranges
                        .iter()
                        .all(|range| range.is_full_range(unsigned_int_handle))
                {
                    tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableScanKind::Range
                } else {
                    tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableScanKind::Full
                };
                // Go `constructDS2TableScanTask`'s `rangeInfo` and the
                // `IndexJoinInfo` the inner task hands up.
                let index_join_info = match &prop.index_join_prop {
                    Some(runtime) => Some(Box::new(match &index_join_result {
                        Some(result) => index_join_info_from_result(ds, result, runtime, None),
                        None => match index_join_int_pk_info(ds, runtime, tidb_planner_core_operator_physicalop::enforce::get_expr_ctx(ctx.mpp_warning_sink)) {
                            Some(info) => info,
                            None => continue 'paths,
                        },
                    })),
                    None => None,
                };
                let scan = PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableScan {
                    // Go `UsedStatsInfo = GetUsedStatsInfo(false).GetUsedInfo(id)`.
                    used_stats_info: ctx.used_stats_recorder.and_then(|recorder| recorder.used_info(ds.physical_table_id)),
                    handle_idx: Vec::new(),
                    range_info: index_join_info.as_ref().map(|info| info.range_info.clone()).unwrap_or_default(),
                    table: ds.table_info.clone(),
                    columns: ds.columns.clone(),
                    is_mpp_or_batch_cop: false,
                    base,
                    plan_part_info: Some(std::sync::Arc::clone(&phys_plan_part_info)),
                    filter_condition: table_filters.clone().into(),
                    late_materialization_filter_condition: Vec::new(),
                    late_materialization_selectivity: 0.0,
                    used_columnar_indexes: ds.fts_push_down
                        .as_ref()
                        .map(tidb_planner_core_operator_physicalop::build_full_text_index_extra)
                        .into_iter()
                        .collect(),
                    physical_table_id: ds.physical_table_id,
                    is_partition: ds.partition_def_idx.is_some(),
                    tbl_col_hists: ds.tbl_col_hists.clone(),
                    table_as_name: ds.table_as_name.clone(),
                    dynamic_partition_access: ds.dynamic_partition_access.clone(),
                    tbl_cols: ds.table_columns.clone(),
                    // Go `getPossibleAccessPaths`: a cluster table's table
                    // path is served by TiDB.
                    store_type: if ds.is_cluster_table {
                        tidb_kv::store_type::StoreType::TiDb
                    } else {
                        tidb_kv::store_type::StoreType::TiKv
                    },
                    keep_order,
                    desc,
                    ranges: ranges.clone(),
                    group_by_col_idxs: order_match.group_by_col_idxs.clone(),
                    grouped_ranges: order_match.grouped_ranges.clone(),
                    // Go `convertToTableScan`: a matched keep-order scan of a
                    // partitioned table, or one that merge-sorts its range
                    // groups, carries the property's sort items.
                    by_items: if keep_order
                        && (!ds.partition_definition_ids().is_empty()
                            || order_match.result
                                == tidb_planner_property::PhysicalPropMatchResult::MatchedNeedMergeSort)
                    {
                        sort_items_to_by_items(&prop.sort_items)
                    } else {
                        Vec::new()
                    },
                    // Go's index-join inner table scan carries no
                    // `AccessCondition`; the join owns its ranges.
                    access_condition: if prop.index_join_prop.is_some() {
                        Default::default()
                    } else {
                        table_access_conds.clone()
                    },
                    // Go's `buildPhysPlanPartInfo` sets `PruningConds` to
                    // `ds.AllConds` for every table, partitioned or not, and
                    // `getTableScanPenalty` reads a non-empty list as "a
                    // partition-level scan": a filtered scan is charged
                    // `max(MaxPenaltyRowCount, rows)` rather than the table's
                    // modify count.
                    table_scan_penalty: tidb_planner_core_operator_logicalop::data_source::TableScanPenaltyInput {
                        has_partition_scan: !ds.all_conds.is_empty(),
                        ..ds.table_scan_penalty_input()
                    },
                    tikv_pushdown: None,
                    db_name: ds.db_name.clone(),
                    table_name: ds.table_name(),
                    handle_cols: data_source_handle_cols(ds),
                    is_temporary: ds.is_temporary(),
                    prop: Some(Box::new(prop.clone())),
                    resolved_descriptor: Some(tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableDescriptor::new(
                        ds.physical_table_id,
                        common_handle.is_some(),
                        scan_kind,
                        tidb_planner_core_operator_logicalop::data_source_paths::TableScanExplainIdSuffix::IncludePlanId,
                    )),
                    skip_scan: false,
                    skip_scan_prefix_column_count: 0,
                    skip_scan_hinted: false,
                }));
                let table_plan = if table_filters.is_empty() {
                    scan
                } else {
                    // Go `addPushedDownSelection`: access cardinality belongs
                    // to the scan; the DataSource's post-filter cardinality
                    // belongs to the Selection above it.
                    let mut selection_base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
                        ctx.allocator,
                        "Selection",
                        ds.base.base.query_block_offset(),
                    );
                    selection_base
                        .base
                        .set_schema_shared(ds.base.base.schema_shared().cloned());
                    // Go `addPushedDownSelection4PhysicalTableScan`:
                    // `selStats = ts.StatsInfo().Scale(selectivity)`. For an
                    // IndexJoin inner scan the scan carries the per-probe
                    // ACCESS rows, so the Selection applies the residual
                    // filters' selectivity once more; an ordinary scan starts
                    // from the DataSource's post-filter estimate.
                    selection_base
                        .base
                        .set_stats(if has_refused_filters {
                            ctx.pushed_filter_stats(ds, scan.stats_info(), &table_filters)
                        } else if prop.index_join_prop.is_some() {
                            stats
                                .as_ref()
                                .map(|stats| stats.scale(probe_selectivity, ctx.skew_ratio))
                        } else {
                            ds.base.base.stats_info().map(|stats| {
                                stats.scale_by_expect_cnt(prop.expected_cnt, ctx.skew_ratio)
                            })
                        });
                    selection_base.set_children(vec![scan]);
                    PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalSelection {
                        base: selection_base,
                        conditions: table_filters.into(),
                        // Go sets `FromDataSource` only on `RootTaskConds`' selection.
                        from_data_source: false,
                    }))
                };
                Task::Cop(Box::new(tidb_planner_core_operator_physicalop::task::CopTask {
                    phys_plan_part_info: Some(std::sync::Arc::clone(&phys_plan_part_info)),
                    table_plan: Some(Box::new(table_plan)),
                    index_plan_finished: true,
                    keep_order,
                    expect_cnt: prop.expected_cnt as u64,
                    stats_context: ctx.task_stats_context(ds, &root_task_conds),
                    root_task_conds,
                    index_join_info,
                    ..tidb_planner_core_operator_physicalop::task::CopTask::default()
                }))
            }
            None => {
                if partial_order.is_some() || prop.index_join_prop.is_some() {
                    continue 'paths;
                }
                // Go `findBestTask4LogicalDataSource`: "if we already know
                // the range of the scan is empty, just return a TableDual",
                // whatever the path's store.
                if path.ranges.is_empty() {
                    return Ok(empty_range_dual_task(ds, ctx));
                }
                if skipped_by_store_hint {
                    continue 'paths;
                }
                if cop_multi_read {
                    continue 'paths;
                }
                let keep_order = ordered;
                // Go `matchProperty`'s vector arm: a vector-index path matches
                // a vector property on the same column and distance metric.
                let vector_index = path
                    .index
                    .as_ref()
                    .filter(|index| index.read().vector_info.is_some());
                let matched = match (&prop.vector_prop.search_info, vector_index) {
                    (Some(vs), Some(index)) => {
                        let index = index.read();
                        let column_id = index.columns.get(0).and_then(|column| {
                            let offset = usize::try_from(column.read().offset).ok()?;
                            ds.table_info.as_ref()?.read().columns.get(offset).map(|column| column.read().id)
                        });
                        column_id == Some(vs.column.id)
                            && tidb_model::indexable_fn_name_to_distance_metric(&vs.distance_fn_name.to_lowercase())
                                == index.vector_info.as_ref().map(|info| info.read().distance_metric.clone()).as_deref()
                    }
                    _ => table_path_matches_order(ds, prop, None).matched(),
                };
                if keep_order && !matched {
                    continue 'paths;
                }
                // Go `getOriginalPhysicalTableScan` builds the scan (drawing its
                // plan id) before `convertToTableScan` refuses a TiFlash path
                // below.
                let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
                    ctx.allocator,
                    "TableScan",
                    ds.base.base.query_block_offset(),
                );
                base.base.set_schema_shared(ds.base.base.schema_shared().cloned());
                // Go's TiFlash arm reads the same `getOriginalPhysicalTableScan`
                // scan: the path's ranges, access conditions and table filters,
                // its stats scaled to the property's expected count
                // (`AdjustRowCountForTableScanByLimit`).
                let table_stats = ds
                    .table_stats
                    .clone()
                    .or_else(|| ds.base.base.stats_info().cloned());
                let mut count_after_access = path.count_after_access();
                adjust_count_after_access(ds, table_stats.as_ref(), count_after_access.as_mut());
                base.base.set_stats(original_table_scan_stats(
                    ds,
                    prop,
                    ctx,
                    table_stats.as_ref(),
                    count_after_access,
                    keep_order,
                    desc,
                    &path.table_filters,
                    &path.access_conds,
                ));
                // Go `convertToTableScan`'s TiFlash checks. With TiFlash cop
                // banned (`tidb_allow_tiflash_cop` off, the default) or a
                // disaggregated TiFlash, a root read is an MPP task converted
                // to root.
                let has_tiflash_for_mpp = ds.has_tiflash() && ctx.mpp_allowed;
                let disaggregated = ctx.disaggregated_tiflash;
                let can_mpp_convert_to_root = has_tiflash_for_mpp
                    && prop.task_tp == TaskType::Root
                    && (disaggregated || ctx.tiflash_cop_banned);
                if keep_order && (desc || ctx.tiflash_fast_scan) {
                    // TiFlash fast mode cannot keep order.
                    continue 'paths;
                }
                let use_mpp = prop.task_tp == TaskType::Mpp || can_mpp_convert_to_root;
                if use_mpp {
                    if keep_order || prop.mpp_partition_tp != tidb_planner_property::MppPartitionType::Any {
                        continue 'paths;
                    }
                    // If it has vector property, we need to check the
                    // candidate's match.
                    if vector_index.is_some() && !matched {
                        continue 'paths;
                    }
                    if let Some(column) = ds
                        .base
                        .base
                        .schema()
                        .and_then(|schema| schema.columns.iter().find(|column| column.virtual_expr.is_some()))
                    {
                        if let Some(sink) = ctx.mpp_warning_sink {
                            sink.raise_mpp_warning(&format!(
                                "MPP mode may be blocked because column `{}` is a virtual column which is not supported now.",
                                column.orig_name
                            ));
                        }
                        if !can_mpp_convert_to_root {
                            continue 'paths;
                        }
                    }
                } else if disaggregated || ctx.tiflash_cop_banned {
                    // The property is cop-related, and TiFlash serves no cop.
                    continue 'paths;
                } else if matched && !ds.partition_definition_ids().is_empty() {
                    // A TiFlash scan of a partitioned table cannot keep order.
                    continue 'paths;
                }
                let unsigned_int_handle = ds.pk_is_handle()
                    && crate::access_path::ordinary::table_path_handle(ds).1.is_unsigned();
                let scan_kind = if path.ranges.iter().all(|range| range.is_full_range(unsigned_int_handle)) {
                    tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableScanKind::Full
                } else {
                    tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableScanKind::Range
                };
                let mut scan = tidb_planner_core_operator_physicalop::PhysicalTableScan {
                    // Go `UsedStatsInfo = GetUsedStatsInfo(false).GetUsedInfo(id)`.
                    used_stats_info: ctx.used_stats_recorder.and_then(|recorder| recorder.used_info(ds.physical_table_id)),
                    handle_idx: Vec::new(),
                    range_info: String::new(),
                    table: ds.table_info.clone(),
                    columns: ds.columns.clone(),
                    is_mpp_or_batch_cop: false,
                    by_items: Vec::new(),
                    group_by_col_idxs: Vec::new(),
                    grouped_ranges: Vec::new(),
                    base,
                    physical_table_id: ds.physical_table_id,
                    is_partition: ds.partition_def_idx.is_some(),
                    tbl_col_hists: ds.tbl_col_hists.clone(),
                    table_as_name: ds.table_as_name.clone(),
                    dynamic_partition_access: ds.dynamic_partition_access.clone(),
                    tbl_cols: ds.table_columns.clone(),
                    store_type: tidb_kv::store_type::StoreType::TiFlash,
                    keep_order,
                    desc,
                    ranges: path.ranges.clone(),
                    access_condition: path.access_conds.clone(),
                    table_scan_penalty: ds.table_scan_penalty_input(),
                    tikv_pushdown: None,
                    db_name: ds.db_name.clone(),
                    table_name: ds.table_name(),
                    handle_cols: data_source_handle_cols(ds),
                    is_temporary: ds.is_temporary(),
                    prop: None,
                    plan_part_info: Some(std::sync::Arc::clone(&phys_plan_part_info)),
                    filter_condition: path.table_filters.clone(),
                    late_materialization_filter_condition: Vec::new(),
                    late_materialization_selectivity: 0.0,
                    used_columnar_indexes: ds.fts_push_down
                        .as_ref()
                        .map(tidb_planner_core_operator_physicalop::build_full_text_index_extra)
                        .into_iter()
                        .collect(),
                    resolved_descriptor: Some(tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableDescriptor::new(
                        ds.physical_table_id,
                        ds.is_common_handle(),
                        scan_kind,
                        tidb_planner_core_operator_logicalop::data_source_paths::TableScanExplainIdSuffix::IncludePlanId,
                    )),
                    skip_scan: false,
                    skip_scan_prefix_column_count: 0,
                    skip_scan_hinted: false,
                };
                // Go `convertToTableScan`'s MPP arm: the vector index the
                // property matched answers the TopN's ANN query, so the scan
                // reads at most TopK rows.
                if use_mpp {
                    if let Some(index) = vector_index {
                        let column_name = index.read().columns.get(0).and_then(|column| {
                            let offset = usize::try_from(column.read().offset).ok()?;
                            ds.table_info.as_ref()?.read().columns.get(offset).map(|column| column.read().name.lowercase().to_owned())
                        });
                        if let Some(extra) = column_name.and_then(|name| {
                            tidb_planner_core_operator_physicalop::build_vector_index_extra(index, &prop.vector_prop, &name)
                        }) {
                            scan.used_columnar_indexes.push(extra);
                            if let Some(stats) = scan.base.base.stats_info().cloned() {
                                scan.base.base.set_stats(Some(tidb_planner_property::stats_info::derive_limit_stats(
                                    &stats,
                                    f64::from(prop.vector_prop.top_k),
                                )));
                            }
                        }
                    }
                }
                let (table_filters, root_task_conds) = tidb_planner_core_operator_physicalop::pushdown::split_scan_filters(
                    path.table_filters.clone(), tidb_kv::store_type::StoreType::TiFlash,
                    &ctx.expr_pushdown_blacklist,
                    &tidb_planner_core_operator_physicalop::enforce::push_down_reporter(ctx.mpp_warning_sink),
                );
                scan.filter_condition = table_filters.into();
                // Go `BuildPushedDownSelection`'s TiFlash arm: late
                // materialization takes some filter conditions into the scan,
                // the Selection the rest.
                let table_filters = if scan.filter_condition.is_empty() {
                    Vec::new()
                } else {
                    let tbl_col_hists = table_stats.as_ref().and_then(|stats| stats.hist_coll());
                    tidb_planner_core_operator_physicalop::tiflash_predicate_push_down::handle_tiflash_predicate_push_down(
                        &mut scan,
                        tbl_col_hists.map_or(0, |hist_coll| hist_coll.realtime_count()),
                        &ds.ast_index_hints,
                        ctx.enable_late_materialization,
                        &ds.tiflash_lm_filter_column_ids,
                        &|conds| {
                            table_stats.as_ref().and_then(|stats| {
                                crate::stats::analyzed_filter_selectivity_with_evaluator(
                                    stats,
                                    conds,
                                    &ctx.estimator_options,
                                    ctx.expression_evaluator,
                                )
                            })
                        },
                        ctx.skew_ratio,
                    );
                    tidb_planner_core_operator_physicalop::tiflash_predicate_push_down::conditions_after_late_materialization(&scan)
                };
                let scan = PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(scan));
                let table_plan = if table_filters.is_empty() {
                    scan
                } else {
                    let mut selection_base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
                        ctx.allocator,
                        "Selection",
                        ds.base.base.query_block_offset(),
                    );
                    selection_base
                        .base
                        .set_schema_shared(ds.base.base.schema_shared().cloned());
                    // Go `PhysicalSelection.Init` (physical_selection.go:78):
                    // the selection's stats scale by the required property's
                    // ExpectedCnt -- a Limit above the scan caps the
                    // selection's estimate.
                    selection_base.base.set_stats(
                        if !root_task_conds.is_empty() {
                            ctx.pushed_filter_stats(ds, scan.stats_info(), &table_filters)
                        } else { ds.base.base.stats_info().cloned().map(|stats| {
                            stats.scale_by_expect_cnt(prop.expected_cnt, ctx.skew_ratio)
                        }) },
                    );
                    selection_base.set_children(vec![scan]);
                    PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalSelection {
                        base: selection_base,
                        conditions: table_filters.into(),
                        // Go sets `FromDataSource` only on `RootTaskConds`' selection.
                        from_data_source: false,
                    }))
                };
                if use_mpp {
                    // Go `NewMppTask(ts, AnyType, ...)` and
                    // `addPushedDownSelectionToMppTask4PhysicalTableScan`: an
                    // MPP property cannot take filters TiFlash must leave to
                    // TiDB; a root read converts the task below.
                    if prop.task_tp == TaskType::Mpp && !root_task_conds.is_empty() {
                        continue 'paths;
                    }
                    let mut mpp = tidb_planner_core_operator_physicalop::task::MppTask::new(
                        table_plan,
                        tidb_planner_property::MppPartitionType::Any,
                        [],
                    )
                    .with_stats_context(ctx.task_stats_context(ds, &root_task_conds));
                    mpp.root_task_conds = root_task_conds;
                    Task::Mpp(Box::new(mpp))
                } else {
                    Task::Cop(Box::new(tidb_planner_core_operator_physicalop::task::CopTask {
                        phys_plan_part_info: Some(std::sync::Arc::clone(&phys_plan_part_info)),
                        table_plan: Some(Box::new(table_plan)),
                        index_plan_finished: true,
                        keep_order,
                        expect_cnt: prop.expected_cnt as u64,
                        stats_context: ctx.task_stats_context(ds, &root_task_conds),
                        root_task_conds,
                        ..tidb_planner_core_operator_physicalop::task::CopTask::default()
                    }))
                }
            }
            Some(source_index) => 'index_path: {
                // Go `convertToIndexScan`: "MVIndex is special since different
                // index rows may return the same _row_id" -- a multi-valued
                // index is read only through IndexMerge, never as an
                // IndexReader/IndexLookUp or a PointGet (which would return a
                // row once per array element and miss every empty array).
                if source_index.read().mv_index {
                    continue 'paths;
                }
                let path_key = (std::ptr::from_ref(ds).addr(), source_index.read().id);
                // Go reads `candidate.path`: the path this loop iterates, a
                // logically filled one or a derived pruned-range alternative.
                let own_path: Option<&tidb_planner_util::path::AccessPath> = Some(*path);
                if partial_order.is_none() && ctx.forced_partial_order_paths.contains(&path_key) {
                    // The earlier match already proved this immutable path's
                    // ranges nonempty; do not rebuild them for a refused task.
                    continue 'paths;
                }
                // Go `detachCondAndBuildRangeForPath`: the index columns
                // (schema columns at the index's offsets) detach the pushed
                // conditions into this path's ranges.
                // Go retains the usable leading `IdxCols` after logical
                // column pruning. A missing later index column does not
                // invalidate ranges on an earlier prefix; only the first
                // unresolved position ends that prefix.
                // A path derivation filled carries its `CountAfterIndex`.
                let filled_path = prop.index_join_prop.is_none().then(|| {
                    own_path
                        .filter(|path| path.count_after_index.is_some())
                }).flatten();
                let filled_owner = filled_path;
                // Borrowed from the filled path (Go shares `path.IdxCols`).
                let resolved_index_prefix: std::borrow::Cow<'_, [(tidb_expr::column::Column, i64)]> = filled_owner.map_or_else(
                    || std::borrow::Cow::Owned(ds.index_range_columns(source_index)),
                    |path| std::borrow::Cow::Borrowed(path.idx_cols.as_slice()),
                );
                let declared_index_prefix_complete =
                    resolved_index_prefix.len() >= source_index.read().columns.len();
                // Go `find_best_task.go:2204`: `canConvertPointGet =
                // path.Index.Unique && !path.Index.HasPrefixIndex()`. A prefix
                // entry holds `'abc'` where the row holds `'abcdef'`, and a
                // point get has no residual predicate to notice, so a prefix
                // index must stay an IndexReader/IndexLookUp candidate.
                let declared_index_has_prefix = source_index
                    .read()
                    .columns
                    .iter_deref()
                    .any(|column| column.read().length != tidb_ranger::checker::UNSPECIFIED_LENGTH);
                let index_cols = resolved_index_prefix
                    .iter()
                    .map(|(column, _)| column.clone())
                    .collect::<Vec<_>>();
                let index_lengths = resolved_index_prefix
                    .iter()
                    .map(|(_, length)| *length)
                    .collect::<Vec<_>>();
                // Go `constructDS2IndexScanTask` takes the index-join probe's
                // template ranges and `chosenRemained` from
                // `indexJoinPathBuild`, never the ordinary detach.
                let index_join_probe = index_join_result
                    .as_ref()
                    .filter(|_| prop.index_join_prop.is_some());
                let detach = if index_join_probe.is_some() {
                    None
                } else if let Some(path) = filled_path {
                    // Go reads the path's own fields; the residual is
                    // `IndexFilters` then `TableFilters`, as Go's point get
                    // appends them.
                    Some(Detached::Path(path))
                } else if ds.pushed_down_conds.is_empty() || index_cols.is_empty() {
                    None
                } else {
                    match ctx.detach_index_range(&ds.pushed_down_conds, &index_cols, &index_lengths)
                    {
                        Ok(result) => Some(Detached::Fresh(result)),
                        Err(_) => None,
                    }
                };
                let ranges: tidb_ranger::types::SharedRanges = match index_join_probe {
                    Some(result) => result.core.ranges.clone().into(),
                    None => detach
                        .as_ref()
                        .map_or_else(|| tidb_ranger::points::full_range().into(), Detached::shared_ranges),
                };
                if detach
                    .as_ref()
                    .is_some_and(|result| result.ranges().is_empty())
                {
                    return Ok(empty_range_dual_task(ds, ctx));
                }
                let partial_order_match = partial_order
                    .and_then(|info| match_partial_order_property(ds, source_index, info));
                if partial_order.is_some() && partial_order_match.is_none() {
                    continue 'paths;
                }
                if ctx.partial_ordered_index_for_topn
                    && partial_order_match.is_some()
                    && path.forced
                    && !path.force_no_keep_order
                {
                    // Go skylinePruning marks the path before conversion, even
                    // if this candidate's single/double-read task is refused.
                    ctx.forced_partial_order_paths.insert(path_key);
                }
                // Go `buildDataSource2IndexScanByIndexJoinProp`: an index-join
                // probe keeps order only when `matchProperty` matches.
                let probe_order_match = (prop.index_join_prop.is_some() && ordered).then(|| {
                    index_path_matches_order(ds, source_index, prop, index_join_probe.is_none().then_some(&ranges))
                });
                // Go `getBestIndexJoinInnerTaskByProp`: this path bypasses
                // normal property enforcement, so an ordered parent such as
                // StreamAgg must not consume a probe task that cannot
                // preserve the required order.
                if probe_order_match.as_ref().is_some_and(|order_match| !order_match.matched()) {
                    continue 'paths;
                }
                let keep_order = match &probe_order_match {
                    Some(order_match) => order_match.matched(),
                    None => ordered || partial_order_match.is_some(),
                };
                // Go `constructDS2IndexScanTask`: a partitioned inner reader
                // cannot keep order for an index join.
                if keep_order
                    && prop.index_join_prop.is_some()
                    && !ds.partition_definition_ids().is_empty()
                {
                    continue 'paths;
                }
                // Go `convertToIndexScan` refuses a scan against an order
                // hint; `convertToPointGet`, tried first, does not look at it.
                let order_refused = (!keep_order && path.force_keep_order)
                    || (keep_order && path.force_no_keep_order);
                let order_match = if let Some(order_match) = probe_order_match {
                    if order_match.matched() { order_match } else { OrderMatch::NOT_MATCHED }
                } else if ordered {
                    let order_match = index_path_matches_order(
                        ds,
                        source_index,
                        prop,
                        index_join_probe.is_none().then_some(&ranges),
                    );
                    if !order_match.matched() {
                        continue 'paths;
                    }
                    order_match
                } else {
                    OrderMatch::NOT_MATCHED
                };
                // `convertToIndexScan`: a path that is NOT a single scan
                // reads the table rows back through an IndexLookUp double
                // read (`BuildIndexLookUpTask` at conversion) — the cop task
                // carries BOTH halves, exactly Go's shape.
                let single_scan = own_path
                    .and_then(|path| path.is_single_scan)
                    .unwrap_or_else(|| {
                        index_path_is_single_scan(
                            ds,
                            source_index,
                            ctx.opt_prefix_index_single_scan,
                        )
                    });
                // Go `skylinePruning` / `getIndexCandidate` (15c040c615d):
                // a partial index's `IS NOT NULL` predicate, whose column
                // nothing else reads, is guaranteed by index membership, so
                // the path is covered: a single scan over the reader schema
                // without that column and without its table filter. IndexJoin
                // and IndexMerge keep the shared path and its residual filter.
                let not_null_reader_schema = filled_path.and_then(|path| ds.not_null_index_schema(path));
                let single_scan = single_scan || not_null_reader_schema.is_some();
                // Go `convertToIndexScan`: a single-scan index read cannot
                // return the commit timestamp.
                if single_scan && accesses_extra_commit_ts_column(ds) {
                    continue 'paths;
                }
                // The two COP property kinds are disjoint: a covering index
                // is single-read, while a lookup is multi-read.
                // Refused after pruning, as for the table path above.
                let read_type_refused = prop.index_join_prop.is_none()
                    && ((prop.task_tp == TaskType::CopSingleRead && !single_scan)
                        || (cop_multi_read && single_scan));
                // Go `skylinePruning` keepIndex (`find_best_task.go:1812`):
                // an index path with no access conditions, no order match, no
                // force hint, and no single-scan coverage is pruned before
                // candidates are built. `PartialOrderInfo` is separate from
                // `SortItems`, so its successful prefix match must be tested
                // explicitly here.
                let access_conds_empty = detach
                    .as_ref()
                    .is_none_or(|detached| detached.access_conds().is_empty());
                if access_conds_empty
                    && prop.index_join_prop.is_none()
                    && prop.is_sort_item_empty()
                    && partial_order_match.is_none()
                    && !path.forced
                    && !single_scan
                    && not_null_reader_schema.is_none()
                {
                    continue 'paths;
                }
                let remained_conds: tidb_expr::expression::SharedConditions = match index_join_probe {
                    Some(result) => result.core.chosen_remained.clone().into(),
                    None => detach.as_ref().map_or_else(
                        || ds.pushed_down_conds.clone(),
                        |result| result.remained_conds().into(),
                    ),
                };
                // Go `GetOriginalPhysicalIndexScan`'s `AccessCondition:
                // path.AccessConds` -- the conditions the ranges came from, not
                // every pushed predicate -- which a plan-cache hit re-detaches
                // over `IdxCols` (`buildRangeForIndexScan`) and a correlated
                // read over each outer row (`rebuildIndexRanges`).
                let access_condition = detach
                    .as_ref()
                    .map_or_else(Vec::new, |result| result.access_conds().to_vec());
                // A point plan converted from this path rebuilds its point
                // ranges from the same source.
                // Only a point plan converted from this path keeps it.
                let index_range_rebuild = || {
                    (!access_condition.is_empty()).then(|| {
                        tidb_planner_core_operator_physicalop::range_rebuild::IndexRangeRebuild::new(
                            access_condition.clone(),
                            index_cols.clone(),
                            index_lengths.clone(),
                        )
                    })
                };
                let covered = |condition: &tidb_expr::expression::Expression| {
                    index_covers_condition(
                        ds,
                        source_index,
                        condition,
                        ctx.opt_prefix_index_single_scan,
                    )
                };
                if read_type_refused {
                    continue 'paths;
                }
                // Go draws the scan's id in `GetOriginalPhysicalIndexScan`, after
                // the point-get conversion below has declined.
                let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::with_id(
                    0,
                    "IndexScan",
                    ds.base.base.query_block_offset(),
                );
                // Go `GetOriginalPhysicalIndexScan`'s `InitSchema` over the
                // path's columns; an index-join probe's path is filled as
                // `fillIndexPath` fills it.
                let unfilled_path;
                let schema_path = match filled_owner {
                    Some(path) => path,
                    None => {
                        let mut full_idx_cols = ds.index_info_2_full_cols(source_index);
                        full_idx_cols.extend(resolved_index_prefix.iter().skip(source_index.read().columns.len()).cloned().map(Some));
                        unfilled_path = tidb_planner_util::path::AccessPath {
                            index: Some(source_index.clone()),
                            idx_cols: resolved_index_prefix.to_vec(),
                            full_idx_cols: Some(full_idx_cols),
                            ..Default::default()
                        };
                        &unfilled_path
                    }
                };
                let mut index_schema = super::index_merge_union::index_scan_schema(
                    ds, source_index, schema_path, ctx, !single_scan, not_null_reader_schema.as_ref(),
                )?;
                // Go `convertToIndexScan` (`find_best_task.go:2692`): a
                // keep-order lookup on a dynamically pruned partitioned table
                // reads each index entry's partition id too
                // (`AddExtraPhysTblIDColumn`), on both halves of the lookup,
                // so the reader can route the handles and merge the
                // partitions; a global index already carries it.
                let keeps_phys_tbl_id = keep_order
                    && !single_scan
                    && !ds.partition_definition_ids().is_empty()
                    && ds.dynamic_partition_access.is_some();
                let mut index_columns = super::index_merge_union::data_source_column_infos(ds);
                if keeps_phys_tbl_id && !source_index.read().global {
                    add_extra_phys_tbl_id_column(ctx, &mut index_columns, &mut index_schema);
                }
                // Go `is.SetNoncacheableReason(path.NoncacheableReason)`.
                let noncacheable_reason = own_path
                    .and_then(|path| path.noncacheable_reason.clone());
                if let Some(reason) = &noncacheable_reason {
                    base.base.set_noncacheable_reason(reason.clone());
                }
                base.base.set_schema(Some(tidb_expr::schema::Schema::new(index_schema)));
                // Go `tryConvertToPointGet`: a complete non-NULL point range
                // on a unique index is a complete root point plan, not an
                // IndexReader/IndexLookUp candidate. Residual conditions stay
                // as the ordinary root Selection above it.
                if prop.index_join_prop.is_none()
                    && ctx.enable_point_get_conversion
                    // Go `convertToPointGet`: `metadef.IsMemDB(ds.DBName.L)`.
                    && !tidb_metadef::is_mem_db(&tidb_hack::go_to_lower_cow(&ds.db_name))
                    && is_point_get_convertable_schema(ds, ranges.len() == 1)
                    && order_match.allows_point_get(ranges.len())
                    // Go `convertToPointGet`: a partitioned table converts
                    // one range (the executor routes the key to its
                    // partition, a global index carries it), and a batch
                    // only under static pruning on a HASH/KEY column -- a
                    // global index is no exception.
                    && ds.table_info.as_ref().is_none_or(|table| {
                        crate::point_get_plan::partitioned_batch_point_get_allowed(
                            &table.read(),
                            ranges.len(),
                            ds.dynamic_partition_access.is_some(),
                        )
                    })
                    && source_index.read().unique
                    && !declared_index_has_prefix
                    && declared_index_prefix_complete
                    && !ranges.is_empty()
                    && ranges.iter().all(|range| {
                        range.is_point_non_nullable()
                            && range.high_val.len() == source_index.read().columns.len()
                    })
                {
                    let mut point_base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
                        ctx.allocator,
                        if ranges.len() == 1 {
                            "Point_Get"
                        } else {
                            "Batch_Point_Get"
                        },
                        ds.base.base.query_block_offset(),
                    );
                    if let Some(reason) = &noncacheable_reason {
                        point_base.base.set_noncacheable_reason(reason.clone());
                    }
                    // Go `PointGetPlan.Init` / `BatchPointGetPlan.Init`:
                    // `ExpandVirtualColumn` adds a virtual column's dependencies.
                    point_base.base.set_schema(ds.base.base.schema().cloned().map(|mut schema| {
                        tidb_planner_core_operator_physicalop::task::expand_virtual_column_schema(&mut schema);
                        schema
                    }));
                    let access_rows = own_path
                        .and_then(|path| path.count_after_access())
                        .unwrap_or(ranges.len() as f64)
                        .min(ranges.len() as f64);
                    point_base.base.set_stats(
                        ds.table_stats
                            .as_ref()
                            .or_else(|| ds.base.base.stats_info())
                            .map(|stats| stats.scale_by_expect_cnt(access_rows, ctx.skew_ratio)),
                    );
                    ctx.skip_over_optimized_point_get(
                        detach
                            .as_ref()
                            .map_or(&[][..], |result| result.access_conds()),
                        ranges.first().map_or(0, |range| range.low_val.len()),
                        ranges.len(),
                    );
                    let index_range_rebuild = index_range_rebuild();
                    let mut point = if ranges.len() == 1 {
                        PhysicalPlan::PointGet(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PointGetPlan {
                            masking_exprs: None,
                            base: point_base,
                            tbl_info: ds.table_info.clone(),
                            table_id: ds.physical_table_id,
                            // Go `PointGetPlan.PartitionNames`: a global index
                            // applies them to the partition its entry records.
                            partition: (!ds.partition_names.is_empty()
                                || (!ds.partition_definition_ids().is_empty()
                                    && ds.physical_table_id == ds.table_id()))
                                .then(|| tidb_planner_core_operator_physicalop::PointGetPartition {
                                    names: ds.partition_names.clone(),
                                    partition_idx: None,
                                }),
                            index_id: Some(source_index.read().id),
                            access_cols: Some(if single_scan {
                                std::sync::Arc::new(index_cols)
                            } else {
                                ds.table_columns.clone()
                            }),
                            ranges: ranges.to_vec(),
                            range_rebuild: index_range_rebuild
                                .clone()
                                .map(tidb_planner_core_operator_physicalop::range_rebuild::PointRangeRebuild::Index),
                            lock: false,
                            select_lock: None,
                            exec_memo: Default::default(),
                        }))
                    } else {
                        PhysicalPlan::BatchPointGet(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::BatchPointGetPlan {
                            masking_exprs: None,
                            exec_memo: Default::default(),
                            base: point_base,
                            table_id: ds.physical_table_id,
                            index_id: Some(source_index.read().id),
                            access_cols: Some(if single_scan {
                                std::sync::Arc::new(index_cols)
                            } else {
                                ds.table_columns.clone()
                            }),
                            ranges: ranges_of_single_partition(
                                ds,
                                ds.physical_table_id,
                                ranges.to_vec(),
                                tidb_planner_core_operator_physicalop::enforce::get_expr_ctx(ctx.mpp_warning_sink),
                                |_| source_index.read().columns.iter_deref().map(|column| column.read().offset as usize).collect(),
                            ),
                            unsigned_handle: false,
                            partition_ids: None,
                            partition_names: ds.partition_names.clone(),
                            range_rebuild: index_range_rebuild
                                .clone()
                                .map(tidb_planner_core_operator_physicalop::range_rebuild::PointRangeRebuild::Index),
                            keep_order,
                            desc,
                            select_lock: None,
                            lock: false,
                        }))
                    };
                    if !remained_conds.is_empty() {
                        let mut selection_base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
                            ctx.allocator,
                            "Selection",
                            ds.base.base.query_block_offset(),
                        );
                        // Go's Selection reports its child's (expanded) schema.
                        selection_base.base.set_schema_shared(point.schema_shared().cloned());
                        selection_base
                            .base
                            .set_stats(ds.base.base.stats_info().cloned().map(|stats| {
                                stats.scale_by_expect_cnt(prop.expected_cnt, ctx.skew_ratio)
                            }));
                        selection_base.set_children(vec![point]);
                        point = PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalSelection {
                            base: selection_base,
                            conditions: remained_conds,
                            // Go sets `FromDataSource` only on `RootTaskConds`' selection.
                            from_data_source: false,
                        }));
                    }
                    let mut root = tidb_planner_core_operator_physicalop::task::RootTask::default();
                    root.set_plan(point);
                    break 'index_path Task::Root(root);
                }
                if skipped_by_store_hint || order_refused {
                    continue 'paths;
                }
                base.base.set_id(ctx.allocator.alloc());
                let table_stats = ds
                    .table_stats
                    .clone()
                    .or_else(|| ds.base.base.stats_info().cloned());
                let mut count_after_access = table_stats.as_ref().map(|stats| stats.row_count());
                let ranges_include_appended_handle =
                    resolved_index_prefix.len() > source_index.read().columns.len()
                        && ranges.iter().any(|range| {
                            range.low_val.len() > source_index.read().columns.len()
                                || range.high_val.len() > source_index.read().columns.len()
                        });
                if detach.is_some() {
                    count_after_access = own_path
                        .and_then(|path| path.count_after_access())
                        .or_else(|| {
                            let base_stats = table_stats.as_ref()?;
                            // Go `deriveIndexPathStats` trims the signed handle
                            // appended by `fillIndexPath` back to the declared
                            // index columns before estimating CountAfterAccess.
                            // The handle remains in `ranges` for execution.
                            let estimate_ranges =
                                if resolved_index_prefix.len() > source_index.read().columns.len() {
                                    ranges
                                        .iter()
                                        .cloned()
                                        .map(|mut range| {
                                            range.low_val.truncate(source_index.read().columns.len());
                                            range.high_val.truncate(source_index.read().columns.len());
                                            range.collators.truncate(source_index.read().columns.len());
                                            range
                                        })
                                        .collect()
                                } else {
                                    ranges.clone()
                                };
                            Some(tidb_planner_cardinality::ranger_stats_bridge::get_pseudo_row_count_by_index_ranges(
                                &estimate_ranges,
                                base_stats.row_count(),
                            ))
                        });
                }
                if let (Some(count), Some(ds_stats), Some(base_stats)) = (
                    count_after_access.as_mut(),
                    ds.base.base.stats_info(),
                    table_stats.as_ref(),
                ) {
                    // Filled ordinary paths were adjusted during logical derivation.
                    // Runtime probes and unfilled sources retain this fallback.
                    let logically_adjusted = filled_path.is_some()
                        && own_path
                            .is_some_and(|path| path.row_estimate.is_some());
                    if !logically_adjusted
                        && *count + tidb_planner_core_cost::TOLERANCE_FACTOR < ds_stats.row_count()
                    {
                        if ranges_include_appended_handle {
                            // Go's `adjustCountAfterAccess` aligns estimates that
                            // already credit appended-handle predicates to the
                            // datasource row count without applying the generic
                            // SelectionFactor penalty a second time.
                            *count = ds_stats.row_count();
                        } else {
                            *count = (ds_stats.row_count()
                                / tidb_planner_core_cost::SELECTION_FACTOR)
                                .min(base_stats.row_count());
                        }
                    }
                }
                // Go `GetOriginalPhysicalIndexScan` calls
                // `AdjustRowCountForIndexScanByLimit` before pricing the
                // scan. With pseudo statistics its cross-estimation arm
                // reduces to the uniform estimate below; residual filters on
                // an ordering index then add the session's risk ratio. The
                // missing adjustment made an ordered LIMIT price the whole
                // index, so Rust chose `TopN -> TableReader` where Go chooses
                // the bounded IndexLookUp path.
                if let (Some(count), Some(ds_stats)) =
                    (count_after_access.as_mut(), ds.base.base.stats_info())
                {
                    let ignore_expected_count = ignore_index_scan_expected_count(
                        ctx.ordering_index_selectivity_threshold,
                        access_path_min_selectivity,
                        !remained_conds.is_empty(),
                    );
                    if (keep_order || prop.is_sort_item_empty())
                        && prop.expected_cnt < ds_stats.row_count()
                        && *count > 0.0
                        && !ignore_expected_count
                    {
                        *count = adjust_index_scan_count_by_expected(
                            *count,
                            prop.expected_cnt,
                            ds_stats.row_count(),
                            !remained_conds.is_empty(),
                            ctx.ordering_index_selectivity_ratio,
                        );
                    }
                }
                let stats = table_stats.as_ref().map(|stats| {
                    stats.scale_by_expect_cnt(
                        count_after_access.unwrap_or_else(|| stats.row_count()),
                        ctx.skew_ratio,
                    )
                });
                // Go `constructDS2IndexScanTask` keeps TWO counts apart: the
                // IndexScan carries `tmpPath.CountAfterAccess` (the static
                // access estimate), while the pushed-down Selection and the
                // lookup's table side carry `finalStats`/`CountAfterIndex`,
                // the per-outer-row runtime count.
                // Go splitIndexFilterConditions uses the same handle/full-column
                // coverage as IsSingleScan, including appended primary-key columns.
                let (index_filters, table_filters) = filled_path.map_or_else(
                    || {
                        let (index_filters, table_filters): (Vec<_>, Vec<_>) = remained_conds.into_iter().partition(covered);
                        (index_filters.into(), table_filters.into())
                    },
                    |path| (path.index_filters.clone(), path.table_filters.clone()),
                );
                // Go `getIndexCandidate`: the covered path's `TableFilters`
                // are nil -- index membership guarantees the only one.
                let table_filters = if not_null_reader_schema.is_some() { Default::default() } else { table_filters };
                // Go `constructDS2IndexScanTask` sets the scan to
                // `tmpPath.CountAfterAccess`, which for a runtime probe is the
                // per-outer-row count divided by the residual index-filter
                // selectivity; the static access estimate is used otherwise.
                let runtime_counts = prop.index_join_prop.as_ref().zip(index_join_probe).map(|(runtime, probe)| {
                    // "the estimated row count of the IndexScan should be no
                    // larger than (total row count / NDV of join key
                    // columns)": only the join-key columns that are not a
                    // prefix column count.
                    tidb_variable::relevant_opt::record_relevant_opt_fix(tidb_fixcontrol::FIX_44855, "OFF");
                    let upper_bound = if ctx.index_join_row_count_upper_bound {
                        let used_columns = probe
                            .core
                            .idx_off2_key_off
                            .iter()
                            .enumerate()
                            .filter(|(_, key_off)| **key_off >= 0)
                            .filter_map(|(idx_offset, _)| match probe.full_idx_cols.get(idx_offset) {
                                Some(Some((column, length)))
                                    if *length == tidb_datatype::UNSPECIFIED_LENGTH =>
                                {
                                    Some(column.unique_id)
                                }
                                _ => None,
                            })
                            .collect::<Vec<_>>();
                        table_stats.as_ref().and_then(|stats| {
                            let ndv = stats.hist_coll()?.ndv_lower_bound(&used_columns)?;
                            (ndv > 0).then(|| stats.row_count() / ndv as f64)
                        }).filter(|bound| *bound > 0.0)
                    } else {
                        None
                    };
                    let max_one_row = probe.max_one_row;
                    let cap = |count: f64| {
                        let count = upper_bound.map_or(count, |bound| count.min(bound));
                        if max_one_row { count.min(1.0) } else { count }
                    };
                    let record_used_item =
                        |item_id, is_index| ds.record_used_item(ctx.used_stats_recorder, item_id, is_index);
                    let selectivity = |filters: &[tidb_expr::expression::Expression]| {
                        if filters.is_empty() {
                            return 1.0;
                        }
                        table_stats.as_ref().and_then(|stats| {
                            crate::stats::analyzed_filter_selectivity_in(
                                stats, filters, &ctx.access_path_derivation_context(), None, Some(&record_used_item),
                            )
                        }).filter(|ratio| *ratio > 0.0)
                            .unwrap_or(tidb_planner_core_cost::SELECTION_FACTOR)
                    };
                    let final_rows = cap(runtime.avg_inner_row_count);
                    let mut index_rows = cap(final_rows / selectivity(&table_filters));
                    let mut access_rows = cap(index_rows / selectivity(&index_filters));
                    // The ranges only encode the join keys this path can use;
                    // equality conditions on the remaining join keys are
                    // evaluated at the join, so the scan reads at least the
                    // rows matching the used prefix.
                    let access_rows_floor = index_join_probe_access_rows_floor(ds, runtime, Some(probe), ctx);
                    if !max_one_row && access_rows_floor > access_rows {
                        let scale = if access_rows > 0.0 { index_rows / access_rows } else { 1.0 };
                        access_rows = access_rows_floor;
                        index_rows = access_rows_floor * scale;
                    }
                    let scale = |rows| table_stats.as_ref()
                        .map(|stats| stats.scale_by_expect_cnt(rows, ctx.skew_ratio))
                        .unwrap_or_else(|| tidb_planner_property::stats_info::StatsInfo::new(rows, []));
                    // Go `addPushedDownSelection4PhysicalIndexScan`: the index
                    // Selection is the scan's (possibly table-capped) row count
                    // times `CountAfterIndex / CountAfterAccess`, both RAW
                    // counts, so a probe estimate above the table's row count
                    // still loses the index filters' selectivity.
                    let index_filter_ratio = if access_rows > 0.0 { index_rows / access_rows } else { 0.0 };
                    (scale(final_rows), scale(index_rows), scale(access_rows), index_filter_ratio)
                });
                let runtime_final_stats = runtime_counts.as_ref().map(|counts| counts.0.clone());
                let scan_stats = runtime_counts
                    .as_ref()
                    .map(|counts| counts.2.clone())
                    .or(stats.clone());
                let runtime_index_selection_stats = runtime_counts
                    .as_ref()
                    .zip(scan_stats.as_ref())
                    .map(|(counts, scan_stats)| {
                        let count = scan_stats.row_count() * counts.3;
                        table_stats
                            .as_ref()
                            .map(|stats| stats.scale_by_expect_cnt(count, ctx.skew_ratio))
                            .unwrap_or_else(|| tidb_planner_property::stats_info::StatsInfo::new(count, []))
                    });
                base.base.set_stats(scan_stats.clone());
                // Go `getPlanCostVer24PhysicalIndexScan` prices the scan's own
                // physical schema (`InitSchema`): every index column -- a
                // pruned one as a fresh column without statistics -- then the
                // common handle, the retained handle, or for a double read a
                // fresh `_tidb_rowid`. A secondary index over a three-column
                // common handle therefore prices seven slots, duplicates
                // included.
                let cost_columns = base
                    .base
                    .schema()
                    .map(|schema| schema.columns.clone())
                    .unwrap_or_default();
                let scan = PhysicalPlan::IndexScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalIndexScan {
                    // Go `UsedStatsInfo = GetUsedStatsInfo(false).GetUsedInfo(id)`.
                    used_stats_info: ctx.used_stats_recorder.and_then(|recorder| recorder.used_info(ds.physical_table_id)),
                    base,
                    // Go `constructDS2IndexScanTask`'s `rangeInfo`.
                    range_info: index_join_probe.map(|probe| probe.range_info.clone()).unwrap_or_default(),
                    table: ds.table_info.clone(),
                    index: Some(source_index.clone()),
                    columns: index_columns,
                    // Go `InitSchema`'s `p.NeedCommonHandle = p.Table.IsCommonHandle`.
                    need_common_handle: ds.is_common_handle(),
                    physical_table_id: ds.physical_table_id,
                    is_partition: ds.partition_def_idx.is_some(),
                    tbl_col_hists: ds.tbl_col_hists.clone(),
                    table_as_name: ds.table_as_name.clone(),
                    dynamic_partition_access: ds.dynamic_partition_access.clone(),
                    cost_columns,
                    // Go `is.DataSourceSchema = candidate.notNullIndexReaderSchema`
                    // (15c040c615d).
                    data_source_schema: not_null_reader_schema
                        .clone()
                        .or_else(|| ds.base.base.schema().cloned())
                        .map(Box::new),
                    index_id: source_index.read().id,
                    index_name: source_index.read().name.original().to_owned(),
                    keep_order,
                    desc,
                    ranges: ranges.clone(),
                    group_by_col_idxs: order_match.group_by_col_idxs.clone(),
                    grouped_ranges: order_match.grouped_ranges.clone(),
                    // Go `convertToIndexScan`: "keep order between partitions
                    // (only required for a local index)" and "between range
                    // groups" both add the sort items the reader merges by.
                    by_items: if keep_order
                        && ((!ds.partition_definition_ids().is_empty() && !source_index.read().global)
                            || order_match.result
                                == tidb_planner_property::PhysicalPropMatchResult::MatchedNeedMergeSort)
                    {
                        let sort_items = prop.get_sort_items_for_keep_order();
                        let mut by_items = sort_items_to_by_items(&sort_items);
                        if !single_scan && prop.partial_order_info.is_none() {
                            // IndexLookUp merges index-side rows, so use the
                            // actual full-length columns `matchProperty`
                            // selected. IndexReader merges output rows;
                            // partial-order plans use the original keys,
                            // which may be prefixes.
                            debug_assert_eq!(order_match.matched_cols.len(), by_items.len());
                            for (by_item, column) in by_items.iter_mut().zip(&order_match.matched_cols) {
                                by_item.expr = tidb_expr::expression::Expression::Column(column.clone());
                            }
                        }
                        by_items
                    } else {
                        Vec::new()
                    },
                    // Go's index-join inner scan (`constructDS2IndexScanTask`)
                    // carries no `AccessCondition`; the join owns its ranges.
                    access_condition: if prop.index_join_prop.is_some() {
                        Default::default()
                    } else {
                        access_condition.into()
                    },
                    idx_cols: index_cols.clone(),
                    idx_col_lens: index_lengths.clone(),
                    covering_ranges: Vec::new(),
                    tikv_pushdown: None,
                    db_name: ds.db_name.clone(),
                    is_temporary: ds.is_temporary(),
                    prop: Some(Box::new(prop.clone())),
                    pk_is_handle_col: ds.pk_is_handle().then(|| ds.handle_cols.first().cloned()).flatten(),
                    skip_scan: false,
                    skip_scan_prefix_column_count: 0,
                    skip_scan_hinted: false,
                }));
                let (index_filters, mut large_in_lists) = keep_large_in_lists(prop, index_filters);
                let (table_filters, large_in_lists_of_table) = keep_large_in_lists(prop, table_filters);
                large_in_lists.extend(large_in_lists_of_table);
                let (table_filters, mut virtual_table_filters) =
                    tidb_planner_core_operator_physicalop::pushdown::split_virtual_column_filters(table_filters);
                // Go `addPushedDownSelection4PhysicalIndexScan` splits only the
                // TABLE filters by virtual column; the index filters go
                // through `PushDownExprs` alone.
                // One `util.GetPushDownCtx` reports both splits' refusals.
                let report = tidb_planner_core_operator_physicalop::enforce::push_down_reporter(ctx.mpp_warning_sink);
                let (index_filters, mut rejected_index_filters) = tidb_planner_core_operator_physicalop::pushdown::split_pushable_filters(
                    index_filters, tidb_kv::store_type::StoreType::TiKv,
                    &ctx.expr_pushdown_blacklist, &report,
                );
                let (table_filters, rejected_table_filters) = if single_scan {
                    (Default::default(), table_filters.into())
                } else {
                    tidb_planner_core_operator_physicalop::pushdown::split_scan_filters(table_filters,
                        tidb_kv::store_type::StoreType::TiKv, &ctx.expr_pushdown_blacklist, &report)
                };
                let has_root_filters = !virtual_table_filters.is_empty()
                    || !rejected_index_filters.is_empty() || !rejected_table_filters.is_empty();
                // Go `convertToIndexScan` builds the lookup's table side
                // before `addPushedDownSelection4PhysicalIndexScan` adds the
                // global index's partition filter.
                let table_base = (!single_scan).then(|| {
                    tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
                        ctx.allocator,
                        "TableScan",
                        ds.base.base.query_block_offset(),
                    )
                });
                let global_partition_filter =
                    add_selection_condition_for_global_index(ctx.allocator, ds, source_index, scan.schema());
                // Go `(*CopTask).finishIndexPlan`: the lookup's table side
                // takes the INDEX PLAN's stats -- the index Selection's when
                // one exists, else the scan's.
                let runtime_table_side_stats =
                    if index_filters.is_empty() && global_partition_filter.is_none() {
                        runtime_counts.as_ref().and(scan_stats.clone())
                    } else {
                        runtime_index_selection_stats.clone()
                    };
                let (mut table_side, mut root_task_conds) = match table_base {
                    // A condition that is not covered by the index key (for
                    // example an unsigned integer handle predicate) remains
                    // above the covering IndexReader as Go's
                    // `CopTask.RootTaskConds`; it must never disappear merely
                    // because no table probe is required.
                    None => (None, rejected_table_filters.clone()),
                    // Go `convertToIndexScan` builds the lookup's table side
                    // over the source's schema and stats.
                    Some(mut table_base) => {
                        table_base
                            .base
                            .set_stats(runtime_table_side_stats.clone().or_else(|| {
                                scan.base().base.stats_info().cloned().map(|stats| {
                                    // Go `convertToIndexScan`:
                                    // `ts.SetStats(&property.StatsInfo{StatsVersion:
                                    // ds.TableStats.StatsVersion})` — the table
                                    // side carries the TABLE stats' VERSION (the
                                    // row counts are filled from the index plan
                                    // in `(*copTask).finishIndexPlan`). Inheriting
                                    // the cop Limit's fresh stats verbatim left
                                    // the pseudo version on an analyzed table.
                                    let version = ds
                                        .table_stats
                                        .as_ref()
                                        .map(|table_stats| table_stats.stats_version())
                                        .or_else(|| {
                                            ds.base
                                                .base
                                                .stats_info()
                                                .map(|ds_stats| ds_stats.stats_version())
                                        });
                                    if let Some(version) = version {
                                        stats.with_stats_version(version)
                                    } else {
                                        stats
                                    }
                                })
                            }));
                        table_base.base.set_schema_shared(ds.base.base.schema_shared().cloned());
                        let table_scan = PhysicalPlan::TableScan(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableScan {
                            // Go `UsedStatsInfo = GetUsedStatsInfo(false).GetUsedInfo(id)`.
                            used_stats_info: ctx.used_stats_recorder.and_then(|recorder| recorder.used_info(ds.physical_table_id)),
                            handle_idx: Vec::new(),
                            range_info: String::new(),
                            table: ds.table_info.clone(),
                            columns: ds.columns.clone(),
                            is_mpp_or_batch_cop: false,
                            by_items: Vec::new(),
                            group_by_col_idxs: Vec::new(),
                            grouped_ranges: Vec::new(),
                            base: table_base,
                            physical_table_id: ds.physical_table_id,
                            is_partition: ds.partition_def_idx.is_some(),
                            tbl_col_hists: ds.tbl_col_hists.clone(),
                            table_as_name: ds.table_as_name.clone(),
                            dynamic_partition_access: ds.dynamic_partition_access.clone(),
                            tbl_cols: ds.table_columns.clone(),
                            store_type: tidb_kv::store_type::StoreType::TiKv,
                            keep_order: false,
                            desc: false,
                            // The lookup's table side reads BY HANDLE from
                            // the index rows, not by its own ranges.
                            ranges: tidb_ranger::types::Ranges::new().into(),
                            access_condition: Default::default(),
                            table_scan_penalty: ds.table_scan_penalty_input(),
                            tikv_pushdown: None,
                            db_name: ds.db_name.clone(),
                            table_name: ds.table_name(),
                            handle_cols: data_source_handle_cols(ds),
                            is_temporary: ds.is_temporary(),
                            prop: None,
                            plan_part_info: None,
                            filter_condition: Default::default(),
                            late_materialization_filter_condition: Vec::new(),
                            late_materialization_selectivity: 0.0,
                            used_columnar_indexes: Vec::new(),
                            resolved_descriptor: Some(
                                tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableDescriptor::new(
                                    ds.physical_table_id,
                                    !ds.common_handle_cols.is_empty(),
                                    tidb_planner_core_operator_logicalop::data_source_paths::ResolvedTableScanKind::RowId,
                                    tidb_planner_core_operator_logicalop::data_source_paths::TableScanExplainIdSuffix::IncludePlanId,
                                ),
                            ),
                            skip_scan: false,
                            skip_scan_prefix_column_count: 0,
                            skip_scan_hinted: false,
                        }));
                        (Some(Box::new(table_scan)), rejected_table_filters)
                    }
                };
                // Go records virtual table predicates first, then rejected
                // index predicates, then the remaining rejected table predicates.
                virtual_table_filters.append(&mut rejected_index_filters);
                virtual_table_filters.extend(root_task_conds);
                large_in_lists.extend(virtual_table_filters);
                root_task_conds = large_in_lists;
                let index_plan = if index_filters.is_empty() && global_partition_filter.is_none() {
                    scan
                } else {
                    let mut selection_base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
                        ctx.allocator,
                        "Selection",
                        ds.base.base.query_block_offset(),
                    );
                    selection_base
                        .base
                        .set_schema_shared(scan.schema_shared().cloned());
                    selection_base.base.set_stats(
                        if let Some(runtime_stats) = &runtime_index_selection_stats {
                            Some(runtime_stats.clone())
                        } else if let Some(count_after_index) =
                            filled_path.and_then(|path| path.count_after_index)
                        {
                            let access_rows = own_path
                                .and_then(|path| path.count_after_access())
                                .unwrap_or(0.0);
                            let selectivity = if access_rows > 0.0 {
                                count_after_index / access_rows
                            } else {
                                0.0
                            };
                            scan_stats
                                .as_ref()
                                .map(|stats| stats.scale(selectivity, ctx.skew_ratio))
                        } else if table_filters.is_empty() {
                            // Go `addPushedDownSelection4PhysicalIndexScan`
                            // (`find_best_task.go:2762`): count =
                            // is.StatsInfo().RowCount x (path.CountAfterIndex
                            // / path.CountAfterAccess), then
                            // `ds.TableStats.ScaleByExpectCnt(count)`. The
                            // ratio IS the histogram selectivity of the index
                            // filters, so derive it from the analyzed profile
                            // instead of keeping the raw DataSource profile.
                            let selectivity = ds
                                .table_stats
                                .as_ref()
                                .and_then(|table_stats| {
                                    crate::stats::analyzed_filter_selectivity(
                                        table_stats,
                                        &index_filters,
                                    )
                                })
                                .filter(|value| *value > 0.0);
                            let count = scan_stats
                                .as_ref()
                                .map(tidb_planner_property::stats_info::StatsInfo::row_count)
                                .zip(selectivity)
                                .map(|(rows, selectivity)| rows * selectivity);
                            match count {
                                Some(count) => ds
                                    .table_stats
                                    .as_ref()
                                    .map(|table_stats| {
                                        table_stats.scale_by_expect_cnt(count, ctx.skew_ratio)
                                    })
                                    .or_else(|| Some(tidb_planner_property::stats_info::StatsInfo::new(count, []))),
                                None => stats.clone(),
                            }
                        } else {
                            stats.clone()
                        },
                    );
                    selection_base.set_children(vec![scan]);
                    PhysicalPlan::Selection(tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalSelection {
                        base: selection_base,
                        conditions: index_filters
                            .into_iter()
                            .chain(global_partition_filter)
                            .collect(),
                        // Go sets `FromDataSource` only on `RootTaskConds`' selection.
                        from_data_source: false,
                    }))
                };
                // Go `convertToIndexScan` (`find_best_task.go:2652`): on a
                // double read over a common-handle table, every handle
                // column the DataSource schema lacks is appended to the table
                // scan's schema and `cop.NeedExtraProj` is set, so the reader
                // returns the handle too and a Projection above it restores
                // `ds.Schema()`.
                let mut common_handle_proj = false;
                if !ds.common_handle_cols.is_empty() {
                    if let Some(table_plan) = table_side.as_deref_mut() {
                        if let Some(schema_shared) = table_plan.base_mut().base.schema_shared() {
                            let mut schema = schema_shared.as_ref().clone();
                            let ds_schema = ds.base.base.schema().cloned().unwrap_or_default();
                            let mut infos = Vec::new();
                            for column in &ds.common_handle_cols {
                                if ds_schema.column_index(column) < 0 {
                                    schema.columns.push(column.clone());
                                    infos.push(tidb_model::GoShared::new(column.to_info()));
                                    common_handle_proj = true;
                                }
                            }
                            if common_handle_proj {
                                table_plan.base_mut().base.set_schema(Some(schema));
                                if let PhysicalPlan::TableScan(ts) = table_plan {
                                    ts.columns.extend(infos);
                                }
                            }
                        }
                    }
                }
                // Go `convertToIndexScan` (`find_best_task.go:2665`): a
                // keep-order read on a non-common-handle table takes its
                // handle from the table side (`AppendExtraHandleCol`), and a
                // newly appended `_tidb_rowid` is projected back away above
                // the reader (`cop.NeedExtraProj`, `cop.OriginSchema =
                // ds.Schema()`).
                let mut extra_handle_col = None;
                let mut extra_handle_proj = false;
                if keep_order && ds.common_handle_cols.is_empty() {
                    if let Some(PhysicalPlan::TableScan(ts)) = table_side.as_deref_mut() {
                        let next_id = ts
                            .base
                            .base
                            .schema()
                            .map_or(0, |schema| schema.columns.iter().map(|column| column.unique_id).max().unwrap_or(0))
                            + 1;
                        let (column, is_new) = ts.append_extra_handle_col(&ds.handle_cols, || {
                            let mut extra = tidb_expr::column::Column::new(
                                ctx.column_ids.map(|ids| ids.alloc()).unwrap_or(next_id),
                                tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong).with_flags(
                                    tidb_datatype::FieldTypeFlags::NOT_NULL | tidb_datatype::FieldTypeFlags::PRI_KEY,
                                ),
                            );
                            extra.id = tidb_planner_core_operator_logicalop::data_source::EXTRA_HANDLE_ID;
                            extra.orig_name = "_tidb_rowid".into();
                            extra
                        });
                        extra_handle_col = Some(column);
                        extra_handle_proj = is_new;
                    }
                }
                // Go `convertToIndexScan` (`find_best_task.go:2692`):
                // `AddExtraPhysTblIDColumn` on the table side, after the
                // handle.
                let mut extra_phys_tbl_id_proj = false;
                if keeps_phys_tbl_id {
                    if let Some(PhysicalPlan::TableScan(ts)) = table_side.as_deref_mut() {
                        let mut schema = ts.base.base.schema().cloned().unwrap_or_default();
                        extra_phys_tbl_id_proj = add_extra_phys_tbl_id_column(ctx, &mut ts.columns, &mut schema.columns);
                        ts.base.base.set_schema(Some(schema));
                    }
                }
                let mut cop = tidb_planner_core_operator_physicalop::task::CopTask {
                    phys_plan_part_info: Some(std::sync::Arc::clone(&phys_plan_part_info)),
                    index_plan: Some(Box::new(index_plan)),
                    table_plan: table_side,
                    extra_handle_col,
                    need_extra_proj: extra_handle_proj
                        || extra_phys_tbl_id_proj
                        || common_handle_proj,
                    origin_schema: (extra_handle_proj
                        || extra_phys_tbl_id_proj
                        || common_handle_proj)
                        .then(|| ds.base.base.schema().cloned())
                        .flatten(),
                    common_handle_cols: ds.common_handle_cols.clone(),
                    index_lookup_push_down_by: if single_scan {
                        tidb_planner_util::path::IndexLookUpPushDownByType::None
                    } else {
                        path.index_lookup_push_down_by
                    },
                    stats_context: ctx.task_stats_context(ds, &root_task_conds),
                    root_task_conds,
                    index_plan_finished: false,
                    keep_order,
                    expect_cnt: prop.expected_cnt as u64,
                    index_join_info: match (&prop.index_join_prop, index_join_probe) {
                        (Some(runtime), Some(probe)) => Some(Box::new(index_join_info_from_result(
                            ds,
                            probe,
                            runtime,
                            Some(source_index.read().id),
                        ))),
                        (Some(_), None) => continue 'paths,
                        (None, _) => None,
                    },
                    partial_order_match_result: partial_order_match,
                    ..tidb_planner_core_operator_physicalop::task::CopTask::default()
                };
                // Go finishes the index phase before building the table
                // Selection: its input rows are the completed index plan's
                // output, including any retained index-side filters.
                if !single_scan && !table_filters.is_empty() {
                    cop.finish_index_plan();
                    let table_scan = cop.table_plan.take().expect("lookup has a table scan");
                    let mut selection_base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(
                        ctx.allocator, "Selection", ds.base.base.query_block_offset(),
                    );
                    selection_base.base.set_schema_shared(table_scan.schema_shared().cloned());
                    selection_base.base.set_stats(if has_root_filters {
                        ctx.pushed_filter_stats(ds, table_scan.stats_info(), &table_filters)
                    } else {
                        runtime_final_stats.clone().or_else(|| {
                            ds.base.base.stats_info().map(|stats| {
                                stats.scale_by_expect_cnt(prop.expected_cnt, ctx.skew_ratio)
                            })
                        })
                    });
                    selection_base.set_children(vec![*table_scan]);
                    cop.table_plan = Some(Box::new(PhysicalPlan::Selection(
                        tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalSelection {
                            base: selection_base,
                            conditions: table_filters.into(),
                            // Go sets `FromDataSource` only on `RootTaskConds`' selection.
                            from_data_source: false,
                        }),
                    )));
                }
                Task::Cop(Box::new(cop))
            }
        };
        let mut cop = cop;
        // Go `convertToIndexScan` / `convertToTableScan`:
        // `applySkipScanToCopTask`, before the reader inherits the scan's
        // statistics.
        if let Some(ndv) = skip_scan_ndv {
            let applied = match &mut cop {
                Task::Cop(cop) => super::skip_scan::apply_skip_scan_to_cop_task(prop.sort_items.len(), ndv, skip_scan_hinted, cop),
                _ => false,
            };
            if !applied {
                continue 'paths;
            }
        }
        let cur = if cop_answer {
            cop
        } else {
            cop.convert_to_root_task_in(ctx.allocator, ctx.expression_evaluator)?
        };
        if prop.index_join_prop.is_none() {
            ordinary_candidates.push(cur);
            continue;
        }
        if compare_task_cost(ctx.coster, &cur, &best)? {
            best = cur;
        }
    }
    // The survivors of `skylinePruning` and its preferRange filter were
    // fixed by `prepare_access_paths`.
    for cur in ordinary_candidates {
        if compare_task_cost(ctx.coster, &cur, &best)? {
            best = cur;
        }
    }
    if empty_range {
        return Ok(best);
    }
    // All alternative choices were fixed before ordinary physical construction.
    // Index merges read TiKV, which an MPP property does not take; Go's
    // candidate loop: "prefer tiflash, while current table path is tikv, skip
    // it."
    let prefer_tiflash =
        ds.prefer_store_type & tidb_planner_core_operator_logicalop::data_source::PREFER_TIFLASH != 0;
    // Go `convertToIndexMergeScan`: an index merge cannot read the commit
    // timestamp.
    let accesses_commit_ts = accesses_extra_commit_ts_column(ds);
    for candidate in merge_candidates
        .iter()
        .filter(|_| !prop.is_flash_prop() && !prefer_tiflash && !accesses_commit_ts)
    {
        let mut forced_keep_order = false;
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/planner/core/forceIndexMergeKeepOrder", |_| {
            let union = match candidate {
                super::candidate_preparation::PreparedMerge::Union(_) => true,
                super::candidate_preparation::PreparedMerge::IndexMerge(path) => {
                    !path.partial_index_paths.is_empty() && !path.index_merge_is_intersection
                }
            };
            forced_keep_order = union && prop.is_sort_item_empty();
        });
        if forced_keep_order {
            continue;
        }
        let mut merge_task = match candidate {
            super::candidate_preparation::PreparedMerge::Union(path) =>
                super::index_merge_union::build_converged_union_index_merge_task(ds, path, ctx)?,
            super::candidate_preparation::PreparedMerge::IndexMerge(path) =>
                super::index_merge_intersection::build_prepared_index_merge_task(ds, path, ctx)?,
        };
        if prop.task_tp == TaskType::Root {
            if let Task::Cop(cop) = &mut merge_task {
                cop.index_plan_finished = true;
            }
            merge_task = merge_task.into_root_task_in(ctx.allocator, ctx.expression_evaluator)?;
        }
        if compare_task_cost(ctx.coster, &merge_task, &best)? {
            best = merge_task;
        }
    }
    Ok(best)
}

/// Go `isPointGetConvertableSchema`: every column the source reads must be
/// public -- a DML source reads the columns a running DDL has not published
/// yet (Go `WritableCols` / `DeletableCols`), and then the scan stays under
/// its `SelectLock`. The extra partition-id column a lock or union scan adds
/// carries no public state; a single point read supplies it from its key
/// (e5c382810a7), a batch cannot.
fn is_point_get_convertable_schema(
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
fn accesses_extra_commit_ts_column(ds: &tidb_planner_core_operator_logicalop::DataSource) -> bool {
    ds.base
        .base
        .schema()
        .is_some_and(|schema| schema.columns.iter().any(|column| column.id == crate::plan_builder::EXTRA_COMMIT_TS_ID))
}

/// Go `DataSource` table name in a note: the alias when there is one.
fn note_table_name(ds: &tidb_planner_core_operator_logicalop::DataSource) -> tidb_ast::Name {
    ds.table_as_name
        .clone()
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| ds.table_name())
}

/// Go `getPruningInfo`: the paths that survive `skylinePruning`, in the
/// order of `PossibleAccessPaths`, when pruning removed any.
fn pruning_info_message<'d>(
    ds: &tidb_planner_core_operator_logicalop::DataSource,
    derived: impl ExactSizeIterator<Item = &'d tidb_planner_util::path::AccessPath>,
    ordinary: &[&tidb_planner_util::path::AccessPath],
    merges: &[super::candidate_preparation::PreparedMerge<'_>],
    merge_positions: &[usize],
    prop: &PhysicalProperty,
) -> Option<String> {
    use tidb_planner_util::path::AccessPath;
    use super::candidate_preparation::PreparedMerge;
    if ordinary.len() + merges.len() == derived.len() {
        return None;
    }
    use std::fmt::Write as _;
    let table = note_table_name(ds);
    let write_path = |out: &mut String, path: &AccessPath| match path.index_info() {
        Some(index) => out.push_str(index.read().name.original()),
        None if path.is_tiflash_path() => {
            let _ = write!(out, "{table}(tiflash)");
        }
        None => out.push_str(&table),
    };
    let mut message = String::with_capacity(128);
    message.push('[');
    let mut first = true;
    for (position, path) in derived.enumerate() {
        if path.partial_index_paths.is_empty() && path.partial_alternative_index_paths.is_empty() {
            if ordinary.iter().any(|kept| std::ptr::eq(*kept, path)) {
                if !std::mem::take(&mut first) {
                    message.push(',');
                }
                write_path(&mut message, path);
            }
        } else {
            let Some(merge) = merge_positions
                .iter()
                .position(|merge_position| *merge_position == position)
                .and_then(|merge| merges.get(merge))
            else {
                continue;
            };
            if !std::mem::take(&mut first) {
                message.push(',');
            }
            message.push_str("IndexMerge{");
            match merge {
                PreparedMerge::Union(path) => {
                    for (index, partial) in path.partials().iter().enumerate() {
                        if index > 0 {
                            message.push(',');
                        }
                        match partial[0].index_info() {
                            Some(info) => message.push_str(info.read().name.original()),
                            None => message.push_str(&table),
                        }
                    }
                }
                PreparedMerge::IndexMerge(path) => {
                    for (index, partial) in path.partial_index_paths.iter().enumerate() {
                        if index > 0 {
                            message.push(',');
                        }
                        let info = partial.index_info().expect("an index merge partial reads an index");
                        message.push_str(info.read().name.original());
                    }
                }
            }
            message.push('}');
        }
    }
    let _ = write!(message, "] remain after pruning paths for {table} given Prop{{SortItems: [");
    // Go prints the DataSource's own column, which carries the original name.
    for (index, item) in prop.sort_items.iter().enumerate() {
        if index > 0 {
            message.push(' ');
        }
        let named;
        let item = if item.col.orig_name.is_empty() {
            let mut patched = item.clone();
            if let Some(column) = ds
                .base
                .base
                .schema()
                .into_iter()
                .flat_map(|schema| &schema.columns)
                .chain(ds.table_columns.iter())
                .find(|column| column.unique_id == item.col.unique_id)
            {
                patched.col.orig_name.clone_from(&column.orig_name);
            }
            named = patched;
            &named
        } else {
            item
        };
        let _ = write!(message, "{item}");
    }
    let _ = write!(message, "], TaskTp: {}}}", prop.task_tp.as_str());
    Some(message)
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
            if let Some(warning) = record_warnings(plan, prop, add_enforcer) {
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
fn record_warnings(plan: &LogicalPlan, prop: &PhysicalProperty, in_enforce: bool) -> Option<String> {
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
        LogicalPlan::Join(join) => record_index_join_hint_warnings(join, prop, in_enforce),
        _ => None,
    }
}

/// Go `recordIndexJoinHintWarnings` (`exhaust_physical_plans.go:1371`).
///
/// Go handles the MPP join hints first; the plan builder here reports a
/// matched `BROADCAST_JOIN`/`SHUFFLE_JOIN` as invalid and never sets those
/// preference bits, so only the index-join arm can fire.
fn record_index_join_hint_warnings(
    join: &tidb_planner_core_operator_logicalop::LogicalJoin,
    prop: &PhysicalProperty,
    in_enforce: bool,
) -> Option<String> {
    use tidb_hint::join_hint_flags as hint;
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
    plan: &LogicalPlan,
    physical: &PhysicalPlan,
    child_is_cop: bool,
    child_is_root: bool,
    child_is_mpp: bool,
    allow_distinct_agg_push_down: bool,
) -> bool {
    if logical_join_hint_applies(plan, physical) {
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
fn logical_join_hint_applies(plan: &LogicalPlan, physical: &PhysicalPlan) -> bool {
    use tidb_hint::join_hint_flags as hint;
    let LogicalPlan::Join(join) = plan else {
        return false;
    };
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
    // Go's coverage for this loop is planner-integration bound (casetest
    // plans); these pin the transcreated control flow over a fixture coster.

    use super::*;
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

        fn raise_mpp_warning(&self, message: &str) {
            self.0.borrow_mut().push(message.to_owned());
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
            LogicalPlan::DataSource(Box::new(DataSource {
                base,
                physical_table_id: 42,
                all_possible_access_paths: vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
                ..DataSource::default()
            }))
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
        let Some(PhysicalPlan::TableScan(scan)) = reader.table_plan.as_deref() else {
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
            LogicalPlan::DataSource(Box::new(DataSource {
                base,
                pushed_down_conds: vec![Expression::Constant(Constant::new(
                    Datum::Int(0),
                    tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
                ))].into(),
                ..DataSource::default()
            }))
        };
        let task =
            find_best_task(&source, &PhysicalProperty::default(), &mut ctx).expect("answers");
        assert!(
            matches!(task.plan(), Some(PhysicalPlan::TableDual(_))),
            "the dual short-circuit, got {:?}",
            task.plan()
        );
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
            LogicalPlan::DataSource(Box::new(DataSource {
            table_info: Some(tidb_model::GoShared::new(tidb_model::TableInfo { pk_is_handle: true, ..tidb_model::TableInfo::default() })),
                base,
                handle_is_int: true,
                handle_cols: vec![Column::new(9, FieldType::new(FieldTypeCode::LongLong))],
                all_possible_access_paths: vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
                ..DataSource::default()
            }))
        };

        // ORDER BY pk DESC: admitted, KeepOrder + Desc.
        let prop = PhysicalProperty::new(TaskType::Root, &tidb_planner_property::columns_with_unique_ids(&[9]), true, f64::MAX, false);
        let task = find_best_task(&source(&allocator), &prop, &mut ctx).expect("plans");
        let Some(PhysicalPlan::TableReader(reader)) = task.plan() else {
            panic!("a TableReader, got {:?}", task.plan());
        };
        let Some(PhysicalPlan::TableScan(scan)) = reader.table_plan.as_deref() else {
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
        let source = LogicalPlan::DataSource(Box::new(ds));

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
        let Some(PhysicalPlan::ExchangeSender(sender)) = reader.table_plan.as_deref() else {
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
            LogicalPlan::DataSource(Box::new(DataSource {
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
                ],
                pushed_down_conds: conds.into(),
                all_possible_access_paths: paths,
                ..DataSource::default()
            }))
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
        let scan = match reader.table_plan.as_deref() {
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
        let scan = match reader.table_plan.as_deref() {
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
            let task = find_best_task(&source, &PhysicalProperty::default(), &mut context).unwrap();
            let Some(PhysicalPlan::TableReader(reader)) = task.plan() else {
                panic!("table reader")
            };
            let mut scan = reader.table_plan.as_deref().unwrap();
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
        let source = LogicalPlan::DataSource({ let mut fixture = DataSource {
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
            ],
            common_handle_cols: vec![b, c],
            common_handle_lens: vec![UNSPECIFIED_LENGTH; 2],
            pushed_down_conds: vec![cond].into(),
            all_possible_access_paths: vec![tidb_planner_util::path::AccessPath::index_path(index_0.clone()).into()],
            ..DataSource::default()
        }; fixture.set_table_id(7); Box::new(fixture) });
        let task = find_best_task(&source, &PhysicalProperty::default(), &mut ctx).expect("plans");

        let index_plan = match task.plan().expect("physical plan") {
            PhysicalPlan::IndexLookUpReader(reader) => reader.index_plan.as_deref(),
            PhysicalPlan::IndexReader(reader) => reader.index_plan.as_deref(),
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
            ],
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
        ds.table_stats = Some(StatsInfo::new(10.0, []));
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
            LogicalPlan::DataSource(Box::new(DataSource {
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
                ],
                all_possible_access_paths: vec![
                    AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into(),
                    tidb_planner_util::path::AccessPath::index_path(index_0.clone()).into(),
                ],
                ..DataSource::default()
            }))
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
            matches!(lookup.index_plan.as_deref(), Some(PhysicalPlan::IndexScan(scan)) if scan.keep_order),
            "the index side keeps order"
        );
        assert!(
            matches!(
                lookup.table_plan.as_deref(),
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
                })],
            all_possible_access_paths: vec![tidb_planner_util::path::AccessPath::index_path(index_0.clone()).into()],
            ..DataSource::default()
        };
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
            cop.index_plan.as_deref(),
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
            ],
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
        source.all_possible_access_paths = vec![path.into()];
        let order_by_b = PhysicalProperty::new(TaskType::Root, &tidb_planner_property::columns_with_unique_ids(&[12]), false, f64::MAX, false);

        assert!(index_path_matches_order(&source, &source.table_indices()[0], &order_by_b, None).matched());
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
        source.all_possible_access_paths = vec![path.into()];
        let order_by_district =
            PhysicalProperty::new(TaskType::Root, &tidb_planner_property::columns_with_unique_ids(&[12]), false, f64::MAX, false);

        assert!(table_path_matches_order(&source, &order_by_district, None).matched());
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
            LogicalPlan::DataSource(Box::new(DataSource {
                base,
                physical_table_id: 5,
                all_possible_access_paths: vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
                ..DataSource::default()
            }))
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
        let Some(PhysicalPlan::Limit(pushed)) = reader.table_plan.as_deref() else {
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
            base.base
                .set_schema(Some(tidb_expr::schema::Schema::default()));
            LogicalPlan::DataSource(Box::new(DataSource {
            table_info: Some(tidb_model::GoShared::new(tidb_model::TableInfo { pk_is_handle: true, ..tidb_model::TableInfo::default() })),
                base,
                physical_table_id: 5,
                handle_is_int: true,
                handle_cols: vec![Column::new(9, FieldType::new(FieldTypeCode::LongLong))],
                all_possible_access_paths: vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
                ..DataSource::default()
            }))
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
        let Some(PhysicalPlan::Limit(pushed)) = reader.table_plan.as_deref() else {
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
            LogicalPlan::DataSource(Box::new(DataSource {
                base,
                physical_table_id: 5,
                all_possible_access_paths: vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
                ..DataSource::default()
            }))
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
        let Some(PhysicalPlan::TopN(pushed)) = reader.table_plan.as_deref() else {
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
            LogicalPlan::DataSource(Box::new(DataSource {
                base,
                physical_table_id: 5,
                all_possible_access_paths: vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
                ..DataSource::default()
            }))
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
        let Some(PhysicalPlan::HashAgg(_)) = reader.table_plan.as_deref() else {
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
            LogicalPlan::DataSource(Box::new(DataSource {
                base,
                physical_table_id: 5,
                all_possible_access_paths: vec![AccessPath::table_path(tidb_kv::store_type::StoreType::TiKv, false, None).into()],
                ..DataSource::default()
            }))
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
                reader.table_plan.as_deref(),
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

/// The detached ranges a candidate index scan is built from: the access
/// path's own fields when its derivation filled them (Go reads them in
/// place), or a fresh detach of the pushed conditions.
enum Detached<'p> {
    Path(&'p tidb_planner_util::path::AccessPath),
    Fresh(tidb_ranger::detacher::DetachRangeResult),
}

impl Detached<'_> {
    /// The ranges as the scan stores them: the filled path's own shared
    /// list (Go assigns `path.Ranges`), a fresh detach's copied once.
    fn shared_ranges(&self) -> tidb_ranger::types::SharedRanges {
        match self {
            Self::Path(path) => path.ranges.clone(),
            Self::Fresh(result) => result.ranges.clone().into(),
        }
    }

    fn ranges(&self) -> &tidb_ranger::types::Ranges {
        match self {
            Self::Path(path) => &path.ranges,
            Self::Fresh(result) => &result.ranges,
        }
    }

    fn access_conds(&self) -> &[tidb_expr::expression::Expression] {
        match self {
            Self::Path(path) => &path.access_conds,
            Self::Fresh(result) => &result.access_conds,
        }
    }

    /// The residual: a filled path's `IndexFilters` then `TableFilters`, as
    /// Go's point get appends them.
    fn remained_conds(&self) -> Vec<tidb_expr::expression::Expression> {
        match self {
            Self::Path(path) => path.index_filters.iter().chain(&path.table_filters).cloned().collect(),
            Self::Fresh(result) => result.remained_conds.clone(),
        }
    }
}
