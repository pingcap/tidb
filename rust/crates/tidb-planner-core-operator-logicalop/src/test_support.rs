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

//! Support for the tests of the rules: a context without a session.

use tidb_expr::expr_util::builder::RealFunctionBuilder;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_planner_core_base::{ColumnIdAllocator, PlanError, PlanIdAllocator};
use tidb_planner_property::stats_info::StatsInfo;

use crate::data_source::DataSource;
use crate::plan_context::{AccessPathResolver, DisabledLogicalRules, PredicateSimplifier, RuleContext};
use crate::rewrite::DataSourceStatsDeriver;

/// Builds the functions of a [`test_context`].
pub static TEST_BUILDER: RealFunctionBuilder<'static, tidb_exprctx::NoColumns> =
    RealFunctionBuilder::new(&tidb_exprctx::NoColumns);

/// The planner's hooks of a [`RuleContext`] as the crates below it test with:
/// sources carry their statistics, and nothing else is asked.
pub struct NoCore;

impl DataSourceStatsDeriver for NoCore {
    /// Every source here carries its statistics, which Go's
    /// `deriveStats4DataSource` returns as they are; no access path is
    /// derived.
    fn derive_stats_4_data_source(
        &self,
        source: &mut DataSource,
        _self_schema: &Schema,
        _env: &RuleContext<'_>,
    ) -> Result<(StatsInfo, bool), PlanError> {
        let stats = source
            .base
            .base
            .stats_info()
            .cloned()
            .expect("a test without the planner gives every source its statistics");
        Ok((stats, source.all_conds.is_empty()))
    }
}

impl AccessPathResolver for NoCore {
    fn apply_table_index_hints(
        &self,
        _table: &tidb_infoschema::table_source::SourceTable,
        _public_paths: &[tidb_planner_util::path::SharedAccessPath],
        _hints: &[tidb_ast::IndexHint],
        _table_hints: Option<&mut tidb_hint::PlanHints>,
        _db_name: &str,
        _table_name: &str,
        _remove_global_indexes: bool,
        _session: tidb_sessionctx::IndexLookupPushDownSession,
        _tikv_in_isolation_read: bool,
        _isolation_read_engines_value: &str,
        _warnings: &mut dyn FnMut(u16, String),
    ) -> Result<Vec<tidb_planner_util::path::SharedAccessPath>, PlanError> {
        unreachable!("the planner's access paths: a planner test")
    }

    fn filter_path_by_isolation_read(
        &self,
        _paths: &mut Vec<tidb_planner_util::path::SharedAccessPath>,
        _table_name: &str,
        _db_name: &str,
        _isolation_read_engines_value: &str,
        _tiflash_engine_removed_due_to_strict_sql_mode: bool,
    ) -> Result<(), PlanError> {
        unreachable!("the planner's access paths: a planner test")
    }
}

impl PredicateSimplifier for NoCore {
    fn apply_predicate_simplification(
        &self,
        _ctx: &RuleContext<'_>,
        _predicates: Vec<Expression>,
        _propagate_constant: bool,
        _valid: Option<&dyn Fn(&Expression) -> bool>,
    ) -> Vec<Expression> {
        unreachable!("another crate's predicate simplification")
    }

    fn apply_predicate_simplification_for_join(
        &self,
        _ctx: &RuleContext<'_>,
        _predicates: Vec<Expression>,
        _left_schema: &Schema,
        _right_schema: &Schema,
        _propagate_constant: bool,
        _valid: Option<&dyn Fn(&Expression) -> bool>,
    ) -> Vec<Expression> {
        unreachable!("another crate's predicate simplification")
    }
}

/// A rule context with the defaults of Go's `NewSessionVars`, over
/// [`NoCore`]'s hooks.
pub fn test_context(allocator: &PlanIdAllocator) -> RuleContext<'_> {
    static COLUMN_ALLOCATOR: ColumnIdAllocator =
        ColumnIdAllocator::new();
    RuleContext {
        estimator_options: Default::default(),
        allocator,
        column_allocator: &COLUMN_ALLOCATOR,
        builder: &TEST_BUILDER,
        eval_context: &tidb_exprctx::NoColumns,
        use_plan_cache: false,
        plan_cache_marker: None,
        // Go's `AllowDeriveTopN` defaults ON in `sessionVars`.
        allow_derive_topn: true,
        expr_pushdown_blacklist: Default::default(),
        disabled_rules: DisabledLogicalRules::default(),
        statistics_load: None,
        opt_index_prune_threshold: 20,
        skip_scan_enabled: &|| false,
        opt_prefix_index_single_scan: true,
        index_merge_enabled: true,
        no_index_merge_hint: false,
        in_explain_stmt: false,
        range_max_size: 0,
        selectivity_factor: tidb_planner_core_cost::SELECTION_FACTOR,
        range_fallback_handler: None,
        always_keep_join_key: true,
        enable_unsafe_substitute: false,
        enable_semi_join_rewrite: false,
        // Go's `OptimizerEnableNAAJ` defaults ON in `sessionVars`.
        enable_null_aware_anti_join: true,
        enable_no_decorrelate_in_select: false,
        allow_eliminate_apply: true,
        prefer_index_merge_by_fix_control: false,
        index_merge_skip_range_scan_check: true,
        index_lookup_push_down_session: Default::default(),
        isolation_read_engines: "tikv,tiflash,tidb",
        tiflash_engine_removed_due_to_strict_sql_mode: false,
        join_reorder_threshold: 0,
        group_ndv_skew_ratio: tidb_vardef::defaults::DEF_OPT_RISK_GROUP_NDV_SKEW_RATIO,
        scale_ndv_skew_ratio: tidb_planner_cardinality::derive_stats::DEF_SCALE_NDV_SKEW_RATIO,
        allow_agg_push_down: false,
        advanced_join_reorder: true,
        cartesian_join_order_threshold: 0.0,
        join_reorder_through_proj: false,
        join_reorder_through_sel: false,
        outer_join_reorder: true,
        advanced_join_hint: true,
        hint_warning_sink: None,
        used_stats_recorder: None,
        derive_stats_sink: None,
        mpp_enforced: false,
        cte_optimizer: None,
        data_source_stats: &NoCore,
        predicate_simplifier: &NoCore,
        access_path_resolver: &NoCore,
    }
}
