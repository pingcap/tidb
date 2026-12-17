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

//! What one statement is handed and what it hands back: Go's
//! `StatementContext`, built from this session's variables, and the `Prev*`
//! promotion `ResetContextOfStmt` performs at the statement boundary.
//!
//! Every session-state read a statement makes -- the clock, the time zone, the
//! sql_mode bits, the sequence names, the user variables, the last-insert-id
//! channel -- is funnelled through [`Session::statement_context`], so an
//! expression never reaches back into the session for anything.

use crate::StatsStmtCtxData as _;
use tidb_planner::stmt_ctx::PlannerStmtCtxData as _;
use std::sync::Arc;

use crate::sessionctx::StatementKind;
use std::collections::HashMap;
use tidb_goruntime::sync::Mutex;

use tidb_datatype::Datum;

use tidb_variable::hypo_index::HypoIndexes;
use crate::DriverError;
use crate::MysqlRng;
use crate::StmtOutput;

use tidb_hack::GoToLower;

/// A statement's privilege checks ([`StmtCtxSession::statement_privilege_checks`]).
/// `None` is a session that enforces no privileges (Go's nil manager).
#[derive(Clone)]
pub struct StatementPrivilegeChecks {
    /// Go `privilege.HasExplicitReplicaWriterAdmin` /
    /// `CanWriteReadOnlySchema` for this session (bf712cf67f6).
    pub schema_read_only_write: Option<tidb_sessionctx::SchemaReadOnlyWriteCheck>,
    /// Go `PrivilegeChecker.RequestDynamicVerification` for checks Go makes
    /// while building and evaluating an extension function.
    pub dynamic: Option<tidb_sessionctx::DynamicPrivilegeCheck>,
    /// Go `privilege.Manager.RequestVerificationWithUser` for the planner's
    /// view expansion: whether an account -- matched against the stored ones
    /// by host pattern, with its default roles -- holds a privilege.
    pub view_definer: Option<tidb_sessionctx::ViewDefinerPrivilegeCheck>,
    /// Go `privilege.Manager.RequestVerification(activeRoles, ...)` for the
    /// planner: whether this session's account, with its active roles, holds
    /// a privilege.
    pub session: Option<crate::SessionPrivilegeCheck>,
}

/// The statement context's SESSION-VARIABLE half: what Go's
/// `ResetContextOfStmt` and the planner read off `SessionVars`' typed fields
/// (`AllowWriteRowID`, `CTEMaxRecursionDepth`, `SQLMode`...), each maintained
/// by its variable's `SetSession` hook (`tidb_variable`'s `vars_typed`). The
/// few Go reads through `GetSystemVar` (the connection charset and
/// collation, `default_week_format`, `block_encryption_mode`) and the
/// GLOBAL-only switches stay reads of the variable. The view is kept per
/// variable-table generation, so a statement that follows no `SET` reuses it.
/// GLOBAL-scope statement policies (`tidb_mem_oom_action`,
/// `tidb_enable_tmp_storage_on_oom`) stay LIVE in the builder, while
/// expressions retain the shared global accessor itself.
pub struct StatementVarSnapshot {
    generation: u64,
    time_zone: crate::SessionTimeZone,
    connection_charset: std::sync::Arc<str>,
    connection_collation: std::sync::Arc<str>,
    default_collation_for_utf8mb4: std::sync::Arc<str>,
    allow_write_row_id: bool,
    /// `tidb_enable_ordered_result_mode` (Go `EnableStableResultMode`).
    stable_result_mode: bool,
    /// `tidb_ignore_inlist_plan_digest`.
    ignore_inlist_plan_digest: bool,
    /// Go master `SessionVars.EnableTiKVShortCircuitExpression`.
    enable_tikv_short_circuit_expression: bool,
    sysdate_is_now: bool,
    timestamp: Option<f64>,
    sql_mode: tidb_mysql::SqlMode,
    string_type_flags: tidb_datatype::ConversionFlags,
    allow_auto_random_explicit_insert: bool,
    shard_allocate_step: u64,
    like_default_escape: u8,
    week_format: i64,
    div_scale: u32,
    windowing_use_high_precision: bool,
    enable_pipelined_window_exec: bool,
    cte_depth: i64,
    join_reorder_threshold: i32,
    default_string_match_selectivity: f64,
    selectivity_factor: f64,
    enable_pseudo_for_outdated_stats: bool,
    stats_load_sync_wait_ms: u64,
    stats_load_pseudo_timeout: bool,
    plan_replayer_capture_enabled: bool,
    opt_index_prune_threshold: i32,
    range_max_size: i64,
    range_max_count: i64,
    opt_prefix_index_single_scan: bool,
    prefer_range_scan: bool,
    optimizer_use_invisible_indexes: bool,
    always_keep_join_key: bool,
    allow_agg_push_down: bool,
    enable_3_stage_distinct_agg: bool,
    enable_3_stage_multi_distinct_agg: bool,
    tiflash_pre_agg_mode: String,
    partial_ordered_index_for_topn: bool,
    enable_unsafe_substitute: bool,
    enable_force_inline_cte: bool,
    enable_mpp_shared_cte_execution: bool,
    advanced_join_hint: bool,
    enable_semi_join_rewrite: bool,
    enable_alternative_logical_plans: bool,
    explain_non_evaled_sub_query: bool,
    allow_in_subq_to_join_and_agg: bool,
    enable_no_decorrelate_in_select: bool,
    enable_skew_distinct_agg: bool,
    max_execution_time_ms: u64,
    advanced_join_reorder: bool,
    constraint_check_in_place: bool,
    ordering_index_selectivity_ratio: f64,
    index_join_max_scan_rows_ratio: f64,
    ordering_index_selectivity_threshold: f64,
    allow_projection_push_down: bool,
    allow_distinct_agg_push_down: bool,
    enable_cascades_planner: bool,
    enable_full_outer_join: bool,
    enable_inl_join_inner_multi_pattern: bool,
    enable_hash_join: bool,
    enable_null_aware_anti_join: bool,
    limit_push_down_threshold: u64,
    index_lookup_push_down_session: tidb_sessionctx::IndexLookupPushDownSession,
    join_reorder_through_proj: bool,
    join_reorder_through_sel: bool,
    outer_join_reorder: bool,
    index_merge: bool,
    static_partition_prune: bool,
    skip_missing_partition_stats: bool,
    noop_funcs_mode: tidb_variable::set_hooks::NoopFuncsMode,
    select_limit: u64,
    new_only_full_group_by_check: bool,
    auto_increment_in_generated: bool,
    /// Go `SessionVars.PrimaryKeyRequired` (`@@sql_require_primary_key`).
    primary_key_required: bool,
    tmp_table_max_size: i64,
    remove_orderby_in_subquery: bool,
    replica_read: crate::ReplicaReadType,
    coprocessor_read_policy: tidb_distsql::remote_scan::CoprocessorReadPolicy,
    isolation_read_engines: std::sync::Arc<str>,
    init_chunk_size: usize,
    max_chunk_size: usize,
    max_allowed_packet: u64,
    group_concat_max_len: u64,
    /// Go `SessionVars.MetricSchemaStep` and `MetricSchemaRangeDuration`.
    metric_schema_step: i64,
    metric_schema_range_duration: i64,
    apply_cache_capacity: i64,
    enable_parallel_apply: bool,
    /// Go `SessionVars.EnableChunkRPC` (`tidb_enable_chunk_rpc`).
    enable_chunk_rpc: bool,
    /// Go `SessionVars.TiFlashFineGrainedShuffleBatchSize`,
    /// `EnableParallelHashaggSpill`, `TrackAggregateMemoryUsage`,
    /// `SlowQueryFile`, and other session-scope variables cached per generation.
    extra: StatementExtraVars,
    /// Go `SessionVars.AllowDeriveTopN` (`tidb_opt_derive_topn`).
    allow_derive_topn: bool,
    hashagg_partial_concurrency: usize,
    hashagg_final_concurrency: usize,
    block_encryption_mode: crate::BlockEncryptionMode,
    ddl_cdc_write_source: u64,
    ddl_reorg_priority: i64,
    pub ddl_session_alias: String,
    arbitrator_wait_averse: Option<bool>,
    arbitrator_reserved: i64,
    /// The process-list metadata Go reads off typed `SessionVars` fields
    /// at every statement start (`EnableRedactLog`, `AnalyzeVersion`,
    /// `EnabledRateLimitAction`); parsed once per variable-table generation
    /// like every other field here.
    pub redact_sql: tidb_parser::RedactMode,
    pub analyze_version: i64,
    pub rate_limit_action: bool,
    /// Go `SessionVars.LockWaitTimeout` (`innodb_lock_wait_timeout`, in
    /// seconds), which every pessimistic lock request reads.
    pub lock_wait_timeout_secs: u64,
}

impl StatementVarSnapshot {
    /// Go `SessionVars.BatchCommit`, `BatchDelete` and `DMLBatchSize`, as
    /// parsed for this variable-table generation.
    #[must_use]
    pub fn batch_dml_vars(&self) -> (bool, bool, i64) {
        (self.extra.batch_commit, self.extra.batch_delete, self.extra.dml_batch_size)
    }
}

struct StatementExtraVars {
    executor_session_vars: (u64, bool, bool, std::sync::Arc<str>),
    tiflash_compute_dispatch_policy: std::sync::Arc<str>,
    allow_tiflash_fallback: bool,
    enable_vectorized_expression: bool,
    tiflash_fast_scan: bool,
    hash_exchange_with_new_collation: bool,
    enable_adaptive_limit_scan: bool,
    dist_sql_scan_concurrency: u64,
    store_batch_size: u64,
    enable_mutation_checker: bool,
    foreign_key_checks: bool,
    allow_remove_auto_inc: bool,
    row_format_v2: bool,
    lock_unchanged_keys: bool,
    placement_mode_ignore: bool,
    clustered_index_def_mode: tidb_vardef::modes::ClusteredIndexDefMode,
    auto_increment_step: (u64, u64),
    mpp_version: tidb_kv::MppVersion,
    mpp_exchange_compression_mode: tidb_vardef::modes::ExchangeCompressionMode,
    tiflash_fine_grained_shuffle_session: tidb_sessionctx::TiFlashFineGrainedShuffleSession,
    enable_strict_not_null_check: bool,
    enable_reusechunk: bool,
    dml_batch_size: i64,
    batch_commit: bool,
    batch_delete: bool,
    query_cop_store_limit: isize,
}

fn row_encoding_config_from(
    vars: &tidb_variable::SessionVars,
    snapshot: &StatementVarSnapshot,
) -> tidb_tblctx::RowEncodingConfig {
    let row_format_v2 = snapshot.extra.row_format_v2;
    tidb_tblctx::RowEncodingConfig {
        is_row_level_checksum_enabled: vars.enable_row_level_checksum
            && row_format_v2
            && !vars.restricted_sql,
        row_format_v2,
    }
}

fn choose_mpp_version_live(vars: &tidb_variable::SessionVars) -> tidb_kv::MppVersion {
    static IDX: tidb_variable::sysvar::StaticSysVarIndex =
        tidb_variable::sysvar::StaticSysVarIndex::new(tidb_vardef::tidb_vars::MPP_VERSION);
    vars.system_value_at(IDX.get())
        .ok()
        .and_then(|value| tidb_kv::MppVersion::parse(&value))
        .filter(|version| *version != tidb_kv::MppVersion::Unspecified)
        .unwrap_or(tidb_kv::MppVersion::NEWEST)
}

fn mpp_exchange_compression_mode_live(
    vars: &tidb_variable::SessionVars,
) -> tidb_vardef::modes::ExchangeCompressionMode {
    use tidb_vardef::modes::{to_exchange_compression_mode, ExchangeCompressionMode};
    static IDX: tidb_variable::sysvar::StaticSysVarIndex =
        tidb_variable::sysvar::StaticSysVarIndex::new(
            tidb_vardef::tidb_vars::MPP_EXCHANGE_COMPRESSION_MODE,
        );
    if choose_mpp_version_live(vars) < tidb_kv::MppVersion::V1 {
        return ExchangeCompressionMode::NONE;
    }
    match vars
        .system_value_at(IDX.get())
        .ok()
        .and_then(|value| to_exchange_compression_mode(&value))
    {
        None | Some(ExchangeCompressionMode::UNSPECIFIED) => ExchangeCompressionMode::RECOMMENDED,
        Some(mode) => mode,
    }
}

fn tiflash_fine_grained_shuffle_session_live(
    vars: &tidb_variable::SessionVars,
) -> tidb_sessionctx::TiFlashFineGrainedShuffleSession {
    use tidb_vardef::tidb_vars;
    use tidb_variable::sysvar::StaticSysVarIndex;
    static SPILL_RATIO: StaticSysVarIndex =
        StaticSysVarIndex::new(tidb_vars::TIFLASH_QUERY_SPILL_RATIO);
    static HASH_JOIN_VER: StaticSysVarIndex =
        StaticSysVarIndex::new(tidb_vars::TIFLASH_HASH_JOIN_VERSION);
    static MAX_BYTES_EXT: StaticSysVarIndex =
        StaticSysVarIndex::new(tidb_vars::TIDB_MAX_BYTES_BEFORE_TIFLASH_EXTERNAL_JOIN);
    static MEM_QUOTA_NODE: StaticSysVarIndex =
        StaticSysVarIndex::new(tidb_vars::TIFLASH_MEM_QUOTA_QUERY_PER_NODE);
    static STREAM_COUNT: StaticSysVarIndex =
        StaticSysVarIndex::new(tidb_vars::TIFLASH_FINE_GRAINED_SHUFFLE_STREAM_COUNT);
    static MAX_THREADS: StaticSysVarIndex =
        StaticSysVarIndex::new(tidb_vars::TIDB_MAX_TIFLASH_THREADS);
    let int = |idx: &StaticSysVarIndex, default: i64| {
        vars.system_value_at(idx.get())
            .ok()
            .and_then(|value| value.trim().parse::<i64>().ok())
            .unwrap_or(default)
    };
    let spill_ratio = vars
        .system_value_at(SPILL_RATIO.get())
        .ok()
        .and_then(|value| value.trim().parse::<f64>().ok())
        .unwrap_or(tidb_vardef::defaults::DEF_TIFLASH_QUERY_SPILL_RATIO);
    let version = vars
        .system_value_at(HASH_JOIN_VER.get())
        .unwrap_or(std::borrow::Cow::Borrowed(
            tidb_vardef::defaults::DEF_TIFLASH_HASH_JOIN_VERSION,
        ));
    // Go: spill is not supported by hash join v2 yet.
    let spill = int(
        &MAX_BYTES_EXT,
        tidb_vardef::defaults::DEF_TIFLASH_MAX_BYTES_BEFORE_EXTERNAL_JOIN,
    ) > 0
        || (int(
            &MEM_QUOTA_NODE,
            tidb_vardef::defaults::DEF_TIFLASH_MEM_QUOTA_QUERY_PER_NODE,
        ) > 0
            && spill_ratio > 0.0);
    tidb_sessionctx::TiFlashFineGrainedShuffleSession {
        stream_count: int(
            &STREAM_COUNT,
            tidb_vardef::defaults::DEF_TIFLASH_FINE_GRAINED_SHUFFLE_STREAM_COUNT,
        ),
        max_threads: int(&MAX_THREADS, tidb_vardef::defaults::DEF_TIFLASH_MAX_THREADS),
        hash_join_v2: tidb_executor_join_joinversion::is_optimized_version(&version) && !spill,
    }
}

#[inline]
fn static_sys_var_on(
    vars: &tidb_variable::SessionVars,
    idx: &tidb_variable::sysvar::StaticSysVarIndex,
    default: bool,
) -> bool {
    vars.system_value_at(idx.get())
        .map_or(default, |value| value == "1" || value.eq_ignore_ascii_case("ON"))
}


/// Go `ResetContextOfStmt`'s `sc.Priority`: the statement's own priority,
/// unless the instance forces one (`vardef.ForcePriority`).
fn statement_priority(stmt: &tidb_ast::Stmt) -> tidb_ast::StatementPriority {
    match tidb_mysql::Priority::from_enum(
        tidb_vardef::FORCE_PRIORITY.load(std::sync::atomic::Ordering::SeqCst),
    ) {
        tidb_mysql::Priority::None => crate::sessionctx::statement_priority_of(stmt),
        tidb_mysql::Priority::Low => tidb_ast::StatementPriority::Low,
        tidb_mysql::Priority::High => tidb_ast::StatementPriority::High,
        tidb_mysql::Priority::Delayed => tidb_ast::StatementPriority::Delayed,
    }
}

/// Go `ResetContextOfStmt` (`executor/select.go`) and the statement-context builders over the session.
pub trait ResetContextOfStmt: crate::stmt_ctx_build::StmtCtxSession {
    /// Installs the transaction owner's selected-row collector while it runs
    /// a statement. Clearing it also drops keys from a failed attempt.
    fn set_selected_lock_keys(
        &mut self,
        keys: Option<tidb_sessionctx::select_lock::SelectedLockKeys>,
    ) {
        *self.selected_lock_keys_mut() = keys;
    }

    /// Drains the current attempt's selected record keys for lock acquisition.
    fn take_selected_lock_keys(&self) -> Vec<Vec<u8>> {
        self.selected_lock_keys_ref()
            .as_ref()
            .map_or_else(Vec::new, tidb_sessionctx::select_lock::SelectedLockKeys::take)
    }

    /// Drains physical locking operators without discarding their wait modes.
    fn take_selected_lock_requests(
        &self,
    ) -> Vec<(tidb_kv::transaction::LockWaitTime, Vec<Vec<u8>>)> {
        self.selected_lock_keys_ref().as_ref().map_or_else(
            Vec::new,
            tidb_sessionctx::select_lock::SelectedLockKeys::take_requests,
        )
    }

    /// Drains the current attempt's published keys, the unchanged matched
    /// rows apart from the locking reads' (see
    /// [`crate::select_lock::TakenLocks`]).
    fn take_selected_locks(&self) -> tidb_sessionctx::select_lock::TakenLocks {
        self.selected_lock_keys_ref().as_ref().map_or_else(
            tidb_sessionctx::select_lock::TakenLocks::default,
            tidb_sessionctx::select_lock::SelectedLockKeys::take_all,
        )
    }

    fn optimizer_cost_env(
        &self,
        mem_quota: i64,
        tmp_storage_on_oom: bool,
    ) -> Arc<tidb_planner::find_best_task::coster::CostEnv> {
        // Everything below derives from the session's variable table, except
        // the two per-statement arguments. Share the immutable snapshot until
        // either source changes; retained contexts must keep their old policy.
        // Go's equivalents are typed `SessionVars` fields maintained at `SET`.
        let generation = self.session_vars().generation();
        if let Some((cached_at, env)) = self.cost_env_cache_ref().borrow_mut().as_mut() {
            if *cached_at == generation {
                if env.session.mem_quota != mem_quota
                    || env.session.enable_tmp_storage_on_oom != tmp_storage_on_oom
                {
                    let updated = Arc::make_mut(env);
                    updated.session.mem_quota = mem_quota;
                    updated.session.enable_tmp_storage_on_oom = tmp_storage_on_oom;
                }
                return Arc::clone(env);
            }
        }
        let number = |name: &str, default: f64| {
            self.session_vars()
                .system_value(name)
                .ok()
                .and_then(|value| value.parse::<f64>().ok())
                .unwrap_or(default)
        };
        let enabled = |name: &str, default: bool| {
            self.session_vars()
                .system_value(name)
                .ok()
                .map(|value| value.eq_ignore_ascii_case("on") || value == "1")
                .unwrap_or(default)
        };
        let executor_concurrency = number(
            tidb_vardef::tidb_vars::TIDB_EXECUTOR_CONCURRENCY,
            tidb_vardef::defaults::DEF_EXECUTOR_CONCURRENCY as f64,
        );
        let resolved_concurrency = |name: &str| {
            let value = number(name, -1.0);
            if value > 0.0 {
                value
            } else {
                executor_concurrency
            }
        };

        let group_ndv_skew_ratio = number("tidb_opt_group_ndv_skew_ratio", 0.0);
        let mut env = tidb_planner::find_best_task::coster::CostEnv::default();
        env.session.estimator_options =
            tidb_planner_cardinality::row_count_estimator::EstimatorOptions {
                time_zone: std::sync::Arc::new(self.session_time_zone()),
                risk_eq_skew_ratio: number(
                    tidb_vardef::tidb_vars::TIDB_OPT_RISK_EQ_SKEW_RATIO,
                    tidb_vardef::defaults::DEF_OPT_RISK_EQ_SKEW_RATIO,
                ),
                risk_range_skew_ratio: number(
                    tidb_vardef::tidb_vars::TIDB_OPT_RISK_RANGE_SKEW_RATIO,
                    tidb_vardef::defaults::DEF_OPT_RISK_RANGE_SKEW_RATIO,
                ),
                allow_use_modify_count: self
                    .session_vars()
                    .system_value(tidb_vardef::tidb_vars::TIDB_OPT_OBJECTIVE)
                    .ok()
                    .is_none_or(|value| {
                        !value
                            .eq_ignore_ascii_case(tidb_vardef::tidb_vars::OPT_OBJECTIVE_DETERMINATE)
                    }),
                selectivity_factor: self.session_vars().selectivity_factor(),
                default_str_match_selectivity: self
                    .session_vars()
                    .system_value(tidb_vardef::tidb_vars::TIDB_DEFAULT_STR_MATCH_SELECTIVITY)
                    .ok()
                    .and_then(|value| value.parse::<f64>().ok())
                    .unwrap_or(
                        tidb_vardef::defaults::DEF_TIDB_DEFAULT_STR_MATCH_SELECTIVITY as f64,
                    ),
                range_max_size: number(
                    tidb_vardef::tidb_vars::TIDB_OPT_RANGE_MAX_SIZE,
                    tidb_vardef::defaults::DEF_TIDB_OPT_RANGE_MAX_SIZE as f64,
                ) as i64,
                opt_prefix_index_single_scan: self
                    .session_vars()
                    .system_value(tidb_vardef::tidb_vars::TIDB_OPT_PREFIX_INDEX_SINGLE_SCAN)
                    .ok()
                    .map_or(
                        tidb_vardef::defaults::DEF_TIDB_OPT_PREFIX_INDEX_SINGLE_SCAN,
                        |value| value.eq_ignore_ascii_case("ON") || value == "1",
                    ),
                regard_null_as_point: self
                    .session_vars()
                    .system_value(tidb_vardef::tidb_vars::TIDB_REGARD_NULL_AS_POINT)
                    .ok()
                    .map_or(
                        tidb_vardef::defaults::DEF_TIDB_REGARD_NULL_AS_POINT,
                        |value| value.eq_ignore_ascii_case("ON") || value == "1",
                    ),
                fix_44389: self
                    .session_vars()
                    .optimizer_fix_control()
                    .get_bool_with_default(tidb_fixcontrol::FIX_44389, false),
                fix_54337: self
                    .session_vars()
                    .optimizer_fix_control()
                    .get_bool_with_default(tidb_fixcontrol::FIX_54337, false),
            };
        env.session.correlation_options =
            tidb_planner_cardinality::cross_estimation::CorrelationOptions {
                enabled: enabled(
                    tidb_vardef::tidb_vars::TIDB_OPT_ENABLE_CORRELATION_ADJUSTMENT,
                    tidb_vardef::defaults::DEF_OPT_ENABLE_CORRELATION_ADJUSTMENT,
                ),
                threshold: number(
                    tidb_vardef::tidb_vars::TIDB_OPT_CORRELATION_THRESHOLD,
                    tidb_vardef::defaults::DEF_OPT_CORRELATION_THRESHOLD,
                ),
                exponent: self
                    .session_vars()
                    .system_value(tidb_vardef::tidb_vars::TIDB_OPT_CORRELATION_EXP_FACTOR)
                    .ok()
                    .and_then(|value| value.parse::<i64>().ok())
                    .unwrap_or(tidb_vardef::defaults::DEF_OPT_CORRELATION_EXP_FACTOR),
            };
        env.session.hash_join_concurrency = resolved_concurrency("tidb_hash_join_concurrency");
        env.session.shuffle_options = tidb_planner::shuffle_optimize::ShuffleOptions {
            window_concurrency: resolved_concurrency("tidb_window_concurrency") as usize,
            stream_agg_concurrency: resolved_concurrency("tidb_streamagg_concurrency") as usize,
            merge_join_concurrency: resolved_concurrency("tidb_merge_join_concurrency") as usize,
            group_ndv_skew_ratio,
        };
        env.session.group_ndv_skew_ratio = group_ndv_skew_ratio;
        env.session.scale_ndv_skew_ratio = number("tidb_opt_scale_ndv_skew_ratio", 1.0);
        env.session.distsql_scan_concurrency = number("tidb_distsql_scan_concurrency", 15.0);
        env.session.index_lookup_concurrency =
            resolved_concurrency("tidb_index_lookup_concurrency");
        env.session.index_lookup_join_concurrency =
            resolved_concurrency("tidb_index_lookup_join_concurrency");
        env.session.projection_concurrency = resolved_concurrency("tidb_projection_concurrency");
        env.session.hashagg_final_concurrency =
            resolved_concurrency("tidb_hashagg_final_concurrency");
        env.session.hashagg_partial_concurrency =
            resolved_concurrency("tidb_hashagg_partial_concurrency");
        env.session.join_reorder_threshold = number(
            "tidb_opt_join_reorder_threshold",
            tidb_vardef::defaults::DEF_TIDB_OPT_JOIN_REORDER_THRESHOLD as f64,
        ) as i32;
        // Go `getPlanCost`: `CostModelVersion == 1` prices with the
        // version-1 factors.
        if number(tidb_vardef::tidb_vars::TIDB_COST_MODEL_VERSION, 2.0) == 1.0 {
            use tidb_vardef::{defaults as d, tidb_vars as v};
            env.ver1 = Some(tidb_planner::plan_cost_ver1::Ver1Factors {
                cpu: number(v::TIDB_OPT_CPU_FACTOR, d::DEF_OPT_CPU_FACTOR),
                cop_cpu: number(v::TIDB_OPT_COP_CPU_FACTOR, d::DEF_OPT_COP_CPU_FACTOR),
                network: number(v::TIDB_OPT_NETWORK_FACTOR, d::DEF_OPT_NETWORK_FACTOR),
                scan: number(v::TIDB_OPT_SCAN_FACTOR, d::DEF_OPT_SCAN_FACTOR),
                desc_scan: number(v::TIDB_OPT_DESC_SCAN_FACTOR, d::DEF_OPT_DESC_SCAN_FACTOR),
                seek: number(v::TIDB_OPT_SEEK_FACTOR, d::DEF_OPT_SEEK_FACTOR),
                memory: number(v::TIDB_OPT_MEMORY_FACTOR, d::DEF_OPT_MEMORY_FACTOR),
                disk: number(v::TIDB_OPT_DISK_FACTOR, d::DEF_OPT_DISK_FACTOR),
                concurrency: number(v::TIDB_OPT_CONCURRENCY_FACTOR, d::DEF_OPT_CONCURRENCY_FACTOR),
                cop_tiflash_concurrency: number(
                    v::TIDB_OPT_TIFLASH_CONCURRENCY_FACTOR,
                    d::DEF_OPT_TIFLASH_CONCURRENCY_FACTOR,
                ),
            });
        }
        env.session.union_concurrency = executor_concurrency;
        env.session.index_lookup_size = number("tidb_index_lookup_size", 20_000.0);
        env.session.index_join_batch_size = number("tidb_index_join_batch_size", 25_000.0);
        env.session.index_join_double_read_penalty_cost_rate =
            number("tidb_index_join_double_read_penalty_cost_rate", 0.0);
        env.session.enable_tmp_storage_on_oom = tmp_storage_on_oom;
        env.session.mem_quota = mem_quota;
        env.session.enable_paging = enabled("tidb_enable_paging", true);
        env.session.use_hash_join_v2 = self
            .session_vars()
            .system_value(tidb_vardef::tidb_vars::TIDB_HASH_JOIN_VERSION)
            .ok()
            .is_none_or(|value| tidb_executor_join_joinversion::is_optimized_version(&value))
            && tidb_executor_join_joinversion::is_hash_join_v2_supported();
        env.session.mpp_allowed = enabled("tidb_allow_mpp", true);
        // Go `SessionVars.EnableSkipScan`, unrecorded: the planner records it
        // where Go reads `GetEnableSkipScan`.
        env.session.enable_skip_scan = self.session_vars().enable_skip_scan_unrecorded();
        env.session.mpp_enforced = env.session.mpp_allowed && enabled("tidb_enforce_mpp", false);
        env.session.tiflash_cop_banned = !enabled(tidb_vardef::tidb_vars::TIDB_ALLOW_TIFLASH_COP, false);
        env.session.tiflash_fast_scan = enabled(tidb_vardef::tidb_vars::TIFLASH_FAST_SCAN, false);
        env.session.enable_late_materialization =
            enabled(tidb_vardef::tidb_vars::TIDB_OPT_ENABLE_LATE_MATERIALIZATION, true);
        env.session.allow_batch_cop = number(tidb_vardef::tidb_vars::TIDB_ALLOW_BATCH_COP, 1.0) as i64;
        env.session.disaggregated_tiflash =
            tidb_config::config_tree::config::get_global_config().disaggregated_tiflash;
        env.session.mpp_join = tidb_planner::plan_cost_ver2::MppJoinSession {
            bcj_threshold_size: number(tidb_vardef::tidb_vars::TIDB_BCJ_THRESHOLD_SIZE, 100.0 * 1024.0 * 1024.0) as i64,
            bcj_threshold_count: number(tidb_vardef::tidb_vars::TIDB_BCJ_THRESHOLD_COUNT, 10.0 * 1024.0) as i64,
            prefer_bcj_by_exchange_data_size: enabled(
                tidb_vardef::tidb_vars::TIDB_PREFER_BCJ_BY_EXCHANGE_DATA_SIZE,
                false,
            ),
            allow_cartesian_bcj: number(tidb_vardef::tidb_vars::TIDB_OPT_CARTESIAN_BCJ, 1.0) as i64,
            outer_join_fixed_build_side: enabled(
                tidb_vardef::tidb_vars::TIDB_OPT_MPP_OUTER_JOIN_FIXED_BUILD_SIDE,
                false,
            ),
            tiflash_concurrency_factor: self.session_vars().cop_tiflash_concurrency_factor,
        };
        env.session.enable_chunk_rpc = enabled("tidb_enable_chunk_rpc", true);

        env.cost_factors.index_scan = number("tidb_opt_index_scan_cost_factor", 1.0);
        env.cost_factors.table_row_id_scan = number("tidb_opt_table_rowid_scan_cost_factor", 1.0);
        env.cost_factors.table_range_scan = number("tidb_opt_table_range_scan_cost_factor", 1.0);
        env.cost_factors.table_full_scan = number("tidb_opt_table_full_scan_cost_factor", 1.0);
        env.cost_factors.table_tiflash_scan =
            number("tidb_opt_table_tiflash_scan_cost_factor", 1.0);
        env.cost_factors.index_reader = number("tidb_opt_index_reader_cost_factor", 1.0);
        env.cost_factors.table_reader = number("tidb_opt_table_reader_cost_factor", 1.0);
        env.cost_factors.index_lookup = number("tidb_opt_index_lookup_cost_factor", 1.0);
        env.cost_factors.index_merge = number("tidb_opt_index_merge_cost_factor", 1.0);
        env.cost_factors.limit = number("tidb_opt_limit_cost_factor", 1.0);
        env.cost_factors.sort = number("tidb_opt_sort_cost_factor", 1.0);
        env.cost_factors.topn = number("tidb_opt_topn_cost_factor", 1.0);
        env.cost_factors.stream_agg = number("tidb_opt_stream_agg_cost_factor", 1.0);
        env.cost_factors.hash_agg = number("tidb_opt_hash_agg_cost_factor", 1.0);
        env.cost_factors.merge_join = number("tidb_opt_merge_join_cost_factor", 1.0);
        env.cost_factors.hash_join = number("tidb_opt_hash_join_cost_factor", 1.0);
        env.cost_factors.index_join = number("tidb_opt_index_join_cost_factor", 1.0);

        let env = Arc::new(env);
        *self.cost_env_cache_ref().borrow_mut() = Some((generation, env.clone()));
        env
    }


    /// Captures the policy a row result keeps after its statement finishes.
    ///
    /// Go's eager cursor attaches a row-container tracker to session memory
    /// and retains the producing statement's chunk bounds. This session
    /// materializes rows before the wire layer takes ownership, so refresh
    /// only the session-memory policy and create the retention handle here.
    /// A complete `StmtContext` would also snapshot planner, expression, sequence, and
    /// user state that result materialization never reads.
    fn result_materialization_authority(&self) -> ResultMaterializationAuthority {
        if let Some(authority) = self.statement_result_authority_ref().borrow().as_ref() {
            return authority.clone().with_current_tso(self.result_read_tso());
        }
        let snapshot = self.statement_var_snapshot();
        let (oom_action, tmp_storage_on_oom) = self.session_vars().statement_memory_policy();
        let authority = self.build_statement_result_authority(
            &snapshot,
            self.session_vars().mem_quota_query,
            oom_action,
            tmp_storage_on_oom,
        );
        self.statement_result_authority_ref()
            .replace(Some(authority.clone()));
        authority.with_current_tso(self.result_read_tso())
    }

    fn result_read_tso(&self) -> crate::CurrentTso {
        if let Some(ts) = &self.statement_snapshot_ts() {
            let read = crate::CurrentTso::default();
            read.publish(*ts);
            read
        } else {
            self.current_tso()
        }
    }

    fn build_statement_result_authority(
        &self,
        snapshot: &StatementVarSnapshot,
        mem_quota: i64,
        oom_action: crate::OomAction,
        tmp_storage_on_oom: bool,
    ) -> ResultMaterializationAuthority {
        self.session_memory_ref()
            .configure(mem_quota, oom_action, tmp_storage_on_oom);
        // Go resets one StmtCtx per statement. Planning, execution and
        // metadata contexts share it; replacing it here lets the old tracker
        // detach after a new OOM action is installed and clear that action.
        if let Some(authority) = self.statement_result_authority_ref().borrow().as_ref() {
            if !authority.statement_memory().is_finished() {
                // The tracker is the statement's; the chunk bounds are the
                // session variables as this build reads them (a `SET_VAR`
                // hint lands between the boundary and the executor build).
                return authority
                    .clone()
                    .with_chunk_sizes(snapshot.init_chunk_size, snapshot.max_chunk_size);
            }
        }
        let (stmt_tracker, disk_tracker) = self
            .session_vars()
            .get_or_init_cached_stmt_ctx(tidb_sessionctx::CachedStmtCtx::new)
            .init_statement_trackers(tidb_memory::LABEL_FOR_SQL_TEXT, -1);
        let memory = self.session_memory_ref().statement_with_arbitration_trackers(
            stmt_tracker,
            disk_tracker,
            snapshot.arbitrator_wait_averse,
            snapshot.arbitrator_reserved,
            &self.current_sql_digest_key_ref(),
        );
        self.publish_statement_tracker(memory.stmt_tracker());
        ResultMaterializationAuthority::new(
            memory,
            snapshot.init_chunk_size,
            snapshot.max_chunk_size,
        )
    }

    /// The statement's snapshot of the session time zone, which
    /// `resolve_session_time_zone_value` parsed with
    /// `tidb_timeutil::parse_time_zone` when `time_zone` was set.
    fn session_time_zone(&self) -> crate::SessionTimeZone {
        self.statement_var_snapshot().time_zone.clone()
    }

    /// Go `SessionVars.LockWaitTimeout` as a duration: the wait a pessimistic
    /// lock request carries, read from the parsed variable snapshot rather
    /// than the variable text on every statement.
    #[must_use]
    fn lock_wait_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.statement_var_snapshot().lock_wait_timeout_secs)
    }

    /// The instant every `NOW()` in one statement shares, which Go fixes on
    /// the statement context.
    ///
    /// Go `sessionexpr.getStmtTimestamp`: a `@@timestamp` left at its `0`
    /// default means the live clock, and any other value PINS the statement's
    /// whole time family (`NOW`, `CURDATE`, `UTC_TIMESTAMP`, ...) to that
    /// epoch instant. The split is `math.Modf` on a `float64`, kept here
    /// exactly: `SET timestamp = 1700000000.654321` really does land on
    /// 654320955ns, which is why the truncating readers report `.654320`
    /// while the rounding ones report `.654321`.
    fn statement_clock(&self, zone: &crate::SessionTimeZone) -> (i64, u32, i32) {
        use crate::SessionTimeZone;
        let pinned = self.statement_var_snapshot().timestamp;
        let utc = chrono::Utc::now();
        let (seconds, nanos) = match pinned {
            #[expect(clippy::cast_possible_truncation, reason = "Go's int64(seconds)")]
            #[expect(clippy::cast_sign_loss, reason = "@@timestamp's MinValue is 0")]
            Some(timestamp) => (
                timestamp.trunc() as i64,
                (timestamp.fract() * 1e9) as u32 % 1_000_000_000,
            ),
            None => (utc.timestamp(), utc.timestamp_subsec_nanos()),
        };
        let offset = match zone {
            SessionTimeZone::Local => {
                use chrono::TimeZone;
                let at = chrono::DateTime::from_timestamp(seconds, nanos)
                    .unwrap_or(utc)
                    .naive_utc();
                chrono::Offset::fix(&chrono::Local.offset_from_utc_datetime(&at)).local_minus_utc()
            }
            SessionTimeZone::Fixed { offset_secs, .. } => *offset_secs,
            SessionTimeZone::Named(zone) => {
                use chrono::TimeZone;
                // A named zone's offset is a property of the INSTANT (DST), so
                // it has to be taken at the statement's own instant -- the
                // pinned one when `@@timestamp` fixes the clock.
                let at = chrono::DateTime::from_timestamp(seconds, nanos)
                    .unwrap_or(utc)
                    .naive_utc();
                chrono::Offset::fix(&zone.offset_from_utc_datetime(&at)).local_minus_utc()
            }
        };
        (seconds, nanos, offset)
    }

    /// The evaluation context for one statement, which is Go's
    /// `StatementContext`.
    ///
    /// The division-by-zero level is the only group modelled so far: Go warns
    /// for a query, and for a DML statement resolves it from `sql_mode` --
    /// without `ERROR_FOR_DIVISION_BY_ZERO` the condition is ignored, a
    /// non-strict mode warns, and the default strict mode fails the statement.
    /// The sequences a statement of this session may read, over the catalog it
    /// sees (a stale transaction's historical schema inside `BEGIN ... AS OF`).
    ///
    /// Only the NAMES are snapshotted: the allocators are `Arc` handles, so
    /// consuming a value through one moves the counter the catalog holds. That
    /// is deliberate and matches Go, where `NEXTVAL` allocates in its own meta
    /// transaction -- see `with_statement_stage`'s note about a storage whose
    /// clone shares a handle rather than copying by value.
    fn sequence_snapshot(&self) -> Arc<tidb_infoschema::SequenceSnapshot> {
        if let Some(cached) = self.cached_sequence_snapshot() {
            return cached;
        }
        let snapshot = |catalog: &crate::SessionExtendedInfoSchema| {
            Arc::new(tidb_infoschema::SequenceSnapshot::new(
                catalog,
                &self.session_vars().current_db,
            ))
        };
        // The statement itself reports a poisoned catalog.
        self.with_txn_catalog(snapshot).unwrap_or_default()
    }

    /// The scanner-facing half of `@@sql_mode`: the input Go hands
    /// `Parser.SetSQLMode`, read fresh at every parse so a `SET sql_mode`
    /// changes the statements AFTER it and no AST built before it.
    ///
    /// Go reads the mode once per statement, in `session.ParseSQL`
    /// (`pkg/session/session.go`), because Go parses once and passes the AST
    /// down. This tier re-parses the raw text in the executor tiers, so the
    /// mode has to travel with the statement; it travels on
    /// [`crate::StmtContext`], which every executor entry already
    /// takes, rather than on ~30 separate parameters.
    fn scanner_sql_mode(&self) -> tidb_lexer::SqlMode {
        let vars = self.session_vars();
        let mut sql_mode = vars.sql_mode();
        // Go `session.ParseSQL`: an internal session (`isInternal`, Go
        // `InRestrictedSQL`) parses without NO_BACKSLASH_ESCAPES
        // (`mysql.DelSQLMode`).
        if vars.restricted_sql {
            sql_mode = tidb_mysql::SqlMode(sql_mode.0 & !tidb_mysql::ModeNoBackslashEscapes.0);
        }
        crate::scanner_sql_mode(sql_mode)
    }

    /// Parses one statement of THIS session, under the `sql_mode` in force
    /// right now. Go's `session.ParseSQL` is the same single door; every
    /// session-tier parse goes through here so no call site decides on its own
    /// that a scanner flag does not apply to it.
    /// [`Self::parse`] for a front end outside this crate, so a caller that
    /// asks this session several parse-only questions about one statement can
    /// pay for the parse once and hand the tree to each. The `sql_mode` used
    /// is this session's, which is the whole point: a front end must not lex
    /// with a mode of its own.
    fn parse_statement(&self, sql: &str) -> Result<tidb_ast::Stmt, DriverError> {
        let started = std::time::Instant::now();
        let stmt = self.parse(sql);
        // Go observes the parse histogram only after a successful parse
        // (`session.Parse` returns on the error path before observing).
        if stmt.is_ok() {
            self.observe_parse_duration(started.elapsed().as_secs_f64(), false);
        }
        stmt
    }

    fn parse(&self, sql: &str) -> Result<tidb_ast::Stmt, DriverError> {
        self.parse_with_config(sql, self.session_vars().build_parser_config())
    }

    /// Go `ParseWithParams` for internal SQL, which calls `ParseSQL` with no
    /// parse params ("Do no respect the settings from clients, if it is for
    /// internal usage"): text this tier wrote or restored is UTF-8, so the
    /// scanner keeps its default client and connection encodings.
    fn parse_internal(&self, sql: &str) -> Result<tidb_ast::Stmt, DriverError> {
        let defaults = tidb_parser::ParserConfig::default();
        self.parse_with_config(
            sql,
            tidb_parser::ParserConfig {
                charset_client: defaults.charset_client,
                charset_connection: defaults.charset_connection,
                ..self.session_vars().build_parser_config()
            },
        )
    }

    fn parse_with_config(
        &self,
        sql: &str,
        config: tidb_parser::ParserConfig,
    ) -> Result<tidb_ast::Stmt, DriverError> {
        let parsed =
            tidb_parser::parse_with_sql_mode_and_config(sql, self.scanner_sql_mode(), config);
        parsed.map_err(|e| match e.terror {
            Some(proto) => DriverError::from((proto).gen_with_stack(e.message)),
            // Go's session layer wraps a positional parser error through
            // `util.SyntaxError`, whose message body is the parser's own
            // `line L column C near "..."` text — not a Debug dump.
            None => DriverError::from(tidb_util::misc::syntax_error(e.compatibility_message(sql))),
        })
    }

    /// The statement context a session-aware DDL front end must carry through
    /// parsing, default admission, and catalog persistence.
    ///
    /// DDL uses the query-shaped context because it does not write table rows,
    /// while its default checks still consult the captured strict/date modes
    /// and session time zone.
    fn ddl_statement_context(&self) -> crate::StmtContext {
        // Go DDL reads `SessionVars.ForeignKeyChecks` (`checkTableForeignKeysValid`,
        // `CreateTableArgs.FKCheck`); the read-shaped context leaves it at ON.
        // `metabuild.WithClusteredIndexDefMode` reads `@@tidb_enable_clustered_index`.
        // `metabuild.WithShardRowIDBits` / `WithPreSplitRegions` read
        // `@@tidb_shard_row_id_bits` / `@@tidb_pre_split_regions`
        // (`TidbOptUint64`, so an unreadable value is the default 0).
        let uint_var = |name: &str| {
            self.session_vars()
                .system_value(name)
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0)
        };
        let context = self
            .statement_context(false)
            .with_ddl_enable_row_level_checksum(self.session_vars().enable_row_level_checksum)
            .with_foreign_key_checks(self.foreign_key_checks())
            .with_clustered_index_def_mode(self.clustered_index_mode())
            .with_shard_row_id_defaults(
                uint_var(tidb_vardef::tidb_vars::TIDB_SHARD_ROW_ID_BITS),
                uint_var(tidb_vardef::tidb_vars::TIDB_PRE_SPLIT_REGIONS),
            );
        let reorg_vars = self.ddl_reorg_vars(&context);
        let context = context.with_ddl_reorg_vars(reorg_vars);
        // Go's DDL executor changes the session's own table locks.
        match self.table_lock_context() {
            Some(locks) => context.with_table_lock_context(locks),
            None => context,
        }
    }

    /// The values Go `NewDDLReorgMeta` / `initJobReorgMetaFromVariables`
    /// read off the session for a reorganizing job.
    fn ddl_reorg_vars(&self, context: &crate::StmtContext) -> crate::DdlReorgVars {
        use tidb_vardef::tidb_vars;
        let defaults = crate::DdlReorgVars::default();
        let int_var = |name: &str, default: i64| {
            self.session_vars()
                .system_value(name)
                .ok()
                .and_then(|value| value.parse::<i64>().ok())
                .unwrap_or(default)
        };
        let bool_var = |name: &str, default: bool| {
            self.session_vars().system_value(name).map_or(default, |value| {
                tidb_vardef::option_values::tidb_opt_on(&value)
            })
        };
        // Go `ddlutil.GetTimeZone`: a loadable zone name with offset 0, else
        // no name with the zone's current offset (Go's fixed zones are
        // `time.FixedZone("", offset)`).
        let (time_zone_name, time_zone_offset) = match context.session_zone() {
            tidb_datatype::SessionTimeZone::Named(zone) => (zone.name().to_owned(), 0),
            tidb_datatype::SessionTimeZone::Local => ("Local".to_owned(), 0),
            tidb_datatype::SessionTimeZone::Fixed { name, offset_secs } => {
                if name.parse::<chrono_tz::Tz>().is_ok() {
                    (name, 0)
                } else {
                    (String::new(), i64::from(offset_secs))
                }
            }
        };
        crate::DdlReorgVars {
            worker_count: int_var(
                tidb_vars::TIDB_DDL_REORG_WORKER_COUNT,
                defaults.worker_count,
            ),
            batch_size: int_var(tidb_vars::TIDB_DDL_REORG_BATCH_SIZE, defaults.batch_size),
            // Go `initJobReorgMetaFromVariables`:
            // `vardef.DDLReorgMaxWriteSpeed.Load()`.
            max_write_speed: tidb_vardef::DDL_REORG_MAX_WRITE_SPEED
                .load(std::sync::atomic::Ordering::SeqCst),
            max_dist_task_nodes: int_var(
                tidb_vars::TIDB_MAX_DIST_TASK_NODES,
                defaults.max_dist_task_nodes,
            ),
            enable_dist_task: bool_var(tidb_vars::TIDB_ENABLE_DIST_TASK, defaults.enable_dist_task),
            enable_fast_reorg: tidb_vardef::ENABLE_FAST_REORG
                .load(std::sync::atomic::Ordering::SeqCst),
            target_scope: self
                .session_vars()
                .get_system(tidb_vars::TIDB_SERVICE_SCOPE)
                .unwrap_or_default(),
            resource_group_name: self.current_resource_group().to_owned(),
            enable_ddl_analyze: self
                .session_vars()
                .get_system(tidb_vars::TIDB_ENABLE_DDL_ANALYZE)
                .unwrap_or_else(|_| defaults.enable_ddl_analyze.clone()),
            analyze_version: self
                .session_vars()
                .get_system(tidb_vars::TIDB_ANALYZE_VERSION)
                .unwrap_or_else(|_| defaults.analyze_version.clone()),
            scatter_region: self
                .session_vars()
                .scatter_region().to_owned(),
            time_zone_name,
            time_zone_offset,
            div_precision_increment: int_var(
                tidb_vars::DIV_PRECISION_INCREMENT,
                tidb_vardef::defaults::DEF_DIV_PRECISION_INCREMENT,
            ),
            sql_mode_var: self.session_vars().get_system("sql_mode").unwrap_or_default(),
            time_zone_var: self
                .session_vars()
                .get_system("time_zone")
                .unwrap_or_else(|_| defaults.time_zone_var.clone()),
            mview_execution: tidb_variable::mview_execution::MViewExecutionSessionVars::capture(|name| {
                self.session_vars().get_system(name).ok()
            }),
            initing: tidb_context::ValueStoreContext::value(self, tidb_sessionctx::INITING).is_some(),
        }
    }

    /// Shares evaluation policy and warnings with server-owned ANALYZE sampling.
    #[must_use]
    fn analyze_statement_context(&self) -> crate::StmtContext {
        self.statement_context(false)
    }

    /// Starts a statement executed by a server-owned route and returns the
    /// same statement memory and SQL killer ordinary execution receives.
    #[must_use]
    fn routed_statement_memory(&self) -> crate::StatementMemory {
        self.statement_context(false).statement_memory()
    }

    /// Resolves a `CREATE [OR REPLACE] VIEW` against this session's catalog
    /// for the cluster DDL route: `Ok(None)` when `sql` is not a CREATE
    /// VIEW; otherwise the `(database, name, or_replace, view)` the cluster
    /// tier publishes. This is Go's shape — `executeCreateView` preprocesses
    /// the body in the executor (failing a bad body at CREATE time) and
    /// hands DDL a finished definition.
    fn resolve_cluster_view(
        &mut self,
        sql: &str,
    ) -> Result<Option<(String, String, bool, crate::ViewDef)>, DriverError> {
        let stmt = self.parse(sql)?;
        self.resolve_cluster_view_parsed(&stmt)
    }

    /// [`Self::resolve_cluster_view`] over an already-parsed statement.
    fn resolve_cluster_view_parsed(
        &mut self,
        stmt: &tidb_ast::Stmt,
    ) -> Result<Option<(String, String, bool, crate::ViewDef)>, DriverError> {
        let tidb_ast::Stmt::Ddl(ddl) = stmt else {
            return Ok(None);
        };
        let tidb_ast::DdlStmt::CreateView(create) = &**ddl else {
            return Ok(None);
        };
        let mut scanned = stmt.clone();
        let has_as_of = tidb_planner::preprocess::preprocess(
            &mut scanned,
            self.preprocess_context(),
        )
        .map_err(crate::driver::planner_error_to_driver)?
        .has_as_of;
        self.refuse_stale_view_body(create, has_as_of)?;
        let create = create.clone();
        let current_db = self.session_vars().current_db.clone();
        let ctx = self.statement_context(false);
        let or_replace = create.or_replace;
        let (database, name, view) = self.with_catalog_mut(|catalog| {
            crate::resolve_view_definition(&create, catalog, &current_db, &ctx)
        })?;
        Ok(Some((database, name, or_replace, view)))
    }

    /// Go `DDLExec.executeCreateView` preprocesses the view's SELECT as a
    /// statement of its own and refuses a stale read there (1356): a table
    /// read `AS OF`, or `tidb_read_staleness`.
    fn refuse_stale_view_body(
        &self,
        create: &tidb_ast::CreateViewStmt,
        has_as_of: bool,
    ) -> Result<(), DriverError> {
        let read_staleness = self
            .session_vars()
            .system_value("tidb_read_staleness")
            .unwrap_or_default()
            .parse::<i64>()
            .unwrap_or(0);
        if !has_as_of && read_staleness == 0 {
            return Ok(());
        }
        let (schema, name) = match create.name.as_slice() {
            [schema, name] => (schema.as_str(), name.as_str()),
            [name] => (self.session_vars().current_db.as_str(), name.as_str()),
            _ => ("", ""),
        };
        Err(DriverError::from(
            tidb_plannererrors::ERR_VIEW_INVALID.gen_with_stack_by_args(&[
                schema.go_to_lower().into(),
                name.go_to_lower().into(),
            ]),
        ))
    }

    /// `tidb_cdc_write_source`, which Go copies into each DDL job
    /// (`job.CDCWriteSource`): a DDL replicated by TiCDC skips BDR admission.
    fn ddl_cdc_write_source(&self) -> u64 {
        self.session_vars()
            .system_value(tidb_vardef::tidb_vars::TIDB_CDC_WRITE_SOURCE)
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0)
    }

    fn statement_context(&self, is_dml: bool) -> crate::StmtContext {
        self.statement_context_ignoring(is_dml, false)
    }

    /// Go `optimizeNoCache`: a statement that is not read-only plans without
    /// TiFlash under a strict `sql_mode`.
    fn tiflash_engine_removed_due_to_strict_sql_mode(&self, stmt: &tidb_ast::Stmt) -> bool {
        self.session_vars().sql_mode().has_strict_mode() && !stmt.is_read_only(true)
    }

    /// Go `ResetContextOfStmt`'s statement-scoped modifiers: the session
    /// snapshot plus the statement's own priority and `SQL_NO_CACHE`. Both
    /// ride the `StmtContext` into every coprocessor request the statement
    /// issues (`SetFromSessionVars`).
    fn statement_context_for_stmt(
        &self,
        stmt: &tidb_ast::Stmt,
        is_dml: bool,
    ) -> crate::StmtContext {
        // Go `ResetContextOfStmt`: `EXPLAIN FOR CONNECTION` shows the last
        // statement's runtime stats, so it does not reuse their collection.
        let reuse_runtime_stats =
            !matches!(stmt, tidb_ast::Stmt::Admin(admin) if matches!(**admin, tidb_ast::AdminStmt::ExplainFor(_)));
        let mut ctx = self
            .statement_context_of(is_dml, false, stmt.is_read_only(true), reuse_runtime_stats)
            .with_statement_priority(statement_priority(stmt))
            .with_not_fill_cache(crate::sessionctx::statement_not_fill_cache(stmt))
            .with_client_warning_counts(self.sys_error_count(), self.sys_warning_count());
        if self.tiflash_engine_removed_due_to_strict_sql_mode(stmt) {
            ctx = ctx.with_tiflash_engine_removed_due_to_strict_sql_mode();
        }
        ctx
    }

    fn latest_index_schema_snapshot(
        &self,
    ) -> Option<Arc<tidb_infoschema::table_source::LatestIndexSchema>> {
        let mut schema = self.domain_latest_index_schema()?;
        for (_, _, table) in self.local_temporary_tables_ref() {
            Arc::make_mut(&mut schema).table_indexes.insert(
                table.table_id(),
                table.meta().read().indices.iter_deref().collect(),
            );
        }
        Some(schema)
    }

    fn statement_context_for_update_read(
        &self,
        ignore_err: bool,
    ) -> crate::StmtContext {
        self.statement_context_ignoring(true, ignore_err)
    }

    /// [`Self::statement_context`] for a DML statement that carries the
    /// `IGNORE` modifier, which Go's `ResetContextOfStmt` reads off the AST
    /// and folds into every value-level error level.
    /// The cached [`StatementVarSnapshot`], copied again from the session
    /// variables only when a `SET` moved them; see the struct's own doc for
    /// why the GLOBAL-scope reads are NOT in it.
    fn statement_var_snapshot(&self) -> Arc<StatementVarSnapshot> {
        let generation = self.session_vars().generation();
        if let Some(cached) = self.statement_var_cache_ref().borrow().as_ref() {
            if cached.generation == generation {
                return Arc::clone(cached);
            }
        }
        let sql_mode = self.session_vars().sql_mode();
        let executor_concurrency = self.session_vars().executor_concurrency();
        // Go `SessionVars.HashAggPartialConcurrency` / `HashAggFinalConcurrency`:
        // an unset (non-positive) value falls back to `tidb_executor_concurrency`.
        let resolved_concurrency = |concurrency: i64| {
            Some(concurrency)
                .filter(|value| *value > 0)
                .and_then(|value| usize::try_from(value).ok())
                .unwrap_or(executor_concurrency)
        };
        let index_lookup_push_down_policy = match self.session_vars().index_lookup_push_down_policy() {
            "force" => tidb_sessionctx::IndexLookUpPushDownPolicy::Force,
            "affinity-force" => tidb_sessionctx::IndexLookUpPushDownPolicy::AffinityForce,
            _ => tidb_sessionctx::IndexLookUpPushDownPolicy::HintOnly,
        };
        let read_staleness = self.session_vars().read_staleness() != 0;
        let index_lookup_push_down_session =
            tidb_sessionctx::IndexLookupPushDownSession {
                repeatable_read: self.is_isolation("REPEATABLE-READ"),
                // The statement's `GetReplicaRead` replaces this per statement.
                leader_read: self.session_vars().replica_read() == crate::ReplicaReadType::Leader,
                staleness: read_staleness,
                historical_read: self.session_vars().snapshot_ts() != 0,
                max_keys_read: self.session_vars().max_keys_read(true),
                policy: index_lookup_push_down_policy,
            };
        let snapshot = Arc::new(StatementVarSnapshot {
            generation,
            string_type_flags: tidb_datatype::ConversionFlags::default()
                .with_skip_ascii_check(self.session_vars().skip_ascii_check())
                .with_skip_utf8_check(self.session_vars().skip_utf8_check()),
            time_zone: self.session_vars().session_time_zone(),
            connection_charset: (self
                .session_vars()
                .get_system("character_set_connection")
                .unwrap_or_else(|_| "utf8mb4".to_owned())).into(),
            connection_collation: (self
                .session_vars()
                .get_system("collation_connection")
                .unwrap_or_else(|_| "utf8mb4_bin".to_owned())).into(),
            default_collation_for_utf8mb4: self.session_vars().default_collation_for_utf8mb4().to_owned().into(),
            allow_write_row_id: self.session_vars().allow_write_row_id(),
            stable_result_mode: self.session_vars().enable_stable_result_mode(),
            // Go `vardef.IgnoreInlistPlanDigest`: a GLOBAL-only switch.
            ignore_inlist_plan_digest: self
                .session_vars()
                .system_value(tidb_vardef::tidb_vars::TIDB_IGNORE_INLIST_PLAN_DIGEST)
                .is_ok_and(|value| value.eq_ignore_ascii_case("on") || value == "1"),
            enable_tikv_short_circuit_expression: self
                .session_vars()
                .system_value(tidb_vardef::tidb_vars::TIDB_ENABLE_TIKV_SHORT_CIRCUIT_EXPRESSION)
                .is_ok_and(|value| value.eq_ignore_ascii_case("on") || value == "1"),
            sysdate_is_now: self.session_vars().sysdate_is_now(),
            // Only an explicit override: this snapshot outlives the statement,
            // and the hook's live answer would pin `NOW()` to its first read.
            timestamp: self.session_vars().timestamp_override(),
            allow_auto_random_explicit_insert: self.session_vars().allow_auto_rand_explicit_insert(),
            shard_allocate_step: self.session_vars().shard_allocate_step(),
            like_default_escape: if sql_mode.has_no_backslash_escapes_mode()
                && self.session_vars().enable_no_backslash_escapes_in_like()
            {
                0
            } else {
                b'\\'
            },
            week_format: self
                .session_vars()
                .system_value("default_week_format")
                .ok()
                .and_then(|value| value.parse::<i64>().ok())
                .unwrap_or(0),
            div_scale: self.session_vars().div_precision_increment(),
            windowing_use_high_precision: self.session_vars().windowing_use_high_precision(),
            enable_pipelined_window_exec: self.session_vars().enable_pipelined_window_exec(),
            cte_depth: self.session_vars().cte_max_recursion_depth(),
            join_reorder_threshold: self.session_vars().tidb_opt_join_reorder_threshold(),
            default_string_match_selectivity: self.session_vars().default_str_match_selectivity(),
            selectivity_factor: self.session_vars().selectivity_factor(),
            enable_pseudo_for_outdated_stats: self.session_vars().enable_pseudo_for_outdated_stats(),
            stats_load_sync_wait_ms: self.session_vars().stats_load_sync_wait(),
            stats_load_pseudo_timeout: self
                .session_vars()
                .system_value(tidb_vardef::tidb_vars::TIDB_STATS_LOAD_PSEUDO_TIMEOUT)
                .map_or(true, |value| {
                    !value.eq_ignore_ascii_case("OFF") && value != "0"
                }),
            plan_replayer_capture_enabled: self.session_vars().enable_plan_replayer_capture()
                || self.session_vars().enable_plan_replayed_continues_capture(),
            opt_index_prune_threshold: self.session_vars().opt_index_prune_threshold(),
            range_max_size: self.session_vars().range_max_size(),
            range_max_count: self.session_vars().range_max_count(),
            opt_prefix_index_single_scan: self.session_vars().opt_prefix_index_single_scan(),
            prefer_range_scan: self.session_vars().allow_prefer_range_scan(),
            optimizer_use_invisible_indexes: self.session_vars().optimizer_use_invisible_indexes(),
            always_keep_join_key: self.session_vars().always_keep_join_key(),
            allow_agg_push_down: self.session_vars().allow_agg_push_down(),
            enable_3_stage_distinct_agg: self.session_vars().enable_3_stage_distinct_agg(),
            enable_3_stage_multi_distinct_agg: self.session_vars().enable_3_stage_multi_distinct_agg(),
            tiflash_pre_agg_mode: self.session_vars().tiflash_pre_agg_mode().to_owned(),
            partial_ordered_index_for_topn: self.session_vars()
                .opt_partial_ordered_index_for_topn()
                .eq_ignore_ascii_case("COST"),
            enable_unsafe_substitute: self.session_vars().enable_unsafe_substitute(),
            enable_force_inline_cte: self.session_vars().enable_force_inline_cte(),
            enable_mpp_shared_cte_execution: self.session_vars().enable_mpp_shared_cte_execution(),
            advanced_join_hint: self.session_vars().enable_advanced_join_hint(),
            enable_semi_join_rewrite: self.session_vars().enable_semi_join_rewrite(),
            enable_alternative_logical_plans: self.session_vars().enable_alternative_logical_plans(),
            explain_non_evaled_sub_query: self.session_vars().explain_non_evaled_sub_query(),
            allow_in_subq_to_join_and_agg: self.session_vars().set_allow_in_subq_to_join_and_agg(),
            enable_no_decorrelate_in_select: self.session_vars().enable_no_decorrelate_in_select(),
            enable_skew_distinct_agg: self.session_vars().enable_skew_distinct_agg(),
            max_execution_time_ms: self.session_vars().max_execution_time(),
            advanced_join_reorder: self.session_vars().enable_advanced_join_reorder(),
            constraint_check_in_place: self.session_vars().constraint_check_in_place(),
            ordering_index_selectivity_ratio: self.session_vars().opt_ordering_idx_sel_ratio(),
            index_join_max_scan_rows_ratio: self.session_vars().index_join_max_scan_rows_ratio(),
            ordering_index_selectivity_threshold: self.session_vars().opt_ordering_idx_sel_thresh(),
            allow_projection_push_down: self.session_vars().allow_projection_push_down(),
            allow_distinct_agg_push_down: self.session_vars().allow_distinct_agg_push_down(),
            enable_cascades_planner: self.session_vars().enable_cascades_planner(),
            enable_full_outer_join: self.session_vars().enable_full_outer_join(),
            enable_inl_join_inner_multi_pattern: self.session_vars().enable_inl_join_inner_multi_pattern(),
            enable_hash_join: self.session_vars().enable_hash_join(),
            enable_null_aware_anti_join: self.session_vars().optimizer_enable_naaj(),
            limit_push_down_threshold: self.session_vars().limit_push_down_threshold(),
            index_lookup_push_down_session,
            join_reorder_through_proj: self.session_vars().tidb_opt_join_reorder_through_proj(),
            join_reorder_through_sel: self.session_vars().tidb_opt_join_reorder_through_sel(),
            outer_join_reorder: self.session_vars().enable_outer_join_reorder(),
            index_merge: self.session_vars().enable_index_merge(),
            select_limit: self.session_vars().select_limit(),
            static_partition_prune: self
                .session_vars()
                .partition_prune_mode().eq_ignore_ascii_case("static"),
            skip_missing_partition_stats: self.session_vars().skip_missing_partition_stats(),
            noop_funcs_mode: self.session_vars().noop_funcs_mode(false),
            new_only_full_group_by_check: self.session_vars().optimizer_enable_new_only_full_group_by_check(),
            auto_increment_in_generated: self.session_vars().enable_auto_increment_in_generated(),
            primary_key_required: self.session_vars().primary_key_required(),
            tmp_table_max_size: self.session_vars().tmp_table_size(),
            remove_orderby_in_subquery: self.session_vars().remove_orderby_in_subquery(),
            redact_sql: match self
                .session_vars()
                .enable_redact_log()
            {
                "ON" => tidb_parser::RedactMode::Enabled,
                "MARKER" => tidb_parser::RedactMode::Marker,
                _ => tidb_parser::RedactMode::Disabled,
            },
            analyze_version: self.session_vars().analyze_version(),
            rate_limit_action: self.session_vars().enabled_rate_limit_action(),
            lock_wait_timeout_secs: self.session_vars().lock_wait_timeout() / 1000,
            replica_read: self.session_vars().replica_read(),
            coprocessor_read_policy: tidb_distsql::remote_scan::CoprocessorReadPolicy {
                closest_read_threshold: self.session_vars().replica_closest_read_threshold(),
                busy_threshold_ns: self.session_vars().load_based_replica_read_threshold(),
                read_timeout_ms: self.session_vars().tikv_client_read_timeout(),
            },
            isolation_read_engines: self.session_vars().isolation_read_engines().to_owned().into(),
            init_chunk_size: self.session_vars().init_chunk_size(),
            max_chunk_size: self.session_vars().max_chunk_size(),
            max_allowed_packet: self.session_vars().max_allowed_packet(),
            group_concat_max_len: self
                .session_vars()
                .group_concat_max_len(),
            metric_schema_step: self.session_vars().metric_schema_step(),
            metric_schema_range_duration: self.session_vars().metric_schema_range_duration(),
            enable_parallel_apply: self.session_vars().enable_parallel_apply(),
            enable_chunk_rpc: self
                .session_vars()
                .system_value(tidb_vardef::tidb_vars::TIDB_ENABLE_CHUNK_RPC)
                .ok()
                .is_none_or(|value| value.eq_ignore_ascii_case("on") || value == "1"),
            allow_derive_topn: self.session_vars().allow_derive_topn(),
            apply_cache_capacity: self.session_vars().mem_quota_apply_cache(),
            hashagg_partial_concurrency: resolved_concurrency(self.session_vars().hash_agg_partial_concurrency()),
            hashagg_final_concurrency: resolved_concurrency(self.session_vars().hash_agg_final_concurrency()),
            block_encryption_mode: self
                .session_vars()
                .system_value("block_encryption_mode")
                .ok()
                .and_then(|value| crate::BlockEncryptionMode::parse(&value))
                .unwrap_or_default(),
            ddl_cdc_write_source: self.ddl_cdc_write_source(),
            ddl_reorg_priority: i64::from(self.session_vars().ddl_reorg_priority()),
            ddl_session_alias: self
                .session_vars()
                .session_alias().to_owned(),
            arbitrator_wait_averse: self.session_vars().mem_arbitrator_wait_averse(),
            arbitrator_reserved: self.session_vars().mem_arbitrator_query_reserved(),
            extra: StatementExtraVars {
                executor_session_vars: {
                    let system = |name: &str| self.session_vars().system_value(name).ok();
                    let enabled = |name: &str, default: bool| {
                        system(name).map_or(default, |value| value.eq_ignore_ascii_case("on") || value == "1")
                    };
                    (
                        system(tidb_vardef::tidb_vars::TIFLASH_FINE_GRAINED_SHUFFLE_BATCH_SIZE)
                            .and_then(|value| value.parse().ok())
                            .unwrap_or(tidb_vardef::defaults::DEF_TIFLASH_FINE_GRAINED_SHUFFLE_BATCH_SIZE as u64),
                        enabled(
                            tidb_vardef::tidb_vars::TIDB_ENABLE_PARALLEL_HASHAGG_SPILL,
                            tidb_vardef::defaults::DEF_TIDB_ENABLE_PARALLEL_HASHAGG_SPILL,
                        ),
                        enabled(
                            tidb_vardef::tidb_vars::TIDB_TRACK_AGGREGATE_MEMORY_USAGE,
                            tidb_vardef::defaults::DEF_TIDB_TRACK_AGGREGATE_MEMORY_USAGE,
                        ),
                        std::sync::Arc::from(system(tidb_vardef::tidb_vars::TIDB_SLOW_QUERY_FILE).unwrap_or_default().as_ref()),
                    )
                },
            tiflash_compute_dispatch_policy: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new("tiflash_compute_dispatch_policy");
                (self.session_vars()
                    .system_value_at(IDX.get())
                    .map(std::borrow::Cow::into_owned)
                    .unwrap_or_else(|_| "consistent_hash".into())).into()
            },
            allow_tiflash_fallback: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new("tidb_allow_fallback_to_tikv");
                self.session_vars()
                    .system_value_at(IDX.get())
                    .is_ok_and(|value| {
                        value
                            .split(',')
                            .any(|engine| engine.trim().eq_ignore_ascii_case("tiflash"))
                    })
            },
            enable_vectorized_expression: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new(
                        tidb_vardef::tidb_vars::TIDB_ENABLE_VECTORIZED_EXPRESSION,
                    );
                static_sys_var_on(self.session_vars(), &IDX, false)
            },
            tiflash_fast_scan: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new(
                        tidb_vardef::tidb_vars::TIFLASH_FAST_SCAN,
                    );
                static_sys_var_on(self.session_vars(), &IDX, false)
            },
            hash_exchange_with_new_collation: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new(
                        tidb_vardef::tidb_vars::TIDB_HASH_EXCHANGE_WITH_NEW_COLLATION,
                    );
                self.session_vars()
                    .system_value_at(IDX.get())
                    .map_or(
                        tidb_vardef::defaults::DEF_TIDB_HASH_EXCHANGE_WITH_NEW_COLLATION,
                        |value| tidb_vardef::option_values::tidb_opt_on(&value),
                    )
            },
            enable_adaptive_limit_scan: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new(
                        tidb_vardef::tidb_vars::TIDB_ENABLE_ADAPTIVE_LIMIT_SCAN,
                    );
                self.session_vars()
                    .system_value_at(IDX.get())
                    .map_or(
                        tidb_vardef::defaults::DEF_TIDB_ENABLE_ADAPTIVE_LIMIT_SCAN,
                        |value| tidb_vardef::option_values::tidb_opt_on(&value),
                    )
            },
            dist_sql_scan_concurrency: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new(
                        tidb_vardef::tidb_vars::TIDB_DIST_SQL_SCAN_CONCURRENCY,
                    );
                self.session_vars()
                    .system_value_at(IDX.get())
                    .ok()
                    .and_then(|value| value.parse::<u64>().ok())
                    .unwrap_or(tidb_vardef::defaults::DEF_DIST_SQL_SCAN_CONCURRENCY as u64)
            },
            store_batch_size: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new(
                        tidb_vardef::tidb_vars::TIDB_STORE_BATCH_SIZE,
                    );
                self.session_vars()
                    .system_value_at(IDX.get())
                    .ok()
                    .and_then(|value| value.parse::<u64>().ok())
                    .unwrap_or(tidb_vardef::defaults::DEF_TIDB_STORE_BATCH_SIZE as u64)
            },
            enable_mutation_checker: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new(
                        tidb_vardef::tidb_vars::TIDB_ENABLE_MUTATION_CHECKER,
                    );
                self.session_vars()
                    .system_value_at(IDX.get())
                    .map_or(
                        tidb_vardef::defaults::DEF_TIDB_ENABLE_MUTATION_CHECKER,
                        |value| tidb_vardef::option_values::tidb_opt_on(&value),
                    )
            },
            foreign_key_checks: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new("foreign_key_checks");
                !matches!(
                    self.session_vars().system_value_at(IDX.get()).as_deref(),
                    Ok("OFF") | Ok("off") | Ok("0")
                )
            },
            allow_remove_auto_inc: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new("tidb_allow_remove_auto_inc");
                matches!(
                    self.session_vars().system_value_at(IDX.get()).as_deref(),
                    Ok("ON") | Ok("on") | Ok("1")
                )
            },
            row_format_v2: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new(
                        tidb_vardef::tidb_vars::TIDB_ROW_FORMAT_VERSION,
                    );
                self.session_vars()
                    .system_value_at(IDX.get())
                    .ok()
                    .and_then(|value| value.parse::<i64>().ok())
                    .is_none_or(|version| version != 1)
            },
            lock_unchanged_keys: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new(
                        tidb_vardef::tidb_vars::TIDB_LOCK_UNCHANGED_KEYS,
                    );
                self.session_vars()
                    .system_value_at(IDX.get())
                    .map_or(
                        tidb_vardef::defaults::DEF_TIDB_LOCK_UNCHANGED_KEYS,
                        |value| tidb_vardef::option_values::tidb_opt_on(&value),
                    )
            },
            placement_mode_ignore: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new(
                        tidb_vardef::tidb_vars::TIDB_PLACEMENT_MODE,
                    );
                self.session_vars()
                    .system_value_at(IDX.get())
                    .is_ok_and(|mode| mode.eq_ignore_ascii_case("IGNORE"))
            },
            clustered_index_def_mode: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new("tidb_enable_clustered_index");
                match self.session_vars().system_value_at(IDX.get()) {
                    Ok(value) => tidb_vardef::modes::tidb_opt_enable_clustered(&value),
                    Err(_) => tidb_vardef::modes::ClusteredIndexDefMode(
                        tidb_vardef::defaults::DEF_TIDB_ENABLE_CLUSTERED_INDEX,
                    ),
                }
            },
            auto_increment_step: {
                static INC_IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new("auto_increment_increment");
                static OFF_IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new("auto_increment_offset");
                let read = |idx: &tidb_variable::sysvar::StaticSysVarIndex| {
                    self.session_vars()
                        .system_value_at(idx.get())
                        .ok()
                        .and_then(|value| value.parse::<u64>().ok())
                        .filter(|value| (1..=65535).contains(value))
                        .unwrap_or(1)
                };
                (read(&INC_IDX), read(&OFF_IDX))
            },
            mpp_version: choose_mpp_version_live(self.session_vars()),
            mpp_exchange_compression_mode: mpp_exchange_compression_mode_live(self.session_vars()),
            tiflash_fine_grained_shuffle_session: tiflash_fine_grained_shuffle_session_live(self.session_vars()),
            enable_strict_not_null_check: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new(
                        tidb_vardef::tidb_vars::TIDB_ENABLE_STRICT_NOT_NULL_CHECK,
                    );
                !matches!(
                    self.session_vars().system_value_at(IDX.get()).as_deref(),
                    Ok("OFF" | "off" | "0")
                )
            },
            enable_reusechunk: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new(
                        tidb_vardef::tidb_vars::TIDB_ENABLE_REUSECHUNK,
                    );
                static_sys_var_on(self.session_vars(), &IDX, false)
            },
            dml_batch_size: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new("tidb_dml_batch_size");
                self.session_vars()
                    .system_value_at(IDX.get())
                    .ok()
                    .and_then(|value| value.parse::<i64>().ok())
                    .unwrap_or(0)
            },
            batch_commit: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new("tidb_batch_commit");
                static_sys_var_on(self.session_vars(), &IDX, false)
            },
            batch_delete: {
                static IDX: tidb_variable::sysvar::StaticSysVarIndex =
                    tidb_variable::sysvar::StaticSysVarIndex::new("tidb_batch_delete");
                static_sys_var_on(self.session_vars(), &IDX, false)
            },
            query_cop_store_limit: self.session_vars().query_cop_store_limit() as isize,
            },
            sql_mode,
        });
        *self.statement_var_cache_ref().borrow_mut() = Some(Arc::clone(&snapshot));
        snapshot
    }

    fn statement_context_ignoring(
        &self,
        is_dml: bool,
        ignore_err: bool,
    ) -> crate::StmtContext {
        self.statement_context_of(is_dml, ignore_err, !is_dml, true)
    }

    /// Go `ResetContextOfStmt`'s `*ast.InsertStmt` arm: `IgnoreErr` is the
    /// `IGNORE` modifier that downgrades every value-level error to a
    /// warning, a single-row INSERT keeps its bad-null error under
    /// `tidb_enable_strict_not_null_check`, and the class is what
    /// `StmtContext::push_down_flags` turns into the statement-kind bit of
    /// any coprocessor request the statement's read half issues.
    fn reset_insert_stmt_ctx(
        &self,
        insert: &tidb_ast::InsertStmt,
        stmt: &tidb_ast::Stmt,
    ) -> crate::StmtContext {
        let enable_strict_not_null_check = self.statement_var_snapshot().extra.enable_strict_not_null_check;
        self.statement_context_ignoring(true, insert.ignore)
            // `sc.Priority = stmt.Priority`.
            .with_statement_priority(crate::sessionctx::statement_priority_of(stmt))
            .with_statement_class(tidb_sessionctx::StatementClass::Insert)
            .with_single_insert_bad_null_policy(insert.rows.len() == 1, enable_strict_not_null_check)
    }

    /// Go `ResetUpdateStmtCtx`: the `!strictSQLMode || stmt.IgnoreErr`
    /// levels and `sc.Priority = stmt.Priority`.
    fn reset_update_stmt_ctx(
        &self,
        update: &tidb_ast::UpdateStmt,
        stmt: &tidb_ast::Stmt,
    ) -> crate::StmtContext {
        self.statement_context_for_update_read(update.ignore)
            .with_statement_priority(crate::sessionctx::statement_priority_of(stmt))
            .with_statement_class(tidb_sessionctx::StatementClass::Update)
    }

    /// Go `ResetDeleteStmtCtx`: the `!strictSQLMode || stmt.IgnoreErr`
    /// levels and `sc.Priority = stmt.Priority`.
    fn reset_delete_stmt_ctx(
        &self,
        delete: &tidb_ast::DeleteStmt,
        stmt: &tidb_ast::Stmt,
    ) -> crate::StmtContext {
        self.statement_context_for_update_read(delete.ignore)
            .with_statement_priority(crate::sessionctx::statement_priority_of(stmt))
            .with_statement_class(tidb_sessionctx::StatementClass::Delete)
    }

    /// [`Self::statement_context_ignoring`] for a statement whose Go
    /// `StmtCtx.IsReadOnly` is `read_only`.
    fn statement_context_of(
        &self,
        is_dml: bool,
        ignore_err: bool,
        read_only: bool,
        reuse_runtime_stats: bool,
    ) -> crate::StmtContext {
        // A transaction's reads that skip its own writes (`TABLESAMPLE`, Go
        // `GetSnapshot(TxnCtx.StartTS)`) go to the store snapshot under the
        // session's tables (`ClusterTableStorage::snapshot_first`).
        let mut ctx = self
            .session_statement_context(is_dml, ignore_err, read_only, reuse_runtime_stats)
            .with_hypo_state(
                self.hypo_indexes(),
                Arc::clone(&self.hypo_tiflash_replicas_ref()),
            );
        // Go installs the session's reusable chunk allocator for every
        // statement (`SetAlloc` in `conn.handleQuery`): `chunkPool =
        // NewReuseHookAllocator(NewSyncAllocator(alloc), ...)` when
        // `tidb_enable_reuse_chunk` is on, else nil; the planner may clear it.
        let reuse_chunk = self.statement_var_snapshot().extra.enable_reusechunk;
        // An internal statement (`InRestrictedSQL`) runs in Go in a session
        // of its own that no connection installs an allocator into.
        let allocator = if self.session_vars().restricted_sql {
            None
        } else if let Some(cached) = self.cached_chunk_allocator() {
            Some(cached)
        } else {
            self.chunk_allocator().map(|allocator| {
                let allocator = tidb_chunk::alloc::new_sync_allocator(allocator);
                match self.use_chunk_alloc_flag() {
                    Some(flag) => Arc::new(tidb_chunk::alloc::new_reuse_hook_allocator(allocator, move || {
                        flag.store(true, std::sync::atomic::Ordering::Relaxed);
                    })) as Arc<dyn tidb_chunk::alloc::Allocator>,
                    None => Arc::new(allocator) as Arc<dyn tidb_chunk::alloc::Allocator>,
                }
            })
        };
        ctx = match self.chunk_pool_valid().filter(|_| !self.session_vars().restricted_sql) {
            Some(valid) => ctx.with_session_chunk_alloc(valid, allocator),
            None => ctx.with_statement_chunk_alloc(reuse_chunk, allocator),
        };
        if !self.session_vars().restricted_sql {
            if let Some(slot) = self.statement_chunk_pool_slot() {
                *slot.lock().unwrap_or_else(std::sync::PoisonError::into_inner) =
                    ctx.statement_chunk_pool();
            }
        }
        ctx = ctx.with_result_write_chunk_slot(self.result_write_chunk_slot());
        ctx = ctx.with_dml_max_execution_time(self.session_vars().dml_max_execution_time(), self.dml_timeout_exempt());
        if let Some(txn) = self.txn_redact_diagnostics() {
            ctx.attach_txn_redact_diagnostics(txn);
        }
        ctx
    }

    /// Go `ExecStmt.getMaxExecutionTime`'s exemptions from
    /// `tidb_dml_max_execution_time`: the DML that can commit incrementally.
    fn dml_timeout_exempt(&self) -> tidb_sessionctx::DmlTimeoutExempt {
        let vars = self.session_vars();
        let snapshot = self.statement_var_snapshot();
        let batch_dml = tidb_vardef::ENABLE_BATCH_DML.load(std::sync::atomic::Ordering::Relaxed)
            && snapshot.extra.dml_batch_size > 0
            && !self.in_transaction();
        tidb_sessionctx::DmlTimeoutExempt {
            all: vars.in_non_transactional_dml || snapshot.extra.batch_commit,
            batch_insert: batch_dml && vars.batch_insert(),
            batch_delete: batch_dml && snapshot.extra.batch_delete,
        }
    }

    fn session_statement_context(
        &self,
        is_dml: bool,
        ignore_err: bool,
        read_only: bool,
        reuse_runtime_stats: bool,
    ) -> crate::StmtContext {
        crate::expression_codec_fn::init();
        // Go hands the same `SessionVars` to every expression, which is where
        // `DATABASE()` and `VERSION()` read from.
        let current_db = self.current_db_shared();
        // The session-variable half, parsed once per variable-table
        // generation; see [`StatementVarSnapshot`].
        let snapshot = self.statement_var_snapshot();
        // This setting is instance-scoped, unlike the two cached SESSION
        // checks. A peer's SET GLOBAL must affect the next statement without
        // mutating a context that is already executing.
        let check_mb4 = self.session_vars().check_mb4_value_in_utf8();
        let string_type_flags = snapshot
            .string_type_flags
            .with_skip_utf8mb4_check(!check_mb4);
        let connection_charset = snapshot.connection_charset.clone();
        let connection_collation = snapshot.connection_collation.clone();
        let default_collation_for_utf8mb4 = snapshot.default_collation_for_utf8mb4.clone();
        let allow_write_row_id = snapshot.allow_write_row_id;
        let sysdate_is_now = snapshot.sysdate_is_now;
        let sql_mode = snapshot.sql_mode;
        let allow_auto_random_explicit_insert = snapshot.allow_auto_random_explicit_insert;
        let shard_allocate_step = snapshot.shard_allocate_step;
        let like_default_escape = snapshot.like_default_escape;
        let week_format = snapshot.week_format;
        let div_scale = snapshot.div_scale;
        let windowing_use_high_precision = snapshot.windowing_use_high_precision;
        let enable_pipelined_window_exec = snapshot.enable_pipelined_window_exec;
        let cte_depth = snapshot.cte_depth;
        let join_reorder_threshold = snapshot.join_reorder_threshold;
        let default_string_match_selectivity = snapshot.default_string_match_selectivity;
        let selectivity_factor = snapshot.selectivity_factor;
        let enable_pseudo_for_outdated_stats = snapshot.enable_pseudo_for_outdated_stats;
        let stats_load_sync_wait_ms = snapshot.stats_load_sync_wait_ms;
        let stats_load_pseudo_timeout = snapshot.stats_load_pseudo_timeout;
        let plan_replayer_capture_enabled = snapshot.plan_replayer_capture_enabled;
        let opt_index_prune_threshold = snapshot.opt_index_prune_threshold;
        let range_max_size = snapshot.range_max_size;
        let range_max_count = snapshot.range_max_count;
        let opt_prefix_index_single_scan = snapshot.opt_prefix_index_single_scan;
        let prefer_range_scan = snapshot.prefer_range_scan;
        let optimizer_use_invisible_indexes = snapshot.optimizer_use_invisible_indexes;
        let always_keep_join_key = snapshot.always_keep_join_key;
        let allow_agg_push_down = snapshot.allow_agg_push_down;
        let enable_3_stage_distinct_agg = snapshot.enable_3_stage_distinct_agg;
        let enable_3_stage_multi_distinct_agg = snapshot.enable_3_stage_multi_distinct_agg;
        let tiflash_pre_agg_mode = snapshot.tiflash_pre_agg_mode.as_str();
        let partial_ordered_index_for_topn = snapshot.partial_ordered_index_for_topn;
        let enable_unsafe_substitute = snapshot.enable_unsafe_substitute;
        let enable_force_inline_cte = snapshot.enable_force_inline_cte;
        let enable_mpp_shared_cte_execution = snapshot.enable_mpp_shared_cte_execution;
        let advanced_join_hint = snapshot.advanced_join_hint;
        let enable_semi_join_rewrite = snapshot.enable_semi_join_rewrite;
        let enable_alternative_logical_plans = snapshot.enable_alternative_logical_plans;
        let explain_non_evaled_sub_query = snapshot.explain_non_evaled_sub_query;
        let allow_in_subq_to_join_and_agg =
            if self.stmt_hints_ref().has_allow_in_subq_to_join_and_agg_hint {
                self.stmt_hints_ref().allow_in_subq_to_join_and_agg
            } else {
                snapshot.allow_in_subq_to_join_and_agg
            };
        let enable_no_decorrelate_in_select = snapshot.enable_no_decorrelate_in_select;
        let enable_skew_distinct_agg = snapshot.enable_skew_distinct_agg;
        let max_execution_time_ms = if self.stmt_hints_ref().has_max_execution_time {
            self.stmt_hints_ref().max_execution_time
        } else {
            snapshot.max_execution_time_ms
        };
        let advanced_join_reorder = snapshot.advanced_join_reorder;
        let constraint_check_in_place = snapshot.constraint_check_in_place;
        let ordering_index_selectivity_ratio = snapshot.ordering_index_selectivity_ratio;
        let index_join_max_scan_rows_ratio = snapshot.index_join_max_scan_rows_ratio;
        let ordering_index_selectivity_threshold = snapshot.ordering_index_selectivity_threshold;
        let allow_projection_push_down = snapshot.allow_projection_push_down;
        let allow_distinct_agg_push_down = snapshot.allow_distinct_agg_push_down;
        let enable_cascades_planner = snapshot.enable_cascades_planner;
        let enable_full_outer_join = snapshot.enable_full_outer_join;
        // Not sysvars: read per statement, never from the generation cache.
        let (in_mview_maintenance, in_restricted_sql) =
            (self.session_vars().in_mview_maintenance, self.session_vars().restricted_sql);
        let enable_inl_join_inner_multi_pattern = snapshot.enable_inl_join_inner_multi_pattern;
        let enable_hash_join = snapshot.enable_hash_join;
        let enable_null_aware_anti_join = snapshot.enable_null_aware_anti_join;
        let limit_push_down_threshold = snapshot.limit_push_down_threshold;
        let mut index_lookup_push_down_session = snapshot.index_lookup_push_down_session;
        // Transaction state is not part of the variable-table generation
        // that keys `StatementVarSnapshot`, so read it at every statement
        // boundary like Go reads `TxnCtx.IsStaleness`.
        index_lookup_push_down_session.staleness |= self.txn_is_staleness();
        // Go attaches the domain to the session, not to selected AST kinds.
        // EXPLAIN and ordinary planning must see the same latest infoschema.
        let latest_index_schema = self.latest_index_schema_snapshot();
        let join_reorder_through_proj = snapshot.join_reorder_through_proj;
        let join_reorder_through_sel = snapshot.join_reorder_through_sel;
        let outer_join_reorder = snapshot.outer_join_reorder;
        let index_merge = snapshot.index_merge && !self.stmt_hints_ref().no_index_merge_hint;
        let static_partition_prune = snapshot.static_partition_prune;
        let skip_missing_partition_stats = snapshot.skip_missing_partition_stats;
        let new_only_full_group_by_check = snapshot.new_only_full_group_by_check;
        let remove_orderby_in_subquery = snapshot.remove_orderby_in_subquery;
        let mem_quota = if self.stmt_hints_ref().has_mem_quota_hint {
            self.stmt_hints_ref().mem_quota_query
        } else {
            // Go `ResetContextOfStmt` reads the typed `SessionVars.MemQuotaQuery`
            // at every statement.
            self.session_vars().mem_quota_query
        };
        let replica_read = self.effective_replica_read(snapshot.replica_read, read_only);
        // Go `checkIndexLookUpPushDownSupported` reads the statement's
        // `GetReplicaRead`.
        index_lookup_push_down_session.leader_read = replica_read == crate::ReplicaReadType::Leader;
        // Go's stale provider selects the instance scope independently of the
        // replica preference. tidb_snapshot uses the ordinary provider even
        // though this adapter shares the historical catalog implementation.
        let is_staleness = self.session_vars().snapshot_ts() == 0 && self.txn_is_stale_read();
        let read_replica_scope: std::borrow::Cow<'static, str> =
            if is_staleness || replica_read.is_closest_read() {
                std::borrow::Cow::Owned(tidb_config::config_tree::config::get_txn_scope_from_config())
            } else {
                std::borrow::Cow::Borrowed("global")
            };
        // Go's TiFlash fallback re-runs a statement with TiFlash deleted from
        // `IsolationReadEngines`.
        let isolation_read_engines: Arc<str> = if self.tiflash_fallback() {
            snapshot
                .isolation_read_engines
                .split(',')
                .filter(|engine| !engine.trim().eq_ignore_ascii_case("tiflash"))
                .collect::<Vec<_>>()
                .join(",")
                .into()
        } else {
            Arc::clone(&snapshot.isolation_read_engines)
        };
        let max_allowed_packet = snapshot.max_allowed_packet;
        let group_concat_max_len = snapshot.group_concat_max_len;
        let metric_schema = (snapshot.metric_schema_step, snapshot.metric_schema_range_duration);
        let apply_cache_capacity = snapshot.apply_cache_capacity;
        let enable_parallel_apply = snapshot.enable_parallel_apply;
        let enable_chunk_rpc = snapshot.enable_chunk_rpc;
        let (fine_grained_shuffle_batch_size, parallel_hashagg_spill, track_aggregate_memory, slow_query_file) =
            snapshot.extra.executor_session_vars.clone();
        let allow_derive_topn = snapshot.allow_derive_topn;
        let hashagg_partial_concurrency = snapshot.hashagg_partial_concurrency;
        let hashagg_final_concurrency = snapshot.hashagg_final_concurrency;
        let block_encryption_mode = snapshot.block_encryption_mode;
        let (oom_action, tmp_storage_on_oom) = self.session_vars().statement_memory_policy();
        let result_authority = self.build_statement_result_authority(
            &snapshot,
            mem_quota,
            oom_action,
            tmp_storage_on_oom,
        );
        let statement_memory = result_authority.statement_memory();
        // Go `ResetContextOfStmt` checks this process-wide instance switch on
        // every statement and clears the statement collector while it is OFF.
        // The session collector may outlive a toggle, so its presence alone
        // must not decide whether this statement reports index usage.
        let collect_execution_info = self.session_vars().enable_collect_execution_info();
        let cache = self
            .session_vars()
            .get_or_init_cached_stmt_ctx(tidb_sessionctx::CachedStmtCtx::new);
        let runtime_stats_coll = collect_execution_info.then(|| {
            cache.runtime_stats_coll(reuse_runtime_stats)
        });
        let runtime_stats_source: Option<
            Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>,
        > = runtime_stats_coll.clone().map(|coll| {
            coll as Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>
        });
        // Go `selectResult.updateCopRuntimeStats` feeds the statement's
        // `RuntimeStatsColl` with every response it reads.
        let cop_response_sink: Option<Arc<dyn crate::CopResponseSink>> =
            match &runtime_stats_coll {
                Some(coll) => Some(Arc::new(
                    crate::statement_cop_stats::RuntimeStatsCollSink::new(
                        Arc::clone(coll),
                        self.statement_cop_response_sink(),
                    )
                    .with_in_restricted_sql(self.session_vars().restricted_sql),
                )),
                None => self.statement_cop_response_sink(),
            };
        let index_usage_collector = if collect_execution_info {
            self.session_index_usage_collector_ref()
                .as_ref()
                .map(|session| cache.index_usage_collector(session))
        } else {
            None
        };
        self.statement_result_authority_ref()
            .replace(Some(result_authority));
        let privilege_checks = self.statement_privilege_checks();
        let session_state = crate::StmtContextSessionState {
            mpp_query_info: Arc::clone(&self.mpp_query_info_ref()),
            mpp_server_id: (self.server_id_getter_ref())(),
            tiflash_compute_dispatch_policy: snapshot.extra.tiflash_compute_dispatch_policy.clone(),
            allow_tiflash_fallback: snapshot.extra.allow_tiflash_fallback,
            handles: self.statement_session_handles(),
            runaway: Arc::clone(self.statement_runaway_ref()),
            breakpoint_notify_func: self.breakpoint_notify_func(),
            current_tso: self.current_tso(),
            staged_writes: if self.has_statement_snapshot() {
                std::sync::Arc::default()
            } else {
                std::sync::Arc::clone(&self.staged_writes_ref())
            },
            txn_temporary_tables: Arc::clone(self.txn_temporary_tables_ref()),
            txn_cached_tables: Arc::clone(self.txn_cached_tables_ref()),
            temporary_table_data: self.temporary_table_data_ref().cloned(),
            txn_store: self.txn_store(),
            shared: Arc::clone(self.stmt_ctx_shared()),
            sequences: Some(self.sequence_snapshot()),
            resource_group_name: match self.active_resource_group() {
                "default" => std::borrow::Cow::Borrowed("default"),
                name => std::borrow::Cow::Owned(name.to_owned()),
            },
            isolation_read_engines,
            select_limit: snapshot.select_limit,
            connection_charset,
            connection_collation,
            default_collation_for_utf8mb4,
            dynamic_privilege: privilege_checks.dynamic,
            schema_read_only_write: privilege_checks.schema_read_only_write,
            sequence_read_only_check: self.sequence_read_only_check(),
            view_definer_privilege: privilege_checks.view_definer,
            session_privilege: privilege_checks.session,
            mdl_related_table: self.mdl_related_table_recorder(),
            session_txn_future: self.session_txn_future(),
            locked_tables: self.locked_tables(),
            point_plan_val: self.point_plan_val(),
            ddl_sql_mode: sql_mode.0,
        };
        if !is_dml {
            let hints = self.stmt_hints_ref();
            let cacheable_vars = !hints.query_has_hints
                && !hints.has_allow_in_subq_to_join_and_agg_hint
                && !hints.has_max_execution_time
                && !hints.no_index_merge_hint
                && !hints.has_mem_quota_hint
                && !self.tiflash_fallback();
            let vars = self.session_vars();
            let client_found_rows =
                vars.client_capability & tidb_mysql::consts::ClientFoundRows != 0;
            let enable_check_constraint = self.enable_check_constraint();
            let tiflash_replica_read = vars.tiflash_replica_read();
            let var_stamp = cacheable_vars.then(|| {
                let mut h: u64 = 0xcbf2_9ce4_8422_2325;
                let mix = |h: &mut u64, v: u64| {
                    *h ^= v;
                    *h = h.wrapping_mul(0x0000_0100_0000_01b3);
                };
                mix(&mut h, snapshot.generation);
                mix(&mut h, self.pushdown_blacklists().generation());
                mix(&mut h, mem_quota as u64);
                let flags: u64 = u64::from(check_mb4)
                    | (u64::from(tidb_datatype::new_collation_enabled()) << 1)
                    | (u64::from(in_restricted_sql) << 2)
                    | (u64::from(in_mview_maintenance) << 3)
                    | (u64::from(vars.enable_row_level_checksum) << 4)
                    | (u64::from(client_found_rows) << 5)
                    | (u64::from(tmp_storage_on_oom) << 6)
                    | (u64::from(matches!(oom_action, crate::OomAction::Cancel)) << 7)
                    | (u64::from(enable_check_constraint) << 8)
                    | (u64::from(vars.enable_mview()) << 9)
                    | ((tiflash_replica_read.0 as u64) << 10);
                mix(&mut h, flags);
                h
            });
            let (base, var_matched) =
                cache.acquire_for_query_with_stamp(statement_memory, session_state, var_stamp);
            let query_ctx = base
            .configure(|ctx| {
                if !var_matched {
                    let optimizer_cost_env = self.optimizer_cost_env(mem_quota, tmp_storage_on_oom);
                    let _ = ctx
                        .with_executor_chunk_sizes(snapshot.init_chunk_size, snapshot.max_chunk_size)
                        .with_allow_remove_auto_inc(self.allow_remove_auto_inc())
                        .with_string_type_flags(string_type_flags)
                        .with_cte_max_recursion_depth(cte_depth)
                        .with_join_reorder_threshold(join_reorder_threshold)
                        .with_advanced_join_reorder(advanced_join_reorder)
                        .with_allow_agg_push_down(allow_agg_push_down)
                        .with_enable_3_stage_distinct_agg(enable_3_stage_distinct_agg)
                        .with_enable_3_stage_multi_distinct_agg(enable_3_stage_multi_distinct_agg)
                        .with_tiflash_pre_agg_mode(tiflash_pre_agg_mode)
                        .with_partial_ordered_index_for_topn(partial_ordered_index_for_topn)
                        .with_ordering_index_selectivity_ratio(ordering_index_selectivity_ratio)
                        .with_index_join_max_scan_rows_ratio(index_join_max_scan_rows_ratio)
                        .with_ordering_index_selectivity_threshold(ordering_index_selectivity_threshold)
                        .with_projection_push_down(allow_projection_push_down)
                        .with_distinct_agg_push_down(allow_distinct_agg_push_down)
                        .with_cascades_planner(enable_cascades_planner)
                        .with_full_outer_join(enable_full_outer_join)
                        .with_mview_maintenance(in_mview_maintenance, in_restricted_sql)
                        .with_inl_join_inner_multi_pattern(enable_inl_join_inner_multi_pattern)
                        .with_enable_hash_join(enable_hash_join)
                        .with_enable_null_aware_anti_join(enable_null_aware_anti_join)
                        .with_limit_push_down_threshold(limit_push_down_threshold)
                        .with_optimizer_fix_control(vars.optimizer_fix_control().clone())
                        .with_optimizer_cost_env(optimizer_cost_env)
                        .with_enable_vectorized_expression(snapshot.extra.enable_vectorized_expression)
                        .with_hashagg_concurrency(
                            hashagg_partial_concurrency,
                            hashagg_final_concurrency,
                        )
                        .with_join_reorder_through_proj(join_reorder_through_proj)
                        .with_join_reorder_through_sel(join_reorder_through_sel)
                        .with_outer_join_reorder(outer_join_reorder)
                        .with_index_merge(index_merge)
                        .with_no_index_merge_hint(hints.no_index_merge_hint)
                        .with_pushdown_blacklists(self.pushdown_blacklists().snapshot())
                        .with_enable_stable_result_mode(snapshot.stable_result_mode)
                        .with_ignore_inlist_plan_digest(snapshot.ignore_inlist_plan_digest)
                        .with_enable_tikv_short_circuit_expression(snapshot.enable_tikv_short_circuit_expression)
                        .with_allow_write_row_id(allow_write_row_id)
                        .with_static_partition_prune(static_partition_prune)
                        .with_skip_missing_partition_stats(skip_missing_partition_stats)
                        .with_noop_funcs_mode(snapshot.noop_funcs_mode)
                        .with_new_only_full_group_by_check(new_only_full_group_by_check)
                        .with_auto_increment_in_generated(snapshot.auto_increment_in_generated)
                        .with_primary_key_required(
                            !vars.restricted_sql && snapshot.primary_key_required,
                        )
                        .with_tmp_table_max_size(snapshot.tmp_table_max_size)
                        .with_remove_orderby_in_subquery(remove_orderby_in_subquery)
                        .with_enable_redact_log(vars.enable_redact_log())
                        .with_auto_random_policy(allow_auto_random_explicit_insert, shard_allocate_step)
                        .with_client_found_rows(client_found_rows)
                        .with_week_and_division_scale(week_format, div_scale)
                        .with_windowing_use_high_precision(windowing_use_high_precision)
                        .with_pipelined_window_exec(enable_pipelined_window_exec)
                        .with_max_allowed_packet(max_allowed_packet)
                        .with_group_concat_max_len(group_concat_max_len)
                        .with_metric_schema(metric_schema.0, metric_schema.1)
                        .with_apply_cache_capacity(apply_cache_capacity)
                        .with_parallel_apply(enable_parallel_apply)
                        .with_enable_chunk_rpc(enable_chunk_rpc)
                        .with_executor_session_vars(
                            fine_grained_shuffle_batch_size,
                            parallel_hashagg_spill,
                            track_aggregate_memory,
                            slow_query_file.clone(),
                        )
                        .with_allow_derive_topn(allow_derive_topn)
                        .with_block_encryption_mode(block_encryption_mode)
                        .with_parser_config(vars.build_parser_switches())
                        .with_ddl_job_context(
                            snapshot.ddl_cdc_write_source,
                            snapshot.ddl_reorg_priority,
                            snapshot.ddl_session_alias.clone(),
                            Vec::new(),
                        )
                        .with_like_default_escape(like_default_escape)
                        .with_default_string_match_selectivity(default_string_match_selectivity)
                        .with_selectivity_factor(selectivity_factor)
                        .with_pseudo_for_outdated_stats(enable_pseudo_for_outdated_stats)
                        .with_stats_load_policy(
                            stats_load_sync_wait_ms,
                            stats_load_pseudo_timeout,
                            max_execution_time_ms,
                        )
                        .with_plan_replayer_capture(plan_replayer_capture_enabled)
                        .with_opt_index_prune_threshold(opt_index_prune_threshold)
                        .with_range_max_size(range_max_size)
                        .with_range_max_count(range_max_count)
                        .with_opt_prefix_index_single_scan(opt_prefix_index_single_scan)
                        .with_prefer_range_scan(prefer_range_scan)
                        .with_optimizer_use_invisible_indexes(optimizer_use_invisible_indexes)
                        .with_always_keep_join_key(always_keep_join_key)
                        .with_enable_unsafe_substitute(enable_unsafe_substitute)
                        .with_enable_force_inline_cte(enable_force_inline_cte)
                        .with_enable_mpp_shared_cte_execution(enable_mpp_shared_cte_execution)
                        .with_advanced_join_hint(advanced_join_hint)
                        .with_enable_semi_join_rewrite(enable_semi_join_rewrite)
                        .with_enable_alternative_logical_plans(enable_alternative_logical_plans)
                        .with_explain_non_evaled_sub_query(explain_non_evaled_sub_query)
                        .with_allow_in_subq_to_join_and_agg(allow_in_subq_to_join_and_agg)
                        .with_enable_no_decorrelate_in_select(enable_no_decorrelate_in_select)
                        .with_enable_skew_distinct_agg(enable_skew_distinct_agg)
                        .with_enable_check_constraint(enable_check_constraint)
                        .with_enable_mview(vars.enable_mview())
                        .with_placement_mode_ignore(self.placement_mode_ignore())
                        .with_lock_unchanged_keys(self.lock_unchanged_keys())
                        .with_mpp_exchange_compression_mode(snapshot.extra.mpp_exchange_compression_mode)
                        .with_mpp_version(snapshot.extra.mpp_version)
                        .with_tiflash_fast_scan(snapshot.extra.tiflash_fast_scan)
                        .with_hash_exchange_with_new_collation(snapshot.extra.hash_exchange_with_new_collation)
                        .with_row_encoding_config(row_encoding_config_from(vars, &snapshot))
                        .with_enable_adaptive_limit_scan(snapshot.extra.enable_adaptive_limit_scan)
                        .with_sysdate_is_now(sysdate_is_now)
                        .with_coprocessor_read_policy(snapshot.coprocessor_read_policy.clone())
                        .with_enabled_rate_limit_action(snapshot.rate_limit_action)
                        .with_dist_sql_scan_concurrency(snapshot.extra.dist_sql_scan_concurrency)
                        .with_store_batch_size(snapshot.extra.store_batch_size)
                        .with_tiflash_replica_read(tiflash_replica_read)
                        .with_var_stamp(var_stamp);
                }
                let _ = ctx
                    // A read's error levels do not depend on the mode, but DDL
                    // takes this same context and Go's DDL checks DO read
                    // `SQLMode.HasStrictMode()`. See `StmtContext::with_strict`.
                    .with_strict(sql_mode.has_strict_mode())
                    .with_index_lookup_push_down_session(index_lookup_push_down_session)
                    .with_statement_hooks(self.statement_hooks())
                    .with_request_source(session_request_source(vars))
                    .with_kv_exec_counter(self.statement_kv_exec_counter())
                    .with_cop_response_sink(cop_response_sink.clone())
                    .with_keys_read(crate::KeysReadBudget::new(
                        Arc::clone(&self.statement_keys_read_ref()),
                        vars.max_keys_read(*self.statement_in_select_ref()),
                    ))
                    .with_brief_binary_plan(!self.binary_prepared_execution_ref())
                    .with_in_execute(*self.in_execute_ref())
                    .with_current_db_ref(current_db.as_ref())
                    .with_user_ref(vars.current_user.as_ref(), vars.login_user.as_ref())
                    .with_connection_info_ref(vars.connection_info.as_ref(), &vars.auth_plugin)
                    .with_active_roles_ref(
                        vars.current_user
                            .as_ref()
                            .map(|_| &vars.active_roles),
                    )
                    .with_connection_id(vars.connection_id)
                    .with_selected_lock_keys(self.selected_lock_keys_ref().clone())
                    .with_pessimistic_transaction(self.statement_is_pessimistic())
                    .with_in_transaction(!self.is_autocommit() || self.in_transaction())
                    .with_txn_is_explicit(self.server_status_in_trans())
                    .with_optimistic_transaction(
                        (!self.is_autocommit() || self.in_transaction())
                            && !self.statement_txn_mode().is_pessimistic(),
                    )
                    .with_user_vars(self.user_vars().clone())
                    .with_readonly_user_vars(Arc::clone(self.readonly_user_vars_ref()))
                    .with_previous_statement(vars.last_insert_id, vars.prev_row_count)
                    .with_last_found_rows(vars.last_found_rows)
                    .with_column_stats_usage(self.column_stats_usage_updater())
                    .with_index_usage_collector(index_usage_collector)
                    .with_executor_runtime_stats_source(runtime_stats_source.clone())
                    .with_ruv2_metrics(self.statement_ruv2_metrics())
                    .with_table_delta(std::sync::Arc::clone(&self.transaction_table_delta_ref()))
                    .with_rc_check_ts(self.stmt_rc_check_ts())
                    .with_txn_plan_advisor(self.txn_plan_advisor())
                    .with_weak_consistency(self.stmt_weak_consistency())
                    .with_replica_read(replica_read)
                    .with_read_consistency(read_replica_scope, is_staleness)
                    .with_lazy_clock_or_keep_tz(
                        self.stale_tso_timestamp().or(snapshot.timestamp),
                        || snapshot.time_zone.clone(),
                    );
                if snapshot.extra.query_cop_store_limit > 0 {
                    let _ = ctx.with_query_cop_store_limiter(tidb_kv::new_query_cop_store_limiter(
                        snapshot.extra.query_cop_store_limit,
                    ));
                }
                if let Some(tiflash_info) = self.tiflash_cluster_info() {
                    let _ = ctx.with_tiflash_fine_grained_shuffle(
                        snapshot.extra.tiflash_fine_grained_shuffle_session,
                        Some(tiflash_info),
                    );
                } else if !var_matched {
                    let _ = ctx.with_tiflash_fine_grained_shuffle(
                        snapshot.extra.tiflash_fine_grained_shuffle_session,
                        None,
                    );
                }
                if let Some(latest_index_schema) = latest_index_schema {
                    let _ = ctx.with_latest_info_schema(crate::LatestInfoSchema::new(latest_index_schema));
                }
                if let Some(parameters) = &self.prepared_params_ref() {
                    let _ = ctx.with_prepared_params(Arc::clone(parameters));
                }
            })
            .with_process_plan_info_sink(Arc::clone(&self.process_plan_info_ref()));
            // Go `ResetContextOfStmt`'s `default` branch for a `DoStmt`,
            // which Rust runs as a projection query:
            // `WithIgnoreTruncateErr(true)`, so a truncation in its
            // expressions neither errors nor warns.
            if self.session_vars().stmt_type_is_do {
                return query_ctx.with_truncate_level(tidb_exprctx::ErrorLevel::Ignore);
            }
            return query_ctx;
        }
        let optimizer_cost_env = self.optimizer_cost_env(mem_quota, tmp_storage_on_oom);
        let (increment, offset) = snapshot.extra.auto_increment_step;
        let base = cache.acquire_for_dml(
            sql_mode.has_error_for_division_by_zero_mode(),
            sql_mode.has_strict_mode(),
            ignore_err,
            statement_memory,
            session_state,
        );
        base
        .configure(|ctx| {
            let _ = ctx
                .with_executor_chunk_sizes(snapshot.init_chunk_size, snapshot.max_chunk_size)
                .with_string_type_flags(string_type_flags)
                // Go's optimizer checks the rule blacklist and
                // `AllowDeriveTopN`, and `SetFromSessionVars` sets the scan
                // concurrency, store batch size, rate-limit action and TiFlash
                // replica read, for every statement's plan and requests, a
                // write's read among them.
                .with_pushdown_blacklists(self.pushdown_blacklists().snapshot())
                .with_allow_derive_topn(snapshot.allow_derive_topn)
                .with_enabled_rate_limit_action(snapshot.rate_limit_action)
                .with_dist_sql_scan_concurrency(snapshot.extra.dist_sql_scan_concurrency)
                .with_store_batch_size(snapshot.extra.store_batch_size)
                .with_tiflash_replica_read(self.session_vars().tiflash_replica_read())
                .with_statement_hooks(self.statement_hooks())
                .with_request_source(session_request_source(self.session_vars()))
                .with_kv_exec_counter(self.statement_kv_exec_counter())
                .with_cop_response_sink(cop_response_sink.clone())
                .with_keys_read(crate::KeysReadBudget::new(
                    Arc::clone(&self.statement_keys_read_ref()),
                    self.session_vars().max_keys_read(*self.statement_in_select_ref()),
                ))
                .with_enable_stable_result_mode(snapshot.stable_result_mode)
                .with_ignore_inlist_plan_digest(snapshot.ignore_inlist_plan_digest)
                .with_enable_tikv_short_circuit_expression(snapshot.enable_tikv_short_circuit_expression)
                .with_brief_binary_plan(!self.binary_prepared_execution_ref())
                .with_in_execute(*self.in_execute_ref())
                .with_allow_write_row_id(allow_write_row_id)
                .with_new_only_full_group_by_check(new_only_full_group_by_check)
                .with_auto_increment_in_generated(snapshot.auto_increment_in_generated)
                .with_primary_key_required(
                    !self.session_vars().restricted_sql && snapshot.primary_key_required,
                )
                .with_tmp_table_max_size(snapshot.tmp_table_max_size)
                .with_remove_orderby_in_subquery(remove_orderby_in_subquery)
                .with_current_db(current_db)
                .with_user(
                    self.session_vars().current_user.clone(),
                    self.session_vars().login_user.clone(),
                )
                .with_connection_info(
                    self.session_vars().connection_info.clone(),
                    &self.session_vars().auth_plugin,
                )
                .with_active_roles(
                    self.session_vars().current_user
                        .as_ref()
                        .map(|_| Arc::clone(&self.session_vars().active_roles)),
                )
                .with_connection_id(self.session_vars().connection_id)
                .with_selected_lock_keys(self.selected_lock_keys_ref().clone())
                .with_pessimistic_transaction(self.statement_is_pessimistic())
                .with_in_transaction(!self.is_autocommit() || self.in_transaction())
                .with_txn_is_explicit(self.server_status_in_trans())
                .with_enable_redact_log(self.session_vars().enable_redact_log())
                .with_optimistic_transaction(
                    (!self.is_autocommit() || self.in_transaction())
                        && !self.statement_txn_mode().is_pessimistic(),
                )
                .with_auto_random_policy(allow_auto_random_explicit_insert, shard_allocate_step)
                .with_user_vars(self.user_vars().clone())
                    .with_readonly_user_vars(Arc::clone(self.readonly_user_vars_ref()))
                .with_previous_statement(self.session_vars().last_insert_id, self.session_vars().prev_row_count)
                .with_last_found_rows(self.session_vars().last_found_rows)
                .with_client_found_rows(
                    self.session_vars().client_capability & tidb_mysql::consts::ClientFoundRows != 0,
                )
                .with_week_and_division_scale(week_format, div_scale)
                .with_windowing_use_high_precision(windowing_use_high_precision)
                .with_pipelined_window_exec(enable_pipelined_window_exec)
                .with_max_allowed_packet(max_allowed_packet)
                .with_group_concat_max_len(group_concat_max_len)
                .with_metric_schema(metric_schema.0, metric_schema.1)
                .with_apply_cache_capacity(apply_cache_capacity)
                .with_parallel_apply(enable_parallel_apply)
                .with_enable_chunk_rpc(enable_chunk_rpc)
                .with_executor_session_vars(
                    fine_grained_shuffle_batch_size,
                    parallel_hashagg_spill,
                    track_aggregate_memory,
                    slow_query_file.clone(),
                )
                .with_block_encryption_mode(block_encryption_mode)
                .with_sysdate_is_now(sysdate_is_now)
                .with_replica_read(replica_read)
                .with_coprocessor_read_policy(snapshot.coprocessor_read_policy.clone())
                .with_lazy_clock(
                    self.stale_tso_timestamp().or(snapshot.timestamp),
                    snapshot.time_zone.clone(),
                )
                .with_parser_config(self.session_vars().build_parser_switches())
                .with_ddl_job_context(
                    snapshot.ddl_cdc_write_source,
                    snapshot.ddl_reorg_priority,
                    snapshot.ddl_session_alias.clone(),
                    Vec::new(),
                )
                .with_like_default_escape(like_default_escape)
                .with_default_string_match_selectivity(default_string_match_selectivity)
                .with_selectivity_factor(selectivity_factor)
                .with_pseudo_for_outdated_stats(enable_pseudo_for_outdated_stats)
                .with_stats_load_policy(
                    stats_load_sync_wait_ms,
                    stats_load_pseudo_timeout,
                    max_execution_time_ms,
                )
                .with_plan_replayer_capture(plan_replayer_capture_enabled)
                .with_column_stats_usage(self.column_stats_usage_updater())
                .with_index_usage_collector(index_usage_collector)
                .with_executor_runtime_stats_source(runtime_stats_source.clone())
                    .with_ruv2_metrics(self.statement_ruv2_metrics())
                .with_table_delta(std::sync::Arc::clone(&self.transaction_table_delta_ref()))
                .with_opt_index_prune_threshold(opt_index_prune_threshold)
                .with_range_max_size(range_max_size)
                    .with_range_max_count(range_max_count)
                .with_opt_prefix_index_single_scan(opt_prefix_index_single_scan)
                .with_prefer_range_scan(prefer_range_scan)
                .with_optimizer_use_invisible_indexes(optimizer_use_invisible_indexes)
                .with_always_keep_join_key(always_keep_join_key)
                .with_enable_unsafe_substitute(enable_unsafe_substitute)
                .with_enable_force_inline_cte(enable_force_inline_cte)
                .with_advanced_join_hint(advanced_join_hint)
                .with_enable_semi_join_rewrite(enable_semi_join_rewrite)
                .with_enable_alternative_logical_plans(enable_alternative_logical_plans)
                .with_explain_non_evaled_sub_query(explain_non_evaled_sub_query)
                .with_allow_in_subq_to_join_and_agg(allow_in_subq_to_join_and_agg)
                .with_enable_no_decorrelate_in_select(enable_no_decorrelate_in_select)
                .with_enable_skew_distinct_agg(enable_skew_distinct_agg)
                .with_query_cop_store_limiter(tidb_kv::new_query_cop_store_limiter(
                    self.session_vars().query_cop_store_limit() as isize,
                ))
                .with_auto_increment_step(increment, offset)
                .with_foreign_key_checks(self.foreign_key_checks())
                .with_enable_check_constraint(self.enable_check_constraint())
                .with_enable_mview(self.session_vars().enable_mview())
                .with_placement_mode_ignore(self.placement_mode_ignore())
                    .with_lock_unchanged_keys(self.lock_unchanged_keys())
                    .with_rc_check_ts(self.stmt_rc_check_ts())
                    .with_txn_plan_advisor(self.txn_plan_advisor())
                    .with_mpp_exchange_compression_mode(snapshot.extra.mpp_exchange_compression_mode)
                    .with_mpp_version(snapshot.extra.mpp_version)
                    .with_tiflash_fast_scan(snapshot.extra.tiflash_fast_scan)
                    .with_tiflash_fine_grained_shuffle(
                        snapshot.extra.tiflash_fine_grained_shuffle_session,
                        self.tiflash_cluster_info(),
                    )
                    .with_weak_consistency(self.stmt_weak_consistency())
                    .with_hash_exchange_with_new_collation(snapshot.extra.hash_exchange_with_new_collation)
                    .with_row_encoding_config(row_encoding_config_from(self.session_vars(), &snapshot))
                .with_constraint_check_in_place(constraint_check_in_place)
                .with_enable_mutation_checker(snapshot.extra.enable_mutation_checker)
                .with_enable_adaptive_limit_scan(snapshot.extra.enable_adaptive_limit_scan)
                .with_pessimistic_check_in_prewrite(
                    !self.pessimistic_constraint_check_in_place()
                        && self.in_transaction()
                        && !self.session_vars().restricted_sql
                        && self.session_vars().connection_id.is_some_and(|id| id > 0),
                )
                // Go `optimizeDupKeyCheckForNormalInsert` + `getPessimisticLazyCheckMode`
                // (`pkg/executor/insert.go:331-337,347-350`): normal INSERT uses
                // `DupKeyCheckLazy` whenever constraint checks are disabled OR the
                // statement transaction is pessimistic. The Go auto-commit path still
                // opens a pessimistic transaction under the default `tidb_txn_mode`,
                // so the Rust context must carry that mode before `Txn()` is opened.
                .with_pessimistic_lazy_dup_check(
                    self.statement_txn_mode().is_pessimistic()
                        && self.session_vars().connection_id.is_some_and(|id| id > 0),
                )
                .with_allow_remove_auto_inc(self.allow_remove_auto_inc())
                .with_cte_max_recursion_depth(cte_depth)
                .with_join_reorder_threshold(join_reorder_threshold)
                .with_advanced_join_reorder(advanced_join_reorder)
                .with_allow_agg_push_down(allow_agg_push_down)
                .with_enable_3_stage_distinct_agg(enable_3_stage_distinct_agg)
                .with_enable_3_stage_multi_distinct_agg(enable_3_stage_multi_distinct_agg)
                .with_tiflash_pre_agg_mode(tiflash_pre_agg_mode)
                .with_partial_ordered_index_for_topn(partial_ordered_index_for_topn)
                .with_ordering_index_selectivity_ratio(ordering_index_selectivity_ratio)
                .with_index_join_max_scan_rows_ratio(index_join_max_scan_rows_ratio)
                .with_ordering_index_selectivity_threshold(ordering_index_selectivity_threshold)
                .with_projection_push_down(allow_projection_push_down)
                .with_distinct_agg_push_down(allow_distinct_agg_push_down)
                .with_cascades_planner(enable_cascades_planner)
                .with_full_outer_join(enable_full_outer_join)
                .with_mview_maintenance(in_mview_maintenance, in_restricted_sql)
                .with_inl_join_inner_multi_pattern(enable_inl_join_inner_multi_pattern)
                .with_enable_hash_join(enable_hash_join)
                .with_enable_null_aware_anti_join(enable_null_aware_anti_join)
                .with_limit_push_down_threshold(limit_push_down_threshold)
                .with_index_lookup_push_down_session(index_lookup_push_down_session)
                .with_optimizer_fix_control(self.session_vars().optimizer_fix_control().clone())
                .with_optimizer_cost_env(optimizer_cost_env)
                .with_enable_vectorized_expression(snapshot.extra.enable_vectorized_expression)
                .with_hashagg_concurrency(hashagg_partial_concurrency, hashagg_final_concurrency)
                .with_join_reorder_through_proj(join_reorder_through_proj)
                .with_join_reorder_through_sel(join_reorder_through_sel)
                .with_outer_join_reorder(outer_join_reorder)
                .with_index_merge(index_merge)
                .with_no_index_merge_hint(self.stmt_hints_ref().no_index_merge_hint)
                .with_static_partition_prune(static_partition_prune)
                .with_skip_missing_partition_stats(skip_missing_partition_stats)
                .with_noop_funcs_mode(snapshot.noop_funcs_mode);
            if let Some(parameters) = &self.prepared_params_ref() {
                let _ = ctx.with_prepared_params(Arc::clone(parameters));
            }
            if let Some(latest_index_schema) = latest_index_schema {
                let _ = ctx.with_latest_info_schema(crate::LatestInfoSchema::new(latest_index_schema));
            }
        })
        .with_process_plan_info_sink(Arc::clone(&self.process_plan_info_ref()))
    }

    /// Go `SessionVars.ForeignKeyChecks`, read off `@@foreign_key_checks`.
    /// The registry stores a boolean as `ON`/`OFF`, and an unreadable value
    /// falls back to the ON default rather than silently disabling the
    /// checks.
    fn foreign_key_checks(&self) -> bool {
        self.statement_var_snapshot().extra.foreign_key_checks
    }

    /// Go `SessionVars.AllowRemoveAutoInc`, read off
    /// `@@tidb_allow_remove_auto_inc`. The default is OFF, and unlike
    /// `foreign_key_checks` the safe fallback for an unreadable value is OFF:
    /// dropping AUTO_INCREMENT is the destructive direction.
    fn allow_remove_auto_inc(&self) -> bool {
        self.statement_var_snapshot().extra.allow_remove_auto_inc
    }

    /// Go `vardef.EnableCheckConstraint`, which is a process-wide atomic that
    /// `SetGlobal` writes: the variable is GLOBAL-scope only, so the value a
    /// statement sees is the global one, not a session copy. The registry
    /// defaults it to OFF, and unlike `foreign_key_checks` the safe fallback
    /// for an unreadable value is OFF -- that is what a stock TiDB does.
    fn enable_check_constraint(&self) -> bool {
        self.session_vars().enable_check_constraint()
    }

    /// Go `SessionVars.PlacementMode` (`@@tidb_placement_mode`), `IGNORE`
    /// against `STRICT`.
    /// Go `MutateContext.GetRowEncodingConfig`: `RowEncoder.Enable` follows
    /// `tidb_row_format_version` (1 off, 2 on), and the checksum
    /// `IsRowLevelChecksumEnabled` (the flag, format 2, not internal SQL).
    fn row_encoding_config(&self) -> tidb_tblctx::RowEncodingConfig {
        let snapshot = self.statement_var_snapshot();
        row_encoding_config_from(self.session_vars(), &snapshot)
    }

    fn lock_unchanged_keys(&self) -> bool {
        self.statement_var_snapshot().extra.lock_unchanged_keys
    }

    fn placement_mode_ignore(&self) -> bool {
        self.statement_var_snapshot().extra.placement_mode_ignore
    }

    /// Go `SessionVars.EnableClusteredIndex`, fed to `BuildTableInfo` through
    /// `metabuild.WithClusteredIndexDefMode` (`pkg/ddl/metabuild.go`).
    fn clustered_index_mode(&self) -> tidb_vardef::modes::ClusteredIndexDefMode {
        self.statement_var_snapshot().extra.clustered_index_def_mode
    }

    /// Go `SessionVars.AutoIncrementIncrement` / `AutoIncrementOffset`, which
    /// put an allocated id on the `offset + k * increment` progression.
    fn auto_increment_step(&self) -> (u64, u64) {
        self.statement_var_snapshot().extra.auto_increment_step
    }

    /// Go `ResetContextOfStmt`'s `Prev*` promotion, run at the statement
    /// boundary: what the statement just published becomes what the next one
    /// reads.
    ///
    /// This is the ONE place either value moves. `LAST_INSERT_ID()`,
    /// `@@last_insert_id`, `@@identity` and `ROW_COUNT()` all read the fields
    /// it writes, and the OK packet reads
    /// [`Session::statement_insert_id`]'s own fallback off the same
    /// publication -- so the function and the wire can differ only where Go
    /// itself makes them differ.
    fn publish_statement_status(
        &mut self,
        result: &Result<StatementCompletion, DriverError>,
    ) {
        // The publication outlives a failing statement, exactly as Go's
        // `StmtCtx.LastInsertID` does: `SELECT LAST_INSERT_ID(17), bad()`
        // fails and still moves the id (captured).
        let published = *self
            .published_last_insert_id_ref()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(published) = published {
            self.session_vars_mut().last_insert_id = published;
        }
        // Go `recordSet.Next` at EOF: the count `SetFoundRows` published (a
        // `SQL_CALC_FOUND_ROWS` total), else the rows returned, unless the
        // statement preserves the preceding `FOUND_ROWS()`.
        if let Ok(StatementCompletion::Rows(Some(rows))) = result {
            let shared = self.stmt_ctx_shared();
            let rows = shared.found_rows().unwrap_or(*rows);
            if !shared.preserve_found_rows() {
                self.session_vars_mut().last_found_rows = rows;
            }
        }
        // Go preserves StmtCtx.PrevAffectedRows across SET SESSION_STATES.
        if self.session_vars().in_set_session_states_stmt {
            return;
        }
        self.session_vars_mut().prev_row_count = match self.statement_kind_ref() {
            StatementKind::Select => -1,
            // Go reads `StmtCtx.AffectedRows()`, which a failed statement
            // leaves at whatever it managed to apply -- 0 for a statement
            // that never reached a row.
            StatementKind::Dml => match result {
                Ok(StatementCompletion::Affected(rows)) => {
                    i64::try_from(*rows).unwrap_or(i64::MAX)
                }
                // `EXPLAIN ANALYZE` of a write answers rows; the write added
                // its affected rows to the statement context.
                Ok(StatementCompletion::Rows(_)) => {
                    i64::try_from(*self.statement_affected_rows_ref()).unwrap_or(i64::MAX)
                }
                _ => 0,
            },
            StatementKind::Other => 0,
        };
    }
}

impl<T: crate::stmt_ctx_build::StmtCtxSession> ResetContextOfStmt for T {}

pub enum StatementCompletion {
    Rows(Option<u64>),
    Affected(u64),
    Done,
}

impl From<&StmtOutput> for StatementCompletion {
    fn from(output: &StmtOutput) -> Self {
        match output {
            StmtOutput::Rows { rows, .. } => Self::Rows(Some(rows.len() as u64)),
            StmtOutput::Affected(rows) => Self::Affected(*rows),
            StmtOutput::Done(_) => Self::Done,
        }
    }
}

/// The statement-owned policy a server needs to retain an eager result set.
///
/// It is captured before `SET_VAR` overlays are restored, so a prepared
/// cursor uses the same quota, OOM action, temporary-storage decision, and
/// chunk bound as the statement that produced its rows.
#[derive(Clone)]
pub struct ResultMaterializationAuthority {
    current_tso: Option<crate::CurrentTso>,
    start_ts_guard: Option<Arc<tidb_kv::StartTsGuard>>,
    memory: crate::StatementMemory,
    init_chunk_size: usize,
    max_chunk_size: usize,
}

impl ResultMaterializationAuthority {
    /// Builds a cursor-retention policy captured by a non-pipeline session.
    ///
    /// Production callers should pass the statement's actual memory policy
    /// and the statement's chunk-size bounds; this constructor exists so an
    /// external server-session implementation can support prepared cursors
    /// without a crate-private back door.
    #[must_use]
    pub fn new(
        memory: crate::StatementMemory,
        init_chunk_size: usize,
        max_chunk_size: usize,
    ) -> Self {
        Self {
            memory,
            init_chunk_size,
            max_chunk_size,
            start_ts_guard: None,
            current_tso: None,
        }
    }

    /// The same statement's authority under the chunk bounds a later build
    /// reads.
    #[must_use]
    pub fn with_chunk_sizes(mut self, init_chunk_size: usize, max_chunk_size: usize) -> Self {
        self.init_chunk_size = init_chunk_size;
        self.max_chunk_size = max_chunk_size;
        self
    }

    /// Retains the snapshot across transaction completion until result/cursor close.
    #[must_use]
    pub fn with_start_ts(mut self, start_ts: u64) -> Self {
        self.start_ts_guard = (start_ts != 0 && start_ts != u64::MAX)
            .then(|| Arc::new(tidb_kv::ACTIVE_START_TS.hold(start_ts)));
        self
    }

    /// Tracks lazy activation as well as an already opened eager snapshot.
    #[must_use]
    pub fn with_current_tso(self, current: crate::CurrentTso) -> Self {
        let mut authority = self.with_start_ts(current.value() as u64);
        authority.current_tso = Some(current);
        authority
    }

    /// Transfers the lazy activation handle to the cursor materializer.
    pub fn take_current_tso(&mut self) -> Option<crate::CurrentTso> {
        self.current_tso.take()
    }

    /// Transfers the pin to the connection-owned cursor without releasing it.
    pub fn take_start_ts_guard(&mut self) -> Option<Arc<tidb_kv::StartTsGuard>> {
        self.start_ts_guard.take()
    }

    /// Consumes the authority into its retained memory policy and chunk bounds.
    #[must_use]
    pub fn into_parts(self) -> (crate::StatementMemory, usize, usize) {
        (self.memory, self.init_chunk_size, self.max_chunk_size)
    }

    /// The statement tracker retained by this authority.
    #[must_use]
    pub fn statement_memory(&self) -> crate::StatementMemory {
        self.memory.clone()
    }
}

/// A statement's reusable chunk pool and whether it is still valid.
pub type StatementChunkPool = (
    std::sync::Arc<std::sync::atomic::AtomicBool>,
    std::sync::Arc<dyn tidb_chunk::alloc::Allocator>,
);

/// The session state Go's `ResetContextOfStmt` and the statement-context
/// builders read: Go's `sctx` and the `SessionVars` fields this tier still
/// keeps on the session.
pub trait StmtCtxSession: crate::sessionctx::SessionContext + Sized {
    /// Go `TxnCtx.RedactDiagnostics` of the open transaction, `None` outside
    /// one.
    fn txn_redact_diagnostics(&self) -> Option<Arc<std::sync::atomic::AtomicBool>> {
        None
    }
    /// The session-lifetime handles every statement context shares
    /// ([`tidb_sessionctx::StmtSessionHandles`]), rebuilt by
    /// [`build_statement_session_handles`] only when one of them changed.
    fn statement_session_handles(&self) -> Arc<tidb_sessionctx::StmtSessionHandles>;
    /// The session facts Go's preprocessor reads through `sctx`.
    fn preprocess_context(&self) -> &dyn tidb_planner::preprocess::PreprocessContext;

    /// Go `domain.GetDomain(ctx).StatsHandle()`.
    fn stats_handle(&self) -> std::sync::Arc<tidb_stats_handle::StatsHandle>;
    /// Go `clientConn.chunkAlloc` as `SetAlloc` installs it: the session's
    /// reusable chunk allocator, or none for a session without one.
    fn chunk_allocator(&self) -> Option<tidb_chunk::alloc::ChunkAllocator> {
        None
    }
    /// Go `SessionVars.chunkPool`'s validity for the running statement, set
    /// at the statement's `SetAlloc` and cleared by its planning.
    fn chunk_pool_valid(&self) -> Option<std::sync::Arc<std::sync::atomic::AtomicBool>> {
        None
    }
    /// Where the session keeps the running statement's chunk pool, which
    /// its writer and `handleNoDelayExecutor` draw from.
    fn statement_chunk_pool_slot(&self) -> Option<std::sync::Arc<tidb_goruntime::sync::Mutex<Option<StatementChunkPool>>>> {
        None
    }
    /// Go `StmtCtx.useChunkAlloc`, which the hook `SetAlloc` wraps the
    /// allocator in sets (`SetUseChunkAlloc`).
    fn use_chunk_alloc_flag(&self) -> Option<std::sync::Arc<std::sync::atomic::AtomicBool>> {
        None
    }
    /// The slot the session's writer takes a result's write chunk from when
    /// an executor took it from the allocator (Go `ExplainExec`).
    fn result_write_chunk_slot(
        &self,
    ) -> Option<std::sync::Arc<tidb_goruntime::sync::Mutex<Option<tidb_chunk::chunk::Chunk>>>> {
        None
    }
    /// Go `SessionVars.ResourceGroupName`.
    fn active_resource_group(&self) -> &str;
    /// Go `SessionVars.IsIsolation`: the open transaction's level, else a
    /// waiting `SET TRANSACTION ISOLATION LEVEL` level, else
    /// `transaction_isolation`.
    fn is_isolation(&self, isolation: &str) -> bool {
        let vars = self.session_vars();
        match vars.txn_isolation_level_one_shot_in_use() {
            Some(level) => level.eq_ignore_ascii_case(isolation),
            None => vars
                .system_value("transaction_isolation")
                .is_ok_and(|level| level.eq_ignore_ascii_case(isolation)),
        }
    }
    /// Go `domain.GetDomain(ctx).InfoSchema()`: the domain's latest image.
    fn domain_info_schema(&self) -> std::sync::Arc<tidb_goruntime::sync::Mutex<crate::SessionExtendedInfoSchema>>;
    /// The index view of [`Self::domain_info_schema`], read without copying
    /// the image: every planned statement takes it.
    fn domain_latest_index_schema(
        &self,
    ) -> Option<Arc<tidb_infoschema::table_source::LatestIndexSchema>> {
        Some(self.domain_info_schema().lock().ok()?.latest_index_schema())
    }
    /// Go `tikv.Storage`'s region cache and PD client.
    fn region_store(&self) -> std::sync::Arc<dyn tidb_kv::region_map::RegionStore>;
    /// The server's published pushdown and optimizer-rule blacklists.
    fn pushdown_blacklists(&self) -> &crate::blacklist::PushdownBlacklists;
    /// Go `SessionVars.HypoIndexes`.
    fn hypo_indexes(&self) -> Arc<HypoIndexes>;
    fn has_statement_snapshot(&self) -> bool;
    /// The pinned snapshot timestamp (`tidb_snapshot`) the statement reads at.
    fn statement_snapshot_ts(&self) -> Option<u64>;
    /// Go `SessionVars` / `StmtCtx` state `advisory_locks`, read.
    fn advisory_locks_ref(&self) -> &tidb_sessionctx::advisory_lock_state::AdvisoryLockSession;
    /// Go `SessionVars` / `StmtCtx` state `advisory_locks`, mutably.
    fn advisory_locks_mut(&mut self) -> &mut tidb_sessionctx::advisory_lock_state::AdvisoryLockSession;
    /// Go `SessionVars` / `StmtCtx` state `binary_prepared_execution`, read.
    fn binary_prepared_execution_ref(&self) -> &bool;
    /// Go `SessionVars` / `StmtCtx` state `binary_prepared_execution`, mutably.
    fn binary_prepared_execution_mut(&mut self) -> &mut bool;
    /// The running statement is a text `EXECUTE` (Go's process plan is the
    /// `Execute` plan).
    fn in_execute_ref(&self) -> &bool;
    /// Go `SessionVars` / `StmtCtx` state `cost_env_cache`, read.
    fn cost_env_cache_ref(&self) -> &std::cell::RefCell<Option<(u64, Arc<tidb_planner::find_best_task::coster::CostEnv>)>>;
    /// Go `SessionVars` / `StmtCtx` state `cost_env_cache`, mutably.
    fn cost_env_cache_mut(&mut self) -> &mut std::cell::RefCell<Option<(u64, Arc<tidb_planner::find_best_task::coster::CostEnv>)>>;
    /// Go `SessionVars` / `StmtCtx` state `current_sql_digest_key`, read.
    fn current_sql_digest_key_ref(&self) -> &String;
    /// Go `SessionVars` / `StmtCtx` state `current_sql_digest_key`, mutably.
    fn current_sql_digest_key_mut(&mut self) -> &mut String;
    /// Go `SessionVars` / `StmtCtx` state `executor_first_run_breakpoint`, read.
    fn executor_first_run_breakpoint_ref(&self) -> &Arc<std::sync::atomic::AtomicBool>;
    /// Go `StmtCtx.RunawayChecker` of the running statement.
    fn statement_runaway_ref(&self) -> &Arc<tidb_sessionctx::StatementRunaway>;
    /// Go `SessionVars` / `StmtCtx` state `executor_first_run_breakpoint`, mutably.
    fn executor_first_run_breakpoint_mut(&mut self) -> &mut Arc<std::sync::atomic::AtomicBool>;
    /// Go `SessionVars` / `StmtCtx` state `hypo_tiflash_replicas`, read.
    fn hypo_tiflash_replicas_ref(&self) -> &Arc<tidb_variable::hypo_index::HypoTiFlashReplicas>;
    /// Go `SessionVars` / `StmtCtx` state `hypo_tiflash_replicas`, mutably.
    fn hypo_tiflash_replicas_mut(&mut self) -> &mut Arc<tidb_variable::hypo_index::HypoTiFlashReplicas>;
    /// Go `SessionVars` / `StmtCtx` state `local_temporary_tables`, read.
    fn local_temporary_tables_ref(&self) -> &Vec<(String, String, crate::TableCommon)>;
    /// Go `SessionVars` / `StmtCtx` state `local_temporary_tables`, mutably.
    fn local_temporary_tables_mut(&mut self) -> &mut Vec<(String, String, crate::TableCommon)>;
    /// Go `SessionVars` / `StmtCtx` state `mpp_query_info`, read.
    fn mpp_query_info_ref(&self) -> &Arc<crate::MppQueryInfo>;
    /// Go `SessionVars` / `StmtCtx` state `mpp_query_info`, mutably.
    fn mpp_query_info_mut(&mut self) -> &mut Arc<crate::MppQueryInfo>;
    /// Go `SessionVars` / `StmtCtx` state `phase_durations`, read.
    fn phase_durations_ref(&self) -> &tidb_variable::phase_durations::SessionPhaseDurations;
    /// Go `SessionVars` / `StmtCtx` state `phase_durations`, mutably.
    fn phase_durations_mut(&mut self) -> &mut tidb_variable::phase_durations::SessionPhaseDurations;
    /// Go `SessionVars` / `StmtCtx` state `planned_apply`, read.
    fn planned_apply_ref(&self) -> &Arc<std::sync::atomic::AtomicBool>;
    /// Go `SessionVars` / `StmtCtx` state `planned_apply`, mutably.
    fn planned_apply_mut(&mut self) -> &mut Arc<std::sync::atomic::AtomicBool>;
    /// The current statement's [`tidb_sessionctx::StmtCtxShared`] (Go's
    /// `vars.StmtCtx`), which `ResetContextOfStmt` replaces.
    fn stmt_ctx_shared(&self) -> &Arc<tidb_sessionctx::StmtCtxShared>;
    /// Go `ExecStmt.Ti`'s session cell.
    fn telemetry_info_ref(&self) -> &Arc<tidb_goruntime::sync::Mutex<tidb_sessionctx::telemetry_info::TelemetryInfo>>;
    /// Go `SessionVars` / `StmtCtx` state `prepared_params`, read.
    fn prepared_params_ref(&self) -> &Option<Arc<[Datum]>>;
    /// Go `SessionVars` / `StmtCtx` state `prepared_params`, mutably.
    fn prepared_params_mut(&mut self) -> &mut Option<Arc<[Datum]>>;
    /// Go `SessionVars` / `StmtCtx` state `process_plan_info`, read.
    fn process_plan_info_ref(&self) -> &Arc<tidb_goruntime::sync::Mutex<crate::ProcessPlanInfo>>;
    /// Go `SessionVars` / `StmtCtx` state `process_plan_info`, mutably.
    fn process_plan_info_mut(&mut self) -> &mut Arc<tidb_goruntime::sync::Mutex<crate::ProcessPlanInfo>>;
    /// Go `SessionVars` / `StmtCtx` state `published_last_insert_id`, read.
    fn published_last_insert_id_ref(&self) -> &Arc<tidb_goruntime::sync::Mutex<Option<u64>>>;
    /// Go `SessionVars` / `StmtCtx` state `published_last_insert_id`, mutably.
    fn published_last_insert_id_mut(&mut self) -> &mut Arc<tidb_goruntime::sync::Mutex<Option<u64>>>;
    /// Go `PlanCtxExtended.readonlyUserVars`, read.
    fn readonly_user_vars_ref(&self) -> &Arc<std::collections::HashSet<String>>;
    /// Go `SessionVars` / `StmtCtx` state `rand`, read.
    fn rand_ref(&self) -> &Arc<MysqlRng>;
    /// Go `session.BuiltinFunctionUsageInc`, as the statement's plan context
    /// calls it.
    fn builtin_function_usage_inc_fn(&self) -> Arc<dyn Fn(&str) + Send + Sync>;
    /// Go `SessionVars` / `StmtCtx` state `rand`, mutably.
    fn rand_mut(&mut self) -> &mut Arc<MysqlRng>;
    /// Go `SessionVars` / `StmtCtx` state `retry_auto_ids`, read.
    fn retry_auto_ids_ref(&self) -> &Arc<tidb_goruntime::sync::Mutex<crate::RetryAutoIds>>;
    /// Go `SessionVars` / `StmtCtx` state `retry_auto_ids`, mutably.
    fn retry_auto_ids_mut(&mut self) -> &mut Arc<tidb_goruntime::sync::Mutex<crate::RetryAutoIds>>;
    /// Go `SessionVars` / `StmtCtx` state `row_id_shards`, read.
    fn row_id_shards_ref(&self) -> &Arc<tidb_goruntime::sync::Mutex<crate::RowIdShardGenerator>>;
    /// Go `SessionVars` / `StmtCtx` state `row_id_shards`, mutably.
    fn row_id_shards_mut(&mut self) -> &mut Arc<tidb_goruntime::sync::Mutex<crate::RowIdShardGenerator>>;
    /// Go `SessionVars` / `StmtCtx` state `selected_lock_keys`, read.
    fn selected_lock_keys_ref(&self) -> &Option<tidb_sessionctx::select_lock::SelectedLockKeys>;
    /// Go `SessionVars` / `StmtCtx` state `selected_lock_keys`, mutably.
    fn selected_lock_keys_mut(&mut self) -> &mut Option<tidb_sessionctx::select_lock::SelectedLockKeys>;
    /// Go `SessionVars` / `StmtCtx` state `sequence_last_values`, read.
    fn sequence_last_values_ref(&self) -> &Arc<tidb_goruntime::sync::Mutex<HashMap<i64, i64>>>;
    /// Go `SessionVars` / `StmtCtx` state `sequence_last_values`, mutably.
    fn sequence_last_values_mut(&mut self) -> &mut Arc<tidb_goruntime::sync::Mutex<HashMap<i64, i64>>>;
    /// Go `SessionVars` / `StmtCtx` state `server_id_getter`, read.
    fn server_id_getter_ref(&self) -> &Arc<dyn Fn() -> u64 + Send + Sync>;
    /// Go `SessionVars` / `StmtCtx` state `server_id_getter`, mutably.
    fn server_id_getter_mut(&mut self) -> &mut Arc<dyn Fn() -> u64 + Send + Sync>;
    /// Go `SessionVars` / `StmtCtx` state `session_index_usage_collector`, read.
    fn session_index_usage_collector_ref(&self) -> &Option<Arc<Mutex<tidb_stats_handle_usage_indexusage::SessionIndexUsageCollector>>>;
    /// Go `SessionVars` / `StmtCtx` state `session_index_usage_collector`, mutably.
    fn session_index_usage_collector_mut(&mut self) -> &mut Option<Arc<Mutex<tidb_stats_handle_usage_indexusage::SessionIndexUsageCollector>>>;
    /// Go `SessionVars` / `StmtCtx` state `session_memory`, read.
    fn session_memory_ref(&self) -> &crate::SessionMemory;
    /// Go `SessionVars` / `StmtCtx` state `session_memory`, mutably.
    fn session_memory_mut(&mut self) -> &mut crate::SessionMemory;
    /// Go `SessionVars` / `StmtCtx` state `sql_cpu_usages`, read.
    fn sql_cpu_usages_ref(&self) -> &Arc<tidb_ppcpuusage::SqlCpuUsages>;
    /// Go `StmtCtx.PlanCacheTracker`'s unqualified reason, the statement's.
    fn plan_cache_unqualified_ref(&self) -> &Arc<tidb_goruntime::sync::Mutex<String>>;
    /// Go `SessionVars` / `StmtCtx` state `sql_cpu_usages`, mutably.
    fn sql_cpu_usages_mut(&mut self) -> &mut Arc<tidb_ppcpuusage::SqlCpuUsages>;
    /// Go `SessionVars` / `StmtCtx` state `staged_writes`, read.
    fn staged_writes_ref(&self) -> &std::sync::Arc<tidb_kv::staged_writes::StagedWrites>;
    /// Go `TxnCtx.TemporaryTables`, read.
    fn txn_temporary_tables_ref(&self) -> &tidb_tblctx::temporary_table::TemporaryTables;
    /// Go `TxnCtx.CachedTables`.
    fn txn_cached_tables_ref(&self) -> &tidb_tblctx::temporary_table::CachedTables;
    /// Go `sctx.Txn()`: a handle on the session's store.
    fn txn_store(&self) -> Option<Box<dyn tidb_kv::storage::TableStorage>>;
    /// Go `SessionVars.TemporaryTableData`, read.
    fn temporary_table_data_ref(&self) -> Option<&tidb_variable::temporary_table_data::SessionData>;
    /// Go `SessionVars` / `StmtCtx` state `staged_writes`, mutably.
    fn staged_writes_mut(&mut self) -> &mut std::sync::Arc<tidb_kv::staged_writes::StagedWrites>;
    /// Go `SessionVars` / `StmtCtx` state `statement_affected_rows`, read.
    fn statement_affected_rows_ref(&self) -> &u64;
    /// Go `SessionVars` / `StmtCtx` state `statement_affected_rows`, mutably.
    fn statement_affected_rows_mut(&mut self) -> &mut u64;
    /// Go `SessionVars` / `StmtCtx` state `statement_in_select`, read.
    fn statement_in_select_ref(&self) -> &bool;
    /// Go `SessionVars` / `StmtCtx` state `statement_in_select`, mutably.
    fn statement_in_select_mut(&mut self) -> &mut bool;
    /// Go `SessionVars` / `StmtCtx` state `statement_keys_read`, read.
    fn statement_keys_read_ref(&self) -> &Arc<std::sync::atomic::AtomicU64>;
    /// Go `SessionVars` / `StmtCtx` state `statement_keys_read`, mutably.
    fn statement_keys_read_mut(&mut self) -> &mut Arc<std::sync::atomic::AtomicU64>;
    /// Go `SessionVars` / `StmtCtx` state `statement_kind`, read.
    fn statement_kind_ref(&self) -> &StatementKind;
    /// Go `SessionVars` / `StmtCtx` state `statement_kind`, mutably.
    fn statement_kind_mut(&mut self) -> &mut StatementKind;
    /// Go `SessionVars` / `StmtCtx` state `statement_result_authority`, read.
    fn statement_result_authority_ref(&self) -> &std::cell::RefCell<Option<ResultMaterializationAuthority>>;
    /// Go `SessionVars` / `StmtCtx` state `statement_result_authority`, mutably.
    fn statement_result_authority_mut(&mut self) -> &mut std::cell::RefCell<Option<ResultMaterializationAuthority>>;
    /// Go `ProcessInfo.StmtCtx`: publishes a new statement's memory tracker
    /// to the process list.
    fn publish_statement_tracker(&self, _tracker: &Arc<tidb_memory::Tracker>) {}
    /// Go `SessionVars` / `StmtCtx` state `statement_var_cache`, read.
    fn statement_var_cache_ref(&self) -> &std::cell::RefCell<Option<std::sync::Arc<StatementVarSnapshot>>>;
    /// Go `SessionVars` / `StmtCtx` state `statement_var_cache`, mutably.
    fn statement_var_cache_mut(&mut self) -> &mut std::cell::RefCell<Option<std::sync::Arc<StatementVarSnapshot>>>;
    /// Go `SessionVars.CurrentDB`, `None` while no database is selected,
    /// shared by every statement until a `USE` changes it.
    fn current_db_shared(&self) -> Option<Arc<str>>;
    /// Go `StmtCtx.ColStatsUsage`'s sink: the session statistics
    /// collector's `UpdateColStatsUsage` ([`col_stats_usage_updater`]).
    fn column_stats_usage_updater(&self) -> Option<tidb_sessionctx::ColStatsUsageUpdater>;
    /// Go `SessionVars` / `StmtCtx` state `stmt_hints`, read.
    fn stmt_hints_ref(&self) -> &tidb_hint::StmtHints;
    /// Go `SessionVars` / `StmtCtx` state `stmt_hints`, mutably.
    fn stmt_hints_mut(&mut self) -> &mut tidb_hint::StmtHints;
    /// Go `SessionVars` / `StmtCtx` state `transaction_table_delta`, read.
    fn transaction_table_delta_ref(&self) -> &std::sync::Arc<tidb_variable::table_delta::TableDeltaMap>;
    /// Go `SessionVars` / `StmtCtx` state `transaction_table_delta`, mutably.
    fn transaction_table_delta_mut(&mut self) -> &mut std::sync::Arc<tidb_variable::table_delta::TableDeltaMap>;
    /// Whether a transaction is open (Go `SessionVars.InTxn`, the wire's
    /// `SERVER_STATUS_IN_TRANS`).
    fn in_transaction(&self) -> bool;
    /// Go `SessionVars.TxnCtx.IsExplicit`, which `SetInTxn(true)` sets with
    /// the `ServerStatusInTrans` bit.
    fn server_status_in_trans(&self) -> bool;
    /// Go `StmtCtx.RCCheckTS`, decided when the statement started.
    fn stmt_rc_check_ts(&self) -> bool;
    /// The Go pessimistic provider that takes this statement's
    /// `AdviseOptimizeWithPlan`, if any.
    fn txn_plan_advisor(&self) -> Option<std::sync::Arc<dyn tidb_sessionctx::TxnPlanAdvisor>>;
    /// Go's TiFlash fallback: TiFlash is out of `IsolationReadEngines`.
    fn tiflash_fallback(&self) -> bool;
    /// The TiFlash cluster Go's `handleFineGrainedShuffle` asks, where the
    /// session has one.
    fn tiflash_cluster_info(&self) -> Option<Arc<dyn tidb_sessionctx::TiFlashClusterInfo>>;
    /// Go `StmtCtx.WeakConsistency`, decided when the statement started.
    fn stmt_weak_consistency(&self) -> bool;
    /// Go `SessionVars.IsAutocommit()`: whether each statement stands on its
    /// own, or joins a transaction the session keeps open for it.
    ///
    /// Public because a front end over cluster storage has to open the same
    /// transaction this session will: `SET autocommit = 0` opens one with no
    /// `BEGIN` keyword for anyone to route on, so the variable itself is the
    /// only thing there is to ask, and asking the session keeps it the ONE
    /// answer rather than a second copy that can disagree.
    fn is_autocommit(&self) -> bool;
    /// Go `TxnCtx.IsPessimistic` for the running statement: an explicit or
    /// `autocommit = 0` pessimistic transaction, or the autocommit
    /// statement's implicit transaction when `decideTxnMode` chose
    /// pessimistic (see [`Self::set_autocommit_pessimistic_statement`]).
    fn statement_is_pessimistic(&self) -> bool;
    /// The statement's infoschema, mutably (the in-process tables).
    fn with_catalog_mut<T>(
        &mut self,
        body: impl FnOnce(&mut crate::SessionExtendedInfoSchema) -> Result<T, DriverError>,
    ) -> Result<T, DriverError>;
    /// Session primitive.
    fn statement_txn_mode(&self) -> tidb_vardef::txn_mode::SessionTxnMode;
    /// Whether the open transaction is a stale read (Go `TxnCtx.IsStaleness`).
    fn txn_is_stale_read(&self) -> bool;
    /// Session primitive.
    /// The session's observation of the running statement (its phases and
    /// Go `RegisterSQLAndPlanInExecForTopProfiling`), `None` with no
    /// statement observed.
    fn statement_hooks(&self) -> Option<Arc<dyn tidb_sessionctx::StatementHooks>>;
    /// Session primitive.
    fn statement_kv_exec_counter(&self) -> tidb_topsql_stmtstats::KvExecCounterHandle;
    /// The session's statement ctx values, shared with the transactions and
    /// snapshots its statements use; see [`tidb_kv::StatementKvContextCell`].
    fn statement_kv_context_cell(&self) -> tidb_kv::StatementKvContextCell;
    /// Go `SessionVars.RUV2Metrics` of the running statement, which its
    /// executors record into; `None` outside a recorded statement.
    fn statement_ruv2_metrics(&self) -> Option<Arc<tidb_execdetails::ruv2_metrics::RUV2Metrics>> {
        None
    }
    /// Go `tidb_enable_collect_execution_info`: the statement's consumer of
    /// coprocessor response details, `None` while the instance switch is OFF
    /// (Go's `copIteratorWorker.stats` is only created when it is ON).
    fn statement_cop_response_sink(&self) -> Option<Arc<dyn crate::CopResponseSink>>;
    /// Go `SessionVars.ChooseMppVersion()`: `mpp_version`, the newest when
    /// unspecified.
    fn choose_mpp_version(&self) -> tidb_kv::MppVersion {
        choose_mpp_version_live(self.session_vars())
    }

    /// Go `ChooseMppExchangeCompressionMode()` when `ChooseMppVersion()` is
    /// at least `MppVersionV1` (an unspecified version is the newest), the
    /// compression `EnforceExchangerImpl` gives a sender; NONE otherwise.
    fn mpp_exchange_compression_mode(&self) -> tidb_vardef::modes::ExchangeCompressionMode {
        mpp_exchange_compression_mode_live(self.session_vars())
    }

    /// Go `SessionVars`' inputs to `handleFineGrainedShuffle` and the
    /// session half of `CanTiFlashUseHashJoinV2`.
    fn tiflash_fine_grained_shuffle_session(&self) -> tidb_sessionctx::TiFlashFineGrainedShuffleSession {
        tiflash_fine_grained_shuffle_session_live(self.session_vars())
    }

    /// Go `SessionVars.GetReplicaRead` for a statement whose
    /// `StmtCtx.IsReadOnly` is `read_only`.
    fn effective_replica_read(&self, mode: crate::ReplicaReadType, read_only: bool) -> crate::ReplicaReadType;
    /// The live transaction timestamp authority used by storage integration.
    fn current_tso(&self) -> crate::CurrentTso;
    /// Runs `body` over the catalog the open transaction reads: a stale
    /// transaction's historical schema (Go `TxnCtx.InfoSchema`), otherwise the
    /// session's catalog.
    fn with_txn_catalog<T>(&self, body: impl FnOnce(&crate::SessionExtendedInfoSchema) -> T, ) -> Result<T, DriverError>;
    /// Go `sysvar.go`'s `GetSession` hook on `warning_count`, which returns
    /// `s.SysWarningCount`.
    fn sys_warning_count(&self) -> usize;
    /// Go's matching hook on `error_count`, `s.SysErrorCount`.
    fn sys_error_count(&self) -> usize;
    /// Go `sessionexpr`'s SQL-executor property: the session's restricted
    /// SQL executor (`sctx.GetRestrictedSQLExecutor()`), which builtins read
    /// through `SQLExecutorPropReader`; `None` is a session with no node to
    /// run restricted SQL on.
    fn sql_executor(&self) -> Option<Arc<dyn tidb_sqlexec::RestrictedSqlExecutor>>;
    /// Go `sessionexpr`'s DDL-owner property: whether this node is the DDL
    /// owner (`dom.DDL().OwnerManager().IsOwner()`).
    fn ddl_owner_info(&self) -> Option<Arc<dyn Fn() -> bool + Send + Sync>>;
    /// Go `session.PrepareTSFuture`'s session half for the statement about
    /// to run; `None` for a session with no transaction of its own.
    fn session_txn_future(&self) -> Option<Arc<dyn tidb_sessionctx::SessionTxnFuture>> {
        None
    }
    /// Go `kv.Storage.GetMinSafeTS` of the session's store, which the
    /// statement's `GetStmtMinSafeTime` reads; `None` without a store.
    fn min_safe_ts_provider(&self) -> Option<tidb_sessionctx::MinSafeTsProvider>;
    /// Go `sequenceOperator.checkReadOnly`'s latest-schema check for this
    /// session (bf712cf67f6).
    fn sequence_read_only_check(&self) -> Option<tidb_sessionctx::SequenceReadOnlyCheck> {
        None
    }
    /// The statement's privilege checks, built over one reading of the
    /// session's account ([`StatementPrivilegeChecks`]).
    fn statement_privilege_checks(&self) -> StatementPrivilegeChecks;
    /// Go SessionVars.ConstraintCheckInPlacePessimistic, read live per statement.
    fn pessimistic_constraint_check_in_place(&self) -> bool;
    /// The node's followed cluster schema version, or 0 for a tier with no
    /// cluster to follow -- the same source `ADMIN SHOW DDL` reports. This is
    /// Go's `domainSchemaVer` in `preprocess.go:2264` (the LATEST domain
    /// version, not the transaction's pinned one), which is the version the
    /// metadata-lock recording stamps a table's first use with.
    /// Go `GetRelatedTableForMDL().Store(id, domainSchemaVer)` as the planner
    /// reaches it from `buildDataSource`: each stored table it binds -- a
    /// view's body included -- joins the transaction's map at the node's
    /// schema version then. `None` when this statement locks nothing.
    fn mdl_related_table_recorder(&self) -> Option<crate::MdlRelatedTableRecorder>;
    /// Go `StmtCtx.RelatedTableIDs`, which the planner fills with every
    /// table, view and sequence it resolves. `None` records nothing.
    fn related_table_ids_recorder(&self) -> Option<crate::MdlRelatedTableRecorder> {
        None
    }
    /// Go `StatementContext.GetStaleTSO` as `getStmtTimestamp` reads it before
    /// `@@timestamp`: the statement's stale-read TSO, in seconds, once an
    /// `AS OF` expression installed its provider.
    fn stale_tso_timestamp(&self) -> Option<f64> {
        None
    }
    /// Go `TableLockReadContext`: the table locks this session holds
    /// (`StmtContext::locked_tables`); `None` with table locks disabled.
    fn locked_tables(&self) -> Option<crate::LockedTables>;

    /// Go `sessionctx.Context`'s `TableLockContext`: the session's lock set
    /// the DDL executor changes. `None` outside a session.
    fn table_lock_context(&self) -> Option<tidb_sessionctx::SessionTableLocks> {
        None
    }
    /// Optional session-cached wrapped chunk allocator (avoids allocating a
    /// new `SyncAllocator` + `ReuseHookAllocator` `Arc` per query).
    fn cached_chunk_allocator(&self) -> Option<Arc<dyn tidb_chunk::alloc::Allocator>> {
        None
    }
    /// Optional session-cached sequence snapshot for the current schema version
    /// and database.
    fn cached_sequence_snapshot(&self) -> Option<Arc<tidb_infoschema::SequenceSnapshot>> {
        None
    }
    /// Go `sctx.Value(plannercore.PointPlanKey)`: the
    /// [`crate::driver::PointPlanVal`] a multi-statement query's prefetch
    /// handed the running statement, if any.
    fn point_plan_val(&self) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
        None
    }
    /// The connection's persistent resource group. A statement hint does not
    /// modify this value.
    fn current_resource_group(&self) -> &str;
    /// Session primitive.
    fn breakpoint_notify_func(&self) -> Option<Arc<dyn Fn(String) + Send + Sync + 'static>>;
    /// Go `session.ExecuteStmt`'s parse observation (`session.go:2611`).
    fn observe_parse_duration(&self, seconds: f64, internal: bool);
}

/// An adapter over `update_col_stats_usage`: Go `session.UpdateColStatsUsage` over the session's collector: every
/// item of one planning pass gets the same timestamp.
pub fn col_stats_usage_updater(
    usage: &Option<Arc<tidb_stats_handle_usage::SessionStatsItem>>,
) -> Option<tidb_sessionctx::ColStatsUsageUpdater> {
    let usage = Arc::clone(usage.as_ref()?);
    Some(Arc::new(move |items| {
        usage.update_col_stats_usage(items, std::time::SystemTime::now());
    }))
}

/// Go `SetFromSessionVars`'s `RequestSource`: internal for restricted SQL,
/// the session's `RequestSourceType` and `ExplicitRequestSourceType`.
fn session_request_source(vars: &tidb_variable::SessionVars) -> tidb_kv::RequestSource {
    tidb_kv::RequestSource {
        internal: vars.restricted_sql,
        source_type: vars.request_source_type.clone(),
        explicit_source_type: vars.explicit_request_source_type().to_owned(),
    }
}


/// The session-lifetime handles a statement context reaches, read off the
/// session: what [`StmtCtxSession::statement_session_handles`] shares.
pub fn build_statement_session_handles<S: StmtCtxSession>(session: &S) -> tidb_sessionctx::StmtSessionHandles {
    tidb_sessionctx::StmtSessionHandles {
        sql_executor: session.sql_executor().map(|executor| executor as Arc<dyn tidb_expropt::SqlExecutor>),
        ddl_owner_info: session.ddl_owner_info(),
        min_safe_ts_provider: session.min_safe_ts_provider(),
        before_executor_first_run: Arc::clone(session.executor_first_run_breakpoint_ref()),
        telemetry_info: Arc::clone(session.telemetry_info_ref()),
        global_sysvars: Some(session.session_vars().global_sysvar_accessor()),
        advisory_locks: session.advisory_locks_ref().clone(),
        related_table_ids: session.related_table_ids_recorder(),
        rand_session: Some(Arc::clone(session.rand_ref())),
        builtin_function_usage_inc: Some(session.builtin_function_usage_inc_fn()),
        last_insert_id: Arc::clone(session.published_last_insert_id_ref()),
        retry_auto_ids: Arc::clone(session.retry_auto_ids_ref()),
        row_id_shards: Arc::clone(session.row_id_shards_ref()),
        planned_apply: Arc::clone(session.planned_apply_ref()),
        phase_durations: session.phase_durations_ref().clone(),
        sql_cpu_usages: Some(Arc::clone(session.sql_cpu_usages_ref())),
        plan_cache_unqualified: Some(Arc::clone(session.plan_cache_unqualified_ref())),
        statement_kv_context: Some(session.statement_kv_context_cell()),
        stats_handle: Some(tidb_stats_handle::stmt_ctx::erase_stats_handle(session.stats_handle())),
        sequence_state: Arc::clone(session.sequence_last_values_ref()),
        regions: tidb_kv::region_map::StoreRegions(session.region_store()),
    }
}
