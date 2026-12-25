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

//! SET_VAR hint-updatable system-variable registry from
//! `pkg/sessionctx/variable/setvar_affect.go`.
//!
//! The Go source keeps an exact-name registry used to mark system variables
//! safe for hint updates. This leaf ports the complete registry and lookup
//! predicate only; SysVar mutation, hint parsing/application, validation,
//! planner consumption, and session lifecycle remain external.

/// Source-owned system-variable names verified as SET_VAR-hint updatable.
pub const HINT_UPDATABLE_VARIABLES: [&str; 133] = [
    "tidb_opt_agg_push_down",
    "tidb_opt_derive_topn",
    "tidb_opt_broadcast_cartesian_join",
    "tidb_opt_mpp_outer_join_fixed_build_side",
    "tidb_opt_distinct_agg_push_down",
    "tidb_opt_skew_distinct_agg",
    "tidb_opt_three_stage_distinct_agg",
    "tidb_broadcast_join_threshold_size",
    "tidb_broadcast_join_threshold_count",
    "tidb_prefer_broadcast_join_by_exchange_data_size",
    "tidb_opt_write_row_id",
    "tidb_optimizer_selectivity_level",
    "tidb_enable_new_only_full_group_by_check",
    "tidb_enable_outer_join_reorder",
    "tidb_enable_null_aware_anti_join",
    "tidb_replica_read",
    "tidb_enable_paging",
    "tidb_read_consistency",
    "tidb_distsql_scan_concurrency",
    "tidb_opt_insubq_to_join_and_agg",
    "tidb_opt_prefer_range_scan",
    "tidb_opt_enable_skip_scan",
    "tidb_opt_enable_correlation_adjustment",
    "tidb_opt_limit_push_down_threshold",
    "tidb_opt_correlation_threshold",
    "tidb_opt_correlation_exp_factor",
    "tidb_opt_cpu_factor",
    "tidb_opt_copcpu_factor",
    "tidb_opt_tiflash_concurrency_factor",
    "tidb_opt_network_factor",
    "tidb_opt_scan_factor",
    "tidb_opt_desc_factor",
    "tidb_opt_seek_factor",
    "tidb_opt_memory_factor",
    "tidb_opt_disk_factor",
    "tidb_opt_concurrency_factor",
    "tidb_opt_force_inline_cte",
    "tidb_opt_use_invisible_indexes",
    "tidb_opt_index_prune_threshold",
    "tidb_opt_hash_agg_cost_factor",
    "tidb_opt_hash_join_cost_factor",
    "tidb_opt_index_join_cost_factor",
    "tidb_opt_index_lookup_cost_factor",
    "tidb_opt_index_merge_cost_factor",
    "tidb_opt_index_reader_cost_factor",
    "tidb_opt_index_scan_cost_factor",
    "tidb_opt_limit_cost_factor",
    "tidb_opt_merge_join_cost_factor",
    "tidb_opt_sort_cost_factor",
    "tidb_opt_stream_agg_cost_factor",
    "tidb_opt_table_full_scan_cost_factor",
    "tidb_opt_table_range_scan_cost_factor",
    "tidb_opt_table_reader_cost_factor",
    "tidb_opt_table_rowid_scan_cost_factor",
    "tidb_opt_table_tiflash_scan_cost_factor",
    "tidb_opt_topn_cost_factor",
    "tidb_opt_selectivity_factor",
    "tidb_opt_risk_eq_skew_ratio",
    "tidb_opt_risk_range_skew_ratio",
    "tidb_opt_group_ndv_skew_ratio",
    "tidb_opt_scale_ndv_skew_ratio",
    "tidb_opt_always_keep_join_key",
    "tidb_opt_cartesian_join_order_threshold",
    "tidb_index_join_batch_size",
    "tidb_index_lookup_size",
    "tidb_index_serial_scan_concurrency",
    "tidb_init_chunk_size",
    "tidb_allow_batch_cop",
    "tidb_allow_mpp",
    "tidb_enforce_mpp",
    "tidb_max_bytes_before_tiflash_external_join",
    "tidb_max_bytes_before_tiflash_external_group_by",
    "tidb_max_bytes_before_tiflash_external_sort",
    "tidb_max_chunk_size",
    "tidb_min_paging_size",
    "tidb_max_paging_size",
    "tidb_enable_cascades_planner",
    "tidb_merge_join_concurrency",
    "tidb_index_merge_intersection_concurrency",
    "tidb_opt_projection_push_down",
    "tidb_enable_on_duplicate_expression_reuse",
    "tidb_enable_vectorized_expression",
    "tidb_enable_tikv_short_circuit_expression",
    "tidb_opt_join_reorder_threshold",
    "tidb_opt_enable_advanced_join_reorder",
    "tidb_enable_index_merge",
    "tidb_enable_no_backslash_escapes_in_like",
    "tidb_enable_extended_stats",
    "tidb_isolation_read_engines",
    "tidb_executor_concurrency",
    "tidb_partition_prune_mode",
    "tidb_enable_index_merge_join",
    "tidb_enable_ordered_result_mode",
    "tidb_enable_pseudo_for_outdated_stats",
    "tidb_stats_load_sync_wait",
    "tidb_cost_model_version",
    "tidb_index_join_double_read_penalty_cost_rate",
    "tidb_default_string_match_selectivity",
    "tidb_enable_prepared_plan_cache",
    "tidb_enable_non_prepared_plan_cache",
    "tidb_plan_cache_max_plan_size",
    "tidb_opt_range_max_size",
    "tidb_opt_range_max_count",
    "tidb_opt_advanced_join_hint",
    "tidb_opt_prefix_index_single_scan",
    "tidb_store_batch_size",
    "mpp_version",
    "tidb_enable_inl_join_inner_multi_pattern",
    "tidb_opt_enable_no_decorrelate_in_select",
    "tidb_opt_enable_alternative_logical_plans",
    "tidb_opt_enable_late_materialization",
    "tidb_opt_ordering_index_selectivity_threshold",
    "tidb_opt_ordering_index_selectivity_ratio",
    "tidb_opt_enable_mpp_shared_cte_execution",
    "tidb_opt_fix_control",
    "tidb_runtime_filter_type",
    "tidb_runtime_filter_mode",
    "tidb_session_alias",
    "tidb_opt_objective",
    "mpp_exchange_compression_mode",
    "tidb_allow_fallback_to_tikv",
    "tidb_enable_full_outer_join",
    "tiflash_fastscan",
    "tiflash_fine_grained_shuffle_batch_size",
    "tiflash_fine_grained_shuffle_stream_count",
    "tidb_hash_join_version",
    "tidb_allow_tiflash_cop",
    "tidb_enable_cache_prepare_stmt",
    "tidb_dml_max_execution_time",
    "cte_max_recursion_depth",
    "sql_mode",
    "max_execution_time",
    "tidb_max_keys_read",
];

/// Variables whose `IsHintUpdatableVerified` flag is declared directly on a
/// Go `SysVar`, rather than in `setvar_affect.go`'s source registry.
///
/// These are every `SysVar` literal in `pkg/sessionctx/variable/sysvar.go`
/// that sets `IsHintUpdatableVerified: true`. Keep this separate from
/// [`HINT_UPDATABLE_VARIABLES`] so the source-backed registry remains an
/// exact port while the runtime predicate matches Go's effective flag.
pub const SYSVAR_DECLARED_HINT_UPDATABLE_VARIABLES: [&str; 15] = [
    "group_concat_max_len",
    "max_execution_time",
    "sql_mode",
    "tidb_dml_type",
    "tidb_index_lookup_pushdown_policy",
    "tidb_max_keys_read",
    "tidb_mem_arbitrator_query_reserved",
    "tidb_opt_enable_fuzzy_binding",
    "tidb_opt_fix_control",
    "tidb_opt_partial_ordered_index_for_topn",
    "tidb_opt_prefer_range_scan",
    "tidb_pipelined_dml_resource_policy",
    "tikv_client_read_timeout",
    "time_zone",
    "windowing_use_high_precision",
];

/// Returns whether Go's effective `SysVar` flag allows `name` in SET_VAR.
#[must_use]
pub fn is_hint_updatable_verified(name: &str) -> bool {
    HINT_UPDATABLE_VARIABLES.contains(&name)
        || SYSVAR_DECLARED_HINT_UPDATABLE_VARIABLES.contains(&name)
}
