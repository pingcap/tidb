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

//! The system-variable registry: Go `pkg/sessionctx/variable`'s `sysVars`
//! table plus the value validation `SysVar.ValidateFromType` performs.
//!
//! GENERATED, NOT HAND-WRITTEN: 961 base entries were captured from
//! `sysvar.go`; the four workload-repository entries registered by Go's
//! `pkg/util/workloadrepo.init` are merged into the same runtime registry.
//! captured from this repository's own Go registry by iterating
//! `variable.GetSysVars()` and printing each entry's name, scope, default,
//! type, read-only flag, bounds and possible values. Regexing `sysvar.go`
//! would have been wrong -- many defaults are computed (`strconv.Format...`,
//! config lookups) and `TypeStr` is 4 rather than 0 because its `iota` block
//! starts after the scope constants -- so the values here are what a running
//! TiDB actually reports.
//!
//! Go's `TypeFlag` zero value and its explicit `TypeStr` both fall through
//! the validation switch to the string case, so both map to [`TypeFlag::Str`].
//!
//! A clamp is not a refusal: every check that narrows a value instead of
//! rejecting it records [`Validated::truncated`], and the `SET` path turns
//! that into Go's `ErrTruncatedWrongValue` (1292) naming the ORIGINAL text
//! (see `Session::warn_truncated_var`).
//!
//! A variable's `Validation` closure is its catalog entry's
//! [`SysVarDef::validation`], defined in `sysvar/validation.rs`.
//!
//! NOT MODELLED (documented): the `SetSession` and `GetSession` closures Go attaches to many entries (charset name checks,
//! isolation-level checks, autocommit's implicit commit, and every variable
//! whose read is computed rather than stored); instance-specific mutation
//! hooks beyond the explicit read-tier routing; and the global tier's
//! persistence. The table's declarative part -- names, scopes, defaults,
//! types, bounds, enums, read-only -- is complete. The one registry flag the
//! capture does not expose, `InternalSessionVariable`, is retained by
//! [`SysVarDef::is_internal_session_variable`].

/// Go `vardef.ScopeNone`: a read-only server property.
pub const SCOPE_NONE: u8 = 0;

/// Go `pkg/sessionctx/variable/removed.go`'s compatibility table. Removed
/// names remain accepted by `SET` (the session writer checks this table before
/// normal registry lookup), while reads report why the option disappeared.
const REMOVED_SYS_VARS: &[(&str, &str)] = &[
    (
        "tidb_enable_alter_placement",
        "alter placement is now always enabled",
    ),
    (
        "tidb_enable_global_temporary_table",
        "temporary table support is now always enabled",
    ),
    ("tidb_slow_log_masking", "use tidb_redact_log instead"),
    (
        "placement_checks",
        "placement_checks is removed and use tidb_placement_mode instead",
    ),
    (
        "tidb_mem_quota_hashjoin",
        "use tidb_mem_quota_query instead",
    ),
    (
        "tidb_mem_quota_mergejoin",
        "use tidb_mem_quota_query instead",
    ),
    ("tidb_mem_quota_sort", "use tidb_mem_quota_query instead"),
    ("tidb_mem_quota_topn", "use tidb_mem_quota_query instead"),
    (
        "tidb_mem_quota_indexlookupreader",
        "use tidb_mem_quota_query instead",
    ),
    (
        "tidb_mem_quota_indexlookupjoin",
        "use tidb_mem_quota_query instead",
    ),
    ("tidb_enable_streaming", "streaming is no longer supported"),
    (
        "tidb_opt_broadcast_join",
        "tidb_opt_broadcast_join is removed and use tidb_allow_mpp instead",
    ),
    (
        "tidb_enable_change_multi_schema",
        "alter multiple schema objects in a table is now always enabled",
    ),
];

/// The built-in variables Go marks `IsSensitive` (`noop.go`'s `init_slave`,
/// `newEmbeddingAPIKeySysVar` and `sysvar.go`). Sorted for the binary search
/// in [`SysVarDef::is_sensitive`].
const SENSITIVE_SYS_VARS: &[&str] = &[
    "authentication_ldap_sasl_bind_root_pwd",
    "authentication_ldap_simple_bind_root_pwd",
    "init_connect",
    "init_slave",
    "tidb_config",
    "tidb_exp_embed_cohere_api_key",
    "tidb_exp_embed_gemini_api_key",
    "tidb_exp_embed_huggingface_api_key",
    "tidb_exp_embed_jina_ai_api_key",
    "tidb_exp_embed_nvidia_nim_api_key",
    "tidb_exp_embed_openai_api_key",
    "tidb_trace_event",
    "validate_password.dictionary",
];

/// Every name in Go's `noopSysVars` (`pkg/sessionctx/variable/noop.go`),
/// which `init` registers with `IsNoop = true`. Sorted for the binary search
/// in [`SysVarDef::is_noop`].
const NOOP_SYS_VARS: &[&str] = &[
    "automatic_sp_privileges",
    "avoid_temporal_upgrade",
    "back_log",
    "basedir",
    "big_tables",
    "bind_address",
    "binlog_cache_size",
    "binlog_checksum",
    "binlog_direct_non_transactional_updates",
    "binlog_error_action",
    "binlog_format",
    "binlog_group_commit_sync_delay",
    "binlog_group_commit_sync_no_delay_count",
    "binlog_gtid_simple_recovery",
    "binlog_max_flush_queue_time",
    "binlog_order_commits",
    "binlog_row_image",
    "binlog_rows_query_log_events",
    "binlog_stmt_cache_size",
    "binlogging_impossible_mode",
    "bulk_insert_buffer_size",
    "character_set_filesystem",
    "character_set_system",
    "character_sets_dir",
    "check_proxy_users",
    "completion_type",
    "concurrent_insert",
    "connect_timeout",
    "core_file",
    "debug",
    "debug_sync",
    "default_storage_engine",
    "default_tmp_storage_engine",
    "delay_key_write",
    "delayed_insert_limit",
    "delayed_insert_timeout",
    "delayed_queue_size",
    "end_markers_in_json",
    "enforce_gtid_consistency",
    "eq_range_index_dive_limit",
    "event_scheduler",
    "executed_gtids_compression_period",
    "expire_logs_days",
    "explicit_defaults_for_timestamp",
    "flush",
    "flush_time",
    "ft_boolean_syntax",
    "ft_max_word_len",
    "ft_min_word_len",
    "ft_query_expansion_limit",
    "ft_stopword_file",
    "general_log",
    "general_log_file",
    "gtid_executed_compression_period",
    "gtid_mode",
    "gtid_next",
    "gtid_purged",
    "have_compress",
    "have_crypt",
    "have_dynamic_loading",
    "have_geometry",
    "have_profiling",
    "have_rtree_keys",
    "have_symlink",
    "host_cache_size",
    "ignore_builtin_innodb",
    "information_schema_stats_expiry",
    "init_slave",
    "innodb_adaptive_flushing",
    "innodb_adaptive_flushing_lwm",
    "innodb_adaptive_hash_index",
    "innodb_adaptive_max_sleep_delay",
    "innodb_api_bk_commit_interval",
    "innodb_api_disable_rowlock",
    "innodb_api_enable_binlog",
    "innodb_api_enable_mdl",
    "innodb_api_trx_level",
    "innodb_autoextend_increment",
    "innodb_autoinc_lock_mode",
    "innodb_buffer_pool_dump_at_shutdown",
    "innodb_buffer_pool_dump_now",
    "innodb_buffer_pool_dump_pct",
    "innodb_buffer_pool_filename",
    "innodb_buffer_pool_instances",
    "innodb_buffer_pool_load_abort",
    "innodb_buffer_pool_load_at_startup",
    "innodb_buffer_pool_load_now",
    "innodb_buffer_pool_size",
    "innodb_change_buffer_max_size",
    "innodb_change_buffering",
    "innodb_checksum_algorithm",
    "innodb_cmp_per_index_enabled",
    "innodb_commit_concurrency",
    "innodb_compression_failure_threshold_pct",
    "innodb_compression_level",
    "innodb_compression_pad_pct_max",
    "innodb_concurrency_tickets",
    "innodb_create_intrinsic",
    "innodb_data_file_path",
    "innodb_default_row_format",
    "innodb_disable_sort_file_cache",
    "innodb_doublewrite",
    "innodb_fast_shutdown",
    "innodb_file_per_table",
    "innodb_fill_factor",
    "innodb_flush_log_at_timeout",
    "innodb_flush_log_at_trx_commit",
    "innodb_flush_neighbors",
    "innodb_flush_sync",
    "innodb_flushing_avg_loops",
    "innodb_force_load_corrupted",
    "innodb_force_recovery",
    "innodb_ft_aux_table",
    "innodb_ft_cache_size",
    "innodb_ft_enable_diag_print",
    "innodb_ft_enable_stopword",
    "innodb_ft_max_token_size",
    "innodb_ft_min_token_size",
    "innodb_ft_num_word_optimize",
    "innodb_ft_result_cache_limit",
    "innodb_ft_server_stopword_table",
    "innodb_ft_sort_pll_degree",
    "innodb_ft_total_cache_size",
    "innodb_ft_user_stopword_table",
    "innodb_io_capacity",
    "innodb_io_capacity_max",
    "innodb_log_buffer_size",
    "innodb_log_compressed_pages",
    "innodb_log_file_size",
    "innodb_log_files_in_group",
    "innodb_log_group_home_dir",
    "innodb_log_write_ahead_size",
    "innodb_lru_scan_depth",
    "innodb_max_dirty_pages_pct",
    "innodb_max_dirty_pages_pct_lwm",
    "innodb_max_purge_lag",
    "innodb_max_purge_lag_delay",
    "innodb_max_undo_log_size",
    "innodb_monitor_disable",
    "innodb_monitor_enable",
    "innodb_monitor_reset",
    "innodb_monitor_reset_all",
    "innodb_old_blocks_pct",
    "innodb_old_blocks_time",
    "innodb_online_alter_log_max_size",
    "innodb_open_files",
    "innodb_optimize_fulltext_only",
    "innodb_optimize_point_storage",
    "innodb_page_size",
    "innodb_print_all_deadlocks",
    "innodb_purge_batch_size",
    "innodb_purge_rseg_truncate_frequency",
    "innodb_purge_threads",
    "innodb_random_read_ahead",
    "innodb_read_ahead_threshold",
    "innodb_read_io_threads",
    "innodb_read_only",
    "innodb_replication_delay",
    "innodb_rollback_on_timeout",
    "innodb_rollback_segments",
    "innodb_sort_buffer_size",
    "innodb_spin_wait_delay",
    "innodb_stats_auto_recalc",
    "innodb_stats_method",
    "innodb_stats_on_metadata",
    "innodb_stats_persistent",
    "innodb_stats_persistent_sample_pages",
    "innodb_stats_transient_sample_pages",
    "innodb_status_output",
    "innodb_status_output_locks",
    "innodb_strict_mode",
    "innodb_sync_array_size",
    "innodb_sync_spin_loops",
    "innodb_table_locks",
    "innodb_thread_concurrency",
    "innodb_thread_sleep_delay",
    "innodb_undo_directory",
    "innodb_undo_log_truncate",
    "innodb_undo_tablespaces",
    "innodb_use_native_aio",
    "innodb_version",
    "innodb_write_io_threads",
    "insert_id",
    "internal_tmp_disk_storage_engine",
    "join_buffer_size",
    "keep_files_on_create",
    "key_buffer_size",
    "key_cache_age_threshold",
    "key_cache_block_size",
    "key_cache_division_limit",
    "large_files_support",
    "large_page_size",
    "large_pages",
    "lc_messages",
    "lc_messages_dir",
    "lc_time_names",
    "local_infile",
    "lock_wait_timeout",
    "locked_in_memory",
    "log_backward_compatible_user_definitions",
    "log_bin_trust_function_creators",
    "log_bin_use_v1_row_events",
    "log_error",
    "log_error_verbosity",
    "log_output",
    "log_queries_not_using_indexes",
    "log_slave_updates",
    "log_slow_admin_statements",
    "log_slow_slave_statements",
    "log_syslog",
    "log_syslog_facility",
    "log_syslog_include_pid",
    "log_syslog_tag",
    "log_throttle_queries_not_using_indexes",
    "log_timestamps",
    "log_warnings",
    "long_query_time",
    "low_priority_updates",
    "lower_case_file_system",
    "lower_case_table_names",
    "master_info_repository",
    "master_verify_checksum",
    "max_binlog_cache_size",
    "max_binlog_size",
    "max_binlog_stmt_cache_size",
    "max_connect_errors",
    "max_delayed_threads",
    "max_digest_length",
    "max_error_count",
    "max_heap_table_size",
    "max_insert_delayed_threads",
    "max_join_size",
    "max_length_for_sort_data",
    "max_points_in_geometry",
    "max_relay_log_size",
    "max_seeks_for_key",
    "max_sort_length",
    "max_sp_recursion_depth",
    "max_statement_time",
    "max_write_lock_count",
    "metadata_locks_cache_size",
    "metadata_locks_hash_instances",
    "min_examined_row_limit",
    "multi_range_count",
    "myisam_data_pointer_size",
    "myisam_max_sort_file_size",
    "myisam_mmap_size",
    "myisam_recover_options",
    "myisam_repair_threads",
    "myisam_sort_buffer_size",
    "myisam_stats_method",
    "myisam_use_mmap",
    "mysql_native_password_proxy_users",
    "ndb_blob_write_batch_bytes",
    "ndb_deferred_constraints",
    "ndb_distribution",
    "ndb_eventbuffer_free_percent",
    "ndb_eventbuffer_max_alloc",
    "ndb_force_send",
    "ndb_index_stat_enable",
    "ndb_index_stat_option",
    "ndb_join_pushdown",
    "ndb_log_binlog_index",
    "ndb_log_empty_epochs",
    "ndb_log_updated_only",
    "ndb_optimization_delay",
    "ndb_recv_thread_cpu_mask",
    "ndb_show_foreign_key_mock_tables",
    "ndb_table_no_logging",
    "ndb_use_transactions",
    "ndbinfo_max_rows",
    "ndbinfo_show_hidden",
    "net_buffer_length",
    "net_read_timeout",
    "net_retry_count",
    "net_write_timeout",
    "new",
    "offline_mode",
    "old",
    "old_alter_table",
    "old_passwords",
    "open_files_limit",
    "optimizer_prune_level",
    "optimizer_search_depth",
    "optimizer_switch",
    "optimizer_trace",
    "optimizer_trace_features",
    "optimizer_trace_limit",
    "optimizer_trace_max_mem_size",
    "optimizer_trace_offset",
    "performance_schema",
    "performance_schema_accounts_size",
    "performance_schema_digests_size",
    "performance_schema_events_stages_history_long_size",
    "performance_schema_events_stages_history_size",
    "performance_schema_events_statements_history_long_size",
    "performance_schema_events_statements_history_size",
    "performance_schema_events_waits_history_long_size",
    "performance_schema_events_waits_history_size",
    "performance_schema_hosts_size",
    "performance_schema_max_cond_classes",
    "performance_schema_max_cond_instances",
    "performance_schema_max_file_classes",
    "performance_schema_max_file_handles",
    "performance_schema_max_file_instances",
    "performance_schema_max_mutex_classes",
    "performance_schema_max_mutex_instances",
    "performance_schema_max_rwlock_classes",
    "performance_schema_max_rwlock_instances",
    "performance_schema_max_socket_classes",
    "performance_schema_max_socket_instances",
    "performance_schema_max_stage_classes",
    "performance_schema_max_statement_classes",
    "performance_schema_max_table_handles",
    "performance_schema_max_table_instances",
    "performance_schema_max_thread_classes",
    "performance_schema_max_thread_instances",
    "performance_schema_setup_actors_size",
    "performance_schema_setup_objects_size",
    "performance_schema_users_size",
    "pid_file",
    "preload_buffer_size",
    "profiling",
    "profiling_history_size",
    "protocol_version",
    "pseudo_slave_mode",
    "pseudo_thread_id",
    "query_alloc_block_size",
    "query_prealloc_size",
    "range_alloc_block_size",
    "rbr_exec_mode",
    "read_buffer_size",
    "read_only",
    "read_rnd_buffer_size",
    "relay_log_info_file",
    "relay_log_info_repository",
    "relay_log_purge",
    "relay_log_recovery",
    "relay_log_space_limit",
    "report_port",
    "rewriter_enabled",
    "rewriter_verbose",
    "rpl_semi_sync_master_enabled",
    "rpl_semi_sync_master_timeout",
    "rpl_semi_sync_master_trace_level",
    "rpl_semi_sync_master_wait_for_slave_count",
    "rpl_semi_sync_master_wait_no_slave",
    "rpl_semi_sync_master_wait_point",
    "rpl_semi_sync_slave_enabled",
    "rpl_semi_sync_slave_trace_level",
    "rpl_stop_slave_timeout",
    "secure_auth",
    "server_id",
    "server_id_bits",
    "server_uuid",
    "session_track_gtids",
    "session_track_schema",
    "session_track_state_change",
    "session_track_system_variables",
    "sha256_password_proxy_users",
    "show_compatibility_56",
    "show_old_temporals",
    "skip_external_locking",
    "skip_networking",
    "skip_show_database",
    "slave_allow_batching",
    "slave_checkpoint_group",
    "slave_checkpoint_period",
    "slave_compressed_protocol",
    "slave_exec_mode",
    "slave_load_tmpdir",
    "slave_max_allowed_packet",
    "slave_net_timeout",
    "slave_parallel_type",
    "slave_parallel_workers",
    "slave_pending_jobs_size_max",
    "slave_preserve_commit_order",
    "slave_rows_search_algorithms",
    "slave_skip_errors",
    "slave_sql_verify_checksum",
    "slave_transaction_retries",
    "slow_launch_time",
    "slow_query_log",
    "slow_query_log_file",
    "sort_buffer_size",
    "sql_auto_is_null",
    "sql_big_selects",
    "sql_buffer_result",
    "sql_log_off",
    "sql_notes",
    "sql_quote_show_create",
    "sql_safe_updates",
    "sql_slave_skip_counter",
    "sql_warnings",
    "ssl_cipher",
    "storage_engine",
    "stored_program_cache",
    "super_read_only",
    "sync_binlog",
    "sync_frm",
    "sync_master_info",
    "sync_relay_log",
    "sync_relay_log_info",
    "table_definition_cache",
    "table_open_cache",
    "table_open_cache_instances",
    "thread_cache_size",
    "thread_concurrency",
    "thread_handling",
    "thread_pool_size",
    "thread_stack",
    "time_format",
    "tls_version",
    "tmp_table_size",
    "tmpdir",
    "transaction_alloc_block_size",
    "transaction_allow_batching",
    "transaction_prealloc_size",
    "transaction_read_only",
    "transaction_write_set_extraction",
    "tx_read_only",
    "unique_checks",
    "updatable_views_with_limit",
];

/// Returns Go's removal explanation for a system-variable name, matching the
/// case-insensitive lookup performed by `GetSysVar` and `IsRemovedSysVar`.
pub fn removed_sys_var_reason(name: &str) -> Option<&'static str> {
    REMOVED_SYS_VARS
        .iter()
        .find(|(removed, _)| removed.eq_ignore_ascii_case(name))
        .map(|(_, reason)| *reason)
}

/// Go `IsRemovedSysVar`.
#[must_use]
pub fn is_removed_sys_var(name: &str) -> bool {
    removed_sys_var_reason(name).is_some()
}
/// Go `vardef.ScopeGlobal`.
pub const SCOPE_GLOBAL: u8 = 1;
/// Go `vardef.ScopeSession`.
pub const SCOPE_SESSION: u8 = 2;
/// Go `vardef.ScopeInstance`.
pub const SCOPE_INSTANCE: u8 = 4;

/// Go `vardef.TypeFlag`, restricted to the cases the validation switch
/// distinguishes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TypeFlag {
    /// Go's `TypeStr` and the unset zero value.
    Str,
    /// Go `TypeBool`.
    Bool,
    /// Go `TypeInt`.
    Int,
    /// Go `TypeEnum`.
    Enum,
    /// Go `TypeFloat`.
    Float,
    /// Go `TypeUnsigned`.
    Unsigned,
    /// Go `TypeTime`.
    Time,
    /// Go `TypeDuration`.
    Duration,
}

/// One entry of Go's `sysVars` table.
#[derive(Clone, Copy, Debug)]
pub struct SysVarDef {
    /// The variable name, always lowercase in Go's registry.
    pub name: &'static str,
    /// Go GlobalConfigName: nonempty only for explicit PD-backed global updates.
    pub global_config_name: &'static str,
    /// Go `Scope`, a bit set of the `SCOPE_*` flags.
    pub scope: u8,
    /// Go `Value`: the default.
    pub value: &'static str,
    /// Go `Type`.
    pub var_type: TypeFlag,
    /// Go `ReadOnly`.
    pub read_only: bool,
    /// Go `AllowAutoValue`: `-1` is accepted even outside the range.
    pub allow_auto_value: bool,
    /// Go `MinValue`.
    pub min_value: i64,
    /// Go `MaxValue`.
    pub max_value: u64,
    /// Go `PossibleValues`, for `TypeEnum`.
    pub possible_values: &'static [&'static str],
    /// Go `AutoConvertNegativeBool`.
    pub auto_convert_negative_bool: bool,
    /// Go `Validation`: the variable's own check after the type check, in
    /// `sysvar/validation.rs`.
    pub validation: Option<Validation>,
    /// Go `SetSession`'s hook part (see [`SetHook`]).
    pub set_session: Option<SetHook>,
    /// Go `SetGlobal`'s hook part (see [`SetHook`]).
    pub set_global: Option<SetHook>,
    /// Go `GetSession` (see [`GetHook`]).
    pub get_session: Option<GetHook>,
    /// Go `GetGlobal` (see [`GetGlobalHook`]).
    pub get_global: Option<GetGlobalHook>,
    /// Go `GetStateValue` (see [`GetStateHook`]).
    pub get_state_value: Option<GetStateHook>,
}

/// Go `SysVar.GetStateValue`: the value a session-state migration encodes
/// for the variable, and whether to encode it at all
/// (`GetSessionStatesSystemVar` asks it before `GetSession`).
pub type GetStateHook = fn(&crate::vars::SessionVars) -> Result<(String, bool), crate::vars::VarError>;

/// Go `SysVar.GetGlobal`: the GLOBAL value a variable answers from the
/// process's state rather than from the global table (`GetGlobalFromHook`),
/// which every GLOBAL read goes through, or Go's error. Go's closure also
/// receives the context and the session, which none of the ported hooks
/// read.
///
/// The hook reads the keyspace's values of the vardef global statics from
/// the snapshot it is handed (multi-keyspace design §6.3).
pub type GetGlobalHook = fn(&tidb_vardef::VardefSnapshot) -> Result<String, crate::vars::VarError>;

/// Go `SysVar.GetSession`: the session value a variable answers from the
/// session's state rather than from `vars.systems` (`GetSessionFromHook`),
/// which every session read -- `@@x`, `SHOW VARIABLES`, the variable tables
/// -- goes through.
pub type GetHook = fn(&crate::vars::SessionVars) -> Result<String, crate::vars::VarError>;

/// Go's `vars *SessionVars` as a variable's `Validation`, `SetSession` and
/// `SetGlobal` closures see it: the sibling variables' values in the scope
/// being set, and the statement's warnings (`vars.StmtCtx.AppendWarning`).
pub trait VarsContext {
    /// The current value of a sibling variable in the scope being set.
    fn read(&self, name: &str) -> Option<String>;
    /// Go `vars.systems[name]`: the SESSION's value, whatever scope is
    /// being set (Go's closures receive the session's `vars` in every
    /// scope).
    fn session_read(&self, name: &str) -> Option<String> {
        self.read(name)
    }
    /// Go `vars.StmtCtx.StmtType == "Set"`: the value comes from a user's
    /// `SET` statement, not the handshake or a cache load.
    fn stmt_is_set(&self) -> bool {
        false
    }
    /// Go `vars.TLSConnectionState != nil`.
    fn tls_connection_secure(&self) -> bool {
        false
    }
    /// Go `vars.StmtCtx.AppendWarning`. A caller that collects no warnings
    /// drops them.
    fn append_warning(&self, _warning: VarWarning) {}
}

impl<F: Fn(&str) -> Option<String>> VarsContext for F {
    fn read(&self, name: &str) -> Option<String> {
        self(name)
    }
}

/// One warning a variable's closure appends: Go's
/// `AppendWarning(proto.FastGenByArgs(...))`, or a plain `errors.New(message)`
/// when `error` is `None`.
#[derive(Clone, Debug)]
pub struct VarWarning {
    /// The error proto whose code the warning carries.
    pub error: Option<&'static tidb_terror::TerrorError>,
    /// The warning text.
    pub message: String,
    /// Go's statement error, which `SHOW WARNINGS` lists at `Error` level.
    pub is_error: bool,
}

/// Go `SysVar.SetSession` / `SysVar.SetGlobal`: `(vars, normalizedValue)`,
/// run before the value is stored (so `vars` still reads the previous one); a
/// refusal stores nothing.
pub type SetHook = fn(&mut crate::vars::SessionVars, &str) -> Result<(), crate::error::VarError>;

/// Go `SysVar.Validation`, kept on the variable it checks: Go's closure
/// `Validation(vars, normalizedValue, originalValue, scope)`, run after
/// `ValidateFromType`, whose result is the value stored. The last argument
/// reads sibling variables (Go's `vars`).
pub type Validation =
    fn(&SysVarDef, Validated, &str, u8, validation::Lookup<'_>) -> Result<Validated, ValidationError>;

impl SysVarDef {
    /// A fill value for the catalog merge's output array before every slot is
    /// written. It is never observed: the merge writes exactly `TOTAL` slots.
    pub const PLACEHOLDER: Self = Self {
        name: "",
        global_config_name: "",
        scope: 0,
        value: "",
        var_type: TypeFlag::Str,
        read_only: false,
        allow_auto_value: false,
        min_value: 0,
        max_value: 0,
        possible_values: &[],
        auto_convert_negative_bool: false,
        validation: None,
        set_session: None,
        set_global: None,
        get_session: None,
        get_global: None,
        get_state_value: None,
    };

    /// Go `HasSessionScope`.
    #[must_use]
    pub fn has_session_scope(&self) -> bool {
        self.scope & SCOPE_SESSION != 0
    }

    /// Go `HasGlobalScope`.
    #[must_use]
    pub fn has_global_scope(&self) -> bool {
        self.scope & SCOPE_GLOBAL != 0
    }

    /// Go `HasInstanceScope`.
    #[must_use]
    pub fn has_instance_scope(&self) -> bool {
        self.scope & SCOPE_INSTANCE != 0
    }

    /// Go `validateScope`'s read-only test: an explicitly read-only variable,
    /// or one with no scope at all.
    #[must_use]
    pub fn is_read_only(&self) -> bool {
        self.read_only || self.scope == SCOPE_NONE
    }

    /// Go `InternalSessionVariable`: an explicit `@@session.x` must hide the
    /// variable even though an unqualified internal read remains available.
    ///
    /// The source registry has exactly one such entry. Keep it here rather
    /// than adding a generated field to all 961 entries for one true value.
    #[must_use]
    pub fn is_internal_session_variable(&self) -> bool {
        self.name == "tidb_redact_log"
    }

    /// Go `ScopeFlag.String`: `NONE`, or the set scopes joined by commas in
    /// SESSION, GLOBAL, INSTANCE order.
    #[must_use]
    pub fn scope_string(&self) -> String {
        if self.scope == SCOPE_NONE {
            return "NONE".to_owned();
        }
        [
            (SCOPE_SESSION, "SESSION"),
            (SCOPE_GLOBAL, "GLOBAL"),
            (SCOPE_INSTANCE, "INSTANCE"),
        ]
        .iter()
        .filter(|(flag, _)| self.scope & flag != 0)
        .map(|(_, name)| *name)
        .collect::<Vec<_>>()
        .join(",")
    }

    /// Go `SysVar.IsSensitive` (dc52119f4a5): a non-empty value diagnostics
    /// must mask; SQL getters are unchanged.
    #[must_use]
    pub fn is_sensitive(&self) -> bool {
        SENSITIVE_SYS_VARS.binary_search(&self.name).is_ok()
    }

    /// Go `SysVar.IsNoop`: compatibility-only variables retain their value in
    /// the global registry but skip the initial session copy.
    #[must_use]
    pub fn is_noop(&self) -> bool {
        NOOP_SYS_VARS.binary_search(&self.name).is_ok()
    }

    /// Go `SysVar.RequireDynamicPrivileges` (`pkg/sessionctx/variable/
    /// variable.go:102`): the dynamic privileges `SetExecutor` demands before
    /// setting the variable, given `(isGlobal, semEnabled)`.
    ///
    /// No entry of Go's built-in `sysVars` sets it; only a variable an
    /// extension registers through `variable.RegisterSysVar`
    /// (`pkg/extension/manifest.go:197`) can.
    #[must_use]
    pub fn require_dynamic_privileges(&self) -> Option<RequireDynamicPrivilegesFn> {
        let registered = dynamic_sys_vars();
        let index = *registered.names.get(self.name)?;
        registered.vars[index - SYS_VARS.len()]
            .as_ref()
            .and_then(|sys_var| sys_var.require_dynamic_privileges.clone())
    }
}

/// Go's `func(isGlobal bool, sem bool) []string` of
/// `SysVar.RequireDynamicPrivileges`.
pub type RequireDynamicPrivilegesFn = std::sync::Arc<dyn Fn(bool, bool) -> Vec<String> + Send + Sync>;

/// Go `*variable.SysVar` as `RegisterSysVar` takes it: the entry's data and
/// the hook an extension's variable may carry.
#[derive(Clone)]
pub struct SysVar {
    /// The entry (Go `Scope`, `Name`, `Value`, `Type`, `MinValue`, ...).
    pub def: SysVarDef,
    /// Go `RequireDynamicPrivileges`.
    pub require_dynamic_privileges: Option<RequireDynamicPrivilegesFn>,
}

/// The variables registered at runtime (Go `RegisterSysVar`), addressed
/// after the built-in registry: entry `i` is registry index
/// `SYS_VARS.len() + i`, and an unregistered one leaves its slot empty.
#[derive(Default)]
struct DynamicSysVars {
    vars: Vec<Option<SysVar>>,
    defs: Vec<Option<&'static SysVarDef>>,
    names: HashMap<&'static str, usize>,
}

static DYNAMIC_SYS_VARS: std::sync::LazyLock<RwLock<DynamicSysVars>> =
    std::sync::LazyLock::new(RwLock::default);

fn dynamic_sys_vars() -> tidb_goruntime::sync::RwLockReadGuard<'static, DynamicSysVars> {
    DYNAMIC_SYS_VARS.read().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn dynamic_sys_vars_mut() -> tidb_goruntime::sync::RwLockWriteGuard<'static, DynamicSysVars> {
    DYNAMIC_SYS_VARS.write().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Go `RegisterSysVar`: adds a variable to the registry. Its entry lives as
/// long as the process (an unregistered one only leaves the name map).
pub fn register_sys_var(sys_var: SysVar) {
    let mut registered = dynamic_sys_vars_mut();
    let def: &'static SysVarDef = Box::leak(Box::new(sys_var.def.clone()));
    let index = SYS_VARS.len() + registered.vars.len();
    registered.vars.push(Some(sys_var));
    registered.defs.push(Some(def));
    registered.names.insert(def.name, index);
}

/// Go `UnregisterSysVar`.
pub fn unregister_sys_var(name: &str) {
    let mut registered = dynamic_sys_vars_mut();
    if let Some(index) = registered.names.remove(lowered_if_needed(name).as_ref()) {
        registered.vars[index - SYS_VARS.len()] = None;
        registered.defs[index - SYS_VARS.len()] = None;
    }
}

/// The entry at a registry index [`sys_var_index_lookup`] answered.
///
/// # Panics
///
/// An index no lookup answered.
#[must_use]
pub fn sys_var_at(index: usize) -> &'static SysVarDef {
    if let Some(def) = SYS_VARS.get(index) {
        return def;
    }
    dynamic_sys_vars().defs[index - SYS_VARS.len()].expect("a registered variable's index")
}

/// The registry's index space: the built-in entries and every runtime slot.
#[must_use]
pub fn sys_var_count() -> usize {
    SYS_VARS.len() + dynamic_sys_vars().defs.len()
}

/// Go `GetSysVars`' entries with their registry indices: the built-in ones,
/// then the registered ones.
#[must_use]
pub fn indexed_sys_vars() -> Vec<(usize, &'static SysVarDef)> {
    let registered = dynamic_sys_vars();
    SYS_VARS
        .iter()
        .enumerate()
        .chain(
            registered
                .defs
                .iter()
                .enumerate()
                .filter_map(|(i, def)| def.map(|def| (SYS_VARS.len() + i, def))),
        )
        .collect()
}

/// Go `GetSysVars`: every registered variable.
#[must_use]
pub fn sys_vars() -> Vec<&'static SysVarDef> {
    indexed_sys_vars().into_iter().map(|(_, def)| def).collect()
}

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::OnceLock;
use tidb_goruntime::sync::RwLock;

use chrono::{Offset, TimeZone};
use tidb_mysql::errors::{FormatArg, SqlError};

mod catalog;
mod ldap_hooks;
mod process_hooks;

/// Go `variable.GenerateBinaryPlan.Load()`.
#[must_use]
pub fn generate_binary_plan() -> bool {
    process_hooks::GENERATE_BINARY_PLAN.load(std::sync::atomic::Ordering::SeqCst)
}
mod validation;

pub use catalog::SYS_VARS;

/// The name to look a variable up by, lowercased only when it needs it.
///
/// Statement execution reads variables by the dozens, and almost every name
/// that arrives is already lowercase -- parser output and internal callers
/// both speak in the registry's own casing. `to_ascii_lowercase()` allocates
/// for every one of them; the scan proves most calls need no copy at all.
pub fn lowered_if_needed(name: &str) -> std::borrow::Cow<'_, str> {
    if name.bytes().any(|byte| byte.is_ascii_uppercase()) {
        std::borrow::Cow::Owned(name.to_ascii_lowercase())
    } else {
        std::borrow::Cow::Borrowed(name)
    }
}

/// Go `GetSysVar`: looks an entry up by name, case-insensitively (Go
/// lowercases first).
///
/// Go resolves the name through the `sysVars` map, one hash probe. The name-
/// ordered [`SYS_VARS`] slice stays as the const-time assembly and the test
/// oracle, but reads go through a lazily-built name -> index table: statement
/// execution looks variables up by the dozens, and a binary search over ~950
/// entries pays a string compare per level every single time.
#[must_use]
pub fn get_sys_var(name: &str) -> Option<&'static SysVarDef> {
    sys_var_index_lookup(name).map(sys_var_at)
}

fn set_sys_var_defaults() -> &'static RwLock<HashMap<String, String>> {
    static DEFAULTS: OnceLock<RwLock<HashMap<String, String>>> = OnceLock::new();
    DEFAULTS.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Go `variable.SetSysVar`: replaces the default value a variable without a
/// stored global reads (as SEM v2's `SetSysVar` hook writes it).
pub fn set_sys_var(name: &str, value: &str) {
    let Some(definition) = get_sys_var(name) else {
        return;
    };
    set_sys_var_defaults()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(definition.name.to_owned(), value.to_owned());
}

/// The registry position of the entry `name` addresses (case-insensitively),
/// for callers that want the slot itself -- the global-variable snapshot is
/// indexed by registry position so a read needs no second string probe.
#[must_use]
pub fn sys_var_index_lookup(name: &str) -> Option<usize> {
    // A statement reads a few dozen variables by name, almost all through
    // the same literals: a per-thread cache keyed by the name's address
    // skips the case scan and the hash. An entry counts only when the
    // registry's name at that index equals `name`, so a reused address can
    // never answer for another name.
    thread_local! {
        static RECENT: [std::cell::Cell<(usize, usize)>; 64] =
            const { [const { std::cell::Cell::new((0, usize::MAX)) }; 64] };
    }
    let address = name.as_ptr() as usize;
    let slot = ((address >> 3) ^ name.len()) & 63;
    if let Ok(Some(index)) = RECENT.try_with(|recent| {
        let (cached, index) = recent[slot].get();
        (cached == address && SYS_VARS.get(index).is_some_and(|definition| definition.name == name))
            .then_some(index)
    }) {
        return Some(index);
    }
    let lowered = lowered_if_needed(name);
    let index = sys_var_index().get(lowered.as_ref()).copied();
    if let Some(index) = index {
        if SYS_VARS[index].name == name {
            let _ = RECENT.try_with(|recent| recent[slot].set((address, index)));
        }
        return Some(index);
    }
    dynamic_sys_vars().names.get(lowered.as_ref()).copied()
}

/// The registry index of one `&'static` variable name, resolved on first use.
///
/// Go reads the settings a command consults -- `wait_timeout`, the connection
/// charsets -- with one `systems[name]` map probe per read. This port keeps
/// the values in a registry-indexed session image, so a read by name costs a
/// case-normalising scan plus a hash probe to find the index, then the slot
/// read. The index never changes for a given name, so a call site with a
/// literal name resolves it once and pays only the slot read afterwards;
/// the value and every scope rule are exactly what the by-name read gives.
pub struct StaticSysVarIndex {
    name: &'static str,
    index: std::sync::OnceLock<usize>,
}

impl StaticSysVarIndex {
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            index: std::sync::OnceLock::new(),
        }
    }

    /// The registry index of this variable. Panics only for a name that is
    /// not a registered system variable, which is a programming error in the
    /// call site's literal.
    pub fn get(&self) -> usize {
        *self.index.get_or_init(|| {
            sys_var_index_lookup(self.name).expect("a registered system variable name")
        })
    }
}

/// The registry's names are unique (the sortedness test rejects duplicates),
/// so a hash table keyed by the entry's own name answers exactly what the old
/// binary search answered -- just without the per-probe comparisons.
#[derive(Default)]
struct SysVarFnvHasher(u64);

impl std::hash::Hasher for SysVarFnvHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut h = if self.0 == 0 { 0xcbf29ce484222325 } else { self.0 };
        for &b in bytes {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x100000001b3);
        }
        self.0 = h;
    }
}

#[derive(Default)]
struct SysVarBuildHasher;

impl std::hash::BuildHasher for SysVarBuildHasher {
    type Hasher = SysVarFnvHasher;
    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        SysVarFnvHasher(0xcbf29ce484222325)
    }
}

fn sys_var_index() -> &'static std::collections::HashMap<&'static str, usize, SysVarBuildHasher> {
    static INDEX: std::sync::OnceLock<
        std::collections::HashMap<&'static str, usize, SysVarBuildHasher>,
    > = std::sync::OnceLock::new();
    INDEX.get_or_init(|| {
        let mut map = std::collections::HashMap::with_capacity_and_hasher(
            SYS_VARS.len() * 2,
            SysVarBuildHasher,
        );
        for (index, definition) in SYS_VARS.iter().enumerate() {
            map.insert(definition.name, index);
        }
        map
    })
}

/// The process-effective default for one registry entry.
///
/// Most defaults are immutable captured source values. `pkg/util/sem` owns
/// the two exceptions Go mutates through `variable.SetSysVar` when SEM is
/// enabled or disabled.
#[must_use]
pub fn effective_default(definition: &SysVarDef) -> String {
    effective_default_value(definition).into_owned()
}

/// The process-effective default without allocating for the ordinary static
/// registry case. Go returns a string header from `SysVar.Value`; Rust callers
/// that only inspect a value should not have to clone its backing bytes.
#[must_use]
pub fn effective_default_value(definition: &SysVarDef) -> Cow<'static, str> {
    // go's `server.setSystemTimeZoneVariable` replaces the static `CST`
    // default with the inferred IANA name before serving any session.
    if definition.name == "system_time_zone" {
        return Cow::Owned(system_time_zone_name().to_owned());
    }
    // go's `setGlobalVars` runs `variable.SetSysVar(vardef.TiDBSlowQueryFile,
    // cfg.Log.SlowQueryFile)`, and `NewSessionVars` seeds `SlowQueryFile`
    // from the same config: the file SLOW_QUERY reads is the configured one.
    if definition.name == tidb_vardef::tidb_vars::TIDB_SLOW_QUERY_FILE {
        return Cow::Owned(
            tidb_config::config_tree::config::get_global_config()
                .log
                .slow_query_file
                .clone(),
        );
    }
    if let Some(value) = set_sys_var_defaults()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(definition.name)
        .cloned()
    {
        return Cow::Owned(value);
    }
    Cow::Borrowed(definition.value)
}
/// go `server.setSystemTimeZoneVariable` -> `timeutil.InferSystemTZ`
/// (`pkg/util/timeutil/time_zone.go`): the IANA name inferred from `$TZ` or
/// the resolved `/etc/localtime` path, falling back to `UTC`. go overwrites
/// the static `system_time_zone` default (`CST`) with this at server start.
fn system_time_zone_name() -> &'static str {
    static TZ: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    TZ.get_or_init(|| {
        // `$TZ=""` means UTC; a `$TZ` that loads wins outright.
        if let Ok(tz) = std::env::var("TZ") {
            if !tz.is_empty() && tz != "UTC" {
                return tz;
            }
            if tz == "UTC" {
                return "UTC".to_owned();
            }
        }
        let Ok(resolved) = std::fs::canonicalize("/etc/localtime") else {
            return "UTC".to_owned();
        };
        let path = resolved.to_string_lossy();
        // macOS Mojave keeps the zoneinfo tree under `zoneinfo.default`.
        for marker in ["zoneinfo.default", "zoneinfo"] {
            if let Some(index) = path.find(marker) {
                return path[index + marker.len() + 1..].to_owned();
            }
        }
        "UTC".to_owned()
    })
    .as_str()
}

/// Go `SysVar.AllowEmpty`: the empty string means "read the value from the
/// config file", and is accepted only for `SET SESSION`.
///
/// HAND-MAINTAINED, NOT GENERATED: the table above was captured from a running
/// registry through `GetSysVars()`, which does not expose these two flags, so
/// the exact `AllowEmpty: true` / `AllowEmptyAll: true` name sets are
/// transcribed from `pkg/sessionctx/variable/sysvar.go`.
const ALLOW_EMPTY_VARS: &[&str] = &[
    "identity",
    "last_insert_id",
    "tidb_current_ts",
    "tidb_enable_top_sql",
    "tidb_enable_stmt_summary",
    "tidb_read_staleness",
    "tidb_schema_version_cache_limit",
    "tidb_stmt_summary_history_size",
    "tidb_stmt_summary_internal_query",
    "tidb_stmt_summary_max_sql_length",
    "tidb_stmt_summary_max_stmt_count",
    "tidb_stmt_summary_refresh_interval",
    "tidb_stmt_summary_persist_evicted",
    "tidb_stmt_summary_group_by_user",
];

/// Go `SysVar.AllowEmptyAll`: the empty string is accepted in every scope.
///
/// Go's own comment names exactly these two variables. `tidb_txn_mode = ''`
/// is the one that matters for transactions: an empty mode is neither
/// `pessimistic` nor a rejected enum value -- Go's `decideTxnMode` reads
/// anything other than `pessimistic` as optimistic.
const ALLOW_EMPTY_ALL_VARS: &[&str] = &["tidb_capture_plan_baselines", "tidb_txn_mode"];

/// Go `SysVar.Aliases`: writing one of these names writes the other too, so
/// the pair is a single value under two spellings. Go applies the alias in
/// `SetSessionFromHook`/`SetGlobalFromHook` AFTER validation and skips the
/// alias's own validation, which is why the stored form is simply copied.
///
/// HAND-MAINTAINED for the same reason as the tables above: `GetSysVars()`
/// does not expose the field. Every reciprocal pair in the registry is here --
/// two from `sysvar.go` (`tx_isolation`, the plan-cache size) and one from
/// `noop.go` (`tx_read_only`) -- each listed in both directions.
const ALIASES: &[(&str, &str)] = &[
    (
        "tidb_prepared_plan_cache_size",
        "tidb_session_plan_cache_size",
    ),
    (
        "tidb_session_plan_cache_size",
        "tidb_prepared_plan_cache_size",
    ),
    ("transaction_isolation", "tx_isolation"),
    ("tx_isolation", "transaction_isolation"),
    ("transaction_read_only", "tx_read_only"),
    ("tx_read_only", "transaction_read_only"),
];

/// Every `noop.go` variable whose `Validation` refuses an ON value unless
/// `tidb_enable_noop_functions` allows it, paired with the clause name its
/// 1235 diagnostic uses.
///
/// The five read-only ones share `varsutil.go:checkReadOnly`, which picks
/// `OFFLINE MODE` or `READ ONLY` from its `offlineMode` argument.
/// `sql_auto_is_null` carries the SAME logic inline in its own registration
/// -- same three-way branch, same refusal to `Off`, same warning in `WARN`
/// mode -- and differs only in naming ITSELF as the clause. It belongs here
/// rather than in a sixth copy of the rule.
///
/// HAND-MAINTAINED for the same reason as the tables above: the registry the
/// generator reads does not expose `Validation`.
const NOOP_GATED_VARS: &[(&str, &str)] = &[
    ("tx_read_only", "READ ONLY"),
    ("transaction_read_only", "READ ONLY"),
    ("offline_mode", "OFFLINE MODE"),
    ("super_read_only", "READ ONLY"),
    ("read_only", "READ ONLY"),
    ("sql_auto_is_null", "sql_auto_is_null"),
];

/// The clause name the `tidb_enable_noop_functions` gate would put in its
/// 1235 diagnostic for `name`, or `None` when `name`'s `Validation` does not
/// consult that gate.
#[must_use]
pub fn noop_gated_clause(name: &str) -> Option<&'static str> {
    NOOP_GATED_VARS
        .iter()
        .find(|(candidate, _)| name.eq_ignore_ascii_case(candidate))
        .map(|&(_, clause)| clause)
}

/// The other spelling of `name`, if it has one.
#[must_use]
pub fn alias_of(name: &str) -> Option<&'static str> {
    ALIASES
        .iter()
        .find(|(from, _)| *from == name)
        .map(|(_, to)| *to)
}

/// Why a value was rejected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValidationError {
    /// Go `ErrWrongTypeForVar` (1232).
    WrongType,
    /// Go `ErrWrongValueForVar` (1231).
    WrongValue,
    /// Go `ErrWrongValueForVar` (1231) naming this text as the value (a
    /// closure's `ErrWrongValueForVar.GenWithStackByArgs(name, text)`).
    WrongValueWith(String),
    /// A catalogued MySQL error returned directly by a `Validation` closure.
    SqlError(tidb_mysql::errors::SqlError),
    /// A `Validation` closure that refuses the value with a bare
    /// `errors.Errorf`, whose wording IS the error (Go gives it no code, so it
    /// reports as 1105).
    Refused(String),
}

/// The outcome of validating a value: Go returns the (possibly normalized)
/// value together with a warning it appends to the statement context, so both
/// travel here rather than the warning being dropped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Validated {
    /// The value to store, which may be clamped or canonicalized.
    pub value: String,
    /// Whether Go appended `ErrTruncatedWrongValue` for an out-of-range input.
    pub truncated: bool,
}

/// Go `checkTimeSystemVar`, using the supplied session location for a short
/// `HH:MM` value and preserving an explicitly supplied numeric offset. The
/// registry-level validator uses UTC; GLOBAL SQL writes call this helper again
/// with the issuing session's location before the value reaches the hook.
pub fn check_time_system_var(
    value: &str,
    zone: &tidb_datatype::SessionTimeZone,
) -> Result<String, ValidationError> {
    // `vardef.LocalDayTimeFormat` / `vardef.FullDayTimeFormat`, chosen by
    // length as Go does; the parse error IS the SET error (1105).
    const LOCAL_DAY_TIME_FORMAT: &str = "15:04";
    const FULL_DAY_TIME_FORMAT: &str = "15:04 -0700";
    let layout = if value.len() <= LOCAL_DAY_TIME_FORMAT.len() {
        LOCAL_DAY_TIME_FORMAT
    } else {
        FULL_DAY_TIME_FORMAT
    };
    let clock =
        tidb_go_time_layout::parse_clock(layout, value).map_err(ValidationError::Refused)?;
    let offset_minutes = match clock.zone_offset {
        Some(offset) => offset / 60,
        None => {
            // `ParseInLocation(vars.Location())`, moved onto today's date.
            let now = chrono::Utc::now().naive_utc();
            zone.offset_from_utc_datetime(&now).fix().local_minus_utc() / 60
        }
    };
    let sign = if offset_minutes < 0 { '-' } else { '+' };
    let absolute = offset_minutes.unsigned_abs();
    Ok(format!(
        "{:02}:{:02} {sign}{:02}{:02}",
        clock.hour,
        clock.minute,
        absolute / 60,
        absolute % 60
    ))
}

/// Go `normalizeIsolationReadEnginesValue` (`tidb_isolation_read_engines`):
/// comma-split engines trim,
/// canonicalize case-insensitively to tikv/tiflash/tidb, and an empty or
/// unknown engine refuses the SET with `ErrWrongValueForVar`.
pub fn normalize_isolation_read_engines_value(normalized: &str) -> Result<String, ()> {
    let engines = normalized.split(',');
    let mut formatted = String::new();
    for (index, engine) in engines.enumerate() {
        let engine = engine.trim();
        if engine.is_empty() {
            return Err(());
        }
        if index != 0 {
            formatted.push(',');
        }
        if engine.eq_ignore_ascii_case("tikv") {
            formatted.push_str("tikv");
        } else if engine.eq_ignore_ascii_case("tiflash") {
            formatted.push_str("tiflash");
        } else if engine.eq_ignore_ascii_case("tidb") {
            formatted.push_str("tidb");
        } else {
            return Err(());
        }
    }
    Ok(formatted)
}

impl SysVarDef {
    /// Go `SysVar.ValidateFromType`: the type-directed value check, returning
    /// the normalized value.
    ///
    /// Go's per-variable `Validation` closure ([`Self::validation`]) runs
    /// after it.
    ///
    /// Validates as `SET SESSION` does; [`Self::validate_in_scope`] is the
    /// form that distinguishes the scopes.
    pub fn validate(&self, value: &str) -> Result<Validated, ValidationError> {
        self.validate_in_scope(value, SCOPE_SESSION)
    }

    /// Go `SysVar.GetGlobalFromHook`'s getter half: the variable's
    /// `GetGlobal` answer, validated as Go validates it ("since some are read
    /// directly from tables") -- an out-of-range process value is clamped.
    #[must_use]
    pub fn get_global_from_hook(
        &self,
        vardef: &tidb_vardef::VardefSnapshot,
    ) -> Option<Result<String, crate::vars::VarError>> {
        self.get_global.map(|get_global| {
            get_global(vardef).map(|value| self.validate_with_relaxed_validation(&value, SCOPE_GLOBAL))
        })
    }

    /// Go `SysVar.ValidateWithRelaxedValidation`: normalize values when
    /// possible, but squash both type and variable-specific validation errors
    /// and return the caller's original text when validation refuses it.
    #[must_use]
    pub fn validate_with_relaxed_validation(&self, value: &str, scope: u8) -> String {
        self.validate_in_scope(value, scope)
            .map_or_else(|_| value.to_owned(), |validated| validated.value)
    }

    /// Go `SysVar.ValidateFromType` including its `scope` argument, which only
    /// the empty-value escape hatch reads.
    pub fn validate_in_scope(&self, value: &str, scope: u8) -> Result<Validated, ValidationError> {
        self.validate_in_scope_with_lookup(value, scope, None)
    }

    /// `validate_in_scope` plus an optional reader for sibling sysvars'
    /// current values, for hooks Go resolves against `vars.systems` (e.g.
    /// `checkIsolationLevel` reading `tidb_skip_isolation_level_check`).
    /// `None` answers as if every sibling were unset.
    pub fn validate_in_scope_with_lookup(
        &self,
        value: &str,
        scope: u8,
        lookup: Option<&dyn VarsContext>,
    ) -> Result<Validated, ValidationError> {
        // Go `SysVar.Validate`: `ValidateFromType`, then the variable's own
        // `Validation` (`run_validation_with_lookup`).
        let validated = self.normalize_by_type(value, scope)?;
        self.run_validation_with_lookup(validated, value, scope, lookup)
    }

    /// Go `ValidateFromType` ALONE, without the per-variable `Validation`
    /// closure that runs after it. This is the `normalizedValue` Go hands that
    /// closure, and the value the closure's own warnings are decided on -- for
    /// `tidb_enable_table_partition` the two differ by construction, since the
    /// closure stores `ON` for the very assignment (`OFF`) it warns about.
    pub fn normalize_by_type(&self, value: &str, scope: u8) -> Result<Validated, ValidationError> {
        if value.is_empty() && self.allows_empty_value(scope) {
            return Ok(Validated {
                value: String::new(),
                truncated: false,
            });
        }
        match self.var_type {
            TypeFlag::Unsigned => self.check_uint64(value),
            TypeFlag::Int => self.check_int64(value),
            TypeFlag::Bool => self.check_bool(value),
            TypeFlag::Float => self.check_float(value),
            TypeFlag::Enum => self.check_enum(value),
            TypeFlag::Time => Ok(Validated {
                value: check_time_system_var(value, tidb_datatype::SessionTimeZone::utc_ref())?,
                truncated: false,
            }),
            TypeFlag::Duration => self.check_duration(value),
            TypeFlag::Str => Ok(Validated {
                value: value.to_owned(),
                truncated: false,
            }),
        }
    }

    /// Go's per-variable `SysVar.Validation` closure, which runs after
    /// `ValidateFromType` and returns the value actually stored: the
    /// variable's [`Self::validation`], else the type-validated value
    /// unchanged.
    ///
    /// `original` is the value as TYPED. Go hands the closure both the
    /// normalized and the original text, and `timestamp`'s closure reads the
    /// original -- so a value the type check would silently clamp is still
    /// rejected.
    fn run_validation_with_lookup(
        &self,
        validated: Validated,
        original: &str,
        scope: u8,
        lookup: Option<&dyn VarsContext>,
    ) -> Result<Validated, ValidationError> {
        if let Some(validate) = self.validation {
            return validate(self, validated, original, scope, lookup);
        }
        Ok(validated)
    }

    /// Go's `value == "" && ((AllowEmpty && scope == ScopeSession) ||
    /// AllowEmptyAll)`: the empty string bypasses type validation entirely.
    #[must_use]
    pub fn allows_empty_value(&self, scope: u8) -> bool {
        (scope == SCOPE_SESSION && ALLOW_EMPTY_VARS.contains(&self.name))
            || ALLOW_EMPTY_ALL_VARS.contains(&self.name)
    }

    /// Go `checkUInt64SystemVar`.
    fn check_uint64(&self, value: &str) -> Result<Validated, ValidationError> {
        if self.allow_auto_value && value == "-1" {
            return Ok(Validated {
                value: value.to_owned(),
                truncated: false,
            });
        }
        if value.is_empty() {
            return Err(ValidationError::WrongType);
        }
        if value.starts_with('-') {
            // A negative value parses as an integer, then clamps to the
            // minimum with a truncation warning.
            value
                .parse::<i64>()
                .map_err(|_| ValidationError::WrongType)?;
            return Ok(Validated {
                value: self.min_value.to_string(),
                truncated: true,
            });
        }
        // Go `strconv.ParseUint` takes no sign: `'+5'` is a type error.
        if value.starts_with('+') {
            return Err(ValidationError::WrongType);
        }
        let parsed: u64 = value.parse().map_err(|_| ValidationError::WrongType)?;
        if parsed < self.min_value as u64 {
            return Ok(Validated {
                value: self.min_value.to_string(),
                truncated: true,
            });
        }
        if parsed > self.max_value {
            return Ok(Validated {
                value: self.max_value.to_string(),
                truncated: true,
            });
        }
        Ok(Validated {
            value: value.to_owned(),
            truncated: false,
        })
    }

    /// Go `checkInt64SystemVar`.
    fn check_int64(&self, value: &str) -> Result<Validated, ValidationError> {
        if self.allow_auto_value && value == "-1" {
            return Ok(Validated {
                value: value.to_owned(),
                truncated: false,
            });
        }
        let parsed: i64 = value.parse().map_err(|_| ValidationError::WrongType)?;
        if parsed < self.min_value {
            return Ok(Validated {
                value: self.min_value.to_string(),
                truncated: true,
            });
        }
        if parsed > self.max_value as i64 {
            return Ok(Validated {
                value: self.max_value.to_string(),
                truncated: true,
            });
        }
        Ok(Validated {
            value: value.to_owned(),
            truncated: false,
        })
    }

    /// Go `checkBoolSystemVar`.
    fn check_bool(&self, value: &str) -> Result<Validated, ValidationError> {
        if value.eq_ignore_ascii_case("ON") {
            return Ok(Validated {
                value: "ON".to_owned(),
                truncated: false,
            });
        }
        if value.eq_ignore_ascii_case("OFF") {
            return Ok(Validated {
                value: "OFF".to_owned(),
                truncated: false,
            });
        }
        if let Ok(parsed) = value.parse::<i64>() {
            // Two conversion rules: the default accepts only 0 and 1, while a
            // subset converts any negative integer to ON.
            if self.auto_convert_negative_bool {
                if parsed == 1 || parsed < 0 {
                    return Ok(Validated {
                        value: "ON".to_owned(),
                        truncated: false,
                    });
                }
                if parsed == 0 {
                    return Ok(Validated {
                        value: "OFF".to_owned(),
                        truncated: false,
                    });
                }
            } else {
                if parsed == 0 {
                    return Ok(Validated {
                        value: "OFF".to_owned(),
                        truncated: false,
                    });
                }
                if parsed == 1 {
                    return Ok(Validated {
                        value: "ON".to_owned(),
                        truncated: false,
                    });
                }
            }
        }
        Err(ValidationError::WrongValue)
    }

    /// Go `checkEnumSystemVar`: the value may be a name or its ordinal
    /// position, so `0` selects the first possible value.
    fn check_enum(&self, value: &str) -> Result<Validated, ValidationError> {
        for (index, candidate) in self.possible_values.iter().enumerate() {
            if value.eq_ignore_ascii_case(candidate) || value == index.to_string() {
                return Ok(Validated {
                    value: (*candidate).to_owned(),
                    truncated: false,
                });
            }
        }
        Err(ValidationError::WrongValue)
    }

    /// Go `checkFloatSystemVar`.
    fn check_float(&self, value: &str) -> Result<Validated, ValidationError> {
        if value.is_empty() {
            return Err(ValidationError::WrongType);
        }
        // Go `strconv.ParseFloat`: its own syntax (hex floats included), and
        // an overflowing literal is `ErrRange`, a type error -- not a clamp.
        let parsed = tidb_goruntime::go_strconv::parse_float64(value)
            .map_err(|_| ValidationError::WrongType)?;
        if parsed < self.min_value as f64 {
            return Ok(Validated {
                value: self.min_value.to_string(),
                truncated: true,
            });
        }
        if parsed > self.max_value as f64 {
            return Ok(Validated {
                value: self.max_value.to_string(),
                truncated: true,
            });
        }
        Ok(Validated {
            value: value.to_owned(),
            truncated: false,
        })
    }

    /// Go `checkDurationSystemVar`: parse `time.Duration`, clamp to the
    /// configured nanosecond range, and render through `Duration.String()`.
    fn check_duration(&self, value: &str) -> Result<Validated, ValidationError> {
        let parsed = tidb_config_configtypes::parse_duration(value)
            .map_err(|_| ValidationError::WrongType)?;
        if parsed < self.min_value {
            return Ok(Validated {
                value: tidb_model::go_duration::format_go_duration(self.min_value),
                truncated: true,
            });
        }
        if parsed >= 0 && (parsed as u64) > self.max_value {
            return Ok(Validated {
                value: tidb_model::go_duration::format_go_duration(self.max_value as i64),
                truncated: true,
            });
        }
        Ok(Validated {
            value: tidb_model::go_duration::format_go_duration(parsed),
            truncated: false,
        })
    }
}

/// The wire flags Go `GetNativeValType` returns alongside the datum. Go
/// spells them as `mysql.UnsignedFlag | mysql.BinaryFlag` numeric masks; the
/// two facts are carried by name here.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NativeValFlags {
    /// Go `mysql.UnsignedFlag`.
    pub unsigned: bool,
    /// Go `mysql.BinaryFlag`.
    pub binary: bool,
}

impl SysVarDef {
    /// Go `SysVar.GetNativeValType`: the datum domain a `@@var` read reports,
    /// decided by the registry's `Type`, never the variable's name.
    ///
    /// `TypeUnsigned` parses the stored string as u64 (unparsable becomes 0)
    /// and reports `LONGLONG UNSIGNED BINARY`; `TypeBool` reports the signed
    /// `1`/`0` of `TiDBOptOn` as `LONGLONG BINARY`; everything else stays the
    /// stored string as `VAR_STRING` with no flags.
    #[must_use]
    pub fn get_native_val_type(
        &self,
        val: &str,
    ) -> (
        tidb_datatype::Datum,
        tidb_datatype::FieldTypeCode,
        NativeValFlags,
    ) {
        use tidb_datatype::{Datum, FieldTypeCode};
        match self.var_type {
            TypeFlag::Unsigned => (
                Datum::UInt(val.parse::<u64>().unwrap_or(0)),
                FieldTypeCode::LongLong,
                NativeValFlags {
                    unsigned: true,
                    binary: true,
                },
            ),
            TypeFlag::Bool => {
                // Go `TiDBOptOn`: "ON" case-folded, or exactly "1".
                let on = val.eq_ignore_ascii_case("ON") || val == "1";
                (
                    Datum::Int(i64::from(on)),
                    FieldTypeCode::LongLong,
                    NativeValFlags {
                        unsigned: false,
                        binary: true,
                    },
                )
            }
            _ => (
                Datum::new_string_datum(val.as_bytes().to_vec()),
                FieldTypeCode::VarString,
                NativeValFlags::default(),
            ),
        }
    }

    /// Go `SysVar.SkipInit`: whether a new session leaves the variable out
    /// of its own copy (`loadCommonGlobalVariablesIfNeeded` copies only the
    /// sysvar cache's session view). True for Go's `skipInit` variables, for
    /// noop variables, and for anything without session scope; a session
    /// reads such a variable through to its GLOBAL value until it holds one
    /// (`GetSessionOrGlobalSystemVar`).
    #[must_use]
    pub fn skip_init(&self) -> bool {
        let skip_init = matches!(
            self.name,
            "tidb_snapshot"
                | "tx_isolation_one_shot"
                | "tidb_ddl_reorg_priority"
                | "tidb_slow_query_file"
                | "tidb_wait_split_region_finish"
                | "tidb_wait_split_region_timeout"
                | "tidb_metric_query_step"
                | "tidb_metric_query_range_duration"
                | "rand_seed1"
                | "rand_seed2"
                | "collation_database"
                | "collation_connection"
                | "character_set_database"
                | "character_set_connection"
                | "character_set_server"
                | "tidb_opt_tiflash_concurrency_factor"
                | "tidb_opt_seek_factor"
        );
        skip_init || self.is_noop() || !self.has_session_scope()
    }

    /// Go `SysVar.SkipSysvarCache`: the GC variables and the external
    /// timestamp live in TiKV-backed tables, so peers must not re-execute
    /// them through the sysvar cache.
    #[must_use]
    pub fn skip_sysvar_cache(&self) -> bool {
        matches!(
            self.name,
            tidb_vardef::tidb_vars::TIDB_GC_ENABLE
                | tidb_vardef::tidb_vars::TIDB_GC_RUN_INTERVAL
                | tidb_vardef::tidb_vars::TIDB_GC_LIFETIME
                | tidb_vardef::tidb_vars::TIDB_GC_CONCURRENCY
                | tidb_vardef::tidb_vars::TIDB_GC_SCAN_LOCK_MODE
                | tidb_vardef::tidb_vars::TIDB_EXTERNAL_TS
        )
    }
}

/// The variables `sysvar.go` marks `Depended: true` — other variables refuse
/// to load correctly until these are set, so session-state decode orders them
/// first. The generated catalog does not carry the flag, so the source's three
/// carriers are pinned here.
pub const DEPENDED_SYSVARS: [&str; 8] = [
    tidb_vardef::tidb_vars::TIDB_ENABLE_LOCAL_TXN,
    // tx_read_ts is restored as a datetime in this timezone.
    "time_zone",
    "character_set_database",
    "character_set_connection",
    "character_set_server",
    tidb_vardef::tidb_vars::TIDB_ALLOW_MPP_EXECUTION,
    "tidb_skip_isolation_level_check",
    tidb_vardef::tidb_vars::TIDB_ENABLE_NOOP_FUNCS,
];

/// Go `OrderByDependency`: the depended variables move to the front; unknown
/// names count as not depended. Go iterates a map, so order within each group
/// is unspecified; input order is preserved here, a determinism refinement.
#[must_use]
pub fn order_by_dependency<S: AsRef<str>>(names: &[S]) -> Vec<String> {
    let mut depended = Vec::new();
    let mut not_depended = Vec::new();
    for name in names {
        let name = name.as_ref();
        let is_depended = get_sys_var(name).is_some() && DEPENDED_SYSVARS.contains(&name);
        if is_depended {
            depended.push(name.to_owned());
        } else {
            not_depended.push(name.to_owned());
        }
    }
    depended.extend(not_depended);
    depended
}


/// Go `collate.GetCollationByName` (`pkg/util/collate/collate.go`), which
/// `checkCollation` and `checkDefaultCollationForUTF8MB4` (`varsutil.go`)
/// resolve through: a name outside the parser registry is
/// `ErrUnknownCollation`, and a registered collation the new collation
/// framework does not implement is `ErrUnsupportedCollation`. Both are 1273.
pub fn supported_collation(
    value: &str,
    original: &str,
) -> Result<tidb_charset::CollationInfo, SqlError> {
    tidb_datatype::get_supported_collation_by_name(value).map_err(|error| match error {
        tidb_datatype::CollationError::UnsupportedCollation(_) => SqlError::new_f(
            tidb_mysql::errors::errcode::ErrUnknownCollation,
            "Unsupported collation when new collation is enabled: '%-.64s'",
            &[],
            &[FormatArg::from(original)],
        ),
        tidb_datatype::CollationError::Registry(_) => SqlError::new(
            tidb_mysql::errors::errcode::ErrUnknownCollation,
            &[FormatArg::from(original)],
        ),
    })
}

/// Go workloadrepo's `tidb_workload_repository_dest` validation, which Go's
/// workload repository registers with this package: `''` or `table`.
pub fn validate_workload_repository_dest(value: &str) -> Result<String, String> {
    let value = value.to_ascii_lowercase();
    if value.is_empty() || value == "table" {
        Ok(value)
    } else {
        Err(format!(
            "Variable 'tidb_workload_repository_dest' can't be set to the value of '{value}': valid values are '' and 'table'"
        ))
    }
}

#[cfg(test)]
mod variable_core_tests {
    use super::*;
    use tidb_datatype::{Datum, FieldTypeCode};

    fn sysvar_of_type(var_type: TypeFlag) -> SysVarDef {
        SysVarDef {
            var_type,
            ..SysVarDef::PLACEHOLDER
        }
    }

    // Go `TestGetNativeValType`.
    #[test]
    fn native_val_types_follow_the_registry_type() {
        let boolean = sysvar_of_type(TypeFlag::Bool);
        let (val, code, flags) = boolean.get_native_val_type("ON");
        assert_eq!(val, Datum::Int(1));
        assert_eq!(code, FieldTypeCode::LongLong);
        assert_eq!(
            flags,
            NativeValFlags {
                unsigned: false,
                binary: true
            }
        );
        assert_eq!(boolean.get_native_val_type("OFF").0, Datum::Int(0));
        assert_eq!(boolean.get_native_val_type("bogus").0, Datum::Int(0));
        assert_eq!(boolean.get_native_val_type("1").0, Datum::Int(1));

        let unsigned = sysvar_of_type(TypeFlag::Unsigned);
        let (val, code, flags) = unsigned.get_native_val_type("1234");
        assert_eq!(val, Datum::UInt(1234));
        assert_eq!(code, FieldTypeCode::LongLong);
        assert_eq!(
            flags,
            NativeValFlags {
                unsigned: true,
                binary: true
            }
        );
        // Unparsable converts to zero.
        assert_eq!(unsigned.get_native_val_type("bogus").0, Datum::UInt(0));

        let string = sysvar_of_type(TypeFlag::Str);
        let (val, code, flags) = string.get_native_val_type("1234");
        assert_eq!(val, Datum::new_string_datum(b"1234".to_vec()));
        assert_eq!(code, FieldTypeCode::VarString);
        assert_eq!(flags, NativeValFlags::default());
    }

    // Go `TestSkipSysvarCache`.
    #[test]
    fn only_the_tikv_backed_variables_skip_the_cache() {
        for name in [
            "tidb_gc_enable",
            "tidb_gc_run_interval",
            "tidb_gc_life_time",
            "tidb_gc_concurrency",
            "tidb_gc_scan_lock_mode",
            "tidb_external_ts",
        ] {
            let sv = get_sys_var(name).unwrap_or_else(|| panic!("{name} in catalog"));
            assert!(sv.skip_sysvar_cache(), "{name}");
        }
        assert!(!get_sys_var("require_secure_transport")
            .unwrap()
            .skip_sysvar_cache());
        assert!(!get_sys_var("tidb_enable_async_commit")
            .unwrap()
            .skip_sysvar_cache());
    }

    // Go `TestOrderByDependency`: depended names come first, unknown names
    // survive as not depended.
    #[test]
    fn depended_variables_order_first() {
        let names = [
            "unknown",
            "tx_read_only",
            "sql_auto_is_null",
            "tidb_enable_noop_functions",
            "tidb_enforce_mpp",
            "tidb_allow_mpp",
            "tidb_enable_local_txn",
        ];
        let ordered = order_by_dependency(&names);
        let index = |name: &str| {
            ordered
                .iter()
                .position(|n| n == name)
                .unwrap_or_else(|| panic!("{name}"))
        };

        assert!(index("tx_read_only") > index("tidb_enable_noop_functions"));
        assert!(index("sql_auto_is_null") > index("tidb_enable_noop_functions"));
        assert!(index("tidb_enforce_mpp") > index("tidb_allow_mpp"));
        assert!(ordered.contains(&"unknown".to_owned()));
        assert_eq!(ordered.len(), names.len());

        // f137844d4ff: the time zone before tx_read_ts, the isolation check
        // before the isolation levels, each charset before its collation.
        let names = [
            "tx_read_ts",
            "transaction_isolation",
            "tx_isolation",
            "collation_connection",
            "collation_database",
            "collation_server",
            "time_zone",
            "tidb_skip_isolation_level_check",
            "character_set_connection",
            "character_set_database",
            "character_set_server",
        ];
        let ordered = order_by_dependency(&names);
        let index = |name: &str| ordered.iter().position(|n| n == name).unwrap_or_else(|| panic!("{name}"));
        assert!(index("time_zone") < index("tx_read_ts"));
        assert!(index("tidb_skip_isolation_level_check") < index("tx_isolation"));
        assert!(index("tidb_skip_isolation_level_check") < index("transaction_isolation"));
        for (charset, collation) in [
            ("character_set_connection", "collation_connection"),
            ("character_set_database", "collation_database"),
            ("character_set_server", "collation_server"),
        ] {
            assert!(index(charset) < index(collation), "{charset}");
        }
    }
}

#[cfg(test)]
mod tests {
    /// The lookup cache is keyed by the name's address but answers only for
    /// the name the registry holds there: a buffer reused for another name
    /// at the same address resolves to that name.
    #[test]
    fn a_reused_name_buffer_resolves_to_its_new_name() {
        let mut name = String::from("sql_mode");
        let sql_mode = sys_var_index_lookup(&name).expect("sql_mode is registered");
        assert_eq!(sys_var_index_lookup(&name), Some(sql_mode));
        let address = name.as_ptr();
        name.replace_range(.., "hostname");
        assert_eq!(name.as_ptr(), address, "the test needs the same address");
        let hostname = sys_var_index_lookup(&name).expect("hostname is registered");
        assert_ne!(hostname, sql_mode);
        assert_eq!(SYS_VARS[hostname].name, "hostname");
        assert_eq!(sys_var_index_lookup("SQL_MODE"), Some(sql_mode));
    }

    use super::*;

    /// Binary lookup requires sorted, unique, lower-case registry names.
    #[test]
    fn registry_lookup_is_sorted_unique_and_case_insensitive() {
        for pair in SYS_VARS.windows(2) {
            assert!(
                pair[0].name < pair[1].name,
                "unsorted: {} then {}",
                pair[0].name,
                pair[1].name
            );
        }
        // Go TestBuiltInCase / TestSysVarNameIsLowerCase cover every entry.
        for definition in SYS_VARS {
            assert_eq!(
                definition.name.to_ascii_lowercase(),
                definition.name,
                "Go stores registry names lowercased"
            );
        }
        // The lookup is case-insensitive, as Go's is after lowercasing.
        assert!(get_sys_var("AUTOCOMMIT").is_some());
        assert!(get_sys_var("no_such_variable").is_none());
    }

    /// Go `TestDefaultValuesAreSettable`: every writable default must pass its
    /// own type and variable validation in each scope it advertises, without
    /// changing the canonical registry spelling.
    #[test]
    fn default_values_are_settable_like_go() {
        for definition in SYS_VARS {
            if definition.has_session_scope()
                && !definition.is_read_only()
                && !definition.is_internal_session_variable()
            {
                let validated = definition
                    .validate_in_scope(definition.value, SCOPE_SESSION)
                    .unwrap_or_else(|error| {
                        panic!(
                            "session default rejected for {}: {error:?}",
                            definition.name
                        )
                    });
                assert_eq!(validated.value, definition.value, "{}", definition.name);
            }
            if definition.has_global_scope() && !definition.is_read_only() {
                let validated = definition
                    .validate_in_scope(definition.value, SCOPE_GLOBAL)
                    .unwrap_or_else(|error| {
                        panic!("global default rejected for {}: {error:?}", definition.name)
                    });
                assert_eq!(validated.value, definition.value, "{}", definition.name);
            }
        }
    }

    /// Go `TestSettersandGetters`: scope metadata must agree with the live
    /// session/global setter routes, including read-only and internal names.
    #[test]
    fn instance_config_keys_have_matching_sysvars() {
        let json = tidb_config::config_tree::new_config()
            .get_json_config()
            .expect("default config serializes as JSON");
        let value: serde_json::Value =
            serde_json::from_str(&json).expect("GetJSONConfig output is valid JSON");
        let instance = value
            .get("instance")
            .and_then(serde_json::Value::as_object)
            .expect("config includes an instance object");
        for name in instance.keys() {
            assert!(
                get_sys_var(name).is_some(),
                "config option instance.{name} requires a matching sysvar"
            );
        }
    }

    /// Transcreated from Go `sysvar_test.go` `TestSQLSelectLimit`: the
    /// out-of-range value converts rather than erroring.
    #[test]
    fn sql_select_limit() {
        let sv = get_sys_var("sql_select_limit").unwrap();
        assert_eq!(sv.validate("-10").unwrap().value, "0");
        assert_eq!(sv.validate("9999").unwrap().value, "9999");
    }

    /// Transcreated from Go `TestMaxExecutionTime`.
    #[test]
    fn max_execution_time() {
        let sv = get_sys_var("max_execution_time").unwrap();
        assert_eq!(sv.validate("-10").unwrap().value, "0");
        assert_eq!(sv.validate("99999").unwrap().value, "99999");
    }

    /// Go master `TestVarsutil`'s bb80c86a127 case: a GLOBAL | SESSION
    /// boolean, OFF by default, SET_VAR-hint updatable.
    #[test]
    fn tikv_short_circuit_expression() {
        let sv = get_sys_var("tidb_enable_tikv_short_circuit_expression").unwrap();
        assert_eq!(sv.scope, SCOPE_GLOBAL | SCOPE_SESSION);
        assert_eq!(sv.var_type, TypeFlag::Bool);
        assert_eq!(sv.value, "OFF");
        assert!(crate::hint_updatable_vars::is_hint_updatable_verified("tidb_enable_tikv_short_circuit_expression"));
    }

    /// Go `TestDMLMaxExecutionTime` (b82bed1eca2).
    #[test]
    fn dml_max_execution_time() {
        let sv = get_sys_var("tidb_dml_max_execution_time").unwrap();
        assert_eq!(sv.scope, SCOPE_GLOBAL | SCOPE_SESSION);
        assert_eq!(sv.value, "0");
        assert!(crate::hint_updatable_vars::is_hint_updatable_verified("tidb_dml_max_execution_time"));
        assert_eq!(sv.validate("-10").unwrap().value, "0");
        assert_eq!(sv.validate("99999").unwrap().value, "99999");
        let mut vars = crate::vars::SessionVars::default();
        vars.set_system("tidb_dml_max_execution_time", "99999".to_owned()).unwrap();
        assert_eq!(vars.dml_max_execution_time(), 99999);
    }

    /// Transcreated from Go `TestNetBufferLength`: unsigned bounds clamp to
    /// 1024 and 1048576, while an in-range value is preserved.
    #[test]
    fn net_buffer_length_validation_matches_go() {
        let sv = get_sys_var("net_buffer_length").unwrap();
        assert_eq!(sv.validate("1").unwrap().value, "1024");
        assert_eq!(sv.validate("10485760").unwrap().value, "1048576");
        assert_eq!(sv.validate("524288").unwrap().value, "524288");
    }

    /// Transcreated from Go `TestTiDBBatchPendingTiFlashCount`: unsigned
    /// values accept non-negative integers and reject decimal input.
    #[test]
    fn compute_topology_batch_dispatch_policy_rejects_invalid_names() {
        let sv = get_sys_var("tiflash_compute_dispatch_policy").unwrap();
        for valid in ["consistent_hash", "round_robin"] {
            assert_eq!(sv.validate(valid).unwrap().value, valid);
        }
        for invalid in ["ROUND_ROBIN", " consistent_hash", "random", ""] {
            assert_eq!(sv.validate(invalid), Err(ValidationError::Refused(format!(
                "unexpected tiflash_compute dispatch policy, expect [consistent_hash round_robin], got {invalid}"
            ))));
        }
    }

    #[test]
    fn batch_pending_tiflash_count_validation_matches_go() {
        let sv = get_sys_var("tidb_batch_pending_tiflash_count").unwrap();
        assert_eq!(sv.validate("-10").unwrap().value, "0");
        assert_eq!(sv.validate("9999").unwrap().value, "9999");
        assert_eq!(sv.validate("1.5"), Err(ValidationError::WrongType));
    }

    /// Transcreated from Go `TestTiFlashMaxBytes` and
    /// `TestTiFlashMemQuotaQueryPerNode`: signed byte quotas clamp negative
    /// values to -1 and retain ordinary values, but do not accept an integer
    /// outside the signed 64-bit domain.
    #[test]
    fn tiflash_signed_quota_validation_matches_go() {
        for name in [
            "tidb_max_bytes_before_tiflash_external_join",
            "tidb_max_bytes_before_tiflash_external_group_by",
            "tidb_max_bytes_before_tiflash_external_sort",
            "tiflash_mem_quota_query_per_node",
        ] {
            let sv = get_sys_var(name).unwrap();
            assert_eq!(sv.validate("-10").unwrap().value, "-1", "{name}");
            assert_eq!(sv.validate("100").unwrap().value, "100", "{name}");
            assert!(sv.validate("9223372036854775808").is_err(), "{name}");
        }
    }

    /// Transcreated from Go `TestTiFlashQuerySpillRatio`: the generic float
    /// range is narrowed by the variable-specific closure to [0, 0.85].
    #[test]
    fn tiflash_query_spill_ratio_validation_matches_go() {
        let sv = get_sys_var("tiflash_query_spill_ratio").unwrap();
        assert_eq!(sv.validate("-10").unwrap().value, "0");
        assert_eq!(
            sv.validate("100"),
            Err(ValidationError::Refused(
                "The valid value of tidb_tiflash_auto_spill_ratio is between 0 and 0.85".into()
            ))
        );
        assert_eq!(
            sv.validate("0.9"),
            Err(ValidationError::Refused(
                "The valid value of tidb_tiflash_auto_spill_ratio is between 0 and 0.85".into()
            ))
        );
        assert_eq!(sv.validate("0.85").unwrap().value, "0.85");
    }

    /// Transcreated from Go `TestTiFlashHashJoinVersion`: only the legacy and
    /// optimized spellings are accepted, case-insensitively.
    #[test]
    fn tiflash_hash_join_version_validation_matches_go() {
        let sv = get_sys_var("tiflash_hash_join_version").unwrap();
        for value in ["legacy", "optimized", "Legacy", "Optimized", "LegaCy"] {
            assert!(sv.validate(value).is_ok(), "{value}");
        }
        assert_eq!(
            sv.validate("invalid"),
            Err(ValidationError::Refused(
                "incorrect value: `invalid`. tiflash_hash_join_version options: legacy, optimized"
                    .into()
            ))
        );
    }

    /// Transcreated from Go `TestTiDBMemQuotaQuery`: signed query memory is
    /// unlimited at -1, with lower values clamped to that sentinel.
    #[test]
    fn mem_quota_query_validation_matches_go() {
        let sv = get_sys_var("tidb_mem_quota_query").unwrap();
        for scope in [SCOPE_GLOBAL, SCOPE_SESSION] {
            assert_eq!(
                sv.validate_in_scope("33554432", scope).unwrap().value,
                "33554432"
            );
            assert_eq!(sv.validate_in_scope("-2", scope).unwrap().value, "-1");
        }
    }

    /// Transcreated from Go `TestTiDBQueryLogMaxLen`: the global log-length
    /// limit clamps into [0, 1 GiB].
    #[test]
    fn query_log_max_len_validation_matches_go() {
        let sv = get_sys_var("tidb_query_log_max_len").unwrap();
        assert_eq!(
            sv.validate_in_scope("33554432", SCOPE_GLOBAL)
                .unwrap()
                .value,
            "33554432"
        );
        assert_eq!(
            sv.validate_in_scope("1073741825", SCOPE_GLOBAL)
                .unwrap()
                .value,
            "1073741824"
        );
        assert_eq!(sv.validate_in_scope("-2", SCOPE_GLOBAL).unwrap().value, "0");
    }

    /// Transcreated from Go `TestTiDBCommitterConcurrency`: the global
    /// committer worker count clamps into [1, 10000].
    #[test]
    fn committer_concurrency_validation_matches_go() {
        let sv = get_sys_var("tidb_committer_concurrency").unwrap();
        assert_eq!(
            sv.validate_in_scope("1024", SCOPE_GLOBAL).unwrap().value,
            "1024"
        );
        assert_eq!(
            sv.validate_in_scope("10001", SCOPE_GLOBAL).unwrap().value,
            "10000"
        );
        assert_eq!(sv.validate_in_scope("0", SCOPE_GLOBAL).unwrap().value, "1");
    }

    /// Transcreated from Go `TestTiDBDDLFlashbackConcurrency`: the global
    /// DDL flashback worker count clamps into [1, 256].
    #[test]
    fn ddl_flashback_concurrency_validation_matches_go() {
        let sv = get_sys_var("tidb_ddl_flashback_concurrency").unwrap();
        assert_eq!(
            sv.validate_in_scope("128", SCOPE_GLOBAL).unwrap().value,
            "128"
        );
        assert_eq!(
            sv.validate_in_scope("257", SCOPE_GLOBAL).unwrap().value,
            "256"
        );
        assert_eq!(sv.validate_in_scope("0", SCOPE_GLOBAL).unwrap().value, "1");
    }

    /// Transcreated from Go `TestDDLWorkers`: both DDL reorg controls clamp
    /// out-of-range unsigned values to their registered bounds and preserve
    /// values inside the range.
    #[test]
    fn ddl_reorg_worker_and_batch_bounds_match_go() {
        let workers = get_sys_var("tidb_ddl_reorg_worker_cnt").unwrap();
        assert_eq!(
            workers
                .validate_in_scope("-100", SCOPE_GLOBAL)
                .unwrap()
                .value,
            "1"
        );
        assert_eq!(
            workers
                .validate_in_scope("1234", SCOPE_GLOBAL)
                .unwrap()
                .value,
            "256"
        );
        assert_eq!(
            workers
                .validate_in_scope("100", SCOPE_GLOBAL)
                .unwrap()
                .value,
            "100"
        );

        let batch = get_sys_var("tidb_ddl_reorg_batch_size").unwrap();
        assert_eq!(
            batch.validate_in_scope("10", SCOPE_GLOBAL).unwrap().value,
            "32"
        );
        assert_eq!(
            batch
                .validate_in_scope("999999", SCOPE_GLOBAL)
                .unwrap()
                .value,
            "10240"
        );
        assert_eq!(
            batch.validate_in_scope("100", SCOPE_GLOBAL).unwrap().value,
            "100"
        );
    }

    /// Transcreated from Go `TestSetJobScheduleWindow`: TTL schedule globals
    /// normalize short UTC clock values into the full `HH:MM +0000` form.
    #[test]
    fn ttl_job_schedule_window_validation_matches_go() {
        for name in [
            "tidb_ttl_job_schedule_window_start_time",
            "tidb_ttl_job_schedule_window_end_time",
        ] {
            let sv = get_sys_var(name).unwrap();
            assert_eq!(
                sv.validate_in_scope("16:11", SCOPE_GLOBAL).unwrap().value,
                "16:11 +0000",
                "{name}"
            );
            assert_eq!(
                sv.validate_in_scope("16:11 +0000", SCOPE_GLOBAL)
                    .unwrap()
                    .value,
                "16:11 +0000",
                "{name}"
            );
            assert!(
                sv.validate_in_scope("25:00", SCOPE_GLOBAL).is_err(),
                "{name}"
            );
        }
    }

    /// Transcreated from Go `TestTiDBServerMemoryLimitSessMinSize`: byte
    /// suffixes are converted to decimal bytes and positive values below 128
    /// are clamped with the truncation flag.
    #[test]
    fn server_memory_limit_session_min_size_validation_matches_go() {
        let sv = get_sys_var("tidb_server_memory_limit_sess_min_size").unwrap();
        let small = sv.validate("100").unwrap();
        assert_eq!(small.value, "128");
        assert!(small.truncated);
        assert_eq!(sv.validate("123456").unwrap().value, "123456");
        assert_eq!(sv.validate("123MB").unwrap().value, "128974848");
        assert_eq!(
            sv.validate("18446744073709551615").unwrap().value,
            "18446744073709551615"
        );
        assert_eq!(sv.validate("700MBaa"), Err(ValidationError::WrongType));
        for invalid in ["32b", "32kb", "32.5KiB", "1e2KiB"] {
            assert_eq!(
                sv.validate(invalid),
                Err(ValidationError::WrongType),
                "{invalid}"
            );
        }
    }

    /// Transcreated from Go `TestTiDBServerMemoryLimit`: the memory-limit
    /// parser preserves valid unit/decimal spellings and clamps a positive
    /// sub-512MiB value to `512MB`.
    #[test]
    fn server_memory_limit_validation_matches_go() {
        let sv = get_sys_var("tidb_server_memory_limit").unwrap();
        let small = sv.validate("100MB").unwrap();
        assert_eq!(small.value, "512MB");
        assert!(small.truncated);
        assert_eq!(sv.validate("0").unwrap().value, "0");
        assert_eq!(
            sv.validate("18446744073709551615").unwrap().value,
            "18446744073709551615"
        );
        assert_eq!(sv.validate("1073741824").unwrap().value, "1073741824");
        match sv.validate("123aaa123") {
            Err(ValidationError::SqlError(error)) => {
                assert_eq!(
                    error.code,
                    tidb_mysql::errors::errcode::ErrTruncatedWrongValue
                );
                assert_eq!(
                    error.message,
                    "Truncated incorrect tidb_server_memory_limit value: '123aaa123'"
                );
            }
            other => panic!("expected Go's 1292 error, got {other:?}"),
        }
        // Test can't obtain physical memory (Go `GetMemTotalError`): a
        // percentage has no total to resolve against.
        if tidb_memory::mem_total().is_ok() {
            assert!(sv.validate("75%").is_ok());
        }
        let _no_total =
            tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/util/memory/GetMemTotalError", "return(true)");
        assert!(sv.validate("75%").is_err());
    }

    /// Transcreated from Go `TestTiDBServerMemoryLimitGCTrigger`: decimal
    /// fractions and integer percentages normalize to a fraction, with the
    /// lower bound and the percent parser's exclusive 100% boundary enforced.
    #[test]
    fn server_memory_limit_gc_trigger_validation_matches_go() {
        let sv = get_sys_var("tidb_server_memory_limit_gc_trigger").unwrap();
        assert_eq!(sv.validate("0.8").unwrap().value, "0.8");
        assert_eq!(sv.validate("90%").unwrap().value, "0.9");
        assert_eq!(sv.validate("99%").unwrap().value, "0.99");
        assert!(matches!(
            sv.validate("0.51"),
            Err(ValidationError::Refused(message))
                if message.contains("gogc_tuner_threshold + 0.05")
        ));
        let threshold_low =
            |name: &str| (name == "tidb_gogc_tuner_threshold").then(|| "0.4".to_owned());
        assert_eq!(
            sv.validate_in_scope_with_lookup("51%", SCOPE_GLOBAL, Some(&threshold_low))
                .unwrap()
                .value,
            "0.51"
        );
        for value in ["100%", "101%"] {
            assert!(
                matches!(sv.validate(value), Err(ValidationError::Refused(message)) if message.contains("strconv.ParseFloat"))
            );
        }
        assert_eq!(sv.validate("0.5"), Err(ValidationError::WrongValue));
    }

    /// Transcreated from Go `TestDefaultMemoryDebugModeValue`: both memory
    /// debug controls retain the zero default.
    #[test]
    fn memory_debug_mode_defaults_match_go() {
        for name in [
            "tidb_memory_debug_mode_min_heap_inuse",
            "tidb_memory_debug_mode_alarm_ratio",
        ] {
            assert_eq!(get_sys_var(name).unwrap().value, "0", "{name}");
        }
    }

    /// Transcreated from Go `TestTimestamp`: values below the minimum clamp
    /// with the truncation flag, values above the Int32 maximum are rejected,
    /// and the upper bound itself remains valid.
    #[test]
    fn timestamp_validation_matches_go() {
        let sv = get_sys_var("timestamp").unwrap();
        let truncated = sv.validate("-5").unwrap();
        assert_eq!(truncated.value, "0");
        assert!(truncated.truncated);
        assert_eq!(sv.validate("3147483698"), Err(ValidationError::WrongValue));
        assert_eq!(sv.validate("2147483648"), Err(ValidationError::WrongValue));
        assert_eq!(sv.validate("2147483647").unwrap().value, "2147483647");
    }

    /// Transcreated from Go `TestTiFlashMaxBytes`: these carry
    /// `AllowAutoValue`, so a negative clamps to -1, and a value past
    /// `i64::MAX` cannot convert and is an error.
    #[test]
    fn tiflash_max_bytes() {
        for name in [
            "tidb_max_bytes_before_tiflash_external_join",
            "tidb_max_bytes_before_tiflash_external_group_by",
            "tidb_max_bytes_before_tiflash_external_sort",
        ] {
            let sv = get_sys_var(name).unwrap();
            assert_eq!(sv.validate("-10").unwrap().value, "-1", "{name}");
            assert_eq!(sv.validate("100").unwrap().value, "100", "{name}");
            // i64::MAX + 1 is out of the Int64 range, so it cannot convert.
            assert_eq!(
                sv.validate("9223372036854775808"),
                Err(ValidationError::WrongType),
                "{name}"
            );
        }
    }

    /// Transcreated from Go `TestTiDBMultiStatementMode`: an enum accepts a
    /// name in any case or its ordinal position, and answers with the
    /// canonical name.
    #[test]
    fn tidb_multi_statement_mode() {
        let sv = get_sys_var("tidb_multi_statement_mode").unwrap();
        assert_eq!(sv.validate("on").unwrap().value, "ON");
        assert_eq!(sv.validate("0").unwrap().value, "OFF");
        assert_eq!(sv.validate("Warn").unwrap().value, "WARN");
    }

    /// Go `TestSecureAuth`: the compatibility switch permanently rejects
    /// OFF with ErrWrongValueForVar while accepting ON.
    #[test]
    fn secure_auth_rejects_off_and_accepts_on() {
        let sv = get_sys_var("secure_auth").unwrap();
        assert_eq!(sv.validate("OFF"), Err(ValidationError::WrongValue));
        assert_eq!(sv.validate("ON").unwrap().value, "ON");
    }

    #[test]
    fn allow_empty_tables_name_live_registry_entries() {
        for name in ALLOW_EMPTY_VARS.iter().chain(ALLOW_EMPTY_ALL_VARS) {
            assert!(
                get_sys_var(name).is_some(),
                "the hand-maintained allow-empty table names no registry entry: {name}"
            );
        }
        assert_eq!(
            get_sys_var("tidb_capture_plan_baselines")
                .unwrap()
                .validate_in_scope("", SCOPE_GLOBAL)
                .unwrap()
                .value,
            ""
        );
    }

    /// Go's `validateReadConsistencyLevel` (`session.go:702`): only
    /// `strict`/`weak` in any case; stored as typed; anything else is
    /// `ErrWrongTypeForVar` (1232).
    #[test]
    fn read_consistency_whitelist_matches_go() {
        let sv = get_sys_var("tidb_read_consistency").unwrap();
        assert_eq!(sv.validate("strict").unwrap().value, "strict");
        assert_eq!(sv.validate("WEAK").unwrap().value, "WEAK");
        assert_eq!(sv.validate("bogus"), Err(ValidationError::WrongType));
        assert_eq!(sv.validate(""), Err(ValidationError::WrongType));
    }

    /// Go `variable/tests/variable_test.go`'s primitive validation cases:
    /// numeric types clamp with a truncation marker, bools accept only the
    /// documented spellings, and enums accept names or ordinal positions.
    #[test]
    fn primitive_type_validation_matches_go() {
        let int = SysVarDef {
            name: "mynewsysvar",
            var_type: TypeFlag::Int,
            min_value: 10,
            max_value: 300,
            allow_auto_value: true,
            ..SysVarDef::PLACEHOLDER
        };
        assert_eq!(int.validate("301").unwrap().value, "300");
        assert!(int.validate("301").unwrap().truncated);
        assert_eq!(int.validate("5").unwrap().value, "10");
        assert_eq!(int.validate("-1").unwrap().value, "-1");
        assert_eq!(int.validate("oN"), Err(ValidationError::WrongType));

        let unsigned = SysVarDef {
            var_type: TypeFlag::Unsigned,
            min_value: 10,
            max_value: 300,
            allow_auto_value: true,
            ..int
        };
        assert_eq!(unsigned.validate("301").unwrap().value, "300");
        assert_eq!(unsigned.validate("-301").unwrap().value, "10");
        assert_eq!(unsigned.validate("-ERR"), Err(ValidationError::WrongType));
        assert_eq!(unsigned.validate("-1").unwrap().value, "-1");

        let float = SysVarDef {
            var_type: TypeFlag::Float,
            min_value: 2,
            max_value: 7,
            ..SysVarDef::PLACEHOLDER
        };
        assert_eq!(float.validate("1.1").unwrap().value, "2");
        assert_eq!(float.validate("22").unwrap().value, "7");
        assert_eq!(float.validate("stringval"), Err(ValidationError::WrongType));

        let boolean = SysVarDef {
            var_type: TypeFlag::Bool,
            auto_convert_negative_bool: true,
            ..SysVarDef::PLACEHOLDER
        };
        assert_eq!(boolean.validate("0").unwrap().value, "OFF");
        assert_eq!(boolean.validate("1").unwrap().value, "ON");
        assert_eq!(boolean.validate("-1").unwrap().value, "ON");
        assert_eq!(boolean.validate("0.000"), Err(ValidationError::WrongValue));

        let enumeration = SysVarDef {
            var_type: TypeFlag::Enum,
            possible_values: &["OFF", "ON", "AUTO"],
            ..SysVarDef::PLACEHOLDER
        };
        assert_eq!(enumeration.validate("oFf").unwrap().value, "OFF");
        assert_eq!(enumeration.validate("2").unwrap().value, "AUTO");
        assert_eq!(
            enumeration.validate("randomstring"),
            Err(ValidationError::WrongValue)
        );
    }

    /// Go `TestSysVar` reads `runtime.GOOS` and `runtime.GOARCH` for the
    /// compile-platform variables; the Rust registry must not retain the
    /// developer machine's captured values in cross-compiled builds.
    #[test]
    fn compile_platform_sysvars_follow_the_target() {
        assert_eq!(
            get_sys_var("version_compile_os").unwrap().value,
            // Go's GOOS spells macOS "darwin".
            if cfg!(target_os = "macos") {
                "darwin"
            } else {
                std::env::consts::OS
            }
        );
        // go spells x86-64 `amd64` and arm64 `arm64` (`runtime.GOARCH`).
        let expected_machine = match std::env::consts::ARCH {
            "x86_64" => "amd64",
            "aarch64" => "arm64",
            other => other,
        };
        assert_eq!(
            get_sys_var("version_compile_machine").unwrap().value,
            expected_machine
        );
    }

    /// Go `TestTimeValidation` and `TestDurationValidation`: time values are
    /// expanded to the full offset form, while durations clamp and render with
    /// Go's `time.Duration.String()` spelling.
    #[test]
    fn time_and_duration_validation_match_go() {
        let time = SysVarDef {
            var_type: TypeFlag::Time,
            ..SysVarDef::PLACEHOLDER
        };
        assert_eq!(time.validate("23:59 +0000").unwrap().value, "23:59 +0000");
        assert_eq!(time.validate("3:00 +0000").unwrap().value, "03:00 +0000");
        // Go `checkTimeSystemVar` returns `time.ParseInLocation`'s own error.
        assert_eq!(
            time.validate("0.000"),
            Err(ValidationError::Refused(
                r#"parsing time "0.000" as "15:04": cannot parse ".000" as ":""#.to_owned()
            ))
        );

        let duration = SysVarDef {
            var_type: TypeFlag::Duration,
            min_value: 1_000_000_000,
            max_value: 3_600_000_000_000,
            ..SysVarDef::PLACEHOLDER
        };
        assert_eq!(duration.validate("1hr"), Err(ValidationError::WrongType));
        assert_eq!(duration.validate("1ms").unwrap().value, "1s");
        assert_eq!(duration.validate("2h10m").unwrap().value, "1h0m0s");
    }

    /// Go `TestValidate`'s fallback-engine matrix: only TiFlash is accepted,
    /// with whitespace trimming and duplicate suppression.
    #[test]
    fn allow_fallback_to_tikv_validation_matches_go() {
        let sv = get_sys_var(tidb_vardef::tidb_vars::TIDB_ALLOW_FALLBACK_TO_TIKV).unwrap();
        assert_eq!(
            sv.validate(""),
            Ok(Validated {
                value: String::new(),
                truncated: false,
            })
        );
        assert_eq!(sv.validate("tiflash").unwrap().value, "tiflash");
        assert_eq!(sv.validate("  tiflash  ").unwrap().value, "tiflash");
        assert_eq!(sv.validate("tiflash,tiflash").unwrap().value, "tiflash");
        for value in ["tikv", "tidb", "tiflash,tikv,tidb"] {
            assert_eq!(
                sv.validate(value),
                Err(ValidationError::WrongValue),
                "{value}"
            );
        }
    }

    /// Go `TestValidateStmtSummary`'s global-scope matrix: empty values are
    /// rejected, while the integer controls clamp the same out-of-range
    /// inputs instead of refusing the assignment.
    #[test]
    fn stmt_summary_validation_matches_go() {
        let cases = [
            (tidb_vardef::tidb_vars::TIDB_ENABLE_STMT_SUMMARY, "", true),
            (
                tidb_vardef::tidb_vars::TIDB_STMT_SUMMARY_INTERNAL_QUERY,
                "",
                true,
            ),
            (
                tidb_vardef::tidb_vars::TIDB_STMT_SUMMARY_REFRESH_INTERVAL,
                "",
                true,
            ),
            (
                tidb_vardef::tidb_vars::TIDB_STMT_SUMMARY_REFRESH_INTERVAL,
                "0",
                false,
            ),
            (
                tidb_vardef::tidb_vars::TIDB_STMT_SUMMARY_REFRESH_INTERVAL,
                "99999999999",
                false,
            ),
            (
                tidb_vardef::tidb_vars::TIDB_STMT_SUMMARY_HISTORY_SIZE,
                "",
                true,
            ),
            (
                tidb_vardef::tidb_vars::TIDB_STMT_SUMMARY_HISTORY_SIZE,
                "0",
                false,
            ),
            (
                tidb_vardef::tidb_vars::TIDB_STMT_SUMMARY_HISTORY_SIZE,
                "-1",
                false,
            ),
            (
                tidb_vardef::tidb_vars::TIDB_STMT_SUMMARY_HISTORY_SIZE,
                "99999999",
                false,
            ),
            (
                tidb_vardef::tidb_vars::TIDB_STMT_SUMMARY_MAX_STMT_COUNT,
                "",
                true,
            ),
            (
                tidb_vardef::tidb_vars::TIDB_STMT_SUMMARY_MAX_STMT_COUNT,
                "0",
                false,
            ),
            (
                tidb_vardef::tidb_vars::TIDB_STMT_SUMMARY_MAX_STMT_COUNT,
                "99999999",
                false,
            ),
            (
                tidb_vardef::tidb_vars::TIDB_STMT_SUMMARY_MAX_SQL_LENGTH,
                "",
                true,
            ),
            (
                tidb_vardef::tidb_vars::TIDB_STMT_SUMMARY_MAX_SQL_LENGTH,
                "0",
                false,
            ),
            (
                tidb_vardef::tidb_vars::TIDB_STMT_SUMMARY_MAX_SQL_LENGTH,
                "-1",
                false,
            ),
            (
                tidb_vardef::tidb_vars::TIDB_STMT_SUMMARY_MAX_SQL_LENGTH,
                "99999999999",
                false,
            ),
        ];
        for (name, value, should_error) in cases {
            let result = get_sys_var(name)
                .unwrap()
                .validate_in_scope(value, SCOPE_GLOBAL);
            assert_eq!(result.is_err(), should_error, "{name}={value}");
        }
    }

    /// Go's mpp_exchange_compression_mode Validation (`sysvar.go:3308`):
    /// the four mode names pass (case-insensitively, stored as typed) and
    /// anything else is refused with the option list, reporting as 1105.
    #[test]
    fn mpp_exchange_compression_mode_whitelist_matches_go() {
        let sv = get_sys_var("mpp_exchange_compression_mode").unwrap();
        assert_eq!(sv.validate("UNSPECIFIED").unwrap().value, "UNSPECIFIED");
        assert_eq!(sv.validate("fast").unwrap().value, "fast");
        assert_eq!(
            sv.validate("HIGH_COMPRESSION").unwrap().value,
            "HIGH_COMPRESSION"
        );
        let refused = sv.validate("bogus");
        match refused {
            Err(ValidationError::Refused(message)) => {
                assert!(message.contains("incorrect value: `bogus`"), "{message}");
                assert!(
                    message.contains("NONE, FAST, HIGH_COMPRESSION, UNSPECIFIED"),
                    "{message}"
                );
            }
            other => panic!("expected a refused error, got {other:?}"),
        }
    }

    /// Go's init_connect Validation (`sysvar.go:704`): the value must parse
    /// as SQL; a parse failure is `ErrWrongTypeForVar` (1232) and the empty
    /// value passes (zero statements).
    #[test]
    fn init_connect_value_must_parse_as_sql_like_go() {
        let sv = get_sys_var("init_connect").unwrap();
        assert_eq!(
            sv.validate("SET autocommit = 1").unwrap().value,
            "SET autocommit = 1"
        );
        assert_eq!(
            sv.validate(""),
            Ok(Validated {
                value: String::new(),
                truncated: false
            })
        );
        assert_eq!(
            sv.validate("THIS IS NOT SQL ~~~"),
            Err(ValidationError::WrongType)
        );
    }

    /// Go's mpp_version Validation (`sysvar.go:3335`): UNSPECIFIED and the
    /// integer range [-1, 3] pass (stored as typed); anything else is
    /// refused with the option list.
    #[test]
    fn mpp_version_whitelist_matches_go() {
        let sv = get_sys_var("mpp_version").unwrap();
        assert_eq!(sv.validate("UNSPECIFIED").unwrap().value, "UNSPECIFIED");
        assert_eq!(sv.validate("0").unwrap().value, "0");
        assert_eq!(sv.validate("3").unwrap().value, "3");
        assert_eq!(sv.validate("-1").unwrap().value, "-1");
        match sv.validate("4") {
            Err(ValidationError::Refused(message)) => {
                assert!(
                    message.contains(
                        "incorrect value: 4. mpp_version options: -1 (unspecified), 0, 1, 2, 3"
                    ),
                    "{message}"
                );
            }
            other => panic!("expected a refused error, got {other:?}"),
        }
        match sv.validate("bogus") {
            Err(ValidationError::Refused(message)) => {
                assert!(message.contains("bogus"), "{message}");
            }
            other => panic!("expected a refused error, got {other:?}"),
        }
    }

    /// The mem-arbitrator whitelist shapes (`sysvar.go`, the
    /// tidb_mem_arbitrator_* entries).
    #[test]
    fn mem_arbitrator_validations_match_go() {
        let mode = get_sys_var("tidb_mem_arbitrator_mode").unwrap();
        assert_eq!(mode.validate("STANDARD").unwrap().value, "standard");
        assert_eq!(mode.validate("disable").unwrap().value, "disable");
        assert!(matches!(
            mode.validate("bogus"),
            Err(ValidationError::Refused(_))
        ));

        let wait_averse = get_sys_var("tidb_mem_arbitrator_wait_averse").unwrap();
        for ok in ["0", "1", "nolimit"] {
            assert_eq!(wait_averse.validate(ok).unwrap().value, ok);
        }
        assert!(matches!(
            wait_averse.validate("2"),
            Err(ValidationError::Refused(_))
        ));

        let reserved = get_sys_var("tidb_mem_arbitrator_query_reserved").unwrap();
        assert_eq!(reserved.validate("0").unwrap().value, "0");
        assert_eq!(reserved.validate("2").unwrap().value, "2");
        assert!(matches!(
            reserved.validate("1"),
            Err(ValidationError::Refused(_))
        ));
        for invalid in ["9223372036854775808", "18446744073709551615"] {
            assert!(
                matches!(reserved.validate(invalid), Err(ValidationError::Refused(_))),
                "{invalid}"
            );
        }

        let soft_limit = get_sys_var("tidb_mem_arbitrator_soft_limit").unwrap();
        assert_eq!(soft_limit.validate("0").unwrap().value, "0");
        assert_eq!(soft_limit.validate("AUTO").unwrap().value, "auto");
        assert_eq!(soft_limit.validate("0.8").unwrap().value, "0.8");
        assert_eq!(soft_limit.validate("1").unwrap().value, "1");
        assert_eq!(soft_limit.validate("2").unwrap().value, "2");
        for invalid in ["-1", "0.0", "1.1", "bogus"] {
            assert!(matches!(
                soft_limit.validate(invalid),
                Err(ValidationError::Refused(_))
            ));
        }
    }

    /// Go's tidb_gogc_tuner_threshold Validation (`sysvar.go`): the float
    /// type check comes first (a non-number is 1232, a negative value clamps
    /// to 0), then the threshold must stay 0.05 below the GC trigger.
    #[test]
    fn gogc_tuner_threshold_validates_like_go() {
        let sv = get_sys_var("tidb_gogc_tuner_threshold").unwrap();
        // Go TestLimitBetweenVariable: compare production defaults.
        let trigger = get_sys_var("tidb_server_memory_limit_gc_trigger").unwrap();
        assert!(sv.value.parse::<f64>().unwrap() + 0.05 < trigger.value.parse::<f64>().unwrap());
        assert_eq!(sv.validate("0.3").unwrap().value, "0.3");
        assert_eq!(sv.validate("bogus"), Err(ValidationError::WrongType));
        let clamped = sv.validate("-5").unwrap();
        assert_eq!((clamped.value.as_str(), clamped.truncated), ("0", true));
        assert!(matches!(sv.validate("0.7"), Err(ValidationError::Refused(_))));
        let raised = |name: &str| (name == "tidb_server_memory_limit_gc_trigger").then(|| "0.99".to_owned());
        assert_eq!(sv.validate_in_scope_with_lookup("0.9", SCOPE_GLOBAL, Some(&raised)).unwrap().value, "0.9");
    }

    /// Go's allow-fallback engine whitelist (`sysvar.go:2657`) and the
    /// analyze skip column types whitelist (`varsutil.go:501`).
    #[test]
    fn fallback_and_skip_column_type_whitelists_match_go() {
        let fallback = get_sys_var("tidb_allow_fallback_to_tikv").unwrap();
        assert_eq!(fallback.validate("").unwrap().value, "");
        // Dedup is by store type: the second (any-case) occurrence is a
        // no-op, so the normalized form lists tiflash once.
        assert_eq!(
            fallback.validate(" tiflash , TIFLASH ").unwrap().value,
            "tiflash"
        );
        assert!(matches!(
            fallback.validate(" TIKV "),
            Err(ValidationError::WrongValue)
        ));
        assert!(matches!(
            fallback.validate("tiflash,tikv"),
            Err(ValidationError::WrongValue)
        ));

        let skip = get_sys_var("tidb_analyze_skip_column_types").unwrap();
        assert_eq!(skip.validate("").unwrap().value, "");
        assert_eq!(skip.validate(" JSON , Blob ").unwrap().value, "json,blob");
        assert!(matches!(
            skip.validate("varchar"),
            Err(ValidationError::WrongValue)
        ));
    }

    /// Go's max_dist_task_nodes zero refusal and the evolve-plan-baselines
    /// ON refusal (bare errors, 1105).
    #[test]
    fn max_dist_task_nodes_and_evolve_baselines_match_go() {
        let nodes = get_sys_var("tidb_max_dist_task_nodes").unwrap();
        assert_eq!(nodes.validate("-1").unwrap().value, "-1");
        assert_eq!(nodes.validate("128").unwrap().value, "128");
        match nodes.validate("0") {
            Err(ValidationError::Refused(message)) => {
                assert!(message.contains("-1 or [1, 128]"), "{message}");
            }
            other => panic!("expected a refused error, got {other:?}"),
        }

        let evolve = get_sys_var("tidb_evolve_plan_baselines").unwrap();
        assert_eq!(evolve.validate("OFF").unwrap().value, "OFF");
        match evolve.validate("ON") {
            Err(ValidationError::Refused(message)) => {
                assert!(
                    message.contains("Cannot enable baseline evolution"),
                    "{message}"
                );
            }
            other => panic!("expected a refused error, got {other:?}"),
        }
    }

    /// Go `TestIsNoop`: MySQL compatibility variables are marked no-op while
    /// ordinary optimizer/session variables remain active.
    #[test]
    fn noop_metadata_matches_go() {
        assert!(SENSITIVE_SYS_VARS.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(get_sys_var("init_connect").unwrap().is_sensitive());
        assert!(!get_sys_var("autocommit").unwrap().is_sensitive());
        assert!(get_sys_var("tx_read_only").unwrap().is_noop());
        assert!(get_sys_var("read_only").unwrap().is_noop());
        assert!(get_sys_var("innodb_fast_shutdown").unwrap().is_noop());
        assert!(!get_sys_var("tidb_multi_statement_mode").unwrap().is_noop());
        assert!(!get_sys_var("default_password_lifetime").unwrap().is_noop());
        assert!(get_sys_var("innodb_buffer_pool_size").unwrap().is_noop());
        assert!(get_sys_var("default_storage_engine").unwrap().is_noop());
        // `is_noop` binary-searches the list, and every Go noop name is a
        // registered variable.
        assert!(NOOP_SYS_VARS.windows(2).all(|pair| pair[0] < pair[1]));
        for name in NOOP_SYS_VARS {
            assert!(get_sys_var(name).is_some(), "{name}");
        }
    }

    /// Go `TestValidateWithRelaxedValidation`: normalization survives while
    /// type/closure errors are swallowed and the original text is returned.
    #[test]
    fn relaxed_validation_matches_go() {
        assert_eq!(
            get_sys_var("secure_auth")
                .unwrap()
                .validate_with_relaxed_validation("1", SCOPE_GLOBAL),
            "ON"
        );
        assert_eq!(
            get_sys_var("tidb_analyze_version")
                .unwrap()
                .validate_with_relaxed_validation("1", SCOPE_SESSION),
            "1"
        );
        assert_eq!(
            get_sys_var("default_authentication_plugin")
                .unwrap()
                .validate_with_relaxed_validation("RandomText", SCOPE_GLOBAL),
            "RandomText"
        );
        assert_eq!(
            get_sys_var("init_connect")
                .unwrap()
                .validate_with_relaxed_validation("RandomText - should be valid SQL", SCOPE_GLOBAL),
            "RandomText - should be valid SQL"
        );
    }

    /// Pinned Go `TestEnableAutoAnalyzePriorityQueue`: ON remains accepted,
    /// while OFF reaches the deprecated-variable validation refusal.
    #[test]
    fn auto_analyze_priority_queue_is_always_enabled() {
        let sv = get_sys_var("tidb_enable_auto_analyze_priority_queue").unwrap();
        assert_eq!(sv.validate("ON").unwrap().value, "ON");
        assert_eq!(
            sv.validate("OFF"),
            Err(ValidationError::Refused(
                "tidb_enable_auto_analyze_priority_queue has been deprecated and TiDB will always use priority queue to schedule auto analyze"
                    .to_owned(),
            ))
        );
    }

    /// Pinned Go `TestTimeZone` plus the boundary cases in
    /// `varsutil_test.go`: names are as case-sensitive as the zoneinfo file
    /// system, offsets are bounded, and only `SYSTEM` is case-folded before
    /// storage.
    #[test]
    fn time_zone_uses_go_parser_and_error() {
        let sv = get_sys_var("time_zone").unwrap();
        for value in [
            "America/Edmonton",
            "Europe/Helsinki",
            "America/New_York",
            "+10:00",
            "-6:00",
            "+14:00",
            "-12:59",
            "UTC",
            "+00:00",
        ] {
            assert_eq!(sv.validate(value).unwrap().value, value);
        }
        assert_eq!(sv.validate("system").unwrap().value, "SYSTEM");
        // Go's `time.LoadLocation` opens `/usr/share/zoneinfo/<name>`, so a
        // name's case matters exactly when the file system's does: the Go
        // test leaves this case commented out (issue #8087), and Go on a
        // case-insensitive macOS volume accepts it (gorun).
        let edmonton = sv.validate("America/EDMONTON");
        if std::path::Path::new("/usr/share/zoneinfo/America/EDMONTON").is_file() {
            assert_eq!(edmonton.unwrap().value, "America/EDMONTON");
        } else {
            assert!(matches!(
                edmonton,
                Err(ValidationError::SqlError(error)) if error.code == 1298
            ));
        }
        for invalid in ["+14:01", "-13:00", "6:00"] {
            let Err(ValidationError::SqlError(error)) = sv.validate(invalid) else {
                panic!("{invalid} must be ErrUnknownTimeZone");
            };
            assert_eq!(error.code, 1298, "{invalid}");
            assert_eq!(
                error.message,
                format!("Unknown or incorrect time zone: '{invalid}'")
            );
        }
    }

    /// A ScopeNone entry is read-only, which Go reports rather than storing.
    #[test]
    fn read_only_entries() {
        let version = get_sys_var("version").unwrap();
        assert_eq!(version.scope, SCOPE_NONE);
        assert!(version.is_read_only());
        let autocommit = get_sys_var("autocommit").unwrap();
        assert!(!autocommit.is_read_only());
        assert!(autocommit.has_session_scope() && autocommit.has_global_scope());
    }

    /// The defaults a connecting client reads come from the captured table.
    #[test]
    fn captured_defaults_match_go() {
        assert_eq!(get_sys_var("autocommit").unwrap().value, "ON");
        assert_eq!(
            get_sys_var("character_set_client").unwrap().value,
            "utf8mb4"
        );
        assert_eq!(
            get_sys_var("transaction_isolation").unwrap().value,
            "REPEATABLE-READ"
        );
        assert_eq!(get_sys_var("max_allowed_packet").unwrap().value, "67108864");
        assert!(get_sys_var("version").unwrap().value.starts_with("8.0.11"));
    }
}

/// Go routes `character_set_database` and `collation_database` through
/// `checkCharacterSet` (`varsutil.go:76`) and `checkCollation`
/// (`varsutil.go:57`): canonical-name resolution (the plain `Unknown charset`
/// 1105 for a charset, 1273 for a collation), and the empty charset value is
/// `ErrWrongValueForVar` (1231) naming `NULL`. Captured from the oracle.
#[test]
fn database_charset_and_collation_set_validation_matches_go() {
    let cs = get_sys_var("character_set_database").unwrap();
    assert_eq!(cs.validate("UTF8MB4").unwrap().value, "utf8mb4");
    assert_eq!(
        cs.validate("bogus_charset"),
        Err(ValidationError::Refused(
            "Unknown charset bogus_charset".to_owned()
        ))
    );
    assert!(matches!(
        cs.validate(""),
        Err(ValidationError::SqlError(_))
    ));

    let coll = get_sys_var("collation_database").unwrap();
    assert_eq!(
        coll.validate("UTF8MB4_GENERAL_CI").unwrap().value,
        "utf8mb4_general_ci"
    );
    assert!(matches!(
        coll.validate("bogus_collation"),
        Err(ValidationError::SqlError(_))
    ));
}

/// Go's runtime-filter Validations (`sysvar.go:3726-3751`): the type is a
/// comma-separated IN/MIN_MAX list (case-insensitive tokens, stored as
/// typed) and the mode is exactly OFF or LOCAL; both refusals are the
/// option-list messages reporting as 1105.
#[test]
fn runtime_filter_validations_match_go() {
    let rf_type = get_sys_var("tidb_runtime_filter_type").unwrap();
    assert_eq!(rf_type.validate("IN").unwrap().value, "IN");
    assert_eq!(rf_type.validate("in,min_max").unwrap().value, "in,min_max");
    assert_eq!(
        rf_type.validate("IN, MIN_MAX").unwrap().value,
        "IN, MIN_MAX"
    );
    match rf_type.validate("BOGUS") {
        Err(ValidationError::Refused(message)) => {
            assert!(message.contains("incorrect value: BOGUS"), "{message}");
            assert!(message.contains("only support IN and MIN_MAX"), "{message}");
        }
        other => panic!("expected a refused error, got {other:?}"),
    }

    let rf_mode = get_sys_var("tidb_runtime_filter_mode").unwrap();
    assert_eq!(rf_mode.validate("OFF").unwrap().value, "OFF");
    assert_eq!(rf_mode.validate("LOCAL").unwrap().value, "LOCAL");
    assert!(matches!(
        rf_mode.validate("local"),
        Err(ValidationError::Refused(_))
    ));
}

/// Go's index-join-v2 always-on rule (`sysvar.go:2874`) and the schema
/// cache size parse-and-clamp (`varsutil.go:537`): falsy sets are refused
/// with the always-enabled message, sizes below 64MB clamp up, sizes above
/// i64::MAX clamp down, and unparseable values are 1292.
#[test]
fn index_join_v2_and_schema_cache_size_match_go() {
    let v2 = get_sys_var("tidb_opt_index_join_build_v2").unwrap();
    assert_eq!(v2.validate("ON").unwrap().value, "ON");
    assert_eq!(v2.validate("1").unwrap().value, "ON");
    match v2.validate("OFF") {
        Err(ValidationError::Refused(message)) => {
            assert!(
                message.contains("always enabled and cannot be turned off"),
                "{message}"
            );
        }
        other => panic!("expected a refused error, got {other:?}"),
    }

    let scs = get_sys_var("tidb_schema_cache_size").unwrap();
    assert_eq!(scs.validate("64MB").unwrap().value, "64MB");
    assert_eq!(scs.validate("1MB").unwrap().value, "64MB");
    assert_eq!(scs.validate("134217728").unwrap().value, "134217728");
    assert!(matches!(
        scs.validate("not-a-size"),
        Err(ValidationError::SqlError(_))
    ));
}

/// Go's `checkIsolationLevel` (`varsutil.go:116`): SERIALIZABLE and
/// READ-UNCOMMITTED are refused with `ErrUnsupportedIsolationLevel` (8048)
/// unless the session's `tidb_skip_isolation_level_check` is ON, in which
/// case the set proceeds.
#[test]
fn tx_isolation_one_shot_matches_go() {
    let sv = get_sys_var("tx_isolation_one_shot").unwrap();
    let lookup_on =
        |name: &str| (name == "tidb_skip_isolation_level_check").then(|| "ON".to_owned());
    let lookup_off =
        |name: &str| (name == "tidb_skip_isolation_level_check").then(|| "OFF".to_owned());
    assert_eq!(
        sv.validate_in_scope_with_lookup("READ-COMMITTED", 1, Some(&lookup_on))
            .unwrap()
            .value,
        "READ-COMMITTED"
    );
    match sv.validate_in_scope_with_lookup("SERIALIZABLE", 1, Some(&lookup_off)) {
        Err(ValidationError::SqlError(error)) => assert_eq!(error.code, 8048),
        other => panic!("expected the 8048 refusal, got {other:?}"),
    }
    // Without a lookup the sibling counts as unset: refusal.
    assert!(matches!(
        sv.validate_in_scope_with_lookup("SERIALIZABLE", 1, None),
        Err(ValidationError::SqlError(_))
    ));
}
