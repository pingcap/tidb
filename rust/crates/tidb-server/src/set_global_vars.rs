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

//! The reachable slice of Go `setGlobalVars` (`cmd/tidb-server/main.go`):
//! the startup push of config-derived values into the sysvar registry, which
//! is what makes `@@port`, `@@socket` and `@@tidb_isolation_read_engines`
//! report THIS node's configuration instead of the registry defaults.
//!
//! Go's `variable.SetSysVar` replaces a registry default in place; here the
//! same write lands in [`GlobalSysvars::set_startup`]'s node tier, which
//! every `@@` read without a session copy falls through to.
//!
//! Dispositions of the rest of Go's function, by name:
//! * `hostname` — already written: startup calls `sem::disable()`/`enable()`,
//!   which `SetSysVar` it as Go's do. Not repeated here.
//! * `version` — initialized from the same process-wide package variable Go
//!   updates before this function runs.
//! * `tidb_slow_query_file` — the registry's effective default reads the
//!   same config field (`effective_default`).
//! * Plan-cache sizing (`PreparedPlanCacheMaxMemory`) — no prepared-plan
//!   cache memory bound exists in this port to receive it.

use tidb_domain::global_sysvars::GlobalSysvars;

use tidb_domain_core::node_config::NodeConfig;

/// Applies the ported `setGlobalVars` writes to the node's sysvar registry
/// and the process settings it seeds: what the node's first (configured)
/// keyspace runtime runs.
pub fn set_global_vars(config: &NodeConfig, globals: &GlobalSysvars) {
    seed_registry(config, globals);
    seed_process_settings(config);
}

/// [`set_global_vars`] for another keyspace of a multi-keyspace node: its
/// registry only. The process settings were seeded once, by the configured
/// keyspace's runtime, and may have been changed since by the operator; a
/// later keyspace's open must not put the boot values back (design §6.3).
pub fn set_global_vars_for_keyspace(config: &NodeConfig, globals: &GlobalSysvars) {
    seed_registry(config, globals);
}

/// The `setGlobalVars` writes to a keyspace's sysvar registry.
fn seed_registry(config: &NodeConfig, globals: &GlobalSysvars) {
    globals.set_sys_var("version", tidb_mysql::runtime_versions().server_version);
    let version_comment = &config.global_config.version_comment;
    globals.set_sys_var(
        "version_comment",
        if version_comment.is_empty() {
            format!(
                "TiDB Server (Apache License 2.0) {} Edition, MySQL 8.0 compatible",
                tidb_versioninfo::tidb_edition()
            )
        } else {
            version_comment.clone()
        },
    );
    if !config.global_config.performance.enable_stats_cache_mem_quota {
        tidb_logutil::bg_logger().warn(
            "performance.enable-stats-cache-mem-quota is deprecated and has no effect; the stats cache always uses its memory quota",
            &[],
        );
    }
    // Go's `setInstanceVar` block: the `[instance]` values this instance
    // keeps over the `mysql.global_variables` rows.
    let instance = &config.global_config.instance;
    for (name, value) in [
        (
            tidb_vardef::tidb_vars::TIDB_STMT_SUMMARY_MAX_STMT_COUNT,
            instance.stmt_summary_max_stmt_count.to_string(),
        ),
        (
            tidb_vardef::tidb_vars::TIDB_SERVER_MEMORY_LIMIT,
            instance.server_memory_limit.clone(),
        ),
        (
            tidb_vardef::tidb_vars::TIDB_MEM_ARBITRATOR_MODE,
            instance.mem_arbitrator_mode.clone(),
        ),
        (
            tidb_vardef::tidb_vars::TIDB_MEM_ARBITRATOR_SOFT_LIMIT,
            instance.mem_arbitrator_soft_limit.clone(),
        ),
        (
            tidb_vardef::tidb_vars::TIDB_SERVER_MEMORY_LIMIT_GC_TRIGGER,
            instance.server_memory_limit_gc_trigger.clone(),
        ),
        (
            tidb_vardef::tidb_vars::TIDB_INSTANCE_PLAN_CACHE_MAX_MEM_SIZE,
            instance.instance_plan_cache_max_mem_size.clone(),
        ),
        (
            tidb_vardef::tidb_vars::TIDB_STATS_CACHE_MEM_QUOTA,
            instance.stats_cache_mem_quota.to_string(),
        ),
        (
            tidb_vardef::tidb_vars::TIDB_MEM_QUOTA_BINDING_CACHE,
            instance.mem_quota_binding_cache.to_string(),
        ),
        (
            tidb_vardef::tidb_vars::TIDB_SCHEMA_CACHE_SIZE,
            instance.schema_cache_size.clone(),
        ),
    ] {
        globals.set_instance_var(name, value);
    }
    // Go: `if len(cfg.Instance.TiDBServiceScope) > 0 {
    // vardef.ServiceScope.Store(strings.ToLower(...)) }`, which the
    // variable's `GetGlobal` reads back.
    if !instance.tidb_service_scope.is_empty() {
        let scope = instance.tidb_service_scope.to_lowercase();
        globals.set_sys_var(tidb_vardef::tidb_vars::TIDB_SERVICE_SCOPE, scope);
    }
    let source = &config.global_config;
    let on_off = |enabled: bool| if enabled { "ON" } else { "OFF" }.to_owned();
    // Go `variable.SetSysVar(vardef.TiDBForcePriority,
    // mysql.Priority2Str[mysql.Str2Priority(cfg.Instance.ForcePriority)])`.
    globals.set_sys_var(
        tidb_vardef::tidb_vars::TIDB_FORCE_PRIORITY,
        tidb_mysql::priority_from_str(&instance.force_priority)
            .as_name()
            .to_owned(),
    );
    globals.set_sys_var(
        tidb_vardef::tidb_vars::TIDB_OPT_DISTINCT_AGG_PUSH_DOWN,
        on_off(source.performance.distinct_agg_push_down),
    );
    globals.set_sys_var(
        tidb_vardef::tidb_vars::TIDB_OPT_PROJECTION_PUSH_DOWN,
        on_off(source.performance.projection_push_down),
    );
    // `variable.SetSysVar(vardef.Port, fmt.Sprintf("%d", cfg.Port))`.
    globals.set_sys_var("port", config.port.to_string());
    // `cfg.Socket` arrives with `{Port}` already substituted (the parse did
    // Go's one `strings.Replace`).
    globals.set_sys_var("socket", config.socket.clone());
    globals.set_sys_var("datadir", source.path.clone());
    // `strings.Join(cfg.IsolationRead.Engines, ",")`.
    globals.set_sys_var(
        "tidb_isolation_read_engines",
        config.isolation_read_engines.join(","),
    );
    globals.set_sys_var(
        tidb_vardef::tidb_vars::TIDB_ENFORCE_MPP_EXECUTION,
        on_off(source.performance.enforce_mpp),
    );
    globals.set_sys_var(
        tidb_vardef::tidb_vars::TIDB_CONSTRAINT_CHECK_IN_PLACE_PESSIMISTIC,
        on_off(source.pessimistic_txn.constraint_check_in_place_pessimistic),
    );
    // Go binds `max_connections` to the LIVE instance config, in the sysvar
    // definition itself rather than in `setGlobalVars`:
    //
    //     {Scope: ScopeInstance, Name: MaxConnections,
    //      Value: strconv.FormatUint(
    //          uint64(config.GetGlobalConfig().Instance.MaxConnections), 10),
    //      ... GetGlobal: ... return ...Instance.MaxConnections }
    //
    // so `SELECT @@max_connections` answers the limit the node is actually
    // enforcing. The static catalog here carried the registry default `0`
    // instead, and 0 MEANS UNLIMITED -- so a node booted with
    // `max_connections = 5` refused the sixth connection while telling every
    // client that asked that it had no limit at all. Connection poolers and
    // monitoring read this variable to size themselves.
    globals.set_sys_var("max_connections", config.max_connections.to_string());
}

/// The process settings `setGlobalVars` seeds directly, bypassing the
/// registry: once per node.
fn seed_process_settings(config: &NodeConfig) {
    let source = &config.global_config;
    if source.split_table {
        tidb_ddl::ENABLE_SPLIT_TABLE_REGION.store(1, std::sync::atomic::Ordering::Relaxed);
    }
    // Go `plannercore.AllowCartesianProduct.Store(cfg.Performance.CrossJoin)`.
    tidb_planner::optimizer::ALLOW_CARTESIAN_PRODUCT.store(source.performance.cross_join, std::sync::atomic::Ordering::Relaxed);
    // Go `bindinfo.Lease = parseDuration(cfg.Performance.BindInfoLease)`.
    tidb_bindinfo::binding_operator::set_lease(config.bind_info_lease);
    tidb_stats::RATIO_OF_PSEUDO_ESTIMATE.store(source.performance.pseudo_estimate_ratio);
    // Go `atomic.StoreUint64(&transaction.CommitMaxBackoff,
    // uint64(parseDuration(cfg.TiKVClient.CommitTimeout).Seconds()*1000))`.
    tikv_client::COMMIT_MAX_BACKOFF.store(
        u64::try_from(config.commit_timeout.as_millis()).unwrap_or(u64::MAX),
        std::sync::atomic::Ordering::Relaxed,
    );
    tikv_client::set_region_cache_ttl_secs(i64::from(source.tikv_client.region_cache_ttl));
    tidb_datatype::set_strict_integer_display_width(source.deprecate_integer_display_width);
    tidb_chunk::alloc::init_chunk_alloc_size(source.tidb_max_reuse_chunk, source.tidb_max_reuse_column);
    tidb_vardef::GLOBAL_LOG_MAX_DAYS.store(source.log.file.max_days as i32, std::sync::atomic::Ordering::SeqCst);
    if let Ok(timeout) = source.tikv_client.store_liveness_timeout_duration() {
        tikv_client::set_store_liveness_timeout(timeout);
    }
    let instance = &config.global_config.instance;
    // Go: `vardef.ServiceScope.Store(strings.ToLower(cfg.Instance.TiDBServiceScope))`.
    if !instance.tidb_service_scope.is_empty() {
        tidb_vardef::set_service_scope(instance.tidb_service_scope.to_lowercase());
    }
    // Go `vardef.ForcePriority = int32(priority)`.
    tidb_vardef::FORCE_PRIORITY.store(
        tidb_mysql::priority_from_str(&instance.force_priority).as_enum(),
        std::sync::atomic::Ordering::SeqCst,
    );
    // `vardef.MemoryUsageAlarmRatio.Store(cfg.Instance.MemoryUsageAlarmRatio)`.
    // Keep this after the startup registry writes: publishing a registry
    // value refreshes the typed process globals, while Go's direct atomic
    // store is the final value for this setting during startup.
    tidb_vardef::set_memory_usage_alarm_ratio(
        config.global_config.instance.memory_usage_alarm_ratio,
    );
    // Go `setGlobalVars`: the process switches the instance config seeds.
    {
        use std::sync::atomic::Ordering::SeqCst;
        let instance = &config.global_config.instance;
        tidb_vardef::PROCESS_GENERAL_LOG.store(instance.tidb_general_log, SeqCst);
        tidb_vardef::ENABLE_P_PROF_SQLCPU.store(instance.enable_pprof_sql_cpu, SeqCst);
        tidb_vardef::ENABLE_RC_READ_CHECK_TS.store(instance.tidb_rc_read_check_ts, SeqCst);
        tidb_vardef::DDL_SLOW_OPR_THRESHOLD.store(instance.ddl_slow_opr_threshold, SeqCst);
        tidb_vardef::EXPENSIVE_QUERY_TIME_THRESHOLD.store(instance.expensive_query_time_threshold, SeqCst);
        tidb_vardef::EXPENSIVE_TXN_TIME_THRESHOLD.store(instance.expensive_txn_time_threshold, SeqCst);
    }
    // Go `main`'s `vardef.SetPlanReplayerGCLease(planReplayerGCLease)`.
    tidb_vardef::set_plan_replayer_gc_lease(
        i64::try_from(config.plan_replayer_gc_lease.as_nanos()).unwrap_or(i64::MAX),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_domain_core::node_config::NodeOptions;

    struct RestoreMemoryUsageAlarmRatio(f64);

    impl Drop for RestoreMemoryUsageAlarmRatio {
        fn drop(&mut self) {
            tidb_vardef::set_memory_usage_alarm_ratio(self.0);
        }
    }

    /// Go `setGlobalVars` runs before the domain exists, and its
    /// `variable.SetSysVar` only replaces registry values: no SetGlobal hook
    /// runs until `initDomainSysVars` and `LoadSysVarCacheLoop`'s first
    /// `rebuildSysVarCache`, which hands `tidb_enable_resource_control`'s ON
    /// default to `vardef.EnableResourceControl` (false until then).
    #[test]
    fn set_global_vars_runs_no_set_global_hook_before_the_domain() {
        if crate::isolate_process_globals() {
            return;
        }
        let config = NodeConfig::with_defaults(
            |config| {
                config.store = tidb_config::store::StoreType("unistore".to_owned());
                config.port = 4158;
            },
            NodeOptions::default(),
        )
        .expect("parses");
        let globals = GlobalSysvars::before_domain();
        set_global_vars(&config, &globals);
        assert_eq!(globals.get("port").expect("readable"), "4158");
        assert!(!tidb_vardef::ENABLE_RESOURCE_CONTROL.load(std::sync::atomic::Ordering::SeqCst));
        globals.arm_domain_hooks();
        assert!(tidb_vardef::ENABLE_RESOURCE_CONTROL.load(std::sync::atomic::Ordering::SeqCst));
    }

    /// Go's `setGlobalVars` tail: a configured `tidb_service_scope` lands,
    /// lowercase, in `vardef.ServiceScope`, which `@@global` reads back.
    #[test]
    fn set_global_vars_stores_the_configured_service_scope_lowercase() {
        let config = NodeConfig::with_defaults(
            |config| {
                config.store = tidb_config::store::StoreType("unistore".to_owned());
                config.instance.tidb_service_scope = "BackGround".to_owned();
            },
            NodeOptions::default(),
        )
        .expect("parses");
        let globals = GlobalSysvars::before_domain();
        set_global_vars(&config, &globals);
        assert_eq!(tidb_vardef::service_scope(), "background");
        assert_eq!(globals.get("tidb_service_scope").expect("readable"), "background");
        tidb_vardef::set_service_scope(String::new());
    }

    /// On a multi-keyspace node a later keyspace's open seeds only its own
    /// registry (design §6.3): process settings the operator changed after
    /// boot survive it, while the configured keyspace's `set_global_vars`
    /// is what seeds them.
    #[test]
    fn a_later_keyspace_open_keeps_the_process_settings() {
        use std::sync::atomic::Ordering::SeqCst;
        struct Restore(f64, bool, u32);
        impl Drop for Restore {
            fn drop(&mut self) {
                tidb_vardef::set_memory_usage_alarm_ratio(self.0);
                tidb_vardef::PROCESS_GENERAL_LOG.store(self.1, SeqCst);
                tidb_vardef::DDL_SLOW_OPR_THRESHOLD.store(self.2, SeqCst);
            }
        }
        let _restore = Restore(
            tidb_vardef::memory_usage_alarm_ratio(),
            tidb_vardef::PROCESS_GENERAL_LOG.load(SeqCst),
            tidb_vardef::DDL_SLOW_OPR_THRESHOLD.load(SeqCst),
        );
        let config = NodeConfig::with_defaults(
            |config| {
                config.store = tidb_config::store::StoreType("unistore".to_owned());
                config.port = 4159;
            },
            NodeOptions::default(),
        )
        .expect("parses");
        // The operator changes process settings at runtime.
        tidb_vardef::set_memory_usage_alarm_ratio(0.37);
        tidb_vardef::PROCESS_GENERAL_LOG.store(!config.global_config.instance.tidb_general_log, SeqCst);
        tidb_vardef::DDL_SLOW_OPR_THRESHOLD.store(config.global_config.instance.ddl_slow_opr_threshold + 77, SeqCst);
        let operator = (
            tidb_vardef::memory_usage_alarm_ratio(),
            tidb_vardef::PROCESS_GENERAL_LOG.load(SeqCst),
            tidb_vardef::DDL_SLOW_OPR_THRESHOLD.load(SeqCst),
        );

        // Another keyspace opens: its registry is seeded, the process kept.
        let previous_timeout = tikv_client::COMMIT_MAX_BACKOFF.load(SeqCst);
        tikv_client::COMMIT_MAX_BACKOFF.store(1234, SeqCst);
        let tenant = GlobalSysvars::before_domain().with_keyspace_vardef();
        set_global_vars_for_keyspace(&config, &tenant);
        assert_eq!(tikv_client::COMMIT_MAX_BACKOFF.swap(previous_timeout, SeqCst), 1234);
        assert_eq!(tenant.get("port").expect("readable"), "4159");
        assert_eq!(
            (
                tidb_vardef::memory_usage_alarm_ratio(),
                tidb_vardef::PROCESS_GENERAL_LOG.load(SeqCst),
                tidb_vardef::DDL_SLOW_OPR_THRESHOLD.load(SeqCst),
            ),
            operator
        );

        // The configured keyspace's seeding does set them.
        set_global_vars(&config, &GlobalSysvars::before_domain());
        assert_eq!(tidb_vardef::PROCESS_GENERAL_LOG.load(SeqCst), config.global_config.instance.tidb_general_log);
        assert_eq!(tidb_vardef::DDL_SLOW_OPR_THRESHOLD.load(SeqCst), config.global_config.instance.ddl_slow_opr_threshold);
    }

    /// Go's `setGlobalVars`/`main`: every configured value reaches the
    /// process variable its owner reads.
    #[test]
    fn set_global_vars_stores_the_configured_process_values() {
        use std::sync::atomic::Ordering::Relaxed;
        let configure = |change: fn(&mut tidb_config::config_tree::config::Config)| {
            let config = NodeConfig::with_defaults(
                |config| {
                    config.store = tidb_config::store::StoreType("unistore".to_owned());
                    change(config);
                },
                NodeOptions::default(),
            )
            .expect("parses");
            let globals = GlobalSysvars::before_domain();
            set_global_vars(&config, &globals);
            globals
        };
        let globals = configure(|_| {});
        assert!(globals.get("version_comment").expect("readable").starts_with("TiDB Server"));
        // Go's `performance.pseudo-estimate-ratio` default, not the
        // package's 0.7; `tikv-client.commit-timeout` defaults to 41s.
        assert_eq!(tidb_stats::RATIO_OF_PSEUDO_ESTIMATE.load(), 0.8);
        assert_eq!(tikv_client::COMMIT_MAX_BACKOFF.load(Relaxed), 41_000);
        assert_eq!(tidb_bindinfo::binding_operator::lease(), std::time::Duration::from_secs(3));
        assert!(tidb_datatype::strict_integer_display_width());
        let globals = configure(|config| {
            config.version_comment = "mine".to_owned();
            config.performance.pseudo_estimate_ratio = 0.5;
            config.performance.bind_info_lease = "7s".to_owned();
            config.performance.cross_join = false;
            config.tikv_client.commit_timeout = "9s".to_owned();
            config.deprecate_integer_display_width = false;
        });
        assert_eq!(globals.get("version_comment").expect("readable"), "mine");
        assert_eq!(tidb_stats::RATIO_OF_PSEUDO_ESTIMATE.load(), 0.5);
        assert_eq!(tikv_client::COMMIT_MAX_BACKOFF.load(Relaxed), 9_000);
        assert_eq!(tidb_bindinfo::binding_operator::lease(), std::time::Duration::from_secs(7));
        assert!(!tidb_planner::optimizer::ALLOW_CARTESIAN_PRODUCT.load(Relaxed));
        assert!(!tidb_datatype::strict_integer_display_width());
        configure(|_| {});
    }

    /// `TestSetGlobalVars` (`cmd/tidb-server/main_test.go:97`), transcreated
    /// over the ported slice. Legs kept, in the source's order: the
    /// isolation-read-engines default and its config override, the
    /// mem-quota-query default, the socket value, and the hostname.
    #[test]
    fn set_global_vars_matches_gos_table() {
        if crate::isolate_process_globals() {
            return;
        }
        let _restore_alarm_ratio =
            RestoreMemoryUsageAlarmRatio(tidb_vardef::memory_usage_alarm_ratio());
        // Registry defaults before any startup push (Go's first asserts).
        assert_eq!(
            tidb_variable::sysvar::get_sys_var("tidb_isolation_read_engines")
                .expect("registered")
                .value,
            "tikv,tiflash,tidb"
        );
        assert_eq!(
            tidb_variable::sysvar::get_sys_var("tidb_mem_quota_query")
                .expect("registered")
                .value,
            "1073741824"
        );

        // The config override: engines `tikv,tidb`, an explicit socket, and
        // the port. The projection carries Go's `{Port}` substitution.
        let config = NodeConfig::with_defaults(
            |config| {
                config.store = tidb_config::store::StoreType("unistore".to_owned());
                config.port = 4157;
            },
            NodeOptions::default(),
        )
        .expect("parses");
        assert_eq!(config.socket, "/tmp/tidb-4157.sock");

        let globals = GlobalSysvars::new();
        let mut config = config;
        assert_eq!(config.global_config.instance.memory_usage_alarm_ratio, 0.8);
        config.isolation_read_engines = vec!["tikv".to_owned(), "tidb".to_owned()];
        config.plan_replayer_gc_lease = std::time::Duration::from_secs(90);
        set_global_vars(&config, &globals);
        assert_eq!(tidb_vardef::memory_usage_alarm_ratio(), 0.8);
        assert_eq!(tidb_vardef::get_plan_replayer_gc_lease(), 90_000_000_000);

        assert_eq!(
            globals
                .get("tidb_isolation_read_engines")
                .expect("readable"),
            "tikv,tidb"
        );
        assert_eq!(globals.get("port").expect("readable"), "4157");
        // The SHOW GLOBAL VARIABLES / `@@global.x` read path answers a
        // NONE-scope variable from the same node tier (probe: SHOW GLOBAL
        // VARIABLES LIKE 'socket' reported the stale registry default while
        // `@@socket` reported the configured path).
        let mut vars = tidb_session::SessionVars::default();
        let _ = vars.swap_globals(Some(std::sync::Arc::new(globals.clone())));
        assert_eq!(
            vars.get_global("socket").expect("readable"),
            "/tmp/tidb-4157.sock"
        );
        assert_eq!(vars.get_global("port").expect("readable"), "4157");
        assert_eq!(
            globals.get("socket").expect("readable"),
            "/tmp/tidb-4157.sock"
        );

        // Go's `setInstanceVar` leg: an `[instance]` value replaces the
        // registry value, and the instance keeps it over a persisted row
        // (`IsInitedFromConfig`), while a variable left unset still reads its
        // row.
        let globals = GlobalSysvars::new();
        config.global_config.instance.instance_plan_cache_max_mem_size = "444".to_owned();
        config.global_config.instance.force_priority = "high_priority".to_owned();
        config.global_config.performance.distinct_agg_push_down = true;
        config.global_config.performance.enforce_mpp = true;
        config.global_config.path = "/data/tidb".to_owned();
        set_global_vars(&config, &globals);
        // The rest of Go's `SetSysVar` writes follow their config fields.
        assert_eq!(globals.get("tidb_force_priority").expect("readable"), "HIGH_PRIORITY");
        // Go `vardef.ForcePriority`, which every statement then runs at.
        assert_eq!(
            tidb_vardef::FORCE_PRIORITY.swap(0, std::sync::atomic::Ordering::SeqCst),
            tidb_mysql::Priority::High.as_enum()
        );
        assert_eq!(globals.get("tidb_opt_distinct_agg_push_down").expect("readable"), "ON");
        // Go's config default `ProjectionPushDown: true`.
        assert_eq!(globals.get("tidb_opt_projection_push_down").expect("readable"), "ON");
        assert_eq!(globals.get("tidb_enforce_mpp").expect("readable"), "ON");
        assert_eq!(globals.get("datadir").expect("readable"), "/data/tidb");
        let plan_cache = tidb_vardef::tidb_vars::TIDB_INSTANCE_PLAN_CACHE_MAX_MEM_SIZE;
        let binding_cache = tidb_vardef::tidb_vars::TIDB_MEM_QUOTA_BINDING_CACHE;
        assert_eq!(globals.get(plan_cache).expect("readable"), "444");
        globals.replace_from(&GlobalSysvars::from_cluster_rows([
            (plan_cache.to_owned(), "209715200".to_owned()),
            (binding_cache.to_owned(), "1048576".to_owned()),
        ]));
        assert_eq!(globals.get(plan_cache).expect("readable"), "444");
        assert_eq!(globals.get(binding_cache).expect("readable"), "1048576");

        // Go's hostname leg: `os.Hostname()` when it resolves. `disable()` is
        // the restore path startup takes without SEM, and it `SetSysVar`s it.
        tidb_sem::disable();
        let hostname = tidb_variable::sysvar::effective_default(
            tidb_variable::sysvar::get_sys_var("hostname").expect("hostname is a sysvar"),
        );
        assert_ne!(hostname, "");
    }
}
