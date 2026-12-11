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

//! The `--store unistore` run path: the network front end over the embedded
//! store's domain (`tidb_session::domain::unistore_node`), as Go's
//! `cmd/tidb-server` serves a `mockstore.EmbedUnistoreDriver` store.

use std::sync::Arc;

use tidb_session::domain::real_tikv_node::{node_accounts, RunConfiguredNodeError};
use tidb_session::domain::unistore_node::*;
use tidb_store_driver_error::sql_query_error::SqlQueryError;

use crate::sql_node::ConcurrentSqlNode;

/// Go `main.go:498-529`: after the drain, the process exits with
/// `exitCodeForSignal(sig)`. A SIGINT-started shutdown exits 130 HERE,
/// after every teardown above has run; any other outcome flows back to the
/// binary's ordinary exit mapping.
fn finish_with_signal_code(
    result: Result<(), RunConfiguredNodeError>,
    last_signal: &crate::shutdown_signal::LastSignal,
) -> Result<(), RunConfiguredNodeError> {
    let code = crate::shutdown_signal::exit_code_for_recorded(last_signal);
    if result.is_ok() && code != 0 {
        std::process::exit(i32::from(code));
    }
    result
}

/// Runs the wide cluster-session surface over the embedded store.
///
/// Go's `--store unistore` path in full: the store starts empty on every
/// run, so the boot FIRST publishes the `mysql` schema bootstrap --
/// `session.BootstrapSession`'s work -- then loads the catalog it just
/// wrote and serves the same session driver the cluster node serves.
/// There is no etcd and no peer, so the watch legs are simply absent;
/// the reload ticks still run, against this process's own store.
pub fn run_unistore_cluster_session(
    config: tidb_domain_core::node_config::NodeConfig,
    spill_storage: Arc<tidb_spill_storage::SpillStorage>,
    memory_arbitrator: Option<Arc<tidb_memory::MemArbitrator>>,
) -> Result<(), tidb_session::domain::real_tikv_node::RunConfiguredNodeError> {
    use tidb_session::domain::real_tikv_node::RunConfiguredNodeError;

    // Go's unistore client-go observes the single in-process store (id 1);
    // materialize the store-scoped dashboard series for it.
    tidb_metrics::client_go_metrics::init_embedded_store_series(
        tidb_unistore_tikv::region_manager::STORE_ID,
    );
    // Go `setGlobalVars`, before the store and the domain are created.
    let global_vars = tidb_domain::global_sysvars::GlobalSysvars::before_domain();
    crate::set_global_vars::set_global_vars(&config, &global_vars);
    let users = node_accounts(&config, global_vars);
    let stack =
        unistore_cluster_session_stack(&config, &users, Some(spill_storage), memory_arbitrator)?;
    let UnistoreClusterStack {
        factory,
        schema_version,
        stats,
        _reloader: reloader,
        _sysvar_reloader: sysvar_reloader,
        _privilege_reloader: privilege_reloader,
        _stats_reloader: stats_reloader,
        _binding_reloader: binding_reloader,
        _schema_sync_ack: schema_sync_ack,
        _async_stats_loader,
        _stats_maintenance: stats_maintenance,
        rpc: _rpc,
        opener,
        // Go `initResourceGroupsController`: the controller lives as long as
        // the server, stopped by its guard when this function returns.
        _resource_groups,
        mock_tiflash_stores: _,
        set_tiflash_poll: _,
        mock_region_manager: _,
        // Go `PollTiFlashRoutine`: lives as long as the server (last here,
        // so it stops first).
        _tiflash_replica_poll,
    } = stack;
    factory.start_stats_usage_workers(config.stats_lease);
    factory.start_analyze_jobs_cleanup_worker(config.stats_lease);
    // Go `BootstrapSession`: the expression push-down and optimizer rule
    // blacklists load before telemetry starts.
    tidb_session::domain::cluster_session_node::load_pushdown_blacklists(&factory)
        .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    // Go `BootstrapSession`: there is no way to turn telemetry on with the
    // global variable when the configuration disables it.
    if tidb_config::config_tree::config::get_global_config().enable_telemetry {
        factory.telemetry_loop();
    }
    // Go `BootstrapSession`: the plan replayer handle and the dump-file GC
    // loop.
    tidb_session::domain::cluster_session_node::start_plan_replayer_handle(&factory);
    tidb_session::domain::cluster_session_node::setup_extract_handle(&factory);
    // Go `BootstrapSession`: after the statistics loops.
    factory.setup_workload_based_learning_worker();
    // Go `BootstrapSession`: `dom.StartTTLJobManager()` after the stats
    // collector is attached.
    let ttl_job_manager = factory.start_ttl_job_manager();
    // Go master `BootstrapSession`'s `dom.StartMVService()` (outside tests).
    let mv_service = factory
        .start_mv_service()
        .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    // Go `BootstrapSession` ends with `dom.InitDistTaskLoop()`; its loop
    // stops with the domain (Go `Domain.Close`), when this guard drops.
    let _dist_task_loop = factory
        .init_dist_task_loop()
        .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    let stats_receipt = stats.receipt();

    let node = ConcurrentSqlNode::bind(&config, Arc::clone(&factory), Arc::clone(&users))
        .map_err(|error| RunConfiguredNodeError::Node(Box::new(error)))?;
    crate::node_status::setup_top_profiling(&factory);
    // Go starts the status HTTP server beside the SQL listener
    // (`cfg.Status.ReportStatus`, default true); `/status` is the first
    // thing `main_test.go` and every health probe reads. A failed bind ends
    // the boot: Go `Server.Run` returns the `startStatusHTTP` error and
    // `main` exits through `terror.MustNil`.
    let _status_server = if config.report_status {
        let schema_factory = Arc::clone(&factory);
        tidb_session::domain::log_status_listen(&config.status_host, config.status_port);
        match crate::http_status::start_status_listener_with_routes(
            &config.status_host,
            config.status_port,
            node.tracker(),
            tidb_mysql::runtime_versions().server_version,
            tidb_versioninfo::TIDB_GIT_HASH.to_owned(),
            crate::http_status::StatusRoutes {
                keyspace_domain: Some(Arc::clone(&factory)),
                schema: Some(Arc::new(move || schema_factory.catalog_snapshot())),
                settings: Some(crate::node_status::status_settings(&factory)),
                peer: Some(crate::node_status::peer_service(&factory)),
                security: config.cluster_security.clone(),
                server_info: factory.server_info(),
                ddl_owner: factory.ddl.owner_manager(),
                ddl_history: factory.ddl_job_history_store.get().cloned(),
                transactions: Some(Arc::clone(&factory.transactions)),
                stats_dump: Some(crate::node_status::stats_dump(&factory)),
                schema_storage: Some(crate::node_status::schema_storage(&factory)),
                ttl_job_trigger: Some(crate::node_status::ttl_job_trigger(&factory)),
                stats_priority_queue: Some(crate::node_status::stats_priority_queue(&factory)),
                // Go registers the region routes and the AutoID service
                // only for a TiKV store.
                regions: None,
                auto_id: None,
                mvcc: factory.region_store.clone(),
                cluster_upgrade: crate::node_status::cluster_upgrade(&factory),
                flash_replica_deprecated: Some(crate::node_status::flash_replica_deprecated(
                    &factory,
                )),
                extract_handle: factory.get_extract_handle(),
                metrics_profile: Some(crate::node_status::metrics_profile_session(&factory)),
                gc_resolve_locks: Some({
                    // Go `TestHandler`'s `gcworker.RunResolveLocks` over the
                    // embedded store.
                    let gc_deps = tidb_gcworker::node::gc_worker_deps(
                        &factory,
                        opener.store(),
                        Arc::new(opener.clone()),
                    );
                    Arc::new(move |safe_point| {
                        tidb_gcworker::run_resolve_locks(
                            gc_deps.clone(),
                            safe_point,
                            "testGCWorker",
                            3,
                        )
                        .map_err(|error| error.to_string())
                    })
                }),
                schema_reload: {
                    let ddl = Arc::clone(&factory.ddl);
                    Some(Arc::new(move || ddl.reload_schema()))
                },
            },
        ) {
            Ok(server) => {
                crate::http_status::init_mpp_coordinator_server_addr(
                    &config.status_host,
                    config.status_port,
                );
                Some(server)
            }
            Err(error) => {
                tidb_session::domain::log_status_listen_failed(&error);
                return Err(RunConfiguredNodeError::Engine(SqlQueryError::unknown(
                    error.to_string(),
                )));
            }
        }
    } else {
        None
    };
    // Go `Server.Run`: the warning-only advertised status endpoint check,
    // cancelled when the run ends.
    let local_id = factory
        .server_info()
        .map(|syncer| syncer.get_local_server_info().static_info.id.clone())
        .unwrap_or_default();
    let _endpoint_check = crate::advertised_status::start(&crate::advertised_status::Options {
        status_port: _status_server
            .as_ref()
            .map(|server| server.local_addr().port()),
        advertise_address: &config.advertise_address,
        local_id: &local_id,
        report_status: config.report_status,
        security: &config.cluster_security,
    });
    let address = node
        .local_addr()
        .map_err(|error| RunConfiguredNodeError::Node(Box::new(error)))?;
    let shutdown = node.shutdown_handle();
    let last_signal =
        crate::shutdown_signal::install(move || shutdown.shutdown()).map_err(|error| {
            RunConfiguredNodeError::Engine(SqlQueryError::unknown(error.to_string()))
        })?;
    // Not log content (Go's counterpart is the "server is running MySQL
    // protocol" entry logged at bind): rust/scripts wait for this JSON
    // readiness line on stderr and read its fields.
    eprintln!(
        "{{\"event\":\"cluster_session_node_ready\",\"address\":\"{address}\",\"store\":\"unistore\",\"schema_version\":{schema_version},\"max_connections\":{},\"account_count\":{},\"stats_loaded\":{},\"stats_pseudo\":{}}}",
        config.max_connections,
        users.len(),
        stats_receipt.loaded,
        stats_receipt.pseudo,
    );
    let result = node
        .run()
        .map_err(|error| RunConfiguredNodeError::Node(Box::new(error)));
    // Go `Domain.Close` stops the TTL job manager first.
    drop(ttl_job_manager);
    drop(mv_service);
    drop(stats_maintenance);
    drop(reloader);
    drop(sysvar_reloader);
    drop(privilege_reloader);
    drop(stats_reloader);
    drop(binding_reloader);
    drop(schema_sync_ack);
    finish_with_signal_code(result, &last_signal)
}
