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

use tidb_session::domain::real_tikv_node::node_accounts;
use tidb_terror::MysqlError;
use tidb_session::domain::unistore_node::*;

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
        _async_stats_loader: async_stats_loader,
        _stats_maintenance: stats_maintenance,
        rpc: _rpc,
        opener,
        // Go `initResourceGroupsController`: the controller lives as long as
        // the server, stopped by its guard when this function returns.
        _resource_groups,
        mock_tiflash_stores: _,
        set_tiflash_poll: _,
        clean_dead_table_lock: _,
        mock_region_manager: _,
        dist_task_loop: _,
        // Go `PollTiFlashRoutine`: lives as long as the server (last here,
        // so it stops first).
        _tiflash_replica_poll,
    } = stack;
    // Go `Domain.Start` runs `requestUnitsWriterLoop` for every store.
    factory.start_ru_stats_writer(
        Arc::new(opener.clone()),
        crate::cluster_stack::TRANSACTION_RPC_TIMEOUT,
    );
    factory.start_stats_usage_workers(config.stats_lease);
    factory.start_auto_analyze_worker(config.stats_lease);
    factory.start_analyze_jobs_cleanup_worker(config.stats_lease);
    // Go `BootstrapSession`: the expression push-down and optimizer rule
    // blacklists load before telemetry starts.
    tidb_session::domain::cluster_session_node::load_pushdown_blacklists(&factory)
        .map_err(|error| RunConfiguredNodeError::Engine(MysqlError::unknown(error)))?;
    // Go `BootstrapSession`: there is no way to turn telemetry on with the
    // global variable when the configuration disables it.
    if tidb_config::config_tree::config::get_global_config().enable_telemetry {
        factory.telemetry_loop();
    }
    // Go `BootstrapSession`: the plan replayer handle and the dump-file GC
    // loop.
    tidb_session::domain::cluster_session_node::start_plan_replayer_handle(&factory);
    // Go `BootstrapSession`: `doBootstrapSQLFile`.
    tidb_session::domain::cluster_session_node::bootstrap_sql_file(&factory);
    tidb_session::domain::cluster_session_node::setup_extract_handle(&factory);
    // Go `BootstrapSession`: after the statistics loops.
    factory.setup_workload_based_learning_worker();
    // Go `BootstrapSession`: `dom.StartTTLJobManager()` after the stats
    // collector is attached.
    let ttl_job_manager = factory.start_ttl_job_manager();
    // Go master `BootstrapSession`'s `dom.StartMVService()` (outside tests).
    let mv_service = factory
        .start_mv_service()
        .map_err(|error| RunConfiguredNodeError::Engine(MysqlError::unknown(error)))?;
    // Go `BootstrapSession` ends with `dom.InitDistTaskLoop()`; its loop
    // stops with the domain (Go `Domain.Close`), when this guard drops.
    let _dist_task_loop = factory
        .init_dist_task_loop()
        .map_err(|error| RunConfiguredNodeError::Engine(MysqlError::unknown(error)))?;
    // Go `repository.SetupRepository(dom)` in the server's main.
    let workload_repository = tidb_workloadrepo::node::setup_repository(&factory);
    // Go `TestHandler`'s `gcworker.RunResolveLocks` over the embedded store.
    let gc_deps = tidb_gcworker::node::gc_worker_deps(&factory, opener.store(), Arc::new(opener.clone()));
    let (result, _status_server) = crate::session_node::serve(crate::session_node::SessionNode {
        config: &config,
        factory: &factory,
        users: &users,
        store: "unistore",
        schema_version,
        skipped_tables: "",
        stats: &stats,
        init_stats_done: async_stats_loader.initialization(),
        regions: None,
        auto_id: None,
        gc_resolve_locks: Arc::new(move |safe_point| {
            tidb_gcworker::run_resolve_locks(gc_deps.clone(), safe_point, "testGCWorker", 3)
                .map_err(|error| error.to_string())
        }),
    });
    // Go `StopRepository`, before the domain closes.
    workload_repository.stop();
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
    // Go `closeDomainAndStorage`'s `dom.Close()`.
    factory.close();
    result
}
