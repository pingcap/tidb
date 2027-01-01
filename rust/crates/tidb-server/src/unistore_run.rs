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

    // Diagnostic mode opens a store that is already bootstrapped; this one is
    // new in every process.
    if tidb_config_diagnosticmode::enabled() {
        return Err(RunConfiguredNodeError::Engine(MysqlError::unknown(
            "diagnostic mode needs a bootstrapped store, which unistore is not",
        )));
    }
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
        loops,
        workers,
        rpc: _rpc,
        opener,
        // The controller and the registrations live as long as the server.
        resource_groups: _resource_groups,
        leases: _leases,
        ..
    } = stack;
    let server_loops = tidb_session::domain::new_domain::start_server_loops(&factory, config.stats_lease)?;
    // Go `BootstrapSession` ends with `dom.InitDistTaskLoop()`; its loop
    // stops with the domain (Go `Domain.Close`), when this guard drops.
    let _dist_task_loop = factory
        .init_dist_task_loop()
        .map_err(|error| RunConfiguredNodeError::Engine(MysqlError::unknown(error)))?;
    // Go `repository.SetupRepository(dom)` in the server's main.
    let workload_repository = tidb_workloadrepo::setup_repository(&factory);
    // Go `TestHandler`'s `gcworker.RunResolveLocks` over the embedded store.
    let tikv_store = opener.store().clone();
    let (result, _status_server) = crate::session_node::serve(crate::session_node::SessionNode {
        config: &config,
        factory: &factory,
        users: &users,
        store: "unistore",
        schema_version,
        skipped_tables: "",
        stats: &stats,
        init_stats_done: loops.async_stats_loader.initialization(),
        regions: None,
        auto_id: None,
        gc_resolve_locks: Arc::new(move |safe_point| {
            tidb_gcworker::run_resolve_locks(&tidb_gocontext::Context::background(), &tikv_store, safe_point, "testGCWorker", 3)
                .map_err(|error| error.to_string())
        }),
    });
    // Go `StopRepository`, before the domain closes.
    workload_repository.stop();
    drop(server_loops);
    drop(loops);
    drop(workers);
    // Go `closeDomainAndStorage`'s `dom.Close()`.
    factory.close();
    result
}
