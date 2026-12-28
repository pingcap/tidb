//! Booting the convergence node: what is read from the cluster before the
//! first connection, and which reload threads outlive the boot.
//!
//! [`run_cluster_session_node`] is this node's `main`: it connects to PD,
//! reads the catalog, the accounts, the global variables and the statistics
//! out of the cluster, spawns the reloader thread and etcd watch that keep
//! each of them following a Go peer's changes, builds the
//! [`Domain`](tidb_session::domain::cluster_session_node::Domain) every connection
//! is opened from, and serves the MySQL port until shutdown. It mirrors the
//! bootstrap half of Go's `pkg/session/session.go` (`BootstrapSession` and
//! the `domain.Domain` reload loops it starts) rather than the statement
//! lifecycle, which stays in [`super`].
//!

//! Booting the convergence node's network front end over the TiKV cluster's
//! domain ([`tidb_session::domain::cluster_stack`]): the MySQL listener, the
//! status port and the shutdown signal, as Go's `cmd/tidb-server` starts
//! `server.NewServer` over the domain `createStoreDDLOwnerMgrAndDomain` built.

use std::sync::Arc;

use crate::cluster_stack::{cluster_session_stack, ClusterStack};
use tidb_domain_core::node_config::NodeConfig;
use crate::process_shutdown::run_with_process_shutdown;
use tidb_session::domain::real_tikv_node::RunConfiguredNodeError;

use tidb_terror::MysqlError;

/// Starts the convergence node: wide SQL over cluster storage and cluster
/// accounts, served on the MySQL port.
pub fn run_cluster_session_node(config: NodeConfig) -> Result<(), RunConfiguredNodeError> {
    let spill_storage = crate::open_spill_storage(&config)?;
    let memory_arbitrator = crate::MemoryArbitratorAuthority::open(&config)?;
    run_cluster_session_node_with_spill(config, spill_storage, memory_arbitrator.arbitrator())
}

/// Go `realtikvtest.CreateMockStoreAndDomainAndSetup`: the node's store and
/// domain over a running cluster, as `BootstrapSession` leaves them (the DXF
/// loop started), without the MySQL listener, the status port or the GC
/// worker. A test opens its sessions from `stack.factory`.
///
/// # Errors
///
/// The store, the bootstrap or the DXF loop failed to start.
pub fn realtikv_test_stack(
    config: &tidb_domain_core::node_config::NodeConfig,
) -> Result<(ClusterStack, tidb_store_driver::real_tikv_read::ProductionReadProcessAuthority), RunConfiguredNodeError> {
    // Go `config.UpdateGlobal` (`Store = tikv`), as `run_configured_node`
    // installs the node's config before anything reads it.
    crate::install_process_globals(config);
    let spill_storage = crate::open_spill_storage(config)?;
    let global_vars = tidb_domain::global_sysvars::GlobalSysvars::before_domain();
    crate::set_global_vars::set_global_vars(config, &global_vars);
    let (mut stack, authority) = cluster_session_stack(config, global_vars, spill_storage, None)?;
    install_import_node(&stack, &authority, config);
    install_brie_node(&stack, &authority);
    let dist_task_loop = stack
        .factory
        .init_dist_task_loop()
        .map_err(|error| RunConfiguredNodeError::Engine(MysqlError::unknown(error)))?;
    stack.workers.insert(0, Box::new(dist_task_loop));
    Ok((stack, authority))
}

/// Go `importinto`'s `init` registers the IMPORT INTO task type; its tasks
/// import into this node's TiKV store.
fn install_import_node(
    stack: &ClusterStack,
    authority: &tidb_store_driver::real_tikv_read::ProductionReadProcessAuthority,
    config: &NodeConfig,
) {
    tidb_dxf_importinto::register();
    // Go `executor.RunImportQuery`, which the query step's workers call.
    tidb_session::import_query::register_import_query_runner();
    // Go `handle.GetCloudStorageURI` reads the cluster ID from the store.
    tidb_dxf_handle::set_cluster_id(authority.tikv_store().cluster_id());
    tidb_dxf_importinto::set_import_store(Some(Arc::new(crate::import_store::TikvImportStore::new(
        authority.transaction_opener(),
        Arc::clone(&stack.factory),
        Arc::new(config.clone()),
    ))));
}

/// Go `tidbGlue`: a BRIE statement's tasks back up and restore this node's
/// TiKV store, through its domain and sessions.
fn install_brie_node(
    stack: &ClusterStack,
    authority: &tidb_store_driver::real_tikv_read::ProductionReadProcessAuthority,
) {
    tidb_executor::brie::set_brie_node(Some(Arc::new(crate::brie_node::TikvBrieNode::new(
        authority.tikv_store().clone(),
        authority.transaction_opener(),
        Arc::new(tidb_copr::cop_client::CopClient::new(authority.transport_factory())),
        Arc::clone(&stack.factory),
    ))));
}

/// Go `setupAutoIDService`: the AutoID service over the node's store,
/// campaigning for its leader key through the store's (keyspace-prefixed)
/// etcd client with `AdvertiseAddress:StatusPort` as its ID. Go logs and
/// serves without it when the store has no etcd.
fn setup_auto_id_service(
    config: &NodeConfig,
    stack: &ClusterStack,
    authority: &tidb_store_driver::real_tikv_read::ProductionReadProcessAuthority,
) -> Option<Arc<tidb_autoid_service::Service>> {
    let etcd = stack.factory.etcd_client()?;
    let self_addr = join_host_port(&config.advertise_address, config.status_port);
    let keyspace_id = authority
        .tikv_store()
        .store()
        .keyspace()
        .context_keyspace_id()
        .unwrap_or(tikv_client::tikv::NULLSPACE_ID);
    match tidb_autoid_service::Service::new(
        &self_addr,
        etcd as Arc<dyn tidb_owner::OwnerStore>,
        Arc::new(authority.transaction_opener()),
        keyspace_id,
    ) {
        Ok(service) => {
            tidb_logutil::bg_logger().info(
                "register auto service at",
                &[tidb_log::Field::new("addr", tidb_log::Value::Str(self_addr))],
            );
            Some(service)
        }
        // Go master e52b3131151: `logutil.BgLogger().Fatal("initialize auto
        // ID service failed")` unless shutdown canceled the initialization,
        // which this synchronous boot never does.
        Err(error) => tidb_logutil::bg_logger().fatal(
            "initialize auto ID service failed",
            &[tidb_log::Field::new("error", tidb_log::Value::Str(error))],
        ),
    }
}

use tidb_go_net::join_host_port;

pub(crate) fn run_cluster_session_node_with_spill(
    config: NodeConfig,
    spill_storage: Arc<tidb_spill_storage::SpillStorage>,
    memory_arbitrator: Option<Arc<tidb_memory::MemArbitrator>>,
) -> Result<(), RunConfiguredNodeError> {
    // Go `setGlobalVars`, before the store and the domain are created.
    let global_vars = tidb_domain::global_sysvars::GlobalSysvars::before_domain();
    crate::set_global_vars::set_global_vars(&config, &global_vars);
    let (mut stack, authority) =
        cluster_session_stack(&config, global_vars, spill_storage, memory_arbitrator)?;
    // Go `store/driver` -> `gcworker.NewGCWorker` + `Start`: the GC leader
    // lease, safe points, lock resolution and delete ranges on TiKV. It
    // retires with the stack's workers, right after the replica-read checker.
    let gc_worker = tidb_gcworker::node::start_gc_worker(
        &stack.factory,
        authority.tikv_store(),
        Arc::new(authority.transaction_opener()),
    )
    .map_err(|error| {
        RunConfiguredNodeError::Engine(MysqlError::unknown(format!(
            "start gc worker failed: {error}"
        )))
    })?;
    stack.workers.insert(1, Box::new(gc_worker));
    install_import_node(&stack, &authority, &config);
    install_brie_node(&stack, &authority);
    // Go `main`: `if deploymode.IsStarter() { externalWorkloadManager :=
    // initExternalWorkloadManager(ctx, storage); defer close... }`.
    let _external_workload_manager = tidb_config_deploymode::is_starter()
        .then(|| crate::standby_node::init_external_workload_manager(authority.tikv_store().store().keyspace_meta()))
        .flatten()
        .map(crate::standby_node::ExternalWorkloadManagerGuard);
    // Go `BootstrapSession` ends with `dom.InitDistTaskLoop()`; the loop
    // retires before the GC worker, as Go's `Domain.Close` stops it before
    // the store closes.
    let dist_task_loop = stack
        .factory
        .init_dist_task_loop()
        .map_err(|error| RunConfiguredNodeError::Engine(MysqlError::unknown(error)))?;
    stack.workers.insert(1, Box::new(dist_task_loop));
    // Go `TestHandler`'s `gcworker.RunResolveLocks(ctx, h.Store,
    // h.RegionCache.PDClient(), safePoint, "testGCWorker", 3)`.
    let gc_deps = tidb_gcworker::node::gc_worker_deps(
        &stack.factory,
        authority.tikv_store(),
        Arc::new(authority.transaction_opener()),
    );
    let gc_resolve_locks: crate::http_status::GcResolveLocks = Arc::new(move |safe_point| {
        tidb_gcworker::run_resolve_locks(gc_deps.clone(), safe_point, "testGCWorker", 3).map_err(|error| error.to_string())
    });
    // Go `repository.SetupRepository(dom)` in the server's main; the worker
    // retires last of the workers, and `StopRepository` stops it first.
    let workload_repository = tidb_workloadrepo::node::setup_repository(&stack.factory);
    stack.workers.push(Box::new(Arc::clone(&workload_repository)));
    // Go `startStatusServerAndRPCServer`'s `setupAutoIDService`: a TiKV
    // node with a status port serves the AutoID service.
    let auto_id = if config.report_status {
        setup_auto_id_service(&config, &stack, &authority)
    } else {
        None
    };
    run_with_process_shutdown(stack, authority, move |mut stack: ClusterStack| {
        let (outcome, status_server) = crate::session_node::serve(crate::session_node::SessionNode {
            config: &config,
            factory: &stack.factory,
            users: &stack.users,
            store: "tikv",
            schema_version: stack.schema_version,
            skipped_tables: &stack.skipped,
            stats: &stack.factory.stats,
            init_stats_done: stack.init_stats_done.clone(),
            // Go registers the region routes only for a TiKV store, which
            // this node always is.
            regions: stack.factory.region_store.clone(),
            gc_resolve_locks,
            auto_id: auto_id.clone(),
        });
        // Go `Server.closeListener`: `if !deploymode.IsStarter() ||
        // s.StandbyController == nil { s.AutoIDServiceClose() }` -- the
        // standby shutdown closed it already.
        if !tidb_config_deploymode::is_starter()
            || crate::standby_node::server_standby_controller().is_none()
        {
            if let Some(service) = &auto_id {
                service.close();
            }
        }
        workload_repository.stop();
        // The reload threads hold their own transaction openers; joining
        // them here releases those PD handles before the authority's
        // shutdown drain.
        for worker in stack.workers.drain(..) {
            drop(worker);
        }
        // Go `closeDomainAndStorage`'s `dom.Close()`: the DDL stops and its
        // owner lease is revoked now, whoever still holds the domain, and
        // the statistics are flushed while timestamp and identity leases
        // still protect those storage transactions.
        stack.factory.close();
        // The status callback retains the factory, whose final drop joins
        // the remaining internal workers.
        drop(status_server);
        drop(stack.resource_groups.take());
        for lease in stack.leases.drain(..) {
            drop(lease);
        }
        outcome
    })
}
