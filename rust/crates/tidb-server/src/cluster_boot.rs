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
use crate::keyspace_runtime::KeyspaceRuntime;
use tidb_domain_core::node_config::NodeConfig;
use crate::process_shutdown::run_with_process_shutdown;
use tidb_session::domain::real_tikv_node::RunConfiguredNodeError;

use tidb_terror::MysqlError;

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
    let (mut stack, authority) = cluster_session_stack(config, global_vars, spill_storage, None, None)?;
    install_import_node(&stack, &authority, config);
    install_brie_node(&stack, &authority);
    let dist_task_loop = stack
        .factory
        .init_dist_task_loop()
        .map_err(|error| RunConfiguredNodeError::Engine(MysqlError::unknown(error)))?;
    stack.workers.insert(0, Box::new(dist_task_loop));
    Ok((stack, authority))
}

/// Go `tidbGlue`: a BRIE statement's tasks back up and restore this node's
/// TiKV store, through its domain and sessions.
pub(crate) fn install_brie_node(
    stack: &ClusterStack,
    authority: &tidb_store_driver::real_tikv_read::ProductionReadProcessAuthority,
) {
    tidb_executor::brie::set_brie_node(Some(brie_node(stack, authority)));
}

/// [`install_brie_node`] for one runtime of a multi-keyspace node, until its
/// workers retire.
pub(crate) fn bind_brie_node(
    stack: &mut ClusterStack,
    authority: &tidb_store_driver::real_tikv_read::ProductionReadProcessAuthority,
) -> Result<(), RunConfiguredNodeError> {
    let engine = |error: String| RunConfiguredNodeError::Engine(MysqlError::unknown(error));
    let keyspace = stack
        .factory
        .keyspace_context()
        .ok_or_else(|| engine("BACKUP and RESTORE need the keyspace's name".to_owned()))?
        .name()
        .to_owned();
    let node = brie_node(stack, authority);
    let bound = tidb_executor::brie::keyspace::bind_keyspace_brie(stack.factory.vardef(), &keyspace, node)
        .map_err(engine)?;
    stack.workers.push(Box::new(bound));
    Ok(())
}

/// The BRIE node over the store, domain and sessions of `stack`.
pub(crate) fn brie_node(
    stack: &ClusterStack,
    authority: &tidb_store_driver::real_tikv_read::ProductionReadProcessAuthority,
) -> Arc<dyn tidb_executor::brie::BrieNode> {
    Arc::new(crate::brie_node::TikvBrieNode::new(
        authority.tikv_store().clone(),
        authority.transaction_opener(),
        Arc::new(tidb_copr::cop_client::CopClient::new(authority.transport_factory())),
        Arc::clone(&stack.factory),
    ))
}

/// Go `setupAutoIDService`: the AutoID service over the node's store,
/// campaigning for its leader key through the store's (keyspace-prefixed)
/// etcd client with `AdvertiseAddress:StatusPort` as its ID. Go logs and
/// serves without it when the store has no etcd.
pub(crate) fn setup_auto_id_service(
    config: &NodeConfig,
    stack: &ClusterStack,
    authority: &tidb_store_driver::real_tikv_read::ProductionReadProcessAuthority,
) -> Result<Option<Arc<tidb_autoid_service::Service>>, RunConfiguredNodeError> {
    let Some(etcd) = stack.factory.etcd_client() else { return Ok(None) };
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
            Ok(Some(service))
        }
        // One keyspace's failure does not stop the node that serves others.
        Err(error) if tidb_keyspace::is_multi_keyspace_mode() => Err(RunConfiguredNodeError::Engine(
            MysqlError::unknown(format!("initialize auto ID service failed: {error}")),
        )),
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
    let multi_keyspace = crate::keyspace_registry::MultiKeyspaceDev::for_node(&config)
        .map(|dev| (dev, Arc::clone(&spill_storage), memory_arbitrator.clone()));
    // Before the first runtime opens: each runtime's username policy then
    // prefixes its tenant's accounts (design §6.1).
    tidb_keyspace::set_multi_keyspace_mode(multi_keyspace.is_some());
    // A thread that reads the vardef snapshot must carry its keyspace's
    // (design §6.3); debug builds assert it on a multi-keyspace node.
    tidb_vardef::snapshot::require_entered_scope(multi_keyspace.is_some());
    // On a multi-keyspace node the configured keyspace's open is that
    // tenant's (design §6.1).
    let tenant = multi_keyspace.is_some().then(|| {
        (
            tidb_logutil::enter_tenant(&config.global_config.keyspace_name),
            tidb_goruntime::proc::enter_tenant(tidb_goruntime::tenant::register(
                &config.global_config.keyspace_name,
                None,
            )),
        )
    });
    // One server ID and connection-ID allocator for every runtime of a
    // multi-keyspace node, reserved in SYSTEM first (design §6.6).
    let process_id = multi_keyspace
        .is_some()
        .then(|| crate::keyspace_runtime::ProcessServerId::reserve(&config).map(Arc::new))
        .transpose()?;
    // The configured keyspace reads the process statics (design §6.3).
    let (runtime, authority) =
        KeyspaceRuntime::open(&config, spill_storage, memory_arbitrator, false, process_id.as_deref())?;
    drop(tenant);
    // Go `main`: `if deploymode.IsStarter() { externalWorkloadManager :=
    // initExternalWorkloadManager(ctx, storage); defer close... }`.
    let _external_workload_manager = tidb_config_deploymode::is_starter()
        .then(|| crate::standby_node::init_external_workload_manager(authority.tikv_store().store().keyspace_meta()))
        .flatten()
        .map(crate::standby_node::ExternalWorkloadManagerGuard);
    run_with_process_shutdown(runtime, authority, move |mut runtime: KeyspaceRuntime| {
        let stack = &runtime.stack;
        let auto_id = runtime.auto_id.clone();
        let gc_resolve_locks = runtime.gc_resolve_locks.clone();
        let factory = Arc::clone(&stack.factory);
        let users = Arc::clone(&stack.users);
        // Development multi-keyspace serving: the other allowed keyspaces
        // open on their first connection (`crate::keyspace_registry`).
        let registry = multi_keyspace.map(|(dev, spill_storage, memory_arbitrator)| {
            Arc::new(crate::keyspace_registry::KeyspaceRegistry::new(
                config.clone(),
                (Arc::clone(&factory), Arc::clone(&users)),
                spill_storage,
                memory_arbitrator,
                process_id.clone(),
                dev,
            ))
        });
        let (outcome, _status_server) = crate::session_node::serve(crate::session_node::SessionNode {
            registry: registry.as_ref(),
            config: &config,
            factory: &factory,
            users: &users,
            store: "tikv",
            schema_version: stack.schema_version,
            skipped_tables: &stack.skipped,
            stats: &stack.factory.stats,
            init_stats_done: stack.init_stats_done.clone(),
            regions: stack.factory.region_store.clone(),
            auto_id,
            gc_resolve_locks: gc_resolve_locks.expect("the TiKV runtime supplies its GC worker"),
        });
        drop(factory);
        drop(users);
        if let Some(registry) = &registry {
            registry.close_extra_keyspaces();
        }
        runtime.retire();
        // The status callback retains the factory. Its final drop joins
        // internal workers and flushes statistics while timestamp and
        // identity leases still protect those storage transactions.
        drop(_status_server);
        drop(registry);
        runtime.release();
        // The SYSTEM reservation outlives every runtime's.
        drop(process_id);
        // Go `closeDDLOwnerMgrDomainAndStorage`: a user keyspace's node also
        // closes the SYSTEM store its keyspaces shared.
        if config.global_config.keyspace_name != tidb_keyspace::SYSTEM {
            if let Err(error) = tidb_kv::driver::tikv_store::TikvStore::close_system() {
                tidb_logutil::bg_logger().warn(
                    "close system storage",
                    &[tidb_log::Field::new("error", tidb_log::Value::Str(error))],
                );
            }
        }
        outcome
    })
}
