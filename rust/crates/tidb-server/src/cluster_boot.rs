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
use crate::process_shutdown::run_with_process_shutdown;
use tidb_domain_core::node_config::NodeConfig;
use tidb_session::domain::real_tikv_node::RunConfiguredNodeError;

use crate::sql_node::ConcurrentSqlNode;
use tidb_store_driver_error::sql_query_error::SqlQueryError;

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
) -> Result<
    (
        ClusterStack,
        tidb_store_driver::real_tikv_read::ProductionReadProcessAuthority,
    ),
    RunConfiguredNodeError,
> {
    // Go `config.UpdateGlobal` (`Store = tikv`), as `run_configured_node`
    // installs the node's config before anything reads it.
    crate::install_process_globals(config);
    let spill_storage = crate::open_spill_storage(config)?;
    let global_vars = tidb_domain::global_sysvars::GlobalSysvars::before_domain();
    crate::set_global_vars::set_global_vars(config, &global_vars);
    let (mut stack, authority) = cluster_session_stack(config, global_vars, spill_storage, None)?;
    install_brie_node(&stack, &authority);
    let dist_task_loop = stack
        .factory
        .init_dist_task_loop()
        .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    stack.workers.insert(0, Box::new(dist_task_loop));
    Ok((stack, authority))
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
        Arc::new(tidb_copr::cop_client::CopClient::new(
            authority.transport_factory(),
        )),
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
                &[tidb_log::Field::new(
                    "addr",
                    tidb_log::Value::Str(self_addr),
                )],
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
        RunConfiguredNodeError::Engine(SqlQueryError::unknown(format!(
            "start gc worker failed: {error}"
        )))
    })?;
    stack.workers.insert(1, Box::new(gc_worker));
    // Go `importinto`'s `init` registers the IMPORT INTO task type; its
    // tasks import into this node's TiKV store.
    tidb_dxf_importinto::register();
    // Go `executor.RunImportQuery`, which the query step's workers call.
    tidb_session::import_query::register_import_query_runner();
    // Go `handle.GetCloudStorageURI` reads the cluster ID from the store.
    tidb_dxf_handle::set_cluster_id(authority.tikv_store().cluster_id());
    tidb_dxf_importinto::set_import_store(Some(Arc::new(
        crate::import_store::TikvImportStore::new(
            authority.tikv_store().clone(),
            Arc::clone(&stack.factory),
        ),
    )));
    install_brie_node(&stack, &authority);
    // Go `main`: `if deploymode.IsStarter() { externalWorkloadManager :=
    // initExternalWorkloadManager(ctx, storage); defer close... }`.
    let _external_workload_manager = tidb_config_deploymode::is_starter()
        .then(|| {
            crate::standby_node::init_external_workload_manager(
                authority.tikv_store().store().keyspace_meta(),
            )
        })
        .flatten()
        .map(crate::standby_node::ExternalWorkloadManagerGuard);
    // Go `BootstrapSession` ends with `dom.InitDistTaskLoop()`; the loop
    // retires before the GC worker, as Go's `Domain.Close` stops it before
    // the store closes.
    let dist_task_loop = stack
        .factory
        .init_dist_task_loop()
        .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    stack.workers.insert(1, Box::new(dist_task_loop));
    // Go `TestHandler`'s `gcworker.RunResolveLocks(ctx, h.Store,
    // h.RegionCache.PDClient(), safePoint, "testGCWorker", 3)`.
    let gc_deps = tidb_gcworker::node::gc_worker_deps(
        &stack.factory,
        authority.tikv_store(),
        Arc::new(authority.transaction_opener()),
    );
    let gc_resolve_locks: Option<crate::http_status::GcResolveLocks> =
        Some(Arc::new(move |safe_point| {
            tidb_gcworker::run_resolve_locks(gc_deps.clone(), safe_point, "testGCWorker", 3)
                .map_err(|error| error.to_string())
        }));
    // Go `repository.SetupRepository(dom)` in the server's main; the worker
    // retires last of the workers, and `StopRepository` stops it first.
    let workload_repository = tidb_workloadrepo::node::setup_repository(&stack.factory);
    stack
        .workers
        .push(Box::new(Arc::clone(&workload_repository)));
    // Go `startStatusServerAndRPCServer`'s `setupAutoIDService`: a TiKV
    // node with a status port serves the AutoID service.
    let auto_id = if config.report_status {
        setup_auto_id_service(&config, &stack, &authority)
    } else {
        None
    };
    run_with_process_shutdown(stack, authority, move |mut stack: ClusterStack| {
        let factory = Arc::clone(&stack.factory);
        let users = Arc::clone(&stack.users);
        let settings = crate::node_status::status_settings(&factory);
        let peer = Some(crate::node_status::peer_service(&factory));
        let status_catalog = Arc::clone(&factory);
        let server_info = factory.server_info();
        let ddl_owner = factory.ddl.owner_manager();
        let ddl_history = factory.ddl_job_history_store.get().cloned();
        let transactions = Some(Arc::clone(&factory.transactions));
        let reload_ddl = Arc::clone(&factory.ddl);
        let schema_reload: Option<Arc<dyn Fn() -> Result<(), String> + Send + Sync>> =
            Some(Arc::new(move || reload_ddl.reload_schema()));
        let stats_dump = Some(crate::node_status::stats_dump(&factory));
        let schema_storage = Some(crate::node_status::schema_storage(&factory));
        let ttl_job_trigger = Some(crate::node_status::ttl_job_trigger(&factory));
        let stats_priority_queue = Some(crate::node_status::stats_priority_queue(&factory));
        // Go registers the region routes only for a TiKV store, which this
        // node always is.
        let regions = factory.region_store.clone();
        let mvcc = factory.region_store.clone();
        let cluster_upgrade = crate::node_status::cluster_upgrade(&factory);
        let flash_replica_deprecated = Some(crate::node_status::flash_replica_deprecated(&factory));
        let extract_handle = factory.get_extract_handle();
        let metrics_profile = Some(crate::node_status::metrics_profile_session(&factory));
        crate::node_status::setup_top_profiling(&factory);
        let keyspace_domain = Some(Arc::clone(&factory));
        let node = ConcurrentSqlNode::bind(&config, factory, Arc::clone(&users))
            .map_err(|error| {
                tidb_session::domain::real_tikv_node::emit_connections_startup_failure(&error);
                RunConfiguredNodeError::Node(Box::new(error))
            })?
            .with_auto_id_service(auto_id.clone());
        let local_id = server_info
            .as_ref()
            .map(|syncer| syncer.get_local_server_info().static_info.id.clone())
            .unwrap_or_default();
        let _status_server = start_cluster_status(
            &config,
            node.tracker(),
            Arc::new(move || status_catalog.catalog_snapshot()),
            settings,
            peer,
            server_info,
            ddl_owner,
            ddl_history,
            transactions,
            schema_reload,
            stats_dump,
            schema_storage,
            ttl_job_trigger,
            stats_priority_queue,
            regions,
            mvcc,
            cluster_upgrade,
            flash_replica_deprecated,
            extract_handle,
            metrics_profile,
            gc_resolve_locks,
            keyspace_domain,
            auto_id.clone(),
        )
        .map_err(|error| {
            RunConfiguredNodeError::Engine(SqlQueryError::unknown(error.to_string()))
        })?;
        // Go `Server.Run`: the warning-only advertised status endpoint check,
        // cancelled when the run ends.
        let _endpoint_check = crate::advertised_status::start(&crate::advertised_status::Options {
            status_port: _status_server
                .as_ref()
                .map(|server| server.local_addr().port()),
            advertise_address: &config.advertise_address,
            local_id: &local_id,
            report_status: config.report_status,
            security: &config.cluster_security,
        });
        let address = node.local_addr().map_err(|error| {
            tidb_session::domain::real_tikv_node::emit_connections_startup_failure(&error);
            RunConfiguredNodeError::Node(Box::new(error))
        })?;
        let shutdown = node.shutdown_handle();
        ctrlc::set_handler(move || shutdown.shutdown()).map_err(|error| {
            tidb_session::domain::real_tikv_node::emit_connections_startup_failure(&error);
            RunConfiguredNodeError::Signal(error)
        })?;
        // Not log content (Go's counterpart is the "server is running
        // MySQL protocol" entry logged at bind): rust/scripts wait for
        // this JSON readiness line on stderr and read its fields.
        eprintln!(
            "{{\"event\":\"cluster_session_node_ready\",\"address\":\"{address}\",\"schema_version\":{},\"max_connections\":{},\"account_count\":{},\"skipped_tables\":[{}],\"stats_loaded\":{},\"stats_pseudo\":{}}}",
            stack.schema_version,
            config.max_connections,
            users.len(),
            stack.skipped,
            stack.stats_receipt.loaded,
            stack.stats_receipt.pseudo,
        );
        let outcome = node
            .run()
            .map_err(|error| RunConfiguredNodeError::Node(Box::new(error)));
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
        // owner lease is revoked now, whoever still holds the domain.
        stack.factory.close();
        // The status callback retains the factory. Its final drop joins
        // internal workers and flushes statistics while timestamp and
        // identity leases still protect those storage transactions.
        drop(_status_server);
        stack.stop_resource_groups();
        for lease in stack.leases.drain(..) {
            drop(lease);
        }
        outcome
    })
}
fn start_cluster_status(
    config: &NodeConfig,
    tracker: Arc<crate::sql_node::ConnectionTracker>,
    schema: crate::http_status::SchemaSource,
    settings: crate::http_settings::Settings,
    peer: Option<crate::peer_rpc::PeerService>,
    server_info: Option<Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>>,
    ddl_owner: Option<Arc<dyn tidb_owner::Manager>>,
    ddl_history: Option<Arc<dyn tidb_ddl::ddl_history::DdlJobHistoryStore>>,
    transactions: Option<Arc<dyn tidb_domain_core::cluster_transactions::ClusterTransactions>>,
    schema_reload: Option<Arc<dyn Fn() -> Result<(), String> + Send + Sync>>,
    stats_dump: Option<crate::http_status::StatsDump>,
    schema_storage: Option<crate::http_status::SchemaStorage>,
    ttl_job_trigger: Option<crate::http_status::TtlJobTrigger>,
    stats_priority_queue: Option<crate::http_status::StatsPriorityQueue>,
    regions: Option<Arc<dyn tidb_kv::region_map::RegionStore>>,
    mvcc: Option<Arc<dyn tidb_kv::region_map::RegionStore>>,
    cluster_upgrade: Option<crate::upgrade_handler::ClusterUpgrade>,
    flash_replica_deprecated: Option<crate::tikv_handler::FlashReplicaDeprecated>,
    extract_handle: Option<Arc<tidb_domain::extract::ExtractHandle>>,
    metrics_profile: Option<crate::tikv_handler::MetricsProfileSession>,
    gc_resolve_locks: Option<crate::http_status::GcResolveLocks>,
    keyspace_domain: Option<Arc<tidb_domain_core::domain::Domain>>,
    auto_id: Option<Arc<tidb_autoid_service::Service>>,
) -> std::io::Result<Option<crate::http_status::StatusServer>> {
    // Go Server.Run starts status HTTP beside SQL when ReportStatus is set.
    // Publishing server info alone does not make that endpoint reachable.
    if !config.report_status {
        return Ok(None);
    }
    crate::log_status_listen(&config.status_host, config.status_port);
    match crate::http_status::start_status_listener_with_routes(
        &config.status_host,
        config.status_port,
        tracker,
        tidb_mysql::runtime_versions().server_version,
        tidb_versioninfo::TIDB_GIT_HASH.to_owned(),
        crate::http_status::StatusRoutes {
            schema: Some(schema),
            settings: Some(settings),
            peer,
            security: config.cluster_security.clone(),
            server_info,
            ddl_owner,
            ddl_history,
            transactions,
            schema_reload,
            stats_dump,
            schema_storage,
            ttl_job_trigger,
            stats_priority_queue,
            regions,
            mvcc,
            cluster_upgrade,
            flash_replica_deprecated,
            extract_handle,
            metrics_profile,
            gc_resolve_locks,
            keyspace_domain,
            auto_id,
        },
    ) {
        Ok(server) => {
            crate::http_status::init_mpp_coordinator_server_addr(
                &config.status_host,
                config.status_port,
            );
            Ok(Some(server))
        }
        Err(error) => {
            crate::log_status_listen_failed(&error);
            Err(error)
        }
    }
}

#[cfg(test)]
mod status_tests {
    use super::*;
    use std::io::{Read, Write};
    use std::time::Duration;

    fn test_settings() -> crate::http_settings::Settings {
        crate::http_settings::Settings::new(
            tidb_domain::global_sysvars::GlobalSysvars::new(),
            Arc::new(|_, _| Err("test has no storage".into())),
        )
    }

    #[test]
    fn cluster_status_respects_disabled_flag_and_bind_failure() {
        let mut config = crate::parse_node_config([
            "--store=tikv",
            "--path=127.0.0.1:2379",
            "--status=0",
            "--status-host=127.0.0.1",
            "--report-status=false",
        ])
        .unwrap();
        let tracker = Arc::new(crate::sql_node::ConnectionTracker::default());
        let schema: crate::http_status::SchemaSource = Arc::new(|| {
            tidb_infoschema::SessionExtendedInfoSchema::init_with_db_infos(
                Vec::new(),
                Vec::new(),
                Vec::new(),
                1,
            )
        });
        assert!(start_cluster_status(
            &config,
            Arc::clone(&tracker),
            Arc::clone(&schema),
            test_settings(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None
        )
        .unwrap()
        .is_none());
        let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        config.report_status = true;
        config.status_port = occupied.local_addr().unwrap().port();
        assert!(start_cluster_status(
            &config,
            tracker,
            schema,
            test_settings(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None
        )
        .is_err());
    }

    /// Go `setupAutoIDService`: the AutoID service answers on the status
    /// port beside its HTTP routes, where the AutoID client dials the leader.
    #[test]
    fn cluster_status_serves_the_auto_id_service() {
        struct StatusLeader(String);
        impl tidb_autoid::auto_id_client::AutoIdLeader for StatusLeader {
            fn leader(
                &self,
            ) -> Result<Option<String>, tidb_autoid::service_rpc::AutoIdServiceRpcError>
            {
                Ok(Some(self.0.clone()))
            }
        }
        let config = crate::parse_node_config([
            "--store=tikv",
            "--path=127.0.0.1:2379",
            "--status=0",
            "--status-host=127.0.0.1",
        ])
        .unwrap();
        let tracker = Arc::new(crate::sql_node::ConnectionTracker::default());
        let schema = Arc::new(|| {
            tidb_infoschema::SessionExtendedInfoSchema::init_with_db_infos(
                Vec::new(),
                Vec::new(),
                Vec::new(),
                1,
            )
        });
        let (_pd, opener) = tidb_ddl::embedded_store::in_process_write_stack().unwrap();
        let service = tidb_autoid_service::Service::mock_for_test(Arc::new(opener), u32::MAX);
        let server = start_cluster_status(
            &config,
            tracker,
            schema,
            test_settings(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(service),
        )
        .unwrap()
        .unwrap();
        let client = tidb_autoid::auto_id_client::AutoIdClient::new(
            Arc::new(StatusLeader(server.local_addr().to_string())),
            config.cluster_security.clone(),
        )
        .unwrap();
        let request = |n| tidb_autoid::service_rpc::AutoIdServiceAllocRequest {
            db_id: 2,
            table_id: 104,
            n,
            increment: 1,
            offset: 1,
            unsigned: false,
            keyspace_id: u32::MAX,
        };
        let call = tidb_autoid::AutoIdCall::background();
        use tidb_autoid::service_rpc::AutoIdServiceRpc as _;
        assert_eq!(client.alloc_auto_id(&call, request(1)).unwrap(), (0, 1));
        assert_eq!(client.alloc_auto_id(&call, request(10)).unwrap(), (1, 11));
    }

    #[test]
    fn cluster_status_serves_health_settings_and_metrics() {
        let config = crate::parse_node_config([
            "--store=tikv",
            "--path=127.0.0.1:2379",
            "--status=0",
            "--status-host=127.0.0.1",
        ])
        .unwrap();
        let tracker = Arc::new(crate::sql_node::ConnectionTracker::default());
        let schema = Arc::new(|| {
            tidb_infoschema::SessionExtendedInfoSchema::init_with_db_infos(
                Vec::new(),
                Vec::new(),
                Vec::new(),
                1,
            )
        });
        let server = start_cluster_status(
            &config,
            tracker,
            schema,
            test_settings(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap()
        .expect("cluster startup must bind the advertised status service like Go");
        for path in ["/status", "/metrics", "/settings", "/config", "/schema"] {
            let mut stream = std::net::TcpStream::connect(server.local_addr()).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            write!(
                stream,
                "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
            let mut response = String::new();
            match stream.read_to_string(&mut response) {
                Ok(_) => {}
                Err(error) => panic!("read {path} failed: {error}"),
            }
            assert!(response.starts_with("HTTP/1.1 200"), "{path}: {response}");
            if path == "/metrics" {
                // Go's /metrics exports `tidb_server_panic_total 0` from
                // registration alone; `tidb_server_connections` gains its
                // series only once a connection has existed, exactly as
                // Go's GaugeVec does.
                assert!(response.contains("tidb_monitor_time_jump_back_total"));
            }
        }
    }
}
