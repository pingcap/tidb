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

//! The TiKV cluster's domain: what the node reads from the cluster before the
//! first connection, and which reload threads outlive the boot. This is Go's
//! `createStoreDDLOwnerMgrAndDomain` (`cmd/tidb-server/main.go`) over
//! `session.BootstrapSession` / `domain.NewDomain` + `Domain.Init` / `Start`:
//! the store, the etcd client, the catalog, statistics, privilege, system
//! variable and binding reloaders, the DDL owner, the GC worker, the
//! workload repository and the session factory. The server binds its
//! listeners over the [`ClusterStack`] it returns.

use tidb_session::domain::cluster_session_node::DomainLoginPolicy as _;
use std::sync::Arc;
use std::time::Duration;

use tidb_ddl_systable::MinJobIdRefresher;
use tidb_infoschema_issyncer::real_tikv_catalog::load_catalog_from_cluster_at;
use tidb_store_driver::real_tikv_read::ProductionReadProcessAuthority;

use tidb_domain_core::cluster_account_seam::RealClusterAccountWriter;
use tidb_executor::cluster_analyze_seam::RealClusterAnalyze;
use tidb_domain_core::cluster_session::SkippedTable;
use tidb_session::cluster_sysvar_writer::RealClusterSysvarWriter;
use tidb_domain_core::cluster_sysvar_seam::SysvarPublicationFence;
use tidb_domain_core::node_config::NodeConfig;
use tidb_session::domain::real_tikv_node::{
    node_accounts, spawn_catalog_reloader, spawn_privilege_watch, RunConfiguredNodeError,
};

/// The per-request RPC deadline for the transaction tier's row reads and
/// writes. Deliberately NOT [`tidb_session::domain::cluster_session_node::CONTROL_PLANE_TIMEOUT`]: those five
/// seconds budget metadata round trips that answer in milliseconds, while a
/// data read can legitimately wait behind concurrent coprocessor scans on the
/// same store. Go budgets the same surface with `tikvGRPCTimeout`-scale
/// deadlines (tens of seconds), and a request queued past ITS deadline failed
/// with `timeout_ms: 0` -- the admission-time zero the old constant produced.
pub(crate) const TRANSACTION_RPC_TIMEOUT: Duration = Duration::from_secs(60);
use tidb_store_driver_error::sql_query_error::SqlQueryError;

use tidb_session::domain::cluster_session_node::{RealClusterDdl, RealClusterTransactions, CONTROL_PLANE_TIMEOUT};
use tidb_domain_core::domain::Domain;

/// The coprocessor read deadline is a statement-runtime budget, not the
/// five-second boot/catalog control-plane deadline. TPC-H partial aggregates
/// legitimately spend more than five seconds in TiKV on a cold SF1 cache.
const COPROCESSOR_QUERY_TIMEOUT: Duration = Duration::from_secs(300);

/// The cluster node's domain, built by [`cluster_session_stack`]: the session
/// factory the listeners open sessions from, the store authority the process
/// closes last, and the background workers in the order they are retired.
pub struct ClusterStack {
    /// The session factory (Go `session.CreateSession` over the domain).
    pub factory: Arc<Domain>,
    /// The node's accounts.
    pub users: Arc<tidb_session::domain::configured_user_store::ConfiguredUserStore>,
    /// The schema version the node booted at.
    pub schema_version: i64,
    /// The boot catalog's refusals, rendered for the ready event.
    pub skipped: String,
    /// The statistics the node booted with.
    pub stats_receipt: tidb_stats_handle_syncload::stats_watch::StatsReceipt,
    /// Go `ddl.sessPool`: the DDL's system sessions.
    pub ddl_session_pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
    /// The domain loops, retired in this order after the listeners drain:
    /// each reload thread holds its own PD handle, so each is joined before
    /// the authority's shutdown drain, and a watch is dropped before the
    /// reloader it nudges.
    pub workers: Vec<Box<dyn std::any::Any>>,
    /// The server-id and server-info leases, released after the workers and
    /// the resource-group controller, while nothing still writes under them.
    pub leases: Vec<Box<dyn std::any::Any>>,
    resource_groups: Option<(
        tidb_kv::driver::tikv_store::TikvStore,
        Arc<tikv_client::pd_resource_group::controller::ResourceGroupsController>,
    )>,
}

impl ClusterStack {
    /// An adapter over `stop_resource_groups_controller`: Go `Domain.Close`'s resource-group half: the controller stops before
    /// the authority closes the store it runs on.
    pub fn stop_resource_groups(&mut self) {
        if let Some((store, controller)) = self.resource_groups.take() {
            tidb_session::domain::resource_groups_controller::stop_resource_groups_controller(&store, &controller);
        }
    }
}

/// Go `createStoreDDLOwnerMgrAndDomain`: PD runs the kernel type of this
/// binary, asked before anything is written to its cluster.
fn check_kernel_type(pd_http_client: Option<tikv_client::pd_http::Client>) -> Result<(), RunConfiguredNodeError> {
    let refused = |error: String| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error));
    let Some(client) = pd_http_client else {
        return Ok(());
    };
    let status = tidb_kv::driver::tikv_store::block_on_store_runtime(async move { client.get_status().await })
        .map_err(refused)?
        .map_err(|error| refused(error.to_string()))?;
    let pd = status.map(|status| status.kernel_type).unwrap_or_default();
    if tidb_config_kerneltype::is_match(&pd) {
        return Ok(());
    }
    tidb_log::error(
        "kernel type mismatch",
        &[
            tidb_log::Field::new("pd", tidb_log::Value::Str(pd)),
            tidb_log::Field::new("tidb", tidb_log::Value::Str(tidb_config_kerneltype::name().to_owned())),
        ],
    );
    Err(refused("kernel type mismatch".to_owned()))
}

/// Builds the TiKV cluster node's domain; see the module documentation. The
/// store authority comes back beside the stack: the process shuts it down
/// after every worker and the factory are gone.
pub fn cluster_session_stack(
    config: &NodeConfig,
    global_vars: tidb_domain::global_sysvars::GlobalSysvars,
    spill_storage: Arc<tidb_spill_storage::SpillStorage>,
    memory_arbitrator: Option<Arc<tidb_memory::MemArbitrator>>,
    process_id: Option<&crate::keyspace_runtime::ProcessServerId>,
) -> Result<(ClusterStack, ProductionReadProcessAuthority), RunConfiguredNodeError> {
    // Go `tikv.NewKVStore` in `driver.TiKVDriver.Open`: the node's one
    // client-rust store, which loads the txn safe point before serving.
    // An empty keyspace name selects API V1; a nonempty name resolves PD
    // metadata and selects the API V2 codec.
    let tikv_store = tidb_store::init_storage(
        &config.pd_endpoints,
        &config.cluster_security,
        &config.global_config.keyspace_name,
    )
    .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    check_kernel_type(tikv_store.pd_http_client())?;
    // Go `InfoSyncer`: this runtime's PD managers (design §6.2), which its
    // domains (the bootstrap's and the serving one) and their DDL use. The
    // configured keyspace's is also the process's, which a thread that
    // entered none reads.
    let info_syncer = Arc::new(tidb_domain_infosync::info_syncer::InfoSyncer::new(
        tidb_keyspace::KeyspaceCodec::keyspace_id(&tikv_store),
    ));
    if !global_vars.vardef().is_per_keyspace() {
        tidb_domain_infosync::info_syncer::set_global_info_syncer(Arc::clone(&info_syncer));
    }
    // Go `InfoSyncer.initResourceManagerClient(pdCli)`, which
    // `domain.Init` runs before `BootstrapSession` reaches `bootstrap`: the
    // resource-group jobs -- the bootstrap's own `ALTER RESOURCE GROUP
    // default` among them -- write PD's resource manager through it, in the
    // keyspace of the store's PD client.
    info_syncer.init_resource_manager_client(Some(Arc::new(PdResourceManagerClient {
        pd: tikv_store.store().pd_client(),
        store: tikv_store.clone(),
    })));
    let _info_syncer = tidb_domain_infosync::info_syncer::enter(Arc::clone(&info_syncer));
    // Go `initDomainSysVars` and `LoadSysVarCacheLoop`: the domain owns the
    // sysvar cache from here, and the SetGlobal hooks run.
    global_vars.arm_domain_hooks();
    // Go `domain.NewDomain`'s `etcdClient`: the node's etcd client, which
    // every syncer, notifier, watch and owner below shares; the DDL owner
    // manager's client is a client of its own over its connections.
    let etcd_addrs = tikv_store
        .etcd_addrs()
        .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    let unprefixed_etcd =
        tidb_session::domain::real_tikv_node::connect_etcd_client(config, &etcd_addrs, tikv_store.io_runtime());
    // Go `Domain.Init`: KV, transactions and watches use the opened store's
    // namespace. Keep an unprefixed handle for cluster-wide metadata.
    let etcd = unprefixed_etcd.as_ref().map(|client| {
        let mut client = client.as_ref().clone();
        client.set_etcd_cli_by_namespace(&tidb_keyspace::make_keyspace_etcd_namespace(&tikv_store));
        Arc::new(client)
    });
    // Go `createStoreDDLOwnerMgrAndDomain`'s `ddl.StartOwnerManager`, before
    // `BootstrapSession`: the bootstrap domain's DDL and the serving
    // domain's campaign the DDL owner through this one manager, over its own
    // etcd client; its ID is each domain's DDL and server-info ID.
    let keyspace = tikv_store.get_keyspace().to_owned();
    tidb_ddl::owner_mgr::start_owner_manager(&keyspace, || {
        Ok(new_etcd_cli(unprefixed_etcd.as_deref(), &tikv_store))
    })
    .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    let ddl_owner = tidb_ddl::owner_mgr::get_owner_manager(&keyspace)
        .expect("the DDL owner manager was just started");
    let owner_manager_guard = OwnerManagerGuard(keyspace);
    // The cluster's regions as `SPLIT`, `SHOW TABLE ... REGIONS`,
    // `TABLESAMPLE REGIONS()` and the pre-split after CREATE TABLE reach them.
    let region_store: Arc<dyn tidb_kv::region_map::RegionStore> =
        Arc::new(tidb_kv::tikv_region_store::TikvRegionStore::new(
            tikv_store.clone(),
            config.pd_endpoints.clone(),
        ));
    let authority = ProductionReadProcessAuthority::connect_with_store(
        COPROCESSOR_QUERY_TIMEOUT,
        tikv_store,
        |_| Ok(()),
    )
    .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error.to_string())))?;
    let users = node_accounts(config, global_vars);
    // Go `domain_sysvars.go`: the TSO and follower sysvars tune the store's
    // PD client (`store.GetPDClient().UpdateOption`).
    if let Some(options) = authority.tikv_store().store().pd_client().pd_options() {
        users
            .global_vars()
            .set_pd_region_policy(Arc::new(ProcessPdRegionPolicy(
                options,
                authority.tikv_store().clone(),
            )));
    }
    let process = NodeProcess {
        config,
        authority: &authority,
        etcd: etcd.clone(),
        unprefixed_etcd: unprefixed_etcd.clone(),
        region_store: Arc::clone(&region_store),
        users: Arc::clone(&users),
        ddl_id: ddl_owner.id().to_owned(),
        spill_storage,
        memory_arbitrator,
        process_id,
        info_syncer,
    };
    // Go `bootstrapSessionImpl`: the DDL tables, then the bootstrap or the
    // upgrade in a bootstrap domain that is closed again, then the persisted
    // global variables.
    bootstrap_session(&process)?;
    // Go `bootstrapSessionImpl`'s serving domain: `createSessions` creates it
    // and `dom.Start(ddl.Normal)` starts it, whatever mode the bootstrap
    // domain ran in.
    let ClusterDomain {
        factory,
        schema_version,
        stats,
        server_info,
        server_id,
        mut server_info_runner,
        server_id_keeper,
        schema_sync_ack,
        resource_groups_controller,
        ddl_session_pool,
        sysvar_publication_fence,
        reloader,
        replica_read_checker,
        log_backup_advancer,
        replica_poll,
        global_config_keeper,
    } = new_cluster_domain(&process, tidb_ddl::StartMode::Normal)?;
    // The cluster-session path owns one process-wide sysvar reloader below,
    // started once the domain's sessions exist; its first rebuild runs before
    // it returns, so the persisted image is in force before bind.
    // Go `LoadPrivilegeLoop`, on the domain's sessions, before
    // `LoadSysVarCacheLoop` (`bootstrapSessionImpl`). The reloader must drop
    // before the authority's shutdown drain, like the catalog reloader.
    let privilege_reloader =
        tidb_session::domain::real_tikv_node::load_privilege_loop(config, &users, &factory)?;
    // Go `LoadSysVarCacheLoop`, started once the domain's sessions exist:
    // each rebuild reads `mysql.global_variables` through them.
    let sysvar_reloader = tidb_domain_core::cluster_sysvar_seam::SysvarReloader::spawn(
        users.global_vars(),
        factory.advanced_sys_session_pool(),
        tidb_session::domain::real_tikv_node::sysvar_reload_interval(config.schema_lease),
        sysvar_publication_fence.clone(),
    )
    .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error.to_string())))?;
    let sysvar_watcher =
        tidb_session::domain::real_tikv_node::spawn_sysvar_watch(etcd.as_deref(), Some(&sysvar_reloader));
    // The reloader's tick is what makes a peer's `GRANT` reach this node at
    // all, and this watch is what makes it arrive in a round trip instead of
    // an interval.
    let privilege_watcher =
        spawn_privilege_watch(etcd.as_deref(), privilege_reloader.as_ref(), server_id);
    // Go `InitBindingHandle`, after the sysvar cache (it sizes the binding
    // cache from `tidb_mem_quota_binding_cache`).
    let binding_reloader = tidb_session::domain::cluster_session_node::init_binding_handle(
        &factory,
        match etcd.clone() {
            Some(client) => Arc::new(tidb_owner::OwnerManager::new(
                tidb_owner::Context::background(),
                client as Arc<dyn tidb_owner::OwnerStore>,
                "bindinfo",
                server_info.get_local_server_info().static_info.id.clone(),
                "/tidb/bindinfo/owner",
            )),
            None => Arc::new(tidb_owner::MockManager::new(
                tidb_owner::Context::background(),
                server_info.get_local_server_info().static_info.id.clone(),
                Some(&format!(
                    "embedded-authority-{}",
                    authority.transaction_opener().authority_id()
                )),
                "/tidb/bindinfo/owner",
            )),
        },
    )
    .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    {
        let config = tidb_config::config_tree::config::get_global_config();
        if config.disaggregated_tiflash && !config.use_auto_scaler {
            // Weak: the loop must not hold the store past its close.
            let pd = Arc::downgrade(&authority.tikv_store().store().pd_client());
            factory
                .watch_tiflash_compute_node_change(
                    etcd.as_deref(),
                    Arc::new(move || {
                        if let Some(pd) = pd.upgrade() {
                            tikv_client::PdClient::invalidate_tiflash_compute_stores(&*pd);
                        }
                    }),
                )
                .map_err(engine_error)?;
        }
    }
    // Go `BootstrapSession`: extension bootstrap follows InitBindingHandle.
    tidb_session::extensionimpl::bootstrap::bootstrap(
        Arc::new(tidb_sqlexec::BackgroundContext),
        &factory,
    )
    .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    // Go `UpdateTableStatsLoop`, after the binding handle: the cache refresh
    // runs on the domain's sessions.
    let (stats_reloader, async_stats_loader) =
        tidb_session::domain::real_tikv_node::spawn_node_stats(
        Arc::clone(&stats),
        Arc::clone(&factory.catalog),
        config.stats_lease,
        factory.advanced_sys_session_pool(),
        factory.load_workers(),
    )
    .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error.to_string())))?;
    factory.attach_login_storage(&users);
    if let Some(runner) = &mut server_info_runner {
        let processes = factory.processes();
        let globals = users.global_vars();
        let opener = authority.transaction_opener();
        let info_cache = InfoCacheMinTs(Arc::clone(&factory.catalog));
        runner
            .start_min_start_ts_reporter(move || {
                // This keyspace's transactions only (design §6.5).
                let keyspace_id = opener.keyspace_id();
                let active = tidb_kv::ACTIVE_START_TS.snapshot_for(keyspace_id);
                let pl = tidb_sessmgr::processinfo::SessionManager::show_process_list(&processes);
                let internal = processes.internal_session_start_ts(|id| tidb_stats_handle_util::GLOBAL_AUTO_ANALYZE_PROCESS_LIST.contains(id));
                // Go `ReportMinStartTS`: `store.CurrentVersion(kv.GlobalTxnScope)`.
                let version = opener.store().get_timestamp_async().wait()?;
                let max_wait = globals
                    .get("tidb_gc_max_wait_time")
                    .map_err(|error| format!("{error:?}"))?
                    .parse::<u64>()
                    .map_err(|error| error.to_string())?;
                Ok(tidb_domain_infosync::min_start_ts::min_start_ts(
                    &pl,
                    &internal,
                    active,
                    version,
                    max_wait,
                    &info_cache,
                    &tidb_kv::GLOBAL_INNER_TXN_START_TS.of(keyspace_id),
                ))
            })
            .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    }

    factory.start_stats_owner(config.stats_lease).map_err(|error| {
        RunConfiguredNodeError::Engine(SqlQueryError::unknown(format!("campaign stats owner failed: {error}")))
    })?;
    factory.start_stats_usage_workers(config.stats_lease);
    let stats_maintenance = tidb_domain_core::domain::stats_maintenance::StatsMaintenanceWorker::start(
        &factory,
        config.stats_lease,
        config.schema_lease,
        async_stats_loader.initialization(),
    )
    .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    factory.start_auto_analyze_worker(config.stats_lease);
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
    // loop start before the historical stats worker.
    tidb_session::domain::cluster_session_node::start_plan_replayer_handle(&factory);
    tidb_session::domain::cluster_session_node::setup_extract_handle(&factory);
    // Go `initResourceGroupsController`'s runaway manager, whose loops
    // `Domain.Start` runs.
    tidb_session::domain::resource_groups_controller::start_runaway_manager(
        &factory,
        authority.tikv_store(),
        &resource_groups_controller,
    );
    // Go `BootstrapSession`: after the statistics loops.
    factory.setup_workload_based_learning_worker();
    factory.load_signing_cert_loop(
        &config.global_config.security.session_token_signing_cert,
        &config.global_config.security.session_token_signing_key,
    );
    // Go `Domain.Start` runs `requestUnitsWriterLoop` beside the other domain
    // loops (`pkg/domain/domain.go:830`) through the opened store's PD client.
    factory.install_bdr_role_store(
        Arc::new(authority.transaction_opener()),
        TRANSACTION_RPC_TIMEOUT,
        Arc::clone(&ddl_session_pool) as _,
    );
    factory.start_ru_stats_writer(
        authority.tikv_store().clone(),
        Arc::new(authority.transaction_opener()),
        TRANSACTION_RPC_TIMEOUT,
    );
    // Go `Domain.etcdClient`, which `SetupRepository` reads.
    if let Some(client) = &etcd {
        factory.install_etcd_client(Arc::clone(client));
    }
    // Go `BootstrapSession`'s `dom.StartTTLJobManager()`, over the domain's
    // etcd client; Go `Domain.Close` stops it first, so its guard is the
    // first worker retired.
    // Go `Domain.Start`: load SYSTEM only after normal user-keyspace startup;
    // the serving domain starts in normal mode.
    if tidb_config_kerneltype::is_next_gen() && factory.store_keyspace()!=tidb_keyspace::SYSTEM {
        factory.load_sys_ks_info_schema().map_err(|error|RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    }
    let ttl_job_manager = factory.start_ttl_job_manager();
    // Go master `BootstrapSession`'s `dom.StartMVService()` (outside tests).
    let mv_service = factory
        .start_mv_service()
        .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    let skipped = render_skipped(factory.boot_skipped_tables());
    let stats_receipt = stats.receipt();
    // The controller stops in the closure, before the authority closes the
    // store it runs on.
    let tikv_store_for_shutdown = authority.tikv_store().clone();

    Ok((ClusterStack {
        factory,
        users,
        schema_version,
        skipped,
        stats_receipt,
        ddl_session_pool: Arc::clone(&ddl_session_pool) as _,
        workers: vec![
            Box::new(ttl_job_manager),
            Box::new(mv_service),
            replica_read_checker,
            log_backup_advancer,
            Box::new(stats_maintenance),
            replica_poll,
            global_config_keeper,
            reloader,
            Box::new(privilege_watcher),
            Box::new(privilege_reloader),
            Box::new(sysvar_watcher),
            Box::new(sysvar_reloader),
            Box::new(stats_reloader),
            Box::new(binding_reloader),
            Box::new(async_stats_loader),
        ],
        // Dropped last: once the registration is gone nobody waits on this
        // node, so the acknowledger has nothing left to say.
        leases: vec![
            // Go `closeDomainAndStorage`'s `ddl.CloseOwnerManager`, right
            // after `dom.Close`.
            Box::new(owner_manager_guard),
            server_id_keeper,
            Box::new(server_info_runner),
            schema_sync_ack,
        ],
        resource_groups: Some((tikv_store_for_shutdown, resource_groups_controller)),
    }, authority))
}

/// What the node's two domains share, opened once by [`cluster_session_stack`]:
/// Go's process-wide store, etcd clients, DDL owner manager and global
/// variable cache, which both `runInBootstrapSession`'s domain and the
/// serving domain reach.
struct NodeProcess<'a> {
    config: &'a NodeConfig,
    authority: &'a ProductionReadProcessAuthority,
    /// The keyspace-namespaced etcd client.
    etcd: Option<Arc<tidb_pd_client::EtcdClient>>,
    /// The same connection without the keyspace namespace.
    unprefixed_etcd: Option<Arc<tidb_pd_client::EtcdClient>>,
    region_store: Arc<dyn tidb_kv::region_map::RegionStore>,
    users: Arc<tidb_session::domain::configured_user_store::ConfiguredUserStore>,
    /// Go `ddl.GetID()`: the DDL owner manager's ID, which each domain's
    /// DDL and server info take.
    ddl_id: String,
    spill_storage: Arc<tidb_spill_storage::SpillStorage>,
    memory_arbitrator: Option<Arc<tidb_memory::MemArbitrator>>,
    /// A multi-keyspace process's server ID and connection-ID allocator.
    process_id: Option<&'a crate::keyspace_runtime::ProcessServerId>,
    /// The runtime's PD managers, which each domain installs.
    info_syncer: Arc<tidb_domain_infosync::info_syncer::InfoSyncer>,
}

/// Go `domain.Domain` after `NewDomain`, `Init` and `Start(startMode)`, as
/// [`new_cluster_domain`] builds it: the session factory and the loops that
/// run beside it. The opaque fields are workers and leases, retired by
/// [`ClusterDomain::close`] or by the node's shutdown.
struct ClusterDomain {
    factory: Arc<Domain>,
    /// The schema version the domain loaded at.
    schema_version: i64,
    stats: Arc<tidb_stats_handle_syncload::stats_watch::SharedStats>,
    server_info: Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>,
    server_id: Arc<dyn Fn() -> u64 + Send + Sync>,
    server_info_runner: Option<tidb_domain_serverinfo::serverinfo_syncer::SyncerRunner>,
    server_id_keeper: Box<dyn std::any::Any>,
    schema_sync_ack: Box<dyn std::any::Any>,
    resource_groups_controller: Arc<tikv_client::pd_resource_group::controller::ResourceGroupsController>,
    ddl_session_pool: Arc<tidb_session::ddl_session_pool::NodeDdlSessionPool>,
    sysvar_publication_fence: SysvarPublicationFence,
    reloader: Box<dyn std::any::Any>,
    replica_read_checker: Box<dyn std::any::Any>,
    log_backup_advancer: Box<dyn std::any::Any>,
    replica_poll: Box<dyn std::any::Any>,
    global_config_keeper: Box<dyn std::any::Any>,
}

impl ClusterDomain {
    /// Go `Domain.Close` for `runInBootstrapSession`'s domain, in the
    /// serving node's shutdown order (`cluster_boot.rs`): the loops, the
    /// domain (its DDL breaks its owner campaign loop; the process's owner
    /// manager keeps its session), the resource-group controller, then the
    /// server-ID, server-info and schema-version leases.
    fn close(self, store: &tidb_kv::driver::tikv_store::TikvStore) {
        let Self {
            factory,
            server_info_runner,
            server_id_keeper,
            schema_sync_ack,
            resource_groups_controller,
            reloader,
            replica_read_checker,
            log_backup_advancer,
            replica_poll,
            global_config_keeper,
            ..
        } = self;
        drop(replica_read_checker);
        drop(log_backup_advancer);
        drop(replica_poll);
        drop(global_config_keeper);
        drop(reloader);
        factory.close();
        drop(factory);
        tidb_session::domain::resource_groups_controller::stop_resource_groups_controller(
            store,
            &resource_groups_controller,
        );
        drop(server_id_keeper);
        drop(server_info_runner);
        drop(schema_sync_ack);
    }
}

fn engine_error(error: impl std::fmt::Display) -> RunConfiguredNodeError {
    RunConfiguredNodeError::Engine(SqlQueryError::unknown(error.to_string()))
}

/// Go `EnableSplitTableRegion` (config `split-table`): the bootstrap's tables
/// get their own regions once their meta is committed.
fn split_bootstrap_tables(process: &NodeProcess<'_>, splits: &tidb_ddl::pre_split::BootstrapSplits) {
    if tidb_ddl::ENABLE_SPLIT_TABLE_REGION.load(std::sync::atomic::Ordering::Relaxed) != 0 {
        tidb_ddl::pre_split::split_bootstrap_tables(process.region_store.as_ref(), splits);
    }
}

/// Go `bootstrapSessionImpl` up to the serving domain: `bootstrapSchemas`
/// (next-gen) and `InitDDLTables`; `runInBootstrapSession` when the store's
/// bootstrap version is behind, else `InitMDLVariable`; then
/// `initGlobalVarFromSystemDB`.
fn bootstrap_session(process: &NodeProcess<'_>) -> Result<(), RunConfiguredNodeError> {
    let opener = process.authority.transaction_opener();
    // Load before any bootstrap, upgrade, normal, or diagnostic domain can
    // start.
    tidb_session::bootstrap::init_legacy_ecdsa_session_token(
        &tidb_session::bootstrap::TxnUpgradeStore::new(&opener, COPROCESSOR_QUERY_TIMEOUT),
        false,
    )
    .map_err(engine_error)?;
    let splits = tidb_session::bootstrap_publish::init_system_tables(&opener, COPROCESSOR_QUERY_TIMEOUT)
        .map_err(engine_error)?;
    split_bootstrap_tables(process, &splits);
    // Go `getStoreBootstrapVersionWithCache`.
    let upgrade_store =
        tidb_session::bootstrap::TxnUpgradeStore::new(&opener, COPROCESSOR_QUERY_TIMEOUT);
    let ver = tidb_session::upgrade_run::must_get_store_bootstrap_version(&upgrade_store)
        .map_err(engine_error)?;
    if ver < tidb_session::upgrade_def::CURRENT_BOOTSTRAP_VERSION {
        run_in_bootstrap_session(process, ver)?;
        // Another node may have completed fresh bootstrap while this node
        // waited.
        tidb_session::bootstrap::init_legacy_ecdsa_session_token(&upgrade_store, false)
            .map_err(engine_error)?;
    } else {
        tidb_logutil::bg_logger().info(
            "cluster already bootstrapped",
            &[tidb_log::Field::new("version", tidb_log::Value::I64(ver))],
        );
    }
    // The temporary upgrade domain can enable persisted MDL during the legacy
    // migration. Reload it after that domain closes and before the final
    // domain starts (Go 35599163cae).
    tidb_session::domain::real_tikv_node::init_mdl_variable(&opener, CONTROL_PLANE_TIMEOUT)?;
    tidb_session::domain::real_tikv_node::init_global_var_from_system_db(&opener)?;
    // Initialize persisted collation and time zone before starter SQL starts a full domain.
    if tidb_config_deploymode::is_starter() {
        tidb_session::starter_bootstrap_file::upgrade_starter_bootstrap(&ServerStarterStore {
            process,
            upgrade_store: tidb_session::bootstrap::TxnUpgradeStore::new(&opener, CONTROL_PLANE_TIMEOUT),
        })
        .map_err(engine_error)?;
    }
    Ok(())
}

/// Go `upgradeStarterBootstrap`'s store: the node's TiKV store, its PD and
/// PD HTTP clients, the etcd owner lock, and a normal-mode domain.
struct ServerStarterStore<'a, 'p> {
    process: &'a NodeProcess<'p>,
    upgrade_store: tidb_session::bootstrap::TxnUpgradeStore<'a, tikv_client::PdRpcClient>,
}

impl tidb_session::starter_bootstrap_file::StarterBootstrapStore for ServerStarterStore<'_, '_> {
    fn upgrade_store(&self) -> &dyn tidb_session::bootstrap::UpgradeStore {
        &self.upgrade_store
    }

    fn codec_keyspace_meta(&self) -> Option<tidb_session::starter_bootstrap_file::KeyspaceMetaView> {
        self.process.authority.tikv_store().store().keyspace_meta().map(keyspace_meta_view)
    }

    fn load_keyspace(
        &self,
        name: &str,
    ) -> Result<
        Option<tidb_session::starter_bootstrap_file::KeyspaceMetaView>,
        tidb_session::starter_bootstrap_file::PdKeyspaceLoadError,
    > {
        let store = self.process.authority.tikv_store();
        let pd = store.store().pd_client();
        store
            .block_on(async move { tikv_client::PdClient::load_keyspace(pd.as_ref(), name).await })
            .map(|meta| Some(keyspace_meta_view(&meta)))
            .map_err(|error| tidb_session::starter_bootstrap_file::PdKeyspaceLoadError::Load(error.to_string()))
    }

    fn set_keyspace_config(
        &self,
        keyspace_name: &str,
        params: &tikv_client::pd_http::UpdateKeyspaceConfigParams,
    ) -> Result<(), String> {
        let store = self.process.authority.tikv_store();
        let Some(client) = store.pd_http_client() else {
            // Go `errs.ErrClientGetLeader.FastGenByArgs("pd http cli is nil")`.
            return Err("[PD:client:ErrClientGetLeader]get leader failed, pd http cli is nil".to_owned());
        };
        let client = tidb_domain_infosync::pd_http::info_syncer_pd_http_client(&client);
        store
            .block_on(async move { client.update_keyspace_config(keyspace_name, params).await })
            .map(|_| ())
            .map_err(|error| error.to_string())
    }

    fn acquire_lock(&self) -> Result<Box<dyn FnOnce() + Send>, String> {
        tidb_session::bootstrap::acquire_lock(
            self.process.etcd.clone().map(|client| client as Arc<dyn tidb_owner::OwnerStore>),
        )
    }

    fn with_domain_session(
        &self,
        f: &mut dyn FnMut(&mut dyn tidb_session::bootstrap::UpgradeSession) -> Result<(), String>,
    ) -> Result<(), String> {
        let domain = new_cluster_domain(self.process, tidb_ddl::StartMode::Normal).map_err(|error| error.to_string())?;
        let state_syncer = domain
            .factory
            .ddl
            .state_syncer()
            .expect("a started DDL has its state syncer");
        let result = tidb_session::domain::cluster_session_node::with_starter_session(
            &domain.factory,
            &self.upgrade_store,
            state_syncer.as_ref(),
            f,
        );
        domain.close(self.process.authority.tikv_store());
        result
    }
}

/// Go `keyspacepb.KeyspaceMeta`'s name and config.
fn keyspace_meta_view(
    meta: &tikv_client::proto::keyspacepb::KeyspaceMeta,
) -> tidb_session::starter_bootstrap_file::KeyspaceMetaView {
    tidb_session::starter_bootstrap_file::KeyspaceMetaView {
        name: meta.name.clone(),
        config: meta.config.clone().into_iter().collect(),
    }
}

/// Go `runInBootstrapSession`: a bootstrap domain started in the store's
/// start mode runs the bootstrap or the upgrade and `finishBootstrap`, and
/// is closed before the serving domain is created. An upgrade holds the
/// owner lock until the bootstrap domain is closed.
fn run_in_bootstrap_session(process: &NodeProcess<'_>, ver: i64) -> Result<(), RunConfiguredNodeError> {
    let mut start_mode = tidb_session::upgrade_run::get_start_mode(ver);
    let start_time = std::time::Instant::now();
    let opener = process.authority.transaction_opener();
    let mut release_lock = None;
    if start_mode == tidb_ddl::StartMode::Upgrade {
        // TODO at this time domain must not be created, else it will register server
        // info, and cause deadlock, we need to make sure this in a clear way
        tidb_logutil::bg_logger().info("[upgrade] get owner lock to upgrade", &[]);
        release_lock = Some(
            tidb_session::bootstrap::acquire_lock(
                process.etcd.clone().map(|client| client as Arc<dyn tidb_owner::OwnerStore>),
            )
            .map_err(|error| engine_error(format!("[upgrade] get owner lock failed: {error}")))?,
        );
        let curr_ver = tidb_session::upgrade_run::must_get_store_bootstrap_version(
            &tidb_session::bootstrap::TxnUpgradeStore::new(&opener, COPROCESSOR_QUERY_TIMEOUT),
        )
        .map_err(engine_error)?;
        if curr_ver >= tidb_session::upgrade_def::CURRENT_BOOTSTRAP_VERSION {
            // It is already bootstrapped/upgraded by another TiDB instance.
            tidb_logutil::bg_logger().info(
                "[upgrade] already upgraded by other nodes, switch to normal mode",
                &[],
            );
            start_mode = tidb_ddl::StartMode::Normal;
        } else {
            // Go `initBootstrapDependentTables` (531e40cd259), under the
            // upgrade lock so only one TiDB creates the tables.
            let global_batches = tidb_session::mysql_bootstrap::init_bootstrap_dependent_tables(
                &opener,
                COPROCESSOR_QUERY_TIMEOUT,
                curr_ver,
            )
            .map_err(engine_error)?;
            split_bootstrap_tables(
                process,
                &tidb_ddl::pre_split::BootstrapSplits {
                    global_batches,
                    table_ids: Vec::new(),
                },
            );
        }
    }
    // The scheduler can run as soon as the domain starts. Initialize runtime
    // MDL first and remember whether the upgrade needs the legacy migration.
    let mdl_migration = tidb_session::upgrade_run::init_mdl_for_bootstrap(
        &tidb_session::bootstrap::TxnUpgradeStore::new(&opener, CONTROL_PLANE_TIMEOUT),
        start_mode,
    )
    .map_err(|error| {
        engine_error(format!(
            "init metadata lock before starting domain failed, startMode {}: {error}",
            start_mode.as_str()
        ))
    })?;
    let domain = new_cluster_domain(process, start_mode)?;
    let result = run_bootstrap_mode(process, &domain, start_mode, mdl_migration);
    domain.close(process.authority.tikv_store());
    if let Some(release) = release_lock {
        release();
    }
    tidb_logutil::bg_logger().info(
        "bootstrap cluster finished",
        &[
            tidb_log::Field::new("bootMode", tidb_log::Value::Str(start_mode.as_str().into())),
            tidb_log::Field::new(
                "cost",
                tidb_log::Value::Duration(
                    i64::try_from(start_time.elapsed().as_nanos()).unwrap_or(i64::MAX),
                ),
            ),
        ],
    );
    result
}

/// `runInBootstrapSession`'s work on the started bootstrap domain.
fn run_bootstrap_mode(
    process: &NodeProcess<'_>,
    domain: &ClusterDomain,
    start_mode: tidb_ddl::StartMode,
    mdl_migration: tidb_session::upgrade_run::LegacyMdlMigration,
) -> Result<(), RunConfiguredNodeError> {
    let opener = process.authority.transaction_opener();
    let upgrade_store = tidb_session::bootstrap::TxnUpgradeStore::new(&opener, CONTROL_PLANE_TIMEOUT);
    match start_mode {
        tidb_ddl::StartMode::Bootstrap => bootstrap(process, domain, &upgrade_store)?,
        tidb_ddl::StartMode::Upgrade => {
            // below sleep is used to mitigate https://github.com/pingcap/tidb/issues/57003,
            // to let the older owner have time to notice that it's already retired.
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(
                tidb_owner::WAIT_TIME_ON_FORCE_OWNER_MILLIS
                    .load(std::sync::atomic::Ordering::Acquire)
                    .max(0) as u64,
            ));
            upgrade(domain, &upgrade_store, mdl_migration)?;
        }
        tidb_ddl::StartMode::Normal | tidb_ddl::StartMode::Br => {}
    }
    tidb_session::upgrade_run::finish_bootstrap(&upgrade_store).map_err(engine_error)
}

/// Go `checkBootstrapped(s)` on a new internal session of the bootstrap
/// domain.
fn check_bootstrapped(
    domain: &ClusterDomain,
    store: &dyn tidb_session::bootstrap::UpgradeStore,
) -> Result<bool, RunConfiguredNodeError> {
    // Go `domain.GetDomain(s).DDL().StateSyncer()`.
    let state_syncer = domain
        .factory
        .ddl
        .state_syncer()
        .expect("a started DDL has its state syncer");
    tidb_session::domain::cluster_session_node::check_bootstrapped(&domain.factory, store, state_syncer.as_ref())
        .map_err(engine_error)
}

/// Go `upgrade(s)` on a new internal session of the bootstrap domain.
fn upgrade(
    domain: &ClusterDomain,
    store: &dyn tidb_session::bootstrap::UpgradeStore,
    mdl_migration: tidb_session::upgrade_run::LegacyMdlMigration,
) -> Result<(), RunConfiguredNodeError> {
    // Go `domain.GetDomain(s).DDL().StateSyncer()`.
    let state_syncer = domain
        .factory
        .ddl
        .state_syncer()
        .expect("a started DDL has its state syncer");
    tidb_session::domain::cluster_session_node::run_upgrade(&domain.factory, store, state_syncer.as_ref(), mdl_migration)
        .map_err(engine_error)
}

/// Go `bootstrap(s)`: only the DDL owner bootstraps; every other node polls
/// `checkBootstrapped` every 200ms until the owner is done, then upgrades
/// ("for rolling upgrade, we can't do upgrade only in the owner").
fn bootstrap(
    process: &NodeProcess<'_>,
    domain: &ClusterDomain,
    upgrade_store: &dyn tidb_session::bootstrap::UpgradeStore,
) -> Result<(), RunConfiguredNodeError> {
    let start_time = std::time::Instant::now();
    let opener = process.authority.transaction_opener();
    let owner = domain.factory.ddl.owner_manager();
    let boot_logger =
        tidb_logutil::sample_logger_factory(std::time::Duration::from_secs(30), 1, Vec::new())();
    loop {
        let b = check_bootstrapped(domain, upgrade_store)?;
        // For rolling upgrade, we can't do upgrade only in the owner.
        if b {
            // Bootstrap initialization has already persisted and enabled MDL
            // before the domain started, so no legacy MDL migration is needed.
            upgrade(domain, upgrade_store, tidb_session::upgrade_run::LegacyMdlMigration::Skip)?;
            tidb_logutil::bg_logger().info(
                "upgrade successful in bootstrap",
                &[tidb_log::Field::new(
                    "take time",
                    tidb_log::Value::Duration(
                        i64::try_from(start_time.elapsed().as_nanos()).unwrap_or(i64::MAX),
                    ),
                )],
            );
            return Ok(());
        }
        // To reduce conflict when multiple TiDB-server start at the same time.
        // Actually only one server need to do the bootstrap. So we chose DDL owner to do this.
        if owner.as_ref().is_some_and(|owner| owner.is_owner()) {
            if let Err(error) = tidb_session::bootstrap::init_legacy_ecdsa_session_token(
                &tidb_session::bootstrap::TxnUpgradeStore::new(&opener, COPROCESSOR_QUERY_TIMEOUT),
                true,
            ) {
                tidb_logutil::bg_logger().fatal(
                    "disable legacy ECDSA session tokens during bootstrap failed",
                    &[tidb_log::Field::new("error", tidb_log::Value::Str(error))],
                );
            }
            let published = tidb_session::bootstrap_publish::publish_bootstrap_on(
                &domain.factory,
                &opener,
                COPROCESSOR_QUERY_TIMEOUT,
            )
            .map_err(engine_error)?;
            tidb_session::bootstrap_publish::notify_committed_bootstrap(
                published.schema_version,
                None,
            )
            .map_err(engine_error)?;
            // Go `bootstrap(s)`: `doDMLWorks(s)` after `doDDLWorks(s)`.
            let state_syncer = domain
                .factory
                .ddl
                .state_syncer()
                .expect("a started DDL has its state syncer");
            tidb_session::domain::cluster_session_node::do_dml_works(
                &domain.factory,
                upgrade_store,
                state_syncer.as_ref(),
            )
            .map_err(engine_error)?;
            split_bootstrap_tables(process, &published.splits);
            tidb_session::bootstrap_publish::log_bootstrap_successful(start_time);
            return Ok(());
        }
        boot_logger.info("bootstrap not done yet, waiting for owner to finish", &[]);
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(200));
    }
}

/// Go `NewDomain`, `Domain.Init` and `Domain.Start(startMode)` over the
/// node's store: the catalog and its reloader, the server info and server
/// ID, the schema-version syncer, the DDL started in `start_mode` (its owner
/// is the process's DDL owner manager), the infosync managers and the
/// session factory with its services. [`run_in_bootstrap_session`] builds
/// one to bootstrap or upgrade the store and closes it; the serving domain is
/// the second, started in normal mode.
/// The identity of the keyspace `config` names, over its opened store.
fn runtime_keyspace_context(
    config: &NodeConfig,
    store: &dyn tidb_keyspace::KeyspaceCodec,
) -> tidb_keyspace::KeyspaceContext {
    let id = (!store.is_api_v1()).then(|| store.keyspace_id());
    tidb_keyspace::KeyspaceContext::new(config.global_config.keyspace_name.clone(), id)
}

fn new_cluster_domain(
    process: &NodeProcess<'_>,
    start_mode: tidb_ddl::StartMode,
) -> Result<ClusterDomain, RunConfiguredNodeError> {
    let NodeProcess {
        config,
        authority,
        etcd,
        unprefixed_etcd,
        region_store,
        users,
        ddl_id,
        spill_storage,
        memory_arbitrator,
        process_id,
        info_syncer,
    } = process;
    let (startup, startup_lease_grant_ts) =
        load_catalog_from_cluster_at(&authority.transaction_opener(), COPROCESSOR_QUERY_TIMEOUT)
            .map_err(engine_error)?;
    let schema_version = startup.schema_meta_version();
    let auto_id_etcd = etcd.clone().ok_or_else(|| {
        RunConfiguredNodeError::Engine(SqlQueryError::unknown(
            "cluster AutoID discovery requires its configured etcd client",
        ))
    })?;
    let auto_id_service = Arc::new(
        tidb_autoid::auto_id_client::AutoIdClient::for_keyspace(
            Arc::new(tidb_autoid::auto_id_client::EtcdAutoIdLeader(auto_id_etcd)),
            config.cluster_security.clone(),
            authority
                .tikv_store()
                .store()
                .keyspace()
                .context_keyspace_id()
                .unwrap_or(tikv_client::tikv::NULLSPACE_ID),
        )
        .map_err(|e| RunConfiguredNodeError::Engine(SqlQueryError::unknown(e.to_string())))?,
    );
    // One registry for the whole domain, so every connection inserting into
    // a table allocates from the one range this node reserved -- Go's
    // per-`tidb-server` allocator, not a per-session one. The statistics
    // writers allocate their `mysql.*` rows from it too.
    let node_auto_ids: Arc<dyn tidb_table::table_from_meta::TableAutoIds> = Arc::new(
        tidb_domain_core::cluster_auto_id_seam::ClusterTableAutoIds::new(
            authority.transaction_opener(),
            TRANSACTION_RPC_TIMEOUT,
        )
        .with_service(auto_id_service.clone()),
    );
    let (catalog, reloader, schema_validator) = spawn_catalog_reloader(
        startup,
        startup_lease_grant_ts,
        authority.transaction_opener(),
        config.schema_lease,
        Arc::clone(&node_auto_ids),
    )
    .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error.to_string())))?;
    // The schema validator keeps as many deltas as its keyspace's
    // `tidb_max_delta_schema_count` says (multi-keyspace design §6.3).
    schema_validator.set_vardef(users.global_vars().vardef());
    // Statistics always resolve targets from this published catalog, so the
    // reload loop follows DDL-added tables and changed column types instead of
    // freezing the boot image.
    let stats = tidb_session::domain::real_tikv_node::new_node_stats()
        .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error.to_string())))?;
    // The sysvar half of the same division: a Go peer's `SET GLOBAL` is
    // durable in `mysql.global_variables` the instant it commits, and this
    // reloader is what makes THIS node notice it -- one tick, or one round
    // trip if the etcd watch fires first. The fallback is capped at Go's
    // 30-second `LoadSysVarCacheLoop` interval even with a longer lease.
    let sysvar_publication_fence = SysvarPublicationFence::default();
    // The node's coprocessor: base-table scans now carry their predicate,
    // their row cap and their column list to the region, and only the
    // surviving rows come back. The session's own staged writes are merged on
    // top of them client-side, which is Go's `UnionScan` over a distsql
    // reader.
    //
    // TiFlash discovery and range lookup retain the node's existing PD and
    // canonical region-cache capabilities (Go MPPClient.ConstructMPPTasks).
    let mpp_client: Arc<dyn tidb_kv::MppClient> = {
        let catalog = Arc::clone(&catalog);
        Arc::new(build_mpp_client(
            &authority,
            move || catalog.get_latest().schema_meta_version(),
        ))
    };
    // This node's identity in the cluster: `/tidb/server/info/<uuid>` under
    // a lease, plus the `/topology/tidb/<host:port>` pair, refreshed for as
    // long as the process lives -- Go's `Domain.Init` starting the
    // server-info syncer beside its reloaders. A node with no reachable
    // etcd still HAS the record; it just publishes nowhere, and
    // `information_schema.TIDB_SERVERS_INFO` then reports this node alone,
    // which is Go's `etcdCli == nil` answer.
    let server_etcd = etcd.clone().map(|client| {
        Arc::new(tidb_ddl::etcd_ops::EtcdClientOps::new(client))
            as Arc<dyn tidb_domain_serverinfo::serverinfo_syncer::EtcdOps>
    });
    // A failed cluster connection is not a standalone deployment.
    if config.global_config.enable_global_kill && server_etcd.is_none() {
        return Err(RunConfiguredNodeError::Engine(SqlQueryError::unknown(
            "cluster server identity requires its configured etcd client",
        )));
    }
    // A multi-keyspace runtime reserves the process's server ID in its
    // keyspace instead of proposing one (design §6.6).
    let process_identity = process_id.and_then(|process| process.authority.clone());
    let server_identity = config.global_config.enable_global_kill.then(|| match (&process_identity, &server_etcd) {
        (Some(process), Some(etcd)) => {
            tidb_domain::server_id::ServerIdAuthority::new_tenant_reservation(Arc::clone(etcd), Arc::clone(process))
        }
        _ => tidb_domain::server_id::ServerIdAuthority::new(
            server_etcd.clone(),
            config.global_config.enable_32bits_connection_id,
        ),
    });
    // Go `Domain.ServerID`: the acquired global server ID, 0 without one.
    let server_id: Arc<dyn Fn() -> u64 + Send + Sync> = match &server_identity {
        Some(identity) => {
            let identity = Arc::clone(identity);
            Arc::new(move || identity.id())
        }
        None => Arc::new(|| 0),
    };
    let mut info = tidb_session::domain::serverinfo_etcd::get_server_info(config);
    // Go `GlobalInfoSyncerInit(ctx, do.ddl.GetID(), ...)`: the server info's
    // ID is the DDL's, which is the owner manager's.
    ddl_id.clone_into(&mut info.static_info.id);
    if let Some(identity) = &server_identity {
        let identity = Arc::clone(identity);
        info.static_info.server_id_getter = Some(Arc::new(move || identity.id()));
    }
    let server_info = Arc::new(
        tidb_domain_serverinfo::serverinfo_syncer::Syncer::new_with_status_endpoint_claim(
            info,
            server_etcd,
            config.report_status,
        ).with_min_start_ts_etcd(if authority.tikv_store().store().is_keyspace_using_keyspace_level_gc() {
            etcd.clone().map(|client| Arc::new(tidb_ddl::etcd_ops::EtcdClientOps::new(client)) as _)
        } else {
            unprefixed_etcd.clone().map(|client| Arc::new(tidb_ddl::etcd_ops::EtcdClientOps::new(client)) as _)
        }),
    );
    // Only once the reservation holds does the server info publish the ID:
    // a collision fails the open before anything is published.
    let reserved_keeper = match (&process_identity, &server_identity) {
        (Some(_), Some(identity)) => Some(
            tidb_domain::server_id::ServerIdKeeper::start_reserved(
                Arc::clone(identity),
                Arc::clone(&server_info),
                Default::default(),
            )
            .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?,
        ),
        _ => None,
    };
    // Go `GlobalInfoSyncerInit`: the process's global info syncer. On a
    // multi-keyspace node that is the configured keyspace's; another
    // keyspace's runtime must not replace it (design §6.2), as with the
    // process's PD info syncer above.
    if !users.global_vars().vardef().is_per_keyspace() {
        tidb_domain_serverinfo::serverinfo_syncer::set_global_syncer(Some(Arc::clone(&server_info)));
    }
    // Go `InfoSyncer.serverInfoSyncer`: every runtime's own, so a statement
    // or DDL job step of this keyspace checks this keyspace's TiDB members
    // (`infosync::get_all_server_info`), whichever keyspace is the process's.
    info_syncer.init_server_info_syncer(Some(Arc::clone(&server_info)));
    let server_info_runner = match tidb_domain_serverinfo::serverinfo_syncer::SyncerRunner::start(
        Arc::clone(&server_info),
        tidb_domain_serverinfo::serverinfo_syncer::SyncIntervals::default(),
    ) {
        Ok(runner) => Some(runner),
        Err(error) => {
            // Go GlobalInfoSyncerInit fails startup if initial leased
            // publication fails; serving invisibly also hides GC protection.
            return Err(RunConfiguredNodeError::Engine(SqlQueryError::unknown(
                error,
            )));
        }
    };
    let server_id_keeper = match reserved_keeper {
        Some(keeper) => Some(keeper),
        None => server_identity
        .as_ref()
        .map(|identity| {
            tidb_domain::server_id::ServerIdKeeper::start(
                Arc::clone(identity),
                Arc::clone(&server_info),
                Default::default(),
            )
        })
        .transpose()
        .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?,
    };
    // Go `initResourceGroupsController`, after the server ID is fetched.
    let resource_groups_controller = tidb_session::domain::resource_groups_controller::init_resource_groups_controller(
        authority.tikv_store(),
        server_identity.as_ref().map_or(0, |identity| identity.id()),
    )?;
    let discovery = Some(tidb_domain::cluster_discovery::PdClusterDiscovery::new(
        authority.tikv_store().clone(),
        &config.cluster_security,
        COPROCESSOR_QUERY_TIMEOUT,
    ))
    .map(|discovery| {
        discovery.map(|discovery| {
            Arc::new(discovery) as Arc<dyn tidb_domain::cluster_topology::ClusterDiscovery>
        })
    })
    .transpose()
    .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    let cluster_topology = Arc::new(tidb_domain::cluster_topology::ClusterTopology::new(
        Arc::clone(&server_info),
        discovery,
    ));
    let replica_read_checker = tidb_session::domain::cluster_topology::ReplicaReadChecker::start(
        Arc::clone(&cluster_topology),
        users.global_vars(),
    )
    .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error.to_string())))?;
    // Go `Domain.Start`: the log backup advancer, outside BR mode.
    let log_backup_advancer = if start_mode == tidb_ddl::StartMode::Br {
        None
    } else {
        crate::log_backup::init_log_backup(authority.tikv_store(), etcd.clone(), &config.cluster_security)
            .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?
    };
    let stats_owner: Arc<dyn tidb_owner::Manager> = match etcd.clone() {
        Some(client) => Arc::new(tidb_owner::OwnerManager::new(
            tidb_owner::Context::background(),
            client as Arc<dyn tidb_owner::OwnerStore>,
            tidb_session::domain::cluster_session_node::STATS_OWNER_PROMPT,
            server_info.get_local_server_info().static_info.id,
            tidb_session::domain::cluster_session_node::STATS_OWNER_KEY,
        )),
        None => Arc::new(tidb_owner::MockManager::new(
            tidb_owner::Context::background(),
            server_info.get_local_server_info().static_info.id,
            // Match the store-scoped mock DDL owner and Go store.UUID().
            Some(&format!(
                "embedded-authority-{}",
                authority.transaction_opener().authority_id()
            )),
            tidb_session::domain::cluster_session_node::STATS_OWNER_KEY,
        )),
    };
    // Go `NewDomain` / `mdlCheckLoop`: the schema-version syncer -- etcd's
    // when the node has etcd, else Go's `NewMemSyncer` -- and the MDL check
    // that acknowledges a job once no transaction here holds its tables at
    // an older version. The owner's `WaitVersionSynced` waits on it.
    let schema_pins = Arc::new(tidb_ddl::schema_sync::SchemaPinRegistry::default());
    let min_job_id_refresher = Arc::new(MinJobIdRefresher::new());
    // Go `Syncer.sysSessionPool`: the MDL check reads `mysql.tidb_mdl_info`
    // on the node's system sessions. Go creates the syncer in `NewDomain`
    // and starts `mdlCheckLoop` in `Domain.Start`, once those sessions
    // exist: the loop starts below, after the pool is bound.
    let ddl_session_pool = Arc::new(tidb_session::ddl_session_pool::NodeDdlSessionPool::default());
    let schema_sync_ack = tidb_ddl::schema_sync::SchemaSyncAck::initialize(
        etcd.clone(),
        server_info.get_local_server_info().static_info.id,
        Arc::clone(&server_info),
    )
    .map_err(|error| {
        RunConfiguredNodeError::Engine(SqlQueryError::unknown(format!(
            "initialize schema-version syncer failed: {error}"
        )))
    })?;
    let start_mdl_check_loop = {
        let (catalog, pins, refresher, validator) = (
            Arc::clone(&catalog),
            Arc::clone(&schema_pins),
            Arc::clone(&min_job_id_refresher),
            Arc::clone(&schema_validator),
        );
        let (waker, stats) = (reloader.waker(), reloader.stats_source());
        let sessions = Arc::clone(&ddl_session_pool);
        move |ack: tidb_ddl::schema_sync::SchemaSyncAck| {
            ack.start(
                catalog,
                sessions as _,
                pins,
                refresher,
                validator,
                waker,
                stats,
                tidb_ddl::schema_sync::MDL_CHECK_LOOK_DURATION,
            )
            .map_err(|error| {
                RunConfiguredNodeError::Engine(SqlQueryError::unknown(format!(
                    "start the MDL check loop failed: {error}"
                )))
            })
        }
    };
    let schema_version_syncer = Some(schema_sync_ack.syncer());
    // DDL job submission (`lock_keys` on `mNextGlobalID`, `INSERT INTO
    // mysql.tidb_ddl_job`), state transitions, and index backfill run real
    // TiKV transactions that Go executes under `context.Background()` with
    // client-go backoff (20s-40s). Using the 5s `CONTROL_PLANE_TIMEOUT` here
    // aborts user DDLs during brief TiKV restarts or lock contention.
    let cluster_ddl = Arc::new(
        RealClusterDdl::new_with_min_job_id_refresher(
            authority.transaction_opener(),
            Arc::clone(&catalog),
            TRANSACTION_RPC_TIMEOUT,
            etcd.clone(),
            Arc::clone(&server_info),
            schema_version_syncer,
            Arc::clone(&schema_validator),
            config.run_ddl,
            min_job_id_refresher,
            Arc::clone(&ddl_session_pool) as _,
            Arc::clone(&node_auto_ids),
            start_mode,
        )
        .map_err(|error| {
            RunConfiguredNodeError::Engine(SqlQueryError::unknown(format!(
                "campaign DDL owner failed: {error}"
            )))
        })?
        .with_auto_ids(auto_id_service.clone())
        .with_region_store(Arc::clone(region_store)),
    );
    // Go `GlobalInfoSyncerInit(..., store.GetPDHTTPClient(), ...)`: the
    // info syncer's managers share the store's PD HTTP client.
    let pd_http_client = authority.tikv_store().pd_http_client();
    // Go `InfoSyncer` init's `affinity.InitManager(is.pdHTTPCli)`: the DDL
    // job workers create and delete PD affinity groups through it.
    info_syncer.init_affinity_manager(pd_http_client.as_ref().map(|client| {
        Arc::new(tidb_domain_infosync::pd_affinity_client::PdHttpAffinityClient::new(
            client,
        )) as Arc<dyn tidb_domain_affinity::PdAffinityClient>
    }));
    // Go `InfoSyncer.initLabelRuleManager`: PD's region-label rules, which
    // the DDL job workers write and `information_schema.attributes` reads.
    info_syncer.init_label_rule_manager(pd_http_client.as_ref().map(|client| {
        Arc::new(tidb_domain_infosync::label_delivery::PdLabelManager::new(client))
            as Arc<dyn tidb_domain_infosync::label_manager::LabelRuleManager>
    }));
    // Go `GlobalInfoSyncerInit`'s `pdHTTPCli`.
    info_syncer.init_pd_http_cli(tidb_domain_infosync::pd_http::pd_http_cli_of(pd_http_client.as_ref()));
    // Go `InfoSyncer.initPlacementManager`: PD's placement rule bundles.
    info_syncer.init_placement_manager(pd_http_client.as_ref().map(|client| {
        Arc::new(tidb_domain_infosync::placement_manager::PdPlacementManager::new(client))
            as Arc<dyn tidb_domain_infosync::placement_manager::PlacementManager>
    }));
    // The upgrade check of keyspace-qualified placement (design §6.2): an
    // unqualified `TiDB_GLOBAL` bundle a Go or older node left still places
    // every keyspace's keys until the operator removes it.
    warn_of_a_legacy_global_bundle(info_syncer);
    // Go `GlobalInfoSyncerInit`'s `etcdCli`, which `GetPrometheusAddr` finds
    // the `metrics_schema` tables' Prometheus through.
    tidb_domain_infosync::prometheus_addr::init_prometheus_addr(
        etcd.clone().map(|client| client as Arc<dyn tidb_domain_infosync::prometheus_addr::PrometheusEtcd>),
        &config.cluster_security,
    );
    // Go `InfoSyncer.initScheduleManager`: PD's schedule configuration, which
    // FLASHBACK CLUSTER closes and restores.
    info_syncer.init_schedule_manager(pd_http_client.as_ref().map(|client| {
        Arc::new(tidb_domain_infosync::schedule_manager::PdScheduleManager::new(client))
            as Arc<dyn tidb_domain_infosync::schedule_manager::ScheduleManager>
    }));
    // Go `InfoSyncer.initTiFlashReplicaManager`: the TiFlash placement rules
    // DDL jobs set and the GC worker deletes.
    info_syncer.init_tiflash_replica_manager(pd_http_client.as_ref().map(|client| {
        Arc::new(tidb_domain_infosync::tiflash_manager::TiFlashReplicaManagerCtx::new(
            client,
            &config.cluster_security,
        )
        .with_codec(info_syncer.codec().cloned()))
            as Arc<dyn tidb_domain_infosync::tiflash_manager::TiFlashReplicaManager>
    }));
    // One DDL-gated worker. Its guard joins before the node releases DDL/PD.
    let replica_poll = tidb_session::domain::cluster_session_node::build_tiflash_replica_poll(
        Arc::clone(&catalog),
        pd_http_client,
        cluster_ddl.clone(),
        tidb_ddl::tiflash_replica_manager::KeyspaceScope {
            info_syncer: Arc::clone(info_syncer),
            vardef: users.global_vars().vardef(),
        },
    );
    let global_config_keeper =
        tidb_session::domain::global_config_sync::GlobalConfigKeeper::start(Some(authority.tikv_store().clone()))
            .map_err(|error| {
                RunConfiguredNodeError::Engine(SqlQueryError::unknown(error.to_string()))
            })?;
    let analyze: Arc<dyn tidb_executor::cluster_analyze_seam::ClusterAnalyze> = Arc::new(
        RealClusterAnalyze::new(
            Arc::new(authority.transaction_opener()),
            Arc::clone(&stats),
            // Go's ANALYZE reads rows and stats tables through the same
            // data-plane requests any query uses, each bounded per request
            // (`TiKVClient.CoprReqTimeout`, coprocessor.go:1791) rather than
            // by a control-plane budget. This statement walks the whole
            // catalog plus every row of the table, so its requests take the
            // data-plane deadline.
            COPROCESSOR_QUERY_TIMEOUT,
            config.stats_lease.slow_save_interval(),
        ),
    );
    let factory = Domain::new(
        // Row reads and writes are DATA-plane traffic: a statement's snapshot
        // gets queue behind concurrent coprocessor scans on the same store,
        // so their admission deadline must tolerate store-side latency rather
        // than the 5s control-plane budget -- go gives the same surface
        // `coprocessor` timeouts measured in tens of seconds
        // (`tikv-worker`/client default 30s+).
        Arc::new(RealClusterTransactions::new(
            authority.transaction_opener(),
            TRANSACTION_RPC_TIMEOUT,
        )),
        cluster_ddl,
        Arc::new(
            RealClusterAccountWriter::new(users.accounts(), etcd.clone())
            .with_server_id(Arc::clone(&server_id)),
        ),
        Arc::new(RealClusterSysvarWriter::new(
            Arc::new(authority.transaction_opener()),
            users.global_vars(),
            TRANSACTION_RPC_TIMEOUT,
            etcd.clone(),
            sysvar_publication_fence.clone(),
            Arc::clone(&ddl_session_pool) as _,
        )),
        catalog,
        users.accounts(),
        users.global_vars(),
        Arc::clone(&stats),
        Arc::clone(&node_auto_ids),
        tidb_session::domain::cluster_session_node::open_pool_session,
    )
    .with_global_config_syncer(global_config_keeper.syncer())
    .with_mpp_client(mpp_client)
    .with_kv_client(Arc::new(tidb_copr::cop_client::CopClient::new(
        authority.transport_factory(),
    )))
    .with_region_store(Arc::clone(region_store))
    .with_server_info(Arc::clone(&server_info))
    .with_connection_ids(match process_id {
        Some(process) => Arc::clone(&process.connection_ids),
        None => tidb_domain_core::connection_ids::new_connection_id_allocator(
            &config.global_config,
            server_identity.clone(),
        ),
    })
    .with_server_identity(server_identity)
    .with_cluster_topology(cluster_topology)
    .with_stats_owner(stats_owner)
    .with_schema_pins(schema_pins)
    .with_schema_validator(Arc::clone(&schema_validator))
    .with_spill_storage(Arc::clone(spill_storage));
    let factory = match memory_arbitrator.clone() {
        Some(arbitrator) => factory.with_mem_arbitrator(arbitrator),
        None => factory,
    };
    factory.install_store_keyspace(authority.tikv_store().get_keyspace().to_owned());
    factory.install_info_syncer(Arc::clone(info_syncer));
    // Go `dom.ResourceGroupsController()`: this keyspace's statements read
    // this runtime's controller.
    tidb_session::domain::resource_groups_controller::bind_resource_groups_controller(
        &factory,
        &resource_groups_controller,
    );
    // The keyspace this runtime serves (design §6.1): its configured name,
    // which is the process's on a single-keyspace node.
    factory.install_keyspace_context(runtime_keyspace_context(config, authority.tikv_store()));
    if let Some(client) = &unprefixed_etcd {
        factory.install_unprefixed_etcd_client(Arc::clone(client));
    }
    factory.set_stats_lease(config.stats_lease.slow_save_interval());
    let factory = factory.shared();
    tidb_session::domain::cross_ks::install_cross_ks_runtime_factory(&factory,config)
        .map_err(|error|RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?;
    tidb_session::domain::cluster_session_node::NodeServices::new(analyze)
    .with_cluster_peer_client(Arc::new(tidb_executor::cluster_peer::ClusterPeerClient::new(
        authority.tikv_store().clone(),
    )))
    .with_cluster_config_client(Arc::new(
        tidb_executor::cluster_config::ClusterConfigClient::new(&config.cluster_security)
            .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?,
    ))
    .with_cluster_diagnostics_client(Arc::new(
        tidb_executor::cluster_diagnostics::ClusterDiagnosticsClient::new(
            &config.cluster_security,
            authority.tikv_store().io_runtime().clone(),
        )
            .map_err(|error| RunConfiguredNodeError::Engine(SqlQueryError::unknown(error)))?,
    ))
    .bind(&factory);
    // The pool's sessions are the node's, so it is bound once the node's
    // session services are: the job scheduler takes one as soon as it can.
    ddl_session_pool.bind(&factory);
    let schema_sync_ack = start_mdl_check_loop(schema_sync_ack)?;
    tidb_session::domain::real_tikv_node::new_privilege_handle(&users, factory.advanced_sys_session_pool());
    Ok(ClusterDomain {
        factory,
        schema_version,
        stats,
        server_info,
        server_id,
        server_info_runner,
        server_id_keeper: Box::new(server_id_keeper),
        schema_sync_ack: Box::new(schema_sync_ack),
        resource_groups_controller,
        ddl_session_pool,
        sysvar_publication_fence,
        reloader: Box::new(reloader),
        replica_read_checker: Box::new(replica_read_checker),
        log_backup_advancer: Box::new(log_backup_advancer),
        replica_poll: Box::new(replica_poll),
        global_config_keeper: Box::new(global_config_keeper),
    })
}

/// Go `ddl.CloseOwnerManager` for the node's keyspace, when the stack's
/// leases are released.
struct OwnerManagerGuard(String);

impl Drop for OwnerManagerGuard {
    fn drop(&mut self) {
        tidb_ddl::owner_mgr::close_owner_manager(&self.0);
    }
}

/// Go `storepkg.NewEtcdCli(store)`: the DDL owner manager's own etcd client
/// over the store's etcd addresses, namespaced by the store's keyspace;
/// `None` without one.
///
/// Go opens a second `clientv3.Client` over `store.EtcdAddrs()`, the
/// addresses the domain's client dials, and `ownerManager.Close` closes it on
/// its own. Here it is a client of its own over the domain's connections
/// (`EtcdClient::new_client_sharing_connections`): it closes on its own, but
/// adds no connection, runtime or thread for the keyspace.
fn new_etcd_cli(
    domain_etcd: Option<&tidb_pd_client::EtcdClient>,
    store: &tidb_kv::driver::tikv_store::TikvStore,
) -> Option<tidb_pd_client::EtcdClient> {
    let mut client = domain_etcd?.new_client_sharing_connections();
    client.set_etcd_cli_by_namespace(&tidb_keyspace::make_keyspace_etcd_namespace(store));
    Some(client)
}

/// Renders the boot-time refusals for the node's ready event.
pub fn render_skipped(skipped: &[SkippedTable]) -> String {
    skipped
        .iter()
        .map(|table| {
            format!(
                "{{\"table\":{:?},\"reason\":{:?}}}",
                table.name, table.reason
            )
        })
        .collect::<Vec<_>>()
        .join(",")
}

/// Go `store.GetPDClient().UpdateOption` for the TSO and follower sysvars.
struct ProcessPdRegionPolicy(
    Arc<tikv_client::pd_options::Options>,
    tidb_kv::driver::tikv_store::TikvStore,
);
impl std::fmt::Debug for ProcessPdRegionPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProcessPdRegionPolicy")
            .finish_non_exhaustive()
    }
}
impl tidb_variable::vars::PdRegionPolicy for ProcessPdRegionPolicy {
    fn set_follower_handle(&self, enabled: bool) {
        self.0.set_enable_follower_handle(enabled);
    }
    fn set_tso_follower_proxy(&self, enabled: bool) {
        self.0.set_enable_tso_follower_proxy(enabled);
    }
    fn set_tso_batch_wait(&self, wait: Duration) {
        self.0
            .set_max_tso_batch_wait_interval(wait)
            .expect("validated TSO batch wait");
    }
    fn set_tso_rpc_concurrency(&self, concurrency: isize) {
        self.0.set_tso_client_rpc_concurrency(concurrency);
    }
    fn set_low_resolution_tso_update_interval(&self, interval: Duration) {
        self.1
            .set_low_resolution_timestamp_update_interval(interval)
            .expect("validated low-resolution TSO update interval");
    }
    fn set_enable_router_client(&self, enabled: bool) {
        self.0.set_enable_router_client(enabled);
    }
}

/// PD's `ResourceManagerClient` through the store's PD client, for the
/// keyspace the store serves.
struct PdResourceManagerClient {
    /// The store's PD client, whose requests name the store's keyspace.
    pd: Arc<tikv_client::PdRpcClient>,
    /// The store whose runtime drives the requests.
    store: tidb_kv::driver::tikv_store::TikvStore,
}

impl tidb_domain_infosync::resource_manager_client::ResourceManagerClient for PdResourceManagerClient {
    fn add_resource_group(
        &self,
        group: tidb_proto::resource_manager::ResourceGroup,
    ) -> Result<String, String> {
        let pd = Arc::clone(&self.pd);
        self.store
            .block_on(async move { pd.add_resource_group(group).await })
            .map_err(|error| error.to_string())
    }

    fn modify_resource_group(
        &self,
        group: tidb_proto::resource_manager::ResourceGroup,
    ) -> Result<String, String> {
        let pd = Arc::clone(&self.pd);
        self.store
            .block_on(async move { pd.modify_resource_group(group).await })
            .map_err(|error| error.to_string())
    }

    fn delete_resource_group(&self, name: &str) -> Result<String, String> {
        let pd = Arc::clone(&self.pd);
        let name = name.to_owned();
        self.store
            .block_on(async move { pd.delete_resource_group(&name).await })
            .map_err(|error| error.to_string())
    }

    fn lookup_resource_group(
        &self,
        name: &str,
    ) -> Result<Option<tidb_proto::resource_manager::ResourceGroup>, String> {
        let pd = Arc::clone(&self.pd);
        let name = name.to_owned();
        match self.store.block_on(async move { pd.get_resource_group(&name, false).await }) {
            Ok(group) => Ok(group),
            // PD answers a missing group with an error, not an empty answer.
            Err(error) if is_group_not_exists(&error.to_string()) => Ok(None),
            Err(error) => Err(error.to_string()),
        }
    }
}

/// Logs the unqualified `TiDB_GLOBAL` bundle of `info_syncer`'s PD, if any:
/// its policy places every keyspace's keys, `SHOW PLACEMENT` lists it, and a
/// policy of its name cannot be dropped until the operator removes it from
/// PD (`pd-ctl config placement-rules rule-bundle delete TiDB_GLOBAL`).
fn warn_of_a_legacy_global_bundle(info_syncer: &Arc<tidb_domain_infosync::info_syncer::InfoSyncer>) {
    let _entered = tidb_domain_infosync::info_syncer::enter(Arc::clone(info_syncer));
    match tidb_ddl::cluster_ddl::placement_policy::get_legacy_global_placement_policy_name() {
        Ok(policy) if !policy.is_empty() => tidb_logutil::bg_logger().warn(
            "an unqualified TiDB_GLOBAL placement bundle places every keyspace; remove it from PD once each keyspace set its own ALTER RANGE global",
            &[tidb_log::Field::new("policy", tidb_log::Value::Str(policy))],
        ),
        Ok(_) => {}
        Err(error) => tidb_logutil::bg_logger().warn(
            "cannot check PD for an unqualified TiDB_GLOBAL placement bundle",
            &[tidb_log::Field::new("error", tidb_log::Value::Str(error))],
        ),
    }
}

/// Whether PD's resource manager answered that the group does not exist
/// (`ErrGroupNotExists`).
fn is_group_not_exists(message: &str) -> bool {
    message.contains("ErrGroupNotExists") || message.contains("resource group does not exist")
}

/// Go `copr.MPPClient` over the node's `KVStore`.
#[must_use]
pub fn build_mpp_client(
    authority: &ProductionReadProcessAuthority,
    schema_version: impl Fn() -> i64 + Send + Sync + 'static,
) -> tidb_copr::mpp_client::MPPClient {
    tidb_copr::mpp_client::MPPClient::new(
        authority.tikv_store().clone(),
        schema_version,
    )
}

/// Go `InfoSyncer.infoCache`, the domain's `InfoCache` as `infoschemaMinTS`.
struct InfoCacheMinTs(Arc<tidb_infoschema_issyncer::catalog_watch::InfoCache>);

impl tidb_domain_infosync::min_start_ts::InfoschemaMinTs for InfoCacheMinTs {
    fn get_and_reset_recent_info_schema_ts(&self, now: u64) -> u64 {
        self.0.get_and_reset_recent_info_schema_ts(now)
    }
}


#[cfg(test)]
mod tests {
    /// PD's resource manager answers a missing group with
    /// `ErrGroupNotExists`; the step's lookup reads it as no group, so a
    /// CREATE RESOURCE GROUP proceeds (it retried forever on the error).
    #[test]
    fn a_missing_resource_group_is_none() {
        assert!(super::is_group_not_exists(
            "get resource group rg1 failed, rpc error: code = Unknown desc = [PD:resourcemanager:ErrGroupNotExists]the rg1 resource group does not exist"
        ));
        assert!(!super::is_group_not_exists("rpc error: code = Unavailable desc = connection refused"));
    }

    /// Go `createStoreDDLOwnerMgrAndDomain`: a PD of the other kernel type
    /// ends the start, and one that names none is Classic.
    #[test]
    fn a_pd_of_another_kernel_type_is_refused() {
        let ask = |kernel_type: &'static str| {
            let (address, requests) = crate::region_routes::hot_scatter_tests::pd_fixture(move |_, _| {
                format!(r#"{{"version":"v8.5.0","kernel_type":"{kernel_type}"}}"#)
            });
            let client = tidb_kv::driver::tikv_store::new_pd_http_client_with_mock_service_discovery(
                "test",
                &[format!("http://{address}")],
                Vec::new(),
            )
            .unwrap();
            let answer = super::check_kernel_type(Some(client)).map_err(|error| error.to_string());
            assert_eq!(requests.lock().unwrap()[0].1, "/pd/api/v1/status");
            answer
        };
        let next_gen = tidb_config_kerneltype::is_next_gen();
        assert_eq!(ask("").is_ok(), !next_gen);
        assert_eq!(ask("Classic").is_ok(), !next_gen);
        assert_eq!(ask("Next Generation").is_ok(), next_gen);
        let refused = ask(if next_gen { "Classic" } else { "Next Generation" }).unwrap_err();
        assert!(refused.ends_with("kernel type mismatch"), "{refused}");
    }
}
