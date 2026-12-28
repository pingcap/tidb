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

use std::sync::Arc;
use std::time::Duration;

use tidb_store_driver::real_tikv_read::ProductionReadProcessAuthority;

use tidb_domain_core::cluster_session::SkippedTable;
use tidb_domain_core::node_config::NodeConfig;
use tidb_session::domain::new_domain::{
    engine_error,
    bootstrap_session_impl, new_domain, start_server_loops, DomainOptions, StartedDomain,
};
use tidb_session::domain::real_tikv_node::{node_accounts, RunConfiguredNodeError};

/// The per-request RPC deadline for the transaction tier's row reads and
/// writes. Deliberately NOT [`tidb_session::domain::cluster_session_node::CONTROL_PLANE_TIMEOUT`]: those five
/// seconds budget metadata round trips that answer in milliseconds, while a
/// data read can legitimately wait behind concurrent coprocessor scans on the
/// same store. Go budgets the same surface with `tikvGRPCTimeout`-scale
/// deadlines (tens of seconds), and a request queued past ITS deadline failed
/// with `timeout_ms: 0` -- the admission-time zero the old constant produced.
pub(crate) const TRANSACTION_RPC_TIMEOUT: Duration = Duration::from_secs(60);
use tidb_terror::MysqlError;

use tidb_session::domain::cluster_session_node::CONTROL_PLANE_TIMEOUT;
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
    /// Go `StatsHandle().InitStatsDone`.
    pub init_stats_done: tidb_stats_handle_syncload::stats_watch::AsyncStatsLoaderInit,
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
    /// Go `Domain.resourceGroupsController`, stopped after the domain closes
    /// and before the authority closes the store it runs on.
    pub resource_groups: Option<tidb_session::domain::new_domain::ResourceGroups<tikv_client::PdRpcClient>>,
}

/// Go `createStoreDDLOwnerMgrAndDomain`: PD runs the kernel type of this
/// binary, asked before anything is written to its cluster.
fn check_kernel_type(pd_http_client: Option<tikv_client::pd_http::Client>) -> Result<(), RunConfiguredNodeError> {
    let refused = |error: String| RunConfiguredNodeError::Engine(MysqlError::unknown(error));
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
    .map_err(|error| RunConfiguredNodeError::Engine(MysqlError::unknown(error)))?;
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
        .map_err(|error| RunConfiguredNodeError::Engine(MysqlError::unknown(error)))?;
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
    .map_err(|error| RunConfiguredNodeError::Engine(MysqlError::unknown(error)))?;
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
    .map_err(|error| RunConfiguredNodeError::Engine(MysqlError::unknown(error.to_string())))?;
    let users = node_accounts(config, global_vars);
    // Go `domain_sysvars.go`: the TSO and follower sysvars tune the store's
    // PD client (`store.GetPDClient().UpdateOption`).
    if let Some(id) = authority.tikv_store().store().keyspace().context_keyspace_id() {
        tidb_metrics::metricsutil::set_keyspace_id(id);
    }
    if let Some(options) = authority.tikv_store().store().pd_client().pd_options() {
        users
            .global_vars()
            .set_pd_region_policy(Arc::new(ProcessPdRegionPolicy(
                options,
                authority.tikv_store().clone(),
            )));
    }
    let process = NodeProcess {
        authority: &authority,
        options: domain_options(
            config,
            &users,
            &authority,
            etcd,
            unprefixed_etcd,
            region_store,
            ddl_owner.id().to_owned(),
            process_id,
            Arc::clone(&info_syncer),
            spill_storage,
            memory_arbitrator,
        )?,
    };
    // Go `bootstrapSessionImpl`: the DDL tables, then the bootstrap or the
    // upgrade in a bootstrap domain that is closed again, then the persisted
    // global variables.
    bootstrap_session(&process)?;
    // Go `bootstrapSessionImpl`'s serving domain: `createSessions` creates it
    // and `dom.Start(ddl.Normal)` starts it, whatever mode the bootstrap
    // domain ran in.
    let domain = new_cluster_domain(&process, tidb_ddl::StartMode::Normal)?;
    warn_of_a_legacy_global_bundle(&info_syncer);
    let session_loops = bootstrap_session_impl(&process.options, &domain)?;
    // Go `Domain.Start`: load SYSTEM only after normal user-keyspace startup;
    // the serving domain starts in normal mode.
    if tidb_config_kerneltype::is_next_gen() && domain.factory.store_keyspace() != tidb_keyspace::SYSTEM {
        domain.factory.load_sys_ks_info_schema().map_err(engine_error)?;
    }
    let server_loops = start_server_loops(&domain.factory, config.stats_lease)?;
    drop(process);
    Ok((
        ClusterStack {
            skipped: render_skipped(domain.factory.boot_skipped_tables()),
            factory: domain.factory,
            users,
            schema_version: domain.schema_version,
            init_stats_done: session_loops.async_stats_loader.initialization(),
            ddl_session_pool: domain.ddl_session_pool,
            workers: vec![
                Box::new(server_loops),
                Box::new(session_loops),
                Box::new(domain.workers),
            ],
            leases: vec![
                // Go `closeDomainAndStorage`'s `ddl.CloseOwnerManager`, right
                // after `dom.Close`.
                Box::new(owner_manager_guard),
                Box::new(domain.leases),
            ],
            resource_groups: Some(domain.resource_groups),
        },
        authority,
    ))
}

/// What a cluster node's domains are built over: Go's process-wide store,
/// etcd clients, DDL owner manager and global variable cache.
#[allow(clippy::too_many_arguments)]
fn domain_options<'a>(
    config: &'a NodeConfig,
    users: &'a Arc<tidb_session::domain::configured_user_store::ConfiguredUserStore>,
    authority: &ProductionReadProcessAuthority,
    etcd: Option<Arc<tidb_pd_client::EtcdClient>>,
    unprefixed_etcd: Option<Arc<tidb_pd_client::EtcdClient>>,
    region_store: Arc<dyn tidb_kv::region_map::RegionStore>,
    ddl_id: String,
    process_id: Option<&crate::keyspace_runtime::ProcessServerId>,
    info_syncer: Arc<tidb_domain_infosync::info_syncer::InfoSyncer>,
    spill_storage: Arc<tidb_spill_storage::SpillStorage>,
    memory_arbitrator: Option<Arc<tidb_memory::MemArbitrator>>,
) -> Result<DomainOptions<'a, tikv_client::PdRpcClient>, RunConfiguredNodeError> {
    let store = authority.tikv_store();
    let auto_id_etcd = etcd
        .clone()
        .ok_or_else(|| engine_error("cluster AutoID discovery requires its configured etcd client"))?;
    Ok(DomainOptions {
        process_identity: process_id.and_then(|id| id.authority.clone()),
        connection_ids: process_id.map(|id| Arc::clone(&id.connection_ids)),
        info_syncer,
        config,
        users,
        opener: authority.transaction_opener(),
        txn_timeout: TRANSACTION_RPC_TIMEOUT,
        read_timeout: COPROCESSOR_QUERY_TIMEOUT,
        etcd,
        unprefixed_etcd,
        auto_id_service: Arc::new(
            tidb_autoid::auto_id_client::AutoIdClient::for_keyspace(
                Arc::new(tidb_autoid::auto_id_client::EtcdAutoIdLeader(auto_id_etcd)),
                config.cluster_security.clone(),
                store.store().keyspace().context_keyspace_id().unwrap_or(tikv_client::tikv::NULLSPACE_ID),
            )
            .map_err(engine_error)?,
        ),
        region_store,
        kv_client: Arc::new(tidb_copr::cop_client::CopClient::new(authority.transport_factory())),
        discovery: Arc::new(
            tidb_domain::cluster_discovery::PdClusterDiscovery::new(
                store.clone(),
                &config.cluster_security,
                COPROCESSOR_QUERY_TIMEOUT,
            )
            .map_err(engine_error)?,
        ),
        resource_group_provider: store.store().pd_client(),
        global_config_pd: Some(store.clone()),
        ddl_id: Some(ddl_id),
        support_delete_range: true,
        cross_keyspaces: true,
        spill_storage: Some(spill_storage),
        memory_arbitrator,
    })
}

/// What the node's two domains share, opened once by [`cluster_session_stack`]:
/// `runInBootstrapSession`'s domain and the serving domain.
struct NodeProcess<'a> {
    authority: &'a ProductionReadProcessAuthority,
    options: DomainOptions<'a, tikv_client::PdRpcClient>,
}

/// Go `EnableSplitTableRegion` (config `split-table`): the bootstrap's tables
/// get their own regions once their meta is committed.
fn split_bootstrap_tables(process: &NodeProcess<'_>, splits: &tidb_ddl::pre_split::BootstrapSplits) {
    if tidb_ddl::ENABLE_SPLIT_TABLE_REGION.load(std::sync::atomic::Ordering::Relaxed) != 0 {
        tidb_ddl::pre_split::split_bootstrap_tables(process.options.region_store.as_ref(), splits);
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
            self.process.options.etcd.clone().map(|client| client as Arc<dyn tidb_owner::OwnerStore>),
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
        domain.close();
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
                process.options.etcd.clone().map(|client| client as Arc<dyn tidb_owner::OwnerStore>),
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
    domain.close();
    if let Some(release) = release_lock {
        release();
    }
    tidb_logutil::bg_logger().info(
        "bootstrap cluster finished",
        &[
            tidb_log::Field::new("bootMode", tidb_log::Value::Str(start_mode.as_str().into())),
            tidb_log::Field::duration("cost", start_time.elapsed()),
        ],
    );
    result
}

/// `runInBootstrapSession`'s work on the started bootstrap domain.
fn run_bootstrap_mode(
    process: &NodeProcess<'_>,
    domain: &StartedDomain<tikv_client::PdRpcClient>,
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
    domain: &StartedDomain<tikv_client::PdRpcClient>,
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
    domain: &StartedDomain<tikv_client::PdRpcClient>,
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
    domain: &StartedDomain<tikv_client::PdRpcClient>,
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
                &[tidb_log::Field::duration("take time", start_time.elapsed())],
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
/// node's store. [`run_in_bootstrap_session`] builds one to bootstrap or
/// upgrade the store and closes it; the serving domain is the second, started
/// in normal mode.
fn new_cluster_domain(
    process: &NodeProcess<'_>,
    start_mode: tidb_ddl::StartMode,
) -> Result<StartedDomain<tikv_client::PdRpcClient>, RunConfiguredNodeError> {
    let options = &process.options;
    let mut domain = new_domain(options, start_mode)?;
    if start_mode != tidb_ddl::StartMode::Br {
        domain.workers.log_backup_advancer = crate::log_backup::init_log_backup(
            process.authority.tikv_store(),
            options.etcd.clone(),
            &options.config.cluster_security,
        )
        .map_err(engine_error)?
        .map(|advancer| Box::new(advancer) as Box<dyn std::any::Any + Send + Sync>);
    }
    Ok(domain)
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
