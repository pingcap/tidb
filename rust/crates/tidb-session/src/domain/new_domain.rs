// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The node's domain over any store: Go's `domain.NewDomain`, `Domain.Init`
//! and `Domain.Start` ([`new_domain`]), then the loops `bootstrapSessionImpl`
//! starts on the serving domain ([`bootstrap_session_impl`]). A TiKV cluster
//! and the embedded store differ only in the [`DomainOptions`] they pass, as
//! Go's differ only in their `kv.Storage`.

use std::sync::Arc;
use std::time::Duration;

use tidb_domain_core::domain::Domain;
use tidb_domain_core::node_config::NodeConfig;
use tidb_domain_serverinfo::serverinfo_syncer::{set_global_syncer, Syncer, SyncerRunner};
use tidb_pd_client::EtcdClient;
use tidb_store_driver_txn::transaction::{StoreClient, TikvStorage};
use tidb_terror::MysqlError;
use tikv_client::pd_resource_group::controller::{ResourceGroupProvider, ResourceGroupsController};

use crate::domain::cluster_session_node::{DomainLoginPolicy as _, RealClusterDdl, RealClusterTransactions};
use crate::domain::configured_user_store::ConfiguredUserStore;
use crate::domain::real_tikv_node::RunConfiguredNodeError;

/// `error` as the server's own start-up failure.
pub fn engine_error(error: impl std::fmt::Display) -> RunConfiguredNodeError {
    RunConfiguredNodeError::Engine(MysqlError::unknown(error.to_string()))
}

/// What a domain is built over: the opened store, its clients, and the
/// process's share of the node.
pub struct DomainOptions<'a, S: StoreClient> {
    /// The node's configuration.
    pub config: &'a NodeConfig,
    /// The node's accounts and global variables.
    pub users: &'a Arc<ConfiguredUserStore>,
    /// Go `kv.Storage`.
    pub opener: TikvStorage<S>,
    /// The deadline of one transactional request.
    pub txn_timeout: Duration,
    /// Go `Domain.etcdClient`, in the store's keyspace namespace; `None` for
    /// a store without a cluster.
    pub etcd: Option<Arc<EtcdClient>>,
    /// Go `Domain.unprefixedEtcdCli`.
    pub unprefixed_etcd: Option<Arc<EtcdClient>>,
    /// Go `Domain.autoidClient`.
    pub auto_id_service: Arc<dyn tidb_autoid::service_rpc::AutoIdServiceRpc>,
    /// Go `kv.SplittableStore` and the region cache.
    pub region_store: Arc<dyn tidb_kv::region_map::RegionStore>,
    /// Go's `CLUSTER_INFO` retrievers of the store's servers.
    pub discovery: Arc<dyn tidb_domain::cluster_topology::ClusterDiscovery>,
    /// The resource manager behind Go `store.GetPDClient()`.
    pub resource_group_provider: Arc<dyn ResourceGroupProvider>,
    /// The PD whose global configuration the node follows.
    pub global_config_pd: Option<tidb_kv::driver::tikv_store::TikvStore>,
    /// Go `ddl.GetID()`, the process's DDL owner manager's ID; a store
    /// without one gives each domain its own.
    pub ddl_id: Option<String>,
    /// Go `store.SupportDeleteRange()`.
    pub support_delete_range: bool,
    /// Go's `Domain.crossKSSessMgr` over the stores of `config`'s cluster.
    pub cross_keyspaces: bool,
    /// Go `util/disk`'s temporary storage.
    pub spill_storage: Option<Arc<tidb_spill_storage::SpillStorage>>,
    /// Go's global memory arbitrator.
    pub memory_arbitrator: Option<Arc<tidb_memory::MemArbitrator>>,
}

/// Go `domain.Domain` after `NewDomain`, `Init` and `Start`: the session
/// factory and what runs beside it. [`StartedDomain::close`] retires it; an
/// owner that serves takes the parts and retires them in declaration order.
pub struct StartedDomain<S: StoreClient> {
    /// The domain's loops.
    pub workers: DomainWorkers,
    /// The session factory.
    pub factory: Arc<Domain>,
    /// Go `Domain.ddl`.
    pub ddl: Arc<RealClusterDdl<S>>,
    /// Go `ddl.sessPool`.
    pub ddl_session_pool: Arc<crate::ddl_session_pool::NodeDdlSessionPool>,
    /// The schema version the domain loaded at.
    pub schema_version: i64,
    /// Go `Domain.ServerID`.
    pub server_id: Arc<dyn Fn() -> u64 + Send + Sync>,
    /// Go `Domain.resourceGroupsController`.
    pub resource_groups: ResourceGroups<S>,
    /// The registrations other nodes see.
    pub leases: DomainLeases,
}

/// The loops of Go `Domain.Start` that own a thread here, stopped in
/// declaration order.
pub struct DomainWorkers {
    replica_read_checker: Option<crate::domain::cluster_topology::ReplicaReadChecker>,
    /// Go `Domain.initLogBackup`'s advancer, which the server installs.
    pub log_backup_advancer: Option<Box<dyn std::any::Any + Send + Sync>>,
    /// Go `PollTiFlashRoutine`.
    tiflash_replica_poll: Option<tidb_ddl::tiflash_replica_manager::TiFlashReplicaPoller>,
    global_config_keeper: crate::domain::global_config_sync::GlobalConfigKeeper,
    /// Go `loadSchemaInLoop`.
    pub reloader: tidb_infoschema_issyncer::catalog_watch::Syncer,
}

/// The node's registrations, released once nothing writes under them: the
/// server ID, the server info, then the schema version nobody waits on once
/// the server info is gone.
pub struct DomainLeases {
    _server_id_keeper: Option<tidb_domain::server_id::ServerIdKeeper>,
    server_info_runner: SyncerRunner,
    /// Go `mdlCheckLoop` over the schema-version syncer.
    schema_sync_ack: tidb_ddl::schema_sync::SchemaSyncAck,
}

/// The resource-groups controller, stopped before its store closes (Go
/// `Domain.Close`).
pub struct ResourceGroups<S: StoreClient> {
    store: tidb_kv::driver::tikv_store::TikvStore<S>,
    controller: Arc<ResourceGroupsController>,
}

impl<S: StoreClient> Drop for ResourceGroups<S> {
    fn drop(&mut self) {
        crate::domain::resource_groups_controller::stop_resource_groups_controller(&self.store, &self.controller);
    }
}

impl<S: StoreClient> StartedDomain<S> {
    /// Ends what the node started: the loops, the domain (its DDL breaks its owner
    /// campaign; the process's owner manager keeps its session), the
    /// resource-groups controller, then the leases.
    pub fn close(self) {
        let Self { workers, factory, ddl, ddl_session_pool, server_id, resource_groups, leases, .. } = self;
        drop(workers);
        factory.close();
        drop((factory, ddl, ddl_session_pool, server_id));
        drop(resource_groups);
        drop(leases);
    }
}

/// Go `Domain.NewOwnerManager`: the owner of `owner_key` among the nodes of
/// the store, or of the store alone without etcd.
fn new_owner_manager<S: StoreClient>(
    options: &DomainOptions<'_, S>,
    id: String,
    prompt: &str,
    owner_key: &str,
) -> Arc<dyn tidb_owner::Manager> {
    match &options.etcd {
        Some(client) => Arc::new(tidb_owner::OwnerManager::new(
            tidb_owner::Context::background(),
            Arc::clone(client),
            prompt,
            id,
            owner_key,
        )),
        // Go supplies `store.UUID()`: the openers of one store share its
        // authority, those of two stores do not.
        None => Arc::new(tidb_owner::MockManager::new(
            tidb_owner::Context::background(),
            id,
            Some(&format!("embedded-authority-{}", options.opener.authority_id())),
            owner_key,
        )),
    }
}

/// Go `infosync.GlobalInfoSyncerInit`: the managers over the store's PD HTTP
/// client and etcd client (Go's mocks without a PD), and this node's identity
/// in the cluster. Without etcd the record still exists and is published
/// nowhere, and `information_schema.TIDB_SERVERS_INFO` reports this node
/// alone.
fn global_info_syncer_init<S: StoreClient>(
    options: &DomainOptions<'_, S>,
    server_id: Option<Arc<dyn Fn() -> u64 + Send + Sync>>,
) -> Arc<Syncer> {
    use tidb_domain_infosync::{
        label_delivery, label_manager, placement_manager, prometheus_addr, region, schedule_manager, tiflash_manager,
    };
    let config = options.config;
    let store = options.opener.store();
    let pd_http_client = store.pd_http_client();
    let pd = pd_http_client.as_ref();
    // The DDL job workers create and delete PD affinity groups through it.
    tidb_domain_affinity::init_manager(pd.map(|client| {
        Arc::new(tidb_domain_infosync::pd_affinity_client::PdHttpAffinityClient::new(client)) as _
    }));
    // PD's region-label rules, which the DDL job workers write and
    // `information_schema.attributes` reads.
    label_manager::init_label_rule_manager(
        pd.map(|client| Arc::new(label_delivery::PdLabelManager::new(client)) as _),
    );
    region::init_pd_http_cli(pd);
    placement_manager::init_placement_manager(
        pd.map(|client| Arc::new(placement_manager::PdPlacementManager::new(client)) as _),
    );
    // `GetPrometheusAddr` finds the `metrics_schema` tables' Prometheus
    // through etcd.
    prometheus_addr::init_prometheus_addr(
        options.etcd.clone(),
        &config.cluster_security,
    );
    // PD's schedule configuration, which FLASHBACK CLUSTER closes and
    // restores.
    schedule_manager::init_schedule_manager(
        pd.map(|client| Arc::new(schedule_manager::PdScheduleManager::new(client)) as _),
    );
    // The TiFlash placement rules DDL jobs set and the GC worker deletes.
    tiflash_manager::init_tiflash_replica_manager(pd.map(|client| {
        Arc::new(
            tiflash_manager::TiFlashReplicaManagerCtx::new(client, &config.cluster_security)
                .with_codec(store.store().keyspace()),
        ) as _
    }));

    let mut info = crate::domain::serverinfo_etcd::get_server_info(config);
    if let Some(id) = &options.ddl_id {
        id.clone_into(&mut info.static_info.id);
    }
    if server_id.is_some() {
        info.static_info.server_id_getter = server_id;
    }
    let min_start_ts_etcd = if store.store().is_keyspace_using_keyspace_level_gc() {
        options.etcd.as_ref()
    } else {
        options.unprefixed_etcd.as_ref()
    };
    let server_info = Arc::new(
        Syncer::new_with_status_endpoint_claim(info, options.etcd.clone(), config.report_status)
            .get_etcd_client_for_min_start_ts(min_start_ts_etcd.cloned()),
    );
    set_global_syncer(Some(Arc::clone(&server_info)));
    server_info
}

/// Go `InfoSyncer.infoCache`, the domain's `InfoCache` as `infoschemaMinTS`.
struct InfoCacheMinTs(Arc<tidb_infoschema_issyncer::catalog_watch::InfoCache>);

impl tidb_domain_infosync::min_start_ts::InfoschemaMinTs for InfoCacheMinTs {
    fn get_and_reset_recent_info_schema_ts(&self, now: u64) -> u64 {
        self.0.get_and_reset_recent_info_schema_ts(now)
    }
}

/// Go `ReportMinStartTS`: the oldest start timestamp the node's sessions and
/// internal transactions hold.
fn report_min_start_ts<S: StoreClient + 'static>(
    options: &DomainOptions<'_, S>,
    factory: &Domain,
) -> impl Fn() -> Result<u64, String> + Send + 'static {
    let processes = factory.processes();
    let globals = options.users.global_vars();
    let opener = options.opener.clone();
    let info_cache = InfoCacheMinTs(Arc::clone(&factory.catalog));
    move || {
        let active = tidb_kv::ACTIVE_START_TS.snapshot();
        let pl = tidb_sessmgr::processinfo::Manager::show_process_list(&processes);
        let internal = processes
            .internal_session_start_ts(|id| tidb_stats_handle_util::GLOBAL_AUTO_ANALYZE_PROCESS_LIST.contains(id));
        // Go `store.CurrentVersion(kv.GlobalTxnScope)`.
        let version = tidb_kv::kv_storage::Oracle::get_timestamp(&opener)?;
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
            &tidb_kv::GLOBAL_INNER_TXN_START_TS,
        ))
    }
}

/// Go `domain.Domain` between `Init` and `Start`.
struct InitializedDomain<S: StoreClient> {
    factory: Arc<Domain>,
    ddl: Arc<RealClusterDdl<S>>,
    ddl_session_pool: Arc<crate::ddl_session_pool::NodeDdlSessionPool>,
    schema_version: i64,
    reloader: tidb_infoschema_issyncer::catalog_watch::Syncer,
    schema_sync_ack: tidb_ddl::schema_sync::SchemaSyncAck,
    min_job_id_refresher: Arc<tidb_ddl_systable::MinJobIdRefresher>,
    server_identity: Option<Arc<tidb_domain::server_id::ServerIdAuthority>>,
    server_id: Arc<dyn Fn() -> u64 + Send + Sync>,
    server_info: Arc<Syncer>,
    server_info_runner: SyncerRunner,
    global_config_keeper: crate::domain::global_config_sync::GlobalConfigKeeper,
    resource_groups: ResourceGroups<S>,
}

/// Go `NewDomain`, `Domain.Init` and `Domain.Start(startMode)`.
///
/// # Errors
///
/// The catalog did not load, a registration did not reach etcd, or a loop
/// did not start.
pub fn new_domain<S>(
    options: &DomainOptions<'_, S>,
    start_mode: tidb_ddl::StartMode,
) -> Result<StartedDomain<S>, RunConfiguredNodeError>
where
    S: StoreClient + ResourceGroupProvider + 'static,
{
    let (domain, cluster_topology) = init(options)?;
    start(options, start_diagnostic(domain)?, cluster_topology, start_mode)
}

/// Go `NewDomain`, `Domain.Init` and `Domain.StartDiagnostic`.
///
/// # Errors
///
/// [`new_domain`]'s.
pub fn new_diagnostic_domain<S>(options: &DomainOptions<'_, S>) -> Result<StartedDomain<S>, RunConfiguredNodeError>
where
    S: StoreClient + ResourceGroupProvider + 'static,
{
    start_diagnostic(init(options)?.0)
}

type Initialized<S> = (InitializedDomain<S>, Arc<tidb_domain::cluster_topology::ClusterTopology>);

/// Go `NewDomain` and `Domain.Init`.
fn init<S>(options: &DomainOptions<'_, S>) -> Result<Initialized<S>, RunConfiguredNodeError>
where
    S: StoreClient + ResourceGroupProvider + 'static,
{
    let DomainOptions { config, users, opener, etcd, txn_timeout, .. } = options;
    let txn_timeout = *txn_timeout;
    let store = opener.store();
    let (startup, startup_lease_grant_ts) =
        tidb_infoschema_issyncer::real_tikv_catalog::load_catalog_from_cluster_at(opener)
            .map_err(engine_error)?;
    let schema_version = startup.schema_meta_version();
    // One registry for the whole domain, so every connection inserting into
    // a table allocates from the one range this node reserved; the DDL
    // owner's and the statistics writers' `mysql.*` rows and the reload's
    // rebases use it too.
    let node_auto_ids: Arc<dyn tidb_table::table_from_meta::TableAutoIds> = Arc::new(
        tidb_domain_core::cluster_auto_id_seam::ClusterTableAutoIds::new(opener.clone())
            .with_service(Arc::clone(&options.auto_id_service)),
    );
    let (catalog, reloader, schema_validator) = crate::domain::real_tikv_node::spawn_catalog_reloader(
        startup,
        startup_lease_grant_ts,
        opener.clone(),
        config.schema_lease,
        Arc::clone(&node_auto_ids),
    )
    .map_err(engine_error)?;
    let stats = crate::domain::real_tikv_node::new_node_stats().map_err(engine_error)?;
    // Go acquires a server ID only with an etcd client; a standalone node's
    // is `serverIDForStandalone`.
    let server_identity = (config.global_config.enable_global_kill && etcd.is_some()).then(|| {
        tidb_domain::server_id::ServerIdAuthority::new(
            etcd.clone(),
            config.global_config.enable_32bits_connection_id,
        )
    });
    let server_id: Arc<dyn Fn() -> u64 + Send + Sync> = match &server_identity {
        Some(identity) => {
            let identity = Arc::clone(identity);
            Arc::new(move || identity.id())
        }
        None => Arc::new(|| 0),
    };
    let server_info =
        global_info_syncer_init(options, server_identity.is_some().then(|| Arc::clone(&server_id)));
    let id = server_info.get_local_server_info().static_info.id.clone();
    // Serving without the first publication would hide the node, and its GC
    // protection, from the cluster.
    let server_info_runner = SyncerRunner::init(Arc::clone(&server_info)).map_err(engine_error)?;
    // After fetching the server ID.
    let resource_groups = ResourceGroups {
        controller: crate::domain::resource_groups_controller::init_resource_groups_controller(
            store,
            server_id(),
            Arc::clone(&options.resource_group_provider),
        )?,
        store: store.clone(),
    };
    let cluster_topology = Arc::new(tidb_domain::cluster_topology::ClusterTopology::new(
        Arc::clone(&server_info),
        Some(Arc::clone(&options.discovery)),
    ));
    let global_config_keeper =
        crate::domain::global_config_sync::GlobalConfigKeeper::new(options.global_config_pd.clone());

    // The schema-version syncer -- etcd's, or Go's `NewMemSyncer` -- and the
    // MDL check that acknowledges a job once no transaction here holds its
    // tables at an older version.
    let schema_pins = Arc::new(tidb_ddl::schema_sync::SchemaPinRegistry::default());
    let min_job_id_refresher = Arc::new(tidb_ddl_systable::MinJobIdRefresher::new());
    let ddl_session_pool = Arc::new(if options.support_delete_range {
        crate::ddl_session_pool::NodeDdlSessionPool::default()
    } else {
        crate::ddl_session_pool::NodeDdlSessionPool::mock_storage()
    });
    let schema_sync_ack =
        tidb_ddl::schema_sync::SchemaSyncAck::initialize(etcd.clone(), id.clone(), Arc::clone(&server_info))
            .map_err(|error| engine_error(format!("initialize schema-version syncer failed: {error}")))?;
    let cluster_ddl = Arc::new(
        RealClusterDdl::new(
            opener.clone(),
            Arc::clone(&catalog),
            txn_timeout,
            etcd.clone(),
            Arc::clone(&server_info),
            Some(schema_sync_ack.syncer()),
            Arc::clone(&schema_validator),
            Arc::clone(&min_job_id_refresher),
            Arc::clone(&ddl_session_pool) as _,
            Arc::clone(&node_auto_ids),
        )
        .with_auto_ids(Arc::clone(&options.auto_id_service))
        .with_region_store(Arc::clone(&options.region_store)),
    );
    register_switch_mdl(&cluster_ddl, &users.global_vars());
    // Go `copr.MPPClient` over the store.
    let mpp_client: Arc<dyn tidb_kv::MppClient> = {
        let catalog = Arc::clone(&catalog);
        Arc::new(tidb_copr::mpp_client::MPPClient::new(store.clone(), move || {
            catalog.get_latest().schema_meta_version()
        }))
    };
    let mut factory = Domain::new(
        Arc::new(RealClusterTransactions::new(opener.clone(), txn_timeout)),
        Arc::clone(&cluster_ddl) as _,
        Arc::clone(&catalog),
        users.accounts(),
        users.global_vars(),
        Arc::clone(&stats),
        config.stats_lease.slow_save_interval(),
        node_auto_ids,
        crate::domain::cluster_session_node::open_pool_session,
    )
    .with_global_config_syncer(global_config_keeper.syncer())
    .with_mpp_client(mpp_client)
    .with_kv_client(options.opener.copr_store().get_client())
    .with_region_store(Arc::clone(&options.region_store))
    .with_server_info(Arc::clone(&server_info))
    .with_connection_ids(tidb_domain_core::connection_ids::new_connection_id_allocator(
        &config.global_config,
        server_identity.clone(),
    ))
    .with_server_identity(server_identity.clone())
    .with_cluster_topology(Arc::clone(&cluster_topology))
    .with_stats_owner(new_owner_manager(
        options,
        id,
        crate::domain::cluster_session_node::STATS_OWNER_PROMPT,
        crate::domain::cluster_session_node::STATS_OWNER_KEY,
    ))
    .with_schema_pins(schema_pins)
    .with_schema_validator(schema_validator);
    if let Some(storage) = &options.spill_storage {
        factory = factory.with_spill_storage(Arc::clone(storage));
    }
    if let Some(arbitrator) = &options.memory_arbitrator {
        factory = factory.with_mem_arbitrator(Arc::clone(arbitrator));
    }
    factory.install_store_keyspace(store.get_keyspace().to_owned());
    if let Some(client) = &options.unprefixed_etcd {
        factory.install_unprefixed_etcd_client(Arc::clone(client));
    }
    if let Some(client) = etcd {
        factory.install_etcd_client(Arc::clone(client));
    }
    factory.install_store(Arc::new(opener.clone()), Arc::clone(&ddl_session_pool) as _);
    let factory = factory.shared();
    if options.cross_keyspaces {
        crate::domain::cross_ks::install_cross_ks_runtime_factory(&factory, config).map_err(engine_error)?;
    }
    crate::domain::cluster_session_node::NodeServices::default()
    .with_cluster_peer_client(Arc::new(tidb_executor::cluster_peer::ClusterPeerClient::new(store.clone())))
    .with_cluster_config_client(Arc::new(
        tidb_executor::cluster_config::ClusterConfigClient::new(&config.cluster_security).map_err(engine_error)?,
    ))
    .with_cluster_diagnostics_client(Arc::new(
        tidb_executor::cluster_diagnostics::ClusterDiagnosticsClient::new(&config.cluster_security)
            .map_err(engine_error)?,
    ))
    .bind(&factory);
    crate::domain::resource_groups_controller::new_runaway_manager(
        &factory,
        &resource_groups.store,
        &resource_groups.controller,
    );
    crate::domain::real_tikv_node::new_privilege_handle(options.users, factory.advanced_sys_session_pool());

    let domain = InitializedDomain {
        factory,
        ddl: cluster_ddl,
        ddl_session_pool,
        schema_version,
        reloader,
        schema_sync_ack,
        min_job_id_refresher,
        server_identity,
        server_id,
        server_info,
        server_info_runner,
        global_config_keeper,
        resource_groups,
    };
    Ok((domain, cluster_topology))
}

/// Go `Domain.StartDiagnostic`: query services without DDL execution or
/// system-table maintenance. The server-ID lease stays active.
fn start_diagnostic<S>(domain: InitializedDomain<S>) -> Result<StartedDomain<S>, RunConfiguredNodeError>
where
    S: StoreClient + ResourceGroupProvider + 'static,
{
    let InitializedDomain {
        factory,
        ddl,
        ddl_session_pool,
        schema_version,
        reloader,
        schema_sync_ack,
        min_job_id_refresher,
        server_identity,
        server_id,
        server_info,
        server_info_runner,
        global_config_keeper,
        resource_groups,
    } = domain;
    let server_id_keeper = server_identity
        .map(|identity| tidb_domain::server_id::ServerIdKeeper::start(identity, server_info, Default::default()))
        .transpose()
        .map_err(engine_error)?;
    // The pool's sessions are the node's: what uses them starts once the
    // pool is bound.
    ddl_session_pool.bind(&factory);
    let schema_sync_ack = schema_sync_ack
        .start(
            Arc::clone(&factory.catalog),
            Arc::clone(&ddl_session_pool) as _,
            Arc::clone(&factory.schema_pins),
            min_job_id_refresher,
            Arc::clone(factory.schema_validator.as_ref().expect("Init installs the schema validator")),
            reloader.waker(),
            reloader.stats_source(),
            tidb_ddl::schema_sync::mdl_check_look_duration(),
        )
        .map_err(|error| engine_error(format!("start the MDL check loop failed: {error}")))?;
    Ok(StartedDomain {
        workers: DomainWorkers {
            replica_read_checker: None,
            log_backup_advancer: None,
            tiflash_replica_poll: None,
            global_config_keeper,
            reloader,
        },
        factory,
        ddl,
        ddl_session_pool,
        schema_version,
        server_id,
        resource_groups,
        leases: DomainLeases {
            _server_id_keeper: server_id_keeper,
            server_info_runner,
            schema_sync_ack,
        },
    })
}

/// The rest of Go `Domain.Start(startMode)`: what a diagnostic domain goes
/// without.
fn start<S>(
    options: &DomainOptions<'_, S>,
    mut domain: StartedDomain<S>,
    cluster_topology: Arc<tidb_domain::cluster_topology::ClusterTopology>,
    start_mode: tidb_ddl::StartMode,
) -> Result<StartedDomain<S>, RunConfiguredNodeError>
where
    S: StoreClient + ResourceGroupProvider + 'static,
{
    let StartedDomain { workers, factory, ddl, leases, .. } = &mut domain;
    if !options.support_delete_range {
        ddl.new_del_range_manager().map_err(engine_error)?;
    }
    leases.schema_sync_ack.start_job_schema_ver_loop().map_err(engine_error)?;
    ddl.start(start_mode, options.config.run_ddl).map_err(engine_error)?;
    workers.tiflash_replica_poll = Some(
        tidb_ddl::tiflash_replica_manager::TiFlashPoller::new(Arc::clone(&factory.catalog), Arc::clone(ddl) as _)
            .spawn(),
    );
    leases.server_info_runner.start_loops().map_err(engine_error)?;
    leases
        .server_info_runner
        .start_min_start_ts_reporter(report_min_start_ts(options, factory))
        .map_err(engine_error)?;
    workers.global_config_keeper.start().map_err(engine_error)?;
    factory.start_runaway_loops();
    factory.start_ru_stats_writer(Arc::clone(&options.resource_group_provider));
    workers.replica_read_checker = Some(
        crate::domain::cluster_topology::ReplicaReadChecker::start(cluster_topology, options.users.global_vars())
            .map_err(engine_error)?,
    );
    Ok(domain)
}

/// The loops [`bootstrap_session_impl`] starts, stopped in declaration
/// order: a watch goes before the reloader it nudges.
pub struct SessionLoops {
    /// Go `updateStatsWorker` and its siblings.
    pub stats_maintenance: Option<tidb_domain_core::domain::stats_maintenance::StatsMaintenanceWorker>,
    _privilege_watcher: Option<tidb_pd_client::EtcdWatcher>,
    /// Go `LoadPrivilegeLoop`'s loop (`None` under `skip-grant-table`).
    _privilege_reloader:
        Option<tidb_infoschema_issyncer::reload_signal::ReloadLoop<tidb_domain_core::cluster_privileges::PrivilegeEvent>>,
    _sysvar_watcher: Option<tidb_pd_client::EtcdWatcher>,
    /// Go `LoadSysVarCacheLoop`.
    pub sysvar_reloader: tidb_infoschema_issyncer::reload_signal::ReloadLoop,
    /// Go `loadStatsWorker`.
    pub stats_reloader: tidb_infoschema_issyncer::reload_signal::ReloadLoop,
    /// Go `globalBindHandleWorkerLoop`, or a diagnostic domain's
    /// `loadBindingLoop`.
    _binding_loop: Option<tidb_domain_core::domain::DomainLoop>,
    /// Go `asyncLoadHistogram`.
    pub async_stats_loader: tidb_stats_handle_syncload::stats_watch::AsyncStatsLoader,
}

/// A cache's reload loop and the etcd watch that nudges it.
type WatchedLoop<L> = (L, Option<tidb_pd_client::EtcdWatcher>);

/// Go `LoadPrivilegeLoop` and `LoadSysVarCacheLoop` with their etcd watches.
#[allow(clippy::type_complexity)]
fn load_privileges_and_sysvars<S>(
    options: &DomainOptions<'_, S>,
    domain: &StartedDomain<S>,
) -> Result<
    (
        WatchedLoop<
            Option<
                tidb_infoschema_issyncer::reload_signal::ReloadLoop<
                    tidb_domain_core::cluster_privileges::PrivilegeEvent,
                >,
            >,
        >,
        WatchedLoop<tidb_infoschema_issyncer::reload_signal::ReloadLoop>,
    ),
    RunConfiguredNodeError,
>
where
    S: StoreClient + 'static,
{
    use crate::domain::real_tikv_node;
    let DomainOptions { config, users, etcd, .. } = options;
    let factory = &domain.factory;
    let privilege_reloader = real_tikv_node::load_privilege_loop(config, users, factory)?;
    let privilege_watcher = real_tikv_node::spawn_privilege_watch(
        etcd.as_deref(),
        privilege_reloader.as_ref(),
        Arc::clone(&domain.server_id),
    );
    // Each rebuild reads `mysql.global_variables` through the domain's
    // sessions; the first runs before this returns.
    let sysvar_reloader = tidb_domain_core::sysvar_cache::load_sys_var_cache_loop(
        users.global_vars(),
        factory.advanced_sys_session_pool(),
        real_tikv_node::sysvar_reload_interval(config.schema_lease),
    )
    .map_err(engine_error)?;
    let sysvar_watcher = real_tikv_node::spawn_sysvar_watch(etcd.as_deref(), Some(&sysvar_reloader));
    Ok(((privilege_reloader, privilege_watcher), (sysvar_reloader, sysvar_watcher)))
}

/// Go `bootstrapSessionImplDiagnostic` up to its domain: the metadata, the
/// system time zone and the collation mode of a store that another node
/// bootstrapped at version `ver`.
///
/// # Errors
///
/// The store could not be read, or is not bootstrapped.
pub fn load_bootstrapped_store<S: StoreClient>(
    opener: &TikvStorage<S>,
    ver: i64,
) -> Result<(), RunConfiguredNodeError> {
    tidb_logutil::bg_logger().info(
        "initialize diagnostic session without bootstrap or upgrade",
        &[tidb_log::Field::int("version", ver)],
    );
    crate::mysql_bootstrap::init_tidb_schema_cache_size(opener).map_err(engine_error)?;
    crate::upgrade_run::init_mdl_variable(opener, crate::upgrade_run::MdlInitPolicy::EnableOnNull)
        .map_err(engine_error)?;
    crate::domain::real_tikv_node::init_global_var_from_system_db(opener)
}

/// Go `bootstrapSessionImplDiagnostic` on its domain, whose allowlist is kept
/// apart from the normal bootstrap's so that a new step there does not run in
/// diagnostic mode. It must not write a system table or run a startup hook.
///
/// # Errors
///
/// A loop did not start, or a blacklist did not load.
pub fn bootstrap_session_impl_diagnostic<S>(
    options: &DomainOptions<'_, S>,
    domain: &StartedDomain<S>,
) -> Result<SessionLoops, RunConfiguredNodeError>
where
    S: StoreClient + 'static,
{
    let factory = &domain.factory;
    let (privilege, sysvar) = load_privileges_and_sysvars(options, domain)?;
    let binding_loop = factory.load_binding_loop().map_err(engine_error)?;
    crate::domain::cluster_session_node::load_pushdown_blacklists(factory).map_err(engine_error)?;
    // Go `LoadStatsDiagnostic`: only readers.
    let (stats_reloader, async_stats_loader) = crate::domain::real_tikv_node::spawn_node_stats(
        Arc::clone(factory.stats_handle().cache()),
        Arc::clone(&factory.catalog),
        options.config.stats_lease,
        factory.advanced_sys_session_pool(),
    )
    .map_err(engine_error)?;
    factory.attach_login_storage(options.users);
    Ok(SessionLoops {
        stats_maintenance: None,
        _privilege_watcher: privilege.1,
        _privilege_reloader: privilege.0,
        _sysvar_watcher: sysvar.1,
        sysvar_reloader: sysvar.0,
        stats_reloader,
        _binding_loop: binding_loop,
        async_stats_loader,
    })
}

/// Go `bootstrapSessionImpl` on the started serving domain, up to the loops a
/// test stack runs too; a server goes on with [`start_server_loops`].
///
/// # Errors
///
/// A loop did not start, or an extension's bootstrap failed.
pub fn bootstrap_session_impl<S>(
    options: &DomainOptions<'_, S>,
    domain: &StartedDomain<S>,
) -> Result<SessionLoops, RunConfiguredNodeError>
where
    S: StoreClient + 'static,
{
    use crate::domain::real_tikv_node;
    let DomainOptions { config, users, etcd, .. } = options;
    let factory = &domain.factory;
    crate::domain::cluster_session_node::install_auto_analyze_dispatcher(factory);
    let (privilege, sysvar) = load_privileges_and_sysvars(options, domain)?;
    // After the sysvar cache, which sizes the binding cache
    // (`tidb_mem_quota_binding_cache`).
    let global_bind_handle_worker_loop = factory
        .init_binding_handle(|prompt, owner_key| {
            let server_info = factory.server_info().expect("a started domain has its server info");
            new_owner_manager(options, server_info.get_local_server_info().static_info.id.clone(), prompt, owner_key)
        })
        .map_err(engine_error)?;
    let global_config = tidb_config::config_tree::config::get_global_config();
    if global_config.disaggregated_tiflash && !global_config.use_auto_scaler {
        // Weak: the loop must not hold the store past its close.
        let pd = Arc::downgrade(&options.opener.store().store().pd_client());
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
    crate::extensionimpl::bootstrap::bootstrap(Arc::new(tidb_sqlexec::BackgroundContext), factory)
        .map_err(engine_error)?;
    let (stats_reloader, async_stats_loader) = real_tikv_node::spawn_node_stats(
        Arc::clone(factory.stats_handle().cache()),
        Arc::clone(&factory.catalog),
        config.stats_lease,
        factory.advanced_sys_session_pool(),
    )
    .map_err(engine_error)?;
    // Go `UpdateTableStatsLoop`: the statistics owner, whose listener is the
    // DDL notifier that delivers DDL events to the stats handle, campaigns
    // when `tidb_enable_stats_owner` is on.
    factory
        .start_stats_owner(config.stats_lease)
        .map_err(|error| engine_error(format!("campaign stats owner failed: {error}")))?;
    let stats_maintenance = tidb_domain_core::domain::stats_maintenance::StatsMaintenanceWorker::start(
        factory,
        config.stats_lease,
        config.schema_lease,
        async_stats_loader.initialization(),
    )
    .map_err(engine_error)?;
    factory.attach_login_storage(users);
    factory.load_signing_cert_loop(
        &config.global_config.security.session_token_signing_cert,
        &config.global_config.security.session_token_signing_key,
    );
    Ok(SessionLoops {
        stats_maintenance,
        _privilege_watcher: privilege.1,
        _privilege_reloader: privilege.0,
        _sysvar_watcher: sysvar.1,
        sysvar_reloader: sysvar.0,
        stats_reloader,
        _binding_loop: global_bind_handle_worker_loop,
        async_stats_loader,
    })
}

/// The jobs [`start_server_loops`] starts, which Go `Domain.Close` stops
/// first.
pub struct ServerLoops {
    _ttl_job_manager: Option<tidb_domain_core::domain::ttl_owner::TtlJobManagerGuard>,
    _mv_service: tidb_domain_core::domain::mv_service::MvServiceGuard,
}

/// The rest of Go `bootstrapSessionImpl` before `InitDistTaskLoop`: the
/// loops a server runs and a test starts where it looks at one.
///
/// # Errors
///
/// A blacklist did not load, or the materialized-view service did not start.
pub fn start_server_loops(
    factory: &Arc<Domain>,
    stats_lease: tidb_domain_core::node_config::StatsLease,
) -> Result<ServerLoops, RunConfiguredNodeError> {
    use crate::domain::cluster_session_node;
    factory.start_stats_usage_workers(stats_lease);
    factory.start_auto_analyze_worker(stats_lease);
    factory.start_analyze_jobs_cleanup_worker(stats_lease);
    cluster_session_node::load_pushdown_blacklists(factory).map_err(engine_error)?;
    // There is no way to turn telemetry on with the global variable when the
    // configuration disables it.
    if tidb_config::config_tree::config::get_global_config().enable_telemetry {
        factory.telemetry_loop();
    }
    factory.setup_plan_replayer_handle();
    factory.start_plan_replayer_handle();
    factory.setup_dump_file_gc_checker();
    factory.dump_file_gc_checker_loop();
    cluster_session_node::bootstrap_sql_file(factory);
    factory.setup_extract_handle();
    factory.setup_workload_based_learning_worker();
    Ok(ServerLoops {
        _ttl_job_manager: factory.start_ttl_job_manager(),
        _mv_service: factory.start_mv_service().map_err(engine_error)?,
    })
}

/// Go `newDDL`'s `variable.SwitchMDL = d.SwitchMDL`: the `SetGlobal` of
/// `tidb_enable_metadata_lock` in this domain's cache.
pub(crate) fn register_switch_mdl<S: tidb_store_driver_txn::transaction::StoreClient>(
    ddl: &Arc<tidb_ddl::worker::RealClusterDdl<S>>,
    globals: &tidb_domain::global_sysvars::GlobalSysvars,
) {
    let ddl = Arc::downgrade(ddl);
    globals.register_set_global_hook(
        tidb_vardef::tidb_vars::TIDB_ENABLE_MDL,
        Arc::new(move |value: &str| {
            if let Some(ddl) = ddl.upgrade() {
                ddl.switch_mdl(tidb_vardef::option_values::tidb_opt_on(value))?;
            }
            Ok(())
        }),
    );
}
