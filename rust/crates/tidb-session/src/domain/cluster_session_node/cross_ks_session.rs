// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `session.createCrossKSSession` and `createSessionWithOpt` with a nil Domain.
use super::*;

/// Go `createSessionWithOpt`'s target store, infoschema and schema validator.
pub struct CrossKsSessionResources {
    /// Go `store.GetKeyspace`.
    pub keyspace: String,
    /// Go `SessionManager.coordinator`.
    pub coordinator: Arc<SchemaCoordinator>,
    /// Go `store` transaction interface.
    pub transactions: Arc<dyn ClusterTransactions>,
    /// Go `meta.NewReader`/`NewMutator` over the target store.
    pub meta_store: Arc<dyn tidb_meta::MetaStore>,
    /// Go `infoCache`, populated by `issyncer.NewCrossKSSyncer`.
    pub info_cache: Arc<InfoCache>,
    /// Go `schemaValidator` for the target keyspace.
    pub schema_validator: Arc<SchemaValidator>,
    /// Go `schemaCoordinator`'s related-table tracking.
    pub schema_pins: Arc<tidb_ddl::schema_sync::SchemaPinRegistry>,
    /// Go `store.GetClient`.
    pub kv_client: Option<Arc<dyn tidb_kv::Client>>,
    /// Go `store.GetMPPClient`.
    pub mpp_client: Option<Arc<dyn tidb_kv::MppClient>>,
    /// Go `Domain.GetKSGlobalVarAccessor`: the target keyspace's global
    /// variables.
    pub global_vars: Arc<tidb_domain_crossks::GlobalVarCache<dyn tidb_dxf_storage::SessionContext>>,
    /// The analyzer of the target store's tables with a statistics lease.
    pub new_analyzer:
        Box<dyn Fn(std::time::Duration) -> Arc<dyn tidb_executor::cluster_analyze_seam::ClusterAnalyze> + Send + Sync>,
}

/// Go `getCrossKSSessionFactory`'s `createCrossKSSession`: target sessions do
/// not retain a Domain.
pub fn create_cross_ks_session(
    current_keyspace: &str,
    target: Arc<CrossKsSessionResources>,
    connection_id: u64,
) -> Result<Session, MysqlError> {
    let transactions = target.transactions.clone();
    create_cross_ks_session_over(
        current_keyspace,
        target,
        connection_id,
        transactions,
        MutationBuffer::new(),
    )
}

/// [`create_cross_ks_session`] over the given transactions and buffer (Go:
/// a target session whose `kv.Transaction` is a DDL step's).
pub(crate) fn create_cross_ks_session_over(
    current_keyspace: &str,
    target: Arc<CrossKsSessionResources>,
    connection_id: u64,
    transactions: Arc<dyn ClusterTransactions>,
    buffer: MutationBuffer,
) -> Result<Session, MysqlError> {
    if current_keyspace == target.keyspace {
        return Err(MysqlError::unknown(
            "cannot create session for the same keyspace",
        ));
    }
    let slot = Arc::new(SwappableSnapshot::new());
    let handle: Arc<dyn ClusterSnapshot> = slot.clone();
    let mut storage = ClusterTableStorage::new(buffer.clone(), handle);
    if let Some(client) = &target.kv_client {
        storage = storage.with_client(client.clone());
    }
    if let Some(client) = &target.mpp_client {
        storage = storage.with_mpp_client(client.clone());
    }
    storage = storage.with_kv_storage(Arc::new(
        tidb_domain_core::cluster_transactions::ClusterKvStorage(transactions.clone()),
    ));
    let loaded = target.info_cache.get_latest();
    let validator = target.schema_validator.clone();
    let node = Box::new(NodeConn {
        domain: None,
        transactions: transactions.clone(),
        catalog: target.info_cache.clone(),
        cross_ks_store: Some(target.clone()),
        txn: TxnManager::new(
            transactions.clone(),
            Arc::new(NodeSchemaPins::new(target.schema_pins.clone())),
            connection_id,
            buffer.clone(),
        ),
        slot: slot.clone(),
        follower: catalog_follower::CatalogFollower::new(
            target.info_cache.clone(),
            loaded.schema_meta_version(),
            loaded.schema_ts(),
            loaded.skipped_tables().to_vec(),
        ),
        commit_hooks: std::sync::Arc::new({
            let shared = Arc::new(super::NodeCommitShared {
                schema_validator: Some(validator.clone()),
                schema_pins: target.schema_pins.clone(),
                connection_id,
                catalog: std::sync::OnceLock::new(),
                pin_slot: std::sync::OnceLock::new(),
            });
            move |session, schema_version| NodeCommitHooks::boxed(&shared, schema_version, || session.shared_catalog())
        }),
        buffer,
        connection_id,
        parked_local_infile: None,
        new_txn_in_stmt: None,
        store: None,
    });
    let mut session = Session::over_catalog(crate::SharedCatalog::new((*loaded).clone()), node);
    session.cross_ks = true;
    session.set_transaction_store(Box::new(storage));
    session.set_global_id_generator(Arc::new(ClusterGlobalIds {
        transactions: transactions.clone(),
        global_vars: target.global_vars.instance().clone(),
    }));
    session.enable_privilege_bypass();
    session.set_connection_id(connection_id);
    // The session's own process entry: a system process that KILL reaches
    // while the session is tracked as one.
    let process = tidb_sessmgr::ProcessRegistry::default()
        .register_internal(connection_id, session.current_database().to_owned());
    process.transaction_observer().use_external_owner();
    session.attach_process(connection_id, process);
    session.clear_connection_id();
    session.set_info_schema(loaded.clone());
    session.set_plan_cache_schema_version(loaded.schema_meta_version() as u64);
    session.set_global_vars_accessor(target.global_vars.clone());
    session.set_statement_txn_activator(Arc::new(move || slot.activate()));
    session.set_mdl_related_table_sink(Arc::new(schema_sync::ConnectionMdlSink::new(
        target.schema_pins.clone(),
        connection_id,
    )));
    session.set_min_safe_ts_provider(Arc::new(move |scope| transactions.min_safe_ts(scope)));
    let catalogs = target.info_cache.clone();
    session.set_cluster_schema_version_source(Arc::new(move || {
        catalogs.get_latest().schema_meta_version()
    }));
    super::sessions::init_pooled_session(&mut session)?;
    Ok(session)
}

/// Go `schemaCoordinator`: internal sessions currently borrowed from the pool.
#[derive(Default)]
pub struct SchemaCoordinator {
    sessions: Mutex<std::collections::HashSet<u64>>,
}
impl SchemaCoordinator {
    /// Go `schemaCoordinator.StoreInternalSession`.
    pub fn store_internal_session(&self, id: u64) {
        self.sessions.lock().unwrap().insert(id);
    }
    /// Go `schemaCoordinator.DeleteInternalSession`.
    pub fn delete_internal_session(&self, id: u64) {
        self.sessions.lock().unwrap().remove(&id);
    }
    /// Go `schemaCoordinator.ContainsInternalSession`.
    pub fn contains_internal_session(&self, id: u64) -> bool {
        self.sessions.lock().unwrap().contains(&id)
    }
    /// Go `schemaCoordinator.InternalSessionCount`.
    pub fn internal_session_count(&self) -> usize {
        self.sessions.lock().unwrap().len()
    }
}

/// Go `ksSessFactoryGetter` and `crossKSSessPoolSize` over domain-free sessions.
pub fn new_cross_ks_session_pool(
    current_keyspace: String,
    target: Arc<CrossKsSessionResources>,
) -> Arc<tidb_syssession::AdvancedSessionPool<dyn tidb_dxf_storage::SessionContext>> {
    let ids = std::sync::atomic::AtomicU64::new(1);
    let global_vars = target.global_vars.clone();
    let pool = Arc::new(tidb_syssession::AdvancedSessionPool::new(5, move || {
        let id = ids.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let session = create_cross_ks_session(&current_keyspace, target.clone(), id)
            .map_err(|error| tidb_syssession::SysSessionError::new(error.message))?;
        Ok(Arc::new(super::sessions::ClusterStatsSessionContext::new(
            session,
        )) as Arc<dyn tidb_dxf_storage::SessionContext>)
    }));
    let sessions: Arc<dyn tidb_syssession::Pool<dyn tidb_dxf_storage::SessionContext>> = pool.clone();
    global_vars.set_pool(Arc::downgrade(&sessions));
    pool
}
