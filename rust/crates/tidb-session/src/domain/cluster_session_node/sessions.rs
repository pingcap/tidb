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

//! The sessions this node's domain runs on, which Go's `session` package
//! creates for it: `CreateSession` over the store (`open_session`,
//! `open_storage_session`), the system and statistics sessions its pools hand
//! out (Go `sysSessionPool`'s factory), the workload repository's sessions
//! and the internal binding writer.

use super::*;

/// Go `session.CreateSession` and `createSessionWithOpt` over the domain: the sessions the session package opens on it.
pub trait DomainSessions {
    /// What every connection's session gets once it is opened, whoever opens
    /// it (Go `createSessionWithOpt`): its connection id, its process-list
    /// entry, the privilege cache, the domain's services and the
    /// global-binding writer.
    fn attach_connection(
        &self,
        session: &mut Session,
        connection_id: u64,
        process: tidb_sessmgr::ProcessGuard,
    );

    /// Go `Domain.SysSessionPool().Get()` for one internal statement: a
    /// session over this node with the internal identity, whose SQL an
    /// account executor runs in its own transaction.
    fn open_system_session(&self) -> Result<Session, MysqlError>;

    /// [`Self::open_system_session`] whose transactions come from
    /// `transactions` and whose writes stage into `buffer`: Go's DDL worker
    /// session, whose transaction is the job step's own (`w.sess`).
    fn open_system_session_over(
        &self,
        transactions: Arc<dyn ClusterTransactions>,
        buffer: MutationBuffer,
    ) -> Result<Session, MysqlError>;

    /// Opens a session in `context` on this domain.
    fn open_session(&self, context: SessionContext) -> Result<Session, MysqlError>;

    /// [`Self::open_session`] over the given transactions and buffer.
    fn open_session_over(
        &self,
        context: SessionContext,
        transactions: Arc<dyn ClusterTransactions>,
        buffer: MutationBuffer,
    ) -> Result<Session, MysqlError>;

    /// A session over this node's storage for internal work: no
    /// authentication identity, process-list entry or user transaction.
    fn open_storage_session(&self, connection_id: u64) -> Result<Session, MysqlError>;

    /// [`Self::open_storage_session`] over the given transactions and
    /// buffer (Go: a session whose `kv.Transaction` is someone else's).
    fn open_storage_session_over(
        &self,
        connection_id: u64,
        transactions: Arc<dyn ClusterTransactions>,
        buffer: MutationBuffer,
    ) -> Result<Session, MysqlError>;
}

impl DomainSessions for Domain {
    fn attach_connection(
        &self,
        session: &mut Session,
        connection_id: u64,
        process: tidb_sessmgr::ProcessGuard,
    ) {
        session.set_connection_id(connection_id);
        process.transaction_observer().use_external_owner();
        session.attach_process(connection_id, process);
        session.attach_privileges(self.privileges.clone());
        session.install_domain_services(crate::domain_services::DomainServices {
            ddl: Arc::new(ClusterDdlService {
                ddl: Arc::clone(&self.ddl),
                domain: self.binding_session_factory.clone(),
            }),
            accounts: Arc::new(ClusterAccountService {
                accounts: Arc::clone(&self.accounts),
                factory: self.binding_session_factory.clone(),
            }),
            sysvars: Arc::new(ClusterSysvarService {
                writer: Arc::clone(&self.sysvars),
                domain: self.binding_session_factory.clone(),
            }),
            analyze: super::statistics::analyze_handle(self),
            stats: super::statistics::stats_statement_service(self),
            domain: self.binding_session_factory.clone(),
        });
        // Go `GetBindingHandle(sctx)` reads the domain's handle at match time:
        // a session opened while the domain initializes (bootstrap, pooled
        // system sessions) matches no global binding until it exists.
        session.set_global_binding_slot(self.binding_handle_slot());
        if let Some(bindings) = self.binding_handle() {
            session.set_global_binding_writer(Arc::new(InternalBindingWriter {
                factory: self.binding_session_factory.clone(),
                bindings: Arc::clone(bindings),
            }));
        }
    }

    fn open_system_session(&self) -> Result<Session, MysqlError> {
        self.open_system_session_over(Arc::clone(&self.transactions), MutationBuffer::new())
    }

    fn open_system_session_over(
        &self,
        transactions: Arc<dyn ClusterTransactions>,
        buffer: MutationBuffer,
    ) -> Result<Session, MysqlError> {
        use std::sync::atomic::{AtomicU64, Ordering};
        // Apart from client connections and the advanced pool's range.
        static NEXT_SYSTEM_CONNECTION_ID: AtomicU64 = AtomicU64::new(1_u64 << 62);
        let connection_id = NEXT_SYSTEM_CONNECTION_ID.fetch_add(1, Ordering::Relaxed);
        let mut session = self.open_session_over(SessionContext::internal(connection_id), transactions, buffer)?;
        init_pooled_session(&mut session)?;
        Ok(session)
    }

    fn open_session(&self, context: SessionContext) -> Result<Session, MysqlError> {
        self.open_session_over(context, Arc::clone(&self.transactions), MutationBuffer::new())
    }

    fn open_session_over(
        &self,
        context: SessionContext,
        transactions: Arc<dyn ClusterTransactions>,
        buffer: MutationBuffer,
    ) -> Result<Session, MysqlError> {
        let mut opened = self.open_storage_session_over(context.connection_id, transactions, buffer)?;
        let session = &mut opened;
        let identity = &context.identity;
        session.set_restricted_sql(identity.is_internal());
        // Go's internal sessions have no `SessionVars.User`.
        if !identity.is_internal() {
            session.set_user(tidb_parser::auth::UserIdentity::authenticated(
                identity.username(),
                &context.peer_addr.host(),
                identity.username(),
                identity.host(),
            ));
        }
        session.set_client_capability(context.client_capability);
        session.set_tls_state(context.tls_state.clone());
        session.set_auth_plugin(identity.auth_plugin());
        session.set_compression_level(context.compression_level);
        session.set_compression_algorithm(context.compression_algorithm);
        if identity.in_sandbox_mode() {
            session.enable_sandbox_mode();
        }
        if identity.privilege_bypassed() {
            session.enable_privilege_bypass();
        }
        // Go's Domain-internal sessions never enter the server's client
        // list (`Server.clients` holds connections, the sys-session pool is
        // separate), so they never appear in SHOW PROCESSLIST. Registering
        // them here leaked every pooled internal session as a permanent
        // `Sleep` row.
        let guard = if identity.is_internal() {
            self.processes
                .register_internal(context.connection_id, session.current_database().to_owned())
        } else {
            self.processes.register(
                context.connection_id,
                identity.username().to_owned(),
                context.peer_addr.process_host(),
                session.current_database().to_owned(),
                Some(Arc::new(ConnectionKillTarget::new(
                    context.cancellation.clone(),
                    context.close.clone(),
                ))),
            )
        };
        // Go `Server.GetClientCapabilityList` reads `clientConn.capability`
        // of every client with a session.
        self.processes
            .set_client_capability(context.connection_id, context.client_capability);
        // Go `Server.GetConAttrs` matches `clientConn.peerHost`.
        self.processes.set_peer_host(context.connection_id, context.peer_addr.host());
        // Go `Server.GetStatusVars` reads `clientConn.getTLSState()`.
        if let Some(state) = &context.tls_state {
            self.processes.set_tls_status(
                context.connection_id,
                tidb_tls::cipher_suite_name(state.cipher_suite).to_owned(),
                tidb_tls::version_name(state.version),
            );
        }
        self.attach_connection(session, context.connection_id, guard);
        if identity.is_internal() {
            session.clear_connection_id();
        }
        Ok(opened)
    }

    // No authentication identity, process-list entry, or user transaction is
    // copied into internal storage work. Its MDL holds nest in the caller's
    // connection scope, while its storage and transaction are independent.
    fn open_storage_session(&self, connection_id: u64) -> Result<Session, MysqlError> {
        self.open_storage_session_over(connection_id, Arc::clone(&self.transactions), MutationBuffer::new())
    }

    fn open_storage_session_over(
        &self,
        connection_id: u64,
        transactions: Arc<dyn ClusterTransactions>,
        buffer: MutationBuffer,
    ) -> Result<Session, MysqlError> {
        let transactions = transactions.for_session().unwrap_or(transactions);
        // The connection's own snapshot slot and staged writes: one session,
        // one transaction, exactly as Go's session owns one `kv.Transaction`.
        // Go's `GetSnapshotWithStmtReadTS` beside the for-update snapshot:
        // a statement's non-locking readers read at its read timestamp.
        let read_slot = Arc::new(SwappableSnapshot::new());
        let slot = Arc::new(SwappableSnapshot::with_read_view(Arc::clone(&read_slot)));
        let handle: Arc<dyn ClusterSnapshot> = Arc::clone(&slot) as _;
        let mut storage = ClusterTableStorage::new(buffer.clone(), handle).with_read_view_slot(read_slot);
        if let Some(mpp) = self.mpp_client.as_ref() {
            storage = storage.with_mpp_client(Arc::clone(mpp));
        }
        if let Some(client) = self.kv_client.as_ref() {
            storage = storage.with_client(Arc::clone(client));
        }
        storage = storage.with_kv_storage(Arc::new(
            tidb_domain_core::cluster_transactions::ClusterKvStorage(Arc::clone(&self.transactions)),
        ));
        // Go's one infoschema per schema version: the node builds it once
        // and every session takes a clone.
        let loaded = self.catalog.get_latest();
        let statistics_loading = ClusterStatisticsLoading {
            view: Arc::clone(&self.statistics_view),
            loader: Arc::new(ClusterStatisticsItemLoader {
                domain: self.binding_session_factory.clone(),
                catalog: Arc::clone(&self.catalog),
                stats: Arc::clone(&self.stats),
                global_vars: self.global_vars.clone(),
            }),
            workers: Arc::clone(
                self.stats_load_workers
                    .get_or_init(tidb_stats_handle_syncload::sync_load::StatisticsLoadWorkers::new),
            ),
        };
        let stats_handle = statistics_loading.handle();
        // Go `session` owns its store half from birth.
        let node = Box::new(NodeConn {
            domain: Some(self
                .binding_session_factory
                .upgrade()
                .expect("a domain opens sessions from behind its shared Arc")),
            transactions: Arc::clone(&transactions),
            catalog: Arc::clone(&self.catalog),
            cross_ks_store: None,
            txn: TxnManager::new(
                transactions,
                Arc::new(NodeSchemaPins::new(Arc::clone(&self.schema_pins))),
                connection_id,
                buffer.clone(),
            ),
            slot: Arc::clone(&slot),
            follower: catalog_follower::CatalogFollower::new(
                Arc::clone(&self.catalog),
                loaded.schema_meta_version(),
                loaded.skipped_tables().to_vec(),
            ),
            commit_hooks: Arc::new({
                let shared = Arc::new(super::NodeCommitShared {
                    schema_validator: self.schema_validator.clone(),
                    schema_pins: Arc::clone(&self.schema_pins),
                    connection_id,
                    catalog: std::sync::OnceLock::new(),
                    pin_slot: std::sync::OnceLock::new(),
                });
                move |session, schema_version| NodeCommitHooks::boxed(&shared, schema_version, || session.shared_catalog())
            }),
            buffer: buffer.clone(),
            connection_id: connection_id,
            parked_local_infile: None,
            new_txn_in_stmt: None,
            store: None,
        });
        let mut session = Session::over_catalog(crate::SharedCatalog::new((*loaded).clone()), node);
        session.set_transaction_store(Box::new(storage.clone()));
        // Go reads TIDB_TRX for internal work through the domain's session
        // manager (`InfoSyncer().GetSessionManager()`; `CLUSTER_TIDB_TRX`
        // through the server's): the database read-only drain needs it.
        session.set_domain_process_registry(self.processes.clone());
        session.set_stats_handle(stats_handle);
        session.set_global_binding_slot(self.binding_handle_slot());
        session.set_global_id_generator(Arc::new(ClusterGlobalIds {
            transactions: Arc::clone(&self.transactions),
            global_vars: self.global_vars.clone(),
        }));
        if let Some(regions) = &self.region_store {
            session.set_region_store(Arc::clone(regions));
        }
        session.set_restricted_sql(true);
        {
            // Go `Txn(true)`: asking the bound statement snapshot for its
            // timestamp is its activation, which publishes the statement's
            // start ts (`StatementReadTs`).
            let activation_slot = Arc::clone(&slot);
            session.set_statement_txn_activator(Arc::new(move || activation_slot.activate()));
        }
        {
            let transactions = Arc::clone(&self.transactions);
            let historical_catalog = Arc::clone(&self.catalog);
            let historical_storage = storage.snapshot_only();
            let historical_slot = Arc::clone(&slot);
            let auto_ids = Arc::clone(&self.auto_ids);
            let cached_table_session: Arc<tidb_domain_core::cluster_session::CachedTableSessionFactory> =
                Arc::from(self.cached_table_session_factory());
            let globals = self.global_vars.clone();
            // Go plans a stale read from the domain's current statistics.
            let statistics_view = Arc::clone(&self.statistics_view);
            session.set_historical_read_provider(Arc::new(move |ts, resource_group, schema| {
                let hold = Arc::new(tidb_kv::ACTIVE_START_TS.hold(ts));
                let snapshot = transactions
                    .open_snapshot_at(ts, resource_group)
                    .map_err(tidb_driver_error::DriverError::unsupported)?;
                let (catalog, snapshot) = if let Some(schema) = schema {
                    (schema.clone(), snapshot)
                } else {
                    let mut metadata = SnapshotMetaSnapshot::new(snapshot);
                    let capacity = globals
                        .get("tidb_schema_version_cache_limit")
                        .ok()
                        .and_then(|value| value.parse::<usize>().ok())
                        .unwrap_or(16);
                    let loaded = historical_catalog.load_with_ts(&mut metadata, capacity);
                    tidb_metrics::domain::LOAD_SCHEMA_COUNTER_SNAPSHOT.inc();
                    let loaded = loaded.map_err(historical_catalog_error)?;
                    let built = cluster_session_catalog_with_templates(
                        &loaded,
                        Some(Arc::clone(&statistics_view)),
                        auto_ids.as_ref(),
                        None,
                        Some(cached_table_session.as_ref()),
                    );
                    (built.catalog, metadata.into_snapshot())
                };
                // SET retains schema only; each read binds its own native snapshot.
                drop(
                    historical_slot

                        .bind(snapshot),
                );
                Ok(crate::HistoricalRead {
                    catalog,
                    store: Box::new(historical_storage.clone()),
                    timestamp_hold: hold,
                })
            }));
        }
        {
            let transactions = Arc::clone(&self.transactions);
            let catalogs = Arc::clone(&self.catalog);
            let auto_ids = Arc::clone(&self.auto_ids);
            let cached_table_session: Arc<tidb_domain_core::cluster_session::CachedTableSessionFactory> =
                Arc::from(self.cached_table_session_factory());
            let globals = self.global_vars.clone();
            let statistics_view = Arc::clone(&self.statistics_view);
            let restricted_sql = Arc::new(NodeRestrictedSql::of_issuer(
                self.binding_session_factory.clone(),
                session.restricted_sql_issuer(),
            ));
            session.set_restricted_sql_executor(Arc::clone(&restricted_sql) as _);
            let safe_ts_transactions = Arc::clone(&transactions);
            session.set_min_safe_ts_provider(Arc::new(move |txn_scope| {
                safe_ts_transactions.min_safe_ts(txn_scope)
            }));
            let stale_ts_transactions = Arc::clone(&transactions);
            session.set_stale_timestamp_provider(Arc::new(move || stale_ts_transactions.stale_timestamp()));
            session.set_snapshot_schema_provider(Arc::new(move |ts, resource_group, validate| {
                let _hold = tidb_kv::ACTIVE_START_TS.hold(ts);
                let snapshot = transactions
                    .open_snapshot_at(ts, resource_group)
                    .map_err(tidb_driver_error::DriverError::unsupported)?;
                if validate {
                    crate::gcutil::validate_snapshot(restricted_sql.as_ref(), ts)?;
                }
                load_snapshot_catalog(
                    snapshot,
                    &catalogs,
                    &globals,
                    &statistics_view,
                    auto_ids.as_ref(),
                    cached_table_session.as_ref(),
                )
            }));
        }
        let services = super::node_services(self);
        session.set_plan_cache_invalidation(Arc::clone(&services.plan_cache_invalidation));
        session.set_plan_cache_schema_version(loaded.schema_meta_version() as u64);
        session.set_info_schema(Arc::clone(&loaded));
        let accounts = Arc::clone(&self.accounts);
        session.set_privilege_change_notifier(Arc::new(move || {
            accounts
                .notify_all_privileges_changed()
                .map_err(tidb_driver_error::DriverError::from)
        }));
        if let Some(syncer) = &self.global_config_syncer {
            session.set_global_config_syncer(Arc::clone(syncer));
        }
        session.set_index_usage_collector(self.stats_usage.index_usage_collector());
        if self
            .stats_usage_workers
            .get()
            .is_some_and(|workers| workers.flush_on_exit)
            && tidb_config::config_tree::config::get_global_config().enable_collect_execution_info
        {
            session.set_session_index_usage_collector(
                self.stats_usage.new_session_index_usage_collector(),
            );
        }
        session.set_stats_collector(self.stats_usage.new_session_stats_item());
        session.attach_pushdown_blacklists(self.pushdown_blacklists.clone());
        session.set_data_lock_waits_provider(self.data_lock_waits.clone());
        session.set_tiflash_client(Arc::new(
            tidb_domain_core::domain::ClusterTiFlashClient {
                transactions: Arc::clone(&self.transactions),
            },
        ));
        session.set_column_stats_usage_provider(Arc::new(ClusterColumnStatsUsageProvider {
            domain: self.binding_session_factory.clone(),
        }));
        session.set_approximate_table_count_provider(
            Arc::clone(&self.approximate_table_counts) as Arc<_>,
        );
        session.set_analyze_status_provider(Arc::new(ClusterAnalyzeStatusProvider {
            domain: self.binding_session_factory.clone(),
            approximate_counts: Arc::clone(&self.approximate_table_counts),
        }));
        session.set_table_storage_stats_provider(Arc::new(ClusterTableStorageStatsProvider {
            domain: self.binding_session_factory.clone(),
        }));
        if let Some(owner) = self.ddl.owner_manager() {
            session.set_ddl_owner_manager(owner);
        }
        if let Some(store) = self.ddl_job_history_store.get() {
            session.set_ddl_job_history_store(Arc::clone(store));
        }
        // Go `session.GetAdvisoryLock`: each lock is an internal session of
        // the domain.
        session.set_advisory_lock_service(Arc::new(
            super::advisory_locks::SessionAdvisoryLockService {
                domain: self.binding_session_factory.clone(),
            },
        ));
        if let Some(syncer) = self.server_info.as_ref() {
            session.set_server_info_syncer(Arc::clone(syncer));
        }
        if let Some(client) = &services.cluster_peer {
            session.set_cluster_peer_client(Arc::clone(client));
        }
        if let Some(client) = &services.cluster_config {
            session.set_cluster_config_client(Arc::clone(client));
        }
        if let Some(client) = &services.cluster_diagnostics {
            session.set_cluster_diagnostics_client(Arc::clone(client));
        }
        if let Some(topology) = &self.cluster_topology {
            session.set_cluster_topology(Arc::clone(topology));
        }
        // `ADMIN SHOW DDL` reports the version this node currently follows,
        // which moves as the reloader picks up peers' changes -- so it is
        // read at statement time rather than captured when the session opens.
        let catalog_versions = Arc::clone(&self.catalog);
        session.set_cluster_schema_version_source(Arc::new(move || {
            catalog_versions.latest_schema_meta_version()
        }));
        session.set_latest_info_schema(Arc::new(NodeLatestInfoSchema {
            catalog: Arc::clone(&self.catalog),
            auto_ids: Arc::clone(&self.auto_ids),
            cached_table_session: Arc::from(self.cached_table_session_factory()),
        }));
        // Go `preprocess.go:2270` writes each bound table into the
        // transaction's `GetRelatedTableForMDL` map; here the driver session
        // reports it into the node's pin registry, which is what the
        // schema-sync acknowledger's per-table gate reads
        // (`RemoveLockDDLJobs`'s check, in `schema_sync.rs`).
        session.set_mdl_related_table_sink(Arc::new(schema_sync::ConnectionMdlSink::new(
            Arc::clone(&self.schema_pins),
            connection_id,
        )));
        if let Some(take_snapshot) = self.take_snapshot.get() {
            session.set_take_snapshot(Arc::clone(take_snapshot));
        }
        if let Some(spill_storage) = self.spill_storage.as_ref() {
            session.set_spill_storage(Arc::clone(spill_storage));
        }
        if let Some(arbitrator) = self.mem_arbitrator.as_ref() {
            session.set_mem_arbitrator(Arc::clone(arbitrator));
        }
        let expensive_query = self.expensive_query_handle();
        session.set_oom_log_hook(Arc::new(move |conn_id| {
            expensive_query.log_on_query_exceed_mem_quota(conn_id);
        }));

        session.set_global_vars_accessor(Arc::new(self.global_vars.clone()));
        Ok(session)
    }
}


/// Go `GetSnapshotInfoSchema`'s failure as the statement sees it: a meta
/// read's storage error with a SQL identity (`ErrTxnAbortedByGC` for a
/// timestamp behind the txn safe point) is returned unwrapped.
pub(crate) fn historical_catalog_error(
    error: tidb_infoschema::cluster_catalog::ClusterCatalogError,
) -> tidb_driver_error::DriverError {
    match error {
        tidb_infoschema::cluster_catalog::ClusterCatalogError::Sql(error) => {
            tidb_driver_error::DriverError::Mysql(error)
        }
        other => tidb_driver_error::DriverError::unsupported(other.to_string()),
    }
}

pub(crate) struct ClusterStatsSessionState {
    pub(crate) session: Mutex<Option<Session>>,
    /// Go `SessionVars.GlobalVarsAccessor`.
    global_vars: Arc<dyn tidb_variable::GlobalVarAccessor>,
    registered: std::sync::atomic::AtomicBool,
}


pub(crate) struct SystemSessionExecution<'a, 's> {
    session: &'a mut ClusterServerSession<'s>,
    /// The id the domain knows the session by.
    node_connection_id: u64,
    /// Go `SessionVars.ConnectionID`, zero for an internal session.
    connection_id: u64,
}

impl Drop for SystemSessionExecution<'_, '_> {
    fn drop(&mut self) {
        self.session.node.connection_id = self.node_connection_id;
        self.session.session.set_connection_id(self.node_connection_id);
        if self.connection_id == 0 {
            self.session.session.clear_connection_id();
        }
    }
}

pub(crate) struct SysProcessTrackGuard {
    process_id: u64,
    untrack: tidb_sqlexec::UnTrackSysProc,
}

impl Drop for SysProcessTrackGuard {
    fn drop(&mut self) {
        (self.untrack)(self.process_id);
    }
}

impl ClusterStatsSessionState {
    pub(crate) fn with_session<T>(
        &self,
        callback: impl FnOnce(&mut ClusterServerSession<'_>) -> Result<T, tidb_sqlexec::SqlExecError>,
    ) -> Result<T, tidb_sqlexec::SqlExecError> {
        let mut slot = self
            .session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let session = slot
            .as_mut()
            .ok_or_else(|| stats_session_error("system session is closed"))?;
        let mut conn = session.node_conn();
        callback(&mut conn)
    }

    /// Go `ExecuteInternal` on this session: the caller's request source,
    /// its cancellation, and its goroutine labels restored afterwards.
    pub(crate) fn execute_internal(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        sql: &str,
    ) -> Result<Option<Box<dyn tidb_sqlexec::RecordSet>>, tidb_sqlexec::SqlExecError> {
        let mut slot = self
            .session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let session = slot
            .as_mut()
            .ok_or_else(|| stats_session_error("system session is closed"))?;
        let (rows, fields) = super::execute_internal_under(session, context, sql)?;
        Ok((!fields.is_empty()).then(|| {
            Box::new(tidb_sqlexec::SimpleRecordSet::new(fields, rows, 1024))
                as Box<dyn tidb_sqlexec::RecordSet>
        }))
    }

    /// Go `session.setRequestSource` for an internal session: the source
    /// type its caller's context carries (`ctx.Value(kv.RequestSourceKey)`).
    pub(crate) fn adopt_request_source(&self, context: &dyn tidb_sqlexec::ExecutionContext) {
        if let Some(source) = context_request_source(context) {
            self.adopt_request_source_type(&source.source_type);
        }
    }

    /// [`Self::adopt_request_source`] of a source type the caller names.
    pub(crate) fn adopt_request_source_type(&self, source_type: &str) {
        if source_type.is_empty() {
            return;
        }
        let _ = self.with_session(|session| {
            session.session.set_internal_request_source(source_type);
            Ok(())
        });
    }

    /// [`enter_caller`] on this session.
    fn enter_caller(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
    ) -> Result<Option<tidb_variable::mem_quota::CallerContext>, tidb_sqlexec::SqlExecError> {
        self.with_session(|session| enter_caller(session.session, context))
    }

    pub(crate) fn materialize(
        &self,
        sql: &str,
    ) -> Result<
        (
            Vec<Vec<tidb_datatype::Datum>>,
            Vec<tidb_resolve::ResultFieldRef>,
        ),
        tidb_sqlexec::SqlExecError,
    > {
        self.with_session(|session| materialize_on(session, sql))
    }

    /// Go `withRestrictedSQLExecutor` of the statistics session: the
    /// statement on this session under `ExecOptionUseCurSession`
    /// (`useCurrentSession`), on a fresh internal session of its node
    /// otherwise (`getInternalSession`), tracked as a system process while it
    /// runs when the caller asks (`TrackSysProc`).
    fn restricted(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        options: &[tidb_sqlexec::OptionFuncAlias],
        sql: &str,
    ) -> Result<
        (
            Vec<Vec<tidb_datatype::Datum>>,
            Vec<tidb_resolve::ResultFieldRef>,
        ),
        tidb_sqlexec::SqlExecError,
    > {
        let option = tidb_sqlexec::exec_option(options);
        if !option.use_cur_session {
            let internal = self.with_session(|session| {
                Ok(super::NodeRestrictedSql::of_issuer(
                    Arc::downgrade(session.node.domain()),
                    session.session.restricted_sql_issuer(),
                ))
            })?;
            let result = tidb_sqlexec::RestrictedSqlExecutor::exec_restricted_sql(&internal, context, options, sql, &[]);
            self.with_session(|session| {
                session.session.append_restricted_sql_warnings();
                Ok(())
            })?;
            return result;
        }
        self.adopt_request_source(context);
        let track_guard = if let Some(track) = option.track_sys_proc.as_ref() {
            let process = self.with_session(|session| {
                session
                    .session
                    .system_process()
                    .ok_or_else(|| stats_session_error("system session has no process owner"))
            })?;
            track(option.track_sys_proc_id, Arc::new(process))?;
            option
                .untrack_sys_proc
                .clone()
                .map(|untrack| SysProcessTrackGuard {
                    process_id: option.track_sys_proc_id,
                    untrack,
                })
        } else {
            // Go `ResetContextOfStmt`: a statement starts without the kill
            // signal its session got before.
            self.with_session(|session| {
                session.session.session_memory.reset_sql_killer();
                Ok(())
            })?;
            None
        };
        // After the kill signal was cleared: a context that ended before
        // stops the statement here.
        let _caller = self.enter_caller(context)?;
        let result = self.with_session(|session| {
            let execution = SystemSessionExecution {
                node_connection_id: session.node.connection_id,
                connection_id: session.session.connection_id(),
                session,
            };
            if option.track_sys_proc.is_some() {
                execution.session.node.connection_id = option.track_sys_proc_id;
                execution
                    .session
                    .session
                    .set_connection_id(option.track_sys_proc_id);
            }
            super::with_exec_option_of(
                &mut *execution.session,
                |session| &mut *session.session,
                &option,
                |session| materialize_on(session, sql),
            )
        });
        drop(track_guard);
        result
    }
}

/// One statement on `session`, its rows drained beside their result fields.
fn materialize_on(
    session: &mut ClusterServerSession<'_>,
    sql: &str,
) -> Result<
    (
        Vec<Vec<tidb_datatype::Datum>>,
        Vec<tidb_resolve::ResultFieldRef>,
    ),
    tidb_sqlexec::SqlExecError,
> {
    let mut result = session.reborrow().execute(sql).map_err(tidb_sqlexec::SqlExecError::from)?;
    let source = result.source();
    let fields = stats_result_fields(source.fields()?, source.field_types());
    let mut rows = Vec::new();
    loop {
        let batch = source.next_batch(1024)?;
        if batch.is_empty() {
            break;
        }
        rows.extend(batch);
    }
    source.finish()?;
    source.close()?;
    Ok((rows, fields))
}

/// Go `colNames2ResultFields`: each field has its column's `RetType`, which
/// `native` holds; without it, the type the wire metadata describes.
pub(crate) fn stats_result_fields(
    fields: Vec<tidb_executor::adapter::ResultFieldMetadata>,
    native: &[tidb_datatype::FieldType],
) -> Vec<tidb_resolve::ResultFieldRef> {
    let native = (native.len() == fields.len()).then_some(native);
    fields
        .into_iter()
        .enumerate()
        .map(|(index, field)| {
            let model_column = tidb_model::GoShared::new(tidb_model::ColumnInfo {
                name: tidb_ast::CiString::new(field.org_name.clone()),
                field_type: native.map_or_else(
                    || crate::domain::pipeline_session::field_type_of(&field.field_type),
                    |native| native[index].clone(),
                ),
                ..tidb_model::ColumnInfo::default()
            });
            tidb_model::GoShared::new(tidb_resolve::ResultField {
                column: Some(model_column),
                column_as_name: tidb_ast::CiString::new(field.name),
                empty_org_name: field.empty_org_name,
                table_as_name: tidb_ast::CiString::new(field.table),
                db_name: tidb_ast::CiString::new(field.schema),
                ..tidb_resolve::ResultField::default()
            })
        })
        .collect()
}

pub(crate) struct ClusterStatsSqlExecutor {
    state: Arc<ClusterStatsSessionState>,
}

impl ClusterStatsSqlExecutor {
    pub(super) fn new(state: Arc<ClusterStatsSessionState>) -> Self {
        Self { state }
    }

    fn materialized_record_set(
        &self,
        sql: &str,
    ) -> Result<Option<Box<dyn tidb_sqlexec::RecordSet>>, tidb_sqlexec::SqlExecError> {
        let (rows, fields) = self.state.materialize(sql)?;
        Ok((!fields.is_empty()).then(|| {
            Box::new(tidb_sqlexec::SimpleRecordSet::new(fields, rows, 1024))
                as Box<dyn tidb_sqlexec::RecordSet>
        }))
    }
}

impl tidb_sqlexec::SqlExecutor for ClusterStatsSqlExecutor {
    fn execute(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        sql: &str,
    ) -> Result<Vec<Box<dyn tidb_sqlexec::RecordSet>>, tidb_sqlexec::SqlExecError> {
        self.state.adopt_request_source(context);
        let _caller = self.state.enter_caller(context)?;
        Ok(self.materialized_record_set(sql)?.into_iter().collect())
    }

    fn execute_internal(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        sql: &str,
        arguments: &[tidb_sqlescape::SqlArg<'_>],
    ) -> Result<Option<Box<dyn tidb_sqlexec::RecordSet>>, tidb_sqlexec::SqlExecError> {
        self.state.adopt_request_source(context);
        let escaped = super::sql_with_params(sql, arguments)?;
        self.state.execute_internal(context, &escaped)
    }

    fn execute_stmt(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        statement: &tidb_ast::Stmt,
    ) -> Result<Option<Box<dyn tidb_sqlexec::RecordSet>>, tidb_sqlexec::SqlExecError> {
        self.state.adopt_request_source(context);
        let _caller = self.state.enter_caller(context)?;
        let sql = String::from_utf8(statement.original_text().to_vec())?;
        self.materialized_record_set(&sql)
    }
}

impl tidb_sqlexec::RestrictedSqlExecutor for ClusterStatsSqlExecutor {
    fn parse_with_params(
        &self,
        _context: &dyn tidb_sqlexec::ExecutionContext,
        sql: &str,
        arguments: &[tidb_sqlescape::SqlArg<'_>],
    ) -> Result<tidb_ast::Stmt, tidb_sqlexec::SqlExecError> {
        let escaped = super::sql_with_params(sql, arguments)?;
        tidb_parser::parse(&escaped).map_err(|error| stats_session_error(format!("{error:?}")))
    }

    fn exec_restricted_stmt(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        statement: &tidb_ast::Stmt,
        options: &[tidb_sqlexec::OptionFuncAlias],
    ) -> Result<
        (
            Vec<Vec<tidb_datatype::Datum>>,
            Vec<tidb_resolve::ResultFieldRef>,
        ),
        tidb_sqlexec::SqlExecError,
    > {
        let sql = String::from_utf8(statement.original_text().to_vec())?;
        self.state.restricted(context, options, &sql)
    }

    fn exec_restricted_sql(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        options: &[tidb_sqlexec::OptionFuncAlias],
        sql: &str,
        arguments: &[tidb_sqlescape::SqlArg<'_>],
    ) -> Result<
        (
            Vec<Vec<tidb_datatype::Datum>>,
            Vec<tidb_resolve::ResultFieldRef>,
        ),
        tidb_sqlexec::SqlExecError,
    > {
        self.state.restricted(context, options, &super::sql_with_params(sql, arguments)?)
    }
}

pub(crate) struct ClusterStatsSessionContext {
    pub(crate) state: Arc<ClusterStatsSessionState>,
    /// Go `GetSQLExecutor()`.
    executor: ClusterStatsSqlExecutor,
    /// The session is a DDL job step's `w.sess`: its writes stage into the
    /// step's buffer, which the step commits with its meta writes.
    step: bool,
}

impl ClusterStatsSessionContext {
    pub(crate) fn new(session: Session) -> Self {
        Self::with_step(session, false)
    }

    /// A DDL job step's `w.sess` over `session`, whose transaction reads at
    /// the step's start timestamp and stages into the step's buffer.
    pub(crate) fn new_step(session: Session) -> Self {
        Self::with_step(session, true)
    }

    fn with_step(session: Session, step: bool) -> Self {
        let global_vars = session.vars.global_sysvars();
        let state = Arc::new(ClusterStatsSessionState {
            session: Mutex::new(Some(session)),
            global_vars,
            registered: std::sync::atomic::AtomicBool::new(false),
        });
        Self {
            executor: ClusterStatsSqlExecutor::new(Arc::clone(&state)),
            state,
            step,
        }
    }

    pub(crate) fn with_session<T>(
        &self,
        callback: impl FnOnce(&mut ClusterServerSession<'_>) -> Result<T, tidb_sqlexec::SqlExecError>,
    ) -> Result<T, tidb_sqlexec::SqlExecError> {
        self.state.with_session(callback)
    }

    /// The session's value of `name` (empty when unreadable).
    fn var_text(&self, name: &str) -> String {
        <Self as tidb_stats_handle_util::StatsSessionContext>::system_var(self, name).unwrap_or_default()
    }

    pub(super) fn set_var(&self, name: &str, value: impl Into<String>) {
        let value = value.into();
        self.with_session(
            |session| match session.session.set_internal_system_var(name, value) {
                Ok(()) => Ok(()),
                Err(error) if error.equal(&tidb_variable::variable_errors::ERR_GLOBAL_VARIABLE) => {
                    Ok(())
                }
                Err(error) => Err(stats_session_error(format!("{error:?}"))),
            },
        )
        .expect("validated global variable must be valid in an internal session");
    }

}

impl Drop for ClusterStatsSessionContext {
    /// A step session ends; its writes stay in the step's buffer, which the
    /// step commits (the transaction's own commit publishes nothing) --
    /// closing would otherwise reset the buffer.
    fn drop(&mut self) {
        if self.step {
            let _ = self.with_session(|session| {
                let _ = session.commit_txn();
                session.release_step_buffer();
                Ok(())
            });
        }
    }
}

impl tidb_stats_handle_autoanalyze_exec::AutoAnalyzeSessionContext for ClusterStatsSessionContext {
    fn dispatching_session(&self) -> Option<&dyn tidb_stats_handle_autoanalyze_exec::DispatchingSession> {
        Some(self)
    }

    fn partition_prune_mode(&self) -> String {
        <Self as tidb_stats_handle_util::StatsSessionContext>::partition_prune_mode(self)
    }

    fn enable_analyze_snapshot(&self) -> bool {
        self.with_session(|session| {
            session
                .session
                .vars()
                .system_value(tidb_vardef::tidb_vars::TIDB_ENABLE_ANALYZE_SNAPSHOT)
                .map(|value| tidb_vardef::option_values::tidb_opt_on(&value))
                .map_err(|error| stats_session_error(format!("{error:?}")))
        })
        .unwrap_or(false)
    }
}

impl ClusterStatsSessionContext {
    /// Go `Server.StoreInternalSession` and `DeleteInternalSession`; a
    /// cross-keyspace session is its coordinator's.
    fn set_registered(&self, registered: bool) {
        let own = self.with_session(|session| {
            let Some(target) = &session.node.cross_ks_store else { return Ok(true) };
            match registered {
                true => target.coordinator.store_internal_session(session.node.connection_id),
                false => target.coordinator.delete_internal_session(session.node.connection_id),
            }
            Ok(false)
        });
        let was_registered = self.state.registered.swap(registered, std::sync::atomic::Ordering::SeqCst);
        if was_registered != registered && matches!(own, Ok(true)) {
            tidb_metrics::server::INTERNAL_SESSIONS.add(if registered { 1 } else { -1 });
        }
    }
}

impl tidb_syssession::SessionContext for ClusterStatsSessionContext {
    fn swap_schema_read_only_bypass(&self, databases: Vec<String>) -> Vec<String> {
        self.with_session(|session| Ok(std::mem::replace(&mut session.session.vars.schema_read_only_bypass, databases)))
            .unwrap_or_default()
    }

    fn close(&self) {
        <Self as tidb_syssession::SessionContext>::unregister_internal_session(self);
        self.state
            .session
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
    }

    fn rollback_txn(&self, _context: &dyn tidb_sqlexec::ExecutionContext) {
        let _ = self.with_session(|session| {
            session
                .rollback_txn()
                .map_err(|error| stats_session_error(error.message))
        });
    }

    fn has_prepared_txn_future(&self) -> bool {
        false
    }

    fn txn_valid(&self) -> Result<bool, tidb_sqlexec::SqlExecError> {
        self.with_session(|session| Ok(session.node.txn.explicit().is_some()))
    }

    fn sql_executor(&self) -> Arc<dyn tidb_sqlexec::SqlExecutor> {
        Arc::new(ClusterStatsSqlExecutor {
            state: Arc::clone(&self.state),
        })
    }

    fn restricted_sql_executor(&self) -> Arc<dyn tidb_sqlexec::RestrictedSqlExecutor> {
        Arc::new(ClusterStatsSqlExecutor {
            state: Arc::clone(&self.state),
        })
    }

    fn register_internal_session(&self) {
        self.set_registered(true);
    }

    fn unregister_internal_session(&self) {
        self.set_registered(false);
    }

    fn contains_internal_session(&self) -> bool {
        self.state
            .registered
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    fn store_internal_session(&self) -> bool {
        self.register_internal_session();
        true
    }
}

impl tidb_stats_handle_util::StatsSessionContext for ClusterStatsSessionContext {
    /// Go `StatementContext.AffectedRows()`: the last statement's OK-packet count.
    fn affected_rows(&self) -> u64 {
        self.with_session(|session| Ok(session.session.affected_rows()))
            .unwrap_or(0)
    }

    fn latest_table_meta_by_id(
        &self,
        table_id: i64,
    ) -> Option<tidb_model::GoShared<tidb_model::TableInfo>> {
        self.with_session(|session| {
            let catalog = session.session.shared_catalog();
            let catalog = catalog
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Ok(catalog.table_by_id(table_id).map(|(_, table)| table.meta()))
        })
        .ok()
        .flatten()
    }

    fn global_system_var(&self, name: &str) -> Result<String, tidb_sqlexec::SqlExecError> {
        self.state
            .global_vars
            .get(name)
            .map_err(|error| stats_session_error(format!("{error:?}")))
    }

    fn set_analyze_partition_concurrency(&self, concurrency: i64) {
        self.set_var(
            tidb_vardef::tidb_vars::TIDB_ANALYZE_PARTITION_CONCURRENCY,
            concurrency.to_string(),
        );
    }

    fn set_analyze_version(&self, version: i64) {
        self.set_var(
            tidb_vardef::tidb_vars::TIDB_ANALYZE_VERSION,
            version.to_string(),
        );
    }

    fn set_analyze_store_batch_size(&self, value: &str) -> Result<(), tidb_sqlexec::SqlExecError> {
        self.with_session(|session| {
            match session.session.set_internal_system_var(
                tidb_vardef::tidb_vars::TIDB_ANALYZE_STORE_BATCH_SIZE,
                value,
            ) {
                Ok(()) => Ok(()),
                Err(error) if error.equal(&tidb_variable::variable_errors::ERR_GLOBAL_VARIABLE) => {
                    Ok(())
                }
                Err(error) => Err(stats_session_error(format!("{error:?}"))),
            }
        })
    }

    fn set_partition_prune_mode(&self, mode: &str) {
        self.set_var(tidb_vardef::tidb_vars::TIDB_PARTITION_PRUNE_MODE, mode);
    }

    fn partition_prune_mode(&self) -> String {
        self.with_session(|session| Ok(session.session.vars().partition_prune_mode().to_owned()))
        .unwrap_or_default()
    }

    fn set_enable_analyze_snapshot(&self, enabled: bool) {
        self.set_var(
            tidb_vardef::tidb_vars::TIDB_ENABLE_ANALYZE_SNAPSHOT,
            if enabled { "ON" } else { "OFF" },
        );
    }

    fn set_analyze_skip_column_types(&self, value: std::collections::BTreeSet<String>) {
        self.set_var(
            tidb_vardef::tidb_vars::TIDB_ANALYZE_SKIP_COLUMN_TYPES,
            value.into_iter().collect::<Vec<_>>().join(","),
        );
    }

    fn set_skip_missing_partition_stats(&self, enabled: bool) {
        self.set_var(
            tidb_vardef::tidb_vars::TIDB_SKIP_MISSING_PARTITION_STATS,
            if enabled { "ON" } else { "OFF" },
        );
    }

    fn set_lock_wait_timeout(&self, milliseconds: i64) {
        self.set_var(
            "innodb_lock_wait_timeout",
            (milliseconds / 1_000).to_string(),
        );
    }

    fn set_time_zone(&self, value: &str) -> Result<(), tidb_sqlexec::SqlExecError> {
        self.with_session(|session| {
            session
                .session
                .set_internal_system_var("time_zone", value)
                .map_err(|error| stats_session_error(format!("{error:?}")))
        })
    }

    fn location(&self) -> String {
        self.with_session(|session| {
            session
                .session
                .vars()
                .get_system("time_zone")
                .map_err(|error| stats_session_error(format!("{error:?}")))
        })
        .unwrap_or_else(|_| "SYSTEM".to_owned())
    }

    fn set_statement_time_zone(&self, _value: &str) {
        // Rust constructs its statement context from SessionVars at every
        // statement boundary, so set_time_zone above updates both authorities.
    }

    fn statement_time_zone(&self) -> String {
        // The statement context's zone is the session's (see above).
        <Self as tidb_stats_handle_util::StatsSessionContext>::location(self)
    }

    fn system_var(&self, name: &str) -> Option<String> {
        self.with_session(|session| {
            session
                .session
                .vars()
                .get_system(name)
                .map_err(|error| stats_session_error(format!("{error:?}")))
        })
        .ok()
    }

    fn analyze_skip_column_types(&self) -> std::collections::BTreeSet<String> {
        tidb_variable::varsutil::parse_analyze_skip_column_types(
            &self.var_text(tidb_vardef::tidb_vars::TIDB_ANALYZE_SKIP_COLUMN_TYPES),
        )
    }

    fn enable_analyze_snapshot(&self) -> bool {
        tidb_vardef::option_values::tidb_opt_on(&self.var_text(tidb_vardef::tidb_vars::TIDB_ENABLE_ANALYZE_SNAPSHOT))
    }

    fn skip_missing_partition_stats(&self) -> bool {
        tidb_vardef::option_values::tidb_opt_on(&self.var_text(tidb_vardef::tidb_vars::TIDB_SKIP_MISSING_PARTITION_STATS))
    }

    fn analyze_partition_concurrency(&self) -> i64 {
        self.var_text(tidb_vardef::tidb_vars::TIDB_ANALYZE_PARTITION_CONCURRENCY).parse().unwrap_or_default()
    }

    fn analyze_version(&self) -> i64 {
        self.var_text(tidb_vardef::tidb_vars::TIDB_ANALYZE_VERSION).parse().unwrap_or_default()
    }

    fn analyze_store_batch_size(&self) -> i64 {
        self.var_text(tidb_vardef::tidb_vars::TIDB_ANALYZE_STORE_BATCH_SIZE).parse().unwrap_or_default()
    }

    fn lock_wait_timeout(&self) -> i64 {
        self.var_text("innodb_lock_wait_timeout").parse::<i64>().unwrap_or_default().wrapping_mul(1_000)
    }

    fn transaction_start_ts(&self, active: bool) -> Result<u64, tidb_sqlexec::SqlExecError> {
        self.with_session(|session| {
            if let Some(transaction) = session.node.txn.explicit() {
                return Ok(transaction.start_ts());
            }
            if active {
                return Err(stats_session_error(
                    "system-session transaction has not been activated",
                ));
            }
            Ok(0)
        })
    }

    fn current_ts(&self) -> Result<u64, tidb_sqlexec::SqlExecError> {
        self.with_session(|session| {
            session
                .node
                .transactions
                .fresh_timestamp()
                .map_err(stats_session_error)
        })
    }
}


pub(crate) struct InternalBindingWriter {
    pub(crate) factory: Weak<Domain>,
    pub(crate) bindings: Arc<dyn tidb_bindinfo::cluster_binding_seam::ClusterBindings>,
}

/// Go `bindingAuto`'s session pool: the handle's storage sessions.
impl tidb_bindinfo::binding_auto::PlanExploreSessionPool for InternalBindingWriter {
    /// A session of its own, not a pooled one, which ends with the call: Go's
    /// `restoreExploredSettings` has nothing to put back here.
    fn call_with_sctx(
        &self,
        body: &mut dyn FnMut(
            &mut dyn tidb_bindinfo::binding_auto::PlanExploreSession,
        ) -> Result<(), tidb_driver_error::DriverError>,
    ) -> Result<(), tidb_driver_error::DriverError> {
        let factory = self.factory.upgrade().ok_or_else(|| {
            tidb_driver_error::DriverError::unsupported("global binding session factory is stopped")
        })?;
        let mut internal_session = factory.open_system_session().map_err(tidb_driver_error::DriverError::from)?;
        // Go bindinfo's `kv.WithInternalSourceType(ctx, kv.InternalTxnBindInfo)`.
        internal_session.set_internal_request_source(tidb_kv::INTERNAL_TXN_BIND_INFO);
        internal_session.set_global_binding_cache(self.bindings.cache());
        internal_session.enable_privilege_bypass();
        let mut sctx = super::binding_maintenance::BindingRunner(super::SystemSqlExecutor::new(internal_session));
        body(&mut sctx)
    }
}

impl crate::binding_arm::GlobalBindingWriter for InternalBindingWriter {
    fn explore_plans_for_sql(
        &self,
        current_db: &str,
        charset: &str,
        collation: &str,
        sql_or_digest: &str,
        analyze: bool,
        redact_log: &str,
        check: tidb_bindinfo::binding_auto::ExplorePrivilegeChecker<'_>,
    ) -> Result<Vec<tidb_bindinfo::binding_auto::BindingPlanInfo>, tidb_driver_error::DriverError> {
        tidb_bindinfo::binding_auto::explore_plans_for_sql(self, current_db, charset, collation, sql_or_digest, analyze, redact_log, check)
    }

    fn reload(&self) -> Result<(), tidb_driver_error::DriverError> {
        self.bindings
            .reload(true)
            .map_err(|error| tidb_driver_error::DriverError::Mysql(tidb_terror::MysqlError::unknown(error)))
    }

    /// Go `bindingOperator`'s `callWithSCtx(sPool, true, ...)`: one pooled
    /// session, `BEGIN PESSIMISTIC`, `lockBindInfoTable`, the operation's
    /// statements, then `COMMIT` (`ROLLBACK` on its error), and the cache
    /// reload Go defers.
    fn execute(
        &self,
        operation: &mut dyn FnMut(
            &dyn tidb_bindinfo::binding_operator::BindingOperatorSession,
        ) -> Result<u64, tidb_driver_error::DriverError>,
    ) -> Result<u64, tidb_driver_error::DriverError> {
        let factory = self.factory.upgrade().ok_or_else(|| {
            tidb_driver_error::DriverError::unsupported("global binding session factory is stopped")
        })?;
        let mut internal_session = factory
            .open_system_session()
            .map_err(tidb_driver_error::DriverError::from)?;
        // Go bindinfo's `kv.WithInternalSourceType(ctx, kv.InternalTxnBindInfo)`.
        internal_session.set_internal_request_source(tidb_kv::INTERNAL_TXN_BIND_INFO);
        internal_session.set_global_binding_cache(self.bindings.cache());
        internal_session.enable_privilege_bypass();
        let sctx = super::binding_maintenance::BindingRunner(super::SystemSqlExecutor::new(internal_session));
        let run = |sql: &str| {
            sctx.0
                .with_session(|session| session.node_conn().execute_internal(sql).map(drop))
                .map_err(tidb_driver_error::DriverError::from)
        };
        run("BEGIN PESSIMISTIC")?;
        let result = (|| {
            // Go `lockBindInfoTable`: binding writers on different nodes
            // serialize through the same storage row.
            run(tidb_bindinfo::binding_utils::LOCK_BIND_INFO_SQL)?;
            let changed = operation(&sctx)?;
            run("COMMIT")?;
            Ok(changed)
        })();
        match result {
            Ok(changed) => {
                // Do not replay a successful commit if cache refresh fails.
                if let Err(error) = self.bindings.reload(false) {
                    eprintln!("committed binding cache reload failed: {error}");
                }
                Ok(changed)
            }
            Err(error) => {
                let _ = run("ROLLBACK");
                Err(error)
            }
        }
    }
}

/// Go `createSessionFunc`'s session as the domain's workers use it.
/// Go `pkg/ddl/session`'s `sessionctx.Context`: the node's pooled system
/// session as the DDL packages' sessions see it.
impl ClusterStatsSessionContext {
    /// Go `sessiontxn.NewTxn` in `mode`, with the statement's source type.
    fn new_txn_in_mode(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        mode: tidb_ast::TransactionMode,
    ) -> tidb_ddl_session::Result<()> {
        self.state.adopt_request_source(context);
        self.with_session(|session| session.new_txn(mode).map_err(tidb_sqlexec::SqlExecError::from))
            .map_err(tidb_ddl_session::Error::from_source)
    }
}

impl tidb_ddl_session::SessionContext for ClusterStatsSessionContext {
    fn get_sql_executor(&self) -> &dyn tidb_sqlexec::SqlExecutor {
        &self.executor
    }

    fn get_client(&self) -> Option<Arc<dyn tidb_kv::Client>> {
        self.with_session(|session| Ok(session.session.temporary.txn_store.as_ref().and_then(|store| store.client()))).ok().flatten()
    }

    fn new_txn(&self, context: &dyn tidb_sqlexec::ExecutionContext) -> tidb_ddl_session::Result<()> {
        // Go activates the transaction on the first statement, after its
        // context's source type reached the session.
        self.new_txn_in_mode(context, tidb_ast::TransactionMode::Optimistic)
    }

    fn enter_new_pessimistic_txn(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
    ) -> tidb_ddl_session::Result<()> {
        self.new_txn_in_mode(context, tidb_ast::TransactionMode::Pessimistic)
    }

    /// Go `SessionVars.SetInTxn`: this session's `InTxn` is its open
    /// transaction context, which `new_txn` opened and the commit or
    /// rollback closes, so there is no separate flag to set.
    fn set_in_txn(&self, _in_txn: bool) {}

    /// Go `StmtCommit`: each statement here already merged its writes into
    /// the transaction's buffer when it finished.
    fn stmt_commit(&self, _context: &dyn tidb_sqlexec::ExecutionContext) {}

    fn commit_txn(&self, _context: &dyn tidb_sqlexec::ExecutionContext) -> tidb_ddl_session::Result<()> {
        self.with_session(|session| {
            session
                .commit_txn()
                .map_err(tidb_sqlexec::SqlExecError::from)
        })
        .map_err(tidb_ddl_session::Error::from_source)
    }

    fn txn(
        &self,
        _active: bool,
    ) -> tidb_ddl_session::Result<Option<Arc<dyn tidb_ddl_session::Transaction>>> {
        self.with_session(|session| {
            Ok(session.node.txn.explicit().map(|transaction| {
                Arc::new(NodeDdlTransaction {
                    start_ts: transaction.start_ts(),
                }) as Arc<dyn tidb_ddl_session::Transaction>
            }))
        })
        .map_err(|error| tidb_ddl_session::Error::new(error.to_string()))
    }

    /// Go `StmtRollback`: a failed statement here already dropped its own
    /// writes from the transaction's buffer.
    fn stmt_rollback(&self, _context: &dyn tidb_sqlexec::ExecutionContext, _is_pessimistic_retry: bool) {}

    fn rollback_txn(&self, context: &dyn tidb_sqlexec::ExecutionContext) {
        <Self as tidb_syssession::SessionContext>::rollback_txn(self, context);
    }

    fn request_source(&self, context: &dyn tidb_sqlexec::ExecutionContext) -> Option<String> {
        context_request_source(context).map(|source| source.source_type.to_string())
    }

    fn execute_internal(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        _request_source: &str,
        query: &str,
        arguments: &[tidb_sqlescape::SqlArg<'_>],
    ) -> Result<Option<Box<dyn tidb_sqlexec::RecordSet>>, tidb_sqlexec::SqlExecError> {
        let escaped = super::sql_with_params(query, arguments)?;
        let Some(ctx) = context.as_any().downcast_ref::<tidb_gocontext::Context>().filter(|ctx| ctx.can_end()) else {
            return self.state.execute_internal(context, &escaped);
        };
        // The end of the caller's context interrupts the statement, which
        // then answers the context's error, as Go's executors and requests do.
        let cancellation = self.with_session(|session| Ok(session.session.begin_command()))?;
        let result = tidb_goruntime::thread::scope(|scope| {
            let (_finished, running) = tidb_goruntime::chan::unbounded::<()>();
            let cancellation = &cancellation;
            scope.spawn(move || {
                tidb_goruntime::select! {
                    recv(ctx.done()) -> _ => cancellation.cancel(),
                    recv(running) -> _ => {}
                }
            });
            self.state.execute_internal(context, &escaped)
        });
        cancellation.reset();
        match (result, ctx.err()) {
            (Err(_), Some(error)) => Err(Box::new(error)),
            (result, _) => result,
        }
    }

    fn set_autocommit(&self, enabled: bool) {
        self.set_var("autocommit", if enabled { "ON" } else { "OFF" });
    }

    fn set_restricted_sql(&self, enabled: bool) {
        let _ = self.with_session(|session| {
            session.session.set_restricted_sql(enabled);
            Ok(())
        });
    }

    fn swap_in_mview_maintenance(&self, enabled: bool) -> bool {
        self.with_session(|session| Ok(std::mem::replace(&mut session.session.vars.in_mview_maintenance, enabled)))
            .unwrap_or_default()
    }

    fn with_session_vars(&self, f: &mut dyn FnMut(&mut tidb_variable::SessionVars)) -> bool {
        self.with_session(|session| {
            f(&mut session.session.vars);
            Ok(())
        })
        .is_ok()
    }

    fn statement_warnings(&self) -> Vec<tidb_context::SqlWarn> {
        self.with_session(|session| Ok(session.session.warnings.clone())).unwrap_or_default()
    }

    /// Go copies `SessionVars.Location()` into the statement context; this
    /// session's statements read the session's zone directly.
    fn set_statement_timezone_to_session_location(&self) {}

    fn allow_on_almost_full(&self) {
        self.with_session_vars(&mut |vars| {
            vars.disk_full_opt = tikv_client::proto::kvrpcpb::DiskFullOpt::AllowedOnAlmostFull;
        });
    }

    fn clear_disk_full_option(&self) {
        self.with_session_vars(&mut |vars| {
            vars.disk_full_opt = tikv_client::proto::kvrpcpb::DiskFullOpt::NotAllowedOnFull;
        });
    }

    fn register_internal_session(&self) {
        <Self as tidb_syssession::SessionContext>::register_internal_session(self);
    }

    fn unregister_internal_session(&self) {
        <Self as tidb_syssession::SessionContext>::unregister_internal_session(self);
    }

    fn close(&self) {
        <Self as tidb_syssession::SessionContext>::close(self);
    }
}

/// Go `kv.Transaction` as `pkg/ddl/session` reads it.
struct NodeDdlTransaction {
    start_ts: u64,
}

impl tidb_ddl_session::Transaction for NodeDdlTransaction {
    fn valid(&self) -> bool {
        true
    }

    fn start_ts(&self) -> u64 {
        self.start_ts
    }
}

impl tidb_domain_core::sys_session::DomainSysSession for ClusterStatsSessionContext {
    fn mv_service_session(&self) -> &dyn tidb_mvservice::MVServiceSessionContext {
        self
    }
    fn ddl_statement_context(&self)->Result<tidb_sessionctx::StmtContext,String> {
        self.with_session(|session|Ok(session.session.ddl_statement_context())).map_err(|error|error.to_string())
    }
    fn into_dxf_session(self: Arc<Self>) -> Arc<dyn tidb_dxf_storage::SessionContext> {
        self
    }

    fn new_txn(&self, source: &str, pessimistic: bool) -> Result<(), String> {
        self.state.adopt_request_source_type(source);
        let mode = if pessimistic {
            tidb_ast::TransactionMode::Pessimistic
        } else {
            tidb_ast::TransactionMode::Optimistic
        };
        self.with_session(|session| {
            session
                .new_txn(mode)
                .map_err(|error| stats_session_error(error.message))
        })
        .map_err(|error| error.to_string())
    }

    fn commit_txn(&self) -> Result<(), String> {
        self.with_session(|session| {
            session
                .commit_txn()
                .map_err(|error| stats_session_error(error.message))
        })
        .map_err(|error| error.to_string())
    }

    fn bind_snapshot(&self, ts: u64, schema: &tidb_infoschema::SessionExtendedInfoSchema) -> Result<(), String> {
        self.with_session(|session| {
            session.session.bind_snapshot(ts, schema.clone());
            Ok(())
        })
        .map_err(|error| error.to_string())
    }

    fn build_info_schema_for_tables(
        &self,
        schema_version: i64,
        ts: u64,
        tables: Vec<tidb_infoschema::cluster_catalog::TableWithDB>,
    ) -> Result<tidb_infoschema::SessionExtendedInfoSchema, String> {
        self.with_session(|session| Ok((*session.node.catalog.build_for_tables(schema_version, ts, tables)).clone()))
            .map_err(|error| error.to_string())
    }

    fn set_snapshot_info_schema(&self, schema: Option<&tidb_infoschema::SessionExtendedInfoSchema>) {
        let _ = self.with_session(|session| {
            session.node.follower.set_snapshot_info_schema(session.session, schema);
            Ok(())
        });
    }

    fn bind_analyze_stats_handle(&self, handle: Option<tidb_domain_core::sys_session::AnalyzeHandleWithoutCache>) {
        let _ = self.with_session(|session| {
            let handle = handle
                .zip(session.node.cross_ks_store.as_ref())
                .map(|(handle, target)| super::statistics::new_handle_without_cache(target, handle));
            session.session.bind_analyze_stats_handle(handle);
            Ok(())
        });
    }

    fn set_enable_non_prepared_plan_cache(&self, enabled: bool) {
        self.set_var(
            tidb_vardef::tidb_vars::TIDB_ENABLE_NON_PREPARED_PLAN_CACHE,
            if enabled { "ON" } else { "OFF" },
        );
    }

    fn cost_model_version(&self) -> i64 {
        self.with_session(|session| {
            Ok(session
                .session
                .vars()
                .system_value(tidb_vardef::tidb_vars::TIDB_COST_MODEL_VERSION)
                .ok()
                .and_then(|value| value.parse::<i64>().ok())
                .unwrap_or(0))
        })
        .unwrap_or(0)
    }

    fn enable_paging(&self) -> bool {
        self.with_session(|session| {
            Ok(session
                .session
                .vars()
                .system_value(tidb_vardef::tidb_vars::TIDB_ENABLE_PAGING)
                .is_ok_and(|value| tidb_vardef::option_values::tidb_opt_on(&value)))
        })
        .unwrap_or(false)
    }

    /// Go `ddlHandlerImpl.HandleDDLEvent`'s subscriber, its statements on
    /// this (the notifier's) session in its transaction.
    fn handle_stats_ddl_event(
        &self,
        event: &tidb_ddl_notifier::SchemaChangeEvent,
    ) -> Result<(), String> {
        let catalog = self
            .with_session(|session| Ok(session.node.domain().catalog.get_latest()))
            .map_err(|error| error.to_string())?;
        tidb_stats_handle_ddl::subscriber::Subscriber {
            schema_name_of: &|table| {
                // Go `infoschema.SchemaByTable`.
                if table.db_id > 0 {
                    catalog
                        .schema_by_id(table.db_id)
                        .map(|schema| schema.read().name.original().to_owned())
                } else {
                    catalog.table_by_id(table.id).map(|(schema, _)| schema.to_owned())
                }
            },
        }
        .handle(self, event)
        .map_err(|error| error.to_string())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// The session package's concrete session behind a pooled
/// [`tidb_domain_core::sys_session::DomainSysSession`].
pub(crate) fn cluster_stats_session(
    context: &dyn tidb_domain_core::sys_session::DomainSysSession,
) -> &ClusterStatsSessionContext {
    context
        .as_any()
        .downcast_ref::<ClusterStatsSessionContext>()
        .expect("the domain's pool holds the session package's sessions")
}

/// Go `getSessionFactoryInternal`: what a pooled internal session is given in
/// place of the global tier.
pub(crate) fn init_pooled_session(session: &mut Session) -> Result<(), MysqlError> {
    for (name, value) in [
        ("autocommit", "1".to_owned()),
        ("max_execution_time", "0".to_owned()),
        ("tidb_dml_max_execution_time", "0".to_owned()),
        (
            "max_allowed_packet",
            tidb_config::config_tree::config::get_max_allowed_packet().to_string(),
        ),
        ("tidb_constraint_check_in_place_pessimistic", "ON".to_owned()),
        // Internal session uses default format to prevent memory leak
        // problem (Go `EnableChunkRPC = false`).
        ("tidb_enable_chunk_rpc", "OFF".to_owned()),
    ] {
        session
            .vars
            .set_system(name, value)?;
    }
    session.vars.mark_common_global_loaded();
    session.set_restricted_sql(true);
    Ok(())
}

/// Go `createSessionFunc` for the domain's system-session pool: one internal
/// session over the store, which [`Domain::new`] receives as its
/// `sys_session_opener`.
pub fn open_pool_session(
    domain: &Arc<Domain>,
    connection_id: u64,
) -> Result<Arc<dyn tidb_domain_core::sys_session::DomainSysSession>, String> {
    let session = domain
        .open_session(SessionContext::internal(connection_id))
        .and_then(|mut session| init_pooled_session(&mut session).map(|()| session))
        .map_err(|error| error.message)?;
    Ok(Arc::new(ClusterStatsSessionContext::new(session)))
}

/// Go `BootstrapSession`'s `SetupPlanReplayerHandle` + `StartPlanReplayerHandle`
/// and `SetupDumpFileGCChecker` + `DumpFileGcCheckerLoop`: the dump workers
/// run `DumpPlanReplayerInfo` on the domain's system sessions.
pub fn start_plan_replayer_handle(domain: &Arc<Domain>) {
    let sessions = Arc::downgrade(domain);
    domain.start_plan_replayer_handle(Arc::new(crate::plan_replayer::PlanReplayerWorkerDumper::new(move || {
        let domain = sessions.upgrade().ok_or_else(|| "the domain is closed".to_owned())?;
        let mut session = domain.open_system_session().map_err(|error| error.error_string())?;
        // Go's `kv.WithInternalSourceType(ctx,
        // kv.InternalTxnStatsForegroundPriority)` around the dump.
        session.set_internal_request_source(tidb_kv::INTERNAL_TXN_STATS_FOREGROUND_PRIORITY);
        Ok(session)
    })));
}

/// Go `BootstrapSession`'s `executor.LoadExprPushdownBlacklist` and
/// `executor.LoadOptRuleBlacklist`: the server's two blacklists are read from
/// `mysql.*` at start, before any connection plans.
pub fn load_pushdown_blacklists(domain: &Arc<Domain>) -> Result<(), String> {
    use tidb_executor::admin::AdminExec as _;
    let mut session = domain.open_system_session().map_err(|error| error.error_string())?;
    session.reload_expr_pushdown_blacklist().map_err(|error| error.to_string())?;
    session.reload_opt_rule_blacklist().map_err(|error| error.to_string())
}

/// Go `SetupExtractHandle(sctxs)` in `BootstrapSession`: the extract
/// worker runs on system sessions.
pub fn setup_extract_handle(domain: &Arc<Domain>) {
    let sessions = Arc::downgrade(domain);
    domain.setup_extract_handle(Box::new(crate::plan_replayer::ExtractWorkerSession::new(move || {
        let domain = sessions.upgrade().ok_or_else(|| "the domain is closed".to_owned())?;
        let mut session = domain.open_system_session().map_err(|error| error.error_string())?;
        // Go's `kv.WithInternalSourceType(ctx,
        // kv.InternalTxnStatsForegroundPriority)` around the dump.
        session.set_internal_request_source(tidb_kv::INTERNAL_TXN_STATS_FOREGROUND_PRIORITY);
        Ok(session)
    })));
}

/// The schema image of `snapshot`: the info cache's `load_with_ts` over its
/// meta, built into a session catalog.
fn load_snapshot_catalog(
    snapshot: Box<dyn tidb_kv::cluster_storage::ClusterSnapshot>,
    catalogs: &tidb_infoschema_issyncer::catalog_watch::InfoCache,
    globals: &tidb_domain::global_sysvars::GlobalSysvars,
    statistics_view: &Arc<tidb_stats_handle::StatisticsView>,
    auto_ids: &dyn tidb_table::table_from_meta::TableAutoIds,
    cached_table_session: &tidb_domain_core::cluster_session::CachedTableSessionFactory,
) -> Result<tidb_infoschema::SessionExtendedInfoSchema, tidb_driver_error::DriverError> {
    let mut metadata = SnapshotMetaSnapshot::new(snapshot);
    let capacity = globals
        .get("tidb_schema_version_cache_limit")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(16);
    let loaded = catalogs.load_with_ts(&mut metadata, capacity);
    tidb_metrics::domain::LOAD_SCHEMA_COUNTER_SNAPSHOT.inc();
    let loaded = loaded.map_err(historical_catalog_error)?;
    let built = cluster_session_catalog_with_templates(
        &loaded,
        Some(Arc::clone(statistics_view)),
        auto_ids,
        None,
        Some(cached_table_session),
    );
    drop(metadata);
    Ok(built.catalog)
}

/// The node's [`crate::LatestInfoSchema`]: its published catalog and the
/// allocators and cached-table sessions its tables are built over.
struct NodeLatestInfoSchema {
    catalog: Arc<tidb_infoschema_issyncer::catalog_watch::InfoCache>,
    auto_ids: Arc<dyn tidb_table::table_from_meta::TableAutoIds>,
    cached_table_session: Arc<tidb_domain_core::cluster_session::CachedTableSessionFactory>,
}

impl crate::LatestInfoSchema for NodeLatestInfoSchema {
    fn latest(&self) -> Arc<tidb_infoschema::SessionExtendedInfoSchema> {
        self.catalog.get_latest()
    }

    fn schema_meta_version(&self) -> i64 {
        self.catalog.latest_schema_meta_version()
    }

    fn version_of_image(&self, image: &tidb_infoschema::CatalogImage) -> Option<i64> {
        self.catalog.version_of_image(image)
    }

    fn read_latest_index_schema(&self, read: &mut dyn FnMut(&Arc<tidb_infoschema::table_source::LatestIndexSchema>)) {
        self.catalog.read_latest_index_schema(read);
    }

    fn table_from_meta(
        &self,
        info: &tidb_model::TableInfo,
        db_id: i64,
    ) -> Result<tidb_table::tables::TableCommon, String> {
        tidb_domain_core::cluster_session::table_from_meta(
            info,
            db_id,
            self.auto_ids.as_ref(),
            Some(self.cached_table_session.as_ref()),
        )
    }
}

/// Go `Domain.GetSnapshotInfoSchema(snapshotTS)`: the schema as of `ts`.
///
/// # Errors
/// The snapshot or the schema load failed.
pub fn get_snapshot_info_schema(
    domain: &Domain,
    ts: u64,
) -> Result<tidb_infoschema::SessionExtendedInfoSchema, tidb_driver_error::DriverError> {
    let _hold = tidb_kv::ACTIVE_START_TS.hold(ts);
    let snapshot = domain
        .transactions
        .open_snapshot_at(ts, tidb_model::DEFAULT_RESOURCE_GROUP_NAME)
        .map_err(tidb_driver_error::DriverError::unsupported)?;
    let cached_table_session: Arc<tidb_domain_core::cluster_session::CachedTableSessionFactory> =
        Arc::from(domain.cached_table_session_factory());
    load_snapshot_catalog(
        snapshot,
        &domain.catalog,
        &domain.global_vars,
        &domain.statistics_view,
        domain.auto_ids.as_ref(),
        cached_table_session.as_ref(),
    )
}

/// Go `QuerySource.BuildMinimalInfoSchema(store, parent)`: the schema of
/// the import query's source tables at its read timestamp, with the
/// domain's tables built over it.
///
/// # Errors
/// The snapshot could not be read, or a source table changed.
pub fn build_import_query_info_schema(
    domain: &Domain,
    q: &tidb_executor_importer::query_source::QuerySource,
    parent: &tidb_infoschema::SessionExtendedInfoSchema,
) -> Result<tidb_infoschema::SessionExtendedInfoSchema, tidb_driver_error::DriverError> {
    let _hold = tidb_kv::ACTIVE_START_TS.hold(q.read_ts);
    let snapshot = domain
        .transactions
        .open_snapshot_at(q.read_ts, tidb_model::DEFAULT_RESOURCE_GROUP_NAME)
        .map_err(tidb_driver_error::DriverError::unsupported)?;
    let mut metadata = SnapshotMetaSnapshot::new(snapshot);
    let loaded = q
        .build_minimal_info_schema(&mut metadata, parent)
        .map_err(|e| tidb_driver_error::DriverError::from(tidb_terror::MysqlError::unknown(e)))?;
    drop(metadata);
    let cached_table_session: Arc<tidb_domain_core::cluster_session::CachedTableSessionFactory> =
        Arc::from(domain.cached_table_session_factory());
    let built = cluster_session_catalog_with_templates(
        &loaded,
        Some(Arc::clone(&domain.statistics_view)),
        domain.auto_ids.as_ref(),
        None,
        Some(cached_table_session.as_ref()),
    );
    Ok(built.catalog)
}

/// The trace values of a caller's ctx.
pub(super) fn context_trace(context: &dyn tidb_sqlexec::ExecutionContext) -> Option<&tikv_client::trace::TraceContext> {
    let context = context.as_any();
    context
        .downcast_ref::<tikv_client::trace::TraceContext>()
        .or_else(|| context.downcast_ref::<tidb_gocontext::Context>().and_then(tidb_kv::trace_context))
}

/// Go `ctx.Value(kv.RequestSourceKey)`: the request source a caller's
/// context carries.
pub(super) fn context_request_source(context: &dyn tidb_sqlexec::ExecutionContext) -> Option<&tikv_client::util::RequestSource> {
    context_trace(context).and_then(tikv_client::util::request_source_value)
}

/// Runs `session`'s next statements under their caller's context (a
/// `tidb_gocontext` one; the other contexts are never done) until the guard
/// drops. Go `executeStmtImpl`'s `if err := ctx.Err(); err != nil { return
/// nil, err }`: a statement of a cancelled caller does not run.
pub(super) fn enter_caller(
    session: &Session,
    context: &dyn tidb_sqlexec::ExecutionContext,
) -> Result<Option<tidb_variable::mem_quota::CallerContext>, tidb_sqlexec::SqlExecError> {
    let Some(context) = context.as_any().downcast_ref::<tidb_gocontext::Context>().filter(|context| context.can_end())
    else {
        return Ok(None);
    };
    match context.err() {
        Some(err) => Err(Box::new(err)),
        None => Ok(Some(session.session_memory.enter_caller(context))),
    }
}
