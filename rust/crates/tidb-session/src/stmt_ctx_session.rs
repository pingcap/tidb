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


//! The session side of `tidb_executor::stmt_ctx_build`: the session state
//! Go's `ResetContextOfStmt` reads.

use crate::*;

impl tidb_executor::stmt_ctx_build::StmtCtxSession for Session {
    fn txn_redact_diagnostics(&self) -> Option<std::sync::Arc<std::sync::atomic::AtomicBool>> {
        self.txn_ctx.as_ref().map(|txn| std::sync::Arc::clone(&txn.redact_diagnostics))
    }

    fn preprocess_context(&self) -> &dyn tidb_planner::preprocess::PreprocessContext {
        self
    }

    fn store_keyspace_id(&self) -> u32 {
        self.store_keyspace_id
    }



    fn stats_handle(&self) -> std::sync::Arc<tidb_stats_handle::StatsHandle> {
        std::sync::Arc::clone(&self.stats_handle)
    }

    /// The session's own domain's controller (its keyspace's).
    fn resource_group_runtime_state(&self) -> Option<tidb_sessionctx::ResourceGroupRuntimeState> {
        self.domain_services()?
            .domain
            .upgrade()?
            .resource_group_runtime_state()
    }

    /// The session's own domain's RU version (its keyspace's).
    fn ru_version_provider(&self) -> Option<tidb_sessionctx::RuVersionProvider> {
        self.domain_services()?.domain.upgrade()?.ru_version_provider()
    }

    fn statement_chunk_pool_allocator(&self) -> Option<std::sync::Arc<dyn tidb_chunk::alloc::Allocator>> {
        let identity = self.chunk_alloc.identity();
        let mut kept = self.statement_handles.statement_chunk_pool_allocator.borrow_mut();
        let pool = match &*kept {
            Some((built_over, pool)) if *built_over == identity => {
                pool.rearm();
                std::sync::Arc::clone(pool)
            }
            _ => {
                let flag = std::sync::Arc::clone(&self.use_chunk_alloc);
                let pool = std::sync::Arc::new(tidb_chunk::alloc::new_reuse_hook_allocator(
                    tidb_chunk::alloc::new_sync_allocator(self.chunk_alloc.clone()),
                    move || flag.store(true, std::sync::atomic::Ordering::Relaxed),
                ));
                *kept = Some((identity, std::sync::Arc::clone(&pool)));
                pool
            }
        };
        Some(pool)
    }

    fn chunk_pool_valid(&self) -> Option<std::sync::Arc<std::sync::atomic::AtomicBool>> {
        Some(std::sync::Arc::clone(&self.chunk_pool_valid))
    }

    fn statement_chunk_pool_slot(
        &self,
    ) -> Option<std::sync::Arc<tidb_goruntime::sync::Mutex<Option<tidb_executor::stmt_ctx_build::StatementChunkPool>>>> {
        Some(std::sync::Arc::clone(&self.statement_chunk_pool))
    }


    fn result_write_chunk_slot(
        &self,
    ) -> Option<std::sync::Arc<tidb_hack::go_plain::GoPlain<Option<tidb_chunk::chunk::Chunk>>>> {
        self.connection_writes_results
            .then(|| std::sync::Arc::clone(&self.result_write_chunk))
    }


    fn active_resource_group(&self) -> &str {
        &self.active_resource_group
    }


    /// Go `session.GetDomainInfoSchema`: the domain's latest image, not the
    /// one the transaction pinned. A session given no latest-schema source
    /// has only its own catalog.
    fn domain_info_schema(&self) -> std::sync::Arc<tidb_goruntime::sync::Mutex<SessionExtendedInfoSchema>> {
        if let Some(source) = &self.latest_info_schema {
            return std::sync::Arc::new(tidb_goruntime::sync::Mutex::new(
                (*source.latest()).clone(),
            ));
        }
        std::sync::Arc::clone(self.catalog.inner())
    }

    fn is_isolation(&self, isolation: &str) -> bool {
        Session::is_isolation(self, isolation)
    }

    fn read_domain_latest_index_schema(
        &self,
        read: &mut dyn FnMut(Option<&std::sync::Arc<tidb_infoschema::table_source::LatestIndexSchema>>),
    ) {
        match &self.latest_info_schema {
            Some(source) => source.read_latest_index_schema(&mut |schema| read(Some(schema))),
            None => read(self.catalog.inner().lock().ok().as_ref().map(|catalog| catalog.latest_index_schema())),
        }
    }


    fn region_store(&self) -> std::sync::Arc<dyn tidb_kv::region_map::RegionStore> {
        Session::region_store(self)
    }


    fn pushdown_blacklists(&self) -> &tidb_executor::blacklist::PushdownBlacklists {
        &self.pushdown_blacklists
    }

    fn hypo_indexes(&self) -> std::sync::Arc<tidb_variable::hypo_index::HypoIndexes> {
        let hinted = &self.stmt_hints.hinted_hypo_indexes;
        if hinted.is_empty() {
            return std::sync::Arc::clone(&self.hypo_indexes);
        }
        std::sync::Arc::new(self.hypo_indexes.with_hinted(hinted.iter().flat_map(|(database, tables)| {
            tables.iter().flat_map(move |(table, indexes)| {
                indexes.values().map(move |index| (database.as_str(), table.as_str(), index))
            })
        })))
    }

    fn advisory_locks_ref(&self) -> &tidb_sessionctx::advisory_lock_state::AdvisoryLockSession {
        &self.advisory_locks
    }

    fn advisory_locks_mut(&mut self) -> &mut tidb_sessionctx::advisory_lock_state::AdvisoryLockSession {
        &mut self.advisory_locks
    }

    fn binary_prepared_execution_ref(&self) -> &bool {
        &self.binary_prepared_execution
    }

    fn binary_prepared_execution_mut(&mut self) -> &mut bool {
        &mut self.binary_prepared_execution
    }

    fn in_execute_ref(&self) -> &bool {
        &self.in_execute
    }

    fn cost_env_cache_ref(&self) -> &std::cell::RefCell<Option<(u64, Arc<tidb_planner::find_best_task::coster::CostEnv>)>> {
        &self.cost_env_cache
    }

    fn cost_env_cache_mut(&mut self) -> &mut std::cell::RefCell<Option<(u64, Arc<tidb_planner::find_best_task::coster::CostEnv>)>> {
        &mut self.cost_env_cache
    }

    fn current_sql_digest_key_ref(&self) -> &String {
        &self.current_sql_digest_key
    }

    fn current_sql_digest_key_mut(&mut self) -> &mut String {
        &mut self.current_sql_digest_key
    }

    fn executor_first_run_breakpoint_ref(&self) -> &Arc<std::sync::atomic::AtomicBool> {
        &self.executor_first_run_breakpoint
    }

    fn statement_runaway_ref(&self) -> &Arc<tidb_sessionctx::StatementRunaway> {
        &self.statement_runaway
    }

    fn executor_first_run_breakpoint_mut(&mut self) -> &mut Arc<std::sync::atomic::AtomicBool> {
        &mut self.executor_first_run_breakpoint
    }

    fn hypo_tiflash_replicas_ref(&self) -> &Arc<tidb_variable::hypo_index::HypoTiFlashReplicas> {
        &self.hypo_tiflash_replicas
    }

    fn hypo_tiflash_replicas_mut(&mut self) -> &mut Arc<tidb_variable::hypo_index::HypoTiFlashReplicas> {
        &mut self.hypo_tiflash_replicas
    }

    fn local_temporary_tables_ref(&self) -> &Vec<(String, String, tidb_table::tables::TableCommon)> {
        &self.local_temporary_tables
    }

    fn local_temporary_tables_mut(&mut self) -> &mut Vec<(String, String, tidb_table::tables::TableCommon)> {
        &mut self.local_temporary_tables
    }

    fn mpp_query_info_ref(&self) -> &Arc<tidb_executor::MppQueryInfo> {
        &self.mpp_query_info
    }

    fn mpp_query_info_mut(&mut self) -> &mut Arc<tidb_executor::MppQueryInfo> {
        &mut self.mpp_query_info
    }

    fn phase_durations_ref(&self) -> &tidb_variable::phase_durations::SessionPhaseDurations {
        &self.phase_durations
    }

    fn phase_durations_mut(&mut self) -> &mut tidb_variable::phase_durations::SessionPhaseDurations {
        &mut self.phase_durations
    }

    fn planned_apply_ref(&self) -> &Arc<std::sync::atomic::AtomicBool> {
        &self.planned_apply
    }

    fn planned_apply_mut(&mut self) -> &mut Arc<std::sync::atomic::AtomicBool> {
        &mut self.planned_apply
    }

    fn telemetry_info_ref(&self) -> &Arc<tidb_hack::go_plain::GoPlain<tidb_sessionctx::telemetry_info::TelemetryInfo>> {
        &self.telemetry_info
    }

    fn stmt_ctx_shared(&self) -> &Arc<tidb_sessionctx::StmtCtxShared> {
        &self.stmt_ctx_shared
    }

    fn prepared_params_ref(&self) -> &Option<Arc<[Datum]>> {
        &self.prepared_params
    }

    fn prepared_params_mut(&mut self) -> &mut Option<Arc<[Datum]>> {
        &mut self.prepared_params
    }

    fn process_plan_info_ref(&self) -> &Arc<tidb_goruntime::sync::Mutex<tidb_stmtctx::ProcessPlanInfo>> {
        &self.process_plan_info
    }

    fn process_plan_info_mut(&mut self) -> &mut Arc<tidb_goruntime::sync::Mutex<tidb_stmtctx::ProcessPlanInfo>> {
        &mut self.process_plan_info
    }

    fn published_last_insert_id_ref(&self) -> &Arc<tidb_hack::go_plain::GoPlain<Option<u64>>> {
        &self.published_last_insert_id
    }

    fn published_last_insert_id_mut(&mut self) -> &mut Arc<tidb_hack::go_plain::GoPlain<Option<u64>>> {
        &mut self.published_last_insert_id
    }

    fn readonly_user_vars_ref(&self) -> &Arc<std::collections::HashSet<String>> {
        &self.readonly_user_vars
    }

    fn rand_ref(&self) -> &Arc<MysqlRng> {
        &self.vars.rng
    }

    fn builtin_function_usage_inc_fn(&self) -> Arc<dyn Fn(&'static str) + Send + Sync> {
        Arc::clone(self.statement_handles.builtin_function_usage_inc.get_or_init(|| {
            let usage = self.builtin_function_usage_cell();
            Arc::new(move |scalar_func_sig_name| {
                usage
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .inc(scalar_func_sig_name);
            })
        }))
    }

    fn rand_mut(&mut self) -> &mut Arc<MysqlRng> {
        &mut self.vars.rng
    }

    fn retry_auto_ids_ref(&self) -> &Arc<tidb_hack::go_plain::GoPlain<tidb_sessionctx::RetryAutoIds>> {
        &self.retry_auto_ids
    }

    fn retry_auto_ids_mut(&mut self) -> &mut Arc<tidb_hack::go_plain::GoPlain<tidb_sessionctx::RetryAutoIds>> {
        &mut self.retry_auto_ids
    }

    fn row_id_shards_ref(&self) -> &Arc<tidb_hack::go_plain::GoPlain<tidb_sessionctx::RowIdShardGenerator>> {
        &self.row_id_shards
    }

    fn row_id_shards_mut(&mut self) -> &mut Arc<tidb_hack::go_plain::GoPlain<tidb_sessionctx::RowIdShardGenerator>> {
        &mut self.row_id_shards
    }

    fn selected_lock_keys_ref(&self) -> &Option<tidb_sessionctx::select_lock::SelectedLockKeys> {
        &self.selected_lock_keys
    }

    fn selected_lock_keys_mut(&mut self) -> &mut Option<tidb_sessionctx::select_lock::SelectedLockKeys> {
        &mut self.selected_lock_keys
    }

    fn sequence_last_values_ref(&self) -> &Arc<tidb_goruntime::sync::Mutex<HashMap<i64, i64>>> {
        &self.sequence_last_values
    }

    fn sequence_last_values_mut(&mut self) -> &mut Arc<tidb_goruntime::sync::Mutex<HashMap<i64, i64>>> {
        &mut self.sequence_last_values
    }

    fn server_id_getter_ref(&self) -> &Arc<dyn Fn() -> u64 + Send + Sync> {
        &self.server_id_getter
    }

    fn server_id_getter_mut(&mut self) -> &mut Arc<dyn Fn() -> u64 + Send + Sync> {
        &mut self.server_id_getter
    }

    fn session_index_usage_collector_ref(&self) -> &Option<Arc<Mutex<tidb_stats_handle_usage_indexusage::SessionIndexUsageCollector>>> {
        &self.session_index_usage_collector
    }

    fn session_index_usage_collector_mut(&mut self) -> &mut Option<Arc<Mutex<tidb_stats_handle_usage_indexusage::SessionIndexUsageCollector>>> {
        &mut self.session_index_usage_collector
    }

    fn session_memory_ref(&self) -> &tidb_executor::SessionMemory {
        &self.session_memory
    }

    fn session_memory_mut(&mut self) -> &mut tidb_executor::SessionMemory {
        &mut self.session_memory
    }

    fn sql_cpu_usages_ref(&self) -> &Arc<tidb_ppcpuusage::SqlCpuUsages> {
        &self.sql_cpu_usages
    }

    fn sql_cpu_usages_mut(&mut self) -> &mut Arc<tidb_ppcpuusage::SqlCpuUsages> {
        &mut self.sql_cpu_usages
    }

    fn plan_cache_unqualified_ref(&self) -> &Arc<tidb_hack::go_plain::GoPlain<String>> {
        &self.statement_plan_cache_unqualified
    }

    fn staged_writes_ref(&self) -> &std::sync::Arc<tidb_kv::staged_writes::StagedWrites> {
        &self.staged_writes
    }

    fn txn_temporary_tables_ref(&self) -> &tidb_tblctx::temporary_table::TemporaryTables {
        &self.txn_temporary_tables
    }

    fn txn_cached_tables_ref(&self) -> &tidb_tblctx::temporary_table::CachedTables {
        &self.txn_cached_tables
    }

    fn txn_store(&self) -> Option<std::sync::Arc<dyn tidb_kv::storage::TableStorage>> {
        self.transaction_store()
    }

    fn temporary_table_data_ref(&self) -> Option<&tidb_variable::temporary_table_data::SessionData> {
        self.temporary_table_data.as_ref()
    }

    fn staged_writes_mut(&mut self) -> &mut std::sync::Arc<tidb_kv::staged_writes::StagedWrites> {
        &mut self.staged_writes
    }

    fn statement_affected_rows_ref(&self) -> &u64 {
        &self.statement_affected_rows
    }

    fn statement_affected_rows_mut(&mut self) -> &mut u64 {
        &mut self.statement_affected_rows
    }

    fn statement_in_select_ref(&self) -> &bool {
        &self.statement_in_select
    }

    fn statement_in_select_mut(&mut self) -> &mut bool {
        &mut self.statement_in_select
    }

    fn statement_keys_read_ref(&self) -> &Arc<std::sync::atomic::AtomicU64> {
        &self.statement_keys_read
    }

    fn statement_keys_read_mut(&mut self) -> &mut Arc<std::sync::atomic::AtomicU64> {
        &mut self.statement_keys_read
    }

    fn statement_kind_ref(&self) -> &StatementKind {
        &self.statement_kind
    }

    fn statement_kind_mut(&mut self) -> &mut StatementKind {
        &mut self.statement_kind
    }

    fn statement_result_authority_ref(&self) -> &std::cell::RefCell<Option<ResultMaterializationAuthority>> {
        &self.statement_result_authority
    }

    fn statement_result_authority_mut(&mut self) -> &mut std::cell::RefCell<Option<ResultMaterializationAuthority>> {
        &mut self.statement_result_authority
    }

    fn publish_statement_context(&self, tracker: &std::sync::Arc<tidb_memory::Tracker>) {
        if let Some(process) = &self.process {
            process.set_statement_context(std::sync::Arc::clone(tracker), self.statement_exec_details());
        }
    }

    fn sequence_snapshot_cache_ref(&self) -> &std::cell::RefCell<Option<std::sync::Arc<tidb_infoschema::SequenceSnapshot>>> {
        &self.statement_handles.sequence_snapshot_cache
    }

    fn statement_var_cache_ref(&self) -> &std::cell::RefCell<Option<std::sync::Arc<tidb_executor::stmt_ctx_build::StatementVarSnapshot>>> {
        &self.statement_var_cache
    }

    fn statement_var_cache_mut(&mut self) -> &mut std::cell::RefCell<Option<std::sync::Arc<tidb_executor::stmt_ctx_build::StatementVarSnapshot>>> {
        &mut self.statement_var_cache
    }

    fn statement_session_handles(&self) -> std::sync::Arc<tidb_sessionctx::StmtSessionHandles> {
        fn addr<T: ?Sized>(handle: &std::sync::Arc<T>) -> usize {
            std::sync::Arc::as_ptr(handle) as *const () as usize
        }
        // Go's restricted executor reads the session's current values of the
        // variables it inherits: refreshed at every statement.
        let _ = self.restricted_sql_issuer();
        let [sequence_latest, sequence_activator, sequence_process] = self.sequence_write_access_key();
        let key = [
            self.restricted_sql_executor_identity(),
            addr(&self.statement_handles.ddl_owner_info),
            self.min_safe_ts_provider.as_ref().map_or(0, addr),
            addr(&self.executor_first_run_breakpoint),
            addr(&self.telemetry_info),
            self.vars.global_sysvars_identity(),
            self.advisory_locks.identity(),
            addr(&self.statement_handles.related_table_ids_recorder),
            addr(&self.vars.rng),
            addr(&self.builtin_function_usage),
            addr(&self.published_last_insert_id),
            addr(&self.retry_auto_ids),
            addr(&self.row_id_shards),
            addr(&self.planned_apply),
            self.phase_durations.identity(),
            addr(&self.kv_vars().0),
            addr(&self.sql_cpu_usages),
            addr(&self.statement_plan_cache_unqualified),
            self.statement_kv_context.identity(),
            addr(&self.stats_handle),
            addr(&self.sequence_last_values),
            addr(&self.regions),
            self.vars.current_tso.identity(),
            self.context_values
                .get(tidb_breakpoint::NOTIFY_BREAK_POINT_FUNC_KEY)
                .and_then(|value| value.downcast_ref::<std::sync::Arc<dyn Fn(String) + Send + Sync + 'static>>())
                .map_or(0, addr),
            self.point_plan_val.as_ref().map_or(0, addr),
            self.temporary_table_data.as_ref().map_or(0, addr),
            sequence_latest,
            sequence_activator,
            sequence_process,
        ];
        let mut cached = self.statement_handles.session_handles.borrow_mut();
        if let Some((built_from, handles)) = &*cached {
            if *built_from == key {
                // The key must name every handle: a test build checks the kept
                // bundle against a fresh one.
                if tidb_intest::in_test() {
                    let fresh = tidb_executor::stmt_ctx_build::build_statement_session_handles(self);
                    let differing = differing_session_handles(handles, &fresh);
                    assert!(differing.is_empty(), "session handles changed without a key change: {differing:?}");
                }
                return std::sync::Arc::clone(handles);
            }
        }
        let handles = std::sync::Arc::new(tidb_executor::stmt_ctx_build::build_statement_session_handles(self));
        *cached = Some((key, std::sync::Arc::clone(&handles)));
        handles
    }

    fn current_db_shared(&self) -> Option<std::sync::Arc<str>> {
        let db = &self.vars.current_db;
        if db.is_empty() {
            return None;
        }
        let mut cached = self.statement_handles.current_db.borrow_mut();
        match &*cached {
            Some(shared) if **shared == **db => Some(std::sync::Arc::clone(shared)),
            _ => {
                let shared: std::sync::Arc<str> = std::sync::Arc::from(db.as_str());
                *cached = Some(std::sync::Arc::clone(&shared));
                Some(shared)
            }
        }
    }

    fn column_stats_usage_updater(&self) -> Option<&tidb_sessionctx::ColStatsUsageUpdater> {
        self.statement_handles
            .column_stats_usage
            .get_or_init(|| tidb_executor::stmt_ctx_build::col_stats_usage_updater(&self.stats_collector))
            .as_ref()
    }

    fn stmt_hints_ref(&self) -> &tidb_hint::StmtHints {
        &self.stmt_hints
    }

    fn stmt_hints_mut(&mut self) -> &mut tidb_hint::StmtHints {
        &mut self.stmt_hints
    }

    fn txn_writes_ref(&self) -> &std::sync::Arc<tidb_variable::table_delta::TxnWrites> {
        &self.txn_writes
    }

    fn txn_writes_mut(&mut self) -> &mut std::sync::Arc<tidb_variable::table_delta::TxnWrites> {
        &mut self.txn_writes
    }


    fn has_statement_snapshot(&self) -> bool {
        self.statement_snapshot.is_some()
    }

    fn statement_snapshot_ts(&self) -> Option<u64> {
        self.statement_snapshot.as_ref().map(|(ts, _)| *ts)
    }


    fn in_transaction(&self) -> bool {
        Session::in_transaction(self)
    }

    fn server_status_in_trans(&self) -> bool {
        Session::server_status_in_trans(self)
    }

    fn stmt_rc_check_ts(&self) -> bool {
        self.stmt_rc_check_ts
    }

    fn tiflash_fallback(&self) -> bool {
        self.tiflash_fallback
    }

    fn txn_plan_advisor(&self) -> Option<std::sync::Arc<dyn tidb_sessionctx::TxnPlanAdvisor>> {
        Session::txn_plan_advisor(self)
    }

    fn tiflash_cluster_info(&self) -> Option<&std::sync::Arc<dyn tidb_sessionctx::TiFlashClusterInfo>> {
        self.statement_handles
            .tiflash_cluster
            .get_or_init(|| {
                self.cluster_topology.as_ref().map(|topology| {
                    std::sync::Arc::new(crate::tiflash_cluster::SessionTiFlashCluster {
                        topology: std::sync::Arc::clone(topology),
                        diagnostics: self.cluster_diagnostics.clone(),
                    }) as std::sync::Arc<dyn tidb_sessionctx::TiFlashClusterInfo>
                })
            })
            .as_ref()
    }

    fn stmt_weak_consistency(&self) -> bool {
        self.stmt_weak_consistency
    }


    fn is_autocommit(&self) -> bool {
        Session::is_autocommit(self)
    }


    fn statement_is_pessimistic(&self) -> bool {
        Session::statement_is_pessimistic(self)
    }




    fn with_catalog_mut<T>(
        &mut self,
        body: impl FnOnce(&mut tidb_infoschema::SessionExtendedInfoSchema) -> Result<T, DriverError>,
    ) -> Result<T, DriverError> {
        Session::with_catalog_mut(self, body)
    }

    fn with_catalog_retrieving<T>(
        &mut self,
        ctx: &tidb_sessionctx::StmtContext,
        attempt: impl FnMut(&mut tidb_infoschema::SessionExtendedInfoSchema) -> Result<T, DriverError>,
    ) -> Result<T, DriverError> {
        Session::with_catalog_retrieving(self, ctx, attempt)
    }

    fn statement_txn_mode(&self) -> SessionTxnMode {
        Session::statement_txn_mode(self)
    }

    fn txn_is_stale_read(&self) -> bool {
        Session::txn_is_stale_read(self)
    }

    fn statement_hooks(&self) -> Option<std::sync::Arc<dyn tidb_sessionctx::StatementHooks>> {
        Session::statement_hooks(self)
    }

    fn statement_kv_exec_counter(
        &self,
    ) -> tidb_topsql_stmtstats::KvExecCounterHandle {
        self.statement_observation
            .as_ref()
            .map(|o| o.kv_exec_counter.clone())
            .unwrap_or_default()
    }

    fn statement_kv_context_cell(&self) -> tidb_kv::StatementKvContextCell {
        Session::statement_kv_context_cell(self)
    }

    fn kv_vars(&self) -> tidb_kv::KvVars {
        Session::kv_vars(self)
    }

    fn statement_ruv2_metrics(&self) -> Option<std::sync::Arc<tidb_execdetails::ruv2_metrics::RUV2Metrics>> {
        self.statement_observation
            .as_ref()
            .map(|observation| std::sync::Arc::clone(&observation.ruv2_metrics))
    }

    fn statement_exec_details(&self) -> Option<Arc<tidb_execdetails::exec_details::SyncExecDetails>> {
        self.statement_observation.as_ref().map(|observation| Arc::clone(&observation.cop_stats))
    }

    fn effective_replica_read(
        &self,
        mode: tidb_kv::ReplicaReadType,
        read_only: bool,
    ) -> tidb_kv::ReplicaReadType {
        Session::effective_replica_read(self, mode, read_only)
    }

    fn current_tso(&self) -> tidb_exprctx::CurrentTso {
        Session::current_tso(self).clone()
    }

    fn with_txn_catalog<T>(&self, body: impl FnOnce(&SessionExtendedInfoSchema) -> T, ) -> Result<T, DriverError> {
        Session::with_txn_catalog(self, body)
    }

    fn sys_warning_count(&self) -> usize {
        Session::sys_warning_count(self)
    }

    /// Go's matching hook on `error_count`, `s.SysErrorCount`.
    fn sys_error_count(&self) -> usize {
        self.vars.sys_error_count
    }

    fn sql_executor(&self) -> Option<std::sync::Arc<dyn tidb_sqlexec::RestrictedSqlExecutor>> {
        Session::restricted_sql_executor(self)
    }

    /// A session with no owner manager runs its node's DDL itself, as Go's
    /// mock store's one node is the owner.
    fn ddl_owner_info(&self) -> Option<std::sync::Arc<dyn Fn() -> bool + Send + Sync>> {
        Some(self.statement_handles.ddl_owner_info())
    }

    fn session_txn_future(&self) -> Option<std::sync::Arc<dyn tidb_sessionctx::SessionTxnFuture>> {
        Some(self.pipelined_dml_decision())
    }

    fn stale_tso_timestamp(&self) -> Option<f64> {
        self.stale_tso_now
    }

    fn min_safe_ts_provider(&self) -> Option<tidb_sessionctx::MinSafeTsProvider> {
        self.min_safe_ts_provider.clone()
    }

    /// Kept while the handles it closes over stay the same: they are part of
    /// [`Self::statement_session_handles`]' key.
    fn sequence_write_access(&self) -> Option<tidb_sessionctx::SequenceWriteAccess> {
        let latest = self.latest_info_schema.clone()?;
        let key = self.sequence_write_access_key();
        let mut cached = self.statement_handles.sequence_write_access.borrow_mut();
        if let Some((built_from, access)) = &*cached {
            if *built_from == key {
                return Some(std::sync::Arc::clone(access));
            }
        }
        let process = self.process.as_ref().map(tidb_sessmgr::ProcessGuard::transaction_updater);
        let activate = self.statement_txn_activator.clone();
        let access: tidb_sessionctx::SequenceWriteAccess = std::sync::Arc::new(move |sequence_id, db: &str, can_write: &dyn Fn(&str) -> bool| {
            if let Some(process) = &process {
                process.transaction_related_table(sequence_id);
            }
            if let Some(activate) = &activate {
                activate();
            }
            let latest = latest.latest();
            let Some(database) = latest.schema_by_name(db) else {
                return Ok(());
            };
            let info = database.read();
            if !info.read_only || can_write(info.name.lowercase()) {
                return Ok(());
            }
            Err(tidb_dbterror::ERR_SCHEMA_IN_READ_ONLY_MODE.gen_with_stack_by_args(&[info.name.original().into()]))
        });
        *cached = Some((key, std::sync::Arc::clone(&access)));
        Some(access)
    }

    fn statement_privilege_checks(&self) -> tidb_executor::stmt_ctx_build::StatementPrivilegeChecks {
        Session::statement_privilege_checks(self)
    }

    fn pessimistic_constraint_check_in_place(&self) -> bool {
        Session::pessimistic_constraint_check_in_place(self)
    }

    /// The node's followed cluster schema version, or 0 for a tier with no
    /// cluster to follow -- the same source `ADMIN SHOW DDL` reports. This is
    /// Go's `domainSchemaVer` in `preprocess.go:2264` (the LATEST domain
    /// version, not the transaction's pinned one), which is the version the
    /// metadata-lock recording stamps a table's first use with.
    /// Go `GetRelatedTableForMDL().Store(id, domainSchemaVer)` as the planner
    /// reaches it from `buildDataSource`: each stored table it binds -- a
    /// view's body included -- joins the transaction's map at the node's
    /// schema version then. `None` when this statement locks nothing.
    fn mdl_related_table_recorder(&self) -> Option<tidb_variable::MdlRelatedTableRecorder> {
        fn addr<T: ?Sized>(handle: &std::sync::Arc<T>) -> usize {
            std::sync::Arc::as_ptr(handle) as *const () as usize
        }
        let mode = self.mdl_statement_locks;
        if mode == MdlStatementLocks::Off {
            return None;
        }
        // The recorder depends on these alone: statements share it until one
        // changes.
        let key = [
            addr(self.mdl_related_tables.as_ref()?),
            addr(&self.mdl_statement_tables),
            self.cluster_schema_version.as_ref().map_or(0, addr),
            self.process.as_ref().map_or(0, |process| std::ptr::from_ref(process.registry()) as usize),
            self.process.as_ref().map_or(0, |process| process.id() as usize),
            usize::from(self.latest_info_schema_for_mdl().is_some()),
        ];
        let mut cached = self.statement_handles.mdl_recorder.borrow_mut();
        if let Some((cached_mode, built_from, recorder)) = &*cached {
            if *cached_mode == mode && *built_from == key {
                return Some(std::sync::Arc::clone(recorder));
            }
        }
        let recorder = self.build_mdl_related_table_recorder(mode)?;
        *cached = Some((mode, key, std::sync::Arc::clone(&recorder)));
        Some(recorder)
    }

    fn related_table_ids_recorder(&self) -> Option<tidb_variable::MdlRelatedTableRecorder> {
        Some(self.statement_handles.related_table_ids_recorder())
    }

    fn locked_tables(&self) -> Option<tidb_sessionctx::LockedTables> {
        Session::statement_locked_tables(self)
    }

    fn table_lock_context(&self) -> Option<tidb_sessionctx::SessionTableLocks> {
        Some(self.locked_tables.clone())
    }

    fn point_plan_val(&self) -> Option<std::sync::Arc<dyn std::any::Any + Send + Sync>> {
        self.point_plan_val.clone()
    }

    fn current_resource_group(&self) -> &str {
        Session::current_resource_group(self)
    }

    fn breakpoint_notify_func(&self) -> Option<Arc<dyn Fn(String) + Send + Sync + 'static>> {
        self.context_values
            .get(tidb_breakpoint::NOTIFY_BREAK_POINT_FUNC_KEY)
            .and_then(|value| value.downcast_ref::<Arc<dyn Fn(String) + Send + Sync + 'static>>())
            .cloned()
    }
}


/// The handles `kept` and `fresh` do not share, by field name: the check
/// that [`Session::statement_session_handles`]' key covers every handle.
fn differing_session_handles(
    kept: &tidb_sessionctx::StmtSessionHandles,
    fresh: &tidb_sessionctx::StmtSessionHandles,
) -> Vec<&'static str> {
    fn same<T: ?Sized>(a: &Option<std::sync::Arc<T>>, b: &Option<std::sync::Arc<T>>) -> bool {
        match (a, b) {
            (Some(a), Some(b)) => std::sync::Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        }
    }
    let stats = |handles: &tidb_sessionctx::StmtSessionHandles| {
        handles
            .stats_handle
            .as_ref()
            .and_then(|any| any.downcast_ref::<std::sync::Arc<tidb_stats_handle::StatsHandle>>())
            .map(std::sync::Arc::as_ptr)
    };
    let checks: [(&'static str, bool); 27] = [
        ("current_tso", kept.current_tso.identity() == fresh.current_tso.identity()),
        ("breakpoint_notify_func", same(&kept.breakpoint_notify_func, &fresh.breakpoint_notify_func)),
        ("point_plan_val", same(&kept.point_plan_val, &fresh.point_plan_val)),
        ("temporary_table_data", same(&kept.temporary_table_data, &fresh.temporary_table_data)),
        ("sql_executor", same(&kept.sql_executor, &fresh.sql_executor)),
        ("ddl_owner_info", same(&kept.ddl_owner_info, &fresh.ddl_owner_info)),
        ("min_safe_ts_provider", same(&kept.min_safe_ts_provider, &fresh.min_safe_ts_provider)),
        ("before_executor_first_run", std::sync::Arc::ptr_eq(&kept.before_executor_first_run, &fresh.before_executor_first_run)),
        ("telemetry_info", std::sync::Arc::ptr_eq(&kept.telemetry_info, &fresh.telemetry_info)),
        ("global_sysvars", same(&kept.global_sysvars, &fresh.global_sysvars)),
        ("advisory_locks", kept.advisory_locks.identity() == fresh.advisory_locks.identity()),
        ("sequence_write_access", same(&kept.sequence_write_access, &fresh.sequence_write_access)),
        ("related_table_ids", same(&kept.related_table_ids, &fresh.related_table_ids)),
        ("rand_session", same(&kept.rand_session, &fresh.rand_session)),
        ("builtin_function_usage_inc", same(&kept.builtin_function_usage_inc, &fresh.builtin_function_usage_inc)),
        ("last_insert_id", std::sync::Arc::ptr_eq(&kept.last_insert_id, &fresh.last_insert_id)),
        ("retry_auto_ids", std::sync::Arc::ptr_eq(&kept.retry_auto_ids, &fresh.retry_auto_ids)),
        ("row_id_shards", std::sync::Arc::ptr_eq(&kept.row_id_shards, &fresh.row_id_shards)),
        ("planned_apply", std::sync::Arc::ptr_eq(&kept.planned_apply, &fresh.planned_apply)),
        ("phase_durations", kept.phase_durations.identity() == fresh.phase_durations.identity()),
        ("kv_vars", std::sync::Arc::ptr_eq(&kept.kv_vars.0, &fresh.kv_vars.0)),
        ("sql_cpu_usages", same(&kept.sql_cpu_usages, &fresh.sql_cpu_usages)),
        ("plan_cache_unqualified", same(&kept.plan_cache_unqualified, &fresh.plan_cache_unqualified)),
        (
            "statement_kv_context",
            kept.statement_kv_context.as_ref().map(tidb_kv::StatementKvContextCell::identity)
                == fresh.statement_kv_context.as_ref().map(tidb_kv::StatementKvContextCell::identity),
        ),
        ("stats_handle", stats(kept) == stats(fresh)),
        ("sequence_state", std::sync::Arc::ptr_eq(&kept.sequence_state, &fresh.sequence_state)),
        ("regions", std::sync::Arc::ptr_eq(&kept.regions.0, &fresh.regions.0)),
    ];
    checks.into_iter().filter(|(_, same)| !same).map(|(name, _)| name).collect()
}
