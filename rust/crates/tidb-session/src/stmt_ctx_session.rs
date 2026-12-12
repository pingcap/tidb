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

    fn chunk_allocator(&self) -> Option<tidb_chunk::alloc::ChunkAllocator> {
        Some(self.chunk_alloc.clone())
    }

    fn chunk_pool_valid(&self) -> Option<std::sync::Arc<std::sync::atomic::AtomicBool>> {
        Some(std::sync::Arc::clone(&self.chunk_pool_valid))
    }

    fn statement_chunk_pool_slot(
        &self,
    ) -> Option<std::sync::Arc<tidb_goruntime::sync::Mutex<Option<tidb_executor::stmt_ctx_build::StatementChunkPool>>>> {
        Some(std::sync::Arc::clone(&self.statement_chunk_pool))
    }

    fn use_chunk_alloc_flag(&self) -> Option<std::sync::Arc<std::sync::atomic::AtomicBool>> {
        Some(std::sync::Arc::clone(&self.use_chunk_alloc))
    }

    fn result_write_chunk_slot(
        &self,
    ) -> Option<std::sync::Arc<tidb_goruntime::sync::Mutex<Option<tidb_chunk::chunk::Chunk>>>> {
        self.connection_writes_results
            .then(|| std::sync::Arc::clone(&self.result_write_chunk))
    }


    fn active_resource_group(&self) -> &str {
        &self.active_resource_group
    }


    fn domain_info_schema(&self) -> std::sync::Arc<tidb_goruntime::sync::Mutex<SessionExtendedInfoSchema>> {
        std::sync::Arc::clone(self.catalog.inner())
    }


    fn region_store(&self) -> std::sync::Arc<dyn tidb_kv::region_map::RegionStore> {
        Session::region_store(self)
    }


    fn pushdown_blacklists(&self) -> &tidb_executor::blacklist::PushdownBlacklists {
        &self.pushdown_blacklists
    }

    fn hypo_indexes(&self) -> std::sync::Arc<tidb_variable::hypo_index::HypoIndexes> {
        std::sync::Arc::clone(&self.hypo_indexes)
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

    fn telemetry_info_ref(&self) -> &Arc<tidb_goruntime::sync::Mutex<tidb_sessionctx::telemetry_info::TelemetryInfo>> {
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

    fn top_profiling_registration(&self) -> Option<Arc<dyn Fn() + Send + Sync>> {
        self.statement_top_profiling_registration()
    }

    fn process_plan_info_mut(&mut self) -> &mut Arc<tidb_goruntime::sync::Mutex<tidb_stmtctx::ProcessPlanInfo>> {
        &mut self.process_plan_info
    }

    fn published_last_insert_id_ref(&self) -> &Arc<tidb_goruntime::sync::Mutex<Option<u64>>> {
        &self.published_last_insert_id
    }

    fn published_last_insert_id_mut(&mut self) -> &mut Arc<tidb_goruntime::sync::Mutex<Option<u64>>> {
        &mut self.published_last_insert_id
    }

    fn readonly_user_vars_ref(&self) -> &Arc<std::collections::HashSet<String>> {
        &self.readonly_user_vars
    }

    fn rand_ref(&self) -> &Arc<MysqlRng> {
        &self.vars.rng
    }

    fn builtin_function_usage_inc_fn(&self) -> Arc<dyn Fn(&str) + Send + Sync> {
        let usage = self.builtin_function_usage_cell();
        Arc::new(move |scalar_func_sig_name| {
            usage
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .inc(scalar_func_sig_name);
        })
    }

    fn rand_mut(&mut self) -> &mut Arc<MysqlRng> {
        &mut self.vars.rng
    }

    fn retry_auto_ids_ref(&self) -> &Arc<tidb_goruntime::sync::Mutex<tidb_sessionctx::RetryAutoIds>> {
        &self.retry_auto_ids
    }

    fn retry_auto_ids_mut(&mut self) -> &mut Arc<tidb_goruntime::sync::Mutex<tidb_sessionctx::RetryAutoIds>> {
        &mut self.retry_auto_ids
    }

    fn row_id_shards_ref(&self) -> &Arc<tidb_goruntime::sync::Mutex<tidb_sessionctx::RowIdShardGenerator>> {
        &self.row_id_shards
    }

    fn row_id_shards_mut(&mut self) -> &mut Arc<tidb_goruntime::sync::Mutex<tidb_sessionctx::RowIdShardGenerator>> {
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

    fn plan_cache_unqualified_ref(&self) -> &Arc<tidb_goruntime::sync::Mutex<String>> {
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

    fn txn_store(&self) -> Option<Box<dyn tidb_kv::storage::TableStorage>> {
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

    fn publish_statement_tracker(&self, tracker: &std::sync::Arc<tidb_memory::Tracker>) {
        if let Some(process) = &self.process {
            process.set_statement_tracker(std::sync::Arc::clone(tracker));
        }
    }

    fn statement_var_cache_ref(&self) -> &std::cell::RefCell<Option<std::sync::Arc<tidb_executor::stmt_ctx_build::StatementVarSnapshot>>> {
        &self.statement_var_cache
    }

    fn statement_var_cache_mut(&mut self) -> &mut std::cell::RefCell<Option<std::sync::Arc<tidb_executor::stmt_ctx_build::StatementVarSnapshot>>> {
        &mut self.statement_var_cache
    }

    fn stats_collector_ref(&self) -> &Option<std::sync::Arc<tidb_stats_handle_usage::SessionStatsItem>> {
        &self.stats_collector
    }

    fn stats_collector_mut(&mut self) -> &mut Option<std::sync::Arc<tidb_stats_handle_usage::SessionStatsItem>> {
        &mut self.stats_collector
    }

    fn stmt_hints_ref(&self) -> &tidb_hint::StmtHints {
        &self.stmt_hints
    }

    fn stmt_hints_mut(&mut self) -> &mut tidb_hint::StmtHints {
        &mut self.stmt_hints
    }

    fn transaction_table_delta_ref(&self) -> &std::sync::Arc<tidb_variable::table_delta::TableDeltaMap> {
        &self.transaction_table_delta
    }

    fn transaction_table_delta_mut(&mut self) -> &mut std::sync::Arc<tidb_variable::table_delta::TableDeltaMap> {
        &mut self.transaction_table_delta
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

    fn tiflash_cluster_info(&self) -> Option<std::sync::Arc<dyn tidb_sessionctx::TiFlashClusterInfo>> {
        self.cluster_topology.as_ref().map(|topology| {
            std::sync::Arc::new(crate::tiflash_cluster::SessionTiFlashCluster {
                topology: std::sync::Arc::clone(topology),
                diagnostics: self.cluster_diagnostics.clone(),
            }) as std::sync::Arc<dyn tidb_sessionctx::TiFlashClusterInfo>
        })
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

    fn statement_txn_mode(&self) -> SessionTxnMode {
        Session::statement_txn_mode(self)
    }

    fn txn_is_stale_read(&self) -> bool {
        Session::txn_is_stale_read(self)
    }

    fn statement_phase_observer(&self) -> Option<Arc<dyn Fn(tidb_sessionctx::StatementPhase) + Send + Sync>> {
        Session::statement_phase_observer(self)
    }

    fn statement_kv_exec_counter(&self) -> tidb_topsql_stmtstats::KvExecCounterHandle {
        Session::statement_kv_exec_counter(self)
    }

    fn statement_kv_context_cell(&self) -> tidb_kv::StatementKvContextCell {
        Session::statement_kv_context_cell(self)
    }

    fn statement_ruv2_metrics(&self) -> Option<std::sync::Arc<tidb_execdetails::ruv2_metrics::RUV2Metrics>> {
        self.statement_observation
            .as_ref()
            .map(|observation| std::sync::Arc::clone(&observation.ruv2_metrics))
    }

    fn statement_cop_response_sink(&self) -> Option<Arc<dyn tidb_distsql::select_response::CopResponseSink>> {
        Session::statement_cop_response_sink(self)
    }

    fn effective_replica_read(
        &self,
        mode: tidb_kv::ReplicaReadType,
        read_only: bool,
    ) -> tidb_kv::ReplicaReadType {
        Session::effective_replica_read(self, mode, read_only)
    }

    fn current_tso(&self) -> tidb_exprctx::CurrentTso {
        Session::current_tso(self)
    }

    fn with_txn_catalog<T>(&self, body: impl FnOnce(&SessionExtendedInfoSchema) -> T, ) -> Result<T, DriverError> {
        Session::with_txn_catalog(self, body)
    }

    fn view_definer_privilege_check(&self) -> Option<tidb_sessionctx::ViewDefinerPrivilegeCheck> {
        Session::request_verification_with_user(self)
    }

    fn sys_warning_count(&self) -> usize {
        Session::sys_warning_count(self)
    }

    fn sys_error_count(&self) -> usize {
        Session::sys_error_count(self)
    }

    fn sql_executor(&self) -> Option<std::sync::Arc<dyn tidb_sqlexec::RestrictedSqlExecutor>> {
        Session::restricted_sql_executor(self)
    }

    /// A session with no owner manager runs its node's DDL itself, as Go's
    /// mock store's one node is the owner.
    fn ddl_owner_info(&self) -> Option<std::sync::Arc<dyn Fn() -> bool + Send + Sync>> {
        let owner = self.ddl_owner_manager.clone();
        Some(std::sync::Arc::new(move || owner.as_ref().is_none_or(|owner| owner.is_owner())))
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

    fn session_privilege_check(&self) -> Option<tidb_sessionctx::SessionPrivilegeCheck> {
        Session::session_privilege_check(self)
    }

    fn schema_read_only_write_check(&self) -> Option<tidb_sessionctx::SchemaReadOnlyWriteCheck> {
        Session::schema_read_only_write_check(self)
    }

    fn sequence_read_only_check(&self) -> Option<tidb_sessionctx::SequenceReadOnlyCheck> {
        Session::sequence_read_only_check(self)
    }

    fn dynamic_privilege_check(&self) -> Option<tidb_sessionctx::DynamicPrivilegeCheck> {
        Session::dynamic_privilege_check(self)
    }

    fn pessimistic_constraint_check_in_place(&self) -> bool {
        Session::pessimistic_constraint_check_in_place(self)
    }

    fn mdl_related_table_recorder(&self) -> Option<tidb_variable::MdlRelatedTableRecorder> {
        Session::mdl_related_table_recorder(self)
    }

    fn related_table_ids_recorder(&self) -> Option<tidb_variable::MdlRelatedTableRecorder> {
        let ids = std::sync::Arc::clone(&self.stmt_related_table_ids);
        Some(std::sync::Arc::new(move |id| {
            ids.lock().unwrap_or_else(std::sync::PoisonError::into_inner).insert(id);
        }))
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
        Session::breakpoint_notify_func(self)
    }

    fn observe_parse_duration(&self, seconds: f64, internal: bool) {
        tidb_metrics::session::observe_parse_duration(seconds, internal);
    }
}
