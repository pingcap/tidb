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

//! Go `session.go`'s telemetry: `updateTelemetryMetric`, `ExecuteStmt`'s
//! execution and TiFlash counts, and the builtin-function usage `Close`
//! hands over.

use std::sync::atomic::Ordering;
use std::sync::PoisonError;

use tidb_metrics::telemetry as m;
use tidb_sessionctx::telemetry_info::TelemetryInfo;

use crate::Session;

/// Go's `sessionctx.Context` as telemetry reads it.
impl tidb_telemetry::Session for Session {
    fn get_global_sys_var(&self, name: &str) -> Result<String, String> {
        self.vars.global_sysvars().get(name).map_err(|error| format!("{error:?}"))
    }

    fn cost_model_version(&self) -> i64 {
        self.vars
            .system_value(tidb_vardef::tidb_vars::TIDB_COST_MODEL_VERSION)
            .ok()
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(0)
    }

    fn enable_paging(&self) -> bool {
        self.vars
            .system_value(tidb_vardef::tidb_vars::TIDB_ENABLE_PAGING)
            .is_ok_and(|value| tidb_vardef::option_values::tidb_opt_on(&value))
    }

    fn exec_restricted_sql(&self, sql: &str) -> Result<Vec<Vec<tidb_datatype::Datum>>, String> {
        tidb_executor::memtable_reader::exec_restricted_sql_over(
            &tidb_gocontext::Context::background(),
            self.restricted_sql_executor().as_deref(),
            tidb_kv::INTERNAL_TXN_TELEMETRY,
            sql,
            &[],
        )
            .map_err(|error| error.to_string())
    }

    fn refresh_txn_ctx(&mut self) -> Result<(), String> {
        // Go `RefreshTxnCtx`: commit, then `sessiontxn.NewTxn`.
        let mut conn = self.node_conn();
        conn.commit_txn().map_err(|error| error.message.clone())?;
        conn.new_txn(tidb_ast::TransactionMode::Default)
            .map_err(|error| error.message.clone())
    }

    fn info_schema(&self) -> std::sync::Arc<tidb_infoschema::SessionExtendedInfoSchema> {
        match &self.node {
            Some(node) => node.latest_info_schema(),
            None => std::sync::Arc::new(
                self.shared_catalog()
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone(),
            ),
        }
    }
}

impl Session {
    /// Go `Compile`'s `Ti: &TelemetryInfo{}`: a statement starts with none.
    pub(crate) fn reset_telemetry_info(&self) {
        *self.telemetry_info.write() = TelemetryInfo::default();
    }

    /// The statement-level half of Go's executor build: `setTelemetryInfo`
    /// for a DDL and the account-lock count of CREATE/ALTER USER.
    pub(crate) fn set_statement_telemetry_info(&self, stmt: &tidb_ast::Stmt) {
        tidb_executor::builder_telemetry::record_statement_telemetry(
            &mut self.telemetry_info.write(),
            stmt,
        );
    }

    /// Go `session.updateTelemetryMetric`, after the statement's `Exec`.
    pub(crate) fn update_telemetry_metric(&self) {
        update_telemetry_metric_of(&self.telemetry_info, self.vars.restricted_sql, self.vars.store_batch_size());
    }

    /// Go `ExecuteStmt`'s count of a statement that ran without error.
    pub(crate) fn count_executed_statement(&self) {
        count_executed_statement_of(&self.telemetry_info, self.vars.restricted_sql);
    }

    /// The running statement's telemetry, detached from the session for a
    /// caller that hands the session to the record set it opens.
    pub(crate) fn statement_telemetry(&self) -> StatementTelemetry {
        StatementTelemetry {
            info: std::sync::Arc::clone(&self.telemetry_info),
            internal: self.vars.restricted_sql,
            store_batch_size: self.vars.store_batch_size(),
        }
    }


    /// What Go charges a finished statement's lock details to: `Exec`'s
    /// deferred lock histograms, `FinishExecuteStmt`'s fair-locking statement
    /// counters, and -- for a statement that succeeded inside a transaction
    /// still open -- `Exec`'s `TxnCtx` flags.
    pub(crate) fn finish_statement_lock_details(&mut self, succeeded: bool) {
        let context = &self.statement_kv_context;
        let fair = context.with_lock_details(|details| {
            if let Some(exclusive) = &details.exclusive {
                if exclusive.lock_keys > 0 {
                    tidb_metrics::session::STATEMENT_LOCK_KEYS_COUNT.observe(f64::from(exclusive.lock_keys));
                }
                if context.pessimistic_lock_started() && !exclusive.total_time.is_zero() {
                    tidb_metrics::client_go_metrics::observe_pessimistic_lock_keys_duration(
                        exclusive.total_time.as_secs_f64(),
                    );
                }
            }
            if let Some(shared) = details.shared.as_ref().filter(|shared| shared.lock_keys > 0) {
                tidb_metrics::session::STATEMENT_SHARED_LOCK_KEYS_COUNT.observe(f64::from(shared.lock_keys));
            }
            fair_locking_of(details)
        });
        let Some((used, effective)) = fair else {
            return;
        };
        if used {
            tidb_metrics::session::FAIR_LOCKING_STMT_USED.inc();
            if effective {
                tidb_metrics::session::FAIR_LOCKING_STMT_EFFECTIVE.inc();
            }
        }
        if succeeded && used && self.in_transaction() {
            self.txn_fair_locking.0 = true;
            self.txn_fair_locking.1 |= effective;
        }
    }

    /// Go `FinishExecuteStmt`'s transaction counters once a commit ran,
    /// with the committing statement's own locks when it is an autocommit
    /// statement whose observation is still running.
    pub(crate) fn finish_txn_fair_locking(&mut self, autocommit_statement: bool) {
        let (mut used, mut effective) = std::mem::take(&mut self.txn_fair_locking);
        if autocommit_statement {
            let (statement_used, statement_effective) =
                self.statement_kv_context.with_lock_details(fair_locking_of).unwrap_or_default();
            used |= statement_used;
            effective |= statement_used && statement_effective;
        }
        if used {
            tidb_metrics::session::FAIR_LOCKING_TXN_USED.inc();
        }
        if effective {
            tidb_metrics::session::FAIR_LOCKING_TXN_EFFECTIVE.inc();
        }
    }

    /// A rolled-back transaction's flags end with it.
    pub(crate) fn reset_txn_fair_locking(&mut self) {
        self.txn_fair_locking = (false, false);
    }

    /// Go `executor.Compile`'s `CountStmtNode`: a compiled statement is
    /// counted under its label, an EXECUTE under its prepared statement's.
    pub(crate) fn count_stmt_node(&self, stmt: &tidb_ast::Stmt) {
        if let Some(count) = self.stmt_node_count(stmt) {
            count.record();
        }
    }

    /// Go `ExecuteStmt`'s `DurationCompile` and `SessionExecuteCompileDuration`
    /// of a statement that compiled.
    pub(crate) fn observe_compile_duration(&mut self, compiled: std::time::Duration) {
        self.statement_handles.duration_compile = compiled;
        tidb_metrics::session::observe_compile_duration(compiled.as_secs_f64(), self.vars.restricted_sql);
    }

    /// See the `successful_compiles` field.
    pub(crate) fn successful_compiles(&self) -> u64 {
        self.successful_compiles
    }

    /// Whether Go `StmtCtx.StmtType` is still empty when the statement's
    /// metrics are recorded: it failed to compile.
    #[must_use]
    pub fn compile_failed(&self) -> bool {
        self.statement_handles.compile_failed
    }

    /// Whether Go `Compile` has answered an `ExecStmt` for the running
    /// statement.
    pub(crate) fn statement_compiled(&self) -> bool {
        !self.compile_failed()
            && self.statement_observation.as_ref().is_none_or(|observation| {
                let phases = observation.phases.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                phases.compile_finished || phases.execution_started
            })
    }

    /// The running statement's compile failed: Go `ExecuteStmt` returns its
    /// error before there is an `ExecStmt` to run, roll back or record.
    pub(crate) fn set_compile_failed(&mut self) {
        self.statement_handles.compile_failed = true;
    }

    /// [`Self::count_stmt_node`]'s labels, taken before the statement is
    /// planned; [`tidb_executor::compiler::count_stmt_node::StmtNodeCount::record`]
    /// charges them once `Compile` succeeded.
    pub(crate) fn stmt_node_count(
        &self,
        stmt: &tidb_ast::Stmt,
    ) -> Option<tidb_executor::compiler::count_stmt_node::StmtNodeCount> {
        self.stmt_node_count_in_group(stmt, None)
    }

    /// [`Self::stmt_node_count`] with the counted statement's resource group
    /// already resolved by the caller (`None` resolves it here).
    pub(crate) fn stmt_node_count_in_group(
        &self,
        stmt: &tidb_ast::Stmt,
        resource_group: Option<&str>,
    ) -> Option<tidb_executor::compiler::count_stmt_node::StmtNodeCount> {
        let counted = match stmt {
            tidb_ast::Stmt::Session(session) => match &**session {
                tidb_ast::SessionStmt::Execute { name, .. } => {
                    match self.prepared_statements.get(name) {
                        Some(prepared) => prepared.ast.statement(),
                        // Go `GetPreparedStmt` fails `Compile`.
                        None => return None,
                    }
                }
                _ => stmt,
            },
            _ => stmt,
        };
        tidb_executor::compiler::count_stmt_node::stmt_node_count(
            counted,
            &self.vars.current_db,
            self.vars.restricted_sql,
            &resource_group.map_or_else(|| self.statement_resource_group(counted), std::borrow::Cow::Borrowed),
            &|schema, table| {
                tidb_telemetry::Session::info_schema(self)
                    .table_info_by_name(schema, table)
                    .is_some()
            },
        )
    }

    /// Go `session.BuiltinFunctionUsageInc`.
    pub fn builtin_function_usage_inc(&self, scalar_func_sig_name: &'static str) {
        self.builtin_function_usage
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .inc(scalar_func_sig_name);
    }

    /// The session's usage cell, which its planner counts into.
    pub(crate) fn builtin_function_usage_cell(
        &self,
    ) -> std::sync::Arc<tidb_goruntime::sync::Mutex<tidb_telemetry::BuiltinFunctionsUsage>> {
        std::sync::Arc::clone(&self.builtin_function_usage)
    }

    /// Go `session.GetBuiltinFunctionUsage`: a copy of the counts.
    #[must_use]
    pub fn get_builtin_function_usage(&self) -> tidb_telemetry::BuiltinFunctionsUsage {
        self.builtin_function_usage
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Go `session.Close`'s `GlobalBuiltinFunctionsUsage.Collect`.
    pub(crate) fn collect_builtin_function_usage(&self) {
        tidb_telemetry::GLOBAL_BUILTIN_FUNCTIONS_USAGE.collect(&self.get_builtin_function_usage());
    }
}

/// One statement's telemetry cell with the session state
/// `updateTelemetryMetric` reads: Go's `s.isInternal()` and
/// `StoreBatchSize`.
pub(crate) struct StatementTelemetry {
    info: std::sync::Arc<tidb_hack::go_plain::GoPlain<TelemetryInfo>>,
    internal: bool,
    store_batch_size: i64,
}

impl StatementTelemetry {
    /// Go `session.updateTelemetryMetric`.
    pub(crate) fn update_telemetry_metric(&self) {
        update_telemetry_metric_of(&self.info, self.internal, self.store_batch_size);
    }

    /// Go `ExecuteStmt`'s count of a statement that ran without error.
    pub(crate) fn count_executed_statement(&self) {
        count_executed_statement_of(&self.info, self.internal);
    }
}

/// Go `session.updateTelemetryMetric` over the session's telemetry, read in
/// place (the session's own statements take no handle to it).
fn update_telemetry_metric_of(info: &tidb_hack::go_plain::GoPlain<TelemetryInfo>, internal: bool, store_batch_size: i64) {
    if internal {
        return;
    }
    let ti = info.read();
    if ti.use_recursive {
        m::TELEMETRY_CTE_USAGE_RECUR_CTE.inc();
    } else if ti.use_non_recursive {
        m::TELEMETRY_CTE_USAGE_NON_RECUR_CTE.inc();
    } else {
        m::TELEMETRY_CTE_USAGE_NOT_CTE.inc();
    }
    if ti.use_index_merge {
        m::TELEMETRY_INDEX_MERGE_USAGE.inc();
    }
    if ti.use_multi_schema_change {
        m::TELEMETRY_MULTI_SCHEMA_CHANGE_CNT.inc();
    }
    if ti.use_flashback_to_cluster {
        m::TELEMETRY_FLASHBACK_CLUSTER_CNT.inc();
    }
    if ti.use_exchange_partition {
        m::TELEMETRY_EXCHANGE_PARTITION_CNT.inc();
    }
    if let Some(partition) = &ti.partition_telemetry {
        if partition.use_table_partition {
            m::TELEMETRY_TABLE_PARTITION_CNT.inc();
            #[expect(clippy::cast_precision_loss, reason = "Go float64(uint64)")]
            m::TELEMETRY_TABLE_PARTITION_MAX_PARTITIONS_CNT
                .inc_by(partition.table_partition_max_partitions_num as f64);
        }
        for (used, counter) in [
            (partition.use_table_partition_list, &*m::TELEMETRY_TABLE_PARTITION_LIST_CNT),
            (partition.use_table_partition_range, &*m::TELEMETRY_TABLE_PARTITION_RANGE_CNT),
            (partition.use_table_partition_hash, &*m::TELEMETRY_TABLE_PARTITION_HASH_CNT),
            (
                partition.use_table_partition_range_columns,
                &*m::TELEMETRY_TABLE_PARTITION_RANGE_COLUMNS_CNT,
            ),
            (
                partition.use_table_partition_range_columns_gt1,
                &*m::TELEMETRY_TABLE_PARTITION_RANGE_COLUMNS_GT1_CNT,
            ),
            (
                partition.use_table_partition_range_columns_gt2,
                &*m::TELEMETRY_TABLE_PARTITION_RANGE_COLUMNS_GT2_CNT,
            ),
            (
                partition.use_table_partition_range_columns_gt3,
                &*m::TELEMETRY_TABLE_PARTITION_RANGE_COLUMNS_GT3_CNT,
            ),
            (
                partition.use_table_partition_list_columns,
                &*m::TELEMETRY_TABLE_PARTITION_LIST_COLUMNS_CNT,
            ),
            (
                partition.use_create_interval_partition,
                &*m::TELEMETRY_TABLE_PARTITION_CREATE_INTERVAL_PARTITIONS_CNT,
            ),
            (
                partition.use_add_interval_partition,
                &*m::TELEMETRY_TABLE_PARTITION_ADD_INTERVAL_PARTITIONS_CNT,
            ),
            (
                partition.use_drop_interval_partition,
                &*m::TELEMETRY_TABLE_PARTITION_DROP_INTERVAL_PARTITIONS_CNT,
            ),
            (partition.use_compact_table_partition, &*m::TELEMETRY_COMPACT_PARTITION_CNT),
            (partition.use_reorganize_partition, &*m::TELEMETRY_REORGANIZE_PARTITION_CNT),
        ] {
            if used {
                counter.inc();
            }
        }
    }
    if let Some(account_lock) = &ti.account_lock_telemetry {
        use crate::session_metrics as sm;
        #[expect(clippy::cast_precision_loss, reason = "Go float64(int64)")]
        {
            sm::TELEMETRY_LOCK_USER_USAGE.inc_by(account_lock.lock_user as f64);
            sm::TELEMETRY_UNLOCK_USER_USAGE.inc_by(account_lock.unlock_user as f64);
            sm::TELEMETRY_CREATE_OR_ALTER_USER_USAGE.inc_by(account_lock.create_or_alter_user as f64);
        }
    }
    if ti.use_table_lookup && store_batch_size > 0 {
        m::TELEMETRY_STORE_BATCHED_QUERY_CNT.inc();
    }
}

/// Go `ExecuteStmt`'s count of a statement that ran without error.
fn count_executed_statement_of(info: &tidb_hack::go_plain::GoPlain<TelemetryInfo>, internal: bool) {
    if internal || !tidb_config::config_tree::config::get_global_config().enable_telemetry {
        return;
    }
    tidb_telemetry::CURRENT_EXECUTE_COUNT.fetch_add(1, Ordering::Relaxed);
    let ti = info.read();
    if ti.tiflash_push_down {
        tidb_telemetry::CURRENT_TIFLASH_PUSH_DOWN_COUNT.fetch_add(1, Ordering::Relaxed);
    }
    if ti.tiflash_exchange_push_down {
        tidb_telemetry::CURRENT_TIFLASH_EXCHANGE_PUSH_DOWN_COUNT.fetch_add(1, Ordering::Relaxed);
    }
}

/// Go `adapter.go`'s reading of `LockKeysDetail`: fair locking was used when
/// keys were locked or derived aggressively, and took effect when a key was
/// locked despite a conflict or derived from the previous retry.
fn fair_locking_of(details: &tidb_kv::StatementLockDetails) -> (bool, bool) {
    let Some(details) = &details.exclusive else {
        return (false, false);
    };
    let used = details.aggressive_lock_new_count > 0 || details.aggressive_lock_derived_count > 0;
    let effective = details.locked_with_conflict_count > 0 || details.aggressive_lock_derived_count > 0;
    (used, used && effective)
}
