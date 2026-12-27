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

//! The statement lifecycle over the store seam: Go `ExecStmt`'s
//! `handlePessimisticDML` / `handlePessimisticLockError` loop, `runStmt`'s
//! `finishStmt` and the autocommit retry of `doCommitWithRetry`.
//!
//! A [`StatementLifecycle`] borrows the pieces one statement touches -- the
//! session, its [`TxnManager`], the slot the session's tables read through and
//! the catalog follower -- so the server that owns them keeps no statement
//! logic of its own. A statement binds a snapshot into the slot, runs, and
//! then locks what it staged, commits or rolls back, and tears its context
//! down; a lock conflict rolls the STATEMENT back and re-executes it at the
//! advanced `for_update_ts`.

use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use std::sync::Arc;

use tidb_log::{Field, Value};
use tidb_store_driver_txn::cluster_table_storage::{
    LockKeysOutcome, StatementLockFailure,
};
use tidb_store_driver_error::sql_query_error::SqlQueryError;
use tidb_executor::access_path::StatementReadShape;
use tidb_kv::cluster_storage::ClusterSnapshot;
use tidb_store_driver_txn::cluster_storage::{BufferCheckpoint, SwappableSnapshot};

use tidb_domain_core::cluster_transactions as transactions;
use crate::txn_manager::SessionTxnContext;
use crate::txn_manager::TxnManager;
use crate::Session;
use tidb_executor::adapter::PessimisticDmlSession as _;

/// The catalog a connection follows, as a statement lifecycle needs it: the
/// version its tables were built from, and the rebuild a retried statement
/// does before its next attempt (Go's replay calls `RebuildPlan` per attempt).
pub trait CatalogFollowing {
    /// The schema version the session's tables were built from.
    fn schema_version(&self) -> i64;
    /// Rebinds the session's tables to the latest catalog, unless a
    /// transaction has pinned the one it started with.
    fn rebuild_if_stale(&mut self, session: &mut Session, txn: &TxnManager);
    /// Rebinds the session's tables to the latest catalog unconditionally:
    /// a transaction starts with the LATEST schema (Go
    /// `domain.GetSnapshotInfoSchema(startTS)`), so a table committed before
    /// `BEGIN` is visible to every statement of the new transaction.
    fn rebuild(&mut self, session: &mut Session);
}

/// One statement's transaction context: see
/// [`StatementLifecycle::begin_statement_scope`].
pub struct StatementScope {
    /// The statement's read TS.
    pub read_ts: transactions::StatementReadTs,
    /// Whether the statement runs in autocommit.
    pub autocommit: bool,
}

pub use tidb_executor::adapter::PessimisticStep;

/// A read statement's open transaction state, until
/// [`StatementLifecycle::end_read_statement`].
pub struct ReadStatement {
    _pin: Box<dyn Send>,
    read_ts: transactions::StatementReadTs,
    savepoint: BufferCheckpoint,
    autocommit: bool,
}

impl ReadStatement {
    /// Go `TxnCtx.StartTS` of the statement's transaction: the timestamp its
    /// reads activated, `0` before any read did.
    #[must_use]
    pub fn start_ts(&self) -> u64 {
        self.read_ts.get().unwrap_or_default()
    }
}

/// One statement's borrowed context; see the module documentation.
pub struct StatementLifecycle<'a> {
    /// The session the statement runs in.
    pub session: &'a mut Session,
    /// The session's open transaction.
    pub txn: &'a mut TxnManager,
    /// The slot every table of `session` reads through; rebound per statement.
    pub slot: &'a Arc<SwappableSnapshot>,
    /// The catalog the connection follows.
    pub follower: &'a mut dyn CatalogFollowing,
    /// What a commit reads off the server, built when a commit needs it.
    pub hooks: crate::txn_manager::CommitHooksSource<'a>,
}

impl StatementLifecycle<'_> {
    /// The per-statement transaction context both statement lifecycles open
    /// (Go `PrepareTxnCtx` builds a fresh `TxnCtx` before every statement no
    /// transaction continues into): an autocommit statement starts with no
    /// published timestamp, and its own timestamp is filled in by its first
    /// read and read back by its publication after the read handle is gone --
    /// autocommit publishes THERE, not at a fresh one, see `StatementReadTs`.
    pub fn begin_statement_scope(&mut self, notify_executor_breakpoint: bool) -> StatementScope {
        let autocommit = self.txn.explicit().is_none() && self.session.historical_read_ts().is_none();
        if autocommit {
            self.session.current_tso().clear();
        }
        self.attach_txn_footprint();
        let read_ts = transactions::StatementReadTs::new(
            self.session.current_tso().clone(),
            self.session.transaction_observer(),
            Some(self.session.phase_durations()),
        );
        self.session
            .begin_external_executor_breakpoint_scope(notify_executor_breakpoint);
        StatementScope {
            read_ts,
            autocommit,
        }
    }

    /// The memory footprint tracker of the transaction about to be entered.
    pub(crate) fn attach_txn_footprint(&mut self) {
        // Go `ActivateTxn` for a transaction outside `BEGIN`: the last
        // transaction's footprint tracker goes.
        if self.txn.explicit().is_none() {
            self.session.detach_mem_db_footprint();
        }
        // Go `session.Txn(true)` -> `SetMemoryFootprintChangeHook`, once per
        // transaction buffer (`MemHookSet`).
        if !self.txn.buffer().memory_hook_is_set() {
            if let Some(hook) = self
                .session
                .mem_db_footprint_hook(self.txn.buffer().in_stmt_buf_cleanup())
            {
                self.txn.buffer().set_memory_footprint_change_hook(hook);
            }
        }
    }

    /// The end of [`Self::begin_statement_scope`]: the autocommit
    /// transaction's observation ends, Go's `FinishExecuteStmt` still reads
    /// this statement's `TxnCtx.StartTS` (its slow log and
    /// `tidb_last_query_info`), and the published timestamp goes with the
    /// transaction.
    pub fn end_statement_scope(&mut self, scope: &StatementScope) {
        self.session.end_external_executor_breakpoint_scope();
        if scope.autocommit {
            if let Some(observer) = self.session.transaction_observer() {
                observer.finished();
            }
            if let Some(ts) = scope.read_ts.get() {
                self.session.record_statement_txn_start_ts(ts);
            }
            self.session.current_tso().clear();
        }
    }

    /// What the open transaction has staged, for the process list. An
    /// autocommit statement's transaction ended with it
    /// ([`Self::end_statement_scope`]), so its row shows none.
    fn publish_buffer_metrics(&self) {
        if self.txn.explicit().is_some() {
            let (keys, bytes) = self.txn.buffer().len_and_footprint();
            self.session.publish_transaction_buffer_metrics(keys, bytes);
        }
    }

    /// The statement lifecycle proper: savepoint, attempt, replay budget.
    pub fn with_bound_statement<T>(
        &mut self,
        shape: StatementReadShape,
        resource_group: &str,
        notify_executor_breakpoint: bool,
        is_dml: bool,
        mut run: impl FnMut(&mut Session) -> Result<T, SqlQueryError>,
    ) -> Result<T, SqlQueryError> {
        // Go's MDL considers a RUNNING statement a user of its schema
        // version; this hold is what keeps a Go DDL owner from publishing a
        // drop under a statement mid-flight. Dropped with the scope.
        self.txn.pin_statement_schema(self.follower.schema_version());
        let outcome = self.run_bound_statement(shape, resource_group, notify_executor_breakpoint, is_dml, &mut run);
        self.txn.unpin_statement_schema();
        outcome
    }

    /// Go `ExecStmt.handlePessimisticDML`'s deferred step: with
    /// `tidb_constraint_check_in_place_pessimistic` off, any error of an
    /// executor without result columns ends the pessimistic transaction,
    /// because the earlier statement whose uniqueness check failed cannot be
    /// told apart. A statement that failed in `Compile` or answers rows (a
    /// locking read is `handlePessimisticSelectForUpdate`'s) keeps it.
    pub fn abort_txn_of_lazy_uniqueness_check(&mut self, error: SqlQueryError) -> SqlQueryError {
        if !std::mem::take(&mut self.session.in_no_delay_executor)
            || self.session.pessimistic_constraint_check_in_place()
            || !self.session.server_status_in_trans()
            || !self.txn.explicit().is_some_and(|txn| txn.is_pessimistic())
        {
            return error;
        }
        self.session.log_abort_for_lazy_uniqueness_check(&error);
        // Go `SetInTxn(false)`, then `RollbackTxn`: the session half, then
        // the store's.
        self.session.leave_txn_ctx_for_rollback();
        let _ = self.discard_explicit();
        // `exeerrors.ErrLazyUniquenessCheckFailure.GenWithStackByArgs(err.Error())`:
        // the inner error's text keeps its `[class:code]` prefix.
        tidb_terror::MysqlError::from_terror(
            &tidb_exeerrors::ERR_LAZY_UNIQUENESS_CHECK_FAILURE.gen_with_stack_by_args(&[error.error_string().into()]),
        )
        .into()
    }

    /// What Go `session.retry` does before it runs the statement again.
    fn enter_replay(&mut self, retried: u32) {
        // Go `session.retry`: `StmtCtx.ResetForRetry`.
        self.session.set_retrying_statement(true);
        // The ids the losing attempt assigned carry into the
        // replay -- Go's `RetryInfo.ResetOffset`
        // (`pkg/session/session.go:1197`). The IDS cross between
        // attempts; the timestamp must not, which is why this
        // rewinds a list and touches nothing about the snapshot.
        self.session
            .retry_auto_ids()
            .write()
            .begin_attempt();
        // Go's replay calls `RebuildPlan` per attempt
        // (`pkg/session/session.go:1207`), so a schema that moved
        // under the conflict is picked up before the next try.
        self.follower.rebuild_if_stale(self.session, self.txn);
        // Go's replay enters a new transaction, whose
        // `SchemaVer` its commit checks.
        self.hooks.schema_version = self.follower.schema_version();
        self.txn.pin_statement_schema(self.hooks.schema_version);
        self.session.assert_txn_manager_in_rebuild_plan();
        self.log_retrying(retried - 1);
    }

    fn run_bound_statement<T>(
        &mut self,
        shape: StatementReadShape,
        resource_group: &str,
        notify_executor_breakpoint: bool,
        is_dml: bool,
        run: &mut impl FnMut(&mut Session) -> Result<T, SqlQueryError>,
    ) -> Result<T, SqlQueryError> {
        self.session.in_no_delay_executor = false;
        let mut savepoint = self.txn.buffer().checkpoint();
        // An optimistic transaction's locking reads lock nothing during
        // execution; their keys reach the owner's lock step, which flags
        // them as Go's optimistic `LockKeys` does.
        self.session
            .set_selected_lock_keys(self.txn.explicit().map(|transaction| {
                tidb_sessionctx::select_lock::SelectedLockKeys::new(
                    tidb_kv::transaction::LockWaitTime::Timeout(
                        self.session.lock_wait_timeout(),
                    ),
                    self.session.vars().shared_lock_promotion(),
                )
                .with_read_committed(self.session.is_read_committed())
                .with_lock_state_observer(self.session.transaction_lock_state_observer())
                .with_lock_in_execution(transaction.is_pessimistic())
            }));
        let mut retried: u32 = 0;
        // Go `doCommitWithRetry` replays a statement whose commit failed, not
        // one that failed itself. It reads the failed transaction's
        // `TxnCtx.CouldRetry` once; `s.retry` then replays within its budget
        // although each replay's transaction is pessimistic.
        let mut could_retry = None;
        let mut original_start_ts = None;
        self.session.begin_external_mpp_query_scope();
        let outcome = loop {
            match self.attempt_statement(
                shape,
                savepoint.clone(),
                resource_group,
                notify_executor_breakpoint,
                retried > 0,
                is_dml,
                run,
            ) {
                Ok(value) => {
                    if retried > 0 {
                        self.log_transaction_association(original_start_ts);
                    }
                    break Ok(value);
                }
                Err(error) => {
                    // A failed statement outside a transaction takes its
                    // `TxnCtx` with it; inside one, Go's `TxnCtx` keeps what
                    // the statement's rows added.
                    if self.txn.explicit().is_none() {
                        self.session.clear_txn_writes();
                    }
                    let could_retry = *could_retry
                        .get_or_insert_with(|| self.txn.failed_commit_start_ts().is_some() && self.txn.could_retry());
                    if retried > 0 {
                        self.log_transaction_association(original_start_ts);
                    } else {
                        original_start_ts = self.txn.failed_commit_start_ts();
                    }
                    if !self.may_retry_autocommit_statement(&error, retried, could_retry) {
                        self.finish_failed_autocommit(&error, retried);
                        break Err(error);
                    }
                    self.log_retried_commit(&error);
                    // Go backs off between replays, not before the first.
                    if retried > 0 {
                        tidb_kv::back_off(retried);
                    }
                    retried += 1;
                    self.enter_replay(retried);
                    // An autocommit attempt's failure ended its transaction
                    // and reset the whole buffer; the replay is a new
                    // transaction with a statement checkpoint of its own.
                    if self.txn.explicit().is_none() {
                        savepoint = self.txn.buffer().checkpoint();
                    }
                }
            }
        };
        if retried > 0 && outcome.is_ok() {
            self.session.observe_txn_retries(retried);
        }
        self.session.set_retrying_statement(false);
        self.session.end_external_mpp_query_scope(outcome.is_err());
        if outcome.is_ok()
            && self.txn.explicit().is_some()
            && self.txn.lazy_uniqueness_check_enabled()
        {
            self.txn.buffer().preserve_statement_presumptions(savepoint);
        }
        self.txn.buffer().release(savepoint);
        self.session.set_selected_lock_keys(None);
        // Go's `cleanRetryInfo` (`pkg/session/session.go:329-336`, deferred
        // from `doCommitWithRetry`): the ids belong to the statement that is
        // now over, however it ended. The next statement's rows are not these
        // rows, and reusing an id across statements would write the same id
        // twice.
        self.session
            .retry_auto_ids()
            .write()
            .clean();
        self.publish_buffer_metrics();
        self.session.finish_statement_lock_details(outcome.is_ok());
        let outcome = outcome.map_err(|error| self.abort_txn_of_lazy_uniqueness_check(error));
        // Go `autoCommitAfterStmt`: inside a transaction,
        // `shouldRollbackTxnOnError` rolls it back for a lost shared lock or a
        // pessimistic transaction's deadlock (`RollbackTxn`: the session half,
        // then the store's).
        if let Err(error) = &outcome {
            let pessimistic = self.txn.explicit().is_some_and(|txn| txn.is_pessimistic());
            if self.txn.explicit().is_some()
                && self.session.in_transaction()
                && should_rollback_txn_on_error(error, pessimistic)
            {
                let ended = self.txn.explicit().map(|txn| (txn.start_ts_if_active().unwrap_or(0), txn.opened_at()));
                let (start_ts, created) = ended.unwrap_or((0, std::time::Instant::now()));
                let txn = tidb_log::Field::new("txn", tidb_log::Value::U64(start_ts));
                if error.identity == Some(tidb_kv::ERR_SHARED_LOCK_LOST.identity()) {
                    let error = tidb_logutil::zap_error(error.error_string());
                    tidb_logutil::bg_logger().info("rollbackTxn for shared lock loss", &[txn, error]);
                } else {
                    tidb_logutil::bg_logger().info("rollbackTxn for deadlock", &[txn]);
                }
                self.session.leave_txn_ctx_for_rollback();
                let _ = self.discard_explicit();
                crate::txn_manager::record_abort_txn_duration(self.session, pessimistic, created);
            }
        }
        outcome
    }

    /// Runs one attempt of [`Self::with_bound_statement`]'s lifecycle.
    pub fn attempt_statement<T>(
        &mut self,
        shape: StatementReadShape,
        savepoint: BufferCheckpoint,
        resource_group: &str,
        notify_executor_breakpoint: bool,
        retrying: bool,
        is_dml: bool,
        run: &mut impl FnMut(&mut Session) -> Result<T, SqlQueryError>,
    ) -> Result<T, SqlQueryError> {
        let scope = self.begin_statement_scope(notify_executor_breakpoint);
        let result = self.attempt_statement_inner(
            shape,
            &savepoint,
            resource_group,
            retrying,
            is_dml,
            run,
            &scope.read_ts,
        );
        // The teardown is not a success step: every exit of the attempt --
        // including the `?`s inside the loop -- must leave no failed
        // statement's timestamp published, or `SET @x = @@tidb_current_ts`
        // after a failed autocommit statement reads a timestamp of a
        // transaction that is not open.
        self.end_statement_scope(&scope);
        result
    }

    /// The pessimistic statement loop of [`Self::attempt_statement`]; split
    /// out so the caller can run teardown on EVERY exit, `?`s included.
    pub fn attempt_statement_inner<T>(
        &mut self,
        shape: StatementReadShape,
        outer_savepoint: &BufferCheckpoint,
        resource_group: &str,
        retrying: bool,
        is_dml: bool,
        run: &mut impl FnMut(&mut Session) -> Result<T, SqlQueryError>,
        read_ts: &transactions::StatementReadTs,
    ) -> Result<T, SqlQueryError> {
        // The statement checkpoint (Go `LazyTxn.stagingHandle`): the
        // activation that binds the SQL buffer moves it into the store
        // transaction's MemDB.
        tidb_executor::adapter::HandlePessimisticDml::handle_pessimistic_dml(
            self,
            shape,
            *outer_savepoint,
            resource_group,
            retrying,
            is_dml,
            run,
            read_ts,
        )
    }

    /// Installs (or, with `false`, clears) an autocommit statement's
    /// pessimistic mode: Go `TxnCtx.IsPessimistic`, and the session lock wait
    /// its locking point reads take (`getLockWaitTime`).
    pub fn begin_autocommit_statement_locks(&mut self, pessimistic: bool) {
        self.session
            .set_autocommit_pessimistic_statement(pessimistic);
        let selected = pessimistic.then(|| {
            tidb_sessionctx::select_lock::SelectedLockKeys::new(
                tidb_kv::transaction::LockWaitTime::Timeout(self.session.lock_wait_timeout()),
                self.session.vars().shared_lock_promotion(),
            )
            .with_read_committed(self.session.is_read_committed())
            .with_lock_state_observer(self.session.transaction_lock_state_observer())
            .with_lock_in_execution(true)
        });
        self.session.set_selected_lock_keys(selected);
    }

    /// Go `doCommitWithRetry`'s and `s.retry`'s log of a failed commit that
    /// is tried again.
    fn log_retried_commit(&self, error: &SqlQueryError) {
        self.session.logger().warn(
            "sql",
            &[
                self.session.sql_label_field(),
                tidb_logutil::zap_error(error.error_string()),
                Field::new("txn", Value::Str(crate::txn_manager::INVALID_TXN.to_owned())),
            ],
        );
    }

    /// Go `s.retry`'s log of the statement it replays, with its text the
    /// first time only.
    fn log_retrying(&self, retry_cnt: u32) {
        let mut fields = vec![
            Field::new("schemaVersion", Value::I64(self.hooks.schema_version)),
            Field::new("retryCnt", Value::U64(retry_cnt.into())),
            Field::new("queryNum", Value::I64(0)),
        ];
        if retry_cnt == 0 {
            fields.push(Field::new("sql", Value::Str(self.session.sql_for_log())));
        }
        self.session.logger().warn("retrying", &fields);
    }

    /// Go `s.retry`'s log after each replay.
    fn log_transaction_association(&self, original_start_ts: Option<u64>) {
        self.session.logger().warn(
            "transaction association",
            &[
                Field::new("retrying txnStartTS", Value::U64(self.session.txn_ctx_start_ts())),
                Field::new("original txnStartTS", Value::U64(original_start_ts.unwrap_or(0))),
            ],
        );
    }

    /// The failing end of Go `doCommitWithRetry`, after `retried` replays:
    /// `error` is not retried (any more).
    fn finish_failed_autocommit(&mut self, error: &SqlQueryError, retried: u32) {
        if self.txn.failed_commit_start_ts().is_none() {
            return;
        }
        if retried == 0 {
            self.txn.log_can_not_retry(self.session, error);
        } else {
            let (reason, field, retry_cnt) = if is_txn_retryable_error(error) {
                let reached = Field::new("retry reached max count", Value::U64(retried.into()));
                ("reach max", vec![reached], retried)
            } else {
                let session = Field::new("session", Value::Str(self.session.string()));
                ("unretryable", vec![session, tidb_logutil::zap_error(error.error_string())], retried - 1)
            };
            let mut fields = vec![self.session.sql_label_field()];
            fields.extend(field);
            self.session.logger().warn("sql", &fields);
            tidb_metrics::session::SESSION_RETRY_ERROR
                .with_label_values(&[self.session.get_sql_label(), reason])
                .inc();
            self.session.observe_txn_retries(retry_cnt + 1);
        }
        self.txn.finish_failed_commit(self.session, error, retried > 0);
    }

    /// Go `doCommitWithRetry` (`session.go:806`) after an autocommit
    /// statement's commit failed: replay it when the error is retryable (Go
    /// `isTxnRetryableError`), `@@tidb_batch_insert` is off (its earlier batches are
    /// committed), and the failed transaction `could_retry` (Go
    /// `TxnCtx.CouldRetry`, decided once by its optimistic provider; a
    /// pessimistic one never sets it), within `s.retry`'s budget. The replay
    /// is pessimistic (`decideTxnMode`'s `RetryInfo.Retrying` arm).
    ///
    /// Go's `s.retry` replays the transaction's `StmtHistory`; this port's
    /// history is the one autocommit statement, so an explicit transaction
    /// (whose `CouldRetry` only restricted SQL can set, since user SQL
    /// always has `tidb_disable_txn_auto_retry = ON`) is not replayed.
    pub fn may_retry_autocommit_statement(&self, error: &SqlQueryError, retried: u32, could_retry: bool) -> bool {
        is_txn_retryable_error(error)
            && !self.session.vars().batch_insert()
            && could_retry
            && !self.txn.implicit_txn_pipelined()
            && retried < self.autocommit_retry_budget()
            && self.txn.explicit().is_none()
    }

    /// Go's autocommit retry budget: `@@tidb_retry_limit` (default 10),
    /// scaled DOWN by transaction size the way `doCommitWithRetry` does
    /// (`pkg/session/session.go:881-882`). A limit of 0 or less is Go's
    /// `commitRetryLimit > 0` gate.
    pub fn autocommit_retry_budget(&self) -> u32 {
        let limit = self
            .session
            .vars()
            .retry_limit();
        if limit <= 0 {
            return 0;
        }
        let limit = u32::try_from(limit).unwrap_or(u32::MAX);
        // Go: `maxRetryCount = limit - (limit-1) * txnSize/TxnTotalSizeLimit`.
        // This seam's autocommit writes are single statements far below the
        // 100 MiB `TxnTotalSizeLimit`, so the ratio is ~0 and the budget is
        // the full limit; the scaling is kept so a large statement retries
        // less, as Go's does.
        let txn_bytes = self.txn.autocommit_txn_bytes() as u64;
        let size_limit = tidb_config::config_tree::config::get_global_config()
            .performance
            .txn_total_size_limit
            .max(1);
        let reduction = u64::from(limit.saturating_sub(1)).saturating_mul(txn_bytes) / size_limit;
        limit
            .saturating_sub(u32::try_from(reduction).unwrap_or(u32::MAX))
            .max(1)
    }

    /// Go `ExecStmt.handlePessimisticLockError`'s
    /// `OnStmtErrorForNextAction(StmtErrAfterPessimisticLock, lockErr)`: `Ok`
    /// when the provider is ready to retry the statement, else the error the
    /// statement fails with (`lockErr` itself unless the provider answers
    /// another).
    fn provider_retries_lock_error(&mut self, error: SqlQueryError) -> Result<(), SqlQueryError> {
        let in_txn = self.session.in_transaction();
        let Some((provider, transactions)) = self.txn.provider_and_transactions() else {
            return Err(error);
        };
        let mut cx = SessionTxnContext { session: self.session, transactions, in_txn, locking_read: false };
        match provider.on_stmt_error_for_next_action(
            &mut cx,
            tidb_sessiontxn::StmtErrorHandlePoint::AfterPessimisticLock,
            error.clone(),
        )? {
            tidb_sessiontxn::StmtErrorAction::RetryReady => Ok(()),
            _ => Err(error),
        }
    }

    /// Go `OnStmtErrorForNextAction(StmtErrAfterQuery, error)`: whether the
    /// transaction's provider asks the connection to retry the failed
    /// statement, or the classification's own error.
    pub fn retry_after_query_error(&mut self, error: &SqlQueryError) -> Result<bool, SqlQueryError> {
        let in_txn = self.session.in_transaction();
        let Some((provider, transactions)) = self.txn.provider_and_transactions() else {
            return Ok(false);
        };
        let mut cx = SessionTxnContext { session: self.session, transactions, in_txn, locking_read: false };
        Ok(matches!(
            provider.on_stmt_error_for_next_action(
                &mut cx,
                tidb_sessiontxn::StmtErrorHandlePoint::AfterQuery,
                error.clone(),
            )?,
            tidb_sessiontxn::StmtErrorAction::RetryReady
        ))
    }

    /// Go `OnPessimisticStmtStart` on the session transaction's provider.
    fn on_provider_pessimistic_stmt_start(&mut self) -> Result<(), SqlQueryError> {
        let in_txn = self.session.in_transaction();
        let Some((provider, transactions)) = self.txn.provider_and_transactions() else {
            return Ok(());
        };
        let mut cx = SessionTxnContext { session: self.session, transactions, in_txn, locking_read: false };
        provider.on_pessimistic_stmt_start(&mut cx)
    }

    /// Go `OnPessimisticStmtEnd` on the session transaction's provider.
    fn on_provider_pessimistic_stmt_end(&mut self, is_successful: bool) -> Result<(), SqlQueryError> {
        let in_txn = self.session.in_transaction();
        let Some((provider, transactions)) = self.txn.provider_and_transactions() else {
            return Ok(());
        };
        let mut cx = SessionTxnContext { session: self.session, transactions, in_txn, locking_read: false };
        provider.on_pessimistic_stmt_end(&mut cx, is_successful)
    }

    /// Go `OnStmtStart(node)`, or `OnStmtRetry` when `retry`, on the session
    /// transaction's provider, if one is entered.
    pub(crate) fn on_provider_stmt_event(&mut self, retry: bool) -> Result<(), SqlQueryError> {
        self.on_provider_stmt(retry, None)
    }

    /// Go `TxnManager.OnStmtStart(ctx, node)` for a statement about to
    /// compile.
    pub fn on_provider_stmt_start(&mut self, node: &tidb_ast::Stmt) -> Result<(), SqlQueryError> {
        self.on_provider_stmt(false, Some(node))
    }

    fn on_provider_stmt(&mut self, retry: bool, node: Option<&tidb_ast::Stmt>) -> Result<(), SqlQueryError> {
        let in_txn = self.session.in_transaction();
        // Go `txnManager.OnStmtStart`'s event, before the provider's.
        if let Some(node) = node.filter(|_| !retry && self.txn.provider().is_some()) {
            let sql = String::from_utf8_lossy(node.original_text());
            let shared = self.session.statement_observation.as_ref().map(|observation| &observation.source.text);
            self.txn.events_mut().on_stmt_start(&sql, shared, self.session.vars.enable_redact_log());
        }
        let Some((provider, transactions)) = self.txn.provider_and_transactions() else {
            return Ok(());
        };
        let mut cx = SessionTxnContext { session: self.session, transactions, in_txn, locking_read: false };
        if retry {
            return provider.on_stmt_retry(&mut cx);
        }
        // Go's `ExecuteStmt` starts the statement's provider once, before
        // `Compile`; the statement's later event (an explicit transaction's
        // DML in `handlePessimisticDML`) finds it started.
        if node.is_none() && cx.session.stmt_provider_started() {
            return Ok(());
        }
        provider.on_stmt_start(&mut cx, node)?;
        cx.session.set_stmt_provider_started();
        self.session.set_txn_plan_advisor(provider);
        // Go `Compile` -> `planner.Optimize`'s warm-up (`optimize.go:361`)
        // for a statement that has no fast plan and that this session
        // compiles itself: the transaction statements (a `BEGIN`'s own
        // timestamp request is its warm-up). Queries and DML warm up in the
        // planner.
        if node.is_some_and(|node| {
            matches!(node, tidb_ast::Stmt::Session(control)
                if !matches!(&**control, tidb_ast::SessionStmt::Begin(_)))
        }) && !self.session.vars.bulk_dml_enabled()
        {
            if let Some(advisor) = self.session.txn_plan_advisor() {
                advisor.advise_warmup();
            }
        }
        Ok(())
    }

    /// The snapshot a read statement of `shape` reads through.
    pub fn open_read_snapshot(
        &mut self,
        shape: StatementReadShape,
        is_dml: bool,
    ) -> Result<Box<dyn ClusterSnapshot>, SqlQueryError> {
        // The explicit transaction, or an autocommit statement's implicit
        // one: its provider decides the timestamp (Go
        // `GetSnapshotWithStmtReadTS` / `GetSnapshotWithStmtForUpdateTS`; a
        // DML or locking read takes the for-update one).
        let in_txn = self.session.in_transaction();
        if let Some((provider, transactions)) = self.txn.provider_and_transactions() {
            let locking_read = shape == StatementReadShape::LockingRead;
            let mut cx = SessionTxnContext { session: self.session, transactions, in_txn, locking_read };
            // The lock's builder refuses a stale read (`updateForUpdateTS`).
            let for_update = (is_dml || locking_read) && !cx.session.txn_is_stale_read();
            let snapshot = if for_update {
                provider.get_snapshot_with_stmt_for_update_ts(&mut cx)
            } else {
                provider.get_snapshot_with_stmt_read_ts(&mut cx)
            };
            // Go `executorBuilder.getSnapshotTS`: in a locking SELECT, the
            // readers outside its `SelectLock` subtrees read at the read
            // timestamp (`GetSnapshotWithStmtReadTS`); an insert / update /
            // delete reads everything at the for-update one.
            if for_update && !is_dml && provider.stmt_read_ts_precedes_for_update_ts() {
                let mut read_cx = SessionTxnContext { session: cx.session, transactions, in_txn, locking_read: false };
                let read_snapshot = provider.get_snapshot_with_stmt_read_ts(&mut read_cx)?;
                self.slot

                    .bind_read_view(read_snapshot);
            }
            // Go `TransactionContext.SetForUpdateTS`: the statement's for-update
            // timestamp, which `tidb_last_query_info` reports.
            self.session
                .current_for_update_ts()
                .publish(provider.txn().for_update_ts());
            return snapshot;
        }
        // Every statement outside a transaction entered its implicit one
        // (`enter_implicit_transaction`) before opening its snapshot.
        Err(SqlQueryError::unknown(
            "an autocommit statement opened its snapshot without its implicit transaction",
        ))
    }

    /// Go `PrepareTxnCtx` -> `EnterNewTxn(EnterNewTxnBeforeStmt)` for a
    /// statement outside any transaction: an autocommit write enters its
    /// implicit transaction (pessimistic when `decideTxnMode` says so), a
    /// stale read the staleness provider, any other statement an implicit
    /// optimistic one, unprepared until its plan advice and warm-up
    /// (`AdviseOptimizeWithPlanAndThenWarmUp`). The entered provider then
    /// starts the statement (Go `OnStmtStart`), publishing its plan advisor.
    fn enter_implicit_transaction(
        &mut self,
        autocommit_write: bool,
        autocommit_pessimistic: bool,
        resource_group: &str,
        read_ts: &transactions::StatementReadTs,
    ) -> Result<(), SqlQueryError> {
        // The explicit transaction (a stale one included) serves the statement.
        if self.txn.current().is_some() {
            return Ok(());
        }
        self.enter_implicit_provider(autocommit_write, autocommit_pessimistic, resource_group, read_ts);
        self.on_provider_stmt_event(false)
    }

    pub(crate) fn enter_implicit_provider(
        &mut self,
        autocommit_write: bool,
        autocommit_pessimistic: bool,
        resource_group: &str,
        read_ts: &transactions::StatementReadTs,
    ) {
        // Go `EnterNewTxnWithReplaceProvider`: a statement's `AS OF` read
        // enters the staleness provider (never retryable).
        let request = match self.session.historical_read_ts() {
            Some(ts) => tidb_sessiontxn::EnterNewTxnRequest {
                tp: tidb_sessiontxn::EnterNewTxnType::WithReplaceProvider,
                stale_read_ts: ts,
                ..tidb_sessiontxn::EnterNewTxnRequest::default()
            },
            // Go `PrepareTxnCtx`'s `TxnMode: s.decideTxnMode(stmt)`.
            None => tidb_sessiontxn::EnterNewTxnRequest {
                tp: tidb_sessiontxn::EnterNewTxnType::BeforeStmt,
                txn_mode: if autocommit_write && autocommit_pessimistic {
                    tidb_sessiontxn::TxnMode::Pessimistic
                } else {
                    tidb_sessiontxn::TxnMode::Optimistic
                },
                ..tidb_sessiontxn::EnterNewTxnRequest::default()
            },
        };
        let inputs = crate::txn_manager::EnterNewTxnInputs {
            resource_group,
            schema_version: self.follower.schema_version(),
            read_ts: Some(read_ts),
            autocommit_write,
        };
        // An autocommit statement's transaction enters without failing; its
        // activation reports the error.
        let _ = self.txn.enter_new_txn(self.session, &request, inputs);
    }

    /// Begins a read statement of `shape` in `resource_group`.
    pub fn begin_read_statement(
        &mut self,
        shape: StatementReadShape,
        resource_group: &str,
    ) -> Result<ReadStatement, SqlQueryError> {
        self.on_provider_stmt_event(false)?;
        self.set_explicit_txn_resource_group(resource_group)?;
        // An optimistic transaction's locking read runs as a read; its lock
        // operator publishes the keys, which `end_read_statement` flags.
        if shape == StatementReadShape::LockingRead
            && self
                .txn
                .explicit()
                .is_some_and(|transaction| !transaction.is_pessimistic())
        {
            self.session.set_selected_lock_keys(Some(
                tidb_sessionctx::select_lock::SelectedLockKeys::new(
                    tidb_kv::transaction::LockWaitTime::Timeout(
                        self.session.lock_wait_timeout(),
                    ),
                    self.session.vars().shared_lock_promotion(),
                )
                .with_lock_state_observer(self.session.transaction_lock_state_observer()),
            ));
        }
        let scope = self.begin_statement_scope(true);
        let statement = ReadStatement {
            _pin: self.txn.hold_schema_pin(self.follower.schema_version()),
            read_ts: scope.read_ts,
            savepoint: self.txn.buffer().checkpoint(),
            autocommit: scope.autocommit,
        };
        let setup = self
            .enter_implicit_transaction(false, false, resource_group, &statement.read_ts)
            .and_then(|()| self.open_read_snapshot(shape, false))
            .and_then(|snapshot| {
                drop(self.bind(snapshot));
                self.prepare_snapshot()
            });
        if let Err(error) = setup {
            let _ = self.end_read_statement(statement, false);
            return Err(error);
        }
        Ok(statement)
    }

    /// Ends `statement`, committing an autocommit transaction when `success`.
    pub fn end_read_statement(
        &mut self,
        statement: ReadStatement,
        success: bool,
    ) -> Result<(), SqlQueryError> {
        // Go `finishStmt`'s failpoint returns before `autoCommitAfterStmt`.
        let injected = finish_stmt_error(self.session);
        let finished = self.finish_snapshot();
        // Go `CommitTxn` / `RollbackTxn` -> `setLastTxnInfoBeforeTxnEnd`: the
        // autocommit read's transaction, when the statement activated one.
        if statement.autocommit && self.session.historical_read_ts().is_none() {
            if let Some(start_ts) = statement.read_ts.get() {
                self.session.record_started_txn_info(start_ts);
            }
        }
        if success && self.txn.explicit().is_some() {
            self.lock_optimistic_statement_keys();
        }
        let result = if let Some(error) = injected {
            Err(error)
        } else if success {
            finished
                .and_then(|()| self.commit_if_session_left_transaction())
                .and_then(|()| {
                    self.flush_if_autocommit()
                })
        } else {
            self.txn.buffer().restore(statement.savepoint);
            finished
        };
        // Whatever the read did not commit ends with it (Go `RollbackTxn`).
        if !success && self.txn.explicit().is_none() && !self.session.in_transaction() {
            self.record_autocommit_abort();
        }
        self.txn.rollback_implicit();
        self.txn.buffer().release(statement.savepoint);
        self.end_statement_scope(&StatementScope {
            read_ts: statement.read_ts.clone(),
            autocommit: statement.autocommit,
        });
        self.session.set_selected_lock_keys(None);
        self.session
            .retry_auto_ids()
            .write()
            .clean();
        self.publish_buffer_metrics();
        result
    }

    /// Publishes the transaction a statement ended from the INSIDE.
    ///
    /// One statement does that: `SET autocommit = 1`, whose Go `SetSession`
    /// closure ends the ongoing transaction on the OFF->ON transition, so the
    /// statement's own finish commits it (captured: the row is durable
    /// immediately, and a `ROLLBACK` after it has nothing left to discard).
    /// The driver session applies that rule and clears its own transaction; the
    /// node hears about it only by asking, because no keyword went past
    /// [`Self::control_transaction`].
    ///
    /// The check is on the STATE rather than on the transition, so any future
    /// statement the session ends a transaction from is covered by the same
    /// line: an `explicit` the session no longer believes in is always one to
    /// publish.
    pub fn commit_if_session_left_transaction(&mut self) -> Result<(), SqlQueryError> {
        if self.txn.explicit().is_none() || self.session.in_transaction() {
            return Ok(());
        }
        self.commit_explicit()
    }

    /// Commits the implicit transaction when the session is not inside
    /// `BEGIN`; see [`TxnManager::flush_if_autocommit`].
    pub fn flush_if_autocommit(&mut self) -> Result<(), SqlQueryError> {
        let outcome = self.txn.flush_if_autocommit(self.session, &self.hooks);
        if let Err(error) = &outcome {
            self.finish_failed_autocommit(error, 0);
        }
        outcome
    }

    /// Ends the explicit transaction by publishing its buffer at its own start
    /// timestamp; see [`TxnManager::commit`].
    /// Go's resource group of an explicit transaction: a transaction not
    /// yet activated starts in the statement's group (`session/txn.go`); an
    /// active one moves only on the statement's hint or the rebind of a
    /// dropped group (`optimize.go`, `rebindDroppedResourceGroup`).
    fn set_explicit_txn_resource_group(&mut self, resource_group: &str) -> Result<(), SqlQueryError> {
        // The open transaction moves to Go's `StmtCtx.ResourceGroupName`:
        // the hinted group, or the session's after an unknown hint or a
        // rebind.
        // Before the statement compiles, an accepted hint shows as a group
        // other than the session's.
        let retarget = if self.session.statement_retargets_txn_resource_group() {
            Some(self.session.active_resource_group().to_owned())
        } else {
            (resource_group != self.session.current_resource_group()).then(|| resource_group.to_owned())
        };
        if let Some(transaction) = self.txn.explicit() {
            transaction
                .set_activation_resource_group(resource_group)
                .map_err(SqlQueryError::unknown)?;
            if let Some(group) = retarget {
                transaction
                    .set_resource_group_name(&group)
                    .map_err(SqlQueryError::unknown)?;
            }
        }
        Ok(())
    }

    /// Commits the explicit transaction (`COMMIT`).
    pub fn commit_explicit(&mut self) -> Result<(), SqlQueryError> {
        // Go rebinds a dropped group for COMMIT too, before it runs.
        let group = self.session.active_resource_group().to_owned();
        self.set_explicit_txn_resource_group(&group)?;
        self.finish_snapshot()?;
        let hooks = self.hooks.build(self.session);
        self.txn.commit(self.session, hooks.as_ref())
    }

    /// Drops the explicit transaction without publishing anything, along with
    /// every write it staged; see [`TxnManager::rollback`].
    pub fn discard_explicit(&mut self) -> Result<(), SqlQueryError> {
        self.finish_snapshot()?;
        self.txn.rollback(self.session)
    }

    /// Go `autoCommitAfterStmt`'s `RollbackTxn` after a materialized view
    /// refresh, whether the statement succeeded or not.
    fn rollback_txn_after_stmt(&mut self) -> bool {
        if !std::mem::take(&mut self.session.statement_handles.ends_by_rollback) {
            return false;
        }
        if self.txn.explicit().is_some() {
            self.session.leave_txn_ctx_for_rollback();
            let _ = self.discard_explicit();
        } else {
            let start_ts = self.session.txn_ctx_start_ts();
            self.session.trace_txn_rollback();
            self.txn.rollback_implicit();
            self.txn.buffer().reset();
            self.txn.on_txn_end(self.session, start_ts);
        }
        true
    }

    /// Go `autoCommitAfterStmt`'s record of a statement that failed outside a
    /// transaction.
    fn record_autocommit_abort(&self) {
        // Go `ExecuteStmt` returns a failed `Compile`'s error before `runStmt`.
        if self.session.statement_handles.compile_failed {
            return;
        }
        if let Some((pessimistic, created)) = self.txn.current().map(|txn| (txn.is_pessimistic(), txn.opened_at())) {
            self.txn.record_autocommit_abort(self.session, pessimistic, created);
        }
    }

    /// See [`prepare_snapshot`].
    pub fn prepare_snapshot(&self) -> Result<(), SqlQueryError> {
        prepare_snapshot(self.slot)
    }

    /// See [`bind_snapshot`].
    pub fn bind(&self, snapshot: Box<dyn ClusterSnapshot>) -> Option<Arc<dyn ClusterSnapshot>> {
        bind_snapshot(self.slot, self.session, snapshot)
    }

    /// See [`finish_snapshot`].
    pub fn finish_snapshot(&self) -> Result<(), SqlQueryError> {
        finish_snapshot(self.slot)
    }
}

/// The slot every table of a session reads through.
pub type SnapshotSlot = Arc<SwappableSnapshot>;

/// Starts any asynchronous work the bound snapshot needs; the first read still
/// owns error delivery and timestamp publication.
pub fn prepare_snapshot(slot: &SnapshotSlot) -> Result<(), SqlQueryError> {
    slot
        .prepare()
        .map_err(|error| SqlQueryError::unknown(error.to_string()))
}

/// Binds the statement's snapshot into the slot, returning a handle a previous
/// statement left unbound.
pub fn bind_snapshot(
    slot: &SnapshotSlot,
    session: &Session,
    snapshot: Box<dyn ClusterSnapshot>,
) -> Option<Arc<dyn ClusterSnapshot>> {
    // Go passes the statement ctx (its `RUDetails`) to every snapshot
    // call and sets the statement's resource-group tagger on it.
    snapshot.set_statement_kv_context(session.statement_kv_context_ref());
    // Go `sessiontxn/isolation/base.go`: the transaction's snapshot reads a
    // temporary table's keys from the session, never the store.
    let snapshot = session.session_snapshot_interceptor(snapshot);
    slot.bind(snapshot)
}

/// Unbinds the statement's snapshot, ending the statement.
///
/// Dropping an autocommit statement's handle finishes its read transaction
/// on its own thread; dropping an explicit transaction's handle ends only
/// the statement, because the transaction outlives it. Either way the drop
/// is what makes the ordering unconditional.
pub fn finish_snapshot(slot: &SnapshotSlot) -> Result<(), SqlQueryError> {
    let bound = slot.unbind();
    drop(bound);
    Ok(())
}


impl tidb_executor::adapter::PessimisticDmlSession for StatementLifecycle<'_> {
    fn statement_txn_pessimistic(&self) -> Option<bool> {
        self.txn.current().map(|transaction| transaction.is_pessimistic())
    }

    fn explicit_txn_optimistic(&self) -> bool {
        self.txn.explicit().is_some_and(|transaction| !transaction.is_pessimistic())
    }

    fn statement_buffer(&self) -> &tidb_store_driver_txn::cluster_storage::MutationBuffer {
        self.txn.buffer()
    }

    fn take_statement_selected_locks(&mut self) -> tidb_sessionctx::select_lock::TakenLocks {
        self.session.take_selected_locks()
    }

    fn foreign_key_check_in_shared_lock(&self) -> bool {
        self.session.foreign_key_check_in_shared_lock()
    }

    fn statement_lock_wait(&self) -> tidb_kv::transaction::LockWaitTime {
        tidb_kv::transaction::LockWaitTime::Timeout(self.session.lock_wait_timeout())
    }

    fn statement_temporary_tables(&self) -> &tidb_tblctx::temporary_table::TemporaryTables {
        &self.session.txn_temporary_tables
    }

    fn publish_lock_waiting(&self, waiting: bool) {
        self.session.publish_transaction_lock_waiting(waiting);
    }

    fn record_lock_error(&mut self, code: u16) {
        self.session.record_pessimistic_lock_error(code);
    }

    fn record_lock_durations(&self, locking: &tidb_executor::adapter::LockStepDurations) {
        if let Some(started) = locking.started {
            self.session.with_executor_phases(|phases| phases.locked(started, locking.elapsed));
        }
        self.session.with_running_plan_stats(|plan, stats| {
            if locking.started.is_some() {
                if let Some(basic) = stats.get_basic_runtime_stats(i64::from(plan.id()), false) {
                    basic.record(locking.elapsed, 0);
                    (1..locking.calls).for_each(|_| basic.record(std::time::Duration::ZERO, 0));
                }
            }
            if let Some(fk_checks) = locking.fk_checks {
                tidb_executor::update_fk_check_lock_stats(plan, stats, fk_checks);
            }
        });
    }

    fn lock_ctx_inputs(&self) -> Option<(u64, tidb_kv::StatementKvContextCell)> {
        // The provider's `GetStmtForUpdateTS` is its transaction's: the
        // statement has run, so its for-update timestamp is resolved.
        let transaction = self.txn.current()?;
        Some((transaction.for_update_ts(), self.session.statement_kv_context_cell()))
    }

    fn lock_txn_keys(
        &self,
        lock_ctx: &mut tidb_kv::LockCtx,
        keys: &[tidb_kv::Key],
        duplicate_hints: tidb_store_driver_txn::cluster_storage::TableInfoCache,
    ) -> Option<Result<LockKeysOutcome, String>> {
        Some(self.txn.current()?.lock_keys(lock_ctx, keys, duplicate_hints))
    }
}

impl<'a> tidb_executor::adapter::HandlePessimisticDml for StatementLifecycle<'a> {
    type Sctx = Session;
    type ReadTs = transactions::StatementReadTs;

    fn read_ts_value(read_ts: &Self::ReadTs) -> Option<u64> {
        read_ts.get()
    }

    fn set_explicit_txn_statement_options(&mut self, resource_group: &str) -> Result<(), SqlQueryError> {
        self.set_explicit_txn_resource_group(resource_group)?;
        if let Some(transaction) = self.txn.explicit() {
            transaction
                .set_statement_assertion_level(
                    tidb_domain_core::session_transaction::assertion_level_on_txn_active(self.session.vars()),
                )
                .map_err(SqlQueryError::unknown)?;
        }
        Ok(())
    }

    fn provider_stmt_event(&mut self, retry: bool) -> Result<(), SqlQueryError> {
        StatementLifecycle::on_provider_stmt_event(self, retry)
    }

    fn begin_execution_attempt(&mut self) {
        // Selected rows belong to this execution attempt, not an earlier
        // plan or a partially executed failed read.
        self.session.take_selected_lock_keys();
        if let Some(transaction) = self.txn.explicit() {
            let _ = transaction.take_statement_lock_failure();
        }
    }

    fn explicit_txn_open(&self) -> bool {
        self.txn.explicit().is_some()
    }

    fn decide_autocommit_pessimistic(&self, retrying: bool) -> bool {
        retrying || self.session.statement_is_pessimistic()
    }

    fn begin_autocommit_locks(&mut self, pessimistic: bool) {
        StatementLifecycle::begin_autocommit_statement_locks(self, pessimistic);
    }

    fn enter_statement_implicit_txn(
        &mut self,
        autocommit_write: bool,
        pessimistic: bool,
        resource_group: &str,
        read_ts: &Self::ReadTs,
    ) -> Result<(), SqlQueryError> {
        StatementLifecycle::enter_implicit_transaction(self, autocommit_write, pessimistic, resource_group, read_ts)
    }

    fn bind_statement_snapshot(&mut self, shape: StatementReadShape, is_dml: bool) -> Result<(), SqlQueryError> {
        let snapshot = self.open_read_snapshot(shape, is_dml)?;
        if let Some(stale) = self.bind(snapshot) {
            // A previous statement that did not unbind would otherwise leave
            // its read transaction open for the rest of the connection.
            drop(stale);
        }
        if let Err(error) = self.prepare_snapshot() {
            let _ = self.finish_snapshot();
            return Err(error);
        }
        Ok(())
    }

    fn finish_statement_snapshot(&self) -> Result<(), SqlQueryError> {
        StatementLifecycle::finish_snapshot(self)
    }

    fn provider_pessimistic_stmt_start(&mut self) -> Result<(), SqlQueryError> {
        StatementLifecycle::on_provider_pessimistic_stmt_start(self)
    }

    fn provider_pessimistic_stmt_end(&mut self, is_successful: bool) -> Result<(), SqlQueryError> {
        StatementLifecycle::on_provider_pessimistic_stmt_end(self, is_successful)
    }

    fn run_execution<T>(
        &mut self,
        run: &mut impl FnMut(&mut Session) -> Result<T, SqlQueryError>,
        resource_group: &str,
        read_ts: &Self::ReadTs,
    ) -> Result<T, SqlQueryError> {
        self.run_lending_txn(run, resource_group, read_ts)
    }

    fn end_execution_attempt(&mut self, read_ts: &Self::ReadTs, autocommit_write: bool) {
        // Go `CommitTxn` / `RollbackTxn` -> `setLastTxnInfoBeforeTxnEnd` for
        // the transaction an autocommit statement ends: recorded only when
        // the statement activated one (`TxnCtx.StartTS != 0`), before the
        // commit whose hook overwrites it.
        if self.txn.explicit().is_none() && self.session.historical_read_ts().is_none() {
            if let Some(start_ts) = read_ts.get() {
                self.session.record_started_txn_info(start_ts);
            }
        }
        // Go `TransactionContext.GetForUpdateTS` as the statement left it: a deferred
        // handle advances the for-update timestamp at its first read, after
        // the open published the transaction's earlier one.
        if let Some(transaction) = self.txn.explicit() {
            self.session.current_for_update_ts().publish(transaction.for_update_ts());
        }
        if autocommit_write {
            // The attempt's locking reads end here; the statement's
            // `TxnCtx.IsPessimistic` stands until the next statement.
            self.session.set_selected_lock_keys(None);
        }
    }

    fn provider_retry_lock_error(&mut self, lock_error: SqlQueryError) -> Result<(), SqlQueryError> {
        StatementLifecycle::provider_retries_lock_error(self, lock_error)
    }

    fn statement_was_executing(&self) -> bool {
        !self.session.compile_failed() && self.txn.current().and_then(|txn| txn.start_ts_if_active()).is_some()
    }

    fn is_load_data_local(&self) -> bool {
        // The connection accepted a LOCAL load for this statement
        // (`preprocess_load_data_local`) and clears it once it finished.
        self.session.local_infile_accepted
    }

    fn record_statement_retry(&mut self) {
        self.session.record_statement_retry();
    }

    fn lock_error_retry_breakpoint(&self) {
        tidb_breakpoint::inject(&*self.session, tidb_sessiontxn::failpoint::BREAK_POINT_ON_STMT_RETRY_AFTER_LOCK_ERROR);
    }

    fn take_execution_lock_failure(&self) -> Option<StatementLockFailure> {
        self.txn.current().and_then(|transaction| transaction.take_statement_lock_failure())
    }

    fn retract_statement_failure(&mut self, code: u16, message: &str) {
        self.session.retract_statement_failure(code, message);
    }

    fn rerecord_last_query_error(&mut self, error: &str) {
        self.session.rerecord_last_query_error(error);
    }

    fn pending_sql_killer_error(&self) -> Option<SqlQueryError> {
        handle_pending_sql_killer_signal(self.session)
    }

    fn finish_stmt(&mut self) -> Result<(), SqlQueryError> {
        if let Some(error) = finish_stmt_error(self.session) {
            return Err(error);
        }
        // Go `finishStmt`: `StmtCommit` of a valid transaction.
        if self.txn.current().and_then(|txn| txn.start_ts_if_active()).is_some() {
            self.txn.events_mut().on_stmt_commit();
        }
        if self.rollback_txn_after_stmt() {
            return Ok(());
        }
        self.commit_if_session_left_transaction().and_then(|()| {
            // Go `finishStmt` -> `autoCommitAfterStmt`: outside a
            // transaction, `session.CommitTxn` -> `session.doCommitWithRetry`.
            let ends_transaction = self.txn.explicit().is_none() && !self.session.in_transaction();
            let _commit = ends_transaction.then(|| {
                (
                    tidb_tracing::begin_thread_region_scope("session.CommitTxn"),
                    tidb_tracing::begin_thread_region_scope("session.doCommitWithRetry"),
                )
            });
            // The statement's loop may replay a commit that failed.
            self.txn.flush_if_autocommit(self.session, &self.hooks)
        })
    }

    fn rollback_failed_statement(&mut self, committing: bool, savepoint: BufferCheckpoint) {
        // Go `autoCommitAfterStmt`: a statement that failed outside a
        // transaction is rolled back under `session.RollbackTxn`.
        // Go `finishStmt`: `StmtRollback` of a valid transaction.
        if self.txn.current().and_then(|txn| txn.start_ts_if_active()).is_some() {
            self.txn.events_mut().on_stmt_rollback();
        }
        if self.rollback_txn_after_stmt() {
            return;
        }
        let rollback_txn = !committing && self.txn.explicit().is_none() && !self.session.in_transaction();
        let _rollback_txn = rollback_txn.then(|| tidb_tracing::start_thread_region_ex("session.RollbackTxn"));
        let start_ts = self.session.txn_ctx_start_ts();
        if rollback_txn {
            self.session.trace_txn_rollback();
            self.record_autocommit_abort();
        }
        self.txn.rollback_implicit();
        if rollback_txn {
            // Go `RollbackTxn`'s `OnTxnEnd`.
            let vars = self.session.vars();
            let (threshold, conn) = (vars.slow_txn_threshold(), vars.connection_id.unwrap_or(0));
            let (duration, slow) = self.txn.events_mut().on_txn_end(threshold, conn, start_ts);
            self.session.trace_txn_end(duration, slow);
        }
        // Cancel the client's active fair scope. Ordinary locks remain
        // transaction-owned, following Go StmtRollback.
        if self.txn.explicit().is_some() {
            let _ = StatementLifecycle::on_provider_pessimistic_stmt_end(self, false);
            // The statement's writes go; the transaction keeps its earlier
            // writes and native lock ownership.
            self.txn.buffer().restore(savepoint);
        } else {
            // Autocommit rollback ends the whole native transaction. Its
            // statement checkpoint cannot outlive that owner.
            self.txn.buffer().reset();
        }
    }
}

/// Go `finishStmt`'s `finishStmtError` failpoint: an integer value names the
/// one connection that fails.
fn finish_stmt_error(session: &Session) -> Option<SqlQueryError> {
    let mut injected = None;
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/session/finishStmtError", |val| {
        let fail_current_session =
            val.as_int().is_none_or(|connection_id| connection_id as u64 == session.connection_id());
        if fail_current_session {
            injected = Some(SqlQueryError::unknown("occur an error after finishStmt"));
        }
    });
    injected
}

/// Go `isTxnRetryableError`: `kv.IsTxnRetryableError`, or a schema that
/// changed under the statement.
fn is_txn_retryable_error(error: &SqlQueryError) -> bool {
    [
        &tidb_kv::ERR_TXN_RETRYABLE,
        &tidb_kv::ERR_WRITE_CONFLICT,
        &tidb_kv::ERR_WRITE_CONFLICT_IN_TIDB,
        &tidb_domain::domain_errors::ERR_INFO_SCHEMA_CHANGED,
    ]
    .iter()
    .any(|retryable| retryable.code().value() == error.code as isize)
}

/// Go `shouldRollbackTxnOnError` (`pkg/session/tidb.go`): `ErrSharedLockLost`,
/// or `exeerrors.ErrDeadlock` in a pessimistic transaction.
fn should_rollback_txn_on_error(error: &SqlQueryError, pessimistic: bool) -> bool {
    error.identity == Some(tidb_kv::ERR_SHARED_LOCK_LOST.identity())
        || (pessimistic && error.identity == Some(tidb_exeerrors::ERR_DEADLOCK.identity()))
}

/// Go `minConnectionAliveCheckBeforeCommitDuration`: fast DML does not probe
/// the socket.
const MIN_CONNECTION_ALIVE_CHECK_BEFORE_COMMIT_DURATION: std::time::Duration = std::time::Duration::from_secs(1);

/// Go `shouldCheckConnectionAliveBeforeCommit`: an autocommit INSERT, UPDATE
/// or DELETE (an EXECUTE's included) that has run for a second.
fn should_check_connection_alive_before_commit(session: &Session) -> bool {
    session.is_autocommit()
        && !session.in_transaction()
        && session.statement_kind == crate::classify::StatementKind::Dml
        && session
            .statement_observation
            .as_ref()
            .is_none_or(|observation| observation.started.elapsed() >= MIN_CONNECTION_ALIVE_CHECK_BEFORE_COMMIT_DURATION)
}

/// Go `finishStmt`'s kill check of a statement that is not read-only
/// (`handlePendingSQLKillerSignal`): signals other than the timeout are the
/// executors' unless the connection was checked here.
fn handle_pending_sql_killer_signal(session: &Session) -> Option<SqlQueryError> {
    let killer = session.sql_killer();
    let check_connection_alive = should_check_connection_alive_before_commit(session);
    if check_connection_alive {
        killer.check_connection_alive();
    }
    let signal = killer.get_kill_signal();
    if signal == tidb_sqlkiller::KillSignal::UnspecifiedKillSignal
        || !check_connection_alive && signal != tidb_sqlkiller::KillSignal::MaxExecTimeExceeded
    {
        return None;
    }
    killer
        .handle_signal()
        .map(|error| SqlQueryError::from(tidb_terror::MysqlError::from_terror(&error)))
}

#[cfg(test)]
mod finish_stmt_kill_tests {
    use super::handle_pending_sql_killer_signal;
    use crate::classify::StatementKind;

    /// Go `finishStmt`: an autocommit DML that ran for a second and whose
    /// client is gone ends with the interruption instead of its commit; a
    /// fast one, one inside a transaction and any other statement do not
    /// probe the connection.
    #[test]
    fn a_long_autocommit_dml_checks_the_connection_before_its_commit() {
        let mut session = crate::Session::new();
        let killer = session.sql_killer();
        let _probe = killer.set_is_connection_alive(std::sync::Arc::new(|| false));
        let mut answer = |kind, started_ago: u64, autocommit: &str| {
            killer.reset();
            session.run(&format!("set autocommit = {autocommit}")).unwrap();
            session.begin_statement_observation("insert into t values (1)");
            session.statement_observation.as_mut().expect("the statement is observed").started =
                tidb_goruntime::time::Instant::now() - std::time::Duration::from_millis(started_ago);
            session.statement_kind = kind;
            handle_pending_sql_killer_signal(&session).map(|error| error.code)
        };
        assert_eq!(answer(StatementKind::Dml, 1_500, "1"), Some(1317));
        assert_eq!(answer(StatementKind::Dml, 0, "1"), None);
        assert_eq!(answer(StatementKind::Select, 1_500, "1"), None);
        assert_eq!(answer(StatementKind::Other, 1_500, "1"), None);
        assert_eq!(answer(StatementKind::Dml, 1_500, "0"), None);
    }
}

#[cfg(test)]
mod should_rollback_txn_on_error_tests {
    use super::should_rollback_txn_on_error;
    use tidb_store_driver_error::sql_query_error::SqlQueryError;

    fn error(terror: &tidb_terror::TerrorError) -> SqlQueryError {
        SqlQueryError::from(tidb_terror::MysqlError::from_terror(terror))
    }

    /// Go `shouldRollbackTxnOnError`: `ErrSharedLockLost` always;
    /// `ErrDeadlock` only in a pessimistic transaction; nothing else.
    #[test]
    fn rolls_back_for_a_lost_shared_lock_or_a_pessimistic_deadlock() {
        let lost = error(&tidb_kv::ERR_SHARED_LOCK_LOST.fast_gen_by_args(&[1_u64.into(), "k".into()]));
        assert!(should_rollback_txn_on_error(&lost, false));
        assert!(should_rollback_txn_on_error(&lost, true));
        let deadlock = error(&tidb_exeerrors::ERR_DEADLOCK.gen_with_stack_by_args(&[]));
        assert!(should_rollback_txn_on_error(&deadlock, true));
        assert!(!should_rollback_txn_on_error(&deadlock, false));
        let region = error(&tidb_kv::tikv_errors::ERR_REGION_UNAVAILABLE);
        assert!(!should_rollback_txn_on_error(&region, true));
    }
}
