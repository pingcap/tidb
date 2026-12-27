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

//! Go `pkg/sessiontxn/isolation/readcommitted.go`.

use super::txn_start_ts;
use crate::{error_action, no_idea, retry_ready, StmtErrorAction, StmtErrorHandlePoint, TxnContext, TxnContextProvider};
use tidb_domain_core::cluster_transactions::OpenClusterTransaction;
use tidb_planner_core_operator_physicalop::PhysicalPlan;
use tidb_kv::cluster_storage::ClusterSnapshot;
use tidb_store_driver_error::pessimistic_lock_error::ERR_WRITE_CONFLICT;
use tidb_store_driver_error::sql_query_error::SqlQueryError;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use tidb_metrics::server::RC_CHECK_TS_CONFLICT_TOTAL;

/// Go `PessimisticRCTxnContextProvider`: every statement reads at its own
/// timestamp (`getStmtTS`), a future its first read or lock resolves --
/// under `RCCheckTS` the latest one the transaction fetched
/// (`prepareStmtTS`'s `latestOracleTS`), and after a retry the one the lock
/// step advanced to.
pub struct PessimisticRCTxnContextProvider {
    txn: Box<dyn OpenClusterTransaction>,
    /// The for-update timestamp the current statement's retry reads and
    /// locks at.
    retry_ts: Option<u64>,
    /// What `updateForUpdateTS` fetched after a lock error, promoted by
    /// `OnStmtRetry`.
    latest_for_update_ts: Option<u64>,
    /// Go `checkTSInWriteStmt`: the plan advisor kept the last oracle
    /// timestamp for this statement.
    check_ts_in_write_stmt: Arc<AtomicBool>,
    /// Go `stmtState`: the statement's timestamp future, shared with the
    /// plan advisor (which prepares it at warm-up or makes it the constant
    /// one) and with the deferred snapshot (whose first read waits for it).
    stmt_ts: Arc<Mutex<Option<StmtTsFuture>>>,
    /// The session's oracle and counters, as the statement's `OnStmtStart`
    /// found them.
    oracle: Option<crate::Oracle>,
    tso_counters: Arc<crate::failpoint::TsoCounters>,
    /// Go `StmtCtx.RCCheckTS` of the running statement.
    rc_check_ts: bool,
}

/// Go `stmtState.stmtTSFuture` (with `stmtUseStartTS`).
enum StmtTsFuture {
    /// `stmtUseStartTS`: the statement began before the transaction was
    /// prepared, and reads at its start timestamp.
    UseStartTs,
    /// `getOracleFuture`: a request already sent.
    Oracle(crate::OracleFuture),
    /// `ConstantFuture(latestOracleTS)`: the transaction's current
    /// for-update timestamp, the last oracle one.
    Constant,
}

/// Go `prepareStmtTS`: the statement's future, made now unless it is set.
fn prepare_stmt_ts(stmt_ts: &Mutex<Option<StmtTsFuture>>, rc_check_ts: bool, oracle: Option<&crate::Oracle>) {
    let mut slot = stmt_ts.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if slot.is_some() {
        return;
    }
    *slot = if rc_check_ts {
        Some(StmtTsFuture::Constant)
    } else {
        oracle.map(|oracle| StmtTsFuture::Oracle(oracle()))
    };
}

impl PessimisticRCTxnContextProvider {
    /// The provider of a pessimistic READ-COMMITTED transaction.
    #[must_use]
    pub fn new(txn: Box<dyn OpenClusterTransaction>) -> Self {
        Self {
            txn,
            retry_ts: None,
            latest_for_update_ts: None,
            check_ts_in_write_stmt: Arc::default(),
            stmt_ts: Arc::default(),
            oracle: None,
            tso_counters: Arc::default(),
            rc_check_ts: false,
        }
    }

    /// Go `GetSnapshotWithStmtReadTS` and `GetSnapshotWithStmtForUpdateTS`
    /// both read at `getStmtTS`.
    fn stmt_snapshot(&self, cx: &dyn TxnContext) -> Result<Box<dyn ClusterSnapshot>, SqlQueryError> {
        let locking = cx.locking_read();
        if let Some(ts) = self.retry_ts {
            self.txn.snapshot_at_for(ts, locking)
        } else if cx.rc_check_ts() {
            self.txn.snapshot_at_for(self.txn.for_update_ts(), locking)
        } else {
            // Go `getStmtTS`: `prepareStmtTS`, then the future's wait, whose
            // answer becomes the statement's (and for-update) timestamp.
            let stmt_ts = Arc::clone(&self.stmt_ts);
            let oracle = cx.oracle();
            let counters = cx.tso_counters();
            let phase_durations = cx.phase_durations();
            let rc_check_ts = self.rc_check_ts;
            let source: tidb_domain_core::cluster_transactions::ForUpdateTsSource = Arc::new(move || {
                prepare_stmt_ts(&stmt_ts, rc_check_ts, Some(&oracle));
                let future = stmt_ts
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .replace(StmtTsFuture::Constant);
                match future {
                    Some(StmtTsFuture::Oracle(wait)) => {
                        let ts = super::wait_ts(wait, &phase_durations)?;
                        // Go `getOracleFuture`.
                        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/sessiontxn/isolation/waitTsoOfOracleFuture")
                            .is_some()
                        {
                            counters.tso_wait_count_inc();
                        }
                        Ok(Some(ts))
                    }
                    _ => Ok(None),
                }
            });
            self.txn.deferred_statement_snapshot(locking, source)
        }
        .map_err(SqlQueryError::unknown)
    }
}

impl TxnContextProvider for PessimisticRCTxnContextProvider {
    fn txn(&self) -> &dyn OpenClusterTransaction {
        &*self.txn
    }

    fn into_txn(self: Box<Self>) -> Box<dyn OpenClusterTransaction> {
        self.txn
    }

    // Go `basePessimisticTxnContextProvider.OnPessimisticStmtStart`.
    fn on_pessimistic_stmt_start(&mut self, cx: &mut dyn TxnContext) -> Result<(), SqlQueryError> {
        self.txn.set_fair_locking(cx.pessimistic_fair_locking());
        Ok(())
    }

    fn on_pessimistic_stmt_end(
        &mut self,
        _cx: &mut dyn TxnContext,
        is_successful: bool,
    ) -> Result<(), SqlQueryError> {
        super::on_pessimistic_stmt_end(&*self.txn, is_successful)
    }

    fn get_stmt_read_ts(&mut self, _cx: &mut dyn TxnContext) -> Result<u64, SqlQueryError> {
        txn_start_ts(&*self.txn)?;
        Ok(self.txn.for_update_ts())
    }

    fn get_stmt_for_update_ts(&mut self, _cx: &mut dyn TxnContext) -> Result<u64, SqlQueryError> {
        txn_start_ts(&*self.txn)?;
        Ok(self.txn.for_update_ts())
    }

    fn get_snapshot_with_stmt_read_ts(
        &mut self,
        cx: &mut dyn TxnContext,
    ) -> Result<Box<dyn ClusterSnapshot>, SqlQueryError> {
        self.stmt_snapshot(cx)
    }

    fn get_snapshot_with_stmt_for_update_ts(
        &mut self,
        cx: &mut dyn TxnContext,
    ) -> Result<Box<dyn ClusterSnapshot>, SqlQueryError> {
        self.stmt_snapshot(cx)
    }

    // Go: "Try to mark the `RCCheckTS` flag for the first time execution of
    // in-transaction read requests using read-consistency isolation level."
    fn plan_advisor(
        &self,
        retrying: bool,
        rc_write_check_ts: bool,
        _auto_commit_txn: bool,
    ) -> Option<std::sync::Arc<dyn tidb_sessionctx::TxnPlanAdvisor>> {
        (!retrying).then(|| {
            Arc::new(RCPlanAdvisor {
                rc_write_check_ts,
                check_ts_in_write_stmt: Arc::clone(&self.check_ts_in_write_stmt),
                future: crate::txn_future(&*self.txn),
                stmt_ts: Arc::clone(&self.stmt_ts),
                oracle: self.oracle.clone(),
                tso_counters: Arc::clone(&self.tso_counters),
                rc_check_ts: self.rc_check_ts,
            }) as _
        })
    }

    fn on_stmt_start(
        &mut self,
        cx: &mut dyn TxnContext,
        node: Option<&tidb_ast::Stmt>,
    ) -> Result<(), SqlQueryError> {
        if node.is_some_and(|node| cx.need_set_rc_check_ts_flag(node)) {
            cx.set_rc_check_ts();
        }
        self.tso_counters = cx.tso_counters();
        self.oracle = Some(cx.oracle());
        self.rc_check_ts = cx.rc_check_ts();
        self.retry_ts = None;
        self.latest_for_update_ts = None;
        self.check_ts_in_write_stmt.store(false, Ordering::Relaxed);
        // Go `getStmtTS` sets the statement's timestamp on the snapshot.
        self.txn.reset_statement_reads();
        // Go `prepareStmt(!p.isTxnPrepared)`.
        let prepared = crate::txn_future(&*self.txn)
            .and_then(|future| future.upgrade())
            .is_none_or(|future| future.is_txn_prepared());
        *self.stmt_ts.lock().unwrap_or_else(std::sync::PoisonError::into_inner) =
            (!prepared).then_some(StmtTsFuture::UseStartTs);
        Ok(())
    }

    // Go RC `OnStmtRetry`: a fresh statement timestamp (`prepareStmt`), the
    // one a lock error's `updateForUpdateTS` fetched when there is one, and
    // fair locking retries.
    fn on_stmt_retry(&mut self, cx: &mut dyn TxnContext) -> Result<(), SqlQueryError> {
        super::on_stmt_retry(&*self.txn);
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/sessiontxn/isolation/CallOnStmtRetry").is_some() {
            cx.tso_counters().on_stmt_retry_count_inc();
        }
        if self.latest_for_update_ts.is_none() {
            super::repeatable_read::update_for_update_ts(&*self.txn, cx, &mut self.latest_for_update_ts)?;
        }
        self.check_ts_in_write_stmt.store(false, Ordering::Relaxed);
        self.retry_ts = self.latest_for_update_ts.take();
        self.txn.reset_statement_reads();
        // Go `prepareStmt(false)`.
        *self.stmt_ts.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        self.txn.retry_fair_locking().map_err(SqlQueryError::unknown)
    }

    /// Go `handleAfterPessimisticLockError`: a write conflict within the
    /// statement's lock wait timeout or a retryable single-statement deadlock
    /// retries the statement; any other error is its failure.
    fn on_stmt_error_for_next_action(
        &mut self,
        cx: &mut dyn TxnContext,
        point: StmtErrorHandlePoint,
        error: SqlQueryError,
    ) -> Result<StmtErrorAction, SqlQueryError> {
        match point {
            StmtErrorHandlePoint::AfterPessimisticLock => {
                let retryable = super::repeatable_read::deadlock_of(&error)
                    .map_or(error.code == ERR_WRITE_CONFLICT, |deadlock| deadlock.is_retryable);
                if !retryable {
                    return error_action(error);
                }
                super::repeatable_read::prepare_lock_error_retry(&*self.txn, cx, &error)?;
                if error.code == ERR_WRITE_CONFLICT && self.check_ts_in_write_stmt.load(Ordering::Relaxed) {
                    RC_CHECK_TS_CONFLICT_TOTAL.with_label_values(&["write_check"]).inc();
                }
                super::repeatable_read::update_for_update_ts(&*self.txn, cx, &mut self.latest_for_update_ts)?;
                retry_ready()
            }
            // Go `handleAfterQueryError`: a write conflict met by a
            // statement that read with `RCCheckTS` is retried from the
            // beginning.
            StmtErrorHandlePoint::AfterQuery
                if error.code == ERR_WRITE_CONFLICT && cx.rc_check_ts() =>
            {
                RC_CHECK_TS_CONFLICT_TOTAL.with_label_values(&["read_check"]).inc();
                tidb_logutil::bg_logger().info(
                    "RC read with ts checking has failed, retry RC read",
                    &[
                        tidb_log::Field::string("sql", cx.sql_for_log()),
                        tidb_logutil::zap_error(error.error_string()),
                    ],
                );
                retry_ready()
            }
            StmtErrorHandlePoint::AfterQuery => no_idea(),
        }
    }

}

/// Go `PessimisticRCTxnContextProvider.AdviseOptimizeWithPlan` under
/// `tidb_rc_write_check_ts`: the kept timestamp is read with `RCCheckTS`
/// (`checkTSInWriteStmt`).
pub struct RCPlanAdvisor {
    /// Go `SessionVars.RcWriteCheckTS`.
    pub rc_write_check_ts: bool,
    check_ts_in_write_stmt: Arc<AtomicBool>,
    future: Option<crate::WeakTxnFuture>,
    stmt_ts: Arc<Mutex<Option<StmtTsFuture>>>,
    oracle: Option<crate::Oracle>,
    tso_counters: Arc<crate::failpoint::TsoCounters>,
    rc_check_ts: bool,
}

impl std::fmt::Debug for RCPlanAdvisor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RCPlanAdvisor")
            .field("rc_write_check_ts", &self.rc_write_check_ts)
            .finish_non_exhaustive()
    }
}

impl tidb_sessionctx::TxnPlanAdvisor for RCPlanAdvisor {
    fn advise_optimize_with_plan(
        &self,
        plan: &dyn std::any::Any,
        insert_replace_or_on_duplicate: bool,
    ) -> bool {
        let mut stmt_ts = self.stmt_ts.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        // Go: `if p.stmtUseStartTS || !p.latestOracleTSValid { return nil }`
        // (no advisor is published for a retry, whose oracle timestamp is
        // invalid).
        if matches!(*stmt_ts, Some(StmtTsFuture::UseStartTs)) {
            return false;
        }
        let use_last_oracle_ts = plan.downcast_ref::<PhysicalPlan>().is_some_and(|plan| {
            plan_skip_get_tso_from_pd(plan, self.rc_write_check_ts, insert_replace_or_on_duplicate, false)
        });
        if use_last_oracle_ts {
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/sessiontxn/isolation/tsoUseConstantFuture").is_some() {
                self.tso_counters.tso_use_constant_count_inc();
            }
            self.check_ts_in_write_stmt.store(true, Ordering::Relaxed);
            *stmt_ts = Some(StmtTsFuture::Constant);
        }
        use_last_oracle_ts
    }

    // Go `PessimisticRCTxnContextProvider.AdviseWarmup`: `prepareTxn`, then
    // `prepareStmtTS`.
    fn advise_warmup(&self) {
        crate::advise_warmup(self.future.as_ref());
        prepare_stmt_ts(&self.stmt_ts, self.rc_check_ts, self.oracle.as_ref());
    }
    fn prepare_txn_pipelined(&self, pipelined: &mut dyn FnMut() -> Option<tikv_client::PipelinedTxnOptions>) {
        crate::prepare_txn_pipelined(self.future.as_ref(), pipelined);
    }
}

/// Go `planSkipGetTsoFromPD`.
pub fn plan_skip_get_tso_from_pd(
    plan: &PhysicalPlan,
    rc_write_check_ts: bool,
    insert_replace_or_on_duplicate: bool,
    in_lock_or_write_stmt: bool,
) -> bool {
    match plan {
        PhysicalPlan::PointGet(point) => rc_write_check_ts && (point.lock || in_lock_or_write_stmt),
        PhysicalPlan::Dml(root) => match root.go_operator.as_str() {
            "Insert" => root.select_plan.is_none() && !insert_replace_or_on_duplicate,
            _ => root.select_plan.as_ref().is_some_and(|select| {
                plan_skip_get_tso_from_pd(select, rc_write_check_ts, false, true)
            }),
        },
        _ => {
            let children = plan.children();
            let is_physical_lock = matches!(plan, PhysicalPlan::Lock(_));
            !children.is_empty()
                && children.iter().all(|child| {
                    plan_skip_get_tso_from_pd(
                        child,
                        rc_write_check_ts,
                        false,
                        is_physical_lock || in_lock_or_write_stmt,
                    )
                })
        }
    }
}
