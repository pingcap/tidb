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

//! Go `pkg/sessiontxn/isolation/repeatable_read.go`.

use super::txn_start_ts;
use crate::{error_action, no_idea, retry_ready, StmtErrorAction, StmtErrorHandlePoint, TxnContext, TxnContextProvider};
use tidb_domain_core::cluster_transactions::OpenClusterTransaction;
use tidb_planner_core_operator_physicalop::PhysicalPlan;
use tidb_kv::cluster_storage::ClusterSnapshot;
use tidb_store_driver_error::pessimistic_lock_error::{lock_error_to_sql_error, ERR_WRITE_CONFLICT};
use tidb_store_driver_error::sql_query_error::SqlQueryError;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tidb_log::{Field, Level, Value};
use tikv_client::DeadlockError;

/// Go `PessimisticRRTxnContextProvider`: reads at the start timestamp; a DML
/// or locking read at a fresh for-update timestamp, resolved at its first
/// read or lock (Go `getForUpdateTs`), unless the statement is retried, which
/// reads at the timestamp the lock step advanced to.
pub struct PessimisticRRTxnContextProvider {
    txn: Box<dyn OpenClusterTransaction>,
    /// The for-update timestamp the current statement's retry reads and
    /// locks at (Go `forUpdateTS` after `OnStmtRetry`).
    retry_ts: Option<u64>,
    /// Go `latestForUpdateTS`: what `updateForUpdateTS` fetched after a
    /// lock error, promoted by `OnStmtRetry`.
    latest_for_update_ts: Option<u64>,
    /// Go `optimizeForNotFetchingLatestTS`: set by the plan advisor, read
    /// by the deferred snapshot's `getForUpdateTs`.
    optimize_for_not_fetching_latest_ts: Arc<AtomicBool>,
}

impl PessimisticRRTxnContextProvider {
    /// The provider of a pessimistic REPEATABLE-READ transaction.
    #[must_use]
    pub fn new(txn: Box<dyn OpenClusterTransaction>) -> Self {
        Self {
            txn,
            retry_ts: None,
            latest_for_update_ts: None,
            optimize_for_not_fetching_latest_ts: Arc::default(),
        }
    }

    fn retry_snapshot(&self, locking: bool) -> Option<Result<Box<dyn ClusterSnapshot>, SqlQueryError>> {
        self.retry_ts.map(|ts| self.txn.snapshot_at_for(ts, locking).map_err(SqlQueryError::unknown))
    }
}

impl TxnContextProvider for PessimisticRRTxnContextProvider {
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
        txn_start_ts(&*self.txn)
    }

    fn get_stmt_for_update_ts(&mut self, _cx: &mut dyn TxnContext) -> Result<u64, SqlQueryError> {
        txn_start_ts(&*self.txn)?;
        Ok(self.txn.for_update_ts())
    }

    // Go `getStmtReadTS` is the start ts; `getForUpdateTs` a fresh one.
    fn stmt_read_ts_precedes_for_update_ts(&self) -> bool {
        true
    }

    fn get_snapshot_with_stmt_read_ts(
        &mut self,
        cx: &mut dyn TxnContext,
    ) -> Result<Box<dyn ClusterSnapshot>, SqlQueryError> {
        let locking = cx.locking_read();
        self.retry_snapshot(locking).unwrap_or_else(|| {
            self.txn.snapshot_for(locking).map_err(SqlQueryError::unknown)
        })
    }

    fn get_snapshot_with_stmt_for_update_ts(
        &mut self,
        cx: &mut dyn TxnContext,
    ) -> Result<Box<dyn ClusterSnapshot>, SqlQueryError> {
        let locking = cx.locking_read();
        self.retry_snapshot(locking).unwrap_or_else(|| {
            let source = super::for_update_ts_source(
                Arc::clone(&self.optimize_for_not_fetching_latest_ts),
                cx.oracle(),
                cx.phase_durations(),
            );
            self.txn
                .deferred_statement_snapshot(locking, source)
                .map_err(SqlQueryError::unknown)
        })
    }

    fn plan_advisor(
        &self,
        _retrying: bool,
        _rc_write_check_ts: bool,
        _auto_commit_txn: bool,
    ) -> Option<std::sync::Arc<dyn tidb_sessionctx::TxnPlanAdvisor>> {
        Some(Arc::new(RRPlanAdvisor {
            future: crate::txn_future(&*self.txn),
            optimize_for_not_fetching_latest_ts: Arc::clone(&self.optimize_for_not_fetching_latest_ts),
        }))
    }

    fn on_stmt_start(
        &mut self,
        _cx: &mut dyn TxnContext,
        _node: Option<&tidb_ast::Stmt>,
    ) -> Result<(), SqlQueryError> {
        self.retry_ts = None;
        self.latest_for_update_ts = None;
        self.optimize_for_not_fetching_latest_ts.store(false, Ordering::Release);
        Ok(())
    }

    // Go `PessimisticRRTxnContextProvider.OnStmtRetry`: the timestamp
    // `updateForUpdateTS` fetched becomes the statement's, and fair locking
    // retries (`retryFairLockingIfNeeded`).
    // With no lock error's timestamp, Go resets `forUpdateTS` to 0 and the
    // retry fetches a fresh one when it next reads (here, the deferred
    // snapshot's first read).
    fn on_stmt_retry(&mut self, _cx: &mut dyn TxnContext) -> Result<(), SqlQueryError> {
        super::on_stmt_retry(&*self.txn);
        self.retry_ts = self.latest_for_update_ts;
        self.optimize_for_not_fetching_latest_ts.store(false, Ordering::Release);
        self.txn.retry_fair_locking().map_err(SqlQueryError::unknown)
    }

    /// Go `handleAfterPessimisticLockError`: a write conflict within the
    /// statement's lock wait timeout or a retryable single-statement deadlock
    /// retries the statement. After any other error but a deadlock the
    /// for-update timestamp still moves: a lock that failed (`NOWAIT`, a kill)
    /// is rolled back asynchronously at the old one, and would take with it
    /// the lock a next statement gets at the same timestamp.
    fn on_stmt_error_for_next_action(
        &mut self,
        cx: &mut dyn TxnContext,
        point: StmtErrorHandlePoint,
        error: SqlQueryError,
    ) -> Result<StmtErrorAction, SqlQueryError> {
        match point {
            StmtErrorHandlePoint::AfterPessimisticLock => {
                let deadlock = deadlock_of(&error);
                if deadlock.is_some_and(|deadlock| !deadlock.is_retryable) {
                    return error_action(error);
                }
                if deadlock.is_none() && error.code != ERR_WRITE_CONFLICT {
                    if let Err(failed) = update_for_update_ts(&*self.txn, cx, &mut self.latest_for_update_ts) {
                        tidb_logutil::bg_logger()
                            .warn("UpdateForUpdateTS failed", &[tidb_logutil::zap_error(failed.error_string())]);
                    }
                    return error_action(error);
                }
                prepare_lock_error_retry(&*self.txn, cx, &error)?;
                if update_for_update_ts(&*self.txn, cx, &mut self.latest_for_update_ts).is_err() {
                    return error_action(error);
                }
                retry_ready()
            }
            StmtErrorHandlePoint::AfterQuery => no_idea(),
        }
    }

}

/// Go `errors.Cause(lockErr).(*tikverr.ErrDeadlock)`.
pub(crate) fn deadlock_of(lock_err: &SqlQueryError) -> Option<&DeadlockError> {
    lock_err.cause.as_ref().and_then(|cause| cause.0.downcast_ref())
}

/// Go `handleAfterPessimisticLockError` of both pessimistic providers, up to
/// `updateForUpdateTS`. A single-statement deadlock leaves fair locking:
/// kept, the locks this statement has taken would still block the other
/// transaction after the retry, and the deadlock would not be resolved. A
/// write conflict met by a statement that has waited for locks as long as
/// `innodb_lock_wait_timeout` allows fails with `ErrLockWaitTimeout`.
pub(crate) fn prepare_lock_error_retry(
    txn: &dyn OpenClusterTransaction,
    cx: &dyn TxnContext,
    lock_err: &SqlQueryError,
) -> Result<(), SqlQueryError> {
    let start_ts = Field::new("txn", Value::U64(txn.start_ts()));
    if let Some(deadlock) = deadlock_of(lock_err) {
        let deadlock = &deadlock.deadlock;
        let lock_key = tidb_kv::Key::from_bytes(deadlock.lock_key.clone());
        tidb_logutil::bg_logger().info(
            "single statement deadlock, retry statement",
            &[
                start_ts,
                Field::new("lockTS", Value::U64(deadlock.lock_ts)),
                Field::string("lockKey", tidb_redact::stringer(cx.enable_redact_log(), &lock_key).to_string()),
                Field::new("deadlockKeyHash", Value::U64(deadlock.deadlock_key_hash)),
            ],
        );
        return txn.cancel_fair_locking().map_err(SqlQueryError::unknown);
    }
    if lock_err.code == ERR_WRITE_CONFLICT {
        let wait_time = cx.lock_wait_start_time().elapsed().unwrap_or_default();
        if wait_time.as_millis() >= u128::from(cx.lock_wait_timeout()) {
            return Err(lock_error_to_sql_error(&*tidb_kv::tikv_errors::ERR_LOCK_WAIT_TIMEOUT));
        }
        let logger = tidb_logutil::bg_logger();
        if logger.enabled(Level::Debug) {
            logger.debug(
                "pessimistic write conflict, retry statement",
                &[
                    start_ts,
                    Field::new("forUpdateTS", Value::U64(txn.for_update_ts())),
                    Field::string("err", lock_err.error_string()),
                ],
            );
        }
    }
    Ok(())
}

/// Go `updateForUpdateTS`: a fresh `CurrentVersion` becomes the
/// transaction's for-update timestamp (`TxnCtx.SetForUpdateTS`,
/// `txn.SetOption(kv.SnapshotTS, ...)`) and the provider's latest one.
pub(crate) fn update_for_update_ts(
    txn: &dyn OpenClusterTransaction,
    cx: &dyn TxnContext,
    latest: &mut Option<u64>,
) -> Result<(), SqlQueryError> {
    txn_start_ts(txn)?;
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/sessiontxn/isolation/RequestTsoFromPD").is_some() {
        cx.tso_counters().tso_request_count_inc();
    }
    let version = cx.current_version()?;
    txn.set_for_update_ts(version).map_err(SqlQueryError::unknown)?;
    *latest = Some(version);
    Ok(())
}

/// Go `PessimisticRRTxnContextProvider.AdviseOptimizeWithPlan`: a point get
/// (or a write whose reads are all point gets) keeps the current for-update
/// timestamp (`optimizeForNotFetchingLatestTS`).
#[derive(Debug)]
pub struct RRPlanAdvisor {
    future: Option<crate::WeakTxnFuture>,
    optimize_for_not_fetching_latest_ts: Arc<AtomicBool>,
}

impl tidb_sessionctx::TxnPlanAdvisor for RRPlanAdvisor {
    fn advise_optimize_with_plan(
        &self,
        plan: &dyn std::any::Any,
        _insert_replace_or_on_duplicate: bool,
    ) -> bool {
        if let Some(plan) = plan.downcast_ref::<PhysicalPlan>() {
            self.optimize_for_not_fetching_latest_ts
                .store(not_need_get_latest_ts_from_pd(plan, false), Ordering::Release);
        }
        false
    }

    fn advise_warmup(&self) {
        crate::advise_warmup(self.future.as_ref());
    }
    fn prepare_txn_pipelined(&self, pipelined: &mut dyn FnMut() -> Option<tikv_client::PipelinedTxnOptions>) {
        crate::prepare_txn_pipelined(self.future.as_ref(), pipelined);
    }
}

/// Go `notNeedGetLatestTSFromPD`.
pub fn not_need_get_latest_ts_from_pd(plan: &PhysicalPlan, in_lock_or_write_stmt: bool) -> bool {
    match plan {
        PhysicalPlan::PointGet(point) => !in_lock_or_write_stmt || point.lock,
        PhysicalPlan::BatchPointGet(batch) => !in_lock_or_write_stmt || batch.lock,
        PhysicalPlan::Dml(root) => match root.go_operator.as_str() {
            "Insert" => root.select_plan.is_none(),
            _ => root
                .select_plan
                .as_ref()
                .is_some_and(|select| not_need_get_latest_ts_from_pd(select, true)),
        },
        _ => {
            let children = plan.children();
            let is_physical_lock = matches!(plan, PhysicalPlan::Lock(_));
            !children.is_empty()
                && children.iter().all(|child| {
                    not_need_get_latest_ts_from_pd(child, is_physical_lock || in_lock_or_write_stmt)
                })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_goruntime::sync::Mutex;
    use tidb_store_driver_txn::cluster_storage::MutationBuffer;

    /// What the provider asked of the transaction, in order.
    #[derive(Default)]
    struct RecordingTxn {
        calls: std::sync::Arc<Mutex<Vec<String>>>,
        source: std::sync::Arc<Mutex<Option<tidb_domain_core::cluster_transactions::ForUpdateTsSource>>>,
    }

    impl OpenClusterTransaction for RecordingTxn {
        fn start_ts(&self) -> u64 {
            10
        }
        fn opened_at(&self) -> std::time::Instant {
            std::time::Instant::now()
        }
        fn set_resource_group_name(&self, _name: &str) -> Result<(), String> {
            Ok(())
        }
        fn set_statement_assertion_level(&self, _level: tidb_proto::KvrpcAssertionLevel) -> Result<(), String> {
            Ok(())
        }
        fn snapshot(&self) -> Result<Box<dyn ClusterSnapshot>, String> {
            Err("unused".to_owned())
        }
        fn commit(self: Box<Self>, _buffer: &MutationBuffer) -> Result<u64, SqlQueryError> {
            Ok(0)
        }
        fn rollback(self: Box<Self>) -> Result<(), String> {
            Ok(())
        }
        fn set_for_update_ts(&self, timestamp: u64) -> Result<(), String> {
            self.calls.lock().unwrap().push(format!("SetForUpdateTS({timestamp})"));
            Ok(())
        }
        fn retry_fair_locking(&self) -> Result<(), String> {
            self.calls.lock().unwrap().push("RetryFairLocking".to_owned());
            Ok(())
        }
        fn cancel_fair_locking(&self) -> Result<(), String> {
            self.calls.lock().unwrap().push("CancelFairLocking".to_owned());
            Ok(())
        }
        fn deferred_statement_snapshot(
            &self,
            _locking: bool,
            source: tidb_domain_core::cluster_transactions::ForUpdateTsSource,
        ) -> Result<Box<dyn ClusterSnapshot>, String> {
            *self.source.lock().unwrap() = Some(source);
            Err("captured".to_owned())
        }
    }

    #[derive(Default)]
    struct Cx {
        /// How long the statement has waited for locks.
        waited: std::time::Duration,
        /// PD answers no timestamp.
        no_version: bool,
    }

    impl crate::isolation::ProviderSessionVars for Cx {
        fn retry_limit(&self) -> i64 {
            0
        }
        fn snapshot_ts(&self) -> u64 {
            0
        }
        fn in_txn(&self) -> bool {
            true
        }
        fn in_restricted_sql(&self) -> bool {
            false
        }
        fn disable_txn_auto_retry(&self) -> bool {
            true
        }
    }

    impl TxnContext for Cx {
        fn rc_check_ts(&self) -> bool {
            false
        }
        fn set_rc_check_ts(&mut self) {}
        fn pessimistic_fair_locking(&self) -> bool {
            true
        }
        fn need_set_rc_check_ts_flag(&self, _node: &tidb_ast::Stmt) -> bool {
            false
        }
        fn locking_read(&self) -> bool {
            false
        }
        fn oracle(&self) -> crate::Oracle {
            Arc::new(|| Box::new(|| Ok(42)))
        }
        fn current_version(&self) -> Result<u64, SqlQueryError> {
            if self.no_version {
                return Err(SqlQueryError::unknown("PD is gone"));
            }
            Ok(42)
        }
        fn lock_wait_start_time(&self) -> std::time::SystemTime {
            std::time::SystemTime::now() - self.waited
        }
        fn lock_wait_timeout(&self) -> u64 {
            1_000
        }
        fn enable_redact_log(&self) -> &str {
            "OFF"
        }
        fn sql_for_log(&self) -> String {
            String::new()
        }
        fn phase_durations(&self) -> tidb_variable::phase_durations::SessionPhaseDurations {
            Default::default()
        }
        fn tso_counters(&self) -> Arc<crate::failpoint::TsoCounters> {
            Arc::default()
        }
    }

    fn write_conflict() -> SqlQueryError {
        SqlQueryError { code: ERR_WRITE_CONFLICT, ..SqlQueryError::unknown("write conflict") }
    }

    fn deadlock(is_retryable: bool) -> tikv_client::Error {
        tikv_client::Error::Deadlock(DeadlockError {
            deadlock: tidb_proto::kvrpcpb::Deadlock { lock_ts: 7, lock_key: b"k".to_vec(), ..Default::default() },
            is_retryable,
        })
    }

    /// Go `handleAfterPessimisticLockError`: a repeatable-read transaction
    /// takes a new for-update timestamp after a lock that failed for good, a
    /// deadlock aside, and the statement fails with the lock's error, also
    /// when no timestamp can be had.
    #[test]
    fn a_failed_lock_moves_the_for_update_ts() {
        let no_wait = || lock_error_to_sql_error(&*tidb_kv::tikv_errors::ERR_LOCK_ACQUIRE_FAIL_AND_NO_WAIT_SET);
        let deadlock = || lock_error_to_sql_error(&deadlock(false));
        for (error, no_version, moved) in [
            (no_wait(), false, true),
            (no_wait(), true, false),
            (deadlock(), false, false),
            (write_conflict(), true, false),
        ] {
            for read_committed in [false, true] {
                if read_committed && error.code == ERR_WRITE_CONFLICT {
                    continue;
                }
                let txn = RecordingTxn::default();
                let calls = std::sync::Arc::clone(&txn.calls);
                let mut provider: Box<dyn TxnContextProvider> = if read_committed {
                    Box::new(crate::isolation::readcommitted::PessimisticRCTxnContextProvider::new(Box::new(txn)))
                } else {
                    Box::new(PessimisticRRTxnContextProvider::new(Box::new(txn)))
                };
                let mut cx = Cx { no_version, ..Cx::default() };
                let point = StmtErrorHandlePoint::AfterPessimisticLock;
                let answer = provider.on_stmt_error_for_next_action(&mut cx, point, error.clone()).unwrap_err();
                assert_eq!((answer.code, &answer.message), (error.code, &error.message));
                let expected: &[&str] = if moved && !read_committed { &["SetForUpdateTS(42)"] } else { &[] };
                assert_eq!(*calls.lock().unwrap(), expected, "{error:?}");
            }
        }
    }

    /// Go `handlePessimisticLockError`: `OnStmtErrorForNextAction`'s
    /// `updateForUpdateTS` hands the transaction a fresh `CurrentVersion`,
    /// and `OnStmtRetry` reads at it and retries fair locking.
    #[test]
    fn a_lock_error_retry_moves_to_a_fresh_for_update_ts() {
        let txn = RecordingTxn::default();
        let calls = std::sync::Arc::clone(&txn.calls);
        let mut provider = PessimisticRRTxnContextProvider::new(Box::new(txn));
        let mut cx = Cx::default();
        let action = provider
            .on_stmt_error_for_next_action(
                &mut cx,
                StmtErrorHandlePoint::AfterPessimisticLock,
                write_conflict(),
            )
            .unwrap();
        assert!(matches!(action, crate::StmtErrorAction::RetryReady));
        provider.on_stmt_retry(&mut cx).unwrap();
        assert_eq!(provider.retry_ts, Some(42));
        assert_eq!(*calls.lock().unwrap(), ["SetForUpdateTS(42)", "RetryFairLocking"]);
    }

    /// Go `handleAfterPessimisticLockError` of both pessimistic providers: a
    /// single-statement deadlock cancels fair locking before the for-update
    /// timestamp advances; a write conflict does not.
    #[test]
    fn a_single_statement_deadlock_leaves_fair_locking() {
        let deadlock = deadlock(true);
        for read_committed in [false, true] {
            let txn = RecordingTxn::default();
            let calls = std::sync::Arc::clone(&txn.calls);
            let mut provider: Box<dyn TxnContextProvider> = if read_committed {
                Box::new(crate::isolation::readcommitted::PessimisticRCTxnContextProvider::new(Box::new(txn)))
            } else {
                Box::new(PessimisticRRTxnContextProvider::new(Box::new(txn)))
            };
            let mut act = |error| {
                let action = provider.on_stmt_error_for_next_action(
                    &mut Cx::default(),
                    StmtErrorHandlePoint::AfterPessimisticLock,
                    error,
                );
                assert!(matches!(action, Ok(crate::StmtErrorAction::RetryReady)));
                std::mem::take(&mut *calls.lock().unwrap())
            };
            assert_eq!(act(lock_error_to_sql_error(&deadlock)), ["CancelFairLocking", "SetForUpdateTS(42)"]);
            assert_eq!(act(write_conflict()), ["SetForUpdateTS(42)"]);
        }
    }

    /// Go `handleAfterPessimisticLockError` of both pessimistic providers: a
    /// write conflict met after `LockWaitTimeout` ends the statement with
    /// `ErrLockWaitTimeout`; before it, and for a retryable deadlock at any
    /// time, the statement retries.
    #[test]
    fn a_write_conflict_past_the_lock_wait_timeout_ends_the_statement() {
        let deadlock = || lock_error_to_sql_error(&deadlock(true));
        for read_committed in [false, true] {
            let mut provider: Box<dyn TxnContextProvider> = if read_committed {
                Box::new(crate::isolation::readcommitted::PessimisticRCTxnContextProvider::new(Box::new(
                    RecordingTxn::default(),
                )))
            } else {
                Box::new(PessimisticRRTxnContextProvider::new(Box::new(RecordingTxn::default())))
            };
            let mut act = |waited, error| {
                let mut cx = Cx { waited: std::time::Duration::from_millis(waited), ..Cx::default() };
                provider.on_stmt_error_for_next_action(&mut cx, StmtErrorHandlePoint::AfterPessimisticLock, error)
            };
            assert!(matches!(act(0, write_conflict()), Ok(crate::StmtErrorAction::RetryReady)));
            let error = act(1_000, write_conflict()).err().expect("the lock wait timeout passed");
            assert_eq!(
                (error.code, error.message.as_str()),
                (1205, "Lock wait timeout exceeded; try restarting transaction")
            );
            assert!(matches!(act(1_000, deadlock()), Ok(crate::StmtErrorAction::RetryReady)));
        }
    }

    /// Go `getForUpdateTs`: a fresh timestamp unless the plan advisor set
    /// `optimizeForNotFetchingLatestTS` (a point get), which the next
    /// statement's `OnStmtStart` clears.
    #[test]
    fn a_point_get_plan_keeps_the_for_update_ts_until_the_next_statement() {
        let txn = RecordingTxn::default();
        let source = std::sync::Arc::clone(&txn.source);
        let mut provider = PessimisticRRTxnContextProvider::new(Box::new(txn));
        let mut cx = Cx::default();
        let mut ask = |provider: &mut PessimisticRRTxnContextProvider| {
            let _ = provider.get_snapshot_with_stmt_for_update_ts(&mut cx);
            (source.lock().unwrap().take().unwrap())().unwrap()
        };
        assert_eq!(ask(&mut provider), Some(42));
        let advisor = provider.plan_advisor(false, false, false).unwrap();
        let point_get = PhysicalPlan::PointGet(Default::default());
        assert!(!advisor.advise_optimize_with_plan(&point_get, false));
        assert_eq!(ask(&mut provider), None);
        provider.on_stmt_start(&mut Cx::default(), None).unwrap();
        assert_eq!(ask(&mut provider), Some(42));
    }
}
