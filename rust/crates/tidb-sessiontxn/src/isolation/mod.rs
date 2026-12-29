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

//! Go `pkg/sessiontxn/isolation`: the providers of each isolation level.

pub mod optimistic;
pub mod readcommitted;
pub mod repeatable_read;
pub mod serializable;

use tidb_domain_core::cluster_transactions::OpenClusterTransaction;
use tidb_terror::MysqlError;

/// The `*variable.SessionVars` fields Go's providers read.
pub trait ProviderSessionVars {
    /// Go `SessionVars.RetryLimit` (`@@tidb_retry_limit`).
    fn retry_limit(&self) -> i64;
    /// Go `SessionVars.SnapshotTS` (`@@tidb_snapshot`), 0 when unset.
    fn snapshot_ts(&self) -> u64;
    /// Go `SessionVars.InTxn()`.
    fn in_txn(&self) -> bool;
    /// Go `SessionVars.InRestrictedSQL`.
    fn in_restricted_sql(&self) -> bool;
    /// Go `SessionVars.DisableTxnAutoRetry`.
    fn disable_txn_auto_retry(&self) -> bool;
}

/// The deferred statement snapshot's question to its provider at its first
/// read: Go repeatable read's `getForUpdateTs` and read committed's
/// `getStmtTS`. With `keep` (`optimizeForNotFetchingLatestTS`, or read
/// committed's constant future of the last oracle timestamp) the statement
/// keeps the transaction's for-update timestamp; otherwise a fresh one
/// becomes it.
pub(crate) fn for_update_ts_source(
    keep: std::sync::Arc<std::sync::atomic::AtomicBool>,
    oracle: crate::Oracle,
    phase_durations: tidb_variable::phase_durations::SessionPhaseDurations,
    for_update_ts: tidb_variable::vars::CurrentTso,
) -> tidb_domain_core::cluster_transactions::ForUpdateTsSource {
    std::sync::Arc::new(move || {
        if !keep.load(std::sync::atomic::Ordering::Acquire) {
            for_update_ts.advance(wait_ts(oracle(), &phase_durations)?);
        }
        Ok(for_update_ts.get())
    })
}

/// Go `getForUpdateTs`'s and `getStmtTS`'s wait for the statement's
/// timestamp, which `DurationWaitTS` adds up.
pub(crate) fn wait_ts(
    future: crate::OracleFuture,
    phase_durations: &tidb_variable::phase_durations::SessionPhaseDurations,
) -> Result<u64, String> {
    let start = tidb_goruntime::time::Instant::now();
    let ts = future()?;
    phase_durations.add_duration_wait_ts(start.elapsed());
    Ok(ts)
}

/// Go `basePessimisticTxnContextProvider.OnPessimisticStmtStart`.
pub(crate) fn on_pessimistic_stmt_start(
    txn: &dyn OpenClusterTransaction,
    cx: &dyn crate::TxnContext,
) -> Result<(), MysqlError> {
    if cx.pessimistic_fair_locking() {
        txn.start_fair_locking().map_err(MysqlError::unknown)?;
    }
    Ok(())
}

/// Go `basePessimisticTxnContextProvider.OnPessimisticStmtEnd`: the
/// statement's fair-locking scope ends (done when it succeeded, cancelled
/// when it failed), then its pessimistic lock cache joins the transaction's
/// (`FlushStmtPessimisticLockCache`) or goes.
pub(crate) fn on_pessimistic_stmt_end(
    txn: &dyn OpenClusterTransaction,
    is_successful: bool,
) -> Result<(), MysqlError> {
    if txn.is_in_fair_locking_mode() {
        if is_successful { txn.done_fair_locking() } else { txn.cancel_fair_locking() }.map_err(MysqlError::unknown)?;
    }
    if let Some(cache) = txn.pessimistic_lock_cache() {
        if is_successful {
            cache.flush_stmt_pessimistic_lock_cache();
        } else {
            cache.clear_current_stmt_pessimistic_lock_cache();
        }
    }
    Ok(())
}

/// Go `basePessimisticTxnContextProvider.retryFairLockingIfNeeded`.
pub(crate) fn retry_fair_locking_if_needed(txn: &dyn OpenClusterTransaction) -> Result<(), MysqlError> {
    if txn.is_in_fair_locking_mode() {
        txn.retry_fair_locking().map_err(MysqlError::unknown)?;
    }
    Ok(())
}

/// Go `basePessimisticTxnContextProvider.cancelFairLockingIfNeeded`.
pub(crate) fn cancel_fair_locking_if_needed(txn: &dyn OpenClusterTransaction) -> Result<(), MysqlError> {
    if txn.is_in_fair_locking_mode() {
        txn.cancel_fair_locking().map_err(MysqlError::unknown)?;
    }
    Ok(())
}

/// Go `baseTxnContextProvider.OnStmtRetry`: the retried statement's lock
/// cache goes (`TxnCtx.CurrentStmtPessimisticLockCache = nil`).
pub(crate) fn on_stmt_retry(txn: &dyn OpenClusterTransaction) {
    if let Some(cache) = txn.pessimistic_lock_cache() {
        cache.clear_current_stmt_pessimistic_lock_cache();
    }
}

/// Go `baseTxnContextProvider.getTxnStartTS`: activates the transaction.
pub(crate) fn txn_start_ts(txn: &dyn OpenClusterTransaction) -> Result<u64, MysqlError> {
    txn.activate().map_err(|error| error.to_mysql_error())?;
    Ok(txn.start_ts())
}
