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
// See the License for the specific language governing permissions and
// limitations under the License.

//! Turning a TiKV pessimistic-lock failure into the error a SQL client sees.
//!
//! `tidb-kv` reports why a locking statement failed in TiKV's own terms.
//! Go converts those in two places: `pkg/store/driver/error.ToTiDBErr` maps
//! the client-go NOWAIT and lock-wait-timeout errors to `ClassTiKV`'s 3572 and
//! 1205, and `pkg/executor/adapter.go`'s deferred `errors.Cause(err).(*
//! tikverr.ErrDeadlock)` check replaces a proven deadlock with
//! `exeerrors.ErrDeadlock`, which is `ClassExecutor` over `mysql.
//! ErrLockDeadlock` (1213).
//!
//! Captured from TiDB's mock store, two sessions in `BEGIN PESSIMISTIC`:
//! `SELECT ... FOR UPDATE NOWAIT` against a locked row raises
//! `[tikv:3572]Statement aborted because lock(s) could not be acquired
//! immediately and NOWAIT is set.`, and the same statement without `NOWAIT`,
//! after `innodb_lock_wait_timeout`, raises `[tikv:1205]Lock wait timeout
//! exceeded; try restarting transaction`. Those are the errors' `Error()`
//! text; the client receives `terror.ToSQLError`'s message, which is
//! `GetMsg()` -- the same text without the `[class:code]` prefix.

use crate::driver_error::to_tidb_err;
use crate::driver_error::ConvertedDriverError;
use tidb_kv::driver::transaction_error::WriteConflictArgs;
use tidb_terror::ERR_RESULT_UNDETERMINED;

/// Go `errno.ErrLockWaitTimeout`.

#[cfg(test)]
const ERR_LOCK_WAIT_TIMEOUT: u16 = 1205;
/// Go `errno.ErrLockDeadlock`.
#[cfg(test)]
const ERR_LOCK_DEADLOCK: u16 = 1213;
/// Go `errno.ErrLockAcquireFailAndNoWaitSet`.
#[cfg(test)]
const ERR_LOCK_ACQUIRE_FAIL_AND_NO_WAIT_SET: u16 = 3572;
/// Go `errno.ErrWriteConflict`, the statement-scoped conflict a pessimistic
/// retry resolves.
pub const ERR_WRITE_CONFLICT: u16 = 9007;
/// Go `errno.ErrSharedLockLost`, a transaction-fatal shared-lock upgrade loss.
pub const ERR_SHARED_LOCK_LOST: u16 = 9015;
/// Go `errno.ErrRegionUnavailable`, a determinate routing failure that is not
/// one of `pkg/kv.IsTxnRetryableError`'s three retryable identities.
pub const ERR_REGION_UNAVAILABLE: u16 = 9005;

/// Go `mysql.DefaultMySQLState`, used by every code absent from `state.go`.
const DEFAULT_SQL_STATE: [u8; 5] = *b"HY000";

/// One client-visible SQL error: the wire triple, with nothing else attached.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LockSqlError {
    /// MySQL error number.
    pub code: u16,
    /// Five-byte SQLSTATE.
    pub state: [u8; 5],
    /// The message Go sends the client (`terror.ToSQLError`): a registered
    /// error's `GetMsg()`, without the `[class:code]` prefix its `Error()`
    /// adds, while unregistered passthrough errors keep their raw source
    /// text.
    pub message: String,
    /// A write conflict's `newWriteConflictError` arguments, kept so the
    /// session's commit can name the tables in them (Go
    /// `tryReplaceWriteConflictError`).
    pub write_conflict: Option<Box<WriteConflictArgs>>,
    /// The Go `*terror.Error` identity the failure is raised as (`[kv:9007]`,
    /// `[tikv:1205]`, ...), `None` for a plain error. The wire drops it;
    /// `err.Error()` -- `@@tidb_last_query_info`, logs -- prints it.
    pub identity: Option<tidb_terror::TerrorIdentity>,
}

/// A Go error raised as the statement's failure: its code, SQLSTATE, message
/// and identity, with no write-conflict arguments.
impl From<tidb_terror::MysqlError> for LockSqlError {
    fn from(error: tidb_terror::MysqlError) -> Self {
        Self {
            code: error.code,
            state: error.state,
            message: error.message,
            write_conflict: None,
            identity: error.identity,
        }
    }
}

impl LockSqlError {
    /// Keeps a write conflict's `newWriteConflictError` arguments beside it.
    #[must_use]
    pub fn with_write_conflict(mut self, args: Option<Box<WriteConflictArgs>>) -> Self {
        self.write_conflict = args;
        self
    }

    /// Whether this error carries Go's result-undetermined identity.
    #[must_use]
    pub fn is_result_undetermined(&self) -> bool {
        // Go `terror.ErrResultUndetermined.Equal(err)`.
        self.identity == Some(ERR_RESULT_UNDETERMINED.identity())
    }
}

/// Go `ExecStmt.retryCount` and `handlePessimisticLockError`'s retry gate.
/// Each statement owns its counter; each retry reads the current process
/// configuration, independently of the KV client's RPC backoff budget.
#[derive(Debug, Default)]
pub struct PessimisticStatementRetry {
    count: usize,
}

impl PessimisticStatementRetry {
    /// Charges one statement replay, or returns Go's unregistered limit error.
    pub fn retry(&mut self) -> Result<(), LockSqlError> {
        if self.count
            >= tidb_config::config_tree::config::get_global_config()
                .pessimistic_txn
                .max_retry_count
        {
            return Err(LockSqlError::from(tidb_terror::MysqlError::unknown(
                "pessimistic lock retry limit reached",
            )));
        }
        self.count += 1;
        Ok(())
    }

    /// How many retries were taken.
    pub fn count(&self) -> usize {
        self.count
    }
}

/// What the statement does with a lock error (`tikvTxn.LockKeys`' error,
/// `extractKeyErr` applied): Go `handlePessimisticLockError` and the
/// provider's `handleAfterPessimisticLockError` retry it for a write conflict
/// or a retryable deadlock; any other error fails it. Whether the
/// transaction also rolls back is the session's (`shouldRollbackTxnOnError`),
/// from the statement's final error.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LockErrorAction {
    /// Retry the statement under a newer `for_update_ts`.
    RetryStatement,
    /// Fail the statement.
    StatementError,
}

/// The deadlock along a lock error's chain (Go
/// `errors.Cause(err).(*tikverr.ErrDeadlock)`).
#[must_use]
pub fn lock_error_deadlock<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> Option<&'a tikv_client::DeadlockError> {
    tikv_client::error::chain(error).find_map(|e| e.downcast_ref::<tikv_client::DeadlockError>())
}

/// [`LockErrorAction`] of a lock error.
#[must_use]
pub fn lock_error_action(error: &(dyn std::error::Error + 'static)) -> LockErrorAction {
    let retryable_deadlock =
        lock_error_deadlock(error).is_some_and(|deadlock| deadlock.is_retryable);
    if retryable_deadlock || tidb_kv::ERR_WRITE_CONFLICT.equal(Some(error)) {
        LockErrorAction::RetryStatement
    } else {
        LockErrorAction::StatementError
    }
}

/// The client's error for a lock error: Go `handlePessimisticLockError`
/// turns client-go's deadlock into `exeerrors.ErrDeadlock`; any other is
/// the error itself through `ToSQLError`.
#[must_use]
pub fn lock_error_to_sql_error(error: &(dyn std::error::Error + 'static)) -> LockSqlError {
    if lock_error_deadlock(error).is_some() {
        return LockSqlError::from(tidb_terror::MysqlError::from_terror(
            &tidb_exeerrors::ERR_DEADLOCK.gen_with_stack_by_args(&[]),
        ));
    }
    go_error_to_sql_error(error)
}

/// Go `ToSQLError` of a storage error, after the session's
/// `handleAssertionFailure`: a terror (its cause, as `errors.Cause`) keeps
/// its code; a schema-lease failure is the checker's own error; an
/// assertion failure is `ErrAssertionFailed`; anything else is 1105 with
/// its own text.
#[must_use]
pub fn go_error_to_sql_error(error: &(dyn std::error::Error + 'static)) -> LockSqlError {
    if let Some(error) = tidb_terror::root_cause(error).downcast_ref::<tidb_terror::TerrorError>() {
        return LockSqlError::from(tidb_terror::MysqlError::from_terror(error));
    }
    if let Some(schema) = tikv_client::error::chain(error)
        .find_map(|e| e.downcast_ref::<tidb_kv::transaction::SchemaLeaseError>())
    {
        return LockSqlError::from(tidb_terror::MysqlError::from_terror(&schema.error));
    }
    if let Some(failed) = tikv_client::error::chain(error)
        .find_map(|e| e.downcast_ref::<tikv_client::error::AssertionFailedError>())
    {
        return assertion_failed_sql_error(&failed.assertion_failed);
    }
    LockSqlError::from(tidb_terror::MysqlError::unknown(error.to_string()))
}

/// Go `session.handleAssertionFailure`: `ErrAssertionFailed` with every wire
/// field, whatever the assertion's direction.
#[must_use]
pub fn assertion_failed_sql_error(
    failed: &tikv_client::proto::kvrpcpb::AssertionFailed,
) -> LockSqlError {
    let direction = tidb_proto::KvrpcAssertion::try_from(failed.assertion).map_or_else(
        |_| failed.assertion.to_string(),
        |value| value.as_str_name().to_owned(),
    );
    let error = tidb_kv::ERR_ASSERTION_FAILED.gen_with_stack_by_args(&[
        tidb_tablecodec::table_key::hex(&failed.key).into(),
        direction.into(),
        failed.start_ts.into(),
        failed.existing_start_ts.into(),
        failed.existing_commit_ts.into(),
    ]);
    LockSqlError::from(tidb_terror::MysqlError::from_terror(&error))
}

/// Go `newWriteConflictError(conflict)` as the client sees it, its
/// arguments kept for the session's `tryReplaceWriteConflictError`.
#[must_use]
pub fn write_conflict_sql_error(args: WriteConflictArgs) -> LockSqlError {
    write_conflict_error(&args.detail()).with_write_conflict(Some(Box::new(args)))
}

/// Go `newWriteConflictError`'s error (`ErrWriteConflict`, 9007): `detail` is
/// the conflict's `txnStartTS=..., key=...` description.
fn write_conflict_error(detail: &str) -> LockSqlError {
    LockSqlError::from(tidb_terror::MysqlError::from_terror(
        &tidb_kv::kv_errors::ERR_WRITE_CONFLICT
            .gen_with_stack(format!("Write conflict, {detail} [try again later]")),
    ))
}

/// The SQL error of a backoff that ran out: the class's sentinel (client-go
/// `longestSleepCfg.err`, what `bo.Backoff` returns), through `ToTiDBErr`;
/// one `ToTiDBErr` does not convert stands as it is.
#[must_use]
pub fn backoff_exhausted_to_sql_error(
    terminal: tikv_client::retry::RetryTerminal,
    detail: &str,
) -> LockSqlError {
    use tikv_client::retry::RetryTerminal;
    let sentinel = match terminal {
        RetryTerminal::Static(error) => tikv_client::Error::Static(error),
        RetryTerminal::PdServerTimeout => {
            tikv_client::Error::PdServerTimeout(tikv_client::error::new_pd_server_timeout(detail))
        }
    };
    match to_tidb_err(&sentinel) {
        ConvertedDriverError::Terror(converted) => {
            LockSqlError::from(tidb_terror::MysqlError::from_terror(&converted))
        }
        // Go returns the sentinel itself.
        ConvertedDriverError::Passthrough => {
            LockSqlError::from(tidb_terror::MysqlError::unknown(sentinel.to_string()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        assertion_failed_sql_error, backoff_exhausted_to_sql_error, go_error_to_sql_error,
        lock_error_action, lock_error_to_sql_error, write_conflict_sql_error, LockErrorAction,
        ERR_LOCK_ACQUIRE_FAIL_AND_NO_WAIT_SET, ERR_LOCK_DEADLOCK, ERR_LOCK_WAIT_TIMEOUT,
        ERR_REGION_UNAVAILABLE, ERR_SHARED_LOCK_LOST, ERR_WRITE_CONFLICT,
    };
    use tikv_client::proto::{deadlock::WaitForEntry, kvrpcpb};
    use tikv_client::DeadlockError;

    /// Go `handlePessimisticLockError`: each retry reads the live
    /// `PessimisticTxn.MaxRetryCount`; past it the statement fails with
    /// `pessimistic lock retry limit reached`, a limit lowered between
    /// retries applying at once.
    #[test]
    fn statement_retries_obey_the_live_max_retry_count() {
        use tidb_config::config_tree::config::update_global;
        for (limit, conflicts, lower_during_retry) in [
            (0usize, 1usize, false),
            (2, 3, false),
            (2, 2, false),
            (300, 257, false),
            (2, 2, true),
        ] {
            update_global(|config| config.pessimistic_txn.max_retry_count = limit);
            let mut retries = super::PessimisticStatementRetry::default();
            let mut result = Ok(());
            for attempt in 0..conflicts {
                if lower_during_retry && attempt == 1 {
                    update_global(|config| config.pessimistic_txn.max_retry_count = 0);
                }
                if let Err(error) = retries.retry() {
                    result = Err(error);
                    break;
                }
            }
            let exhausted = conflicts > limit || lower_during_retry;
            match result {
                Err(error) => {
                    assert!(exhausted, "limit {limit}, conflicts {conflicts}");
                    assert_eq!(error.message, "pessimistic lock retry limit reached");
                }
                Ok(()) => assert!(!exhausted, "limit {limit}, conflicts {conflicts}"),
            }
            let expected = if lower_during_retry {
                1
            } else {
                conflicts.min(limit)
            };
            assert_eq!(retries.count(), expected);
        }
    }

    /// The TiDB error Go `ToTiDBErr` makes of a client-go static sentinel.
    fn converted(error: tikv_client::error::StaticError) -> tidb_terror::TerrorError {
        let crate::driver_error::ConvertedDriverError::Terror(converted) =
            crate::driver_error::to_tidb_err(&tikv_client::Error::Static(error))
        else {
            panic!("{error:?} converts");
        };
        converted
    }

    /// Go `handlePessimisticLockError` / `handleAfterPessimisticLockError`:
    /// a write conflict and a retryable deadlock retry the statement; any
    /// other error fails it.
    #[test]
    fn lock_errors_take_gos_action() {
        use super::{lock_error_action, lock_error_to_sql_error, LockErrorAction};
        let action = |error: &(dyn std::error::Error + 'static)| lock_error_action(error);
        let deadlock = |is_retryable| {
            tikv_client::Error::Deadlock(DeadlockError {
                deadlock: kvrpcpb::Deadlock::default(),
                is_retryable,
            })
        };
        assert_eq!(action(&deadlock(true)), LockErrorAction::RetryStatement);
        assert_eq!(action(&deadlock(false)), LockErrorAction::StatementError);
        assert_eq!(
            lock_error_to_sql_error(&deadlock(false)).code,
            ERR_LOCK_DEADLOCK
        );
        let conflict = tidb_kv::ERR_WRITE_CONFLICT
            .gen_with_stack("Write conflict, x [try again later]".to_owned());
        assert_eq!(action(&conflict), LockErrorAction::RetryStatement);
        let duplicate =
            tidb_kv::ERR_KEY_EXISTS.gen_with_stack_by_args(&["1".into(), "t.PRIMARY".into()]);
        assert_eq!(action(&duplicate), LockErrorAction::StatementError);
        for statement_scoped in [
            tidb_kv::tikv_errors::ERR_LOCK_ACQUIRE_FAIL_AND_NO_WAIT_SET.clone(),
            tidb_kv::tikv_errors::ERR_LOCK_WAIT_TIMEOUT.clone(),
        ] {
            assert_eq!(
                action(&statement_scoped),
                LockErrorAction::StatementError,
                "{statement_scoped}"
            );
        }
        let crate::driver_error::ConvertedDriverError::Terror(killed) =
            crate::driver_error::to_tidb_err(&tikv_client::Error::QueryInterruptedWithSignal(
                tikv_client::error::QueryInterruptedWithSignalError { signal: 1 },
            ))
        else {
            panic!("a killer signal converts");
        };
        assert_eq!(action(&killed), LockErrorAction::StatementError);
        // Anything else fails the statement.
        let region = tidb_kv::tikv_errors::ERR_REGION_UNAVAILABLE.clone();
        assert_eq!(action(&region), LockErrorAction::StatementError);
    }

    /// Go `session.handleAssertionFailure`'s `ErrAssertionFailed`, the
    /// commit's and the lock path's alike, whatever the direction; on the
    /// lock path it fails the statement only.
    #[test]
    fn assertion_failure_keeps_its_sql_identity_in_every_direction() {
        for (assertion, direction) in [(0, "None"), (1, "Exist"), (2, "NotExist"), (99, "99")] {
            let failed = kvrpcpb::AssertionFailed {
                key: vec![0xab, 0xcd],
                assertion,
                start_ts: 42,
                existing_start_ts: 7,
                existing_commit_ts: 11,
                ..Default::default()
            };
            let expected = format!(
                "assertion failed: key: abcd, assertion: {direction}, \
                 start_ts: 42, existing start ts: 7, existing commit ts: 11"
            );
            let error = assertion_failed_sql_error(&failed);
            assert_eq!(error.code, 8141);
            assert_eq!(error.state, *b"HY000");
            assert_eq!(error.message, expected);
            let lock =
                tikv_client::Error::AssertionFailed(tikv_client::error::AssertionFailedError {
                    assertion_failed: failed,
                });
            assert_eq!(lock_error_to_sql_error(&lock).message, expected);
            assert_eq!(lock_error_action(&lock), LockErrorAction::StatementError);
        }
    }

    /// Go `extractKeyErr`'s `ErrSharedLockLost` keeps `tikv:9015`; an untyped
    /// failure is 1105 with its own text.
    #[test]
    fn transaction_ending_lock_errors_keep_their_identity() {
        let lost =
            tidb_kv::ERR_SHARED_LOCK_LOST.fast_gen_by_args(&[101_u64.into(), "6B6579".into()]);
        let error = lock_error_to_sql_error(&lost);
        assert_eq!(error.code, ERR_SHARED_LOCK_LOST);
        assert_eq!(error.state, *b"HY000");
        assert_eq!(
            error.message,
            "Shared lock was lost during lock upgrade; transaction cannot continue, txnStartTS=101, key=6B6579"
        );
        assert_eq!(lock_error_action(&lost), LockErrorAction::StatementError);

        let region = go_error_to_sql_error(&tikv_client::Error::StringError(
            "epoch not match".to_owned(),
        ));
        assert_eq!(region.code, 1105);
        assert_eq!(region.message, "epoch not match");
        let scheduling = backoff_exhausted_to_sql_error(
            tikv_client::retry::BO_REGION_SCHEDULING.terminal_error,
            "region scheduling exhausted",
        );
        assert_eq!(scheduling.code, ERR_REGION_UNAVAILABLE);
    }

    #[test]
    fn exhausted_backoff_uses_client_go_config_error_identity() {
        use tidb_errno::errcode;

        let cases = [
            (
                tikv_client::retry::BO_TIKV_RPC,
                Some(errcode::ErrTiKVServerTimeout),
                None,
            ),
            (
                tikv_client::retry::BO_REGION_MISS,
                Some(ERR_REGION_UNAVAILABLE),
                None,
            ),
            (
                tikv_client::retry::BO_REGION_SCHEDULING,
                Some(ERR_REGION_UNAVAILABLE),
                None,
            ),
            // Go `ToTiDBErr` of the class's sentinel; client-go never names
            // this class the longest sleep (its budget is excluded).
            (
                tikv_client::retry::BO_TIKV_SERVER_BUSY,
                Some(errcode::ErrTiKVServerBusy),
                None,
            ),
            (
                tikv_client::retry::BO_TIKV_DISK_FULL,
                None,
                Some("tikv disk full"),
            ),
            (
                tikv_client::retry::BO_REGION_RECOVERY_IN_PROGRESS,
                None,
                Some("region is being online unsafe recovered"),
            ),
            (
                tikv_client::retry::BO_STALE_CMD,
                Some(errcode::ErrTiKVStaleCommand),
                None,
            ),
            (
                tikv_client::retry::BO_MAX_TS_NOT_SYNCED,
                Some(errcode::ErrTiKVMaxTimestampNotSynced),
                None,
            ),
            (
                tikv_client::retry::BO_MAX_REGION_NOT_INITIALIZED,
                None,
                Some("region not Initialized"),
            ),
            (
                tikv_client::retry::BO_IS_WITNESS,
                None,
                Some("peer is witness"),
            ),
            (
                tikv_client::retry::BO_TXN_LOCK,
                Some(errcode::ErrResolveLockTimeout),
                None,
            ),
            (
                tikv_client::retry::BO_TXN_LOCK_FAST,
                Some(errcode::ErrResolveLockTimeout),
                None,
            ),
            (
                tikv_client::retry::BO_TXN_NOT_FOUND,
                Some(errcode::ErrResolveLockTimeout),
                None,
            ),
            (
                tikv_client::retry::BO_PD_RPC,
                Some(errcode::ErrPDServerTimeout),
                None,
            ),
        ];

        for (kind, expected_code, expected_passthrough) in cases {
            let detail = format!("{} backoffer exhausted", kind.name);
            let error = backoff_exhausted_to_sql_error(kind.terminal_error, &detail);
            match expected_code {
                Some(code) => assert_eq!(error.code, code, "{kind:?}: {}", error.message),
                None => {
                    assert_eq!(error.code, 1105, "{kind:?}: {}", error.message);
                    assert_eq!(
                        error.message,
                        expected_passthrough.expect("passthrough source text"),
                        "{kind:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn excluded_busy_cap_keeps_the_current_error_generic() {
        let busy = tikv_client::retry::BO_TIKV_SERVER_BUSY;
        let mut bo = tikv_client::tikv::Backoffer::new(Default::default(), 20_000);
        let exhausted = loop {
            match bo.prepare_backoff(busy, None, "server is busy") {
                Ok(wait) => bo.finish_backoff(wait, true).unwrap(),
                Err(exhausted) => break exhausted,
            }
        };
        // client-go `longestSleepCfg` skips classes with their own budget, so
        // the exhausted busy cap returns the current error, not a sentinel.
        assert!(matches!(
            exhausted,
            tikv_client::retry::RetryError::Exhausted { terminal: None, .. }
        ));

        // So the backoff's error stands: `ToTiDBErr` passes it through.
        let client: tikv_client::Error = exhausted.into();
        assert_eq!(
            crate::driver_error::to_tidb_err(&client),
            crate::driver_error::ConvertedDriverError::Passthrough
        );
    }

    #[test]
    fn nowait_reports_3572_exactly_as_tidb_does() {
        let error = lock_error_to_sql_error(&converted(
            tikv_client::error::StaticError::LockAcquireFailedNoWait,
        ));
        assert_eq!(error.code, ERR_LOCK_ACQUIRE_FAIL_AND_NO_WAIT_SET);
        assert_eq!(&error.state, b"HY000");
        assert_eq!(
            error.message,
            "Statement aborted because lock(s) could not be acquired immediately and \
             NOWAIT is set."
        );
    }

    #[test]
    fn a_timed_out_wait_reports_1205() {
        let error =
            lock_error_to_sql_error(&converted(tikv_client::error::StaticError::LockWaitTimeout));
        assert_eq!(error.code, ERR_LOCK_WAIT_TIMEOUT);
        assert_eq!(
            error.message,
            "Lock wait timeout exceeded; try restarting transaction"
        );
    }

    #[test]
    fn a_proven_deadlock_reports_1213_with_its_own_sqlstate() {
        let error = lock_error_to_sql_error(&tikv_client::Error::Deadlock(DeadlockError {
            deadlock: kvrpcpb::Deadlock {
                lock_ts: 7,
                lock_key: b"k".to_vec(),
                deadlock_key_hash: 1,
                deadlock_key: b"j".to_vec(),
                wait_chain: vec![WaitForEntry {
                    txn: 7,
                    wait_for_txn: 8,
                    ..Default::default()
                }],
            },
            is_retryable: false,
        }));
        assert_eq!(error.code, ERR_LOCK_DEADLOCK);
        assert_eq!(&error.state, b"40001");
        // `exeerrors.ErrDeadlock`'s `GetMsg()`: the client never sees the
        // `[executor:1213]` prefix of its `Error()`.
        assert_eq!(
            error.message,
            "Deadlock found when trying to get lock; try restarting transaction"
        );
    }

    /// A commit's write conflict keeps `newWriteConflictError`'s arguments
    /// for the session's table-name rewrite, and its message is `GetMsg()`.
    #[test]
    fn a_commit_write_conflict_carries_its_arguments_without_the_kv_prefix() {
        use tidb_kv::driver::transaction_error::{Redaction, WriteConflict};

        // Table 28, handle 20.
        let key = b"t\x80\x00\x00\x00\x00\x00\x00\x1c_r\x80\x00\x00\x00\x00\x00\x00\x14".to_vec();
        let args = tidb_store_driver_txn::txn_error::new_write_conflict_args(
            &WriteConflict {
                start_ts: 10,
                conflict_ts: 11,
                conflict_commit_ts: 12,
                key: key.clone(),
                primary: key,
                reason: "Optimistic".to_owned(),
            },
            Redaction::Disabled,
        );
        let error = write_conflict_sql_error(args.clone());
        assert_eq!(error.code, ERR_WRITE_CONFLICT);
        assert_eq!(error.message, args.message());
        assert_eq!(
            error.message,
            "Write conflict, txnStartTS=10, conflictStartTS=11, conflictCommitTS=12, \
             key={tableID=28, handle=20}, originalKey=74800000000000001c5f728000000000000014, \
             primary={tableID=28, handle=20}, originalPrimaryKey=74800000000000001c5f728000000000000014, \
             reason=Optimistic [try again later]"
        );
        assert_eq!(error.write_conflict.as_deref(), Some(&args));
    }
}
