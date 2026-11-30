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
//! `tidb-txnkv` reports why a locking statement failed in TiKV's own terms.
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

use tidb_terror::ERR_RESULT_UNDETERMINED;
use tidb_kv::cluster_storage::DuplicateKeyHint;
use tidb_txnkv::driver::transaction_error::WriteConflictArgs;
use tidb_txnkv::transaction::{OptimisticCommitOutcome, PessimisticLockFailure, TransactionCause};
use crate::driver_error::to_tidb_err;
use crate::driver_error::ConvertedDriverError;

/// Go `errno.ErrLockWaitTimeout`.

/// A commit outcome as the session-visible error it is, if it is one.
/// Returns the client error for a cluster state change that did not commit,
/// preserving the ambiguous outcome instead of reporting a false failure.
pub fn cluster_commit_error(
    outcome: &OptimisticCommitOutcome,
    _subject: &str,
) -> Option<crate::sql_query_error::SqlQueryError> {
    commit_outcome_to_sql_error(outcome)
        .err()
        .map(|error| crate::sql_query_error::lock_sql_error(&error))
}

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

/// Maps a lock failure to the error TiDB reports for it.
///
/// [`PessimisticLockFailure::Transaction`] is not statement-scoped: it ends
/// the transaction. Shared-lock loss keeps its registered 9015 identity;
/// other transaction causes retain their own diagnostic under generic 1105
/// rather than being disguised as a lock error the client could usefully
/// retry.
#[must_use]
pub fn lock_failure_to_sql_error(failure: &PessimisticLockFailure) -> LockSqlError {
    match failure {
        // Go `ExecStmt.handlePessimisticLockError`: client-go's deadlock
        // becomes `exeerrors.ErrDeadlock`.
        PessimisticLockFailure::Deadlock(_) => {
            LockSqlError::from(tidb_terror::MysqlError::from_terror(
                &tidb_exeerrors::ERR_DEADLOCK.gen_with_stack_by_args(&[]),
            ))
        }
        PessimisticLockFailure::LockAcquireFailAndNoWaitSet { .. } => {
            LockSqlError::from(tidb_terror::MysqlError::from_terror(
                &tidb_txnkv::tikv_errors::ERR_LOCK_ACQUIRE_FAIL_AND_NO_WAIT_SET
                    .gen_with_stack_by_args(&[]),
            ))
        }
        PessimisticLockFailure::LockWaitTimeout { .. } => {
            LockSqlError::from(tidb_terror::MysqlError::from_terror(
                &tidb_txnkv::tikv_errors::ERR_LOCK_WAIT_TIMEOUT.gen_with_stack_by_args(&[]),
            ))
        }
        // Go `ToTiDBErr` of the killer's signal, converted where it was raised.
        PessimisticLockFailure::Interrupted(error) => {
            LockSqlError::from(tidb_terror::MysqlError::from_terror(error))
        }
        // Go retries or aborts the statement; only a commit's conflict is
        // rewritten with table names, so the arguments stop here.
        PessimisticLockFailure::WriteConflict { detail } => write_conflict_error(detail),
        PessimisticLockFailure::Transaction(cause @ TransactionCause::BackoffExhausted { .. }) => {
            transaction_cause_to_sql_error(cause)
        }
        PessimisticLockFailure::Transaction(
            cause @ (TransactionCause::SharedLockLost { .. }
            | TransactionCause::AssertionFailed { .. }),
        ) => transaction_cause_to_sql_error(cause),
        PessimisticLockFailure::Transaction(cause) => {
            LockSqlError::from(tidb_terror::MysqlError::unknown(format!(
                "pessimistic transaction aborted: {cause}"
            )))
        }
    }
}

/// Maps a terminal commit outcome to what the client is told.
///
/// Only `Committed` may answer `COMMIT` with success. Every other outcome
/// means the writes are not durable, and the coordinator reports those as an
/// `Ok` value carrying the cause rather than as an `Err` -- so a caller that
/// only checks for `Err` tells the client its transaction committed when TiKV
/// rolled it back. SQL-facing commit consumers use this authority for that
/// reason; domain-specific retry loops must apply their own typed policy.
///
/// # Errors
///
/// Returns the client-visible error for any outcome other than `Committed`.
pub fn commit_outcome_to_sql_error(outcome: &OptimisticCommitOutcome) -> Result<(), LockSqlError> {
    commit_outcome_to_sql_error_with_hint(outcome, None)
}

/// Maps a commit outcome while preserving the duplicate-key text captured by
/// the INSERT executor before it deferred the primary assertion to prewrite.
/// TiKV returns only the encoded key at that boundary; Go still reports the
/// original `ErrDupEntry` (1062), so the session supplies the matching hint.
pub fn commit_outcome_to_sql_error_with_hint(
    outcome: &OptimisticCommitOutcome,
    duplicate_hint: Option<&DuplicateKeyHint>,
) -> Result<(), LockSqlError> {
    match outcome {
        OptimisticCommitOutcome::Committed(_) => Ok(()),
        OptimisticCommitOutcome::RolledBack(rolled_back) => {
            if duplicate_cause(&rolled_back.cause) {
                if let Some(hint) = duplicate_hint {
                    return Err(duplicate_key_sql_error(hint));
                }
            }
            Err(transaction_cause_to_sql_error(&rolled_back.cause))
        }
        OptimisticCommitOutcome::CleanupFailed(failed) => {
            if duplicate_cause(&failed.cause) {
                if let Some(hint) = duplicate_hint {
                    return Err(duplicate_key_sql_error(hint));
                }
            }
            Err(transaction_cause_to_sql_error(&failed.cause))
        }
        OptimisticCommitOutcome::Undetermined(_) => Err(LockSqlError::from(
            tidb_terror::MysqlError::from_terror(&ERR_RESULT_UNDETERMINED),
        )),
    }
}

/// Go `ErrKeyExists` rendered with the table's duplicate-entry hint.
pub fn duplicate_key_sql_error(hint: &DuplicateKeyHint) -> LockSqlError {
    LockSqlError::from(tidb_terror::MysqlError::from_terror(
        &tidb_kv::kv_errors::ERR_KEY_EXISTS
            .gen_with_stack_by_args(&[hint.value.as_str().into(), hint.key.as_str().into()]),
    ))
}

/// Go `newWriteConflictError`'s error (`ErrWriteConflict`, 9007): `detail` is
/// the conflict's `txnStartTS=..., key=...` description.
fn write_conflict_error(detail: &str) -> LockSqlError {
    LockSqlError::from(tidb_terror::MysqlError::from_terror(
        &tidb_kv::kv_errors::ERR_WRITE_CONFLICT
            .gen_with_stack(format!("Write conflict, {detail} [try again later]")),
    ))
}

/// Renders a transaction-ending cause as the error TiDB reports for it.
///
/// Write conflicts keep Go's retryable 9007 identity. Shared-lock loss keeps
/// the transaction-fatal `tikv:9015` identity. A terminal effective backoff
/// keeps the concrete client-go sentinel selected by its longest-sleep
/// category; only `BoRegionMiss`/`BoRegionScheduling` become 9005. The
/// excluded ServerBusy cap returns its current ordinary error, while
/// structural region failures have no such identity and keep their exact
/// diagnostic under 1105.
#[must_use]
pub fn transaction_cause_to_sql_error(cause: &TransactionCause) -> LockSqlError {
    match cause {
        TransactionCause::WriteConflict { detail, args } => {
            write_conflict_error(detail).with_write_conflict(args.clone())
        }
        TransactionCause::BackoffExhausted { terminal, detail } => {
            backoff_exhausted_to_sql_error(*terminal, detail)
        }
        TransactionCause::SharedLockLost { start_ts, key } => {
            shared_lock_lost_to_sql_error(*start_ts, key)
        }
        // The session's own error, rendered by the checker (Go
        // `ErrInfoSchemaChanged` 8028 / `ErrInfoSchemaExpired` 8027).
        TransactionCause::SchemaLease { error } => {
            LockSqlError::from(tidb_terror::MysqlError::from_terror(error))
        }
        TransactionCause::AssertionFailed {
            key,
            assertion,
            start_ts,
            existing_start_ts,
            existing_commit_ts,
            ..
        } => {
            // Go session.handleAssertionFailure keeps every wire field and
            // uses the registered KV error, regardless of the assertion's
            // direction or any retained duplicate-key hint.
            let direction = tidb_proto::KvrpcAssertion::try_from(*assertion).map_or_else(
                |_| assertion.to_string(),
                |value| value.as_str_name().to_owned(),
            );
            let prototype = &tidb_txnkv::ERR_ASSERTION_FAILED;
            let error = tidb_mysql::errors::SqlError::new_f(
                prototype.mysql_code().as_u16(),
                prototype.message_template(),
                prototype.redact_arg_positions(),
                &[
                    tidb_tablecodec::table_key::hex(key).into(),
                    direction.into(),
                    (*start_ts).into(),
                    (*existing_start_ts).into(),
                    (*existing_commit_ts).into(),
                ],
            );
            LockSqlError {
                code: error.code,
                state: error
                    .state
                    .as_bytes()
                    .try_into()
                    .expect("five-byte SQLSTATE"),
                message: error.message,
                write_conflict: None,
                identity: Some(txnkv_identity(prototype)),
            }
        }
        other => LockSqlError::from(tidb_terror::MysqlError::unknown(format!(
            "transaction failed: {other}"
        ))),
    }
}

/// The identity a registered `pkg/kv` / `ClassTiKV` error carries.
fn txnkv_identity(error: &tidb_txnkv::KvError) -> tidb_terror::TerrorIdentity {
    tidb_terror::TerrorIdentity::new(
        tidb_terror::TerrorClass::from_value(isize::from(error.class().as_u8())),
        tidb_terror::TerrorCode::new(error.mysql_code().as_u16() as isize),
    )
}

/// Only client-go ErrKeyExist consumes the table's duplicate-entry hint.
/// ErrAssertionFailed is an independent consistency error in either direction.
pub fn duplicate_cause(cause: &TransactionCause) -> bool {
    matches!(cause, TransactionCause::AlreadyExists { .. })
}

fn shared_lock_lost_to_sql_error(start_ts: u64, key: &str) -> LockSqlError {
    // Go `extractKeyErr`'s `ErrSharedLockLost`.
    let error = tidb_txnkv::gen_shared_lock_lost_err(start_ts, key);
    LockSqlError {
        code: error.mysql_code().as_u16(),
        state: DEFAULT_SQL_STATE,
        message: error.to_string(),
        write_conflict: None,
        identity: Some(txnkv_identity(&error)),
    }
}

/// Go `bo.Backoff` exhausted: the class's sentinel (client-go
/// `longestSleepCfg.err`), through `ToTiDBErr`; one `ToTiDBErr` does not
/// convert stands as it is.
fn backoff_exhausted_to_sql_error(terminal: tikv_client::retry::RetryTerminal, detail: &str) -> LockSqlError {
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
        ConvertedDriverError::Kv(error) => {
            LockSqlError::from(tidb_terror::MysqlError::unknown(error.to_string()))
        }
        // Go returns the sentinel itself.
        ConvertedDriverError::Passthrough => LockSqlError::from(tidb_terror::MysqlError::unknown(sentinel.to_string())),
    }
}

/// The write conflict a fair-locking `LockedWithConflict` result reports.
///
/// Go `pkg/store/driver/txn.generateWriteConflictForLockedWithConflict`: the
/// lock exists, but at a timestamp newer than the statement's, so the
/// statement's result was computed from a snapshot that has been overtaken.
/// Reporting it as `ErrWriteConflict` is what puts the statement on the same
/// retry path a plain conflict takes — the difference is that the lock is kept.
///
/// `conflict_key` is the key whose lock carries `conflict_commit_ts`; Go
/// renders it through `prettyWriteKey`, which decodes the table and index it
/// belongs to. This bounded owner has no such decoder here and prints the
/// encoded key instead, which names the same row.
#[must_use]
pub fn locked_with_conflict_error(
    start_ts: u64,
    conflict_commit_ts: u64,
    conflict_key: &[u8],
) -> LockSqlError {
    write_conflict_error(&format!(
        "txnStartTS={start_ts}, conflictStartTS=0, \
         conflictCommitTS={conflict_commit_ts}, key={conflict_key:?} primary=<unknown>, \
         reason=LockedWithConflict"
    ))
}

/// Whether the SQL layer may retry only the statement, under a newer
/// `for_update_ts`, instead of ending the transaction.
///
/// Go retries a pessimistic statement after a write conflict and after the
/// single-statement deadlock identified by client-go's `hashInKeys`. Other
/// deadlocks abort the statement because retrying would re-form the same cycle.
#[must_use]
pub const fn is_retryable_statement_failure(failure: &PessimisticLockFailure) -> bool {
    matches!(failure, PessimisticLockFailure::WriteConflict { .. })
        || matches!(failure, PessimisticLockFailure::Deadlock(detail) if detail.is_retryable)
}

#[cfg(test)]
mod tests {
    use super::{
        commit_outcome_to_sql_error, commit_outcome_to_sql_error_with_hint,
        transaction_cause_to_sql_error,
    };
    use super::{
        is_retryable_statement_failure, lock_failure_to_sql_error,
        ERR_LOCK_ACQUIRE_FAIL_AND_NO_WAIT_SET, ERR_LOCK_DEADLOCK, ERR_LOCK_WAIT_TIMEOUT,
        ERR_REGION_UNAVAILABLE, ERR_SHARED_LOCK_LOST, ERR_WRITE_CONFLICT,
    };
    use tidb_terror::ERR_RESULT_UNDETERMINED;
    use tidb_kv::cluster_storage::DuplicateKeyHint;
    use tikv_client::proto::{deadlock::WaitForEntry, kvrpcpb};
    use tikv_client::DeadlockError;
    use tidb_txnkv::transaction::{CommittedTransaction, OptimisticCommitOutcome, OptimisticTransactionReceipt, PessimisticLockFailure, RolledBackTransaction, TransactionCause, UndeterminedTransaction};

    fn receipt() -> OptimisticTransactionReceipt {
        OptimisticTransactionReceipt::new(1, 2, b"k".to_vec(), 1)
    }

    /// The regression this exists for: the coordinator reports a 2PC TiKV
    /// refused as an `Ok` value carrying the cause. A commit path that reads
    /// that as success tells the client its transaction committed while the
    /// rows were rolled back -- the silent-wrong COMMIT.
    #[test]
    fn a_rolled_back_outcome_is_a_failure_with_its_own_code() {
        let refused = OptimisticCommitOutcome::RolledBack(RolledBackTransaction {
            receipt: receipt(),
            cause: TransactionCause::WriteConflict {
                detail: "conflictStartTS=7".to_owned(),
                args: None,
            },
        });
        let error = commit_outcome_to_sql_error(&refused)
            .expect_err("a rolled-back commit can never answer OK");
        assert_eq!(error.code, ERR_WRITE_CONFLICT);
        assert!(error.message.contains("conflictStartTS=7"));
    }

    #[test]
    fn only_a_committed_outcome_answers_ok() {
        assert!(
            commit_outcome_to_sql_error(&OptimisticCommitOutcome::Committed(
                CommittedTransaction {
                    receipt: receipt(),
                    secondary_failures: Vec::new(),
                }
            ))
            .is_ok()
        );
        let undetermined = OptimisticCommitOutcome::Undetermined(UndeterminedTransaction {
            receipt: receipt(),
            cause: TransactionCause::Transport {
                detail: "connection reset".to_owned(),
            },
        });
        let error = commit_outcome_to_sql_error(&undetermined)
            .expect_err("an undetermined commit is not a durable one");
        assert_eq!(error.message, ERR_RESULT_UNDETERMINED.message());
        assert!(error.is_result_undetermined());
    }

    /// Go's lazy `AddRecord` carries the table/index text into the deferred
    /// prewrite assertion; the wire result must remain ErrDupEntry (1062), not
    /// the generic 1105 used for an untyped transaction failure.
    #[test]
    fn a_deferred_duplicate_outcome_keeps_go_err_dup_entry_identity() {
        let refused = OptimisticCommitOutcome::RolledBack(RolledBackTransaction {
            receipt: receipt(),
            cause: TransactionCause::AlreadyExists {
                key: b"encoded-primary".to_vec(),
                value: Vec::new(),
                detail: "key already exists".to_owned(),
            },
        });
        let hint = DuplicateKeyHint {
            value: "1".to_owned(),
            key: "hbx_dup.PRIMARY".to_owned(),
        };
        let error = commit_outcome_to_sql_error_with_hint(&refused, Some(&hint))
            .expect_err("deferred duplicate must be reported as a SQL error");
        assert_eq!(error.code, 1062);
        assert_eq!(error.state, *b"23000");
        assert_eq!(
            error.message,
            "Duplicate entry '1' for key 'hbx_dup.PRIMARY'"
        );
    }

    #[test]
    fn assertion_failure_is_not_a_deferred_duplicate() {
        use tidb_txnkv::transaction::CleanupFailedTransaction;

        let hint = DuplicateKeyHint {
            value: "1".to_owned(),
            key: "t.PRIMARY".to_owned(),
        };
        for (assertion, direction) in [(0, "None"), (1, "Exist"), (2, "NotExist"), (99, "99")] {
            let cause = TransactionCause::AssertionFailed {
                key: vec![0xab, 0xcd],
                assertion,
                start_ts: 42,
                existing_start_ts: 7,
                existing_commit_ts: 11,
                detail: "assertion failed".to_owned(),
            };
            let outcomes = [
                OptimisticCommitOutcome::RolledBack(RolledBackTransaction {
                    receipt: receipt(),
                    cause: cause.clone(),
                }),
                OptimisticCommitOutcome::CleanupFailed(CleanupFailedTransaction {
                    receipt: receipt(),
                    cause: cause.clone(),
                    cleanup_failures: Vec::new(),
                }),
            ];
            let expected = format!(
                "assertion failed: key: abcd, assertion: {direction}, \
                 start_ts: 42, existing start ts: 7, existing commit ts: 11"
            );
            for outcome in outcomes {
                for hint in [Some(&hint), None] {
                    let error = commit_outcome_to_sql_error_with_hint(&outcome, hint).unwrap_err();
                    assert_eq!(error.code, 8141);
                    assert_eq!(error.state, *b"HY000");
                    assert_eq!(error.message, expected);
                }
            }
            let error = lock_failure_to_sql_error(&PessimisticLockFailure::Transaction(cause));
            assert_eq!(error.code, 8141);
            assert_eq!(error.message, expected);
        }
    }

    #[test]
    fn assertion_failure_on_the_lock_path_keeps_its_sql_identity() {
        let failure = PessimisticLockFailure::Transaction(TransactionCause::AssertionFailed {
            key: b"key".to_vec(),
            assertion: tidb_proto::KvrpcAssertion::NotExist as i32,
            start_ts: 42,
            existing_start_ts: 7,
            existing_commit_ts: 11,
            detail: "assertion failed".to_owned(),
        });
        assert_eq!(lock_failure_to_sql_error(&failure).code, 8141);
        assert!(!is_retryable_statement_failure(&failure));
        assert!(!failure.is_statement_scoped());
    }

    #[test]
    fn transaction_causes_keep_only_source_typed_tidb_codes() {
        assert_eq!(
            transaction_cause_to_sql_error(&TransactionCause::WriteConflict {
                detail: "d".to_owned(),
                args: None,
            })
            .code,
            ERR_WRITE_CONFLICT
        );
        let region = transaction_cause_to_sql_error(&TransactionCause::Region {
            detail: "epoch not match".to_owned(),
        });
        assert_eq!(region.code, 1105);
        assert!(region.message.contains("epoch not match"));

        let lock_path = lock_failure_to_sql_error(&PessimisticLockFailure::Transaction(
            TransactionCause::BackoffExhausted {
                terminal: tikv_client::retry::BO_REGION_SCHEDULING.terminal_error,
                detail: "region scheduling exhausted".to_owned(),
            },
        ));
        assert_eq!(lock_path.code, ERR_REGION_UNAVAILABLE);
    }

    #[test]
    fn shared_lock_lost_keeps_tikv_9015_and_ends_the_transaction() {
        let cause = TransactionCause::SharedLockLost {
            start_ts: 101,
            key: "6B6579".to_owned(),
        };
        let error = transaction_cause_to_sql_error(&cause);
        assert_eq!(error.code, ERR_SHARED_LOCK_LOST);
        assert_eq!(error.state, *b"HY000");
        assert_eq!(
            error.message,
            "Shared lock was lost during lock upgrade; transaction cannot continue, txnStartTS=101, key=6B6579"
        );

        let lock_error = lock_failure_to_sql_error(&PessimisticLockFailure::Transaction(cause));
        assert_eq!(lock_error.code, ERR_SHARED_LOCK_LOST);
        assert_eq!(lock_error.message, error.message);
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
            (tikv_client::retry::BO_IS_WITNESS, None, Some("peer is witness")),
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
            let error = transaction_cause_to_sql_error(&TransactionCause::BackoffExhausted {
                terminal: kind.terminal_error,
                detail: detail.clone(),
            });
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
        let error =
            lock_failure_to_sql_error(&PessimisticLockFailure::LockAcquireFailAndNoWaitSet {
                key: b"k".to_vec(),
            });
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
        let error = lock_failure_to_sql_error(&PessimisticLockFailure::LockWaitTimeout {
            key: b"k".to_vec(),
        });
        assert_eq!(error.code, ERR_LOCK_WAIT_TIMEOUT);
        assert_eq!(
            error.message,
            "Lock wait timeout exceeded; try restarting transaction"
        );
    }

    #[test]
    fn a_proven_deadlock_reports_1213_with_its_own_sqlstate() {
        let error = lock_failure_to_sql_error(&PessimisticLockFailure::Deadlock(DeadlockError {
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
        use tidb_txnkv::driver::transaction_error::{Redaction, WriteConflict};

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
        let error = transaction_cause_to_sql_error(&TransactionCause::WriteConflict {
            detail: args.detail(),
            args: Some(Box::new(args.clone())),
        });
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

    #[test]
    fn write_conflicts_and_single_statement_deadlocks_are_retryable() {
        let conflict = PessimisticLockFailure::WriteConflict {
            detail: "txnStartTS=1".to_owned(),
        };
        assert_eq!(
            lock_failure_to_sql_error(&conflict).code,
            ERR_WRITE_CONFLICT
        );
        assert!(is_retryable_statement_failure(&conflict));
        assert!(!is_retryable_statement_failure(
            &PessimisticLockFailure::LockWaitTimeout { key: b"k".to_vec() }
        ));
        assert!(!is_retryable_statement_failure(
            &PessimisticLockFailure::Deadlock(DeadlockError {
                deadlock: kvrpcpb::Deadlock {
                    lock_ts: 1,
                    ..Default::default()
                },
                is_retryable: false,
            })
        ));
        assert!(is_retryable_statement_failure(
            &PessimisticLockFailure::Deadlock(DeadlockError {
                deadlock: kvrpcpb::Deadlock {
                    lock_ts: 1,
                    ..Default::default()
                },
                is_retryable: true,
            })
        ));
    }
}
