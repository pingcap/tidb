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

//! Go `pkg/store/driver/error`'s `ToTiDBErr`: client-go's errors (the
//! vendored client's, found along the error's chain as Go's `errors.Is` /
//! `errors.As` find them) as TiDB reports them.

use tidb_errno as tidb;
use tidb_kv::{
    ERR_CANNOT_SET_NIL_VALUE, ERR_ENTRY_TOO_LARGE, ERR_INVALID_TXN, ERR_KEY_TOO_LARGE,
    ERR_NOT_EXIST, ERR_TXN_TOO_LARGE, ERR_WRITE_CONFLICT_IN_TIDB,
};
use tidb_mysql::errors::{ErrMessage, FormatArg};
use tidb_terror::{TerrorClass, TerrorCode, TerrorError, ERR_RESULT_UNDETERMINED};
use tikv_client::error::{self as tikverr, StaticError};

fn catalog_error(
    class: TerrorClass,
    code: u16,
    message: ErrMessage,
    arguments: &[FormatArg],
) -> ConvertedDriverError {
    let prototype = TerrorError::registered_standard(
        class,
        TerrorCode::new(
            isize::try_from(code).expect("MySQL error code must fit the source int domain"),
        ),
        message,
    );
    let error = if arguments.is_empty() {
        prototype
    } else {
        prototype.fast_gen(message.raw, arguments)
    };
    ConvertedDriverError::Terror(error)
}

/// TiDB's error for a client error, or the client error as it is.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConvertedDriverError {
    /// TiDB's error (a `pkg/kv` or `pkg/store/driver/error` terror).
    Terror(TerrorError),
    /// Go's final `return errors.Trace(err)`: no TiDB error stands for it, so
    /// the caller's error is the result.
    Passthrough,
}

/// Go `errors.As(err, &target)` over the client's errors.
fn find<'a, T: std::error::Error + 'static>(
    err: &'a (dyn std::error::Error + 'static),
) -> Option<&'a T> {
    tikverr::chain(err).find_map(|error| error.downcast_ref::<T>())
}

/// Go `errors.Is(err, sentinel)` for client-go's sentinel errors.
fn is(err: &(dyn std::error::Error + 'static), sentinel: StaticError) -> bool {
    tikverr::chain(err).any(|error| {
        error.downcast_ref::<StaticError>() == Some(&sentinel)
            || matches!(error.downcast_ref::<tikv_client::Error>(), Some(tikv_client::Error::Static(found)) if *found == sentinel)
    })
}

/// Go `errors.Is(err, tikverr.ErrQueryInterruptedWithSignal{Signal: signal})`.
fn is_interrupted(err: &(dyn std::error::Error + 'static), signal: u32) -> bool {
    find::<tikverr::QueryInterruptedWithSignalError>(err)
        .is_some_and(|error| error.signal == signal)
}

/// client-go's `TxnStartTSTime` / `TxnSafePointTime` as `%v` prints them:
/// a `time.Local` value rendered in the process's zone.
fn go_time_string(time: std::time::SystemTime) -> String {
    let millis = time
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        });
    tidb_go_time_layout::go_unix_milli_string(millis)
}

/// Go `ToTiDBErr`.
#[must_use]
pub fn to_tidb_err(err: &(dyn std::error::Error + 'static)) -> ConvertedDriverError {
    if tikverr::is_not_found(err) {
        return ConvertedDriverError::Terror(ERR_NOT_EXIST.clone());
    }
    if let Some(latch) = find::<tikverr::WriteConflictInLatchError>(err) {
        return ConvertedDriverError::Terror(
            ERR_WRITE_CONFLICT_IN_TIDB.fast_gen_by_args(&[latch.start_timestamp.into()]),
        );
    }
    if let Some(too_large) = find::<tikverr::TransactionTooLargeError>(err) {
        return ConvertedDriverError::Terror(
            ERR_TXN_TOO_LARGE.gen_with_stack_by_args(&[(too_large.size as i64).into()]),
        );
    }
    if is(err, StaticError::CannotSetNilValue) {
        return ConvertedDriverError::Terror(ERR_CANNOT_SET_NIL_VALUE.clone());
    }
    if let Some(too_large) = find::<tikverr::EntryTooLargeError>(err) {
        return ConvertedDriverError::Terror(
            ERR_ENTRY_TOO_LARGE
                .gen_with_stack_by_args(&[too_large.limit.into(), too_large.size.into()]),
        );
    }
    if let Some(too_large) = find::<tikverr::KeyTooLargeError>(err) {
        return ConvertedDriverError::Terror(
            ERR_KEY_TOO_LARGE.gen_with_stack_by_args(&[(too_large.key_size as i64).into()]),
        );
    }
    if is(err, StaticError::InvalidTransaction) {
        return ConvertedDriverError::Terror(ERR_INVALID_TXN.clone());
    }
    if is(err, StaticError::TiKvServerTimeout) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrTiKVServerTimeout,
            tidb::errname::ErrTiKVServerTimeout,
            &[],
        );
    }
    if let Some(timeout) = find::<tikverr::PdServerTimeoutError>(err) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrPDServerTimeout,
            tidb::errname::ErrPDServerTimeout,
            &[timeout.to_string().as_str().into()],
        );
    }
    if is(err, StaticError::TiFlashServerTimeout) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrTiFlashServerTimeout,
            tidb::errname::ErrTiFlashServerTimeout,
            &[],
        );
    }
    // `sqlkiller`'s signals: QueryInterrupted 1, MaxExecTimeExceeded 2,
    // QueryMemoryExceeded 3, ServerMemoryExceeded 4, RunawayQueryExceeded 5.
    if is_interrupted(err, 1) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrQueryInterrupted,
            tidb::errname::ErrQueryInterrupted,
            &[],
        );
    }
    if is_interrupted(err, 2) {
        return catalog_error(
            TerrorClass::Executor,
            tidb::errcode::ErrMaxExecTimeExceeded,
            tidb::errname::ErrMaxExecTimeExceeded,
            &[],
        );
    }
    if is_interrupted(err, 3) {
        // connection id is unknown in client, which should be logged or filled by upper layers
        return catalog_error(
            TerrorClass::Executor,
            tidb::errcode::ErrMemoryExceedForQuery,
            tidb::errname::ErrMemoryExceedForQuery,
            &[(-1_i64).into()],
        );
    }
    if is_interrupted(err, 4) {
        // connection id is unknown in client, which should be logged or filled by upper layers
        return catalog_error(
            TerrorClass::Executor,
            tidb::errcode::ErrMemoryExceedForInstance,
            tidb::errname::ErrMemoryExceedForInstance,
            &[(-1_i64).into()],
        );
    }
    if is_interrupted(err, 5) {
        return catalog_error(
            TerrorClass::Executor,
            tidb::errcode::ErrResourceGroupQueryRunawayInterrupted,
            tidb::errname::ErrResourceGroupQueryRunawayInterrupted,
            &["exceed tidb side".into()],
        );
    }
    if is(err, StaticError::TiKvServerBusy) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrTiKVServerBusy,
            tidb::errname::ErrTiKVServerBusy,
            &[],
        );
    }
    if is(err, StaticError::TiFlashServerBusy) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrTiFlashServerBusy,
            tidb::errname::ErrTiFlashServerBusy,
            &[],
        );
    }
    if let Some(aborted) = find::<tikverr::TransactionAbortedByGcError>(err) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrTxnAbortedByGC,
            tidb::errname::ErrTxnAbortedByGC,
            &[
                aborted.transaction_start_timestamp.into(),
                go_time_string(aborted.transaction_start_time)
                    .as_str()
                    .into(),
                aborted.transaction_safe_point.into(),
                go_time_string(aborted.transaction_safe_point_time)
                    .as_str()
                    .into(),
            ],
        );
    }
    #[allow(deprecated)]
    if let Some(too_early) = find::<tikverr::GcTooEarlyError>(err) {
        // The old error type doesn't contain the exact value of txn start ts
        // and the (GC or txn) safe point; pass "<unknown>" for the values.
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrTxnAbortedByGC,
            tidb::errname::ErrTxnAbortedByGC,
            &[
                "<unknown>".into(),
                go_time_string(too_early.transaction_start).as_str().into(),
                "<unknown>".into(),
                go_time_string(too_early.gc_safe_point).as_str().into(),
            ],
        );
    }
    if is(err, StaticError::TiKvStaleCommand) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrTiKVStaleCommand,
            tidb::errname::ErrTiKVStaleCommand,
            &[],
        );
    }
    if is(err, StaticError::TiKvMaxTimestampNotSynced) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrTiKVMaxTimestampNotSynced,
            tidb::errname::ErrTiKVMaxTimestampNotSynced,
            &[],
        );
    }
    if is(err, StaticError::LockAcquireFailedNoWait) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrLockAcquireFailAndNoWaitSet,
            tidb::errname::ErrLockAcquireFailAndNoWaitSet,
            &[],
        );
    }
    if is(err, StaticError::ResolveLockTimeout) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrResolveLockTimeout,
            tidb::errname::ErrResolveLockTimeout,
            &[],
        );
    }
    if is(err, StaticError::LockWaitTimeout) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrLockWaitTimeout,
            tidb::errname::ErrLockWaitTimeout,
            &[],
        );
    }
    if is(err, StaticError::RegionUnavailable) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrRegionUnavailable,
            tidb::errname::ErrRegionUnavailable,
            &[],
        );
    }
    if let Some(limit) = find::<tikverr::TokenLimitError>(err) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrTiKVStoreLimit,
            tidb::errname::ErrTiKVStoreLimit,
            &[limit.store_id.into()],
        );
    }
    if is(err, StaticError::Unknown) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrUnknown,
            tidb::errname::ErrUnknown,
            &[],
        );
    }
    if tikverr::is_error_undetermined(err) {
        return ConvertedDriverError::Terror(ERR_RESULT_UNDETERMINED.clone());
    }
    if let Some(missing) = find::<tikv_client::pd_errs::ClientGetResourceGroupError>(err) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrResourceGroupNotExists,
            tidb::errname::ErrResourceGroupNotExists,
            &[missing.resource_group_name.as_str().into()],
        );
    }
    if is_pd_error(
        err,
        tikv_client::pd_errs::ERR_CLIENT_RESOURCE_GROUP_CONFIG_UNAVAILABLE,
    ) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrResourceGroupConfigUnavailable,
            tidb::errname::ErrResourceGroupConfigUnavailable,
            &[],
        );
    }
    if is_pd_error(
        err,
        tikv_client::pd_errs::ERR_CLIENT_RESOURCE_GROUP_THROTTLED,
    ) {
        return catalog_error(
            TerrorClass::TiKv,
            tidb::errcode::ErrResourceGroupThrottled,
            tidb::errname::ErrResourceGroupThrottled,
            &[],
        );
    }
    ConvertedDriverError::Passthrough
}

/// Go `err = derr.ToTiDBErr(err)`: the TiDB error, or `err` itself.
#[must_use]
pub fn into_tidb_err(err: tidb_kv::Error) -> tidb_kv::Error {
    match to_tidb_err(&*err) {
        ConvertedDriverError::Terror(converted) => Box::new(converted),
        ConvertedDriverError::Passthrough => err,
    }
}

/// Go `errors.Is(err, pderr.X)`: a PD error of `definition` along the chain.
fn is_pd_error(
    err: &(dyn std::error::Error + 'static),
    definition: tikv_client::pd_errs::Definition,
) -> bool {
    find::<tikv_client::pd_errs::PdError>(err).is_some_and(|error| error.definition() == definition)
}
