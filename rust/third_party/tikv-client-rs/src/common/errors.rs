// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

use std::result;

use thiserror::Error;

use crate::proto::kvrpcpb;
use crate::region::RegionVerId;
use crate::BoundRange;

/// Protobuf-generated region-level error returned by TiKV.
///
/// This type is generated from TiKV's protobuf definitions and may change in a
/// future release even if the wire format is compatible.
#[doc(inline)]
pub use crate::proto::errorpb::Error as ProtoRegionError;

/// Protobuf-generated per-key error returned by TiKV.
///
/// This type is generated from TiKV's protobuf definitions and may change in a
/// future release even if the wire format is compatible.
#[doc(inline)]
pub use crate::proto::kvrpcpb::KeyError as ProtoKeyError;

/// An error originating from the TiKV client or dependencies.
#[derive(Debug, Error)]
#[allow(clippy::large_enum_variant)]
pub enum Error {
    /// The operation's cancellation scope was canceled, like Go's context.Canceled.
    /// The variant, rather than its display text, identifies cancellation.
    #[error("context canceled")]
    ContextCanceled,
    /// The operation's scope passed its deadline, like Go's
    /// context.DeadlineExceeded.
    #[error("context deadline exceeded")]
    ContextDeadlineExceeded,
    /// A source-compatible singleton error category.
    #[error(transparent)]
    Static(#[from] crate::error::StaticError),
    /// PD did not advance beyond a transaction's commit-wait timestamp.
    #[error("{message}: {source}")]
    CommitTimestampLag {
        message: String,
        #[source]
        source: crate::error::StaticError,
    },
    /// The requested transaction timestamp is older than PD's transaction safe point.
    #[error(transparent)]
    TransactionAbortedByGc(#[from] crate::error::TransactionAbortedByGcError),
    /// PD state was not refreshed within the source safety window.
    #[error(transparent)]
    PdServerTimeout(#[from] crate::error::PdServerTimeoutError),
    /// A timestamp oracle rejected a read before the request was dispatched.
    ///
    /// The boxed concrete error remains downcastable so callers can
    /// distinguish future-timestamp and latest-stale-read failures like
    /// client-go does.
    #[error(transparent)]
    Oracle(#[from] crate::oracle::OracleError),
    /// Region discovery exhausted its PD backoff budget or was cancelled.
    #[error("PD region lookup backoff failed: {0:?}")]
    RegionLookupRetry(#[source] Box<crate::retry::RetryError>),
    /// Feature is not implemented.
    #[error("Unimplemented feature")]
    Unimplemented,
    /// Duplicate key insertion happens.
    #[error("Duplicate key insertion")]
    DuplicateKeyInsertion,
    /// Failed to resolve a lock
    #[error("Failed to resolve lock")]
    ResolveLockError(Vec<kvrpcpb::LockInfo>),
    /// Will raise this error when using a pessimistic txn only operation on an optimistic txn
    #[error("Invalid operation for this type of transaction")]
    InvalidTransactionType,
    /// It's not allowed to perform operations in a transaction after it has been committed or rolled back.
    #[error("Cannot read or write data after any attempt to commit or roll back the transaction")]
    OperationAfterCommitError,
    /// An optimistic transaction became stale while waiting for local latches.
    #[error(transparent)]
    WriteConflictInLatch(#[from] crate::error::WriteConflictInLatchError),
    /// TiKV or the transaction client detected a transactional write conflict.
    #[error(transparent)]
    WriteConflict(#[from] crate::error::WriteConflictError),
    /// TiKV rejected a shared-lock upgrade because another upgrade conflicts.
    #[error(transparent)]
    LockUpgradeConflict(#[from] crate::error::LockUpgradeConflictError),
    /// TiKV confirmed that this transaction lost a shared lock.
    #[error(transparent)]
    SharedLockLost(#[from] crate::error::SharedLockLostError),
    /// TiKV rejected an insert because the key already exists.
    #[error(transparent)]
    KeyExists(#[from] crate::error::KeyExistsError),
    /// TiKV requested that the caller retry the transaction.
    #[error(transparent)]
    RetryableKey(#[from] crate::error::RetryableError),
    /// A mutation assertion was contradicted by an acquired pessimistic lock
    /// or by TiKV during prewrite.
    #[error(transparent)]
    AssertionFailed(#[from] crate::error::AssertionFailedError),
    /// A query kill signal or pessimistic-lock execution deadline interrupted
    /// the operation.
    #[error(transparent)]
    QueryInterruptedWithSignal(#[from] crate::error::QueryInterruptedWithSignalError),
    /// ForceLock asked the client to retry the same pessimistic-lock mutation.
    /// This is consumed internally by the transaction request loop.
    #[doc(hidden)]
    #[error("retry force pessimistic lock")]
    PessimisticLockRetry,
    /// `LockOnlyIfExists` requires return-value information from TiKV.
    #[error(transparent)]
    LockOnlyIfExistsNoReturnValue(#[from] crate::error::LockOnlyIfExistsNoReturnValueError),
    /// A multi-key `LockOnlyIfExists` request cannot select a possibly absent
    /// key as its transaction primary.
    #[error(transparent)]
    LockOnlyIfExistsNoPrimaryKey(#[from] crate::error::LockOnlyIfExistsNoPrimaryKeyError),
    /// TiKV detected a pessimistic-lock deadlock.
    #[error(transparent)]
    Deadlock(#[from] crate::error::DeadlockError),
    /// We tried to use 1pc for a transaction, but it didn't work. Probably should have used 2pc.
    #[error("1PC transaction could not be committed.")]
    OnePcFailure,
    /// An operation requires a primary key, but the transaction was empty.
    #[error("transaction has no primary key")]
    NoPrimaryKey,
    /// For raw client, operation is not supported in atomic/non-atomic mode.
    #[error("using CompareAndSwap without enable atomic mode")]
    UnsupportedMode,
    /// A logical TiKV store has reached the configured in-flight request limit.
    #[error(transparent)]
    TokenLimit(#[from] crate::error::TokenLimitError),
    /// Shared PD error identity and its original cause.
    #[error("{0}")]
    Pd(#[from] crate::pd::errs::PdError),
    /// A failed PD resource-group lookup with its independent diagnostic cause.
    #[error("{0}")]
    PdResourceGroup(#[from] crate::pd::errs::ClientGetResourceGroupError),
    #[error("There is no current_regions in the EpochNotMatch error")]
    NoCurrentRegions,
    #[error("The specified entry is not found in the region cache")]
    EntryNotFoundInRegionCache,
    /// Wraps a `std::io::Error`.
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    /// Wraps a `std::io::Error`.
    #[error("tokio channel error: {0}")]
    Channel(#[from] tokio::sync::oneshot::error::RecvError),
    /// Wraps a `grpcio::Error`.
    #[error("gRPC error: {0}")]
    Grpc(#[from] tonic::transport::Error),
    /// Wraps a `reqwest::Error`.
    /// Wraps a `grpcio::Error`.
    #[error("{}", crate::pd::grpc_error_text(.0))]
    GrpcAPI(#[from] tonic::Status),
    /// A transport failure annotated with the TiKV connection-pool identity
    /// that produced it. This is the native counterpart of client-go's
    /// `internal/client.ErrConn` and lets retry paths retire only the stale
    /// pool generation.
    #[error("[{address}]({version}) {source}")]
    Connection {
        #[source]
        source: Box<Error>,
        address: String,
        version: u64,
    },
    /// Wraps a `grpcio::Error`.
    #[error("url error: {0}")]
    Url(#[from] tonic::codegen::http::uri::InvalidUri),
    /// Represents that a futures oneshot channel was cancelled.
    #[error("A futures oneshot channel was canceled. {0}")]
    Canceled(#[from] futures::channel::oneshot::Canceled),
    /// Errors caused by changes of region information
    #[error("Region error: {0:?}")]
    RegionError(Box<ProtoRegionError>),
    /// Whether the transaction is committed or not is undetermined
    #[error("Whether the transaction is committed or not is undetermined")]
    UndeterminedError(Box<Error>),
    /// Wraps a per-key error returned by TiKV, shown as client-go's
    /// `ExtractKeyErr` returns it.
    #[error("{}", crate::error::key_error_message(.0))]
    KeyError(Box<ProtoKeyError>),
    /// The commit timestamp is below the lock's minimum commit timestamp. The
    /// key is as TiKV sent it; the text shows it as client-go's log does.
    #[error("{}", crate::logutil::hex(&**.0))]
    CommitTsExpired(Box<crate::proto::kvrpcpb::CommitTsExpired>),
    /// A malformed memcomparable region key returned by PD or TiKV.
    ///
    /// This preserves client-go's `internal/apicodec.decodeError`
    /// classification while displaying the underlying codec failure unchanged.
    #[error(transparent)]
    ApiCodecDecode(Box<Error>),
    /// Multiple errors generated from the ExtractError plan.
    #[error("Multiple errors: {0:?}")]
    ExtractedErrors(Vec<Error>),
    /// Multiple key errors
    #[error("Multiple key errors: {0:?}")]
    MultipleKeyErrors(Vec<Error>),
    /// Invalid ColumnFamily
    #[error("Unsupported column family {}", _0)]
    ColumnFamilyError(String),
    /// Can't join tokio tasks
    #[error("Failed to join tokio tasks")]
    JoinError(#[from] tokio::task::JoinError),
    /// No region is found for the given key.
    #[error("Region is not found for key: {:?}", key)]
    RegionForKeyNotFound { key: Vec<u8> },
    #[error("Region is not found for range: {:?}", range)]
    RegionForRangeNotFound { range: BoundRange },
    /// No region is found for the given id. note: distinguish it with the RegionNotFound error in errorpb.
    #[error("Region {} is not found in the response", region_id)]
    RegionNotFoundInResponse { region_id: u64 },
    /// No leader is found for the given id.
    #[error("Leader of region {} is not found", region.id)]
    LeaderNotFound { region: RegionVerId },
    /// Scan limit exceeds the maximum
    #[error("limit should be less than MaxRawKVScanLimit")]
    MaxScanLimitExceeded { limit: u32, max_limit: u32 },
    #[error("Invalid Semver string: {0:?}")]
    InvalidSemver(#[from] semver::Error),
    /// A string error returned by TiKV server
    #[error("Kv error. {}", message)]
    KvError { message: String },
    #[error("{}", message)]
    InternalError { message: String },
    #[error("{0}")]
    StringError(String),
    /// The error a caller-supplied hook returned, unchanged: client-go
    /// passes a hook's `error` through as is (e.g. `checkSchemaValid`
    /// returns `SchemaLeaseChecker.CheckBySchemaVer`'s error), so the caller
    /// recognizes its own error type in the commit's error. It is the
    /// hook error's `source()`, as `errors.Cause` unwraps `WithStack`.
    #[error("{0}")]
    External(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("PessimisticLock error: {:?}", inner)]
    PessimisticLockError {
        inner: Box<Error>,
        success_keys: Vec<Vec<u8>>,
    },
    #[error("Keyspace not found: {0}")]
    KeyspaceNotFound(String),
    #[error("Transaction not found error: {:?}", _0)]
    TxnNotFound(kvrpcpb::TxnNotFound),
    /// Attempted to create or use the sync client (including calling its methods) from within a Tokio async runtime context
    #[error(
        "Nested Tokio runtime detected: cannot use SyncTransactionClient from within an async context. \
Use the async TransactionClient instead, or create and use SyncTransactionClient outside of any Tokio runtime.{0}"
    )]
    NestedRuntimeError(String),
}

impl Error {
    /// client-go `errors.Cause` over `internal/client.ErrConn`: the error a
    /// connection annotation wraps, for callers that classify by kind.
    pub fn cause(&self) -> &Error {
        match self {
            Error::Connection { source, .. } => source.cause(),
            error => error,
        }
    }

    /// Returns the target and generation carried by a transport error.
    pub(crate) fn connection_info(&self) -> Option<(&str, u64)> {
        match self {
            Error::Connection {
                address, version, ..
            } => Some((address, *version)),
            _ => None,
        }
    }
}

// Preserve client-go's terminal error identity across the native retry boundary.
// TiDB dispatches SQL error codes by type, never by the displayed message.
impl From<gostd::context::CtxError> for Error {
    fn from(error: gostd::context::CtxError) -> Self {
        match error {
            gostd::context::CtxError::Canceled => Self::ContextCanceled,
            gostd::context::CtxError::DeadlineExceeded => Self::ContextDeadlineExceeded,
        }
    }
}

impl From<crate::retry::RetryError> for Error {
    #[cold]
    fn from(error: crate::retry::RetryError) -> Self {
        use crate::retry::{RetryError, RetryTerminal};
        match error {
            RetryError::Exhausted {
                terminal: Some(RetryTerminal::Static(error)),
                ..
            } => Error::Static(error),
            RetryError::Exhausted {
                terminal: Some(RetryTerminal::PdServerTimeout),
                ..
            } => Error::PdServerTimeout(crate::error::new_pd_server_timeout("")),
            RetryError::Interrupted(error) => Error::QueryInterruptedWithSignal(error),
            RetryError::KillHandler(error) => error,
            other => Error::StringError(other.to_string()),
        }
    }
}

impl From<ProtoRegionError> for Error {
    #[cold]
    fn from(e: ProtoRegionError) -> Error {
        Error::RegionError(Box::new(e))
    }
}

impl From<ProtoKeyError> for Error {
    #[cold]
    fn from(mut error: ProtoKeyError) -> Error {
        // client-go's callers take `GetAlreadyExist` before `ExtractKeyErr`
        // redacts: `extractKeyExistsErr` looks the key up in the transaction.
        if let Some(already_exist) = error.already_exist.take() {
            return crate::error::KeyExistsError {
                already_exist,
                value: Vec::new(),
            }
            .into();
        }
        // So do the pessimistic lock's `keyErr.Deadlock`, whose keys the
        // deadlock history shows, and the commit's `GetCommitTsExpired`,
        // whose key is compared with the primary key.
        if let Some(deadlock) = error.deadlock.take() {
            return crate::error::DeadlockError { deadlock, is_retryable: false }.into();
        }
        if let Some(expired) = error.commit_ts_expired.take() {
            return Error::CommitTsExpired(Box::new(expired));
        }
        crate::redact::redact_key_error_if_necessary(&mut error);
        if let Some(shared_lock_lost) = error.shared_lock_lost.take() {
            return crate::error::SharedLockLostError { shared_lock_lost }.into();
        }
        if let Some(conflict) = error.conflict.take() {
            return crate::error::new_write_conflict(conflict).into();
        }
        if let Some(conflict) = error.lock_upgrade_conflict.take() {
            return crate::error::LockUpgradeConflictError { conflict }.into();
        }
        if !error.retryable.is_empty() {
            return crate::error::RetryableError {
                message: error.retryable,
            }
            .into();
        }
        if let Some(assertion_failed) = error.assertion_failed.take() {
            return crate::error::AssertionFailedError { assertion_failed }.into();
        }
        if let Some(not_found) = error.txn_not_found.take() {
            return Error::TxnNotFound(not_found);
        }
        // client-go `ExtractKeyErr` logs these two before returning them.
        if !error.abort.is_empty() {
            log::warn!(error:% = format_args!("tikv aborts txn: {}", error.abort); "2PC failed");
        } else if let Some(too_large) = &error.commit_ts_too_large {
            log::warn!(
                error:% = format_args!("commit TS {} is too large", too_large.commit_ts);
                "2PC failed"
            );
        }
        Error::KeyError(Box::new(error))
    }
}

/// A result holding an [`Error`](enum@Error).
pub type Result<T> = result::Result<T, Error>;

#[doc(hidden)]
#[macro_export]
macro_rules! internal_err {
    ($e:expr) => ({
        $crate::Error::InternalError {
            message: ::std::string::ToString::to_string(&$e)
        }
    });
    ($f:tt, $($arg:expr),+) => ({
        internal_err!(format!($f, $($arg),+))
    });
}

#[cfg(test)]
mod cause_tests {
    use super::Error;

    /// client-go `errors.Cause` sees through `ErrConn` to the transport error.
    #[test]
    fn cause_unwraps_connection_annotations() {
        let error = Error::Connection {
            source: Box::new(Error::Connection {
                source: Box::new(Error::GrpcAPI(tonic::Status::deadline_exceeded("deadline"))),
                address: "127.0.0.1:1".to_owned(),
                version: 2,
            }),
            address: "127.0.0.1:1".to_owned(),
            version: 1,
        };
        assert!(matches!(
            error.cause(),
            Error::GrpcAPI(status) if status.code() == tonic::Code::DeadlineExceeded
        ));
        let plain = Error::StringError("plain".to_owned());
        assert!(matches!(plain.cause(), Error::StringError(_)));
    }
}
