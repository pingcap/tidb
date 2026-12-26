// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/lightning/common/retry.go`, on native transport and TiDB errors.
use std::error::Error;
use tidb_ingestor_errdef::*;
use tidb_terror::{MysqlError, TerrorError};
/// Go `ErrWriteTooSlow`.
#[derive(Debug)]
pub struct WriteTooSlow;
impl std::fmt::Display for WriteTooSlow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("write too slow, maybe gRPC is blocked forever")
    }
}
impl Error for WriteTooSlow {}
/// Go `IsRetryableError`: every error of a group must be retryable.
pub fn is_retryable_error(error: &(dyn Error + 'static)) -> bool {
    // Go `errors.Errors(err)` looks only at the error itself, not below an
    // annotation.
    let mut group = Some(error);
    while let Some(error) = group.filter(|error| !error.is::<tidb_terror::WithMessage>()) {
        if let Some(group) = error.downcast_ref::<tidb_terror::MultiError>() {
            return group.errors().iter().all(|error| is_retryable_error(error.as_ref()));
        }
        group = error.source();
    }
    let retryable = is_single_retryable_error(error);
    if !retryable
        && !matches!(tidb_terror::root_cause(error).downcast_ref(), Some(tidb_gocontext::CtxError::Canceled))
    {
        // Log its value to help decide whether to add it to the retryable
        // errors.
        tidb_log::info(
            "meet un-retryable error",
            &[
                tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string())),
                tidb_log::Field::new("info", tidb_log::Value::Str(format!("value: {error:?}"))),
            ],
        );
    }
    retryable
}

/// Go `isSingleRetryableError` for native errors.
fn is_single_retryable_error(error: &(dyn Error + 'static)) -> bool {
    // Go `errors.Cause`: a gRPC status is a cause itself, whatever transport
    // error it was made from.
    let mut cause = error;
    while !cause.is::<tonic::Status>() {
        let Some(source) = cause.source() else { break };
        cause = source;
    }
    if cause.is::<WriteTooSlow>() {
        return true;
    }
    if let Some(error) = cause.downcast_ref::<tidb_gocontext::CtxError>() {
        return *error == tidb_gocontext::CtxError::DeadlineExceeded;
    }
    if let Some(error) = cause.downcast_ref::<std::io::Error>() {
        return matches!(
            error.kind(),
            std::io::ErrorKind::TimedOut
                | std::io::ErrorKind::WouldBlock
                | std::io::ErrorKind::ConnectionRefused
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::BrokenPipe
        );
    }
    if let Some(error) = cause.downcast_ref::<MysqlError>() {
        // One with an identity is Go's `*terror.Error`, which its ID decides.
        return match error.identity {
            Some(_) => is_single_retryable_error(&error.to_terror()),
            None => retryable_mysql_code(error.code),
        };
    }
    if let Some(error) = cause.downcast_ref::<TerrorError>() {
        if [
            &*ERR_KV_EPOCH_NOT_MATCH,
            &*ERR_KV_NOT_LEADER,
            &*ERR_NO_LEADER,
            &*ERR_KV_REGION_NOT_FOUND,
            &*ERR_KV_SERVER_IS_BUSY,
            &*ERR_KV_READ_INDEX_NOT_READY,
            &*ERR_KV_INGEST_FAILED,
            &*ERR_KV_RAFT_PROPOSAL_DROPPED,
        ]
        .iter()
        .any(|template| template.id() == error.id())
        {
            return true;
        }
        if error.id() == "Lightning:PD:ErrCreatePDClient" {
            return true;
        }
        // Go's driver errors retain the TiKV RFC class after SQL conversion.
        return matches!(
            error.rfc_code(),
            "tikv:9001" | "tikv:9002" | "tikv:9003" | "tikv:9005" | "tikv:9010" | "tikv:1105"
        );
    }
    if let Some(error) = cause.downcast_ref::<HttpStatusError>() {
        return error.status_code != 400 && error.status_code != 404;
    }
    if let Some(error) = cause.downcast_ref::<tonic::Status>() {
        use tonic::Code;
        return match error.code() {
            Code::DeadlineExceeded
            | Code::NotFound
            | Code::AlreadyExists
            | Code::PermissionDenied
            | Code::ResourceExhausted
            | Code::Aborted
            | Code::OutOfRange
            | Code::Unavailable
            | Code::DataLoss => true,
            Code::Unknown => {
                !error.message().contains("DiskSpaceNotEnough")
                    && !error
                        .message()
                        .contains("Keys must be added in strict ascending order")
            }
            _ => false,
        };
    }
    let message = cause.to_string().to_lowercase();
    [
        "coprocessor task terminated due to exceeding the deadline",
        "rate: wait",
        "injected random error",
    ]
    .iter()
    .any(|part| message.contains(part))
}
#[allow(non_upper_case_globals)] // Go's constant names
fn retryable_mysql_code(code: u16) -> bool {
    use tidb_errno::errcode::*;
    matches!(
        code,
        ErrUnknown
            | ErrLockDeadlock
            | ErrLockWaitTimeout
            | ErrWriteConflict
            | ErrWriteConflictInTiDB
            | ErrPDServerTimeout
            | ErrTiKVServerTimeout
            | ErrTiKVServerBusy
            | ErrResolveLockTimeout
            | ErrRegionUnavailable
            | ErrInfoSchemaExpired
            | ErrInfoSchemaChanged
            | ErrTxnRetryable
    )
}
#[cfg(test)]
mod tests {
    use super::*;
    /// Go `IsRetryableError` over `errors.Errors(err)`: a retried call's
    /// combined error is retryable when each attempt's error is.
    #[test]
    fn a_group_is_retryable_when_each_error_is() {
        use std::sync::Arc;
        let retryable: Arc<dyn Error + Send + Sync> = Arc::new(ERR_KV_NOT_LEADER.clone());
        let other: Arc<dyn Error + Send + Sync> = Arc::new(tidb_gocontext::CtxError::Canceled);
        let group = tidb_terror::MultiError::new(vec![retryable.clone(), retryable.clone()]);
        assert!(is_retryable_error(&group));
        assert!(!is_retryable_error(&tidb_terror::annotate(Arc::new(group), "outer")));
        assert!(!is_retryable_error(&tidb_terror::MultiError::new(vec![retryable, other])));
    }
    /// Go `retry_test.go:TestIsRetryableError`, native error representations
    /// exercised by ImportSST and distributed backfill.
    #[test]
    fn test_is_retryable_error() {
        assert!(!is_retryable_error(&tidb_gocontext::CtxError::Canceled));
        assert!(is_retryable_error(
            &tidb_gocontext::CtxError::DeadlineExceeded
        ));
        assert!(is_retryable_error(&WriteTooSlow));
        for (kind, expected) in [
            (std::io::ErrorKind::ConnectionRefused, true),
            (std::io::ErrorKind::BrokenPipe, true),
            (std::io::ErrorKind::ConnectionReset, true),
            (std::io::ErrorKind::TimedOut, true),
            (std::io::ErrorKind::UnexpectedEof, false),
        ] {
            assert_eq!(is_retryable_error(&std::io::Error::from(kind)), expected);
        }
        for error in [
            &*ERR_NO_LEADER,
            &*ERR_KV_NOT_LEADER,
            &*ERR_KV_EPOCH_NOT_MATCH,
            &*ERR_KV_SERVER_IS_BUSY,
            &*ERR_KV_REGION_NOT_FOUND,
            &*ERR_KV_READ_INDEX_NOT_READY,
            &*ERR_KV_INGEST_FAILED,
            &*ERR_KV_RAFT_PROPOSAL_DROPPED,
        ] {
            assert!(is_retryable_error(error));
            assert!(is_retryable_error(&error.gen_with_stack("test")));
        }
        assert!(!is_retryable_error(
            &ERR_KV_DISK_FULL.gen_with_stack("test")
        ));
        assert!(!is_retryable_error(&MysqlError::sql_error(0, "")));
        use tidb_errno::errcode::*;
        for code in [
            ErrUnknown,
            ErrLockDeadlock,
            ErrPDServerTimeout,
            ErrTiKVServerTimeout,
            ErrTiKVServerBusy,
            ErrResolveLockTimeout,
            ErrRegionUnavailable,
            ErrWriteConflictInTiDB,
            ErrWriteConflict,
            ErrInfoSchemaExpired,
            ErrInfoSchemaChanged,
            ErrTxnRetryable,
        ] {
            assert!(is_retryable_error(&MysqlError::sql_error(code, "")));
        }
        // An error raised with a class is Go's `*terror.Error`, not the
        // driver's `*mysql.MySQLError`: its class and code decide.
        for (class, code, retryable) in [
            (tidb_terror::TerrorClass::TiKv, 9005, true),
            (tidb_terror::TerrorClass::TiKv, 9001, true),
            (tidb_terror::TerrorClass::TiKv, 1213, false),
            (tidb_terror::TerrorClass::Ddl, -1, false),
        ] {
            let typed = TerrorError::synthesize(class, tidb_terror::TerrorCode::new(code), "");
            assert_eq!(is_retryable_error(&MysqlError::from_terror(&typed)), retryable, "{}", typed.rfc_code());
            assert_eq!(is_retryable_error(&typed), retryable, "{}", typed.rfc_code());
        }
        use tonic::Code;
        assert!(!is_retryable_error(&tonic::Status::new(
            Code::Cancelled,
            ""
        )));
        for code in [
            Code::DeadlineExceeded,
            Code::NotFound,
            Code::AlreadyExists,
            Code::PermissionDenied,
            Code::ResourceExhausted,
            Code::Aborted,
            Code::OutOfRange,
            Code::Unavailable,
            Code::DataLoss,
        ] {
            assert!(is_retryable_error(&tonic::Status::new(code, "")));
        }
        for (message, expected) in [
            ("region 1234 is not fully replicated", true),
            (
                "No such file or directory: while stat a file for size",
                true,
            ),
            ("DiskSpaceNotEnough", false),
            ("Keys must be added in strict ascending order", false),
        ] {
            assert_eq!(
                is_retryable_error(&tonic::Status::new(Code::Unknown, message)),
                expected
            );
        }
    }

    /// Go `errors.Cause` stops at a gRPC status: the transport error it was
    /// made from does not decide, whatever it is.
    #[test]
    fn a_status_with_a_transport_error_is_judged_by_its_code() {
        #[derive(Debug)]
        struct Reset;
        impl std::fmt::Display for Reset {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("stream closed because of a broken pipe")
            }
        }
        impl Error for Reset {}
        for (code, retryable) in [(tonic::Code::Unavailable, true), (tonic::Code::Cancelled, false)] {
            let mut status = tonic::Status::new(code, "transport error");
            status.set_source(std::sync::Arc::new(Reset));
            assert_eq!(is_retryable_error(&status), retryable, "{code:?}");
            let wrapped = tidb_terror::annotate(std::sync::Arc::new(status), "peer 1");
            assert_eq!(is_retryable_error(&wrapped), retryable, "{code:?}");
        }
    }
}
