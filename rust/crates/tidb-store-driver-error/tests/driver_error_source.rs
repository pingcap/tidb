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

//! Direct storage-driver error-conversion obligations from TiDB's Go tests.
//!
//! Go's `ToTiDBErr(nil) == nil` branch is represented structurally in Rust:
//! callers invoke this converter only for the `Err` arm of a `Result`. Inputs
//! are client-go's errors, as Go's tests feed `tikverr` values.

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use std::error::Error;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use tidb_errno as tidb;
use tidb_store_driver_error::driver_error::{to_tidb_err, ConvertedDriverError};
use tidb_terror::{TerrorClass, CODE_RESULT_UNDETERMINED};
use tikv_client::error::{self as tikverr, StaticError};

/// Go `TestConvertError`'s wrappers: as is, a connection annotation (the
/// client's native wrapper `errors.Is` reaches through) and an
/// `errors.Annotate`.
fn wrapped(error: impl Into<tikv_client::Error>) -> Vec<Box<dyn Error + Send + Sync>> {
    let error: tikv_client::Error = error.into();
    let connection = |source: tikv_client::Error| tikv_client::Error::Connection {
        source: Box::new(source),
        address: "store-1".to_owned(),
        version: 1,
    };
    vec![
        Box::new(clone_static(&error)),
        Box::new(connection(clone_static(&error))),
        Box::new(tidb_terror::annotate(
            Arc::new(clone_static(&error)),
            "dummy",
        )),
    ]
}

fn clone_static(error: &tikv_client::Error) -> tikv_client::Error {
    match error {
        tikv_client::Error::Static(sentinel) => tikv_client::Error::Static(*sentinel),
        other => panic!("only sentinels are cloned here: {other}"),
    }
}

/// Go `TestConvertError`.
#[test]
fn test_convert_error() {
    // All derived versions converts to `terror.ErrResultUndetermined`.
    for error in wrapped(StaticError::ResultUndetermined) {
        let ConvertedDriverError::Terror(converted) = to_tidb_err(error.as_ref()) else {
            panic!("result-undetermined must use the shared terror identity")
        };
        assert_eq!(converted.class(), TerrorClass::Global);
        assert_eq!(converted.code(), CODE_RESULT_UNDETERMINED);
        assert_eq!(converted.rfc_code(), "global:2");
    }
}

/// Go `TestMemBufferOversizeError`.
#[test]
fn test_mem_buffer_oversize_error() {
    let cases: [(Box<dyn Error + Send + Sync>, u16, &str); 3] = [
        (
            Box::new(tikverr::TransactionTooLargeError { size: 100 }),
            tidb::errcode::ErrTxnTooLarge,
            "Transaction is too large, size: 100",
        ),
        (
            Box::new(tikverr::EntryTooLargeError {
                limit: 10,
                size: 20,
            }),
            tidb::errcode::ErrEntryTooLarge,
            "entry too large, the max entry size is 10, the size of data is 20",
        ),
        (
            Box::new(tikverr::KeyTooLargeError {
                key_size: (u16::MAX as isize) + 1,
            }),
            tidb::errcode::ErrKeyTooLarge,
            "key is too large, the size of given key is 65536",
        ),
    ];
    for (source, expected_code, expected_message) in cases {
        let ConvertedDriverError::Terror(error) = to_tidb_err(source.as_ref()) else {
            panic!("source size errors must map to existing KV identities")
        };
        assert_eq!(error.code().value(), expected_code as isize);
        assert!(error.message().contains(expected_message), "{error}");
    }
}

#[test]
fn immediate_read_path_identities_reuse_existing_kv_errors() {
    for (sentinel, expected_code) in [
        (StaticError::NotExist, tidb::errcode::ErrNotExist),
        (
            StaticError::CannotSetNilValue,
            tidb::errcode::ErrCannotSetNilValue,
        ),
        (
            StaticError::InvalidTransaction,
            tidb::errcode::ErrInvalidTxn,
        ),
    ] {
        for error in wrapped(sentinel) {
            let ConvertedDriverError::Terror(converted) = to_tidb_err(error.as_ref()) else {
                panic!("source identity must map to its existing KV error")
            };
            assert_eq!(converted.code().value(), expected_code as isize);
        }
    }
}

#[test]
fn latch_write_conflict_preserves_start_ts_through_wrappers() {
    let latch = tikv_client::Error::WriteConflictInLatch(tikverr::WriteConflictInLatchError {
        start_timestamp: 408_090_278_408_224_772,
    });
    let source = tikv_client::Error::Connection {
        source: Box::new(latch),
        address: "a".to_owned(),
        version: 1,
    };
    let ConvertedDriverError::Terror(converted) = to_tidb_err(&source) else {
        panic!("latch conflicts must map to ErrWriteConflictInTiDB")
    };
    assert_eq!(
        converted.code().value(),
        tidb::errcode::ErrWriteConflictInTiDB as isize
    );
    assert_eq!(
        converted.message(),
        "Write conflict, txnStartTS 408090278408224772 is stale [try again later]"
    );
}

#[test]
fn unrecognized_errors_pass_through() {
    let source = tikv_client::Error::StringError("client detail".to_owned());
    assert_eq!(to_tidb_err(&source), ConvertedDriverError::Passthrough);
    // A region diagnostic is not client-go's ErrRegionUnavailable.
    let generic = tikv_client::Error::StringError("epoch not match".to_owned());
    assert_eq!(to_tidb_err(&generic), ConvertedDriverError::Passthrough);
}

#[test]
fn every_typed_client_branch_uses_its_source_catalog_identity() {
    let cases: Vec<(tikv_client::Error, TerrorClass, u16, &str)> = vec![
        (
            StaticError::TiKvServerTimeout.into(),
            TerrorClass::TiKv,
            tidb::errcode::ErrTiKVServerTimeout,
            "TiKV server timeout",
        ),
        (
            tikv_client::Error::PdServerTimeout(tikverr::new_pd_server_timeout(
                "request deadline exceeded",
            )),
            TerrorClass::TiKv,
            tidb::errcode::ErrPDServerTimeout,
            "PD server timeout: request deadline exceeded",
        ),
        (
            StaticError::TiFlashServerTimeout.into(),
            TerrorClass::TiKv,
            tidb::errcode::ErrTiFlashServerTimeout,
            "TiFlash server timeout",
        ),
        (
            interrupted(1),
            TerrorClass::TiKv,
            tidb::errcode::ErrQueryInterrupted,
            "Query execution was interrupted",
        ),
        (
            interrupted(2),
            TerrorClass::Executor,
            tidb::errcode::ErrMaxExecTimeExceeded,
            "maximum statement execution time exceeded",
        ),
        (
            interrupted(3),
            TerrorClass::Executor,
            tidb::errcode::ErrMemoryExceedForQuery,
            "[conn=-1]",
        ),
        (
            interrupted(4),
            TerrorClass::Executor,
            tidb::errcode::ErrMemoryExceedForInstance,
            "[conn=-1]",
        ),
        (
            interrupted(5),
            TerrorClass::Executor,
            tidb::errcode::ErrResourceGroupQueryRunawayInterrupted,
            "[exceed tidb side]",
        ),
        (
            StaticError::TiKvServerBusy.into(),
            TerrorClass::TiKv,
            tidb::errcode::ErrTiKVServerBusy,
            "TiKV server is busy",
        ),
        (
            StaticError::TiFlashServerBusy.into(),
            TerrorClass::TiKv,
            tidb::errcode::ErrTiFlashServerBusy,
            "TiFlash server is busy",
        ),
        (
            StaticError::TiKvStaleCommand.into(),
            TerrorClass::TiKv,
            tidb::errcode::ErrTiKVStaleCommand,
            "TiKV server reports stale command",
        ),
        (
            StaticError::TiKvMaxTimestampNotSynced.into(),
            TerrorClass::TiKv,
            tidb::errcode::ErrTiKVMaxTimestampNotSynced,
            "TiKV max timestamp is not synced",
        ),
        (
            StaticError::LockAcquireFailedNoWait.into(),
            TerrorClass::TiKv,
            tidb::errcode::ErrLockAcquireFailAndNoWaitSet,
            "NOWAIT is set",
        ),
        (
            StaticError::ResolveLockTimeout.into(),
            TerrorClass::TiKv,
            tidb::errcode::ErrResolveLockTimeout,
            "Resolve lock timeout",
        ),
        (
            StaticError::LockWaitTimeout.into(),
            TerrorClass::TiKv,
            tidb::errcode::ErrLockWaitTimeout,
            "Lock wait timeout exceeded",
        ),
        (
            StaticError::RegionUnavailable.into(),
            TerrorClass::TiKv,
            tidb::errcode::ErrRegionUnavailable,
            "Region is unavailable",
        ),
        (
            tikv_client::Error::TokenLimit(tikverr::TokenLimitError { store_id: 42 }),
            TerrorClass::TiKv,
            tidb::errcode::ErrTiKVStoreLimit,
            "store id = 42",
        ),
        (
            StaticError::Unknown.into(),
            TerrorClass::TiKv,
            tidb::errcode::ErrUnknown,
            "Unknown error",
        ),
        (
            tikv_client::Error::PdResourceGroup(
                tikv_client::pd_errs::ClientGetResourceGroupError {
                    resource_group_name: "latency-sensitive".to_owned(),
                    cause: String::new(),
                    error: None,
                },
            ),
            TerrorClass::TiKv,
            tidb::errcode::ErrResourceGroupNotExists,
            "latency-sensitive",
        ),
        (
            tikv_client::Error::Pd(
                tikv_client::pd_errs::ERR_CLIENT_RESOURCE_GROUP_CONFIG_UNAVAILABLE.error(),
            ),
            TerrorClass::TiKv,
            tidb::errcode::ErrResourceGroupConfigUnavailable,
            "Resource group configuration is unavailable",
        ),
        (
            tikv_client::Error::Pd(
                tikv_client::pd_errs::ERR_CLIENT_RESOURCE_GROUP_THROTTLED.error(),
            ),
            TerrorClass::TiKv,
            tidb::errcode::ErrResourceGroupThrottled,
            "Exceeded resource group quota limitation",
        ),
    ];

    for (source, expected_class, expected_code, expected_message) in cases {
        let wrapped = tikv_client::Error::Connection {
            source: Box::new(source),
            address: "a".to_owned(),
            version: 1,
        };
        let ConvertedDriverError::Terror(converted) = to_tidb_err(&wrapped) else {
            panic!("typed source branch must map to a catalog terror error: {wrapped}")
        };
        assert_eq!(converted.class(), expected_class);
        assert_eq!(
            converted.code().value(),
            isize::try_from(expected_code).expect("test error code must fit the source int domain")
        );
        assert!(
            converted.message().contains(expected_message),
            "{} did not contain {expected_message:?}",
            converted.message()
        );
    }
}

fn interrupted(signal: u32) -> tikv_client::Error {
    tikv_client::Error::QueryInterruptedWithSignal(tikverr::QueryInterruptedWithSignalError {
        signal,
    })
}

#[test]
#[allow(deprecated)]
fn gc_abort_branches_preserve_current_and_legacy_argument_shapes() {
    let at = |millis: u64| UNIX_EPOCH + Duration::from_millis(millis);
    let go_time = |millis: i64| tidb_go_time_layout::go_unix_milli_string(millis);
    let current =
        tikv_client::Error::TransactionAbortedByGc(tikverr::TransactionAbortedByGcError {
            transaction_start_timestamp: 100,
            transaction_start_time: at(1_000),
            transaction_safe_point: 200,
            transaction_safe_point_time: at(2_000),
        });
    let ConvertedDriverError::Terror(current) = to_tidb_err(&current) else {
        panic!("current GC abort must use the TiKV error catalog")
    };
    assert_eq!(current.class(), TerrorClass::TiKv);
    assert_eq!(
        current.code().value(),
        isize::try_from(tidb::errcode::ErrTxnAbortedByGC)
            .expect("test error code must fit the source int domain")
    );
    assert!(current.message().contains(&format!(
        "transaction start ts is 100 ({}), txn safe point is 200 ({})",
        go_time(1_000),
        go_time(2_000)
    )));

    let legacy = tikverr::GcTooEarlyError {
        transaction_start: at(3_000),
        gc_safe_point: at(4_000),
    };
    let ConvertedDriverError::Terror(legacy) = to_tidb_err(&legacy) else {
        panic!("legacy GC abort must use the current TiKV error identity")
    };
    assert_eq!(
        legacy.code().value(),
        isize::try_from(tidb::errcode::ErrTxnAbortedByGC)
            .expect("test error code must fit the source int domain")
    );
    assert!(legacy.message().contains(&format!(
        "transaction start ts is <unknown> ({}), txn safe point is <unknown> ({})",
        go_time(3_000),
        go_time(4_000)
    )));
}
