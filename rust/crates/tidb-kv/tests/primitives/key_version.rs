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

//! The error identities of `pkg/kv`.

use tidb_kv::{
    gen_key_exists_err, ERR_ASSERTION_FAILED, ERR_CANNOT_SET_NIL_VALUE, ERR_ENTRY_TOO_LARGE,
    ERR_INVALID_TXN, ERR_KEY_EXISTS, ERR_KEY_TOO_LARGE, ERR_LOCK_EXPIRE, ERR_NOT_EXIST,
    ERR_NOT_IMPLEMENTED, ERR_TXN_RETRYABLE, ERR_TXN_TOO_LARGE, ERR_WRITE_CONFLICT,
    ERR_WRITE_CONFLICT_IN_TIDB, TXN_RETRYABLE_MARK,
};

/// Direct translation of `pkg/kv/error_test.go:25-43 TestError`, extended to
/// pin every error identity declared by `pkg/kv/error.go`.
#[test]
fn test_error_identity() {
    assert_eq!(tidb_terror::TerrorClass::Kv.code(), 8);
    assert_eq!(tidb_terror::TerrorClass::TiKv.code(), 24);

    let original_test_error_prototypes = [
        (&ERR_NOT_EXIST, 8021),
        (&ERR_TXN_RETRYABLE, 8022),
        (&ERR_CANNOT_SET_NIL_VALUE, 8023),
        (&ERR_INVALID_TXN, 8024),
        (&ERR_TXN_TOO_LARGE, 8004),
        (&ERR_ENTRY_TOO_LARGE, 8025),
        (&ERR_NOT_IMPLEMENTED, 8026),
        (&ERR_WRITE_CONFLICT, 9007),
        (&ERR_WRITE_CONFLICT_IN_TIDB, 8005),
    ];
    assert_eq!(original_test_error_prototypes.len(), 9);
    for (error, registered_code) in original_test_error_prototypes {
        let sql_error_code = error.code().value() as u16;
        assert_ne!(sql_error_code, 1105);
        assert_eq!(sql_error_code, registered_code);
    }

    let source_error_rows = [
        (&ERR_NOT_EXIST, tidb_terror::TerrorClass::Kv, tidb_errno::errcode::ErrNotExist, "Error: key not exist", &[][..]),
        (&ERR_TXN_RETRYABLE, tidb_terror::TerrorClass::Kv, tidb_errno::errcode::ErrTxnRetryable, "Error: KV error safe to retry %s [try again later]", &[0][..]),
        (&ERR_CANNOT_SET_NIL_VALUE, tidb_terror::TerrorClass::Kv, tidb_errno::errcode::ErrCannotSetNilValue, "can not set nil value", &[][..]),
        (&ERR_INVALID_TXN, tidb_terror::TerrorClass::Kv, tidb_errno::errcode::ErrInvalidTxn, "invalid transaction", &[][..]),
        (&ERR_TXN_TOO_LARGE, tidb_terror::TerrorClass::Kv, tidb_errno::errcode::ErrTxnTooLarge, "Transaction is too large, size: %d", &[][..]),
        (&ERR_ENTRY_TOO_LARGE, tidb_terror::TerrorClass::Kv, tidb_errno::errcode::ErrEntryTooLarge, "entry too large, the max entry size is %d, the size of data is %d", &[][..]),
        (&ERR_KEY_TOO_LARGE, tidb_terror::TerrorClass::Kv, tidb_errno::errcode::ErrKeyTooLarge, "key is too large, the size of given key is %d", &[][..]),
        (&ERR_KEY_EXISTS, tidb_terror::TerrorClass::Kv, tidb_errno::errcode::ErrDupEntry, "Duplicate entry '%-.64s' for key '%-.192s'", &[0][..]),
        (&ERR_NOT_IMPLEMENTED, tidb_terror::TerrorClass::Kv, tidb_errno::errcode::ErrNotImplemented, "not implemented", &[][..]),
        (&ERR_WRITE_CONFLICT, tidb_terror::TerrorClass::Kv, tidb_errno::errcode::ErrWriteConflict, "Write conflict, txnStartTS=%d, conflictStartTS=%d, conflictCommitTS=%d, key=%s%s%s%s, reason=%s [try again later]", &[3, 4, 5, 6][..]),
        (&ERR_WRITE_CONFLICT_IN_TIDB, tidb_terror::TerrorClass::Kv, tidb_errno::errcode::ErrWriteConflictInTiDB, "Write conflict, txnStartTS %d is stale [try again later]", &[][..]),
        (&ERR_LOCK_EXPIRE, tidb_terror::TerrorClass::TiKv, tidb_errno::errcode::ErrLockExpire, "TTL manager has timed out, pessimistic locks may expire, please commit or rollback this transaction", &[][..]),
        (&ERR_ASSERTION_FAILED, tidb_terror::TerrorClass::TiKv, tidb_errno::errcode::ErrAssertionFailed, "assertion failed: key: %s, assertion: %s, start_ts: %v, existing start ts: %v, existing commit ts: %v", &[0][..]),
    ];

    for (error, class, code, template, _redact_arg_positions) in source_error_rows {
        assert_eq!(error.class(), class);
        assert_eq!(error.code().value(), code as isize);
        assert_eq!(error.message(), template);
        let class_name = if class == tidb_terror::TerrorClass::Kv {
            "kv"
        } else {
            "tikv"
        };
        assert_eq!(error.rfc_code(), format!("{class_name}:{code}"));
    }
}

/// Direct translation of `pkg/kv/error.go:97-101 GenKeyExistsErr` with the
/// original MySQL template's character-precision behavior.
#[test]
fn test_gen_key_exists_err() {
    let error = gen_key_exists_err(&["a", "b", "c"], "table.index");
    assert!(ERR_KEY_EXISTS.equal(Some(&error)));
    assert_eq!(
        error.code().value(),
        tidb_errno::errcode::ErrDupEntry as isize
    );
    assert_eq!(
        error.message(),
        "Duplicate entry 'a-b-c' for key 'table.index'"
    );

    assert_eq!(
        gen_key_exists_err::<&str>(&[], "empty").message(),
        "Duplicate entry '' for key 'empty'"
    );

    let long_value = "好".repeat(65);
    let long_name = "索".repeat(193);
    let error = gen_key_exists_err(&[long_value.as_str()], &long_name);
    assert_eq!(
        error.message(),
        format!(
            "Duplicate entry '{}' for key '{}'",
            "好".repeat(64),
            "索".repeat(192)
        )
    );
    let value = "好".repeat(63);
    let error = gen_key_exists_err(&[value.as_str(), "should be discarded"], "index");
    assert_eq!(
        error.message(),
        format!("Duplicate entry '{value}-' for key 'index'")
    );
    assert_eq!(TXN_RETRYABLE_MARK, "[try again later]");
}
