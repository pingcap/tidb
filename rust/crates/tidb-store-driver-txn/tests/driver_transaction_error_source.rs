// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0.

//! Source-derived transaction diagnostic and driver-error regressions.

use tidb_kv::driver::transaction_error::{Redaction, WriteConflict};
use tidb_store_driver_txn::txn_error::{extract_key_err_with_redaction, pretty_lock_not_found_key};

/// client-go's `ErrWriteConflict` carrying `conflict`.
fn write_conflict(conflict: WriteConflict) -> Box<dyn std::error::Error + Send + Sync> {
    use tikv_client::proto::kvrpcpb::write_conflict::Reason;
    Box::new(tikv_client::error::new_write_conflict(
        tikv_client::proto::kvrpcpb::WriteConflict {
            start_ts: conflict.start_ts,
            conflict_ts: conflict.conflict_ts,
            conflict_commit_ts: conflict.conflict_commit_ts,
            key: conflict.key,
            primary: conflict.primary,
            reason: Reason::from_str_name(&conflict.reason).expect("a TiKV conflict reason") as i32,
            ..Default::default()
        },
    ))
}

#[test]
fn test_lock_not_found_print() {
    let message = "Txn(Mvcc(TxnLockNotFound { start_ts: 408090278408224772, commit_ts: 408090279311835140, key: [116, 128, 0, 0, 0, 0, 0, 50, 137, 95, 105, 128, 0, 0, 0, 0,0 ,0, 1, 1, 67, 49, 57, 48, 57, 50, 57, 48, 255, 48, 48, 48, 48, 48, 52, 56, 54, 255, 50, 53, 53, 50, 51, 0, 0, 0, 252] }))";
    assert_eq!(
        pretty_lock_not_found_key(message),
        "{tableID=12937, indexID=1, indexValues={C19092900000048625523, }}"
    );
}

#[test]
fn test_write_conflict_pretty_format() {
    let index_key = vec![
        116, 128, 0, 0, 0, 0, 0, 1, 155, 95, 105, 128, 0, 0, 0, 0, 0, 0, 1, 1, 82, 87, 48, 49, 0,
        0, 0, 0, 251, 1, 55, 54, 56, 50, 50, 49, 49, 48, 255, 57, 0, 0, 0, 0, 0, 0, 0, 248, 1, 0,
        0, 0, 0, 0, 0, 0, 0, 247,
    ];
    let conflict = WriteConflict {
        start_ts: 399402937522847774,
        conflict_ts: 399402937719455772,
        conflict_commit_ts: 399402937719455773,
        key: index_key.clone(),
        primary: index_key,
        reason: "Unknown".into(),
    };
    let error = extract_key_err_with_redaction(write_conflict(conflict), Redaction::Disabled);
    assert_eq!(error.to_string(), "[kv:9007]Write conflict, txnStartTS=399402937522847774, conflictStartTS=399402937719455772, conflictCommitTS=399402937719455773, key={tableID=411, indexID=1, indexValues={RW01, 768221109, , }}, originalKey=74800000000000019b5f698000000000000001015257303100000000fb013736383232313130ff3900000000000000f8010000000000000000f7, primary={tableID=411, indexID=1, indexValues={RW01, 768221109, , }}, originalPrimaryKey=74800000000000019b5f698000000000000001015257303100000000fb013736383232313130ff3900000000000000f8010000000000000000f7, reason=Unknown [try again later]");

    let meta = vec![
        0x6d, 0x44, 0x42, 0x3a, 0x35, 0x36, 0, 0, 0, 0xfc, 0, 0, 0, 0, 0, 0, 0, 0x68, 0x54, 0x49,
        0x44, 0x3a, 0x31, 0x30, 0x38, 0, 0xfe,
    ];
    let conflict = WriteConflict {
        start_ts: 399402937522847774,
        conflict_ts: 399402937719455772,
        conflict_commit_ts: 399402937719455773,
        key: meta.clone(),
        primary: meta,
        reason: "Optimistic".into(),
    };
    let visible =
        extract_key_err_with_redaction(write_conflict(conflict.clone()), Redaction::Disabled);
    assert_eq!(visible.to_string(), "[kv:9007]Write conflict, txnStartTS=399402937522847774, conflictStartTS=399402937719455772, conflictCommitTS=399402937719455773, key={metaKey=true, key=DB:56, field=TID:108}, originalKey=6d44423a3536000000fc00000000000000685449443a31303800fe, primary={metaKey=true, key=DB:56, field=TID:108}, originalPrimaryKey=6d44423a3536000000fc00000000000000685449443a31303800fe, reason=Optimistic [try again later]");
    let enabled =
        extract_key_err_with_redaction(write_conflict(conflict.clone()), Redaction::Enabled);
    assert_eq!(enabled.to_string(), "[kv:9007]Write conflict, txnStartTS=399402937522847774, conflictStartTS=399402937719455772, conflictCommitTS=399402937719455773, key=????, reason=Optimistic [try again later]");
    let marker = extract_key_err_with_redaction(write_conflict(conflict), Redaction::Marker);
    assert_eq!(marker.to_string(), "[kv:9007]Write conflict, txnStartTS=399402937522847774, conflictStartTS=399402937719455772, conflictCommitTS=399402937719455773, key=‹›‹{metaKey=true, key=DB:56, field=TID:108}, originalKey=6d44423a3536000000fc00000000000000685449443a31303800fe, primary=›‹›‹{metaKey=true, key=DB:56, field=TID:108}, originalPrimaryKey=6d44423a3536000000fc00000000000000685449443a31303800fe›, reason=Optimistic [try again later]");
}

// Go `newWriteConflictError` is a `kv.ErrWriteConflict` terror, so
// `kv.IsTxnRetryableError` (what `RunInNewTxn` retries on) holds for it.
#[test]
fn extract_key_err_write_conflict_is_txn_retryable() {
    let conflict = WriteConflict {
        start_ts: 1,
        conflict_ts: 2,
        conflict_commit_ts: 3,
        key: b"k".to_vec(),
        primary: b"k".to_vec(),
        reason: "Optimistic".into(),
    };
    let error = extract_key_err_with_redaction(write_conflict(conflict), Redaction::Disabled);
    assert!(tidb_kv::ERR_WRITE_CONFLICT.equal(Some(&*error)));
    assert!(tidb_kv::is_txn_retryable_error(Some(&*error)));
}

#[test]
fn retryable_routes_through_lock_key_diagnostics() {
    let message = "TxnLockNotFound key: [116,128,0,0,0,0,0,50,137,95,105,128,0,0,0,0,0,0,1,1,67,49,57,48,57,50,57,48,255,48,48,48,48,48,52,56,54,255,50,53,53,50,51,0,0,0,252]";
    let error = extract_key_err_with_redaction(
        Box::new(tikv_client::error::RetryableError {
            message: message.into(),
        }),
        Redaction::Disabled,
    );
    assert!(error
        .to_string()
        .starts_with("[kv:8022]Error: KV error safe to retry"));
    assert!(error.to_string().contains("{tableID=12937, indexID=1"));
}

#[test]
fn empty_json_lock_key_is_valid_and_uses_the_go_byte_fallback() {
    assert_eq!(
        pretty_lock_not_found_key("TxnLockNotFound key: []"),
        "[]byte{}"
    );
}

/// client-go's prewrite meets a newer transaction's lock and fails early with
/// `NewErrWriteConflictWithArgs`, which leaves `Primary` nil; Go's
/// `prettyWriteKey` prints that nil slice as `[]byte(nil)`. Captured from a Go
/// tidb-server on TiKV, 2026-10-20.
#[test]
fn early_prewrite_conflict_prints_the_nil_primary() {
    let conflict = WriteConflict {
        start_ts: 469895874272821254,
        conflict_ts: 469895874404155395,
        conflict_commit_ts: 0,
        key: vec![
            0x74, 0x80, 0, 0, 0, 0, 0, 0, 0x1c, 0x5f, 0x72, 0x80, 0, 0, 0, 0, 0, 0, 0x14,
        ],
        primary: Vec::new(),
        reason: "Optimistic".into(),
    };
    let error = extract_key_err_with_redaction(write_conflict(conflict), Redaction::Disabled);
    assert_eq!(error.to_string(), "[kv:9007]Write conflict, txnStartTS=469895874272821254, conflictStartTS=469895874404155395, conflictCommitTS=0, key={tableID=28, handle=20}, originalKey=74800000000000001c5f728000000000000014, primary=[]byte(nil), originalPrimaryKey=, reason=Optimistic [try again later]");
}

/// Go `extractKeyErr`: client-go's `ErrSharedLockLost` is TiDB's
/// `kv.ErrSharedLockLost` with the start ts and the redacted key.
#[test]
fn extract_key_err_names_a_lost_shared_lock() {
    let lost = tikv_client::error::SharedLockLostError {
        shared_lock_lost: tikv_client::proto::kvrpcpb::SharedLockLost {
            start_ts: 101,
            key: b"key".to_vec(),
            ..Default::default()
        },
    };
    let error = extract_key_err_with_redaction(Box::new(lost), Redaction::Disabled);
    let terror = error
        .downcast_ref::<tidb_terror::TerrorError>()
        .expect("ErrSharedLockLost");
    assert!(tidb_kv::ERR_SHARED_LOCK_LOST.equal(Some(terror)));
    assert!(
        terror.message().contains("txnStartTS=101"),
        "{}",
        terror.message()
    );
}

/// Go `extractKeyErr`: a shared-lock upgrade conflict is a non-retryable
/// deadlock on the owner's lock, so this transaction aborts and releases
/// its shared lock for the waiting upgrader.
#[test]
fn extract_key_err_turns_an_upgrade_conflict_into_a_deadlock() {
    let conflict = tikv_client::error::LockUpgradeConflictError {
        conflict: tikv_client::proto::kvrpcpb::LockUpgradeConflict {
            key: b"k".to_vec(),
            start_ts: 5,
            owner_start_ts: 9,
            ..Default::default()
        },
    };
    let error = extract_key_err_with_redaction(Box::new(conflict), Redaction::Disabled);
    let Some(tikv_client::Error::Deadlock(deadlock)) = error.downcast_ref::<tikv_client::Error>()
    else {
        panic!("expected ErrDeadlock, got {error}");
    };
    assert!(!deadlock.is_retryable);
    assert_eq!(deadlock.deadlock.lock_ts, 9);
    assert_eq!(deadlock.deadlock.lock_key, b"k".to_vec());
}
