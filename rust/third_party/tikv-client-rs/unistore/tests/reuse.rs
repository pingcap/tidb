
// Runs on jemalloc, as TiDB's binaries do.
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use kvproto::kvrpcpb::{AssertionLevel, IsolationLevel, PrewriteRequest};
use unistore::{put_mutation, DeadlockDetector, MockEngine};

#[test]
fn deadlock_detector_is_reusable_outside_the_crate() {
    let detector = DeadlockDetector::new();
    detector.detect(1, 2, 11).unwrap();
    detector.detect(1, 3, 12).unwrap();
    let error = detector.detect(2, 1, 21).unwrap_err();
    assert_eq!(error.key_hash, 11);
    assert_eq!(error.wait_chain.len(), 2);
    assert_eq!(error.wait_chain[0].txn, 1);
    assert_eq!(error.wait_chain[0].wait_for_txn, 2);
    assert_eq!(error.wait_chain[0].key_hash, 11);
    assert_eq!(error.wait_chain[1].txn, 2);
    assert_eq!(error.wait_chain[1].wait_for_txn, 1);
    assert_eq!(error.wait_chain[1].key_hash, 21);
    detector.clean_up_wait_for(1, 2, 11);
    detector.clean_up(1);
    detector.expire(2);
}

#[test]
fn source_mapped_mock_engine_is_reusable_without_tikv_client() {
    let engine = MockEngine::new();
    assert_eq!(
        engine.prewrite(&PrewriteRequest {
            mutations: vec![put_mutation(b"key", b"value")],
            primary_lock: b"key".to_vec(),
            start_version: 5,
            lock_ttl: 100,
            txn_size: 1,
            assertion_level: AssertionLevel::Strict as i32,
            ..Default::default()
        }),
        vec![None]
    );
    engine.commit(&[b"key".to_vec()], 5, 10).unwrap();
    assert_eq!(
        engine
            .get(b"key", 10, IsolationLevel::Si, &[])
            .unwrap(),
        Some((b"value".to_vec(), 10))
    );

    engine.raw_put("default", b"raw".to_vec(), b"bytes".to_vec());
    assert_eq!(engine.raw_get("default", b"raw"), Some(b"bytes".to_vec()));
    let (_, keys, bytes) = engine.raw_checksum("default", b"", b"");
    assert_eq!((keys, bytes), (1, 8));
}
