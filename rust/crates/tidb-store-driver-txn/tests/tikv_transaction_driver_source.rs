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

//! Connected source tests for the Go `pkg/store/driver/txn.tikvTxn` shape:
//! TiDB's typed staged-buffer contract paired with client-go two-phase
//! commit, run end-to-end over the vendored crate's in-process mocktikv
//! cluster.
//!
//! The driver stages into the transaction's own authoritative buffer, so
//! these tests also pin that there is exactly one buffer: what a statement
//! stages is what commit writes, and a rolled-back statement leaves nothing
//! behind for commit to find.

use std::sync::Arc;

use tikv_client::mock::mocktikv::MockPdClient;
use tikv_client::request::Keyspace;
use tikv_client::testutils::{bootstrap_with_single_store, new_mock_tikv};
use tikv_client::transaction::Transaction;
use tikv_client::PdClient;
use tikv_client::TransactionOptions;

use tidb_store_driver_txn::TikvTransactionDriver;
use tidb_txnkv::{FlagsOp, Key};

fn runtime() -> Arc<tokio::runtime::Runtime> {
    Arc::new(
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime builds"),
    )
}

fn mock_store() -> Arc<MockPdClient> {
    let (_client, cluster, pd) = new_mock_tikv("", None).expect("in-memory mock TiKV opens");
    bootstrap_with_single_store(&cluster);
    Arc::new(pd)
}

/// Begins one optimistic transaction. The engine's `begin` is asynchronous,
/// so it runs on the runtime; every later driver call is blocking, exactly
/// how TiDB's synchronous transaction consumers use it.
fn begin(
    pd: &Arc<MockPdClient>,
    runtime: &Arc<tokio::runtime::Runtime>,
) -> Transaction<MockPdClient> {
    runtime.block_on(async {
        let timestamp = pd
            .clone()
            .get_timestamp()
            .await
            .expect("mock PD allocates a timestamp");
        Transaction::new(
            timestamp,
            pd.clone(),
            TransactionOptions::new_optimistic(),
            Keyspace::Disable,
        )
    })
}

fn driver(
    pd: &Arc<MockPdClient>,
    runtime: &Arc<tokio::runtime::Runtime>,
) -> TikvTransactionDriver<MockPdClient> {
    TikvTransactionDriver::new(begin(pd, runtime), runtime.clone())
}

fn k(value: &str) -> Key {
    Key::from(value.as_bytes().to_vec())
}

#[test]
fn staged_statements_commit_through_client_go_two_phase_commit() {
    let runtime = runtime();
    let pd = mock_store();

    // Seed committed data.
    let mut seed = driver(&pd, &runtime);
    seed.set(k("seeded"), b"old".to_vec()).unwrap();
    seed.set(k("victim"), b"doomed".to_vec()).unwrap();
    seed.commit().unwrap();

    let mut txn = driver(&pd, &runtime);

    // Statement one commits: an insert and an overwrite survive.
    let statement = txn.staging();
    txn.set(k("fresh"), b"v1".to_vec()).unwrap();
    txn.set(k("seeded"), b"new".to_vec()).unwrap();
    txn.release(statement);

    // Statement two rolls back: its write never reaches the store, and is
    // gone from the very buffer commit reads.
    let statement = txn.staging();
    txn.set(k("aborted"), b"never".to_vec()).unwrap();
    txn.cleanup(statement);
    assert_eq!(txn.get(&k("aborted")).unwrap(), None);

    // A tombstone deletes committed data at commit.
    txn.delete(k("victim")).unwrap();

    let commit_ts = txn.commit().expect("2PC commits the staged buffer");
    assert!(commit_ts.is_some());

    // A fresh transaction observes exactly the surviving statements.
    let mut reader = driver(&pd, &runtime);
    assert_eq!(reader.get(&k("fresh")).unwrap(), Some(b"v1".to_vec()));
    assert_eq!(reader.get(&k("seeded")).unwrap(), Some(b"new".to_vec()));
    assert_eq!(reader.get(&k("aborted")).unwrap(), None);
    assert_eq!(reader.get(&k("victim")).unwrap(), None);
    reader.rollback().unwrap();
}

#[test]
fn union_reads_overlay_the_buffer_on_the_transaction_snapshot() {
    let runtime = runtime();
    let pd = mock_store();

    let mut seed = driver(&pd, &runtime);
    seed.set(k("base"), b"committed".to_vec()).unwrap();
    seed.commit().unwrap();

    let mut txn = driver(&pd, &runtime);

    // A miss in the buffer falls through to the snapshot.
    assert_eq!(txn.get(&k("base")).unwrap(), Some(b"committed".to_vec()));
    assert_eq!(txn.get(&k("absent")).unwrap(), None);

    // A buffered write overlays the committed value.
    txn.set(k("base"), b"local".to_vec()).unwrap();
    assert_eq!(txn.get(&k("base")).unwrap(), Some(b"local".to_vec()));

    // A buffered tombstone hides the committed value.
    txn.delete(k("base")).unwrap();
    assert_eq!(txn.get(&k("base")).unwrap(), None);

    txn.rollback().unwrap();
}

#[test]
fn presume_key_not_exists_maps_to_insert_semantics() {
    let runtime = runtime();
    let pd = mock_store();

    let mut seed = driver(&pd, &runtime);
    seed.set(k("occupied"), b"existing".to_vec()).unwrap();
    seed.commit().unwrap();

    // Inserting over an existing key must fail, exactly like Go's lazy
    // existence check turning PresumeKeyNotExists into Op_Insert.
    let mut conflicting = driver(&pd, &runtime);
    conflicting
        .set_with_flags(
            k("occupied"),
            b"conflict".to_vec(),
            &[FlagsOp::SetPresumeKeyNotExists],
        )
        .unwrap();
    let conflict = conflicting.commit();
    assert!(
        conflict.is_err(),
        "insert over an existing key must fail, got {conflict:?}"
    );

    // The same insert on a free key commits.
    let mut inserting = driver(&pd, &runtime);
    inserting
        .set_with_flags(
            k("free"),
            b"inserted".to_vec(),
            &[FlagsOp::SetPresumeKeyNotExists],
        )
        .unwrap();
    inserting.commit().expect("insert on a free key commits");

    let mut reader = driver(&pd, &runtime);
    assert_eq!(
        reader.get(&k("occupied")).unwrap(),
        Some(b"existing".to_vec())
    );
    assert_eq!(reader.get(&k("free")).unwrap(), Some(b"inserted".to_vec()));
    reader.rollback().unwrap();
}

#[test]
fn the_staged_buffer_is_the_buffer_commit_reads() {
    let runtime = runtime();
    let pd = mock_store();
    let mut txn = driver(&pd, &runtime);

    // Staging through TiDB's typed buffer view is visible to the engine's own
    // size/length accounting: there is one buffer, not two.
    assert!(txn.is_empty());
    txn.set(k("a"), b"1".to_vec()).unwrap();
    txn.set(k("b"), b"2".to_vec()).unwrap();
    assert_eq!(txn.len(), 2);
    assert!(txn.size() > 0);

    // Flags applied through the typed view survive on the same buffer.
    txn.set_with_flags(k("c"), b"3".to_vec(), &[FlagsOp::SetNeedLocked])
        .unwrap();
    assert!(txn.get_flags(&k("c")).unwrap().has_need_locked());
    assert_eq!(txn.len(), 3);

    txn.commit().expect("the staged keys commit");

    let mut reader = driver(&pd, &runtime);
    assert_eq!(reader.get(&k("a")).unwrap(), Some(b"1".to_vec()));
    assert_eq!(reader.get(&k("c")).unwrap(), Some(b"3".to_vec()));
    reader.rollback().unwrap();
}

#[test]
fn pessimistic_locks_are_acquired_at_statement_time() {
    let runtime = runtime();
    let pd = mock_store();

    let mut seed = driver(&pd, &runtime);
    seed.set(k("row"), b"v1".to_vec()).unwrap();
    seed.commit().unwrap();

    let timestamp = runtime.block_on(pd.clone().get_timestamp()).unwrap();
    let pessimistic = Transaction::new(
        timestamp,
        pd.clone(),
        TransactionOptions::new_pessimistic(),
        Keyspace::Disable,
    );
    let mut txn = TikvTransactionDriver::new(pessimistic, runtime.clone());

    // Statement-time lock acquisition, then a write under that lock.
    txn.lock_keys(&[k("row")]).unwrap();
    txn.set(k("row"), b"v2".to_vec()).unwrap();
    txn.commit().expect("pessimistic commit succeeds");

    let mut reader = driver(&pd, &runtime);
    assert_eq!(reader.get(&k("row")).unwrap(), Some(b"v2".to_vec()));
    reader.rollback().unwrap();
}

/// Source SQL operations set flags on MemDB; the client alone lowers wire mutations.
#[test]
fn sql_mutation_assertions_reach_the_authoritative_memdb() {
    use tidb_txnkv::transaction::BufferMutation as Mutation;
    use tidb_txnkv::AssertionState;
    let runtime = runtime();
    let pd = mock_store();
    let mut txn = driver(&pd, &runtime);
    let cases = [
        (
            Mutation::set_with_flags(
                b"lazy".to_vec(),
                b"v".to_vec(),
                true,
                tidb_txnkv::AssertionOp::AssertUnknown,
            )
            .unwrap(),
            AssertionState::Unknown,
            true,
        ),
        (
            Mutation::set_with_flags(
                b"checked".to_vec(),
                b"v".to_vec(),
                false,
                tidb_txnkv::AssertionOp::AssertNotExist,
            )
            .unwrap(),
            AssertionState::NotExists,
            false,
        ),
        (
            Mutation::set_with_flags(
                b"insert".to_vec(),
                b"v".to_vec(),
                true,
                tidb_txnkv::AssertionOp::AssertNotExist,
            )
            .unwrap(),
            AssertionState::NotExists,
            true,
        ),
        (
            Mutation::put_existing(b"put".to_vec(), b"v".to_vec()).unwrap(),
            AssertionState::Exists,
            false,
        ),
        (
            Mutation::delete_existing(b"delete".to_vec()).unwrap(),
            AssertionState::Exists,
            false,
        ),
        (
            Mutation::set_with_flags(
                b"unique".to_vec(),
                b"v".to_vec(),
                true,
                tidb_txnkv::AssertionOp::AssertNotExist,
            )
            .unwrap(),
            AssertionState::NotExists,
            true,
        ),
        (
            Mutation::set(b"index".to_vec(), b"v".to_vec()).unwrap(),
            AssertionState::Unset,
            false,
        ),
        (
            Mutation::delete(b"index_delete".to_vec()).unwrap(),
            AssertionState::Unset,
            false,
        ),
        (
            Mutation::set(b"system".to_vec(), b"v".to_vec()).unwrap(),
            AssertionState::Unset,
            false,
        ),
        (
            Mutation::delete(b"system_delete".to_vec()).unwrap(),
            AssertionState::Unset,
            false,
        ),
    ];
    for (mutation, assertion, presumed) in cases {
        txn.stage_mutation(&mutation).unwrap();
        let key = Key::from(mutation.key().to_vec());
        let flags = txn.get_flags(&key).unwrap();
        assert_eq!(flags.assertion(), assertion, "{mutation:?}");
        assert_eq!(flags.has_presume_key_not_exists(), presumed, "{mutation:?}");
        assert_eq!(txn.staged_value(&key).as_deref(), Some(mutation.value()));
    }
    txn.stage_mutation(&Mutation::put_existing(b"insert".to_vec(), b"updated".to_vec()).unwrap())
        .unwrap();
    assert_eq!(
        txn.get_flags(&k("insert")).unwrap().assertion(),
        AssertionState::NotExists,
        "first assertion wins across statements"
    );
    txn.rollback().unwrap();
}

#[test]
fn deleting_a_lazy_insert_preserves_its_constraint_check() {
    use tidb_txnkv::transaction::{BufferMutation, OptimisticCommitOutcome, TransactionCause};
    let runtime = runtime();
    let pd = mock_store();
    let mut seed = driver(&pd, &runtime);
    seed.set(k("existing"), b"original".to_vec()).unwrap();
    seed.commit().unwrap();
    let mut txn = driver(&pd, &runtime);
    txn.stage_mutation(
        &BufferMutation::set_with_flags(
            b"existing".to_vec(),
            b"replacement".to_vec(),
            true,
            tidb_txnkv::AssertionOp::AssertNotExist,
        )
        .unwrap(),
    )
    .unwrap();
    txn.stage_mutation(&BufferMutation::delete_existing(b"existing".to_vec()).unwrap())
        .unwrap();
    assert!(txn
        .get_flags(&k("existing"))
        .unwrap()
        .has_presume_key_not_exists());
    let outcome = txn.commit_staged().unwrap();
    assert!(
        matches!(outcome, OptimisticCommitOutcome::RolledBack(ref result)
        if matches!(result.cause, TransactionCause::AlreadyExists { .. }))
    );
    let mut read = driver(&pd, &runtime);
    assert_eq!(
        read.get(&k("existing")).unwrap(),
        Some(b"original".to_vec())
    );
    read.rollback().unwrap();
}

#[test]
fn strict_assertion_failures_survive_the_native_commit_boundary() {
    use tidb_txnkv::transaction::{OptimisticCommitOutcome, TransactionCause};
    use tidb_txnkv::AssertionOp;
    use tikv_client::proto::kvrpcpb::{Assertion, AssertionLevel};

    let runtime = runtime();
    let pd = mock_store();
    let mut seed = driver(&pd, &runtime);
    let seed_start_ts = seed.start_ts();
    seed.set(k("existing"), b"old".to_vec()).unwrap();
    let seed_commit_ts = seed.commit().unwrap().unwrap();

    for (key, operation, assertion) in [
        ("existing", AssertionOp::AssertNotExist, Assertion::NotExist),
        ("missing", AssertionOp::AssertExist, Assertion::Exist),
    ] {
        let mut txn = driver(&pd, &runtime);
        txn.transaction_mut()
            .inner_mut()
            .set_assertion_level(AssertionLevel::Strict);
        let start_ts = txn.start_ts();
        txn.set(k(key), b"new".to_vec()).unwrap();
        txn.update_assertion_flags(&k(key), operation);
        let OptimisticCommitOutcome::RolledBack(result) = txn.commit_staged().unwrap() else {
            panic!("an invalid assertion must refuse the commit");
        };
        let TransactionCause::AssertionFailed {
            key: failed_key,
            assertion: failed_assertion,
            start_ts: failed_start_ts,
            existing_start_ts,
            existing_commit_ts,
            ..
        } = result.cause
        else {
            panic!("assertion identity lost: {:?}", result.cause);
        };
        assert_eq!(failed_key, key.as_bytes());
        assert_eq!(failed_assertion, assertion as i32);
        assert_eq!(failed_start_ts, start_ts);
        let expected_existing = if key == "existing" {
            (seed_start_ts, seed_commit_ts)
        } else {
            (0, 0)
        };
        assert_eq!((existing_start_ts, existing_commit_ts), expected_existing);
    }
    let mut reader = driver(&pd, &runtime);
    assert_eq!(reader.get(&k("existing")).unwrap(), Some(b"old".to_vec()));
    assert_eq!(reader.get(&k("missing")).unwrap(), None);
    reader.rollback().unwrap();
}

/// Go `zzprobe/o15_named_txn.TestNamedKeyspaceDuplicateKey`: lazy uniqueness
/// errors retain the logical key after API V2 response decoding.
#[test]
fn test_named_keyspace_duplicate_key() {
    use tidb_txnkv::transaction::{OptimisticCommitOutcome, TransactionCause};
    let runtime = runtime();
    let pd = mock_store();
    let begin_named = || {
        let timestamp = runtime.block_on(pd.clone().get_timestamp()).unwrap();
        TikvTransactionDriver::new(
            Transaction::new(
                timestamp,
                pd.clone(),
                TransactionOptions::new_optimistic(),
                Keyspace::try_enable(7).unwrap(),
            ),
            runtime.clone(),
        )
    };
    let mut seed = begin_named();
    seed.set(k("occupied"), b"existing".to_vec()).unwrap();
    seed.commit().unwrap();
    let mut txn = begin_named();
    txn.set_with_flags(
        k("occupied"),
        b"conflict".to_vec(),
        &[FlagsOp::SetPresumeKeyNotExists],
    )
    .unwrap();
    assert!(
        matches!(txn.commit_staged().unwrap(), OptimisticCommitOutcome::RolledBack(result) if matches!(result.cause, TransactionCause::AlreadyExists { .. }))
    );
}

/// Go `zzprobe/o15_named_txn.TestNamedKeyspaceCommitTSExpired`: a decoded
/// primary-key error allocates another commit timestamp and retries.
#[test]
fn test_named_keyspace_commit_ts_expired() {
    use std::any::Any;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tikv_client::proto::kvrpcpb;
    let runtime = runtime();
    for keyspace in [Keyspace::Disable, Keyspace::try_enable(7).unwrap()] {
        let commits = Arc::new(AtomicUsize::new(0));
        let captured = commits.clone();
        let pd = Arc::new(tikv_client::mock::MockPdClient::new(
            tikv_client::mock::MockKvClient::with_dispatch_hook(move |request| {
                if request.is::<kvrpcpb::PrewriteRequest>() {
                    return Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>);
                }
                if let Some(request) = request.downcast_ref::<kvrpcpb::CommitRequest>() {
                    let error = if captured.fetch_add(1, Ordering::SeqCst) == 0 {
                        Some(kvrpcpb::KeyError {
                            commit_ts_expired: Some(kvrpcpb::CommitTsExpired {
                                start_ts: request.start_version,
                                attempted_commit_ts: request.commit_version,
                                min_commit_ts: request.commit_version + 1,
                                key: request.keys[0].clone(),
                            }),
                            ..Default::default()
                        })
                    } else {
                        None
                    };
                    return Ok(Box::new(kvrpcpb::CommitResponse {
                        error: error.map(Box::new),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if request.is::<kvrpcpb::BatchRollbackRequest>() {
                    return Ok(Box::<kvrpcpb::BatchRollbackResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected transaction request");
            }),
        ));
        runtime.block_on(async {
            let mut txn = Transaction::new(
                tikv_client::Timestamp::default(),
                pd,
                TransactionOptions::new_optimistic(),
                keyspace,
            );
            txn.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
            txn.commit().await.unwrap();
        });
        assert_eq!(commits.load(Ordering::SeqCst), 2);
    }
}

/// Go client-go `TestResolveLocksWithOptsBacksOffOnlyForRead`
/// (`backoffOnLockHintsInRequest`): a read whose lock was in the request's
/// resolved or committed hints backs off once before resolving it; a write
/// never does.
#[test]
fn test_resolve_locks_with_opts_backs_off_only_for_read() {
    use std::any::Any;
    use tikv_client::proto::kvrpcpb;
    use tikv_client::txnkv::txnlock::LockHintsInRequest;
    let runtime = runtime();
    let lock = kvrpcpb::LockInfo {
        key: b"lock-key".to_vec(),
        primary_lock: b"lock-key".to_vec(),
        lock_version: 42,
        lock_ttl: 1,
        txn_size: 1,
        lock_type: kvrpcpb::Op::Put as i32,
        ..Default::default()
    };
    let tests = [
        ("write-resolved-hint", false, LockHintsInRequest::new(&[42], &[]), 0),
        ("write-committed-hint", false, LockHintsInRequest::new(&[], &[42]), 0),
        ("read-no-hints", true, LockHintsInRequest::default(), 0),
        ("read-unrelated-hints", true, LockHintsInRequest::new(&[43], &[44]), 0),
        ("read-resolved-hint", true, LockHintsInRequest::new(&[42], &[]), 1),
        ("read-committed-hint", true, LockHintsInRequest::new(&[], &[42]), 1),
    ];
    for (name, for_read, lock_hints_in_request, backoffs) in tests {
        // Go's mocktikv answers the lock's owner as rolled back.
        let pd = Arc::new(tikv_client::mock::MockPdClient::new(
            tikv_client::mock::MockKvClient::with_dispatch_hook(move |request| {
                if request.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::<kvrpcpb::CheckTxnStatusResponse>::default() as Box<dyn Any>);
                }
                if request.is::<kvrpcpb::ResolveLockRequest>() {
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected lock resolver request");
            }),
        ));
        let lock = lock.clone();
        let times = runtime.block_on(async {
            let mut context = tikv_client::transaction::ResolveLocksContext::default();
            context.set_async_resolve_pool_size(0);
            let resolver = tikv_client::transaction::LockResolver::new(context.clone());
            let bo = Arc::new(tokio::sync::Mutex::new(
                tikv_client::retry::RetryBackoffer::new(
                    tikv_client::async_util::Cancellation::default(),
                    1000,
                ),
            ));
            resolver
                .resolve_locks_with_opts(
                    pd,
                    Keyspace::Disable,
                    None,
                    Arc::clone(&bo),
                    tikv_client::txnkv::txnlock::ResolveLocksOptions {
                        caller_start_ts: u64::MAX,
                        locks: vec![lock],
                        for_read,
                        lock_hints_in_request,
                        ..Default::default()
                    },
                )
                .await
                .unwrap_or_else(|error| panic!("{name}: {error:?}"));
            context.close().await;
            let times = bo.lock().await.times_by_type().get("txnLockFast").copied();
            times
        });
        assert_eq!(times.unwrap_or(0), backoffs, "{name}");
    }
}

/// Go client-go `TestLockResolverCache`: a cache hit reuses the async primary
/// without checking secondaries again. API V2 still encodes every ResolveLock key.
#[test]
fn test_lock_resolver_cache() {
    use std::{any::Any, sync::Mutex};
    use tikv_client::{
        proto::kvrpcpb,
        request::{ApiV2Codec, KeyMode},
    };
    let runtime = runtime();
    let codec = ApiV2Codec::new(KeyMode::Txn, 7).unwrap();
    for (commit_version, for_read) in [(0, false), (10, false), (0, true), (10, true)] {
        let resolved = Arc::new(Mutex::new(Vec::new()));
        let requests = resolved.clone();
        let pd = Arc::new(tikv_client::mock::MockPdClient::new(
            tikv_client::mock::MockKvClient::with_dispatch_hook(move |request| {
                let request = request
                    .downcast_ref::<kvrpcpb::ResolveLockRequest>()
                    .expect("cached status needs neither CheckTxnStatus nor CheckSecondaryLocks");
                requests.lock().unwrap().push(request.keys.clone());
                assert_eq!(request.commit_version, commit_version);
                Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>)
            }),
        ));
        runtime.block_on(async {
            let mut context = tikv_client::transaction::ResolveLocksContext::default();
            context.set_async_resolve_pool_size(0);
            context
                .save_resolved(
                    1,
                    Arc::new(tikv_client::transaction::TransactionStatus::from(
                        kvrpcpb::CheckTxnStatusResponse {
                            commit_version,
                            lock_info: Some(kvrpcpb::LockInfo {
                                key: b"k1".to_vec(),
                                primary_lock: b"k1".to_vec(),
                                lock_version: 1,
                                use_async_commit: true,
                                min_commit_ts: 2,
                                secondaries: vec![b"k2".to_vec()],
                                ..Default::default()
                            }),
                            ..Default::default()
                        },
                    )),
                )
                .await;
            let resolver = tikv_client::transaction::LockResolver::new(context.clone());
            let retry = Arc::new(tokio::sync::Mutex::new(
                tikv_client::retry::RetryBackoffer::new(
                    tikv_client::async_util::Cancellation::default(),
                    1000,
                ),
            ));
            resolver
                .resolve_locks_with_opts(
                    pd,
                    Keyspace::try_enable(7).unwrap(),
                    Some("tenant"),
                    retry,
                    tikv_client::txnkv::txnlock::ResolveLocksOptions {
                        caller_start_ts: 5,
                        for_read,
                        locks: vec![kvrpcpb::LockInfo {
                            key: b"k2".to_vec(),
                            primary_lock: b"k1".to_vec(),
                            lock_version: 1,
                            use_async_commit: true,
                            min_commit_ts: 2,
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            context.close().await;
        });
        assert_eq!(
            *resolved.lock().unwrap(),
            [vec![codec.encode_key(b"k2"), codec.encode_key(b"k1")]]
        );
    }
}
