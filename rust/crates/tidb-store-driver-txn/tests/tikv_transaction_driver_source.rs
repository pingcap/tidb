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

use tidb_store_driver_txn::transaction::client::TikvTxn;
use tidb_kv::{FlagsOp, Key};

fn runtime() -> Arc<tokio::runtime::Runtime> {
    Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("runtime builds"),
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
) -> Box<TikvTxn<MockPdClient>> {
    txn_on(pd, runtime, begin(pd, runtime))
}

/// Go `NewTiKVTxn` over a client transaction on `pd`'s store.
fn txn_on(
    pd: &Arc<MockPdClient>,
    runtime: &Arc<tokio::runtime::Runtime>,
    transaction: Transaction<MockPdClient>,
) -> Box<TikvTxn<MockPdClient>> {
    let store = runtime
        .block_on(tikv_client::tikv::KvStore::new_with_pd_client(
            pd.clone(),
            Arc::new(tikv_client::tikv::MockSafePointKv::new()),
            tikv_client::Config::default(),
        ))
        .expect("a store over the mock PD");
    TikvTxn::new_tikv_txn(&std::sync::Arc::new(tidb_kv::driver::tikv_store::TikvStore::new(runtime.clone(), store)), transaction, 0)
}


fn call() -> tidb_gocontext::Context {
    tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), std::time::Duration::from_secs(5)).0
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
    seed.kv_commit().unwrap();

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

    let commit_ts = txn.kv_commit().expect("2PC commits the staged buffer");
    assert!(commit_ts.is_some());

    // A fresh transaction observes exactly the surviving statements.
    let mut reader = driver(&pd, &runtime);
    assert_eq!(reader.get(&k("fresh")).unwrap(), Some(b"v1".to_vec()));
    assert_eq!(reader.get(&k("seeded")).unwrap(), Some(b"new".to_vec()));
    assert_eq!(reader.get(&k("aborted")).unwrap(), None);
    assert_eq!(reader.get(&k("victim")).unwrap(), None);
    reader.kv_rollback().unwrap();
}

#[test]
fn union_reads_overlay_the_buffer_on_the_transaction_snapshot() {
    let runtime = runtime();
    let pd = mock_store();

    let mut seed = driver(&pd, &runtime);
    seed.set(k("base"), b"committed".to_vec()).unwrap();
    seed.kv_commit().unwrap();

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

    txn.kv_rollback().unwrap();
}

#[test]
fn presume_key_not_exists_maps_to_insert_semantics() {
    let runtime = runtime();
    let pd = mock_store();

    let mut seed = driver(&pd, &runtime);
    seed.set(k("occupied"), b"existing".to_vec()).unwrap();
    seed.kv_commit().unwrap();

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
    let conflict = conflicting.kv_commit();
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
    inserting.kv_commit().expect("insert on a free key commits");

    let mut reader = driver(&pd, &runtime);
    assert_eq!(
        reader.get(&k("occupied")).unwrap(),
        Some(b"existing".to_vec())
    );
    assert_eq!(reader.get(&k("free")).unwrap(), Some(b"inserted".to_vec()));
    reader.kv_rollback().unwrap();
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

    txn.kv_commit().expect("the staged keys commit");

    let mut reader = driver(&pd, &runtime);
    assert_eq!(reader.get(&k("a")).unwrap(), Some(b"1".to_vec()));
    assert_eq!(reader.get(&k("c")).unwrap(), Some(b"3".to_vec()));
    reader.kv_rollback().unwrap();
}

#[test]
fn pessimistic_locks_are_acquired_at_statement_time() {
    let runtime = runtime();
    let pd = mock_store();

    let mut seed = driver(&pd, &runtime);
    seed.set(k("row"), b"v1".to_vec()).unwrap();
    seed.kv_commit().unwrap();

    let timestamp = runtime.block_on(pd.clone().get_timestamp()).unwrap();
    let pessimistic = Transaction::new(
        timestamp,
        pd.clone(),
        TransactionOptions::new_pessimistic(),
        Keyspace::Disable,
    );
    let mut txn = txn_on(&pd, &runtime, pessimistic);

    // Statement-time lock acquisition, then a write under that lock.
    txn.lock_keys(
        &mut tikv_client::kv::LockContext::new(txn.start_ts(), i64::MAX, std::time::SystemTime::now()),
        &[k("row")].map(|key| key.as_bytes().to_vec()),
    ).unwrap();
    txn.set(k("row"), b"v2".to_vec()).unwrap();
    txn.kv_commit().expect("pessimistic commit succeeds");

    let mut reader = driver(&pd, &runtime);
    assert_eq!(reader.get(&k("row")).unwrap(), Some(b"v2".to_vec()));
    reader.kv_rollback().unwrap();
}

/// Source SQL operations set flags on MemDB; the client alone lowers wire mutations.
#[test]
fn sql_mutation_assertions_reach_the_authoritative_memdb() {
    use tidb_kv::transaction::BufferMutation as Mutation;
    use tidb_kv::AssertionState;
    let runtime = runtime();
    let pd = mock_store();
    let mut txn = driver(&pd, &runtime);
    let cases = [
        (
            Mutation::set_with_flags(
                b"lazy".to_vec(),
                b"v".to_vec(),
                true,
                tidb_kv::AssertionOp::AssertUnknown,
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
                tidb_kv::AssertionOp::AssertNotExist,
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
                tidb_kv::AssertionOp::AssertNotExist,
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
                tidb_kv::AssertionOp::AssertNotExist,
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
    txn.kv_rollback().unwrap();
}

/// client-go's optimistic `LockKeys`: a key a transaction locks without
/// writing it conflicts with another transaction's write of it, as a DDL
/// backfill needs of the rows it copies.
#[test]
fn a_lock_only_key_conflicts_with_a_concurrent_write() {
    use tidb_kv::transaction::BufferMutation;
    let runtime = runtime();
    let pd = mock_store();
    let mut seed = driver(&pd, &runtime);
    seed.set(k("row"), b"v1".to_vec()).unwrap();
    seed.kv_commit().unwrap();
    for (other_writes, conflicts) in [(false, false), (true, true)] {
        let mut backfill = driver(&pd, &runtime);
        backfill.stage_mutation(&BufferMutation::lock_only(b"row".to_vec()).unwrap()).unwrap();
        backfill.set(k("copy"), b"v1".to_vec()).unwrap();
        if other_writes {
            let mut writer = driver(&pd, &runtime);
            writer.set(k("row"), b"v2".to_vec()).unwrap();
            writer.kv_commit().unwrap();
        }
        let committed = backfill.kv_commit();
        assert_eq!(committed.is_err(), conflicts, "{committed:?}");
    }
}

#[test]
fn deleting_a_lazy_insert_preserves_its_constraint_check() {
    use tidb_kv::transaction::BufferMutation;
    let runtime = runtime();
    let pd = mock_store();
    let mut seed = driver(&pd, &runtime);
    seed.set(k("existing"), b"original".to_vec()).unwrap();
    seed.kv_commit().unwrap();
    let mut txn = driver(&pd, &runtime);
    txn.stage_mutation(
        &BufferMutation::set_with_flags(
            b"existing".to_vec(),
            b"replacement".to_vec(),
            true,
            tidb_kv::AssertionOp::AssertNotExist,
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
    // Go `tikvTxn.Commit`'s `extractKeyExistsErr`.
    let error = txn.commit(&call()).unwrap_err();
    assert!(tidb_kv::ERR_KEY_EXISTS.equal(Some(&*error)), "{error}");
    let mut read = driver(&pd, &runtime);
    assert_eq!(
        read.get(&k("existing")).unwrap(),
        Some(b"original".to_vec())
    );
    read.kv_rollback().unwrap();
}

#[test]
fn strict_assertion_failures_survive_the_native_commit_boundary() {
    use tidb_kv::AssertionOp;
    use tikv_client::proto::kvrpcpb::{Assertion, AssertionLevel};

    let runtime = runtime();
    let pd = mock_store();
    let mut seed = driver(&pd, &runtime);
    let seed_start_ts = seed.start_ts();
    seed.set(k("existing"), b"old".to_vec()).unwrap();
    let seed_commit_ts = seed.kv_commit().unwrap().unwrap();

    for (key, operation, assertion) in [
        ("existing", AssertionOp::AssertNotExist, Assertion::NotExist),
        ("missing", AssertionOp::AssertExist, Assertion::Exist),
    ] {
        let mut txn = driver(&pd, &runtime);
        txn.kv_txn.inner_mut()
            .set_assertion_level(AssertionLevel::Strict);
        let start_ts = txn.start_ts();
        txn.set(k(key), b"new".to_vec()).unwrap();
        txn.update_assertion_flags(&k(key), operation);
        let error = txn
            .commit(&call())
            .expect_err("an invalid assertion must refuse the commit");
        // Go `errors.As(err, &tikverr.ErrAssertionFailed)`.
        let failed = tikv_client::error::chain(&*error)
            .find_map(|e| e.downcast_ref::<tikv_client::error::AssertionFailedError>())
            .unwrap_or_else(|| panic!("assertion identity lost: {error}"))
            .assertion_failed
            .clone();
        let (existing_start_ts, existing_commit_ts) = (failed.existing_start_ts, failed.existing_commit_ts);
        assert_eq!(failed.key, key.as_bytes());
        assert_eq!(failed.assertion, assertion as i32);
        assert_eq!(failed.start_ts, start_ts);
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
    reader.kv_rollback().unwrap();
}

/// Go `zzprobe/o15_named_txn.TestNamedKeyspaceDuplicateKey`: lazy uniqueness
/// errors retain the logical key after API V2 response decoding.
#[test]
fn test_named_keyspace_duplicate_key() {
    let runtime = runtime();
    let pd = mock_store();
    let begin_named = || {
        let timestamp = runtime.block_on(pd.clone().get_timestamp()).unwrap();
        txn_on(&pd, &runtime, Transaction::new(
                timestamp,
                pd.clone(),
                TransactionOptions::new_optimistic(),
                Keyspace::try_enable(7).unwrap(),
            ))
    };
    let mut seed = begin_named();
    seed.set(k("occupied"), b"existing".to_vec()).unwrap();
    seed.kv_commit().unwrap();
    let mut txn = begin_named();
    txn.set_with_flags(
        k("occupied"),
        b"conflict".to_vec(),
        &[FlagsOp::SetPresumeKeyNotExists],
    )
    .unwrap();
    // Go `extractKeyExistsErr` names the logical key (no keyspace prefix):
    // `genKeyExistsError` of a key outside the table space.
    let error = txn.commit(&call()).unwrap_err();
    assert!(tidb_kv::ERR_KEY_EXISTS.equal(Some(&*error)), "{error}");
    assert_eq!(error.to_string(), "[kv:1062]Duplicate entry '6f63637570696564' for key 'UNKNOWN'");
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

/// Go client-go `TestLockResolverCache`: a cache hit reuses the async primary
/// without checking secondaries again. API V2 still encodes every ResolveLock key.
#[test]
fn test_lock_resolver_cache() {
    use std::any::Any;
    use tidb_goruntime::sync::Mutex;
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
                    Arc::new(tikv_client::transaction::TxnStatus::from(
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
