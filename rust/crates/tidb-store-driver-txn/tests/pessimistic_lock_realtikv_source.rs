// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Real-TiKV proof that two transactions serialize on one pessimistic lock.
//!
//! The scripted suite proves how the client reacts to TiKV's answers. Only a
//! real cluster proves the answers themselves: that TiKV actually withholds a
//! contended key from a second transaction until the first releases it, and
//! that the released key is then immediately lockable.

use crate::realtikv_fixture::CommitMutations;
use std::time::Duration;

use tidb_kv::transaction::{BufferMutation, LockWaitTime};
use tidb_store_driver_txn::transaction::RealOptimisticTransactionOpener;

const RPC_TIMEOUT: Duration = Duration::from_secs(20);
/// Distinct per-run prefix so a reused cluster cannot leak state between runs.
const CONTENDED_KEY: &[u8] = b"pessimistic-lock-proof-contended";
const UNCONTENDED_KEY: &[u8] = b"pessimistic-lock-proof-uncontended";
/// Key the fair-locking proof contends on, distinct from every other one here.
const FAIR_LOCK_KEY: &[u8] = b"pessimistic-lock-proof-fair-locking";

fn call() -> tidb_gocontext::Context {
    tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), RPC_TIMEOUT).0
}

/// Go `txn.LockKeys(ctx, kv.NewLockCtx(forUpdateTS, wait, now), keys)`.
fn lock_keys<S: tikv_client::PdClient>(
    transaction: &mut tidb_store_driver_txn::transaction::TikvTxn<S>,
    keys: &[Vec<u8>],
    wait: LockWaitTime,
    call: &tidb_gocontext::Context,
) -> Result<tidb_kv::transaction::AcquiredLocks, Box<dyn std::error::Error + Send + Sync>> {
    let mut lock_ctx = tidb_kv::LockCtx::new(
        transaction.for_update_ts(),
        wait.lock_wait_time(),
        std::time::SystemTime::now(),
    );
    transaction.lock_keys_in_statement(&mut lock_ctx, keys, call)
}

/// Go `onTxnActiveFunc`: a pessimistic session's transaction is set to
/// pessimistic mode as it activates.
fn pessimistic<S: tikv_client::PdClient>(
    mut transaction: tidb_store_driver_txn::transaction::TikvTxn<S>,
) -> tidb_store_driver_txn::transaction::TikvTxn<S> {
    transaction.set_pessimistic(true);
    transaction
}

#[test]
#[ignore = "requires run-realtikv-pessimistic-lock.sh"]
fn two_transactions_serialize_on_one_real_pessimistic_lock() {
    let pd_address = std::env::var("PESSIMISTIC_LOCK_PD_ADDR")
        .expect("runner must provide PESSIMISTIC_LOCK_PD_ADDR");
    let store = crate::realtikv_fixture::connect(&pd_address);
    let cluster_id = store.cluster_id();
    assert_ne!(cluster_id, 0);
    let opener =
        RealOptimisticTransactionOpener::from_process_capabilities(store.clone(), RPC_TIMEOUT)
            .expect("derive transaction opener without starting another authority");

    // Holder locks the contended key at its own for_update_ts.
    let mut holder = opener
        .begin()
        .map(pessimistic)
        .expect("open the holding pessimistic transaction");
    let held = lock_keys(
        &mut holder,
        &[CONTENDED_KEY.to_vec()],
        LockWaitTime::AlwaysWait,
        &call(),
    )
    .expect("an uncontended key is lockable");
    assert!(holder.locked_keys().contains(&CONTENDED_KEY.to_vec()));
    println!(
        "pessimistic_lock_realtikv phase=held start_ts={} for_update_ts={}",
        holder.start_ts(),
        held.for_update_ts
    );

    // A second transaction must not be able to take the same key. `NOWAIT`
    // makes TiKV answer rather than queue, so the proof needs no timing
    // assumption: the failure itself is the evidence the lock is real.
    let mut waiter = opener
        .begin()
        .map(pessimistic)
        .expect("open the blocked pessimistic transaction");
    assert_ne!(waiter.start_ts(), holder.start_ts());
    let blocked = lock_keys(
        &mut waiter,
        &[CONTENDED_KEY.to_vec()],
        LockWaitTime::NoWait,
        &call(),
    )
    .expect_err("a key locked by a live transaction cannot be taken");
    // Go `ToTiDBErr`'s `ErrLockAcquireFailAndNoWaitSet`, which costs the
    // statement, not the transaction.
    assert!(
        tidb_kv::tikv_errors::ERR_LOCK_ACQUIRE_FAIL_AND_NO_WAIT_SET.equal(Some(&*blocked)),
        "expected a NOWAIT lock failure from real TiKV, got {blocked}"
    );
    assert_eq!(
        tidb_store_driver_error::pessimistic_lock_error::lock_error_action(&*blocked),
        tidb_store_driver_error::pessimistic_lock_error::LockErrorAction::StatementError,
        "contention must cost the statement, not the transaction"
    );
    assert!(
        waiter.locked_keys().is_empty(),
        "a refused lock must not be claimed at Prewrite"
    );
    println!(
        "pessimistic_lock_realtikv phase=blocked waiter_start_ts={} blocker_start_ts={}",
        waiter.start_ts(),
        holder.start_ts()
    );

    // A key the holder never touched stays available: the lock is on the key,
    // not on the region or the store.
    lock_keys(
        &mut waiter,
        &[UNCONTENDED_KEY.to_vec()],
        LockWaitTime::NoWait,
        &call(),
    )
    .expect("an untouched key is unaffected by the contended one");

    // The client's own TTL manager must keep the primary alive past its
    // initial twenty-second lease; no TiDB-side heartbeat task participates.
    std::thread::sleep(Duration::from_secs(21));
    let still_blocked = lock_keys(
        &mut waiter,
        &[CONTENDED_KEY.to_vec()],
        LockWaitTime::NoWait,
        &call(),
    )
    .expect_err("the holder's lock outlives its first lease");
    assert!(
        tidb_kv::tikv_errors::ERR_LOCK_ACQUIRE_FAIL_AND_NO_WAIT_SET.equal(Some(&*still_blocked))
    );

    // The holder commits through the shared two-phase engine, which releases
    // the pessimistic lock by turning it into a committed version.
    let outcome_start_ts = holder.start_ts();
    let outcome = holder
        .commit_mutations(
            // The playground starts empty, so the locked row is genuinely new
            // and carries the not-exists assertion an INSERT would.
            vec![BufferMutation::set_with_flags(
                CONTENDED_KEY.to_vec(),
                b"held".to_vec(),
                true,
                tidb_kv::AssertionOp::AssertNotExist,
            )
            .unwrap()],
            &call(),
        )
        .expect("the holder commits");
    let commit_ts = outcome;
    assert!(commit_ts > outcome_start_ts);
    println!("pessimistic_lock_realtikv phase=released commit_ts={commit_ts}");

    // The waiter's original for_update_ts predates the holder's commit, so
    // taking the key now must first advance to a statement timestamp that can
    // see the new version. This is the whole point of statement-level retry.
    let statement_ts = store
        .block_on(store.store().current_timestamp())
        .expect("a retried statement gets a newer timestamp");
    let statement_ts = tikv_client::TimestampExt::version(&statement_ts);
    waiter
        .set_for_update_ts(statement_ts)
        .expect("the timestamp advances");
    assert!(statement_ts > commit_ts);
    let acquired = lock_keys(
        &mut waiter,
        &[CONTENDED_KEY.to_vec()],
        LockWaitTime::AlwaysWait,
        &call(),
    )
    .expect("the released key is lockable by the waiter");
    assert_eq!(acquired.for_update_ts, statement_ts);
    assert!(waiter.locked_keys().contains(&CONTENDED_KEY.to_vec()));

    // Releasing without committing must leave nothing behind for the next run.
    waiter
        .rollback_statement_and_txn(&call())
        .expect("the waiter releases every lock it holds");

    println!(
        "pessimistic_lock_realtikv status=passed cluster_id={cluster_id} \
         holder_commit_ts={commit_ts} waiter_for_update_ts={statement_ts} \
         contended_key={} ",
        String::from_utf8_lossy(CONTENDED_KEY)
    );
}

/// Real-TiKV proof that fair locking grants a lock despite a newer commit.
///
/// The scripted suite proves the client reads `LockResultLockedWithConflict`
/// correctly. Only a real cluster proves TiKV produces it: that a
/// `WakeUpModeForceLock` request whose `for_update_ts` predates a committed
/// version comes back with the lock *taken*, at that version's commit
/// timestamp, instead of the write conflict Normal mode would report.
#[test]
#[ignore = "requires run-realtikv-pessimistic-lock.sh"]
fn fair_locking_takes_the_lock_despite_a_newer_committed_version() {
    let pd_address = std::env::var("PESSIMISTIC_LOCK_PD_ADDR")
        .expect("runner must provide PESSIMISTIC_LOCK_PD_ADDR");
    let store = crate::realtikv_fixture::connect(&pd_address);
    let cluster_id = store.cluster_id();
    let opener = RealOptimisticTransactionOpener::from_process_capabilities(store, RPC_TIMEOUT)
        .expect("derive transaction opener without starting another authority");

    // The fair-locking reader opens first, so its `for_update_ts` is older than
    // the commit that is about to land. That ordering is what makes TiKV take
    // the ForceLock branch at all.
    let mut reader = opener
        .begin()
        .map(pessimistic)
        .expect("open the fair-locking pessimistic transaction");
    reader.set_fair_locking(true);
    let reader_for_update_ts = reader.for_update_ts();

    // A second transaction commits a new version of the very key the reader is
    // about to lock.
    let writer = opener
        .begin()
        .expect("open the writing optimistic transaction");
    let outcome = writer
        .commit_mutations(
            vec![BufferMutation::set_with_flags(
                FAIR_LOCK_KEY.to_vec(),
                b"newer".to_vec(),
                true,
                tidb_kv::AssertionOp::AssertNotExist,
            )
            .unwrap()],
            &call(),
        )
        .expect("the writer commits");
    let commit_ts = outcome;
    assert!(commit_ts > reader_for_update_ts);
    println!(
        "fair_locking_realtikv phase=newer_version_committed commit_ts={commit_ts} \
         reader_for_update_ts={reader_for_update_ts}"
    );

    // One key, fair locking armed: this is exactly the shape that goes out in
    // WakeUpModeForceLock.
    // Go `tikvTxn.LockKeys`: the lock stands, and
    // `generateWriteConflictForLockedWithConflict` reports it as a write
    // conflict at the conflicting version's commit timestamp.
    let error = lock_keys(
        &mut reader,
        &[FAIR_LOCK_KEY.to_vec()],
        LockWaitTime::NoWait,
        &call(),
    )
    .expect_err("a locked-with-conflict grant is Go's write conflict");
    let message = error.to_string();
    assert!(
        tidb_kv::ERR_WRITE_CONFLICT.equal(Some(error.as_ref())),
        "{message}"
    );
    assert!(
        message.contains(&format!("conflictCommitTS={commit_ts}"))
            && message.contains("reason=LockedWithConflict"),
        "{message}"
    );
    assert!(
        reader.locked_keys().contains(&FAIR_LOCK_KEY.to_vec()),
        "the lock stands"
    );
    assert_eq!(
        reader.for_update_ts(),
        reader_for_update_ts,
        "the lock does not move the statement's timestamp; the retry allocates its own"
    );
    assert_eq!(reader.max_locked_with_conflict_ts(), commit_ts);
    println!(
        "fair_locking_realtikv phase=locked_with_conflict locked_ts={commit_ts} \
         requested_for_update_ts={reader_for_update_ts}"
    );

    // The lock really exists at the higher timestamp: releasing it at the
    // requested `for_update_ts` would silently leave it behind, so a NOWAIT
    // attempt by a third transaction after the rollback is the proof it went.
    reader
        .rollback_statement_and_txn(&call())
        .expect("the fair lock is released at the timestamp it really carries");
    let mut prober = opener
        .begin()
        .map(pessimistic)
        .expect("open the probing pessimistic transaction");
    lock_keys(
        &mut prober,
        &[FAIR_LOCK_KEY.to_vec()],
        LockWaitTime::NoWait,
        &call(),
    )
    .expect("a released fair lock leaves the key immediately lockable");
    prober
        .rollback_statement_and_txn(&call())
        .expect("the prober releases what it took");
    println!("fair_locking_realtikv phase=released_at_conflict_ts");

    println!(
        "fair_locking_realtikv status=passed cluster_id={cluster_id} \
         locked_with_conflict_ts={commit_ts} requested_for_update_ts={reader_for_update_ts}"
    );
}
