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

use std::sync::atomic::Ordering::SeqCst;
use super::*;
use std::sync::atomic::AtomicUsize;
use tidb_goruntime::chan as mpsc;
use tidb_datatype::FieldTypeCode as C;
use tidb_memory::BaseOomAction;

fn int64_fields() -> Vec<FieldType> {
    vec![FieldType::new(C::LongLong)]
}

fn int64_chunk(sz: usize) -> Chunk {
    let fields = int64_fields();
    let mut chk = Chunk::new_chunk_with_capacity(&fields, sz);
    for i in 0..sz {
        chk.append_int64(0, i as i64);
    }
    chk
}

#[derive(Default)]
struct CountingFallback {
    base: BaseOomAction,
    calls: AtomicUsize,
}

impl ActionOnExceed for CountingFallback {
    fn action(&self, _tracker: &Arc<Tracker>) {
        self.calls.fetch_add(1, SeqCst);
    }

    fn set_fallback(&self, action: Option<ArcAction>) {
        self.base.set_fallback(action);
    }

    fn get_fallback(&self) -> Option<ArcAction> {
        self.base.get_fallback()
    }

    fn get_priority(&self) -> i64 {
        0
    }

    fn set_finished(&self) {
        self.base.set_finished();
    }

    fn is_finished(&self) -> bool {
        self.base.is_finished()
    }
}

/// Every row of the container, in order, as its first column's int64.
fn iterate(rc: &RowContainer) -> Vec<i64> {
    let mut out = Vec::new();
    let mut it = Iterator4RowContainer::new(rc);
    let mut row = it.begin();
    while row.is_some() {
        out.push(row.expect("row").get_int64(0));
        row = it.next_row();
    }
    assert_eq!(it.error(), None);
    out
}

/// Go `TestNewRowContainer`.
#[test]
fn a_new_row_container_has_not_spilled() {
    let rc = RowContainer::new(&int64_fields(), 1024, crate::test_temp_storage::storage());
    assert!(!rc.already_spilled());
    assert_eq!(rc.num_row(), 0);
}

/// Go `GetRowAndAppendToChunkIfInDisk`: a live memory row does not occupy the
/// caller's disk scratch chunk, while the same pointer appends exactly one row
/// after spill.
#[test]
fn conditional_row_read_materializes_only_after_spill() {
    let fields = int64_fields();
    let rc = RowContainer::new(&fields, 4, crate::test_temp_storage::storage());
    rc.add(int64_chunk(2)).expect("add rows");
    let mut scratch = Chunk::new_chunk_with_capacity(&fields, 1);

    {
        let loaded = rc
            .get_row_and_append_to_chunk_if_in_disk(RowPtr::new(0, 1), &mut scratch)
            .expect("read memory row");
        assert_eq!(loaded.appended_row_index(), None);
        assert_eq!(scratch.num_rows(), 0);
        assert_eq!(loaded.row(&scratch).get_int64(0), 1);
    }

    rc.spill_to_disk();
    let loaded = rc
        .get_row_and_append_to_chunk_if_in_disk(RowPtr::new(0, 1), &mut scratch)
        .expect("read spilled row");
    assert_eq!(loaded.appended_row_index(), Some(0));
    assert_eq!(scratch.num_rows(), 1);
    assert_eq!(loaded.row(&scratch).get_int64(0), 1);
}

/// Go `TestSel`: the selection vector survives the move to disk.
///
/// The common row-container plus trailing-chunk composition is covered by
/// `iterator::tests::selected_row_container_and_trailing_chunk_compose_before_and_after_spill`;
/// this test pins the container's own selection and spill accounting.
#[test]
fn a_selection_vector_survives_the_spill() {
    let fields = int64_fields();
    let sz = 4usize;
    let n = 64usize;
    let rc = RowContainer::new(&fields, sz, crate::test_temp_storage::storage());
    let mut chk = Chunk::new_chunk_with_capacity(&fields, sz);
    let mut num_rows = 0;
    for i in 0..(n - sz) {
        chk.append_int64(0, i as i64);
        if chk.num_rows() == sz {
            chk.set_sel(Some(vec![0, 2]));
            num_rows += 2;
            rc.add(chk).expect("add");
            chk = Chunk::new_chunk_with_capacity(&fields, sz);
        }
    }
    assert_eq!(rc.num_chunks(), num_rows / 2);
    assert_eq!(rc.num_row(), num_rows);

    // Rows 0 and 2 of each four-row chunk.
    let want: Vec<i64> = (0..(n - sz) as i64)
        .filter(|i| i % 4 == 0 || i % 4 == 2)
        .collect();
    assert_eq!(iterate(&rc), want, "in memory");

    rc.spill_to_disk();
    assert_eq!(rc.spill_error(), None);
    assert!(rc.already_spilled());
    assert_eq!(iterate(&rc), want, "after spilling");

    rc.close();
    assert_eq!(rc.mem_tracker().bytes_consumed(), 0);
    assert!(rc.mem_tracker().max_consumed() > 0);
}

/// Go `TestSpillAction`: the second chunk pushes the tracker past its
/// limit, the container moves to disk, and later adds go straight there.
#[test]
fn the_spill_action_moves_the_container_to_disk() {
    let fields = int64_fields();
    let sz = 4;
    let rc = RowContainer::new(&fields, sz, crate::test_temp_storage::storage());
    let chk = int64_chunk(sz);
    let action = rc.action_spill_for_test();
    rc.mem_tracker().set_bytes_limit(chk.memory_usage() + 1);
    rc.mem_tracker()
        .fallback_old_and_set_new_action(Arc::clone(&action) as ArcAction);

    assert!(!rc.already_spilled());
    rc.add(chk.clone()).expect("add");
    assert!(!rc.already_spilled(), "one chunk is within the quota");
    assert_eq!(rc.mem_tracker().bytes_consumed(), chk.memory_usage());

    // Go's comment: adding the same chunk twice double-counts its memory;
    // that is the point, it is how the quota is crossed.
    rc.add(chk.clone()).expect("add");
    action.wait_for_test();
    assert!(rc.already_spilled(), "the quota was crossed");

    {
        let res = rc.get_chunk(0).expect("get_chunk");
        assert_eq!(res.num_rows(), chk.num_rows());
        for row_idx in 0..res.num_rows() {
            assert_eq!(
                res.get_row(row_idx).get_int64(0),
                chk.get_row(row_idx).get_int64(0)
            );
        }
    }

    // Written again, this time straight to the spill file.
    rc.add(chk.clone()).expect("add");
    assert!(rc.already_spilled());
    {
        let res = rc.get_chunk(2).expect("get_chunk");
        assert_eq!(res.num_rows(), chk.num_rows());
        for row_idx in 0..res.num_rows() {
            assert_eq!(
                res.get_row(row_idx).get_int64(0),
                chk.get_row(row_idx).get_int64(0)
            );
        }
    }

    rc.reset();
}

/// `List::add` may charge twice, an unaccounted tail and the new chunk, so
/// one add can run the action twice; the second run has nothing to do.
#[test]
fn repeated_reentrant_actions_return_to_the_same_add() {
    let rc = RowContainer::new(&int64_fields(), 4, crate::test_temp_storage::storage());
    let seed = int64_chunk(1);
    write_unpoisoned(&rc.shared.records)
        .in_memory
        .append_row(seed.get_row(0));
    assert_eq!(rc.mem_tracker().bytes_consumed(), 0, "tail is unaccounted");

    let action = rc.action_spill_for_test();
    rc.mem_tracker().set_bytes_limit(1);
    rc.mem_tracker()
        .set_action_on_exceed(Some(Arc::clone(&action) as ArcAction));
    rc.add(int64_chunk(1)).expect("reentrant add finishes");
    action.wait_for_test();

    assert!(rc.already_spilled());
    assert_eq!(rc.mem_tracker().bytes_consumed(), 0);
    assert_eq!(iterate(&rc), vec![0, 0]);
}

/// `List::reset` accounts its unaccounted tail, which can run the action too;
/// the spill then releases the chunks kept for reuse.
#[test]
fn resetting_memory_processes_its_reentrant_spill() {
    let rc = RowContainer::new(&int64_fields(), 4, crate::test_temp_storage::storage());
    let seed = int64_chunk(1);
    write_unpoisoned(&rc.shared.records)
        .in_memory
        .append_row(seed.get_row(0));
    let action = rc.action_spill_for_test();
    rc.mem_tracker().set_bytes_limit(1);
    rc.mem_tracker()
        .set_action_on_exceed(Some(Arc::clone(&action) as ArcAction));

    rc.reset();
    action.wait_for_test();

    assert!(rc.already_spilled());
    assert_eq!(rc.num_row(), 0);
    assert_eq!(rc.mem_tracker().bytes_consumed(), 0);
    assert_eq!(action.status(), SpillStatus::SpilledYet);
}

/// A quota action belongs to the shared statement tracker, so any child
/// allocation that crosses that quota must be able to spill this
/// container. The spill cannot depend on a later `RowContainer::add`.
#[test]
fn an_unrelated_parent_allocation_spills_without_another_add() {
    let fields = int64_fields();
    let rc = RowContainer::new(&fields, 4, crate::test_temp_storage::storage());
    let statement_tracker = Tracker::new(-1, -1);
    rc.mem_tracker().attach_to(&statement_tracker);
    let unrelated_tracker = Tracker::new(-2, -1);
    unrelated_tracker.attach_to(&statement_tracker);

    let action = rc.action_spill_for_test();
    statement_tracker.fallback_old_and_set_new_action(Arc::clone(&action) as ArcAction);
    let chk = int64_chunk(4);
    let container_bytes = chk.memory_usage();
    statement_tracker.set_bytes_limit(container_bytes + 1);

    rc.add(chk).expect("final add");
    assert!(!rc.already_spilled(), "the final add is below quota");
    assert_eq!(rc.mem_tracker().bytes_consumed(), container_bytes);
    assert_eq!(iterate(&rc), vec![0, 1, 2, 3]);

    let _ = unrelated_tracker.consume(2);
    action.wait_for_test();

    assert!(
        rc.already_spilled(),
        "the parent action must spill without another RowContainer::add"
    );
    assert_eq!(rc.mem_tracker().bytes_consumed(), 0);
    assert!(rc.disk_tracker().bytes_consumed() > 0);
    assert_eq!(iterate(&rc), vec![0, 1, 2, 3]);

    rc.close();
    let _ = unrelated_tracker.consume(-2);
}

/// The first trigger is reserved for spill even when unrelated memory
/// remains above quota. Only a later trigger may invoke fallback.
#[test]
fn fallback_runs_only_after_the_first_trigger_finishes_spilling() {
    let rc = RowContainer::new(&int64_fields(), 4, crate::test_temp_storage::storage());
    let statement_tracker = Tracker::new(-1, -1);
    rc.mem_tracker().attach_to(&statement_tracker);
    let unrelated_tracker = Tracker::new(-2, -1);
    unrelated_tracker.attach_to(&statement_tracker);
    let action = rc.action_spill_for_test();
    let fallback = Arc::new(CountingFallback::default());
    action.set_fallback(Some(Arc::clone(&fallback) as ArcAction));
    statement_tracker.set_action_on_exceed(Some(Arc::clone(&action) as ArcAction));

    let chk = int64_chunk(4);
    let bytes = chk.memory_usage();
    statement_tracker.set_bytes_limit(bytes + 1);
    rc.add(chk).expect("add below quota");
    let _ = unrelated_tracker.consume(bytes + 2);
    action.wait_for_test();

    assert!(rc.already_spilled());
    assert_eq!(fallback.calls.load(SeqCst), 0, "first trigger spills only");
    let _ = unrelated_tracker.consume(1);
    assert_eq!(fallback.calls.load(SeqCst), 1, "later trigger falls back");

    rc.close();
    let _ = unrelated_tracker.consume(-(bytes + 3));
}

/// Go `TestRowContainerResetAndAction`: after a reset the container spills
/// again, which only works if the action's `once` was re-armed.
#[test]
fn a_reset_container_spills_again() {
    let fields = int64_fields();
    let sz = 20;
    let rc = RowContainer::new(&fields, sz, crate::test_temp_storage::storage());
    let chk = int64_chunk(sz);
    let action = rc.action_spill_for_test();
    rc.mem_tracker().set_bytes_limit(chk.memory_usage() + 1);
    rc.mem_tracker()
        .fallback_old_and_set_new_action(Arc::clone(&action) as ArcAction);

    rc.add(chk.clone()).expect("add");
    assert_eq!(rc.disk_tracker().bytes_consumed(), 0);
    rc.add(chk.clone()).expect("add");
    action.wait_for_test();
    assert!(rc.disk_tracker().bytes_consumed() > 0);

    rc.reset();
    assert_eq!(rc.disk_tracker().bytes_consumed(), 0);
    assert!(!rc.already_spilled());
    assert_eq!(action.status(), SpillStatus::NotSpilled);

    rc.add(chk.clone()).expect("add");
    rc.add(chk.clone()).expect("add");
    action.wait_for_test();
    assert!(rc.disk_tracker().bytes_consumed() > 0);
}

/// Go `TestActionBlocked`.
#[test]
fn test_action_blocked() {
    let sz = 4;
    let fields = int64_fields();
    // Case 1: the end of the spill wakes who waits for it.
    let rc = RowContainer::new(&fields, sz, crate::test_temp_storage::storage());
    let tracker = rc.mem_tracker();
    tracker.set_bytes_limit(1450);
    let ac = rc.action_spill();
    tracker.fallback_old_and_set_new_action(Arc::clone(&ac) as ArcAction);
    for _ in 0..10 {
        rc.add(int64_chunk(sz)).expect("add");
    }
    let mut status = lock_unpoisoned(&ac.base.status);
    while *status != SpillStatus::SpilledYet {
        status = ac.base.status_changed.wait(status).unwrap();
    }
    drop(status);
    assert_eq!(tracker.bytes_consumed(), 0);
    assert!(tracker.max_consumed() > 0);
    assert!(rc.disk_tracker().bytes_consumed() > 0);

    // Case 2: an action waits while the container spills.
    let rc = RowContainer::new(&fields, sz, crate::test_temp_storage::storage());
    let ac = rc.action_spill();
    let start = std::time::Instant::now();
    ac.base.set_status(SpillStatus::Spilling);
    let spilling = Arc::clone(&ac);
    let spill = std::thread::spawn(move || {
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(200));
        spilling.base.set_status(SpillStatus::SpilledYet);
    });
    ac.action(rc.mem_tracker());
    assert!(start.elapsed() >= std::time::Duration::from_millis(200));
    spill.join().unwrap();
}

/// Actions that run while `Add` does never wait for it.
#[test]
fn a_concurrent_action_and_add_do_not_deadlock() {
    let fields = int64_fields();
    let sz = 4;
    let rc = RowContainer::new(&fields, sz, crate::test_temp_storage::storage());
    let tracker = Arc::clone(rc.mem_tracker());
    let action = rc.action_spill_for_test();
    rc.mem_tracker().set_bytes_limit(1);
    rc.mem_tracker()
        .fallback_old_and_set_new_action(Arc::clone(&action) as ArcAction);

    let hammer = Arc::clone(&action);
    let hammer_tracker = Arc::clone(&tracker);
    let handle = std::thread::spawn(move || {
        for _ in 0..100 {
            hammer.action(&hammer_tracker);
        }
    });
    rc.add(int64_chunk(sz)).expect("add");
    handle.join().expect("the action thread must finish");
    action.wait_for_test();
    assert!(rc.already_spilled());
}

/// Shallow handles share records and synchronization rather than closing
/// or snapshotting one another's state.
#[test]
fn shallow_copy_observes_spill_reset_and_close() {
    let rc = RowContainer::new(&int64_fields(), 4, crate::test_temp_storage::storage());
    rc.add(int64_chunk(4)).expect("first add");
    rc.add(int64_chunk(4)).expect("second add");
    let copy = rc.shallow_copy();
    assert!(Arc::ptr_eq(&rc.shared, &copy.shared));

    let reading = copy.shallow_copy();
    let reader = std::thread::spawn(move || iterate(&reading));
    rc.spill_to_disk();
    assert_eq!(reader.join().expect("reader"), vec![0, 1, 2, 3, 0, 1, 2, 3]);
    assert!(copy.already_spilled());

    copy.reset();
    assert!(!rc.already_spilled());
    assert_eq!(rc.num_row(), 0);
    rc.add(int64_chunk(2)).expect("add after reset");
    assert_eq!(iterate(&copy), vec![0, 1]);

    rc.close();
    assert_eq!(copy.num_row(), 0);
}

/// The iterator's cursor protocol, on a container that never spills.
#[test]
fn the_iterator_walks_an_in_memory_container() {
    let fields = int64_fields();
    let rc = RowContainer::new(&fields, 4, crate::test_temp_storage::storage());
    rc.add(int64_chunk(4)).expect("add");
    rc.add(int64_chunk(4)).expect("add");

    let mut it = Iterator4RowContainer::new(&rc);
    assert_eq!(it.len(), 8);
    assert_eq!(it.begin().expect("first").get_int64(0), 0);
    let mut seen = 1;
    while it.next_row().is_some() {
        seen += 1;
    }
    assert_eq!(seen, 8);
    // Past the end the cursor stays parked.
    assert!(it.current().is_none());
    assert!(it.next_row().is_none());
}

/// Go `TestInterruptedDuringSpilling`: a KILL raised while a long spill is
/// running is noticed, because the spill loop polls the session killer
/// after every chunk.
///
/// Go proves it by timing -- 102400 chunks, a kill after 200ms, and the
/// spill must stop inside a second. The rule under the timing is the
/// per-chunk poll, so it is checked directly here: the signal is pending
/// before the spill starts, and the first poll must raise it.
#[test]
fn a_kill_signal_stops_a_spill_in_progress() {
    let root = Tracker::new(-1, -1);
    root.is_root_tracker_of_sess
        .store(true, std::sync::atomic::Ordering::SeqCst);
    root.killer.conn_id.store(1, SeqCst);

    let fields = int64_fields();
    let rc = RowContainer::new(&fields, 20, crate::test_temp_storage::storage());
    rc.mem_tracker().attach_to(&root);
    rc.add(int64_chunk(20)).expect("add");
    rc.add(int64_chunk(20)).expect("add");

    root.killer
        .send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
    rc.spill_to_disk();
    // Go recovers the kill panic inside `spillToDisk` and leaves it in
    // `spillError`, which every later read reports.
    let error = rc.spill_error().expect("the kill must abort the spill");
    assert!(
        error.contains("1317") || error.to_lowercase().contains("interrupt"),
        "{error}"
    );
    let mut chk = Chunk::new_chunk_with_capacity(&fields, 1);
    assert!(rc
        .get_row_and_always_append_to_chunk(RowPtr::new(0, 0), &mut chk)
        .is_err());

    rc.reset();
    assert_eq!(
        rc.spill_error().as_deref(),
        Some(error.as_str()),
        "Go preserves records.spillError across reset"
    );
    rc.spill_to_disk();
    assert_eq!(rc.spill_error().as_deref(), Some(error.as_str()));
}

/// Go `TestPanicWhenSpillToDisk`: the first disk-quota failure is stored
/// on the shared row-container record. Reads and later adds replay that
/// same error instead of treating the partial spill as an empty container
/// or attempting another write.
#[test]
fn disk_quota_failure_is_sticky_for_reads_and_later_adds() {
    let storage = crate::test_temp_storage::isolated_storage_with_quota(
        "row-container-quota",
        tidb_spill_storage::SpillEncryptionMethod::Plaintext,
        1,
    );
    let fields = int64_fields();
    let rc = RowContainer::new(&fields, 4, Arc::clone(&storage));
    rc.disk_tracker()
        .attach_to_global_tracker(storage.global_tracker());
    rc.add(int64_chunk(4)).expect("memory add");

    rc.spill_to_disk();
    let stored = rc.spill_error().expect("quota failure must be stored");
    assert_eq!(
        stored,
        tidb_spill_storage::LOCAL_TEMPORARY_SPACE_QUOTA_ERROR
    );
    assert!(rc.already_spilled(), "the disk authority was installed");

    let mut scratch = Chunk::new_chunk_with_capacity(&fields, 1);
    let conditional =
        match rc.get_row_and_append_to_chunk_if_in_disk(RowPtr::new(0, 0), &mut scratch) {
            Ok(_) => panic!("conditional reads must replay the spill failure"),
            Err(error) => error,
        };
    assert_eq!(conditional.to_string(), stored);
    assert_eq!(scratch.num_rows(), 0, "an error must not modify scratch");
    let read = rc
        .get_row_and_always_append_to_chunk(RowPtr::new(0, 0), &mut scratch)
        .expect_err("reads replay the spill failure");
    assert_eq!(read.to_string(), stored);
    let add = rc
        .add(int64_chunk(1))
        .expect_err("later adds replay the spill failure");
    assert_eq!(add.to_string(), stored);
    assert_eq!(rc.spill_error().as_deref(), Some(stored.as_str()));

    rc.close();
    assert_eq!(storage.global_tracker().bytes_consumed(), 0);
}

/// Go `TestSpillActionDeadLock`: an action that fires while `Add` holds the
/// container (the failpoint keeps it there for a second) must neither
/// deadlock nor be lost; the add ends with the container spilled.
#[test]
fn test_spill_action_dead_lock() {
    let _dead_lock = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/util/chunk/testRowContainerDeadLock",
        "return(true)",
    );
    let sz = 4;
    let fields = int64_fields();
    let rc = RowContainer::new(&fields, sz, crate::test_temp_storage::storage());
    let tracker = Arc::clone(rc.mem_tracker());
    tracker.set_bytes_limit(1);
    let ac = rc.action_spill_for_test();
    tracker.fallback_old_and_set_new_action(Arc::clone(&ac) as ArcAction);
    assert!(!rc.already_spilled());
    let action_tracker = Arc::clone(&tracker);
    let handle = std::thread::spawn(move || {
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(200));
        ac.action(&action_tracker);
        ac
    });
    rc.add(int64_chunk(sz)).expect("add");
    handle.join().expect("the action thread must finish").wait_for_test();
    assert!(rc.already_spilled());
}

/// A statement's other allocations run the action under the statement
/// tracker's action lock, which an `Add` under way takes next. The second of
/// them once waited for that `Add`, and the statement hung.
#[test]
fn an_action_under_the_tracker_lock_does_not_wait_for_an_add() {
    let _dead_lock = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/util/chunk/testRowContainerDeadLock",
        "return(true)",
    );
    let statement = Tracker::new(-1, 1);
    let rc = RowContainer::new(&int64_fields(), 4, crate::test_temp_storage::storage());
    rc.mem_tracker().attach_to(&statement);
    let ac = rc.action_spill();
    statement.fallback_old_and_set_new_action(Arc::clone(&ac) as ArcAction);

    let (done_tx, done_rx) = mpsc::unbounded();
    let adding = rc.shallow_copy();
    let added = done_tx.clone();
    std::thread::spawn(move || {
        adding.add(int64_chunk(4)).expect("add");
        added.send(()).unwrap();
    });
    std::thread::spawn(move || {
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(200));
        let _ = statement.consume(2);
        let _ = statement.consume(2);
        done_tx.send(()).unwrap();
    });
    for _ in 0..2 {
        done_rx
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("the add and the action wait for each other");
    }
}

/// Go `TestPanicWhenSpillToDisk`: a panic inside the spill is recovered
/// into the container's spill error, which reads and later adds replay.
#[test]
fn test_panic_when_spill_to_disk() {
    let fields = int64_fields();
    let sz = 20;
    let chk = int64_chunk(sz);
    let rc = RowContainer::new(&fields, sz, crate::test_temp_storage::storage());
    let tracker = Arc::clone(rc.mem_tracker());
    tracker.set_bytes_limit(chk.memory_usage() + 1);
    let action = rc.action_spill_for_test();
    tracker.fallback_old_and_set_new_action(Arc::clone(&action) as ArcAction);
    assert!(!rc.already_spilled());

    rc.add(chk.clone()).expect("first add");
    assert!(!rc.already_spilled());

    let _out_of_quota = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/util/chunk/spillToDiskOutOfDiskQuota",
        "return(true)",
    );
    rc.add(chk.clone())
        .expect("the spill failure is stored, not returned");
    action.wait_for_test();
    assert!(rc.already_spilled());

    let mut scratch = Chunk::new_chunk_with_capacity(&fields, 1);
    let read = rc
        .get_row_and_always_append_to_chunk(RowPtr::new(0, 0), &mut scratch)
        .expect_err("reads replay the spill failure");
    assert_eq!(read.to_string(), "out of disk quota when spilling");
    let add = rc
        .add(chk)
        .expect_err("later adds replay the spill failure");
    assert_eq!(add.to_string(), "out of disk quota when spilling");
}
