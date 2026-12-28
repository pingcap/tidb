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

//! The sorted half of `pkg/util/chunk/row_container.go`.
//!
//! [`SortedRowContainer`] keeps the underlying chunks in insertion order and
//! sorts only eight-byte row pointers. It spills through its plain
//! [`RowContainer`], after sorting.

use std::cmp::Ordering;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;
use tidb_goruntime::sync::{Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};

use tidb_datatype::FieldType;
use tidb_disk::Tracker as DiskTracker;
use tidb_memory::Tracker;
use tidb_spill_storage::SpillStorage;

use crate::chunk::Chunk;
use crate::chunk_in_disk::DiskError;
use crate::compare::CompareFunc;
use crate::list::{RowPtr, ROW_PTR_SIZE};
use crate::row::Row;
use crate::row_container::{lock_unpoisoned, RowContainer, SpillDiskAction, SpillHelper};

/// Go `SignalCheckpointForSort`.
pub const SIGNAL_CHECKPOINT_FOR_SORT: usize = 10_240;

/// Go `SortAndSpillDiskAction`.
pub type SortAndSpillDiskAction = SpillDiskAction<SortedRows>;

/// The state of a [`SortedRowContainer`], which its spill action refers to.
pub struct SortedRows {
    rows: RowContainer,
    /// Go `ptrM`: the pointers once they are sorted, which ends the adding.
    row_ptrs: RwLock<Option<Vec<RowPtr>>>,
    by_items_desc: Vec<bool>,
    key_columns: Vec<usize>,
    key_cmp_funcs: Vec<Option<CompareFunc>>,
    mem_tracker: Arc<Tracker>,
    action_spill: Mutex<Option<Arc<SortAndSpillDiskAction>>>,
}

impl SortedRows {
    fn read_ptrs(&self) -> RwLockReadGuard<'_, Option<Vec<RowPtr>>> {
        self.row_ptrs.read().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn write_ptrs(&self) -> RwLockWriteGuard<'_, Option<Vec<RowPtr>>> {
        self.row_ptrs.write().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Go `Sort`.
    fn sort(&self) -> Result<(), DiskError> {
        let mut row_ptrs = self.write_ptrs();
        if row_ptrs.is_some() {
            return Ok(());
        }
        let records = self.rows.records();
        let in_memory = &records.in_memory;
        // The memory was charged by `add`.
        let row_ptrs = row_ptrs.insert(Vec::with_capacity(in_memory.len()));
        for chk_idx in 0..in_memory.num_chunks() {
            let rows = 0..in_memory.num_rows_of_chunk(chk_idx);
            row_ptrs.extend(rows.map(|row_idx| RowPtr::new(chk_idx as u32, row_idx as u32)));
        }
        catch_unwind(AssertUnwindSafe(|| {
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/util/chunk/errorDuringSortRowContainer")
                .is_some_and(|value| value.bool())
            {
                panic!("sort meet error");
            }
            let mut times_of_row_compare = 0;
            row_ptrs.sort_unstable_by(|left, right| {
                if times_of_row_compare >= SIGNAL_CHECKPOINT_FOR_SORT {
                    self.mem_tracker.handle_kill_signal();
                    times_of_row_compare = 0;
                }
                if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/util/chunk/SignalCheckpointForSort")
                    .is_some_and(|value| value.bool())
                {
                    times_of_row_compare += 1024;
                }
                times_of_row_compare += 1;
                self.compare_rows(in_memory.get_row(*left), in_memory.get_row(*right))
            });
        }))
        .map_err(|payload| DiskError::Owned(tidb_goruntime::recovered::sprint(payload.as_ref())))
    }

    fn compare_rows(&self, left: Row<'_>, right: Row<'_>) -> Ordering {
        for ((column, descending), compare) in self
            .key_columns
            .iter()
            .zip(&self.by_items_desc)
            .zip(&self.key_cmp_funcs)
        {
            let Some(compare) = compare else {
                continue;
            };
            let order = compare(left, *column, right, *column);
            if order != Ordering::Equal {
                return if *descending { order.reverse() } else { order };
            }
        }
        Ordering::Equal
    }
}

impl SpillHelper for SortedRows {
    fn spill_to_disk(&self) {
        let sorted = self.sort();
        self.rows.spill_to_disk_after(sorted);
    }

    fn has_enough_data_to_spill(&self, tracker: &Tracker) -> bool {
        // Each partition is at least 10% of the threshold, so that not too
        // many files are opened.
        self.mem_tracker.bytes_consumed() > tracker.get_bytes_limit() / 10
    }
}

impl Drop for SortedRows {
    fn drop(&mut self) {
        self.mem_tracker.detach();
    }
}

/// Go `SortedRowContainer`.
pub struct SortedRowContainer {
    inner: Arc<SortedRows>,
}

/// Go embeds the `RowContainer`.
impl std::ops::Deref for SortedRowContainer {
    type Target = RowContainer;

    fn deref(&self) -> &RowContainer {
        &self.inner.rows
    }
}

impl SortedRowContainer {
    /// Go `NewSortedRowContainer`.
    #[must_use]
    pub fn new(
        field_types: &[FieldType],
        chunk_size: usize,
        by_items_desc: Vec<bool>,
        key_columns: Vec<usize>,
        key_cmp_funcs: Vec<Option<CompareFunc>>,
        storage: Arc<SpillStorage>,
    ) -> Self {
        assert_eq!(
            by_items_desc.len(),
            key_columns.len(),
            "one descending flag is required for each sorted key"
        );
        assert_eq!(
            key_cmp_funcs.len(),
            key_columns.len(),
            "one comparator slot is required for each sorted key"
        );
        let rows = RowContainer::new(field_types, chunk_size, storage);
        let mem_tracker = Tracker::new(tidb_memory::LABEL_FOR_ROW_CONTAINER, -1);
        rows.mem_tracker().attach_to(&mem_tracker);
        SortedRowContainer {
            inner: Arc::new(SortedRows {
                rows,
                row_ptrs: RwLock::new(None),
                by_items_desc,
                key_columns,
                key_cmp_funcs,
                mem_tracker,
                action_spill: Mutex::new(None),
            }),
        }
    }

    /// Go `Close`.
    pub fn close(&self) {
        let mut row_ptrs = self.inner.write_ptrs();
        let ptr_bytes = (self.num_row() * ROW_PTR_SIZE) as i64;
        let _ = self.inner.mem_tracker.consume(-ptr_bytes);
        *row_ptrs = None;
        self.inner.rows.close();
    }

    /// Go `Sort`. Repeated calls are no-ops.
    pub fn sort(&self) -> Result<(), DiskError> {
        self.inner.sort()
    }

    /// Go `SpillToDisk`.
    pub fn spill_to_disk(&self) {
        self.inner.spill_to_disk();
    }

    /// Go `Add`.
    pub fn add(&self, chk: Chunk) -> Result<(), DiskError> {
        let row_ptrs = self.inner.read_ptrs();
        if row_ptrs.is_some() {
            return Err(DiskError::CannotAddBecauseSorted);
        }
        // The pointers' memory, in advance.
        let _ = self.inner.mem_tracker.consume((chk.num_rows() * ROW_PTR_SIZE) as i64);
        self.inner.rows.add(chk)
    }

    /// The place of the `idx`th row in order.
    fn sorted_ptr(&self, idx: usize) -> RowPtr {
        self.inner.read_ptrs().as_ref().expect("sorted rows requested before Sort")[idx]
    }

    /// Go `GetSortedRow`, as the row's chunk and its index there.
    pub fn get_sorted_row(&self, idx: usize) -> Result<(Chunk, usize), DiskError> {
        let ptr = self.sorted_ptr(idx);
        Ok((self.get_chunk(ptr.chk_idx as usize)?, ptr.row_idx as usize))
    }

    /// Go `GetSortedRowAndAlwaysAppendToChunk`.
    pub fn get_sorted_row_and_always_append_to_chunk(
        &self,
        idx: usize,
        chk: &mut Chunk,
    ) -> Result<usize, DiskError> {
        self.get_row_and_always_append_to_chunk(self.sorted_ptr(idx), chk)
    }

    fn new_action(&self, rows_action: &SpillDiskAction) -> Arc<SortAndSpillDiskAction> {
        Arc::new(SpillDiskAction::new(&self.inner, Arc::clone(rows_action.base())))
    }

    /// Go `ActionSpill`.
    pub fn action_spill(&self) -> Arc<SortAndSpillDiskAction> {
        let mut action = lock_unpoisoned(&self.inner.action_spill);
        Arc::clone(action.get_or_insert_with(|| self.new_action(&self.inner.rows.action_spill())))
    }

    /// Go `ActionSpillForTest`.
    pub fn action_spill_for_test(&self) -> Arc<SortAndSpillDiskAction> {
        let action = self.new_action(&self.inner.rows.action_spill_for_test());
        *lock_unpoisoned(&self.inner.action_spill) = Some(Arc::clone(&action));
        action
    }

    /// Go `GetMemTracker`.
    #[must_use]
    pub fn mem_tracker(&self) -> &Arc<Tracker> {
        &self.inner.mem_tracker
    }

    /// Promoted Go `GetDiskTracker`.
    #[must_use]
    pub fn disk_tracker(&self) -> &Arc<DiskTracker> {
        self.inner.rows.disk_tracker()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    use tidb_goruntime::chan as mpsc;
    use tidb_goruntime::sync::Barrier;
    use std::time::Duration;

    use tidb_datatype::FieldTypeCode;

    use tidb_memory::ActionOnExceed;

    use super::*;
    use crate::compare::get_compare_func;
    use crate::test_temp_storage::{isolated_storage, storage};
    use tidb_spill_storage::SpillEncryptionMethod;
    use tidb_sqlkiller::KillSignal;

    fn fields(width: usize) -> Vec<FieldType> {
        vec![FieldType::new(FieldTypeCode::LongLong); width]
    }

    fn sorted(width: usize, desc: Vec<bool>, keys: Vec<usize>) -> SortedRowContainer {
        let field_types = fields(width);
        let compares = keys
            .iter()
            .map(|column| get_compare_func(&field_types[*column]))
            .collect();
        SortedRowContainer::new(
            &field_types,
            32,
            desc,
            keys,
            compares,
            isolated_storage("sorted", SpillEncryptionMethod::Plaintext),
        )
    }

    fn sorted_int(rows: &SortedRowContainer, idx: usize, col: usize) -> i64 {
        let (chunk, row_idx) = rows.get_sorted_row(idx).expect("sorted row");
        chunk.get_row(row_idx).get_int64(col)
    }

    #[test]
    fn constructor_rejects_mismatched_sort_key_vectors() {
        let field_types = fields(1);
        assert!(catch_unwind(AssertUnwindSafe(|| {
            SortedRowContainer::new(
                &field_types,
                1,
                vec![],
                vec![0],
                vec![get_compare_func(&field_types[0])],
                storage(),
            )
        }))
        .is_err());
        assert!(catch_unwind(AssertUnwindSafe(|| {
            SortedRowContainer::new(&field_types, 1, vec![false], vec![0], vec![], storage())
        }))
        .is_err());
    }

    #[test]
    fn multi_key_sort_is_pointer_only_and_idempotent() {
        let rows = sorted(2, vec![false, true], vec![0, 1]);
        let mut chunk = Chunk::new(&fields(2), 4, 32);
        for (first, second) in [(2, 1), (1, 1), (1, 3), (1, 2)] {
            chunk.append_int64(0, first);
            chunk.append_int64(1, second);
        }
        rows.add(chunk).unwrap();
        assert!(!rows.is_empty());
        assert_eq!(rows.num_chunks(), 1);
        assert_eq!(rows.num_rows_of_chunk(0), 4);
        assert_eq!(rows.field_types().len(), 2);
        assert_eq!(rows.alloc_chunk().num_cols(), 2);
        rows.sort().unwrap();
        rows.sort().unwrap();

        let sorted_values = (0..4)
            .map(|index| {
                (sorted_int(&rows, index, 0), sorted_int(&rows, index, 1))
            })
            .collect::<Vec<_>>();
        assert_eq!(sorted_values, [(1, 3), (1, 2), (1, 1), (2, 1)]);

        let physical = rows.get_chunk(0).unwrap();
        assert_eq!(physical.get_row(0).get_int64(0), 2);
        assert_eq!(physical.get_row(0).get_int64(1), 1);
    }

    #[test]
    fn pointer_charge_trigger_sorts_and_spills_without_deadlock() {
        let field_types = fields(1);
        let rows = SortedRowContainer::new(
            &field_types,
            20,
            vec![false],
            vec![0],
            vec![get_compare_func(&field_types[0])],
            storage(),
        );
        let mut chunk = Chunk::new(&field_types, 20, 20);
        for value in 0..20 {
            chunk.append_int64(0, value);
        }
        let one_chunk_bytes = chunk.memory_usage() + 20 * ROW_PTR_SIZE as i64;
        rows.mem_tracker().set_bytes_limit(one_chunk_bytes + 1);
        let action = rows.action_spill_for_test();
        rows.mem_tracker().fallback_old_and_set_new_action(Arc::clone(&action) as _);
        rows.add(chunk.clone()).unwrap();
        assert!(!rows.already_spilled());
        assert_eq!(rows.mem_tracker().bytes_consumed(), one_chunk_bytes);

        let (tx, rx) = mpsc::unbounded();
        std::thread::spawn(move || {
            let result = rows.add(chunk);
            tx.send((rows, result)).unwrap();
        });
        let (rows, result) = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("pointer-triggered spill must not deadlock");
        result.unwrap();
        action.wait_for_test();
        assert!(rows.already_spilled());
        assert_eq!(rows.num_row(), 40);
        for index in 0..40 {
            assert_eq!(
                sorted_int(&rows, index, 0),
                (index / 2) as i64
            );
        }
    }

    #[test]
    fn admission_is_strictly_greater_than_ten_percent() {
        let rows = sorted(1, vec![false], vec![0]);
        let mut chunk = Chunk::new(&fields(1), 1, 32);
        chunk.append_int64(0, 7);
        rows.add(chunk).unwrap();
        let bytes = rows.mem_tracker().bytes_consumed();
        let action = rows.action_spill_for_test();
        let trigger = Tracker::new(-991, bytes * 10);
        action.action(&trigger);
        assert!(!rows.already_spilled());
        trigger.set_bytes_limit(bytes * 10 - 1);
        action.action(&trigger);
        action.wait_for_test();
        assert!(rows.already_spilled());
    }

    #[test]
    fn sort_error_is_stored_but_late_add_keeps_the_sentinel() {
        let rows = sorted(1, vec![false], vec![0]);
        let mut chunk = Chunk::new(&fields(1), 1, 32);
        chunk.append_int64(0, 1);
        rows.add(chunk).unwrap();
        let _sort_error = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/util/chunk/errorDuringSortRowContainer",
            "return(true)",
        );
        rows.spill_to_disk();
        assert!(rows.already_spilled());
        let error = match rows.get_sorted_row(0) {
            Ok(_) => panic!("sort error must be replayed"),
            Err(error) => error,
        };
        assert_eq!(error.to_string(), "sort meet error");

        let late = Chunk::new(&fields(1), 1, 32);
        assert!(matches!(
            rows.add(late),
            Err(DiskError::CannotAddBecauseSorted)
        ));
    }

    #[test]
    fn close_waits_for_pre_spill_sort_without_lock_inversion() {
        let started = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let first_compare = Arc::new(AtomicBool::new(true));
        let compare: CompareFunc = Box::new({
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            move |left, left_col, right, right_col| {
                if first_compare.swap(false, SeqCst) {
                    started.wait();
                    release.wait();
                }
                left.get_int64(left_col).cmp(&right.get_int64(right_col))
            }
        });
        let field_types = fields(1);
        let rows = SortedRowContainer::new(
            &field_types,
            2,
            vec![false],
            vec![0],
            vec![Some(compare)],
            storage(),
        );
        let mut chunk = Chunk::new(&field_types, 2, 2);
        chunk.append_int64(0, 2);
        chunk.append_int64(0, 1);
        rows.add(chunk).unwrap();
        let spill_handle = SortedRowContainer {
            inner: Arc::clone(&rows.inner),
        };
        let (spill_tx, spill_rx) = mpsc::unbounded();
        std::thread::spawn(move || {
            spill_handle.spill_to_disk();
            spill_tx.send(()).unwrap();
        });
        started.wait();
        let (close_tx, close_rx) = mpsc::unbounded();
        std::thread::spawn(move || {
            rows.close();
            close_tx.send(()).unwrap();
        });
        release.wait();
        spill_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("spill completes");
        close_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("close completes after spill");
    }

    #[test]
    fn empty_sort_seals_and_long_sort_polls_the_query_killer() {
        let empty =
            SortedRowContainer::new(&fields(1), 1, vec![false], vec![0], vec![None], storage());
        empty.sort().unwrap();
        assert!(matches!(
            empty.add(Chunk::new(&fields(1), 0, 1)),
            Err(DiskError::CannotAddBecauseSorted)
        ));

        let rows = sorted(1, vec![false], vec![0]);
        let mut chunk = Chunk::new(&fields(1), 20_000, 20_000);
        for value in (0..20_000).rev() {
            chunk.append_int64(0, value);
        }
        rows.add(chunk).unwrap();
        let session = Tracker::new(-993, -1);
        session
            .is_root_tracker_of_sess
            .store(true, std::sync::atomic::Ordering::SeqCst);
        rows.mem_tracker().attach_to(&session);
        session
            .killer
            .send_kill_signal(KillSignal::QueryInterrupted);
        let error = rows.sort().expect_err("sort must observe query kill");
        assert!(error
            .to_string()
            .contains("Query execution was interrupted"));
    }

    /// Go `TestNewSortedRowContainer` (`pkg/util/chunk/row_container_test.go`):
    /// a fresh sorted container has not spilled.
    #[test]
    fn go_test_new_sorted_row_container() {
        let rows = sorted(1, vec![false], vec![0]);
        assert!(!rows.already_spilled());
    }

    /// Go `TestSortedRowContainerSortSpillAction`: the tracker limit admits
    /// one chunk plus its row pointers; the second add crosses the limit,
    /// sorts and spills; every sorted row reads back in order; late adds are
    /// refused.
    #[test]
    fn go_test_sorted_row_container_sort_spill_action() {
        let field_types = fields(1);
        let sz = 20usize;
        let rc = SortedRowContainer::new(
            &field_types,
            sz,
            vec![false],
            vec![0],
            vec![get_compare_func(&field_types[0])],
            storage(),
        );

        let mut chk = Chunk::new(&field_types, sz, sz);
        for i in 0..sz {
            chk.append_int64(0, i as i64);
        }
        let limit = chk.memory_usage() + (8 * chk.num_rows()) as i64 + 1;
        rc.mem_tracker().set_bytes_limit(limit);
        let action = rc.action_spill_for_test();
        rc.mem_tracker().fallback_old_and_set_new_action(Arc::clone(&action) as _);

        assert!(!rc.already_spilled());
        rc.add(chk.clone()).expect("add");
        assert!(!rc.already_spilled(), "one chunk is within the quota");
        assert_eq!(
            rc.mem_tracker().bytes_consumed(),
            chk.memory_usage() + (8 * chk.num_rows()) as i64
        );

        // The following add is erroneous on purpose: it double-counts the
        // chunk's memory usage, which is exactly how the quota is crossed.
        let (tx, rx) = mpsc::unbounded();
        std::thread::spawn(move || {
            let result = rc.add(chk);
            tx.send((rc, result)).unwrap();
        });
        let (rc, result) = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("the triggered sort-and-spill must not deadlock");
        let rc = rc;
        result.expect("the second add succeeds");
        action.wait_for_test();
        assert!(rc.already_spilled());

        // The result has been sorted.
        for i in 0..sz * 2 {
            assert_eq!(sorted_int(&rc, i, 0), (i / 2) as i64);
        }

        // Cannot insert records again.
        assert!(matches!(
            rc.add(Chunk::new(&fields(1), 1, 1)),
            Err(DiskError::CannotAddBecauseSorted)
        ));
        rc.reset();
    }

    /// Go `TestPanicDuringSortedRowContainerSpill`: a failure during the
    /// sorted spill is stored and replayed by reads. Go injects it through
    /// the `errorDuringSortRowContainer` failpoint; this port uses the same
    /// hook the spill itself reports through.
    #[test]
    fn go_test_panic_during_sorted_row_container_spill() {
        let field_types = fields(1);
        let sz = 20usize;
        let rc = SortedRowContainer::new(
            &field_types,
            sz,
            vec![false],
            vec![0],
            vec![get_compare_func(&field_types[0])],
            storage(),
        );

        let mut chk = Chunk::new(&field_types, sz, sz);
        for i in 0..sz {
            chk.append_int64(0, i as i64);
        }
        rc.mem_tracker()
            .set_bytes_limit(chk.memory_usage() + (8 * chk.num_rows()) as i64 + 1);
        let action = rc.action_spill_for_test();
        rc.mem_tracker().fallback_old_and_set_new_action(Arc::clone(&action) as _);

        assert!(!rc.already_spilled());
        rc.add(chk.clone()).expect("add");
        assert!(!rc.already_spilled());

        let _sort_error = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/util/chunk/errorDuringSortRowContainer",
            "return(true)",
        );
        rc.add(chk).expect("add");
        action.wait_for_test();
        assert!(rc.already_spilled());

        let error = match rc.get_sorted_row(0) {
            Ok(_) => panic!("sort error must be replayed"),
            Err(error) => error,
        };
        assert_eq!(error.to_string(), "sort meet error");
    }
}
