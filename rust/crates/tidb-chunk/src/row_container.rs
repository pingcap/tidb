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

//! `pkg/util/chunk/row_container.go`: rows held in memory until a statement's
//! memory quota is exceeded, then moved wholesale to a row-addressed spill
//! file.
//!
//! A [`RowContainer`] is a handle to one shared state, so a clone of it is
//! Go's `ShallowCopyWithNewMutex`: every handle observes the same rows, spill,
//! reset, error and close.
//!
//! # Who waits for whom
//!
//! `Add` holds the records lock while the rows it adds are charged, and the
//! charge can run [`SpillDiskAction`]. The action therefore never waits for
//! the records: the first one starts a goroutine that spills once it gets the
//! lock, and a later one waits only while that goroutine is spilling, when no
//! `Add` can be under way. An action that waited for an `Add` would deadlock:
//! it runs under its tracker's action lock, which that `Add` may be about to
//! take.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Weak};
use tidb_goruntime::sync::{Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use tidb_goruntime::wait_group::WaitGroup;

use tidb_datatype::FieldType;
use tidb_disk as disk;
use tidb_memory::{
    ActionOnExceed, ArcAction, BaseOomAction, Tracker, DEF_SPILL_PRIORITY, LABEL_FOR_ROW_CONTAINER,
};
use tidb_spill_storage::SpillStorage;

use crate::chunk::Chunk;
use crate::chunk_in_disk::DiskError;
use crate::list::{List, RowPtr};
use crate::row::Row;
use crate::row_in_disk::DataInDiskByRows;

pub(crate) fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn read_unpoisoned<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn write_unpoisoned<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Go `spillStatus`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SpillStatus {
    /// Go `notSpilled`.
    #[default]
    NotSpilled,
    /// Go `spilling`.
    Spilling,
    /// Go `spilledYet`: spilled, or closed.
    SpilledYet,
}

/// Go `spillHelper`: what a [`SpillDiskAction`] spills.
pub trait SpillHelper: Send + Sync + 'static {
    /// Go `SpillToDisk`.
    fn spill_to_disk(&self);
    /// Go `hasEnoughDataToSpill`.
    fn has_enough_data_to_spill(&self, tracker: &Tracker) -> bool;
}

/// Go `baseSpillDiskAction`.
#[derive(Default)]
pub(crate) struct BaseSpillDiskAction {
    base: BaseOomAction,
    /// Go `m`, with the `once` it guards: whether the spill was started.
    started: Mutex<bool>,
    /// Go `cond`.
    status: Mutex<SpillStatus>,
    status_changed: Condvar,
    /// Go `testWg`, of an action made for a test.
    test_wg: Option<Arc<WaitGroup>>,
}

impl BaseSpillDiskAction {
    /// Go `setStatus`, with the `Broadcast` that follows it wherever a waiter
    /// can go on.
    fn set_status(&self, status: SpillStatus) {
        *lock_unpoisoned(&self.status) = status;
        if status != SpillStatus::Spilling {
            self.status_changed.notify_all();
        }
    }

    /// Go `getStatus`.
    fn get_status(&self) -> SpillStatus {
        *lock_unpoisoned(&self.status)
    }

    /// Go `action`. `helper` is gone only with its container, which leaves
    /// the action `SpilledYet`.
    fn action<C: SpillHelper>(&self, t: &Arc<Tracker>, helper: &Weak<C>) {
        let mut started = lock_unpoisoned(&self.started);
        if self.get_status() == SpillStatus::NotSpilled {
            if let Some(helper) = helper.upgrade().filter(|helper| helper.has_enough_data_to_spill(t)) {
                if !std::mem::replace(&mut *started, true) {
                    tidb_logutil::bg_logger().info(
                        "memory exceeds quota, spill to disk now.",
                        &[
                            tidb_log::Field::new("consumed", tidb_log::Value::I64(t.bytes_consumed())),
                            tidb_log::Field::new("quota", tidb_log::Value::I64(t.get_bytes_limit())),
                        ],
                    );
                    let test_wg = self.test_wg.clone();
                    if let Some(test_wg) = &test_wg {
                        test_wg.add(1);
                    }
                    tidb_goruntime::goroutine::go(move || {
                        helper.spill_to_disk();
                        if let Some(test_wg) = test_wg {
                            test_wg.done();
                        }
                    })
                    .expect("start the spill goroutine");
                }
                return;
            }
        }

        let mut status = lock_unpoisoned(&self.status);
        while *status == SpillStatus::Spilling {
            status = self
                .status_changed
                .wait(status)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        drop(status);

        if t.check_exceed() {
            self.base.trigger_fall_back_action(t);
        }
    }

    /// Go `Reset`.
    fn reset(&self) {
        let mut started = lock_unpoisoned(&self.started);
        self.set_status(SpillStatus::NotSpilled);
        *started = false;
    }
}

/// Go `SpillDiskAction`: spills the container `C` when a tracker exceeds its
/// quota, and falls back to the next action once it has spilled.
pub struct SpillDiskAction<C = RowContainerShared> {
    c: Weak<C>,
    base: Arc<BaseSpillDiskAction>,
}

impl<C: SpillHelper> SpillDiskAction<C> {
    pub(crate) fn new(c: &Arc<C>, base: Arc<BaseSpillDiskAction>) -> Self {
        SpillDiskAction { c: Arc::downgrade(c), base }
    }

    /// Go `getStatus`.
    #[must_use]
    pub fn status(&self) -> SpillStatus {
        self.base.get_status()
    }

    /// Go `WaitForTest`: waits for the spill an action made for a test
    /// started.
    pub fn wait_for_test(&self) {
        if let Some(test_wg) = &self.base.test_wg {
            test_wg.wait();
        }
    }

    pub(crate) fn base(&self) -> &Arc<BaseSpillDiskAction> {
        &self.base
    }
}

impl<C: SpillHelper> ActionOnExceed for SpillDiskAction<C> {
    fn action(&self, t: &Arc<Tracker>) {
        self.base.action(t, &self.c);
    }

    fn set_fallback(&self, a: Option<ArcAction>) {
        self.base.base.set_fallback(a);
    }

    fn get_fallback(&self) -> Option<ArcAction> {
        self.base.base.get_fallback()
    }

    fn get_priority(&self) -> i64 {
        DEF_SPILL_PRIORITY
    }

    fn set_finished(&self) {
        self.base.base.set_finished();
    }

    fn is_finished(&self) -> bool {
        self.base.base.is_finished()
    }
}

/// Go `rowContainerRecord`.
pub(crate) struct RowContainerRecord {
    pub(crate) in_memory: List,
    pub(crate) in_disk: Option<DataInDiskByRows>,
    /// What the spill failed with; a reset keeps it.
    spill_error: Option<String>,
}

impl RowContainerRecord {
    fn check_spill_error(&self) -> Result<(), DiskError> {
        self.spill_error.clone().map_or(Ok(()), |error| Err(DiskError::Owned(error)))
    }
}

enum RowContainerRowInner {
    InMemory { chunk: Chunk, row_index: usize },
    Appended { row_index: usize },
}

/// A row loaded through Go `GetRowAndAppendToChunkIfInDisk`.
///
/// While the container is in memory this value retains shallow column owners,
/// so [`RowContainerRow::row`] remains valid across a later spill without
/// retaining the container lock or touching the caller's scratch chunk. After
/// a spill, the row is decoded into that scratch chunk and this value remembers
/// its row index there.
pub struct RowContainerRow {
    inner: RowContainerRowInner,
}

impl RowContainerRow {
    /// The appended row index, or `None` when the row is still a live
    /// in-memory view.
    #[must_use]
    pub fn appended_row_index(&self) -> Option<usize> {
        match &self.inner {
            RowContainerRowInner::InMemory { .. } => None,
            RowContainerRowInner::Appended { row_index } => Some(*row_index),
        }
    }

    /// Returns the selected row. `appended_chunk` must be the scratch chunk
    /// passed to [`RowContainer::get_row_and_append_to_chunk_if_in_disk`].
    #[must_use]
    pub fn row<'a>(&'a self, appended_chunk: &'a Chunk) -> Row<'a> {
        match &self.inner {
            RowContainerRowInner::InMemory { chunk, row_index } => chunk.get_row(*row_index),
            RowContainerRowInner::Appended { row_index } => appended_chunk.get_row(*row_index),
        }
    }
}

/// The state every handle to a [`RowContainer`] shares.
pub struct RowContainerShared {
    records: RwLock<RowContainerRecord>,
    mem_tracker: Arc<Tracker>,
    disk_tracker: Arc<disk::Tracker>,
    storage: Arc<SpillStorage>,
    action_spill: Mutex<Option<Arc<SpillDiskAction>>>,
}

impl SpillHelper for RowContainerShared {
    fn spill_to_disk(&self) {
        self.spill_to_disk_after(Ok(()));
    }

    fn has_enough_data_to_spill(&self, _: &Tracker) -> bool {
        true
    }
}

impl RowContainerShared {
    fn action(&self) -> Option<Arc<SpillDiskAction>> {
        lock_unpoisoned(&self.action_spill).clone()
    }

    /// Go `spillToDisk`; `prepared` is Go's `preSpillError`.
    pub(crate) fn spill_to_disk_after(&self, prepared: Result<(), DiskError>) {
        let mut records = write_unpoisoned(&self.records);
        if records.in_disk.is_some() {
            return;
        }
        let action = self.action();
        if let Some(action) = &action {
            if action.status() == SpillStatus::SpilledYet {
                // The container has been closed.
                return;
            }
            action.base.set_status(SpillStatus::Spilling);
        }
        tidb_memory::QUERY_FORCE_DISK.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let in_disk = DataInDiskByRows::new(
            records.in_memory.field_types().to_vec(),
            Arc::clone(&self.storage),
        );
        in_disk.disk_tracker().attach_to(&self.disk_tracker);
        records.in_disk = Some(in_disk);
        let spilled = catch_unwind(AssertUnwindSafe(|| -> Result<(), DiskError> {
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/util/chunk/spillToDiskOutOfDiskQuota")
                .is_some_and(|value| value.bool())
            {
                panic!("out of disk quota when spilling");
            }
            prepared?;
            let RowContainerRecord { in_memory, in_disk, .. } = &mut *records;
            let in_disk = in_disk.as_mut().expect("just created");
            for i in 0..in_memory.num_chunks() {
                in_disk.add(in_memory.get_chunk(i))?;
                in_memory.mem_tracker().handle_kill_signal();
            }
            in_memory.clear();
            Ok(())
        }));
        let panicked = match spilled {
            Ok(result) => {
                if let Err(error) = result {
                    records.spill_error = Some(error.to_string());
                }
                None
            }
            Err(payload) => {
                let error = tidb_goruntime::recovered::sprint(payload.as_ref());
                records.spill_error = Some(error.clone());
                Some(error)
            }
        };
        if let Some(action) = &action {
            action.base.set_status(SpillStatus::SpilledYet);
        }
        drop(records);
        if let Some(error) = panicked {
            tidb_logutil::bg_logger().warn(
                "spill to disk failed",
                &[tidb_logutil::zap_stack(), tidb_logutil::zap_error(&error)],
            );
        }
    }

    /// Go `Close`.
    fn close(&self) {
        let mut records = write_unpoisoned(&self.records);
        if let Some(action) = self.action() {
            // So that no later spill does anything.
            action.base.set_status(SpillStatus::SpilledYet);
            action.set_finished();
        }
        self.mem_tracker.detach();
        self.disk_tracker.detach();
        if let Some(mut in_disk) = records.in_disk.take() {
            in_disk.close();
        }
        records.in_memory.clear();
    }
}

impl Drop for RowContainerShared {
    fn drop(&mut self) {
        self.close();
    }
}

/// Go `RowContainer`, with shallow-copy semantics provided by [`Clone`].
#[derive(Clone)]
pub struct RowContainer {
    shared: Arc<RowContainerShared>,
}

impl RowContainer {
    /// Go `NewRowContainer`.
    #[must_use]
    pub fn new(field_types: &[FieldType], chunk_size: usize, storage: Arc<SpillStorage>) -> Self {
        let list = List::new(field_types, chunk_size, chunk_size);
        let mem_tracker = Tracker::new(LABEL_FOR_ROW_CONTAINER, -1);
        list.mem_tracker().attach_to(&mem_tracker);
        RowContainer {
            shared: Arc::new(RowContainerShared {
                records: RwLock::new(RowContainerRecord {
                    in_memory: list,
                    in_disk: None,
                    spill_error: None,
                }),
                mem_tracker,
                disk_tracker: disk::new_tracker(LABEL_FOR_ROW_CONTAINER, -1),
                storage,
                action_spill: Mutex::new(None),
            }),
        }
    }

    /// Go `ShallowCopyWithNewMutex`.
    #[must_use]
    pub fn shallow_copy(&self) -> Self {
        self.clone()
    }

    pub(crate) fn records(&self) -> RwLockReadGuard<'_, RowContainerRecord> {
        read_unpoisoned(&self.shared.records)
    }

    /// Go `SpillToDisk`.
    pub fn spill_to_disk(&self) {
        self.shared.spill_to_disk();
    }

    /// Go `spillToDisk`.
    pub(crate) fn spill_to_disk_after(&self, prepared: Result<(), DiskError>) {
        self.shared.spill_to_disk_after(prepared);
    }

    /// Go `Reset`.
    pub fn reset(&self) {
        let mut records = write_unpoisoned(&self.shared.records);
        if let Some(mut in_disk) = records.in_disk.take() {
            in_disk.close();
            if let Some(action) = self.shared.action() {
                action.base.reset();
            }
        } else {
            records.in_memory.reset();
        }
    }

    /// Go `alreadySpilled` and `AlreadySpilledSafeForTest`.
    #[must_use]
    pub fn already_spilled(&self) -> bool {
        self.records().in_disk.is_some()
    }

    /// Go `NumRow`.
    #[must_use]
    pub fn num_row(&self) -> usize {
        let records = self.records();
        match &records.in_disk {
            Some(in_disk) => in_disk.len(),
            None => records.in_memory.len(),
        }
    }

    /// Whether the container holds no rows.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.num_row() == 0
    }

    /// Go `NumRowsOfChunk`.
    #[must_use]
    pub fn num_rows_of_chunk(&self, chk_id: usize) -> usize {
        let records = self.records();
        match &records.in_disk {
            Some(in_disk) => in_disk.num_rows_of_chunk(chk_id),
            None => records.in_memory.num_rows_of_chunk(chk_id),
        }
    }

    /// Go `NumChunks`.
    #[must_use]
    pub fn num_chunks(&self) -> usize {
        let records = self.records();
        match &records.in_disk {
            Some(in_disk) => in_disk.num_chunks(),
            None => records.in_memory.num_chunks(),
        }
    }

    /// Go `Add`.
    pub fn add(&self, chk: Chunk) -> Result<(), DiskError> {
        let mut records = write_unpoisoned(&self.shared.records);
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/util/chunk/testRowContainerDeadLock")
            .is_some_and(|value| value.bool())
        {
            tidb_goruntime::proc::sleep(std::time::Duration::from_secs(1));
        }
        if records.in_disk.is_some() {
            records.check_spill_error()?;
            records.in_disk.as_mut().expect("just checked").add(&chk)
        } else {
            records.in_memory.add(chk);
            Ok(())
        }
    }

    /// Go `AllocChunk`.
    pub fn alloc_chunk(&self) -> Chunk {
        write_unpoisoned(&self.shared.records)
            .in_memory
            .alloc_chunk()
    }

    /// The spill error or what `disk` reads once the container has spilled,
    /// and what `memory` shares until then: sharing a chunk's columns changes
    /// the chunk, so it takes the write lock.
    fn read<T>(
        &self,
        disk: impl FnOnce(&DataInDiskByRows) -> Result<T, DiskError>,
        memory: impl FnOnce(&mut List) -> T,
    ) -> Result<T, DiskError> {
        let records = self.records();
        if let Some(in_disk) = &records.in_disk {
            records.check_spill_error()?;
            return disk(in_disk);
        }
        drop(records);
        let mut records = write_unpoisoned(&self.shared.records);
        // It can have spilled in between.
        if let Some(in_disk) = &records.in_disk {
            records.check_spill_error()?;
            return disk(in_disk);
        }
        Ok(memory(&mut records.in_memory))
    }

    /// Go `GetChunk`: a chunk in memory is shared ([`Chunk::alias`]), a
    /// spilled one read back.
    pub fn get_chunk(&self, chk_idx: usize) -> Result<Chunk, DiskError> {
        self.read(
            |in_disk| in_disk.get_chunk(chk_idx),
            |in_memory| in_memory.get_chunk_mut(chk_idx).alias(),
        )
    }

    /// Every chunk, shared as [`Self::get_chunk`] shares one, while the
    /// container is in memory; `None` once it has spilled. A reader that
    /// follows many [`RowPtr`]s takes the container's lock once for all.
    pub fn alias_chunks(&self) -> Option<Vec<Chunk>> {
        let mut records = write_unpoisoned(&self.shared.records);
        if records.in_disk.is_some() {
            return None;
        }
        let in_memory = &mut records.in_memory;
        Some((0..in_memory.num_chunks()).map(|index| in_memory.get_chunk_mut(index).alias()).collect())
    }

    /// Go `GetRowAndAppendToChunkIfInDisk`: a row in memory is shared and
    /// leaves `chk` untouched, a spilled one is appended to `chk`.
    pub fn get_row_and_append_to_chunk_if_in_disk(
        &self,
        ptr: RowPtr,
        chk: &mut Chunk,
    ) -> Result<RowContainerRow, DiskError> {
        let inner = self.read(
            |in_disk| {
                in_disk
                    .get_row_and_append_to_existing_chunk(ptr, chk)
                    .map(|row_index| RowContainerRowInner::Appended { row_index })
            },
            |in_memory| {
                let (chunk, row_index) = in_memory.alias_row_owner(ptr);
                RowContainerRowInner::InMemory { chunk, row_index }
            },
        )?;
        Ok(RowContainerRow { inner })
    }

    /// Visits a row without manufacturing an alias snapshot when the
    /// container is still in memory. Hash joins call this for every bucket
    /// candidate; the read guard keeps the source chunk stable for the
    /// duration of the callback and lets the common path read its columns
    /// directly. A spilled row follows the existing reusable decode path.
    pub fn with_row<T>(
        &self,
        ptr: RowPtr,
        chk: &mut Chunk,
        f: impl FnOnce(Row<'_>) -> T,
    ) -> Result<T, DiskError> {
        let records = self.records();
        if let Some(in_disk) = &records.in_disk {
            records.check_spill_error()?;
            // Go gives each probe worker its own `chkBuf` and reuses it for
            // one candidate set. This callback consumes the row before it
            // returns, so retaining older decoded rows only fills the scratch
            // chunk and eventually forces a replacement allocation.
            chk.reset();
            let row_index = in_disk.get_row_and_append_to_existing_chunk(ptr, chk)?;
            return Ok(f(chk.get_row(row_index)));
        }
        Ok(f(records.in_memory.get_row(ptr)))
    }

    /// Go `GetRowAndAlwaysAppendToChunk`.
    pub fn get_row_and_always_append_to_chunk(
        &self,
        ptr: RowPtr,
        chk: &mut Chunk,
    ) -> Result<usize, DiskError> {
        let loaded = self.get_row_and_append_to_chunk_if_in_disk(ptr, chk)?;
        match loaded.inner {
            RowContainerRowInner::InMemory { chunk, row_index } => {
                chk.append_row(chunk.get_row(row_index));
                Ok(chk.num_rows() - 1)
            }
            RowContainerRowInner::Appended { row_index } => Ok(row_index),
        }
    }

    /// Returns an owned copy of the configured field types.
    #[must_use]
    pub fn field_types(&self) -> Vec<FieldType> {
        self.records()
            .in_memory
            .field_types()
            .to_vec()
    }

    /// Go `GetMemTracker`.
    #[must_use]
    pub fn mem_tracker(&self) -> &Arc<Tracker> {
        &self.shared.mem_tracker
    }

    /// Go `GetDiskTracker`.
    #[must_use]
    pub fn disk_tracker(&self) -> &Arc<disk::Tracker> {
        &self.shared.disk_tracker
    }

    /// Go `records.spillError`: what the spill failed with.
    #[must_use]
    pub fn spill_error(&self) -> Option<String> {
        self.records().spill_error.clone()
    }

    /// Go `Close`.
    pub fn close(&self) {
        self.shared.close();
    }

    fn new_action(&self, test_wg: Option<Arc<WaitGroup>>) -> Arc<SpillDiskAction> {
        let base = BaseSpillDiskAction { test_wg, ..Default::default() };
        Arc::new(SpillDiskAction::new(&self.shared, Arc::new(base)))
    }

    /// Go `ActionSpill`.
    pub fn action_spill(&self) -> Arc<SpillDiskAction> {
        let mut action = lock_unpoisoned(&self.shared.action_spill);
        Arc::clone(action.get_or_insert_with(|| self.new_action(None)))
    }

    /// Go `ActionSpillForTest`: an action whose spill
    /// [`SpillDiskAction::wait_for_test`] waits for.
    pub fn action_spill_for_test(&self) -> Arc<SpillDiskAction> {
        let action = self.new_action(Some(Arc::new(WaitGroup::new())));
        *lock_unpoisoned(&self.shared.action_spill) = Some(Arc::clone(&action));
        action
    }

    #[cfg(test)]
    pub(crate) fn set_spill_error_for_test(&self, message: impl Into<String>) {
        write_unpoisoned(&self.shared.records).spill_error = Some(message.into());
    }
}

/// Go `iterator4RowContainer`: the row iterator over a [`RowContainer`].
///
/// NOT a [`crate::iterator::ChunkIterator`]. That trait promises rows valid
/// for the ITERATOR'S OWN lifetime parameter, which an in-memory container can
/// honour but a spilled one cannot: a spilled row is decoded into a chunk this
/// iterator owns, so it lives exactly as long as the borrow of `self`. The
/// cursor arithmetic below is Go's, line for line, and `end` is `None` for the
/// same reason it is in `iterator.rs`.
pub struct Iterator4RowContainer<'a> {
    c: &'a RowContainer,
    chk_idx: usize,
    /// Go starts `Begin` at `rowIdx = -1`, so this is signed.
    row_idx: isize,
    /// The chunk the current row is in, with its index: shared with the
    /// container while that is in memory, else read back whole.
    chunk: Option<(usize, Chunk)>,
    err: Option<String>,
}

impl<'a> Iterator4RowContainer<'a> {
    /// Go `NewIterator4RowContainer`.
    pub fn new(c: &'a RowContainer) -> Self {
        Iterator4RowContainer {
            c,
            chk_idx: 0,
            row_idx: 0,
            chunk: None,
            err: None,
        }
    }

    /// Go `Len`.
    #[must_use]
    pub fn len(&self) -> usize {
        self.c.num_row()
    }

    /// Whether the container has no rows.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Go `Error`.
    #[must_use]
    pub fn error(&self) -> Option<&str> {
        self.err.as_deref()
    }

    /// Go `ReachEnd`.
    pub fn reach_end(&mut self) {
        self.chk_idx = self.c.num_chunks();
        self.row_idx = 0;
    }

    /// Go `setNextPtr`.
    fn set_next_ptr(&mut self) {
        self.row_idx += 1;
        if self.row_idx as usize == self.c.num_rows_of_chunk(self.chk_idx) {
            self.row_idx = 0;
            self.chk_idx += 1;
        }
    }

    /// Go `Begin`.
    pub fn begin(&mut self) -> Option<Row<'_>> {
        self.chk_idx = 0;
        self.row_idx = -1;
        self.next_row()
    }

    /// Go `Next`.
    ///
    /// Go's `Next` moves the cursor and calls `Current`, which re-reads the
    /// row; the read happens here instead, because it needs `&mut self` to
    /// hold the decoded row. `Current` then returns what this read produced,
    /// which is what Go's re-read would produce.
    pub fn next_row(&mut self) -> Option<Row<'_>> {
        if self.chk_idx >= self.c.num_chunks() {
            self.reach_end();
            return None;
        }
        self.set_next_ptr();
        self.load_current();
        self.current()
    }

    /// How many rows precede `Current`; [`Self::len`] at the end.
    pub(crate) fn position(&self) -> usize {
        let before: usize = (0..self.chk_idx).map(|chunk| self.c.num_rows_of_chunk(chunk)).sum();
        before + usize::try_from(self.row_idx).unwrap_or(0)
    }

    /// Makes the row [`Self::position`] counted `Current`.
    pub(crate) fn seek(&mut self, mut position: usize) {
        self.chk_idx = 0;
        while self.chk_idx < self.c.num_chunks() {
            let rows = self.c.num_rows_of_chunk(self.chk_idx);
            if position < rows {
                self.row_idx = position as isize;
                self.load_current();
                return;
            }
            position -= rows;
            self.chk_idx += 1;
        }
        self.reach_end();
    }

    /// The read half of Go's `Current`.
    fn load_current(&mut self) {
        if self.row_idx < 0 || self.chk_idx >= self.c.num_chunks() {
            return;
        }
        if self.chunk.as_ref().is_some_and(|(index, _)| *index == self.chk_idx) {
            return;
        }
        match self.c.get_chunk(self.chk_idx) {
            Ok(chunk) => self.chunk = Some((self.chk_idx, chunk)),
            Err(error) => {
                self.err = Some(error.to_string());
                self.reach_end();
            }
        }
    }

    /// Go `Current`.
    #[must_use]
    pub fn current(&self) -> Option<Row<'_>> {
        if self.row_idx < 0 || self.chk_idx >= self.c.num_chunks() {
            return None;
        }
        self.chunk
            .as_ref()
            .map(|(_, chunk)| chunk.get_row(self.row_idx as usize))
    }

    /// Go `End`: the invalid end position.
    #[must_use]
    pub fn end(&self) -> Option<Row<'_>> {
        None
    }
}

#[cfg(test)]
#[path = "row_container_tests.rs"]
mod tests;
