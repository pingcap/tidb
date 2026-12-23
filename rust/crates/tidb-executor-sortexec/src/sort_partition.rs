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

//! `pkg/executor/sortexec/sort_partition.go` + the `sortPartitionSpillDiskAction`
//! half of `sort_spill.go`: one run of the external sort.
//!
//! A partition collects rows in memory until the statement's memory quota is
//! exceeded. At that point it SORTS what it holds, writes the sorted rows out
//! to a [`DataInDiskByChunks`] spill file, releases the memory, and the sort
//! starts a fresh partition. Each partition is therefore a sorted run, and the
//! final output is a multi-way merge of the runs (`sort.go`
//! `externalSorting`).
//!
//! For the explicit unparallel test path, Go's
//! `sortPartitionSpillDiskAction.Action` spawns a goroutine that performs the
//! spill while other goroutines wait on a condition variable. The Rust
//! unparallel path raises a flag
//! ([`SpillDiskAction::need_spill`]) and the fetch loop performs the spill
//! itself at the next safe point -- which is the same point Go's `add`
//! observes `isSpillTriggered()` and rolls to a new partition. There is no
//! window in which rows are added to a partition that is being spilled,
//! because that path has no second thread. Go's default parallel sort lives
//! in [`crate::parallel_sort`]; TopN spill lives in [`crate::topn_spill`].

use std::cmp::Ordering;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_chunk::chunk_in_disk::DataInDiskByChunks;
use tidb_datatype::{Datum, FieldType};
use tidb_exprctx::Columns;
use tidb_disk as disk;
use tidb_memory::{
    ActionOnExceed, ArcAction, BaseOomAction, Tracker, DEF_SPILL_PRIORITY, LABEL_FOR_ROW_CONTAINER,
};
use tidb_spill_storage::SpillStorage;

use tidb_driver_error::ExecError;
use tidb_variable::mem_quota::StatementMemory;
use crate::{compare_rows, eval_sort_key};
use tidb_expression_aggregation::ByItems;
use tidb_chunk::compare::{ColumnCompareFunc, KeyPrefix};
use tidb_chunk::ColumnRead;

/// Go `spillChunkSize`: rows per chunk written to the spill file.
pub const SPILL_CHUNK_SIZE: usize = 1024;
/// Go `signalCheckpointForSort`: comparator calls between SQL-killer polls in
/// a serial sort partition.
const SIGNAL_CHECKPOINT_FOR_SORT: u64 = 10_240;
/// Go `sortPartitionSpillDiskAction`: the `ActionOnExceed` a spilling sort
/// registers on the session tracker.
///
/// Go's `executeAction` spills only when the partition holds enough data
/// (`hasEnoughDataToSpill`: more than `spillLimit`, itself a tenth of the
/// query quota) -- otherwise a query whose overrun comes from somewhere else
/// would open a spill file per chunk. When the partition is too small the
/// action falls through to whatever action it replaced, which for a `CANCEL`
/// session is the 8175 cancellation.
pub struct SpillDiskAction {
    base: BaseOomAction,
    /// Raised for the fetch loop to observe; see the module doc.
    need_spill: Arc<AtomicBool>,
    /// The current partition's memory tracker, which `hasEnoughDataToSpill`
    /// reads.
    partition_tracker: Arc<Tracker>,
    /// Go `sortPartition.spillLimit`.
    spill_limit: i64,
}

impl SpillDiskAction {
    fn has_enough_data_to_spill(&self) -> bool {
        self.partition_tracker.bytes_consumed() > self.spill_limit
    }
}

impl ActionOnExceed for SpillDiskAction {
    fn action(&self, t: &Arc<Tracker>) {
        // Go's action first does `for getIsSpillingNoLock() { cond.Wait() }`:
        // once a spill is under way, no consumer may fall through to the
        // cancellation, because the memory is about to be released. This tier
        // cannot block (the spill runs on this same thread, a few rows later),
        // so it returns instead of waiting -- the same outcome, no cancel.
        if self.need_spill.load(SeqCst) {
            return;
        }
        if self.has_enough_data_to_spill() {
            tracing::info!(
                consumed = t.bytes_consumed(),
                quota = t.get_bytes_limit(),
                "memory exceeds quota, spill to disk now."
            );
            self.need_spill.store(true, SeqCst);
            return;
        }
        // Go: `if !t.CheckExceed() { return nil }` then `return s.GetFallback()`
        // -- the caller runs the fallback. Running it here is the same chain.
        if !t.check_exceed() {
            return;
        }
        if let Some(fallback) = self.get_fallback() {
            fallback.action(t);
        }
    }

    fn set_fallback(&self, a: Option<ArcAction>) {
        self.base.set_fallback(a);
    }

    fn get_fallback(&self) -> Option<ArcAction> {
        self.base.get_fallback()
    }

    fn get_priority(&self) -> i64 {
        DEF_SPILL_PRIORITY
    }

    fn set_finished(&self) {
        self.base.set_finished();
    }

    fn is_finished(&self) -> bool {
        self.base.is_finished()
    }
}

/// A row of a partition: where it is, and the start of its sort key.
#[derive(Clone, Copy)]
struct SortRow {
    /// The first sort key's [`KeyPrefix`], reversed for a descending key, so
    /// rows with different prefixes are ordered by them. Set by the sort.
    prefix: u64,
    chunk: u32,
    row: u32,
}

impl SortRow {
    fn new(chunk: usize, row: usize) -> Self {
        let position = |index| u32::try_from(index).expect("a partition holds fewer than 2^32 chunks and rows per chunk");
        Self { prefix: 0, chunk: position(chunk), row: position(row) }
    }

    fn chunk(self) -> usize {
        self.chunk as usize
    }

    fn row(self) -> usize {
        self.row as usize
    }

    fn of(self, chunks: &[Chunk]) -> tidb_chunk::row::Row<'_> {
        chunks[self.chunk()].get_row(self.row())
    }

    /// The order of the two rows' prefixes, or `full`'s where they tie.
    #[inline]
    fn compare(self, other: Self, full: impl FnOnce() -> Result<Ordering, ExecError>) -> Result<Ordering, ExecError> {
        match self.prefix.cmp(&other.prefix) {
            Ordering::Equal => full(),
            ordering => Ok(ordering),
        }
    }
}

/// Go `sortPartition`: one sorted run, in memory or spilled.
pub struct SortPartition {
    field_types: Vec<FieldType>,
    /// The materialized rows, while in memory.
    chunks: Vec<Chunk>,
    /// Every row, permuted into sorted order by [`SortPartition::sort`].
    rows: Vec<SortRow>,
    sorted: bool,
    /// Go `inDisk`: `None` until the spill fires.
    in_disk: Option<DataInDiskByChunks>,
    /// Go `memTracker`, attached to the sort's operator tracker.
    mem_tracker: Arc<Tracker>,
    /// Go `diskTracker`.
    disk_tracker: Arc<disk::Tracker>,
    /// The statement's immutable physical spill authority.
    spill_storage: Arc<SpillStorage>,
    spill_chunk_size: usize,

    // --- read cursor (Go `sliceIter` in memory, `dataCursor` on disk) ---
    cursor: usize,
    disk_chunk_idx: usize,
    disk_chunk: Option<Chunk>,
    disk_row: usize,
    /// The key of the row the cursor currently sits on, for the multi-way
    /// merge to compare without materializing the row.
    head_key: Option<Vec<Datum>>,
}

impl SortPartition {
    /// Go `newSortPartition`.
    pub fn new(
        field_types: Vec<FieldType>,
        parent: &Arc<Tracker>,
        spill_storage: Arc<SpillStorage>,
    ) -> Self {
        let mem_tracker = Tracker::new(LABEL_FOR_ROW_CONTAINER, -1);
        mem_tracker.attach_to(parent);
        SortPartition {
            field_types,
            chunks: Vec::new(),
            rows: Vec::new(),
            sorted: false,
            in_disk: None,
            mem_tracker,
            disk_tracker: disk::new_tracker(LABEL_FOR_ROW_CONTAINER, -1),
            spill_storage,
            spill_chunk_size: SPILL_CHUNK_SIZE,
            cursor: 0,
            disk_chunk_idx: 0,
            disk_chunk: None,
            disk_row: 0,
            head_key: None,
        }
    }

    /// A partition whose memory the parallel sort's fetcher has already
    /// charged (Go's `parallelSortWorker` holds rows its fetcher accounted on
    /// the sort's tracker), so its own tracker hangs off nothing.
    pub(crate) fn new_detached(field_types: Vec<FieldType>, spill_storage: Arc<SpillStorage>) -> Self {
        SortPartition {
            field_types,
            chunks: Vec::new(),
            rows: Vec::new(),
            sorted: false,
            in_disk: None,
            mem_tracker: Tracker::new(LABEL_FOR_ROW_CONTAINER, -1),
            disk_tracker: disk::new_tracker(LABEL_FOR_ROW_CONTAINER, -1),
            spill_storage,
            spill_chunk_size: SPILL_CHUNK_SIZE,
            cursor: 0,
            disk_chunk_idx: 0,
            disk_chunk: None,
            disk_row: 0,
            head_key: None,
        }
    }

    /// Go `multiWayMerger` over in-memory sorted runs (`memorySource`): one
    /// sorted partition holding every run's rows in merged order. The rows
    /// stay in their chunks, as Go merges `chunk.Row` handles, and compare
    /// through `lessRow`'s key comparators. `check` runs before each merged
    /// row with the loop count (Go's per-row signal and failpoint checks).
    pub(crate) fn merge_sorted_runs<C: Columns>(
        field_types: Vec<FieldType>,
        spill_storage: Arc<SpillStorage>,
        runs: Vec<SortPartition>,
        by_items: &[ByItems],
        compare_funcs: &[Option<ColumnCompareFunc>],
        ctx: &C,
        mut check: impl FnMut(u64) -> Result<(), ExecError>,
    ) -> Result<SortPartition, ExecError> {
        let mut non_empty: Vec<SortPartition> = runs
            .into_iter()
            .filter(|run| {
                debug_assert!(run.sorted && run.in_disk.is_none());
                !run.rows.is_empty()
            })
            .collect();
        if non_empty.is_empty() {
            check(0)?;
            let mut merged = Self::new_detached(field_types, spill_storage);
            merged.sorted = true;
            return Ok(merged);
        }
        if non_empty.len() == 1 {
            let run = non_empty.pop().expect("checked len == 1");
            for loop_count in 0..=(run.rows.len() as u64) {
                check(loop_count)?;
            }
            return Ok(run);
        }
        let runs = non_empty;
        let mut merged = Self::new_detached(field_types, spill_storage);
        // (run, chunk offset of the run in `merged.chunks`, its rows, cursor)
        let mut sources: Vec<(usize, Vec<SortRow>, usize)> = Vec::with_capacity(runs.len());
        for run in runs {
            debug_assert!(run.sorted && run.in_disk.is_none());
            let offset = merged.chunks.len();
            merged.chunks.extend(run.chunks);
            sources.push((offset, run.rows, 0));
        }
        let head = |sources: &[(usize, Vec<SortRow>, usize)], run: usize| {
            let (offset, rows, cursor) = &sources[run];
            rows.get(*cursor).map(|&row| SortRow { prefix: row.prefix, ..SortRow::new(offset + row.chunk(), row.row()) })
        };
        let mut heads: Vec<(usize, SortRow)> = (0..sources.len())
            .filter_map(|run| head(&sources, run).map(|position| (run, position)))
            .collect();
        let chunks = &merged.chunks;
        let mut compare_error = None;
        let mut less = |&(_, left): &(usize, SortRow), &(_, right): &(usize, SortRow)| {
            match left.compare(right, || {
                compare_rows(by_items, compare_funcs, ctx, left.of(chunks), right.of(chunks))
            }) {
                Ok(ordering) => ordering == Ordering::Less,
                Err(error) => {
                    compare_error.get_or_insert(error);
                    false
                }
            }
        };
        let total: usize = sources.iter().map(|(_, rows, _)| rows.len()).sum();
        let mut merged_rows = Vec::with_capacity(total);
        tidb_goruntime::go_heap::init(&mut heads, &mut less);
        let mut loop_count = 0u64;
        loop {
            check(loop_count)?;
            loop_count += 1;
            let Some(&(run, position)) = heads.first() else {
                break;
            };
            merged_rows.push(position);
            sources[run].2 += 1;
            match head(&sources, run) {
                Some(next) => {
                    heads[0].1 = next;
                    tidb_goruntime::go_heap::fix(&mut heads, 0, &mut less);
                }
                None => {
                    tidb_goruntime::go_heap::remove(&mut heads, 0, &mut less);
                }
            }
        }
        if let Some(error) = compare_error {
            return Err(error);
        }
        merged.rows = merged_rows;
        merged.sorted = true;
        Ok(merged)
    }

    /// Go `parallelSortWorker.keyColumnsLess`'s sort: the batch sort with the
    /// parallel worker's signal checkpoint.
    pub(crate) fn sort_with_checkpoint<C: Columns>(
        &mut self,
        by_items: &[ByItems],
        compare_funcs: &[Option<ColumnCompareFunc>],
        ctx: &C,
        memory: &StatementMemory,
        checkpoint: u64,
    ) -> Result<(), ExecError> {
        self.sort_impl(by_items, compare_funcs, ctx, Some((memory, checkpoint)))
    }

    /// Attaches this run's disk tracker under the sort's (Go
    /// `inDisk.GetDiskTracker().AttachTo(sortExec.diskTracker)`).
    pub(crate) fn attach_disk_tracker(&self, parent: &Arc<disk::Tracker>) {
        self.disk_tracker.attach_to(parent);
    }

    /// Test hook for Go `SetSmallSpillChunkSizeForTest`.
    pub fn set_small_spill_chunk_size_for_test(&mut self, size: usize) {
        self.spill_chunk_size = size;
    }

    /// Go `sortPartition.getMemTracker`.
    pub fn mem_tracker(&self) -> &Arc<Tracker> {
        &self.mem_tracker
    }

    /// Go `sortPartition.getDiskTracker`.
    pub fn disk_tracker(&self) -> &Arc<disk::Tracker> {
        &self.disk_tracker
    }

    /// Whether this partition's rows live on disk (Go `isSpillTriggered`).
    pub fn is_spill_triggered(&self) -> bool {
        self.in_disk.is_some()
    }

    /// Rows the read cursor has not passed yet (in memory).
    pub(crate) fn num_unread_rows(&self) -> usize {
        match &self.in_disk {
            Some(in_disk) => in_disk.num_rows() as usize,
            None => self.rows.len() - self.cursor,
        }
    }

    /// Rows held, in memory or on disk.
    pub fn num_rows(&self) -> usize {
        match &self.in_disk {
            Some(in_disk) => in_disk.num_rows() as usize,
            None => self.rows.len(),
        }
    }

    /// Go `sortPartition.add`: materialize `chk`'s rows and account for them.
    ///
    /// Go stores `chunk.Row` handles into the caller's chunk and charges
    /// `chunk.RowSize*rowNum + chk.MemoryUsage()`; this port owns the chunk,
    /// which is the same memory, charged the same way.
    pub fn add(&mut self, chunk: Chunk) -> Result<(), tidb_memory::KillStop> {
        let rows = i64::try_from(chunk.num_rows()).unwrap_or(i64::MAX);
        let consumed = chunk.memory_usage() + tidb_chunk::row::ROW_SIZE * rows;
        let chunk_index = self.chunks.len();
        self.rows
            .extend((0..chunk.num_rows()).map(|row_index| SortRow::new(chunk_index, row_index)));
        self.chunks.push(chunk);
        self.sorted = false;
        // Commit the complete chunk before its quota action can observe it.
        self.mem_tracker.consume(consumed)
    }

    /// Go `sortPartition.sortNoLock`: order the rows this partition holds.
    ///
    pub fn sort<C: Columns>(
        &mut self,
        by_items: &[ByItems],
        compare_funcs: &[Option<ColumnCompareFunc>],
        ctx: &C,
    ) -> Result<(), ExecError> {
        self.sort_no_lock(by_items, compare_funcs, ctx, None)
    }

    /// Statement-aware variant of [`Self::sort`] that mirrors Go's
    /// `sortPartition.keyColumnsLess` signal checkpoint while the serial sort
    /// comparator is running.
    pub fn sort_with_memory<C: Columns>(
        &mut self,
        by_items: &[ByItems],
        compare_funcs: &[Option<ColumnCompareFunc>],
        ctx: &C,
        memory: &StatementMemory,
    ) -> Result<(), ExecError> {
        self.sort_no_lock(
            by_items,
            compare_funcs,
            ctx,
            Some((memory, SIGNAL_CHECKPOINT_FOR_SORT)),
        )
    }

    /// Go `sortPartition.sortNoLock`: a panic while sorting is recovered
    /// into the returned error.
    fn sort_no_lock<C: Columns>(
        &mut self,
        by_items: &[ByItems],
        compare_funcs: &[Option<ColumnCompareFunc>],
        ctx: &C,
        memory: Option<(&StatementMemory, u64)>,
    ) -> Result<(), ExecError> {
        if self.sorted {
            return Ok(());
        }
        tidb_driver_error::panic_recovery::recover_executor_panic(|| {
            tidb_failpoint::inject(
                "github.com/pingcap/tidb/pkg/executor/sortexec/errorDuringSortRowContainer",
                |value| {
                    if value.bool() {
                        panic!("sort meet error");
                    }
                },
            );
            self.sort_impl(by_items, compare_funcs, ctx, memory)
        })
    }

    fn sort_impl<C: Columns>(
        &mut self,
        by_items: &[ByItems],
        compare_funcs: &[Option<ColumnCompareFunc>],
        ctx: &C,
        memory: Option<(&StatementMemory, u64)>,
    ) -> Result<(), ExecError> {
        if self.sorted {
            return Ok(());
        }
        let chunks = &self.chunks;
        // Go's row handles point straight at their chunk columns. Retain the
        // equivalent Rust read views for the whole sort so the comparator
        // neither reopens a ColumnSlot nor copies a shared variable-width
        // cell on every comparison.
        let column_views: Vec<Option<Vec<ColumnRead<'_>>>> = by_items
            .iter()
            .enumerate()
            .map(|(index, item)| {
                compare_funcs[index].as_ref()?;
                let column = usize::try_from(item.expr.as_column()?.index).ok()?;
                chunks
                    .iter()
                    .all(|chunk| column < chunk.num_cols())
                    .then(|| chunks.iter().map(|chunk| chunk.column(column)).collect())
            })
            .collect();
        // A string key whose every chunk column has owned storage compares
        // through cells borrowed once (bytes, offsets and null bitmap): a
        // comparison is two slice reads and the collation, where the
        // column comparator re-resolves the storage for each cell.
        let string_views: Vec<Option<(tidb_datatype::Collator, Vec<tidb_chunk::column::VarCellsView<'_>>)>> = by_items
            .iter()
            .zip(&column_views)
            .map(|(item, columns)| {
                let collator = tidb_chunk::compare::string_key_collator(item.expr.as_column()?.get_static_type()?)?;
                let views = columns.as_ref()?.iter().map(|column| column.var_cells_view()).collect::<Option<Vec<_>>>()?;
                Some((collator, views))
            })
            .collect();
        // The first key that can tell rows apart (a constant cannot) gives
        // each row its prefix.
        let first_key = by_items
            .iter()
            .zip(&column_views)
            .find(|(item, _)| !matches!(item.expr, crate::Expression::Constant(_)));
        if let Some((item, Some(columns))) = first_key {
            let prefix = item.expr.as_column().and_then(|column| column.get_static_type()).map_or(KeyPrefix::Undecided, KeyPrefix::of);
            let descending = if item.desc { u64::MAX } else { 0 };
            for row in &mut self.rows {
                row.prefix = prefix.get(&columns[row.chunk()], row.row()) ^ descending;
            }
        }
        let mut sort_err: Option<ExecError> = None;
        let mut compare_count = 0u64;
        // Go `sortPartition.sortNoLock`: `slices.SortFunc(savedRows,
        // keyColumnsCompare)`, the unstable pdqsort. Up to 12 rows it is an
        // insertion sort that never swaps equal keys; beyond that its pivot
        // and pattern schedule decides where tied rows end up, so the port of
        // that schedule (`go_sort_func_by`) is what matches Go.
        tidb_goruntime::go_pdqsort::go_sort_func_by(
            &mut self.rows,
            |&left, &right| {
                if let Some((memory, checkpoint)) = memory {
                    if compare_count >= checkpoint {
                        if let Err(error) = memory.check().map_err(ExecError::from) {
                            if sort_err.is_none() {
                                sort_err = Some(error);
                            }
                            return Ordering::Equal;
                        }
                        compare_count = 0;
                    }
                    // Go `keyColumnsLess` / `parallelSortWorker.keyColumnsLess`.
                    tidb_failpoint::inject(
                        "github.com/pingcap/tidb/pkg/executor/sortexec/SignalCheckpointForSort",
                        |value| {
                            if value.bool() {
                                compare_count += 1024;
                            }
                        },
                    );
                    compare_count += 1;
                }
                let result = left.compare(right, || {
                    let (left_chunk, left_row) = (left.chunk(), left.row());
                    let (right_chunk, right_row) = (right.chunk(), right.row());
                    for (index, item) in by_items.iter().enumerate() {
                        if let Some((collator, views)) = &string_views[index] {
                            let mut ordering = tidb_chunk::compare::compare_var_cells(
                                *collator,
                                &views[left_chunk],
                                left_row,
                                &views[right_chunk],
                                right_row,
                            );
                            if item.desc {
                                ordering = ordering.reverse();
                            }
                            if ordering != Ordering::Equal {
                                return Ok(ordering);
                            }
                            continue;
                        }
                        let ordering = match (&compare_funcs[index], &column_views[index]) {
                            (Some(compare), Some(columns)) => {
                                let mut ordering = compare(
                                    &columns[left_chunk],
                                    left_row,
                                    &columns[right_chunk],
                                    right_row,
                                );
                                if item.desc {
                                    ordering = ordering.reverse();
                                }
                                ordering
                            }
                            _ => compare_rows(
                                std::slice::from_ref(item),
                                std::slice::from_ref(&compare_funcs[index]),
                                ctx,
                                left.of(chunks),
                                right.of(chunks),
                            )?,
                        };
                        if ordering != Ordering::Equal {
                            return Ok(ordering);
                        }
                    }
                    Ok(Ordering::Equal)
                });
                match result {
                    Ok(ordering) => ordering,
                    Err(error) => {
                        if sort_err.is_none() {
                            sort_err = Some(error);
                        }
                        Ordering::Equal
                    }
                }
            },
        );
        if let Some(error) = sort_err {
            return Err(error);
        }
        self.sorted = true;
        Ok(())
    }

    /// Go `sortPartition.spillToDisk` + `spillToDiskImpl`: sort, write every
    /// row out in sorted order, then release the in-memory rows.
    pub fn spill_to_disk<C: Columns>(
        &mut self,
        by_items: &[ByItems],
        compare_funcs: &[Option<ColumnCompareFunc>],
        ctx: &C,
    ) -> Result<(), ExecError> {
        self.sort(by_items, compare_funcs, ctx)?;
        self.spill_sorted_rows_to_disk(None)
    }

    /// Statement-aware serial spill variant. Go sorts a partition with the
    /// same SQL-killer checkpoint before writing its sorted rows to disk.
    pub fn spill_to_disk_with_memory<C: Columns>(
        &mut self,
        by_items: &[ByItems],
        compare_funcs: &[Option<ColumnCompareFunc>],
        ctx: &C,
        memory: &StatementMemory,
    ) -> Result<(), ExecError> {
        self.sort_with_memory(by_items, compare_funcs, ctx, memory)?;
        self.spill_sorted_rows_to_disk(Some(memory))
    }

    fn spill_sorted_rows_to_disk(
        &mut self,
        memory: Option<&StatementMemory>,
    ) -> Result<(), ExecError> {
        self.spill_unread_rows_to_disk(|| match memory {
            // Go's `sortPartition.spillToDiskImpl` invokes
            // `HandleKillSignal` after each full spill chunk.
            Some(memory) => memory.check().map_err(ExecError::from),
            None => Ok(()),
        })
    }

    /// Writes the rows not yet read, in their sorted order, to a spill file
    /// and releases them; `after_full_chunk` runs after each full spill chunk
    /// is written.
    pub(crate) fn spill_unread_rows_to_disk(
        &mut self,
        mut after_full_chunk: impl FnMut() -> Result<(), ExecError>,
    ) -> Result<(), ExecError> {
        if self.rows[self.cursor..].is_empty() {
            // Go `errSpillEmptyChunk`. Reached only if the action fires on a
            // partition that has taken no rows, which the `spillLimit` guard
            // makes unreachable in practice.
            return Err(ExecError::SpillFailed(
                "can not spill empty chunk to disk".to_owned(),
            ));
        }

        let mut in_disk = DataInDiskByChunks::new(
            self.field_types.clone(),
            "",
            Arc::clone(&self.spill_storage),
        );
        in_disk.disk_tracker().attach_to(&self.disk_tracker);
        let mut tmp = Chunk::new_chunk_with_capacity(&self.field_types, self.spill_chunk_size);
        for row in &self.rows[self.cursor..] {
            tmp.append_row(row.of(&self.chunks));
            if tmp.num_rows() >= self.spill_chunk_size {
                in_disk.add(&tmp).map_err(spill_error)?;
                tmp.reset();
                after_full_chunk()?;
            }
        }
        // Go: do not spill an empty tail chunk -- `Add` rejects it.
        if tmp.num_rows() > 0 {
            in_disk.add(&tmp).map_err(spill_error)?;
        }
        self.in_disk = Some(in_disk);

        // Release memory as all data have been spilled to disk.
        self.chunks = Vec::new();
        self.rows = Vec::new();
        self.cursor = 0;
        self.mem_tracker.replace_bytes_used(0)?;
        Ok(())
    }

    /// Positions the cursor on the next unread row and computes its key.
    /// Returns `false` once the partition is exhausted (Go's empty `chunk.Row`).
    pub fn load_head<C: Columns>(
        &mut self,
        by_items: &[ByItems],
        ctx: &C,
    ) -> Result<bool, ExecError> {
        if self.head_key.is_some() {
            return Ok(true);
        }
        if self.in_disk.is_some() {
            if !self.position_disk_cursor()? {
                return Ok(false);
            }
            let chunk = self.disk_chunk.as_ref().expect("positioned chunk");
            self.head_key = Some(eval_sort_key(by_items, ctx, chunk.get_row(self.disk_row))?);
            return Ok(true);
        }
        if self.cursor >= self.rows.len() {
            return Ok(false);
        }
        self.head_key = Some(eval_sort_key(by_items, ctx, self.rows[self.cursor].of(&self.chunks))?);
        Ok(true)
    }

    /// The key of the row the cursor sits on; `load_head` must have run.
    pub fn head_key(&self) -> Option<&[Datum]> {
        self.head_key.as_deref()
    }

    /// Appends the cursor's row to `req` and advances past it.
    pub fn take_head_into(&mut self, req: &mut Chunk) {
        if self.in_disk.is_some() {
            let chunk = self.disk_chunk.as_ref().expect("positioned chunk");
            req.append_row(chunk.get_row(self.disk_row));
            self.disk_row += 1;
        } else {
            req.append_row(self.rows[self.cursor].of(&self.chunks));
            self.cursor += 1;
        }
        self.head_key = None;
    }

    /// Streams one already-sorted run directly into `req`.
    ///
    /// Go's one-partition path advances its slice/disk iterator directly; it
    /// does not build merge-head keys for a merge with no second run.
    pub fn append_sorted_rows_into(
        &mut self,
        req: &mut Chunk,
        limit: usize,
    ) -> Result<(), ExecError> {
        while req.num_rows() < limit {
            if self.in_disk.is_some() {
                if !self.position_disk_cursor()? {
                    break;
                }
                let chunk = self.disk_chunk.as_ref().expect("positioned chunk");
                req.append_row(chunk.get_row(self.disk_row));
                self.disk_row += 1;
            } else {
                // The rows of one output chunk go in column by column.
                let unread = &self.rows[self.cursor..];
                let rows: Vec<_> = unread[..unread.len().min(limit - req.num_rows())]
                    .iter()
                    .map(|row| row.of(&self.chunks))
                    .collect();
                if rows.is_empty() {
                    break;
                }
                req.append_rows(&rows);
                self.cursor += rows.len();
            }
        }
        Ok(())
    }

    /// Go `reloadCursor`: makes sure `disk_chunk`/`disk_row` name a real row.
    fn position_disk_cursor(&mut self) -> Result<bool, ExecError> {
        loop {
            if let Some(chunk) = &self.disk_chunk {
                if self.disk_row < chunk.num_rows() {
                    return Ok(true);
                }
            }
            let in_disk = self.in_disk.as_mut().expect("spilled partition");
            if self.disk_chunk_idx >= in_disk.num_chunks() {
                self.disk_chunk = None;
                return Ok(false);
            }
            let chunk = in_disk
                .get_chunk(self.disk_chunk_idx)
                .map_err(spill_error)?;
            self.disk_chunk_idx += 1;
            self.disk_row = 0;
            self.disk_chunk = Some(chunk);
        }
    }

    /// Go `sortPartition.close`: drops the rows and the spill file and returns
    /// the bytes to the statement's budget.
    pub fn close(&mut self) {
        if let Some(in_disk) = &mut self.in_disk {
            in_disk.close();
        }
        self.in_disk = None;
        self.chunks = Vec::new();
        self.rows = Vec::new();
        self.disk_chunk = None;
        let _ = self.mem_tracker.replace_bytes_used(0);
    }
}

/// Builds the action a sort registers for `partition`, and the flag the fetch
/// loop polls.
pub fn spill_action(
    partition: &SortPartition,
    spill_limit: i64,
) -> (Arc<SpillDiskAction>, Arc<AtomicBool>) {
    let need_spill = Arc::new(AtomicBool::new(false));
    let action = Arc::new(SpillDiskAction {
        base: BaseOomAction::default(),
        need_spill: Arc::clone(&need_spill),
        partition_tracker: Arc::clone(partition.mem_tracker()),
        spill_limit,
    });
    (action, need_spill)
}

fn spill_error(error: tidb_chunk::chunk_in_disk::DiskError) -> ExecError {
    ExecError::SpillFailed(error.to_string())
}
