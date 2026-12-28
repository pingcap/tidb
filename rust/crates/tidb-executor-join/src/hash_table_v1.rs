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

//! Go `pkg/executor/join/hash_table_v1.go`: the build side's rows and the
//! hash table over them that the version 1 hash join probes.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tidb_bitmap::ConcurrentBitmap;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::list::{RowPtr, ROW_PTR_SIZE};
use tidb_chunk::row::Row;
use tidb_chunk::row_container::RowContainer;
use tidb_codec::{equal_chunk_row, hash_chunk_selected, CodecError, Fnv64};
use tidb_datatype::FieldType;
use tidb_driver_error::ExecError;
use tidb_hack::MemAwareMap;
use tidb_memory::{Tracker, LABEL_FOR_ROW_CONTAINER};
use tidb_spill_storage::SpillStorage;

use crate::concurrent_map::{ConcurrentMap, SHARD_COUNT};

/// Go `HashContext`: the keys of one side of a join and the hashes of the
/// chunk at hand.
#[derive(Default)]
pub struct HashContext {
    /// Go `AllTypes`: one type for each key column.
    pub all_types: Vec<FieldType>,
    /// Go `KeyColIdx`.
    pub key_col_idx: Vec<usize>,
    /// Go `NaKeyColIdx`: the null-aware keys of a null-aware anti join, which
    /// has no other ones.
    pub na_key_col_idx: Vec<usize>,
    /// Go `HashVals`.
    pub hash_vals: Vec<Fnv64>,
    /// Go `HasNull`: whether a row has a NULL in one of its keys.
    pub has_null: Vec<bool>,
    na_has_null: Vec<bool>,
    na_col_null_bit_map: Vec<ConcurrentBitmap>,
}

/// Go's error of a key whose hash cannot be computed.
pub fn hash_key_error(error: &CodecError) -> ExecError {
    crate::row_table_builder::bad_number(error)
        .map_or_else(|| ExecError::internal(error.to_string()), ExecError::Eval)
}

impl HashContext {
    /// Go `&HashContext{AllTypes, KeyColIdx, NaKeyColIdx}`.
    #[must_use]
    pub fn new(all_types: Vec<FieldType>, key_col_idx: Vec<usize>, na_key_col_idx: Vec<usize>) -> Self {
        Self { all_types, key_col_idx, na_key_col_idx, ..Self::default() }
    }

    /// Go `InitHash`.
    pub fn init_hash(&mut self, rows: usize) {
        self.has_null.clear();
        self.has_null.resize(rows, false);
        self.hash_vals.clear();
        self.hash_vals.resize(rows, Fnv64::default());
        if self.na_key_col_idx.is_empty() {
            return;
        }
        self.na_has_null.clear();
        self.na_has_null.resize(rows, false);
        let bits = self.na_key_col_idx.len() as isize;
        for bitmap in self.na_col_null_bit_map.iter_mut().take(rows) {
            bitmap.reset(bits);
        }
        // Go `bitmap.NewConcurrentBitmap`.
        while self.na_col_null_bit_map.len() < rows {
            self.na_col_null_bit_map.push(ConcurrentBitmap::new(bits));
        }
    }

    /// Hashes the keys of a chunk's rows, as Go's `PutChunkSelected` and
    /// `join2Chunk` both do: a NULL in a null-aware key is not a NULL of the
    /// row but a bit of [`Self::na_null_bits`].
    ///
    /// # Errors
    ///
    /// A key cannot be hashed.
    pub fn hash_chunk(
        &mut self,
        chk: &Chunk,
        selected: Option<&[bool]>,
        ignore_nulls: &[bool],
    ) -> Result<(), ExecError> {
        self.init_hash(chk.num_rows());
        for (key_idx, &col_idx) in self.key_col_idx.iter().enumerate() {
            let ignore_null = ignore_nulls.get(key_idx).copied().unwrap_or(false);
            hash_chunk_selected(
                &mut self.hash_vals,
                chk,
                &self.all_types[key_idx],
                col_idx,
                &mut self.has_null,
                selected,
                ignore_null,
            )
            .map_err(|error| hash_key_error(&error))?;
        }
        for (key_idx, &col_idx) in self.na_key_col_idx.iter().enumerate() {
            hash_chunk_selected(
                &mut self.hash_vals,
                chk,
                &self.all_types[key_idx],
                col_idx,
                &mut self.has_null,
                selected,
                false,
            )
            .map_err(|error| hash_key_error(&error))?;
            for (row_idx, has_null) in self.has_null.iter_mut().enumerate() {
                if std::mem::take(has_null) {
                    self.na_col_null_bit_map[row_idx].unsafe_set(key_idx as isize);
                    self.na_has_null[row_idx] = true;
                }
            }
        }
        Ok(())
    }

    /// Which null-aware keys of a row are NULL, when one is.
    pub(crate) fn na_null_bits(&self, row_idx: usize) -> Option<&ConcurrentBitmap> {
        self.na_has_null[row_idx].then(|| &self.na_col_null_bit_map[row_idx])
    }
}

/// Go `*entry` as a map's value: an entry's place in its [`EntryStore`]. A
/// word wide, as Go's pointer is, for the map's memory accounting.
pub type EntryRef = usize;

/// Go `entry`.
#[derive(Clone, Copy, Debug)]
struct Entry {
    ptr: RowPtr,
    next: Option<std::num::NonZeroUsize>,
}

const ENTRY_SIZE: i64 = size_of::<Entry>() as i64;
/// Go `initialEntrySliceLen`.
const INITIAL_ENTRY_SLICE_LEN: usize = 64;
/// Go `maxEntrySliceLen`.
const MAX_ENTRY_SLICE_LEN: usize = 8192;
/// Go `unsafe.Sizeof(entryStore{})`.
const ENTRY_STORE_SIZE: i64 = 32;

/// Go `entryStore`: every entry of a hash table. Go fills slices of 64 to
/// 8,192 entries, whose sizes are what it charges; here they are one vector.
#[derive(Debug)]
pub struct EntryStore {
    entries: Vec<Entry>,
    /// How many entries fit in the slices Go has allocated.
    allocated: usize,
    last_slice_len: usize,
}

impl EntryStore {
    /// Go `newEntryStore`.
    fn new() -> Self {
        Self {
            entries: Vec::new(),
            allocated: INITIAL_ENTRY_SLICE_LEN,
            last_slice_len: INITIAL_ENTRY_SLICE_LEN,
        }
    }

    /// Go `GetStore`, with the row the entry is for: the new entry, and the
    /// bytes of the slice it needed.
    pub(crate) fn get_store(&mut self, ptr: RowPtr) -> (EntryRef, i64) {
        let mut mem_delta = 0;
        if self.entries.len() == self.allocated {
            self.last_slice_len = (self.last_slice_len * 2).min(MAX_ENTRY_SLICE_LEN);
            self.allocated += self.last_slice_len;
            mem_delta = ENTRY_SIZE * self.last_slice_len as i64;
        }
        self.entries.push(Entry { ptr, next: None });
        (self.entries.len() - 1, mem_delta)
    }

    /// Go `value.Next = oldValue`.
    pub(crate) fn set_next(&mut self, entry: EntryRef, next: Option<EntryRef>) {
        self.entries[entry].next = next.map(|next| std::num::NonZeroUsize::MIN.saturating_add(next));
    }

    /// Go `for ; e != nil; e = e.Next`: the rows of a key, the last one put
    /// first.
    fn rows(&self, head: Option<EntryRef>) -> impl Iterator<Item = RowPtr> + '_ {
        std::iter::successors(head.map(|head| &self.entries[head]), |entry| {
            entry.next.map(|next| &self.entries[next.get() - 1])
        })
        .map(|entry| entry.ptr)
    }
}

/// Go `unsafeHashTable`: a hash table one goroutine uses.
pub struct UnsafeHashTable {
    entry_store: EntryStore,
    hash_map: MemAwareMap<u64, EntryRef>,
}

impl UnsafeHashTable {
    /// Go `newUnsafeHashTable`.
    #[must_use]
    pub fn new(est_count: usize) -> Self {
        Self { entry_store: EntryStore::new(), hash_map: MemAwareMap::new(est_count) }
    }

    /// Go `Put`.
    pub fn put(&mut self, hash_key: u64, row_ptr: RowPtr) {
        let (new_entry, _) = self.entry_store.get_store(row_ptr);
        let (old_entry, _) = self.hash_map.replace(hash_key, new_entry);
        self.entry_store.set_next(new_entry, old_entry);
    }

    /// Go `Get`.
    pub fn get(&self, hash_key: u64) -> impl Iterator<Item = RowPtr> + '_ {
        self.entry_store.rows(self.hash_map.get(&hash_key).copied())
    }
}

/// Go `concurrentMapHashTable`: the hash table a hash join's build side is,
/// which its probe workers share.
pub struct ConcurrentMapHashTable {
    hash_map: ConcurrentMap,
    entry_store: EntryStore,
    /// The memory delta since the last [`Self::get_and_clean_memory_delta`].
    mem_delta: i64,
}

impl ConcurrentMapHashTable {
    /// Go `unsafe.Sizeof(concurrentMapHashTable{})`.
    const SIZE: i64 = 48;
    /// Go `unsafe.Sizeof(concurrentMapShared{})`.
    const SHARD_SIZE: i64 = 56;

    /// Go `NewConcurrentMapHashTable`.
    #[must_use]
    pub fn new() -> Self {
        let hash_map = ConcurrentMap::new();
        let mem_delta = Self::SIZE
            + SHARD_COUNT as i64 * Self::SHARD_SIZE
            + hash_map.bytes() as i64
            + ENTRY_STORE_SIZE
            + ENTRY_SIZE * INITIAL_ENTRY_SLICE_LEN as i64;
        Self { hash_map, entry_store: EntryStore::new(), mem_delta }
    }

    /// Go `Len`: how many rows were put.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entry_store.entries.len()
    }

    /// Whether no row was put.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Go `Put`.
    pub fn put(&mut self, hash_key: u64, row_ptr: RowPtr) {
        let (new_entry, mem_delta) = self.entry_store.get_store(row_ptr);
        self.mem_delta += mem_delta + self.hash_map.insert(hash_key, new_entry, &mut self.entry_store);
    }

    /// Go `Get`: the rows of a key, the last one put first.
    pub fn get(&self, hash_key: u64) -> impl Iterator<Item = RowPtr> + '_ {
        self.entry_store.rows(self.hash_map.get(hash_key))
    }

    /// Go `Iter`: every row.
    pub fn iter(&self, mut traverse: impl FnMut(u64, RowPtr)) {
        self.hash_map.iter_cb(|key, head| {
            for ptr in self.entry_store.rows(Some(head)) {
                traverse(key, ptr);
            }
        });
    }

    /// Go `GetAndCleanMemoryDelta`.
    pub fn get_and_clean_memory_delta(&mut self) -> i64 {
        std::mem::take(&mut self.mem_delta)
    }
}

impl Default for ConcurrentMapHashTable {
    fn default() -> Self {
        Self::new()
    }
}

/// Go `naEntry`: a build row with a NULL in a null-aware key.
struct NaEntry {
    ptr: RowPtr,
    null_bit_map: ConcurrentBitmap,
}

/// Go `hashRowContainer`: the build side's rows and the hash table over them.
/// The build worker fills it; each probe worker then reads it through a
/// [`RowContainerForProbe`].
pub struct HashRowContainer {
    h_ctx: HashContext,
    build_table_elapse: Duration,
    /// Go `stat.probeCollision`.
    probe_collision: AtomicI64,
    hash_table: ConcurrentMapHashTable,
    /// Go `hashNANullBucket`: a null-aware join's rows with a NULL key.
    hash_na_null_bucket: Vec<NaEntry>,
    row_container: RowContainer,
    mem_tracker: Arc<Tracker>,
}

impl HashRowContainer {
    /// Go `newHashRowContainer`.
    #[must_use]
    pub fn new(
        h_ctx: HashContext,
        all_types: &[FieldType],
        max_chunk_size: usize,
        storage: Arc<SpillStorage>,
    ) -> Self {
        let row_container = RowContainer::new(all_types, max_chunk_size, storage);
        let mem_tracker = Tracker::new(LABEL_FOR_ROW_CONTAINER, -1);
        row_container.mem_tracker().attach_to(&mem_tracker);
        Self {
            h_ctx,
            build_table_elapse: Duration::ZERO,
            probe_collision: AtomicI64::new(0),
            hash_table: ConcurrentMapHashTable::new(),
            hash_na_null_bucket: Vec::new(),
            row_container,
            mem_tracker,
        }
    }

    /// Go `PutChunkSelected`: adds a chunk and files the selected rows (all,
    /// without `selected`) by their keys. `ignore_nulls` are the keys whose
    /// NULLs equal each other.
    ///
    /// # Errors
    ///
    /// The spill file cannot be written, a key cannot be hashed, or the
    /// statement went over its memory.
    pub fn put_chunk_selected(
        &mut self,
        chk: Chunk,
        selected: Option<&[bool]>,
        ignore_nulls: &[bool],
    ) -> Result<(), ExecError> {
        let start = Instant::now();
        let result = self.put_chunk_selected_impl(chk, selected, ignore_nulls);
        self.build_table_elapse += start.elapsed();
        result
    }

    fn put_chunk_selected_impl(
        &mut self,
        mut chk: Chunk,
        selected: Option<&[bool]>,
        ignore_nulls: &[bool],
    ) -> Result<(), ExecError> {
        let chk_idx = self.row_container.num_chunks() as u32;
        self.row_container
            .add(chk.alias())
            .map_err(|error| ExecError::SpillFailed(error.to_string()))?;
        self.h_ctx.hash_chunk(&chk, selected, ignore_nulls)?;
        let is_na_aj = !self.h_ctx.na_key_col_idx.is_empty();
        for i in 0..chk.num_rows() {
            if selected.is_some_and(|selected| !selected[i]) || self.h_ctx.has_null[i] {
                continue;
            }
            let ptr = RowPtr { chk_idx, row_idx: i as u32 };
            match is_na_aj.then(|| self.h_ctx.na_null_bits(i)).flatten() {
                Some(bits) => self.hash_na_null_bucket.push(NaEntry { ptr, null_bit_map: bits.clone() }),
                None => self.hash_table.put(self.h_ctx.hash_vals[i].sum64(), ptr),
            }
        }
        self.mem_tracker.consume(self.hash_table.get_and_clean_memory_delta())?;
        Ok(())
    }

    /// Go `hashStateRows`: the rows a probe can find.
    #[must_use]
    pub fn hash_state_rows(&self) -> u64 {
        (self.hash_table.len() + self.hash_na_null_bucket.len()) as u64
    }

    /// Go `Len`: the rows in the hash table.
    #[must_use]
    pub fn len(&self) -> usize {
        self.hash_table.len()
    }

    /// Whether the hash table holds no row.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Go `NumChunks`.
    #[must_use]
    pub fn num_chunks(&self) -> usize {
        self.row_container.num_chunks()
    }

    /// Go `GetChunk`.
    ///
    /// # Errors
    ///
    /// The spill file cannot be read.
    pub fn get_chunk(&self, chk_idx: usize) -> Result<Chunk, ExecError> {
        self.row_container
            .alias_chunk(chk_idx)
            .map_err(|error| ExecError::SpillFailed(error.to_string()))
    }

    /// Go `stat.buildTableElapse`.
    #[must_use]
    pub fn build_table_elapse(&self) -> Duration {
        self.build_table_elapse
    }

    /// Go `stat.probeCollision`.
    #[must_use]
    pub fn probe_collision(&self) -> i64 {
        self.probe_collision.load(Ordering::Relaxed)
    }

    /// Go `GetMemTracker`.
    #[must_use]
    pub fn mem_tracker(&self) -> &Arc<Tracker> {
        &self.mem_tracker
    }

    /// The rows themselves, with their spill action and disk tracker.
    #[must_use]
    pub fn row_container(&self) -> &RowContainer {
        &self.row_container
    }
}

/// Go `signalCheckpointForJoinMask`: how many matched rows go by between two
/// looks at the statement's memory.
const SIGNAL_CHECKPOINT_FOR_JOIN_MASK: usize = (1 << 17) - 1;
/// Go `rowSize`, `unsafe.Sizeof(chunk.Row{})`.
const ROW_SIZE: i64 = 16;

/// The capacity Go `rowInDisk.toRow` gives a chunk for spilled rows.
const SPILLED_ROWS_CAPACITY: usize = 1024;

/// The rows of one probe: where they are in the chunks
/// [`RowContainerForProbe::chunks`] returns.
#[derive(Default)]
struct ProbeChunks {
    /// The build side's own chunks while it is in memory, else those the rows
    /// are read back into (Go `chkBuf` and the ones it replaced).
    chunks: Vec<Chunk>,
    in_memory: bool,
}

/// Go `rowContainerForProbe`, a `ShallowCopy` of the build side's
/// `hashRowContainer`: one probe worker's reads of it.
pub struct RowContainerForProbe {
    build: Arc<HashRowContainer>,
    rows: ProbeChunks,
    /// Go `chkBufSizeForOneProbe`.
    chk_buf_size_for_one_probe: i64,
    inner_ptrs: Vec<RowPtr>,
    need_check_build_col_pos: Vec<usize>,
    need_check_probe_col_pos: Vec<usize>,
    need_check_build_types: Vec<FieldType>,
    need_check_probe_types: Vec<FieldType>,
}

/// The columns of a build row and a probe row that must be equal.
struct CheckColumns<'a> {
    build_types: &'a [FieldType],
    build_pos: &'a [usize],
    probe_types: &'a [FieldType],
    probe_pos: &'a [usize],
}

impl CheckColumns<'_> {
    fn equal(&self, build_row: Row<'_>, probe_row: Row<'_>) -> Result<bool, ExecError> {
        equal_chunk_row(build_row, self.build_types, self.build_pos, probe_row, self.probe_types, self.probe_pos)
            .map_err(|error| hash_key_error(&error))
    }
}

/// Go `matchJoinKey`'s columns.
fn join_key<'a>(build: &'a HashContext, probe: &'a HashContext) -> CheckColumns<'a> {
    let (build_pos, probe_pos) = if build.na_key_col_idx.is_empty() {
        (&build.key_col_idx, &probe.key_col_idx)
    } else {
        (&build.na_key_col_idx, &probe.na_key_col_idx)
    };
    CheckColumns { build_types: &build.all_types, build_pos, probe_types: &probe.all_types, probe_pos }
}

impl ProbeChunks {
    /// Go `GetRowAndAppendToChunkIfInDisk`: where to find a build row. Go's
    /// `chkBuf` is the last chunk, replaced when it is full; the bytes of the
    /// one it replaces are returned too.
    fn get_row_and_append_to_chunk_if_in_disk(
        &mut self,
        rows: &RowContainer,
        ptr: RowPtr,
    ) -> Result<(RowPtr, i64), ExecError> {
        if self.in_memory {
            return Ok((ptr, 0));
        }
        let mut replaced = 0;
        if self.chunks.last().is_none_or(Chunk::is_full) {
            replaced = self.chunks.last().map_or(0, Chunk::memory_usage);
            self.chunks.push(Chunk::new_chunk_with_capacity(&rows.field_types(), SPILLED_ROWS_CAPACITY));
        }
        let chk_idx = self.chunks.len() - 1;
        let row_idx = rows
            .get_row_and_append_to_chunk_if_in_disk(ptr, &mut self.chunks[chk_idx])
            .map_err(|error| ExecError::SpillFailed(error.to_string()))?
            .appended_row_index()
            .expect("a spilled container stays on disk");
        Ok((RowPtr { chk_idx: chk_idx as u32, row_idx: row_idx as u32 }, replaced))
    }

    fn row(&self, ptr: RowPtr) -> Row<'_> {
        self.chunks[ptr.chk_idx as usize].get_row(ptr.row_idx as usize)
    }

    /// Forgets the rows of the probe before. Go goes on filling its last
    /// `chkBuf`.
    fn start_probe(&mut self) {
        if !self.in_memory && self.chunks.len() > 1 {
            self.chunks.drain(..self.chunks.len() - 1);
        }
    }
}

impl RowContainerForProbe {
    /// Go `ShallowCopy`.
    #[must_use]
    pub fn new(build: Arc<HashRowContainer>) -> Self {
        Self {
            build,
            rows: ProbeChunks::default(),
            chk_buf_size_for_one_probe: 0,
            inner_ptrs: Vec::new(),
            need_check_build_col_pos: Vec::new(),
            need_check_probe_col_pos: Vec::new(),
            need_check_build_types: Vec::new(),
            need_check_probe_types: Vec::new(),
        }
    }

    /// Looks up where the build rows are, once for each probe chunk: Go does
    /// it, under the container's lock, for each row. Rows spilled meanwhile
    /// are read from the memory they still have here.
    pub fn start_chunk(&mut self) {
        if self.rows.in_memory && !self.build.row_container.already_spilled() {
            return;
        }
        match self.build.row_container.alias_chunks() {
            Some(chunks) => self.rows = ProbeChunks { chunks, in_memory: true },
            None if self.rows.in_memory => self.rows = ProbeChunks::default(),
            None => {}
        }
    }

    /// The chunks a found row's [`RowPtr`] is into, until the next search.
    #[must_use]
    pub fn chunks(&self) -> &[Chunk] {
        &self.rows.chunks
    }

    /// The build side.
    #[must_use]
    pub fn build(&self) -> &HashRowContainer {
        &self.build
    }

    /// Go `GetMatchedRowsAndPtrs`, and `GetMatchedRows` without
    /// `matched_ptrs`: the build rows with the probe row's key, in `matched`,
    /// and their places in the build side, in `matched_ptrs`.
    ///
    /// # Errors
    ///
    /// The spill file cannot be read, a key cannot be compared, or the
    /// statement went over its memory.
    pub fn get_matched_rows_and_ptrs(
        &mut self,
        probe_key: u64,
        probe_row: Row<'_>,
        h_ctx: &HashContext,
        matched: &mut Vec<RowPtr>,
        mut matched_ptrs: Option<&mut Vec<RowPtr>>,
    ) -> Result<(), ExecError> {
        matched.clear();
        if let Some(ptrs) = matched_ptrs.as_deref_mut() {
            ptrs.clear();
        }
        let build = &*self.build;
        self.inner_ptrs.clear();
        self.inner_ptrs.extend(build.hash_table.get(probe_key));
        if self.inner_ptrs.is_empty() {
            return Ok(());
        }
        self.rows.start_probe();
        let released = std::mem::take(&mut self.chk_buf_size_for_one_probe);
        if released != 0 {
            build.mem_tracker.consume(-released)?;
        }
        // The memory of a probe with very many matches is followed as it
        // grows.
        let need_track_mem_usage = self.inner_ptrs.len() > SIGNAL_CHECKPOINT_FOR_JOIN_MASK;
        let inner_ptrs_size = (self.inner_ptrs.len() * ROW_PTR_SIZE) as i64;
        if need_track_mem_usage {
            build.mem_tracker.consume(inner_ptrs_size)?;
        }
        let mut mem_delta = 0;
        let result = (|| {
            let matched_size = |matched: &Vec<RowPtr>, ptrs: Option<&Vec<RowPtr>>| {
                matched.capacity() as i64 * ROW_SIZE + ptrs.map_or(0, |ptrs| (ptrs.capacity() * ROW_PTR_SIZE) as i64)
            };
            let mut matched_data_size = matched_size(matched, matched_ptrs.as_deref());
            let key = join_key(&build.h_ctx, h_ctx);
            for (i, &ptr) in self.inner_ptrs.iter().enumerate() {
                let (row_ptr, replaced) =
                    self.rows.get_row_and_append_to_chunk_if_in_disk(&build.row_container, ptr)?;
                let ok = key.equal(self.rows.row(row_ptr), probe_row)?;
                self.chk_buf_size_for_one_probe += replaced;
                mem_delta += replaced;
                if need_track_mem_usage
                    && i & SIGNAL_CHECKPOINT_FOR_JOIN_MASK == SIGNAL_CHECKPOINT_FOR_JOIN_MASK
                {
                    let size = matched_size(matched, matched_ptrs.as_deref());
                    mem_delta += size - std::mem::replace(&mut matched_data_size, size);
                    build.mem_tracker.consume(std::mem::take(&mut mem_delta) + 1)?;
                }
                if !ok {
                    build.probe_collision.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                matched.push(row_ptr);
                if let Some(ptrs) = matched_ptrs.as_deref_mut() {
                    ptrs.push(ptr);
                }
            }
            Ok(())
        })();
        if need_track_mem_usage {
            mem_delta -= inner_ptrs_size;
        }
        if mem_delta != 0 {
            build.mem_tracker.consume(mem_delta)?;
        }
        result
    }

    /// Go `GetOneMatchedRow`: a build row with the probe row's key.
    ///
    /// # Errors
    ///
    /// As [`Self::get_matched_rows_and_ptrs`].
    pub fn get_one_matched_row(
        &mut self,
        probe_key: u64,
        probe_row: Row<'_>,
        h_ctx: &HashContext,
    ) -> Result<Option<RowPtr>, ExecError> {
        let build = &*self.build;
        let key = join_key(&build.h_ctx, h_ctx);
        for ptr in build.hash_table.get(probe_key) {
            // No row but the current one is looked at again.
            self.rows.start_probe();
            let (row_ptr, _) = self.rows.get_row_and_append_to_chunk_if_in_disk(&build.row_container, ptr)?;
            if key.equal(self.rows.row(row_ptr), probe_row)? {
                return Ok(Some(row_ptr));
            }
            build.probe_collision.fetch_add(1, Ordering::Relaxed);
        }
        Ok(None)
    }

    /// Go `GetAllMatchedRows`: the build rows without a NULL key that equal
    /// the probe row in the keys where it has no NULL either.
    ///
    /// # Errors
    ///
    /// As [`Self::get_matched_rows_and_ptrs`].
    pub fn get_all_matched_rows(
        &mut self,
        probe_h_ctx: &HashContext,
        probe_side_row: Row<'_>,
        probe_key_null_bits: Option<&ConcurrentBitmap>,
        matched: &mut Vec<RowPtr>,
    ) -> Result<(), ExecError> {
        matched.clear();
        self.rows.start_probe();
        self.inner_ptrs.clear();
        let build = Arc::clone(&self.build);
        build.hash_table.iter(|_, ptr| self.inner_ptrs.push(ptr));
        // With one key, which is NULL, there is nothing to compare.
        let checks = match probe_key_null_bits {
            Some(bits) if probe_h_ctx.na_key_col_idx.len() > 1 => {
                self.set_need_check(probe_h_ctx, |key| !bits.is_set(key));
                true
            }
            _ => false,
        };
        for index in 0..self.inner_ptrs.len() {
            let (row_ptr, _) = self
                .rows
                .get_row_and_append_to_chunk_if_in_disk(&build.row_container, self.inner_ptrs[index])?;
            if !checks || self.need_check().equal(self.rows.row(row_ptr), probe_side_row)? {
                matched.push(row_ptr);
            }
        }
        Ok(())
    }

    /// Go `GetNullBucketRows`: the build rows with a NULL key that equal the
    /// probe row in the keys where neither has one.
    ///
    /// # Errors
    ///
    /// As [`Self::get_matched_rows_and_ptrs`].
    pub fn get_null_bucket_rows(
        &mut self,
        probe_h_ctx: &HashContext,
        probe_side_row: Row<'_>,
        probe_key_null_bits: Option<&ConcurrentBitmap>,
        matched: &mut Vec<RowPtr>,
    ) -> Result<(), ExecError> {
        matched.clear();
        self.rows.start_probe();
        let build = Arc::clone(&self.build);
        for null_entry in &build.hash_na_null_bucket {
            let (row_ptr, _) =
                self.rows.get_row_and_append_to_chunk_if_in_disk(&build.row_container, null_entry.ptr)?;
            self.set_need_check(probe_h_ctx, |key| {
                !null_entry.null_bit_map.is_set(key) && !probe_key_null_bits.is_some_and(|bits| bits.is_set(key))
            });
            if self.need_check().equal(self.rows.row(row_ptr), probe_side_row)? {
                matched.push(row_ptr);
            }
        }
        Ok(())
    }

    /// Go's `needCheckBuildColPos` and its three companions: the null-aware
    /// keys `need` picks.
    fn set_need_check(&mut self, probe_h_ctx: &HashContext, need: impl Fn(isize) -> bool) {
        self.need_check_build_col_pos.clear();
        self.need_check_probe_col_pos.clear();
        self.need_check_build_types.clear();
        self.need_check_probe_types.clear();
        let build_h_ctx = &self.build.h_ctx;
        for i in 0..build_h_ctx.na_key_col_idx.len() {
            if need(i as isize) {
                self.need_check_build_col_pos.push(build_h_ctx.na_key_col_idx[i]);
                self.need_check_build_types.push(build_h_ctx.all_types[i].clone());
                self.need_check_probe_col_pos.push(probe_h_ctx.na_key_col_idx[i]);
                self.need_check_probe_types.push(probe_h_ctx.all_types[i].clone());
            }
        }
    }

    fn need_check(&self) -> CheckColumns<'_> {
        CheckColumns {
            build_types: &self.need_check_build_types,
            build_pos: &self.need_check_build_col_pos,
            probe_types: &self.need_check_probe_types,
            probe_pos: &self.need_check_probe_col_pos,
        }
    }
}

#[cfg(test)]
#[path = "hash_table_v1_tests.rs"]
mod tests;
