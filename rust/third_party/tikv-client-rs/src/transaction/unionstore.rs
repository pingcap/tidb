//! Native core of client-go's `internal/unionstore` package.
//!
//! This layer adapts the rollbackable ART index to MemBuffer-style set/delete
//! operations and merges it with an immutable snapshot. Pipelined flushing
//! and batched snapshots build on these owned iterator primitives.

use std::collections::BTreeMap;
use std::error::Error as StdError;
use std::fmt;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex, MutexGuard, OnceLock, PoisonError,
};
use std::time::{Duration, Instant};

use crate::error::{KeyExistsError, StaticError};
use crate::kv::{FlagsOp, GetOption, KeyFlags, ValueEntry};

use super::arena::MemdbCheckpoint;
use super::art::{Art, ArtIterator, ArtSnapshot, SnapshotIterator};
use super::rbt::{Rbt, RbtIterator, RbtSnapshot, RbtSnapshotIterator};

/// Source-compatible tombstone predicate: an empty value deletes a key from a
/// union view while remaining visible in its mutation buffer.
pub const fn is_tombstone(value: &[u8]) -> bool {
    value.is_empty()
}

pub trait KvIterator {
    fn valid(&self) -> bool;
    fn key(&self) -> &[u8];
    fn value(&mut self) -> &[u8];
    fn has_value(&self) -> bool {
        true
    }
    fn flags(&self) -> KeyFlags {
        KeyFlags::default()
    }
    fn next(&mut self) -> Result<(), &'static str>;

    /// Rust iterators own their backing data, so dropping one releases it.
    /// This no-op preserves client-go's explicit `Iterator.Close` surface.
    fn close(&mut self) {}
}

struct ArtBufferIterator(ArtIterator);

impl KvIterator for ArtBufferIterator {
    fn valid(&self) -> bool {
        self.0.valid()
    }

    fn key(&self) -> &[u8] {
        self.0.key()
    }

    fn value(&mut self) -> &[u8] {
        self.0.value().unwrap_or_default()
    }

    fn has_value(&self) -> bool {
        self.0.has_value()
    }

    fn flags(&self) -> KeyFlags {
        self.0.flags()
    }

    fn next(&mut self) -> Result<(), &'static str> {
        self.0.next()
    }
}

struct ArtSnapshotBufferIterator(SnapshotIterator);

impl KvIterator for ArtSnapshotBufferIterator {
    fn valid(&self) -> bool {
        self.0.valid()
    }

    fn key(&self) -> &[u8] {
        self.0.key()
    }

    fn value(&mut self) -> &[u8] {
        self.0.value()
    }

    fn next(&mut self) -> Result<(), &'static str> {
        self.0.next()
    }
}

struct VecIterator {
    entries: Vec<(Vec<u8>, Vec<u8>)>,
    index: usize,
}

impl VecIterator {
    fn new(entries: impl Iterator<Item = (Vec<u8>, Vec<u8>)>, reverse: bool) -> Self {
        let mut entries: Vec<_> = entries.collect();
        if reverse {
            entries.reverse();
        }
        Self { entries, index: 0 }
    }
}

impl KvIterator for VecIterator {
    fn valid(&self) -> bool {
        self.index < self.entries.len()
    }

    fn key(&self) -> &[u8] {
        &self.entries[self.index].0
    }

    fn value(&mut self) -> &[u8] {
        &self.entries[self.index].1
    }

    fn next(&mut self) -> Result<(), &'static str> {
        if !self.valid() {
            return Err("iterator is finished");
        }
        self.index += 1;
        Ok(())
    }
}

/// Iterator returned by source-compatible unsupported snapshot operations on
/// `PipelinedMemDB`: it is initially valid and reports its stored error from
/// `next`, exactly like client-go's `errIterator`.
struct ErrorIterator {
    error: &'static str,
}

impl KvIterator for ErrorIterator {
    fn valid(&self) -> bool {
        true
    }

    fn key(&self) -> &[u8] {
        &[]
    }

    fn value(&mut self) -> &[u8] {
        &[]
    }

    fn next(&mut self) -> Result<(), &'static str> {
        Err(self.error)
    }
}

type ManagedFlushFunction =
    Arc<dyn Fn(u64, Arc<MemDb>, Option<Vec<u8>>) -> ManagedPipelinedFlushOutcome + Send + Sync>;
type ManagedRemoteBatchGetFunction =
    Arc<dyn Fn(&[Vec<u8>]) -> Result<BTreeMap<Vec<u8>, Vec<u8>>, crate::Error> + Send + Sync>;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct ManagedPipelinedFlushMetadata {
    pub generation: u64,
    pub primary_key: Option<Vec<u8>>,
    pub range_start: Option<Vec<u8>>,
    pub range_end: Option<Vec<u8>>,
}

pub(crate) struct ManagedPipelinedFlushOutcome {
    pub metadata: ManagedPipelinedFlushMetadata,
    pub result: Result<(), PipelinedError>,
}

struct ManagedPipelinedState {
    flush: Option<ManagedFlushFunction>,
    remote_batch_get: Option<ManagedRemoteBatchGetFunction>,
    flushing: Option<Arc<MemDb>>,
    completion: Option<tokio::sync::oneshot::Receiver<ManagedPipelinedFlushOutcome>>,
    is_flushing: Arc<AtomicBool>,
    generation: u64,
    accumulated_len: usize,
    accumulated_size: usize,
    accumulated_cache_hits: u64,
    accumulated_cache_misses: u64,
    batch_get_cache: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    min_flush_keys: usize,
    min_flush_memory: u64,
    force_flush_memory: u64,
    mem_change_hook: Option<Arc<dyn Fn(u64) + Send + Sync>>,
    flush_wait_duration: Duration,
    started_at: Instant,
    metadata: ManagedPipelinedFlushMetadata,
}

impl ManagedPipelinedState {
    fn new(flush: ManagedFlushFunction) -> Self {
        let flush_option = new_flush_option();
        Self {
            flush: Some(flush),
            remote_batch_get: None,
            flushing: None,
            completion: None,
            is_flushing: Arc::new(AtomicBool::new(false)),
            generation: 0,
            accumulated_len: 0,
            accumulated_size: 0,
            accumulated_cache_hits: 0,
            accumulated_cache_misses: 0,
            batch_get_cache: BTreeMap::new(),
            min_flush_keys: flush_option.min_flush_keys,
            min_flush_memory: flush_option.min_flush_mem_size,
            force_flush_memory: flush_option.force_flush_mem_size_threshold,
            mem_change_hook: None,
            flush_wait_duration: Duration::ZERO,
            started_at: Instant::now(),
            metadata: ManagedPipelinedFlushMetadata::default(),
        }
    }

    fn apply_metadata(&mut self, metadata: ManagedPipelinedFlushMetadata) {
        self.metadata.generation = self.metadata.generation.max(metadata.generation);
        if self.metadata.primary_key.is_none() {
            self.metadata.primary_key = metadata.primary_key;
        }
        if let Some(start) = metadata.range_start {
            if self
                .metadata
                .range_start
                .as_ref()
                .is_none_or(|current| start < *current)
            {
                self.metadata.range_start = Some(start);
            }
        }
        if let Some(end) = metadata.range_end {
            if self
                .metadata
                .range_end
                .as_ref()
                .is_none_or(|current| end > *current)
            {
                self.metadata.range_end = Some(end);
            }
        }
    }
}

/// MemDB-facing adapter for the source-default ART index.
pub struct MemDb {
    art: Art,
    /// Present only when this exact MemDB is the authoritative buffer of a
    /// pipelined transaction. Immutable generations are retained here until
    /// their background flush result is observed. The mutex is client-go
    /// `PipelinedMemDB`'s; an ordinary MemDB pays one atomic load to see it
    /// absent, its own ART lock being client-go `artDBWithContext`'s.
    managed_pipelined: OnceLock<Mutex<ManagedPipelinedState>>,
}

impl Default for MemDb {
    fn default() -> Self {
        Self::new()
    }
}

impl MemDb {
    pub fn new() -> Self {
        Self {
            art: Art::new(),
            managed_pipelined: OnceLock::new(),
        }
    }

    fn pipelined(&self) -> Option<MutexGuard<'_, ManagedPipelinedState>> {
        self.managed_pipelined
            .get()
            .map(|state| state.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// The generation being flushed, read after the pipelined lock is
    /// dropped.
    fn flushing(&self) -> Option<Arc<MemDb>> {
        self.pipelined()?.flushing.clone()
    }

    pub(crate) fn configure_managed_pipelined_flush<F>(&self, flush: F)
    where
        F: Fn(u64, Arc<MemDb>, Option<Vec<u8>>) -> ManagedPipelinedFlushOutcome
            + Send
            + Sync
            + 'static,
    {
        let flush: ManagedFlushFunction = Arc::new(flush);
        if let Some(mut state) = self.pipelined() {
            state.flush = Some(flush);
            return;
        }
        let mut state = ManagedPipelinedState::new(flush);
        state.mem_change_hook = self.art.take_memory_hook();
        let (entry_limit, _) = self.art.entry_size_limit();
        self.art.set_entry_size_limit(entry_limit, u64::MAX);
        assert!(
            self.managed_pipelined.set(Mutex::new(state)).is_ok(),
            "one pipelined configuration at a time"
        );
    }

    fn notify_managed_memory_change(&self) {
        let hook = self
            .pipelined()
            .and_then(|state| state.mem_change_hook.clone());
        if let Some(hook) = hook {
            hook(self.memory_footprint());
        }
    }

    pub(crate) fn managed_pipelined_metadata(&self) -> ManagedPipelinedFlushMetadata {
        self.pipelined()
            .map(|state| state.metadata.clone())
            .unwrap_or_default()
    }

    /// client-go `MemBuffer` of a pipelined transaction (`IsPipelined`).
    pub fn is_managed_pipelined(&self) -> bool {
        self.managed_pipelined.get().is_some()
    }

    pub(crate) fn configure_managed_remote_batch_get<F>(&self, remote_batch_get: F)
    where
        F: Fn(&[Vec<u8>]) -> crate::Result<BTreeMap<Vec<u8>, Vec<u8>>>
            + Send
            + Sync
            + 'static,
    {
        if let Some(mut state) = self.pipelined() {
            state.remote_batch_get = Some(Arc::new(remote_batch_get));
        }
    }

    #[cfg(test)]
    pub(crate) fn set_managed_flush_thresholds(
        &self,
        min_keys: usize,
        min_memory: u64,
        force_memory: u64,
    ) {
        let mut state = self
            .pipelined()
            .expect("managed pipelined MemDB is configured");
        state.min_flush_keys = min_keys;
        state.min_flush_memory = min_memory;
        state.force_flush_memory = force_memory;
    }

    /// Read only the mutable and in-flight generations.
    pub fn get_local(&self, key: &[u8]) -> Result<Vec<u8>, StaticError> {
        match self.art.get(key) {
            Ok(value) => Ok(value),
            Err(StaticError::NotExist) => self
                .flushing()
                .ok_or(StaticError::NotExist)?
                .get_readonly(key),
            Err(error) => Err(error),
        }
    }

    /// Source `MemBuffer.Get`: managed pipelined buffers fall through to the
    /// flushed BufferBatchGet tier after mutable, in-flight, and batch-cache
    /// lookup. Ordinary MemDBs retain local-only behavior. A failed remote read
    /// is the store's own error.
    pub fn get(&self, key: &[u8]) -> crate::Result<Vec<u8>> {
        match self.get_local(key) {
            Ok(value) => Ok(value),
            Err(StaticError::NotExist) => {
                let (cached, remote_batch_get) = {
                    let Some(state) = self.pipelined() else {
                        return Err(StaticError::NotExist.into());
                    };
                    (
                        state.batch_get_cache.get(key).cloned(),
                        state.remote_batch_get.clone(),
                    )
                };
                if let Some(value) = cached {
                    return value.ok_or(StaticError::NotExist.into());
                }
                remote_batch_get.ok_or(StaticError::Unknown)?(&[key.to_vec()])?
                    .remove(key)
                    .ok_or(StaticError::NotExist.into())
            }
            Err(error) => Err(error.into()),
        }
    }

    /// MemBuffer implements `Getter`, but client-go guarantees the local
    /// buffer never supplies a commit timestamp, regardless of read options.
    pub fn get_entry(&self, key: &[u8], _: &[GetOption]) -> crate::Result<ValueEntry> {
        self.get(key).map(|value| ValueEntry::new(value, 0))
    }

    pub fn get_readonly(&self, key: &[u8]) -> Result<Vec<u8>, StaticError> {
        self.with_readonly_value(key, <[u8]>::to_vec)
    }

    /// Reads the mutable buffer and its in-flight tier without copying the value.
    /// The callback runs under an ART read lock and must not reenter the buffer.
    pub fn with_readonly_value<T>(
        &self,
        key: &[u8],
        mut consume: impl FnMut(&[u8]) -> T,
    ) -> Result<T, StaticError> {
        match self.art.with_value(key, &mut consume) {
            Ok(value) => Ok(value),
            Err(StaticError::NotExist) => self
                .flushing()
                .ok_or(StaticError::NotExist)?
                .with_readonly_value(key, consume),
            Err(error) => Err(error),
        }
    }

    /// Source `BatchGet`: absent keys are omitted, and an empty buffer avoids
    /// per-key lookups entirely.
    pub fn batch_get(
        &self,
        keys: &[Vec<u8>],
    ) -> crate::Result<BTreeMap<Vec<u8>, Vec<u8>>> {
        if self.len() == 0 && !self.is_managed_pipelined() {
            return Ok(BTreeMap::new());
        }
        let mut result = BTreeMap::new();
        let mut remote_keys = Vec::new();
        let mut cache_updates = BTreeMap::new();
        for key in keys {
            match self.get_local(key) {
                Ok(value) => {
                    cache_updates.insert(key.clone(), Some(value.clone()));
                    result.insert(key.clone(), value);
                }
                Err(StaticError::NotExist) => {
                    if !self.is_managed_pipelined() {
                        continue;
                    }
                    // Source PipelinedMemDB.BatchGet never consumes its point-read
                    // cache. Every non-local key is fetched again and refreshes
                    // that cache for subsequent Get calls.
                    remote_keys.push(key.clone());
                }
                Err(error) => return Err(error.into()),
            }
        }
        if self.is_managed_pipelined() {
            let remote_batch_get = self
                .pipelined()
                .and_then(|state| state.remote_batch_get.clone())
                .ok_or(StaticError::Unknown)?;
            let remote = remote_batch_get(&remote_keys)?;
            for key in remote_keys {
                match remote.get(&key) {
                    Some(value) => {
                        cache_updates.insert(key.clone(), Some(value.clone()));
                        result.insert(key, value.clone());
                    }
                    None => {
                        cache_updates.insert(key, None);
                    }
                }
            }
        }
        if let Some(mut state) = self.pipelined() {
            state.batch_get_cache.extend(cache_updates);
        }
        Ok(result)
    }

    pub fn batch_get_entries(
        &self,
        keys: &[Vec<u8>],
        _: &[GetOption],
    ) -> crate::Result<BTreeMap<Vec<u8>, ValueEntry>> {
        self.batch_get(keys).map(|entries| {
            entries
                .into_iter()
                .map(|(key, value)| (key, ValueEntry::new(value, 0)))
                .collect()
        })
    }

    pub fn get_flags(&self, key: &[u8]) -> Result<KeyFlags, StaticError> {
        match self.art.flags(key) {
            Ok(flags) => Ok(flags),
            Err(StaticError::NotExist) => self
                .flushing()
                .ok_or(StaticError::NotExist)?
                .get_flags_readonly(key),
            Err(error) => Err(error),
        }
    }

    pub fn get_flags_readonly(&self, key: &[u8]) -> Result<KeyFlags, StaticError> {
        match self.art.flags(key) {
            Ok(flags) => Ok(flags),
            Err(StaticError::NotExist) => self
                .flushing()
                .ok_or(StaticError::NotExist)?
                .get_flags_readonly(key),
            Err(error) => Err(error),
        }
    }

    pub fn set(
        &self,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if value.is_empty() {
            return Err(Box::new(StaticError::CannotSetNilValue));
        }
        let result = self.art.set(key, Some(value), &[]);
        self.notify_managed_memory_change();
        result
    }

    pub fn set_with_flags(
        &self,
        key: &[u8],
        value: &[u8],
        operations: &[FlagsOp],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if value.is_empty() {
            return Err(Box::new(StaticError::CannotSetNilValue));
        }
        let result = self.art.set(key, Some(value), operations);
        self.notify_managed_memory_change();
        result
    }

    pub fn delete(&self, key: &[u8]) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let result = self.art.set(key, Some(&[]), &[]);
        self.notify_managed_memory_change();
        result
    }

    pub fn delete_with_flags(
        &self,
        key: &[u8],
        operations: &[FlagsOp],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let result = self.art.set(key, Some(&[]), operations);
        self.notify_managed_memory_change();
        result
    }

    pub fn update_flags(&self, key: &[u8], operations: &[FlagsOp]) {
        let _ = self.art.set(key, None, operations);
        self.notify_managed_memory_change();
    }

    pub fn iter(&self, lower: Option<&[u8]>, upper: Option<&[u8]>) -> Box<dyn KvIterator> {
        if self.is_managed_pipelined() {
            return Box::new(ErrorIterator {
                error: "pipelined memdb does not support Iter",
            });
        }
        Box::new(ArtBufferIterator(self.art.iter(lower, upper)))
    }

    /// Iterates both value-bearing and flags-only entries, matching
    /// client-go's `MemDB.IterWithFlags` commit traversal.
    pub fn iter_with_flags(
        &self,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) -> Box<dyn KvIterator> {
        Box::new(ArtBufferIterator(self.art.iter_with_flags(lower, upper)))
    }

    /// Visits every entry of [`Self::iter_with_flags`] in place: a flags-only
    /// key has no value. `visit` must not write to this MemDB.
    pub fn for_each_with_flags<E>(
        &self,
        visit: impl FnMut(&[u8], KeyFlags, Option<&[u8]>) -> Result<(), E>,
    ) -> Result<(), E> {
        self.art.for_each_with_flags(visit)
    }

    pub fn iter_reverse_with_flags(&self, upper: Option<&[u8]>) -> Box<dyn KvIterator> {
        Box::new(ArtBufferIterator(self.art.iter_reverse_with_flags(upper)))
    }

    pub fn iter_reverse(&self, upper: Option<&[u8]>, lower: Option<&[u8]>) -> Box<dyn KvIterator> {
        if self.is_managed_pipelined() {
            return Box::new(ErrorIterator {
                error: "pipelined memdb does not support IterReverse",
            });
        }
        Box::new(ArtBufferIterator(self.art.iter_reverse(upper, lower)))
    }

    pub fn staging(&self) -> usize {
        self.art.staging()
    }

    pub fn stages(&self) -> Vec<MemdbCheckpoint> {
        self.art.stages()
    }

    /// `len(Stages())`, without copying the stages.
    pub fn stage_count(&self) -> usize {
        self.art.stage_count()
    }

    pub fn cleanup(&self, handle: usize) {
        self.art.cleanup(handle);
        self.notify_managed_memory_change();
    }

    pub fn release(&self, handle: usize) {
        self.art.release(handle);
        self.notify_managed_memory_change();
    }

    pub fn snapshot(&self) -> MemDbSnapshot {
        assert!(
            !self.is_managed_pipelined(),
            "GetSnapshot is not supported for PipelinedMemDB"
        );
        MemDbSnapshot {
            snapshot: self.art.snapshot(),
            expected_sequence: self.art.snapshot_sequence(),
            sequence: self.art.snapshot_sequence_counter(),
            check_sequence: true,
        }
    }

    /// Deprecated source `SnapshotGetter` mapping. Unlike `GetSnapshot`, the
    /// deprecated getter does not perform the wrapper's sequence check.
    pub fn snapshot_getter(&self) -> MemDbSnapshot {
        MemDbSnapshot {
            snapshot: self.art.snapshot(),
            expected_sequence: self.art.snapshot_sequence(),
            sequence: self.art.snapshot_sequence_counter(),
            check_sequence: false,
        }
    }

    pub fn get_memdb(&self) -> &Self {
        assert!(
            !self.is_managed_pipelined(),
            "GetMemDB should not be invoked for PipelinedMemDB"
        );
        self
    }

    pub fn snapshot_iter(
        &self,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) -> Box<dyn KvIterator> {
        if self.is_managed_pipelined() {
            return Box::new(ErrorIterator {
                error: "SnapshotIter is not supported for PipelinedMemDB",
            });
        }
        self.snapshot().iter(lower, upper, false)
    }

    pub fn snapshot_iter_reverse(
        &self,
        upper: Option<&[u8]>,
        lower: Option<&[u8]>,
    ) -> Box<dyn KvIterator> {
        if self.is_managed_pipelined() {
            return Box::new(ErrorIterator {
                error: "SnapshotIter is not supported for PipelinedMemDB",
            });
        }
        self.snapshot().iter(lower, upper, true)
    }

    pub fn batched_snapshot_iter(
        &self,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
        reverse: bool,
    ) -> BatchedSnapshotIterator {
        assert!(
            !self.is_managed_pipelined(),
            "BatchedSnapshotIter is not supported for PipelinedMemDB"
        );
        self.snapshot().batched_iter(lower, upper, reverse)
    }

    pub fn for_each_in_snapshot_range(
        &self,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
        reverse: bool,
        function: impl FnMut(&[u8], &[u8]) -> Result<bool, &'static str>,
    ) -> Result<(), &'static str> {
        if self.is_managed_pipelined() {
            return Err("pipelined memdb does not support ForEachInSnapshotRange");
        }
        self.snapshot().for_each(lower, upper, reverse, function)
    }

    pub fn len(&self) -> usize {
        self.pipelined()
            .map_or(0, |state| state.accumulated_len)
            + self.art.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn size(&self) -> usize {
        self.pipelined()
            .map_or(0, |state| state.accumulated_size)
            + self.art.size()
    }

    pub fn dirty(&self) -> bool {
        self.art.dirty()
            || self
                .pipelined()
                .is_some_and(|state| state.accumulated_len > 0)
    }

    pub fn cache_hit_count(&self) -> u64 {
        self.pipelined()
            .map_or(0, |state| state.accumulated_cache_hits)
            + self.art.cache_hit_count()
    }

    pub fn cache_miss_count(&self) -> u64 {
        self.pipelined()
            .map_or(0, |state| state.accumulated_cache_misses)
            + self.art.cache_miss_count()
    }

    pub fn is_staging(&self) -> bool {
        self.art.is_staging()
    }

    pub fn set_entry_size_limit(&self, entry_limit: u64, buffer_limit: u64) {
        self.art.set_entry_size_limit(
            entry_limit,
            if self.is_managed_pipelined() {
                u64::MAX
            } else {
                buffer_limit
            },
        );
    }

    pub fn entry_size_limit(&self) -> (u64, u64) {
        self.art.entry_size_limit()
    }

    pub fn checkpoint(&self) -> MemdbCheckpoint {
        assert!(
            !self.is_managed_pipelined(),
            "Checkpoint is not supported for PipelinedMemDB"
        );
        self.art.checkpoint()
    }

    pub fn revert_to_checkpoint(&self, checkpoint: &MemdbCheckpoint) {
        assert!(
            !self.is_managed_pipelined(),
            "RevertToCheckpoint is not supported for PipelinedMemDB"
        );
        self.art.revert_to_checkpoint(checkpoint);
        self.notify_managed_memory_change();
    }

    pub fn inspect_stage(&self, handle: usize, function: impl FnMut(&[u8], KeyFlags, &[u8])) {
        assert!(
            !self.is_managed_pipelined(),
            "InspectStage is not supported for PipelinedMemDB"
        );
        self.art.inspect_stage(handle, function);
    }

    /// Go `MemDB.RemoveFromBuffer`, which the ART MemDB refuses.
    pub fn remove_from_buffer(&self, key: &[u8]) {
        assert!(
            !self.is_managed_pipelined(),
            "RemoveFromBuffer is not supported for PipelinedMemDB"
        );
        self.art.remove_from_buffer(key);
        self.notify_managed_memory_change();
    }

    pub fn set_memory_footprint_change_hook(&self, hook: Arc<dyn Fn(u64) + Send + Sync>) {
        if let Some(mut state) = self.pipelined() {
            state.mem_change_hook = Some(hook);
        } else {
            self.art.set_memory_footprint_change_hook(hook);
        }
    }

    pub fn memory_hook_is_set(&self) -> bool {
        self.pipelined()
            .is_some_and(|state| state.mem_change_hook.is_some())
            || self.art.memory_hook_is_set()
    }

    pub fn memory_footprint(&self) -> u64 {
        self.art.memory_footprint()
            + self
                .flushing()
                .map_or(0, |buffer| buffer.memory_footprint())
    }

    pub fn reset(&self) {
        self.art.reset();
        self.notify_managed_memory_change();
    }

    /// Release the value log while retaining keys and flags.
    ///
    /// The transaction commit path calls this after prewrite and timestamp
    /// validation, immediately before ordinary or transaction-file commit RPCs.
    pub fn discard_values(&self) {
        self.art.discard_values();
        self.notify_managed_memory_change();
    }

    pub fn select_value_history(
        &self,
        key: &[u8],
        predicate: impl FnMut(&[u8]) -> bool,
    ) -> Result<Option<Vec<u8>>, StaticError> {
        self.art.select_value_history(key, predicate)
    }

    /// Go `PipelinedMemDB.FlushWait`: waits for the generation in flight, if
    /// any, and answers its result. The wait parks the goroutine without the
    /// pipelined lock: the flush may need work queued on this worker.
    fn wait_for_managed_flush(&self) -> Result<(), PipelinedError> {
        let Some(completion) = self.pipelined().and_then(|mut state| state.completion.take()) else {
            return Ok(());
        };
        let started = Instant::now();
        let outcome = crate::go::block_on(completion)
            .map_err(|_| PipelinedError::message("pipelined flush worker disconnected"))?;
        let mut state = self.pipelined().expect("managed pipelined state remains installed");
        state.flush_wait_duration += started.elapsed();
        state.apply_metadata(outcome.metadata);
        let result = match outcome.result {
            Err(PipelinedError::KeyExists(mut error)) => {
                if let Some(flushing) = &state.flushing {
                    if let Ok(value) = flushing.get_readonly(&error.already_exist.key) {
                        error.value = value;
                    }
                }
                Err(PipelinedError::KeyExists(error))
            }
            result => result,
        };
        state.flushing = None;
        drop(state);
        self.notify_managed_memory_change();
        result
    }

    /// Starts a source-shaped background flush for this authoritative MemDB.
    /// Normal MemDBs retain the source no-op behavior.
    pub fn flush(&self, force: bool) -> Result<bool, PipelinedError> {
        let Some(mut state) = self.pipelined() else {
            return Ok(false);
        };
        // Source invalidates prefetched remote values on every Flush call,
        // including threshold-skipped and staging-error paths.
        state.batch_get_cache.clear();
        if self.art.is_staging() {
            return Err(PipelinedError::message(
                "there are stages unreleased when Flush is called",
            ));
        }
        let memory = self.art.memory_footprint();
        let needs_flush = memory >= state.min_flush_memory
            && (self.art.len() >= state.min_flush_keys || memory >= state.force_flush_memory);
        if !force && !needs_flush {
            return Ok(false);
        }
        if state.flushing.is_some() {
            if !force
                && state.is_flushing.load(Ordering::Acquire)
                && memory < state.force_flush_memory
            {
                return Ok(false);
            }
            drop(state);
            self.wait_for_managed_flush()?;
            state = self
                .pipelined()
                .expect("managed pipelined state remains installed");
        }

        let old = Arc::new(MemDb {
            art: self.art.take_generation(),
            managed_pipelined: OnceLock::new(),
        });
        state.accumulated_len += old.len();
        state.accumulated_size += old.size();
        state.accumulated_cache_hits += old.cache_hit_count();
        state.accumulated_cache_misses += old.cache_miss_count();
        state.generation = state.generation.saturating_add(1);
        let generation = state.generation;
        let primary_key = state.metadata.primary_key.clone();
        let flush = state
            .flush
            .clone()
            .ok_or_else(|| PipelinedError::message("pipelined flush function is not configured"))?;
        let is_flushing = state.is_flushing.clone();
        state.flushing = Some(old.clone());
        is_flushing.store(true, Ordering::Release);
        let (sender, receiver) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            let _ = crate::util::eval_failpoint("beforePipelinedFlush", |_| ());
            let timer = crate::stats::PipelinedFlushTimer::start(old.len(), old.size());
            let outcome = flush(generation, old, primary_key);
            drop(timer);
            is_flushing.store(false, Ordering::Release);
            let _ = sender.send(outcome);
        });
        state.completion = Some(receiver);
        drop(state);
        self.notify_managed_memory_change();
        Ok(true)
    }

    pub fn flush_wait(&self) -> Result<(), PipelinedError> {
        self.wait_for_managed_flush()
    }

    pub fn metrics(&self) -> PipelinedMetrics {
        match self.pipelined() {
            None => PipelinedMetrics {
                flush_wait_duration: Duration::ZERO,
                total_duration: Duration::ZERO,
                memdb_hit_count: 0,
                memdb_miss_count: 0,
            },
            Some(state) => PipelinedMetrics {
                flush_wait_duration: state.flush_wait_duration,
                total_duration: state.started_at.elapsed(),
                memdb_hit_count: state.accumulated_cache_hits + self.art.cache_hit_count(),
                memdb_miss_count: state.accumulated_cache_misses + self.art.cache_miss_count(),
            },
        }
    }
}

pub struct MemDbSnapshot {
    snapshot: ArtSnapshot,
    expected_sequence: u64,
    sequence: Arc<AtomicU64>,
    check_sequence: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotError {
    NotExist,
    Invalidated,
}

impl From<StaticError> for SnapshotError {
    fn from(_: StaticError) -> Self {
        Self::NotExist
    }
}

impl MemDbSnapshot {
    fn check_sequence(&self) -> Result<(), &'static str> {
        if !self.check_sequence || self.sequence.load(Ordering::Acquire) == self.expected_sequence {
            Ok(())
        } else {
            Err("invalid snapshot: snapshot sequence changed")
        }
    }

    pub fn get(&self, key: &[u8]) -> Result<Vec<u8>, SnapshotError> {
        self.check_sequence()
            .map_err(|_| SnapshotError::Invalidated)?;
        self.snapshot.get(key).map_err(SnapshotError::from)
    }

    pub fn get_entry(&self, key: &[u8], _: &[GetOption]) -> Result<ValueEntry, SnapshotError> {
        self.get(key).map(|value| ValueEntry::new(value, 0))
    }

    pub fn iter(
        &self,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
        reverse: bool,
    ) -> Box<dyn KvIterator> {
        Box::new(ArtSnapshotBufferIterator(
            self.snapshot.iter(lower, upper, reverse),
        ))
    }

    pub fn batched_iter(
        &self,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
        reverse: bool,
    ) -> BatchedSnapshotIterator {
        BatchedSnapshotIterator {
            inner: self.snapshot.iter(lower, upper, reverse),
            expected_sequence: self.expected_sequence,
            sequence: self.sequence.clone(),
        }
    }

    pub fn for_each(
        &self,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
        reverse: bool,
        mut function: impl FnMut(&[u8], &[u8]) -> Result<bool, &'static str>,
    ) -> Result<(), &'static str> {
        // Match `SnapshotWithMutex.ForEachInSnapshotRange`: this direct
        // traversal holds an owned immutable view, whereas only getter and
        // batched iterator operations check the source snapshot sequence.
        let mut iterator = self.snapshot.iter(lower, upper, reverse);
        while iterator.valid() {
            let key = iterator.key().to_vec();
            let value = iterator.value().to_vec();
            if function(&key, &value)? {
                return Ok(());
            }
            iterator.next()?;
        }
        Ok(())
    }

    /// Source snapshots release resources on `Close`; this owned Rust view has
    /// no external allocation to release before `Drop`.
    pub fn close(self) {}
}

struct RbtBufferIterator(RbtIterator);

impl KvIterator for RbtBufferIterator {
    fn valid(&self) -> bool {
        self.0.valid()
    }

    fn key(&self) -> &[u8] {
        self.0.key()
    }

    fn value(&mut self) -> &[u8] {
        self.0.value().unwrap_or_default()
    }

    fn has_value(&self) -> bool {
        self.0.has_value()
    }

    fn flags(&self) -> KeyFlags {
        self.0.flags()
    }

    fn next(&mut self) -> Result<(), &'static str> {
        if !self.0.valid() {
            return Err("iterator is finished");
        }
        self.0.next();
        Ok(())
    }
}

struct RbtSnapshotBufferIterator(RbtSnapshotIterator);

impl KvIterator for RbtSnapshotBufferIterator {
    fn valid(&self) -> bool {
        self.0.valid()
    }

    fn key(&self) -> &[u8] {
        self.0.key()
    }

    fn value(&mut self) -> &[u8] {
        self.0.value()
    }

    fn next(&mut self) -> Result<(), &'static str> {
        self.0.next()
    }
}

/// Source-compatible wrapper for the optional RBT MemBuffer implementation.
/// Unlike ART, its native iterator is intentionally a stable owned traversal
/// view and its snapshots do not use a sequence-number invalidation check.
pub struct RbtMemDb {
    rbt: Rbt,
}

impl Default for RbtMemDb {
    fn default() -> Self {
        Self::new()
    }
}

impl RbtMemDb {
    pub fn new() -> Self {
        Self { rbt: Rbt::new() }
    }

    pub fn get(&mut self, key: &[u8]) -> Result<Vec<u8>, StaticError> {
        self.rbt.get(key)
    }

    pub fn get_entry(&mut self, key: &[u8], _: &[GetOption]) -> Result<ValueEntry, StaticError> {
        self.get(key).map(|value| ValueEntry::new(value, 0))
    }

    pub fn batch_get(&mut self, keys: &[Vec<u8>]) -> BTreeMap<Vec<u8>, Vec<u8>> {
        if self.len() == 0 {
            return BTreeMap::new();
        }
        keys.iter()
            .filter_map(|key| self.get(key).ok().map(|value| (key.clone(), value)))
            .collect()
    }

    pub fn batch_get_entries(
        &mut self,
        keys: &[Vec<u8>],
        _: &[GetOption],
    ) -> BTreeMap<Vec<u8>, ValueEntry> {
        self.batch_get(keys)
            .into_iter()
            .map(|(key, value)| (key, ValueEntry::new(value, 0)))
            .collect()
    }

    pub fn get_flags(&mut self, key: &[u8]) -> Result<KeyFlags, StaticError> {
        self.rbt.flags(key)
    }

    pub fn set(
        &mut self,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if value.is_empty() {
            return Err(Box::new(StaticError::CannotSetNilValue));
        }
        self.rbt.set(key, Some(value), &[])
    }

    pub fn set_with_flags(
        &mut self,
        key: &[u8],
        value: &[u8],
        flags: &[FlagsOp],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if value.is_empty() {
            return Err(Box::new(StaticError::CannotSetNilValue));
        }
        self.rbt.set(key, Some(value), flags)
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.rbt.set(key, Some(&[]), &[])
    }

    pub fn delete_with_flags(
        &mut self,
        key: &[u8],
        flags: &[FlagsOp],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.rbt.set(key, Some(&[]), flags)
    }

    pub fn update_flags(&mut self, key: &[u8], flags: &[FlagsOp]) {
        self.rbt.update_flags(key, flags);
    }

    pub fn iter_with_flags(
        &self,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) -> Box<dyn KvIterator> {
        Box::new(RbtBufferIterator(self.rbt.iter_with_flags(lower, upper)))
    }

    pub fn iter_reverse_with_flags(&self, upper: Option<&[u8]>) -> Box<dyn KvIterator> {
        Box::new(RbtBufferIterator(self.rbt.iter_reverse_with_flags(upper)))
    }

    pub fn iter(&self, lower: Option<&[u8]>, upper: Option<&[u8]>) -> Box<dyn KvIterator> {
        Box::new(RbtBufferIterator(self.rbt.iter(lower, upper)))
    }

    pub fn iter_reverse(&self, upper: Option<&[u8]>, lower: Option<&[u8]>) -> Box<dyn KvIterator> {
        Box::new(RbtBufferIterator(self.rbt.iter_reverse(upper, lower)))
    }

    pub fn staging(&mut self) -> usize {
        self.rbt.staging()
    }

    pub fn is_staging(&self) -> bool {
        self.rbt.is_staging()
    }

    pub fn cleanup(&mut self, handle: usize) {
        self.rbt.cleanup(handle);
    }

    pub fn release(&mut self, handle: usize) {
        self.rbt.release(handle);
    }

    pub fn snapshot(&self) -> RbtMemDbSnapshot {
        RbtMemDbSnapshot {
            snapshot: self.rbt.snapshot(),
        }
    }

    pub fn snapshot_getter(&self) -> RbtMemDbSnapshot {
        self.snapshot()
    }

    /// Client-go's optional RBT wrapper returns a nil `*MemDB` here.
    pub fn get_memdb(&mut self) -> Option<&mut MemDb> {
        None
    }

    pub fn snapshot_iter(&self, lower: Option<&[u8]>, upper: Option<&[u8]>) -> Box<dyn KvIterator> {
        self.snapshot().iter(lower, upper, false)
    }

    pub fn snapshot_iter_reverse(
        &self,
        upper: Option<&[u8]>,
        lower: Option<&[u8]>,
    ) -> Box<dyn KvIterator> {
        self.snapshot().iter(lower, upper, true)
    }

    pub fn batched_snapshot_iter(
        &self,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
        reverse: bool,
    ) -> Box<dyn KvIterator> {
        self.snapshot().iter(lower, upper, reverse)
    }

    pub fn for_each_in_snapshot_range(
        &self,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
        reverse: bool,
        mut function: impl FnMut(&[u8], &[u8]) -> Result<bool, &'static str>,
    ) -> Result<(), &'static str> {
        let mut iterator = self.snapshot().iter(lower, upper, reverse);
        while iterator.valid() {
            let key = iterator.key().to_vec();
            let value = iterator.value().to_vec();
            if function(&key, &value)? {
                return Ok(());
            }
            iterator.next()?;
        }
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.rbt.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn size(&self) -> usize {
        self.rbt.size()
    }

    pub fn dirty(&self) -> bool {
        self.rbt.dirty()
    }

    pub fn set_entry_size_limit(&mut self, entry_limit: u64, buffer_limit: u64) {
        self.rbt.set_entry_size_limit(entry_limit, buffer_limit);
    }

    pub fn entry_size_limit(&self) -> (u64, u64) {
        self.rbt.entry_size_limit()
    }

    pub fn checkpoint(&self) -> usize {
        self.rbt.checkpoint()
    }

    pub fn revert_to_checkpoint(&mut self, checkpoint: usize) {
        self.rbt.revert_to_checkpoint(checkpoint);
    }

    pub fn inspect_stage(&self, handle: usize, function: impl FnMut(&[u8], KeyFlags, &[u8])) {
        self.rbt.inspect_stage(handle, function);
    }

    pub fn remove_from_buffer(&mut self, key: &[u8]) {
        self.rbt.remove_from_buffer(key);
    }

    pub fn set_memory_footprint_change_hook(&mut self, hook: Arc<dyn Fn(u64) + Send + Sync>) {
        self.rbt.set_memory_footprint_change_hook(hook);
    }

    pub fn memory_hook_is_set(&self) -> bool {
        self.rbt.memory_hook_is_set()
    }

    pub fn memory_footprint(&self) -> u64 {
        self.rbt.memory_footprint()
    }

    pub fn cache_hit_count(&self) -> u64 {
        self.rbt.cache_hit_count()
    }

    pub fn cache_miss_count(&self) -> u64 {
        self.rbt.cache_miss_count()
    }

    pub fn discard_values(&mut self) {
        self.rbt.discard_values();
    }

    pub fn reset(&mut self) {
        self.rbt.reset();
    }

    pub fn select_value_history(
        &mut self,
        key: &[u8],
        predicate: impl FnMut(&[u8]) -> bool,
    ) -> Result<Option<Vec<u8>>, StaticError> {
        self.rbt.select_value_history(key, predicate)
    }

    pub fn flush(&self, _: bool) -> Result<bool, String> {
        Ok(false)
    }

    pub fn flush_wait(&self) -> Result<(), String> {
        Ok(())
    }

    pub fn metrics(&self) -> PipelinedMetrics {
        PipelinedMetrics {
            flush_wait_duration: Duration::ZERO,
            total_duration: Duration::ZERO,
            memdb_hit_count: 0,
            memdb_miss_count: 0,
        }
    }
}

pub struct RbtMemDbSnapshot {
    snapshot: RbtSnapshot,
}

impl RbtMemDbSnapshot {
    pub fn get(&self, key: &[u8]) -> Result<Vec<u8>, StaticError> {
        self.snapshot.get(key)
    }

    pub fn get_entry(&self, key: &[u8], _: &[GetOption]) -> Result<ValueEntry, StaticError> {
        self.get(key).map(|value| ValueEntry::new(value, 0))
    }

    pub fn iter(
        &self,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
        reverse: bool,
    ) -> Box<dyn KvIterator> {
        let iterator = if reverse {
            self.snapshot.iter_reverse(upper, lower)
        } else {
            self.snapshot.iter(lower, upper)
        };
        Box::new(RbtSnapshotBufferIterator(iterator))
    }

    pub fn close(self) {}
}

/// Native stable-view mapping of client-go's growing snapshot batch iterator.
/// The immutable snapshot is already owned, so it does not need to rebuild an
/// underlying unsafe ART iterator between batches; its validity still follows
/// client-go's stage-0 sequence contract.
pub struct BatchedSnapshotIterator {
    inner: SnapshotIterator,
    expected_sequence: u64,
    sequence: Arc<AtomicU64>,
}

impl BatchedSnapshotIterator {
    fn check_sequence(&self) -> Result<(), &'static str> {
        if self.sequence.load(Ordering::Acquire) == self.expected_sequence {
            Ok(())
        } else {
            Err("invalid snapshot: snapshot sequence changed")
        }
    }

    pub fn valid(&self) -> bool {
        self.check_sequence().is_ok() && self.inner.valid()
    }

    pub fn key(&self) -> &[u8] {
        self.inner.key()
    }

    pub fn value(&mut self) -> &[u8] {
        self.inner.value()
    }

    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<(), &'static str> {
        self.check_sequence()?;
        self.inner.next()
    }
}

/// Immutable in-process snapshot used by the native union-store adapter.
#[derive(Clone, Default)]
pub struct MapSnapshot {
    entries: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl MapSnapshot {
    pub fn insert(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) {
        self.entries.insert(key.into(), value.into());
    }

    pub fn get(&self, key: &[u8]) -> Result<Vec<u8>, StaticError> {
        self.entries.get(key).cloned().ok_or(StaticError::NotExist)
    }

    /// Native form of client-go's `mockSnapshot.Get`: the test snapshot only
    /// fabricates a commit timestamp when callers explicitly request it.
    pub fn get_entry(&self, key: &[u8], options: &[GetOption]) -> Result<ValueEntry, StaticError> {
        let mut entry = ValueEntry::new(self.get(key)?, 0);
        if options.contains(&GetOption::ReturnCommitTs) {
            entry.commit_ts = 1;
            if let Some(first) = key.first() {
                entry.commit_ts = 1000 + u64::from(*first);
            }
        }
        Ok(entry)
    }

    /// Source mock snapshot batch reads omit missing keys.
    pub fn batch_get(&self, keys: &[Vec<u8>]) -> BTreeMap<Vec<u8>, Vec<u8>> {
        keys.iter()
            .filter_map(|key| self.get(key).ok().map(|value| (key.clone(), value)))
            .collect()
    }

    pub fn batch_get_entries(
        &self,
        keys: &[Vec<u8>],
        options: &[GetOption],
    ) -> BTreeMap<Vec<u8>, ValueEntry> {
        keys.iter()
            .filter_map(|key| {
                self.get_entry(key, options)
                    .ok()
                    .map(|entry| (key.clone(), entry))
            })
            .collect()
    }

    pub fn iter(
        &self,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
        reverse: bool,
    ) -> Box<dyn KvIterator> {
        let lower = lower.unwrap_or_default();
        let entries = self
            .entries
            .iter()
            .filter(|(key, _)| {
                key.as_slice() >= lower && upper.is_none_or(|end| key.as_slice() < end)
            })
            .map(|(key, value)| (key.clone(), value.clone()));
        Box::new(VecIterator::new(entries, reverse))
    }
}

/// A merge iterator where MemDB updates override snapshot values and empty
/// values are tombstones.
pub struct UnionIterator {
    dirty: Box<dyn KvIterator>,
    snapshot: Box<dyn KvIterator>,
    dirty_valid: bool,
    snapshot_valid: bool,
    current_is_dirty: bool,
    valid: bool,
    reverse: bool,
}

impl UnionIterator {
    pub fn new(
        dirty: Box<dyn KvIterator>,
        snapshot: Box<dyn KvIterator>,
        reverse: bool,
    ) -> Result<Self, &'static str> {
        let mut iterator = Self {
            dirty_valid: dirty.valid(),
            snapshot_valid: snapshot.valid(),
            dirty,
            snapshot,
            current_is_dirty: false,
            valid: false,
            reverse,
        };
        iterator.update_current()?;
        Ok(iterator)
    }

    fn dirty_next(&mut self) -> Result<(), &'static str> {
        let result = self.dirty.next();
        self.dirty_valid = self.dirty.valid();
        result
    }

    fn snapshot_next(&mut self) -> Result<(), &'static str> {
        let result = self.snapshot.next();
        self.snapshot_valid = self.snapshot.valid();
        result
    }

    fn update_current(&mut self) -> Result<(), &'static str> {
        loop {
            self.valid = true;
            match (self.dirty_valid, self.snapshot_valid) {
                (false, false) => {
                    self.valid = false;
                    return Ok(());
                }
                (false, true) => {
                    self.current_is_dirty = false;
                    return Ok(());
                }
                (true, false) => {
                    if is_tombstone(self.dirty.value()) {
                        self.dirty_next()?;
                        continue;
                    }
                    self.current_is_dirty = true;
                    return Ok(());
                }
                (true, true) => {
                    let mut ordering = self.dirty.key().cmp(self.snapshot.key());
                    if self.reverse {
                        ordering = ordering.reverse();
                    }
                    match ordering {
                        std::cmp::Ordering::Equal => {
                            if is_tombstone(self.dirty.value()) {
                                // The snapshot has a record that this
                                // transaction deleted.
                                self.dirty_next()?;
                                self.snapshot_next()?;
                                continue;
                            }
                            self.snapshot_next()?;
                            self.current_is_dirty = true;
                            return Ok(());
                        }
                        std::cmp::Ordering::Greater => {
                            self.current_is_dirty = false;
                            return Ok(());
                        }
                        std::cmp::Ordering::Less => {
                            if is_tombstone(self.dirty.value()) {
                                log::warn!(key = crate::redact::key(self.dirty.key()); "delete a record not exists?");
                                self.dirty_next()?;
                                continue;
                            }
                            self.current_is_dirty = true;
                            return Ok(());
                        }
                    }
                }
            }
        }
    }

    pub fn valid(&self) -> bool {
        self.valid
    }

    pub fn key(&self) -> &[u8] {
        if self.current_is_dirty {
            self.dirty.key()
        } else {
            self.snapshot.key()
        }
    }

    pub fn value(&mut self) -> &[u8] {
        if self.current_is_dirty {
            self.dirty.value()
        } else {
            self.snapshot.value()
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<(), &'static str> {
        if !self.valid {
            return Err("iterator is finished");
        }
        if self.current_is_dirty {
            self.dirty_next()?;
        } else {
            self.snapshot_next()?;
        }
        self.update_current()
    }
}

/// Source-equivalent local-write/snapshot-read union store.
pub struct UnionStore {
    mem: MemDb,
    snapshot: MapSnapshot,
}

pub const MIN_FLUSH_KEYS: usize = 10_000;
pub const MIN_FLUSH_MEMORY: u64 = 16 * 1024 * 1024;
pub const FORCE_FLUSH_MEMORY: u64 = 128 * 1024 * 1024;

/// client-go `flushOption`.
struct FlushOption {
    min_flush_keys: usize,
    min_flush_mem_size: u64,
    force_flush_mem_size_threshold: u64,
}

/// client-go `newFlushOption`: the thresholds, which the
/// `pipelinedMemDBMinFlushKeys`, `pipelinedMemDBMinFlushSize` and
/// `pipelinedMemDBForceFlushSizeThreshold` failpoints override.
fn new_flush_option() -> FlushOption {
    let int_failpoint = |name: &str| {
        crate::util::eval_failpoint(name, |value| value.and_then(|value| value.trim().parse::<u64>().ok()))
            .ok()
            .flatten()
            .flatten()
    };
    let mut opt = FlushOption {
        min_flush_keys: MIN_FLUSH_KEYS,
        min_flush_mem_size: MIN_FLUSH_MEMORY,
        force_flush_mem_size_threshold: FORCE_FLUSH_MEMORY,
    };
    if let Some(value) = int_failpoint("pipelinedMemDBMinFlushKeys") {
        opt.min_flush_keys = value as usize;
    }
    if let Some(value) = int_failpoint("pipelinedMemDBMinFlushSize") {
        opt.min_flush_mem_size = value;
    }
    if let Some(value) = int_failpoint("pipelinedMemDBForceFlushSizeThreshold") {
        opt.force_flush_mem_size_threshold = value;
    }
    opt
}

type FlushFunction = Arc<dyn Fn(u64, Arc<MemDb>) -> Result<(), PipelinedError> + Send + Sync>;
type RemoteBatchGetter =
    Arc<dyn Fn(&[Vec<u8>]) -> Result<BTreeMap<Vec<u8>, Vec<u8>>, String> + Send + Sync>;

/// Errors surfaced by pipelined flushing.
///
/// `KeyExists` maps client-go's `ErrKeyExist`: after the server reports an
/// already-exists key, the error is enriched with the value still held in the
/// immutable flushing MemDB.
#[derive(Debug)]
pub enum PipelinedError {
    Message(String),
    KeyExists(KeyExistsError),
    /// Any other client error the flush met, kept whole so the caller can
    /// read it as client-go's caller does (`extractKeyErr`'s write conflict).
    Client(Box<crate::Error>),
}

impl PipelinedError {
    pub fn message(message: impl Into<String>) -> Self {
        Self::Message(message.into())
    }
}

impl fmt::Display for PipelinedError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Message(message) => formatter.write_str(message),
            Self::KeyExists(error) => error.fmt(formatter),
            Self::Client(error) => error.fmt(formatter),
        }
    }
}

impl StdError for PipelinedError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Message(_) | Self::Client(_) => None,
            Self::KeyExists(error) => Some(error),
        }
    }
}

impl From<crate::Error> for PipelinedError {
    fn from(error: crate::Error) -> Self {
        fn take_key_exists(error: crate::Error) -> Option<KeyExistsError> {
            match error {
                crate::Error::KeyExists(error) => Some(error),
                crate::Error::ExtractedErrors(errors) | crate::Error::MultipleKeyErrors(errors) => {
                    errors.into_iter().find_map(take_key_exists)
                }
                crate::Error::PessimisticLockError { inner, .. } => take_key_exists(*inner),
                _ => None,
            }
        }

        fn has_key_exists(error: &crate::Error) -> bool {
            match error {
                crate::Error::KeyExists(_) => true,
                crate::Error::ExtractedErrors(errors) | crate::Error::MultipleKeyErrors(errors) => {
                    errors.iter().any(has_key_exists)
                }
                crate::Error::PessimisticLockError { inner, .. } => has_key_exists(inner),
                _ => false,
            }
        }

        if !has_key_exists(&error) {
            return Self::Client(Box::new(error));
        }
        let message = error.to_string();
        match take_key_exists(error) {
            Some(error) => Self::KeyExists(error),
            None => Self::Message(message),
        }
    }
}

impl From<PipelinedError> for crate::Error {
    fn from(error: PipelinedError) -> Self {
        match error {
            PipelinedError::KeyExists(error) => Self::KeyExists(error),
            PipelinedError::Message(message) => Self::StringError(message),
            PipelinedError::Client(error) => *error,
        }
    }
}

/// Native counterpart to client-go's pipelined MemDB.
///
/// The current generation remains mutable while an immutable `Arc<MemDb>` is
/// handed to one flush worker. Reads prefer mutable state, then that flushing
/// generation, then the caller-provided remote buffer getter.
pub struct PipelinedMemDb {
    mem: MemDb,
    flushing: Option<Arc<MemDb>>,
    completion: Option<tokio::sync::oneshot::Receiver<Result<(), PipelinedError>>>,
    flush: FlushFunction,
    remote_batch_get: RemoteBatchGetter,
    accumulated_len: usize,
    accumulated_size: usize,
    generation: u64,
    entry_limit: u64,
    min_flush_keys: usize,
    min_flush_memory: u64,
    force_flush_memory: u64,
    batch_cache: Option<BTreeMap<Vec<u8>, Option<Vec<u8>>>>,
    mem_change_hook: Option<Arc<dyn Fn(u64) + Send + Sync>>,
    is_flushing: Arc<AtomicBool>,
    flush_wait_duration: Duration,
    accumulated_cache_hits: u64,
    accumulated_cache_misses: u64,
    started_at: Instant,
}

impl PipelinedMemDb {
    pub fn new(remote_batch_get: RemoteBatchGetter, flush: FlushFunction) -> Self {
        let flush_option = new_flush_option();
        Self {
            mem: MemDb::new(),
            flushing: None,
            completion: None,
            flush,
            remote_batch_get,
            accumulated_len: 0,
            accumulated_size: 0,
            generation: 0,
            entry_limit: u64::MAX,
            min_flush_keys: flush_option.min_flush_keys,
            min_flush_memory: flush_option.min_flush_mem_size,
            force_flush_memory: flush_option.force_flush_mem_size_threshold,
            batch_cache: None,
            mem_change_hook: None,
            is_flushing: Arc::new(AtomicBool::new(false)),
            flush_wait_duration: Duration::ZERO,
            accumulated_cache_hits: 0,
            accumulated_cache_misses: 0,
            started_at: Instant::now(),
        }
    }

    #[cfg(test)]
    fn set_flush_thresholds(&mut self, min_keys: usize, min_memory: u64, force_memory: u64) {
        self.min_flush_keys = min_keys;
        self.min_flush_memory = min_memory;
        self.force_flush_memory = force_memory;
    }

    pub fn dirty(&self) -> bool {
        self.mem.dirty() || self.accumulated_len > 0
    }

    pub fn len(&self) -> usize {
        self.accumulated_len + self.mem.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn size(&self) -> usize {
        self.accumulated_size + self.mem.size()
    }

    pub fn memory_footprint(&self) -> u64 {
        self.mem.memory_footprint()
            + self
                .flushing
                .as_ref()
                .map_or(0, |buffer| buffer.memory_footprint())
    }

    pub fn on_flushing(&self) -> bool {
        self.is_flushing.load(Ordering::Acquire)
    }

    pub fn set_entry_size_limit(&mut self, entry_limit: u64) {
        self.entry_limit = entry_limit;
        self.mem.set_entry_size_limit(entry_limit, u64::MAX);
    }

    /// The source intentionally ignores its total-buffer argument because the
    /// force-flush threshold is the buffer limit for pipelined mode.
    pub fn set_entry_size_limits(&mut self, entry_limit: u64, _: u64) {
        self.set_entry_size_limit(entry_limit);
    }

    pub fn set(
        &mut self,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let result = self.mem.set(key, value);
        self.on_mem_change();
        result
    }

    pub fn set_with_flags(
        &mut self,
        key: &[u8],
        value: &[u8],
        flags: &[FlagsOp],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let result = self.mem.set_with_flags(key, value, flags);
        self.on_mem_change();
        result
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let result = self.mem.delete(key);
        self.on_mem_change();
        result
    }

    pub fn delete_with_flags(
        &mut self,
        key: &[u8],
        flags: &[FlagsOp],
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let result = self.mem.delete_with_flags(key, flags);
        self.on_mem_change();
        result
    }

    pub fn get_local(&mut self, key: &[u8]) -> Result<Vec<u8>, StaticError> {
        match self.mem.get_local(key) {
            Ok(value) => Ok(value),
            Err(StaticError::NotExist) => self
                .flushing
                .as_ref()
                .ok_or(StaticError::NotExist)?
                .get_readonly(key),
            Err(error) => Err(error),
        }
    }

    pub fn get_flags(&mut self, key: &[u8]) -> Result<KeyFlags, StaticError> {
        match self.mem.get_flags(key) {
            Ok(flags) => Ok(flags),
            Err(StaticError::NotExist) => self
                .flushing
                .as_ref()
                .ok_or(StaticError::NotExist)?
                .get_flags_readonly(key),
            Err(error) => Err(error),
        }
    }

    pub fn update_flags(&mut self, key: &[u8], flags: &[FlagsOp]) {
        self.mem.update_flags(key, flags);
    }

    pub fn get(&mut self, key: &[u8]) -> Result<Vec<u8>, String> {
        match self.get_local(key) {
            Ok(value) => Ok(value),
            Err(StaticError::NotExist) => {
                if let Some(cached) = self.batch_cache.as_ref().and_then(|cache| cache.get(key)) {
                    return cached.clone().ok_or_else(|| "key not found".to_owned());
                }
                (self.remote_batch_get)(&[key.to_vec()])
                    .map_err(|error| error.to_string())?
                    .remove(key)
                    .ok_or_else(|| "key not found".to_owned())
            }
            Err(error) => Err(error.to_string()),
        }
    }

    /// Pipelined MemDB, like its source counterpart, ignores read options and
    /// returns zero commit timestamps for both local and flushed values.
    pub fn get_entry(&mut self, key: &[u8], _: &[GetOption]) -> Result<ValueEntry, String> {
        self.get(key).map(|value| ValueEntry::new(value, 0))
    }

    pub fn batch_get(&mut self, keys: &[Vec<u8>]) -> Result<BTreeMap<Vec<u8>, Vec<u8>>, String> {
        let mut result = BTreeMap::new();
        let mut remote_keys = Vec::new();
        let mut cache_updates = BTreeMap::new();
        for key in keys {
            match self.get_local(key) {
                Ok(value) => {
                    cache_updates.insert(key.clone(), Some(value.clone()));
                    result.insert(key.clone(), value);
                }
                Err(StaticError::NotExist) => remote_keys.push(key.clone()),
                Err(error) => return Err(error.to_string()),
            }
        }
        let remote = (self.remote_batch_get)(&remote_keys)?;
        for key in remote_keys {
            match remote.get(&key) {
                Some(value) => {
                    cache_updates.insert(key.clone(), Some(value.clone()));
                    result.insert(key, value.clone());
                }
                None => {
                    cache_updates.insert(key, None);
                }
            }
        }
        self.batch_cache
            .get_or_insert_with(BTreeMap::new)
            .extend(cache_updates);
        Ok(result)
    }

    pub fn batch_get_entries(
        &mut self,
        keys: &[Vec<u8>],
        _: &[GetOption],
    ) -> Result<BTreeMap<Vec<u8>, ValueEntry>, String> {
        self.batch_get(keys).map(|entries| {
            entries
                .into_iter()
                .map(|(key, value)| (key, ValueEntry::new(value, 0)))
                .collect()
        })
    }

    pub fn staging(&mut self) -> usize {
        self.mem.staging()
    }

    pub fn cleanup(&mut self, handle: usize) {
        self.mem.cleanup(handle);
    }

    pub fn release(&mut self, handle: usize) {
        self.mem.release(handle);
    }

    /// The source forbids callers from bypassing pipelined generations.
    pub fn get_memdb(&mut self) -> ! {
        panic!("GetMemDB should not be invoked for PipelinedMemDB")
    }

    pub fn iter(
        &self,
        _: Option<&[u8]>,
        _: Option<&[u8]>,
    ) -> Result<Box<dyn KvIterator>, &'static str> {
        Err("pipelined memdb does not support Iter")
    }

    pub fn iter_reverse(
        &self,
        _: Option<&[u8]>,
        _: Option<&[u8]>,
    ) -> Result<Box<dyn KvIterator>, &'static str> {
        Err("pipelined memdb does not support IterReverse")
    }

    pub fn for_each_in_snapshot_range(
        &self,
        _: Option<&[u8]>,
        _: Option<&[u8]>,
        _: bool,
        _: impl FnMut(&[u8], &[u8]) -> Result<bool, &'static str>,
    ) -> Result<(), &'static str> {
        Err("pipelined memdb does not support ForEachInSnapshotRange")
    }

    pub fn snapshot_iter(&self, _: Option<&[u8]>, _: Option<&[u8]>) -> Box<dyn KvIterator> {
        Box::new(ErrorIterator {
            error: "SnapshotIter is not supported for PipelinedMemDB",
        })
    }

    pub fn snapshot_iter_reverse(&self, _: Option<&[u8]>, _: Option<&[u8]>) -> Box<dyn KvIterator> {
        Box::new(ErrorIterator {
            error: "SnapshotIter is not supported for PipelinedMemDB",
        })
    }

    pub fn snapshot_getter(&self) -> ! {
        panic!("SnapshotGetter is not supported for PipelinedMemDB")
    }

    pub fn get_snapshot(&self) -> ! {
        panic!("GetSnapshot is not supported for PipelinedMemDB")
    }

    pub fn remove_from_buffer(&mut self, _: &[u8]) -> ! {
        panic!("RemoveFromBuffer is not supported for PipelinedMemDB")
    }

    pub fn inspect_stage(&self, _: usize, _: impl FnMut(&[u8], KeyFlags, &[u8])) -> ! {
        panic!("InspectStage is not supported for PipelinedMemDB")
    }

    pub fn checkpoint(&self) -> ! {
        panic!("Checkpoint is not supported for PipelinedMemDB")
    }

    pub fn revert_to_checkpoint(&mut self, _: &MemdbCheckpoint) -> ! {
        panic!("RevertToCheckpoint is not supported for PipelinedMemDB")
    }

    pub fn batched_snapshot_iter(&self, _: Option<&[u8]>, _: Option<&[u8]>, _: bool) -> ! {
        panic!("BatchedSnapshotIter is not supported for PipelinedMemDB")
    }

    pub fn set_memory_footprint_change_hook(&mut self, hook: Arc<dyn Fn(u64) + Send + Sync>) {
        self.mem_change_hook = Some(hook);
    }

    pub fn memory_hook_is_set(&self) -> bool {
        self.mem_change_hook.is_some()
    }

    fn on_mem_change(&self) {
        if let Some(hook) = &self.mem_change_hook {
            hook(self.memory_footprint());
        }
    }

    fn needs_flush(&self) -> bool {
        let memory = self.mem.memory_footprint();
        memory >= self.min_flush_memory
            && (self.mem.len() >= self.min_flush_keys || memory >= self.force_flush_memory)
    }

    fn wait_for_flush(&mut self) -> Result<(), PipelinedError> {
        let Some(completion) = self.completion.take() else {
            return Ok(());
        };
        let start = Instant::now();
        let result = crate::go::block_on(completion)
            .map_err(|_| PipelinedError::message("pipelined flush worker disconnected"))?;
        self.flush_wait_duration += start.elapsed();
        let result = match result {
            Err(PipelinedError::KeyExists(mut error)) => {
                if let Some(flushing) = &self.flushing {
                    if let Ok(value) = flushing.get_readonly(&error.already_exist.key) {
                        error.value = value;
                    }
                }
                Err(PipelinedError::KeyExists(error))
            }
            result => result,
        };
        self.flushing = None;
        result
    }

    /// Flushes when the configured key/memory condition is met, or
    /// unconditionally when `force` is true. A second flush waits for the
    /// prior generation when the current buffer crossed the force threshold.
    pub fn flush(&mut self, force: bool) -> Result<bool, PipelinedError> {
        self.batch_cache = None;
        if self.mem.is_staging() {
            return Err(PipelinedError::message(
                "there are stages unreleased when Flush is called",
            ));
        }
        if !force && !self.needs_flush() {
            return Ok(false);
        }
        if self.flushing.is_some() {
            if !force
                && self.is_flushing.load(Ordering::Acquire)
                && self.mem.memory_footprint() < self.force_flush_memory
            {
                return Ok(false);
            }
            self.wait_for_flush()?;
        }

        let old = std::mem::take(&mut self.mem);
        let old = Arc::new(old);
        self.accumulated_len += old.len();
        self.accumulated_size += old.size();
        self.accumulated_cache_hits += old.cache_hit_count();
        self.accumulated_cache_misses += old.cache_miss_count();
        self.flushing = Some(old.clone());
        self.mem = MemDb::new();
        self.mem.set_entry_size_limit(self.entry_limit, u64::MAX);
        self.generation += 1;
        let generation = self.generation;
        let flush = self.flush.clone();
        let is_flushing = self.is_flushing.clone();
        is_flushing.store(true, Ordering::Release);
        let (sender, receiver) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            let _ = crate::util::eval_failpoint("beforePipelinedFlush", |_| ());
            let timer = crate::stats::PipelinedFlushTimer::start(old.len(), old.size());
            let result = flush(generation, old);
            drop(timer);
            is_flushing.store(false, Ordering::Release);
            let _ = sender.send(result);
        });
        self.completion = Some(receiver);
        self.on_mem_change();
        Ok(true)
    }

    pub fn flush_wait(&mut self) -> Result<(), PipelinedError> {
        self.wait_for_flush()
    }

    pub fn metrics(&self) -> PipelinedMetrics {
        PipelinedMetrics {
            flush_wait_duration: self.flush_wait_duration,
            total_duration: self.started_at.elapsed(),
            memdb_hit_count: self.accumulated_cache_hits + self.mem.cache_hit_count(),
            memdb_miss_count: self.accumulated_cache_misses + self.mem.cache_miss_count(),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct PipelinedMetrics {
    pub flush_wait_duration: Duration,
    pub total_duration: Duration,
    pub memdb_hit_count: u64,
    pub memdb_miss_count: u64,
}

impl UnionStore {
    pub fn new(mem: MemDb, snapshot: MapSnapshot) -> Self {
        Self { mem, snapshot }
    }

    pub fn mem_buffer(&mut self) -> &mut MemDb {
        &mut self.mem
    }

    pub fn get(&mut self, key: &[u8]) -> crate::Result<Vec<u8>> {
        self.get_entry(key, &[]).map(|entry| entry.value)
    }

    pub fn get_entry(
        &mut self,
        key: &[u8],
        options: &[GetOption],
    ) -> crate::Result<ValueEntry> {
        match self.mem.get_entry(key, options) {
            Ok(entry) if is_tombstone(&entry.value) => Err(StaticError::NotExist.into()),
            Ok(entry) => Ok(entry),
            Err(crate::Error::Static(StaticError::NotExist)) => Ok(self.snapshot.get_entry(key, options)?),
            Err(error) => Err(error),
        }
    }

    pub fn iter(
        &self,
        lower: Option<&[u8]>,
        upper: Option<&[u8]>,
    ) -> Result<UnionIterator, &'static str> {
        UnionIterator::new(
            self.mem.iter(lower, upper),
            self.snapshot.iter(lower, upper, false),
            false,
        )
    }

    pub fn iter_reverse(
        &self,
        upper: Option<&[u8]>,
        lower: Option<&[u8]>,
    ) -> Result<UnionIterator, &'static str> {
        UnionIterator::new(
            self.mem.iter_reverse(upper, lower),
            self.snapshot.iter(lower, upper, true),
            true,
        )
    }

    pub fn has_presume_key_not_exists(&mut self, key: &[u8]) -> bool {
        self.mem
            .get_flags(key)
            .is_ok_and(|flags| flags.has_presume_key_not_exists())
    }

    pub fn unmark_presume_key_not_exists(&mut self, key: &[u8]) {
        self.mem
            .update_flags(key, &[FlagsOp::DelPresumeKeyNotExists]);
    }

    /// Matches `KVUnionStore.SetEntrySizeLimit`: zero means unlimited rather
    /// than a zero-byte limit.
    pub fn set_entry_size_limit(&mut self, entry_limit: u64, buffer_limit: u64) {
        self.mem.set_entry_size_limit(
            if entry_limit == 0 {
                u64::MAX
            } else {
                entry_limit
            },
            if buffer_limit == 0 {
                u64::MAX
            } else {
                buffer_limit
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use unistore::{Mutation, MvccStore};

    trait TestMemBuffer {
        fn set_value(&mut self, key: &[u8], value: &[u8]);
        fn delete_value(&mut self, key: &[u8]);
        fn get_value(&mut self, key: &[u8]) -> Result<Vec<u8>, StaticError>;
        fn iter_all(&self) -> Box<dyn KvIterator>;
        fn staging_handle(&mut self) -> usize;
        fn cleanup_handle(&mut self, handle: usize);
        fn release_handle(&mut self, handle: usize);
        fn len_value(&self) -> usize;
        fn size_value(&self) -> usize;
    }

    /// The singleton category of an error a local lookup returned.
    fn static_error(error: crate::Error) -> StaticError {
        match error {
            crate::Error::Static(error) => error,
            error => panic!("not a static error: {error:?}"),
        }
    }

    impl TestMemBuffer for MemDb {
        fn set_value(&mut self, key: &[u8], value: &[u8]) {
            self.set(key, value).unwrap();
        }
        fn delete_value(&mut self, key: &[u8]) {
            self.delete(key).unwrap();
        }
        fn get_value(&mut self, key: &[u8]) -> Result<Vec<u8>, StaticError> {
            self.get(key).map_err(static_error)
        }
        fn iter_all(&self) -> Box<dyn KvIterator> {
            self.iter(None, None)
        }
        fn staging_handle(&mut self) -> usize {
            self.staging()
        }
        fn cleanup_handle(&mut self, handle: usize) {
            self.cleanup(handle);
        }
        fn release_handle(&mut self, handle: usize) {
            self.release(handle);
        }
        fn len_value(&self) -> usize {
            self.len()
        }
        fn size_value(&self) -> usize {
            self.size()
        }
    }

    impl TestMemBuffer for RbtMemDb {
        fn set_value(&mut self, key: &[u8], value: &[u8]) {
            self.set(key, value).unwrap();
        }
        fn delete_value(&mut self, key: &[u8]) {
            self.delete(key).unwrap();
        }
        fn get_value(&mut self, key: &[u8]) -> Result<Vec<u8>, StaticError> {
            self.get(key)
        }
        fn iter_all(&self) -> Box<dyn KvIterator> {
            self.iter(None, None)
        }
        fn staging_handle(&mut self) -> usize {
            self.staging()
        }
        fn cleanup_handle(&mut self, handle: usize) {
            self.cleanup(handle);
        }
        fn release_handle(&mut self, handle: usize) {
            self.release(handle);
        }
        fn len_value(&self) -> usize {
            self.len()
        }
        fn size_value(&self) -> usize {
            self.size()
        }
    }

    fn next_random(state: &mut u64) -> u64 {
        *state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        *state
    }

    fn assert_matches_oracle(
        buffer: &mut impl TestMemBuffer,
        oracle: &BTreeMap<Vec<u8>, Vec<u8>>,
        operation: usize,
    ) {
        let mut actual = BTreeMap::new();
        let mut iterator = buffer.iter_all();
        while iterator.valid() {
            actual.insert(iterator.key().to_vec(), iterator.value().to_vec());
            iterator.next().unwrap();
        }
        if actual != *oracle {
            let unexpected = actual.keys().find(|key| !oracle.contains_key(*key));
            let missing = oracle.keys().find(|key| !actual.contains_key(*key));
            panic!(
                "iteration mismatch after operation {operation}: unexpected={unexpected:?}, missing={missing:?}"
            );
        }
        assert_eq!(
            buffer.len_value(),
            oracle.len(),
            "entry-count mismatch after operation {operation}"
        );
        assert_eq!(
            buffer.size_value(),
            oracle
                .iter()
                .map(|(key, value)| key.len() + value.len())
                .sum::<usize>()
        );
        let mut iterator = buffer.iter_all();
        for (key, value) in oracle {
            assert!(iterator.valid());
            assert_eq!(iterator.key(), key);
            assert_eq!(iterator.value(), value);
            iterator.next().unwrap();
            assert_eq!(buffer.get_value(key).unwrap(), *value);
        }
        assert!(!iterator.valid());
    }

    fn randomized_staging_oracle(buffer: &mut impl TestMemBuffer) {
        let mut random = 0x8f53_3a21_9c77_4e11;
        let mut oracle = BTreeMap::new();
        let mut stages = Vec::new();
        for operation in 0..4_000 {
            let choice = next_random(&mut random);
            if choice.is_multiple_of(19) && stages.len() < 8 {
                stages.push((buffer.staging_handle(), oracle.clone()));
            } else if choice.is_multiple_of(23) && !stages.is_empty() {
                let (handle, before) = stages.pop().unwrap();
                if choice & 1 == 0 {
                    buffer.cleanup_handle(handle);
                    oracle = before;
                } else {
                    buffer.release_handle(handle);
                }
            } else {
                let key_len = (choice as usize % 8) + 1;
                let mut key = next_random(&mut random).to_be_bytes().to_vec();
                key.truncate(key_len);
                if choice.is_multiple_of(11) {
                    buffer.delete_value(&key);
                    oracle.insert(key, Vec::new());
                } else {
                    let value_len = ((choice >> 8) as usize % 16) + 1;
                    let mut value = next_random(&mut random).to_be_bytes().to_vec();
                    value.resize(value_len, operation as u8);
                    buffer.set_value(&key, &value);
                    oracle.insert(key, value);
                }
            }
            assert_matches_oracle(buffer, &oracle, operation);
        }
        while let Some((handle, _)) = stages.pop() {
            buffer.release_handle(handle);
        }
        assert_matches_oracle(buffer, &oracle, 4_000);
    }

    /// Deterministic equivalent of client-go's non-race `TestRandomDerive`:
    /// 101 nested stages each write 512 values, and selected child stages roll
    /// back after their descendants have released into them.
    fn deeply_nested_staging_oracle(
        buffer: &mut impl TestMemBuffer,
        oracle: &mut BTreeMap<Vec<u8>, Vec<u8>>,
        depth: u16,
    ) {
        let before = oracle.clone();
        let handle = buffer.staging_handle();
        for index in 0..512u16 {
            let key = ((usize::from(depth) * 317 + usize::from(index)) % 2_048)
                .to_be_bytes()
                .to_vec();
            let value = vec![depth as u8, index as u8, (index >> 8) as u8];
            buffer.set_value(&key, &value);
            oracle.insert(key, value);
        }
        if depth < 100 {
            deeply_nested_staging_oracle(buffer, oracle, depth + 1);
        }
        if depth > 0 && depth % 7 == 3 {
            buffer.cleanup_handle(handle);
            *oracle = before;
        } else {
            buffer.release_handle(handle);
        }
    }

    fn collect(mut iterator: UnionIterator) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut entries = Vec::new();
        while iterator.valid() {
            entries.push((iterator.key().to_vec(), iterator.value().to_vec()));
            iterator.next().unwrap();
        }
        entries
    }

    #[test]
    fn memdb_set_delete_staging_and_snapshot_match_source_contract() {
        let db = MemDb::new();
        assert!(db.set(b"key", b"").is_err());
        db.set(b"key", b"value").unwrap();
        assert_eq!(db.get(b"key").unwrap(), b"value");
        db.delete(b"key").unwrap();
        assert_eq!(db.get(b"key").unwrap(), b"");
        let stage = db.staging();
        db.set_with_flags(b"staged", b"value", &[FlagsOp::SetKeyLocked])
            .unwrap();
        let snapshot = db.snapshot();
        assert!(snapshot.get(b"staged").is_err());
        db.cleanup(stage);
        assert!(db.get(b"staged").is_err());
        assert!(db.get_flags(b"staged").unwrap().has_locked());
    }

    #[test]
    fn snapshot_batches_survive_staged_writes_and_invalidate_on_stage_zero_release() {
        let db = MemDb::new();
        db.set(b"a", b"one").unwrap();
        let stage = db.staging();
        db.set(b"a", b"two").unwrap();
        db.set(b"b", b"three").unwrap();
        let snapshot = db.snapshot();
        assert_eq!(snapshot.get(b"a").unwrap(), b"one");
        assert_eq!(snapshot.get(b"b"), Err(SnapshotError::NotExist));
        let mut forward = snapshot.batched_iter(None, None, false);
        assert!(forward.valid());
        assert_eq!(forward.key(), b"a");
        assert_eq!(forward.value(), b"one");
        forward.next().unwrap();
        assert!(!forward.valid());

        let mut range = Vec::new();
        snapshot
            .for_each(None, None, false, |key, value| {
                range.push((key.to_vec(), value.to_vec()));
                Ok(false)
            })
            .unwrap();
        assert_eq!(range, vec![(b"a".to_vec(), b"one".to_vec())]);
        db.release(stage);
        assert_eq!(snapshot.get(b"a"), Err(SnapshotError::Invalidated));
        assert!(!forward.valid());
        assert_eq!(
            forward.next(),
            Err("invalid snapshot: snapshot sequence changed")
        );
    }

    #[test]
    fn batched_snapshot_iteration_honors_forward_reverse_and_exclusive_upper_bounds() {
        let db = MemDb::new();
        for key in 0u8..=4 {
            db.set(&[key], &[key]).unwrap();
        }
        let stage = db.staging();
        db.set(b"staged", b"value").unwrap();
        let mut forward = db.batched_snapshot_iter(Some(&[1]), Some(&[4]), false);
        let mut forward_keys = Vec::new();
        while forward.valid() {
            forward_keys.push(forward.key().to_vec());
            forward.next().unwrap();
        }
        assert_eq!(forward_keys, vec![vec![1], vec![2], vec![3]]);

        let mut reverse = db.batched_snapshot_iter(Some(&[1]), Some(&[4]), true);
        let mut reverse_keys = Vec::new();
        while reverse.valid() {
            reverse_keys.push(reverse.key().to_vec());
            reverse.next().unwrap();
        }
        assert_eq!(reverse_keys, vec![vec![3], vec![2], vec![1]]);
        db.cleanup(stage);
    }

    #[test]
    fn rbt_memdb_adapter_covers_source_staging_iteration_and_stable_snapshot_contract() {
        let mut db = RbtMemDb::new();
        let base = db.staging();
        for number in 0..10_000u32 {
            let key = number.to_be_bytes();
            db.set(&key, &key).unwrap();
        }
        db.release(base);
        let snapshot = db.snapshot();
        let overwrite = db.staging();
        for number in 0..10_000u32 {
            let key = number.to_be_bytes();
            db.set(&key, &(number + 1).to_be_bytes()).unwrap();
        }
        db.cleanup(overwrite);
        let mut forward = db.iter(Some(&1u32.to_be_bytes()), Some(&4u32.to_be_bytes()));
        assert_eq!(forward.key(), 1u32.to_be_bytes());
        forward.next().unwrap();
        assert_eq!(forward.key(), 2u32.to_be_bytes());
        let mut reverse = db.iter_reverse(Some(&4u32.to_be_bytes()), Some(&1u32.to_be_bytes()));
        assert_eq!(reverse.key(), 3u32.to_be_bytes());
        reverse.next().unwrap();
        assert_eq!(reverse.key(), 2u32.to_be_bytes());
        assert_eq!(db.len(), 10_000);
        assert_eq!(
            snapshot.get(&9u32.to_be_bytes()).unwrap(),
            9u32.to_be_bytes()
        );
        db.delete(b"delete").unwrap();
        assert_eq!(db.get(b"delete").unwrap(), b"");
        db.update_flags(b"delete", &[FlagsOp::SetPresumeKeyNotExists]);
        assert!(db
            .get_flags(b"delete")
            .unwrap()
            .has_presume_key_not_exists());
        db.reset();
        assert_eq!(db.len(), 0);
    }

    #[test]
    fn art_and_rbt_memdb_adapters_match_the_same_randomized_staging_oracle() {
        randomized_staging_oracle(&mut MemDb::new());
        randomized_staging_oracle(&mut RbtMemDb::new());
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_internal_unionstore_memdb_norace_test_TestRandomDerive() {
        let mut db = MemDb::new();
        let mut oracle = BTreeMap::new();
        deeply_nested_staging_oracle(&mut db, &mut oracle, 0);
        assert_matches_oracle(&mut db, &oracle, 51_712);
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_internal_unionstore_memdb_norace_test_TestRandom() {
        const COUNT: usize = 50_000;
        let mut state = 0x477d_4f41_1a19_7ad3;
        let mut rbt = RbtMemDb::new();
        let mut art = MemDb::new();
        let mut oracle = BTreeMap::new();
        let mut keys = Vec::with_capacity(COUNT);
        for _ in 0..COUNT {
            let key_len = (next_random(&mut state) as usize % 19) + 1;
            let mut key = next_random(&mut state).to_be_bytes().to_vec();
            key.resize(key_len, (state >> 8) as u8);
            rbt.set(&key, &key).unwrap();
            art.set(&key, &key).unwrap();
            oracle.insert(key.clone(), key.clone());
            keys.push(key);
        }
        assert_matches_oracle(&mut rbt, &oracle, COUNT);
        assert_matches_oracle(&mut art, &oracle, COUNT);
        for key in keys.iter().rev() {
            if next_random(&mut state) % 100 < 35 {
                rbt.remove_from_buffer(key);
                oracle.remove(key);
            } else {
                let value_len = (next_random(&mut state) as usize % 19) + 1;
                let mut value = next_random(&mut state).to_be_bytes().to_vec();
                value.resize(value_len, (state >> 16) as u8);
                rbt.set(key, &value).unwrap();
                oracle.insert(key.clone(), value);
            }
        }
        assert_matches_oracle(&mut rbt, &oracle, COUNT * 2);
    }

    #[test]
    #[allow(non_snake_case)]
    fn source_go_internal_unionstore_memdb_norace_test_TestRandomAB() {
        const COUNT: usize = 50_000;
        let mut state = 0x477d_4f41_1a19_7ad3;
        let mut art = MemDb::new();
        let mut rbt = RbtMemDb::new();
        let mut shared_oracle = BTreeMap::new();
        for operation in 0..COUNT {
            let handle_art = art.staging();
            let handle_rbt = rbt.staging();
            let key_len = (next_random(&mut state) as usize % 19) + 1;
            let mut key = next_random(&mut state).to_be_bytes().to_vec();
            key.resize(key_len, (state >> 24) as u8);
            let value = key.clone();
            art.set(&key, &value).unwrap();
            rbt.set(&key, &value).unwrap();
            if operation % 2 == 0 {
                art.cleanup(handle_art);
                rbt.cleanup(handle_rbt);
            } else {
                art.release(handle_art);
                rbt.release(handle_rbt);
                shared_oracle.insert(key, value);
            }
            if operation % 5_000 == 0 {
                assert_matches_oracle(&mut art, &shared_oracle, operation);
                assert_matches_oracle(&mut rbt, &shared_oracle, operation);
            }
        }
        assert_matches_oracle(&mut art, &shared_oracle, COUNT);
        assert_matches_oracle(&mut rbt, &shared_oracle, COUNT);
    }

    #[test]
    fn memdb_facade_forwards_batch_snapshot_checkpoint_stage_and_metrics_contracts() {
        let db = MemDb::new();
        assert_eq!(db.entry_size_limit(), (u64::MAX, u64::MAX));
        assert!(db.stages().is_empty());
        assert!(!db.flush(false).unwrap());
        assert!(db.flush_wait().is_ok());
        assert_eq!(db.metrics().memdb_hit_count, 0);
        let memory_events = Arc::new(AtomicU64::new(0));
        db.set_memory_footprint_change_hook({
            let memory_events = memory_events.clone();
            Arc::new(move |_| {
                memory_events.fetch_add(1, Ordering::Relaxed);
            })
        });
        assert!(db.memory_hook_is_set());
        db.set(b"present", b"value").unwrap();
        db.delete(b"tombstone").unwrap();
        assert!(memory_events.load(Ordering::Relaxed) > 0);
        assert_eq!(
            db.batch_get(&[
                b"present".to_vec(),
                b"tombstone".to_vec(),
                b"missing".to_vec()
            ])
            .map_err(static_error),
            Ok(BTreeMap::from([
                (b"present".to_vec(), b"value".to_vec()),
                (b"tombstone".to_vec(), Vec::new()),
            ]))
        );
        assert_eq!(
            db.get_entry(b"present", &[GetOption::ReturnCommitTs])
                .unwrap(),
            ValueEntry::new(b"value".to_vec(), 0)
        );
        assert_eq!(
            db.batch_get_entries(&[b"present".to_vec()], &[GetOption::ReturnCommitTs])
                .map_err(static_error),
            Ok(BTreeMap::from([(
                b"present".to_vec(),
                ValueEntry::new(b"value".to_vec(), 0)
            )]))
        );
        let mut snapshot = db.snapshot_iter(None, None);
        assert_eq!(snapshot.key(), b"present");
        snapshot.next().unwrap();
        assert_eq!(snapshot.key(), b"tombstone");
        db.snapshot_getter().close();
        assert_eq!(db.get_memdb().len(), 2);
        let mut scanned = Vec::new();
        db.for_each_in_snapshot_range(None, None, false, |key, value| {
            scanned.push((key.to_vec(), value.to_vec()));
            Ok(false)
        })
        .unwrap();
        assert_eq!(
            scanned,
            vec![
                (b"present".to_vec(), b"value".to_vec()),
                (b"tombstone".to_vec(), Vec::new()),
            ]
        );
        // client-go's ART does not support RemoveFromBuffer.
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            db.remove_from_buffer(b"present");
        }))
        .is_err());
        assert_eq!(db.get(b"present").unwrap(), b"value");
        assert_eq!(db.len(), 2);

        let stage = db.staging();
        let checkpoint = db.checkpoint();
        assert_eq!(db.stages(), vec![checkpoint]);
        db.set_with_flags(b"staged", b"value", &[FlagsOp::SetPresumeKeyNotExists])
            .unwrap();
        let mut staged = Vec::new();
        db.inspect_stage(stage, |key, flags, value| {
            staged.push((key.to_vec(), flags, value.to_vec()));
        });
        assert_eq!(staged.len(), 1);
        assert_eq!(staged[0].0, b"staged");
        assert!(staged[0].1.has_presume_key_not_exists());
        db.revert_to_checkpoint(&checkpoint);
        assert_eq!(db.get(b"staged").map_err(static_error), Err(StaticError::NotExist));
        db.cleanup(stage);
        assert!(db.stages().is_empty());

        db.set(b"history", b"one").unwrap();
        let history = db.staging();
        db.set(b"history", b"two").unwrap();
        assert_eq!(
            db.select_value_history(b"history", |value| value == b"one")
                .unwrap(),
            Some(b"one".to_vec())
        );
        db.cleanup(history);

        db.update_flags(b"flags-only", &[FlagsOp::SetKeyLocked]);
        let mut reverse_with_flags = db.iter_reverse_with_flags(None);
        let mut saw_flags_only = false;
        while reverse_with_flags.valid() {
            if reverse_with_flags.key() == b"flags-only" {
                assert!(!reverse_with_flags.has_value());
                assert!(reverse_with_flags.flags().has_locked());
                saw_flags_only = true;
            }
            reverse_with_flags.next().unwrap();
        }
        assert!(saw_flags_only);
    }

    #[test]
    fn source_uncovered_art_update_flags_ignores_set_errors() {
        let db = MemDb::new();
        db.set_entry_size_limit(u64::MAX, 1);
        db.update_flags(b"ab", &[FlagsOp::SetKeyLocked]);
        assert!(db.get_flags(b"ab").unwrap().has_locked());

        let oversized = MemDb::new();
        oversized.update_flags(
            &vec![0; super::super::rbt::MAX_KEY_LEN + 1],
            &[FlagsOp::SetKeyLocked],
        );
        assert!(oversized.is_empty());
    }

    #[test]
    fn rbt_memdb_facade_forwards_batch_snapshot_checkpoint_stage_and_metrics_contracts() {
        let mut db = RbtMemDb::new();
        assert!(!db.is_staging());
        assert_eq!(db.entry_size_limit(), (u64::MAX, u64::MAX));
        assert!(!db.flush(false).unwrap());
        assert!(db.flush_wait().is_ok());
        assert_eq!(db.metrics().memdb_miss_count, 0);
        let memory_events = Arc::new(AtomicU64::new(0));
        db.set_memory_footprint_change_hook({
            let memory_events = memory_events.clone();
            Arc::new(move |_| {
                memory_events.fetch_add(1, Ordering::Relaxed);
            })
        });
        assert!(db.memory_hook_is_set());
        db.set(b"present", b"value").unwrap();
        db.delete_with_flags(b"tombstone", &[FlagsOp::SetPresumeKeyNotExists])
            .unwrap();
        assert!(memory_events.load(Ordering::Relaxed) > 0);
        assert_eq!(
            db.batch_get(&[
                b"present".to_vec(),
                b"tombstone".to_vec(),
                b"missing".to_vec()
            ]),
            BTreeMap::from([
                (b"present".to_vec(), b"value".to_vec()),
                (b"tombstone".to_vec(), Vec::new()),
            ])
        );
        assert_eq!(
            db.get_entry(b"present", &[GetOption::ReturnCommitTs])
                .unwrap(),
            ValueEntry::new(b"value".to_vec(), 0)
        );
        assert_eq!(
            db.batch_get_entries(&[b"present".to_vec()], &[GetOption::ReturnCommitTs]),
            BTreeMap::from([(b"present".to_vec(), ValueEntry::new(b"value".to_vec(), 0))])
        );
        let mut snapshot = db.snapshot_iter_reverse(None, None);
        assert_eq!(snapshot.key(), b"tombstone");
        snapshot.next().unwrap();
        assert_eq!(snapshot.key(), b"present");
        db.snapshot_getter().close();
        assert!(db.get_memdb().is_none());
        let mut scanned = Vec::new();
        db.for_each_in_snapshot_range(None, None, true, |key, value| {
            scanned.push((key.to_vec(), value.to_vec()));
            Ok(false)
        })
        .unwrap();
        assert_eq!(
            scanned,
            vec![
                (b"tombstone".to_vec(), Vec::new()),
                (b"present".to_vec(), b"value".to_vec()),
            ]
        );
        db.remove_from_buffer(b"present");
        assert_eq!(db.get(b"present"), Err(StaticError::NotExist));

        let stage = db.staging();
        assert!(db.is_staging());
        let checkpoint = db.checkpoint();
        db.set(b"staged", b"value").unwrap();
        let mut staged = Vec::new();
        db.inspect_stage(stage, |key, _, value| {
            staged.push((key.to_vec(), value.to_vec()));
        });
        assert_eq!(staged, vec![(b"staged".to_vec(), b"value".to_vec())]);
        db.revert_to_checkpoint(checkpoint);
        assert_eq!(db.get(b"staged"), Err(StaticError::NotExist));
        db.cleanup(stage);

        db.set(b"history", b"one").unwrap();
        let history = db.staging();
        db.set(b"history", b"two").unwrap();
        assert_eq!(
            db.select_value_history(b"history", |value| value == b"one")
                .unwrap(),
            Some(b"one".to_vec())
        );
        db.cleanup(history);

        let before_hits = db.cache_hit_count();
        let before_misses = db.cache_miss_count();
        let _ = db.get(b"history");
        let _ = db.get(b"history");
        assert!(db.cache_hit_count() > before_hits);
        assert!(db.cache_miss_count() >= before_misses);
        let mut with_flags = db.iter_with_flags(None, None);
        assert!(with_flags.valid());
        with_flags.next().unwrap();
        let reverse_with_flags = db.iter_reverse_with_flags(Some(b""));
        assert!(reverse_with_flags.valid());

        db.discard_values();
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| db.get(b"history")));
        assert!(panic.is_err());
    }

    #[test]
    fn union_store_get_set_delete_and_bounds_follow_source_tests() {
        let mut snapshot = MapSnapshot::default();
        for key in [b"1", b"2", b"3"] {
            snapshot.insert(key.as_slice(), key.as_slice());
        }
        let mut store = UnionStore::new(MemDb::new(), snapshot);
        assert_eq!(store.get(b"1").unwrap(), b"1");
        store.mem_buffer().set(b"1", b"one").unwrap();
        store.mem_buffer().set(b"4", b"4").unwrap();
        store.mem_buffer().delete(b"3").unwrap();
        assert_eq!(store.get(b"1").unwrap(), b"one");
        assert!(store.get(b"3").is_err());
        assert_eq!(
            collect(store.iter(Some(b"2"), None).unwrap()),
            vec![
                (b"2".to_vec(), b"2".to_vec()),
                (b"4".to_vec(), b"4".to_vec())
            ]
        );
        assert_eq!(
            collect(store.iter_reverse(Some(b"4"), Some(b"1")).unwrap()),
            vec![
                (b"2".to_vec(), b"2".to_vec()),
                (b"1".to_vec(), b"one".to_vec())
            ]
        );
    }

    #[test]
    fn union_store_forwards_flags_limits_and_mock_snapshot_batch_reads() {
        let mut snapshot = MapSnapshot::default();
        snapshot.insert(b"snapshot", b"value");
        assert_eq!(
            snapshot.batch_get(&[b"snapshot".to_vec(), b"missing".to_vec()]),
            BTreeMap::from([(b"snapshot".to_vec(), b"value".to_vec())])
        );
        assert_eq!(
            snapshot
                .get_entry(b"snapshot", &[GetOption::ReturnCommitTs])
                .unwrap(),
            ValueEntry::new(b"value".to_vec(), 1000 + u64::from(b's'))
        );
        assert_eq!(
            snapshot.batch_get_entries(
                &[b"snapshot".to_vec(), b"missing".to_vec()],
                &[GetOption::ReturnCommitTs]
            ),
            BTreeMap::from([(
                b"snapshot".to_vec(),
                ValueEntry::new(b"value".to_vec(), 1000 + u64::from(b's'))
            )])
        );
        let mut store = UnionStore::new(MemDb::new(), snapshot);
        assert_eq!(
            store
                .get_entry(b"snapshot", &[GetOption::ReturnCommitTs])
                .unwrap(),
            ValueEntry::new(b"value".to_vec(), 1000 + u64::from(b's'))
        );
        store
            .mem_buffer()
            .set_with_flags(b"local", b"value", &[FlagsOp::SetPresumeKeyNotExists])
            .unwrap();
        assert_eq!(
            store
                .get_entry(b"local", &[GetOption::ReturnCommitTs])
                .unwrap(),
            ValueEntry::new(b"value".to_vec(), 0)
        );
        assert!(store.has_presume_key_not_exists(b"local"));
        store.unmark_presume_key_not_exists(b"local");
        assert!(!store.has_presume_key_not_exists(b"local"));

        store.set_entry_size_limit(0, 0);
        store.mem_buffer().set(b"unlimited", b"value").unwrap();
        store.set_entry_size_limit(3, 3);
        assert!(store.mem_buffer().set(b"four", b"bytes").is_err());
    }

    #[test]
    fn union_iterator_prefers_dirty_values_and_skips_tombstones_in_both_directions() {
        let dirty = Box::new(VecIterator::new(
            vec![
                (b"a".to_vec(), b"local".to_vec()),
                (b"b".to_vec(), Vec::new()),
                (b"d".to_vec(), b"new".to_vec()),
            ]
            .into_iter(),
            false,
        ));
        let snapshot = Box::new(VecIterator::new(
            vec![
                (b"a".to_vec(), b"old".to_vec()),
                (b"b".to_vec(), b"old".to_vec()),
                (b"c".to_vec(), b"old".to_vec()),
            ]
            .into_iter(),
            false,
        ));
        let mut iterator = UnionIterator::new(dirty, snapshot, false).unwrap();
        let mut values = Vec::new();
        while iterator.valid() {
            values.push((iterator.key().to_vec(), iterator.value().to_vec()));
            iterator.next().unwrap();
        }
        assert_eq!(
            values,
            vec![
                (b"a".to_vec(), b"local".to_vec()),
                (b"c".to_vec(), b"old".to_vec()),
                (b"d".to_vec(), b"new".to_vec())
            ]
        );
    }

    /// Go `UnionIter.updateCur`: over a record this transaction deleted, the
    /// buffer moves before the snapshot, so its error is the one returned; an
    /// iterator that failed to move still reports whether it is valid.
    #[test]
    fn union_iterator_moves_the_buffer_first_over_a_deleted_record() {
        struct Failing(&'static str, bool);
        impl KvIterator for Failing {
            fn valid(&self) -> bool {
                self.1
            }
            fn key(&self) -> &[u8] {
                b"a"
            }
            fn value(&mut self) -> &[u8] {
                if self.0 == "dirty" { b"" } else { b"old" }
            }
            fn next(&mut self) -> Result<(), &'static str> {
                self.1 = false;
                Err(self.0)
            }
            fn close(&mut self) {}
        }
        let error = UnionIterator::new(
            Box::new(Failing("dirty", true)),
            Box::new(Failing("snapshot", true)),
            false,
        )
        .err();
        assert_eq!(error, Some("dirty"));

        let dirty = Box::new(VecIterator::new(std::iter::empty(), false));
        let mut iterator =
            UnionIterator::new(dirty, Box::new(Failing("snapshot", true)), false).unwrap();
        assert_eq!(iterator.next(), Err("snapshot"));
        assert!(!iterator.snapshot_valid);
    }

    #[test]
    fn pipelined_flush_preserves_read_precedence_generation_and_totals() {
        let remote = Arc::new(std::sync::Mutex::new(BTreeMap::<Vec<u8>, Vec<u8>>::new()));
        let remote_get = {
            let remote = remote.clone();
            Arc::new(move |keys: &[Vec<u8>]| {
                let remote = remote.lock().unwrap();
                Ok(keys
                    .iter()
                    .filter_map(|key| remote.get(key).map(|value| (key.clone(), value.clone())))
                    .collect())
            })
        };
        let generations = Arc::new(std::sync::Mutex::new(Vec::new()));
        let flush = {
            let remote = remote.clone();
            let generations = generations.clone();
            Arc::new(move |generation, db: Arc<MemDb>| {
                let mut iterator = db.iter(None, None);
                let mut remote = remote.lock().unwrap();
                while iterator.valid() {
                    let key = iterator.key().to_vec();
                    let value = iterator.value().to_vec();
                    if value.is_empty() {
                        remote.remove(&key);
                    } else {
                        remote.insert(key, value);
                    }
                    iterator.next().unwrap();
                }
                generations.lock().unwrap().push(generation);
                Ok(())
            })
        };
        let mut db = PipelinedMemDb::new(remote_get, flush);
        db.set_flush_thresholds(1, 1, 32);
        db.set(b"key", b"one").unwrap();
        assert!(db.flush(false).unwrap());
        assert_eq!(db.get_local(b"key").unwrap(), b"one");
        assert!(db.flush_wait().is_ok());
        assert!(!db.on_flushing());
        assert_eq!(db.get(b"key").unwrap(), b"one");
        assert_eq!(db.len(), 1);
        assert_eq!(db.size(), 6);

        db.set(b"key", b"two").unwrap();
        assert!(db.flush(true).unwrap());
        db.set(b"key", b"three").unwrap();
        assert_eq!(db.get_local(b"key").unwrap(), b"three");
        db.flush_wait().unwrap();
        assert_eq!(db.get(b"key").unwrap(), b"three");
        assert_eq!(*generations.lock().unwrap(), vec![1, 2]);
        assert_eq!(db.len(), 3);
        assert_eq!(db.size(), 20);
        assert!(db.dirty());
        assert!(db.metrics().total_duration >= Duration::ZERO);
    }

    #[test]
    fn pipelined_batch_cache_staging_and_flush_errors_follow_source_rules() {
        let remote = Arc::new(std::sync::Mutex::new(BTreeMap::from([(
            b"remote".to_vec(),
            b"value".to_vec(),
        )])));
        let remote_get = {
            let remote = remote.clone();
            Arc::new(move |keys: &[Vec<u8>]| {
                let remote = remote.lock().unwrap();
                Ok(keys
                    .iter()
                    .filter_map(|key| remote.get(key).map(|value| (key.clone(), value.clone())))
                    .collect())
            })
        };
        let flush: FlushFunction = Arc::new(|_, _| Ok(()));
        let mut db = PipelinedMemDb::new(remote_get, flush);
        let values = db
            .batch_get(&[b"remote".to_vec(), b"missing".to_vec()])
            .unwrap();
        assert_eq!(values.get(b"remote" as &[u8]), Some(&b"value".to_vec()));
        assert!(!values.contains_key(b"missing" as &[u8]));
        assert_eq!(db.get(b"remote").unwrap(), b"value");
        let stage = db.staging();
        db.set(b"staged", b"value").unwrap();
        assert!(db.flush(true).is_err());
        db.cleanup(stage);
        assert!(!db.flush(false).unwrap());
        db.update_flags(b"flag", &[FlagsOp::SetKeyLocked]);
        assert!(db.get_flags(b"flag").unwrap().has_locked());
        let empty_remote: RemoteBatchGetter = Arc::new(|_| Ok(BTreeMap::new()));
        let flush: FlushFunction = Arc::new(|_, _| Ok(()));
        let mut empty = PipelinedMemDb::new(empty_remote, flush);
        assert!(empty.flush(true).unwrap());
        empty.flush_wait().unwrap();
        assert_eq!(empty.len(), 0);
    }

    #[test]
    fn pipelined_unsupported_operations_preserve_source_error_and_panic_contracts() {
        let remote: RemoteBatchGetter = Arc::new(|_| Ok(BTreeMap::new()));
        let flush: FlushFunction = Arc::new(|_, _| Ok(()));
        let mut db = PipelinedMemDb::new(remote, flush);
        assert!(matches!(
            db.iter(None, None),
            Err("pipelined memdb does not support Iter")
        ));
        assert!(matches!(
            db.iter_reverse(None, None),
            Err("pipelined memdb does not support IterReverse")
        ));
        assert_eq!(
            db.for_each_in_snapshot_range(None, None, false, |_, _| Ok(false)),
            Err("pipelined memdb does not support ForEachInSnapshotRange")
        );
        let mut snapshot = db.snapshot_iter(None, None);
        assert!(snapshot.valid());
        assert_eq!(snapshot.key(), b"");
        assert_eq!(
            snapshot.next(),
            Err("SnapshotIter is not supported for PipelinedMemDB")
        );
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            db.checkpoint();
        }))
        .is_err());
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            db.revert_to_checkpoint(&MemdbCheckpoint::default());
        }))
        .is_err());
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            db.remove_from_buffer(b"key");
        }))
        .is_err());
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            db.snapshot_getter();
        }))
        .is_err());
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            db.get_snapshot();
        }))
        .is_err());
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            db.get_memdb();
        }))
        .is_err());
    }

    /// Go `PipelinedMemDB.FlushWait` waits on its channel alone: other work on
    /// the buffer, the flush's own included, goes on meanwhile.
    #[test]
    fn a_flush_wait_leaves_the_buffer_usable() {
        let db = Arc::new(MemDb::new());
        let (read, was_read) = std::sync::mpsc::sync_channel::<()>(1);
        let was_read = Mutex::new(was_read);
        db.configure_managed_pipelined_flush(move |generation, _, _| ManagedPipelinedFlushOutcome {
            metadata: ManagedPipelinedFlushMetadata { generation, ..Default::default() },
            result: was_read
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .map_err(|_| PipelinedError::message("nothing read the buffer during the wait")),
        });
        db.set(b"k", b"v").unwrap();
        assert!(db.flush(true).unwrap());
        let reader = std::thread::spawn({
            let db = Arc::clone(&db);
            move || {
                std::thread::sleep(Duration::from_millis(100));
                let value = db.get_entry(b"k", &[]).map(|entry| entry.value);
                read.send(()).unwrap();
                value
            }
        });
        db.flush_wait().unwrap();
        assert_eq!(reader.join().unwrap().unwrap(), b"v");
    }

    #[test]
    fn pipelined_flush_skip_wait_and_worker_error_match_source_scheduling() {
        let remote: RemoteBatchGetter = Arc::new(|_| Ok(BTreeMap::new()));
        let (started_sender, started_receiver) = std::sync::mpsc::sync_channel(1);
        let (release_sender, release_receiver) = std::sync::mpsc::sync_channel(1);
        let release_receiver = Arc::new(std::sync::Mutex::new(release_receiver));
        let flush: FlushFunction = Arc::new(move |_, _| {
            started_sender.send(()).unwrap();
            release_receiver.lock().unwrap().recv().unwrap();
            Ok(())
        });
        let mut db = PipelinedMemDb::new(remote, flush);
        // Go's ForceFlushMemSizeThreshold, above the ART's arena capacity.
        db.set_flush_thresholds(1, 1, 128 * 1024 * 1024);
        db.set(b"first", b"value").unwrap();
        assert!(db.flush(false).unwrap());
        started_receiver.recv().unwrap();
        assert!(db.on_flushing());
        db.set(b"second", b"value").unwrap();
        assert!(!db.flush(false).unwrap());
        assert_eq!(db.get_local(b"second").unwrap(), b"value");
        release_sender.send(()).unwrap();
        db.flush_wait().unwrap();
        assert!(!db.on_flushing());
        assert!(db.flush(false).unwrap());
        started_receiver.recv().unwrap();
        // The same worker gate proves a forced flush waits for the preceding
        // generation before installing the next one.
        db.set(b"third", b"value").unwrap();
        release_sender.send(()).unwrap();
        assert!(db.flush(true).unwrap());
        started_receiver.recv().unwrap();
        release_sender.send(()).unwrap();
        db.flush_wait().unwrap();

        let remote: RemoteBatchGetter = Arc::new(|_| Ok(BTreeMap::new()));
        let flush: FlushFunction = Arc::new(|_, _| Err(PipelinedError::message("flush failed")));
        let mut failing = PipelinedMemDb::new(remote, flush);
        failing.set_flush_thresholds(1, 1, 1);
        failing.set(b"key", b"value").unwrap();
        assert!(failing.flush(false).unwrap());
        assert_eq!(
            failing.flush_wait().unwrap_err().to_string(),
            "flush failed"
        );

        let remote: RemoteBatchGetter = Arc::new(|_| Ok(BTreeMap::new()));
        let flush: FlushFunction = Arc::new(|_, _| {
            Err(PipelinedError::KeyExists(KeyExistsError {
                already_exist: crate::proto::kvrpcpb::AlreadyExist {
                    key: b"key".to_vec(),
                },
                value: Vec::new(),
            }))
        });
        let mut duplicate = PipelinedMemDb::new(remote, flush);
        duplicate.set_flush_thresholds(1, 1, 1);
        duplicate.set(b"key", b"flushing-value").unwrap();
        assert!(duplicate.flush(false).unwrap());
        match duplicate.flush_wait().unwrap_err() {
            PipelinedError::KeyExists(error) => {
                assert_eq!(error.already_exist.key, b"key");
                assert_eq!(error.value, b"flushing-value");
            }
            error => panic!("expected key-exists error, got {error}"),
        }
    }

    #[test]
    fn pipelined_memdb_can_use_the_reusable_unistore_crate_as_its_remote_backend() {
        let store = Arc::new(MvccStore::new());
        let remote_get = {
            let store = store.clone();
            Arc::new(move |keys: &[Vec<u8>]| {
                Ok(keys
                    .iter()
                    .filter_map(|key| store.get(key, u64::MAX).map(|value| (key.clone(), value)))
                    .collect())
            })
        };
        let flush = {
            let store = store.clone();
            Arc::new(move |generation, db: Arc<MemDb>| {
                let mut iterator = db.iter(None, None);
                let mut mutations = Vec::new();
                while iterator.valid() {
                    let key = iterator.key().to_vec();
                    let value = iterator.value().to_vec();
                    mutations.push(if value.is_empty() {
                        Mutation::Delete { key }
                    } else {
                        Mutation::Put { key, value }
                    });
                    iterator.next().unwrap();
                }
                store
                    .commit(generation * 2 + 1, generation * 2 + 2, mutations)
                    .map_err(|error| PipelinedError::message(error.to_string()))
            })
        };
        let mut db = PipelinedMemDb::new(remote_get, flush);
        db.set_flush_thresholds(1, 1, 1);
        db.set(b"key", b"value").unwrap();
        assert!(db.flush(true).unwrap());
        db.flush_wait().unwrap();
        assert_eq!(db.get(b"key").unwrap(), b"value");

        db.delete(b"key").unwrap();
        assert!(db.flush(true).unwrap());
        db.flush_wait().unwrap();
        assert_eq!(db.get(b"key"), Err("key not found".to_owned()));
    }

    #[allow(non_snake_case)]
    mod source_tests {
        include!("unionstore_source_tests.rs");
    }
}
