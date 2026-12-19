// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::future::Future;
use std::ops::Bound;
use std::sync::Arc;

use crate::kv::{BatchGetter, FlagsOp, GetOption, Getter, KeyFlags};
use crate::proto::kvrpcpb;
use crate::request::{EncodeKeyspace, KeyMode, Keyspace};
use crate::BoundRange;
use crate::Key;
use crate::KvPair;
use crate::Result;
use crate::Value;
use crate::ValueEntry;
use async_trait::async_trait;

use super::transaction::{KvFilter, Mutation, MutationFlags, MutationOptions};
use super::unionstore::MemDb;

/// client-go `KVSnapshot.UpdateSnapshotCache`'s `cachedSizeLimit`.
pub(super) const SNAPSHOT_CACHE_SIZE_LIMIT: i64 = 10 << 30;

pub(super) fn snapshot_cache_entry_size(key: &Key, value: &Option<ValueEntry>) -> i64 {
    key.len() as i64
        + value
            .as_ref()
            .map_or(std::mem::size_of::<ValueEntry>() as i64, |value| {
                value.size() as i64
            })
}

fn key_in_range(key: &Key, range: &BoundRange) -> bool {
    let after_start = match &range.from {
        Bound::Included(start) => key >= start,
        Bound::Excluded(start) => key > start,
        Bound::Unbounded => true,
    };
    let before_end = match &range.to {
        Bound::Included(end) => key <= end,
        Bound::Excluded(end) => key < end,
        Bound::Unbounded => true,
    };
    after_start && before_end
}

fn lock_operation(flags: KeyFlags) -> kvrpcpb::Op {
    if flags.has_locked_in_share_mode() {
        kvrpcpb::Op::SharedLock
    } else {
        kvrpcpb::Op::Lock
    }
}

pub(crate) fn proto_mutations_from_memdb(
    memdb: &MemDb,
    keyspace: Keyspace,
    is_pessimistic: bool,
) -> Vec<kvrpcpb::Mutation> {
    proto_mutations_from_memdb_with_filter(memdb, keyspace, is_pessimistic, None)
        .expect("building mutations without a filter cannot fail")
}

pub(crate) const COMMIT_MUTATION_FLAG_LOCKED: u8 = 1 << 0;
pub(crate) const COMMIT_MUTATION_FLAG_CONSTRAINT_CHECK: u8 = 1 << 1;
pub(crate) const COMMIT_MUTATION_FLAG_PRESUME_KEY_NOT_EXISTS: u8 = 1 << 2;
pub(crate) const COMMIT_MUTATION_FLAG_LOCKED_VALUE_EXISTS: u8 = 1 << 3;

pub(crate) struct CommitMutations {
    pub(crate) mutations: Vec<kvrpcpb::Mutation>,
    pub(crate) flags: Vec<u8>,
    pub(crate) has_any_constraint_check: bool,
    pub(crate) extra_presume_key_not_exists_keys: BTreeSet<Vec<u8>>,
}

fn commit_flag_bits(flags: KeyFlags) -> u8 {
    let mut bits = 0_u8;
    if flags.has_locked() {
        bits |= COMMIT_MUTATION_FLAG_LOCKED;
    }
    if flags.has_need_constraint_check_in_prewrite() {
        bits |= COMMIT_MUTATION_FLAG_CONSTRAINT_CHECK;
    }
    if flags.has_presume_key_not_exists() {
        bits |= COMMIT_MUTATION_FLAG_PRESUME_KEY_NOT_EXISTS;
    }
    if flags.has_locked_value_exists() {
        bits |= COMMIT_MUTATION_FLAG_LOCKED_VALUE_EXISTS;
    }
    bits
}

fn encode_physical_key_bytes(logical_key: &[u8], keyspace: Keyspace) -> Vec<u8> {
    match keyspace {
        Keyspace::Enable { .. } => Key::from(logical_key.to_vec())
            .encode_keyspace(keyspace, KeyMode::Txn)
            .into(),
        _ => logical_key.to_vec(),
    }
}

fn commit_mutations_from_memdb_with_filter(
    memdb: &MemDb,
    keyspace: Keyspace,
    is_pessimistic: bool,
    filter: Option<&dyn KvFilter>,
) -> std::result::Result<CommitMutations, (Vec<kvrpcpb::Mutation>, crate::Error)> {
    let capacity = memdb.len();
    let mut mutations = Vec::with_capacity(capacity);
    let mut mutation_flags = Vec::with_capacity(capacity);
    let mut has_any_constraint_check = false;
    let mut extra_presume_key_not_exists_keys = BTreeSet::new();
    let mut iterator = memdb.iter_with_flags(None, None);
    while iterator.valid() {
        let flags = iterator.flags();
        if flags.has_need_constraint_check_in_prewrite() {
            has_any_constraint_check = true;
        }
        let (operation, value) = if !iterator.has_value() {
            (flags.has_locked().then(|| lock_operation(flags)), Vec::new())
        } else {
            let filter_key = filter.map(|_| iterator.key().to_vec());
            let raw_value = iterator.value();
            let unnecessary = if let Some(filter) = filter {
                match filter.is_unnecessary_key_value(
                    filter_key.as_deref().expect("filter key captured"),
                    raw_value,
                    flags.into(),
                ) {
                    Ok(unnecessary) => unnecessary,
                    Err(error) => return Err((mutations, error)),
                }
            } else {
                false
            };
            if !raw_value.is_empty() {
                // client-go's MemDB-backed mutation retains the original value
                // even when a filtered, already-locked write lowers to Op_Lock.
                let op = if unnecessary {
                    flags.has_locked().then(|| lock_operation(flags))
                } else {
                    Some(if flags.has_presume_key_not_exists() {
                        kvrpcpb::Op::Insert
                    } else {
                        kvrpcpb::Op::Put
                    })
                };
                let value = if op.is_some() {
                    raw_value.to_vec()
                } else {
                    Vec::new()
                };
                (op, value)
            } else if unnecessary {
                (None, Vec::new())
            } else if !is_pessimistic && flags.has_presume_key_not_exists() {
                (Some(kvrpcpb::Op::CheckNotExists), Vec::new())
            } else if flags.has_newly_inserted() {
                (flags.has_locked().then(|| lock_operation(flags)), Vec::new())
            } else {
                (Some(kvrpcpb::Op::Del), Vec::new())
            }
        };
        if let Some(operation) = operation {
            mutations.push(kvrpcpb::Mutation {
                op: operation as i32,
                key: encode_physical_key_bytes(iterator.key(), keyspace),
                value,
                assertion: MutationFlags::from(flags).assertion().to_proto() as i32,
            });
            mutation_flags.push(commit_flag_bits(flags));
        } else if flags.has_presume_key_not_exists() {
            extra_presume_key_not_exists_keys
                .insert(encode_physical_key_bytes(iterator.key(), keyspace));
        }
        iterator
            .next()
            .expect("owned MemDB iterator advances deterministically");
    }
    Ok(CommitMutations {
        mutations,
        flags: mutation_flags,
        has_any_constraint_check,
        extra_presume_key_not_exists_keys,
    })
}

fn proto_mutations_from_memdb_with_filter(
    memdb: &MemDb,
    keyspace: Keyspace,
    is_pessimistic: bool,
    filter: Option<&dyn KvFilter>,
) -> std::result::Result<Vec<kvrpcpb::Mutation>, (Vec<kvrpcpb::Mutation>, crate::Error)> {
    commit_mutations_from_memdb_with_filter(memdb, keyspace, is_pessimistic, filter)
        .map(|built| built.mutations)
}

/// Returns the first and last logical keys in a flushed MemDB generation.
///
/// Client-go derives the range from its immutable MemDB generation before it
/// builds the flush mutations. Rust's MemDB key domain is logical, so retaining
/// those logical bounds lets the later region lookup encode them exactly once.
pub(crate) fn memdb_key_bounds(memdb: &MemDb) -> Option<(Vec<u8>, Vec<u8>)> {
    let mut iterator = memdb.iter_with_flags(None, None);
    if !iterator.valid() {
        return None;
    }
    let first = iterator.key().to_vec();
    let mut last = first.clone();
    while iterator.valid() {
        last = iterator.key().to_vec();
        iterator
            .next()
            .expect("a stable flushed MemDB iterator remains valid");
    }
    Some((first, last))
}

/// A mutable-buffer getter that can report whether it has any entries.
///
/// This is the Rust counterpart of client-go's `BatchBufferGetter` boundary.
pub trait BatchBufferGetter: Getter + BatchGetter {
    fn len(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Merge a mutable buffer with a snapshot batch getter.
///
/// Buffered values win, buffered tombstones suppress snapshot reads, and the
/// supplied get options are forwarded unchanged to both tiers.
#[derive(Clone)]
pub struct BufferBatchGetter {
    buffer: Arc<dyn BatchBufferGetter>,
    snapshot: Arc<dyn BatchGetter>,
}

impl BufferBatchGetter {
    pub fn new(buffer: Arc<dyn BatchBufferGetter>, snapshot: Arc<dyn BatchGetter>) -> Self {
        Self { buffer, snapshot }
    }
}

/// A snapshot-cache buffer accepted by [`BufferSnapshotBatchGetter`].
pub trait BatchSnapshotBufferGetter: Getter + BatchGetter {}

impl<T: Getter + BatchGetter> BatchSnapshotBufferGetter for T {}

/// Merge a snapshot-side cache with its backing snapshot getter.
#[derive(Clone)]
pub struct BufferSnapshotBatchGetter {
    buffer: Arc<dyn BatchSnapshotBufferGetter>,
    snapshot: Arc<dyn BatchGetter>,
}

impl BufferSnapshotBatchGetter {
    pub fn new(buffer: Arc<dyn BatchSnapshotBufferGetter>, snapshot: Arc<dyn BatchGetter>) -> Self {
        Self { buffer, snapshot }
    }
}

async fn merge_buffer_batch_get(
    buffer: &dyn BatchGetter,
    snapshot: &dyn BatchGetter,
    keys: &[Vec<u8>],
    options: &[GetOption],
) -> Result<HashMap<Vec<u8>, ValueEntry>> {
    let mut buffer_values = buffer.batch_get(keys, options).await?;
    if buffer_values.is_empty() {
        return snapshot.batch_get(keys, options).await;
    }
    let mut snapshot_keys = Vec::with_capacity(keys.len().saturating_sub(buffer_values.len()));
    for key in keys {
        match buffer_values.get(key) {
            None => snapshot_keys.push(key.clone()),
            Some(value) if value.is_value_empty() => {
                buffer_values.remove(key);
            }
            Some(_) => {}
        }
    }
    buffer_values.extend(snapshot.batch_get(&snapshot_keys, options).await?);
    Ok(buffer_values)
}

#[async_trait]
impl BatchGetter for BufferBatchGetter {
    async fn batch_get(
        &self,
        keys: &[Vec<u8>],
        options: &[GetOption],
    ) -> Result<HashMap<Vec<u8>, ValueEntry>> {
        merge_buffer_batch_get(self.buffer.as_ref(), self.snapshot.as_ref(), keys, options).await
    }
}

#[async_trait]
impl BatchGetter for BufferSnapshotBatchGetter {
    async fn batch_get(
        &self,
        keys: &[Vec<u8>],
        options: &[GetOption],
    ) -> Result<HashMap<Vec<u8>, ValueEntry>> {
        merge_buffer_batch_get(self.buffer.as_ref(), self.snapshot.as_ref(), keys, options).await
    }
}

/// A caching layer which buffers reads and writes in a transaction.
pub struct Buffer {
    /// The transaction's single authoritative mutation store. Keys are kept
    /// logical here, like client-go's MemBuffer; physical keyspace prefixes
    /// are added only when constructing TiKV requests.
    memdb: Arc<MemDb>,
    keyspace: Keyspace,
    primary_key: Option<Key>,
    is_pessimistic: bool,
}

impl Buffer {
    pub fn new(is_pessimistic: bool) -> Buffer {
        Self::new_with_keyspace(is_pessimistic, Keyspace::Disable)
    }

    pub(crate) fn new_with_keyspace(is_pessimistic: bool, keyspace: Keyspace) -> Buffer {
        Buffer {
            memdb: Arc::new(MemDb::new()),
            keyspace,
            primary_key: None,
            is_pessimistic,
        }
    }

    pub(crate) fn set_pessimistic(&mut self, pessimistic: bool) {
        self.is_pessimistic = pessimistic;
    }

    /// Get the primary key of the buffer.
    pub fn get_primary_key(&self) -> Option<Key> {
        self.primary_key.clone().or_else(|| {
            self.memdb
                .managed_pipelined_metadata()
                .primary_key
                .map(Key::from)
        })
    }

    pub(crate) fn len(&self) -> usize {
        self.memdb.len()
    }

    pub(crate) fn memory_footprint(&self) -> u64 {
        self.memdb.memory_footprint()
    }

    /// Returns the exact MemDB committed by this transaction. Its public key
    /// surface is logical for both API V1 and V2, matching client-go.
    pub(crate) fn mem_buffer(&self) -> &Arc<MemDb> {
        &self.memdb
    }


    pub(crate) fn mem_buffer_readonly(&self) -> &MemDb {
        &self.memdb
    }

    pub(crate) fn memdb_memory_hook_is_set(&self) -> bool {
        self.memdb.memory_hook_is_set()
    }








    /// Set the primary key if it is not set
    pub fn primary_key_or(&mut self, key: &Key) {
        self.primary_key.get_or_insert_with(|| key.clone());
    }

    pub(crate) fn reset_primary_key(&mut self) {
        self.primary_key = None;
    }

    /// The MemDB's key for the physical `key`: its bytes after the keyspace
    /// prefix, borrowed (client-go's MemDB is keyed by the same bytes it is
    /// handed; copying the key twice per lookup was an allocation and a free
    /// per flag read or buffered write).
    fn logical_key<'k>(&self, key: &'k Key) -> &'k [u8] {
        let bytes: &[u8] = key.into();
        match self.keyspace {
            Keyspace::Enable { .. } => {
                assert!(bytes.len() >= crate::request::KEYSPACE_PREFIX_LEN);
                &bytes[crate::request::KEYSPACE_PREFIX_LEN..]
            }
            _ => bytes,
        }
    }

    fn physical_key(&self, key: &[u8]) -> Key {
        Key::from(key.to_vec()).encode_keyspace(self.keyspace, KeyMode::Txn)
    }

    /// client-go `KVUnionStore`'s buffer half for the physical `key`: `None`
    /// when the MemDB does not determine it (the snapshot answers), else its
    /// value (`Some(None)` for a deletion).
    pub(crate) fn local_value(&self, key: &Key) -> Option<Option<Value>> {
        match self.memdb_value(key) {
            MutationValue::Determined(value) => Some(value),
            MutationValue::Undetermined => None,
        }
    }

    fn memdb_value(&self, key: &Key) -> MutationValue {
        match self.memdb.get_readonly(&self.logical_key(key)) {
            Ok(value) if value.is_empty() => MutationValue::Determined(None),
            Ok(value) => MutationValue::Determined(Some(value)),
            Err(_) => MutationValue::Undetermined,
        }
    }

    /// Return the source PipelinedMemDB read precedence as a tri-state:
    /// `None` means the remote buffer tier is still required, while
    /// `Some(None)` is a buffered delete or cached remote miss.
    /// client-go `PipelinedMemDB.get` before its remote read: `Some(value)`
    /// when the mutable or flushing buffer, or the batch-get cache, holds
    /// the key; `Some(None)` is a key the cache found absent from the
    /// buffer (client-go's `ErrNotExist`, which the union store answers
    /// from the snapshot); `None` is a key to read from the remote buffer.
    pub(crate) fn pipelined_value(&self, key: &Key) -> Option<Option<Value>> {
        match self.memdb_value(key) {
            MutationValue::Determined(value) => Some(value),
            MutationValue::Undetermined => self
                .memdb
                .managed_batch_get_cached_value(&self.logical_key(key)),
        }
    }

    /// Whether the mutable or flushing buffer determines `key` (a value or
    /// the transaction's deletion), as client-go `PipelinedMemDB.GetLocal`.
    pub(crate) fn pipelined_local_value(&self, key: &Key) -> Option<Option<Value>> {
        match self.memdb_value(key) {
            MutationValue::Determined(value) => Some(value),
            MutationValue::Undetermined => None,
        }
    }

    /// Source `PipelinedMemDB.BatchGet` bypasses the point-read cache and
    /// refreshes every key that is absent from the mutable/flushing buffers.
    pub(crate) fn pipelined_batch_value(&self, key: &Key) -> Option<Option<Value>> {
        match self.memdb_value(key) {
            MutationValue::Determined(value) => Some(value),
            MutationValue::Undetermined => None,
        }
    }

    pub(crate) fn cache_pipelined_batch_get(
        &self,
        keys: impl IntoIterator<Item = Key>,
        values: &BTreeMap<Key, Value>,
    ) {
        let keys = keys
            .into_iter()
            .map(|key| self.logical_key(&key).to_vec())
            .collect::<Vec<_>>();
        let values = values
            .iter()
            .map(|(key, value)| (self.logical_key(key).to_vec(), value.clone()))
            .collect::<BTreeMap<_, _>>();
        self.memdb.cache_managed_batch_get(keys, &values);
    }

    fn memdb_flags(&self, key: &Key) -> KeyFlags {
        self.memdb
            .get_flags_readonly(&self.logical_key(key))
            .unwrap_or_default()
    }

    pub(crate) fn presumes_key_not_exists(&self, key: &Key) -> bool {
        self.memdb_flags(key).has_presume_key_not_exists()
    }

    pub(crate) fn unmark_presume_key_not_exists(&mut self, key: &Key) {
        self.memdb
            .update_flags(&self.logical_key(key), &[FlagsOp::DelPresumeKeyNotExists]);
    }

    fn memdb_has_flag(&self, predicate: impl Fn(KeyFlags) -> bool) -> bool {
        let mut iterator = self.memdb.iter_with_flags(None, None);
        while iterator.valid() {
            if predicate(iterator.flags()) {
                return true;
            }
            iterator
                .next()
                .expect("owned MemDB iterator advances deterministically");
        }
        false
    }

    /// Get a value from the buffer.
    /// If the returned value is None, it means the key doesn't exist in buffer yet.
    pub fn get(&self, key: &Key) -> Option<Value> {
        match self.memdb_value(key) {
            MutationValue::Determined(value) => value,
            MutationValue::Undetermined => None,
        }
    }








    /// Run `f` to fetch entries in `range` from TiKV. Combine them with mutations in local buffer. Returns the results.
    pub async fn scan_and_fetch<F, Fut>(
        &self,
        range: BoundRange,
        limit: u32,
        reverse: bool,
        f: F,
    ) -> Result<impl Iterator<Item = KvPair>>
    where
        F: FnOnce(BoundRange, u32) -> Fut,
        Fut: Future<Output = Result<Vec<KvPair>>>,
    {
        scan_memdb_and_fetch(Some(&self.memdb), self.keyspace, range, limit, reverse, f).await
    }

    /// Lock the given key if necessary.
    pub fn lock(&mut self, key: Key) {
        self.lock_with_returned_value(key, false, None)
            .expect("exclusive lock cannot violate lock-mode invariants");
    }

    pub(crate) fn lock_with_returned_value(
        &mut self,
        key: Key,
        shared: bool,
        returned: Option<&crate::ReturnedValue>,
    ) -> std::result::Result<(), &'static str> {
        self.lock_with_returned_value_inner(key, shared, returned, false)
    }

    pub(crate) fn lock_with_returned_value_for_upgrade(
        &mut self,
        key: Key,
        returned: Option<&crate::ReturnedValue>,
    ) -> std::result::Result<(), &'static str> {
        self.lock_with_returned_value_inner(key, false, returned, true)
    }

    fn lock_with_returned_value_inner(
        &mut self,
        key: Key,
        shared: bool,
        returned: Option<&crate::ReturnedValue>,
        allow_shared_upgrade: bool,
    ) -> std::result::Result<(), &'static str> {
        let returned_exists = returned.map(|value| value.exists);
        // LockContext returns values at for_update_ts to TiDB's lock cache.
        // They cannot populate the snapshot cache, which reads at start_ts.
        if shared {
            if self.primary_key.is_none() {
                return Err("pessimistic lock in share mode requires primary key to be selected");
            }
        } else if self.is_pessimistic {
            self.primary_key.get_or_insert_with(|| key.clone());
        }
        let current_flags = self.memdb_flags(&key);
        if current_flags.has_locked_in_share_mode() && !shared && !allow_shared_upgrade {
            return Err("upgrading a shared lock to an exclusive lock is not supported");
        }
        let effective_shared =
            shared && (!current_flags.has_locked() || current_flags.has_locked_in_share_mode());
        let logical_key = self.logical_key(&key);
        let value_exists = returned_exists.unwrap_or(true);
        let value_flag = if value_exists {
            FlagsOp::SetKeyLockedValueExists
        } else {
            FlagsOp::SetKeyLockedValueNotExists
        };
        let mode_flag = if effective_shared {
            FlagsOp::SetKeyLockedInShareMode
        } else {
            FlagsOp::SetKeyLockedInExclusiveMode
        };
        self.memdb.update_flags(
            &logical_key,
            &[
                FlagsOp::SetKeyLocked,
                FlagsOp::DelNeedCheckExists,
                value_flag,
                mode_flag,
            ],
        );
        Ok(())
    }

    /// Mark a pessimistically acquired shared lock. Shared locks never select
    /// the primary key; an exclusive primary must already exist.
    #[cfg(test)]
    pub(crate) fn lock_shared(&mut self, key: Key) -> std::result::Result<(), &'static str> {
        self.lock_with_returned_value(key, true, None)
    }

    pub(crate) fn has_shared_locks(&self) -> bool {
        self.memdb_has_flag(KeyFlags::has_locked_in_share_mode)
    }

    pub(crate) fn is_shared_locked(&self, key: &Key) -> bool {
        self.memdb_flags(key).has_locked_in_share_mode()
    }

    pub(crate) fn is_locked(&self, key: &Key) -> bool {
        self.memdb_flags(key).has_locked()
    }

    pub(crate) fn needs_check_exists(&self, key: &Key) -> bool {
        self.memdb_flags(key).has_need_check_exists()
    }

    pub(crate) fn locked_value_exists(&self, key: &Key) -> bool {
        self.memdb_flags(key).has_locked_value_exists()
    }

    pub(crate) fn pessimistic_lock_keys(&self) -> BTreeSet<Vec<u8>> {
        let mut keys = BTreeSet::new();
        let mut iterator = self.memdb.iter_with_flags(None, None);
        while iterator.valid() {
            if iterator.flags().has_locked() {
                keys.insert(<Key as Into<Vec<u8>>>::into(
                    self.physical_key(iterator.key()),
                ));
            }
            iterator
                .next()
                .expect("owned MemDB iterator advances deterministically");
        }
        keys
    }

    pub(crate) fn presume_key_not_exists_keys(&self) -> BTreeSet<Vec<u8>> {
        let mut keys = BTreeSet::new();
        let mut iterator = self.memdb.iter_with_flags(None, None);
        while iterator.valid() {
            if iterator.flags().has_presume_key_not_exists() {
                keys.insert(<Key as Into<Vec<u8>>>::into(
                    self.physical_key(iterator.key()),
                ));
            }
            iterator
                .next()
                .expect("owned MemDB iterator advances deterministically");
        }
        keys
    }

    /// Unlock the given key if locked.
    pub fn unlock(&mut self, key: &Key) {
        // A key the MemDB holds no lock for is left untouched: an ART flags
        // write would add a leaf (and count it in `Len`) that Go never writes
        // (its aggressive locking sets no flag before `DoneAggressiveLocking`).
        if !self.memdb_flags(key).has_locked() {
            return;
        }
        let logical_key = self.logical_key(key);
        let preserve_constraint = self
            .memdb
            .get_flags_readonly(&logical_key)
            .is_ok_and(KeyFlags::has_need_constraint_check_in_prewrite);
        let mut operations = vec![
            FlagsOp::DelKeyLocked,
            FlagsOp::SetKeyLockedInExclusiveMode,
            FlagsOp::SetKeyLockedValueNotExists,
        ];
        if preserve_constraint {
            operations.push(FlagsOp::SetNeedConstraintCheckInPrewrite);
        }
        // The key stays in the ART, which cannot remove one; a flags-only key
        // left without a lock is skipped when mutations are built (Go
        // `initKeysAndMutations`).
        self.memdb.update_flags(&logical_key, &operations);
    }

    /// Put a value into the buffer (does not write through).
    pub fn put(&mut self, key: Key, value: Value) -> Result<()> {
        let logical_key = self.logical_key(&key);
        self.memdb
            .set(&logical_key, &value)
            .map_err(|error| crate::Error::StringError(error.to_string()))
    }

    /// Mark a value as Insert mutation into the buffer (does not write through).
    pub fn insert(&mut self, key: Key, value: Value) -> Result<()> {
        let logical_key = self.logical_key(&key);
        let was_plain_tombstone = self
            .memdb
            .get_readonly(&logical_key)
            .is_ok_and(|value| value.is_empty())
            && self
                .memdb
                .get_flags_readonly(&logical_key)
                .is_ok_and(|flags| !flags.has_presume_key_not_exists());
        let result = if was_plain_tombstone {
            self.memdb.set(&logical_key, &value)
        } else {
            self.memdb
                .set_with_flags(&logical_key, &value, &[FlagsOp::SetPresumeKeyNotExists])
        };
        result.map_err(|error| crate::Error::StringError(error.to_string()))
    }

    /// Mark a value as deleted.
    pub fn delete(&mut self, key: Key) -> Result<()> {
        let logical_key = self.logical_key(&key);
        self.memdb
            .delete(&logical_key)
            .map_err(|error| crate::Error::StringError(error.to_string()))
    }

    pub(crate) fn mutate(&mut self, m: Mutation) -> Result<()> {
        match m {
            Mutation::Put(key, value) => self.put(key, value),
            Mutation::Delete(key) => self.delete(key),
        }
    }

    /// Converts the buffered mutations to the proto buffer version
    pub fn to_proto_mutations(&self) -> Vec<kvrpcpb::Mutation> {
        proto_mutations_from_memdb(&self.memdb, self.keyspace, self.is_pessimistic)
    }

    /// Builds mutations while invoking `KvFilter` in the authoritative MemDB's
    /// iteration order. On callback failure, the returned prefix is the same
    /// key set client-go passes to its asynchronous pessimistic rollback.
    /// Builds mutations while invoking `KvFilter` in the authoritative MemDB's
    /// iteration order. On callback failure, the returned prefix is the same
    /// key set client-go passes to its asynchronous pessimistic rollback.
    #[cfg(test)]
    pub(crate) fn to_proto_mutations_with_filter(
        &self,
        filter: &dyn KvFilter,
    ) -> std::result::Result<Vec<kvrpcpb::Mutation>, (Vec<kvrpcpb::Mutation>, crate::Error)> {
        proto_mutations_from_memdb_with_filter(
            &self.memdb,
            self.keyspace,
            self.is_pessimistic,
            Some(filter),
        )
    }

    pub(crate) fn to_commit_mutations(&self) -> CommitMutations {
        commit_mutations_from_memdb_with_filter(
            &self.memdb,
            self.keyspace,
            self.is_pessimistic,
            None,
        )
        .expect("unfiltered MemDB mutation conversion cannot fail")
    }

    /// Builds mutations and parallel commit flags in a single MemDB pass while
    /// invoking `KvFilter` in MemDB iteration order. On callback failure, the
    /// returned prefix matches client-go's `initKeysAndMutations`.
    pub(crate) fn to_commit_mutations_with_filter(
        &self,
        filter: &dyn KvFilter,
    ) -> std::result::Result<CommitMutations, (Vec<kvrpcpb::Mutation>, crate::Error)> {
        commit_mutations_from_memdb_with_filter(
            &self.memdb,
            self.keyspace,
            self.is_pessimistic,
            Some(filter),
        )
    }

    pub(crate) fn set_mutation_options(
        &mut self,
        key: &Key,
        options: MutationOptions,
    ) -> Result<()> {
        let logical_key = self.logical_key(key);
        if self.memdb.get_flags_readonly(&logical_key).is_err() {
            return Err(crate::Error::StringError(
                "mutation options require an existing buffered mutation".to_owned(),
            ));
        }
        let assertion = match options.mutation_assertion() {
            super::MutationAssertion::None => FlagsOp::SetAssertNone,
            super::MutationAssertion::Exist => FlagsOp::SetAssertExist,
            super::MutationAssertion::NotExist => FlagsOp::SetAssertNotExist,
            super::MutationAssertion::Unknown => FlagsOp::SetAssertUnknown,
        };
        let constraint = if options.needs_constraint_check_in_prewrite() {
            FlagsOp::SetNeedConstraintCheckInPrewrite
        } else {
            FlagsOp::DelNeedConstraintCheckInPrewrite
        };
        self.memdb
            .update_flags(&logical_key, &[assertion, constraint]);
        Ok(())
    }

    pub(crate) fn mutation_flags(&self, key: &Key) -> MutationFlags {
        self.memdb_flags(key).into()
    }

    pub(crate) fn constraint_check_keys(&self) -> BTreeSet<Vec<u8>> {
        let mut keys = BTreeSet::new();
        let mut iterator = self.memdb.iter_with_flags(None, None);
        while iterator.valid() {
            if iterator.flags().has_need_constraint_check_in_prewrite() {
                keys.insert(self.physical_key(iterator.key()).into());
            }
            iterator
                .next()
                .expect("owned MemDB iterator advances deterministically");
        }
        keys
    }

    pub(crate) fn assertion_failure(
        &self,
        key: &Key,
        start_timestamp: u64,
    ) -> Option<kvrpcpb::AssertionFailed> {
        let flags = self.memdb_flags(key);
        if !flags.has_locked() {
            return None;
        }
        let exists = flags.has_locked_value_exists();
        let assertion = MutationFlags::from(flags).assertion();
        let failed = match assertion {
            super::MutationAssertion::Exist => !exists,
            super::MutationAssertion::NotExist => exists,
            super::MutationAssertion::None | super::MutationAssertion::Unknown => false,
        };
        failed.then(|| kvrpcpb::AssertionFailed {
            start_ts: start_timestamp,
            key: <&[u8]>::from(key).to_vec(),
            assertion: assertion.to_proto() as i32,
            ..Default::default()
        })
    }

    pub fn get_write_size(&self) -> usize {
        self.memdb.size()
    }









}

// The state of a value as known by the buffer.
#[derive(Eq, PartialEq, Debug)]
enum MutationValue {
    // The buffer can determine the value.
    Determined(Option<Value>),
    // The buffer cannot determine the value.
    Undetermined,
}


/// client-go `KVUnionStore.Iter` drained to `limit` over the physical `range`:
/// the MemDB's view (its tombstones hide the fetched pairs) over what `f`
/// fetches, asked for as many more pairs as the MemDB deleted. A reader with
/// no MemDB (`None`) sees what `f` fetches alone.
pub(crate) async fn scan_memdb_and_fetch<F, Fut>(
    memdb: Option<&MemDb>,
    keyspace: Keyspace,
    range: BoundRange,
    limit: u32,
    reverse: bool,
    f: F,
) -> Result<std::vec::IntoIter<KvPair>>
where
    F: FnOnce(BoundRange, u32) -> Fut,
    Fut: Future<Output = Result<Vec<KvPair>>>,
{
    if memdb.is_some_and(MemDb::is_managed_pipelined) {
        return Err(crate::Error::StringError(
            "pipelined memdb does not support Iter".to_owned(),
        ));
    }
    // Collect the authoritative MemDB view before awaiting the remote
    // fetch. The owned ART iterator includes tombstones and direct writes
    // made through Transaction::get_mem_buffer().
    let mut local_mutations = Vec::new();
    if let Some(memdb) = memdb {
        let mut iterator = memdb.iter_with_flags(None, None);
        while iterator.valid() {
            if iterator.has_value() {
                let key = Key::from(iterator.key().to_vec()).encode_keyspace(keyspace, KeyMode::Txn);
                if key_in_range(&key, &range) {
                    local_mutations.push((key, iterator.value().to_vec()));
                }
            }
            iterator
                .next()
                .expect("owned MemDB iterator advances deterministically");
        }
    }

    // fetch from TiKV
    // fetch more entries because some of them may be deleted.
    let deleted_count = u32::try_from(
        local_mutations
            .iter()
            .filter(|(_, value)| value.is_empty())
            .count(),
    )
    .unwrap_or(u32::MAX);
    let redundant_limit = limit.saturating_add(deleted_count);

    let mut results = f(range, redundant_limit)
        .await?
        .into_iter()
        .map(|pair| pair.into())
        .collect::<HashMap<Key, Value>>();

    // override using local data
    for (key, value) in local_mutations {
        if value.is_empty() {
            results.remove(&key);
        } else {
            results.insert(key, value);
        }
    }

    let mut res = results
        .into_iter()
        .map(|(k, v)| KvPair::new(k, v))
        .collect::<Vec<_>>();

    // TODO: use `BTreeMap` instead of `HashMap` to avoid sorting.
    if reverse {
        res.sort_unstable_by(|a, b| b.key().cmp(a.key()));
    } else {
        res.sort_unstable_by(|a, b| a.key().cmp(b.key()));
    }

    res.truncate(limit as usize);
    Ok(res.into_iter())
}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;
    use futures::future::ready;

    use super::*;

    #[derive(Default)]
    struct SourceMockBatchStore {
        values: BTreeMap<Vec<u8>, ValueEntry>,
    }

    impl SourceMockBatchStore {
        fn from_entries(entries: impl IntoIterator<Item = (Vec<u8>, ValueEntry)>) -> Self {
            Self {
                values: entries.into_iter().collect(),
            }
        }
    }

    #[async_trait::async_trait]
    impl Getter for SourceMockBatchStore {
        async fn get(&self, key: &[u8], options: &[GetOption]) -> Result<ValueEntry> {
            let mut value = self
                .values
                .get(key)
                .cloned()
                .ok_or_else(|| crate::Error::StringError("not exist".to_owned()))?;
            if !options.contains(&GetOption::ReturnCommitTs) {
                value.commit_ts = 0;
            }
            Ok(value)
        }
    }

    #[async_trait::async_trait]
    impl BatchGetter for SourceMockBatchStore {
        async fn batch_get(
            &self,
            keys: &[Vec<u8>],
            options: &[GetOption],
        ) -> Result<HashMap<Vec<u8>, ValueEntry>> {
            let mut result = HashMap::new();
            for key in keys {
                if let Ok(value) = self.get(key, options).await {
                    result.insert(key.clone(), value);
                }
            }
            Ok(result)
        }
    }

    impl BatchBufferGetter for SourceMockBatchStore {
        fn len(&self) -> usize {
            self.values.len()
        }
    }

    #[test]
    fn set_and_get_from_buffer() {
        let mut buffer = Buffer::new(false);
        buffer
            .put(b"key1".to_vec().into(), b"value1".to_vec())
            .unwrap();
        buffer
            .put(b"key2".to_vec().into(), b"value2".to_vec())
            .unwrap();
        assert_eq!(
            buffer.local_value(&b"key1".to_vec().into()),
            Some(Some(b"value1".to_vec()))
        );

        buffer.delete(b"key2".to_vec().into()).unwrap();
        buffer
            .put(b"key1".to_vec().into(), b"value".to_vec())
            .unwrap();
        assert_eq!(buffer.local_value(&b"key2".to_vec().into()), Some(None));
        assert_eq!(
            buffer.local_value(&b"key1".to_vec().into()),
            Some(Some(b"value".to_vec()))
        );
        assert_eq!(buffer.local_value(&b"key3".to_vec().into()), None);
    }

    #[test]
    fn insert_and_get_from_buffer() {
        let mut buffer = Buffer::new(false);
        buffer
            .insert(b"key1".to_vec().into(), b"value1".to_vec())
            .unwrap();
        buffer
            .insert(b"key2".to_vec().into(), b"value2".to_vec())
            .unwrap();
        assert_eq!(
            buffer.local_value(&b"key1".to_vec().into()),
            Some(Some(b"value1".to_vec()))
        );

        buffer.delete(b"key2".to_vec().into()).unwrap();
        buffer
            .insert(b"key1".to_vec().into(), b"value".to_vec())
            .unwrap();
        assert_eq!(buffer.local_value(&b"key2".to_vec().into()), Some(None));
        assert_eq!(
            buffer.local_value(&b"key1".to_vec().into()),
            Some(Some(b"value".to_vec()))
        );
        assert_eq!(buffer.local_value(&b"key3".to_vec().into()), None);
    }

    #[test]
    fn ordinary_write_preserves_assertion_and_clears_constraint_check() {
        let key = Key::from(b"key".to_vec());
        let mut buffer = Buffer::new(false);
        buffer.put(key.clone(), b"value1".to_vec()).unwrap();
        buffer
            .set_mutation_options(
                &key,
                MutationOptions::default()
                    .assertion(super::super::MutationAssertion::Exist)
                    .need_constraint_check_in_prewrite(true),
            )
            .unwrap();

        buffer.put(key.clone(), b"value2".to_vec()).unwrap();

        let flags = buffer.mutation_flags(&key);
        assert_eq!(flags.assertion(), super::super::MutationAssertion::Exist);
        assert!(!flags.needs_constraint_check_in_prewrite());
        assert_eq!(
            buffer.to_proto_mutations()[0].assertion,
            kvrpcpb::Assertion::Exist as i32
        );
    }

    #[test]
    fn local_unlock_clears_only_lock_metadata() {
        let key = Key::from(b"key".to_vec());
        let mut buffer = Buffer::new(true);
        buffer.put(key.clone(), b"value".to_vec()).unwrap();
        buffer.lock(key.clone());
        buffer
            .set_mutation_options(
                &key,
                MutationOptions::default()
                    .assertion(super::super::MutationAssertion::Exist)
                    .need_constraint_check_in_prewrite(true),
            )
            .unwrap();

        buffer.unlock(&key);

        let flags = buffer.mutation_flags(&key);
        assert!(!flags.is_pessimistic_locked());
        assert!(flags.needs_constraint_check_in_prewrite());
        assert_eq!(flags.assertion(), super::super::MutationAssertion::Exist);
    }


    #[test]
    #[allow(non_snake_case)]
    fn source_go_txnkv_transaction_TestBufferBatchGetter() {
        let keys = ["a", "b", "c", "d", "e"]
            .map(|key| key.as_bytes().to_vec())
            .to_vec();
        let snapshot = Arc::new(SourceMockBatchStore::from_entries([
            (keys[0].clone(), ValueEntry::new(b"a".to_vec(), 1)),
            (keys[1].clone(), ValueEntry::new(b"b".to_vec(), 2)),
            (keys[2].clone(), ValueEntry::new(b"c".to_vec(), 3)),
            (keys[3].clone(), ValueEntry::new(b"d".to_vec(), 4)),
        ]));
        let buffer = Arc::new(SourceMockBatchStore::from_entries([
            (keys[0].clone(), ValueEntry::new(b"a1".to_vec(), 11)),
            (keys[1].clone(), ValueEntry::default()),
        ]));
        let getter = BufferBatchGetter::new(buffer, snapshot);

        let with_commit_ts = block_on(getter.batch_get(&keys, &[GetOption::ReturnCommitTs]))
            .expect("buffer/snapshot merge succeeds");
        assert_eq!(with_commit_ts.len(), 3);
        assert_eq!(
            with_commit_ts.get(&keys[0]),
            Some(&ValueEntry::new(b"a1".to_vec(), 11))
        );
        assert_eq!(
            with_commit_ts.get(&keys[2]),
            Some(&ValueEntry::new(b"c".to_vec(), 3))
        );
        assert_eq!(
            with_commit_ts.get(&keys[3]),
            Some(&ValueEntry::new(b"d".to_vec(), 4))
        );
        assert!(!with_commit_ts.contains_key(&keys[1]));
        assert!(!with_commit_ts.contains_key(&keys[4]));

        let without_commit_ts = block_on(getter.batch_get(&keys, &[]))
            .expect("buffer/snapshot merge succeeds without commit timestamps");
        assert_eq!(without_commit_ts.len(), 3);
        assert_eq!(
            without_commit_ts.get(&keys[0]),
            Some(&ValueEntry::new(b"a1".to_vec(), 0))
        );
        assert_eq!(
            without_commit_ts.get(&keys[2]),
            Some(&ValueEntry::new(b"c".to_vec(), 0))
        );
        assert_eq!(
            without_commit_ts.get(&keys[3]),
            Some(&ValueEntry::new(b"d".to_vec(), 0))
        );
    }



    #[test]
    fn lock_return_values_do_not_replace_snapshot_reads() {
        // A lock's returned value is the lock's, not a snapshot read: it
        // locks the key in the MemDB and stages no value.
        let key: Key = b"record".to_vec().into();
        let mut buffer = Buffer::new(true);
        let returned = crate::ReturnedValue {
            value: b"new".to_vec(),
            exists: true,
            ..Default::default()
        };
        buffer
            .lock_with_returned_value(key.clone(), false, Some(&returned))
            .unwrap();
        assert!(buffer.memdb_flags(&key).has_locked());
        assert_eq!(buffer.local_value(&key), None);
    }

    #[test]
    fn source_len_size_and_memory_exclude_snapshot_cache_but_include_flag_only_entries() {
        let cached: Key = b"cached".to_vec().into();
        let missing: Key = b"missing".to_vec().into();
        let mut buffer = Buffer::new(true);
        let _ = (cached, missing);
        assert_eq!(buffer.len(), 0);
        assert_eq!(buffer.get_write_size(), 0);
        assert_eq!(buffer.memory_footprint(), 0);

        buffer.lock(b"lock".to_vec().into());
        buffer
            .insert(b"check".to_vec().into(), b"value".to_vec())
            .unwrap();
        buffer.delete(b"check".to_vec().into()).unwrap();
        buffer
            .put(b"put".to_vec().into(), b"value".to_vec())
            .unwrap();

        assert_eq!(buffer.len(), 3);
        assert_eq!(buffer.get_write_size(), 4 + 5 + 3 + 5);
        // MemDB memory is client-go ART's arena capacity: one 4 KiB node
        // block and one 4 KiB value-log block.
        assert_eq!(buffer.memory_footprint(), 8192);
    }





    #[test]
    fn scan_and_fetch_redundant_limit_does_not_overflow() {
        let mut buffer = Buffer::new(false);
        buffer.delete(b"key1".to_vec().into()).unwrap();

        let range: BoundRange = (..).into();
        let res =
            block_on(
                buffer.scan_and_fetch(range, u32::MAX, false, |_, redundant_limit| {
                    assert_eq!(redundant_limit, u32::MAX);
                    ready(Ok(Vec::<KvPair>::new()))
                }),
            )
            .unwrap()
            .collect::<Vec<_>>();

        assert!(res.is_empty());
    }

    // Check that multiple writes to the same key combine in the correct way.
    #[test]
    fn state_machine() {
        let mut buffer = Buffer::new(false);

        macro_rules! assert_operation {
            ($key: ident, $operation: expr) => {
                assert_eq!(
                    buffer
                        .to_proto_mutations()
                        .into_iter()
                        .find(|mutation| mutation.key == <&[u8]>::from(&$key))
                        .and_then(|mutation| kvrpcpb::Op::try_from(mutation.op).ok()),
                    Some($operation),
                )
            };
        }

        macro_rules! assert_entry_none {
            ($key: ident) => {
                assert!(buffer.local_value(&$key).is_none())
            };
        }

        // Insert + Delete = CheckNotExists
        let key: Key = b"key1".to_vec().into();
        buffer.insert(key.clone(), b"value1".to_vec()).unwrap();
        buffer.delete(key.clone()).unwrap();
        assert_operation!(key, kvrpcpb::Op::CheckNotExists);

        // CheckNotExists + Delete = CheckNotExists
        buffer.delete(key.clone()).unwrap();
        assert_operation!(key, kvrpcpb::Op::CheckNotExists);

        // CheckNotExists + Put = Insert
        buffer.put(key.clone(), b"value2".to_vec()).unwrap();
        assert_operation!(key, kvrpcpb::Op::Insert);

        // Insert + Put = Insert
        let key: Key = b"key2".to_vec().into();
        buffer.insert(key.clone(), b"value1".to_vec()).unwrap();
        buffer.put(key.clone(), b"value2".to_vec()).unwrap();
        assert_operation!(key, kvrpcpb::Op::Insert);

        // Delete + Insert = Put
        let key: Key = b"key3".to_vec().into();
        buffer.delete(key.clone()).unwrap();
        buffer.insert(key.clone(), b"value1".to_vec()).unwrap();
        assert_operation!(key, kvrpcpb::Op::Put);

        // Lock + Unlock = None
        let key: Key = b"key4".to_vec().into();
        buffer.lock(key.clone());
        buffer.unlock(&key);
        assert_entry_none!(key);
    }

    #[test]
    fn source_transaction_uses_the_exact_staged_memdb_for_reads_flags_and_commit() {
        let key = Key::from(b"direct".to_vec());
        let buffer = Buffer::new(false);

        let discarded = buffer.mem_buffer().staging();
        buffer
            .mem_buffer()
            .set_with_flags(
                b"direct",
                b"discarded",
                &[
                    FlagsOp::SetPresumeKeyNotExists,
                    FlagsOp::SetAssertNotExist,
                    FlagsOp::SetNeedConstraintCheckInPrewrite,
                ],
            )
            .unwrap();
        assert_eq!(buffer.get(&key), Some(b"discarded".to_vec()));
        assert_eq!(
            buffer.to_proto_mutations()[0].op,
            kvrpcpb::Op::Insert as i32
        );
        buffer.mem_buffer().cleanup(discarded);
        assert_eq!(buffer.get(&key), None);
        assert!(buffer.to_proto_mutations().is_empty());

        let committed = buffer.mem_buffer().staging();
        buffer
            .mem_buffer()
            .set_with_flags(
                b"direct",
                b"committed",
                &[
                    FlagsOp::SetPresumeKeyNotExists,
                    FlagsOp::SetAssertNotExist,
                    FlagsOp::SetNeedConstraintCheckInPrewrite,
                ],
            )
            .unwrap();
        buffer.mem_buffer().release(committed);

        let mutation = &buffer.to_proto_mutations()[0];
        assert_eq!(mutation.key, b"direct");
        assert_eq!(mutation.value, b"committed");
        assert_eq!(mutation.op, kvrpcpb::Op::Insert as i32);
        assert_eq!(mutation.assertion, kvrpcpb::Assertion::NotExist as i32);
        assert!(buffer
            .constraint_check_keys()
            .contains(b"direct".as_slice()));
        assert_eq!(buffer.len(), 1);
        assert_eq!(
            buffer.get_write_size(),
            b"direct".len() + b"committed".len()
        );
    }

    #[test]
    fn source_api_v2_memdb_surface_keeps_logical_keys_and_commit_encodes_once() {
        let keyspace = Keyspace::try_enable(42).unwrap();
        let buffer = Buffer::new_with_keyspace(false, keyspace);
        buffer.mem_buffer().set(b"key", b"value").unwrap();

        let physical = Key::from(b"key".to_vec()).encode_keyspace(keyspace, KeyMode::Txn);
        assert_eq!(buffer.get(&physical), Some(b"value".to_vec()));
        assert_eq!(buffer.mem_buffer().get(b"key").unwrap(), b"value");

        let mutation = &buffer.to_proto_mutations()[0];
        assert_eq!(mutation.key, [b'x', 0, 0, 42, b'k', b'e', b'y']);
        assert_eq!(mutation.value, b"value");
    }

    #[test]
    fn source_direct_memdb_lock_flags_are_authoritative() {
        let buffer = Buffer::new(true);
        buffer.mem_buffer().update_flags(
            b"shared",
            &[
                FlagsOp::SetKeyLocked,
                FlagsOp::SetKeyLockedInShareMode,
                FlagsOp::SetKeyLockedValueExists,
            ],
        );

        assert!(buffer.is_locked(&Key::from(b"shared".to_vec())));
        assert!(buffer.has_shared_locks());
        assert_eq!(
            buffer.to_proto_mutations()[0].op,
            kvrpcpb::Op::SharedLock as i32
        );
        assert!(buffer
            .pessimistic_lock_keys()
            .contains(b"shared".as_slice()));
    }

    #[test]
    fn commit_mutations_single_pass_matches_buffer_key_sets() {
        let mut buffer = Buffer::new(true);
        buffer
            .insert(Key::from(b"k_ins".to_vec()), b"v1".to_vec())
            .unwrap();
        buffer
            .put(Key::from(b"k_lock".to_vec()), b"v2".to_vec())
            .unwrap();
        buffer.lock(Key::from(b"k_lock".to_vec()));
        buffer.mem_buffer().update_flags(
            b"k_constraint_only",
            &[FlagsOp::SetNeedConstraintCheckInPrewrite],
        );
        buffer
            .insert(Key::from(b"k_ins_del".to_vec()), b"v3".to_vec())
            .unwrap();
        buffer.delete(Key::from(b"k_ins_del".to_vec())).unwrap();

        let built = buffer.to_commit_mutations();
        assert_eq!(built.mutations, buffer.to_proto_mutations());
        assert_eq!(built.flags.len(), built.mutations.len());
        assert!(built.has_any_constraint_check);

        let locked_from_flags: BTreeSet<Vec<u8>> = built
            .mutations
            .iter()
            .zip(built.flags.iter())
            .filter(|(_, &bits)| (bits & COMMIT_MUTATION_FLAG_LOCKED) != 0)
            .map(|(m, _)| m.key.clone())
            .collect();
        assert_eq!(locked_from_flags, buffer.pessimistic_lock_keys());

        let mut presume_from_flags: BTreeSet<Vec<u8>> = built
            .mutations
            .iter()
            .zip(built.flags.iter())
            .filter(|(_, &bits)| (bits & COMMIT_MUTATION_FLAG_PRESUME_KEY_NOT_EXISTS) != 0)
            .map(|(m, _)| m.key.clone())
            .collect();
        presume_from_flags.extend(built.extra_presume_key_not_exists_keys.iter().cloned());
        assert_eq!(presume_from_flags, buffer.presume_key_not_exists_keys());
    }
}

