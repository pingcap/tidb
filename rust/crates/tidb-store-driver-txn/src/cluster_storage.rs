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

//! The cluster-backed [`TableStorage`]: a session-owned staging buffer over a
//! statement snapshot, which is Go's `unionStore` shape (`kv.MemBuffer` in
//! front of `kv.Snapshot`) expressed at this tier's seam.
//!
//! # The lifecycle this encodes
//!
//! Go's session holds one `kv.Transaction`. Reads inside a statement are
//! served by that transaction: first from the transaction's `MemBuffer`
//! (the statement's own uncommitted writes), and only on a miss from the
//! snapshot at `start_ts`. Writes never reach TiKV until COMMIT, when the
//! whole buffer is published as one 2PC mutation set.
//!
//! [`ClusterTableStorage`] is exactly those two halves:
//!
//! * [`MutationBuffer`] -- a shared SQL handle to the client transaction's
//!   MemDB. Its ordered iterator feeds the table overlay and the client's
//!   committer consumes that same buffer. A staged delete is a tombstone
//!   (`None`), not an erased entry, because a delete must *hide* a value the
//!   snapshot still has.
//! * [`ClusterSnapshot`] -- the read side at one timestamp. One implementation
//!   forwards to a real transaction's `snapshot_get`/`snapshot_scan`; the unit
//!   tests use a mock. Nothing here allocates a timestamp: the snapshot's
//!   owner does, which is what keeps "one statement, one `start_ts`" a
//!   property of the caller rather than an accident of the storage.
//!
//! Because both halves are `Arc` handles, [`TableStorage::clone_box`] clones
//! *handles*: two `TableCommon` copies of the same session see each other's staged
//! writes, as two `table.Table` handles of one Go transaction do. That is the
//! divergence [`tidb_kv::storage`] reserved for the real backend.
//!
//! # What is deliberately refused rather than approximated
//!
//! * An unbounded [`iter`](TableStorage::iter) range. In-process, `None` means
//!   "to the end of the map"; against a cluster it would mean scanning every
//!   region of the keyspace. Both of `TableCommon`'s scan sites pass a bounded
//!   range, so refusing costs nothing and keeps a mistake loud.
//! * [`clear`](TableStorage::clear) (TRUNCATE). TiKV performs it as a new
//!   table id plus an unsafe-destroy-range, not as "empty the container".
//!   Emptying the *buffer* would silently leave every committed row in place,
//!   so `clear` poisons the handle instead: every later operation reports a
//!   backend error naming the reason. It poisons THAT table's handle only --
//!   the buffer and the snapshot stay shared, so the session's other tables
//!   keep working, as they do in Go.
//! * [`key_count`](TableStorage::key_count) reports the staged key count only.
//!   TiKV has no exact count, and the seam's own doc already says so.

use tidb_kv::mem_buffer::MemBufferSnapshot;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use tidb_model::{GoShared, TableInfo};
use tidb_txnkv::Key;

use tidb_kv::cluster_storage::{ClusterSnapshot, DuplicateKeyHint, SnapshotPairs};
use tidb_kv::storage::{StagingHandle, StorageError, StorageIterator, TableStorage};


/// A whole [`MutationBuffer`] as of one moment: what
/// [`MutationBuffer::checkpoint`] produces and [`MutationBuffer::restore`]
/// puts back. Go's counterpart is a `tikv.MemDBCheckpoint` -- a position in
/// the membuffer rather than a copy of it -- which a statement rollback or a
/// savepoint returns to.
///
/// MemDB owns rollback. The SQL change position records only statement
/// deltas; it does not replay values or lock state.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BufferCheckpoint {
    change_len: usize,
    native: usize,
}

/// SQL statement-delta metadata, separate from MemDB rollback.
#[derive(Clone, Debug)]
enum StatementChange {
    /// A presumption mark newly added for this key.
    Presume { key: Key },
}

/// Borrows the store transaction's authoritative MemDB under its own lock.
/// Returns false after the transaction has ended.
pub type NativeMemBufferAccess = Arc<
    dyn Fn(&mut dyn FnMut(&tikv_client::transaction::unionstore::MemDb)) -> bool + Send + Sync,
>;

struct NativeMemBuffer {
    local: tikv_client::transaction::unionstore::MemDb,
    bound: Option<(u64, NativeMemBufferAccess)>,
}
impl Default for NativeMemBuffer {
    fn default() -> Self {
        let mut local = tikv_client::transaction::unionstore::MemDb::new();
        local.set_entry_size_limit(
            tidb_txnkv::txn_entry_size_limit(),
            tidb_txnkv::txn_total_size_limit(),
        );
        Self { local, bound: None }
    }
}

fn buffer_error(error: Box<dyn std::error::Error + Send + Sync>) -> StorageError {
    match crate::driver::tikv_mem_buffer::TikvMemBufferError::from_native_write(error) {
        crate::driver::tikv_mem_buffer::TikvMemBufferError::Kv(error) => StorageError::Sql(
            tidb_terror::MysqlError::sql_error(error.mysql_code().as_u16(), error.to_string())
                .with_identity(tidb_terror::TerrorIdentity::new(
                    tidb_terror::TerrorClass::from_value(error.class().as_u8() as isize),
                    tidb_terror::TerrorCode::new(error.mysql_code().as_u16() as isize),
                )),
        ),
        error => StorageError::Backend(error.to_string()),
    }
}

impl NativeMemBuffer {
    fn read<T>(&self, f: impl FnOnce(&tikv_client::transaction::unionstore::MemDb) -> T) -> T {
        let mut f = Some(f);
        if let Some((_, access)) = &self.bound {
            let mut answer = None;
            assert!(
                access(&mut |buffer| {
                    answer = Some(f.take().unwrap()(buffer));
                }),
                "SQL buffer outlived its native transaction"
            );
            return answer.unwrap();
        }
        f.take().unwrap()(&self.local)
    }
    fn write<T>(
        &mut self,
        f: impl FnOnce(&tikv_client::transaction::unionstore::MemDb) -> T,
    ) -> T {
        let mut f = Some(f);
        if let Some((_, access)) = &self.bound {
            let mut answer = None;
            assert!(
                access(&mut |buffer| {
                    answer = Some(f.take().unwrap()(buffer));
                }),
                "SQL buffer outlived its native transaction"
            );
            return answer.unwrap();
        }
        f.take().unwrap()(&self.local)
    }
    fn iter(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Box<dyn tikv_client::transaction::unionstore::KvIterator> {
        self.read(|b| b.iter(start, end))
    }
    fn iter_with_flags(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Box<dyn tikv_client::transaction::unionstore::KvIterator> {
        self.read(|b| b.iter_with_flags(start, end))
    }
    fn stages(&self) -> Vec<tikv_client::transaction::arena::MemdbCheckpoint> {
        self.read(|b| b.stages())
    }
    /// Drops the binding to a native transaction that has already finished
    /// and reports whether it did. A statement whose lock or write request
    /// fails terminally can end its transaction before the statement's own
    /// rollback runs; the transaction's MemDB, and every write staged in it,
    /// went away with it, so there is nothing left to roll back.
    fn detach_finished(&mut self) -> bool {
        let finished = self
            .bound
            .as_ref()
            .is_some_and(|(_, access)| !access(&mut |_| {}));
        if finished {
            self.bound = None;
        }
        finished
    }
    fn len(&self) -> usize {
        self.read(|b| b.len())
    }
    fn size(&self) -> usize {
        self.read(|b| b.size())
    }
    fn is_empty(&self) -> bool {
        self.read(|b| b.is_empty())
    }
    fn memory_footprint(&self) -> u64 {
        self.read(|b| b.memory_footprint())
    }
    fn update_flags(&mut self, key: &[u8], flags: &[tikv_client::kv::FlagsOp]) {
        self.write(|b| b.update_flags(key, flags))
    }
    fn staging(&mut self) -> usize {
        self.write(|b| b.staging())
    }
    fn cleanup(&mut self, handle: usize) {
        self.write(|b| b.cleanup(handle))
    }
    fn release(&mut self, handle: usize) {
        self.write(|b| b.release(handle))
    }
    fn reset(&mut self) {
        self.write(|b| b.reset())
    }
}

/// Go `tikvTxn.idxNameCache`: the tables whose keys a transaction wrote,
/// by physical and logical ID, so a duplicate found later -- by prewrite or
/// a lock -- is named from the key and the schema
/// (`extractKeyExistsErr`). A leaf lock: it is read while the transaction's
/// own state is held.
#[derive(Clone, Default)]
pub struct TableInfoCache(Arc<Mutex<HashMap<i64, GoShared<TableInfo>>>>);

impl TableInfoCache {
    /// Go `tikvTxn.CacheTableInfo`.
    pub fn cache_table_info(&self, id: i64, info: &GoShared<TableInfo>) {
        let mut cache = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        cache.insert(id, GoShared::clone(info));
        // For partition table, also cached tblInfo with TableID for global index.
        let table_id = info.read().id;
        if table_id != id {
            cache.insert(table_id, GoShared::clone(info));
        }
    }

    /// Go `tikvTxn.extractKeyExistsErr` once `value`, the transaction's
    /// staged value for `key` (`SelectValueHistory`), is read.
    #[must_use]
    pub fn extract_key_exists_err(&self, key: &[u8], value: &[u8]) -> DuplicateKeyHint {
        let cache = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        crate::txn_error::extract_key_exists_err(key, value, |id| cache.get(&id).cloned())
    }

    fn clear(&self) {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clear();
    }
}

/// What [`MutationBuffer::bind_native`] does with the SQL writes staged
/// before the transaction `native` belongs to opened: `Some` when they are
/// to become its MemDB (it is empty), keeping the transaction's own size
/// limits (its activation's `kv.SizeLimits`); `None` when there were none.
///
/// Go `LazyTxn.initStmtBuf` takes no statement staging on a pipelined
/// transaction, whose MemDB is its own: what the statement staged before the
/// activation is only its checkpoints, which a pipelined flush cannot carry.
pub fn adopt_pending_writes(
    native: &tikv_client::transaction::unionstore::MemDb,
    local: tikv_client::transaction::unionstore::MemDb,
) -> Option<tikv_client::transaction::unionstore::MemDb> {
    if native.is_managed_pipelined() {
        assert!(local.is_empty(), "bind pending SQL writes before a pipelined transaction activates");
        None
    } else if native.is_empty() {
        let (entry_limit, total_limit) = native.entry_size_limit();
        local.set_entry_size_limit(entry_limit, total_limit);
        Some(local)
    } else {
        assert!(
            local.is_empty() && local.stages().is_empty(),
            "bind pending SQL writes before acquiring locks"
        );
        None
    }
}

/// Go `GetMemDB().SelectValueHistory(key, len(value) != 0)`: the last
/// non-delete value the transaction staged for `key`, empty without one.
pub fn select_staged_value(buffer: &tikv_client::transaction::unionstore::MemDb, key: &[u8]) -> Vec<u8> {
    buffer
        .select_value_history(key, |value| !value.is_empty())
        .ok()
        .flatten()
        .unwrap_or_default()
}

/// SQL access to the client's MemDB. SQL retains only duplicate-key text and
/// statement deltas; values, flags, checkpoints and rollback belong to MemDB.
#[derive(Clone, Default)]
pub struct MutationBuffer {
    state: Arc<Mutex<BufferState>>,
    /// Go `tikvTxn.idxNameCache`.
    idx_name_cache: TableInfoCache,
    /// Go `LazyTxn.inStmtBufCleanup`: the statement-buffer owner sets this
    /// only while the cleanup synchronously reports its memory footprint.
    /// The cleanup must reconcile accounting without another cancellation
    /// or quota action interrupting the rollback.
    in_stmt_buf_cleanup: Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Default)]
struct BufferState {
    memdb: NativeMemBuffer,
    changes: Vec<StatementChange>,
}
impl std::fmt::Debug for MutationBuffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MutationBuffer")
            .field("len", &self.len())
            .finish()
    }
}
impl BufferState {
    fn get(&self, key: &Key) -> Option<Option<Vec<u8>>> {
        self.with_value(key.as_bytes(), |value| value.map(<[u8]>::to_vec))
    }

    fn with_value<T>(&self, key: &[u8], mut consume: impl FnMut(Option<&[u8]>) -> T) -> Option<T> {
        self.memdb
            .read(|buffer| {
                buffer.with_readonly_value(key, |value| {
                    consume((!value.is_empty()).then_some(value))
                })
            })
            .ok()
    }
    fn stage(&mut self, key: Key, value: Option<Vec<u8>>) -> Result<(), StorageError> {
        self.stage_batch(std::iter::once((
            key,
            value,
            false,
            tidb_txnkv::AssertionOp::AssertNone,
        )))
    }
    fn stage_batch(
        &mut self,
        writes: impl IntoIterator<Item = (Key, Option<Vec<u8>>, bool, tidb_txnkv::AssertionOp)>,
    ) -> Result<(), StorageError> {
        let Self { memdb, changes, .. } = self;
        // One native transaction borrow covers the entire statement batch.
        memdb.write(|buffer| {
            for (key, value, presume_not_exists, assertion) in writes {
                let prior = buffer
                    .get_readonly(key.as_bytes())
                    .ok()
                    .map(|value| (!value.is_empty()).then_some(value));
                match value {
                    Some(value) => buffer.set(key.as_bytes(), &value),
                    None => buffer.delete(key.as_bytes()),
                }
                .map_err(buffer_error)?;
                let was_absent = prior.is_none();
                let native_flags = buffer
                    .get_flags_readonly(key.as_bytes())
                    .unwrap_or_default();
                if !native_flags.has_assertion_flags() {
                    use tidb_txnkv::AssertionOp;
                    use tikv_client::kv::FlagsOp;
                    let flag = match assertion {
                        AssertionOp::AssertExist => Some(FlagsOp::SetAssertExist),
                        AssertionOp::AssertNotExist => Some(FlagsOp::SetAssertNotExist),
                        AssertionOp::AssertUnknown => Some(FlagsOp::SetAssertUnknown),
                        AssertionOp::AssertNone => None,
                    };
                    if let Some(flag) = flag {
                        buffer.update_flags(key.as_bytes(), &[flag]);
                    }
                }
                if presume_not_exists && was_absent {
                    Self::mark_presume_in(buffer, changes, &key);
                }
            }
            Ok(())
        })
    }
    fn mark_presume_in(
        buffer: &tikv_client::transaction::unionstore::MemDb,
        changes: &mut Vec<StatementChange>,
        key: &Key,
    ) {
        use tikv_client::kv::FlagsOp;
        if !buffer
            .get_flags_readonly(key.as_bytes())
            .is_ok_and(|flags| flags.has_presume_key_not_exists())
        {
            buffer.update_flags(key.as_bytes(), &[FlagsOp::SetPresumeKeyNotExists]);
            changes.push(StatementChange::Presume { key: key.clone() });
        }
    }
    fn mark_presume(&mut self, key: &Key) {
        let Self { memdb, changes, .. } = self;
        memdb.write(|buffer| Self::mark_presume_in(buffer, changes, key));
    }
    fn entries(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Vec<(Key, Option<Vec<u8>>, bool)> {
        let mut iter = self.memdb.iter_with_flags(start, end);
        let mut result = Vec::new();
        while iter.valid() {
            if iter.has_value() {
                let key = Key::from_bytes(iter.key().to_vec());
                let presumed = iter.flags().has_presume_key_not_exists();
                let value = iter.value().to_vec();
                result.push((key, (!value.is_empty()).then_some(value), presumed));
            }
            iter.next().expect("MemDB iteration is local");
        }
        result
    }
}

/// Go session.KeyNeedToLock, shared by executor writes and restricted SQL.
pub fn key_needs_pessimistic_lock(
    key: &[u8],
    value: &[u8],
    flags: tikv_client::kv::KeyFlags,
) -> bool {
    use tidb_tablecodec::{index_kv_is_unique, is_record_key};
    use tidb_tablecodec::table_key::is_index_key;
    use tidb_tablecodec::table_key::is_temp_index_key;
    use tidb_tablecodec::table_key::is_untouched_index_kv;
    if !key.starts_with(b"t") {
        return true;
    }
    if flags.has_need_constraint_check_in_prewrite() {
        return false;
    }
    if flags.has_presume_key_not_exists() {
        return true;
    }
    if value.is_empty() {
        return flags.has_need_locked() || is_record_key(key);
    }
    if is_untouched_index_kv(key, value) {
        return false;
    }
    if !is_index_key(key) {
        return true;
    }
    if is_temp_index_key(key) {
        if tidb_config_kerneltype::is_next_gen() {
            return true;
        }
        return match tidb_tablecodec::decode_current_temp_index_value(value) {
            Ok(current) => current.is_some_and(|current| {
                current.handle.is_some() || index_kv_is_unique(current.value)
            }),
            Err(error) => {
                tracing::warn!(?error, "decode temp index value failed");
                false
            }
        };
    }
    index_kv_is_unique(value) || flags.has_need_locked()
}

impl MutationBuffer {
    /// Go `KVTxn.LockKeys` in an optimistic transaction: no lock request,
    /// only the buffer flags client-go's exclusive lock sets, so COMMIT
    /// prewrites each key as an `Op_Lock` mutation that conflicts with a
    /// write a peer committed after the transaction started.
    pub fn lock_keys_optimistically(&self, keys: &[Vec<u8>]) {
        use tikv_client::kv::FlagsOp;
        self.state().memdb.write(|buffer| {
            for key in keys {
                buffer.update_flags(
                    key,
                    &[
                        FlagsOp::SetKeyLocked,
                        FlagsOp::DelNeedCheckExists,
                        FlagsOp::SetKeyLockedValueExists,
                        FlagsOp::SetKeyLockedInExclusiveMode,
                    ],
                );
            }
        });
    }

    /// Attach SQL staging to the native transaction. Pending statement writes
    /// must be attached before acquiring locks; an empty handle can also attach
    /// to a transaction that already owns locks without replacing its MemDB.
    /// Go `kv.SizeLimits` for a transaction that is not open yet: the limits
    /// its SQL writes are checked against until it opens (an open one keeps
    /// the limits it activated with).
    pub fn set_pending_size_limits(&self, entry_limit: u64, total_limit: u64) {
        let mut state = self.state();
        if state.memdb.bound.is_none() {
            state.memdb.local.set_entry_size_limit(entry_limit, total_limit);
        }
    }

    /// Binds this buffer to the native transaction `owner`, whose MemDB
    /// `access` reaches. `adopt` runs once against that transaction with the
    /// writes staged before it opened (see [`adopt_pending_writes`]) and
    /// answers false when the transaction has already finished.
    pub fn bind_native(
        &self,
        owner: u64,
        access: NativeMemBufferAccess,
        adopt: impl FnOnce(tikv_client::transaction::unionstore::MemDb) -> bool,
    ) {
        let mut state = self.state();
        if state
            .memdb
            .bound
            .as_ref()
            .is_some_and(|(id, _)| *id == owner)
        {
            return;
        }
        assert!(
            state.memdb.bound.is_none(),
            "SQL buffer is still owned by another native transaction"
        );
        let local = std::mem::replace(&mut state.memdb.local, NativeMemBuffer::default().local);
        assert!(adopt(local), "cannot bind a finished transaction");
        state.memdb.bound = Some((owner, access));
    }
    /// Transfer an unbound statement buffer to its newly opened transaction.
    pub fn take_native_buffer(&self) -> tikv_client::transaction::unionstore::MemDb {
        let mut state = self.state();
        assert!(
            state.memdb.bound.is_none(),
            "a bound SQL buffer must commit through its native transaction"
        );
        state.changes.clear();
        std::mem::replace(&mut state.memdb.local, NativeMemBuffer::default().local)
    }
    /// The start timestamp of the bound native transaction, if any.
    pub fn native_owner(&self) -> Option<u64> {
        self.state().memdb.bound.as_ref().map(|(id, _)| *id)
    }
    #[must_use]
    /// Creates an unbound SQL handle with a native MemDB.
    pub fn new() -> Self {
        Self::default()
    }
    /// Stages a nonempty SQL value.
    pub fn set(&self, key: Key, value: Vec<u8>) -> Result<(), StorageError> {
        self.state().stage(key, Some(value))
    }

    /// Stages a batch of owned entries while holding the buffer lock once.
    /// Statement execution owns this batch already; keeping one critical
    /// section matches Go's single-threaded MemBuffer staging path.
    pub fn stage_owned_batch<I>(&self, writes: I) -> Result<(), StorageError>
    where
        I: IntoIterator<Item = (Key, Option<Vec<u8>>, bool, tidb_txnkv::AssertionOp)>,
    {
        self.state().stage_batch(writes)
    }

    /// Stages a delete as a tombstone, so the read path stops seeing the
    /// snapshot's value for the key.
    pub fn delete(&self, key: Key) -> Result<(), StorageError> {
        self.state().stage(key, None)
    }
    /// Returns the staged value or tombstone; a missing entry requires a snapshot read.
    pub fn get(&self, key: &Key) -> Option<Option<Vec<u8>>> {
        self.state().get(key)
    }
    /// Marks a lazy absence check in the authoritative buffer.
    pub fn mark_presume_key_not_exists(&self, key: &Key) {
        self.state().mark_presume(key);
    }
    /// Go `tikvTxn.CacheTableInfo`: a table whose keys this transaction
    /// writes, to name a duplicate a deferred absence check finds.
    pub fn cache_table_info(&self, id: i64, info: &GoShared<TableInfo>) {
        self.idx_name_cache.cache_table_info(id, info);
    }
    /// The transaction's table-info cache, which a lock or commit holding
    /// the transaction's MemDB reads to name a duplicate it meets.
    #[must_use]
    pub fn table_info_cache(&self) -> TableInfoCache {
        self.idx_name_cache.clone()
    }
    /// Go `tikvTxn.extractKeyExistsErr` over this buffer's own MemDB: the
    /// `ErrKeyExists` arguments for a key a deferred absence check found
    /// present.
    pub fn duplicate_key_hint_for(&self, key: &[u8]) -> DuplicateKeyHint {
        let value = self
            .state()
            .memdb
            .write(|buffer| select_staged_value(buffer, key));
        self.idx_name_cache.extract_key_exists_err(key, &value)
    }
    /// Lists current native absence checks.
    pub fn presume_not_exists_keys(&self) -> BTreeSet<Vec<u8>> {
        let state = self.state();
        let mut iter = state.memdb.iter_with_flags(None, None);
        let mut keys = BTreeSet::new();
        while iter.valid() {
            if iter.flags().has_presume_key_not_exists() {
                keys.insert(iter.key().to_vec());
            }
            iter.next().expect("MemDB iteration is local");
        }
        keys
    }
    /// Lists absence checks introduced after the SQL checkpoint.
    pub fn presume_not_exists_since(&self, checkpoint: BufferCheckpoint) -> BTreeSet<Vec<u8>> {
        self.state()
            .changes
            .iter()
            .skip(checkpoint.change_len)
            .map(|StatementChange::Presume { key }| key.as_bytes().to_vec())
            .collect()
    }
    /// Consumes current absence checks while preserving staged values.
    pub fn take_presume_not_exists(&self) -> BTreeSet<Key> {
        let mut state = self.state();
        let keys: BTreeSet<Key> = {
            let mut iter = state.memdb.iter_with_flags(None, None);
            let mut keys = BTreeSet::new();
            while iter.valid() {
                if iter.flags().has_presume_key_not_exists() {
                    keys.insert(Key::from_bytes(iter.key().to_vec()));
                }
                iter.next().expect("MemDB iteration is local");
            }
            keys
        };
        for key in &keys {
            state.memdb.update_flags(
                key.as_bytes(),
                &[tikv_client::kv::FlagsOp::DelPresumeKeyNotExists],
            );
        }
        keys
    }
    /// Copies staged values and tombstones in the encoded-key range.
    pub fn range(&self, start: &Key, end: &Key) -> Vec<(Key, Option<Vec<u8>>)> {
        self.state()
            .entries(Some(start.as_bytes()), Some(end.as_bytes()))
            .into_iter()
            .map(|(k, v, _)| (k, v))
            .collect()
    }
    /// Whether the native buffer has values in the encoded-key range.
    pub fn has_keys_in_range(&self, start: &Key, end: &Key) -> bool {
        self.state()
            .memdb
            .iter(Some(start.as_bytes()), Some(end.as_bytes()))
            .valid()
    }
    /// Go `MemBuffer.Staging()` for one table write (`AddRecord` /
    /// `UpdateRecord`), nested inside the statement's checkpoint.
    pub fn staging(&self) -> usize {
        self.state().memdb.staging()
    }

    /// Go `MemBuffer.Cleanup(h)` of [`Self::staging`].
    pub fn cleanup(&self, handle: usize) {
        self.state().memdb.cleanup(handle);
    }

    /// Go `MemBuffer.Release(h)` of [`Self::staging`].
    pub fn release_staging(&self, handle: usize) {
        self.state().memdb.release(handle);
    }

    /// Go `MemBuffer.InspectStage(h, f)`.
    pub fn inspect_stage(&self, handle: usize, inspect: &mut dyn FnMut(&Key, tidb_txnkv::KeyFlags, &[u8])) {
        self.state().memdb.read(|buffer| {
            buffer.inspect_stage(handle, |key, flags, value| {
                inspect(
                    &Key::from(key.to_vec()),
                    crate::driver::tikv_mem_buffer::to_driver_flags(flags),
                    value,
                );
            });
        });
    }

    /// Starts a native staging scope and records the SQL delta position.
    pub fn checkpoint(&self) -> BufferCheckpoint {
        let mut state = self.state();
        // Go `LazyTxn.initStmtBuf`: no statement staging on a pipelined
        // transaction.
        let native = if state.memdb.read(|buffer| buffer.is_managed_pipelined()) {
            0
        } else {
            state.memdb.staging()
        };
        BufferCheckpoint {
            change_len: state.changes.len(),
            native,
        }
    }

    /// Go `LazyTxn.IsPipelined`: the buffer is bound to a pipelined
    /// transaction's MemDB.
    pub fn is_pipelined(&self) -> bool {
        self.state().memdb.read(|buffer| buffer.is_managed_pipelined())
    }

    /// Go `tikvTxn.MayFlush`: a pipelined transaction's MemDB flushes when
    /// its thresholds say so; any other transaction's does nothing.
    ///
    /// # Errors
    ///
    /// The flush's failure (a key error the flush met is the statement's).
    pub fn may_flush(&self) -> Result<(), StorageError> {
        let mut state = self.state();
        if !state.memdb.read(|buffer| buffer.is_managed_pipelined()) {
            return Ok(());
        }
        match state.memdb.write(|buffer| buffer.flush(false)) {
            Ok(_) => Ok(()),
            // Go `extractKeyErr`: a key the flush found present is the
            // statement's `ErrKeyExists`, named by the row it staged.
            Err(tikv_client::transaction::unionstore::PipelinedError::KeyExists(error)) => {
                // A pipelined transaction names the row by the value its
                // flush carried (Go `errExist.Value`).
                let hint = if error.value.is_empty() {
                    DuplicateKeyHint {
                        value: tidb_tablecodec::table_key::hex(&error.already_exist.key),
                        key: "UNKNOWN".to_owned(),
                    }
                } else {
                    self.idx_name_cache
                        .extract_key_exists_err(&error.already_exist.key, &error.value)
                };
                Err(StorageError::Sql(tidb_terror::MysqlError::from_terror(
                    &tidb_kv::kv_errors::ERR_KEY_EXISTS
                        .gen_with_stack_by_args(&[hint.value.as_str().into(), hint.key.as_str().into()]),
                )))
            }
            // Go `extractKeyErr` -> `newWriteConflictError`.
            Err(tikv_client::transaction::unionstore::PipelinedError::Client(error)) => {
                match crate::driver::tikv_transaction::classify_client_cause(&error) {
                    tidb_txnkv::transaction::TransactionCause::WriteConflict { detail, .. } => {
                        Err(StorageError::Sql(tidb_terror::MysqlError::from_terror(
                            &tidb_kv::kv_errors::ERR_WRITE_CONFLICT
                                .gen_with_stack(format!("Write conflict, {detail} [try again later]")),
                        )))
                    }
                    _ => Err(StorageError::Backend(error.to_string())),
                }
            }
            Err(error) => Err(StorageError::Backend(error.to_string())),
        }
    }
    /// Go LazyTxn.flushStmtBuf keeps earlier successful absence checks when
    /// a later lock attempt clears its provisional PresumeKeyNotExists flag.
    pub fn preserve_statement_presumptions(&self, checkpoint: BufferCheckpoint) {
        if checkpoint.native == 0 {
            return;
        }
        self.state().memdb.write(|buffer| {
            let mut keys = Vec::new();
            buffer.inspect_stage(checkpoint.native, |key, flags, _| {
                if flags.has_presume_key_not_exists() {
                    keys.push(key.to_vec());
                }
            });
            for key in keys {
                buffer.update_flags(
                    &key,
                    &[tikv_client::kv::FlagsOp::SetPreviousPresumeKeyNotExists],
                );
            }
        });
    }

    /// Ends a statement scope after its delta has been consumed. Outer SQL
    /// savepoints remain active; completed transaction scopes are already gone.
    pub fn release(&self, checkpoint: BufferCheckpoint) {
        let mut state = self.state();
        if state.memdb.detach_finished() {
            state.changes.clear();
            return;
        }
        while checkpoint.native != 0 && state.memdb.stages().len() >= checkpoint.native {
            let handle = state.memdb.stages().len();
            state.memdb.release(handle);
        }
        if state.memdb.stages().is_empty() {
            state.changes.clear();
        }
    }
    /// The buffered entries of the `[start, end)` ranges as they stand now,
    /// for a `UnionScanExec` (see [`MemBufferSnapshot`]).
    pub fn snapshot_of(&self, ranges: &[(Key, Key)]) -> MemBufferSnapshot {
        let state = self.state();
        let mut entries = BTreeMap::new();
        for (start, end) in ranges {
            for (key, value, _) in state.entries(Some(start.as_bytes()), Some(end.as_bytes())) {
                entries.insert(key.as_bytes().to_vec(), value.unwrap_or_default());
            }
        }
        MemBufferSnapshot { entries }
    }
    /// Copies the staged value view without consuming native flags.
    pub fn snapshot(&self) -> Vec<(Key, Option<Vec<u8>>)> {
        self.state()
            .entries(None, None)
            .into_iter()
            .map(|(k, v, _)| (k, v))
            .collect()
    }
    /// Lists staged keys without copying their values. This is used by the
    /// native transaction commit path for schema-lease table identification.
    pub fn staged_keys(&self) -> Vec<Key> {
        let state = self.state();
        let mut iter = state.memdb.iter_with_flags(None, None);
        let mut keys = Vec::with_capacity(state.memdb.len());
        while iter.valid() {
            if iter.has_value() {
                keys.push(Key::from_bytes(iter.key().to_vec()));
            }
            iter.next().expect("MemDB iteration is local");
        }
        keys
    }

    /// Returns Go's transaction size and key count from native MemDB metadata.
    /// Reading metrics must not clone or scan staged values.
    #[must_use]
    pub fn write_details(&self) -> (usize, usize) {
        self.state()
            .memdb
            .read(|buffer| (buffer.size(), buffer.len()))
    }

    /// Go LazyTxn.KeysNeedToLock reads the native statement stage, including flags.
    pub fn pessimistic_keys_since(&self, checkpoint: BufferCheckpoint) -> Vec<Vec<u8>> {
        if checkpoint.native == 0 {
            return Vec::new();
        }
        self.state().memdb.read(|buffer| {
            let mut keys = Vec::new();
            buffer.inspect_stage(checkpoint.native, |key, flags, value| {
                if key_needs_pessimistic_lock(key, value, flags) {
                    keys.push(key.to_vec());
                }
            });
            keys
        })
    }
    /// Number of native entries, including flags-only keys.
    pub fn len(&self) -> usize {
        self.state().memdb.len()
    }
    /// Whether the authoritative native buffer is empty.
    pub fn is_empty(&self) -> bool {
        self.state().memdb.is_empty()
    }
    /// Current native key/value byte count.
    pub fn staged_bytes(&self) -> usize {
        self.state().memdb.size()
    }
    /// Native MemDB memory retained by values, flags and staging history.
    pub fn memory_footprint(&self) -> u64 {
        self.state().memdb.memory_footprint()
    }
    /// Go `txn.SetMemoryFootprintChangeHook`: `hook` hears the
    /// authoritative MemDB's footprint each time it changes.
    pub fn set_memory_footprint_change_hook(&self, hook: Arc<dyn Fn(u64) + Send + Sync>) {
        self.state()
            .memdb
            .write(|buffer| buffer.set_memory_footprint_change_hook(hook));
    }
    /// Go `LazyTxn.inStmtBufCleanup`, shared with the footprint hook.
    pub fn in_stmt_buf_cleanup(&self) -> Arc<std::sync::atomic::AtomicBool> {
        Arc::clone(&self.in_stmt_buf_cleanup)
    }
    /// Go `txn.MemHookSet`.
    pub fn memory_hook_is_set(&self) -> bool {
        self.state().memdb.read(|buffer| buffer.memory_hook_is_set())
    }
    /// Clears the completed transaction buffer and SQL metadata.
    ///
    /// Go drops an ended transaction's MemDB, and the next transaction makes
    /// its own (`NewMemDB` in `NewTiKVTxn`); it never `Reset`s one, so the
    /// footprint hook does not fire at the end. The bound MemDB stays with its
    /// native owner (only this boundary may detach it, as the cleanup also
    /// runs after that owner is consumed), and the local one is replaced.
    pub fn reset(&self) {
        let mut state = self.state();
        state.memdb = NativeMemBuffer::default();
        state.changes.clear();
        self.idx_name_cache.clear();
    }
    /// Rolls back through native staging while retaining the checkpoint for another retry.
    pub fn restore(&self, checkpoint: BufferCheckpoint) {
        let mut state = self.state();
        if state.memdb.detach_finished() {
            state.changes.clear();
            return;
        }
        // Go `LazyTxn.cleanupStmtBuf` skips a pipelined transaction: what it
        // flushed is the transaction's, which the statement's failure rolls
        // back as a whole.
        if state.memdb.read(|buffer| buffer.is_managed_pipelined()) {
            state.changes.clear();
            return;
        }
        // Go `cleanupStmtBuf`: the flag holds while the cleanup (here also
        // the presumption marks it takes back) reports its footprint, and
        // goes back to what it was, as Go's defer.
        struct Restore<'a>(&'a std::sync::atomic::AtomicBool, bool);
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                self.0.store(self.1, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let flag = &*self.in_stmt_buf_cleanup;
        let _restore = Restore(flag, flag.swap(true, std::sync::atomic::Ordering::SeqCst));
        if checkpoint.native == 0 {
            state.memdb.reset();
        } else {
            while state.memdb.stages().len() >= checkpoint.native {
                let handle = state.memdb.stages().len();
                state.memdb.cleanup(handle);
            }
            state.memdb.staging();
        }
        let changed_marks: Vec<_> = state
            .changes
            .iter()
            .skip(checkpoint.change_len)
            .map(|StatementChange::Presume { key }| key.clone())
            .collect();
        for key in changed_marks {
            state.memdb.update_flags(
                key.as_bytes(),
                &[tikv_client::kv::FlagsOp::DelPresumeKeyNotExists],
            );
        }
        state.changes.truncate(checkpoint.change_len);
    }
    /// Go `MemBuffer.GetFlags`: the flags staged with `key`, if any.
    #[must_use]
    pub fn get_flags(&self, key: &[u8]) -> Option<tikv_client::kv::KeyFlags> {
        self.state().memdb.read(|db| db.get_flags_readonly(key).ok())
    }

    fn state(&self) -> std::sync::MutexGuard<'_, BufferState> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }
}

/// The storage a `UnionScanExec`'s mem reader reads: Go's `memTableReader` /
/// `memIndexReader` walk the membuffer over the reader's key ranges and
/// decode each entry as the reader decodes a coprocessor row, and this tier's
/// mem reader is that reader over the buffered entries alone. A tombstone is
/// absent here, as the mem readers skip it (`len(value) == 0`).
#[derive(Clone, Debug)]
pub struct MemBufferStorage(Arc<MemBufferSnapshot>);

impl MemBufferStorage {
    /// A read-only view of `snapshot`.
    #[must_use]
    pub fn new(snapshot: Arc<MemBufferSnapshot>) -> Self {
        Self(snapshot)
    }

    fn read_only() -> StorageError {
        StorageError::Backend("a union scan's membuffer view is read-only".to_owned())
    }

    fn live_entries(&self, start: Option<&Key>, end: Option<&Key>) -> Vec<(Key, Vec<u8>)> {
        use std::ops::Bound;
        let lower = start.map_or(Bound::Unbounded, |key| {
            Bound::Included(key.as_bytes().to_vec())
        });
        let upper = end.map_or(Bound::Unbounded, |key| {
            Bound::Excluded(key.as_bytes().to_vec())
        });
        if let (Bound::Included(lower), Bound::Excluded(upper)) = (&lower, &upper) {
            if lower >= upper {
                return Vec::new();
            }
        }
        self.0
            .entries
            .range((lower, upper))
            .filter(|(_, value)| !value.is_empty())
            .map(|(key, value)| (Key::from_bytes(key.clone()), value.clone()))
            .collect()
    }
}

impl TableStorage for MemBufferStorage {
    fn get(&mut self, key: &Key) -> Result<Vec<u8>, StorageError> {
        match self.0.get(key) {
            Some(value) if !value.is_empty() => Ok(value),
            _ => Err(StorageError::NotFound),
        }
    }

    fn with_value(
        &mut self,
        key: Cow<'_, [u8]>,
        consume: &mut dyn FnMut(Cow<'_, [u8]>),
    ) -> Result<(), StorageError> {
        let value = self
            .0
            .entries
            .get(key.as_ref())
            .filter(|value| !value.is_empty())
            .ok_or(StorageError::NotFound)?;
        consume(Cow::Borrowed(value));
        Ok(())
    }

    fn set(&mut self, _key: Key, _value: Vec<u8>) -> Result<(), StorageError> {
        Err(Self::read_only())
    }

    fn delete(&mut self, _key: Key) -> Result<(), StorageError> {
        Err(Self::read_only())
    }

    fn iter(
        &mut self,
        start: Option<&Key>,
        upper_bound: Option<&Key>,
    ) -> Result<Box<dyn StorageIterator>, StorageError> {
        Ok(Box::new(tidb_kv::storage::MaterializedStorageIterator::new(
            self.live_entries(start, upper_bound),
        )))
    }

    fn iter_reverse(
        &mut self,
        upper_bound: Option<&Key>,
        lower_bound: Option<&Key>,
    ) -> Result<Box<dyn StorageIterator>, StorageError> {
        let mut entries = self.live_entries(lower_bound, upper_bound);
        entries.reverse();
        Ok(Box::new(tidb_kv::storage::MaterializedStorageIterator::new(
            entries,
        )))
    }

    fn reads_processed_keys(&self) -> bool {
        false
    }

    fn key_count(&self) -> usize {
        self.0.entries.len()
    }

    fn clear(&mut self) {}

    fn clone_box(&self) -> Box<dyn TableStorage> {
        Box::new(self.clone())
    }
}

/// The snapshot half of a *session's* storage: one slot the session rebinds at
/// every statement boundary.
///
/// A [`ClusterTableStorage`] fixes its snapshot handle at construction, and a
/// catalog of `TableCommon`s is built once per connection -- but "one statement,
/// one `start_ts`" requires a different transaction for every statement. Both
/// hold at once when the handle every table shares is this slot: the session
/// binds a fresh snapshot before a statement and takes it back afterwards, and
/// no table is rebuilt.
///
/// An unbound slot is not an empty table: every read reports a backend error
/// naming the missing snapshot, so a statement that somehow escapes the
/// session's bind/unbind pairing fails loudly instead of reading nothing.
#[derive(Debug, Default)]
pub struct SwappableSnapshot {
    bound: Option<Box<dyn ClusterSnapshot>>,
    /// The session's read-timestamp slot, bound beside this one for a
    /// statement that reads at two timestamps (Go
    /// `GetSnapshotWithStmtReadTS` for its non-locking readers).
    read_view: Option<Arc<Mutex<SwappableSnapshot>>>,
}

impl SwappableSnapshot {
    /// An unbound slot, as a session opens with.
    #[must_use]
    pub fn new() -> Self {
        SwappableSnapshot::default()
    }

    /// An unbound slot whose statements can also bind a read-timestamp view
    /// into `read_view` ([`Self::bind_read_view`]).
    #[must_use]
    pub fn with_read_view(read_view: Arc<Mutex<SwappableSnapshot>>) -> Self {
        SwappableSnapshot { bound: None, read_view: Some(read_view) }
    }

    /// Binds the statement's read-timestamp snapshot into the read view (a
    /// slot without one drops it). [`Self::unbind`] releases it with the
    /// statement's snapshot.
    pub fn bind_read_view(&mut self, snapshot: Box<dyn ClusterSnapshot>) {
        if let Some(read_view) = &self.read_view {
            drop(read_view.lock().unwrap_or_else(std::sync::PoisonError::into_inner).bind(snapshot));
        }
    }

    /// Binds this statement's snapshot, returning whatever the slot held.
    ///
    /// A returned `Some` means the previous statement never unbound; the
    /// caller owns finishing it.
    pub fn bind(&mut self, snapshot: Box<dyn ClusterSnapshot>) -> Option<Box<dyn ClusterSnapshot>> {
        self.bound.replace(snapshot)
    }

    /// Takes the bound snapshot back, leaving the slot unbound; the read view
    /// is released with it.
    pub fn unbind(&mut self) -> Option<Box<dyn ClusterSnapshot>> {
        if let Some(read_view) = &self.read_view {
            drop(read_view.lock().unwrap_or_else(std::sync::PoisonError::into_inner).unbind());
        }
        self.bound.take()
    }

    /// Whether a statement's snapshot is currently bound.
    #[must_use]
    pub const fn is_bound(&self) -> bool {
        self.bound.is_some()
    }

    fn snapshot(&mut self) -> Result<&mut Box<dyn ClusterSnapshot>, StorageError> {
        self.bound.as_mut().ok_or_else(|| {
            StorageError::Backend(
                "no statement snapshot is bound to this session's cluster storage".to_owned(),
            )
        })
    }
}

impl ClusterSnapshot for SwappableSnapshot {
    fn set_snapshot_read_options(&mut self, options: tidb_txnkv::SnapshotReadOptions) {
        if let Some(snapshot) = self.bound.as_mut() {
            snapshot.set_snapshot_read_options(options);
        }
    }

    fn advise_keep_for_update_ts(&mut self, check_ts: bool) {
        if let Some(snapshot) = self.bound.as_mut() {
            snapshot.advise_keep_for_update_ts(check_ts);
        }
    }

    fn stmt_for_update_ts(&mut self) -> Result<u64, StorageError> {
        self.snapshot()?.stmt_for_update_ts()
    }

    fn set_statement_kv_context(&mut self, context: &tidb_txnkv::StatementKvContextCell) {
        if let Some(snapshot) = self.bound.as_mut() {
            snapshot.set_statement_kv_context(context);
        }
    }

    fn point_rpc_counts(&mut self) -> (u64, u64) {
        self.snapshot()
            .map_or((0, 0), |snapshot| snapshot.point_rpc_counts())
    }

    fn lock_keys_for_read(
        &mut self,
        keys: &[Key],
        wait: tidb_txnkv::transaction::LockWaitTime,
        only_if_exists: bool,
    ) -> Result<(), StorageError> {
        self.snapshot()?
            .lock_keys_for_read(keys, wait, only_if_exists)
    }

    fn do_lock_keys(
        &mut self,
        keys: &[Key],
        wait: tidb_txnkv::transaction::LockWaitTime,
    ) -> Result<(), StorageError> {
        self.snapshot()?.do_lock_keys(keys, wait)
    }

    fn prepare(&mut self) -> Result<(), StorageError> {
        self.snapshot()?.prepare()
    }

    fn get(&mut self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        self.snapshot()?.get(key)
    }

    fn batch_get(&mut self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        self.snapshot()?.batch_get(keys)
    }

    fn scan(
        &mut self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        self.snapshot()?.scan(start, end, limit)
    }

    fn scan_committed(
        &mut self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        self.snapshot()?.scan_committed(start, end, limit)
    }

    fn get_committed(&mut self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        self.snapshot()?.get_committed(key)
    }

    fn batch_get_committed(&mut self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        self.snapshot()?.batch_get_committed(keys)
    }

    fn start_ts(&self) -> u64 {
        self.bound
            .as_ref()
            .map_or(0, |snapshot| snapshot.start_ts())
    }
}

/// Go `KVTxn.GetSnapshot()` / `GetSnapshotWithStmtReadTS`: a snapshot whose
/// every read is the committed one, with none of the transaction's staged
/// writes. A coprocessor reads exactly this; the transaction's own buffered
/// rows reach a query only through the `UnionScanExec` above its reader.
#[derive(Debug)]
struct CommittedOnlySnapshot(Arc<Mutex<dyn ClusterSnapshot>>);

impl CommittedOnlySnapshot {
    fn inner(&self) -> std::sync::MutexGuard<'_, dyn ClusterSnapshot + 'static> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl ClusterSnapshot for CommittedOnlySnapshot {
    fn set_snapshot_read_options(&mut self, options: tidb_txnkv::SnapshotReadOptions) {
        self.inner().set_snapshot_read_options(options);
    }

    fn advise_keep_for_update_ts(&mut self, check_ts: bool) {
        self.inner().advise_keep_for_update_ts(check_ts);
    }

    fn stmt_for_update_ts(&mut self) -> Result<u64, StorageError> {
        self.inner().stmt_for_update_ts()
    }

    fn set_statement_kv_context(&mut self, context: &tidb_txnkv::StatementKvContextCell) {
        self.inner().set_statement_kv_context(context);
    }

    fn point_rpc_counts(&mut self) -> (u64, u64) {
        self.inner().point_rpc_counts()
    }

    fn lock_keys_for_read(
        &mut self,
        keys: &[Key],
        wait: tidb_txnkv::transaction::LockWaitTime,
        only_if_exists: bool,
    ) -> Result<(), StorageError> {
        self.inner().lock_keys_for_read(keys, wait, only_if_exists)
    }

    fn do_lock_keys(
        &mut self,
        keys: &[Key],
        wait: tidb_txnkv::transaction::LockWaitTime,
    ) -> Result<(), StorageError> {
        self.inner().do_lock_keys(keys, wait)
    }

    fn prepare(&mut self) -> Result<(), StorageError> {
        self.inner().prepare()
    }

    fn get(&mut self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        self.inner().get_committed(key)
    }

    fn batch_get(&mut self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        self.inner().batch_get_committed(keys)
    }

    fn scan(
        &mut self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        self.inner().scan_committed(start, end, limit)
    }

    fn scan_committed(
        &mut self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        self.inner().scan_committed(start, end, limit)
    }

    fn get_committed(&mut self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        self.inner().get_committed(key)
    }

    fn batch_get_committed(&mut self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        self.inner().batch_get_committed(keys)
    }

    fn start_ts(&self) -> u64 {
        self.inner().start_ts()
    }
}

/// Go `cacheTableSnapshot`: a point read of a cached table under its lease
/// answered by the table's in-memory copy; everything else goes to the
/// snapshot it wraps.
#[derive(Debug)]
struct CacheTableSnapshot {
    snapshot: CommittedOnlySnapshot,
    cache: Arc<tidb_kv::mem_buffer::MemBufferSnapshot>,
}

impl CacheTableSnapshot {
    fn get_cached(&self, key: &Key) -> Option<Vec<u8>> {
        self.cache.get(key).filter(|value| !value.is_empty())
    }

    fn batch_get_cached(&self, keys: &[Key]) -> SnapshotPairs {
        keys.iter()
            .filter_map(|key| self.get_cached(key).map(|value| (key.as_bytes().to_vec(), value)))
            .collect()
    }
}

impl ClusterSnapshot for CacheTableSnapshot {
    fn set_snapshot_read_options(&mut self, options: tidb_txnkv::SnapshotReadOptions) {
        self.snapshot.set_snapshot_read_options(options);
    }

    fn advise_keep_for_update_ts(&mut self, check_ts: bool) {
        self.snapshot.advise_keep_for_update_ts(check_ts);
    }

    fn stmt_for_update_ts(&mut self) -> Result<u64, StorageError> {
        self.snapshot.stmt_for_update_ts()
    }

    fn set_statement_kv_context(&mut self, context: &tidb_txnkv::StatementKvContextCell) {
        self.snapshot.set_statement_kv_context(context);
    }

    fn point_rpc_counts(&mut self) -> (u64, u64) {
        self.snapshot.point_rpc_counts()
    }

    fn lock_keys_for_read(
        &mut self,
        keys: &[Key],
        wait: tidb_txnkv::transaction::LockWaitTime,
        only_if_exists: bool,
    ) -> Result<(), StorageError> {
        self.snapshot.lock_keys_for_read(keys, wait, only_if_exists)
    }

    fn do_lock_keys(
        &mut self,
        keys: &[Key],
        wait: tidb_txnkv::transaction::LockWaitTime,
    ) -> Result<(), StorageError> {
        self.snapshot.do_lock_keys(keys, wait)
    }

    fn prepare(&mut self) -> Result<(), StorageError> {
        self.snapshot.prepare()
    }

    fn get(&mut self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        Ok(self.get_cached(key))
    }

    fn batch_get(&mut self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        Ok(self.batch_get_cached(keys))
    }

    fn scan(
        &mut self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        self.snapshot.scan(start, end, limit)
    }

    fn scan_committed(
        &mut self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        self.snapshot.scan_committed(start, end, limit)
    }

    fn get_committed(&mut self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        Ok(self.get_cached(key))
    }

    fn batch_get_committed(&mut self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        Ok(self.batch_get_cached(keys))
    }

    fn start_ts(&self) -> u64 {
        self.snapshot.start_ts()
    }
}

/// A table's view of cluster storage: staged writes in front of a snapshot.
///
/// Cloning shares both halves, so every table of one session stages into the
/// same buffer and reads at the same timestamp.
#[derive(Clone, Debug)]
pub struct ClusterTableStorage {
    buffer: MutationBuffer,
    snapshot: Arc<Mutex<dyn ClusterSnapshot>>,
    /// Whether THIS table handle was truncated (see [`Self::check_usable`]).
    ///
    /// Deliberately a plain `bool` and not shared: the buffer and the snapshot
    /// belong to the SESSION and every table of it stages into them, but a
    /// TRUNCATE names ONE table. Sharing the flag made one `TRUNCATE TABLE t`
    /// refuse every subsequent statement on every other table of the
    /// connection, which Go never does -- it swaps the truncated table for a
    /// fresh one with a new id and the session carries on.
    truncated: bool,
    /// Go `kv.Storage.GetMPPClient()`: the node's TiFlash MPP client, when it
    /// has one. A read named TiFlash without it is refused rather than
    /// answered from row storage.
    mpp_client: Option<Arc<dyn tidb_txnkv::MppClient>>,
    /// Go `kv.Storage.GetClient()`: the node's coprocessor client, when it
    /// was given one. `None` keeps every scan on the byte-level merge below.
    client: Option<Arc<dyn tidb_txnkv::Client>>,
    /// Go `sctx.GetStore()`: the node's storage new transactions begin on.
    kv_storage: Option<Arc<dyn tidb_kv::storage::KvStorage>>,
    /// The session's read-timestamp slot (Go `GetSnapshotWithStmtReadTS`),
    /// bound for a statement whose locking readers read at the for-update
    /// timestamp while its other readers read at the statement's read one.
    read_view_slot: Option<Arc<Mutex<SwappableSnapshot>>>,
}

impl ClusterTableStorage {
    /// Binds one session buffer to one statement snapshot.
    #[must_use]
    pub fn new(buffer: MutationBuffer, snapshot: Arc<Mutex<dyn ClusterSnapshot>>) -> Self {
        ClusterTableStorage {
            buffer,
            snapshot,
            truncated: false,
            mpp_client: None,
            client: None,
            kv_storage: None,
            read_view_slot: None,
        }
    }

    /// The session's read-timestamp slot, which [`TableStorage::statement_read_view`]
    /// reads through while a statement has it bound.
    #[must_use]
    pub fn with_read_view_slot(mut self, slot: Arc<Mutex<SwappableSnapshot>>) -> Self {
        self.read_view_slot = Some(slot);
        self
    }

    /// Go GetSnapshotWithStmtReadTS uses a storage snapshot, without the active
    /// transaction's UnionStore. Keep snapshot/scanner ownership and isolate writes.
    #[must_use]
    pub fn snapshot_only(&self) -> Self {
        Self {
            buffer: MutationBuffer::new(),
            snapshot: Arc::new(Mutex::new(CommittedOnlySnapshot(Arc::clone(
                &self.snapshot,
            )))),
            ..self.clone()
        }
    }

    /// Go `e.snapshot = cacheTableSnapshot{e.snapshot, cacheTable}`: this view
    /// with its point reads answered by a cached table's copy.
    #[must_use]
    pub fn with_cache_table_snapshot(&self, cache: Arc<tidb_kv::mem_buffer::MemBufferSnapshot>) -> Self {
        Self {
            snapshot: Arc::new(Mutex::new(CacheTableSnapshot {
                snapshot: CommittedOnlySnapshot(Arc::clone(&self.snapshot)),
                cache,
            })),
            ..self.clone()
        }
    }

    /// Gives this session's tables the node's TiFlash MPP client (Go
    /// `kv.Storage.GetMPPClient()`), which serves the reads a plan names
    /// TiFlash for.
    #[must_use]
    pub fn with_mpp_client(mut self, mpp: Arc<dyn tidb_txnkv::MppClient>) -> Self {
        self.mpp_client = Some(mpp);
        self
    }

    /// Gives this session's tables the node's coprocessor client (Go
    /// `kv.Storage.GetClient()`), which the executor's coprocessor requests
    /// are sent through, so a predicate is evaluated at the region instead of
    /// after the range's bytes have crossed the network.
    ///
    /// The staged buffer is untouched by it: see
    /// the executor's remote scan for how the two are merged.
    #[must_use]
    pub fn with_client(mut self, client: Arc<dyn tidb_txnkv::Client>) -> Self {
        self.client = Some(client);
        self
    }

    /// Gives this session's tables the node's storage (Go `sctx.GetStore()`).
    #[must_use]
    pub fn with_kv_storage(mut self, storage: Arc<dyn tidb_kv::storage::KvStorage>) -> Self {
        self.kv_storage = Some(storage);
        self
    }

    /// The session buffer these tables stage into, for the COMMIT path.
    #[must_use]
    pub fn buffer(&self) -> MutationBuffer {
        self.buffer.clone()
    }

    fn check_usable(&self) -> Result<(), StorageError> {
        if self.truncated {
            return Err(StorageError::Backend(
                "TRUNCATE is not a cluster storage operation; this table handle is no longer usable"
                    .to_owned(),
            ));
        }
        Ok(())
    }

    fn snapshot_get(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        self.snapshot
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .get(key)
    }
}

impl TableStorage for ClusterTableStorage {
    fn may_flush(&self) -> Result<(), StorageError> {
        self.buffer().may_flush()
    }

    fn is_pipelined(&self) -> bool {
        self.buffer().is_pipelined()
    }

    fn lock_keys_optimistically(&mut self, keys: &[Key]) -> Result<(), StorageError> {
        let keys: Vec<Vec<u8>> = keys.iter().map(|key| key.as_bytes().to_vec()).collect();
        self.buffer().lock_keys_optimistically(&keys);
        Ok(())
    }

    /// Go `txn.Size()`: the transaction buffer's key/value bytes, which
    /// `handleTempTableSize` diffs around each temporary-table write.
    fn size_bytes(&self) -> u64 {
        self.buffer.staged_bytes() as u64
    }

    fn set_snapshot_read_options(&self, options: tidb_txnkv::SnapshotReadOptions) {
        self.snapshot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .set_snapshot_read_options(options);
    }

    fn advise_keep_for_update_ts(&self, check_ts: bool) {
        self.snapshot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .advise_keep_for_update_ts(check_ts);
    }

    fn stmt_for_update_ts(&self) -> Result<u64, StorageError> {
        self.snapshot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .stmt_for_update_ts()
    }

    fn has_external_statement_rollback(&self) -> bool {
        true
    }

    fn staging(&mut self) -> StagingHandle {
        StagingHandle(self.buffer.staging())
    }

    fn cleanup(&mut self, handle: StagingHandle) {
        if handle.0 != 0 {
            self.buffer.cleanup(handle.0);
        }
    }

    fn release(&mut self, handle: StagingHandle) {
        if handle.0 != 0 {
            self.buffer.release_staging(handle.0);
        }
    }

    fn inspect_stage(
        &self,
        handle: StagingHandle,
        inspect: &mut dyn FnMut(&Key, tidb_txnkv::KeyFlags, &[u8]),
    ) {
        if handle.0 != 0 {
            self.buffer.inspect_stage(handle.0, inspect);
        }
    }

    fn point_rpc_counts(&mut self) -> (u64, u64) {
        self.snapshot
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .point_rpc_counts()
    }

    /// The native transaction's commit runs Go's `TiDBKVFilter`.
    fn filters_untouched_index_values(&self) -> bool {
        true
    }

    fn lock_keys_for_read(
        &mut self,
        keys: &[Key],
        wait: tidb_txnkv::transaction::LockWaitTime,
        only_if_exists: bool,
    ) -> Result<(), StorageError> {
        self.check_usable()?;
        self.snapshot
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .lock_keys_for_read(keys, wait, only_if_exists)
    }

    fn do_lock_keys(
        &mut self,
        keys: &[Key],
        wait: tidb_txnkv::transaction::LockWaitTime,
    ) -> Result<(), StorageError> {
        self.check_usable()?;
        self.snapshot
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .do_lock_keys(keys, wait)
    }

    fn get(&mut self, key: &Key) -> Result<Vec<u8>, StorageError> {
        self.check_usable()?;
        // Counted at the SEAM, as the in-process backend counts it, so the
        // two backends report the same request shape for the same plan and a
        // test can pin an access path against either. A key the session's own
        // buffer answers is still one `get` here, because the shape the count
        // describes is the plan's, not the transport's.
        tidb_kv::storage::note_storage_op(|ops| ops.gets += 1);
        match self.buffer.get(key) {
            Some(Some(value)) => Ok(value),
            Some(None) => Err(StorageError::NotFound),
            None => match self.snapshot_get(key)? {
                Some(value) => Ok(value),
                None => Err(StorageError::NotFound),
            },
        }
    }

    fn with_value(
        &mut self,
        key: Cow<'_, [u8]>,
        consume: &mut dyn FnMut(Cow<'_, [u8]>),
    ) -> Result<(), StorageError> {
        self.check_usable()?;
        tidb_kv::storage::note_storage_op(|ops| ops.gets += 1);
        let staged = self.buffer.state().with_value(&key, |value| {
            let value = value.ok_or(StorageError::NotFound)?;
            consume(Cow::Borrowed(value));
            Ok(())
        });
        if let Some(result) = staged {
            return result;
        }
        let key = Key::from_bytes(key.into_owned());
        let value = self.snapshot_get(&key)?.ok_or(StorageError::NotFound)?;
        consume(Cow::Owned(value));
        Ok(())
    }

    fn get_local(&mut self, key: &Key) -> Result<Vec<u8>, StorageError> {
        self.check_usable()?;
        // Strictly the staged writes -- never the snapshot. An empty answer
        // is a tombstone, the same shape Go's `GetLocal` hands back.
        match self.buffer.get(key) {
            Some(Some(value)) => Ok(value),
            Some(None) => Ok(Vec::new()),
            None => Err(StorageError::NotFound),
        }
    }

    fn mark_presume_key_not_exists(&mut self, key: &Key) {
        self.buffer.mark_presume_key_not_exists(key);
    }

    fn cache_table_info(&mut self, id: i64, info: &GoShared<TableInfo>) {
        self.buffer.cache_table_info(id, info);
    }

    fn batch_get(&mut self, keys: &[Key]) -> Result<HashMap<Key, Vec<u8>>, StorageError> {
        self.check_usable()?;
        if keys.is_empty() {
            return Ok(HashMap::new());
        }
        tidb_kv::storage::note_storage_op(|ops| ops.gets += 1);
        let mut values = HashMap::with_capacity(keys.len());
        let mut missing = Vec::with_capacity(keys.len());
        for key in keys {
            match self.buffer.get(key) {
                Some(Some(value)) => {
                    values.insert(key.clone(), value);
                }
                Some(None) => {}
                None => missing.push(key.clone()),
            }
        }
        if !missing.is_empty() {
            let snapshot_values = self
                .snapshot
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .batch_get(&missing)?;
            for (key, value) in snapshot_values {
                values.insert(Key::from_bytes(key), value);
            }
        }
        Ok(values)
    }

    fn set(&mut self, key: Key, value: Vec<u8>) -> Result<(), StorageError> {
        self.check_usable()?;
        self.buffer.set(key, value)
    }

    fn delete(&mut self, key: Key) -> Result<(), StorageError> {
        self.check_usable()?;
        self.buffer.delete(key)
    }

    fn set_with_assertion(
        &mut self,
        key: Key,
        value: Vec<u8>,
        assertion: tidb_txnkv::AssertionOp,
    ) -> Result<(), StorageError> {
        self.check_usable()?;
        self.buffer
            .stage_owned_batch([(key, Some(value), false, assertion)])
    }

    fn set_with_constraint_check(
        &mut self,
        key: Key,
        value: Vec<u8>,
        assertion: tidb_txnkv::AssertionOp,
        check_in_prewrite: bool,
    ) -> Result<(), StorageError> {
        self.check_usable()?;
        let mut state = self.buffer.state();
        state.stage_batch([(key.clone(), Some(value), false, assertion)])?;
        // Native MemDB clears this flag on value writes. Set it in the same
        // SQL buffer critical section after the value, matching SetWithFlags.
        if check_in_prewrite {
            state.memdb.update_flags(
                key.as_bytes(),
                &[tikv_client::kv::FlagsOp::SetNeedConstraintCheckInPrewrite],
            );
        }
        Ok(())
    }

    fn delete_with_assertion(
        &mut self,
        key: Key,
        assertion: tidb_txnkv::AssertionOp,
    ) -> Result<(), StorageError> {
        self.check_usable()?;
        self.buffer
            .stage_owned_batch([(key, None, false, assertion)])
    }

    fn iter(
        &mut self,
        start: Option<&Key>,
        upper_bound: Option<&Key>,
    ) -> Result<Box<dyn StorageIterator>, StorageError> {
        self.check_usable()?;
        let (Some(start), Some(end)) = (start, upper_bound) else {
            return Err(StorageError::Backend(
                "cluster storage requires a bounded scan range".to_owned(),
            ));
        };
        tidb_kv::storage::note_storage_op(|ops| ops.scans += 1);
        let staged = self.buffer.range(start, end);
        Ok(Box::new(MergedIterator::open(
            Arc::clone(&self.snapshot),
            start.clone(),
            end.clone(),
            staged,
        )?))
    }

    fn first(
        &mut self,
        start: Option<&Key>,
        upper_bound: Option<&Key>,
    ) -> Result<Option<(Key, Vec<u8>)>, StorageError> {
        self.check_usable()?;
        let (Some(start), Some(end)) = (start, upper_bound) else {
            return Err(StorageError::Backend(
                "cluster storage requires a bounded scan range".to_owned(),
            ));
        };
        let staged = self.buffer.range(start, end);
        // A staged row can displace or shadow the snapshot prefix. Keep the
        // ordinary merge in that case; the native one-row request is only a
        // safe replacement for a clean table.
        if !staged.is_empty() {
            let mut iterator = self.iter(Some(start), Some(end))?;
            let first = if iterator.valid() {
                Some((iterator.key().clone(), iterator.value().to_vec()))
            } else {
                None
            };
            iterator.close();
            return Ok(first);
        }
        tidb_kv::storage::note_storage_op(|ops| ops.scans += 1);
        self.snapshot
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .scan(start, end, Some(1))
            .map(|pairs| {
                pairs
                    .into_iter()
                    .next()
                    .map(|(key, value)| (Key::from_bytes(key), value))
            })
    }

    fn snapshot_first(
        &mut self,
        start: &Key,
        upper_bound: &Key,
    ) -> Result<Option<(Key, Vec<u8>)>, StorageError> {
        self.check_usable()?;
        tidb_kv::storage::note_storage_op(|ops| ops.scans += 1);
        self.snapshot
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .scan_committed(start, upper_bound, Some(1))
            .map(|pairs| {
                pairs
                    .into_iter()
                    .next()
                    .map(|(key, value)| (Key::from_bytes(key), value))
            })
    }

    fn snapshot_reader(&self) -> Option<Box<dyn TableStorage>> {
        Some(Box::new(self.snapshot_only()))
    }

    fn mem_buffer_snapshot(&self, ranges: &[(Key, Key)]) -> Option<Arc<MemBufferSnapshot>> {
        Some(Arc::new(self.buffer.snapshot_of(ranges)))
    }

    fn start_ts(&self) -> u64 {
        self.snapshot
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .start_ts()
    }

    fn kv_storage(&self) -> Option<Arc<dyn tidb_kv::storage::KvStorage>> {
        self.kv_storage.clone()
    }

    fn with_cache_table_snapshot(
        &self,
        cache: Arc<tidb_kv::mem_buffer::MemBufferSnapshot>,
    ) -> Option<Box<dyn TableStorage>> {
        Some(Box::new(ClusterTableStorage::with_cache_table_snapshot(self, cache)))
    }

    /// A truncated handle has no coprocessor: its reads fall to `iter`,
    /// which refuses the handle.
    fn client(&self) -> Option<Arc<dyn tidb_txnkv::Client>> {
        self.client.clone().filter(|_| !self.truncated)
    }

    fn mpp_client(&self) -> Option<Arc<dyn tidb_txnkv::MppClient>> {
        self.mpp_client.clone()
    }

    fn key_count(&self) -> usize {
        self.buffer.len()
    }

    fn clear(&mut self) {
        self.truncated = true;
    }

    fn clone_box(&self) -> Box<dyn TableStorage> {
        Box::new(self.clone())
    }

    fn snapshot_reader_at(&self, snapshot: Box<dyn ClusterSnapshot>) -> Option<Box<dyn TableStorage>> {
        let mut slot = SwappableSnapshot::new();
        drop(slot.bind(snapshot));
        Some(Box::new(Self {
            buffer: MutationBuffer::new(),
            snapshot: Arc::new(Mutex::new(slot)) as Arc<Mutex<dyn ClusterSnapshot>>,
            read_view_slot: None,
            ..self.clone()
        }))
    }

    fn statement_read_view(&self) -> Option<Box<dyn TableStorage>> {
        let slot = self.read_view_slot.as_ref()?;
        if !slot.lock().unwrap_or_else(std::sync::PoisonError::into_inner).is_bound() {
            return None;
        }
        Some(Box::new(Self {
            snapshot: Arc::clone(slot) as Arc<Mutex<dyn ClusterSnapshot>>,
            read_view_slot: None,
            ..self.clone()
        }))
    }
}

/// How many snapshot pairs one refill asks the cluster for.
///
/// It is the transport's own page size (`SCAN_PAGE_LIMIT` in the coordinator),
/// so a batch is one round trip rather than a fraction or a multiple of one.
const SNAPSHOT_BATCH: usize = 256;

/// A forward cursor over one range, merging the snapshot with the session's
/// staged writes as it goes -- Go's `unionIter` over `kv.Iterator`.
///
/// Both halves are pulled, not materialized:
///
/// * the snapshot is read one [`SNAPSHOT_BATCH`] at a time, each refill
///   starting at the key just past the last one served, so a consumer that
///   stops after one row (a `LIMIT 1`) leaves every later batch unread. This
///   is what makes an early-stopping cursor cost what it reads instead of what
///   its range holds.
/// * the staged half is the transaction's own uncommitted writes for this
///   range, taken from the session's `BTreeMap` once at open. That copy is
///   deliberate and is not the eager read this shape exists to avoid: it is
///   process-local memory bounded by what this transaction itself wrote, and
///   borrowing it lazily instead would mean holding the session's buffer lock
///   for the whole lifetime of the cursor -- including across the cluster
///   round trips above, and against the same statement's own writes.
///
/// The merge is the linear walk it always was: the staged entry wins a tie (it
/// is the transaction's newer write) and a tombstone drops the key entirely,
/// so a staged row still shadows, inserts and deletes at exactly its position
/// in key order.
#[derive(Debug)]
struct MergedIterator {
    snapshot: Arc<Mutex<dyn ClusterSnapshot>>,
    /// Where the next refill starts, or `None` once the snapshot half of the
    /// range is drained.
    cursor: Option<Key>,
    end: Key,
    batch: SnapshotPairs,
    batch_position: usize,
    staged: Vec<(Key, Option<Vec<u8>>)>,
    staged_position: usize,
    /// Snapshot pairs emitted or shadowed by a staged write so far: the keys
    /// a coprocessor scan of the same range would have processed.
    snapshot_consumed: u64,
    /// The pair `key`/`value` report, which the seam hands out as borrows.
    current: Option<(Key, Vec<u8>)>,
    empty_key: Key,
}

impl MergedIterator {
    /// Opens the cursor on the first merged pair of `[start, end)`, reading
    /// one snapshot batch to find it.
    fn open(
        snapshot: Arc<Mutex<dyn ClusterSnapshot>>,
        start: Key,
        end: Key,
        staged: Vec<(Key, Option<Vec<u8>>)>,
    ) -> Result<Self, StorageError> {
        let empty = end <= start;
        let mut iterator = MergedIterator {
            snapshot,
            cursor: (!empty).then_some(start),
            end,
            batch: Vec::new(),
            batch_position: 0,
            staged: if empty { Vec::new() } else { staged },
            staged_position: 0,
            snapshot_consumed: 0,
            current: None,
            empty_key: Key::default(),
        };
        iterator.advance()?;
        Ok(iterator)
    }

    /// Reads the next snapshot batch when the current one is spent.
    fn refill(&mut self) -> Result<(), StorageError> {
        if self.batch_position < self.batch.len() {
            return Ok(());
        }
        let Some(start) = self.cursor.take() else {
            return Ok(());
        };
        if start >= self.end {
            return Ok(());
        }
        let pairs = self
            .snapshot
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .scan(&start, &self.end, Some(SNAPSHOT_BATCH))?;
        // A short batch is the end of the range; a full one may not be, so the
        // next refill resumes at the smallest key this batch cannot have
        // covered.
        if pairs.len() >= SNAPSHOT_BATCH {
            if let Some((last, _)) = pairs.last() {
                let mut next = last.clone();
                next.push(0);
                self.cursor = Some(Key::from_bytes(next));
            }
        }
        self.batch = pairs;
        self.batch_position = 0;
        Ok(())
    }

    /// Produces the next merged pair, or `None` at the end of the range.
    fn advance(&mut self) -> Result<(), StorageError> {
        loop {
            self.refill()?;
            let snapshot_head = self.batch.get(self.batch_position).map(|(key, _)| key);
            let staged_head = self.staged.get(self.staged_position).map(|(key, _)| key);
            let order = match (snapshot_head, staged_head) {
                (None, None) => {
                    self.current = None;
                    return Ok(());
                }
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (Some(snapshot_key), Some(staged_key)) => {
                    snapshot_key.as_slice().cmp(staged_key.as_bytes())
                }
            };
            if order != std::cmp::Ordering::Greater {
                let (key, value) = self.batch[self.batch_position].clone();
                self.batch_position += 1;
                self.snapshot_consumed += 1;
                if order == std::cmp::Ordering::Less {
                    self.current = Some((Key::from_bytes(key), value));
                    return Ok(());
                }
                // Equal: the transaction's own write replaces this key.
            }
            let (key, value) = self.staged[self.staged_position].clone();
            self.staged_position += 1;
            if let Some(value) = value {
                self.current = Some((key, value));
                return Ok(());
            }
            // A tombstone yields nothing; keep walking.
        }
    }
}

impl StorageIterator for MergedIterator {
    fn valid(&self) -> bool {
        self.current.is_some()
    }

    fn key(&self) -> &Key {
        let key = self
            .current
            .as_ref()
            .map_or(&self.empty_key, |(key, _)| key);
        key
    }

    fn value(&self) -> &[u8] {
        self.current
            .as_ref()
            .map_or(&[][..], |(_, value)| value.as_slice())
    }

    fn next(&mut self) -> Result<(), StorageError> {
        if !self.valid() {
            return Err(StorageError::InvalidIterator);
        }
        self.advance()
    }

    fn snapshot_entries_consumed(&self) -> Option<u64> {
        Some(self.snapshot_consumed)
    }

    fn close(&mut self) {
        self.current = None;
        self.cursor = None;
        self.batch = Vec::new();
        self.batch_position = 0;
        self.staged_position = self.staged.len();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster_storage_test_util::*;

    #[test]
    fn statement_locks_inspect_native_writes_even_when_values_are_equal() {
        let buffer = MutationBuffer::new();
        let key = Key::from_bytes(b"meta-key".to_vec());
        buffer.set(key.clone(), b"value".to_vec()).unwrap();
        let statement = buffer.checkpoint();
        buffer.set(key.clone(), b"value".to_vec()).unwrap();
        assert_eq!(
            buffer.pessimistic_keys_since(statement),
            vec![key.into_bytes()]
        );
    }

    #[test]
    fn statement_lock_selection_preserves_native_flags() {
        use tikv_client::kv::{apply_flags_ops, FlagsOp, KeyFlags};
        let key = tidb_tablecodec::table_key::encode_index_seek_key(1, 1, b"index-value");
        let plain = KeyFlags::default();
        let forced = apply_flags_ops(plain, &[FlagsOp::SetNeedLocked]);
        let presumed = apply_flags_ops(plain, &[FlagsOp::SetPresumeKeyNotExists]);
        let deferred = apply_flags_ops(presumed, &[FlagsOp::SetNeedConstraintCheckInPrewrite]);
        assert!(!key_needs_pessimistic_lock(&key, b"0", plain));
        assert!(key_needs_pessimistic_lock(&key, b"0", forced));
        assert!(key_needs_pessimistic_lock(&key, b"", forced));
        assert!(key_needs_pessimistic_lock(&key, b"0", presumed));
        assert!(!key_needs_pessimistic_lock(&key, b"0", deferred));
        assert!(key_needs_pessimistic_lock(b"metadata", b"", deferred));
        assert!(key_needs_pessimistic_lock(
            &key,
            &1_i64.to_be_bytes(),
            plain
        ));
    }

    #[test]
    fn native_buffer_limits_return_sql_errors_and_statement_rollback() {
        let buffer = MutationBuffer::new();
        buffer
            .state()
            .memdb
            .write(|native| native.set_entry_size_limit(10, 16));
        let oversized = buffer.set(key(b"123456"), b"12345".to_vec()).unwrap_err();
        assert!(matches!(oversized, StorageError::Sql(ref error)
            if error.code == tidb_txnkv::MysqlErrorCode::EntryTooLarge.as_u16()));
        assert!(buffer.is_empty());
        buffer.set(key(b"a"), b"1234567".to_vec()).unwrap();
        let checkpoint = buffer.checkpoint();
        buffer.set(key(b"b"), b"1234567".to_vec()).unwrap();
        let oversized = buffer.set(key(b"c"), b"1".to_vec()).unwrap_err();
        assert!(matches!(oversized, StorageError::Sql(ref error)
            if error.code == tidb_txnkv::MysqlErrorCode::TxnTooLarge.as_u16()));
        buffer.restore(checkpoint);
        assert_eq!(buffer.len(), 1);
        assert_eq!(buffer.get(&key(b"a")), Some(Some(b"1234567".to_vec())));
        assert_eq!(buffer.get(&key(b"b")), None);
        assert_eq!(buffer.get(&key(b"c")), None);
    }

    fn adopt_into(
        native: &Arc<Mutex<tikv_client::transaction::unionstore::MemDb>>,
    ) -> impl FnOnce(tikv_client::transaction::unionstore::MemDb) -> bool + '_ {
        move |local| {
            let mut native = native.lock().unwrap();
            if let Some(local) = adopt_pending_writes(&native, local) {
                *native = local;
            }
            true
        }
    }

    #[test]
    fn owned_batch_borrows_the_native_buffer_once_and_keeps_statement_rollback() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let buffer = MutationBuffer::new();
        let native = Arc::new(Mutex::new(
            tikv_client::transaction::unionstore::MemDb::default(),
        ));
        let accesses = Arc::new(AtomicUsize::new(0));
        buffer.bind_native(42, {
            let native = Arc::clone(&native);
            let accesses = Arc::clone(&accesses);
            Arc::new(move |visit| {
                accesses.fetch_add(1, Ordering::Relaxed);
                visit(&native.lock().unwrap());
                true
            })
        }, adopt_into(&native));
        let checkpoint = buffer.checkpoint();
        accesses.store(0, Ordering::Relaxed);
        buffer
            .stage_owned_batch([
                (
                    key(b"a"),
                    Some(b"value".to_vec()),
                    true,
                    tidb_txnkv::AssertionOp::AssertNotExist,
                ),
                (key(b"b"), None, false, tidb_txnkv::AssertionOp::AssertNone),
            ])
            .unwrap();
        assert_eq!(accesses.load(Ordering::Relaxed), 1);
        assert_eq!(buffer.write_details(), (7, 2));
        assert_eq!(buffer.get(&key(b"a")), Some(Some(b"value".to_vec())));
        assert_eq!(buffer.get(&key(b"b")), Some(None));
        assert!(native
            .lock()
            .unwrap()
            .get_flags_readonly(b"a")
            .unwrap()
            .has_presume_key_not_exists());
        buffer.restore(checkpoint);
        assert!(buffer.get(&key(b"a")).is_none());
        assert!(buffer.get(&key(b"b")).is_none());
    }

    #[test]
    fn binding_an_empty_sql_handle_preserves_native_lock_metadata() {
        use tikv_client::kv::FlagsOp;
        let buffer = MutationBuffer::new();
        let native = Arc::new(Mutex::new(
            tikv_client::transaction::unionstore::MemDb::default(),
        ));
        native.lock().unwrap().update_flags(
            b"locked",
            &[FlagsOp::SetKeyLocked, FlagsOp::SetAssertUnknown],
        );
        buffer.bind_native(42, {
            let native = native.clone();
            Arc::new(move |visit| {
                visit(&native.lock().unwrap());
                true
            })
        }, adopt_into(&native));
        buffer.set(key(b"locked"), b"value".to_vec()).unwrap();
        let native = native.lock().unwrap();
        let flags = native.get_flags_readonly(b"locked").unwrap();
        assert!(flags.has_locked());
        assert!(flags.has_assert_unknown());
        assert_eq!(native.get_readonly(b"locked").unwrap(), b"value");
    }

    #[test]
    fn rollback_after_the_native_transaction_finished_detaches_the_buffer() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let buffer = MutationBuffer::new();
        let native = Arc::new(Mutex::new(
            tikv_client::transaction::unionstore::MemDb::default(),
        ));
        let finished = Arc::new(AtomicBool::new(false));
        buffer.bind_native(42, {
            let native = native.clone();
            let finished = finished.clone();
            Arc::new(move |visit| {
                if finished.load(Ordering::SeqCst) {
                    return false;
                }
                visit(&native.lock().unwrap());
                true
            })
        }, adopt_into(&native));
        let checkpoint = buffer.checkpoint();
        buffer.set(key(b"k"), b"v".to_vec()).unwrap();

        // A terminal lock failure ends the transaction before the statement
        // rolls its writes back.
        finished.store(true, Ordering::SeqCst);
        buffer.restore(checkpoint);
        buffer.release(checkpoint);

        // The buffer is free for the next transaction.
        let next = Arc::new(Mutex::new(
            tikv_client::transaction::unionstore::MemDb::default(),
        ));
        buffer.bind_native(43, {
            let next = next.clone();
            Arc::new(move |visit| {
                visit(&next.lock().unwrap());
                true
            })
        }, adopt_into(&next));
        buffer.set(key(b"k2"), b"v2".to_vec()).unwrap();
        assert_eq!(next.lock().unwrap().get_readonly(b"k2").unwrap(), b"v2");
    }

    #[test]
    fn bound_buffer_cannot_move_to_another_transaction() {
        let buffer = MutationBuffer::new();
        let native = Arc::new(Mutex::new(
            tikv_client::transaction::unionstore::MemDb::default(),
        ));
        let access: NativeMemBufferAccess = {
            let native = native.clone();
            Arc::new(move |visit| {
                visit(&native.lock().unwrap());
                true
            })
        };
        buffer.bind_native(42, access.clone(), adopt_into(&native));
        buffer.set(key(b"a"), b"value".to_vec()).unwrap();
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            buffer.take_native_buffer();
        }))
        .is_err());
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            buffer.bind_native(43, access, adopt_into(&native));
        }))
        .is_err());
        assert_eq!(buffer.native_owner(), Some(42));
        assert_eq!(native.lock().unwrap().get_readonly(b"a").unwrap(), b"value");
    }

    #[test]
    fn ended_native_owner_requires_transaction_reset_before_reuse() {
        let buffer = MutationBuffer::new();
        let native = Arc::new(Mutex::new(Some(
            tikv_client::transaction::unionstore::MemDb::default(),
        )));
        buffer.bind_native(42, {
            let native = native.clone();
            Arc::new(move |visit| {
                if let Some(native) = native.lock().unwrap().as_mut() {
                    visit(native);
                    true
                } else {
                    false
                }
            })
        }, |local| {
            let mut native = native.lock().unwrap();
            let native = native.as_mut().expect("open native transaction");
            if let Some(local) = adopt_pending_writes(native, local) {
                *native = local;
            }
            true
        });
        native.lock().unwrap().take();
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            buffer.is_empty();
        }))
        .is_err());
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            buffer.set(key(b"lost"), b"value".to_vec()).unwrap();
        }))
        .is_err());
        buffer.reset();
        assert_eq!(buffer.native_owner(), None);
        assert!(buffer.is_empty());
        buffer.set(key(b"next"), b"value".to_vec()).unwrap();
        assert_eq!(
            buffer.take_native_buffer().get_readonly(b"next").unwrap(),
            b"value"
        );
    }

    #[test]
    fn completed_statement_scopes_release_without_losing_outer_savepoints() {
        let buffer = MutationBuffer::new();
        let key = Key::from_bytes(b"key".to_vec());
        buffer.set(key.clone(), b"old".to_vec()).unwrap();
        let savepoint = buffer.checkpoint();
        for _ in 0..64 {
            let statement = buffer.checkpoint();
            buffer.set(key.clone(), b"new".to_vec()).unwrap();
            buffer.release(statement);
            assert_eq!(buffer.state().memdb.stages().len(), 1);
        }
        buffer.restore(savepoint);
        assert_eq!(buffer.get(&key), Some(Some(b"old".to_vec())));
        buffer.release(savepoint);
        assert!(buffer.state().memdb.stages().is_empty());
        assert!(buffer.state().changes.is_empty());
    }

    #[test]
    fn get_local_reads_only_the_staged_writes() {
        let (mut store, snapshot, _buffer) = storage(&[(b"a", b"snap")]);
        // A key only the SNAPSHOT holds is not local: Go `GetLocal` answers
        // `ErrNotExist` without touching the cluster.
        assert_eq!(store.get_local(&key(b"a")), Err(StorageError::NotFound));
        assert!(snapshot.lock().unwrap().gets.is_empty());
        // A staged value is the local answer, whatever the snapshot holds.
        store.set(key(b"a"), b"mine".to_vec()).unwrap();
        assert_eq!(store.get_local(&key(b"a")).unwrap(), b"mine".to_vec());
        assert!(snapshot.lock().unwrap().gets.is_empty());
        // A staged tombstone reads back EMPTY, not missing -- Go's
        // `GetLocal` returning a zero-length value for a delete.
        store.delete(key(b"a")).unwrap();
        assert_eq!(store.get_local(&key(b"a")).unwrap(), Vec::<u8>::new());
    }

    #[test]
    fn presumption_marks_follow_the_buffer_lifecycle() {
        let buffer = MutationBuffer::new();
        let first = key(b"k1");
        let second = key(b"k2");
        buffer.mark_presume_key_not_exists(&first);
        buffer.set(first.clone(), b"v1".to_vec()).unwrap();
        // The statement's savepoint: the mark and its write are both in.
        let savepoint = buffer.checkpoint();
        assert!(buffer
            .presume_not_exists_keys()
            .contains(&first.as_bytes().to_vec()));
        // Go `extractKeyExistsErr` on a key that is no table key.
        assert_eq!(
            buffer.duplicate_key_hint_for(first.as_bytes()),
            DuplicateKeyHint {
                value: "6b31".to_owned(),
                key: "UNKNOWN".to_owned(),
            }
        );
        // A second statement inserts another presumed-absent row ...
        buffer.mark_presume_key_not_exists(&second);
        buffer.set(second.clone(), b"v2".to_vec()).unwrap();
        assert_eq!(
            buffer.presume_not_exists_since(savepoint),
            BTreeSet::from([second.as_bytes().to_vec()]),
            "earlier INSERT commit flags are not new statement assertions"
        );
        // ... which then FAILS and rolls back to the savepoint: the withdrawn
        // write takes its presumption with it, while the earlier statement's
        // mark -- on a key the restored image still stages -- survives.
        buffer.restore(savepoint);
        assert!(buffer.presume_not_exists_since(savepoint).is_empty());
        assert_eq!(buffer.take_presume_not_exists(), {
            let mut set = std::collections::BTreeSet::new();
            set.insert(first.clone());
            set
        });
        // A drained mark does not survive publication: COMMIT consumes the
        // set once, whatever the outcome it reports.
        assert!(buffer.take_presume_not_exists().is_empty());
        // And ending the transaction empties the buffer and every remaining
        // presumption with it.
        buffer.mark_presume_key_not_exists(&second);
        buffer.reset();
        assert!(buffer.take_presume_not_exists().is_empty());
    }

    #[test]
    fn get_reads_the_buffer_before_the_snapshot() {
        let (mut store, snapshot, buffer) = storage(&[(b"a", b"snap")]);
        // A key the transaction never touched falls through to the snapshot.
        assert_eq!(store.get(&key(b"a")).unwrap(), b"snap".to_vec());
        assert_eq!(snapshot.lock().unwrap().gets, vec![b"a".to_vec()]);
        // Its own write shadows the snapshot, without asking the cluster.
        store.set(key(b"a"), b"mine".to_vec()).unwrap();
        assert_eq!(store.get(&key(b"a")).unwrap(), b"mine".to_vec());
        assert_eq!(snapshot.lock().unwrap().gets.len(), 1);
        // A staged delete hides the snapshot's value, also without a read.
        store.delete(key(b"a")).unwrap();
        assert_eq!(store.get(&key(b"a")), Err(StorageError::NotFound));
        assert_eq!(snapshot.lock().unwrap().gets.len(), 1);
        assert_eq!(buffer.get(&key(b"a")), Some(None));
        // A key in neither is missing, and nothing was committed.
        assert_eq!(store.get(&key(b"zz")), Err(StorageError::NotFound));
        assert!(snapshot.lock().unwrap().data.contains_key(b"a".as_slice()));
    }

    #[test]
    fn with_value_borrows_staged_bytes_and_preserves_snapshot_fallback() {
        use tidb_kv::storage::capture_storage_ops;

        let (mut store, snapshot, _) = storage(&[(b"a", b"snap")]);
        let key = key(b"a");
        store
            .with_value(Cow::Borrowed(key.as_bytes()), &mut |value| {
                assert!(matches!(&value, Cow::Owned(_)));
                assert_eq!(value.as_ref(), b"snap");
            })
            .unwrap();
        store.set(key.clone(), b"mine".to_vec()).unwrap();
        let (result, ops) = capture_storage_ops(|| {
            store.with_value(Cow::Borrowed(key.as_bytes()), &mut |value| {
                assert!(matches!(&value, Cow::Borrowed(_)));
                assert_eq!(value.as_ref(), b"mine");
            })
        });
        result.unwrap();
        assert_eq!(ops.gets, 1);
        store.delete(key.clone()).unwrap();
        assert_eq!(
            store.with_value(Cow::Borrowed(key.as_bytes()), &mut |_| {
                panic!("tombstone reached the consumer")
            }),
            Err(StorageError::NotFound)
        );
        assert_eq!(snapshot.lock().unwrap().gets, [b"a".to_vec()]);
    }

    #[test]
    fn iter_merges_staged_writes_into_the_snapshot_order() {
        let (mut store, snapshot, _) = storage(&[(b"a", b"1"), (b"c", b"3"), (b"e", b"5")]);
        store.set(key(b"b"), b"2".to_vec()).unwrap();
        store.set(key(b"c"), b"3-new".to_vec()).unwrap();
        store.delete(key(b"e")).unwrap();
        store.set(key(b"z"), b"26".to_vec()).unwrap();
        let mut iterator = store.iter(Some(&key(b"a")), Some(&key(b"f"))).unwrap();
        let mut seen = Vec::new();
        while iterator.valid() {
            seen.push((
                iterator.key().as_bytes().to_vec(),
                iterator.value().to_vec(),
            ));
            iterator.next().unwrap();
        }
        iterator.close();
        assert_eq!(
            seen,
            vec![
                (b"a".to_vec(), b"1".to_vec()),
                (b"b".to_vec(), b"2".to_vec()),
                (b"c".to_vec(), b"3-new".to_vec()),
            ]
        );
        // The scan asked the cluster for exactly the caller's range; the key
        // staged outside it never entered the merge.
        assert_eq!(
            snapshot.lock().unwrap().scans,
            vec![(b"a".to_vec(), b"f".to_vec())]
        );
        // An exhausted cursor reports the source's iterator error.
        assert_eq!(iterator.next(), Err(StorageError::InvalidIterator));
    }

    #[test]
    fn clones_share_the_session_buffer_and_snapshot() {
        let (mut store, _, buffer) = storage(&[(b"a", b"1")]);
        let mut other = store.clone_box();
        other.set(key(b"b"), b"2".to_vec()).unwrap();
        // One session, one buffer: a write through one table handle is visible
        // through another, exactly as two `table.Table` handles of one Go
        // transaction see one `MemBuffer`.
        assert_eq!(store.get(&key(b"b")).unwrap(), b"2".to_vec());
        assert_eq!(buffer.snapshot().len(), 1);
        assert_eq!(buffer.len(), 1);
        assert_eq!(store.key_count(), 1);
        buffer.reset();
        assert!(buffer.is_empty());
        assert_eq!(store.get(&key(b"b")), Err(StorageError::NotFound));
    }

    #[test]
    fn transferring_the_native_buffer_keeps_tombstones_and_assertions() {
        let buffer = MutationBuffer::new();
        buffer.set(key(b"b"), b"value".to_vec()).unwrap();
        buffer
            .stage_owned_batch([
                (
                    key(b"a"),
                    Some(b"insert".to_vec()),
                    true,
                    tidb_txnkv::AssertionOp::AssertUnknown,
                ),
                (key(b"a"), None, false, tidb_txnkv::AssertionOp::AssertNone),
            ])
            .unwrap();
        let native = buffer.take_native_buffer();
        assert_eq!(native.get_readonly(b"b").unwrap(), b"value");
        assert!(native.get_readonly(b"a").unwrap().is_empty());
        let flags = native.get_flags_readonly(b"a").unwrap();
        assert!(flags.has_presume_key_not_exists());
        assert!(flags.has_assert_unknown());
        assert!(buffer.is_empty());
    }

    #[test]
    fn retryable_snapshot_failures_reach_the_caller() {
        let (mut store, snapshot, _) = storage(&[(b"a", b"1")]);
        snapshot.lock().unwrap().fail_with =
            Some(StorageError::Retryable("region epoch is stale".to_owned()));
        assert_eq!(
            store.get(&key(b"a")),
            Err(StorageError::Retryable("region epoch is stale".to_owned()))
        );
        assert!(matches!(
            store.iter(Some(&key(b"a")), Some(&key(b"b"))),
            Err(StorageError::Retryable(_))
        ));
    }

    #[test]
    fn restore_puts_the_buffer_back_where_a_statement_found_it() {
        let buffer = MutationBuffer::new();
        buffer.set(key(b"a"), b"1".to_vec()).unwrap();
        let savepoint = buffer.checkpoint();
        // A statement writes, deletes, and overwrites; restoring undoes all
        // three and leaves the earlier write exactly as it was.
        buffer.set(key(b"b"), b"2".to_vec()).unwrap();
        buffer.delete(key(b"a")).unwrap();
        buffer.restore(savepoint);
        assert_eq!(buffer.get(&key(b"a")), Some(Some(b"1".to_vec())));
        assert_eq!(buffer.get(&key(b"b")), None);
        assert_eq!(buffer.len(), 1);
    }

    #[test]
    fn a_rebound_slot_serves_the_new_statements_snapshot() {
        let slot = Arc::new(Mutex::new(SwappableSnapshot::new()));
        let handle: Arc<Mutex<dyn ClusterSnapshot>> = Arc::clone(&slot) as _;
        let mut store = ClusterTableStorage::new(MutationBuffer::new(), handle);
        // An unbound slot is a loud error, never an empty table.
        assert!(matches!(
            store.get(&key(b"a")),
            Err(StorageError::Backend(_))
        ));

        let first = MockSnapshot {
            data: [(b"a".to_vec(), b"first".to_vec())].into_iter().collect(),
            ..MockSnapshot::default()
        };
        assert!(slot.lock().unwrap().bind(Box::new(first)).is_none());
        assert_eq!(store.get(&key(b"a")).unwrap(), b"first".to_vec());

        // The next statement's snapshot replaces it without touching the
        // table, which is the whole point of the slot.
        let previous = slot
            .lock()
            .unwrap()
            .bind(Box::new(MockSnapshot {
                data: [(b"a".to_vec(), b"second".to_vec())].into_iter().collect(),
                ..MockSnapshot::default()
            }))
            .expect("the first snapshot is still bound");
        drop(previous);
        assert_eq!(store.get(&key(b"a")).unwrap(), b"second".to_vec());

        assert!(slot.lock().unwrap().unbind().is_some());
        assert!(!slot.lock().unwrap().is_bound());
        assert!(matches!(
            store.get(&key(b"a")),
            Err(StorageError::Backend(_))
        ));
    }

    #[test]
    fn unbounded_and_truncating_operations_are_refused() {
        let (mut store, _, _) = storage(&[(b"a", b"1")]);
        assert!(matches!(
            store.iter(Some(&key(b"a")), None),
            Err(StorageError::Backend(_))
        ));
        // An empty or inverted range yields nothing rather than a cluster scan.
        let iterator = store.iter(Some(&key(b"b")), Some(&key(b"b"))).unwrap();
        assert!(!iterator.valid());
        // TRUNCATE has no cluster meaning here, so the handle refuses to keep
        // serving rather than silently reporting an empty table.
        store.clear();
        assert!(matches!(
            store.get(&key(b"a")),
            Err(StorageError::Backend(_))
        ));
        assert!(matches!(
            store.set(key(b"a"), Vec::new()),
            Err(StorageError::Backend(_))
        ));
    }

    /// A TRUNCATE names ONE table, so its refusal must not reach the OTHER
    /// tables of the same session -- which share this storage's buffer and
    /// snapshot by design. Go's TRUNCATE swaps the truncated table for a
    /// fresh one and the connection carries on; captured from TiDB, a query
    /// on a different table right after `TRUNCATE TABLE ai` answers normally.
    #[test]
    fn truncating_one_table_leaves_the_sessions_other_tables_usable() {
        let (mut truncated, _snapshot, buffer) = storage(&[(b"a", b"1")]);
        // The second table of the same session: same buffer, same snapshot.
        let mut other = truncated.clone();
        truncated.clear();
        assert!(
            matches!(truncated.get(&key(b"a")), Err(StorageError::Backend(_))),
            "the truncated handle stays refused"
        );
        assert_eq!(
            other.get(&key(b"a")).unwrap(),
            b"1".to_vec(),
            "a sibling table of the same session still reads"
        );
        other.set(key(b"b"), b"2".to_vec()).unwrap();
        assert_eq!(buffer.len(), 1, "and still stages into the session buffer");
    }

    /// A key wide enough that byte order and numeric order agree.
    fn row_key(index: usize) -> Vec<u8> {
        format!("row{index:06}").into_bytes()
    }

    /// A storage over `rows` snapshot rows, with every tenth row also staged
    /// (a newer value) and every hundredth staged as a tombstone.
    fn large_storage(
        rows: usize,
    ) -> (
        ClusterTableStorage,
        Arc<Mutex<MockSnapshot>>,
        MutationBuffer,
    ) {
        let snapshot = Arc::new(Mutex::new(MockSnapshot {
            data: (0..rows)
                .map(|index| (row_key(index), format!("snap{index}").into_bytes()))
                .collect(),
            ..MockSnapshot::default()
        }));
        let buffer = MutationBuffer::new();
        for index in (0..rows).step_by(10) {
            if index % 100 == 0 {
                buffer.delete(Key::from_bytes(row_key(index))).unwrap();
            } else {
                buffer
                    .set(
                        Key::from_bytes(row_key(index)),
                        format!("mine{index}").into_bytes(),
                    )
                    .unwrap();
            }
        }
        let handle: Arc<Mutex<dyn ClusterSnapshot>> = Arc::clone(&snapshot) as _;
        (
            ClusterTableStorage::new(buffer.clone(), handle),
            snapshot,
            buffer,
        )
    }

    /// A cursor the caller stops after one row must cost one batch, not the
    /// range. This is the `LIMIT 1` over a big table: while `iter` merged the
    /// whole range at open, all 10_000 rows crossed the seam before the first
    /// was returned, and dropping the cursor saved nothing -- the reading was
    /// already done.
    #[test]
    fn a_cursor_dropped_after_one_row_reads_one_batch_not_the_range() {
        let rows = 10_000;
        let (mut store, snapshot, _buffer) = large_storage(rows);
        let start = key(b"row");
        let end = key(b"rox");
        {
            let iterator = store.iter(Some(&start), Some(&end)).unwrap();
            assert!(iterator.valid());
            // row000000 is staged as a tombstone, so the first merged row is
            // the snapshot's row000001: the merge is live, not skipped.
            assert_eq!(iterator.key().as_bytes(), row_key(1).as_slice());
            assert_eq!(iterator.value(), b"snap1");
            // The caller has its one row and abandons the cursor.
        }
        let read = snapshot.lock().unwrap().rows_read;
        assert!(
            read <= SNAPSHOT_BATCH,
            "a LIMIT 1 read {read} rows of {rows}; one batch of {SNAPSHOT_BATCH} is the budget"
        );
    }

    /// The bounded one-row primitive must retain the staged/snapshot merge.
    /// In particular, a staged tombstone at the range start exposes the next
    /// snapshot row instead of recursing through the trait override.
    #[test]
    fn first_row_with_staged_prefix_uses_the_merged_iterator() {
        let (mut store, _snapshot, _buffer) = large_storage(100);
        let start = key(b"row");
        let end = key(b"rox");

        let first = store.first(Some(&start), Some(&end)).unwrap().unwrap();
        assert_eq!(first.0.as_bytes(), row_key(1).as_slice());
        assert_eq!(first.1, b"snap1");
    }

    /// The batched merge must answer exactly what a one-shot merge did,
    /// including at a batch boundary: a staged insert that lands at the seam
    /// between two batches has no snapshot row to be compared against until
    /// the next batch has been pulled.
    #[test]
    fn batched_reading_yields_the_same_rows_as_one_shot_reading() {
        let rows = 1_000;
        let (mut store, snapshot, _buffer) = large_storage(rows);
        store
            .set(key(b"row000255a"), b"inserted-at-the-seam".to_vec())
            .unwrap();
        store
            .set(key(b"row000512a"), b"inserted-past-a-seam".to_vec())
            .unwrap();
        let mut expected: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for index in 0..rows {
            if index % 100 == 0 {
                // A staged tombstone hides the snapshot's row entirely.
            } else if index % 10 == 0 {
                expected.push((row_key(index), format!("mine{index}").into_bytes()));
            } else {
                expected.push((row_key(index), format!("snap{index}").into_bytes()));
            }
            if index == 255 {
                expected.push((b"row000255a".to_vec(), b"inserted-at-the-seam".to_vec()));
            }
            if index == 512 {
                expected.push((b"row000512a".to_vec(), b"inserted-past-a-seam".to_vec()));
            }
        }
        let mut seen: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut iterator = store.iter(Some(&key(b"row")), Some(&key(b"rox"))).unwrap();
        while iterator.valid() {
            seen.push((
                iterator.key().as_bytes().to_vec(),
                iterator.value().to_vec(),
            ));
            iterator.next().unwrap();
        }
        assert_eq!(seen, expected);
        assert!(
            snapshot.lock().unwrap().scans.len() > 1,
            "a 1000-row range is more than one batch, so it took more than one scan"
        );
    }
}
