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

//! The key/value interface used by the table layer's `TableCommon`.
//!
//! [`TableStorage`] erases the associated iterator and error types of Go's
//! `kv.Retriever`/`kv.Mutator` counterparts so table metadata and executors do
//! not need a backend type parameter. Table operations own row encoding,
//! index maintenance and constraint policy; storage owns byte-level access.
//!
//! [`MemTableStorage`] holds the in-process image. Clones share an immutable
//! image until a write detaches it. the executor's `ClusterTableStorage`
//! uses the session's snapshot and staged transaction buffer; it is already
//! wired through the cluster catalog. Statement rollback, request policy and
//! retryable failures remain backend responsibilities.
//!
//! `key_count`, `clear` and `clone_box` support local table ownership and are
//! not additional Go KV operations. Their backend implementations define
//! their behavior; callers must not infer an exact TiKV row count or a
//! distributed TRUNCATE operation from the in-process implementation.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;

use crate::{
    GetOptions, Getter, Key, KvIterator, MemStorage, Mutator, Retriever,
};


/// Go `kv.Storage` as `kv.RunInNewTxn` reads through it.
pub trait KvStorage: Send + Sync + fmt::Debug {
    /// Go `kv.RunInNewTxn` of a read: `f` reads a new transaction's snapshot
    /// at the transaction's start ts.
    ///
    /// # Errors
    ///
    /// The transaction's or `f`'s error.
    fn run_in_new_txn(
        &self,
        f: &mut dyn FnMut(u64, &dyn TableStorage) -> Result<(), StorageError>,
    ) -> Result<(), StorageError>;

    /// Go `kv.RunInNewTxn(ctx, store, true, f)` of a write: each attempt is
    /// a new optimistic transaction, `f` reading its snapshot at its start
    /// ts and buffering its writes, which commit when `f` returns; a
    /// retryable failure starts another attempt (Go's backoff loop), under
    /// `source_type` (`kv.WithInternalSourceType`) and at `level`.
    ///
    /// # Errors
    ///
    /// `f`'s error, or the commit's.
    fn run_in_new_write_txn(
        &self,
        _source_type: &str,
        _level: crate::TxnWriteLevel,
        _f: &mut dyn FnMut(u64, &dyn TableStorage) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        Err(StorageError::Backend("this storage runs no new write transaction".to_owned()))
    }
}

/// A failure reported by a storage backend.
///
/// Kept typed through the table and SQL adapters so a diagnostic's text never
/// decides whether an operation is absent, retryable, or a SQL failure.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StorageError {
    /// A SQL error returned by the coprocessor, retained without string encoding.
    Sql(tidb_terror::MysqlError),
    /// Go `kv.ErrNotExist`: the key has no value.
    NotFound,
    /// Go's error with no TiDB identity: its text (Go `ToSQLError` makes it
    /// 1105 with that text).
    Backend(String),
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StorageError::Sql(error) => error.fmt(f),
            StorageError::NotFound => self.to_mysql_error().fmt(f),
            // Go passes a storage error up as it is: its text is its own.
            StorageError::Backend(message) => f.write_str(message),
        }
    }
}


impl StorageError {
    /// Go `ToSQLError`: an error with a TiDB identity keeps it (`kv.ErrNotExist`
    /// is 8021); any other is 1105 with its text.
    #[must_use]
    pub fn to_mysql_error(&self) -> tidb_terror::MysqlError {
        match self {
            StorageError::Sql(error) => error.clone(),
            StorageError::NotFound => tidb_terror::MysqlError::from_terror(&crate::ERR_NOT_EXIST),
            StorageError::Backend(message) => tidb_terror::MysqlError::unknown(message.clone()),
        }
    }
}

/// client-go's scanner `Next` past its end: `errors.New("scanner iterator is
/// invalid")` (`txnkv/txnsnapshot/scan.go`).
#[must_use]
pub fn scanner_iterator_invalid() -> StorageError {
    StorageError::Backend("scanner iterator is invalid".to_owned())
}

impl From<crate::MemStorageError> for StorageError {
    #[cold]
    fn from(error: crate::MemStorageError) -> Self {
        match error {
            crate::MemStorageError::NotFound => StorageError::NotFound,
            // client-go's memdb iterator `Next` past its end
            // (`internal/unionstore/art/art_iterator.go`).
            crate::MemStorageError::InvalidIterator => {
                StorageError::Backend("Art: iterator is finished".to_owned())
            }
        }
    }
}



/// A forward iterator over a storage range, with the error type erased.
///
/// This is [`KvIterator`] with `Error` pinned to [`StorageError`], which makes
/// it object-safe.
pub trait StorageIterator: Send {
    /// Whether the current position holds an entry (Go `Iterator.Valid`).
    fn valid(&self) -> bool;
    /// The key at the current position (Go `Iterator.Key`).
    fn key(&self) -> &Key;
    /// The value at the current position (Go `Iterator.Value`).
    fn value(&self) -> &[u8];
    /// Advances one entry (Go `Iterator.Next`).
    fn next(&mut self) -> Result<(), StorageError>;
    /// Releases the iterator (Go `Iterator.Close`).
    fn close(&mut self);
    /// How many of the store snapshot's entries this cursor has consumed so
    /// far, when it merges a transaction's staged writes over that snapshot
    /// (Go's `UnionScan` over a coprocessor reader). Only those entries are
    /// keys a coprocessor scan processes (`ScanDetail.ProcessedKeys`); a
    /// staged row is merged in TiDB. `None` for a cursor with no staged
    /// overlay, every entry of which is a snapshot entry.
    fn snapshot_entries_consumed(&self) -> Option<u64> {
        None
    }
}

impl<I> StorageIterator for I
where
    I: KvIterator + Send,
    StorageError: From<<I as KvIterator>::Error>,
{
    fn valid(&self) -> bool {
        KvIterator::valid(self)
    }

    fn key(&self) -> &Key {
        KvIterator::key(self)
    }

    fn value(&self) -> &[u8] {
        KvIterator::value(self)
    }

    fn next(&mut self) -> Result<(), StorageError> {
        KvIterator::next(self).map_err(StorageError::from)
    }

    fn close(&mut self) {
        KvIterator::close(self);
    }
}

/// A statement stage of a [`TableStorage`] (Go `kv.StagingHandle`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StagingHandle(pub usize);

/// The key/value backend a table's rows and index entries live in.
///
/// All four KV methods speak raw TiKV-format bytes: the caller encodes record
/// and index keys itself, exactly as Go's `tablecodec` does before handing
/// them to `kv.Retriever`/`kv.Mutator`. Nothing about row or index *layout*
/// belongs here.
/// Go `kv.Transaction` as `sctx.Txn()` hands it out: one handle the
/// session's statements and tables share, called through `&self` (Go calls
/// methods on the `txn` pointer). A backend's own state is the session
/// goroutine's, written in Go's plain way ([`tidb_hack::go_plain::GoPlain`])
/// or through the shared buffer and snapshot it forwards to.
pub trait TableStorage: fmt::Debug + Send + Sync {
    /// The bytes (keys plus values) this storage holds, for a backend that
    /// counts them. Go's `checkTempTableSize` reads the same figure from the
    /// transaction's membuffer; a backend that does not count answers 0.
    fn size_bytes(&self) -> u64 {
        0
    }

    /// Go `kv.Transaction.MayFlush`: a pipelined transaction's MemDB flushes
    /// when its thresholds say so; any other storage does nothing.
    ///
    /// # Errors
    ///
    /// The flush's failure.
    fn may_flush(&self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Go `kv.Transaction.IsPipelined`: the storage writes through a
    /// pipelined transaction's MemDB.
    fn is_pipelined(&self) -> bool {
        false
    }

    /// Installs immutable statement policy on the native snapshot, where available.
    fn set_snapshot_read_options(&self, _options: crate::SnapshotReadOptions) {}

    /// Go `snapshot.SetOption(kv.CollectRuntimeStats, nil)`: a reader's own
    /// statistics stop collecting; its other options stay.
    fn clear_snapshot_runtime_stats(&self) {}

    /// See `ClusterSnapshot::set_check_ts_in_write_stmt`.
    fn set_check_ts_in_write_stmt(&self, _check_ts: bool) {}

    /// See `ClusterSnapshot::stmt_for_update_ts`.
    ///
    /// # Errors
    ///
    /// The fresh timestamp could not be fetched.
    fn stmt_for_update_ts(&self) -> Result<u64, StorageError> {
        Ok(self.start_ts())
    }

    /// Go `TxnManager.GetStmtReadTS`: the statement's read timestamp, whose
    /// failure to arrive (a refused activation) is the statement's error.
    ///
    /// # Errors
    ///
    /// The transaction could not be activated.
    fn stmt_read_ts(&self) -> Result<u64, StorageError> {
        Ok(self.start_ts())
    }

    /// Go snapshot runtime command totals. In-process storage has no RPCs.
    fn point_rpc_counts(&self) -> (u64, u64) {
        (0, 0)
    }

    /// Reads one key, Go `kv.Retriever.Get`. Reports
    /// [`StorageError::NotFound`] when the key has no value, as Go returns
    /// `kv.ErrNotExist`.
    fn get(&self, key: &Key) -> Result<Vec<u8>, StorageError>;

    /// Reads one value and passes it to `consume` exactly once on success.
    /// The backend may lend its bytes under a read guard. The consumer must
    /// finish using them within the callback and must not reenter the backend.
    fn with_value(
        &self,
        key: Cow<'_, [u8]>,
        consume: &mut dyn FnMut(Cow<'_, [u8]>),
    ) -> Result<(), StorageError> {
        consume(Cow::Owned(self.get(&Key::from_bytes(key.into_owned()))?));
        Ok(())
    }

    /// Reads one key from the statement's OWN staged writes only -- Go
    /// `txn.GetMemBuffer().GetLocal`, the lazy insert duplicate check's read.
    /// `Ok(empty)` is a staged tombstone; [`StorageError::NotFound`] means the
    /// staged writes hold nothing for the key. A backend without a staged
    /// write half has nothing local to consult beyond its ordinary read, so
    /// this defaults to [`TableStorage::get`].
    fn get_local(&self, key: &Key) -> Result<Vec<u8>, StorageError> {
        self.get(key)
    }

    /// Go `MemBuffer.GetFlags`: the flags staged with `key`, if any. A backend
    /// that keeps no flags has none.
    fn get_flags(&self, key: &Key) -> Option<crate::KeyFlags> {
        let _ = key;
        None
    }

    /// Go `kv.Transaction.CacheTableInfo`: the table whose keys this write
    /// presumes absent, so a duplicate found later (at prewrite or a lock)
    /// is named from the key and the schema. A backend without a deferred
    /// check has nothing to name and ignores it.
    fn cache_table_info(&self, id: i64, info: &tidb_model::GoShared<tidb_model::TableInfo>) {
        let _ = (id, info);
    }

    /// Attaches the transaction's staged-write log for one table write, or
    /// detaches it with `None`. Go's membuffer remembers which keys a
    /// transaction wrote and which an INSERT presumed absent; a backend that
    /// writes through -- the in-process store inside a transaction -- keeps
    /// that record in the attached log, so COMMIT replays the written keys
    /// and, in an optimistic transaction, [`Self::get_local`] reads it and
    /// COMMIT checks the presumed keys. A backend with staged writes of its
    /// own ignores it.
    fn attach_txn_staging(&self, staging: Option<crate::staged_writes::TxnStaging>) {
        let _ = staging;
    }

    /// Reads several keys at one backend request boundary. Backends that do
    /// not have a native batch operation retain correctness through the
    /// point-read fallback; cluster storage overrides this with TiKV's
    /// transaction batch-get path.
    fn batch_get(&self, keys: &[Key]) -> Result<HashMap<Key, Vec<u8>>, StorageError> {
        let mut values = HashMap::with_capacity(keys.len());
        for key in keys {
            match self.get(key) {
                Ok(value) => {
                    values.insert(key.clone(), value);
                }
                Err(StorageError::NotFound) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(values)
    }

    /// Writes one key, Go `kv.Mutator.Set`.
    fn set(&self, key: Key, value: Vec<u8>) -> Result<(), StorageError>;

    /// Writes a value with the assertion selected by the table/index owner.
    /// Transaction backends retain the first assertion for the buffered key;
    /// stores without an MVCC commit boundary only need the value write.
    fn set_with_assertion(
        &self,
        key: Key,
        value: Vec<u8>,
        _assertion: crate::AssertionOp,
    ) -> Result<(), StorageError> {
        self.set(key, value)
    }

    /// Go `MemBuffer.SetWithFlags(key, value, flags...)` followed by the
    /// owner's `setAssertion`. `SetPresumeKeyNotExists` makes the commit's
    /// mutation `Op_Insert`, so prewrite rejects a key that turns out to
    /// exist; it goes with the write, so the statement's `Cleanup` takes it
    /// back with the write. Stores without per-key flags already checked
    /// absence eagerly and write the value with its assertion alone.
    fn set_with_flags(
        &self,
        key: Key,
        value: Vec<u8>,
        flags: &[crate::FlagsOp],
        assertion: crate::AssertionOp,
    ) -> Result<(), StorageError> {
        let _ = flags;
        self.set_with_assertion(key, value, assertion)
    }

    /// Removes one key, Go `kv.Mutator.Delete`. Removing an absent key
    /// succeeds, as it does in Go.
    fn delete(&self, key: Key) -> Result<(), StorageError>;

    /// Deletes a key with the table/index owner's existence assertion.
    fn delete_with_assertion(
        &self,
        key: Key,
        _assertion: crate::AssertionOp,
    ) -> Result<(), StorageError> {
        self.delete(key)
    }

    /// Deletes a key with transaction flags (such as `FlagsOp::SetNeedLocked`
    /// for unique secondary index entries, Go `pkg/table/tables/index.go:621`)
    /// and the table/index owner's existence assertion.
    fn delete_with_flags(
        &self,
        key: Key,
        flags: &[crate::FlagsOp],
        assertion: crate::AssertionOp,
    ) -> Result<(), StorageError> {
        let _ = flags;
        self.delete_with_assertion(key, assertion)
    }

    /// Iterates `[start, upper_bound)` in key order, Go `kv.Retriever.Iter`.
    /// `None` is Go's `nil` unbounded end.
    fn iter(
        &self,
        start: Option<&Key>,
        upper_bound: Option<&Key>,
    ) -> Result<Box<dyn StorageIterator>, StorageError>;

    /// Iterates `[lower_bound, upper_bound)` in descending key order, Go
    /// `kv.Retriever.IterReverse`. `upper_bound` is exclusive.
    ///
    /// Backends without a native reverse cursor retain correctness by
    /// materializing the bounded forward range. Cluster storage uses this
    /// fallback initially; in-memory storage overrides it with the native
    /// [`Retriever::iter_reverse`] path.
    fn iter_reverse(
        &self,
        upper_bound: Option<&Key>,
        lower_bound: Option<&Key>,
    ) -> Result<Box<dyn StorageIterator>, StorageError> {
        let mut forward = self.iter(lower_bound, upper_bound)?;
        let mut entries = Vec::new();
        while forward.valid() {
            entries.push((forward.key().clone(), forward.value().to_vec()));
            forward.next()?;
        }
        forward.close();
        entries.reverse();
        Ok(Box::new(MaterializedStorageIterator::new(entries)))
    }

    /// Reads the first pair in `[start, upper_bound)`. MVCC backends can
    /// override this with a native bounded scan; the default preserves the
    /// iterator semantics for backends without such a primitive.
    fn first(
        &self,
        start: Option<&Key>,
        upper_bound: Option<&Key>,
    ) -> Result<Option<(Key, Vec<u8>)>, StorageError> {
        let mut iterator = self.iter(start, upper_bound)?;
        let result = if iterator.valid() {
            Some((iterator.key().clone(), iterator.value().to_vec()))
        } else {
            None
        };
        iterator.close();
        Ok(result)
    }

    /// The first pair in `[start, upper_bound)` of the transaction's READ
    /// SNAPSHOT, without its own staged writes -- Go
    /// `GetSnapshot(startTS).Iter`, which `TABLESAMPLE` reads instead of the
    /// transaction. The in-process store writes through and has no snapshot
    /// apart from its rows, so this default reads them.
    fn snapshot_first(
        &self,
        start: &Key,
        upper_bound: &Key,
    ) -> Result<Option<(Key, Vec<u8>)>, StorageError> {
        self.first(Some(start), Some(upper_bound))
    }

    /// Go `txn.LockKeys(ctx, lockCtx, keys)` from the statement's executors
    /// (`doLockKeys`, `lockCtx` from `newLockCtx`): `SelectLockExec`'s rows,
    /// a foreign-key check's keys, and a locking point read's record keys
    /// (`PointGetExecutor.lockKeyIfNeeded` / `BatchPointGetExec` with
    /// `InitReturnValues`; read committed's `LockOnlyIfExists`), whose reads
    /// then answer from the returned values. A backend whose statement takes
    /// no pessimistic locks (the in-process store) answers `Ok(())`.
    fn lock_keys(
        &self,
        _lock_ctx: &mut crate::LockCtx,
        _keys: &[Key],
    ) -> Result<(), StorageError> {
        Ok(())
    }

    /// Go `kv.Transaction.LockKeys` in an optimistic transaction
    /// (`RecoverIndexExec`'s record key): no lock request, the keys commit
    /// as `Op_Lock` mutations that conflict with a concurrent write. A
    /// backend with no transaction buffer answers `Ok(())`.
    fn lock_keys_optimistically(&self, _keys: &[Key]) -> Result<(), StorageError> {
        Ok(())
    }

    /// The view of this backend Go's reader executors read: the statement's
    /// read snapshot ALONE. A `TableReader`/`IndexReader`/`IndexLookUp`
    /// request goes to the coprocessor, which never sees the transaction's
    /// membuffer; the buffered writes reach a query only through the
    /// `UnionScanExec` above the reader ([`Self::mem_buffer_snapshot`]).
    ///
    /// `None` -- the default, and the in-process store's answer -- is a
    /// backend whose bytes already include the transaction's writes, so it
    /// has no snapshot half to separate.
    fn snapshot_reader(&self) -> Option<Box<dyn TableStorage>> {
        None
    }

    /// Go `txn.GetMemBuffer().SnapshotGetter()` / `SnapshotIter` over the
    /// `[start, end)` key ranges: the transaction's buffered entries there as
    /// the statement found them, which `UnionScanExec` reads its added rows
    /// from. `None` exactly when [`Self::snapshot_reader`] is.
    fn mem_buffer_snapshot(
        &self,
        _ranges: &[(Key, Key)],
    ) -> Option<std::sync::Arc<crate::mem_buffer::MemBufferSnapshot>> {
        None
    }

    /// Go `getSnapshotTS(sctx)`: the timestamp this backend's statement
    /// reads at. 0 for a backend with no snapshot, which is the in-process
    /// engine.
    fn start_ts(&self) -> u64 {
        0
    }

    /// Go `kv.Storage.GetClient()`: the coprocessor client this backend's
    /// requests are sent through. `None` for a backend with no coprocessor,
    /// which is the in-process engine.
    fn client(&self) -> Option<std::sync::Arc<dyn crate::Client>> {
        None
    }

    /// Go `cacheTableSnapshot{e.snapshot, cacheTable}`: this view with its
    /// snapshot point reads answered by a cached table's copy. `None` for a
    /// backend with no separate snapshot, which is the in-process engine.
    fn with_cache_table_snapshot(
        &self,
        _cache: std::sync::Arc<crate::mem_buffer::MemBufferSnapshot>,
    ) -> Option<Box<dyn TableStorage>> {
        None
    }

    /// Go `sctx.GetStore()`: the storage new transactions begin on. `None`
    /// for a backend that has none, which is the in-process engine.
    fn kv_storage(&self) -> Option<std::sync::Arc<dyn KvStorage>> {
        None
    }

    /// Go `kv.Storage.GetMPPClient()`: the client a TiFlash read's MPP
    /// tasks are dispatched through. `None` for a backend with no TiFlash.
    fn mpp_client(&self) -> Option<std::sync::Arc<dyn crate::MppClient>> {
        None
    }

    /// Whether this backend's reads are keys a storage node processes, which
    /// count against `tidb_max_keys_read` (Go `ScanDetail.ProcessedKeys`).
    fn reads_processed_keys(&self) -> bool {
        true
    }

    /// The number of stored keys. Divergence: see the module doc.
    fn key_count(&self) -> usize;

    /// Whether the surrounding session owns a statement savepoint for this
    /// backend. Cluster sessions keep row mutations in an outer
    /// `MutationBuffer::checkpoint`/`restore` pair, so cloning a table for
    /// the catalog image must not be mistaken for the rollback mechanism.
    /// In-process stores have no such outer owner and therefore rely on the
    /// catalog image itself.
    fn has_external_statement_rollback(&self) -> bool {
        false
    }

    /// Go `MemBuffer.Staging()`: opens a statement stage over this backend's
    /// writes. A backend whose statement savepoint the session owns
    /// elsewhere (see [`Self::has_external_statement_rollback`]) stages
    /// nothing.
    fn staging(&self) -> StagingHandle {
        StagingHandle(0)
    }

    /// Go `MemBuffer.Cleanup(h)`: drops every write made since `handle`.
    fn cleanup(&self, _handle: StagingHandle) {}

    /// Go `MemBuffer.Release(h)`: keeps the stage's writes, folding them
    /// into the enclosing stage.
    fn release(&self, _handle: StagingHandle) {}

    /// Go `MemBuffer.RemoveFromBuffer(key)`: drops the key's buffered
    /// write. A backend that stages nothing has none to drop.
    fn remove_from_buffer(&self, _key: &Key) {}

    /// Go `MemBuffer.InspectStage(h, f)`: every key written since `handle`
    /// was opened, once, with its flags and current value (empty for a
    /// deletion). A backend that stages nothing reports nothing.
    fn inspect_stage(
        &self,
        _handle: StagingHandle,
        _inspect: &mut dyn FnMut(&Key, crate::KeyFlags, &[u8]),
    ) {
    }

    /// Whether this backend's commit drops untouched index entries (Go
    /// `TiDBKVFilter.IsUnnecessaryKeyValue`), so an UPDATE may stage them as
    /// Go's `index.create(untouched = true)` does. A backend that would
    /// persist them answers `false` and the UPDATE leaves the entry alone.
    fn filters_untouched_index_values(&self) -> bool {
        false
    }

    /// Drops every key this backend holds. Divergence: see the module doc.
    fn clear(&self);

    /// Clones the backend behind the trait object. Divergence: see the module
    /// doc.
    fn clone_box(&self) -> Box<dyn TableStorage>;

    /// Go `txnManager.GetSnapshotWithStmtReadTS()` beside the statement's
    /// for-update snapshot: the view a reader outside a locking subtree reads
    /// through (Go `executorBuilder.getSnapshot` without `inSelectLockStmt`),
    /// over the same staged writes. `None` when the statement read at one
    /// timestamp only.
    fn statement_read_view(&self) -> Option<Box<dyn TableStorage>> {
        None
    }

    /// This backend over the snapshot the running statement has now, which
    /// stays that one when the statement goes on in another transaction (Go's
    /// executors keep the `kv.Snapshot` they were built with). `None` for a
    /// backend whose snapshot does not move.
    fn own_snapshot_view(&self) -> Option<Box<dyn TableStorage>> {
        None
    }

    /// Go `dataReaderBuilder` with a snapshot (`newDataReaderBuilderWithSnapshot`,
    /// `isStaleness`): this backend's readers over `snapshot` alone, without
    /// the transaction's staged writes. `None` for a backend with no
    /// snapshot half.
    fn snapshot_reader_at(&self, _snapshot: Box<dyn crate::cluster_storage::ClusterSnapshot>) -> Option<Box<dyn TableStorage>> {
        None
    }
}

impl Clone for Box<dyn TableStorage> {
    fn clone(&self) -> Self {
        self.clone_box()
    }
}

/// An owned cursor used by the correctness-first reverse fallback above.
pub struct MaterializedStorageIterator {
    entries: Vec<(Key, Vec<u8>)>,
    position: usize,
    empty_key: Key,
}

impl MaterializedStorageIterator {
    /// An iterator over `entries`, in order.
    pub fn new(entries: Vec<(Key, Vec<u8>)>) -> Self {
        Self {
            entries,
            position: 0,
            empty_key: Key::default(),
        }
    }
}

impl StorageIterator for MaterializedStorageIterator {
    fn valid(&self) -> bool {
        self.position < self.entries.len()
    }

    fn key(&self) -> &Key {
        self.entries
            .get(self.position)
            .map_or(&self.empty_key, |(key, _)| key)
    }

    fn value(&self) -> &[u8] {
        self.entries
            .get(self.position)
            .map_or(&[], |(_, value)| value.as_slice())
    }

    fn next(&mut self) -> Result<(), StorageError> {
        if !self.valid() {
            return Err(scanner_iterator_invalid());
        }
        self.position += 1;
        Ok(())
    }

    fn close(&mut self) {
        self.position = self.entries.len();
    }
}

/// The in-process backend: a `tidb-kv` [`MemStorage`] behind
/// [`TableStorage`].
///
/// NOT MODELLED (documented): MVCC versions, timestamps, locks, regions and
/// the staging buffer -- every read sees the latest write immediately.
#[derive(Clone, Debug, Default)]
pub struct MemTableStorage {
    /// The backend's state, its goroutine's (Go's plain fields).
    state: tidb_hack::go_plain::GoPlain<MemTableState>,
}

#[derive(Clone, Debug, Default)]
struct MemTableState {
    inner: MemStorage,
    /// Keys plus values currently stored; see [`TableStorage::size_bytes`].
    byte_size: u64,
    /// The transaction's staged writes while a write runs inside a
    /// transaction (see [`TableStorage::attach_txn_staging`]).
    staging: Option<crate::staged_writes::TxnStaging>,
    /// Go `memdb`'s staging stack: per open stage, every key this backend
    /// wrote with the value it held before (`None`: absent), oldest first.
    stages: Vec<Vec<(Key, Option<Vec<u8>>)>>,
}

impl MemTableStorage {
    /// Builds an empty in-process backend.
    #[must_use]
    pub fn new() -> Self {
        MemTableStorage::default()
    }
}

impl TableStorage for MemTableStorage {
    fn staging(&self) -> StagingHandle {
        let mut st = self.state.write();
        st.stages.push(Vec::new());
        StagingHandle(st.stages.len())
    }

    fn cleanup(&self, handle: StagingHandle) {
        let mut st = self.state.write();
        while st.stages.len() >= handle.0 && handle.0 > 0 {
            let Some(stage) = st.stages.pop() else {
                break;
            };
            for (key, previous) in stage.into_iter().rev() {
                let current = Getter::get(&mut st.inner, &key, GetOptions::default())
                    .map_or(0, |entry| (key.as_bytes().len() + entry.value.len()) as u64);
                st.byte_size = st.byte_size.saturating_sub(current);
                match previous {
                    Some(value) => {
                        st.byte_size += (key.as_bytes().len() + value.len()) as u64;
                        let _ = Mutator::set(&mut st.inner, key, value);
                    }
                    None => {
                        let _ = Mutator::delete(&mut st.inner, key);
                    }
                }
            }
        }
    }

    fn inspect_stage(
        &self,
        handle: StagingHandle,
        inspect: &mut dyn FnMut(&Key, crate::KeyFlags, &[u8]),
    ) {
        let (mut inner, keys) = self.state.with(|st| {
            if handle.0 == 0 || st.stages.len() < handle.0 {
                return (st.inner.clone(), Vec::new());
            }
            // The map behind `MemStorage` is shared; this clone reads it.
            (st.inner.clone(), st.stages[handle.0 - 1..].iter().flatten().map(|(key, _)| key.clone()).collect())
        });
        let mut seen = std::collections::HashSet::new();
        for key in &keys {
            if !seen.insert(key.clone()) {
                continue;
            }
            let value = Getter::get(&mut inner, key, GetOptions::default())
                .map(|entry| entry.value)
                .unwrap_or_default();
            inspect(key, crate::KeyFlags::default(), &value);
        }
    }

    fn release(&self, handle: StagingHandle) {
        let mut st = self.state.write();
        if handle.0 == 0 || st.stages.len() != handle.0 {
            return;
        }
        let Some(stage) = st.stages.pop() else {
            return;
        };
        if let Some(parent) = st.stages.last_mut() {
            parent.extend(stage);
        }
    }

    fn get(&self, key: &Key) -> Result<Vec<u8>, StorageError> {
        let mut st = self.state.write();
        note_storage_op(|ops| ops.gets += 1);
        Getter::get(&mut st.inner, key, GetOptions::default())
            .map(|entry| entry.value)
            .map_err(StorageError::from)
    }

    fn with_value(
        &self,
        key: Cow<'_, [u8]>,
        consume: &mut dyn FnMut(Cow<'_, [u8]>),
    ) -> Result<(), StorageError> {
        // The map is copy-on-write: read a handle on it outside the state,
        // so `consume` may reach this storage again (Go has no lock here).
        let inner = self.state.with(|st| st.inner.clone());
        note_storage_op(|ops| ops.gets += 1);
        consume(Cow::Borrowed(inner.get_ref(&key)?));
        Ok(())
    }

    fn size_bytes(&self) -> u64 {
        let st = self.state.write();
        st.byte_size
    }

    fn set(&self, key: Key, value: Vec<u8>) -> Result<(), StorageError> {
        let mut st = self.state.write();
        if let Some(staging) = &st.staging {
            staging.writes.note_key(staging.table_id, key.as_bytes());
        }
        let previous = Getter::get(&mut st.inner, &key, GetOptions::default())
            .ok()
            .map(|entry| entry.value.clone());
        let replaced = previous
            .as_ref()
            .map_or(0, |value| (key.as_bytes().len() + value.len()) as u64);
        let added = (key.as_bytes().len() + value.len()) as u64;
        if let Some(stage) = st.stages.last_mut() {
            stage.push((key.clone(), previous));
        }
        Mutator::set(&mut st.inner, key, value).map_err(StorageError::from)?;
        st.byte_size = st.byte_size.saturating_sub(replaced) + added;
        Ok(())
    }

    fn delete(&self, key: Key) -> Result<(), StorageError> {
        let mut st = self.state.write();
        if let Some(staging) = &st.staging {
            staging.writes.note_key(staging.table_id, key.as_bytes());
        }
        let previous = Getter::get(&mut st.inner, &key, GetOptions::default())
            .ok()
            .map(|entry| entry.value.clone());
        let removed = previous
            .as_ref()
            .map_or(0, |value| (key.as_bytes().len() + value.len()) as u64);
        if let Some(stage) = st.stages.last_mut() {
            stage.push((key.clone(), previous));
        }
        Mutator::delete(&mut st.inner, key).map_err(StorageError::from)?;
        st.byte_size = st.byte_size.saturating_sub(removed);
        Ok(())
    }

    /// Go `GetLocal` over the attached log: a key this transaction wrote
    /// reads its value, or an empty tombstone once deleted; any other key
    /// has nothing staged. Without a log every write is the statement's own
    /// and committed at once, so the ordinary read answers.
    fn get_local(&self, key: &Key) -> Result<Vec<u8>, StorageError> {
        // The staging check reads the state; the read itself goes through
        // `get`, after it.
        let staged = self.state.with(|st| {
            st.staging
                .as_ref()
                .filter(|staging| staging.optimistic)
                .map(|staging| staging.writes.contains(staging.table_id, key.as_bytes()))
        });
        let Some(staged) = staged else {
            return self.get(key);
        };
        if !staged {
            return Err(StorageError::NotFound);
        }
        match self.get(key) {
            Err(StorageError::NotFound) => Ok(Vec::new()),
            other => other,
        }
    }

    fn attach_txn_staging(&self, staging: Option<crate::staged_writes::TxnStaging>) {
        let mut st = self.state.write();
        st.staging = staging;
    }

    fn iter(
        &self,
        start: Option<&Key>,
        upper_bound: Option<&Key>,
    ) -> Result<Box<dyn StorageIterator>, StorageError> {
        let mut st = self.state.write();
        note_storage_op(|ops| ops.scans += 1);
        Retriever::iter(&mut st.inner, start, upper_bound)
            .map(|iterator| Box::new(iterator) as Box<dyn StorageIterator>)
            .map_err(StorageError::from)
    }

    fn iter_reverse(
        &self,
        upper_bound: Option<&Key>,
        lower_bound: Option<&Key>,
    ) -> Result<Box<dyn StorageIterator>, StorageError> {
        let mut st = self.state.write();
        note_storage_op(|ops| ops.scans += 1);
        Retriever::iter_reverse(&mut st.inner, upper_bound, lower_bound)
            .map(|iterator| Box::new(iterator) as Box<dyn StorageIterator>)
            .map_err(StorageError::from)
    }

    fn key_count(&self) -> usize {
        let st = self.state.write();
        st.inner.len()
    }

    fn clear(&self) {
        let mut st = self.state.write();
        st.inner = MemStorage::new();
        st.byte_size = 0;
    }

    fn clone_box(&self) -> Box<dyn TableStorage> {
        Box::new(self.clone())
    }
}

/// The reads a statement issued at the storage seam, by KIND.
///
/// The first two kinds are the two key/value request kinds
/// [`TableStorage`]'s doc names: `get` is Go `kv.Retriever.Get`, which a real
/// backend sends as `kv_get`, and `iter` is Go `kv.Retriever.Iter`, sent as
/// `kv_scan`. A statement that reads one known row should send the first and
/// never the second, and the difference is not visible in row counts -- a
/// scan over a one-key range returns exactly one row too.
///
/// The last two are the third request kind, the coprocessor
/// (`kv.Client` through [`TableStorage::client`], Go's `distsql` `coprocessor`
/// request). They are the WIRE RECEIPT: `cop_rows` is how many rows the
/// region actually sent, so a scan whose predicate, cap or aggregate was
/// evaluated at the region reports fewer of them than the table holds, and
/// one that was not reports the relation. Nothing else distinguishes the two
/// -- `EXPLAIN` in this tier prints `root` for every operator (see
/// [`crate::explain`]), and `actRows` counts what the operator emitted, not
/// what crossed the network.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StorageOps {
    /// Key lookups (`kv_get`).
    pub gets: usize,
    /// Iterators OPENED (`kv_scan`). Counted per iterator rather than per
    /// entry stepped, because that is what a request is.
    pub scans: usize,
    /// Coprocessor scans OPENED, counted per request like `scans`. Zero means
    /// no request reached a region at all: either the backend has no
    /// coprocessor, or it refused this request shape and the byte-level
    /// cursor served the read.
    pub cop_scans: usize,
    /// Rows a coprocessor sent back across the network, summed over those
    /// scans. Counted per ROW rather than per request because that is the
    /// quantity pushdown exists to shrink.
    pub cop_rows: u64,
}

thread_local! {
    /// Live only while a [`capture_storage_ops`] call is on this thread's
    /// stack, exactly as `capture_decoded_column_ids`' probe is.
    static STORAGE_PROBE: std::cell::Cell<Option<StorageOps>> = const {
        std::cell::Cell::new(None)
    };
}

/// Runs `f` while counting the in-process backend's reads by kind, and
/// returns those counts alongside `f`'s value.
///
/// This is the instrument that makes an access path's REQUEST SHAPE
/// checkable. `EXPLAIN` states the plan and `actRows` states how many rows
/// came back, and neither separates "looked one row up by key" from "scanned
/// a range that happens to hold one row" -- both print one row. Only the
/// request kind does, and it is the difference the point plan exists for.
///
/// Capture is per-thread and does not nest: an inner call takes the counts
/// with it and leaves the outer one empty.
pub fn capture_storage_ops<R>(f: impl FnOnce() -> R) -> (R, StorageOps) {
    STORAGE_PROBE.with(|probe| probe.set(Some(StorageOps::default())));
    let value = f();
    let ops = STORAGE_PROBE
        .with(std::cell::Cell::take)
        .unwrap_or_default();
    (value, ops)
}

/// Records one read, when a capture is active.
pub fn note_storage_op(add: impl FnOnce(&mut StorageOps)) {
    STORAGE_PROBE.with(|probe| {
        if let Some(mut ops) = probe.take() {
            add(&mut ops);
            probe.set(Some(ops));
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(bytes: &[u8]) -> Key {
        Key::from_bytes(bytes.to_vec())
    }

    #[test]
    fn point_write_read_delete_round_trips() {
        let store: Box<dyn TableStorage> = Box::new(MemTableStorage::new());
        assert_eq!(store.get(&key(b"a")), Err(StorageError::NotFound));
        store.set(key(b"a"), vec![1, 2]).unwrap();
        assert_eq!(store.get(&key(b"a")).unwrap(), vec![1, 2]);
        assert_eq!(store.key_count(), 1);
        store.delete(key(b"a")).unwrap();
        assert_eq!(store.get(&key(b"a")), Err(StorageError::NotFound));
        // Deleting an absent key succeeds, as Go's `Delete` does.
        store.delete(key(b"a")).unwrap();
    }

    #[test]
    fn with_value_lends_the_in_process_buffer_and_counts_one_read() {
        let store = MemTableStorage::new();
        let key = key(b"a");
        let bytes = vec![1, 2, 3];
        let address = bytes.as_ptr().addr();
        store.set(key.clone(), bytes).unwrap();
        let (result, ops) = capture_storage_ops(|| {
            store.with_value(Cow::Borrowed(key.as_bytes()), &mut |value| {
                assert!(matches!(value, Cow::Borrowed(_)));
                assert_eq!(value.as_ptr().addr(), address);
                assert_eq!(value.as_ref(), [1, 2, 3]);
            })
        });
        result.unwrap();
        assert_eq!(ops.gets, 1);
        store.delete(key.clone()).unwrap();
        assert_eq!(
            store.with_value(Cow::Borrowed(key.as_bytes()), &mut |_| {
                panic!("missing value reached the consumer")
            }),
            Err(StorageError::NotFound)
        );
    }

    /// Go `ToSQLError(kv.ErrNotExist)`: 8021 with the terror's message; an
    /// error with no TiDB identity is 1105 with its own text.
    #[test]
    fn storage_errors_reach_sql_as_go_sends_them() {
        let not_found = StorageError::NotFound.to_mysql_error();
        assert_eq!(not_found, tidb_terror::MysqlError::from_terror(&crate::ERR_NOT_EXIST));
        assert_eq!(not_found.code, 8021);
        assert_eq!(StorageError::NotFound.to_string(), not_found.to_string());
        let backend = StorageError::Backend("scanner iterator is invalid".to_owned()).to_mysql_error();
        assert_eq!(backend.code, 1105);
        assert_eq!(backend.to_string(), "scanner iterator is invalid");
    }

    #[test]
    fn iteration_is_half_open_and_ordered() {
        let store: Box<dyn TableStorage> = Box::new(MemTableStorage::new());
        for byte in *b"abcd" {
            store.set(key(&[byte]), vec![byte]).unwrap();
        }
        let mut iterator = store.iter(Some(&key(b"b")), Some(&key(b"d"))).unwrap();
        let mut seen = Vec::new();
        while iterator.valid() {
            seen.push(iterator.value()[0]);
            iterator.next().unwrap();
        }
        iterator.close();
        assert_eq!(seen, vec![b'b', b'c']);
        // Advancing past the end reports client-go memdb's iterator error.
        let mut iterator = store.iter(Some(&key(b"z")), None).unwrap();
        assert_eq!(
            iterator.next(),
            Err(StorageError::Backend("Art: iterator is finished".to_owned()))
        );
    }

    #[test]
    fn clone_box_copies_the_in_process_bytes() {
        let store: Box<dyn TableStorage> = Box::new(MemTableStorage::new());
        store.set(key(b"a"), vec![1]).unwrap();
        let copy = store.clone();
        copy.set(key(b"b"), vec![2]).unwrap();
        assert_eq!(store.key_count(), 1);
        assert_eq!(copy.key_count(), 2);
        copy.clear();
        assert_eq!(copy.key_count(), 0);
        assert_eq!(store.key_count(), 1);
    }
}
