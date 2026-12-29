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

//! The read half of a cluster transaction (Go `kv.Snapshot`) as the table
//! and executor layers reach it, and the duplicate-key identity the table
//! layer leaves for the driver's error conversion. The union store over it
//! -- the transaction's staged writes in front of this snapshot -- is the
//! transaction driver's (`tidb_store_driver_txn::cluster_storage`, Go
//! `pkg/store/driver/txn`).

use std::fmt;

use crate::Key;

use crate::storage::StorageError;

/// Key/value pairs one snapshot scan returned, in key order. The same shape
/// `tidb-kv` names `SnapshotScanPairs`, spelled here so the seam does not
/// depend on the transport crate's alias.
pub type SnapshotPairs = Vec<(Vec<u8>, Vec<u8>)>;

/// The read half of a cluster transaction: one consistent timestamp.
///
/// Both methods speak raw TiKV-format keys, like [`TableStorage`] itself. An
/// implementation reports Go's error: a TiDB error as [`StorageError::Sql`],
/// any other as [`StorageError::Backend`].
pub trait ClusterSnapshot: fmt::Debug + Send + Sync {
    /// Installs immutable statement policy on the native snapshot, where available.
    fn set_snapshot_read_options(&self, _options: crate::SnapshotReadOptions) {}

    /// Go `snapshot.SetOption(kv.CollectRuntimeStats, nil)`: a reader's own
    /// statistics stop collecting; its other options stay.
    fn clear_snapshot_runtime_stats(&self) {}

    /// The snapshot the running statement reads, of a handle whose snapshot
    /// changes with the statement.
    fn statement_snapshot(&self) -> Option<std::sync::Arc<dyn ClusterSnapshot>> {
        None
    }

    /// Go `snapshot.SetOption(kv.RequestSourceInternal / RequestSourceType,
    /// ...)`, as `meta.NewReader` labels a metadata snapshot.
    fn set_request_source(&self, _source: &crate::RequestSource) {}

    /// Go `snapshot.SetOption(kv.NotFillCache, ...)`: whether this handle's
    /// transaction reads without filling TiKV's block cache.
    fn set_not_fill_cache(&self, _not_fill_cache: bool) {}

    /// Go `snapshot.SetOption(kv.Priority, ...)`.
    fn set_priority(&self, _priority: crate::Priority) {}

    /// Go `snapshot.SetOption(kv.ResourceGroupName, ...)`.
    fn set_resource_group_name(&self, _name: &str) {}

    /// Go `snapshot.SetOption(kv.ResourceGroupTagger, ...)`.
    fn set_resource_group_tagger(&self, _tagger: &crate::StatementResourceGroupTagger) {}

    /// Go read committed's `checkTSInWriteStmt`, which
    /// `AdviseOptimizeWithPlan` sets for a write whose plan keeps the last
    /// oracle timestamp: the statement reads under `RCCheckTS` isolation
    /// (`GetSnapshotWithStmtForUpdateTS`). Every other snapshot ignores it.
    fn set_check_ts_in_write_stmt(&self, _check_ts: bool) {}

    /// Go `TxnManager.GetStmtForUpdateTS`: the statement's for-update
    /// timestamp, fetched on the first call for a pessimistic statement
    /// (repeatable read's `getForUpdateTs`) and the start timestamp
    /// otherwise.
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

    /// Binds the session's statement ctx values (Go `RUDetails` and
    /// resource-group taggers) to every read this snapshot serves.
    fn set_statement_kv_context(&self, _context: &crate::StatementKvContextCell) {}

    /// Go `SnapshotRuntimeStats.GetCmdRPCCount` for point and batch-point
    /// commands issued by this snapshot so far.
    fn point_rpc_counts(&self) -> (u64, u64) {
        (0, 0)
    }

    /// See [`TableStorage::lock_keys`]. Only a locking statement handle of
    /// a pessimistic transaction locks; every other snapshot answers
    /// `Ok(())`.
    fn lock_keys(
        &self,
        _lock_ctx: &mut crate::LockCtx,
        _keys: &[Key],
    ) -> Result<(), StorageError> {
        Ok(())
    }

    /// Starts any asynchronous work needed by an ordinary statement snapshot.
    /// The first read still owns error delivery and timestamp publication.
    fn prepare(&self) -> Result<(), StorageError> {
        Ok(())
    }

    /// Reads one key at the snapshot's timestamp. `None` is TiKV's
    /// `not_found`, which the caller turns into [`StorageError::NotFound`].
    fn get(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError>;

    /// Reads several keys at one snapshot timestamp. The default preserves
    /// correctness for lightweight test snapshots; the production transaction
    /// snapshot overrides it with one region-grouped BatchCommands request.
    fn batch_get(&self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        let mut pairs = Vec::new();
        for key in keys {
            if let Some(value) = self.get(key)? {
                pairs.push((key.as_bytes().to_vec(), value));
            }
        }
        Ok(pairs)
    }

    /// Reads the pairs of `[start, end)` at the snapshot's timestamp, in key
    /// order, at most `limit` of them.
    ///
    /// `limit` is the whole basis of an incremental scan: a cursor asks for
    /// one batch, consumes it, and asks again from the key after the last one
    /// it got, so a range whose consumer stops early is never read past the
    /// batch it stopped in. An implementation MUST honour it -- returning
    /// fewer pairs than `limit` means the range is drained, and returning more
    /// means the caller reads rows it asked not to be sent. `None` asks for
    /// the whole range.
    fn scan(
        &self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError>;

    /// [`scan`](Self::scan) over the committed snapshot alone: Go's
    /// `GetSnapshot(startTS).Iter`, which has no membuffer. A snapshot that
    /// overlays its transaction's staged writes (a read-your-own-writes view)
    /// overrides this to skip the overlay; `TABLESAMPLE` reads through it.
    fn scan_committed(
        &self,
        start: &Key,
        end: &Key,
        limit: Option<usize>,
    ) -> Result<SnapshotPairs, StorageError> {
        self.scan(start, end, limit)
    }

    /// [`get`](Self::get) over the committed snapshot alone: Go
    /// `GetSnapshot(startTS).Get`, which has no membuffer. A snapshot that
    /// overlays its transaction's staged writes overrides this to skip the
    /// overlay.
    fn get_committed(&self, key: &Key) -> Result<Option<Vec<u8>>, StorageError> {
        self.get(key)
    }

    /// [`batch_get`](Self::batch_get) over the committed snapshot alone; see
    /// [`get_committed`](Self::get_committed).
    fn batch_get_committed(&self, keys: &[Key]) -> Result<SnapshotPairs, StorageError> {
        self.batch_get(keys)
    }

    /// The timestamp every read of this snapshot is served at.
    ///
    /// A remote scan has to name it: a coprocessor request that read at any
    /// other timestamp would not be the statement's snapshot, which is the
    /// whole basis of repeatable read and of the staged-buffer merge. `0` is
    /// the answer of a backend that has no MVCC timestamp, and refuses a
    /// remote scan for exactly that reason.
    fn start_ts(&self) -> u64 {
        0
    }

    /// Go `sctx.Txn(true)`: opens the transaction the snapshot belongs to.
    ///
    /// # Errors
    ///
    /// The transaction cannot be activated.
    fn activate(&self) -> Result<(), StorageError> {
        Ok(())
    }
}

/// SQL identity retained by the table layer for a deferred duplicate error.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DuplicateKeyHint {
    /// SQL rendering of the duplicated value.
    pub value: String,
    /// SQL index or constraint name.
    pub key: String,
}
