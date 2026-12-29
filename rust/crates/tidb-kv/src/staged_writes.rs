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

//! What a transaction wrote, for the readers that ask beside its store.

/// The tables a transaction staged writes under: a statement asks for them
/// on every plan-cache lookup, and they are few (no heap for up to four).
pub type DirtyTableIds = smallvec::SmallVec<[i64; 4]>;

/// One staged record key; a plain integer-handle record key (19 bytes) stays
/// off the heap.
pub type StagedKey = smallvec::SmallVec<[u8; 32]>;

/// What a transaction wrote, beside its store: the tables, which the planner
/// asks for (Go `session.HasDirtyContent`), and the keys written to a store
/// that writes through and so has no membuffer to ask (see
/// [`crate::storage::TableStorage::attach_txn_staging`]).
///
/// It belongs to the transaction (in autocommit, the statement), not to a
/// table: a fresh transaction starts with an empty one, as Go's starts with
/// an empty membuffer, and no table has a mark to reset.
#[derive(Debug, Default)]
pub struct StagedWrites(tidb_goruntime::sync::Mutex<Staged>);

#[derive(Debug, Default)]
struct Staged {
    tables: DirtyTableIds,
    keys: std::collections::HashSet<(i64, StagedKey), foldhash::quality::RandomState>,
}

/// The transaction's [`StagedWrites`] attached to one table's store for one
/// write, Go's membuffer for a backend that writes through (see
/// [`crate::storage::TableStorage::attach_txn_staging`]).
#[derive(Clone, Debug)]
pub struct TxnStaging {
    /// The transaction's staged writes.
    pub writes: std::sync::Arc<StagedWrites>,
    /// The logical table whose store is written.
    pub table_id: i64,
    /// Whether the transaction is optimistic. Its log also answers Go's
    /// `GetLocal`; a pessimistic transaction's log only records the keys it
    /// wrote.
    pub optimistic: bool,
}

impl StagedWrites {
    fn staged(&self) -> tidb_goruntime::sync::MutexGuard<'_, Staged> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Empties the log for the session's next transaction.
    pub fn clear(&mut self) {
        let staged = self.0.get_mut().unwrap_or_else(std::sync::PoisonError::into_inner);
        staged.tables.clear();
        staged.keys.clear();
    }

    /// Records that the transaction wrote a row of `table_id`.
    pub fn note_table(&self, table_id: i64) {
        let mut staged = self.staged();
        if !staged.tables.contains(&table_id) {
            staged.tables.push(table_id);
        }
    }

    /// Records that a store without a membuffer wrote `key` of `table_id`
    /// (Go `membuf.Set(key)`).
    pub fn note_key(&self, table_id: i64, key: &[u8]) {
        self.staged().keys.insert((table_id, StagedKey::from_slice(key)));
    }

    /// Every table id this transaction has staged a row under.
    #[must_use]
    pub fn dirty_table_ids(&self) -> DirtyTableIds {
        self.staged().tables.clone()
    }

    /// Go `session.HasDirtyContent(tid)`: has this transaction staged
    /// a row under `table_id`.
    #[must_use]
    pub fn has_dirty_content(&self, table_id: i64) -> bool {
        self.staged().tables.contains(&table_id)
    }

    /// Go `memBufSnap.Get(checkKey)`: did a store without a membuffer write
    /// exactly `key` of `table_id`.
    #[must_use]
    pub fn contains(&self, table_id: i64, key: &[u8]) -> bool {
        self.staged().keys.contains(&(table_id, StagedKey::from_slice(key)))
    }
}
