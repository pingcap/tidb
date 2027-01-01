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

//! Go `variable.TableDelta` and the transaction's `TableDeltaMap` it fills
//! (`TransactionContext.UpdateDeltaForTable`); the statistics usage collector
//! accumulates the same map per session.

use tidb_kv::pessimistic_lock_cache::{PessimisticLockCache, PessimisticLockCacheSavepoint};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// A transaction's deltas by table, updated on every row write: foldhash.
pub type TableDeltas = HashMap<i64, TableDelta, foldhash::fast::RandomState>;
use tidb_goruntime::sync::Mutex;
use std::time::SystemTime;

/// Go `variable.TableDelta`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct TableDelta {
    /// The table row-count change.
    pub delta: i64,
    /// The number of modified rows.
    pub count: i64,
    /// The first time represented by this accumulated delta.
    pub init_time: Option<SystemTime>,
}

impl TableDelta {
    /// Go `TableDelta.MergeFrom`.
    pub fn merge_from(&mut self, incoming: Self) {
        self.delta = self.delta.wrapping_add(incoming.delta);
        self.count = self.count.wrapping_add(incoming.count);
        if self.init_time.is_none()
            || incoming
                .init_time
                .is_some_and(|incoming| self.init_time.is_some_and(|current| incoming < current))
        {
            self.init_time = incoming.init_time;
        }
    }
}

/// The deltas at one savepoint, shared until either side writes: a statement
/// that writes no row, or never rolls back, copies nothing.
pub type TableDeltaSavepoint = Arc<TableDeltas>;

/// Go `TableDeltaMap`.
#[derive(Default)]
pub struct TableDeltaMap {
    delta: Mutex<Arc<TableDeltas>>,
}

impl TableDeltaMap {
    /// Go `NewTableDeltaMap`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `TableDeltaMap.Reset`.
    pub fn reset(&self) {
        let mut delta = self.delta.lock().expect("table delta lock poisoned");
        match Arc::get_mut(&mut delta) {
            Some(delta) => delta.clear(),
            None => *delta = Arc::default(),
        }
    }

    /// Go `TableDeltaMap.GetDeltaAndReset`.
    pub fn get_delta_and_reset(&self) -> TableDeltas {
        let mut delta = self.delta.lock().expect("table delta lock poisoned");
        match Arc::get_mut(&mut delta) {
            Some(delta) => std::mem::take(delta),
            None => Arc::unwrap_or_clone(std::mem::take(&mut *delta)),
        }
    }

    /// Go `TableDeltaMap.Update`.
    pub fn update(&self, id: i64, delta: i64, count: i64) {
        debug_assert!(id > 0, "table ID should be greater than 0");
        let mut values = self.delta.lock().expect("table delta lock poisoned");
        let item = Arc::make_mut(&mut values).entry(id).or_default();
        item.delta = item.delta.wrapping_add(delta);
        item.count = item.count.wrapping_add(count);
    }

    /// Go `TableDeltaMap.Merge`.
    pub fn merge(&self, incoming: TableDeltas) {
        if incoming.is_empty() {
            return;
        }
        let mut values = self.delta.lock().expect("table delta lock poisoned");
        let values = Arc::make_mut(&mut values);
        for (id, incoming) in incoming {
            values.entry(id).or_default().merge_from(incoming);
        }
    }

    /// Go `TransactionContext.GetCurrentSavepoint`'s table-delta clone.
    pub fn snapshot(&self) -> TableDeltaSavepoint {
        Arc::clone(&self.delta.lock().expect("table delta lock poisoned"))
    }

    /// Go `TransactionContext.RestoreBySavepoint`'s table-delta restore.
    pub fn restore(&self, snapshot: TableDeltaSavepoint) {
        *self.delta.lock().expect("table delta lock poisoned") = snapshot;
    }
}

/// What a transaction's statements add to Go's `TransactionContext`: its
/// `TableDeltaMap`, `InsertTTLRowsCount` and pessimistic lock cache.
#[derive(Default)]
pub struct TxnWrites {
    /// Go `TableDeltaMap`.
    pub table_delta_map: TableDeltaMap,
    /// Go `InsertTTLRowsCount`: how many rows were inserted into TTL tables.
    insert_ttl_rows_count: AtomicU64,
    /// Go `EnableMDL`: whether the transaction takes metadata locks.
    enable_mdl: std::sync::atomic::AtomicBool,
    /// Go `pessimisticLockCache` and `CurrentStmtPessimisticLockCache`.
    pub pessimistic_lock_cache: Arc<PessimisticLockCache>,
}

/// [`TxnWrites`] at one savepoint (Go `TxnCtxNeedToRestore`).
#[derive(Clone)]
pub struct TxnWritesSavepoint {
    table_delta_map: TableDeltaSavepoint,
    insert_ttl_rows_count: u64,
    pessimistic_lock_cache: PessimisticLockCacheSavepoint,
}

impl TxnWrites {
    /// Go `TxnCtx.EnableMDL`: the metadata lock's switch as the transaction
    /// began. One switched on later cannot make up for the locks it did not
    /// take.
    pub fn enable_mdl(&self) -> bool {
        self.enable_mdl.load(Ordering::Relaxed)
    }

    /// Go `EnterNewTxn`'s `sessVars.TxnCtx.EnableMDL = vardef.IsMDLEnabled()`.
    pub fn enter_mdl(&self) {
        self.enable_mdl.store(tidb_vardef::is_mdl_enabled(), Ordering::Relaxed);
    }

    /// Go `TxnCtx.InsertTTLRowsCount++`.
    pub fn add_insert_ttl_row(&self) {
        self.insert_ttl_rows_count.fetch_add(1, Ordering::Relaxed);
    }

    /// The count, for the transaction's end.
    pub fn take_insert_ttl_rows_count(&self) -> u64 {
        match self.insert_ttl_rows_count.load(Ordering::Relaxed) {
            0 => 0,
            _ => self.insert_ttl_rows_count.swap(0, Ordering::Relaxed),
        }
    }

    /// A fresh `TxnCtx`.
    pub fn reset(&self) {
        self.table_delta_map.reset();
        self.insert_ttl_rows_count.store(0, Ordering::Relaxed);
        self.pessimistic_lock_cache.reset();
    }

    /// Go `TransactionContext.GetCurrentSavepoint`.
    pub fn get_current_savepoint(&self) -> TxnWritesSavepoint {
        TxnWritesSavepoint {
            table_delta_map: self.table_delta_map.snapshot(),
            insert_ttl_rows_count: self.insert_ttl_rows_count.load(Ordering::Relaxed),
            pessimistic_lock_cache: self.pessimistic_lock_cache.snapshot(),
        }
    }

    /// Go `TransactionContext.RestoreBySavepoint`.
    pub fn restore_by_savepoint(&self, savepoint: TxnWritesSavepoint) {
        self.table_delta_map.restore(savepoint.table_delta_map);
        self.insert_ttl_rows_count.store(savepoint.insert_ttl_rows_count, Ordering::Relaxed);
        self.pessimistic_lock_cache.restore(savepoint.pessimistic_lock_cache);
    }
}
