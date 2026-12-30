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

//! The tables a transaction wrote (Go `tikvTxn.idxNameCache`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError};

use tidb_goruntime::sync::Mutex;
use tidb_model::{GoShared, TableInfo};

/// Go `tikvTxn.idxNameCache`: the tables whose keys a transaction wrote,
/// by physical and logical ID, so a duplicate found later -- by prewrite or
/// a lock -- is named from the key and the schema
/// (`extractKeyExistsErr`). A leaf lock: it is read while the transaction's
/// own state is held.
#[derive(Clone, Default)]
pub struct TableInfoCache {
    entries: Arc<Mutex<HashMap<i64, GoShared<TableInfo>>>>,
    has_entries: Arc<AtomicBool>,
}

impl TableInfoCache {
    /// Go `tikvTxn.CacheTableInfo`.
    pub fn cache_table_info(&self, id: i64, info: &GoShared<TableInfo>) {
        let mut cache = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        cache.insert(id, GoShared::clone(info));
        // For partition table, also cached tblInfo with TableID for global index.
        let table_id = info.read().id;
        if table_id != id {
            cache.insert(table_id, GoShared::clone(info));
        }
        self.has_entries.store(true, Ordering::Release);
    }

    /// Go `tikvTxn.GetTableInfo`.
    #[must_use]
    pub fn get_table_info(&self, id: i64) -> Option<GoShared<TableInfo>> {
        if !self.has_entries.load(Ordering::Acquire) {
            return None;
        }
        self.entries.lock().unwrap_or_else(PoisonError::into_inner).get(&id).cloned()
    }

    /// Adds the tables of `other`: the writers of one transaction that cache
    /// theirs apart.
    pub fn extend(&self, other: &Self) {
        if !other.has_entries.load(Ordering::Acquire) {
            return;
        }
        let tables = other.entries.lock().unwrap_or_else(PoisonError::into_inner).clone();
        self.entries.lock().unwrap_or_else(PoisonError::into_inner).extend(tables);
        self.has_entries.store(true, Ordering::Release);
    }

    /// Forgets the tables of a transaction that ended.
    pub fn clear(&self) {
        if !self.has_entries.load(Ordering::Acquire) {
            return;
        }
        self.entries.lock().unwrap_or_else(PoisonError::into_inner).clear();
        self.has_entries.store(false, Ordering::Release);
    }
}
