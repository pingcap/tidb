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

//! Table-scoped snapshot cache from `pkg/kv/cachedb.go`.

use std::collections::{HashMap, VecDeque};
use tidb_goruntime::sync::RwLock;

use crate::Key;

/// Source per-table cache capacity.
const TABLE_CACHE_CAPACITY_BYTES: usize = 100 * 1024 * 1024;
const MAX_CACHE_KEY_BYTES: usize = u16::MAX as usize;
const MAX_CACHE_ENTRY_BYTES: usize = TABLE_CACHE_CAPACITY_BYTES / 1024 - 24;

/// Why freecache refuses an entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CacheDbError {
    /// Freecache rejects keys larger than `uint16`.
    KeyTooLarge,
    /// Freecache rejects entries larger than one quarter of a segment.
    EntryTooLarge,
}

#[derive(Debug, Default)]
struct TableCache {
    entries: HashMap<Key, Vec<u8>>,
    insertion_order: VecDeque<Key>,
    bytes: usize,
}

impl TableCache {
    fn get(&self, key: &Key) -> Option<Vec<u8>> {
        self.entries.get(key).cloned()
    }

    fn set(&mut self, key: Key, value: Vec<u8>) -> Result<(), CacheDbError> {
        if key.as_bytes().len() > MAX_CACHE_KEY_BYTES {
            return Err(CacheDbError::KeyTooLarge);
        }
        let entry_bytes = key.as_bytes().len().saturating_add(value.len());
        if entry_bytes > MAX_CACHE_ENTRY_BYTES {
            return Err(CacheDbError::EntryTooLarge);
        }

        if let Some(previous) = self.entries.remove(&key) {
            self.bytes = self
                .bytes
                .saturating_sub(key.as_bytes().len().saturating_add(previous.len()));
            self.insertion_order.retain(|candidate| candidate != &key);
        }
        while self.bytes.saturating_add(entry_bytes) > TABLE_CACHE_CAPACITY_BYTES {
            let Some(oldest) = self.insertion_order.pop_front() else {
                break;
            };
            if let Some(previous) = self.entries.remove(&oldest) {
                self.bytes = self
                    .bytes
                    .saturating_sub(oldest.as_bytes().len().saturating_add(previous.len()));
            }
        }
        self.bytes = self.bytes.saturating_add(entry_bytes);
        self.insertion_order.push_back(key.clone());
        self.entries.insert(key, value);
        Ok(())
    }
}

/// Go `MemManager` and its `cacheDB`: a cache between a transaction buffer
/// and its snapshot, by table ID (a partition's own).
#[derive(Debug, Default)]
pub struct CacheDb {
    tables: RwLock<HashMap<i64, TableCache>>,
}

impl CacheDb {
    /// Creates an empty cache database.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The table's cached value of `key`.
    #[must_use]
    pub fn get(&self, table_id: i64, key: &Key) -> Option<Vec<u8>> {
        self.tables.read().expect("cache lock poisoned").get(&table_id)?.get(key)
    }

    fn set(&self, table_id: i64, key: Key, value: Vec<u8>) -> Result<(), CacheDbError> {
        self.tables
            .write()
            .expect("cache lock poisoned")
            .entry(table_id)
            .or_default()
            .set(key, value)
    }

    /// Gets from a table cache first, otherwise reads the snapshot (`read`)
    /// and tries to cache the value. A key that does not exist is not cached.
    ///
    /// # Errors
    ///
    /// The snapshot's.
    pub fn union_get<E>(
        &self,
        table_id: i64,
        key: &Key,
        read: impl FnOnce() -> Result<Option<Vec<u8>>, E>,
    ) -> Result<Option<Vec<u8>>, E> {
        if let Some(value) = self.get(table_id, key) {
            return Ok(Some(value));
        }
        let value = read()?;
        if let Some(value) = &value {
            // Cache admission is best-effort and must not fail a successful
            // snapshot read.
            let _ = self.set(table_id, key.clone(), value.clone());
        }
        Ok(value)
    }

    /// Releases one table cache.
    pub fn delete(&self, table_id: i64) {
        self.tables
            .write()
            .expect("cache lock poisoned")
            .remove(&table_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `TestCacheDBUnionGet`.
    #[test]
    fn test_cache_db_union_get() {
        let key = Key::from_bytes(b"key".as_slice());
        let none = || -> Result<Option<Vec<u8>>, &str> { Ok(None) };

        // cache hit
        let cache = CacheDb::new();
        let value = b"value".to_vec();
        assert_eq!(cache.union_get(1, &key, || Ok::<_, &str>(Some(value.clone()))), Ok(Some(value.clone())));
        // A cache hit must not read the snapshot again.
        assert_eq!(cache.union_get(1, &key, || panic!("read again")), Ok::<_, &str>(Some(value)));
        cache.delete(1);
        assert_eq!(cache.union_get(1, &key, none), Ok(None));

        // oversized value
        let cache = CacheDb::new();
        let value = vec![b'v'; 200 * 1024];
        assert_eq!(cache.set(1, key.clone(), value.clone()), Err(CacheDbError::EntryTooLarge));
        // Values rejected by the cache must still be readable on every miss.
        for _ in 0..2 {
            assert_eq!(cache.union_get(1, &key, || Ok::<_, &str>(Some(value.clone()))), Ok(Some(value.clone())));
            assert_eq!(cache.get(1, &key), None);
        }

        // snapshot errors
        let cache = CacheDb::new();
        assert_eq!(cache.union_get(1, &key, none), Ok(None));
        assert_eq!(cache.union_get(1, &key, || Err("canceled")), Err("canceled"));
        assert!(cache.tables.read().unwrap().is_empty());
    }
}
