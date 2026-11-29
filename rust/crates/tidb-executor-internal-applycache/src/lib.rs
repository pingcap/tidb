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

//! Go `pkg/executor/internal/applycache` lands as a complete package: the
//! memory-budgeted cache that lets an Apply executor reuse a previously
//! computed inner relation when the outer row repeats a correlated value.
//!
//! Every production symbol of `apply_cache.go` is here: `ApplyCache`,
//! `NewApplyCache` ([`ApplyCache::new`]), `applyCacheKVMem`
//! ([`apply_cache_kv_mem`]), `Get`, `Set`, `GetMemTracker`, and the
//! file-private `get` / `put` / `removeOldest`, each of which takes the
//! cache's lock alone, as Go's do. `applyCacheKey` and its `Hash()` are not a
//! distinct type: they exist in Go only to satisfy `kvcache.Key`, whose
//! `Hash()` returns the key bytes unchanged. Both upstream tests are ported in
//! `tidb_executor::tests_executor_internal_source`.
//!
//! Narrowed dependencies:
//!
//! - `// boundary:` Go `pkg/sessionctx.Context`. `NewApplyCache` reads only
//!   `GetSessionVars().MemQuotaApplyCache`, so [`ApplyCache::new`] takes that
//!   quota. Go's always-nil `error` returns are dropped; `Set`'s tracker
//!   charge returns Go's `Consume` kill panic as [`KillStop`].
//! - `// boundary:` Go `applyCacheKVMem` reads the value list's tracker; an
//!   entry here keeps the bytes the caller charged it at `Set` (a cached list
//!   is not appended to afterwards).

#[cfg(test)]
use tidb_jemalloc as _;

use std::sync::{Arc, Mutex, MutexGuard};
use tidb_kvcache::SimpleLruCache;
use tidb_memory::{KillStop, Tracker, LABEL_FOR_APPLY_CACHE};

/// Go `applyCacheKVMem`: the key bytes plus the value's memory.
#[must_use]
pub fn apply_cache_kv_mem(key: &[u8], value_memory: i64) -> i64 {
    key.len() as i64 + value_memory
}

struct CacheEntry<V> {
    value: Arc<V>,
    memory: i64,
}

/// Go `ApplyCache`: a bounded LRU cache whose admission and eviction follow
/// its tracker's bytes against the quota.
pub struct ApplyCache<V> {
    /// Go `cache` under Go `lock` (`cache.Get/Put are not thread-safe`).
    cache: Mutex<SimpleLruCache<Vec<u8>, CacheEntry<V>>>,
    /// Go `memTracker`.
    mem_tracker: Arc<Tracker>,
    /// Go `memCapacity`.
    mem_capacity: i64,
}

impl<V> ApplyCache<V> {
    /// Go `NewApplyCache`: the underlying LRU's own capacity is unbounded so
    /// the quota alone controls memory.
    #[must_use]
    pub fn new(mem_capacity: i64) -> Self {
        Self {
            cache: Mutex::new(SimpleLruCache::new(usize::MAX)),
            mem_tracker: Tracker::new(LABEL_FOR_APPLY_CACHE, -1),
            mem_capacity,
        }
    }

    fn lock(&self) -> MutexGuard<'_, SimpleLruCache<Vec<u8>, CacheEntry<V>>> {
        self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Go `put`.
    fn put(&self, key: Vec<u8>, entry: CacheEntry<V>) {
        self.lock().put(key, entry);
    }

    /// Go `removeOldest`.
    fn remove_oldest(&self) -> Option<(Vec<u8>, CacheEntry<V>)> {
        self.lock().remove_oldest()
    }

    /// Go `Get`: the cached value, marked most recently used.
    pub fn get(&self, key: &[u8]) -> Option<Arc<V>> {
        self.lock().get(key).map(|entry| Arc::clone(&entry.value))
    }

    /// Go `Set` over an owned value.
    ///
    /// # Errors
    /// The tracker's kill (Go's `Consume` panic).
    pub fn set(&self, key: impl Into<Vec<u8>>, value: V, value_memory: i64) -> Result<bool, KillStop> {
        self.set_shared(key, Arc::new(value), value_memory)
    }

    /// Go `Set`: ignores an item larger than the quota, else evicts the
    /// oldest entries until it fits and stores it. Apply keeps iterating the
    /// inner relation it caches, so the value is shared.
    ///
    /// # Errors
    /// The tracker's kill (Go's `Consume` panic).
    pub fn set_shared(&self, key: impl Into<Vec<u8>>, value: Arc<V>, value_memory: i64) -> Result<bool, KillStop> {
        let key = key.into();
        let mem = apply_cache_kv_mem(&key, value_memory);
        if mem > self.mem_capacity {
            return Ok(false);
        }
        while mem + self.mem_tracker.bytes_consumed() > self.mem_capacity {
            let Some((_, evicted)) = self.remove_oldest() else {
                return Ok(false);
            };
            self.mem_tracker.consume(-evicted.memory)?;
        }
        self.mem_tracker.consume(mem)?;
        self.put(key, CacheEntry { value, memory: mem });
        Ok(true)
    }

    /// Go `GetMemTracker`.
    #[must_use]
    pub fn get_mem_tracker(&self) -> &Arc<Tracker> {
        &self.mem_tracker
    }
}
