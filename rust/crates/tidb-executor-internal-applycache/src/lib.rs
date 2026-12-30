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
//! `Hash()` returns the key bytes unchanged.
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

use std::sync::Arc;
use tidb_goruntime::sync::{Mutex, MutexGuard};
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

    /// Go `Set`: inserts or replaces an item, ignoring one larger than the
    /// quota, else evicts the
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
        // Go master 185ec0a0e0b: the lock covers the whole replacement,
        // together with the memory accounting.
        let mut cache = self.lock();
        // Release the old charge before choosing victims for a replacement.
        if let Some(old) = cache.peek(&key).map(|old| old.memory) {
            cache.delete(&key);
            self.mem_tracker.consume(-old)?;
        }
        while mem > self.mem_capacity - self.mem_tracker.bytes_consumed() {
            let Some((_, evicted)) = cache.remove_oldest() else {
                return Ok(false);
            };
            self.mem_tracker.consume(-evicted.memory)?;
        }
        self.mem_tracker.consume(mem)?;
        cache.put(key, CacheEntry { value, memory: mem });
        Ok(true)
    }

    /// Go `GetMemTracker`.
    #[must_use]
    pub fn get_mem_tracker(&self) -> &Arc<Tracker> {
        &self.mem_tracker
    }
}

/// Go master `TestApplyCacheReplacement` (185ec0a0e0b), with each value's
/// memory given as the caller charges it.
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_apply_cache_replacement() {
        // A one-byte key plus the value's memory.
        let (small, large, oversized) = (Arc::new("small"), Arc::new("large"), Arc::new("oversized"));
        let (small_value, large_value, oversized_value) = (100_i64, 200_i64, 400_i64);
        let small_mem = 1 + small_value;
        let large_mem = 1 + large_value;
        let cache = ApplyCache::new(2 * small_mem);
        let set = |key: &str, value: &Arc<&'static str>, memory: i64| {
            assert!(cache.set_shared(key.as_bytes(), Arc::clone(value), memory).unwrap(), "{key}");
        };
        let get = |key: &str| cache.get(key.as_bytes());
        let size = || cache.lock().size();

        set("a", &small, small_value);
        set("a", &small, small_value);
        assert_eq!(size(), 1);
        assert_eq!(cache.get_mem_tracker().bytes_consumed(), small_mem);
        set("b", &small, small_value);
        set("a", &small, small_value);
        assert_eq!(size(), 2);
        assert_eq!(cache.get_mem_tracker().bytes_consumed(), 2 * small_mem);
        // Replacing a makes it most recently used without evicting b.
        set("c", &small, small_value);
        assert!(get("b").is_none());
        assert!(Arc::ptr_eq(&get("a").unwrap(), &small));
        assert!(Arc::ptr_eq(&get("c").unwrap(), &small));

        // Growing a needs to evict c, but must first release a's old charge.
        set("a", &large, large_value);
        assert!(get("c").is_none());
        assert!(Arc::ptr_eq(&get("a").unwrap(), &large));
        assert_eq!(cache.get_mem_tracker().bytes_consumed(), large_mem);
        set("a", &small, small_value);
        assert_eq!(cache.get_mem_tracker().bytes_consumed(), small_mem);
        set("b", &small, small_value);

        // A rejected replacement preserves both the old entry and LRU order.
        let keys: Vec<Vec<u8>> = cache.lock().keys().into_iter().cloned().collect();
        assert!(!cache.set_shared(b"a".as_slice(), Arc::clone(&oversized), oversized_value).unwrap());
        let after: Vec<Vec<u8>> = cache.lock().keys().into_iter().cloned().collect();
        assert_eq!(keys, after);
        assert_eq!(cache.get_mem_tracker().bytes_consumed(), 2 * small_mem);
        assert!(Arc::ptr_eq(&get("a").unwrap(), &small));
        assert!(Arc::ptr_eq(&get("b").unwrap(), &small));
    }

    /// Go `TestApplyCache`:
    /// `applyCacheKVMem` charges
    /// key bytes plus value memory, and `ApplyCache.Set` evicts the
    /// oldest entries until a new item fits the configured quota.
    #[test]
    fn test_apply_cache() {
        let cache = ApplyCache::<Vec<i64>>::new(100);
        let keys = [vec![b'0'; 100], vec![b'1'; 100], vec![b'2'; 100]];
        let values = [vec![0], vec![1], vec![2]];

        for key in &keys {
            assert_eq!(apply_cache_kv_mem(key, 0), 100);
        }

        assert!(cache.set(keys[0].clone(), values[0].clone(), 0).unwrap());
        assert_eq!(cache.get(&keys[0]).as_deref(), Some(&values[0]));
        assert!(cache.set(keys[1].clone(), values[1].clone(), 0).unwrap());
        assert_eq!(cache.get(&keys[1]).as_deref(), Some(&values[1]));
        assert!(cache.set(keys[2].clone(), values[2].clone(), 0).unwrap());
        assert_eq!(cache.get(&keys[2]).as_deref(), Some(&values[2]));

        assert!(cache.get(&keys[0]).is_none());
        assert!(cache.get(&keys[1]).is_none());
    }

    /// Go `TestApplyCacheConcurrent`:
    /// the Go cache protects `get`/`put`/`removeOldest` with its mutex
    ///; alternating two
    /// quota-sized entries from concurrent goroutines must not race or corrupt the
    /// cache.
    #[test]
    fn test_apply_cache_concurrent() {
        let cache = Arc::new(ApplyCache::<Vec<i64>>::new(100));
        let key0 = vec![b'0'; 100];
        let key1 = vec![b'1'; 100];
        assert!(cache.set(key0.clone(), vec![0], 0).unwrap());

        let first_cache = Arc::clone(&cache);
        let first_key = key0.clone();
        let second_key = key1.clone();
        let first = std::thread::spawn(move || {
            for _ in 0..100 {
                loop {
                    if first_cache.get(&first_key).is_some() {
                        assert!(first_cache.set(second_key.clone(), vec![1], 0).unwrap());
                        break;
                    }
                }
            }
        });

        let second_cache = Arc::clone(&cache);
        let first_key = key0.clone();
        let second_key = key1.clone();
        let second = std::thread::spawn(move || {
            for _ in 0..100 {
                loop {
                    if second_cache.get(&second_key).is_some() {
                        assert!(second_cache.set(first_key.clone(), vec![0], 0).unwrap());
                        break;
                    }
                }
            }
        });

        first.join().expect("first cache worker");
        second.join().expect("second cache worker");
        assert!(cache.set(key0.clone(), vec![0], 0).unwrap());
        assert_eq!(cache.get(&key0).as_deref(), Some(&vec![0]));
    }
}
