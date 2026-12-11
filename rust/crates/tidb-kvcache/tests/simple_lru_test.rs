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

//! Transcreation of Go `pkg/util/kvcache/simple_lru_test.go`.
//!
//! Go reaches into the unexported `elements` map and the `container/list`
//! internals (`lru.cache.Front()`, `element.Value.(*cacheEntry)`); the Rust
//! port asserts the same observable state through the crate's public surface:
//! `keys()`/`values()` walk the list from the front (most recently used), and
//! `get`/`delete` answer the membership questions the element lookups did.

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tidb_kvcache::{CacheKey, MemoryProbeError, SimpleLruCache, PROFILE_NAME};

#[test]
fn wide_keys_with_the_same_sample_survive_removal_and_slot_reuse() {
    let key = |byte| {
        let mut bytes = vec![0; 1024];
        bytes[17] = byte;
        bytes
    };
    let first = key(1);
    let second = key(2);
    let third = key(3);
    let mut cache = SimpleLruCache::new(12);
    for byte in 0..10 {
        cache.put(vec![byte], 0);
    }
    assert_eq!(cache.peek(&first), None);

    cache.put(first.clone(), 1);
    cache.put(second.clone(), 2);
    assert_eq!(cache.peek(&first), Some(&1));
    assert_eq!(cache.peek(&second), Some(&2));
    assert_eq!(cache.peek(&third), None);

    cache.delete(&first);
    assert_eq!(cache.peek(&second), Some(&2));
    assert_eq!(cache.peek(&first), None);
    cache.put(third.clone(), 3);
    assert_eq!(cache.get(&second), Some(&2));
    cache.set_capacity(1).unwrap();
    assert_eq!(cache.keys(), vec![&second]);
    assert_eq!(cache.peek(&third), None);

    cache.delete_all();
    cache.put(first.clone(), 4);
    assert_eq!(cache.peek(&first), Some(&4));
    assert_eq!(cache.peek(&second), None);
}

#[test]
fn a_single_wide_candidate_requires_an_exact_match() {
    for width in [1024, 8191, 8192, 65536] {
        let mut cache = SimpleLruCache::new(16);
        for byte in 0..9 {
            cache.put(vec![byte], 0);
        }
        let mut query = vec![0; width];
        cache.put(query.clone(), 1);
        for offset in [0, 17, width / 2 + 128, width - 65, width - 63, width - 1] {
            query[offset] = 1;
            assert_eq!(
                cache.peek(&query),
                None,
                "{width} bytes, mismatch at {offset}"
            );
            query[offset] = 0;
            assert_eq!(cache.peek(&query), Some(&1));
        }
        assert_eq!(cache.size(), 10);
    }
}

/// Go `mockCacheKey`.
#[derive(Clone, Debug)]
struct MockCacheKey {
    hash: Vec<u8>,
    key: i64,
}

impl MockCacheKey {
    fn new(key: i64) -> Self {
        // Go builds the hash lazily inside `Hash()`; the byte layout is kept
        // exactly: `hash[0] = 0` (Go's unsigned shift by a negative multiple
        // of 8 yields zero) and `hash[i] = key >> ((i-1)*8)` for i in 1..8.
        let mut hash = vec![0u8; 8];
        for (i, slot) in hash.iter_mut().enumerate().skip(1) {
            *slot = ((key >> ((i - 1) * 8)) & 0xff) as u8;
        }
        Self { hash, key }
    }

    fn identity(&self) -> i64 {
        self.key
    }
}

impl CacheKey for MockCacheKey {
    fn hash_bytes(&self) -> &[u8] {
        &self.hash
    }
}

/// Deterministic stand-ins for Go's successful `memory.MemTotal()` and
/// `memory.InstanceMemUsed()` calls. The production Rust API receives the
/// process-memory probe from its owner; these tests exercise the resulting
/// eviction policy without making the Go package's platform-neutral tests
/// depend on Linux `/proc`.
const TEST_MEM_TOTAL: u64 = 1_000_000;

fn instance_mem_used() -> Result<u64, MemoryProbeError> {
    Ok(TEST_MEM_TOTAL / 2)
}

/// Go `TestPut`: capacity eviction fires `onEvict` with the oldest pairs and
/// leaves the newest `capacity` entries in MRU order.
#[test]
fn test_put() {
    let max_mem = TEST_MEM_TOTAL;

    let mut lru_max_mem = SimpleLruCache::with_memory_guard(3, 0.0, max_mem, instance_mem_used);
    let mut lru_zero_quota = SimpleLruCache::with_memory_guard(3, 0.0, 0, instance_mem_used);

    let keys: Vec<MockCacheKey> = (0..5).map(MockCacheKey::new).collect();
    let vals: Vec<i64> = (0..5).collect();
    let max_mem_dropped_kv = Arc::new(Mutex::new(HashMap::<i64, i64>::new()));
    let zero_quota_dropped_kv = Arc::new(Mutex::new(HashMap::<i64, i64>::new()));

    // test onEvict function
    let dropped = Arc::clone(&max_mem_dropped_kv);
    lru_max_mem.set_on_evict(move |key: &MockCacheKey, value: &i64| {
        dropped.lock().unwrap().insert(key.identity(), *value);
    });
    // test onEvict function on 0 value of quota
    let dropped = Arc::clone(&zero_quota_dropped_kv);
    lru_zero_quota.set_on_evict(move |key: &MockCacheKey, value: &i64| {
        dropped.lock().unwrap().insert(key.identity(), *value);
    });
    for i in 0..5 {
        lru_max_mem.put(keys[i].clone(), vals[i]);
        lru_zero_quota.put(keys[i].clone(), vals[i]);
    }
    assert_eq!(lru_max_mem.size(), 3);
    assert_eq!(lru_zero_quota.size(), lru_max_mem.size());

    // test for non-existent elements
    assert_eq!(max_mem_dropped_kv.lock().unwrap().len(), 2);
    for i in 0..2usize {
        assert!(!contains(&mut lru_max_mem, &keys[i]));
        assert_eq!(
            max_mem_dropped_kv.lock().unwrap().get(&vals[i]),
            Some(&vals[i])
        );
        assert_eq!(
            zero_quota_dropped_kv.lock().unwrap().get(&vals[i]),
            Some(&vals[i])
        );
    }

    // test for existent elements: walking from the front yields 4, 3, 2.
    let front_keys: Vec<i64> = lru_max_mem.keys().iter().map(|k| k.identity()).collect();
    assert_eq!(front_keys, vec![4, 3, 2]);
    for i in (2..5).rev() {
        let value = *lru_max_mem.get(&keys[i]).unwrap();
        assert_eq!(vals[i], value);
    }
}

/// Go's `_, exists := lru.elements[hash]` membership probe.
fn contains(cache: &mut SimpleLruCache<MockCacheKey, i64>, key: &MockCacheKey) -> bool {
    cache.get(key).is_some()
}

/// Go `TestZeroQuota`: quota 0 disables process-memory sampling entirely, so
/// only the capacity bound applies.
#[test]
fn test_zero_quota() {
    let mut lru: SimpleLruCache<MockCacheKey, i64> =
        SimpleLruCache::with_memory_guard(100, 0.0, 0, instance_mem_used);

    for i in 0..100 {
        lru.put(MockCacheKey::new(i), i);
    }
    assert_eq!(lru.size(), 100);
}

/// Go `TestOOMGuard`: guard 1.0 drives the usable memory down to zero, so
/// every insert is evicted immediately.
#[test]
fn test_oom_guard() {
    let max_mem = TEST_MEM_TOTAL;

    let mut lru = SimpleLruCache::with_memory_guard(3, 1.0, max_mem, instance_mem_used);

    for i in 0..5 {
        lru.put(MockCacheKey::new(i), i);
    }
    assert_eq!(0, lru.size());

    // test for non-existent elements
    for i in 0..5 {
        let key = MockCacheKey::new(i);
        assert!(lru.get(&key).is_none());
    }
}

/// Go `TestGet`: misses return nothing, hits are promoted to the front.
#[test]
fn test_get() {
    let max_mem = TEST_MEM_TOTAL;

    let mut lru = SimpleLruCache::with_memory_guard(3, 0.0, max_mem, instance_mem_used);

    let keys: Vec<MockCacheKey> = (0..5).map(MockCacheKey::new).collect();
    let vals: Vec<i64> = (0..5).collect();

    for i in 0..5 {
        lru.put(keys[i].clone(), vals[i]);
    }

    // test for non-existent elements
    for i in 0..2usize {
        assert!(lru.get(&keys[i]).is_none());
    }

    // Go master added Peek: it returns the value without promoting key 2.
    assert_eq!(lru.peek(&keys[2]), Some(&vals[2]));
    assert_eq!(lru.keys()[0].identity(), keys[4].identity());

    for i in 2..5usize {
        let value = *lru.get(&keys[i]).expect("hit expected");
        assert_eq!(vals[i], value);
        assert_eq!(3, lru.size());

        // The hit now sits at the front of the list carrying its key/value.
        let front_key = lru.keys()[0].identity();
        assert_eq!(keys[i].identity(), front_key);
        let front_value = lru.values()[0];
        assert_eq!(vals[i], *front_value);
    }
}

/// Go `TestDelete`.
#[test]
fn long_mru_lookup_matches_the_entire_key() {
    let mut cache = SimpleLruCache::new(2);
    let first = vec![b'a'; 512];
    let mut second = first.clone();
    second[256] = b'b';
    cache.put(first.clone(), 1);
    cache.put(second.clone(), 2);

    assert_eq!(cache.get(second.as_slice()), Some(&2));
    assert_eq!(cache.values(), vec![&2, &1]);
    assert_eq!(cache.get(first.as_slice()), Some(&1));
    assert_eq!(cache.values(), vec![&1, &2]);
}

#[test]
fn test_delete() {
    let max_mem = TEST_MEM_TOTAL;

    let mut lru = SimpleLruCache::with_memory_guard(3, 0.0, max_mem, instance_mem_used);

    let keys: Vec<MockCacheKey> = (0..3).map(MockCacheKey::new).collect();
    let vals: Vec<i64> = (0..3).collect();

    for i in 0..3 {
        lru.put(keys[i].clone(), vals[i]);
    }
    assert_eq!(3, lru.size());

    lru.delete(&keys[1]);
    assert!(lru.get(&keys[1]).is_none());
    assert_eq!(2, lru.size());

    assert!(lru.get(&keys[0]).is_some());
    assert!(lru.get(&keys[2]).is_some());
}

/// Go `TestDeleteAll`.
#[test]
fn test_delete_all() {
    let max_mem = TEST_MEM_TOTAL;

    let mut lru = SimpleLruCache::with_memory_guard(3, 0.0, max_mem, instance_mem_used);

    let keys: Vec<MockCacheKey> = (0..3).map(MockCacheKey::new).collect();
    let vals: Vec<i64> = (0..3).collect();

    for i in 0..3 {
        lru.put(keys[i].clone(), vals[i]);
    }
    assert_eq!(3, lru.size());

    lru.delete_all();

    for key in &keys {
        assert!(lru.get(key).is_none());
        assert_eq!(0, lru.size());
    }
}

/// Go `TestValues`: values come back most-recently-used first.
#[test]
fn test_values() {
    let max_mem = TEST_MEM_TOTAL;

    let mut lru = SimpleLruCache::with_memory_guard(5, 0.0, max_mem, instance_mem_used);

    for i in 0..5 {
        lru.put(MockCacheKey::new(i), i);
    }

    let values = lru.values();
    assert_eq!(5, values.len());
    for (i, value) in values.iter().enumerate() {
        assert_eq!(4 - i as i64, **value);
    }
}

#[test]
fn long_key_lookup_checks_the_payload_and_preserves_recency() {
    let mut cache = SimpleLruCache::new(4);
    let first = vec![b'a'; 1024];
    let mut second = first.clone();
    second[512] = b'b';
    let mut missing = first.clone();
    missing[512] = b'c';
    cache.put(first.clone(), 1);
    cache.put(second.clone(), 2);

    assert_eq!(cache.peek(&first), Some(&1));
    assert_eq!(cache.keys(), vec![&second, &first]);
    assert_eq!(cache.get(&missing), None);
    assert_eq!(cache.get(&first), Some(&1));
    assert_eq!(cache.keys(), vec![&first, &second]);

    cache.delete(&first);
    assert_eq!(cache.peek(&missing), None);
    cache.put(second.clone(), 3);
    assert_eq!(cache.size(), 1);
    assert_eq!(cache.remove_oldest(), Some((second, 3)));
}

/// Go `TestPutProfileName`: the heap-profile name stays bound to the source
/// method path. Go rebuilds it through reflection over the type and its
/// `Put` method; Rust asserts the constant against that exact spelling.
#[test]
fn test_put_profile_name() {
    let mut _lru: SimpleLruCache<Vec<u8>, ()> = SimpleLruCache::new(3);
    assert_eq!(
        PROFILE_NAME,
        "github.com/pingcap/tidb/pkg/util/kvcache.(*SimpleLRUCache).Put"
    );
}
