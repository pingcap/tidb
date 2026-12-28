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

//! Go `pkg/executor/join/concurrent_map.go`: the sharded map from a hash key
//! to the newest of its entries.

use tidb_hack::MemAwareMap;

use crate::hash_table_v1::{EntryRef, EntryStore};

/// Go `ShardCount`.
pub const SHARD_COUNT: usize = 320;

/// Go `concurrentMap`. Go locks a shard to insert and reads without a lock,
/// because "in hash joins, reading proceeds after all writes"; here the
/// exclusive borrow an insert takes says the same.
pub struct ConcurrentMap {
    shards: Vec<MemAwareMap<u64, EntryRef>>,
}

impl ConcurrentMap {
    /// Go `newConcurrentMap`.
    #[must_use]
    pub fn new() -> Self {
        let shards = (0..SHARD_COUNT)
            .map(|_| {
                let mut items = MemAwareMap::new(0);
                if tidb_intest::in_test() {
                    items.mock_seed_for_test();
                }
                items
            })
            .collect();
        Self { shards }
    }

    /// Go `getShard`.
    #[expect(clippy::cast_possible_truncation, reason = "below SHARD_COUNT")]
    fn get_shard(hash_key: u64) -> usize {
        (hash_key % SHARD_COUNT as u64) as usize
    }

    /// Go `Insert`: puts `value`, an entry of `store`, before the entries
    /// `key` has, and returns the map's memory delta.
    pub fn insert(&mut self, key: u64, value: EntryRef, store: &mut EntryStore) -> i64 {
        let (old_value, mem_delta) = self.shards[Self::get_shard(key)].replace(key, value);
        store.set_next(value, old_value);
        mem_delta
    }

    /// Go `Get`.
    #[must_use]
    pub fn get(&self, key: u64) -> Option<EntryRef> {
        self.shards[Self::get_shard(key)].get(&key).copied()
    }

    /// Go `IterCb`.
    pub fn iter_cb(&self, mut f: impl FnMut(u64, EntryRef)) {
        for shard in &self.shards {
            for (&key, &value) in shard.iter() {
                f(key, value);
            }
        }
    }

    /// The bytes Go's shards charge: the sum of `items.Bytes`.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.shards.iter().map(MemAwareMap::bytes).sum()
    }

    /// The sum of the shards' `items.RealBytes()`.
    #[must_use]
    pub fn real_bytes(&self) -> u64 {
        self.shards.iter().map(MemAwareMap::real_bytes).sum()
    }
}

impl Default for ConcurrentMap {
    fn default() -> Self {
        Self::new()
    }
}
