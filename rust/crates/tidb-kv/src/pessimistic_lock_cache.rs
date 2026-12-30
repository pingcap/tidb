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

//! Go `TransactionContext`'s pessimistic lock cache
//! (`pkg/sessionctx/variable/session.go`): the values a locking point read's
//! locks returned (`lockCtx.Values`), which the statement's reads of those
//! keys answer from: the middle layer of Go's `BufferBatchGetter`, after the
//! MemBuffer and before the snapshot (`PessimisticLockCacheGetter`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use tidb_goruntime::sync::Mutex;

/// See the module documentation. A value of `None` is a key its lock found
/// absent.
#[derive(Debug, Default)]
pub struct PessimisticLockCache {
    state: Mutex<CacheState>,
    /// Whether a value was put here since the last [`Self::reset`]: Go's maps
    /// are `nil` in a transaction that locked nothing, which every statement
    /// asks.
    has_entries: AtomicBool,
}

#[derive(Debug, Default)]
struct CacheState {
    /// Go `pessimisticLockCache`: the successful statements' values.
    pessimistic_lock_cache: PessimisticLockCacheSavepoint,
    /// Go `CurrentStmtPessimisticLockCache`: the running statement's values,
    /// merged when it succeeds ("failed statement need to rollback").
    current_stmt_pessimistic_lock_cache: KeyMap,
}

/// Every lock and point read of a pessimistic statement looks keys up here:
/// foldhash (seeded per process, as Go seeds its map hash), not SipHash.
pub type KeyMap = HashMap<Vec<u8>, Option<Vec<u8>>, foldhash::quality::RandomState>;

/// The successful statements' values at one savepoint, copied on the next
/// write.
pub type PessimisticLockCacheSavepoint = std::sync::Arc<KeyMap>;

impl PessimisticLockCache {
    fn has_entries(&self) -> bool {
        self.has_entries.load(Ordering::Acquire)
    }

    fn state(&self) -> tidb_goruntime::sync::MutexGuard<'_, CacheState> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Go `GetKeyInPessimisticLockCache`: the running statement's entry
    /// first; `None` when the key is not cached.
    #[must_use]
    pub fn get_key_in_pessimistic_lock_cache(&self, key: &[u8]) -> Option<Option<Vec<u8>>> {
        if !self.has_entries() {
            return None;
        }
        let state = self.state();
        state
            .current_stmt_pessimistic_lock_cache
            .get(key)
            .or_else(|| state.pessimistic_lock_cache.get(key))
            .cloned()
    }

    /// Go `SetPessimisticLockCache`: buffered in the statement's cache until
    /// the statement finishes.
    pub fn set_pessimistic_lock_cache(&self, key: Vec<u8>, value: Option<Vec<u8>>) {
        self.state().current_stmt_pessimistic_lock_cache.insert(key, value);
        self.has_entries.store(true, Ordering::Release);
    }

    /// Go `FlushStmtPessimisticLockCache`: a successful statement's values
    /// join the transaction's.
    pub fn flush_stmt_pessimistic_lock_cache(&self) {
        if !self.has_entries() {
            return;
        }
        let mut state = self.state();
        let current = std::mem::take(&mut state.current_stmt_pessimistic_lock_cache);
        if !current.is_empty() {
            std::sync::Arc::make_mut(&mut state.pessimistic_lock_cache).extend(current);
        }
    }

    /// Go `TxnCtx.CurrentStmtPessimisticLockCache = nil`: a failed or retried
    /// statement's values go.
    pub fn clear_current_stmt_pessimistic_lock_cache(&self) {
        if self.has_entries() {
            self.state().current_stmt_pessimistic_lock_cache.clear();
        }
    }

    /// Go `TransactionContext.GetCurrentSavepoint`'s clone.
    pub fn snapshot(&self) -> PessimisticLockCacheSavepoint {
        std::sync::Arc::clone(&self.state().pessimistic_lock_cache)
    }

    /// Go `TransactionContext.RestoreBySavepoint`'s restore.
    pub fn restore(&self, savepoint: PessimisticLockCacheSavepoint) {
        if savepoint.is_empty() && !self.has_entries() {
            return;
        }
        self.state().pessimistic_lock_cache = savepoint;
        self.has_entries.store(true, Ordering::Release);
    }

    /// A fresh `TxnCtx`'s: no value.
    pub fn reset(&self) {
        if !self.has_entries() {
            return;
        }
        let mut state = self.state();
        if !state.pessimistic_lock_cache.is_empty() {
            state.pessimistic_lock_cache = PessimisticLockCacheSavepoint::default();
        }
        state.current_stmt_pessimistic_lock_cache.clear();
        self.has_entries.store(false, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::PessimisticLockCache;

    /// Every statement asks the cache, and most transactions put nothing in
    /// it: that costs no lock (Go's `nil` maps).
    #[test]
    fn a_cache_nothing_was_put_in_takes_no_lock() {
        let cache = PessimisticLockCache::default();
        let savepoint = cache.snapshot();
        let locks = tidb_goruntime::lock_count::thread_locks();
        assert_eq!(cache.get_key_in_pessimistic_lock_cache(b"k"), None);
        cache.flush_stmt_pessimistic_lock_cache();
        cache.clear_current_stmt_pessimistic_lock_cache();
        cache.restore(savepoint);
        cache.reset();
        assert_eq!(tidb_goruntime::lock_count::thread_locks(), locks);
    }

    #[test]
    fn a_failed_statements_values_go_and_a_savepoint_brings_its_own_back() {
        let cache = PessimisticLockCache::default();
        let value = |text: &str| Some(text.as_bytes().to_vec());
        cache.set_pessimistic_lock_cache(b"kept".to_vec(), value("1"));
        assert_eq!(cache.get_key_in_pessimistic_lock_cache(b"kept"), Some(value("1")));
        cache.flush_stmt_pessimistic_lock_cache();
        cache.set_pessimistic_lock_cache(b"failed".to_vec(), None);
        assert_eq!(cache.get_key_in_pessimistic_lock_cache(b"failed"), Some(None));
        cache.clear_current_stmt_pessimistic_lock_cache();
        assert_eq!(cache.get_key_in_pessimistic_lock_cache(b"failed"), None);
        let savepoint = cache.snapshot();
        cache.reset();
        assert_eq!(cache.get_key_in_pessimistic_lock_cache(b"kept"), None);
        cache.restore(savepoint);
        assert_eq!(cache.get_key_in_pessimistic_lock_cache(b"kept"), Some(value("1")));
    }
}
