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
//! keys answer from. It is shared by the transaction's statement snapshots,
//! which read it where Go's `BufferBatchGetter` reads
//! `PessimisticLockCacheGetter`: after the MemBuffer, before the snapshot.

use std::collections::HashMap;
use tidb_goruntime::sync::Mutex;

/// See the module documentation. A value of `None` is a key its lock found
/// absent.
#[derive(Debug, Default)]
pub struct PessimisticLockCache {
    state: Mutex<CacheState>,
}

#[derive(Debug, Default)]
struct CacheState {
    /// Go `pessimisticLockCache`: the successful statements' values.
    pessimistic_lock_cache: KeyMap,
    /// Go `CurrentStmtPessimisticLockCache`: the running statement's values,
    /// merged when it succeeds ("failed statement need to rollback").
    current_stmt_pessimistic_lock_cache: KeyMap,
}

/// Every lock and point read of a pessimistic statement looks keys up here:
/// foldhash (seeded per process, as Go seeds its map hash), not SipHash.
type KeyMap = HashMap<Vec<u8>, Option<Vec<u8>>, foldhash::quality::RandomState>;

impl PessimisticLockCache {
    fn state(&self) -> tidb_goruntime::sync::MutexGuard<'_, CacheState> {
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Go `GetKeyInPessimisticLockCache`: the running statement's entry
    /// first; `None` when the key is not cached.
    #[must_use]
    pub fn get_key_in_pessimistic_lock_cache(&self, key: &[u8]) -> Option<Option<Vec<u8>>> {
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
    }

    /// Go `FlushStmtPessimisticLockCache`: a successful statement's values
    /// join the transaction's.
    pub fn flush_stmt_pessimistic_lock_cache(&self) {
        let mut state = self.state();
        let current = std::mem::take(&mut state.current_stmt_pessimistic_lock_cache);
        state.pessimistic_lock_cache.extend(current);
    }

    /// Go `TxnCtx.CurrentStmtPessimisticLockCache = nil`: a failed or retried
    /// statement's values go.
    pub fn clear_current_stmt_pessimistic_lock_cache(&self) {
        self.state().current_stmt_pessimistic_lock_cache.clear();
    }
}
