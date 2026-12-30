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

//! The lock hand-off a statement attempt shares between its locking
//! operators and its owner: the wait policy the operators lock with, and the
//! unchanged keys the owner locks after them.

use std::collections::BTreeMap;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use tidb_kv::transaction::LockWaitTime;


/// Go `LazyTxn.LockKeys`'s `updateState(TxnLockAcquiring)` / back to
/// `TxnRunning`: told `true` before a lock request and `false` after it, so
/// `information_schema.TIDB_TRX` shows the transaction waiting on a lock.
#[derive(Clone)]
pub struct LockStateObserver(Arc<dyn Fn(bool) + Send + Sync>);

impl LockStateObserver {
    /// Wraps the session's transaction-state publisher.
    pub fn new(observe: impl Fn(bool) + Send + Sync + 'static) -> Self {
        Self(Arc::new(observe))
    }

    /// Publishes whether a lock request is in flight.
    pub fn set(&self, acquiring: bool) {
        (self.0)(acquiring);
    }
}

impl std::fmt::Debug for LockStateObserver {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("LockStateObserver")
    }
}

/// Go `TransactionContext.unchangedKeys` of one statement attempt, with what
/// its locking operators read from the session. The owner must drain the keys
/// at every attempt boundary, including errors.
#[derive(Clone, Debug)]
pub struct SelectedLockKeys {
    /// Each key and whether it is locked in share mode.
    unchanged_keys: Arc<Mutex<BTreeMap<Vec<u8>, bool>>>,
    default_wait: LockWaitTime,
    /// Go `IsPessimisticReadConsistency`: a read-committed transaction's
    /// locking point reads read first and lock only the rows they found.
    read_committed: bool,
    /// See [`LockStateObserver`].
    lock_state: Option<LockStateObserver>,
}

/// What one statement attempt left for its owner's lock step.
#[derive(Debug, Default)]
pub struct TakenLocks {
    /// Go `TransactionContext.CollectUnchangedKeysForXLock`: matched rows an UPDATE left
    /// as they were, which Go's `handlePessimisticDML` locks together with
    /// the keys the statement wrote.
    pub unchanged: Vec<Vec<u8>>,
    /// Go `TransactionContext.CollectUnchangedKeysForSLock`: a foreign-key check's keys,
    /// locked in share mode under `tidb_foreign_key_check_in_shared_lock`.
    pub unchanged_shared: Vec<Vec<u8>>,
}

impl Default for SelectedLockKeys {
    fn default() -> Self {
        Self::new(LockWaitTime::default())
    }
}

impl SelectedLockKeys {
    /// Captures the session policy shared by this attempt's locking operators.
    pub fn new(default_wait: LockWaitTime) -> Self {
        Self {
            unchanged_keys: Arc::default(),
            default_wait,
            read_committed: false,
            lock_state: None,
        }
    }

    /// See [`LockStateObserver`].
    pub fn lock_state(&self) -> Option<LockStateObserver> {
        self.lock_state.clone()
    }

    /// Go `IsPessimisticReadConsistency` for this attempt's transaction.
    pub fn is_pessimistic_read_consistency(&self) -> bool {
        self.read_committed
    }

    /// This statement's SET-able innodb_lock_wait_timeout.
    pub fn default_wait(&self) -> LockWaitTime {
        self.default_wait
    }

    /// Adds a matched DML row that needs a lock even without a mutation.
    pub fn insert(&self, key: Vec<u8>) {
        self.add_unchanged_key_for_lock(key, false);
    }

    /// Go `TransactionContext.AddUnchangedKeyForLock(key, shared)`: a key
    /// stays shared only while every add of it is shared.
    pub fn add_unchanged_key_for_lock(&self, key: Vec<u8>, shared: bool) {
        let mut keys = self.unchanged_keys.lock().unwrap_or_else(|p| p.into_inner());
        let entry = keys.entry(key).or_insert(shared);
        *entry = shared && *entry;
    }

    /// Drains the attempt's unchanged keys, in encoded-key order.
    pub fn take_all(&self) -> TakenLocks {
        let keys = std::mem::take(&mut *self.unchanged_keys.lock().unwrap_or_else(|p| p.into_inner()));
        let (shared, exclusive): (Vec<_>, Vec<_>) = keys.into_iter().partition(|(_, shared)| *shared);
        TakenLocks {
            unchanged: exclusive.into_iter().map(|(key, _)| key).collect(),
            unchanged_shared: shared.into_iter().map(|(key, _)| key).collect(),
        }
    }
}

/// A session's [`SelectedLockKeys`], one statement attempt after another.
#[derive(Debug, Default)]
pub struct SessionLockKeys {
    /// The running attempt's; `None` when nothing it reads takes a lock.
    pub current: Option<SelectedLockKeys>,
    /// What the next attempt takes over.
    next: SelectedLockKeys,
}

impl SessionLockKeys {
    /// Publishes lock acquisition to the session's transaction state.
    pub fn set_lock_state_observer(&mut self, observer: LockStateObserver) {
        self.next.lock_state = Some(observer);
    }

    /// An attempt starts, with no keys and the policy its locking operators
    /// read. It takes the last one's key map over once nothing holds that.
    pub fn begin(&mut self, default_wait: LockWaitTime, read_committed: bool) {
        self.current = None;
        match Arc::get_mut(&mut self.next.unchanged_keys) {
            Some(keys) => keys.get_mut().unwrap_or_else(|p| p.into_inner()).clear(),
            None => self.next.unchanged_keys = Arc::default(),
        }
        self.next.default_wait = default_wait;
        self.next.read_committed = read_committed;
        self.current = Some(self.next.clone());
    }
}
