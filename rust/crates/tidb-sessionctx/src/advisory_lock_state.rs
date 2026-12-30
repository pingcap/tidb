// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use tidb_goruntime::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

/// A backend failure while acquiring or inspecting an advisory lock.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AdvisoryLockError {
    /// The requested wait budget elapsed while another session held the lock.
    Timeout,
    /// The storage lock manager detected a deadlock.
    Deadlock,
    /// The lock backend could not complete the operation.
    Internal(String),
}

impl fmt::Display for AdvisoryLockError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timeout => formatter.write_str("advisory lock wait timed out"),
            Self::Deadlock => formatter.write_str("advisory lock deadlock"),
            Self::Internal(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for AdvisoryLockError {}

/// One acquired backend lock. Dropping it must release the physical lock.
pub trait AdvisoryLockLease: Send {
    /// Releases the physical lock now.
    fn release(self: Box<Self>);
}

/// The shared authority that arbitrates lock names between sessions.
pub trait AdvisoryLockService: Send + Sync {
    /// Acquires `name`, waiting at most `timeout`.
    fn acquire(
        &self,
        name: &str,
        timeout: Duration,
    ) -> Result<Box<dyn AdvisoryLockLease>, AdvisoryLockError>;

    /// Returns whether some session currently owns `name`. Backends report an
    /// inspection failure as used, matching Go's `IsUsedAdvisoryLock`.
    fn is_used(&self, name: &str) -> bool;
}

#[derive(Debug, Default)]
struct LocalAdvisoryLocks {
    names: Mutex<HashSet<String>>,
    changed: Condvar,
}

/// Process-local backend used by the in-memory pipeline engine.
#[derive(Clone, Debug, Default)]
pub struct LocalAdvisoryLockService(Arc<LocalAdvisoryLocks>);

struct LocalAdvisoryLockLease {
    service: Arc<LocalAdvisoryLocks>,
    name: String,
}

impl Drop for LocalAdvisoryLockLease {
    fn drop(&mut self) {
        let mut names = self
            .service
            .names
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if names.remove(&self.name) {
            self.service.changed.notify_all();
        }
    }
}

impl AdvisoryLockLease for LocalAdvisoryLockLease {
    fn release(self: Box<Self>) {
        drop(self);
    }
}

impl AdvisoryLockService for LocalAdvisoryLockService {
    fn acquire(
        &self,
        name: &str,
        timeout: Duration,
    ) -> Result<Box<dyn AdvisoryLockLease>, AdvisoryLockError> {
        let started = Instant::now();
        let mut names = self
            .0
            .names
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while names.contains(name) {
            let remaining = timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(AdvisoryLockError::Timeout);
            }
            let (next, wait) = self
                .0
                .changed
                .wait_timeout(names, remaining)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            names = next;
            if wait.timed_out() && names.contains(name) {
                return Err(AdvisoryLockError::Timeout);
            }
        }
        names.insert(name.to_owned());
        Ok(Box::new(LocalAdvisoryLockLease {
            service: Arc::clone(&self.0),
            name: name.to_owned(),
        }))
    }

    fn is_used(&self, name: &str) -> bool {
        self.0
            .names
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(name)
    }
}

struct HeldLock {
    references: usize,
    owner: u64,
    lease: Box<dyn AdvisoryLockLease>,
}

struct AdvisoryLockSessionState {
    service: Arc<dyn AdvisoryLockService>,
    /// Go `ShowProcess().ID`: the connection this session serves, 0 for none.
    owner: u64,
    /// Go `session.advisoryLockOwnerID`: the stable non-zero owner ID cached
    /// by the first lock, 0 until then.
    owner_id: u64,
    held: HashMap<String, HeldLock>,
}

/// Go `internalAdvisoryLockOwnerIDBase`.
const INTERNAL_ADVISORY_LOCK_OWNER_ID_BASE: u64 = 1 << 32;

/// Go `internalAdvisoryLockOwnerIDAlloc`.
static INTERNAL_ADVISORY_LOCK_OWNER_ID_ALLOC: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

impl AdvisoryLockSessionState {
    /// Go `session.getAdvisoryLockOwner`.
    fn get_advisory_lock_owner(&mut self) -> u64 {
        if self.owner_id != 0 {
            return self.owner_id;
        }
        let mut owner_id = self.owner;
        if owner_id == 0 {
            // Keep fallback IDs even and above uint32, outside both GCID
            // formats. The counter is process-local, so these IDs are not
            // globally unique. Lock exclusion, reentrancy and release do not
            // require globally unique owner IDs. Only the holding session
            // reports this ID; other sessions report 1.
            let next = INTERNAL_ADVISORY_LOCK_OWNER_ID_ALLOC.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            owner_id = INTERNAL_ADVISORY_LOCK_OWNER_ID_BASE + (next << 1);
        }
        self.owner_id = owner_id;
        owner_id
    }
}

/// One SQL session's advisory-lock ownership and reference counts.
#[derive(Clone)]
pub struct AdvisoryLockSession(Arc<Mutex<AdvisoryLockSessionState>>);

impl fmt::Debug for AdvisoryLockSession {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        formatter
            .debug_struct("AdvisoryLockSession")
            .field("owner", &state.owner)
            .field("held", &state.held.len())
            .finish()
    }
}

impl Default for AdvisoryLockSession {
    fn default() -> Self {
        Self::new(Arc::new(LocalAdvisoryLockService::default()))
    }
}

impl AdvisoryLockSession {
    /// The address of the shared state: equal for two handles on one state.
    #[must_use]
    pub fn identity(&self) -> usize {
        std::sync::Arc::as_ptr(&self.0) as *const () as usize
    }

    /// Whether this session owns any advisory lock, including recursive holds.
    #[must_use]
    pub fn has_locks(&self) -> bool {
        !self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).held.is_empty()
    }

    /// Creates session ownership over `service`.
    #[must_use]
    pub fn new(service: Arc<dyn AdvisoryLockService>) -> Self {
        Self(Arc::new(Mutex::new(AdvisoryLockSessionState {
            service,
            owner: 0,
            owner_id: 0,
            held: HashMap::new(),
        })))
    }

    /// Sets the connection identifier (Go `ShowProcess().ID`) the first lock
    /// takes as this session's owner ID, which `IS_USED_LOCK` reports.
    pub fn set_owner(&self, owner: u64) {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .owner = owner;
    }

    /// Acquires or reference-increments `name`.
    pub fn acquire(&self, name: &str, timeout: Duration) -> Result<(), AdvisoryLockError> {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(held) = state.held.get_mut(name) {
            held.references = held.references.saturating_add(1);
            return Ok(());
        }
        let lease = state.service.acquire(name, timeout)?;
        let owner = state.get_advisory_lock_owner();
        state.held.insert(
            name.to_owned(),
            HeldLock {
                references: 1,
                owner,
                lease,
            },
        );
        Ok(())
    }

    /// Returns the source-visible owner: this connection's id, `1` for a
    /// different owner, or `None` when the name is free.
    pub fn owner(&self, name: &str) -> Option<u64> {
        let state = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(held) = state.held.get(name) {
            return Some(held.owner);
        }
        state.service.is_used(name).then_some(1)
    }

    /// Decrements this session's reference count, releasing at zero.
    #[must_use]
    pub fn release(&self, name: &str) -> bool {
        let lease = {
            let mut state = self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(held) = state.held.get_mut(name) else {
                return false;
            };
            held.references -= 1;
            if held.references > 0 {
                return true;
            }
            state.held.remove(name).map(|held| held.lease)
        };
        if let Some(lease) = lease {
            lease.release();
        }
        true
    }

    /// Go `session.Close`'s `advisoryLockOwnerID.Store(0)`.
    pub fn reset_owner_id(&self) {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .owner_id = 0;
    }

    /// Releases every unique lock and returns the total reference count.
    pub fn release_all(&self) -> usize {
        let held = std::mem::take(
            &mut self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .held,
        );
        let count = held.values().map(|lock| lock.references).sum();
        for lock in held.into_values() {
            lock.lease.release();
        }
        count
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn references_and_cross_session_contention_share_one_authority() {
        let service: Arc<dyn AdvisoryLockService> = Arc::new(LocalAdvisoryLockService::default());
        let first = AdvisoryLockSession::new(Arc::clone(&service));
        let second = AdvisoryLockSession::new(service);
        first.set_owner(42);
        second.set_owner(7);

        first.acquire("a", Duration::ZERO).unwrap();
        first.acquire("a", Duration::ZERO).unwrap();
        assert_eq!(first.owner("a"), Some(42));
        assert_eq!(second.owner("a"), Some(1));
        assert_eq!(
            second.acquire("a", Duration::ZERO),
            Err(AdvisoryLockError::Timeout)
        );
        assert!(first.release("a"));
        assert_eq!(second.owner("a"), Some(1));
        assert_eq!(first.release_all(), 1);
        second.acquire("a", Duration::ZERO).unwrap();
    }

    #[test]
    fn a_waiting_local_session_wakes_when_the_owner_releases() {
        let service = Arc::new(LocalAdvisoryLockService::default());
        let held = service.acquire("a", Duration::ZERO).unwrap();
        let waiter = {
            let service = Arc::clone(&service);
            std::thread::spawn(move || {
                let acquired = service
                    .acquire("a", Duration::from_secs(1))
                    .expect("the waiter acquires");
                acquired.release();
            })
        };

        tidb_goruntime::proc::sleep(Duration::from_millis(20));
        held.release();
        waiter.join().unwrap();
        assert!(!service.is_used("a"));
    }

    /// Go `TestAdvisoryLockWithoutProcessInfo`.
    #[test]
    fn test_advisory_lock_without_process_info() {
        let session = AdvisoryLockSession::default();
        let lock_name = "TestAdvisoryLockWithoutProcessInfo";
        assert_eq!(session.owner(lock_name), None);
        session.acquire(lock_name, Duration::from_secs(1)).unwrap();
        let owner_id = session.owner(lock_name).unwrap();
        assert_ne!(owner_id, 0);
        assert!(owner_id > INTERNAL_ADVISORY_LOCK_OWNER_ID_BASE && owner_id % 2 == 0, "{owner_id}");

        // Executing SQL must not change the owner of later locks on this session.
        session.set_owner(12345);
        let second = format!("{lock_name}-second");
        session.acquire(&second, Duration::from_secs(1)).unwrap();
        assert_eq!(session.owner(&second), Some(owner_id));
        assert!(session.release(lock_name));
        assert!(session.release(&second));
        assert_eq!(session.owner(lock_name), None);

        // A closed session takes a fresh owner ID.
        session.reset_owner_id();
        session.acquire(lock_name, Duration::from_secs(1)).unwrap();
        assert_eq!(session.owner(lock_name), Some(12345));
    }

    /// Go `TestAdvisoryLockUsesProcessInfoOwner`.
    #[test]
    fn test_advisory_lock_uses_process_info_owner() {
        const CONN_ID: u64 = 12345;
        let session = AdvisoryLockSession::default();
        session.set_owner(CONN_ID);
        session.acquire("TestAdvisoryLockUsesProcessInfoOwner", Duration::from_secs(1)).unwrap();
        assert_eq!(session.owner("TestAdvisoryLockUsesProcessInfoOwner"), Some(CONN_ID));
        assert!(session.release("TestAdvisoryLockUsesProcessInfoOwner"));
    }
}
