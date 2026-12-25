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

//! A service that Go keeps in one process variable and a multi-keyspace
//! node keeps once per keyspace runtime
//! (`rust/docs/design/2026-11-24-multi-keyspace-server.md`, §6.10).
//!
//! The runtime owns the service through its [`Bound`] handle; the slot is
//! only an index. Its key is the [`VardefSnapshot`] of the runtime, which a
//! session enters while it runs a statement and a DDL step enters for its
//! job ([`snapshot::enter`](crate::snapshot::enter)), and which
//! [`snapshot::inherit`](crate::snapshot::inherit) hands to other threads.
//! So code below the session tiers finds the service of the keyspace it
//! works for. Without an entered snapshot, or after the runtime retired,
//! there is no service: never another keyspace's.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Weak};

use tidb_goruntime::sync::RwLock;

use crate::snapshot::{self, VardefSnapshot};

struct Entry<T: ?Sized> {
    /// Keeps the key's address in use while the entry is in the index.
    scope: Arc<VardefSnapshot>,
    service: Arc<T>,
}

type Index<T> = RwLock<HashMap<usize, Weak<Entry<T>>>>;

/// The services of one kind, one for each open runtime.
pub struct RuntimeSlot<T: ?Sized + 'static> {
    live: LazyLock<Index<T>>,
}

/// A runtime's hold on its service. The runtime drops it when it retires;
/// a statement that has the service already keeps its own reference.
#[must_use = "the service leaves its slot when the handle drops"]
pub struct Bound<T: ?Sized + 'static> {
    slot: &'static RuntimeSlot<T>,
    entry: Arc<Entry<T>>,
}

fn key(scope: &Arc<VardefSnapshot>) -> usize {
    Arc::as_ptr(scope) as usize
}

impl<T: ?Sized + 'static> RuntimeSlot<T> {
    /// A slot without services, for a `static`.
    #[must_use]
    pub const fn new() -> Self {
        Self { live: LazyLock::new(|| RwLock::new(HashMap::new())) }
    }

    /// Makes `service` the one of the runtime whose snapshot is `scope`.
    ///
    /// # Errors
    /// That runtime has one already.
    pub fn bind(&'static self, scope: Arc<VardefSnapshot>, service: Arc<T>) -> Result<Bound<T>, String> {
        let entry = Arc::new(Entry { scope, service });
        let mut live = self.live.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        let slot = live.entry(key(&entry.scope)).or_default();
        if slot.strong_count() > 0 {
            return Err("the keyspace runtime has this service already".to_owned());
        }
        *slot = Arc::downgrade(&entry);
        drop(live);
        Ok(Bound { slot: self, entry })
    }

    /// The service of the runtime whose snapshot this thread entered.
    #[must_use]
    pub fn current(&self) -> Option<Arc<T>> {
        let scope = snapshot::entered()?;
        let live = self.live.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = live.get(&key(&scope))?.upgrade()?;
        Some(Arc::clone(&entry.service))
    }

    /// The services of every open runtime, for a caller that acts for the
    /// process (the status port).
    #[must_use]
    pub fn all(&self) -> Vec<Arc<T>> {
        let live = self.live.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        live.values().filter_map(Weak::upgrade).map(|entry| Arc::clone(&entry.service)).collect()
    }
}

impl<T: ?Sized + 'static> Default for RuntimeSlot<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: ?Sized + 'static> Drop for Bound<T> {
    fn drop(&mut self) {
        let mut live = self.slot.live.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        live.remove(&key(&self.entry.scope));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    static SLOT: RuntimeSlot<str> = RuntimeSlot::new();

    fn current() -> Option<String> {
        SLOT.current().map(|service| (*service).to_owned())
    }

    /// Each scope reaches its own service, on the threads it hands its scope
    /// to as well. Opening or retiring one runtime changes nothing for the
    /// other, and a thread without a scope reaches none.
    #[test]
    fn each_runtime_reaches_its_own_service() {
        let a = snapshot::process();
        let b = Arc::new(VardefSnapshot::per_keyspace());
        let first = SLOT.bind(a.clone(), "a".into()).unwrap();
        let second = SLOT.bind(b.clone(), "b".into()).unwrap();
        assert_eq!(current(), None);
        assert!(SLOT.bind(a.clone(), "again".into()).is_err());
        assert_eq!(SLOT.all().len(), 2);

        let _a = snapshot::enter(a.clone());
        assert_eq!(current().as_deref(), Some("a"));
        {
            let _b = snapshot::enter(b.clone());
            assert_eq!(current().as_deref(), Some("b"));
            std::thread::scope(|threads| {
                threads.spawn(snapshot::inherit(|| assert_eq!(current().as_deref(), Some("b"))));
                threads.spawn(|| assert_eq!(current(), None));
            });
            let held = SLOT.current().unwrap();
            drop(second);
            assert_eq!(current(), None);
            assert_eq!(&*held, "b");
            // The keyspace opens again.
            let _again = SLOT.bind(b, "b2".into()).unwrap();
            assert_eq!(current().as_deref(), Some("b2"));
        }
        assert_eq!(current().as_deref(), Some("a"));
        drop(first);
        assert_eq!(current(), None);
    }
}
