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

//! The slice of `github.com/jellydator/ttlcache/v3` (v3.0.1) TiDB uses:
//! `WithTTL`, `WithCapacity`, `WithDisableTouchOnHit`, `Set`, `Get`, `Delete`,
//! `Items`, `DeleteExpired`, `Start` / `Stop` and the insertion / eviction
//! subscriptions.
//!
//! Two differences from the library, both at its edges: the subscription
//! functions run on the caller's thread after the cache lock is released
//! (the library starts a goroutine per event), and `Set` over a key whose
//! item has expired but not yet been cleaned evicts that item first (the
//! library leaves it in its LRU list, where its later eviction deletes the
//! new item's map entry).

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use tidb_goruntime::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

/// `ttlcache.EvictionReason`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvictionReason {
    /// `EvictionReasonDeleted`.
    Deleted,
    /// `EvictionReasonCapacityReached`.
    CapacityReached,
    /// `EvictionReasonExpired`.
    Expired,
}

struct Item<V> {
    value: V,
    /// `Item.ttl`; zero for an item without TTL.
    ttl: Duration,
    /// `Item.expiresAt`; `None` for an item without TTL.
    expires_at: Option<Instant>,
    /// The item's place in the LRU list: larger is more recent.
    lru: u64,
}

impl<V> Item<V> {
    fn is_expired(&self, now: Instant) -> bool {
        self.expires_at.is_some_and(|at| at < now)
    }
}

struct Items<V> {
    values: HashMap<String, Item<V>>,
    /// `items.lru`, from least to most recent.
    lru: BTreeMap<u64, String>,
    /// `items.expQueue`: the items with a TTL by expiry, each by its place in
    /// the LRU list.
    expirations: BTreeSet<(Instant, u64)>,
    next_lru: u64,
    stopped: bool,
}

impl<V> Items<V> {
    /// `lru.MoveToFront` and `updateExpirations`: `key` becomes the most
    /// recent and expires at `expires_at`.
    fn place(&mut self, key: &str, expires_at: Option<Instant>) {
        self.next_lru += 1;
        let lru = self.next_lru;
        let item = self.values.get_mut(key).expect("a placed item is in the cache");
        let old = (std::mem::replace(&mut item.lru, lru), std::mem::replace(&mut item.expires_at, expires_at));
        self.forget(old);
        self.lru.insert(lru, key.to_owned());
        self.expirations.extend(expires_at.map(|at| (at, lru)));
    }

    fn forget(&mut self, (lru, expires_at): (u64, Option<Instant>)) {
        self.lru.remove(&lru);
        if let Some(at) = expires_at {
            self.expirations.remove(&(at, lru));
        }
    }
}

type InsertionFn<V> = Box<dyn Fn(&V) + Send + Sync>;
type EvictionFn<V> = Box<dyn Fn(EvictionReason, &V) + Send + Sync>;

/// `ttlcache.Cache[string, V]`.
pub struct Cache<V> {
    /// `WithTTL`; zero is `NoTTL`.
    ttl: Duration,
    capacity: usize,
    /// Not `WithDisableTouchOnHit`: a hit starts the item's TTL anew.
    touch_on_hit: bool,
    items: Mutex<Items<V>>,
    /// `items.timerCh`: wakes `Start` when the earliest expiry may move.
    timer: Condvar,
    insertion: Mutex<Vec<InsertionFn<V>>>,
    eviction: Mutex<Vec<EvictionFn<V>>>,
}

/// The events one locked operation produced, delivered after unlocking.
struct Events<V> {
    inserted: Vec<V>,
    evicted: Vec<(EvictionReason, V)>,
}

impl<V: Clone> Cache<V> {
    /// `ttlcache.New(WithTTL(ttl), WithCapacity(capacity))`; a zero `ttl` is
    /// `NoTTL`.
    pub fn new(ttl: Duration, capacity: usize) -> Self {
        Self {
            ttl,
            capacity,
            touch_on_hit: true,
            items: Mutex::new(Items {
                values: HashMap::new(),
                lru: BTreeMap::new(),
                expirations: BTreeSet::new(),
                next_lru: 0,
                stopped: false,
            }),
            timer: Condvar::new(),
            insertion: Mutex::new(Vec::new()),
            eviction: Mutex::new(Vec::new()),
        }
    }

    /// `WithDisableTouchOnHit`.
    #[must_use]
    pub fn disable_touch_on_hit(mut self) -> Self {
        self.touch_on_hit = false;
        self
    }

    /// `OnInsertion`.
    pub fn on_insertion(&self, callback: impl Fn(&V) + Send + Sync + 'static) {
        self.insertion.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(Box::new(callback));
    }

    /// `OnEviction`.
    pub fn on_eviction(&self, callback: impl Fn(EvictionReason, &V) + Send + Sync + 'static) {
        self.eviction.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(Box::new(callback));
    }

    fn lock(&self) -> tidb_goruntime::sync::MutexGuard<'_, Items<V>> {
        self.items.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn deliver(&self, events: Events<V>) {
        if !events.inserted.is_empty() {
            let callbacks = self.insertion.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            for value in &events.inserted {
                for callback in callbacks.iter() {
                    callback(value);
                }
            }
        }
        if !events.evicted.is_empty() {
            let callbacks = self.eviction.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            for (reason, value) in &events.evicted {
                for callback in callbacks.iter() {
                    callback(*reason, value);
                }
            }
        }
    }

    fn evict(items: &mut Items<V>, key: &str, reason: EvictionReason, events: &mut Events<V>) {
        if let Some(item) = items.values.remove(key) {
            items.forget((item.lru, item.expires_at));
            events.evicted.push((reason, item.value));
        }
    }

    /// `Set`: a zero `ttl` is the cache's own (`DefaultTTL`).
    pub fn set(&self, key: &str, value: V, ttl: Duration) {
        let mut events = Events { inserted: Vec::new(), evicted: Vec::new() };
        {
            let mut items = self.lock();
            let now = Instant::now();
            let ttl = if ttl.is_zero() { self.ttl } else { ttl };
            if items.values.get(key).is_some_and(|item| !item.is_expired(now)) {
                // update/overwrite an existing item
                let item = items.values.get_mut(key).expect("checked above");
                item.value = value;
                item.ttl = ttl;
            } else {
                Self::evict(&mut items, key, EvictionReason::Expired, &mut events);
                if self.capacity != 0 && items.values.len() >= self.capacity {
                    // delete the oldest item
                    if let Some((_, oldest)) = items.lru.first_key_value() {
                        let oldest = oldest.clone();
                        Self::evict(&mut items, &oldest, EvictionReason::CapacityReached, &mut events);
                    }
                }
                events.inserted.push(value.clone());
                items.values.insert(key.to_owned(), Item { value, ttl, expires_at: None, lru: 0 });
            }
            items.place(key, (!ttl.is_zero()).then(|| now + ttl));
        }
        self.timer.notify_all();
        self.deliver(events);
    }

    /// `Get`: the live item, which becomes the most recent and, unless
    /// [`Self::disable_touch_on_hit`], lives its TTL again.
    pub fn get(&self, key: &str) -> Option<V> {
        let mut items = self.lock();
        let now = Instant::now();
        let item = items.values.get(key).filter(|item| !item.is_expired(now))?;
        let value = item.value.clone();
        let expires_at =
            if self.touch_on_hit && !item.ttl.is_zero() { Some(now + item.ttl) } else { item.expires_at };
        items.place(key, expires_at);
        Some(value)
    }

    /// `Delete`.
    pub fn delete(&self, key: &str) {
        let mut events = Events { inserted: Vec::new(), evicted: Vec::new() };
        Self::evict(&mut self.lock(), key, EvictionReason::Deleted, &mut events);
        self.deliver(events);
    }

    /// `Items`: the live items.
    pub fn items(&self) -> Vec<V> {
        let items = self.lock();
        let now = Instant::now();
        items.values.values().filter(|item| !item.is_expired(now)).map(|item| item.value.clone()).collect()
    }

    /// `DeleteExpired`.
    pub fn delete_expired(&self) {
        let mut events = Events { inserted: Vec::new(), evicted: Vec::new() };
        {
            let mut items = self.lock();
            let now = Instant::now();
            while let Some(&(at, lru)) = items.expirations.first() {
                if at >= now {
                    break;
                }
                let key = items.lru[&lru].clone();
                Self::evict(&mut items, &key, EvictionReason::Expired, &mut events);
            }
        }
        self.deliver(events);
    }

    /// `Start`: deletes expired items as they expire until [`Self::stop`].
    pub fn start(&self) {
        loop {
            let items = self.lock();
            if items.stopped {
                return;
            }
            // `NoTTL` with nothing to expire waits an hour.
            let wait = items
                .expirations
                .first()
                .map_or(Duration::from_secs(3600), |(at, _)| {
                    at.saturating_duration_since(Instant::now()).max(Duration::from_micros(1))
                });
            let (items, timeout) =
                self.timer.wait_timeout(items, wait).unwrap_or_else(std::sync::PoisonError::into_inner);
            if items.stopped {
                return;
            }
            drop(items);
            if timeout.timed_out() {
                self.delete_expired();
            }
        }
    }

    /// `Stop`.
    pub fn stop(&self) {
        self.lock().stopped = true;
        self.timer.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tidb_goruntime::sync::Mutex as StdMutex;

    #[test]
    fn capacity_evicts_the_least_recently_used_and_get_counts_as_a_use() {
        let cache = Cache::new(Duration::ZERO, 2);
        let evicted = Arc::new(StdMutex::new(Vec::new()));
        let seen = Arc::clone(&evicted);
        cache.on_eviction(move |reason, value: &i32| seen.lock().unwrap().push((reason, *value)));
        cache.set("a", 1, Duration::ZERO);
        cache.set("b", 2, Duration::ZERO);
        // `a` becomes the most recent.
        assert_eq!(cache.get("a"), Some(1));
        cache.set("c", 3, Duration::ZERO);
        assert_eq!(*evicted.lock().unwrap(), [(EvictionReason::CapacityReached, 2)]);
        assert_eq!(cache.get("b"), None);
        // Overwriting is no insertion and no eviction.
        cache.set("a", 10, Duration::ZERO);
        assert_eq!(cache.get("a"), Some(10));
        assert_eq!(evicted.lock().unwrap().len(), 1);
        cache.delete("a");
        assert_eq!(evicted.lock().unwrap()[1], (EvictionReason::Deleted, 10));
    }

    #[test]
    fn expired_items_vanish_from_get_and_items_then_evict() {
        let cache = Arc::new(Cache::new(Duration::ZERO, 10));
        let evicted = Arc::new(StdMutex::new(Vec::new()));
        let seen = Arc::clone(&evicted);
        cache.on_eviction(move |reason, value: &i32| seen.lock().unwrap().push((reason, *value)));
        let inserted = Arc::new(StdMutex::new(0));
        let count = Arc::clone(&inserted);
        cache.on_insertion(move |_| *count.lock().unwrap() += 1);
        cache.set("short", 1, Duration::from_millis(30));
        cache.set("forever", 2, Duration::ZERO);
        let cleaner = {
            let cache = Arc::clone(&cache);
            std::thread::spawn(move || cache.start())
        };
        tidb_goruntime::proc::sleep(Duration::from_millis(60));
        assert_eq!(cache.get("short"), None);
        assert_eq!(cache.items(), [2]);
        let deadline = Instant::now() + Duration::from_secs(5);
        while evicted.lock().unwrap().is_empty() {
            assert!(Instant::now() < deadline);
            tidb_goruntime::proc::sleep(Duration::from_millis(5));
        }
        assert_eq!(*evicted.lock().unwrap(), [(EvictionReason::Expired, 1)]);
        assert_eq!(*inserted.lock().unwrap(), 2);
        cache.stop();
        cleaner.join().unwrap();
    }

    /// `Get` starts the TTL anew, unless `WithDisableTouchOnHit`.
    #[test]
    fn a_hit_extends_an_items_life() {
        let ttl = Duration::from_millis(400);
        let touched = Cache::new(ttl, 2);
        let untouched = Cache::new(ttl, 2).disable_touch_on_hit();
        for cache in [&touched, &untouched] {
            cache.set("a", 1, Duration::ZERO);
        }
        let start = Instant::now();
        while start.elapsed() < ttl + ttl / 2 {
            touched.get("a");
            untouched.get("a");
            tidb_goruntime::proc::sleep(Duration::from_millis(5));
        }
        assert_eq!((touched.get("a"), untouched.get("a")), (Some(1), None));
    }
}
