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

//! Go `pkg/statistics/handle/cache/internal/lfu`.

#![recursion_limit = "256"]

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use tidb_goruntime::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use tidb_log::{Field, Value};
use tidb_ristretto::{Cache, Callback, Config, Item};
use tidb_stats::{CopyIntent, Table};
use tidb_stats_handle_cache_metrics as metrics;
use tidb_zeropool::ThreadShards;

const KEY_SET_COUNT: usize = 256;

type Tables = HashMap<i64, Arc<Table>, foldhash::fast::RandomState>;

struct KeySetShard {
    shards: Vec<RwLock<Tables>>,
}

impl KeySetShard {
    fn new() -> Self {
        Self {
            shards: (0..KEY_SET_COUNT)
                .map(|_| RwLock::new(Tables::default()))
                .collect(),
        }
    }

    fn shard(&self, key: i64) -> &RwLock<Tables> {
        // `rem_euclid` keeps every i64 key in `[0, 256)`: identical to the
        // signed remainder for non-negative keys, and a valid shard for the
        // negative ids the cluster allocator can hand the stats cache (a
        // bare `%` wraps `as usize` into an out-of-bounds index — the
        // g-admin2 analyze panic).
        let index = key.rem_euclid(KEY_SET_COUNT as i64) as usize;
        &self.shards[index]
    }

    fn get(&self, key: i64) -> Option<Arc<Table>> {
        self.shard(key)
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&key)
            .cloned()
    }

    fn contains_key(&self, key: i64) -> bool {
        self.shard(key)
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&key)
    }

    fn put(&self, key: i64, table: Arc<Table>) {
        self.shard(key)
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key, table);
    }

    fn lock(&self, key: i64) -> RwLockWriteGuard<'_, Tables> {
        self.shard(key)
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Puts `new` in place of `old`. A table that was written after `old` stays,
    /// and a deleted one stays deleted.
    fn replace(&self, key: i64, old: &Arc<Table>, new: Arc<Table>) -> bool {
        let mut shard = self.lock(key);
        let replaced = shard.get(&key).is_some_and(|last| Arc::ptr_eq(last, old));
        if replaced {
            shard.insert(key, new);
        }
        replaced
    }

    fn remove(&self, key: i64) -> bool {
        self.lock(key).remove(&key).is_some()
    }

    fn values(&self) -> Vec<Arc<Table>> {
        self.shards
            .iter()
            .flat_map(|shard| {
                shard
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .values()
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| {
                shard
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .len()
            })
            .sum()
    }

    fn clear(&self) {
        for shard in &self.shards {
            *shard
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Tables::default();
        }
    }
}

// A nil value is Go's eviction trigger, not a statistics table.
type CachedTable = Option<Arc<Table>>;
type Primary = Cache<CachedTable>;

struct State {
    tables: KeySetShard,
    cost: AtomicI64,
    closed: AtomicBool,
    primary: OnceLock<Weak<Primary>>,
    // Pause a live primary handle at the precise shutdown race in tests.
    #[cfg(test)]
    before_trigger: tidb_goruntime::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    // Runs when a deletion is in the primary cache's buffer.
    #[cfg(test)]
    deletion_queued: tidb_goruntime::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl State {
    fn add_cost(&self, value: i64) {
        let cost = self
            .cost
            .fetch_add(value, Ordering::AcqRel)
            .wrapping_add(value);
        metrics::cost_gauge().set(cost as f64);
    }

    /// Returns false if the cache does not take the write: it closes, or its
    /// buffer of new tables is full. It calls no callback then.
    fn set(&self, cache: &Primary, table_id: i64, table: Arc<Table>) -> bool {
        let cost = table.memory_usage().total_tracking_mem_usage();
        self.add_cost(cost);
        let taken = cache.set(&table_id, Some(table), cost);
        if !taken && !self.closed.load(Ordering::Acquire) {
            self.add_cost(-cost);
        }
        taken
    }

    /// Writes the table to `tables` and to the primary cache. The lock makes
    /// the order of two writes the same in both. Without `replace` a table that
    /// is there stays. Returns false if the cache closes.
    fn put(&self, cache: &Primary, table_id: i64, table: &Arc<Table>, replace: bool) -> bool {
        let mut tables = self.tables.lock(table_id);
        if !replace && tables.contains_key(&table_id) {
            return true;
        }
        tables.insert(table_id, Arc::clone(table));
        self.offer(cache, table_id, table, tables)
    }

    /// Hands the last write of a table to the primary cache, under the lock.
    fn offer<'a>(
        &'a self,
        cache: &Primary,
        table_id: i64,
        table: &Arc<Table>,
        mut tables: RwLockWriteGuard<'a, Tables>,
    ) -> bool {
        while !self.set(cache, table_id, Arc::clone(table)) {
            // The thread that empties the buffer takes the lock in callbacks.
            drop(tables);
            if self.closed.load(Ordering::Acquire) {
                return false;
            }
            cache.wait();
            tables = self.tables.lock(table_id);
            if !tables.get(&table_id).is_some_and(|last| Arc::ptr_eq(last, table)) {
                // Another write came meanwhile.
                return true;
            }
        }
        true
    }

    /// Makes the primary cache hold the last table that was written, if it
    /// holds this table at all. Returns whether it does.
    fn settle(&self, cache: &Primary, table_id: i64) -> bool {
        let tables = self.tables.lock(table_id);
        let Some(resident) = cache.peek(&table_id).flatten() else {
            return false;
        };
        match tables.get(&table_id) {
            Some(last) if !Arc::ptr_eq(last, &resident) => {
                self.set(cache, table_id, Arc::clone(last))
            }
            _ => true,
        }
    }

    fn trigger_evict(&self) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let Some(cache) = self.primary.get().and_then(Weak::upgrade) else {
            return;
        };
        #[cfg(test)]
        {
            let hook = self.before_trigger.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        if self.cost.load(Ordering::Acquire) > cache.max_cost() {
            let key = -((rand::random::<u64>() & i64::MAX as u64) as i64);
            cache.set(&key, None, 0);
        }
    }

    fn drop_memory(&self, table_id: i64, table: &Arc<Table>) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        let dropped = Arc::new(table.copy_as(CopyIntent::AllDataWritable));
        dropped.hist_coll.drop_evicted();
        let cost = dropped.memory_usage().total_tracking_mem_usage();
        if self.tables.replace(table_id, table, dropped) {
            self.add_cost(cost);
        }
        self.trigger_evict();
    }

    fn drop_item(&self, item: &Item<CachedTable>) {
        if let Some(table) = item.value.as_ref().and_then(Option::as_ref) {
            self.drop_memory(item.key as i64, table);
        }
    }
}

#[derive(Clone)]
struct Callbacks(Arc<State>);

// Go recovers each callback separately so a bad eviction cannot kill the
// cache processor, and onExit still runs after a recovered onEvict/onReject.
fn recover_callback(name: &str, action: impl FnOnce()) {
    if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(action)) {
        tidb_logutil::bg_logger().warn(
            &format!("panic in {name}"),
            &[tidb_logutil::panic_field("error", &*panic), tidb_logutil::zap_stack()],
        );
    }
}

impl Callback<CachedTable> for Callbacks {
    fn on_exit(&self, value: CachedTable) {
        recover_callback("onExit", || {
            let Some(table) = value else { return };
            if self.0.closed.load(Ordering::Acquire) {
                return;
            }
            self.0.trigger_evict();
            self.0
                .add_cost(-table.memory_usage().total_tracking_mem_usage());
        });
    }

    fn on_evict(&self, item: &Item<CachedTable>) {
        recover_callback("onEvict", || {
            self.0.drop_item(item);
            metrics::evict_counter().inc();
        });
    }

    fn on_reject(&self, item: &Item<CachedTable>) {
        recover_callback("onReject", || {
            // Another write of this table was admitted first.
            let primary = self.0.primary.get().and_then(Weak::upgrade);
            if primary.is_some_and(|cache| self.0.settle(&cache, item.key as i64)) {
                return;
            }
            self.0.drop_item(item);
            metrics::reject_counter().inc();
        });
    }
}

/// Go `LFU`.
pub struct Lfu {
    state: Arc<State>,
    // Reads use their local lifetime gate. Close holds every shard through
    // the final primary drop/join so all concurrent closers observe completion.
    // Callbacks use State's weak primary reference and never acquire this gate.
    cache: Arc<ThreadShards<RwLock<Option<Arc<Primary>>>>>,
}

impl Lfu {
    /// Go `NewLFU`.
    pub fn new(total_mem_cost: i64) -> Result<Self, String> {
        Self::with_internal_cost(total_mem_cost, false)
    }

    fn with_internal_cost(total_mem_cost: i64, ignore_internal_cost: bool) -> Result<Self, String> {
        let mut cost = adjust_mem_cost(total_mem_cost)?;
        // Go's intest.InTest path avoids an oversized TinyLFU sketch when the
        // caller asks for the default quota. The test-only constructor passes
        // this same mode through `ignore_internal_cost`.
        if ignore_internal_cost && total_mem_cost == 0 {
            cost = 5_000_000;
        }
        metrics::capacity_gauge().set(cost as f64);
        let state = Arc::new(State {
            tables: KeySetShard::new(),
            cost: AtomicI64::new(0),
            closed: AtomicBool::new(false),
            primary: OnceLock::new(),
            #[cfg(test)]
            before_trigger: tidb_goruntime::sync::Mutex::new(None),
            #[cfg(test)]
            deletion_queued: tidb_goruntime::sync::Mutex::new(None),
        });
        let mut config = Config::new(
            usize::try_from((cost / 128).clamp(10, 1_000_000)).unwrap_or(10),
            cost,
            64,
        );
        config.ignore_internal_cost = ignore_internal_cost;
        config.metrics = ignore_internal_cost;
        config.callback = Arc::new(Callbacks(Arc::clone(&state)));
        let cache = Arc::new(Cache::new(config)?);
        state
            .primary
            .set(Arc::downgrade(&cache))
            .map_err(|_| "primary cache already initialized".to_owned())?;
        Ok(Self {
            state,
            cache: Arc::new(ThreadShards::new(|| RwLock::new(Some(Arc::clone(&cache))))),
        })
    }

    #[cfg(test)]
    fn new_for_test(total_mem_cost: i64) -> Result<Self, String> {
        Self::with_internal_cost(total_mem_cost, true)
    }

    fn primary(&self) -> RwLockReadGuard<'_, Option<Arc<Primary>>> {
        self.cache
            .local()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

}

fn adjust_mem_cost(total_mem_cost: i64) -> Result<i64, String> {
    if total_mem_cost != 0 {
        return Ok(total_mem_cost);
    }
    tidb_memory::mem_total()
        .map(|total| (total / 5).min(i64::MAX as u64) as i64)
        .map_err(|error| error.to_string())
}

#[allow(clippy::len_without_is_empty)] // Go's LFU has Len, but no IsEmpty.
impl Lfu {
    /// Go `Get`.
    ///
    /// `tables` answers, since it always has the last write. The primary cache can
    /// still hold an older one until its worker has seen the rest, so it only
    /// counts the use.
    pub fn get(&self, table_id: i64) -> Option<Arc<Table>> {
        self.touch(table_id);
        self.peek(table_id)
    }

    /// What [`Self::get`] answers, without counting a use of the table.
    pub fn peek(&self, table_id: i64) -> Option<Arc<Table>> {
        self.state.tables.get(table_id)
    }

    /// Go `Get` when the caller only uses the presence flag.
    pub fn contains_table(&self, table_id: i64) -> bool {
        self.touch(table_id);
        self.state.tables.contains_key(table_id)
    }

    fn touch(&self, table_id: i64) {
        if let Some(cache) = self.primary().as_ref() {
            cache.get_with(&table_id, |_| ());
        }
    }

    /// Go `Put`.
    ///
    /// The cache admits a new table in the background. A second write before the
    /// admission counts as a new table too, so the cache rejects it and keeps the
    /// first one. In Go, statistics that ANALYZE published right after it cached
    /// the `PseudoTable` are lost this way until the next ANALYZE. Here
    /// [`State::settle`] then replaces the first table.
    /// Go also drops a new table when the buffer is full. Here the write waits.
    pub fn put(&self, table_id: i64, table: Arc<Table>) -> bool {
        match self.primary().as_ref() {
            Some(cache) => self.state.put(cache, table_id, &table, true),
            None => {
                self.state.tables.put(table_id, table);
                false
            }
        }
    }

    /// Puts a table that the cache does not hold, and keeps the one it holds.
    pub fn put_if_absent(&self, table_id: i64, table: Arc<Table>) {
        if let Some(cache) = self.primary().as_ref() {
            self.state.put(cache, table_id, &table, false);
        }
    }

    /// Go `Del`: removes the table from both cache layers.
    pub fn del(&self, table_id: i64) {
        self.del_all(&[table_id]);
    }

    /// Removes the tables from both cache layers.
    ///
    /// The cache deletes a table once more when its worker comes to it, and that
    /// also takes a table that was written since. So this waits for the worker and
    /// then hands such a table to the cache again.
    pub fn del_all(&self, table_ids: &[i64]) {
        let held = |id: &&i64| self.state.tables.remove(**id);
        let removed: Vec<i64> = table_ids.iter().filter(held).copied().collect();
        let primary = self.primary();
        let Some(cache) = primary.as_ref().filter(|_| !removed.is_empty()) else {
            return;
        };
        // No lock is held here: the worker takes it in callbacks.
        for id in &removed {
            cache.del(id);
        }
        #[cfg(test)]
        {
            let hook = self.state.deletion_queued.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        cache.wait();
        for id in removed {
            let tables = self.state.tables.lock(id);
            if let Some(last) = tables.get(&id).cloned() {
                self.state.offer(cache, id, &last, tables);
            }
        }
    }

    /// Go `Cost`: the tracked memory usage of the cached tables.
    pub fn cost(&self) -> i64 {
        self.state.cost.load(Ordering::Acquire)
    }
    /// Go `Values`: all tables, including evicted tables whose column and index data was dropped.
    pub fn values(&self) -> Vec<Arc<Table>> {
        self.state.tables.values()
    }
    /// Go `Len`: the number of tables, including evicted tables.
    pub fn len(&self) -> usize {
        self.state.tables.len()
    }
    /// Go `SetCapacity`: sets the memory quota; 0 means 20% of the total memory.
    pub fn set_capacity(&self, capacity: i64) {
        let capacity = match adjust_mem_cost(capacity) {
            Ok(capacity) => capacity,
            Err(error) => {
                tidb_logutil::bg_logger().warn(
                    "adjustMemCost failed",
                    &[Field::new("error", Value::Str(error))],
                );
                return;
            }
        };
        let primary = self.primary();
        if let Some(cache) = primary.as_ref() {
            cache.update_max_cost(capacity);
        }
        self.state.trigger_evict();
        metrics::capacity_gauge().set(capacity as f64);
        metrics::cost_gauge().set(self.cost() as f64);
    }
    /// Go `Close`: clears the cache and stops the background workers; calls after the first do nothing.
    pub fn close(&self) {
        let mut shards: Vec<_> = self
            .cache
            .iter()
            .map(|shard| shard.write().unwrap_or_else(std::sync::PoisonError::into_inner))
            .collect();
        if self.state.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let mut owners = shards.iter_mut().filter_map(|shard| shard.take());
        if let Some(cache) = owners.next() {
            owners.for_each(drop);
            cache.clear();
            self.state.tables.clear();
            cache.close();
            // The shared cache joins both workers before this lifetime gate is
            // released, equivalent to Go's sync.Once Close body.
            drop(cache);
        }
    }
    /// Go `TriggerEvict`: evicts tables while the cost is above the memory quota.
    pub fn trigger_evict(&self) {
        // State's Weak upgrade must not outlive a public operation's guard.
        // Callbacks call State directly while Close drains their processor.
        let _primary = self.primary();
        self.state.trigger_evict();
    }
    /// Go `WaitForAsyncUpdates`.
    pub fn wait_for_async_updates(&self) {
        if let Some(cache) = self.primary().as_ref() {
            cache.wait();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_stats_handle_cache_internal_testutil::new_mock_statistics_table;

    #[test]
    fn public_eviction_operations_cannot_outlive_close() {
        use tidb_goruntime::chan as mpsc;
        use std::time::Duration;

        for set_capacity in [false, true] {
            let cache = Arc::new(Lfu::new_for_test(100).unwrap());
            let owner = Arc::downgrade(cache.primary().as_ref().unwrap());
            let (entered_tx, entered_rx) = mpsc::unbounded();
            let (release_tx, release_rx) = mpsc::unbounded();
            *cache.state.before_trigger.lock().unwrap() = Some(Box::new(move || {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            }));
            let operation = {
                let cache = Arc::clone(&cache);
                std::thread::spawn(move || {
                    if set_capacity {
                        cache.set_capacity(50);
                    } else {
                        cache.trigger_evict();
                    }
                })
            };
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let (closed_tx, closed_rx) = mpsc::unbounded();
            let closer = {
                let cache = Arc::clone(&cache);
                std::thread::spawn(move || {
                    cache.close();
                    closed_tx.send(()).unwrap();
                })
            };
            let premature = closed_rx.recv_timeout(Duration::from_millis(100)).is_ok();
            release_tx.send(()).unwrap();
            operation.join().unwrap();
            closer.join().unwrap();
            assert!(
                !premature,
                "Close returned with a live eviction handle (SetCapacity={set_capacity})"
            );
            assert!(owner.upgrade().is_none());
        }
    }

    #[test]
    fn close_waits_for_active_primary_operations_and_other_closers() {
        use tidb_goruntime::chan as mpsc;
        use std::time::Duration;

        let cache = Arc::new(Lfu::new_for_test(100).unwrap());
        let primary_operation = cache.primary();
        let (started_tx, started_rx) = mpsc::unbounded();
        let (done_tx, done_rx) = mpsc::unbounded();
        let threads: Vec<_> = (0..2)
            .map(|_| {
                let cache = Arc::clone(&cache);
                let started = started_tx.clone();
                let done = done_tx.clone();
                std::thread::spawn(move || {
                    started.send(()).unwrap();
                    cache.close();
                    done.send(()).unwrap();
                })
            })
            .collect();
        for _ in 0..2 {
            started_rx.recv().unwrap();
        }
        let premature = done_rx.recv_timeout(Duration::from_millis(100)).is_ok();
        drop(primary_operation);
        for thread in threads {
            thread.join().unwrap();
        }
        assert!(
            !premature,
            "Close must wait for an active primary operation and the closing owner"
        );
        assert!(cache.get(1).is_none());
    }

    #[test]
    fn negative_table_ids_retain_metadata_after_rejection() {
        let cache = Lfu::new_for_test(1).unwrap();
        let table = new_mock_statistics_table(1, 1, true, true, true);
        // Embedded catalog IDs may be negative; use valid native shard
        // indexing, including a negative remainder, and retain Go fallback data.
        for id in [-1, -256] {
            assert!(cache.put(id, Arc::clone(&table)));
        }
        cache.wait_for_async_updates();
        for id in [-1, -256] {
            let retained = cache.get(id).unwrap();
            assert_eq!(retained.memory_usage().total_tracking_mem_usage(), 0);
            retained.hist_coll.for_each_column(|_, column| {
                assert!(column.is_all_evicted());
                false
            });
        }
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.cost(), 0);
    }

    #[test]
    fn rejected_callback_recovers_before_exit_and_the_processor_continues() {
        let cache = Lfu::new_for_test(1).unwrap();
        let table = new_mock_statistics_table(1, 1, true, false, false);
        let cost = table.memory_usage().total_tracking_mem_usage();
        // Inject a callback panic explicitly. Negative IDs are valid native
        // table keys; they no longer imply a shard-index panic.
        *cache.state.before_trigger.lock().unwrap() = Some(Box::new(|| {
            panic!("injected eviction callback failure");
        }));
        cache.state.add_cost(cost);
        cache.state.tables.put(-1, Arc::clone(&table));
        cache
            .primary()
            .as_ref()
            .unwrap()
            .set(&-1, Some(table), cost);
        cache.wait_for_async_updates();
        assert_eq!(cache.cost(), 0);
        assert!(cache.put(1, new_mock_statistics_table(1, 1, true, false, false)));
        cache.wait_for_async_updates();
        assert_eq!(cache.cost(), 0);
        assert_eq!(cache.len(), 2);

        let callbacks = Callbacks(Arc::clone(&cache.state));
        callbacks.on_exit(None);
        assert_eq!(cache.cost(), 0);
        cache.close();
        callbacks.on_exit(Some(new_mock_statistics_table(1, 1, true, false, false)));
        assert_eq!(cache.cost(), 0);
    }

    type Stops = (tidb_goruntime::chan::Receiver<i32>, tidb_goruntime::chan::Sender<()>);

    /// Stops the worker of the cache at the first and at the second table that it
    /// rejects. A rejected table triggers twice: in `on_reject`, then in `on_exit`.
    fn stop_at_two_rejections(cache: &Lfu) -> Stops {
        use std::time::Duration;
        use tidb_goruntime::chan as mpsc;

        let (entered, paused) = mpsc::unbounded();
        let (resume, wait) = mpsc::unbounded();
        let state = Arc::downgrade(&cache.state);
        *cache.state.before_trigger.lock().unwrap() = Some(Box::new(move || {
            entered.send(1).unwrap();
            wait.recv_timeout(Duration::from_secs(10)).unwrap();
            let owner = state.upgrade().unwrap();
            *owner.before_trigger.lock().unwrap() = Some(Box::new(move || {
                let owner = state.upgrade().unwrap();
                *owner.before_trigger.lock().unwrap() = Some(Box::new(move || {
                    entered.send(2).unwrap();
                    wait.recv_timeout(Duration::from_secs(10)).unwrap();
                }));
            }));
        }));
        (paused, resume)
    }

    /// Tells when the next deletion is in the buffer of the primary cache.
    fn deletion_queued(cache: &Lfu) -> tidb_goruntime::chan::Receiver<()> {
        let (queued_tx, queued) = tidb_goruntime::chan::unbounded();
        *cache.state.deletion_queued.lock().unwrap() =
            Some(Box::new(move || queued_tx.send(()).unwrap()));
        queued
    }

    fn big() -> Arc<Table> {
        new_mock_statistics_table(64, 64, true, true, true)
    }

    /// The worker has admitted the first write of a table and not seen the second.
    #[test]
    fn reads_see_the_last_write_before_the_worker_does() {
        use std::time::Duration;

        let first = new_mock_statistics_table(1, 1, true, false, false);
        let second = new_mock_statistics_table(1, 1, true, false, false);
        let cost = first.memory_usage().total_tracking_mem_usage();
        let cache = Lfu::new_for_test(8 * cost).unwrap();
        let (paused, resume) = stop_at_two_rejections(&cache);
        assert!(cache.put(1, big()));
        assert_eq!(paused.recv_timeout(Duration::from_secs(5)).unwrap(), 1);
        assert!(cache.put(2, Arc::clone(&first)));
        assert!(cache.put(3, big()));
        assert!(cache.put(2, Arc::clone(&second)));
        resume.send(()).unwrap();
        assert_eq!(paused.recv_timeout(Duration::from_secs(5)).unwrap(), 2);
        let inner = cache.primary().as_ref().unwrap().peek(&2_i64).flatten();
        // The snapshot for the planner is made of what `peek` returns.
        let published = cache.peek(2);
        let ordinary = cache.get(2);
        resume.send(()).unwrap();
        cache.wait_for_async_updates();
        assert!(Arc::ptr_eq(&inner.unwrap(), &first), "wrong pause point");
        assert!(Arc::ptr_eq(&published.unwrap(), &second), "stale snapshot input");
        assert!(Arc::ptr_eq(&ordinary.unwrap(), &second), "stale Get");
        let inner = cache.primary().as_ref().unwrap().peek(&2_i64).flatten();
        assert!(Arc::ptr_eq(&inner.unwrap(), &second), "failed to settle");
    }

    /// A table is written again while the worker has not come to its deletion yet.
    #[test]
    fn a_deletion_does_not_take_a_later_write() {
        use std::time::Duration;

        let first = new_mock_statistics_table(1, 1, true, false, false);
        let second = new_mock_statistics_table(1, 1, true, false, false);
        let cost = |table: &Table| table.memory_usage().total_tracking_mem_usage();
        let cache = Lfu::new_for_test(8 * cost(&first)).unwrap();
        let (paused, resume) = stop_at_two_rejections(&cache);
        assert!(cache.put(1, big()));
        assert_eq!(paused.recv_timeout(Duration::from_secs(5)).unwrap(), 1);
        assert!(cache.put(2, Arc::clone(&first)));
        assert!(cache.put(3, big()));
        std::thread::scope(|scope| {
            let queued = deletion_queued(&cache);
            scope.spawn(|| cache.del(2));
            queued.recv_timeout(Duration::from_secs(5)).unwrap();
            resume.send(()).unwrap();
            assert_eq!(paused.recv_timeout(Duration::from_secs(5)).unwrap(), 2);
            let inner = cache.primary().as_ref().unwrap().peek(&2_i64).flatten();
            assert!(Arc::ptr_eq(&inner.unwrap(), &first), "wrong pause point");
            assert!(cache.put(2, Arc::clone(&second)));
            resume.send(()).unwrap();
        });
        cache.wait_for_async_updates();
        let inner = cache.primary().as_ref().unwrap().peek(&2_i64).flatten();
        assert!(Arc::ptr_eq(&inner.expect("the cache lost the table"), &second));
        assert!(Arc::ptr_eq(&cache.peek(2).unwrap(), &second));
        let rest = cost(&cache.peek(1).unwrap()) + cost(&cache.peek(3).unwrap());
        assert_eq!(cache.cost(), cost(&second) + rest);
    }

    #[test]
    fn delayed_rejection_cannot_restore_a_deleted_table() {
        use std::time::Duration;
        use tidb_goruntime::chan as mpsc;

        let cache = Lfu::new_for_test(1).unwrap();
        let (entered, paused) = mpsc::unbounded();
        let (resume, wait) = mpsc::unbounded();
        *cache.state.before_trigger.lock().unwrap() = Some(Box::new(move || {
            entered.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(10)).unwrap();
        }));
        assert!(cache.put(1, big()));
        paused.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(cache.put(2, big()));
        std::thread::scope(|scope| {
            let queued = deletion_queued(&cache);
            scope.spawn(|| cache.del(2));
            queued.recv_timeout(Duration::from_secs(5)).unwrap();
            resume.send(()).unwrap();
        });
        cache.wait_for_async_updates();
        assert!(!cache.contains_table(2));
        assert!(cache.peek(2).is_none());
    }

    /// The second write of a new table comes while the cache's worker has not
    /// seen the first one yet: a callback holds the worker until then.
    #[test]
    fn the_last_write_of_a_new_table_stays() {
        use tidb_goruntime::chan as mpsc;
        use std::time::Duration;

        let small = new_mock_statistics_table(1, 1, true, false, false);
        let cost = small.memory_usage().total_tracking_mem_usage();
        let cache = Arc::new(Lfu::new_for_test(8 * cost).unwrap());
        let (entered_tx, entered_rx) = mpsc::unbounded();
        let (release_tx, release_rx) = mpsc::unbounded();
        *cache.state.before_trigger.lock().unwrap() = Some(Box::new(move || {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        }));
        // A table above the capacity: its rejection runs the callback.
        assert!(cache.put(1, new_mock_statistics_table(64, 64, true, true, true)));
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let second = new_mock_statistics_table(1, 1, true, false, false);
        assert!(cache.put(2, small));
        assert!(cache.put(2, Arc::clone(&second)));
        release_tx.send(()).unwrap();
        cache.wait_for_async_updates();
        assert!(Arc::ptr_eq(&cache.get(2).unwrap(), &second), "the cache kept the first table");
        assert!(cache.values().iter().any(|table| Arc::ptr_eq(table, &second)));
        // The cost is that of the tables the cache holds.
        let cost = |table: &Arc<Table>| table.memory_usage().total_tracking_mem_usage();
        assert_eq!(cache.cost(), cost(&second) + cost(&cache.get(1).unwrap()));
    }

    /// While a write waits for a full buffer, a newer write or a deletion of the
    /// same table wins.
    #[test]
    fn a_write_that_waits_for_the_buffer_does_not_come_back() {
        use std::time::Duration;
        use tidb_goruntime::chan as mpsc;

        let small = || new_mock_statistics_table(1, 1, true, false, false);
        let filler = small();
        let cost = filler.memory_usage().total_tracking_mem_usage();
        let cache = Lfu::new_for_test(8 * cost).unwrap();
        let (entered, paused) = mpsc::unbounded();
        let (resume, wait) = mpsc::unbounded();
        *cache.state.before_trigger.lock().unwrap() = Some(Box::new(move || {
            entered.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(30)).unwrap();
        }));
        // A table above the capacity: its rejection runs the callback.
        assert!(cache.put(3, new_mock_statistics_table(64, 64, true, true, true)));
        paused.recv_timeout(Duration::from_secs(5)).unwrap();
        let primary = Arc::clone(cache.primary().as_ref().unwrap());
        for id in 1000.. {
            if !primary.set(&id, Some(Arc::clone(&filler)), 0) {
                break;
            }
        }

        let until = |reached: &dyn Fn() -> bool| {
            for _ in 0..5000 {
                if reached() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            panic!("the other write did not start");
        };
        let (old, new) = (small(), small());
        let holds = |id, table: &Arc<Table>| {
            cache.peek(id).is_some_and(|last| Arc::ptr_eq(&last, table))
        };
        std::thread::scope(|scope| {
            scope.spawn(|| cache.put(1, Arc::clone(&old)));
            scope.spawn(|| cache.put(2, Arc::clone(&old)));
            until(&|| holds(1, &old) && holds(2, &old));
            scope.spawn(|| cache.put(1, Arc::clone(&new)));
            scope.spawn(|| cache.del(2));
            until(&|| holds(1, &new) && cache.peek(2).is_none());
            resume.send(()).unwrap();
        });
        cache.wait_for_async_updates();
        let resident = |id: i64| primary.peek(&id).flatten();
        assert!(holds(1, &new) && Arc::ptr_eq(&resident(1).unwrap(), &new));
        assert!(cache.peek(2).is_none() && resident(2).is_none());
    }

    #[test]
    fn put_if_absent_keeps_the_table_the_cache_holds() {
        let cache = Lfu::new_for_test(1 << 30).unwrap();
        let first = new_mock_statistics_table(1, 1, true, false, false);
        let second = new_mock_statistics_table(2, 1, true, false, false);
        cache.put_if_absent(1, Arc::clone(&first));
        cache.put_if_absent(1, Arc::clone(&second));
        cache.wait_for_async_updates();
        cache.put_if_absent(1, Arc::clone(&second));
        cache.wait_for_async_updates();
        assert!(Arc::ptr_eq(&cache.get(1).unwrap(), &first));
    }

    #[test]
    fn put_get_delete_preserves_go_visibility() {
        let cache = Lfu::new_for_test(100).expect("LFU");
        let table = new_mock_statistics_table(1, 1, true, false, false);
        assert!(cache.put(1, Arc::clone(&table)));
        cache.wait_for_async_updates();
        assert!(cache.get(1).is_some());
        cache.del(1);
        assert!(cache.get(1).is_none());
        cache.wait_for_async_updates();
        assert!(cache.values().is_empty());
        let primary = cache.primary();
        let metrics = primary.as_ref().unwrap().metrics();
        assert_eq!(
            cache.cost() as u64,
            metrics.cost_added().wrapping_sub(metrics.cost_evicted())
        );
    }

    #[test]
    fn rejected_payload_remains_as_evicted_metadata() {
        let cache = Lfu::new_for_test(1).expect("LFU");
        let table = new_mock_statistics_table(1, 1, true, true, true);
        assert!(cache.put(1, table));
        cache.wait_for_async_updates();

        let table = cache.get(1).expect("secondary metadata table");
        assert!(cache.contains_table(1));
        assert!(!cache.contains_table(2));
        assert_eq!(cache.len(), 1);
        table.hist_coll.for_each_column(|_, column| {
            assert!(column.is_all_evicted());
            false
        });
        table.hist_coll.for_each_index(|_, index| {
            assert!(index.is_all_evicted());
            false
        });
    }

    #[test]
    fn replacement_cost_follows_live_payload() {
        let cache = Lfu::new_for_test(10_000).expect("LFU");
        let first = new_mock_statistics_table(1, 1, true, false, false);
        let first_cost = first.memory_usage().total_tracking_mem_usage();
        cache.put(1, first);
        cache.wait_for_async_updates();
        assert_eq!(cache.cost(), first_cost);

        let replacement = new_mock_statistics_table(2, 1, true, false, false);
        let replacement_cost = replacement.memory_usage().total_tracking_mem_usage();
        cache.put(1, replacement);
        cache.wait_for_async_updates();
        assert_eq!(cache.cost(), replacement_cost);
    }

    #[test]
    fn concurrent_puts_remain_enumerable() {
        let cache = Arc::new(Lfu::new_for_test(1_000_000).expect("LFU"));
        tidb_goruntime::thread::scope(|scope| {
            for id in 0..128_i64 {
                let cache = Arc::clone(&cache);
                scope.spawn(move || {
                    cache.put(id, new_mock_statistics_table(1, 1, true, false, false));
                    let _ = cache.get(id);
                });
            }
        });
        cache.wait_for_async_updates();
        assert_eq!(cache.len(), 128);
        assert_eq!(cache.values().len(), 128);
    }

    #[test]
    fn capacity_reduction_evicts_payload_but_keeps_tables() {
        let cache = Lfu::new_for_test(10_000).expect("LFU");
        let table = new_mock_statistics_table(2, 1, true, false, false);
        let one_table_cost = table.memory_usage().total_tracking_mem_usage();
        for id in 1..=3 {
            cache.put(id, Arc::clone(&table));
        }
        cache.wait_for_async_updates();
        cache.set_capacity(one_table_cost);
        cache.wait_for_async_updates();

        assert_eq!(cache.cost(), one_table_cost);
        assert_eq!(cache.len(), 3);
    }

    #[test]
    fn test_mode_zero_capacity_uses_go_override() {
        let cache = Lfu::new_for_test(0).expect("LFU");
        assert_eq!(
            cache.primary().as_ref().expect("primary").max_cost(),
            5_000_000
        );
    }
}

#[cfg(test)]
mod source_tests;
