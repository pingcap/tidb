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

//! Go `pkg/bindinfo/binding_cache.go`: the cache of the global bindings,
//! whose admission and eviction are ristretto's, and the updater that loads
//! it from `mysql.bind_info` and writes the bindings' usage back.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use tidb_goruntime::sync::{Mutex, RwLock};
use tidb_log::{Field, Value};

use tidb_driver_error::DriverError;

use crate::binding::{cross_db_match_bindings, Binding};
use crate::binding_handle::BindingSessionPool;

/// Go `Binding.size()` (`pkg/bindinfo/binding.go:97`): the byte cost this
/// cache charges for one binding.
///
/// `2*unsafe.Sizeof(b.CreateTime)` is `2*16` -- `types.Time` is a 16-byte
/// struct -- and `len(b.ID)` is 0 because [`Binding`] carries no `ID` field
/// (it is empty for every binding this tier builds). Go returns `float64` and
/// the ristretto `Cost` closure immediately casts to `int64`; the cast is
/// folded in here.
#[must_use]
pub fn binding_size(binding: &Binding) -> i64 {
    (binding.original_sql.len()
        + binding.db.len()
        + binding.bind_sql.len()
        + binding.status.len()
        + 2 * 16
        + binding.charset.len()
        + binding.collation.len()) as i64
}

/// Go `digestBiMap`: "a bidirectional map between noDBDigest and sqlDigest,
/// used to support cross-db binding. One noDBDigest can map to multiple
/// sqlDigests, but one sqlDigest can only map to one noDBDigest."
#[derive(Debug, Default)]
pub struct DigestBiMap {
    no_db_digest_to_sql_digest: HashMap<String, Vec<String>>,
    sql_digest_to_no_db_digest: HashMap<String, String>,
}

impl DigestBiMap {
    /// Go `newDigestBiMap`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// `len(b.noDBDigest2SQLDigest)`, which the Go tests read directly off the
    /// concrete struct.
    #[must_use]
    pub fn no_db_digest_count(&self) -> usize {
        self.no_db_digest_to_sql_digest.len()
    }

    /// `len(b.sqlDigest2noDBDigest)`, likewise read directly by the Go tests.
    #[must_use]
    pub fn sql_digest_count(&self) -> usize {
        self.sql_digest_to_no_db_digest.len()
    }

    /// The `noDBDigest` keys, sorted. Go's tests iterate the raw map.
    #[must_use]
    pub fn no_db_digests(&self) -> Vec<String> {
        let mut keys: Vec<String> = self.no_db_digest_to_sql_digest.keys().cloned().collect();
        keys.sort();
        keys
    }

    /// Go `Add`. `no_db_digest` is the digest computed after eliminating all
    /// DB names (`select * from test.t` -> `select * from t` -> digest);
    /// `sql_digest` is the digest with DB names kept.
    pub fn add(&mut self, no_db_digest: &str, sql_digest: &str) {
        // Go 8c05d01e496: a known sqlDigest keeps its place.
        if self.sql_digest_to_no_db_digest.contains_key(sql_digest) {
            return;
        }
        self.no_db_digest_to_sql_digest
            .entry(no_db_digest.to_owned())
            .or_default()
            .push(sql_digest.to_owned());
        self.sql_digest_to_no_db_digest
            .insert(sql_digest.to_owned(), no_db_digest.to_owned());
    }

    /// Go `Del`.
    pub fn del(&mut self, sql_digest: &str) {
        let Some(no_db_digest) = self.sql_digest_to_no_db_digest.remove(sql_digest) else {
            return;
        };
        if let Some(list) = self.no_db_digest_to_sql_digest.get_mut(&no_db_digest) {
            // Go: "Deleting binding is a low-frequently operation, so the O(n)
            // performance is enough."
            if let Some(at) = list.iter().position(|d| d == sql_digest) {
                list.remove(at);
            }
            if list.is_empty() {
                self.no_db_digest_to_sql_digest.remove(&no_db_digest);
            }
        }
    }

    /// Go `All`: every `sqlDigest`, sorted here.
    pub fn all(&self) -> Vec<String> {
        let mut digests: Vec<String> = self.sql_digest_to_no_db_digest.keys().cloned().collect();
        digests.sort();
        digests
    }

    /// Go `NoDBDigest2SQLDigest`.
    pub fn no_db_digest_2_sql_digest(&self, no_db_digest: &str) -> &[String] {
        self.no_db_digest_to_sql_digest
            .get(no_db_digest)
            .map_or(&[][..], Vec::as_slice)
    }

    /// Go `SQLDigest2NoDBDigest`; `None` is Go's `""`.
    pub fn sql_digest_2_no_db_digest(&self, sql_digest: &str) -> Option<&str> {
        self.sql_digest_to_no_db_digest
            .get(sql_digest)
            .map(String::as_str)
    }
}

/// Go's reject/evict observer, also used by the original tests.
pub type EvictCallback = Arc<dyn Fn(&Binding) + Send + Sync>;

#[derive(Default)]
struct BindingCallbacks {
    closed: std::sync::atomic::AtomicBool,
    observer: RwLock<Option<EvictCallback>>,
}
impl BindingCallbacks {
    fn rejected_or_evicted(&self, item: &tidb_ristretto::Item<Arc<Binding>>) {
        if self.closed.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        let Some(binding) = &item.value else {
            return;
        };
        let observer = self.observer.read().unwrap().clone();
        if let Some(observer) = observer {
            observer(binding);
        }
        crate::binding_utils::binding_logger().warn(
            "binding cache memory limit reached, evict or reject binding",
            &[
                tidb_log::Field::string("sqlDigest", &*binding.sql_digest),
                tidb_log::Field::string("bindSQL", &*binding.bind_sql),
            ],
        );
    }
}
impl tidb_ristretto::Callback<Arc<Binding>> for BindingCallbacks {
    fn on_evict(&self, item: &tidb_ristretto::Item<Arc<Binding>>) {
        self.rejected_or_evicted(item);
    }
    fn on_reject(&self, item: &tidb_ristretto::Item<Arc<Binding>>) {
        self.rejected_or_evicted(item);
    }
}

/// Go `bindingCache`. The digest map may outlive entries ristretto evicted.
pub struct BindingCache {
    digest_bi_map: RwLock<DigestBiMap>,
    store: tidb_ristretto::Cache<Arc<Binding>>,
    callbacks: Arc<BindingCallbacks>,
}
impl BindingCache {
    /// Go newBindingCache: independent budget, deferred Binding.size cost,
    /// policy metrics, no internal cost, and reject/evict logging.
    #[must_use]
    pub fn new(max_cost: i64) -> Self {
        let callbacks = Arc::new(BindingCallbacks::default());
        let mut config = tidb_ristretto::Config::new(1_000_000, max_cost, 64);
        config.cost = Some(Arc::new(|binding: &Arc<Binding>| binding_size(binding)));
        config.ignore_internal_cost = true;
        config.metrics = true;
        config.callback = callbacks.clone();
        Self {
            digest_bi_map: RwLock::new(DigestBiMap::new()),
            store: tidb_ristretto::Cache::new(config).expect("binding cache configuration"),
            callbacks,
        }
    }
    /// Install the original Go test observer.
    pub fn set_evict_callback(&self, callback: EvictCallback) {
        *self.callbacks.observer.write().unwrap() = Some(callback);
    }
    /// Read the Go digest index under its owner lock.
    pub fn digest_bi_map(&self) -> tidb_goruntime::sync::RwLockReadGuard<'_, DigestBiMap> {
        self.digest_bi_map.read().unwrap()
    }
    /// Retain candidates while matching, so eviction/reload cannot invalidate
    /// references in a running planner.
    pub fn matching_binding(
        &self,
        no_db_digest: &str,
        table_names: &[(String, String)],
        current_db: &str,
        fuzzy_enabled: bool,
    ) -> Option<Arc<Binding>> {
        if self.size() == 0 {
            return None;
        }
        let digests = self
            .digest_bi_map
            .read()
            .unwrap()
            .no_db_digest_2_sql_digest(no_db_digest)
            .to_vec();
        let candidates: Vec<_> = digests
            .iter()
            .filter_map(|digest| self.get_binding(digest))
            .collect();
        let matched = cross_db_match_bindings(
            candidates.iter().map(Arc::as_ref),
            table_names,
            current_db,
            fuzzy_enabled,
        )?;
        candidates
            .iter()
            .find(|candidate| std::ptr::eq(candidate.as_ref(), matched))
            .cloned()
    }
    /// Go GetBinding, including a read-frequency observation on every access.
    pub fn get_binding(&self, digest: &str) -> Option<Arc<Binding>> {
        self.store.get(digest)
    }
    /// Go GetAllBindings, skipping evicted digests.
    pub fn get_all_bindings(&self) -> Vec<Arc<Binding>> {
        self.digest_bi_map
            .read()
            .unwrap()
            .all()
            .into_iter()
            .filter_map(|digest| self.store.get(digest.as_str()))
            .collect()
    }
    /// Go `SetBinding`: parses the bound SQL for its digest without database
    /// names, then sets the binding and waits for the cache to admit it.
    pub fn set_binding(&self, sql_digest: &str, binding: impl Into<Arc<Binding>>) -> Result<(), DriverError> {
        let binding = binding.into();
        let stmt = tidb_parser::parse(&binding.bind_sql).map_err(|error| {
            DriverError::unsupported(format!(
                "cannot parse binding SQL {:?}: {}",
                binding.bind_sql,
                error.compatibility_message(&binding.bind_sql)
            ))
        })?;
        self.digest_bi_map
            .write()
            .unwrap()
            .add(&crate::binding::no_db_digest(&stmt), sql_digest);
        self.store.set(sql_digest, binding, 0);
        self.store.wait();
        Ok(())
    }
    /// Go `applyBindings` (8c05d01e496): resolves each digest's ordered
    /// history before publishing changes, so a historical deletion cannot
    /// remove a later recreation, and frees obsolete entries before admitting
    /// replacements under a tight quota.
    fn apply_bindings(&self, bindings: Vec<Arc<Binding>>) {
        struct Update {
            binding: Option<Arc<Binding>>,
            insertion: usize,
            needs_removal: bool,
        }
        let mut selected: std::collections::HashMap<String, Update> = std::collections::HashMap::with_capacity(bindings.len());
        let mut digests: Vec<String> = Vec::with_capacity(bindings.len());
        let mut removed: Vec<String> = Vec::new();
        for binding in bindings {
            let digest = binding.sql_digest.clone();
            let seen = selected.contains_key(&digest);
            let mut current = selected.remove(&digest).unwrap_or_else(|| Update {
                binding: self.get_binding(&digest),
                insertion: 0,
                needs_removal: false,
            });
            let next = pick_cached_binding(current.binding.clone(), binding);
            if next.is_none() {
                // A recreation must reinsert the digest after candidates
                // inserted in the meantime, preserving equal-specificity
                // fuzzy binding order.
                if !current.needs_removal {
                    removed.push(digest.clone());
                    current.needs_removal = true;
                }
            } else if !seen || current.binding.is_none() {
                current.insertion = digests.len();
                digests.push(digest.clone());
            }
            current.binding = next;
            selected.insert(digest, current);
        }
        // Free obsolete entries before admitting replacements under a tight quota.
        for digest in &removed {
            self.remove_binding(digest);
        }
        for (i, digest) in digests.iter().enumerate() {
            let current = &selected[digest];
            if let Some(binding) = &current.binding {
                if current.insertion == i {
                    if let Err(error) = self.set_binding(digest, Arc::clone(binding)) {
                        crate::binding_utils::binding_logger().warn("BindingHandle.Update", &[tidb_logutil::zap_error(&error)]);
                    }
                }
            }
        }
    }

    /// Go RemoveBinding. Ordered deletion retires pending writes too.
    pub fn remove_binding(&self, digest: &str) {
        self.digest_bi_map.write().unwrap().del(digest);
        self.store.del(digest);
    }
    /// Go SetMemCapacity does not immediately evict residents.
    pub fn set_mem_capacity(&self, capacity: i64) {
        self.store.update_max_cost(capacity);
    }
    /// Go policy cost accounting, independent of the digest index.
    pub fn mem_usage(&self) -> i64 {
        self.store
            .metrics()
            .cost_added()
            .wrapping_sub(self.store.metrics().cost_evicted()) as i64
    }
    /// Current budget.
    pub fn mem_capacity(&self) -> i64 {
        self.store.max_cost()
    }
    /// Go policy resident-key accounting.
    pub fn size(&self) -> usize {
        self.store
            .metrics()
            .keys_added()
            .wrapping_sub(self.store.metrics().keys_evicted()) as usize
    }
    /// Suppress eviction logs before joining both cache workers.
    pub fn close(&self) {
        self.callbacks
            .closed
            .store(true, std::sync::atomic::Ordering::Release);
        self.store.close();
    }
}
impl Drop for BindingCache {
    fn drop(&mut self) {
        self.close();
    }
}

/// Go `bindingCacheUpdater`: the cache with its loads from storage.
pub struct BindingCacheUpdater {
    cache: BindingCache,
    /// Go `mu`: "serialize reloads, including their deferred removals".
    mu: Mutex<()>,
    s_pool: Arc<BindingSessionPool>,
    /// Go `lastUpdateTime`, "used to avoid reload duplicated bindings from
    /// storage"; empty for Go's zero timestamp.
    last_update_time: Mutex<String>,
}

impl std::ops::Deref for BindingCacheUpdater {
    type Target = BindingCache;

    fn deref(&self) -> &BindingCache {
        &self.cache
    }
}

impl BindingCacheUpdater {
    /// Go `NewBindingCacheUpdater`.
    #[must_use]
    pub fn new(s_pool: Arc<BindingSessionPool>) -> Self {
        Self {
            cache: BindingCache::new(tidb_vardef::MEM_QUOTA_BINDING_CACHE.load(Ordering::SeqCst)),
            mu: Mutex::new(()),
            s_pool,
            last_update_time: Mutex::new(String::new()),
        }
    }

    /// Go `sPool`.
    #[must_use]
    pub fn s_pool(&self) -> &Arc<BindingSessionPool> {
        &self.s_pool
    }

    /// Go `LoadFromStorageToCache`: every binding when `full_load`, and
    /// otherwise those updated since the last load; `from_remote` is only
    /// logged.
    ///
    /// # Errors
    ///
    /// The read's failure, which leaves the cache as it was.
    pub fn load_from_storage_to_cache(&self, full_load: bool, from_remote: bool) -> Result<(), DriverError> {
        let _serialized = self.mu.lock().unwrap();
        let latest_cache_size = tidb_vardef::MEM_QUOTA_BINDING_CACHE.load(Ordering::SeqCst);
        let cache_size_change = self.mem_capacity() != latest_cache_size;
        if cache_size_change {
            self.set_mem_capacity(latest_cache_size);
        }
        let begin = std::time::Instant::now();
        let loaded = self.load_since_last_update(full_load);
        let has_new_binding = matches!(loaded, Ok(true));
        if full_load || cache_size_change || has_new_binding {
            let mut fields = vec![
                Field::new("fullLoad", Value::Bool(full_load)),
                Field::new("fromRemote", Value::Bool(from_remote)),
                Field::new("cacheSizeChange", Value::Bool(cache_size_change)),
                Field::new("hasNewBinding", Value::Bool(has_new_binding)),
                Field::new("cacheCapacity", Value::I64(self.mem_capacity())),
                Field::new("cacheUsage", Value::I64(self.mem_usage())),
                Field::new("cachedBindingNum", Value::I64(self.size() as i64)),
                Field::duration("duration", begin.elapsed()),
            ];
            fields.extend(loaded.as_ref().err().map(tidb_logutil::zap_error));
            crate::binding_utils::binding_logger().info("load bindings", &fields);
        }
        loaded.map(drop)
    }

    /// The read of `LoadFromStorageToCache`; answers whether it found a newer
    /// binding than the ones before.
    fn load_since_last_update(&self, full_load: bool) -> Result<bool, DriverError> {
        let mut last_update_time = if full_load { String::new() } else { self.last_update_time() };
        // Go: "If multiple TiDBs are creating bindings simultaneously and
        // their time are not synchronized, some bindings' update_time may be
        // earlier than the lastUpdateTime of this TiDB. ... It's safe to load
        // duplicated bindings, because we'll deduplicate them in
        // `pickCachedBinding`."
        let time_condition = binding_time(&last_update_time).map_or_else(String::new, |last| {
            let boundary = last - chrono::TimeDelta::seconds(10);
            format!("USE INDEX (time_index) WHERE update_time>'{}'", boundary.format("%Y-%m-%d %H:%M:%S%.6f"))
        });
        let condition = format!("{time_condition} ORDER BY update_time, create_time");
        let bindings = crate::binding_utils::read_bindings_from_storage(&**self.s_pool(), None, &condition, &[])?;
        let mut has_new_binding = false;
        for binding in &bindings {
            if binding_time(&binding.update_time) > binding_time(&last_update_time) {
                last_update_time.clone_from(&binding.update_time);
                has_new_binding = true;
            }
        }
        self.apply_bindings(bindings.into_iter().map(Arc::new).collect());
        *self.last_update_time.lock().unwrap() = last_update_time;
        tidb_metrics::bindinfo::BINDING_CACHE_MEM_USAGE.set(self.mem_usage() as f64);
        tidb_metrics::bindinfo::BINDING_CACHE_MEM_LIMIT.set(self.mem_capacity() as f64);
        tidb_metrics::bindinfo::BINDING_CACHE_NUM_BINDINGS.set(self.get_all_bindings().len() as f64);
        Ok(has_new_binding)
    }

    /// Go `UpdateBindingUsageInfoToStorage`, unless
    /// `tidb_enable_binding_usage` is off.
    ///
    /// # Errors
    ///
    /// A batch's failure; a panic is only logged.
    pub fn update_binding_usage_info_to_storage(&self) -> Result<(), DriverError> {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if !tidb_vardef::snapshot::current().enable_binding_usage().load(Ordering::SeqCst) {
                return Ok(());
            }
            crate::binding_utils::update_binding_usage_info_to_storage(&**self.s_pool(), &self.get_all_bindings())
        }))
        .unwrap_or_else(|panic| {
            crate::binding_utils::binding_logger().warn(
                "panic when update usage info for binding",
                &[tidb_logutil::panic_field("recover", &*panic)],
            );
            Ok(())
        })
    }

    /// Go `LastUpdateTime`; empty before the first binding.
    #[must_use]
    pub fn last_update_time(&self) -> String {
        self.last_update_time.lock().unwrap().clone()
    }
}

fn binding_time(value: &str) -> Option<chrono::NaiveDateTime> {
    chrono::NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f").ok()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// Go `bindingNoDBDigest` (`binding_cache_test.go:30`).
    fn binding_no_db_digest(bind_sql: &str) -> String {
        let stmt = tidb_parser::parse(bind_sql).expect("binding SQL parses");
        crate::binding::no_db_digest(&stmt)
    }

    /// Go `TestBindingCacheBatchLoad` (8c05d01e496): each digest's batch
    /// history resolves before anything is published, and a recreation
    /// reinserts the digest after candidates inserted in the meantime.
    #[test]
    fn batch_load_resolves_each_digest_history() {
        let versioned = |second: u32, status: &'static str| {
            let mut binding = binding("SELECT * FROM db.t", "digest");
            binding.status = status;
            binding.update_time = format!("2026-11-17 00:00:{second:02}.000000");
            binding.no_db_digest = binding_no_db_digest(&binding.bind_sql);
            binding
        };
        use crate::binding::{STATUS_DELETED, STATUS_DISABLED, STATUS_ENABLED};
        let (old, deleted, recreated) = (versioned(1, STATUS_ENABLED), versioned(2, STATUS_DELETED), versioned(3, STATUS_ENABLED));
        let (equal_time_recreated, disabled) = (versioned(2, STATUS_ENABLED), versioned(3, STATUS_DISABLED));
        let key = |binding: &Binding| (binding.update_time.clone(), binding.status);
        for (name, cached, loaded, expected) in [
            ("cold recreation", None, vec![&deleted, &recreated], Some(&recreated)),
            ("cached recreation", Some(&old), vec![&deleted, &recreated], Some(&recreated)),
            ("equal time recreation", Some(&old), vec![&deleted, &equal_time_recreated], Some(&equal_time_recreated)),
            ("cached newer than storage", Some(&recreated), vec![&old, &deleted], Some(&recreated)),
            ("equal time cached wins", Some(&equal_time_recreated), vec![&deleted], Some(&equal_time_recreated)),
            ("disabled retained", Some(&old), vec![&deleted, &disabled], Some(&disabled)),
            ("final deletion", Some(&old), vec![&old, &deleted, &deleted], None),
        ] {
            let cache = BindingCache::new(1_000_000_000);
            if let Some(cached) = cached {
                cache.set_binding("digest", cached.clone()).unwrap();
            }
            cache.apply_bindings(loaded.into_iter().map(|binding| Arc::new(binding.clone())).collect());
            cache.store.wait();
            assert_eq!(cache.get_binding("digest").map(|binding| key(&binding)), expected.map(key), "{name}");
        }

        // candidate order
        for cached in [false, true] {
            for deletion in [false, true] {
                let cache = BindingCache::new(1_000_000_000);
                let (mut a, mut b) = (versioned(1, STATUS_ENABLED), versioned(2, STATUS_ENABLED));
                (a.sql_digest, b.sql_digest) = ("a".to_owned(), "b".to_owned());
                b.bind_sql = "SELECT * FROM other.t".to_owned();
                b.no_db_digest = binding_no_db_digest(&b.bind_sql);
                if cached {
                    cache.set_binding("a", a.clone()).unwrap();
                    cache.set_binding("b", b.clone()).unwrap();
                }
                let (mut first, mut latest) = (versioned(1, STATUS_ENABLED), versioned(3, STATUS_ENABLED));
                (first.sql_digest, latest.sql_digest) = ("a".to_owned(), "a".to_owned());
                let mut expected = ["a", "b"];
                if deletion {
                    first.status = STATUS_DELETED;
                    first.update_time = b.update_time.clone();
                    expected = ["b", "a"];
                }
                cache.apply_bindings(vec![Arc::new(first), Arc::new(b), Arc::new(latest)]);
                assert_eq!(
                    cache.digest_bi_map().no_db_digest_2_sql_digest(&a.no_db_digest),
                    expected,
                    "cached={cached} deletion={deletion}"
                );
            }
        }
    }

    fn binding(bind_sql: &str, sql_digest: &str) -> Binding {
        Binding {
            bind_sql: bind_sql.to_owned(),
            sql_digest: sql_digest.to_owned(),
            ..Binding::default()
        }
    }

    #[test]
    fn frequently_read_binding_survives_cold_admission() {
        let one = binding("SELECT * FROM t1", "");
        let cache = BindingCache::new(binding_size(&one));
        cache.set_binding("hot", one.clone()).unwrap();
        for _ in 0..1024 {
            assert!(cache.get_binding("hot").is_some());
        }
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(20));
        cache.set_binding("cold", one).unwrap();
        assert!(
            cache.get_binding("hot").is_some(),
            "hot binding lost to a never-read replacement"
        );
        assert!(cache.get_binding("cold").is_none());
    }

    /// A binding loaded again as it was stays the object planners hold, with
    /// its usage; a deleted one leaves the cache but not its holders.
    #[test]
    fn a_reload_keeps_the_binding_and_its_usage() {
        let versioned = |status: &'static str, update_time: &str| Binding {
            status,
            update_time: update_time.to_owned(),
            ..binding("SELECT * FROM test.t", "one")
        };
        let cache = BindingCache::new(1_000_000);
        let enabled = versioned(crate::binding::STATUS_ENABLED, "2026-10-03 00:00:20.000000");
        cache.apply_bindings(vec![Arc::new(enabled.clone())]);
        let pinned = cache.get_binding("one").unwrap();
        pinned.update_last_used_at(chrono::Utc::now());
        cache.apply_bindings(vec![Arc::new(enabled)]);
        assert!(Arc::ptr_eq(&pinned, &cache.get_binding("one").unwrap()));
        assert!(cache.get_binding("one").unwrap().last_used_at().is_some());
        cache.apply_bindings(vec![Arc::new(versioned(crate::binding::STATUS_DELETED, "2026-10-03 00:00:21.000000"))]);
        assert!(cache.get_binding("one").is_none());
        assert_eq!(pinned.status, "enabled");
    }

    /// Go `TestCrossDBBindingCache`.
    #[test]
    fn cross_db_binding_cache() {
        let cache = BindingCache::new(1_000_000_000);
        let b1 = binding("SELECT * FROM db1.t1", "b1");
        let digest1 = binding_no_db_digest(&b1.bind_sql);
        let b2 = binding("SELECT * FROM db2.t1", "b2");
        let b3 = binding("SELECT * FROM db2.t3", "b3");
        let digest3 = binding_no_db_digest(&b3.bind_sql);

        // add 3 bindings; b1 and b2 have the same noDBDigest
        cache.set_binding("b1", b1).unwrap();
        cache.set_binding("b2", b2).unwrap();
        cache.set_binding("b3", b3).unwrap();
        assert_eq!(cache.digest_bi_map().no_db_digest_count(), 2);
        assert_eq!(
            cache
                .digest_bi_map()
                .no_db_digest_2_sql_digest(&digest1)
                .len(),
            2
        );
        assert_eq!(
            cache
                .digest_bi_map()
                .no_db_digest_2_sql_digest(&digest3)
                .len(),
            1
        );
        assert_eq!(cache.digest_bi_map().sql_digest_count(), 3);
        for digest in ["b1", "b2", "b3"] {
            assert!(cache
                .digest_bi_map()
                .sql_digest_2_no_db_digest(digest)
                .is_some());
        }

        // remove b2
        cache.remove_binding("b2");
        assert_eq!(cache.digest_bi_map().no_db_digest_count(), 2);
        assert_eq!(
            cache
                .digest_bi_map()
                .no_db_digest_2_sql_digest(&digest1)
                .len(),
            1
        );
        assert_eq!(
            cache
                .digest_bi_map()
                .no_db_digest_2_sql_digest(&digest3)
                .len(),
            1
        );
        assert_eq!(cache.digest_bi_map().sql_digest_count(), 2);
        assert!(cache
            .digest_bi_map()
            .sql_digest_2_no_db_digest("b1")
            .is_some());
        // can't find b2 now
        assert!(cache
            .digest_bi_map()
            .sql_digest_2_no_db_digest("b2")
            .is_none());
        assert!(cache
            .digest_bi_map()
            .sql_digest_2_no_db_digest("b3")
            .is_some());
    }

    /// Go `TestDuplicatedBinding`.
    #[test]
    fn duplicated_binding() {
        // 3 bindings with the same noDBDigest
        let db1 = binding("SELECT * FROM db1.t1", "");
        let db2 = binding("SELECT * FROM db2.t1", "");
        let db3 = binding("SELECT * FROM db3.t1", "");
        let cache = BindingCache::new(1_000_000_000);
        cache.set_binding("db1", db1.clone()).unwrap();
        cache.set_binding("db2", db2.clone()).unwrap();
        cache.set_binding("db3", db3.clone()).unwrap();

        let no_db_digests = cache.digest_bi_map().no_db_digests();
        assert_eq!(no_db_digests.len(), 1);
        let no_db_digest = no_db_digests[0].clone();
        assert!(!no_db_digest.is_empty());
        assert_eq!(
            cache
                .digest_bi_map()
                .no_db_digest_2_sql_digest(&no_db_digest)
                .len(),
            3
        );
        assert_eq!(cache.digest_bi_map().sql_digest_count(), 3);

        // put 3 duplicated bindings again
        cache.set_binding("db1", db1).unwrap();
        cache.set_binding("db2", db2).unwrap();
        cache.set_binding("db3", db3).unwrap();
        assert_eq!(
            cache
                .digest_bi_map()
                .no_db_digest_2_sql_digest(&no_db_digest)
                .len(),
            3
        );
        assert_eq!(cache.digest_bi_map().sql_digest_count(), 3);
    }

    /// Go `TestBindCache`.
    ///
    /// Preserve Go's resident count; no particular probabilistic victim is promised.
    #[test]
    fn bind_cache() {
        let one = binding("SELECT * FROM t1", "");
        let kv_size = binding_size(&one);
        assert_eq!(kv_size, 48);
        let cache = BindingCache::new(kv_size * 3 - 1);

        cache.set_binding("digest1", one.clone()).unwrap();
        assert!(cache.get_binding("digest1").is_some());
        cache.set_binding("digest2", one.clone()).unwrap();
        assert!(cache.get_binding("digest2").is_some());
        cache.set_binding("digest3", one).unwrap();
        assert!(cache.get_binding("digest3").is_some());

        let hit = ["digest1", "digest2", "digest3"]
            .into_iter()
            .filter(|digest| cache.get_binding(digest).is_some())
            .count();
        assert_eq!(hit, 2);

        cache.close();
        assert_eq!(cache.size(), 0);
    }

    /// Go `TestBindingCacheEvictLog`.
    #[test]
    fn binding_cache_evict_log() {
        let callback_count = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&callback_count);

        let large = binding(
            &format!("SELECT * FROM t1 WHERE c = '{}'", "a".repeat(200)),
            "",
        );
        let one = binding("SELECT * FROM t1", "");
        let cache = BindingCache::new(binding_size(&one) * 3 - 1);
        cache.set_evict_callback(Arc::new(move |_binding: &Binding| {
            counter.fetch_add(1, Ordering::Relaxed);
        }));

        cache.set_binding("0", large.clone()).unwrap();
        assert_eq!(callback_count.load(Ordering::Relaxed), 1); // large binding, reject directly
        cache.set_binding("0", large).unwrap();
        assert_eq!(callback_count.load(Ordering::Relaxed), 2); // large binding, reject directly
        callback_count.store(0, Ordering::Relaxed); // reset callback count

        cache.set_binding("1", one.clone()).unwrap(); // insert the first binding four times
        cache.set_binding("1", one.clone()).unwrap();
        cache.set_binding("1", one.clone()).unwrap();
        cache.set_binding("1", one.clone()).unwrap();
        assert_eq!(cache.size(), 1);
        assert_eq!(cache.mem_usage(), binding_size(&one));
        assert_eq!(callback_count.load(Ordering::Relaxed), 0); // duplicated binding should not trigger eviction

        cache.set_binding("2", one.clone()).unwrap(); // insert the second binding
        cache.set_binding("2", one.clone()).unwrap();
        assert_eq!(callback_count.load(Ordering::Relaxed), 0); // cache size is enough

        cache.set_binding("3", one.clone()).unwrap(); // insert the third binding, triggers eviction
        assert_eq!(callback_count.load(Ordering::Relaxed), 1);

        for i in 1..=10 {
            cache.set_binding(&format!("3-{i}"), one.clone()).unwrap();
            assert_eq!(callback_count.load(Ordering::Relaxed), 1 + i);
        }

        assert_eq!(callback_count.load(Ordering::Relaxed), 11);
        cache.close(); // close doesn't trigger eviction log
        assert_eq!(callback_count.load(Ordering::Relaxed), 11);
    }

    /// New coverage: the bi-map's own `Del` contract when the last
    /// `sqlDigest` under a `noDBDigest` goes away -- Go deletes the whole
    /// entry (lines 235-239) rather than leaving an empty slice behind, and
    /// `TestCrossDBBindingCache` never reaches that branch.
    #[test]
    fn deleting_the_last_sql_digest_drops_the_no_db_entry() {
        let mut map = DigestBiMap::new();
        map.add("no-db", "sql-a");
        map.add("no-db", "sql-b");
        assert_eq!(map.no_db_digest_count(), 1);
        map.del("sql-a");
        assert_eq!(map.no_db_digest_2_sql_digest("no-db"), ["sql-b"]);
        map.del("sql-b");
        assert_eq!(map.no_db_digest_count(), 0);
        assert!(map.no_db_digest_2_sql_digest("no-db").is_empty());
        // Deleting an unknown digest is a no-op, as in Go.
        map.del("sql-a");
        assert_eq!(map.sql_digest_count(), 0);
    }

    /// New coverage: `MatchingBinding` end to end through the bi-map, which
    /// no Go unit test in `binding_cache_test.go` exercises (its coverage is
    /// testkit-based, in `binding_match_test.go`).
    #[test]
    fn matching_binding_selects_the_candidate_for_the_current_schema() {
        let cache = BindingCache::new(1_000_000_000);
        let mut db1 = binding("SELECT * FROM db1.t1", "d1");
        db1.status = crate::binding::STATUS_ENABLED;
        db1.table_names = vec![("db1".to_owned(), "t1".to_owned())];
        let mut db2 = binding("SELECT * FROM db2.t1", "d2");
        db2.status = crate::binding::STATUS_ENABLED;
        db2.table_names = vec![("db2".to_owned(), "t1".to_owned())];
        let no_db_digest = binding_no_db_digest(&db1.bind_sql);
        cache.set_binding("d1", db1).unwrap();
        cache.set_binding("d2", db2).unwrap();

        let stmt_tables = vec![(String::new(), "t1".to_owned())];
        let matched = cache
            .matching_binding(&no_db_digest, &stmt_tables, "db2", false)
            .expect("the db2 binding matches while db2 is current");
        assert_eq!(matched.sql_digest, "d2");

        // A schema with no binding matches nothing without fuzzy binding.
        assert!(cache
            .matching_binding(&no_db_digest, &stmt_tables, "db9", false)
            .is_none());
        // An unknown no-DB digest never reaches the store.
        assert!(cache
            .matching_binding("nope", &stmt_tables, "db1", false)
            .is_none());
    }

    /// New coverage: `SetBinding` propagates a parse failure of `BindSQL`,
    /// the one error Go's signature can return (line 386).
    #[test]
    fn set_binding_rejects_unparsable_bind_sql() {
        let cache = BindingCache::new(1_000_000_000);
        let err = cache
            .set_binding("d", binding("NOT A STATEMENT", ""))
            .unwrap_err();
        assert!(format!("{err}").contains("NOT A STATEMENT"), "{err}");
    }

    /// New coverage: `SetMemCapacity` retunes the budget for the NEXT
    /// admission without evicting anything, which is `UpdateMaxCost`'s
    /// documented behaviour and what `LoadFromStorageToCache` relies on.
    #[test]
    fn set_mem_capacity_does_not_evict_immediately() {
        let one = binding("SELECT * FROM t1", "");
        let cache = BindingCache::new(binding_size(&one) * 4);
        cache.set_binding("a", one.clone()).unwrap();
        cache.set_binding("b", one.clone()).unwrap();
        assert_eq!(cache.size(), 2);
        assert_eq!(cache.mem_capacity(), binding_size(&one) * 4);

        cache.set_mem_capacity(binding_size(&one));
        assert_eq!(cache.size(), 2, "shrinking the budget evicts nothing");
        assert_eq!(cache.mem_capacity(), binding_size(&one));

        // The next admission is what enforces the new budget.
        cache.set_binding("c", one.clone()).unwrap();
        assert_eq!(cache.size(), 1);
        assert_eq!(cache.mem_usage(), binding_size(&one));
        assert_eq!(cache.get_all_bindings().len(), 1);
    }
}

/// Go `pickCachedBinding`: of the cached binding and the one from storage,
/// the latest non-deleted one, the cached one first on a tie.
fn pick_cached_binding(cached: Option<Arc<Binding>>, from_storage: Arc<Binding>) -> Option<Arc<Binding>> {
    let bindings: Vec<Arc<Binding>> = cached.into_iter().chain(std::iter::once(from_storage)).collect();
    let max_update_time = bindings.iter().map(|binding| binding_time(&binding.update_time)).max()?;
    bindings
        .into_iter()
        .filter(|binding| binding_time(&binding.update_time) == max_update_time)
        .find(|binding| binding.status != crate::binding::STATUS_DELETED)
}
