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

//! Node-owned global bindings. Storage reload, owner GC and usage writes
//! share one live cache and independent internal sessions.

use std::sync::Arc;
use tidb_goruntime::chan as mpsc;
use tidb_goruntime::sync::Mutex;
use tidb_goruntime::proc::JoinHandle;
use std::time::{Duration, Instant};

use tidb_infoschema_issyncer::catalog_watch::InfoCache;
use tidb_store_driver_txn::cluster_storage::MutationBuffer;
use crate::binding_cache::SharedBindingCache;

/// Go pkg/bindinfo.Lease, independent of the schema lease.
const BINDING_LEASE: Duration = crate::binding_operator::LEASE;

/// Go `NewBindingHandle`'s `sPool`: the domain's internal sessions. Each
/// operation owns its transaction; no user transaction supplies storage.
pub trait BindingSessionPool: Send + Sync {
    /// Incremental SELECT with Go's clock-skew boundary, or initial full load.
    fn load(&self, boundary: Option<&str>) -> Result<Vec<Vec<tidb_datatype::Datum>>, String>;
    /// Go's serialized tombstone GC transaction.
    fn gc(&self) -> Result<(), String>;
    /// Persist usage in bounded transactions and acknowledge committed batches.
    fn write_usage(&self, bindings: &[Arc<crate::binding::Binding>]) -> Result<(), String>;
}

/// The node's committed binding image and its storage refresh authority.
pub trait ClusterBindings: Send + Sync {
    /// Shared live planner cache.
    fn cache(&self) -> SharedBindingCache;
    /// Whether [`Self::cache`] holds no binding. Every statement asks, so an
    /// implementation answers without taking a count on the shared cache.
    fn cache_is_empty(&self) -> bool {
        self.cache().is_empty()
    }
    /// Go `LoadFromStorageToCache(fullLoad, ...)`: refresh from committed
    /// storage, every row when `full_load` and otherwise those updated since
    /// the last load; failures retain the prior image.
    fn reload(&self, full_load: bool) -> Result<(), String>;
    /// Whether a pending commit modifies a binding record.
    fn has_changes(&self, buffer: &MutationBuffer) -> bool;
    /// Run owner-gated tombstone collection.
    fn gc(&self) -> Result<(), String>;
    /// Run this node's usage flush when the live process switch allows it.
    fn write_usage(&self) -> Result<(), String>;
    /// Join shared cache and election lifetimes after the worker stops.
    fn close(&self);
}

struct StoredBindings {
    catalog: Arc<InfoCache>,
    globals: std::sync::Arc<dyn tidb_variable::GlobalVarAccessor + Send + Sync>,
    cache: SharedBindingCache,
    owner: Arc<dyn tidb_owner::Manager>,
    sessions: Arc<dyn BindingSessionPool>,
    // Serialize the entire read/publication, preventing an older reload from
    // overwriting the image reloaded after a successful local commit.
    refresh: Mutex<()>,
    /// Every commit asks whether it wrote bindings; a reload rewrites the
    /// range. Readers take their thread's shard, not a count every core shares.
    record_range: tidb_goruntime::sync::ShardedRwLock<Option<(tidb_kv::Key, tidb_kv::Key)>>,
}

impl ClusterBindings for StoredBindings {
    fn cache(&self) -> SharedBindingCache {
        self.cache.clone()
    }

    fn cache_is_empty(&self) -> bool {
        self.cache.is_empty()
    }

    fn reload(&self, full_load: bool) -> Result<(), String> {
        let _refresh = self
            .refresh
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let catalog = self.catalog.get_latest();
        let (_, bind_info) = catalog
            .try_table_info_by_name("mysql", "bind_info")
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "table mysql.bind_info does not exist".to_owned())?;
        let start = tidb_tablecodec::table_key::gen_table_record_prefix(bind_info.read().id);
        let mut end = start.clone();
        // Record prefixes end in '_r'; its successor bounds precisely this table.
        *end.last_mut().expect("record prefix") += 1;
        // Go `readBindingsFromStorage`: a SELECT through an internal session.
        let boundary = if full_load {
            None
        } else {
            self.cache.load().update_time_boundary()
        };
        let rows = self.sessions.load(boundary.as_deref())?;
        let quota = self
            .globals
            .get("tidb_mem_quota_binding_cache")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or_else(|| self.cache.load().mem_capacity());
        self.cache.load().update_storage_rows(rows, quota, full_load);
        *self
            .record_range
            .write()
            .unwrap_or_else(|error| error.into_inner()) = Some((start.into(), end.into()));
        Ok(())
    }

    fn gc(&self) -> Result<(), String> {
        if !self.owner.is_owner() {
            return Ok(());
        }
        self.sessions.gc()
    }
    fn write_usage(&self) -> Result<(), String> {
        if !self
            .globals
            .get("tidb_enable_binding_usage")
            .ok()
            .is_some_and(|value| value == "1" || value.eq_ignore_ascii_case("ON"))
        {
            return Ok(());
        }
        self.sessions.write_usage(&self.cache.load().get_all_bindings())
    }
    fn close(&self) {
        self.cache.load().close();
        self.owner.close();
    }

    fn has_changes(&self, buffer: &MutationBuffer) -> bool {
        let range = self
            .record_range
            .read()
            .unwrap_or_else(|error| error.into_inner());
        range
            .as_ref()
            .is_some_and(|(start, end)| buffer.has_keys_in_range(start, end))
    }
}

/// Stops and joins the binding worker before its transaction authority closes.
pub struct BindingReloader {
    stop: Option<mpsc::Sender<()>>,
    worker: Option<JoinHandle<()>>,
}

impl Drop for BindingReloader {
    fn drop(&mut self) {
        self.stop.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

/// Go `InitBindingHandle` after `NewBindingHandle(sPool)`: load the initial
/// image through `sessions` before accepting connections, then follow peer
/// changes.
pub fn start_binding_cache(
    sessions: Arc<dyn BindingSessionPool>,
    catalog: Arc<InfoCache>,
    globals: std::sync::Arc<dyn tidb_variable::GlobalVarAccessor + Send + Sync>,
    owner: Arc<dyn tidb_owner::Manager>,
) -> Result<(Arc<dyn ClusterBindings>, BindingReloader), String> {
    let bindings: Arc<dyn ClusterBindings> = Arc::new(StoredBindings {
        catalog,
        globals,
        owner: Arc::clone(&owner),
        sessions,
        cache: SharedBindingCache::default(),
        refresh: Mutex::new(()),
        record_range: tidb_goruntime::sync::ShardedRwLock::new(None),
    });
    // Go `InitBindingHandle`'s `LoadFromStorageToCache(true, false)`.
    bindings.reload(true)?;
    owner.campaign_owner(&[]).map_err(|error| {
        bindings.close();
        error
    })?;
    let worker = BindingReloader::spawn(
        Arc::clone(&bindings),
        [BINDING_LEASE, BINDING_LEASE * 100, BINDING_LEASE * 100],
        || Duration::from_secs(rand::random_range(10_800..=21_600)),
    )?;
    Ok((bindings, worker))
}

impl BindingReloader {
    /// Starts Go's binding maintenance loop over `target`: reload, usage flush
    /// and cleanup at `intervals`.
    pub fn spawn(
        target: Arc<dyn ClusterBindings>,
        intervals: [Duration; 3],
        next_usage: impl Fn() -> Duration + Send + 'static,
    ) -> Result<Self, String> {
        let (stop, stopped) = mpsc::unbounded();
        let cleanup = Arc::clone(&target);
        let worker = tidb_worker_stack::sql_worker_thread("tidb-binding-maintenance")
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let mut deadlines = intervals.map(|interval| Instant::now() + interval);
                    loop {
                        let delay = deadlines
                            .iter()
                            .min()
                            .unwrap()
                            .saturating_duration_since(Instant::now());
                        if !matches!(
                            stopped.recv_timeout(delay),
                            Err(mpsc::RecvTimeoutError::Timeout)
                        ) {
                            break;
                        }
                        for index in 0..3 {
                            let now = Instant::now();
                            if now < deadlines[index] {
                                continue;
                            }
                            // Go `globalBindHandleWorkerLoop`'s lines.
                            let logger = tidb_logutil::bg_logger();
                            match index {
                                0 => {
                                    if let Err(error) = target.reload(false) {
                                        logger.error(
                                            "update bindinfo failed",
                                            &[tidb_logutil::zap_error(error)],
                                        );
                                    }
                                }
                                1 => {
                                    if let Err(error) = target.gc() {
                                        logger.error(
                                            "GC bind record failed",
                                            &[tidb_logutil::zap_error(error)],
                                        );
                                    }
                                }
                                _ => {
                                    if let Err(error) = target.write_usage() {
                                        logger.warn(
                                            "BindingHandle.UpdateBindingUsageInfoToStorage",
                                            &[tidb_logutil::zap_error(error)],
                                        );
                                    }
                                }
                            }
                            let interval = if index == 2 {
                                next_usage()
                            } else {
                                intervals[index]
                            };
                            let now = Instant::now();
                            deadlines[index] = if index == 2 {
                                now + interval
                            } else {
                                let elapsed = now.saturating_duration_since(deadlines[index]);
                                now + interval
                                    - Duration::from_nanos(
                                        (elapsed.as_nanos() % interval.as_nanos()) as u64,
                                    )
                            };
                        }
                    }
                }));
                target.close();
                if let Err(payload) = result {
                    tidb_logutil::log_recovered_panic("globalBindHandleWorkerLoop", payload.as_ref());
                }
            })
            .map_err(|error| {
                cleanup.close();
                error.to_string()
            })?;
        Ok(Self {
            stop: Some(stop),
            worker: Some(worker),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    #[test]
    fn binding_gc_follows_current_owner_and_stops_after_retirement() {
        use tidb_owner::Manager;
        struct Pool(AtomicUsize);
        impl BindingSessionPool for Pool {
            fn load(&self, _: Option<&str>) -> Result<Vec<Vec<tidb_datatype::Datum>>, String> {
                unreachable!()
            }
            fn gc(&self) -> Result<(), String> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
            fn write_usage(&self, _: &[Arc<crate::binding::Binding>]) -> Result<(), String> {
                unreachable!()
            }
        }
        let owner = Arc::new(tidb_owner::MockManager::new(
            tidb_owner::Context::background(),
            "binding-test".to_owned(),
            Some("binding-test-store"),
            "/tidb/bindinfo/owner",
        ));
        let pool = Arc::new(Pool(AtomicUsize::new(0)));
        let bindings = StoredBindings {
            catalog: Arc::new(InfoCache::new(
                tidb_infoschema::SessionExtendedInfoSchema::init_with_db_infos(
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                    0,
                ),
            )),
            globals: std::sync::Arc::new(tidb_variable::MockGlobalAccessor::new()),
            cache: SharedBindingCache::default(),
            owner: owner.clone(),
            sessions: pool.clone(),
            refresh: Mutex::new(()),
            record_range: tidb_goruntime::sync::ShardedRwLock::new(None),
        };
        bindings.gc().unwrap();
        assert_eq!(pool.0.load(Ordering::SeqCst), 0);
        owner.campaign_owner(&[]).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !owner.is_owner() {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        bindings.gc().unwrap();
        assert_eq!(pool.0.load(Ordering::SeqCst), 1);
        owner.campaign_cancel();
        assert!(!owner.is_owner());
        bindings.gc().unwrap();
        assert_eq!(pool.0.load(Ordering::SeqCst), 1);
        bindings.close();
    }

    #[derive(Default)]
    struct Target {
        cache: SharedBindingCache,
        reload: AtomicUsize,
        gc: AtomicUsize,
        usage: AtomicUsize,
        closed: AtomicBool,
    }
    impl ClusterBindings for Target {
        fn cache(&self) -> SharedBindingCache {
            self.cache.clone()
        }
        fn reload(&self, _full_load: bool) -> Result<(), String> {
            self.reload.fetch_add(1, Ordering::SeqCst);
            Err("injected reload failure".to_owned())
        }
        fn gc(&self) -> Result<(), String> {
            self.gc.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn write_usage(&self) -> Result<(), String> {
            self.usage.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn has_changes(&self, _: &MutationBuffer) -> bool {
            false
        }
        fn close(&self) {
            self.closed.store(true, Ordering::SeqCst);
            self.cache.load().close();
        }
    }
    #[test]
    fn independent_maintenance_ticks_continue_after_errors_and_join_on_close() {
        let target = Arc::new(Target::default());
        let worker = BindingReloader::spawn(
            target.clone(),
            [
                Duration::from_millis(5),
                Duration::from_millis(10),
                Duration::from_millis(15),
            ],
            || Duration::from_millis(10),
        )
        .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while target.usage.load(Ordering::SeqCst) < 2 {
            assert!(Instant::now() < deadline);
            tidb_goruntime::proc::sleep(Duration::from_millis(1));
        }
        drop(worker);
        assert!(target.closed.load(Ordering::SeqCst));
        let counts = [
            target.reload.load(Ordering::SeqCst),
            target.gc.load(Ordering::SeqCst),
            target.usage.load(Ordering::SeqCst),
        ];
        assert!(counts.iter().all(|count| *count >= 2));
        tidb_goruntime::proc::sleep(Duration::from_millis(20));
        assert_eq!(
            counts,
            [
                target.reload.load(Ordering::SeqCst),
                target.gc.load(Ordering::SeqCst),
                target.usage.load(Ordering::SeqCst)
            ]
        );
    }
}
