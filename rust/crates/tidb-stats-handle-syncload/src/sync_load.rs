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

//! Go `pkg/statistics/handle/syncload`: per-item synchronous statistics load
//! coordination, including global singleflight, urgent/expired queues, and
//! the one-retry worker contract.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Weak};
use tidb_goruntime::chan as mpsc;
use tidb_goruntime::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tidb_stats::{Column, CopyIntent, Index};
use tidb_stats_handle_cache::Cache;
use tidb_stats_handle_storage::cluster_stats_load::ClusterStatsItem;
use tidb_stats_handle_types::stats_cache::StatsCache;

/// Storage half of Go's statistics sync/async load worker.
pub trait StatisticsItemLoader: Send + Sync {
    /// Loads the requested items and returns refreshed planner tables for
    /// publication into the in-process cache. The domain's loader installs them
    /// in the node's cache itself and returns none.
    fn load_items(
        &self,
        items: &[tidb_model::StatsLoadItem],
    ) -> Result<Vec<(i64, Arc<tidb_stats::Table>)>, String>;
}

const RETRY_COUNT: usize = 1;

/// Go `GetSyncLoadConcurrencyByCPU`.
#[must_use]
pub fn get_sync_load_concurrency_by_cpu() -> usize {
    let cores = std::thread::available_parallelism().map_or(1, usize::from);
    match cores {
        0..=8 => 5,
        9..=16 => 6,
        17..=32 => 8,
        _ => 10,
    }
}

/// One result delivered by Go's `singleflight.DoChan`.
///
/// A transport error comes from queue admission or the singleflight
/// operation's own timer. An item result means a worker consumed the task;
/// its optional load error is diagnostic and does not make
/// `SyncWaitStatsLoad` fail.
#[derive(Clone, Debug)]
pub enum SyncLoadOutcome {
    /// The request never reached a worker.
    TransportError(String),
    /// A worker loaded the item.
    Item {
        /// The item.
        item: tidb_model::TableItemID,
        /// The load's error, when it failed.
        error: Option<String>,
    },
}

struct NeededItemTask {
    item: tidb_model::StatsLoadItem,
    to_timeout: Instant,
    result: mpsc::Sender<SyncLoadOutcome>,
    loader: Arc<dyn StatisticsItemLoader>,
    cache: Weak<dyn StatsCache>,
}

type Listener = mpsc::Sender<SyncLoadOutcome>;

static GLOBAL_SINGLEFLIGHT: LazyLock<Mutex<HashMap<String, Vec<Listener>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// One statistics handle's synchronous-load queues and workers.
pub struct StatisticsLoadWorkers {
    needed_items: tidb_goruntime::chan::Sender<NeededItemTask>,
    _needed_items_receiver: tidb_goruntime::chan::Receiver<NeededItemTask>,
    _timeout_items_receiver: tidb_goruntime::chan::Receiver<NeededItemTask>,
    stop: Option<tidb_goruntime::chan::Sender<()>>,
    workers: Vec<tidb_goruntime::proc::JoinHandle<()>>,
}

impl StatisticsLoadWorkers {
    /// Starts the configured domain pool. Sessions share this owner instead
    /// of constructing workers when they build their schema catalog.
    #[must_use]
    pub fn new() -> Arc<Self> {
        let config = tidb_config::config_tree::config::get_global_config();
        let performance = &config.performance;
        let concurrency = match performance.stats_load_concurrency {
            configured if configured < 0 => 0,
            0 => get_sync_load_concurrency_by_cpu(),
            configured => usize::try_from(configured).unwrap_or(usize::MAX),
        };
        let lease = serde_json::from_value::<tidb_config_configtypes::Duration>(
            serde_json::Value::String(performance.stats_lease.clone()),
        )
        .ok()
        .and_then(|duration| u64::try_from(duration.0).ok())
        .map(Duration::from_nanos)
        .filter(|duration| !duration.is_zero())
        .unwrap_or(Duration::from_secs(3));
        Self::with_settings(concurrency, performance.stats_load_queue_size, lease / 10)
    }

    fn with_settings(concurrency: usize, queue_size: usize, retry_backoff: Duration) -> Arc<Self> {
        let (needed_tx, needed_rx) = tidb_goruntime::chan::bounded(queue_size);
        let (timeout_tx, timeout_rx) = tidb_goruntime::chan::bounded(queue_size);
        let (stop, stopped) = tidb_goruntime::chan::bounded(0);
        let mut workers = Vec::with_capacity(concurrency);
        for _ in 0..concurrency {
            let needed_rx = needed_rx.clone();
            let timeout_rx = timeout_rx.clone();
            let timeout_tx = timeout_tx.clone();
            let stopped = stopped.clone();
            workers.push(
                tidb_goruntime::go::Builder::new()
                    .name("stats-sync-load".to_owned())
                    .spawn(move || {
                        worker_loop(needed_rx, timeout_rx, timeout_tx, retry_backoff, stopped)
                    })
                    .expect("spawning statistics load worker"),
            );
        }
        tidb_logutil::bg_logger().info(
            "start load stats sub workers",
            &[tidb_log::Field::int("workerCount", concurrency)],
        );
        Arc::new(Self {
            needed_items: needed_tx,
            _needed_items_receiver: needed_rx,
            _timeout_items_receiver: timeout_rx,
            stop: Some(stop),
            workers,
        })
    }
}

impl Drop for StatisticsLoadWorkers {
    fn drop(&mut self) {
        // Closing the domain exit channel wakes every idle worker immediately.
        self.stop.take();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

/// Go `statsSyncLoad`: the synchronous statistics-load requests and the
/// workers that serve them.
pub struct SyncLoadService {
    pool: Arc<StatisticsLoadWorkers>,
    loader: Arc<dyn StatisticsItemLoader>,
    cache: Weak<dyn StatsCache>,
}

impl SyncLoadService {
    /// The worker pool this service runs on.
    #[must_use]
    pub fn pool(&self) -> &Arc<StatisticsLoadWorkers> {
        &self.pool
    }

    #[cfg(test)]
    fn with_settings(
        loader: Arc<dyn StatisticsItemLoader>,
        cache: Weak<dyn StatsCache>,
        concurrency: usize,
        queue_size: usize,
        retry_backoff: Duration,
    ) -> Arc<Self> {
        Self::with_pool(
            loader,
            cache,
            StatisticsLoadWorkers::with_settings(concurrency, queue_size, retry_backoff),
        )
    }

    /// A service over the worker pool `pool`.
    pub fn with_pool(
        loader: Arc<dyn StatisticsItemLoader>,
        cache: Weak<dyn StatsCache>,
        pool: Arc<StatisticsLoadWorkers>,
    ) -> Arc<Self> {
        Arc::new(Self {
            pool,
            loader,
            cache,
        })
    }

    /// Go `SendLoadRequests`: queues `items` for the workers.
    pub fn request(
        self: &Arc<Self>,
        items: &[tidb_model::StatsLoadItem],
        timeout: Duration,
    ) -> Vec<mpsc::Receiver<SyncLoadOutcome>> {
        items
            .iter()
            .map(|item| self.request_one(*item, timeout))
            .collect()
    }

    /// Go `statsSyncLoad.SyncWaitStatsLoad` over a statement's pending loads
    /// (Go `sc.StatsLoad`: `ResultCh`, `NeededItems`, `Timeout`,
    /// `LoadStartTime`): every result channel is read before one timer of
    /// `timeout` fires, and each needed item must have been delivered.
    ///
    /// A needed item left undelivered is queued for the async loader marked
    /// `IsSyncLoadFailed`, which Go's statistics reads queue when they find
    /// the item missing after a timed-out sync load.
    ///
    /// # Errors
    /// Go's messages: the timer fired, a channel closed, or an item was not
    /// delivered in time.
    pub fn sync_wait_stats_load(
        result_ch: Vec<mpsc::Receiver<SyncLoadOutcome>>,
        needed_items: &[tidb_model::StatsLoadItem],
        timeout: Duration,
        load_start_time: Instant,
    ) -> Result<(), &'static str> {
        use tidb_stats_handle_metrics::{SYNC_LOAD_HISTOGRAM, SYNC_LOAD_TIMEOUT_TOTAL, SYNC_LOAD_TOTAL};

        if needed_items.is_empty() {
            return Ok(());
        }
        let mut error_msgs = Vec::new();
        let mut result_check_map =
            needed_items.iter().map(|item| item.table_item_id).collect::<std::collections::HashSet<_>>();
        let now = Instant::now();
        let deadline = now.checked_add(timeout).unwrap_or(now);
        let mut result = Ok(());
        for result_ch in result_ch {
            let received = result_ch.recv_timeout(deadline.saturating_duration_since(Instant::now()));
            SYNC_LOAD_TOTAL.inc();
            match received {
                // This error is from `SendLoadRequests`, which hands the
                // task to a worker, not the statistics loading error.
                Ok(SyncLoadOutcome::TransportError(error)) => error_msgs.push(error),
                Ok(SyncLoadOutcome::Item { item, error }) => {
                    // This error is from the statistics loading.
                    if let Some(error) = error {
                        error_msgs.push(error);
                    }
                    result_check_map.remove(&item);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    SYNC_LOAD_TIMEOUT_TOTAL.inc();
                    result = Err("sync load stats timeout");
                    break;
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    result = Err("sync load stats channel closed unexpectedly");
                    break;
                }
            }
        }
        if !error_msgs.is_empty() {
            tidb_stats_handle_logutil::stats_logger().warn(
                "SyncWaitStatsLoad meets error",
                &[tidb_log::Field::new(
                    "errors",
                    tidb_log::Value::Array(error_msgs.into_iter().map(tidb_log::Value::Str).collect()),
                )],
            );
        }
        if result.is_ok() {
            if result_check_map.is_empty() {
                SYNC_LOAD_HISTOGRAM.observe(load_start_time.elapsed().as_millis() as f64);
                return Ok(());
            }
            // Some items were not delivered within the wait window, e.g. the
            // singleflight request timed out before any worker picked it up,
            // or the request channel was full. It is reported as an error
            // just like the timer, so the caller marks the statement as
            // sync-load failed whichever of the two timeouts fires first.
            SYNC_LOAD_TIMEOUT_TOTAL.inc();
            result = Err("sync load stats failed: some requested items are not loaded in time");
        }
        for needed in needed_items {
            if result_check_map.contains(&needed.table_item_id) {
                let mut item = needed.table_item_id;
                item.is_sync_load_failed = true;
                tidb_stats_asyncload::ASYNC_LOAD_HISTOGRAM_NEEDED_ITEMS.insert(item, needed.full_load);
            }
        }
        result
    }

    fn request_one(
        self: &Arc<Self>,
        item: tidb_model::StatsLoadItem,
        timeout: Duration,
    ) -> mpsc::Receiver<SyncLoadOutcome> {
        let (listener_tx, listener_rx) = mpsc::bounded(1);
        let key = item.key();
        {
            let mut flights = GLOBAL_SINGLEFLIGHT
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(listeners) = flights.get_mut(&key) {
                listeners.push(listener_tx);
                return listener_rx;
            }
            flights.insert(key.clone(), vec![listener_tx]);
        }

        let service = Arc::clone(self);
        tidb_goruntime::go::spawn(move || {
            let outcome = service.run_flight(item, timeout);
            let mut flights = GLOBAL_SINGLEFLIGHT
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let listeners = flights.remove(&key).unwrap_or_default();
            for listener in listeners {
                let _ = listener.send(outcome.clone());
            }
        });
        listener_rx
    }

    fn run_flight(
        &self,
        item: tidb_model::StatsLoadItem,
        timeout: Duration,
    ) -> SyncLoadOutcome {
        let now = Instant::now();
        let deadline = now.checked_add(timeout).unwrap_or(now);
        let (result_tx, result_rx) = mpsc::bounded(1);
        let task = NeededItemTask {
            item,
            to_timeout: deadline,
            result: result_tx,
            loader: Arc::clone(&self.loader),
            cache: self.cache.clone(),
        };
        match self
            .pool
            .needed_items
            .send_timeout(task, deadline.saturating_duration_since(Instant::now()))
        {
            Ok(()) => tidb_stats_handle_metrics::SYNC_LOAD_DEDUP_TOTAL.inc(),
            Err(tidb_goruntime::chan::SendTimeoutError::Timeout(_)) => {
                return SyncLoadOutcome::TransportError(
                    "sync load stats channel is full and timeout sending task to channel"
                        .to_owned(),
                );
            }
            Err(tidb_goruntime::chan::SendTimeoutError::Disconnected(_)) => {
                return SyncLoadOutcome::TransportError(
                    "sync load stats channel closed unexpectedly".to_owned(),
                );
            }
        }
        wait_for_task_result(result_rx, deadline)
    }
}

fn wait_for_task_result(
    result_rx: mpsc::Receiver<SyncLoadOutcome>,
    deadline: Instant,
) -> SyncLoadOutcome {
    let remaining = deadline.saturating_duration_since(Instant::now());
    match result_rx.recv_timeout(remaining) {
        Ok(result) => result,
        Err(mpsc::RecvTimeoutError::Timeout) => {
            SyncLoadOutcome::TransportError("sync load took too long to return".to_owned())
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            // Go's request goroutine retains task.ResultCh even when an expired
            // task is dropped because the timeout queue is full. In that case
            // only the original request timer completes the request.
            tidb_goruntime::proc::sleep(deadline.saturating_duration_since(Instant::now()));
            SyncLoadOutcome::TransportError("sync load took too long to return".to_owned())
        }
    }
}

/// The column or index [`update_cached_item`] installs: Go's `colHist` and
/// `idxHist` arguments, one of which is nil.
pub enum LoadedItem {
    /// Go `colHist`.
    Column(Column),
    /// Go `idxHist`.
    Index(Index),
}

impl LoadedItem {
    /// The statistics read from storage as an object of `table_info`; `None`
    /// when the table no longer has the column or index.
    #[must_use]
    pub fn new(item: &ClusterStatsItem, table_id: i64, table_info: &tidb_model::table_info::TableInfo) -> Option<Self> {
        if item.is_index {
            item.to_index(table_id, table_info).map(Self::Index)
        } else {
            item.to_column(table_id, table_info).map(Self::Column)
        }
    }
}

/// Go `statsSyncLoad.updateCachedItem`: installs one loaded item in the
/// cached copy of the table. A fully loaded item is never downgraded, and
/// a request for the metadata alone does not replace an item already there.
pub fn update_cached_item(cache: &Cache, table_id: i64, item: LoadedItem, full_loaded: bool) -> bool {
    match item {
        LoadedItem::Column(column) => cache.update_table(table_id, CopyIntent::ColumnMapWritable, |table| {
            let id = column.histogram.id;
            if table.hist_coll.get_column(id).is_some_and(|c| c.is_full_load() || !full_loaded) {
                return Err(false);
            }
            // All the objects share the same stats version.
            if tidb_stats::is_analyzed(column.stats_version) {
                table.hist_coll.stats_version = i32::try_from(column.stats_version).unwrap_or(i32::MAX);
            }
            if let Some(existence) = &table.existence_map {
                existence
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .insert_column(id, column.stats_available());
            }
            table.hist_coll.set_column(id, column);
            Ok(())
        }),
        LoadedItem::Index(index) => cache.update_table(table_id, CopyIntent::IndexMapWritable, |table| {
            let id = index.histogram.id;
            if table.hist_coll.get_index(id).is_some_and(|i| i.is_full_load() || !full_loaded) {
                return Err(true);
            }
            if index.is_analyzed() {
                if let Some(existence) = &table.existence_map {
                    existence
                        .write()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert_index(id, true);
                }
                table.hist_coll.stats_version = i32::try_from(index.stats_version).unwrap_or(i32::MAX);
            }
            table.hist_coll.set_index(id, index);
            Ok(())
        }),
    }
}

fn worker_loop(
    needed_rx: tidb_goruntime::chan::Receiver<NeededItemTask>,
    timeout_rx: tidb_goruntime::chan::Receiver<NeededItemTask>,
    timeout_tx: tidb_goruntime::chan::Sender<NeededItemTask>,
    retry_backoff: Duration,
    stopped: tidb_goruntime::chan::Receiver<()>,
) {
    while let Some(task) = drain_task(&needed_rx, &timeout_rx, &timeout_tx, &stopped) {
        handle_task(task, retry_backoff);
    }
}

fn drain_task(
    needed_rx: &tidb_goruntime::chan::Receiver<NeededItemTask>,
    timeout_rx: &tidb_goruntime::chan::Receiver<NeededItemTask>,
    timeout_tx: &tidb_goruntime::chan::Sender<NeededItemTask>,
    stopped: &tidb_goruntime::chan::Receiver<()>,
) -> Option<NeededItemTask> {
    loop {
        // Go drainColTask waits on both queues and domain shutdown. Each
        // worker receives independently; no receiver lock or idle timer.
        tidb_goruntime::select! {
            recv(stopped) -> _ => return None,
            recv(needed_rx) -> task => {
                let task = task.ok()?;
                if Instant::now() > task.to_timeout {
                    let _ = timeout_tx.try_send(task);
                    continue;
                }
                return Some(task);
            }
            recv(timeout_rx) -> task => {
                let task = task.ok()?;
                tidb_goruntime::select! {
                    recv(stopped) -> _ => return None,
                    recv(needed_rx) -> urgent => {
                        let _ = timeout_tx.try_send(task);
                        return urgent.ok();
                    }
                    default => return Some(task),
                }
            }
        }
    }
}

fn handle_task(task: NeededItemTask, retry_backoff: Duration) {
    let mut error = None;
    for retry in 0..=RETRY_COUNT {
        let loaded = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            task.loader
                .load_items(std::slice::from_ref(&task.item))
        }))
        .unwrap_or_else(|panic| {
            tidb_stats_handle_logutil::stats_logger().error(
                "handleOneItemTask panicked",
                &[tidb_logutil::panic_field("recover", &*panic), tidb_logutil::zap_stack()],
            );
            Err(format!("stats loading panicked: {}", tidb_logutil::panic_text(&*panic)))
        });
        match loaded {
            Ok(tables) => {
                if let Some(cache) = task.cache.upgrade() {
                    cache.update_stats_cache(tables);
                }
                error = None;
                break;
            }
            Err(load_error) => {
                if retry < RETRY_COUNT {
                    // Go `SubLoadWorker`, before it waits to retry.
                    tidb_stats_handle_logutil::stats_err_verbose_sample_logger().warn(
                        "SubLoadWorker: failed to handle one task",
                        &[
                            tidb_logutil::zap_error(&load_error),
                            tidb_log::Field::string("task", task.item.key()),
                            tidb_log::Field::int("retry", retry as i64 + 1),
                        ],
                    );
                }
                error = Some(load_error);
                if retry < RETRY_COUNT {
                    let jitter = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .map_or(0, |now| u64::from(now.subsec_nanos()) % 500);
                    tidb_goruntime::proc::sleep(retry_backoff + Duration::from_micros(jitter));
                }
            }
        }
    }
    let _ = task.result.send(SyncLoadOutcome::Item {
        item: task.item.table_item_id,
        error,
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[derive(Default)]
    struct TestLoader {
        calls: std::sync::atomic::AtomicUsize,
        failures_remaining: std::sync::atomic::AtomicUsize,
        panics_remaining: std::sync::atomic::AtomicUsize,
        delay: Duration,
    }

    impl StatisticsItemLoader for TestLoader {
        fn load_items(
            &self,
            _items: &[tidb_model::StatsLoadItem],
        ) -> Result<Vec<(i64, Arc<tidb_stats::Table>)>, String> {
            self.calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if !self.delay.is_zero() {
                tidb_goruntime::proc::sleep(self.delay);
            }
            if self
                .panics_remaining
                .try_update(
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                    |remaining| remaining.checked_sub(1),
                )
                .is_ok()
            {
                panic!("injected statistics load panic");
            }
            if self
                .failures_remaining
                .try_update(
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                    |remaining| remaining.checked_sub(1),
                )
                .is_ok()
            {
                return Err("injected statistics load failure".to_owned());
            }
            Ok(Vec::new())
        }
    }

    struct BlockingLoader {
        started: mpsc::Sender<()>,
        release: Mutex<mpsc::Receiver<()>>,
        finished: Arc<AtomicBool>,
    }

    impl StatisticsItemLoader for BlockingLoader {
        fn load_items(
            &self,
            _items: &[tidb_model::StatsLoadItem],
        ) -> Result<Vec<(i64, Arc<tidb_stats::Table>)>, String> {
            self.started.send(()).expect("test receives worker start");
            self.release
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .recv()
                .expect("test releases worker");
            self.finished.store(true, Ordering::Release);
            Ok(Vec::new())
        }
    }

    fn item(id: i64, full_load: bool) -> tidb_model::StatsLoadItem {
        tidb_model::StatsLoadItem {
            table_item_id: tidb_model::TableItemID {
                table_id: 90_000 + id,
                id,
                is_index: false,
                is_sync_load_failed: false,
            },
            full_load,
        }
    }

    fn task(id: i64, to_timeout: Instant) -> NeededItemTask {
        let (result, _receiver) = mpsc::bounded(1);
        NeededItemTask {
            item: item(id, true),
            to_timeout,
            result,
            loader: Arc::new(TestLoader::default()),
            cache: Weak::<TestCache>::new(),
        }
    }

    /// A cache that only has to outlive the service under test.
    #[derive(Default)]
    struct TestCache;

    impl StatsCache for TestCache {
        fn update_stats_cache(&self, _tables: Vec<(i64, Arc<tidb_stats::Table>)>) {}
    }

    fn service(loader: Arc<TestLoader>) -> (Arc<TestCache>, Arc<SyncLoadService>) {
        let cache = Arc::new(TestCache::default());
        let service =
            SyncLoadService::with_settings(loader, Arc::downgrade(&cache) as Weak<dyn StatsCache>, 1, 8, Duration::ZERO);
        (cache, service)
    }

    #[test]
    fn dropping_a_worker_pool_waits_for_an_active_worker() {
        let (started_tx, started_rx) = mpsc::bounded(1);
        let (release_tx, release_rx) = mpsc::bounded(1);
        let finished = Arc::new(AtomicBool::new(false));
        let loader = Arc::new(BlockingLoader {
            started: started_tx,
            release: Mutex::new(release_rx),
            finished: Arc::clone(&finished),
        });
        let pool = StatisticsLoadWorkers::with_settings(1, 1, Duration::ZERO);
        let (result, _receiver) = mpsc::bounded(1);
        pool.needed_items
            .send(NeededItemTask {
                item: item(100, true),
                    to_timeout: Instant::now() + Duration::from_secs(1),
                result,
                loader,
                cache: Weak::<TestCache>::new(),
            })
            .expect("queue task");
        started_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("worker starts task");
        let releaser = std::thread::spawn(move || {
            tidb_goruntime::proc::sleep(Duration::from_millis(20));
            release_tx.send(()).expect("release worker");
        });

        drop(pool);
        let finished_when_drop_returned = finished.load(Ordering::Acquire);
        releaser.join().expect("releaser exits");
        assert!(finished_when_drop_returned);
    }

    #[test]
    fn cpu_concurrency_matches_go_thresholds_for_the_current_machine() {
        assert!(matches!(get_sync_load_concurrency_by_cpu(), 5 | 6 | 8 | 10));
    }

    #[test]
    fn concurrent_identical_requests_share_one_load() {
        let admitted = tidb_stats_handle_metrics::SYNC_LOAD_DEDUP_TOTAL.get();
        let (started_tx, started_rx) = mpsc::bounded(2);
        let (release_tx, release_rx) = mpsc::bounded(2);
        let loader = Arc::new(BlockingLoader {
            started: started_tx,
            release: Mutex::new(release_rx),
            finished: Arc::new(AtomicBool::new(false)),
        });
        let cache = Arc::new(TestCache::default());
        let service =
            SyncLoadService::with_settings(loader, Arc::downgrade(&cache) as Weak<dyn StatsCache>, 1, 8, Duration::ZERO);
        let first = service.request(&[item(101, true)], Duration::from_secs(1));
        started_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("first load is active");
        let second = service.request(&[item(101, true)], Duration::from_secs(1));
        // The first task stays active until the second request has joined.
        // A second token also releases a wrongly duplicated task on failure.
        release_tx.send(()).unwrap();
        release_tx.send(()).unwrap();

        assert!(matches!(
            first[0].recv_timeout(Duration::from_secs(1)).unwrap(),
            SyncLoadOutcome::Item { error: None, .. }
        ));
        assert!(matches!(
            second[0].recv_timeout(Duration::from_secs(1)).unwrap(),
            SyncLoadOutcome::Item { error: None, .. }
        ));
        assert!(
            started_rx.try_recv().is_err(),
            "one shared task reaches storage"
        );
        assert!(tidb_stats_handle_metrics::SYNC_LOAD_DEDUP_TOTAL.get() >= admitted + 1.0);
    }

    #[test]
    fn worker_retries_one_failure_or_panic_once() {
        for (id, fail, panic) in [(102, 1, 0), (103, 0, 1)] {
            let loader = Arc::new(TestLoader {
                failures_remaining: std::sync::atomic::AtomicUsize::new(fail),
                panics_remaining: std::sync::atomic::AtomicUsize::new(panic),
                ..TestLoader::default()
            });
            let (_cache, service) = service(Arc::clone(&loader));
            let receivers = service.request(&[item(id, true)], Duration::from_secs(1));
            assert!(matches!(
                receivers[0].recv_timeout(Duration::from_secs(1)).unwrap(),
                SyncLoadOutcome::Item { error: None, .. }
            ));
            assert_eq!(loader.calls.load(std::sync::atomic::Ordering::Relaxed), 2);
        }
    }

    #[test]
    fn second_failure_is_reported_as_an_item_result() {
        let loader = Arc::new(TestLoader {
            failures_remaining: std::sync::atomic::AtomicUsize::new(2),
            ..TestLoader::default()
        });
        let (_cache, service) = service(Arc::clone(&loader));
        let receivers = service.request(&[item(104, true)], Duration::from_secs(1));
        assert!(matches!(
            receivers[0].recv_timeout(Duration::from_secs(1)).unwrap(),
            SyncLoadOutcome::Item { error: Some(_), .. }
        ));
        assert_eq!(loader.calls.load(std::sync::atomic::Ordering::Relaxed), 2);
    }

    #[test]
    fn full_needed_queue_times_out_admission() {
        let loader = Arc::new(TestLoader::default());
        let cache = Arc::new(TestCache::default());
        let service =
            SyncLoadService::with_settings(loader, Arc::downgrade(&cache) as Weak<dyn StatsCache>, 0, 1, Duration::ZERO);
        service
            .pool
            .needed_items
            .send(task(105, Instant::now() + Duration::from_secs(1)))
            .expect("fill the sole queue slot");
        let rejected = service.request(&[item(106, true)], Duration::from_millis(2));
        assert!(matches!(
            rejected[0]
                .recv_timeout(Duration::from_secs(1))
                .unwrap(),
            SyncLoadOutcome::TransportError(error) if error.contains("channel is full")
        ));
    }

    #[test]
    fn urgent_queue_preempts_an_expired_task() {
        let (needed_tx, needed_rx) = tidb_goruntime::chan::bounded(2);
        let (timeout_tx, timeout_rx) = tidb_goruntime::chan::bounded(2);
        timeout_tx
            .send(task(107, Instant::now()))
            .expect("expired task");
        needed_tx
            .send(task(108, Instant::now() + Duration::from_secs(1)))
            .expect("urgent task");

        let (_stop, stopped) = tidb_goruntime::chan::bounded(0);
        let drained = drain_task(&needed_rx, &timeout_rx, &timeout_tx, &stopped).expect("one task");
        assert_eq!(drained.item, item(108, true));
    }

    #[test]
    fn dropped_expired_task_waits_for_the_singleflight_timer() {
        let (sender, receiver) = mpsc::bounded(1);
        drop(sender);
        let started = Instant::now();
        let outcome = wait_for_task_result(receiver, started + Duration::from_millis(20));
        assert!(started.elapsed() >= Duration::from_millis(15));
        assert!(matches!(
            outcome,
            SyncLoadOutcome::TransportError(error)
                if error == "sync load took too long to return"
        ));
    }
}

#[cfg(test)]
mod update_cached_item_tests {
    use tidb_goruntime::sync::RwLock;
    use tidb_stats::histogram::Histogram;
    use tidb_stats::{ColAndIdxExistenceMap, HistColl, StatsLoadedStatus, Table};
    use tidb_stats_handle_cache::CacheUpdate;

    use super::*;

    /// A cache holding table 1, with `change` made to it.
    fn cache_with(change: impl FnOnce(&Table, &mut ColAndIdxExistenceMap)) -> Cache {
        let existence = Arc::new(RwLock::new(ColAndIdxExistenceMap::new(0, 0)));
        let table = Table {
            existence_map: Some(Arc::clone(&existence)),
            hist_coll: HistColl::new(1, 0, 0, 0, 0),
            version: 42,
            ..Table::default()
        };
        change(&table, &mut existence.write().unwrap());
        let cache = Cache::new().unwrap();
        cache.update_stats_cache(CacheUpdate { updated: vec![Arc::new(table)], ..CacheUpdate::default() });
        cache
    }

    fn read(cache: &Cache) -> Arc<Table> {
        cache.with_loaded_table(1, Arc::clone).unwrap()
    }

    fn item(id: i64, status: StatsLoadedStatus) -> ClusterStatsItem {
        ClusterStatsItem {
            id,
            is_index: false,
            stats_ver: 2,
            flag: 0,
            load_status: status,
            histogram: Histogram {
                id,
                ndv: 10,
                last_update_version: 42,
                ..Histogram::default()
            },
            topn: None,
            cms: None,
            fm_sketch: None,
        }
    }

    fn table_info() -> tidb_model::table_info::TableInfo {
        tidb_model::table_info::TableInfo {
            id: 1,
            columns: tidb_model::GoSharedPointerSlice::from_handles(vec![Some(
                tidb_model::GoShared::new(tidb_model::column::ColumnInfo {
                    id: 1,
                    name: tidb_ast::CiString::new("a"),
                    field_type: tidb_datatype::FieldType::new(
                        tidb_datatype::FieldTypeCode::LongLong,
                    ),
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::column::ColumnInfo::default()
                }),
            )]),
            indices: vec![tidb_model::index::IndexInfo {
                id: 2,
                name: tidb_ast::CiString::new("idx_a"),
                state: tidb_model::SchemaState::PUBLIC,
                columns: vec![tidb_model::index::IndexColumn {
                    name: tidb_ast::CiString::new("a"),
                    offset: 0,
                    ..tidb_model::index::IndexColumn::default()
                }]
                .into(),
                ..tidb_model::index::IndexInfo::default()
            }]
            .into(),
            ..tidb_model::table_info::TableInfo::default()
        }
    }

    fn update(cache: &Cache, item: &ClusterStatsItem) -> bool {
        let full_loaded = item.load_status.is_full_load();
        update_cached_item(cache, 1, LoadedItem::new(item, 1, &table_info()).unwrap(), full_loaded)
    }

    #[test]
    fn a_load_replaces_only_the_evicted_item_and_no_table_a_statement_holds() {
        let evicted = item(1, StatsLoadedStatus::all_evicted());
        let cache = cache_with(|table, _| {
            table.hist_coll.set_column(1, evicted.to_column(1, &table_info()).unwrap());
        });
        let held = read(&cache);
        assert!(update(&cache, &item(1, StatsLoadedStatus::full_load())));
        assert!(held.hist_coll.get_column(1).unwrap().is_all_evicted());
        assert!(read(&cache).hist_coll.get_column(1).unwrap().is_full_load());
        assert!(!update(&cache, &evicted));
        assert!(read(&cache).hist_coll.get_column(1).unwrap().is_full_load());
    }

    #[test]
    fn a_column_known_but_never_analyzed_gets_go_empty_column() {
        let cache = cache_with(|_, existence| {
            existence.insert_column(1, false);
        });
        let table_info = table_info();
        let info = table_info.find_column_by_id(1).unwrap();
        let empty = tidb_stats::empty_column(1, table_info.pk_is_handle, info);
        assert!(update_cached_item(&cache, 1, LoadedItem::Column(empty), true));
        let current = read(&cache);
        assert!(current.hist_coll.get_column(1).is_some());
        let (column, load_needed, analyzed) = current.column_load_needed(1, true);
        assert!(column.is_none() && !load_needed && !analyzed);
    }

    #[test]
    fn an_analyzed_column_or_index_the_table_does_not_hold_is_added() {
        let cache = cache_with(|_, existence| {
            existence.insert_column(1, true);
            existence.insert_index(2, true);
        });
        assert!(update(&cache, &item(1, StatsLoadedStatus::full_load())));
        assert!(update(&cache, &ClusterStatsItem { is_index: true, ..item(2, StatsLoadedStatus::full_load()) }));
        let current = read(&cache);
        let (column, load_needed, analyzed) = current.column_load_needed(1, true);
        assert!(column.unwrap().is_full_load() && !load_needed && analyzed);
        let (index, load_needed) = current.index_load_needed(2);
        assert!(index.unwrap().is_full_load() && !load_needed);
    }
}
