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

//! Go `pkg/store/gcworker/gc_worker.go`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use chrono::{DateTime, FixedOffset, Local};
use tidb_ddl::ddl_delete_range::{
    complete_delete_range, delete_done_record, load_delete_ranges, load_done_delete_ranges,
    DelRangeTask,
};
use tidb_domain_core::domain::Domain;
use tidb_domain_infosync::{info_syncer, tiflash_manager};
use tidb_gocontext::{CancelFunc, Context, GoContext as _};
use tidb_goruntime::chan as mpsc;
use tidb_goruntime::chan::{Receiver, Sender};
use tidb_goruntime::proc::JoinHandle;
use tidb_goruntime::sync::Mutex;
use tidb_kv::driver::tikv_store::TikvStore;
use tidb_kv::pd_client::PdClient;
use tidb_log::{Field, Value};
use tidb_session::domain::cluster_session_node::{DomainSessions as _, SystemSqlExecutor};
use tidb_session::domain::session_api::SessionContext;
use tidb_sqlescape::SqlArg;
use tidb_sqlexec::SqlExecutor as _;
use tidb_store_driver_txn::transaction::StoreClient;
use tikv_client::async_util::Cancellation;
use tikv_client::pd_keyspace::is_keyspace_using_keyspace_level_gc;
use tikv_client::proto::keyspacepb::{KeyspaceMeta, KeyspaceState};
use tikv_client::proto::{errorpb, kvrpcpb, metapb};
use tikv_client::request::{Keyspace, MAX_KEYSPACE_ID, NULL_KEYSPACE_ID};
use tikv_client::transaction::gc::{
    new_gc_resolve_lock_max_backoffer, resolve_locks_for_range, BaseRegionLockResolver,
    RegionLockResolver, SharedBackoffer,
};
use tikv_client::transaction::range_task::{RangeTaskHandler, Runner, TaskStat};

pub(crate) const BOOLEAN_TRUE: &str = "true";
pub(crate) const BOOLEAN_FALSE: &str = "false";

const GC_WORKER_TICK_INTERVAL: Duration = Duration::from_secs(60);
pub(crate) const GC_WORKER_LEASE: Duration = Duration::from_secs(2 * 60);
pub(crate) const GC_LEADER_UUID_KEY: &str = "tikv_gc_leader_uuid";
pub(crate) const GC_LEADER_DESC_KEY: &str = "tikv_gc_leader_desc";
pub(crate) const GC_LEADER_LEASE_KEY: &str = "tikv_gc_leader_lease";

pub(crate) const GC_LAST_RUN_TIME_KEY: &str = "tikv_gc_last_run_time";
pub(crate) const GC_RUN_INTERVAL_KEY: &str = "tikv_gc_run_interval";
pub(crate) const GC_DEFAULT_RUN_INTERVAL: i64 = 10 * 60 * NANOS_PER_SECOND;
pub(crate) const GC_WAIT_TIME: Duration = Duration::from_secs(60);
const GC_REDO_DELETE_RANGE_DELAY: Duration = Duration::from_secs(24 * 60 * 60);

pub(crate) const GC_LIFE_TIME_KEY: &str = "tikv_gc_life_time";
pub(crate) const GC_DEFAULT_LIFE_TIME: i64 = 10 * 60 * NANOS_PER_SECOND;
pub(crate) const GC_MIN_LIFE_TIME: i64 = 10 * 60 * NANOS_PER_SECOND;
pub(crate) const GC_SAFE_POINT_KEY: &str = "tikv_gc_safe_point";
pub(crate) const GC_CONCURRENCY_KEY: &str = "tikv_gc_concurrency";
pub(crate) const GC_DEFAULT_CONCURRENCY: i64 = 2;
pub(crate) const GC_MIN_CONCURRENCY: i64 = 1;
pub(crate) const GC_MAX_CONCURRENCY: i64 = 128;

pub(crate) const GC_ENABLE_KEY: &str = "tikv_gc_enable";
const GC_DEFAULT_ENABLE_VALUE: bool = true;

pub(crate) const GC_MODE_KEY: &str = "tikv_gc_mode";
#[cfg_attr(not(test), allow(dead_code))] // Go's tests only.
pub(crate) const GC_MODE_CENTRAL: &str = "central";
#[cfg_attr(not(test), allow(dead_code))] // Go's tests only.
pub(crate) const GC_MODE_DISTRIBUTED: &str = "distributed";
#[cfg_attr(not(test), allow(dead_code))] // Go's tests only.
const GC_MODE_DEFAULT: &str = GC_MODE_DISTRIBUTED;

const GC_SCAN_LOCK_MODE_KEY: &str = "tikv_gc_scan_lock_mode";

pub(crate) const GC_AUTO_CONCURRENCY_KEY: &str = "tikv_gc_auto_concurrency";
const GC_DEFAULT_AUTO_CONCURRENCY: bool = true;

#[cfg_attr(not(test), allow(dead_code))] // Go's tests only.
const GC_WORKER_SERVICE_SAFE_POINT_ID: &str = "gc_worker";

/// Go `tidbGCLastRunTime`.
pub const TIDB_GC_LAST_RUN_TIME: &str = "tidb_gc_last_run_time";
/// Go `tidbGCLeaderDesc`.
pub const TIDB_GC_LEADER_DESC: &str = "tidb_gc_leader_desc";
/// Go `tidbGCLeaderLease`.
pub const TIDB_GC_LEADER_LEASE: &str = "tidb_gc_leader_lease";
/// Go `tidbGCLeaderUUID`.
pub const TIDB_GC_LEADER_UUID: &str = "tidb_gc_leader_uuid";
/// Go `tidbGCSafePoint`.
pub const TIDB_GC_SAFE_POINT: &str = "tidb_gc_safe_point";

const LOAD_ALL_KEYSPACES_FOR_UNIFIED_GC_BATCH_SIZE: u32 = 50;

/// The default of Go's `txnSafePointSyncWaitTime` (`tikv.GcStateCacheInterval`).
pub const TXN_SAFE_POINT_SYNC_WAIT_TIME: Duration = tikv_client::tikv::GC_STATE_CACHE_INTERVAL;

/// Go's package variable `txnSafePointSyncWaitTime`, in milliseconds: how
/// long a job waits for a new txn safe point to reach every TiDB. Tests set
/// it to 0, as Go's do.
static TXN_SAFE_POINT_SYNC_WAIT_TIME_MS: AtomicU64 =
    AtomicU64::new(TXN_SAFE_POINT_SYNC_WAIT_TIME.as_millis() as u64);

/// Go's `txnSafePointSyncWaitTime = d`.
pub fn set_txn_safe_point_sync_wait_time(wait: Duration) {
    TXN_SAFE_POINT_SYNC_WAIT_TIME_MS.store(
        u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
        Ordering::Release,
    );
}

/// Go's `txnSafePointSyncWaitTime`.
fn txn_safe_point_sync_wait_time() -> Duration {
    Duration::from_millis(TXN_SAFE_POINT_SYNC_WAIT_TIME_MS.load(Ordering::Acquire))
}

const UNSAFE_DESTROY_RANGE_TIMEOUT: Duration = Duration::from_secs(5 * 60);
#[cfg_attr(not(test), allow(dead_code))] // Go's tests only.
const GC_TIMEOUT: Duration = Duration::from_secs(5 * 60);

/// Go `ConcurrencyDivisor`: reduces the input concurrency to avoid
/// overwhelming the system.
pub const CONCURRENCY_DIVISOR: usize = 4;
/// Go `RequestsPerThread`: the number of requests handled by a single thread.
pub const REQUESTS_PER_THREAD: usize = 100_000;

const NANOS_PER_SECOND: i64 = 1_000_000_000;

/// Go `gcVariableComments`.
pub(crate) fn gc_variable_comments(key: &str) -> &'static str {
    match key {
        GC_LEADER_UUID_KEY => "Current GC worker leader UUID. (DO NOT EDIT)",
        GC_LEADER_DESC_KEY => "Host name and pid of current GC leader. (DO NOT EDIT)",
        GC_LEADER_LEASE_KEY => "Current GC worker leader lease. (DO NOT EDIT)",
        GC_LAST_RUN_TIME_KEY => "The time when last GC starts. (DO NOT EDIT)",
        GC_RUN_INTERVAL_KEY => "GC run interval, at least 10m, in Go format.",
        GC_LIFE_TIME_KEY => {
            "All versions within life time will not be collected by GC, at least 10m, in Go format."
        }
        GC_SAFE_POINT_KEY => "All versions after safe point can be accessed. (DO NOT EDIT)",
        GC_CONCURRENCY_KEY => "How many goroutines used to do GC parallel, [1, 128], default 2",
        GC_ENABLE_KEY => "Current GC enable status",
        GC_MODE_KEY => {
            "Mode of GC, \"central\" or \"distributed\". (Obsolete and no longer effective, the actual GC procedure is always \"distributed\")"
        }
        GC_AUTO_CONCURRENCY_KEY => {
            "Let TiDB pick the concurrency automatically. If set false, tikv_gc_concurrency will be used"
        }
        GC_SCAN_LOCK_MODE_KEY => "Mode of scanning locks, \"physical\" or \"legacy\".(Deprecated)",
        // Go indexes a map; a missing key is the empty string.
        _ => "",
    }
}

/// Go `gcConcurrency`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GcConcurrency {
    /// Go `v`.
    pub v: usize,
    /// Go `isAuto`.
    pub is_auto: bool,
}

/// Go `oracle.GetTimeFromTS`.
pub(crate) fn get_time_from_ts(ts: u64) -> DateTime<FixedOffset> {
    DateTime::from_timestamp_millis(tikv_client::oracle::extract_physical(ts))
        .expect("a TSO's physical part is a valid instant")
        .with_timezone(&Local)
        .fixed_offset()
}

/// Go `oracle.GoTimeToTS`.
pub(crate) fn go_time_to_ts(time: DateTime<FixedOffset>) -> u64 {
    tikv_client::oracle::go_time_to_ts(std::time::SystemTime::from(time))
}

/// Go `time.Now().String()`: the wall clock and the monotonic reading.
fn go_time_now_string() -> String {
    go_time_string(Local::now()) + &tidb_monotime::monotonic_suffix()
}

/// Go `time.Time.String()` of a local wall-clock time.
pub(crate) use tidb_go_time_layout::go_time_string;

fn now() -> DateTime<FixedOffset> {
    Local::now().fixed_offset()
}

fn add_nanos(time: DateTime<FixedOffset>, nanos: i64) -> DateTime<FixedOffset> {
    time + chrono::Duration::nanoseconds(nanos)
}

fn category() -> Field {
    Field::new("category", Value::Str("gc worker".to_owned()))
}

fn logger() -> tidb_logutil::Logger {
    tidb_logutil::bg_logger()
}

fn gc_worker_counter(label: &str) {
    tidb_metrics::gc_worker::GC_WORKER_ACTIONS_TOTAL
        .with_label_values(&[label])
        .inc();
}

fn gc_job_failure_counter(label: &str) {
    tidb_metrics::gc_worker::GC_FAILURE
        .with_label_values(&[label])
        .inc();
}

fn gc_config_gauge(label: &str, value: f64) {
    tidb_metrics::gc_worker::GC_CONFIG
        .with_label_values(&[label])
        .set(value);
}

fn gc_histogram(stage: &str, seconds: f64) {
    tidb_metrics::gc_worker::GC_SECONDS
        .with_label_values(&[stage])
        .observe(seconds);
}

/// Go `GCUnsafeDestroyRangeFailuresCounterVec`, which is client-go's
/// `TiKVUnsafeDestroyRangeFailuresCounterVec`.
fn unsafe_destroy_range_failures_counter(label: &str) {
    if let Some(counter) = tikv_client::metrics::global_metrics()
        .counter_vec("TiKVUnsafeDestroyRangeFailuresCounterVec")
    {
        counter.with_label_values(&[label]).inc();
    }
}

/// Go `metrics.StageTotal`.
const STAGE_TOTAL: &str = "total";

/// An error of the GC worker, carrying the message Go's `errors.Trace` would
/// have carried.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcError(pub String);

impl GcError {
    /// An error with `message`.
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for GcError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for GcError {}

/// The worker's result type.
pub type GcResult<T> = Result<T, GcError>;

fn gc_error(error: impl fmt::Display) -> GcError {
    GcError::new(error.to_string())
}

/// The part of Go's `GCWorker` a running GC job reads: identity and store,
/// never the tick state. Go's job goroutine shares the worker pointer but
/// touches only these fields.
pub(crate) struct GcJobContext<S: StoreClient + 'static> {
    pub(crate) uuid: String,
    pub(crate) desc: String,
    pub(crate) keyspace_id: u32,
    /// Go `GCWorker.disableGC`: snapshot of the disable-gc startup setting.
    pub(crate) disable_gc: bool,
    /// Go `store kv.Storage`, which the worker opens sessions on: its domain,
    /// weak because the process keeps every worker as a status-variable
    /// provider. `None` is Go's nil `store` of a job run without a worker.
    pub(crate) dom: Option<Weak<Domain>>,
    pub(crate) rules: Option<crate::keyspace_rules::NodeGcRules>,
    /// Go `tikvStore`, `pdClient` and `pdGCControllerClient`.
    pub(crate) tikv_store: TikvStore<S>,
    /// Go `regionLockResolver`.
    pub(crate) region_lock_resolver: Arc<dyn RegionLockResolver>,
}

/// Go `GCWorker`: periodically triggers the GC process on TiKV.
pub struct GcWorker<S: StoreClient + 'static> {
    pub(crate) job: Arc<GcJobContext<S>>,
    pub(crate) gc_is_running: bool,
    pub(crate) last_finish: Instant,
    /// Starter unified GC skips `gcWaitTime` only before the first completed
    /// GC job in production. After one GC job finishes, it falls back to the
    /// normal debounce behavior shared by other deployment modes.
    pub(crate) has_finished_first_gc_job: bool,
    pub(crate) done_tx: Sender<GcResult<()>>,
    pub(crate) done_rx: Receiver<GcResult<()>>,
    /// Go `intest.InTest`, a variable Go's tests flip.
    pub(crate) in_test: bool,
}

/// Go `tikv.NewRegionLockResolver(identifier, store)`.
pub(crate) fn new_region_lock_resolver<S: StoreClient + 'static>(
    identifier: String,
    store: &TikvStore<S>,
) -> Arc<dyn RegionLockResolver> {
    Arc::new(BaseRegionLockResolver::new(
        identifier,
        (**store.store()).clone(),
    ))
}

/// Go's `GCWorker.uuid` and `desc` of a worker made now.
fn worker_identity<S: StoreClient + 'static>(store: &TikvStore<S>) -> GcResult<(String, String)> {
    let version = store.current_timestamp().map_err(GcError::new)?;
    let host_name = tidb_goruntime::go_os::hostname().unwrap_or_else(|_| "unknown".to_owned());
    let desc = format!(
        "host:{host_name}, pid:{}, start at {}",
        std::process::id(),
        go_time_now_string()
    );
    Ok((format!("{version:x}"), desc))
}

impl<S: StoreClient + 'static> GcWorker<S> {
    /// Go `NewGCWorker(store, pdClient)`: `dom` is the domain of `store`.
    pub fn new(dom: &Arc<Domain>, store: &TikvStore<S>) -> GcResult<Self> {
        Self::open(dom, store, None)
    }

    /// The server's GC worker. Publish PD changes through this store's journal.
    pub fn new_with_journal(
        dom: &Arc<Domain>,
        store: &TikvStore<S>,
        journal: Arc<dyn tidb_ddl_pdjournal::journal::MetaStore>,
    ) -> GcResult<Self> {
        let rules = crate::keyspace_rules::NodeGcRules {
            journal,
            codec: tidb_domain_infosync::info_syncer::store_codec(tidb_keyspace::KeyspaceCodec::keyspace_id(store)),
            info_syncer: dom.info_syncer().cloned(),
        };
        Self::open(dom, store, Some(rules))
    }

    fn open(
        dom: &Arc<Domain>,
        store: &TikvStore<S>,
        rules: Option<crate::keyspace_rules::NodeGcRules>,
    ) -> GcResult<Self> {
        let (uuid, desc) = worker_identity(store)?;
        let resolver = new_region_lock_resolver(format!("gc-worker-{uuid}"), store);
        let keyspace_id = store
            .store()
            .keyspace_meta()
            .map_or(NULL_KEYSPACE_ID, KeyspaceMeta::get_id);
        let worker = Self::with_job(GcJobContext {
            uuid,
            desc,
            keyspace_id,
            disable_gc: tidb_config::config_tree::config::get_global_config().disable_gc,
            rules,
            dom: Some(Arc::downgrade(dom)),
            tikv_store: store.clone(),
            region_lock_resolver: resolver,
        });
        let statistics = Arc::new(GcStatistics(Arc::clone(&worker.job)));
        if let Some(meta) = store.store().keyspace_meta().filter(|meta| !meta.name.is_empty()) {
            tidb_variable::statusvar::register_keyspace_statistics(&meta.name, statistics);
        } else {
            tidb_variable::statusvar::register_statistics(statistics);
        }
        Ok(worker)
    }

    pub(crate) fn with_job(job: GcJobContext<S>) -> Self {
        let (done_tx, done_rx) = mpsc::unbounded();
        Self {
            job: Arc::new(job),
            gc_is_running: false,
            last_finish: Instant::now(),
            has_finished_first_gc_job: false,
            done_tx,
            done_rx,
            in_test: tidb_intest::in_test(),
        }
    }

    /// Go `GCWorker.uuid`.
    pub fn uuid(&self) -> &str {
        &self.job.uuid
    }

    /// Go `Start`: ticks once to initialize the configs, then once a minute
    /// on a goroutine of its own until the handle is closed or dropped.
    pub fn start(mut self) -> GcWorkerHandle {
        let (ctx, cancel) = Context::with_cancel(&Context::background());
        let ctx = tidb_kv::with_internal_source_type(&ctx, tidb_kv::INTERNAL_TXN_GC);
        let (ready_tx, ready_rx) = mpsc::unbounded();
        let thread = tidb_goruntime::go::Builder::new()
            .name("gc-worker".to_owned())
            .spawn(move || self.run(&ctx, ready_tx))
            .expect("spawn the GC worker thread");
        // Go waits for the first tick, which some callers depend on.
        let _ = ready_rx.recv();
        GcWorkerHandle {
            cancel,
            thread: Mutex::new(Some(thread)),
        }
    }

    /// Go `start`.
    fn run(&mut self, ctx: &Context, ready: Sender<()>) {
        logger().info(
            "start",
            &[
                category(),
                tidb_log::Field::string("uuid", self.job.uuid.clone()),
            ],
        );
        self.tick(ctx);
        let _ = ready.send(());
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let ticker = mpsc::tick(GC_WORKER_TICK_INTERVAL);
            let quit = ctx.done();
            let done = self.done_rx.clone();
            loop {
                tidb_goruntime::select! {
                    recv(ticker) -> _ => self.tick(ctx),
                    recv(done) -> result => {
                        self.gc_is_running = false;
                        self.last_finish = Instant::now();
                        self.has_finished_first_gc_job = true;
                        if let Ok(Err(error)) = result {
                            logger().error("runGCJob", &[category(), tidb_logutil::zap_error(&error)]);
                        }
                    }
                    recv(quit) -> _ => {
                        logger().info(
                            "quit",
                            &[category(), tidb_log::Field::string("uuid", self.job.uuid.clone())],
                        );
                        return;
                    }
                }
            }
        }));
        if let Err(panic) = outcome {
            logger().error(
                "gcWorker",
                &[
                    tidb_logutil::panic_field("r", &*panic),
                    tidb_logutil::zap_stack(),
                ],
            );
            tidb_metrics::panic::PANIC_TOTAL
                .with_label_values(&["gcworker"])
                .inc();
        }
    }

    /// Go `GetScope`.
    pub fn get_scope(&self, _status: &str) -> u8 {
        tidb_variable::statusvar::DEFAULT_STATUS_VAR_SCOPE_FLAG
    }

    /// Go `Stats`: the GC rows of `mysql.tidb` as status variables.
    pub fn stats(&self) -> HashMap<String, String> {
        self.job.stats()
    }

    /// Go `tick`.
    pub(crate) fn tick(&mut self, ctx: &Context) {
        match self.job.check_leader(ctx) {
            Err(error) => {
                logger().warn(
                    "check leader",
                    &[category(), tidb_logutil::zap_error(&error)],
                );
                gc_job_failure_counter("check_leader");
            }
            Ok(true) => {
                if let Err(error) = self.leader_tick(ctx) {
                    logger().warn(
                        "leader tick",
                        &[category(), tidb_logutil::zap_error(&error)],
                    );
                }
            }
            Ok(false) => {
                // Config metrics should always be updated by the leader; set
                // them to 0 when this instance is not the leader.
                gc_config_gauge(GC_RUN_INTERVAL_KEY, 0.0);
                gc_config_gauge(GC_LIFE_TIME_KEY, 0.0);
            }
        }
    }

    /// Go `needsToWait`.
    pub(crate) fn needs_to_wait(&self) -> bool {
        // In production Starter mode, unified GC fast-starts on the first
        // tick instead of paying an extra gcWaitTime after bootstrap. The
        // first completion flips hasFinishedFirstGCJob, so later ticks still
        // honor the normal cooldown. Tests keep the historical behavior
        // unless one opts into the production-only path.
        if tidb_config_deploymode::is_starter() && !self.in_test {
            return self.last_finish.elapsed() < GC_WAIT_TIME && self.has_finished_first_gc_job;
        }
        self.last_finish.elapsed() < GC_WAIT_TIME
    }

    /// Go `leaderTick`: checks whether a GC job should start on this tick.
    pub(crate) fn leader_tick(&mut self, ctx: &Context) -> GcResult<()> {
        if self.gc_is_running {
            logger().info(
                "there's already a gc job running, skipped",
                &[
                    category(),
                    tidb_log::Field::string("leaderTick on", self.job.uuid.clone()),
                ],
            );
            return Ok(());
        }

        let concurrency = match self.job.get_gc_concurrency(ctx) {
            Ok(concurrency) => concurrency,
            Err(error) => {
                logger().info(
                    "failed to get gc concurrency.",
                    &[
                        category(),
                        tidb_log::Field::string("uuid", self.job.uuid.clone()),
                        tidb_logutil::zap_error(&error),
                    ],
                );
                return Err(error);
            }
        };

        // Keyspaces using unified GC only poll the GC safe point of the null
        // keyspace; the null keyspace and keyspace-level GC keyspaces run the
        // whole procedure themselves.
        let keyspace_meta = self.job.keyspace_meta();
        if keyspace_meta.is_some() && !is_keyspace_using_keyspace_level_gc(keyspace_meta) {
            return self.run_keyspace_gc_job_in_unified_gc_mode(ctx, concurrency);
        }

        let (ok, safe_point) = match self.job.prepare(ctx) {
            Ok(prepared) => prepared,
            Err(error) => {
                gc_job_failure_counter("prepare");
                return Err(error);
            }
        };
        if !ok {
            return Ok(());
        }
        // When the worker has just started, or an old GC job has just
        // finished, wait a while before starting a new job.
        if self.needs_to_wait() {
            logger().info(
                "another gc job has just finished, skipped.",
                &[
                    category(),
                    tidb_log::Field::string("leaderTick on ", self.job.uuid.clone()),
                ],
            );
            return Ok(());
        }

        self.gc_is_running = true;
        logger().info(
            "starts the whole job",
            &[
                category(),
                tidb_log::Field::string("uuid", self.job.uuid.clone()),
                Field::new("safePoint", Value::U64(safe_point)),
                Field::new("concurrency", Value::U64(concurrency.v as u64)),
            ],
        );
        let job = Arc::clone(&self.job);
        let done = self.done_tx.clone();
        let ctx = ctx.clone();
        tidb_goruntime::go::Builder::new()
            .name("gc-job".to_owned())
            .spawn(move || {
                let _ = done.send(job.run_gc_job(&ctx, safe_point, concurrency));
            })
            .map_err(|error| GcError::new(error.to_string()))?;
        Ok(())
    }

    /// Go `runKeyspaceGCJobInUnifiedGCMode`.
    fn run_keyspace_gc_job_in_unified_gc_mode(
        &mut self,
        ctx: &Context,
        concurrency: GcConcurrency,
    ) -> GcResult<()> {
        // When the worker has just started, or an old GC job has just
        // finished, wait a while before starting a new job.
        if self.needs_to_wait() {
            logger().info(
                "another keyspace gc job has just finished, skipped.",
                &[
                    category(),
                    tidb_log::Field::string("leaderTick on ", self.job.uuid.clone()),
                ],
            );
            return Ok(());
        }

        let now = self.job.get_oracle_time()?;
        if !self.job.check_gc_interval(now)? {
            return Ok(());
        }

        let job = Arc::clone(&self.job);
        let done = self.done_tx.clone();
        let ctx = ctx.clone();
        tidb_goruntime::go::Builder::new()
            .name("gc-keyspace-delete-range".to_owned())
            .spawn(move || {
                let _ = done.send(job.run_keyspace_delete_range(&ctx, concurrency));
            })
            .map_err(|error| GcError::new(error.to_string()))?;

        self.job.save_time(GC_LAST_RUN_TIME_KEY, now)
    }
}

/// A started GC worker; dropping it stops the worker (Go `Close`) and joins
/// its goroutine. A GC job already running ends with the worker's context.
pub struct GcWorkerHandle {
    cancel: CancelFunc,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl GcWorkerHandle {
    /// Go `Close`: stops the background ticking.
    pub fn close(&self) {
        self.cancel.cancel();
    }
}

impl Drop for GcWorkerHandle {
    fn drop(&mut self) {
        self.close();
        let thread = self
            .thread
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(thread) = thread {
            let _ = thread.join();
        }
    }
}

/// The worker as a status-variable provider (Go registers the `GCWorker`
/// itself): the GC rows of `mysql.tidb`.
struct GcStatistics<S: StoreClient + 'static>(Arc<GcJobContext<S>>);

impl<S: StoreClient + 'static> tidb_variable::statusvar::Statistics for GcStatistics<S> {
    fn get_scope(&self, _status: &str) -> u8 {
        tidb_variable::statusvar::DEFAULT_STATUS_VAR_SCOPE_FLAG
    }

    fn stats(
        &self,
        _vars: Option<&tidb_variable::SessionVars>,
    ) -> Result<std::collections::BTreeMap<String, String>, String> {
        Ok(self.0.stats().into_iter().collect())
    }
}

/// Internal connection ids of the GC worker's sessions, apart from the
/// workload repository's (`1 << 62`).
static NEXT_GC_CONNECTION_ID: AtomicU64 = AtomicU64::new((1 << 62) | (1 << 60));

/// Go `createSession(store)`: an internal session of `dom` without privilege
/// checks. It retries until one opens, as Go does, unless the domain is gone.
pub(crate) fn create_session(dom: &Weak<Domain>) -> GcResult<SystemSqlExecutor> {
    loop {
        let dom = dom
            .upgrade()
            .ok_or_else(|| GcError::new("the domain is closed"))?;
        let id = NEXT_GC_CONNECTION_ID.fetch_add(1, Ordering::Relaxed);
        match dom.open_session(SessionContext::internal(id)) {
            Ok(mut session) => {
                let vars = session.vars_mut();
                vars.mark_common_global_loaded();
                vars.disk_full_opt = kvrpcpb::DiskFullOpt::AllowedOnAlmostFull;
                return Ok(SystemSqlExecutor::new(session));
            }
            Err(error) => logger().warn(
                "create session",
                &[category(), tidb_logutil::zap_error(&error)],
            ),
        }
    }
}

/// Go `kv.WithInternalSourceType(context.Background(), kv.InternalTxnGC)`.
fn gc_context() -> Context {
    tidb_kv::with_internal_source_type(&Context::background(), tidb_kv::INTERNAL_TXN_GC)
}

/// Go `se.ExecuteInternal(ctx, "BEGIN")`.
fn begin(ctx: &Context, se: &SystemSqlExecutor) -> GcResult<()> {
    se.execute_internal(ctx, "BEGIN", &[])
        .map(drop)
        .map_err(gc_error)
}

/// Go `se.CommitTxn(ctx)`.
fn commit_txn(se: &SystemSqlExecutor) -> GcResult<()> {
    se.with_session(|session| session.node_conn().commit_txn())
        .map_err(gc_error)
}

/// Go `se.RollbackTxn(ctx)`.
fn rollback_txn(se: &SystemSqlExecutor) {
    let _ = se.with_session(|session| session.node_conn().rollback_txn());
}

/// Go `row.GetString(0)`.
fn get_string(value: &tidb_datatype::Datum) -> GcResult<String> {
    match value {
        tidb_datatype::Datum::Bytes(bytes) | tidb_datatype::Datum::Raw(bytes) => {
            String::from_utf8(bytes.clone()).map_err(gc_error)
        }
        tidb_datatype::Datum::String(value) => value.as_utf8().map(str::to_owned).map_err(gc_error),
        other => Err(GcError::new(format!("unexpected string value {other:?}"))),
    }
}

/// `resolveLocks`' range-task handler: client-go `tikv.ResolveLocksForRange`
/// through the worker's lock resolver.
#[derive(Clone)]
struct ResolveLocksHandler {
    resolver: Arc<dyn RegionLockResolver>,
    max_version: u64,
    scan_limit: u32,
    keyspace: Keyspace,
}

#[async_trait::async_trait]
impl RangeTaskHandler for ResolveLocksHandler {
    async fn handle(
        &self,
        cancellation: Cancellation,
        range: (Vec<u8>, Vec<u8>),
    ) -> (TaskStat, tikv_client::Result<()>) {
        // Go's range runner sees logical PD boundaries. This native runner
        // retains physical boundaries, so decode once before the resolver.
        let (start, end) = match self.keyspace.decode_range(&range.0, &range.1) {
            Ok(range) => range,
            Err(error) => return (TaskStat::default(), Err(error)),
        };
        resolve_locks_for_range(
            cancellation,
            self.resolver.as_ref(),
            self.max_version,
            start,
            end,
            &new_gc_resolve_lock_max_backoffer,
            self.scan_limit,
        )
        .await
    }
}

impl<S: StoreClient + 'static> GcJobContext<S> {
    /// Go `createSession(w.store)`.
    fn create_session(&self) -> GcResult<SystemSqlExecutor> {
        create_session(
            self.dom
                .as_ref()
                .ok_or_else(|| GcError::new("the GC job has no store"))?,
        )
    }

    /// Go `w.store.GetCodec().GetKeyspaceMeta()`.
    pub(crate) fn keyspace_meta(&self) -> Option<&KeyspaceMeta> {
        self.tikv_store.store().keyspace_meta()
    }

    /// A client call that ends with `ctx`.
    fn call<T: Send>(
        &self,
        ctx: &Context,
        call: impl std::future::Future<Output = tikv_client::Result<T>> + Send,
    ) -> GcResult<T> {
        self.tikv_store
            .block_on(ctx.under(call))
            .map_err(gc_error)?
            .map_err(gc_error)
    }

    /// Go `Stats`.
    pub(crate) fn stats(&self) -> HashMap<String, String> {
        let mut stats = HashMap::new();
        for (key, name) in [
            (GC_LEADER_UUID_KEY, TIDB_GC_LEADER_UUID),
            (GC_LEADER_DESC_KEY, TIDB_GC_LEADER_DESC),
            (GC_LEADER_LEASE_KEY, TIDB_GC_LEADER_LEASE),
            (GC_LAST_RUN_TIME_KEY, TIDB_GC_LAST_RUN_TIME),
            (GC_SAFE_POINT_KEY, TIDB_GC_SAFE_POINT),
        ] {
            if let Ok(value) = self.load_value_from_sys_table(key) {
                stats.insert(name.to_owned(), value);
            }
        }
        stats
    }

    /// Go `getGCSafePoint`: `UpdateGCSafePoint(0)` never lowers the GC safe
    /// point and returns the current one.
    fn get_gc_safe_point(&self, ctx: &Context) -> GcResult<u64> {
        self.tikv_store
            .update_gc_safe_point(ctx, 0)
            .map_err(gc_error)
    }

    /// Go `logIsGCSafePointTooEarly`.
    fn log_is_gc_safe_point_too_early(&self, safe_point: u64) -> GcResult<()> {
        let now = self.get_oracle_time()?;
        let check_ts = go_time_to_ts(add_nanos(now, -GC_DEFAULT_LIFE_TIME * 2));
        if check_ts > safe_point {
            logger().info(
                "gc safepoint is too early. Maybe there is a bit BR/Lightning/CDC task, or a long transaction is running or need a tidb without setting keyspace-name to calculate and update gc safe point.",
                &[category()],
            );
        }
        Ok(())
    }

    /// Go `runKeyspaceDeleteRange`.
    pub(crate) fn run_keyspace_delete_range(
        &self,
        ctx: &Context,
        concurrency: GcConcurrency,
    ) -> GcResult<()> {
        // The GC safe point is updated only after the global GC resolved
        // locks globally, so the ranges below are safe to delete.
        let safe_point = match self.get_gc_safe_point(ctx) {
            Ok(safe_point) => safe_point,
            Err(error) => {
                logger().info(
                    "get gc safe point error",
                    &[category(), tidb_logutil::zap_error(&error)],
                );
                return Ok(());
            }
        };
        if safe_point == 0 {
            logger().info(
                "skip keyspace delete range, because gc safe point is 0",
                &[category()],
            );
            return Ok(());
        }
        if let Err(error) = self.log_is_gc_safe_point_too_early(safe_point) {
            logger().info(
                "log is gc safe point is too early error",
                &[category(), tidb_logutil::zap_error(&error)],
            );
            return Ok(());
        }

        let keyspace_id = self
            .keyspace_meta()
            .map_or(NULL_KEYSPACE_ID, KeyspaceMeta::get_id);
        logger().info(
            "start keyspace delete range",
            &[
                category(),
                tidb_log::Field::string("uuid", self.uuid.clone()),
                Field::new("concurrency", Value::U64(concurrency.v as u64)),
                Field::new("keyspaceID", Value::U64(u64::from(keyspace_id))),
                Field::new("GCSafepoint", Value::U64(safe_point)),
            ],
        );

        if let Err(error) = self.delete_ranges(ctx, safe_point, concurrency) {
            logger().error(
                "delete range returns an error",
                &[
                    category(),
                    tidb_log::Field::string("uuid", self.uuid.clone()),
                    tidb_logutil::zap_error(&error),
                ],
            );
            gc_job_failure_counter("delete_range");
            return Err(error);
        }
        if let Err(error) = self.redo_delete_ranges(ctx, safe_point, concurrency) {
            logger().error(
                "redo-delete range returns an error",
                &[
                    category(),
                    tidb_log::Field::string("uuid", self.uuid.clone()),
                    tidb_logutil::zap_error(&error),
                ],
            );
            gc_job_failure_counter("redo_delete_range");
            return Err(error);
        }
        Ok(())
    }

    /// Go `prepare`: whether a GC job should start, and its safe point.
    ///
    /// Go opens a transaction on a session here so a concurrent `gcEnable`
    /// change cannot interleave with the safe-point update; the loads and
    /// saves below run on sessions of their own, as Go's do.
    pub(crate) fn prepare(&self, ctx: &Context) -> GcResult<(bool, u64)> {
        let se = self.create_session()?;
        begin(ctx, &se)?;
        let checked = self.check_prepare(ctx);
        match &checked {
            Ok((true, _)) => commit_txn(&se)?,
            _ => rollback_txn(&se),
        }
        checked
    }

    /// Go `checkPrepare`.
    fn check_prepare(&self, ctx: &Context) -> GcResult<(bool, u64)> {
        if !self.check_gc_enable()? {
            let reason = if self.disable_gc {
                "disable-gc"
            } else {
                tidb_vardef::tidb_vars::TIDB_GC_ENABLE
            };
            logger().warn(
                "gc status is disabled.",
                &[category(), tidb_log::Field::string("reason", reason)],
            );
            return Ok((false, 0));
        }
        let now = self.get_oracle_time()?;
        if !self.check_gc_interval(now)? {
            return Ok((false, 0));
        }
        let Some((new_safe_point, new_safe_point_value)) =
            self.calc_new_txn_safe_point(ctx, now)?
        else {
            return Ok((false, 0));
        };
        self.save_time(GC_LAST_RUN_TIME_KEY, now)?;
        self.save_time(GC_SAFE_POINT_KEY, new_safe_point)?;
        Ok((true, new_safe_point_value))
    }

    /// Go `getOracleTime`.
    pub(crate) fn get_oracle_time(&self) -> GcResult<DateTime<FixedOffset>> {
        self.tikv_store
            .current_timestamp()
            .map(get_time_from_ts)
            .map_err(GcError::new)
    }

    /// Go `checkGCEnable`.
    pub(crate) fn check_gc_enable(&self) -> GcResult<bool> {
        if self.disable_gc {
            return Ok(false);
        }
        self.load_boolean_with_default(GC_ENABLE_KEY, GC_DEFAULT_ENABLE_VALUE)
    }

    /// Go `checkUseAutoConcurrency`.
    pub(crate) fn check_use_auto_concurrency(&self) -> GcResult<bool> {
        self.load_boolean_with_default(GC_AUTO_CONCURRENCY_KEY, GC_DEFAULT_AUTO_CONCURRENCY)
    }

    /// Go `loadBooleanWithDefault`.
    fn load_boolean_with_default(&self, key: &str, default_value: bool) -> GcResult<bool> {
        let value = self.load_value_from_sys_table(key)?;
        if value.is_empty() {
            // Save the default value for the key.
            let default_string = if default_value {
                BOOLEAN_TRUE
            } else {
                BOOLEAN_FALSE
            };
            self.save_value_to_sys_table(key, default_string)?;
            return Ok(default_value);
        }
        Ok(value.eq_ignore_ascii_case(BOOLEAN_TRUE))
    }

    /// Go `getGCConcurrency`.
    pub(crate) fn get_gc_concurrency(&self, ctx: &Context) -> GcResult<GcConcurrency> {
        let use_auto_concurrency = match self.check_use_auto_concurrency() {
            Ok(value) => value,
            Err(error) => {
                logger().error(
                    "failed to load config gc_auto_concurrency. use default value.",
                    &[
                        category(),
                        tidb_log::Field::string("uuid", self.uuid.clone()),
                        tidb_logutil::zap_error(&error),
                    ],
                );
                GC_DEFAULT_AUTO_CONCURRENCY
            }
        };
        if !use_auto_concurrency {
            let (value, result) = self.load_gc_concurrency_with_default();
            return result.map(|()| GcConcurrency {
                v: value as usize,
                is_auto: use_auto_concurrency,
            });
        }

        let concurrency = match self.get_stores_for_gc(ctx) {
            Ok(stores) => stores.len() as i64,
            Err(error) => {
                logger().error(
                    "failed to get up stores to calculate concurrency. use config.",
                    &[
                        category(),
                        tidb_log::Field::string("uuid", self.uuid.clone()),
                        tidb_logutil::zap_error(&error),
                    ],
                );
                let (value, result) = self.load_gc_concurrency_with_default();
                if let Err(error) = result {
                    logger().error(
                        "failed to load gc concurrency from config. use default value.",
                        &[
                            category(),
                            tidb_log::Field::string("uuid", self.uuid.clone()),
                            tidb_logutil::zap_error(&error),
                        ],
                    );
                    GC_DEFAULT_CONCURRENCY
                } else {
                    value
                }
            }
        };

        if concurrency == 0 {
            logger().error(
                "no store is up",
                &[
                    category(),
                    tidb_log::Field::string("uuid", self.uuid.clone()),
                ],
            );
            return Err(GcError::new("[gc worker] no store is up"));
        }
        Ok(GcConcurrency {
            v: concurrency as usize,
            is_auto: use_auto_concurrency,
        })
    }

    /// Go `checkGCInterval`.
    pub(crate) fn check_gc_interval(&self, now: DateTime<FixedOffset>) -> GcResult<bool> {
        let run_interval =
            self.load_duration_with_default(GC_RUN_INTERVAL_KEY, GC_DEFAULT_RUN_INTERVAL)?;
        gc_config_gauge(
            GC_RUN_INTERVAL_KEY,
            run_interval as f64 / NANOS_PER_SECOND as f64,
        );
        let last_run = self.load_time(GC_LAST_RUN_TIME_KEY)?;
        if let Some(last_run) = last_run {
            if add_nanos(last_run, run_interval) > now {
                logger().debug(
                    "skipping garbage collection because gc interval hasn't elapsed since last run",
                    &[
                        category(),
                        tidb_log::Field::string("leaderTick on", self.uuid.clone()),
                        Field::new("interval", Value::Duration(run_interval)),
                        tidb_log::Field::string("last run", last_run.to_rfc3339()),
                    ],
                );
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Go `validateGCLifeTime`: a life time below the minimum is raised to
    /// it, and the minimum is saved.
    fn validate_gc_life_time(&self, life_time: i64) -> GcResult<i64> {
        if life_time >= GC_MIN_LIFE_TIME {
            return Ok(life_time);
        }
        logger().info(
            "invalid gc life time",
            &[
                category(),
                Field::new("get gc life time", Value::Duration(life_time)),
                Field::new("min gc life time", Value::Duration(GC_MIN_LIFE_TIME)),
            ],
        );
        self.save_duration(GC_LIFE_TIME_KEY, GC_MIN_LIFE_TIME)?;
        Ok(GC_MIN_LIFE_TIME)
    }

    /// Go `calcNewTxnSafePoint`: `None` when the safe point does not move.
    fn calc_new_txn_safe_point(
        &self,
        ctx: &Context,
        now: DateTime<FixedOffset>,
    ) -> GcResult<Option<(DateTime<FixedOffset>, u64)>> {
        let life_time = self.load_duration_with_default(GC_LIFE_TIME_KEY, GC_DEFAULT_LIFE_TIME)?;
        let life_time = self.validate_gc_life_time(life_time)?;
        gc_config_gauge(GC_LIFE_TIME_KEY, life_time as f64 / NANOS_PER_SECOND as f64);

        // The target the txn safe point is advanced to.
        let target = go_time_to_ts(add_nanos(now, -life_time));

        let new_txn_safe_point = match self.advance_txn_safe_point(ctx, target) {
            Ok(value) => value,
            // Go matches the PD error text until PD client errors are typed.
            Err(error) if error.0.contains("PD:gc:ErrDecreasingTxnSafePoint") => {
                logger().info(
                    "set gc worker service safe point is causing decreasing, the GC will be skipped",
                    &[tidb_logutil::zap_error(&error)],
                );
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        if new_txn_safe_point == 0 {
            return Ok(None);
        }

        // The safe point is saved as a time, which drops the logical part of
        // the timestamp, so compare in that form or an unchanged safe point
        // would keep the worker working.
        Ok(Some((
            get_time_from_ts(new_txn_safe_point),
            new_txn_safe_point,
        )))
    }

    /// Go `advanceTxnSafePoint`: 0 when PD did not advance it.
    pub(crate) fn advance_txn_safe_point(&self, ctx: &Context, target: u64) -> GcResult<u64> {
        let result = self
            .tikv_store
            .advance_txn_safe_point(ctx, self.keyspace_id, target)
            .map_err(gc_error)?;
        let fields = |message: &str| {
            logger().info(
                message,
                &[
                    category(),
                    tidb_log::Field::string("uuid", self.uuid.clone()),
                    Field::new("target", Value::U64(target)),
                    Field::new("oldTxnSafePoint", Value::U64(result.old_txn_safe_point)),
                    Field::new("newTxnSafePoint", Value::U64(result.new_txn_safe_point)),
                    tidb_log::Field::string("blockerDesc", result.blocker_description.clone()),
                ],
            );
        };
        if result.new_txn_safe_point <= result.old_txn_safe_point {
            fields(
                "txn safe point not advanced, GC will be skipped. this may be caused by GC being blocked, or user enlarged GC life time.",
            );
            return Ok(0);
        } else if result.new_txn_safe_point != target {
            fields("txn safe point not advanced to the expected value");
        }
        Ok(result.new_txn_safe_point)
    }

    // Go keeps it for its tests; production never calls it.
    #[cfg_attr(not(test), allow(dead_code))]
    /// Go `setGCWorkerServiceSafePoint`: sets `safe_point` as TiDB's service
    /// safe point (TTL max, permanently valid) and returns the minimal service
    /// safe point among all services.
    pub(crate) fn set_gc_worker_service_safe_point(
        &self,
        ctx: &Context,
        safe_point: u64,
    ) -> GcResult<u64> {
        let min_safe_point = match self
            .tikv_store
            .update_service_gc_safe_point(
                ctx,
                GC_WORKER_SERVICE_SAFE_POINT_ID,
                i64::MAX,
                safe_point,
            )
            .map_err(gc_error)
        {
            Ok(value) => value,
            Err(error) => {
                logger().error(
                    "failed to update service safe point",
                    &[
                        category(),
                        tidb_log::Field::string("uuid", self.uuid.clone()),
                        tidb_logutil::zap_error(&error),
                    ],
                );
                gc_job_failure_counter("update_service_safe_point");
                return Err(error);
            }
        };
        if min_safe_point < safe_point {
            logger().info(
                "there's another service in the cluster requires an earlier safe point. gc will continue with the earlier one",
                &[
                    category(),
                    tidb_log::Field::string("uuid", self.uuid.clone()),
                    Field::new("ourSafePoint", Value::U64(safe_point)),
                    Field::new("minSafePoint", Value::U64(min_safe_point)),
                ],
            );
            return Ok(min_safe_point);
        }
        Ok(safe_point)
    }

    /// Go `runGCJob`. `safe_point` serves first as the new txn safe point
    /// (every transaction with `start_ts >= safe_point` stays valid) and
    /// then as the new GC safe point (every snapshot at or above it stays
    /// consistent).
    pub(crate) fn run_gc_job(
        &self,
        ctx: &Context,
        safe_point: u64,
        concurrency: GcConcurrency,
    ) -> GcResult<()> {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/gcworker/mockRunGCJobFail")
            .is_some()
        {
            return Err(GcError::new("mock failure of runGCJoB"));
        }
        let start = Instant::now();
        gc_worker_counter("run_job");

        // The txn safe point is synchronized to every component after
        // `txnSafePointSyncWaitTime`; nothing GC does may start before.
        tidb_goruntime::proc::sleep(txn_safe_point_sync_wait_time());

        // Resolve locks: settle every transaction that started before the
        // txn safe point, so none of them can proceed.
        let txn_safe_point = safe_point;
        if let Err(error) = self.resolve_locks(ctx, txn_safe_point, concurrency.v) {
            logger().warn(
                "resolve locks returns an error",
                &[
                    category(),
                    tidb_log::Field::string("uuid", self.uuid.clone()),
                    Field::new("txnSafePoint", Value::U64(txn_safe_point)),
                    tidb_logutil::zap_error(&error),
                ],
            );
            gc_job_failure_counter("resolve_lock");
            return Err(error);
        }

        // From here on the steps clear data, at the GC safe point.
        let gc_safe_point = safe_point;
        if let Err(error) = self.delete_ranges(ctx, gc_safe_point, concurrency) {
            logger().error(
                "delete range returns an error",
                &[
                    category(),
                    tidb_log::Field::string("uuid", self.uuid.clone()),
                    Field::new("gcSafePoint", Value::U64(gc_safe_point)),
                    tidb_logutil::zap_error(&error),
                ],
            );
            gc_job_failure_counter("delete_range");
            return Err(error);
        }
        if let Err(error) = self.redo_delete_ranges(ctx, gc_safe_point, concurrency) {
            logger().error(
                "redo-delete range returns an error",
                &[
                    category(),
                    tidb_log::Field::string("uuid", self.uuid.clone()),
                    Field::new("gcSafePoint", Value::U64(gc_safe_point)),
                    tidb_logutil::zap_error(&error),
                ],
            );
            gc_job_failure_counter("redo_delete_range");
            return Err(error);
        }

        // Tell TiKV and TiFlash that the snapshots before the GC safe point
        // may be dropped.
        if let Err(error) = self.broadcast_gc_safe_point(ctx, gc_safe_point) {
            logger().error(
                "failed to upload safe point to PD",
                &[
                    category(),
                    tidb_log::Field::string("uuid", self.uuid.clone()),
                    tidb_logutil::zap_error(&error),
                ],
            );
            gc_job_failure_counter("upload_safe_point");
            return Err(error);
        }

        self.notify_gcv_2_after_gc(gc_safe_point);
        gc_histogram(STAGE_TOTAL, start.elapsed().as_secs_f64());
        Ok(())
    }

    /// Go `notifyGCV2AfterGC`.
    pub(crate) fn notify_gcv_2_after_gc(&self, safe_point: u64) {
        let Some(manager) = tidb_extworkload::get_manager_from_store() else {
            return;
        };
        if !is_keyspace_using_keyspace_level_gc(Some(manager.meta())) {
            return;
        }
        let role = manager.role();
        let role = role.0.as_str();
        use tidb_config::external_workload::{ROLE_GCV2_WORKER, ROLE_MASTER, ROLE_TTL_TASK_WORKER};
        if role == ROLE_MASTER || role == ROLE_TTL_TASK_WORKER || role == ROLE_GCV2_WORKER {
            if let Err(error) = manager.recycle_gcv2(safe_point) {
                logger().warn(
                    "failed to recycle GCV2 task",
                    &[
                        category(),
                        Field::new("safePoint", Value::U64(safe_point)),
                        tidb_logutil::zap_error(&error),
                    ],
                );
            }
        }
        if role == ROLE_MASTER || role == ROLE_TTL_TASK_WORKER {
            match self.load_duration_with_default(GC_LIFE_TIME_KEY, GC_DEFAULT_LIFE_TIME) {
                Err(error) => logger().warn(
                    "failed to load GC life time for external workload",
                    &[category(), tidb_logutil::zap_error(&error)],
                ),
                Ok(life_time) => {
                    let life_time = Duration::from_nanos(life_time.max(0) as u64);
                    if let Err(error) = manager.register_gcv2(safe_point, life_time) {
                        logger().warn(
                            "failed to register GCV2 task",
                            &[
                                category(),
                                Field::new("safePoint", Value::U64(safe_point)),
                                tidb_logutil::zap_error(&error),
                            ],
                        );
                    }
                }
            }
        }
    }

    /// Go `deleteRanges`: every delete range with `ts < safe_point`, on
    /// `calcDeleteRangeConcurrency` workers.
    pub(crate) fn delete_ranges(
        &self,
        ctx: &Context,
        safe_point: u64,
        concurrency: GcConcurrency,
    ) -> GcResult<()> {
        gc_worker_counter("delete_range");

        let se = self.create_session()?;
        let ranges = load_delete_ranges(ctx, &se, safe_point).map_err(gc_error)?;
        let v2 = tidb_ddl_util::is_raft_kv2(ctx, &se).map_err(gc_error)?;
        // Table ids whose placement rules are already GC-ed, so one table's
        // rules are not removed once per range.
        let gc_placement_rule_cache = Mutex::new(HashSet::new());
        // Go master 6cc48a0c639: per-job affinity GC state, so the ranges of a
        // multi-range job (DROP DATABASE) query and delete its groups once
        // without blocking workers for other jobs during KV/PD calls.
        let gc_affinity_job_cache: GcAffinityJobCache = Mutex::new(HashMap::new());
        logger().info(
            "start delete ranges",
            &[
                category(),
                tidb_log::Field::string("uuid", self.uuid.clone()),
                Field::new("ranges", Value::I64(ranges.len() as i64)),
            ],
        );
        let start = Instant::now();

        let delete_range_concurrency = calc_delete_range_concurrency(concurrency, ranges.len());
        let delete_one = |range: &DelRangeTask| {
            let _scope = self.rules.as_ref().map(|rules| tidb_domain_infosync::info_syncer::enter(rules.info_syncer()));
            // `createSession` fails only once the domain is closed.
            let Ok(se) = self.create_session() else {
                return;
            };
            let result = if v2 {
                // raftstore-v2 deletes the range instead, so nothing is
                // omitted.
                let range = (range.start_key.clone(), range.end_key.clone());
                self.call(
                    ctx,
                    self.tikv_store
                        .store()
                        .delete_range_with_concurrency(range, delete_range_concurrency),
                )
                .map(drop)
            } else {
                self.do_unsafe_destroy_range_request(ctx, &range.start_key, &range.end_key)
            };
            let result = if tidb_failpoint::eval(
                "github.com/pingcap/tidb/pkg/store/gcworker/ignoreDeleteRangeFailed",
            )
            .is_some()
            {
                Ok(())
            } else {
                result
            };
            if let Err(error) = result {
                logger().warn(
                    "delete range failed on range",
                    &[
                        category(),
                        tidb_log::Field::string("uuid", self.uuid.clone()),
                        tidb_log::Field::string(
                            "startKey",
                            tidb_goruntime::go_hex::encode_to_string(&range.start_key),
                        ),
                        tidb_log::Field::string(
                            "endKey",
                            tidb_goruntime::go_hex::encode_to_string(&range.end_key),
                        ),
                        tidb_logutil::zap_error(&error),
                    ],
                );
                return;
            }
            if let Err(error) = self.do_gc_placement_rules(range, &gc_placement_rule_cache) {
                logger().warn(
                    "gc placement rules failed on range",
                    &[
                        category(),
                        tidb_log::Field::string("uuid", self.uuid.clone()),
                        Field::new("jobID", Value::I64(range.job_id)),
                        Field::new("elementID", Value::I64(range.element_id)),
                        tidb_logutil::zap_error(&error),
                    ],
                );
                return;
            }
            // Only rules are deleted, so a concurrent rule update cannot fail
            // this.
            if let Err(error) = self.do_gc_label_rules(range) {
                logger().error(
                    "gc label rules failed on range",
                    &[
                        category(),
                        tidb_log::Field::string("uuid", self.uuid.clone()),
                        Field::new("jobID", Value::I64(range.job_id)),
                        Field::new("elementID", Value::I64(range.element_id)),
                        tidb_logutil::zap_error(&error),
                    ],
                );
                return;
            }
            if let Err(error) = self.do_gc_affinity_groups(range, &gc_affinity_job_cache) {
                logger().warn(
                    "gc affinity groups failed on range",
                    &[
                        category(),
                        tidb_log::Field::string("uuid", self.uuid.clone()),
                        Field::new("jobID", Value::I64(range.job_id)),
                        Field::new("elementID", Value::I64(range.element_id)),
                        tidb_logutil::zap_error(&error),
                    ],
                );
                return;
            }
            if let Err(error) = complete_delete_range(&se, range, !v2) {
                logger().error(
                    "failed to mark delete range task done",
                    &[
                        category(),
                        tidb_log::Field::string("uuid", self.uuid.clone()),
                        tidb_log::Field::string(
                            "startKey",
                            tidb_goruntime::go_hex::encode_to_string(&range.start_key),
                        ),
                        tidb_log::Field::string(
                            "endKey",
                            tidb_goruntime::go_hex::encode_to_string(&range.end_key),
                        ),
                        tidb_logutil::zap_error(&error),
                    ],
                );
                unsafe_destroy_range_failures_counter("save");
            }
        };
        run_bounded(&ranges, delete_range_concurrency, delete_one);

        logger().info(
            "finish delete ranges",
            &[
                category(),
                tidb_log::Field::string("uuid", self.uuid.clone()),
                Field::new("num of ranges", Value::I64(ranges.len() as i64)),
                Field::new(
                    "cost time",
                    Value::Duration(start.elapsed().as_nanos() as i64),
                ),
            ],
        );
        gc_histogram("delete_ranges", start.elapsed().as_secs_f64());
        Ok(())
    }

    /// Go `redoDeleteRanges`: destroys again every range finished at least
    /// `lifetime + 24h` ago (TiKV RFC #2).
    pub(crate) fn redo_delete_ranges(
        &self,
        ctx: &Context,
        safe_point: u64,
        concurrency: GcConcurrency,
    ) -> GcResult<()> {
        gc_worker_counter("redo_delete_range");

        // Check the delete range records deleted about 24 hours ago.
        let redo_delete_ranges_ts = safe_point.wrapping_sub(tikv_client::oracle::compose_ts(
            GC_REDO_DELETE_RANGE_DELAY.as_secs() as i64 * 1000,
            0,
        ));
        let se = self.create_session()?;
        let ranges = load_done_delete_ranges(ctx, &se, redo_delete_ranges_ts).map_err(gc_error)?;

        logger().info(
            "start redo-delete ranges",
            &[
                category(),
                tidb_log::Field::string("uuid", self.uuid.clone()),
                Field::new("num of ranges", Value::I64(ranges.len() as i64)),
            ],
        );
        let start = Instant::now();

        let delete_range_concurrency = calc_delete_range_concurrency(concurrency, ranges.len());
        let redo_one = |range: &DelRangeTask| {
            if let Err(error) =
                self.do_unsafe_destroy_range_request(ctx, &range.start_key, &range.end_key)
            {
                logger().warn(
                    "redo-delete range failed on range",
                    &[
                        category(),
                        tidb_log::Field::string("uuid", self.uuid.clone()),
                        tidb_log::Field::string(
                            "startKey",
                            tidb_goruntime::go_hex::encode_to_string(&range.start_key),
                        ),
                        tidb_log::Field::string(
                            "endKey",
                            tidb_goruntime::go_hex::encode_to_string(&range.end_key),
                        ),
                        tidb_logutil::zap_error(&error),
                    ],
                );
                return;
            }
            let deleted = self
                .create_session()
                .and_then(|se| delete_done_record(&se, range).map_err(gc_error));
            if let Err(error) = deleted {
                logger().error(
                    "failed to remove delete_range_done record",
                    &[
                        category(),
                        tidb_log::Field::string("uuid", self.uuid.clone()),
                        tidb_log::Field::string(
                            "startKey",
                            tidb_goruntime::go_hex::encode_to_string(&range.start_key),
                        ),
                        tidb_log::Field::string(
                            "endKey",
                            tidb_goruntime::go_hex::encode_to_string(&range.end_key),
                        ),
                        tidb_logutil::zap_error(&error),
                    ],
                );
                unsafe_destroy_range_failures_counter("save_redo");
            }
        };
        run_bounded(&ranges, delete_range_concurrency, redo_one);

        logger().info(
            "finish redo-delete ranges",
            &[
                category(),
                tidb_log::Field::string("uuid", self.uuid.clone()),
                Field::new("num of ranges", Value::I64(ranges.len() as i64)),
                Field::new(
                    "cost time",
                    Value::Duration(start.elapsed().as_nanos() as i64),
                ),
            ],
        );
        gc_histogram("redo_delete_ranges", start.elapsed().as_secs_f64());
        Ok(())
    }

    /// Go `doUnsafeDestroyRangeRequest`: `UnsafeDestroyRange` on every store
    /// GC must reach, each failure reported.
    pub(crate) fn do_unsafe_destroy_range_request(
        &self,
        ctx: &Context,
        start: &[u8],
        end: &[u8],
    ) -> GcResult<()> {
        // Every range reads the store list afresh, so it is less likely to be
        // stale.
        let stores = match self.get_stores_for_gc(ctx) {
            Ok(stores) => stores,
            Err(error) => {
                logger().error(
                    "delete ranges: got an error while trying to get store list from PD",
                    &[
                        category(),
                        tidb_log::Field::string("uuid", self.uuid.clone()),
                        tidb_logutil::zap_error(&error),
                    ],
                );
                unsafe_destroy_range_failures_counter("get_stores");
                return Err(error);
            }
        };

        // Go `codecV2.EncodeRequest(CmdUnsafeDestroyRange)`: a request to a
        // store's address does not pass through the region plan's codec.
        let kv_store = self.tikv_store.store();
        let keyspace = kv_store.keyspace();
        let (start_key, end_key) = keyspace.encode_range(start, end);
        let request = kvrpcpb::UnsafeDestroyRangeRequest {
            context: Some(kvrpcpb::Context {
                disk_full_opt: kvrpcpb::DiskFullOpt::AllowedOnAlmostFull as i32,
                api_version: keyspace.api_version() as i32,
                keyspace: keyspace
                    .context_keyspace_id()
                    .map(kvrpcpb::context::Keyspace::KeyspaceId),
                ..kvrpcpb::Context::default()
            }),
            start_key,
            end_key,
        };

        let errors: Vec<String> = tidb_goruntime::thread::scope(|scope| {
            let sends: Vec<_> = stores
                .iter()
                .map(|store| {
                    let mut request = request.clone();
                    scope.spawn(move || {
                        let sent = self.call(ctx, async {
                            let resp = kv_store
                                .send_request(
                                    &store.address,
                                    &mut request,
                                    UNSAFE_DESTROY_RANGE_TIMEOUT,
                                )
                                .await?;
                            Ok(resp.downcast::<kvrpcpb::UnsafeDestroyRangeResponse>().ok())
                        });
                        let outcome = match sent {
                            Ok(None) => Err(format!(
                                "unsafe destroy range returns nil response from store {}",
                                store.id
                            )),
                            Ok(Some(resp)) if !resp.error.is_empty() => Err(format!(
                                "unsafe destroy range failed on store {}: {}",
                                store.id, resp.error
                            )),
                            Ok(Some(_)) => Ok(()),
                            Err(error) => Err(error.0),
                        };
                        if outcome.is_err() {
                            unsafe_destroy_range_failures_counter("send");
                        }
                        outcome
                    })
                })
                .collect();
            sends
                .into_iter()
                .filter_map(|send| match send.join() {
                    Ok(Ok(())) => None,
                    Ok(Err(error)) => Some(error),
                    Err(_) => Some("unsafe destroy range panicked".to_owned()),
                })
                .collect()
        });

        if !errors.is_empty() {
            return Err(GcError::new(format!(
                "[gc worker] destroy range finished with errors: [{}]",
                errors.join(" ")
            )));
        }
        Ok(())
    }

    /// Go `getStoresForGC`: the stores the store-level GC requests go to.
    pub(crate) fn get_stores_for_gc(&self, ctx: &Context) -> GcResult<Vec<metapb::Store>> {
        let stores = PdClient::get_all_stores(&self.tikv_store, ctx, false).map_err(gc_error)?;
        let mut up_stores = Vec::with_capacity(stores.len());
        for store in stores {
            if needs_gc_operation_for_store(&store)? {
                up_stores.push(store);
            }
        }
        Ok(up_stores)
    }

    /// Go `loadGCConcurrencyWithDefault`. Like Go, it returns a value
    /// together with the error, which callers fall back to.
    pub(crate) fn load_gc_concurrency_with_default(&self) -> (i64, GcResult<()>) {
        let value = match self.load_value_from_sys_table(GC_CONCURRENCY_KEY) {
            Ok(value) => value,
            Err(error) => return (GC_DEFAULT_CONCURRENCY, Err(error)),
        };
        if value.is_empty() {
            if let Err(error) = self
                .save_value_to_sys_table(GC_CONCURRENCY_KEY, &GC_DEFAULT_CONCURRENCY.to_string())
            {
                return (GC_DEFAULT_CONCURRENCY, Err(error));
            }
            return (GC_DEFAULT_CONCURRENCY, Ok(()));
        }
        let job_concurrency = match tidb_go_strconv::atoi(&value)
            .map_err(|(_, error)| GcError::new(error.to_string()))
        {
            Ok(value) => value,
            Err(error) => return (GC_DEFAULT_CONCURRENCY, Err(error)),
        };
        (
            job_concurrency.clamp(GC_MIN_CONCURRENCY, GC_MAX_CONCURRENCY),
            Ok(()),
        )
    }

    // Go keeps it for its tests; production never calls it.
    #[cfg_attr(not(test), allow(dead_code))]
    /// Go `checkUseDistributedGC`: central mode is gone since v5.0, so this
    /// always answers true, after saving the default mode and warning about
    /// any other.
    pub(crate) fn check_use_distributed_gc(&self) -> bool {
        let mut mode = self.load_value_from_sys_table(GC_MODE_KEY);
        if matches!(&mode, Ok(value) if value.is_empty()) {
            if let Err(error) = self.save_value_to_sys_table(GC_MODE_KEY, GC_MODE_DEFAULT) {
                mode = Err(error);
            }
        }
        match mode {
            Err(error) => {
                logger().error(
                    "failed to load gc mode, fall back to distributed mode",
                    &[category(), tidb_log::Field::string("uuid", self.uuid.clone()), tidb_logutil::zap_error(&error)],
                );
                gc_job_failure_counter("check_gc_mode");
            }
            Ok(mode) if mode.eq_ignore_ascii_case(GC_MODE_CENTRAL) => logger().warn(
                "user configured to use central mode GC, which is no longer available. distributed mode will still be used",
                &[category()],
            ),
            // Go compares the value it loaded, which is empty right after it
            // saved the default.
            Ok(mode) if !mode.eq_ignore_ascii_case(GC_MODE_DISTRIBUTED) => logger().warn(
                "distributed mode will be used",
                &[category(), tidb_log::Field::string("invalid gc mode", mode)],
            ),
            Ok(_) => {}
        }
        true
    }

    /// Go `resolveLocks`: settles every lock older than `txn_safe_point`,
    /// over the null keyspace and every keyspace using unified GC.
    pub(crate) fn resolve_locks(
        &self,
        ctx: &Context,
        txn_safe_point: u64,
        concurrency: usize,
    ) -> GcResult<()> {
        gc_worker_counter("resolve_locks");
        logger().info(
            "start resolve locks",
            &[
                category(),
                tidb_log::Field::string("uuid", self.uuid.clone()),
                Field::new("txnSafePoint", Value::U64(txn_safe_point)),
                Field::new("concurrency", Value::U64(concurrency as u64)),
            ],
        );
        let start = Instant::now();

        let mut runner_name = "resolve-locks-runner".to_owned();
        // Go's `w.store` is nil in a job run without a worker.
        let keyspace_meta = self.dom.as_ref().and_then(|_| self.keyspace_meta());
        if self.keyspace_id != NULL_KEYSPACE_ID {
            if let Some(meta) = keyspace_meta {
                runner_name.push('-');
                runner_name.push_str(&meta.name);
            }
        }
        // `ResolveLocksForRange` takes the inclusive maximum start ts of the
        // locks to resolve, while GC at a txn safe point keeps every
        // transaction with start ts >= the txn safe point valid.
        let mut scan_limit = tikv_client::tikv::GC_SCAN_LOCK_LIMIT;
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/store/gcworker/lowScanLockLimit",
            |_| scan_limit = 3,
        );
        let keyspace = self.tikv_store.store().keyspace();
        let handler = ResolveLocksHandler {
            resolver: Arc::clone(&self.region_lock_resolver),
            max_version: txn_safe_point.wrapping_sub(1),
            scan_limit,
            keyspace,
        };
        let runner = Runner::new(
            runner_name,
            self.tikv_store.store().pd_client(),
            concurrency.max(1),
            handler,
        );
        // Go `RunOnRange`, whose codec PD client scopes even the full range.
        let run_on_range = |start: &[u8], end: &[u8]| {
            let (start, end) = keyspace.encode_range(start, end);
            self.call(ctx, runner.run_on_range(start, end))
        };

        let is_null_keyspace = keyspace_meta.is_none();
        let mut batch_size = LOAD_ALL_KEYSPACES_FOR_UNIFIED_GC_BATCH_SIZE;
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/store/gcworker/overrideLoadKeyspacesBatchSize",
            |value| {
                batch_size = u32::try_from(value.int()).unwrap_or_else(|_| {
                panic!("invalid argument for failpoint overrideLoadKeyspacesBatchSize: expected integer, got {value:?}")
            });
            },
        );
        let mut batch_count = 0usize;
        // Go's deferred `InjectCall("getLoadKeyspacesBatchCount", n)`: tests
        // count the batches loaded.
        let record_batch_count = |mut count: usize| {
            tidb_failpoint::inject_call(
                "github.com/pingcap/tidb/pkg/store/gcworker/getLoadKeyspacesBatchCount",
                &mut count,
            );
        };

        let mut keyspace_batch = Vec::new();
        if is_null_keyspace {
            batch_count += 1;
            match self
                .tikv_store
                .get_all_keyspaces(ctx, 0, batch_size)
                .map_err(gc_error)
            {
                Ok(batch) => keyspace_batch = batch,
                Err(error) => {
                    record_batch_count(batch_count);
                    return Err(error);
                }
            }
        }

        // A keyspace other than the null keyspace uses keyspace-level GC and
        // resolves its own unbounded range (the codec adds the prefix); with
        // no keyspace in the cluster at all, the whole key space is one range.
        if !is_null_keyspace || keyspace_batch.is_empty() {
            record_batch_count(batch_count);
            if let Err(error) = run_on_range(b"", b"") {
                logger().warn(
                    "resolve locks failed",
                    &[
                        category(),
                        tidb_log::Field::string("uuid", self.uuid.clone()),
                        Field::new("txnSafePoint", Value::U64(txn_safe_point)),
                        tidb_logutil::zap_error(&error),
                    ],
                );
                return Err(error);
            }
            logger().info(
                "finish resolve locks",
                &[
                    category(),
                    tidb_log::Field::string("uuid", self.uuid.clone()),
                    Field::new("txnSafePoint", Value::U64(txn_safe_point)),
                    Field::new("regions", Value::I64(runner.completed_regions() as i64)),
                ],
            );
            gc_histogram("resolve_locks", start.elapsed().as_secs_f64());
            return Ok(());
        }

        // Otherwise the null keyspace resolves locks for itself and for every
        // keyspace configured with unified GC.
        let mut is_successful = true;

        // First the null keyspace's txn key range, minus the keyspace prefixes.
        {
            let exclude_prefixes = tikv_client::tikv::codec_v1_exclude_prefixes();
            let mut ranges: Vec<(Vec<u8>, Vec<u8>)> =
                Vec::with_capacity(exclude_prefixes.len() + 1);
            let mut next_start_key = Vec::new();
            for prefix in &exclude_prefixes {
                ranges.push((next_start_key, prefix.to_vec()));
                next_start_key = tikv_client::kv::prefix_next_key(prefix);
            }
            // The rest after the last excluded prefix, unless a prefix of only
            // 0xff bytes made the next key the global end.
            if !(!exclude_prefixes.is_empty() && next_start_key.is_empty()) {
                ranges.push((next_start_key, Vec::new()));
            }
            for (range_start, range_end) in &ranges {
                if let Err(error) = run_on_range(range_start, range_end) {
                    logger().warn(
                        "resolve locks for null keyspace sub-range failed",
                        &[
                            category(),
                            tidb_log::Field::string("uuid", self.uuid.clone()),
                            Field::new("txnSafePoint", Value::U64(txn_safe_point)),
                            tidb_log::Field::string(
                                "subRangeStartKey",
                                tidb_goruntime::go_hex::encode_to_string(range_start),
                            ),
                            tidb_log::Field::string(
                                "subRangeEndKey",
                                tidb_goruntime::go_hex::encode_to_string(range_end),
                            ),
                            tidb_logutil::zap_error(&error),
                        ],
                    );
                    is_successful = false;
                }
            }
        }

        // Then the keyspaces with unified GC, batch by batch.
        while !keyspace_batch.is_empty() {
            for keyspace in &keyspace_batch {
                if keyspace.state != KeyspaceState::Enabled as i32 {
                    continue;
                }
                if is_keyspace_using_keyspace_level_gc(Some(keyspace)) {
                    continue;
                }
                let codec = match tikv_client::tikv::ApiV2Codec::new(
                    tikv_client::tikv::KeyMode::Txn,
                    keyspace.get_id(),
                ) {
                    Ok(codec) => codec,
                    Err(error) => {
                        let error = GcError::new(format!(
                            "failed to find codec for keyspace when trying to resolve locks for it, keyspaceID: {}, keyspaceName: {}: {error}",
                            keyspace.get_id(),
                            keyspace.name
                        ));
                        logger().warn(
                            "resolve locks for unified-GC keyspace failed",
                            &[
                                category(),
                                tidb_log::Field::string("uuid", self.uuid.clone()),
                                Field::new("txnSafePoint", Value::U64(txn_safe_point)),
                                tidb_logutil::zap_error(&error),
                            ],
                        );
                        is_successful = false;
                        continue;
                    }
                };
                let (range_start, range_end) = codec.encode_range(b"", b"");
                if let Err(error) = run_on_range(&range_start, &range_end) {
                    logger().warn(
                        "resolve locks for unified-GC keyspace failed",
                        &[
                            category(),
                            tidb_log::Field::string("uuid", self.uuid.clone()),
                            Field::new("txnSafePoint", Value::U64(txn_safe_point)),
                            tidb_logutil::zap_error(&error),
                        ],
                    );
                    is_successful = false;
                }
            }

            let next_keyspace_id = keyspace_batch
                .last()
                .expect("the loop runs only on a non-empty batch")
                .get_id()
                + 1;
            if next_keyspace_id > MAX_KEYSPACE_ID {
                break;
            }
            batch_count += 1;
            match self
                .tikv_store
                .get_all_keyspaces(ctx, next_keyspace_id, batch_size)
                .map_err(gc_error)
            {
                Ok(batch) => keyspace_batch = batch,
                Err(error) => {
                    record_batch_count(batch_count);
                    return Err(error);
                }
            }
        }
        record_batch_count(batch_count);

        if !is_successful {
            return Err(GcError::new("resolve locks is not completely successful"));
        }
        Ok(())
    }

    /// Go `broadcastGCSafePoint`.
    pub(crate) fn broadcast_gc_safe_point(
        &self,
        ctx: &Context,
        gc_safe_point: u64,
    ) -> GcResult<()> {
        let result = match self
            .tikv_store
            .advance_gc_safe_point(ctx, self.keyspace_id, gc_safe_point)
            .map_err(gc_error)
        {
            Ok(result) => result,
            Err(error) => {
                logger().error(
                    "failed to broadcast gc safe point",
                    &[
                        category(),
                        tidb_log::Field::string("uuid", self.uuid.clone()),
                        Field::new("gcSafePoint", Value::U64(gc_safe_point)),
                        tidb_logutil::zap_error(&error),
                    ],
                );
                return Err(error);
            }
        };
        if result.new_gc_safe_point != gc_safe_point {
            logger().warn(
                "gc safe point not advanced to the expected value",
                &[
                    category(),
                    tidb_log::Field::string("uuid", self.uuid.clone()),
                    Field::new("target", Value::U64(gc_safe_point)),
                    Field::new("oldGCSafePoint", Value::U64(result.old_gc_safe_point)),
                    Field::new("newGCSafePoint", Value::U64(result.new_gc_safe_point)),
                ],
            );
        }
        Ok(())
    }

    // Go keeps it for `TestDoGCForOneRegion`.
    #[cfg_attr(not(test), allow(dead_code))]
    /// Go `doGCForRegion`: `Ok(Some(region error))`, or an error, never both.
    pub(crate) fn do_gc_for_region(
        &self,
        bo: SharedBackoffer,
        safe_point: u64,
        region: &tikv_client::RegionVerId,
    ) -> GcResult<Option<errorpb::Error>> {
        let req = kvrpcpb::GcRequest {
            safe_point,
            ..Default::default()
        };
        match self.tikv_store.block_on(
            self.tikv_store
                .store()
                .send_req(bo, req, region, GC_TIMEOUT),
        ) {
            Ok(kvrpcpb::GcResponse {
                error: Some(error), ..
            }) => Err(GcError::new(format!("unexpected gc error: {error:?}"))),
            Ok(_) => Ok(None),
            Err(tikv_client::Error::RegionError(region_error)) => Ok(Some(*region_error)),
            Err(error) => Err(gc_error(error)),
        }
    }

    /// Go `checkLeader`: renews this worker's lease, or takes over an expired
    /// one.
    pub(crate) fn check_leader(&self, ctx: &Context) -> GcResult<bool> {
        let label = if !is_keyspace_using_keyspace_level_gc(self.keyspace_meta()) {
            "check_leader"
        } else {
            "check_leader_keyspace"
        };
        gc_worker_counter(label);
        let se = self.create_session()?;

        begin(ctx, &se)?;
        let leader = match self.load_value_from_sys_table(GC_LEADER_UUID_KEY) {
            Ok(leader) => leader,
            Err(error) => {
                rollback_txn(&se);
                return Err(error);
            }
        };
        logger().debug(
            "got leader",
            &[category(), tidb_log::Field::string("uuid", leader.clone())],
        );
        if leader == self.uuid {
            if let Err(error) = self.save_time(GC_LEADER_LEASE_KEY, lease_deadline()) {
                rollback_txn(&se);
                return Err(error);
            }
            commit_txn(&se)?;
            return Ok(true);
        }
        rollback_txn(&se);

        begin(ctx, &se)?;
        let lease = match self.load_time(GC_LEADER_LEASE_KEY) {
            Ok(lease) => lease,
            Err(error) => {
                rollback_txn(&se);
                return Err(error);
            }
        };
        if lease.is_none_or(|lease| lease < now()) {
            logger().debug(
                "register as leader",
                &[
                    category(),
                    tidb_log::Field::string("uuid", self.uuid.clone()),
                ],
            );
            gc_worker_counter("register_leader");
            let registered = self
                .save_value_to_sys_table(GC_LEADER_UUID_KEY, &self.uuid)
                .and_then(|()| self.save_value_to_sys_table(GC_LEADER_DESC_KEY, &self.desc))
                .and_then(|()| self.save_time(GC_LEADER_LEASE_KEY, lease_deadline()));
            if let Err(error) = registered {
                rollback_txn(&se);
                return Err(error);
            }
            commit_txn(&se)?;
            return Ok(true);
        }
        rollback_txn(&se);
        Ok(false)
    }

    /// Go `saveTime`.
    pub(crate) fn save_time(&self, key: &str, time: DateTime<FixedOffset>) -> GcResult<()> {
        self.save_value_to_sys_table(key, &format_gc_time(time))
    }

    /// Go `loadTime`.
    pub(crate) fn load_time(&self, key: &str) -> GcResult<Option<DateTime<FixedOffset>>> {
        let value = self.load_value_from_sys_table(key)?;
        if value.is_empty() {
            return Ok(None);
        }
        tikv_client::util::compatible_parse_gc_time(&value)
            .map(Some)
            .map_err(|error| GcError::new(error.to_string()))
    }

    /// Go `saveDuration`.
    pub(crate) fn save_duration(&self, key: &str, nanos: i64) -> GcResult<()> {
        self.save_value_to_sys_table(key, &tidb_config_configtypes::format_go_duration(nanos))
    }

    /// Go `loadDuration`.
    pub(crate) fn load_duration(&self, key: &str) -> GcResult<Option<i64>> {
        let value = self.load_value_from_sys_table(key)?;
        if value.is_empty() {
            return Ok(None);
        }
        tidb_config_configtypes::parse_duration(&value)
            .map(Some)
            .map_err(GcError::new)
    }

    /// Go `loadDurationWithDefault`.
    pub(crate) fn load_duration_with_default(&self, key: &str, default: i64) -> GcResult<i64> {
        match self.load_duration(key)? {
            Some(value) => Ok(value),
            None => {
                self.save_duration(key, default)?;
                Ok(default)
            }
        }
    }

    /// Go `loadValueFromSysTable`: the empty string when the row is missing.
    pub(crate) fn load_value_from_sys_table(&self, key: &str) -> GcResult<String> {
        let rows = tidb_sqlexec::exec_sql(
            &gc_context(),
            &self.create_session()?,
            "SELECT HIGH_PRIORITY (variable_value) FROM mysql.tidb WHERE variable_name=%? FOR UPDATE",
            &[key.into()],
        )
        .map_err(gc_error)?;
        let value = rows
            .first()
            .and_then(|row| row.first())
            .map(get_string)
            .transpose()?;
        match &value {
            None => logger().debug(
                "load kv",
                &[category(), tidb_log::Field::string("key", key)],
            ),
            Some(value) => logger().debug(
                "load kv",
                &[
                    category(),
                    tidb_log::Field::string("key", key),
                    tidb_log::Field::string("value", value.clone()),
                ],
            ),
        }
        Ok(value.unwrap_or_default())
    }

    /// Go `saveValueToSysTable`.
    pub(crate) fn save_value_to_sys_table(&self, key: &str, value: &str) -> GcResult<()> {
        let comment = gc_variable_comments(key);
        let arguments: [SqlArg<'_>; 5] = [
            key.into(),
            value.into(),
            comment.into(),
            value.into(),
            comment.into(),
        ];
        let result = self.create_session().and_then(|se| {
            se.execute_internal(
                &gc_context(),
                "INSERT HIGH_PRIORITY INTO mysql.tidb VALUES (%?, %?, %?) ON DUPLICATE KEY UPDATE variable_value = %?, comment = %?",
                &arguments,
            )
            .map(drop)
            .map_err(gc_error)
        });
        logger().debug(
            "save kv",
            &[
                category(),
                tidb_log::Field::string("key", key),
                tidb_log::Field::string("value", value),
                tidb_log::Field::string(
                    "error",
                    result
                        .as_ref()
                        .err()
                        .map(|error| error.0.clone())
                        .unwrap_or_default(),
                ),
            ],
        );
        result
    }

    /// Go `doGCLabelRules`.
    pub(crate) fn do_gc_label_rules(&self, range: &DelRangeTask) -> GcResult<()> {
        let mut mocked = None;
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/store/gcworker/mockHistoryJob",
            |val| {
                let mut job = mock_job(range.job_id, tidb_model::ActionType::ACTION_DROP_TABLE, 0);
                job.fill_finished_args(Some(tidb_model::GoShared::new(
                    tidb_model::DropTableArgs {
                        old_rule_ids: vec![val.string()],
                        ..Default::default()
                    },
                )));
                mocked = round_trip(job);
            },
        );
        let mut history_job = match mocked {
            Some(job) => job,
            None => self.get_history_job(range.job_id)?,
        };
        if !matches!(
            history_job.type_,
            tidb_model::ActionType::ACTION_DROP_TABLE
                | tidb_model::ActionType::ACTION_DROP_MATERIALIZED_VIEW
                | tidb_model::ActionType::ACTION_DROP_MATERIALIZED_VIEW_LOG
                | tidb_model::ActionType::ACTION_DROP_MATERIALIZED_VIEW_SHADOW
        ) {
            return Ok(());
        }
        let args = tidb_model::get_finished_drop_table_args(&mut history_job)
            .map_err(|error| GcError::new(error.to_string()))?
            .ok_or_else(|| GcError::new("drop table job carries no arguments"))?;
        let (mut physical_table_ids, rule_ids) = {
            let args = args.read();
            (args.old_partition_ids.clone(), args.old_rule_ids.clone())
        };
        #[cfg(test)]
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/gcworker/holdLabelDelete").is_some() {
            return Err(GcError::new("held back at the PD journal cutover"));
        }
        if let Some(node) = &self.rules {
            let rules = node.get_label_rules(&rule_ids)?;
            physical_table_ids.push(history_job.table_id);
            let ids = get_gc_rules(&physical_table_ids, &rules, node.label_codec().as_ref());
            return node.delete_label_rules(ids.iter().filter_map(|id| rules.get(id).cloned()).collect());
        }
        let rules = info_syncer::label_rule_manager()
            .get_label_rules(&rule_ids)
            .map_err(GcError::new)?;
        physical_table_ids.push(history_job.table_id);
        let rule_ids = get_gc_rules(&physical_table_ids, &rules, &tidb_ddl_label::CodecV1);
        info_syncer::label_rule_manager()
            .update_label_rules(&tidb_ddl_label::new_rule_patch(Vec::new(), rule_ids))
            .map_err(GcError::new)
    }

    /// Go `ddl.GetHistoryJobByID(se, jobID)`, a missing job being
    /// `dbterror.ErrDDLJobNotFound`.
    pub(crate) fn get_history_job(&self, job_id: i64) -> GcResult<tidb_model::Job> {
        let dom = self
            .dom
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or_else(|| GcError::new("the domain is closed"))?;
        let store = dom
            .store
            .get()
            .ok_or_else(|| GcError::new("the domain has no store"))?;
        tidb_ddl::real_tikv_ddl::get_history_job_by_id(&**store, job_id)
            .map_err(gc_error)?
            .ok_or_else(|| {
                gc_error(tidb_dbterror::ERR_DDL_JOB_NOT_FOUND.fast_gen_by_args(&[job_id.into()]))
            })
    }

    /// Go master `doGCAffinityGroups` (6cc48a0c639): deletes the PD affinity
    /// groups a finished DDL job retired, once per job (the cache keeps each
    /// job's outcome for its other ranges), after the GC safe point so FLASHBACK
    /// and RECOVER keep them within the GC window.
    pub(crate) fn do_gc_affinity_groups(
        &self,
        range: &DelRangeTask,
        gc_affinity_job_cache: &GcAffinityJobCache,
    ) -> GcResult<()> {
        let job_state = {
            let mut cache = gc_affinity_job_cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Arc::clone(
                cache
                    .entry(range.job_id)
                    .or_insert_with(|| Arc::new(Mutex::new(None))),
            )
        };
        let mut state = job_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(outcome) = state.as_ref() {
            return outcome.clone().map_err(GcError::new);
        }
        let outcome = (|| -> GcResult<()> {
            let mut injected: (i64, Option<tidb_model::Job>) = (range.job_id, None);
            tidb_failpoint::inject_call(
                "github.com/pingcap/tidb/pkg/store/gcworker/mockGCAffinityHistoryJob",
                &mut injected,
            );
            let mut history_job = match injected.1 {
                Some(job) => job,
                None => {
                    if tidb_failpoint::eval(
                        "github.com/pingcap/tidb/pkg/store/gcworker/mockHistoryJobForGC",
                    )
                    .is_some()
                        || tidb_failpoint::eval(
                            "github.com/pingcap/tidb/pkg/store/gcworker/mockHistoryJob",
                        )
                        .is_some()
                    {
                        return Ok(());
                    }
                    self.get_history_job(range.job_id)?
                }
            };
            // Go passes `w.store.GetCodec()`.
            let codec = self.tikv_store.store().keyspace();
            let group_ids = tidb_ddl::ddl_affinity::resolve_retired_affinity_group_ids(
                &codec,
                &mut history_job,
            )
            .map_err(GcError::new)?;
            if group_ids.is_empty() {
                return Ok(());
            }
            tidb_domain_affinity::delete_groups(&group_ids)
                .map_err(|error| GcError::new(error.to_string()))
        })();
        *state = Some(outcome.as_ref().map(|_| ()).map_err(ToString::to_string));
        outcome
    }

    /// Go `doGCPlacementRules`: removes the placement rules of the physical
    /// tables a finished job dropped. They cannot go at DROP / TRUNCATE time,
    /// because the table can still be flashed back or recovered.
    pub(crate) fn do_gc_placement_rules(
        &self,
        range: &DelRangeTask,
        gc_placement_rule_cache: &Mutex<HashSet<i64>>,
    ) -> GcResult<()> {
        use tidb_model::ActionType;

        let mut mocked = None;
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/store/gcworker/mockHistoryJobForGC",
            |val| {
                mocked = mock_history_job_for_gc(range.job_id, &val);
            },
        );
        let mut history_job = match mocked {
            Some(job) => job,
            None => self.get_history_job(range.job_id)?,
        };

        // PD drops the rules of these ids, even if some have none.
        let decode_error = |error: serde_json::Error| GcError::new(error.to_string());
        let missing = || GcError::new("finished job carries no arguments");
        let mut physical_table_ids: Vec<i64> = match history_job.type_ {
            ActionType::ACTION_DROP_TABLE
            | ActionType::ACTION_DROP_MATERIALIZED_VIEW
            | ActionType::ACTION_DROP_MATERIALIZED_VIEW_LOG
            | ActionType::ACTION_DROP_MATERIALIZED_VIEW_SHADOW => {
                let args = tidb_model::get_finished_drop_table_args(&mut history_job)
                    .map_err(decode_error)?
                    .ok_or_else(missing)?;
                let mut ids = args.read().old_partition_ids.clone();
                ids.push(history_job.table_id);
                ids
            }
            // Go master: a rolled-back CREATE MATERIALIZED VIEW's table.
            ActionType::ACTION_CREATE_MATERIALIZED_VIEW => {
                if history_job.is_rollback_done() && history_job.table_id != 0 {
                    vec![history_job.table_id]
                } else {
                    Vec::new()
                }
            }
            // Go master: the cutover's retired view and log, or a cancelled
            // cutover's unused replacement log.
            ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER => {
                let args =
                    tidb_model::get_refresh_materialized_view_complete_out_of_place_cutover_args(
                        &mut history_job,
                    )
                    .map_err(decode_error)?
                    .ok_or_else(missing)?;
                let args = args.read();
                let mut ids = Vec::new();
                if history_job.is_cancelled() {
                    if args.new_mlog_id != 0 {
                        ids.push(args.new_mlog_id);
                    }
                } else {
                    ids.push(args.old_mview_id);
                    if args.old_mlog_id != 0 {
                        ids.push(args.old_mlog_id);
                    }
                }
                ids
            }
            ActionType::ACTION_TRUNCATE_TABLE | ActionType::ACTION_TRUNCATE_TABLE_PARTITION => {
                let args = tidb_model::get_finished_truncate_table_args(&mut history_job)
                    .map_err(decode_error)?
                    .ok_or_else(missing)?;
                let mut ids = args.read().old_partition_ids.get().snapshot();
                if history_job.type_ == ActionType::ACTION_TRUNCATE_TABLE {
                    ids.push(history_job.table_id);
                }
                ids
            }
            ActionType::ACTION_DROP_TABLE_PARTITION
            | ActionType::ACTION_REORGANIZE_PARTITION
            | ActionType::ACTION_REMOVE_PARTITIONING
            | ActionType::ACTION_ALTER_TABLE_PARTITIONING => {
                let args = tidb_model::get_finished_table_partition_args(&mut history_job)
                    .map_err(decode_error)?
                    .ok_or_else(missing)?;
                let ids = args.read().old_physical_table_ids.get().snapshot();
                ids
            }
            ActionType::ACTION_DROP_SCHEMA => {
                let args = tidb_model::get_finished_drop_schema_args(&mut history_job)
                    .map_err(decode_error)?
                    .ok_or_else(missing)?;
                let ids = args.read().all_dropped_table_ids.get().snapshot();
                ids
            }
            _ => Vec::new(),
        };

        // Skip the ids already handled.
        {
            let cache = gc_placement_rule_cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            physical_table_ids.retain(|id| !cache.contains(id));
        }
        if physical_table_ids.is_empty() {
            return Ok(());
        }

        let result = match &self.rules {
            Some(node) => node.delete_tiflash_placement_rules(&physical_table_ids).map_err(|error| error.to_string()),
            None => tiflash_manager::delete_tiflash_placement_rules(&physical_table_ids),
        };
        if let Err(error) = result {
            logger().error(
                "delete placement rules failed",
                &[
                    tidb_logutil::zap_error(&error),
                    tidb_log::Field::string("tableIDs", format!("{physical_table_ids:?}")),
                ],
            );
        }
        let bundles: Vec<_> = physical_table_ids
            .iter()
            .map(|&id| tidb_placement::new_bundle(id))
            .collect();
        if let Some(node) = &self.rules {
            node.put_rule_bundles(bundles)?;
        } else {
            info_syncer::put_rule_bundles_with_default_retry(&bundles).map_err(GcError::new)?;
        }

        // Cache the ids whose rules are deleted.
        gc_placement_rule_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend(physical_table_ids);
        Ok(())
    }
}

fn lease_deadline() -> DateTime<FixedOffset> {
    now() + chrono::Duration::from_std(GC_WORKER_LEASE).expect("a two-minute lease")
}

/// Go `time.Format(tikvutil.GCTimeFormat)`.
pub(crate) fn format_gc_time(time: DateTime<FixedOffset>) -> String {
    time.format("%Y%m%d-%H:%M:%S%.3f %z").to_string()
}

/// Runs `work` on every item with at most `concurrency` running at once, as
/// Go's `concurrencyLimiter` channel and `WaitGroupWrapper` do.
fn run_bounded<T: Sync>(items: &[T], concurrency: usize, work: impl Fn(&T) + Sync) {
    let next = AtomicUsize::new(0);
    tidb_goruntime::thread::scope(|scope| {
        for _ in 0..concurrency.max(1).min(items.len()) {
            scope.spawn(|| loop {
                let index = next.fetch_add(1, Ordering::AcqRel);
                let Some(item) = items.get(index) else {
                    return;
                };
                work(item);
            });
        }
    });
}

/// Go `calcDeleteRangeConcurrency`.
///
/// The concurrency of `deleteRanges` derives from the one `resolveLocks`
/// uses (`tidb_gc_concurrency`), reduced so GC stays gentle on foreground
/// requests: at about 50ms a request, one round of 100,000 requests a thread
/// takes about 5,000s at most.
pub fn calc_delete_range_concurrency(concurrency: GcConcurrency, range_num: usize) -> usize {
    let max_concurrency = (concurrency.v / CONCURRENCY_DIVISOR).max(1);
    let threads_based_on_requests = (range_num / REQUESTS_PER_THREAD).max(1);
    if concurrency.is_auto {
        return max_concurrency.min(threads_based_on_requests);
    }
    max_concurrency
}

/// Go `needsGCOperationForStore`: whether store-level GC requests
/// (`UnsafeDestroyRange`, physical lock scans) go to `store`.
pub fn needs_gc_operation_for_store(store: &metapb::Store) -> GcResult<bool> {
    // A tombstone store has no peer left; an offline one still does until it
    // becomes a tombstone, so it is collected.
    if store.state == metapb::StoreState::Tombstone as i32 {
        return Ok(false);
    }
    let engine_label = store
        .labels
        .iter()
        .find(|label| label.key == tidb_placement::ENGINE_LABEL_KEY)
        .map_or("", |label| label.value.as_str());
    match engine_label {
        // TiFlash deletes dropped tables its own way and holds only learner
        // peers whose data is in TiKV, so it needs neither request.
        tidb_placement::ENGINE_LABEL_TIFLASH => Ok(false),
        tidb_placement::ENGINE_LABEL_TIFLASH_COMPUTE => {
            logger().debug("will ignore gc tiflash_compute node", &[category()]);
            Ok(false)
        }
        // A store without an engine label is a TiKV node.
        tidb_placement::ENGINE_LABEL_TIKV | "" => Ok(true),
        _ => Err(GcError::new(format!(
            "unsupported store engine \"{engine_label}\" with storeID {}, addr {}",
            store.id, store.address
        ))),
    }
}

/// A finished job of `type_` for the job ID a failpoint mocks.
fn mock_job(job_id: i64, type_: tidb_model::ActionType, table_id: i64) -> tidb_model::Job {
    let mut job = tidb_model::Job::default();
    job.version = tidb_model::job_enums::get_job_ver_in_use();
    job.id = job_id;
    job.type_ = type_;
    job.table_id = table_id;
    job
}

/// Go's `mockJ.Encode(true)` and `historyJob.Decode(bytes)`: the job as the
/// history table would hand it back, or none when either step fails.
fn round_trip(mut job: tidb_model::Job) -> Option<tidb_model::Job> {
    let bytes = job.encode(true).ok()?;
    let mut decoded = tidb_model::Job::default();
    decoded.decode(&bytes).ok()?;
    Some(decoded)
}

/// Go `doGCPlacementRules`' `mockHistoryJobForGC`: an int is a dropped
/// table (and old partition) of that ID; a string names a materialized view
/// job (`create-mv-rollback:`, `drop-mview:`, `drop-mlog:`,
/// `mview-cutover:old:shadow[:oldLog[:newLog]]`). A value it cannot read
/// mocks nothing.
fn mock_history_job_for_gc(job_id: i64, val: &tidb_failpoint::Value) -> Option<tidb_model::Job> {
    use tidb_model::ActionType;
    if let Some(table_id) = val.as_int() {
        let mut job = mock_job(job_id, ActionType::ACTION_DROP_TABLE, table_id);
        job.fill_finished_args(Some(tidb_model::GoShared::new(tidb_model::DropTableArgs {
            old_partition_ids: vec![table_id],
            ..Default::default()
        })));
        return round_trip(job);
    }
    let value = val.as_string()?;
    let job = if let Some(id) = value.strip_prefix("create-mv-rollback:") {
        let mut job = mock_job(
            job_id,
            ActionType::ACTION_CREATE_MATERIALIZED_VIEW,
            id.parse().ok()?,
        );
        job.state = tidb_model::JobState::ROLLBACK_DONE;
        job
    } else if let Some((type_, id)) = value
        .strip_prefix("drop-mview:")
        .map(|id| (ActionType::ACTION_DROP_MATERIALIZED_VIEW, id))
        .or_else(|| {
            value
                .strip_prefix("drop-mlog:")
                .map(|id| (ActionType::ACTION_DROP_MATERIALIZED_VIEW_LOG, id))
        })
    {
        let mut job = mock_job(job_id, type_, id.parse().ok()?);
        job.fill_finished_args(Some(tidb_model::GoShared::new(
            tidb_model::DropTableArgs::default(),
        )));
        job
    } else if let Some(values) = value.strip_prefix("mview-cutover:") {
        let values: Vec<&str> = values.split(':').collect();
        if !(2..=4).contains(&values.len()) {
            return None;
        }
        let old_mview_id: i64 = values[0].parse().ok()?;
        let shadow_table_id: i64 = values[1].parse().ok()?;
        let old_mlog_id: i64 = match values.get(2) {
            Some(id) => id.parse().ok()?,
            None => 0,
        };
        let mut job = mock_job(
            job_id,
            ActionType::ACTION_MVIEW_REFRESH_OUT_OF_PLACE_CUTOVER,
            old_mview_id,
        );
        let new_mlog_id: i64 = match values.get(3) {
            Some(id) => {
                job.state = tidb_model::JobState::CANCELLED;
                id.parse().ok()?
            }
            None => 0,
        };
        job.fill_args(Some(tidb_model::GoShared::new(
            tidb_model::RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs {
                old_mview_id,
                shadow_table_id,
                old_mlog_id,
                new_mlog_id,
                build_read_tso: 1,
                ..Default::default()
            },
        )));
        job
    } else {
        return None;
    };
    round_trip(job)
}

/// Go `gcAffinityJobCache` (`sync.Map` of `*gcAffinityJobState`): the outer
/// map lock is held only to look up or insert a job's state handle, while the
/// per-job mutex serializes ranges of the same job without blocking workers
/// processing other jobs across KV or PD HTTP calls.
pub(crate) type GcAffinityJobCache = Mutex<HashMap<i64, Arc<Mutex<Option<Result<(), String>>>>>>;

/// Go `getGCRules`: the ids of the rules whose key ranges are exactly the
/// tables `ids`, encoded with the same keyspace as the original DDL.
pub fn get_gc_rules(
    ids: &[i64],
    rules: &BTreeMap<String, tidb_ddl_label::Rule>,
    codec: &dyn tidb_ddl_label::LabelCodec,
) -> Vec<String> {
    let old_ranges = ids.iter().map(|&id| {
        let (start, end) = tidb_ddl_label::table_range_hex(codec, id);
        format!("{start}{end}")
    }).collect::<HashSet<_>>();

    let mut gc_rules = Vec::new();
    for rule in rules.values() {
        let data = rule.data.as_ref().map(|data| data.read().clone());
        let found = match data {
            Some(serde_json::Value::Array(items)) => items.iter().any(|item| {
                let serde_json::Value::Object(range) = item else {
                    return false;
                };
                // Go formats the map values with `%s`.
                let text = |key: &str| match range.get(key) {
                    Some(serde_json::Value::String(value)) => value.clone(),
                    Some(value) => value.to_string(),
                    None => "%!s(<nil>)".to_owned(),
                };
                old_ranges.contains(&format!("{}{}", text("start_key"), text("end_key")))
            }),
            // Go type-asserts `rule.Data.([]any)` and panics otherwise.
            _ => panic!("label rule {} data is not a list", rule.id),
        };
        if found {
            gc_rules.push(rule.id.clone());
        }
    }
    gc_rules
}

/// Go `RunGCJob`: centralized GC is gone, so it runs the distributed job.
/// Only for the kv API and tests; never alongside a running `GcWorker`.
pub fn run_gc_job<S: StoreClient + 'static>(
    ctx: &Context,
    region_lock_resolver: Arc<dyn RegionLockResolver>,
    store: &TikvStore<S>,
    safe_point: u64,
    identifier: &str,
    concurrency: usize,
) -> GcResult<()> {
    run_distributed_gc_job(
        ctx,
        region_lock_resolver,
        store,
        safe_point,
        identifier,
        concurrency,
    )
}

/// The `GCWorker{tikvStore, uuid, keyspaceID, pdClient, regionLockResolver}`
/// Go's exported job functions make, which has no `store`.
pub(crate) fn job_without_store<S: StoreClient + 'static>(
    region_lock_resolver: Arc<dyn RegionLockResolver>,
    store: &TikvStore<S>,
    identifier: &str,
) -> GcJobContext<S> {
    GcJobContext {
        uuid: identifier.to_owned(),
        desc: String::new(),
        keyspace_id: NULL_KEYSPACE_ID,
        disable_gc: false,
        dom: None,
        rules: None,
        tikv_store: store.clone(),
        region_lock_resolver,
    }
}

/// Go `RunDistributedGCJob`: advances the txn safe point, resolves locks and
/// advances the GC safe point. It may take a while because of
/// `resolveLocks`; `concurrency` is that phase's.
pub fn run_distributed_gc_job<S: StoreClient + 'static>(
    ctx: &Context,
    region_lock_resolver: Arc<dyn RegionLockResolver>,
    store: &TikvStore<S>,
    safe_point: u64,
    identifier: &str,
    concurrency: usize,
) -> GcResult<()> {
    let job = job_without_store(region_lock_resolver, store, identifier);
    let new_txn_safe_point = job.advance_txn_safe_point(ctx, safe_point)?;
    // Sync txn safe point.
    tidb_goruntime::proc::sleep(txn_safe_point_sync_wait_time());
    job.resolve_locks(ctx, new_txn_safe_point, concurrency)?;
    let gc_safe_point = new_txn_safe_point;
    job.broadcast_gc_safe_point(ctx, gc_safe_point)
}

/// Go `RunResolveLocks`: resolves every lock before `safe_point`. Only for
/// tests.
pub fn run_resolve_locks<S: StoreClient + 'static>(
    ctx: &Context,
    store: &TikvStore<S>,
    safe_point: u64,
    identifier: &str,
    concurrency: usize,
) -> GcResult<()> {
    let resolver = new_region_lock_resolver("test-resolver".to_owned(), store);
    job_without_store(resolver, store, identifier).resolve_locks(ctx, safe_point, concurrency)
}

/// Go `MockGCWorker`: a worker that only deletes ranges, for tests.
pub struct MockGcWorker<S: StoreClient + 'static> {
    worker: GcJobContext<S>,
}

impl<S: StoreClient + 'static> MockGcWorker<S> {
    /// Go `NewMockGCWorker(store)`: `dom` is the domain of `store`.
    pub fn new(dom: &Arc<Domain>, store: &TikvStore<S>) -> GcResult<Self> {
        let (uuid, desc) = worker_identity(store)?;
        Ok(Self {
            worker: GcJobContext {
                dom: Some(Arc::downgrade(dom)),
                desc,
                // Go leaves `regionLockResolver` nil: no lock is resolved.
                ..job_without_store(new_region_lock_resolver(String::new(), store), store, &uuid)
            },
        })
    }

    /// Go `DeleteRanges`: `deleteRanges` with a concurrency of one.
    pub fn delete_ranges(&self, ctx: &Context, safe_point: u64) -> GcResult<()> {
        logger().error("deleteRanges is called", &[]);
        let ctx = tidb_kv::with_internal_source_type(ctx, tidb_kv::INTERNAL_TXN_GC);
        self.worker.delete_ranges(
            &ctx,
            safe_point,
            GcConcurrency {
                v: 1,
                is_auto: false,
            },
        )
    }
}
