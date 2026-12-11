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

//! The TiFlash replica availability poller: Go `PollTiFlashRoutine` on a
//! classic (NULL-keyspace, API V1) cluster. It sets the TiFlash rule group's
//! config once and polls availability; the rules themselves are set by the
//! DDL jobs (`infosync.ConfigureTiFlashPDFor*`) and deleted by the GC worker.
//!
//! Every tick, for each table whose `TiFlashReplica` is set but not yet
//! available:
//!
//! 1. the table's region count comes from the store's PD HTTP client's
//!    `GetRegionStatusByKeyRange` over the record range
//!    (`infosync.GetRegionCountFromPD`);
//! 2. each live TiFlash store's STATUS address answers
//!    `/tiflash/sync-status/keyspace/{NullspaceID}/table/{id}`
//!    (`helper.CollectTiFlashStatusWithCtx`); the response lists the
//!    regions that already carry a learner peer on that store;
//! 3. `availProgress = |regions with >= 1 tiflash peer| / regionCount`
//!    (`calculateTiFlashProgress`, tiflash_manager.go:135); availability is
//!    `availProgress >= 1.0` (ddl_tiflash_api.go:500);
//! 4. the flip publishes through the same DDL transaction path Go uses
//!    (`UpdateTableReplicaInfo` -> `ActionUpdateTiFlashReplicaStatus`).
//!
//! As in Go's `TiFlashReplicaManagerCtx`, every PD call goes through the
//! store's PD HTTP client (`pdHTTPCli`), and the TiFlash status ports through
//! `util.InternalHTTPClient`.

use std::collections::{HashMap, VecDeque};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use tidb_log::{Field, Value};
use tikv_client::pd_http;

/// Go `NullspaceID` (`tikv/keyspace`): the keyspace id a classic API-V1
/// cluster dispatches and reports under.
pub const NULL_KEYSPACE_ID: u32 = 4294967295;

/// Go `PollTiFlashInterval`: the interval between every poll, 2s unless a
/// test sets it (Go's package variable).
static POLL_TIFLASH_INTERVAL_MILLIS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(2000);

/// Go `PullTiFlashPdTick`: the number of intervals before a full sync of
/// every TiFlash PD rule and table. No poll reads it in Go either; tests set
/// it (`createTiFlashContext`, `SetPdLoop`).
pub static PULL_TIFLASH_PD_TICK: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(30 * 5);

/// Go `RefreshProgressMaxTableCount`: the most available tables whose
/// progress one poll refreshes.
pub const REFRESH_PROGRESS_MAX_TABLE_COUNT: u64 = 1000;

/// Go `PollTiFlashInterval`.
#[must_use]
pub fn poll_tiflash_interval() -> Duration {
    Duration::from_millis(POLL_TIFLASH_INTERVAL_MILLIS.load(std::sync::atomic::Ordering::Relaxed))
}

/// Sets Go's `PollTiFlashInterval`.
pub fn set_poll_tiflash_interval(interval: Duration) {
    POLL_TIFLASH_INTERVAL_MILLIS.store(
        u64::try_from(interval.as_millis()).unwrap_or(u64::MAX),
        std::sync::atomic::Ordering::Relaxed,
    );
}

/// DDL capabilities used by the poller; the DDL executor owns publication.
pub trait TiFlashReplicaControl: Send + Sync {
    /// Whether this node currently owns DDL work.
    fn is_owner(&self) -> bool;
    /// Go UpdateTableReplicaInfo through the ordinary DDL execution path. A
    /// failure carries its MySQL error code and message.
    fn update_replica_status(&self, table_id: i64, available: bool) -> Result<(), (u16, String)>;
    /// Go `refreshTiFlashPlacementRules`' repair: an `ActionSetTiFlashReplica`
    /// job with `ResetAvailable`, submitted directly.
    fn reset_tiflash_replica(
        &self,
        schema: &str,
        table: &str,
        count: u64,
        labels: Vec<String>,
    ) -> Result<(), (u16, String)>;
    /// Go `ddl.IsTiFlashPollEnabled`.
    fn is_tiflash_poll_enabled(&self) -> bool {
        true
    }
}

/// Go `RefreshRulesTick`.
const REFRESH_RULES_TICK: u64 = 10;

/// One poller over the node's catalog and PD membership. It owns no transaction.
///
/// Go's `refreshTiFlashTicker` reaches PD and TiFlash through `infosync`
/// (`GetTiFlashStoresStat`, `CalculateTiFlashProgress`, ...), that is
/// through the node's installed TiFlash replica manager -- PD's, or the mock
/// over a `MockTiFlash`.
pub struct TiFlashReplicaManager {
    catalog: Arc<tidb_infoschema_issyncer::catalog_watch::InfoCache>,
    ddl: Arc<dyn TiFlashReplicaControl>,
    state: Mutex<PollState>,
}

#[derive(Default)]
struct PollState {
    /// Go `hasSetTiFlashGroup` and `nextSetTiFlashGroupTime`.
    has_set_tiflash_group: bool,
    next_set_tiflash_group_time: Option<std::time::Instant>,
    /// Go `PollTiFlashRoutine`'s `pollTiflashContext`.
    ctx: TiFlashManagementContext,
}

/// Go `TiFlashManagementContext`: the poller's state across rounds.
#[derive(Debug, Default)]
pub struct TiFlashManagementContext {
    /// The latest TiFlash write stores.
    pub tiflash_stores: Vec<pd_http::StoreInfo>,
    pub tikv_stores: Vec<pd_http::StoreInfo>,
    pub poll_counter: u64,
    pub backoff: PollTiFlashBackoffContext,
    /// Tables waiting for a progress update after they became available.
    pub updating_progress_tables: VecDeque<AvailableTableID>,
}

impl TiFlashManagementContext {
    /// Go `NewTiFlashManagementContext`.
    ///
    /// # Errors
    ///
    /// The backoff constants' error, which Go's are not.
    pub fn new() -> Result<Self, String> {
        Ok(Self {
            backoff: PollTiFlashBackoffContext::new(
                POLL_TIFLASH_BACKOFF_MIN_TICK,
                POLL_TIFLASH_BACKOFF_MAX_TICK,
                POLL_TIFLASH_BACKOFF_CAPACITY,
                POLL_TIFLASH_BACKOFF_RATE,
            )?,
            ..Self::default()
        })
    }
}

/// Go `AvailableTableID`: an available table waiting for its progress.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AvailableTableID {
    pub id: i64,
    pub is_partition: bool,
}

/// Go `PollAvailableTableProgress`: refreshes the progress of at most
/// `RefreshProgressMaxTableCount` available tables, dropping each from the
/// queue; a table dropped, truncated or without a replica since, or whose
/// progress fails, just leaves the queue.
pub fn poll_available_table_progress(
    schemas: &tidb_infoschema::SessionExtendedInfoSchema,
    poll_tiflash_context: &mut TiFlashManagementContext,
) {
    let mut poll_max_count = REFRESH_PROGRESS_MAX_TABLE_COUNT;
    tidb_failpoint::inject(
        "github.com/pingcap/tidb/pkg/ddl/PollAvailableTableProgressMaxCount",
        |val| {
            poll_max_count = val.int() as u64;
        },
    );
    let replica_tables = replica_tables(schemas);
    while poll_max_count > 0 {
        let Some(available_table_id) = poll_tiflash_context.updating_progress_tables.pop_front()
        else {
            break;
        };
        poll_max_count -= 1;
        let id = available_table_id.id;
        let Some(table) = replica_tables.iter().find(|table| table.id == id) else {
            tidb_ddl_logutil::ddl_logger().info(
                if available_table_id.is_partition {
                    "get table by partition failed, may be dropped or truncated"
                } else {
                    "get table id failed, may be dropped or truncated"
                },
                &[Field::new(
                    if available_table_id.is_partition {
                        "partitionID"
                    } else {
                        "tableID"
                    },
                    Value::I64(id),
                )],
            );
            continue;
        };
        let cse = &tidb_config::config_tree::config::get_global_config().cse;
        let mut tiflash_progress = 1.0;
        let mut columnar_progress = 1.0;
        if cse.is_tiflash_enabled() {
            match tidb_domain_infosync::tiflash_manager::tiflash_replica_manager()
                .calculate_tiflash_progress(id, table.count, &poll_tiflash_context.tiflash_stores)
            {
                Ok((progress, _)) => tiflash_progress = progress,
                Err(_) => continue,
            }
        }
        if cse.is_columnar_store_enabled() {
            match tidb_domain_infosync::tiflash_manager::calculate_columnar_progress(
                id,
                &poll_tiflash_context.tikv_stores,
            ) {
                Ok(progress) => columnar_progress = progress,
                Err(error) => {
                    tidb_ddl_logutil::ddl_logger().error(
                        "calculate columnar progress failed",
                        &[
                            zap_error(&error),
                            Field::new("tableID", Value::I64(id)),
                            Field::new("IsPartition", Value::Bool(available_table_id.is_partition)),
                        ],
                    );
                    continue;
                }
            }
        }
        tidb_domain_infosync::tiflash_manager::update_tiflash_progress_cache(
            id,
            tiflash_progress.min(columnar_progress),
        );
    }
}

/// Go `TiFlashTick`: a backoff threshold.
pub type TiFlashTick = f64;

/// Go `PollTiFlashBackoffMaxTick`.
pub const POLL_TIFLASH_BACKOFF_MAX_TICK: TiFlashTick = 10.0;
/// Go `PollTiFlashBackoffMinTick`.
pub const POLL_TIFLASH_BACKOFF_MIN_TICK: TiFlashTick = 1.0;
/// Go `PollTiFlashBackoffCapacity`.
pub const POLL_TIFLASH_BACKOFF_CAPACITY: i64 = 1000;
/// Go `PollTiFlashBackoffRate`.
pub const POLL_TIFLASH_BACKOFF_RATE: TiFlashTick = 1.5;

/// Go `PollTiFlashBackoffElement`: `counter` increases every tick; once it
/// reaches `threshold` it resets while `threshold` grows. `total_counter`
/// counts every tick since the element was created.
#[derive(Clone, Debug, PartialEq)]
pub struct PollTiFlashBackoffElement {
    pub counter: i64,
    pub threshold: TiFlashTick,
    pub total_counter: i64,
}

impl PollTiFlashBackoffElement {
    /// Go `NewPollTiFlashBackoffElement`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            counter: 0,
            threshold: POLL_TIFLASH_BACKOFF_MIN_TICK,
            total_counter: 0,
        }
    }

    /// Go `NeedGrow`.
    #[must_use]
    pub fn need_grow(&self) -> bool {
        self.counter >= self.threshold as i64
    }

    /// Go `doGrow`.
    fn do_grow(
        &mut self,
        min_threshold: TiFlashTick,
        max_threshold: TiFlashTick,
        rate: TiFlashTick,
    ) {
        if self.threshold < min_threshold {
            self.threshold = min_threshold;
        }
        if self.threshold * rate > max_threshold {
            self.threshold = max_threshold;
        } else {
            self.threshold *= rate;
        }
        self.counter = 0;
    }

    /// Go `MaybeGrow`.
    fn maybe_grow(
        &mut self,
        min_threshold: TiFlashTick,
        max_threshold: TiFlashTick,
        rate: TiFlashTick,
    ) -> bool {
        if !self.need_grow() {
            return false;
        }
        self.do_grow(min_threshold, max_threshold, rate);
        true
    }
}

impl Default for PollTiFlashBackoffElement {
    fn default() -> Self {
        Self::new()
    }
}

/// Go `PollTiFlashBackoffContext`: every backoff state, at most `capacity`
/// tables.
#[derive(Debug)]
pub struct PollTiFlashBackoffContext {
    pub min_threshold: TiFlashTick,
    pub max_threshold: TiFlashTick,
    pub capacity: i64,
    pub rate: TiFlashTick,
    elements: HashMap<i64, PollTiFlashBackoffElement>,
}

impl PollTiFlashBackoffContext {
    /// Go `NewPollTiFlashBackoffContext`.
    ///
    /// # Errors
    ///
    /// Go's messages for an inverted range, a minimum below one, a negative
    /// capacity or a rate of at most one.
    pub fn new(
        min_threshold: TiFlashTick,
        max_threshold: TiFlashTick,
        capacity: i64,
        rate: TiFlashTick,
    ) -> Result<Self, String> {
        if max_threshold < min_threshold {
            return Err("`maxThreshold` should always be larger than `minThreshold`".to_owned());
        }
        if min_threshold < 1.0 {
            return Err("`minThreshold` should not be less than 1".to_owned());
        }
        if capacity < 0 {
            return Err("negative `capacity`".to_owned());
        }
        if rate <= 1.0 {
            return Err("`rate` should always be larger than 1".to_owned());
        }
        Ok(Self {
            min_threshold,
            max_threshold,
            capacity,
            rate,
            elements: HashMap::new(),
        })
    }

    /// Go `Tick`: whether the threshold grew during this tick, whether `id`
    /// is in the pool, and how many ticks it has counted.
    pub fn tick(&mut self, id: i64) -> (bool, bool, i64) {
        let (min, max, rate) = (self.min_threshold, self.max_threshold, self.rate);
        let Some(e) = self.elements.get_mut(&id) else {
            return (false, false, 0);
        };
        let grew = e.maybe_grow(min, max, rate);
        e.counter += 1;
        e.total_counter += 1;
        (grew, true, e.total_counter)
    }

    /// Go `Remove`.
    pub fn remove(&mut self, id: i64) -> bool {
        self.elements.remove(&id).is_some()
    }

    /// Go `Get`.
    #[must_use]
    pub fn get(&self, id: i64) -> Option<&PollTiFlashBackoffElement> {
        self.elements.get(&id)
    }

    /// Go `Put`: records `id` when there is room.
    pub fn put(&mut self, id: i64) -> bool {
        if self.elements.contains_key(&id) {
            return true;
        }
        if (self.len() as i64) < self.capacity {
            self.elements.insert(id, PollTiFlashBackoffElement::new());
            return true;
        }
        false
    }

    /// Go `Len`.
    #[must_use]
    pub fn len(&self) -> usize {
        self.elements.len()
    }

    /// Whether the pool is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.elements.is_empty()
    }
}

impl Default for PollTiFlashBackoffContext {
    /// Go `NewTiFlashManagementContext`'s backoff.
    fn default() -> Self {
        Self::new(
            POLL_TIFLASH_BACKOFF_MIN_TICK,
            POLL_TIFLASH_BACKOFF_MAX_TICK,
            POLL_TIFLASH_BACKOFF_CAPACITY,
            POLL_TIFLASH_BACKOFF_RATE,
        )
        .expect("Go's backoff constants are valid")
    }
}

struct ReplicaTable {
    id: i64,
    is_partition: bool,
    count: u64,
    labels: Vec<String>,
    available: bool,
    logical_available: bool,
}

fn replica_tables(catalog: &tidb_infoschema::SessionExtendedInfoSchema) -> Vec<ReplicaTable> {
    let mut tables = Vec::new();
    for (_, table_infos) in
        catalog.list_tables_with_special_attribute(|t| t.tiflash_replica.is_some())
    {
        for stored in table_infos {
            let stored = stored.read();
            let Some(replica) = &stored.tiflash_replica else {
                continue;
            };
            let replica = replica.read();
            if replica.count == 0 {
                continue;
            }
            let mut append = |id, is_partition, available| {
                tables.push(ReplicaTable {
                    id,
                    is_partition,
                    count: replica.count,
                    labels: replica.location_labels.iter().cloned().collect(),
                    available,
                    logical_available: replica.available,
                })
            };
            if let Some(partition) = stored.get_partition_info() {
                let partition = partition.read();
                for definitions in [&partition.definitions, &partition.adding_definitions] {
                    definitions.with_visible(|definitions| {
                        for p in definitions {
                            append(p.id, true, replica.is_partition_available(p.id));
                        }
                    });
                }
            } else {
                append(stored.id, false, replica.available);
            }
        }
    }
    tables
}

/// Node-owned worker, stopped and joined before DDL and PD are shut down.
#[must_use = "retain the poller until node shutdown; dropping it stops the worker"]
pub struct TiFlashReplicaPoller {
    stop: mpsc::Sender<()>,
    worker: Option<JoinHandle<()>>,
}

impl TiFlashReplicaPoller {
    fn start(mut poll: impl FnMut() + Send + 'static) -> Self {
        let (stop, stopped) = mpsc::channel();
        let worker = std::thread::Builder::new()
            .name("tiflash-replica-poll".to_owned())
            .spawn(move || {
                // Go `time.After(PollTiFlashInterval)`, read every round.
                while matches!(
                    stopped.recv_timeout(poll_tiflash_interval()),
                    Err(mpsc::RecvTimeoutError::Timeout)
                ) {
                    poll();
                }
            })
            .expect("the TiFlash replica poller starts");
        Self {
            stop,
            worker: Some(worker),
        }
    }

    /// Wakes an idle poller and joins any current pass. Idempotent.
    pub fn shutdown(&mut self) {
        let _ = self.stop.send(());
        // Go runs `PollTiFlashRoutine` without a recover: a panic is the
        // panic hook's report, not a log line.
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

impl Drop for TiFlashReplicaPoller {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl TiFlashReplicaManager {
    /// The poller over the node's catalog and DDL executor.
    pub fn new(
        catalog: Arc<tidb_infoschema_issyncer::catalog_watch::InfoCache>,
        ddl: Arc<dyn TiFlashReplicaControl>,
    ) -> Self {
        Self {
            catalog,
            ddl,
            state: Mutex::new(PollState::default()),
        }
    }

    /// Starts one worker whose returned owner must be retained until node shutdown.
    pub fn spawn(self) -> TiFlashReplicaPoller {
        TiFlashReplicaPoller::start(move || {
            if !self.ddl.is_tiflash_poll_enabled() {
                return;
            }
            if tidb_failpoint::eval(
                "github.com/pingcap/tidb/pkg/ddl/BeforeRefreshTiFlashTickerLoop",
            )
            .is_some()
            {
                return;
            }
            if let Err(error) = self.poll_once() {
                // Go: a `*infosync.MockTiFlashError` is suppressed -- a test
                // without TiFlash set up no MockTiFlash.
                if error != tidb_domain_infosync::tiflash_manager::MOCK_TIFLASH_NOT_ACCESSIBLE {
                    tidb_ddl_logutil::ddl_logger()
                        .warn("refreshTiFlashTicker returns error", &[zap_error(&error)]);
                }
            }
            if tidb_config_kerneltype::is_next_gen() && self.ddl.is_owner() {
                let tick = self
                    .state
                    .lock()
                    .expect("TiFlash poll state")
                    .ctx
                    .poll_counter;
                self.refresh_tiflash_placement_rules(&self.catalog.get_latest(), tick);
            }
        })
    }

    /// Go `infosync.UpdateTiFlashProgressCache`.
    fn record_progress(&self, _state: &mut PollState, id: i64, progress: f64) {
        tidb_domain_infosync::tiflash_manager::update_tiflash_progress_cache(id, progress);
    }

    /// One poll pass: sync placement rules for replica tables, then flip
    /// availability for tables whose learners are all in place.
    fn poll_once(&self) -> Result<(), String> {
        // Go: the TiFlash rule group's config is set until it succeeds once,
        // retried a minute after a failure, owner or not.
        {
            let mut state = self.state.lock().expect("TiFlash poll state");
            let now = std::time::Instant::now();
            if !state.has_set_tiflash_group
                && state
                    .next_set_tiflash_group_time
                    .is_none_or(|next| now >= next)
            {
                match tidb_domain_infosync::tiflash_manager::set_tiflash_group_config() {
                    Ok(()) => state.has_set_tiflash_group = true,
                    Err(error) => {
                        tidb_ddl_logutil::ddl_logger()
                            .warn("SetTiFlashGroupConfig failed", &[zap_error(&error)]);
                        state.next_set_tiflash_group_time = Some(now + Duration::from_secs(60));
                    }
                }
            }
        }
        if !self.ddl.is_owner() {
            tidb_domain_infosync::tiflash_manager::clean_tiflash_progress_cache();
            return Ok(());
        }
        let catalog = self.catalog.get_latest();
        let mut state = self.state.lock().expect("TiFlash poll state");
        if state.ctx.poll_counter % 5 == 0 {
            // Go `updateTiFlashWriteStores`: `infosync.GetTiFlashStoresStat`.
            match tidb_domain_infosync::tiflash_manager::get_tiflash_stores_stat() {
                // Go `updateTiFlashWriteStores`: the TiFlash read nodes are
                // ignored, every other store is a TiKV one.
                Ok(tikv_stats) => {
                    let is_tiflash = tidb_domain_infosync::tiflash_manager::is_tiflash_http_resp;
                    let (tiflash_stores, tikv_stores): (Vec<_>, Vec<_>) = tikv_stats
                        .stores
                        .into_iter()
                        .filter(|store| {
                            !is_tiflash(&store.store) || is_tiflash_write_http_resp(&store.store)
                        })
                        .partition(|store| is_tiflash(&store.store));
                    state.ctx.tiflash_stores = tiflash_stores;
                    state.ctx.tikv_stores = tikv_stores;
                }
                Err(error) => {
                    state.ctx.poll_counter = 0;
                    return Err(error);
                }
            }
        }
        // Go `refreshTiFlashTicker`: a test marks one TiFlash store down.
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/ddl/OneTiFlashStoreDown",
            |_| {
                if let Some(store) = state.ctx.tiflash_stores.first_mut() {
                    store.store.state_name = "Down".to_owned();
                }
            },
        );
        state.ctx.poll_counter += 1;
        let stores = state.ctx.tiflash_stores.clone();
        let tikv_stores = state.ctx.tikv_stores.clone();
        let cse = &tidb_config::config_tree::config::get_global_config().cse;
        let check_tiflash = cse.is_tiflash_enabled();
        let check_columnar = cse.is_columnar_store_enabled();
        // Collect EVERY replica-carrying table first: the rule pass needs the
        // full desired set (available tables keep their rule too), while the
        // progress pass only advances not-yet-available ones.
        let replica_tables = replica_tables(&catalog);
        if stores.is_empty() && replica_tables.is_empty() {
            return Ok(());
        }
        poll_available_table_progress(&catalog, &mut state.ctx);
        // Go `refreshTiFlashTicker`: a test waits while a physical table the
        // poller collected is in neither the table nor the partition map yet.
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/ddl/waitForAddPartition",
            |val| {
                for table in &replica_tables {
                    let latest = self.catalog.get_latest();
                    if latest.table_by_id(table.id).is_none()
                        && latest.find_table_by_partition_id(table.id).is_none()
                    {
                        tidb_ddl_logutil::ddl_logger().info("waitForAddPartition", &[]);
                        std::thread::sleep(Duration::from_secs(val.int() as u64));
                    }
                }
            },
        );
        let refill_pending = state.ctx.updating_progress_tables.is_empty();

        for table in &replica_tables {
            let table_id = table.id;
            let count = table.count;
            let mut available = table.available;
            tidb_failpoint::inject(
                "github.com/pingcap/tidb/pkg/ddl/PollTiFlashReplicaStatusReplacePrevAvailableValue",
                |val| available = val.bool(),
            );
            if available || table.logical_available {
                if refill_pending {
                    state
                        .ctx
                        .updating_progress_tables
                        .push_front(AvailableTableID {
                            id: table_id,
                            is_partition: table.is_partition,
                        });
                }
                continue;
            }
            let (enabled, inqueue, _) = state.ctx.backoff.tick(table_id);
            if inqueue && !enabled {
                tidb_ddl_logutil::ddl_logger().info(
                    "Escape checking available status due to backoff",
                    &[Field::new("tableId", Value::I64(table_id))],
                );
                continue;
            }
            let mut tiflash_progress = 1.0;
            let mut tiflash_avail_progress = 1.0;
            let mut columnar_progress = 1.0;
            if check_tiflash {
                // Collect the replica progress for this table from TiFlash stores.
                match self.progress(table_id, count, &stores) {
                    Ok((avail_progress, progress)) => {
                        tiflash_avail_progress = avail_progress;
                        tiflash_progress = progress;
                    }
                    Err(error) => {
                        tidb_ddl_logutil::ddl_logger().error(
                            "get tiflash sync progress failed",
                            &[
                                zap_error(&error),
                                Field::new("tableID", Value::I64(table_id)),
                            ],
                        );
                        continue;
                    }
                }
            }
            if check_columnar {
                match tidb_domain_infosync::tiflash_manager::calculate_columnar_progress(
                    table_id,
                    &tikv_stores,
                ) {
                    Ok(progress) => columnar_progress = progress,
                    Err(error) => {
                        tidb_ddl_logutil::ddl_logger().error(
                            "calculate columnar progress failed",
                            &[
                                zap_error(&error),
                                Field::new("tableID", Value::I64(table_id)),
                            ],
                        );
                        continue;
                    }
                }
            }
            let full_progress = tiflash_progress.min(columnar_progress);
            let one_replica_progress = tiflash_avail_progress.min(columnar_progress);
            // Go ddl_tiflash_api.go:500: `avail = availProgress >= 1.0`,
            // where availProgress is the ONE-replica progress (every
            // region carries at least one learner peer) bounded by the
            // columnar one.
            let mut available = one_replica_progress >= 1.0;
            tidb_failpoint::inject(
                "github.com/pingcap/tidb/pkg/ddl/PollTiFlashReplicaStatusReplaceCurAvailableValue",
                |val| available = val.bool(),
            );
            self.record_progress(&mut state, table_id, full_progress);
            // Go: keep the table in backoff until all replicas are built.
            if full_progress == 1.0 {
                state.ctx.backoff.remove(table_id);
            } else {
                state.ctx.backoff.put(table_id);
            }
            // Go ddl_tiflash_api.go:505-515.
            let progress_fields = [
                Field::new("tableID", Value::I64(table_id)),
                Field::new("progress", Value::F64(full_progress)),
                Field::new("availProgress", Value::F64(one_replica_progress)),
            ];
            let message = if full_progress != 1.0 {
                if available {
                    "Tiflash replica is available but some Region replicas is being built"
                } else {
                    "Tiflash replica is not available"
                }
            } else {
                "Tiflash replica is available and all Region replicas have been built"
            };
            tidb_ddl_logutil::ddl_logger().info(message, &progress_fields);
            if tidb_failpoint::eval(
                "github.com/pingcap/tidb/pkg/ddl/skipUpdateTableReplicaInfoInLoop",
            )
            .is_some()
            {
                continue;
            }
            // Will call `onUpdateFlashReplicaStatus` to update `TiFlashReplica`.
            if let Err((code, error)) = self.ddl.update_replica_status(table_id, available) {
                let fields = [
                    zap_error(&error),
                    Field::new("tableID", Value::I64(table_id)),
                    Field::new("isPartition", Value::Bool(table.is_partition)),
                ];
                if code == tidb_errno::errcode::ErrNoSuchTable && table.is_partition {
                    // May be due to blocking add partition.
                    tidb_ddl_logutil::ddl_logger().info(
                        "updating TiFlash replica status err, maybe false alarm by blocking add",
                        &fields,
                    );
                } else {
                    tidb_ddl_logutil::ddl_logger()
                        .error("updating TiFlash replica status err", &fields);
                }
            }
        }
        Ok(())
    }

    /// Go `refreshTiFlashPlacementRules`, which only next-gen kernels run:
    /// every `RefreshRulesTick` owner ticks, a replica table one of whose
    /// physical tables PD has no rule for gets a reset replica job.
    fn refresh_tiflash_placement_rules(
        &self,
        catalog: &tidb_infoschema::SessionExtendedInfoSchema,
        tick: u64,
    ) {
        if tick % REFRESH_RULES_TICK != 0 {
            return;
        }
        if !tidb_config::config_tree::config::get_global_config()
            .cse
            .is_tiflash_enabled()
        {
            return;
        }
        let manager = tidb_domain_infosync::tiflash_manager::tiflash_replica_manager();
        let mut fixed = std::collections::HashSet::new();
        for (database, table_infos) in
            catalog.list_tables_with_special_attribute(|t| t.tiflash_replica.is_some())
        {
            for table in table_infos {
                let table = table.read();
                let Some(replica) = table.tiflash_replica.as_ref() else {
                    continue;
                };
                let (count, labels) = {
                    let replica = replica.read();
                    (
                        replica.count,
                        replica
                            .location_labels
                            .iter()
                            .cloned()
                            .collect::<Vec<String>>(),
                    )
                };
                let ids: Vec<i64> = match table.get_partition_info() {
                    Some(partition) => {
                        let partition = partition.read();
                        partition
                            .definitions
                            .snapshot()
                            .iter()
                            .chain(partition.adding_definitions.snapshot().iter())
                            .map(|definition| definition.id)
                            .collect()
                    }
                    None => vec![table.id],
                };
                for id in ids {
                    if fixed.contains(&table.id) {
                        continue;
                    }
                    let rule = match manager.get_placement_rule(id) {
                        Ok(rule) => rule,
                        Err(error) => {
                            tidb_ddl_logutil::ddl_logger()
                                .warn("get placement rule err", &[zap_error(&error)]);
                            continue;
                        }
                    };
                    if rule.id.is_empty() && count > 0 {
                        let fields = [
                            Field::new("tableID", Value::I64(table.id)),
                            Field::new("count", Value::U64(count)),
                        ];
                        match self.ddl.reset_tiflash_replica(
                            database.original(),
                            table.name.original(),
                            count,
                            labels.clone(),
                        ) {
                            Ok(()) => {
                                tidb_ddl_logutil::ddl_logger()
                                    .info("fix tiflash placement rule success", &fields);
                                fixed.insert(table.id);
                            }
                            Err((_, error)) => {
                                let mut fields = fields.to_vec();
                                fields.push(zap_error(&error));
                                tidb_ddl_logutil::ddl_logger()
                                    .warn("fix tiflash placement rule err", &fields);
                            }
                        }
                    }
                }
            }
        }
    }

    /// Go `infosync.CalculateTiFlashProgress`: `(one-replica progress, full
    /// progress)`.
    fn progress(
        &self,
        table_id: i64,
        replica_count: u64,
        stores: &[pd_http::StoreInfo],
    ) -> Result<(f64, f64), String> {
        let (full, one) = tidb_domain_infosync::tiflash_manager::tiflash_replica_manager()
            .calculate_tiflash_progress(table_id, replica_count, stores)?;
        Ok((one, full))
    }
}

impl Drop for TiFlashReplicaManager {
    fn drop(&mut self) {
        tidb_domain_infosync::tiflash_manager::clean_tiflash_progress_cache();
    }
}

/// Go `engine.IsTiFlashWriteHTTPResp`: a TiFlash node under the classic
/// kernel or a TiFlash write node under the next-gen one, never a TiFlash
/// compute node.
fn is_tiflash_write_http_resp(store: &pd_http::MetaStore) -> bool {
    store
        .labels
        .iter()
        .any(|label| label.key == "engine" && label.value == "tiflash")
}

/// zap `zap.Error(err)`.
fn zap_error(error: &str) -> Field {
    Field::new("error", Value::Str(error.to_owned()))
}

#[cfg(test)]
mod tests {
    /// Go `helper.ComputeTiFlashStatus`.
    use tidb_domain_infosync::tiflash_manager::compute_tiflash_status as parse_sync_status;

    /// The poller's PD and TiFlash as Go's `infosync` reaches them: store
    /// discovery from `stores`, the region count from PD over
    /// `pd_http_client`, everything else the no-PD mock manager.
    struct TestManager<F> {
        stores: F,
        pd: tidb_domain_infosync::tiflash_manager::TiFlashReplicaManagerCtx,
        mock: tidb_domain_infosync::tiflash_manager::MockTiFlashReplicaManagerCtx,
    }

    impl<F: Fn() -> Result<pd_http::StoresInfo, String> + Send + Sync>
        tidb_domain_infosync::tiflash_manager::TiFlashReplicaManager for TestManager<F>
    {
        fn set_tiflash_group_config(&self) -> Result<(), String> {
            self.mock.set_tiflash_group_config()
        }
        fn set_placement_rule(&self, rule: &pd_http::Rule) -> Result<(), String> {
            self.mock.set_placement_rule(rule)
        }
        fn set_placement_rule_batch(&self, rules: &[pd_http::Rule]) -> Result<(), String> {
            self.mock.set_placement_rule_batch(rules)
        }
        fn get_placement_rule(&self, table_id: i64) -> Result<pd_http::Rule, String> {
            self.mock.get_placement_rule(table_id)
        }
        fn post_accelerate_schedule_batch(&self, table_ids: &[i64]) -> Result<(), String> {
            self.mock.post_accelerate_schedule_batch(table_ids)
        }
        fn update_tiflash_progress_cache(&self, table_id: i64, progress: f64) {
            self.mock.update_tiflash_progress_cache(table_id, progress);
        }
        fn get_tiflash_progress_from_cache(&self, table_id: i64) -> Option<f64> {
            self.mock.get_tiflash_progress_from_cache(table_id)
        }
        fn delete_tiflash_progress_from_cache(&self, table_id: i64) {
            self.mock.delete_tiflash_progress_from_cache(table_id);
        }
        fn clean_tiflash_progress_cache(&self) {
            self.mock.clean_tiflash_progress_cache();
        }
        fn get_stores_stat(&self) -> Result<pd_http::StoresInfo, String> {
            (self.stores)()
        }
        fn sync_tiflash_table_schema(
            &self,
            table_id: i64,
            stores: &[pd_http::StoreInfo],
        ) -> Result<(), String> {
            self.mock.sync_tiflash_table_schema(table_id, stores)
        }
        fn get_region_count_from_pd(&self, table_id: i64) -> Result<i64, String> {
            self.pd.get_region_count_from_pd(table_id)
        }
    }

    /// A poller over `catalog` and `ddl` whose node installed [`TestManager`].
    fn test_poller(
        catalog: Arc<tidb_infoschema_issyncer::catalog_watch::InfoCache>,
        stores: impl Fn() -> Result<pd_http::StoresInfo, String> + Send + Sync + 'static,
        ddl: Arc<dyn TiFlashReplicaControl>,
        pd_http_client: pd_http::Client,
    ) -> TiFlashReplicaManager {
        tidb_domain_infosync::tiflash_manager::init_tiflash_replica_manager(Some(Arc::new(
            TestManager {
                stores,
                pd: tidb_domain_infosync::tiflash_manager::TiFlashReplicaManagerCtx::new(
                    &pd_http_client,
                    &tidb_pd_client::ClusterSecurity::plaintext(),
                ),
                mock: Default::default(),
            },
        )));
        TiFlashReplicaManager::new(catalog, ddl)
    }
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Mutex;

    #[derive(Default)]
    struct Ddl {
        owner: AtomicBool,
        updates: Mutex<Vec<(i64, bool)>>,
        resets: Mutex<Vec<(String, u64)>>,
    }
    impl TiFlashReplicaControl for Ddl {
        fn is_owner(&self) -> bool {
            self.owner.load(Ordering::SeqCst)
        }
        fn update_replica_status(
            &self,
            table_id: i64,
            available: bool,
        ) -> Result<(), (u16, String)> {
            self.updates.lock().unwrap().push((table_id, available));
            Ok(())
        }
        fn reset_tiflash_replica(
            &self,
            _: &str,
            table: &str,
            count: u64,
            _: Vec<String>,
        ) -> Result<(), (u16, String)> {
            self.resets.lock().unwrap().push((table.to_owned(), count));
            Ok(())
        }
    }

    /// The PD HTTP client over a fake PD at `address` (`host:port`).
    fn pd_http_client(address: &str) -> pd_http::Client {
        tidb_kv::driver::tikv_store::new_pd_http_client_with_mock_service_discovery(
            "test",
            &[format!("http://{address}")],
            Vec::new(),
        )
        .unwrap()
    }

    fn manager(ddl: Arc<Ddl>, calls: Arc<AtomicUsize>) -> TiFlashReplicaManager {
        let catalog = Arc::new(tidb_infoschema_issyncer::catalog_watch::InfoCache::new(
            tidb_infoschema::SessionExtendedInfoSchema::init_with_db_infos(
                vec![],
                Vec::new(),
                Vec::new(),
                1,
            ),
        ));
        test_poller(
            catalog,
            move || {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(pd_http::StoresInfo::default())
            },
            ddl,
            pd_http_client("127.0.0.1:1"),
        )
    }

    #[test]
    fn only_the_current_ddl_owner_polls_and_ownership_can_change() {
        let ddl = Arc::new(Ddl::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let poller = manager(ddl.clone(), calls.clone());
        poller.poll_once().unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "followers must not poll or publish"
        );
        ddl.owner.store(true, Ordering::SeqCst);
        poller.poll_once().unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        ddl.owner.store(false, Ordering::SeqCst);
        poller.poll_once().unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn tiflash_batch_store_discovery_is_retained_for_five_owner_ticks() {
        let ddl = Arc::new(Ddl::default());
        ddl.owner.store(true, Ordering::SeqCst);
        let calls = Arc::new(AtomicUsize::new(0));
        let poller = manager(ddl, calls.clone());
        for tick in 0..11 {
            poller.poll_once().unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), tick / 5 + 1);
        }
    }

    #[test]
    fn tiflash_batch_failed_discovery_retries_without_consuming_a_tick() {
        let ddl = Arc::new(Ddl::default());
        ddl.owner.store(true, Ordering::SeqCst);
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let catalog = replica_catalog(&[]);
        let poller = test_poller(
            catalog,
            move || {
                let attempt = count.fetch_add(1, Ordering::SeqCst);
                if attempt < 2 {
                    Err("PD unavailable".to_owned())
                } else {
                    Ok(pd_http::StoresInfo::default())
                }
            },
            ddl,
            pd_http_client("127.0.0.1:1"),
        );
        assert!(poller.poll_once().is_err());
        assert!(poller.poll_once().is_err());
        for _ in 0..5 {
            poller.poll_once().unwrap();
        }
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        poller.poll_once().unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }

    #[test]
    fn tiflash_batch_backoff_grows_before_increment_with_fractional_thresholds() {
        let mut backoff = PollTiFlashBackoffContext::default();
        assert!(backoff.put(1));
        assert!(!backoff.tick(1).0);
        assert!(backoff.tick(1).0);
        assert_eq!(backoff.get(1).unwrap().threshold, 1.5);
        assert!(backoff.tick(1).0);
        assert_eq!(backoff.get(1).unwrap().threshold, 2.25);
        assert!(!backoff.tick(1).0);
        assert!(backoff.tick(1).0);
        for _ in 0..200 {
            backoff.tick(1);
        }
        assert_eq!(backoff.get(1).unwrap().threshold, 10.0);
        assert_eq!(backoff.get(1).unwrap().total_counter, 205);
    }

    /// Fifty ticks from unchanged Go master backoff source, not a Rust-derived expectation.
    #[test]
    fn tiflash_batch_backoff_matches_go_oracle_trace() {
        let expected = [
            (false, 1.0, 1),
            (true, 1.5, 1),
            (true, 2.25, 1),
            (false, 2.25, 2),
            (true, 3.375, 1),
            (false, 3.375, 2),
            (false, 3.375, 3),
            (true, 5.0625, 1),
            (false, 5.0625, 2),
            (false, 5.0625, 3),
            (false, 5.0625, 4),
            (false, 5.0625, 5),
            (true, 7.59375, 1),
            (false, 7.59375, 2),
            (false, 7.59375, 3),
            (false, 7.59375, 4),
            (false, 7.59375, 5),
            (false, 7.59375, 6),
            (false, 7.59375, 7),
            (true, 10.0, 1),
            (false, 10.0, 2),
            (false, 10.0, 3),
            (false, 10.0, 4),
            (false, 10.0, 5),
            (false, 10.0, 6),
            (false, 10.0, 7),
            (false, 10.0, 8),
            (false, 10.0, 9),
            (false, 10.0, 10),
            (true, 10.0, 1),
            (false, 10.0, 2),
            (false, 10.0, 3),
            (false, 10.0, 4),
            (false, 10.0, 5),
            (false, 10.0, 6),
            (false, 10.0, 7),
            (false, 10.0, 8),
            (false, 10.0, 9),
            (false, 10.0, 10),
            (true, 10.0, 1),
            (false, 10.0, 2),
            (false, 10.0, 3),
            (false, 10.0, 4),
            (false, 10.0, 5),
            (false, 10.0, 6),
            (false, 10.0, 7),
            (false, 10.0, 8),
            (false, 10.0, 9),
            (false, 10.0, 10),
            (true, 10.0, 1),
        ];
        let mut backoff = PollTiFlashBackoffContext::default();
        assert!(backoff.put(1));
        for (index, (grew, threshold, counter)) in expected.into_iter().enumerate() {
            let grew_now = backoff.tick(1).0;
            let entry = backoff.get(1).unwrap();
            assert_eq!(
                (grew_now, entry.threshold, entry.counter),
                (grew, threshold, counter)
            );
            assert_eq!(entry.total_counter, index as i64 + 1);
        }
    }

    #[test]
    fn tiflash_batch_collects_physical_and_adding_partitions() {
        let catalog = replica_catalog(&[(7, false)]);
        let mut image = catalog.get_latest();
        // The image is a copy: edit a copy of the database into its slot
        // rather than through the pointer the published image shares.
        let db_id = image.stored_schemas()[0].read().id;
        Arc::make_mut(&mut image).edit_schema_by_id(db_id, |database| {
            let mut table = database.deprecated_tables.get(0).unwrap().read().clone();
            table.partition = Some(tidb_model::GoShared::new(tidb_model::PartitionInfo {
                enable: true,
                definitions: vec![tidb_model::PartitionDefinition {
                    id: 71,
                    ..Default::default()
                }]
                .into(),
                adding_definitions: vec![tidb_model::PartitionDefinition {
                    id: 72,
                    ..Default::default()
                }]
                .into(),
                ..Default::default()
            }));
            database.deprecated_tables = vec![table].into();
        });
        let tables = replica_tables(&image);
        assert_eq!(
            tables.iter().map(|table| table.id).collect::<Vec<_>>(),
            vec![71, 72]
        );
        let http = HttpFixture::new(successful_response);
        let ddl = Arc::new(Ddl::default());
        ddl.owner.store(true, Ordering::SeqCst);
        let poller = fixture_manager(&http, ddl, &[]);
        poller.catalog.upsert((*image).clone());
        poller.poll_once().unwrap();
        // Go's classic poller sets no rule: the DDL jobs do.
        assert!(!http
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(path, _)| path.contains("/config/rule")));
    }

    #[test]
    fn tiflash_batch_available_progress_refreshes_full_replica_count() {
        let http = HttpFixture::new(successful_response);
        let ddl = Arc::new(Ddl::default());
        ddl.owner.store(true, Ordering::SeqCst);
        let poller = fixture_manager(&http, ddl.clone(), &[(7, true)]);
        poller.poll_once().unwrap();
        assert_eq!(
            tidb_domain_infosync::tiflash_manager::get_tiflash_progress_from_cache(7),
            None
        );
        poller.poll_once().unwrap();
        assert_eq!(
            tidb_domain_infosync::tiflash_manager::get_tiflash_progress_from_cache(7),
            Some(0.5)
        );
        assert!(
            ddl.updates.lock().unwrap().is_empty(),
            "full progress does not revoke usability"
        );
        ddl.owner.store(false, Ordering::SeqCst);
        poller.poll_once().unwrap();
        assert_eq!(
            tidb_domain_infosync::tiflash_manager::get_tiflash_progress_from_cache(7),
            None,
            "Go clears progress on owner loss"
        );
    }

    #[test]
    fn tiflash_batch_http_discovery_and_shared_progress_have_owned_lifetime() {
        let status_address = Arc::new(Mutex::new(String::new()));
        let address = status_address.clone();
        let http = HttpFixture::new(move |path| {
            if path == "/pd/api/v1/stores" {
                (
                    200,
                    serde_json::json!({"stores":[{"store":{
                        "id":1,"state_name":"Up","status_address":*address.lock().unwrap(),
                        "labels":[{"key":"engine","value":"tiflash"}]
                    }}]})
                    .to_string(),
                )
            } else {
                successful_response(path)
            }
        });
        *status_address.lock().unwrap() = http.address.clone();
        let ddl = Arc::new(Ddl::default());
        ddl.owner.store(true, Ordering::SeqCst);
        let poller = {
            tidb_domain_infosync::tiflash_manager::init_tiflash_replica_manager(Some(Arc::new(
                tidb_domain_infosync::tiflash_manager::TiFlashReplicaManagerCtx::new(
                    &pd_http_client(&http.address),
                    &tidb_pd_client::ClusterSecurity::plaintext(),
                ),
            )));
            TiFlashReplicaManager::new(replica_catalog(&[(66661, false)]), ddl)
        };
        poller.poll_once().unwrap();
        assert_eq!(
            tidb_domain_infosync::tiflash_manager::get_tiflash_progress_from_cache(66661),
            Some(0.5)
        );
        poller.poll_once().unwrap();
        assert_eq!(
            http.requests
                .lock()
                .unwrap()
                .iter()
                .filter(|(path, _)| path == "/pd/api/v1/stores")
                .count(),
            1
        );
        drop(poller);
        assert_eq!(
            tidb_domain_infosync::tiflash_manager::get_tiflash_progress_from_cache(66661),
            None
        );
    }

    #[test]
    fn tiflash_batch_offline_status_failures_skip_but_up_failures_abort() {
        let http = HttpFixture::new(|path| {
            if path.starts_with("/tiflash/") {
                (503, "unavailable".to_owned())
            } else {
                successful_response(path)
            }
        });
        let poller = fixture_manager(&http, Arc::new(Ddl::default()), &[]);
        let mut store = http.store();
        assert!(poller.progress(7, 2, &[store.clone()]).is_err());
        store.store.state_name = "Offline".to_owned();
        assert_eq!(poller.progress(7, 2, &[store]).unwrap(), (0.0, 0.0));
    }

    /// Go helper.TestComputeTiFlashStatus: the first line is a count, not a region.
    #[test]
    fn status_response_uses_a_count_then_a_space_separated_region_line() {
        assert!(parse_sync_status("0\n\n").unwrap().is_empty());
        assert_eq!(
            parse_sync_status("2\n1009 1010 \n").unwrap(),
            vec![1009, 1010]
        );
        let regions = (1000..3000)
            .map(|id| id.to_string())
            .collect::<Vec<_>>()
            .join(" ");
        assert_eq!(
            parse_sync_status(&format!("2000\n{regions} \n")).unwrap(),
            (1000..3000).collect::<Vec<_>>()
        );
    }

    struct HttpFixture {
        address: String,
        stop: mpsc::Sender<()>,
        worker: Option<JoinHandle<()>>,
        requests: Arc<Mutex<Vec<(String, String)>>>,
    }

    impl HttpFixture {
        fn new(reply: impl Fn(&str) -> (u16, String) + Send + 'static) -> Self {
            use std::io::{BufRead, Read, Write};
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap().to_string();
            listener.set_nonblocking(true).unwrap();
            let (stop, stopped) = mpsc::channel();
            let requests = Arc::new(Mutex::new(Vec::new()));
            let recorded = requests.clone();
            let worker = std::thread::spawn(move || loop {
                let (mut stream, _) = match listener.accept() {
                    Ok(stream) => stream,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if !matches!(
                            stopped.recv_timeout(Duration::from_millis(5)),
                            Err(mpsc::RecvTimeoutError::Timeout)
                        ) {
                            break;
                        }
                        continue;
                    }
                    Err(error) => panic!("accept: {error}"),
                };
                // An accepted socket inherits the listener's non-blocking
                // mode on BSD/macOS; the request reads below must block.
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut reader = std::io::BufReader::new(&mut stream);
                let mut request = String::new();
                reader.read_line(&mut request).unwrap();
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    assert!(
                        reader.read_line(&mut line).unwrap() > 0,
                        "incomplete HTTP headers"
                    );
                    if line == "\r\n" {
                        break;
                    }
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let path = request.split_whitespace().nth(1).unwrap().to_owned();
                recorded
                    .lock()
                    .unwrap()
                    .push((path.clone(), String::from_utf8(body).unwrap()));
                let (status, body) = reply(&path);
                // Exercise response framing that the removed raw TCP reader could not decode.
                write!(stream, "HTTP/1.1 {status} fixture\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n", body.len()).unwrap();
            });
            Self {
                address,
                stop,
                worker: Some(worker),
                requests,
            }
        }

        fn store(&self) -> pd_http::StoreInfo {
            self.store_of("tiflash")
        }

        fn store_of(&self, engine: &str) -> pd_http::StoreInfo {
            pd_http::StoreInfo {
                store: pd_http::MetaStore {
                    id: 1,
                    status_address: self.address.clone(),
                    state_name: "Up".to_owned(),
                    labels: vec![pd_http::StoreLabel {
                        key: "engine".to_owned(),
                        value: engine.to_owned(),
                    }],
                    ..Default::default()
                },
                ..Default::default()
            }
        }
    }

    impl Drop for HttpFixture {
        fn drop(&mut self) {
            let _ = self.stop.send(());
            self.worker.take().unwrap().join().unwrap();
        }
    }

    fn replica_catalog(
        tables: &[(i64, bool)],
    ) -> Arc<tidb_infoschema_issyncer::catalog_watch::InfoCache> {
        Arc::new(tidb_infoschema_issyncer::catalog_watch::InfoCache::new(
            tidb_infoschema::SessionExtendedInfoSchema::init_with_db_infos(
                vec![tidb_model::GoShared::new(tidb_model::db::DBInfo {
                    deprecated_tables: tables
                        .iter()
                        .map(|&(id, available)| tidb_model::table_info::TableInfo {
                            id,
                            name: tidb_ast::CiString::new(&format!("t{id}")),
                            tiflash_replica: Some(tidb_model::GoShared::new(
                                tidb_model::table::TiFlashReplicaInfo {
                                    count: 2,
                                    available,
                                    ..Default::default()
                                },
                            )),
                            ..Default::default()
                        })
                        .collect::<Vec<_>>()
                        .into(),
                    ..Default::default()
                })],
                Vec::new(),
                Vec::new(),
                1,
            ),
        ))
    }

    fn successful_response(path: &str) -> (u16, String) {
        (
            200,
            if path.starts_with("/pd/api/v1/stats/region?") {
                r#"{"count":2}"#.to_owned()
            } else if path.starts_with("/tiflash/sync-status/") {
                "2\n1009 1010 \n".to_owned()
            } else if path == "/pd/api/v1/config/rule_group/tiflash" {
                "null".to_owned()
            } else {
                "[]".to_owned()
            },
        )
    }

    fn fixture_manager(
        http: &HttpFixture,
        ddl: Arc<Ddl>,
        tables: &[(i64, bool)],
    ) -> TiFlashReplicaManager {
        let store = http.store();
        test_poller(
            replica_catalog(tables),
            move || {
                Ok(pd_http::StoresInfo {
                    count: 1,
                    stores: vec![store.clone()],
                })
            },
            ddl,
            pd_http_client(&http.address),
        )
    }

    /// Go `TiFlashReplicaManagerCtx.SetPlacementRuleBatch`: the group config
    /// first, then one batch of per-table rules, so sibling rules in the
    /// shared "tiflash" group survive.
    #[test]
    fn rule_batches_set_the_group_first_and_keep_sibling_rules() {
        use tidb_domain_infosync::tiflash_manager::{
            make_new_rule, TiFlashReplicaManager, TiFlashReplicaManagerCtx,
        };
        let http = HttpFixture::new(successful_response);
        TiFlashReplicaManagerCtx::new(
            &pd_http_client(&http.address),
            &tidb_pd_client::ClusterSecurity::default(),
        )
        .set_placement_rule_batch(&[make_new_rule(7, 2, &[]), make_new_rule(8, 0, &[])])
        .unwrap();
        let requests = http.requests.lock().unwrap();
        assert!(
            !requests
                .iter()
                .any(|(path, _)| path.contains("placement-rule")),
            "a group bundle replaces sibling table rules"
        );
        let group_index = requests
            .iter()
            .position(|(path, _)| path == "/pd/api/v1/config/rule_group")
            .unwrap();
        let batch_index = requests
            .iter()
            .position(|(path, _)| path == "/pd/api/v1/config/rules/batch")
            .unwrap();
        assert!(group_index < batch_index);
        let group: serde_json::Value = serde_json::from_str(&requests[group_index].1).unwrap();
        // Go `pd.RuleGroup` omits a false `override` (`json:",omitempty"`).
        assert_eq!(group, serde_json::json!({"id": "tiflash", "index": 120}));
        let ops: Vec<serde_json::Value> = serde_json::from_str(&requests[batch_index].1).unwrap();
        assert_eq!(ops.len(), 2);
        assert_eq!(
            (ops[0]["id"].as_str(), ops[0]["action"].as_str()),
            (Some("table-7-r"), Some("add"))
        );
        // A zero-count rule is Go's delete.
        assert_eq!(
            (ops[1]["id"].as_str(), ops[1]["action"].as_str()),
            (Some("table-8-r"), Some("del"))
        );
        for op in ops {
            assert_eq!(op["group_id"], "tiflash");
            assert_eq!(op["index"], 120);
        }
    }

    #[test]
    fn availability_publication_uses_ddl_and_skips_already_available_tables() {
        let http = HttpFixture::new(successful_response);
        let ddl = Arc::new(Ddl::default());
        ddl.owner.store(true, Ordering::SeqCst);
        fixture_manager(&http, ddl.clone(), &[(7, true), (8, false)])
            .poll_once()
            .unwrap();
        assert_eq!(*ddl.updates.lock().unwrap(), vec![(8, true)]);
        assert!(
            !http
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|(path, _)| path.ends_with("/table/7")),
            "the first pass queues available progress for a later tick"
        );
    }

    /// The TiKV status server of the Go probe these columnar tests are
    /// pinned by (`helper.CollectColumnarStatus` and
    /// `infosync.CalculateColumnar{,Index}Progress` over an httptest server).
    fn columnar_response(path: &str) -> (u16, String) {
        let Some(query) = path.strip_prefix("/kvengine/columnar_status?") else {
            return successful_response(path);
        };
        let table_id = query
            .split('&')
            .find_map(|pair| pair.strip_prefix("table_id="))
            .unwrap();
        let (status, body) = match table_id {
            "7" => (200, r#"{"ready":3,"vector-index-ready":1,"total":4}"#),
            "8" => (200, r#"{"ready":4,"vector-index-ready":4,"total":4}"#),
            "9" => (200, "{}"),
            "10" => (503, "busy"),
            "11" => (200, r#"{"ready":-1,"total":4}"#),
            "20" => (
                200,
                r#"{"ready":3,"vector-index-ready":2,"fts-index-ready":1,"total":4}"#,
            ),
            "21" => (
                200,
                r#"{"ready":3,"vector-index-ready":2,"fts-index-ready":0,"total":4}"#,
            ),
            "22" => (200, r#"{"ready":3,"vector-index-ready":2,"total":4}"#),
            _ => (200, "not json"),
        };
        (status, body.to_owned())
    }

    #[test]
    fn the_columnar_progress_is_read_from_the_tikv_status_api_like_go() {
        use tidb_domain_infosync::tiflash_manager::{
            calculate_columnar_index_progress, calculate_columnar_progress,
            collect_columnar_status, ColumnarStatusResp,
        };
        let http = HttpFixture::new(columnar_response);
        let security = tidb_pd_client::ClusterSecurity::default();
        let collect = |table_id, index_id| {
            collect_columnar_status(&security, &http.address, table_id, index_id)
        };
        let status = |ready, vector_index_ready, total| ColumnarStatusResp {
            ready,
            vector_index_ready,
            total,
            ..Default::default()
        };
        assert_eq!(collect(7, None), Ok(status(3, 1, 4)));
        assert_eq!(collect(8, None), Ok(status(4, 4, 4)));
        assert_eq!(collect(9, None), Ok(status(0, 0, 0)));
        assert_eq!(
            collect(10, None),
            Err("TiKV columnar status API returned status 503: busy".to_owned())
        );
        assert_eq!(
            collect(11, None),
            Err("json: cannot unmarshal number -1 into Go struct field ColumnarStatusResp.ready of type uint".to_owned())
        );
        assert!(collect(12, None).is_err());
        assert_eq!(collect(7, Some(3)), Ok(status(3, 1, 4)));
        let paths: Vec<String> = http
            .requests
            .lock()
            .unwrap()
            .drain(..)
            .map(|(path, _)| path)
            .collect();
        assert_eq!(
            paths[0],
            "/kvengine/columnar_status?keyspace_id=4294967295&table_id=7"
        );
        assert_eq!(
            paths[6],
            "/kvengine/columnar_status?keyspace_id=4294967295&table_id=7&index_id=3"
        );

        let store = |state: &str| {
            let mut store = http.store_of("tikv");
            store.store.state_name = state.to_owned();
            store
        };
        let up = [store("Up"), store("Up")];
        assert_eq!(calculate_columnar_progress(7, &up), Ok(0.75));
        assert_eq!(
            calculate_columnar_index_progress(7, 3, tidb_model::ColumnarIndexType::VECTOR, &up),
            Ok(0.25)
        );
        assert_eq!(calculate_columnar_progress(8, &up), Ok(1.0));
        assert_eq!(
            calculate_columnar_index_progress(8, 3, tidb_model::ColumnarIndexType::VECTOR, &up),
            Ok(1.0)
        );
        assert_eq!(calculate_columnar_progress(9, &up), Ok(0.0));
        assert_eq!(
            calculate_columnar_index_progress(9, 3, tidb_model::ColumnarIndexType::VECTOR, &up),
            Ok(0.0)
        );
        assert_eq!(calculate_columnar_progress(7, &[]), Ok(0.0));
        let paths: Vec<String> = http
            .requests
            .lock()
            .unwrap()
            .drain(..)
            .map(|(path, _)| path)
            .collect();
        assert_eq!(paths.len(), 12);
        // Go `TestCollectColumnarStatusFTSIndexReady` (049e0e2ba79): a
        // full-text index reads `fts-index-ready`, which an older TiKV does
        // not report.
        for (table_id, fts_index_ready, has_fts_index_ready) in
            [(20, 1, true), (21, 0, true), (22, 0, false)]
        {
            let got = collect(table_id, Some(11)).unwrap();
            assert_eq!(
                (
                    got.ready,
                    got.vector_index_ready,
                    got.fts_index_ready,
                    got.has_fts_index_ready,
                    got.total
                ),
                (3, 2, fts_index_ready, has_fts_index_ready, 4),
                "{table_id}"
            );
        }
        let fulltext = tidb_model::ColumnarIndexType::FULLTEXT;
        assert_eq!(
            calculate_columnar_index_progress(20, 11, fulltext, &up),
            Ok(0.25)
        );
        assert_eq!(
            calculate_columnar_index_progress(20, 11, tidb_model::ColumnarIndexType::VECTOR, &up),
            Ok(0.5)
        );
        let missing = calculate_columnar_index_progress(22, 11, fulltext, &up).unwrap_err();
        assert!(
            missing.starts_with("fts-index-ready not found in TiKV columnar_status response from"),
            "{missing}"
        );
        http.requests.lock().unwrap().clear();
        assert_eq!(
            paths[2],
            "/kvengine/columnar_status?keyspace_id=4294967295&table_id=7&index_id=3"
        );
        // A failed store is an error unless it is a tombstone.
        assert_eq!(
            calculate_columnar_progress(10, &[store("Tombstone")]),
            Ok(0.0)
        );
        for state in ["Up", "Offline", "Down", "Disconnected"] {
            let failed = Err(format!(
                "Failed to get columnar status from TiKV, store {} is {state}",
                http.address
            ));
            assert_eq!(calculate_columnar_progress(10, &[store(state)]), failed);
            assert_eq!(
                calculate_columnar_index_progress(
                    10,
                    3,
                    tidb_model::ColumnarIndexType::VECTOR,
                    &[store(state)]
                ),
                failed
            );
        }
    }

    /// Go `updateTiFlashWriteStores` and `PollTiFlashReplicaStatus`: the
    /// TiFlash write stores report the TiFlash progress, every non-TiFlash
    /// store the columnar one, each read only under its `cse` store type,
    /// and the table's progress is the smaller of the two.
    #[test]
    fn the_poller_bounds_the_tiflash_progress_by_the_columnar_one_like_go() {
        use tidb_domain_infosync::tiflash_manager::get_tiflash_progress_from_cache;
        let poll = |columnar_store_type: &str| {
            tidb_config::config_tree::config::update_global(|config| {
                config.cse.columnar_store_type = columnar_store_type.to_owned()
            });
            let http = HttpFixture::new(columnar_response);
            let ddl = Arc::new(Ddl::default());
            ddl.owner.store(true, Ordering::SeqCst);
            let stores = vec![
                http.store_of("tiflash"),
                http.store_of("tiflash_compute"),
                http.store_of("tikv"),
            ];
            let poller = test_poller(
                replica_catalog(&[(7, false)]),
                move || {
                    Ok(pd_http::StoresInfo {
                        count: 3,
                        stores: stores.clone(),
                    })
                },
                ddl.clone(),
                pd_http_client(&http.address),
            );
            poller.poll_once().unwrap();
            let asked = |prefix: &str| {
                http.requests
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(path, _)| path.starts_with(prefix))
                    .count()
            };
            let seen = (
                ddl.updates.lock().unwrap().clone(),
                get_tiflash_progress_from_cache(7),
                asked("/tiflash/sync-status/"),
                asked("/kvengine/columnar_status?"),
            );
            drop(poller);
            seen
        };
        // One TiFlash write store holds both regions once of two replicas
        // (0.5, one replica everywhere); the TiKV store is 3/4 ready.
        assert_eq!(poll("tiflash"), (vec![(7, true)], Some(0.5), 1, 0));
        assert_eq!(poll("both"), (vec![(7, false)], Some(0.5), 1, 1));
        assert_eq!(poll("columnar"), (vec![(7, false)], Some(0.75), 0, 1));
        tidb_config::config_tree::config::update_global(|config| {
            config.cse.columnar_store_type = "tiflash".to_owned()
        });
    }

    /// Go `checkColumnarIndexProcessFromTiKV`: the vector-index progress of
    /// the non-TiFlash stores, done once every one is ready.
    #[test]
    fn a_columnar_index_is_done_once_every_tikv_store_built_it_like_go() {
        use tidb_domain_infosync::tiflash_manager::{
            init_tiflash_replica_manager, TiFlashReplicaManager,
        };
        struct Stores(pd_http::StoresInfo);
        impl TiFlashReplicaManager for Stores {
            fn set_tiflash_group_config(&self) -> Result<(), String> {
                Ok(())
            }
            fn set_placement_rule(&self, _: &pd_http::Rule) -> Result<(), String> {
                Ok(())
            }
            fn set_placement_rule_batch(&self, _: &[pd_http::Rule]) -> Result<(), String> {
                Ok(())
            }
            fn post_accelerate_schedule_batch(&self, _: &[i64]) -> Result<(), String> {
                Ok(())
            }
            fn get_placement_rule(&self, _: i64) -> Result<pd_http::Rule, String> {
                Ok(pd_http::Rule::default())
            }
            fn update_tiflash_progress_cache(&self, _: i64, _: f64) {}
            fn get_tiflash_progress_from_cache(&self, _: i64) -> Option<f64> {
                None
            }
            fn delete_tiflash_progress_from_cache(&self, _: i64) {}
            fn clean_tiflash_progress_cache(&self) {}
            fn get_stores_stat(&self) -> Result<pd_http::StoresInfo, String> {
                Ok(self.0.clone())
            }
            fn sync_tiflash_table_schema(
                &self,
                _: i64,
                _: &[pd_http::StoreInfo],
            ) -> Result<(), String> {
                Ok(())
            }
            fn get_region_count_from_pd(&self, _: i64) -> Result<i64, String> {
                Ok(1)
            }
        }
        let http = HttpFixture::new(columnar_response);
        // The TiFlash stores serve no columnar status: asking one fails.
        let mut tiflash = http.store_of("tiflash");
        tiflash.store.status_address = "127.0.0.1:1".to_owned();
        let mut compute = http.store_of("tiflash_compute");
        compute.store.status_address = "127.0.0.1:1".to_owned();
        init_tiflash_replica_manager(Some(Arc::new(Stores(pd_http::StoresInfo {
            count: 3,
            stores: vec![tiflash, http.store_of("tikv"), compute],
        }))));
        use crate::cluster_ddl::add_index::check_columnar_index_process_from_tikv;
        let table = |id: i64| {
            let mut index = tidb_model::IndexInfo::default();
            index.id = 3;
            index.vector_info = Some(Default::default());
            let mut table = tidb_model::TableInfo::default();
            table.id = id;
            table.indices = vec![index].into();
            table
        };
        assert!(check_columnar_index_process_from_tikv(&table(8), 3).unwrap());
        assert!(!check_columnar_index_process_from_tikv(&table(7), 3).unwrap());
        // Go: a non-columnar index is refused before any request.
        assert!(
            check_columnar_index_process_from_tikv(&tidb_model::TableInfo::default(), 3).is_err()
        );
        assert_eq!(
            check_columnar_index_process_from_tikv(&table(10), 3)
                .unwrap_err()
                .to_string(),
            format!(
                "Failed to get columnar status from TiKV, store {} is Up",
                http.address
            )
        );
        assert_eq!(
            http.requests.lock().unwrap()[0].0,
            "/kvengine/columnar_status?keyspace_id=4294967295&table_id=8&index_id=3"
        );
    }

    #[test]
    fn progress_counts_each_store_region_once_and_uses_replica_count() {
        let http = HttpFixture::new(|path| {
            if path.starts_with("/tiflash/") {
                (200, "3\n1009 1009 1010\n".to_owned())
            } else {
                successful_response(path)
            }
        });
        let poller = fixture_manager(&http, Arc::new(Ddl::default()), &[]);
        assert_eq!(poller.progress(7, 2, &[http.store()]).unwrap(), (1.0, 0.5));
        assert_eq!(
            poller
                .progress(7, 1, &[http.store(), http.store()])
                .unwrap(),
            (1.0, 1.0)
        );
        // Go's stats API consumes escaped binary memcomparable keys, not raw-key hex.
        let requests = http.requests.lock().unwrap();
        assert!(requests[0].0.contains("%FF"));
        assert!(requests[0].0.ends_with("&count"));
    }

    /// Points the global logger at a fresh file and returns the file.
    fn capture_log(name: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!(
            "tidb-{name}-{}-{}.log",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut file = tidb_logutil::new_file_log_config(300);
        file.filename = path.to_string_lossy().into_owned();
        let config = tidb_logutil::new_log_config("info", "text", "", "", file, false);
        tidb_logutil::init_logger(&config).unwrap();
        path
    }

    /// Go `ComputeTiFlashStatus` warns on a count mismatch and keeps the IDs.
    #[test]
    fn sync_status_count_mismatch_logs_go_warning() {
        let path = capture_log("tiflash-sync-status");
        assert_eq!(
            parse_sync_status("3\n1009 1010\n").unwrap(),
            vec![1009, 1010]
        );
        let content = std::fs::read_to_string(&path).unwrap();
        assert!(
            content.ends_with("[\"ComputeTiFlashStatus count check failed\"] [claim=3] [real=2]\n"),
            "{content}"
        );
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn sync_status_uses_the_body_even_for_a_non_ok_http_status_like_go() {
        // helper.CollectTiFlashStatusWithCtx always passes the body to
        // ComputeTiFlashStatus; it does not add an HTTP status-code policy.
        let http = HttpFixture::new(|path| {
            if path.starts_with("/tiflash/") {
                (503, "2\n1009 1010\n".to_owned())
            } else {
                successful_response(path)
            }
        });
        let poller = fixture_manager(&http, Arc::new(Ddl::default()), &[]);
        assert_eq!(poller.progress(7, 2, &[http.store()]).unwrap(), (1.0, 0.5),);
    }

    #[test]
    fn up_store_errors_prevent_availability_publication() {
        let http = HttpFixture::new(|path| {
            if path.starts_with("/tiflash/") {
                (503, "unavailable".to_owned())
            } else {
                successful_response(path)
            }
        });
        let poller = fixture_manager(&http, Arc::new(Ddl::default()), &[]);
        assert!(poller.progress(7, 2, &[http.store()]).is_err());
    }

    #[test]
    fn shutdown_wakes_an_idle_worker_and_releases_its_capabilities() {
        let capability = Arc::new(());
        let retained = Arc::downgrade(&capability);
        set_poll_tiflash_interval(Duration::from_secs(3600));
        let mut poller = TiFlashReplicaPoller::start(move || {
            let _ = &capability;
            panic!("an idle worker must be stopped before its interval");
        });
        let started = std::time::Instant::now();
        poller.shutdown();
        poller.shutdown();
        assert!(started.elapsed() < Duration::from_secs(2));
        assert!(retained.upgrade().is_none());
    }

    #[test]
    fn shutdown_joins_the_current_pass_before_releasing_its_capabilities() {
        let (started, running) = mpsc::channel();
        let (release, blocked) = mpsc::channel();
        let (finished, done) = mpsc::channel();
        let capability = Arc::new(());
        let retained = Arc::downgrade(&capability);
        set_poll_tiflash_interval(Duration::from_millis(1));
        let mut poller = TiFlashReplicaPoller::start(move || {
            let _ = &capability;
            started.send(()).unwrap();
            blocked.recv_timeout(Duration::from_secs(5)).unwrap();
        });
        running.recv_timeout(Duration::from_secs(5)).unwrap();
        // Queue shutdown while the pass is blocked; the next pass must not run.
        poller.stop.send(()).unwrap();
        let joining = std::thread::spawn(move || {
            poller.shutdown();
            finished.send(()).unwrap();
        });
        assert!(done.try_recv().is_err());
        assert!(retained.upgrade().is_some());
        release.send(()).unwrap();
        done.recv_timeout(Duration::from_secs(5)).unwrap();
        joining.join().unwrap();
        assert!(retained.upgrade().is_none());
        assert!(running.try_recv().is_err());
    }

    #[test]
    fn status_rejects_malformed_or_incomplete_reports_but_tolerates_count_mismatch() {
        for body in [
            "",
            "0\n",
            "2\n1 2",
            "x\n1\n",
            " 1\n1\n",
            "1\ninvalid\n",
            "1\n9223372036854775808\n",
        ] {
            assert!(parse_sync_status(body).is_err(), "accepted {body:?}");
        }
        assert_eq!(parse_sync_status("99\n1 2\nignored\n").unwrap(), vec![1, 2]);
        assert_eq!(
            parse_sync_status("\t2\r\n\t+1 -2 \t\r\n").unwrap(),
            vec![1, -2]
        );
    }

    /// Go `SetTiFlashGroupConfig` under `SetPlacementRule`: a group already
    /// at the TiFlash index needs no write, and a refused group write stops
    /// the rule.
    #[test]
    fn existing_group_priority_needs_no_write_and_failure_prevents_rule_updates() {
        use tidb_domain_infosync::tiflash_manager::{
            make_new_rule, TiFlashReplicaManager, TiFlashReplicaManagerCtx,
        };
        let http = HttpFixture::new(|path| {
            if path == "/pd/api/v1/config/rule_group/tiflash" {
                (
                    200,
                    r#"{"id":"tiflash","index":120,"override":false}"#.to_owned(),
                )
            } else {
                successful_response(path)
            }
        });
        TiFlashReplicaManagerCtx::new(
            &pd_http_client(&http.address),
            &tidb_pd_client::ClusterSecurity::default(),
        )
        .set_placement_rule(&make_new_rule(7, 2, &[]))
        .unwrap();
        let requests = http.requests.lock().unwrap().clone();
        assert!(!requests
            .iter()
            .any(|(path, _)| path == "/pd/api/v1/config/rule_group"));
        assert!(requests
            .iter()
            .any(|(path, _)| path == "/pd/api/v1/config/rule"));

        let http = HttpFixture::new(|path| {
            if path == "/pd/api/v1/config/rule_group" {
                (503, "failed".to_owned())
            } else {
                successful_response(path)
            }
        });
        assert!(TiFlashReplicaManagerCtx::new(
            &pd_http_client(&http.address),
            &tidb_pd_client::ClusterSecurity::default()
        )
        .set_placement_rule(&make_new_rule(7, 2, &[]))
        .is_err());
        assert!(!http
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(path, _)| path == "/pd/api/v1/config/rule"));
    }

    /// Go `refreshTiFlashPlacementRules`: every tenth tick, one reset job
    /// per replica table that PD lost a rule for; a table PD still has a rule
    /// for, a zero-count table and a failed lookup are left alone.
    #[test]
    fn missing_tiflash_rules_are_repaired_by_a_reset_replica_job() {
        use tidb_domain_infosync::tiflash_manager::{
            init_tiflash_replica_manager, make_new_rule, TiFlashReplicaManager,
        };
        struct Rules;
        impl TiFlashReplicaManager for Rules {
            fn set_tiflash_group_config(&self) -> Result<(), String> {
                Ok(())
            }
            fn set_placement_rule(&self, _: &pd_http::Rule) -> Result<(), String> {
                Ok(())
            }
            fn set_placement_rule_batch(&self, _: &[pd_http::Rule]) -> Result<(), String> {
                Ok(())
            }
            fn post_accelerate_schedule_batch(&self, _: &[i64]) -> Result<(), String> {
                Ok(())
            }
            fn get_placement_rule(&self, table_id: i64) -> Result<pd_http::Rule, String> {
                match table_id {
                    7 => Ok(pd_http::Rule::default()),
                    8 => Ok(make_new_rule(8, 2, &[])),
                    _ => Err("PD unreachable".to_owned()),
                }
            }
            fn update_tiflash_progress_cache(&self, _: i64, _: f64) {}
            fn get_tiflash_progress_from_cache(&self, _: i64) -> Option<f64> {
                None
            }
            fn delete_tiflash_progress_from_cache(&self, _: i64) {}
            fn clean_tiflash_progress_cache(&self) {}
            fn get_stores_stat(&self) -> Result<pd_http::StoresInfo, String> {
                Ok(pd_http::StoresInfo::default())
            }
            fn sync_tiflash_table_schema(
                &self,
                _: i64,
                _: &[pd_http::StoreInfo],
            ) -> Result<(), String> {
                Ok(())
            }
            fn get_region_count_from_pd(&self, _: i64) -> Result<i64, String> {
                Ok(1)
            }
        }
        let http = HttpFixture::new(successful_response);
        let ddl = Arc::new(Ddl::default());
        let manager = fixture_manager(&http, ddl.clone(), &[(7, false), (8, false), (9, false)]);
        init_tiflash_replica_manager(Some(Arc::new(Rules)));
        let catalog = manager.catalog.get_latest();
        manager.refresh_tiflash_placement_rules(&catalog, 3);
        assert!(
            ddl.resets.lock().unwrap().is_empty(),
            "only every tenth tick"
        );
        manager.refresh_tiflash_placement_rules(&catalog, 10);
        // Table 7's rule is missing; 8 has one; 9's lookup failed.
        assert_eq!(*ddl.resets.lock().unwrap(), [("t7".to_owned(), 2)]);
    }
}
