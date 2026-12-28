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

//! Acknowledging loaded schema versions to a Go DDL owner.
//!
//! A node registered under `/tidb/server/info/<id>` is IN the owner's wait
//! set: Go's `WaitVersionSynced` (`pkg/ddl/schemaver/syncer.go`) holds every
//! DDL job until each registered node PUTs
//! `/tidb/ddl/all_schema_by_job_versions/<jobID>/<id>` at the job's schema
//! version. A node that registers but never acks therefore blocks EVERY DDL
//! issued through a Go tidb-server on the shared cluster — receipted by the
//! sysbench ladder's Go-control `CREATE DATABASE` hanging while the owner
//! logged this node's id as "someone is not synced", once per second.
//!
//! This module is Go's non-owner loop (`MDLCheckLoop` +
//! `refreshMDLCheckTableInfo`, `pkg/infoschema/issyncer/syncer.go`) reduced
//! to this node's shape: after the catalog reloader publishes version `V`,
//! read `mysql.tidb_mdl_info`, and for each job whose version is at most `V`
//! — and whose OLD schema no live local statement or transaction still uses
//! — report through `tidb-schemaver::Syncer`. The "still uses" gate is
//! [`SchemaPinRegistry`]: Go
//! removes a job from the ack set while a session on an older schema touches
//! the job's tables (`CheckOldRunningTxn`).

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use std::time::{Duration, Instant};

use tidb_infoschema_issyncer::catalog_watch::{
    CatalogReloadStats, CatalogReloadStatsSource, CatalogReloadWaker, InfoCache,
};
use tidb_ddl_systable::MinJobIdRefresher;
use tidb_infoschema_issyncer::mdl_info_load::{refresh_mdl_check_table_info, MdlJob};
use tidb_infoschema_isvalidator::{SchemaValidator, Validator as _};
use tidb_pd_client::EtcdClient;
use tidb_schemaver::etcd_syncer::new_etcd_syncer;
use tidb_goruntime::chan::RecvTimeoutError;
use tidb_schemaver::{Context as SchemaVersionContext, Recv, Syncer as SchemaVersionSyncer, WatchResponse};

/// The tables live local work still reads at older schema versions.
///
/// Go's shape, ported from `RemoveLockDDLJobs`
/// (`pkg/sessionctx/variable/session.go:3935-3962`) and the recording in
/// `pkg/planner/core/preprocess.go:2243-2270`: each open transaction carries
/// a map `table id -> the domain schema version at the table's FIRST use in
/// this transaction` (`GetRelatedTableForMDL`), and a DDL job is blocked iff
/// some live map holds one of the job's tables at a version below the
/// job's. The map lives exactly as long as the transaction
/// (`TransactionContext.Cleanup` drops it, `session.go:451`).
///
/// Go records tables while the planner resolves them, including base tables
/// behind views. This registry only blocks jobs for concrete table IDs; an
/// unresolved name has no table ID and must not become an all-table pin.
///
/// Each connection's state is a [`ConnPinSlot`] behind its own lock: every
/// statement of every connection holds, records and releases, and one
/// registry-wide mutex made all of them take the same lock (0.3% of CPU at
/// 256 threads on the testbed, most in its contended paths). The registry
/// maps a connection to its slot (weakly: the slot lives while the
/// connection's sink or a hold keeps it) for `hold` and for DDL's
/// [`Self::blocker`] scan.
#[derive(Debug, Default)]
pub struct SchemaPinRegistry {
    /// Read by every statement (its connection's slot), written as connections come and go.
    conns: tidb_goruntime::sync::ShardedRwLock<HashMap<u64, std::sync::Weak<ConnPinSlot>>>,
}

/// One connection's live work.
#[derive(Debug, Default)]
struct ConnPins {
    /// Nesting count: a statement inside an explicit transaction holds too.
    count: u32,
    /// The catalog version of the OUTERMOST live hold.
    version: i64,
    /// Go `GetRelatedTableForMDL`: table id -> version at first use.
    tables: HashMap<i64, i64, foldhash::fast::RandomState>,
    /// Go `TransactionContext.skippedMDLTables` (fd418040e3b): table IDs
    /// whose MDL lock the transaction skipped -> whether a read-only access
    /// skipped it.
    skipped: HashMap<i64, bool, foldhash::fast::RandomState>,
}

/// One connection's pins, under a lock of its own ([`SchemaPinRegistry`]).
/// With no live hold (`count == 0`) it holds nothing: the maps die with the
/// transaction (Go `TransactionContext.Cleanup`, `session.go:451`), and a
/// record with no live hold is dropped, as Go has no map to store into.
#[derive(Debug, Default)]
pub struct ConnPinSlot {
    pins: Mutex<ConnPins>,
}

impl ConnPinSlot {
    fn lock(&self) -> tidb_goruntime::sync::MutexGuard<'_, ConnPins> {
        self.pins.lock().expect("schema pin slot poisoned")
    }

    fn hold(&self, version: i64) {
        let mut entry = self.lock();
        if entry.count == 0 {
            entry.version = version;
        } else {
            // Nested holds keep the OLDER bound: an explicit transaction's
            // pin must not be masked by a statement re-pinning after a
            // rebuild that cannot have happened while it was open.
            entry.version = entry.version.min(version);
        }
        entry.count += 1;
    }

    fn release(&self) {
        let mut entry = self.lock();
        entry.count = entry.count.saturating_sub(1);
        if entry.count == 0 {
            // Go `TransactionContext.Cleanup` (`session.go:451`): the
            // related-table map dies with the transaction. Emptied in
            // place: the next transaction fills the same tables again.
            entry.tables.clear();
            entry.skipped.clear();
        }
    }

    /// Go `GetRelatedTableForMDL().Load(tableID)`.
    #[must_use]
    pub fn table_use(&self, table_id: i64) -> Option<i64> {
        let entry = self.lock();
        if entry.count == 0 {
            return None;
        }
        entry.tables.get(&table_id).copied()
    }

    /// The version the table was first bound at. An unbound table is stored
    /// at 0 first, as Go does before it reads the latest schema: "We need to
    /// write 0 to the map to block the txn", or a DDL this node acknowledges
    /// between that read and the store would miss it.
    pub fn reserve_table_use(&self, table_id: i64) -> Option<i64> {
        let mut entry = self.lock();
        if entry.count == 0 {
            return None;
        }
        let version = *entry.tables.entry(table_id).or_insert(0);
        (version != 0).then_some(version)
    }

    /// Go `GetRelatedTableForMDL().Delete(tableID)`: the table's use failed.
    pub fn forget_table_use(&self, table_id: i64) {
        self.lock().tables.remove(&table_id);
    }

    /// Go `preprocess.go:2270`'s store: first use wins over all but a
    /// reservation ([`Self::reserve_table_use`]).
    pub fn record_table_use(&self, table_id: i64, version: i64) {
        let mut entry = self.lock();
        if entry.count > 0 {
            let used = entry.tables.entry(table_id).or_insert(version);
            if *used == 0 {
                *used = version;
            }
        }
    }

    /// Go `SessionVars.RecordSkippedMDL`: a read-only skip is sticky.
    pub fn record_skipped_mdl(&self, table_id: i64, read_only: bool) {
        let mut entry = self.lock();
        if entry.count > 0 {
            let skipped = entry.skipped.entry(table_id).or_insert(false);
            *skipped = *skipped || read_only;
        }
    }

    /// Go `GetSkippedMDLTableIDs` for this connection's live transaction.
    #[must_use]
    pub fn skipped_mdl_tables(&self) -> Vec<(i64, bool)> {
        let entry = self.lock();
        if entry.count == 0 {
            return Vec::new();
        }
        let mut skipped: Vec<(i64, bool)> = entry.skipped.iter().map(|(id, read_only)| (*id, *read_only)).collect();
        skipped.sort_unstable();
        skipped
    }

    /// The job's table this connection uses at a version below the job's.
    fn blocking_table(&self, job_version: i64, job_table_ids: &[i64]) -> Option<i64> {
        let entry = self.lock();
        if entry.count == 0 {
            return None;
        }
        job_table_ids
            .iter()
            .copied()
            .find(|table| entry.tables.get(table).is_some_and(|&used| used < job_version))
    }
}

impl SchemaPinRegistry {
    /// The connection's slot, registered on its first use. A connection's
    /// sink keeps it for the connection's life ([`Self::connection`] is how
    /// it gets it), so its records never touch the registry's map.
    pub fn connection(&self, connection_id: u64) -> Arc<ConnPinSlot> {
        if let Some(slot) = self.existing(connection_id) {
            return slot;
        }
        let mut conns = self.conns.write().expect("schema pin registry poisoned");
        if let Some(slot) = conns.get(&connection_id).and_then(std::sync::Weak::upgrade) {
            return slot;
        }
        conns.retain(|_, slot| slot.strong_count() > 0);
        let slot = Arc::new(ConnPinSlot::default());
        conns.insert(connection_id, Arc::downgrade(&slot));
        slot
    }

    fn existing(&self, connection_id: u64) -> Option<Arc<ConnPinSlot>> {
        self.conns
            .read()
            .expect("schema pin registry poisoned")
            .get(&connection_id)
            .and_then(std::sync::Weak::upgrade)
    }

    /// Registers one unit of live work at `version`; released by dropping
    /// the guard.
    pub fn hold(self: &Arc<Self>, connection_id: u64, version: i64) -> SchemaPinGuard {
        SchemaPinGuard::hold(&self.connection(connection_id), version)
    }

    /// Go `GetRelatedTableForMDL().Load(tableID)`: the version this
    /// connection's live statement or transaction first bound the table at.
    #[must_use]
    pub fn table_use(&self, connection_id: u64, table_id: i64) -> Option<i64> {
        self.existing(connection_id)?.table_use(table_id)
    }

    /// Go `preprocess.go:2270`'s store: the table was bound at `version`;
    /// first use wins, exactly as Go only stores on a `Load` miss.
    pub fn record_table_use(&self, connection_id: u64, table_id: i64, version: i64) {
        if let Some(slot) = self.existing(connection_id) {
            slot.record_table_use(table_id, version);
        }
    }

    /// Go `SessionVars.RecordSkippedMDL` (fd418040e3b): the connection's live
    /// transaction skipped MDL on `table_id`; a read-only skip is sticky.
    pub fn record_skipped_mdl(&self, connection_id: u64, table_id: i64, read_only: bool) {
        if let Some(slot) = self.existing(connection_id) {
            slot.record_skipped_mdl(table_id, read_only);
        }
    }

    /// Go `GetSkippedMDLTableIDs` with each ID's read-only marker
    /// (`HasReadOnlySkippedMDL`): the tables the connection's live
    /// transaction skipped MDL on.
    #[must_use]
    pub fn skipped_mdl_tables(&self, connection_id: u64) -> Vec<(i64, bool)> {
        self.existing(connection_id).map(|slot| slot.skipped_mdl_tables()).unwrap_or_default()
    }

    /// Go `RemoveLockDDLJobs`'s per-session test, over every live
    /// connection: the connection that used one of the job's tables at a
    /// version below the job's, and that table.
    #[must_use]
    pub fn blocker(&self, job_version: i64, job_table_ids: &[i64]) -> Option<(u64, i64)> {
        let slots: Vec<(u64, Arc<ConnPinSlot>)> = self
            .conns
            .read()
            .expect("schema pin registry poisoned")
            .iter()
            .filter_map(|(&connection, slot)| Some((connection, slot.upgrade()?)))
            .collect();
        slots
            .iter()
            .find_map(|(connection, slot)| Some((*connection, slot.blocking_table(job_version, job_table_ids)?)))
    }
}

/// One held pin; dropping it releases the hold, disconnects included.
#[derive(Debug)]
pub struct SchemaPinGuard {
    slot: Arc<ConnPinSlot>,
}

impl SchemaPinGuard {
    /// Registers one unit of live work at `version` in `slot`, a connection's
    /// own ([`SchemaPinRegistry::connection`]): a connection that keeps its
    /// slot pins each statement without a lookup in the node-wide registry.
    #[must_use]
    pub fn hold(slot: &Arc<ConnPinSlot>, version: i64) -> Self {
        slot.hold(version);
        Self { slot: Arc::clone(slot) }
    }
}

impl Drop for SchemaPinGuard {
    fn drop(&mut self) {
        self.slot.release();
    }
}

/// Which jobs are due an acknowledgement this pass.
///
/// Pure so the whole MDL decision is testable without etcd or TiKV. `acked`
/// is Go's `jobCache`: the versions already written, so an ack is sent once
/// per (job, version). `blocked` hears of each job a connection holds back,
/// with that connection and the table.
fn acks_due(
    loaded_version: i64,
    pins: &SchemaPinRegistry,
    jobs: &[MdlJob],
    acked: &BTreeMap<i64, i64>,
    mut blocked: impl FnMut(&MdlJob, u64, i64),
) -> Vec<MdlJob> {
    jobs.iter()
        .filter(|job| {
            // Go reads `... where version <= domainSchemaVer`: a job whose
            // version this node has not loaded yet cannot be acknowledged.
            job.version <= loaded_version
                // Go `RemoveLockDDLJobs`: live work that used one of the
                // job's tables on an older schema holds the job back.
                // A zero table id is Go's sentinel for a schema-level DDL
                // job (for example CREATE DATABASE). It has no table lock
                // conflict.
                && (job.table_ids.iter().all(|&table_id| table_id == 0)
                    || match pins.blocker(job.version, &job.table_ids) {
                        Some((connection_id, table_id)) => {
                            blocked(job, connection_id, table_id);
                            false
                        }
                        None => true,
                    })
                // Go's `jobCache`: one ack per (job, version).
                && acked.get(&job.job_id).is_none_or(|&sent| sent < job.version)
        })
        .cloned()
        .collect()
}

/// Go `RemoveLockDDLJobs`'s line for a transaction that holds a job back.
/// "Only long-running transactions are logged at Info level, otherwise a
/// steady stream of short transactions (for example TTL delete batches) would
/// keep logging for as long as the DDL waits."
fn log_blocking_transaction(catalog: &InfoCache, print_log: bool, job: &MdlJob, connection_id: u64, table_id: i64) {
    use tidb_log::{Field, Value};
    let logger = tidb_logutil::bg_logger();
    let transaction = catalog
        .coordinator()
        .map(|coordinator| coordinator.connection_transaction(connection_id))
        .unwrap_or_default();
    let began = Duration::from_millis(tikv_client::oracle::extract_physical(transaction.start_ts).unsigned_abs());
    let elapsed_time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .saturating_sub(began);
    let fields = [
        Field::new("table ID", Value::I64(table_id)),
        Field::new("jobID", Value::I64(job.job_id)),
        Field::new("connection ID", Value::U64(connection_id)),
        Field::new("internal", Value::Bool(transaction.internal)),
        Field::string("requestSource", &transaction.request_source),
        Field::new("startTS", Value::U64(transaction.start_ts)),
        Field::duration("elapsed time", elapsed_time),
    ];
    if print_log && elapsed_time > Duration::from_secs(60) {
        logger.info("old running transaction block DDL", &fields);
    } else {
        logger.debug("old running transaction block DDL", &fields);
    }
}

/// Go `mdlCheckLookDuration` (`pkg/infoschema/issyncer/syncer.go`): the
/// tick of `MDLCheckLoop`, which acknowledges every job whose tables no
/// session still uses at an older version. The owner's `WaitVersionSynced`
/// waits on that acknowledgement from every registered node before the
/// job's next step, so the tick bounds how long every DDL in the cluster
/// waits on this node; a tick of `schema_lease / 2` (22.5 s at the default
/// lease) made each step of every other node's DDL wait up to that long.
///
/// Go's `init`: "In test we can set duration lower to make test faster."
#[must_use]
pub fn mdl_check_look_duration() -> Duration {
    Duration::from_millis(if tidb_intest::in_test() { 2 } else { 50 })
}

/// Go refreshes `tidb_mdl_info` after a schema reload. An empty or stale
/// snapshot result can race the owner's MDL row write, so retry that read at
/// a bounded cadence.
const EMPTY_MDL_RETRY: Duration = Duration::from_secs(1);

/// The background acknowledger; dropping it stops the thread.
pub struct SchemaSyncAck {
    stop: Arc<AtomicBool>,
    thread: Option<tidb_goruntime::proc::JoinHandle<()>>,
    global_watch_thread: Option<tidb_goruntime::proc::JoinHandle<()>>,
    syncer_context: SchemaVersionContext,
    /// Go `cancel` of `syncer_context` (`context.WithCancel`).
    syncer_cancel: tidb_gocontext::CancelFunc,
    syncer_thread: Option<tidb_goruntime::proc::JoinHandle<()>>,
    syncer: Arc<dyn SchemaVersionSyncer>,
}

impl SchemaSyncAck {
    /// Starts the ack loop.
    ///
    /// `tick` is Go's `MDLCheckLoop` cadence ([`mdl_check_look_duration`];
    /// a caller may only slow it down); each tick costs an atomic load, and
    /// the loop only touches TiKV when the loaded version moved or an ack is
    /// still owed. Session, watch, monotonic-write, and owner-wait behavior
    /// comes from the shared `tidb-schemaver` package implementation.
    pub fn spawn(
        catalog: Arc<InfoCache>,
        sessions: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
        pins: Arc<SchemaPinRegistry>,
        min_job_id_refresher: Arc<MinJobIdRefresher>,
        etcd: Option<Arc<EtcdClient>>,
        ddl_id: String,
        server_info: Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>,
        schema_validator: Arc<SchemaValidator>,
        reload_waker: CatalogReloadWaker,
        reload_stats: CatalogReloadStatsSource,
        tick: Duration,
    ) -> Result<Self, String> {
        Self::initialize(etcd, ddl_id, server_info)?.start(
            catalog, sessions, pins, min_job_id_refresher, schema_validator,
            reload_waker, reload_stats, tick,
        )
    }

    /// Go `createSessionManager`: initialize the schema lease before loading metadata.
    pub fn initialize(
        etcd: Option<Arc<EtcdClient>>,
        ddl_id: String,
        server_info: Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>,
    ) -> Result<Self, String> {
        // Go `NewDomain`: the etcd syncer when the store has etcd, else
        // `NewMemSyncer`; `mdlCheckLoop` runs over either.
        let syncer: Arc<dyn SchemaVersionSyncer> = match etcd {
            Some(etcd) => {
                let etcd_ops = Arc::new(crate::etcd_ops::EtcdClientOps::new(etcd));
                Arc::new(new_etcd_syncer(etcd_ops, &ddl_id))
            }
            None => Arc::new(tidb_schemaver::mem_syncer::MemSyncer::new()),
        };
        syncer.set_server_info_syncer(Arc::new(move || {
            server_info
                .get_all_server_info()
                .map(|servers| servers.into_values().collect())
        }));
        let (syncer_context, syncer_cancel) = SchemaVersionContext::with_cancel(&SchemaVersionContext::background());
        if let Err(error) = syncer.init(&syncer_context) {
            syncer.close();
            return Err(error);
        }
        Ok(Self {
            stop: Arc::new(AtomicBool::new(false)), thread: None,
            global_watch_thread: None, syncer_context, syncer_cancel, syncer_thread: None, syncer,
        })
    }

    /// Go `SyncLoop` / `MDLCheckLoop`: start only after initial reload succeeds.
    pub fn start(
        mut self,
        catalog: Arc<InfoCache>,
        sessions: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
        pins: Arc<SchemaPinRegistry>,
        min_job_id_refresher: Arc<MinJobIdRefresher>,
        schema_validator: Arc<SchemaValidator>,
        reload_waker: CatalogReloadWaker,
        reload_stats: CatalogReloadStatsSource,
        tick: Duration,
    ) -> Result<Self, String> {
        let syncer = self.syncer.clone();
        let syncer_context = self.syncer_context.clone();
        let syncer_cancel = self.syncer_cancel.clone();
        let syncer_thread =
            match tidb_worker_stack::sql_worker_thread("schema-version-mirror").spawn({
                let syncer = Arc::clone(&syncer);
                let context = syncer_context.clone();
                move || syncer.sync_job_schema_ver_loop(&context)
            }) {
                Ok(thread) => thread,
                Err(error) => {
                    syncer_cancel.cancel();
                    return Err(error.to_string());
                }
            };

        // Go's SyncLoop reloads immediately on GlobalVersionCh. Keep the
        // lease/2 reloader as the correctness backstop, but consume the
        // schema-version watch and nudge it for the same prompt path.
        let stop = Arc::new(AtomicBool::new(false));
        let global_watch_stop = Arc::clone(&stop);
        let global_watch_syncer = Arc::clone(&syncer);
        let global_watch_context = syncer_context.clone();
        let global_watch_waker = reload_waker.clone();
        let global_watch_thread = match tidb_worker_stack::sql_worker_thread(
            "schema-global-reload-watch",
        )
        .spawn(move || {
            run_global_version_watch_loop(
                global_watch_syncer.as_ref(),
                &global_watch_context,
                &global_watch_waker,
                &global_watch_stop,
            );
        }) {
            Ok(thread) => thread,
            Err(error) => {
                stop.store(true, Ordering::SeqCst);
                syncer_cancel.cancel();
                let _ = syncer_thread.join();
                return Err(error.to_string());
            }
        };

        let stop_seen = Arc::clone(&stop);
        let tick = tick.max(mdl_check_look_duration());
        let ack_syncer = Arc::clone(&syncer);
        let ack_context = syncer_context.clone();
        let thread = match tidb_worker_stack::sql_worker_thread("schema-sync-ack").spawn(move || {
            run_ack_loop(
                &catalog,
                &pins,
                &min_job_id_refresher,
                ack_syncer.as_ref(),
                &ack_context,
                &schema_validator,
                &reload_waker,
                &reload_stats,
                sessions.as_ref(),
                tick,
                &stop_seen,
            );
        }) {
            Ok(thread) => thread,
            Err(error) => {
                syncer_cancel.cancel();
                stop.store(true, Ordering::SeqCst);
                let _ = global_watch_thread.join();
                let _ = syncer_thread.join();
                return Err(error.to_string());
            }
        };
        self.stop = stop;
        self.thread = Some(thread);
        self.global_watch_thread = Some(global_watch_thread);
        self.syncer_thread = Some(syncer_thread);
        Ok(self)
    }

    /// The package-parity schema-version syncer shared with the DDL owner.
    pub fn syncer(&self) -> Arc<dyn SchemaVersionSyncer> {
        Arc::clone(&self.syncer)
    }
}

impl SchemaSyncAck {
    /// Go `SessionManager.close`: join workers before removing server registration.
    pub fn stop_workers(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.syncer_cancel.cancel();
        if let Some(thread) = self.global_watch_thread.take() {
            let _ = thread.join();
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        if let Some(thread) = self.syncer_thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for SchemaSyncAck {
    fn drop(&mut self) {
        self.stop_workers();
        self.syncer.close();
    }
}

/// Forwards Go's `GlobalVersionCh` events to the catalog reload waker.
fn run_global_version_watch_loop(
    syncer: &dyn SchemaVersionSyncer,
    context: &SchemaVersionContext,
    reload_waker: &CatalogReloadWaker,
    stop: &AtomicBool,
) {
    while !stop.load(Ordering::SeqCst) {
        let wait = Duration::from_millis(50);
        // The channel is taken again each time: a rewatch replaces it.
        let Some(global_version_ch) = syncer.global_version_ch() else {
            tidb_goruntime::proc::sleep(wait);
            continue;
        };
        handle_global_version_recv(
            global_version_ch.recv_timeout(wait),
            syncer,
            context,
            reload_waker,
        );
    }
}

fn handle_global_version_recv(
    recv: Result<WatchResponse, RecvTimeoutError>,
    syncer: &dyn SchemaVersionSyncer,
    context: &SchemaVersionContext,
    reload_waker: &CatalogReloadWaker,
) {
    match recv {
        Ok(_) => reload_waker.nudge(),
        Err(RecvTimeoutError::Timeout) => {}
        Err(RecvTimeoutError::Disconnected) => {
            // Go's SyncLoop handles the watch result before rebuilding a
            // closed channel: every close is a reload request, even when
            // the replacement watch cannot replay the event that caused
            // the close.
            reload_waker.nudge();
            tidb_logutil::bg_logger().warn("reload schema in loop, schema syncer need rewatch", &[]);
            syncer.watch_global_schema_ver(context);
        }
    }
}

#[allow(clippy::too_many_arguments)]
/// Go `refreshMDLCheckTableInfo`'s session: a fresh system session (Go
/// `sysSessionPool.Get` and a `rollback` to make sure it is new), its
/// statements under `kv.InternalTxnMeta`.
fn refresh_mdl_check_table_info_on(
    sessions: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    min_job_id: i64,
) -> Result<Vec<MdlJob>, String> {
    let session = sessions.open_sql_session().map_err(|error| error.to_string())?;
    let ctx = tikv_client::util::with_internal_source_type(
        &tikv_client::trace::TraceContext::new(),
        tidb_kv::INTERNAL_TXN_META,
    );
    let mut execute = |sql: &str| {
        tidb_sqlexec::exec_sql(&ctx, session.session().get_sql_executor(), sql, &[])
            .map_err(|error| error.to_string())
    };
    execute("rollback")?;
    refresh_mdl_check_table_info(&mut execute, catalog, min_job_id)
}

fn run_ack_loop(
    catalog: &InfoCache,
    pins: &SchemaPinRegistry,
    min_job_id_refresher: &MinJobIdRefresher,
    syncer: &dyn SchemaVersionSyncer,
    syncer_context: &SchemaVersionContext,
    validator: &SchemaValidator,
    reload_waker: &CatalogReloadWaker,
    reload_stats: &CatalogReloadStatsSource,
    sessions: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    tick: Duration,
    stop: &AtomicBool,
) {
    // Go's `jobCache`: (job id -> version already acknowledged).
    let mut acked: BTreeMap<i64, i64> = BTreeMap::new();
    // Keep rows loaded by the schema-reload path. MDL checks run every tick,
    // but Go does not rescan the system table for every check.
    let mut mdl_jobs: Vec<MdlJob> = Vec::new();
    let mut scanned_version: Option<i64> = None;
    let mut next_mdl_scan = Instant::now();
    let mut retry_mdl_scan = false;
    let mut last_reload_pass: Option<u64> = None;
    let mut reported_loaded_version: Option<(bool, i64)> = None;
    // Go `Server.printMDLLogTime`.
    let mut print_mdl_log_time = Instant::now();
    while !stop.load(Ordering::SeqCst) {
        // Go `SyncLoop`'s `<-syncer.Done()` arm (`issyncer/syncer.go:327-353`):
        // the etcd session that registered this node is gone, so the owner
        // no longer waits for it and may already have published versions it
        // never acknowledged. Until the node re-registers and reloads, no
        // transaction may commit.
        if matches!(
            syncer.done().recv_timeout(Duration::ZERO),
            Recv::Item(()) | Recv::Closed
        ) {
            if !recover_schema_syncer(
                syncer,
                syncer_context,
                validator,
                reload_waker,
                reload_stats,
                catalog,
                stop,
            ) {
                return;
            }
            continue;
        }
        // The passes this iteration has seen: one that ends after this read
        // wakes the wait below.
        let observed_passes = reload_waker.passes();
        let loaded = catalog.get_latest().schema_meta_version();
        let reload_pass = reload_stats().passes;
        let mdl_enabled = tidb_vardef::is_mdl_enabled(tidb_config_kerneltype::is_next_gen());

        // Go's domain reload path reports every newly loaded version with
        // job id zero. The etcd syncer turns this into the leased self-key
        // update only when MDL is disabled; with MDL enabled it is a no-op.
        if reported_loaded_version != Some((mdl_enabled, loaded)) {
            match syncer.update_self_version(syncer_context, 0, loaded) {
                Ok(()) => reported_loaded_version = Some((mdl_enabled, loaded)),
                // Go `issyncer.Syncer.Reload`.
                Err(error) => tidb_logutil::bg_logger().info(
                    "update self version failed",
                    &[
                        tidb_log::Field::new(
                            "oldSchemaVersion",
                            tidb_log::Value::I64(
                                reported_loaded_version.map_or(0, |(_, version)| version),
                            ),
                        ),
                        tidb_log::Field::new("neededSchemaVersion", tidb_log::Value::I64(loaded)),
                        crate::worker::zap_error(error),
                    ],
                ),
            }
        }

        if mdl_enabled {
            if should_refresh_mdl_jobs(
                scanned_version,
                loaded,
                mdl_jobs.is_empty(),
                Instant::now(),
                next_mdl_scan,
                retry_mdl_scan,
                reload_pass,
                last_reload_pass,
            ) {
                let min_job_id = min_job_id_refresher.get_curr_min_job_id();
                let latest = catalog.get_latest();
                match refresh_mdl_check_table_info_on(sessions, &latest, min_job_id) {
                    Ok(mut jobs) => {
                        jobs.retain(|job| {
                            !tidb_infoschema_issyncer::cross_ks::skip_mdl_check(
                                catalog.is_cross_ks(),
                                &job.table_ids,
                                &latest,
                                catalog.is_legacy_next_gen(),
                            )
                        });
                        scanned_version = Some(loaded);
                        last_reload_pass = Some(reload_pass);
                        // A schema watch can win the race with the
                        // transaction that publishes tidb_mdl_info.  Go's
                        // SQL refresh replaces its map on every reload; a
                        // Rust snapshot that returns only older rows must
                        // arm `retry_mdl_scan` too, otherwise non-empty stale
                        // `jobs` skips `next_mdl_scan` until the next
                        // `schema_lease / 2` reload pass.
                        (retry_mdl_scan, next_mdl_scan) =
                            schedule_next_mdl_scan(loaded, &jobs, Instant::now());
                        mdl_jobs = jobs;
                        // The owner deletes a finished job's row; forgetting
                        // its cache entry keeps the cache from growing.
                        acked.retain(|job_id, _| mdl_jobs.iter().any(|job| job.job_id == *job_id));
                    }
                    Err(error) => {
                        last_reload_pass = Some(reload_pass);
                        retry_mdl_scan = true;
                        next_mdl_scan = Instant::now() + EMPTY_MDL_RETRY;
                        // Go `refreshMDLCheckTableInfo`.
                        tidb_logutil::bg_logger().warn(
                            "get mdl info from tidb_mdl_info failed",
                            &[crate::worker::zap_error(error)],
                        );
                    }
                }
            }

            // Re-evaluate pins every tick, but use cached rows. This is the
            // Go MDLCheckLoop split between refreshMDLCheckTableInfo and
            // CheckOldRunningTxn.
            let print_log = print_mdl_log_time.elapsed() > Duration::from_secs(10);
            if print_log {
                print_mdl_log_time = Instant::now();
            }
            let due = acks_due(loaded, pins, &mdl_jobs, &acked, |job, connection_id, table_id| {
                log_blocking_transaction(catalog, print_log, job, connection_id, table_id);
            });
            for job in due {
                // Go `MDLCheckLoop`'s lines around each self-version ack.
                let ack_fields = [
                    tidb_log::Field::new("jobID", tidb_log::Value::I64(job.job_id)),
                    tidb_log::Field::new("version", tidb_log::Value::I64(job.version)),
                ];
                tidb_logutil::bg_logger()
                    .info("mdl gets lock, update self version to owner", &ack_fields);
                match syncer.update_self_version(syncer_context, job.job_id, job.version) {
                    Ok(()) => {
                        acked.insert(job.job_id, job.version);
                    }
                    Err(error) => {
                        let mut fields = ack_fields.to_vec();
                        fields.push(crate::worker::zap_error(error));
                        tidb_logutil::bg_logger().warn(
                            "mdl gets lock, update self version to owner failed",
                            &fields,
                        );
                    }
                }
            }
        } else {
            // Do not carry MDL rows across a runtime mode switch. The Go
            // non-MDL path reports only the leased self-version.
            mdl_jobs.clear();
            acked.clear();
            scanned_version = None;
            next_mdl_scan = Instant::now();
            retry_mdl_scan = false;
            last_reload_pass = None;
        }

        // Go `MDLCheckLoop`: the next tick or the reload loop's
        // `mdlCheckCh`, whichever comes first, so a schema version a reload
        // just loaded is acknowledged at once. Waits in slices so a shutdown
        // never waits a whole tick.
        let deadline = Instant::now() + tick;
        while !stop.load(Ordering::SeqCst) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            if reload_waker.wait_for_reload_pass_since(observed_passes, remaining.min(Duration::from_millis(50))) {
                break;
            }
        }
    }
}

fn should_refresh_mdl_jobs(
    scanned_version: Option<i64>,
    loaded_version: i64,
    jobs_empty: bool,
    now: Instant,
    next_retry: Instant,
    retry_mdl_scan: bool,
    reload_pass: u64,
    last_reload_pass: Option<u64>,
) -> bool {
    scanned_version != Some(loaded_version)
        || reload_pass != last_reload_pass.unwrap_or_default()
        || now >= next_retry && (jobs_empty || retry_mdl_scan)
}

/// After an MDL scan at `loaded_version`: whether to scan again soon (the
/// scan saw no job of that version yet) and when the next scan is due.
fn schedule_next_mdl_scan(loaded_version: i64, jobs: &[MdlJob], now: Instant) -> (bool, Instant) {
    let retry = should_retry_mdl_scan(loaded_version, jobs);
    let next = if retry { now + EMPTY_MDL_RETRY } else { now + Duration::from_secs(3600) };
    (retry, next)
}

fn should_retry_mdl_scan(loaded_version: i64, jobs: &[MdlJob]) -> bool {
    jobs.is_empty() || !jobs.iter().any(|job| job.version == loaded_version)
}

/// How long one requested reload pass is given before it is asked for again.
const MUST_RELOAD_PASS_WAIT: Duration = Duration::from_secs(5);

/// Go `SyncLoop`'s recovery after `<-syncer.Done()`
/// (`issyncer/syncer.go:327-353`): stop the validator, restart the syncer
/// until it takes (`mustRestartSyncer`, one second apart), reload until it
/// succeeds (`mustReload`), then restart the validator at the reloaded
/// version so a transaction still holding an older one is refused at commit.
/// `false` means the node is stopping.
fn recover_schema_syncer(
    syncer: &dyn SchemaVersionSyncer,
    syncer_context: &SchemaVersionContext,
    validator: &SchemaValidator,
    reload_waker: &CatalogReloadWaker,
    reload_stats: &CatalogReloadStatsSource,
    catalog: &InfoCache,
    stop: &AtomicBool,
) -> bool {
    let logger = tidb_logutil::bg_logger();
    logger.info("reload schema in loop, schema syncer need restart", &[]);
    validator.stop();
    loop {
        if stop.load(Ordering::SeqCst) {
            return false;
        }
        match syncer.restart(syncer_context) {
            Ok(()) => break,
            Err(error) => {
                logger.error(
                    "restart the schema syncer failed",
                    &[crate::worker::zap_error(error)],
                );
                sleep_sliced(Duration::from_secs(1), stop);
            }
        }
    }
    if !must_reload(reload_waker, reload_stats, stop) {
        return false;
    }
    let version = catalog.get_latest().schema_meta_version();
    validator.restart(version);
    logger.info("schema syncer restarted", &[]);
    true
}

/// Go `mustReload` (`issyncer/syncer.go:385-401`) against the reload thread:
/// ask for a pass and wait for one to succeed; a pass that fails is asked
/// for again 200 ms later, until one succeeds or the node stops.
fn must_reload(
    reload_waker: &CatalogReloadWaker,
    reload_stats: &CatalogReloadStatsSource,
    stop: &AtomicBool,
) -> bool {
    loop {
        if stop.load(Ordering::SeqCst) {
            return false;
        }
        let before = reload_stats();
        reload_waker.nudge();
        let deadline = Instant::now() + MUST_RELOAD_PASS_WAIT;
        loop {
            if stop.load(Ordering::SeqCst) {
                return false;
            }
            let now = reload_stats();
            if successful_passes(&now) > successful_passes(&before) {
                return true;
            }
            if now.failures > before.failures || Instant::now() >= deadline {
                break;
            }
            tidb_goruntime::proc::sleep(Duration::from_millis(20));
        }
        sleep_sliced(Duration::from_millis(200), stop);
    }
}

const fn successful_passes(stats: &CatalogReloadStats) -> u64 {
    stats.passes.saturating_sub(stats.failures)
}

/// A sleep in small slices so a shutdown never waits it out.
fn sleep_sliced(total: Duration, stop: &AtomicBool) {
    let mut remaining = total;
    while !stop.load(Ordering::SeqCst) && !remaining.is_zero() {
        let slice = remaining.min(Duration::from_millis(50));
        tidb_goruntime::proc::sleep(slice);
        remaining = remaining.saturating_sub(slice);
    }
}

#[cfg(test)]
mod tests {
    /// A connection's pins live in its own slot: records with no live hold
    /// are dropped (Go has no map then), the maps die with the last hold,
    /// DDL's scan sees every live slot, and a slot no one keeps leaves the
    /// registry.
    #[test]
    fn a_connections_pins_live_in_its_own_slot() {
        let registry = std::sync::Arc::new(super::SchemaPinRegistry::default());
        let slot = registry.connection(7);
        slot.record_table_use(100, 5);
        assert_eq!(slot.table_use(100), None, "no live hold: nothing recorded");
        let statement = registry.hold(7, 5);
        slot.record_table_use(100, 5);
        slot.record_table_use(100, 9);
        assert_eq!(registry.table_use(7, 100), Some(5), "first use wins, seen through the registry too");
        assert!(registry.blocker(6, &[100]).is_some());
        assert!(registry.blocker(5, &[100]).is_none());
        assert!(registry.blocker(6, &[101]).is_none());
        // Another connection's hold with no tables blocks nothing.
        let other = registry.hold(8, 3);
        assert!(registry.blocker(6, &[101]).is_none());
        drop(statement);
        assert_eq!(slot.table_use(100), None, "the map dies with the last hold");
        assert!(registry.blocker(6, &[100]).is_none());
        drop(other);
        drop(slot);
        let _ = registry.connection(9);
        assert!(registry.conns.read().unwrap().get(&7).is_none(), "an unkept slot left the registry");
    }

    use super::*;
    use tidb_infoschema_issyncer::catalog_watch::{CatalogReloadPass, Syncer};
    use tidb_infoschema::SessionExtendedInfoSchema;
    use tidb_schemaver::mem_syncer::MemSyncer;

    #[test]
    fn global_version_event_nudges_catalog_reloader() {
        let syncer = Arc::new(MemSyncer::new());
        let (context, cancel) = SchemaVersionContext::with_cancel(&SchemaVersionContext::background());
        syncer.init(&context).unwrap();
        let catalog = Arc::new(InfoCache::new(SessionExtendedInfoSchema::init_with_db_infos(
            Vec::new(),
            Vec::new(),
            Vec::new(),
            7,
        )));
        let reloader = Syncer::spawn(
            catalog,
            Duration::from_secs(3600),
            Box::new(|_| Ok(CatalogReloadPass::Unchanged)),
        )
        .expect("reloader");
        let stop = Arc::new(AtomicBool::new(false));
        let watcher_stop = Arc::clone(&stop);
        let watcher_syncer: Arc<dyn SchemaVersionSyncer> = syncer.clone();
        let watcher_context = context.clone();
        let watcher = std::thread::spawn({
            let waker = reloader.waker();
            move || {
                run_global_version_watch_loop(
                    watcher_syncer.as_ref(),
                    &watcher_context,
                    &waker,
                    &watcher_stop,
                );
            }
        });

        syncer.owner_update_global_version(&context, 8).unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        while reloader.stats().nudged == 0 && Instant::now() < deadline {
            tidb_goruntime::proc::sleep(Duration::from_millis(5));
        }
        assert_eq!(reloader.stats().nudged, 1);

        stop.store(true, Ordering::SeqCst);
        cancel.cancel();
        watcher.join().unwrap();
    }

    #[test]
    fn closed_global_version_watch_nudges_before_rewatch() {
        let syncer = Arc::new(MemSyncer::new());
        let context = SchemaVersionContext::background();
        syncer.init(&context).unwrap();
        let catalog = Arc::new(InfoCache::new(SessionExtendedInfoSchema::init_with_db_infos(
            Vec::new(),
            Vec::new(),
            Vec::new(),
            7,
        )));
        let reloader = Syncer::spawn(
            catalog,
            Duration::from_secs(3600),
            Box::new(|_| Ok(CatalogReloadPass::Unchanged)),
        )
        .expect("reloader");
        let closed = {
            let (sender, receiver) = tidb_goruntime::chan::unbounded();
            drop(sender);
            tidb_schemaver::WatchChan::from(receiver)
        };
        let waker = reloader.waker();

        // A closed etcd watch is the path that previously only re-established
        // the channel, leaving the catalog on the lease/2 fallback.
        handle_global_version_recv(
            closed.recv_timeout(Duration::ZERO),
            syncer.as_ref(),
            &context,
            &waker,
        );
        let deadline = Instant::now() + Duration::from_secs(1);
        while reloader.stats().nudged == 0 && Instant::now() < deadline {
            tidb_goruntime::proc::sleep(Duration::from_millis(5));
        }
        assert_eq!(reloader.stats().nudged, 1);
    }

    /// Go `mustReload`: a reload that fails is asked for again until one
    /// succeeds -- here the pass fails twice before it answers.
    #[test]
    fn must_reload_waits_out_failed_passes_until_one_succeeds() {
        let catalog = Arc::new(InfoCache::new(SessionExtendedInfoSchema::init_with_db_infos(
            Vec::new(),
            Vec::new(),
            Vec::new(),
            7,
        )));
        let mut failures_left = 2;
        let reloader = Syncer::spawn(
            catalog,
            Duration::from_secs(3600),
            Box::new(move |_| {
                if failures_left > 0 {
                    failures_left -= 1;
                    Err("store unreachable".to_owned())
                } else {
                    Ok(CatalogReloadPass::Unchanged)
                }
            }),
        )
        .expect("reloader");
        let stop = AtomicBool::new(false);
        assert!(must_reload(
            &reloader.waker(),
            &reloader.stats_source(),
            &stop
        ));
        let stats = reloader.stats();
        assert_eq!(stats.failures, 2);
        assert!(stats.unchanged >= 1);
    }

    /// A node that is stopping gives up instead of waiting forever.
    #[test]
    fn must_reload_gives_up_when_the_node_stops() {
        let catalog = Arc::new(InfoCache::new(SessionExtendedInfoSchema::init_with_db_infos(
            Vec::new(),
            Vec::new(),
            Vec::new(),
            7,
        )));
        let reloader = Syncer::spawn(
            catalog,
            Duration::from_secs(3600),
            Box::new(|_| Err("store unreachable".to_owned())),
        )
        .expect("reloader");
        let stop = AtomicBool::new(true);
        assert!(!must_reload(
            &reloader.waker(),
            &reloader.stats_source(),
            &stop
        ));
    }

    #[test]
    fn mdl_job_refresh_matches_go_reload_and_empty_retry_cadence() {
        let now = Instant::now();
        assert!(should_refresh_mdl_jobs(
            None,
            7,
            true,
            now,
            now + Duration::from_secs(10),
            false,
            0,
            None,
        ));
        assert!(!should_refresh_mdl_jobs(
            Some(7),
            7,
            false,
            now,
            now,
            false,
            0,
            Some(0),
        ));
        assert!(!should_refresh_mdl_jobs(
            Some(7),
            7,
            true,
            now,
            now + Duration::from_secs(1),
            false,
            0,
            Some(0),
        ));
        assert!(should_refresh_mdl_jobs(
            Some(7),
            7,
            true,
            now + Duration::from_secs(1),
            now,
            false,
            0,
            Some(0),
        ));
        assert!(should_refresh_mdl_jobs(
            Some(7),
            8,
            false,
            now,
            now + Duration::from_secs(10),
            false,
            0,
            Some(0),
        ));
        assert!(should_refresh_mdl_jobs(
            Some(7),
            7,
            false,
            now,
            now + Duration::from_secs(10),
            false,
            1,
            Some(0),
        ));
        assert!(should_retry_mdl_scan(8, &[]));
        assert!(should_retry_mdl_scan(
            8,
            &[MdlJob {
                job_id: 7,
                version: 7,
                table_ids: vec![0],
            }]
        ));
        assert!(!should_retry_mdl_scan(
            8,
            &[MdlJob {
                job_id: 8,
                version: 8,
                table_ids: vec![0],
            }]
        ));
    }

    #[test]
    fn disabled_mdl_reports_loaded_schema_without_replaying_job_versions() {
        // Go `IsMDLEnabled` answers true on the NextGen kernel whatever was set.
        if tidb_config_kerneltype::is_next_gen() {
            return;
        }
        if crate::isolate_process_globals() {
            return;
        }
        use tidb_schemaver::{AllServerInfo, Context, DoneCh, SyncSummary, WatchChan};
        struct Reporter {
            inner: tidb_schemaver::mem_syncer::MemSyncer,
            reports: Mutex<Vec<(i64, i64)>>,
            stop: AtomicBool,
        }
        impl SchemaVersionSyncer for Reporter {
            fn init(&self, ctx: &Context) -> Result<(), String> {
                self.inner.init(ctx)
            }
            fn update_self_version(
                &self,
                _: &Context,
                job: i64,
                version: i64,
            ) -> Result<(), String> {
                self.reports.lock().unwrap().push((job, version));
                self.stop.store(true, Ordering::SeqCst);
                Ok(())
            }
            fn done(&self) -> DoneCh {
                self.inner.done()
            }
            fn owner_update_global_version(&self, _: &Context, _: i64) -> Result<(), String> {
                unreachable!()
            }
            fn global_version_ch(&self) -> Option<WatchChan> {
                unreachable!()
            }
            fn watch_global_schema_ver(&self, _: &Context) {
                unreachable!()
            }
            fn restart(&self, _: &Context) -> Result<(), String> {
                unreachable!()
            }
            fn wait_version_synced(
                &self,
                _: &Context,
                _: i64,
                _: i64,
                _: bool,
            ) -> Result<SyncSummary, String> {
                unreachable!()
            }
            fn sync_job_schema_ver_loop(&self, _: &Context) {
                unreachable!()
            }
            fn set_server_info_syncer(&self, _: AllServerInfo) {
                unreachable!()
            }
            fn close(&self) {}
        }
        let (_pd, opener) = crate::embedded_store::in_process_write_stack().unwrap();
        let timeout = Duration::from_secs(5);
        tidb_session::bootstrap_publish::publish_bootstrap(&opener, timeout).unwrap();
        tidb_vardef::set_enable_mdl(false);
        let mut loaded =
            tidb_infoschema_issyncer::real_tikv_catalog::load_catalog_from_cluster(&opener, timeout).unwrap();
        // Go's syncer reads `mysql.tidb_mdl_info` on a system session.
        let sessions = tidb_session::ddl_session_pool::NodeDdlSessionPool::for_store(
            opener.clone(),
            timeout,
            Arc::new(tidb_table::table_from_meta::LocalTableAutoIds::default()),
            true,
            Duration::from_millis(500),
        )
        .unwrap();
        // Go `registerMDLInfo`'s statement, from an earlier owner.
        use tidb_ddl_build::session_pool::DdlSessionPool as _;
        sessions
            .exec_restricted_sql(
                "replace into mysql.tidb_mdl_info (job_id, version, table_ids, owner_id) values (700, 1, '0', 'old-owner')",
            )
            .unwrap();
        loaded.set_schema_meta_version(5);
        let catalog = Arc::new(InfoCache::new(loaded));
        let reloader = Syncer::spawn(
            catalog.clone(),
            Duration::from_secs(3600),
            Box::new(|_| Ok(CatalogReloadPass::Unchanged)),
        )
        .unwrap();
        let reporter = Reporter {
            inner: Default::default(),
            reports: Mutex::new(Vec::new()),
            stop: AtomicBool::new(false),
        };
        let context = Context::background();
        reporter.init(&context).unwrap();
        run_ack_loop(
            &catalog,
            &SchemaPinRegistry::default(),
            &MinJobIdRefresher::new(),
            &reporter,
            &context,
            &SchemaValidator::new(Duration::from_secs(45)),
            &reloader.waker(),
            &reloader.stats_source(),
            sessions.as_ref(),
            Duration::ZERO,
            &reporter.stop,
        );
        assert_eq!(
            *reporter.reports.lock().unwrap(),
            vec![(0, 5)],
            "an old MDL row must not overwrite the loaded self version"
        );
    }

    /// Go `MDLCheckLoop` waits on `<-s.mdlCheckCh` beside its ticker, and
    /// `SyncLoop` sends on it after every reload pass: a schema version a
    /// reload loaded is acknowledged at once, not at the next tick. Here the
    /// tick is 30 s, so only that wakeup can report the new version in time.
    #[test]
    fn a_reload_pass_wakes_the_ack_loop_before_its_tick() {
        if crate::isolate_process_globals() {
            return;
        }
        use tidb_schemaver::{AllServerInfo, Context, DoneCh, SyncSummary, WatchChan};
        struct Reporter {
            inner: tidb_schemaver::mem_syncer::MemSyncer,
            reports: Mutex<Vec<(i64, i64)>>,
        }
        impl SchemaVersionSyncer for Reporter {
            fn init(&self, ctx: &Context) -> Result<(), String> {
                self.inner.init(ctx)
            }
            fn update_self_version(&self, _: &Context, job: i64, version: i64) -> Result<(), String> {
                self.reports.lock().unwrap().push((job, version));
                Ok(())
            }
            fn done(&self) -> DoneCh {
                self.inner.done()
            }
            fn owner_update_global_version(&self, _: &Context, _: i64) -> Result<(), String> {
                unreachable!()
            }
            fn global_version_ch(&self) -> Option<WatchChan> {
                unreachable!()
            }
            fn watch_global_schema_ver(&self, _: &Context) {
                unreachable!()
            }
            fn restart(&self, _: &Context) -> Result<(), String> {
                unreachable!()
            }
            fn wait_version_synced(&self, _: &Context, _: i64, _: i64, _: bool) -> Result<SyncSummary, String> {
                unreachable!()
            }
            fn sync_job_schema_ver_loop(&self, _: &Context) {
                unreachable!()
            }
            fn set_server_info_syncer(&self, _: AllServerInfo) {
                unreachable!()
            }
            fn close(&self) {}
        }
        let (_pd, opener) = crate::embedded_store::in_process_write_stack().unwrap();
        let timeout = Duration::from_secs(5);
        tidb_session::bootstrap_publish::publish_bootstrap(&opener, timeout).unwrap();
        tidb_vardef::set_enable_mdl(false);
        let mut loaded =
            tidb_infoschema_issyncer::real_tikv_catalog::load_catalog_from_cluster(&opener, timeout).unwrap();
        let sessions = tidb_session::ddl_session_pool::NodeDdlSessionPool::for_store(
            opener.clone(),
            timeout,
            Arc::new(tidb_table::table_from_meta::LocalTableAutoIds::default()),
            true,
            Duration::from_millis(500),
        )
        .unwrap();
        loaded.set_schema_meta_version(5);
        let mut next = loaded.clone();
        next.set_schema_meta_version(6);
        let catalog = Arc::new(InfoCache::new(loaded));
        let reloader = Syncer::spawn(
            catalog.clone(),
            Duration::from_secs(3600),
            Box::new(|_| Ok(CatalogReloadPass::Unchanged)),
        )
        .unwrap();
        let reporter = Arc::new(Reporter { inner: Default::default(), reports: Mutex::new(Vec::new()) });
        let context = Context::background();
        reporter.init(&context).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let ack = {
            let (catalog, reporter, stop) = (catalog.clone(), Arc::clone(&reporter), Arc::clone(&stop));
            let (waker, stats) = (reloader.waker(), reloader.stats_source());
            std::thread::spawn(move || {
                run_ack_loop(
                    &catalog,
                    &SchemaPinRegistry::default(),
                    &MinJobIdRefresher::new(),
                    reporter.as_ref(),
                    &Context::background(),
                    &SchemaValidator::new(Duration::from_secs(45)),
                    &waker,
                    &stats,
                    sessions.as_ref(),
                    Duration::from_secs(30),
                    &stop,
                );
            })
        };
        let reported = |version: i64| {
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            while std::time::Instant::now() < deadline {
                if reporter.reports.lock().unwrap().contains(&(0, version)) {
                    return true;
                }
                tidb_goruntime::proc::sleep(Duration::from_millis(5));
            }
            false
        };
        assert!(reported(5), "the first pass reports the loaded version");
        catalog.upsert(next);
        reloader.waker().nudge();
        let acknowledged = reported(6);
        stop.store(true, Ordering::SeqCst);
        ack.join().unwrap();
        assert!(acknowledged, "the reload pass did not wake the ack loop: {:?}", reporter.reports.lock().unwrap());
    }

    fn job(job_id: i64, version: i64, table_ids: &[i64]) -> MdlJob {
        MdlJob {
            job_id,
            version,
            table_ids: table_ids.to_vec(),
        }
    }

    /// Go reads `... where version <= domainSchemaVer`: a job ahead of the
    /// loaded catalog is not acknowledged yet.
    #[test]
    fn a_job_ahead_of_the_loaded_version_waits() {
        let pins = Arc::new(SchemaPinRegistry::default());
        let due = acks_due(
            5,
            &pins,
            &[job(1, 6, &[100]), job(2, 5, &[100])],
            &BTreeMap::new(), |_, _, _| {});
        assert_eq!(due, vec![job(2, 5, &[100])]);
    }

    /// Go `RemoveLockDDLJobs` (`pkg/sessionctx/variable/session.go:3944`):
    /// a job is blocked iff live work USED one of the job's tables at a
    /// version below the job's -- a transaction on an unrelated table does
    /// not hold it, which is the whole point of the per-table check.
    #[test]
    fn only_work_on_the_jobs_own_tables_holds_it_back() {
        let pins = Arc::new(SchemaPinRegistry::default());
        let txn = pins.hold(7, 4);
        pins.record_table_use(7, 100, 4);

        let unrelated = [job(1, 5, &[200])];
        assert_eq!(
            acks_due(5, &pins, &unrelated, &BTreeMap::new(), |_, _, _| {}),
            unrelated.to_vec(),
            "a transaction on table 100 must not hold a DDL on table 200"
        );

        let related = [job(2, 5, &[100, 300])];
        assert!(
            acks_due(5, &pins, &related, &BTreeMap::new(), |_, _, _| {}).is_empty(),
            "the same transaction must hold a DDL on table 100"
        );

        // Work AT the job's version already sees the new schema (Go's
        // `value.(int64) < jobMDL.Ver` is strict).
        pins.record_table_use(7, 300, 5);
        let at_version = [job(3, 5, &[300])];
        assert_eq!(
            acks_due(5, &pins, &at_version, &BTreeMap::new(), |_, _, _| {}),
            at_version.to_vec()
        );

        drop(txn);
        assert!(
            acks_due(5, &pins, &related, &BTreeMap::new(), |_, _, _| {}) == related.to_vec(),
            "the map dies with the transaction (Go TxnCtx.Cleanup)"
        );
    }

    /// Go records at FIRST use only (`preprocess.go:2247`: store on a Load
    /// miss), so a later re-bind at a newer version must not weaken the pin.
    #[test]
    fn first_use_wins_and_release_clears() {
        let pins = Arc::new(SchemaPinRegistry::default());
        let txn = pins.hold(7, 3);
        pins.record_table_use(7, 100, 3);
        pins.record_table_use(7, 100, 9);
        assert!(pins.blocker(5, &[100]).is_some(), "first use at 3 still blocks 5");
        let statement = pins.hold(7, 3);
        drop(statement);
        assert!(pins.blocker(5, &[100]).is_some(), "the transaction still holds");
        drop(txn);
        assert!(pins.blocker(5, &[100]).is_none());
    }

    /// An unresolved name has no concrete table ID. Go only blocks jobs whose
    /// table IDs are present in the transaction's related-table map.
    #[test]
    fn an_unresolved_name_does_not_block_unrelated_work() {
        let pins = Arc::new(SchemaPinRegistry::default());
        let txn = pins.hold(7, 4);
        assert!(pins.blocker(5, &[999]).is_none(), "unresolved names have no table ID");
        drop(txn);
        assert!(pins.blocker(5, &[999]).is_none());
    }

    #[test]
    fn a_schema_job_is_not_blocked_by_unresolved_work() {
        let pins = Arc::new(SchemaPinRegistry::default());
        let txn = pins.hold(7, 1);
        assert_eq!(
            acks_due(2, &pins, &[job(1, 2, &[0])], &BTreeMap::new(), |_, _, _| {}),
            vec![job(1, 2, &[0])]
        );
        drop(txn);
    }

    /// Go's `jobCache`: one ack per (job, version), but a job re-published
    /// at a HIGHER version is acknowledged again.
    #[test]
    fn an_acknowledged_job_is_not_resent_until_its_version_moves() {
        let pins = Arc::new(SchemaPinRegistry::default());
        let mut acked = BTreeMap::new();
        acked.insert(1, 5_i64);
        assert!(acks_due(5, &pins, &[job(1, 5, &[1])], &acked, |_, _, _| {}).is_empty());
        assert_eq!(
            acks_due(6, &pins, &[job(1, 6, &[1])], &acked, |_, _, _| {}),
            vec![job(1, 6, &[1])]
        );
    }

    /// A scan that sees only an older version's jobs (the reload outran the
    /// owner's `tidb_mdl_info` write) must schedule a prompt retry that the
    /// loop then takes; it used to wait for the next reload pass, up to half
    /// a schema lease.
    #[test]
    fn a_scan_behind_the_loaded_version_is_retried_soon() {
        let now = Instant::now();
        let (retry, next) = schedule_next_mdl_scan(10, &[job(1, 9, &[100])], now);
        assert!(retry);
        assert_eq!(next, now + EMPTY_MDL_RETRY);
        let later = now + EMPTY_MDL_RETRY;
        assert!(should_refresh_mdl_jobs(Some(10), 10, false, later, next, retry, 1, Some(1)));
        let (retry, next) = schedule_next_mdl_scan(10, &[job(1, 10, &[100])], now);
        assert!(!retry);
        assert!(!should_refresh_mdl_jobs(Some(10), 10, false, later, next, retry, 1, Some(1)));
    }
}
