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

//! Go `pkg/domain`'s `Domain` as this node builds it: the catalog, statistics,
//! privilege, binding and DDL owners, the background workers and the system
//! sessions they run internal SQL on. The connection's store half, which
//! sessions hold, is the parent module.

pub mod ddl_notifier;
pub mod ru_stats;
pub mod workload_learning;
pub mod extract;
pub mod plan_replayer;
pub mod plan_replayer_dump;
pub mod runaway_owner;
pub mod ttl_owner;
pub mod mv_service;
pub mod binding_handle;
mod telemetry;
mod tiflash_compute_watch;
mod masking_policy;
pub mod sqlsvr;
pub mod cross_ks;
pub mod dist_task;
pub mod stats_maintenance;

use std::collections::HashSet;
use std::sync::{Arc, Weak};
use tidb_datatype::{wrap_in_single_quotes, DatumRow as _};
use tidb_variable::session_vars::PartitionPruneMode;
use tidb_goruntime::sync::{Condvar, Mutex};
use tidb_stats_handle_storage::stats_read_writer::StatsSessionPool as _;
use std::time::{Duration, Instant};

use chrono::Utc;
use tidb_infoschema_issyncer::catalog_watch::InfoCache;
use tidb_infoschema_issyncer::real_tikv_catalog::SnapshotMetaSnapshot;
use tidb_infoschema_isvalidator::SchemaValidator;
use tidb_table::table_from_meta::TableAutoIds;
use tidb_ddl::Ddl;
use tidb_domain::global_sysvars::GlobalSysvars;
use tidb_stats_handle_cache::Cache;
use tidb_stats_handle_syncload::sync_load::{update_cached_item, LoadedItem};
use tidb_sessmgr::ProcessRegistry;
use tidb_stats_handle_storage::table_size_stats::TableStorageStatsProvider;
use tidb_privilege::PrivilegeRegistry;
use tidb_stats_handle_storage::table_size_stats::TableHistId;

use crate::cluster_session::{
    cluster_session_catalog, cluster_session_catalog_with_templates, SkippedTable,
};
use crate::cluster_transactions::ClusterTransactions;
use crate::ddl_job_history_store;
use crate::sys_session::{stats_session_error, SysProcesses};
use crate::util::is_analyze_table_sql;

/// The node's lock-wait reader for `DATA_LOCK_WAITS`.
pub struct ClusterDataLockWaits {
    store: Arc<dyn tidb_kv::kv_storage::Storage>,
}

/// The store as Go's executors assert it (`store.(helper.Storage)`) before
/// they send a request to a TiFlash store.
pub struct ClusterTiFlashClient(pub Arc<dyn tidb_kv::kv_storage::Storage>);

impl tidb_kv::tiflash_client::TiFlashClient for ClusterTiFlashClient {
    fn get_tiflash_system_table(&self, address: &str, sql: &str, timeout: Duration) -> Result<Vec<u8>, String> {
        self.0
            .as_helper_storage()
            .ok_or_else(|| "Get tiflash system tables can only run with tikv compatible storage".to_owned())?
            .get_tiflash_system_table(address, sql, timeout)
    }

    fn compact(
        &self,
        ctx: &tidb_gocontext::Context,
        address: &str,
        request: tikv_client::proto::kvrpcpb::CompactRequest,
        timeout: Duration,
    ) -> Result<tikv_client::proto::kvrpcpb::CompactResponse, tikv_client::Error> {
        self.0
            .as_helper_storage()
            .ok_or_else(|| tikv_client::Error::StringError(tidb_kv::tiflash_client::COMPACT_NEEDS_TIKV.to_owned()))?
            .compact(ctx, address, request, timeout)
    }

    fn keyspace_id(&self) -> u32 {
        self.0.get_codec().context_keyspace_id().unwrap_or(tikv_client::tikv::NULLSPACE_ID)
    }
}

/// Go `statsSyncLoad`'s storage loader: reads one table item's statistics.
pub struct ClusterStatisticsItemLoader {
    /// Go `statsHandle.SPool()`'s owner.
    pub domain: Weak<Domain>,
    /// The node's catalog.
    pub catalog: Arc<InfoCache>,
    /// The node's statistics cache.
    pub stats: Arc<Cache>,
    /// The node's global system variables.
    pub global_vars: GlobalSysvars,
}

/// The domain loading resources outlive each connection's schema catalog.
pub struct ClusterStatisticsLoading {
    /// The storage loader the workers call.
    pub loader: Arc<ClusterStatisticsItemLoader>,
    /// Go `statsSyncLoad`'s workers.
    pub workers: Arc<tidb_stats_handle_syncload::sync_load::StatisticsLoadWorkers>,
    /// The domain's statistics cache.
    pub stats: Arc<Cache>,
}

impl ClusterStatisticsLoading {
    /// The statistics handle one session plans from: the domain's cache,
    /// and the storage loader behind the synchronous-load workers.
    pub fn handle(&self) -> Arc<tidb_stats_handle::StatsHandle> {
        let handle = Arc::new(tidb_stats_handle::StatsHandle::default());
        handle.set_cache(Arc::clone(&self.stats));
        handle.set_item_loader(self.loader.clone(), Arc::clone(&self.workers));
        handle
    }
}

/// Go `storage.GetTableSizeStats` over the domain's system sessions.
pub struct ClusterTableStorageStatsProvider {
    /// Go `ExecWithOpts`' restricted session: the domain's system sessions.
    pub domain: Weak<Domain>,
}

/// Go `storage.GetTableSizeStats`'s two restricted reads, each its own
/// statement on one of the domain's system sessions.
struct SessionSizeReads<'a> {
    pool: &'a dyn tidb_stats_handle_storage::stats_read_writer::StatsSessionPool,
}

impl SessionSizeReads<'_> {
    fn rows(&self, sql: &str) -> Result<Vec<Vec<tidb_datatype::Datum>>, String> {
        let mut rows = Vec::new();
        self.pool
            .call_with_sctx(
                &mut |sctx| {
                    (rows, _) = tidb_stats_handle_util::exec_rows(sctx, sql, &[])?;
                    Ok(())
                },
                &[],
            )
            .map_err(|error| error.message)?;
        Ok(rows)
    }
}

/// Go `buildInTableIDsString`.
fn build_in_table_ids_string(ids: &[i64]) -> String {
    let ids: Vec<String> = ids.iter().map(i64::to_string).collect();
    format!("table_id in ({})", ids.join(","))
}

impl SessionSizeReads<'_> {
    /// Go `getRowCountTables`.
    fn get_row_count_tables(&self, ids: &[i64]) -> Result<Vec<(i64, u64)>, String> {
        let sql = if ids.is_empty() {
            "select table_id, count from mysql.stats_meta".to_owned()
        } else {
            format!("select table_id, count from mysql.stats_meta where {}", build_in_table_ids_string(ids))
        };
        Ok(self
            .rows(&sql)?
            .iter()
            .map(|row| (row.get_int64(0), row.get_int64(1) as u64))
            .collect())
    }

    /// Go `getColLengthTables`.
    fn get_col_length_tables(&self, ids: &[i64]) -> Result<Vec<(TableHistId, u64)>, String> {
        // Signals that mysql.stats_histograms is about to be read, letting tests
        // assert that TABLE_ROWS-only queries skip this read. See issue #69818.
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/statistics/handle/storage/getColLengthTables", &mut ());
        let sql = if ids.is_empty() {
            "select table_id, hist_id, tot_col_size from mysql.stats_histograms where is_index = 0"
                .to_owned()
        } else {
            format!(
                "select table_id, hist_id, tot_col_size from mysql.stats_histograms where is_index = 0 and {}",
                build_in_table_ids_string(ids)
            )
        };
        Ok(self
            .rows(&sql)?
            .iter()
            .map(|row| ((row.get_int64(0), row.get_int64(1)), row.get_int64(2).max(0) as u64))
            .collect())
    }
}

impl TableStorageStatsProvider for ClusterTableStorageStatsProvider {
    /// Go `storage.GetTableSizeStats`, on one of the domain's system
    /// sessions, per statement.
    fn load_table_row_stats(
        &self,
        physical_ids: &[i64],
        need_col_length: bool,
    ) -> Result<tidb_stats_handle_storage::table_size_stats::TableRowStatsSnapshot, String> {
        let domain = self.domain.upgrade();
        let pool = domain.as_ref().map(|domain| domain.advanced_sys_session_pool());
        let source = SessionSizeReads {
            pool: &crate::sys_session::StatsPool {
                session_pool: pool.as_ref(),
            },
        };
        let table_rows = source.get_row_count_tables(physical_ids)?;
        let column_lengths = if need_col_length {
            source.get_col_length_tables(physical_ids)?
        } else {
            Vec::new()
        };
        Ok(tidb_stats_handle_storage::table_size_stats::TableRowStatsSnapshot {
            table_rows: table_rows.into_iter().collect(),
            column_lengths: column_lengths.into_iter().collect(),
        })
    }
}

impl tidb_stats_handle_syncload::sync_load::StatisticsItemLoader for ClusterStatisticsItemLoader {
    fn load_items(
        &self,
        items: &[tidb_model::StatsLoadItem],
    ) -> Result<Vec<(i64, Arc<tidb_stats::Table>)>, String> {
        let catalog = self.catalog.get_latest();
        let domain = self.domain.upgrade();
        let pool = domain.as_ref().map(|domain| domain.advanced_sys_session_pool());
        let pool = crate::sys_session::StatsPool {
            session_pool: pool.as_ref(),
        };
        let skipped_column_types = self
            .global_vars
            .get(tidb_vardef::tidb_vars::TIDB_ANALYZE_SKIP_COLUMN_TYPES)
            .map(|value| tidb_variable::varsutil::parse_analyze_skip_column_types(&value))
            .unwrap_or_default();
        for requested in items {
            let item = requested.table_item_id;
            let Some(table) = catalog.physical_table_info_by_id(item.table_id)
            else {
                continue;
            };
            let table = table.read();
            if item.is_index
                && !table
                    .indices
                    .iter_deref()
                    .any(|index| index.read().id == item.id)
            {
                continue;
            }
            let column_type = (!item.is_index)
                .then(|| {
                    table.cols().iter_deref().find_map(|column| {
                        let column = column.read();
                        (column.id == item.id).then(|| column.field_type.clone())
                    })
                })
                .flatten();
            if !item.is_index && column_type.is_none() {
                continue;
            }
            if column_type.as_ref().is_some_and(|field_type| {
                skipped_column_types.contains(tidb_datatype::type_to_str(
                    field_type.code(),
                    field_type.charset_name(),
                ))
            }) {
                continue;
            }
            let Some(current) = self.stats.get(item.table_id) else {
                continue;
            };
            if item.is_index {
                if !current.index_load_needed(item.id).1 {
                    continue;
                }
            } else {
                let (_, load_needed, analyzed) =
                    current.column_load_needed(item.id, requested.full_load);
                if !load_needed {
                    continue;
                }
                if !analyzed {
                    // Go: a fake column for the pseudo estimation; otherwise
                    // the load is asked for again though the column has not
                    // been analyzed.
                    if let Some(info) = table.find_column_by_id(item.id) {
                        let empty = tidb_stats::empty_column(item.table_id, table.pk_is_handle, info);
                        update_cached_item(&self.stats, item.table_id, LoadedItem::Column(empty), requested.full_load);
                    }
                    continue;
                }
            }
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/statistics/handle/syncload/handleOneItemTaskPanic");
            let started = std::time::Instant::now();
            // Go `handleOneItemTask`: `SPool().WithSession`, the statement
            // context at high priority.
            let mut loaded = None;
            pool.call_with_sctx(
                &mut |sctx| {
                    loaded = tidb_stats_handle_syncload::real_tikv_stats::read_stats_for_one_item(
                        sctx,
                        item.table_id,
                        item.is_index,
                        item.id,
                        column_type.as_ref(),
                        requested.full_load,
                    )?;
                    Ok(())
                },
                &[],
            )
            .map_err(|error| error.message)?;
            if let Some(loaded) = loaded {
                // Go observes only a successful read with histogram metadata,
                // before cache publication. Skips and failed attempts do not
                // contribute to read latency.
                tidb_stats_handle_metrics::READ_STATS_HISTOGRAM
                    .observe(started.elapsed().as_millis() as f64);
                if let Some(loaded) = LoadedItem::new(&loaded, item.table_id, &table) {
                    update_cached_item(&self.stats, item.table_id, loaded, requested.full_load);
                }
            }
        }
        // The domain publication above is authoritative for every session.
        Ok(Vec::new())
    }
}

impl tidb_kv::lock_waits::DataLockWaitsProvider for ClusterDataLockWaits {
    fn lock_waits(&self) -> Result<Vec<tidb_proto::deadlock::WaitForEntry>, String> {
        // Go `dataLockWaitsTableRetriever.initialize`.
        let mut entries = self.store.get_lock_waits()?;
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/dataLockWaitsSkipResolvingLocks").is_none() {
            let resolving = self.store.as_helper_storage().map(|store| store.resolving()).unwrap_or_default();
            entries.extend(resolving.into_iter().map(|lock| tidb_proto::KvrpcWaitForEntry {
                txn: lock.txn_id,
                wait_for_txn: lock.lock_txn_id,
                key: lock.key,
                ..tidb_proto::KvrpcWaitForEntry::default()
            }));
        }
        Ok(entries)
    }
}

/// Go `createSessionFunc`: how the session package opens one internal
/// session over this domain for its system-session pool.
pub type SysSessionOpener =
    fn(&Arc<Domain>, u64) -> Result<Arc<dyn crate::sys_session::DomainSysSession>, String>;

/// Go `Domain.bindHandle` (an `atomic.Pointer`), shared with the sessions
/// that read it later.
pub type BindingHandleSlot = Arc<std::sync::OnceLock<Arc<tidb_bindinfo::binding_handle::BindingHandle>>>;

/// Go `domain.Domain`: one node's catalog, statistics and background
/// workers, shared by its sessions.
pub struct Domain {
    /// Go `Domain.store.GetKeyspace`: installed from the opened store.
    store_keyspace: std::sync::OnceLock<String>,
    cross_ks_runtimes: std::sync::OnceLock<cross_ks::CrossKsRuntimes>,
    /// Go `Domain.unprefixedEtcdCli`: cluster-wide metadata client.
    unprefixed_etcd_client: std::sync::OnceLock<Arc<tidb_pd_client::EtcdClient>>,
    /// The session package's opener of this domain's internal sessions.
    pub(crate) sys_session_opener: SysSessionOpener,
    /// Go `Domain.globalCfgSyncer`.
    pub global_config_syncer: Option<Arc<tidb_domain_globalconfigsync::GlobalConfigSyncer>>,
    /// Go `Domain.bindHandle`: stored once by [`Self::load_binding_handle`];
    /// a session reads it when it needs it, so one opened earlier sees it.
    bindings: BindingHandleSlot,
    /// The domain itself, which the binding handle opens its sessions on.
    pub binding_session_factory: Weak<Domain>,
    /// The domain as the schema builder reaches it once [`Self::shared`] has
    /// made it: Go `Builder.factory` takes the domain's internal sessions.
    schema_builder_domain: Arc<std::sync::OnceLock<Weak<Domain>>>,
    /// The `SHOW STATUS` providers this domain registered as it started its
    /// DDL and binding handle, unregistered when it closes.
    statistics: tidb_goruntime::sync::Mutex<Vec<Arc<dyn tidb_variable::statusvar::Statistics>>>,
    /// The write/read capability every connection's statements open their
    /// snapshots and publish their commits through.
    pub transactions: Arc<dyn ClusterTransactions>,
    /// Storage-backed wait-for graph exposed by `DATA_LOCK_WAITS`.
    pub data_lock_waits: Arc<ClusterDataLockWaits>,
    /// The route a stored-schema change this node can express takes.
    pub ddl: Arc<dyn Ddl>,
    /// The cluster catalog, republished whole by the reload thread and by a
    /// DDL's own inline reload. A connection takes one `Arc` per statement, so
    /// no session ever sees a half-updated catalog.
    pub catalog: Arc<InfoCache>,
    /// Go's one `privilege.Manager` per `Domain`, here loaded from the
    /// cluster's own `mysql.*`.
    pub privileges: PrivilegeRegistry,
    /// Go's package-level `expression.DefaultExprPushDownBlacklist` and
    /// `plannercore.DefaultDisabledLogicalRulesList`: one per server, so an
    /// `ADMIN RELOAD` on one connection changes what every other one plans.
    pub pushdown_blacklists: tidb_sessionctx::pushdown_blacklists::PushdownBlacklists,
    /// Go's one `sessmgr.Manager` per TiDB instance: what `SHOW PROCESSLIST`
    /// reads and `KILL` reaches into.
    pub processes: ProcessRegistry,
    /// Go `kv.Storage.GetMPPClient()`: the TiFlash MPP client this node's
    /// sessions serve columnar reads with, when the node has one.
    pub mpp_client: Option<Arc<dyn tidb_kv::MppClient>>,
    /// Go `kv.Storage.GetClient()`: the coprocessor client this node's
    /// sessions send built requests through, when it was given one. `None`
    /// keeps every scan on the raw key/value path.
    pub kv_client: Option<Arc<dyn tidb_kv::Client>>,
    /// This node's server-info syncer, which
    /// `information_schema.TIDB_SERVERS_INFO` reads. `None` leaves that
    /// table empty, which is the honest answer for a node that never
    /// established an identity.
    pub server_info: Option<Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>>,
    server_identity: Option<Arc<tidb_domain::server_id::ServerIdAuthority>>,
    /// Go `Domain.connIDAllocator`: the node's one connection-ID allocator,
    /// shared with the SQL listener and drawn from by internal processes
    /// (auto-analyze's `NextConnID`).
    connection_ids: Arc<dyn tidb_globalconn::Allocator + Send + Sync>,
    /// The cluster's discovery and diagnostics clients.
    pub cluster_topology: Option<Arc<tidb_domain::cluster_topology::ClusterTopology>>,
    /// What the session layer runs this node's sessions with, beside the
    /// domain: Go's `createSessionWithOpt` and `cmd/tidb-server`'s main wire
    /// these into each session, and Go's domain holds none of them. The
    /// session layer owns their type; see [`Domain::session_services`].
    session_services: std::sync::OnceLock<Arc<dyn std::any::Any + Send + Sync>>,
    /// Go's one process-wide `GlobalVarsAccessor`.
    pub global_vars: GlobalSysvars,
    /// The tables of the boot catalog no session can include, kept so the
    /// node reports them once at startup instead of per connection.
    boot_skipped: Vec<SkippedTable>,
    /// Go `Domain.statsHandle`.
    stats_handle: Arc<tidb_stats_handle::Handle>,
    /// Go's per-`tidb-server` auto-increment allocators. Held HERE, above the
    /// per-session catalogs, because a reserved id range must outlive the
    /// `TableCommon` that was handing it out; see [`crate::cluster_auto_id_seam`].
    pub auto_ids: Arc<dyn TableAutoIds>,
    /// Process-owned spill authority inherited by every connection.
    pub spill_storage: Option<Arc<tidb_spill_storage::SpillStorage>>,
    /// Process-wide memory admission authority installed before listener bind.
    pub mem_arbitrator: Option<Arc<tidb_memory::MemArbitrator>>,
    /// The catalog versions live statements and transactions still read at
    /// -- the MDL gate the schema-sync acknowledger consults before telling
    /// a Go DDL owner this node has the new schema. See
    /// [`tidb_ddl::schema_sync::SchemaPinRegistry`].
    pub schema_pins: Arc<tidb_ddl::schema_sync::SchemaPinRegistry>,
    /// The node's schema validator (Go `Domain.SchemaValidator`), which
    /// every commit asks whether its schema version is still in force. `None`
    /// is a tier with no cluster schema to follow, which commits unchecked.
    pub schema_validator: Option<Arc<SchemaValidator>>,
    /// Go Domain starts one statistics-load pool, shared by user and internal sessions.
    pub stats_load_workers: std::sync::OnceLock<Arc<tidb_stats_handle_syncload::sync_load::StatisticsLoadWorkers>>,
    /// The store's regions every session of this node reads (Go
    /// `kv.SplittableStore` and the region cache).
    pub region_store: Option<Arc<dyn tidb_kv::region_map::RegionStore>>,
    /// Go `executor.TakeSnapshot`, which the workload repository installs
    /// when the server's main sets it up (`SetupRepository`).
    pub take_snapshot: std::sync::OnceLock<std::sync::Arc<dyn Fn() -> Result<(), tidb_terror::MysqlError> + Send + Sync>>,
    /// Go `Domain.etcdClient`: the node's one etcd client, when it has PD.
    etcd_client: std::sync::OnceLock<Arc<tidb_pd_client::EtcdClient>>,
    /// Go Domain's index-GC and positive-lease usage-dump workers.
    pub stats_usage_workers: std::sync::OnceLock<StatsUsageWorkers>,
    /// Go Domain's statistics owner, used by analyze-job history GC and
    /// dead-instance cleanup.
    pub stats_owner: Option<Arc<dyn tidb_owner::Manager>>,
    /// Go Domain's capacity-200 advanced system-session pool. It is installed
    /// after stable `Arc` ownership because its factory retains only a weak
    /// reference back to the domain-shaped session factory.
    pub(crate) advanced_sys_session_pool:
        std::sync::OnceLock<Arc<crate::sys_session::DomainSysSessionPool>>,
    /// Go Domain's capacity-100 `dxfSessionPool`, over the same factory.
    pub(crate) dxf_session_pool: std::sync::OnceLock<Arc<crate::sys_session::DxfSessionPool>>,
    /// The connection ids the factory gives the pools' sessions.
    sys_session_connection_ids: Arc<std::sync::atomic::AtomicU64>,
    /// Pinned Go Domain's durable DDL notifier, registered before the stats
    /// owner campaigns and driven by that owner's lifecycle.
    ddl_notifier: std::sync::OnceLock<Arc<tidb_ddl_notifier::DdlNotifier>>,
    /// Go `ddlHandlerImpl.ddlEventCh`: the statistics handle's DDL event
    /// channel, which a test build's DDL sends its events to and a test
    /// handles them from (`statstestutil.HandleNextDDLEventWithTxn`).
    ddl_event_ch: (
        tidb_goruntime::chan::Sender<tidb_ddl_notifier::SchemaChangeEvent>,
        tidb_goruntime::chan::Receiver<tidb_ddl_notifier::SchemaChangeEvent>,
    ),
    /// Go `analyzeJobsCleanupWorker`, installed after stable `Arc` ownership.
    pub analyze_jobs_cleanup_worker: std::sync::OnceLock<AnalyzeJobsCleanupWorker>,
    /// Go `Domain.requestUnitsWriterLoop`.
    ru_stats_writer: std::sync::OnceLock<Option<DomainWorker>>,
    workload_learning_worker: std::sync::OnceLock<workload_learning::WorkloadLearningWorker>,
    /// Go `TelemetryLoop`'s goroutine.
    telemetry_worker: std::sync::OnceLock<telemetry::TelemetryWorker>,
    /// Go `Domain.store`.
    pub store: std::sync::OnceLock<Arc<dyn tidb_kv::kv_storage::Storage>>,
    /// The DDL job history reader `ADMIN SHOW DDL JOBS` uses.
    pub ddl_job_history_store:
        std::sync::OnceLock<Arc<dyn tidb_ddl::ddl_history::DdlJobHistoryStore>>,
    /// Go `autoAnalyzeWorker`, installed after stable `Arc` ownership.
    pub auto_analyze_worker: std::sync::OnceLock<AutoAnalyzeWorker>,
    /// Go `Domain.stopAutoAnalyze`.
    stop_auto_analyze: std::sync::atomic::AtomicBool,
    /// The dispatcher of the auto-analyze statements, which Go's stats handle
    /// creates with `Domain.newAutoAnalyzeDispatcher`.
    auto_analyze_dispatcher: std::sync::OnceLock<Arc<dyn tidb_stats_handle_autoanalyze_exec::Dispatcher>>,
    /// Go `planReplayerHandle` and the dump-file GC loop.
    plan_replayer: std::sync::OnceLock<plan_replayer::PlanReplayerRuntime>,
    /// Go `Domain.dumpFileGcChecker`.
    dump_file_gc_checker: std::sync::OnceLock<Arc<plan_replayer::DumpFileGcChecker>>,
    /// Go `DumpFileGcCheckerLoop`'s goroutine.
    dump_file_gc_loop: std::sync::OnceLock<DomainWorker>,
    /// Go `Domain.extractTaskHandle`.
    extract_task_handle: std::sync::OnceLock<Arc<extract::ExtractHandle>>,
    /// Go `runawayManager` and its loops.
    runaway: std::sync::OnceLock<runaway_owner::RunawayRuntime>,
    /// Go `ttlJobManager`.
    ttl_job_manager: std::sync::OnceLock<Arc<tidb_ttl_ttlworker::JobManager>>,
    /// Go master `mvService`, built on first use.
    mv_service: std::sync::OnceLock<mv_service::MvServiceState>,
    /// Go `Domain.LoadSigningCertLoop`'s reload thread.
    signing_cert_loop: std::sync::OnceLock<DomainLoop>,
    tiflash_compute_watch: std::sync::OnceLock<tiflash_compute_watch::TiFlashComputeWatch>,
    /// Go `Domain.expensiveQueryHandle`, built over the domain's exit
    /// (`expensivequery.NewExpensiveQueryHandle(do.exit)`).
    expensive_query_handle: Arc<tidb_expensivequery::Handle>,
    /// Go `do.exit` as the expensive-query handle waits on it: dropped when
    /// the domain closes.
    expensive_query_exit: Mutex<Option<tidb_goruntime::chan::Sender<()>>>,
    /// Whether [`Domain::close`] has run.
    closed: std::sync::atomic::AtomicBool,
    /// Go's process-global approximate table-count cache.
    /// Go StatsHandle's one auto-analyze priority queue. The refresher creates
    /// it lazily because the source needs a weak reference to this factory.
    auto_analyze_priority_queue: Arc<
        std::sync::OnceLock<
            Arc<tidb_stats_handle_autoanalyze_priorityqueue::AnalysisPriorityQueue>,
        >,
    >,
    /// Go StatsHandle's one refresher over the priority queue.
    auto_analyze_refresher:
        std::sync::OnceLock<Arc<Mutex<tidb_stats_handle_autoanalyze_refresher::Refresher>>>,
}

/// Go `SelectAnalyzeJobsOnCurrentInstanceSQL`.
const SELECT_ANALYZE_JOBS_ON_CURRENT_INSTANCE_SQL: &str = "SELECT id, process_id
		FROM mysql.analyze_jobs
		WHERE instance = %?
		AND state IN ('pending', 'running')
		AND update_time < CONVERT_TZ(%?, '+00:00', @@TIME_ZONE)";
/// Go `SelectAnalyzeJobsSQL`.
const SELECT_ANALYZE_JOBS_SQL: &str = "SELECT id, instance
		FROM mysql.analyze_jobs
		WHERE state IN ('pending', 'running')
		AND update_time < CONVERT_TZ(%?, '+00:00', @@TIME_ZONE)";
/// Go `BatchUpdateAnalyzeJobSQL`.
const BATCH_UPDATE_ANALYZE_JOB_SQL: &str = "UPDATE mysql.analyze_jobs
            SET state = 'failed',
            fail_reason = 'The TiDB Server has either shut down or the analyze query was terminated during the analyze job execution',
            process_id = NULL
            WHERE id IN (%?)";

/// Go `t.UTC().Format(types.TimeFormat)` of a UTC time.
fn go_time_format(time: tidb_datatype::Time) -> Result<String, String> {
    time.date_format("%Y-%m-%d %H:%i:%s")
        .map_err(|error| error.to_string())
}

/// `BatchUpdateAnalyzeJobSQL` over `job_ids` (quoted, as Go's `[]string`
/// argument is), logged as Go logs it.
fn batch_fail_analyze_jobs(
    sctx: &dyn crate::sys_session::DomainSysSession,
    job_ids: &[String],
    message: &str,
) -> Result<(), tidb_sqlexec::SqlExecError> {
    if job_ids.is_empty() {
        return Ok(());
    }
    let ids: Vec<&[u8]> = job_ids.iter().map(|id| id.as_bytes()).collect();
    tidb_stats_handle_util::exec_rows(
        sctx,
        BATCH_UPDATE_ANALYZE_JOB_SQL,
        &[tidb_sqlescape::SqlArg::Strings(&ids)],
    )?;
    tidb_stats_handle_logutil::stats_logger().info(
        message,
        &[tidb_log::Field::string("jobIDs", format!("{job_ids:?}"))],
    );
    Ok(())
}

/// Go `setStatsCacheCapacity`: the `tidb_stats_cache_mem_quota` setter reaches
/// the domain's statistics cache.
fn set_stats_cache_capacity(stats: &Arc<Cache>) {
    tidb_variable::domain_slots::set_stats_cache_capacity_func(Arc::new({
        let stats = Arc::downgrade(stats);
        move |capacity| {
            if let Some(stats) = stats.upgrade() {
                stats.set_stats_cache_capacity(capacity);
            }
        }
    }));
}

/// Go `server.Server` as its domain's `InfoSchemaCoordinator`.
struct ProcessCoordinator(ProcessRegistry);

impl tidb_infoschema_issyncer::catalog_watch::InfoSchemaCoordinator for ProcessCoordinator {
    fn kill_non_flashback_cluster_conn(&self) {
        tidb_sessmgr::processinfo::Manager::kill_non_flashback_cluster_conn(&self.0);
    }

    fn connection_transaction(
        &self,
        connection_id: u64,
    ) -> tidb_infoschema_issyncer::catalog_watch::ConnectionTransaction {
        let (start_ts, internal, request_source) = self.0.connection_transaction(connection_id).unwrap_or_default();
        tidb_infoschema_issyncer::catalog_watch::ConnectionTransaction { start_ts, internal, request_source }
    }
}

impl Domain {
    /// Binds the session layer's services to this node, once. Internal
    /// sessions open from here on, so this is where the schemas start to be
    /// warmed, the one loaded at start-up first: a reload that ran the
    /// warm-up earlier would find no session to run it on.
    pub fn set_session_services(
        &self,
        services: Arc<dyn std::any::Any + Send + Sync>,
    ) -> Result<(), Arc<dyn std::any::Any + Send + Sync>> {
        self.session_services.set(services)?;
        self.catalog.install_publish_hook(Box::new(masking_policy::preload_masking_policies));
        self.catalog.install_coordinator(Box::new(ProcessCoordinator(self.processes())));
        self.catalog.warm_latest();
        Ok(())
    }

    /// The session layer's services, as the type it bound them with.
    pub fn session_services<T: std::any::Any + Send + Sync>(&self) -> Option<Arc<T>> {
        Arc::clone(self.session_services.get()?).downcast().ok()
    }

    /// The node's privilege registry.
    pub fn privileges(&self) -> PrivilegeRegistry {
        self.privileges.clone()
    }

    /// The node's server-info syncer.
    pub fn server_info(&self) -> Option<Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>> {
        self.server_info.clone()
    }

    /// The node's GLOBAL variable cache.
    pub fn global_vars(&self) -> GlobalSysvars {
        self.global_vars.clone()
    }
}

impl Domain {
    /// Install the one domain notification queue shared by every session.
    pub fn with_global_config_syncer(
        mut self,
        syncer: Arc<tidb_domain_globalconfigsync::GlobalConfigSyncer>,
    ) -> Self {
        self.global_config_syncer = Some(syncer);
        self
    }

    /// Opens the internal sessions of the domain's pools through
    /// [`Self::sys_session_opener`], until the domain is gone.
    fn sys_session_factory(
        self: &Arc<Self>,
    ) -> impl Fn() -> Result<Arc<dyn crate::sys_session::DomainSysSession>, tidb_syssession::SysSessionError> + Send + Sync {
        let domain = Arc::downgrade(self);
        let open = self.sys_session_opener;
        let next_connection_id = Arc::clone(&self.sys_session_connection_ids);
        move || {
            let domain = domain.upgrade().ok_or_else(|| {
                tidb_syssession::SysSessionError::new("cluster session factory is stopped")
            })?;
            let connection_id = next_connection_id.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            open(&domain, connection_id).map_err(tidb_syssession::SysSessionError::new)
        }
    }

    /// Returns Go Domain's single advanced internal-session pool.
    pub fn advanced_sys_session_pool(
        self: &Arc<Self>,
    ) -> Arc<crate::sys_session::DomainSysSessionPool> {
        Arc::clone(self.advanced_sys_session_pool.get_or_init(|| {
            Arc::new(tidb_syssession::AdvancedSessionPool::new(200, self.sys_session_factory()))
        }))
    }

    /// Returns Go Domain's `dxfSessionPool` (Go `dxfSessionPoolSize`, 100).
    pub fn dxf_session_pool(self: &Arc<Self>) -> Arc<crate::sys_session::DxfSessionPool> {
        Arc::clone(self.dxf_session_pool.get_or_init(|| {
            let open = self.sys_session_factory();
            Arc::new(tidb_syssession::AdvancedSessionPool::new(100, move || {
                open().map(crate::sys_session::DomainSysSession::into_dxf_session)
            }))
        }))
    }

    /// The factory behind the `Arc` its internal sessions (restricted SQL,
    /// the binding and statistics maintenance) are opened through: Go's
    /// domain owns its session pool for its whole life.
    #[must_use]
    pub fn shared(mut self) -> Arc<Self> {
        Arc::new_cyclic(|factory| {
            self.binding_session_factory = factory.clone();
            let _ = self.schema_builder_domain.set(factory.clone());
            register_gc_tidb_table_hooks(&self.global_vars, factory);
            self
        })
    }

    /// Go `Builder.factory` for this domain's schema images.
    #[must_use]
    pub fn cached_table_session_factory(&self) -> Box<crate::cluster_session::CachedTableSessionFactory> {
        cached_table_session_factory(Arc::clone(&self.schema_builder_domain))
    }

    /// Binds the factory to an authority that has already read the cluster's
    /// catalog and accounts.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        transactions: Arc<dyn ClusterTransactions>,
        ddl: Arc<dyn Ddl>,
        catalog: Arc<InfoCache>,
        privileges: PrivilegeRegistry,
        global_vars: GlobalSysvars,
        stats: Arc<Cache>,
        stats_lease: Duration,
        auto_ids: Arc<dyn TableAutoIds>,
        sys_session_opener: SysSessionOpener,
    ) -> Self {
        // Go `initDomainSysVars`: `variable.SetExternalTimestamp` /
        // `GetExternalTimestamp`.
        tidb_variable::domain_slots::set_external_timestamp_funcs(Arc::new(ClusterExternalTimestamp(transactions.kv_storage())));
        set_stats_cache_capacity(&stats);
        let boot_skipped =
            cluster_session_catalog(&catalog.get_latest(), auto_ids.as_ref())
                .skipped;
        // Go's loader builds each version's `InfoSchema` before `InfoCache`
        // holds it; the domain owns the auto-id allocators and sessions the
        // build needs (Go `Loader.initFields`).
        let schema_builder_domain = Arc::new(std::sync::OnceLock::new());
        catalog.install_schema_builder(Box::new({
            let auto_ids = Arc::clone(&auto_ids);
            let masking_factory =
                masking_policy::session_factory(Arc::clone(&schema_builder_domain));
            let cached_table_session: Arc<crate::cluster_session::CachedTableSessionFactory> =
                cached_table_session_factory(Arc::clone(&schema_builder_domain)).into();
            let data = Arc::clone(&catalog.data);
            let loader = Arc::new(crate::cluster_session::InfoSchemaV2TableLoader {
                transactions: transactions.clone(), auto_ids: auto_ids.clone(), cached_table_session: cached_table_session.clone(),
            });
            move |loaded, previous, is_snapshot| {
                let size = tidb_vardef::SCHEMA_CACHE_SIZE.load(std::sync::atomic::Ordering::Acquire);
                data.table_cache.set_capacity(size);
                if loaded.uses_infoschema_v2() && loaded.schema_ts() > 0 {
                    let built = cluster_session_catalog_with_templates(loaded, auto_ids.as_ref(), previous, Some(cached_table_session.as_ref()));
                    let mut schema = built.catalog;
                    schema.set_masking_policy_factory(Arc::clone(&masking_factory));
                    schema.set_skipped_tables(built.skipped);
                    let target_data = v2_data_for_build(&data, &schema, is_snapshot);
                    schema.init_with_db_infos_v2(target_data, loader.clone(), size);
                    return schema;
                }
                let built = cluster_session_catalog_with_templates(
                    loaded,
                    auto_ids.as_ref(),
                    previous,
                    Some(cached_table_session.as_ref()),
                );
                let mut schema = built.catalog;
                schema.set_masking_policy_factory(Arc::clone(&masking_factory));
                schema.set_skipped_tables(built.skipped);
                schema
            }
        }));
        global_vars.register_set_global_hook(tidb_vardef::tidb_vars::TIDB_SCHEMA_CACHE_SIZE, Arc::new({
            let transactions = transactions.clone();
            let data = catalog.data.clone();
            move |value| {
                let bytes = tidb_variable::varsutil::parse_byte_size(value).map(|(bytes, _)| bytes)
                    .or_else(|| value.parse::<u64>().ok()).ok_or_else(|| "invalid schema cache size".to_owned())?;
                let ctx = tidb_kv::with_internal_source_type(&tidb_gocontext::Context::background(), tidb_kv::INTERNAL_TXN_DDL);
                tidb_kv::run_in_new_txn(&ctx, transactions.store(), true, |_, txn| {
                    tidb_meta::transaction::Mutator::new(tidb_meta::transaction::KvTransaction::new(txn))
                        .set_schema_cache_size(bytes)?;
                    Ok(())
                })
                .map_err(|error| error.to_string())?;
                if bytes > 0 { data.set_cache_capacity(bytes); }
                Ok(())
            }
        }));
        let stats_handle = Arc::new(tidb_stats_handle::Handle::new(
            stats_lease,
            Arc::new(crate::sys_session::DomainStatsPool(Arc::clone(&schema_builder_domain))),
            stats,
        ));
        stats_handle.start_worker();
        let data_lock_waits = Arc::new(ClusterDataLockWaits {
            store: transactions.kv_storage(),
        });
        let (expensive_query_exit, expensive_query_exited) = tidb_goruntime::chan::unbounded();
        Self {
            store_keyspace: std::sync::OnceLock::new(),
            cross_ks_runtimes: std::sync::OnceLock::new(),
            unprefixed_etcd_client: std::sync::OnceLock::new(),
            sys_session_opener,
            transactions,
            bindings: BindingHandleSlot::default(),
            statistics: tidb_goruntime::sync::Mutex::default(),
            global_config_syncer: None,
            binding_session_factory: Weak::new(),
            schema_builder_domain,
            data_lock_waits,
            ddl,
            catalog,
            privileges,
            pushdown_blacklists: Default::default(),
            processes: ProcessRegistry::default(),
            auto_ids,
            mpp_client: None,
            kv_client: None,
            server_info: None,
            server_identity: None,
            // A node installs its own (`with_connection_ids`), whose pool of
            // 32-bit IDs takes 8 MB.
            connection_ids: Arc::new(tidb_globalconn::SimpleAllocator::new()),
            cluster_topology: None,
            session_services: std::sync::OnceLock::new(),
            global_vars,
            boot_skipped,
            stats_handle,
            spill_storage: None,
            mem_arbitrator: None,
            schema_pins: Arc::new(tidb_ddl::schema_sync::SchemaPinRegistry::default()),
            schema_validator: None,
            stats_load_workers: std::sync::OnceLock::new(),
            region_store: None,
            take_snapshot: std::sync::OnceLock::new(),
            etcd_client: std::sync::OnceLock::new(),
            stats_usage_workers: std::sync::OnceLock::new(),
            stats_owner: None,
            advanced_sys_session_pool: std::sync::OnceLock::new(),
            dxf_session_pool: std::sync::OnceLock::new(),
            sys_session_connection_ids: Arc::new(std::sync::atomic::AtomicU64::new(1_u64 << 61)),
            ddl_notifier: std::sync::OnceLock::new(),
            ddl_event_ch: tidb_goruntime::chan::bounded(1000),
            analyze_jobs_cleanup_worker: std::sync::OnceLock::new(),
            ru_stats_writer: std::sync::OnceLock::new(),
            workload_learning_worker: std::sync::OnceLock::new(),
            telemetry_worker: std::sync::OnceLock::new(),
            store: std::sync::OnceLock::new(),
            ddl_job_history_store: std::sync::OnceLock::new(),
            auto_analyze_worker: std::sync::OnceLock::new(),
            stop_auto_analyze: std::sync::atomic::AtomicBool::new(false),
            auto_analyze_dispatcher: std::sync::OnceLock::new(),
            plan_replayer: std::sync::OnceLock::new(),
            dump_file_gc_checker: std::sync::OnceLock::new(),
            dump_file_gc_loop: std::sync::OnceLock::new(),
            extract_task_handle: std::sync::OnceLock::new(),
            runaway: std::sync::OnceLock::new(),
            ttl_job_manager: std::sync::OnceLock::new(),
            mv_service: std::sync::OnceLock::new(),
            signing_cert_loop: std::sync::OnceLock::new(),
            tiflash_compute_watch: std::sync::OnceLock::new(),
            expensive_query_handle: Arc::new(tidb_expensivequery::Handle::new(
                expensive_query_exited,
            )),
            expensive_query_exit: Mutex::new(Some(expensive_query_exit)),
            closed: std::sync::atomic::AtomicBool::new(false),
            auto_analyze_priority_queue: Arc::new(std::sync::OnceLock::new()),
            auto_analyze_refresher: std::sync::OnceLock::new(),
        }
    }

    /// Returns Go StatsHandle's single auto-analyze priority queue.
    pub fn auto_analyze_priority_queue(
        self: &Arc<Self>,
        stats_lease: Duration,
    ) -> Arc<tidb_stats_handle_autoanalyze_priorityqueue::AnalysisPriorityQueue> {
        Arc::clone(self.auto_analyze_priority_queue.get_or_init(|| {
            let source: Arc<dyn tidb_stats_handle_autoanalyze_priorityqueue::PriorityQueueSource> =
                Arc::new(ClusterPriorityQueueSource {
                    factory: Arc::downgrade(self),
                    stats_lease,
                    session_pool: self.advanced_sys_session_pool(),
                });
            tidb_stats_handle_autoanalyze_priorityqueue::AnalysisPriorityQueue::new(source)
        }))
    }



    /// Go `StatsHandle().GetPriorityQueueSnapshot()`: the refresher's
    /// queue, `priority queue not initialized` until the queue exists and
    /// has been initialized.
    pub fn get_priority_queue_snapshot(
        &self,
    ) -> Result<tidb_stats_handle_autoanalyze_priorityqueue::PriorityQueueSnapshot, String> {
        match self.auto_analyze_priority_queue.get() {
            Some(queue) => queue.snapshot().map_err(|error| error.to_string()),
            None => Err(tidb_stats_handle_autoanalyze_priorityqueue::QueueError::NotInitialized.to_string()),
        }
    }

    /// Returns Go StatsHandle's single auto-analyze refresher.
    pub fn auto_analyze_refresher(
        self: &Arc<Self>,
        stats_lease: Duration,
    ) -> Arc<Mutex<tidb_stats_handle_autoanalyze_refresher::Refresher>> {
        Arc::clone(self.auto_analyze_refresher.get_or_init(|| {
            let concurrency = self
                .global_vars
                .get(tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_CONCURRENCY)
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(tidb_vardef::defaults::DEF_TIDB_AUTO_ANALYZE_CONCURRENCY as usize);
            Arc::new(Mutex::new(
                tidb_stats_handle_autoanalyze_refresher::Refresher::new(
                    self.auto_analyze_priority_queue(stats_lease),
                    concurrency,
                ),
            ))
        }))
    }

    /// Go `statsHandle.Get`: the cached statistics of a physical table.
    fn stats_cache_get(&self, physical_id: i64) -> Option<Arc<tidb_stats::Table>> {
        self.stats_handle.cache().get(physical_id)
    }

    /// Go `statsHandle.GetNonPseudoPhysicalTableStats`.
    fn get_non_pseudo_physical_table_stats(&self, physical_id: i64) -> Option<Arc<tidb_stats::Table>> {
        self.stats_cache_get(physical_id).filter(|stats| !stats.hist_coll.pseudo)
    }

    fn auto_analyze_refresh_parameters(
        &self,
    ) -> Result<tidb_stats_handle_autoanalyze_refresher::RefreshParameters, String> {
        let get = |name| {
            self.global_vars
                .get(name)
                .map_err(|error| format!("{error:?}"))
        };
        let prune_mode = get(tidb_vardef::tidb_vars::TIDB_PARTITION_PRUNE_MODE)?;
        Ok(tidb_stats_handle_autoanalyze_refresher::RefreshParameters {
            auto_analyze_ratio: get(tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_RATIO)?,
            prune_mode: PartitionPruneMode::from_str_value(&prune_mode),
            start_time: get(tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_START_TIME)?,
            end_time: get(tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_END_TIME)?,
            max_concurrency: get(tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_CONCURRENCY)?
                .parse()
                .map_err(|error| format!("invalid auto analyze concurrency: {error}"))?,
        })
    }

    /// Go `Domain.SetupWorkloadBasedLearningWorker`: the read-table-cost
    /// worker, started after the statistics loops as Go's bootstrap does.
    pub fn setup_workload_based_learning_worker(self: &Arc<Self>) {
        if self.workload_learning_worker.get().is_some() {
            return;
        }
        let _ = self
            .workload_learning_worker
            .set(workload_learning::WorkloadLearningWorker::start(self));
    }

    /// Go `Domain.TelemetryLoop`, which `BootstrapSession` starts only when
    /// the configuration enables telemetry.
    pub fn telemetry_loop(self: &Arc<Self>) {
        if self.telemetry_worker.get().is_some() {
            return;
        }
        if let Some(worker) = telemetry::TelemetryWorker::start(self) {
            let _ = self.telemetry_worker.set(worker);
        }
    }

    /// Go `Domain.WatchTiFlashComputeNodeChange`: `invalidate` drops the
    /// store's cached TiFlash compute nodes (Go
    /// `RegionCache.InvalidateTiFlashComputeStores`).
    ///
    /// # Errors
    ///
    /// The loop's goroutine cannot start.
    pub fn watch_tiflash_compute_node_change(
        &self,
        etcd: Option<&tidb_pd_client::EtcdClient>,
        invalidate: Arc<dyn Fn() + Send + Sync>,
    ) -> std::io::Result<()> {
        let watch = tiflash_compute_watch::TiFlashComputeWatch::start(etcd, invalidate)?;
        let _ = self.tiflash_compute_watch.set(watch);
        Ok(())
    }

    /// Go `Domain.LoadSigningCertLoop`: binds the session-token signing
    /// certificate and reloads it periodically so a rotated one is picked up.
    pub fn load_signing_cert_loop(&self, signing_cert: &str, signing_key: &str) {
        tidb_sessionstates::set_cert_path(signing_cert);
        tidb_sessionstates::set_key_path(signing_key);
        let _ = self
            .signing_cert_loop
            .get_or_init(|| DomainLoop::spawn("load-signing-cert-loop", "LoadSigningCertLoop", load_signing_cert_loop));
    }

    /// Go `statsReadWriter.DumpStatsToJSON` without a history executor
    /// (`DumpStatsToJSONBySnapshot` at snapshot 0): a partitioned table's
    /// partitions are dumped under static pruning or `dump_partition_stats`,
    /// its global stats under `global`.
    pub fn dump_stats_to_json(
        &self,
        database_name: &str,
        table: &tidb_model::table_info::TableInfo,
        dump_partition_stats: bool,
    ) -> Result<Option<tidb_stats_util::JsonTable>, String> {
        let handle = ClusterStatsReadWriter {
            transactions: Arc::clone(&self.transactions),
            catalog: Arc::clone(&self.catalog),
            global_vars: self.global_vars.clone(),
            auto_ids: Arc::clone(&self.auto_ids),
            domain: self.binding_session_factory.clone(),
        };
        // Go `util.GetCurrentPruneMode`.
        let prune_mode = self
            .global_vars
            .get(tidb_vardef::tidb_vars::TIDB_PARTITION_PRUNE_MODE)
            .map_err(|error| format!("{error:?}"))?;
        let is_dynamic_mode = PartitionPruneMode::from_str_value(&prune_mode) == PartitionPruneMode::Dynamic;
        let Some(partition) = table.get_partition_info() else {
            return handle.table_json(database_name, table, table.id);
        };
        let mut partitions = std::collections::BTreeMap::new();
        if !is_dynamic_mode || dump_partition_stats {
            for definition in partition.read().definitions.snapshot() {
                if let Some(json) = handle.table_json(database_name, table, definition.id)? {
                    partitions.insert(definition.name.lowercase().to_owned(), Some(json));
                }
            }
        }
        if let Some(global) = handle.table_json(database_name, table, table.id)? {
            partitions.insert(tidb_stats_util::TIDB_GLOBAL_STATS.to_owned(), Some(global));
        }
        Ok(Some(tidb_stats_util::JsonTable {
            database_name: database_name.to_owned(),
            table_name: table.name.lowercase().to_owned(),
            partitions: Some(partitions),
            ..tidb_stats_util::JsonTable::default()
        }))
    }

    /// Go `statsReadWriter.PersistStatsBySnapshot`: each partition's
    /// statistics at `snapshot` and then the global ones (or the table's),
    /// handed to `persist` with the physical ID; a partition without
    /// statistics is skipped.
    ///
    /// # Errors
    /// A read error, or `persist`'s.
    pub fn persist_stats_by_snapshot(
        &self,
        database_name: &str,
        table: &tidb_model::table_info::TableInfo,
        snapshot: u64,
        persist: &mut dyn FnMut(Option<tidb_stats_util::JsonTable>, i64) -> Result<(), String>,
    ) -> Result<(), String> {
        let handle = ClusterStatsReadWriter {
            transactions: Arc::clone(&self.transactions),
            catalog: Arc::clone(&self.catalog),
            global_vars: self.global_vars.clone(),
            auto_ids: Arc::clone(&self.auto_ids),
            domain: self.binding_session_factory.clone(),
        };
        let Some(partition) = table.get_partition_info() else {
            let json = handle.table_json_at(database_name, table, table.id, snapshot)?;
            return persist(json, table.id);
        };
        for definition in partition.read().definitions.snapshot() {
            if let Some(json) = handle.table_json_at(database_name, table, definition.id, snapshot)? {
                persist(Some(json), definition.id)?;
            }
        }
        if let Some(global) = handle.table_json_at(database_name, table, table.id, snapshot)? {
            persist(Some(global), table.id)?;
        }
        Ok(())
    }

    /// Go `statsHandle.SPool()`: the domain's system sessions.
    fn stats_session_pool(&self) -> Result<Arc<crate::sys_session::DomainSysSessionPool>, String> {
        self.binding_session_factory
            .upgrade()
            .map(|domain| domain.advanced_sys_session_pool())
            .ok_or_else(|| "cluster session factory is stopped".to_owned())
    }

    /// Go `statsAnalyze.DeleteAnalyzeJobs`.
    pub fn delete_analyze_jobs(&self, cutoff: tidb_datatype::Time) -> Result<(), String> {
        let pool = self.stats_session_pool()?;
        let update_time = go_time_format(cutoff)?;
        tidb_stats_handle_util::call_with_sctx(
            pool.as_ref(),
            |sctx| {
                tidb_stats_handle_util::exec_rows(
                    sctx,
                    "DELETE FROM mysql.analyze_jobs WHERE update_time < CONVERT_TZ(%?, '+00:00', @@TIME_ZONE)",
                    &[tidb_sqlescape::SqlArg::from(update_time.as_str())],
                )?;
                Ok(())
            },
            &[],
        )
        .map_err(|error| error.to_string())
    }

    /// Go `statsAnalyze.CleanupCorruptedAnalyzeJobsOnCurrentInstance` /
    /// `CleanupCorruptedAnalyzeJobsOnCurrentInstance`: this instance's
    /// pending or running jobs whose process no longer runs ANALYZE are
    /// failed, in one transaction.
    pub fn cleanup_corrupted_analyze_jobs_on_current_instance(
        &self,
        cutoff: tidb_datatype::Time,
    ) -> Result<(), String> {
        let syncer = self
            .server_info
            .as_ref()
            .ok_or_else(|| "server info is not initialized".to_owned())?;
        let local = syncer.get_local_server_info();
        let instance = tidb_domain_serverinfo::serverinfo_syncer::join_host_port(
            &local.static_info.ip,
            local.static_info.port,
        );
        let current_running_process_ids = self
            .processes
            .snapshot()
            .into_iter()
            .filter_map(|process| {
                process
                    .info
                    .as_deref()
                    .is_some_and(is_analyze_table_sql)
                    .then_some(process.id)
            })
            .collect::<HashSet<_>>();
        let pool = self.stats_session_pool()?;
        let ten_minutes_ago = go_time_format(cutoff)?;
        tidb_stats_handle_util::call_with_sctx(
            pool.as_ref(),
            |sctx| {
                use tidb_sqlescape::SqlArg;
                let (rows, _) = tidb_stats_handle_util::exec_rows(
                    sctx,
                    SELECT_ANALYZE_JOBS_ON_CURRENT_INSTANCE_SQL,
                    &[SqlArg::from(instance.as_str()), SqlArg::from(ten_minutes_ago.as_str())],
                )?;
                let job_ids: Vec<String> = rows
                    .iter()
                    .filter(|row| {
                        Some(row.get_uint64(1)).filter(|_| !row.is_null(1)).is_some_and(|process_id| {
                            !current_running_process_ids.contains(&process_id)
                        })
                    })
                    .map(|row| row.get_uint64(0).to_string())
                    .collect();
                batch_fail_analyze_jobs(sctx, &job_ids, "clean up the potentially corrupted analyze jobs from current instance")
            },
            &[tidb_stats_handle_util::FLAG_WRAP_TXN],
        )
        .map_err(|error| error.to_string())
    }

    /// Go `statsAnalyze.CleanupCorruptedAnalyzeJobsOnDeadInstances`: the
    /// pending or running jobs of instances no longer registered are failed,
    /// in one transaction.
    pub fn cleanup_corrupted_analyze_jobs_on_dead_instances(
        &self,
        cutoff: tidb_datatype::Time,
    ) -> Result<(), String> {
        let syncer = self
            .server_info
            .as_ref()
            .ok_or_else(|| "server info is not initialized".to_owned())?;
        let pool = self.stats_session_pool()?;
        let ten_minutes_ago = go_time_format(cutoff)?;
        tidb_stats_handle_util::call_with_sctx(
            pool.as_ref(),
            |sctx| {
                use tidb_sqlescape::SqlArg;
                let (rows, _) = tidb_stats_handle_util::exec_rows(
                    sctx,
                    SELECT_ANALYZE_JOBS_SQL,
                    &[SqlArg::from(ten_minutes_ago.as_str())],
                )?;
                if rows.is_empty() {
                    return Ok(());
                }
                let mut instances = syncer
                    .get_all_server_info()
                    .map_err(crate::sys_session::stats_session_error)?
                    .into_values()
                    .map(|info| {
                        tidb_domain_serverinfo::serverinfo_syncer::join_host_port(
                            &info.static_info.ip,
                            info.static_info.port,
                        )
                    })
                    .collect::<HashSet<_>>();
                if tidb_config_kerneltype::is_next_gen() {
                    // A job can also run on a DXF service node, which is not a server of this keyspace. Its node
                    // ID is also IP:Port. On a list error the function returns: it marks no live job as failed.
                    let nodes = tidb_dxf_storage::get_dxf_svc_task_mgr()?
                        .get_all_nodes(&tidb_kv::with_internal_source_type(
                            &tidb_gocontext::Context::background(),
                            tidb_kv::INTERNAL_TXN_STATS_FOREGROUND_PRIORITY,
                        ))?;
                    instances.extend(nodes.into_iter().map(|node| node.id));
                }
                let job_ids: Vec<String> = rows
                    .iter()
                    .filter(|row| {
                        let instance = row.get_string(1);
                        !instances.contains(&instance)
                    })
                    .map(|row| row.get_uint64(0).to_string())
                    .collect();
                batch_fail_analyze_jobs(sctx, &job_ids, "clean up the potentially corrupted analyze jobs from dead instances")
            },
            &[tidb_stats_handle_util::FLAG_WRAP_TXN],
        )
        .map_err(|error| error.to_string())
    }

    /// Go `statsGCImpl.GCStats`: `storage.GCStats` on one of the statistics
    /// handle's sessions, against the latest schema.
    pub fn gc_stats(&self, stats_lease: Duration, ddl_lease: Duration) -> Result<(), String> {
        let result = self.gc_stats_on_pool(stats_lease.max(ddl_lease));
        self.check_auto_analyze_windows_at(Utc::now());
        result
    }

    fn gc_stats_on_pool(&self, lease: Duration) -> Result<(), String> {
        let pool = self.stats_session_pool()?;
        let catalog = self.catalog.get_latest();
        tidb_stats_handle_util::call_with_sctx(
            pool.as_ref(),
            |sctx| {
                tidb_stats_handle_storage::gc::gc_stats(sctx, lease, &|physical_id| {
                    catalog.physical_table_info_by_id(physical_id)
                })
            },
            &[],
        )
        .map_err(|error| error.to_string())
    }

    /// Go `Domain.CheckAutoAnalyzeWindows` at `now`: outside the window, kills
    /// the running auto analyzes.
    pub fn check_auto_analyze_windows_at(&self, now: chrono::DateTime<Utc>) {
        let window = self.stats_session_pool().and_then(|pool| {
            pool.with_session(|se| {
                se.with_session_context(|sctx| Ok(tidb_stats_handle_autoanalyze::check_auto_analyze_window(sctx, now)))
            })
            .map_err(|error| error.to_string())
        });
        let (start, end) = match window {
            Ok((_, _, true)) => return,
            Ok((start, end, false)) => (start, end),
            Err(error) => {
                tidb_logutil::bg_logger().warn("get system session failed", &[tidb_logutil::zap_error(error)]);
                return;
            }
        };
        for process_id in tidb_stats_handle_util::GLOBAL_AUTO_ANALYZE_PROCESS_LIST.all() {
            tidb_stats_handle_logutil::stats_logger().warn(
                "Kill auto analyze process because it exceeded the window",
                &[
                    tidb_log::Field::uint("processID", process_id),
                    tidb_log::Field::string(
                        "now",
                        tidb_log::format_time(
                            &now.with_timezone(&chrono::Local).fixed_offset(),
                        ),
                    ),
                    tidb_log::Field::string("start", start.clone()),
                    tidb_log::Field::string("end", end.clone()),
                ],
            );
            self.processes.kill(process_id, true);
        }
    }

    /// Starts Go Domain's usage workers after the factory has stable `Arc`
    /// ownership. Index GC runs for every lease; delta and column dumps run
    /// only for a positive lease.
    pub fn start_stats_usage_workers(self: &Arc<Self>, lease: crate::node_config::StatsLease) {
        if self.stats_usage_workers.get().is_some() {
            return;
        }
        let _ = self
            .stats_usage_workers
            .set(StatsUsageWorkers::start(self, lease));
    }

    /// Starts pinned Go `analyzeJobsCleanupWorker`. Go starts it only when
    /// `statsLease > 0`; zero and negative leases return before this worker.
    pub fn start_analyze_jobs_cleanup_worker(
        self: &Arc<Self>,
        lease: crate::node_config::StatsLease,
    ) {
        let crate::node_config::StatsLease::Positive(lease) = lease else {
            return;
        };
        if self.analyze_jobs_cleanup_worker.get().is_some() {
            return;
        }
        let _ = self
            .analyze_jobs_cleanup_worker
            .set(AnalyzeJobsCleanupWorker::start(self, lease));
    }

    /// Starts Go `Domain.requestUnitsWriterLoop` over `rm_client`, Go
    /// `do.GetPDClient()`.
    pub fn start_ru_stats_writer(self: &Arc<Self>, rm_client: Arc<dyn tikv_client::pd_resource_group::controller::ResourceGroupProvider>) {
        self.ru_stats_writer.get_or_init(|| ru_stats::request_units_writer_loop(self, rm_client));
    }

    /// Sets Go `Domain.store`, which the DDL job history is read through too.
    pub fn install_store<S>(
        &self,
        opener: Arc<tidb_store_driver_txn::transaction::TikvStorage<S>>,
        ddl_session_pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
    ) where
        S: tidb_store_driver_txn::transaction::StoreClient + 'static,
    {
        let _ = self.store.set(Arc::clone(&opener) as Arc<dyn tidb_kv::kv_storage::Storage>);
        let _ = self.ddl_job_history_store.set(Arc::new(
            ddl_job_history_store::ClusterDdlJobHistoryStore::new(opener, ddl_session_pool),
        ));
    }

    /// Starts pinned Go `autoAnalyzeWorker`. Like Go, only a positive stats
    /// lease starts it; every tick checks the process switch and ownership.
    pub fn start_auto_analyze_worker(self: &Arc<Self>, lease: crate::node_config::StatsLease) {
        let crate::node_config::StatsLease::Positive(lease) = lease else {
            return;
        };
        if self.auto_analyze_worker.get().is_some() {
            return;
        }
        let _ = self
            .auto_analyze_worker
            .set(AutoAnalyzeWorker::start(self, lease));
    }

    /// Go `Domain.StopAutoAnalyze`: the auto-analyze worker launches no new
    /// jobs.
    pub fn stop_auto_analyze(&self) {
        self.stop_auto_analyze.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Go `Domain.AutoAnalyzeStopped`: whether [`Self::stop_auto_analyze`] was
    /// called. A graceful shutdown calls it before it kills the sys processes,
    /// so a killed process can see the shutdown.
    #[must_use]
    pub fn auto_analyze_stopped(&self) -> bool {
        self.stop_auto_analyze.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Go `Domain.SetAutoAnalyzeDispatcher`: installs the dispatcher of the
    /// auto-analyze statements.
    pub fn set_auto_analyze_dispatcher(&self, dispatcher: Arc<dyn tidb_stats_handle_autoanalyze_exec::Dispatcher>) {
        let _ = self.auto_analyze_dispatcher.set(dispatcher);
    }

    /// The dispatcher [`Self::set_auto_analyze_dispatcher`] installed.
    #[must_use]
    pub fn auto_analyze_dispatcher(&self) -> Option<&dyn tidb_stats_handle_autoanalyze_exec::Dispatcher> {
        self.auto_analyze_dispatcher.get().map(|dispatcher| &**dispatcher)
    }

    /// The process-ID generator Go's domain hands its stats handle
    /// (`NextConnID` and `ReleaseConnID`): the ID names this node's server ID,
    /// so `KILL` routes it here.
    #[must_use]
    pub fn auto_analyze_proc_id_generator(&self) -> impl tidb_stats_handle_util::AutoAnalyzeProcIdGenerator + 'static {
        let ids = self.next_conn_id();
        let released = Arc::clone(&ids);
        tidb_stats_handle_util::Generator::new(move || ids.next_id(), move |id| released.release(id))
    }

    /// Go `Domain.SysProcTracker`.
    #[must_use]
    pub fn sys_proc_tracker(&self) -> Arc<dyn tidb_sqlexec::Tracker> {
        Arc::new(SysProcesses(self.processes()))
    }

    /// One tick of Go's auto-analyze loop: runs auto analyze when
    /// `run_auto_analyze` and the window allows it.
    pub fn handle_auto_analyze_tick(
        self: &Arc<Self>,
        run_auto_analyze: bool,
        stats_lease: Duration,
    ) {
        let is_owner = self
            .stats_owner
            .as_ref()
            .is_some_and(|owner| owner.is_owner());
        if !run_auto_analyze || !is_owner {
            if let Some(refresher) = self.auto_analyze_refresher.get() {
                refresher
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .close_priority_queue();
            }
            return;
        }
        // A tick during the shutdown must not start another analyze, which
        // would hold up the exit (Go issue 41318).
        if !self.auto_analyze_stopped() {
            self.handle_auto_analyze(stats_lease);
        }
    }

    /// Go `HandleAutoAnalyze`: whether an analyze was started.
    pub fn handle_auto_analyze(self: &Arc<Self>, stats_lease: Duration) -> bool {
        let Ok(parameters) = self.auto_analyze_refresh_parameters() else {
            return false;
        };
        let refresher = self.auto_analyze_refresher(stats_lease);
        // Go `handleAutoAnalyze` recovers, so its loop goes on.
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut refresher = refresher.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            // During the test, we need to fetch all DML changes before analyzing the highest priority tables.
            if tidb_intest::in_test() {
                refresher.process_dml_changes_for_test();
                refresher.requeue_must_retry_jobs_for_test();
            }
            let analyzed = refresher.analyze_highest_priority_tables(&parameters);
            // During the test, we need to wait for the auto analyze job to be finished.
            if tidb_intest::in_test() {
                refresher.wait_auto_analyze_finished_for_test();
            }
            analyzed
        }))
        .unwrap_or_else(|panic| {
            tidb_stats_handle_logutil::stats_logger().error(
                "HandleAutoAnalyze panicked",
                &[tidb_logutil::panic_field("recover", &*panic), tidb_logutil::zap_stack()],
            );
            false
        })
    }

    /// Go `Domain.StatsHandle`.
    #[must_use]
    pub fn stats_handle(&self) -> &Arc<tidb_stats_handle::Handle> {
        &self.stats_handle
    }

    /// Installs Go `executor.TakeSnapshot`, once.
    pub fn set_take_snapshot(
        &self,
        take_snapshot: std::sync::Arc<dyn Fn() -> Result<(), tidb_terror::MysqlError> + Send + Sync>,
    ) -> Result<(), std::sync::Arc<dyn Fn() -> Result<(), tidb_terror::MysqlError> + Send + Sync>> {
        self.take_snapshot.set(take_snapshot)
    }

    /// Go `Domain.store.GetKeyspace`: set from the actual store during initialization.
    pub fn install_store_keyspace(&self, keyspace: String) {
        self.store_keyspace.set(keyspace).expect("store identity installed once");
    }

    /// Go `Domain.Store().GetKeyspace`; embedded API-V1 stores have no name.
    pub fn store_keyspace(&self) -> &str {
        self.store_keyspace.get().map_or("", String::as_str)
    }

    /// Go `Domain.Init`: retains a handle without a keyspace namespace.
    pub fn install_unprefixed_etcd_client(&self, client: Arc<tidb_pd_client::EtcdClient>) {
        let _ = self.unprefixed_etcd_client.set(client);
    }

    /// Go `Domain.GetUnprefixedEtcdClient`.
    pub fn unprefixed_etcd_client(&self) -> Option<Arc<tidb_pd_client::EtcdClient>> {
        self.unprefixed_etcd_client.get().cloned()
    }

    /// Installs Go `Domain.etcdClient`, once.
    pub fn install_etcd_client(&self, client: Arc<tidb_pd_client::EtcdClient>) {
        let _ = self.etcd_client.set(client);
    }

    /// Go `Domain.GetEtcdClient`.
    pub fn etcd_client(&self) -> Option<Arc<tidb_pd_client::EtcdClient>> {
        self.etcd_client.get().cloned()
    }

    /// Replaces the factory's pin registry with the node-owned one the
    /// schema-sync acknowledger reads.
    #[must_use]
    pub fn with_schema_pins(mut self, pins: Arc<tidb_ddl::schema_sync::SchemaPinRegistry>) -> Self {
        self.schema_pins = pins;
        self
    }

    /// Binds the node's schema validator, so every session's commit carries
    /// Go's schema lease check.
    pub fn with_schema_validator(mut self, validator: Arc<SchemaValidator>) -> Self {
        self.schema_validator = Some(validator);
        self
    }

    /// The node's spill storage (Go `config.TempDir` quota).
    pub fn with_spill_storage(
        mut self,
        spill_storage: Arc<tidb_spill_storage::SpillStorage>,
    ) -> Self {
        self.spill_storage = Some(spill_storage);
        self
    }

    /// Installs the process memory authority inherited by every session.
    #[must_use]
    pub fn with_mem_arbitrator(
        mut self,
        arbitrator: Arc<tidb_memory::MemArbitrator>,
    ) -> Self {
        self.mem_arbitrator = Some(arbitrator);
        self
    }

    /// Gives this node's sessions the store's TiFlash MPP client (Go
    /// `kv.Storage.GetMPPClient()`), which serves their TiFlash reads.
    #[must_use]
    pub fn with_mpp_client(mut self, mpp: Arc<dyn tidb_kv::MppClient>) -> Self {
        self.mpp_client = Some(mpp);
        self
    }

    /// Gives this node's sessions the store's coprocessor client (Go
    /// `kv.Storage.GetClient()`), which serves their base-table scans, so a
    /// `WHERE` is evaluated at the region instead of after the range's bytes
    /// have crossed the network.
    ///
    /// The staged-write half is untouched: a session's uncommitted rows are
    /// merged client-side and re-tested by the same predicate (see
    /// the executor's `remote_scan`).
    #[must_use]
    pub fn with_kv_client(mut self, client: Arc<dyn tidb_kv::Client>) -> Self {
        self.kv_client = Some(client);
        self
    }

    /// Hands every session the store's regions (Go `kv.SplittableStore`
    /// and the region cache).
    #[must_use]
    pub fn with_region_store(
        mut self,
        regions: Arc<dyn tidb_kv::region_map::RegionStore>,
    ) -> Self {
        self.region_store = Some(regions);
        self
    }

    /// Shares the leased numeric identity with connection allocation and admission.
    #[must_use]
    pub fn with_server_identity(
        mut self,
        identity: Option<Arc<tidb_domain::server_id::ServerIdAuthority>>,
    ) -> Self {
        self.server_identity = identity;
        self
    }

    /// Installs the node's connection-ID allocator, built from the node's
    /// configuration and server identity (see
    /// [`crate::connection_ids::new_connection_id_allocator`]).
    #[must_use]
    pub fn with_connection_ids(
        mut self,
        connection_ids: Arc<dyn tidb_globalconn::Allocator + Send + Sync>,
    ) -> Self {
        self.connection_ids = connection_ids;
        self
    }

    /// Go `Domain.NextConnID` / `ReleaseConnID`, over the node's one
    /// connection-ID allocator.
    pub fn next_conn_id(
        &self,
    ) -> Arc<dyn tidb_globalconn::Allocator + Send + Sync> {
        Arc::clone(&self.connection_ids)
    }

    /// Binds server information for publication and cluster discovery.
    #[must_use]
    pub fn with_server_info(mut self, syncer: Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>) -> Self {
        self.cluster_topology = Some(Arc::new(
            tidb_domain::cluster_topology::ClusterTopology::new(Arc::clone(&syncer), None),
        ));
        // Go `ddl.Start`: `variable.RegisterStatistics(d)`, whose id is this
        // server's.
        self.register_statistics(Arc::new(tidb_ddl::stat::DdlStatistics {
            id: syncer.get_local_server_info().static_info.id.clone(),
            catalog: Arc::clone(&self.catalog),
        }));
        self.server_info = Some(syncer);
        self
    }

    /// Go `variable.RegisterStatistics`, kept for the domain's close.
    fn register_statistics(&self, statistics: Arc<dyn tidb_variable::statusvar::Statistics>) {
        tidb_variable::statusvar::register_statistics(Arc::clone(&statistics));
        self.statistics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(statistics);
    }

    /// Shares topology with every session.
    #[must_use]
    pub fn with_cluster_topology(
        mut self,
        topology: Arc<tidb_domain::cluster_topology::ClusterTopology>,
    ) -> Self {
        self.cluster_topology = Some(topology);
        self
    }

    /// Binds Go Domain's `/tidb/stats/owner` manager.
    #[must_use]
    pub fn with_stats_owner(mut self, owner: Arc<dyn tidb_owner::Manager>) -> Self {
        self.stats_owner = Some(owner);
        self
    }

    /// Go `UpdateTableStatsLoop`'s owner half, once the factory has reached
    /// its stable process lifetime: `tidb_enable_stats_owner` rules this
    /// domain's owner, which campaigns now if the variable is on.
    pub fn start_stats_owner(self: &Arc<Self>, stats_lease: crate::node_config::StatsLease) -> Result<(), String> {
        self.listen_to_stats_owner(stats_lease)?;
        let domain = Arc::downgrade(self);
        // Go `enableStatsOwner` / `disableStatsOwner`.
        tidb_variable::domain_slots::set_stats_owner_switch(Arc::new(move |enable| {
            let Some(domain) = domain.upgrade() else {
                return Ok(());
            };
            let Some(owner) = &domain.stats_owner else {
                return Ok(());
            };
            if !enable {
                // disable campaign by interrupting campaignLoop
                owner.campaign_cancel();
            } else if !owner.is_owner() {
                owner.campaign_owner(&[]).map_err(tidb_terror::MysqlError::unknown)?;
            }
            Ok(())
        }));
        if tidb_config::config_tree::config::get_global_config().instance.tidb_enable_stats_owner.load() {
            self.campaign_stats_owner(stats_lease)?;
        }
        Ok(())
    }

    /// Campaigns the statistics owner.
    pub fn campaign_stats_owner(
        self: &Arc<Self>,
        stats_lease: crate::node_config::StatsLease,
    ) -> Result<(), String> {
        let owner = self.listen_to_stats_owner(stats_lease)?;
        owner.campaign_owner(&[]).inspect_err(|error| {
            tidb_logutil::bg_logger().warn("campaign owner failed", &[tidb_logutil::zap_error(error)]);
        })
    }

    /// Go `do.statsOwner.SetListener(owner.NewListenersWrapper(do.ddlNotifier))`.
    fn listen_to_stats_owner(
        self: &Arc<Self>,
        stats_lease: crate::node_config::StatsLease,
    ) -> Result<&Arc<dyn tidb_owner::Manager>, String> {
        let owner = self
            .stats_owner
            .as_ref()
            .ok_or_else(|| "statistics owner is not initialized".to_owned())?;
        let notifier = Arc::clone(self.ddl_notifier.get_or_init(|| {
            let mut notifier = ddl_notifier::build_notifier(
                self,
                stats_lease.reload_interval().unwrap_or(Duration::ZERO),
            );
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/domain/afterDDLNotifierCreated", &mut notifier);
            notifier
        }));
        owner.set_listener(Arc::new(tidb_owner::ListenersWrapper::new(vec![
            notifier as Arc<dyn tidb_owner::Listener>,
        ])));
        Ok(owner)
    }

    /// The boot catalog's tables this node cannot serve, with their reasons.
    #[must_use]
    pub fn boot_skipped_tables(&self) -> &[SkippedTable] {
        &self.boot_skipped
    }

    /// The catalog this node currently serves, for the status server's
    /// `/schema` routes. Go answers those from `GetLatest()` per request, so
    /// this reads the live pointer rather than a captured snapshot.
    #[must_use]
    pub fn catalog_snapshot(&self) -> tidb_infoschema::SessionExtendedInfoSchema {
        (*self.catalog.get_latest()).clone()
    }

    /// Go `Domain.GetSnapshotMeta(startTS)`: a meta reader over the store's
    /// snapshot at `start_ts`.
    #[must_use]
    pub fn get_snapshot_meta(&self, start_ts: u64) -> SnapshotMetaSnapshot {
        SnapshotMetaSnapshot::new(self.transactions.store().get_snapshot(start_ts))
    }

    /// The process list of every connection this factory has open.
    #[must_use]
    pub fn processes(&self) -> ProcessRegistry {
        self.processes.clone()
    }
}

/// Go `Domain`'s stats usage workers (`updateStatsWorker`'s dump loops).
pub struct StatsUsageWorkers {
    /// Stops the workers.
    pub stop: Arc<UsageWorkerStop>,
    /// The worker threads, joined by [`Self::stop`].
    pub threads: Mutex<Vec<tidb_goruntime::proc::JoinHandle<()>>>,
    /// Whether the delta dump runs (a positive lease), which flushes the
    /// pending deltas as it ends.
    pub flush_on_exit: bool,
}

/// One background loop of the domain, stopped and joined when dropped: Go's
/// `do.exit` and `do.wg` for that loop.
pub struct DomainWorker {
    stop: Arc<UsageWorkerStop>,
    thread: Option<tidb_goruntime::proc::JoinHandle<()>>,
}

impl DomainWorker {
    fn new(stop: Arc<UsageWorkerStop>, thread: tidb_goruntime::proc::JoinHandle<()>) -> Self {
        Self { stop, thread: Some(thread) }
    }
}

impl Drop for DomainWorker {
    fn drop(&mut self) {
        self.stop.stop();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Go `Domain.analyzeJobsCleanupWorker`.
pub struct AnalyzeJobsCleanupWorker(#[allow(dead_code)] DomainWorker);

/// Go `Domain.autoAnalyzeWorker`.
pub struct AutoAnalyzeWorker(#[allow(dead_code)] DomainWorker);

impl AutoAnalyzeWorker {
    fn start(factory: &Arc<Domain>, stats_lease: Duration) -> Self {
        let stop = Arc::new(UsageWorkerStop::default());
        let weak = Arc::downgrade(factory);
        let running = Arc::clone(&stop);
        let thread = tidb_worker_stack::sql_worker_thread("auto-analyze")
            .spawn(tidb_util::misc::recovered("domain", "autoAnalyzeWorker", tidb_util::misc::logged_exit(tidb_stats_handle_logutil::stats_logger(), "autoAnalyzeWorker exited.", move || loop {
                if running.wait(stats_lease) {
                    return;
                }
                let Some(factory) = weak.upgrade() else {
                    return;
                };
                factory.handle_auto_analyze_tick(
                    tidb_vardef::RUN_AUTO_ANALYZE.load(std::sync::atomic::Ordering::SeqCst),
                    stats_lease,
                );
            })))
            .expect("auto-analyze worker spawns");
        Self(DomainWorker::new(stop, thread))
    }
}

impl AnalyzeJobsCleanupWorker {
    fn start(factory: &Arc<Domain>, stats_lease: Duration) -> Self {
        let stop = Arc::new(UsageWorkerStop::default());
        let weak = Arc::downgrade(factory);
        let running = Arc::clone(&stop);
        let thread = tidb_worker_stack::sql_worker_thread("analyze-jobs-cleanup")
            .spawn(tidb_util::misc::recovered("domain", "analyzeJobsCleanupWorker", tidb_util::misc::logged_exit(tidb_logutil::bg_logger(), "analyzeJobsCleanupWorker exited.", move || {
                let gc_interval = Duration::from_secs(60 * 60);
                let cleanup_interval = stats_lease.saturating_mul(100);
                let mut next_gc = std::time::Instant::now() + gc_interval;
                let mut next_cleanup = std::time::Instant::now() + cleanup_interval;
                loop {
                    let now = std::time::Instant::now();
                    let next = next_gc.min(next_cleanup);
                    if running.wait(next.saturating_duration_since(now)) {
                        return;
                    }
                    let Some(factory) = weak.upgrade() else {
                        return;
                    };
                    let now = std::time::Instant::now();
                    if now >= next_gc {
                        next_gc = now + gc_interval;
                        if factory
                            .stats_owner
                            .as_ref()
                            .is_some_and(|owner| owner.is_owner())
                        {
                            match timestamp_before(Duration::from_secs(7 * 24 * 60 * 60)) {
                                Ok(cutoff) => {
                                    if let Err(error) = factory.delete_analyze_jobs(cutoff) {
                                        log_gc_analyze_history_failed(error);
                                    }
                                }
                                Err(error) => log_gc_analyze_history_failed(error),
                            }
                        }
                    }
                    if now >= next_cleanup {
                        next_cleanup = now + cleanup_interval;
                        match timestamp_before(Duration::from_secs(10 * 60)) {
                            Ok(cutoff) => {
                                if let Err(error) = factory
                                    .cleanup_corrupted_analyze_jobs_on_current_instance(cutoff)
                                {
                                    log_cleanup_analyze_jobs_current_instance_failed(error);
                                }
                                if factory
                                    .stats_owner
                                    .as_ref()
                                    .is_some_and(|owner| owner.is_owner())
                                {
                                    if let Err(error) = factory
                                        .cleanup_corrupted_analyze_jobs_on_dead_instances(cutoff)
                                    {
                                        tidb_logutil::bg_logger().warn(
                                            "cleanup analyze jobs on dead instances failed",
                                            &[tidb_logutil::zap_error(error)],
                                        );
                                    }
                                }
                            }
                            Err(error) => log_cleanup_analyze_jobs_current_instance_failed(error),
                        }
                    }
                }
            })))
            .expect("analyze-jobs cleanup worker spawns");
        Self(DomainWorker::new(stop, thread))
    }
}

// Go `Domain.analyzeJobsCleanupWorker`'s lines.
pub(crate) fn log_gc_analyze_history_failed(error: impl std::fmt::Display) {
    tidb_logutil::bg_logger().warn(
        "gc analyze history failed",
        &[tidb_logutil::zap_error(error)],
    );
}

pub(crate) fn log_cleanup_analyze_jobs_current_instance_failed(error: impl std::fmt::Display) {
    tidb_logutil::bg_logger().warn(
        "cleanup analyze jobs on current instance failed",
        &[tidb_logutil::zap_error(error)],
    );
}

pub(crate) fn timestamp_before(duration: Duration) -> Result<tidb_datatype::Time, String> {
    let nanoseconds = i64::try_from(duration.as_nanos())
        .map_err(|_| "analyze-job cleanup duration is too large".to_owned())?;
    let delta = tidb_datatype::MySqlDuration::from_nanoseconds(-nanoseconds, 0)
        .map_err(|error| error.to_string())?;
    tidb_datatype::current_time::utc_now_timestamp()
        .add_duration(delta)
        .map_err(|error| error.to_string())
}

/// A stop signal a worker waits on between its rounds.
#[derive(Default)]
pub struct UsageWorkerStop {
    /// Whether the worker was told to stop.
    pub stopped: Mutex<bool>,
    /// Wakes a waiting worker.
    pub wake: Condvar,
}

impl UsageWorkerStop {
    /// Tells the workers to stop.
    pub fn stop(&self) {
        *self.stopped.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = true;
        self.wake.notify_all();
    }

    /// Waits up to `interval` for a stop; true once stopped.
    pub fn wait(&self, interval: Duration) -> bool {
        let stopped = self
            .stopped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *stopped {
            return true;
        }
        *self
            .wake
            .wait_timeout(stopped, interval)
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .0
    }
}

impl StatsUsageWorkers {
    fn start(factory: &Arc<Domain>, lease: crate::node_config::StatsLease) -> Self {
        let stop = Arc::new(UsageWorkerStop::default());
        let weak = Arc::downgrade(factory);
        let mut threads = vec![spawn_usage_worker(
            INDEX_USAGE_WORKER,
            Weak::clone(&weak),
            Arc::clone(&stop),
            Duration::from_secs(30 * 60),
        )];
        let mut flush_on_exit = false;
        if let crate::node_config::StatsLease::Positive(lease) = lease {
            flush_on_exit = true;
            let jitter = || {
                Duration::from_nanos(tidb_fastrand::uint64_n(
                    Duration::from_secs(60).as_nanos() as u64,
                ))
            };
            threads.push(spawn_usage_worker(
                DUMP_COL_STATS_USAGE_WORKER,
                Weak::clone(&weak),
                Arc::clone(&stop),
                lease.saturating_mul(100).saturating_add(jitter()),
            ));
            // Go `deltaUpdateTickerWorker`.
            let mut update_duration = lease.saturating_mul(20).saturating_add(jitter());
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/domain/deltaUpdateDuration", |_| {
                update_duration = Duration::from_secs(20);
            });
            threads.push(spawn_usage_worker(
                DELTA_UPDATE_TICKER_WORKER,
                Weak::clone(&weak),
                Arc::clone(&stop),
                update_duration,
            ));
        }
        Self {
            stop,
            threads: Mutex::new(threads),
            flush_on_exit,
        }
    }

    /// Stops and joins every usage worker; true when Go's delta worker then
    /// flushes. A later call has nothing left to stop or flush.
    pub fn stop(&self) -> bool {
        self.stop.stop();
        let threads = std::mem::take(
            &mut *self
                .threads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        let running = !threads.is_empty();
        for thread in threads {
            let _ = thread.join();
        }
        running && self.flush_on_exit
    }
}

impl Drop for StatsUsageWorkers {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Domain {
    /// Go `Domain.Close`: the DDL stops first (`ddl.Stop`, whose owner
    /// campaign is cancelled and its etcd lease revoked, so the next node
    /// owns DDL at once), then `close(do.exit)` stops the expensive-query
    /// handle, the statistics owner and auto-analyze stop and
    /// `variable.UnregisterStatistics` runs. Idempotent. `Drop` closes a
    /// domain no one closed, then releases what only the last owner can: the
    /// cross-keyspace runtimes.
    pub fn close(&self) {
        if self.closed.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        let start_time = Instant::now();
        self.ddl.stop();
        drop(
            self.expensive_query_exit
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take(),
        );
        if self.stats_usage_workers.get().is_some_and(StatsUsageWorkers::stop) {
            self.delta_update_ticker_worker_exit_preprocessing();
        }
        for statistics in self
            .statistics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
        {
            tidb_variable::statusvar::unregister_statistics(statistics);
        }
        // Positive-lease maintenance has already joined. For zero/negative
        // leases this is Go's quitStatsOwner lifetime instead.
        if let Some(owner) = &self.stats_owner {
            owner.close();
        }
        // Go `do.dxfSessionPool.Close()`: the pooled sessions hold this
        // domain, so they must go for it to drop.
        if let Some(pool) = self.dxf_session_pool.get() {
            pool.close();
        }
        if let Some(refresher) = self.auto_analyze_refresher.get() {
            refresher
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .close();
        } else if let Some(queue) = self.auto_analyze_priority_queue.get() {
            queue.close();
        }
        // Go `do.advancedSysSessionPool.Close()`, after the stats handle.
        if let Some(pool) = self.advanced_sys_session_pool.get() {
            pool.close();
        }
        tidb_logutil::bg_logger()
            .info("domain closed", &[tidb_log::Field::duration("take time", start_time.elapsed())]);
    }
}

impl Domain {
    /// Go `deltaUpdateTickerWorkerExitPreprocessing`: the pending row-count
    /// deltas reach `mysql.stats_meta` while the system sessions still run,
    /// or are given up after ten seconds.
    fn delta_update_ticker_worker_exit_preprocessing(&self) {
        // The sessions that write them need the domain, which its last
        // owner's drop no longer has.
        let Some(domain) = self.binding_session_factory.upgrade() else {
            return;
        };
        exit_preprocessing(
            "stats-delta-flush",
            move || {
                tidb_logutil::bg_logger().info("deltaUpdateTicker is going to exit, start to flush stats", &[]);
                domain.stats_handle.flush_stats();
            },
            "deltaUpdateTicker exit preprocessing finished",
            "deltaUpdateTicker exit preprocessing timeout, force exiting",
        );
    }
}

/// What a statistics worker does before it exits, given up after ten seconds.
fn exit_preprocessing(
    thread_name: &str,
    preprocess: impl FnOnce() + Send + 'static,
    finished: &str,
    timeout: &str,
) {
    let (done, ended) = tidb_goruntime::chan::bounded::<()>(1);
    let logger = tidb_logutil::bg_logger();
    let started = tidb_worker_stack::sql_worker_thread(thread_name.to_owned()).spawn(move || {
        preprocess();
        let _ = done.send(());
    });
    match started.map(|_| ended.recv_timeout(Duration::from_secs(10))) {
        Ok(Ok(())) => logger.info(finished, &[]),
        _ => logger.warn(timeout, &[]),
    }
}

impl Drop for Domain {
    fn drop(&mut self) {
        self.close();
        drop(self.cross_ks_runtimes.take());
    }
}

/// Go `statsReadWriter`: reads a table's statistics into Go's JSON form.
pub struct ClusterStatsReadWriter {
    /// The node's transactions.
    pub transactions: Arc<dyn ClusterTransactions>,
    /// The node's catalog.
    pub catalog: Arc<InfoCache>,
    /// The node's global system variables.
    pub global_vars: GlobalSysvars,
    /// The node's live row-ID allocators for new rows.
    pub auto_ids: Arc<dyn TableAutoIds>,
    /// Go `statsHandle.SPool()`'s owner: the domain whose system sessions
    /// run the handle's statements.
    pub domain: Weak<Domain>,
}

impl ClusterStatsReadWriter {
    /// Go `statsReadWriter.TableStatsToJSON` (snapshot 0): the full
    /// statistics in one wrapped transaction, then the current meta counters
    /// and predicate-column usage in another.
    fn table_json(
        &self,
        database_name: &str,
        table: &tidb_model::table_info::TableInfo,
        physical_id: i64,
    ) -> Result<Option<tidb_stats_util::JsonTable>, String> {
        self.table_json_at(database_name, table, physical_id, 0)
    }

    /// Go `statsReadWriter.TableStatsToJSON`: the statistics of one
    /// physical table at `snapshot` (0 for the latest).
    fn table_json_at(
        &self,
        database_name: &str,
        table: &tidb_model::table_info::TableInfo,
        physical_id: i64,
        snapshot: u64,
    ) -> Result<Option<tidb_stats_util::JsonTable>, String> {
        let domain = self.domain.upgrade();
        let session_pool = domain.as_ref().map(|domain| domain.advanced_sys_session_pool());
        let pool = crate::sys_session::StatsPool {
            session_pool: session_pool.as_ref(),
        };
        // `load_all` reads every item, so the lease decides nothing.
        let tbl = match &domain {
            Some(domain) => domain.stats_handle.cache().table_stats_from_storage(&pool, Duration::ZERO, table, physical_id, true, snapshot),
            None => return Err("the node's domain is closed".to_owned()),
        }
        .map_err(|error| error.message)?;
        let Some(mut tbl) = tbl else {
            return Ok(None);
        };
        let mut json = None;
        pool.call_with_sctx(
            &mut |sctx| {
                let (version, modify_count, realtime_count) =
                    tidb_stats_handle_storage::read::stats_meta_by_table_id_from_storage(
                        sctx,
                        physical_id,
                        snapshot,
                    )?;
                tbl.version = version;
                tbl.hist_coll.modify_count = modify_count;
                tbl.hist_coll.realtime_count = realtime_count;
                // Not shown in the session, so always UTC.
                let col_stats_usage =
                    tidb_stats_handle_usage_predicatecolumn::predicate_column::load_column_stats_usage_for_table(
                        sctx,
                        tidb_datatype::SessionTimeZone::utc_ref(),
                        physical_id,
                    )?;
                let predicate_columns = col_stats_usage
                    .into_iter()
                    .map(|(id, usage)| {
                        Some(tidb_stats_util::JsonPredicateColumn {
                            id: id.id,
                            last_used_at: usage.last_used_at.map(|value| value.to_string()),
                            last_analyzed_at: usage.last_analyzed_at.map(|value| value.to_string()),
                        })
                    })
                    .collect();
                json = Some(
                    tidb_stats_handle_storage::json::gen_json_table_from_stats(
                        database_name,
                        table.name.lowercase(),
                        &tbl,
                        Some(predicate_columns),
                    )
                    .map_err(|error| Box::new(error) as tidb_sqlexec::SqlExecError)?,
                );
                Ok(())
            },
            &[],
        )
        .map_err(|error| error.message)?;
        Ok(json)
    }
}

/// A goroutine of the domain which `select`s on Go's `do.exit`: dropping
/// this closes the channel and joins the goroutine.
pub struct DomainLoop {
    exit: Option<tidb_goruntime::chan::Sender<()>>,
    thread: Option<tidb_goruntime::proc::JoinHandle<()>>,
}

impl DomainLoop {
    /// Starts `run` with `do.exit`; `func_info` names it in Go's
    /// `util.Recover`.
    fn spawn(
        name: &str,
        func_info: &'static str,
        run: impl FnOnce(tidb_goruntime::chan::Receiver<()>) + Send + 'static,
    ) -> Self {
        let (exit, exited) = tidb_goruntime::chan::unbounded::<()>();
        let thread = tidb_worker_stack::sql_worker_thread(name)
            .spawn(tidb_util::misc::recovered("domain", func_info, move || run(exited)))
            .expect("a domain loop spawns");
        Self { exit: Some(exit), thread: Some(thread) }
    }
}

impl Drop for DomainLoop {
    fn drop(&mut self) {
        drop(self.exit.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Go `Domain.LoadSigningCertLoop`'s goroutine.
fn load_signing_cert_loop(exit: tidb_goruntime::chan::Receiver<()>) {
    while let Err(tidb_goruntime::chan::RecvTimeoutError::Timeout) =
        exit.recv_timeout(tidb_sessionstates::get_load_cert_interval())
    {
        tidb_sessionstates::reload_signing_cert();
    }
}

/// One of Go's workers that persist a kind of usage at every tick.
pub(crate) struct UsageWorker {
    thread_name: &'static str,
    func_info: &'static str,
    started: Option<&'static str>,
    exited: Option<&'static str>,
    failed: fn(&[tidb_log::Field]),
    action: fn(&tidb_stats_handle_usage::Tracker) -> Result<(), tidb_terror::MysqlError>,
}

/// Go `Domain.indexUsageWorker`.
const INDEX_USAGE_WORKER: UsageWorker = UsageWorker {
    thread_name: "index-usage-gc",
    func_info: "indexUsageWorker",
    started: None,
    exited: Some("indexUsageWorker exited."),
    failed: |error| tidb_stats_handle_logutil::stats_logger().error("gc index usage failed", error),
    action: tidb_stats_handle_usage::Tracker::gc_index_usage,
};

/// Go `Domain.dumpColStatsUsageWorker`.
const DUMP_COL_STATS_USAGE_WORKER: UsageWorker = UsageWorker {
    thread_name: "column-stats-usage-dump",
    func_info: "dumpColStatsUsageWorker",
    started: Some("dumpColStatsUsageWorker started."),
    exited: Some("dumpColStatsUsageWorker exited."),
    failed: |error| tidb_logutil::bg_logger().warn("dump column stats usage failed", error),
    action: tidb_stats_handle_usage::Tracker::dump_col_stats_usage_to_kv,
};

/// Go `Domain.deltaUpdateTickerWorker`.
const DELTA_UPDATE_TICKER_WORKER: UsageWorker = UsageWorker {
    thread_name: "stats-delta-dump",
    func_info: "deltaUpdateTickerWorker",
    started: Some("deltaUpdateTickerWorker started."),
    exited: None,
    failed: |error| tidb_logutil::bg_logger().warn("dump stats delta failed", error),
    action: |tracker| tracker.dump_stats_delta_to_kv(false, &[]),
};

pub(crate) fn spawn_usage_worker(
    worker: UsageWorker,
    factory: Weak<Domain>,
    stop: Arc<UsageWorkerStop>,
    interval: Duration,
) -> tidb_goruntime::proc::JoinHandle<()> {
    tidb_worker_stack::sql_worker_thread(worker.thread_name)
        .spawn(tidb_util::misc::recovered("domain", worker.func_info, move || {
            let logger = tidb_logutil::bg_logger();
            if let Some(started) = worker.started {
                logger.info(started, &[]);
            }
            while !stop.wait(interval) {
                let Some(factory) = factory.upgrade() else {
                    break;
                };
                if let Err(error) = (worker.action)(factory.stats_handle.usage()) {
                    (worker.failed)(&[tidb_logutil::zap_error(error)]);
                }
            }
            if let Some(exited) = worker.exited {
                logger.info(exited, &[]);
            }
        }))
        .expect("spawning statistics usage worker")
}

/// Go `TiDBDriver.OpenCtx`'s store-side steps: the session a server
/// connection holds, and the process authorities the driver hands it.
impl Domain {

    /// Installs the TLS manager and the TLS system variables it reports.
    pub fn install_tls_manager(
        &self,
        manager: Arc<dyn tidb_sessmgr::TlsManager>,
        variables: Vec<(&'static str, String)>,
    ) {
        self.processes.set_tls_manager(manager);
        for (name, value) in variables {
            self.global_vars.set_sys_var(name, value);
        }
    }

    /// Go `Domain.ServerIDGetter`'s authority, when the node holds a server ID.
    pub fn server_identity(&self) -> Option<Arc<tidb_domain::server_id::ServerIdAuthority>> {
        self.server_identity.clone()
    }

    /// Go `Domain.ExpensiveQueryHandle`.
    pub fn expensive_query_handle(&self) -> Arc<tidb_expensivequery::Handle> {
        Arc::clone(&self.expensive_query_handle)
    }

    /// Go `Domain.InfoSyncer().GetSessionManager()`: the node's process registry.
    pub fn session_manager(&self) -> Arc<dyn tidb_sessmgr::processinfo::Manager> {
        Arc::new(self.processes.clone())
    }
}

/// Go `priorityqueue`'s statistics source over the domain's system sessions.
pub struct ClusterPriorityQueueSource {
    /// The domain.
    pub factory: Weak<Domain>,
    /// Go `statsHandle.Lease()`.
    pub stats_lease: Duration,
    /// The domain's system sessions.
    pub session_pool: Arc<crate::sys_session::DomainSysSessionPool>,
}

impl ClusterPriorityQueueSource {
    fn factory(&self) -> Result<Arc<Domain>, String> {
        self.factory
            .upgrade()
            .ok_or_else(|| "cluster session factory is stopped".to_owned())
    }

    /// The single value `sql` selects, run on a system session.
    pub fn scalar(&self, sql: &str) -> Result<Option<tidb_datatype::Datum>, String> {
        let mut value = None;
        tidb_stats_handle_util::call_with_sctx(
            self.session_pool.as_ref(),
            |context| {
                // Go `statsutil.ExecRows(sctx, sql)`'s first row's first column.
                let (rows, _) = tidb_stats_handle_util::exec_rows(context, sql, &[])?;
                value = rows.into_iter().next().and_then(|row| row.into_iter().next());
                Ok(())
            },
            &[],
        )
        .map_err(|error| error.to_string())?;
        Ok(value)
    }
}

impl tidb_stats_handle_autoanalyze_priorityqueue::PriorityQueueSource
    for ClusterPriorityQueueSource
{
    fn get_next_check_version_with_offset(&self) -> u64 {
        self.factory().map_or(0, |factory| {
            factory.stats_handle.cache().get_next_check_version_with_offset(self.stats_lease)
        })
    }

    fn queue_session(&self) -> Result<tidb_stats_handle_autoanalyze_priorityqueue::QueueSession, String> {
        use tidb_stats_handle_autoanalyze_exec::{
            get_auto_analyze_parameters, parse_auto_analyze_ratio,
        };
        use tidb_stats_handle_autoanalyze_priorityqueue::QueueSession;
        use tidb_syssession::GetSessionVars as _;
        let mut session = None;
        tidb_stats_handle_util::call_with_sctx(
            self.session_pool.as_ref(),
            |sctx| {
                let parameters = get_auto_analyze_parameters(sctx);
                let ratio = parameters
                    .get(tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_RATIO)
                    .map_or("", String::as_str);
                let locked = tidb_stats_handle_lockstats::session_stats_lock::query_locked_tables(sctx)?;
                let (prune_mode, analyze_version) = sctx.session_vars(|vars| {
                    Ok::<_, tidb_sqlexec::SqlExecError>((
                        PartitionPruneMode::from_str_value(vars.partition_prune_mode()),
                        i32::try_from(vars.analyze_version())?,
                    ))
                })?;
                session = Some(QueueSession {
                    locked_tables: locked.into_iter().collect(),
                    prune_mode,
                    auto_analyze_ratio: parse_auto_analyze_ratio(ratio),
                    analyze_version,
                    current_ts: tidb_stats_handle_util::get_start_ts(sctx)?,
                });
                Ok(())
            },
            &[tidb_stats_handle_util::FLAG_WRAP_TXN],
        )
        .map_err(|error| error.to_string())?;
        session.ok_or_else(|| "the statistics session did not run".to_owned())
    }

    fn get_start_ts(&self) -> Result<u64, String> {
        let mut start_ts = 0;
        tidb_stats_handle_util::call_with_sctx(
            self.session_pool.as_ref(),
            |sctx| {
                start_ts = tidb_stats_handle_util::get_start_ts(sctx)?;
                Ok(())
            },
            &[tidb_stats_handle_util::FLAG_WRAP_TXN],
        )
        .map_err(|error| error.to_string())?;
        Ok(start_ts)
    }

    fn iter_user_tables(
        &self,
        current_ts: u64,
        visit: &mut (dyn FnMut(&tidb_model::TableInfo) + Send),
    ) -> Result<(), String> {
        let factory = self.factory()?;
        // A table whose database the latest schema does not have was dropped
        // with it.
        let databases: std::collections::HashSet<i64> = factory
            .catalog
            .get_latest()
            .stored_schemas()
            .iter()
            .map(|database| database.read())
            .filter(|database| !tidb_metadef::is_mem_or_sys_db(database.name.lowercase()))
            .map(|database| database.id)
            .collect();
        tidb_meta::transaction::iter_all_tables(
            factory.transactions.store(),
            current_ts,
            (tidb_cpu::get_cpu_count() / 2) as i32,
            &|| false,
            |table| {
                if databases.contains(&table.db_id) {
                    visit(table);
                }
                Ok(())
            },
        )
        .map_err(|error| error.to_string())
    }

    fn stats_cache_values(&self) -> Vec<Arc<tidb_stats::Table>> {
        self.factory().map_or_else(
            |_| Vec::new(),
            |factory| factory.stats_handle.cache().loaded_tables().values().cloned().collect(),
        )
    }

    fn stats_cache_get(&self, table_id: i64) -> Option<Arc<tidb_stats::Table>> {
        self.factory().ok()?.stats_cache_get(table_id)
    }

    fn get_non_pseudo_physical_table_stats(&self, physical_id: i64) -> Option<Arc<tidb_stats::Table>> {
        self.factory().ok()?.get_non_pseudo_physical_table_stats(physical_id)
    }

    fn table_info_by_id(&self, physical_id: i64) -> Option<tidb_model::GoShared<tidb_model::TableInfo>> {
        self.factory().ok()?.catalog.get_latest().physical_table_info_by_id(physical_id)
    }
}

impl tidb_stats_handle_autoanalyze_priorityqueue::AnalysisJobContext
    for ClusterPriorityQueueSource
{
    fn lookup_table(
        &self,
        table_id: i64,
    ) -> tidb_stats_handle_autoanalyze_priorityqueue::TableLookup {
        let Ok(factory) = self.factory() else {
            return tidb_stats_handle_autoanalyze_priorityqueue::TableLookup::TableMissing;
        };
        let catalog = factory.catalog.get_latest();
        if catalog.is_v2() {
            return match (catalog.table_info_by_id(table_id), catalog.schema_name_by_table_id(table_id)) {
                (Some(table), Some(schema_name)) => tidb_stats_handle_autoanalyze_priorityqueue::TableLookup::Found { schema_name, table: Arc::new(table.read().clone()) },
                (Some(_), None) => tidb_stats_handle_autoanalyze_priorityqueue::TableLookup::SchemaMissing,
                (None, _) => tidb_stats_handle_autoanalyze_priorityqueue::TableLookup::TableMissing,
            };
        }
        for database in &catalog.stored_schemas() {
            if let Some(table) = database
                .read().deprecated_tables
                .iter_deref()
                .find(|table| table.read().id == table_id)
            {
                return tidb_stats_handle_autoanalyze_priorityqueue::TableLookup::Found {
                    schema_name: database.read().name.original().to_owned(),
                    table: Arc::new(table.read().clone()),
                };
            }
        }
        tidb_stats_handle_autoanalyze_priorityqueue::TableLookup::TableMissing
    }

    fn last_failed_analysis_duration(
        &self,
        schema: &str,
        table: &str,
        partitions: &[String],
    ) -> Result<i64, String> {
        let schema = wrap_in_single_quotes(schema);
        let table = wrap_in_single_quotes(table);
        let sql = if partitions.is_empty() {
            format!(
                "SELECT TIMESTAMPDIFF(SECOND, start_time, CURRENT_TIMESTAMP) FROM mysql.analyze_jobs WHERE table_schema = {schema} AND table_name = {table} AND state = 'failed' AND partition_name = '' ORDER BY id DESC LIMIT 1"
            )
        } else {
            let partitions = partitions
                .iter()
                .map(|partition| wrap_in_single_quotes(partition))
                .collect::<Vec<_>>()
                .join(",");
            format!(
                "SELECT MIN(TIMESTAMPDIFF(SECOND, aj.start_time, CURRENT_TIMESTAMP)) AS min_duration FROM (SELECT MAX(id) AS max_id FROM mysql.analyze_jobs WHERE table_schema = {schema} AND table_name = {table} AND state = 'failed' AND partition_name IN ({partitions}) GROUP BY partition_name) AS latest_failures JOIN mysql.analyze_jobs aj ON aj.id = latest_failures.max_id"
            )
        };
        match self.scalar(&sql)? {
            None | Some(tidb_datatype::Datum::Null) => Ok(
                tidb_stats_handle_autoanalyze_priorityqueue::last_failed_analysis_duration(None),
            ),
            Some(tidb_datatype::Datum::Int(seconds)) => Ok(
                tidb_stats_handle_autoanalyze_priorityqueue::last_failed_analysis_duration(Some(
                    seconds,
                )),
            ),
            Some(value) => Err(format!("invalid last failed analysis duration {value:?}")),
        }
    }

    fn average_analysis_duration(
        &self,
        schema: &str,
        table: &str,
        partitions: &[String],
    ) -> Result<i64, String> {
        let schema = wrap_in_single_quotes(schema);
        let table = wrap_in_single_quotes(table);
        let predicate = if partitions.is_empty() {
            "partition_name = ''".to_owned()
        } else {
            let partitions = partitions
                .iter()
                .map(|partition| wrap_in_single_quotes(partition))
                .collect::<Vec<_>>()
                .join(",");
            format!("partition_name IN ({partitions})")
        };
        let sql = format!(
            "SELECT AVG(TIMESTAMPDIFF(SECOND, start_time, end_time)) AS avg_duration FROM (SELECT start_time, end_time FROM mysql.analyze_jobs WHERE table_schema = {schema} AND table_name = {table} AND state = 'finished' AND fail_reason IS NULL AND {predicate} ORDER BY id DESC LIMIT 5) AS recent_analyses"
        );
        match self.scalar(&sql)? {
            None | Some(tidb_datatype::Datum::Null) => {
                Ok(tidb_stats_handle_autoanalyze_priorityqueue::average_analysis_duration(None))
            }
            Some(value) => {
                let seconds = value.to_f64().map_err(|error| error.to_string())?.value;
                Ok(
                    tidb_stats_handle_autoanalyze_priorityqueue::average_analysis_duration(Some(
                        seconds,
                    )),
                )
            }
        }
    }

    fn auto_analyze(
        &self,
        stats_version: i32,
        need_version_rewrite_warning: bool,
        table_id: i64,
        sql: &str,
        arguments: &[String],
    ) -> bool {
        let mut analyzed = false;
        tidb_stats_handle_util::call_with_sctx(
            self.session_pool.as_ref(),
            |context| {
                let factory = self.factory().map_err(stats_session_error)?;
                let generator = factory.auto_analyze_proc_id_generator();
                let tracker = factory.sys_proc_tracker();
                let arguments = arguments
                    .iter()
                    .map(|argument| tidb_sqlescape::SqlArg::from(argument.as_str()))
                    .collect::<Vec<_>>();
                analyzed = tidb_stats_handle_autoanalyze_exec::new_runner(
                    &generator,
                    &tracker,
                    factory.auto_analyze_dispatcher(),
                )
                .auto_analyze(
                    context,
                    stats_version,
                    need_version_rewrite_warning,
                    table_id,
                    sql,
                    &arguments,
                );
                Ok(())
            },
            &[],
        )
        .inspect_err(|error| {
            tidb_stats_handle_logutil::stats_err_verbose_sample_logger()
                .error("Auto analyze job execution failed", &[tidb_logutil::zap_error(error)]);
        })
        .is_ok()
            && analyzed
    }

    fn auto_analyze_partition_batch_size(&self) -> usize {
        self.factory()
            .ok()
            .and_then(|factory| {
                factory
                    .global_vars
                    .get(tidb_vardef::tidb_vars::TIDB_AUTO_ANALYZE_PARTITION_BATCH_SIZE)
                    .ok()
            })
            .and_then(|value| value.parse().ok())
            .unwrap_or(tidb_vardef::defaults::DEF_TIDB_AUTO_ANALYZE_PARTITION_BATCH_SIZE as usize)
    }
}

struct ClusterExternalTimestamp(Arc<dyn tidb_kv::kv_storage::Storage>);
impl std::fmt::Debug for ClusterExternalTimestamp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ClusterExternalTimestamp")
    }
}

impl tidb_variable::vars::ExternalTimestampProvider for ClusterExternalTimestamp {
    fn get(&self) -> Result<u64, String> {
        self.0.get_oracle().get_external_timestamp()
    }
    fn set(&self, ts: u64) -> Result<(), String> {
        self.0.get_oracle().set_external_timestamp(ts)
    }
}

impl Domain {
    /// This node's DDL notifier, owning: what Go's
    /// `statstestutil.HandleNextDDLEventWithTxn` runs until the statistics
    /// subscriber has handled every pending event. The caller stops it.
    /// The domain's own DDL notifier, once the statistics owner campaign has
    /// built it (Go has one per domain: a test running a notifier of its own
    /// stops this one first).
    #[must_use]
    pub fn ddl_notifier_for_test(&self) -> Option<Arc<tidb_ddl_notifier::DdlNotifier>> {
        self.ddl_notifier.get().cloned()
    }

    /// Go `ddl.RegisterStatsHandle`: `d.ddlEventCh = h.DDLEventCh()`.
    #[must_use]
    pub fn ddl_event_sender(&self) -> tidb_goruntime::chan::Sender<tidb_ddl_notifier::SchemaChangeEvent> {
        self.ddl_event_ch.0.clone()
    }

    /// Go `Handle.DDLEventCh()`: the events a test build's DDL sent.
    #[must_use]
    pub fn ddl_event_ch(&self) -> tidb_goruntime::chan::Receiver<tidb_ddl_notifier::SchemaChangeEvent> {
        self.ddl_event_ch.1.clone()
    }

}

/// Go `Builder.factory` as `tableFromMeta` uses it: an internal session from
/// the domain's pool, never returned (Go keeps it with the cached table), as
/// its SQL executor. The session is taken at the executor's first statement:
/// images are built before the domain that owns the pool is running.
fn cached_table_session_factory(
    domain: Arc<std::sync::OnceLock<Weak<Domain>>>,
) -> Box<crate::cluster_session::CachedTableSessionFactory> {
    Box::new(move || {
        Ok(Arc::new(CachedTableSessionExecutor {
            domain: Arc::clone(&domain),
            session: std::sync::OnceLock::new(),
        }) as Arc<dyn tidb_sqlexec::SqlExecutor>)
    })
}

/// One cached table's internal session, taken from the pool at first use.
struct CachedTableSessionExecutor {
    domain: Arc<std::sync::OnceLock<Weak<Domain>>>,
    session: std::sync::OnceLock<Arc<dyn tidb_sqlexec::SqlExecutor>>,
}

impl CachedTableSessionExecutor {
    fn executor(&self) -> tidb_sqlexec::Result<&Arc<dyn tidb_sqlexec::SqlExecutor>> {
        if let Some(executor) = self.session.get() {
            return Ok(executor);
        }
        let domain = self
            .domain
            .get()
            .and_then(Weak::upgrade)
            .ok_or_else(|| crate::sys_session::stats_session_error("the domain is not running"))?;
        let session = domain.advanced_sys_session_pool().get()?;
        let executor = session.with_session_context(|context| {
            Ok::<_, tidb_syssession::SysSessionError>(tidb_syssession::SessionContext::sql_executor(
                context,
            ))
        })?;
        Ok(self.session.get_or_init(|| executor))
    }
}

impl tidb_sqlexec::SqlExecutor for CachedTableSessionExecutor {
    fn execute(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        sql: &str,
    ) -> tidb_sqlexec::Result<Vec<Box<dyn tidb_sqlexec::RecordSet>>> {
        self.executor()?.execute(context, sql)
    }

    fn execute_internal(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        sql: &str,
        arguments: &[tidb_sqlescape::SqlArg<'_>],
    ) -> tidb_sqlexec::Result<Option<Box<dyn tidb_sqlexec::RecordSet>>> {
        self.executor()?.execute_internal(context, sql, arguments)
    }

    fn execute_stmt(
        &self,
        context: &dyn tidb_sqlexec::ExecutionContext,
        statement: &tidb_ast::Stmt,
    ) -> tidb_sqlexec::Result<Option<Box<dyn tidb_sqlexec::RecordSet>>> {
        self.executor()?.execute_stmt(context, statement)
    }
}

/// Go `sysvar.go`'s GC variables: their GetGlobal / SetGlobal read and write
/// the `tikv_gc_*` rows of `mysql.tidb` (`getTiDBTableValue` /
/// `setTiDBTableValue`), which the GC worker reads.
fn register_gc_tidb_table_hooks(globals: &tidb_domain::global_sysvars::GlobalSysvars, domain: &Weak<Domain>) {
    use tidb_vardef::tidb_vars::{
        TIDB_GC_CONCURRENCY, TIDB_GC_ENABLE, TIDB_GC_LIFETIME, TIDB_GC_RUN_INTERVAL,
        TIDB_GC_SCAN_LOCK_MODE,
    };
    let tidb_table = Arc::new(TiDBTableValues(domain.clone()));
    for name in [TIDB_GC_ENABLE, TIDB_GC_RUN_INTERVAL, TIDB_GC_LIFETIME, TIDB_GC_CONCURRENCY, TIDB_GC_SCAN_LOCK_MODE] {
        let tidb_table = Arc::clone(&tidb_table);
        globals.register_get_global_hook(
            name,
            Arc::new(move || {
                tidb_variable::sysvar::get_gc_global(name, |row| tidb_table.get_tidb_table_value(row))
                    .expect("a GC variable")
            }),
        );
    }
    let setter = |key: &'static str, comment: &'static str| {
        let tidb_table = Arc::clone(&tidb_table);
        Arc::new(move |value: &str| Ok(tidb_table.set_tidb_table_value(key, value, comment)?))
            as tidb_domain::global_sysvars::SetGlobalHook
    };
    globals.register_set_global_hook(TIDB_GC_ENABLE, setter("tikv_gc_enable", "Current GC enable status"));
    globals.register_set_global_hook(
        TIDB_GC_RUN_INTERVAL,
        setter("tikv_gc_run_interval", "GC run interval, at least 10m, in Go format."),
    );
    globals.register_set_global_hook(
        TIDB_GC_LIFETIME,
        setter(
            "tikv_gc_life_time",
            "All versions within life time will not be collected by GC, at least 10m, in Go format.",
        ),
    );
    globals.register_set_global_hook(TIDB_GC_CONCURRENCY, {
        let tidb_table = Arc::clone(&tidb_table);
        Arc::new(move |value: &str| {
            let auto_concurrency = if value == "-1" { "ON" } else { "OFF" };
            // Both the auto switch and the concurrency.
            tidb_table.set_tidb_table_value(
                "tikv_gc_auto_concurrency",
                auto_concurrency,
                "Let TiDB pick the concurrency automatically. If set false, tikv_gc_concurrency will be used",
            )?;
            Ok(tidb_table.set_tidb_table_value(
                "tikv_gc_concurrency",
                value,
                "How many goroutines used to do GC parallel, [1, 256], default 2",
            )?)
        })
    });
    globals.register_set_global_hook(
        TIDB_GC_SCAN_LOCK_MODE,
        setter("tikv_gc_scan_lock_mode", "Mode of scanning locks, \"physical\" or \"legacy\""),
    );
}

/// Go `GlobalVarAccessor.GetTiDBTableValue` / `SetTiDBTableValue`, on one of
/// the domain's internal sessions.
struct TiDBTableValues(Weak<Domain>);

impl TiDBTableValues {
    fn with_session<T>(
        &self,
        run: impl FnOnce(&dyn crate::sys_session::DomainSysSession) -> Result<T, String>,
    ) -> Result<T, String> {
        let domain = self.0.upgrade().ok_or_else(|| "the domain is not running".to_owned())?;
        domain
            .advanced_sys_session_pool()
            .with_session(|lease| {
                lease.with_session_context(|context| {
                    run(context).map_err(tidb_syssession::SysSessionError::new)
                })
            })
            .map_err(|error| error.to_string())
    }

    /// Go `GetTiDBTableValue`.
    fn get_tidb_table_value(&self, name: &str) -> Result<String, String> {
        let rows = self.with_session(|session| {
            crate::sys_session::exec_sql(
                session,
                tidb_kv::INTERNAL_TXN_SYS_VAR,
                "SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME=%?",
                &[tidb_sqlescape::SqlArg::string(name.as_bytes())],
            )
        })?;
        tidb_domain::sysvar_cache::tidb_table_value(name, &rows).map_err(|error| error.to_string())
    }

    /// Go `setTiDBTableValue`: ON/OFF stored as `true`/`false`.
    fn set_tidb_table_value(&self, name: &str, value: &str, comment: &str) -> Result<(), String> {
        let value = tidb_vardef::option_values::on_off_to_true_false(value);
        // Go `SetTiDBTableValue`: `ExecRestrictedSQL` under
        // `kv.InternalTxnSysVar`.
        let ctx = tikv_client::util::with_internal_source_type(
            &tikv_client::trace::TraceContext::new(),
            tidb_kv::INTERNAL_TXN_SYS_VAR,
        );
        self.with_session(|session| {
            session
                .restricted_sql_executor()
                .exec_restricted_sql(
                    &ctx,
                    &[],
                    "REPLACE INTO mysql.tidb (variable_name, variable_value, comment) VALUES (%?, %?, %?)",
                    &[
                        tidb_sqlescape::SqlArg::string(name.as_bytes()),
                        tidb_sqlescape::SqlArg::string(value.as_bytes()),
                        tidb_sqlescape::SqlArg::string(comment.as_bytes()),
                    ],
                )
                .map(drop)
                .map_err(|error| error.to_string())
        })
    }
}

/// Go `Loader.LoadWithTS` (`pkg/infoschema/issyncer/loader.go:286-295`):
/// a snapshot read's full load builds into a fresh `infoschema_v2::Data`.
/// Building it into the shared `Data` would reset that `Data` for the
/// snapshot's version, writing tombstones live readers then see, and would
/// add the snapshot schema to the history. A diff load (the image has a V2
/// origin) applies to the shared `Data`, as in Go.
fn v2_data_for_build(
    shared_data: &Arc<tidb_infoschema::infoschema_v2::Data>,
    schema: &tidb_infoschema::SessionExtendedInfoSchema,
    is_snapshot: bool,
) -> Arc<tidb_infoschema::infoschema_v2::Data> {
    if is_snapshot && !schema.has_v2_origin() {
        Arc::new(tidb_infoschema::infoschema_v2::Data::new())
    } else {
        Arc::clone(shared_data)
    }
}

#[cfg(test)]
mod v2_build_tests {
    use super::*;
    use std::sync::Arc;
    use tidb_ast::CiString;
    use tidb_infoschema::infoschema_v2::{CachedTable, Data, TableLoader};
    use tidb_infoschema::SessionExtendedInfoSchema;
    use tidb_model::{db::DBInfo, GoShared, SchemaState, TableInfo};

    struct DummyLoader;
    impl TableLoader for DummyLoader {
        fn load_table(
            &self,
            _: i64,
            _: i64,
            _: u64,
        ) -> Result<CachedTable, tidb_infoschema::cluster_catalog::ClusterCatalogError> {
            Err(tidb_infoschema::cluster_catalog::ClusterCatalogError::Snapshot(
                "unexpected load".into(),
            ))
        }
        fn list_tables(
            &self,
            _: i64,
            _: u64,
        ) -> Result<Vec<GoShared<TableInfo>>, tidb_infoschema::cluster_catalog::ClusterCatalogError>
        {
            Ok(Vec::new())
        }
    }

    fn db_with_tables(db_id: i64, db_name: &str, tables: &[(i64, &str)]) -> GoShared<DBInfo> {
        let deprecated_tables: Vec<TableInfo> = tables
            .iter()
            .map(|&(id, name)| TableInfo {
                id,
                name: CiString::new(name),
                state: SchemaState::PUBLIC,
                ..Default::default()
            })
            .collect();
        GoShared::new(DBInfo {
            id: db_id,
            name: CiString::new(db_name),
            state: SchemaState::PUBLIC,
            deprecated_tables: deprecated_tables.into(),
            ..Default::default()
        })
    }

    #[test]
    fn historical_v2_full_load_does_not_tombstone_shared_live_data() {
        let shared = Arc::new(Data::new());
        let loader: Arc<dyn TableLoader> = Arc::new(DummyLoader);

        // Live V2 schema at version 20 with mysql.tidb_ddl_job present since version 1.
        let mut live = SessionExtendedInfoSchema::init_with_db_infos(
            vec![db_with_tables(1, "mysql", &[(10, "tidb_ddl_job")])],
            Vec::new(),
            Vec::new(),
            1,
        );
        live.set_schema_ts(100);
        live.init_with_db_infos_v2(Arc::clone(&shared), Arc::clone(&loader), 1 << 20);
        // Advance live schema view to version 20 (simulating 19 subsequent DDLs on user tables).
        let mut live_v20 = live.clone();
        live_v20.set_schema_meta_version(20);
        assert!(live_v20
            .v2()
            .unwrap()
            .table_item_by_name("mysql", "tidb_ddl_job")
            .is_some());

        // Historical snapshot full load at version 5 (<= 20) with no v2_origin.
        // Omit tidb_ddl_job in the historical snapshot to directly observe whether
        // reset_before_full_load(5) tombstoned live readers in `shared`.
        let mut hist = SessionExtendedInfoSchema::init_with_db_infos(
            vec![db_with_tables(1, "mysql", &[(11, "other_sys")])],
            Vec::new(),
            Vec::new(),
            5,
        );
        hist.set_schema_ts(50);
        let hist_data = v2_data_for_build(&shared, &hist, true);
        hist.init_with_db_infos_v2(hist_data, Arc::clone(&loader), 1 << 20);

        // Snapshot full load must use an isolated Data (matching Go Loader.LoadWithTS),
        // leaving live readers at version 20 completely untouched.
        assert!(
            !Arc::ptr_eq(&live_v20.v2().unwrap().data, &hist.v2().unwrap().data),
            "historical V2 full load must not reuse shared live Data"
        );
        assert!(
            live_v20
                .v2()
                .unwrap()
                .table_item_by_name("mysql", "tidb_ddl_job")
                .is_some(),
            "live reader must not see tombstones from historical full load"
        );
        assert!(hist
            .v2()
            .unwrap()
            .table_item_by_name("mysql", "other_sys")
            .is_some());

        // A full load for publication (not a snapshot read) uses the shared Data.
        let mut forward = SessionExtendedInfoSchema::init_with_db_infos(
            vec![db_with_tables(1, "mysql", &[(10, "tidb_ddl_job")])],
            Vec::new(),
            Vec::new(),
            25,
        );
        forward.set_schema_ts(200);
        let fwd_data = v2_data_for_build(&shared, &forward, false);
        assert!(Arc::ptr_eq(&shared, &fwd_data));
    }
}
