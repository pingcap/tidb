//! `ANALYZE TABLE` on the convergence node: who may run one, how much memory
//! its sampling may use, and what each analysed table reports.
//!
//! The statement is not answered by the session driver at all -- statistics
//! are stored cluster state, so it is routed to
//! [`ClusterAnalyze`](tidb_executor::cluster_analyze_seam::ClusterAnalyze), one
//! transaction per named table. Mirrors Go's split across
//! `pkg/planner/core/planbuilder.go` (`requireInsertAndSelectPriv`, the
//! privilege gate below) and `pkg/executor/analyze.go` with
//! `variable.SetMemQuotaAnalyze` (`pkg/executor/select.go:141`, the quota
//! below).

use std::sync::Arc;
use tidb_executor::cluster_analyze::AnalyzeStatement;
use tidb_executor_lockstats::ClusterStatsLockStatement;
use tidb_executor::analyze::exec::AnalyzeExec as _;
use tidb_executor::analyze::panic_recovery::recover_analyze_panic;
use tidb_executor::stats_exec::StatsExec as _;
use tidb_executor::stmt_ctx_build::ResetContextOfStmt;

use tidb_domain_core::sys_session::{AnalyzeHandleWithoutCache, DomainSysSessionPool, StatsPool};
use tidb_stats_handle_storage::stats_read_writer::{new_analyze_storage, StatsSessionPool as _};
use tidb_terror::MysqlError;

use crate::domain_services::AnalyzeStatsHandle;
use tidb_executor::ddl_exec::WriteOutcome;

use super::ClusterServerSession;

/// Go answers the statistics statements with an OK packet carrying no rows.
const NO_ROWS: WriteOutcome = WriteOutcome {
    affected_rows: 0,
    last_insert_id: 0,
};

/// A cluster seam's error as the session's.
/// A statistics session's error as the statement's own: Go returns the
/// statement's error unchanged.

/// The failure and the success line of each way a statistics statement runs.
struct StatsStatementLogs {
    from_remote: (&'static str, &'static str),
    broadcast: (&'static str, &'static str),
    current_instance: (&'static str, &'static str),
}

const FLUSH_STATS_DELTA_LOGS: StatsStatementLogs = StatsStatementLogs {
    from_remote: (
        "Failed to dump stats delta to KV from remote",
        "Successfully dumped stats delta to KV from remote",
    ),
    broadcast: ("Failed to broadcast flush stats delta command", "Successfully broadcast query"),
    current_instance: (
        "Failed to dump stats delta to KV on the current instance",
        "Successfully dumped stats delta to KV on the current instance",
    ),
};

const REFRESH_STATS_LOGS: StatsStatementLogs = StatsStatementLogs {
    from_remote: ("Failed to refresh stats from remote", "Successfully refreshed statistics from remote"),
    broadcast: ("Failed to broadcast refresh stats command", "Successfully broadcast query"),
    current_instance: (
        "Failed to refresh stats on the current instance",
        "Successfully refreshed statistics on the current instance",
    ),
};

impl<'s> ClusterServerSession<'s> {
    /// The statistics handle the session's services hold, for the running
    /// statement.
    pub(super) fn stats_statement_service(
        &self,
    ) -> Box<dyn tidb_executor::stats_exec::StatsStatementService> {
        let stats = Arc::clone(&self.domain_services().stats);
        stats(&self.session)
    }

    /// Applies client-transferred LOAD STATS bytes through the cluster handle.
    pub(super) fn run_load_stats(&mut self, data: &[u8]) -> Result<WriteOutcome, MysqlError> {
        let service = self.stats_statement_service();
        self
            .session
            .run_load_stats(data, service.as_ref())
            .map_err(MysqlError::from)?;
        Ok(NO_ROWS)
    }

    /// Go `executeFlushStatsDelta`.
    pub(super) fn run_flush_stats_delta(
        &mut self,
        objects: &[tidb_ast::StatsObject],
        cluster: bool,
        sql: &str,
    ) -> Result<WriteOutcome, MysqlError> {
        self.run_on_instances(cluster, sql, &FLUSH_STATS_DELTA_LOGS, |node, service| {
            node.session.flush_stats_delta_on_current_instance(objects, &|ids| service.flush_stats_delta(ids))
        })
    }

    /// Go `executeRefreshStats`.
    pub(super) fn run_refresh_stats(
        &mut self,
        refresh: &tidb_ast::RefreshStatsStmt,
        sql: &str,
    ) -> Result<WriteOutcome, MysqlError> {
        self.run_on_instances(refresh.cluster_wide, sql, &REFRESH_STATS_LOGS, |node, service| {
            node.session.run_refresh_stats(refresh, service)
        })
    }

    /// Runs `current_instance` here, or broadcasts a CLUSTER statement to
    /// every TiDB as the fully qualified `sql`: a peer without this session's
    /// current database would not find an unqualified table. What a peer
    /// broadcast runs here.
    fn run_on_instances(
        &mut self,
        cluster: bool,
        sql: &str,
        logs: &StatsStatementLogs,
        current_instance: impl FnOnce(
            &mut Self,
            &dyn tidb_executor::stats_exec::StatsStatementService,
        ) -> Result<(), tidb_driver_error::DriverError>,
    ) -> Result<WriteOutcome, MysqlError> {
        let from_remote = self.session.is_from_remote();
        let broadcast = cluster && !from_remote;
        let result = if broadcast {
            self.session.broadcast(sql)
        } else {
            let service = self.stats_statement_service();
            current_instance(self, service.as_ref())
        };
        let statement = tidb_log::Field::string("sql", sql);
        let (failed, succeeded) = if from_remote {
            logs.from_remote
        } else if cluster {
            logs.broadcast
        } else {
            logs.current_instance
        };
        match result {
            Ok(()) if broadcast => tidb_logutil::bg_logger().info(succeeded, &[statement]),
            Ok(()) => tidb_stats_handle_logutil::stats_logger().info(succeeded, &[statement]),
            Err(error) => {
                let error = MysqlError::from(error);
                tidb_stats_handle_logutil::stats_err_verbose_logger()
                    .error(failed, &[statement, tidb_logutil::zap_error(&error)]);
                return Err(error);
            }
        }
        Ok(NO_ROWS)
    }

    /// Go `broadcast`.
    pub(super) fn run_broadcast(&mut self, query: &str) -> Result<WriteOutcome, MysqlError> {
        self.session.broadcast(query).map_err(MysqlError::from)?;
        let missed = self.session.servers_a_broadcast_misses();
        if missed > 0 {
            self.session.append_warning(
                tidb_context::WarningLevel::Warning,
                1105,
                format!("the statement ran on this TiDB server only; {missed} other servers of the keyspace did not run it"),
            );
        }
        Ok(NO_ROWS)
    }

    pub(super) fn run_drop_stats(
        &mut self,
        physical_ids: &[i64],
    ) -> Result<WriteOutcome, MysqlError> {
        let service = self.stats_statement_service();
        self
            .session
            .run_drop_stats(physical_ids, service.as_ref())
            .map_err(MysqlError::from)?;
        Ok(NO_ROWS)
    }

    pub(super) fn run_stats_lock(
        &mut self,
        statement: &ClusterStatsLockStatement,
    ) -> Result<WriteOutcome, MysqlError> {
        let service = self.stats_statement_service();
        self
            .session
            .run_stats_lock(statement, service.as_ref())
            .map_err(MysqlError::from)?;
        Ok(NO_ROWS)
    }

    /// Go `AnalyzeExec` over the planned `Analyze`.
    pub(super) fn run_analyze(
        &mut self,
        plan: &tidb_planner::plan_builder::analyze::Analyze,
        build_ctx: Option<&tidb_sessionctx::StmtContext>,
    ) -> Result<WriteOutcome, MysqlError> {
        // Go `AnalyzeExec.Next` (`pkg/executor/analyze.go:300`) has no
        // `NewTxnInStmt`: the statistics are written by internal sessions and
        // the user's transaction stays open. `buildAnalyze` asks for the
        // statement's read timestamp, which activates its transaction: with
        // autocommit it ends with the statement, without it stays open.
        if self.runs_in_own_transaction() {
            // The statement's own `TxnCtx` starts here, which its slow log
            // names; a DDL's `NewTxnInStmt` replaces that context.
            if let Some(start_ts) = self.record_new_txn_in_stmt() {
                self.session.record_statement_txn_start_ts(start_ts);
            }
        } else if !self.session.in_transaction() {
            let resource_group = self.session.current_resource_group().to_owned();
            self.prepare_statement_context(&resource_group, false)?;
            self.node.txn.activate_current()?;
            self.session.begin_implicit_transaction().map_err(MysqlError::from)?;
        }
        let analyze = Arc::clone(&self.analyze_stats_handle().exec);
        let service = analyze(&self.session);
        // A temporary table is sampled in-process (see
        // `AnalyzeExec::with_temporary_table_snapshot`); the node, which
        // this routed statement holds, is where its snapshot binds.
        let bound_here =
            crate::temptable::bind_temporary_read_snapshot(&self.node.slot, &self.session);
        let analyzed = self
            .session
            .run_analyze_statements(plan, build_ctx, service.as_ref())
            .map_err(MysqlError::from);
        crate::temptable::finish_temporary_read_snapshot(&self.node.slot, bound_here);
        analyzed?;
        // Go answers `ANALYZE TABLE` with an OK packet carrying no rows.
        Ok(WriteOutcome {
            affected_rows: 0,
            last_insert_id: 0,
        })
    }
}

/// Go `Handle.AnalyzeHandle()` of the domain's statistics handle.
pub(super) fn analyze_handle(domain: &super::Domain) -> AnalyzeStatsHandle {
    AnalyzeStatsHandle {
        exec: analyze_service_over(domain, super::node_services(domain).analyze()),
        plan: Arc::new(ClusterAnalyzePlanService {
            versions: AnalyzeVersions::Cache(Arc::clone(&domain.stats)),
            session_pool: domain
                .binding_session_factory
                .upgrade()
                .map(|domain| domain.advanced_sys_session_pool()),
        }),
    }
}

/// Go `analyze.NewHandleWithoutCache` for a session of `target`: the
/// statistics are read in the storage and saved into no cache, and the
/// analyze jobs name the dispatcher's process, not the local one, because
/// KILL can reach the dispatcher but not this next-gen DXF service node.
pub(super) fn new_handle_without_cache(
    target: &Arc<super::CrossKsSessionResources>,
    handle: AnalyzeHandleWithoutCache,
) -> AnalyzeStatsHandle {
    let AnalyzeHandleWithoutCache { pool, stats_lease, process_id } = handle;
    let plan = ClusterAnalyzePlanService {
        versions: AnalyzeVersions::Storage(stats_lease),
        session_pool: Some(Arc::clone(&pool)),
    };
    let target = Arc::clone(target);
    let analyze = (target.new_analyzer)(stats_lease);
    AnalyzeStatsHandle {
        exec: Arc::new(move |session: &crate::Session| {
            Box::new(ClusterAnalyzeService {
                statement_memory: session.routed_statement_memory(),
                resource_group: session.active_resource_group().to_owned(),
                instance: session.analyze_job_instance(),
                process_id,
                deltas: None,
                analyze: Arc::clone(&analyze),
                approximate_table_counts: Arc::new(super::ClusterApproximateTableCountProvider::new_cross_ks(
                    Arc::clone(&target.transactions),
                    target.keyspace.clone(),
                    Arc::clone(&pool),
                    session.snapshot_schema.as_ref().map(|(_, schema)| schema.clone()),
                )),
                session_pool: Some(Arc::clone(&pool)),
            }) as Box<dyn tidb_executor::analyze::exec::AnalyzeService>
        }),
        plan: Arc::new(plan),
    }
}

/// Go `AnalyzeVersionChecker`.
enum AnalyzeVersions {
    /// Go `tableStatsVersionChecker` over the statistics cache.
    Cache(Arc<super::SharedStats>),
    /// Go `AnalyzeStorage`, with its lease.
    Storage(std::time::Duration),
}

/// The statistics handle as the planner's `buildAnalyze` reads it.
struct ClusterAnalyzePlanService {
    versions: AnalyzeVersions,
    session_pool: Option<Arc<DomainSysSessionPool>>,
}

impl ClusterAnalyzePlanService {
    fn stats_pool(&self) -> StatsPool<'_> {
        StatsPool { session_pool: self.session_pool.as_ref() }
    }
}

impl crate::domain_services::AnalyzePlanService for ClusterAnalyzePlanService {
    fn get_predicate_columns(&self, table: &tidb_model::TableInfo) -> Result<Vec<i64>, tidb_driver_error::DriverError> {
        let mut columns = Vec::new();
        self.stats_pool().call_with_sctx(
            &mut |sctx| {
                columns = tidb_stats_handle_usage_predicatecolumn::predicate_column::get_predicate_columns(sctx, table)?;
                Ok(())
            },
            &[tidb_stats_handle_util::FLAG_WRAP_TXN],
        )?;
        Ok(columns)
    }

    fn exec_rows(
        &self,
        ctx: &tidb_gocontext::Context,
        sql: &str,
        args: &[tidb_sqlescape::SqlArg],
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, tidb_driver_error::DriverError> {
        let mut rows = Vec::new();
        self.stats_pool().call_with_sctx(
            &mut |sctx| {
                rows = tidb_stats_handle_util::exec_rows_with_ctx(ctx, sctx, sql, args)?.0;
                Ok(())
            },
            &[],
        )?;
        Ok(rows)
    }

    fn analyze_version_matches(
        &self,
        physical_ids: &[i64],
        table: &tidb_model::TableInfo,
        version: i64,
    ) -> Result<bool, tidb_driver_error::DriverError> {
        let stats = match &self.versions {
            AnalyzeVersions::Storage(lease) => {
                let pool = self.stats_pool();
                return Ok(new_analyze_storage(&pool, *lease).analyze_version_matches(physical_ids, version)?);
            }
            AnalyzeVersions::Cache(stats) => stats,
        };
        Ok(physical_ids.iter().all(|physical_id| {
            // Go master `tableStatsVersionChecker` (48db2c32147) reads the
            // cache with `GetNonPseudoPhysicalTableStats`: a miss creates no
            // pseudo table, and missing stats match any version, as pseudo
            // ones do.
            let stats = stats.get_physical_table_stats(*physical_id, table.partition.is_some(), false, || {
                tidb_stats::pseudo_table(table, false, true)
            });
            tidb_stats::analyze_version_policy::analyze_version_matches(
                stats.as_ref().map(|stats| i64::from(stats.hist_coll.stats_version)),
                stats.as_ref().is_some_and(|stats| stats.hist_coll.pseudo),
                version,
            )
        }))
    }
}

/// `analyze`, the domain's analyzer, as the session's [`AnalyzeService`], for
/// the statement running on the session it is built from: its memory, its
/// active resource group and its analyze-job identity.
///
/// [`AnalyzeService`]: tidb_executor::analyze::exec::AnalyzeService
pub(super) fn analyze_service_over(
    domain: &super::Domain,
    analyze: Arc<dyn tidb_executor::cluster_analyze_seam::ClusterAnalyze>,
) -> crate::domain_services::StatementService<dyn tidb_executor::analyze::exec::AnalyzeService> {
    let deltas = StatsDeltas {
        stats_usage: Arc::clone(&domain.stats_usage),
        catalog: Arc::clone(&domain.catalog),
        stats: Arc::clone(&domain.stats),
    };
    let approximate_table_counts = Arc::clone(&domain.approximate_table_counts);
    let session_pool = domain
        .binding_session_factory
        .upgrade()
        .map(|domain| domain.advanced_sys_session_pool());
    Arc::new(move |session: &crate::Session| {
        Box::new(ClusterAnalyzeService {
            statement_memory: session.routed_statement_memory(),
            resource_group: session.active_resource_group().to_owned(),
            instance: session.analyze_job_instance(),
            process_id: session.connection_id(),
            deltas: Some(deltas.clone()),
            analyze: Arc::clone(&analyze),
            approximate_table_counts: Arc::clone(&approximate_table_counts),
            session_pool: session_pool.clone(),
        }) as Box<dyn tidb_executor::analyze::exec::AnalyzeService>
    })
}

/// The statistics handle as the session's [`StatsStatementService`], for
/// the statement running on the session it is built from (its resource
/// group).
///
/// [`StatsStatementService`]: crate::stats_statement_service::StatsStatementService
pub(super) fn stats_statement_service(
    domain: &super::Domain,
) -> crate::domain_services::StatementService<
    dyn tidb_executor::stats_exec::StatsStatementService,
> {
    let stats_usage = Arc::clone(&domain.stats_usage);
    let catalog = Arc::clone(&domain.catalog);
    let stats = Arc::clone(&domain.stats);
    let analyze = super::node_services(domain).analyze();
    let session_pool = domain
        .binding_session_factory
        .upgrade()
        .map(|domain| domain.advanced_sys_session_pool());
    let factory = domain.binding_session_factory.clone();
    Arc::new(move |_session: &crate::Session| {
        Box::new(ClusterStatsStatementService {
            domain: factory.clone(),
            stats_usage: Arc::clone(&stats_usage),
            catalog: Arc::clone(&catalog),
            stats: Arc::clone(&stats),
            analyze: Arc::clone(&analyze),
            session_pool: session_pool.clone(),
        }) as Box<dyn tidb_executor::stats_exec::StatsStatementService>
    })
}

/// Go `statsHandle.DumpStatsDeltaToKV(true, targetIDs...)`.
fn dump_stats_delta_to_kv(
    stats_usage: &tidb_stats_handle_usage::StatsUsageHandle,
    catalog: &super::InfoCache,
    stats: &super::SharedStats,
    session_pool: Option<&Arc<DomainSysSessionPool>>,
    target_ids: &[i64],
) -> Result<(), tidb_driver_error::DriverError> {
    let pool = StatsPool { session_pool };
    super::Domain::dump_stats_delta_to_kv_parts(stats_usage, catalog, stats, &pool, true, target_ids)
        .map_err(tidb_driver_error::DriverError::unsupported)
}

/// The cluster analyzer as the session's [`AnalyzeService`]: owned handles,
/// because the session runs the statement while the node is borrowed.
///
/// [`AnalyzeService`]: tidb_executor::analyze::exec::AnalyzeService
struct ClusterAnalyzeService {
    statement_memory: tidb_executor::StatementMemory,
    resource_group: String,
    instance: String,
    /// The process the analyze jobs name.
    process_id: u64,
    /// `None` for a cross keyspace session, whose node holds no deltas of the
    /// table.
    deltas: Option<StatsDeltas>,
    analyze: Arc<dyn tidb_executor::cluster_analyze_seam::ClusterAnalyze>,
    approximate_table_counts: Arc<super::ClusterApproximateTableCountProvider>,
    /// Go `statsHandle.SPool()`: the analyze jobs' statements run on it.
    session_pool: Option<Arc<DomainSysSessionPool>>,
}

/// What the domain's own statistics handle dumps its deltas from.
#[derive(Clone)]
struct StatsDeltas {
    stats_usage: Arc<tidb_stats_handle_usage::StatsUsageHandle>,
    catalog: Arc<super::InfoCache>,
    stats: Arc<super::SharedStats>,
}

impl tidb_executor::analyze::exec::AnalyzeService for ClusterAnalyzeService {
    fn flush_stats_delta(&self, target_ids: &[i64]) -> Result<(), tidb_driver_error::DriverError> {
        let Some(StatsDeltas { stats_usage, catalog, stats }) = &self.deltas else {
            return Ok(());
        };
        dump_stats_delta_to_kv(stats_usage, catalog, stats, self.session_pool.as_ref(), target_ids)
    }

    fn execute(
        &self,
        plan: &tidb_planner::plan_builder::analyze::Analyze,
        vars: &AnalyzeStatement,
    ) -> Result<tidb_executor::real_tikv_analyze::AnalyzeExecReport, tidb_driver_error::DriverError> {
        // Go `statsHandle`'s `StatsAnalyze` analyze-job methods.
        let jobs = tidb_stats_handle_autoanalyze::analyze_jobs::StatsAnalyzeJobs::new(
            self.session_pool.clone().map(|pool| {
                pool as Arc<dyn tidb_syssession::Pool<dyn tidb_domain_core::sys_session::DomainSysSession>>
            }),
            self.instance.clone(),
            self.process_id,
        );
        let report = recover_analyze_panic(|_| {}, || {
            self.analyze.execute(
                plan,
                vars,
                &self.resource_group,
                self.approximate_table_counts.as_ref(),
                self.statement_memory.sql_killer(),
                &jobs,
                &StatsPool {
                    session_pool: self.session_pool.as_ref(),
                },
            )
        })
        .map_err(|error| MysqlError::unknown(error.rendered_message()))
        .and_then(|result| result)
        .map_err(tidb_driver_error::DriverError::from)?;
        Ok(report)
    }

    fn update_stats_cache(
        &self,
        physical_ids: &[i64],
        local_temporary_tables: &[tidb_model::GoShared<tidb_model::TableInfo>],
    ) -> Result<(), tidb_driver_error::DriverError> {
        self.analyze
            .update_stats_cache(
                physical_ids.to_vec(),
                local_temporary_tables,
                &StatsPool {
                    session_pool: self.session_pool.as_ref(),
                },
            )
            .map_err(tidb_driver_error::DriverError::from)
    }
}

/// The statistics handle as the session's [`StatsStatementService`]: owned
/// handles, because the session runs the statement while the node is
/// borrowed.
///
/// [`StatsStatementService`]: crate::stats_statement_service::StatsStatementService
struct ClusterStatsStatementService {
    /// The domain whose `DumpStatsToJSON` / `DumpHistoricalStatsBySnapshot`
    /// the plan replayer reads.
    domain: std::sync::Weak<super::Domain>,
    stats_usage: Arc<tidb_stats_handle_usage::StatsUsageHandle>,
    catalog: Arc<super::InfoCache>,
    stats: Arc<super::SharedStats>,
    analyze: Arc<dyn tidb_executor::cluster_analyze_seam::ClusterAnalyze>,
    /// Go `statsHandle.SPool()`: the sessions `statsLockImpl` runs its
    /// statements on.
    session_pool: Option<Arc<DomainSysSessionPool>>,
}

impl tidb_executor::stats_exec::StatsStatementService for ClusterStatsStatementService {
    fn plan_replayer_stats_json(
        &self,
        db: &str,
        table: &str,
    ) -> Result<Option<tidb_stats_util::JsonTable>, tidb_driver_error::DriverError> {
        let domain = self
            .domain
            .upgrade()
            .ok_or_else(|| tidb_driver_error::DriverError::unsupported("the node's domain is closed"))?;
        // Go `is.TableByName` on the domain's latest schema.
        let catalog = self.catalog.get_latest();
        let (_, info) = catalog.table_info_by_name(db, table).ok_or_else(|| {
            tidb_driver_error::DriverError::unsupported(format!("[schema:1146]Table '{db}.{table}' doesn't exist"))
        })?;
        let info = info.read().clone();
        drop(catalog);
        domain
            .dump_stats_to_json(db, &info, true)
            .map_err(tidb_driver_error::DriverError::unsupported)
    }

    fn plan_replayer_stats_mem(
        &self,
        db: &str,
        table: &str,
    ) -> Result<Option<(Vec<String>, Vec<String>)>, tidb_driver_error::DriverError> {
        let catalog = self.catalog.get_latest();
        let (_, info) = catalog.table_info_by_name(db, table).ok_or_else(|| {
            tidb_driver_error::DriverError::unsupported(format!("[schema:1146]Table '{db}.{table}' doesn't exist"))
        })?;
        let table_id = info.read().id;
        drop(catalog);
        // Go `GetPhysicalTableStats(tbl.Meta().ID, tbl.Meta())`.
        let Some(stats) = self.stats.get(table_id) else {
            return Ok(None);
        };
        let mut indices = Vec::new();
        stats.hist_coll.for_each_index(|_, index| {
            let name = index.info.as_ref().map(|info| info.read().name.original().to_owned()).unwrap_or_default();
            indices.push(format!("{name}={}", index.stats_loaded_status.status_to_string()));
            false
        });
        let mut columns = Vec::new();
        stats.hist_coll.for_each_column(|_, column| {
            let name = column.info.as_ref().map(|info| info.read().name.original().to_owned()).unwrap_or_default();
            columns.push(format!("{name}={}", column.stats_loaded_status.status_to_string()));
            false
        });
        Ok(Some((indices, columns)))
    }

    fn flush_stats_delta(&self, target_ids: &[i64]) -> Result<(), tidb_driver_error::DriverError> {
        dump_stats_delta_to_kv(&self.stats_usage, &self.catalog, &self.stats, self.session_pool.as_ref(), target_ids)
    }

    fn init_stats(
        &self,
        table_ids: &[i64],
        mode: tidb_stats_handle::bootstrap::InitialStatsLoad,
    ) -> Result<(), tidb_driver_error::DriverError> {
        // Go `h.Pool.SPool().WithForceBlockGCSession`.
        let pool = self.session_pool.as_ref().ok_or_else(|| {
            tidb_driver_error::DriverError::unsupported("this node has no statistics session pool")
        })?;
        let targets = crate::domain::real_tikv_node::schema_following::current_stats_targets(
            self.catalog.as_ref(),
        )
        .map_err(tidb_driver_error::DriverError::unsupported)?;
        let snapshot = tidb_stats_handle::bootstrap::init_stats(
            Arc::new(tidb_domain_core::sys_session::OwnedStatsPool(Arc::clone(pool))),
            &targets,
            table_ids,
            mode,
        )
        .map_err(tidb_driver_error::DriverError::unsupported)?;
        // "If tableIDs is empty, it means we load all the tables' stats meta
        // and histograms": `h.Replace(cache)`; else `h.Put` each table the
        // load found.
        if table_ids.is_empty() {
            self.stats.store(snapshot);
        } else {
            for (table_id, state) in snapshot {
                if let Some(table) = state.loaded() {
                    self.stats.publish_analyzed_table(table_id, Arc::clone(table));
                }
            }
        }
        Ok(())
    }

    fn drop_stats(&self, physical_ids: &[i64]) -> Result<(), tidb_driver_error::DriverError> {
        self.analyze
            .drop_stats(
                physical_ids,
                &StatsPool {
                    session_pool: self.session_pool.as_ref(),
                },
            )
            .map_err(tidb_driver_error::DriverError::from)
    }

    fn lock_stats(
        &self,
        statement: &ClusterStatsLockStatement,
    ) -> Result<String, tidb_driver_error::DriverError> {
        // Go `LockExec.Next`: the tables resolve against the domain's latest
        // schema (`do.InfoSchema()`) before the handle's transaction.
        let request = statement.resolve(&self.catalog.get_latest()).map_err(|error| {
            tidb_driver_error::DriverError::from(
                tidb_stats_handle_lockstats::cluster_stats_lock::cluster_stats_lock_error(error),
            )
        })?;
        let session_pool = self.session_pool.as_ref().ok_or_else(|| {
            tidb_driver_error::DriverError::unsupported("the node's domain is closed")
        })?;
        tidb_stats_handle_lockstats::session_stats_lock::execute_stats_lock(
            session_pool.as_ref(),
            &request,
        )
        .map_err(|error| tidb_driver_error::DriverError::from(MysqlError::of_cause(&*error)))
    }

    fn load_stats(&self, json: &tidb_stats_util::JsonTable) -> Result<(), tidb_driver_error::DriverError> {
        // Go's LOAD STATS path logs nothing on success.
        self.analyze
            .load_stats(
                json,
                &StatsPool {
                    session_pool: self.session_pool.as_ref(),
                },
            )
            .map_err(tidb_driver_error::DriverError::from)?;
        Ok(())
    }
}
