//! The statements that read and write the statistics, as a node's session runs
//! them: the executor owns their logic (Go `pkg/executor/analyze.go` and
//! `simple.go`), and the domain's statistics handle writes `mysql.stats_*`.

use std::sync::Arc;
use tidb_executor_lockstats::ClusterStatsLockStatement;
use tidb_executor::analyze::exec::AnalyzeExec as _;
use tidb_executor::stats_exec::StatsExec as _;

use tidb_terror::MysqlError;

use tidb_executor::ddl_exec::WriteOutcome;

use super::ClusterServerSession;

/// Go answers the statistics statements with an OK packet carrying no rows.
const NO_ROWS: WriteOutcome = WriteOutcome {
    affected_rows: 0,
    last_insert_id: 0,
};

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
    /// Applies client-transferred LOAD STATS bytes through the cluster handle.
    pub(super) fn run_load_stats(&mut self, data: &[u8]) -> Result<WriteOutcome, MysqlError> {
        self.session
            .run_load_stats(data, self.node.domain().stats_handle())
            .map_err(MysqlError::from)?;
        Ok(NO_ROWS)
    }

    /// Go `executeFlushStatsDelta`.
    pub(super) fn execute_flush_stats_delta(
        &mut self,
        objects: &[tidb_ast::StatsObject],
        cluster: bool,
        sql: &str,
    ) -> Result<WriteOutcome, MysqlError> {
        self.run_on_instances(cluster, sql, &FLUSH_STATS_DELTA_LOGS, |node| {
            node.session.flush_stats_delta_on_current_instance(objects)
        })
    }

    /// Go `executeRefreshStats`.
    pub(super) fn run_refresh_stats(
        &mut self,
        refresh: &tidb_ast::RefreshStatsStmt,
        sql: &str,
    ) -> Result<WriteOutcome, MysqlError> {
        self.run_on_instances(refresh.cluster_wide, sql, &REFRESH_STATS_LOGS, |node| {
            let stats_handle = Arc::clone(node.node.domain().stats_handle());
            node.session.execute_refresh_stats_on_current_instance(refresh, &stats_handle)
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
        current_instance: impl FnOnce(&mut Self) -> Result<(), tidb_driver_error::DriverError>,
    ) -> Result<WriteOutcome, MysqlError> {
        let from_remote = self.session.is_from_remote();
        let broadcast = cluster && !from_remote;
        let result = if broadcast {
            self.session.broadcast(sql)
        } else {
            current_instance(self)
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
        Ok(NO_ROWS)
    }

    pub(super) fn run_drop_stats(
        &mut self,
        physical_ids: &[i64],
    ) -> Result<WriteOutcome, MysqlError> {
        self.session
            .run_drop_stats(physical_ids, self.node.domain().stats_handle())
            .map_err(MysqlError::from)?;
        Ok(NO_ROWS)
    }

    pub(super) fn run_stats_lock(
        &mut self,
        statement: &ClusterStatsLockStatement,
    ) -> Result<WriteOutcome, MysqlError> {
        let domain = self.node.domain();
        self.session
            .run_stats_lock(statement, &domain.catalog.get_latest(), domain.stats_handle())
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
        let mut own_start_ts = None;
        if self.runs_in_own_transaction() {
            // The statement's own `TxnCtx` starts here, which its slow log
            // names; a DDL's `NewTxnInStmt` replaces that context.
            own_start_ts = self.record_new_txn_in_stmt();
            if let Some(start_ts) = own_start_ts {
                self.session.record_statement_txn_start_ts(start_ts);
            }
        } else if !self.session.in_transaction() {
            self.node.txn.activate_current()?;
            self.session.begin_implicit_transaction().map_err(MysqlError::from)?;
        }
        // Go `executorBuilder.getSnapshotTS`.
        let snapshot_ts = match (self.session.historical_read_ts(), own_start_ts) {
            (Some(read_ts), _) | (None, Some(read_ts)) => read_ts,
            (None, None) => self
                .lifecycle()
                .open_read_snapshot(tidb_executor::access_path::StatementReadShape::Unknown, false)?
                .stmt_read_ts()
                .map_err(MysqlError::from)?,
        };
        let sctx = self.session.analyze_session(snapshot_ts);
        // A temporary table is sampled in-process (see
        // `AnalyzeExec::with_temporary_table_snapshot`); the node, which
        // this routed statement holds, is where its snapshot binds.
        let bound_here =
            crate::temptable::bind_temporary_read_snapshot(&self.node.slot, &self.session);
        let analyzed = self
            .session
            .run_analyze_statements(plan, build_ctx, &sctx)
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
