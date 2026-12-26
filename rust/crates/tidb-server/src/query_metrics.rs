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

//! Go clientConn.addQueryMetrics command counters.
use prometheus::Opts;
use tidb_ast::{DmlStmt, Stmt};
use tikv_client::metrics::{ShardedCounter, ShardedCounterVec};
use std::borrow::Cow;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::LazyLock;

use tidb_execdetails::exec_details::{get_ia_remote_read_segment_stats, ExecDetails, IaRemoteReadSegmentStats};
use tidb_metrics::local_series::with_series;
use tidb_metrics::metricsutil::DbNames;

tidb_goruntime::goroutine_local! {
    static COMMAND_FAILED: Cell<bool> = const { Cell::new(false) };
    static GROUPS: RefCell<HashMap<String, Rc<GroupMetrics>, foldhash::fast::FixedState>> = RefCell::default();
    /// The resource group the CURRENT connection last ran a command in, on
    /// the worker serving that connection. Go `clientConn` moves
    /// `ConnGauge` between groups when a statement switches groups
    /// (`conn.go:461-470`); the same worker-local value decides which label
    /// the connection's end decrements.
    static CONNECTION_RESOURCE_GROUP: RefCell<String> = RefCell::new(String::from("default"));
}

/// Sharded per thread: every connection counts every command, and one
/// shared counter's line moved between all their CPUs.
static QUERIES: LazyLock<ShardedCounterVec> = LazyLock::new(|| {
    let metric = ShardedCounterVec::new(
        Opts::new("tidb_server_query_total", "Counter of queries."),
        &["type", "result", "resource_group"],
    )
    .expect("valid query counter");
    prometheus::default_registry()
        .register(Box::new(metric.clone()))
        .expect("query counter registered once");
    metric
});

/// Go `QueryBySQLTypeTotalCounter`.
static QUERIES_BY_SQL_TYPE: LazyLock<ShardedCounterVec> = LazyLock::new(|| {
    let metric = ShardedCounterVec::new(
        Opts::new("tidb_server_query_by_sql_type_total", "Counter of queries by SQL type."),
        &["type", "result", "resource_group", "sql_type"],
    )
    .expect("valid query counter");
    prometheus::default_registry()
        .register(Box::new(metric.clone()))
        .expect("query counter registered once");
    metric
});

/// Go `querySQLTypes`: the SQL types the query counter tells apart.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum QuerySqlType {
    Select,
    Insert,
    Update,
    Delete,
    Replace,
    #[default]
    Other,
}

impl QuerySqlType {
    const ALL: [Self; 6] = [Self::Select, Self::Insert, Self::Update, Self::Delete, Self::Replace, Self::Other];

    const fn label(self) -> &'static str {
        match self {
            Self::Select => "Select",
            Self::Insert => "Insert",
            Self::Update => "Update",
            Self::Delete => "Delete",
            Self::Replace => "Replace",
            Self::Other => "Other",
        }
    }

    /// Go `queryMetricSQLType` through `QuerySQLType`: a set operation reads.
    pub(crate) fn of(stmt: &Stmt) -> Self {
        match stmt {
            Stmt::Query(_) => Self::Select,
            Stmt::Dml(dml) => match dml.as_ref() {
                DmlStmt::Insert(insert) if insert.replace => Self::Replace,
                DmlStmt::Insert(_) => Self::Insert,
                DmlStmt::Update(_) => Self::Update,
                DmlStmt::Delete(_) => Self::Delete,
                _ => Self::Other,
            },
            _ => Self::Other,
        }
    }
}

/// Go `CmdToString`.
fn cmd_to_string(code: u8) -> std::borrow::Cow<'static, str> {
    CACHED_COMMANDS
        .iter()
        .find(|(command, _)| *command == code)
        .map_or_else(|| code.to_string().into(), |(_, name)| (*name).into())
}

/// The commands Go `InitMetricsVars` binds default-group counters for.
const CACHED_COMMANDS: [(u8, &str); 13] = [
    (0, "Sleep"),
    (1, "Quit"),
    (2, "InitDB"),
    (3, "Query"),
    (4, "FieldList"),
    (14, "Ping"),
    (22, "StmtPrepare"),
    (23, "StmtExecute"),
    (24, "StmtSendLongData"),
    (25, "StmtClose"),
    (26, "StmtReset"),
    (27, "SetOption"),
    (28, "StmtFetch"),
];

/// Go `InitMetricsVars`' query counters: the default group's series exist
/// from the start, of every SQL type for the commands that run statements.
pub(crate) fn init_metrics_vars() {
    for (code, command) in CACHED_COMMANDS {
        for result in ["OK", "Error"] {
            let _ = QUERIES.with_label_values(&[command, result, "default"]);
            for sql_type in QuerySqlType::ALL {
                if sql_type == QuerySqlType::Other || matches!(code, 3 | 23) {
                    let _ = QUERIES_BY_SQL_TYPE.with_label_values(&[command, result, "default", sql_type.label()]);
                }
            }
        }
    }
}

/// One command's counters in one resource group.
struct CommandCounters {
    total: (ShardedCounter, ShardedCounter),
    by_sql_type: [Option<(ShardedCounter, ShardedCounter)>; 6],
}

impl CommandCounters {
    /// Go `addQueryMetrics`' group label: a command with bound counters
    /// counts a session of no group in the default one.
    fn group_label(code: u8, group: &str) -> &str {
        if group.is_empty() && CACHED_COMMANDS.iter().any(|(command, _)| *command == code) {
            "default"
        } else {
            group
        }
    }

    fn new(code: u8, group: &str) -> Self {
        let (command, group) = (cmd_to_string(code), Self::group_label(code, group));
        Self {
            total: (
                QUERIES.with_label_values(&[&command, "OK", group]),
                QUERIES.with_label_values(&[&command, "Error", group]),
            ),
            by_sql_type: std::array::from_fn(|_| None),
        }
    }

    fn count(&mut self, code: u8, group: &str, sql_type: QuerySqlType, failed: bool) {
        let typed = self.by_sql_type[sql_type as usize].get_or_insert_with(|| {
            let (command, group) = (cmd_to_string(code), Self::group_label(code, group));
            let of = |result| QUERIES_BY_SQL_TYPE.with_label_values(&[&command, result, group, sql_type.label()]);
            (of("OK"), of("Error"))
        });
        for (ok, error) in [&self.total, typed] {
            if failed { error.inc() } else { ok.inc() }
        }
    }
}

struct GroupMetrics {
    name: String,
    fast_counters: RefCell<[Option<CommandCounters>; 32]>,
    counters: RefCell<HashMap<u8, CommandCounters, foldhash::fast::FixedState>>,
}

fn group_metrics(name: &str) -> Rc<GroupMetrics> {
    GROUPS.with(|groups| {
        let mut groups = groups.borrow_mut();
        if let Some(group) = groups.get(name) {
            return Rc::clone(group);
        }
        // Bound worker-local cache memory independently of registry cardinality.
        if groups.len() >= 64 {
            groups.clear();
        }
        let group = Rc::new(GroupMetrics {
            name: name.to_owned(),
            fast_counters: RefCell::new(std::array::from_fn(|_| None)),
            counters: RefCell::default(),
        });
        groups.insert(name.to_owned(), Rc::clone(&group));
        group
    })
}

pub(crate) fn record_error() {
    COMMAND_FAILED.set(true);
}

/// Go `server.go:303`: every accepted connection enters `ConnGauge` under
/// the default group label before any session exists.
pub(crate) fn note_connection_start() {
    CONNECTION_RESOURCE_GROUP.with(|group| *group.borrow_mut() = "default".to_owned());
    tidb_metrics::server::CONN_GAUGE
        .with_label_values(&["default"])
        .inc();
}

/// Go `conn.go:435-439`: the connection's end decrements the gauge under
/// the group its session last belonged to (the default label when no
/// session opened).
pub(crate) fn note_connection_end() {
    let group = CONNECTION_RESOURCE_GROUP.with(|group| group.borrow().clone());
    tidb_metrics::server::CONN_GAUGE
        .with_label_values(&[&group])
        .dec();
}

/// The resource group label Go reads from the session vars at the dispatch
/// error site (`conn.go:1302`).
pub(crate) fn current_connection_resource_group() -> String {
    CONNECTION_RESOURCE_GROUP.with(|group| group.borrow().clone())
}

/// Go `conn.go:461-470` `moveResourceGroupCounter`: a group switch moves
/// the connection gauge between labels exactly once.
#[cold]
#[inline(never)]
fn note_resource_group_move(previous: &str, current: &str) {
    let previous = if previous.is_empty() {
        "default"
    } else {
        previous
    };
    if previous != current {
        tidb_metrics::server::CONN_GAUGE
            .with_label_values(&[previous])
            .dec();
        tidb_metrics::server::CONN_GAUGE
            .with_label_values(&[current])
            .inc();
        CONNECTION_RESOURCE_GROUP.with(|group| {
            let mut g = group.borrow_mut();
            g.clear();
            g.push_str(current);
        });
    }
}

/// Each connection dispatch runs synchronously on one worker. A scope guard
/// includes early returns and rejected commands without counting idle time.
pub(crate) struct CommandMetrics {
    pub(crate) skip: bool,
    pub(crate) sql_type: &'static str,
    /// Go `SessionVars.InMultiStmts` of a COM_QUERY: the duration covers the
    /// whole command, so it is labeled `MultiStmt` rather than by its last
    /// statement. Other commands never carry it.
    pub(crate) multi_statement: bool,
    /// Go `clientConn.querySQLType`: the SQL type of the command's one
    /// statement, `Other` until it is known.
    pub(crate) query_sql_type: QuerySqlType,
    group: Rc<GroupMetrics>,
    /// Go `StmtCtx.ResourceGroupName`, the durations' label; none until the
    /// command ran.
    statement_group: Option<Rc<GroupMetrics>>,
    statement: StatementMetrics,
    code: u8,
    started: tidb_goruntime::time::Instant,
}

impl CommandMetrics {
    pub(crate) fn start(code: u8, resource_group: &str) -> Self {
        let started = tidb_goruntime::time::Instant::now();
        COMMAND_FAILED.set(false);
        let group = group_metrics(resource_group);
        let build = || CommandCounters::new(code, resource_group);
        // Resolved into the group's cache here and counted from it when the
        // command ends (Go `QueryTotalCounter.WithLabelValues(...).Inc()`):
        // the command holds no counter handles of its own, whose clone and
        // drop wrote reference counts every connection shares.
        if (code as usize) < 32 {
            group.fast_counters.borrow_mut()[code as usize].get_or_insert_with(build);
        } else {
            group.counters.borrow_mut().entry(code).or_insert_with(build);
        }
        Self {
            skip: false,
            sql_type: "general",
            multi_statement: false,
            query_sql_type: QuerySqlType::Other,
            statement_group: None,
            statement: StatementMetrics::default(),
            group,
            code,
            started,
        }
    }
}

/// What the command's last statement read, for Go `addQueryMetrics`.
#[derive(Default)]
struct StatementMetrics {
    /// The database labels; none is the one empty label.
    dbs: Vec<String>,
    request_count: i64,
    scan: Option<ScanMetrics>,
}

/// The parts of Go `ExecDetails.ScanDetail` a command records.
struct ScanMetrics {
    processed_keys: i64,
    ia_cache_hit_count: u64,
    ia: IaRemoteReadSegmentStats,
}

impl StatementMetrics {
    /// The histograms and counters of one database label.
    fn observe(&self, sql_type: &str, db: &str) {
        use tidb_metrics::server as m;
        let labels = &[sql_type, db];
        with_series(&m::QUERY_STATEMENT_RPC_COUNT, labels, |rpc| rpc.observe(self.request_count as f64));
        let Some(scan) = &self.scan else {
            return;
        };
        with_series(&m::QUERY_STATEMENT_PROCESSED_KEYS, labels, |keys| keys.observe(scan.processed_keys as f64));
        with_series(&m::IA_CACHE_HIT_COUNT, labels, |hits| hits.inc_by(scan.ia_cache_hit_count));
        with_series(&m::IA_REMOTE_READ_SEGMENT_COUNT, labels, |count| count.inc_by(scan.ia.count));
        with_series(&m::IA_REMOTE_READ_SEGMENT_SIZE_BYTES, labels, |size| size.inc_by(scan.ia.bytes));
        if !scan.ia.wait_time.is_zero() {
            with_series(&m::IA_REMOTE_READ_SEGMENT_WAIT_DURATION, labels, |wait| {
                wait.observe(scan.ia.wait_time.as_secs_f64());
            });
        }
    }
}

impl CommandMetrics {
    /// Takes what the command's last statement leaves the metrics.
    pub(crate) fn set_statement(&mut self, dbs: DbNames<'_>, details: Option<&ExecDetails>) {
        let scan = details.and_then(|details| details.cop_exec_details.scan_detail.as_ref());
        self.statement = StatementMetrics {
            dbs: dbs.filter(|db| !db.is_empty()).map(Cow::into_owned).collect(),
            request_count: details.map_or(0, |details| details.request_count),
            scan: scan.map(|scan| ScanMetrics {
                processed_keys: scan.processed_keys,
                ia_cache_hit_count: scan.ia_cache_hit_count,
                ia: get_ia_remote_read_segment_stats(Some(scan)),
            }),
        };
    }

    pub(crate) fn set_resource_groups(&mut self, current: &str, statement: &str) {
        note_resource_group_move(&self.group.name, current);
        if self.group.name != current {
            // Rebind without changing the command's start or error state.
            let failed = COMMAND_FAILED.get();
            let mut rebound = Self::start(self.code, current);
            COMMAND_FAILED.set(failed);
            self.group = Rc::clone(&rebound.group);
            rebound.skip = true;
        }
        self.statement_group =
            Some(if self.group.name == statement { Rc::clone(&self.group) } else { group_metrics(statement) });
    }
}

impl Drop for CommandMetrics {
    fn drop(&mut self) {
        if !self.skip {
            // Go `addQueryMetrics`: `CommandDurationHistogram` is labeled
            // `MultiStmt` for a multi-statement COM_QUERY, the statement's
            // metrics by its last statement.
            let command_sql_type = if self.code == 3 && self.multi_statement { "MultiStmt" } else { self.sql_type };
            let elapsed = self.started.elapsed().as_secs_f64();
            let group = &self.statement_group.as_ref().unwrap_or(&self.group).name;
            let observe = |db: &str| {
                with_series(
                    &tidb_metrics::server::COMMAND_DURATION_HISTOGRAM,
                    &[command_sql_type, db, group],
                    |duration| duration.observe(elapsed),
                );
                self.statement.observe(self.sql_type, db);
            };
            if self.statement.dbs.is_empty() {
                observe("");
            }
            self.statement.dbs.iter().for_each(|db| observe(db));
            let failed = COMMAND_FAILED.get();
            if (self.code as usize) < 32 {
                if let Some(counters) = &mut self.group.fast_counters.borrow_mut()[self.code as usize] {
                    counters.count(self.code, &self.group.name, self.query_sql_type, failed);
                }
            } else if let Some(counters) = self.group.counters.borrow_mut().get_mut(&self.code) {
                counters.count(self.code, &self.group.name, self.query_sql_type, failed);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn command_scope_counts_errors_once_and_resets_for_next_command() {
        let group = group_metrics("scope-test");
        {
            let _guard = CommandMetrics::start(3, "scope-test");
            record_error();
            record_error();
        }
        drop(CommandMetrics::start(3, "scope-test"));
        {
            let mut ddl = CommandMetrics::start(3, "scope-test");
            ddl.skip = true;
        }
        let fast = group.fast_counters.borrow();
        let (ok, error) = &fast[3].as_ref().unwrap().total;
        assert_eq!(ok.get(), 1.0);
        assert_eq!(error.get(), 1.0);
        assert_eq!(
            tidb_metrics::server::COMMAND_DURATION_HISTOGRAM
                .with_label_values(&["general", "", "scope-test"])
                .get_sample_count(),
            2
        );
    }

    /// Go `addQueryMetrics` records what the command's last statement read
    /// under the statement's type, once per database label.
    #[test]
    fn a_command_records_what_its_statement_read() {
        use tidb_metrics::server as m;
        let mut details = ExecDetails { request_count: 3, ..Default::default() };
        let observe = |details: Option<&ExecDetails>| {
            let mut command = CommandMetrics::start(3, "statement-read");
            command.sql_type = "Select";
            command.multi_statement = true;
            command.set_statement(
                tidb_metrics::metricsutil::get_db_names(true, ["rd1", "rd2", "rd1"], ""),
                details,
            );
        };
        observe(Some(&details));
        let labels = &["Select", "rd1"];
        let rpc = m::QUERY_STATEMENT_RPC_COUNT.with_label_values(labels);
        let keys = m::QUERY_STATEMENT_PROCESSED_KEYS.with_label_values(labels);
        assert_eq!((rpc.get_sample_count(), rpc.get_sample_sum()), (1, 3.0));
        assert_eq!(keys.get_sample_count(), 0, "no scan details");

        details.cop_exec_details.scan_detail = Some(tikv_client::util::ScanDetail {
            processed_keys: 7,
            ia_cache_hit_count: 2,
            ia_remote_read_segment_count: 4,
            ia_remote_read_segment_bytes: 1024,
            ia_remote_read_segment_duration: std::time::Duration::from_millis(500),
            ..Default::default()
        });
        observe(Some(&details));
        assert_eq!((rpc.get_sample_count(), rpc.get_sample_sum()), (2, 6.0));
        assert_eq!((keys.get_sample_count(), keys.get_sample_sum()), (1, 7.0));
        assert_eq!(m::IA_CACHE_HIT_COUNT.with_label_values(labels).get(), 2.0);
        assert_eq!(m::IA_REMOTE_READ_SEGMENT_COUNT.with_label_values(labels).get(), 4.0);
        assert_eq!(m::IA_REMOTE_READ_SEGMENT_SIZE_BYTES.with_label_values(labels).get(), 1024.0);
        assert_eq!(m::IA_REMOTE_READ_SEGMENT_WAIT_DURATION.with_label_values(labels).get_sample_sum(), 0.5);
        for db in ["rd1", "rd2"] {
            let duration = m::COMMAND_DURATION_HISTOGRAM.with_label_values(&["MultiStmt", db, "statement-read"]);
            assert_eq!(duration.get_sample_count(), 2, "{db}");
        }
        // A command after no statement still counts its zero requests.
        observe(None);
        assert_eq!((rpc.get_sample_count(), rpc.get_sample_sum()), (3, 6.0));
    }

    /// Go `TestStatementDurationMetrics`, "command label boundaries": a
    /// multi-statement COM_QUERY is one `MultiStmt` command, never labeled
    /// by its last statement; other commands never carry the flag.
    #[test]
    fn test_statement_duration_metrics_command_label_boundaries() {
        let count = |sql_type: &str| {
            tidb_metrics::server::COMMAND_DURATION_HISTOGRAM
                .with_label_values(&[sql_type, "", "label-boundaries"])
                .get_sample_count()
        };
        for (code, multi_statement, label) in [
            (3, true, "MultiStmt"),
            (3, false, "Select"),
            (14, true, "Select"),
            (23, true, "Select"),
        ] {
            let (multi_before, select_before) = (count("MultiStmt"), count("Select"));
            {
                let mut metrics = CommandMetrics::start(code, "label-boundaries");
                metrics.sql_type = "Select";
                metrics.multi_statement = multi_statement;
            }
            let (multi, select) = (count("MultiStmt") - multi_before, count("Select") - select_before);
            assert_eq!((multi, select), if label == "MultiStmt" { (1, 0) } else { (0, 1) }, "{code} {multi_statement}");
        }
    }

    #[test]
    fn worker_metric_handles_are_reused_and_cache_is_bounded() {
        let first = group_metrics("cache-test");
        assert!(Rc::ptr_eq(&first, &group_metrics("cache-test")));
        for _ in 0..2 {
            let mut guard = CommandMetrics::start(23, "cache-test");
            guard.sql_type = "Select";
        }
        assert_eq!(
            first.fast_counters.borrow().iter().filter(|e| e.is_some()).count()
                + first.counters.borrow().len(),
            1
        );
        for index in 0..128 {
            group_metrics(&format!("cache-{index}"));
        }
        GROUPS.with(|groups| assert!(groups.borrow().len() <= 64));
        // Cache eviction must not remove registered collectors or invalidate handles.
        assert_eq!(first.fast_counters.borrow()[23].as_ref().unwrap().total.0.get(), 2.0);
    }
}
