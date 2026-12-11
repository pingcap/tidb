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

//! The integration corpus replayed through the production node over the
//! embedded store -- the stack `tidb-server --store unistore` serves, and the
//! one Go's own integration runner uses (`mockstore.EmbedUnistoreDriver`).
//!
//! The comparison is `difftest_result_tests::replay`'s; this module supplies
//! the backend: each statement goes through the connection's COM_QUERY path
//! and its rows are read back from the server's own result-set packets.

use std::collections::BTreeMap;
use std::sync::Arc;
use tidb_session::domain::cluster_session_node::DomainSessions as _;

use difftest_result_tests::mysql_tester::{
    recording_server_time_zone, topic_database, MYSQL_TESTER_CONNECTION_SETUP,
};
use difftest_result_tests::mysqltest_script::ConnectionCmd;
use difftest_result_tests::replay::{
    run_topic, run_topics_in_parallel, ReplayBackend, ReplaySession,
};
use tidb_driver_error::DriverError;
use tidb_executor::StmtOutput;
use tidb_terror::MysqlError;

use crate::domain_test_support::{scramble, session_context_with_identity, ABC_HASH, SALT};
use tidb_session::domain::configured_user_store::ConfiguredUserStore;
use tidb_store_driver_error::sql_query_error::SqlQueryError;

use crate::driver::QuerySession;
use tidb_session::domain::unistore_node::{unistore_cluster_session_stack, UnistoreClusterStack};

/// The connection mysql-tester starts every script on.
const DEFAULT_CONNECTION: &str = "default";

/// One connection: a production session and the output names of its last
/// result, which the comparison reads after the statement.
struct UnistoreSession {
    session: tidb_session::Session,
    output_names: Vec<tidb_datatype::FieldNameMetadata>,
    /// The connection's cancellation, which the connection loop installs the
    /// session's query cancellation into for every command: the kill target
    /// the process list's `KILL`/`max_execution_time` reaches.
    cancellation: tidb_session::domain::session_api::ConnectionCancellation,
}

fn driver_error(error: SqlQueryError) -> DriverError {
    DriverError::Mysql(
        MysqlError::from_parts(error.code, error.state, error.message)
            .with_identity_opt(error.identity),
    )
}

fn source_error(error: MysqlError) -> DriverError {
    DriverError::Mysql(error)
}

impl ReplaySession for UnistoreSession {
    fn split_statements(
        &mut self,
        sql: &str,
        client_multi_statements: bool,
    ) -> Result<Vec<String>, DriverError> {
        QuerySession::migration_session(&mut self.session)
            .expect("a cluster session owns its SQL session")
            .split_statements(sql, client_multi_statements)
    }

    /// The connection loop's COM_QUERY order for one statement
    /// (`mysql_connection.rs`): parse once, then transaction control, then a
    /// write answered by an OK packet, and only then a result-set query.
    fn run_with_columns(&mut self, sql: &str) -> Result<StmtOutput, DriverError> {
        self.output_names.clear();
        // `mysql_connection` installs the session's query cancellation for
        // the whole command, so a kill or `max_execution_time` interrupts it.
        let _query_cancellation = QuerySession::query_cancellation(&self.session)
            .map(|active| self.cancellation.install(active));
        let stmt = match QuerySession::parse_statement(&mut self.session, sql) {
            Ok(stmt) => stmt,
            Err(error) => {
                QuerySession::record_parse_failure(&mut self.session, &error);
                return Err(driver_error(error));
            }
        };
        // One `ExecuteStmt`, as the connection runs it. The rows a client
        // reads are the server's result-set packets, so the comparison reads
        // exactly those: the connection's own writer frames the result and it
        // is decoded as mysql-tester decodes it.
        // Go `clientConn.dispatch`'s `initResultEncoder`, once per command:
        // the session's `@@character_set_results`, as `mysql_connection`
        // builds it (an unregistered name is Go's unset state).
        let result_encoder = tidb_format_textrow::result_encoder::ResultEncoder::new(
            QuerySession::result_charset(&self.session).as_ref(),
        )
        .unwrap_or_else(|_| tidb_format_textrow::result_encoder::ResultEncoder::null());
        let response = match QuerySession::execute_stmt(&mut self.session, sql, &stmt)
            .map_err(driver_error)?
        {
            Some(mut result) => Some(
                crate::connection_resultset::write_connection_result_set(
                    result.source(),
                    crate::resultset::ResultSetOptions {
                        result_encoder,
                        ..crate::resultset::ResultSetOptions::default()
                    },
                    1024,
                )
                .map_err(|error| source_error(error.cause))?,
            ),
            None => None,
        };
        let Some(response) = response else {
            // LOAD STATS parks a file request the connection answers with the
            // client's file, which mysql-tester reads relative to
            // `tests/integrationtest`.
            if let Some(path) = QuerySession::take_local_infile_request(&mut self.session) {
                let data =
                    std::fs::read(difftest_result_tests::replay::integrationtest_dir().join(&path))
                        .map_err(|error| {
                            DriverError::Mysql(MysqlError::unknown(format!(
                                "client file `{path}`: {error}"
                            )))
                        })?;
                QuerySession::finish_local_infile(&mut self.session, &data)
                    .map_err(driver_error)?;
            }
            return Ok(StmtOutput::Affected(QuerySession::affected_rows(
                &self.session,
            )));
        };
        if let Some(session) = QuerySession::migration_session(&mut self.session) {
            self.output_names = session.last_result_output_names().0.to_vec();
        }
        decode_text_result_set(&response.framed)
    }

    fn last_result_output_names(&self) -> Vec<tidb_datatype::FieldNameMetadata> {
        self.output_names.clone()
    }
}

/// Decodes one text-protocol result set -- column count, column definitions,
/// EOF, length-encoded rows, EOF -- into the column names and each cell's
/// wire text, typed as a plain string so the harness renders it unchanged.
fn decode_text_result_set(framed: &[u8]) -> Result<StmtOutput, DriverError> {
    fn malformed(what: &str) -> DriverError {
        DriverError::Mysql(MysqlError::unknown(format!("malformed result set: {what}")))
    }
    fn packets(framed: &[u8]) -> Result<Vec<&[u8]>, DriverError> {
        let mut packets = Vec::new();
        let mut at = 0;
        while at < framed.len() {
            let header = framed
                .get(at..at + 4)
                .ok_or_else(|| malformed("short header"))?;
            let length = usize::from(header[0])
                | (usize::from(header[1]) << 8)
                | (usize::from(header[2]) << 16);
            let payload = framed
                .get(at + 4..at + 4 + length)
                .ok_or_else(|| malformed("short payload"))?;
            packets.push(payload);
            at += 4 + length;
        }
        Ok(packets)
    }
    /// A length-encoded integer; `None` is the NULL marker.
    fn length(buf: &[u8], at: &mut usize) -> Result<Option<u64>, DriverError> {
        let first = *buf.get(*at).ok_or_else(|| malformed("missing length"))?;
        *at += 1;
        let width = match first {
            0xfb => return Ok(None),
            0xfc => 2,
            0xfd => 3,
            0xfe => 8,
            value => return Ok(Some(u64::from(value))),
        };
        let bytes = buf
            .get(*at..*at + width)
            .ok_or_else(|| malformed("short length"))?;
        *at += width;
        Ok(Some(
            bytes
                .iter()
                .rev()
                .fold(0u64, |value, byte| (value << 8) | u64::from(*byte)),
        ))
    }
    fn text<'b>(buf: &'b [u8], at: &mut usize) -> Result<Option<&'b [u8]>, DriverError> {
        let Some(len) = length(buf, at)? else {
            return Ok(None);
        };
        let len = usize::try_from(len).map_err(|_| malformed("huge cell"))?;
        let bytes = buf
            .get(*at..*at + len)
            .ok_or_else(|| malformed("short cell"))?;
        *at += len;
        Ok(Some(bytes))
    }
    let is_eof = |packet: &[u8]| packet.first() == Some(&0xfe) && packet.len() < 9;
    let packets = packets(framed)?;
    let mut packets = packets.into_iter();
    let count_packet = packets.next().ok_or_else(|| malformed("no column count"))?;
    let count = length(count_packet, &mut 0)?.ok_or_else(|| malformed("null column count"))?;
    let text_type = tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::VarString);
    let mut columns = Vec::new();
    for _ in 0..count {
        let definition = packets.next().ok_or_else(|| malformed("missing column"))?;
        let mut at = 0;
        // catalog, schema, table, org_table, then the display name.
        for _ in 0..4 {
            text(definition, &mut at)?;
        }
        let name = text(definition, &mut at)?.unwrap_or_default();
        columns.push((
            String::from_utf8_lossy(name).into_owned(),
            text_type.clone(),
        ));
    }
    if packets
        .as_slice()
        .first()
        .is_some_and(|packet| is_eof(packet))
    {
        packets.next();
    }
    let mut rows = Vec::new();
    for packet in packets {
        if is_eof(packet) {
            break;
        }
        let mut at = 0;
        let mut row = Vec::with_capacity(columns.len());
        for _ in 0..columns.len() {
            row.push(match text(packet, &mut at)? {
                Some(bytes) => tidb_datatype::Datum::Bytes(bytes.to_vec()),
                None => tidb_datatype::Datum::Null,
            });
        }
        rows.push(row);
    }
    Ok(StmtOutput::Rows { columns, rows })
}

/// A topic's connections over one fresh embedded store.
struct UnistoreConnections {
    stack: UnistoreClusterStack,
    /// The node's status listener: the recording server served its CLUSTER_*
    /// tables' TiDB tasks there.
    _status: crate::http_status::StatusServer,
    /// Go `BootstrapSession`'s `dom.InitDistTaskLoop()`, as the server's
    /// main holds it: IMPORT INTO's prechecks run on the task manager's
    /// sessions.
    _dist_task_loop: tidb_domain_core::domain::dist_task::DistTaskLoop,
    users: Arc<ConfiguredUserStore>,
    sessions: BTreeMap<String, UnistoreSession>,
    current: String,
    next_connection_id: u64,
}

impl UnistoreConnections {
    /// Opens a root connection with mysql-tester's per-connection setup, on
    /// `database` when one is named. Root logs in through the node's own
    /// account store, as every mysql-tester connection does: a throwaway
    /// store's sysvar table is not this domain's, and its first read would
    /// rerun the process-wide `SetGlobal` hooks with registry defaults
    /// (resetting `tidb_redact_log` to ON over init.sql's OFF).
    fn open_root(&mut self, database: Option<&str>) -> Result<UnistoreSession, String> {
        self.open_account("root", "127.0.0.1", "", database)
    }

    /// Logs `user` in from `host` the way mysql-tester does -- its password
    /// scrambled against the handshake salt, through the node's own account
    /// verification -- and opens the connection.
    fn open_account(
        &mut self,
        user: &str,
        host: &str,
        password: &str,
        database: Option<&str>,
    ) -> Result<UnistoreSession, String> {
        let remote = if host == "localhost" {
            "127.0.0.1"
        } else {
            host
        };
        let response = if password.is_empty() {
            Vec::new()
        } else {
            scramble(password.as_bytes(), &SALT).to_vec()
        };
        let identity = self
            .users
            .authenticate_native(user, remote, &SALT, &response)
            .map_err(|error| format!("log in `{user}`@`{host}`: {error:?}"))?;
        let connection_id = self.next_connection_id;
        self.open_with(
            session_context_with_identity(connection_id, identity),
            database,
        )
    }

    fn open_with(
        &mut self,
        context: tidb_session::domain::session_api::SessionContext,
        database: Option<&str>,
    ) -> Result<UnistoreSession, String> {
        let connection_id = self.next_connection_id;
        self.next_connection_id += 1;
        let cancellation = context.cancellation.clone();
        let session = self
            .stack
            .factory
            .open_session(context)
            .map_err(|error| format!("open connection {connection_id}: {}", error.message))?;
        let mut session = UnistoreSession {
            session,
            output_names: Vec::new(),
            cancellation,
        };
        // A handshake naming no schema leaves the connection with none
        // selected, as `mysql_connection` applies it: `connect (c, h, u,,)`
        // answers `SHOW TABLES` with 1046.
        if database.is_none() {
            session.session.deselect_database();
        }
        for setup in MYSQL_TESTER_CONNECTION_SETUP {
            session
                .run_with_columns(setup)
                .map_err(|error| format!("connection setup `{setup}`: {error:?}"))?;
        }
        if let Some(database) = database {
            session
                .run_with_columns(&format!("use `{database}`"))
                .map_err(|error| format!("use `{database}`: {error:?}"))?;
        }
        Ok(session)
    }
}

impl ReplayBackend for UnistoreConnections {
    fn open(topic: &str) -> Result<Self, String> {
        recording_server_time_zone();
        // The corpus was recorded by a server started with
        // `tests/integrationtest/config.toml` (`stats-lease = "0"`, table
        // locks enabled, new charset and expression indexes allowed): that
        // file is the environment the recorded answers belong to.
        let recording_config =
            difftest_result_tests::replay::integrationtest_dir().join("config.toml");
        let recording_config = recording_config.to_string_lossy().into_owned();
        let status_port = crate::node_status::free_status_port().to_string();
        let config = crate::parse_node_config([
            "tidb-server",
            "--store",
            "unistore",
            "-P",
            "0",
            "--status",
            status_port.as_str(),
            "--config",
            recording_config.as_str(),
        ])
        .map_err(|error| format!("node config: {error:?}"))?;
        let users = Arc::new(
            ConfiguredUserStore::parse(&format!("root\t%\tmysql_native_password\t{ABC_HASH}\n"))
                .map_err(|error| format!("configured user store: {error:?}"))?,
        );
        let stack = unistore_cluster_session_stack(&config, &users, None, None)
            .map_err(|error| format!("unistore stack: {error:?}"))?;
        // The harness is the server's main here: Go `go dom.ExpensiveQueryHandle().
        // SetSessionManager(svr).Run()`, which interrupts a statement past its
        // `max_execution_time`.
        crate::sql_node::run_expensive_query_handle(
            stack.factory.expensive_query_handle(),
            stack.factory.session_manager(),
        );
        let status = crate::node_status::serve_status_for_test(&config, &stack.factory);
        // Go `BootstrapSession` ends with `dom.InitDistTaskLoop()`.
        let dist_task_loop = stack.factory.init_dist_task_loop()?;
        let mut pool = UnistoreConnections {
            stack,
            _status: status,
            _dist_task_loop: dist_task_loop,
            users,
            sessions: BTreeMap::new(),
            current: DEFAULT_CONNECTION.to_owned(),
            next_connection_id: 1,
        };
        // Go `run-tests.sh` starts the server with `-initialize-sql-file
        // init.sql` (47dc1214658: "Keep literal values visible in
        // integration-test errors and EXPLAIN output"). A corpus recorded
        // before that file existed was recorded under the then-default
        // `tidb_redact_log = OFF`, which is what the file sets. It runs on a
        // session of its own, before any connection the topic uses opens.
        let init_sql = difftest_result_tests::replay::integrationtest_dir().join("init.sql");
        let init_sql = std::fs::read_to_string(&init_sql)
            .unwrap_or_else(|_| "SET GLOBAL tidb_redact_log = OFF;".to_owned());
        {
            let mut init = pool.open_root(None)?;
            for statement in init_sql
                .lines()
                .filter(|line| !line.trim_start().starts_with("--"))
                .collect::<Vec<_>>()
                .join("\n")
                .split(';')
                .map(str::trim)
                .filter(|statement| !statement.is_empty())
            {
                init.run_with_columns(statement)
                    .map_err(|error| format!("init.sql `{statement}`: {error:?}"))?;
            }
        }
        let database = topic_database(topic);
        let mut session = pool.open_root(None)?;
        session
            .run_with_columns(&format!("create database if not exists `{database}`"))
            .map_err(|error| format!("create topic database `{database}`: {error:?}"))?;
        session
            .run_with_columns(&format!("use `{database}`"))
            .map_err(|error| format!("use topic database `{database}`: {error:?}"))?;
        pool.sessions.insert(DEFAULT_CONNECTION.to_owned(), session);
        Ok(pool)
    }

    fn apply(&mut self, cmd: &ConnectionCmd) -> Result<(), String> {
        match cmd {
            ConnectionCmd::Open {
                name,
                host,
                user,
                password,
                db,
            } => {
                let database = (!db.is_empty()).then_some(db.as_str());
                let session = if user == "root" {
                    self.open_root(database)?
                } else {
                    self.open_account(user, host, password, database)?
                };
                self.sessions.insert(name.clone(), session);
                self.current = name.clone();
                Ok(())
            }
            ConnectionCmd::Switch(name) => {
                if !self.sessions.contains_key(name) {
                    return Err(format!("`connection {name}` names no open connection"));
                }
                self.current = name.clone();
                Ok(())
            }
            ConnectionCmd::Close(name) => {
                if self.sessions.remove(name).is_none() {
                    return Err(format!("`disconnect {name}` names no open connection"));
                }
                if self.current == *name {
                    self.current = DEFAULT_CONNECTION.to_owned();
                }
                Ok(())
            }
        }
    }

    fn with_current<R>(&mut self, body: &mut dyn FnMut(&mut dyn ReplaySession) -> R) -> R {
        let session = self
            .sessions
            .get_mut(&self.current)
            .expect("the current connection is open: `apply` never leaves a dangling name");
        body(session)
    }
}

/// Replays each topic named by `INTEGRATION_TOPIC` (comma-separated) and
/// prints one line per topic, with its divergences under
/// `INTEGRATION_SHOW_DIVERGENCES` and its time per statement kind under
/// `INTEGRATION_TIMING`. The gate below runs it once per topic; it
/// is also how to replay a topic by hand:
///
///     INTEGRATION_TOPIC=executor/update cargo test -p tidb-server --lib \
///         replay_topics -- --ignored --nocapture
#[test]
#[ignore = "replays the topics named by INTEGRATION_TOPIC"]
fn replay_topics() {
    let Ok(topics) = std::env::var("INTEGRATION_TOPIC") else {
        return;
    };
    // The recordings come from Go's `make server` binary, built without the
    // `intest` tag; this test binary has it (one test feature set), so the
    // process takes the untagged behavior before it boots a store.
    tidb_intest::set_in_test(false);
    // Go's run-tests.sh starts tidb-server inside `tests/integrationtest`, so
    // the server's relative paths (`INTO OUTFILE`) and mysql-tester's
    // (`LOAD DATA LOCAL INFILE`, `--remove_file`) name the same files.
    std::env::set_current_dir(difftest_result_tests::replay::integrationtest_dir())
        .expect("enter the integration test directory");
    for topic in topics
        .split(',')
        .map(str::trim)
        .filter(|topic| !topic.is_empty())
    {
        let started = std::time::Instant::now();
        match run_topic::<UnistoreConnections>(topic) {
            Ok(report) => {
                eprintln!(
                    "{:>5} matched {:>5} diverged of {:>5} in {:>6}ms  {topic}  {:?} {:?}",
                    report.matched_total(),
                    report.divergences.len(),
                    report.total(),
                    started.elapsed().as_millis(),
                    report.matched,
                    report.skipped,
                );
                if std::env::var_os("INTEGRATION_SHOW_DIVERGENCES").is_some() {
                    eprintln!("{}", report.divergences.join(""));
                }
                if std::env::var_os("INTEGRATION_TIMING").is_some() {
                    let mut kinds: Vec<_> = report.statement_time.iter().collect();
                    kinds.sort_by(|left, right| right.1 .1.cmp(&left.1 .1));
                    for (kind, (count, spent)) in kinds.iter().take(12) {
                        eprintln!("  {spent:>9.2?} {count:>6} x {kind}");
                    }
                }
                // Tab-separated lines for the gate: the topic's counts, each
                // divergence's headline (`--- [topic] sql`), and each
                // statement refused where TiDB answered (Debug-quoted, so a
                // statement spanning lines stays one field).
                eprintln!(
                    "REPLAY-TOPIC\t{topic}\t{}\t{}",
                    report.divergences.len(),
                    report.out_of_domain.len(),
                );
                for divergence in &report.divergences {
                    let headline = divergence
                        .lines()
                        .find(|line| line.starts_with("--- "))
                        .unwrap_or("--- <no headline>");
                    eprintln!("REPLAY-DIVERGENCE\t{topic}\t{headline}");
                }
                for (sql, error) in &report.out_of_domain {
                    eprintln!("REPLAY-OUT-OF-DOMAIN\t{topic}\t{sql:?}\t{error:?}");
                }
            }
            Err(reason) => eprintln!("UNALIGNED {topic}: {reason}"),
        }
    }
}

/// Statements whose recorded answer depends on when a background loop ticked
/// relative to the statements, in TiDB and in this replay alike, so either
/// answer is TiDB's: the estimate of `t`'s global (dynamic-prune) statistics
/// after a static-mode `ANALYZE` uses the unique index only once the DDL
/// notifier (Go `NewDDLNotifier`'s 1s poll) has delivered CREATE TABLE's
/// event, whose `mysql.stats_histograms` rows the `ANALYZE`'s cache refresh
/// (`statsHandle.Update`) then keeps as index metadata; before that the
/// global table is loaded without them (`TableStatsFromStorage`). Likewise
/// `explain_easy_stats`' statuses of the never-analyzed `t1.c2` and `t2.c1`:
/// when CREATE TABLE's event lands before LOAD STATS refreshes the cache, the
/// event's uninitialized `stats_histograms` row is loaded as a column object
/// and the EXPLAIN prints `unInitialized` instead of the recorded `missing`
/// (a Go master tidb-server prints it too when the topic runs with a 0.3 s
/// pause after each statement, 2026-12-11; under gate load the topic takes
/// seconds). Neither counts as a divergence.
const TIMING_DEPENDENT_RECORDINGS: &[&str] = &[
    "[planner/core/casetest/partition/partition_pruner] explain format = 'brief' select * from t where b in (1,2);",
    "[planner/core/casetest/partition/partition_pruner] explain format = 'brief' select * from t where b in (1,2) and a like '%a%';",
    "[explain_easy_stats] explain format = 'plan_tree' select t1.c1, t1.c2 from t1 where t1.c2 = 1;",
    "[explain_easy_stats] explain format = 'plan_tree' select * from t1 left join t2 on t1.c2 = t2.c1 where t1.c1 > 1;",
    "[explain_easy_stats] explain format = 'plan_tree' delete from t1 where t1.c2 = 1;",
    "[explain_easy_stats] explain format = 'plan_tree' select * from t1 where c1 > 1 and c2 = 1 and c3 < 1;",
];

/// Statements whose recording is older than the Go this rewrite follows,
/// each confirmed against that Go: Go now prints `USE_INDEX(`t`)` where the
/// recording has `USE_INDEX(`t` )`, and Go master's `executor/show` result
/// lists SOUNDEX (7844a33138d) in `SHOW BUILTINS`; Go master's
/// `ddl/column_modify` result (307fb3d6ead) allows converting a binary
/// column to utf8, utf8mb4 and latin1, leaving it `varchar(10) CHARACTER SET
/// latin1 COLLATE latin1_bin`; Go master (d152e4b78d3) answers LEFT JOIN
/// LATERAL where the recording has `Error 3809`; Go master (2bb0d68d5da)
/// answers `SQL_CALC_FOUND_ROWS` natively where the recording has the noop
/// refusal; Go master (72f98c5258b) makes `tidb_paging_size_bytes`
/// GLOBAL-only, so neither a SET_VAR hint nor a session SET changes it. An
/// entry starting with
/// `[topic]` matches that topic's statement only. Exact: a statement that
/// stops diverging leaves the list.
const STALE_RECORDINGS: &[&str] = &[
    "batch on a limit 10 dry run insert into t1 select /*+ USE_INDEX(t) */ * from t;",
    "batch on a limit 10 dry run insert into t1 select /*+ USE_INDEX(t) */ * from t on duplicate key update t1.b=t.b;",
    "batch on a limit 10 dry run delete /*+ USE_INDEX(t) */ from t;",
    "show builtins;",
    "[ddl/column_modify] alter table t modify column a varchar(10) charset utf8 collate utf8_bin;",
    "[ddl/column_modify] alter table t modify column a varchar(10) charset utf8mb4 collate utf8mb4_bin;",
    "[ddl/column_modify] alter table t modify column a varchar(10) charset latin1 collate latin1_bin;",
    "[ddl/column_modify] show create table t;",
    "[planner/core/lateral_join] select * from t1 left join lateral (select b from t2 where t2.a = t1.a limit 1) as lat on true order by t1.a;",
    "[expression/noop_functions] SELECT SQL_CALC_FOUND_ROWS * FROM t1 LIMIT 1;",
    "[sessionctx/setvar] select /*+ set_var(tidb_paging_size_bytes=1048576) */ @@tidb_paging_size_bytes;",
    "[sessionctx/setvar] select @@tidb_paging_size_bytes;",
    "[sessionctx/setvar] set @@tidb_paging_size_bytes=default;",
    "[sessionctx/setvar] set @@tidb_paging_size_bytes=0;",
    "[sessionctx/setvar] set @@tidb_paging_size_bytes=4194304;",
    // Go master b7007a1a7ef re-recorded this plan (the inner side reads the
    // index alone after IsSingleScan's refresh); Rust matches master's
    // recording of the whole topic.
    "[planner/core/indexjoin] explain format='plan_tree' select /*+ inl_join(st_45) */ td89f296a.col_64 as r0 , substr( st_45.r0 , 2 ) as r1 , ord( st_45.r0 ) as r2 , mid( st_45.r1 , 0 , 6 ) as r3 from td89f296a inner join (select  tac9d3b07.col_61 as r0 , bit_and( tac9d3b07.col_61 ) as r1 from tac9d3b07  group by tac9d3b07.col_61,tac9d3b07.col_60) st_45 on td89f296a.col_64 = st_45.r0 order by r0,r1,r2,r3 ;",
    // Go master e510c50c933 re-recorded these: a scalar IN with no other
    // join key is a null-aware left outer semi hash join; Rust matches
    // master's recordings of these topics.
    "[explain_easy] explain format = 'plan_tree' select sum(t1.c1 in (select c1 from t2)) from t1;",
    "[explain_easy] explain format = 'plan_tree' select 1 in (select c2 from t2) from t1;",
    "[explain_easy] explain format = 'plan_tree' select sum(6 in (select c2 from t2)) from t1;",
    "[explain_easy_stats] explain format = 'plan_tree' select 1 in (select c2 from t2) from t1;",
    "[executor/merge_join] explain format = 'plan_tree' select /*+ TIDB_SMJ(t, s) */ a in (select a from s where s.b >= t.b) from t;",
    // Go master c4994b2578d re-recorded these: the extracted
    // information_schema name predicates stay as a Selection for a recheck
    // under the column's collation, so a differently cased name no longer
    // matches; Rust matches master's recordings of these topics.
    "[explain_easy] explain format = 'plan_tree' select * from information_schema.columns where table_name = 'T1';",
    "[explain_easy] explain format = 'plan_tree' select * from information_schema.columns where table_schema = 'TEST' and table_name = 'T1' and column_name = 'c1';",
    "[infoschema/infoschema] explain format='plan_tree' SELECT count(*) FROM information_schema.TABLES WHERE (TABLE_SCHEMA= 'mysql' or TABLE_SCHEMA = 'test') and (TABLE_NAME = 't1' or TABLE_NAME = 't2');",
    "[infoschema/infoschema] explain format='plan_tree' SELECT count(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA in ('mysql', 'test') and TABLE_NAME in ('t1', 't2');",
    "[infoschema/infoschema] explain format='brief' select engine, tidb_pk_type from information_schema.tables where (table_name ='t4' or table_name = 't5') and table_schema = 'infoschema__infoschema';",
    "[infoschema/infoschema] explain format='brief' select engine, tidb_pk_type from information_schema.tables where (table_name ='t4' or upper(table_name) = 'T5') and table_schema = 'infoschema__infoschema';",
    "[infoschema/infoschema] explain format='brief' select engine, tidb_pk_type from information_schema.tables where (table_name ='t4' or lower(table_name) = 't5') and  upper(table_schema) = 'INFOSCHEMA__INFOSCHEMA';",
    "[infoschema/infoschema] explain format='brief' select engine, tidb_pk_type from information_schema.tables where table_name ='t4' and upper(table_name) ='T4' and table_schema = 'infoschema__infoschema';",
    "[infoschema/infoschema] explain format='brief' select TABLE_NAME, PARTITION_NAME from information_schema.partitions where table_name like 'pt0' and table_schema = 'infoschema__infoschema';",
    "[infoschema/infoschema] explain format='brief' select TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME from information_schema.statistics where table_name like '%t2%' and table_schema = 'infoschema__infoschema_2';",
    "[infoschema/infoschema] select TABLE_SCHEMA, TABLE_NAME, INDEX_NAME from information_schema.tidb_index_usage where INDEX_NAME = 'IDX_3';",
    "[infoschema/infoschema] select sequence_schema, sequence_name from information_schema.sequences where sequence_schema = 'db1';",
    "[infoschema/infoschema] select sequence_schema, sequence_name from information_schema.sequences where sequence_schema = 'db1' and sequence_name = 's1';",
    // Go master 781f73cb132 re-recorded this estimate (5.00 -> 3.00): the
    // table row count reads the clustered primary key's statistics.
    "[planner/cardinality/selectivity] explain format = 'brief' select * from ct1 where pk>='1' and pk <='4';",
    // Go master 507265f23b re-recorded these: an ordered IndexMerge union
    // under LIMIT estimates its partial scans without the limit.
    "[globalindex/mem_index_merge] explain format='brief' select /*+ use_index_merge(tpk2, uidx_ac, idx_bc) */ * from tpk2 where a = 1 or b = 4 order by c limit 1;",
    "[globalindex/mem_index_merge] explain format='brief' select /*+ use_index_merge(tpk2, uidx_ac, idx_bc) */ * from tpk2 where a = 1 or b = 4 order by c desc limit 1;",
    "[globalindex/mem_index_merge_non_unique] explain format='brief' select /*+ use_index_merge(tpk2, idx_ac, idx_bc) */ * from tpk2 where a = 1 or b = 4 order by c limit 1;",
    "[globalindex/mem_index_merge_non_unique] explain format='brief' select /*+ use_index_merge(tpk2, idx_ac, idx_bc) */ * from tpk2 where a = 1 or b = 4 order by c desc limit 1;",
    "[executor/index_merge_reader] explain select /*+ USE_INDEX_MERGE(t, idx1, idx2) */ * from t where a = 1 or b = 1 order by c limit 2;",
    "[executor/index_merge_reader] explain select /*+ USE_INDEX_MERGE(t, idx1, idx2) */ * from t where a = 1 or b = 1 order by c desc limit 2;",
    "[planner/core/grouped_ranges_order_by] explain format = 'brief' select /*+ use_index_merge(t_im_in, idx_a_c, idx_b_c) */ id,a,b,c from t_im_in where a = 4 or b in (1, 3, 5) order by c limit 7;",
    "[planner/core/grouped_ranges_order_by] explain format = 'brief' select /*+ use_index_merge(t_im_table_path, primary, idx_b_c) */ a,b,c,d from t_im_table_path where a in (1, 4) or b in (1, 3, 5) order by c limit 7;",
];

/// Whether a divergence `headline` (`--- [topic] statement`) is the stale
/// recording `entry`.
fn stale_recording_matches(headline: &str, entry: &str) -> bool {
    if entry.starts_with('[') {
        headline.ends_with(entry)
    } else {
        headline.ends_with(&format!("] {entry}"))
    }
}

/// The gate: every enrolled topic replays to its end and matches TiDB's
/// recording, except [`STALE_RECORDINGS`], and no statement TiDB answered is
/// refused. Each topic runs in a child process of this test binary
/// ([`replay_topics`]), because each boots its own embedded store over
/// process-wide state; [`run_topics_in_parallel`] schedules them.
/// `INTEGRATION_TIMING=1` prints the slowest topics.
///
///     cargo test -p tidb-server --lib integration_corpus_matches_recordings \
///         -- --ignored --nocapture
#[test]
#[ignore = "several minutes; replays the whole integration corpus"]
fn integration_corpus_matches_recordings() {
    // `INTEGRATION_TOPICS=a,b` replays only those enrolled topics (the
    // gate's test-impact selection, rust/scripts/tia.py); the stale list's
    // own check needs every topic, so a subset leaves it to a full run.
    let only = std::env::var("INTEGRATION_TOPICS").ok();
    let topics: Vec<&str> = difftest_result_tests::enrolled_topics::TOPICS
        .iter()
        .copied()
        .filter(|topic| {
            only.as_deref()
                .is_none_or(|only| only.split(',').any(|name| name.trim() == *topic))
        })
        .collect();
    let subset = only.is_some();
    let topics = topics.as_slice();
    let executable = std::env::current_exe().expect("test binary");
    let started = std::time::Instant::now();
    let outputs = run_topics_in_parallel(topics, |_, topic| {
        let started = std::time::Instant::now();
        let output = std::process::Command::new(&executable)
            .args([
                "production_replay::replay_topics",
                "--ignored",
                "--nocapture",
                "--exact",
            ])
            .env("INTEGRATION_TOPIC", topic)
            // The diff itself, so a divergence the gate reports names what
            // differed, not only the statement.
            .env("INTEGRATION_SHOW_DIVERGENCES", "1")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .output()
            .expect("replay a topic");
        (output, started.elapsed())
    });
    if std::env::var_os("INTEGRATION_TIMING").is_some() {
        let mut by_topic: Vec<_> = topics
            .iter()
            .zip(&outputs)
            .map(|(topic, (_, elapsed))| (*elapsed, *topic))
            .collect();
        by_topic.sort_by(|left, right| right.cmp(left));
        eprintln!(
            "replay wall time {:.1?}, summed topic time {:.1?}\nslowest topics:",
            started.elapsed(),
            by_topic
                .iter()
                .map(|(elapsed, _)| *elapsed)
                .sum::<std::time::Duration>(),
        );
        for (elapsed, topic) in by_topic.iter().take(15) {
            eprintln!("  {elapsed:>9.2?} {topic}");
        }
    }

    let mut finished = BTreeMap::new();
    let mut divergences = Vec::new();
    let mut refused = Vec::new();
    let mut failures = Vec::new();
    let mut diffs = Vec::new();
    for (topic, (output, _)) in topics.iter().zip(outputs) {
        let text = String::from_utf8_lossy(&output.stderr);
        if text.contains("REPLAY-DIVERGENCE\t") {
            let body: Vec<&str> = text
                .lines()
                .filter(|line| !line.starts_with("REPLAY-") && !line.starts_with("UNALIGNED "))
                .collect();
            diffs.push((*topic, body.join("\n")));
        }
        if !output.status.success() {
            let tail: Vec<&str> = text.lines().rev().take(5).collect();
            failures.push(format!("{topic} exited {}: {tail:?}", output.status));
        }
        for line in text.lines() {
            let fields: Vec<&str> = line.split('\t').collect();
            match fields.as_slice() {
                ["REPLAY-TOPIC", topic, ..] => {
                    finished.insert((*topic).to_owned(), ());
                }
                ["REPLAY-DIVERGENCE", _, headline] => divergences.push((*headline).to_owned()),
                ["REPLAY-OUT-OF-DOMAIN", topic, sql, error] => {
                    // A statement Go master now refuses where the recording
                    // has the old answer is a stale recording, as a
                    // divergence would be.
                    let headline = format!("--- [{topic}] {}", sql.trim_matches('"'));
                    if STALE_RECORDINGS
                        .iter()
                        .any(|entry| stale_recording_matches(&headline, entry))
                    {
                        divergences.push(headline);
                    } else {
                        refused.push(format!("[{topic}] {sql}\n    {error}"));
                    }
                }
                _ if line.starts_with("UNALIGNED ") => failures.push(line.to_owned()),
                // A stored table the session could not build: Go has no such
                // state, and the topic's later statements would fail on it.
                _ if line.contains("\"event\":\"table_skipped\"") => {
                    failures.push(format!("{topic}: {line}"));
                }
                _ => {}
            }
        }
    }
    let missing: Vec<&str> = topics
        .iter()
        .copied()
        .filter(|topic| !finished.contains_key(*topic))
        .collect();
    assert!(
        failures.is_empty() && missing.is_empty(),
        "the replay did not finish every topic: {failures:#?}\nmissing: {missing:?}"
    );
    let is_stale = |headline: &String| {
        STALE_RECORDINGS
            .iter()
            .any(|entry| stale_recording_matches(headline, entry))
    };
    let is_timing_dependent = |headline: &String| {
        TIMING_DEPENDENT_RECORDINGS
            .iter()
            .any(|line| headline.ends_with(line))
    };
    let real: Vec<&String> = divergences
        .iter()
        .filter(|headline| !is_stale(headline) && !is_timing_dependent(headline))
        .collect();
    let still_stale = STALE_RECORDINGS
        .iter()
        .filter(|entry| {
            divergences
                .iter()
                .any(|headline| stale_recording_matches(headline, entry))
        })
        .count();
    eprintln!(
        "integration corpus: {} topics, {} divergences ({} stale recordings), {} refused",
        finished.len(),
        divergences.len(),
        still_stale,
        refused.len(),
    );
    // One verdict line a reader can grep for, whatever else the run printed.
    eprintln!(
        "REPLAY-VERDICT {} real_divergences={} stale_no_longer_diverging={} refused={}",
        if real.is_empty()
            && (subset || still_stale == STALE_RECORDINGS.len())
            && refused.is_empty()
        {
            "PASS"
        } else {
            "FAIL"
        },
        real.len(),
        STALE_RECORDINGS.len() - still_stale,
        refused.len(),
    );
    // The refusals print before the divergence assertion fires, so one run
    // reports both lists.
    if !refused.is_empty() && !real.is_empty() {
        eprintln!(
            "{} statements TiDB answered were refused:\n  {}",
            refused.len(),
            refused.join("\n  ")
        );
    }
    if !real.is_empty() {
        for (topic, body) in &diffs {
            if real
                .iter()
                .any(|headline| headline.starts_with(&format!("--- [{topic}]")))
            {
                eprintln!("divergences of {topic}:\n{body}");
            }
        }
    }
    assert!(
        real.is_empty(),
        "{} statements diverge from TiDB's recording:\n  {}",
        real.len(),
        real.iter()
            .map(|headline| headline.as_str())
            .collect::<Vec<_>>()
            .join("\n  ")
    );
    if !subset {
        assert_eq!(
            still_stale,
            STALE_RECORDINGS.len(),
            "a statement on STALE_RECORDINGS no longer diverges: remove it from the list"
        );
    }
    assert!(
        refused.is_empty(),
        "{} statements TiDB answered were refused:\n  {}",
        refused.len(),
        refused.join("\n  ")
    );
}
