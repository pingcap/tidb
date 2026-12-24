//! `ANALYZE TABLE` on this node: that it reaches the statistics seam at all,
//! that Go's INSERT-and-SELECT privilege gate is applied before the seam is
//! reached, and that the clauses this node does not run are refused by name.
//!
//! The mock analyzer refuses every table, which is what makes "reached the
//! seam" and "refused before the seam" two different sentences a test can
//! tell apart.

use super::super::*;
use super::mock_cluster::*;
use super::mock_seams::*;
use super::node_fixture::*;
use crate::domain::configured_user_store::ConfiguredUserStore;
use crate::domain::session_api::{ConnectionCancellation, ConnectionClose};
use std::net::SocketAddr;
use tidb_goruntime::sync::Condvar;
use tidb_datatype::Datum;

struct UndeterminedAnalyze;

impl ClusterAnalyze for UndeterminedAnalyze {
    fn execute(
        &self,
        _: &tidb_planner::plan_builder::analyze::Analyze,
        _: &tidb_executor::cluster_analyze::AnalyzeStatement,
        _: &str,
        _: &dyn tidb_pdhelper::ApproximateTableCountProvider,
        _: &tidb_sqlkiller::SqlKiller,
        _: &dyn tidb_executor::real_tikv_analyze::AnalyzeJobLifecycle,
        _: &dyn tidb_stats_handle_storage::stats_read_writer::StatsSessionPool,
    ) -> Result<tidb_executor::real_tikv_analyze::AnalyzeExecReport, tidb_store_driver_error::sql_query_error::SqlQueryError>
    {
        Err(tidb_executor::real_tikv_analyze::cluster_analyze_error(
            tidb_executor::real_tikv_analyze::ClusterAnalyzeError::Undetermined(
                "commit response lost".to_owned(),
            ),
        ))
    }
}

struct PanickingAnalyze(&'static str);

impl ClusterAnalyze for PanickingAnalyze {
    fn execute(
        &self,
        _: &tidb_planner::plan_builder::analyze::Analyze,
        _: &tidb_executor::cluster_analyze::AnalyzeStatement,
        _: &str,
        _: &dyn tidb_pdhelper::ApproximateTableCountProvider,
        _: &tidb_sqlkiller::SqlKiller,
        _: &dyn tidb_executor::real_tikv_analyze::AnalyzeJobLifecycle,
        _: &dyn tidb_stats_handle_storage::stats_read_writer::StatsSessionPool,
    ) -> Result<tidb_executor::real_tikv_analyze::AnalyzeExecReport, tidb_store_driver_error::sql_query_error::SqlQueryError>
    {
        panic!("{}", self.0)
    }
}

#[test]
fn failed_later_column_usage_batch_requeues_every_entry() {
    let sessions = tidb_stats_handle_usage::SessionStatsList::new();
    let session = sessions.new_session_stats_item();
    let used_at = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(10);
    session.update_col_stats_usage(
        (1..=tidb_stats_handle_usage::BATCH_INSERT_SIZE + 1).map(|column_id| {
            tidb_model::TableItemID {
                table_id: 1,
                id: i64::try_from(column_id).expect("column ID fits in i64"),
                is_index: false,
                is_sync_load_failed: false,
            }
        }),
        used_at,
    );

    {
        let mut pending = sessions.begin_column_stats_usage_dump();
        let entries = pending.entries();
        let mut batches = 0;
        let error = persist_column_stats_usage_batches(&mut pending, &entries, |_| {
            batches += 1;
            (batches == 1)
                .then_some(())
                .ok_or_else(|| "second batch failed".to_owned())
        })
        .expect_err("the second batch fails");
        assert_eq!(error, "second batch failed");
    }

    let mut retry = sessions.begin_column_stats_usage_dump();
    let entries = retry.entries();
    assert_eq!(
        entries.len(),
        tidb_stats_handle_usage::BATCH_INSERT_SIZE + 1
    );
    persist_column_stats_usage_batches(&mut retry, &entries, |_| Ok(()))
        .expect("the complete retry succeeds");
    drop(retry);
    assert!(sessions
        .begin_column_stats_usage_dump()
        .entries()
        .is_empty());
}

#[test]
fn column_usage_timestamp_matches_go_time_format_precision() {
    let stored = system_time_timestamp(
        std::time::SystemTime::UNIX_EPOCH
            + std::time::Duration::from_secs(1_000_000)
            + std::time::Duration::from_micros(654_321),
    )
    .expect("timestamp is representable");
    assert_eq!(stored.core_time().microsecond(), 0);
    assert_eq!(stored.fsp(), 6);
}

#[test]
fn usage_workers_stop_before_the_shutdown_delta_flush() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(UsageWorkerStop {
        stopped: Mutex::new(false),
        wake: Condvar::new(),
    });
    let worker_stop = Arc::clone(&stop);
    let worker_events = Arc::clone(&events);
    let thread = tidb_goruntime::go::spawn(move || {
        worker_stop.wait(std::time::Duration::from_secs(60));
        worker_events.lock().unwrap().push("stopped");
    });
    let workers = StatsUsageWorkers {
        stop,
        threads: Mutex::new(vec![thread]),
        flush_on_exit: true,
    };

    if workers.stop() {
        events.lock().unwrap().push("flush");
    }
    assert!(!workers.stop(), "a second stop has nothing to flush");
    assert_eq!(*events.lock().unwrap(), ["stopped", "flush"]);
}

#[test]
fn stats_lock_planning_keeps_go_error_identities() {
    use tidb_stats_handle_lockstats::cluster_stats_lock::ClusterStatsLockError;

    let cases = [
        (
            ClusterStatsLockError::from(
                tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]),
            ),
            1046,
            *b"3D000",
            "No database selected",
        ),
        (
            ClusterStatsLockError::from(
                tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                    .gen_with_stack_by_args(&["app".into(), "missing".into()]),
            ),
            1146,
            *b"42S02",
            "Table 'app.missing' doesn't exist",
        ),
        (
            ClusterStatsLockError::from(
                tidb_table::table_errors::ERR_UNKNOWN_PARTITION
                    .gen_with_stack_by_args(&["p9".into(), "t".into()]),
            ),
            1735,
            *b"HY000",
            "Unknown partition 'p9' in table 't'",
        ),
    ];
    for (error, code, state, message) in cases {
        let error =
            tidb_stats_handle_lockstats::cluster_stats_lock::cluster_stats_lock_error(error);
        assert_eq!((error.code, error.state), (code, state));
        assert_eq!(error.message, message);
    }
}

/// Go runs ANALYZE work and result handling in separate goroutines, so
/// `pkg/executor/test/analyzetest/panictest` has one failpoint test for each
/// recovery site. This node runs both phases synchronously behind the single
/// `ClusterAnalyze::execute` production seam; both source panics therefore
/// collapse to one recovery boundary, but remain separate cases here so the
/// integration decision cannot silently drop either source test.
#[test]
fn analyze_internal_panics_become_query_errors_and_leave_the_session_usable() {
    for source_test in [
        "TestPanicInHandleResultErrorWithSingleGoroutine",
        "TestPanicInHandleAnalyzeWorkerPanic",
    ] {
        let node = MockNode::start();
        let mut session =
            open_session_on_with_analyze(&node, Arc::new(PanickingAnalyze(source_test)));

        without_saved_analyze_options(&node);

        let query_error = session
            .node_conn()
            .execute_write("ANALYZE TABLE t")
            .expect_err("an internal ANALYZE panic must become a statement error");
        assert_eq!(query_error.code, 1105, "source test: {source_test}");
        assert_eq!(query_error.state, *b"HY000", "source test: {source_test}");
        assert_eq!(
            query_error.message, "analyze worker panic",
            "source test: {source_test}"
        );
        assert_query_error_packet(&query_error, 1105, "analyze worker panic");

        assert!(
            rows(&mut session, "SELECT * FROM t").is_empty(),
            "recovering the statement must keep the session catalog usable: {source_test}"
        );
    }
}

#[test]
fn analyze_commit_keeps_an_undetermined_verdict_connection_fatal() {
    let node = MockNode::start();
    let mut session = open_session_on_with_analyze(&node, Arc::new(UndeterminedAnalyze));
    without_saved_analyze_options(&node);
    let query_error = session
        .node_conn()
        .execute_write("ANALYZE TABLE t")
        .expect_err("ANALYZE cannot answer success after losing its commit response");
    assert_undetermined_closes_without_packet(&query_error);
}

#[test]
fn analyze_commit_keeps_a_backoff_driver_error_coded_on_the_wire() {
    // client-go's `BoStaleCmd` sentinel once its budget runs out.
    let lock_error = commit_lock_error_of(tikv_client::Error::Static(
        tikv_client::error::StaticError::TiKvStaleCommand,
    ));
    let query_error = tidb_executor::real_tikv_analyze::cluster_analyze_error(
        tidb_executor::real_tikv_analyze::ClusterAnalyzeError::Commit(lock_error),
    );
    assert_eq!(
        query_error.code,
        tidb_errno::errcode::ErrTiKVStaleCommand
    );
    assert_query_error_packet(
        &query_error,
        tidb_errno::errcode::ErrTiKVStaleCommand,
        "TiKV server reports stale command",
    );
}

#[test]
fn analyze_merge_keeps_the_statement_kill_error_coded_on_the_wire() {
    let killer = tidb_sqlkiller::SqlKiller::default();
    killer.send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
    let error = killer
        .handle_signal()
        .expect("the query-interrupted signal has an error")
        .to_sql_error();
    let query_error = tidb_executor::real_tikv_analyze::cluster_analyze_error(
        tidb_executor::real_tikv_analyze::ClusterAnalyzeError::Killed(error),
    );
    assert_eq!((query_error.code, query_error.state), (1317, *b"70100"));
}

/// `ANALYZE TABLE` reaches the statistics seam rather than the ordinary
/// statement path.
///
/// The mock analyzer refuses by naming the table, so the assertion is
/// that ITS refusal is what the client is told: had the statement stayed
/// on the ordinary path it would have come back as an unsupported
/// administrative statement instead, which is a different sentence and
/// would have left the cluster's statistics silently untouched.
#[test]
fn analyze_table_routes_to_the_statistics_seam() {
    let (mut session, node) = open_session();
    without_saved_analyze_options(&node);
    let refusal = session
        .node_conn()
        .execute_write("ANALYZE TABLE t")
        .expect_err("the mock node has no statistics to store")
        .message;
    assert!(
        refusal.contains("the mock node stores no statistics for"),
        "the statistics seam's own refusal must reach the client: {refusal}"
    );
    assert!(
        refusal.contains("`t`"),
        "the refusal must name the table: {refusal}"
    );
}

/// The mock node holds no `mysql.analyze_options`, which Go's planner reads
/// (`getSavedAnalyzeOpts`) only while `tidb_persist_analyze_options` is on.
fn without_saved_analyze_options(_node: &MockNode) {
    // Go `vardef.PersistAnalyzeOptions`, which `SET GLOBAL` sets.
    tidb_vardef::PERSIST_ANALYZE_OPTIONS.store(false, std::sync::atomic::Ordering::SeqCst);
}

/// Opens a connection authenticated as `user`, which is how a test says
/// "somebody other than root".
fn open_session_as(node: &MockNode, user: &str) -> Session {
    let cluster = Arc::clone(&node.cluster);
    let factory = Domain::new(
        Arc::new(MockTransactions(cluster)),
        Arc::clone(&node.ddl) as Arc<dyn ClusterDdl>,
        Arc::clone(&node.accounts) as Arc<dyn ClusterAccountWriter>,
        Arc::clone(&node.sysvars) as Arc<dyn tidb_domain_core::cluster_sysvar_seam::ClusterSysvarWriter>,
        Arc::clone(&node.catalog),
        node.accounts.live.clone(),
        node.sysvars.live.clone(),
        Arc::new(
            SharedStats::new(tidb_stats_handle_syncload::stats_watch::StatsSnapshot::new())
                .expect("statistics cache"),
        ),
        Arc::new(tidb_table::table_from_meta::LocalTableAutoIds::default()),
        crate::domain::cluster_session_node::open_pool_session,
    )
    .shared();
    crate::domain::cluster_session_node::NodeServices::new(Arc::new(MockAnalyze)).bind(&factory);
    node.keep(&factory);
    let users =
        ConfiguredUserStore::parse(&format!("{user}\t%\tmysql_native_password\t{ABC_HASH}\n"))
            .expect("configured user store");
    let identity = users
        .authenticate_native(user, "127.0.0.1", &SALT, &scramble(b"abc", &SALT))
        .expect("authenticated identity");
    let peer_addr: SocketAddr = "127.0.0.1:4001".parse().expect("peer address");
    let mut session = factory
        .open_session(SessionContext {
            connection_id: 2,
            peer_addr: peer_addr.into(),
            identity,
            client_capability: 0,
            tls_state: None,
            compression_algorithm: tidb_mysql::consts::CompressionNone,
            compression_level: 0,
            cancellation: ConnectionCancellation::default(),
            close: ConnectionClose::default(),
        })
        .expect("the cluster session opens");
    session
        .node_conn()
        .execute_write("USE app")
        .expect("USE app");
    session
}

/// An account with no privilege on the table cannot `ANALYZE` it.
///
/// The statistics an `ANALYZE` writes are not metadata: a TopN entry in
/// `mysql.stats_top_n` is an ACTUAL COLUMN VALUE. Letting any
/// authenticated connection analyze any table therefore hands out the
/// table's contents, which is why Go requires INSERT and SELECT on it
/// (`planbuilder.go:3205` `requireInsertAndSelectPriv`).
///
/// The assertion is on the seam as much as on the error: the mock
/// analyzer refuses every table by name, so reaching it at all would show
/// up here as ITS message rather than the access-denied one.
#[test]
fn analyze_without_privileges_on_the_table_is_refused_before_the_seam() {
    let node = MockNode::start();
    node.accounts.create_user("low");
    // `USE app` is `ErrDBaccessDenied` (1044) for an account with no
    // evidence at all on the schema, measured in Go, so an account that
    // cannot see `app` could never reach the 1142 this test is about.
    // `CREATE TEMPORARY TABLES` is the one privilege that makes a schema
    // visible without carrying either privilege `ANALYZE` demands.
    node.accounts.grant_db("low", "app", &["CREATE TEMPORARY TABLES"]);
    let mut session = open_session_as(&node, "low");
    without_saved_analyze_options(&node);
    let refusal = session
        .node_conn()
        .execute_write("ANALYZE TABLE t")
        .expect_err("an account with no privilege on `t` may not analyze it");
    // Captured from a real TiDB, for a user with no privileges at all and
    // for a SELECT-only user alike -- INSERT is the visitInfo Go appends
    // first.
    assert_eq!(refusal.code, 1142);
    assert_eq!(refusal.state, *b"42000");
    assert_eq!(
        refusal.message,
        "INSERT command denied to user 'low'@'%' for table 't'"
    );
}

/// SELECT alone is not enough, which is Go's answer too: the INSERT the
/// statement needs is the one that writes `mysql.stats_*`.
#[test]
fn analyze_with_only_select_on_the_table_is_still_refused() {
    let node = MockNode::start();
    node.accounts.create_user("ro");
    node.accounts.grant_table("ro", "app", "t", &["Select"]);
    let mut session = open_session_as(&node, "ro");
    without_saved_analyze_options(&node);
    let refusal = session
        .node_conn()
        .execute_write("ANALYZE TABLE t")
        .expect_err("SELECT alone does not carry an ANALYZE");
    assert_eq!(refusal.code, 1142);
    assert_eq!(
        refusal.message,
        "INSERT command denied to user 'ro'@'%' for table 't'"
    );
}

/// INSERT and SELECT on the table carry it, and the statement then
/// reaches the statistics seam -- the grant does not have to be global.
#[test]
fn analyze_with_insert_and_select_on_the_table_reaches_the_seam() {
    let node = MockNode::start();
    node.accounts.create_user("rw");
    node.accounts.grant_table("rw", "app", "t", &["Select", "Insert"]);
    let mut session = open_session_as(&node, "rw");
    without_saved_analyze_options(&node);
    let refusal = session
        .node_conn()
        .execute_write("ANALYZE TABLE t")
        .expect_err("the mock node has no statistics to store")
        .message;
    assert!(
        refusal.contains("the mock node stores no statistics for"),
        "a privileged account must reach the statistics seam: {refusal}"
    );
}

/// Go `ExecStmt.Exec`: `tidb_sysproc_scan_concurrency` is for background
/// ANALYZE only; the one a DDL waits for scans as the DDL set its session.
#[test]
fn analyze_scan_concurrency_uses_system_setting_only_for_auto_analyze() {
    let mut vars = tidb_variable::SessionVars::default();
    vars.set_global_vars_accessor(Arc::new(tidb_variable::MockGlobalAccessor::new()));
    vars.set_system(tidb_vardef::tidb_vars::TIDB_ANALYZE_DIST_SQL_SCAN_CONCURRENCY, "23".to_owned()).unwrap();
    let scan = |restricted, ddl| tidb_executor::analyze::exec::analyze_scan_concurrency(&vars, restricted, ddl);
    assert_eq!(scan(false, false), 23);
    assert_eq!(scan(true, false), tidb_vardef::defaults::DEF_ANALYZE_DIST_SQL_SCAN_CONCURRENCY);
    assert_eq!(scan(true, true), 23);
}

/// Go `ExecStmt.Exec`: a background ANALYZE builds with
/// `tidb_auto_build_stats_concurrency`.
#[test]
fn a_background_analyze_builds_with_the_auto_concurrency() {
    let mut vars = tidb_variable::SessionVars::default();
    vars.set_global_vars_accessor(Arc::new(tidb_variable::MockGlobalAccessor::new()));
    vars.set_system(tidb_vardef::tidb_vars::TIDB_BUILD_STATS_CONCURRENCY, "5".to_owned()).unwrap();
    vars.set_global(tidb_vardef::tidb_vars::TIDB_AUTO_BUILD_STATS_CONCURRENCY, "7".to_owned()).unwrap();
    let build = |restricted| tidb_executor::analyze::exec::build_stats_concurrency(&vars, restricted);
    assert_eq!((build(false), build(true)), (5, 7));
}

/// Go `LoadStatsExec` only parks the file request; the connection serves it
/// (`clientConn.handleLoadStats`) and `LoadStatsInfo.Update` loads the dump.
/// A session run through its node plays that connection, so its LOAD STATS
/// must load the dump rather than answer OK with nothing loaded.
#[test]
fn load_stats_through_the_node_loads_the_client_file() {
    let fixture = crate::testkit::integrationtest_stats_fixture("explain_complex_stats_rr.json");
    let mut session = crate::Session::new_on_mock_store();
    session.set_client_local_file_reader(Arc::new(move |_path: &str| std::fs::read(&fixture)));
    for sql in [
        "create database explain_complex_stats",
        "use explain_complex_stats",
        "create table rr (aid varchar(35) not null, pt varchar(10) not null, \
         dic varchar(64) not null, gid varchar(42) not null, acd varchar(32) not null, \
         t int(13) default null, bm tinyint(1) default '0', primary key (aid, dic))",
        "load stats 'rr.json'",
    ] {
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    let crate::StmtResult::Rows(rows) = session
        .run("select `count` from mysql.stats_meta where table_id = (select tidb_table_id from information_schema.tables where table_schema = 'explain_complex_stats' and table_name = 'rr')")
        .expect("read stats_meta")
    else {
        panic!("stats_meta answers rows");
    };
    assert_eq!(rows, vec![vec![Datum::UInt(2000)]]);
}

/// Go master 5b7e1eb8f5f: `loadStatsFromJSON` saves each histogram's FM
/// sketch with it (`SaveColOrIdxStatsToStorage`'s `fms`), so a later global
/// merge has it; a dump without sketches leaves none behind.
#[test]
fn load_stats_stores_the_dumped_fm_sketches_as_go() {
    let fixture = crate::testkit::integrationtest_stats_fixture("explain_complex_stats_rr.json");
    let mut json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&fixture).expect("the fixture reads"))
            .expect("the fixture is JSON");
    for column in json["columns"]
        .as_object_mut()
        .expect("the dump has columns")
        .values_mut()
    {
        column["fm_sketch"] = serde_json::json!({"mask": 0, "hashset": [1, 2, 3]});
    }
    json["predicate_columns"] = serde_json::json!([
        {"id": 1, "last_used_at": "2026-08-29 01:02:03", "last_analyzed_at": null}
    ]);
    json["database_name"] = serde_json::json!("load_stats_fm");
    let sketched_columns = json["columns"].as_object().expect("the dump has columns").len();
    let dump = Arc::new(tidb_goruntime::sync::Mutex::new(serde_json::to_vec(&json).expect("the dump serializes")));
    let mut session = crate::Session::new_on_mock_store();
    session.set_client_local_file_reader(Arc::new({
        let dump = Arc::clone(&dump);
        move |_path: &str| Ok::<_, std::io::Error>(dump.lock().unwrap().clone())
    }));
    for sql in [
        "create database load_stats_fm",
        "use load_stats_fm",
        "create table rr (aid varchar(35) not null, pt varchar(10) not null, \
         dic varchar(64) not null, gid varchar(42) not null, acd varchar(32) not null, \
         t int(13) default null, bm tinyint(1) default '0', primary key (aid, dic))",
        "load stats 'rr.json'",
    ] {
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    let count = |session: &mut crate::Session, table: &str| {
        let crate::StmtResult::Rows(rows) = session
            .run(&format!("select count(*) from mysql.{table} where table_id = (select tidb_table_id from information_schema.tables where table_schema = 'load_stats_fm' and table_name = 'rr')"))
            .expect("the count reads")
        else {
            panic!("count(*) answers rows");
        };
        rows
    };
    assert_ne!(count(&mut session, "stats_histograms"), vec![vec![Datum::Int(0)]]);
    assert_eq!(
        count(&mut session, "stats_fm_sketch"),
        vec![vec![Datum::Int(i64::try_from(sketched_columns).unwrap())]]
    );
    // Dumps without sketches must not retain sketches from different statistics.
    for column in json["columns"].as_object_mut().unwrap().values_mut() {
        column.as_object_mut().unwrap().remove("fm_sketch");
    }
    *dump.lock().unwrap() = serde_json::to_vec(&json).unwrap();
    session.run("load stats 'rr.json'").expect("the second load runs");
    assert_eq!(count(&mut session, "stats_fm_sketch"), vec![vec![Datum::Int(0)]]);
    // Go `SaveColumnStatsUsageToStorage`: the dump's UTC instants.
    session.run("set time_zone = '+00:00'").expect("the time zone sets");
    let crate::StmtResult::Rows(usage) = session
        .run("select column_id, last_used_at = '2026-08-29 01:02:03', last_analyzed_at is null from mysql.column_stats_usage where table_id = (select tidb_table_id from information_schema.tables where table_schema = 'load_stats_fm' and table_name = 'rr')")
        .expect("the usage reads")
    else {
        panic!("the usage answers rows");
    };
    assert_eq!(
        usage,
        vec![vec![
            Datum::Int(1),
            Datum::Int(1),
            Datum::Int(1),
        ]]
    );
}
