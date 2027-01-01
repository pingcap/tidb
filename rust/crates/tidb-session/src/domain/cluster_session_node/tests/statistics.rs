//! Statistics on this node: usage collection, `ANALYZE TABLE` and `LOAD STATS`.

use super::super::*;
use super::node_fixture::*;
use tidb_goruntime::sync::Condvar;
use tidb_datatype::Datum;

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
                tidb_infoschema::err_table_not_exists("app", "missing"),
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

#[test]
fn analyze_commit_keeps_a_backoff_driver_error_coded_on_the_wire() {
    // client-go's `BoStaleCmd` sentinel once its budget runs out.
    let lock_error = commit_error_of(tikv_client::Error::Static(
        tikv_client::error::StaticError::TiKvStaleCommand,
    ));
    let query_error = tidb_executor::real_tikv_analyze::cluster_analyze_error(
        tidb_executor::real_tikv_analyze::ClusterAnalyzeError::Sql(lock_error),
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

/// Go `requireInsertAndSelectPriv`: a TopN entry of `mysql.stats_top_n` is a
/// value of the column, so ANALYZE needs INSERT and SELECT on the table, and
/// asks for INSERT first. The grant need not be global.
#[test]
fn analyze_needs_insert_and_select_on_the_table() {
    let node = MockNode::start();
    node.root("CREATE USER low, ro, rw");
    // `USE app` needs some privilege on the schema.
    node.root("GRANT CREATE TEMPORARY TABLES ON app.* TO low");
    node.root("GRANT SELECT ON app.t TO ro");
    node.root("GRANT SELECT, INSERT ON app.t TO rw");
    for (connection_id, user) in [(2, "low"), (3, "ro"), (4, "rw")] {
        let mut session = node.open_as(connection_id, user);
        session.node_conn().execute_write("USE app").expect("USE app");
        let analyzed = session.node_conn().execute_write("ANALYZE TABLE t");
        if user == "rw" {
            analyzed.expect("both privileges carry it");
            continue;
        }
        let refusal = analyzed.expect_err("a privilege is missing");
        assert_eq!((refusal.code, refusal.state), (1142, *b"42000"));
        assert_eq!(refusal.message, format!("INSERT command denied to user '{user}'@'%' for table 't'"));
    }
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
