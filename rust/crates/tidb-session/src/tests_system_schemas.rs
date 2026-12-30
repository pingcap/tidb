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

//! The `mysql` schema as an OBJECT: what selecting it does, and what naming
//! its tables does.
//!
//! Mirrors the schemas Go's `pkg/session/bootstrap.go` creates, as seen
//! through `tidb_executor::SessionExtendedInfoSchema::default`. Every assertion below was
//! CAPTURED from a real TiDB over `rust/difftests/gorun` before it was
//! written -- the case-preserving `DATABASE()`, the failed `USE` leaving the
//! session where it was, and the 61-table `SHOW TABLES` -- because two of
//! them are the opposite of what the obvious guess would be.

use crate::tests_support::*;
use tidb_proto::deadlock::WaitForEntry;
use crate::*;

/// The gap this module exists for: `USE mysql` must SUCCEED.
///
/// Captured from Go:
///
/// ```text
/// select database();  -> test
/// use mysql;          -> OK
/// select database();  -> mysql
/// ```
///
/// It is one statement, but a `USE` that fails is not one wrong answer. The
/// session stays on the previous schema, so every later unqualified name
/// resolves there -- the statement is accepted-then-discarded and the
/// statements behind it silently answer against the wrong database. The
/// classified `executor/admin` divergence was exactly that: `admin check
/// table t` after a refused `use mysql` checked the `t` of the PREVIOUS
/// schema and reported success where TiDB reports 1146.
#[test]
fn use_mysql_selects_the_system_schema() {
    let mut session = Session::new();
    assert_eq!(
        scalar_text(&mut session, "SELECT DATABASE()").unwrap(),
        "test"
    );

    session.run("USE mysql").unwrap();
    assert_eq!(session.current_database(), "mysql");
    assert_eq!(
        scalar_text(&mut session, "SELECT DATABASE()").unwrap(),
        "mysql"
    );
}

/// Schema names match case-insensitively, and `DATABASE()` reports the name
/// AS WRITTEN, not the catalog's stored spelling.
///
/// Captured from Go:
///
/// ```text
/// use MySQL;          -> OK
/// select database();  -> MySQL
/// ```
///
/// The written case is the surprising half. Go's `USE` resolves against the
/// lower form and then stores what the user typed in `SessionVars.CurrentDB`,
/// so `DATABASE()` echoes `MySQL` rather than normalising to `mysql`.
#[test]
fn use_matches_the_schema_name_case_insensitively_and_keeps_what_was_written() {
    let mut session = Session::new();
    session.run("USE MySQL").unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT DATABASE()").unwrap(),
        "MySQL"
    );

    session.run("USE MYSQL").unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT DATABASE()").unwrap(),
        "MYSQL"
    );
}

/// A `USE` of a name that really does not exist fails AND leaves the session
/// on the schema it was already using.
///
/// Captured from Go:
///
/// ```text
/// use MySQL;          -> OK
/// select database();  -> MySQL
/// use nosuchdb;       -> ERR   (1049 Unknown database 'nosuchdb')
/// select database();  -> MySQL
/// ```
///
/// This pins the half of the `USE` contract that is NOT a bug. It is tempting
/// to read "a failed `USE` leaves the session pointed at the old schema" as
/// the defect, but Go does exactly that; the defect was only ever that
/// `mysql` was not a name that existed. Anything that "fixed" the retention
/// would diverge from TiDB.
#[test]
fn a_failed_use_leaves_the_session_on_its_previous_schema() {
    let mut session = Session::new();
    session.run("USE MySQL").unwrap();

    let error = session.run("USE nosuchdb").unwrap_err().to_mysql_error();
    assert_eq!(error.code, 1049);
    assert_eq!(error.message, "Unknown database 'nosuchdb'");

    assert_eq!(
        scalar_text(&mut session, "SELECT DATABASE()").unwrap(),
        "MySQL"
    );
}

/// The bootstrap tables answer by name, as Go's do on a fresh cluster
/// (captured: `select count(*) from mysql.user` answers 1, the bootstrap root
/// row, and `mysql.db`, `mysql.tables_priv`, `mysql.global_priv` answer 0).
#[test]
fn the_bootstrap_tables_answer_by_name() {
    let mut session = Session::new();
    session.run("USE mysql").unwrap();
    assert_eq!(
        row_text(session.run("SELECT count(*) FROM mysql.user")),
        [["1"]]
    );
    assert_eq!(
        row_text(session.run("SELECT Host, User, plugin FROM user")),
        [["%", "root", "mysql_native_password"]]
    );
    for table in ["db", "tables_priv", "global_priv"] {
        session.run(&format!("ADMIN CHECK TABLE {table}")).unwrap();
        for sql in [
            format!("SELECT count(*) FROM {table}"),
            format!("SELECT count(*) FROM mysql.{table}"),
        ] {
            assert_eq!(row_text(session.run(&sql)), [["0"]], "{sql}");
        }
    }
}

/// `mysql` is listed among the schemas, since it now is one.
///
/// Captured from Go, `select schema_name from information_schema.schemata`:
/// `INFORMATION_SCHEMA;METRICS_SCHEMA;PERFORMANCE_SCHEMA;mysql;sys;test`.
/// All six schema owners are now installed by `SessionExtendedInfoSchema::default`, with
/// `INFORMATION_SCHEMA` first as Go's `fetchShowDatabases` requires.
#[test]
fn the_system_schema_is_listed_among_the_databases() {
    let mut session = Session::new();
    let names: Vec<String> = row_text(session.run("SHOW DATABASES"))
        .into_iter()
        .map(|row| row[0].clone())
        .collect();
    assert_eq!(
        names,
        vec![
            "INFORMATION_SCHEMA",
            "METRICS_SCHEMA",
            "PERFORMANCE_SCHEMA",
            "mysql",
            "sys",
            "test"
        ]
    );

    let names: Vec<String> = row_text(
        session.run("SELECT SCHEMA_NAME FROM information_schema.schemata ORDER BY SCHEMA_NAME"),
    )
    .into_iter()
    .map(|row| row[0].clone())
    .collect();
    assert_eq!(
        names,
        vec![
            "INFORMATION_SCHEMA",
            "METRICS_SCHEMA",
            "PERFORMANCE_SCHEMA",
            "mysql",
            "sys",
            "test"
        ]
    );
}

/// Enumerating `mysql` lists the objects Go's bootstrap creates. Captured
/// from Go, `show tables in mysql` returns 61 names: 60 tables and the
/// `tidb_mdl_view` view (`metadef.CreateTiDBMDLView`).
#[test]
fn enumerating_the_system_schema_lists_the_bootstrap_tables() {
    let mut session = Session::new();
    session.run("USE mysql").unwrap();
    let stored: Vec<Vec<String>> = [
        "advisory_locks",
        "analyze_jobs",
        "analyze_options",
        "bind_info",
        "capture_plan_baselines_blacklist",
        "column_stats_usage",
        "columns_priv",
        "db",
        "default_roles",
        "dist_framework_meta",
        "expr_pushdown_blacklist",
        "gc_delete_range",
        "gc_delete_range_done",
        "global_grants",
        "global_priv",
        "global_variables",
        "help_topic",
        "index_advisor_results",
        "opt_rule_blacklist",
        "password_history",
        "plan_replayer_status",
        "plan_replayer_task",
        "request_unit_by_group",
        "role_edges",
        "stats_buckets",
        "stats_extended",
        "stats_feedback",
        "stats_fm_sketch",
        "stats_histograms",
        "stats_history",
        "stats_meta",
        "stats_meta_history",
        "stats_table_locked",
        "stats_top_n",
        "table_cache_meta",
        "tables_priv",
        "tidb",
        "tidb_background_subtask",
        "tidb_background_subtask_history",
        "tidb_ddl_history",
        "tidb_ddl_job",
        "tidb_ddl_notifier",
        "tidb_ddl_reorg",
        "tidb_global_task",
        "tidb_global_task_history",
        "tidb_import_jobs",
        "tidb_kernel_options",
        "tidb_masking_policy",
        "tidb_mdl_info",
        "tidb_mdl_view",
        "tidb_mlog_purge_hist",
        "tidb_mlog_purge_info",
        "tidb_mview_fast_refresh_source_info",
        "tidb_mview_refresh_alert",
        "tidb_mview_refresh_hist",
        "tidb_mview_refresh_info",
        "tidb_pitr_id_map",
        "tidb_restore_registry",
        "tidb_runaway_queries",
        "tidb_runaway_watch",
        "tidb_runaway_watch_done",
        "tidb_timers",
        "tidb_ttl_job_history",
        "tidb_ttl_table_status",
        "tidb_ttl_task",
        "tidb_workload_values",
        "user",
    ]
    .into_iter()
    // Go's NextGen-only bootstrap table (`nextGenOnly`).
    .chain(tidb_config_kerneltype::is_next_gen().then_some("tidb_storage_class_transition_history"))
    .map(|name| vec![name.to_owned()])
    .collect();
    let mut stored = stored;
    stored.sort();
    assert_eq!(row_text(session.run("SHOW TABLES")), stored);
    assert_eq!(
        row_text(session.run(
            "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'mysql' \
             ORDER BY TABLE_NAME"
        )),
        stored
    );
}

/// `DROP DATABASE mysql` is refused before the catalog mutation, matching Go
/// `executeDropDatabase` (`pkg/executor/ddl.go:360`), whose guard is
/// unconditional.
///
/// Captured from Go:
///
/// ```text
/// drop database mysql;  -> [ddl:8267]Drop 'mysql' database is forbidden
/// ```
///
#[test]
fn dropping_the_mysql_schema_is_refused() {
    let mut session = Session::new();
    for statement in ["DROP DATABASE mysql", "DROP DATABASE IF EXISTS mysql"] {
        let error = session.run(statement).unwrap_err().to_mysql_error();
        assert_eq!(error.code, 8267, "{statement}");
        assert_eq!(
            error.message, "Drop 'mysql' database is forbidden",
            "{statement}"
        );
    }
    // The refusal must leave the bootstrap schema available to the session.
    session.run("USE mysql").unwrap();
}

/// Go `executeDropDatabase` (`pkg/executor/ddl.go:364-375`): dropping the
/// current database clears it and resets `character_set_database` /
/// `collation_database` to the server defaults.
#[test]
fn dropping_the_current_database_resets_its_charset_variables() {
    let mut session = Session::new();
    session
        // `latin1_swedish_ci` is 1273 under new collation, Go's default.
        .run("CREATE DATABASE d_latin1 CHARACTER SET latin1 COLLATE latin1_bin")
        .unwrap();
    session.run("USE d_latin1").unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@collation_database").as_deref(),
        Some("latin1_bin")
    );
    session.run("DROP DATABASE d_latin1").unwrap();
    assert_eq!(
        scalar_text(&mut session, "SELECT @@character_set_database").as_deref(),
        Some("utf8mb4")
    );
    assert_eq!(
        scalar_text(&mut session, "SELECT @@collation_database").as_deref(),
        Some("utf8mb4_bin")
    );
    assert_eq!(err_code(session.run("CREATE TABLE t (a INT)")), 1046);
}

/// `information_schema.tables` lists the schema's OWN tables -- all of them,
/// served here or not -- as Go's registry does.
///
/// Go registers every memory table with an id from `tableIDMap`
/// (`pkg/infoschema/tables.go:253`, offsets from `InformationSchemaDBID` =
/// `1<<62 | 1`) and `setDataFromOneTable` reports it as `SYSTEM VIEW` with
/// zero storage numbers. The ids are observable -- `infoschema/v2` filters
/// `where TIDB_TABLE_ID = 4611686018427387967` and expects
/// `CLUSTER_STATEMENTS_SUMMARY_HISTORY`, which is `(1<<62|1) + 62`. Listing
/// a table is METADATA from Go's own source; QUERYING an unserved one still
/// refuses, which keeps the loud 1146 boundary the module doc explains.
#[test]
fn information_schema_lists_its_own_tables_with_gos_ids() {
    let mut session = Session::new();

    assert_eq!(
        row_text(session.run(
            "SELECT TABLE_SCHEMA, TABLE_NAME, TIDB_TABLE_ID FROM information_schema.tables \
             WHERE TIDB_TABLE_ID = 4611686018427387967"
        )),
        vec![vec![
            "INFORMATION_SCHEMA",
            "CLUSTER_STATEMENTS_SUMMARY_HISTORY",
            "4611686018427387967"
        ]]
    );
    // The row shape is Go's memory-table one: SYSTEM VIEW, InnoDB, zeroes.
    assert_eq!(
        row_text(session.run(
            "SELECT TABLE_TYPE, ENGINE, TABLE_ROWS FROM information_schema.tables \
             WHERE TABLE_NAME = 'TABLES' AND TABLE_SCHEMA = 'INFORMATION_SCHEMA'"
        )),
        vec![vec!["SYSTEM VIEW", "InnoDB", "0"]]
    );
    // Go's own gaps stay gaps: offset 14 was removed in issue 9154, so no id
    // lands there.
    assert!(row_text(session.run(
        "SELECT TABLE_NAME FROM information_schema.tables \
         WHERE TIDB_TABLE_ID = 4611686018427387919"
    ))
    .is_empty());
    // Its cluster history rows now use the shared local/distributed reader.
    session
        .run("SELECT * FROM information_schema.CLUSTER_STATEMENTS_SUMMARY_HISTORY")
        .unwrap();
}

/// `pkg/util/workloadrepo/workloadTables` reads these ten memory tables
/// through ordinary internal SQL. Each source name therefore has to be a
/// real planner-visible table; `MEMORY_USAGE` additionally has Go's one-row
/// process snapshot instead of the old fabricated empty result.
#[test]
fn workload_repository_source_tables_are_planner_visible() {
    let mut session = Session::new();
    for table in [
        "TIDB_INDEX_USAGE",
        "TIDB_STATEMENTS_STATS",
        "CLIENT_ERRORS_SUMMARY_BY_HOST",
        "CLIENT_ERRORS_SUMMARY_BY_USER",
        "CLIENT_ERRORS_SUMMARY_GLOBAL",
        "PROCESSLIST",
        "DATA_LOCK_WAITS",
        "TIDB_TRX",
        "MEMORY_USAGE",
        "DEADLOCKS",
    ] {
        let output = session
            .run_with_columns(&format!("SELECT * FROM information_schema.{table} LIMIT 0"))
            .unwrap_or_else(|error| panic!("{table} must be queryable: {error:?}"));
        let StmtOutput::Rows { columns, .. } = output else {
            panic!("{table} must return a row result");
        };
        assert!(!columns.is_empty(), "{table} must expose Go's columns");
    }

    let StmtOutput::Rows { columns, rows } = session
        .run_with_columns("SELECT * FROM information_schema.MEMORY_USAGE")
        .unwrap()
    else {
        panic!("MEMORY_USAGE must return rows");
    };
    assert_eq!(columns.len(), 11);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].len(), 11);
}

#[derive(Clone)]
struct MockDataLockWaits(Vec<WaitForEntry>);

impl DataLockWaitsProvider for MockDataLockWaits {
    fn lock_waits(&self) -> Result<Vec<WaitForEntry>, String> {
        Ok(self.0.clone())
    }
}

/// Pinned Go `TestTestDataLockWaits` / `TestDataLockWaitsPrivilege`: PROCESS
/// gates the table, keys are uppercase hex, wait transaction IDs are unsigned,
/// and a valid resource tag yields the lowercase SQL digest.
#[test]
fn data_lock_waits_reads_the_storage_provider_with_go_privilege_and_encoding() {
    let mut tag = tidb_kv::ResourceGroupTagBuilder::new(None);
    tag.set_sql_digest(&[0xab, 0xcd]);
    let provider = std::sync::Arc::new(MockDataLockWaits(vec![WaitForEntry {
        txn: 1,
        wait_for_txn: 2,
        key: b"t\x80\x00\x00\x00\x00\x00\x03\xe7_r\x80\x00\x00\x00\x00\x00\x00\x01".to_vec(),
        resource_group_tag: tag.encode_tag_with_key(&[]),
        ..Default::default()
    }]));

    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("alice", "127.0.0.1", "alice", "%"));
    session.set_data_lock_waits_provider(provider);
    let error = session
        .run("SELECT * FROM information_schema.DATA_LOCK_WAITS")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1227);

    session.set_process_privilege(true);
    assert_eq!(
        row_text(session.run(
            "SELECT `KEY`, KEY_INFO, TRX_ID, CURRENT_HOLDING_TRX_ID, SQL_DIGEST, SQL_DIGEST_TEXT \
             FROM information_schema.DATA_LOCK_WAITS"
        )),
        [[
            "7480000000000003E75F728000000000000001",
            r#"{"handle_type":"int","handle_value":"1","table_id":999}"#,
            "1",
            "2",
            "abcd",
            "NULL"
        ]]
    );
}

/// Pinned Go `tidbTrxTableRetriever` reads the session manager's live
/// transaction list, keeps at most 50 statement digests per transaction, and
/// applies the same `PROCESS`/own-user visibility rule as `SHOW PROCESSLIST`.
#[test]
fn tidb_trx_reads_live_transactions_with_go_visibility_and_digest_history() {
    let registry = process::ProcessRegistry::default();

    let mut alice = Session::new();
    alice.set_user(tidb_parser::auth::UserIdentity::authenticated("alice", "10.0.0.1", "alice", "%"));
    let alice_guard = registry.register(
        11,
        "alice".to_owned(),
        "10.0.0.1:1".to_owned(),
        "test".to_owned(),
        None,
    );
    alice.attach_process(11, alice_guard);
    alice.run("BEGIN").unwrap();

    let mut bob = Session::new();
    bob.set_user(tidb_parser::auth::UserIdentity::authenticated("bob", "10.0.0.2", "bob", "%"));
    let bob_guard = registry.register(
        22,
        "bob".to_owned(),
        "10.0.0.2:2".to_owned(),
        "test".to_owned(),
        None,
    );
    bob.attach_process(22, bob_guard);
    bob.run("BEGIN").unwrap();

    let own = row_text(bob.run(
        "SELECT SESSION_ID, USER, STATE, ALL_SQL_DIGESTS \
         FROM information_schema.TIDB_TRX ORDER BY SESSION_ID",
    ));
    assert_eq!(own.len(), 1);
    assert_eq!(own[0][0], "22");
    assert_eq!(own[0][1], "bob");
    // Captured on the Go oracle: the statement reading TIDB_TRX sees its own
    // transaction Idle (`ExecuteStmt` has returned its record set, and
    // `LazyTxn.onStmtEnd` run, before any row is fetched).
    assert_eq!(own[0][2], "Idle");
    let (_, begin_digest) = tidb_parser::normalize_digest("BEGIN");
    let (_, select_digest) = tidb_parser::normalize_digest(
        "SELECT SESSION_ID, USER, STATE, ALL_SQL_DIGESTS \
         FROM information_schema.TIDB_TRX ORDER BY SESSION_ID",
    );
    assert_eq!(
        own[0][3],
        serde_json::to_string(&vec![begin_digest.to_string(), select_digest.to_string()]).unwrap()
    );

    bob.set_process_privilege(true);
    let all = row_text(
        bob.run("SELECT SESSION_ID, USER FROM information_schema.TIDB_TRX ORDER BY SESSION_ID"),
    );
    assert_eq!(all, [["11", "alice"], ["22", "bob"]]);

    // Go LazyTxn.onStmtStart records one digest per execution, not per
    // SetProcessInfo publication before planning and while draining results.
    let history_len = || {
        registry
            .transaction_snapshot()
            .into_iter()
            .find(|transaction| transaction.session_id == 22)
            .unwrap()
            .all_sql_digests
            .len()
    };
    let before = history_len();
    for _ in 0..2 {
        let running = bob.retain_process_statement("SELECT 1");
        bob.run("SELECT 1").unwrap();
        drop(running);
    }
    assert_eq!(history_len(), before + 2);

    let running = bob.retain_process_statement("SELECT 1");
    for _ in 0..2 {
        bob.run("SELECT 1").unwrap();
    }
    drop(running);
    assert_eq!(history_len(), before + 4);

    for _ in 0..60 {
        bob.run("SELECT 1").unwrap();
    }
    let history = registry
        .transaction_snapshot()
        .into_iter()
        .find(|transaction| transaction.session_id == 22)
        .unwrap()
        .all_sql_digests;
    assert_eq!(history.len(), 50);
}

/// Go's reporters take `kv_req_total` from the statement's RPC counts (the
/// point get's `CmdGet`, the reader's cop tasks): a store session issues at
/// least one, and the in-process tier, which has no RPCs, issues none.
#[track_caller]
fn assert_kv_requests(kv_req_total: u64) {
    assert!(kv_req_total > 0, "a store read issues KV requests");
}

/// Pinned Go `setDataFromIndexUsage` enumerates the catalog's integer-handle
/// primary key as index ID zero, then every `TableInfo.Indices` entry, and
/// joins both to Domain's node-global collector.
#[test]
fn tidb_index_usage_reads_the_shared_collector_for_every_catalog_index() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE usage_t (id INT PRIMARY KEY, v INT, INDEX MixedCase(v))")
        .unwrap();
    let ids = row_text(session.run(
        "SELECT t.tidb_table_id, i.index_id FROM information_schema.tables t \
         JOIN information_schema.tidb_indexes i \
         ON i.table_schema = t.table_schema AND i.table_name = t.table_name \
         WHERE t.table_schema = 'test' AND t.table_name = 'usage_t' \
         AND i.key_name = 'MixedCase'",
    ));
    let (table_id, secondary_id): (i64, i64) =
        (ids[0][0].parse().unwrap(), ids[0][1].parse().unwrap());

    let collector = std::sync::Arc::new(tidb_stats_handle_usage_indexusage::Collector::new());
    collector.start_worker();
    let mut pending = collector.spawn_session_collector();
    pending.update(
        table_id,
        secondary_id,
        tidb_stats_handle_usage_indexusage::new_sample(7, 11, 13, 20),
    );
    pending.flush();
    // The collector's worker merges the flushed sample on its own thread.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while collector.get_index_usage(table_id, secondary_id).query_total != 7 {
        assert!(std::time::Instant::now() < deadline, "the worker merges the sample");
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    session.set_index_usage_collector(std::sync::Arc::clone(&collector));

    let (_, rows) = query_text(
        &mut session,
        "SELECT INDEX_NAME, QUERY_TOTAL, KV_REQ_TOTAL, ROWS_ACCESS_TOTAL, \
         PERCENTAGE_ACCESS_50_100, LAST_ACCESS_TIME \
         FROM information_schema.TIDB_INDEX_USAGE \
         WHERE TABLE_SCHEMA='test' AND TABLE_NAME='usage_t' ORDER BY INDEX_NAME",
    );
    collector.close();

    assert_eq!(rows.len(), 2);
    // Go prints `PRIMARY` for the primary key and orders by the binary name.
    assert_eq!(rows[0], ["PRIMARY", "0", "0", "0", "0", "<nil>"]);
    assert_eq!(&rows[1][..5], ["mixedcase", "7", "11", "13", "1"]);
    assert_ne!(rows[1][5], "<nil>");
}

/// Go `TestIndexUsageReporterWithRealData` exercises the reporter through a
/// point-read executor. The in-process Rust store can verify statement and
/// row accounting for the clustered-handle case; it has no KV RPCs to count.
#[test]
fn tidb_index_usage_records_a_clustered_point_read() {
    use std::sync::Arc;

    let collector = Arc::new(tidb_stats_handle_usage_indexusage::Collector::new());
    collector.start_worker();
    let mut session = Session::new();
    session.set_index_usage_collector(Arc::clone(&collector));
    session.set_session_index_usage_collector(collector.spawn_session_collector());
    session
        .run("CREATE TABLE usage_point (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session
        .run("INSERT INTO usage_point VALUES (1, 7)")
        .unwrap();

    let (table_id, primary_id) = {
        let catalog = session.shared_catalog();
        let catalog = catalog.lock().unwrap();
        let tidb_infoschema::TableEntry::Kv(table) = catalog.table_in("test", "usage_point").unwrap()
        else {
            panic!("usage_point must be a stored table");
        };
        (table.table_id(), 0)
    };
    assert_eq!(
        row_text(session.run("SELECT v FROM usage_point WHERE id = 1")),
        [["7"]]
    );

    drop(session);
    collector.close();

    let usage = collector.get_index_usage(table_id, primary_id);
    assert_eq!(usage.query_total, 1);
    assert_kv_requests(usage.kv_req_total);
    assert_eq!(usage.row_access_total, 1);
    assert_eq!(usage.percentage_access, [0, 1, 0, 0, 0, 0, 0]);
}

/// Go's cop index-usage reporter reads the statement's `UsedStatsInfo`, which
/// `initStats` fills from `GetStatsTable`: in determinate mode the table's
/// size is its ANALYZE-time count.
///
/// Captured from Go's `testkit` (100 rows, `ANALYZE`, 100 more rows, flush):
/// `tidb_index_usage` for `ia` after one 50-row read in each mode reads
/// `QUERY_TOTAL 2, ROWS_ACCESS_TOTAL 100` with one sample in `20_50` (50 of
/// the realtime 200 rows) and one in `50_100` (50 of the analyzed 100).
#[test]
fn tidb_index_usage_sizes_a_determinate_read_by_the_analyze_count() {
    use std::sync::Arc;

    let collector = Arc::new(tidb_stats_handle_usage_indexusage::Collector::new());
    collector.start_worker();
    let mut session = Session::new();
    session.set_index_usage_collector(Arc::clone(&collector));
    session.set_session_index_usage_collector(collector.spawn_session_collector());
    session
        .run("CREATE TABLE usage_determinate (id INT PRIMARY KEY, a INT, KEY ia(a))")
        .unwrap();
    let rows = |range: std::ops::RangeInclusive<i32>| {
        range
            .map(|value| format!("({value},{value})"))
            .collect::<Vec<_>>()
            .join(",")
    };
    session
        .run(&format!(
            "INSERT INTO usage_determinate VALUES {}",
            rows(1..=100)
        ))
        .unwrap();
    session
        .run("ANALYZE TABLE usage_determinate ALL COLUMNS")
        .unwrap();
    session
        .run(&format!(
            "INSERT INTO usage_determinate VALUES {}",
            rows(101..=200)
        ))
        .unwrap();
    session
        .run("FLUSH STATS_DELTA test.usage_determinate")
        .unwrap();
    // Go's capture reloads the cache after the flush (`h.Update`).
    session.update_stats_cache().unwrap();
    let (table_id, index_id) = {
        let catalog = session.shared_catalog();
        let catalog = catalog.lock().unwrap();
        let tidb_infoschema::TableEntry::Kv(table) =
            catalog.table_in("test", "usage_determinate").unwrap()
        else {
            panic!("usage_determinate must be a stored table");
        };
        let index_id = table
            .indexes()
            .iter()
            .find(|index| index.read().name.original().eq_ignore_ascii_case("ia"))
            .expect("ia")
            .read().id;
        (table.table_id(), index_id)
    };
    assert_eq!(
        row_text(
            session.run("SELECT COUNT(*) FROM usage_determinate USE INDEX (ia) WHERE a <= 50")
        ),
        [["50"]]
    );
    session
        .run("SET tidb_opt_objective = 'determinate'")
        .unwrap();
    assert_eq!(
        row_text(session.run(
            "SELECT COUNT(*) FROM usage_determinate USE INDEX (ia) WHERE a > 50 AND a <= 100"
        )),
        [["50"]]
    );

    drop(session);
    collector.close();

    let usage = collector.get_index_usage(table_id, index_id);
    assert_eq!(usage.query_total, 2);
    assert_eq!(usage.row_access_total, 100);
    assert_eq!(usage.percentage_access, [0, 0, 0, 0, 1, 1, 0]);
}

/// Go's fast point plan never runs `initStats`, and a PointGet builds its
/// usage reporter without `LoadTableStats`, so a prepared point read counts
/// against `math.MaxInt32` rows; a BatchPointGet loads `GetStatsTable` first.
///
/// Captured from Go's `testkit` over an analyzed 10-row table: two EXECUTEs
/// of `SELECT a FROM w WHERE id = ?` and one `WHERE id IN (1, 2)` give the
/// primary key `QUERY_TOTAL 3, ROWS_ACCESS_TOTAL 4` with two samples in
/// `0_1` (1 of 2147483647 rows, not 1 of 10) and one in `20_50` (2 of 10).
#[test]
fn tidb_index_usage_sizes_a_prepared_point_read_without_statistics() {
    use std::sync::Arc;

    let collector = Arc::new(tidb_stats_handle_usage_indexusage::Collector::new());
    collector.start_worker();
    let mut session = Session::new();
    session.set_index_usage_collector(Arc::clone(&collector));
    session.set_session_index_usage_collector(collector.spawn_session_collector());
    session
        .run("CREATE TABLE usage_prepared_point (id INT PRIMARY KEY, a INT)")
        .unwrap();
    session
        .run(
            "INSERT INTO usage_prepared_point VALUES \
             (1,1),(2,2),(3,3),(4,4),(5,5),(6,6),(7,7),(8,8),(9,9),(10,10)",
        )
        .unwrap();
    session
        .run("ANALYZE TABLE usage_prepared_point ALL COLUMNS")
        .unwrap();
    let table_id = {
        let catalog = session.shared_catalog();
        let catalog = catalog.lock().unwrap();
        let tidb_infoschema::TableEntry::Kv(table) =
            catalog.table_in("test", "usage_prepared_point").unwrap()
        else {
            panic!("usage_prepared_point must be a stored table");
        };
        table.table_id()
    };
    session
        .run("PREPARE s FROM 'SELECT a FROM usage_prepared_point WHERE id = ?'")
        .unwrap();
    session.run("SET @id = 5").unwrap();
    for _ in 0..2 {
        assert_eq!(row_text(session.run("EXECUTE s USING @id")).len(), 1);
    }
    assert_eq!(
        row_text(session.run("SELECT * FROM usage_prepared_point WHERE id IN (1, 2)")),
        [["1", "1"], ["2", "2"]]
    );

    drop(session);
    collector.close();

    let usage = collector.get_index_usage(table_id, 0);
    assert_eq!(usage.query_total, 3);
    assert_eq!(usage.row_access_total, 4);
    assert_eq!(usage.percentage_access, [0, 2, 0, 0, 1, 0, 0]);
}

/// Go `TestIndexUsageReporterWithClusterIndex` exercises clustered integer
/// and common handles, plus a nonclustered string primary index. A hinted OR
/// IndexMerge combines integer-handle ranges with a secondary-index range.
#[test]
fn tidb_index_usage_records_clustered_handle_and_primary_index_reads() {
    use std::sync::Arc;

    let collector = Arc::new(tidb_stats_handle_usage_indexusage::Collector::new());
    collector.start_worker();
    let mut session = Session::new();
    session.set_index_usage_collector(Arc::clone(&collector));
    session.set_session_index_usage_collector(collector.spawn_session_collector());
    session
        .run("CREATE TABLE usage_cluster_int (id INT PRIMARY KEY, a INT)")
        .unwrap();
    session
        .run("CREATE TABLE usage_cluster_common (id CHAR(255) PRIMARY KEY, a INT)")
        .unwrap();
    session
        .run("CREATE TABLE usage_cluster_nonclustered (id CHAR(255) PRIMARY KEY NONCLUSTERED, a INT)")
        .unwrap();
    session
        .run("CREATE TABLE usage_cluster_merge (id INT PRIMARY KEY, a INT, UNIQUE KEY idx_a(a))")
        .unwrap();

    let integer_rows = (0..100)
        .map(|id| format!("({id}, {id})"))
        .collect::<Vec<_>>()
        .join(", ");
    let common_rows = (0..100)
        .map(|id| format!("('{id}', {id})"))
        .collect::<Vec<_>>()
        .join(", ");
    session
        .run(&format!(
            "INSERT INTO usage_cluster_int VALUES {integer_rows}"
        ))
        .unwrap();
    session
        .run(&format!(
            "INSERT INTO usage_cluster_common VALUES {common_rows}"
        ))
        .unwrap();
    session
        .run(&format!(
            "INSERT INTO usage_cluster_nonclustered VALUES {common_rows}"
        ))
        .unwrap();
    session
        .run(&format!(
            "INSERT INTO usage_cluster_merge VALUES {integer_rows}"
        ))
        .unwrap();
    for table in [
        "usage_cluster_int",
        "usage_cluster_common",
        "usage_cluster_nonclustered",
        "usage_cluster_merge",
    ] {
        session.run(&format!("ANALYZE TABLE {table}")).unwrap();
    }

    let table_index = |name: &str| {
        let catalog = session.shared_catalog();
        let catalog = catalog.lock().unwrap();
        let tidb_infoschema::TableEntry::Kv(table) = catalog.table_in("test", name).unwrap() else {
            panic!("{name} must be a stored table");
        };
        let primary_id = table
            .indexes()
            .iter()
            .find(|index| index.read().name.original().eq_ignore_ascii_case("primary"))
            .map_or(0, |index| index.read().id);
        (table.table_id(), primary_id)
    };
    let int_key = table_index("usage_cluster_int");
    let common_key = table_index("usage_cluster_common");
    let nonclustered_key = table_index("usage_cluster_nonclustered");
    let merge_key = table_index("usage_cluster_merge");
    let merge_index_id = {
        let catalog = session.shared_catalog();
        let catalog = catalog.lock().unwrap();
        let tidb_infoschema::TableEntry::Kv(table) =
            catalog.table_in("test", "usage_cluster_merge").unwrap()
        else {
            panic!("usage_cluster_merge must be a stored table");
        };
        let id = table
            .indexes()
            .iter()
            .find(|index| index.read().name.original().eq_ignore_ascii_case("idx_a"))
            .expect("idx_a metadata")
            .read().id;
        id
    };

    let mut common_range_ids = (0..100)
        .map(|id| id.to_string())
        .filter(|id| id.as_str() >= "30")
        .collect::<Vec<_>>();
    common_range_ids.sort();
    let common_range_rows = common_range_ids
        .iter()
        .map(|id| vec![id.clone()])
        .collect::<Vec<_>>();
    let int_range_rows = (30..100).map(|id| vec![id.to_string()]).collect::<Vec<_>>();
    let int_batch_rows = [1, 3, 5, 9]
        .map(|id| vec![id.to_string(), id.to_string()])
        .to_vec();
    let common_batch_rows = ["1", "3", "5", "9"]
        .map(|id| vec![id.to_owned(), id.to_owned()])
        .to_vec();
    let merge_rows = (0..100)
        .filter(|id| *id < 5 || *id >= 30)
        .map(|id| vec![id.to_string(), id.to_string()])
        .collect::<Vec<_>>();
    let cases = vec![
        (
            "SELECT id FROM usage_cluster_int WHERE id >= 30",
            "TableReader",
            int_range_rows,
        ),
        (
            "SELECT id FROM usage_cluster_common WHERE id >= \"30\"",
            "TableReader",
            common_range_rows.clone(),
        ),
        (
            "SELECT id FROM usage_cluster_nonclustered WHERE id >= \"30\"",
            "IndexRangeScan",
            common_range_rows,
        ),
        (
            "SELECT * FROM usage_cluster_int WHERE id = 1",
            "Point_Get",
            vec![vec!["1".to_owned(), "1".to_owned()]],
        ),
        (
            "SELECT * FROM usage_cluster_common WHERE id = \"1\"",
            "Point_Get",
            vec![vec!["1".to_owned(), "1".to_owned()]],
        ),
        (
            "SELECT * FROM usage_cluster_int WHERE id IN (1, 3, 5, 9)",
            "Batch_Point_Get",
            int_batch_rows,
        ),
        (
            "SELECT * FROM usage_cluster_common WHERE id IN (\"1\", \"3\", \"5\", \"9\")",
            "Batch_Point_Get",
            common_batch_rows,
        ),
        (
            "SELECT /*+ USE_INDEX_MERGE(usage_cluster_merge) */ * FROM usage_cluster_merge WHERE id >= 30 OR id < 5 OR a >= 50",
            "IndexMerge",
            merge_rows,
        ),
    ];

    for (index, (sql, expected_plan, expected_rows)) in cases.iter().enumerate() {
        let plan = row_text(session.run(&format!("EXPLAIN {sql}")));
        assert!(
            plan.iter()
                .any(|row| row.first().is_some_and(|name| name.contains(expected_plan))),
            "expected {expected_plan} for {sql}: {plan:?}"
        );
        let assert_rows = |mut actual: Vec<Vec<String>>| {
            let mut expected = expected_rows.clone();
            if *expected_plan == "IndexMerge" {
                actual.sort();
                expected.sort();
            }
            assert_eq!(actual, expected, "{sql}");
        };
        assert_rows(row_text(session.run(sql)));

        let statement = format!("cluster_index_usage_{index}");
        session
            .run(&format!("PREPARE {statement} FROM '{sql}'"))
            .unwrap();
        for _ in 0..2 {
            assert_rows(row_text(session.run(&format!("EXECUTE {statement}"))));
        }
        session
            .run(&format!("DEALLOCATE PREPARE {statement}"))
            .unwrap();
    }

    drop(session);
    collector.close();

    let int_usage = collector.get_index_usage(int_key.0, int_key.1);
    assert_eq!(int_usage.query_total, 9, "{int_usage:?}");
    assert_eq!(int_usage.row_access_total, 225, "{int_usage:?}");
    assert_kv_requests(int_usage.kv_req_total);
    assert_eq!(int_usage.percentage_access, [0, 3, 3, 0, 0, 3, 0]);

    let common_usage = collector.get_index_usage(common_key.0, common_key.1);
    assert_eq!(common_usage.query_total, 9, "{common_usage:?}");
    assert_eq!(common_usage.row_access_total, 243, "{common_usage:?}");
    assert_kv_requests(common_usage.kv_req_total);
    assert_eq!(common_usage.percentage_access, [0, 3, 3, 0, 0, 3, 0]);

    let nonclustered_usage = collector.get_index_usage(nonclustered_key.0, nonclustered_key.1);
    assert_eq!(nonclustered_usage.query_total, 3, "{nonclustered_usage:?}");
    assert_eq!(
        nonclustered_usage.row_access_total, 228,
        "{nonclustered_usage:?}"
    );
    assert_kv_requests(nonclustered_usage.kv_req_total);
    assert_eq!(nonclustered_usage.percentage_access, [0, 0, 0, 0, 0, 3, 0]);

    let merge_pk_usage = collector.get_index_usage(merge_key.0, merge_key.1);
    assert_eq!(merge_pk_usage.query_total, 3, "{merge_pk_usage:?}");
    assert_eq!(merge_pk_usage.row_access_total, 225, "{merge_pk_usage:?}");
    assert_kv_requests(merge_pk_usage.kv_req_total);
    assert_eq!(merge_pk_usage.percentage_access, [0, 0, 3, 0, 0, 3, 0]);

    let merge_secondary_usage = collector.get_index_usage(merge_key.0, merge_index_id);
    assert_eq!(
        merge_secondary_usage.query_total, 3,
        "{merge_secondary_usage:?}"
    );
    assert_eq!(
        merge_secondary_usage.row_access_total, 150,
        "{merge_secondary_usage:?}"
    );
    assert_kv_requests(merge_secondary_usage.kv_req_total);
    assert_eq!(
        merge_secondary_usage.percentage_access,
        [0, 0, 0, 0, 0, 3, 0]
    );
}

/// Go `TestIndexUsageReporterWithPartitionTable` checks that reads on a
/// partition-local index are attributed to the logical table and index for
/// range, point, batch-point, and prepared executions.
#[test]
fn tidb_index_usage_records_a_partition_local_index_read() {
    use std::sync::Arc;

    let collector = Arc::new(tidb_stats_handle_usage_indexusage::Collector::new());
    collector.start_worker();
    let mut session = Session::new();
    session.set_index_usage_collector(Arc::clone(&collector));
    session.set_session_index_usage_collector(collector.spawn_session_collector());
    session
        .run(
            "CREATE TABLE usage_partition_local (id INT, UNIQUE KEY idx_id(id)) \
             PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10), \
             PARTITION p1 VALUES LESS THAN (20), PARTITION p2 VALUES LESS THAN (50), \
             PARTITION pmax VALUES LESS THAN MAXVALUE)",
        )
        .unwrap();
    let rows = (0..100)
        .map(|id| format!("({id})"))
        .collect::<Vec<_>>()
        .join(", ");
    session
        .run(&format!("INSERT INTO usage_partition_local VALUES {rows}"))
        .unwrap();
    session
        .run("SET @@tidb_partition_prune_mode = 'static'")
        .unwrap();
    session.run("ANALYZE TABLE usage_partition_local").unwrap();

    let (table_id, index_id) = {
        let catalog = session.shared_catalog();
        let catalog = catalog.lock().unwrap();
        let tidb_infoschema::TableEntry::Kv(table) =
            catalog.table_in("test", "usage_partition_local").unwrap()
        else {
            panic!("usage_partition_local must be a stored table");
        };
        let index_id = table.indexes()[0].read().id;
        (table.table_id(), index_id)
    };
    let range_sql = "SELECT id FROM usage_partition_local WHERE id >= 30";
    let selection_sql = "SELECT id FROM usage_partition_local WHERE id - 95 >= 0 AND id >= 90";
    let point_sql = "SELECT * FROM usage_partition_local WHERE id = 1";
    let batch_sql = "SELECT * FROM usage_partition_local WHERE id IN (1, 3, 5, 9)";
    let explain =
        |session: &mut Session, sql: &str| row_text(session.run(&format!("EXPLAIN {sql}")));

    let range_plan = explain(&mut session, range_sql);
    assert!(
        range_plan
            .first()
            .and_then(|row| row.first())
            .is_some_and(|name| name.starts_with("PartitionUnion")),
        "a range spanning two partitions must use PartitionUnion: {range_plan:?}"
    );
    assert!(range_plan.iter().any(|row| row
        .get(3)
        .is_some_and(|objects| objects.contains("index:idx_id"))));
    // Go's PartitionUnion workers race, so the partitions' rows interleave.
    let mut range_result = row_text(session.run(range_sql));
    range_result.sort_by_key(|row| row[0].parse::<i64>().unwrap());
    assert_eq!(
        range_result,
        (30..100).map(|id| vec![id.to_string()]).collect::<Vec<_>>()
    );

    let selection_plan = explain(&mut session, selection_sql);
    assert!(
        selection_plan.iter().any(|row| row
            .get(3)
            .is_some_and(|objects| objects.contains("index:idx_id"))),
        "the single-partition range must use idx_id: {selection_plan:?}"
    );
    assert_eq!(
        row_text(session.run(selection_sql)),
        (95..100).map(|id| vec![id.to_string()]).collect::<Vec<_>>()
    );

    let point_plan = explain(&mut session, point_sql);
    assert!(
        point_plan
            .first()
            .and_then(|row| row.first())
            .is_some_and(|name| name.starts_with("Point_Get")),
        "a unique partition-local equality should use Point_Get: {point_plan:?}"
    );
    assert_eq!(row_text(session.run(point_sql)), [["1"]]);

    let batch_plan = explain(&mut session, batch_sql);
    assert!(
        batch_plan
            .first()
            .and_then(|row| row.first())
            .is_some_and(|name| name.starts_with("Batch_Point_Get")),
        "a unique partition-local IN predicate should use Batch_Point_Get: {batch_plan:?}"
    );
    assert_eq!(
        row_text(session.run(batch_sql)),
        [["1"], ["3"], ["5"], ["9"]]
    );

    for (statement, sql, expected) in [
        (
            "partition_range",
            range_sql,
            (30..100).map(|id| vec![id.to_string()]).collect::<Vec<_>>(),
        ),
        (
            "partition_selection",
            selection_sql,
            (95..100).map(|id| vec![id.to_string()]).collect::<Vec<_>>(),
        ),
        ("partition_point", point_sql, vec![vec!["1".to_owned()]]),
        (
            "partition_batch",
            batch_sql,
            vec![
                vec!["1".to_owned()],
                vec!["3".to_owned()],
                vec!["5".to_owned()],
                vec!["9".to_owned()],
            ],
        ),
    ] {
        session
            .run(&format!("PREPARE {statement} FROM '{sql}'"))
            .unwrap();
        for _ in 0..2 {
            // A PartitionUnion's workers race, as Go's do.
            let mut rows = row_text(session.run(&format!("EXECUTE {statement}")));
            rows.sort_by_key(|row| row[0].parse::<i64>().unwrap());
            assert_eq!(rows, expected);
        }
        session
            .run(&format!("DEALLOCATE PREPARE {statement}"))
            .unwrap();
    }

    drop(session);
    collector.close();

    let usage = collector.get_index_usage(table_id, index_id);
    assert_eq!(
        usage.query_total, 12,
        "range={range_plan:?}; selection={selection_plan:?}; point={point_plan:?}; batch={batch_plan:?}; usage={usage:?}"
    );
    assert_eq!(usage.row_access_total, 255, "usage={usage:?}");
    assert_kv_requests(usage.kv_req_total);
    // A server's point and batch-point reads carry no used statistics, so
    // their samples size against `MaxInt32` and land in (0, 1%) (oracle:
    // both in PERCENTAGE_ACCESS_0_1); the in-process tier sizes them.
    let expected = [0, 6, 0, 0, 3, 3, 3];
    assert_eq!(usage.percentage_access, expected);
}

/// Go `TestIndexUsageReporterWithRealData` exercises index readers, lookup,
/// point readers, and a hinted AND IndexMerge over analyzed unique indexes.
#[test]
fn tidb_index_usage_records_real_data_reads() {
    use std::sync::Arc;

    let collector = Arc::new(tidb_stats_handle_usage_indexusage::Collector::new());
    collector.start_worker();
    let mut session = Session::new();
    session.set_index_usage_collector(Arc::clone(&collector));
    session.set_session_index_usage_collector(collector.spawn_session_collector());
    session
        .run(
            "CREATE TABLE usage_real_data (id_1 INT, id_2 INT, \
             UNIQUE KEY idx_1(id_1), UNIQUE KEY idx_2(id_2))",
        )
        .unwrap();
    let rows = (0..100)
        .map(|id| format!("({id}, {id})"))
        .collect::<Vec<_>>()
        .join(", ");
    session
        .run(&format!("INSERT INTO usage_real_data VALUES {rows}"))
        .unwrap();
    session.run("ANALYZE TABLE usage_real_data").unwrap();

    let (table_id, index_1_id, index_2_id) = {
        let catalog = session.shared_catalog();
        let catalog = catalog.lock().unwrap();
        let tidb_infoschema::TableEntry::Kv(table) =
            catalog.table_in("test", "usage_real_data").unwrap()
        else {
            panic!("usage_real_data must be a stored table");
        };
        let index_id = |name: &str| {
            let id = table
                .indexes()
                .iter()
                .find(|index| index.read().name.original().eq_ignore_ascii_case(name))
                .unwrap_or_else(|| panic!("missing {name} index"))
                .read().id;
            id
        };
        (table.table_id(), index_id("idx_1"), index_id("idx_2"))
    };

    let cases = vec![
        (
            "SELECT id_1 FROM usage_real_data WHERE id_1 >= 30",
            "IndexReader",
            (30..100).map(|id| vec![id.to_string()]).collect::<Vec<_>>(),
        ),
        (
            "SELECT id_1 FROM usage_real_data WHERE id_1 - 95 >= 0 AND id_1 >= 90",
            "IndexReader",
            (95..100).map(|id| vec![id.to_string()]).collect::<Vec<_>>(),
        ),
        (
            "SELECT id_2 FROM usage_real_data USE INDEX (idx_1) \
             WHERE id_1 >= 30 AND id_1 - 50 >= 0",
            "IndexLookUp",
            (50..100).map(|id| vec![id.to_string()]).collect::<Vec<_>>(),
        ),
        (
            "SELECT /*+ USE_INDEX_MERGE(usage_real_data, idx_1, idx_2) */ id_2 \
             FROM usage_real_data WHERE id_1 >= 30 AND id_2 >= 80 AND id_2 - 95 >= 0",
            "IndexMerge",
            (95..100).map(|id| vec![id.to_string()]).collect::<Vec<_>>(),
        ),
        (
            "SELECT * FROM usage_real_data WHERE id_1 = 1",
            "Point_Get",
            vec![vec!["1".to_owned(), "1".to_owned()]],
        ),
        (
            "SELECT id_1 FROM usage_real_data \
             WHERE id_1 = 1 OR id_1 = 50 OR id_1 = 25",
            "Batch_Point_Get",
            vec![
                vec!["1".to_owned()],
                vec!["25".to_owned()],
                vec!["50".to_owned()],
            ],
        ),
    ];
    for (sql, expected_plan, expected_rows) in &cases {
        let plan = row_text(session.run(&format!("EXPLAIN {sql}")));
        assert!(
            plan.iter()
                .any(|row| row.first().is_some_and(|name| name.contains(expected_plan))),
            "expected {expected_plan} for {sql}: {plan:?}"
        );
        // SQL without ORDER BY does not promise index-merge arrival order.
        let mut actual = row_text(session.run(sql));
        let mut expected = expected_rows.clone();
        actual.sort();
        expected.sort();
        assert_eq!(actual, expected, "{sql}");
    }

    for (index, (sql, _, expected_rows)) in cases.iter().enumerate() {
        let statement = format!("usage_real_data_{index}");
        session
            .run(&format!("PREPARE {statement} FROM '{sql}'"))
            .unwrap();
        for _ in 0..2 {
            let mut actual = row_text(session.run(&format!("EXECUTE {statement}")));
            let mut expected = expected_rows.clone();
            actual.sort();
            expected.sort();
            assert_eq!(actual, expected, "{sql}");
        }
        session
            .run(&format!("DEALLOCATE PREPARE {statement}"))
            .unwrap();
    }

    drop(session);
    collector.close();

    let index_1_usage = collector.get_index_usage(table_id, index_1_id);
    assert_eq!(index_1_usage.query_total, 18, "{index_1_usage:?}");
    assert_eq!(index_1_usage.row_access_total, 672, "{index_1_usage:?}");
    assert_kv_requests(index_1_usage.kv_req_total);
    assert_eq!(index_1_usage.percentage_access, [0, 3, 3, 3, 0, 9, 0]);

    let index_2_usage = collector.get_index_usage(table_id, index_2_id);
    assert_eq!(index_2_usage.query_total, 3, "{index_2_usage:?}");
    assert_eq!(index_2_usage.row_access_total, 60, "{index_2_usage:?}");
    assert_kv_requests(index_2_usage.kv_req_total);
    assert_eq!(index_2_usage.percentage_access, [0, 0, 0, 0, 3, 0, 0]);
}

/// Go `generateIndexMergePath` does not build OR or normal-index AND merges on
/// LOCAL temporary tables. GLOBAL temporary tables remain a separate case.
#[test]
fn tidb_index_merge_is_not_planned_for_local_temporary_tables() {
    let mut session = Session::new();
    session
        .run("CREATE TEMPORARY TABLE index_merge_tmp (a INT, b INT, KEY ia(a), KEY ib(b))")
        .unwrap();

    for sql in [
        "SELECT /*+ USE_INDEX_MERGE(index_merge_tmp, ia, ib) */ * \
         FROM index_merge_tmp WHERE a = 1 OR b = 2",
        "SELECT /*+ USE_INDEX_MERGE(index_merge_tmp, ia, ib) */ * \
         FROM index_merge_tmp WHERE a = 1 AND b = 2",
    ] {
        let plan = row_text(session.run(&format!("EXPLAIN {sql}")));
        assert!(
            !plan
                .iter()
                .any(|row| row.first().is_some_and(|line| line.contains("IndexMerge"))),
            "IndexMerge must not be generated for a LOCAL temporary table: {plan:?}"
        );
    }
}

/// Go `TestIndexUsageReporterWithGlobalIndex` checks global-index point reads
/// on a partitioned table. The reporter must still publish under the logical
/// table ID and the global index's metadata ID.
#[test]
fn tidb_index_usage_records_a_partitioned_global_index_point_read() {
    use std::sync::Arc;

    let collector = Arc::new(tidb_stats_handle_usage_indexusage::Collector::new());
    collector.start_worker();
    let mut session = Session::new();
    session.set_index_usage_collector(Arc::clone(&collector));
    session.set_session_index_usage_collector(collector.spawn_session_collector());
    session
        .run(
            "CREATE TABLE usage_global_index (pk INT PRIMARY KEY, id INT, \
             UNIQUE KEY idx_id(id) GLOBAL) PARTITION BY RANGE (pk) (\
             PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20), \
             PARTITION p2 VALUES LESS THAN (50), PARTITION pmax VALUES LESS THAN MAXVALUE)",
        )
        .unwrap();
    let rows = (0..100)
        .map(|id| format!("({id}, {id})"))
        .collect::<Vec<_>>()
        .join(", ");
    session
        .run(&format!("INSERT INTO usage_global_index VALUES {rows}"))
        .unwrap();
    session
        .run("SET @@tidb_partition_prune_mode = 'static'")
        .unwrap();
    session.run("ANALYZE TABLE usage_global_index").unwrap();

    let (table_id, index_id) = {
        let catalog = session.shared_catalog();
        let catalog = catalog.lock().unwrap();
        let tidb_infoschema::TableEntry::Kv(table) =
            catalog.table_in("test", "usage_global_index").unwrap()
        else {
            panic!("usage_global_index must be a stored table");
        };
        let index = table
            .indexes()
            .iter()
            .find(|index| index.read().name.original().eq_ignore_ascii_case("idx_id"))
            .expect("global index metadata");
        assert!(index.read().unique && index.read().global);
        let index_id = index.read().id;
        (table.table_id(), index_id)
    };
    let plan = row_text(
        session
            .run("EXPLAIN SELECT pk, id FROM usage_global_index USE INDEX (idx_id) WHERE id = 1"),
    );
    assert!(
        plan.first()
            .and_then(|row| row.first())
            .is_some_and(|name| name.starts_with("Point_Get")),
        "a unique global-index point predicate should use Point_Get: {plan:?}"
    );
    assert!(
        plan.iter().any(|row| row
            .get(3)
            .is_some_and(|objects| objects.contains("index:idx_id"))),
        "global-index point read must use idx_id: {plan:?}"
    );
    assert_eq!(
        row_text(
            session.run("SELECT pk, id FROM usage_global_index USE INDEX (idx_id) WHERE id = 1",)
        ),
        [["1", "1"]]
    );
    let primary_hint_plan = row_text(
        session
            .run("EXPLAIN SELECT pk, id FROM usage_global_index USE INDEX (PRIMARY) WHERE id = 1"),
    );
    assert!(
        primary_hint_plan
            .first()
            .and_then(|row| row.first())
            .is_some_and(|name| name.starts_with("PartitionUnion")),
        "an index hint that excludes the global index must keep static pruning: {primary_hint_plan:?}"
    );
    session.run("SET @@sql_select_limit = 1").unwrap();
    let select_limit_plan = row_text(
        session
            .run("EXPLAIN SELECT pk, id FROM usage_global_index USE INDEX (idx_id) WHERE id = 1"),
    );
    // Go master (gorun-master): `Limit` over the PartitionUnion, the cap
    // `TryAddExtraLimit` adds to EXPLAIN's statement.
    assert!(
        select_limit_plan.first().and_then(|row| row.first()).is_some_and(|name| name.starts_with("Limit"))
            && select_limit_plan
                .get(1)
                .and_then(|row| row.first())
                .is_some_and(|name| name.contains("PartitionUnion")),
        "sql_select_limit suppresses Go's fast-plan path: {select_limit_plan:?}"
    );
    session.run("SET @@sql_select_limit = DEFAULT").unwrap();
    session
        .run("SET @@tidb_opt_fix_control = '52592:ON'")
        .unwrap();
    let fix_control_plan = row_text(
        session
            .run("EXPLAIN SELECT pk, id FROM usage_global_index USE INDEX (idx_id) WHERE id = 1"),
    );
    assert!(
        fix_control_plan
            .first()
            .and_then(|row| row.first())
            .is_some_and(|name| name.starts_with("PartitionUnion")),
        "FIX_52592 suppresses Go's fast-plan path: {fix_control_plan:?}"
    );
    session.run("SET @@tidb_opt_fix_control = DEFAULT").unwrap();
    let batch_plan = row_text(
        session
            .run("EXPLAIN SELECT pk, id FROM usage_global_index IGNORE INDEX (PRIMARY) WHERE id IN (1, 3, 5, 9)"),
    );
    assert!(
        batch_plan
            .first()
            .and_then(|row| row.first())
            .is_some_and(|name| name.starts_with("Batch_Point_Get")),
        "a static unique global-index IN predicate should use Batch_Point_Get: {batch_plan:?}"
    );
    assert!(
        batch_plan.iter().any(|row| row
            .get(3)
            .is_some_and(|objects| objects.contains("index:idx_id"))),
        "global-index batch point read must use idx_id: {batch_plan:?}"
    );
    assert_eq!(
        row_text(session.run(
            "SELECT pk, id FROM usage_global_index IGNORE INDEX (PRIMARY) WHERE id IN (1, 3, 5, 9)",
        )),
        [["1", "1"], ["3", "3"], ["5", "5"], ["9", "9"]]
    );

    session
        .run("PREPARE global_point FROM 'SELECT pk, id FROM usage_global_index USE INDEX (idx_id) WHERE id = 1'")
        .unwrap();
    for _ in 0..2 {
        assert_eq!(row_text(session.run("EXECUTE global_point")), [["1", "1"]]);
    }
    session.run("DEALLOCATE PREPARE global_point").unwrap();
    session
        .run("PREPARE global_batch FROM 'SELECT pk, id FROM usage_global_index IGNORE INDEX (PRIMARY) WHERE id IN (1, 3, 5, 9)'")
        .unwrap();
    for _ in 0..2 {
        assert_eq!(
            row_text(session.run("EXECUTE global_batch")),
            [["1", "1"], ["3", "3"], ["5", "5"], ["9", "9"]]
        );
    }
    session.run("DEALLOCATE PREPARE global_batch").unwrap();

    drop(session);
    collector.close();

    let usage = collector.get_index_usage(table_id, index_id);
    assert_eq!(
        usage.query_total, 6,
        "plan={plan:?}; batch_plan={batch_plan:?}; usage={usage:?}"
    );
    assert_eq!(usage.row_access_total, 15);
}

/// Pinned Go routes `TIDB_STATEMENTS_STATS` through the ordinary cumulative
/// statement-summary reader, including the full session query path used by
/// workload-repository sampling.
#[test]
fn tidb_statements_stats_reads_the_global_cumulative_summary() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    let sql = "SELECT 101112 + 131415 AS observation_cumulative";
    let (_, digest) = normalize_statement_digest(sql);
    session.run(sql).unwrap();
    session.run(sql).unwrap();
    let (_, rows) = query_text(
        &mut session,
        &format!("SELECT STMT_TYPE, SCHEMA_NAME, DIGEST_TEXT, EXEC_COUNT, RESULT_ROWS FROM information_schema.TIDB_STATEMENTS_STATS WHERE DIGEST='{digest}'"),
    );
    assert!(
        rows.iter().any(|row| row
            == &[
                "Select",
                "test",
                "select ? + ? as `observation_cumulative`",
                "2",
                "2"
            ]),
        "{rows:?}"
    );
}

/// Pinned Go exposes the `pkg/errno` instance counters, lets a user read only
/// their own per-user rows without PROCESS, and clears all three scopes with
/// `FLUSH CLIENT_ERRORS_SUMMARY`.
#[test]
fn client_errors_summary_uses_the_shared_counters_and_process_rules() {
    use tidb_errno::infoschema::{flush_stats, increment_error, increment_warning};

    flush_stats();
    increment_error(1064, "alice", "host-a");
    increment_warning(1064, "alice", "host-a");
    increment_error(1146, "bob", "host-b");

    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("alice", "host-a", "alice", "%"));
    assert!(session
        .run("SELECT * FROM information_schema.CLIENT_ERRORS_SUMMARY_GLOBAL")
        .is_err());
    assert!(session
        .run("SELECT * FROM information_schema.CLIENT_ERRORS_SUMMARY_BY_HOST")
        .is_err());

    let (_, rows) = query_text(
        &mut session,
        "SELECT USER, ERROR_NUMBER, ERROR_COUNT, WARNING_COUNT, FIRST_SEEN, LAST_SEEN \
         FROM information_schema.CLIENT_ERRORS_SUMMARY_BY_USER ORDER BY USER, ERROR_NUMBER",
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(&rows[0][..4], ["alice", "1064", "1", "1"]);
    assert_ne!(rows[0][4], "<nil>");
    assert_ne!(rows[0][5], "<nil>");

    session.set_process_privilege(true);
    let (_, rows) = query_text(
        &mut session,
        "SELECT ERROR_NUMBER, ERROR_COUNT, WARNING_COUNT \
         FROM information_schema.CLIENT_ERRORS_SUMMARY_GLOBAL ORDER BY ERROR_NUMBER",
    );
    assert_eq!(rows, [["1064", "1", "1"], ["1146", "1", "0"]]);

    // Go `buildFlush` needs RELOAD for every FLUSH, which alice lacks; the
    // counters are the server's, so another session flushes them.
    let denied = session.run("FLUSH CLIENT_ERRORS_SUMMARY").unwrap_err().to_mysql_error();
    assert_eq!(denied.code, 1227, "{denied:?}");
    Session::new().run("FLUSH CLIENT_ERRORS_SUMMARY").unwrap();
    let (_, rows) = query_text(
        &mut session,
        "SELECT * FROM information_schema.CLIENT_ERRORS_SUMMARY_GLOBAL",
    );
    assert!(rows.is_empty());
}

#[test]
fn transaction_observation_batch_summary_completion_visibility_and_physical_identity() {
    let recorder = std::sync::Arc::new(tidb_txninfo::TransactionHistoryRecorder::new(
        32,
        std::time::Duration::ZERO,
    ));
    let registry =
        process::ProcessRegistry::with_transaction_history(std::sync::Arc::clone(&recorder));
    let mut session = Session::new();
    let guard = registry.register(501, "alice".into(), "localhost".into(), "test".into(), None);
    session.attach_process(501, guard);
    for terminal in ["COMMIT", "ROLLBACK"] {
        session.run("BEGIN").unwrap();
        session.run("SELECT 11").unwrap();
        session.run(terminal).unwrap();
        let digests: Vec<String> = ["BEGIN", "SELECT 11", terminal]
            .iter()
            .map(|sql| crate::normalize_statement_digest(sql).1.to_string())
            .collect();
        let rows = row_text(
            session.run("SELECT DIGEST, ALL_SQL_DIGESTS FROM information_schema.TRX_SUMMARY"),
        );
        assert!(
            rows.iter()
                .any(|r| r[1] == serde_json::to_string(&digests).unwrap()),
            "{rows:?}"
        );
    }
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("alice", "localhost", "alice", "%"));
    assert!(row_text(session.run("SELECT * FROM information_schema.TRX_SUMMARY")).is_empty());
    session.set_process_privilege(true);
    assert!(!row_text(session.run("SELECT * FROM information_schema.TRX_SUMMARY")).is_empty());

    let guard = registry.register(502, "bob".into(), "localhost".into(), "test".into(), None);
    let observer = guard.transaction_observer();
    observer.use_external_owner();
    registry.statement_started(502, "SELECT 123", "");
    registry.transaction_started(502, 5); // catalog timestamp must be ignored
    assert!(registry
        .transaction_snapshot()
        .iter()
        .all(|t| t.session_id != 502));
    let actual = (chrono::Utc::now().timestamp_millis() as u64 - 10) << 18;
    observer.activated(actual);
    observer.activated(actual + (1 << 18)); // later read timestamps do not replace StartTS
    assert_eq!(
        registry
            .transaction_snapshot()
            .iter()
            .find(|t| t.session_id == 502)
            .unwrap()
            .start_ts,
        actual
    );
    registry.transaction_finished(502); // catalog completion must not retire storage
    assert!(registry
        .transaction_snapshot()
        .iter()
        .any(|t| t.session_id == 502));
    observer.finished();
    assert!(registry
        .transaction_snapshot()
        .iter()
        .all(|t| t.session_id != 502));
    let rows = recorder.rows();
    observer.finished();
    assert_eq!(recorder.rows(), rows);
    let internal = registry.register_internal(503, "mysql".into());
    assert!(registry.snapshot().iter().all(|row| row.id != 503));
    internal.registry().statement_started(503, "SELECT 234", "");
    internal.registry().transaction_started(503, actual);
    drop(internal);
    assert!(recorder
        .rows()
        .iter()
        .any(|row| row[1].sql_string().unwrap().contains(
            &crate::normalize_statement_digest("SELECT 234")
                .1
                .to_string()
        )));
}

/// Go `skipExtractor`: the memory table keeps every predicate, so the
/// filter stays a Selection above the scan instead of the extractor's
/// `table_schema:[...]`.
#[test]
fn skip_extractor_keeps_the_predicates_above_the_memory_table() {
    let mut session = Session::new();
    let sql = "explain select table_name from information_schema.tables where table_schema = 'test'";
    // Go master c4994b2578d keeps the extracted name predicate as a
    // Selection for its collation recheck; the extractor still claims it.
    let extracted = row_text(session.run(sql));
    assert!(
        extracted.iter().any(|row| row[0].contains("MemTableScan") && row[4] == "table_schema:[\"test\"]"),
        "{extracted:?}"
    );
    let _guard = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/planner/core/operator/logicalop/skipExtractor",
        "return(true)",
    );
    let skipped = row_text(session.run(sql));
    assert!(skipped.iter().any(|row| row[0].contains("Selection")), "{skipped:?}");
    assert!(
        skipped.iter().any(|row| row[0].contains("MemTableScan") && row[4].is_empty()),
        "{skipped:?}"
    );
}

/// Go's `buildDataSource` makes a virtual table a `LogicalMemTable` in every
/// scope, so a stored table filtered by a subquery over
/// `information_schema` reads the memory table there too, and the memory
/// table's id is Go's own (`tableIDMap`), the same in every catalog view.
#[test]
fn a_subquery_over_information_schema_reads_the_memory_table() {
    let mut session = Session::new();
    session
        .run("create table t (a bigint primary key)")
        .unwrap();
    session
        .run("insert into t values (4611686018427387907), (5)")
        .unwrap();
    let sql = "select a from t where a in (select tidb_table_id from \
               information_schema.tables where table_schema = 'INFORMATION_SCHEMA' \
               and table_name = 'TABLES')";
    assert_eq!(row_text(session.run(sql)), [["4611686018427387907"]]);
    let plan = row_text(session.run(&format!("explain {sql}")));
    assert!(
        plan.iter()
            .any(|row| row[0].contains("MemTableScan") && row[3] == "table:TABLES"),
        "{plan:?}"
    );
}

/// An uncorrelated scalar subquery runs while its statement is still being
/// planned (Go `EvalSubqueryFirstRow`), and a memory table it scans is read
/// right then: the planned constant is the table's row, not the NULL a
/// schema-only planning image answers.
#[test]
fn a_scalar_subquery_over_information_schema_reads_rows_during_planning() {
    let mut session = Session::new();
    session
        .run("create table t (a bigint primary key)")
        .unwrap();
    session.run("create table u (id bigint)").unwrap();
    let id = row_text(session.run(
        "select tidb_table_id from information_schema.tables \
         where table_schema = 'test' and table_name = 't'",
    ))[0][0]
        .clone();
    session
        .run(&format!("insert into u values ({id}), (0)"))
        .unwrap();
    let subquery = "(select tidb_table_id from information_schema.tables \
                    where table_schema = 'test' and table_name = 't')";
    assert_eq!(
        row_text(session.run(&format!("select {subquery}"))),
        [[id.as_str()]]
    );
    assert_eq!(
        row_text(session.run(&format!("select id from u where id = {subquery}"))),
        [[id.as_str()]]
    );
    assert_eq!(
        row_text(session.run(
            "select table_name from information_schema.tables where tidb_table_id = \
             (select max(tidb_table_id) from information_schema.tables \
             where table_schema = 'test')"
        )),
        [["u"]]
    );
}

/// Go `TestMetricTableData`: a metric table's rows are Prometheus's samples,
/// once per quantile the statement names (the table's own when it names
/// none), with the time on the node's clock.
#[test]
fn a_metric_table_reads_prometheus_once_per_quantile_like_go() {
    use chrono::TimeZone;
    use tidb_executor::metrics_reader::{mock, SampleStream};
    let naive = chrono::NaiveDateTime::parse_from_str("2019-12-23 20:11:35", "%Y-%m-%d %H:%M:%S").unwrap();
    let tt = chrono::Local.from_local_datetime(&naive).unwrap();
    let _prom_data =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/mockMetricsPromData", "return");
    mock::set_metrics_prom_data(Some(vec![SampleStream {
        metric: [("instance".to_owned(), "127.0.0.1:10080".to_owned())].into(),
        values: vec![(tt.timestamp_millis(), 0.1)],
    }]));
    let mut session = Session::new();
    session.run("use metrics_schema").unwrap();
    let mut query = |sql: &str| {
        row_text(session.run(sql)).into_iter().map(|row| row.join(" ")).collect::<Vec<_>>()
    };
    assert_eq!(
        query("select time,instance,quantile,value from tidb_query_duration;"),
        ["2019-12-23 20:11:35.000000 127.0.0.1:10080 0.9 0.1"]
    );
    assert_eq!(
        query("select time,instance,quantile,value from tidb_query_duration where quantile in (0.85, 0.95);"),
        [
            "2019-12-23 20:11:35.000000 127.0.0.1:10080 0.85 0.1",
            "2019-12-23 20:11:35.000000 127.0.0.1:10080 0.95 0.1",
        ]
    );
    assert_eq!(
        query("select time,instance,quantile,value from tidb_query_duration where quantile=0.5"),
        ["2019-12-23 20:11:35.000000 127.0.0.1:10080 0.5 0.1"]
    );
    // A table without a quantile has no quantile column; a label the series
    // lacks is the statement's condition on it.
    assert_eq!(
        query("select * from up where job='tidb'"),
        ["2019-12-23 20:11:35.000000 127.0.0.1:10080 tidb 0.1"]
    );
    assert_eq!(query("select value, instance from up where job='tidb'"), ["0.1 127.0.0.1:10080"]);
    // Go's `mockMetricsTableData`: the named table's rows as they are.
    let _table_data =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/mockMetricsTableData", "return");
    mock::set_metrics_table_data(Some(
        [(
            "up".to_owned(),
            vec![vec![
                tidb_datatype::Datum::Null,
                tidb_datatype::Datum::Bytes(b"a".to_vec()),
                tidb_datatype::Datum::Bytes(b"b".to_vec()),
                tidb_datatype::Datum::Real(1.0),
            ]],
        )]
        .into(),
    ));
    assert_eq!(query("select * from up"), ["NULL a b 1"]);
    assert_eq!(query("select count(*) from tidb_qps"), ["1"]);
    mock::set_metrics_table_data(None);
    mock::set_metrics_prom_data(None);
}

/// A metric table's scan through the node's `InfoSyncer`: PD's
/// `metric-storage` is the Prometheus the range query is posted to, with the
/// table's PromQL, the scan's time range and `tidb_metric_query_step`.
#[test]
fn a_metric_table_queries_the_prometheus_pd_names_like_go() {
    use std::io::{Read, Write};
    use tidb_domain_infosync::prometheus_addr::{init_prometheus_addr, PrometheusEtcd};
    fn serve(responses: Vec<String>) -> (String, std::thread::JoinHandle<Vec<String>>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = std::thread::spawn(move || {
            let mut requests = Vec::new();
            for body in responses {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = Vec::new();
                let mut buffer = [0_u8; 4096];
                loop {
                    let read = stream.read(&mut buffer).unwrap();
                    request.extend_from_slice(&buffer[..read]);
                    let text = String::from_utf8_lossy(&request).into_owned();
                    let Some((head, sent)) = text.split_once("\r\n\r\n") else { continue };
                    let length = head
                        .lines()
                        .find_map(|line| line.to_ascii_lowercase().strip_prefix("content-length: ").map(str::to_owned))
                        .map_or(0, |length| length.parse::<usize>().unwrap());
                    if sent.len() >= length {
                        requests.push(format!("{} {sent}", head.lines().next().unwrap()));
                        break;
                    }
                }
                write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())
                    .unwrap();
            }
            requests
        });
        (address, server)
    }
    struct Etcd(String);
    impl PrometheusEtcd for Etcd {
        fn endpoints(&self) -> Vec<String> {
            vec![self.0.clone()]
        }
        fn get(&self, _: &str, _: std::time::Duration) -> Result<Option<Vec<u8>>, String> {
            Ok(None)
        }
    }
    let (prometheus, prometheus_server) = serve(vec![
        r#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"instance":"10.0.1.1:4000","job":"tidb"},"values":[[1577103095.5,"1"],[1577103155,"NaN"]]}]}}"#.to_owned(),
        r#"{"status":"error","errorType":"bad_data","error":"parse error"}"#.to_owned(),
    ]);
    let (pd, pd_server) = serve(vec![format!(r#"{{"pd-server":{{"metric-storage":"http://{prometheus}"}}}}"#)]);
    let mut session = Session::new();
    // The session's domain installs its own store's etcd client, none here.
    session.run("set @@time_zone='+00:00'").unwrap();
    init_prometheus_addr(Some(Arc::new(Etcd(pd))), &Default::default());
    session.run("set @@tidb_metric_query_step=30").unwrap();
    let sql = "select instance, job, value, time is not null from metrics_schema.up \
               where time >= '2019-12-23 12:00:00' and time <= '2019-12-23 12:30:00' and job = 'tidb'";
    assert_eq!(
        row_text(session.run(sql)),
        [["10.0.1.1:4000", "tidb", "1", "1"], ["10.0.1.1:4000", "tidb", "NULL", "1"]]
    );
    // Prometheus's own error is the statement's, after `queryMetric`'s tries
    // (the fake answers once; the other four find its listener closed).
    let error = session.run(sql).unwrap_err().to_mysql_error();
    assert_eq!(error.code, 1105);
    assert!(error.message.starts_with("query metric error"), "{}", error.message);
    assert_eq!(pd_server.join().unwrap(), ["GET /pd/api/v1/config HTTP/1.1 "]);
    let requests = prometheus_server.join().unwrap();
    assert_eq!(
        requests[0],
        "POST /api/v1/query_range HTTP/1.1 end=1577104200&query=up%7Bjob%3D%22tidb%22%7D&start=1577102400&step=30"
    );
    assert_eq!(requests[1], requests[0]);
}

/// `metrics_schema` tables are Go's `genColumnInfos` + `buildTableMeta`
/// objects: they describe, show and list like any table (captured from Go),
/// and a scan still fails for want of the metric storage.
#[test]
fn metrics_schema_tables_describe_and_show_like_go() {
    let mut session = Session::new();
    let desc = row_text(session.run("DESC metrics_schema.tidb_query_duration"))
        .into_iter()
        .map(|row| row[..5].join(" "))
        .collect::<Vec<_>>();
    assert_eq!(
        desc,
        [
            "time datetime YES  CURRENT_TIMESTAMP",
            "instance varchar(512) YES  NULL",
            "sql_type varchar(512) YES  NULL",
            "quantile double YES  0.9",
            "value double YES  NULL",
        ]
    );
    let shown = row_text(session.run("SHOW CREATE TABLE metrics_schema.tidb_qps"));
    assert_eq!(
        shown[0][1],
        "CREATE TABLE `tidb_qps` (\n  `time` datetime DEFAULT CURRENT_TIMESTAMP,\n  `instance` varchar(512) DEFAULT NULL,\n  `type` varchar(512) DEFAULT NULL,\n  `result` varchar(512) DEFAULT NULL,\n  `value` double DEFAULT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin COMMENT='TiDB query processing numbers per second'"
    );
    let full = row_text(session.run("SHOW FULL TABLES FROM metrics_schema LIKE 'tidb_qps'"));
    assert_eq!(full, [["tidb_qps", "SYSTEM VIEW"]]);
    // Go master c4994b2578d rechecks the extracted name under the column's
    // utf8mb4_bin collation, where `METRICS_SCHEMA` is not `metrics_schema`
    // (gorun-master: 0 and 642).
    let counted = row_text(session.run(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'metrics_schema'",
    ));
    assert_eq!(counted, [["0"]]);
    let counted = row_text(session.run(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'METRICS_SCHEMA'",
    ));
    assert_eq!(counted, [["642"]]);
    let error = session
        .run("SELECT * FROM metrics_schema.tidb_qps")
        .unwrap_err();
    assert!(error.to_string().contains("pd unavailable"), "{error}");
    // Go builds metric tables with `buildTableMeta` (`DOUBLE` decimal 0, no
    // binary flag on `DATETIME`), so `value` reports scale 0, captured from
    // the oracle.
    let columns = row_text(session.run(
        "SELECT column_name, numeric_precision, numeric_scale, datetime_precision, column_type \
         FROM information_schema.columns WHERE table_schema = 'METRICS_SCHEMA' AND table_name = 'up' \
         ORDER BY column_name",
    ));
    assert_eq!(
        columns,
        [
            ["instance", "NULL", "NULL", "NULL", "varchar(512)"],
            ["job", "NULL", "NULL", "NULL", "varchar(512)"],
            ["time", "NULL", "NULL", "0", "datetime"],
            ["value", "22", "0", "NULL", "double"],
        ]
    );
}

/// Go lists a view and a sequence in `information_schema.partitions` as
/// unpartitioned tables (all partition cells NULL, a CREATE_TIME), a
/// partition definition's MAX_DATA_LENGTH and DATA_FREE are 0 rather than
/// NULL, a view's COLUMNS rows carry no charset or collation, and the default
/// resource group has no background task types (Go master 32438d055a8).
/// Captured from the oracle.
#[test]
fn partitions_views_and_default_group_follow_go() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE pt (a INT, b VARCHAR(5)) PARTITION BY HASH(a) PARTITIONS 2")
        .unwrap();
    session.run("CREATE VIEW pv AS SELECT b FROM pt").unwrap();
    session.run("CREATE SEQUENCE ps").unwrap();
    let rows = row_text(session.run(
        "SELECT table_name, partition_name, max_data_length, data_free, create_time IS NULL \
         FROM information_schema.partitions WHERE table_schema = 'test' ORDER BY 1, 2",
    ));
    assert_eq!(
        rows,
        [
            ["ps", "NULL", "NULL", "NULL", "0"],
            ["pt", "p0", "0", "0", "0"],
            ["pt", "p1", "0", "0", "0"],
            ["pv", "NULL", "NULL", "NULL", "0"],
        ]
    );
    let view_columns = row_text(session.run(
        "SELECT character_set_name, collation_name FROM information_schema.columns \
         WHERE table_schema = 'test' AND table_name = 'pv'",
    ));
    assert_eq!(view_columns, [["NULL", "NULL"]]);
    let group =
        row_text(session.run(
            "SELECT background FROM information_schema.resource_groups WHERE name = 'default'",
        ));
    assert_eq!(group, [["NULL"]]);
}

/// SHOW forms whose output Go defines and this tier lacked, captured from the
/// oracle: the default resource group's DDL, `SHOW INDEX` over a view, the
/// `Target|Placement|Scheduling_State` header, `SHOW EXTENDED COLUMNS`, the
/// DDL/binding status rows and the `SHOW TABLE STATUS` row of a sequence.
#[test]
fn show_forms_follow_go() {
    let mut session = Session::new();
    let created = row_text(session.run("SHOW CREATE RESOURCE GROUP `default`"));
    assert_eq!(created[0][0], "default");
    assert_eq!(
        created[0][1],
        "CREATE RESOURCE GROUP `default` RU_PER_SEC=2147483647, PRIORITY=MEDIUM, \
         BURSTABLE(UNLIMITED)"
    );
    assert_eq!(
        session
            .run("SHOW CREATE RESOURCE GROUP nosuch")
            .unwrap_err()
            .to_mysql_error()
            .code,
        8249
    );
    session.run("CREATE TABLE sh (a INT, b INT)").unwrap();
    session.run("CREATE VIEW shv AS SELECT a FROM sh").unwrap();
    session.run("CREATE SEQUENCE shs").unwrap();
    assert!(row_text(session.run("SHOW INDEX FROM shv")).is_empty());
    assert!(row_text(session.run("SHOW INDEX FROM shs")).is_empty());
    match session.run("SHOW PLACEMENT").unwrap() {
        StmtResult::Rows(_) => {}
        other => panic!("{other:?}"),
    }
    let extended = row_text(session.run("SHOW EXTENDED COLUMNS FROM sh"));
    assert_eq!(extended.len(), 2);
    let table_status = row_text(session.run("SHOW TABLE STATUS LIKE 'shs'"));
    assert_eq!(table_status[0][4], "1");
}

/// Go parses a `GROUPS` window frame and the planner refuses it with 1235
/// (`checkOriginWindowSpec`), before any other frame check.
#[test]
fn groups_window_frames_are_refused_like_go() {
    let mut session = Session::new();
    session.run("CREATE TABLE wg (a INT)").unwrap();
    for sql in [
        "SELECT SUM(a) OVER (ORDER BY a GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM wg",
        "SELECT SUM(a) OVER (ORDER BY a GROUPS BETWEEN CURRENT ROW AND 1 PRECEDING) FROM wg",
        "SELECT SUM(a) OVER w FROM wg WINDOW w AS (ORDER BY a GROUPS 1 PRECEDING)",
    ] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(error.code, 1235, "{sql}");
        assert!(
            error.message.contains("'GROUPS'"),
            "{sql}: {}",
            error.message
        );
    }
}

/// Variable validations Go raises from `Validation`/`SetSession` hooks,
/// captured from the oracle: every charset variable (the filesystem one
/// too) is the plain `Unknown charset <name>` (1105) or, empty, 1231 naming
/// `NULL`; `mpp_version` prints its value bare; the pipelined-DML policy
/// admits `standard`, `conservative` and a well-formed `custom{...}`.
#[test]
fn variable_validations_follow_go() {
    let mut session = Session::new();
    for variable in [
        "character_set_client",
        "character_set_connection",
        "character_set_database",
        "character_set_filesystem",
        "character_set_server",
    ] {
        let unknown = session
            .run(&format!("SET @@session.{variable} = 'zzz'"))
            .unwrap_err()
            .to_mysql_error();
        assert_eq!(
            (unknown.code, unknown.message.as_str()),
            (1105, "Unknown charset zzz"),
            "{variable}"
        );
        let empty = session
            .run(&format!("SET @@session.{variable} = ''"))
            .unwrap_err()
            .to_mysql_error();
        assert_eq!(
            (empty.code, empty.message),
            (
                1231,
                format!("Variable '{variable}' can't be set to the value of 'NULL'")
            ),
            "{variable}"
        );
    }
    let mpp = session
        .run("SET @@session.mpp_version = 'zzz'")
        .unwrap_err()
        .to_mysql_error();
    assert!(
        mpp.message
            .starts_with("incorrect value: zzz. mpp_version options"),
        "{}",
        mpp.message
    );
    for good in [
        "standard",
        "Conservative",
        "custom{concurrency=4, resolve_concurrency:8, write_throttle_ratio=0.5}",
    ] {
        session
            .run(&format!(
                "SET @@session.tidb_pipelined_dml_resource_policy = '{good}'"
            ))
            .unwrap();
    }
    for bad in [
        "zzz",
        "",
        "custom",
        "custom{}",
        "custom{concurrency=0}",
        "custom{concurrency=8193}",
        "custom{write_throttle_ratio=1}",
        "custom{unknown=1}",
        "custom{concurrency=1,}",
    ] {
        let error = session
            .run(&format!(
                "SET @@session.tidb_pipelined_dml_resource_policy = '{bad}'"
            ))
            .unwrap_err()
            .to_mysql_error();
        assert_eq!(error.code, 1231, "{bad}");
    }
}

/// Administrative statements Go answers with a fixed error or header,
/// captured from the oracle.
#[test]
fn admin_statement_answers_follow_go() {
    let mut session = Session::new();
    for (sql, code, message) in [
        ("RESTART", 8108, "Unsupported type *ast.RestartStmt"),
        ("HELP 'x'", 8108, "Unsupported type *ast.HelpStmt"),
        ("CREATE STATISTICS s1 (cardinality) ON aq0(a,b)", 8108, "Unsupported type *ast.CreateStatisticsStmt"),
        ("DROP STATISTICS s1", 8108, "Unsupported type *ast.DropStatisticsStmt"),
        ("GRANT PROXY ON 'a'@'%' TO 'b'@'%'", 8108, "Unsupported type *ast.GrantProxyStmt"),
        (
            "ADMIN RELOAD STATS_EXTENDED",
            1105,
            "Extended statistics feature has been removed",
        ),
        (
            "ADMIN PLUGINS ENABLE nosuch",
            1105,
            "plugin 'nosuch' not found",
        ),
    ] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(
            (error.code, error.message.as_str()),
            (code, message),
            "{sql}"
        );
    }
    // Go `SimpleExec` ignores a BINLOG statement.
    session.run("BINLOG 'AAAA'").unwrap();
    session.run("CREATE TABLE aq1 (a INT)").unwrap();
    // Both spellings build Go's one `ShowNextRowID` plan:
    // `test|aq1|_tidb_rowid|1|_TIDB_ROWID`.
    assert_eq!(
        row_text(session.run("ADMIN SHOW aq1 NEXT_ROW_ID")),
        vec![vec!["test", "aq1", "_tidb_rowid", "1", "_TIDB_ROWID"]]
    );
    assert_eq!(
        row_text(session.run("ADMIN SHOW aq1 NEXT_ROW_ID")),
        row_text(session.run("SHOW TABLE aq1 NEXT_ROW_ID"))
    );
    let checksum = session.run("ADMIN CHECKSUM TABLE aq1").unwrap();
    match checksum {
        StmtResult::Rows(rows) => assert_eq!(rows.len(), 1),
        other => panic!("{other:?}"),
    }
    let queries = row_text(session.run("ADMIN SHOW DDL JOB QUERIES LIMIT 1"));
    assert_eq!(queries.len(), 1);
    assert_eq!(queries[0][1], "CREATE TABLE aq1 (a INT)");
}

/// `@@tidb_slow_log_rules` accepts and normalizes Go's rule syntax, and
/// `@@tidb_last_ddl_info` reports the last DDL job's query and sequence
/// number. Captured from the oracle.
#[test]
fn slow_log_rules_and_last_ddl_info_follow_go() {
    let mut session = Session::new();
    session
        .run("SET @@session.tidb_slow_log_rules = 'Query_Time: 1.5 , succ:true; db:\\'test\\''")
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT @@session.tidb_slow_log_rules")),
        [["query_time:1.5,succ:true;db:test"]]
    );
    session
        .run("SET @@global.tidb_slow_log_rules = 'query_time:1000000'")
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT @@global.tidb_slow_log_rules")),
        [["query_time:1e+06"]]
    );
    for (value, message) in [
        ("zzz", "invalid slow log rule format:zzz"),
        ("conn_id:5", "do not allow ConnID value:5"),
        (
            "nosuch:1",
            "invalid slow log format, value:1, err:unknown slow log field name:nosuch",
        ),
    ] {
        let error = session
            .run(&format!("SET @@session.tidb_slow_log_rules = '{value}'"))
            .unwrap_err()
            .to_mysql_error();
        assert_eq!(
            (error.code, error.message.as_str()),
            (1105, message),
            "{value}"
        );
    }

    assert_eq!(
        row_text(session.run("SELECT @@tidb_last_ddl_info")),
        [[r#"{"query":"","seq_num":0}"#]]
    );
    session.run("CREATE TABLE ldi (a INT)").unwrap();
    let info = row_text(session.run("SELECT @@tidb_last_ddl_info"));
    assert!(
        info[0][0].starts_with(r#"{"query":"CREATE TABLE ldi (a INT)","seq_num":"#),
        "{info:?}"
    );
}

/// `TRACE` runs its statement and reports the spans its run recorded in Go's
/// three formats.
#[test]
fn trace_reports_go_spans() {
    let mut session = Session::new();
    let rows = row_text(session.run("TRACE SELECT 1"));
    let operations = rows
        .iter()
        .map(|row| row[0].trim_end().to_owned())
        .collect::<Vec<_>>();
    // Go drains the record set under the trace span after `ExecuteStmt`
    // returns (oracle: `TRACE SELECT 1`), which is what a store session
    // does; the in-process tier drains inside `session.runStmt`.
    let expected: &[&str] = &[
        "trace",
        "  ├─session.ExecuteStmt",
        "  │ ├─executor.Compile",
        "  │ │ ├─planner.Preprocess",
        "  │ │ └─planner.Optimize",
        "  │ └─session.runStmt",
        "  ├─*executor.ProjectionExec.Next",
        "  │ └─*executor.TableDualExec.Next",
        "  └─*executor.ProjectionExec.Next",
        "    └─*executor.TableDualExec.Next",
    ];
    assert_eq!(operations, expected);
    let log = row_text(session.run("TRACE FORMAT = 'log' SELECT 1"));
    assert_eq!(log[0][1], "--- start span trace ----");
    assert!(
        log.iter()
            .any(|row| row[1] == "execute done, ReturnRow: 1, ModifyRow: 0"),
        "{log:?}"
    );
    let json = row_text(session.run("TRACE FORMAT = 'json' SELECT 1"));
    assert!(json[0][0].starts_with(r#"[{"ID":{"Trace":""#), "{json:?}");
    let error = session
        .run("TRACE FORMAT = 'nosuch' SELECT 1")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(
        error.message,
        "trace format should be one of 'row', 'log' or 'json'"
    );
}

/// Go's `TABLES` reader walks the statement's InfoSchema
/// (`GetSnapshotInfoSchema(TxnCtx.StartTS)`) and refreshes
/// `TableRowStatsCache` for exactly those physical IDs, so inside a
/// transaction a table a peer dropped after the transaction began is still
/// listed and still sized. Captured from Go (`probe_is_txn.py`): `('t', 100,
/// 1600)` both before and after the peer's `DROP TABLE`, for two BIGINT
/// columns.
#[test]
fn table_sizes_are_estimated_over_the_statements_pinned_schema() {
    struct RecordingProvider {
        rows: std::collections::HashMap<i64, u64>,
        requested: tidb_goruntime::sync::Mutex<Vec<Vec<i64>>>,
    }

    impl TableStorageStatsProvider for RecordingProvider {
        fn load_table_row_stats(
            &self,
            physical_ids: &[i64],
            _need_col_length: bool,
        ) -> Result<tidb_stats_handle_storage::table_size_stats::TableRowStatsSnapshot, String> {
            self.requested.lock().unwrap().push(physical_ids.to_vec());
            Ok(tidb_stats_handle_storage::table_size_stats::TableRowStatsSnapshot {
                table_rows: self.rows.clone(),
                column_lengths: Default::default(),
            })
        }
    }

    let mut session = Session::new();
    session.run("CREATE DATABASE cache_sv").unwrap();
    session
        .run("CREATE TABLE cache_sv.t (a BIGINT PRIMARY KEY, b BIGINT)")
        .unwrap();
    let table_id: i64 = scalar_text(
        &mut session,
        "SELECT tidb_table_id FROM information_schema.tables \
         WHERE table_schema = 'cache_sv' AND table_name = 't'",
    )
    .unwrap()
    .parse()
    .unwrap();
    let provider = std::sync::Arc::new(RecordingProvider {
        rows: [(table_id, 100)].into_iter().collect(),
        requested: tidb_goruntime::sync::Mutex::new(Vec::new()),
    });
    session.set_table_storage_stats_provider(provider.clone());
    let mut peer = Session::with_catalog(session.shared_catalog());

    let tables = "SELECT table_name, table_rows, data_length FROM information_schema.tables \
                  WHERE table_schema = 'cache_sv' ORDER BY table_name";
    session.run("BEGIN").unwrap();
    let pinned = vec![vec!["t".to_owned(), "100".to_owned(), "1600".to_owned()]];
    assert_eq!(row_text(session.run(tables)), pinned);
    peer.run("DROP TABLE cache_sv.t").unwrap();
    assert_eq!(row_text(session.run(tables)), pinned);
    assert!(provider
        .requested
        .lock()
        .unwrap()
        .iter()
        .all(|ids| ids.contains(&table_id)));
    session.run("COMMIT").unwrap();
    assert!(row_text(session.run(tables)).is_empty());
}

/// Go master f21129ffa32 (`executor/infoschema_mv`): a materialized view's
/// comment column is as wide as a table's, and the information_schema name
/// is matched under the column's collation (c4994b2578d).
#[test]
fn materialized_view_comment_column_matches_table_comment() {
    let mut session = Session::new();
    assert_eq!(
        row_text(session.run(
            "select table_name, column_name, column_type, character_maximum_length, character_octet_length \
             from information_schema.columns where table_schema = 'INFORMATION_SCHEMA' \
             and ((table_name = 'TABLES' and column_name = 'TABLE_COMMENT') \
             or (table_name = 'TIDB_MVIEWS' and column_name = 'MVIEW_COMMENT')) order by table_name"
        )),
        [
            ["TABLES", "TABLE_COMMENT", "varchar(2048)", "2048", "8192"],
            ["TIDB_MVIEWS", "MVIEW_COMMENT", "varchar(2048)", "2048", "8192"],
        ]
    );
}
