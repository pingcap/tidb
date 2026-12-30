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

//! Regressions exercise completed SQL, never injected statement records.
use crate::domain::resultset_source::ResultSetSource;
use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use crate::*;
use tidb_topsql_stmtstats::{global_aggregator, Collector, StatementStatsMap};

#[test]
fn observation_batch_completed_sql_reaches_summary_reader() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session.run("SELECT 918273 + 4").unwrap();
    let (_, rows) = tests_support::query_text(
        &mut session,
        "SELECT DIGEST_TEXT, EXEC_COUNT FROM information_schema.statements_summary",
    );
    assert!(
        rows.iter().any(|row| row[0].contains("select ? + ?")),
        "completed SQL missing from real summary reader: {rows:?}"
    );
}

/// The summary keeps the statement's plan facts: the indexes it read
/// (`INDEX_NAMES`, Go `StmtCtx.IndexNames`) and its plan digest.
#[test]
fn the_summary_keeps_the_plans_index_names_and_digest() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session.run("create table summary_idx (a int, b int, key kb(b))").unwrap();
    session.run("select a from summary_idx use index(kb) where b = 3").unwrap();
    let (_, rows) = tests_support::query_text(
        &mut session,
        "select index_names, plan_digest from information_schema.statements_summary \
         where digest_text like 'select `a` from `summary_idx`%'",
    );
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0][0], "summary_idx:kb", "{rows:?}");
    assert!(!rows[0][1].is_empty() && rows[0][1] != "NULL", "{rows:?}");
}

/// Go `TestStmtSummaryTable`'s `mockPlanRowCount`: the summary's plan shows
/// the failpoint's row count for every operator of the select.
#[test]
fn mock_plan_row_count_reaches_the_summary_plan() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session.run("create table mock_rows (a int, b varchar(10), key k(a))").unwrap();
    let _guard = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/planner/core/mockPlanRowCount", "return(100)");
    session.run("select * from mock_rows where a=2").unwrap();
    let (_, rows) = tests_support::query_text(
        &mut session,
        "select plan from information_schema.statements_summary where digest_text like 'select * from `mock_rows`%'",
    );
    let plan = &rows[0][0];
    let operators: Vec<&str> = plan.lines().skip(1).collect();
    assert_eq!(operators.len(), 3, "{plan}");
    for operator in operators {
        assert_eq!(operator.split('\t').nth(3).map(str::trim), Some("100"), "{plan}");
    }
}

#[derive(Default)]
struct Capture(tidb_goruntime::sync::Mutex<StatementStatsMap>);
impl Collector for Capture {
    fn collect_stmt_stats_map(&self, data: &StatementStatsMap) {
        self.0.lock().unwrap().merge(data);
    }
}

#[test]
fn observation_batch_completed_sql_reaches_topsql_aggregator() {
    use tidb_topsql_state::{disable_top_sql, enable_top_sql};
    enable_top_sql();
    let capture = Arc::new(Capture::default());
    let collector: Arc<dyn Collector> = capture.clone();
    let aggregator = global_aggregator();
    aggregator.register_collector(collector.clone());
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session.run("SELECT 765432 + 9").unwrap();
    let stats = Arc::clone(&session.statement_stats);
    assert!(!stats.finished());
    drop(session);
    assert!(stats.finished());
    aggregator.drain_and_push_stmt_stats();
    assert!(!aggregator.contains_stats(&stats));
    aggregator.unregister_collector(&collector);
    disable_top_sql();
    let (_, digest) = normalize_statement_digest("SELECT 765432 + 9");
    let data = capture.0.lock().unwrap();
    assert!(
        data.iter()
            .any(|(key, item)| key.sql_digest.as_bytes() == digest.as_bytes()
                && item.exec_count > 0
                && item.sum_duration_ns > 0),
        "real SQL never reached execution counters: {data:?}"
    );
}

fn summary_execution_count(sql: &str) -> u64 {
    let (_, digest) = normalize_statement_digest(sql);
    tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP
        .summary_map_values()
        .iter()
        .map(|record| {
            let record = record.lock().unwrap();
            if record.digest == digest.as_str() {
                record.cumulative().exec_count as u64
            } else {
                0
            }
        })
        .sum()
}

#[test]
fn observation_batch_streaming_result_publishes_once_at_close() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    let sql = "SELECT 123 AS observation_close";
    let before = summary_execution_count(sql);
    let mut result =
        crate::tests_support::execute_stmt(&mut session, sql).expect("query result expected");
    assert_eq!(summary_execution_count(sql), before);
    let source = result.source();
    let mut chunk = source.new_chunk();
    source.next_chunk(&mut chunk).unwrap();
    source.next_chunk(&mut chunk).unwrap();
    source.finish().unwrap();
    assert_eq!(
        summary_execution_count(sql),
        before,
        "executor finish precedes record-set close"
    );
    source.close().unwrap();
    source.close().unwrap();
    drop(result);
    assert_eq!(summary_execution_count(sql), before + 1);
}

#[test]
fn observation_batch_internal_sql_is_not_reported_as_a_user() {
    let mut session = Session::new();
    let sql = "SELECT 456 AS observation_internal";
    let before = summary_execution_count(sql);
    session.run(sql).unwrap();
    assert_eq!(summary_execution_count(sql), before);
}

#[test]
fn observation_batch_persistent_sql_reads_memory_and_disk_and_flushes() {
    use tidb_stmtsummary::v2::stmtsummary as persistent;
    let previous = tidb_config::config_tree::config::get_global_config();
    let previous_summary = persistent::global_stmt_summary();
    let path = std::env::temp_dir().join(format!("tidb-observation-{}.log", std::process::id()));
    let _ = std::fs::remove_file(&path);
    tidb_config::config_tree::config::update_global(|config| {
        config.instance.stmt_summary_enable_persistent = true;
        config.instance.stmt_summary_filename = path.display().to_string();
    });
    persistent::setup(&persistent::Config {
        filename: path.display().to_string(),
        ..persistent::Config::default()
    })
    .unwrap();
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    let sql = "SELECT 789 AS observation_persistent";
    let (_, digest) = normalize_statement_digest(sql);
    session.run(sql).unwrap();
    let (_, current) = tests_support::query_text(
        &mut session,
        &format!(
            "SELECT DIGEST FROM information_schema.STATEMENTS_SUMMARY WHERE DIGEST='{digest}'"
        ),
    );
    persistent::global_stmt_summary()
        .unwrap()
        .rotate(chrono::Utc::now());
    // Go persists the rotated window in a goroutine of its own.
    while !std::fs::read_to_string(&path).is_ok_and(|disk| disk.ends_with('\n') && disk.contains(digest.as_str())) {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    session.run(sql).unwrap();
    let (_, history) = tests_support::query_text(&mut session, &format!("SELECT DIGEST FROM information_schema.STATEMENTS_SUMMARY_HISTORY WHERE DIGEST='{digest}'"));
    let cumulative_error = session
        .run("SELECT * FROM information_schema.TIDB_STATEMENTS_STATS")
        .unwrap_err();
    persistent::close();
    let disk = std::fs::read_to_string(&path).unwrap();
    tidb_config::config_tree::config::store_global_config((*previous).clone());
    persistent::set_global_stmt_summary(previous_summary);
    let _ = std::fs::remove_file(path);
    assert_eq!(current.len(), 1);
    assert_eq!(
        history.len(),
        2,
        "history must combine rotated disk and active memory"
    );
    assert!(
        disk.contains(digest.as_str()),
        "shutdown must flush real SQL"
    );
    assert_eq!(cumulative_error.clone().to_mysql_error().code, 1235);
    assert!(cumulative_error
        .to_string()
        .contains("cumulative statement summary"));
}

/// Go `stmtsummary/v2/tests` `TestStmtSummarySampleRedaction`: with
/// persistence on, the in-memory sample keeps the original SQL while the
/// statement log writes it redacted (`marshalStmtRecordWithEvicted`).
#[test]
fn stmt_summary_sample_redaction() {
    use tidb_stmtsummary::v2::stmtsummary as persistent;
    let previous = tidb_config::config_tree::config::get_global_config();
    let previous_summary = persistent::global_stmt_summary();
    let dir = tempfile::tempdir().unwrap();
    let filename = dir.path().join("statements.log").display().to_string();
    persistent::set_global_stmt_summary(Some(
        persistent::new_stmt_summary(&persistent::Config {
            filename: filename.clone(),
            ..persistent::Config::default()
        })
        .unwrap(),
    ));
    tidb_config::config_tree::config::update_global(|config| {
        config.instance.stmt_summary_enable_persistent = true;
        config.instance.stmt_summary_filename = filename.clone();
    });

    let mut tk = Session::new();
    tk.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    let (_, old_mode) = tests_support::query_text(&mut tk, "select @@global.tidb_redact_log");
    tk.run("set global tidb_redact_log = ON").unwrap();
    // client-go's logs follow the same switch.
    assert!(tikv_client::redact::need_redact());
    tk.run("set tidb_enable_non_prepared_plan_cache = 0").unwrap();
    tk.run("create table sample_redaction (a varchar(64))").unwrap();
    const SQL: &str = "select * from sample_redaction where a = 'unique_secret_42'";
    const NORMALIZED_SQL: &str = "select * from `sample_redaction` where `a` = ?";
    tk.run(SQL).unwrap();
    let (_, rows) = tests_support::query_text(
        &mut tk,
        &format!(
            "select digest, query_sample_text from information_schema.statements_summary \
             where digest_text = '{NORMALIZED_SQL}'"
        ),
    );

    persistent::global_stmt_summary().unwrap().close();
    let data = std::fs::read_to_string(&filename).unwrap();
    tk.run("set global tidb_redact_log = OFF").unwrap();
    assert!(!tikv_client::redact::need_redact());
    tk.run(&format!("set global tidb_redact_log = {}", old_mode[0][0])).unwrap();
    tidb_config::config_tree::config::store_global_config((*previous).clone());
    persistent::set_global_stmt_summary(previous_summary);

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][1], SQL);
    let digest = &rows[0][0];
    let mut found = false;
    for line in data.trim().split('\n') {
        let record: serde_json::Value = serde_json::from_str(line).unwrap();
        if record["digest"] == digest.as_str() {
            found = true;
            assert_eq!(record["sample_sql"], NORMALIZED_SQL);
            assert!(!record["sample_sql"].as_str().unwrap().contains("unique_secret_42"));
        }
    }
    assert!(found, "statement sample must be written to the log");
}

/// Go `NewStmtRecord`'s sample (a Go master testkit probe, 2026-11-26):
/// persisted, a prepared execution keeps its arguments and a sensitive
/// statement its secure text in memory, whatever `tidb_redact_log` was as
/// they ran; the log writes each through the mode at write time.
#[test]
fn stmt_summary_v2_sample_keeps_arguments_and_secure_text() {
    use tidb_stmtsummary::v2::stmtsummary as persistent;
    let previous = tidb_config::config_tree::config::get_global_config();
    let previous_summary = persistent::global_stmt_summary();
    let dir = tempfile::tempdir().unwrap();
    let filename = dir.path().join("statements.log").display().to_string();
    persistent::set_global_stmt_summary(Some(
        persistent::new_stmt_summary(&persistent::Config {
            filename: filename.clone(),
            ..persistent::Config::default()
        })
        .unwrap(),
    ));
    tidb_config::config_tree::config::update_global(|config| {
        config.instance.stmt_summary_enable_persistent = true;
        config.instance.stmt_summary_filename = filename.clone();
    });

    let mut tk = Session::new();
    tk.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    tk.run("set tidb_enable_non_prepared_plan_cache = 0").unwrap();
    tk.run("create table sample_args (a varchar(64), b int)").unwrap();
    tk.run("prepare s from 'select * from sample_args where a = ? and b = ?'").unwrap();
    tk.run("set @x = 'secret3', @y = 7").unwrap();
    tk.run("set global tidb_redact_log = MARKER").unwrap();
    tk.run("execute s using @x, @y").unwrap();
    tk.run("set global tidb_redact_log = OFF").unwrap();
    tk.run("create user sample_args_u1 identified by 'pw123'").unwrap();
    let (_, rows) = tests_support::query_text(
        &mut tk,
        "select query_sample_text from information_schema.statements_summary \
         where digest_text like 'select * from `sample_args`%' \
         or query_sample_text like 'create user%sample_args_u1%' order by query_sample_text",
    );
    tk.run("set global tidb_redact_log = MARKER").unwrap();
    persistent::global_stmt_summary().unwrap().close();
    tk.run("set global tidb_redact_log = OFF").unwrap();
    let data = std::fs::read_to_string(&filename).unwrap();
    tidb_config::config_tree::config::store_global_config((*previous).clone());
    persistent::set_global_stmt_summary(previous_summary);

    const PREPARED: &str =
        "select * from sample_args where a = ? and b = ? [arguments: (\"secret3\", 7)]";
    const CREATE_USER: &str = "create user {sample_args_u1@% password = ***}";
    assert_eq!(rows, [[CREATE_USER], [PREPARED]]);
    let samples: Vec<String> = data
        .trim()
        .split('\n')
        .filter_map(|line| {
            let record: serde_json::Value = serde_json::from_str(line).unwrap();
            let sample = record["sample_sql"].as_str().unwrap().to_owned();
            sample.contains("sample_args").then_some(sample)
        })
        .collect();
    assert!(samples.contains(&format!("‹{PREPARED}›")), "{samples:?}");
    assert!(samples.contains(&format!("‹{CREATE_USER}›")), "{samples:?}");
}

/// Go `ExecStmt.getLazyStmtText`, v1's `GetOriginalSQL` sample: the sample
/// follows `tidb_redact_log` as the statement ran (a Go master testkit probe,
/// 2026-11-26: `ON` keeps the digest text, `MARKER` wraps the statement).
#[test]
fn stmt_summary_sample_follows_tidb_redact_log() {
    let mut tk = Session::new();
    tk.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    tk.run("set tidb_enable_non_prepared_plan_cache = 0").unwrap();
    tk.run("create table sample_mode (a varchar(64))").unwrap();
    tk.run("set global tidb_redact_log = ON").unwrap();
    tk.run("select * from sample_mode where a = 'secret1'").unwrap();
    tk.run("set global tidb_redact_log = MARKER").unwrap();
    tk.run("select * from sample_mode where a = 'secret2' and 1 = 1").unwrap();
    tk.run("set global tidb_redact_log = OFF").unwrap();
    let (_, rows) = tests_support::query_text(
        &mut tk,
        "select digest_text, query_sample_text from information_schema.statements_summary \
         where digest_text like 'select * from `sample_mode`%' order by digest_text",
    );
    assert_eq!(
        rows,
        [
            [
                "select * from `sample_mode` where `a` = ?",
                "select * from `sample_mode` where `a` = ?",
            ],
            [
                "select * from `sample_mode` where `a` = ? and ? = ?",
                "‹select * from sample_mode where a = 'secret2' and 1 = 1›",
            ],
        ]
    );
}

/// Go `SummaryStmt`'s `prevSQL = sessVars.PrevStmt.String()`: a COMMIT's
/// previous statement is the text `updatePrevStmt` kept, which under
/// `tidb_redact_log = ON` is the statement's digest text.
#[test]
fn stmt_summary_commit_prev_sample_follows_tidb_redact_log() {
    let mut tk = Session::new();
    tk.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    tk.run("create table prev_redaction (a varchar(64))").unwrap();
    tk.run("set global tidb_redact_log = ON").unwrap();
    tk.run("begin").unwrap();
    tk.run("insert into prev_redaction values ('prev_secret_7')").unwrap();
    tk.run("commit").unwrap();
    tk.run("set global tidb_redact_log = OFF").unwrap();
    let (_, insert) = tests_support::query_text(
        &mut tk,
        "select digest_text from information_schema.statements_summary \
         where digest_text like 'insert into `prev_redaction`%'",
    );
    let (_, commit) = tests_support::query_text(
        &mut tk,
        "select prev_sample_text from information_schema.statements_summary \
         where digest_text = 'commit' and prev_sample_text like '%prev_redaction%'",
    );
    assert_eq!(insert.len(), 1);
    assert_eq!(commit, [[insert[0][0].clone()]]);
}

#[test]
fn observation_batch_disabled_summary_clears_commit_predecessor() {
    use tidb_stmtsummary::v2::stmtsummary::{enabled, set_enabled};
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session.run("SELECT 1 AS observation_enabled").unwrap();
    assert!(session.previous_summary_statement.is_some());
    let sql = "SELECT 2 AS observation_disabled";
    let before = summary_execution_count(sql);
    let previous = enabled();
    set_enabled(false);
    let result = session.run(sql);
    let cleared = session.previous_summary_statement.is_none();
    set_enabled(previous);
    result.unwrap();
    assert!(cleared);
    assert_eq!(summary_execution_count(sql), before);
}

#[test]
fn observation_batch_reader_filters_statements_by_authenticated_user() {
    let mut root = Session::new();
    root.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    let sql = "SELECT 314159 AS observation_private";
    root.run(sql).unwrap();
    let (_, digest) = normalize_statement_digest(sql);
    let mut alice = Session::new();
    alice.set_user(tidb_parser::auth::UserIdentity::authenticated("observation_alice", "localhost", "observation_alice", "%"));
    let (_, rows) = tests_support::query_text(
        &mut alice,
        &format!(
            "SELECT DIGEST FROM information_schema.STATEMENTS_SUMMARY WHERE DIGEST='{digest}'"
        ),
    );
    assert!(
        rows.is_empty(),
        "user without PROCESS must not see root's statements"
    );
}

#[test]
fn observation_batch_prepared_execution_records_original_sql() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    let sql = "SELECT ? AS observation_prepared";
    let prepared = crate::tests_support::prepare_binary(&mut session, sql);
    let before = summary_execution_count(sql);
    crate::tests_support::execute_binary(&mut session, &prepared, &[42]);
    assert_eq!(summary_execution_count(sql), before + 1);
}

#[test]
fn observation_batch_routed_completion_waits_for_durable_outcome() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    let sql = "SET @observation_durable = 19";
    let stmt = session.parse_statement(sql).unwrap();
    let before = summary_execution_count(sql);
    session.begin_routed_statement_observation(sql, &stmt);
    session.run(sql).unwrap();
    assert_eq!(
        summary_execution_count(sql),
        before,
        "scratch SQL success is not a durable completion"
    );
    session.finish_routed_statement_observation(false, 0, None);
    session.finish_routed_statement_observation(false, 0, None);
    assert_eq!(summary_execution_count(sql), before + 1);
    let (_, digest) = normalize_statement_digest(sql);
    let (_, rows) = tests_support::query_text(
        &mut session,
        &format!(
            "SELECT SUM_ERRORS FROM information_schema.STATEMENTS_SUMMARY WHERE DIGEST='{digest}'"
        ),
    );
    assert_eq!(rows, [["1"]]);
}

#[test]
fn observation_batch_sql_execute_uses_retained_statement_digest() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    let sql = "SELECT ? AS observation_named_execute";
    session
        .run("PREPARE observation_named FROM 'SELECT ? AS observation_named_execute'")
        .unwrap();
    session.run("SET @observation_named_arg=42").unwrap();
    let before = summary_execution_count(sql);
    session
        .run("EXECUTE observation_named USING @observation_named_arg")
        .unwrap();
    session
        .run("EXECUTE observation_named USING @observation_named_arg")
        .unwrap();
    assert_eq!(summary_execution_count(sql), before + 2);
}

#[test]
fn observation_batch_persistent_instance_getters_read_live_config() {
    use tidb_config::config_tree::config::{get_global_config, store_global_config, update_global};
    let previous = get_global_config();
    // The store comes up first: with persistence on, Go's startup sets up
    // GlobalStmtSummary before the domain's sysvar-cache hooks reach it.
    let session = Session::new();
    update_global(|config| {
        config.instance.stmt_summary_enable_persistent = true;
        config.instance.stmt_summary_filename = "observation-instance.log".into();
        config.instance.stmt_summary_file_max_days = 7;
        config.instance.stmt_summary_file_max_size = 8;
        config.instance.stmt_summary_file_max_backups = 9;
    });
    let values: Vec<_> = [
        "tidb_stmt_summary_enable_persistent",
        "tidb_stmt_summary_filename",
        "tidb_stmt_summary_file_max_days",
        "tidb_stmt_summary_file_max_size",
        "tidb_stmt_summary_file_max_backups",
    ]
    .into_iter()
    .map(|name| session.vars.get_global(name))
    .collect();
    update_global(|config| config.instance.stmt_summary_enable_persistent = false);
    let fallback = session
        .vars
        .get_global("tidb_stmt_summary_enable_persistent");
    store_global_config((*previous).clone());
    assert_eq!(
        values.into_iter().map(Result::unwrap).collect::<Vec<_>>(),
        ["ON", "observation-instance.log", "7", "8", "9"]
    );
    assert_eq!(fallback.unwrap(), "OFF");
}

#[test]
fn observation_batch_dml_scratch_success_waits_for_durable_failure() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session
        .run("CREATE TABLE observation_durable_dml (id BIGINT PRIMARY KEY)")
        .unwrap();
    let sql = "INSERT INTO observation_durable_dml VALUES (11)";
    let stmt = session.parse_statement(sql).unwrap();
    let before = summary_execution_count(sql);
    session.begin_routed_statement_observation(sql, &stmt);
    session.run_parsed(stmt.clone(), sql).unwrap();
    assert_eq!(summary_execution_count(sql), before);
    session.finish_routed_statement_observation(false, 0, None);
    assert_eq!(summary_execution_count(sql), before + 1);
    let (_, digest) = normalize_statement_digest(sql);
    let (_, rows) = tests_support::query_text(&mut session, &format!("SELECT SUM_ERRORS,AVG_AFFECTED_ROWS FROM information_schema.STATEMENTS_SUMMARY WHERE DIGEST='{digest}'"));
    // Go's `StmtCtx.AffectedRows()` keeps the row counted before the commit failed.
    assert_eq!(rows, [["1", "1"]]);
}

#[test]
fn observation_batch_durable_named_execute_keeps_retained_sql() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session
        .run("CREATE TABLE observation_named_dml (id BIGINT PRIMARY KEY)")
        .unwrap();
    let sql = "INSERT INTO observation_named_dml VALUES (?)";
    session
        .run("PREPARE observation_write FROM 'INSERT INTO observation_named_dml VALUES (?)'")
        .unwrap();
    session.run("SET @observation_write_arg=19").unwrap();
    let execute_sql = "EXECUTE observation_write USING @observation_write_arg";
    let stmt = session.parse_statement(execute_sql).unwrap();
    let before = summary_execution_count(sql);
    session.begin_routed_statement_observation(execute_sql, &stmt);
    session.run(execute_sql).unwrap();
    assert_eq!(summary_execution_count(sql), before);
    session.finish_routed_statement_observation(true, 1, None);
    assert_eq!(summary_execution_count(sql), before + 1);
    let (_, digest) = normalize_statement_digest(sql);
    let (_, rows) = tests_support::query_text(&mut session, &format!("SELECT PREPARED,AVG_AFFECTED_ROWS FROM information_schema.STATEMENTS_SUMMARY WHERE DIGEST='{digest}'"));
    assert_eq!(rows, [["1", "1"]]);
}

#[test]
fn observation_batch_failed_physical_planning_is_not_an_execution() {
    use tidb_topsql_state::{disable_top_sql, enable_top_sql};
    enable_top_sql();
    let mut session = Session::new();
    let sql = "SELECT * FROM observation_missing_compile_table";
    let (_, digest) = normalize_statement_digest(sql);
    assert!(session.run(sql).is_err());
    let data = session.statement_stats.take();
    disable_top_sql();
    assert!(
        !data
            .iter()
            .any(|(key, item)| key.sql_digest.as_bytes() == digest.as_bytes()
                && item.exec_count != 0),
        "failed compilation counted as execution: {data:?}"
    );
}

#[test]
fn observation_batch_tables_and_phase_times_follow_real_statement() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session
        .run("CREATE TABLE observation_attribution_table (id INT)")
        .unwrap();
    let sql = "SELECT a.id FROM observation_attribution_table a JOIN observation_attribution_table b ON a.id=b.id";
    session.run(sql).unwrap();
    let (_, digest) = normalize_statement_digest(sql);
    let records =
        tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP.summary_map_values();
    let record = records
        .iter()
        .find(|record| record.lock().unwrap().digest == digest.as_str())
        .unwrap()
        .lock()
        .unwrap();
    let (tables, parse, compile) = (
        record.table_names.clone(),
        record.cumulative().sum_parse_latency,
        record.cumulative().sum_compile_latency,
    );
    drop(record);
    assert_eq!(tables, "test.observation_attribution_table");
    assert!(parse > std::time::Duration::ZERO);
    assert!(compile > std::time::Duration::ZERO);
}

#[test]
fn observation_batch_real_query_records_parse_and_compile_phases() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    let sql = "SELECT 901 AS observation_phase_clock";
    session.run(sql).unwrap();
    let (_, digest) = normalize_statement_digest(sql);
    let records =
        tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP.summary_map_values();
    let record = records
        .iter()
        .find(|record| record.lock().unwrap().digest == digest.as_str())
        .unwrap()
        .lock()
        .unwrap();
    let (parse, compile) = (
        record.cumulative().sum_parse_latency,
        record.cumulative().sum_compile_latency,
    );
    drop(record);
    assert!(parse > std::time::Duration::ZERO);
    assert!(compile > std::time::Duration::ZERO);
}

#[test]
fn observation_batch_prepared_cache_keeps_tables_and_one_execution_per_call() {
    use tidb_topsql_state::{disable_top_sql, enable_top_sql};
    enable_top_sql();
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session
        .run("CREATE TABLE observation_prepared_table (id INT PRIMARY KEY)")
        .unwrap();
    session
        .run("INSERT INTO observation_prepared_table VALUES (1)")
        .unwrap();
    // A range, not a point key: the retained physical SELECT is replayed.
    let sql = "SELECT id FROM observation_prepared_table WHERE id>=?";
    let prepared = crate::tests_support::prepare_binary(&mut session, sql);
    session.statement_stats.take();
    for _ in 0..2 {
        crate::tests_support::execute_binary(&mut session, &prepared, &[1]);
    }
    let cached = session.vars.found_in_plan_cache;
    let data = session.statement_stats.take();
    disable_top_sql();
    let (_, digest) = normalize_statement_digest(sql);
    let item = data
        .iter()
        .find(|(key, _)| key.sql_digest.as_bytes() == digest.as_bytes())
        .unwrap()
        .1;
    assert!(cached, "second execution must exercise retained plan path");
    assert_eq!(item.exec_count, 2);
    assert_eq!(item.duration_count, 2);
    let records =
        tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP.summary_map_values();
    let record = records
        .iter()
        .find(|record| record.lock().unwrap().digest == digest.as_str())
        .unwrap()
        .lock()
        .unwrap();
    let (tables, compile) = (
        record.table_names.clone(),
        record.cumulative().sum_compile_latency,
    );
    drop(record);
    assert_eq!(tables, "test.observation_prepared_table");
    assert!(compile > std::time::Duration::ZERO);
}

#[test]
fn observation_batch_frontend_parse_is_transferred_and_not_reused() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    let sql = "SELECT 902 AS observation_frontend_parse";
    let mut result = crate::tests_support::execute_stmt(&mut session, sql).expect("rows expected");
    result.source().close().unwrap();
    drop(result);
    let (_, digest) = normalize_statement_digest(sql);
    let records =
        tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP.summary_map_values();
    let record = records
        .iter()
        .find(|record| record.lock().unwrap().digest == digest.as_str())
        .unwrap()
        .lock()
        .unwrap();
    let parse = record.cumulative().sum_parse_latency;
    drop(record);
    assert!(parse > std::time::Duration::ZERO);
    assert!(session.pending_observation_parse.is_none());
    let prepared =
        crate::tests_support::prepare_binary(&mut session, "SELECT ? AS observation_no_parse");
    crate::tests_support::execute_binary(&mut session, &prepared, &[1]);
    let (_, digest) = normalize_statement_digest("SELECT ? AS observation_no_parse");
    let records =
        tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP.summary_map_values();
    let record = records
        .iter()
        .find(|record| record.lock().unwrap().digest == digest.as_str())
        .unwrap()
        .lock()
        .unwrap();
    let parse = record.cumulative().sum_parse_latency;
    drop(record);
    assert_eq!(parse, std::time::Duration::ZERO);
}

#[test]
fn observation_batch_prelock_breakpoint_does_not_suppress_execution_counter() {
    use tidb_topsql_state::{disable_top_sql, enable_top_sql};
    enable_top_sql();
    let mut session = Session::new();
    // Cluster pre-lock runs before the fused Session executor and consumes
    // the breakpoint; SQL observation must retain its independent boundary.
    session.begin_external_executor_breakpoint_scope(true);
    session.notify_before_executor_first_run();
    let sql = "SELECT 903 AS observation_prelock_count";
    session.run(sql).unwrap();
    session.end_external_executor_breakpoint_scope();
    let data = session.statement_stats.take();
    disable_top_sql();
    let (_, digest) = normalize_statement_digest(sql);
    let item = data
        .iter()
        .find(|(key, _)| key.sql_digest.as_bytes() == digest.as_bytes())
        .unwrap()
        .1;
    assert_eq!(item.exec_count, 1);
    assert_eq!(item.duration_count, 1);
}

#[test]
fn observation_batch_routed_prelock_failure_counts_one_execution() {
    use tidb_topsql_state::{disable_top_sql, enable_top_sql};
    enable_top_sql();
    let mut session = Session::new();
    let sql = "UPDATE observation_prelock_failure SET id=1";
    let stmt = session.parse_statement(sql).unwrap();
    session.begin_routed_statement_observation(sql, &stmt);
    session.notify_before_executor_first_run();
    session.notify_before_executor_first_run();
    session.finish_routed_statement_observation(false, 0, None);
    session.finish_routed_statement_observation(false, 0, None);
    let data = session.statement_stats.take();
    disable_top_sql();
    let (_, digest) = normalize_statement_digest(sql);
    let item = data
        .iter()
        .find(|(key, _)| key.sql_digest.as_bytes() == digest.as_bytes())
        .unwrap()
        .1;
    assert_eq!(item.exec_count, 1);
    assert_eq!(item.duration_count, 1);
}

fn observation_plan_samples(sql: &str) -> (String, String) {
    let (_, digest) = normalize_statement_digest(sql);
    let records =
        tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP.summary_map_values();
    let record = records
        .iter()
        .find(|record| record.lock().unwrap().digest == digest.as_str())
        .unwrap()
        .lock()
        .unwrap();
    (
        record.cumulative().sample_plan.clone(),
        record.cumulative().sample_binary_plan.clone(),
    )
}

#[test]
fn observation_plan_batch_encoded_plan_reaches_summary() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session
        .run("CREATE TABLE observation_encoded (id INT)")
        .unwrap();
    let sql = "SELECT id FROM observation_encoded WHERE id > 71";
    session.run(sql).unwrap();
    let (plan, _) = observation_plan_samples(sql);
    let decoded = String::from_utf8(tidb_plancodec::decode_plan(plan).unwrap()).unwrap();
    assert!(
        decoded.contains("observation_encoded"),
        "missing encoded plan: {decoded}"
    );
    assert!(
        decoded.contains("Selection"),
        "missing physical operator: {decoded}"
    );
}

#[test]
fn observation_plan_batch_binary_switch_is_live_across_sessions() {
    // Go TestBinaryPlanSwitch writes the live global through SQL.
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut session = tests_support::authenticated_session(&registry, "root", "%");
    let mut setter = tests_support::session_as(&registry, session.shared_catalog(), "root", "%");
    setter.run("SET GLOBAL tidb_generate_binary_plan=OFF").unwrap();
    let sql = "SELECT 810 AS observation_binary_disabled";
    session.run(sql).unwrap();
    let (_, disabled) = observation_plan_samples(sql);
    setter.run("SET GLOBAL tidb_generate_binary_plan=ON").unwrap();
    let sql = "SELECT 811 AS observation_binary_enabled";
    session.run(sql).unwrap();
    let (_, enabled) = observation_plan_samples(sql);
    assert!(
        disabled.is_empty(),
        "GLOBAL OFF must suppress the sample binary plan"
    );
    assert!(
        !enabled.is_empty(),
        "existing sessions must observe GLOBAL ON"
    );
}

#[test]
fn observation_plan_batch_binary_prepared_keeps_summary_plan() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session
        .run("CREATE TABLE observation_binary_prepared (id INT PRIMARY KEY)")
        .unwrap();
    let sql = "SELECT id FROM observation_binary_prepared WHERE id>=?";
    let prepared = crate::tests_support::prepare_binary(&mut session, sql);
    crate::tests_support::execute_binary(&mut session, &prepared, &[72]);
    let (encoded, binary) = observation_plan_samples(sql);
    assert!(
        !encoded.is_empty(),
        "prepared summary lost its encoded plan"
    );
    assert!(tidb_plancodec::decode_binary_plan(binary)
        .unwrap()
        .contains("observation_binary_prepared"));
    assert!(
        session
            .process_plan_info
            .lock()
            .unwrap()
            .published.brief_binary_plan
            .is_empty(),
        "binary EXECUTE process-list policy must be preserved"
    );
}

fn observation_plan_toggle(sql: &str, begin_enabled: bool, end_enabled: bool) -> StatementStatsMap {
    use tidb_topsql_state::{disable_top_sql, enable_top_sql};
    disable_top_sql();
    let mut session = Session::new();
    session
        .run("CREATE TABLE observation_toggle (id INT PRIMARY KEY)")
        .unwrap();
    session
        .run("INSERT INTO observation_toggle VALUES (1)")
        .unwrap();
    session.statement_stats.take();
    if begin_enabled {
        enable_top_sql();
    }
    let mut result = crate::tests_support::execute_stmt(&mut session, sql).expect("expected rows");
    if end_enabled {
        enable_top_sql();
    } else {
        disable_top_sql();
    }
    result.source().close().unwrap();
    drop(result);
    disable_top_sql();
    session.statement_stats.take()
}

#[test]
fn observation_plan_batch_topsql_enable_during_scan_keeps_begin() {
    let sql = "SELECT id FROM observation_toggle";
    let data = observation_plan_toggle(sql, false, true);
    let (_, digest) = normalize_statement_digest(sql);
    let item = data
        .iter()
        .find(|(key, _)| key.sql_digest.as_bytes() == digest.as_bytes())
        .expect("execution was lost when enabled after begin")
        .1;
    assert_eq!((item.exec_count, item.duration_count), (1, 1));
}

#[test]
fn observation_plan_batch_topsql_enable_during_fast_plan_keeps_finish() {
    let sql = "SELECT 812 AS observation_fast_toggle";
    let data = observation_plan_toggle(sql, false, true);
    let (_, digest) = normalize_statement_digest(sql);
    let item = data
        .iter()
        .find(|(key, _)| key.sql_digest.as_bytes() == digest.as_bytes())
        .expect("fast execution finish lost across toggle")
        .1;
    assert_eq!((item.exec_count, item.duration_count), (0, 1));
}

#[test]
fn observation_plan_batch_topsql_disabled_and_disable_mid_execution() {
    for (sql, begin_enabled, end_enabled, expected) in [
        (
            "SELECT id FROM observation_toggle",
            false,
            false,
            Some((1, 0)),
        ),
        (
            "SELECT id FROM observation_toggle WHERE id=1",
            false,
            false,
            None,
        ),
        (
            "SELECT 813 AS observation_fast_disabled",
            false,
            false,
            None,
        ),
        (
            "SELECT id FROM observation_toggle",
            true,
            false,
            Some((1, 0)),
        ),
    ] {
        let data = observation_plan_toggle(sql, begin_enabled, end_enabled);
        let (_, digest) = normalize_statement_digest(sql);
        let actual = data
            .iter()
            .find(|(key, _)| key.sql_digest.as_bytes() == digest.as_bytes())
            .map(|(_, item)| (item.exec_count, item.duration_count));
        assert_eq!(
            actual, expected,
            "{sql}, begin={begin_enabled}, end={end_enabled}"
        );
    }
}

#[test]
fn observation_plan_batch_join_cte_and_dml_keep_tree_ownership() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session
        .run("CREATE TABLE observation_tree (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session
        .run("INSERT INTO observation_tree VALUES (1,2)")
        .unwrap();
    for (sql, expected) in [
        (
            "SELECT a.id FROM observation_tree a JOIN observation_tree b ON a.v=b.v",
            "(Build)",
        ),
        (
            "WITH c AS (SELECT id FROM observation_tree) SELECT * FROM c",
            "observation_tree",
        ),
        ("UPDATE observation_tree SET v=3 WHERE id=1", "Update"),
        ("DELETE FROM observation_tree WHERE id=1", "Delete"),
        ("INSERT INTO observation_tree SELECT 4,5", "Insert"),
    ] {
        session.run(sql).unwrap();
        let (encoded, binary) = observation_plan_samples(sql);
        let text = String::from_utf8(tidb_plancodec::decode_plan(encoded).unwrap()).unwrap();
        assert!(text.contains(expected), "{sql}: {text}");
        assert!(
            !text.contains("UnknownPlanID"),
            "unrecognized physical operator: {text}"
        );
        assert!(!tidb_plancodec::decode_binary_plan(binary)
            .unwrap()
            .is_empty());
    }
}

#[test]
fn observation_plan_batch_disabled_set_skips_begin_but_dml_does_not() {
    tidb_topsql_state::disable_top_sql();
    let mut session = Session::new();
    session
        .run("CREATE TABLE observation_fast_dml (id INT PRIMARY KEY)")
        .unwrap();
    session.statement_stats.take();
    for (sql, expected) in [
        ("SET @observation_fast=1", 0),
        ("SET sql_mode=''", 0),
        ("SET NAMES utf8mb4", 0),
        ("SET NAMES utf8mb4, autocommit=1", 0),
        ("INSERT INTO observation_fast_dml VALUES (1)", 1),
        ("UPDATE observation_fast_dml SET id=2 WHERE id=1", 1),
        ("DELETE FROM observation_fast_dml WHERE id=2", 1),
    ] {
        if sql.starts_with("SET") {
            assert_eq!(session.parse_statement(sql).unwrap().label(), "Set");
        }
        session.run(sql).unwrap();
        let data = session.statement_stats.take();
        let (_, digest) = normalize_statement_digest(sql);
        let item = data
            .iter()
            .find(|(key, _)| key.sql_digest.as_bytes() == digest.as_bytes());
        assert_eq!(
            item.map_or(0, |(_, item)| item.exec_count),
            expected,
            "{sql}: {data:?}"
        );
        assert!(data.values().all(|item| item.duration_count == 0));
    }
}

#[test]
fn cte_scope_batch_summary_attributes_real_table_shadowed_in_sibling() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session.run("CREATE TABLE cte_observation (a INT)").unwrap();
    let sql = "SELECT t.a FROM cte_observation t JOIN (WITH cte_observation AS (SELECT 1 AS a) SELECT a FROM cte_observation) d ON TRUE";
    session.run(sql).unwrap();
    let (_, digest) = normalize_statement_digest(sql);
    let records =
        tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP.summary_map_values();
    let record = records
        .iter()
        .find(|r| r.lock().unwrap().digest == digest.as_str())
        .unwrap()
        .lock()
        .unwrap();
    assert_eq!(record.table_names, "test.cte_observation");
}

#[test]
fn ddl_visit_batch_summary_keeps_both_rename_tables_and_like_source() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session
        .run("CREATE TABLE ddl_visit_source (a INT)")
        .unwrap();
    for (sql, expected) in [
        (
            "CREATE TABLE ddl_visit_copy LIKE ddl_visit_source",
            "test.ddl_visit_copy,test.ddl_visit_source",
        ),
        (
            "RENAME TABLE ddl_visit_copy TO ddl_visit_destination",
            "test.ddl_visit_copy,test.ddl_visit_destination",
        ),
        (
            "TRUNCATE TABLE ddl_visit_destination",
            "test.ddl_visit_destination",
        ),
    ] {
        session.run(sql).unwrap();
        let (_, digest) = normalize_statement_digest(sql);
        let records =
            tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP.summary_map_values();
        let record = records
            .iter()
            .find(|r| r.lock().unwrap().digest == digest.as_str())
            .unwrap()
            .lock()
            .unwrap();
        assert_eq!(record.table_names, expected, "{sql}");
    }
}

/// One RPC to `target` through the statement's interceptor (a no-op send).
fn send_to(interceptor: &tidb_kv::RpcInterceptorOption, target: &str) {
    let interceptor = interceptor.handle().expect("the statement binds its interceptor");
    let request = tikv_client::proto::kvrpcpb::GetRequest::default();
    let next: tikv_client::RpcNext<'_> = std::sync::Arc::new(|| {
        Box::pin(async { Ok(Box::new(()) as Box<dyn std::any::Any>) })
            as futures::future::BoxFuture<'_, tikv_client::RpcDispatchResult>
    });
    futures::executor::block_on(interceptor.wrap(target, &request, next)).unwrap();
}

#[test]
fn kv_exec_counter_batch_admission_and_request_enable_windows() {
    use tidb_topsql_state::{disable_top_sql, enable_top_sql};
    for (admitted, send_enabled, expected) in [(true, true, 2), (false, true, 0), (true, false, 0)]
    {
        disable_top_sql();
        let mut session = Session::new();
        session.begin_statement_observation("SELECT 1");
        // Executors capture their statement reference before admission.
        let ctx = session.statement_context(false);
        let ordinary = ctx.snapshot_read_options(0.0).rpc_interceptor;
        let cop =
            tidb_executor::remote_scan::pushdown_statement_context(&ctx).rpc_interceptor;
        if admitted {
            enable_top_sql();
        }
        session.notify_before_executor_first_run();
        if send_enabled {
            enable_top_sql();
        } else {
            disable_top_sql();
        }
        send_to(&ordinary, "store-a");
        send_to(&cop, "store-a");
        send_to(&cop, "store-b");
        disable_top_sql();
        let data = session.statement_stats.take();
        let total: u64 = data
            .iter()
            .flat_map(|(_, v)| v.kv_stats_item.kv_exec_count.values())
            .sum();
        assert_eq!(total, expected);
    }
}

/// Go `ast.SensitiveStmtNode.SecureText` (infoschema/tables): a password
/// never reaches the statement summary; the account statements are
/// summarized by their secure text.
#[test]
fn sensitive_statements_reach_the_summary_redacted() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut session = tests_support::bootstrap_session(&registry);
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session
        .run("create user user_sensitive_b69 identified by '123456789'")
        .unwrap();
    session
        .run("alter user 'user_sensitive_b69'@'%' identified by 'abcdefg'")
        .unwrap();
    session
        .run("set password for 'user_sensitive_b69'@'%' = 'xyzuvw'")
        .unwrap();
    let (_, rows) = tests_support::query_text(
        &mut session,
        "select query_sample_text from information_schema.statements_summary \
         where query_sample_text like '%user_sensitive_b69%' and \
         (query_sample_text like 'set password%' or query_sample_text like 'create user%' \
         or query_sample_text like 'alter user%') order by query_sample_text",
    );
    assert_eq!(
        rows,
        [
            ["alter user {user_sensitive_b69@% password = ***}"],
            ["create user {user_sensitive_b69@% password = ***}"],
            ["set password for user user_sensitive_b69@%"],
        ]
    );
}

/// Go `TestFunctionDecodeSQLDigests` (`tests/integrationtest/t/executor/
/// cluster_table.test`): `TIDB_DECODE_SQL_DIGESTS` reads each digest's text
/// back from the statement summaries the session's own statements filled,
/// `null` for a non-string item or a digest no summary knows; a positive
/// length cuts each text to that many bytes plus `...`; a list that is not a
/// JSON array is NULL with a 1210 warning. Without PROCESS it is 1227, at
/// build time as in Go, so even a call over no rows refuses.
#[test]
fn tidb_decode_sql_digests_reads_the_statement_summaries() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut session = tests_support::authenticated_session(&registry, "root", "%");
    session
        .run("create table test_func_decode_sql_digests(id int primary key, v int)")
        .unwrap();
    for sql in [
        "begin",
        "select @@tidb_current_ts",
        "select id, v from test_func_decode_sql_digests where id = 1 for update",
        "rollback",
    ] {
        session.run(sql).unwrap();
    }
    const BEGIN: &str = "e6f07d43b5c21db0fbb9a31feac2dc599787763393dd5acbfad80e247eb02ad5";
    const CURRENT_TS: &str = "58f3717da2d79c14773a1e3094aaddeff2b11747d3aef95741151af9acba9d44";
    const FOR_UPDATE: &str = "7e9f826ed22a09940940a42d1aca47a75b3adc3c3fde252f4b912ac886194eb9";
    fn decode_in(session: &mut Session, args: &str) -> String {
        let (_, rows) =
            tests_support::query_text(session, &format!("select tidb_decode_sql_digests({args})"));
        rows[0][0].clone()
    }
    assert_eq!(
        decode_in(
            &mut session,
            &format!(r#"'["{BEGIN}","{CURRENT_TS}","{FOR_UPDATE}"]', 0"#)
        ),
        r#"["begin","select @@tidb_current_ts","select `id` , `v` from `test_func_decode_sql_digests` where `id` = ? for update"]"#
    );
    assert_eq!(
        decode_in(
            &mut session,
            &format!(r#"'["{BEGIN}","{CURRENT_TS}","{FOR_UPDATE}"]', 24"#)
        ),
        r#"["begin","select @@tidb_current_ts","select `id` , `v` from `..."]"#
    );
    assert_eq!(
        decode_in(
            &mut session,
            &format!(
                r#"'["{BEGIN}",1,null,"{CURRENT_TS}",{{"a":1}},[2],"{FOR_UPDATE}","","abcde"]'"#
            )
        ),
        r#"["begin",null,null,"select @@tidb_current_ts",null,null,"select `id` , `v` from `test_func_decode_sql_digests` where `id` = ? for update",null,null]"#
    );
    assert_eq!(decode_in(&mut session, "'[]'"), "[]");
    assert_eq!(decode_in(&mut session, "'null'"), "[]");
    assert_eq!(decode_in(&mut session, "null"), "<nil>");
    assert_eq!(decode_in(&mut session, r#"'{"a":1}'"#), "<nil>");
    let (_, warnings) = tests_support::query_text(&mut session, "show warnings");
    assert_eq!(
        warnings,
        [[
            "Warning",
            "1210",
            r#"The argument can't be unmarshalled as JSON array: '{"a":1}'"#
        ]]
    );
    assert_eq!(
        decode_in(&mut session, "'aabbccddaabbccddaabbccddaabbccddaabbccdd'"),
        "<nil>"
    );
    let (_, warnings) = tests_support::query_text(&mut session, "show warnings");
    assert_eq!(
        warnings[0][2],
        "The argument can't be unmarshalled as JSON array: 'aabbccddaabbccddaabbccddaabbccdd...'"
    );

    session
        .run("create user 'decode_digests_user'@'%'")
        .unwrap();
    session
        .run("grant select on test.* to 'decode_digests_user'@'%'")
        .unwrap();
    let mut user = tests_support::session_as(
        &registry,
        session.shared_catalog(),
        "decode_digests_user",
        "%",
    );
    for sql in [
        r#"select tidb_decode_sql_digests('["aa"]')"#,
        "select tidb_decode_sql_digests(cast(id as char)) from test.test_func_decode_sql_digests",
    ] {
        let error = user.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(
            (error.code, error.message.as_str()),
            (
                1227,
                "Access denied; you need (at least one of) the PROCESS privilege(s) for this operation"
            ),
            "{sql}"
        );
    }
}

/// The statement context's snapshot options and coprocessor statement carry
/// the session's statement values (Go: the statement ctx every snapshot and
/// DistSQL request is passed).
#[test]
fn statement_context_carries_statement_kv_context() {
    let mut session = Session::new();
    session.begin_statement_observation("SELECT 1");
    let cell = session.statement_kv_context_cell();
    let ru_details = cell.get().ru_details.unwrap();
    let ctx = session.statement_context(false);
    assert!(Arc::ptr_eq(&ctx.ru_details().unwrap(), &ru_details));
    assert_eq!(
        ctx.snapshot_read_options(0.0).kv_context,
        Some(cell.clone())
    );
    let cop = tidb_executor::remote_scan::pushdown_statement_context(&ctx);
    assert_eq!(cop.kv_context, Some(cell));
    // The next statement gets fresh details.
    session.begin_statement_observation("SELECT 2");
    let next = session
        .statement_kv_context_cell()
        .get()
        .ru_details
        .unwrap();
    assert!(!Arc::ptr_eq(&next, &ru_details));
}

/// Go records the summary inside `session.ExecuteStmt`
/// (`ExecStmt.FinishExecuteStmt` -> `SummaryStmt`), before
/// `TiDBContext.ExecuteStmt` files the failure with `StmtCtx.AppendError`:
/// a failed statement counts one error and not its own error row as a
/// warning (infoschema/tables records `2 1 0` for a duplicate-key INSERT),
/// while SHOW WARNINGS still answers that row.
#[test]
fn failed_statement_summary_counts_no_warning_for_its_error_row() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session.run("use test").unwrap();
    session
        .run("create table stmt_summary_err_row(id int primary key)")
        .unwrap();
    session
        .run("insert into stmt_summary_err_row values(1)")
        .unwrap();
    assert!(session
        .run("insert into stmt_summary_err_row values(1)")
        .is_err());
    let (_, warnings) = tests_support::query_text(&mut session, "show warnings");
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(warnings[0][..2], ["Error".to_owned(), "1062".to_owned()]);
    let (_, rows) = tests_support::query_text(
        &mut session,
        "select exec_count, sum_errors, sum_warnings from information_schema.statements_summary \
         where digest_text like 'insert into `stmt_summary_err_row`%'",
    );
    assert_eq!(
        rows,
        vec![vec!["2".to_owned(), "1".to_owned(), "0".to_owned()]]
    );
}

/// A binary EXECUTE answered by the retained point plan is a statement like
/// any other (Go `ExecStmt.Exec` / `FinishExecuteStmt`): it reaches the
/// statement summary with the table it read, and Top SQL sees it begin.
#[test]
fn observation_binary_point_get_reaches_summary_and_top_sql() {
    use tidb_topsql_state::{disable_top_sql, enable_top_sql};
    enable_top_sql();
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session
        .run("CREATE TABLE observation_point_get (id INT PRIMARY KEY)")
        .unwrap();
    session
        .run("INSERT INTO observation_point_get VALUES (1)")
        .unwrap();
    let sql = "SELECT id FROM observation_point_get WHERE id=?";
    let prepared = crate::tests_support::prepare_binary(&mut session, sql);
    session.statement_stats.take();
    let before = summary_execution_count(sql);
    crate::tests_support::execute_binary(&mut session, &prepared, &[1]);
    let data = session.statement_stats.take();
    disable_top_sql();
    assert_eq!(summary_execution_count(sql), before + 1);
    let (_, digest) = normalize_statement_digest(sql);
    let item = data
        .iter()
        .find(|(key, _)| key.sql_digest.as_bytes() == digest.as_bytes())
        .expect("Top SQL observed the execution")
        .1;
    assert_eq!(item.exec_count, 1);
    let records =
        tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP.summary_map_values();
    let record = records
        .iter()
        .find(|record| record.lock().unwrap().digest == digest.as_str())
        .unwrap()
        .lock()
        .unwrap();
    assert_eq!(record.table_names, "test.observation_point_get");
    // Go copies the cached plan's digest onto the statement and samples its
    // plan for the summary (`LazyInfo`), compile time included.
    assert!(!record.plan_digest.is_empty(), "the point plan has a digest");
    let compile = record.cumulative().sum_compile_latency;
    drop(record);
    assert!(compile > std::time::Duration::ZERO, "the point plan's compile time");
    let (encoded, binary) = observation_plan_samples(sql);
    assert!(!encoded.is_empty(), "the summary samples the point plan");
    assert!(tidb_plancodec::decode_binary_plan(binary)
        .unwrap()
        .contains("observation_point_get"));
}

/// Go `ExecuteStmt`'s `topsql.AttachAndRegisterSQLInfo` and
/// `observeStmtBeginForTopProfiling`: with Top SQL on, a statement registers
/// its SQL and plan texts and labels the running thread with its SQL and
/// plan digests, which the CPU profiler attributes samples by; the stmt
/// stats key carries the same plan digest.
#[test]
fn observation_batch_top_sql_registers_texts_and_labels_the_thread() {
    use std::sync::Arc;
    use tidb_goruntime::sync::Mutex;
    use tidb_topsql_reporter::reporter::TopSqlReporter;

    #[derive(Default)]
    struct Registered {
        sqls: Mutex<Vec<(Vec<u8>, String)>>,
        plans: Mutex<Vec<Vec<u8>>>,
    }
    impl tidb_topsql_collector::Collector for Registered {
        fn collect(&self, _stats: Vec<tidb_topsql_collector::SqlCpuTimeRecord>) {}
    }
    impl tidb_topsql_stmtstats::Collector for Registered {
        fn collect_stmt_stats_map(&self, _data: &tidb_topsql_stmtstats::StatementStatsMap) {}
    }
    impl TopSqlReporter for Registered {
        fn start(self: Arc<Self>) {}
        fn register_sql(&self, sql_digest: &[u8], normalized_sql: &str, _is_internal: bool) {
            self.sqls.lock().unwrap().push((sql_digest.to_vec(), normalized_sql.to_owned()));
        }
        fn register_plan(&self, plan_digest: &[u8], _normalized_plan: &str, _is_large: bool) {
            self.plans.lock().unwrap().push(plan_digest.to_vec());
        }
        fn bind_process_cpu_time_updater(&self, _: Arc<dyn tidb_topsql_collector::ProcessCpuTimeUpdater>) {}
        fn bind_keyspace_name(&self, _: Vec<u8>) {}
        fn close(&self) {}
    }

    let reporter = Arc::new(Registered::default());
    tidb_topsql::setup_top_profiling_for_test(Arc::clone(&reporter) as _);
    tidb_topsql_state::enable_top_sql();
    tidb_cpuprofile::labels::set_goroutine_labels(None);
    let mut session = Session::new();
    session.run("CREATE TABLE top_sql_label_t (id INT PRIMARY KEY, v INT)").unwrap();
    let sql = "SELECT v FROM top_sql_label_t WHERE v > 1";
    session.run(sql).unwrap();
    let labels = tidb_cpuprofile::labels::goroutine_labels();
    let data = session.statement_stats.take();
    // Go attaches at `ExecuteStmt`, before compiling: a statement that never
    // plans still registers its SQL and labels the thread.
    let failing = "SELECT * FROM top_sql_label_missing";
    assert!(session.run(failing).is_err());
    let failing_labels = tidb_cpuprofile::labels::goroutine_labels();
    tidb_topsql_state::disable_top_sql();
    let (failing_normalized, failing_digest) = normalize_statement_digest(failing);
    assert!(reporter
        .sqls
        .lock()
        .unwrap()
        .contains(&(failing_digest.as_bytes().to_vec(), failing_normalized)));
    assert_eq!(failing_labels.unwrap()["sql_digest"], failing_digest.as_str());

    let (normalized, digest) = normalize_statement_digest(sql);
    assert!(reporter
        .sqls
        .lock()
        .unwrap()
        .contains(&(digest.as_bytes().to_vec(), normalized.clone())));
    let labels = labels.expect("the statement labels its thread");
    assert_eq!(labels["sql_digest"], digest.as_str());
    let plan_digest = labels["plan_digest"].clone();
    assert!(!plan_digest.is_empty(), "the planned statement labels its plan digest");
    let plan_digest_bytes: Vec<u8> = (0..plan_digest.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&plan_digest[i..i + 2], 16).unwrap())
        .collect();
    assert!(reporter.plans.lock().unwrap().contains(&plan_digest_bytes));
    assert!(
        data.iter().any(|(key, item)| key.sql_digest.as_bytes() == digest.as_bytes()
            && key.plan_digest.as_bytes() == plan_digest_bytes.as_slice()
            && item.exec_count == 1),
        "stmt stats keyed by the plan digest: {data:?}"
    );
}

/// Go `SQLCPUUsages.GetCPUUsages()` in the statement's summary: the TiDB CPU
/// time the Top SQL profiler merged into the running statement (Go
/// `MergeTidbCPUTime`) is summed as the summary's TiDB CPU.
#[test]
fn observation_batch_summary_records_the_profilers_tidb_cpu_time() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    let usages = std::sync::Arc::clone(session.sql_cpu_usages());
    let profiler = std::thread::spawn(move || {
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(200));
        // `Session::run` numbers no command: the running statement is 0.
        usages.merge_tidb_cpu_time(0, 7_000_000);
    });
    let sql = "SELECT SLEEP(0.6) AS observation_tidb_cpu";
    session.run(sql).unwrap();
    profiler.join().unwrap();
    let (_, digest) = normalize_statement_digest(sql);
    let records =
        tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP.summary_map_values();
    let record = records
        .iter()
        .find(|record| record.lock().unwrap().digest == digest.as_str())
        .unwrap()
        .lock()
        .unwrap();
    assert_eq!(record.cumulative().sum_tidb_cpu, 7_000_000);
}

/// Go `StmtCtx.PlanCacheUnqualified()` in the statement summary: an EXECUTE
/// whose prepared plan cache is refused (`warnSkipPlanCache`) counts the
/// refusal and keeps its reason.
#[test]
fn observation_batch_summary_records_why_the_plan_cache_was_refused() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    let sql = "SELECT ? + 1 AS observation_unqualified";
    let prepared = crate::tests_support::prepare_binary(&mut session, sql);
    crate::tests_support::execute_binary(&mut session, &prepared, &[1]);
    let (_, digest) = normalize_statement_digest(sql);
    let records =
        tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP.summary_map_values();
    let record = records
        .iter()
        .find(|record| record.lock().unwrap().digest == digest.as_str())
        .unwrap()
        .lock()
        .unwrap();
    assert_eq!(record.cumulative().plan_cache_unqualified_count, 1);
    assert_eq!(
        record.cumulative().last_plan_cache_unqualified,
        "get a TableDual plan"
    );
}

/// Go's new `StmtCtx` per statement: an EXECUTE whose plan cache qualifies
/// records no reason, though the statement before it was refused.
#[test]
fn observation_batch_summary_keeps_no_refusal_reason_from_the_previous_statement() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    session
        .run("CREATE TABLE observation_qualified (id BIGINT PRIMARY KEY)")
        .unwrap();
    let refused =
        crate::tests_support::prepare_binary(&mut session, "SELECT ? + 2 AS observation_refused");
    crate::tests_support::execute_binary(&mut session, &refused, &[1]);
    let sql = "SELECT id FROM observation_qualified WHERE id = ?";
    let qualified = crate::tests_support::prepare_binary(&mut session, sql);
    crate::tests_support::execute_binary(&mut session, &qualified, &[1]);
    let (_, digest) = normalize_statement_digest(sql);
    let records =
        tidb_stmtsummary::statement_summary::STMT_SUMMARY_BY_DIGEST_MAP.summary_map_values();
    let record = records
        .iter()
        .find(|record| record.lock().unwrap().digest == digest.as_str())
        .unwrap()
        .lock()
        .unwrap();
    assert_eq!(record.cumulative().plan_cache_unqualified_count, 0);
    assert_eq!(record.cumulative().last_plan_cache_unqualified, "");
}

/// Go `exec.Next`'s `RegisterSQLAndPlanInExecForTopProfiling`: a statement
/// that began before Top SQL was enabled registers its SQL once its
/// executors run with Top SQL on.
#[test]
fn observation_batch_executors_register_the_statement_once_top_sql_is_on() {
    use std::sync::Arc;
    use tidb_goruntime::sync::Mutex;
    use tidb_topsql_reporter::reporter::TopSqlReporter;

    #[derive(Default)]
    struct Registered {
        sqls: Mutex<Vec<(Vec<u8>, String)>>,
    }
    impl tidb_topsql_collector::Collector for Registered {
        fn collect(&self, _stats: Vec<tidb_topsql_collector::SqlCpuTimeRecord>) {}
    }
    impl tidb_topsql_stmtstats::Collector for Registered {
        fn collect_stmt_stats_map(&self, _data: &tidb_topsql_stmtstats::StatementStatsMap) {}
    }
    impl TopSqlReporter for Registered {
        fn start(self: Arc<Self>) {}
        fn register_sql(&self, sql_digest: &[u8], normalized_sql: &str, _is_internal: bool) {
            self.sqls.lock().unwrap().push((sql_digest.to_vec(), normalized_sql.to_owned()));
        }
        fn register_plan(&self, _plan_digest: &[u8], _normalized_plan: &str, _is_large: bool) {}
        fn bind_process_cpu_time_updater(&self, _: Arc<dyn tidb_topsql_collector::ProcessCpuTimeUpdater>) {}
        fn bind_keyspace_name(&self, _: Vec<u8>) {}
        fn close(&self) {}
    }

    let reporter = Arc::new(Registered::default());
    tidb_topsql::setup_top_profiling_for_test(Arc::clone(&reporter) as _);
    tidb_topsql_state::disable_top_sql();
    let mut session = Session::new();
    session.run("CREATE TABLE top_sql_exec_t (id INT PRIMARY KEY, v INT)").unwrap();
    session.run("INSERT INTO top_sql_exec_t VALUES (1, 2), (2, 3)").unwrap();
    let sql = "SELECT v FROM top_sql_exec_t WHERE v > 1";
    let (normalized, digest) = normalize_statement_digest(sql);
    let registered = |reporter: &Registered| {
        reporter
            .sqls
            .lock()
            .unwrap()
            .contains(&(digest.as_bytes().to_vec(), normalized.clone()))
    };
    {
        let mut result = crate::tests_support::execute_stmt(&mut session, sql).expect("a query");
        assert!(!registered(&reporter), "nothing registers while Top SQL is off");
        tidb_topsql_state::enable_top_sql();
        let source = result.source();
        while !source.next_batch(64).unwrap().is_empty() {}
        source.finish().unwrap();
        source.close().unwrap();
    }
    tidb_topsql_state::disable_top_sql();
    assert!(registered(&reporter), "the executors registered the statement");
}

/// Go `recordOnTransactionExecution` and `executeRollback`: a commit
/// observes its duration and statement count under `commit`/`ok`; an
/// explicit ROLLBACK observes only its duration, under `rollback`; neither
/// is an `abort`, which is a failed commit's.
#[test]
fn transaction_metrics_label_commit_and_rollback_like_go() {
    let duration = |kind: &str| {
        tidb_metrics::session::TRANSACTION_DURATION.with_label_values(&["pessimistic", kind, "general"]).get_sample_count()
    };
    let statements = |result: &str| {
        tidb_metrics::session::STATEMENT_PER_TRANSACTION
            .with_label_values(&["pessimistic", result, "general"])
            .get_sample_count()
    };
    let before = (duration("commit"), duration("rollback"), duration("abort"), statements("ok"), statements("error"));
    let mut tk = crate::testkit::TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t_txn_metrics(a int)");
    tk.must_exec("begin pessimistic");
    tk.must_exec("insert into t_txn_metrics values (1)");
    tk.must_exec("commit");
    tk.must_exec("begin pessimistic");
    tk.must_exec("insert into t_txn_metrics values (2)");
    tk.must_exec("rollback");
    let after = (duration("commit"), duration("rollback"), duration("abort"), statements("ok"), statements("error"));
    assert_eq!(
        (after.0 - before.0, after.1 - before.1, after.2 - before.2, after.3 - before.3, after.4 - before.4),
        (1, 1, 0, 1, 0),
        "(commit, rollback, abort) durations and (ok, error) statement counts"
    );
}

/// Go `newLockCtx`'s `AllowSharedLockUpgrade` from the session's
/// `tidb_enable_shared_lock_upgrade`: each statement's KV context carries the
/// value the variable holds when the statement starts. The variable is
/// NextGen-only (its validation refuses `ON` on the classic kernel).
#[test]
fn the_statement_kv_context_follows_the_shared_lock_upgrade_switch() {
    let mut session = Session::new();
    let flag = |session: &Session| session.statement_kv_context.with(|context| context.allow_shared_lock_upgrade);
    session.run("select 1").unwrap();
    assert!(!flag(&session));
    let set_on = session.run("set tidb_enable_shared_lock_upgrade = on");
    if !tidb_config_kerneltype::is_next_gen() {
        assert!(set_on.is_err(), "classic refuses ON");
        session.run("select 1").unwrap();
        assert!(!flag(&session));
        return;
    }
    set_on.unwrap();
    session.run("select 1").unwrap();
    assert!(flag(&session));
    session.run("set tidb_enable_shared_lock_upgrade = off").unwrap();
    session.run("select 1").unwrap();
    assert!(!flag(&session));
}
