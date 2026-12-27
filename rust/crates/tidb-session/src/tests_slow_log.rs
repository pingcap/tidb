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

//! Go `ExecStmt.LogSlowQuery`, `logGeneralQuery` and `recordLastQueryInfo`
//! end to end: statements write the slow log and the general log through the
//! process loggers, `SLOW_QUERY` reads this node's own slow log back, `ADMIN
//! SHOW SLOW` lists what the slow log selected, and `@@tidb_last_query_info`
//! follows the statements.
//!
//! Each test installs the process loggers over its own files; nextest runs
//! every test in its own process, so they do not share them.

use crate::tests_support::row_text;
use crate::Session;

fn one(session: &mut Session, sql: &str) -> String {
    row_text(session.run(sql))
        .into_iter()
        .next()
        .and_then(|row| row.into_iter().next())
        .unwrap_or_default()
}

/// A fresh directory holding this test's log files.
pub(crate) fn log_dir(test: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "tidb-session-slow-log-{test}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Go `logutil.InitLogger` with dedicated slow and general log files.
pub(crate) fn install_loggers(dir: &std::path::Path) -> (String, String) {
    let slow = dir.join("tidb-slow.log").to_string_lossy().into_owned();
    let general = dir.join("tidb-general.log").to_string_lossy().into_owned();
    let file = tidb_logutil::FileLogConfig {
        filename: dir.join("tidb.log").to_string_lossy().into_owned(),
        max_size: 300,
        ..Default::default()
    };
    let config = tidb_logutil::new_log_config(
        "info",
        tidb_logutil::DEFAULT_LOG_FORMAT,
        &slow,
        &general,
        file,
        false,
    );
    tidb_logutil::init_logger(&config).unwrap();
    (slow, general)
}

pub(crate) fn read(path: &str) -> String {
    let _ = tidb_logutil::sync();
    std::fs::read_to_string(path).unwrap_or_default()
}

/// Go `LogSlowQuery` charges the slow-query families when it selects a
/// statement (`adapter.go:2014-2027`): a general session's statement over the
/// threshold counts once under `general`, whatever ran it (here no
/// connection).
#[test]
fn a_selected_slow_statement_charges_the_slow_query_families() {
    let dir = log_dir("families");
    let _ = install_loggers(&dir);
    let mut session = Session::new();
    session.run("SET GLOBAL tidb_slow_log_threshold = 0").unwrap();
    session.run("CREATE TABLE slow_m (a INT PRIMARY KEY)").unwrap();
    let total = || tidb_metrics::server::SLOW_QUERY_TOTAL.with_label_values(&["general"]).get();
    let observed = || {
        tidb_metrics::server::SLOW_QUERY_PROCESS_DURATION
            .with_label_values(&["general"])
            .get_sample_count()
    };
    let (before_total, before_observed) = (total(), observed());
    session.run("SELECT a FROM slow_m WHERE a = 1").unwrap();
    assert!(total() > before_total, "slow-query counter unchanged");
    assert!(observed() > before_observed, "slow-query duration unobserved");

    session.run("SET GLOBAL tidb_slow_log_threshold = 100000").unwrap();
    let (before_total, before_observed) = (total(), observed());
    session.run("SELECT a FROM slow_m WHERE a = 1").unwrap();
    assert_eq!(total(), before_total);
    assert_eq!(observed(), before_observed);
}

/// A statement over `tidb_slow_log_threshold` is written to the slow log in
/// Go's entry format, and `SLOW_QUERY` parses this node's own file back.
#[test]
fn slow_query_reads_back_the_nodes_own_slow_log() {
    let dir = log_dir("read-back");
    let (slow, _) = install_loggers(&dir);
    let mut session = Session::new();
    session
        .run("SET GLOBAL tidb_slow_log_threshold = 0")
        .unwrap();
    session
        .run("CREATE TABLE slow_t (a INT PRIMARY KEY, b INT)")
        .unwrap();
    session
        .run("INSERT INTO slow_t VALUES (1, 10), (2, 20)")
        .unwrap();
    session.run("SELECT b FROM slow_t WHERE a = 2").unwrap();

    let log = read(&slow);
    // The threshold is the process's (Go `Instance.SlowThreshold`), so the
    // node's internal statements write entries too.
    let entry = entry_for(&log, "SELECT b FROM slow_t WHERE a = 2");
    let entry = entry.as_str();
    let fields: Vec<&str> = entry
        .lines()
        .filter_map(|line| line.strip_prefix("# "))
        .map(|line| line.split(':').next().unwrap_or_default())
        .collect();
    // Go `SlowLogFormat`'s order for a statement with no user, cop task or
    // plan text; `Conn_ID` follows `Txn_start_ts` when the session has one,
    // as a Go testkit session and a session on the store do.
    let mut expected_prefix = vec!["Time", "Txn_start_ts"];
    // Go `ExecStmt.FinishExecuteStmt` and `SlowLogFormat`: named stores add both fields.
    if !tidb_keyspace::is_keyspace_name_empty(&tidb_keyspace::get_keyspace_name_by_settings()) {
        expected_prefix.extend(["Keyspace_name", "Keyspace_ID"]);
        assert!(entry.contains("# Keyspace_name: SYSTEM\n"), "{entry}");
        assert!(entry.contains("# Keyspace_ID: 16777214\n"), "{entry}");
    }
    if session.connection_id() != 0 {
        expected_prefix.push("Conn_ID");
    }
    expected_prefix.extend([
        "Query_time",
        "Parse_time",
        "Compile_time",
        "Rewrite_time",
        "Optimize_time",
        "Wait_TS",
        "DB",
    ]);
    assert_eq!(&fields[..expected_prefix.len()], expected_prefix, "{entry}");
    assert!(entry.contains("# Is_internal: false\n"), "{entry}");
    assert!(entry.contains("# Succ: true\n"), "{entry}");
    assert!(entry.contains("# Result_rows: 1\n"), "{entry}");
    assert!(
        entry.ends_with("SELECT b FROM slow_t WHERE a = 2;\n"),
        "{entry}"
    );

    session
        .run(&format!("SET tidb_slow_query_file = '{slow}'"))
        .unwrap();
    let rows = row_text(session.run(
        "SELECT query, db, succ, result_rows, is_internal, digest = '' \
         FROM information_schema.slow_query WHERE query LIKE 'SELECT b FROM slow_t%'",
    ));
    assert_eq!(
        rows,
        vec![vec![
            "SELECT b FROM slow_t WHERE a = 2;".to_owned(),
            "test".to_owned(),
            "1".to_owned(),
            "1".to_owned(),
            "0".to_owned(),
            "0".to_owned(),
        ]]
    );
    // The digest column carries the statement's digest.
    let digest = one(
        &mut session,
        "SELECT digest FROM information_schema.slow_query WHERE query LIKE 'SELECT b FROM slow_t%'",
    );
    assert_eq!(
        digest,
        tidb_parser::normalize_digest("SELECT b FROM slow_t WHERE a = 2")
            .1
            .to_string()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Go's triggers: the threshold (no entry under it), `tidb_enable_slow_log`
/// (no entry when off), and `tidb_slow_log_rules` (rules replace the
/// threshold).
#[test]
fn slow_log_triggers_follow_threshold_switch_and_rules() {
    let dir = log_dir("triggers");
    let (slow, _) = install_loggers(&dir);
    let mut session = Session::new();
    session
        .run("SET GLOBAL tidb_slow_log_threshold = 100000")
        .unwrap();
    session.run("SELECT 'under threshold'").unwrap();
    assert!(!read(&slow).contains("under threshold"));

    session
        .run("SET GLOBAL tidb_slow_log_threshold = 0")
        .unwrap();
    session
        .run("SET GLOBAL tidb_enable_slow_log = OFF")
        .unwrap();
    session.run("SELECT 'slow log off'").unwrap();
    assert!(!read(&slow).contains("slow log off"));

    session.run("SET GLOBAL tidb_enable_slow_log = ON").unwrap();
    session.run("SELECT 'slow log on'").unwrap();
    assert!(read(&slow).contains("SELECT 'slow log on';"));

    // With rules, the threshold no longer decides: `succ:false` selects only
    // failed statements.
    session
        .run("SET tidb_slow_log_rules = 'succ:false'")
        .unwrap();
    session.run("SELECT 'rule skips me'").unwrap();
    assert!(!read(&slow).contains("rule skips me"));
    session
        .run("CREATE TABLE rule_t (a INT PRIMARY KEY)")
        .unwrap();
    session.run("INSERT INTO rule_t VALUES (1)").unwrap();
    assert!(session
        .run("INSERT INTO rule_t VALUES (1) /* dup */")
        .is_err());
    let log = read(&slow);
    assert!(
        log.contains("INSERT INTO rule_t VALUES (1) /* dup */;"),
        "{log}"
    );
    assert!(log.contains("# Succ: false\n"), "{log}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Go `domain.LogSlowQuery`: a statement the slow log selected lands in the
/// `ADMIN SHOW SLOW` memory with its digest, database and success.
#[test]
fn admin_show_slow_lists_statements_the_slow_log_selected() {
    let dir = log_dir("admin-show-slow");
    let _ = install_loggers(&dir);
    let mut session = Session::new();
    session
        .run("SET GLOBAL tidb_slow_log_threshold = 0")
        .unwrap();
    session.run("SELECT 'admin show slow probe'").unwrap();
    let rows = row_text(session.run("ADMIN SHOW SLOW RECENT 10"));
    let row = rows
        .iter()
        // Go keeps `SlowQueryLogItems.SQL`, without the log's `;`.
        .find(|row| row[0] == "SELECT 'admin show slow probe'")
        .expect("the statement is in the recent list");
    // SUCC, DB, INTERNAL and DIGEST.
    assert_eq!(row[4], "1");
    assert_eq!(row[8], "test");
    assert_eq!(row[11], "0");
    assert_eq!(
        row[12],
        tidb_parser::normalize_digest("SELECT 'admin show slow probe'")
            .1
            .to_string()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Go `logGeneralQuery`: with `tidb_general_log` on, each statement is one
/// `GENERAL_LOG` entry on the general logger; off, none.
#[test]
fn general_log_writes_each_statement_while_on() {
    let dir = log_dir("general");
    let (_, general) = install_loggers(&dir);
    let mut session = Session::new();
    session.run("SELECT 'general log off'").unwrap();
    assert!(!read(&general).contains("general log off"));

    session.run("SET GLOBAL tidb_general_log = ON").unwrap();
    session.run("SELECT 'general\tlog\non'").unwrap();
    let log = read(&general);
    let line = log
        .lines()
        .find(|line| line.contains("GENERAL_LOG") && line.contains("SELECT 'general"))
        .expect("a GENERAL_LOG entry for the SELECT");
    for field in [
        "[conn=",
        "[session_alias=",
        "[user=",
        "[schemaVersion=",
        "[txnStartTS=",
        "[forUpdateTS=",
        "[isReadConsistency=false]",
        "[currentDB=test]",
        "[isPessimistic=false]",
        "[sessionTxnMode=PESSIMISTIC]",
    ] {
        assert!(line.contains(field), "{field} in {line}");
    }
    // Go spells a literal holding a tab or newline in hex in the
    // statement's `Text()`, and logs the original bytes, quoted, as
    // `originText` (captured from Go's own GENERAL_LOG line).
    assert!(
        line.contains("[sql=\"SELECT 0x67656e6572616c096c6f670a6f6e\"]"),
        "{line}"
    );
    assert!(
        line.contains("[originText=\"\\\"SELECT 'general\\\\tlog\\\\non'\\\"\"]"),
        "{line}"
    );

    // Crucial statements go to the background log instead.
    session.run("CREATE TABLE general_t (a INT)").unwrap();
    assert!(!read(&general).contains("CREATE TABLE general_t"));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Go `recordLastQueryInfo`: a DML statement (and a SELECT) records the
/// transaction timestamps, its RU and, when it failed, its error; a
/// statement that is neither, or that failed to compile, leaves the value.
#[test]
fn last_query_info_follows_statements_and_failures() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE lqi_t (a INT PRIMARY KEY)")
        .unwrap();
    session.run("INSERT INTO lqi_t VALUES (1)").unwrap();
    let after_insert = one(&mut session, "SELECT @@tidb_last_query_info");
    let parsed: serde_json::Value = serde_json::from_str(&after_insert).unwrap();
    assert_eq!(parsed["txn_scope"], "global");
    assert!(parsed.get("error").is_none(), "{after_insert}");
    assert_eq!(
        parsed["for_update_ts"], parsed["start_ts"],
        "{after_insert}"
    );

    assert!(session.run("INSERT INTO lqi_t VALUES (1)").is_err());
    // SET is not recorded: the failure's record survives it.
    session.run("SET @x = 1").unwrap();
    let after_failure = one(&mut session, "SELECT @@tidb_last_query_info");
    let parsed: serde_json::Value = serde_json::from_str(&after_failure).unwrap();
    assert_eq!(
        parsed["error"], "[kv:1062]Duplicate entry '1' for key 'lqi_t.PRIMARY'",
        "{after_failure}"
    );

    // `SELECT @@...` is itself a SELECT and replaced the failure's record.
    let after_select = one(&mut session, "SELECT @@tidb_last_query_info");
    assert!(!after_select.contains("\"error\""), "{after_select}");

    // A statement that fails to compile is never finished.
    assert!(session.run("INSERT INTO lqi_t VALUES (1)").is_err());
    assert!(session.run("SELECT * FROM no_such_table").is_err());
    assert!(one(&mut session, "SELECT @@tidb_last_query_info").contains("\"error\""));
}

/// The last slow-log entry whose statement line is `sql;`.
pub(crate) fn entry_for(log: &str, sql: &str) -> String {
    let statement = format!("\n{sql};\n");
    let end = log
        .rfind(&statement)
        .unwrap_or_else(|| panic!("no slow-log entry for {sql}: {log}"))
        + statement.len();
    let start = log[..end].rfind("# Time: ").expect("the entry's header");
    log[start..end].to_owned()
}

/// The value of `# key: value`, or of `key: value` inside a line carrying
/// several (`Optimize_time: .. Opt_logical: ..`).
pub(crate) fn field<'a>(entry: &'a str, key: &str) -> Option<&'a str> {
    let needle = format!("{key}: ");
    entry.lines().find_map(|line| {
        let line = line.strip_prefix("# ")?;
        let at = line
            .match_indices(&needle)
            .find(|(at, _)| *at == 0 || line[..*at].ends_with(' '))?
            .0;
        let value = &line[at + needle.len()..];
        Some(value.split(' ').next().unwrap_or(value))
    })
}

pub(crate) fn seconds(entry: &str, key: &str) -> f64 {
    field(entry, key)
        .unwrap_or_else(|| panic!("{key} in {entry}"))
        .parse()
        .unwrap_or_else(|_| panic!("{key} is a number in {entry}"))
}

/// Go `SessionVars.RewritePhaseInfo`, `DurationOptimizer` and the statement
/// ledger of used statistics: an optimized SELECT reports a nonzero rewrite,
/// optimization and each optimizer phase, bounded by its compile time; an
/// uncorrelated subquery is counted and timed as a pre-processed subquery;
/// and `Stats` names every table planning read statistics for.
#[test]
fn slow_log_reports_planning_phases_and_used_stats() {
    let dir = log_dir("planning-phases");
    let (slow, _) = install_loggers(&dir);
    let mut session = Session::new();
    session
        .run("SET GLOBAL tidb_slow_log_threshold = 0")
        .unwrap();
    session
        .run("CREATE TABLE phase_t (a INT PRIMARY KEY, b INT, KEY ib (b))")
        .unwrap();
    session
        .run("INSERT INTO phase_t VALUES (1, 10), (2, 20)")
        .unwrap();
    let sql = "SELECT a FROM phase_t WHERE b > 5 AND a < (SELECT MAX(a) FROM phase_t)";
    session.run(sql).unwrap();

    let entry = entry_for(&read(&slow), sql);
    let compile = seconds(&entry, "Compile_time");
    let rewrite = seconds(&entry, "Rewrite_time");
    let optimize = seconds(&entry, "Optimize_time");
    assert!(rewrite > 0.0 && rewrite <= compile, "{entry}");
    assert!(optimize > 0.0 && optimize <= compile, "{entry}");
    for phase in ["Opt_logical", "Opt_physical", "Opt_stats_derive"] {
        let value = seconds(&entry, phase);
        assert!(value > 0.0 && value <= optimize, "{phase} in {entry}");
    }
    // `StatsDerive` is the first part of `PhysicalOpt`.
    assert!(
        seconds(&entry, "Opt_stats_derive") <= seconds(&entry, "Opt_physical"),
        "{entry}"
    );
    // The subquery ran while the outer query was being built.
    assert_eq!(field(&entry, "Preproc_subqueries"), Some("1"), "{entry}");
    assert!(
        seconds(&entry, "Preproc_subqueries_time") <= rewrite,
        "{entry}"
    );
    // Go `initStats`: never analyzed, so pseudo statistics with
    // `PseudoRowCount` rows.
    assert!(
        entry.contains(
            "# Stats: phase_t:stats_meta_version=pseudo[realtime_count=10000;modify_count=0]\n"
        ),
        "{entry}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Go `GetTblInfoForUsedStatsByPhysicalID`: a partitioned table's own id is
/// `<table> global`, each statically pruned partition `<table> <partition>`.
#[test]
fn slow_log_stats_names_partitions_like_go() {
    let dir = log_dir("partition-stats");
    let (slow, _) = install_loggers(&dir);
    let mut session = Session::new();
    session
        .run("SET GLOBAL tidb_slow_log_threshold = 0")
        .unwrap();
    session
        .run("CREATE TABLE part_t (a INT, b INT) PARTITION BY HASH(a) PARTITIONS 2")
        .unwrap();
    session
        .run("SET tidb_partition_prune_mode = 'dynamic'")
        .unwrap();
    let dynamic = "SELECT b FROM part_t WHERE b > 1";
    session.run(dynamic).unwrap();
    session
        .run("SET tidb_partition_prune_mode = 'static'")
        .unwrap();
    let static_sql = "SELECT b FROM part_t WHERE b > 2";
    session.run(static_sql).unwrap();

    let log = read(&slow);
    let dynamic_entry = entry_for(&log, dynamic);
    assert!(
        dynamic_entry.contains(
            "# Stats: part_t global:stats_meta_version=pseudo[realtime_count=10000;modify_count=0]\n"
        ),
        "{dynamic_entry}"
    );
    let static_entry = entry_for(&log, static_sql);
    assert!(
        static_entry.contains(
            "# Stats: part_t p0:stats_meta_version=pseudo[realtime_count=10000;modify_count=0],\
             part_t p1:stats_meta_version=pseudo[realtime_count=10000;modify_count=0]\n"
        ),
        "{static_entry}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Go `ResetContextOfStmt` resets the session memory tracker's peak, so a
/// statement's `Mem_max` is its own, not the connection's.
#[test]
fn slow_log_mem_max_is_the_statements_peak() {
    let dir = log_dir("mem-max");
    let (slow, _) = install_loggers(&dir);
    let mut session = Session::new();
    session
        .run("CREATE TABLE mem_t (a INT PRIMARY KEY, b VARCHAR(64))")
        .unwrap();
    let values = (1..=300)
        .map(|i| format!("({i}, REPEAT('x', 60))"))
        .collect::<Vec<_>>()
        .join(",");
    session
        .run(&format!("INSERT INTO mem_t VALUES {values}"))
        .unwrap();
    session
        .run("SET GLOBAL tidb_slow_log_threshold = 0")
        .unwrap();
    let heavy = "SELECT b FROM mem_t ORDER BY b DESC, a";
    session.run(heavy).unwrap();
    let light = "SELECT 'light'";
    session.run(light).unwrap();

    let log = read(&slow);
    let heavy_max: i64 = field(&entry_for(&log, heavy), "Mem_max")
        .expect("the sort used memory")
        .parse()
        .unwrap();
    let light_entry = entry_for(&log, light);
    let light_max = field(&light_entry, "Mem_max").map_or(0, |value| value.parse::<i64>().unwrap());
    assert!(
        light_max < heavy_max,
        "{light_max} < {heavy_max}: {light_entry}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Go `FinishExecuteStmt(origTxnCtx.StartTS, ...)` and `TxnCtx.IsExplicit`:
/// the slow-log entry of a statement carries the transaction context in force
/// when it began, which outlives a `COMMIT`/`ROLLBACK` that ends it and is not
/// the one a `BEGIN` opens. Captured on a Go tidb-server over TiKV
/// (`Txn_start_ts` / `IsExplicitTxn`): `begin` 0/true, the statements and
/// the `commit` the transaction's start/true, an implicit-commit `begin` the
/// ended transaction's start/true, and a `commit` with no transaction 0/false.
#[test]
fn slow_log_keeps_the_transaction_a_statement_ended() {
    let dir = log_dir("txn-context");
    let (slow, _) = install_loggers(&dir);
    let mut session = Session::new();
    session
        .run("SET GLOBAL tidb_slow_log_threshold = 0")
        .unwrap();
    session
        .run("CREATE TABLE slow_txn (a INT PRIMARY KEY)")
        .unwrap();
    for sql in [
        "BEGIN",
        "INSERT INTO slow_txn VALUES (1)",
        "COMMIT",
        "BEGIN",
        "INSERT INTO slow_txn VALUES (2)",
        "ROLLBACK",
        "BEGIN",
        "INSERT INTO slow_txn VALUES (3)",
        "BEGIN",
        "COMMIT",
        "COMMIT",
    ] {
        session.run(sql).unwrap();
    }
    let log = read(&slow);
    let entries: Vec<(u64, String, String)> = log
        .split("# Time: ")
        .skip(1)
        .map(|entry| {
            let field = |name: &str| {
                entry
                    .lines()
                    .find_map(|line| line.strip_prefix(&format!("# {name}: ")))
                    .unwrap_or_default()
                    .to_owned()
            };
            let query = entry.lines().last().unwrap_or_default().to_owned();
            (
                field("Txn_start_ts").parse().unwrap(),
                field("IsExplicitTxn"),
                query,
            )
        })
        .filter(|(_, _, query)| {
            query.starts_with("BEGIN")
                || query.starts_with("INSERT INTO slow_txn")
                || query.starts_with("COMMIT")
                || query.starts_with("ROLLBACK")
        })
        .collect();
    let explicit: Vec<&str> = entries.iter().map(|(_, e, _)| e.as_str()).collect();
    assert_eq!(
        explicit,
        ["true", "true", "true", "true", "true", "true", "true", "true", "true", "true", "false"],
        "{entries:?}"
    );
    let ts: Vec<u64> = entries.iter().map(|(ts, _, _)| *ts).collect();
    assert_eq!(ts[0], 0, "BEGIN: {entries:?}");
    assert_ne!(ts[1], 0, "{entries:?}");
    assert_eq!(ts[2], ts[1], "COMMIT keeps its transaction: {entries:?}");
    assert_eq!(ts[3], 0, "{entries:?}");
    assert_ne!(ts[4], 0, "{entries:?}");
    assert_eq!(ts[5], ts[4], "ROLLBACK keeps its transaction: {entries:?}");
    assert_eq!(ts[6], 0, "{entries:?}");
    assert_ne!(ts[7], 0, "{entries:?}");
    assert_eq!(
        ts[8], ts[7],
        "an implicit commit keeps the ended transaction: {entries:?}"
    );
    assert_ne!(ts[9], 0, "{entries:?}");
    assert_ne!(ts[9], ts[7], "the BEGIN's own transaction: {entries:?}");
    assert_eq!(ts[10], 0, "no transaction: {entries:?}");
}

/// Go `builtinGreatestStringSig.vecEvalString` (`builtinLeastStringSig`)
/// ping-pongs a projection's `result` with two buffers: `result` takes the
/// first argument (a computed one appends its rows), receives each even
/// step's running value after a `ReserveString(n)`, and for an even argument
/// count ends with the last step copied in (`src.CopyConstruct(result)`);
/// `builtinGreatestCmpStringAsTimeSig` evaluates every argument into
/// `result` before appending its values. Its capacity follows those appends,
/// not one append per row of the call's value. A Go testkit
/// probe of each statement (100 rows, one projection worker so the charges
/// do not depend on the workers' timing, the connection's allocator with an
/// unpooled result chunk) measured the statement tracker's `MaxConsumed`
/// (the slow log's `Mem_max`).
#[test]
fn a_string_extremum_projection_peaks_like_gos_ping_pong() {
    for (query, go_mem_max) in [
        ("SELECT greatest(c, concat(c, repeat('x', 30))), a+1 FROM p", "8237"),
        ("SELECT greatest(c, 'a', concat('t', c, repeat('x', 40)), 'b'), a+1 FROM p", "10157"),
        ("SELECT least(concat('a', c, repeat('x', 40)), concat('b', c), 'zzz', 'a'), a+1 FROM p", "10066"),
        ("SELECT least(c, concat('a', c, repeat('x', 40)), 'a'), a+1 FROM p", "5581"),
        ("SELECT greatest(concat(c, repeat('x', 30)), c), a+1 FROM p", "8786"),
        ("SELECT least(concat(c, repeat('x', 30)), concat(c, repeat('y', 30))), a+1 FROM p", "8786"),
        ("SELECT greatest(c, f), a+1 FROM p", "8501"),
    ] {
        let dir = log_dir("string-extremum-mem-max");
        let (slow, _) = install_loggers(&dir);
        let mut session = Session::new();
        session
            .run("CREATE TABLE p (a INT PRIMARY KEY, b INT, c VARCHAR(20), d DECIMAL(10,2), e DOUBLE, f DATETIME, g BIGINT UNSIGNED)")
            .unwrap();
        let values: Vec<String> = (1..=100)
            .map(|i| {
                let b = if i % 10 == 0 { "NULL".to_owned() } else { i.to_string() };
                format!("({i},{b},'s{i}',{i}.25,{i}.5,'2024-01-{:02} 10:00:00',{})", i % 28 + 1, i * 3)
            })
            .collect();
        session.run(&format!("INSERT INTO p VALUES {}", values.join(","))).unwrap();
        session.run("SET tidb_executor_concurrency = 1").unwrap();
        session
            .run("SET GLOBAL tidb_slow_log_threshold = 0")
            .unwrap();
        session.run(query).unwrap();
        let log = read(&slow);
        assert_eq!(
            field(&entry_for(&log, query), "Mem_max").as_deref(),
            Some(go_mem_max),
            "{query}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Go `PhysicalHashAgg.ToPB` / `AggFuncToPBExpr` for an index lookup's
/// table-side partial aggregate: each partial function carries its
/// descriptor's type (a COUNT's NOT NULL binary longlong, an AVG split into
/// `TypeInfer`'s COUNT and `TypeInfer4AvgSum`'s SUM), `Aggregation.Streamed`
/// is encoded as `false`, and the executor carries the session's
/// `tiflash_fine_grained_shuffle_batch_size`, so each task's `dagPB.Size()`
/// and the statement's peak are Go's to the byte.
///
/// A clustered or partitioned table's tasks push the aggregate too, each
/// reading its handles' `TableHandlesToKVRanges` in its own partition.
///
/// The figures are Go's under `tidb_executor_concurrency = 1` with the table
/// at id 129 (each id past 127 is one more varint byte in every task's
/// `dagPB.Size()`), where the
/// root `HashAgg` runs unparallel. Under the default its partial worker
/// releases its chunk right after handing its groups to the final workers
/// (`finalizeWorkerProcess`, then `memTracker.Consume(-w.chk.MemoryUsage())`)
/// while a final worker charges a group's partial results, so the peak is
/// one group higher whenever the final worker gets there first -- in Go as
/// here (Go's usual schedule at table id 117: 17916, 27298, 21026, 32709, 42091, 35819,
/// 28230).
#[test]
fn an_index_lookups_partial_aggregate_request_peaks_like_go() {
    // Byte counts pinned from Go's classic kernel: NextGen keys carry the
    // keyspace prefix, so every buffered key is four bytes longer.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    for (table, query, go_mem_max) in [
        ("int", "SELECT count(c) FROM t USE INDEX(b) WHERE b > 1", "6433"),
        ("int", "SELECT c, count(c) FROM t USE INDEX(b) WHERE b > 1 GROUP BY c", "8889"),
        ("int", "SELECT avg(c) FROM t USE INDEX(b) WHERE b > 1", "9443"),
        ("clustered", "SELECT count(c) FROM t USE INDEX(b) WHERE b > 1", "21226"),
        ("clustered", "SELECT c, count(c) FROM t USE INDEX(b) WHERE b > 1 GROUP BY c", "23682"),
        ("clustered", "SELECT avg(c) FROM t USE INDEX(b) WHERE b > 1", "24236"),
        ("partitioned", "SELECT count(c) FROM t USE INDEX(b) WHERE b > 1", "16756"),
    ] {
        let dir = log_dir("partial-aggregate-mem-max");
        let (slow, _) = install_loggers(&dir);
        let mut session = Session::new();
        let values = if table == "clustered" {
            session
                .run("CREATE TABLE t (a VARCHAR(10) PRIMARY KEY CLUSTERED, b INT, c INT, KEY (b))")
                .unwrap();
            (1..=100).map(|x| format!("('k{x}', {x}, {})", x % 5)).collect::<Vec<_>>().join(", ")
        } else {
            let partitioned = if table == "partitioned" { " PARTITION BY HASH(a) PARTITIONS 2" } else { "" };
            session
                .run(&format!("CREATE TABLE t (a INT PRIMARY KEY, b INT, c INT, KEY (b)){partitioned}"))
                .unwrap();
            (1..=100).map(|x| format!("({x}, {x}, {})", x % 5)).collect::<Vec<_>>().join(", ")
        };
        session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
        session.run("SET tidb_executor_concurrency = 1").unwrap();
        session.run("SET GLOBAL tidb_slow_log_threshold = 0").unwrap();
        let rows = row_text(session.run(query));
        if query.starts_with("SELECT count") {
            assert_eq!(rows, vec![vec!["99"]], "{query}");
        }
        let log = read(&slow);
        assert_eq!(
            field(&entry_for(&log, query), "Mem_max").as_deref(),
            Some(go_mem_max),
            "{table} {query}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A global index lookup's statement peak, Go's to the byte (a Go testkit
/// probe of `StmtCtx.MemTracker.MaxConsumed()`): `SELECT * FROM t USE
/// INDEX(ub) WHERE b > 1` 18961 on every run; with `ORDER BY b`, 50207 or
/// 57615, the two values Go's racing index and table workers give (the
/// table at id 129, Go master's first user table).
#[test]
fn a_global_index_lookup_peaks_like_go() {
    // Byte counts pinned from Go's classic kernel: NextGen keys carry the
    // keyspace prefix, so every buffered key is four bytes longer.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let dir = log_dir("global-index-lookup-mem-max");
    let (slow, _) = install_loggers(&dir);
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT, b INT, c INT, PRIMARY KEY (a) NONCLUSTERED, UNIQUE KEY ub (b) GLOBAL) PARTITION BY HASH(a) PARTITIONS 2")
        .unwrap();
    let values = (1..=100).map(|x| format!("({x}, {x}, {})", x % 5)).collect::<Vec<_>>().join(", ");
    session.run(&format!("INSERT INTO t VALUES {values}")).unwrap();
    session.run("SET GLOBAL tidb_slow_log_threshold = 0").unwrap();
    for (query, go_peaks) in [
        ("SELECT * FROM t USE INDEX(ub) WHERE b > 1", &["18961"][..]),
        ("SELECT * FROM t USE INDEX(ub) WHERE b > 1 ORDER BY b", &["50207", "57615"][..]),
    ] {
        assert_eq!(row_text(session.run(query)).len(), 99, "{query}");
        let log = read(&slow);
        let entry = entry_for(&log, query);
        let peak: String = field(&entry, "Mem_max").map(|peak| peak.to_string()).unwrap_or_default();
        assert!(go_peaks.iter().any(|go| *go == peak), "{query}: {peak}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Go `ExecStmt.FinishExecuteStmt` logs an `EXECUTE` with the prepared
/// statement's plan: its digest, and `Plan_from_cache` once the cached plan
/// serves it (`SlowLogFormat` writes `FoundInPlanCache`).
#[test]
fn an_execute_logs_the_cached_plan_it_ran() {
    let dir = log_dir("execute-plan");
    let (slow, _) = install_loggers(&dir);
    let mut session = Session::new();
    for sql in [
        "SET GLOBAL tidb_slow_log_threshold = 0",
        "CREATE TABLE slow_e (a INT PRIMARY KEY, b INT, KEY (b))",
        "INSERT INTO slow_e VALUES (1, 1), (2, 2)",
        "PREPARE s FROM 'SELECT * FROM slow_e WHERE b = ?'",
        "SET @x = 1",
        "EXECUTE s USING @x",
        "EXECUTE s USING @x",
    ] {
        session.run(sql).unwrap();
    }
    assert_eq!(one(&mut session, "SELECT @@last_plan_from_cache"), "1");
    let log = read(&slow);
    let start = log
        .match_indices("# Time: ")
        .map(|(at, _)| at)
        .filter(|&at| log[at..].split("\n# Time: ").next().unwrap().contains("slow_e WHERE b"))
        .last()
        .unwrap_or_else(|| panic!("no EXECUTE entry: {log}"));
    let entry = log[start..].split("\n# Time: ").next().unwrap();
    assert_eq!(field(entry, "Plan_from_cache"), Some("true"), "{entry}");
    assert!(field(entry, "Plan_digest").is_some_and(|digest| !digest.is_empty()), "{entry}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Go `executor/slow_query_sql_test.go` `TestSlowQueryInMemoryOriginalQuery`:
/// under `tidb_redact_log`, a directly executed SELECT keeps its plaintext in
/// the process cache, read back as `In_memory_original_query`; prepared
/// executions and lines never cached stay empty, and turning redaction off
/// stops inserts without hiding what was cached.
#[test]
fn slow_query_in_memory_original_query() {
    tidb_executor::slow_query_cache::start_slow_query_cache();
    let dir = log_dir("in-memory-original-query");
    let (slow, _) = install_loggers(&dir);
    let mut tk = Session::new();
    tk.run(&format!("set @@tidb_slow_query_file='{slow}'")).unwrap();
    tk.run("set tidb_slow_log_threshold=0").unwrap();
    tk.run("set @@global.tidb_redact_log=on").unwrap();

    assert_eq!(
        one(
            &mut tk,
            "select count(*) from information_schema.columns where table_name in ('SLOW_QUERY', \
             'CLUSTER_SLOW_QUERY') and binary column_name = 'In_memory_original_query'",
        ),
        // Go master c4994b2578d: the table names are matched under the
        // column's collation (gorun-master: 0 for the lowercase names).
        "2"
    );
    assert_eq!(
        one(
            &mut tk,
            "select count(*) from information_schema.columns where table_name in ('slow_query', \
             'cluster_slow_query') and lower(column_name) = 'unredacted_query'",
        ),
        "0"
    );

    tk.run("prepare no_cache from 'select 246813579 + 1'").unwrap();
    assert_eq!(one(&mut tk, "execute no_cache"), "246813580");
    tk.run("deallocate prepare no_cache").unwrap();
    let prepared = crate::tests_support::prepare_binary(&mut tk, "select 246813579 - 1");
    crate::tests_support::execute_binary(&mut tk, &prepared, &[]);

    tk.run("select 123456789").unwrap();
    // Avoid ORDER BY time DESC LIMIT. That limit is pushed into the slow-log
    // reader and would hide the target row once newer statements are logged.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    let target = "select query, in_memory_original_query from information_schema.slow_query \
                  where in_memory_original_query = 'select 123456789'";
    loop {
        let _ = tidb_logutil::sync();
        let rows = row_text(tk.run(target));
        if rows == [["select ?;", "select 123456789"]] {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "{rows:?}");
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(50));
    }
    // The direct SELECT above also drains any earlier writes through the FIFO
    // cache channel, so these misses cannot be caused by pending async writes.
    assert_eq!(
        row_text(tk.run(
            "select prepared, query, in_memory_original_query from information_schema.slow_query \
             where prepared = 1 order by query"
        )),
        [["1", "select ? + ?;", ""], ["1", "select ? - ?;", ""]]
    );
    // A slow-log line that was never cached stays empty in
    // in_memory_original_query. Go appends it through a second file handle;
    // here it goes through the slow-query logger: the logger created the
    // file without O_APPEND (as lumberjack's `openNew` does), so with the
    // instance-wide threshold at 0 a background statement's entry written
    // right after a foreign append lands at the logger's own offset and
    // overwrote it (9 of 96 parallel runs).
    tidb_logutil::slow_query_logger().warn("select disk_only_999;", &[]);
    assert_eq!(
        row_text(tk.run(
            "select query, in_memory_original_query from information_schema.slow_query \
             where query = 'select disk_only_999;'"
        )),
        [["select disk_only_999;", ""]]
    );

    // Turning tidb_redact_log off stops new inserts. A query cached while it
    // was on is still readable; the lookup does not consult the variable.
    tk.run("set @@global.tidb_redact_log=off").unwrap();
    assert_eq!(row_text(tk.run(target)), [["select ?;", "select 123456789"]]);
    // Redact off keeps the plaintext in query and leaves
    // in_memory_original_query empty.
    tk.run("select 987654321").unwrap();
    let _ = tidb_logutil::sync();
    assert_eq!(
        row_text(tk.run(
            "select query, in_memory_original_query from information_schema.slow_query \
             where query = 'select 987654321;'"
        )),
        [["select 987654321;", ""]]
    );
    tk.run("set tidb_slow_log_threshold=300").unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// Go `executor/slow_query_test.go` `TestSlowQueryCacheQueuesOnlySelect`
/// (`ExecStmt.isSlowQueryCacheable`), through the statements themselves:
/// only a directly executed plain SELECT is cached; TABLE, DML, a sensitive
/// SET, a set operation, EXPLAIN and EXECUTE are not. (A standalone VALUES
/// statement fails to plan, in Go as here.)
#[test]
fn slow_query_cache_queues_only_select() {
    tidb_executor::slow_query_cache::start_slow_query_cache();
    let dir = log_dir("cache-queues-only-select");
    let (slow, _) = install_loggers(&dir);
    let mut tk = Session::new();
    tk.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "localhost", "root", "%"));
    tk.run(&format!("set @@tidb_slow_query_file='{slow}'")).unwrap();
    tk.run("create table only_select (a int)").unwrap();
    tk.run("prepare only_select_ps from 'select 31 from only_select'").unwrap();
    tk.run("set tidb_slow_log_threshold = 0").unwrap();
    tk.run("set global tidb_redact_log = 'ON'").unwrap();
    for sql in [
        "table only_select",
        "insert into only_select values (12)",
        "set password = 'only_select_pw'",
        "select 13 union select 14",
        "explain select 15 from only_select",
        "execute only_select_ps",
        "select 16 from only_select",
    ] {
        tk.run(sql).unwrap();
    }
    tk.run("set global tidb_redact_log = 'OFF'").unwrap();
    // The last SELECT went through the FIFO cache channel after every other
    // statement's write would have.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        let _ = tidb_logutil::sync();
        let rows = row_text(tk.run(
            "select in_memory_original_query from information_schema.slow_query \
             where in_memory_original_query like '%only_select%' or in_memory_original_query like 'select 1_%'",
        ));
        if !rows.is_empty() {
            assert_eq!(rows, [["select 16 from only_select"]]);
            break;
        }
        assert!(std::time::Instant::now() < deadline, "the plain SELECT was never cached");
        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(20));
    }
    let _ = std::fs::remove_dir_all(&dir);
}



/// Go `TestReadPoolTaskDetailsInDiagnostics` (05b396fb663): TiKV's
/// read-pool task details reach `SLOW_QUERY.Read_pool_task_details` and
/// EXPLAIN ANALYZE's `read_pool:` for a point get, a batch point get and a
/// coprocessor task.
#[test]
fn read_pool_task_details_in_diagnostics() {
    use std::time::Duration;
    use tikv_client::proto::{coprocessor, kvrpcpb};

    let dir = log_dir("read-pool");
    let (slow, _) = install_loggers(&dir);
    let mut session = Session::new();
    session.run("use test").unwrap();
    session.run(&format!("set @@tidb_slow_query_file='{slow}'")).unwrap();
    session.run("set tidb_slow_log_threshold=0").unwrap();
    session.run("set tidb_enable_paging=0").unwrap();
    session.run("create table t_read_pool_details (id int primary key, v int)").unwrap();
    session.run("insert into t_read_pool_details values (1, 10), (2, 20), (3, 30)").unwrap();

    let nanos = |duration: Duration| duration.as_nanos() as u64;
    let ms = Duration::from_millis;
    let new_exec_details = move || {
        Box::new(kvrpcpb::ExecDetailsV2 {
            read_pool_task_details: Some(kvrpcpb::PoolTaskDetails {
                poll_count: 4,
                dispatch_count: 2,
                total_wall_nanos: nanos(ms(20)),
                total_queue_wait_nanos: nanos(ms(6)),
                max_queue_wait_nanos: nanos(ms(4)),
                min_queue_wait_nanos: nanos(ms(2)),
                total_wake_wait_nanos: nanos(ms(4)),
                max_wake_wait_nanos: nanos(ms(4)),
                min_wake_wait_nanos: nanos(ms(4)),
                fair_queue_enabled: true,
                total_fair_queue_waited_task_slices: 6,
                max_fair_queue_waited_task_slices: 4,
                min_fair_queue_waited_task_slices: 2,
                poll_cpu_nanos: nanos(ms(8)),
                max_poll_cpu_nanos: nanos(ms(3)),
                min_poll_cpu_nanos: nanos(ms(1)),
                poll_wall_nanos: nanos(ms(12)),
                max_poll_wall_nanos: nanos(ms(5)),
                min_poll_wall_nanos: nanos(ms(2)),
                ..Default::default()
            }),
            ..Default::default()
        })
    };
    session.set_store_response_hook(Some(std::sync::Arc::new(move |_, response| {
        if let Some(get) = response.downcast_mut::<kvrpcpb::GetResponse>() {
            get.exec_details_v2 = Some(new_exec_details());
        } else if let Some(batch) = response.downcast_mut::<kvrpcpb::BatchGetResponse>() {
            batch.exec_details_v2 = Some(new_exec_details());
        } else if let Some(cop) = response.downcast_mut::<coprocessor::Response>() {
            cop.exec_details_v2 = Some(new_exec_details());
        }
    })));

    let expected = "{tasks:1, poll_count:{total:4, avg:4, max:4, min:4}, \
        dispatch_count:{total:2, max:2, min:2}, \
        task_wall_time:{total:20ms, avg:20ms, max:20ms, min:20ms}, \
        queue_wait:{total:6ms, avg:3ms, max:4ms, min:2ms}, \
        wake_wait:{total:4ms, avg:4ms, max:4ms, min:4ms}, \
        fair_queue:{enabled:true, waited_task_slices:{total:6, avg:3, max:4, min:2}}, \
        poll_cpu:{total:8ms, avg:2ms, max:3ms, min:1ms}, \
        poll_wall:{total:12ms, avg:3ms, max:5ms, min:2ms}}";
    for (name, plan, sql) in [
        ("point get", "Point_Get", "select /* read_pool_point_get */ * from t_read_pool_details where id = 1"),
        ("batch point get", "Batch_Point_Get", "select /* read_pool_batch_point_get */ * from t_read_pool_details where id in (1, 2)"),
        ("cop task", "TableReader", "select /* read_pool_cop */ * from t_read_pool_details where v >= 10"),
    ] {
        let explain = row_text(session.run(&format!("explain {sql}")));
        assert!(explain.iter().any(|row| row[0].contains(plan)), "{name}: {explain:?}");
        session.run(sql).unwrap();
        let _ = tidb_logutil::sync();
        let details = one(
            &mut session,
            &format!(
                "select read_pool_task_details from information_schema.slow_query \
                 where query = '{sql};' order by time desc limit 1"
            ),
        );
        assert_eq!(details, expected, "{name}");
        let rows = row_text(session.run(&format!("explain analyze {sql}")));
        assert!(
            rows.iter().any(|row| row[5].contains(&format!("read_pool:{expected}"))),
            "{name}: read-pool task details not found in EXPLAIN ANALYZE output: {rows:?}"
        );
    }
    session.set_store_response_hook(None);
}
