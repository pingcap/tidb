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
//! `PLAN REPLAYER DUMP` and the domain's plan replayer handle: Go
//! `pkg/domain/plan_replayer_handle_test.go`, `plan_replayer_test.go` and
//! `plan_replayer_slow_log_test.go`, and dumps whose answer Go's code gives.

use std::collections::BTreeMap;

use super::sql_kit::*;
use super::*;

/// Go `extstore.SetGlobalExtStorageForTest(storage)` over `t.TempDir()`.
struct ReplayerDir(std::path::PathBuf);

impl ReplayerDir {
    fn new(name: &str) -> Self {
        let base = std::env::temp_dir().join(format!("{name}-{}", std::process::id()));
        let storage = tidb_objstore::LocalStorage::new(&base.to_string_lossy()).unwrap();
        tidb_planner_extstore::set_global_ext_storage_for_test(Some(Arc::new(storage)));
        Self(base)
    }

    fn files(&self) -> usize {
        std::fs::read_dir(self.0.join("replayer")).map_or(0, |dir| dir.count())
    }

    /// The archive the one-row answer of `sql` names.
    fn dump(&self, tk: &mut Session, sql: &str) -> BTreeMap<String, String> {
        let token = q(tk, sql)[0].last().unwrap().clone();
        let archive = std::fs::read(self.0.join("replayer").join(token)).expect("the archive is written");
        let text = |(name, bytes)| (name, String::from_utf8(bytes).unwrap());
        tidb_replayer::zip::read_zip(&archive).unwrap().into_iter().map(text).collect()
    }
}

impl Drop for ReplayerDir {
    fn drop(&mut self) {
        tidb_planner_extstore::set_global_ext_storage_for_test(None);
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Go dumps the statement's own parse: `"t"` stays a table under ANSI_QUOTES.
#[test]
fn a_dump_keeps_the_sessions_sql_mode() {
    let dir = ReplayerDir::new("replayer-sql-mode");
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2296);
    exec_all(&mut tk, &["create table t (a int)", "set sql_mode = 'ANSI_QUOTES'"]);
    for sql in ["plan replayer dump explain select * from \"t\"", "plan replayer dump explain ('select * from \"t\"')"] {
        let files = dir.dump(&mut tk, sql);
        assert!(files.contains_key("schema/test.t.schema.txt"), "{sql}: {:?}", files.keys());
        assert!(files["explain.txt"].contains("TableReader"), "{sql}: {}", files["explain.txt"]);
    }
}

/// Go `findFK` returns the error of a referenced table that does not exist.
#[test]
fn a_foreign_key_to_a_missing_table_fails_the_dump() {
    let _dir = ReplayerDir::new("replayer-missing-parent");
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2297);
    exec_all(&mut tk, &[
        "set @@foreign_key_checks = 0",
        "create table child (a int, key (a), foreign key (a) references missing (id))",
    ]);
    assert_eq!(
        error(&mut tk, "plan replayer dump explain select * from child").message,
        "plan replayer: invalid SQL text, err: [schema:1146]Table 'test.missing' doesn't exist"
    );
    assert!(q(&mut tk, "select * from mysql.plan_replayer_status").is_empty());
}

/// Go `buildPlanReplayer` parses a statement list before the dump's file is
/// made.
#[test]
fn a_statement_list_is_parsed_before_its_file_is_made() {
    let dir = ReplayerDir::new("replayer-list");
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2298);
    exec_all(&mut tk, &["create table t (a int)"]);
    let message = error(&mut tk, "plan replayer dump explain ('select * from t', 'selec 1')").message;
    assert!(message.starts_with("plan replayer: failed to parse SQL: selec 1, error: [parser:1064]"), "{message}");
    assert_eq!(dir.files(), 0);
}

/// Go `dumpExplain`: a failed EXPLAIN does not fail the dump; its error is in
/// `errors.txt` and its file stays empty.
#[test]
fn a_failed_explain_is_written_to_the_errors_file() {
    let dir = ReplayerDir::new("replayer-errors");
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2299);
    exec_all(&mut tk, &["create table t (a int)"]);
    let files = dir.dump(&mut tk, "plan replayer dump explain select nosuch from t");
    assert_eq!(files["errors.txt"], "[planner:1054]Unknown column 'nosuch' in 'field list'\n");
    assert_eq!(files.get("explain.txt").map(String::as_str), Some(""));
}

/// Go `GetPhysicalTableStats` answers a table without statistics with its
/// pseudo table, whose state the dump writes too.
#[test]
fn a_table_without_statistics_has_its_status_file() {
    let dir = ReplayerDir::new("replayer-stats-mem");
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2300);
    exec_all(&mut tk, &["create table t (a int, key ia (a))"]);
    let files = dir.dump(&mut tk, "plan replayer dump explain select * from t");
    assert_eq!(
        files.get("statsMem/test.t.txt").map(String::as_str),
        Some("[INDEX]\nia=unInitialized\n[COLUMN]\na=unInitialized\n")
    );
}

/// Go `TestPlanReplayerHandleCollectTask`.
#[test]
fn test_plan_replayer_handle_collect_task() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2301);
    stack.factory.setup_plan_replayer_handle();
    let handle = stack.factory.get_plan_replayer_handle().unwrap();
    let task = |digest: &str| {
        format!("insert into mysql.plan_replayer_task (sql_digest, plan_digest) values ('{digest}','{digest}')")
    };
    let status = |column: &str| {
        format!("insert into mysql.plan_replayer_status (sql_digest, plan_digest, {column}, instance) values ('123','123','123','123')")
    };
    for (inserts, tasks) in [
        // assert 1 task
        (vec![task("123")], 1),
        // assert no task
        (vec![], 0),
        // assert 1 unhandled task
        (vec![task("123"), task("345"), status("token")], 1),
        // assert 2 unhandled task
        (vec![task("123"), task("345"), status("fail_reason")], 2),
    ] {
        exec_all(&mut tk, &["delete from mysql.plan_replayer_task", "delete from mysql.plan_replayer_status"]);
        for insert in &inserts {
            exec_all(&mut tk, &[insert]);
        }
        handle.collect_plan_replayer_task().unwrap();
        assert_eq!(handle.get_tasks().len(), tasks, "{inserts:?}");
    }
}

/// The digests of `sql`, a statement `tk` ran.
fn digests(tk: &mut Session, sql: &str) -> (String, String) {
    let sql_digest = tidb_parser::normalize_digest(sql).1.as_str().to_owned();
    let summary = format!("select plan_digest from information_schema.statements_summary where digest = '{sql_digest}'");
    let plan_digest = q(tk, &summary)[0][0].clone();
    (sql_digest, plan_digest)
}

/// Runs `sql` with its capture task registered, and handles the task it sends.
fn capture(stack: &UnistoreClusterStack, tk: &mut Session, sql: &str, sql_digest: &str, plan_digest: &str) {
    let handle = stack.factory.get_plan_replayer_handle().unwrap();
    exec_all(tk, &[
        "delete from mysql.plan_replayer_task",
        "delete from mysql.plan_replayer_status",
        &format!("insert into mysql.plan_replayer_task (sql_digest, plan_digest) values ('{sql_digest}','{plan_digest}')"),
    ]);
    handle.collect_plan_replayer_task().unwrap();
    assert_eq!(handle.get_tasks().len(), 1);
    exec_all(tk, &["SET @@tidb_enable_plan_replayer_capture = ON"]);
    // capture task and dump
    q(tk, sql);
    let mut task = handle.dump_handle().drain_task();
    let worker = stack.factory.get_plan_replayer_worker().unwrap();
    assert!(worker.handle_task_inner(&stack.factory, &mut task));
    assert_eq!(handle.dump_handle().get_task_status().get_running_task_status_len(), 0);
}

/// Go `TestPlanReplayerHandleDumpTask`.
#[test]
fn test_plan_replayer_handle_dump_task() {
    let _dir = ReplayerDir::new("replayer-dump-task");
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2302);
    stack.factory.setup_plan_replayer_handle();
    let handle = stack.factory.get_plan_replayer_handle().unwrap();
    exec_all(&mut tk, &["set global tidb_enable_stmt_summary = 1", "create table t(a int)"]);
    let sql = "select * from t";
    q(&mut tk, sql);
    let (sql_digest, plan_digest) = digests(&mut tk, sql);

    capture(&stack, &mut tk, sql, &sql_digest, &plan_digest);
    // assert memory task consumed
    assert!(handle.get_tasks().is_empty());
    // assert collect task again and no more memory task
    handle.collect_plan_replayer_task().unwrap();
    assert!(handle.get_tasks().is_empty());

    // clean the task and register task
    handle.dump_handle().get_task_status().clean_finished_task_status();
    capture(&stack, &mut tk, sql, &sql_digest, "*");
    // assert capture * task still remained
    assert_eq!(handle.get_tasks().len(), 1);
}

/// Go `TestInsertPlanReplayerStatus`: a statement with single quotes is
/// stored as it was written.
#[test]
fn test_insert_plan_replayer_status() {
    let _dir = ReplayerDir::new("replayer-status");
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2303);
    stack.factory.setup_plan_replayer_handle();
    exec_all(&mut tk, &[
        "set global tidb_enable_stmt_summary = 1",
        "CREATE TABLE tableA (columnA VARCHAR(255), columnB DATETIME, columnC VARCHAR(255))",
    ]);
    let sql = "\nSELECT * from tableA where SUBSTRING_INDEX(tableA.columnC, '_', 1) = tableA.columnA\n";
    q(&mut tk, sql);
    let (sql_digest, plan_digest) = digests(&mut tk, sql);
    capture(&stack, &mut tk, sql, &sql_digest, &plan_digest);
    assert!(stack.factory.get_plan_replayer_handle().unwrap().get_tasks().is_empty());
    let stored = q(&mut tk, &format!(
        "select origin_sql from mysql.plan_replayer_status where sql_digest = '{sql_digest}' and plan_digest = '{plan_digest}' and origin_sql is not null"
    ));
    assert_eq!(stored.len(), 1, "{stored:?}");
    assert_eq!(stored[0][0].trim(), sql.trim());
}

/// Go `TestPlanReplayerGC`.
#[test]
fn test_plan_replayer_gc() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2304);
    let dir = ReplayerDir::new("replayer-gc");
    stack.factory.setup_plan_replayer_handle();
    stack.factory.setup_dump_file_gc_checker();
    let name = format!("replayer_single_xxxxxx_{}.zip", chrono::Utc::now().timestamp_nanos_opt().unwrap());
    exec_all(&mut tk, &[&format!(
        "insert into mysql.plan_replayer_status(sql_digest, plan_digest, token, instance) values ('123','123','{name}','123')"
    )]);
    std::fs::create_dir_all(dir.0.join("replayer")).unwrap();
    std::fs::write(dir.0.join("replayer").join(&name), b"").unwrap();
    stack.factory.get_dump_file_gc_checker().gc_dump_files(chrono::Duration::zero(), chrono::Duration::zero());
    assert_eq!(q(&mut tk, "select count(*) from mysql.plan_replayer_status"), [["0"]]);
    assert_eq!(dir.files(), 0);
}

/// Go `TestPlanReplayerDifferentGC`: a capture's file lives longer than
/// another dump's.
#[test]
fn test_plan_replayer_different_gc() {
    let dir = ReplayerDir::new("replayer-different-gc");
    let hour = chrono::Duration::hours(1);
    let storage = tidb_planner_extstore::get_global_ext_storage().unwrap();
    let file = |is_capture: bool, age: chrono::Duration| {
        let time = (chrono::Utc::now() - age).timestamp_nanos_opt().unwrap();
        let _time = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/util/replayer/InjectPlanReplayerFileNameTimeField",
            &format!("return({time})"),
        );
        let (mut file, name) =
            tidb_replayer::generate_plan_replayer_file(storage.as_ref(), is_capture, false).unwrap();
        tidb_replayer::WriteCloser::close(&mut file).unwrap();
        dir.0.join("replayer").join(name)
    };
    let files = [
        file(true, hour * 7 * 25),
        file(true, hour * 7 * 23),
        file(false, hour * 2),
        file(false, chrono::Duration::zero()),
    ];
    let left = || files.each_ref().map(|file| file.exists());
    assert_eq!(left(), [true; 4]);
    let handler = tidb_domain_core::domain::plan_replayer::DumpFileGcChecker::new(
        std::time::Duration::ZERO,
        vec![tidb_replayer::get_plan_replayer_dir_name().to_owned()],
    );
    handler.gc_dump_files(hour, hour * 24 * 7);
    assert_eq!(left(), [false, true, false, true]);
    handler.gc_dump_files(chrono::Duration::zero(), chrono::Duration::zero());
    assert_eq!(left(), [false; 4]);
}

/// Go `TestPlanReplayerInternalQuery`: the statement summary leaves out the
/// collector's queries while it records no internal ones.
#[test]
fn test_plan_replayer_internal_query() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2305);
    stack.factory.setup_plan_replayer_handle();
    exec_all(&mut tk, &[
        "set global tidb_enable_stmt_summary = 1",
        "set global tidb_stmt_summary_refresh_interval = 3600",
        "insert into mysql.plan_replayer_task (sql_digest, plan_digest) values ('test_digest', 'test_plan')",
    ]);
    // With internal statements recorded the same query is there.
    for (internal, recorded) in [("0", "0"), ("1", "1")] {
        exec_all(&mut tk, &[&format!("set global tidb_stmt_summary_internal_query = {internal}")]);
        stack.factory.get_plan_replayer_handle().unwrap().collect_plan_replayer_task().unwrap();
        let count = q(&mut tk, "select count(*) from information_schema.statements_summary \
             where digest_text = 'select `sql_digest` , `plan_digest` from `mysql` . `plan_replayer_task`'");
        assert_eq!(count, [[recorded]], "tidb_stmt_summary_internal_query = {internal}");
    }
}
