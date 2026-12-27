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

//! Statements about the protocol and the status server whose answers differed from Go's
//! (`testdata/fix_a16_go.txt`, each section run on Go master).

use super::sql_kit::{answer, error, exec_all, go_answers, session, Logged};
use super::*;
use crate::domain::cluster_session_node::do_bootstrap_sql_file;
use tidb_config::config_tree::config::{get_global_config, store_global_config, update_global};

go_answers! { "fix_a16_go.txt":
    /// Either side of a full outer join answers NULL for a column its table
    /// declares NOT NULL, also after column pruning has rebuilt the schema.
    a_full_outer_join_answers_null_for_not_null_columns,
    /// A join above it derives `IS NOT NULL` for a key that side declares NOT NULL.
    a_join_above_a_full_outer_join_filters_its_null_keys,
    /// ALTER TABLE … RENAME to an unqualified name needs a current database
    /// before the table is looked up or its privileges are checked.
    a_rename_without_a_database_is_refused_before_the_table_is_looked_up,
}

/// The configuration's `initialize-sql-file` over a file holding `text`; both
/// go back when it is dropped, as in Go's tests.
struct InitializeSqlFile(std::path::PathBuf, Arc<tidb_config::config_tree::config::Config>);

impl InitializeSqlFile {
    fn new(text: &str) -> Self {
        let path = std::env::temp_dir().join(format!("a16-init-{}.sql", std::process::id()));
        std::fs::write(&path, text).unwrap();
        let name = path.to_string_lossy().into_owned();
        let restore = Self(path, get_global_config().into());
        update_global(|conf| conf.initialize_sql_file = name);
        restore
    }
}

impl Drop for InitializeSqlFile {
    fn drop(&mut self) {
        store_global_config(self.1.clone());
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Go `TestEmptyInitSQLFile`, `TestInitSystemVariable`, `TestInitUsers` and
/// `TestErrorHappenWhileInit` (`pkg/session/test/session_test.go`): the file's
/// statements run, one that fails does not stop the rest, and a file that
/// cannot be read or parsed is an error.
#[test]
fn the_initialize_sql_file_runs_like_go() {
    let (stack, _users) = cop_backed_stack();
    assert_eq!(do_bootstrap_sql_file(&stack.factory), Ok(()), "no file is configured");
    {
        let file = InitializeSqlFile::new("create table test.t (c in);");
        assert_eq!(do_bootstrap_sql_file(&stack.factory).unwrap_err().0, "unable to parse InitializeSQLFile");
        std::fs::remove_file(&file.0).unwrap();
        assert_eq!(do_bootstrap_sql_file(&stack.factory).unwrap_err().0, "unable to read InitializeSQLFile");
    }
    let _file = InitializeSqlFile::new(
        "CREATE DATABASE initsqlfiletest;
SET GLOBAL tidb_enable_noop_variables = OFF;
create table test.t (c int);
insert into test.t values (\"abc\"); -- invalid statement
CREATE USER cloud_admin;
GRANT BACKUP_ADMIN, RESTORE_ADMIN ON *.* TO 'cloud_admin'@'%';
DROP USER root;
",
    );
    assert_eq!(do_bootstrap_sql_file(&stack.factory), Ok(()));
    let mut session = stack.factory.open_system_session().unwrap();
    assert_eq!(
        rows(&mut session, "select schema_name from information_schema.schemata where schema_name = 'initsqlfiletest'").len(),
        1
    );
    assert_eq!(rows(&mut session, "select * from test.t").len(), 0);
    assert_eq!(rows(&mut session, "select user from mysql.user where user = 'cloud_admin'").len(), 1);
    assert_eq!(rows(&mut session, "select user from mysql.user where user = 'root'").len(), 0);
    assert_eq!(
        rows(
            &mut session,
            "select variable_value from mysql.global_variables where variable_name = 'tidb_enable_noop_variables' and variable_value = 'OFF'",
        )
        .len(),
        1
    );
}

/// Go `ExecuteStmt` logs a statement that does not compile as "compile SQL
/// failed" and records nothing else about it; one whose run fails is "run
/// statement failed" and enters the statement summary. Which is which, and
/// which failures log nothing, is a Go master server's answer.
#[test]
fn a_failed_statement_is_logged_and_recorded_as_in_go() {
    const COMPILE: &str = "compile SQL failed";
    const RUN: &str = "run statement failed";
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 7116);
    exec_all(&mut tk, &["create table fl (id int primary key, v int, key(v))", "insert into fl values (1,1),(2,2),(3,3)"]);
    let logged = Logged::new();
    let mut seen = logged.0.string().len();
    for (sql, expected) in [
        ("select * from missing", &[COMPILE][..]),
        ("create table fl (id int)", &[RUN]),
        ("create table fl2 like missing", &[COMPILE]),
        ("create view fv as select nope from fl", &[COMPILE]),
        ("drop table missing", &[RUN]),
        ("show columns from missing", &[COMPILE]),
        ("show create table missing", &[COMPILE]),
        ("show variables where nope = 1", &[COMPILE]),
        ("analyze table missing", &[COMPILE]),
        ("admin check table missing", &[COMPILE]),
        ("admin check index fl nope", &[COMPILE]),
        ("admin checksum table missing", &[COMPILE]),
        ("admin show ddl jobs 5 where nope = 1", &[COMPILE]),
        ("explain select nope from fl", &[COMPILE]),
        ("explain format='bogus' select 1", &[COMPILE]),
        ("trace format='bogus' select 1", &[COMPILE]),
        ("explain for connection 99999", &[COMPILE]),
        ("do nope", &[COMPILE]),
        ("split table missing between (0) and (10) regions 2", &[COMPILE]),
        ("lock stats missing", &[COMPILE]),
        ("create global binding for select * from missing using select * from missing", &[RUN]),
        // Go refuses an unknown name before it compiles.
        ("execute nos", &[]),
        // A duplicate key is `ErrIsNoisy`.
        ("insert into fl values (1,1)", &[]),
        ("insert into fl values (9,'abc')", &[RUN]),
        ("update fl set v = 'abc'", &[RUN]),
    ] {
        error(&mut tk, sql);
        assert_eq!(logged.take(&mut seen, 7116, &[COMPILE, RUN]), expected, "{sql}");
    }
    // Only what ran is in the summary.
    assert_eq!(
        answer(
            &mut tk,
            "select count(*) from information_schema.statements_summary where digest_text like '%`missing`%' \
             or digest_text like '%`nope`%' or digest_text like 'explain%'",
        ),
        "2",
        "DROP TABLE and CREATE BINDING"
    );
}

/// Go `doOneJob` and `runJobs` name each job of a BATCH statement; an unknown
/// resource group in a hint is a warning and a log line.
#[test]
fn a_batch_statement_and_a_resource_group_hint_log_as_in_go() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 7117);
    exec_all(&mut tk, &["create table bl (id int primary key, v int)", "insert into bl values (1,1),(2,2),(3,3)"]);
    let logged = Logged::new();
    let mut seen = logged.0.string().len();
    const START: &str = "start a Non-transactional DML";
    const DONE: &str = "Non-transactional DML SQL finished successfully";
    const JOB: &str = "Non-transactional DML SQL failed";
    const GROUP: &str = "Unknown resource group from hint";
    let all = [START, DONE, JOB, GROUP];
    rows(&mut tk, "batch on id limit 2 update bl set v = v + 1");
    assert_eq!(logged.take(&mut seen, 7117, &all), [START, DONE, START, DONE]);
    error(&mut tk, "batch on id limit 2 update bl set v = 'abc'");
    assert_eq!(logged.take(&mut seen, 7117, &all), [START, JOB]);
    rows(&mut tk, "select /*+ resource_group(nogroup) */ 1");
    assert_eq!(logged.take(&mut seen, 7117, &all), [GROUP]);
}

/// Go `PrepareExec.Next` of the binary protocol opens the prepared
/// statement's context: the next statement reads its warnings, plan origin
/// and row count, not those of the statement before. A text that does not
/// parse leaves its own error alone, and one that is not a single statement
/// leaves everything. The answers are a Go server's.
#[test]
fn a_binary_prepare_opens_a_statement_context_as_in_go() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    exec_all(&mut tk, &["create table cf (a int primary key, b int)", "insert into cf values (1,1),(2,2),(3,3)"]);
    let skipped = "Warning|1105|skip prepared plan-cache: not a SELECT/UPDATE/INSERT/DELETE/SET statement";
    let truncated = "Warning|1292|Truncated incorrect INTEGER value: 'x'";
    let multiple = Some((8115, "Can not prepare multiple statements"));
    for (prepared, refused, rows, counts, warnings, from_cache) in [
        ("select a from cf where b>?", None, "-1", "0|0", "", "0"),
        ("select a from cf limit ?", None, "-1", "0|0", "", "0"),
        ("select * from nope", Some((1146, "Table 'test.nope' doesn't exist")), "-1", "0|0", "", "0"),
        ("update cf set b=1 where a=9", None, "0", "0|0", "", "0"),
        ("begin", None, "0", "1|0", skipped, "0"),
        ("create table zz(a int)", None, "0", "1|0", skipped, "0"),
        (
            "selec 1",
            Some((1064, "")),
            "3",
            "1|1",
            "Error|1105|line 1 column 5 near \"selec 1\" ",
            "1",
        ),
        ("select 1;select 2", multiple, "3", "2|0", truncated, "1"),
        ("", multiple, "3", "2|0", truncated, "1"),
    ] {
        let mut read_after = |before: &str, read: &str| {
            answer(&mut tk, before);
            let answered = tk.node_conn().prepare_general(prepared).map(drop);
            match (answered, refused) {
                (Ok(()), None) => {}
                (Err(error), Some((code, message))) => {
                    assert_eq!(error.code, code, "{prepared}");
                    assert!(message.is_empty() || error.message == message, "{prepared}: {}", error.message);
                }
                (answered, refused) => panic!("{prepared}: {answered:?}, want {refused:?}"),
            }
            answer(&mut tk, read)
        };
        assert_eq!(read_after("update cf set b=b+1", "select row_count()"), rows, "{prepared}");
        let two = "select cast('x' as signed), cast('y' as signed)";
        assert_eq!(read_after(two, "select @@warning_count, @@error_count"), counts, "{prepared}");
        assert_eq!(read_after("select cast('x' as signed)", "show warnings"), warnings, "{prepared}");
        exec_all(&mut tk, &["prepare p from 'select b from cf where a=1 and b>0'", "execute p"]);
        let mut read_after = |before: &str, read: &str| {
            answer(&mut tk, before);
            drop(tk.node_conn().prepare_general(prepared));
            answer(&mut tk, read)
        };
        assert_eq!(read_after("execute p", "select @@last_plan_from_cache"), from_cache, "{prepared}");
    }
}

/// Go `session.String`, which the line of a failed statement carries: the
/// statement's transaction and the prepared statements of both protocols.
#[test]
fn a_failed_statements_line_describes_its_session_as_in_go() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 7117);
    exec_all(&mut tk, &["create table sj (a int primary key auto_increment, b int)", "prepare s1 from 'select 1'"]);
    let logged = Logged::new();
    let failed = |tk: &mut _| {
        let start = logged.0.string().len();
        error(tk, "insert into sj values (9, 99999999999)");
        let log = logged.0.string()[start..].to_owned();
        let line = log.lines().find(|line| line.contains("run statement failed")).unwrap_or_else(|| panic!("{log}"));
        let session = line.split_once("[session=\"").unwrap().1.split_once("}\"]").unwrap().0;
        session.replace("\\n", "").replace("\\\"", "\"").split_whitespace().collect::<String>()
    };
    exec_all(&mut tk, &["insert into sj (b) values (5)", "begin"]);
    let start_ts = answer(&mut tk, "select @@tidb_current_ts");
    let described = failed(&mut tk);
    let expected = format!(
        r#"{{"currDBName":"test","id":7117,"preparedStmtCount":1,"status":3,"strictMode":true,"txn":"{start_ts}","user":"#
    );
    assert!(described.starts_with(&expected), "{described}");
    exec_all(&mut tk, &["rollback"]);
    let described = failed(&mut tk);
    let expected = r#"{"currDBName":"test","id":7117,"preparedStmtCount":1,"status":2,"strictMode":true,"user":"#;
    assert!(described.starts_with(expected), "{described}");
}

/// Go `handleStmtFetch` clears the warnings, their counts and the chunk
/// allocator's flag of the statement before; the answers are a Go server's.
#[test]
fn a_cursor_fetch_leaves_no_state_of_the_statement_before() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    let state = "select @@warning_count, @@error_count, @@last_sql_use_alloc";
    let warned = "select cast('x' as signed)";
    answer(&mut tk, warned);
    assert!(answer(&mut tk, state).starts_with("1|0|"));
    answer(&mut tk, warned);
    tk.reset_context_to_fetch();
    assert_eq!(answer(&mut tk, state), "0|0|0");
}

/// Go `handleStmtFetch`: the CPU time of sending a cursor's rows is the
/// statement's.
#[test]
fn a_fetch_is_labelled_with_its_statement() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    let sql = "select a from (select 1 a union all select 2) t where a > ?";
    let statement = tk.node_conn().prepare_general(sql).unwrap();
    let digest = tidb_parser::normalize_digest(sql).1;
    for enabled in [false, true] {
        tidb_cpuprofile::labels::set_goroutine_labels(None);
        if enabled {
            tidb_topsql_state::enable_top_sql();
        }
        drop(tk.enter_fetched_statement(&statement));
        let labels = tidb_cpuprofile::labels::goroutine_labels();
        tidb_topsql_state::disable_top_sql();
        let labelled = labels.is_some_and(|labels| format!("{labels:?}").contains(&format!("{:?}", digest.as_str())));
        assert_eq!(labelled, enabled);
    }
}

/// Go `PessimisticRRTxnContextProvider.handleAfterPessimisticLockError`: a lock that failed for good is
/// rolled back in the background at its for-update timestamp, so the transaction's next lock is asked for at
/// a newer one, which that rollback cannot remove.
#[test]
fn a_lock_after_a_failed_one_has_a_newer_for_update_ts() {
    use tidb_executor::exec_stmt_observation::ExecStmtObservation as _;
    use tikv_client::proto::kvrpcpb::PessimisticLockRequest;
    let (stack, _users) = cop_backed_stack();
    let (mut holder, mut waiter) = (session(&stack, 1), session(&stack, 2));
    exec_all(&mut holder, &["create table test.fl (id int primary key, v int)", "insert into test.fl values (1, 1)"]);
    let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = Arc::clone(&asked);
    stack.rpc.set_send_hook(Some(Arc::new(move |request| {
        if let Some(request) = request.as_any().downcast_ref::<PessimisticLockRequest>() {
            sink.lock().unwrap().push((request.start_version, request.for_update_ts));
        }
    })));
    let locks = || std::mem::take(&mut *asked.lock().unwrap());
    // A point get locks while it runs, a scan after it.
    for predicate in ["id = 1", "v = 1"] {
        exec_all(&mut holder, &["begin pessimistic", "select * from test.fl where id = 1 for update"]);
        exec_all(&mut waiter, &["begin pessimistic"]);
        locks();
        let failure = error(&mut waiter, &format!("select * from test.fl where {predicate} for update nowait"));
        assert_eq!(failure.code, 3572, "{predicate}");
        exec_all(&mut holder, &["rollback"]);
        let failed = *locks().last().expect("the refused lock");
        exec_all(&mut waiter, &["select * from test.fl where id = 1 for update nowait"]);
        let taken = *locks().last().expect("the granted lock");
        exec_all(&mut waiter, &["rollback"]);
        assert_eq!(taken.0, failed.0, "one transaction");
        assert!(taken.1 > failed.1, "{predicate}: {taken:?} after {failed:?}");
    }
    // A statement that does not compile asked for no lock: Go returns its error before there is one to handle.
    exec_all(&mut waiter, &["begin pessimistic", "select * from test.fl where id = 1 for update"]);
    let before = waiter.txn_start_and_for_update_ts();
    for refused in ["select nope from test.fl for update", "update test.fl set nope = 1"] {
        assert_eq!(error(&mut waiter, refused).code, 1054);
        assert_eq!(waiter.txn_start_and_for_update_ts(), before, "{refused}");
    }
    exec_all(&mut waiter, &["rollback"]);
    stack.rpc.set_send_hook(None);
}
