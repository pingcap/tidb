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

//! What Go refuses, or does at a statement's edges, that its recorded answers
//! cannot show: they come from one session of a user with every privilege.

use super::sql_kit::{answer, exec_all, q, session};
use super::*;
use crate::domain::resultset_source::TryDetach;

fn login(stack: &UnistoreClusterStack, users: &ConfiguredUserStore, user: &str, connection_id: u64) -> Session {
    let salt = super::super::node_fixture::SALT;
    let identity = users
        .authenticate_native(user, "127.0.0.1", &salt, &super::super::node_fixture::scramble(b"pw", &salt))
        .unwrap_or_else(|_| panic!("{user} logs in"));
    stack
        .factory
        .open_session(super::super::node_fixture::session_context_with_identity(connection_id, identity))
        .expect("session opens")
}

/// The statements of `cases` whose answer does not start as given.
fn differences(tk: &mut Session, cases: &[(&str, &str)]) -> Vec<String> {
    cases
        .iter()
        .filter_map(|(sql, expected)| {
            let got = answer(tk, sql);
            (!got.starts_with(expected) || (expected.is_empty() && got.starts_with("ERR ")))
                .then(|| format!("{sql}\n    go:   {expected}\n    rust: {got}"))
        })
        .collect()
}

/// Go `preprocessor.tableByName`: "We should never leak that the table
/// doesn't exist" to a user without a privilege on it, whatever the statement.
#[test]
fn a_missing_table_is_not_revealed_without_a_privilege_on_it() {
    let (stack, users) = cop_backed_stack();
    let mut root = session(&stack, 970);
    exec_all(&mut root, &["create database pp", "create table pp.t (a int)", "create user lowp identified by 'pw'"]);
    let mut low = login(&stack, &users, "lowp", 971);
    let denied = |verb: &str| format!("ERR 1142 {verb} command denied to user 'lowp'@'%' for table 'nosuch'");
    let select = denied("SELECT");
    let mut wrong = differences(
        &mut low,
        &[
            ("desc pp.nosuch", &denied("SHOW")),
            ("select * from pp.nosuch", &select),
            ("set @a = (select 1 from pp.nosuch)", &select),
            ("select nextval(pp.nosuch)", &select),
        ],
    );
    for sql in [
        "show columns from pp.nosuch",
        "show index from pp.nosuch",
        "analyze table pp.nosuch",
        "drop stats pp.nosuch",
        "split table pp.nosuch between (0) and (100) regions 2",
        "show table pp.nosuch regions",
        "prepare p from 'select * from pp.nosuch'",
    ] {
        let got = answer(&mut low, sql);
        if !got.starts_with("ERR 1142 ") {
            wrong.push(format!("{sql}\n    rust: {got}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(answer(&mut root, "desc pp.nosuch").starts_with("ERR 1146 "));
}

/// Go `executorBuilder.hasLock`: a row lock anywhere in the plan makes the
/// statement a SELECT FOR UPDATE, which a low-resolution read refuses.
#[test]
fn nested_locking_reads_are_refused_at_a_low_resolution_timestamp() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 972);
    exec_all(
        &mut tk,
        &["create table u (a int primary key, b int)", "insert into u values (1, 1)", "set tidb_low_resolution_tso = 1", "begin"],
    );
    let refused = "ERR 1105 can not execute select for update statement when 'tidb_low_resolution_tso' is set";
    let wrong = differences(
        &mut tk,
        &[
            ("select * from u where a = 1 for update", refused),
            ("select * from (select * from u where a = 1 for update) x", refused),
            ("(select * from u where a = 1 for update) union (select 9, 9)", refused),
            ("with c as (select * from u for update) select * from c", refused),
            ("select * from u where a = 1", "1|1"),
        ],
    );
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Go `GrantExec`: CURRENT_USER is the session's own account.
#[test]
fn grant_to_current_user_names_the_session_account() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 973);
    exec_all(&mut tk, &["create table gc (a int)", "grant select on test.gc to current_user()"]);
    assert_eq!(q(&mut tk, "select user, table_priv from mysql.tables_priv where table_name = 'gc'"), [["root", "Select"]]);
}

/// Go `collectColumnGrant`: a column privilege shows for every account its
/// host pattern matches.
#[test]
fn show_grants_lists_column_privileges_of_a_matching_host() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 974);
    exec_all(
        &mut tk,
        &["create table cg (a int)", "create user cu@'%'", "create user cu@localhost", "grant select(a) on test.cg to cu@'%'"],
    );
    assert_eq!(
        q(&mut tk, "show grants for cu@localhost"),
        [["GRANT USAGE ON *.* TO `cu`@`localhost`"], ["GRANT SELECT(a) ON `test`.`cg` TO `cu`@`localhost`"]]
    );
}

/// Go `planner.checkReadOnly` over `ast.IsReadOnly`: what the read-only mode
/// lets a user without RESTRICTED_REPLICA_WRITER_ADMIN run.
#[test]
fn read_only_mode_admits_the_statements_go_admits() {
    let (stack, users) = cop_backed_stack();
    let mut root = session(&stack, 975);
    exec_all(
        &mut root,
        &["create table ro (a int primary key)", "create user rou identified by 'pw'", "grant select, update on test.* to rou"],
    );
    let mut tk = login(&stack, &users, "rou", 976);
    exec_all(&mut tk, &["use test", "prepare c from 'commit'", "begin"]);
    exec_all(&mut root, &["set global tidb_super_read_only = 1"]);
    let refused = "ERR 1836 Running in read-only mode";
    let wrong = differences(
        &mut tk,
        &[
            ("savepoint s", refused),
            ("release savepoint s", refused),
            ("execute c", refused),
            ("select * from ro for update skip locked", ""),
            ("select * from ro for update", refused),
            ("select * from ro", ""),
        ],
    );
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    exec_all(&mut root, &["set global tidb_super_read_only = 0", "set global tidb_restricted_read_only = 0"]);
}

/// Go `sequenceOperator.checkReadOnly`: a NEXTVAL registers its sequence with
/// the transaction, so `ALTER DATABASE ... READ ONLY = 1` waits for it, and
/// reads the flag of the latest schema.
#[test]
fn nextval_holds_a_read_only_database_until_its_transaction_ends() {
    let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return(true)");
    let (stack, _users) = cop_backed_stack();
    let factory = &stack.factory;
    let mut tk = session(&stack, 977);
    exec_all(&mut tk, &["create database sro", "create sequence sro.s", "begin", "select nextval(sro.s)"]);
    let (scanned, observed) = tidb_goruntime::chan::unbounded();
    let _scan = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/checkUncommittedTxns", move |ids| {
        if let Some(ids) = ids.downcast_ref::<std::collections::BTreeSet<i64>>() {
            let _ = scanned.send(ids.len());
        }
    });
    tidb_goruntime::thread::scope(|scope| {
        let alter = scope.spawn(|| {
            let mut other = factory.open_session(session_context(978)).expect("session opens");
            rows(&mut other, "alter database sro read only = 1");
        });
        let open = observed.recv_timeout(Duration::from_secs(10)).expect("the drain looks for open transactions");
        rows(&mut tk, "commit");
        alter.join().expect("ALTER finishes after COMMIT");
        assert_eq!(open, 1, "the drain did not see the transaction");
    });
    assert_eq!(answer(&mut tk, "select nextval(sro.s)"), "ERR 3989 Schema 'sro' is in read only mode.");
}

/// The same check runs at every NEXTVAL: a statement that started before the
/// database became read-only does not advance its sequence afterwards.
#[test]
fn nextval_reads_the_read_only_flag_when_it_runs() {
    let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return(true)");
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 985);
    let mut other = session(&stack, 986);
    exec_all(&mut other, &["create database sro", "create sequence sro.s", "do get_lock('sro', 1)"]);
    let running = "select count(*) from information_schema.processlist where id = 985 and info like 'select release_lock%'";
    tidb_goruntime::thread::scope(|scope| {
        let waiting =
            scope.spawn(|| answer(&mut tk, "select release_lock('sro') from dual where get_lock('sro', 30) = 1 and nextval(sro.s) > 0"));
        while q(&mut other, running) != [["1"]] {
            tidb_goruntime::proc::sleep(Duration::from_millis(5));
        }
        exec_all(&mut other, &["alter database sro read only = 1", "do release_lock('sro')"]);
        assert_eq!(waiting.join().expect("NEXTVAL answers"), "ERR 3989 Schema 'sro' is in read only mode.");
    });
}

/// Go `session.SetProcessInfo` publishes `SnapshotTS` for every command, Sleep
/// included, which holds the GC safe point below it.
#[test]
fn an_idle_session_publishes_its_snapshot() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 979);
    let mut other = session(&stack, 980);
    exec_all(
        &mut other,
        &["insert into mysql.tidb values ('tikv_gc_safe_point', '20060102-15:04:05 -0700', '') on duplicate key update variable_value = '20060102-15:04:05 -0700'"],
    );
    let start = "select txnstart <> '' from information_schema.processlist where id = 979";
    exec_all(&mut tk, &["set @@tidb_snapshot = now(6)"]);
    assert_eq!(q(&mut other, start), [["1"]]);
    exec_all(&mut tk, &["set @@tidb_snapshot = ''"]);
    assert_eq!(q(&mut other, start), [["0"]]);
}

/// Go `execStmtResult.TryDetach`: a statement that redacts its diagnostics
/// keeps its result set.
#[test]
fn a_result_set_over_a_masked_column_does_not_detach() {
    let (stack, users) = cop_backed_stack();
    let mut root = session(&stack, 981);
    exec_all(
        &mut root,
        &[
            "create table m (id int primary key, c varchar(100))",
            "insert into m values (1, 'secret')",
            "create masking policy p on m(c) as case when current_user() = 'root@%' then c else mask_full(c) end enable",
            "create user mu identified by 'pw'",
            "grant select on test.* to mu",
        ],
    );
    let mut tk = login(&stack, &users, "mu", 982);
    rows(&mut tk, "use test");
    for (sql, detaches) in [("select id from m where id > 0", true), ("select cast(c as signed) from m where id > 0", false)] {
        let mut result = tk.node_conn().execute(sql).expect(sql);
        assert_eq!(matches!(result.try_detach(), TryDetach::Detached(_)), detaches, "{sql}");
    }
}

/// Go `session.Close` waits `delay-clean-table-lock` before it releases the
/// session's table locks.
#[test]
fn a_closing_session_keeps_its_table_locks_for_the_configured_time() {
    tidb_config::config_tree::config::update_global(|config| {
        config.enable_table_lock = true;
        config.delay_clean_table_lock = 300;
    });
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 983);
    exec_all(&mut tk, &["create table tl (a int)", "lock tables tl write"]);
    let closed = std::time::Instant::now();
    drop(tk);
    assert!(closed.elapsed() >= Duration::from_millis(300), "released after {:?}", closed.elapsed());
}

/// Go `allocateHandleIDs` reports to the statement's allocator statistics for
/// `_tidb_rowid` too.
#[test]
fn explain_analyze_shows_the_row_id_allocation() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 984);
    rows(&mut tk, "create table ri (a int)");
    let plan = q(&mut tk, "explain analyze insert into ri values (1), (2)");
    assert!(plan[0].join(" ").contains("auto_id_allocator: {alloc_cnt: 1"), "{plan:?}");
}

/// Go `handleErr` names the column of a TIMESTAMP inside a daylight saving
/// gap for LOAD DATA too.
#[test]
fn load_data_reports_a_timestamp_in_a_daylight_saving_gap() {
    super::run_load_data_cases(
        &[
            ("ex", "create table dst (id int, a timestamp)", b"", "", ""),
            ("ex", "set time_zone = 'Europe/Amsterdam'", b"", "", ""),
            (
                "ld",
                "load data local infile '/tmp/dst.txt' into table dst",
                b"1\t2024-03-31 02:31:00\n",
                "ok affected=1 msg=\"Records: 1  Deleted: 0  Skipped: 0  Warnings: 1\"",
                "[[Warning 1292 Incorrect timestamp value: '2024-03-31 02:31:00' for column 'a' at row 1]]",
            ),
        ],
        985,
    );
}

/// Go `TiDBContext.ExecuteStmt` files with the statement's warnings the error
/// `ExecuteStmt` returned. An error of `Next` of an executor that answers rows
/// comes later and is not filed. Expected values: a Go server's.
#[test]
fn show_warnings_keeps_the_error_execute_stmt_returned() {
    use crate::domain::resultset_source::ResultSetSource as _;
    /// Runs `sql` as a connection does, up to its error and `SHOW WARNINGS`.
    fn run(tk: &mut Session, sql: &str) -> (u16, String, Vec<Vec<String>>) {
        let statement = tk.parse_at_statement_boundary(sql).expect(sql);
        let failure = match tk.node_conn().execute_stmt(sql, &statement) {
            Err(error) => (error.code, error.message),
            Ok(None) => (0, String::new()),
            Ok(Some(mut result)) => {
                let source = result.source();
                let failure = loop {
                    match source.next_batch(64) {
                        Ok(batch) if batch.is_empty() => break (0, String::new()),
                        Ok(_) => {}
                        Err(error) => break (error.code, error.message),
                    }
                };
                let _ = source.close();
                failure
            }
        };
        let statement = tk.parse_at_statement_boundary("show warnings").unwrap();
        let mut shown = tk.node_conn().execute_stmt("show warnings", &statement).unwrap().unwrap();
        let warnings = shown.source().next_batch(64).unwrap();
        let _ = shown.source().close();
        (failure.0, failure.1, displayed(warnings))
    }
    let (stack, _store) = cop_backed_stack();
    let mut tk = sql_kit::session(&stack, 5901);
    sql_kit::exec_all(&mut tk, &[
        "create table w1 (a int primary key, b varchar(20), c double)",
        "insert into w1 values (1, 'x', 1e308), (2, 'y', 1e308)",
    ]);
    let missing = "Table 'test.nosuch' doesn't exist";
    let range = "DOUBLE value is out of range in 'exp(710)'";
    let near = "Optimizer hint syntax error at line 1 column 14 near \"\" ";
    // The errors of `Next`.
    for (sql, code, message) in [
        ("show create user nosuch", 1396, ""),
        ("show create placement policy p9", 8239, ""),
        ("show create resource group g9", 8249, ""),
        ("show create database d9", 1049, "Unknown database 'd9'"),
        ("show grants for nosuch", 1141, ""),
        ("show tables from nosuchdb", 1049, "Unknown database 'nosuchdb'"),
        ("admin show ddl jobs where exp(710) > 1", 1690, range),
        ("explain analyze select exp(710)", 1690, range),
        ("explain explore 'nosuch'", 1105, "failed to normalize the SQL: line 1 column 6 near \"nosuch\" "),
        ("explain explore 'select 1 from'", 1105, "failed to normalize the SQL: line 1 column 13 near \"\" "),
        ("explain explore select 1", 1064, near),
        ("query watch add resource group nosuch sql text similar to 'x'", 0, ""),
        ("trace plan select 1", 1105, "this feature has been deprecated"),
        ("trace plan target='debug' select 1", 1105, "this feature has been deprecated"),
    ] {
        let (got_code, got_message, warnings) = run(&mut tk, sql);
        assert!(got_code != 0 && (code == 0 || got_code == code), "{sql}: {got_code} {got_message}");
        assert!(message.is_empty() || got_message == message, "{sql}: {got_message}");
        assert_eq!(warnings, Vec::<Vec<String>>::new(), "{sql}");
    }
    // The errors `ExecuteStmt` returns.
    for (sql, code, message) in [
        ("trace plan select * from nosuch", 1146, missing),
        ("trace format='row' select * from nosuch", 1146, missing),
        ("trace format='nosuch' select * from nosuch", 1146, missing),
        ("trace format='nosuch' select 1", 1105, "trace format should be one of 'row', 'log' or 'json'"),
        ("trace plan target='x' select 1", 1105, "trace plan target should only be 'estimation'"),
        ("explain analyze insert into w1 values (1, 'x', 1)", 1062, "Duplicate entry '1' for key 'w1.PRIMARY'"),
        ("explain explore select a from nosuch", 1146, missing),
        ("show create table nosuch", 1146, missing),
        ("recommend index set nosuch=1", 1105, "unknown option nosuch"),
    ] {
        let (got_code, got_message, warnings) = run(&mut tk, sql);
        assert_eq!((got_code, got_message.as_str()), (code, message), "{sql}");
        assert_eq!(warnings, [["Error", &code.to_string(), message].map(str::to_owned)], "{sql}");
    }
    // `HandleNonTransactionalDML` resets no statement context for itself.
    let divided = ["Warning", "1365", "Division by 0"].map(str::to_owned).to_vec();
    assert_eq!(run(&mut tk, "select 1/0").2, [divided.clone()]);
    let shard = "shard column nosuch not found";
    let (code, message, warnings) = run(&mut tk, "batch on nosuch limit 1 delete from w1");
    assert_eq!((code, message.as_str()), (1105, shard));
    assert_eq!(warnings, [divided, ["Error", "1105", shard].map(str::to_owned).to_vec()]);
    let (code, _, warnings) = run(&mut tk, "batch on a limit 1 delete from w1 where exp(c) > 0");
    assert_eq!((code, warnings.len(), warnings[0][1].as_str()), (1690, 1, "1690"));
}

/// Go gives SHOW PROFILE and SHOW CREATE PROCEDURE no result columns, so the
/// client reads an OK (a test build of Go asserts instead, so its testkit
/// cannot record them).
#[test]
fn a_show_without_columns_answers_ok() {
    let (stack, _store) = cop_backed_stack();
    let mut tk = sql_kit::session(&stack, 5902);
    sql_kit::exec_all(&mut tk, &[
        "show profile",
        "show profile cpu for query 1",
        "show create procedure x",
        "show create procedure mysql.x",
        "prepare sp from 'show profile'",
        "execute sp",
    ]);
}

/// Go `TestExplainFormatVars` (`pkg/bindinfo/binding_auto_test.go`).
#[test]
fn explain_format_vars_lists_what_the_optimizer_read() {
    use std::collections::HashMap;
    let (stack, _store) = cop_backed_stack();
    let mut tk = sql_kit::session(&stack, 5903);
    let explain = |tk: &mut Session, sql: &str| -> HashMap<String, Vec<String>> {
        sql_kit::q(tk, sql)
            .into_iter()
            .map(|row| (format!("{}:{}", row[0], row[1]), row[2..].to_vec()))
            .collect()
    };
    let pair = |value: &str, default: &str| Some(vec![value.to_owned(), default.to_owned()]);
    sql_kit::exec_all(&mut tk, &[
        "create table t1 (a int, b int, c int, key(a), key(b))",
        "create table t2 (a int, b int, c int, key(a), key(b))",
        "set tidb_opt_hash_join_cost_factor = 2.5",
        "set tidb_opt_fix_control = '44855:ON'",
    ]);
    let got = explain(&mut tk, "explain format='vars' select * from t1 join t2 on t1.a = t2.a where t1.b = 1");
    assert_eq!(got.get("variable:tidb_opt_hash_join_cost_factor").cloned(), pair("2.5", "1"));
    assert_eq!(got.get("variable:tidb_opt_prefer_range_scan").cloned(), pair("ON", "ON"));
    assert_eq!(got.get("fix_control:44855").cloned(), pair("ON", "OFF"));
    assert_eq!(got.get("fix_control:52869").cloned(), pair("ON", "ON"));
    assert!(!got.contains_key("variable:tidb_opt_sort_cost_factor"));

    let got = explain(&mut tk, "explain format='vars' select * from t1 order by c");
    assert!(got.contains_key("variable:tidb_opt_sort_cost_factor"));
    assert!(!got.contains_key("variable:tidb_opt_hash_join_cost_factor"));
    for format in ["'VARS'", "VARS", "vars"] {
        assert_eq!(explain(&mut tk, &format!("explain format={format} select * from t1 order by c")), got);
    }

    // 44855 is read with another default when an index join probes only part
    // of the join keys.
    sql_kit::exec_all(&mut tk, &[
        "set tidb_opt_fix_control = ''",
        "insert into t1 values (1,1,1), (2,2,2), (3,3,3), (4,4,4)",
        "insert into t2 values (1,1,1), (2,2,2), (3,3,3), (4,4,4)",
        "analyze table t1, t2 all columns",
    ]);
    let got =
        explain(&mut tk, "explain format='vars' select * from t1 join t2 on t1.a = t2.a and t1.c = t2.c where t1.b = 1");
    assert_eq!(got.get("fix_control:44855").cloned(), pair("OFF,ON", "OFF,ON"));
    assert_eq!(
        sql_kit::error(&mut tk, "explain analyze format='vars' select * from t1").message,
        "'explain format=vars' only works on a statement, without 'analyze' or 'explore'"
    );
}
