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

//! Go's masking-policy DDL (`ddl/masking_policy.go` and its executor
//! functions): the statements, their refusals and what the other DDL jobs do
//! to a table's policies, pinned by a Go testkit run of the same statements.

use super::table_mode::refusal;
use super::*;

fn text(session: &mut Session, sql: &str) -> Vec<String> {
    displayed(rows(session, sql))
        .into_iter()
        .map(|row| row.join("|"))
        .collect()
}

fn refused(session: &mut Session, sql: &str) -> String {
    refusal(session, sql).unwrap_or_else(|| panic!("{sql} ran"))
}

fn run(session: &mut Session, sql: &str) {
    assert_eq!(refusal(session, sql), None, "{sql}");
}

/// Go's `CreateMaskingPolicy`, `AddMaskingPolicy`, `AlterTableMaskingPolicyState`,
/// `ModifyMaskingPolicyExpression` and `ModifyMaskingPolicyRestrictOn` with
/// `buildMaskingPolicyInfo`'s and `createMaskingPolicyWithInfo`'s refusals.
#[test]
fn masking_policy_statements_check_and_store_like_go() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(2131)).unwrap();
    rows(&mut session, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut session, "USE test");
    run(&mut session, "create table t(c varchar(20), b int, g int as (b+1), j json)");
    for (sql, want) in [
        (
            "create masking policy p on t(c) as nosuch enable",
            "1054|Unknown column 'nosuch' in 'expression'",
        ),
        (
            "create masking policy p on t(c) as upper(nosuch) enable",
            "1054|Unknown column 'nosuch' in 'expression'",
        ),
        (
            "create masking policy p on t(c) as concat(c, t.nosuch) enable",
            "1054|Unknown column 'nosuch' in 'expression'",
        ),
        (
            "create masking policy p on t(c) as concat(c, x.c) enable",
            "1054|Unknown column 'x.c' in 'expression'",
        ),
        (
            "create masking policy p on t(c) as b enable",
            "8275|Masking policy expression must only reference column 'c'",
        ),
        (
            "create masking policy p on t(nosuch) as c enable",
            "1054|Unknown column 'nosuch' in 't'",
        ),
        (
            "create masking policy p on t(g) as g enable",
            "3106|'masking policy on generated column' is not supported for generated columns.",
        ),
        (
            "create masking policy p on t(j) as j enable",
            "8200|Unsupported masking policy on unsupported column type",
        ),
        (
            "create masking policy p on nosuch(c) as c",
            "1146|Table 'test.nosuch' doesn't exist",
        ),
        (
            "create masking policy p on mysql.user(user) as user",
            "8200|Unsupported masking policy on system table",
        ),
        (
            "alter table t add masking policy p3 on (b) as mask_full(b) restrict on (insert_into_select, ctas) disable",
            // Go master 83866d9bd59: MASK_FULL exists and refuses an INT
            // that is not a YEAR.
            "1210|Incorrect arguments to mask_full",
        ),
    ] {
        assert_eq!(refused(&mut session, sql), want, "{sql}");
    }
    run(&mut session, "create masking policy p on t(c) as concat(c) enable");
    for (sql, want) in [
        (
            "create masking policy p on t(c) as c enable",
            "8268|Masking policy 'p' already exists",
        ),
        (
            "create masking policy if not exists p on t(b) as b enable",
            "8268|Masking policy 'p' already exists",
        ),
        (
            "create masking policy p2 on t(c) as c enable",
            "8268|Masking policy 'p' already exists",
        ),
        (
            "create or replace masking policy p on t(b) as b",
            "8268|Masking policy 'p' already exists",
        ),
        (
            "alter table t enable masking policy nosuch",
            "8269|Unknown masking policy 'nosuch'",
        ),
        (
            "alter table t drop masking policy nosuch",
            "8269|Unknown masking policy 'nosuch'",
        ),
    ] {
        assert_eq!(refused(&mut session, sql), want, "{sql}");
    }
    // IF NOT EXISTS on the policy's own column files the note and no job.
    run(&mut session, "create masking policy if not exists p on t(c) as c enable");
    assert_eq!(
        text(&mut session, "show warnings"),
        ["Note|8268|Masking policy 'p' already exists"]
    );
    run(&mut session, "alter table t add masking policy p3 on (b) as b disable");
    let policies = "select policy_id, policy_name, db_name, table_name, column_name, column_id, \
                    expression, status, masking_type, restrict_on, created_by \
                    from mysql.tidb_masking_policy order by policy_id";
    // `created_by` is Go's `sessVars.User.String()`; the Go run's testkit
    // session has no user and stores ''.
    assert_eq!(
        text(&mut session, policies),
        [
            "1|p|test|t|c|1|CONCAT(`c`)|ENABLED|CUSTOM|NONE|root@%",
            "2|p3|test|t|b|2|`b`|DISABLED|CUSTOM|NONE|root@%",
        ]
    );
    assert_eq!(
        refused(&mut session, "alter table t modify masking policy p set expression = b"),
        "8275|Masking policy expression must only reference column 'c'"
    );
    run(&mut session, "alter table t modify masking policy p3 set restrict on none");
    run(
        &mut session,
        "alter table t modify masking policy p3 set restrict on (ctas, delete_select)",
    );
    run(&mut session, "alter table t disable masking policy p");
    assert_eq!(
        text(&mut session, policies),
        [
            "1|p|test|t|c|1|CONCAT(`c`)|DISABLED|CUSTOM|NONE|root@%",
            "2|p3|test|t|b|2|`b`|DISABLED|CUSTOM|DELETE_SELECT,CTAS|root@%",
        ]
    );
    assert_eq!(
        refused(
            &mut session,
            "alter table t add masking policy p4 on (b) as b, add column z int"
        ),
        "8200|Unsupported multi schema change for masking policy"
    );
    run(&mut session, "create view v as select * from t");
    assert_eq!(
        refused(&mut session, "create masking policy pv on v(c) as c"),
        "1347|'test.v' is not BASE TABLE"
    );
    run(&mut session, "create temporary table tt(c int)");
    assert_eq!(
        refused(&mut session, "create masking policy pt on tt(c) as c"),
        "1146|Table 'test.tt' doesn't exist"
    );
    // Go `GetModifiableColumnJob` answers before `checkMaskingPolicyOnModifyColumn`.
    for sql in [
        "alter table t modify column c json",
        "alter table t change column c c2 json",
    ] {
        assert_eq!(
            refused(&mut session, sql),
            "8200|Unsupported modify column: masked column type/length/precision/charset/collation change is forbidden",
            "{sql}"
        );
    }
    run(&mut session, "alter table t rename column c to c_new");
    // Go master `isMaskedColumnTypeLengthOrPrecisionChanged`: only a
    // same-shape MODIFY reaches the job.
    assert_eq!(
        refused(&mut session, "alter table t modify column c_new varchar(30)"),
        "8200|Unsupported modify column: masked column type/length/precision/charset/collation change is forbidden"
    );
    run(&mut session, "alter table t modify column c_new varchar(20) not null");
    assert_eq!(
        text(
            &mut session,
            "select policy_name, column_name, column_id, expression \
             from mysql.tidb_masking_policy order by policy_id"
        ),
        ["p|c_new|1|CONCAT(`c_new`)", "p3|b|2|`b`"]
    );
}

/// What Go's other DDL jobs do to a table's policies: `OR REPLACE` keeps the
/// policy's row, DROP COLUMN / DROP TABLE / DROP DATABASE delete, TRUNCATE
/// and RENAME TABLE follow the table, MODIFY / CHANGE COLUMN follow the
/// column's name.
#[test]
fn ddl_jobs_keep_masking_policies_in_step_like_go() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(2132)).unwrap();
    rows(&mut session, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut session, "USE test");
    run(
        &mut session,
        "create table h(a varchar(10), b varchar(10), c int)",
    );
    run(&mut session, "create masking policy p1 on h(a) as a");
    run(&mut session, "create masking policy p2 on h(b) as b");
    run(
        &mut session,
        "create or replace masking policy p1 on h(a) as upper(a) restrict on (ctas) disable",
    );
    assert_eq!(
        text(
            &mut session,
            "select policy_id, policy_name, column_name, expression, status, restrict_on \
             from mysql.tidb_masking_policy order by policy_id"
        ),
        ["1|p1|a|UPPER(`a`)|DISABLED|CTAS", "2|p2|b|`b`|ENABLED|NONE"]
    );
    run(&mut session, "alter table h drop column b");
    assert_eq!(
        text(
            &mut session,
            "select policy_name, table_name, column_name from mysql.tidb_masking_policy"
        ),
        ["p1|h|a"]
    );
    run(&mut session, "truncate table h");
    assert_eq!(
        text(
            &mut session,
            "select policy_name, table_id = (select tidb_table_id from information_schema.tables \
             where table_name='h') from mysql.tidb_masking_policy"
        ),
        ["p1|1"]
    );
    run(&mut session, "rename table h to h2");
    let names = "select policy_name, db_name, table_name from mysql.tidb_masking_policy";
    assert_eq!(text(&mut session, names), ["p1|test|h2"]);
    run(&mut session, "create database d2");
    run(&mut session, "rename table h2 to d2.h3");
    assert_eq!(text(&mut session, names), ["p1|d2|h3"]);
    // Go master (ff28966df44, probed with a testkit test 2026-12-07): a
    // masked column keeps its type, length and precision; a same-shape
    // MODIFY and a rename follow the column, and the cache answers for the
    // policy after each job.
    let columns = "select policy_name, column_name, expression from mysql.tidb_masking_policy";
    let forbidden =
        "8200|Unsupported modify column: masked column type/length/precision/charset/collation change is forbidden";
    assert_eq!(refused(&mut session, "alter table d2.h3 modify column a char(5)"), forbidden);
    assert_eq!(text(&mut session, columns), ["p1|a|UPPER(`a`)"]);
    run(&mut session, "alter table d2.h3 modify column a varchar(10) not null");
    assert_eq!(text(&mut session, columns), ["p1|a|UPPER(`a`)"]);
    assert_eq!(
        refused(&mut session, "alter table d2.h3 change column a a2 varchar(20)"),
        forbidden
    );
    run(&mut session, "alter table d2.h3 change column a a2 varchar(10)");
    assert_eq!(text(&mut session, columns), ["p1|a2|UPPER(`a2`)"]);
    assert_eq!(refused(&mut session, "alter table d2.h3 change column a2 a3 int"), forbidden);
    assert_eq!(
        text(
            &mut session,
            "select policy_name, column_name, expression, column_id from mysql.tidb_masking_policy"
        ),
        ["p1|a2|UPPER(`a2`)|1"]
    );
    run(&mut session, "alter table d2.h3 enable masking policy p1");
    assert_eq!(
        refused(&mut session, "create masking policy p1 on d2.h3(a2) as a2"),
        "8268|Masking policy 'p1' already exists"
    );
    let count = "select count(*) from mysql.tidb_masking_policy";
    assert_eq!(text(&mut session, count), ["1"]);
    run(&mut session, "alter table d2.h3 drop masking policy p1");
    assert_eq!(text(&mut session, count), ["0"]);
    assert_eq!(
        refused(&mut session, "alter table d2.h3 drop masking policy p1"),
        "8269|Unknown masking policy 'p1'"
    );
    run(&mut session, "create masking policy p1 on d2.h3(a2) as a2");
    assert_eq!(text(&mut session, count), ["1"]);
    run(&mut session, "drop table d2.h3");
    assert_eq!(text(&mut session, count), ["0"]);
    run(&mut session, "create table d2.k(a varchar(10))");
    run(&mut session, "create masking policy pk on d2.k(a) as a");
    run(&mut session, "drop database d2");
    assert_eq!(text(&mut session, count), ["0"]);
}

/// Go `TestMaskingPolicyModifyColumnGuard`: a masked column refuses a
/// type, length or precision change and keeps its definition.
#[test]
fn test_masking_policy_modify_column_guard() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(2140)).unwrap();
    rows(&mut session, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut session, "USE test");
    run(&mut session, "drop table if exists t_guard");
    run(&mut session, "create table t_guard(c varchar(20), d datetime(3))");
    run(&mut session, "create masking policy p_guard_c on t_guard(c) as c enable");
    run(&mut session, "create masking policy p_guard_d on t_guard(d) as d enable");
    for sql in [
        "alter table t_guard modify column c varchar(64)",
        "alter table t_guard modify column d datetime(6)",
    ] {
        assert_eq!(
            refused(&mut session, sql),
            "8200|Unsupported modify column: masked column type/length/precision/charset/collation change is forbidden",
            "{sql}"
        );
    }
    assert_eq!(
        text(&mut session, "select column_type from information_schema.columns where table_name='t_guard' order by ordinal_position"),
        ["varchar(20)", "datetime(3)"]
    );
    // A precision-only change is refused too; a same-shape one is not
    // (gorun-master).
    run(&mut session, "create table t_g(e decimal(10,2))");
    run(&mut session, "create masking policy pe on t_g(e) as e");
    assert_eq!(
        refused(&mut session, "alter table t_g modify column e decimal(10,3)"),
        "8200|Unsupported modify column: masked column type/length/precision/charset/collation change is forbidden"
    );
    run(&mut session, "alter table t_g modify column e decimal(10,2) not null");
    // The submitter refuses: no MODIFY COLUMN job was queued (Go
    // `GetModifiableColumnJob`'s check; probed with gorun-master).
    assert_eq!(
        text(&mut session, "select job_type, state from information_schema.ddl_jobs where table_name='t_guard' order by job_id"),
        ["create table|synced", "create masking policy|synced", "create masking policy|synced"]
    );
}

/// Go `TestMaskingPolicyCreatedBeforeQueuedModifyColumnRuns`: a job built
/// while the column was unmasked reaches the owner after the policy exists
/// and is cancelled by the owner's own check. (Go also reads the column
/// masked; query-time masking is not ported yet.)
#[test]
fn test_masking_policy_created_before_queued_modify_column_runs() {
    use tidb_goruntime::sync::Mutex;
    for (n, sql) in [
        "alter table t_queued_modify modify column c varchar(64)",
        "alter table t_queued_modify modify column c varchar(8)",
        "alter table t_queued_modify change column c d varchar(64)",
    ]
    .into_iter()
    .enumerate()
    {
        let (stack, _users) = cop_backed_stack();
        let mut tk = testkit(&stack, 2150 + n as u64 * 2);
        tk.must_exec("use test");
        tk.must_exec("create table t_queued_modify(c varchar(20))");
        tk.must_exec("insert into t_queued_modify values ('secret')");
        let mut other = testkit(&stack, 2151 + n as u64 * 2);
        other.must_exec("use test");
        let (prepared_tx, prepared) = tidb_goruntime::chan::unbounded::<()>();
        let (release_tx, release) = tidb_goruntime::chan::unbounded::<()>();
        let (prepared_tx, release) = (Mutex::new(prepared_tx), Mutex::new(release));
        let _hold = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/beforeSubmitModifyColumnJob",
            move |_| {
                prepared_tx.lock().unwrap().send(()).unwrap();
                let _ = release.lock().unwrap().recv();
            },
        );
        let done = std::thread::spawn(move || {
            other
                .exec_to_err(sql)
                .unwrap_or_else(|| panic!("{sql} must fail"))
                .error_string()
        });
        prepared.recv_timeout(std::time::Duration::from_secs(30)).expect("the job is built");
        tk.must_exec("create masking policy p on t_queued_modify(c) as mask_full(c)");
        release_tx.send(()).unwrap();
        let error = done.join().unwrap();
        assert!(
            error.contains("masked column type/length/precision/charset/collation change is forbidden"),
            "{sql}: {error}"
        );
        tk.must_query(
            "select column_name, column_type from information_schema.columns \
             where table_schema='test' and table_name='t_queued_modify'",
        )
        .check(["c varchar(20)"]);
        tk.must_exec("admin check table t_queued_modify");
    }
}

/// Go `TestMaskingPolicyModifyColumnGuard`'s charset subtests (59d225836e):
/// a fresh stack and a testkit in the `test` schema.
fn charset_stack(id: u64) -> (UnistoreClusterStack, crate::testkit::TestKit) {
    let (stack, _users) = cop_backed_stack();
    let mut tk = testkit(&stack, id);
    tk.must_exec("create database if not exists test");
    tk.must_exec("use test");
    (stack, tk)
}

fn masked_column_refusal(error: Option<tidb_terror::MysqlError>, sql: &str) {
    let error = error.unwrap_or_else(|| panic!("{sql} must fail"));
    assert!(error.message.contains("masked column"), "{sql}: {}", error.message);
}

/// Go subtest `charset_collation_matrix`.
#[test]
fn test_masking_policy_modify_column_guard_charset_collation_matrix() {
    let (_stack, mut tk) = charset_stack(2300);
    tk.must_exec("create table t_indexed_charset(c varchar(20), key idx(c)) charset utf8 collate utf8_bin");
    tk.must_exec("insert into t_indexed_charset values ('secret')");
    tk.must_exec("create masking policy p_indexed_charset on t_indexed_charset(c) as mask_full(c collate utf8_bin)");
    const MODIFY_CHARSET: &str = "modify column c varchar(20) charset utf8mb4 collate utf8mb4_bin";
    tk.must_get_err_code(
        &format!("alter table t_indexed_charset {MODIFY_CHARSET}"),
        tidb_errno::errcode::ErrUnsupportedDDLOperation,
    );
    tk.must_query("select character_set_name, collation_name from information_schema.columns where table_schema='test' and table_name='t_indexed_charset'")
        .check(["utf8 utf8_bin"]);
    tk.must_query("select c from t_indexed_charset").check(["XXXXXX"]);
    tk.must_exec("admin check table t_indexed_charset");

    tk.must_exec("create table t_charset(id int primary key, c varchar(20), key idx(id)) charset utf8 collate utf8_bin");
    tk.must_exec("insert into t_charset values (1, 'secret')");
    tk.must_exec("create masking policy p_charset on t_charset(c) as mask_full(c)");
    let check_rejected = |tk: &mut crate::testkit::TestKit, want: &str, clauses: &[&str]| {
        let definition = tk.must_query("show create table t_charset").rows().to_vec();
        const POLICY_SQL: &str = "select table_id, column_id, column_name, expression, status from mysql.tidb_masking_policy where policy_name='p_charset'";
        let policy = tk.must_query(POLICY_SQL).rows().to_vec();
        for clause in clauses {
            let sql = format!("alter table t_charset {clause}");
            masked_column_refusal(tk.exec_to_err(&sql), &sql);
            assert_eq!(tk.must_query("show create table t_charset").rows(), definition, "{clause}");
            assert_eq!(tk.must_query(POLICY_SQL).rows(), policy, "{clause}");
            tk.must_query("select c from t_charset").check([want]);
            tk.must_exec("admin check table t_charset");
        }
    };
    const CHANGE_COLLATION: &str = "change column c renamed varchar(20) collate utf8_general_ci";
    const CONVERT_CHARSET: &str = "convert to charset utf8mb4 collate utf8mb4_bin";
    check_rejected(
        &mut tk,
        "XXXXXX",
        &[
            MODIFY_CHARSET,
            "change column c renamed varchar(20) charset utf8mb4 collate utf8mb4_bin",
            "modify column c varchar(20) collate utf8_general_ci",
            CHANGE_COLLATION,
            CONVERT_CHARSET,
            "convert to charset utf8 collate utf8_general_ci",
            "modify column c varchar(20) charset utf8mb4, add column d int",
            "add column d int, convert to charset utf8mb4",
            "convert to charset utf8mb4, modify column c varchar(20) charset utf8 collate utf8_bin",
            "modify column c varchar(20) charset utf8mb4, convert to charset utf8 collate utf8_bin",
            "convert to charset utf8mb4, default charset utf8 collate utf8_bin",
            "convert to charset utf8mb4, convert to charset utf8 collate utf8_bin",
        ],
    );
    tk.must_exec("alter table t_charset disable masking policy p_charset");
    check_rejected(&mut tk, "secret", &[MODIFY_CHARSET, CHANGE_COLLATION, CONVERT_CHARSET]);
    tk.must_exec("alter table t_charset drop masking policy p_charset");
    tk.must_query("select c from t_charset").check(["secret"]);
    tk.must_exec(&format!("alter table t_charset {CONVERT_CHARSET}"));
    tk.must_exec("admin check table t_charset");
}

/// Go subtest `charset_allowed_changes`.
#[test]
fn test_masking_policy_modify_column_guard_charset_allowed_changes() {
    let (_stack, mut tk) = charset_stack(2302);
    tk.must_exec("create table t_allowed(c varchar(20), d int) charset utf8 collate utf8_bin");
    tk.must_exec("insert into t_allowed values ('secret', 1)");
    tk.must_exec("create masking policy p_allowed on t_allowed(c) as mask_full(c)");
    tk.must_exec("alter table t_allowed change column c renamed varchar(20) charset utf8 collate utf8_bin");
    tk.must_query("select renamed from t_allowed").check(["XXXXXX"]);
    tk.must_exec("alter table t_allowed rename column renamed to c");
    for sql in [
        "alter table t_allowed modify column c varchar(20)",
        "alter table t_allowed modify column c varchar(20) charset uTf8 collate UTF8_BIN",
        "alter table t_allowed convert to charset utf8 collate utf8_bin",
        "alter table t_allowed convert to charset utf8 collate utf8_bin, add column f int",
        "alter table t_allowed modify column c varchar(20) charset utf8, add column e int",
        "alter table t_allowed convert to charset utf8 collate utf8_bin, default charset utf8mb4 collate utf8mb4_bin",
        "alter table t_allowed default charset utf8mb4 collate utf8mb4_bin",
        "alter table t_allowed default collate utf8mb4_general_ci",
    ] {
        tk.must_exec(sql);
        tk.must_query("select character_set_name, collation_name from information_schema.columns where table_schema='test' and table_name='t_allowed' and column_name='c'")
            .check(["utf8 utf8_bin"]);
        tk.must_query("select c from t_allowed").check(["XXXXXX"]);
    }
    // Go: "A matching table default does not make a column conversion a
    // no-op."
    tk.must_get_err_code(
        "alter table t_allowed convert to charset utf8mb4 collate utf8mb4_general_ci",
        tidb_errno::errcode::ErrUnsupportedDDLOperation,
    );
    tk.must_exec("alter table t_allowed disable masking policy p_allowed");
    tk.must_get_err_code(
        "alter table t_allowed convert to charset utf8mb4 collate utf8mb4_bin",
        tidb_errno::errcode::ErrUnsupportedDDLOperation,
    );
    tk.must_exec("alter table t_allowed drop masking policy p_allowed");
    tk.must_exec("alter table t_allowed modify column c varchar(20) charset utf8mb4 collate utf8mb4_bin");
    tk.must_exec("alter table t_allowed convert to charset utf8mb4 collate utf8mb4_bin");
    tk.must_query("select c from t_allowed").check(["secret"]);

    // Go: "CONVERT changes only the unprotected character column d. Numeric
    // and binary protected columns, and c's matching attributes, stay
    // unchanged."
    tk.must_exec("create table t_partial(n int, c varchar(20), d varchar(20) charset utf8, b varbinary(20)) charset utf8mb4 collate utf8mb4_bin");
    tk.must_exec("insert into t_partial values (1, 'secret', 'public', 'binary')");
    tk.must_exec("create masking policy p_partial_c on t_partial(c) as mask_full(c)");
    tk.must_exec("create masking policy p_partial_n on t_partial(n) as n");
    tk.must_exec("create masking policy p_partial_b on t_partial(b) as mask_full(b)");
    tk.must_exec("alter table t_partial convert to charset utf8mb4 collate utf8mb4_bin");
    tk.must_query("select n, c, d, b from t_partial").check(["1 XXXXXX public XXXXXX"]);
    tk.must_query("select character_set_name, collation_name from information_schema.columns where table_schema='test' and table_name='t_partial' and column_name='d'")
        .check(["utf8mb4 utf8mb4_bin"]);
    tk.must_exec("alter table t_partial drop column c, convert to charset utf8mb4 collate utf8mb4_bin");
    tk.must_query("select count(*) from mysql.tidb_masking_policy where policy_name='p_partial_c'").check(["0"]);
    tk.must_exec("admin check table t_partial");
}

/// Go subtest `charset_no_affected_columns`: a conversion that changes no
/// column never reads the policy table.
#[test]
fn test_masking_policy_modify_column_guard_charset_no_affected_columns() {
    let (_stack, mut tk) = charset_stack(2304);
    tk.must_exec("create table t_numeric_charset(n int) charset utf8mb4 collate utf8mb4_bin");
    tk.must_exec("create table t_same_charset(c varchar(20) collate utf8mb4_general_ci) charset utf8mb4 collate utf8mb4_bin");
    tk.must_exec("set @saved_ddl_error_count_limit = @@global.tidb_ddl_error_count_limit");
    tk.must_exec("set global tidb_ddl_error_count_limit = 0");
    let failpoint = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockMissingMaskingPolicySysTable",
        "return(true)",
    );
    for table in ["t_numeric_charset", "t_same_charset"] {
        tk.must_exec(&format!("alter table {table} convert to charset utf8mb4 collate utf8mb4_general_ci"));
        tk.must_query(&format!(
            "select table_collation from information_schema.tables where table_schema='test' and table_name='{table}'"
        ))
        .check(["utf8mb4_general_ci"]);
    }
    drop(failpoint);
    tk.must_exec("set global tidb_ddl_error_count_limit = @saved_ddl_error_count_limit");
}

/// Go subtest `charset_owner_check`: admission saw no policy; only the
/// owner's current-metadata check can reject the job after the policy is
/// created.
#[test]
fn test_masking_policy_modify_column_guard_charset_owner_check() {
    use tidb_goruntime::sync::Mutex;
    for (n, (name, sql, hook, state, want)) in [
        ("modify_charset", "modify column c varchar(20) charset utf8mb4 collate utf8mb4_bin", "beforeSubmitModifyColumnJob", "enable", "XXXXXX"),
        ("change_collation", "change column c renamed varchar(20) collate utf8_general_ci", "beforeSubmitModifyColumnJob", "disable", "secret"),
        ("convert_charset", "convert to charset utf8mb4 collate utf8mb4_bin", "beforeSubmitModifyTableCharsetAndCollateJob", "disable", "secret"),
        ("convert_collation", "convert to charset utf8 collate utf8_general_ci", "beforeSubmitModifyTableCharsetAndCollateJob", "enable", "XXXXXX"),
        ("convert_charset_multi", "add column d int, convert to charset utf8mb4 collate utf8mb4_bin", "beforeSubmitModifyTableCharsetAndCollateJob", "enable", "XXXXXX"),
    ]
    .into_iter()
    .enumerate()
    {
        let (stack, mut tk) = charset_stack(2310 + n as u64 * 2);
        tk.must_exec("create table t_charset_owner(id int primary key, c varchar(20), key idx(id)) charset utf8 collate utf8_bin");
        tk.must_exec("insert into t_charset_owner values (1, 'secret')");
        let mut other = testkit(&stack, 2311 + n as u64 * 2);
        other.must_exec("use test");
        let (prepared_tx, prepared) = tidb_goruntime::chan::unbounded::<()>();
        let (release_tx, release) = tidb_goruntime::chan::unbounded::<()>();
        let (prepared_tx, release) = (Mutex::new(prepared_tx), Mutex::new(release));
        let hold = tidb_failpoint::enable_call_for_test(&format!("github.com/pingcap/tidb/pkg/ddl/{hook}"), move |_| {
            prepared_tx.lock().unwrap().send(()).unwrap();
            let _ = release.lock().unwrap().recv();
        });
        let statement = format!("alter table t_charset_owner {sql}");
        let done = std::thread::spawn(move || other.exec_to_err(&statement));
        prepared.recv_timeout(std::time::Duration::from_secs(30)).unwrap_or_else(|_| panic!("{name}: the job is built"));
        tk.must_exec(&format!("create masking policy p_charset_owner on t_charset_owner(c) as mask_full(c) {state}"));
        let definition = tk.must_query("show create table t_charset_owner").rows().to_vec();
        const POLICY_SQL: &str = "select table_id, column_id, column_name, expression, status from mysql.tidb_masking_policy where policy_name='p_charset_owner'";
        let policy = tk.must_query(POLICY_SQL).rows().to_vec();
        release_tx.send(()).unwrap();
        masked_column_refusal(done.join().unwrap(), name);
        drop(hold);
        assert_eq!(tk.must_query("show create table t_charset_owner").rows(), definition, "{name}");
        assert_eq!(tk.must_query(POLICY_SQL).rows(), policy, "{name}");
        tk.must_query("select c from t_charset_owner").check([want]);
        tk.must_exec("admin check table t_charset_owner");
        tk.must_exec("alter table t_charset_owner drop masking policy p_charset_owner");
        tk.must_query("select c from t_charset_owner").check(["secret"]);
    }
}

/// Go subtest `charset_drop_in_progress`: a column in a running DROP is no
/// longer public, so CONVERT neither checks nor converts it.
#[test]
fn test_masking_policy_modify_column_guard_charset_drop_in_progress() {
    use tidb_goruntime::sync::Mutex;
    for (n, state) in ["enable", "disable"].into_iter().enumerate() {
        let (stack, mut tk) = charset_stack(2330 + n as u64 * 3);
        tk.must_exec("create table t_drop_charset(c varchar(20), d varchar(20), key idx(d)) charset utf8 collate utf8_bin");
        tk.must_exec("insert into t_drop_charset values ('secret', 'public')");
        tk.must_exec(&format!("create masking policy p_drop_charset on t_drop_charset(c) as mask_full(c) {state}"));
        let mut drop_tk = testkit(&stack, 2331 + n as u64 * 3);
        let mut convert_tk = testkit(&stack, 2332 + n as u64 * 3);
        drop_tk.must_exec("use test");
        convert_tk.must_exec("use test");
        let (paused_tx, paused) = tidb_goruntime::chan::unbounded::<()>();
        let (release_tx, release) = tidb_goruntime::chan::unbounded::<()>();
        let (admitted_tx, admitted) = tidb_goruntime::chan::unbounded::<()>();
        let once = std::sync::atomic::AtomicBool::new(false);
        let (paused_tx, release) = (Mutex::new(paused_tx), Mutex::new(release));
        let _pause = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/onDropColumnStateWriteOnly", move |_| {
            if !once.swap(true, std::sync::atomic::Ordering::AcqRel) {
                paused_tx.lock().unwrap().send(()).unwrap();
                let _ = release.lock().unwrap().recv();
            }
        });
        let admitted_tx = Mutex::new(admitted_tx);
        let _admit = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/beforeSubmitModifyTableCharsetAndCollateJob",
            move |_| {
                let _ = admitted_tx.lock().unwrap().send(());
            },
        );
        let drop_done = std::thread::spawn(move || drop_tk.exec_to_err("alter table t_drop_charset drop column c"));
        paused.recv_timeout(std::time::Duration::from_secs(30)).expect("DROP reaches write-only");
        let (_, table) = stack.factory.catalog.get_latest().table_info_by_name("test", "t_drop_charset").unwrap();
        let state = tidb_model::column::find_column_info(&table.read().columns, "c").unwrap().read().state;
        assert_eq!(state, tidb_model::SchemaState::WRITE_ONLY);
        tk.must_query("select count(*) from mysql.tidb_masking_policy where policy_name='p_drop_charset'").check(["1"]);
        let convert_done = std::thread::spawn(move || {
            convert_tk.exec_to_err("alter table t_drop_charset convert to charset utf8mb4 collate utf8mb4_bin")
        });
        // Go: release the DROP once CONVERT is admitted (or has returned).
        let _ = admitted.recv_timeout(std::time::Duration::from_secs(30));
        release_tx.send(()).unwrap();
        assert!(drop_done.join().unwrap().is_none(), "{state}: DROP fails");
        let convert_error = convert_done.join().unwrap();
        assert!(convert_error.is_none(), "{state}: {:?}", convert_error.map(|error| error.message));
        tk.must_query("select d from t_drop_charset").check(["public"]);
        tk.must_query("select column_name, character_set_name, collation_name from information_schema.columns where table_schema='test' and table_name='t_drop_charset'")
            .check(["d utf8mb4 utf8mb4_bin"]);
        tk.must_query("select count(*) from mysql.tidb_masking_policy where policy_name='p_drop_charset'").check(["0"]);
        tk.must_exec("admin check table t_drop_charset");
    }
}

/// Go subtest `charset_drop_convert`: in a combined ALTER the owner checks
/// CONVERT at publication; a preceding DROP takes its column out of scope, a
/// later one does not, and a rejection rolls back the whole ALTER.
#[test]
fn test_masking_policy_modify_column_guard_charset_drop_convert() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let (_stack, mut tk) = charset_stack(2340);
    tk.must_exec("create table t_drop_convert(c varchar(20), d varchar(20), key idx_c(c), key idx_d(d)) charset utf8 collate utf8_bin");
    tk.must_exec("insert into t_drop_convert values ('secret', 'public')");
    tk.must_exec("create masking policy p_drop_convert on t_drop_convert(c) as mask_full(c)");
    let mut definition = tk.must_query("show create table t_drop_convert").rows().to_vec();
    const POLICY_SQL: &str = "select policy_name, table_id, column_id, column_name, status from mysql.tidb_masking_policy where db_name='test' and table_name='t_drop_convert' order by policy_name";
    let mut bindings = tk.must_query(POLICY_SQL).rows().to_vec();
    for sql in [
        "alter table t_drop_convert convert to charset utf8mb4 collate utf8mb4_bin, drop column c",
        "alter table t_drop_convert rename column c to renamed, convert to charset utf8mb4",
        "alter table t_drop_convert drop column d, convert to charset utf8mb4",
    ] {
        masked_column_refusal(tk.exec_to_err(sql), sql);
        assert_eq!(tk.must_query("show create table t_drop_convert").rows(), definition, "{sql}");
        assert_eq!(tk.must_query(POLICY_SQL).rows(), bindings, "{sql}");
    }

    tk.must_exec("create masking policy p_drop_remaining on t_drop_convert(d) as mask_full(d) disable");
    definition = tk.must_query("show create table t_drop_convert").rows().to_vec();
    bindings = tk.must_query(POLICY_SQL).rows().to_vec();
    const DROP_THEN_CONVERT: &str = "alter table t_drop_convert drop column c, convert to charset utf8mb4 collate utf8mb4_bin";
    let staged_drop = Arc::new(AtomicBool::new(false));
    let rejected_convert = Arc::new(AtomicBool::new(false));
    let hook = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeBatchedMultiSchemaParentJobUpdate", {
        let (staged_drop, rejected_convert) = (Arc::clone(&staged_drop), Arc::clone(&rejected_convert));
        move |jobs| {
            let (parent, sub) = jobs.downcast_mut::<(tidb_model::Job, tidb_model::Job)>().unwrap();
            if parent.query != DROP_THEN_CONVERT {
                return;
            }
            if sub.type_ == tidb_model::ActionType::ACTION_DROP_COLUMN && sub.schema_state == tidb_model::SchemaState::WRITE_ONLY {
                staged_drop.store(true, Ordering::Release);
            }
            if sub.type_ == tidb_model::ActionType::ACTION_MODIFY_TABLE_CHARSET_AND_COLLATE && sub.is_cancelled() {
                rejected_convert.store(true, Ordering::Release);
            }
        }
    });
    masked_column_refusal(tk.exec_to_err(DROP_THEN_CONVERT), DROP_THEN_CONVERT);
    drop(hook);
    assert!(staged_drop.load(Ordering::Acquire), "DROP must reach WriteOnly within the publication transaction");
    assert!(rejected_convert.load(Ordering::Acquire), "CONVERT must reject the remaining policy in that transaction");
    assert_eq!(tk.must_query("show create table t_drop_convert").rows(), definition);
    assert_eq!(tk.must_query(POLICY_SQL).rows(), bindings);
    tk.must_query("select c, d from t_drop_convert").check(["XXXXXX public"]);
    tk.must_exec("admin check table t_drop_convert");

    tk.must_exec("alter table t_drop_convert drop masking policy p_drop_remaining");
    tk.must_exec(DROP_THEN_CONVERT);
    tk.must_query("select d from t_drop_convert").check(["public"]);
    tk.must_query("select column_name, character_set_name, collation_name from information_schema.columns where table_schema='test' and table_name='t_drop_convert'")
        .check(["d utf8mb4 utf8mb4_bin"]);
    tk.must_query(POLICY_SQL).check_empty();
    tk.must_exec("admin check table t_drop_convert");
}

/// Go subtest `charset_legacy_metadata`: a stored mixed-case collation
/// (an older table representation) is the same collation to the guard.
#[test]
fn test_masking_policy_modify_column_guard_charset_legacy_metadata() {
    for (n, (clause, column)) in [
        ("rename column c to renamed", "renamed"),
        ("convert to charset utf8mb4 collate utf8mb4_bin", "c"),
    ]
    .into_iter()
    .enumerate()
    {
        let (stack, mut tk) = charset_stack(2350 + n as u64);
        tk.must_exec("create table t_legacy_charset(c varchar(20), d varchar(20) charset utf8) charset utf8mb4 collate utf8mb4_bin");
        tk.must_exec("insert into t_legacy_charset values ('secret', 'public')");
        let latest = stack.factory.catalog.get_latest();
        let schema_id = latest.schema_by_name("test").unwrap().read().id;
        let mut legacy = latest.table_info_by_name("test", "t_legacy_charset").unwrap().1.read().clone_like_go();
        legacy.version = tidb_model::table_info::TABLE_INFO_VERSION2;
        tidb_model::column::find_column_info(&legacy.columns, "c")
            .unwrap()
            .write()
            .field_type
            .set_collation_name("UTF8MB4_BIN");
        // Go: "Persist a supported old table representation, then reload it
        // without an intervening DDL that rewrites its column metadata."
        let mut version = 0;
        tidb_kv::run_in_new_txn(&tidb_kv::with_internal_source_type(&tidb_gocontext::Context::background(), tidb_kv::INTERNAL_TXN_DDL), &**stack.factory.store.get().unwrap(), true, |_, txn| {
                let meta = tidb_meta::transaction::Mutator::new(tidb_meta::transaction::KvTransaction::new(txn));
                meta.update_table(schema_id, &mut legacy.clone_like_go())?;
                version = meta.gen_schema_version()?;
                meta.set_schema_diff(&tidb_model::SchemaDiff {
                    version,
                    action_type: tidb_model::ActionType::ACTION_MODIFY_TABLE_CHARSET_AND_COLLATE,
                    schema_id,
                    table_id: legacy.id,
                    ..Default::default()
                })?;
                Ok(())
            })
            .unwrap();
        stack.workers.reloader.waker().nudge();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while stack.factory.catalog.get_latest().schema_meta_version() < version {
            assert!(std::time::Instant::now() < deadline, "the legacy table did not load");
            tidb_goruntime::proc::sleep(std::time::Duration::from_millis(10));
        }
        tk.must_exec("create masking policy p_legacy_charset on t_legacy_charset(c) as mask_full(c)");
        tk.must_get_err_code(
            "alter table t_legacy_charset modify column c varchar(20) collate utf8mb4_general_ci",
            tidb_errno::errcode::ErrUnsupportedDDLOperation,
        );
        tk.must_exec(&format!("alter table t_legacy_charset {clause}"));
        tk.must_query(&format!("select {column}, d from t_legacy_charset")).check(["XXXXXX public"]);
        tk.must_query("select column_name from mysql.tidb_masking_policy where policy_name='p_legacy_charset'").check([column]);
        tk.must_exec("admin check table t_legacy_charset");
    }
}

/// Go's domain loads its first schema through `Loader.LoadWithTS`, whose
/// `preloadMaskingPolicies` runs before the schema is published: the first
/// statement of a new server finds the policies loaded, so
/// `RecordFastPlanMaskingPolicyReads` keeps its point plan (`Point_Get_1`)
/// instead of sending it through the whole optimizer.
#[test]
fn the_first_statement_of_a_node_keeps_its_fast_plan() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(2990)).unwrap();
    let plan = displayed(rows(
        &mut session,
        "explain select variable_value from mysql.tidb where variable_name = 'bootstrapped'",
    ));
    assert_eq!(plan[0][0], "Point_Get_1", "{plan:?}");
}
