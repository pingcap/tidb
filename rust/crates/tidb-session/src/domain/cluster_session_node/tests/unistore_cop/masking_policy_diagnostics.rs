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

//! Go `pkg/planner/core/masking_policy_diagnostics_test.go`: a statement that
//! evaluates the original values of a column masked for the session does not
//! disclose them in its warnings and errors.

use super::*;

/// Go `maskingDiagnostics`: the error a client receives, followed by the
/// warnings of the statement, as `Level code (state): message`.
fn diagnostics(session: &mut Session, sql: &str) -> Vec<String> {
    use crate::domain::resultset_source::ResultSetSource;
    let mut out = Vec::new();
    let error = |code: u16, message: &str| {
        format!("Error {code} ({}): {message}", tidb_mysql::errors::state::mysql_state(code))
    };
    // The connection parses each command at a statement boundary (Go's
    // `ResetContextOfStmt` for every statement, COMMIT included).
    match session.parse_at_statement_boundary(sql) {
        Ok(stmt) => match session.node_conn().execute_parsed(sql, &stmt) {
            Ok(mut result) => {
                let source = result.source();
                loop {
                    match source.next_batch(8) {
                        Ok(batch) if batch.is_empty() => {
                            source.finish().expect("finish");
                            source.close().expect("close");
                            break;
                        }
                        Ok(_) => {}
                        Err(failure) => {
                            out.push(error(failure.code, &failure.message));
                            break;
                        }
                    }
                }
            }
            Err(failure) => out.push(error(failure.code, &failure.message)),
        },
        Err(failure) => {
            let failure = failure.to_mysql_error();
            out.push(error(failure.code, &failure.message));
        }
    }
    for row in displayed(rows(session, "show warnings")) {
        if row[0] == "Error" {
            continue;
        }
        let code: u16 = row[1].parse().unwrap();
        out.push(format!(
            "{} {} ({}): {}",
            row[0],
            code,
            tidb_mysql::errors::state::mysql_state(code),
            row[2]
        ));
    }
    out
}

fn run(session: &mut Session, sql: &str) {
    assert_eq!(super::table_mode::refusal(session, sql), None, "{sql}");
}

fn text(session: &mut Session, sql: &str) -> Vec<String> {
    displayed(rows(session, sql))
        .into_iter()
        .map(|row| row.join(" "))
        .collect()
}

fn login(stack: &UnistoreClusterStack, users: &ConfiguredUserStore, user: &str, connection_id: u64) -> Session {
    let identity = users
        .authenticate_native(
            user,
            "127.0.0.1",
            &super::super::node_fixture::SALT,
            &super::super::node_fixture::scramble(b"pw", &super::super::node_fixture::SALT),
        )
        .unwrap_or_else(|_| panic!("{user} logs in"));
    let mut session = stack
        .factory
        .open_session(super::super::node_fixture::session_context_with_identity(connection_id, identity))
        .unwrap();
    rows(&mut session, "USE test");
    session
}

/// Go `prepareMaskingDiagnostics`.
fn prepare() -> (UnistoreClusterStack, Arc<ConfiguredUserStore>, Session, Session) {
    let (stack, users) = cop_backed_stack();
    let mut root = stack.factory.open_session(session_context(2131)).unwrap();
    rows(&mut root, "CREATE DATABASE IF NOT EXISTS test");
    rows(&mut root, "USE test");
    run(&mut root, "create table t(id int primary key, c varchar(100), n int, b varchar(100), key(c))");
    run(&mut root, "insert into t values (1, 'secret', 1, 'plain')");
    run(&mut root, "create table plain(id int primary key, b varchar(100))");
    run(&mut root, "insert into plain values (1, 'plain')");
    run(&mut root, "create table dst(id int primary key, v int)");
    run(&mut root, "insert into dst values (1, 0)");
    run(
        &mut root,
        "create masking policy p on t(c) as case when current_user() = 'root@%' then c else mask_full(c) end enable",
    );
    run(&mut root, "create user if not exists 'u1'@'%' identified by 'pw'");
    run(&mut root, "grant select, insert, update, delete on test.* to 'u1'@'%'");
    let user = login(&stack, &users, "u1", 2132);
    (stack, users, root, user)
}

fn truncated(tp: &str, value: &str) -> String {
    format!("Warning 1292 (22007): Truncated incorrect {tp} value: '{value}'")
}

fn truncated_err(tp: &str, value: &str) -> String {
    format!("Error 1292 (22007): Truncated incorrect {tp} value: '{value}'")
}

fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|item| (*item).to_owned()).collect()
}

/// Go `TestMaskingPolicyDiagnostics`.
#[test]
fn masking_policy_diagnostics() {
    let (_stack, _users, mut root, mut user) = prepare();
    run(&mut root, "create table tg(id int primary key, c varchar(100), g int as (cast(c as signed)) virtual)");
    run(&mut root, "set sql_mode = ''");
    run(&mut root, "insert into tg(id, c) values (1, 'secret')");
    run(&mut root, "set sql_mode = default");
    run(
        &mut root,
        "create masking policy pg on tg(c) as case when current_user() = 'root@%' then c else mask_full(c) end enable",
    );
    let w = truncated;
    let e = truncated_err;
    let cases: Vec<(&str, Vec<String>, Vec<String>)> = vec![
        ("select 1 from t where cast(c as signed) > 0", vec![w("INTEGER", "secret")], vec![w("INTEGER", "?")]),
        ("select 1 from t where cast(c as decimal(10,2)) > 0", vec![w("DECIMAL", "secret")], vec![w("DECIMAL", "?")]),
        ("select 1 from t where c + 0 > 0", vec![w("DOUBLE", "secret")], vec![w("DOUBLE", "?")]),
        ("select 1 from t where cast(c as time) is null", vec![w("time", "secret")], vec![w("time", "?")]),
        (
            "select 1 from t where cast(c as date) is null",
            strings(&["Warning 1292 (22007): Incorrect datetime value: 'secret'"]),
            strings(&["Warning 1292 (22007): Incorrect datetime value: '?'"]),
        ),
        (
            "select 1 from t where format(1, 2, c) = 'x'",
            strings(&["Warning 1649 (HY000): Unknown locale: 'secret'"]),
            strings(&["Warning 1649 (HY000): Unknown locale: '?'"]),
        ),
        (
            "select 1 from t where cast(c as json) is null",
            strings(&["Error 1105 (HY000): Invalid JSON text: The document root must not be followed by other values."]),
            strings(&["Error 1105 (HY000): Invalid JSON text: ?"]),
        ),
        (
            "select 1 from t where 'x' regexp concat(c, '(')",
            strings(&["Error 1105 (HY000): Got error 'error parsing regexp: missing closing ): `secret(`' from regexp"]),
            strings(&["Error 1105 (HY000): Got error '?' from regexp"]),
        ),
        (
            "select 1 from t where bin_to_uuid(c) is null",
            strings(&["Error 1411 (HY000): Incorrect string value: 'secret' for function bin_to_uuid"]),
            strings(&["Error 1411 (HY000): Incorrect string value: '?' for function bin_to_uuid"]),
        ),
        // The store returns the two errors above as text, and they are
        // reported with the code of an unknown error. Evaluated by TiDB, they
        // keep their code and SQLSTATE.
        (
            "select 1 from (select c from t limit 1) d where 'x' regexp concat(c, '(')",
            strings(&["Error 1139 (42000): Got error 'error parsing regexp: missing closing ): `secret(`' from regexp"]),
            strings(&["Error 1139 (42000): Got error '?' from regexp"]),
        ),
        // An error without an error code of its own is replaced as a whole.
        (
            "select 1 from t where cast(c as vector) is null",
            strings(&["Error 1105 (HY000): Invalid vector text: secret"]),
            strings(&["Error 1105 (HY000): the error message is hidden because the statement reads a column masked by a masking policy"]),
        ),
        // Views, CTEs, derived tables, joins, grouping and sorting.
        (
            "select 1 from (select c x from t limit 1) d where cast(x as signed) > 0",
            vec![w("INTEGER", "secret")],
            vec![w("INTEGER", "?")],
        ),
        (
            "with w as (select c from t) select 1 from w where cast(c as signed) > 0",
            vec![w("INTEGER", "secret")],
            vec![w("INTEGER", "?")],
        ),
        ("select 1 from v where cast(c as signed) > 0", vec![w("INTEGER", "secret")], vec![w("INTEGER", "?")]),
        (
            "select 1 from dst join t on dst.v = t.c",
            vec![
                "Warning 1105 (HY000): Implicit type or collation conversion on join keys (test.dst.v = test.t.c) may make indexes unusable".to_owned(),
                w("INTEGER", "secret"),
                w("DOUBLE", "secret"),
                w("INTEGER", "secret"),
            ],
            vec![
                "Warning 1105 (HY000): Implicit type or collation conversion on join keys (test.dst.v = test.t.c) may make indexes unusable".to_owned(),
                w("INTEGER", "?"),
                w("DOUBLE", "?"),
                w("INTEGER", "?"),
            ],
        ),
        ("select 1 from t group by cast(c as signed)", vec![w("INTEGER", "secret")], vec![w("INTEGER", "?")]),
        ("select 1 from t order by cast(c as signed)", vec![w("INTEGER", "secret")], vec![w("INTEGER", "?")]),
        // A subquery evaluated while the statement is planned.
        (
            "select 1 from dst where v = (select 1 from t where cast(c as signed) > 0 limit 1)",
            vec![w("INTEGER", "secret")],
            vec![w("INTEGER", "?")],
        ),
        (
            "select 1 from dst where v = (select 1 from t where bin_to_uuid(c) is null)",
            strings(&["Error 1411 (HY000): Incorrect string value: 'secret' for function bin_to_uuid"]),
            strings(&["Error 1411 (HY000): Incorrect string value: '?' for function bin_to_uuid"]),
        ),
        // The select list evaluates the masked value, which is redacted with
        // the other values of the statement.
        ("select cast(c as signed) from t", vec![w("INTEGER", "secret")], vec![w("INTEGER", "?")]),
        // A virtual generated column is evaluated from the masked column.
        ("select 1 from tg where g > 0", vec![w("INTEGER", "secret")], vec![w("INTEGER", "?")]),
        // Point get and batch point get followed by a filter.
        ("select 1 from t where id = 1 and cast(c as signed) > 0", vec![w("INTEGER", "secret")], vec![w("INTEGER", "?")]),
        ("select 1 from t where id in (1, 2) and cast(c as signed) > 0", vec![w("INTEGER", "secret")], vec![w("INTEGER", "?")]),
        // DML. An UPDATE and INSERT ... ON DUPLICATE KEY UPDATE read whole rows.
        ("update t set n = cast(c as signed) where id = 1", vec![e("INTEGER", "secret")], vec![e("INTEGER", "?")]),
        ("update t set n = c", vec![e("DOUBLE", "secret")], vec![e("DOUBLE", "?")]),
        ("update dst, t set dst.v = t.c where dst.id = t.id", vec![e("DOUBLE", "secret")], vec![e("DOUBLE", "?")]),
        ("delete from t where cast(c as signed) > 5", vec![e("INTEGER", "secret")], vec![e("INTEGER", "?")]),
        (
            "insert into dst select id + 10, 1 from t where cast(c as signed) > 0",
            vec![e("INTEGER", "secret")],
            vec![e("INTEGER", "?")],
        ),
        (
            "insert into t(id, n) values (1, 1) on duplicate key update n = cast(c as signed)",
            vec![e("INTEGER", "secret")],
            vec![e("INTEGER", "?")],
        ),
        // Diagnostics without data values are kept.
        (
            "select 1 from t where c = (select 'a' union all select 'b')",
            strings(&["Error 1242 (21000): Subquery returns more than 1 row"]),
            strings(&["Error 1242 (21000): Subquery returns more than 1 row"]),
        ),
        (
            "select 1 from t where n / 0 > 0 and c > ''",
            strings(&["Warning 1365 (22012): Division by 0"]),
            strings(&["Warning 1365 (22012): Division by 0"]),
        ),
        // Statements that read no masked column are unchanged for every session.
        ("select 1 from t where cast(b as signed) > 0", vec![w("INTEGER", "plain")], vec![w("INTEGER", "plain")]),
        ("select cast(b as signed) from t where id = 1", vec![w("INTEGER", "plain")], vec![w("INTEGER", "plain")]),
        (
            "select 1 from t t1 join t t2 on t1.id = t2.id where cast(t2.b as signed) > 0",
            vec![w("INTEGER", "plain")],
            vec![w("INTEGER", "plain")],
        ),
        ("select 1 from plain where cast(b as signed) > 0", vec![w("INTEGER", "plain")], vec![w("INTEGER", "plain")]),
        (
            "select 1 from plain where 'x' regexp concat(b, '(')",
            strings(&["Error 1105 (HY000): Got error 'error parsing regexp: missing closing ): `plain(`' from regexp"]),
            strings(&["Error 1105 (HY000): Got error 'error parsing regexp: missing closing ): `plain(`' from regexp"]),
        ),
        ("update plain set id = cast(b as signed)", vec![e("INTEGER", "plain")], vec![e("INTEGER", "plain")]),
    ];
    run(&mut root, "create view v as select c from t");
    for (sql, original, masked) in &cases {
        assert_eq!(&diagnostics(&mut user, sql), masked, "{sql}");
        assert_eq!(&diagnostics(&mut root, sql), original, "{sql}");
    }
    // A disabled policy masks nothing.
    run(&mut root, "alter table t disable masking policy p");
    run(&mut root, "alter table tg disable masking policy pg");
    for (sql, original, _) in &cases {
        assert_eq!(&diagnostics(&mut user, sql), original, "{sql}");
    }
    run(&mut root, "alter table t enable masking policy p");

    // The diagnostics are redacted before a later statement shows them, and
    // their number, level and code are kept.
    assert!(text(&mut user, "select 1 from t where cast(c as signed) > 0").is_empty());
    assert_eq!(text(&mut user, "show warnings"), ["Warning 1292 Truncated incorrect INTEGER value: '?'"]);
    assert!(text(&mut user, "select 1 from t where cast(c as signed) > 0").is_empty());
    assert_eq!(text(&mut user, "select @@warning_count, @@error_count"), ["1 0"]);
    assert_eq!(
        super::table_mode::refusal(&mut user, "update t set n = cast(c as signed)").as_deref(),
        Some("1292|Truncated incorrect INTEGER value: '?'")
    );
    assert_eq!(text(&mut user, "show errors"), ["Error 1292 Truncated incorrect INTEGER value: '?'"]);
    assert!(text(&mut root, "select 1 from t where cast(c as signed) > 0").is_empty());
    assert_eq!(text(&mut root, "show warnings"), ["Warning 1292 Truncated incorrect INTEGER value: 'secret'"]);

    // The filter of the first statement is evaluated by the store and that
    // of the second one by TiDB.
    let pushed = "select 1 from t where cast(c as signed) > 0";
    let not_pushed = "select 1 from (select c from t limit 1) d where cast(c as signed) > 0";
    for (sql, task) in [(pushed, "cop[tikv]"), (not_pushed, "root")] {
        let explained = displayed(rows(&mut user, &format!("explain {sql}")));
        let filter = explained
            .iter()
            .find(|row| row[4].contains("cast("))
            .unwrap_or_else(|| panic!("{sql}: a cast filter"));
        assert_eq!(filter[2], task, "{sql}");
        assert_eq!(diagnostics(&mut user, sql), [w("INTEGER", "?")], "{sql}");
    }
}

/// Go `TestMaskingPolicyDiagnosticsPlanCache`.
#[test]
fn masking_policy_diagnostics_plan_cache() {
    let (_stack, _users, mut root, mut user) = prepare();
    let execute = |session: &mut Session, sql: &str, value: &str| {
        assert_eq!(
            diagnostics(session, sql),
            [format!("Warning 1292 (22007): Truncated incorrect INTEGER value: '{value}'")],
            "{sql}"
        );
    };
    for session in [&mut root, &mut user] {
        run(session, "prepare scan from 'select 1 from t where cast(c as signed) > ?'");
        run(session, "prepare point from 'select 1 from t where id = ? and cast(c as signed) > 0'");
        run(session, "set @zero = 0, @one = 1");
    }
    for sql in ["execute scan using @zero", "execute point using @one"] {
        execute(&mut user, sql, "?");
        execute(&mut user, sql, "?");
        execute(&mut root, sql, "secret");
        execute(&mut root, sql, "secret");
        // A policy that is enabled after the plan was cached applies to it.
        run(&mut root, "alter table t disable masking policy p");
        execute(&mut user, sql, "secret");
        execute(&mut user, sql, "secret");
        run(&mut root, "alter table t enable masking policy p");
        execute(&mut user, sql, "?");
        execute(&mut user, sql, "?");
    }
    // The fast plans of point queries.
    run(&mut user, "prepare upd from 'update t set n = cast(c as signed) where id = ?'");
    for _ in 0..2 {
        assert_eq!(diagnostics(&mut user, "execute upd using @one"), [truncated_err("INTEGER", "?")]);
    }
    assert_eq!(
        diagnostics(&mut user, "update t set n = cast(c as signed) where id in (1, 2)"),
        [truncated_err("INTEGER", "?")]
    );
    assert_eq!(
        diagnostics(&mut root, "update t set n = cast(c as signed) where id = 1"),
        [truncated_err("INTEGER", "secret")]
    );
    assert_eq!(
        diagnostics(&mut user, "update plain set id = cast(b as signed) where id = 1"),
        [truncated_err("INTEGER", "plain")]
    );
    assert_eq!(text(&mut user, "select c, b from t where id = 1"), ["XXXXXX plain"]);
    assert!(diagnostics(&mut user, "select c from t where id = 1").is_empty());
}

/// Go `optimizeNoCache` records what a fast plan reads
/// (`RecordFastPlanMaskingPolicyReads`) for a prepared statement as for a
/// text one, when its plan is built and when the cache answers it.
#[test]
fn masking_policy_reads_of_a_prepared_point_plan() {
    let (_stack, _users, mut root, mut user) = prepare();
    for (session, value) in [(&mut root, "plain"), (&mut user, "?")] {
        run(session, "prepare point from 'select c from t where id = ?'");
        run(session, "prepare batch from 'select c from t where id in (?, ?)'");
        run(session, "set @one = 1, @two = 2");
        for sql in [
            "select c from t where id = 1",
            "execute point using @one",
            "execute point using @one",
            "select c from t where id in (1, 2)",
            "execute batch using @one, @two",
            "execute batch using @one, @two",
        ] {
            run(session, "begin");
            assert!(!text(session, sql).is_empty(), "{sql}");
            // The read marks its transaction, whose later warnings are redacted.
            assert_eq!(
                diagnostics(session, "select 1 from plain where cast(b as signed) > 0"),
                [truncated("INTEGER", value)],
                "{sql}"
            );
            run(session, "rollback");
        }
    }
}

/// Go `TestMaskingPolicyDiagnosticsCommit`.
#[test]
fn masking_policy_diagnostics_commit() {
    let (_stack, _users, mut root, mut user) = prepare();
    run(&mut root, "create table tu(id int primary key, c varchar(20), k int, unique key uk(c, k))");
    run(&mut root, "insert into tu values (1, 'secret', 0), (2, 'secret', 1)");
    run(
        &mut root,
        "create masking policy pu on tu(c) as case when current_user() = 'root@%' then c else mask_full(c) end \
         restrict on (insert_into_select, update_select, delete_select, ctas) enable",
    );
    run(&mut root, "grant create on test.* to 'u1'@'%'");
    for session in [&mut user, &mut root] {
        run(session, "set session tidb_constraint_check_in_place_pessimistic = off");
    }
    let transaction = |session: &mut Session, value: &str, end: &str| {
        assert!(diagnostics(session, "begin pessimistic").is_empty());
        // Only the unprotected component of the unique key is assigned, and
        // the duplicate is found when the transaction commits.
        assert!(diagnostics(session, "update tu set k = 1 where id + 0 = 1").is_empty());
        // The other statements of the transaction are redacted for the session.
        assert_eq!(
            diagnostics(session, "select 1 from plain where cast(b as signed) > 0"),
            [truncated("INTEGER", value)]
        );
        diagnostics(session, end)
    };
    for end in ["commit", "begin", "create table tu2(a int)"] {
        run(&mut root, "set session tidb_txn_assertion_level = off");
        run(&mut user, "set session tidb_txn_assertion_level = off");
        assert_eq!(
            transaction(&mut user, "?", end),
            ["Error 1062 (23000): Duplicate entry '?' for key 'tu.uk'"],
            "{end}"
        );
        assert_eq!(
            transaction(&mut root, "plain", end),
            ["Error 1062 (23000): Duplicate entry 'secret-1' for key 'tu.uk'"],
            "{end}"
        );
        run(&mut user, "rollback");
        run(&mut root, "rollback");
    }
    // The assertion on the new index key fails first, and it reports the key.
    run(&mut user, "set session tidb_txn_assertion_level = default");
    let diags = transaction(&mut user, "?", "commit");
    assert_eq!(diags.len(), 1);
    assert!(diags[0].contains("Error 8141 (HY000): assertion failed: key: ?,"), "{diags:?}");
    assert!(!diags[0].contains("736563726574"), "{diags:?}");
    // The next transaction starts without redaction.
    assert_eq!(
        diagnostics(&mut user, "select 1 from plain where cast(b as signed) > 0"),
        [truncated("INTEGER", "plain")]
    );
    assert_eq!(text(&mut user, "select k from tu where id = 1"), ["0"]);
}

/// Go `TestMaskingPolicyDiagnosticsCompile`.
#[test]
fn masking_policy_diagnostics_compile() {
    let (stack, users, mut root, _user) = prepare();
    run(&mut root, "create table ts(c varchar(20))");
    run(&mut root, "insert into ts values ('secret')");
    run(
        &mut root,
        "create masking policy ps on ts(c) as case when current_user() = 'root@%' then c else mask_full(c) end \
         restrict on (insert_into_select, update_select, delete_select, ctas) enable",
    );
    run(&mut root, "create user if not exists 'u2'@'%' identified by 'pw'");
    run(&mut root, "grant select on test.* to 'u2'@'%'");
    let mut reader = login(&stack, &users, "u2", 2133);
    for session in [&mut reader, &mut root] {
        run(session, "set session tidb_enable_non_prepared_plan_cache = off");
    }
    for function in ["min", "max"] {
        let sql = format!("select 1 where 'x' in (uuid_to_bin((select {function}(c) from ts)), 'y')");
        assert_eq!(
            diagnostics(&mut reader, &sql),
            ["Error 1411 (HY000): Incorrect string value: '?' for function uuid_to_bin"],
            "{sql}"
        );
        assert_eq!(
            diagnostics(&mut root, &sql),
            ["Error 1411 (HY000): Incorrect string value: 'secret' for function uuid_to_bin"],
            "{sql}"
        );
    }
    // A locking read keeps its compiled plan for a retry; its compile error
    // is redacted as any other's.
    run(&mut root, "grant all on test.plain to 'u2'@'%'");
    let locking = "select 1 from plain where 'x' in (uuid_to_bin((select min(c) from ts)), b) for update";
    assert_eq!(
        diagnostics(&mut reader, locking),
        ["Error 1411 (HY000): Incorrect string value: '?' for function uuid_to_bin"]
    );
    assert_eq!(
        diagnostics(&mut root, locking),
        ["Error 1411 (HY000): Incorrect string value: 'secret' for function uuid_to_bin"]
    );
    // Statements that plan or run another one, and those whose executor
    // evaluates the subquery: the error is redacted and filed once.
    let evaluated = "uuid_to_bin((select min(c) from ts))";
    for statement in [
        format!("explain select 1 from plain where 'x' in ({evaluated}, b)"),
        format!("set @x = {evaluated}"),
        format!("set session tidb_opt_agg_push_down = {evaluated}"),
        format!("start transaction read only as of timestamp {evaluated}"),
    ] {
        assert_eq!(
            diagnostics(&mut reader, &statement),
            ["Error 1411 (HY000): Incorrect string value: '?' for function uuid_to_bin"],
            "{statement}"
        );
        assert!(text(&mut reader, "show errors").len() <= 1, "{statement}");
    }
    // An exploration plans on a session of the domain, which marks no masked
    // read; it has no snapshot either, so it evaluates no table's value.
    assert_eq!(
        diagnostics(&mut reader, &format!("explain explore select 1 from plain where 'x' in ({evaluated}, b)")),
        ["Error 1105 (HY000): context provider not set"]
    );
    run(&mut reader, &format!("plan replayer dump explain select 1 from plain where 'x' in ({evaluated}, b)"));
    assert_eq!(
        text(&mut reader, "show warnings"),
        ["Error 1411 Incorrect string value: '?' for function uuid_to_bin"]
    );
    // PREPARE plans the statement and EXECUTE plans it again: their errors
    // are redacted as well, in the text and in the binary protocol.
    let prepared = "select 1 from plain where 'x' in (uuid_to_bin((select min(c) from ts)), b, ?)";
    for (session, value) in [(&mut reader, "?"), (&mut root, "secret")] {
        let expected = format!("Incorrect string value: '{value}' for function uuid_to_bin");
        assert_eq!(
            diagnostics(session, &format!("prepare p from \"{prepared}\"")),
            [format!("Error 1411 (HY000): {expected}")]
        );
        let failure = session.node_conn().prepare_general(prepared).map(drop).unwrap_err();
        assert_eq!(failure.message, expected);
    }
    run(&mut root, "create table tv(c varchar(36))");
    run(&mut root, "insert into tv values (null)");
    run(
        &mut root,
        "create masking policy pv on tv(c) as case when current_user() = 'root@%' then c else mask_full(c) end \
         restrict on (insert_into_select, update_select, delete_select, ctas) enable",
    );
    let prepared = prepared.replace("ts", "tv");
    let mut handle = None;
    for session in [&mut reader, &mut root] {
        run(session, &format!("prepare p from \"{prepared}\""));
        run(session, "set @a = 'k'");
        handle.get_or_insert_with(|| session.node_conn().prepare_general(&prepared).unwrap());
    }
    run(&mut root, "update tv set c = 'hidden'");
    let uncacheable =
        "Warning 1105 (HY000): skip prepared plan-cache: query has uncorrelated sub-queries is un-cacheable";
    assert_eq!(
        diagnostics(&mut reader, "execute p using @a"),
        ["Error 1411 (HY000): Incorrect string value: '?' for function uuid_to_bin", uncacheable]
    );
    let values = [tidb_param::PreparedValue::String(b"k".to_vec())];
    let failure = reader.node_conn().execute_prepared_output(&handle.unwrap(), &values).map(drop).unwrap_err();
    assert_eq!(failure.to_mysql_error().message, "Incorrect string value: '?' for function uuid_to_bin");
    assert_eq!(
        diagnostics(&mut root, "execute p using @a"),
        ["Error 1411 (HY000): Incorrect string value: 'hidden' for function uuid_to_bin", uncacheable]
    );
    // An error raised before a masked value is read is kept.
    assert_eq!(
        diagnostics(&mut reader, "select 1 from ts where nosuch = (select min(c) from ts)"),
        ["Error 1054 (42S22): Unknown column 'nosuch' in 'where clause'"]
    );
}

/// Go `TestMaskingPolicyDiagnosticsUnclassified`.
#[test]
fn masking_policy_diagnostics_unclassified() {
    let (stack, users, mut root, mut user) = prepare();
    let restrict_on = " restrict on (insert_into_select, update_select, delete_select, ctas) enable";
    run(&mut root, "create table ti(c int)");
    run(&mut root, "insert into ti values (123456789)");
    run(
        &mut root,
        &format!("create masking policy pi on ti(c) as case when current_user() = 'root@%' then c else mask_null(c) end{restrict_on}"),
    );
    run(&mut root, "create table ts(c varchar(20))");
    run(&mut root, "insert into ts values ('secret')");
    run(
        &mut root,
        &format!("create masking policy ps on ts(c) as case when current_user() = 'root@%' then c else mask_full(c) end{restrict_on}"),
    );
    run(&mut root, "create user if not exists 'u2'@'%' identified by 'pw'");
    run(&mut root, "grant select on test.ti to 'u2'@'%'");
    run(&mut root, "grant select on test.ts to 'u2'@'%'");
    let mut reader = login(&stack, &users, "u2", 2133);
    run(&mut reader, "set session tidb_enable_non_prepared_plan_cache = off");
    run(&mut root, "set session tidb_enable_non_prepared_plan_cache = off");

    let now = "select 1 from (select c from ti limit 1) d where now(d.c) > '2000-01-01'";
    for vectorized in ["off", "on"] {
        for session in [&mut reader, &mut root] {
            run(session, &format!("set session tidb_enable_vectorized_expression = {vectorized}"));
        }
        assert_eq!(
            diagnostics(&mut reader, now),
            ["Error 1426 (42000): Too-big precision ? specified for 'now'. Maximum is 6."],
            "{vectorized}"
        );
        assert_eq!(
            diagnostics(&mut root, now),
            ["Error 1426 (42000): Too-big precision 123456789 specified for 'now'. Maximum is 6."],
            "{vectorized}"
        );
    }

    let hidden = "Warning 1105 (HY000): the error message is hidden because the statement reads a column masked by a masking policy";
    let decode_key = "select count(*) from ts where length(tidb_decode_key(hex(concat('!', c)))) > 0";
    assert_eq!(diagnostics(&mut reader, decode_key), [hidden]);
    assert_eq!(text(&mut reader, decode_key), ["1"]);
    assert_eq!(
        text(&mut reader, "show warnings"),
        ["Warning 1105 the error message is hidden because the statement reads a column masked by a masking policy"]
    );
    assert_eq!(diagnostics(&mut root, decode_key), ["Warning 1105 (HY000): invalid key: 21736563726574"]);
    // The same warning about an unprotected value is kept.
    assert_eq!(
        diagnostics(&mut user, "select count(*) from t where length(tidb_decode_key(hex(concat('!', b)))) > 0"),
        ["Warning 1105 (HY000): invalid key: 21706C61696E"]
    );

    // The advice of the planner is kept.
    for sql in [
        "select /*+ use_index(ts, nosuch) */ count(*) from ts where length(c) > 0",
        "select /*+ nosuch_hint() */ count(*) from ts where length(c) > 0",
    ] {
        let original = diagnostics(&mut root, sql);
        assert_eq!(diagnostics(&mut reader, sql), original, "{sql}");
        assert!(!original.is_empty(), "{sql}");
    }
}

/// Go `TestMaskingPolicyDiagnosticsLockName`.
#[test]
fn masking_policy_diagnostics_lock_name() {
    let (_stack, _users, mut root, mut user) = prepare();
    let secret = "s3cret".repeat(12);
    let plain = "plain".repeat(14);
    run(&mut root, &format!("update t set c = '{secret}', b = '{plain}'"));
    run(&mut root, &format!("update plain set b = '{plain}'"));
    let wrong_name = |name: &str| vec![format!("Error 3057 (HY000): Incorrect user-level lock name '{name}'.")];
    for function in ["is_free_lock(%s)", "is_used_lock(%s)", "release_lock(%s)"] {
        for shape in [
            format!("select 1 from t where {function} = 1"),
            format!("select 1 from t order by {function}"),
            format!("select {function} from t"),
        ] {
            let masked = shape.replace("%s", "c");
            if shape.starts_with(&format!("select {function}")) {
                // A lock function has to be evaluated in its own place: the
                // result field cannot keep the policy of its argument.
                for session in [&mut user, &mut root] {
                    assert_eq!(
                        diagnostics(session, &masked),
                        ["Error 1105 (HY000): masking policy cannot be preserved through mutable expression"],
                        "{masked}"
                    );
                }
            } else {
                assert_eq!(diagnostics(&mut user, &masked), wrong_name("?"), "{masked}");
                assert_eq!(diagnostics(&mut root, &masked), wrong_name(&secret), "{masked}");
            }
            let unprotected = shape.replace("%s", "b");
            assert_eq!(diagnostics(&mut user, &unprotected), wrong_name(&plain), "{unprotected}");
            let unprotected = unprotected.replacen("from t", "from plain", 1);
            assert_eq!(diagnostics(&mut user, &unprotected), wrong_name(&plain), "{unprotected}");
        }
    }
    for sql in ["select 1 from t where get_lock(c, 0) = 1", "select get_lock(c, 0) from t"] {
        let diags = diagnostics(&mut user, sql);
        assert_eq!(diags.len(), 1, "{sql}: {diags:?}");
        assert!(!diags[0].contains("s3cret"), "{sql}: {diags:?}");
    }
    run(&mut root, "alter table t disable masking policy p");
    assert_eq!(diagnostics(&mut user, "select 1 from t where is_free_lock(c) = 1"), wrong_name(&secret));
}

/// A masking policy's `CURRENT_USER()` is the reading session's: Go builds
/// it as a deferred constant that the plan evaluates where it runs
/// (`Constant.getLazyDatum`), so the account the policy exempts reads the
/// original value and every other account the masked one.
#[test]
fn a_masking_policy_reads_the_current_user_of_the_reading_session() {
    let (_stack, _users, mut root, mut user) = prepare();
    for _ in 0..2 {
        assert_eq!(text(&mut root, "select c from t"), ["secret"]);
        assert_eq!(text(&mut user, "select c from t"), ["XXXXXX"]);
    }
    run(&mut root, "create masking policy pb on plain(b) as concat(current_user(), ':', b) enable");
    assert_eq!(text(&mut root, "select b from plain"), ["root@%:plain"]);
    assert_eq!(text(&mut user, "select b from plain"), ["u1@%:plain"]);
}



/// Go `TestMaskingPolicyDiagnosticsUnclassified`'s LASTVAL part: a quoted
/// `` `lastval` `` is an ordinary call whose argument is a column, evaluated to
/// the sequence name, where the keyword `LASTVAL(name)` names the sequence
/// (Go's grammar gives it a `TableNameExpr`).
#[test]
fn masking_policy_diagnostics_lastval_evaluated_name() {
    let (stack, users, mut root, _user) = prepare();
    run(&mut root, "create table ts(c varchar(20))");
    run(&mut root, "insert into ts values ('secret')");
    run(
        &mut root,
        "create masking policy ps on ts(c) as case when current_user() = 'root@%' then c else mask_full(c) end \
         restrict on (insert_into_select, update_select, delete_select, ctas) enable",
    );
    run(&mut root, "create user if not exists 'u2'@'%' identified by 'pw'");
    run(&mut root, "grant select on test.ts to 'u2'@'%'");
    let mut reader = login(&stack, &users, "u2", 2133);
    run(&mut reader, "set session tidb_enable_non_prepared_plan_cache = off");
    run(&mut root, "set session tidb_enable_non_prepared_plan_cache = off");
    // LASTVAL resolves an evaluated name before checking sequence privileges.
    let lastval = "select 1 from ts where `lastval`(c) is null";
    assert_eq!(diagnostics(&mut reader, lastval), ["Error 1146 (42S02): Table '?.?' doesn't exist"]);
    assert_eq!(diagnostics(&mut root, lastval), ["Error 1146 (42S02): Table 'test.secret' doesn't exist"]);
    run(&mut root, "create sequence secret");
    assert_eq!(
        diagnostics(&mut reader, lastval),
        ["Error 1142 (42000): ? command denied to user '?'@'?' for table '?'"]
    );
    assert_eq!(text(&mut root, lastval), ["1"]);
    run(&mut root, "grant select on test.secret to 'u2'@'%'");
    assert_eq!(text(&mut reader, lastval), ["1"]);
}
