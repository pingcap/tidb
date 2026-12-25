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

//! Go `pkg/privilege/privileges/privileges_test.go`'s
//! `TestSubqueryPreEvaluation*` (7ebd126223): a subquery that would run while
//! the plan is built first passes the privilege check.

use std::time::{Duration, Instant};

use crate::tests_support::{authenticated_session, query_text, session_as};
use crate::Session;

/// How long the tests' `SLEEP(1)` takes when it runs.
const SLEEP: Duration = Duration::from_secs(1);

fn run_all(session: &mut Session, statements: &[&str]) {
    for sql in statements {
        session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

fn error_of(session: &mut Session, sql: &str) -> (u16, String) {
    let error = session.run(sql).err().unwrap_or_else(|| panic!("{sql} was accepted")).to_mysql_error();
    (error.code, error.message)
}

/// The rows of `sql`, each column split by a space, as Go's `testkit.Rows`.
fn rows_of(session: &mut Session, sql: &str) -> Vec<String> {
    query_text(session, sql).1.iter().map(|row| row.join(" ")).collect()
}

/// `sql` is refused with `code`, and no `SLEEP` of it ran.
fn refused_at_once(session: &mut Session, sql: &str, code: u16) -> String {
    let start = Instant::now();
    let (found, message) = error_of(session, sql);
    assert_eq!(found, code, "{sql}: {message}");
    assert!(start.elapsed() < SLEEP, "{sql} ran its subquery before the privilege check");
    message
}

/// Go `TestSubqueryPreEvaluationChecksSelectPrivilege`.
#[test]
fn subquery_pre_evaluation_checks_select_privilege() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut root = authenticated_session(&registry, "root", "%");
    run_all(
        &mut root,
        &[
            "create database pre_eval_secret",
            "create table pre_eval_secret.victim (id int primary key, secret varchar(32))",
            "insert into pre_eval_secret.victim values (1, 'topsecret')",
            "create database pre_eval_atk",
            "create table pre_eval_atk.t (a varbinary(16))",
            "create user pre_eval_low",
            "grant select, insert, update, delete, create view on pre_eval_atk.* to pre_eval_low",
            "grant create temporary tables on pre_eval_atk.* to pre_eval_low",
        ],
    );
    let mut tk = session_as(&registry, root.shared_catalog(), "pre_eval_low", "%");
    tk.run("use pre_eval_atk").unwrap();
    assert_eq!(error_of(&mut tk, "select * from pre_eval_secret.victim").0, 1142);

    // UUID_TO_BIN tells its argument in its error, so a subquery that ran
    // told the value through error 1411.
    for sql in [
        "SELECT (SELECT UUID_TO_BIN(secret) FROM pre_eval_secret.victim WHERE id = 1)",
        "SELECT (SELECT IF(SUBSTRING(secret, 1, 1) = 't', UUID_TO_BIN(secret), 0) FROM pre_eval_secret.victim WHERE id = 1)",
        "SELECT (SELECT (SELECT UUID_TO_BIN(secret) FROM pre_eval_secret.victim WHERE id = 1))",
        "SELECT (SELECT (SELECT UUID_TO_BIN('bad')) FROM pre_eval_secret.victim)",
        "SELECT (SELECT (SELECT 1) FROM pre_eval_secret.victim)",
        "SELECT EXISTS(SELECT 1 FROM pre_eval_secret.victim WHERE id = 1 AND UUID_TO_BIN(secret) IS NULL)",
        "SET @v = (SELECT UUID_TO_BIN(secret) FROM pre_eval_secret.victim WHERE id = 1)",
        "SELECT (SELECT UUID_TO_BIN('bad')) FROM pre_eval_secret.victim",
        "SELECT 1 FROM pre_eval_secret.victim WHERE 1 = (SELECT UUID_TO_BIN('bad'))",
        "SELECT (SELECT UUID_TO_BIN(SUBSTRING(GROUP_CONCAT(user, host, authentication_string), 1, 100)) FROM mysql.user)",
    ] {
        let (code, message) = error_of(&mut tk, sql);
        assert_eq!(code, 1142, "{sql}: {message}");
        assert!(message.contains("SELECT command denied"), "{sql}: {message}");
        assert!(!message.contains("topsecret"), "{sql}: {message}");
    }

    // PREPARE plans the statement too.
    for sql in [
        "prepare s from 'SET @v = (SELECT UUID_TO_BIN(secret) FROM pre_eval_secret.victim WHERE id = 1)'",
        "prepare s from 'SELECT (SELECT UUID_TO_BIN(secret) FROM pre_eval_secret.victim WHERE id = 1)'",
        "prepare s from 'DO (SELECT UUID_TO_BIN(secret) FROM pre_eval_secret.victim WHERE id = 1)'",
        "prepare s from 'INSERT INTO pre_eval_atk.t VALUES ((SELECT UUID_TO_BIN(secret) FROM pre_eval_secret.victim WHERE id = 1))'",
        "prepare s from 'UPDATE pre_eval_atk.t SET a = (SELECT UUID_TO_BIN(secret) FROM pre_eval_secret.victim WHERE id = 1)'",
        "prepare s from 'DELETE FROM pre_eval_atk.t WHERE a = (SELECT UUID_TO_BIN(secret) FROM pre_eval_secret.victim WHERE id = 1)'",
        "explain SELECT (SELECT UUID_TO_BIN(secret) FROM pre_eval_secret.victim WHERE id = 1)",
        "DO (SELECT UUID_TO_BIN(secret) FROM pre_eval_secret.victim WHERE id = 1)",
        "create view pre_eval_atk.v as SELECT (SELECT UUID_TO_BIN(secret) FROM pre_eval_secret.victim WHERE id = 1) as x",
    ] {
        let (code, message) = error_of(&mut tk, sql);
        assert_eq!(code, 1142, "{sql}: {message}");
        assert!(!message.contains("topsecret"), "{sql}: {message}");
    }

    refused_at_once(&mut tk, "SELECT (SELECT SLEEP(1)) FROM pre_eval_secret.victim", 1142);
    let message = refused_at_once(
        &mut tk,
        "INSERT INTO pre_eval_secret.victim VALUES (2, (SELECT UUID_TO_BIN('bad')))",
        1142,
    );
    assert!(message.contains("INSERT command denied"), "{message}");
    refused_at_once(&mut tk, "UPDATE pre_eval_secret.victim SET secret = (SELECT SLEEP(1))", 1142);
    refused_at_once(&mut tk, "DELETE FROM pre_eval_secret.victim WHERE id = (SELECT UUID_TO_BIN('bad'))", 1142);

    // A local temporary table needs no privilege here either.
    run_all(&mut tk, &["CREATE TEMPORARY TABLE tmp_local (v INT)", "INSERT INTO tmp_local VALUES (1)"]);
    assert_eq!(rows_of(&mut tk, "SELECT (SELECT v FROM tmp_local)"), ["1"]);

    // A correlated subquery does not run while planning.
    let correlated = "SELECT (SELECT secret FROM pre_eval_secret.victim WHERE victim.id = tmp_local.v) FROM tmp_local";
    assert_eq!(error_of(&mut tk, correlated).0, 1142);

    root.run("GRANT SELECT ON pre_eval_secret.* TO 'pre_eval_low'@'%'").unwrap();
    assert_eq!(rows_of(&mut tk, "SELECT (SELECT secret FROM pre_eval_secret.victim WHERE id = 1)"), ["topsecret"]);
    assert_eq!(rows_of(&mut tk, "SELECT EXISTS(SELECT 1 FROM pre_eval_secret.victim WHERE id = 1)"), ["1"]);
    tk.run("SET @v = (SELECT secret FROM pre_eval_secret.victim WHERE id = 1)").unwrap();
    assert_eq!(rows_of(&mut tk, "SELECT @v"), ["topsecret"]);
    assert_eq!(rows_of(&mut tk, correlated), ["topsecret"]);
}

/// Go `TestSubqueryPreEvaluationDefinerView`.
#[test]
fn subquery_pre_evaluation_definer_view() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut root = authenticated_session(&registry, "root", "%");
    run_all(
        &mut root,
        &[
            "CREATE DATABASE definer_secret",
            "CREATE TABLE definer_secret.base (id INT PRIMARY KEY, c INT)",
            "INSERT INTO definer_secret.base VALUES (1, 42)",
            "CREATE VIEW definer_secret.v AS SELECT (SELECT c FROM definer_secret.base WHERE id = 1) AS x",
            "CREATE VIEW definer_secret.v_exists AS SELECT EXISTS(SELECT 1 FROM definer_secret.base WHERE id = 1) AS x",
            "CREATE VIEW definer_secret.v_join AS SELECT l.id FROM definer_secret.base l JOIN definer_secret.base r ON r.c = (SELECT MAX(c) FROM definer_secret.base)",
            "CREATE VIEW definer_secret.v_left_join AS SELECT l.id FROM definer_secret.base l LEFT JOIN definer_secret.base r ON r.c = (SELECT MAX(c) FROM definer_secret.base)",
            "CREATE VIEW definer_secret.v_on_exists AS SELECT l.id FROM definer_secret.base l JOIN definer_secret.base r ON EXISTS(SELECT 1 FROM definer_secret.base WHERE id = 1)",
            "CREATE VIEW definer_secret.v_left_on_exists AS SELECT l.id FROM definer_secret.base l LEFT JOIN definer_secret.base r ON EXISTS(SELECT 1 FROM definer_secret.base WHERE id = 1)",
            "CREATE VIEW definer_secret.v_join_star AS SELECT * FROM definer_secret.base l JOIN (SELECT id AS rid, c AS rc FROM definer_secret.base) r ON r.rc = (SELECT MAX(c) FROM definer_secret.base)",
            "CREATE TABLE definer_secret.left_tbl (id INT PRIMARY KEY, k INT)",
            "INSERT INTO definer_secret.left_tbl VALUES (1, 42), (2, 100)",
            "CREATE TABLE definer_secret.right_tbl (id INT PRIMARY KEY, k INT)",
            "INSERT INTO definer_secret.right_tbl VALUES (1, 42), (3, 200)",
            "CREATE VIEW definer_secret.v_left_join_nullable AS SELECT l.id AS lid, r.c AS rc FROM definer_secret.left_tbl l LEFT JOIN definer_secret.base r ON l.k = r.c AND r.c = (SELECT MAX(c) FROM definer_secret.base)",
            "CREATE VIEW definer_secret.v_right_join_nullable AS SELECT l.c AS lc, r.id AS rid FROM definer_secret.base l RIGHT JOIN definer_secret.right_tbl r ON l.c = r.k AND r.k = (SELECT MAX(c) FROM definer_secret.base)",
            "CREATE VIEW definer_secret.v_right_on_col AS SELECT r.id FROM definer_secret.base l RIGHT JOIN definer_secret.base r ON (SELECT 1) = l.id",
            "CREATE VIEW definer_secret.v_right_on_exists_col AS SELECT r.id FROM definer_secret.base l RIGHT JOIN definer_secret.base r ON EXISTS(SELECT 1 FROM definer_secret.base WHERE id = 1) AND l.id = 1",
            "CREATE VIEW definer_secret.v_lateral_on AS SELECT t1.id, t2.c FROM definer_secret.base t1 LEFT JOIN LATERAL (SELECT t1.c + 1 AS c) t2 ON t2.c = (SELECT MAX(c) + 1 FROM definer_secret.base)",
            "CREATE VIEW definer_secret.v_lateral_on_exists AS SELECT t1.id, t2.c FROM definer_secret.base t1 LEFT JOIN LATERAL (SELECT t1.c + 1 AS c) t2 ON EXISTS(SELECT 1 FROM definer_secret.base WHERE id = 1)",
            "CREATE TABLE definer_secret.leak_base (id INT PRIMARY KEY, secret VARCHAR(32))",
            "INSERT INTO definer_secret.leak_base VALUES (1, 'topsecret')",
            "CREATE VIEW definer_secret.v_leak AS SELECT (SELECT secret FROM definer_secret.leak_base WHERE id = 1) AS x",
            "CREATE TABLE definer_secret.allowed_base (id INT PRIMARY KEY, secret VARCHAR(32))",
            "INSERT INTO definer_secret.allowed_base VALUES (1, 'oracle')",
            "CREATE TABLE definer_secret.denied_base (id INT PRIMARY KEY)",
            "INSERT INTO definer_secret.denied_base VALUES (1)",
            "CREATE USER 'definer_low'@'%'",
            "CREATE USER 'definer_noview'@'%'",
            "CREATE DEFINER='definer_low'@'%' VIEW definer_secret.v_bad AS SELECT (SELECT c FROM definer_secret.base WHERE id = 1) AS x",
            "CREATE DEFINER='definer_low'@'%' VIEW definer_secret.v_bad_noview AS SELECT (SELECT c FROM definer_secret.base WHERE id = 1) AS x",
            "GRANT SELECT ON definer_secret.allowed_base TO 'definer_low'@'%'",
            "CREATE DEFINER='definer_low'@'%' VIEW definer_secret.v_partial_bad AS SELECT (SELECT SLEEP(1) FROM definer_secret.allowed_base WHERE id = 1) AS x FROM definer_secret.denied_base",
            "GRANT SELECT ON definer_secret.v TO 'definer_low'@'%'",
            "GRANT SELECT ON definer_secret.v_exists TO 'definer_low'@'%'",
            "GRANT SELECT ON definer_secret.v_join TO 'definer_low'@'%'",
            "GRANT SELECT ON definer_secret.v_left_join TO 'definer_low'@'%'",
            "GRANT SELECT ON definer_secret.v_on_exists TO 'definer_low'@'%'",
            "GRANT SELECT ON definer_secret.v_left_on_exists TO 'definer_low'@'%'",
            "GRANT SELECT ON definer_secret.v_join_star TO 'definer_low'@'%'",
            "GRANT SELECT ON definer_secret.v_left_join_nullable TO 'definer_low'@'%'",
            "GRANT SELECT ON definer_secret.v_right_join_nullable TO 'definer_low'@'%'",
            "GRANT SELECT ON definer_secret.v_right_on_col TO 'definer_low'@'%'",
            "GRANT SELECT ON definer_secret.v_right_on_exists_col TO 'definer_low'@'%'",
            "GRANT SELECT ON definer_secret.v_lateral_on TO 'definer_low'@'%'",
            "GRANT SELECT ON definer_secret.v_lateral_on_exists TO 'definer_low'@'%'",
            "GRANT SELECT ON definer_secret.v_bad TO 'definer_low'@'%'",
            "GRANT SELECT ON definer_secret.v_partial_bad TO 'definer_low'@'%'",
            "CREATE SQL SECURITY INVOKER VIEW definer_secret.v_inv AS SELECT (SELECT c FROM definer_secret.base WHERE id = 1) AS x",
            "GRANT SELECT ON definer_secret.v_inv TO 'definer_low'@'%'",
            "CREATE SQL SECURITY INVOKER VIEW definer_secret.v_inv_nested AS SELECT (SELECT SLEEP(1)) AS x FROM definer_secret.base",
            "GRANT SELECT ON definer_secret.v_inv_nested TO 'definer_low'@'%'",
            "CREATE SQL SECURITY INVOKER VIEW definer_secret.v_inv_sleep AS SELECT (SELECT SLEEP(1)) AS x",
            "CREATE SQL SECURITY INVOKER VIEW definer_secret.v_inv_ok AS SELECT (SELECT MAX(id) FROM definer_secret.allowed_base) AS x FROM definer_secret.allowed_base",
            "GRANT SELECT ON definer_secret.v_inv_ok TO 'definer_low'@'%'",
            "CREATE VIEW definer_secret.inner_v AS SELECT (SELECT c FROM definer_secret.base WHERE id = 1) AS x",
            "CREATE VIEW definer_secret.outer_v AS SELECT x FROM definer_secret.inner_v",
            "CREATE VIEW definer_secret.v_outer_sub AS SELECT (SELECT x FROM definer_secret.inner_v) AS y",
            "CREATE USER 'definer_outeronly'@'%'",
            "GRANT SELECT ON definer_secret.outer_v TO 'definer_outeronly'@'%'",
            "GRANT SELECT ON definer_secret.v_outer_sub TO 'definer_outeronly'@'%'",
        ],
    );
    let catalog = root.shared_catalog();
    let mut tk = session_as(&registry, catalog.clone(), "definer_low", "%");
    // The caller needs SELECT on the view alone, whose definer reads the base
    // table; the body's subqueries wait for the execution.
    for (sql, expected) in [
        ("SELECT * FROM definer_secret.v", "42"),
        ("SELECT * FROM definer_secret.v_exists", "1"),
        ("SELECT (SELECT x FROM definer_secret.v) AS y", "42"),
        ("SELECT * FROM definer_secret.v_join", "1"),
        ("SELECT * FROM definer_secret.v_left_join", "1"),
        ("SELECT * FROM definer_secret.v_on_exists", "1"),
        ("SELECT * FROM definer_secret.v_left_on_exists", "1"),
        ("SELECT * FROM definer_secret.v_join_star", "1 42 1 42"),
        ("SELECT lid, rc FROM definer_secret.v_left_join_nullable WHERE rc IS NULL", "2 <nil>"),
        ("SELECT lc, rid FROM definer_secret.v_right_join_nullable WHERE lc IS NULL", "<nil> 3"),
        ("SELECT * FROM definer_secret.v_right_on_col", "1"),
        ("SELECT * FROM definer_secret.v_right_on_exists_col", "1"),
        ("SELECT * FROM definer_secret.v_lateral_on", "1 43"),
        ("SELECT * FROM definer_secret.v_lateral_on_exists", "1 43"),
    ] {
        assert_eq!(rows_of(&mut tk, sql), [expected], "{sql}");
    }

    // A definer without the privileges makes the view invalid, before the
    // body's subquery runs.
    refused_at_once(&mut tk, "SELECT * FROM definer_secret.v_bad", 1356);
    refused_at_once(&mut tk, "SELECT * FROM definer_secret.v_partial_bad", 1356);

    // An invalid view is told to a caller without SELECT on it too.
    let mut no_view = session_as(&registry, catalog.clone(), "definer_noview", "%");
    refused_at_once(&mut no_view, "SELECT * FROM definer_secret.v_bad_noview", 1356);
    let message = refused_at_once(&mut no_view, "SELECT UUID_TO_BIN(x) FROM definer_secret.v_leak", 1142);
    assert!(!message.contains("topsecret"), "{message}");

    // A caller without SELECT on an INVOKER view runs none of its body.
    refused_at_once(&mut tk, "SELECT * FROM definer_secret.v_inv_sleep", 1142);

    let mut outer_only = session_as(&registry, catalog.clone(), "definer_outeronly", "%");
    assert_eq!(rows_of(&mut outer_only, "SELECT * FROM definer_secret.outer_v"), ["42"]);
    assert_eq!(rows_of(&mut outer_only, "SELECT * FROM definer_secret.v_outer_sub"), ["42"]);

    // An INVOKER view reads with the caller's privileges: a missing one is a
    // denial, not an invalid view.
    refused_at_once(&mut tk, "SELECT * FROM definer_secret.v_inv", 1142);
    refused_at_once(
        &mut tk,
        "SELECT (SELECT x FROM definer_secret.v_inv_nested) FROM definer_secret.allowed_base",
        1142,
    );
    assert_eq!(rows_of(&mut tk, "SELECT * FROM definer_secret.v_inv_ok"), ["1"]);
    assert_eq!(rows_of(&mut tk, "SELECT (SELECT x FROM definer_secret.v_inv_ok)"), ["1"]);

    // An EXISTS left in a view's body keeps the functional dependencies the
    // ONLY_FULL_GROUP_BY check reads.
    let mut group = session_as(&registry, catalog, "root", "%");
    run_all(
        &mut group,
        &[
            "SET SESSION tidb_enable_new_only_full_group_by_check = ON",
            "SET SESSION sql_mode = ''",
            "CREATE TABLE definer_secret.group_t (a INT, b INT)",
            "INSERT INTO definer_secret.group_t VALUES (1, 10), (2, 10)",
            "CREATE VIEW definer_secret.v_group_bad AS SELECT a, COUNT(*) AS cnt, EXISTS(SELECT 1) AS e FROM definer_secret.group_t GROUP BY b",
            "CREATE VIEW definer_secret.v_group_ok AS SELECT b, COUNT(*) AS cnt, EXISTS(SELECT 1) AS e FROM definer_secret.group_t GROUP BY b",
            "CREATE VIEW definer_secret.v_group_not_exists_bad AS SELECT a, COUNT(*) AS cnt, NOT EXISTS(SELECT 1) AS e FROM definer_secret.group_t GROUP BY b",
            "CREATE VIEW definer_secret.v_group_not_exists_ok AS SELECT b, COUNT(*) AS cnt, NOT EXISTS(SELECT 1) AS e FROM definer_secret.group_t GROUP BY b",
            "CREATE VIEW definer_secret.v_group_scalar_ok AS SELECT b, COUNT(*) AS cnt, (SELECT 1) AS s FROM definer_secret.group_t GROUP BY b",
            "SET SESSION sql_mode = 'ONLY_FULL_GROUP_BY'",
        ],
    );
    assert_eq!(error_of(&mut group, "SELECT * FROM definer_secret.v_group_bad").0, 1055);
    assert_eq!(error_of(&mut group, "SELECT * FROM definer_secret.v_group_not_exists_bad").0, 1055);
    assert_eq!(rows_of(&mut group, "SELECT * FROM definer_secret.v_group_ok"), ["10 2 1"]);
    assert_eq!(rows_of(&mut group, "SELECT * FROM definer_secret.v_group_not_exists_ok"), ["10 2 0"]);
    assert_eq!(rows_of(&mut group, "SELECT * FROM definer_secret.v_group_scalar_ok"), ["10 2 1"]);
}

/// Go `TestMDLViewWithNoPrivilege`.
#[test]
fn mdl_view_with_no_privilege() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut root = crate::tests_support::bootstrap_session(&registry);
    assert!(rows_of(&mut root, "select * from mysql.tidb_mdl_view").is_empty());
    root.run("create user 'test'@'%' identified by ''").unwrap();
    let mut test = session_as(&registry, root.shared_catalog(), "test", "%");
    let (code, message) = error_of(&mut test, "select * from mysql.tidb_mdl_view");
    assert_eq!(code, 1142);
    assert!(message.contains("for table 'tidb_mdl_view'"), "{message}");
}

/// A view whose body reads a memory table in a subquery that runs while the
/// body is planned: at CREATE VIEW, and at each read of an INVOKER view.
#[test]
fn a_view_over_a_memory_table_in_a_subquery() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut root = crate::tests_support::bootstrap_session(&registry);
    for security in ["definer", "invoker"] {
        run_all(
            &mut root,
            &[
                "create database if not exists mem_view",
                &format!(
                    "create or replace sql security {security} view mem_view.v as \
                     select (select count(*) from information_schema.schemata where schema_name = 'mem_view') as x"
                ),
            ],
        );
        assert_eq!(rows_of(&mut root, "select x from mem_view.v"), ["1"], "{security}");
    }
}
