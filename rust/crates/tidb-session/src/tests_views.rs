#![cfg(test)]

use crate::tests_support::*;
use crate::*;

#[test]
fn derived_alias_validation_visits_nested_queries_and_respects_oracle_mode() {
    let mut session = Session::new();
    for sql in [
        "SELECT * FROM (SELECT 1)",
        "EXPLAIN SELECT * FROM (SELECT 1)",
        "SELECT (SELECT 1 FROM (SELECT 1))",
        "SELECT * FROM (SELECT 1 UNION ALL SELECT 2)",
    ] {
        assert_eq!(
            session.run(sql).unwrap_err().to_mysql_error().code,
            1248,
            "{sql}"
        );
    }
    session.run("SET sql_mode = 'ORACLE'").unwrap();
    assert!(session.run("SELECT 1 FROM (SELECT 1)").is_ok());
}

#[test]
fn derived_duplicate_column_preserves_mysql_identity() {
    let mut session = Session::new();
    for sql in [
        "SELECT * FROM (SELECT 1 AS a, 2 AS a) q",
        "SELECT * FROM (SELECT 1 AS A, 2 AS A) q",
    ] {
        let error = session.run(sql).unwrap_err();
        assert_eq!(error.to_mysql_error().code, 1060, "{sql}");
    }
    assert!(session
        .run("SELECT 1 FROM (SELECT 1 AS a, 2 AS A) q")
        .is_ok());
}

/// Every `ALGORITHM` a `CREATE VIEW` may write round-trips through
/// `SHOW CREATE VIEW`, and NONE of them changes what the view returns.
///
/// Captured from Go's mock store: `MERGE` and `TEMPTABLE` print back
/// exactly as written, an omitted clause prints `UNDEFINED`, and all
/// three read the same rows -- on this tier the algorithm is recorded
/// text, because the merge-vs-materialize choice it names is a plan
/// shape, not a result.
#[test]
fn view_algorithm_round_trips_through_show_create_view() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a BIGINT, b BIGINT)").unwrap();
    session
        .run("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
        .unwrap();

    for (written, printed) in [
        ("", "UNDEFINED"),
        ("ALGORITHM=UNDEFINED ", "UNDEFINED"),
        ("ALGORITHM=MERGE ", "MERGE"),
        ("ALGORITHM=TEMPTABLE ", "TEMPTABLE"),
    ] {
        session.run("DROP VIEW IF EXISTS vv").unwrap();
        session
            .run(&format!("CREATE {written}VIEW vv AS SELECT a, b FROM t"))
            .unwrap();
        let (_, rows) = query_text(&mut session, "SHOW CREATE VIEW vv");
        assert_eq!(
            rows[0][1],
            format!(
                "CREATE ALGORITHM={printed} DEFINER=``@`` SQL SECURITY DEFINER VIEW `vv` \
                     (`a`, `b`) AS SELECT `a` AS `a`,`b` AS `b` FROM `test`.`t`"
            )
        );
        let (_, rows) = query_text(&mut session, "SELECT * FROM vv");
        assert_eq!(rows, [["1", "10"], ["2", "20"], ["3", "30"]]);
    }

    // `CREATE OR REPLACE` rewrites the recorded algorithm along with the
    // body, so the replacement's own clause is what prints afterwards.
    session.run("DROP VIEW IF EXISTS vv").unwrap();
    session
        .run("CREATE ALGORITHM=MERGE VIEW vv AS SELECT a FROM t")
        .unwrap();
    session
        .run("CREATE OR REPLACE ALGORITHM=TEMPTABLE VIEW vv AS SELECT b FROM t")
        .unwrap();
    let (_, rows) = query_text(&mut session, "SHOW CREATE VIEW vv");
    assert_eq!(
        rows[0][1],
        "CREATE ALGORITHM=TEMPTABLE DEFINER=``@`` SQL SECURITY DEFINER VIEW `vv` (`b`) \
             AS SELECT `b` AS `b` FROM `test`.`t`"
    );

    // The algorithm and an explicit column list are recorded together.
    session
        .run("CREATE ALGORITHM=MERGE VIEW vw2 (p, q) AS SELECT a, b FROM t")
        .unwrap();
    let (_, rows) = query_text(&mut session, "SHOW CREATE VIEW vw2");
    assert_eq!(
        rows[0][1],
        "CREATE ALGORITHM=MERGE DEFINER=``@`` SQL SECURITY DEFINER VIEW `vw2` (`p`, `q`) \
             AS SELECT `a` AS `a`,`b` AS `b` FROM `test`.`t`"
    );
}

/// A `LATERAL` derived table really is re-evaluated per outer row: the
/// captured counts differ per group, which no uncorrelated single run
/// could produce.
#[test]
fn lateral_derived_table_varies_per_outer_row() {
    let mut session = lateral_session();

    let (names, rows) = query_text(
        &mut session,
        "SELECT t.a, x.cnt FROM t, LATERAL (SELECT COUNT(*) AS cnt FROM s WHERE s.k = t.a) x",
    );
    assert_eq!(names, ["a", "cnt"]);
    assert_eq!(rows, [["1", "2"], ["2", "1"], ["3", "3"]]);

    // The inner relation may be several rows tall: each one is
    // concatenated onto its own outer row.
    let (_, rows) = query_text(
        &mut session,
        "SELECT t.a, x.v FROM t, LATERAL (SELECT v FROM s WHERE s.k = t.a) x",
    );
    assert_eq!(
        rows,
        [
            ["1", "100"],
            ["1", "101"],
            ["2", "200"],
            ["3", "300"],
            ["3", "301"],
            ["3", "302"],
        ]
    );

    // A `LIMIT` inside the subquery applies per outer row, not once.
    let (_, rows) = query_text(
        &mut session,
        "SELECT t.a, x.v FROM t, LATERAL (SELECT v FROM s WHERE s.k = t.a \
             ORDER BY v DESC LIMIT 2) x",
    );
    assert_eq!(
        rows,
        [
            ["1", "101"],
            ["1", "100"],
            ["2", "200"],
            ["3", "302"],
            ["3", "301"],
        ]
    );

    // The join is INNER (Go's `buildLateralJoin` always builds
    // `InnerJoin`), so an outer row whose inner relation is empty is
    // dropped -- captured: `a = 9` matches no `s` row and disappears.
    session.run("INSERT INTO t VALUES (9, 90)").unwrap();
    let (_, rows) = query_text(
        &mut session,
        "SELECT t.a FROM t, LATERAL (SELECT v FROM s WHERE s.k = t.a) x",
    );
    assert_eq!(rows.len(), 6);
    assert!(!rows.iter().any(|row| row[0] == "9"));
    // An inner relation that always has a row keeps every outer row.
    let (_, rows) = query_text(
        &mut session,
        "SELECT t.a FROM t, LATERAL (SELECT 1) x WHERE t.a = 9",
    );
    assert_eq!(rows, [["9"]]);
}

/// The join shapes `buildLateralJoin` accepts and refuses.
#[test]
fn lateral_derived_table_join_shapes() {
    let mut session = lateral_session();

    // A `LATERAL` may correlate with SEVERAL preceding tables at once.
    let (_, rows) = query_text(
        &mut session,
        "SELECT t.a, u.z, x.n FROM t, u, LATERAL (SELECT t.a + u.z AS n) x ORDER BY t.a, u.z",
    );
    assert_eq!(
        rows,
        [
            ["1", "7", "8"],
            ["1", "8", "9"],
            ["2", "7", "9"],
            ["2", "8", "10"],
            ["3", "7", "10"],
            ["3", "8", "11"],
        ]
    );

    // One `LATERAL` may correlate with a preceding `LATERAL`.
    let (_, rows) = query_text(
        &mut session,
        "SELECT * FROM t, LATERAL (SELECT t.a) x, LATERAL (SELECT x.a + 1 AS y) z",
    );
    assert_eq!(
        rows,
        [
            ["1", "10", "1", "2"],
            ["2", "20", "2", "3"],
            ["3", "30", "3", "4"],
        ]
    );

    // CROSS/INNER JOIN read the same as the comma syntax, and an `ON`
    // condition filters the Apply's rows.
    let (_, rows) = query_text(
        &mut session,
        "SELECT t.a, x.v FROM t CROSS JOIN LATERAL (SELECT v FROM s WHERE s.k = t.a) x",
    );
    assert_eq!(rows.len(), 6);
    let (_, rows) = query_text(
        &mut session,
        "SELECT t.a, x.v FROM t JOIN LATERAL (SELECT v FROM s WHERE s.k = t.a) x \
             ON x.v > 200 ORDER BY x.v",
    );
    assert_eq!(rows, [["3", "300"], ["3", "301"], ["3", "302"]]);

    // Go master d152e4b78d3: LEFT JOIN LATERAL null-extends an outer row its
    // subquery answers no row for (Go master gorun); RIGHT still refuses with
    // 3809.
    let (_, rows) = query_text(
        &mut session,
        "SELECT t.a, x.v FROM t LEFT JOIN LATERAL (SELECT v FROM s WHERE s.k = t.a AND v > 200) x \
             ON TRUE ORDER BY t.a, x.v",
    );
    assert_eq!(
        rows,
        [["1", "<nil>"], ["2", "<nil>"], ["3", "300"], ["3", "301"], ["3", "302"]]
    );
    crate::tests_support::assert_err(
        session.run(
            "SELECT t.a FROM t RIGHT JOIN LATERAL (SELECT v FROM s WHERE s.k = t.a) x ON TRUE",
        ),
        3809,
        "Invalid use of LATERAL: RIGHT JOIN is not supported with LATERAL",
    );

    // A leftmost `LATERAL` has nothing to correlate with and reads as an
    // ordinary derived table (captured: it runs).
    let (_, rows) = query_text(&mut session, "SELECT * FROM LATERAL (SELECT 1) x");
    assert_eq!(rows, [["1"]]);
}

#[test]
fn lateral_correlated_projection_names_are_columns_not_expression_text() {
    let mut session = lateral_session();
    let (names, rows) = query_text(
        &mut session,
        "SELECT x.a, z.y FROM t, LATERAL (SELECT t.a) x, \
         LATERAL (SELECT x.a + 1 AS y) z ORDER BY x.a",
    );
    assert_eq!(names, ["a", "y"]);
    assert_eq!(rows, [["1", "2"], ["2", "3"], ["3", "4"]]);
    let (names, rows) = query_text(
        &mut session,
        "SELECT x.renamed FROM t, LATERAL (SELECT t.a AS renamed) x ORDER BY x.renamed",
    );
    assert_eq!(names, ["renamed"]);
    assert_eq!(rows, [["1"], ["2"], ["3"]]);
    let error = session
        .run("SELECT * FROM t RIGHT JOIN LATERAL (SELECT t.a) x ON TRUE")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 3809);
}

/// A `LATERAL` derived table whose body is a set operation (`UNION`/
/// `UNION ALL`), which the correlated-column collector previously did not
/// walk (see `collect_correlated_columns_query` in `driver.rs`). Every case
/// captured from Go's mock store.
#[test]
fn lateral_derived_table_over_set_operation() {
    let mut session = lateral_session();

    // A correlated column referenced in both arms, varying per outer row.
    let (names, rows) = query_text(
        &mut session,
        "SELECT t.a, x.v FROM t, LATERAL \
             (SELECT k AS v FROM s WHERE s.k = t.a \
              UNION \
              SELECT v FROM s WHERE s.v = t.a * 100) x \
             ORDER BY t.a, x.v",
    );
    assert_eq!(names, ["a", "v"]);
    assert_eq!(
        rows,
        [
            ["1", "1"],
            ["1", "100"],
            ["2", "2"],
            ["2", "200"],
            ["3", "3"],
            ["3", "300"],
        ]
    );

    // UNION ALL keeps duplicates the lateral subquery itself produces;
    // plain UNION (no ALL) dedups them -- both per outer row.
    let (_, rows) = query_text(
        &mut session,
        "SELECT t.a, x.v FROM t, LATERAL (SELECT t.a AS v UNION ALL SELECT t.a AS v) x \
             ORDER BY t.a",
    );
    assert_eq!(
        rows,
        [
            ["1", "1"],
            ["1", "1"],
            ["2", "2"],
            ["2", "2"],
            ["3", "3"],
            ["3", "3"],
        ]
    );
    let (_, rows) = query_text(
        &mut session,
        "SELECT t.a, x.v FROM t, LATERAL (SELECT t.a AS v UNION SELECT t.a AS v) x \
             ORDER BY t.a",
    );
    assert_eq!(rows, [["1", "1"], ["2", "2"], ["3", "3"]]);

    // The set operation's own ORDER BY/LIMIT applies to the folded result,
    // not to either arm alone, and still runs once per outer row.
    let (_, rows) = query_text(
        &mut session,
        "SELECT t.a, x.v FROM t, LATERAL \
             (SELECT v FROM s WHERE s.k = t.a \
              UNION \
              SELECT v FROM s WHERE v > 0 \
              ORDER BY v DESC LIMIT 1) x \
             ORDER BY t.a",
    );
    assert_eq!(rows, [["1", "302"], ["2", "302"], ["3", "302"]]);

    // Correlation in only one arm: the other is a constant relation
    // unioned in on every outer row.
    let (_, rows) = query_text(
        &mut session,
        "SELECT t.a, x.v FROM t, LATERAL (SELECT t.a AS v UNION SELECT k AS v FROM s) x \
             ORDER BY t.a, x.v",
    );
    assert_eq!(
        rows,
        [
            ["1", "1"],
            ["1", "2"],
            ["1", "3"],
            ["2", "1"],
            ["2", "2"],
            ["2", "3"],
            ["3", "1"],
            ["3", "2"],
            ["3", "3"],
        ]
    );
}

/// The alias column list, which the grammar allows ONLY on a `LATERAL`
/// derived table -- a plain `(SELECT ...) x(c1)` is a parse error, so the
/// parser is the whole story there and only the lateral form reaches
/// execution.
#[test]
fn lateral_alias_column_list_renames_positionally() {
    let mut session = lateral_session();

    let (names, rows) = query_text(
        &mut session,
        "SELECT x.c FROM t, LATERAL (SELECT COUNT(*) FROM s WHERE s.k = t.a) x(c)",
    );
    assert_eq!(names, ["c"]);
    assert_eq!(rows, [["2"], ["1"], ["3"]]);

    // Captured: a width disagreement is [ddl:1353], the same error a
    // `CREATE VIEW` column list mismatch reports.
    assert_eq!(
        session
            .run("SELECT * FROM t, LATERAL (SELECT 1, 2) x(c)")
            .unwrap_err()
            .to_mysql_error()
            .code,
        1353
    );
    crate::tests_support::assert_err(session.run("SELECT * FROM t, LATERAL (SELECT 1, 2) x(c)"), 1353, "In definition of view, derived table or common table expression, SELECT list and column names list have different column counts");
    crate::tests_support::assert_err(session.run("SELECT * FROM t, LATERAL (SELECT 1) x(c1, c2)"), 1353, "In definition of view, derived table or common table expression, SELECT list and column names list have different column counts");

    // A plain derived table's alias column list never parses.
    assert!(session
        .run("SELECT * FROM (SELECT a, b FROM t) x(c1, c2)")
        .is_err());
}

/// Without `LATERAL`, a derived table cannot see a sibling `FROM` entry:
/// captured as [planner:1054], reported against the clause the reference
/// sits in.
#[test]
fn non_lateral_derived_table_cannot_see_a_sibling() {
    let mut session = lateral_session();

    assert!(session
        .run("SELECT t.a FROM t, (SELECT COUNT(*) AS cnt FROM s WHERE s.k = t.a) x")
        .is_err());
    assert!(session.run("SELECT * FROM t, (SELECT t.a AS q) x").is_err());
}

/// Reading through a view: the plain form, a pushed-down predicate, an
/// explicit column list, a view of a view, and a view joined to a table.
/// Every result captured from upstream Go on a mock store.
#[test]
fn views_are_read_as_their_query() {
    let mut session = view_session();

    // Captured: header [a b], rows 1/10, 2/20, 3/30.
    let (names, rows) = query_text(&mut session, "SELECT * FROM v");
    assert_eq!(names, ["a", "b"]);
    assert_eq!(rows, [["1", "10"], ["2", "20"], ["3", "30"]]);

    // The outer WHERE filters the view's rows.
    let (_, rows) = query_text(&mut session, "SELECT * FROM v WHERE a > 1");
    assert_eq!(rows, [["2", "20"], ["3", "30"]]);
    let (_, rows) = query_text(&mut session, "SELECT a FROM v ORDER BY a DESC");
    assert_eq!(rows, [["3"], ["2"], ["1"]]);

    // The column list renames the body's output, so `a2` is the only name
    // that resolves.
    let (names, rows) = query_text(&mut session, "SELECT * FROM v2");
    assert_eq!(names, ["a2"]);
    assert_eq!(rows, [["1"], ["2"], ["3"]]);
    let (_, rows) = query_text(&mut session, "SELECT a2 FROM v2 WHERE a2 = 2");
    assert_eq!(rows, [["2"]]);

    // A view over a view.
    let (names, rows) = query_text(&mut session, "SELECT * FROM v3");
    assert_eq!(names, ["a", "b"]);
    assert_eq!(rows, [["2", "20"], ["3", "30"]]);

    // A view joined to a base table.
    let (names, rows) = query_text(&mut session, "SELECT v.a, s.c FROM v JOIN s ON v.a = s.a");
    assert_eq!(names, ["a", "c"]);
    assert_eq!(rows, [["1", "x"], ["2", "y"]]);
}

/// `SHOW CREATE VIEW` and `SHOW CREATE TABLE` over a view, asserted
/// against the exact captured text.
#[test]
fn show_create_view_prints_the_stored_definition() {
    let mut session = view_session();

    let (names, rows) = query_text(&mut session, "SHOW CREATE VIEW v");
    assert_eq!(
        names,
        [
            "View",
            "Create View",
            "character_set_client",
            "collation_connection"
        ]
    );
    assert_eq!(
        rows,
        [[
            "v",
            "CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `v` \
                 (`a`, `b`) AS SELECT `a` AS `a`,`b` AS `b` FROM `test`.`t`",
            "utf8mb4",
            "utf8mb4_bin",
        ]]
    );

    // The explicit column list is what the header prints; the body keeps
    // the names it was written with.
    let (_, rows) = query_text(&mut session, "SHOW CREATE VIEW v2");
    assert_eq!(
        rows[0][1],
        "CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `v2` (`a2`) \
             AS SELECT `a` AS `a` FROM `test`.`t`"
    );

    // A view of a view stores its body's columns fully qualified.
    let (_, rows) = query_text(&mut session, "SHOW CREATE VIEW v3");
    assert_eq!(
        rows[0][1],
        "CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `v3` \
             (`a`, `b`) AS SELECT `test`.`v`.`a` AS `a`,`test`.`v`.`b` AS `b` \
             FROM `test`.`v` WHERE `b`>10"
    );

    // SHOW CREATE TABLE over a view prints the view form, header and all.
    let (table_names, table_rows) = query_text(&mut session, "SHOW CREATE TABLE v");
    let (view_names, view_rows) = query_text(&mut session, "SHOW CREATE VIEW v");
    assert_eq!(table_names, view_names);
    assert_eq!(table_rows, view_rows);

    // Captured: [executor:1347]'test.t' is not VIEW.
    crate::tests_support::assert_err(
        session.run("SHOW CREATE VIEW t"),
        1347,
        "'test.t' is not VIEW",
    );

    // An aliased body keeps the alias, both in the FROM and in the
    // column references. Captured from Go.
    session
        .run("CREATE VIEW valias AS SELECT x.a FROM t AS x")
        .unwrap();
    let (_, rows) = query_text(&mut session, "SHOW CREATE VIEW valias");
    assert_eq!(
        rows[0][1],
        "CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `valias` (`a`) \
             AS SELECT `x`.`a` AS `a` FROM `test`.`t` AS `x`"
    );

    // A FROM-less body, whose single column is named after its text.
    session.run("CREATE VIEW vlit AS SELECT 1").unwrap();
    let (_, rows) = query_text(&mut session, "SHOW CREATE VIEW vlit");
    assert_eq!(
        rows[0][1],
        "CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `vlit` (`1`) \
             AS SELECT 1 AS `1`"
    );
    let (names, rows) = query_text(&mut session, "SELECT * FROM vlit");
    assert_eq!(names, ["1"]);
    assert_eq!(rows, [["1"]]);
}

#[test]
fn show_create_view_preserves_creator_identity_and_connection_collation() {
    let mut session = Session::new();
    session.set_user(tidb_parser::auth::UserIdentity::authenticated("root", "127.0.0.1", "root", "%"));
    session
        .run("SET NAMES utf8mb4 COLLATE utf8mb4_general_ci")
        .unwrap();
    session.run("CREATE VIEW vc AS SELECT 1").unwrap();
    session
        .run("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
        .unwrap();

    let (_, rows) = query_text(&mut session, "SHOW CREATE VIEW vc");
    assert_eq!(
        rows,
        [[
            "vc",
            "CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW `vc` (`1`) AS SELECT 1 AS `1`",
            "utf8mb4",
            "utf8mb4_general_ci",
        ]]
    );
}

/// Which statements may name a view, and which report the other kind.
#[test]
fn view_and_table_statements_do_not_cross() {
    let mut session = view_session();

    // Captured: [ddl:1347]'test.t' is not VIEW.
    assert_eq!(
        crate::tests_support::err_code(session.run("DROP VIEW t")),
        1347
    );
    // The refusal really did not drop the table.
    assert_eq!(
        row_text(session.run("SELECT COUNT(*) FROM t")),
        vec![vec!["3".to_owned()]]
    );

    // Captured: [schema:1051]Unknown table 'test.v' -- DROP TABLE does not
    // see a view at all.
    crate::tests_support::assert_err(session.run("DROP TABLE v"), 1051, "Unknown table 'test.v'");
    assert_eq!(row_text(session.run("SELECT COUNT(*) FROM v")).len(), 1);

    // Captured: [schema:1050]Table 'test.v' already exists.
    crate::tests_support::assert_err(
        session.run("CREATE VIEW v AS SELECT 1"),
        1050,
        "Table 'test.v' already exists",
    );
    // OR REPLACE overwrites it instead.
    session
        .run("CREATE OR REPLACE VIEW v AS SELECT a AS a, b AS b FROM t")
        .unwrap();
    let (_, rows) = query_text(&mut session, "SELECT * FROM v");
    assert_eq!(rows, [["1", "10"], ["2", "20"], ["3", "30"]]);

    // Captured: [schema:1051]Unknown table 'test.nosuch', suppressed by
    // IF EXISTS.
    session.run("DROP VIEW IF EXISTS nosuch").unwrap();
    crate::tests_support::assert_err(
        session.run("DROP VIEW nosuch"),
        1051,
        "Unknown table 'test.nosuch'",
    );

    // Captured: [ddl:1353], the column list and the select list disagree.
    crate::tests_support::assert_err(session.run("CREATE VIEW vbad(x, y) AS SELECT a FROM t"), 1353, "In definition of view, derived table or common table expression, SELECT list and column names list have different column counts");

    // Captured: a view is hidden from its own replacement's body, so
    // `SELECT ... FROM v` inside `CREATE OR REPLACE VIEW v` is
    // [planner:1146]Table 'test.v' doesn't exist -- which is also why no
    // directly recursive view can be built.
    crate::tests_support::assert_err(
        session.run("CREATE OR REPLACE VIEW v AS SELECT * FROM v"),
        1146,
        "Table 'test.v' doesn't exist",
    );

    // A comma-separated DROP VIEW drops them all.
    session.run("DROP VIEW v, v2, v3").unwrap();
    let (_, rows) = query_text(&mut session, "SHOW TABLES");
    assert_eq!(rows, [["s"], ["t"]]);
}

/// Writes through a view, which this tier refuses with Go's own messages.
#[test]
fn writes_through_a_view_are_refused() {
    let mut session = view_session();

    // Captured: "insert into view v is not supported now" -- a plain Go
    // error, so it carries no error class.
    crate::tests_support::assert_err(
        session.run("INSERT INTO v VALUES (1, 2)"),
        1105,
        "insert into view v is not supported now",
    );
    // Captured: [planner:1288]The target table v of the UPDATE is not
    // updatable.
    crate::tests_support::assert_err(
        session.run("UPDATE v SET a = 1"),
        1288,
        "The target table v of the UPDATE is not updatable",
    );
    // Captured: "delete view v is not supported now".
    crate::tests_support::assert_err(
        session.run("DELETE FROM v"),
        1105,
        "delete view v is not supported now",
    );
    // None of the refusals touched the base table.
    assert_eq!(
        row_text(session.run("SELECT COUNT(*) FROM t")),
        vec![vec!["3".to_owned()]]
    );
}

/// A view whose base table is dropped: the definition survives, reading
/// it does not.
#[test]
fn a_view_over_a_dropped_table_is_invalid() {
    let mut session = Session::new();
    session.run("CREATE TABLE base (x BIGINT)").unwrap();
    session.run("CREATE VIEW vb AS SELECT x FROM base").unwrap();
    assert_eq!(
        row_text(session.run("SELECT * FROM vb")),
        Vec::<Vec<String>>::new()
    );

    session.run("DROP TABLE base").unwrap();
    // Captured: [planner:1356]View 'test.vb' references invalid table(s)
    // or column(s) or function(s) or definer/invoker of view lack rights
    // to use them.
    crate::tests_support::assert_err(session.run("SELECT * FROM vb"), 1356, "View 'test.vb' references invalid table(s) or column(s) or function(s) or definer/invoker of view lack rights to use them");
    // SHOW CREATE VIEW still answers from the stored definition.
    let (_, rows) = query_text(&mut session, "SHOW CREATE VIEW vb");
    assert_eq!(
        rows[0][1],
        "CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `vb` (`x`) \
             AS SELECT `x` AS `x` FROM `test`.`base`"
    );
}

#[test]
fn invalid_view_dependencies_preserve_mysql_error_identity() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE dependency (a INT, b INT)")
        .unwrap();
    session
        .run("CREATE VIEW invalid_columns AS SELECT a, b FROM dependency")
        .unwrap();
    session.run("ALTER TABLE dependency DROP COLUMN b").unwrap();
    let error = session
        .run("SELECT * FROM invalid_columns")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1356);
    assert!(error.message.contains("test.invalid_columns"));
    session
        .run("CREATE VIEW invalid_table AS SELECT a FROM dependency")
        .unwrap();
    session.run("DROP TABLE dependency").unwrap();
    let error = session
        .run("SELECT * FROM invalid_table")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1356);
    assert!(error.message.contains("test.invalid_table"));
    assert_eq!(
        session
            .run("SELECT * FROM dependency")
            .unwrap_err()
            .to_mysql_error()
            .code,
        1146
    );
}

/// Where a view shows up in the metadata statements.
#[test]
fn views_appear_in_the_metadata_statements() {
    let mut session = view_session();

    // SHOW TABLES lists views beside tables, in one sorted list.
    let (names, rows) = query_text(&mut session, "SHOW TABLES");
    assert_eq!(names, ["Tables_in_test"]);
    assert_eq!(rows, [["s"], ["t"], ["v"], ["v2"], ["v3"]]);

    // SHOW FULL TABLES adds the kind.
    let (names, rows) = query_text(&mut session, "SHOW FULL TABLES");
    assert_eq!(names, ["Tables_in_test", "Table_type"]);
    assert_eq!(
        rows,
        [
            ["s", "BASE TABLE"],
            ["t", "BASE TABLE"],
            ["v", "VIEW"],
            ["v2", "VIEW"],
            ["v3", "VIEW"],
        ]
    );

    // information_schema.tables reports the same kinds.
    let (_, rows) = query_text(
        &mut session,
        "SELECT table_name, table_type FROM information_schema.tables \
             WHERE table_schema = 'test' ORDER BY table_name",
    );
    assert_eq!(
        rows,
        [
            ["s", "BASE TABLE"],
            ["t", "BASE TABLE"],
            ["v", "VIEW"],
            ["v2", "VIEW"],
            ["v3", "VIEW"],
        ]
    );

    // information_schema.views: the captured header, and the stored
    // definition as VIEW_DEFINITION.
    let (names, rows) = query_text(
        &mut session,
        "SELECT * FROM information_schema.views WHERE table_schema = 'test'",
    );
    assert_eq!(
        names,
        [
            "TABLE_CATALOG",
            "TABLE_SCHEMA",
            "TABLE_NAME",
            "VIEW_DEFINITION",
            "CHECK_OPTION",
            "IS_UPDATABLE",
            "DEFINER",
            "SECURITY_TYPE",
            "CHARACTER_SET_CLIENT",
            "COLLATION_CONNECTION",
        ]
    );
    assert_eq!(
        rows[0],
        [
            "def",
            "test",
            "v",
            "SELECT `a` AS `a`,`b` AS `b` FROM `test`.`t`",
            "CASCADED",
            "NO",
            "@",
            "DEFINER",
            "utf8mb4",
            "utf8mb4_bin",
        ]
    );
    assert_eq!(
        rows[2][3],
        "SELECT `test`.`v`.`a` AS `a`,`test`.`v`.`b` AS `b` FROM `test`.`v` WHERE `b`>10"
    );

    // DESCRIBE reports the view's own columns, with no key, default or
    // extra -- captured from Go, where a view's columns carry none.
    let (names, rows) = query_text(&mut session, "DESCRIBE v");
    assert_eq!(names, ["Field", "Type", "Null", "Key", "Default", "Extra"]);
    assert_eq!(
        rows,
        [
            ["a", "bigint", "YES", "", "<nil>", ""],
            ["b", "bigint", "YES", "", "<nil>", ""],
        ]
    );
}

/// A view body that is a set operation, asserted against the captured
/// `SHOW CREATE VIEW` text and the rows the view reads.
#[test]
fn a_view_body_may_be_a_set_operation() {
    let mut session = view_session();

    session
        .run("CREATE VIEW vu AS SELECT a FROM t UNION SELECT a FROM s")
        .unwrap();
    let (_, rows) = query_text(&mut session, "SHOW CREATE VIEW vu");
    assert_eq!(
        rows[0][1],
        "CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `vu` (`a`) \
             AS SELECT `a` AS `a` FROM `test`.`t` UNION SELECT `a` AS `a` FROM `test`.`s`"
    );
    let (names, rows) = query_text(&mut session, "SELECT * FROM vu ORDER BY a");
    assert_eq!(names, ["a"]);
    assert_eq!(rows, [["1"], ["2"], ["3"]]);

    // A statement-level ORDER BY belongs to the whole set operation and
    // is stored with it.
    session
        .run("CREATE VIEW vua AS SELECT a FROM t UNION ALL SELECT a FROM s ORDER BY 1")
        .unwrap();
    let (_, rows) = query_text(&mut session, "SHOW CREATE VIEW vua");
    assert_eq!(
        rows[0][1],
        "CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `vua` (`a`) \
             AS SELECT `a` AS `a` FROM `test`.`t` UNION ALL SELECT `a` AS `a` FROM `test`.`s` \
             ORDER BY 1"
    );
    let (_, rows) = query_text(&mut session, "SELECT * FROM vua");
    assert_eq!(rows, [["1"], ["1"], ["2"], ["2"], ["3"]]);

    // A nested term keeps its parentheses, and a statement-level LIMIT
    // its place after the last term.
    session
        .run("CREATE VIEW vun AS SELECT a FROM t UNION (SELECT a FROM s UNION ALL SELECT a FROM s)")
        .unwrap();
    let (_, rows) = query_text(&mut session, "SHOW CREATE VIEW vun");
    assert_eq!(
        rows[0][1],
        "CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `vun` (`a`) \
             AS SELECT `a` AS `a` FROM `test`.`t` UNION (SELECT `a` AS `a` FROM `test`.`s` \
             UNION ALL SELECT `a` AS `a` FROM `test`.`s`)"
    );
    session
        .run("CREATE VIEW vus AS SELECT a FROM t UNION SELECT a FROM s LIMIT 2")
        .unwrap();
    let (_, rows) = query_text(&mut session, "SHOW CREATE VIEW vus");
    assert_eq!(
        rows[0][1],
        "CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `vus` (`a`) \
             AS SELECT `a` AS `a` FROM `test`.`t` UNION SELECT `a` AS `a` FROM `test`.`s` LIMIT 2"
    );

    // The explicit column list renames the set operation's output; the
    // body keeps the first term's own field names.
    session
        .run("CREATE VIEW vuc(z) AS SELECT a FROM t UNION SELECT a FROM s")
        .unwrap();
    let (_, rows) = query_text(&mut session, "SHOW CREATE VIEW vuc");
    assert_eq!(
        rows[0][1],
        "CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `vuc` (`z`) \
             AS SELECT `a` AS `a` FROM `test`.`t` UNION SELECT `a` AS `a` FROM `test`.`s`"
    );
    let (names, _) = query_text(&mut session, "SELECT * FROM vuc");
    assert_eq!(names, ["z"]);

    // Captured: [planner:1222]The used SELECT statements have a different
    // number of columns.
    crate::tests_support::assert_err(
        session.run("CREATE VIEW vubad AS SELECT a FROM t UNION SELECT a, c FROM s"),
        1222,
        "The used SELECT statements have a different number of columns",
    );
}

/// A view body containing a derived table, and the derived tables a plain
/// `SELECT` may write -- the same code path either way.
#[test]
fn a_view_body_may_contain_a_derived_table() {
    let mut session = view_session();

    session
        .run("CREATE VIEW vd AS SELECT * FROM (SELECT a, b FROM t WHERE b > 10) x")
        .unwrap();
    let (_, rows) = query_text(&mut session, "SHOW CREATE VIEW vd");
    assert_eq!(
        rows[0][1],
        "CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `vd` \
             (`a`, `b`) AS SELECT `x`.`a` AS `a`,`x`.`b` AS `b` FROM (SELECT `a` AS `a`,\
             `b` AS `b` FROM `test`.`t` WHERE `b`>10) AS `x`"
    );
    let (_, rows) = query_text(&mut session, "SELECT * FROM vd");
    assert_eq!(rows, [["2", "20"], ["3", "30"]]);

    // A derived table joined to a base table: the derived side is named
    // by its alias, the base side stays schema-qualified.
    session
        .run("CREATE VIEW vd2 AS SELECT x.a FROM (SELECT a FROM t) AS x JOIN s ON x.a = s.a")
        .unwrap();
    let (_, rows) = query_text(&mut session, "SHOW CREATE VIEW vd2");
    assert_eq!(
        rows[0][1],
        "CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `vd2` (`a`) \
             AS SELECT `x`.`a` AS `a` FROM (SELECT `a` AS `a` FROM `test`.`t`) AS `x` \
             JOIN `test`.`s` ON `x`.`a`=`s`.`a`"
    );
    let (_, rows) = query_text(&mut session, "SELECT * FROM vd2");
    assert_eq!(rows, [["1"], ["2"]]);

    // Captured: [ddl:1248]Every derived table must have its own alias --
    // in a view body and in a plain SELECT alike.
    crate::tests_support::assert_err(
        session.run("CREATE VIEW vnd AS SELECT * FROM (SELECT a FROM t)"),
        1248,
        "Every derived table must have its own alias",
    );
    crate::tests_support::assert_err(
        session.run("SELECT * FROM (SELECT a FROM t)"),
        1248,
        "Every derived table must have its own alias",
    );

    // Captured: [planner:1060]Duplicate column name 'a' -- a derived
    // table is a named relation, so its columns must be unique.
    crate::tests_support::assert_err(
        session.run("SELECT * FROM (SELECT * FROM t JOIN s ON t.a = s.a) q"),
        1060,
        "Duplicate column name 'a'",
    );

    // Plain derived tables: the alias is the only qualifier they answer
    // to, an expression field keeps its written name, and a set
    // operation may sit inside one.
    let (names, rows) = query_text(&mut session, "SELECT * FROM (SELECT a FROM t) x");
    assert_eq!(names, ["a"]);
    assert_eq!(rows, [["1"], ["2"], ["3"]]);
    let (_, rows) = query_text(
        &mut session,
        "SELECT x.a FROM (SELECT a, b FROM t) x WHERE x.b > 10",
    );
    assert_eq!(rows, [["2"], ["3"]]);
    let (_, rows) = query_text(&mut session, "SELECT * FROM (SELECT a + 1 FROM t) x");
    assert_eq!(rows, [["2"], ["3"], ["4"]]);
    let (_, rows) = query_text(
        &mut session,
        "SELECT * FROM (SELECT a FROM t UNION SELECT a FROM s) u ORDER BY a",
    );
    assert_eq!(rows, [["1"], ["2"], ["3"]]);
    // Captured: [planner:1054]Unknown column 't.a' in 'field list' -- the
    // subquery's own tables are not visible outside it.
    assert!(session.run("SELECT t.a FROM (SELECT a FROM t) x").is_err());
}

/// `WITH [LOCAL|CASCADED] CHECK OPTION`: stored and reported, never printed,
/// and never reached -- writes through a view are refused before it would
/// apply. Go's `parseCreateViewStmt` takes a bare `WITH CHECK OPTION` as
/// CASCADED (oracle-captured).
#[test]
fn a_view_check_option_is_stored_and_reported() {
    let mut session = view_session();
    session
        .run("CREATE VIEW vc AS SELECT a, b FROM t WHERE b > 10 WITH CHECK OPTION")
        .unwrap();
    session
        .run("CREATE VIEW vcl AS SELECT a, b FROM t WHERE b > 10 WITH LOCAL CHECK OPTION")
        .unwrap();
    session
        .run("CREATE VIEW vcc AS SELECT a, b FROM t WHERE b > 10 WITH CASCADED CHECK OPTION")
        .unwrap();

    // Captured: SHOW CREATE VIEW prints no check option at all, whichever
    // form was written.
    for view in ["vc", "vcl", "vcc"] {
        let (_, rows) = query_text(&mut session, &format!("SHOW CREATE VIEW {view}"));
        assert_eq!(
            rows[0][1],
            format!(
                "CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `{view}` \
                     (`a`, `b`) AS SELECT `a` AS `a`,`b` AS `b` FROM `test`.`t` WHERE `b`>10"
            )
        );
    }

    // information_schema.views is where it surfaces: LOCAL when written,
    // CASCADED otherwise -- including for a view with no check option at
    // all, which Go still records as CASCADED.
    let (_, rows) = query_text(
        &mut session,
        "SELECT table_name, check_option, is_updatable FROM information_schema.views \
             WHERE table_schema = 'test' AND table_name IN ('v', 'vc', 'vcl', 'vcc') \
             ORDER BY table_name",
    );
    assert_eq!(
        rows,
        [
            ["v", "CASCADED", "NO"],
            ["vc", "CASCADED", "NO"],
            ["vcc", "CASCADED", "NO"],
            ["vcl", "LOCAL", "NO"],
        ]
    );

    // The check would apply to a write, and a write never gets that far.
    crate::tests_support::assert_err(
        session.run("INSERT INTO vcl VALUES (4, 5)"),
        1105,
        "insert into view vcl is not supported now",
    );
}

/// `information_schema.columns` and `SHOW TABLE STATUS` for a view.
#[test]
fn a_view_reports_its_columns_and_status() {
    let mut session = view_session();

    // Captured: a view's columns carry no default, no key and no extra,
    // are nullable, and report the same PRIVILEGES string a base table's
    // columns do.
    let (_, rows) = query_text(
        &mut session,
        "SELECT table_name, column_name, ordinal_position, column_default, is_nullable, \
             data_type, character_maximum_length, numeric_precision, column_type, column_key, \
             extra, privileges FROM information_schema.columns \
             WHERE table_schema = 'test' AND table_name = 'v' ORDER BY ordinal_position",
    );
    assert_eq!(
        rows,
        [
            [
                "v",
                "a",
                "1",
                "<nil>",
                "YES",
                "bigint",
                "<nil>",
                "19",
                "bigint",
                "",
                "",
                "select,insert,update,references",
            ],
            [
                "v",
                "b",
                "2",
                "<nil>",
                "YES",
                "bigint",
                "<nil>",
                "19",
                "bigint",
                "",
                "",
                "select,insert,update,references",
            ],
        ]
    );

    // Captured: SHOW TABLE STATUS answers a view with NULLs and the
    // literal VIEW as its comment; a base table's row keeps its storage
    // metadata.
    let (names, rows) = query_text(&mut session, "SHOW TABLE STATUS LIKE 'v'");
    assert_eq!(names[0], "Name");
    assert_eq!(names[names.len() - 1], "Comment");
    // Create_time is the creating TSO (Go fills it for a view).
    assert_ne!(rows[0][11], "<nil>");
    let mut rows = rows;
    rows[0][11] = "<nil>".to_owned();
    assert_eq!(
        rows,
        [[
            "v", "<nil>", "<nil>", "<nil>", "<nil>", "<nil>", "<nil>", "<nil>", "<nil>", "<nil>",
            "<nil>", "<nil>", "<nil>", "<nil>", "<nil>", "", "<nil>", "VIEW",
        ]]
    );
    let (_, rows) = query_text(&mut session, "SHOW TABLE STATUS LIKE 't'");
    assert_eq!(rows[0][1], "InnoDB");
    assert_eq!(rows[0][rows[0].len() - 1], "");
}

/// `DESC <view>` and `information_schema.columns` DISAGREE about the same
/// column, and that disagreement is TiDB's contract, not a bug.
///
/// Captured from a real TiDB over the view `tests/integrationtest/t/explain`
/// creates:
///
/// ```text
/// desc v                            ->  event_id | varchar(32)    | NO
/// information_schema.columns for v  ->  event_id | var_string(32) | YES
/// ```
///
/// Both halves come from the SAME re-planned type. `tryFillViewColumnType`
/// (`pkg/executor/show.go`) overwrites the stored column with it AND rewrites
/// `VarString` to `Varchar`, so the SHOW row reads the plan's spelling and the
/// plan's NOT NULL. `dataForColumnsInTable` keeps the stored column for
/// `IS_NULLABLE` -- a view's stored columns declare no NOT NULL -- and prints
/// `COLUMN_TYPE` from the un-remapped type. Making the two agree would be the
/// regression.
///
/// The NOT NULL itself is Go's `foldConstant`: a wholly-constant `CAST`
/// evaluates to a non-NULL value, and the fold stamps `NotNullFlag` on the
/// result type. Nothing in the view's own definition says NOT NULL.
#[test]
fn desc_of_a_view_and_information_schema_disagree_the_way_tidb_does() {
    let mut session = Session::new();
    session
        .run(
            "CREATE VIEW v AS SELECT CAST(REPLACE(SUBSTRING_INDEX(\
                 SUBSTRING_INDEX(\"\",',',1),':',-1),'\"','') AS CHAR(32)) AS event_id",
        )
        .unwrap();

    let (_, rows) = query_text(&mut session, "DESC v");
    assert_eq!(rows, [["event_id", "varchar(32)", "NO", "", "<nil>", ""]]);

    let (_, rows) = query_text(
        &mut session,
        "SELECT column_name, data_type, column_type, is_nullable \
             FROM information_schema.columns \
             WHERE table_schema = 'test' AND table_name = 'v'",
    );
    assert_eq!(rows, [["event_id", "varchar", "var_string(32)", "YES"]]);
}

/// A view over a NULLABLE base column keeps reporting `YES` on both surfaces:
/// the fold above only fires for a constant, so it cannot manufacture a NOT
/// NULL where the plan does not have one.
#[test]
fn a_view_over_a_nullable_column_stays_nullable_on_both_surfaces() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE nb (n BIGINT, nn BIGINT NOT NULL)")
        .unwrap();
    session
        .run("CREATE VIEW vn AS SELECT n, nn FROM nb")
        .unwrap();

    let (_, rows) = query_text(&mut session, "DESC vn");
    assert_eq!(
        rows.iter().map(|row| row[2].clone()).collect::<Vec<_>>(),
        ["YES", "NO"]
    );
    // information_schema builds IS_NULLABLE from the view's STORED columns,
    // which declare no NOT NULL at all -- so both read YES here.
    let (_, rows) = query_text(
        &mut session,
        "SELECT is_nullable FROM information_schema.columns \
             WHERE table_schema = 'test' AND table_name = 'vn' ORDER BY ordinal_position",
    );
    assert_eq!(rows, [["YES"], ["YES"]]);
}

/// A view's column types are its base tables' types *now*, not the ones
/// they had at `CREATE VIEW`.
#[test]
fn a_view_column_type_follows_the_base_column() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE bt (x BIGINT, y VARCHAR(10))")
        .unwrap();
    session.run("INSERT INTO bt VALUES (1, 'aa')").unwrap();
    session
        .run("CREATE VIEW vb AS SELECT x, y FROM bt")
        .unwrap();

    let columns_query = "SELECT column_name, data_type, column_type \
                             FROM information_schema.columns \
                             WHERE table_schema = 'test' AND table_name = 'vb' \
                             ORDER BY ordinal_position";
    let (_, rows) = query_text(&mut session, "DESCRIBE vb");
    assert_eq!(rows[0][1], "bigint");
    assert_eq!(rows[1][1], "varchar(10)");
    let (_, rows) = query_text(&mut session, columns_query);
    assert_eq!(
        rows,
        [["x", "bigint", "bigint"], ["y", "varchar", "varchar(10)"],]
    );

    // Captured: altering the base columns shows through immediately, with
    // no touch to the view -- Go re-plans the body for every answer.
    session
        .run("ALTER TABLE bt MODIFY COLUMN y VARCHAR(64)")
        .unwrap();
    session
        .run("ALTER TABLE bt MODIFY COLUMN x VARCHAR(32)")
        .unwrap();
    let (_, rows) = query_text(&mut session, "DESCRIBE vb");
    assert_eq!(rows[0][1], "varchar(32)");
    assert_eq!(rows[1][1], "varchar(64)");
    let (_, rows) = query_text(&mut session, columns_query);
    assert_eq!(
        rows,
        [
            ["x", "varchar", "varchar(32)"],
            ["y", "varchar", "varchar(64)"],
        ]
    );
    let (_, rows) = query_text(&mut session, "SELECT * FROM vb");
    assert_eq!(rows, [["1", "aa"]]);
    // The stored definition never changed.
    let (_, rows) = query_text(&mut session, "SHOW CREATE VIEW vb");
    assert_eq!(
        rows[0][1],
        "CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `vb` (`x`, `y`) \
             AS SELECT `x` AS `x`,`y` AS `y` FROM `test`.`bt`"
    );

    // Dropping a base column breaks the view: the read is ErrViewInvalid,
    // DESCRIBE fails with the body's own error, and the view drops out of
    // information_schema.columns entirely -- all captured.
    session.run("ALTER TABLE bt DROP COLUMN y").unwrap();
    crate::tests_support::assert_err(session.run("SELECT * FROM vb"), 1356, "View 'test.vb' references invalid table(s) or column(s) or function(s) or definer/invoker of view lack rights to use them");
    assert!(session.run("DESCRIBE vb").is_err());
    let (_, rows) = query_text(&mut session, columns_query);
    assert_eq!(rows, Vec::<Vec<String>>::new());
    // information_schema.views still answers from the stored definition.
    let (_, rows) = query_text(
        &mut session,
        "SELECT view_definition FROM information_schema.views \
             WHERE table_schema = 'test' AND table_name = 'vb'",
    );
    assert_eq!(rows, [["SELECT `x` AS `x`,`y` AS `y` FROM `test`.`bt`"]]);
}

/// Go's `PlanBuilder` for `CREATE VIEW` builds the body's plan and reads its
/// schema and output names (`planbuilder.go`, the `*ast.CreateViewStmt`
/// case); the body never runs. A `NEXTVAL` in the body is the observable: on
/// a Go server the sequence's first value after the CREATE is still 1, so a
/// definition that had run its body would hand out 2 here.
#[test]
fn create_view_plans_its_body_without_running_it() {
    let mut session = Session::new();
    session.run("create sequence sq").unwrap();
    session
        .run("create view vseq as select nextval(sq) as n")
        .unwrap();
    let (_, rows) = query_text(&mut session, "select nextval(sq)");
    assert_eq!(rows, [["1"]]);
    // The definition still settled its column from the plan.
    let (columns, rows) = query_text(&mut session, "select n from vseq");
    assert_eq!(columns, ["n"]);
    assert_eq!(rows, [["2"]]);
}

/// Go dropTableObject completes admitted targets in order, preserving earlier
/// effects when a later object's kind, cache state or system guard refuses.
#[test]
fn drop_object_guards_preserve_ordered_completion() {
    let mut session = Session::new();
    session.run("CREATE TABLE first_t(a INT)").unwrap();
    session.run("CREATE TABLE cached_t(a INT)").unwrap();
    session.run("ALTER TABLE cached_t CACHE").unwrap();
    assert_eq!(
        session
            .run("DROP TABLE first_t,cached_t")
            .unwrap_err()
            .to_mysql_error()
            .code,
        8242
    );
    assert_eq!(
        session
            .run("SELECT * FROM first_t")
            .unwrap_err()
            .to_mysql_error()
            .code,
        1146
    );
    session.run("SELECT * FROM cached_t").unwrap();
    session.run("CREATE VIEW first_v AS SELECT 1 AS a").unwrap();
    assert_eq!(
        session
            .run("DROP VIEW first_v,cached_t")
            .unwrap_err()
            .to_mysql_error()
            .code,
        1347
    );
    assert_eq!(
        session
            .run("SELECT * FROM first_v")
            .unwrap_err()
            .to_mysql_error()
            .code,
        1146
    );
}

#[test]
fn drop_table_keeps_sequence_and_protected_system_objects() {
    let mut session = Session::new();
    session
        .run("CREATE SEQUENCE seq_keep START WITH 17")
        .unwrap();
    assert_eq!(
        session
            .run("DROP TABLE seq_keep")
            .unwrap_err()
            .to_mysql_error()
            .code,
        1051
    );
    assert_eq!(
        row_text(session.run("SELECT NEXTVAL(seq_keep)")),
        vec![vec!["17"]]
    );
    session
        .run("CREATE TABLE IF NOT EXISTS mysql.tidb(a INT)")
        .unwrap();
    session.run("CREATE TABLE earlier(a INT)").unwrap();
    assert_eq!(
        session
            .run("DROP TABLE earlier,mysql.tidb")
            .unwrap_err()
            .to_mysql_error()
            .code,
        8267
    );
    assert_eq!(
        session
            .run("SELECT * FROM earlier")
            .unwrap_err()
            .to_mysql_error()
            .code,
        1146
    );
    session.run("SELECT * FROM mysql.tidb").unwrap();
}

#[test]
fn drop_missing_names_are_deferred_and_duplicates_observe_completion() {
    let mut session = Session::new();
    session.run("CREATE TABLE once_t(a INT)").unwrap();
    let error = session
        .run("DROP TABLE absent,once_t,once_t")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1051);
    assert_eq!(error.message, "Unknown table 'test.absent,test.once_t'");
    assert_eq!(
        session
            .run("SELECT * FROM once_t")
            .unwrap_err()
            .to_mysql_error()
            .code,
        1146
    );
    session.run("CREATE VIEW once_v AS SELECT 1 AS a").unwrap();
    session
        .run("DROP VIEW IF EXISTS once_v,once_v,absent")
        .unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        vec![
            vec!["Note", "1051", "Unknown table 'test.once_v'"],
            vec!["Note", "1051", "Unknown table 'test.absent'"],
        ]
    );
}

// Go builds a view query in the submitting session, then ddl.Executor checks
// and publishes its target through the latest persistent infoschema.
#[test]
fn view_owner_batch_create_preserves_local_target_rows() {
    let mut s = Session::new();
    s.run("create temporary table shadow(a int)").unwrap();
    s.run("insert into shadow values(7)").unwrap();
    s.run("create view shadow as select 9 as a").unwrap();
    assert_eq!(row_text(s.run("select a from shadow")), vec![vec!["7"]]);
    s.run("drop temporary table shadow").unwrap();
    assert_eq!(row_text(s.run("select a from shadow")), vec![vec!["9"]]);
}

#[test]
fn view_owner_batch_replace_preserves_local_target_rows() {
    let mut s = Session::new();
    s.run("create view shadow as select 1 as a").unwrap();
    s.run("create temporary table shadow(a int)").unwrap();
    s.run("insert into shadow values(7)").unwrap();
    s.run("create or replace view shadow as select 9 as a")
        .unwrap();
    assert_eq!(row_text(s.run("select a from shadow")), vec![vec!["7"]]);
    s.run("drop temporary table shadow").unwrap();
    assert_eq!(row_text(s.run("select a from shadow")), vec![vec!["9"]]);
}

#[test]
fn view_owner_batch_replace_refuses_persistent_base_table() {
    let mut s = Session::new();
    s.run("create table target(a int)").unwrap();
    s.run("insert into target values(7)").unwrap();
    let err = s
        .run("create or replace view target as select 9 as a")
        .unwrap_err();
    assert_eq!(err.to_mysql_error().code, 1347);
    assert_eq!(row_text(s.run("select a from target")), vec![vec!["7"]]);
}

#[test]
fn view_owner_batch_hidden_base_table_still_refuses_replacement() {
    let mut s = Session::new();
    s.run("create table target(a int)").unwrap();
    s.run("insert into target values(8)").unwrap();
    s.run("create temporary table target(a int)").unwrap();
    s.run("insert into target values(7)").unwrap();
    let err = s
        .run("create or replace view target as select 9 as a")
        .unwrap_err();
    assert_eq!(err.to_mysql_error().code, 1347);
    assert_eq!(row_text(s.run("select a from target")), vec![vec!["7"]]);
    s.run("drop temporary table target").unwrap();
    assert_eq!(row_text(s.run("select a from target")), vec![vec!["8"]]);
}

#[test]
fn view_owner_batch_qualified_target_keeps_query_database() {
    let mut s = Session::new();
    s.run("create database other_db").unwrap();
    s.run("create table source(a int)").unwrap();
    s.run("insert into source values(7)").unwrap();
    s.run("create table other_db.source(a int)").unwrap();
    s.run("insert into other_db.source values(9)").unwrap();
    s.run("create view other_db.v as select a from source")
        .unwrap();
    assert_eq!(row_text(s.run("select a from other_db.v")), vec![vec!["7"]]);
    s.run("use other_db").unwrap();
    assert_eq!(row_text(s.run("select a from v")), vec![vec!["7"]]);
}

#[test]
fn view_owner_batch_query_error_precedes_target_collision() {
    let mut s = Session::new();
    s.run("create view target as select 1 as a").unwrap();
    let err = s
        .run("create view target as select a from absent")
        .unwrap_err();
    assert_eq!(err.to_mysql_error().code, 1146);
    assert_eq!(row_text(s.run("select a from target")), vec![vec!["1"]]);
}

#[test]
fn view_owner_batch_local_query_source_remains_forbidden() {
    let mut s = Session::new();
    s.run("create table source(a int)").unwrap();
    s.run("create temporary table source(a int)").unwrap();
    s.run("create temporary table target(a int)").unwrap();
    let err = s
        .run("create view target as select a from source")
        .unwrap_err();
    assert_eq!(err.to_mysql_error().code, 1352);
    s.run("select a from target").unwrap();
}

/// Go's `QBHintHandler` rewrites each SELECT's `TableHints` in place,
/// moving view query-block hints out of the outer block, and the view body's
/// blocks take the `QueryBlockOffset` that body's own walk numbered from 1.
/// The outer block read its original hints (warning "unknown query block
/// name") and the body's blocks continued the outer numbering, so a hint
/// aimed at a view's query block never reached it.
#[test]
fn view_query_block_hints_reach_the_view_and_nested_view_blocks() {
    let mut session = Session::new();
    for sql in [
        "create table t (a int, b int)",
        "create table t1 (a int, b int)",
        "create table t2 (a int, b int)",
        "create definer='root'@'localhost' view v as select t.a, t.b from t join \
         (select count(*) as a from t1 join t2 on t1.b = t2.b group by t2.a) tt on t.a = tt.a",
        "create definer='root'@'localhost' view v1 as select t.a, t.b from t join \
         (select count(*) as a from t1 join v on t1.b = v.b group by v.a) tt on t.a = tt.a",
    ] {
        session.run(sql).unwrap();
    }
    for sql in [
        "select /*+ qb_name(qb_v_2, v@sel_1 .@sel_2), merge_join(t1@qb_v_2) */ * from v",
        "select /*+ qb_name(qb_v_2, v1@sel_1 . v@sel_2 .@sel_2), merge_join(t1@qb_v_2) */ * from v1",
    ] {
        let explain = row_text(session.run(&format!("explain format='brief' {sql}")))
            .into_iter()
            .map(|row| row.join(" "))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(explain.contains("MergeJoin"), "{sql}:\n{explain}");
        assert_eq!(
            row_text(session.run("show warnings")),
            Vec::<Vec<String>>::new(),
            "{sql}"
        );
    }
}

/// Go rebuilds an inlined CTE from the same AST nodes, whose
/// `QueryBlockOffset` the statement's hint walk fixed (the WITH clause first).
/// Each rebuild advanced the planner's block counter instead, so view
/// query-block hints registered at a CTE body's offset (`v4@sel_4`) missed,
/// and every later block shifted.
#[test]
fn view_hints_inside_inlined_ctes_keep_their_query_block_offsets() {
    let mut session = Session::new();
    for sql in [
        "create table t4 (a int, b int, key idx_a(a), key idx_b(b))",
        "create definer='root'@'localhost' view v4 as select * from t4 where a > 2 and b > 3",
    ] {
        session.run(sql).unwrap();
    }
    let sql = "with d1 as (select a from (select a from (select /*+ qb_name(qb, v4) \
               use_index(t4@qb, idx_a) */ a from v4 where a < 10) as t0 where a < 9) as t1 \
               where a < 8), d2 as (select /*+ qb_name(qb2, v4) use_index(t4@qb2, idx_b) */ a \
               from v4 where b < 10) select * from (select * from d1) as t0 join \
               (select * from d2) as t1";
    let explain = row_text(session.run(&format!("explain format='brief' {sql}")))
        .into_iter()
        .map(|row| row.join(" "))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        explain.contains("index:idx_a(a)") && explain.contains("index:idx_b(b)"),
        "{explain}"
    );
    assert_eq!(row_text(session.run("show warnings")), Vec::<Vec<String>>::new());
}

/// Go `DDLExec.executeCreateView` preprocesses the view's SELECT on its own
/// and refuses a stale read there with 1356, whatever instant it names
/// (`executor/ddl`, issue 25876). The AS OF statement path had stripped the
/// clause and created the view.
#[test]
fn a_stale_read_view_is_invalid() {
    let mut session = Session::new();
    session.run("create table source_table (id int)").unwrap();
    let error = session
        .run("create view v_stale as select * from source_table as of timestamp now()")
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "View 'test.v_stale' references invalid table(s) or column(s) or function(s) or \
         definer/invoker of view lack rights to use them"
    );
}

/// Go plans a view body with its AST expansion, CTEs included: a CTE
/// reference resolves to the CTE (recursive ones to themselves), stays
/// unqualified, and expands as `cte`.`col`, while every SELECT of the body
/// -- CTE definitions, derived tables, IN subqueries -- is aliased.
/// Captured from Go TiDB (planner/core/issuetest TestIssue... `v1`).
#[test]
fn view_bodies_resolve_their_ctes_like_go() {
    let mut session = view_session();
    session.run("create table t2(a int, b int)").unwrap();
    let definition = |session: &mut Session, view: &str| {
        let (_, rows) = query_text(session, &format!("SHOW CREATE VIEW {view}"));
        let text = rows[0][1].clone();
        text[text.find(" AS ").expect("view text") + 4..].to_owned()
    };
    session
        .run(
            "create view cte_v1(id) as with recursive cte(a) as \
             (select 1 union select a+1 from cte where a<3) select * from cte",
        )
        .unwrap();
    assert_eq!(
        definition(&mut session, "cte_v1"),
        "WITH RECURSIVE `cte` (`a`) AS (SELECT 1 AS `1` UNION SELECT `a`+1 AS `a+1` FROM `cte` \
         WHERE `a`<3) SELECT `cte`.`a` AS `a` FROM `cte`"
    );
    assert_eq!(
        query_text(&mut session, "select * from cte_v1").1,
        [["1"], ["2"], ["3"]]
    );
    session
        .run("create view cte_v2 as with c as (select a, b from t2) select * from c")
        .unwrap();
    assert_eq!(
        definition(&mut session, "cte_v2"),
        "WITH `c` AS (SELECT `a` AS `a`,`b` AS `b` FROM `test`.`t2`) SELECT `c`.`a` AS `a`,\
         `c`.`b` AS `b` FROM `c`"
    );
    session
        .run(
            "create view cte_v5 as select * from (with c as (select 1 as k) select * from c) d \
             where d.k in (with e as (select 1) select * from e)",
        )
        .unwrap();
    assert_eq!(
        definition(&mut session, "cte_v5"),
        "SELECT `d`.`k` AS `k` FROM (WITH `c` AS (SELECT 1 AS `k`) SELECT `c`.`k` AS `k` FROM \
         `c`) AS `d` WHERE `d`.`k` IN (WITH `e` AS (SELECT 1 AS `1`) SELECT `e`.`1` AS `1` FROM \
         `e`)"
    );
    let error = session
        .run("create view cte_v3 as with c(x) as (select * from t2) select c.* from c")
        .expect_err("column list width differs")
        .to_mysql_error();
    assert_eq!(error.code, 1353);
}

/// Go `addAliasName` for the view's schema SELECT (issue 29326,
/// ddl/db_integration): an anonymous field repeating an earlier name is
/// renamed `Name_exp_<name>`, then `Name_exp_<n>_<name>`, instead of failing
/// the view on a duplicate column.
#[test]
fn view_renames_duplicated_anonymous_columns_like_go() {
    let mut session = view_session();
    session.run("create view dup_v1 as select 1,1").unwrap();
    assert_eq!(
        query_text(&mut session, "select * from dup_v1").0,
        ["1", "Name_exp_1"]
    );
    session
        .run("create view dup_v2 as select 't', 't', 1 as t")
        .unwrap();
    assert_eq!(
        query_text(&mut session, "select * from dup_v2").0,
        ["Name_exp_t", "Name_exp_1_t", "t"]
    );
}

/// Go plans a view's body in place (`BuildDataSourceFromView`), so a view over
/// an `information_schema` table reads the memory table's rows like the same
/// SELECT would, and DESCRIBE and `information_schema.columns` re-plan its
/// body against the memory table's schema. The statement used to plan the
/// view's body as stored tables, where every `information_schema` table had
/// ID 0: the scan read an unrelated table and the count was 0, and the
/// metadata reads failed or omitted the view.
#[test]
fn a_view_over_an_information_schema_table_reads_its_rows() {
    let mut session = Session::new();
    session
        .run(
            "create view test.mysql_objects as select table_name, table_type \
             from information_schema.tables where table_schema = 'mysql'",
        )
        .unwrap();
    session
        .run("create view test.mysql_count as select count(*) c from test.mysql_objects")
        .unwrap();
    let (_, direct) = query_text(
        &mut session,
        "select count(*) from information_schema.tables where table_schema = 'mysql'",
    );
    assert_ne!(direct[0][0], "0");
    let (_, through_view) = query_text(&mut session, "select count(*) from test.mysql_objects");
    assert_eq!(through_view, direct);
    let (_, nested) = query_text(&mut session, "select c from test.mysql_count");
    assert_eq!(nested, direct);
    let (_, plan) = query_text(
        &mut session,
        "explain format='brief' select * from test.mysql_objects",
    );
    assert!(
        plan.iter()
            .any(|row| row[0].contains("MemTableScan") && row[3] == "table:TABLES"),
        "{plan:?}"
    );
    assert_eq!(
        row_text(session.run("desc test.mysql_objects"))
            .into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>(),
        ["table_name", "table_type"]
    );
    assert_eq!(
        query_text(
            &mut session,
            "select count(*) from information_schema.columns \
             where table_schema = 'test' and table_name = 'mysql_objects'",
        )
        .1,
        [["2"]]
    );
}

/// Go builds a `CREATE VIEW` body with `isCreateView` and `canExpandAST`
/// set: the storage-engine check is skipped ("Skip storage engine check for
/// CreateView"), and `tblInfoFromCol` ignores the body's tables, so an
/// ungrouped column is not reported -- oracle-captured: the view is created
/// where the same SELECT is 1055, and `planner/core/integration`'s view under
/// `tidb_isolation_read_engines = 'tiflash,tidb'` is created.
#[test]
fn a_create_view_body_skips_engine_and_group_by_checks() {
    let mut session = Session::new();
    session.run("create table t1(a int, b int)").unwrap();
    let error = session
        .run("select avg(a), t1.* from t1 group by a")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1055, "{error:?}");
    session
        .run("create view v1 as select avg(a), t1.* from t1 group by a")
        .unwrap();
    session
        .run("create view v2 as select avg(a), b from t1 group by a")
        .unwrap();
    session
        .run("set @@session.tidb_isolation_read_engines = 'tiflash,tidb'")
        .unwrap();
    session
        .run("create view v3 (a, avg_b) as select a, avg(b) from t1 group by a")
        .unwrap();
}

/// Go parses a view body as a statement-level query: a parenthesized body
/// keeps its braces, an outer `ORDER BY` stays outside them, and a
/// parenthesized `WITH` stays inside (Go master's answers).
#[test]
fn a_parenthesized_view_body_keeps_its_braces() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT, b INT)").unwrap();
    session.run("INSERT INTO t VALUES (1, 1), (2, 2)").unwrap();
    for (name, body, definition, rows) in [
        (
            "v1",
            "(select a from t) order by a",
            "(SELECT `a` AS `a` FROM `test`.`t`) ORDER BY `a`",
            vec![vec!["1"], vec!["2"]],
        ),
        (
            "v2",
            "(with c as (select 1 x) select * from c)",
            "(WITH `c` AS (SELECT 1 AS `x`) SELECT `c`.`x` AS `x` FROM `c`)",
            vec![vec!["1"]],
        ),
        (
            "v4",
            "(select a from t order by a desc limit 1) order by a limit 1",
            "(SELECT `a` AS `a` FROM `test`.`t` ORDER BY `a` DESC LIMIT 1) ORDER BY `a` LIMIT 1",
            vec![vec!["2"]],
        ),
    ] {
        session
            .run(&format!("CREATE VIEW {name} AS {body}"))
            .unwrap_or_else(|err| panic!("{body}: {err:?}"));
        let (_, shown) = query_text(&mut session, &format!("SHOW CREATE VIEW {name}"));
        assert!(
            shown[0][1].ends_with(&format!("AS {definition}")),
            "{shown:?}"
        );
        assert_eq!(
            row_text(session.run(&format!("SELECT * FROM {name}"))),
            rows,
            "{name}"
        );
    }
    // A bare WITH CHECK OPTION is CASCADED, which SHOW CREATE VIEW omits.
    session
        .run("CREATE VIEW v3 AS SELECT a FROM t WITH CHECK OPTION")
        .unwrap();
    let (_, shown) = query_text(&mut session, "SHOW CREATE VIEW v3");
    assert!(
        shown[0][1].ends_with("AS SELECT `a` AS `a` FROM `test`.`t`"),
        "{shown:?}"
    );
}

/// Go reads a schema-qualified table without a current database: no `ErrNoDB`.
/// (`TestFieldList` and `TestIssue53490` in `privilege/privileges` run as users
/// whose connection selected no schema.)
#[test]
fn qualified_statements_need_no_current_database() {
    let mut session = Session::new();
    session.run("CREATE DATABASE nodb").unwrap();
    session
        .run("CREATE TABLE nodb.tt1 (id INT, pid INT, name VARCHAR(20), fullname VARCHAR(20))")
        .unwrap();
    session
        .run("INSERT INTO nodb.tt1 VALUES (1, NULL, 'a', ''), (2, 1, 'b', '')")
        .unwrap();
    session.deselect_database();
    session.run("DESC nodb.tt1").unwrap();
    session
        .run(
            "WITH t_f AS (SELECT id, pid, name, 'AAA' fullname FROM nodb.tt1) \
             UPDATE nodb.tt1 INNER JOIN t_f SET tt1.fullname = t_f.fullname WHERE tt1.id = t_f.id",
        )
        .unwrap();
    assert_eq!(
        session
            .run(
                "WITH t_f AS (SELECT id, pid, name, 'AAA' fullname FROM nodb.tt1) \
                 UPDATE nodb.tt1 INNER JOIN t_f SET t_f.fullname = t_f.fullname \
                 WHERE tt1.id = t_f.id"
            )
            .unwrap_err()
            .to_mysql_error()
            .code,
        1288
    );
}

/// `TestCreateViewIsolationRead`: a view body's `ErrInternal` (no access path
/// under `tidb_isolation_read_engines`) passes through the view wrapper as
/// 1815 instead of becoming `ErrViewInvalid` (1356).
#[test]
fn a_view_body_without_an_access_path_keeps_its_internal_error() {
    let mut session = Session::new();
    session.run("create table t (a int, b int)").unwrap();
    session
        .run("set session tidb_isolation_read_engines = 'tiflash,tidb'")
        .unwrap();
    session
        .run("create view v0 (a, avg_b) as select a, avg(b) from t group by a")
        .unwrap();
    assert_eq!(
        session.run("select * from v0").unwrap_err().to_mysql_error().code,
        1815
    );
    session
        .run("set session tidb_isolation_read_engines = 'tikv,tiflash,tidb'")
        .unwrap();
    session.run("select * from v0").unwrap();
}

/// What `DESC`, `SHOW CREATE VIEW` and the stored text say about view bodies
/// whose names or nullability Go derives from its LOGICAL plan, captured from
/// Go: a literal is NOT NULL, a CTE's columns are nullable (but keep the base
/// column's key flag), `FOR UPDATE` is stripped from the stored body, and a
/// parenthesised or unary-plus column is named by its source text.
#[test]
fn view_columns_follow_go_plan_nullability_and_names() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (id INT PRIMARY KEY, x INT, y VARCHAR(10))")
        .unwrap();
    for sql in [
        "CREATE VIEW w_lit AS SELECT 'a', 'bc' AS c, DATE '2020-01-01', +'q'",
        "CREATE VIEW w_cte AS WITH c AS (SELECT id FROM t) SELECT * FROM c",
        "CREATE VIEW w_union AS SELECT id FROM t UNION ALL SELECT 'zz'",
        "CREATE VIEW w_plus AS SELECT +x, (x), +(x), +id FROM t",
        "CREATE VIEW w_lock AS SELECT id, x FROM t FOR UPDATE",
    ] {
        session.run(sql).unwrap();
    }
    let desc = |session: &mut Session, view: &str| {
        row_text(session.run(&format!("DESC {view}")))
            .into_iter()
            .map(|row| format!("{} {} {} {}", row[0], row[1], row[2], row[3]))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        desc(&mut session, "w_lit"),
        ["a varchar(1) NO ", "c varchar(2) NO ", "DATE '2020-01-01' date NO ", "q varchar(1) NO "]
    );
    assert_eq!(desc(&mut session, "w_cte"), ["id int YES PRI"]);
    assert_eq!(desc(&mut session, "w_union"), ["id varchar(20) NO PRI"]);
    assert_eq!(
        desc(&mut session, "w_plus"),
        ["+x int YES ", "(x) int YES ", "+(x) int YES ", "+id int NO PRI"]
    );
    let shown = row_text(session.run("SHOW CREATE VIEW w_lock"));
    // Go leaves the clause's separating space behind (captured).
    assert!(shown[0][1].ends_with("FROM `test`.`t` "), "{shown:?}");
}

/// `*` over a `USING` join lists the joined column once and first (Go
/// `coalesceCommonColumns`), and a view column's key flag comes from the base
/// column's type flags.
#[test]
fn using_join_star_and_no_default_columns_follow_go() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE ja (id INT PRIMARY KEY, x INT)")
        .unwrap();
    session.run("CREATE TABLE jb (id INT, y INT)").unwrap();
    session
        .run("CREATE VIEW ju AS SELECT * FROM ja JOIN jb USING (id)")
        .unwrap();
    let names = |session: &mut Session, view: &str| {
        row_text(session.run(&format!("DESC {view}")))
            .into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(names(&mut session, "ju"), ["id", "x", "y"]);
    session
        .run("CREATE TABLE nd (a INT NOT NULL, b TEXT NOT NULL)")
        .unwrap();
    let defaults = row_text(session.run(
        "SELECT column_name, column_default FROM information_schema.columns \
         WHERE table_schema = 'test' AND table_name = 'nd' ORDER BY ordinal_position",
    ));
    assert_eq!(defaults, [["a", "NULL"], ["b", "NULL"]]);
}

/// Go's preprocessor walks the whole `CREATE VIEW`, so a view body's
/// `SQL_CALC_FOUND_ROWS`, which has no native count outside a top-level
/// SELECT (Go master 2bb0d68d5da), is refused (error 1235) and no view is
/// left behind.
#[test]
fn create_view_refuses_noop_clauses_in_its_body() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT PRIMARY KEY)").unwrap();
    let error = session
        .run("CREATE VIEW v AS SELECT SQL_CALC_FOUND_ROWS a FROM t")
        .expect_err("the gated clause is refused");
    assert!(
        error.to_string().contains("doesn't yet support 'SQL_CALC_FOUND_ROWS outside a top-level SELECT'"),
        "{error}"
    );
    assert!(session.run("SHOW CREATE VIEW v").is_err());
    session.run("SET tidb_enable_noop_functions = ON").unwrap();
    session
        .run("CREATE VIEW v AS SELECT SQL_CALC_FOUND_ROWS a FROM t")
        .unwrap();
}

/// Stored view text and column types captured from Go for bodies whose
/// canonical form differs from the source: a table-qualified star, GROUP BY
/// and HAVING resolved through select aliases, aggregates in HAVING and
/// ORDER BY re-qualified, ROLLUP making the grouping column nullable, and
/// DATE_FORMAT's worst-case width.
#[test]
fn view_bodies_store_go_s_canonical_text_and_types() {
    let mut session = Session::new();
    for sql in [
        "CREATE DATABASE vs",
        "USE vs",
        "CREATE TABLE t1 (a INT PRIMARY KEY, B INT, c VARCHAR(20), d DECIMAL(10,2), e DATETIME)",
        "CREATE VIEW w2 AS SELECT t1.* FROM t1",
        "CREATE VIEW w9 AS SELECT a x, SUM(b) s FROM t1 GROUP BY x HAVING s > 3",
        "CREATE VIEW w10 AS SELECT a, SUM(b) s FROM t1 GROUP BY a HAVING SUM(b) > 3 \
         ORDER BY SUM(b) DESC, a LIMIT 2 OFFSET 1",
        "CREATE VIEW w11 AS SELECT a, count(*) FROM t1 GROUP BY 1",
        "CREATE VIEW w55 AS SELECT a, SUM(b) AS s2 FROM t1 GROUP BY a ORDER BY s2, SUM(b)",
        "CREATE VIEW w43 AS SELECT a FROM t1 GROUP BY a WITH ROLLUP",
        "CREATE VIEW w17 AS SELECT date_format(e,'%Y') FROM t1",
    ] {
        session.run(sql).unwrap();
    }
    let text = |session: &mut Session, view: &str| {
        let shown = row_text(session.run(&format!("SHOW CREATE VIEW {view}")));
        let create = shown[0][1].clone();
        let body = create.split(" AS SELECT ").nth(1).unwrap().to_owned();
        format!("SELECT {body}")
    };
    assert_eq!(
        text(&mut session, "w2"),
        "SELECT `vs`.`t1`.`a` AS `a`,`vs`.`t1`.`B` AS `B`,`vs`.`t1`.`c` AS `c`,\
         `vs`.`t1`.`d` AS `d`,`vs`.`t1`.`e` AS `e` FROM `vs`.`t1`"
    );
    assert_eq!(
        text(&mut session, "w9"),
        "SELECT `a` AS `x`,SUM(`b`) AS `s` FROM `vs`.`t1` GROUP BY `a` HAVING `s`>3"
    );
    assert_eq!(
        text(&mut session, "w10"),
        "SELECT `a` AS `a`,SUM(`b`) AS `s` FROM `vs`.`t1` GROUP BY `a` \
         HAVING SUM(`vs`.`t1`.`B`)>3 ORDER BY SUM(`vs`.`t1`.`B`) DESC,`a` LIMIT 1,2"
    );
    assert_eq!(
        text(&mut session, "w11"),
        "SELECT `a` AS `a`,COUNT(1) AS `count(*)` FROM `vs`.`t1` GROUP BY `a`"
    );
    assert_eq!(
        text(&mut session, "w55"),
        "SELECT `a` AS `a`,SUM(`b`) AS `s2` FROM `vs`.`t1` GROUP BY `a` \
         ORDER BY `s2`,SUM(`vs`.`t1`.`B`)"
    );
    let desc = |session: &mut Session, view: &str| {
        row_text(session.run(&format!("DESC {view}")))
            .into_iter()
            .map(|row| format!("{} {} {} {}", row[0], row[1], row[2], row[3]))
            .collect::<Vec<_>>()
    };
    assert_eq!(desc(&mut session, "w43"), ["a int YES PRI"]);
    assert_eq!(desc(&mut session, "w17"), ["date_format(e,'%Y') varchar(11) YES "]);
}

/// Go stores the body its planner expanded (`buildDDL` with `canExpandAST`,
/// then `ddl.BuildViewInfo`), so every SELECT of the body is expanded the way
/// the planner resolves it -- a subquery in ORDER BY, a LATERAL derived
/// table, a subquery whose aggregate belongs to the outer block -- and a
/// column of a CTE restores without the schema the planner gave it. Captured
/// from the Go oracle, `m2_view` read as `test`.
#[test]
fn a_view_body_is_stored_as_the_planner_expanded_it() {
    let mut session = Session::new();
    session.run("create table t (a int, b varchar(10), c int)").unwrap();
    for sql in [
        "create view z6 as select x.a from t x join lateral \
         (select a from t where t.a = x.a) y",
        "create view z7 as select a from t order by (select max(c) from t)",
        "create view z8 as with c as (select a, b from t) select test.c.a, c.b from c \
         where test.c.a > 0 group by test.c.a, c.b having count(test.c.a) > 0",
        "create view z9 as select a, (select sum(t.c)) from t group by a",
        "create view z4 as select a from t union \
         (select a from t union select a from t for update)",
    ] {
        session.run(sql).unwrap();
    }
    let body = |session: &mut Session, view: &str| {
        let (_, rows) = query_text(
            session,
            &format!(
                "select view_definition from information_schema.views \
                 where table_schema = 'test' and table_name = '{view}'"
            ),
        );
        rows[0][0].clone()
    };
    assert_eq!(
        body(&mut session, "z6"),
        "SELECT `x`.`a` AS `a` FROM `test`.`t` AS `x` JOIN LATERAL \
         (SELECT `a` AS `a` FROM `test`.`t` WHERE `t`.`a`=`x`.`a`) AS `y`"
    );
    assert_eq!(
        body(&mut session, "z7"),
        "SELECT `a` AS `a` FROM `test`.`t` ORDER BY \
         (SELECT MAX(`c`) AS `max(c)` FROM `test`.`t`)"
    );
    assert_eq!(
        body(&mut session, "z8"),
        "WITH `c` AS (SELECT `a` AS `a`,`b` AS `b` FROM `test`.`t`) \
         SELECT `c`.`a` AS `a`,`c`.`b` AS `b` FROM `c` WHERE `c`.`a`>0 \
         GROUP BY `c`.`a`,`c`.`b` HAVING COUNT(`c`.`a`)>0"
    );
    assert_eq!(
        body(&mut session, "z9"),
        "SELECT `a` AS `a`,(SELECT SUM(`t`.`c`) AS `sum(t.c)`) AS `(select sum(t.c))` \
         FROM `test`.`t` GROUP BY `a`"
    );
    assert_eq!(
        body(&mut session, "z4"),
        "SELECT `a` AS `a` FROM `test`.`t` UNION (SELECT `a` AS `a` FROM `test`.`t` \
         UNION SELECT `a` AS `a` FROM `test`.`t` )"
    );
}

/// Go's preprocessor enters the CREATE VIEW before its body: the body's lock
/// is `SelectLockNone` by the time `checkSelectNoopFuncs` runs, so a `LOCK IN
/// SHARE MODE` body is created (restored with the trailing space), while an
/// `INTO` clause is `ErrViewSelectClause`. The planner hides the view being
/// defined from its body whether or not it replaces one (`renamingViewName`).
/// Captured from the Go oracle.
#[test]
fn create_view_preprocesses_the_body_and_hides_the_view_it_defines() {
    let mut session = Session::new();
    session.run("create table t (a int, b varchar(10), c int)").unwrap();
    session
        .run("create view z as select a from t lock in share mode")
        .unwrap();
    let (_, rows) = query_text(
        &mut session,
        "select view_definition from information_schema.views where table_name = 'z'",
    );
    assert_eq!(rows, [["SELECT `a` AS `a` FROM `test`.`t` "]]);
    let error = session
        .run("create view z5 as select * from t into outfile '/tmp/z5'")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(
        (error.code, error.message.as_str()),
        (1350, "View's SELECT contains a 'INFO' clause")
    );

    session.run("create view x as select 1 as one").unwrap();
    session.run("create view y as select * from x").unwrap();
    for sql in [
        "create view x as select * from x",
        "create or replace view x as select * from y",
    ] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(
            (error.code, error.message.as_str()),
            (1146, "Table 'test.x' doesn't exist"),
            "{sql}"
        );
    }
}

/// `DESCRIBE` fills a view's column types by building the view as a data
/// source (`tryFillViewColumnType` over `BuildDataSourceFromView`), so a body
/// that no longer resolves is `ErrViewInvalid`, as a read of the view is.
/// Captured from the Go oracle.
#[test]
fn describe_builds_the_view_as_a_data_source() {
    let mut session = Session::new();
    session.run("create table t (a int, b varchar(10), c int)").unwrap();
    session.run("create view v1 as select * from t").unwrap();
    session.run("alter table t drop column c").unwrap();
    for sql in ["select * from v1", "desc v1"] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(
            (error.code, error.message.as_str()),
            (
                1356,
                "View 'test.v1' references invalid table(s) or column(s) or function(s) \
                 or definer/invoker of view lack rights to use them"
            ),
            "{sql}"
        );
    }
}

/// Go fills a view's column types in a system session (`runWithSystemSession`
/// in `tryFillViewColumnType`), whose SQL mode is `ModeNone`: DESCRIBE and
/// `information_schema.columns` answer a view whose body the session's
/// ONLY_FULL_GROUP_BY refuses to read. Captured from the Go oracle.
#[test]
fn view_columns_are_filled_in_a_system_session() {
    let mut session = Session::new();
    session.run("create table t (a int, b varchar(10), c int)").unwrap();
    session
        .run("create view v21 as select a from t having sum(a) > 0")
        .unwrap();
    session
        .run("create view w37 as select a, b from t group by a")
        .unwrap();
    let error = session.run("select * from w37").unwrap_err().to_mysql_error();
    assert_eq!(error.code, 1055, "{error:?}");
    let error = session.run("select * from v21").unwrap_err().to_mysql_error();
    assert_eq!(error.code, 8123, "{error:?}");
    let desc = |session: &mut Session, view: &str| {
        row_text(session.run(&format!("desc {view}")))
            .into_iter()
            .map(|row| format!("{} {}", row[0], row[1]))
            .collect::<Vec<_>>()
    };
    assert_eq!(desc(&mut session, "v21"), ["a int"]);
    assert_eq!(desc(&mut session, "w37"), ["a int", "b varchar(10)"]);
    let (_, rows) = query_text(
        &mut session,
        "select table_name, column_name from information_schema.columns \
         where table_schema = 'test' and table_name in ('v21', 'w37') \
         order by table_name, ordinal_position",
    );
    assert_eq!(rows, [["v21", "a"], ["w37", "a"], ["w37", "b"]]);
}

/// Go parses a stored view body with the reading session's parser switches
/// (`BuildParserConfig`): with `tidb_enable_window_function` off a window
/// call in the body is a syntax error on read, reported as the parser's own
/// error, while DESCRIBE's system session parses it. Captured from the Go
/// oracle.
///
/// Known divergence, not asserted here: Go reports the error at the token
/// AFTER `OVER ()` (`line 1 column 41 near "AS `rn` FROM `test`.`t`"`), because
/// its generated parser still shifts the implicit alias `OVER` and the
/// following `()` before it detects the error; this port's parser fails at the
/// `(` (column 37). The same shift of positions shows for the plain statement.
#[test]
fn a_view_body_is_parsed_with_the_session_parser_config() {
    let mut session = Session::new();
    session.run("create table t (a int, b varchar(10), c int)").unwrap();
    session
        .run("create view u8 as select a, row_number() over () as rn from t")
        .unwrap();
    session.run("set tidb_enable_window_function = 0").unwrap();
    let error = session.run("select * from u8").unwrap_err().to_mysql_error();
    assert_eq!(error.code, 1105, "{error:?}");
    assert!(
        error.message.starts_with("line 1 column "),
        "the parser's own error: {error:?}"
    );
    // DESCRIBE builds the view in a system session whose parser accepts it.
    session.run("desc u8").unwrap();
}

/// Go's `resolveWindowFunction` writes the AST under `canExpandAST` too: a
/// column inside an aggregate of a window function, of its window
/// specification, of a named window or of a window ORDER BY item becomes the
/// select field it resolves to, here the fully qualified column. Captured
/// from the Go oracle.
#[test]
fn a_view_body_records_the_window_resolution() {
    let mut session = Session::new();
    session.run("create table t (a int, b varchar(10), c int)").unwrap();
    for sql in [
        "create view u1 as select a, sum(sum(c)) over () from t group by a",
        "create view u3 as select a, sum(c) from t group by a \
         order by rank() over (order by max(c))",
        "create view u4 as select a, sum(max(c)) over w from t group by a \
         window w as (order by sum(c))",
    ] {
        session.run(sql).unwrap();
    }
    let body = |session: &mut Session, view: &str| {
        let (_, rows) = query_text(
            session,
            &format!(
                "select view_definition from information_schema.views \
                 where table_schema = 'test' and table_name = '{view}'"
            ),
        );
        rows[0][0].clone()
    };
    assert_eq!(
        body(&mut session, "u1"),
        "SELECT `a` AS `a`,SUM(SUM(`test`.`t`.`c`)) OVER () AS `sum(sum(c)) over ()` \
         FROM `test`.`t` GROUP BY `a`"
    );
    assert_eq!(
        body(&mut session, "u3"),
        "SELECT `a` AS `a`,SUM(`c`) AS `sum(c)` FROM `test`.`t` GROUP BY `a` \
         ORDER BY RANK() OVER (ORDER BY MAX(`test`.`t`.`c`))"
    );
    assert_eq!(
        body(&mut session, "u4"),
        "SELECT `a` AS `a`,SUM(MAX(`test`.`t`.`c`)) OVER `w` AS `sum(max(c)) over w` \
         FROM `test`.`t` GROUP BY `a` WINDOW `w` AS (ORDER BY SUM(`test`.`t`.`c`))"
    );
}

/// Go `CreateView` stores a whole `TableInfo`: its version, column IDs and
/// the creator as logged in, beside the account that login matched. SHOW
/// CREATE VIEW and `information_schema.views` print the account, a definer
/// written out prints as written (Go master's stored JSON, captured).
#[test]
fn a_stored_view_is_gos_table_info() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut root = Session::on_accounts(&registry);
    root.run("CREATE TABLE test.t (a INT, b VARCHAR(10))").unwrap();
    root.run("CREATE USER vu@'%'").unwrap();
    root.run("GRANT ALL ON *.* TO vu@'%'").unwrap();
    let mut creator = session_as(&registry, root.shared_catalog(), "vu", "%");
    creator.set_user(tidb_parser::auth::UserIdentity::authenticated("vu", "127.0.0.1", "vu", "%"));
    creator.run("USE test").unwrap();
    creator.run("CREATE VIEW v (x, y) AS SELECT a, b FROM t").unwrap();
    creator
        .run("CREATE DEFINER = 'nobody'@'h' SQL SECURITY INVOKER VIEW v2 AS SELECT a FROM t")
        .unwrap();

    let stored = |name: &str| {
        let catalog = creator.shared_catalog();
        let schema = catalog.lock().unwrap().clone();
        let Some(tidb_infoschema::TableEntry::View(table)) = schema.table_in("test", name) else {
            panic!("{name} is a view");
        };
        let table = table.read();
        let view = table.view.as_ref().unwrap().read().clone();
        let columns: Vec<_> = table
            .columns
            .iter_deref()
            .map(|column| {
                let column = column.read();
                (column.id, column.offset, column.state, column.name.original().to_owned())
            })
            .collect();
        (table.version, table.max_column_id, columns, view.definer.map(|definer| *definer), view.select_stmt)
    };
    let public = tidb_model::SchemaState::PUBLIC;
    assert_eq!(
        stored("v"),
        (
            5,
            2,
            vec![(1, 0, public, "x".to_owned()), (2, 1, public, "y".to_owned())],
            Some(tidb_parser::auth::UserIdentity::authenticated("vu", "127.0.0.1", "vu", "%")),
            "SELECT `a` AS `a`,`b` AS `b` FROM `test`.`t`".to_owned(),
        )
    );
    assert_eq!(
        stored("v2").3,
        Some(tidb_parser::auth::UserIdentity {
            username: "nobody".to_owned(),
            hostname: "h".to_owned(),
            ..Default::default()
        })
    );
    assert_eq!(
        row_text(creator.run("SHOW CREATE VIEW v"))[0][1],
        "CREATE ALGORITHM=UNDEFINED DEFINER=`vu`@`%` SQL SECURITY DEFINER VIEW `v` (`x`, `y`) \
         AS SELECT `a` AS `a`,`b` AS `b` FROM `test`.`t`"
    );
    assert_eq!(
        row_text(creator.run(
            "SELECT TABLE_NAME, DEFINER, SECURITY_TYPE, CHECK_OPTION FROM information_schema.views \
             WHERE TABLE_SCHEMA = 'test' ORDER BY TABLE_NAME"
        )),
        [["v", "vu@%", "DEFINER", "CASCADED"], ["v2", "nobody@h", "INVOKER", "CASCADED"]]
    );
    // The body runs with the rights of the account the definer matches.
    creator.run("INSERT INTO t VALUES (1, 'one')").unwrap();
    assert_eq!(row_text(creator.run("SELECT * FROM v")), [["1", "one"]]);
}
