//! Multi-table `UPDATE`/`DELETE` and `DELETE IGNORE`, checked against a real
//! TiDB session.
//!
//! The original cases were captured from `mockstore`-backed
//! `session.Execute`, reading the affected-row count off
//! `StmtCtx.AffectedRows()` and the error code off the returned
//! `*errors.Error`. `tidb_executor::driver::multi_dml`'s module doc states
//! the rules. Source-linked regressions below also cover current Go branches.

use crate::tests_support::{row_text, warnings_of};
use crate::{Session, StmtResult};

/// Runs `sql` and returns its affected-row count.
fn affected(session: &mut Session, sql: &str) -> u64 {
    match session.run(sql).unwrap() {
        StmtResult::Affected(count) => count,
        other => panic!("expected an affected count from `{sql}`, got {other:?}"),
    }
}

/// One column of a query, as text, so a comparison does not depend on which
/// datum kind the codec hands back.
fn column(session: &mut Session, sql: &str) -> Vec<String> {
    row_text(session.run(sql))
        .into_iter()
        .map(|row| row.join("|"))
        .collect()
}

/// THE rule most likely to be got wrong: a target row reachable through
/// several join paths is updated ONCE.
///
/// Go: `UPDATE a JOIN b ON a.id = b.aid SET a.x = a.x + 1` over
/// `a(1,10),(2,20)` and `b(1,1,100),(2,1,200),(3,2,300)` -- the join matches
/// `a.id = 1` twice -- reports 2 and leaves `a` at `1|11`, `2|21`. A second
/// increment on the doubly-matched row would silently make it 12.
#[test]
fn multi_table_update_writes_a_doubly_matched_row_once() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE a (id INT PRIMARY KEY, x INT)")
        .unwrap();
    session
        .run("CREATE TABLE b (id INT PRIMARY KEY, aid INT, y INT)")
        .unwrap();
    session
        .run("INSERT INTO a VALUES (1, 10), (2, 20)")
        .unwrap();
    session
        .run("INSERT INTO b VALUES (1, 1, 100), (2, 1, 200), (3, 2, 300)")
        .unwrap();

    assert_eq!(
        affected(
            &mut session,
            "UPDATE a JOIN b ON a.id = b.aid SET a.x = a.x + 1"
        ),
        2
    );
    assert_eq!(
        column(&mut session, "SELECT id, x FROM a ORDER BY id"),
        ["1|11", "2|21"]
    );
}

/// The same rule for `DELETE`: a target row reachable twice is removed once
/// and counted once. Go reports 2 for a two-row `h1` matched by three `h2`
/// rows.
#[test]
fn multi_table_delete_removes_a_doubly_matched_row_once() {
    let mut session = Session::new();
    session.run("CREATE TABLE h1 (id INT PRIMARY KEY)").unwrap();
    session
        .run("CREATE TABLE h2 (id INT PRIMARY KEY, hid INT)")
        .unwrap();
    session.run("INSERT INTO h1 VALUES (1), (2)").unwrap();
    session
        .run("INSERT INTO h2 VALUES (1,1), (2,1), (3,2)")
        .unwrap();

    assert_eq!(
        affected(&mut session, "DELETE h1 FROM h1 JOIN h2 ON h1.id = h2.hid"),
        2
    );
    assert!(column(&mut session, "SELECT id FROM h1 ORDER BY id").is_empty());
}

/// Every `SET` right-hand side reads the joined row as the statement found
/// it, ACROSS tables -- so the two assignments swap rather than both landing
/// on one value. Go reports 2 and leaves `s1.x = 9`, `s2.y = 7`.
#[test]
fn multi_table_update_reads_original_values_across_tables() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE s1 (id INT PRIMARY KEY, x INT)")
        .unwrap();
    session
        .run("CREATE TABLE s2 (id INT PRIMARY KEY, y INT)")
        .unwrap();
    session.run("INSERT INTO s1 VALUES (1, 7)").unwrap();
    session.run("INSERT INTO s2 VALUES (1, 9)").unwrap();

    assert_eq!(
        affected(
            &mut session,
            "UPDATE s1, s2 SET s1.x = s2.y, s2.y = s1.x WHERE s1.id = s2.id"
        ),
        2
    );
    assert_eq!(column(&mut session, "SELECT x FROM s1"), ["9"]);
    assert_eq!(column(&mut session, "SELECT y FROM s2"), ["7"]);
}

/// The affected count is CHANGED rows summed over the target tables, not
/// matched rows: Go reports 0 for a join that matches nothing, and 1 when
/// one of two assignments is a no-op.
#[test]
fn multi_table_update_counts_changed_rows_only() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE n1 (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session
        .run("CREATE TABLE n2 (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session.run("INSERT INTO n1 VALUES (1, 1)").unwrap();
    session.run("INSERT INTO n2 VALUES (2, 2)").unwrap();
    assert_eq!(
        affected(
            &mut session,
            "UPDATE n1 JOIN n2 ON n1.id = n2.id SET n1.v = 99, n2.v = 99"
        ),
        0
    );

    session
        .run("CREATE TABLE q1 (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session
        .run("CREATE TABLE q2 (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session.run("INSERT INTO q1 VALUES (1,1),(2,2)").unwrap();
    session.run("INSERT INTO q2 VALUES (1,1),(2,2)").unwrap();
    assert_eq!(
        affected(
            &mut session,
            "UPDATE q1 JOIN q2 ON q1.id = q2.id SET q1.v = q1.v, q2.v = 5 WHERE q1.id = 1"
        ),
        1
    );
    assert_eq!(
        column(&mut session, "SELECT id, v FROM q1 ORDER BY id"),
        ["1|1", "2|2"]
    );
    assert_eq!(
        column(&mut session, "SELECT id, v FROM q2 ORDER BY id"),
        ["1|5", "2|2"]
    );
}

/// `CLIENT_FOUND_ROWS` changes the same join's count from the one changed row
/// to both successfully touched target rows; it does not duplicate writes.
#[test]
fn multi_table_update_counts_unchanged_targets_for_client_found_rows() {
    let mut session = Session::new();
    session.set_client_capability(tidb_mysql::consts::ClientFoundRows);
    session
        .run("CREATE TABLE fq1 (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session
        .run("CREATE TABLE fq2 (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session.run("INSERT INTO fq1 VALUES (1,1)").unwrap();
    session.run("INSERT INTO fq2 VALUES (1,1)").unwrap();

    assert_eq!(
        affected(
            &mut session,
            "UPDATE fq1 JOIN fq2 ON fq1.id = fq2.id SET fq1.v = fq1.v, fq2.v = 5"
        ),
        2
    );
    assert_eq!(column(&mut session, "SELECT v FROM fq1"), ["1"]);
    assert_eq!(column(&mut session, "SELECT v FROM fq2"), ["5"]);
}

/// The update-once key is the target POSITION, so one physical table joined
/// under two aliases is two targets: Go reports 4 for a two-row table and
/// stores the LATER assignment's value.
#[test]
fn multi_table_update_treats_two_aliases_of_one_table_as_two_targets() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE z1 (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session.run("INSERT INTO z1 VALUES (1, 1), (2, 2)").unwrap();

    assert_eq!(
        affected(
            &mut session,
            "UPDATE z1 AS p JOIN z1 AS q ON p.id = q.id SET p.v = p.v + 1, q.v = q.v + 10"
        ),
        4
    );
    assert_eq!(
        column(&mut session, "SELECT id, v FROM z1 ORDER BY id"),
        ["1|11", "2|12"]
    );
}

/// An outer join's NULL-padded side has no row to write, so it is skipped
/// (Go's `unmatchedOuterRow`): 1 for `y2` alone, then 3 once `y1` is a
/// target too.
#[test]
fn multi_table_update_skips_the_null_padded_side_of_an_outer_join() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE y1 (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session
        .run("CREATE TABLE y2 (id INT PRIMARY KEY, yid INT, v INT)")
        .unwrap();
    session.run("INSERT INTO y1 VALUES (1,1),(2,2)").unwrap();
    session.run("INSERT INTO y2 VALUES (1,1,1)").unwrap();

    assert_eq!(
        affected(
            &mut session,
            "UPDATE y1 LEFT JOIN y2 ON y1.id = y2.yid SET y2.v = 9"
        ),
        1
    );
    assert_eq!(column(&mut session, "SELECT id, yid, v FROM y2"), ["1|1|9"]);
    assert_eq!(
        affected(
            &mut session,
            "UPDATE y1 LEFT JOIN y2 ON y1.id = y2.yid SET y1.v = 9, y2.v = 8"
        ),
        3
    );
    assert_eq!(
        column(&mut session, "SELECT id, v FROM y1 ORDER BY id"),
        ["1|9", "2|9"]
    );
    assert_eq!(column(&mut session, "SELECT id, yid, v FROM y2"), ["1|1|8"]);
}

/// An explicitly `JOIN`ed `UPDATE` accepts `ORDER BY`/`LIMIT`, and the
/// `LIMIT` caps the JOINED ROWS reached -- so an ordered `LIMIT 2` writes
/// the two largest keys, not the first two scanned.
#[test]
fn multi_table_update_limit_caps_the_joined_rows_reached() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE g1 (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session
        .run("CREATE TABLE g2 (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session
        .run("INSERT INTO g1 VALUES (1,1),(2,2),(3,3)")
        .unwrap();
    session
        .run("INSERT INTO g2 VALUES (1,1),(2,2),(3,3)")
        .unwrap();

    assert_eq!(
        affected(
            &mut session,
            "UPDATE g1 JOIN g2 ON g1.id = g2.id SET g1.v = g1.v + 10 LIMIT 1"
        ),
        1
    );
    assert_eq!(
        column(&mut session, "SELECT id, v FROM g1 ORDER BY id"),
        ["1|11", "2|2", "3|3"]
    );
    assert_eq!(
        affected(
            &mut session,
            "UPDATE g1 JOIN g2 ON g1.id = g2.id SET g1.v = g1.v + 100 ORDER BY g1.id DESC LIMIT 2"
        ),
        2
    );
    assert_eq!(
        column(&mut session, "SELECT id, v FROM g1 ORDER BY id"),
        ["1|11", "2|102", "3|103"]
    );
}

/// Only the tables in the DELETE list lose rows; the join's other tables are
/// a row source. `DELETE a FROM ...` reports 1, `DELETE a, b FROM ...` 2.
#[test]
fn multi_table_delete_removes_only_the_listed_targets() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE d1 (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session
        .run("CREATE TABLE d2 (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session
        .run("INSERT INTO d1 VALUES (1,1),(2,2),(3,3)")
        .unwrap();
    session.run("INSERT INTO d2 VALUES (1,1),(2,2)").unwrap();

    assert_eq!(
        affected(
            &mut session,
            "DELETE d1 FROM d1 JOIN d2 ON d1.id = d2.id WHERE d1.id = 1"
        ),
        1
    );
    assert_eq!(
        column(&mut session, "SELECT id FROM d1 ORDER BY id"),
        ["2", "3"]
    );
    assert_eq!(
        column(&mut session, "SELECT id FROM d2 ORDER BY id"),
        ["1", "2"]
    );

    assert_eq!(
        affected(
            &mut session,
            "DELETE d1, d2 FROM d1 JOIN d2 ON d1.id = d2.id WHERE d1.id = 2"
        ),
        2
    );
    assert_eq!(column(&mut session, "SELECT id FROM d1 ORDER BY id"), ["3"]);
    assert_eq!(column(&mut session, "SELECT id FROM d2 ORDER BY id"), ["1"]);
}

/// `DELETE FROM a USING ...` is the same statement as `DELETE a FROM ...`,
/// and a duplicated target still removes each row once (Go dedups by TABLE,
/// unlike UPDATE's per-position key).
#[test]
fn multi_table_delete_using_spelling_and_duplicate_targets() {
    let mut session = Session::new();
    session.run("CREATE TABLE e1 (id INT PRIMARY KEY)").unwrap();
    session.run("CREATE TABLE e2 (id INT PRIMARY KEY)").unwrap();
    session.run("INSERT INTO e1 VALUES (1),(2)").unwrap();
    session.run("INSERT INTO e2 VALUES (1),(2)").unwrap();

    assert_eq!(
        affected(
            &mut session,
            "DELETE FROM e1 USING e1 JOIN e2 ON e1.id = e2.id WHERE e1.id = 1"
        ),
        1
    );
    assert_eq!(column(&mut session, "SELECT id FROM e1 ORDER BY id"), ["2"]);
    assert_eq!(
        column(&mut session, "SELECT id FROM e2 ORDER BY id"),
        ["1", "2"]
    );

    assert_eq!(
        affected(
            &mut session,
            "DELETE e1, e1 FROM e1 JOIN e2 ON e1.id = e2.id WHERE e1.id = 2"
        ),
        1
    );
    assert!(column(&mut session, "SELECT id FROM e1 ORDER BY id").is_empty());
}

/// Go `TestDeleteIgnoreWithFK`: a multi-table delete is one atomic statement,
/// while `IGNORE` evaluates each target row independently. Both referenced
/// row 1 values survive with one warning each; both unreferenced row 2 values
/// are removed and counted.
#[test]
fn multi_table_delete_enforces_foreign_keys_per_target_row() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE parent (a INT PRIMARY KEY)")
        .unwrap();
    session
        .run("CREATE TABLE child (a INT, FOREIGN KEY (a) REFERENCES parent(a))")
        .unwrap();
    session
        .run("CREATE TABLE parent2 (a INT PRIMARY KEY)")
        .unwrap();
    session
        .run("CREATE TABLE child2 (a INT, FOREIGN KEY (a) REFERENCES parent2(a))")
        .unwrap();
    session.run("INSERT INTO parent VALUES (1),(2)").unwrap();
    session.run("INSERT INTO child VALUES (1)").unwrap();
    session.run("INSERT INTO parent2 VALUES (1),(2)").unwrap();
    session.run("INSERT INTO child2 VALUES (1)").unwrap();

    let sql = "DELETE FROM parent, parent2 USING parent INNER JOIN parent2 \
               WHERE parent.a = parent2.a";
    assert_eq!(session.run(sql).unwrap_err().to_mysql_error().code, 1451);
    assert_eq!(
        column(&mut session, "SELECT a FROM parent ORDER BY a"),
        ["1", "2"]
    );
    assert_eq!(
        column(&mut session, "SELECT a FROM parent2 ORDER BY a"),
        ["1", "2"]
    );

    let sql = "DELETE IGNORE FROM parent, parent2 USING parent INNER JOIN parent2 \
               WHERE parent.a = parent2.a";
    assert_eq!(affected(&mut session, sql), 2);
    let mut warning_codes: Vec<_> = warnings_of(&session)
        .into_iter()
        .map(|(code, _)| code)
        .collect();
    warning_codes.sort_unstable();
    assert_eq!(warning_codes, [1451, 1451]);
    assert_eq!(column(&mut session, "SELECT a FROM parent"), ["1"]);
    assert_eq!(column(&mut session, "SELECT a FROM parent2"), ["1"]);
}

/// An alias REPLACES the target's name: `DELETE x FROM f1 AS x` deletes,
/// while `DELETE f1 FROM f1 AS x` -- and any target the `FROM` never
/// mentions -- is Go's `ERROR 1109 Unknown table '<t>' in MULTI DELETE`. A
/// schema-qualified target resolves against an unaliased source.
#[test]
fn multi_table_delete_target_is_named_by_its_alias() {
    let mut session = Session::new();
    session.run("CREATE TABLE f1 (id INT PRIMARY KEY)").unwrap();
    session.run("CREATE TABLE f2 (id INT PRIMARY KEY)").unwrap();
    session.run("INSERT INTO f1 VALUES (1),(2),(3)").unwrap();
    session.run("INSERT INTO f2 VALUES (1),(2),(3)").unwrap();

    assert_eq!(
        affected(
            &mut session,
            "DELETE x FROM f1 AS x JOIN f2 ON x.id = f2.id WHERE x.id = 1"
        ),
        1
    );
    assert_eq!(
        column(&mut session, "SELECT id FROM f1 ORDER BY id"),
        ["2", "3"]
    );

    for sql in [
        "DELETE f1 FROM f1 AS x JOIN f2 ON x.id = f2.id WHERE x.id = 2",
        "DELETE f3 FROM f1 JOIN f2 ON f1.id = f2.id",
        "DELETE f2 FROM f1 WHERE f1.id = 2",
    ] {
        let error = session.run(sql).unwrap_err();
        let wire = error.to_mysql_error();
        assert_eq!(wire.code, 1109, "`{sql}` should be ErrUnknownTable");
        assert!(
            wire.message.ends_with("in MULTI DELETE"),
            "`{sql}` gave {:?}",
            wire.message
        );
    }
    // The rejected statements changed nothing.
    assert_eq!(
        column(&mut session, "SELECT id FROM f1 ORDER BY id"),
        ["2", "3"]
    );

    assert_eq!(
        affected(
            &mut session,
            "DELETE test.f1 FROM f1 JOIN f2 ON f1.id = f2.id WHERE f1.id = 2"
        ),
        1
    );
    assert_eq!(column(&mut session, "SELECT id FROM f1 ORDER BY id"), ["3"]);
}

/// A `SET` column the join cannot bind -- including one qualified by a table
/// the `FROM` never mentions -- is Go's `ERROR 1054 Unknown column`, not an
/// unknown-table error. An unqualified `SET` column binds to the one table
/// that has it.
#[test]
fn multi_table_update_set_column_resolution() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE c1 (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session.run("CREATE TABLE c2 (id INT PRIMARY KEY)").unwrap();
    session.run("INSERT INTO c1 VALUES (1,1),(2,2)").unwrap();
    session.run("INSERT INTO c2 VALUES (1),(2)").unwrap();

    for sql in [
        "UPDATE c1 JOIN c2 SET c3.v = 1",
        "UPDATE c1 JOIN c2 SET c2.v = 1",
    ] {
        let wire = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(wire.code, 1054, "`{sql}` should be ErrUnknownColumn");
        assert_eq!(wire.message, "Unknown column 'v' in 'field list'");
    }

    assert_eq!(
        affected(
            &mut session,
            "UPDATE c1 JOIN c2 ON c1.id = c2.id SET v = 99"
        ),
        2
    );
    assert_eq!(
        column(&mut session, "SELECT id, v FROM c1 ORDER BY id"),
        ["1|99", "2|99"]
    );
}

/// A comma join is a cross join: every `c1` row is reached (through two
/// `c2` rows each) and still written once.
#[test]
fn multi_table_update_over_a_comma_cross_join() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE x1 (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session.run("CREATE TABLE x2 (id INT PRIMARY KEY)").unwrap();
    session.run("INSERT INTO x1 VALUES (1,1),(2,2)").unwrap();
    session.run("INSERT INTO x2 VALUES (1),(2)").unwrap();

    assert_eq!(
        affected(&mut session, "UPDATE x1, x2 SET x1.v = x1.v * 2"),
        2
    );
    assert_eq!(
        column(&mut session, "SELECT id, v FROM x1 ORDER BY id"),
        ["1|2", "2|4"]
    );
}

/// `DELETE ... LEFT JOIN ... WHERE <right> IS NULL`, the anti-join idiom.
#[test]
fn multi_table_delete_over_a_left_join() {
    let mut session = Session::new();
    session.run("CREATE TABLE l1 (id INT PRIMARY KEY)").unwrap();
    session
        .run("CREATE TABLE l2 (id INT PRIMARY KEY, lid INT)")
        .unwrap();
    session.run("INSERT INTO l1 VALUES (1),(2),(3)").unwrap();
    session.run("INSERT INTO l2 VALUES (1,1)").unwrap();

    assert_eq!(
        affected(
            &mut session,
            "DELETE l1 FROM l1 LEFT JOIN l2 ON l1.id = l2.lid WHERE l2.lid IS NULL"
        ),
        2
    );
    assert_eq!(column(&mut session, "SELECT id FROM l1 ORDER BY id"), ["1"]);
}

/// The parser carries the `ORDER BY`/`LIMIT` rules, so they hold end to end:
/// a multi-table `DELETE` rejects both (Go errno 1064), and so does a
/// COMMA-joined `UPDATE` (Go errno 1221).
#[test]
fn multi_table_dml_rejects_order_by_and_limit_where_mysql_does() {
    let mut session = Session::new();
    session.run("CREATE TABLE o1 (id INT PRIMARY KEY)").unwrap();
    session.run("CREATE TABLE o2 (id INT PRIMARY KEY)").unwrap();
    session.run("INSERT INTO o1 VALUES (1),(2)").unwrap();
    session.run("INSERT INTO o2 VALUES (1),(2)").unwrap();

    for sql in [
        "DELETE o1 FROM o1 JOIN o2 ON o1.id = o2.id ORDER BY o1.id LIMIT 1",
        "DELETE o1 FROM o1 JOIN o2 ON o1.id = o2.id LIMIT 1",
        "DELETE o1 FROM o1 JOIN o2 ON o1.id = o2.id ORDER BY o1.id",
        "DELETE FROM o1 USING o1 JOIN o2 LIMIT 1",
        "UPDATE o1, o2 SET o1.id = o1.id LIMIT 1",
    ] {
        assert!(session.run(sql).is_err(), "`{sql}` should be rejected");
    }
    // The explicit-JOIN UPDATE spelling accepts both.
    session
        .run("UPDATE o1 JOIN o2 ON o1.id = o2.id SET o1.id = o1.id ORDER BY o1.id LIMIT 1")
        .unwrap();
    assert_eq!(
        column(&mut session, "SELECT id FROM o1 ORDER BY id"),
        ["1", "2"]
    );
}

/// `DELETE IGNORE` removes the same rows and reports the same count as a
/// plain `DELETE` when no per-row failure is available to downgrade. Its
/// single-table `ORDER BY`/`LIMIT` tail keeps working.
#[test]
fn delete_ignore_matches_plain_delete_without_a_failure_to_downgrade() {
    let mut session = Session::new();
    session.run("CREATE TABLE j1 (id INT PRIMARY KEY)").unwrap();
    session.run("INSERT INTO j1 VALUES (1),(2),(3)").unwrap();

    assert_eq!(
        affected(&mut session, "DELETE IGNORE FROM j1 WHERE id = 1"),
        1
    );
    assert_eq!(
        column(&mut session, "SELECT id FROM j1 ORDER BY id"),
        ["2", "3"]
    );
    assert_eq!(
        affected(&mut session, "DELETE IGNORE FROM j1 WHERE id = 99"),
        0
    );
    assert_eq!(
        affected(&mut session, "DELETE IGNORE FROM j1 ORDER BY id LIMIT 1"),
        1
    );
    assert_eq!(column(&mut session, "SELECT id FROM j1 ORDER BY id"), ["3"]);

    session.run("CREATE TABLE i1 (id INT PRIMARY KEY)").unwrap();
    session.run("CREATE TABLE i2 (id INT PRIMARY KEY)").unwrap();
    session.run("INSERT INTO i1 VALUES (1),(2)").unwrap();
    session.run("INSERT INTO i2 VALUES (1),(2)").unwrap();
    assert_eq!(
        affected(
            &mut session,
            "DELETE IGNORE i1 FROM i1 JOIN i2 ON i1.id = i2.id WHERE i1.id = 1"
        ),
        1
    );
    assert_eq!(column(&mut session, "SELECT id FROM i1 ORDER BY id"), ["2"]);
}

/// A view is a readable join source but never a write target: only a source
/// with an underlying base-row identity can be updated or deleted.
#[test]
fn multi_table_dml_keeps_view_sources_read_only() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE r1 (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session.run("CREATE TABLE r2 (id INT PRIMARY KEY)").unwrap();
    session.run("INSERT INTO r1 VALUES (1,1)").unwrap();
    session.run("INSERT INTO r2 VALUES (1)").unwrap();
    session.run("CREATE VIEW rv AS SELECT * FROM r2").unwrap();
    assert_eq!(column(&mut session, "SELECT id FROM rv"), ["1"]);

    assert_eq!(
        affected(
            &mut session,
            "UPDATE IGNORE r1 JOIN r2 ON r1.id = r2.id SET r1.v = 2"
        ),
        1
    );
    assert_eq!(
        affected(
            &mut session,
            "UPDATE r1 JOIN rv ON r1.id = rv.id SET r1.v = 3"
        ),
        1
    );
    assert!(
        session
            .run("UPDATE rv JOIN r1 ON rv.id = r1.id SET rv.id = 2")
            .is_err(),
        "a view has no base-row identity to update"
    );
    assert_eq!(
        affected(&mut session, "DELETE r1 FROM r1 JOIN rv ON r1.id = rv.id"),
        1
    );

    assert!(column(&mut session, "SELECT id, v FROM r1").is_empty());
}

/// Go's `PlanBuilder.buildUsingClause` and `buildNaturalJoin` construct the
/// common-column equality, then restore the full child schema when the
/// statement is an `UPDATE` or `DELETE`. The common name is consequently
/// usable without a qualifier, while both base rows retain write identity.
#[test]
fn multi_table_dml_keeps_using_and_natural_join_rows_writable() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE uj1 (id INT PRIMARY KEY, left_v INT)")
        .unwrap();
    session
        .run("CREATE TABLE uj2 (id INT PRIMARY KEY, right_v INT)")
        .unwrap();
    session
        .run("INSERT INTO uj1 VALUES (1,10),(2,20),(3,30)")
        .unwrap();
    session.run("INSERT INTO uj2 VALUES (1,7),(2,8)").unwrap();

    assert_eq!(
        affected(
            &mut session,
            "UPDATE uj1 JOIN uj2 USING (id) SET uj1.left_v = uj1.left_v + uj2.right_v WHERE id = 1"
        ),
        1
    );
    assert_eq!(
        column(&mut session, "SELECT id, left_v FROM uj1 ORDER BY id"),
        ["1|17", "2|20", "3|30"]
    );

    assert_eq!(
        affected(
            &mut session,
            "DELETE uj1 FROM uj1 NATURAL JOIN uj2 WHERE id = 2"
        ),
        1
    );
    assert_eq!(
        column(&mut session, "SELECT id, left_v FROM uj1 ORDER BY id"),
        ["1|17", "3|30"]
    );

    // A RIGHT join keeps the right copy as the unqualified common column.
    // The unmatched row is still a valid target on that preserved side.
    session
        .run("CREATE TABLE ur1 (id INT PRIMARY KEY, left_v INT)")
        .unwrap();
    session
        .run("CREATE TABLE ur2 (id INT PRIMARY KEY, right_v INT)")
        .unwrap();
    session.run("INSERT INTO ur1 VALUES (1,10)").unwrap();
    session.run("INSERT INTO ur2 VALUES (1,7),(2,8)").unwrap();
    assert_eq!(
        affected(
            &mut session,
            "UPDATE ur1 RIGHT JOIN ur2 USING (id) SET ur2.right_v = ur2.right_v + 1 WHERE id = 2"
        ),
        1
    );
    assert_eq!(
        column(&mut session, "SELECT id, right_v FROM ur2 ORDER BY id"),
        ["1|7", "2|9"]
    );
}

/// Go turns a multi-table DML's `JOIN LATERAL` into an Apply: the derived
/// query is evaluated against each outer row, but only the outer base table
/// has a row identity that UPDATE or DELETE may target.
#[test]
fn multi_table_dml_rebinds_lateral_sources_for_every_outer_row() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE la (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session.run("CREATE TABLE lb (id INT PRIMARY KEY)").unwrap();
    session.run("INSERT INTO la VALUES (1,10),(2,20)").unwrap();
    session.run("INSERT INTO lb VALUES (1)").unwrap();

    assert_eq!(
        affected(
            &mut session,
            "UPDATE la t1 JOIN LATERAL (SELECT id FROM lb WHERE id = t1.id) d ON 1=1 SET t1.v = t1.v + 1"
        ),
        1
    );
    assert_eq!(
        column(&mut session, "SELECT id, v FROM la ORDER BY id"),
        ["1|11", "2|20"]
    );
    assert_eq!(
        affected(
            &mut session,
            "DELETE t1 FROM la t1 JOIN LATERAL (SELECT id FROM lb WHERE id = t1.id) d ON 1=1"
        ),
        1
    );
    assert_eq!(column(&mut session, "SELECT id FROM la"), ["2"]);
}

/// A derived table is a READ source of a multi-table write, and the base
/// table joined against it IS written.
///
/// This is the statement `executor/union_scan` carries -- Go, `mockstore`:
/// `update t t1, (select a, b from t) t2 set t1.b = t2.b where t1.a = t2.a +
/// 10` over `(1,1),(2,2),(3,3),(11,11),(12,12),(13,13)` reports
/// `OK affected=3` and leaves `1|1 ; 2|2 ; 3|3 ; 11|1 ; 12|2 ; 13|3`.
///
/// The assertion is the ORDERED POST-UPDATE CONTENTS, not the affected-row
/// count: a count of 3 also comes back from a write that changed the WRONG
/// three rows, or that wrote the right rows with the wrong values, so a
/// count alone cannot tell a correct write from either. Rows `1`, `2` and
/// `3` are here precisely because nothing may write them -- `t2.a + 10` is
/// never `1`, `2` or `3` -- so an over-applying rule fails this test on the
/// first three entries of the vector.
#[test]
fn multi_table_update_reads_a_derived_table_and_writes_the_base_table() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT PRIMARY KEY, b INT)")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,1),(2,2),(3,3),(11,11),(12,12),(13,13)")
        .unwrap();

    assert_eq!(
        affected(
            &mut session,
            "UPDATE /*+ INL_JOIN(t1) */ t t1, (SELECT a, b FROM t) t2 \
             SET t1.b = t2.b WHERE t1.a = t2.a + 10"
        ),
        3
    );
    assert_eq!(
        column(&mut session, "SELECT a, b FROM t ORDER BY a"),
        ["1|1", "2|2", "3|3", "11|1", "12|2", "13|3"]
    );
}

/// The derived table is a SNAPSHOT the whole statement reads, so a write is
/// never visible to a later row of the same statement.
///
/// Go, `mockstore`, over the same six rows: `... WHERE t1.a = t2.a + 1`
/// reports `OK affected=4` and leaves `1|1 ; 2|1 ; 3|2 ; 11|11 ; 12|11 ;
/// 13|12`. Row `3` takes `2`, which is row `2`'s value BEFORE this statement
/// changed it to `1` -- a re-reading derived table would leave `3|1`, and the
/// affected count would be 4 either way.
#[test]
fn a_derived_table_source_is_read_once_before_any_row_is_written() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT PRIMARY KEY, b INT)")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,1),(2,2),(3,3),(11,11),(12,12),(13,13)")
        .unwrap();

    assert_eq!(
        affected(
            &mut session,
            "UPDATE t t1, (SELECT a, b FROM t) t2 SET t1.b = t2.b WHERE t1.a = t2.a + 1"
        ),
        4
    );
    assert_eq!(
        column(&mut session, "SELECT a, b FROM t ORDER BY a"),
        ["1|1", "2|1", "3|2", "11|11", "12|11", "13|12"]
    );
}

/// A derived table that matches NOTHING writes nothing, and one that matches
/// a base row TWICE writes it once.
///
/// Both halves are aimed at over-application, which an affected-row count
/// hides: Go reports `OK affected=0` for the empty join and leaves
/// `1|1 ; 2|2 ; 3|3`, and reports `OK affected=1` for the doubled join,
/// leaving `1|11 ; 2|20` -- not `1|12`.
#[test]
fn a_derived_table_source_neither_over_applies_nor_repeats() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE u (a INT PRIMARY KEY, b INT)")
        .unwrap();
    session
        .run("INSERT INTO u VALUES (1,1),(2,2),(3,3)")
        .unwrap();
    assert_eq!(
        affected(
            &mut session,
            "UPDATE u t1, (SELECT a, b FROM u WHERE a < 0) t2 SET t1.b = 99 WHERE t1.a = t2.a"
        ),
        0
    );
    // The same empty derived table with NO `WHERE` at all, so nothing but the
    // emptiness itself can stop the write. A source that stood an empty
    // subquery up as one NULL-padded row would write all three rows here and
    // still report 0 on the statement above, where `t1.a = NULL` filters it
    // back out. Go: `OK affected=0`, `1|1 ; 2|2 ; 3|3` for both, and for the
    // matching `DELETE t1 FROM u t1, (SELECT ...) t2` as well.
    assert_eq!(
        affected(
            &mut session,
            "UPDATE u t1, (SELECT a, b FROM u WHERE a < 0) t2 SET t1.b = 99"
        ),
        0
    );
    assert_eq!(
        affected(
            &mut session,
            "DELETE t1 FROM u t1, (SELECT a, b FROM u WHERE a < 0) t2"
        ),
        0
    );
    assert_eq!(
        column(&mut session, "SELECT a, b FROM u ORDER BY a"),
        ["1|1", "2|2", "3|3"]
    );
    // And the shape that DOES write through an empty derived table, so the
    // three assertions above cannot be passed by a source that dropped the
    // derived table's rows entirely: Go reports 3 and leaves `1|77 ; 2|77 ;
    // 3|77`.
    assert_eq!(
        affected(
            &mut session,
            "UPDATE u t1 LEFT JOIN (SELECT a, b FROM u WHERE a < 0) t2 ON t1.a = t2.a \
             SET t1.b = 77 WHERE t2.a IS NULL"
        ),
        3
    );
    assert_eq!(
        column(&mut session, "SELECT a, b FROM u ORDER BY a"),
        ["1|77", "2|77", "3|77"]
    );

    session
        .run("CREATE TABLE y (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session.run("INSERT INTO y VALUES (1,10),(2,20)").unwrap();
    assert_eq!(
        affected(
            &mut session,
            "UPDATE y JOIN (SELECT 1 AS k UNION ALL SELECT 1) d ON y.id = d.k SET y.v = y.v + 1"
        ),
        1
    );
    assert_eq!(
        column(&mut session, "SELECT id, v FROM y ORDER BY id"),
        ["1|11", "2|20"]
    );

    session.run("CREATE TABLE z (id INT PRIMARY KEY)").unwrap();
    session.run("INSERT INTO z VALUES (1),(2)").unwrap();
    assert_eq!(
        affected(
            &mut session,
            "DELETE z FROM z JOIN (SELECT 1 AS k UNION ALL SELECT 1) d ON z.id = d.k"
        ),
        1
    );
    assert_eq!(column(&mut session, "SELECT id FROM z ORDER BY id"), ["2"]);
}

/// An outer join's NULL-padded side is still not written when one of the two
/// sides is a derived table, and the derived table's own NULL padding is
/// simply values.
///
/// Go, `mockstore`, over `u(1,1),(2,2),(3,3)`:
/// `UPDATE u t1 LEFT JOIN (SELECT a, b FROM u WHERE a > 100) t2 ON t1.a =
/// t2.a SET t1.b = IFNULL(t2.b, -1)` reports 3 and leaves `1|-1 ; 2|-1 ;
/// 3|-1` -- the derived side padded, the base side written.
/// `UPDATE (SELECT 1 AS a UNION ALL SELECT 9) d LEFT JOIN v t2 ON d.a = t2.a
/// SET t2.b = 55` reports 1 over `v(1,1),(2,2),(3,3)` and leaves
/// `1|55 ; 2|2 ; 3|3`: the `9` row padded `t2`, so nothing was written for
/// it, and `2`/`3` were never joined at all.
#[test]
fn an_outer_join_against_a_derived_table_writes_only_the_rows_that_matched() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE u (a INT PRIMARY KEY, b INT)")
        .unwrap();
    session
        .run("INSERT INTO u VALUES (1,1),(2,2),(3,3)")
        .unwrap();
    assert_eq!(
        affected(
            &mut session,
            "UPDATE u t1 LEFT JOIN (SELECT a, b FROM u WHERE a > 100) t2 ON t1.a = t2.a \
             SET t1.b = IFNULL(t2.b, -1)"
        ),
        3
    );
    assert_eq!(
        column(&mut session, "SELECT a, b FROM u ORDER BY a"),
        ["1|-1", "2|-1", "3|-1"]
    );

    session
        .run("CREATE TABLE v (a INT PRIMARY KEY, b INT)")
        .unwrap();
    session
        .run("INSERT INTO v VALUES (1,1),(2,2),(3,3)")
        .unwrap();
    assert_eq!(
        affected(
            &mut session,
            "UPDATE (SELECT 1 AS a UNION ALL SELECT 9) d LEFT JOIN v t2 ON d.a = t2.a \
             SET t2.b = 55"
        ),
        1
    );
    assert_eq!(
        column(&mut session, "SELECT a, b FROM v ORDER BY a"),
        ["1|55", "2|2", "3|3"]
    );
}

/// A derived table is not a WRITE target, and saying so is a different error
/// from naming a table the `FROM` never provides.
///
/// Go, `mockstore`, error codes read off the returned `*terror.Error`:
///
/// * `update t t1, (select a, b from t) t2 set t2.b = 5 ...` ->
///   `[planner:1288]The target table t2 of the UPDATE is not updatable`
/// * `update (select a, b from t) t1 set t1.b = 1` -> the same 1288, which is
///   `buildUpdateLists`'s own first documented case ("no updatable table
///   here").
/// * `delete t2 from t t1, (select a, b from t) t2 ...` ->
///   `[planner:1288]The target table t2 of the DELETE is not updatable`
/// * `delete zz from t t1, (select a, b from t) t2 ...` ->
///   `[planner:1109]Unknown table 'zz' in MULTI DELETE` -- a name the `FROM`
///   does not carry at all is still 1109, so the two refusals cannot be
///   collapsed into one.
/// * `update x t1, (select a, a from x) t2 ...` -> `[planner:1060]Duplicate
///   column name 'a'` and `update x t1, (select a from x) set ...` ->
///   `[ddl:1248]Every derived table must have its own alias`: the derived
///   table's own shape rules apply here exactly as in a `SELECT`.
#[test]
fn a_derived_table_is_not_a_write_target() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT PRIMARY KEY, b INT)")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,1),(2,2),(3,3)")
        .unwrap();

    for (sql, code, message) in [
        (
            "UPDATE t t1, (SELECT a, b FROM t) t2 SET t2.b = 5 WHERE t1.a = t2.a",
            1288,
            "The target table t2 of the UPDATE is not updatable",
        ),
        (
            "UPDATE (SELECT a, b FROM t) t1 SET t1.b = 1",
            1288,
            "The target table t1 of the UPDATE is not updatable",
        ),
        (
            "DELETE t2 FROM t t1, (SELECT a, b FROM t) t2 WHERE t1.a = t2.a",
            1288,
            "The target table t2 of the DELETE is not updatable",
        ),
        (
            "DELETE zz FROM t t1, (SELECT a, b FROM t) t2 WHERE t1.a = t2.a",
            1109,
            "Unknown table 'zz' in MULTI DELETE",
        ),
        (
            "UPDATE t t1, (SELECT a, a FROM t) t2 SET t1.b = 1",
            1060,
            "Duplicate column name 'a'",
        ),
        (
            "UPDATE t t1, (SELECT a FROM t) SET t1.b = 1",
            1248,
            "Every derived table must have its own alias",
        ),
    ] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(
            (error.code, error.message.as_str()),
            (code, message),
            "{sql}"
        );
    }
    // Not one of the six refusals wrote anything.
    assert_eq!(
        column(&mut session, "SELECT a, b FROM t ORDER BY a"),
        ["1|1", "2|2", "3|3"]
    );

    // A derived table standing FIRST in the `FROM` still lets the base table
    // beside it be written: Go reports 3 and leaves `1|7 ; 2|7 ; 3|7`.
    assert_eq!(
        affected(
            &mut session,
            "UPDATE (SELECT a, b FROM t) t1, t t2 SET t2.b = 7 WHERE t1.a = t2.a"
        ),
        3
    );
    assert_eq!(
        column(&mut session, "SELECT a, b FROM t ORDER BY a"),
        ["1|7", "2|7", "3|7"]
    );
}

/// A derived table's own expressions are computed once and joined as values:
/// an aggregate one is a single row that every base row matches, and the base
/// row whose value ALREADY equals it is not counted.
///
/// Go, `mockstore`, over `x(1,1),(2,2),(3,3)`:
/// `UPDATE x t1, (SELECT MAX(a) AS m FROM x) t2 SET t1.b = t2.m` reports
/// `OK affected=2` -- not 3 -- and leaves `1|3 ; 2|3 ; 3|3`. Row `3` was
/// already `3`, so it is written but not COUNTED, which is the multi-table
/// path's "affected rows are CHANGED rows" rule reaching a derived source.
#[test]
fn an_aggregate_derived_table_joins_as_one_row_and_counts_only_changes() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE x (a INT PRIMARY KEY, b INT)")
        .unwrap();
    session
        .run("INSERT INTO x VALUES (1,1),(2,2),(3,3)")
        .unwrap();

    assert_eq!(
        affected(
            &mut session,
            "UPDATE x t1, (SELECT MAX(a) AS m FROM x) t2 SET t1.b = t2.m"
        ),
        2
    );
    assert_eq!(
        column(&mut session, "SELECT a, b FROM x ORDER BY a"),
        ["1|3", "2|3", "3|3"]
    );
}

/// Go `infoschema.ErrTableNotExists` (1146) reaches the client from EVERY
/// statement that names a missing table, not only `SELECT`. These sites
/// answered the stringly-typed 1105 instead, so a client could not tell a
/// typo'd table from a fatal server error. Captured message shape:
/// `Table 'db.name' doesn't exist`.
#[test]
fn every_statement_naming_a_missing_table_is_1146() {
    let mut session = Session::new();
    session.run("create table t (a int primary key)").unwrap();
    session.run("insert into t values (1)").unwrap();

    for sql in [
        "select * from nosuch",
        "delete from nosuch",
        "update nosuch set a = 1",
        "insert into nosuch values (1)",
        "replace into nosuch values (1)",
        "select a from t, nosuch",
    ] {
        let wire = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(wire.code, 1146, "`{sql}` should be ErrTableNotExists");
        assert_eq!(wire.message, "Table 'test.nosuch' doesn't exist", "{sql}");
    }

    // The same statements over the real table still run, so the mapping is
    // not swallowing valid work.
    session.run("update t set a = 2").unwrap();
    session.run("delete from t").unwrap();
}

/// Go `util.SyntaxError` (`pkg/util/misc.go:172`) renders every positional
/// parser failure as `ErrParse("%s %s")`: the `SyntaxErrorPrefix` sentence,
/// one space, then the parser's own `line L column C near "..." ` text from
/// `HandParser.errorNear`. These reached the wire as a Rust `ParseError
/// { .. }` Debug dump instead — found by running the server.
#[test]
fn a_syntax_error_carries_gos_sentence_and_position() {
    let mut session = Session::new();
    const PREFIX: &str = "You have an error in your SQL syntax; check the manual that \
                          corresponds to your TiDB version for the right syntax to use";

    let wire = session.run("SELEC 1").unwrap_err().to_mysql_error();
    assert_eq!(wire.code, 1064);
    assert_eq!(
        wire.message,
        format!("{PREFIX} line 1 column 5 near \"SELEC 1\" ")
    );

    // The unterminated-comment special case keeps its own Go shape after the
    // same prefix (`TestParserErrMsg`'s capture).
    let wire = session
        .run("delete from t where a = 7 or 1=1/*' and b = 'p'")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(wire.code, 1064);
    assert_eq!(
        wire.message,
        format!("{PREFIX} near '/*' and b = 'p'' at line 1")
    );

    // No Debug formatting may reach the wire.
    for sql in ["SELECT * FROM", "SELECT 1 SELECT 2"] {
        let wire = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(wire.code, 1064, "{sql}");
        assert!(
            !wire.message.contains("ParseError {"),
            "{sql}: {}",
            wire.message
        );
        assert!(wire.message.starts_with(PREFIX), "{sql}: {}", wire.message);
    }
    // Go Parser.ParseOneStmt parses the entire list, then rejects its
    // cardinality with ErrSyntax (1149), not a positional ErrParse (1064).
    let wire = session
        .run("SELECT 1; SELECT 2")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(wire.code, 1149);
    assert_eq!(wire.message, "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use");
}

/// Go `conn.go:1874`: a COM_QUERY text that parses to zero statements —
/// comment-only, whitespace, or bare semicolons — splits to the EMPTY list,
/// which the connection answers with a plain OK packet rather than routing
/// the raw text into the single-statement parse (whose 1064 a live probe
/// caught on `-- just a comment`).
#[test]
fn comment_only_text_holds_no_statement() {
    let mut session = Session::new();
    for sql in ["-- just a comment", "  ", ";;", "/* block */", "# hash"] {
        assert!(session.parse_command(sql).unwrap().is_empty(), "{sql:?}");
    }
    // A real statement wrapped in comments still runs.
    assert_eq!(session.parse_command("/* lead */ SELECT 1 -- trail").unwrap().len(), 1);
}

/// Go `handleQuery` parses `sql` once and runs its statements in order: the
/// warning codes each leaves.
fn handle_query(session: &mut Session, sql: &str) -> Vec<Vec<u16>> {
    let statements = session.parse_command(sql).unwrap();
    session.check_multi_statement_mode(false).unwrap();
    statements
        .into_iter()
        .map(|(sql, stmt)| {
            session.begin_parsed_statement(&sql, &stmt).unwrap();
            session.run_with_columns_parsed(stmt, &sql).unwrap();
            warnings_of(session).iter().map(|warning| warning.0).collect()
        })
        .collect()
}

/// Go `handleQuery`'s check of a text of several statements and the deferred
/// parser warnings (`handleStmt`'s `lastStmt`).
#[test]
fn multi_statement_admission_follows_capability_then_sysvar() {
    let mut session = Session::new();
    let texts = |session: &mut Session, sql: &str| -> Vec<String> {
        session.parse_command(sql).unwrap().into_iter().map(|(text, _)| text.into_owned()).collect()
    };
    assert_eq!(texts(&mut session, "SELECT 1"), ["SELECT 1"]);
    assert_eq!(texts(&mut session, "SELECT 1; SELECT 2"), ["SELECT 1;", "SELECT 2"]);

    // Executable comments (`/*!...*/`, `/*T!...*/`) emit live statements, so
    // a dumpling/mysqldump schema batch starting with one holds two
    // statements rather than a sole one.
    let split = texts(&mut session, "/*!40101 SET NAMES binary*/; CREATE TABLE t (a INT);");
    assert_eq!(split.len(), 2);
    assert!(split[0].contains("SET NAMES binary"), "{split:?}");
    assert!(split[1].contains("CREATE TABLE t"), "{split:?}");

    // The client capability admits without touching the sysvar, whose default
    // (OFF) refuses with Go's 8130.
    session.check_multi_statement_mode(true).unwrap();
    let error = session.check_multi_statement_mode(false).unwrap_err().to_mysql_error();
    assert_eq!(error.code, 8130);
    assert!(error.message.starts_with("client has multi-statement capability disabled"), "{}", error.message);

    // ON admits silently.
    session.run("SET SESSION tidb_multi_statement_mode='ON'").unwrap();
    assert_eq!(handle_query(&mut session, "SELECT 1; SELECT 2"), [[0; 0], []]);

    // WARN admits and the warning belongs to the LAST statement (Go appends
    // parserWarns to the last StmtCtx, before its result is written).
    session.run("SET SESSION tidb_multi_statement_mode='WARN'").unwrap();
    assert_eq!(handle_query(&mut session, "SELECT 1; SELECT 2"), [vec![], vec![8130]]);
    // Nothing is left for the next statement.
    session.run("SELECT 3").unwrap();
    assert_eq!(session.warnings().len(), 0);

    // The parser warnings of an earlier statement move to the last one too,
    // before 8130.
    assert_eq!(handle_query(&mut session, "SELECT /*+ nosuch(1) */ 1; SELECT 2"), [vec![], vec![8061, 8130]]);

    // An aborted text drops them.
    let statements = session.parse_command("SELECT /*+ nosuch(1) */ 1; SELECT 2").unwrap();
    session.begin_parsed_statement(&statements[0].0, &statements[0].1).unwrap();
    session.finish_multi_statements();
    session.run("SELECT 2").unwrap();
    assert_eq!(session.warnings().len(), 0);

    // A text that does not parse fails whole, its error in the warnings.
    let error = session.parse_command("SELECT 1; SELEC 2").unwrap_err().to_mysql_error();
    assert_eq!(error.code, 1064);
    assert_eq!(warnings_of(&session)[0].0, 1064);
}

/// Go `handleQuery` parses the whole text before its first statement runs: a
/// `sql_mode` one statement sets does not change how the later ones read.
#[test]
fn a_multi_statement_text_is_parsed_once_under_its_first_sql_mode() {
    let mut session = Session::new();
    session.run("SET SESSION tidb_multi_statement_mode='ON'").unwrap();
    let statements = session.parse_command("SET sql_mode='ANSI_QUOTES'; SELECT \"a\"").unwrap();
    let mut last = None;
    for (sql, stmt) in statements {
        session.begin_parsed_statement(&sql, &stmt).unwrap();
        last = Some(session.run_with_columns_parsed(stmt, &sql));
    }
    assert_eq!(row_text(last.unwrap().map(crate::StmtResult::from)), [["a"]]);
    // The next text is read under the new mode: `"a"` is a column.
    assert_eq!(session.run("SELECT \"a\"").unwrap_err().to_mysql_error().code, 1054);
}

fn explain_ops(session: &mut Session, sql: &str) -> Vec<String> {
    row_text(session.run(sql))
        .into_iter()
        .map(|row| format!("{}|{}", row[0], row[4]))
        .collect()
}

/// Go `buildUpdate`/`buildDelete` optimize the multi-table read through
/// `DoOptimize`, so the `Update`/`Delete` root sits over a planned join whose
/// schema carries each target's row identity (`_tidb_rowid` for a table
/// without a PK handle). Expected shapes are Go master 8936d7bdcb's
/// `explain format='brief'` for the same statements.
#[test]
fn multi_table_dml_explains_the_optimized_join_plan() {
    let mut session = Session::new();
    for sql in [
        "CREATE TABLE uj1 (id INT PRIMARY KEY, left_v INT)",
        "CREATE TABLE uj2 (id INT PRIMARY KEY, right_v INT)",
        "CREATE TABLE nh (a INT, b INT)",
        "INSERT INTO uj1 VALUES (1,10),(2,20),(3,30)",
        "INSERT INTO uj2 VALUES (1,7),(2,8)",
        "INSERT INTO nh VALUES (1,1),(2,2)",
    ] {
        session.run(sql).unwrap();
    }
    assert_eq!(
        explain_ops(
            &mut session,
            "explain format='brief' UPDATE uj1 JOIN uj2 ON uj1.id = uj2.id SET uj1.left_v = 5"
        ),
        [
            "Update|N/A",
            "└─MergeJoin|inner join, left key:test.uj1.id, right key:test.uj2.id",
            "  ├─TableReader(Build)|data:TableFullScan",
            "  │ └─TableFullScan|keep order:true, stats:pseudo",
            "  └─TableReader(Probe)|data:TableFullScan",
            "    └─TableFullScan|keep order:true, stats:pseudo",
        ]
    );
    assert_eq!(
        explain_ops(
            &mut session,
            "explain format='brief' DELETE uj1 FROM uj1 JOIN uj2 ON uj1.id = uj2.id"
        )[..2],
        [
            "Delete|N/A",
            "└─MergeJoin|inner join, left key:test.uj1.id, right key:test.uj2.id",
        ]
    );
    let plan = explain_ops(
        &mut session,
        "explain format='brief' UPDATE uj1 JOIN nh ON uj1.id = nh.a SET nh.b = uj1.left_v",
    );
    assert_eq!(plan[0], "Update|N/A");
    assert!(plan[1].starts_with("└─Projection|"), "{plan:?}");
    assert!(plan[1].contains("test.nh._tidb_rowid"), "{plan:?}");
    assert!(plan[2].contains("HashJoin"), "{plan:?}");

    // The planned read drives the write: identities come off its rows.
    assert_eq!(
        affected(
            &mut session,
            "UPDATE uj1 JOIN nh ON uj1.id = nh.a SET nh.b = uj1.left_v"
        ),
        2
    );
    assert_eq!(
        column(&mut session, "SELECT a, b FROM nh ORDER BY a"),
        ["1|10", "2|20"]
    );
    assert_eq!(
        affected(
            &mut session,
            "DELETE uj1 FROM uj1 JOIN uj2 ON uj1.id = uj2.id"
        ),
        2
    );
    assert_eq!(column(&mut session, "SELECT id FROM uj1"), ["3"]);
}

// Source-derived regressions for Go master UpdateExec.mergeNonGenerated,
// updateRecord, and ExecStmt.handleForeignKeyTrigger, not historical captures.
#[test]
fn shared_update_record_merges_alias_columns_and_generated_indexes() {
    let mut session = Session::new();
    session.run("CREATE TABLE merged (id INT PRIMARY KEY, x INT, y INT, g INT AS (x+y) STORED, KEY ix(x), KEY ig(g))").unwrap();
    session
        .run("INSERT INTO merged(id,x,y) VALUES (1,10,20)")
        .unwrap();
    assert_eq!(
        affected(
            &mut session,
            "UPDATE merged a JOIN merged b ON a.id=b.id SET a.x=a.x+1,b.y=b.y+1"
        ),
        2
    );
    assert_eq!(
        column(&mut session, "SELECT id,x,y,g FROM merged"),
        ["1|11|21|32"]
    );
    session.run("ADMIN CHECK TABLE merged").unwrap();
}

#[test]
fn shared_update_record_checks_joined_child_and_ignore_rows() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE parent_u (id INT PRIMARY KEY)")
        .unwrap();
    session.run("CREATE TABLE child_u (id INT PRIMARY KEY, pid INT, FOREIGN KEY(pid) REFERENCES parent_u(id))").unwrap();
    session.run("INSERT INTO parent_u VALUES (1),(2)").unwrap();
    session
        .run("INSERT INTO child_u VALUES (1,1),(2,1)")
        .unwrap();
    let error = session
        .run("UPDATE child_u c JOIN parent_u p ON c.pid=p.id SET c.pid=999")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1452);
    assert_eq!(
        column(&mut session, "SELECT id,pid FROM child_u ORDER BY id"),
        ["1|1", "2|1"]
    );
    assert_eq!(
        affected(
            &mut session,
            "UPDATE IGNORE child_u c JOIN parent_u p ON c.pid=p.id SET c.pid=IF(c.id=1,2,999)"
        ),
        1
    );
    assert_eq!(
        column(&mut session, "SELECT id,pid FROM child_u ORDER BY id"),
        ["1|2", "2|1"]
    );
}

#[test]
fn shared_update_record_cascades_joined_parent_changes() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE parent_c (id INT PRIMARY KEY)")
        .unwrap();
    session.run("CREATE TABLE child_c (id INT PRIMARY KEY, pid INT, FOREIGN KEY(pid) REFERENCES parent_c(id) ON UPDATE CASCADE)").unwrap();
    session.run("INSERT INTO parent_c VALUES (1)").unwrap();
    session.run("INSERT INTO child_c VALUES (10,1)").unwrap();
    assert_eq!(
        affected(
            &mut session,
            "UPDATE parent_c p JOIN child_c c ON p.id=c.pid SET p.id=2"
        ),
        1
    );
    assert_eq!(column(&mut session, "SELECT pid FROM child_c"), ["2"]);
}

/// Go `updateRecord` under IGNORE checks the referred side against the NEW
/// row (`checkFKIgnoreErr(newData)`) and defers no old-key check, so moving a
/// referenced parent key to one no child references is applied. Captured from
/// Go TiDB: the update affects one row and the parent reads 2.
#[test]
fn shared_update_record_checks_joined_parent_new_key_with_ignore() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE parent_r (id INT PRIMARY KEY)")
        .unwrap();
    session.run("CREATE TABLE child_r (id INT PRIMARY KEY, pid INT, FOREIGN KEY(pid) REFERENCES parent_r(id))").unwrap();
    session.run("INSERT INTO parent_r VALUES (1)").unwrap();
    session.run("INSERT INTO child_r VALUES (10,1)").unwrap();
    assert_eq!(
        affected(
            &mut session,
            "UPDATE IGNORE parent_r p JOIN child_r c ON p.id=c.pid SET p.id=2"
        ),
        1
    );
    assert_eq!(column(&mut session, "SELECT id FROM parent_r"), ["2"]);
}

#[test]
fn shared_update_record_checks_odku_result_instead_of_candidate() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE parent_o (id INT PRIMARY KEY)")
        .unwrap();
    session.run("CREATE TABLE child_o (id INT PRIMARY KEY, pid INT, FOREIGN KEY(pid) REFERENCES parent_o(id))").unwrap();
    session.run("INSERT INTO parent_o VALUES (1)").unwrap();
    session.run("INSERT INTO child_o VALUES (1,1)").unwrap();
    let error = session
        .run("INSERT INTO child_o VALUES (1,1) ON DUPLICATE KEY UPDATE pid=999")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1452);
    assert_eq!(column(&mut session, "SELECT pid FROM child_o"), ["1"]);
    assert_eq!(
        affected(
            &mut session,
            "INSERT INTO child_o VALUES (1,999) ON DUPLICATE KEY UPDATE pid=1"
        ),
        0
    );
}

#[test]
fn shared_update_record_checks_final_statement_parent_rows() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE parent_f (id INT PRIMARY KEY)")
        .unwrap();
    session.run("CREATE TABLE child_f (id INT PRIMARY KEY, pid INT, FOREIGN KEY(pid) REFERENCES parent_f(id))").unwrap();
    session.run("INSERT INTO parent_f VALUES (1)").unwrap();
    session.run("INSERT INTO child_f VALUES (10,1)").unwrap();
    assert_eq!(
        affected(
            &mut session,
            "UPDATE child_f c JOIN parent_f p ON c.pid=p.id SET c.pid=2,p.id=2"
        ),
        2
    );
    assert_eq!(column(&mut session, "SELECT pid FROM child_f"), ["2"]);
    assert_eq!(column(&mut session, "SELECT id FROM parent_f"), ["2"]);
}

#[test]
fn shared_update_record_odku_ignore_keeps_earlier_writes() {
    let mut session = Session::new();
    session.set_client_capability(tidb_mysql::consts::ClientFoundRows);
    session
        .run("CREATE TABLE od_ignore (id INT PRIMARY KEY, u INT UNIQUE)")
        .unwrap();
    session
        .run("INSERT INTO od_ignore VALUES (1,10),(2,20),(3,30)")
        .unwrap();
    assert_eq!(
        affected(
            &mut session,
            "INSERT IGNORE INTO od_ignore VALUES (1,11),(2,11) ON DUPLICATE KEY UPDATE u=VALUES(u)"
        ),
        2
    );
    assert_eq!(
        column(&mut session, "SELECT id,u FROM od_ignore ORDER BY id"),
        ["1|11", "2|20", "3|30"]
    );
    session.run("ADMIN CHECK TABLE od_ignore").unwrap();
}

#[test]
fn dml_owner_derived_update_executes_source_once() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE owner_t (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session.run("INSERT INTO owner_t VALUES (1,0)").unwrap();
    session.run("CREATE SEQUENCE owner_seq").unwrap();
    assert_eq!(affected(&mut session, "UPDATE owner_t JOIN (SELECT NEXTVAL(owner_seq) AS n LIMIT 1) d ON TRUE SET owner_t.v=d.n"), 1);
    assert_eq!(column(&mut session, "SELECT v FROM owner_t"), ["1"]);
    assert_eq!(column(&mut session, "SELECT LASTVAL(owner_seq)"), ["1"]);
}

#[test]
fn dml_owner_derived_delete_executes_source_once() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE owner_t (id INT PRIMARY KEY)")
        .unwrap();
    session.run("INSERT INTO owner_t VALUES (1)").unwrap();
    session.run("CREATE SEQUENCE owner_seq").unwrap();
    assert_eq!(affected(&mut session, "DELETE owner_t FROM owner_t JOIN (SELECT NEXTVAL(owner_seq) AS n LIMIT 1) d ON owner_t.id=d.n"), 1);
    assert_eq!(column(&mut session, "SELECT LASTVAL(owner_seq)"), ["1"]);
}

#[test]
fn dml_owner_lateral_update_does_not_execute_a_schema_probe() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE owner_t (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session.run("INSERT INTO owner_t VALUES (1,0)").unwrap();
    session.run("CREATE SEQUENCE owner_seq").unwrap();
    assert_eq!(affected(&mut session, "UPDATE owner_t JOIN LATERAL (SELECT NEXTVAL(owner_seq) AS n WHERE owner_t.id=1 LIMIT 1) d ON TRUE SET owner_t.v=d.n"), 1);
    assert_eq!(column(&mut session, "SELECT v FROM owner_t"), ["1"]);
    assert_eq!(column(&mut session, "SELECT LASTVAL(owner_seq)"), ["1"]);
}

#[test]
fn dml_owner_explain_resolves_update_and_delete_targets() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE owner_t (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session
        .run("CREATE TABLE owner_u (id INT PRIMARY KEY)")
        .unwrap();
    for (sql, code) in [
        (
            "EXPLAIN UPDATE owner_t JOIN owner_u ON owner_t.id=owner_u.id SET missing=1",
            1054,
        ),
        (
            "EXPLAIN UPDATE owner_t JOIN (SELECT id FROM owner_u) d ON owner_t.id=d.id SET d.id=2",
            1288,
        ),
        (
            "EXPLAIN DELETE missing FROM owner_t JOIN owner_u ON owner_t.id=owner_u.id",
            1109,
        ),
        (
            "EXPLAIN DELETE d FROM owner_t JOIN (SELECT id FROM owner_u) d ON owner_t.id=d.id",
            1288,
        ),
    ] {
        assert_eq!(
            session.run(sql).unwrap_err().to_mysql_error().code,
            code,
            "{sql}"
        );
    }
}

#[test]
fn dml_owner_multi_table_fk_plans_follow_resolved_targets() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE owner_p (id INT PRIMARY KEY)")
        .unwrap();
    session.run("CREATE TABLE owner_c (id INT PRIMARY KEY, pid INT, v INT, CONSTRAINT owner_fk FOREIGN KEY(pid) REFERENCES owner_p(id) ON DELETE CASCADE ON UPDATE CASCADE)").unwrap();
    let update = column(
        &mut session,
        "EXPLAIN UPDATE owner_c c JOIN owner_p p ON c.pid=p.id SET c.pid=2",
    );
    assert!(
        update
            .iter()
            .any(|row| row.contains("Foreign_Key_Check") && row.contains("owner_fk")),
        "{update:?}"
    );
    let delete = column(
        &mut session,
        "EXPLAIN DELETE p FROM owner_p p JOIN owner_c c ON p.id=c.pid",
    );
    assert!(
        delete
            .iter()
            .any(|row| row.contains("Foreign_Key_Cascade") && row.contains("owner_fk")),
        "{delete:?}"
    );
    let untouched = column(
        &mut session,
        "EXPLAIN UPDATE owner_c c JOIN owner_p p ON c.pid=p.id SET c.v=2",
    );
    assert!(
        !untouched.iter().any(|row| row.contains("Foreign_Key_")),
        "{untouched:?}"
    );
    let aliases = column(
        &mut session,
        "EXPLAIN UPDATE owner_c c JOIN OWNER_C d ON c.id=d.id SET c.pid=2,d.pid=3",
    );
    assert_eq!(
        aliases
            .iter()
            .filter(|row| row.contains("Foreign_Key_Check"))
            .count(),
        1,
        "aliases share one table FK policy: {aliases:?}"
    );
    session.run("SET foreign_key_checks=0").unwrap();
    let disabled = column(
        &mut session,
        "EXPLAIN DELETE p FROM owner_p p JOIN owner_c c ON p.id=c.pid",
    );
    assert!(
        !disabled.iter().any(|row| row.contains("Foreign_Key_")),
        "{disabled:?}"
    );
}

// Go UPDATE/DELETE retain every writable column, including hidden generated values.
#[test]
fn dml_identity_batch_joined_update_keeps_hidden_columns() {
    let mut s = Session::new();
    s.run("CREATE TABLE t(a INT, v INT, INDEX ix ((v+1)))")
        .unwrap();
    s.run("CREATE TABLE b(a INT PRIMARY KEY)").unwrap();
    s.run("INSERT INTO t VALUES(1,10),(2,20)").unwrap();
    s.run("INSERT INTO b VALUES(1),(2)").unwrap();
    assert_eq!(
        affected(&mut s, "UPDATE t JOIN b ON t.a=b.a SET t.v=t.v+1"),
        2
    );
    assert_eq!(
        column(&mut s, "SELECT a,v FROM t ORDER BY a"),
        ["1|11", "2|21"]
    );
    s.run("ADMIN CHECK TABLE t").unwrap();
}

#[test]
fn dml_identity_batch_joined_delete_keeps_hidden_columns() {
    let mut s = Session::new();
    s.run("CREATE TABLE t(a INT PRIMARY KEY, v INT, INDEX ix ((v+1)))")
        .unwrap();
    s.run("CREATE TABLE c(a INT, FOREIGN KEY(a) REFERENCES t(a) ON DELETE CASCADE)")
        .unwrap();
    s.run("INSERT INTO t VALUES(1,10),(2,20)").unwrap();
    s.run("INSERT INTO c VALUES(1),(2)").unwrap();
    assert_eq!(
        affected(&mut s, "DELETE t FROM t JOIN c ON t.a=c.a WHERE t.a=1"),
        1
    );
    assert_eq!(column(&mut s, "SELECT a FROM c"), ["2"]);
    s.run("ADMIN CHECK TABLE t").unwrap();
}

#[test]
fn dml_identity_batch_self_join_merges_hidden_generated_values() {
    let mut s = Session::new();
    s.run("CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT, INDEX ix ((a+b)))")
        .unwrap();
    s.run("INSERT INTO t VALUES(1,10,20)").unwrap();
    assert_eq!(
        affected(
            &mut s,
            "UPDATE t x JOIN t y ON x.id=y.id SET x.a=x.a+1,y.b=y.b+2"
        ),
        2
    );
    assert_eq!(column(&mut s, "SELECT * FROM t"), ["1|11|22"]);
    s.run("ADMIN CHECK TABLE t").unwrap();
    assert_eq!(
        affected(
            &mut s,
            "UPDATE t x JOIN t y ON x.id=y.id SET x.a=x.a,y.b=y.b"
        ),
        0
    );
    assert!(s.run("SELECT `_V$_ix_0` FROM t").is_err());
}

#[test]
fn dml_identity_batch_index_join_retains_hidden_columns() {
    let mut s = Session::new();
    s.run("CREATE TABLE parent(id INT PRIMARY KEY,v INT,INDEX ix ((v+1)))")
        .unwrap();
    s.run("CREATE TABLE child(id INT PRIMARY KEY,pid INT,FOREIGN KEY(pid) REFERENCES parent(id) ON DELETE CASCADE)")
        .unwrap();
    s.run("INSERT INTO parent VALUES(1,10),(2,20)").unwrap();
    s.run("INSERT INTO child VALUES(1,1),(2,2)").unwrap();
    assert_eq!(
        affected(&mut s, "DELETE /*+ INL_JOIN(parent) */ parent FROM parent JOIN child ON parent.id=child.pid WHERE child.id=1"),
        1
    );
    assert_eq!(column(&mut s, "SELECT id,pid FROM child"), ["2|2"]);
    s.run("ADMIN CHECK TABLE parent").unwrap();
    s.run("ADMIN CHECK TABLE child").unwrap();
}

/// Go `buildNoRangeIndexReader`: a write's covering index-join inner reader
/// returns the `_tidb_rowid` handle among its `OutputColumns`, which the
/// delete consumes (Go tidb-server capture: 2 rows deleted, `(3, 3)` left).
#[test]
fn a_covering_index_join_reader_returns_the_handle_a_write_consumes_like_go() {
    let mut s = Session::new();
    s.run("CREATE TABLE o(a INT, b INT)").unwrap();
    s.run("CREATE TABLE t(a INT, b INT, KEY (b))").unwrap();
    s.run("INSERT INTO o VALUES (1, 1), (2, 2)").unwrap();
    s.run("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)").unwrap();
    let plan = column(&mut s, "EXPLAIN DELETE /*+ INL_JOIN(t) */ t FROM t JOIN o ON o.b = t.b");
    assert!(plan.iter().any(|row| row.contains("IndexReader") && row.contains("(Probe)")), "{plan:?}");
    assert_eq!(affected(&mut s, "DELETE /*+ INL_JOIN(t) */ t FROM t JOIN o ON o.b = t.b"), 2);
    assert_eq!(column(&mut s, "SELECT a, b FROM t"), ["3|3"]);
    s.run("ADMIN CHECK TABLE t").unwrap();
}

#[test]
fn shared_write_constant_rowid_assignment_has_go_admission_error() {
    let mut session = Session::new();
    session.run("CREATE TABLE t(a INT)").unwrap();
    let error = session
        .run("UPDATE t SET _tidb_rowid=7")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1105);
    assert_eq!(
        error.message,
        "insert, update and replace statements for _tidb_rowid are not supported"
    );
}
#[test]
fn shared_write_allowed_rowid_assignment_does_not_move_heap_record() {
    // Go TblColPosInfo.End excludes ExtraHandleID. Its assignment is evaluated
    // without a column cast but is not part of updateRecord's writable slice.
    let mut session = Session::new();
    session.run("SET tidb_opt_write_row_id=ON").unwrap();
    session.run("CREATE TABLE t(a INT)").unwrap();
    session
        .run("INSERT INTO t(_tidb_rowid,a) VALUES(7,1)")
        .unwrap();
    assert_eq!(
        affected(&mut session, "UPDATE t SET _tidb_rowid='not a number',a=2"),
        1
    );
    assert_eq!(column(&mut session, "SELECT _tidb_rowid,a FROM t"), ["7|2"]);
}
#[test]
fn shared_write_joined_rowid_scope_excludes_hidden_generated_values() {
    let mut session = Session::new();
    session.run("SET tidb_opt_write_row_id=ON").unwrap();
    session
        .run("CREATE TABLE t(a INT, v INT, KEY ev((v+1)))")
        .unwrap();
    session.run("CREATE TABLE b(k INT PRIMARY KEY)").unwrap();
    session
        .run("INSERT INTO t(_tidb_rowid,a,v) VALUES(7,1,10)")
        .unwrap();
    session.run("INSERT INTO b VALUES(1)").unwrap();
    assert_eq!(
        affected(
            &mut session,
            "UPDATE t JOIN b ON t.a=b.k SET t.v=t._tidb_rowid+b.k"
        ),
        1
    );
    assert_eq!(
        column(&mut session, "SELECT _tidb_rowid,a,v FROM t"),
        ["7|1|8"]
    );
    session.run("ADMIN CHECK TABLE t").unwrap();
}
#[test]
fn shared_write_joined_rowid_target_uses_write_policy() {
    let mut session = Session::new();
    session.run("CREATE TABLE t(a INT)").unwrap();
    session.run("CREATE TABLE b(k INT PRIMARY KEY)").unwrap();
    let error = session
        .run("UPDATE t JOIN b ON t.a=b.k SET t._tidb_rowid=9")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1105);
    assert_eq!(
        error.message,
        "insert, update and replace statements for _tidb_rowid are not supported"
    );
}

#[test]
fn shared_write_partitioned_heap_updates_repeated_handles() {
    // Go UpdateExec.prepare deliberately disables changed-handle skipping for
    // nonclustered partitioned tables, whose physical rows may share a handle.
    let mut session = Session::new();
    session.run("SET tidb_opt_write_row_id=ON").unwrap();
    session.run("CREATE TABLE t(a INT,v INT) PARTITION BY RANGE(a) (PARTITION p0 VALUES LESS THAN(10), PARTITION p1 VALUES LESS THAN(20))").unwrap();
    session.run("CREATE TABLE b(a INT PRIMARY KEY)").unwrap();
    session
        .run("INSERT INTO t(_tidb_rowid,a,v) VALUES(7,1,10),(7,11,20)")
        .unwrap();
    session.run("INSERT INTO b VALUES(1),(11)").unwrap();
    assert_eq!(
        affected(&mut session, "UPDATE t JOIN b ON t.a=b.a SET t.v=t.v+1"),
        2
    );
    assert_eq!(
        column(&mut session, "SELECT _tidb_rowid,a,v FROM t ORDER BY a"),
        ["7|1|11", "7|11|21"]
    );
}

#[test]
fn shared_write_single_rowid_scope_retains_hidden_generated_tail() {
    let mut session = Session::new();
    session.run("SET tidb_opt_write_row_id=ON").unwrap();
    session
        .run("CREATE TABLE t(a INT,v INT,KEY ev((v+1)))")
        .unwrap();
    session
        .run("INSERT INTO t(_tidb_rowid,a,v) VALUES(7,1,10)")
        .unwrap();
    assert_eq!(affected(&mut session, "UPDATE t SET v=_tidb_rowid+a"), 1);
    assert_eq!(
        column(&mut session, "SELECT _tidb_rowid,a,v FROM t"),
        ["7|1|8"]
    );
    session.run("ADMIN CHECK TABLE t").unwrap();
}

#[test]
fn shared_write_rowid_assignment_stays_outside_writable_rows() {
    let mut session = Session::new();
    session.run("SET tidb_opt_write_row_id=ON").unwrap();
    session
        .run("CREATE TABLE t(a INT,v INT,KEY ev((v+1)))")
        .unwrap();
    session.run("CREATE TABLE b(a INT PRIMARY KEY)").unwrap();
    session
        .run("INSERT INTO t(_tidb_rowid,a,v) VALUES(7,1,10)")
        .unwrap();
    session.run("INSERT INTO b VALUES(1)").unwrap();
    assert_eq!(affected(&mut session, "UPDATE t SET _tidb_rowid=99"), 0);
    assert_eq!(
        affected(
            &mut session,
            "UPDATE t JOIN b ON t.a=b.a SET t._tidb_rowid='not a number'"
        ),
        0
    );
    assert_eq!(
        affected(
            &mut session,
            "UPDATE t NATURAL JOIN b SET t._tidb_rowid=99,t.v=t._tidb_rowid+b.a"
        ),
        1
    );
    assert_eq!(
        column(&mut session, "SELECT _tidb_rowid,a,v FROM t"),
        ["7|1|8"]
    );
    // Go `evalDefaultExprWithPlanCtx`: the extra handle's field name has no
    // `OrigTblName` (`buildDataSource`), so DEFAULT answers
    // `table.ErrNoDefaultValue`.
    assert_eq!(
        session
            .run("UPDATE t SET _tidb_rowid=DEFAULT")
            .unwrap_err()
            .to_mysql_error()
            .code,
        1364
    );
    assert_eq!(
        session
            .run("UPDATE t JOIN b ON t.a=b.a SET t._tidb_rowid=DEFAULT")
            .unwrap_err()
            .to_mysql_error()
            .code,
        1364
    );
    session.run("ADMIN CHECK TABLE t").unwrap();
}

/// Go `buildUpdate` builds the read (FROM / WHERE / ORDER BY / LIMIT) before
/// `buildUpdateLists` resolves the SET targets against it, so a bad WHERE
/// column is reported ahead of a bad SET target; a point WHERE takes
/// `tryUpdatePointPlan`, whose `buildOrderedList` reports the target. A view
/// target is looked up among the view's columns first, then refused. Go
/// (`gorun`, mockstore), in order: 1054 `nosuch2` in 'where clause', 1054
/// `nosuch` in 'field list', 1054 `nosuch2` in 'where clause'; over view `v`:
/// the same two, then 1288 not updatable.
#[test]
fn an_update_reports_its_read_before_its_set_list_like_go() {
    let mut session = Session::new();
    session.run("create table t(a int primary key, b int)").unwrap();
    session.run("create view v as select * from t").unwrap();
    let error = |session: &mut Session, sql: &str| {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        (error.code, error.message)
    };
    for target in ["t", "v"] {
        assert_eq!(
            error(&mut session, &format!("update {target} set nosuch = 1 where nosuch2 = 1")),
            (1054, "Unknown column 'nosuch2' in 'where clause'".to_owned())
        );
        assert_eq!(
            error(&mut session, &format!("update {target} set nosuch = 1 where a = 1")),
            (1054, "Unknown column 'nosuch' in 'field list'".to_owned())
        );
    }
    assert_eq!(
        error(&mut session, "update t set b = nosuch3 where nosuch2 = 1"),
        (1054, "Unknown column 'nosuch2' in 'where clause'".to_owned())
    );
    assert_eq!(
        error(&mut session, "update v set b = 1 where a = 1"),
        (1288, "The target table v of the UPDATE is not updatable".to_owned())
    );
}

/// Go `buildAdminCheckTable` (`pkg/planner/core/planbuilder.go:2024`):
/// views and sequences have no secondary indexes (`tbl.Indices()` is empty),
/// so `ADMIN CHECK TABLE <view|seq>` succeeds as a no-op while
/// `ADMIN CHECK INDEX <view|seq> <idx>` reports `secondary index <idx> does not exist`.
#[test]
fn admin_check_table_on_view_and_sequence_matches_go() {
    let mut session = Session::new();
    session.run("create table t_chk (a int primary key, b int)").unwrap();
    session.run("insert into t_chk values (1, 10)").unwrap();
    session.run("create view v_chk as select * from t_chk").unwrap();
    session.run("create sequence seq_chk").unwrap();

    session.run("admin check table v_chk").unwrap();
    session.run("admin check table seq_chk").unwrap();

    let err = session
        .run("admin check index v_chk idx_missing")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(err.code, 1105);
    assert_eq!(err.message, "secondary index idx_missing does not exist");

    let err = session
        .run("admin check index seq_chk idx_missing")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(err.code, 1105);
    assert_eq!(err.message, "secondary index idx_missing does not exist");

    // Range form (`buildCheckIndexSchema`): reports `index <lower> not found`.
    let err = session
        .run("admin check index v_chk idx_missing (1, 10)")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(err.code, 1105);
    assert_eq!(err.message, "index idx_missing not found");
}

/// Partitioned tables under `SELECT ... FOR UPDATE` / multi-table DML carry
/// `EXTRA_PHYS_TBL_ID` (`_tidb_tid`) in their read schema. Multi-table
/// `DELETE` (`delete_pruning.rs`) and `UPDATE` (`update_build.rs`) must skip
/// `_tidb_tid` alongside `EXTRA_HANDLE_ID` and `EXTRA_COMMIT_TS_ID` instead of
/// failing with `a multi-table DELETE plan carries no table layout` or
/// `an updated column is not in its table`.
#[test]
fn multi_table_delete_and_update_on_partitioned_tables_skip_extra_phys_tbl_id() {
    let mut session = Session::new();
    for mode in ["dynamic", "static"] {
        session
            .run(&format!("set @@session.tidb_partition_prune_mode = '{mode}'"))
            .unwrap();
        session.run("drop table if exists mp1, mp2").unwrap();
        session
            .run(
                "create table mp1 (c_int int, c_str varchar(40), v int, primary key (c_int)) \
                 partition by hash (c_int) partitions 4",
            )
            .unwrap();
        session
            .run(
                "create table mp2 (c_int int, c_str varchar(40), v int, primary key (c_int)) \
                 partition by hash (c_int) partitions 4",
            )
            .unwrap();
        session
            .run("insert into mp1 values (0, 'a', 10), (1, 'b', 20), (4, 'c', 30)")
            .unwrap();
        session
            .run("insert into mp2 values (0, 'x', 100), (1, 'y', 200), (4, 'z', 300)")
            .unwrap();

        // Pessimistic transaction attaches SelectLock and EXTRA_PHYS_TBL_ID
        // (`_tidb_tid`) to partitioned read schemas.
        session.run("begin pessimistic").unwrap();

        // Multi-table UPDATE across multiple partitions (BUG-42).
        session
            .run(
                "update mp1, mp2 set mp1.v = 111, mp2.v = 888 \
                 where mp1.c_int = mp2.c_int and mp1.c_int in (0, 1)",
            )
            .unwrap();
        assert_eq!(
            column(&mut session, "select c_int, v from mp1 order by c_int"),
            ["0|111", "1|111", "4|30"]
        );

        // Multi-table UPDATE with explicit partition selection.
        session
            .run(
                "update mp1 partition (p0), mp2 partition (p0) \
                 set mp2.v = 999 where mp1.c_int = mp2.c_int and mp1.c_int = 0",
            )
            .unwrap();
        assert_eq!(
            column(&mut session, "select c_int, v from mp2 order by c_int"),
            ["0|999", "1|888", "4|300"]
        );

        // Multi-table DELETE with explicit partition selection (BUG-41).
        session
            .run(
                "delete mp1, mp2 from mp1 partition (p0), mp2 partition (p0) \
                 where mp1.c_int = mp2.c_int and mp1.c_int = 0",
            )
            .unwrap();
        assert_eq!(
            column(&mut session, "select c_int from mp1 order by c_int"),
            ["1", "4"]
        );
        assert_eq!(
            column(&mut session, "select c_int from mp2 order by c_int"),
            ["1", "4"]
        );

        // Multi-table DELETE with INL_HASH_JOIN hint across partitioned tables.
        session
            .run(
                "delete /*+ INL_HASH_JOIN(mp1, mp2) */ mp1, mp2 from mp1, mp2 \
                 where mp1.c_int = mp2.c_int and mp1.c_int = 1",
            )
            .unwrap();
        session.run("commit").unwrap();
        assert_eq!(column(&mut session, "select c_int from mp1"), ["4"]);
        assert_eq!(column(&mut session, "select c_int from mp2"), ["4"]);
        session.run("admin check table mp1").unwrap();
        session.run("admin check table mp2").unwrap();
    }
}

/// Go `updateRecord` (`pkg/executor/write.go:126-152`) compares every column
/// under binary collation and treats any common-handle column change as a
/// handle change even when collation-encoded handle bytes match (e.g. `'ABC'`
/// -> `'abc'` under `_ci` collations), because secondary index values embed
/// restored common-handle data. Skipping untouched secondary indexes leaves
/// stale restored handle bytes and causes `ADMIN CHECK TABLE` to fail with
/// `Error 8223: data inconsistency`.
#[test]
fn clustered_common_handle_case_only_update_rewrites_secondary_index_restored_handle() {
    let mut session = Session::new();
    session
        .run("set @@session.tidb_enable_clustered_index = 1")
        .unwrap();
    session
        .run(
            "create table t_ci_pk ( \
               c_int int, \
               c_u int, \
               c_str varchar(40) collate utf8_unicode_ci, \
               primary key (c_str), \
               key idx_int (c_int), \
               unique key idx_u (c_u) \
             )",
        )
        .unwrap();
    session
        .run("insert into t_ci_pk values (1, 100, 'ABC'), (2, 200, 'XYZ')")
        .unwrap();
    session
        .run("update t_ci_pk set c_str = 'abc' where c_int = 1")
        .unwrap();
    session.run("admin check table t_ci_pk").unwrap();
    assert_eq!(
        column(&mut session, "select c_int, c_str from t_ci_pk use index (idx_int) order by c_int"),
        ["1|abc", "2|XYZ"]
    );
    assert_eq!(
        column(&mut session, "select c_u, c_str from t_ci_pk use index (idx_u) order by c_u"),
        ["100|abc", "200|XYZ"]
    );
}

/// Regression test for partitioned common-handle `IndexJoin`/`IndexHashJoin`
/// with range-only join predicates (zero equality join keys, so `probes.keys[i]`
/// is empty). `build_partitioned_table_reader_kv_ranges_for_index_join` must
/// not index `probes.keys[i][0]` when `is_common_handle == true`.
#[test]
fn partitioned_common_handle_index_join_range_only_probe_does_not_panic() {
    let mut session = Session::new();
    session
        .run("set @@session.tidb_enable_clustered_index = 1")
        .unwrap();
    session
        .run("set @@session.tidb_partition_prune_mode = 'dynamic'")
        .unwrap();
    session
        .run(
            "create table pch_t1 (c_int int, c_str varchar(40), primary key (c_int, c_str)) \
             partition by hash (c_int) partitions 4",
        )
        .unwrap();
    session
        .run("create table pch_t2 (c_int int, c_str varchar(40), primary key (c_int))")
        .unwrap();
    session
        .run("insert into pch_t1 values (2, 'a'), (2, 'c'), (3, 'b')")
        .unwrap();
    session
        .run("insert into pch_t2 values (1, 'b'), (2, 'd')")
        .unwrap();

    assert_eq!(
        column(
            &mut session,
            "select /*+ INL_HASH_JOIN(pch_t1, pch_t2) */ \
               pch_t1.c_int, pch_t1.c_str, pch_t2.c_int, pch_t2.c_str \
             from pch_t1 right join pch_t2 on pch_t1.c_str <= pch_t2.c_str \
             where pch_t1.c_int = 2 \
             order by pch_t1.c_str, pch_t2.c_int",
        ),
        ["2|a|1|b", "2|a|2|d", "2|c|2|d"]
    );
    assert_eq!(
        column(
            &mut session,
            "select /*+ INL_JOIN(pch_t1, pch_t2) */ \
               pch_t1.c_int, pch_t1.c_str, pch_t2.c_int, pch_t2.c_str \
             from pch_t1 join pch_t2 on pch_t1.c_str <= pch_t2.c_str \
             where pch_t1.c_int = 2 \
             order by pch_t1.c_str, pch_t2.c_int",
        ),
        ["2|a|1|b", "2|a|2|d", "2|c|2|d"]
    );
}

/// Go `fillIndexPath` (`DataSource::handle_cols_to_append`) appends the
/// clustered common-handle columns after the declared columns of a non-unique
/// secondary index when none of them already appear in the index.
/// `build_index_join_probe_key_domains` must append the same common-handle
/// column types so probing the appended handle suffix in `IndexJoin` does not
/// fail with `an index-join lookup key exceeds its retained object`.
#[test]
fn common_handle_secondary_index_join_probes_appended_handle_columns() {
    let mut session = Session::new();
    session
        .run("set @@session.tidb_enable_clustered_index = 1")
        .unwrap();
    session
        .run(
            "create table chs_t1 ( \
               c_int int, \
               c_str varchar(40), \
               c_datetime datetime, \
               primary key (c_int, c_str), \
               key idx_dt (c_datetime) \
             )",
        )
        .unwrap();
    session
        .run(
            "create table chs_t2 ( \
               c_int int, \
               c_str varchar(40), \
               c_datetime datetime, \
               unique key (c_int, c_str), \
               key idx_dt (c_datetime) \
             )",
        )
        .unwrap();
    session
        .run(
            "insert into chs_t1 values \
               (1, 'a', '2020-06-23 22:20:53'), \
               (2, 'b', '2020-06-23 22:20:53'), \
               (3, 'c', '2020-06-28 22:05:52')",
        )
        .unwrap();
    session
        .run(
            "insert into chs_t2 values \
               (1, 'x', '2020-06-28 22:05:52'), \
               (2, 'y', '2020-06-23 22:20:53')",
        )
        .unwrap();

    assert_eq!(
        column(
            &mut session,
            "select /*+ INL_JOIN(chs_t1, chs_t2) */ chs_t1.c_int, chs_t1.c_str, chs_t2.c_str \
             from chs_t1, chs_t2 \
             where chs_t1.c_datetime = '2020-06-23 22:20:53' \
               and chs_t2.c_datetime in ('2020-06-28 22:05:52') \
               and chs_t1.c_int = chs_t2.c_int",
        ),
        ["1|a|x"]
    );
    assert_eq!(
        column(
            &mut session,
            "select /*+ INL_HASH_JOIN(chs_t1, chs_t2) */ chs_t1.c_int, chs_t1.c_str, chs_t2.c_str \
             from chs_t1, chs_t2 \
             where chs_t1.c_datetime = '2020-06-23 22:20:53' \
               and chs_t2.c_datetime in ('2020-06-28 22:05:52') \
               and chs_t1.c_int = chs_t2.c_int",
        ),
        ["1|a|x"]
    );
}
