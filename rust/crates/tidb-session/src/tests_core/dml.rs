//! `INSERT` in its several forms, its conflict policies, and the casting
//! and defaulting a write does on the way into a column -- Go
//! `pkg/executor/insert.go`.

use crate::tests_support::*;
use crate::*;

/// `INSERT ... SET col = value`, checked against captured TiDB output.
///
/// Go normalizes the `SET` list into a column list plus one VALUES row,
/// so every rule the VALUES form obeys -- defaults, NOT NULL, the column
/// cast, ON DUPLICATE KEY UPDATE and REPLACE -- applies unchanged.
#[test]
fn insert_set_syntax() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE t (a BIGINT PRIMARY KEY, b VARCHAR(10) DEFAULT 'dd', \
                 c BIGINT NOT NULL DEFAULT 5)",
        )
        .unwrap();

    // Captured: the columns it names are assigned, the rest take their
    // defaults.
    assert_eq!(
        session.run("INSERT INTO t SET a = 1, b = 'x'").unwrap(),
        StmtResult::Affected(1)
    );
    assert_eq!(row_text(session.run("SELECT * FROM t")), [["1", "x", "5"]]);
    session.run("INSERT INTO t SET a = 2").unwrap();
    // Captured: an assigned value may be an expression.
    session.run("INSERT INTO t SET a = 3, c = 1+1").unwrap();
    assert_eq!(
        row_text(session.run("SELECT * FROM t ORDER BY a")),
        [["1", "x", "5"], ["2", "dd", "5"], ["3", "dd", "2"]]
    );

    // Captured: a column with no default that the SET list omits is
    // 1364, the same as in the VALUES form.
    match session.run("INSERT INTO t SET b = 'nope'") {
        Err(error) => assert_eq!(error.to_mysql_error().code, 1364),
        Ok(other) => panic!("expected 1364, got {other:?}"),
    }
    // Captured: an unknown column names the field list.
    match session.run("INSERT INTO t SET nosuch = 1") {
        Err(error) => assert_eq!(error.to_mysql_error().code, 1054),
        Ok(other) => panic!("expected 1054, got {other:?}"),
    }

    // Captured: the conflict policies compose with it.
    assert_eq!(
        session
            .run("INSERT INTO t SET a = 1, b = 'dup' ON DUPLICATE KEY UPDATE b = 'updated'")
            .unwrap(),
        StmtResult::Affected(2)
    );
    assert_eq!(
        row_text(session.run("SELECT b FROM t WHERE a = 1")),
        [["updated"]]
    );
    assert_eq!(
        session.run("REPLACE INTO t SET a = 2, b = 'repl'").unwrap(),
        StmtResult::Affected(2)
    );
    assert_eq!(
        row_text(session.run("SELECT a, b, c FROM t ORDER BY a")),
        [["1", "updated", "5"], ["2", "repl", "5"], ["3", "dd", "2"]]
    );
}

/// The three conflict policies -- `REPLACE`, `INSERT IGNORE` and
/// `ON DUPLICATE KEY UPDATE` -- checked against captured TiDB output,
/// including the affected-row counts, which is how MySQL clients tell
/// an insert from an update.
#[test]
fn insert_conflict_policies() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY, b VARCHAR(10), c BIGINT, UNIQUE KEY ub (b))")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,'p',10),(2,'q',20)")
        .unwrap();

    // Captured: an update that changes nothing affects no rows, and
    // raises no warning.
    assert_eq!(
        session
            .run("INSERT INTO t (a,b,c) VALUES (1,'p',10) ON DUPLICATE KEY UPDATE c = c")
            .unwrap(),
        StmtResult::Affected(0)
    );
    assert!(session.warnings().is_empty());

    // Captured: VALUES(c) is the value the insert would have written, and
    // a real update affects two rows.
    assert_eq!(
        session
            .run("INSERT INTO t (a,b,c) VALUES (1,'p',77) ON DUPLICATE KEY UPDATE c = VALUES(c)")
            .unwrap(),
        StmtResult::Affected(2)
    );
    assert_eq!(
        row_text(session.run("SELECT c FROM t WHERE a = 1")),
        [["77"]]
    );

    // Captured: the conflict is found on a UNIQUE INDEX too, and the
    // assignment updates THAT row -- the candidate's own key is never
    // inserted.
    assert_eq!(
        session
            .run("INSERT INTO t (a,b,c) VALUES (9,'q',5) ON DUPLICATE KEY UPDATE c = 42")
            .unwrap(),
        StmtResult::Affected(2)
    );
    assert_eq!(
        row_text(session.run("SELECT a, b, c FROM t ORDER BY a")),
        [["1", "p", "77"], ["2", "q", "42"]]
    );

    // Captured: the assignments read the EXISTING row.
    assert_eq!(
        session
            .run("INSERT INTO t (a,b,c) VALUES (1,'p',1000) ON DUPLICATE KEY UPDATE c = c + 1")
            .unwrap(),
        StmtResult::Affected(2)
    );
    assert_eq!(
        row_text(session.run("SELECT c FROM t WHERE a = 1")),
        [["78"]]
    );

    // Captured: INSERT IGNORE skips the conflicting row with a 1062
    // warning and inserts the rest.
    assert_eq!(
        session
            .run("INSERT IGNORE INTO t (a,b,c) VALUES (1,'zzz',1),(5,'five',5)")
            .unwrap(),
        StmtResult::Affected(1)
    );
    assert_eq!(session.warnings().len(), 1);
    assert_eq!(session.warnings()[0].code(), 1062);
    assert_eq!(
        session.warnings()[0].message(),
        "Duplicate entry '1' for key 't.PRIMARY'"
    );

    // Captured: REPLACE deletes EVERY row it collides with -- here one on
    // the primary key and another on the unique key -- and the affected
    // count is one per deleted row plus one for the inserted row.
    assert_eq!(
        session
            .run("REPLACE INTO t (a,b,c) VALUES (2,'five',99)")
            .unwrap(),
        StmtResult::Affected(3)
    );
    assert_eq!(
        row_text(session.run("SELECT a, b, c FROM t ORDER BY a")),
        [["1", "p", "78"], ["2", "five", "99"]]
    );
    // Captured: a REPLACE with no conflict is a plain insert.
    assert_eq!(
        session
            .run("REPLACE INTO t (a,b,c) VALUES (77,'new',1)")
            .unwrap(),
        StmtResult::Affected(1)
    );
    assert_eq!(
        row_text(session.run("SELECT a FROM t ORDER BY a")),
        [["1"], ["2"], ["77"]]
    );
}

/// `INSERT ... SELECT` and the `ORDER BY`/`LIMIT` forms of UPDATE and
/// DELETE, checked against captured TiDB output.
///
/// STILL REFUSED, each recorded at its gate: `REPLACE INTO`,
/// `INSERT IGNORE`, `ON DUPLICATE KEY UPDATE` (all three need
/// conflict-time row replacement), the `SET` insert syntax, and
/// partitions. `RETURNING` is parsed and silently ignored, matching Go
/// (testkit probe: the write succeeds with a plain OK, no result set,
/// no warning).
/// Go `TestInsertOnDuplicateLazyMoreThan1Row` (issue 29260): an ON
/// DUPLICATE KEY UPDATE assignment whose scalar subquery returns two rows
/// fails only when a row meets a duplicate; an INSERT into a table with no
/// unique key never evaluates it.
#[test]
fn on_duplicate_subquery_more_than_one_row_is_lazy() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1(a INTEGER PRIMARY KEY)")
        .unwrap();
    session.run("CREATE TABLE t2(a INTEGER)").unwrap();
    session.run("CREATE TABLE source (b INTEGER)").unwrap();
    session.run("INSERT INTO t1 VALUES (1)").unwrap();
    session.run("INSERT INTO t2 VALUES (1)").unwrap();
    session.run("INSERT INTO source VALUES (1),(1)").unwrap();
    assert_eq!(
        session
            .run("INSERT INTO t1 (a) VALUES (1) ON DUPLICATE KEY UPDATE a= (SELECT b FROM source)")
            .unwrap_err()
            .to_mysql_error()
            .code,
        1242
    );
    session
        .run("INSERT INTO t2 (a) VALUES (1) ON DUPLICATE KEY UPDATE a= (SELECT b FROM source)")
        .unwrap();
    assert_eq!(row_text(session.run("SELECT count(*) FROM t2")), [["2"]]);
}

#[test]
fn insert_select_and_ordered_dml() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY, b VARCHAR(10), c BIGINT)")
        .unwrap();
    session
        .run("CREATE TABLE u (x BIGINT, y VARCHAR(10))")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,'p',10),(2,'q',20),(3,'r',30)")
        .unwrap();
    session
        .run("INSERT INTO u VALUES (7,'seven'),(8,'eight')")
        .unwrap();

    // Captured: INSERT ... SELECT inserts the query's rows, and the
    // columns it does not name stay NULL.
    assert_eq!(
        session
            .run("INSERT INTO t (a,b) SELECT x, y FROM u")
            .unwrap(),
        StmtResult::Affected(2)
    );
    assert_eq!(
        row_text(session.run("SELECT a, b, c FROM t ORDER BY a")),
        [
            ["1", "p", "10"],
            ["2", "q", "20"],
            ["3", "r", "30"],
            ["7", "seven", "NULL"],
            ["8", "eight", "NULL"],
        ]
    );

    // Captured: UPDATE ... ORDER BY ... LIMIT updates that many rows, in
    // that order -- here the largest `a`.
    assert_eq!(
        session
            .run("UPDATE t SET c = 99 ORDER BY a DESC LIMIT 1")
            .unwrap(),
        StmtResult::Affected(1)
    );
    assert_eq!(
        row_text(session.run("SELECT a, c FROM t ORDER BY a")),
        [
            ["1", "10"],
            ["2", "20"],
            ["3", "30"],
            ["7", "NULL"],
            ["8", "99"],
        ]
    );

    // Captured: DELETE ... ORDER BY ... LIMIT, and the WHERE + LIMIT form
    // whose cap counts rows DELETED rather than rows examined.
    assert_eq!(
        session
            .run("DELETE FROM t ORDER BY a DESC LIMIT 1")
            .unwrap(),
        StmtResult::Affected(1)
    );
    assert_eq!(
        row_text(session.run("SELECT a FROM t ORDER BY a")),
        [["1"], ["2"], ["3"], ["7"]]
    );
    assert_eq!(
        session.run("DELETE FROM t WHERE c > 0 LIMIT 2").unwrap(),
        StmtResult::Affected(2)
    );
    assert_eq!(
        row_text(session.run("SELECT a FROM t ORDER BY a")),
        [["3"], ["7"]]
    );

    // RETURNING parses but is silently ignored, exactly as in Go: the
    // planner and executor never read the AST's Returning list, so the
    // write lands and answers with a plain OK (affected rows), no result
    // set and no warning. Captured with a Go testkit probe.
    assert_eq!(
        session
            .run("INSERT INTO t (a) VALUES (42) RETURNING a")
            .unwrap(),
        StmtResult::Affected(1)
    );
    assert_eq!(
        session
            .run("UPDATE t SET c = 0 WHERE a = 42 RETURNING a, c")
            .unwrap(),
        StmtResult::Affected(1)
    );
    assert_eq!(
        session
            .run("DELETE FROM t WHERE a = 42 RETURNING a")
            .unwrap(),
        StmtResult::Affected(1)
    );
    assert_eq!(
        row_text(session.run("SELECT a FROM t ORDER BY a")),
        [["3"], ["7"]]
    );
}

/// Go builds an Apply below a DML write when its source predicate contains a
/// correlated subquery. The write must therefore see the per-row subquery
/// result, for DELETE/UPDATE as well as an INSERT/REPLACE query source.
#[test]
fn correlated_subqueries_drive_dml_source_rows() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a BIGINT, b INT)").unwrap();
    session.run("CREATE TABLE t2 (a INT, b INT)").unwrap();
    session
        .run("INSERT INTO t VALUES (1,1),(2,2),(3,3),(4,4),(1,1),(2,2),(3,3),(4,4)")
        .unwrap();
    session
        .run("INSERT INTO t2 VALUES (1,1),(2,2),(3,3),(4,4),(1,1),(2,2),(3,3),(4,4)")
        .unwrap();

    assert_eq!(
        session
            .run("DELETE FROM t WHERE (SELECT MIN(t2.a) * 2 FROM t2 WHERE t2.a < t.a) > 1")
            .unwrap(),
        StmtResult::Affected(6)
    );
    assert_eq!(
        row_text(session.run("SELECT * FROM t ORDER BY a, b")),
        [["1", "1"], ["1", "1"]]
    );

    session.run("DROP TABLE t").unwrap();
    session.run("CREATE TABLE t (a SMALLINT, b INT)").unwrap();
    session
        .run("INSERT INTO t VALUES (1,1),(2,2),(3,3),(1,1),(2,2),(3,3)")
        .unwrap();
    assert_eq!(
        session
            .run(
                "UPDATE t SET a = a + 1 WHERE (SELECT COUNT(*) FROM t2 WHERE t2.a <= t.a) IN (1,2)"
            )
            .unwrap(),
        StmtResult::Affected(2)
    );
    assert_eq!(
        row_text(session.run("SELECT * FROM t ORDER BY a, b")),
        [
            ["2", "1"],
            ["2", "1"],
            ["2", "2"],
            ["2", "2"],
            ["3", "3"],
            ["3", "3"],
        ]
    );

    session.run("DROP TABLE t").unwrap();
    session
        .run("CREATE TABLE t (a TINYINT, b INT, UNIQUE INDEX idx(a))")
        .unwrap();
    session.run("DELETE FROM t2 WHERE a = 4").unwrap();
    session
        .run("INSERT INTO t VALUES (1,1),(2,2),(3,3),(4,4)")
        .unwrap();
    session
        .run("REPLACE INTO t (SELECT POW(t2.a, 2), t2.b FROM t2 WHERE (SELECT MIN(t.a) FROM t WHERE t.a > t2.a) BETWEEN 1 AND 5)")
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT * FROM t ORDER BY a, b")),
        [["1", "1"], ["2", "2"], ["3", "3"], ["4", "2"], ["9", "3"],]
    );
}

/// Go `buildUpdateLists` rewrites a correlated scalar subquery in a SET value
/// against the UPDATE source plan, appending its per-row Apply result before
/// `UpdateExec` builds the replacement row.
#[test]
fn correlated_subqueries_drive_update_assignments() {
    let mut session = Session::new();
    session.run("CREATE TABLE t1 (id INT, value INT)").unwrap();
    session.run("CREATE TABLE t2 (id INT, value INT)").unwrap();
    session
        .run("INSERT INTO t1 VALUES (10,0),(20,0),(30,0)")
        .unwrap();
    session
        .run("INSERT INTO t2 VALUES (10,100),(10,200),(10,300),(20,400),(30,500)")
        .unwrap();

    let plan = row_text(session.run(
        "EXPLAIN UPDATE t1 SET value = \
         (SELECT COUNT(*) FROM t2 WHERE t1.id = t2.id) \
         WHERE t1.id = 10",
    ));
    // The Update child holds the SET subquery's decorrelated form: a left
    // outer join under `ifnull(count, 0)` (Go `aggDefaultValueMap`), the plan
    // the oracle records for this statement.
    assert!(
        plan.iter().any(|row| row.get(4).is_some_and(|info| info.contains("ifnull(Column#")))
            && plan
                .iter()
                .any(|row| row.get(4).is_some_and(|info| info.contains("left outer join")))
            && !plan
                .iter()
                .any(|row| row.first().is_some_and(|id| id.contains("Apply_"))),
        "Go buildUpdateLists decorrelates the SET subquery in the Update child: {plan:?}"
    );

    assert_eq!(
        session
            .run(
                "UPDATE t1 SET value = \
                 (SELECT COUNT(*) FROM t2 WHERE t1.id = t2.id) \
                 WHERE t1.id = 10"
            )
            .unwrap(),
        StmtResult::Affected(1)
    );
    assert_eq!(
        row_text(session.run("SELECT * FROM t1 ORDER BY id")),
        [["10", "3"], ["20", "0"], ["30", "0"]]
    );
}

/// Go `buildValuesListOfInsert`: `INSERT t VALUES ()` is a row of nothing
/// but defaults, legal only while BOTH the column list and the first value
/// list are empty.
///
/// Captured from TiDB (`testkit`, `pkg/executor`):
///
/// ```text
/// create table ev1 (a int default 7, b varchar(4) default 'zz', c int)
/// insert into ev1 values ()          OK
/// select * from ev1                  [[7 zz <nil>]]
/// insert into ev1 (a) values ()      ERR errno=1136 "[planner:1136]Column count
///                                        doesn't match value count at row 1"
/// insert into ev1 values (), ()      OK   -- select count(*) -> [[3]]
///
/// create table ev2 (a int not null, b int)
/// insert into ev2 values ()          ERR errno=1364 "[table:1364]Field 'a'
///                                        doesn't have a default value"
/// select * from ev2                  []
///
/// create table ev3 (id int auto_increment primary key, v int)
/// insert into ev3 values () x2       OK
/// select * from ev3                  [[1 <nil>] [2 <nil>]]
/// select last_insert_id()            [[2]]
/// ```
#[test]
fn insert_with_an_empty_values_row_takes_every_default() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE ev1 (a INT DEFAULT 7, b VARCHAR(4) DEFAULT 'zz', c INT)")
        .unwrap();
    session.run("INSERT INTO ev1 VALUES ()").unwrap();
    assert_eq!(
        row_text(session.run("SELECT a, b, c FROM ev1")),
        [["7", "zz", "NULL"]]
    );

    // A named column list still demands a matching arity: only the pairing of
    // "no columns" with "no values" is the all-defaults row.
    assert!(session.run("INSERT INTO ev1 (a) VALUES ()").is_err());

    // Every later row must match the first, so `(), ()` is two default rows.
    session.run("INSERT INTO ev1 VALUES (), ()").unwrap();
    assert_eq!(row_text(session.run("SELECT COUNT(*) FROM ev1")), [["3"]]);
    // ... while mixing widths is not a row of defaults at all.
    assert!(session
        .run("INSERT INTO ev1 VALUES (), (1, 'q', 2)")
        .is_err());
    assert!(session
        .run("INSERT INTO ev1 VALUES (1, 'q', 2), ()")
        .is_err());

    // A NOT NULL column with no default has no value to take, which is the
    // ordinary 1364 -- not an arity error.
    session
        .run("CREATE TABLE ev2 (a INT NOT NULL, b INT)")
        .unwrap();
    let error = session.run("INSERT INTO ev2 VALUES ()").unwrap_err();
    assert!(
        error.equal(&tidb_table::table_errors::ERR_NO_DEFAULT_VALUE)
            && error.to_string() == "Field 'a' doesn't have a default value",
        "expected 1364 for field a, got {error:?}"
    );
    let rendered = error.to_mysql_error();
    assert_eq!(rendered.code, 1364);
    assert_eq!(rendered.message, "Field 'a' doesn't have a default value");
    assert!(row_text(session.run("SELECT a FROM ev2")).is_empty());

    // The auto-increment column is allocated over the empty row, so the two
    // rows get 1 and 2 and LAST_INSERT_ID() reports the second.
    session
        .run("CREATE TABLE ev3 (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
        .unwrap();
    session.run("INSERT INTO ev3 VALUES ()").unwrap();
    session.run("INSERT INTO ev3 VALUES ()").unwrap();
    assert_eq!(
        row_text(session.run("SELECT id, v FROM ev3 ORDER BY id")),
        [["1", "NULL"], ["2", "NULL"]]
    );
    assert_eq!(row_text(session.run("SELECT LAST_INSERT_ID()")), [["2"]]);
}

/// Go `table.CastValue`: a written value takes its column's type, checked
/// against captured TiDB output.
///
/// NOT PORTED from Go's own suites: the temporal columns (a DATE/DATETIME
/// column's zero-date handling is its own error path), ENUM/SET, and the
/// `INSERT IGNORE` form, which Go treats like a non-strict mode.
#[test]
fn insert_casts_to_column_type() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (d DECIMAL(10,3), i INT, v VARCHAR(4))")
        .unwrap();

    // Captured: a decimal rounds to the column's scale, a float rounds to
    // the integer column, and a numeric string parses.
    session
        .run("INSERT INTO t VALUES (1.23456, 7.6, 'ab')")
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT d, i, v FROM t")),
        [["1.235", "8", "ab"]]
    );
    assert!(session.warnings().is_empty());
    session.run("INSERT INTO t (i) VALUES ('12')").unwrap();
    assert_eq!(row_text(session.run("SELECT i FROM t")), [["8"], ["12"]]);

    // Captured: under the default strict mode a value that does not fit
    // fails the statement, and the row is not written.
    crate::tests_support::assert_err(
        session.run("INSERT INTO t (v) VALUES ('abcdefg')"),
        1406,
        "Data too long for column 'v' at row 1",
    );
    crate::tests_support::assert_err(
        session.run("INSERT INTO t (i) VALUES ('x')"),
        1366,
        "Incorrect int value: 'x' for column 'i' at row 1",
    );
    assert_eq!(row_text(session.run("SELECT i FROM t")).len(), 2);
    // The failure is reported with Go's own message.
    match session.run("INSERT INTO t (i) VALUES ('x')") {
        Err(error) => {
            let reported = error.to_mysql_error();
            assert_eq!(reported.code, 1366);
            assert_eq!(
                reported.message,
                "Incorrect int value: 'x' for column 'i' at row 1"
            );
        }
        Ok(other) => panic!("expected a failure, got {other:?}"),
    }

    // Captured: UPDATE casts an assigned value the same way.
    session.run("UPDATE t SET d = 9.87654 WHERE i = 8").unwrap();
    assert_eq!(
        row_text(session.run("SELECT d FROM t WHERE i = 8")),
        [["9.877"]]
    );
    crate::tests_support::assert_err(
        session.run("UPDATE t SET v = 'abcdefg' WHERE i = 8"),
        1406,
        "Data too long for column 'v' at row 1",
    );

    // Captured: without a strict mode the converted value is stored and
    // the same message is a warning -- the string truncates to the
    // column's width and an unparseable number becomes zero.
    session.apply_set("SET sql_mode = ''").unwrap();
    session.run("INSERT INTO t (v) VALUES ('abcdefg')").unwrap();
    assert_eq!(session.warnings().len(), 1);
    assert_eq!(session.warnings()[0].code(), 1406);
    assert_eq!(
        session.warnings()[0].message(),
        "Data too long for column 'v' at row 1"
    );
    session.run("INSERT INTO t (i) VALUES ('x')").unwrap();
    assert_eq!(session.warnings().len(), 1);
    assert_eq!(session.warnings()[0].code(), 1366);
    assert_eq!(
        row_text(session.run("SELECT v FROM t")),
        [["ab"], ["NULL"], ["abcd"], ["NULL"]]
    );
}

/// Go `ResetContextOfStmt`'s `*ast.InsertStmt` arm plus
/// `util.GetTypeFlagsForInsert`: the `IGNORE` modifier makes every
/// value-level failure a WARNING and stores the coerced value, under the
/// DEFAULT strict mode.
///
/// Captured from TiDB (`pkg/session` over `mockstore`, default `sql_mode`).
/// The stored values and the warning codes are BOTH asserted, because the
/// bug this pins was visible only as "eight later reads return zero rows":
/// a statement that must have been accepted was refused, so a test that
/// only checked "no error" would have been satisfied by an empty table.
///
/// ```text
/// insert ignore into tb values(-1,-1),(0,0),(1,1),(3,3);
///   1406 Data too long for column 'a' at row 1 / at row 4; a+0 = 1,0,1,1
/// insert ignore into tt(a tinyint) values(1000);   1264, stores 127
/// insert ignore into ti(a int) values('12abc');    1366, stores 12
/// insert ignore into td(a date) values('2020-13-45'); 1292, stores 0000-00-00
/// insert ignore into nn(a int not null) values(null); 1048, stores 0
/// ```
#[test]
fn insert_ignore_downgrades_a_value_error_to_a_warning() {
    let mut session = Session::new();
    session.run("CREATE TABLE tb (a BIT(1), b INT)").unwrap();
    session
        .run("INSERT IGNORE INTO tb VALUES (-1,-1),(0,0),(1,1),(3,3)")
        .unwrap();
    // Both out-of-range rows warn; the two that fit stay silent.
    let warnings = session.warnings();
    assert_eq!(warnings.len(), 2);
    assert_eq!(warnings[0].code(), 1406);
    assert_eq!(warnings[0].message(), "Data too long for column 'a' at row 1");
    assert_eq!(warnings[1].code(), 1406);
    assert_eq!(warnings[1].message(), "Data too long for column 'a' at row 4");
    // The CLAMPED values are stored -- all four rows, in order.
    assert_eq!(
        row_text(session.run("SELECT a+0, b FROM tb ORDER BY b")),
        [["1", "-1"], ["0", "0"], ["1", "1"], ["1", "3"]]
    );

    // Every other value-level group behaves the same way, and each is
    // paired with the plain INSERT that must KEEP failing: a fix that
    // turned the strict mode permissive would pass the first half alone.
    session.run("CREATE TABLE tt (a TINYINT)").unwrap();
    session.run("INSERT IGNORE INTO tt VALUES (1000)").unwrap();
    assert_eq!(session.warnings()[0].code(), 1264);
    assert_eq!(row_text(session.run("SELECT a FROM tt")), [["127"]]);
    crate::tests_support::assert_err(
        session.run("INSERT INTO tt VALUES (1000)"),
        1264,
        "Out of range value for column 'a' at row 1",
    );

    session.run("CREATE TABLE ti (a INT)").unwrap();
    session
        .run("INSERT IGNORE INTO ti VALUES ('12abc')")
        .unwrap();
    assert_eq!(session.warnings()[0].code(), 1366);
    assert_eq!(row_text(session.run("SELECT a FROM ti")), [["12"]]);
    crate::tests_support::assert_err(
        session.run("INSERT INTO ti VALUES ('12abc')"),
        1366,
        "Incorrect int value: '12abc' for column 'a' at row 1",
    );

    session.run("CREATE TABLE td (a DATE)").unwrap();
    session
        .run("INSERT IGNORE INTO td VALUES ('2020-13-45')")
        .unwrap();
    assert_eq!(session.warnings()[0].code(), 1292);
    assert_eq!(row_text(session.run("SELECT a FROM td")), [["0000-00-00"]]);
    crate::tests_support::assert_err(
        session.run("INSERT INTO td VALUES ('2020-13-45')"),
        1292,
        "Incorrect date value: '2020-13-45' for column 'a' at row 1",
    );

    // The bad-NULL group is the one rule `IGNORE` does not reach through
    // the strict flag: Go promotes a SINGLE-ROW insert to an error in every
    // SQL mode, and `IGNORE` overrides that promotion separately.
    session.run("CREATE TABLE nn (a INT NOT NULL)").unwrap();
    session.run("INSERT IGNORE INTO nn VALUES (NULL)").unwrap();
    assert_eq!(session.warnings()[0].code(), 1048);
    assert_eq!(row_text(session.run("SELECT a FROM nn")), [["0"]]);
    crate::tests_support::assert_err(
        session.run("INSERT INTO nn VALUES (NULL)"),
        1048,
        "Column 'a' cannot be null",
    );
}

/// `UPDATE IGNORE` takes the same value-conversion path as `INSERT IGNORE`:
/// it stores the coerced value and records a warning even under the default
/// strict SQL mode. A plain UPDATE remains an error.
#[test]
fn update_ignore_downgrades_a_value_error_to_a_warning() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE update_ignore (id INT PRIMARY KEY, v VARCHAR(2))")
        .unwrap();
    session
        .run("INSERT INTO update_ignore VALUES (1, 'ok')")
        .unwrap();

    assert_eq!(
        session
            .run("UPDATE IGNORE update_ignore SET v = 'abcd' WHERE id = 1")
            .unwrap(),
        StmtResult::Affected(1)
    );
    assert_eq!(session.warnings().len(), 1);
    assert_eq!(session.warnings()[0].code(), 1406);
    // Go's UPDATE IGNORE keeps the conversion's own text.
    assert_eq!(
        session.warnings()[0].message(),
        "Data Too Long, field len 2, data len 4"
    );
    assert_eq!(
        row_text(session.run("SELECT v FROM update_ignore WHERE id = 1")),
        [["ab"]]
    );
    // The strict point UPDATE fails in its assignment's CAST FUNCTION (Go
    // `buildOrderedList`), which reports the raw conversion text.
    let error = session
        .run("UPDATE update_ignore SET v = 'abcdef' WHERE id = 1")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(
        (error.code, error.message.as_str()),
        (1406, "Data Too Long, field len 2, data len 6")
    );
}

/// A duplicate reached by `UPDATE IGNORE` is a warning and skips only that
/// row. This differs from the value-coercion path above: the stored row must
/// remain unchanged rather than receiving any converted replacement.
#[test]
fn update_ignore_downgrades_a_duplicate_key_to_a_warning() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE update_ignore_key (id INT PRIMARY KEY, u INT UNIQUE)")
        .unwrap();
    session
        .run("INSERT INTO update_ignore_key VALUES (1, 1), (2, 2)")
        .unwrap();

    assert_eq!(
        session
            .run("UPDATE IGNORE update_ignore_key SET u = 2 WHERE id = 1")
            .unwrap(),
        StmtResult::Affected(0)
    );
    assert_eq!(session.warnings().len(), 1);
    assert_eq!(session.warnings()[0].code(), 1062);
    assert_eq!(
        row_text(session.run("SELECT id,u FROM update_ignore_key ORDER BY id")),
        [["1", "1"], ["2", "2"]]
    );
    crate::tests_support::assert_err(
        session.run("UPDATE update_ignore_key SET u = 2 WHERE id = 1"),
        1062,
        "Duplicate entry '2' for key 'update_ignore_key.u'",
    );
}

/// Duplicate detection is ordered with the write stream. Moving the higher
/// key first frees it for the lower row, so this `UPDATE IGNORE` changes both
/// rows without manufacturing a warning from the pre-update table image.
#[test]
fn update_ignore_applies_key_moves_in_order() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE update_ignore_order (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session
        .run("INSERT INTO update_ignore_order VALUES (1, 10), (2, 20)")
        .unwrap();

    assert_eq!(
        session
            .run("UPDATE IGNORE update_ignore_order SET id = id + 1 ORDER BY id DESC")
            .unwrap(),
        StmtResult::Affected(2)
    );
    assert!(session.warnings().is_empty());
    assert_eq!(
        row_text(session.run("SELECT id,v FROM update_ignore_order ORDER BY id")),
        [["2", "10"], ["3", "20"]]
    );
}

/// Go `convertToMysqlBit` returns `ErrDataTooLong` -- NOT the generic
/// "Incorrect bit value" -- when a value does not fit the declared width,
/// after clamping it to `(1<<flen)-1`.
///
/// Captured from TiDB: `INSERT INTO t(a BIT(1)) VALUES (-1)` under the
/// default strict mode is `1406 Data too long for column 'a' at row 1`, and
/// under `sql_mode = ''` the same message is a warning with `a+0 = 1`.
#[test]
fn a_bit_column_reports_an_overflow_as_data_too_long() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a BIT(1))").unwrap();
    match session.run("INSERT INTO t VALUES (-1)") {
        Err(error) => {
            let reported = error.to_mysql_error();
            assert_eq!(reported.code, 1406);
            assert_eq!(reported.message, "Data too long for column 'a' at row 1");
        }
        Ok(other) => panic!("expected a failure, got {other:?}"),
    }
    assert_eq!(row_text(session.run("SELECT a+0 FROM t")).len(), 0);

    session.apply_set("SET sql_mode = ''").unwrap();
    session.run("INSERT INTO t VALUES (-1)").unwrap();
    assert_eq!(session.warnings()[0].code(), 1406);
    assert_eq!(row_text(session.run("SELECT a+0 FROM t")), [["1"]]);
}

/// `VALUES()` nested inside a larger expression. Go handles `*ast.ValuesExpr`
/// in its expression rewriter's `Enter`
/// (`pkg/planner/core/expression_rewriter.go:623`), which is driven by the
/// generic `Node.Accept` walk -- so the nesting depth and the surrounding
/// variant do not matter. A per-variant substitution here reached only
/// `Paren`/`Unary`/`Binary` and left `VALUES()` alive inside every function
/// call, `CASE`, `IN` and `BETWEEN`.
///
/// Captured from a real Go session (mockstore, `gorun`):
///
/// ```text
/// create table od (a int primary key, b int, c varchar(10));
/// insert into od values (1, 10, 'x');
/// insert into od values (1, 20, 'y')
///   on duplicate key update b = ifnull(values(b), 0) + 1;   -- 1|21|x
/// insert into od values (1, 30, 'z')
///   on duplicate key update b = case when values(b) > 5
///                               then values(b) * 2 else b end;   -- 1|60|x
/// insert into od values (1, 7, 'q')
///   on duplicate key update b = values(b) in (7, 8);        -- 1|1|x
/// insert into od values (1, 3, 'w')
///   on duplicate key update c = concat(values(c), '!');     -- 1|1|w!
/// insert into od values (1, 3, 'w')
///   on duplicate key update b = values(b) between 1 and 5;  -- 1|1|w!
/// ```
#[test]
fn on_duplicate_key_update_substitutes_nested_values_references() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE od (a INT PRIMARY KEY, b INT, c VARCHAR(10))")
        .unwrap();
    session.run("INSERT INTO od VALUES (1, 10, 'x')").unwrap();

    let expect = |session: &mut Session, sql: &str, row: [&str; 3]| {
        session.run(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert_eq!(
            row_text(session.run("SELECT a, b, c FROM od")),
            [row.map(str::to_owned)],
            "{sql}"
        );
    };

    // Inside a function call.
    expect(
        &mut session,
        "INSERT INTO od VALUES (1, 20, 'y') ON DUPLICATE KEY UPDATE b = IFNULL(VALUES(b), 0) + 1",
        ["1", "21", "x"],
    );
    // Inside a CASE, twice, in two different clauses.
    expect(
        &mut session,
        "INSERT INTO od VALUES (1, 30, 'z') ON DUPLICATE KEY UPDATE \
         b = CASE WHEN VALUES(b) > 5 THEN VALUES(b) * 2 ELSE b END",
        ["1", "60", "x"],
    );
    // Inside an IN list's left-hand side.
    expect(
        &mut session,
        "INSERT INTO od VALUES (1, 7, 'q') ON DUPLICATE KEY UPDATE b = VALUES(b) IN (7, 8)",
        ["1", "1", "x"],
    );
    // A string function over a string column.
    expect(
        &mut session,
        "INSERT INTO od VALUES (1, 3, 'w') ON DUPLICATE KEY UPDATE c = CONCAT(VALUES(c), '!')",
        ["1", "1", "w!"],
    );
    // Inside a BETWEEN.
    expect(
        &mut session,
        "INSERT INTO od VALUES (1, 3, 'w') ON DUPLICATE KEY UPDATE \
         b = VALUES(b) BETWEEN 1 AND 5",
        ["1", "1", "w!"],
    );

    // Go scopes an unknown column inside VALUES() to the insert's field list:
    // 1054 "Unknown column 'zz' in 'field list'".
    let error = session
        .run("INSERT INTO od VALUES (1, 3, 'w') ON DUPLICATE KEY UPDATE b = ABS(VALUES(zz))")
        .expect_err("zz is not a column")
        .to_mysql_error();
    assert_eq!(error.code, 1054);
    assert_eq!(error.message, "Unknown column 'zz' in 'field list'");
}

/// Go `doDupRowUpdate`'s assignment cast (`pkg/executor/insert.go:495-521`)
/// calls its error handler AFTER `table.CastValue`, so the warnings the cast
/// produced are re-titled over the ALREADY-CAST value:
///
/// ```text
/// _ = errorHandler(sctx, assign, &val, nil)   // val is the cast result
/// ```
///
/// The VALUES-row path calls `InsertValues.handleErr` BEFORE the cast, which
/// is why the same bad text is named `'abc'` there and `'0'` here.
///
/// Captured with `gorunmsg` under `sql_mode = ''`, on a two-row batch so the
/// per-row index is visible:
///
/// ```text
/// insert into o values (1,9),(2,9) on duplicate key update b='abc';
/// show warnings;
///   Warning 1366 Incorrect int value: '0' for column 'b' at row 1
///   Warning 1366 Incorrect int value: '0' for column 'b' at row 2
/// select a,b from o;  -> 1|0; 2|0
/// ```
///
/// This port named the SOURCE text and hardcoded row 1 for every row of the
/// batch.
///
/// NOT FIXED, and pinned nowhere because pinning a wrong answer records it as
/// expected: the STRICT spelling. Go returns `table.CastValue`'s error
/// UNWRAPPED there -- `[types:1292] Truncated incorrect DOUBLE value: 'abc'`,
/// with no column and no row and a different code from the 1366 the insert
/// spelling raises. See `tidb_executor::driver::dml`'s
/// `cast_value_for_assignment` for why.
#[test]
fn an_on_duplicate_assignment_warns_over_the_cast_value_and_its_own_row() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE o (a INT PRIMARY KEY, b INT, d DATETIME)")
        .unwrap();
    session
        .run("INSERT INTO o VALUES (1,1,'2020-01-01'),(2,2,'2020-01-01')")
        .unwrap();
    session.run("SET sql_mode = ''").unwrap();

    session
        .run(
            "INSERT INTO o VALUES (1,9,'2020-01-01'),(2,9,'2020-01-01') \
             ON DUPLICATE KEY UPDATE b = 'abc'",
        )
        .unwrap();
    let warnings: Vec<(u16, String)> = session
        .warnings()
        .iter()
        .map(|warning| (warning.code(), warning.message().to_owned()))
        .collect();
    assert_eq!(
        warnings,
        vec![
            (
                1366,
                "Incorrect int value: '0' for column 'b' at row 1".to_owned()
            ),
            (
                1366,
                "Incorrect int value: '0' for column 'b' at row 2".to_owned()
            ),
        ]
    );
    assert_eq!(
        row_text(session.run("SELECT a, b FROM o ORDER BY a")),
        [["1", "0"], ["2", "0"]]
    );

    // The temporal arm names the zero datetime the failed cast produced, in
    // its own SQL text -- Go's `types.Datum.ToString`.
    session
        .run("INSERT INTO o VALUES (1,9,'2020-01-01') ON DUPLICATE KEY UPDATE d = 'nope'")
        .unwrap();
    let warning = session.warnings().last().cloned().expect("one warning");
    assert_eq!(warning.code(), 1292);
    assert_eq!(
        warning.message(),
        "Incorrect datetime value: '0000-00-00 00:00:00' for column 'd' at row 1"
    );

    // An out-of-range assignment names no value at all, in either spelling.
    session
        .run("INSERT INTO o VALUES (2,9,'2020-01-01') ON DUPLICATE KEY UPDATE b = 99999999999999999999")
        .unwrap();
    let warning = session.warnings().last().cloned().expect("one warning");
    assert_eq!(warning.code(), 1264);
    assert_eq!(
        warning.message(),
        "Out of range value for column 'b' at row 1"
    );
}

/// The 1062 message renders every duplicated key value the way Go's
/// `Datum.ToString` does, including the kinds that are not an integer or a
/// string.
///
/// Go goldens, `pkg/executor/insert_test.go:471,476,481`:
///
/// ```text
/// a DATETIME UNIQUE
///   -> [kv:1062]Duplicate entry '2020-01-01 00:00:00' for key 't.a'
/// PRIMARY KEY (a DATETIME, b INT, c VARCHAR(10)) COLLATE utf8mb4_general_ci
///   -> [kv:1062]Duplicate entry '2020-01-01 00:00:00-1-ASDD' for key 't.PRIMARY'
/// ```
///
/// plus `tests/integrationtest/r/**`, e.g. `Duplicate entry '2020-03-01
/// 00:00:00' for key 't_54271.PRIMARY'`. `Datum::Time`, `Decimal`,
/// `Duration`, `Enum`, `Set`, `Bit`, `Json`, `BinaryLiteral`, `Float32` and
/// `VectorFloat32` all used to reach a Rust `Debug` fallback and print as
/// `Time { .. }`.
#[test]
fn duplicate_entry_renders_every_datum_kind_as_go_does() {
    let mut session = Session::new();
    let duplicate = |session: &mut Session, create: &str, insert: &str, key: &str| {
        session.run(create).unwrap();
        session.run(insert).unwrap();
        // Go renders the duplicate value inside the 1062 message.
        let error = session.run(insert).unwrap_err().to_mysql_error();
        assert_eq!(error.code, 1062, "{}", error.message);
        assert!(
            error
                .message
                .starts_with(&format!("Duplicate entry '{key}' for key ")),
            "{}",
            error.message
        );
    };

    duplicate(
        &mut session,
        "CREATE TABLE dt (a DATETIME, UNIQUE KEY(a))",
        "INSERT INTO dt VALUES ('2020-01-01')",
        "2020-01-01 00:00:00",
    );
    duplicate(
        &mut session,
        "CREATE TABLE dd (a DECIMAL(10,3), UNIQUE KEY(a))",
        "INSERT INTO dd VALUES (1.5)",
        "1.500",
    );
    duplicate(
        &mut session,
        "CREATE TABLE dur (a TIME(2), UNIQUE KEY(a))",
        "INSERT INTO dur VALUES ('01:02:03.45')",
        "01:02:03.45",
    );
    duplicate(
        &mut session,
        "CREATE TABLE de (a ENUM('x','y'), UNIQUE KEY(a))",
        "INSERT INTO de VALUES ('y')",
        "y",
    );
    duplicate(
        &mut session,
        "CREATE TABLE ds (a SET('x','y'), UNIQUE KEY(a))",
        "INSERT INTO ds VALUES ('x,y')",
        "x,y",
    );
    duplicate(
        &mut session,
        "CREATE TABLE dda (a DATE, UNIQUE KEY(a))",
        "INSERT INTO dda VALUES ('2020-02-03')",
        "2020-02-03",
    );
    // These two are read off Go's `Datum.ToString` rather than captured:
    // gorun reports the statement outcome without the message text. A BIT
    // takes `BinaryLiteral.ToString()`, which is `string(b)` -- the raw
    // bytes, so 0x41 prints as `A` and NOT as the `0x41` form this type's
    // Display renders. A FLOAT takes 32-bit formatting.
    duplicate(
        &mut session,
        "CREATE TABLE db8 (a BIT(8), UNIQUE KEY(a))",
        "INSERT INTO db8 VALUES (b'01000001')",
        "A",
    );
    duplicate(
        &mut session,
        "CREATE TABLE df (a FLOAT, UNIQUE KEY(a))",
        "INSERT INTO df VALUES (1.25)",
        "1.25",
    );
    // The composite form: Go joins the key parts with `-`, and each part
    // goes through the same renderer.
    duplicate(
        &mut session,
        "CREATE TABLE dc (a DATETIME, b INT, c VARCHAR(10), PRIMARY KEY (a, b, c))",
        "INSERT INTO dc VALUES ('2020-01-01', 1, 'ASDD')",
        "2020-01-01 00:00:00-1-ASDD",
    );
}

/// Go returns `table.CastValue`'s OWN error for an ASSIGNMENT -- an
/// `ON DUPLICATE KEY UPDATE` one always, an `UPDATE` one for everything
/// except `ErrDataTooLong` and `ErrOverflow` -- where the VALUES row of an
/// `INSERT` gets `completeInsertErr`'s decorated form. The two therefore
/// carry different CODES for the same value, and the assignment names
/// neither the column nor the row.
///
/// Every line below was measured against TiDB with `goerr`, an oracle built
/// from `rust/difftests/gorun` that prints the error code and message:
///
/// ```text
/// set sql_mode='STRICT_TRANS_TABLES';
/// insert into k (id) values (1) on duplicate key update i='abc'
///   [types:1292] Truncated incorrect DOUBLE value: 'abc'
/// insert into k (id) values (1) on duplicate key update dc='12abc'
///   [types:1292] Truncated incorrect decimal(4,1) value: '12abc'
/// insert into k (id) values (1) on duplicate key update v='abcdefg'
///   [types:1406] Data Too Long, field len 3, data len 7
/// insert into k (id) values (1) on duplicate key update e='zz'
///   [types:1265] Data truncated for column '%s' at row %d
/// update k set v='abcdefg'
///   [types:1406] Data too long for column 'v' at row 1
/// ```
///
/// The `'%s'` is TiDB's, not a formatting slip here: a failed ENUM/SET cast
/// is the one bare `ErrTruncated` that `castColumnValue` does NOT re-title,
/// so a caller that returns it unformatted prints its template.
#[test]
fn an_assignment_cast_reports_cast_values_own_error() {
    let mut session = Session::new();
    session.run("SET sql_mode='STRICT_TRANS_TABLES'").unwrap();
    session
        .run(
            "CREATE TABLE k (id INT PRIMARY KEY, i INT, u INT UNSIGNED, f FLOAT, d DOUBLE, \
             dc DECIMAL(4,1), v VARCHAR(3), c CHAR(3), dt DATE, tm DATETIME, du TIME, \
             y YEAR, e ENUM('x','y'), s SET('x','y'))",
        )
        .unwrap();
    session.run("INSERT INTO k (id) VALUES (1)").unwrap();

    // (column, written value, code, message) -- identical for the ODKU and
    // the UPDATE spelling except where noted below.
    let raw: [(&str, &str, u16, &str); 13] = [
        (
            "i",
            "'abc'",
            1292,
            "Truncated incorrect DOUBLE value: 'abc'",
        ),
        (
            "i",
            "'12abc'",
            1292,
            "Truncated incorrect DOUBLE value: '12abc'",
        ),
        (
            "u",
            "'abc'",
            1292,
            "Truncated incorrect DOUBLE value: 'abc'",
        ),
        (
            "f",
            "'abc'",
            1292,
            "Truncated incorrect DOUBLE value: 'abc'",
        ),
        (
            "d",
            "'abc'",
            1292,
            "Truncated incorrect DOUBLE value: 'abc'",
        ),
        (
            "dc",
            "'abc'",
            1292,
            "Truncated incorrect DECIMAL value: 'abc'",
        ),
        (
            "dc",
            "'12abc'",
            1292,
            "Truncated incorrect decimal(4,1) value: '12abc'",
        ),
        ("dt", "'notadate'", 1292, "Incorrect date value: 'notadate'"),
        (
            "tm",
            "'notadate'",
            1292,
            "Incorrect datetime value: 'notadate'",
        ),
        (
            "du",
            "'notatime'",
            1292,
            "Truncated incorrect time value: 'notatime'",
        ),
        (
            "y",
            "'abc'",
            1292,
            "Truncated incorrect DOUBLE value: 'abc'",
        ),
        (
            "e",
            "'zz'",
            1265,
            "Data truncated for column '%s' at row %d",
        ),
        (
            "s",
            "'zz'",
            1265,
            "Data truncated for column '%s' at row %d",
        ),
    ];
    for (column, value, code, message) in raw {
        for sql in [
            format!("INSERT INTO k (id) VALUES (1) ON DUPLICATE KEY UPDATE {column}={value}"),
            format!("UPDATE k SET {column}={value}"),
        ] {
            let error = session.run(&sql).unwrap_err().to_mysql_error();
            assert_eq!(error.code, code, "{sql}");
            assert_eq!(error.message, message, "{sql}");
        }
    }

    // `ErrDataTooLong` is the arm the two spellings DISAGREE on: Go's
    // `handleUpdateError` re-titles it for an UPDATE and `doDupRowUpdate`
    // does not.
    for column in ["v", "c"] {
        let error = session
            .run(&format!(
                "INSERT INTO k (id) VALUES (1) ON DUPLICATE KEY UPDATE {column}='abcdefg'"
            ))
            .unwrap_err()
            .to_mysql_error();
        assert_eq!(error.code, 1406);
        assert_eq!(error.message, "Data Too Long, field len 3, data len 7");

        let error = session
            .run(&format!("UPDATE k SET {column}='abcdefg'"))
            .unwrap_err()
            .to_mysql_error();
        assert_eq!(error.code, 1406);
        assert_eq!(
            error.message,
            format!("Data too long for column '{column}' at row 1")
        );
    }

    // NON-STRICT is the same fork over the same naming, because Go builds
    // the error object first and only then lets the mode decide whether it
    // is fatal. Measured:
    //
    //   set sql_mode='';
    //   update u3 set i='abc'
    //     Warning 1292 Truncated incorrect DOUBLE value: 'abc'
    //   insert into u3 (id) values (1) on duplicate key update i='abc'
    //     Warning 1366 Incorrect int value: '0' for column 'i' at row 1
    //
    // -- the ODKU one names the CAST value (`'0'`), which is Go's
    // `errorHandler` running `completeInsertErr` over the already-cast datum.
    session.run("SET sql_mode=''").unwrap();
    session.run("UPDATE k SET i='abc'").unwrap();
    assert_eq!(
        session
            .warnings()
            .iter()
            .map(|w| (w.code(), w.message().to_owned()))
            .collect::<Vec<_>>(),
        [(1292, "Truncated incorrect DOUBLE value: 'abc'".to_owned())]
    );
    session
        .run("INSERT INTO k (id) VALUES (1) ON DUPLICATE KEY UPDATE i='abc'")
        .unwrap();
    assert_eq!(
        session
            .warnings()
            .iter()
            .map(|w| (w.code(), w.message().to_owned()))
            .collect::<Vec<_>>(),
        [(
            1366,
            "Incorrect int value: '0' for column 'i' at row 1".to_owned()
        )]
    );
    session.run("SET sql_mode='STRICT_TRANS_TABLES'").unwrap();

    // The CONTROL: the same values written as an INSERT row keep Go's
    // decorated `completeInsertErr` form, which this change does not touch.
    let error = session
        .run("INSERT INTO k (id, i) VALUES (2, 'abc')")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1366);
    assert_eq!(
        error.message,
        "Incorrect int value: 'abc' for column 'i' at row 1"
    );
}

/// Go's point UPDATE (`tryUpdatePointPlan` -> `buildOrderedList`) wraps each
/// assignment in a CAST FUNCTION to the target column, folded once at plan
/// time; an unsigned numeric target keeps `table.CastValue` alone. Captured
/// live against the Go server (strict mode unless noted):
///
/// ```text
/// update pu set v='abc' where id=1             1292 Truncated incorrect INTEGER value: 'abc'
/// update pu set d='abc' where id=1             1292 Truncated incorrect DECIMAL value: 'abc'
/// update pu set f='abc' where id=1             1292 Truncated incorrect DOUBLE value: 'abc'
/// update pu set u=-1 where id=1                1264 Out of range value for column 'u' at row 1
/// update pu set dt='abc' where id=1            1292 Incorrect datetime value: 'abc'
/// update pu set s='abcdefg' where id=1         1406 Data Too Long, field len 4, data len 7
/// update pu set v='abc' where id in (1,2)      1292 Truncated incorrect INTEGER value: 'abc'
/// insert into pu(id, dt) values (9, cast('abc' as datetime))
///                                              1292 Incorrect datetime value: 'abc'
/// sql_mode='': update pu set v='abc' where id in (1,2,3)
///                                              one warning, INTEGER
/// sql_mode='': update pu set v='abc' where id > 0
///                                              three warnings, DOUBLE
/// ```
#[test]
fn a_point_update_casts_its_assignment_like_gos_fast_plan() {
    let mut session = Session::new();
    session.run("SET sql_mode='STRICT_TRANS_TABLES'").unwrap();
    session
        .run(
            "CREATE TABLE pu (id INT PRIMARY KEY, v INT, u INT UNSIGNED, d DECIMAL(5,2), \
             s VARCHAR(4), dt DATETIME, f DOUBLE)",
        )
        .unwrap();
    session
        .run(
            "INSERT INTO pu VALUES (1,1,1,1,'x','2020-01-01',1), (2,2,2,2,'y','2020-01-01',2), \
             (3,3,3,3,'z','2020-01-01',3)",
        )
        .unwrap();
    for (sql, code, message) in [
        (
            "UPDATE pu SET v='abc' WHERE id=1",
            1292,
            "Truncated incorrect INTEGER value: 'abc'",
        ),
        (
            "UPDATE pu SET d='abc' WHERE id=1",
            1292,
            "Truncated incorrect DECIMAL value: 'abc'",
        ),
        (
            "UPDATE pu SET f='abc' WHERE id=1",
            1292,
            "Truncated incorrect DOUBLE value: 'abc'",
        ),
        (
            "UPDATE pu SET u=-1 WHERE id=1",
            1264,
            "Out of range value for column 'u' at row 1",
        ),
        (
            "UPDATE pu SET dt='abc' WHERE id=1",
            1292,
            "Incorrect datetime value: 'abc'",
        ),
        (
            "UPDATE pu SET s='abcdefg' WHERE id=1",
            1406,
            "Data Too Long, field len 4, data len 7",
        ),
        (
            "UPDATE pu SET v='abc' WHERE id IN (1,2)",
            1292,
            "Truncated incorrect INTEGER value: 'abc'",
        ),
        // The time cast's own failure is `handleInvalidTimeError`'s
        // truncate-group error in any strict write.
        (
            "INSERT INTO pu (id, dt) VALUES (9, CAST('abc' AS DATETIME))",
            1292,
            "Incorrect datetime value: 'abc'",
        ),
    ] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(
            (error.code, error.message.as_str()),
            (code, message),
            "{sql}"
        );
    }

    let warnings = |session: &Session| {
        session
            .warnings()
            .iter()
            .map(|w| (w.code(), w.message().to_owned()))
            .collect::<Vec<_>>()
    };
    session.run("SET sql_mode=''").unwrap();
    session
        .run("UPDATE pu SET v='abc' WHERE id IN (1,2,3)")
        .unwrap();
    assert_eq!(
        warnings(&session),
        [(1292, "Truncated incorrect INTEGER value: 'abc'".to_owned())]
    );
    session.run("UPDATE pu SET v='abc' WHERE id > 0").unwrap();
    assert_eq!(
        warnings(&session),
        vec![(1292, "Truncated incorrect DOUBLE value: 'abc'".to_owned()); 3]
    );
}

/// Go `rewriteExprNode` ends with `CheckArgsNotMultiColumnRow`, and the
/// operator steps (`binaryOpToExpression`, `unaryOpToExpression`, ...) check
/// their operands, so a row -- a scalar subquery selecting several columns,
/// with or without a row, or a row constructor -- where one value belongs is
/// 1241 "Operand should contain 1 column(s)". Captured live against the Go
/// server for every statement below; a row comparison still compares.
#[test]
fn a_row_where_one_value_belongs_is_operand_columns() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE rc (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session.run("INSERT INTO rc VALUES (1,1), (2,2)").unwrap();
    for sql in [
        "UPDATE rc SET v=(SELECT 1,2) WHERE id=1",
        "UPDATE rc SET v=(SELECT 1,2) WHERE v>0",
        "UPDATE rc SET v=(SELECT 1,2 FROM dual WHERE 1=0) WHERE id=1",
        "UPDATE rc SET v=(SELECT 1,2)+1 WHERE id=1",
        "UPDATE rc SET v=(1,2) WHERE id=1",
        "INSERT INTO rc VALUES (3,(SELECT 1,2))",
        "INSERT INTO rc VALUES (4,4) ON DUPLICATE KEY UPDATE v=(SELECT 1,2)",
        "SELECT -(SELECT 1,2)",
        "SELECT (SELECT 1,2) IS NULL",
    ] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(
            (error.code, error.message.as_str()),
            (1241, "Operand should contain 1 column(s)"),
            "{sql}"
        );
    }
    assert_eq!(
        row_text(session.run("SELECT (SELECT 1,2) = (1,2), (1,2) = (SELECT 1,3)")),
        [["1", "0"]]
    );
    assert_eq!(
        row_text(session.run("SELECT v FROM rc ORDER BY id")),
        [["1"], ["2"]]
    );
}

/// `EXPLAIN ANALYZE` of a write runs the write's executor through `Close`
/// (`UpdateExec.setMessage`) and `AddAffectedRows`, so the result set's
/// terminal OK packet carries the UPDATE's "Rows matched" text and the
/// affected rows, and `ROW_COUNT()` reads them; the statement's IGNORE
/// applies (`ResetContextOfStmt` unwraps the EXPLAIN). Captured live against
/// the Go server (OK packet read with CLIENT_DEPRECATE_EOF).
#[test]
fn explain_analyze_of_a_write_reports_its_message_and_affected_rows() {
    let mut session = Session::new();
    session.run("SET sql_mode='STRICT_TRANS_TABLES'").unwrap();
    session
        .run("CREATE TABLE ea (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session
        .run("INSERT INTO ea VALUES (1,1), (2,2), (3,3)")
        .unwrap();
    let row_count = |session: &mut Session| row_text(session.run("SELECT ROW_COUNT()"));

    session
        .run("EXPLAIN ANALYZE UPDATE ea SET v=v+1 WHERE v>0")
        .unwrap();
    assert_eq!(
        session.statement_message(),
        "Rows matched: 3  Changed: 3  Warnings: 0"
    );
    assert_eq!(session.statement_affected_rows(), 3);
    assert_eq!(row_count(&mut session), [["3"]]);

    session
        .run("EXPLAIN ANALYZE UPDATE ea SET v=v WHERE id IN (1,2)")
        .unwrap();
    assert_eq!(
        session.statement_message(),
        "Rows matched: 2  Changed: 0  Warnings: 0"
    );
    assert_eq!(session.statement_affected_rows(), 0);

    session
        .run("EXPLAIN ANALYZE UPDATE IGNORE ea SET v='abc' WHERE id=3")
        .unwrap();
    assert_eq!(
        session.statement_message(),
        "Rows matched: 1  Changed: 1  Warnings: 1"
    );
    assert_eq!(session.statement_affected_rows(), 1);

    session
        .run("EXPLAIN ANALYZE DELETE FROM ea WHERE id=3")
        .unwrap();
    assert_eq!(session.statement_message(), "");
    assert_eq!(session.statement_affected_rows(), 1);
    assert_eq!(row_count(&mut session), [["1"]]);

    session.run("EXPLAIN ANALYZE SELECT * FROM ea").unwrap();
    assert_eq!(session.statement_affected_rows(), 0);
    assert_eq!(row_count(&mut session), [["-1"]]);
}

/// Containment until the complete Go import controller and task owner exist.
/// Go supports these statements; a private INSERT loop must not execute them.
#[test]
fn import_into_refusal_preserves_file_targets_and_options() {
    struct RemoveFile(std::path::PathBuf);
    impl Drop for RemoveFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    let file = RemoveFile(std::env::temp_dir().join(format!(
        "tidb-import-refusal-{}-{}.csv",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )));
    std::fs::write(&file.0, "1,alpha\n2,beta\n").unwrap();
    let path = file.0.display();
    for sql in [
        format!("IMPORT INTO t (id, v) FROM '{path}' WITH skip_rows=1"),
        format!("IMPORT INTO t (id, v) FROM '{path}' WITH detached"),
        format!("IMPORT INTO t (id, v) SET v=CONCAT(v, 'x') FROM '{path}'"),
        format!("IMPORT INTO t (id, @value) SET v=@value FROM '{path}'"),
        format!("IMPORT INTO t (id, v) FROM '{path}'"),
        format!("IMPORT INTO t FROM '{path}.missing'"),
    ] {
        tidb_parser::parse(&sql).expect("containment must exercise parsed IMPORT INTO");
        for populated in [false, true] {
            let mut session = Session::new();
            session
                .run("CREATE TABLE t (id BIGINT PRIMARY KEY, v VARCHAR(20))")
                .unwrap();
            if populated {
                session.run("INSERT INTO t VALUES (9, 'retained')").unwrap();
            }
            let rows = row_text(session.run("SELECT * FROM t ORDER BY id"));
            let schema = row_text(session.run("SHOW CREATE TABLE t"));
            let result = session.run(&sql);
            assert_eq!(
                row_text(session.run("SELECT * FROM t ORDER BY id")),
                rows,
                "{sql}"
            );
            assert_eq!(
                row_text(session.run("SHOW CREATE TABLE t")),
                schema,
                "{sql}"
            );
            let error = result.expect_err("partial import execution must be withdrawn");
            // Without a TiKV store to ingest into, the import stops after
            // reading the file list, before any job is created.
            let expected = if sql.contains("SET v=CONCAT(v") {
                "COLUMN reference is not supported in IMPORT INTO column assignment, index 0"
            } else if sql.contains(".missing") {
                "the file suffix is not supported when import from server disk"
            } else {
                "IMPORT INTO needs a TiKV store, and this instance has none"
            };
            assert!(error.to_string().contains(expected), "{sql}: {error}");
            session.run("INSERT INTO t VALUES (3, 'ordinary')").unwrap();
            assert_eq!(
                row_text(session.run("SELECT v FROM t WHERE id=3")),
                [["ordinary"]]
            );
        }
    }
}

#[test]
fn import_into_refusal_preserves_select_targets_and_transaction() {
    for sql in [
        "IMPORT INTO t FROM SELECT id, v FROM source",
        "IMPORT INTO t (id, v) FROM (SELECT id, v FROM source)",
        "IMPORT INTO t (id, v) FROM SELECT id + 10, v FROM source",
    ] {
        tidb_parser::parse(sql).expect("containment must exercise parsed IMPORT INTO SELECT");
        let mut session = Session::new();
        session
            .run("CREATE TABLE t (id BIGINT PRIMARY KEY, v VARCHAR(20))")
            .unwrap();
        session
            .run("CREATE TABLE source (id BIGINT PRIMARY KEY, v VARCHAR(20))")
            .unwrap();
        session
            .run("INSERT INTO source VALUES (1, 'alpha'), (2, 'beta')")
            .unwrap();
        let schema = row_text(session.run("SHOW CREATE TABLE t"));
        let result = session.run(sql);
        assert!(row_text(session.run("SELECT * FROM t")).is_empty(), "{sql}");
        assert_eq!(row_text(session.run("SHOW CREATE TABLE t")), schema);
        // Go `importFromSelect` ingests through a local backend into TiKV;
        // without one the import stops before reading the SELECT. Go's
        // NextGen kernel runs the SELECT on a DXF worker, and only for
        // materialized view maintenance (`prepareQuery`).
        let message = result
            .expect_err("private INSERT SELECT rewrite must be withdrawn")
            .to_string();
        assert!(
            message.contains(if tidb_config_kerneltype::is_next_gen() {
                "IMPORT INTO FROM SELECT outside materialized view maintenance"
            } else {
                "IMPORT INTO needs a TiKV store, and this instance has none"
            }),
            "{message}"
        );
        assert_eq!(
            row_text(session.run("SELECT * FROM source ORDER BY id")),
            [["1", "alpha"], ["2", "beta"]]
        );

        session.run("BEGIN").unwrap();
        session
            .run("INSERT INTO source VALUES (3, 'pending')")
            .unwrap();
        // Go `validateStatementInTxn`.
        assert_eq!(
            session.run(sql).expect_err("IMPORT INTO in a transaction").to_string(),
            "cannot run IMPORT INTO in explicit transaction",
            "{sql}"
        );
        session.run("ROLLBACK").unwrap();
        assert_eq!(
            row_text(session.run("SELECT * FROM source ORDER BY id")),
            [["1", "alpha"], ["2", "beta"]]
        );
        assert!(row_text(session.run("SELECT * FROM t")).is_empty());
    }
}

/// Go `TestImportIntoCollAssignmentChecker`, exercised through dispatch.
#[test]
fn test_import_into_coll_assignment_checker() {
    let mut session = Session::new();
    session.run("create table import_assignment (a int)").unwrap();
    let error = session.run("import into import_assignment set a=noexist() from '/file.csv'")
        .unwrap_err().to_mysql_error();
    assert_eq!(error.message, "FUNCTION noexist is not supported in IMPORT INTO column assignment, index 0");
    assert!(row_text(session.run("select * from import_assignment")).is_empty());
}

/// Go `TestImportIntoBuildPlan`: SELECT width is checked during planning.
#[test]
fn test_import_into_build_plan() {
    let mut session = Session::new();
    session.run("create table t1 (a int, b int, c datetime on update CURRENT_TIMESTAMP)").unwrap();
    session.run("create table t2 (a int, b int, c datetime on update CURRENT_TIMESTAMP)").unwrap();
    for sql in [
        "IMPORT INTO t1 FROM select a from t2",
        "IMPORT INTO t1(a) FROM select * from t2",
    ] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(error.code, 1136, "{sql}: {error:?}");
        assert_eq!(error.message, "Column count doesn't match value count at row 1");
    }
}

/// Go `buildImportInto`'s source URL checks: `url.Parse` errors become
/// `ErrLoadDataInvalidURI` (with the quoted URL's credentials redacted),
/// and SEM v1 refuses a server-disk source before any option is checked.
#[test]
fn import_into_source_url_is_checked_like_go() {
    let mut session = Session::new();
    session.run("create table t (a int)").unwrap();
    session.run("set global tidb_cloud_storage_allowed_endpoints='*'").unwrap();
    let error = session.run("IMPORT INTO t FROM '1invalid:'").unwrap_err().to_mysql_error();
    assert_eq!(error.code, 8158);
    assert!(
        error.message.starts_with(
            r#"The URI of data source is invalid. Reason: invalid storage URL. Please provide a valid URI"#
        ),
        "{}",
        error.message
    );
    let error = session
        .run("IMPORT INTO t FROM 's3://bad bucket/a.csv?access-key=AKSECRET&secret-access-key=SKSECRET'")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 8158);
    assert!(error.message.contains("Reason: invalid storage URL. "), "{}", error.message);
    assert!(!error.message.contains("AKSECRET") && !error.message.contains("SKSECRET"));

    tidb_sem::enable();
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            tidb_sem::disable();
        }
    }
    let _reset = Reset;
    for source in ["/tmp/a.csv", "local:///tmp/a.csv", "FILE:///tmp/a.csv", "a.csv"] {
        let error = session
            .run(&format!("IMPORT INTO t FROM '{source}' WITH thread=1"))
            .unwrap_err()
            .to_mysql_error();
        assert_eq!(error.code, 8132, "{source}");
        assert_eq!(
            error.message,
            "Feature 'IMPORT INTO from server disk' is not supported when security enhanced mode is enabled"
        );
    }
    // SEM v1 lets a remote source through to the data store, which this
    // endpoint refuses; Go's NextGen refuses the local sort first.
    let error = session
        .run("IMPORT INTO t FROM 's3://bucket/a.csv?endpoint=http://127.0.0.1:1&access-key=a&secret-access-key=b'")
        .unwrap_err()
        .to_mysql_error();
    if tidb_config_kerneltype::is_next_gen() {
        assert_eq!(
            (error.code, error.message.as_str()),
            (8132, "Feature 'IMPORT INTO with local sort' is not supported when security enhanced mode is enabled")
        );
    } else {
        assert_ne!(error.code, 8132, "{}", error.message);
    }
}

/// Go testkit `zzprobe/e05.TestImportIntoPlannerHandoff`, captured with
/// `go test --tags=intest -p 6 ./zzprobe/e05 -run '^TestImportIntoPlannerHandoff$'`.
#[test]
fn test_import_into_planner_handoff() {
    let mut session = Session::new();
    session.run("create table normal (a int, b int as (a+1))").unwrap();
    session.run("create temporary table temporary_target (a int)").unwrap();
    session.run("create table cached_target (a int)").unwrap();
    session.run("alter table cached_target cache").unwrap();
    for line in include_str!("../../../tidb-planner/testdata/import_into_handoff_go.txt").lines() {
        let (sql, expected) = line.split_once('\t').unwrap();
        let error = session.run(sql).unwrap_err().to_mysql_error();
        let message = expected.strip_prefix("[planner:1136]").unwrap_or(expected);
        assert_eq!(error.message, message, "{sql}");
    }
}

/// Go `buildJoin`'s ON clause is rewritten over the join itself
/// (`b.rewrite(ctx, joinNode.On.Expr, joinPlan, ...)`): an uncorrelated
/// scalar or EXISTS subquery is evaluated into a constant, for SELECT and for
/// multi-table UPDATE/DELETE, while an IN subquery, which would replace the
/// join with a semi-join, is refused (Go testkit probe on master).
#[test]
fn a_join_on_clause_evaluates_uncorrelated_subqueries_like_go() {
    let mut session = Session::new();
    for sql in [
        "create table t1 (a int, b int)",
        "create table t2 (a int, b int)",
        "insert into t1 values (1,1),(2,2)",
        "insert into t2 values (1,1),(3,3)",
    ] {
        session.run(sql).unwrap();
    }
    let rows = |session: &mut Session, sql: &str| -> Vec<String> {
        row_text(session.run(sql)).into_iter().map(|row| row.join(" ")).collect()
    };
    let refused = |session: &mut Session, sql: &str| -> String {
        session.run(sql).err().map(|error| error.to_mysql_error().message).unwrap_or_default()
    };
    assert!(rows(&mut session, "select * from t1 join t2 on t1.a = (select max(a) from t2) order by 1,2,3,4").is_empty());
    assert_eq!(
        rows(&mut session, "select * from t1 left join t2 on t1.a = t2.a and exists (select 1 from t2 where t2.a = 3) order by 1,2,3,4"),
        ["1 1 1 1", "2 2 NULL NULL"]
    );
    assert_eq!(
        rows(&mut session, "select * from t1 left join t2 on t1.a = t2.a and t2.b = (select min(b) from t1) order by 1,2,3,4"),
        ["1 1 1 1", "2 2 NULL NULL"]
    );
    assert!(rows(&mut session, "select * from t1 join t2 on t1.a = t2.a and t1.b > (select count(*) from t2) order by 1,2,3,4").is_empty());
    for sql in [
        "select * from t1 join t2 on t1.a in (select a from t2) order by 1,2,3,4",
        "select * from t1 right join t2 on t2.a in (select a from t1) order by 1,2,3,4",
    ] {
        assert_eq!(refused(&mut session, sql), "ON condition doesn't support subqueries yet", "{sql}");
    }
    session.run("update t1 join t2 on t1.a = (select max(a) from t2) set t1.b = 9").unwrap();
    assert_eq!(rows(&mut session, "select * from t1 order by 1"), ["1 1", "2 2"]);
    session.run("delete t1 from t1 join t2 on t1.a = (select min(a) from t2)").unwrap();
    assert_eq!(rows(&mut session, "select * from t1 order by 1"), ["2 2"]);
}

/// Go `innerWorker.constructLookupContent` (`executor/issues`): an outer key
/// whose conversion to the inner key's type is an invalid datetime
/// (`ErrWrongValue`, here YEAR -> DATETIME '2000-00-00' -> TIMESTAMP) looks
/// nothing up instead of failing the join.
#[test]
fn index_join_ignores_outer_rows_with_an_invalid_datetime_key_like_go() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (a timestamp NULL DEFAULT NULL, b year(4) DEFAULT NULL, KEY a (a), KEY b (b))")
        .unwrap();
    session
        .run("insert into t1 values('2002-10-03 04:28:53',2000), ('2002-10-03 04:28:53',2002), (NULL, 2002)")
        .unwrap();
    let (_, rows) = query_text(
        &mut session,
        "select /*+ inl_join (x,y) */ * from t1 x cross join t1 y on x.a=y.b",
    );
    assert!(rows.is_empty(), "{rows:?}");
}

/// Go `explain_generate_column_substitute`: `GcSubstituter` replaces `a+1`
/// with the virtual generated column `c`, and the read is an IndexReader on
/// `idx_c` whose output is `c`.
#[test]
fn a_substituted_generated_column_reads_from_its_index_like_go() {
    let mut session = Session::new();
    for sql in [
        "create table t(a int, b real, c bigint as ((a+1)) virtual, e real as ((b+a)))",
        "insert into t values (1, 2.0, default, default), (2, 2.1, default, default), (5, 3.0, default, default), (5, -1.0, default, default), (0, 0.0, default, default), (-1, -2.0, default, default), (0, 0, default, default)",
        "alter table t add index idx_c(c)",
        "alter table t add index idx_e(e)",
        "set @@sql_mode=''",
    ] {
        session.run(sql).unwrap();
    }
    let (_, rows) = query_text(&mut session, "select a+1 from t where a+1=3");
    assert_eq!(rows, [["3"]]);
    let (_, rows) = query_text(&mut session, "select c from t where a+1=3");
    assert_eq!(rows, [["3"]]);
    let (_, rows) = query_text(&mut session, "select b+a from t where b+a=3");
    assert_eq!(rows, [["3"]]);
    let (_, rows) = query_text(&mut session, "select a+1 from t order by a+1");
    assert_eq!(rows, [["0"], ["1"], ["1"], ["2"], ["3"], ["6"], ["6"]]);
    // The same reads through expression indexes (hidden virtual columns).
    for sql in [
        "alter table t drop index idx_c",
        "alter table t drop index idx_e",
        "alter table t add index expr_idx_c((a+1))",
        "alter table t add index expr_idx_e((b+a))",
    ] {
        session.run(sql).unwrap();
    }
    let (_, rows) = query_text(&mut session, "select a+1 from t where a+1=3");
    assert_eq!(rows, [["3"]]);
    let (_, rows) = query_text(&mut session, "select c from t where a+1=3");
    assert_eq!(rows, [["3"]]);
    let (_, rows) = query_text(&mut session, "select b+a from t where b+a=3");
    assert_eq!(rows, [["3"]]);
    let (_, rows) = query_text(&mut session, "select a+1 from t order by a+1");
    assert_eq!(rows, [["0"], ["1"], ["1"], ["2"], ["3"], ["6"], ["6"]]);
}

/// Go e5c382810a7 (`executor/partition/dirty_point_get`): a single-point read
/// of a dirty partitioned table plans a Point_Get, which reads the
/// transaction's own writes and supplies the physical partition ID a lock or
/// union scan needs.
#[test]
fn a_dirty_partitioned_point_read_plans_a_point_get_like_go() {
    let mut session = Session::new();
    for sql in [
        "set tidb_partition_prune_mode = 'dynamic'",
        "create table p(a int primary key clustered, b int) partition by hash(a) partitions 4",
        "create table t(a int primary key clustered)",
        "insert into p values (1, 10), (2, 20)",
        "insert into t values (2)",
        "begin pessimistic",
        "update p set b = 11 where a = 1",
    ] {
        session.run(sql).unwrap();
    }
    let plan_ops = |session: &mut Session, sql: &str| {
        let (_, rows) = query_text(session, &format!("explain format = 'brief' {sql}"));
        rows.iter().map(|row| row[0].trim_start_matches(['└', '├', '─', '│', ' ']).to_owned()).collect::<Vec<_>>()
    };
    let sql = "select * from p where a = 1 order by b";
    assert_eq!(plan_ops(&mut session, sql), ["Sort", "Projection", "Point_Get"]);
    assert_eq!(query_text(&mut session, sql).1, [["1", "11"]]);
    let sql = "select /*+ hash_join(p, t) */ p.* from p join t on p.a = t.a where p.a = 2 for update";
    assert!(plan_ops(&mut session, sql).iter().any(|op| op == "Point_Get"), "{:?}", plan_ops(&mut session, sql));
    assert_eq!(query_text(&mut session, sql).1, [["2", "20"]]);
    session.run("rollback").unwrap();
}
