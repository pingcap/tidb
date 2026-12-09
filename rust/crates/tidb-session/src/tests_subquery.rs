use crate::tests_support::*;
use crate::*;

/// A CORRELATED scalar subquery in the SELECT list: an Apply above the
/// filter, one inner run per outer row.
///
/// Every assertion is a capture of real TiDB on the same schema
/// (`testkit.CreateMockStore`, `pkg/executor`).
#[test]
fn correlated_subquery_in_select_list() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (id INT, name VARCHAR(20))")
        .unwrap();
    session
        .run("CREATE TABLE t2 (id INT, t1_id INT, v INT)")
        .unwrap();
    session
        .run("INSERT INTO t1 VALUES (1,'a'),(2,'b'),(3,'c')")
        .unwrap();
    session
        .run("INSERT INTO t2 VALUES (10,1,100),(11,1,200),(12,2,300)")
        .unwrap();

    // COUNT answers 0 for the outer row with no match -- the inner
    // aggregate over an empty group, NOT the "no rows" NULL.
    assert_eq!(
        row_text(session.run(
            "SELECT id, (SELECT COUNT(*) FROM t2 WHERE t2.t1_id = t1.id) FROM t1 ORDER BY id"
        )),
        vec![
            vec!["1".to_owned(), "2".to_owned()],
            vec!["2".to_owned(), "1".to_owned()],
            vec!["3".to_owned(), "0".to_owned()],
        ]
    );

    // MAX over an empty group is NULL, so the unmatched outer row is NULL.
    assert_eq!(
        row_text(
            session.run(
                "SELECT id, (SELECT MAX(v) FROM t2 WHERE t2.t1_id = t1.id) FROM t1 ORDER BY id"
            )
        ),
        vec![
            vec!["1".to_owned(), "200".to_owned()],
            vec!["2".to_owned(), "300".to_owned()],
            vec!["3".to_owned(), "NULL".to_owned()],
        ]
    );

    // ORDER BY the subquery's alias sorts on the Apply's column, and NULL
    // sorts first ascending.
    assert_eq!(
        row_text(session.run(
            "SELECT id, (SELECT SUM(v) FROM t2 WHERE t2.t1_id = t1.id) AS s FROM t1 ORDER BY s"
        )),
        vec![
            vec!["3".to_owned(), "NULL".to_owned()],
            vec!["1".to_owned(), "300".to_owned()],
            vec!["2".to_owned(), "300".to_owned()],
        ]
    );

    // Go's max-one-row check: 1242, raised per outer row.
    assert_eq!(
        crate::tests_support::err_code(
            session.run("SELECT id, (SELECT v FROM t2 WHERE t2.t1_id = t1.id) FROM t1 ORDER BY id")
        ),
        1242
    );

    // An UNcorrelated subquery beside a correlated one still folds to a
    // constant, so both fields answer in the same row.
    assert_eq!(
        row_text(session.run(
            "SELECT id, (SELECT COUNT(*) FROM t2) AS u, \
                 (SELECT COUNT(*) FROM t2 WHERE t2.t1_id = t1.id) AS c FROM t1 ORDER BY id"
        )),
        vec![
            vec!["1".to_owned(), "3".to_owned(), "2".to_owned()],
            vec!["2".to_owned(), "3".to_owned(), "1".to_owned()],
            vec!["3".to_owned(), "3".to_owned(), "0".to_owned()],
        ]
    );

    // Inside an expression: the Apply column is an ordinary operand.
    assert_eq!(
        row_text(session.run(
            "SELECT id, (SELECT COUNT(*) FROM t2 WHERE t2.t1_id = t1.id) + 1 FROM t1 ORDER BY id"
        )),
        vec![
            vec!["1".to_owned(), "3".to_owned()],
            vec!["2".to_owned(), "2".to_owned()],
            vec!["3".to_owned(), "1".to_owned()],
        ]
    );
    // NULL + 1 is NULL, so the unmatched row stays NULL through the
    // arithmetic.
    assert_eq!(
        row_text(session.run(
            "SELECT id, (SELECT MAX(v) FROM t2 WHERE t2.t1_id = t1.id) + 1 FROM t1 ORDER BY id"
        )),
        vec![
            vec!["1".to_owned(), "201".to_owned()],
            vec!["2".to_owned(), "301".to_owned()],
            vec!["3".to_owned(), "NULL".to_owned()],
        ]
    );

    // The outer column the inner query reads need not be the projected
    // one, and ORDER BY over it is unaffected.
    assert_eq!(
        row_text(session.run(
            "SELECT name, (SELECT COUNT(*) FROM t2 WHERE t2.t1_id = t1.id) FROM t1 \
                 ORDER BY name"
        )),
        vec![
            vec!["a".to_owned(), "2".to_owned()],
            vec!["b".to_owned(), "1".to_owned()],
            vec!["c".to_owned(), "0".to_owned()],
        ]
    );
}

/// The CORRELATED semi-join shapes: `[NOT] IN` and `<op> ANY|ALL` over a
/// subquery that reads the outer row.
///
/// Every assertion is a capture of real TiDB on this schema
/// (`testkit.CreateMockStore`, `pkg/executor`). The rows are chosen for
/// the three traps: an inner set holding NULL (id 2), an EMPTY inner set
/// (id 4), and a NULL left operand (id 4 again).
#[test]
fn correlated_semi_join_subqueries() {
    let mut session = semi_join_session();

    // IN: matched is 1; an unmatched left operand against a set holding
    // NULL is NULL, not 0; an EMPTY set is 0 even for a NULL operand.
    assert_eq!(
        row_text(
            session.run(
                "SELECT id, v IN (SELECT w FROM t2 WHERE t2.t1_id = t1.id) FROM t1 ORDER BY id"
            )
        ),
        vec![
            vec!["1".to_owned(), "1".to_owned()],
            vec!["2".to_owned(), "NULL".to_owned()],
            vec!["3".to_owned(), "1".to_owned()],
            vec!["4".to_owned(), "0".to_owned()],
        ]
    );

    // NOT IN is the negation, NULL included: the row whose inner set holds
    // a NULL stays NULL and is therefore filtered out by a WHERE.
    assert_eq!(
        row_text(session.run(
            "SELECT id, v NOT IN (SELECT w FROM t2 WHERE t2.t1_id = t1.id) FROM t1 ORDER BY id"
        )),
        vec![
            vec!["1".to_owned(), "0".to_owned()],
            vec!["2".to_owned(), "NULL".to_owned()],
            vec!["3".to_owned(), "0".to_owned()],
            vec!["4".to_owned(), "1".to_owned()],
        ]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT id FROM t1 WHERE v IN (SELECT w FROM t2 WHERE t2.t1_id = t1.id) \
                 ORDER BY id"
        )),
        vec![vec!["1".to_owned()], vec!["3".to_owned()]]
    );
    // The NULL trap in a WHERE: only the EMPTY-set row survives NOT IN --
    // the id-2 row is NULL (its set holds a NULL), and NULL is not true.
    assert_eq!(
        row_text(session.run(
            "SELECT id FROM t1 WHERE v NOT IN (SELECT w FROM t2 WHERE t2.t1_id = t1.id) \
                 ORDER BY id"
        )),
        vec![vec!["4".to_owned()]]
    );

    // `> ANY` is the OR chain: false OR NULL is NULL (id 2), and an empty
    // set is FALSE (id 4, whose left operand is NULL too).
    assert_eq!(
        row_text(session.run(
            "SELECT id, v > ANY (SELECT w FROM t2 WHERE t2.t1_id = t1.id) FROM t1 ORDER BY id"
        )),
        vec![
            vec!["1".to_owned(), "1".to_owned()],
            vec!["2".to_owned(), "NULL".to_owned()],
            vec!["3".to_owned(), "0".to_owned()],
            vec!["4".to_owned(), "0".to_owned()],
        ]
    );
    // `> ALL` is the AND chain: false AND NULL is FALSE, so id 2 answers 0
    // rather than NULL -- and the EMPTY set is vacuously TRUE (id 4).
    assert_eq!(
        row_text(session.run(
            "SELECT id, v > ALL (SELECT w FROM t2 WHERE t2.t1_id = t1.id) FROM t1 ORDER BY id"
        )),
        vec![
            vec!["1".to_owned(), "0".to_owned()],
            vec!["2".to_owned(), "0".to_owned()],
            vec!["3".to_owned(), "0".to_owned()],
            vec!["4".to_owned(), "1".to_owned()],
        ]
    );
    // `< ALL` keeps the NULL, because every comparison is true or NULL.
    assert_eq!(
        row_text(session.run(
            "SELECT id, v < ALL (SELECT w FROM t2 WHERE t2.t1_id = t1.id) FROM t1 ORDER BY id"
        )),
        vec![
            vec!["1".to_owned(), "0".to_owned()],
            vec!["2".to_owned(), "NULL".to_owned()],
            vec!["3".to_owned(), "0".to_owned()],
            vec!["4".to_owned(), "1".to_owned()],
        ]
    );
    // `= ANY` answers exactly as IN does, empty set included.
    assert_eq!(
        row_text(session.run(
            "SELECT id, v = ANY (SELECT w FROM t2 WHERE t2.t1_id = t1.id) FROM t1 ORDER BY id"
        )),
        vec![
            vec!["1".to_owned(), "1".to_owned()],
            vec!["2".to_owned(), "NULL".to_owned()],
            vec!["3".to_owned(), "1".to_owned()],
            vec!["4".to_owned(), "0".to_owned()],
        ]
    );
}

/// A CORRELATED scalar subquery in a GROUPED select list: the Apply sits
/// ABOVE the aggregation, so the subquery is bound to the GROUP's value
/// and runs once per output row.
///
/// Captured from real TiDB on the same schema.
#[test]
fn correlated_subquery_in_aggregate_select() {
    let mut session = semi_join_session();

    assert_eq!(
        row_text(session.run(
            "SELECT id, (SELECT MAX(w) FROM t2 WHERE t2.t1_id = id) FROM t1 \
                 GROUP BY id ORDER BY id"
        )),
        vec![
            vec!["1".to_owned(), "10".to_owned()],
            vec!["2".to_owned(), "25".to_owned()],
            vec!["3".to_owned(), "30".to_owned()],
            vec!["4".to_owned(), "NULL".to_owned()],
        ]
    );

    // Beside an ordinary aggregate, and in any field position.
    assert_eq!(
        row_text(session.run(
            "SELECT id, COUNT(*), (SELECT MAX(w) FROM t2 WHERE t2.t1_id = id) FROM t1 \
                 GROUP BY id ORDER BY id"
        )),
        vec![
            vec!["1".to_owned(), "1".to_owned(), "10".to_owned()],
            vec!["2".to_owned(), "1".to_owned(), "25".to_owned()],
            vec!["3".to_owned(), "1".to_owned(), "30".to_owned()],
            vec!["4".to_owned(), "1".to_owned(), "NULL".to_owned()],
        ]
    );

    // The NULL group binds a NULL into the inner comparison, which matches
    // nothing -- COUNT answers 0 rather than NULL.
    assert_eq!(
        row_text(session.run(
            "SELECT v, (SELECT COUNT(*) FROM t2 WHERE t2.w = v) FROM t1 \
                 GROUP BY v ORDER BY v"
        )),
        vec![
            vec!["NULL".to_owned(), "0".to_owned()],
            vec!["10".to_owned(), "1".to_owned()],
            vec!["20".to_owned(), "0".to_owned()],
            vec!["30".to_owned(), "1".to_owned()],
        ]
    );

    // The grouped column the subquery reads need not be projected: it
    // rides a hidden carrier out of the aggregation and is trimmed again.
    assert_eq!(
        row_text(session.run(
            "SELECT (SELECT MAX(w) FROM t2 WHERE t2.t1_id = id) FROM t1 \
                 GROUP BY id ORDER BY id"
        )),
        vec![
            vec!["10".to_owned()],
            vec!["25".to_owned()],
            vec!["30".to_owned()],
            vec!["NULL".to_owned()],
        ]
    );
}

/// An UNCORRELATED scalar subquery is a constant, and folds wherever it
/// appears -- including places the fold pass used to walk past: inside a
/// `CASE`, inside a function call, and inside an AGGREGATE's own argument.
///
/// The bug this pins was not where its symptom pointed: the aggregate cases
/// reported `driver::agg_build`'s "subquery inside an aggregate function's
/// argument" refusal and the `CASE` case reported the expression rewriter's
/// generic refusal, but both came from `select_has_uncorrelated_subquery` --
/// the GATE deciding whether the fold pass runs at all -- not recognising a
/// subquery in those positions, so nothing was ever folded.
///
/// Captured from Go (`rust/difftests/gorun`), over
/// `d1(id,name) = (1,eng),(2,sales),(9,ops)` and `t1(id,v) = (1,10),(2,20)`:
///
/// ```text
/// select sum((select max(id) from d1)) from t1                  RS:18
/// select count((select max(id) from d1)) from t1                RS:2
/// select max((select 3)) from t1                                RS:3
/// select sum(v + (select count(*) from d1)) from t1             RS:36
/// select id, case when (select count(*) from d1) > 1
///        then 'multi' else 'single' end from t1 where id = 1    RS:1|multi
/// select case (select 2) when 2 then 'two' else 'other' end     RS:two
/// select concat('n=', (select count(*) from d1))                RS:n=3
/// ```
#[test]
fn an_uncorrelated_subquery_folds_inside_case_function_and_aggregate_arguments() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE d1 (id INT PRIMARY KEY, name VARCHAR(8))")
        .unwrap();
    session
        .run("INSERT INTO d1 VALUES (1,'eng'),(2,'sales'),(9,'ops')")
        .unwrap();
    session
        .run("CREATE TABLE t1 (id INT PRIMARY KEY, v INT)")
        .unwrap();
    session.run("INSERT INTO t1 VALUES (1,10),(2,20)").unwrap();

    // An aggregate's own argument: the subquery is the same constant for
    // every source row, so SUM adds it once per row and COUNT counts the rows.
    assert_eq!(
        row_text(session.run("SELECT SUM((SELECT MAX(id) FROM d1)) FROM t1")),
        [vec!["18".to_owned()]]
    );
    assert_eq!(
        row_text(session.run("SELECT COUNT((SELECT MAX(id) FROM d1)) FROM t1")),
        [vec!["2".to_owned()]]
    );
    assert_eq!(
        row_text(session.run("SELECT MAX((SELECT 3)) FROM t1")),
        [vec!["3".to_owned()]]
    );
    // ... and nested deeper inside that argument.
    assert_eq!(
        row_text(session.run("SELECT SUM(v + (SELECT COUNT(*) FROM d1)) FROM t1")),
        [vec!["36".to_owned()]]
    );

    // A CASE condition, and the simple CASE's compare value.
    assert_eq!(
        row_text(session.run(
            "SELECT id, CASE WHEN (SELECT COUNT(*) FROM d1) > 1 THEN 'multi' \
                 ELSE 'single' END FROM t1 WHERE id = 1"
        )),
        [vec!["1".to_owned(), "multi".to_owned()]]
    );
    assert_eq!(
        row_text(session.run("SELECT CASE (SELECT 2) WHEN 2 THEN 'two' ELSE 'other' END")),
        [vec!["two".to_owned()]]
    );

    // An ordinary function argument.
    assert_eq!(
        row_text(session.run("SELECT CONCAT('n=', (SELECT COUNT(*) FROM d1))")),
        [vec!["n=3".to_owned()]]
    );
}

/// The neighbouring CORRELATED case, which used to be refused by name and now
/// RUNS: a subquery in an aggregate's argument that reads the outer row runs
/// once per SOURCE row, below the aggregation (`hoist_pre_agg_subqueries` +
/// `build_pre_agg_applies`). Go answers
/// `select count((select id from d2 where d2.id = d1.id)) from d1` with 3, and
/// so does this tier now.
///
/// The complete expression visitor also reaches a subquery under `CASE` rather
/// than treating that wrapper as a separate unsupported shape.
#[test]
fn a_correlated_subquery_in_an_aggregate_argument_runs_below_the_aggregation() {
    let mut session = Session::new();
    session.run("CREATE TABLE dc (id INT PRIMARY KEY)").unwrap();
    session.run("INSERT INTO dc VALUES (1),(2),(9)").unwrap();
    assert_eq!(
        row_text(session.run("SELECT COUNT((SELECT id FROM dc d2 WHERE d2.id = dc.id)) FROM dc")),
        [["3"]]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT SUM(CASE WHEN EXISTS(SELECT 1 FROM dc d2 WHERE d2.id = dc.id) \
             THEN dc.id ELSE 0 END) FROM dc",
        )),
        [["12"]]
    );
}

/// Go's answers for the shape, captured via `rust/difftests/gorun` on
/// `corpus/table/foundations`' own `dept`/`emp`:
///
/// | statement | Go |
/// | --- | --- |
/// | `SELECT dept.name, SUM((SELECT COUNT(*) FROM emp WHERE emp.dept_id = dept.id)) FROM dept GROUP BY dept.name` | `eng|2`, `ops|0`, `sales|1` |
/// | `SELECT COUNT((SELECT id FROM dept d2 WHERE d2.id = dept.id)) FROM dept` | `3` |
/// | `SELECT SUM((SELECT COUNT(*) FROM emp WHERE emp.dept_id = dept.id)) FROM dept` | `3` |
/// | `SELECT MAX((SELECT COUNT(*) FROM emp WHERE emp.dept_id = dept.id)) FROM dept` | `2` |
/// | `SELECT COUNT((SELECT id FROM emp WHERE emp.dept_id = dept.id AND emp.id = 10)) FROM dept` | `1` |
///
/// The last row is the discriminator, and the reason a shortcut cannot fake
/// this: the inner query returns NULL for two of the three `dept` rows, and
/// `COUNT` skips exactly those, so the answer only comes out right if the
/// subquery really ran ONCE PER SOURCE ROW and its NULLs reached the
/// accumulator. Any scheme that evaluates the subquery once, or above the
/// grouping, gets a different number.
///
/// This is what `driver::agg_select`'s stage 1a
/// (`hoist_pre_agg_subqueries`) and stage 5b (`build_pre_agg_applies`) were
/// built for: the Apply chain the pipeline already had (stage 6) sits ABOVE
/// the aggregation and binds from the grouped output row, which cannot answer
/// any of these. The new stages take the subquery out of the aggregate's
/// argument, run it per SOURCE row below the aggregation, and leave the
/// argument reading the appended column.
///
/// `EXPLAIN` in Go prints exactly that shape --
/// `HashAgg <- Projection <- Apply(dept, MaxOneRow(inner))` -- which is also
/// where its `1242` comes from: the `MaxOneRow` is per outer row, so a
/// subquery returning two rows for SOME source row errors at ROW time while
/// `EXPLAIN` of the same statement succeeds.
#[test]
fn a_correlated_subquery_in_an_aggregate_argument_matches_go() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE dept (id INT, name VARCHAR(9))")
        .unwrap();
    session
        .run("INSERT INTO dept VALUES (1,'eng'),(2,'sales'),(3,'ops')")
        .unwrap();
    session
        .run("CREATE TABLE emp (id INT, dept_id INT, name VARCHAR(9))")
        .unwrap();
    session
        .run("INSERT INTO emp VALUES (10,1,'ann'),(11,1,'bob'),(12,2,'cid'),(13,9,'dan')")
        .unwrap();

    assert_eq!(
        row_text(session.run(
            "SELECT dept.name, SUM((SELECT COUNT(*) FROM emp WHERE emp.dept_id = dept.id)) \
             FROM dept GROUP BY dept.name ORDER BY dept.name"
        )),
        [["eng", "2"], ["ops", "0"], ["sales", "1"]]
    );
    assert_eq!(
        row_text(
            session.run("SELECT COUNT((SELECT id FROM dept d2 WHERE d2.id = dept.id)) FROM dept")
        ),
        [["3"]]
    );
    assert_eq!(
        row_text(
            session.run(
                "SELECT SUM((SELECT COUNT(*) FROM emp WHERE emp.dept_id = dept.id)) FROM dept"
            )
        ),
        [["3"]]
    );
    assert_eq!(
        row_text(
            session.run(
                "SELECT MAX((SELECT COUNT(*) FROM emp WHERE emp.dept_id = dept.id)) FROM dept"
            )
        ),
        [["2"]]
    );
    // The discriminator: two of three inner runs return NULL, and COUNT skips
    // exactly those.
    assert_eq!(
        row_text(session.run(
            "SELECT COUNT((SELECT id FROM emp WHERE emp.dept_id = dept.id AND emp.id = 10)) \
             FROM dept"
        )),
        [["1"]]
    );

    // Captured from Go alongside the rows above.
    //
    // | statement | Go |
    // | --- | --- |
    // | `AVG((SELECT COUNT(*) ...))` | `1.0000` |
    // | `MIN((SELECT COUNT(*) ...))` | `0` |
    // | `SUM(sub + dept.id)` | `9` |
    // | `COUNT(sub + dept.id)` (sub NULL twice) | `1` |
    // | `COUNT(DISTINCT sub)` | `3` |
    // | `SUM((SELECT COUNT(*) ...) + (SELECT COUNT(*) ...))` | `3` |
    // | `SUM((SELECT id ... LIMIT 1))` | `22` |
    // | `... WHERE dept.id = 3` (no inner row) | `NULL` |
    // | `... WHERE dept.id > 100` (no SOURCE row) | `0` for COUNT |
    assert_eq!(
        row_text(
            session.run(
                "SELECT AVG((SELECT COUNT(*) FROM emp WHERE emp.dept_id = dept.id)) FROM dept"
            )
        ),
        [["1.0000"]]
    );
    assert_eq!(
        row_text(
            session.run(
                "SELECT MIN((SELECT COUNT(*) FROM emp WHERE emp.dept_id = dept.id)) FROM dept"
            )
        ),
        [["0"]]
    );
    // A correlated subquery AND a plain source column in the same aggregate
    // call: both read the same source row, so the appended column simply joins
    // the argument expression.
    assert_eq!(
        row_text(session.run(
            "SELECT SUM((SELECT COUNT(*) FROM emp WHERE emp.dept_id = dept.id) + dept.id) \
             FROM dept"
        )),
        [["9"]]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT COUNT((SELECT id FROM emp WHERE emp.dept_id = dept.id AND emp.id = 10) \
             + dept.id) FROM dept"
        )),
        [["1"]]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT COUNT(DISTINCT (SELECT COUNT(*) FROM emp WHERE emp.dept_id = dept.id)) \
             FROM dept"
        )),
        [["3"]]
    );
    // Each correlated argument becomes an Apply below the aggregation, in
    // written order. Go answers 3 here: one matching `emp.dept_id` count and
    // one matching `emp.id` count for every source department row.
    assert_eq!(
        row_text(session.run(
            "SELECT SUM((SELECT COUNT(*) FROM emp WHERE emp.dept_id = dept.id) \
             + (SELECT COUNT(*) FROM emp WHERE emp.id = dept.id)) FROM dept"
        )),
        [["3"]]
    );
    assert_eq!(
        row_text(
            session.run(
                "SELECT SUM((SELECT id FROM emp WHERE emp.dept_id = dept.id LIMIT 1)) FROM dept"
            )
        ),
        [["22"]]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT SUM((SELECT id FROM emp WHERE emp.dept_id = dept.id)) FROM dept \
             WHERE dept.id = 3"
        )),
        [["NULL"]]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT COUNT((SELECT id FROM emp WHERE emp.dept_id = dept.id)) FROM dept \
             WHERE dept.id > 100"
        )),
        [["0"]]
    );

    // `1242` is a ROW-time error, not a plan-time one: the same statement
    // succeeds when no source row's subquery returns two rows, and Go's
    // `EXPLAIN` of the failing statement plans fine (its `MaxOneRow` sits
    // inside the Apply's probe side).
    assert_eq!(
        row_text(session.run(
            "SELECT SUM((SELECT id FROM emp WHERE emp.dept_id = dept.id)) FROM dept \
             WHERE dept.id = 2"
        )),
        [["12"]]
    );
    crate::tests_support::assert_err(
        session.run("SELECT SUM((SELECT id FROM emp WHERE emp.dept_id = dept.id)) FROM dept"),
        1242,
        "Subquery returns more than 1 row",
    );

    // GROUP BY runs the Apply per SOURCE row, not per group. A second `eng`
    // department (`id = 9`, whose one employee is `dan`) takes the grouped SUM
    // from `eng|2` to `eng|3`: both source rows ran the subquery and the
    // aggregate summed both results. A per-GROUP Apply would have run once for
    // `eng` and could not produce 3.
    session.run("INSERT INTO dept VALUES (9,'eng')").unwrap();
    assert_eq!(
        row_text(session.run(
            "SELECT dept.name, SUM((SELECT COUNT(*) FROM emp WHERE emp.dept_id = dept.id)) \
             FROM dept GROUP BY dept.name ORDER BY dept.name"
        )),
        [["eng", "3"], ["ops", "0"], ["sales", "1"]]
    );
    // ... and the row-time `1242` fires from inside a group, too: `dept.id = 1`
    // has two employees.
    crate::tests_support::assert_err(
        session.run(
            "SELECT dept.name, COUNT((SELECT id FROM emp WHERE emp.dept_id = dept.id)) \
             FROM dept GROUP BY dept.name",
        ),
        1242,
        "Subquery returns more than 1 row",
    );
}

/// Go decorrelates EXISTS into a join, including above an empty aggregation.
#[test]
fn exists_marker_on_an_empty_aggregate_uses_join_semantics() {
    let mut session = Session::new();
    session.run("CREATE TABLE ex_outer (a INT, b INT)").unwrap();
    session.run("CREATE TABLE ex_inner (a INT)").unwrap();
    session
        .run("INSERT INTO ex_outer VALUES (1, 10), (2, 20)")
        .unwrap();
    session.run("INSERT INTO ex_inner VALUES (1)").unwrap();
    assert_eq!(
        row_text(session.run(
            "SELECT COUNT(*), EXISTS(SELECT 1 FROM ex_inner WHERE ex_outer.a IS NULL) \
             FROM ex_outer WHERE a = 100"
        )),
        [["0", "1"]]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT b, EXISTS(SELECT 1 FROM ex_inner WHERE ex_inner.a = ex_outer.a) \
             FROM ex_outer ORDER BY b"
        )),
        [["10", "1"], ["20", "0"]]
    );
    session.run("DELETE FROM ex_inner").unwrap();
    assert_eq!(
        row_text(session.run(
            "SELECT COUNT(*), EXISTS(SELECT 1 FROM ex_inner WHERE ex_outer.a IS NULL) \
             FROM ex_outer WHERE a = 100"
        )),
        [["0", "0"]]
    );
}

/// Go NestedLoopApplyExec deselects an aggregation's default row when its
/// input is empty. Scalar Apply emits NULL; a decorrelated EXISTS join still
/// evaluates the row. These results were captured from real Go TiDB.
#[test]
fn a_scalar_subquery_beside_an_aggregate_over_an_empty_outer_is_null() {
    let mut session = Session::new();
    session.run("CREATE TABLE e1 (a INT)").unwrap();
    session.run("CREATE TABLE e2 (a INT)").unwrap();
    session.run("INSERT INTO e1 VALUES (1),(2)").unwrap();
    session.run("INSERT INTO e2 VALUES (1),(2),(3)").unwrap();

    // THE case: `0, NULL`, where running the inner over the default row's
    // NULL would have answered `0, 0`.
    assert_eq!(
        row_text(session.run(
            "SELECT COUNT(1), (SELECT COUNT(1) FROM e2 WHERE e2.a > e1.a) AS field \
             FROM e1 WHERE e1.a = 100"
        )),
        [["0", "NULL"]]
    );
    // The inner really is skipped rather than merely answering NULL by
    // accident: a subquery that would return a value for ANY binding still
    // answers NULL here.
    assert_eq!(
        row_text(session.run(
            "SELECT COUNT(1), (SELECT COUNT(1) FROM e2 WHERE e1.a IS NULL) \
             FROM e1 WHERE e1.a = 100"
        )),
        [["0", "NULL"]]
    );
    // Only the FIRST Apply deselects: Go's `aggExecutorTreeInputEmpty` stops
    // at a two-child operator, and the second Apply's outer IS the first one.
    // Captured from TiDB, which answers `0, NULL, 0`.
    assert_eq!(
        row_text(session.run(
            "SELECT COUNT(1), (SELECT COUNT(1) FROM e2 WHERE e2.a > e1.a), \
             (SELECT COUNT(1) FROM e2 WHERE e2.a < e1.a) FROM e1 WHERE e1.a = 100"
        )),
        [["0", "NULL", "0"]]
    );
    // Only a SCALAR subquery's apply is the left outer join whose mismatch
    // pads NULL. Go decorrelates `EXISTS` into a semi HASH JOIN, which has no
    // deselect rule at all, so its inner really does run over the default
    // row: captured from TiDB, this answers `0, 1` -- an `EXISTS` that is
    // TRUE precisely because the default row's grouped `a` is NULL.
    assert_eq!(
        row_text(session.run(
            "SELECT COUNT(1), EXISTS(SELECT 1 FROM e2 WHERE e2.a > e1.a OR e1.a IS NULL) \
             FROM e1 WHERE e1.a = 100"
        )),
        [["0", "1"]]
    );

    // The boundary: a NON-empty outer runs the inner as always, even when the
    // grouped value it binds is NULL. One row whose `a` IS NULL answers `1, 0`
    // -- the same binding the default row carries, and a different answer.
    session.run("INSERT INTO e1 VALUES (NULL)").unwrap();
    assert_eq!(
        row_text(session.run(
            "SELECT COUNT(1), (SELECT COUNT(1) FROM e2 WHERE e2.a > e1.a) \
             FROM e1 WHERE e1.a IS NULL"
        )),
        [["1", "0"]]
    );
    // ... and an aggregate whose own empty-input value is NULL keeps it.
    assert_eq!(
        row_text(session.run(
            "SELECT MAX(a), (SELECT COUNT(1) FROM e2 WHERE e2.a > e1.a) \
             FROM e1 WHERE e1.a = 100"
        )),
        [["NULL", "NULL"]]
    );
    // A GROUP BY has no default row at all, so there is nothing to deselect
    // and the statement answers no rows.
    assert!(row_text(session.run(
        "SELECT COUNT(1), (SELECT COUNT(1) FROM e2 WHERE e2.a > e1.a) \
             FROM e1 WHERE e1.a = 100 GROUP BY e1.a"
    ))
    .is_empty());
    // And without an aggregate there is no default row either.
    assert!(row_text(
        session.run("SELECT (SELECT COUNT(1) FROM e2 WHERE e2.a > e1.a) FROM e1 WHERE e1.a = 100")
    )
    .is_empty());
}

/// A set operation is a query expression, so an uncorrelated subquery folds
/// through the same executor path as a top-level `UNION`/`EXCEPT`/`INTERSECT`.
/// Go's `expressionRewriter.buildSubquery` accepts all query-statement forms;
/// rejecting only this nested form made otherwise supported set operations
/// unusable in scalar, EXISTS, IN, and quantified predicates.
#[test]
fn uncorrelated_set_operation_subqueries_fold_like_top_level_queries() {
    let mut session = Session::new();

    assert_eq!(
        row_text(session.run("SELECT (SELECT 2 UNION SELECT 1 ORDER BY 1 LIMIT 1)")),
        [["1"]]
    );
    assert_eq!(
        row_text(session.run("SELECT EXISTS(SELECT 1 INTERSECT SELECT 1)")),
        [["1"]]
    );
    assert_eq!(
        row_text(session.run("SELECT 2 IN (SELECT 1 EXCEPT SELECT 2)")),
        [["0"]]
    );
    assert_eq!(
        row_text(session.run("SELECT 2 > ALL (SELECT 1 UNION SELECT 0)")),
        [["1"]]
    );
}

#[test]
fn fromless_subquery_apply_has_an_empty_outer_schema() {
    let mut session = Session::new();
    for (sql, expected) in [
        ("SELECT 2 IN (SELECT 1 EXCEPT SELECT 2)", "0"),
        ("SELECT 2 > ALL (SELECT 1 UNION SELECT 0)", "1"),
    ] {
        assert_eq!(row_text(session.run(sql)), [[expected]], "{sql}");
    }
}

/// Correlation is a property of a query expression, not only a lone SELECT.
/// Each set-operation term must be rebound for the current outer row before
/// the existing set-operation executor folds the terms.
#[test]
fn correlated_set_operation_subqueries_run_per_outer_row() {
    let mut session = Session::new();
    session.run("CREATE TABLE outer_rows (a INT)").unwrap();
    session
        .run("INSERT INTO outer_rows VALUES (1),(2)")
        .unwrap();

    assert_eq!(
        row_text(session.run(
            "SELECT a, (SELECT outer_rows.a UNION ALL SELECT outer_rows.a + 10 \
             ORDER BY 1 LIMIT 1) AS v FROM outer_rows ORDER BY a"
        )),
        [["1", "1"], ["2", "2"]]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT a FROM outer_rows WHERE a IN \
             (SELECT outer_rows.a UNION SELECT outer_rows.a + 10) ORDER BY a"
        )),
        [["1"], ["2"]]
    );
}

/// Go builds one Apply for each correlated subquery in a scalar expression
/// and chains them below the projection or selection. The outer values are
/// still those from the original row; previously the Rust driver stopped
/// after the first placeholder and rejected the second.
#[test]
fn multiple_correlated_subqueries_share_the_outer_row() {
    let mut session = Session::new();
    session.run("CREATE TABLE outer_rows (a INT)").unwrap();
    session
        .run("CREATE TABLE inner_rows (k INT, v INT)")
        .unwrap();
    session
        .run("INSERT INTO outer_rows VALUES (1),(2)")
        .unwrap();
    session
        .run("INSERT INTO inner_rows VALUES (1,10),(2,20)")
        .unwrap();

    assert_eq!(
        row_text(session.run(
            "SELECT a, (SELECT v FROM inner_rows WHERE k = outer_rows.a) + \
             (SELECT 1 FROM inner_rows WHERE k = outer_rows.a) AS total \
             FROM outer_rows ORDER BY a"
        )),
        [["1", "11"], ["2", "21"]]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT a FROM outer_rows WHERE \
             (SELECT v FROM inner_rows WHERE k = outer_rows.a) > 0 AND \
             EXISTS(SELECT 1 FROM inner_rows WHERE k = outer_rows.a) ORDER BY a"
        )),
        [["1"], ["2"]]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT a FROM outer_rows HAVING \
             (SELECT v FROM inner_rows WHERE k = outer_rows.a) > 0 AND \
             EXISTS(SELECT 1 FROM inner_rows WHERE k = outer_rows.a) ORDER BY a"
        )),
        [["1"], ["2"]]
    );
}

/// Above aggregation, Go chains one Apply per correlated expression over the
/// grouped output row. This exercises the separate aggregate SELECT hoister,
/// not the source-row Apply chain used by a correlated aggregate argument.
#[test]
fn grouped_select_chains_correlated_subqueries() {
    let mut session = Session::new();
    session.run("CREATE TABLE outer_rows (a INT)").unwrap();
    session
        .run("CREATE TABLE inner_rows (k INT, v INT)")
        .unwrap();
    session
        .run("INSERT INTO outer_rows VALUES (1),(2)")
        .unwrap();
    session
        .run("INSERT INTO inner_rows VALUES (1,10),(2,20)")
        .unwrap();

    assert_eq!(
        row_text(session.run(
            "SELECT a, (SELECT v FROM inner_rows WHERE k = outer_rows.a) + \
             (SELECT 1 FROM inner_rows WHERE k = outer_rows.a) AS total \
             FROM outer_rows GROUP BY a ORDER BY a"
        )),
        [["1", "11"], ["2", "21"]]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT a FROM outer_rows GROUP BY a HAVING \
             (SELECT v FROM inner_rows WHERE k = outer_rows.a) > 0 AND \
             EXISTS(SELECT 1 FROM inner_rows WHERE k = outer_rows.a) ORDER BY a"
        )),
        [["1"], ["2"]]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT a FROM outer_rows GROUP BY a ORDER BY \
             (SELECT v FROM inner_rows WHERE k = outer_rows.a) + \
             (SELECT 1 FROM inner_rows WHERE k = outer_rows.a) DESC"
        )),
        [["2"], ["1"]]
    );
}

/// `IN (SELECT ...)` compares row constructors column by column. The Rust
/// expression evaluator already owns row-IN's three-valued comparison; the
/// subquery path must preserve every selected column rather than reject it.
#[test]
fn row_valued_in_subqueries_preserve_all_selected_columns() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE outer_rows (a INT, b INT)")
        .unwrap();
    session
        .run("CREATE TABLE inner_rows (k INT, v INT)")
        .unwrap();
    session
        .run("INSERT INTO outer_rows VALUES (1,10),(1,11),(2,20)")
        .unwrap();
    session
        .run("INSERT INTO inner_rows VALUES (1,10),(2,99)")
        .unwrap();

    assert_eq!(
        row_text(session.run(
            "SELECT a, b FROM outer_rows WHERE (a, b) IN \
             (SELECT k, v FROM inner_rows) ORDER BY a, b"
        )),
        [["1", "10"]]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT a, b FROM outer_rows WHERE (a, b) IN \
             (SELECT k, v FROM inner_rows WHERE k = outer_rows.a) ORDER BY a, b"
        )),
        [["1", "10"]]
    );
}

/// A scalar aggregate subquery in a WHERE predicate whose OUTER has a
/// non-null primary key takes Go's aggregation PULL-UP arm
/// (`rule_decorrelate.go`: `CanPullUpAgg` + `CanPullUp`): the aggregate
/// rises ABOVE a left outer join grouped by the outer key, whatever the
/// correlation columns are — Go never asks whether they cover that key.
///
/// Schema, rows, and both answers are the recorded
/// `tests/integrationtest/r/agg_predicate_pushdown.result` statement: the
/// row answer is TiDB's own `13 1540776`, and the recorded plan reads BOTH
/// sides as `TableFullScan` under a pulled-up `HashAgg` grouped by `t.id` —
/// where the group-below arm used to probe `t1` by the aggregate through an
/// index join instead.
#[test]
fn a_predicate_aggregate_pulls_above_the_join_when_the_outer_has_a_key() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (id INT, tran_id INT, PRIMARY KEY (id))")
        .unwrap();
    session
        .run(
            "INSERT INTO t (id, tran_id) VALUES (1,1540776),(2,1540776),(3,1540776),\
             (4,1540777),(5,1540777),(6,1540778),(7,1540778),(8,1540779),(9,1540779),\
             (10,1540780),(11,NULL),(12,NULL),(13,1540776),(14,1540777),(15,1540778)",
        )
        .unwrap();

    assert_eq!(
        row_text(session.run(
            "SELECT * FROM t t1 WHERE t1.tran_id = 1540776 AND t1.id = \
             (SELECT MAX(t0.id) FROM t t0 WHERE t0.tran_id = t1.tran_id)"
        )),
        [["13", "1540776"]]
    );

    let plan = row_text(session.run(
        "EXPLAIN SELECT * FROM t t1 WHERE t1.tran_id = 1540776 AND t1.id = \
         (SELECT MAX(t0.id) FROM t t0 WHERE t0.tran_id = t1.tran_id)",
    ));
    let agg = plan
        .iter()
        .find(|row| row[0].contains("HashAgg") && row[2] == "root")
        .unwrap_or_else(|| panic!("the aggregate is pulled above the join: {plan:?}"));
    // The OUTER key, printed as Go prints every column -- by its BASE table,
    // never by the query's alias. The recording is explicit:
    // `group by:agg_predicate_pushdown.t.id` for `FROM t t1`
    // (`tests/integrationtest/r/agg_predicate_pushdown.result:160`).
    assert!(
        agg[4].contains("group by:test.t.id"),
        "the pulled aggregate groups by the OUTER key: {agg:?}"
    );
    assert!(
        plan.iter()
            .any(|row| row[0].contains("HashJoin") && row[4].contains("left outer join")),
        "the Apply becomes a left outer join below the aggregate: {plan:?}"
    );
    assert_eq!(
        plan.iter()
            .filter(|row| row[0].contains("TableFullScan"))
            .count(),
        2,
        "both sides read the whole table, no aggregate-probed range: {plan:?}"
    );
    assert!(
        !plan.iter().any(|row| row[0].contains("TableRangeScan")),
        "the group-below arm's index-join probe must not appear: {plan:?}"
    );
}

/// Go `LogicalJoin.updateEQCond`'s NAAJ conversion
/// (`logical_join.go:1869-1896`), default ON via
/// `tidb_enable_null_aware_anti_join`: a `NOT IN (subquery)` with no OTHER
/// join key becomes a null-aware anti-join and is planned as hash join
/// ONLY -- Go's `exhaustPhysicalPlans4LogicalJoin` excludes merge join and
/// index join entirely for a NAAJ (`exhaust_physical_plans.go:2189`,
/// `!p.IsNAAJ()`), so even a forcing hint for either family cannot apply.
#[test]
fn not_in_with_no_other_key_becomes_a_null_aware_anti_join() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (a int, b int, PRIMARY KEY (a))")
        .unwrap();
    session
        .run("CREATE TABLE t2 (x int, y int, KEY(x))")
        .unwrap();
    session.run("INSERT INTO t1 VALUES (1,10),(2,20)").unwrap();
    session.run("INSERT INTO t2 VALUES (1,100)").unwrap();

    let plan = row_text(session.run(
        "EXPLAIN SELECT /*+ INL_JOIN(t2) MERGE_JOIN(t2) */ * FROM t1 \
         WHERE t1.a NOT IN (SELECT t2.x FROM t2)",
    ));
    assert!(
        plan.iter()
            .any(|row| row[0].contains("HashJoin") && row[4].contains("Null-aware anti semi join")),
        "a bare NOT IN plans as a null-aware anti hash join: {plan:?}"
    );
    // Go `PhysicalHashJoin.explainInfo` (`physical_hash_join.go:257-271`)
    // renders `NAEqualConditions` as its own `equal:[...]` segment, exactly
    // like `EqualConditions` -- the "Null-aware " prefix alone is not the
    // whole story.
    assert!(
        plan.iter().any(|row| row[0].contains("HashJoin")
            && row[4].contains("equal:[eq(test.t1.a, test.t2.x)]")),
        "a null-aware anti join still renders its promoted equality as equal:[...]: {plan:?}"
    );
    assert!(
        !plan.iter().any(|row| row[0].contains("MergeJoin")),
        "Go's !IsNAAJ() gate refuses merge join for a NAAJ even with a forcing hint: {plan:?}"
    );
    assert!(
        !plan.iter().any(|row| row[0].contains("IndexJoin")),
        "Go's !IsNAAJ() gate refuses index join for a NAAJ even with a forcing hint: {plan:?}"
    );
}

/// The same conversion turned back off: `tidb_enable_null_aware_anti_join =
/// OFF` matches Go's `OptimizerEnableNAAJ` gate on `updateEQCond`, so the
/// `[not] in (subq)` equality stays an ordinary residual condition on a
/// plain (non null-aware) anti semi join -- the behavior this port had
/// UNCONDITIONALLY before this fix.
#[test]
fn not_in_falls_back_to_a_plain_anti_join_with_naaj_disabled() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (a int, b int, PRIMARY KEY (a))")
        .unwrap();
    session
        .run("CREATE TABLE t2 (x int, y int, KEY(x))")
        .unwrap();
    session.run("INSERT INTO t1 VALUES (1,10),(2,20)").unwrap();
    session.run("INSERT INTO t2 VALUES (1,100)").unwrap();
    session
        .run("SET SESSION tidb_enable_null_aware_anti_join = OFF")
        .unwrap();

    let plan =
        row_text(session.run("EXPLAIN SELECT * FROM t1 WHERE t1.a NOT IN (SELECT t2.x FROM t2)"));
    assert!(
        plan.iter().any(|row| row[0].contains("HashJoin")
            && row[4].contains("anti semi join")
            && !row[4].contains("Null-aware")),
        "NAAJ disabled falls back to a plain anti semi join: {plan:?}"
    );

    assert_eq!(
        row_text(
            session.run("SELECT * FROM t1 WHERE t1.a NOT IN (SELECT t2.x FROM t2) ORDER BY t1.a")
        ),
        [["2", "20"]],
        "the fallback plan still answers correctly"
    );
}

/// The NULL-trap: Go's whole reason for a DEDICATED null-aware anti-join
/// executor is to get this exactly right without a per-row NULL scan.
/// `NOT IN` against a subquery that produced even one NULL is UNKNOWN for
/// every outer row, per standard SQL three-valued logic -- so the answer
/// is empty regardless of how many outer rows do not literally appear in
/// the subquery's non-NULL values.
#[test]
fn not_in_null_aware_anti_join_respects_the_null_trap() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (a int, b int, PRIMARY KEY (a))")
        .unwrap();
    session
        .run("CREATE TABLE t2 (x int, y int, KEY(x))")
        .unwrap();
    session
        .run("INSERT INTO t1 VALUES (1,10),(2,20),(3,30)")
        .unwrap();
    session
        .run("INSERT INTO t2 VALUES (1,100),(NULL,200)")
        .unwrap();

    let plan =
        row_text(session.run("EXPLAIN SELECT * FROM t1 WHERE t1.a NOT IN (SELECT t2.x FROM t2)"));
    assert!(
        plan.iter()
            .any(|row| row[0].contains("HashJoin") && row[4].contains("Null-aware anti semi join")),
        "this is the null-aware anti-join path the NULL-trap answer must hold under: {plan:?}"
    );
    assert_eq!(
        row_text(
            session.run("SELECT * FROM t1 WHERE t1.a NOT IN (SELECT t2.x FROM t2) ORDER BY t1.a")
        ),
        Vec::<Vec<String>>::new(),
        "a NULL anywhere in the subquery makes NOT IN unknown for every outer row"
    );
}

/// The keyed null-aware hash probe: a build side with both a same-key match
/// AND a NULL row. `matchJoinKey`'s hash bucket, not the O(build side)
/// residual scan this port originally fell back to, must find the same-key
/// row -- Go's own `hashRowContainer.PutChunkSelected` indexes it there.
#[test]
fn not_in_null_aware_anti_semi_join_uses_the_same_key_bucket() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (a int, b int, PRIMARY KEY (a))")
        .unwrap();
    session
        .run("CREATE TABLE t2 (x int, y int, KEY(x))")
        .unwrap();
    session
        .run("INSERT INTO t1 VALUES (1,10),(2,20),(3,30)")
        .unwrap();
    // Duplicate build-side keys exercise the hash bucket's chain, not just
    // a single-entry lookup.
    session
        .run("INSERT INTO t2 VALUES (1,100),(1,101),(2,200)")
        .unwrap();

    assert_eq!(
        row_text(
            session.run("SELECT * FROM t1 WHERE t1.a NOT IN (SELECT t2.x FROM t2) ORDER BY t1.a")
        ),
        [["3", "30"]],
        "1 and 2 both have a same-key build match and are suppressed; 3 has none and survives"
    );
}

/// Go's `joinNAALOSJMatchProbeSideRow2Chunk`: for `AntiLeftOuterSemiJoin`
/// specifically (unlike `AntiSemiJoin`, which does not care), a probe row
/// with no NULL in its key checks the SAME-KEY bucket before the null
/// bucket, because a real match must win the scalar `0` over an unrelated
/// NULL elsewhere in the build side ("we should return the result as
/// <rhs-row, 0> from same-key bucket rather than <rhs-row, null> from null
/// bucket"). This is the one scenario a same-key-then-null priority
/// inversion would get wrong that the plain NULL-trap test above cannot
/// distinguish, since `AntiSemiJoin` folds every non-match into one
/// outcome regardless of order.
#[test]
fn not_in_as_a_scalar_expression_prefers_a_real_match_over_an_unrelated_null() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (a int, b int, PRIMARY KEY (a))")
        .unwrap();
    session
        .run("CREATE TABLE t2 (x int, y int, KEY(x))")
        .unwrap();
    session
        .run("INSERT INTO t1 VALUES (1,10),(2,20),(99,990)")
        .unwrap();
    session
        .run("INSERT INTO t2 VALUES (1,100),(NULL,200)")
        .unwrap();

    let plan = row_text(
        session
            .run("EXPLAIN SELECT t1.a, t1.a NOT IN (SELECT t2.x FROM t2) OR t1.b > 100000 FROM t1"),
    );
    assert!(
        plan.iter().any(|row| row[0].contains("HashJoin")
            && row[4].contains("Null-aware anti left outer semi join")),
        "a NOT IN embedded in OR needs the tri-state marker, decorrelated to a keyed hash join: {plan:?}"
    );

    assert_eq!(
        row_text(session.run(
            "SELECT t1.a, t1.a NOT IN (SELECT t2.x FROM t2) OR t1.b > 100000 FROM t1 \
             ORDER BY t1.a"
        )),
        [["1", "0"], ["2", "NULL"], ["99", "NULL"]],
        "a=1 matches t2.x=1 in the same-key bucket first: scalar 0, so `0 OR FALSE` is 0. \
         a=2 and a=99 match nothing, but the null bucket makes NOT IN unknown: `NULL OR FALSE` is NULL"
    );
}

/// Go's per-column `naColNullBitMap`: a ROW-valued `(a, b) NOT IN (subquery)`
/// gives every NA key column its own null bit, so a NULL in only ONE column
/// of a multi-column subquery row still makes it a wildcard on that column
/// alone, not on the whole row.
#[test]
fn row_valued_not_in_tracks_a_null_per_column() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (a int, b int, PRIMARY KEY (a))")
        .unwrap();
    session.run("CREATE TABLE t2 (x int, y int)").unwrap();
    session
        .run("INSERT INTO t1 VALUES (1,10),(2,20),(3,30)")
        .unwrap();
    // (1,10): an exact same-key-pair match -> suppressed.
    // (2,20): t2 has (2,999) -- first column matches, second does not, so
    //   NOT a same-key-pair match -- and (NULL,20) -- first column null (a
    //   wildcard), second column matches. Since the only checkable column
    //   agrees and the other is a wildcard, this cannot be ruled out ->
    //   NULL trap -> suppressed, the same outcome an exact match gets for
    //   AntiSemiJoin.
    // (3,30): nothing in t2 matches or wildcards it -> survives.
    session
        .run("INSERT INTO t2 VALUES (1,10),(2,999),(NULL,20)")
        .unwrap();

    assert_eq!(
        row_text(session.run(
            "SELECT * FROM t1 WHERE (t1.a, t1.b) NOT IN (SELECT t2.x, t2.y FROM t2) ORDER BY t1.a"
        )),
        [["3", "30"]],
        "1 is an exact row match; 2 is unknown because of the NULL bucket's per-column wildcard; \
         3 matches and wildcards nothing"
    );
}

/// Go `GetAllMatchedRows`'s own filter: once the probe row's NA key holds a
/// NULL and there is more than one NA column, only build rows that agree
/// with the probe's NON-null columns are even candidates -- a build row
/// whose non-null column definitely disagrees is not "maybe a match", it is
/// definitely not a match, and must not make the answer NULL.
#[test]
fn row_valued_not_in_a_probe_null_does_not_make_every_row_ambiguous() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (a int, b int, PRIMARY KEY (a))")
        .unwrap();
    session.run("CREATE TABLE t2 (x int, y int)").unwrap();
    session.run("INSERT INTO t1 VALUES (5,NULL)").unwrap();

    // No t2 row shares a=5 at all, so (5, NULL) definitely is not in the
    // set: the NULL in b never gets a chance to make anything ambiguous.
    session.run("INSERT INTO t2 VALUES (6,20)").unwrap();
    assert_eq!(
        row_text(
            session
                .run("SELECT t1.a, t1.b, (t1.a, t1.b) NOT IN (SELECT t2.x, t2.y FROM t2) FROM t1")
        ),
        [["5", "NULL", "1"]],
        "a=5 never appears in t2, so NOT IN is definitely true regardless of the NULL in b"
    );

    // Now t2 also has a row that DOES share a=5: it disagrees with nothing
    // checkable, so it is a genuine ambiguous candidate and the answer
    // becomes NULL.
    session.run("INSERT INTO t2 VALUES (5,10)").unwrap();
    assert_eq!(
        row_text(
            session
                .run("SELECT t1.a, t1.b, (t1.a, t1.b) NOT IN (SELECT t2.x, t2.y FROM t2) FROM t1")
        ),
        [["5", "NULL", "NULL"]],
        "a=5 does appear in t2, and the NULL in b cannot rule that row out"
    );
}

/// `IN (subquery)` as a scalar with a correlated equality: Go's
/// `updateEQCond` promotes `t2.a = t1.a` to the join key and keeps the `IN`
/// equality `t1.b = t2.b` as an `IsEQCondFromIn` residual -- the exact case
/// `expression.EvalBool`'s own comment describes. A NULL there is UNKNOWN,
/// an empty group is a definite miss, on every join algorithm the planner
/// may pick.
#[test]
fn scalar_in_with_a_correlated_key_answers_null_for_an_unknown_in_equality() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (a int, b int, PRIMARY KEY (a))")
        .unwrap();
    session
        .run("CREATE TABLE t2 (a int, b int, PRIMARY KEY (a))")
        .unwrap();
    session
        .run("INSERT INTO t1 VALUES (1,NULL),(2,3),(3,9),(4,4)")
        .unwrap();
    session
        .run("INSERT INTO t2 VALUES (1,5),(2,3),(3,8)")
        .unwrap();

    let in_sql =
        "SELECT t1.a, t1.b IN (SELECT t2.b FROM t2 WHERE t2.a = t1.a) FROM t1 ORDER BY t1.a";
    let not_in_sql =
        "SELECT t1.a, t1.b NOT IN (SELECT t2.b FROM t2 WHERE t2.a = t1.a) FROM t1 ORDER BY t1.a";
    // Both sides are PK-ordered on `a`, so the cheapest plan is a MERGE
    // join -- the shape this port used to reroute through the hash path at
    // runtime under a plan that still read "MergeJoin".
    let plan = row_text(session.run(&format!("EXPLAIN {in_sql}")));
    assert!(
        plan.iter()
            .any(|row| row[0].contains("MergeJoin") && row[4].contains("left outer semi join")),
        "the correlated equality decorrelates into a merge join: {plan:?}"
    );
    assert!(
        !plan.iter().any(|row| row[0].contains("Apply")),
        "Go decorrelates this (tidb_opt_enable_no_decorrelate_in_select defaults OFF): {plan:?}"
    );
    assert_eq!(
        row_text(session.run(in_sql)),
        [["1", "NULL"], ["2", "1"], ["3", "0"], ["4", "0"]]
    );
    assert_eq!(
        row_text(session.run(not_in_sql)),
        [["1", "NULL"], ["2", "0"], ["3", "1"], ["4", "1"]]
    );

    // The same statements over unordered tables, where the hash path wins.
    session.run("CREATE TABLE u1 (a int, b int)").unwrap();
    session.run("CREATE TABLE u2 (a int, b int)").unwrap();
    session
        .run("INSERT INTO u1 VALUES (1,NULL),(2,3),(3,9),(4,4)")
        .unwrap();
    session
        .run("INSERT INTO u2 VALUES (1,5),(2,3),(3,8)")
        .unwrap();
    let hashed = |sql: &str| sql.replace("t1", "u1").replace("t2", "u2");
    let plan = row_text(session.run(&format!("EXPLAIN {}", hashed(in_sql))));
    assert!(
        plan.iter()
            .any(|row| row[0].contains("HashJoin") && row[4].contains("left outer semi join")),
        "without an order to merge on, the marker kind is a hash join: {plan:?}"
    );
    assert_eq!(
        row_text(session.run(&hashed(in_sql))),
        [["1", "NULL"], ["2", "1"], ["3", "0"], ["4", "0"]]
    );
    assert_eq!(
        row_text(session.run(&hashed(not_in_sql))),
        [["1", "NULL"], ["2", "0"], ["3", "1"], ["4", "1"]]
    );
}

/// Go `SplitCorColAccessCondFromFilters` and `deriveTablePathStats`: under an
/// Apply, `inner_col = outer_col` on an index, an integer handle or a
/// clustered handle becomes the inner scan's access condition, printed as
/// `range: decided by [...]`, and the executor rebuilds the range for every
/// outer row (`rebuildIndexRanges`, `ResolveCorrelatedColumns`). The answers
/// must equal the same subquery over a non-indexable `+ 0` form; the plan
/// shapes and row counts are a Go oracle's.
#[test]
fn correlated_access_conditions_rebuild_inner_ranges_per_outer_row() {
    let mut session = Session::new();
    for sql in [
        "create table t1 (a int, b int)",
        "insert into t1 values (1,1),(2,2),(3,3),(4,4),(5,5),(null,6),(2,7)",
        "create table t2 (c1 int, c2 int, key(c1))",
        "insert into t2 values (1,10),(1,11),(2,20),(3,30),(5,50),(null,60)",
        "create table t3 (id int primary key, v int)",
        "insert into t3 values (1,100),(2,200),(4,400)",
        "create table t5 (x int, y int, v int, primary key (x, y) clustered)",
        "insert into t5 values (1,1,1000),(2,2,2000),(3,1,3000),(3,3,3300)",
    ] {
        session.run(sql).unwrap();
    }
    let plan = |session: &mut Session, sql: &str| {
        row_text(session.run(&format!("explain format='brief' {sql}")))
            .into_iter()
            .map(|row| row.join("|"))
            .collect::<Vec<_>>()
    };
    for (sql, control, scan) in [
        (
            "select a, (select /*+ NO_DECORRELATE() */ max(c2) from t2 where t2.c1 = t1.a) m from t1 order by b",
            "select a, (select /*+ NO_DECORRELATE() */ max(c2) from t2 where t2.c1 + 0 = t1.a) m from t1 order by b",
            "IndexRangeScan(Build)|100000.00|cop[tikv]|table:t2, index:c1(c1)|range: decided by [eq(test.t2.c1, test.t1.a)]",
        ),
        (
            "select a, (select /*+ NO_DECORRELATE() */ max(v) from t3 where t3.id = t1.a) m from t1 order by b",
            "select a, (select /*+ NO_DECORRELATE() */ max(v) from t3 where t3.id + 0 = t1.a) m from t1 order by b",
            "TableRangeScan|10000.00|cop[tikv]|table:t3|range: decided by [eq(test.t3.id, test.t1.a)]",
        ),
        (
            "select a, (select /*+ NO_DECORRELATE() */ sum(v) from t5 where t5.x = t1.a and t5.y = 1) m from t1 order by b",
            "select a, (select /*+ NO_DECORRELATE() */ sum(v) from t5 where t5.x + 0 = t1.a and t5.y = 1) m from t1 order by b",
            "TableRangeScan|100000.00|cop[tikv]|table:t5|range: decided by [eq(test.t5.x, test.t1.a) eq(test.t5.y, 1)]",
        ),
    ] {
        let explain = plan(&mut session, sql);
        assert!(
            explain.iter().any(|row| row.contains(scan)),
            "{sql}:\n{}",
            explain.join("\n")
        );
        assert_eq!(
            row_text(session.run(sql)),
            row_text(session.run(control)),
            "{sql}"
        );
    }
    assert_eq!(
        row_text(session.run(
            "select a, (select /*+ NO_DECORRELATE() */ max(v) from t3 where t3.id = t1.a) m from t1 order by b"
        )),
        vec![
            vec!["1", "100"],
            vec!["2", "200"],
            vec!["3", "NULL"],
            vec!["4", "400"],
            vec!["5", "NULL"],
            vec!["NULL", "NULL"],
            vec!["2", "200"],
        ]
    );
}

/// `planner/core/casetest/integration.test`'s scalar subquery in a derived
/// table nothing reads, plans captured from Go on this branch. Go's
/// `LogicalApply.PruneColumns` drops a left outer apply whose inner columns
/// nothing uses (fix control 45822, default on) and prunes its outer child
/// in its place, so `t1` is never planned; with 45822 OFF the apply stays and
/// is decorrelated into the CARTESIAN join over `MaxOneRow`.
#[test]
fn an_unread_scalar_subquery_s_apply_is_eliminated() {
    let mut session = Session::new();
    session.run("create table t(a int, b int)").unwrap();
    session.run("insert into t values(1, 2), (3, 4)").unwrap();
    let plan = |session: &mut Session, sql: &str| -> Vec<String> {
        row_text(session.run(&format!("explain format='plan_tree' {sql}")))
            .into_iter()
            .map(|row| format!("{} {}", row[0].trim(), row[3]))
            .collect()
    };
    let derived = "select 1 from (select t.a < (select t.a from t t1 limit 1) from t) t";
    assert_eq!(
        plan(&mut session, derived),
        vec![
            "Projection 1->Column",
            "└─TableReader data:TableFullScan",
            "└─TableFullScan keep order:false, stats:pseudo",
        ]
    );
    assert_eq!(
        plan(
            &mut session,
            "select (2) in (select b from t) from (select t.a < (select t.a from t t1 limit 1) from t) t"
        ),
        vec![
            // Go master e510c50c933 (`planner/core/casetest/integration`):
            // the scalar IN is a null-aware left outer semi join keyed on a
            // projected constant.
            "HashJoin Null-aware left outer semi join, left side:Projection, equal:[eq(Column, test.t.b)]",
            "├─TableReader(Build) data:TableFullScan",
            "│ └─TableFullScan keep order:false, stats:pseudo",
            "└─Projection(Probe) 2->Column",
            "└─TableReader data:TableFullScan",
            "└─TableFullScan keep order:false, stats:pseudo",
        ]
    );
    assert_eq!(
        plan(
            &mut session,
            "select count(*) from (select a, (select t1.b from t t1 where t1.a = t.a) from t) x"
        )
        .last()
        .map(String::as_str),
        Some("└─TableFullScan keep order:false, stats:pseudo")
    );
    assert_eq!(
        row_text(session.run(
            "select count(*) from (select a, (select t1.b from t t1 where t1.a = t.a) from t) x"
        )),
        vec![vec!["2"]]
    );
    session
        .run("set @@tidb_opt_fix_control = '45822:OFF'")
        .unwrap();
    assert_eq!(
        plan(&mut session, derived)[1],
        "└─HashJoin CARTESIAN left outer join, left side:TableReader"
    );
}

/// Go `popExistsSubPlan`: an EXISTS over an ungrouped aggregate always has a
/// row, so it becomes `LogicalTableDual{RowCount: 1}` -- a plan with no schema,
/// whose evaluation must only report that the row exists. A correlated one
/// loses its correlation with the aggregate. Captured from Go TiDB.
#[test]
fn exists_over_an_ungrouped_aggregate_is_true() {
    let mut session = Session::new();
    session.run("create table t (a int)").unwrap();
    session.run("create table t1 (a1 int)").unwrap();
    session.run("create table t2 (a2 int)").unwrap();
    session.run("insert into t1 values (1), (6)").unwrap();
    assert_eq!(
        row_text(session.run("select exists(select count(*) from t)")),
        [["1"]]
    );
    assert_eq!(
        row_text(session.run("select not exists(select count(*) from t)")),
        [["0"]]
    );
    assert_eq!(
        row_text(session.run(
            "select count(*) from t1 where a1 > 5 or exists(select count(*) from t2 where a2 = a1)"
        )),
        [["2"]]
    );
    assert_eq!(
        row_text(session.run("select exists(select a from t group by a)")),
        [["0"]]
    );
}

/// Go's rewriter visits a quantified comparison's left operand before the
/// subquery, so a scalar subquery there is lowered (here evaluated) against
/// the enclosing plan first. Captured from Go TiDB.
#[test]
fn a_subquery_on_the_left_of_any_all_or_in_is_lowered_first() {
    let mut session = Session::new();
    session.run("create table q1 (c1 int, c2 int)").unwrap();
    session.run("create table q2 (c1 int, c2 int)").unwrap();
    session.run("insert into q1 values (1, 1), (2, 2)").unwrap();
    session.run("insert into q2 values (1, 1), (3, 3)").unwrap();
    let rows = |session: &mut Session, sql: &str| {
        let mut rows = row_text(session.run(sql));
        rows.sort();
        rows
    };
    assert_eq!(
        rows(
            &mut session,
            "select * from q2 where (select c1 from q2 order by c1 limit 1) = any (select c1 from q1)"
        ),
        [["1", "1"], ["3", "3"]]
    );
    assert!(rows(
        &mut session,
        "select * from q2 where (select c1 from q2 order by c1 limit 1) != all (select c1 from q1)"
    )
    .is_empty());
    assert_eq!(
        rows(
            &mut session,
            "select * from q2 where (select max(c1) from q1 where q1.c2 = q2.c2) in (select c1 from q1)"
        ),
        [["1", "1"]]
    );
}

/// Go rewrites GROUP BY items, window specifications and arguments, and a
/// GROUP_CONCAT's ORDER BY with the plan-carrying rewriter, so a subquery in
/// any of them is lowered against the plan there. A window ORDER BY integer is
/// a position into the child plan's columns; a PARTITION BY one is a value.
/// Captured from Go TiDB.
#[test]
fn subqueries_in_group_by_window_specs_and_group_concat_order_by() {
    let mut session = Session::new();
    session
        .run("create table t1 (a int, b int, c varchar(10))")
        .unwrap();
    session
        .run("create table t2 (a int, c varchar(10))")
        .unwrap();
    session
        .run("insert into t1 values (1, 1, 'x'), (1, 2, 'y'), (2, 3, 'z')")
        .unwrap();
    session
        .run("insert into t2 values (1, 'p'), (2, 'q')")
        .unwrap();
    assert_eq!(
        row_text(session.run(
            "select (select tt.a from t1 tt order by a desc limit 1) aa, count(distinct b) from t1 group by aa"
        )),
        [["2", "3"]]
    );
    assert_eq!(
        row_text(session.run(
            "select (select c from t2 where t2.a = t1.a) x, count(*) from t1 group by x order by x"
        )),
        [["p", "2"], ["q", "1"]]
    );
    assert_eq!(
        row_text(session.run(
            "select a, sum(b) over (partition by (select c from t2 where t2.a = t1.a) order by b) from t1 order by a, b"
        )),
        [["1", "1"], ["1", "3"], ["2", "3"]]
    );
    assert_eq!(
        row_text(session.run(
            "select a, b, row_number() over (partition by 1 order by 2 desc) from t1 order by a, b"
        )),
        [["1", "1", "3"], ["1", "2", "2"], ["2", "3", "1"]]
    );
    let error = session
        .run("select a, row_number() over (order by 9) from t1")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(
        (error.code, error.message.as_str()),
        (1054, "Unknown column '9' in 'field list'")
    );
    assert_eq!(
        row_text(session.run(
            "select group_concat(c order by (select group_concat(c order by c) from t2 where a=t1.a), c desc) from t1"
        )),
        [["y,x,z"]]
    );
}

/// Go `extractCorrelatedAggFuncs` lifts the innermost aggregates first and
/// reads each one it has seen as NULL inside an enclosing aggregate, so
/// `(select sum(count(a)))` lifts only `count(a)` to the outer query; an
/// aggregate nested in the subquery's own aggregate is 1111. Captured from Go
/// TiDB.
#[test]
fn a_correlated_aggregate_nested_in_an_inner_aggregate_is_lifted_alone() {
    let mut session = Session::new();
    session.run("create table t (a int, b int)").unwrap();
    session.run("insert into t values (1, 2), (3, 4)").unwrap();
    session.run("create table t2 (b int)").unwrap();
    assert_eq!(
        row_text(session.run("select (select sum(count(a))) from t")),
        [["2"]]
    );
    assert_eq!(
        row_text(session.run("select (select sum((select count(a))+sum(a))) from t")),
        [["6"]]
    );
    let error = session
        .run("select (select sum(count(t2.b)) from t2) from t")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1111, "{}", error.message);
}

/// Go `handleScalarSubquery` publishes a correlated subquery of several
/// columns as `row(...)` over the Apply's inner columns, which the outer
/// predicate compares as a row (executor/executor's
/// `(c, d) = (select * from t k where (t.c,t.d) = (c,d))`).
#[test]
fn a_correlated_row_subquery_compares_as_a_row() {
    let mut session = Session::new();
    session.run("create table t (c int, d int)").unwrap();
    session
        .run("insert into t values (1, 1), (1, 3), (2, 1), (2, 3)")
        .unwrap();
    assert_eq!(
        crate::tests_support::row_text(session.run(
            "select * from t where (c, d) = (select * from t k where (t.c,t.d) = (c,d)) order by c, d"
        )),
        [["1", "1"], ["1", "3"], ["2", "1"], ["2", "3"]]
    );
}

/// Go `handleInSubquery`'s collation guard (`collate.CompatibleCollate`, see
/// `TestCollateSubQuery`; dfb1cb4001a's form): the IN-to-join rewrite adds a
/// DISTINCT that groups by the inner key's collation, so incompatible
/// operand collations keep the semi join (gorun-master captures). A row IN
/// compares against the connection collation, which `utf8mb4_bin` matches.
#[test]
fn in_subquery_with_incompatible_collations_stays_a_semi_join() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a varchar(10) COLLATE utf8mb4_bin)").unwrap();
    session.run("CREATE TABLE s (b varchar(10) COLLATE utf8mb4_general_ci)").unwrap();
    session.run("CREATE TABLE s2 (b varchar(10) COLLATE utf8mb4_bin)").unwrap();
    let joins = |session: &mut Session, sql: &str| -> Vec<String> {
        row_text(session.run(&format!("EXPLAIN FORMAT='brief' {sql}")))
            .into_iter()
            .filter(|row| row[0].contains("Join"))
            .map(|row| row[4].clone())
            .collect()
    };
    let plan = joins(&mut session, "SELECT * FROM t WHERE a IN (SELECT b FROM s)");
    assert_eq!(plan, ["semi join, left side:TableReader, equal:[eq(test.t.a, test.s.b)]"], "{plan:?}");
    let plan = joins(&mut session, "SELECT * FROM t WHERE (a, a) IN (SELECT b, b FROM s2)");
    assert_eq!(plan, ["inner join, equal:[eq(test.t.a, test.s2.b)]"], "{plan:?}");
    // The row form checks against the connection collation, not the inner
    // column's: a general_ci inner column still takes the inner join.
    let plan = joins(&mut session, "SELECT * FROM t WHERE (a, a) IN (SELECT b, b FROM s)");
    assert_eq!(plan, ["inner join, equal:[eq(test.t.a, test.s.b)]"], "{plan:?}");
}

/// Go `TestNullAwareLeftOuterSemiJoin` (e510c50c933): a scalar `IN
/// (subquery)` with no other join key becomes a null-aware left outer semi
/// join, whose three-valued answers match `IN`'s; a correlation key, an
/// unbound decorrelated comparison, a mutable key or an Apply keeps the
/// ordinary path. The chunk-boundary and spill reruns of the Go test are not
/// ported.
#[test]
fn scalar_in_becomes_a_null_aware_left_outer_semi_join() {
    let mut session = Session::new();
    for sql in [
        "set tidb_init_chunk_size=1, tidb_hash_join_concurrency=3",
        "create table l(id int primary key, a int, b varchar(10) collate utf8mb4_general_ci, c int)",
        "create table r(a int, b varchar(10) collate utf8mb4_general_ci, c int)",
        "insert into l values (1,1,'a',1),(2,1,'x',1),(3,2,'x',1),(4,null,'a',1),(5,2,null,1),(6,1,'a',null)",
    ] {
        session.run(sql).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    }
    let single = "select a in (select a from r) from l order by id";
    let tuple = "select b, id, (a,b) in (select a,b from r where l.c < r.c) from l order by id";
    let plan = |session: &mut Session, sql: &str| format!("{:?}", row_text(session.run(&format!("explain format='brief' {sql}"))));
    let rows = |session: &mut Session, sql: &str| -> Vec<String> {
        row_text(session.run(sql)).into_iter().map(|row| row.join(" ")).collect()
    };
    // Toggle switch, plan selection, and empty build side.
    session.run("set tidb_enable_null_aware_anti_join=off").unwrap();
    assert!(plan(&mut session, single).contains("CARTESIAN left outer semi join"));
    session.run("set tidb_enable_null_aware_anti_join=on").unwrap();
    assert!(plan(&mut session, single).contains("Null-aware left outer semi join"));
    assert!(plan(&mut session, tuple).contains("Null-aware left outer semi join"));
    assert_eq!(rows(&mut session, single), ["0", "0", "0", "0", "0", "0"]);

    // Non-null build row: single-key and multi-key three-valued matching with collation.
    session.run("insert into r values (1,'A',2)").unwrap();
    assert_eq!(rows(&mut session, single), ["1", "1", "0", "NULL", "0", "1"]);
    assert_eq!(rows(&mut session, tuple), ["a 1 1", "x 2 0", "x 3 0", "a 4 NULL", "NULL 5 0", "a 6 0"]);

    // After decorrelation the second comparison depends on both inputs.
    let mixed_keys = "(l.a,l.c) not in (select r.a,r.c+l.a from r)";
    assert_eq!(
        rows(&mut session, &format!("select {mixed_keys} from l order by id")),
        ["1", "1", "1", "NULL", "1", "NULL"]
    );
    assert_eq!(rows(&mut session, &format!("select id from l where {mixed_keys} order by id")), ["1", "2", "3", "5"]);

    // Build side with NULL rows: IN / NOT IN symmetry and outer-side left cond.
    session.run("insert into r values (null,'z',3)").unwrap();
    let want_single = ["1", "1", "NULL", "NULL", "NULL", "1"];
    assert_eq!(rows(&mut session, single), want_single);
    session.run("set tidb_opt_enable_hash_join=off").unwrap();
    assert_eq!(rows(&mut session, single), want_single);
    session.run("set tidb_opt_enable_hash_join=on").unwrap();
    assert_eq!(rows(&mut session, "select /*+ no_hash_join(l, r) */ a in (select a from r) from l order by id"), want_single);
    assert!(plan(&mut session, "select /*+ merge_join(r@sel_2) */ a in (select a from r) from l")
        .contains("Null-aware left outer semi join"));
    assert!(format!("{:?}", row_text(session.run("show warnings"))).contains("is inapplicable"));
    assert_eq!(
        rows(&mut session, "select a not in (select a from r) from l order by id"),
        ["0", "0", "NULL", "NULL", "NULL", "0"]
    );
    let outer_filter = "select a in (select r.a from r where l.a > 1) from l order by id";
    let filter_plan = plan(&mut session, outer_filter);
    assert!(filter_plan.contains("Null-aware left outer semi join"), "{filter_plan}");
    assert!(filter_plan.contains("left cond:"), "{filter_plan}");
    assert_eq!(rows(&mut session, outer_filter), ["0", "0", "NULL", "0", "NULL", "0"]);

    // Full build side with duplicates and partial NULLs.
    session.run("insert into r values (1,'A',2),(1,null,2),(2,'x',null)").unwrap();
    assert_eq!(rows(&mut session, single), ["1", "1", "1", "NULL", "1", "1"]);
    assert_eq!(
        rows(&mut session, tuple),
        ["a 1 1", "x 2 NULL", "x 3 0", "a 4 NULL", "NULL 5 NULL", "a 6 0"]
    );

    // Fallback paths that must stay off null-aware hash join.
    let ordinary_key = "select l.b in (select r.b from r where r.a=l.a) from l order by id";
    assert!(!plan(&mut session, ordinary_key).contains("Null-aware"));
    assert_eq!(rows(&mut session, ordinary_key), ["1", "NULL", "1", "0", "NULL", "1"]);
    let apply = "select a in (select /*+ no_decorrelate() */ r.a from r where l.c < r.c) from l order by id";
    assert!(plan(&mut session, apply).contains("Apply"));
    assert_eq!(rows(&mut session, apply), ["1", "1", "NULL", "NULL", "NULL", "0"]);
    assert!(!plan(&mut session, "select (a + rand(), b) in (select a,b from r) from l").contains("Null-aware"));

    // Tuple membership.
    for sql in [
        "create table probe_keys(id int, a int, b int)",
        "create table build_keys(a int, b int)",
        "insert into probe_keys values (1,1,1),(2,7,2),(3,3,7),(4,7,7),(5,null,7),(6,7,null)",
        "insert into build_keys values (1,1),(null,2),(3,null)",
    ] {
        session.run(sql).unwrap();
    }
    let q = "select (a,b) in (select a,b from build_keys) from probe_keys";
    assert!(plan(&mut session, q).contains("Null-aware left outer semi join"));
    assert_eq!(rows(&mut session, &format!("{q} order by id")), ["1", "NULL", "NULL", "0", "NULL", "NULL"]);
}
