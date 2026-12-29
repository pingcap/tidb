//! Pagination and aggregate ordering: the MySQL two-arg `LIMIT off, cnt`
//! and `LIMIT cnt OFFSET off` forms skip+truncate identically, and ORDER BY
//! sorts by a folded aggregate with a group tiebreaker.

use tidb_session::Session;

use crate::support::integer_rows_with_sql as rows;

fn seed(session: &mut Session) {
    session.run("create table t (g int, v int)").unwrap();
    session
        .run("insert into t values (1, 1), (1, 2), (2, 3), (3, 4), (3, 5), (3, 6)")
        .unwrap();
}

#[test]
fn offset_forms_and_aggregate_ordering() {
    let mut session = Session::new();
    seed(&mut session);

    // `LIMIT 2, 3` skips two rows and returns the next three.
    assert_eq!(
        rows(&mut session, "select g, v from t order by v limit 2, 3"),
        "2|3;3|4;3|5"
    );

    // `LIMIT 3 OFFSET 1` is the same skip semantics, other spelling.
    assert_eq!(
        rows(&mut session, "select g, v from t order by v limit 3 offset 1"),
        "1|2;2|3;3|4"
    );

    // ORDER BY an aggregate with an explicit group tiebreaker.
    assert_eq!(
        rows(&mut session, "select g, sum(v) from t group by g order by sum(v) desc, g"),
        "3|Decimal(15);1|Decimal(3);2|Decimal(3)"
    );
}
