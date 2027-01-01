//! only_full_group_by (the default sql_mode) refuses a SELECT list column
//! that is neither grouped nor aggregated — Go's ErrFieldInGroupingNotInGroupBy
//! text — while the grouped/aggregate form answers.

use crate::support::try_tagged as try_sql;
use tidb_session::Session;

fn setup(session: &mut Session) {
    session.run("create table t (a int, v int)").unwrap();
    session.run("insert into t values (1, 10), (1, 20)").unwrap();
}

#[test]
fn non_grouped_column_refused() {
    let mut session = Session::new();
    setup(&mut session);

    let error = try_sql(&mut session, "select a, v from t group by a");
    assert!(
        error.contains("not in GROUP BY clause"),
        "{error}"
    );

    // The proper grouped form answers.
    assert_eq!(
        try_sql(&mut session, "select a, sum(v) from t group by a"),
        "i:1|d:30"
    );
}
