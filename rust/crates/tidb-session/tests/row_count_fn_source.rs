//! ROW_COUNT() reports the previous statement's affected-row count: 2 after
//! a two-row insert, 1 after a single-row update.

use crate::support::affected_or_tagged;
use tidb_session::Session;

#[test]
fn row_count_tracks_the_previous_statement() {
    let mut session = Session::new();
    session
        .run("create table t (id int primary key, v int)")
        .unwrap();

    assert_eq!(
        affected_or_tagged(&mut session, "insert into t values (1, 10), (2, 20)"),
        "affected 2"
    );
    assert_eq!(affected_or_tagged(&mut session, "select row_count()"), "i:2");

    assert_eq!(
        affected_or_tagged(&mut session, "update t set v = 99 where id = 1"),
        "affected 1"
    );
    assert_eq!(affected_or_tagged(&mut session, "select row_count()"), "i:1");
}
