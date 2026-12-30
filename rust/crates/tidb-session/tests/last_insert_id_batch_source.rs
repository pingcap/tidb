//! LAST_INSERT_ID after a multi-row insert reports the FIRST generated id
//! of the batch (MySQL's batch convention), not the last.

use crate::support::affected_or_tagged;
use tidb_session::Session;

fn setup(session: &mut Session) {
    session
        .run("create table t (id int unsigned auto_increment primary key, v int)")
        .unwrap();
    session.run("insert into t (v) values (1)").unwrap();
}

#[test]
fn multirow_insert_reports_first_generated_id() {
    let mut session = Session::new();
    setup(&mut session);

    // The single insert stamps 1.
    assert_eq!(affected_or_tagged(&mut session, "select last_insert_id()"), "u:1");

    // The three-row insert generates 2, 3, 4; LAST_INSERT_ID stays at 2 —
    // the FIRST id of the batch.
    assert_eq!(affected_or_tagged(&mut session, "insert into t (v) values (2), (3), (4)"), "affected 3");
    assert_eq!(affected_or_tagged(&mut session, "select last_insert_id()"), "u:2");
    assert_eq!(
        affected_or_tagged(&mut session, "select id from t order by id"),
        "u:1;u:2;u:3;u:4"
    );
}
