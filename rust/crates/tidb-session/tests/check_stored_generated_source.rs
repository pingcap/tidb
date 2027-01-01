//! A CHECK over a STORED generated column evaluates the RECOMPUTED value:
//! `check (b >= 0)` where b = a * 2 rejects a = -5 (b would be -10) while
//! a = 5 lands with b = 10.

use tidb_session::Session;

use crate::support::tagged_rows as rows;

use crate::support::execute as try_sql;

fn setup(session: &mut Session) {
    crate::support::create_checked_generated(session);
}

#[test]
fn stored_generated_check_evaluates_the_recomputed_value() {
    let mut session = Session::new();
    setup(&mut session);

    // a = 5 -> b = 10: passes.
    assert_eq!(try_sql(&mut session, "insert into t (id, a) values (1, 5)"), "affected 1");

    // a = -5 -> b = -10: violates check (b >= 0).
    let error = try_sql(&mut session, "insert into t (id, a) values (2, -5)");
    assert!(error.contains("is violated"), "{error}");

    // Only the valid row landed.
    assert_eq!(rows(&mut session, "select id, a, b from t"), "i:1|i:5|i:10");
}
