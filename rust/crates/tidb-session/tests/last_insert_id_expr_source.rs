//! LAST_INSERT_ID(expr) sets the session's last-insert-id AND evaluates to
//! the value; a later LAST_INSERT_ID() reads it back.

use crate::support::try_tagged as try_sql;
use tidb_session::Session;

#[test]
fn set_and_read_back() {
    let mut session = Session::new();

    // The argument form both stores and returns the value (unsigned).
    assert_eq!(try_sql(&mut session, "select last_insert_id(77)"), "u:77");

    // The next statement reads the stored value.
    assert_eq!(try_sql(&mut session, "select last_insert_id()"), "u:77");
}
