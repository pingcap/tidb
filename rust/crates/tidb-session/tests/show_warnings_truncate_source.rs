//! `SHOW WARNINGS` after a relaxed-mode truncation: the statement's
//! downgrade reaches the client as `Warning | 1406 | Data too long for
//! column 'b' at row 1`, and `@@warning_count` reports 1.

use crate::support::quoted_list as strings;
use tidb_session::Session;

fn setup(session: &mut Session) {
    session.run("create table t (a int primary key, b varchar(3))").unwrap();
    session.run("set sql_mode = ''").unwrap();
    session.run("insert into t values (1, 'abcdef')").unwrap();
}

#[test]
fn truncation_warning_is_visible_through_show_warnings() {
    let mut session = Session::new();
    setup(&mut session);

    assert_eq!(
        strings(&mut session, "show warnings"),
        vec!["'Warning'|1406|'Data too long for column 'b' at row 1'"]
    );
    // Go's `warning_count` is a TypeStr session variable, and
    // `rewriteSystemVariable` builds its constant from `GetNativeValType`:
    // the value is the STRING '1', which this helper prints quoted.
    assert_eq!(strings(&mut session, "select @@warning_count"), vec!["'1'"]);
}
