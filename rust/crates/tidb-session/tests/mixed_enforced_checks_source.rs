//! Mixed CHECK enforcement: an ENFORCED constraint refuses violating
//! writes while a NOT ENFORCED sibling on the same table does not — each
//! constraint's state is evaluated independently.

use tidb_session::Session;

use crate::support::text_rows as rows;

fn setup(session: &mut Session) {
    crate::support::create_two_checks(session, "not enforced");
}

#[test]
fn enforced_and_not_enforced_coexist() {
    let mut session = Session::new();
    setup(&mut session);

    // chk_b is enforced: the violating row is refused.
    let error = session
        .run("insert into t values (1, -1, 5)")
        .expect_err("chk_b must refuse the write");
    assert!(error.to_string().contains("'chk_b' is violated"), "{error}");

    // chk_c is NOT enforced: a row violating only chk_c passes.
    session.run("insert into t values (2, 2, 5)").unwrap();
    assert_eq!(rows(&mut session, "select a, b, c from t order by a"), "2|2|5");
}
