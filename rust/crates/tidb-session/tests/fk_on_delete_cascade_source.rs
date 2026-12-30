//! FK ON DELETE CASCADE: deleting the parent deletes exactly the children
//! that referenced it.

use tidb_session::Session;

use crate::support::tagged_rows as rows;

fn setup(session: &mut Session) {
    crate::support::create_family(session, "cascade");
}

#[test]
fn parent_delete_cascades_to_children() {
    let mut session = Session::new();
    setup(&mut session);

    session.run("delete from p where id = 1").unwrap();

    // Children 1 and 2 cascade away; child 3 (parent 2) survives.
    assert_eq!(rows(&mut session, "select id, pid from c order by id"), "i:3|i:2");
}
