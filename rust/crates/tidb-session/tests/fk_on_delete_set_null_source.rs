//! FK ON DELETE SET NULL: deleting the parent NULLs every child row that
//! referenced it and leaves the others alone.

use tidb_session::Session;

use crate::support::tagged_rows as rows;

fn setup(session: &mut Session) {
    crate::support::create_family(session, "set null");
}

#[test]
fn parent_delete_nulls_referencing_children() {
    let mut session = Session::new();
    setup(&mut session);

    session.run("delete from p where id = 1").unwrap();

    // Children 1 and 2 referenced parent 1 -> NULL; child 3 keeps 2.
    assert_eq!(rows(&mut session, "select id, pid from c order by id"), "i:1|Null;i:2|Null;i:3|i:2");
}
