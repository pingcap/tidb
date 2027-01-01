//! JOIN ... USING (id): the shared column merges (selectable by bare name
//! without a qualifier), rows match on it, and the unmatched outer rows
//! drop out of the inner join.

use crate::right_join_source::setup;
use tidb_session::Session;

use crate::support::tagged_rows as rows;

#[test]
fn using_clause_merges_the_shared_column() {
    let mut session = Session::new();
    setup(&mut session);

    // Qualified per-side names do not exist after USING; bare `id` answers.
    assert_eq!(
        rows(&mut session, "select id, lv, rv from l join r using (id) order by id"),
        "i:1|i:10|i:100"
    );
    // SELECT * shows the merged column once.
    assert_eq!(
        rows(&mut session, "select * from l join r using (id) order by id"),
        "i:1|i:10|i:100"
    );
}
