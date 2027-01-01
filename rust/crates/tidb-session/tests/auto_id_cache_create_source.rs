//! `CREATE TABLE ... AUTO_ID_CACHE=1`: Go's 1-vs-non-1 guard is ALTER-only,
//! so a CREATE carrying the option builds a single-point allocator — ids
//! hand out 1, 2, 3 with no batch gaps, and SHOW CREATE prints
//! `/*T![auto_id_cache] AUTO_ID_CACHE=1 */`.

use tidb_session::Session;

use crate::support::{text_lines, text_rows as rows};

#[test]
fn create_with_auto_id_cache_one_allocates_tightly() {
    let mut session = Session::new();
    session
        .run("create table t (id int auto_increment primary key) auto_id_cache=1")
        .unwrap();

    // The single-point allocator hands out consecutive ids.
    session.run("insert into t () values (), (), ()").unwrap();
    assert_eq!(rows(&mut session, "select id from t order by id"), "1;2;3");

    // SHOW CREATE prints the written option back.
    let shown = text_lines(&mut session, "show create table t");
    assert!(
        shown.contains("AUTO_ID_CACHE=1"),
        "the option round-trips: {shown}"
    );
}
