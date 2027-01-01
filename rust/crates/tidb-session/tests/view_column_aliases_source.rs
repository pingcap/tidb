//! CREATE VIEW with an explicit column list: the exposed columns carry the
//! aliases (`key_a`, `label`) and SHOW CREATE VIEW round-trips the full
//! definition including the column list.

use crate::support::text_list as strings;
use tidb_session::Session;

use crate::support::quoted_rows as rows;

#[test]
fn aliased_view_columns_and_show_create_view() {
    let mut session = Session::new();
    session
        .run("create table base_t (a int primary key, b varchar(4))")
        .unwrap();
    session.run("insert into base_t values (1, 'x')").unwrap();

    session
        .run("create view v (key_a, label) as select a, b from base_t")
        .unwrap();

    // The aliases expose the base columns.
    assert_eq!(rows(&mut session, "select key_a, label from v"), "1|'x'");

    // SHOW CREATE VIEW round-trips the column list.
    let shown = strings(&mut session, "show create view v");
    assert!(
        shown.iter().any(|row| row.contains("VIEW `v` (`key_a`, `label`)")),
        "{shown:?}"
    );
}
