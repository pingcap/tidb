//! The NULL-last ordering idiom: `order by (s is null), s` sends NULL rows
//! to the end even though the natural ascending order would put them first.

use crate::support::quoted_rows as rows;
use tidb_session::Session;

#[test]
fn boolean_expression_orders_nulls_last() {
    let mut session = Session::new();
    session.run("create table t (s varchar(4))").unwrap();
    session.run("insert into t values ('b'), (NULL), ('a'), (NULL)").unwrap();

    assert_eq!(
        rows(&mut session, "select s from t order by (s is null), s"),
        "'a';'b';NULL;NULL",
        "the (is null) key sorts the NULL rows last"
    );
}
