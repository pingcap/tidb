//! GROUP_CONCAT forms and BIT aggregates: ORDER BY inside GROUP_CONCAT
//! sorts the joined values and SEPARATOR changes the glue; BIT_AND/BIT_OR/
//! BIT_XOR fold {3,1,2} to 0/3/0.

use crate::support::quoted_rows as rows;
use tidb_session::Session;

fn seed(session: &mut Session) {
    session.run("create table t (g int, v int)").unwrap();
    session.run("insert into t values (1, 3), (1, 1), (1, 2), (2, 5)").unwrap();
}

#[test]
fn group_concat_forms_and_bit_folds() {
    let mut session = Session::new();
    seed(&mut session);

    // ORDER BY inside GROUP_CONCAT sorts each group's joined values.
    assert_eq!(
        rows(
            &mut session,
            "select group_concat(v order by v) from t group by g order by g"
        ),
        "'1,2,3';'5'"
    );

    // SEPARATOR replaces the default comma.
    assert_eq!(
        rows(
            &mut session,
            "select group_concat(v order by v separator ';') from t group by g order by g"
        ),
        "'1;2;3';'5'"
    );

    // BIT folds over {3,1,2}: AND=0, OR=3, XOR=0.
    assert_eq!(
        rows(&mut session, "select bit_and(v), bit_or(v), bit_xor(v) from t where g = 1"),
        "0|3|0"
    );
}
