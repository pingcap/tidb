//! CI collation semantics versus a BINARY override: on a
//! utf8mb4_general_ci column, `=`, LIKE, and DISTINCT all fold case, and
//! `= BINARY 'apple'` restores byte-exact comparison (only the exact-case
//! row matches).

use crate::support::quoted_rows as rows;
use tidb_session::Session;

fn setup(session: &mut Session) {
    session
        .run("create table t (s varchar(8)) charset utf8mb4 collate utf8mb4_general_ci")
        .unwrap();
    session
        .run("insert into t values ('Apple'), ('apple'), ('APPLE')")
        .unwrap();
}

#[test]
fn ci_folding_with_binary_override() {
    let mut session = Session::new();
    setup(&mut session);

    // CI: `=`, LIKE, and DISTINCT all fold case.
    assert_eq!(rows(&mut session, "select s from t where s = 'apple'"), "'Apple';'apple';'APPLE'");
    assert_eq!(rows(&mut session, "select s from t where s like 'apple%'"), "'Apple';'apple';'APPLE'");
    assert_eq!(rows(&mut session, "select distinct s from t"), "'Apple'");

    // BINARY restores byte comparison: only the exact case matches.
    assert_eq!(rows(&mut session, "select s from t where s = binary 'apple'"), "'apple'");
}
