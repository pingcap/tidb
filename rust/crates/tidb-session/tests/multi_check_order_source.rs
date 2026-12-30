//! Multi-CHECK SHOW CREATE ordering: multiple CHECK constraints print in
//! declaration order (`chk_b` before `chk_c`).

use tidb_session::Session;

use crate::support::text_lines as strings;

fn setup(session: &mut Session) {
    crate::support::create_two_checks(session, "enforced");
}

#[test]
fn multi_check_constraints_print_in_declaration_order() {
    let mut session = Session::new();
    setup(&mut session);

    let shown = strings(&mut session, "show create table t");
    let b_pos = shown.find("chk_b").expect("chk_b missing");
    let c_pos = shown.find("chk_c").expect("chk_c missing");
    assert!(b_pos < c_pos, "declaration order preserved: {shown}");
}
