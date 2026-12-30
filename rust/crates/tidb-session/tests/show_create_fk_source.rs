//! SHOW CREATE TABLE carries the foreign key definition: the named
//! CONSTRAINT, its REFERENCES clause, and the ON DELETE action — the same
//! text a dump round-trips to re-create the child.

use crate::support::text_lines as strings;
use tidb_session::Session;

fn setup(session: &mut Session) {
    session.run("create table p (a int primary key)").unwrap();
    session
        .run(
            "create table c (x int primary key, pa int, \
             constraint fk_pa foreign key (pa) references p(a) on delete cascade)",
        )
        .unwrap();
}

#[test]
fn show_create_carries_the_fk_definition() {
    let mut session = Session::new();
    setup(&mut session);

    let shown = strings(&mut session, "show create table c");
    assert!(shown.contains("CONSTRAINT `fk_pa` FOREIGN KEY (`pa`) REFERENCES `p` (`a`)"), "{shown}");
    assert!(shown.contains("ON DELETE CASCADE"), "{shown}");
}
