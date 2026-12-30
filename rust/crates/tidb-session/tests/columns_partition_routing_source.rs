//! RANGE COLUMNS (varchar) and LIST COLUMNS (char) partition routing:
//! rows land by string comparison and list membership respectively, and
//! partition-qualified reads agree.

use crate::support::text_rows as rows;
use tidb_session::Session;

#[test]
fn string_typed_partition_columns_route() {
    let mut session = Session::new();

    session
        .run(
            "create table rc (id int, s varchar(8)) partition by range columns (s) \
             (partition pa values less than ('m'), partition pb values less than ('z'))",
        )
        .unwrap();
    session
        .run("insert into rc values (1, 'apple'), (2, 'xray')")
        .unwrap();
    assert_eq!(rows(&mut session, "select id from rc partition (pa)"), "1");
    assert_eq!(rows(&mut session, "select id from rc partition (pb)"), "2");

    session
        .run(
            "create table lc (id int, c char(2)) partition by list columns (c) \
             (partition px values in ('x'), partition py values in ('y'))",
        )
        .unwrap();
    session.run("insert into lc values (1, 'x'), (2, 'y')").unwrap();
    assert_eq!(rows(&mut session, "select id from lc partition (px)"), "1");
    assert_eq!(rows(&mut session, "select id from lc partition (py)"), "2");
}
