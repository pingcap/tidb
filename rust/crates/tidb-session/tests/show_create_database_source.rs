//! SHOW CREATE DATABASE prints Go's `ConstructResultOfShowCreateDatabase`
//! (show.go:1704-1743): the version-gated `/*!40100 DEFAULT CHARACTER SET`
//! comment, with a non-default collation added before the closing `*/`.

use crate::support::text_rows as strings;
use tidb_session::Session;

#[test]
fn database_ddl_round_trips() {
    let mut session = Session::new();
    session.run("create database app").unwrap();

    assert_eq!(
        strings(&mut session, "show create database app"),
        "app|CREATE DATABASE `app` /*!40100 DEFAULT CHARACTER SET utf8mb4 */"
    );

    session
        .run(
            "create database app2 default character set utf8mb4 \
             collate utf8mb4_general_ci",
        )
        .unwrap();
    assert_eq!(
        strings(&mut session, "show create database app2"),
        "app2|CREATE DATABASE `app2` /*!40100 DEFAULT CHARACTER SET utf8mb4 \
         COLLATE utf8mb4_general_ci */"
    );
}
