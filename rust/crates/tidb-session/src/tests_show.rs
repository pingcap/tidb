//! The `SHOW` family over a real session, against captured TiDB output.
//!
//! # One capture in here is not a running node, and it is called out inline
//!
//! An INTEGER's display width is dropped from every type a real server
//! prints: `deprecate-integer-display-length` defaults to true, and only
//! `cmd/tidb-server/main.go` copies it into the process-wide
//! `parsertypes.TiDBStrictIntegerDisplayWidth` that `CompactStr` reads. An
//! in-process capture harness never runs that line, so `gorun` prints
//! `int(11)` where `tests/integrationtest/r/explain.result` -- recorded
//! against a real `tidb-server` -- records `int`. The assertions here follow
//! the recording; the few comments that quote `gorun` verbatim say so.
//!
//! `TINYINT(1)` and `ZEROFILL` keep their widths either way, which is Go's
//! own exception for connectors that read `tinyint(1)` as a boolean.

use crate::tests_support::*;
use crate::*;

/// Pinned Go `TestShowStatsExtendedRemoved`: the parser still accepts the
/// statement, but execution returns the feature-removal error verbatim.
#[test]
fn show_stats_extended_reports_the_go_removal_error() {
    let mut session = Session::new();
    let error = session
        .run("SHOW STATS_EXTENDED")
        .expect_err("removed extended statistics must not return rows")
        .to_mysql_error();
    assert_eq!(
        error.message,
        "Extended statistics feature has been removed"
    );
}

/// Each row's values as text, for comparing rows whatever datum form the
/// executor hands back.
fn texts(rows: &[Vec<Datum>]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|row| row.iter().map(|value| datum_text(value).unwrap()).collect())
        .collect()
}

/// SHOW DATABASES and SHOW TABLES, with Go's column naming and ordering.
#[test]
fn show_databases_and_tables() {
    let mut session = Session::new();
    session.run("CREATE TABLE zeta (a BIGINT)").unwrap();
    session.run("CREATE TABLE alpha (a BIGINT)").unwrap();
    session.run("CREATE DATABASE other").unwrap();

    // Go's fetchShowDatabases sorts the names, then moves
    // information_schema to the front; the column is "Database".
    //
    // Go bootstrap and virtual-schema owners include mysql, sys, metrics
    // and performance schemas alongside information_schema and user schemas.
    match session.run_with_columns("SHOW DATABASES").unwrap() {
        StmtOutput::Rows { columns, rows } => {
            assert_eq!(columns[0].0, "Database");
            assert_eq!(
                rows.iter()
                    .map(|row| datum_text(&row[0]).unwrap())
                    .collect::<Vec<_>>(),
                vec![
                    "INFORMATION_SCHEMA".to_owned(),
                    "METRICS_SCHEMA".to_owned(),
                    "PERFORMANCE_SCHEMA".to_owned(),
                    "mysql".to_owned(),
                    "other".to_owned(),
                    "sys".to_owned(),
                    "test".to_owned()
                ]
            );
        }
        other => panic!("expected rows, got {other:?}"),
    }

    // Go `TestShowBasic` / `fetchShowDatabases`: both the schema name and
    // LIKE pattern are folded before the wildcard match.
    match session
        .run_with_columns("SHOW DATABASES LIKE '%SCHEMA'")
        .unwrap()
    {
        StmtOutput::Rows { columns, rows } => {
            assert_eq!(columns[0].0, "Database (%SCHEMA)");
            assert_eq!(
                rows.iter()
                    .map(|row| datum_text(&row[0]).unwrap())
                    .collect::<Vec<_>>(),
                vec!["INFORMATION_SCHEMA", "METRICS_SCHEMA", "PERFORMANCE_SCHEMA"]
            );
        }
        other => panic!("expected rows, got {other:?}"),
    }
    match session
        .run_with_columns("SHOW DATABASES LIKE CONCAT('%', 'SCHEMA')")
        .unwrap()
    {
        StmtOutput::Rows { rows, .. } => {
            assert_eq!(
                rows.iter()
                    .map(|row| datum_text(&row[0]).unwrap())
                    .collect::<Vec<_>>(),
                vec!["INFORMATION_SCHEMA", "METRICS_SCHEMA", "PERFORMANCE_SCHEMA"]
            )
        }
        other => panic!("expected rows, got {other:?}"),
    }
    match session
        .run_with_columns(
            "SHOW DATABASES WHERE `Database` = 'other' OR `Database` LIKE '%SCHEMA'",
        )
        .unwrap()
    {
        StmtOutput::Rows { rows, .. } => assert_eq!(
            rows.iter()
                .map(|row| datum_text(&row[0]).unwrap())
                .collect::<Vec<_>>(),
            vec!["INFORMATION_SCHEMA", "METRICS_SCHEMA", "PERFORMANCE_SCHEMA", "other"]
        ),
        other => panic!("expected rows, got {other:?}"),
    }
    // Go `ShowBaseExtractor.Extract`: a NULL literal's `GetString()` is
    // empty, an exact pattern, so the extractor claims it with an empty
    // `Field()` that `fetchShowDatabases` does not filter on -- every
    // database (local gorun: `show databases like null` answers the same
    // rows as `show databases`).
    match session
        .run_with_columns("SHOW DATABASES LIKE NULL")
        .unwrap()
    {
        StmtOutput::Rows { rows, .. } => assert_eq!(rows.len(), 7),
        other => panic!("expected rows, got {other:?}"),
    }

    // Go names the column Tables_in_<db> and sorts the table names.
    match session.run_with_columns("SHOW TABLES").unwrap() {
        StmtOutput::Rows { columns, rows } => {
            assert_eq!(columns[0].0, "Tables_in_test");
            assert_eq!(
                rows.iter()
                    .map(|row| datum_text(&row[0]).unwrap())
                    .collect::<Vec<_>>(),
                vec!["alpha".to_owned(), "zeta".to_owned()]
            );
        }
        other => panic!("expected rows, got {other:?}"),
    }

    // A computed LIKE operand is a binary-collation Selection over the first
    // virtual column; only Go's literal-pattern extractor lower-cases names.
    match session
        .run_with_columns("SHOW TABLES LIKE CONCAT('%', 'ta')")
        .unwrap()
    {
        StmtOutput::Rows { columns, rows } => {
            assert_eq!(columns[0].0, "Tables_in_test");
            assert_eq!(texts(&rows), vec![vec!["zeta"]]);
        }
        other => panic!("expected rows, got {other:?}"),
    }
    assert!(row_text(session.run("SHOW TABLES LIKE CONCAT('%', 'TA')")).is_empty());
    // Go: the NULL literal is an empty exact field, which filters nothing
    // (local gorun: `show tables like null` lists every table).
    match session.run_with_columns("SHOW TABLES LIKE NULL").unwrap() {
        StmtOutput::Rows { rows, .. } => {
            assert_eq!(texts(&rows), vec![vec!["alpha"], vec!["zeta"]])
        }
        other => panic!("expected rows, got {other:?}"),
    }
    match session
        .run_with_columns("SHOW FULL TABLES LIKE 'alpha'")
        .unwrap()
    {
        StmtOutput::Rows { columns, rows } => {
            assert_eq!(columns[0].0, "Tables_in_test (alpha)");
            assert_eq!(columns[1].0, "Table_type");
            assert_eq!(texts(&rows), vec![vec!["alpha", "BASE TABLE"]]);
        }
        other => panic!("expected rows, got {other:?}"),
    }
    match session
        .run_with_columns("SHOW TABLES WHERE Tables_in_test = 'alpha'")
        .unwrap()
    {
        StmtOutput::Rows { rows, .. } => {
            assert_eq!(texts(&rows), vec![vec!["alpha"]])
        }
        other => panic!("expected rows, got {other:?}"),
    }
    match session
        .run_with_columns(
            "SHOW FULL TABLES WHERE Table_type = 'BASE TABLE' AND Tables_in_test LIKE 'z%'",
        )
        .unwrap()
    {
        StmtOutput::Rows { rows, .. } => {
            assert_eq!(texts(&rows), vec![vec!["zeta", "BASE TABLE"]])
        }
        other => panic!("expected rows, got {other:?}"),
    }

    // SHOW TABLES IN <db> reports that schema, and an empty one is empty.
    match session.run_with_columns("SHOW TABLES IN other").unwrap() {
        StmtOutput::Rows { columns, rows } => {
            assert_eq!(columns[0].0, "Tables_in_other");
            assert!(rows.is_empty());
        }
        other => panic!("expected rows, got {other:?}"),
    }
    // An unknown schema is Go's ErrBadDB.
    crate::tests_support::assert_err(
        session.run("SHOW TABLES IN nope"),
        1049,
        "Unknown database 'nope'",
    );
}

/// SHOW COLUMNS / DESCRIBE, with Go's ColDesc field names and key flags.
#[test]
fn show_columns_and_describe() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, code VARCHAR(8) UNIQUE, \
                 tag VARCHAR(4), v BIGINT, KEY tag_idx (tag))",
        )
        .unwrap();

    let describe = |session: &mut Session, sql: &str| match session
        .run_with_columns(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
    {
        StmtOutput::Rows { columns, rows } => (
            columns
                .into_iter()
                .map(|(name, _)| name)
                .collect::<Vec<_>>(),
            rows.into_iter()
                .map(|row| {
                    row.iter()
                        .map(|value| match value {
                            Datum::Null => "NULL".to_owned(),
                            other => datum_text(other).unwrap_or_default(),
                        })
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
        ),
        other => panic!("expected rows, got {other:?}"),
    };

    let (names, rows) = describe(&mut session, "SHOW COLUMNS FROM t");
    assert_eq!(names, ["Field", "Type", "Null", "Key", "Default", "Extra"]);
    assert_eq!(
        rows,
        vec![
            // A handle primary key is NOT NULL and PRI, as Go marks it.
            vec!["id", "bigint", "NO", "PRI", "NULL", ""],
            // A column that is the whole of a unique index is UNI.
            vec!["code", "varchar(8)", "YES", "UNI", "NULL", ""],
            // A column leading a non-unique index is MUL.
            vec!["tag", "varchar(4)", "YES", "MUL", "NULL", ""],
            // An unindexed column has no key flag.
            vec!["v", "bigint", "YES", "", "NULL", ""],
        ]
    );

    assert_eq!(
        describe(&mut session, "SHOW COLUMNS FROM t LIKE CONCAT('c', 'ode')").1,
        vec![vec!["code", "varchar(8)", "YES", "UNI", "NULL", ""]]
    );
    assert_eq!(
        describe(&mut session, "SHOW COLUMNS FROM t LIKE 'CODE'").1,
        vec![vec!["code", "varchar(8)", "YES", "UNI", "NULL", ""]]
    );
    assert!(
        describe(&mut session, "SHOW COLUMNS FROM t LIKE CONCAT('CODE', '')")
            .1
            .is_empty()
    );
    assert_eq!(
        describe(
            &mut session,
            "SHOW COLUMNS FROM t WHERE Field IN ('id', 'v') AND Type LIKE 'bigint%'",
        )
        .1,
        vec![
            vec!["id", "bigint", "NO", "PRI", "NULL", ""],
            vec!["v", "bigint", "YES", "", "NULL", ""],
        ]
    );
    // Go: the NULL literal is an empty exact field, which filters nothing.
    assert_eq!(
        describe(&mut session, "SHOW COLUMNS FROM t LIKE NULL").1,
        describe(&mut session, "SHOW COLUMNS FROM t").1
    );

    // Go reports auto_increment in Extra; captured from TiDB's DESCRIBE:
    // [[id bigint(20) NO PRI <nil> auto_increment] [v bigint(20) YES  <nil> ]]
    // -- `gorun` spells the width; a real server drops it (see the module doc).
    session
        .run("CREATE TABLE ai (id BIGINT AUTO_INCREMENT PRIMARY KEY, v BIGINT)")
        .unwrap();
    assert_eq!(
        describe(&mut session, "DESCRIBE ai").1,
        vec![
            vec!["id", "bigint", "NO", "PRI", "NULL", "auto_increment"],
            vec!["v", "bigint", "YES", "", "NULL", ""],
        ]
    );

    // A column's stored DEFAULT shows in the Default column.
    session
        .run("CREATE TABLE withdef (a BIGINT DEFAULT 7, b VARCHAR(4) DEFAULT 'zz')")
        .unwrap();
    assert_eq!(
        describe(&mut session, "DESCRIBE withdef").1,
        vec![
            vec!["a", "bigint", "YES", "", "7", ""],
            vec!["b", "varchar(4)", "YES", "", "zz", ""],
        ]
    );

    // DESCRIBE parses to the same node and answers identically.
    assert_eq!(describe(&mut session, "DESCRIBE t"), (names.clone(), rows));
    assert_eq!(describe(&mut session, "DESC t").0, names);

    // Another schema's table is reachable by qualifying the FROM.
    session.run("CREATE DATABASE other").unwrap();
    session.run("USE other").unwrap();
    assert_eq!(describe(&mut session, "SHOW COLUMNS FROM test.t").0, names);

    // Go's DESCRIBE takes an optional column, which narrows the output.
    session.run("USE test").unwrap();
    let (_, one) = describe(&mut session, "DESCRIBE t code");
    assert_eq!(
        one,
        vec![vec!["code", "varchar(8)", "YES", "UNI", "NULL", ""]]
    );

    // An unknown table is an error, not empty output.
    assert!(session.run("SHOW COLUMNS FROM nope").is_err());
}

/// SHOW FULL COLUMNS, checked against a capture from real TiDB
/// (`SHOW FULL COLUMNS FROM t` over `create table t (a int, b
/// varchar(20))`):
/// `[a int(11) <nil> YES  <nil>  select,insert,update,references ]` -- the
/// width is `gorun`'s; a real server prints `int` (see the module doc).
/// `[b varchar(20) utf8mb4_bin YES  <nil>  select,insert,update,references ]`
#[test]
fn show_full_columns() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a INT, b VARCHAR(20))")
        .unwrap();

    let (names, rows) = match session
        .run_with_columns("SHOW FULL COLUMNS FROM t")
        .unwrap()
    {
        StmtOutput::Rows { columns, rows } => (
            columns
                .into_iter()
                .map(|(name, _)| name)
                .collect::<Vec<_>>(),
            rows.into_iter()
                .map(|row| {
                    row.iter()
                        .map(|value| match value {
                            Datum::Null => "NULL".to_owned(),
                            other => datum_text(other).unwrap_or_default(),
                        })
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
        ),
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(
        names,
        [
            "Field",
            "Type",
            "Collation",
            "Null",
            "Key",
            "Default",
            "Extra",
            "Privileges",
            "Comment",
        ]
    );
    assert_eq!(
        rows,
        vec![
            // A numeric column's Collation is NULL.
            vec![
                "a",
                "int",
                "NULL",
                "YES",
                "",
                "NULL",
                "",
                "select,insert,update,references",
                "",
            ],
            // A string column's Collation is its own collation name.
            vec![
                "b",
                "varchar(20)",
                "utf8mb4_bin",
                "YES",
                "",
                "NULL",
                "",
                "select,insert,update,references",
                "",
            ],
        ]
    );
}

/// SHOW CREATE TABLE, checked against output captured from real TiDB by
/// running the same DDL through `pkg/executor/test/showtest` and printing
/// `show create table`. Every expectation below is that captured text.
#[test]
fn show_create_table() {
    let mut session = Session::new();
    let create = |session: &mut Session, sql: &str, name: &str| {
        session.run(sql).unwrap();
        match session
            .run_with_columns(&format!("SHOW CREATE TABLE {name}"))
            .unwrap()
        {
            StmtOutput::Rows { columns, rows } => {
                assert_eq!(
                    columns.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(),
                    ["Table", "Create Table"]
                );
                assert_eq!(datum_text(&rows[0][0]).unwrap(), name);
                datum_text(&rows[0][1]).unwrap()
            }
            other => panic!("expected rows, got {other:?}"),
        }
    };

    // Captured from TiDB verbatim.
    assert_eq!(
        create(
            &mut session,
            "create table t1 (id bigint primary key, code varchar(8) unique, \
                 tag varchar(4), v bigint, key tag_idx (tag))",
            "t1"
        ),
        "CREATE TABLE `t1` (\n  \
             `id` bigint NOT NULL,\n  \
             `code` varchar(8) DEFAULT NULL,\n  \
             `tag` varchar(4) DEFAULT NULL,\n  \
             `v` bigint DEFAULT NULL,\n  \
             PRIMARY KEY (`id`) /*T![clustered_index] CLUSTERED */,\n  \
             KEY `tag_idx` (`tag`),\n  \
             UNIQUE KEY `code` (`code`)\n\
             ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
    );

    assert_eq!(
        create(
            &mut session,
            "create table t2 (a bigint default 7, b varchar(4) default 'zz', \
                 c bigint not null, d bigint)",
            "t2"
        ),
        "CREATE TABLE `t2` (\n  \
             `a` bigint DEFAULT '7',\n  \
             `b` varchar(4) DEFAULT 'zz',\n  \
             `c` bigint NOT NULL,\n  \
             `d` bigint DEFAULT NULL\n\
             ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
    );

    assert_eq!(
        create(
            &mut session,
            "create table t4 (a bigint, b bigint, key ab (a,b))",
            "t4"
        ),
        "CREATE TABLE `t4` (\n  \
             `a` bigint DEFAULT NULL,\n  \
             `b` bigint DEFAULT NULL,\n  \
             KEY `ab` (`a`,`b`)\n\
             ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
    );

    // Index order: table constraints first, then inline ones in column
    // order -- also captured from TiDB.
    assert_eq!(
        create(
            &mut session,
            "create table x1 (a bigint unique, b bigint unique, key kb (b))",
            "x1"
        ),
        "CREATE TABLE `x1` (\n  \
             `a` bigint DEFAULT NULL,\n  \
             `b` bigint DEFAULT NULL,\n  \
             KEY `kb` (`b`),\n  \
             UNIQUE KEY `a` (`a`),\n  \
             UNIQUE KEY `b` (`b`)\n\
             ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
    );

    // An index written WITHOUT a name is named after its first column, and a
    // collision appends `_2` (Go `GetName4AnonymousIndex`). Captured with
    // `rust/difftests/gorun`: this engine used to call them `idx_1`/`idx_2`,
    // which is the name a duplicate-key error prints and the name
    // `DROP INDEX` needs.
    assert_eq!(
        create(
            &mut session,
            "create table n2 (a bigint, b bigint, unique key (a, b))",
            "n2"
        ),
        "CREATE TABLE `n2` (\n  \
             `a` bigint DEFAULT NULL,\n  \
             `b` bigint DEFAULT NULL,\n  \
             UNIQUE KEY `a` (`a`,`b`)\n\
             ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
    );
    assert_eq!(
        create(
            &mut session,
            "create table n3 (a bigint, b bigint, unique key (a), key (a))",
            "n3"
        ),
        "CREATE TABLE `n3` (\n  \
             `a` bigint DEFAULT NULL,\n  \
             `b` bigint DEFAULT NULL,\n  \
             UNIQUE KEY `a` (`a`),\n  \
             KEY `a_2` (`a`)\n\
             ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
    );

    // A string primary key is now a clustered common handle, so this
    // matches TiDB's captured output exactly. The previous commit
    // reported NONCLUSTERED, truthfully, because no common handle
    // existed then.
    assert_eq!(
        create(
            &mut session,
            "create table t3 (k varchar(10) primary key)",
            "t3"
        ),
        "CREATE TABLE `t3` (\n  \
             `k` varchar(10) NOT NULL,\n  \
             PRIMARY KEY (`k`) /*T![clustered_index] CLUSTERED */\n\
             ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
    );

    // A COMPOSITE clustered primary key prints ONE line, marked CLUSTERED.
    // It used to print two -- one from the handle offsets and one from the
    // index list, the second wrongly NONCLUSTERED -- which is not valid SQL.
    let composite = create(
        &mut session,
        "create table c1 (a int, b int, c int, primary key (a, b))",
        "c1",
    );
    assert_eq!(
        composite.matches("PRIMARY KEY").count(),
        1,
        "exactly one primary key clause: {composite}"
    );
    assert!(
        composite.contains("PRIMARY KEY (`a`,`b`) /*T![clustered_index] CLUSTERED */"),
        "{composite}"
    );
    assert!(!composite.contains("NONCLUSTERED"), "{composite}");

    // AUTO_INCREMENT, captured from TiDB verbatim.
    assert_eq!(
        create(
            &mut session,
            "create table a1 (id bigint auto_increment primary key, v bigint)",
            "a1"
        ),
        "CREATE TABLE `a1` (\n  \
             `id` bigint NOT NULL AUTO_INCREMENT,\n  \
             `v` bigint DEFAULT NULL,\n  \
             PRIMARY KEY (`id`) /*T![clustered_index] CLUSTERED */\n\
             ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
    );

    // An unknown table is an error, and another schema is reachable.
    assert!(session.run("SHOW CREATE TABLE nope").is_err());
    session.run("CREATE DATABASE other").unwrap();
    session.run("USE other").unwrap();
    assert!(session.run("SHOW CREATE TABLE test.t1").is_ok());
}

/// information_schema, checked against output captured from a running
/// TiDB: the column lists and the values for the same table definition.
#[test]
fn information_schema() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE t (id BIGINT AUTO_INCREMENT PRIMARY KEY, \
                 code VARCHAR(8) UNIQUE, v BIGINT DEFAULT 7)",
        )
        .unwrap();

    let query = |session: &mut Session, sql: &str| match session.run_with_columns(sql).unwrap() {
        StmtOutput::Rows { columns, rows } => (
            columns
                .into_iter()
                .map(|(name, _)| name)
                .collect::<Vec<_>>(),
            rows.into_iter()
                .map(|row| {
                    row.iter()
                        .map(|value| match value {
                            Datum::Null => "<nil>".to_owned(),
                            Datum::Int(v) => v.to_string(),
                            other => datum_text(other).unwrap_or_default(),
                        })
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
        ),
        other => panic!("expected rows, got {other:?}"),
    };

    // SCHEMATA: captured column list, and a row per schema.
    let (names, rows) = query(&mut session, "SELECT * FROM information_schema.schemata");
    assert_eq!(
        names,
        [
            "CATALOG_NAME",
            "SCHEMA_NAME",
            "DEFAULT_CHARACTER_SET_NAME",
            "DEFAULT_COLLATION_NAME",
            "SQL_PATH",
            "TIDB_PLACEMENT_POLICY_NAME"
        ]
    );
    // Captured: [def INFORMATION_SCHEMA utf8mb4 utf8mb4_bin <nil> <nil>]
    assert_eq!(
        rows[0],
        vec![
            "def",
            "INFORMATION_SCHEMA",
            "utf8mb4",
            "utf8mb4_bin",
            "<nil>",
            "<nil>"
        ]
    );
    assert!(rows.iter().any(|row| row[1] == "test"));

    // TABLES: the captured 28-column list, and the captured values.
    let (names, rows) = query(&mut session, "SELECT * FROM information_schema.tables");
    assert_eq!(names.len(), 28, "the captured TABLES column count");
    assert_eq!(names[0], "TABLE_CATALOG");
    assert_eq!(names[27], "TIDB_STORAGE_CLASS");
    let row = rows.iter().find(|row| row[2] == "t").expect("table t");
    // Captured: def test t BASE TABLE InnoDB 10 Compact ...
    assert_eq!(
        &row[..7],
        ["def", "test", "t", "BASE TABLE", "InnoDB", "10", "Compact"]
    );
    assert_eq!(row[17], "utf8mb4_bin", "TABLE_COLLATION");
    assert_eq!(row[22], "NOT_SHARDED(PK_IS_HANDLE)");
    assert_eq!(row[23], "CLUSTERED");
    assert_eq!(row[25], "Normal");

    // COLUMNS: the captured 22-column list and per-column values.
    let (names, rows) = query(&mut session, "SELECT * FROM information_schema.columns");
    assert_eq!(names.len(), 22, "the captured COLUMNS column count");
    assert_eq!(names[4], "ORDINAL_POSITION");
    assert_eq!(names[21], "SRS_ID");
    let of = |name: &str| {
        rows.iter()
            .find(|row| row[2] == "t" && row[3] == name)
            .expect("column")
            .clone()
    };
    // Captured: def test t id 1 <nil> NO bigint <nil> <nil> 19 0 <nil>
    //           <nil> <nil> bigint(20) PRI auto_increment ...
    let id = of("id");
    assert_eq!(
        &id[..8],
        ["def", "test", "t", "id", "1", "<nil>", "NO", "bigint"]
    );
    assert_eq!(
        &id[8..15],
        ["<nil>", "<nil>", "19", "0", "<nil>", "<nil>", "<nil>"]
    );
    assert_eq!(
        &id[15..19],
        [
            "bigint",
            "PRI",
            "auto_increment",
            "select,insert,update,references"
        ]
    );
    // Captured: code ... 8 32 <nil> <nil> <nil> utf8mb4 utf8mb4_bin
    //           varchar(8) UNI
    let code = of("code");
    assert_eq!(code[7], "varchar");
    assert_eq!(
        &code[8..16],
        [
            "8",
            "32",
            "<nil>",
            "<nil>",
            "<nil>",
            "utf8mb4",
            "utf8mb4_bin",
            "varchar(8)"
        ]
    );
    assert_eq!(code[16], "UNI");
    // Captured: v ... 7 YES bigint, no key
    let v = of("v");
    assert_eq!(v[5], "7", "COLUMN_DEFAULT");
    assert_eq!(v[6], "YES");
    assert_eq!(v[16], "");

    // A projected column is named as WRITTEN, which is captured TiDB
    // behavior: `select table_name ...` reports `table_name`, while
    // `select TABLE_NAME ...` reports `TABLE_NAME`.
    assert_eq!(
        query(
            &mut session,
            "SELECT table_name FROM information_schema.tables"
        )
        .0,
        ["table_name"]
    );
    assert_eq!(
        query(
            &mut session,
            "SELECT TABLE_NAME FROM information_schema.tables"
        )
        .0,
        ["TABLE_NAME"]
    );
    // A bare name works while that schema is current.
    session.run("USE information_schema").unwrap();
    assert_eq!(
        query(&mut session, "SELECT schema_name FROM schemata").0,
        ["schema_name"]
    );

    // ENGINES is Go's single fixed row (`setDataFromEngines`).
    assert_eq!(
        query(&mut session, "SELECT * FROM information_schema.engines").1,
        [[
            "InnoDB",
            "DEFAULT",
            "Supports transactions, row-level locking, and foreign keys",
            "YES",
            "YES",
            "YES",
        ]]
    );
}

/// KEY_COLUMN_USAGE, STATISTICS, TABLE_CONSTRAINTS and
/// REFERENTIAL_CONSTRAINTS -- the introspection tables JDBC/ORM drivers
/// query -- checked against output captured from a running TiDB for a
/// table with a BIGINT primary key, a UNIQUE column, and a two-column
/// plain KEY.
#[test]
fn information_schema_jdbc_tables() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, u INT UNIQUE, a INT, b INT, \
                 KEY idx_ab (a, b))",
        )
        .unwrap();

    let query = |session: &mut Session, sql: &str| match session.run_with_columns(sql).unwrap() {
        StmtOutput::Rows { columns, rows } => (
            columns
                .into_iter()
                .map(|(name, _)| name)
                .collect::<Vec<_>>(),
            rows.into_iter()
                .map(|row| {
                    row.iter()
                        .map(|value| match value {
                            Datum::Null => "<nil>".to_owned(),
                            Datum::Int(v) => v.to_string(),
                            other => datum_text(other).unwrap_or_default(),
                        })
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
        ),
        other => panic!("expected rows, got {other:?}"),
    };

    // KEY_COLUMN_USAGE: captured header, and one row per PRIMARY/UNIQUE
    // column -- the plain KEY idx_ab does not appear here.
    let (names, rows) = query(
        &mut session,
        "SELECT * FROM information_schema.key_column_usage WHERE table_schema = 'test'",
    );
    assert_eq!(
        names,
        [
            "CONSTRAINT_CATALOG",
            "CONSTRAINT_SCHEMA",
            "CONSTRAINT_NAME",
            "TABLE_CATALOG",
            "TABLE_SCHEMA",
            "TABLE_NAME",
            "COLUMN_NAME",
            "ORDINAL_POSITION",
            "POSITION_IN_UNIQUE_CONSTRAINT",
            "REFERENCED_TABLE_SCHEMA",
            "REFERENCED_TABLE_NAME",
            "REFERENCED_COLUMN_NAME",
        ]
    );
    assert_eq!(rows.len(), 2, "PRIMARY and u, not idx_ab");
    // Captured: [def test PRIMARY def test t id 1 1 <nil> <nil> <nil>]
    assert_eq!(
        rows[0],
        ["def", "test", "PRIMARY", "def", "test", "t", "id", "1", "1", "<nil>", "<nil>", "<nil>"]
    );
    // Captured: [def test u def test t u 1 <nil> <nil> <nil> <nil>]
    assert_eq!(
        rows[1],
        ["def", "test", "u", "def", "test", "t", "u", "1", "<nil>", "<nil>", "<nil>", "<nil>"]
    );

    // STATISTICS: captured header, and one row per indexed column
    // (PRIMARY, then idx_ab's two columns, then u), matching SHOW INDEX's
    // population under this table's own column set.
    let (names, rows) = query(
        &mut session,
        "SELECT * FROM information_schema.statistics WHERE table_schema = 'test'",
    );
    assert_eq!(
        names,
        [
            "TABLE_CATALOG",
            "TABLE_SCHEMA",
            "TABLE_NAME",
            "NON_UNIQUE",
            "INDEX_SCHEMA",
            "INDEX_NAME",
            "SEQ_IN_INDEX",
            "COLUMN_NAME",
            "COLLATION",
            "CARDINALITY",
            "SUB_PART",
            "PACKED",
            "NULLABLE",
            "INDEX_TYPE",
            "COMMENT",
            "INDEX_COMMENT",
            "IS_VISIBLE",
            "Expression",
        ]
    );
    assert_eq!(rows.len(), 4);
    // Captured: [def test t 0 test PRIMARY 1 id A 0 <nil> <nil>  BTREE   YES <nil>]
    assert_eq!(
        rows[0],
        [
            "def", "test", "t", "0", "test", "PRIMARY", "1", "id", "A", "0", "<nil>", "<nil>", "",
            "BTREE", "", "", "YES", "<nil>"
        ]
    );
    // Captured: [def test t 1 test idx_ab 1 a A 0 <nil> <nil> YES BTREE   YES <nil>]
    assert_eq!(
        rows[1],
        [
            "def", "test", "t", "1", "test", "idx_ab", "1", "a", "A", "0", "<nil>", "<nil>", "YES",
            "BTREE", "", "", "YES", "<nil>"
        ]
    );
    assert_eq!(rows[2][6], "2", "idx_ab's second column, SEQ_IN_INDEX");
    assert_eq!(rows[2][7], "b");
    // Captured: [def test t 0 test u 1 u A 0 <nil> <nil> YES BTREE   YES <nil>]
    assert_eq!(
        rows[3],
        [
            "def", "test", "t", "0", "test", "u", "1", "u", "A", "0", "<nil>", "<nil>", "YES",
            "BTREE", "", "", "YES", "<nil>"
        ]
    );

    // TABLE_CONSTRAINTS: captured header, one row per PRIMARY/UNIQUE
    // constraint (not per column).
    let (names, rows) = query(
        &mut session,
        "SELECT * FROM information_schema.table_constraints WHERE table_schema = 'test'",
    );
    assert_eq!(
        names,
        [
            "CONSTRAINT_CATALOG",
            "CONSTRAINT_SCHEMA",
            "CONSTRAINT_NAME",
            "TABLE_SCHEMA",
            "TABLE_NAME",
            "CONSTRAINT_TYPE",
        ]
    );
    assert_eq!(
        rows,
        vec![
            vec!["def", "test", "PRIMARY", "test", "t", "PRIMARY KEY"],
            vec!["def", "test", "u", "test", "t", "UNIQUE"],
        ]
    );

    // REFERENTIAL_CONSTRAINTS: captured header, always empty in this
    // tier (no foreign keys).
    let (names, rows) = query(
        &mut session,
        "SELECT * FROM information_schema.referential_constraints",
    );
    assert_eq!(
        names,
        [
            "CONSTRAINT_CATALOG",
            "CONSTRAINT_SCHEMA",
            "CONSTRAINT_NAME",
            "UNIQUE_CONSTRAINT_CATALOG",
            "UNIQUE_CONSTRAINT_SCHEMA",
            "UNIQUE_CONSTRAINT_NAME",
            "MATCH_OPTION",
            "UPDATE_RULE",
            "DELETE_RULE",
            "TABLE_NAME",
            "REFERENCED_TABLE_NAME",
        ]
    );
    assert!(rows.is_empty());

    // A WHERE filter runs through the ordinary plan path.
    let (_, rows) = query(
            &mut session,
            "SELECT * FROM information_schema.statistics WHERE table_name = 't' AND index_name = 'idx_ab'",
        );
    assert_eq!(rows.len(), 2);
}

/// Go `infoschema_reader.go`'s per-index readers, `executor/
/// infoschema_reader.test`'s cases read back through a fresh session: a
/// prefix key part's `SUB_PART`, an expression part's `NULL` column name and
/// expression, a common handle's clustered PRIMARY, a partial index's
/// predicate, and `POSITION_IN_UNIQUE_CONSTRAINT` (1 only for the integer
/// handle and foreign keys).
#[test]
fn information_schema_index_readers_follow_go() {
    let mut session = Session::new();
    let rows = |session: &mut Session, sql: &str| row_text(session.run(sql));
    session.run("create table t (c text)").unwrap();
    session
        .run("alter table t add index idx_t (c(16))")
        .unwrap();
    assert_eq!(
        rows(
            &mut session,
            "select sub_part from information_schema.statistics where table_name = 't'"
        ),
        vec![vec!["16"]]
    );
    session
        .run("create table e (a int, b int, key ke ((a + b)))")
        .unwrap();
    assert_eq!(
        rows(
            &mut session,
            "select column_name, expression from information_schema.statistics where table_name = 'e'"
        ),
        vec![vec!["NULL", "`a` + `b`"]]
    );
    session.run("set tidb_enable_clustered_index = on").unwrap();
    session
        .run("create table t_common (a varchar(64) primary key, b int)")
        .unwrap();
    session
        .run("set tidb_enable_clustered_index = default")
        .unwrap();
    assert_eq!(
        rows(
            &mut session,
            "select key_name, clustered from information_schema.tidb_indexes where table_name = 't_common'"
        ),
        vec![vec!["PRIMARY", "YES"]]
    );
    assert_eq!(
        rows(
            &mut session,
            "select constraint_name, position_in_unique_constraint from information_schema.key_column_usage where table_name = 't_common'"
        ),
        vec![vec!["PRIMARY", "NULL"]]
    );
    session
        .run("create table p (col1 int primary key, col2 int, key idx(col2) where col1 > 100)")
        .unwrap();
    assert_eq!(
        rows(
            &mut session,
            "select table_name, predicate from information_schema.tidb_indexes where predicate is not null"
        ),
        vec![vec!["p", "`col1` > 100"]]
    );
    assert_eq!(
        rows(
            &mut session,
            "select constraint_name, position_in_unique_constraint from information_schema.key_column_usage where table_name = 'p'"
        ),
        vec![vec!["PRIMARY", "1"]]
    );
}

/// Go `TableRowStatsCache` over the in-process statistics: after ANALYZE,
/// `TABLE_ROWS` is the analyzed count, `DATA_LENGTH` the fixed widths per
/// row plus the variable columns' histogram sizes, `INDEX_LENGTH` the local
/// indexes' column lengths; a sequence is one row; a generated column
/// reports its expression.
#[test]
fn information_schema_tables_report_statistics_sizes_and_sequences() {
    let mut session = Session::new();
    let rows = |session: &mut Session, sql: &str| row_text(session.run(sql));
    session
        .run("CREATE TABLE t (a int, b int, c varchar(5), primary key(a), index idx(c)) PARTITION BY RANGE (a) (PARTITION p0 VALUES LESS THAN (6), PARTITION p1 VALUES LESS THAN (11), PARTITION p2 VALUES LESS THAN (16))")
        .unwrap();
    session
        .run("insert into t(a, b, c) values(1, 2, 'c'), (7, 3, 'd'), (12, 4, 'e')")
        .unwrap();
    session.run("analyze table t").unwrap();
    assert_eq!(
        rows(
            &mut session,
            "select table_rows, avg_row_length, data_length, index_length from information_schema.tables where table_name = 't'"
        ),
        vec![vec!["3", "18", "54", "6"]]
    );
    assert_eq!(
        rows(
            &mut session,
            "select partition_name, table_rows from information_schema.partitions where table_name = 't' order by partition_name"
        ),
        vec![vec!["p0", "1"], vec!["p1", "1"], vec!["p2", "1"]]
    );
    session
        .run("CREATE SEQUENCE seq2 start = -9 minvalue -10 maxvalue 10 increment -1 cache 15")
        .unwrap();
    assert_eq!(
        rows(
            &mut session,
            "select table_type, engine, table_rows, table_collation from information_schema.tables where table_name = 'seq2'"
        ),
        vec![vec!["SEQUENCE", "InnoDB", "1", "utf8mb4_bin"]]
    );
    session
        .run("CREATE TABLE test_gc_read(a int primary key, b int, c int as (a+b), d int as (a*b) stored)")
        .unwrap();
    assert_eq!(
        rows(
            &mut session,
            "select column_name, generation_expression from information_schema.columns where table_name = 'test_gc_read' order by ordinal_position"
        ),
        vec![
            vec!["a", ""],
            vec!["b", ""],
            vec!["c", "`a` + `b`"],
            vec!["d", "`a` * `b`"],
        ]
    );
}

/// `SHOW TABLE STATUS`, checked against captured TiDB output -- the
/// 18-column header GUI clients read to list a schema.
///
/// NOT MODELLED, and reported the way Go reports an absent value rather
/// than invented: every size and count is 0, which is also what TiDB
/// answers without a statistics tier, and the three timestamps are NULL
/// because this tier stores none.
#[test]
fn show_table_status() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (a BIGINT PRIMARY KEY, b VARCHAR(10))")
        .unwrap();
    session.run("CREATE TABLE u (x BIGINT)").unwrap();
    session.run("INSERT INTO t VALUES (1,'p'),(2,'q')").unwrap();

    match session.run_with_columns("SHOW TABLE STATUS").unwrap() {
        StmtOutput::Rows { columns, .. } => assert_eq!(
            columns
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            [
                "Name",
                "Engine",
                "Version",
                "Row_format",
                "Rows",
                "Avg_row_length",
                "Data_length",
                "Max_data_length",
                "Index_length",
                "Data_free",
                "Auto_increment",
                "Create_time",
                "Update_time",
                "Check_time",
                "Collation",
                "Checksum",
                "Create_options",
                "Comment",
            ]
        ),
        other => panic!("expected rows, got {other:?}"),
    }

    // Captured: one row per table, with the engine, version, row format
    // and collation TiDB reports.
    let rows = row_text(session.run("SHOW TABLE STATUS"));
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[0][0], "t");
    assert_eq!(rows[1][0], "u");
    assert_eq!(rows[0][1], "InnoDB");
    assert_eq!(rows[0][2], "10");
    assert_eq!(rows[0][3], "Compact");
    assert_eq!(rows[0][14], "utf8mb4_bin");
    // Captured: Auto_increment is NULL for a table with no auto column.
    assert_eq!(rows[0][10], "NULL");

    // Captured: the LIKE filter narrows to one table.
    let filtered = row_text(session.run("SHOW TABLE STATUS LIKE 't'"));
    assert_eq!(filtered.len(), 1, "{filtered:?}");
    assert_eq!(filtered[0][0], "t");
    assert_eq!(
        row_text(session.run("SHOW TABLE STATUS LIKE 'T'"))[0][0],
        "t"
    );
    assert_eq!(
        row_text(session.run("SHOW TABLE STATUS LIKE CONCAT('u', '')"))[0][0],
        "u"
    );
    // Go: the NULL literal is an empty exact field, which filters nothing
    // (local gorun: `show table status like null` lists the table).
    let names = |rows: Vec<Vec<String>>| rows.into_iter().map(|row| row[0].clone()).collect::<Vec<_>>();
    assert_eq!(
        names(row_text(session.run("SHOW TABLE STATUS LIKE NULL"))),
        names(row_text(session.run("SHOW TABLE STATUS")))
    );
    assert!(row_text(session.run("SHOW TABLE STATUS LIKE CONCAT('T', '')")).is_empty());

    // A table with an auto column reports its next value there.
    session
        .run("CREATE TABLE g (id BIGINT AUTO_INCREMENT PRIMARY KEY, v BIGINT)")
        .unwrap();
    session.run("INSERT INTO g (v) VALUES (1), (2)").unwrap();
    let auto = row_text(session.run("SHOW TABLE STATUS LIKE 'g'"));
    assert_eq!(auto[0][10], "3", "{auto:?}");

    // The WHERE form filters the same virtual rows.
    let named = row_text(session.run("SHOW TABLE STATUS WHERE Name = 'u'"));
    assert_eq!(named.len(), 1, "{named:?}");
    assert_eq!(named[0][0], "u");
}

/// Table comments are catalog metadata: CREATE/ALTER persist them, CREATE
/// LIKE copies them, and both metadata statements expose the stored value.
#[test]
fn table_comments_round_trip_through_ddl_and_metadata() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE commented (a INT) COMMENT = 'created'")
        .unwrap();
    assert!(show_create(&mut session, "commented").ends_with(" COMMENT='created'"));
    assert_eq!(
        row_text(session.run("SHOW TABLE STATUS LIKE 'commented'"))[0][17],
        "created"
    );
    let info_comment = match session
        .run_with_columns("SELECT * FROM information_schema.tables")
        .unwrap()
    {
        StmtOutput::Rows { rows, .. } => rows
            .iter()
            .find(|row| datum_text(&row[2]).as_deref() == Some("commented"))
            .and_then(|row| datum_text(&row[20]))
            .expect("table comment row"),
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(info_comment, "created");

    session
        .run("ALTER TABLE commented COMMENT = 'altered'")
        .unwrap();
    assert!(show_create(&mut session, "commented").ends_with(" COMMENT='altered'"));
    session.run("CREATE TABLE copied LIKE commented").unwrap();
    assert!(show_create(&mut session, "copied").ends_with(" COMMENT='altered'"));

    let too_long = "x".repeat(2049);
    session
        .run("SET SESSION sql_mode = 'STRICT_TRANS_TABLES'")
        .unwrap();
    let strict = session
        .run(&format!(
            "CREATE TABLE too_long (a INT) COMMENT = '{too_long}'"
        ))
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(strict.code, 1628);
    assert_eq!(
        strict.message,
        "Comment for table 'too_long' is too long (max = 2048)"
    );

    session.run("SET SESSION sql_mode = ''").unwrap();
    session
        .run(&format!(
            "CREATE TABLE truncated (a INT) COMMENT = '{too_long}'"
        ))
        .unwrap();
    assert_eq!(
        warnings_of(&session),
        vec![(
            1628,
            "Comment for table 'truncated' is too long (max = 2048)".to_owned()
        )]
    );
    assert_eq!(
        row_text(session.run("SHOW TABLE STATUS LIKE 'truncated'"))[0][17].len(),
        2048
    );
}

/// `SHOW INDEX` / `SHOW KEYS`, checked against captured TiDB output --
/// the full 17-column header and one row per index column.
#[test]
fn show_index_reports_each_index_column() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE t (a BIGINT PRIMARY KEY, b VARCHAR(10), c BIGINT, \
                 UNIQUE KEY ub (b), KEY bc (b,c))",
        )
        .unwrap();

    match session.run_with_columns("SHOW INDEX FROM t").unwrap() {
        StmtOutput::Rows { columns, .. } => assert_eq!(
            columns
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            [
                "Table",
                "Non_unique",
                "Key_name",
                "Seq_in_index",
                "Column_name",
                "Collation",
                "Cardinality",
                "Sub_part",
                "Packed",
                "Null",
                "Index_type",
                "Comment",
                "Index_comment",
                "Visible",
                "Expression",
                "Clustered",
                "Global",
            ]
        ),
        other => panic!("expected rows, got {other:?}"),
    }

    // Captured: the clustered primary key first, then each index in
    // definition order, one row per index column with its 1-based
    // position. Non_unique is 0 for a unique index.
    let rows = row_text(session.run("SHOW INDEX FROM t"));
    let summary: Vec<Vec<&str>> = rows
        .iter()
        .map(|row| {
            vec![
                row[1].as_str(),  // Non_unique
                row[2].as_str(),  // Key_name
                row[3].as_str(),  // Seq_in_index
                row[4].as_str(),  // Column_name
                row[9].as_str(),  // Null
                row[15].as_str(), // Clustered
            ]
        })
        .collect();
    assert_eq!(
        summary,
        [
            ["0", "PRIMARY", "1", "a", "", "YES"],
            ["0", "ub", "1", "b", "YES", "NO"],
            ["1", "bc", "1", "b", "YES", "NO"],
            ["1", "bc", "2", "c", "YES", "NO"],
        ]
    );
    // Captured: SHOW KEYS is the same statement.
    assert_eq!(row_text(session.run("SHOW KEYS FROM t")), rows);

    // SHOW INDEX has no predicate extractor in Go. LIKE is therefore a
    // Selection over the first virtual output column (`Table`), while WHERE
    // can address the complete 17-column result.
    assert_eq!(
        row_text(session.run("SHOW INDEX FROM t LIKE CONCAT('t', '')")),
        rows
    );
    assert!(row_text(session.run("SHOW INDEX FROM t LIKE 'bc'")).is_empty());
    assert!(row_text(session.run("SHOW INDEX FROM t LIKE 'T'")).is_empty());
    assert!(row_text(session.run("SHOW INDEX FROM t LIKE NULL")).is_empty());
    let filtered =
        row_text(session.run("SHOW INDEX FROM t WHERE Key_name = 'bc' AND Seq_in_index = 2"));
    assert_eq!(filtered.len(), 1, "{filtered:?}");
    assert_eq!(filtered[0][2], "bc");
    assert_eq!(filtered[0][3], "2");
}

/// `SHOW STATUS` of a session no server hosts: the columns are
/// `Variable_name` and `Value`, and the rows are Go's default provider's
/// (`statusvar.go`) -- the plaintext `Ssl_*` family, the connect-attrs
/// counters and `tidb_keys_examined`. The server's own providers
/// (`Compression*`, `Uptime`, `Ssl_server_*`) register with the server.
/// LIKE and WHERE filter the rows, and GLOBAL scope drops the session-only
/// `tidb_keys_examined`.
#[test]
fn show_status() {
    let mut session = Session::new();

    // Captured: COLUMNS [Variable_name Value], ROW [Ssl_cipher ].
    match session
        .run_with_columns("SHOW STATUS LIKE 'Ssl_cipher'")
        .unwrap()
    {
        StmtOutput::Rows { columns, rows } => {
            assert_eq!(
                columns
                    .iter()
                    .map(|(name, _)| name.as_str())
                    .collect::<Vec<_>>(),
                ["Variable_name", "Value"]
            );
            assert_eq!(rows.len(), 1);
            assert_eq!(datum_text(&rows[0][0]).unwrap(), "Ssl_cipher");
            assert_eq!(datum_text(&rows[0][1]).unwrap(), "");
        }
        other => panic!("expected rows, got {other:?}"),
    }
    assert_eq!(
        row_text(session.run("SHOW GLOBAL STATUS LIKE 'Ssl%'")),
        [
            ["Ssl_cipher", ""],
            ["Ssl_cipher_list", ""],
            ["Ssl_verify_mode", "0"],
            ["Ssl_version", ""],
        ]
    );
    assert_eq!(
        row_text(session.run("SHOW STATUS WHERE Variable_name = 'Ssl_verify_mode'")),
        [["Ssl_verify_mode", "0"]]
    );
    // GLOBAL scope drops the session-only row, and SESSION is the unscoped
    // spelling.
    let session_rows = row_text(session.run("SHOW SESSION STATUS"));
    assert!(
        session_rows.iter().any(|row| row[0] == "tidb_keys_examined"),
        "{session_rows:?}"
    );
    let global_rows = row_text(session.run("SHOW GLOBAL STATUS"));
    assert!(
        global_rows.iter().all(|row| row[0] != "tidb_keys_examined"),
        "{global_rows:?}"
    );
    assert!(
        global_rows
            .iter()
            .any(|row| row[0] == "Performance_schema_session_connect_attrs_lost"),
        "{global_rows:?}"
    );
}

/// `SHOW CHARSET`, `SHOW ENGINES`, and `SHOW COLLATION`, checked against
/// a mock-TiDB capture: 7 SHOW CHARSET rows, one InnoDB SHOW ENGINES row,
/// and 15 SHOW COLLATION rows (LIKE 'utf8mb4%' narrows to 5).
#[test]
fn show_charset_engines_collation() {
    let mut session = Session::new();

    assert_eq!(
        row_text(session.run("SHOW CHARSET")),
        [
            ["ascii", "US ASCII", "ascii_bin", "1"],
            ["binary", "binary", "binary", "1"],
            [
                "gb18030",
                "China National Standard GB18030",
                "gb18030_chinese_ci",
                "4"
            ],
            [
                "gbk",
                "Chinese Internal Code Specification",
                "gbk_chinese_ci",
                "2"
            ],
            ["latin1", "Latin1", "latin1_bin", "1"],
            ["utf8", "UTF-8 Unicode", "utf8_bin", "3"],
            ["utf8mb4", "UTF-8 Unicode", "utf8mb4_bin", "4"],
        ]
    );

    assert_eq!(
        row_text(session.run("SHOW ENGINES")),
        [[
            "InnoDB",
            "DEFAULT",
            "Supports transactions, row-level locking, and foreign keys",
            "YES",
            "YES",
            "YES",
        ]]
    );

    let collation_rows = row_text(session.run("SHOW COLLATION"));
    assert_eq!(collation_rows.len(), 15);
    assert_eq!(
        collation_rows[0],
        ["ascii_bin", "ascii", "65", "Yes", "Yes", "1", "PAD SPACE"]
    );
    assert_eq!(
        collation_rows[1],
        ["binary", "binary", "63", "Yes", "Yes", "1", "NO PAD"]
    );

    assert_eq!(
        row_text(session.run("SHOW COLLATION LIKE 'utf8mb4%'")),
        [
            [
                "utf8mb4_0900_ai_ci",
                "utf8mb4",
                "255",
                "",
                "Yes",
                "0",
                "NO PAD"
            ],
            [
                "utf8mb4_0900_bin",
                "utf8mb4",
                "309",
                "",
                "Yes",
                "1",
                "NO PAD"
            ],
            [
                "utf8mb4_bin",
                "utf8mb4",
                "46",
                "Yes",
                "Yes",
                "1",
                "PAD SPACE"
            ],
            [
                "utf8mb4_general_ci",
                "utf8mb4",
                "45",
                "",
                "Yes",
                "1",
                "PAD SPACE"
            ],
            [
                "utf8mb4_unicode_ci",
                "utf8mb4",
                "224",
                "",
                "Yes",
                "8",
                "PAD SPACE"
            ],
        ]
    );

    assert_eq!(
        row_text(session.run("SHOW CHARSET WHERE Charset = 'utf8'")),
        [["utf8", "UTF-8 Unicode", "utf8_bin", "3"]]
    );
    assert_eq!(
        row_text(session.run("SHOW COLLATION WHERE Charset = 'binary'")),
        [["binary", "binary", "63", "Yes", "Yes", "1", "NO PAD"]]
    );
    assert_eq!(
        row_text(session.run("SHOW ENGINES WHERE Engine = 'InnoDB'")),
        [[
            "InnoDB",
            "DEFAULT",
            "Supports transactions, row-level locking, and foreign keys",
            "YES",
            "YES",
            "YES",
        ]]
    );
    assert!(row_text(session.run("SHOW ENGINES LIKE 'MyISAM'")).is_empty());
}

/// `tidb_enable_fast_analyze` names a feature TiDB v7.5.0 REMOVED: turning it
/// on is accepted and warned about, turning it off is silent, and `SET GLOBAL`
/// warns the same way. Captured through `gorun` (see
/// `Session::warn_removed_feature_var`).
#[test]
fn setting_a_removed_feature_switch_on_warns() {
    let mut session = Session::new();

    session
        .run("SET @@session.tidb_enable_fast_analyze = 1")
        .unwrap();
    let expected = vec![vec![
        "Warning".to_owned(),
        "1105".to_owned(),
        "the fast analyze feature has already been removed in TiDB v7.5.0, so this will have \
         no effect"
            .to_owned(),
    ]];
    assert_eq!(row_text(session.run("SHOW WARNINGS")), expected);

    session
        .run("SET @@session.tidb_enable_fast_analyze = 0")
        .unwrap();
    assert!(row_text(session.run("SHOW WARNINGS")).is_empty());

    session
        .run("SET GLOBAL tidb_enable_fast_analyze = ON")
        .unwrap();
    assert_eq!(row_text(session.run("SHOW WARNINGS")), expected);
}

#[test]
fn show_warnings() {
    let mut session = Session::new();
    session
        .apply_set("SET tidb_enable_noop_functions = 'WARN'")
        .unwrap();
    session.run("CREATE TABLE t (a BIGINT, b BIGINT)").unwrap();
    session.run("INSERT INTO t VALUES (1, 1)").unwrap();

    // Captured: the warning the statement raised, as Level/Code/Message.
    session.run("SELECT a FROM t LOCK IN SHARE MODE").unwrap();
    let expected = vec![vec![
        "Warning".to_owned(),
        "1235".to_owned(),
        "function LOCK IN SHARE MODE has only noop implementation in tidb now, use \
             tidb_enable_noop_functions to enable these functions"
            .to_owned(),
    ]];
    assert_eq!(row_text(session.run("SHOW WARNINGS")), expected);
    // Captured: SHOW WARNINGS does not consume what it reports.
    assert_eq!(row_text(session.run("SHOW WARNINGS")), expected);
    match session.run_with_columns("SHOW WARNINGS").unwrap() {
        StmtOutput::Rows { columns, .. } => assert_eq!(
            columns
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            ["Level", "Code", "Message"]
        ),
        other => panic!("expected rows, got {other:?}"),
    }
    // Captured: a warning is not an error, so SHOW ERRORS is empty.
    assert!(row_text(session.run("SHOW ERRORS")).is_empty());

    // Captured: the buffer belongs to the last statement, so an ordinary
    // statement empties it.
    session.run("SELECT a FROM t").unwrap();
    assert!(row_text(session.run("SHOW WARNINGS")).is_empty());

    // Captured: a failed statement leaves its own error in the buffer,
    // which both SHOW WARNINGS and SHOW ERRORS report.
    session
        .apply_set("SET tidb_enable_noop_functions = 'OFF'")
        .unwrap();
    assert!(session.run("SELECT a FROM t LOCK IN SHARE MODE").is_err());
    let reported = row_text(session.run("SHOW WARNINGS"));
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0][0], "Error");
    assert_eq!(reported[0][1], "1235");
    assert_eq!(row_text(session.run("SHOW ERRORS")), reported);

    // Captured: the count form reports a single count column.
    match session.run_with_columns("SHOW COUNT(*) WARNINGS").unwrap() {
        StmtOutput::Rows { columns, rows } => {
            assert_eq!(columns[0].0, "Count");
            assert_eq!(rows, vec![vec![Datum::Int(1)]]);
        }
        other => panic!("expected rows, got {other:?}"),
    }

    // Go `buildShow`: LIKE is a selection on `Level` and WHERE one over the
    // rows, and neither consumes the warnings they read.
    assert_eq!(
        row_text(session.run("SHOW WARNINGS WHERE Code = 1235")),
        reported
    );
    assert_eq!(row_text(session.run("SHOW WARNINGS LIKE 'Err%'")), reported);
    assert!(row_text(session.run("SHOW WARNINGS WHERE Level = 'Warning'")).is_empty());
    assert_eq!(
        row_text(session.run("SHOW ERRORS WHERE Message LIKE '%SHARE%'")),
        reported
    );
}

/// Captured from TiDB (`pkg/executor` mock store): `SHOW FULL COLUMNS`,
/// `SHOW CREATE TABLE` and `information_schema.columns` over one table
/// carrying every string form, so a `VARBINARY` is distinguishable from a
/// `VARCHAR` at every metadata surface.
#[test]
fn charset_and_collation_metadata_surfaces() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE t1 (\
                 c_varchar VARCHAR(10), c_char CHAR(10), \
                 c_varbinary VARBINARY(10), c_binary BINARY(3), \
                 c_blob BLOB, c_text TEXT, c_tinytext TINYTEXT, c_longblob LONGBLOB, \
                 c_vc_cs VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci, \
                 c_vc_bin VARCHAR(10) BINARY, \
                 c_enum ENUM('a','B'), c_set SET('a','B'), c_int INT)",
        )
        .unwrap();

    // SHOW FULL COLUMNS: the type text and the Collation cell, which is NULL
    // for every binary-charset column and for the integer one.
    let (_, rows) = query_text(&mut session, "SHOW FULL COLUMNS FROM t1");
    let types_and_collations: Vec<(String, String)> = rows
        .iter()
        .map(|row| (row[1].clone(), row[2].clone()))
        .collect();
    assert_eq!(
        types_and_collations,
        vec![
            ("varchar(10)".to_owned(), "utf8mb4_bin".to_owned()),
            ("char(10)".to_owned(), "utf8mb4_bin".to_owned()),
            ("varbinary(10)".to_owned(), "<nil>".to_owned()),
            ("binary(3)".to_owned(), "<nil>".to_owned()),
            ("blob".to_owned(), "<nil>".to_owned()),
            ("text".to_owned(), "utf8mb4_bin".to_owned()),
            ("tinytext".to_owned(), "utf8mb4_bin".to_owned()),
            ("longblob".to_owned(), "<nil>".to_owned()),
            ("varchar(10)".to_owned(), "utf8mb4_general_ci".to_owned()),
            ("varchar(10)".to_owned(), "utf8mb4_bin".to_owned()),
            ("enum('a','B')".to_owned(), "utf8mb4_bin".to_owned()),
            ("set('a','B')".to_owned(), "utf8mb4_bin".to_owned()),
            ("int".to_owned(), "<nil>".to_owned()),
        ]
    );

    // SHOW CREATE TABLE: only the column whose collation differs from the
    // table's prints a COLLATE clause.
    let create = show_create(&mut session, "t1");
    assert!(
        create.contains("`c_varbinary` varbinary(10) DEFAULT NULL"),
        "{create}"
    );
    assert!(
        create.contains("`c_binary` binary(3) DEFAULT NULL"),
        "{create}"
    );
    assert!(create.contains("`c_blob` blob DEFAULT NULL"), "{create}");
    assert!(create.contains("`c_text` text DEFAULT NULL"), "{create}");
    assert!(
        create.contains("`c_vc_cs` varchar(10) COLLATE utf8mb4_general_ci DEFAULT NULL"),
        "{create}"
    );
    assert!(
        create.contains("`c_vc_bin` varchar(10) DEFAULT NULL"),
        "{create}"
    );
    assert!(
        create.ends_with(") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"),
        "{create}"
    );

    // information_schema.columns: the character length, the octet length
    // (which scales by the charset's bytes per character), and the
    // charset/collation names -- NULL for a binary-charset column.
    let (_, rows) = query_text(
        &mut session,
        "SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, CHARACTER_OCTET_LENGTH, \
             CHARACTER_SET_NAME, COLLATION_NAME FROM information_schema.columns \
             WHERE table_name = 't1'",
    );
    assert_eq!(
        rows,
        vec![
            vec!["c_varchar", "varchar", "10", "40", "utf8mb4", "utf8mb4_bin"],
            vec!["c_char", "char", "10", "40", "utf8mb4", "utf8mb4_bin"],
            vec!["c_varbinary", "varbinary", "10", "10", "<nil>", "<nil>"],
            vec!["c_binary", "binary", "3", "3", "<nil>", "<nil>"],
            vec!["c_blob", "blob", "65535", "65535", "<nil>", "<nil>"],
            vec![
                "c_text",
                "text",
                "65535",
                "262140",
                "utf8mb4",
                "utf8mb4_bin"
            ],
            vec![
                "c_tinytext",
                "tinytext",
                "255",
                "1020",
                "utf8mb4",
                "utf8mb4_bin"
            ],
            vec![
                "c_longblob",
                "longblob",
                "4294967295",
                "4294967295",
                "<nil>",
                "<nil>"
            ],
            vec![
                "c_vc_cs",
                "varchar",
                "10",
                "40",
                "utf8mb4",
                "utf8mb4_general_ci"
            ],
            vec!["c_vc_bin", "varchar", "10", "40", "utf8mb4", "utf8mb4_bin"],
            vec!["c_enum", "enum", "1", "4", "utf8mb4", "utf8mb4_bin"],
            vec!["c_set", "set", "3", "12", "utf8mb4", "utf8mb4_bin"],
            vec!["c_int", "int", "<nil>", "<nil>", "<nil>", "<nil>"],
        ]
    );
}

/// `NUMERIC_PRECISION`, `NUMERIC_SCALE` and `DATETIME_PRECISION` across every
/// type that has one, on all three metadata surfaces.
///
/// ABSENT and ZERO are different answers here. `FLOAT`/`DOUBLE` report a
/// precision and NO scale, `YEAR` and `DATE` report neither cell, and a
/// temporal type reports its fractional-second digits in a THIRD cell. Go
/// reaches all of that from one if-chain in `dataForColumnsInTable`
/// (`pkg/executor/infoschema_reader.go`) over `getNumericPrecision` plus
/// `mysql.GetDefaultFieldLengthAndDecimal`, which is why an unwritten
/// `DECIMAL` reports 10,0 while a written `DECIMAL(20,4)` reports 20,4.
///
/// The unsigned pairs are Go's too: BIGINT UNSIGNED widens 19 -> 20, and
/// MEDIUMINT UNSIGNED widens 7 -> 8 (MySQL bug 69042, reproduced on purpose).
#[test]
fn numeric_and_temporal_precision_surfaces() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE t3 (\
                 c_tiny TINYINT, c_small SMALLINT, c_medium MEDIUMINT, \
                 c_medium_u MEDIUMINT UNSIGNED, c_int INT, c_big BIGINT, \
                 c_big_u BIGINT UNSIGNED, \
                 c_dec DECIMAL, c_dec_md DECIMAL(20,4), \
                 c_float FLOAT, c_float_md FLOAT(10,3), c_double DOUBLE, \
                 c_bit BIT, c_bit8 BIT(8), c_year YEAR, \
                 c_date DATE, c_datetime DATETIME, c_datetime3 DATETIME(3), \
                 c_ts TIMESTAMP NULL, c_time TIME(6))",
        )
        .unwrap();

    let (_, rows) = query_text(
        &mut session,
        "SELECT COLUMN_NAME, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE, \
             DATETIME_PRECISION FROM information_schema.columns WHERE table_name = 't3'",
    );
    assert_eq!(
        rows,
        vec![
            vec!["c_tiny", "tinyint", "3", "0", "<nil>"],
            vec!["c_small", "smallint", "5", "0", "<nil>"],
            vec!["c_medium", "mediumint", "7", "0", "<nil>"],
            vec!["c_medium_u", "mediumint", "8", "0", "<nil>"],
            vec!["c_int", "int", "10", "0", "<nil>"],
            vec!["c_big", "bigint", "19", "0", "<nil>"],
            vec!["c_big_u", "bigint", "20", "0", "<nil>"],
            vec!["c_dec", "decimal", "10", "0", "<nil>"],
            vec!["c_dec_md", "decimal", "20", "4", "<nil>"],
            vec!["c_float", "float", "12", "<nil>", "<nil>"],
            vec!["c_float_md", "float", "10", "3", "<nil>"],
            vec!["c_double", "double", "22", "<nil>", "<nil>"],
            vec!["c_bit", "bit", "1", "0", "<nil>"],
            vec!["c_bit8", "bit", "8", "0", "<nil>"],
            vec!["c_year", "year", "<nil>", "<nil>", "<nil>"],
            vec!["c_date", "date", "<nil>", "<nil>", "<nil>"],
            vec!["c_datetime", "datetime", "<nil>", "<nil>", "0"],
            vec!["c_datetime3", "datetime", "<nil>", "<nil>", "3"],
            vec!["c_ts", "timestamp", "<nil>", "<nil>", "0"],
            vec!["c_time", "time", "<nil>", "<nil>", "6"],
        ]
    );

    // The two PRINTED-type surfaces must keep agreeing with each other while
    // the cells above change: SHOW COLUMNS and SHOW CREATE TABLE both spell
    // the width, which the DATA_TYPE cell above never does.
    let (_, rows) = query_text(&mut session, "SHOW COLUMNS FROM t3");
    assert_eq!(
        rows.iter().map(|row| row[1].clone()).collect::<Vec<_>>(),
        vec![
            "tinyint",
            "smallint",
            "mediumint",
            "mediumint unsigned",
            "int",
            "bigint",
            "bigint unsigned",
            "decimal(10,0)",
            "decimal(20,4)",
            "float",
            "float(10,3)",
            "double",
            // `year(4)` keeps its width: the display-width deprecation covers
            // the INTEGER types only (oracle: `tests/integrationtest/r`).
            "bit(1)",
            "bit(8)",
            "year(4)",
            "date",
            "datetime",
            "datetime(3)",
            "timestamp",
            "time(6)",
        ]
    );
    let create = show_create(&mut session, "t3");
    for spelling in [
        "`c_medium_u` mediumint unsigned",
        "`c_big_u` bigint unsigned",
        "`c_dec` decimal(10,0)",
        "`c_dec_md` decimal(20,4)",
        "`c_float` float",
        "`c_float_md` float(10,3)",
        "`c_bit` bit(1)",
        "`c_datetime3` datetime(3)",
        "`c_time` time(6)",
    ] {
        assert!(
            create.contains(spelling),
            "{spelling} missing from {create}"
        );
    }
}

/// Captured from TiDB over `... DEFAULT CHARSET=latin1`: the table tail
/// reports latin1/latin1_bin, a column whose charset differs prints the full
/// `CHARACTER SET ... COLLATE ...` pair, and `CHARACTER SET binary` on a
/// VARCHAR reports a `varbinary`. The octet length follows the charset:
/// latin1 is 1 byte per character, utf8mb4 is 4.
#[test]
fn table_default_charset_flows_into_every_surface() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE t2 (a VARCHAR(10), b VARCHAR(10) CHARACTER SET utf8mb4, \
                 c VARCHAR(10) CHARACTER SET latin1, d VARCHAR(10) CHARACTER SET binary) \
                 DEFAULT CHARSET=latin1",
        )
        .unwrap();

    let (_, rows) = query_text(&mut session, "SHOW FULL COLUMNS FROM t2");
    assert_eq!(
        rows.iter()
            .map(|row| (row[1].clone(), row[2].clone()))
            .collect::<Vec<_>>(),
        vec![
            ("varchar(10)".to_owned(), "latin1_bin".to_owned()),
            ("varchar(10)".to_owned(), "utf8mb4_bin".to_owned()),
            ("varchar(10)".to_owned(), "latin1_bin".to_owned()),
            ("varbinary(10)".to_owned(), "<nil>".to_owned()),
        ]
    );

    assert_eq!(
        show_create(&mut session, "t2"),
        "CREATE TABLE `t2` (\n  \
             `a` varchar(10) DEFAULT NULL,\n  \
             `b` varchar(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL,\n  \
             `c` varchar(10) DEFAULT NULL,\n  \
             `d` varbinary(10) DEFAULT NULL\n\
             ) ENGINE=InnoDB DEFAULT CHARSET=latin1 COLLATE=latin1_bin"
    );

    let (_, rows) = query_text(
        &mut session,
        "SELECT COLUMN_NAME, CHARACTER_MAXIMUM_LENGTH, CHARACTER_OCTET_LENGTH, \
             CHARACTER_SET_NAME, COLLATION_NAME FROM information_schema.columns \
             WHERE table_name = 't2'",
    );
    assert_eq!(
        rows,
        vec![
            vec!["a", "10", "10", "latin1", "latin1_bin"],
            vec!["b", "10", "40", "utf8mb4", "utf8mb4_bin"],
            vec!["c", "10", "10", "latin1", "latin1_bin"],
            vec!["d", "10", "10", "<nil>", "<nil>"],
        ]
    );

    // SHOW TABLE STATUS reports the table's own collation.
    let (_, rows) = query_text(&mut session, "SHOW TABLE STATUS LIKE 't2'");
    assert_eq!(rows[0][14], "latin1_bin");
}

/// A non-UTF-8 byte string is rejected by a utf8mb4 column and accepted by a
/// binary one -- the write-path consequence of the column carrying a real
/// charset. Captured: TiDB answers 1366 "Incorrect string value '\xFF' for
/// column 'b'" for the utf8mb4 column and stores `0xFFFE7A` in the binary one.
#[test]
fn a_utf8mb4_column_validates_its_bytes_and_a_binary_column_does_not() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t (b VARCHAR(20), vb VARBINARY(20))")
        .unwrap();
    crate::tests_support::assert_err(
        session.run("INSERT INTO t (b) VALUES (x'FFFE7A')"),
        1366,
        "Incorrect string value '\\xFF' for column 'b'",
    );
    session
        .run("INSERT INTO t (vb) VALUES (x'FFFE7A')")
        .unwrap();
    assert_eq!(
        query_text(&mut session, "SELECT HEX(vb) FROM t").1,
        vec![vec!["FFFE7A".to_owned()]]
    );
}

/// Every cell a served `information_schema` table produces must have the
/// Datum kind its DECLARED column type can hold, or the chunk write panics.
///
/// This is the invariant that `STATISTICS.NON_UNIQUE` broke: Go declares it
/// `varchar(1)` and writes the string "1"/"0"
/// (`setDataForStatisticsInTable`), and building it as an integer only
/// showed up once the declared types stopped being "LongLong or VarString".
#[test]
fn every_information_schema_cell_matches_its_declared_column_type() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE t (id BIGINT PRIMARY KEY, u INT UNIQUE, a INT, b VARCHAR(8), \
             KEY idx_ab (a, b))",
        )
        .unwrap();
    session.run("CREATE VIEW v AS SELECT id FROM t").unwrap();

    for name in tidb_infoschema::infoschema_meta::served_table_names() {
        let columns = tidb_infoschema::infoschema_meta::table_schema(name)
            .expect("a served table has a schema");
        let answer = session.run_with_columns(&format!("SELECT * FROM information_schema.{name}"));
        // Go refuses to scan CLUSTER_LOG without a time range
        // (`memtable_reader.go:450`); that refusal is its answer.
        if name.eq_ignore_ascii_case("CLUSTER_LOG") {
            assert!(
                format!("{answer:?}").contains("denied to scan logs, please specified the start time"),
                "{name}: {answer:?}"
            );
            continue;
        }
        // An embedded session has no process HTTP owner for live config
        // retrieval (the boundary `cluster_metadata_config_refuses_captured_
        // runtime_rows` pins), and Go itself answers TIKV_STORE_STATUS with
        // "pd http client unavailable" when there is no PD (as it does the
        // hot-region and region tables), the summary tables with their
        // metrics queries' "pd unavailable", an unfiltered TABLE_STORAGE_STATS
        // by asking for a TABLE_SCHEMA filter and an unbounded
        // TIDB_HOT_REGIONS_HISTORY by asking for a time range.
        if [
            "CLUSTER_CONFIG",
            "TIKV_STORE_STATUS",
            "INSPECTION_SUMMARY",
            "TABLE_STORAGE_STATS",
            "METRICS_SUMMARY",
            "METRICS_SUMMARY_BY_LABEL",
            "TIDB_HOT_REGIONS",
            "TIDB_HOT_REGIONS_HISTORY",
            "TIKV_REGION_PEERS",
            "TIKV_REGION_STATUS",
        ]
        .iter()
        .any(|refusing| name.eq_ignore_ascii_case(refusing))
        {
            if answer.is_err() {
                continue;
            }
        }
        let rows = answer.unwrap_or_else(|error| panic!("{name} did not answer: {error:?}"));
        let StmtOutput::Rows {
            columns: reported,
            rows,
        } = rows
        else {
            panic!("{name} did not return rows");
        };
        assert_eq!(
            reported.len(),
            columns.len(),
            "{name} reported a different arity than it declares"
        );
        for row in &rows {
            for (cell, (column_name, field_type)) in row.iter().zip(&columns) {
                let numeric = matches!(
                    field_type.code(),
                    tidb_datatype::FieldTypeCode::Long
                        | tidb_datatype::FieldTypeCode::LongLong
                        | tidb_datatype::FieldTypeCode::Double
                );
                match cell {
                    Datum::Null => {}
                    Datum::Int(_) | Datum::UInt(_) | Datum::Real(_) => assert!(
                        numeric,
                        "{name}.{column_name} is declared {:?} but a row holds {cell:?}",
                        field_type.code()
                    ),
                    Datum::Bytes(_) | Datum::String(_) => assert!(
                        !numeric,
                        "{name}.{column_name} is declared {:?} but a row holds bytes",
                        field_type.code()
                    ),
                    // Go fills the MEMORY_USAGE time cells with
                    // `types.NewTimeDatum(NewTime(FromGoTime(...), Datetime, 0))`
                    // (`infoschema_reader.go:3042-3049`) — GC_LAST is ALWAYS a
                    // Time datum, zero-valued before the first GC; TIDB_TRX's
                    // START_TIME, declared `TypeTimestamp`, holds a Timestamp
                    // one (`txninfo.go` `NewTime(..., TypeTimestamp, MaxFsp)`).
                    // A Time cell is faithful wherever the column declares a
                    // date or time type.
                    Datum::Time(_) => assert!(
                        matches!(
                            field_type.code(),
                            tidb_datatype::FieldTypeCode::Datetime
                                | tidb_datatype::FieldTypeCode::Timestamp
                                | tidb_datatype::FieldTypeCode::Date
                        ),
                        "{name}.{column_name} is declared {:?} but a row holds a Time",
                        field_type.code()
                    ),
                    // Go `types.NewJSONDatum`, as KEYSPACE_META's CONFIG.
                    Datum::Json(_) => assert!(
                        field_type.code() == tidb_datatype::FieldTypeCode::Json,
                        "{name}.{column_name} is declared {:?} but a row holds JSON",
                        field_type.code()
                    ),
                    // Go `types.NewMysqlEnumDatum`, as TIDB_TRX's STATE
                    // (`txninfo.go`, a `TypeEnum` column).
                    Datum::Enum(..) => assert!(
                        field_type.code() == tidb_datatype::FieldTypeCode::Enum,
                        "{name}.{column_name} is declared {:?} but a row holds an enum",
                        field_type.code()
                    ),
                    other => panic!("{name}.{column_name} holds an unexpected {other:?}"),
                }
            }
        }
    }
}

/// `SHOW CREATE TABLE information_schema.<t>` for captured tables, against
/// text CAPTURED from a running TiDB (`difftests/infoschema/show_create_table.txt`).
///
/// This is the whole point of #248: before the tables were catalog objects,
/// each of these answered 1146.
#[test]
fn show_create_table_matches_captured_go_tables() {
    let expected = include_str!("../../../difftests/infoschema/show_create_table.txt");
    // The fixture is one `CREATE TABLE ... ) ENGINE=...` block per table, in
    // the order it was captured.
    let mut blocks = Vec::new();
    let mut current = String::new();
    for line in expected.lines().filter(|line| !line.starts_with('#')) {
        current.push_str(line);
        current.push('\n');
        if line.starts_with(") ENGINE=") {
            blocks.push(current.trim_end().to_owned());
            current.clear();
        }
    }
    let mut session = Session::new();
    for block in &blocks {
        let name = block
            .split('`')
            .nth(1)
            .expect("a captured block names its table");
        let StmtOutput::Rows { rows, .. } = session
            .run_with_columns(&format!("SHOW CREATE TABLE information_schema.{name}"))
            .unwrap_or_else(|error| panic!("{name}: {error:?}"))
        else {
            panic!("{name} did not return rows");
        };
        let text = datum_text(&rows[0][1]).unwrap();
        assert_eq!(text, *block, "SHOW CREATE TABLE information_schema.{name}");
    }
    assert!(
        !blocks.is_empty(),
        "the captured Go fixture must contain tables"
    );
}

/// `information_schema` is a virtual base table, not a special one-table
/// statement form. Its computed rows must therefore join ordinary catalog
/// tables in either operand position.
#[test]
fn information_schema_rows_join_stored_tables_on_either_side() {
    let mut session = Session::new();
    session.run("CREATE TABLE joined_base (a INT)").unwrap();
    session.run("INSERT INTO joined_base VALUES (7)").unwrap();

    let expected = vec![vec!["7".to_owned(), "joined_base".to_owned()]];
    assert_eq!(
        row_text(session.run(
            "SELECT b.a, i.table_name FROM joined_base AS b \
             JOIN information_schema.tables AS i \
             ON b.a = 7 AND i.table_name = 'joined_base' \
             WHERE i.table_schema = 'test'"
        )),
        expected
    );
    assert_eq!(
        row_text(session.run(
            "SELECT b.a, i.table_name FROM information_schema.tables AS i \
             JOIN joined_base AS b \
             ON b.a = 7 AND i.table_name = 'joined_base' \
             WHERE i.table_schema = 'test'"
        )),
        vec![vec!["7".to_owned(), "joined_base".to_owned()]]
    );
    assert_eq!(
        row_text(session.run(
            "SELECT d.table_name FROM ( \
             SELECT table_name FROM information_schema.tables \
             WHERE table_schema = 'test' ) AS d \
             WHERE d.table_name = 'joined_base'"
        )),
        vec![vec!["joined_base".to_owned()]],
        "a derived query sees the same materialized virtual source"
    );
    assert_eq!(
        row_text(session.run(
            "SELECT table_name FROM information_schema.tables \
             WHERE table_name = 'joined_base' \
             UNION ALL \
             SELECT table_name FROM information_schema.tables \
             WHERE table_name = 'joined_base'"
        )),
        vec![
            vec!["joined_base".to_owned()],
            vec!["joined_base".to_owned()],
        ],
        "top-level set-operation terms use the same virtual rows"
    );
    assert_eq!(
        row_text(session.run(
            "WITH named_virtual AS ( \
             SELECT table_name FROM information_schema.tables \
             WHERE table_schema = 'test' ) \
             SELECT table_name FROM named_virtual WHERE table_name = 'joined_base'"
        )),
        vec![vec!["joined_base".to_owned()]],
        "CTE bodies see the same statement-scoped virtual rows"
    );
}

/// Go `ShowExec.fetchShowBuiltins` (`show.go:2459`) over
/// `expression.GetBuiltinList` (`builtin.go:1023`). Upstream coverage is
/// testkit-bound, so these cases pin the list's contract directly: one
/// column named as `planbuilder.go:6084` spells it, sorted names, and Go's
/// two not-implemented skips absent while their neighbours remain.
#[test]
fn show_builtins_lists_every_function_go_lists() {
    let mut session = Session::new();
    let (columns, rows) = query_text(&mut session, "SHOW BUILTINS");
    assert_eq!(
        columns,
        ["Supported_builtin_functions"],
        "the column is named as Go's planner names it"
    );
    let names: Vec<String> = rows.into_iter().map(|row| row[0].clone()).collect();

    assert!(names.len() > 300, "the whole builtin map is listed");
    let mut sorted = names.clone();
    sorted.sort();
    assert_eq!(names, sorted, "Go sorts the list before returning it");

    // Go skips exactly these two as not implemented.
    assert!(!names.iter().any(|name| name == "row"));
    assert!(!names.iter().any(|name| name == "istrue_with_null"));
    // Their neighbours in the same map are still listed.
    for present in ["istrue", "isfalse", "concat", "upper", "if", "coalesce"] {
        assert!(
            names.iter().any(|name| name == present),
            "{present} must be listed"
        );
    }
}

/// A TLS connection's statuses, Go's `defaultStatusStat` over
/// `SessionVars.TLSConnectionState`: the negotiated cipher and version in
/// `pkg/util/tls`'s MySQL/OpenSSL spellings, Go's supported-cipher list, and
/// `SSL_VERIFY_PEER | SSL_VERIFY_CLIENT_ONCE`.
#[test]
fn show_status_reports_the_negotiated_tls_names() {
    let mut session = Session::new();
    session.set_tls_state(Some(tidb_variable::vars::TlsConnectionState {
        version: 0x0304,
        cipher_suite: 0x1301,
        ..Default::default()
    }));
    let (_, rows) = query_text(&mut session, "SHOW STATUS LIKE 'Ssl%'");
    let value = |name: &str| {
        rows.iter()
            .find(|row| row[0] == name)
            .map(|row| row[1].clone())
            .unwrap_or_default()
    };
    assert_eq!(value("Ssl_cipher"), "TLS_AES_128_GCM_SHA256");
    assert_eq!(value("Ssl_version"), "TLSv1.3");
    assert!(value("Ssl_cipher_list").starts_with("RC4-SHA:DES-CBC3-SHA:"));
    assert_eq!(value("Ssl_verify_mode"), "5");
}

/// `SHOW CREATE TABLE` prints a table's TTL back, all three clauses.
///
/// Go `ShowCreateTable` (`executor/show.go:1510`) writes `TTL`, `TTL_ENABLE`
/// and `TTL_JOB_INTERVAL` together once the table has a `TTLInfo`, each
/// behind the `ttl` feature comment so a dumped definition still loads on a
/// parser that does not know the syntax. The last two are unconditional --
/// written or not -- which is why a table created with `TTL=` alone prints
/// `TTL_ENABLE='ON'` and Go's default job interval back.
///
/// This tier accepted the option and stored nothing, so a definition did not
/// round-trip through its own output. The statement is the source corpus's
/// own: `tests/integrationtest/t/show.test`.
#[test]
fn show_create_table_prints_the_ttl_clauses() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE t (id int, created_time datetime) \
             TTL=created_time + INTERVAL 1 HOUR \
             PARTITION BY RANGE COLUMNS(id) (PARTITION p1 VALUES LESS THAN (100))",
        )
        .unwrap();
    let text = row_text(session.run("SHOW CREATE TABLE t"))[0][1].clone();
    assert!(
        text.contains(
            "COLLATE=utf8mb4_bin /*T![ttl] TTL=`created_time` + INTERVAL 1 HOUR */ \
             /*T![ttl] TTL_ENABLE='ON' */ /*T![ttl] TTL_JOB_INTERVAL='24h' */\n\
             PARTITION BY RANGE COLUMNS(`id`)"
        ),
        "the TTL block sits between the collation and the partitioning:\n{text}"
    );

    // A written TTL_ENABLE and TTL_JOB_INTERVAL replace the defaults.
    session
        .run(
            "CREATE TABLE u (id int, ct datetime) \
             TTL=ct + INTERVAL 3 DAY TTL_ENABLE='OFF' TTL_JOB_INTERVAL='7h'",
        )
        .unwrap();
    let text = row_text(session.run("SHOW CREATE TABLE u"))[0][1].clone();
    assert!(
        text.ends_with(
            " /*T![ttl] TTL=`ct` + INTERVAL 3 DAY */ /*T![ttl] TTL_ENABLE='OFF' */ \
             /*T![ttl] TTL_JOB_INTERVAL='7h' */"
        ),
        "written values replace the defaults:\n{text}"
    );

    // A table without a TTL prints none of it.
    session.run("CREATE TABLE v (id int)").unwrap();
    assert!(!row_text(session.run("SHOW CREATE TABLE v"))[0][1].contains("ttl"));
}

/// `MATCH ... AGAINST`'s LIKE fallback: Go `fts_to_like.go`, gated on
/// `tidb_opt_enable_alternative_logical_plans` and boolean context.
///
/// The statements and answers are the source corpus's own
/// (`planner/core/fulltext_search`).
#[test]
fn match_against_rewrites_to_ilike_under_the_gate() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE articles (id int primary key, title varchar(200), body text)")
        .unwrap();
    session
        .run(
            "INSERT INTO articles VALUES \
             (1, 'MySQL Tutorial', 'This tutorial provides a basic MySQL tutorial'), \
             (2, 'How To Use MySQL Well', 'After you went through a MySQL tutorial'), \
             (3, 'Optimizing MySQL', 'In this tutorial we will show how to optimize MySQL'), \
             (4, 'MySQL vs. PostgreSQL', 'This article compares MySQL and PostgreSQL'), \
             (5, 'MySQL Security', 'How to secure your MySQL database')",
        )
        .unwrap();

    // Default OFF: only the native builtin exists, which this tier refuses
    // exactly as Go does with no FTS replica.
    assert!(session
        .run("SELECT id FROM articles WHERE MATCH(title) AGAINST('MySQL')")
        .is_err());

    session
        .run("SET @@tidb_opt_enable_alternative_logical_plans=ON")
        .unwrap();
    // Natural language: any word in the column matches, case-insensitively.
    assert_eq!(
        row_text(session.run(
            "SELECT id FROM articles WHERE MATCH(title) AGAINST('MySQL tutorial') ORDER BY id"
        )),
        vec![vec!["1"], vec!["2"], vec!["3"], vec!["4"], vec!["5"]]
    );
    // Boolean mode: `+` requires, `-` excludes.
    assert_eq!(
        row_text(session.run(
            "SELECT id FROM articles WHERE MATCH(title) AGAINST('+MySQL -tutorial' IN BOOLEAN MODE) ORDER BY id"
        )),
        vec![vec!["2"], vec!["3"], vec!["4"], vec!["5"]]
    );
    // Only excluded terms: MySQL boolean mode answers the empty set.
    assert!(row_text(
        session.run("SELECT id FROM articles WHERE MATCH(title) AGAINST('-MySQL' IN BOOLEAN MODE)")
    )
    .is_empty());
    // A non-string matched column refuses BEFORE the NULL fast path -- Go's
    // "Doesn't support match search on a non-string column" precedes it.
    assert!(session
        .run("SELECT id FROM articles WHERE MATCH(id) AGAINST(NULL)")
        .is_err());
    // A scalar position needs the float relevance score only the native
    // builtin computes; it stays unrewritten and refuses.
    assert!(session
        .run("SELECT MATCH(title) AGAINST('MySQL') FROM articles")
        .is_err());
}

/// Pinned Go `ShowExec.fetchShowStatsMeta` asks the session whether dynamic
/// partition pruning is enabled and fetches only non-pseudo physical stats.
#[test]
fn show_stats_meta_honors_prune_mode_and_skips_pseudo_statistics() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE t (a INT) PARTITION BY RANGE (a) (\
             PARTITION p0 VALUES LESS THAN (10), \
             PARTITION p1 VALUES LESS THAN MAXVALUE)",
        )
        .unwrap();
    session.run("INSERT INTO t VALUES (1),(11)").unwrap();
    session.run("ANALYZE TABLE t").unwrap();

    session.run("CREATE TABLE e (a INT)").unwrap();
    session.run("ANALYZE TABLE e").unwrap();
    session
        .run("SET @@tidb_partition_prune_mode = 'static'")
        .unwrap();

    // Both tables ARE listed: Go's fetchShowStatsMeta emits a row for every
    // physical table whose non-pseudo stats are resident, and the ANALYZEd
    // `e` is resident exactly like `t`'s partitions (captured from master
    // fdfadb96b2: `test | e | <empty> | ... | 0 | 0` after ANALYZE TABLE e).
    // Rows come out in TABLE-ID order -- Go walks SchemaSimpleTableInfos and
    // this tier sorts its walk the same way -- so `t` precedes `e`. Under
    // STATIC pruning no `global` row is emitted for the partitioned table.
    let rows = row_text(session.run("SHOW STATS_META"));
    let targets = rows
        .iter()
        .filter(|row| row[1] == "t" || row[1] == "e")
        .map(|row| (row[1].as_str(), row[2].as_str()))
        .collect::<Vec<_>>();
    assert_eq!(targets, vec![("t", "p0"), ("t", "p1"), ("e", "")]);
}

/// Pinned Go `ShowExec.fetchShowStatsHealthy` emits analyzed, non-pseudo
/// physical statistics and reports an unmodified table as 100 percent healthy.
#[test]
fn show_stats_healthy_reads_the_production_statistics_cache() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a INT)").unwrap();
    session.run("INSERT INTO t VALUES (1),(2)").unwrap();
    session.run("ANALYZE TABLE t").unwrap();
    session.run("CREATE TABLE e (a INT)").unwrap();
    session.run("ANALYZE TABLE e").unwrap();

    // Both ANALYZEd tables are listed -- Go's fetchShowStatsHealthy walks
    // every schema table with resident non-pseudo stats (captured from
    // master fdfadb96b2: `t` and `e` both report 100), in table-ID order.
    assert_eq!(
        row_text(session.run("SHOW STATS_HEALTHY WHERE Table_name IN ('t', 'e')")),
        vec![vec!["test", "t", "", "100"], vec!["test", "e", "", "100"],]
    );
}

/// Pinned Go `fetchShowColumnStatsUsage` always visits the logical/global ID
/// and every partition ID, even under static pruning, and keeps the two
/// timestamps independently nullable.
#[test]
fn show_column_stats_usage_reads_global_and_partition_ids() {
    struct Usage(
        std::collections::HashMap<
            tidb_model::TableItemID,
            (Option<tidb_datatype::Time>, Option<tidb_datatype::Time>),
        >,
    );
    impl ColumnStatsUsageProvider for Usage {
        fn load_column_stats_usage(
            &self,
            _location: &tidb_datatype::SessionTimeZone,
        ) -> Result<
            std::collections::HashMap<
                tidb_model::TableItemID,
                (Option<tidb_datatype::Time>, Option<tidb_datatype::Time>),
            >,
            String,
        > {
            Ok(self.0.clone())
        }
    }

    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE t (a INT, b INT) PARTITION BY RANGE (a) (\
             PARTITION p0 VALUES LESS THAN (10), \
             PARTITION p1 VALUES LESS THAN MAXVALUE)",
        )
        .unwrap();
    let (table_id, p0_id, a_id, b_id) = session
        .with_committed_catalog_mut(|catalog| {
            let Some(tidb_infoschema::TableEntry::Kv(table)) = catalog.table_in("test", "t") else {
                panic!("table exists")
            };
            Ok((
                table.table_id(),
                table.read_meta().get_partition_info().unwrap().read().definitions.snapshot()[0].id,
                table.columns()[0].read().id,
                table.columns()[1].read().id,
            ))
        })
        .unwrap();
    let used = tidb_datatype::Time::from_date_checked(
        2026,
        8,
        29,
        1,
        2,
        3,
        0,
        tidb_datatype::TimeType::Timestamp,
        0,
    )
    .unwrap();
    let analyzed = tidb_datatype::Time::from_date_checked(
        2026,
        8,
        30,
        4,
        5,
        6,
        0,
        tidb_datatype::TimeType::Timestamp,
        0,
    )
    .unwrap();
    let item = |table_id, id| tidb_model::TableItemID {
        table_id,
        id,
        is_index: false,
        is_sync_load_failed: false,
    };
    session.set_column_stats_usage_provider(std::sync::Arc::new(Usage(
        [
            (item(table_id, a_id), (Some(used), None)),
            (item(p0_id, b_id), (None, Some(analyzed))),
        ]
        .into_iter()
        .collect(),
    )));
    session
        .run("SET @@tidb_partition_prune_mode = 'static'")
        .unwrap();

    assert_eq!(
        row_text(session.run("SHOW COLUMN_STATS_USAGE WHERE Table_name = 't'")),
        vec![
            vec!["test", "t", "global", "a", "2026-08-29 01:02:03", "NULL"],
            vec!["test", "t", "p0", "b", "NULL", "2026-08-30 04:05:06"],
        ]
    );
}

/// Pinned `tests/integrationtest/r/statistics/integration.result`: TopN rows
/// use the table/index names, decoded values, and counts produced by ANALYZE.
#[test]
fn show_stats_topn_matches_the_pinned_go_rows() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t(a INT, b INT, INDEX idx_a(a), UNIQUE INDEX uidx_b(b))")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1,1),(1,2),(2,3)")
        .unwrap();
    session.run("ANALYZE TABLE t").unwrap();
    // Go evicts a freshly analyzed table's histograms (lite init) and sync
    // loads a column when a query needs it; the SHOW reads the cache (asked
    // of the Go server: empty right after ANALYZE, filled after a query).
    session.run("SELECT * FROM t WHERE a = 1").unwrap();

    assert_eq!(
        row_text(session.run("SHOW STATS_TOPN WHERE table_name = 't'")),
        vec![
            vec!["test", "t", "", "a", "0", "1", "2"],
            vec!["test", "t", "", "a", "0", "2", "1"],
            vec!["test", "t", "", "idx_a", "1", "1", "2"],
            vec!["test", "t", "", "idx_a", "1", "2", "1"],
        ]
    );
}

/// Pinned Go `show stats_buckets` row shape for a one-value column histogram.
#[test]
fn show_stats_buckets_matches_the_pinned_go_row() {
    let mut session = Session::new();
    session.run("CREATE TABLE t(a INT)").unwrap();
    session.run("INSERT INTO t VALUES (1111)").unwrap();
    session.run("ANALYZE TABLE t WITH 0 TOPN").unwrap();
    // Go evicts a freshly analyzed table's histograms (lite init) and sync
    // loads a column when a query needs it; the SHOW reads the cache (asked
    // of the Go server: empty right after ANALYZE, filled after a query).
    session.run("SELECT * FROM t WHERE a = 1111").unwrap();

    assert_eq!(
        row_text(session.run("SHOW STATS_BUCKETS WHERE table_name = 't' AND is_index = 0")),
        vec![vec![
            "test", "t", "", "a", "0", "0", "1", "1", "1111", "1111", "0"
        ]]
    );
}

/// Pinned Go `ShowExec.fetchShowStatsHistogram`: initialized columns and
/// indexes share the normal statistics cache, report load state, and expose
/// the four resident-memory components.
#[test]
fn show_stats_histograms_matches_the_pinned_go_rows() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t(a INT, b INT, INDEX idx_a(a))")
        .unwrap();
    session
        .run("INSERT INTO t VALUES (1, NULL),(2, 2)")
        .unwrap();
    session.run("ANALYZE TABLE t WITH 0 TOPN").unwrap();
    // Go evicts a freshly analyzed table's histograms (lite init) and sync
    // loads a column when a query needs it; the SHOW reads the cache (asked
    // of the Go server: empty right after ANALYZE, filled after a query).
    session.run("SELECT * FROM t WHERE a = 1").unwrap();

    let rows = row_text(
        session
            .run("SHOW STATS_HISTOGRAMS WHERE table_name = 't' AND column_name IN ('a', 'idx_a')"),
    );
    assert_eq!(rows.len(), 2);
    assert_eq!(&rows[0][0..5], ["test", "t", "", "a", "0"]);
    assert_eq!(&rows[1][0..5], ["test", "t", "", "idx_a", "1"]);
    assert_eq!(rows[0][6], "2");
    assert_eq!(rows[0][7], "0");
    assert_eq!(rows[0][10], "allLoaded");
    assert_eq!(rows[1][8], "0");
    assert_eq!(rows[1][10], "allLoaded");
    for row in &rows {
        let total = row[11].parse::<i64>().unwrap();
        let histogram = row[12].parse::<i64>().unwrap();
        let topn = row[13].parse::<i64>().unwrap();
        let cms = row[14].parse::<i64>().unwrap();
        assert!(histogram > 0);
        assert_eq!(total, histogram + topn + cms);
    }
}

/// Pinned Go `fetchShowHistogramsInFlight` always emits its one counter row,
/// even when the global needed-item set is empty.
#[test]
fn show_histograms_in_flight_emits_the_shared_queue_count() {
    let mut session = Session::new();
    assert_eq!(
        row_text(session.run("SHOW HISTOGRAMS_IN_FLIGHT")),
        vec![vec!["0"]]
    );
    assert!(
        row_text(session.run("SHOW HISTOGRAMS_IN_FLIGHT WHERE HistogramsInFlight > 0")).is_empty()
    );
}

/// Pinned Go `LOCK STATS` / `SHOW STATS_LOCKED`: a table-level lock persists
/// the logical and partition IDs in one internal transaction, duplicate locks
/// warn, and SHOW sorts the selected physical IDs.
#[test]
fn stats_lock_statements_and_show_locked_share_the_persisted_store() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE t(a INT) PARTITION BY RANGE(a) (\
             PARTITION p0 VALUES LESS THAN (10), \
             PARTITION p1 VALUES LESS THAN MAXVALUE)",
        )
        .unwrap();

    assert!(row_text(session.run("SHOW STATS_LOCKED")).is_empty());
    session.run("BEGIN").unwrap();
    session.run("LOCK STATS t").unwrap();
    session.run("ROLLBACK").unwrap();
    assert_eq!(
        row_text(session.run("SHOW STATS_LOCKED")),
        vec![
            vec!["test", "t", "global", "locked"],
            vec!["test", "t", "p0", "locked"],
            vec!["test", "t", "p1", "locked"],
        ]
    );

    session.run("LOCK STATS t").unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        vec![vec!["Warning", "1105", "skip locking locked table: test.t"]]
    );
    assert_eq!(
        row_text(session.run("SHOW STATS_LOCKED WHERE Partition_name = 'p0'")),
        vec![vec!["test", "t", "p0", "locked"]]
    );

    session.run("UNLOCK STATS t").unwrap();
    assert!(row_text(session.run("SHOW STATS_LOCKED")).is_empty());
}

/// Pinned Go's whole-table gate: a partition cannot be unlocked while its
/// logical table is locked, and STATIC prune mode exposes only partition IDs.
#[test]
fn stats_partition_unlock_obeys_the_whole_table_gate() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t(a INT) PARTITION BY HASH(a) PARTITIONS 2")
        .unwrap();
    session.run("LOCK STATS t").unwrap();
    session.run("UNLOCK STATS t PARTITION(p0)").unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        vec![vec![
            "Warning",
            "1105",
            "skip unlocking partitions of locked table: test.t"
        ]]
    );
    session
        .run("SET @@tidb_partition_prune_mode = 'static'")
        .unwrap();
    assert_eq!(
        row_text(session.run("SHOW STATS_LOCKED")),
        vec![
            vec!["test", "t", "p0", "locked"],
            vec!["test", "t", "p1", "locked"],
        ]
    );
}

/// Go `setDataFromCheckConstraints` / `setDataFromTiDBCheckConstraints` /
/// `setDataFromKeywords`: the public check constraints with their clauses
/// parenthesized (the TiDB form adds the table), and this branch's
/// `parser.Keywords`. Captured from Go TiDB.
#[test]
fn check_constraint_and_keyword_tables_answer_as_go() {
    let mut session = Session::new();
    session
        .run("set global tidb_enable_check_constraint = 1")
        .unwrap();
    session
        .run("create table t1 (a int check (a > 0), b int, constraint t1_chk_b check (b < 10))")
        .unwrap();
    assert_eq!(
        crate::tests_support::row_text(session.run(
            "select constraint_catalog, constraint_schema, constraint_name, check_clause \
             from information_schema.check_constraints where constraint_schema = 'test' \
             order by constraint_name"
        )),
        [
            ["def", "test", "t1_chk_1", "(`a` > 0)"],
            ["def", "test", "t1_chk_b", "(`b` < 10)"],
        ]
    );
    assert_eq!(
        crate::tests_support::row_text(session.run(
            "select constraint_name, check_clause, table_name \
             from information_schema.tidb_check_constraints where constraint_schema = 'test' \
             order by constraint_name"
        )),
        [
            ["t1_chk_1", "(`a` > 0)", "t1"],
            ["t1_chk_b", "(`b` < 10)", "t1"]
        ]
    );
    assert_eq!(
        crate::tests_support::row_text(
            session.run("select count(*), sum(reserved) from information_schema.keywords")
        ),
        [["719", "233"]]
    );
}

/// Go `setDataForVariablesInfo`: one row per variable, DEFAULT_VALUE the
/// bootstrap initial value of a GLOBAL-scoped one, MIN/MAX only for the
/// numeric types and POSSIBLE_VALUES only for an enum. Rows captured from
/// Go TiDB (`infoschema/tables`, `executor/show`, `executor/infoschema_reader`).
#[test]
fn variables_info_answers_as_go() {
    let mut session = Session::new();
    session
        .run("SET GLOBAL innodb_compression_level = 8")
        .unwrap();
    let row = |session: &mut Session, name: &str| {
        crate::tests_support::row_text(session.run(&format!(
            "select * from information_schema.variables_info where variable_name = '{name}'"
        )))
    };
    assert_eq!(
        row(&mut session, "innodb_compression_level"),
        [[
            "innodb_compression_level",
            "GLOBAL",
            "6",
            "8",
            "NULL",
            "NULL",
            "NULL",
            "YES"
        ]]
    );
    assert_eq!(
        row(&mut session, "tidb_txn_mode"),
        [[
            "tidb_txn_mode",
            "SESSION,GLOBAL",
            "pessimistic",
            "pessimistic",
            "NULL",
            "NULL",
            "pessimistic,optimistic",
            "NO"
        ]]
    );
    assert_eq!(
        row(&mut session, "max_connections"),
        [[
            "max_connections",
            "INSTANCE",
            "0",
            "0",
            "0",
            "100000",
            "NULL",
            "NO"
        ]]
    );
    assert_eq!(
        row(&mut session, "tidb_checksum_table_concurrency"),
        [[
            "tidb_checksum_table_concurrency",
            "SESSION",
            "4",
            "4",
            "1",
            "256",
            "NULL",
            "NO"
        ]]
    );
    assert_eq!(
        crate::tests_support::row_text(session.run(
            "select variable_name from information_schema.variables_info \
             where default_value = current_value and variable_name in \
             ('tidb_row_format_version', 'tidb_txn_assertion_level', \
             'tidb_enable_mutation_checker', 'tidb_pessimistic_txn_fair_locking') \
             order by variable_name"
        )),
        [
            ["tidb_enable_mutation_checker"],
            ["tidb_pessimistic_txn_fair_locking"],
            ["tidb_row_format_version"],
            ["tidb_txn_assertion_level"],
        ]
    );
    session
        .run("SET GLOBAL authentication_ldap_sasl_bind_root_pwd = 'secret'")
        .unwrap();
    assert_eq!(
        crate::tests_support::row_text(session.run(
            "select current_value from information_schema.variables_info \
             where variable_name = 'authentication_ldap_sasl_bind_root_pwd'"
        )),
        [["******"]]
    );
}

/// Go `pkg/infoschema/perfschema`: the 35 tables built from `const.go`'s
/// `CREATE TABLE` text under `tableIDMap`'s ids, served as memory tables
/// (`MemTableScan`, columns without an original name), with
/// `session_variables` filled by `GetDataFromSessionVariables`. Captured
/// from Go TiDB (`executor/perfschema`).
#[test]
fn performance_schema_tables_answer_as_go() {
    let mut session = Session::new();
    let rows = |session: &mut Session, sql: &str| crate::tests_support::row_text(session.run(sql));
    assert_eq!(
        rows(&mut session, "show tables from performance_schema").len(),
        35
    );
    assert_eq!(
        rows(
            &mut session,
            "select * from performance_schema.SESSION_VARIABLES where VARIABLE_NAME='tidb_retry_limit'"
        ),
        [["tidb_retry_limit", "10"]]
    );
    assert_eq!(
        rows(&mut session, "DESCRIBE performance_schema.GLOBAL_VARIABLES"),
        [
            ["VARIABLE_NAME", "varchar(64)", "NO", "", "NULL", ""],
            ["VARIABLE_VALUE", "varchar(1024)", "YES", "", "NULL", ""],
        ]
    );
    assert_eq!(
        rows(
            &mut session,
            "select table_schema, table_type, tidb_table_id from information_schema.tables \
             where table_name = 'session_variables'"
        ),
        [["PERFORMANCE_SCHEMA", "SYSTEM VIEW", "4611686018427397935"]]
    );
    assert_eq!(
        rows(
            &mut session,
            "select count(*) from information_schema.columns where table_schema = 'performance_schema'"
        ),
        // Go master c4994b2578d rechecks the name under the column's
        // collation (gorun-master: 0, and 419 for `PERFORMANCE_SCHEMA`).
        [["0"]]
    );
    assert_eq!(
        rows(
            &mut session,
            "select count(*) from information_schema.columns where table_schema = 'PERFORMANCE_SCHEMA'"
        ),
        [["419"]]
    );
    assert_eq!(
        rows(
            &mut session,
            "explain format='brief' select * from performance_schema.session_variables \
             where variable_name='autocommit'"
        ),
        [
            [
                "Selection",
                "8000.00",
                "root",
                "",
                "eq(Column#1, \"autocommit\")"
            ],
            [
                "└─MemTableScan",
                "10000.00",
                "root",
                "table:session_variables",
                ""
            ],
        ]
    );
    assert!(session
        .run("select * from information_schema.events_statements_summary_by_digest")
        .is_err());
}

/// Go's `INSPECTION_RULES`, `INSPECTION_SUMMARY` and `TABLE_STORAGE_STATS`
/// retrievers in a store without PD. Captured from Go TiDB.
#[test]
fn inspection_and_storage_stats_tables_answer_as_go() {
    let mut session = Session::new();
    let rows = |session: &mut Session, sql: &str| crate::tests_support::row_text(session.run(sql));
    let rule = |name: &str, kind: &str| vec![name.to_owned(), kind.to_owned(), String::new()];
    let summary = [
        "ddl",
        "gc",
        "pd",
        "query-summary",
        "raftstore",
        "read-link",
        "rocksdb",
        "stats",
        "wait-events",
        "write-link",
    ]
    .map(|name| rule(name, "summary"));
    let mut all = [
        "config",
        "version",
        "node-load",
        "critical-error",
        "threshold-check",
    ]
    .map(|name| rule(name, "inspection"))
    .to_vec();
    all.extend(summary.iter().cloned());
    assert_eq!(
        rows(
            &mut session,
            "select * from information_schema.inspection_rules"
        ),
        all
    );
    assert_eq!(
        rows(
            &mut session,
            "select * from information_schema.inspection_rules where type='summary'"
        ),
        summary
    );
    assert!(rows(
        &mut session,
        "select * from information_schema.inspection_rules where type='inspection' and type='summary'"
    )
    .is_empty());

    // The summary queries the metrics tables, which need PD.
    let error = session
        .run("select * from information_schema.inspection_summary where rule='ddl'")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1105);
    assert!(
        error.message.starts_with(
            "execute 'select avg(value),min(value),max(value) from \
             `metrics_schema`.`tidb_ddl_add_index_speed` where time>='"
        ) && error
            .message
            .ends_with("' failed: query metric error: pd unavailable"),
        "{}",
        error.message
    );
    // Contradicting predicates skip the inspection: no query, no error.
    assert!(rows(
        &mut session,
        "select * from information_schema.inspection_summary where rule='ddl' and rule='gc'"
    )
    .is_empty());

    let storage_error = |session: &mut Session, sql: &str| {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        (error.code, error.message)
    };
    assert_eq!(
        storage_error(
            &mut session,
            "select * from information_schema.table_storage_stats where table_schema='test'"
        ),
        (1105, "pd unavailable".to_owned())
    );
    assert_eq!(
        storage_error(
            &mut session,
            "select * from information_schema.table_storage_stats"
        ),
        (
            1105,
            "Please add where clause to filter the column TABLE_SCHEMA. For example, \
             where TABLE_SCHEMA = 'xxx' or where TABLE_SCHEMA in ('xxx', 'yyy')"
                .to_owned()
        )
    );
    assert_eq!(
        rows(&mut session, "desc information_schema.inspection_summary")[5],
        ["AVG_VALUE", "double(22,6)", "YES", "", "NULL", ""]
    );
}

/// The `information_schema` tables Go serves that this tier now serves too,
/// as Go answers them in a store without PD. Captured from Go TiDB.
///
/// Go fills CLUSTER_HARDWARE / CLUSTER_LOAD / CLUSTER_SYSTEMINFO by asking the
/// diagnostics service at each TiDB's status address (Go testkit's default,
/// 10080); the capture had nothing serving it. When something does (a local
/// playground), both servers answer its rows instead.
#[test]
fn remaining_information_schema_tables_answer_as_go() {
    let mut session = Session::new();
    let rows = |session: &mut Session, sql: &str| crate::tests_support::row_text(session.run(sql));
    let error = |session: &mut Session, sql: &str| {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        (error.code, error.message)
    };
    let status_served = std::net::TcpStream::connect_timeout(
        &std::net::SocketAddr::from(([127, 0, 0, 1], 10080)),
        std::time::Duration::from_millis(200),
    )
    .is_ok();
    for server_info in ["CLUSTER_HARDWARE", "CLUSTER_LOAD", "CLUSTER_SYSTEMINFO"] {
        let got = rows(
            &mut session,
            &format!("select * from information_schema.{server_info}"),
        );
        if status_served {
            assert!(
                !got.is_empty() && got.iter().all(|row| row[0] == "tidb"),
                "{server_info}: {got:?} {:?}",
                rows(&mut session, "show warnings")
            );
        } else {
            assert!(got.is_empty(), "{server_info}: {got:?}");
        }
    }
    for empty in [
        "COLUMN_STATISTICS",
        "FILES",
        "OPTIMIZER_TRACE",
        "PROFILING",
        "SLOW_QUERY",
        "CLUSTER_SLOW_QUERY",
        "TABLESPACES",
        "TIDB_PLAN_CACHE",
        "CLUSTER_TIDB_PLAN_CACHE",
        "TIFLASH_INDEXES",
    ] {
        let got = rows(
            &mut session,
            &format!("select * from information_schema.{empty}"),
        );
        assert!(got.is_empty(), "{empty}: {got:?}");
    }
    for table in [
        "TIDB_HOT_REGIONS",
        "TIKV_REGION_PEERS",
        "TIKV_REGION_STATUS",
    ] {
        assert_eq!(
            error(
                &mut session,
                &format!("select count(*) from information_schema.{table}")
            ),
            (1105, "pd http client unavailable".to_owned()),
            "{table}"
        );
    }
    assert!(rows(
        &mut session,
        "select * from information_schema.tikv_region_peers where region_id=1 and region_id=2"
    )
    .is_empty());
    assert_eq!(
        error(
            &mut session,
            "select count(*) from information_schema.tidb_hot_regions_history"
        ),
        (
            1105,
            "denied to scan hot regions, please specified the start time, such as \
             `update_time > '2020-01-01 00:00:00'`"
                .to_owned()
        )
    );
    assert_eq!(
        error(
            &mut session,
            "select * from information_schema.tidb_hot_regions_history \
             where update_time > '2020-01-01 00:00:00'"
        ),
        (
            1105,
            "denied to scan hot regions, please specified the end time, such as \
             `update_time < '2020-01-01 00:00:00'`"
                .to_owned()
        )
    );
    assert!(rows(
        &mut session,
        "select * from information_schema.tidb_hot_regions_history \
         where update_time > '2020-01-01 00:00:00' and update_time < '2020-01-02 00:00:00'"
    )
    .is_empty());
    let (code, message) = error(
        &mut session,
        "select count(*) from information_schema.metrics_summary",
    );
    assert_eq!(code, 1105);
    assert!(
        message.starts_with(
            "execute 'select sum(value),avg(value),min(value),max(value) from \
             `metrics_schema`.`abnormal_stores` where time>='"
        ) && message.ends_with("' failed: query metric error: pd unavailable"),
        "{message}"
    );
    assert!(rows(
        &mut session,
        "select * from information_schema.metrics_summary where metrics_name='abc'"
    )
    .is_empty());
    assert_eq!(
        rows(
            &mut session,
            "select * from information_schema.keyspace_meta"
        ),
        // Go's NextGen testkit runs on the SYSTEM keyspace.
        [if tidb_config_kerneltype::is_next_gen() {
            ["SYSTEM", "16777214", r#"{"gc_management_type": "keyspace_level"}"#]
        } else {
            ["", "", ""]
        }]
    );

    session
        .run("create placement policy zz followers=3 primary_region='r1' regions='r1,r2'")
        .unwrap();
    session
        .run("create placement policy aa learners=1 constraints='[+disk=ssd]'")
        .unwrap();
    let zz = rows(
        &mut session,
        "select policy_id from information_schema.placement_policies where policy_name='zz'",
    )[0][0]
        .clone();
    let aa = rows(
        &mut session,
        "select policy_id from information_schema.placement_policies where policy_name='aa'",
    )[0][0]
        .clone();
    assert_eq!(
        rows(
            &mut session,
            "select * from information_schema.placement_policies"
        ),
        [
            vec![
                aa,
                "def".into(),
                "aa".into(),
                "".into(),
                "".into(),
                "[+disk=ssd]".into(),
                "".into(),
                "".into(),
                "".into(),
                "".into(),
                "2".into(),
                "1".into()
            ],
            vec![
                zz,
                "def".into(),
                "zz".into(),
                "r1".into(),
                "r1,r2".into(),
                "".into(),
                "".into(),
                "".into(),
                "".into(),
                "".into(),
                "3".into(),
                "0".into()
            ],
        ]
    );

    session.run("set @@profiling=1").unwrap();
    assert_eq!(
        rows(&mut session, "select * from information_schema.profiling"),
        [
            [
                "0", "0", "", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "0", "", "",
                "0"
            ]
        ]
    );
}

/// Go `TestShowSubquery` (`planner/core/integration.test`): a SHOW's `WHERE`
/// is a `LogicalSelection` over the SHOW result, so it may read a subquery --
/// uncorrelated (`IN`, `< ALL`) or correlated to the SHOW's own columns --
/// on every SHOW form that takes one.
#[test]
fn show_where_reads_subqueries_as_a_selection() {
    let mut session = Session::new();
    session
        .run("create table t(a varchar(20), b int, c int)")
        .unwrap();
    let fields = |session: &mut Session, sql: &str| {
        row_text(session.run(sql))
            .into_iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        fields(
            &mut session,
            "show columns from t where field in (select 'b')"
        ),
        ["b"]
    );
    // Go's closing projection keeps the Show's own six columns: the
    // subquery's join column does not leak into the result.
    assert_eq!(
        row_text(session.run("show columns from t where field in (select 'b') and true")),
        [["b", "int", "YES", "", "NULL", ""]]
    );
    assert!(fields(
        &mut session,
        "show columns from t where field in (select 'b') and false"
    )
    .is_empty());
    session.run("insert into t values('c', 0, 0)").unwrap();
    assert_eq!(
        fields(
            &mut session,
            "show columns from t where field < all (select a from t)"
        ),
        ["a", "b"]
    );
    session.run("insert into t values('b', 0, 0)").unwrap();
    assert_eq!(
        fields(
            &mut session,
            "show columns from t where field < all (select a from t)"
        ),
        ["a"]
    );
    assert_eq!(
        fields(
            &mut session,
            "show columns from t where field in (select a from t where a = field)"
        ),
        ["b", "c"]
    );
    session
        .run("insert into t values ('t', 0, 0), ('autocommit', 0, 0)")
        .unwrap();
    assert_eq!(
        fields(
            &mut session,
            "show tables where tables_in_test in (select a from t)"
        ),
        ["t"]
    );
    assert_eq!(
        fields(
            &mut session,
            "show variables where variable_name in (select a from t)"
        ),
        ["autocommit"]
    );
    let error = session
        .run("show columns from t where nosuch in (select 'b')")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(
        (error.code, error.message.as_str()),
        (1054, "Unknown column 'nosuch' in 'where clause'")
    );
}
