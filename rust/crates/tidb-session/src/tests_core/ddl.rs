//! Schema statements through the session: databases, name resolution
//! against the current one, and `CREATE`/`ALTER`/`DROP`/`TRUNCATE`/`RENAME`
//! of tables and indexes -- Go `pkg/ddl`.

use tidb_executor::stmt_ctx_build::ResetContextOfStmt;
use crate::tests_support::*;
use crate::*;

#[test]
fn create_drop_database() {
    let mut session = Session::new();

    // tk.MustExec("create database if not exists drop_test;")
    session
        .run("CREATE DATABASE IF NOT EXISTS drop_test")
        .unwrap();
    // tk.MustExec("drop database if exists drop_test;")
    session.run("DROP DATABASE IF EXISTS drop_test").unwrap();
    // tk.MustExec("create database drop_test;")
    session.run("CREATE DATABASE drop_test").unwrap();
    // tk.MustExec("use drop_test;")
    session.run("USE drop_test").unwrap();
    assert_eq!(session.current_database(), "drop_test");
    // tk.MustExec("drop database drop_test;")
    session.run("DROP DATABASE drop_test").unwrap();

    // tk.MustGetDBError("drop table t;", plannererrors.ErrNoDB)
    // tk.MustGetDBError("select * from t;", plannererrors.ErrNoDB)
    // Dropping the current database leaves none selected.
    assert_eq!(session.current_database(), "");
    crate::tests_support::assert_err(session.run("SELECT * FROM t"), 1046, "No database selected");
    crate::tests_support::assert_err(
        session.run("INSERT INTO t VALUES (1)"),
        1046,
        "No database selected",
    );

    // Re-select a database: the block above deliberately left none.
    session.run("USE test").unwrap();

    // Creating a table that exists is Go's ErrTableExists (1050) with the
    // db-qualified name -- "Table 'test.t' already exists" -- not a generic
    // 1105 (a worker flagged this while porting sequences; the mapping
    // existed and the CREATE site just did not use it).
    session.run("CREATE TABLE exists_t (a INT)").unwrap();
    let error = session
        .run("CREATE TABLE exists_t (a INT)")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1050);
    assert_eq!(error.message, "Table 'test.exists_t' already exists");
    session
        .run("CREATE TABLE IF NOT EXISTS exists_t (a INT)")
        .unwrap();
    session.run("DROP TABLE exists_t").unwrap();

    // Creating a database that exists is Go's ErrDBCreateExists unless
    // IF NOT EXISTS was written.
    session.run("CREATE DATABASE drop_test").unwrap();
    assert_eq!(
        crate::tests_support::err_code(session.run("CREATE DATABASE drop_test")),
        1007
    );
    session
        .run("CREATE DATABASE IF NOT EXISTS drop_test")
        .unwrap();
    // Dropping one that does not exist is ErrDBDropExists (1008) unless IF
    // EXISTS.
    session.run("DROP DATABASE drop_test").unwrap();
    crate::tests_support::assert_err(
        session.run("DROP DATABASE drop_test"),
        1008,
        "Can't drop database 'drop_test'; database doesn't exist",
    );
    session.run("DROP DATABASE IF EXISTS drop_test").unwrap();

    // USE on an unknown schema is Go's ErrDatabaseNotExists.
    crate::tests_support::assert_err(
        session.run("USE no_such_database"),
        1049,
        "Unknown database 'no_such_database'",
    );
}

/// `CREATE TABLE IF NOT EXISTS` gets one and only one Go `AppendNote` for the
/// swallowed 1050. The executor owns that note in its statement context; the
/// session must only drain it once rather than append a second copy at the
/// dispatch boundary.
#[test]
fn create_table_if_not_exists_records_one_note() {
    let mut session = Session::new();
    session.run("CREATE TABLE once (a INT)").unwrap();
    session
        .run("CREATE TABLE IF NOT EXISTS once (a INT)")
        .unwrap();

    assert_eq!(session.warnings().len(), 1);
    assert_eq!(session.warnings()[0].warning_level(), WarningLevel::Note);
    assert_eq!(session.warnings()[0].code(), 1050);
    assert_eq!(
        session.warnings()[0].message(),
        "Table 'test.once' already exists"
    );
    assert_eq!(session.wire_warning_count(), 1);
}

#[test]
fn database_defaults_flow_into_table_metadata() {
    let mut session = Session::new();
    session
        .run("CREATE DATABASE db_collate DEFAULT CHARACTER SET utf8 COLLATE utf8_general_ci")
        .unwrap();

    assert_eq!(
        query_text(&mut session, "SHOW CREATE DATABASE db_collate").1,
        vec![vec![
            "db_collate".to_owned(),
            "CREATE DATABASE `db_collate` /*!40100 DEFAULT CHARACTER SET utf8 COLLATE utf8_general_ci */".to_owned(),
        ]]
    );

    session.run("USE db_collate").unwrap();
    session
        .run("CREATE TABLE inherited (a VARCHAR(10))")
        .unwrap();
    let shown = query_text(&mut session, "SHOW CREATE TABLE inherited").1;
    assert!(shown[0][1].contains("`a` varchar(10) COLLATE utf8_general_ci"));
    assert!(shown[0][1].ends_with("DEFAULT CHARSET=utf8 COLLATE=utf8_general_ci"));
}

/// Go `table.NewColDesc` reads `PriKeyFlag` from every column rather than
/// reconstructing primary-key membership from the table's handle shape.
#[test]
fn composite_primary_key_columns_keep_their_key_flag() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE composite_pk (a BIGINT NOT NULL, b BIGINT NOT NULL, v BIGINT, \
                 PRIMARY KEY (a, b) NONCLUSTERED)",
        )
        .unwrap();

    let (_, rows) = query_text(&mut session, "SHOW COLUMNS FROM composite_pk");
    assert_eq!(
        rows.iter()
            .map(|row| [row[0].as_str(), row[3].as_str()])
            .collect::<Vec<_>>(),
        [["a", "PRI"], ["b", "PRI"], ["v", ""]]
    );

    assert_eq!(
        query_text(
            &mut session,
            "SELECT column_name, column_key FROM information_schema.columns \
                 WHERE table_schema = 'test' AND table_name = 'composite_pk' \
                 ORDER BY ordinal_position",
        )
        .1,
        [["a", "PRI"], ["b", "PRI"], ["v", ""]]
    );
}

#[test]
fn union_and_insert_method_table_options_are_refused_by_preprocessing() {
    let mut session = Session::new();
    session.run("CREATE TABLE x (a INT)").unwrap();
    session.run("CREATE TABLE y (a INT)").unwrap();

    for (sql, code, message) in [
        (
            "CREATE TABLE z (a INT) ENGINE = MERGE UNION = (x, y)",
            8232,
            "CREATE/ALTER table with union option is not supported",
        ),
        (
            "ALTER TABLE x UNION = (y)",
            8232,
            "CREATE/ALTER table with union option is not supported",
        ),
        (
            "CREATE TABLE m (a INT) INSERT_METHOD = FIRST",
            8233,
            "CREATE/ALTER table with insert method option is not supported",
        ),
        (
            "ALTER TABLE x INSERT_METHOD = LAST",
            8233,
            "CREATE/ALTER table with insert method option is not supported",
        ),
    ] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(
            (error.code, error.message.as_str()),
            (code, message),
            "{sql}"
        );
    }
}

/// A table in another schema is reachable by qualifying it, which is what
/// makes the schema tier more than a listing.
#[test]
fn a_qualified_name_resolves_across_schemas() {
    let mut session = Session::new();
    session.run("CREATE TABLE t (a BIGINT)").unwrap();
    session.run("INSERT INTO t VALUES (1)").unwrap();
    assert_eq!(
        session.run("SELECT a FROM test.t").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(1)]])
    );
}

/// USE changes where unqualified names resolve, which is the point of the
/// schema tier: the same table name in two schemas is two tables.
#[test]
fn use_changes_unqualified_name_resolution() {
    let mut session = Session::new();
    session.run("CREATE DATABASE other").unwrap();

    session.run("CREATE TABLE t (a BIGINT)").unwrap();
    session.run("INSERT INTO t VALUES (1)").unwrap();

    session.run("USE other").unwrap();
    // `t` here is a different table, in the other schema.
    session.run("CREATE TABLE t (a BIGINT)").unwrap();
    session.run("INSERT INTO t VALUES (2)").unwrap();
    assert_eq!(
        session.run("SELECT a FROM t").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(2)]])
    );
    // The first schema's table is still reachable by qualifying it.
    assert_eq!(
        session.run("SELECT a FROM test.t").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(1)]])
    );
    let StmtOutput::Rows { columns, rows } = session.run_with_columns("SHOW TABLES").unwrap()
    else {
        panic!("SHOW TABLES answers with rows");
    };
    assert_eq!(columns.len(), 1);
    assert_eq!(columns[0].0, "Tables_in_other");
    assert_eq!(rows, vec![vec![Datum::new_string_datum("t")]]);

    session.run("USE test").unwrap();
    assert_eq!(
        session.run("SELECT a FROM t").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(1)]])
    );
    // Writes follow the current schema too.
    session.run("UPDATE t SET a = 10").unwrap();
    assert_eq!(
        session.run("SELECT a FROM other.t").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(2)]])
    );
}

/// DROP TABLE, checked against captured TiDB behavior: a missing name is
/// 1051, IF EXISTS suppresses it, and a mixed list still drops the tables
/// that exist BEFORE reporting the error.
#[test]
fn drop_table() {
    let mut session = Session::new();
    for name in ["d1", "d2", "d3"] {
        session
            .run(&format!("CREATE TABLE {name} (a BIGINT)"))
            .unwrap();
    }
    let tables = |session: &mut Session| match session.run_with_columns("SHOW TABLES").unwrap() {
        StmtOutput::Rows { rows, .. } => rows
            .into_iter()
            .map(|row| datum_text(&row[0]).unwrap())
            .collect::<Vec<_>>(),
        other => panic!("expected rows, got {other:?}"),
    };

    // Captured: [schema:1051]Unknown table 'test.nosuch'
    assert_eq!(
        crate::tests_support::err_code(session.run("DROP TABLE nosuch")),
        1051
    );
    // Captured: IF EXISTS is a no-op.
    session.run("DROP TABLE IF EXISTS nosuch").unwrap();

    // Captured: `drop table d1, nosuch` errors AND still drops d1.
    crate::tests_support::assert_err(
        session.run("DROP TABLE d1, nosuch"),
        1051,
        "Unknown table 'test.nosuch'",
    );
    assert_eq!(tables(&mut session), vec!["d2".to_owned(), "d3".to_owned()]);

    // A multi-table drop removes them all.
    session.run("DROP TABLE d2, d3").unwrap();
    assert!(tables(&mut session).is_empty());

    // A dropped name can be recreated with a different shape, so the drop
    // removed the metadata rather than only the rows.
    session.run("CREATE TABLE d2 (b BIGINT)").unwrap();
    assert_eq!(
        session.run("SELECT b FROM d2").unwrap(),
        StmtResult::Rows(vec![])
    );
    // The rows are gone too: a recreated table starts empty.
    session.run("INSERT INTO d2 VALUES (1)").unwrap();
    session.run("DROP TABLE d2").unwrap();
    session.run("CREATE TABLE d2 (b BIGINT)").unwrap();
    assert_eq!(
        session.run("SELECT b FROM d2").unwrap(),
        StmtResult::Rows(vec![])
    );
}

/// ALTER TABLE ADD/DROP COLUMN, checked against captured TiDB behavior.
/// The one that matters most: ADD COLUMN ... DEFAULT 7 makes rows written
/// EARLIER read back 7, without rewriting them.
#[test]
fn alter_table_columns() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE a (id BIGINT PRIMARY KEY, v BIGINT)")
        .unwrap();
    session
        .run("INSERT INTO a VALUES (1, 10), (2, 20)")
        .unwrap();

    // Captured: [[1 10 7] [2 20 7]] -- the existing rows take the default.
    session
        .run("ALTER TABLE a ADD COLUMN w BIGINT DEFAULT 7")
        .unwrap();
    assert_eq!(
        session.run("SELECT id, v, w FROM a").unwrap(),
        StmtResult::Rows(vec![
            vec![Datum::Int(1), Datum::Int(10), Datum::Int(7)],
            vec![Datum::Int(2), Datum::Int(20), Datum::Int(7)],
        ])
    );
    // Captured: without a default the existing rows read NULL.
    session.run("ALTER TABLE a ADD COLUMN x BIGINT").unwrap();
    assert_eq!(
        session.run("SELECT id, x FROM a").unwrap(),
        StmtResult::Rows(vec![
            vec![Datum::Int(1), Datum::Null],
            vec![Datum::Int(2), Datum::Null],
        ])
    );

    let columns = |session: &mut Session| match session.run_with_columns("DESCRIBE a").unwrap() {
        StmtOutput::Rows { rows, .. } => rows
            .into_iter()
            .map(|row| datum_text(&row[0]).unwrap())
            .collect::<Vec<_>>(),
        other => panic!("expected rows, got {other:?}"),
    };
    // Captured order after FIRST then AFTER v: y, id, v, z, w, x.
    session
        .run("ALTER TABLE a ADD COLUMN y BIGINT FIRST")
        .unwrap();
    session
        .run("ALTER TABLE a ADD COLUMN z BIGINT AFTER v")
        .unwrap();
    assert_eq!(columns(&mut session), ["y", "id", "v", "z", "w", "x"]);

    // A new column is written and read like any other, and the rows that
    // predate it still report their defaults.
    session
        .run("INSERT INTO a (id, v, w, x, y, z) VALUES (3, 30, 1, 2, 3, 4)")
        .unwrap();
    assert_eq!(
        session.run("SELECT w FROM a WHERE id = 3").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(1)]])
    );

    // Captured: DROP COLUMN removes it from the schema.
    session.run("ALTER TABLE a DROP COLUMN w").unwrap();
    assert_eq!(columns(&mut session), ["y", "id", "v", "z", "x"]);
    assert!(session.run("SELECT w FROM a").is_err());

    // Captured error codes.
    assert_eq!(
        crate::tests_support::err_code(session.run("ALTER TABLE a ADD COLUMN v BIGINT")),
        1060
    );
    crate::tests_support::assert_err(
        session.run("ALTER TABLE a DROP COLUMN nosuch"),
        1091,
        "Can't DROP 'nosuch'; check that column/key exists",
    );
    session.run("CREATE TABLE one (a BIGINT)").unwrap();
    crate::tests_support::assert_err(
        session.run("ALTER TABLE one DROP COLUMN a"),
        1090,
        "can't drop only column a in table one",
    );
    crate::tests_support::assert_err(
        session.run("ALTER TABLE a DROP COLUMN id"),
        8200,
        "Unsupported drop integer primary key",
    );

    // Captured: a SINGLE-column index is dropped along with its column,
    // while a COMPOSITE one refuses the drop with 8200.
    session
        .run("CREATE TABLE ix (a BIGINT, b BIGINT, KEY kb (b))")
        .unwrap();
    session.run("INSERT INTO ix VALUES (1, 2)").unwrap();
    session.run("ALTER TABLE ix DROP COLUMN b").unwrap();
    let create_ix = match session.run_with_columns("SHOW CREATE TABLE ix").unwrap() {
        StmtOutput::Rows { rows, .. } => datum_text(&rows[0][1]).unwrap(),
        other => panic!("expected rows, got {other:?}"),
    };
    assert!(!create_ix.contains("kb"), "the index went with the column");
    assert_eq!(
        session.run("SELECT a FROM ix").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(1)]])
    );

    // A unique single-column index behaves the same way.
    session
        .run("CREATE TABLE uq (a BIGINT, b BIGINT, UNIQUE KEY ua (a))")
        .unwrap();
    session.run("ALTER TABLE uq DROP COLUMN a").unwrap();

    // A composite index refuses it, and the table is unchanged.
    session
        .run("CREATE TABLE comp (a BIGINT, b BIGINT, c BIGINT, KEY kab (a, b))")
        .unwrap();
    crate::tests_support::assert_err(
        session.run("ALTER TABLE comp DROP COLUMN a"),
        8200,
        "can't drop column a with composite index covered or Primary Key covered now",
    );
    let create_comp = match session.run_with_columns("SHOW CREATE TABLE comp").unwrap() {
        StmtOutput::Rows { rows, .. } => datum_text(&rows[0][1]).unwrap(),
        other => panic!("expected rows, got {other:?}"),
    };
    assert!(create_comp.contains("KEY `kab` (`a`,`b`)"));

    // An unknown table is an error.
    assert!(session
        .run("ALTER TABLE nosuch ADD COLUMN a BIGINT")
        .is_err());
}

#[test]
fn alter_table_order_by_matches_tidb_compatibility_behavior() {
    let mut session = Session::new();
    session.run("CREATE TABLE heap (a BIGINT)").unwrap();

    // Go does not validate or physically apply the ORDER BY list.
    assert_eq!(
        session
            .run("ALTER TABLE heap ORDER BY missing DESC")
            .unwrap(),
        StmtResult::Affected(0)
    );
    assert!(warnings_of(&session).is_empty());
    session
        .run("ALTER TABLE heap ADD COLUMN b BIGINT DEFAULT 7")
        .unwrap();
    session.run("INSERT INTO heap (a) VALUES (3)").unwrap();
    assert_eq!(
        row_text(session.run("SELECT a, b FROM heap")),
        vec![vec!["3", "7"]]
    );

    session
        .run("CREATE TABLE clustered (id BIGINT PRIMARY KEY CLUSTERED, v BIGINT)")
        .unwrap();
    session
        .run("ALTER TABLE clustered ORDER BY v DESC")
        .unwrap();
    assert_eq!(
        warnings_of(&session),
        vec![(
            1105,
            "ORDER BY ignored as there is a user-defined clustered index in the table 'clustered'"
                .to_owned(),
        )]
    );

    // The source checks GetPkColInfo(), not PKIsHandle. Consequently the
    // same warning is emitted for an explicitly nonclustered primary key.
    session
        .run("CREATE TABLE nonclustered (id BIGINT PRIMARY KEY NONCLUSTERED, v BIGINT)")
        .unwrap();
    session.run("ALTER TABLE nonclustered ORDER BY v").unwrap();
    assert_eq!(
        warnings_of(&session),
        vec![(
            1105,
            "ORDER BY ignored as there is a user-defined clustered index in the table 'nonclustered'"
                .to_owned(),
        )]
    );
}

/// ALTER TABLE MODIFY / CHANGE COLUMN, checked against captured TiDB
/// output (`alter table t modify column ...` on a mock store).
///
/// NOT PORTED from Go's own DDL suites: the concurrent/rollback schema
/// states (this tier applies a DDL atomically), reorg-worker batching,
/// and the type changes needing a full index rebuild across a partitioned
/// table -- none of those surfaces exist here.
#[test]
fn modify_column() {
    let mut session = Session::new();
    session
            .run("CREATE TABLE t (a BIGINT PRIMARY KEY, b VARCHAR(10), c BIGINT NOT NULL DEFAULT 5, KEY kb (b))")
            .unwrap();
    session
        .run("INSERT INTO t VALUES (1, 'xx', 7), (2, 'yy', 8)")
        .unwrap();

    // Captured: widening keeps the rows, and the index still reads.
    session
        .run("ALTER TABLE t MODIFY COLUMN b VARCHAR(20)")
        .unwrap();
    assert_eq!(
        session.run("SELECT a FROM t WHERE b = 'xx'").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(1)]])
    );

    // Captured: CHANGE renames the column, and the rows survive.
    session
        .run("ALTER TABLE t CHANGE COLUMN c d BIGINT")
        .unwrap();
    assert_eq!(
        session.run("SELECT a, d FROM t").unwrap(),
        StmtResult::Rows(vec![
            vec![Datum::Int(1), Datum::Int(7)],
            vec![Datum::Int(2), Datum::Int(8)],
        ])
    );
    assert!(session.run("SELECT c FROM t").is_err());

    // Captured: an unknown column is 1054 naming the table, unless the
    // statement says IF EXISTS.
    crate::tests_support::assert_err(
        session.run("ALTER TABLE t MODIFY COLUMN nosuch BIGINT"),
        1054,
        "Unknown column 'nosuch' in 't'",
    );
    crate::tests_support::assert_err(
        session.run("ALTER TABLE t CHANGE COLUMN nosuch e BIGINT"),
        1054,
        "Unknown column 'nosuch' in 't'",
    );
    session
        .run("ALTER TABLE t MODIFY COLUMN IF EXISTS nosuch BIGINT")
        .unwrap();

    // Captured: a value the new type cannot read is 1292, and the table is
    // left untouched.
    let error = session
        .run("ALTER TABLE t MODIFY COLUMN b BIGINT")
        .expect_err("'xx' is not an integer")
        .to_mysql_error();
    assert_eq!(error.code, 1292, "{}", error.message);
    assert_eq!(
        row_text(session.run("SELECT b FROM t WHERE a = 1")),
        [["xx"]]
    );

    // Go's `checkModifyTypes` reports 8200 before touching the table for any
    // primary key column whose change needs reorganization, clustered or not
    // (`reorg_partition.result` records the NONCLUSTERED refusal); widening
    // an integer is metadata-only.
    crate::tests_support::assert_err(
        session.run("ALTER TABLE t MODIFY COLUMN a VARCHAR(10)"),
        8200,
        "Unsupported modify column: this column has primary key flag",
    );
    crate::tests_support::assert_err(
        session.run("ALTER TABLE t MODIFY COLUMN a INT"),
        8200,
        "Unsupported modify column: this column has primary key flag",
    );
    session
        .run("CREATE TABLE nonclustered_handle (a INT PRIMARY KEY NONCLUSTERED)")
        .unwrap();
    crate::tests_support::assert_err(
        session.run("ALTER TABLE nonclustered_handle MODIFY COLUMN a VARCHAR(20)"),
        8200,
        "Unsupported modify column: this column has primary key flag",
    );
    session
        .run("ALTER TABLE nonclustered_handle MODIFY COLUMN a BIGINT")
        .unwrap();

    // Captured: an index cannot cover a full BLOB/TEXT column (1170).
    crate::tests_support::assert_err(
        session.run("ALTER TABLE t MODIFY COLUMN b TEXT"),
        1170,
        "BLOB/TEXT column 'b' used in key specification without a key length",
    );

    // Captured: NOT NULL and DEFAULT come from the new definition.
    session
        .run("ALTER TABLE t MODIFY COLUMN b VARCHAR(20) NOT NULL")
        .unwrap();
    assert!(session.run("INSERT INTO t (a, d) VALUES (3, 1)").is_err());
    session
        .run("ALTER TABLE t MODIFY COLUMN d BIGINT DEFAULT 3")
        .unwrap();

    // Captured: FIRST and AFTER move the column, rows and index included.
    session
        .run("ALTER TABLE t MODIFY COLUMN b VARCHAR(20) NOT NULL FIRST")
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT * FROM t")),
        [["xx", "1", "7"], ["yy", "2", "8"]]
    );
    session
        .run("ALTER TABLE t CHANGE COLUMN b bb VARCHAR(20) NOT NULL AFTER d")
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT * FROM t")),
        [["1", "7", "xx"], ["2", "8", "yy"]]
    );
    // The renamed, moved column still reads through its index.
    assert_eq!(
        session.run("SELECT a FROM t WHERE bb = 'xx'").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(1)]])
    );

    // Captured: renaming onto an existing column is 1060; renaming a
    // column to its own name is allowed.
    crate::tests_support::assert_err(
        session.run("ALTER TABLE t CHANGE COLUMN bb a VARCHAR(20)"),
        1060,
        "Duplicate column name 'a'",
    );
    session
        .run("ALTER TABLE t CHANGE COLUMN d d BIGINT")
        .unwrap();

    // Go MODIFY admission rejects stored NULL with 1265 at row 1; a
    // convertible string becomes the new type.
    let mut session = Session::new();
    session
        .run("CREATE TABLE u (a BIGINT, b VARCHAR(10), c BIGINT)")
        .unwrap();
    session.run("INSERT INTO u VALUES (1, '12', NULL)").unwrap();
    let error = session
        .run("ALTER TABLE u MODIFY COLUMN c BIGINT NOT NULL")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(
        (error.code, error.message.as_str()),
        (1265, "Data truncated for column 'c' at row 1")
    );
    session.run("ALTER TABLE u MODIFY COLUMN b BIGINT").unwrap();
    assert_eq!(
        session.run("SELECT b FROM u").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(12)]])
    );

    // Captured: a value too wide for the narrowed type is 1265, and the
    // table keeps its old definition.
    session
        .run("CREATE TABLE w (a BIGINT, b VARCHAR(10))")
        .unwrap();
    session.run("INSERT INTO w VALUES (1, 'xxxxxxxx')").unwrap();
    let error = session
        .run("ALTER TABLE w MODIFY COLUMN b VARCHAR(3)")
        .expect_err("'xxxxxxxx' does not fit VARCHAR(3)")
        .to_mysql_error();
    assert_eq!(
        (error.code, error.message.as_str()),
        (1265, "Data truncated for column 'b', value is 'xxxxxxxx'")
    );
    assert_eq!(row_text(session.run("SELECT b FROM w")), [["xxxxxxxx"]]);
}

/// CREATE INDEX / DROP INDEX / ALTER TABLE ADD INDEX, checked against
/// captured TiDB behavior -- including that CREATE INDEX backfills the
/// rows that already exist.
#[test]
fn index_ddl() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE i1 (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)")
        .unwrap();
    session
        .run("INSERT INTO i1 VALUES (1, 10, 1), (2, 20, 1), (3, 10, 2)")
        .unwrap();

    // The index is backfilled, so it finds rows written before it existed.
    // Captured: select id from i1 where a = 10 -> [[1] [3]].
    session.run("CREATE INDEX ia ON i1 (a)").unwrap();
    assert_eq!(
        session.run("SELECT id FROM i1 WHERE a = 10").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(1)], vec![Datum::Int(3)]])
    );
    // SHOW CREATE TABLE reports it, captured as KEY `ia` (`a`).
    let create =
        |session: &mut Session| match session.run_with_columns("SHOW CREATE TABLE i1").unwrap() {
            StmtOutput::Rows { rows, .. } => datum_text(&rows[0][1]).unwrap(),
            other => panic!("expected rows, got {other:?}"),
        };
    assert!(create(&mut session).contains("KEY `ia` (`a`)"));

    // Captured: a duplicate index name is 1061.
    assert_eq!(
        crate::tests_support::err_code(session.run("CREATE INDEX ia ON i1 (b)")),
        1061
    );
    // Captured: a unique index over data that already collides is 1062
    // naming table.index, and the index is NOT created.
    crate::tests_support::assert_err(
        session.run("CREATE UNIQUE INDEX ua ON i1 (a)"),
        1062,
        "Duplicate entry '10' for key 'i1.ua'",
    );
    assert!(!create(&mut session).contains("ua"));

    // A unique index over data that does not collide is created.
    session.run("CREATE UNIQUE INDEX ub ON i1 (b, a)").unwrap();
    assert!(create(&mut session).contains("UNIQUE KEY `ub` (`b`,`a`)"));
    // It is enforced from then on.
    assert!(session.run("INSERT INTO i1 VALUES (4, 10, 1)").is_err());

    // DROP INDEX removes it, and its entries with it: the same insert now
    // succeeds.
    session.run("DROP INDEX ub ON i1").unwrap();
    assert!(!create(&mut session).contains("ub"));
    session.run("INSERT INTO i1 VALUES (4, 10, 1)").unwrap();

    // Captured: dropping one that does not exist is 1091.
    crate::tests_support::assert_err(
        session.run("DROP INDEX nosuch ON i1"),
        1091,
        "index nosuch doesn't exist",
    );

    // ALTER TABLE ADD INDEX takes the same path.
    session.run("ALTER TABLE i1 ADD INDEX ic (b)").unwrap();
    assert!(create(&mut session).contains("KEY `ic` (`b`)"));
    session.run("ALTER TABLE i1 DROP INDEX ic").unwrap();
    assert!(!create(&mut session).contains("ic"));

    // An index over an unknown column is rejected.
    assert!(session.run("CREATE INDEX bad ON i1 (nosuch)").is_err());
}

/// TRUNCATE TABLE, checked against captured TiDB behavior: the rows go,
/// the definition stays, and the auto-increment counter restarts.
#[test]
fn truncate_table() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (id BIGINT AUTO_INCREMENT PRIMARY KEY, v BIGINT, KEY kv (v))")
        .unwrap();
    session
        .run("INSERT INTO t1 (v) VALUES (1), (2), (3)")
        .unwrap();
    assert_eq!(
        session.run("SELECT id FROM t1").unwrap(),
        StmtResult::Rows(vec![
            vec![Datum::Int(1)],
            vec![Datum::Int(2)],
            vec![Datum::Int(3)]
        ])
    );

    session.run("TRUNCATE TABLE t1").unwrap();
    // Captured: no rows remain.
    assert_eq!(
        session.run("SELECT id FROM t1").unwrap(),
        StmtResult::Rows(vec![])
    );
    // Captured: the next auto-increment insert starts over at 1.
    session.run("INSERT INTO t1 (v) VALUES (9)").unwrap();
    assert_eq!(
        session.run("SELECT id FROM t1").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(1)]])
    );
    // Captured: the definition, including the index, survives.
    let create = match session.run_with_columns("SHOW CREATE TABLE t1").unwrap() {
        StmtOutput::Rows { rows, .. } => datum_text(&rows[0][1]).unwrap(),
        other => panic!("expected rows, got {other:?}"),
    };
    assert!(create.contains("AUTO_INCREMENT"));
    assert!(create.contains("KEY `kv` (`v`)"));

    // The index entries went with the rows: a read through the index sees
    // only what was written after the truncate.
    assert_eq!(
        session.run("SELECT id FROM t1 WHERE v = 1").unwrap(),
        StmtResult::Rows(vec![])
    );
    assert_eq!(
        session.run("SELECT id FROM t1 WHERE v = 9").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(1)]])
    );

    // Captured: truncating a table that does not exist is 1146.
    crate::tests_support::assert_err(
        session.run("TRUNCATE TABLE nosuch"),
        1146,
        "Table 'test.nosuch' doesn't exist",
    );
}

#[test]
fn rename_table() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE t1 (id BIGINT PRIMARY KEY, v BIGINT, KEY kv (v))")
        .unwrap();
    session.run("INSERT INTO t1 VALUES (1, 9)").unwrap();

    // Captured: the table is renamed and keeps its rows.
    session.run("RENAME TABLE t1 TO t2").unwrap();
    assert_eq!(
        session.run("SELECT id, v FROM t2").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(1), Datum::Int(9)]])
    );
    assert!(session.run("SELECT id FROM t1").is_err());
    // Its indexes come along, so a read through one still works.
    assert_eq!(
        session.run("SELECT id FROM t2 WHERE v = 9").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(1)]])
    );

    // Captured: renaming onto an existing name is 1050.
    session.run("CREATE TABLE t3 (a BIGINT)").unwrap();
    assert_eq!(
        crate::tests_support::err_code(session.run("RENAME TABLE t2 TO t3")),
        1050
    );
    // Captured: renaming a table that does not exist is 1146.
    crate::tests_support::assert_err(
        session.run("RENAME TABLE nosuch TO t9"),
        1146,
        "Table 'test.nosuch' doesn't exist",
    );

    // Captured: ALTER TABLE ... RENAME TO is the same operation.
    session.run("ALTER TABLE t2 RENAME TO t4").unwrap();
    match session.run_with_columns("SHOW TABLES").unwrap() {
        StmtOutput::Rows { rows, .. } => assert_eq!(
            rows.into_iter()
                .map(|row| datum_text(&row[0]).unwrap())
                .collect::<Vec<_>>(),
            vec!["t3".to_owned(), "t4".to_owned()]
        ),
        other => panic!("expected rows, got {other:?}"),
    }

    // A rename may move the table to another schema.
    session.run("CREATE DATABASE other").unwrap();
    session.run("RENAME TABLE t4 TO other.moved").unwrap();
    assert_eq!(
        session.run("SELECT id FROM other.moved").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(1)]])
    );

    // The renamed table reports its NEW name in a duplicate-key error,
    // which is the table.index form TiDB uses.
    session
        .run("CREATE TABLE dup (a BIGINT, UNIQUE KEY ua (a))")
        .unwrap();
    session.run("INSERT INTO dup VALUES (1)").unwrap();
    session.run("RENAME TABLE dup TO dup2").unwrap();
    crate::tests_support::assert_err(
        session.run("INSERT INTO dup2 VALUES (1)"),
        1062,
        "Duplicate entry '1' for key 'dup2.ua'",
    );
}

/// A rename that cannot be carried out MOVES NOTHING.
///
/// Captured with `difftests/gorun`: after `rename table d1.src to
/// nosuchdb.t`, `select * from d1.src` still returns both rows and `show
/// tables` still lists `src`. Every assertion below therefore reads the
/// SOURCE back rather than only checking that an error came out -- an
/// error-only assertion cannot tell a rename that refused from a rename that
/// destroyed the table and then reported failure.
#[test]
fn a_refused_rename_leaves_the_source_table_readable() {
    let mut session = Session::new();
    session.run("CREATE DATABASE d1").unwrap();
    session.run("USE d1").unwrap();
    session.run("CREATE TABLE src (a BIGINT)").unwrap();
    session.run("INSERT INTO src VALUES (1), (2)").unwrap();

    let rows = StmtResult::Rows(vec![vec![Datum::Int(1)], vec![Datum::Int(2)]]);

    // Captured: 1025, and `d1.src` survives with both rows.
    assert_eq!(
        crate::tests_support::err_code(session.run("RENAME TABLE d1.src TO nosuchdb.t")),
        1025
    );
    assert_eq!(session.run("SELECT a FROM d1.src").unwrap(), rows);

    // `ALTER TABLE ... RENAME TO` is the same operation and the same refusal.
    crate::tests_support::assert_err(session.run("ALTER TABLE d1.src RENAME TO nosuchdb.t"), 1025, "Error on rename of 'd1.src' to 'nosuchdb.t' (errno: 168 - Database `nosuchdb` doesn't exist)");
    assert_eq!(session.run("SELECT a FROM d1.src").unwrap(), rows);

    // Captured: renaming a table onto ITSELF is refused as 1050, and the
    // table is still there afterwards.
    crate::tests_support::assert_err(
        session.run("RENAME TABLE d1.src TO d1.src"),
        1050,
        "Table 'd1.src' already exists",
    );
    assert_eq!(session.run("SELECT a FROM d1.src").unwrap(), rows);

    // Captured: a multi-pair rename is ALL OR NOTHING. `d1.src TO d1.moved`
    // would succeed on its own, but the second pair fails, so `src` keeps
    // its name and `moved` never appears.
    assert!(session
        .run("RENAME TABLE d1.src TO d1.moved, d1.nope TO d1.q")
        .is_err());
    assert_eq!(session.run("SELECT a FROM d1.src").unwrap(), rows);
    assert!(session.run("SELECT a FROM d1.moved").is_err());

    // The same for a second pair that names a missing SCHEMA rather than a
    // missing table -- the destructive shape this test exists for.
    crate::tests_support::assert_err(
        session.run("RENAME TABLE d1.src TO d1.moved, d1.src TO nosuchdb.q"),
        1146,
        "Table 'd1.src' doesn't exist",
    );
    assert_eq!(session.run("SELECT a FROM d1.src").unwrap(), rows);

    // The success path still works, including across schemas, and staging
    // does not break a chain whose later pair reuses a name freed earlier.
    session.run("CREATE DATABASE d2").unwrap();
    session.run("CREATE TABLE d1.other (a BIGINT)").unwrap();
    session.run("INSERT INTO d1.other VALUES (7)").unwrap();
    session
        .run("RENAME TABLE d1.src TO d2.src, d1.other TO d1.src")
        .unwrap();
    assert_eq!(session.run("SELECT a FROM d2.src").unwrap(), rows);
    assert_eq!(
        session.run("SELECT a FROM d1.src").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(7)]])
    );
}

/// Go `getDefaultValue` + `checkDefaultValue`: a written DEFAULT is
/// normalized and checked against the column's own type at DDL time,
/// checked against captured TiDB output.
///
/// NOT PORTED: the function-call defaults (`CURRENT_TIMESTAMP`), the
/// ENUM/SET forms with their own index rules, and BIT columns -- each is
/// its own arm of Go's `getDefaultValue` and none of those column types
/// reaches this tier yet.
#[test]
fn column_default_is_normalized_and_checked() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE t (a BIGINT, d DECIMAL(10,3) DEFAULT 1.5, \
                 i INT DEFAULT 7.6, v VARCHAR(4) DEFAULT 'ab')",
        )
        .unwrap();

    // Captured: only the integer and float/double types normalize their
    // stored default, so SHOW CREATE reports 8 for the INT column while
    // the DECIMAL column keeps the literal as written.
    let created = show_create(&mut session, "t");
    assert!(
        created.contains("`d` decimal(10,3) DEFAULT '1.5'"),
        "{created}"
    );
    assert!(created.contains("`i` int DEFAULT '8'"), "{created}");
    assert!(created.contains("`v` varchar(4) DEFAULT 'ab'"), "{created}");

    // Captured: a row that takes the defaults casts them to the column,
    // so the decimal reaches the column's own scale here.
    session.run("INSERT INTO t (a) VALUES (1)").unwrap();
    assert_eq!(
        row_text(session.run("SELECT a, d, i, v FROM t")),
        [["1", "1.500", "8", "ab"]]
    );

    // Captured: a default the column cannot hold is 1067 at DDL time.
    for sql in [
        "CREATE TABLE w (v VARCHAR(4) DEFAULT 'abcdefg')",
        "CREATE TABLE x (i INT DEFAULT 'zz')",
    ] {
        match session.run(sql) {
            Err(error) => {
                let reported = error.to_mysql_error();
                assert_eq!(reported.code, 1067, "{sql}");
                assert!(
                    reported.message.starts_with("Invalid default value for "),
                    "{sql}: {}",
                    reported.message
                );
            }
            Ok(other) => panic!("expected 1067 from {sql}, got {other:?}"),
        }
    }
    // A numeric string a column CAN hold is accepted and kept.
    session.run("CREATE TABLE y (i INT DEFAULT '12')").unwrap();
    session
        .run("INSERT INTO y (i) VALUES (DEFAULT)")
        .unwrap_or_else(|_| {
            // `VALUES (DEFAULT)` is not parsed at this tier; an omitted
            // column takes the same path.
            session.run("INSERT INTO y () VALUES ()").unwrap()
        });
    assert_eq!(row_text(session.run("SELECT i FROM y")), [["12"]]);

    // Captured: ALTER TABLE ADD COLUMN runs the same normalization and
    // check, and existing rows read the cast default.
    session
        .run("ALTER TABLE t ADD COLUMN e DECIMAL(6,2) DEFAULT 3.14159")
        .unwrap();
    let created = show_create(&mut session, "t");
    assert!(
        created.contains("`e` decimal(6,2) DEFAULT '3.14159'"),
        "{created}"
    );
    assert_eq!(row_text(session.run("SELECT e FROM t")), [["3.14"]]);
    assert_eq!(
        crate::tests_support::err_code(
            session.run("ALTER TABLE t ADD COLUMN f VARCHAR(2) DEFAULT 'toolong'")
        ),
        1067
    );
}

/// What a declared column type REPORTS on the three surfaces that report it,
/// which is two rules pulling in opposite directions.
///
/// A width the declaration omits is FILLED IN: Go's parser leaves the flen
/// unspecified and `setCharsetCollationFlenDecimal` gives it the type's
/// default, which is why `DECIMAL` reads back as `decimal(10,0)`. A width on
/// an INTEGER is then DROPPED again when the type is printed, because
/// `deprecate-integer-display-length` defaults to true and
/// `parsertypes.CompactStr` omits the suffix -- so `BIGINT` and `BIGINT(30)`
/// are the same `bigint`, and the stored flen (still 20, still what
/// `NUMERIC_PRECISION` is derived from) is simply not shown.
///
/// The three surfaces are pinned TOGETHER because Go reaches them through
/// different code -- `SHOW CREATE TABLE` and `SHOW COLUMNS` through
/// `GetTypeDesc`, `information_schema.columns` through `InfoSchemaStr` -- and
/// a normalization that fixed only one of them would be a regression.
///
/// The oracle is `tests/integrationtest/r/explain.result`, which records a
/// real `tidb-server`:
///
/// ```text
/// create table t (id int, c1 timestamp);
/// show columns from t;
/// Field  Type       Null  Key  Default  Extra
/// id     int        YES        NULL
/// c1     timestamp  YES        NULL
/// ```
///
/// Note that a `gorun` capture disagrees and says `int(11)`: the switch is a
/// process-wide variable that only `cmd/tidb-server/main.go` sets from the
/// config, so an in-process harness leaves it off. The recorded `.result` is
/// the one that describes a running node.
///
/// `TINYINT(1)` and `BIT`/`YEAR`/`CHAR`/`VARCHAR`/`DECIMAL` are the
/// counter-examples that keep this from being read as either rule alone:
/// `BOOL` must stay `tinyint(1)` (MySQL 8.0 keeps it so connectors can still
/// recognise a boolean), and the non-integer widths are never dropped.
#[test]
fn a_declared_type_without_a_width_normalizes_to_its_default() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE w (a BIGINT, b INT, c SMALLINT, d TINYINT, e MEDIUMINT, \
             h BIGINT(30), i DECIMAL, j FLOAT, k DOUBLE, l CHAR, m VARCHAR(7), \
             n YEAR, o BIT, p BOOL)",
        )
        .unwrap();
    let expected = [
        ("a", "bigint"),
        ("b", "int"),
        ("c", "smallint"),
        ("d", "tinyint"),
        ("e", "mediumint"),
        ("h", "bigint"),
        ("i", "decimal(10,0)"),
        ("j", "float"),
        ("k", "double"),
        ("l", "char(1)"),
        ("m", "varchar(7)"),
        ("n", "year(4)"),
        ("o", "bit(1)"),
        ("p", "tinyint(1)"),
    ];

    let created = show_create(&mut session, "w");
    for (column, printed) in expected {
        assert!(
            created.contains(&format!("`{column}` {printed} ")),
            "SHOW CREATE TABLE is missing `{column}` {printed}:\n{created}"
        );
    }

    let described = row_text(session.run("SHOW COLUMNS FROM w"));
    let reported = row_text(session.run(
        "SELECT column_name, column_type FROM information_schema.columns \
         WHERE table_name = 'w' ORDER BY ordinal_position",
    ));
    for (index, (column, printed)) in expected.iter().enumerate() {
        assert_eq!(
            (described[index][0].as_str(), described[index][1].as_str()),
            (*column, *printed),
            "SHOW COLUMNS"
        );
        assert_eq!(
            (reported[index][0].as_str(), reported[index][1].as_str()),
            (*column, *printed),
            "information_schema.columns"
        );
    }
}

/// Creating an object in a schema that does not exist is Go's 1049, and --
/// the half an error-only assertion would miss -- it creates NOTHING.
///
/// This used to report success and silently discard the table:
/// `SessionExtendedInfoSchema::register_in` returned `()` and its body was an `if let Some(..)`
/// over the schema map, so an absent schema dropped the built table on the
/// floor. `CREATE TABLE nosuchdb.t` answered "Query OK" and the table was
/// never there.
///
/// Captured from real TiDB (`rust/difftests/gorun`, with the error text
/// printed), against a mock-store session:
///
/// ```text
/// create table nosuchdb.t (a bigint)        ERR [schema:1049]Unknown database 'nosuchdb'
/// select a from nosuchdb.t                  ERR [schema:1146]Table 'nosuchdb.t' doesn't exist
/// create view nosuchdb.v as select 1        ERR [schema:1049]Unknown database 'nosuchdb'
/// create table if not exists nosuchdb.t2 .. ERR [schema:1049]Unknown database 'nosuchdb'
/// create sequence nosuchdb.s                ERR [schema:1049]Unknown database 'nosuchdb'
/// create table nosuchdb.c like test.src     ERR [schema:1049]Unknown database 'nosuchdb'
/// create table nosuchdb.c2 like nosuchsrc.q ERR [schema:1146]Table 'nosuchsrc.q' doesn't exist
/// ```
///
/// The last two are the ordering: a `LIKE` source is resolved BEFORE the
/// target's schema is looked at, so a missing source wins.
#[test]
fn creating_in_an_unknown_schema_creates_nothing() {
    let mut session = Session::new();
    session.run("CREATE TABLE src (a BIGINT)").unwrap();

    // IF NOT EXISTS does not soften 1049: it excuses an existing TABLE, not
    // an absent schema.
    for statement in [
        "CREATE TABLE nosuchdb.t (a BIGINT)",
        "CREATE TABLE IF NOT EXISTS nosuchdb.t (a BIGINT)",
        "CREATE TABLE nosuchdb.t LIKE test.src",
        "CREATE VIEW nosuchdb.v AS SELECT 1",
        "CREATE SEQUENCE nosuchdb.s",
    ] {
        let error = session.run(statement).unwrap_err().to_mysql_error();
        assert_eq!(error.code, 1049, "{statement}");
        assert_eq!(error.message, "Unknown database 'nosuchdb'", "{statement}");
    }

    // A missing LIKE source is reported before the missing target schema.
    let error = session
        .run("CREATE TABLE nosuchdb.t LIKE nosuchsrc.q")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1146);
    assert_eq!(error.message, "Table 'nosuchsrc.q' doesn't exist");

    // Nothing was created. An error-only assertion passes just as happily
    // when the table WAS built and then discarded, so query it back: the
    // schema itself must still be absent, and every name in it unreachable.
    let error = session.run("USE nosuchdb").unwrap_err().to_mysql_error();
    assert_eq!(error.code, 1049);
    for statement in [
        "SELECT a FROM nosuchdb.t",
        "SELECT * FROM nosuchdb.v",
        "SELECT NEXTVAL(nosuchdb.s)",
    ] {
        assert!(session.run(statement).is_err(), "{statement}");
    }

    // And the same statements work once the schema exists, which pins that
    // the refusal is about the schema and not about the statement.
    session.run("CREATE DATABASE nosuchdb").unwrap();
    session.run("CREATE TABLE nosuchdb.t (a BIGINT)").unwrap();
    session.run("CREATE VIEW nosuchdb.v AS SELECT 1").unwrap();
    session.run("CREATE SEQUENCE nosuchdb.s").unwrap();
    session.run("INSERT INTO nosuchdb.t VALUES (7)").unwrap();
    assert_eq!(
        session.run("SELECT a FROM nosuchdb.t").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(7)]])
    );
}

/// `IF EXISTS` / `IF NOT EXISTS` do not silence the object that was not
/// there -- they DEMOTE it, and Go's third warning level is where it lands.
///
/// Every expectation below is a `gorun` capture against a real TiDB session,
/// taken because the integration replay cannot see any of this: it compares
/// warnings on 28 of 4,906 statements, and `drop table if exists` is in none
/// of the 28 while being in nearly every recorded file. Before this test the
/// engine answered all of them with an EMPTY buffer, and there was no `Note`
/// level to answer them with.
///
/// The multi-name cases are here because they constrain the shape: Go reports
/// EVERY missing name, one note each, and when there is no `IF EXISTS` it
/// joins the same list into ONE error -- `Unknown table 'test.a,test.b'`, not
/// the first name alone.
#[test]
fn if_exists_demotes_the_error_it_swallowed_to_a_note() {
    let mut session = Session::new();
    let seen = |session: &Session| -> Vec<String> {
        session
            .warnings()
            .iter()
            .map(|w| format!("{}|{}|{}", w.level.as_str(), w.code(), w.message()))
            .collect()
    };

    // `drop table if exists nosuch` ->
    // `Note | 1051 | Unknown table 'test.nosuch'`.
    session.run("DROP TABLE IF EXISTS nosuch").unwrap();
    assert_eq!(seen(&session), ["Note|1051|Unknown table 'test.nosuch'"]);
    // The wire count is the OTHER channel a client reads, and it is the only
    // one a driver sees without asking a second statement.
    assert_eq!(session.wire_warning_count(), 1);

    // ONE note per missing name, not one per statement.
    session
        .run("DROP TABLE IF EXISTS nosuchA, nosuchB")
        .unwrap();
    assert_eq!(
        seen(&session),
        [
            "Note|1051|Unknown table 'test.nosuchA'",
            "Note|1051|Unknown table 'test.nosuchB'"
        ]
    );
    assert_eq!(session.wire_warning_count(), 2);

    // Without IF EXISTS the same list is ONE error carrying every name.
    assert_eq!(
        session
            .run("DROP TABLE nosuchA, nosuchB")
            .unwrap_err()
            .to_mysql_error()
            .message,
        "Unknown table 'test.nosuchA,test.nosuchB'"
    );

    // A name that WAS there leaves no note; the drop still happened.
    session.run("CREATE TABLE tt(a int)").unwrap();
    session.run("DROP TABLE IF EXISTS tt, nosuch2").unwrap();
    assert_eq!(seen(&session), ["Note|1051|Unknown table 'test.nosuch2'"]);

    // `create table if not exists tt` over an existing table ->
    // `Note | 1050 | Table 'test.tt' already exists`.
    session.run("CREATE TABLE tt(a int)").unwrap();
    session.run("CREATE TABLE IF NOT EXISTS tt(a int)").unwrap();
    assert_eq!(seen(&session), ["Note|1050|Table 'test.tt' already exists"]);
    // The one that DID create the table says nothing.
    session.run("CREATE TABLE tt2(a int)").unwrap();
    assert!(seen(&session).is_empty());

    // `create database if not exists test` ->
    // `Note | 1007 | Can't create database 'test'; database exists`.
    session.run("CREATE DATABASE IF NOT EXISTS test").unwrap();
    assert_eq!(
        seen(&session),
        ["Note|1007|Can't create database 'test'; database exists"]
    );

    // A view that is not there is the same 1051 as a table that is not there.
    session.run("DROP VIEW IF EXISTS nvA, nvB").unwrap();
    assert_eq!(
        seen(&session),
        [
            "Note|1051|Unknown table 'test.nvA'",
            "Note|1051|Unknown table 'test.nvB'"
        ]
    );

    // `DROP DATABASE IF EXISTS` is the exception and it is not an oversight:
    // captured from `gorun`, TiDB leaves the warning buffer EMPTY there, so
    // adding a note for symmetry would be the divergence.
    session.run("DROP DATABASE IF EXISTS nodb").unwrap();
    assert!(seen(&session).is_empty());
    assert_eq!(session.wire_warning_count(), 0);
}

/// The three `IF EXISTS` sites that live in the EXECUTOR rather than the
/// session were silent, and could not have been fixed at the call site alone
/// (#172): `StmtContext`'s warning buffer held `(code, message)` with no
/// level, and `Session::drain_eval_warnings` stamped everything it took out
/// as `Warning`. A note raised in a DDL action therefore could not survive
/// the trip. The buffer now carries Go's level, so it does.
///
/// Each note carries the SUPPRESSED error's own code and text, which is why
/// the three differ from one another rather than sharing one string. All
/// captured from `gorun` against real TiDB:
///
/// ```text
/// alter table t modify column if exists no_col bigint
///   -> Note|1054|Unknown column 'no_col' in 't'
/// alter table t change column if exists no_col nc bigint
///   -> Note|1054|Unknown column 'no_col' in 't'
/// alter table t drop column if exists no_col
///   -> Note|1091|Can't DROP 'no_col'; check that column/key exists
/// alter table t drop index if exists no_idx
///   -> Note|1091|index no_idx doesn't exist
/// drop index if exists no_idx on t
///   -> Note|1091|index no_idx doesn't exist
/// ```
#[test]
fn an_executor_tier_if_exists_keeps_its_note_level() {
    let mut session = Session::new();
    let seen = |session: &Session| -> Vec<String> {
        session
            .warnings()
            .iter()
            .map(|w| format!("{}|{}|{}", w.level.as_str(), w.code(), w.message()))
            .collect()
    };
    session
        .run("CREATE TABLE t (a INT, b INT, INDEX ib(b))")
        .unwrap();

    for (sql, note) in [
        (
            "ALTER TABLE t MODIFY COLUMN IF EXISTS no_col BIGINT",
            "Note|1054|Unknown column 'no_col' in 't'",
        ),
        (
            "ALTER TABLE t CHANGE COLUMN IF EXISTS no_col nc BIGINT",
            "Note|1054|Unknown column 'no_col' in 't'",
        ),
        (
            "ALTER TABLE t DROP COLUMN IF EXISTS no_col",
            "Note|1091|Can't DROP 'no_col'; check that column/key exists",
        ),
        (
            "ALTER TABLE t DROP INDEX IF EXISTS no_idx",
            "Note|1091|index no_idx doesn't exist",
        ),
        (
            "DROP INDEX IF EXISTS no_idx ON t",
            "Note|1091|index no_idx doesn't exist",
        ),
    ] {
        session.run(sql).unwrap();
        assert_eq!(seen(&session), [note], "{sql}");
        assert_eq!(session.wire_warning_count(), 1, "{sql}");
    }

    // Controls in both directions. Without IF EXISTS the same three are
    // statement ERRORS, and with IF EXISTS over something that IS there the
    // action happens and says nothing.
    for sql in [
        "ALTER TABLE t MODIFY COLUMN no_col BIGINT",
        "ALTER TABLE t DROP COLUMN no_col",
        "ALTER TABLE t DROP INDEX no_idx",
    ] {
        assert!(session.run(sql).is_err(), "{sql}");
    }
    session
        .run("ALTER TABLE t DROP INDEX IF EXISTS ib")
        .unwrap();
    assert!(seen(&session).is_empty());
    session
        .run("ALTER TABLE t DROP COLUMN IF EXISTS b")
        .unwrap();
    assert!(seen(&session).is_empty());
    assert_eq!(session.wire_warning_count(), 0);
}

/// The `Level` column reads `Note`, through the same `SHOW WARNINGS` a client
/// runs -- the channel the wire count above cannot show.
#[test]
fn show_warnings_prints_the_note_level() {
    let mut session = Session::new();
    session.run("DROP TABLE IF EXISTS nosuch").unwrap();
    assert_eq!(
        row_text(session.run("SHOW WARNINGS")),
        [["Note", "1051", "Unknown table 'test.nosuch'"]]
    );
}

/// A generated column's expression is keyed by the NAMES it reads, so an
/// `ALTER TABLE` that inserts a column BEFORE one of them cannot re-point it.
///
/// This is #202's first pin. With the expression indexing the table row by
/// offset, `ADD COLUMN z INT FIRST` shifted `b` from offset 1 to offset 2
/// while `c AS (b+1)` went on reading offset 1 -- so `c` silently began
/// computing `z+1`, for the rows written after the ALTER and, because a
/// VIRTUAL column is recomputed on every read, for the rows written before it
/// as well.
#[test]
fn a_generated_column_follows_its_dependency_across_a_column_move() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE g (a INT, b INT, c INT AS (b+1))")
        .unwrap();
    session.run("INSERT INTO g (a, b) VALUES (1, 10)").unwrap();
    session.run("ALTER TABLE g ADD COLUMN z INT FIRST").unwrap();
    session
        .run("INSERT INTO g (z, a, b) VALUES (100, 2, 20)")
        .unwrap();
    assert_eq!(
        row_text(session.run("SELECT b, c FROM g ORDER BY b")),
        [["10", "11"], ["20", "21"]],
        "c is b+1, not z+1"
    );
}

/// Go `RenameColumn` refuses to rename a column that name-keyed metadata
/// reads, rather than rewriting that metadata, and the error names WHICH
/// metadata objected: 3108 for a visible generated column
/// (`checkModifyColumnWithGeneratedColumnsConstraint`, `pkg/ddl/
/// modify_column.go`), 3837 for the hidden generated column an expression
/// index was rewritten into, from the same function.
///
/// This is the pin that says the corruption did not merely relocate when the
/// metadata became name-keyed: a rename that got through would leave `c`'s
/// expression naming a column no longer there.
#[test]
fn renaming_a_column_a_generated_column_reads_is_refused() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE rg (a INT, b INT, c INT AS (b+1))")
        .unwrap();

    let rendered = session
        .run("ALTER TABLE rg RENAME COLUMN b TO z2")
        .expect_err("a generated column reads b")
        .to_mysql_error();
    assert_eq!(rendered.code, 3108);
    assert_eq!(
        rendered.message,
        "Column 'b' has a generated column dependency."
    );

    // CHANGE COLUMN renames too, and Go raises the same refusal from
    // `getModifiableColumnJob`, unwrapped.
    assert_eq!(
        session
            .run("ALTER TABLE rg CHANGE COLUMN b z2 INT")
            .expect_err("the rename half of CHANGE COLUMN is the same refusal")
            .to_mysql_error()
            .code,
        3108
    );
    // A MODIFY that keeps the name is refused too, with the dependency error
    // WRAPPED in 3106 -- see
    // `tests_expression_indexes::modifying_a_depended_on_column_is_refused_even_without_a_rename`
    // for the capture. This line used to assert the MODIFY SUCCEEDED, which is
    // what left the generated column reading a type that had moved.
    assert_eq!(
        session
            .run("ALTER TABLE rg MODIFY COLUMN b BIGINT")
            .expect_err("a MODIFY of a depended-on column is refused as well")
            .to_mysql_error()
            .code,
        3106
    );

    // Unaffected columns rename freely, and the expression still computes.
    session.run("ALTER TABLE rg RENAME COLUMN a TO a2").unwrap();
    session
        .run("INSERT INTO rg (a2, b) VALUES (1, 10)")
        .unwrap();
    assert_eq!(row_text(session.run("SELECT c FROM rg")), [["11"]]);

    // The hidden generated column behind an expression index is the same
    // refusal with Go's other code.
    session.run("CREATE TABLE fi (a INT, b INT)").unwrap();
    session.run("ALTER TABLE fi ADD INDEX idx((a+b))").unwrap();
    assert_eq!(
        session
            .run("ALTER TABLE fi RENAME COLUMN a TO z")
            .expect_err("an expression index reads a")
            .to_mysql_error()
            .code,
        3837
    );
    // And a DROP is the same question with the same answer.
    assert_eq!(
        session
            .run("ALTER TABLE rg DROP COLUMN b")
            .expect_err("a generated column reads b")
            .to_mysql_error()
            .code,
        3108
    );
}

/// `CREATE TABLE ... AS SELECT`. Transcreated from Go
/// `pkg/planner/core/preprocess_test.go` `TestPreprocess`'s four CTAS rows,
/// which all expect the same bare `errors.New` text, plus a live capture from
/// a real Go session (mockstore) confirming the wire shape:
///
/// ```text
/// create table t2 as select * from t1;
///   ERR code=1105 msg='CREATE TABLE ... SELECT' is not implemented yet
/// create table t3 (m int) select * from t1;
///   ERR code=1105 msg='CREATE TABLE ... SELECT' is not implemented yet
/// show tables;  RS:t1
/// ```
///
/// The last line is the load-bearing one: Go creates NOTHING. The column-list
/// form is the case that used to slip through here, because the CTAS clause
/// was parsed into `CreateTableStmt.ctas` and then never read -- an empty
/// table appeared where Go refuses.
#[test]
fn create_table_as_select_is_refused_and_creates_nothing() {
    let mut session = Session::new();
    session.run("CREATE TABLE t1 (a INT)").unwrap();

    for sql in [
        "CREATE TABLE t2 AS SELECT * FROM t1",
        "CREATE TABLE t3 SELECT * FROM t1",
        "CREATE TABLE t4 (m INT) SELECT * FROM t1",
        "CREATE TABLE t5 IGNORE SELECT * FROM t1 UNION SELECT * FROM t1",
    ] {
        let error = session.run(sql).expect_err(sql).to_mysql_error();
        assert_eq!(error.code, 1105, "{sql}");
        assert_eq!(
            error.message, "'CREATE TABLE ... SELECT' is not implemented yet",
            "{sql}"
        );
    }

    // Go's fourth `TestPreprocess` row. It is refused here too, but at parse
    // time with 1064 rather than 1105: `parse_create_table_result_source`
    // stops at the CTAS source's closing paren, while Go's
    // `ddl_table_parser.go` runs `maybeParseUnion` on the parenthesized
    // branch as well. That is a parser gap, tracked separately -- what this
    // asserts here is only that the statement never creates a table.
    assert!(session
        .run("CREATE TABLE t6 (m INT) REPLACE AS (SELECT * FROM t1) UNION (SELECT * FROM t1)")
        .is_err());

    // Go's `show tables` after the same script lists t1 alone.
    assert_eq!(row_text(session.run("SHOW TABLES")), [["t1"]]);
}

/// Go `buildIndexColumns` (`pkg/ddl/index.go:116`) checks TWO index-length
/// rules, not one: `checkIndexColumn` bounds each key part on its own, and a
/// running `sumLength` bounds their total. Only the first was ported, so a
/// schema whose parts are each legal and whose sum is not was accepted here
/// and refused by TiDB.
///
/// The same function's first arm, `ErrWrongKeyColumn` (1167), was missing
/// too: a `char(0)`/`binary(0)`/`varchar(0)` has no bytes to key on.
///
/// Every expectation below is captured from a real Go session (mockstore):
///
/// ```text
/// CREATE TABLE k1 (c01..c04 varchar(255) NOT NULL, PRIMARY KEY (c01,c02,c03,c04) clustered);
///   ERR 1071 Specified key was too long (4080 bytes); max key length is 3072 bytes
/// CREATE TABLE k2 (c01..c03 varchar(255) NOT NULL, KEY kk (c01,c02,c03));   OK
/// CREATE TABLE k3 (b char(0), index(b));    ERR 1167 ... can't index column 'b'
/// CREATE TABLE k4 (c binary(0), index(c));  ERR 1167 ... can't index column 'c'
/// CREATE TABLE k5 (d varchar(0), index(d)); ERR 1167 ... can't index column 'd'
/// CREATE TABLE k6 (a,b,c varchar(200) charset ascii, key kk(a,b,c));  OK
/// CREATE TABLE k7 (a text, unique (a(769)));            ERR 1071 (3076 bytes)
/// CREATE TABLE k8 (a text charset ascii, unique (a(3073)));  ERR 1071 (3073 bytes)
/// CREATE TABLE k9 (a varchar(600), b varchar(600), key(a,b)); ERR 1071 (4800 bytes)
/// ```
///
/// k2 and k6 are the load-bearing negatives: 3 x 1020 = 3060 and 3 x 200 = 600
/// both stay under the limit, so the sum has to be a real sum and not a
/// per-part check with a bigger number.
#[test]
fn create_table_bounds_the_whole_index_key_not_just_each_part() {
    let mut session = Session::new();
    let refused = |session: &mut Session, sql: &str, code: u16, message: &str| {
        let error = session.run(sql).expect_err(sql).to_mysql_error();
        assert_eq!(
            (error.code, error.message.as_str()),
            (code, message),
            "{sql}"
        );
    };
    let too_long = |bytes: usize| {
        format!("Specified key was too long ({bytes} bytes); max key length is 3072 bytes")
    };

    refused(
        &mut session,
        "CREATE TABLE k1 (c01 varchar(255) NOT NULL, c02 varchar(255) NOT NULL, \
         c03 varchar(255) NOT NULL, c04 varchar(255) NOT NULL, \
         PRIMARY KEY (c01,c02,c03,c04) clustered)",
        1071,
        &too_long(4080),
    );
    // Three of the same columns are 3060 bytes and legal.
    session
        .run(
            "CREATE TABLE k2 (c01 varchar(255) NOT NULL, c02 varchar(255) NOT NULL, \
             c03 varchar(255) NOT NULL, KEY kk (c01,c02,c03))",
        )
        .unwrap();

    for (sql, column) in [
        ("CREATE TABLE k3 (b char(0), index(b))", "b"),
        ("CREATE TABLE k4 (c binary(0), index(c))", "c"),
        ("CREATE TABLE k5 (d varchar(0), index(d))", "d"),
    ] {
        refused(
            &mut session,
            sql,
            1167,
            &format!("The used storage engine can't index column '{column}'"),
        );
    }

    // One byte per character, so three 200-character parts are 600 bytes.
    session
        .run(
            "CREATE TABLE k6 (a varchar(200) charset ascii, b varchar(200) charset ascii, \
             c varchar(200) charset ascii, key kk(a,b,c))",
        )
        .unwrap();

    // The per-part rule still reports what it always did.
    refused(
        &mut session,
        "CREATE TABLE k7 (a text, unique (a(769)))",
        1071,
        &too_long(3076),
    );
    refused(
        &mut session,
        "CREATE TABLE k8 (a text charset ascii, unique (a(3073)))",
        1071,
        &too_long(3073),
    );
    // Neither part declares a prefix, so each takes the COLUMN's own width:
    // 2 x 4 x 600 = 4800. A port that summed only DECLARED prefixes reads 0.
    refused(
        &mut session,
        "CREATE TABLE k9 (a varchar(600), b varchar(600), key(a,b))",
        1071,
        &too_long(4800),
    );
    // ALTER TABLE ADD INDEX runs the same `buildIndexColumns`.
    session
        .run("CREATE TABLE ka (a varchar(600), b varchar(600))")
        .unwrap();
    refused(
        &mut session,
        "ALTER TABLE ka ADD INDEX kk (a,b)",
        1071,
        &too_long(4800),
    );
}

/// `CREATE TABLE` refuses what Go refuses, with Go's code and message.
///
/// The live builder had none of these -- it accepted duplicate column and
/// index names, a BLOB/TEXT/JSON default, `DECIMAL(M,D)` with `M < D`, a
/// duplicated ENUM/SET member, and answered a generic `unsupported` for an
/// out-of-range fsp and a second PRIMARY KEY. Every pair below is captured
/// from TiDB with `create ...; show errors;`:
///
/// ```text
/// a1(a int, a int)                        1060 Duplicate column name 'a'
/// a2(a int, b int, key i(a), key i(b))    1061 Duplicate key name 'i'
/// a3(a blob default 'x')                  1101 BLOB/TEXT/JSON column 'a'
///                                              can't have a default value
/// a3b(a text default 'x')                 1101 (same)
/// a3c(a json default '{}')                1101 (same)
/// a5(a decimal(2,5))                      1427 For float(M,D), double(M,D)
///     or decimal(M,D), M must be >= D (column 'a').
/// a6(a enum('x','x'))                     1291 Column 'a' has duplicated
///                                              value 'x' in ENUM
/// a6b(a set('y','y'))                     1291 ... value 'y' in SET
/// b2(a int primary key, b int primary key) 1068 Multiple primary key defined
/// b1(a datetime(7))                       1426 Too-big precision 7 specified
///                                              for 'a'. Maximum is 6.
/// ```
#[test]
fn create_table_refuses_what_go_refuses() {
    let mut session = Session::new();
    let refused = |session: &mut Session, sql: &str, code: u16, message: &str| {
        // Name the statement on the ACCEPTED path too: a lost refusal is the
        // failure this test exists to catch, and a bare `unwrap_err` would
        // report every group at the same line.
        let error = match session.run(sql) {
            Ok(_) => panic!("{sql} was accepted; expected {code} {message}"),
            Err(error) => error.to_mysql_error(),
        };
        assert_eq!(error.code, code, "{sql}");
        assert_eq!(error.message, message, "{sql}");
    };

    let blob_default = "BLOB/TEXT/JSON column 'a' can't have a default value";
    refused(
        &mut session,
        "CREATE TABLE a1 (a INT, a INT)",
        1060,
        "Duplicate column name 'a'",
    );
    refused(
        &mut session,
        "CREATE TABLE a2 (a INT, b INT, KEY i(a), KEY i(b))",
        1061,
        "Duplicate key name 'i'",
    );
    refused(
        &mut session,
        "CREATE TABLE a3 (a BLOB DEFAULT 'x')",
        1101,
        blob_default,
    );
    refused(
        &mut session,
        "CREATE TABLE a3b (a TEXT DEFAULT 'x')",
        1101,
        blob_default,
    );
    refused(
        &mut session,
        "CREATE TABLE a3c (a JSON DEFAULT '{}')",
        1101,
        blob_default,
    );
    refused(
        &mut session,
        "CREATE TABLE a5 (a DECIMAL(2,5))",
        1427,
        "For float(M,D), double(M,D) or decimal(M,D), M must be >= D (column 'a').",
    );
    refused(
        &mut session,
        "CREATE TABLE a6 (a ENUM('x','x'))",
        1291,
        "Column 'a' has duplicated value 'x' in ENUM",
    );
    refused(
        &mut session,
        "CREATE TABLE a6b (a SET('y','y'))",
        1291,
        "Column 'a' has duplicated value 'y' in SET",
    );
    refused(
        &mut session,
        "CREATE TABLE b2 (a INT PRIMARY KEY, b INT PRIMARY KEY)",
        1068,
        "Multiple primary key defined",
    );
    refused(
        &mut session,
        "CREATE TABLE b1 (a DATETIME(7))",
        1426,
        "Too-big precision 7 specified for 'a'. Maximum is 6.",
    );

    // The valid neighbours still pass, so none of the checks is a blanket
    // refusal: an unnamed second key, an equal M and D, and fsp 6.
    for ok in [
        "CREATE TABLE ok1 (a INT, b INT, KEY(a), KEY(b))",
        "CREATE TABLE ok2 (a DECIMAL(5,5))",
        "CREATE TABLE ok3 (a DATETIME(6), b TIME(6), c TIMESTAMP(6))",
        "CREATE TABLE ok4 (a ENUM('x','y'), b SET('x','y'))",
        "CREATE TABLE ok5 (a BLOB DEFAULT NULL, b JSON DEFAULT NULL)",
        "CREATE TABLE ok6 (a INT PRIMARY KEY, b INT UNIQUE KEY)",
    ] {
        session.run(ok).unwrap_or_else(|e| panic!("{ok}: {e:?}"));
    }
}

/// The OTHER half of Go's `checkColumnDefaultValue`: under a NON-strict
/// `sql_mode` an EMPTY-STRING default on a BLOB/TEXT/JSON column is a warning
/// rather than 1101, and Go then rewrites the default instead of keeping it.
///
/// This is TiDB's own `TestCheckColumnDefaultValue`
/// (`tests/integrationtest/t/ddl/column_modify.test:149-172`); the expectations
/// below are its recorded `.result`, verbatim:
///
/// ```text
/// set sql_mode='';
/// create table text_default_text(c1 text not null default '');
/// show create table text_default_text;   ->  `c1` text NOT NULL
/// create table text_default_blob(c1 blob not null default '');
/// show create table text_default_blob;   ->  `c1` blob NOT NULL
/// create table text_default_json(c1 json not null default '');
/// show create table text_default_json;   ->  `c1` json NOT NULL DEFAULT 'null'
/// ```
///
/// TEXT and BLOB DROP the default; JSON keeps one, rewritten to the text
/// `null`. A non-empty default stays 1101 in every mode, which is why the
/// strict half above and this one are both needed to pin the rule.
///
/// The rest of the table below was MEASURED against real TiDB rather than read
/// off the recording, because the recorded test covers only NOT NULL columns
/// and only three types. `sql_mode=''`, verbatim:
///
/// ```text
/// create table n4 (c1 tinyblob not null default '')  -> `c1` tinyblob NOT NULL DEFAULT ''
/// create table n5 (c1 mediumtext not null default '')-> `c1` mediumtext NOT NULL DEFAULT ''
/// create table t1 (c1 text default '')               -> `c1` text DEFAULT ''
/// ```
///
/// Two rules that a "TEXT and BLOB drop the default" reading would get wrong:
/// only `TypeBlob`/`TypeLongBlob` report `hasDefaultValue = false` (TINY and
/// MEDIUM do not), and the drop is only VISIBLE on a NOT NULL column, because
/// what Go sets is `NoDefaultValueFlag` and `setNoDefaultValueFlag` returns
/// early for a nullable one.
#[test]
fn a_non_strict_empty_default_on_blob_text_warns_and_drops_the_default() {
    let mut session = Session::new();
    session.run("SET sql_mode=''").unwrap();

    for (sql, column, printed) in [
        (
            "CREATE TABLE text_default_text (c1 TEXT NOT NULL DEFAULT '')",
            "text_default_text",
            "`c1` text NOT NULL",
        ),
        (
            "CREATE TABLE text_default_blob (c1 BLOB NOT NULL DEFAULT '')",
            "text_default_blob",
            "`c1` blob NOT NULL",
        ),
        // The line the blanket JSON refusal used to make unreachable.
        (
            "CREATE TABLE text_default_json (c1 JSON NOT NULL DEFAULT '')",
            "text_default_json",
            "`c1` json NOT NULL DEFAULT 'null'",
        ),
        // Only BLOB and LONGBLOB report `hasDefaultValue = false`.
        (
            "CREATE TABLE text_default_tiny (c1 TINYBLOB NOT NULL DEFAULT '')",
            "text_default_tiny",
            "`c1` tinyblob NOT NULL DEFAULT ''",
        ),
        (
            "CREATE TABLE text_default_medium (c1 MEDIUMTEXT NOT NULL DEFAULT '')",
            "text_default_medium",
            "`c1` mediumtext NOT NULL DEFAULT ''",
        ),
        (
            "CREATE TABLE text_default_long (c1 LONGTEXT NOT NULL DEFAULT '')",
            "text_default_long",
            "`c1` longtext NOT NULL",
        ),
        // A NULLABLE column keeps the default it was written, because the
        // flag Go sets is only reached for NOT NULL.
        (
            "CREATE TABLE text_default_null (c1 TEXT DEFAULT '')",
            "text_default_null",
            "`c1` text DEFAULT ''",
        ),
    ] {
        session.run(sql).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        let created = show_create(&mut session, column);
        assert!(
            created.contains(printed),
            "SHOW CREATE TABLE {column} should print `{printed}`:\n{created}"
        );
    }

    // A NON-EMPTY default is still 1101 even here -- the non-strict relief is
    // for the empty string alone.
    let error = session
        .run("CREATE TABLE text_default_scds (c1 TEXT NOT NULL DEFAULT 'scds')")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1101);
    assert_eq!(
        error.message,
        "BLOB/TEXT/JSON column 'c1' can't have a default value"
    );
}

/// The SAME rule, at the three ALTER entry points Go's `SetDefaultValue`
/// serves besides CREATE TABLE. Measured against real TiDB; the ALTER COLUMN
/// line is the one that is NOT a copy of the others.
///
/// ```text
/// set sql_mode='';
/// create table s7 (c1 text);
/// alter table s7 alter column c1 set default '';  -> ERROR 1067 Invalid default value for 'c1'
/// alter table s7 add column c2 text default '';   -> OK, `c2` text DEFAULT ''
/// alter table s7 add column c3 json default '';   -> OK, `c3` json DEFAULT 'null'
/// alter table s7 modify column c1 json default '';-> OK, `c1` json DEFAULT 'null'
/// set sql_mode='STRICT_TRANS_TABLES';
/// alter table s6 alter column c1 set default 'x'; -> ERROR 1101
/// alter table s6 add column c2 text default '';   -> ERROR 1101
/// ```
///
/// 1067 rather than 1101 for `SET DEFAULT ''` is Go's `updateColumnDefaultValue`
/// (`pkg/ddl/column.go:1150`), which re-runs `checkColumnDefaultValue` inside
/// the DDL job and turns `!hasDefaultValue` into `ErrInvalidDefaultValue`.
#[test]
fn the_blob_default_rule_reaches_every_alter_entry_point() {
    let mut session = Session::new();
    session.run("SET sql_mode=''").unwrap();
    session.run("CREATE TABLE s7 (c1 TEXT)").unwrap();

    let error = session
        .run("ALTER TABLE s7 ALTER COLUMN c1 SET DEFAULT ''")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1067);
    assert_eq!(error.message, "Invalid default value for 'c1'");

    session
        .run("ALTER TABLE s7 ADD COLUMN c2 TEXT DEFAULT ''")
        .unwrap();
    session
        .run("ALTER TABLE s7 ADD COLUMN c3 JSON DEFAULT ''")
        .unwrap();
    session
        .run("ALTER TABLE s7 MODIFY COLUMN c1 JSON DEFAULT ''")
        .unwrap();
    let created = show_create(&mut session, "s7");
    for printed in [
        "`c1` json DEFAULT 'null'",
        "`c2` text DEFAULT ''",
        "`c3` json DEFAULT 'null'",
    ] {
        assert!(
            created.contains(printed),
            "expected `{printed}`:\n{created}"
        );
    }

    // The NOT NULL drop, at ADD COLUMN and MODIFY:
    //   alter table s8 add column c9 text not null default ''
    //     -> `c9` text NOT NULL, no DEFAULT
    session.run("CREATE TABLE s8 (c1 TEXT NOT NULL)").unwrap();
    session
        .run("ALTER TABLE s8 ADD COLUMN c9 TEXT NOT NULL DEFAULT ''")
        .unwrap();
    session
        .run("ALTER TABLE s8 MODIFY COLUMN c1 TEXT NOT NULL DEFAULT ''")
        .unwrap();
    let created = show_create(&mut session, "s8");
    assert!(
        created.contains("`c1` text NOT NULL,") && created.contains("`c9` text NOT NULL\n"),
        "neither column should print a DEFAULT:\n{created}"
    );

    // Strict mode refuses all three with 1101, empty string included.
    session.run("SET sql_mode='STRICT_TRANS_TABLES'").unwrap();
    session.run("CREATE TABLE s6 (c1 TEXT)").unwrap();
    for sql in [
        "ALTER TABLE s6 ALTER COLUMN c1 SET DEFAULT 'x'",
        "ALTER TABLE s6 ALTER COLUMN c1 SET DEFAULT ''",
        "ALTER TABLE s6 ADD COLUMN c2 TEXT DEFAULT ''",
        "ALTER TABLE s6 ADD COLUMN c3 JSON DEFAULT '{}'",
        "ALTER TABLE s6 MODIFY COLUMN c1 TEXT DEFAULT ''",
    ] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(error.code, 1101, "{sql}");
    }
}

#[test]
fn truncate_partition_replaces_only_the_selected_physical_tables() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE pt (id BIGINT PRIMARY KEY, v BIGINT, UNIQUE KEY uv (id, v)) \
             PARTITION BY HASH(id) PARTITIONS 3",
        )
        .unwrap();
    session
        .run("INSERT INTO pt VALUES (0, 10), (1, 11), (2, 12), (4, 14)")
        .unwrap();

    let physical_ids = |session: &Session| {
        let catalog = session.shared_catalog();
        let catalog = catalog.lock().unwrap();
        let tidb_infoschema::TableEntry::Kv(table) = catalog.get_table_for_test("pt").unwrap() else {
            panic!("pt should remain a storage-backed table");
        };
        assert!(table.partition().is_some());
        table.record_physical_ids()
    };
    let before = physical_ids(&session);

    session.run("ALTER TABLE pt TRUNCATE PARTITION p1").unwrap();
    assert_eq!(
        session.run("SELECT id, v FROM pt ORDER BY id").unwrap(),
        StmtResult::Rows(vec![
            vec![Datum::Int(0), Datum::Int(10)],
            vec![Datum::Int(2), Datum::Int(12)],
        ])
    );
    let after_one = physical_ids(&session);
    assert_eq!(after_one[0], before[0]);
    assert_ne!(after_one[1], before[1]);
    assert_eq!(after_one[2], before[2]);

    // The old logical index entries are gone too: both rows can be inserted
    // again under the replacement physical partition.
    session
        .run("INSERT INTO pt VALUES (1, 11), (4, 14)")
        .unwrap();
    session
        .run("ALTER TABLE pt TRUNCATE PARTITION ALL")
        .unwrap();
    assert_eq!(
        session.run("SELECT COUNT(*) FROM pt").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(0)]])
    );
    let after_all = physical_ids(&session);
    assert!(after_all
        .iter()
        .zip(after_one.iter())
        .all(|(new, old)| new != old));
    session.run("INSERT INTO pt VALUES (1, 11)").unwrap();
}

#[test]
fn auto_random_validates_range_and_incremental_bits_before_create() {
    let mut session = Session::new();
    for range in [31, 65] {
        let error = session
            .run(&format!(
                "CREATE TABLE ar{range} (a BIGINT AUTO_RANDOM(5, {range}) PRIMARY KEY)"
            ))
            .unwrap_err()
            .to_mysql_error();
        assert_eq!(error.code, 8216, "range={range}");
    }
    let error = session
        .run("CREATE TABLE ar_small (a BIGINT AUTO_RANDOM(15, 32) PRIMARY KEY)")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 8216);

    session
        .run("CREATE TABLE ar32 (a BIGINT UNSIGNED AUTO_RANDOM(5, 32) PRIMARY KEY)")
        .unwrap();
    session
        .run("CREATE TABLE ar64 (a BIGINT AUTO_RANDOM(5, 64) PRIMARY KEY)")
        .unwrap();
}

/// Go keeps CACHE as table metadata: DDL, SHOW and information_schema all
/// read the same state, and only NOCACHE may change a cached table.
#[test]
fn table_cache_state_is_shared_metadata_and_guards_ddl() {
    let mut session = Session::new();
    session
        .run("CREATE TABLE cached_t (id INT PRIMARY KEY, v INT, KEY k(v))")
        .unwrap();
    session.run("INSERT INTO cached_t VALUES (1, 10)").unwrap();

    assert!(!query_text(&mut session, "SHOW CREATE TABLE cached_t").1[0][1].contains("CACHED ON"));
    let sql = "SELECT CREATE_OPTIONS FROM information_schema.tables \
               WHERE table_schema = 'test' AND table_name = 'cached_t'";
    let statement = session.parse_statement(sql).unwrap();
    {
        session.bind_committed_snapshot().unwrap();
        let StatementExecution::Rows(mut result) = session
            .open_record_set_parsed(statement, sql)
            .unwrap()
            .attach(&mut session)
        else {
            panic!("virtual SELECT must retain its executor");
        };
        let mut chunk = result.new_chunk();
        result.next(&mut chunk).unwrap();
        assert_eq!(chunk.num_rows(), 1);
        assert!(chunk.get_row(0).get_bytes(0).is_empty());
        result.next(&mut chunk).unwrap();
        assert_eq!(chunk.num_rows(), 0);
    }

    session.run("ALTER TABLE cached_t CACHE").unwrap();
    session.run("ALTER TABLE cached_t CACHE").unwrap();
    assert!(
        query_text(&mut session, "SHOW CREATE TABLE cached_t").1[0][1]
            .ends_with(" /* CACHED ON */")
    );
    assert_eq!(
        query_text(
            &mut session,
            "SELECT CREATE_OPTIONS FROM information_schema.tables \
             WHERE table_schema = 'test' AND table_name = 'cached_t'",
        )
        .1,
        vec![vec!["cached=on".to_owned()]]
    );
    session.run("INSERT INTO cached_t VALUES (2, 20)").unwrap();
    assert_eq!(
        query_text(&mut session, "SELECT id, v FROM cached_t ORDER BY id").1,
        vec![
            vec!["1".to_owned(), "10".to_owned()],
            vec!["2".to_owned(), "20".to_owned()],
        ]
    );

    let refused = |session: &mut Session, sql: &str, operation: &str| {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(error.code, 8242, "{sql}");
        assert_eq!(
            error.message,
            format!("'{operation}' is unsupported on cache tables."),
            "{sql}"
        );
    };
    for (sql, operation) in [
        ("ALTER TABLE cached_t ADD COLUMN x INT", "Alter Table"),
        ("CREATE INDEX k2 ON cached_t(v)", "Create Index"),
        ("DROP INDEX k ON cached_t", "Drop Index"),
        ("RENAME TABLE cached_t TO cached_u", "Rename Table"),
        ("TRUNCATE TABLE cached_t", "Truncate Table"),
        ("DROP TABLE cached_t", "Drop Table"),
    ] {
        refused(&mut session, sql, operation);
    }

    session
        .run("CREATE TABLE cache_copy LIKE cached_t")
        .unwrap();
    assert!(
        !query_text(&mut session, "SHOW CREATE TABLE cache_copy").1[0][1].contains("CACHED ON")
    );

    session.run("ALTER TABLE cached_t NOCACHE").unwrap();
    session.run("ALTER TABLE cached_t NOCACHE").unwrap();
    assert!(!query_text(&mut session, "SHOW CREATE TABLE cached_t").1[0][1].contains("CACHED ON"));
    assert_eq!(
        query_text(
            &mut session,
            "SELECT CREATE_OPTIONS FROM information_schema.tables \
             WHERE table_schema = 'test' AND table_name = 'cached_t'",
        )
        .1,
        vec![vec![String::new()]]
    );
    session
        .run("ALTER TABLE cached_t ADD COLUMN x INT")
        .unwrap();

    session
        .run("CREATE TABLE cached_p (id INT) PARTITION BY HASH(id) PARTITIONS 2")
        .unwrap();
    refused(&mut session, "ALTER TABLE cached_p CACHE", "partition mode");

    session
        .run("CREATE TABLE mysql.cached_sys (id INT)")
        .unwrap();
    let error = session
        .run("ALTER TABLE mysql.cached_sys CACHE")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 8200);
    assert_eq!(
        error.message,
        "ALTER table cache for tables in system database is currently unsupported"
    );
}

/// Index comments and optimizer visibility are one `IndexInfo` authority:
/// CREATE/ALTER mutate it, while SHOW and information_schema read it back.
#[test]
fn index_comments_and_visibility_share_metadata() {
    let mut session = Session::new();
    session
        .run(
            "CREATE TABLE index_meta (a INT NOT NULL, b INT, \
             KEY a(a) COMMENT 'foo''bar', UNIQUE KEY b(b) INVISIBLE)",
        )
        .unwrap();
    session
        .run("CREATE INDEX created ON index_meta (b) COMMENT 'create path' INVISIBLE")
        .unwrap();
    session
        .run("ALTER TABLE index_meta ADD KEY altered(a) COMMENT 'alter path'")
        .unwrap();

    assert_eq!(
        query_text(
            &mut session,
            "SELECT index_name, index_comment, is_visible \
             FROM information_schema.statistics \
             WHERE table_schema = 'test' AND table_name = 'index_meta' \
             ORDER BY index_name",
        )
        .1,
        vec![
            vec!["a".to_owned(), "foo'bar".to_owned(), "YES".to_owned()],
            vec![
                "altered".to_owned(),
                "alter path".to_owned(),
                "YES".to_owned(),
            ],
            vec!["b".to_owned(), String::new(), "NO".to_owned()],
            vec![
                "created".to_owned(),
                "create path".to_owned(),
                "NO".to_owned(),
            ],
        ]
    );
    let create = query_text(&mut session, "SHOW CREATE TABLE index_meta").1[0][1].clone();
    assert!(create.contains("KEY `a` (`a`) COMMENT 'foo''bar'"));
    assert!(create.contains("UNIQUE KEY `b` (`b`) /*!80000 INVISIBLE */"));
    assert!(create.contains("KEY `created` (`b`) /*!80000 INVISIBLE */ COMMENT 'create path'"));
    assert!(create.contains("KEY `altered` (`a`) COMMENT 'alter path'"));
    let shown = query_text(&mut session, "SHOW INDEX FROM index_meta").1;
    assert_eq!(
        shown
            .iter()
            .map(|row| vec![row[2].clone(), row[12].clone(), row[13].clone()])
            .collect::<Vec<_>>(),
        vec![
            vec!["a".to_owned(), "foo'bar".to_owned(), "YES".to_owned()],
            vec!["b".to_owned(), String::new(), "NO".to_owned()],
            vec![
                "created".to_owned(),
                "create path".to_owned(),
                "NO".to_owned(),
            ],
            vec![
                "altered".to_owned(),
                "alter path".to_owned(),
                "YES".to_owned(),
            ],
        ]
    );

    session
        .run("ALTER TABLE index_meta ALTER INDEX a INVISIBLE")
        .unwrap();
    session
        .run("ALTER TABLE index_meta ALTER INDEX b VISIBLE")
        .unwrap();
    assert_eq!(
        query_text(
            &mut session,
            "SELECT index_name, is_visible FROM information_schema.statistics \
             WHERE table_schema = 'test' AND table_name = 'index_meta' \
             ORDER BY index_name",
        )
        .1,
        vec![
            vec!["a".to_owned(), "NO".to_owned()],
            vec!["altered".to_owned(), "YES".to_owned()],
            vec!["b".to_owned(), "YES".to_owned()],
            vec!["created".to_owned(), "NO".to_owned()],
        ]
    );
    let shown = query_text(&mut session, "SHOW INDEX FROM index_meta").1;
    assert_eq!(shown[0][13], "NO");
    assert_eq!(shown[1][13], "YES");
}

// Go ExtractTblInfos: source/destination precedence is shared with ALTER,
// while RENAME's missing-source branch still checks the destination first.
#[test]
fn rename_owner_batch_missing_source_prefers_existing_destination() {
    let mut session = Session::new();
    session.run("CREATE TABLE taken (id INT)").unwrap();
    for sql in [
        "RENAME TABLE missing TO taken",
        "RENAME TABLE absent_db.missing TO test.taken",
    ] {
        let error = session.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(error.code, 1050, "{sql}: {error:?}");
    }
    assert_eq!(
        session
            .run("ALTER TABLE missing RENAME TO taken")
            .unwrap_err()
            .to_mysql_error()
            .code,
        1146
    );
}

#[test]
fn rename_owner_batch_view_cannot_change_schema() {
    let mut session = Session::new();
    session.run("CREATE DATABASE other").unwrap();
    session.run("CREATE VIEW v AS SELECT 1 AS n").unwrap();
    let error = session
        .run("RENAME TABLE v TO other.v")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(error.code, 1450);
    assert_eq!(
        session.run("SELECT n FROM v").unwrap(),
        StmtResult::Rows(vec![vec![Datum::Int(1)]])
    );
}

#[test]
fn rename_owner_batch_target_identifier_limit() {
    let mut session = Session::new();
    session.run("CREATE TABLE original (id INT)").unwrap();
    for sql in [
        format!("RENAME TABLE original TO {}", "x".repeat(65)),
        format!("ALTER TABLE original RENAME TO {}", "x".repeat(65)),
    ] {
        let error = session.run(&sql).unwrap_err().to_mysql_error();
        assert_eq!(error.code, 1059, "{sql}: {error:?}");
    }
    session.run("INSERT INTO original VALUES (1)").unwrap();
}

/// The `(code, message)` a failed statement reports on the wire.
fn ddl_error_of(session: &mut Session, sql: &str) -> (u16, String) {
    let error = session.run(sql).expect_err(sql).to_mysql_error();
    (error.code, error.message)
}

/// Go `SetDefaultValue` (7237eb9cbb2, `ddl/column`): a temporal column's
/// `DEFAULT(other_column)` passes `GetTimeValue` unevaluated and is refused
/// by name, in CREATE TABLE, ADD COLUMN and MODIFY COLUMN alike.
#[test]
fn a_column_name_default_is_not_yet_supported_like_go() {
    let mut session = Session::new();
    let expected = (1105, "column name is not yet supported as a default value".to_owned());
    assert_eq!(
        ddl_error_of(
            &mut session,
            "CREATE TABLE d (id bigint primary key, src_col timestamp NULL DEFAULT NULL, new_col timestamp NULL DEFAULT(src_col))",
        ),
        expected
    );
    session
        .run("create table d (id bigint primary key, src_col timestamp NULL DEFAULT NULL)")
        .unwrap();
    assert_eq!(
        ddl_error_of(&mut session, "alter table d add column new_col timestamp default(src_col)"),
        expected
    );
    session.run("alter table d add column new_col timestamp").unwrap();
    assert_eq!(
        ddl_error_of(&mut session, "alter table d modify column new_col timestamp default(src_col)"),
        expected
    );
}

/// Go `AddTablePartitions` (`ddl/db_partition`): a HASH/KEY table takes only
/// ADD PARTITION; LAST PARTITION LESS THAN is 8200.
#[test]
fn last_partition_of_a_hash_table_is_unsupported_like_go() {
    let mut session = Session::new();
    session
        .run("create table t (a int, b varchar(255)) partition by hash (a) partitions 4")
        .unwrap();
    assert_eq!(
        ddl_error_of(&mut session, "ALTER TABLE t LAST PARTITION LESS THAN (10)"),
        (8200, "Unsupported LAST PARTITION of HASH/KEY partitioned table".to_owned())
    );
}
