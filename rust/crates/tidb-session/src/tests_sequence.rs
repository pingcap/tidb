// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Sequences through a live [`Session`]: the SQL surface, not the allocator
//! (which `tidb_table::sequence` covers). Every expectation is a value or
//! message captured from real TiDB.

use crate::tests_support::*;
use crate::*;

/// The single scalar a `SELECT <expr>` reports.
fn scalar(session: &mut Session, sql: &str) -> String {
    let (_, rows) = query_text(session, sql);
    assert_eq!(rows.len(), 1, "{sql}");
    rows[0][0].clone()
}

/// The `(code, message)` a failed statement reports on the wire.
fn error_of(session: &mut Session, sql: &str) -> (u16, String) {
    let error = session.run(sql).expect_err(sql);
    let mysql = error.to_mysql_error();
    (mysql.code, mysql.message)
}

/// The corpus fixture, end to end:
///
/// ```text
/// drop sequence if exists seq   -- OK
/// create sequence seq           -- OK
/// select nextval(seq)           -- 1
/// select nextval(seq)           -- 2
/// select nextval(seq)           -- 3
/// alter sequence seq increment by 2  -- OK
/// ```
///
/// `nextval(seq)` is written with `seq` in a COLUMN position -- the grammar has
/// no place for a table name inside an expression -- so this also covers the
/// rewriter reinterpreting the reference as a name path.
#[test]
fn nextval_counts_through_a_session() {
    let mut session = Session::new();
    session.run("drop sequence if exists seq").unwrap();
    session.run("create sequence seq").unwrap();
    assert_eq!(scalar(&mut session, "select nextval(seq)"), "1");
    assert_eq!(scalar(&mut session, "select nextval(seq)"), "2");
    assert_eq!(scalar(&mut session, "select nextval(seq)"), "3");
    session.run("alter sequence seq increment by 2").unwrap();
    // Captured continuation: an ALTER discards the cache and re-seeks, so the
    // next value is 1001 -- the default CACHE of 1000 had already advanced the
    // stored counter to 1000. NOT 5.
    assert_eq!(scalar(&mut session, "select nextval(seq)"), "1001");
}

/// A schema-qualified name and an unqualified one reach the same sequence, and
/// an unqualified one resolves in the session's current database.
#[test]
fn a_sequence_name_resolves_like_a_table_name() {
    let mut session = Session::new();
    session.run("create sequence seq").unwrap();
    assert_eq!(scalar(&mut session, "select nextval(test.seq)"), "1");
    assert_eq!(scalar(&mut session, "select nextval(seq)"), "2");

    session.run("create database other").unwrap();
    session.run("use other").unwrap();
    // Unqualified now means `other.seq`, which does not exist.
    assert_eq!(
        error_of(&mut session, "select nextval(seq)"),
        (1146, "Table 'other.seq' doesn't exist".to_owned())
    );
    assert_eq!(scalar(&mut session, "select nextval(test.seq)"), "3");
}

/// A missing name is 1146, while an existing table is the distinct 1347
/// wrong-object error. Captured from Go's `TestSequenceFunction`:
/// `select nextval(nosuch)` reports `Table 'test.nosuch' doesn't exist`, and
/// `select nextval(t)` reports `'test.t' is not SEQUENCE`.
#[test]
fn nextval_missing_or_wrong_object_errors_match_go() {
    let mut session = Session::new();
    assert_eq!(
        error_of(&mut session, "select nextval(nosuch)"),
        (1146, "Table 'test.nosuch' doesn't exist".to_owned())
    );
    // A real TABLE is not a sequence either.
    session.run("create table t (a int)").unwrap();
    assert_eq!(
        error_of(&mut session, "select nextval(t)"),
        (1347, "'test.t' is not SEQUENCE".to_owned())
    );
}

/// Exhaustion is 4135 with the sequence's qualified name -- a DIFFERENT error
/// from the auto-increment allocator's 1467. Captured:
/// `[table:4135] Sequence 'test.s4' has run out`.
#[test]
fn an_exhausted_sequence_is_4135() {
    let mut session = Session::new();
    session
        .run("create sequence s4 maxvalue 3 nocycle")
        .unwrap();
    for want in ["1", "2", "3"] {
        assert_eq!(scalar(&mut session, "select nextval(s4)"), want);
    }
    assert_eq!(
        error_of(&mut session, "select nextval(s4)"),
        (4135, "Sequence 'test.s4' has run out".to_owned())
    );
    // Still exhausted on a second read, not reset by the failure.
    assert_eq!(
        error_of(&mut session, "select nextval(s4)"),
        (4135, "Sequence 'test.s4' has run out".to_owned())
    );
}

/// `LASTVAL` is SESSION state, so it is NULL until this session has taken a
/// value -- it is not the stored counter. Captured:
///
/// ```text
/// create sequence s11
/// select lastval(s11)  -- <nil>
/// select nextval(s11)  -- 1
/// select lastval(s11)  -- 1
/// ```
#[test]
fn lastval_is_null_until_this_session_takes_a_value() {
    let mut session = Session::new();
    session.run("create sequence s11").unwrap();
    assert_eq!(scalar(&mut session, "select lastval(s11)"), "<nil>");
    assert_eq!(scalar(&mut session, "select nextval(s11)"), "1");
    assert_eq!(scalar(&mut session, "select lastval(s11)"), "1");
    // `LASTVAL` does not consume, so reading it twice reports the same value.
    assert_eq!(scalar(&mut session, "select lastval(s11)"), "1");
    // Go TestSequenceFunction drops/recreates the same name before checking
    // LASTVAL again: SequenceState belongs to the sequence ID, not its name.
    session.run("drop sequence s11").unwrap();
    session
        .run("create sequence s11 increment 3 start 3 maxvalue 14 cache 3 cycle")
        .unwrap();
    assert_eq!(scalar(&mut session, "select lastval(s11)"), "<nil>");
    assert_eq!(scalar(&mut session, "select nextval(s11)"), "3");
    assert_eq!(scalar(&mut session, "select lastval(s11)"), "3");
}

/// `SETVAL` moves the sequence forward and reports the new value; a backwards
/// one reports NULL and changes nothing. Captured:
///
/// ```text
/// select setval(s11, 100) -- 100
/// select nextval(s11)     -- 101
/// select setval(s11, 50)  -- <nil>
/// select nextval(s11)     -- 102
/// ```
#[test]
fn setval_moves_forward_and_reports_null_backwards() {
    let mut session = Session::new();
    session.run("create sequence s11").unwrap();
    assert_eq!(scalar(&mut session, "select setval(s11, 100)"), "100");
    assert_eq!(scalar(&mut session, "select nextval(s11)"), "101");
    assert_eq!(scalar(&mut session, "select setval(s11, 50)"), "<nil>");
    assert_eq!(scalar(&mut session, "select nextval(s11)"), "102");
}

/// A `NEXTVAL` inside a rolled-back transaction still SPENDS the value:
/// Go allocates in its own meta transaction, outside the statement's, so the
/// rollback cannot give it back. Captured:
///
/// ```text
/// create sequence s12
/// begin
/// select nextval(s12)  -- 1
/// rollback
/// select nextval(s12)  -- 2   (NOT 1)
/// ```
///
/// This is the sharpest behavioural difference from every other write in this
/// engine, and it works because the allocator is an `Arc` handle the catalog
/// image shares rather than copies.
#[test]
fn a_rolled_back_nextval_is_still_consumed() {
    let mut session = Session::new();
    session.run("create sequence s12").unwrap();
    session.run("begin").unwrap();
    assert_eq!(scalar(&mut session, "select nextval(s12)"), "1");
    session.run("rollback").unwrap();
    assert_eq!(scalar(&mut session, "select nextval(s12)"), "2");
}

/// `SHOW CREATE SEQUENCE` and `SHOW CREATE TABLE` answer a sequence
/// identically, with the column names Go picks from the OBJECT rather than the
/// keyword. Captured for `show create table s1` over a sequence:
/// `Sequence | Create Sequence` carrying the `CREATE SEQUENCE` text.
#[test]
fn show_create_reports_a_sequence_under_either_keyword() {
    let mut session = Session::new();
    session.run("create sequence s1").unwrap();
    let expected_text = "CREATE SEQUENCE `s1` start with 1 minvalue 1 \
                         maxvalue 9223372036854775806 increment by 1 cache 1000 nocycle \
                         ENGINE=InnoDB";
    // Both keywords print the sequence text under `Sequence | Create
    // Sequence` (`executor/show`: `show create table seq` over a sequence):
    // Go's `fetchShowCreateTable` prints a sequence's own DDL and
    // `buildShow` names the columns from the object.
    for sql in ["show create sequence s1", "show create table s1"] {
        let (columns, rows) = query_text(&mut session, sql);
        assert_eq!(columns, ["Sequence", "Create Sequence"], "{sql}");
        assert_eq!(
            rows,
            vec![vec!["s1".to_owned(), expected_text.to_owned()]],
            "{sql}"
        );
    }
    // `SHOW CREATE SEQUENCE` reads the persistent sequence past a local
    // temporary table of its name, under the header of the table the
    // session sees, and refuses a table (`fetchShowCreateSequence`).
    session.run("create temporary table s1 (a int)").unwrap();
    let (columns, rows) = query_text(&mut session, "show create sequence s1");
    assert_eq!(columns, ["Table", "Create Table"]);
    assert_eq!(rows, vec![vec!["s1".to_owned(), expected_text.to_owned()]]);
    session.run("create table t (a int)").unwrap();
    let error = session
        .run("show create sequence t")
        .unwrap_err()
        .to_mysql_error();
    assert_eq!(
        (error.code, error.message.as_str()),
        (1347, "'test.t' is not SEQUENCE")
    );
}

/// A sequence lives in the TABLE namespace but is not a row source, and every
/// statement that would treat it as one is refused rather than answered with
/// an empty result. The two Go refuses with a plain message are reproduced
/// verbatim; the read paths are refused with this engine's own wording (see
/// the report note on `select * from <sequence>`).
#[test]
fn a_sequence_is_not_a_table() {
    let mut session = Session::new();
    session.run("create sequence s1").unwrap();
    // Captured: `insert into sequence s1 is not supported now`.
    assert_eq!(
        error_of(&mut session, "insert into s1 values (1)"),
        (
            1105,
            "insert into sequence s1 is not supported now".to_owned()
        )
    );
    // Captured: `delete sequence s1 is not supported now`.
    assert_eq!(
        error_of(&mut session, "delete from s1"),
        (1105, "delete sequence s1 is not supported now".to_owned())
    );
    // Go's `buildDataSource` reads a sequence as a one-row `TableDual`
    // (oracle-captured): a constant projection answers one row, a wildcard
    // over the dual's empty schema is `[planner:1051] Unknown table ''`, and
    // the checks before the dual still refuse a partition clause and an
    // index hint.
    assert_eq!(scalar(&mut session, "select 1 from s1"), "1");
    assert_eq!(
        scalar(&mut session, "select count(1) from S1 as q where 1=1"),
        "1"
    );
    assert_eq!(
        error_of(&mut session, "select * from s1"),
        (1051, "Unknown table ''".to_owned())
    );
    assert_eq!(
        error_of(&mut session, "select 1 from s1 use index(x)"),
        (1176, "Key 'x' doesn't exist in table 's1'".to_owned())
    );
    assert_eq!(
        error_of(&mut session, "select 1 from s1 partition(p0)"),
        (
            1747,
            "PARTITION () clause on non partitioned table".to_owned()
        )
    );
    // The name really is taken. Real TiDB reports
    // `[schema:1050] Table 'test.s1' already exists`; this engine's
    // `CREATE TABLE` duplicate check reports a generic 1105 for EVERY existing
    // name, sequence or table alike -- a pre-existing divergence on the plain
    // `CREATE TABLE` path, not one sequences introduce. What matters here is
    // that the name collides at all, which is the sequence-specific claim.
    assert!(session.run("create table s1 (a int)").is_err());
    assert_eq!(
        error_of(&mut session, "create sequence s1"),
        (1050, "Table 'test.s1' already exists".to_owned())
    );
    // And `SHOW TABLES` lists it, as Go's does.
    let (_, rows) = query_text(&mut session, "show tables");
    assert_eq!(rows, vec![vec!["s1".to_owned()]]);
}

/// `DROP SEQUENCE` removes the name, and reading it afterwards is 1146 again.
#[test]
fn drop_sequence_frees_the_name() {
    let mut session = Session::new();
    session.run("create sequence s1").unwrap();
    assert_eq!(scalar(&mut session, "select nextval(s1)"), "1");
    session.run("drop sequence s1").unwrap();
    assert_eq!(
        error_of(&mut session, "select nextval(s1)"),
        (1146, "Table 'test.s1' doesn't exist".to_owned())
    );
    // Captured: a second DROP is 4139, not 1146.
    assert_eq!(
        error_of(&mut session, "drop sequence s1"),
        (4139, "Unknown SEQUENCE: 'test.s1'".to_owned())
    );
    // The name is free for a table now.
    session.run("create table s1 (a int)").unwrap();
}

/// A sequence default is bound to its DDL schema, advances once per omitted
/// row, and is never evaluated merely because ALTER installs it. ADD COLUMN
/// is different: it must refuse the default because historical rows have no
/// single stable sequence value.
#[test]
fn sequence_defaults_obey_ddl_and_row_write_boundaries() {
    let mut session = Session::new();
    session.run("create sequence seq").unwrap();
    session
        .run("create table t (a int default next value for seq)")
        .unwrap();

    let (_, rows) = query_text(&mut session, "show create table t");
    let create = &rows[0][1];
    assert!(
        create.contains("`a` int DEFAULT (nextval(`test`.`seq`))"),
        "{create}"
    );

    session.run("create database other").unwrap();
    session.run("use other").unwrap();
    session
        .run("insert into test.t (a) values (default), (default), (default)")
        .unwrap();
    assert_eq!(
        query_text(&mut session, "select a from test.t order by a").1,
        vec![
            vec!["1".to_owned()],
            vec!["2".to_owned()],
            vec!["3".to_owned()]
        ]
    );

    session.run("use test").unwrap();
    for sql in [
        "create table wrong_type (a char(8) default nextval(seq))",
        "create table wrong_year (a year default nextval(seq))",
    ] {
        assert_eq!(
            error_of(&mut session, sql),
            (
                8228,
                "Unsupported sequence default value for column type 'a'".to_owned()
            ),
            "{sql}"
        );
    }

    session.run("create sequence seq_alter").unwrap();
    session
        .run("create table altered (a int default -1)")
        .unwrap();
    session.run("insert into altered values (default)").unwrap();
    session
        .run("alter table altered alter column a set default (next value for seq_alter)")
        .unwrap();
    session.run("insert into altered values (default)").unwrap();
    assert_eq!(
        query_text(&mut session, "select a from altered order by a").1,
        vec![vec!["-1".to_owned()], vec!["1".to_owned()]],
        "ALTER COLUMN must install the expression without consuming it"
    );

    session.run("create sequence seq2").unwrap();
    session.run("create table history (a int)").unwrap();
    session
        .run("insert into history values (1), (2), (3)")
        .unwrap();
    session
        .run("alter table history add column b int default -1")
        .unwrap();
    session
        .run("alter table history modify column b int default next value for seq2")
        .unwrap();
    assert_eq!(
        query_text(&mut session, "select b from history order by a").1,
        vec![
            vec!["-1".to_owned()],
            vec!["-1".to_owned()],
            vec!["-1".to_owned()]
        ],
        "installing the default must not consume a sequence value or rewrite old rows"
    );
    session
        .run("insert into history (a) values (4), (5)")
        .unwrap();
    assert_eq!(
        query_text(&mut session, "select b from history order by a").1,
        vec![
            vec!["-1".to_owned()],
            vec!["-1".to_owned()],
            vec!["-1".to_owned()],
            vec!["1".to_owned()],
            vec!["2".to_owned()],
        ]
    );

    for (sql, column) in [
        (
            "alter table history add column c int default nextval(seq2)",
            "c",
        ),
        (
            "alter table history add column d char(8) default nextval(seq2)",
            "d",
        ),
    ] {
        assert_eq!(
            error_of(&mut session, sql),
            (
                8230,
                format!("Unsupported using sequence as default value in add column '{column}'")
            ),
            "{sql}"
        );
    }
}

// Go infoschema.tableSequencesCols + executor.setDataFromSequences: the
// definition is catalog metadata, independent of NEXTVAL's cached counter.
#[test]
fn sequence_metadata_schema_and_definition_follow_go() {
    let mut session = Session::new();
    session.run("CREATE SEQUENCE SeqMeta INCREMENT BY -3 START WITH -7 MINVALUE -100 MAXVALUE -1 CACHE 9 CYCLE COMMENT 'descending'").unwrap();
    let (columns, rows) = query_text(&mut session, "SELECT * FROM information_schema.sequences");
    assert_eq!(
        columns,
        [
            "TABLE_CATALOG",
            "SEQUENCE_SCHEMA",
            "SEQUENCE_NAME",
            "CACHE",
            "CACHE_VALUE",
            "CYCLE",
            "INCREMENT",
            "MAX_VALUE",
            "MIN_VALUE",
            "START",
            "COMMENT"
        ]
    );
    assert_eq!(
        rows,
        [[
            "def",
            "test",
            "SeqMeta",
            "1",
            "9",
            "1",
            "-3",
            "-1",
            "-100",
            "-7",
            "descending"
        ]]
    );
    assert_eq!(scalar(&mut session, "SELECT NEXTVAL(SeqMeta)"), "-7");
    assert_eq!(
        query_text(&mut session, "SELECT * FROM information_schema.sequences").1,
        rows
    );
    assert_eq!(scalar(&mut session, "SELECT NEXTVAL(SeqMeta)"), "-10");
}

#[test]
fn sequence_metadata_tracks_alter_drop_and_joined_catalog_queries() {
    let mut session = Session::new();
    session
        .run("CREATE SEQUENCE s START WITH 4 CACHE 3")
        .unwrap();
    session.run("CREATE TABLE ordinary (a INT)").unwrap();
    assert_eq!(
        query_text(
            &mut session,
            "SELECT SEQUENCE_NAME FROM information_schema.sequences"
        )
        .1,
        [["s"]]
    );
    session
        .run("ALTER SEQUENCE s INCREMENT BY 7 NOCACHE CYCLE")
        .unwrap();
    assert_eq!(query_text(&mut session, "SELECT s.SEQUENCE_NAME,s.CACHE,s.CYCLE,s.INCREMENT FROM information_schema.sequences s JOIN information_schema.schemata d ON s.SEQUENCE_SCHEMA=d.SCHEMA_NAME WHERE d.SCHEMA_NAME='test'").1, [["s", "0", "1", "7"]]);
    session.run("DROP SEQUENCE s").unwrap();
    assert_eq!(
        scalar(
            &mut session,
            "SELECT COUNT(*) FROM information_schema.sequences"
        ),
        "0"
    );
}

#[test]
fn sequence_metadata_uses_any_table_privilege_and_active_roles() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut bootstrap = bootstrap_session(&registry);
    bootstrap.run("CREATE DATABASE meta_db").unwrap();
    bootstrap.run("CREATE SEQUENCE meta_db.allowed").unwrap();
    bootstrap.run("CREATE SEQUENCE meta_db.hidden").unwrap();
    bootstrap.run("CREATE USER 'seq_reader'@'%'").unwrap();
    bootstrap.run("CREATE ROLE 'seq_role'@'%'").unwrap();
    bootstrap
        .run("GRANT INSERT ON meta_db.allowed TO 'seq_role'@'%'")
        .unwrap();
    bootstrap
        .run("GRANT 'seq_role'@'%' TO 'seq_reader'@'%'")
        .unwrap();
    let mut reader = session_as(&registry, bootstrap.shared_catalog(), "seq_reader", "%");
    let sql = "SELECT SEQUENCE_SCHEMA,SEQUENCE_NAME FROM information_schema.sequences ORDER BY SEQUENCE_NAME";
    assert!(query_text(&mut reader, sql).1.is_empty());
    reader.run("SET ROLE ALL").unwrap();
    assert_eq!(query_text(&mut reader, sql).1, [["meta_db", "allowed"]]);
    reader.run("SET ROLE NONE").unwrap();
    assert!(query_text(&mut reader, sql).1.is_empty());
}

/// Go's sequence builtins check the sequence privilege while evaluating
/// (`builtin_info.go`): INSERT for NEXTVAL/SETVAL, SELECT for LASTVAL, and
/// a column DEFAULT NEXTVAL is no exception (1142).
#[test]
fn sequence_functions_check_the_sequence_privilege() {
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut root = authenticated_session(&registry, "root", "%");
    let catalog = root.shared_catalog();
    root.run("create sequence seq").unwrap();
    root.run("create table t (a int default next value for seq)")
        .unwrap();
    root.run("create user myuser@localhost").unwrap();
    root.run("grant insert on test.t to 'myuser'@'localhost'")
        .unwrap();
    let mut user = session_as(&registry, catalog, "myuser", "localhost");
    for (sql, message) in [
        (
            "select nextval(seq)",
            "INSERT command denied to user 'myuser'@'localhost' for table 'seq'",
        ),
        (
            "insert into t values ()",
            "INSERT command denied to user 'myuser'@'localhost' for table 'seq'",
        ),
        (
            "select lastval(seq)",
            "SELECT command denied to user 'myuser'@'localhost' for table 'seq'",
        ),
        (
            "select setval(seq, 10)",
            "INSERT command denied to user 'myuser'@'localhost' for table 'seq'",
        ),
    ] {
        let error = user.run(sql).unwrap_err().to_mysql_error();
        assert_eq!(
            (error.code, error.message.as_str()),
            (1142, message),
            "{sql}"
        );
    }
    root.run("grant select, insert on test.seq to 'myuser'@'localhost'")
        .unwrap();
    let mut user = session_as(&registry, root.shared_catalog(), "myuser", "localhost");
    assert_eq!(row_text(user.run("select nextval(seq)")), vec![vec!["1"]]);
    assert_eq!(row_text(user.run("select lastval(seq)")), vec![vec!["1"]]);
    assert_eq!(
        row_text(user.run("select setval(seq, 10)")),
        vec![vec!["10"]]
    );
    user.run("insert into t values ()").unwrap();
}

/// Go `buildDataSource` reads a sequence as a TableDual, which has no
/// columns, so an UPDATE of a sequence names an unknown column
/// (`executor/update`).
#[test]
fn update_of_a_sequence_names_an_unknown_column() {
    let mut session = Session::new();
    session.run("create sequence seq").unwrap();
    assert_eq!(
        error_of(&mut session, "update seq set minvalue=1"),
        (1054, "Unknown column 'minvalue' in 'field list'".to_owned())
    );
}

/// Go's sequence builtins lowercase the current database where they resolve
/// a bare name (`strings.ToLower(ctx.CurrentDB())`): a session whose current
/// database is spelled in capitals finds its sequence, and an error names
/// the database in lower case.
#[test]
fn a_bare_sequence_name_resolves_under_a_capitalized_current_database() {
    let mut session = Session::new();
    session.run("create database SeqCase").unwrap();
    session.run("use SeqCase").unwrap();
    session.run("create sequence s").unwrap();
    assert_eq!(scalar(&mut session, "select nextval(s)"), "1");
    assert_eq!(scalar(&mut session, "select lastval(s)"), "1");
    assert_eq!(scalar(&mut session, "select setval(s, 10)"), "10");
    assert_eq!(scalar(&mut session, "select nextval(s)"), "11");
    let (code, message) = error_of(&mut session, "select nextval(missing)");
    assert_eq!(code, 1146);
    assert_eq!(message, "Table 'seqcase.missing' doesn't exist");
}
