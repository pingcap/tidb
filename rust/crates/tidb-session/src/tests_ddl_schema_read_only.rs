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

//! Go's database read-only mode tests (bf712cf67f6): `pkg/ddl/schema_test.go`
//! and `pkg/ddl/executor_test.go`.

use super::Session;
use crate::tests_support::row_text;

fn rows(session: &mut Session, sql: &str) -> Vec<Vec<String>> {
    row_text(session.run(sql))
}

fn error_of(session: &mut Session, sql: &str) -> (u16, String) {
    let error = session.run(sql).expect_err(sql).to_mysql_error();
    (error.code, error.message)
}

/// Go `enableReadOnlyDDLFp`: the drain reads the local `TIDB_TRX`.
fn enable_read_only_ddl_fp() -> tidb_failpoint::Guard {
    tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return(true)")
}

/// Go `TestAlterSchemaReadonlyBasic`.
#[test]
fn test_alter_schema_readonly_basic() {
    let _fp = enable_read_only_ddl_fp();
    let mut tk = Session::new();
    tk.run("create database if not exists test").unwrap();
    tk.run("alter database test read only = 1").unwrap();
    assert_eq!(
        rows(&mut tk, "show create database test"),
        [["test", "CREATE DATABASE `test` /*!40100 DEFAULT CHARACTER SET utf8mb4 */ /* READ ONLY = 1 */"]]
    );
    tk.run("alter database test read only = 1").unwrap();
    assert_eq!(
        rows(&mut tk, "show create database test"),
        [["test", "CREATE DATABASE `test` /*!40100 DEFAULT CHARACTER SET utf8mb4 */ /* READ ONLY = 1 */"]]
    );
    tk.run("alter database test read only = 0").unwrap();
    assert_eq!(
        rows(&mut tk, "show create database test"),
        [["test", "CREATE DATABASE `test` /*!40100 DEFAULT CHARACTER SET utf8mb4 */"]]
    );
    // note
    tk.run("alter database test read only = 0").unwrap();
    assert_eq!(
        rows(&mut tk, "show warnings"),
        [["Note", "1105", "database test is already in the read-write state"]]
    );
    tk.run("alter database test read only = 1").unwrap();
    tk.run("alter database test read only = 1").unwrap();
    assert_eq!(
        rows(&mut tk, "show warnings"),
        [["Note", "1105", "database test is already in the read-only state"]]
    );
    assert_eq!(rows(&mut tk, "select 1 for update"), [["1"]]);
    tk.run("set tidb_enable_shared_lock_promotion = on").unwrap();
    assert_eq!(rows(&mut tk, "select 1 for share"), [["1"]]);
}

/// Go `TestAlterSystemDBReadOnlyRejected` (`pkg/ddl/executor_test.go`).
#[test]
fn test_alter_system_db_read_only_rejected() {
    let mut tk = Session::new();
    for db_name in ["mysql", "sys", "performance_schema", "metrics_schema", "information_schema"] {
        assert_eq!(
            error_of(&mut tk, &format!("alter database `{db_name}` read only 1")).0,
            tidb_errno::errcode::ErrAccessSysDBRejected,
            "{db_name}"
        );
    }
}

/// Go `TestDDL`'s rows through a session: a write into a read-only database
/// is refused with 3989 and its reads go on (`ddl/db_read_only`).
#[test]
fn a_read_only_database_refuses_writes_and_serves_reads() {
    let _fp = enable_read_only_ddl_fp();
    let mut tk = Session::new();
    tk.run("create database db_ro").unwrap();
    tk.run("create table db_ro.t (a int primary key, b int)").unwrap();
    tk.run("insert into db_ro.t values (1, 1)").unwrap();
    tk.run("alter schema db_ro read only 1").unwrap();
    let refused = (3989, "Schema 'db_ro' is in read only mode.".to_owned());
    for sql in [
        "insert into db_ro.t values (2, 2)",
        "update db_ro.t set b = 2",
        "delete from db_ro.t",
        "create table db_ro.t2 (a int)",
        "drop table db_ro.t",
        "alter table db_ro.t add column c int",
        "truncate table db_ro.t",
        "select * from db_ro.t for update",
    ] {
        assert_eq!(error_of(&mut tk, sql), refused, "{sql}");
    }
    assert_eq!(rows(&mut tk, "select * from db_ro.t"), [["1", "1"]]);
    assert_eq!(
        rows(&mut tk, "select schema_name, options from information_schema.schemata_extensions where schema_name = 'db_ro'"),
        [["db_ro", "READ ONLY=1"]]
    );
    tk.run("alter schema db_ro read only 0").unwrap();
    tk.run("insert into db_ro.t values (2, 2)").unwrap();
    assert_eq!(rows(&mut tk, "select count(*) from db_ro.t"), [["2"]]);
}

/// Go `TestSchemaReadOnlyUsesWriteTargetSchema`'s statement rows: the write
/// target comes from the table a statement writes, not the session's current
/// database; an unrelated table of the same name or a conflicting alias does
/// not decide it, and an invalid assignment keeps its planner error.
#[test]
fn test_schema_read_only_uses_write_target_schema() {
    let _fp = enable_read_only_ddl_fp();
    let mut tk = Session::new();
    for sql in [
        "create database ro",
        "create table ro.t(id int primary key, v int)",
        "create table ro.heap(v int)",
        "create table ro.clustered(id int primary key clustered, v int)",
        "create sequence ro.s",
        "create database rw",
        "create table rw.a(id int primary key, v int)",
        "create table rw.t(id int primary key, w int)",
        "insert into ro.t values (1, 1)",
        "insert into ro.heap values (1)",
        "insert into rw.a values (1, 1)",
        "insert into rw.t values (1, 1)",
        "alter database ro read only = 1",
    ] {
        tk.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    let refused = (3989, "Schema 'ro' is in read only mode.".to_owned());
    for sql in [
        "update ro.t set v = 2 where id = 1",
        "update ro.t set t.v = 2 where id = 1",
        "delete a from ro.t a",
        "create sequence ro.s2",
        "alter sequence ro.s increment by 2",
        "drop sequence ro.s",
    ] {
        assert_eq!(error_of(&mut tk, sql), refused, "{sql}");
    }
    tk.run("set tidb_opt_write_row_id = 1").unwrap();
    for sql in ["update ro.heap set _tidb_rowid = 2", "update ro.heap set heap._tidb_rowid = 2"] {
        assert_eq!(error_of(&mut tk, sql), refused, "{sql}");
    }

    tk.run("use rw").unwrap();
    for sql in ["update ro.t, rw.t set t.v = 2", "delete t from ro.t t join rw.t"] {
        assert_eq!(error_of(&mut tk, sql), refused, "{sql}");
    }
    tk.run("update ro.t, rw.t set t.w = 2").unwrap();
    tk.run("delete t from rw.t t join ro.t").unwrap();

    // CurrentDB keeps the spelling USE gave it; schema comparisons ignore case.
    tk.run("use Ro").unwrap();
    let current_db_refused = (3989, "Schema 'Ro' is in read only mode.".to_owned());
    for sql in ["update t set v = 2 where id = 1", "delete t from t", "delete t from Ro.t"] {
        assert_eq!(error_of(&mut tk, sql), refused, "{sql}");
    }
    for sql in [
        "alter database default character set latin1",
        "alter schema default collate latin1_bin",
        "create sequence s2",
        "alter sequence s increment by 2",
        "drop sequence s",
    ] {
        assert_eq!(error_of(&mut tk, sql), current_db_refused, "{sql}");
    }
    assert_eq!(
        rows(&mut tk, "select default_character_set_name from information_schema.schemata where schema_name = 'ro'"),
        [["utf8mb4"]]
    );
    // Changing READ ONLY itself stays allowed so the database can be made
    // writable.
    tk.run("alter database read only = 0").unwrap();
    tk.run("alter database read only = 1").unwrap();

    // Invalid assignments and delete targets keep their planner errors.
    assert_eq!(error_of(&mut tk, "update rw.t set missing = 1").0, tidb_errno::errcode::ErrBadField);
    assert_eq!(error_of(&mut tk, "update ro.clustered set _tidb_rowid = 2").0, tidb_errno::errcode::ErrBadField);
    assert_eq!(error_of(&mut tk, "delete missing from ro.t").0, tidb_errno::errcode::ErrUnknownTable);
}

/// Go `TestSchemaReadOnlyAlterTableSecondaryTargets`: EXCHANGE PARTITION's
/// table and RENAME's target are write targets too, an unqualified one in
/// the current database, and a refused statement moves nothing.
#[test]
fn test_schema_read_only_alter_table_secondary_targets() {
    let _fp = enable_read_only_ddl_fp();
    let mut tk = Session::new();
    for sql in [
        "create database rw",
        "create database ro",
        "create table rw.pt (id int primary key, v varchar(16)) partition by range (id) (partition p0 values less than (100))",
        "create table ro.t(id int primary key, v varchar(16))",
        "insert into rw.pt values (5, 'from_rw')",
        "insert into ro.t values (1, 'from_ro')",
        "alter database ro read only = 1",
    ] {
        tk.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    let refused = (3989, "Schema 'ro' is in read only mode.".to_owned());
    for sql in ["alter table rw.pt exchange partition p0 with table ro.t", "alter table rw.pt rename to ro.t2"] {
        assert_eq!(error_of(&mut tk, sql), refused, "{sql}");
    }
    tk.run("use ro").unwrap();
    for sql in ["alter table rw.pt exchange partition p0 with table t", "alter table rw.pt rename to t2"] {
        assert_eq!(error_of(&mut tk, sql), refused, "{sql}");
    }
    assert_eq!(rows(&mut tk, "select * from rw.pt"), [["5", "from_rw"]]);
    assert_eq!(rows(&mut tk, "select * from ro.t"), [["1", "from_ro"]]);
    assert_eq!(error_of(&mut tk, "select * from ro.t2").0, tidb_errno::errcode::ErrNoSuchTable);
}

/// Go `TestSchemaReadOnlyBlockFKCascadeOnDuplicateKeyUpdateAndReplace`'s
/// statement rows: a parent write whose ON UPDATE CASCADE would change a
/// read-only child database is refused, and no row moves.
#[test]
fn test_schema_read_only_block_fk_cascade_on_duplicate_key_update() {
    let _fp = enable_read_only_ddl_fp();
    let mut tk = Session::new();
    for sql in [
        "set @@global.tidb_enable_foreign_key=1",
        "create database ro_fk_parent",
        "create database ro_fk_child",
        "create table ro_fk_parent.parent(id int primary key, val int)",
        "create table ro_fk_child.child(id int primary key, parent_id int, index idx_parent_id(parent_id), foreign key fk_p(parent_id) references ro_fk_parent.parent(id) on update cascade)",
        "insert into ro_fk_parent.parent values (2, 200)",
        "insert into ro_fk_child.child values (1, 2)",
        "alter schema ro_fk_child read only = 1",
        "use ro_fk_parent",
    ] {
        tk.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    let refused = (3989, "Schema 'ro_fk_child' is in read only mode.".to_owned());
    for sql in [
        "explain insert into parent values (2, 999) on duplicate key update id = 3, val = 999",
        "insert into parent values (2, 999) on duplicate key update id = 3, val = 999",
    ] {
        assert_eq!(error_of(&mut tk, sql), refused, "{sql}");
    }
    assert_eq!(rows(&mut tk, "select * from ro_fk_parent.parent"), [["2", "200"]]);
    assert_eq!(rows(&mut tk, "select * from ro_fk_child.child"), [["1", "2"]]);
}

fn executor_read_only_fp() -> tidb_failpoint::Guard {
    tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/mockModifySchemaReadOnlyDDL", "return")
}

fn bind_databases(tk: &mut Session) {
    for sql in [
        "create database bind_a",
        "create database bind_b",
        "create table bind_a.t(id int primary key)",
        "create table bind_b.t(id int primary key)",
        "insert into bind_a.t values (1)",
        "insert into bind_b.t values (1)",
    ] {
        tk.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
}

/// Go `TestPreparedMultiDeleteDatabaseBinding` (Go master 4239629bdd): a
/// prepared multi-table DELETE's unqualified target keeps PREPARE's
/// database after USE, with and without the plan cache, on a warmed cache
/// and after a schema change, and its read-only check uses it too.
#[test]
fn test_prepared_multi_delete_database_binding() {
    for cache in [0, 1] {
        for phase in ["first execution", "warmed cache", "schema change"] {
            for (name, sql) in [
                ("unqualified", "delete t from bind_a.t join bind_b.t on bind_a.t.id = bind_b.t.id where bind_a.t.id = ?"),
                ("qualified", "delete bind_a.t from bind_a.t join bind_b.t on bind_a.t.id = bind_b.t.id where bind_a.t.id = ?"),
                ("alias", "delete x from bind_a.t x join bind_b.t y on x.id = y.id where x.id = ?"),
                (
                    "explain analyze",
                    "explain analyze delete t from bind_a.t join bind_b.t on bind_a.t.id = bind_b.t.id where bind_a.t.id = ?",
                ),
            ] {
                let case = format!("cache={cache}/{phase}/{name}");
                let _ddl = enable_read_only_ddl_fp();
                let _executor = executor_read_only_fp();
                let mut tk = Session::new();
                bind_databases(&mut tk);
                for setup in [
                    "alter database bind_b read only = 1".to_owned(),
                    "use bind_a".to_owned(),
                    format!("set tidb_enable_prepared_plan_cache = {cache}"),
                    "set @id = 1".to_owned(),
                    format!("prepare d from '{sql}'"),
                    "prepare db from 'select database()'".to_owned(),
                ] {
                    tk.run(&setup).unwrap_or_else(|error| panic!("{case}: {setup}: {error:?}"));
                }
                if phase == "warmed cache" {
                    tk.run("execute d using @id").unwrap_or_else(|error| panic!("{case}: {error:?}"));
                    tk.run("insert into bind_a.t values (1)").unwrap();
                }
                tk.run("use bind_b").unwrap();
                if phase == "schema change" {
                    tk.run("alter table bind_a.t add column extra int").unwrap();
                }
                tk.run("execute d using @id").unwrap_or_else(|error| panic!("{case}: {error:?}"));
                if phase == "warmed cache" && matches!(name, "unqualified" | "qualified") {
                    assert_eq!(rows(&mut tk, "select @@last_plan_from_cache"), [[cache.to_string()]], "{case}");
                }
                assert!(rows(&mut tk, "select id from bind_a.t").is_empty(), "{case}");
                assert_eq!(rows(&mut tk, "select id from bind_b.t"), [["1"]], "{case}");
                assert_eq!(rows(&mut tk, "execute db"), [["bind_b"]], "{case}");
                assert_eq!(error_of(&mut tk, "delete from bind_b.t").0, 3989, "{case}");
            }
        }
        let _ddl = enable_read_only_ddl_fp();
        let _executor = executor_read_only_fp();
        let mut tk = Session::new();
        bind_databases(&mut tk);
        for setup in [
            "use bind_a".to_owned(),
            format!("set tidb_enable_prepared_plan_cache = {cache}"),
            "prepare d from 'delete t from bind_a.t join bind_b.t on bind_a.t.id = bind_b.t.id'".to_owned(),
            "alter database bind_a read only = 1".to_owned(),
            "use bind_b".to_owned(),
        ] {
            tk.run(&setup).unwrap();
        }
        assert_eq!(error_of(&mut tk, "execute d").0, 3989, "cache={cache}/read-only target");
        assert_eq!(rows(&mut tk, "select * from bind_a.t"), [["1"]]);
        assert_eq!(rows(&mut tk, "select * from bind_b.t"), [["1"]]);
    }
}

/// Go `TestPreparedMultiDeletePrivilegeRevocation` (Go master 4239629bdd):
/// a cached multi-table DELETE keeps PREPARE's target after the bypass
/// privilege is revoked, which moves no schema version.
#[test]
fn test_prepared_multi_delete_privilege_revocation() {
    let _ddl = enable_read_only_ddl_fp();
    let _executor = executor_read_only_fp();
    let registry = tidb_privilege::PrivilegeRegistry::default();
    let mut admin = crate::tests_support::authenticated_session(&registry, "root", "%");
    for sql in [
        "create database bind_a",
        "create database bind_b",
        "create table bind_a.t(id int primary key)",
        "create table bind_b.t(id int primary key)",
        "insert into bind_a.t values (1), (2)",
        "insert into bind_b.t values (1), (2)",
        "create user 'writer'@'%'",
        "grant select, delete on bind_a.* to 'writer'@'%'",
        "grant select, delete on bind_b.* to 'writer'@'%'",
        "grant RESTRICTED_REPLICA_WRITER_ADMIN on *.* to 'writer'@'%'",
        "alter database bind_b read only = 1",
    ] {
        admin.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    let mut writer = crate::tests_support::session_as(&registry, admin.shared_catalog(), "writer", "%");
    for sql in [
        "set tidb_enable_prepared_plan_cache = 1",
        "use bind_a",
        "prepare d from 'delete t from bind_a.t join bind_b.t on bind_a.t.id = bind_b.t.id where bind_a.t.id = ?'",
        "use bind_b",
        "set @id = 1",
        "execute d using @id",
    ] {
        writer.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    // Revocation does not change the schema version or invalidate the cached plan.
    admin.run("revoke RESTRICTED_REPLICA_WRITER_ADMIN on *.* from 'writer'@'%'").unwrap();
    for sql in ["use bind_a", "set @id = 2", "execute d using @id"] {
        writer.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    }
    assert_eq!(rows(&mut writer, "select @@last_plan_from_cache"), [["1"]]);
    assert!(rows(&mut admin, "select id from bind_a.t").is_empty());
    assert_eq!(rows(&mut admin, "select id from bind_b.t order by id"), [["1"], ["2"]]);
    assert_eq!(error_of(&mut writer, "delete from bind_b.t").0, 3989);
}

/// Go `TestSchemaReadOnlyTransitions/SequenceMutation`: a sequence's
/// `nextval` and `setval` recheck its database's latest read-only flag
/// (`sequenceOperator.checkReadOnly`); `lastval` writes nothing.
#[test]
fn test_schema_read_only_transitions_sequence_mutation() {
    let _fp = enable_read_only_ddl_fp();
    let mut tk = Session::new();
    tk.run("create database ro").unwrap();
    tk.run("create sequence ro.s nocache").unwrap();
    assert_eq!(rows(&mut tk, "select nextval(ro.s)"), [["1"]]);
    tk.run("alter database ro read only = 1").unwrap();
    assert_eq!(error_of(&mut tk, "select nextval(ro.s)").0, 3989);
    assert_eq!(error_of(&mut tk, "select setval(ro.s, 100)").0, 3989);
    assert_eq!(rows(&mut tk, "select lastval(ro.s)"), [["1"]]);
}
