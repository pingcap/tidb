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

//! Go `pkg/ddl/tests/serial` `TestForbiddenDDLInNextGen` (Go 11a74344310):
//! NextGen protects `mysql`, `sys` and the built-in `mysql` tables by name.
//! The NextGen half runs under `--features tidb-config-kerneltype/nextgen`.

use crate::tests_support::row_text;
use crate::Session;

const FORBIDDEN_DDL: u16 = tidb_errno::errcode::ErrForbiddenDDL;

fn run(session: &mut Session, sql: &str) {
    session.run(sql).unwrap_or_else(|error| panic!("{sql}: {error:?}"));
}

fn error(session: &mut Session, sql: &str) -> (u16, String) {
    let error = session
        .run(sql)
        .err()
        .unwrap_or_else(|| panic!("{sql} was accepted"))
        .to_mysql_error();
    (error.code, error.message)
}

fn rows(session: &mut Session, sql: &str) -> Vec<Vec<String>> {
    row_text(session.run(sql))
}

fn create_analyze_options_shaped_partitioned_table(session: &mut Session) {
    run(
        session,
        "CREATE TABLE pt (
            table_id BIGINT(64) NOT NULL,
            sample_num BIGINT(64) NOT NULL DEFAULT 0,
            sample_rate DOUBLE NOT NULL DEFAULT -1,
            buckets BIGINT(64) NOT NULL DEFAULT 0,
            topn BIGINT(64) NOT NULL DEFAULT -1,
            column_choice enum('DEFAULT','ALL','PREDICATE','LIST') NOT NULL DEFAULT 'DEFAULT',
            column_ids TEXT(19372),
            PRIMARY KEY (table_id) CLUSTERED
        ) partition by range(table_id)(partition p0 values less than MAXVALUE)",
    );
}

#[test]
fn forbidden_ddl_in_next_gen() {
    if tidb_config_kerneltype::is_classic() {
        // Go: "those forbidden DDLs are only for next-gen".
        return;
    }
    let mut session = Session::new();
    run(&mut session, "use test");
    run(&mut session, "create table t(id int)");
    create_analyze_options_shaped_partitioned_table(&mut session);
    for (sql, message) in [
        ("drop database mysql", "Drop 'mysql' database"),
        ("drop database sys", "Drop 'sys' database"),
        ("drop table mysql.tidb_global_task", "Drop tidb system table 'mysql.tidb_global_task'"),
        ("truncate table mysql.tidb_global_task", "Truncate system table 'mysql.tidb_global_task'"),
        ("rename table mysql.tidb_global_task to test.t1", "Rename system table 'mysql.tidb_global_task'"),
        (
            "rename table test.t to test.t1, mysql.tidb_global_task to test.t2",
            "Rename system table 'mysql.tidb_global_task'",
        ),
        (
            "alter table mysql.analyze_options partition by hash(table_id) partitions 8",
            "Change system table 'mysql.analyze_options' to partitioned table",
        ),
        (
            "alter table pt exchange partition p0 with table mysql.analyze_options",
            "Exchange partition on system table 'mysql.analyze_options'",
        ),
    ] {
        let (code, text) = error(&mut session, sql);
        assert_eq!(code, FORBIDDEN_DDL, "{sql}: {text}");
        assert!(text.contains(message), "{sql}: {text}");
    }

    run(&mut session, "drop view sys.schema_unused_indexes");
    assert_eq!(error(&mut session, "drop database sys").0, FORBIDDEN_DDL);
    run(&mut session, "drop view mysql.tidb_mdl_view");

    // Custom mysql tables are ordinary user objects despite their schema name.
    run(&mut session, "create table mysql.custom_table(id int)");
    run(&mut session, "insert into mysql.custom_table values (1)");
    run(&mut session, "truncate table mysql.custom_table");
    assert!(rows(&mut session, "select * from mysql.custom_table").is_empty());
    run(&mut session, "insert into mysql.custom_table values (2)");
    run(&mut session, "alter table mysql.custom_table partition by hash(id) partitions 2");
    run(&mut session, "rename table mysql.custom_table to mysql.custom_renamed");
    run(&mut session, "rename table test.t to test.t1, mysql.custom_renamed to test.custom_moved");
    run(&mut session, "rename table test.custom_moved to mysql.custom_table");
    assert_eq!(rows(&mut session, "select * from mysql.custom_table"), [["2"]]);
    run(&mut session, "drop table mysql.custom_table");

    run(&mut session, "create table mysql.custom_exchange(id int)");
    run(
        &mut session,
        "create table test.custom_partition(id int) partition by range(id) (partition p0 values less than (10))",
    );
    run(&mut session, "insert into mysql.custom_exchange values (1)");
    run(&mut session, "insert into test.custom_partition values (2)");
    run(
        &mut session,
        "alter table test.custom_partition exchange partition p0 with table mysql.custom_exchange",
    );
    assert_eq!(rows(&mut session, "select * from mysql.custom_exchange"), [["2"]]);
    assert_eq!(rows(&mut session, "select * from test.custom_partition"), [["1"]]);
    run(&mut session, "drop table mysql.custom_exchange, test.custom_partition");

    // A user table named user can pass through a custom mysql name in one
    // statement: the second pair's source is mysql.custom_tmp, not the
    // snapshot name mysql.user.
    run(&mut session, "create table test.user(id int)");
    run(&mut session, "insert into test.user values (1)");
    run(
        &mut session,
        "rename table test.user to mysql.custom_tmp, mysql.custom_tmp to test.user_final",
    );
    assert_eq!(rows(&mut session, "select * from test.user_final"), [["1"]]);
    run(&mut session, "drop table test.user_final");
}

// Go `ExchangeTablePartition`: "Classic also uses reserved IDs for DDL
// system tables", so the classic kernel refuses those by ID alone.
#[test]
fn exchange_partition_with_reserved_id_table_is_forbidden() {
    let mut session = Session::new();
    run(&mut session, "use test");
    run(
        &mut session,
        "create table pt (a int) partition by range(a) (partition p0 values less than (10))",
    );
    let (code, text) = error(
        &mut session,
        "alter table pt exchange partition p0 with table mysql.tidb_ddl_job",
    );
    assert_eq!(code, FORBIDDEN_DDL, "{text}");
    assert!(
        text.contains("Exchange partition on system table 'mysql.tidb_ddl_job'"),
        "{text}"
    );
}

// Go `finishJobRenameTables` reads each table from its final schema
// (`tblSchemaIDs`): a table moved through another database and back in one
// RENAME TABLE is not under the intermediate one when the job finishes.
#[test]
fn rename_tables_through_another_database_and_back() {
    let mut session = Session::new();
    run(&mut session, "use test");
    run(&mut session, "create table test.user(id int)");
    run(&mut session, "insert into test.user values (1)");
    run(
        &mut session,
        "rename table test.user to mysql.custom_tmp, mysql.custom_tmp to test.user_final",
    );
    assert_eq!(rows(&mut session, "select * from test.user_final"), [["1"]]);
    assert_eq!(
        rows(
            &mut session,
            "select state from information_schema.ddl_jobs where job_type = 'rename tables'"
        ),
        [["synced"]]
    );
    run(&mut session, "create table test.a(id int)");
    run(&mut session, "rename table test.a to test.b, test.b to test.c");
    assert!(rows(&mut session, "select * from test.c").is_empty());
}
