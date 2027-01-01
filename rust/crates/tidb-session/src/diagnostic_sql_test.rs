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

//! Go `pkg/session/diagnostic_sql_test.go` `TestDiagnosticSQLExecutionGuard`.

use crate::testkit::TestKit;

fn create_user_objects(tk: &mut TestKit) {
    tk.must_exec("create table test.diagnostic_user_table (a int)");
    // A server runs BATCH through Go `HandleNonTransactionalDML`, which reads
    // the table before the guard refuses the statements it runs.
    tk.must_exec("create table test.batch_t (id int primary key, v int)");
    tk.must_exec("insert into test.batch_t values (1, 10)");
    tk.must_exec("create view mysql.diagnostic_user_view as select * from test.diagnostic_user_table");
}

/// Go's `diagnostic mode` subtest.
#[test]
fn test_diagnostic_sql_execution_guard() {
    let mut tk = TestKit::new();
    create_user_objects(&mut tk);
    let _mode = tidb_config_diagnosticmode::set_for_test(true);

    for sql in [
        "explain select 1",
        "use test",
        "show databases",
        "show tables",
        "show create table mysql.user",
        "select count(*) from information_schema.tables",
        "select count(*) from mysql.user",
        "with cte as (select * from mysql.user) select count(*) from cte",
        "select (select count(*) from mysql.user) from information_schema.tables limit 1",
        "select count(*) from performance_schema.setup_actors",
        "select t.table_name from information_schema.tables t join information_schema.columns c on t.table_name = c.table_name limit 1",
        "use mysql",
        "select count(*) from user",
        "use test",
    ] {
        tk.must_exec(sql);
    }

    for sql in [
        "recommend index return result for 'select * from diagnostic_user_table where a = 1'",
        "recommend index return result for 'select * from diagnostic_user_table where a = 1' with max_num_index = 1",
    ] {
        let result = tk.must_query(sql);
        let row = &result.rows()[0];
        assert_eq!([&row[0], &row[1], &row[3]], ["test", "diagnostic_user_table", "a"], "{sql}");
    }

    // Non-correlated subqueries are planned, not executed: fix-control 43817
    // rejects evaluation before the subquery can read data.
    let error = tk.must_exec_to_err(
        "recommend index return result for 'select * from diagnostic_user_table where a = (select max(a) from diagnostic_user_table)'",
    );
    assert_ne!(error.code, 1836);
    assert!(error.message.contains("43817"), "{error:?}");

    #[rustfmt::skip]
    let refused = [
            "select 1",
            "recommend index run for 'select * from diagnostic_user_table where a = 1'",
            "recommend index set max_num_index = 1",
            "recommend index show option",
            "recommend index return result for 'select * from diagnostic_user_table for update'",
            "recommend index return result for 'insert into diagnostic_user_table values (1)'",
            "select * from test.t",
            "select * from mysql.diagnostic_user_view",
            "select * from mysql.user join test.t",
            "select * from mysql.user for update",
            "select @x := 1 from mysql.user",
            "select * from mysql.user where exists (select * from test.t)",
            "insert into t values (1)",
            "begin",
            "create table t (a int)",
            "explain analyze select 1",
            "explain select 1 for update",
            "set global tidb_distsql_scan_concurrency=5;",
            "explain select * from t where t.a < (select max(b) from t);",
            // DDL and DML statements from the SQL coverage cases.
            "drop database if exists tidb_sql_test",
            "create database tidb_sql_test",
            "alter database tidb_sql_test character set utf8mb4 collate utf8mb4_bin",
            "update dml_t set score = score + 1 where id = 1",
            "replace into dml_t(id, name, score, category) values (2, 'Bob-replaced', 99, 1)",
            "delete from dml_t where id = 100",
            "batch on id limit 2 delete from batch_t where v < 40",
            "create view high_score_view as select id, name, score from dml_t where score >= 80",
            "drop view high_score_view",
            "create sequence test_seq start with 1 increment by 1",
            "alter sequence test_seq increment by 2",
            "drop sequence test_seq",
            "truncate table truncate_t",
            "drop table truncate_t",
            "drop table ddl_t_copy2",
            // ALTER TABLE cases.
            "alter table t add column col_add int default 100",
            "alter table t add column col_first int default 0 first",
            "alter table t add column col_after int default 0 after a",
            "alter table t add column if not exists col_if_not_exists int",
            "alter table t add column col_multi_1 int default 1, add column col_multi_2 varchar(20) default 'x'",
            "alter table t modify column c varchar(100) default 'abc'",
            "alter table t modify column col_after int default 0 after b",
            "alter table t change column col_add col_changed bigint default 100",
            "alter table t rename column col_changed to col_renamed",
            "alter table t alter column b set default 999",
            "alter table t alter column b drop default",
            "alter table t drop column col_renamed",
            "alter table t drop column if exists col_if_not_exists",
            "alter table t add index idx_c(c)",
            "alter table unique_test add unique index uk_email(email)",
            "alter table t add index if not exists idx_d(d)",
            "alter table t alter index idx_c invisible",
            "alter table t alter index idx_c visible",
            "alter table t rename index idx_c to idx_c_new",
            "alter table t drop index idx_c_new",
            "alter table t drop index if exists idx_d",
            "alter table pk_test add primary key(id)",
            "alter table pk_test drop primary key",
            "alter table t add constraint chk_a check (a >= 0)",
            "alter table t alter check chk_a not enforced",
            "alter table t alter check chk_a enforced",
            "alter table t drop check chk_a",
            "alter table child_t add constraint fk_child_parent foreign key(parent_id) references parent_t(id) on delete cascade on update cascade",
            "alter table child_t drop foreign key fk_child_parent",
            "alter table t convert to character set utf8mb4 collate utf8mb4_bin",
            "alter table t default character set utf8mb4 collate utf8mb4_bin",
            "alter table rename_test rename to rename_test_new",
            "alter table rename_test_new rename to rename_test",
            "alter table t auto_increment = 10000",
            "alter table t auto_id_cache = 100",
            "alter table shard_test shard_row_id_bits = 4",
            "alter table cache_test cache",
            "alter table cache_test nocache",
            "alter table ttl_test ttl = created_at + interval 365 day",
            "alter table ttl_test ttl_enable = 'OFF'",
            "alter table ttl_test ttl_enable = 'ON'",
            "alter table ttl_test ttl_job_interval = '2h'",
            "alter table ttl_test remove ttl",
            "alter table t add column virtual_sum bigint generated always as (a + b) virtual",
            "alter table t add column stored_sum bigint generated always as (a + b) stored",
            "alter table t add index idx_virtual_sum(virtual_sum)",
            "alter table partition_add_test add partition (partition p2 values less than (300))",
            "alter table partition_test truncate partition p0",
            "alter table partition_add_test drop partition p2",
            "alter table partition_test reorganize partition p2 into (partition p2a values less than (250), partition p2b values less than (300))",
            "alter table partition_test exchange partition p0 with table exchange_test with validation",
            "alter table partition_test analyze partition p1",
            "alter table partition_test analyze partition p1 index primary",
            "alter table t disable keys",
            "alter table t enable keys",
            "alter table t algorithm=instant, add column algo_test int",
            "alter table t lock=none, add column lock_test int",
            "alter table t force",
            "alter table t add column multi_a int, add column multi_b varchar(20), add index idx_multi_a(multi_a)",
            "alter table t drop index idx_multi_a, drop column multi_a, drop column multi_b",
            // EXPLAIN statements that are not read-only SELECT plans.
            "explain delete from t1 where a = 20",
            "explain update t1 set b = b + 1 where a = 20",
            "explain insert into t1(id, a, b, name) values (10, 100, 1000, 'insert-test')",
            "explain insert into t1(id, a, b, name) select id + 100, a, b, name from t1 where id <= 2",
            "explain insert into t1(id, a, b, name) values (1, 99, 999, 'dup') on duplicate key update a = values(a), b = values(b)",
            "explain replace into t1(id, a, b, name) values (1, 100, 1000, 'replace-test')",
            "explain format = 'brief' delete from t1 where b > 200",
            "explain format = 'verbose' update t1 set b = b + 100 where a >= 20",
            "explain format = 'brief' insert into t1(id, a, b, name) select id + 200, a, b, name from t1",
            "explain format = 'brief' replace into t1 values (10, 10, 10, 'x')",
            "explain analyze select * from t1 where a >= 20",
            "explain analyze delete from explain_delete_test where id = 1",
            "explain analyze update explain_update_test set b = b + 1 where id = 1",
            "explain analyze insert into explain_insert_test values (1, 10, 100, 'inserted')",
            "explain analyze replace into explain_replace_test values (1, 100, 1000, 'after')",
            // Transaction, import, privilege, ANALYZE, and ADMIN statements.
            "commit",
            "start transaction",
            "begin pessimistic",
            "begin optimistic",
            "start transaction with consistent snapshot",
            "start transaction read write",
            "start transaction read only",
            "rollback",
            "savepoint sp1",
            "set autocommit = 0",
            "import into import_target from select id, value, name from import_src",
            "drop user if exists 'sql_test_user'@'%'",
            "drop user if exists 'sql_test_user_renamed'@'%'",
            "drop role if exists 'sql_test_read_role'@'%'",
            "drop role if exists 'sql_test_write_role'@'%'",
            "create user 'sql_test_user'@'%' identified by 'TestPassword_123!'",
            "grant select on misc_sql_test.* to 'sql_test_user'@'%'",
            "grant insert, update, delete on misc_sql_test.txn_test to 'sql_test_user'@'%'",
            "grant select on misc_sql_test.import_src to 'sql_test_user'@'%'",
            "grant select on misc_sql_test.import_target to 'sql_test_user'@'%' with grant option",
            "revoke delete on misc_sql_test.txn_test from 'sql_test_user'@'%'",
            "revoke grant option on misc_sql_test.import_target from 'sql_test_user'@'%'",
            "alter user 'sql_test_user'@'%' identified by 'TestPassword_456!'",
            "set password for 'sql_test_user'@'%' = 'TestPassword_789!'",
            "create role 'sql_test_read_role'@'%'",
            "create role 'sql_test_write_role'@'%'",
            "grant select on misc_sql_test.* to 'sql_test_read_role'@'%'",
            "grant insert, update, delete on misc_sql_test.* to 'sql_test_write_role'@'%'",
            "grant 'sql_test_read_role'@'%', 'sql_test_write_role'@'%' to 'sql_test_user'@'%'",
            "analyze table t1",
            "analyze table t1, t2",
            "analyze table t1 index",
            "analyze table t1 index idx_a",
            "analyze table t1 index idx_a, idx_b",
            "analyze table t1 columns a",
            "analyze table t1 columns a, b, d",
            "analyze table t1 predicate columns",
            "admin recover index t1 idx_a",
            "admin cleanup index t1 idx_a",
            "admin cleanup table lock t1",
            "admin cleanup table lock t1, t2",
            "admin reload expr_pushdown_blacklist",
            "admin reload opt_rule_blacklist",
            "admin reload bindings",
            "admin reload stats_extended",
            "admin reload statistics",
            "admin flush bindings",
            "admin capture bindings",
            "admin evolve bindings",
            "admin flush session plan_cache",
            "admin flush instance plan_cache",
    ];
    for sql in refused {
        assert_eq!(tk.must_exec_to_err(sql).code, 1836, "{sql}");
    }

    // Binary protocol prepare is rejected before it can prepare a
    // transaction; it cannot be used to bypass the SQL allowlist.
    assert_eq!(tk.prepare_stmt("select 1").3.expect("refused").code, 1836);

    // Internal restricted SQL is used by diagnostic startup and must remain
    // available even while the process-wide diagnostic mode is enabled.
    let rows = tk.session().exec_restricted_sql_rows(tidb_kv::INTERNAL_TXN_OTHERS, "select 1").unwrap();
    assert_eq!(rows.len(), 1);
}

/// Go's `normal mode` subtest.
#[test]
fn test_diagnostic_sql_execution_guard_normal_mode() {
    let mut tk = TestKit::new();
    let _mode = tidb_config_diagnosticmode::set_for_test(false);
    tk.must_query("select 1").check(["1"]);
}
