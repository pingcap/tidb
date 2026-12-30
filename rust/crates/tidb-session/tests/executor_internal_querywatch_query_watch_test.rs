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

//! Go `pkg/executor/internal/querywatch/query_watch_test.go`'s
//! `TestAutocommitWriteRunaway` and the integration test
//! `executor/runaway_autocommit_write`.

use crate::support::testkit::*;

const RUNAWAY: u16 = tidb_errno::errcode::ErrResourceGroupQueryRunawayInterrupted;
const QUARANTINED: u16 = tidb_errno::errcode::ErrResourceGroupQueryRunawayQuarantine;

fn count_watches(tk: &mut TestKit, watch: &str, count: &str) {
    tk.eventually_must_query_and_check(
        &format!("select count(*) from information_schema.runaway_watches where watch = '{watch}'"),
        &[count],
    );
}

/// Go `TestAutocommitWriteRunaway`'s watches on every autocommit write.
#[test]
fn test_autocommit_write_runaway() {
    let _gc = enable_failpoint("github.com/pingcap/tidb/pkg/resourcegroup/runaway/FastRunawayGC", "return(1)");
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table watched (id int)");
    tk.must_contain_err_msg(
        "query watch add action kill sql text plan to 'insert into test.watched values (1)'",
        "no plan digest",
    );
    tk.must_exec("insert into watched values (10),(11),(20)");
    let exact_statements = [
        "insert into watched values (6)",
        "replace into watched values (6)",
        "update watched set id = 12 where id = 11",
        "delete from watched where id >= 10 order by id limit 1",
    ];
    for sql in exact_statements {
        tk.must_query(&format!("query watch add action kill sql text exact to '{sql}'"));
    }
    count_watches(&mut tk, "Exact", "4");
    for sql in exact_statements {
        tk.must_get_err_code(sql, QUARANTINED);
    }
    tk.must_exec("delete from watched where id >= 20 order by id limit 1");
    tk.must_query("select id from watched order by id").check(["10", "11"]);
    tk.must_exec("delete from watched where id >= 10 order by id limit 2");
    tk.must_query("select count(*) from watched").check(["0"]);
    tk.must_exec("replace into watched values (7)");
    tk.must_query("query watch add action kill sql text exact to 'delete from watched where id = ? limit 1'");
    count_watches(&mut tk, "Exact", "5");
    tk.must_exec("prepare del from 'delete from watched where id = ? limit 1'");
    tk.must_exec("set @id=7");
    tk.must_get_err_code("execute del using @id", QUARANTINED);
    // A read by EXECUTE is matched by its prepared text too.
    tk.must_query("query watch add action kill sql text exact to 'select id from watched where id = ?'");
    count_watches(&mut tk, "Exact", "6");
    tk.must_exec("prepare sel from 'select id from watched where id = ?'");
    tk.must_get_err_code("execute sel using @id", QUARANTINED);
    tk.must_query("query watch add action kill sql text similar to 'insert into watched values (1)'");
    count_watches(&mut tk, "Similar", "1");
    tk.must_get_err_code("insert into watched values (2)", QUARANTINED);
    tk.must_exec("set tidb_batch_commit=on");
    tk.must_get_err_code("insert into watched values (8)", QUARANTINED);
    tk.must_exec("set tidb_batch_commit=off");
    tk.must_exec("prepare w from 'insert into watched values (?)'");
    tk.must_exec("set @id=3");
    tk.must_get_err_code("execute w using @id", QUARANTINED);
    tk.must_exec("begin");
    tk.must_exec("insert into watched values (4)");
    tk.must_exec("commit");
    tk.must_exec("set autocommit=0");
    tk.must_exec("insert into watched values (5)");
    tk.must_exec("commit");
    tk.must_query("select id from watched order by id").check(["4", "5", "7"]);
    tk.must_exec("set autocommit=1");
    tk.must_query("query watch add action dryrun sql text plan to 'select * from watched'");
}

/// "processed keys across readers"
#[test]
fn test_autocommit_write_runaway_processed_keys_across_readers() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table src (id int primary key)");
    tk.must_exec("create table dst (id int)");
    tk.must_exec("insert into src with recursive s(n) as (select 1 union all select n+1 from s where n < 60) select n from s");
    tk.must_exec("create resource group runaway_keys_rg ru_per_sec=10000 query_limit=(processed_keys=100 action=kill)");
    tk.must_exec("set resource group runaway_keys_rg");
    for mode in ["on", "off"] {
        tk.must_exec(&format!("set @@tidb_enable_collect_execution_info = {mode}"));
        tk.must_exec("insert into dst select id from src");
        tk.must_get_err_code("insert into dst select id from src union all select id from src", RUNAWAY);
    }
    tk.must_exec("set resource group default");
    tk.must_query("select count(*) from dst").check(["120"]);
}

/// "processed keys during optimization"
#[test]
fn test_autocommit_write_runaway_processed_keys_during_optimization() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table scalar_src (id int primary key)");
    tk.must_exec("create table scalar_dst (v int)");
    tk.must_exec("insert into scalar_src with recursive s(n) as (select 1 union all select n+1 from s where n < 120) select n from s");
    tk.must_exec("create resource group scalar_rg ru_per_sec=10000 query_limit=(processed_keys=100 action=kill)");
    tk.must_exec("set resource group scalar_rg");
    for mode in ["on", "off"] {
        tk.must_exec(&format!("set @@tidb_enable_collect_execution_info = {mode}"));
        // Ordinary reads and explicit transactions retain the legacy
        // behavior. Only buffered writes count scans with collection off.
        if mode == "off" {
            tk.must_query("select sum(id) from scalar_src").check(["7260"]);
            tk.must_exec("begin");
            tk.must_exec("insert into scalar_dst select id from scalar_src");
            tk.must_exec("rollback");
        } else {
            tk.must_contain_err_msg("select sum(id) from scalar_src", "ProcessedKeys = 120(100)");
        }
        tk.must_get_err_code("insert into scalar_dst values ((select sum(id) from scalar_src))", RUNAWAY);
        // Combine 60 keys from optimization and 60 from execution.
        tk.must_get_err_code(
            "insert into scalar_dst select (select sum(id) from scalar_src where id <= 60) from scalar_src where id > 60",
            RUNAWAY,
        );
        tk.must_query("select * from scalar_dst").check_empty();
        // A scan of 60 keys is below the limit and must only be counted once.
        tk.must_exec("insert into scalar_dst values ((select sum(id) from scalar_src where id <= 60))");
        tk.must_query("select * from scalar_dst").check(["1830"]);
        tk.must_exec("truncate table scalar_dst");
    }
}

/// "multi-table delete with batch delete enabled"
#[test]
fn test_autocommit_write_runaway_multi_table_delete_with_batch_delete() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table a (id int primary key, v varbinary(1000), index(v))");
    tk.must_exec("create table b like a");
    tk.must_exec("insert into a with recursive s(n) as (select 1 union all select n+1 from s where n < 20) select n, repeat('x', 980) from s");
    tk.must_exec("insert into b select * from a");
    tk.must_exec("create resource group delete_rg ru_per_sec=10000 query_limit=(ru=20 action=kill)");
    tk.must_exec("set global tidb_enable_batch_dml=on");
    tk.must_exec("set tidb_batch_delete=on, tidb_dml_batch_size=5");
    tk.must_exec("set resource group delete_rg");
    tk.must_contain_err_msg("delete a, b from a join b on a.id = b.id", "estimated commit WRU");
    tk.must_exec("set resource group default");
    tk.must_query("select (select count(*) from a), (select count(*) from b)").check(["20 20"]);
}

/// The rest of `TestAutocommitWriteRunaway`: commit estimates under batch
/// commit, a switched group's record, and the bulk mode's fallback.
#[test]
fn test_autocommit_write_runaway_commit_estimates() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    // Records are flushed at once and kept for a minute, which needs their
    // `start_time` in the zone it is read in. Go keeps them for a millisecond,
    // and its test must look between two rounds of the cleanup.
    let _gc = enable_failpoint("github.com/pingcap/tidb/pkg/resourcegroup/runaway/FastRunawayGC", "return(60000)");
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create resource group runaway_bulk_rg ru_per_sec=10000 query_limit=(ru=10 action=kill)");
    tk.must_exec("create table bulk_watched (id int primary key, v blob)");
    tk.must_exec("set resource group runaway_bulk_rg");
    tk.must_exec("set tidb_batch_commit=on");
    tk.must_get_err_code("insert into bulk_watched values (1, repeat('a', 60000))", RUNAWAY);
    tk.must_exec("insert into bulk_watched values (2, 'a')");
    tk.must_exec("set tidb_batch_commit=off");
    tk.must_exec("create resource group runaway_switch_rg ru_per_sec=10000 query_limit=(ru=10 action=switch_group(default))");
    tk.must_exec("set resource group runaway_switch_rg");
    let sql = "update bulk_watched set v=repeat('private', 8000) where id=2";
    tk.must_exec(sql);
    let normalized = tidb_parser::normalize_digest(sql).0;
    tk.eventually_must_query_and_check(
        "select concat_ws('|', match_type, action, sample_sql, abs(timestampdiff(second, start_time, now())) < 60) from mysql.tidb_runaway_queries where resource_group_name='runaway_switch_rg'",
        &[&format!("identify|switchgroup(default)|{normalized}|1")],
    );
    tk.must_exec("set resource group runaway_bulk_rg");
    tk.must_exec("set tidb_dml_type='bulk'");
    tk.must_exec("set tidb_constraint_check_in_place=on");
    tk.must_get_err_code("insert into bulk_watched values (3, repeat('a', 60000))", RUNAWAY);
    tk.must_query("select id from bulk_watched").check(["2"]);
}

/// The integration test `executor/runaway_autocommit_write`.
#[test]
fn test_runaway_autocommit_write() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut tk = TestKit::new();
    let projected = |tk: &mut TestKit, sql: &str| {
        let error = tk.must_get_err_code(sql, RUNAWAY);
        let text = error.to_string();
        let head = "Query execution was interrupted, identified as runaway query [Projected RU = ";
        assert!(text.contains(head) && text.contains(" actual + ") && text.contains(" estimated commit WRU (limit 10)]"), "{text}");
    };
    tk.must_exec("use test");
    tk.must_exec("CREATE TABLE runaway_write (i INT PRIMARY KEY, v BLOB)");
    tk.must_exec("CREATE RESOURCE GROUP runaway_write_rg RU_PER_SEC=10000 QUERY_LIMIT=(RU=10 ACTION=KILL WATCH EXACT DURATION='1m')");
    tk.must_exec("SET RESOURCE GROUP runaway_write_rg");
    let insert = "INSERT INTO runaway_write VALUES (1, REPEAT('a', 60000))";
    projected(&mut tk, insert);
    tk.must_exec("SET RESOURCE GROUP default");
    tk.must_query("SELECT WATCH_TEXT FROM information_schema.runaway_watches WHERE resource_group_name='runaway_write_rg' AND watch='Exact'")
        .check([insert]);
    tk.must_exec("SET RESOURCE GROUP runaway_write_rg");
    tk.must_get_err_code(insert, QUARANTINED);
    tk.must_exec("SET RESOURCE GROUP default");
    tk.must_query("QUERY WATCH ADD RESOURCE GROUP runaway_write_rg ACTION DRYRUN SQL TEXT SIMILAR TO 'INSERT INTO runaway_write VALUES (9, REPEAT(\\'example\\', 20))'");
    tk.must_query("SELECT COUNT(*) FROM information_schema.runaway_watches WHERE resource_group_name='runaway_write_rg' AND watch='Similar'")
        .check(["1"]);
    tk.must_exec("SET RESOURCE GROUP runaway_write_rg");
    projected(&mut tk, "INSERT INTO runaway_write VALUES (9, REPEAT('b', 60000))");
    tk.must_exec("BEGIN");
    tk.must_exec("INSERT INTO runaway_write VALUES (2, REPEAT('b', 60000))");
    tk.must_exec("COMMIT");
    tk.must_exec("SET RESOURCE GROUP default");
    tk.must_query("SELECT i, LENGTH(v) FROM runaway_write").check(["2 60000"]);
    tk.must_exec("CREATE RESOURCE GROUP runaway_switch_rg RU_PER_SEC=10000 QUERY_LIMIT=(RU=10 ACTION=SWITCH_GROUP(default))");
    tk.must_exec("SET RESOURCE GROUP runaway_switch_rg");
    tk.must_exec("INSERT INTO runaway_write SELECT i+1, v FROM runaway_write");
    tk.must_exec("UPDATE runaway_write SET v=REPEAT('c', 60000) WHERE i=3");
    tk.must_exec("DELETE FROM runaway_write WHERE i=2");
    tk.must_exec("SET RESOURCE GROUP default");
    tk.must_query("SELECT i, LEFT(v,1) FROM runaway_write").check(["3 c"]);
    tk.must_exec("DROP RESOURCE GROUP runaway_switch_rg");
    tk.must_exec("CREATE RESOURCE GROUP runaway_temp_rg RU_PER_SEC=10000 QUERY_LIMIT=(EXEC_ELAPSED='5ms' ACTION=KILL)");
    tk.must_exec("CREATE TEMPORARY TABLE runaway_local (i INT)");
    tk.must_exec("INSERT INTO runaway_local VALUES (7)");
    tk.must_exec("SET RESOURCE GROUP runaway_temp_rg");
    tk.must_get_err_code("INSERT INTO runaway_local VALUES (SLEEP(0.05))", RUNAWAY);
    tk.must_exec("SET RESOURCE GROUP default");
    tk.must_query("SELECT i FROM runaway_local ORDER BY i").check(["7"]);
}
