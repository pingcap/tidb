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

//! Every read of a statement reaches the statement's own counters: Top SQL's
//! count of its executions on the stores (Go `setOptionForTopSQL`, which
//! binds `KvExecCounter.RPCInterceptor` to the point executors' snapshot)
//! and the read RPCs that EXPLAIN ANALYZE reports
//! (`kv.CollectRuntimeStats`).

use super::sql_kit::*;
use super::*;

/// How often the stores executed the statement `sql`, as Top SQL counts it.
fn kv_executions(tk: &mut Session, sql: &str) -> u64 {
    tidb_topsql_state::enable_top_sql();
    tk.statement_stats.take();
    q(tk, sql);
    tidb_topsql_state::disable_top_sql();
    tk.statement_stats.take().iter().flat_map(|(_, item)| item.kv_stats_item.kv_exec_count.values()).sum()
}

#[test]
fn top_sql_counts_the_store_executions_of_every_read() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2274);
    exec_all(
        &mut tk,
        &[
            "create table test.t (id int primary key, a int, b int, unique key (a))",
            "insert into test.t values (1, 1, 1), (2, 2, 2)",
            "create resource group rg1 ru_per_sec = 1000000",
        ],
    );
    for group in ["default", "rg1"] {
        exec_all(&mut tk, &[&format!("set resource group {group}")]);
        for sql in [
            "select * from test.t where id = 1",
            "select * from test.t where a = 1",
            "select * from test.t where id in (1, 2)",
            "select * from test.t where b = 1",
        ] {
            assert_eq!(kv_executions(&mut tk, sql), 1, "{group}: {sql}");
            exec_all(&mut tk, &["begin"]);
            assert_eq!(kv_executions(&mut tk, sql), 1, "{group}, in a transaction: {sql}");
            exec_all(&mut tk, &["commit"]);
        }
    }
}

#[test]
fn explain_analyze_reports_the_read_rpcs_at_any_timestamp() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2275);
    let mut peer = session(&stack, 2276);
    exec_all(
        &mut tk,
        &["create table test.t (id int primary key, v int)", "insert into test.t values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7)"],
    );
    let check = |tk: &mut Session, reads: &str, single: i32| {
        for (sql, rpc) in [
            (format!("select * from test.t where id = {single}"), "Get:{num_rpc:1"),
            (format!("select * from test.t where id in ({}, {})", single + 1, single + 2), "BatchGet:{num_rpc:1"),
        ] {
            let plan = q(tk, &format!("explain analyze {sql}"));
            assert!(plan[0].iter().any(|cell| cell.contains(rpc)), "{reads}: {sql}: {plan:?}");
        }
    };
    check(&mut tk, "autocommit", 1);
    for isolation in ["repeatable read", "read committed"] {
        exec_all(&mut tk, &[&format!("set session transaction isolation level {isolation}"), "begin pessimistic"]);
        // The second statement of a read committed transaction reads at a
        // timestamp newer than the transaction's start.
        // Each reads rows of its own: a snapshot answers a row again from its
        // cache, without an RPC.
        for single in [1, 4] {
            exec_all(&mut peer, &["update test.t set v = v + 1 where id = 7"]);
            check(&mut tk, isolation, single);
        }
        exec_all(&mut tk, &["commit"]);
    }
}

/// Go `ValidateSnapshotReadTS` compares a stale read's timestamp with the
/// last one the node has seen, so a stale read asks PD for none.
#[test]
fn a_stale_read_asks_pd_for_no_timestamp() {
    const READS: u64 = 40;
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2277);
    exec_all(&mut tk, &["create table test.t (id int primary key, v int)", "insert into test.t values (1, 1)"]);
    exec_all(&mut tk, &["begin"]);
    let ts = q(&mut tk, "select @@tidb_current_ts")[0][0].clone();
    exec_all(&mut tk, &["rollback", "update test.t set v = 2"]);
    let oracle = super::super::test_oracle::install(stack.opener.store());
    for sql in [
        format!("select v from test.t as of timestamp {ts} where id = 1"),
        format!("select v from test.t as of timestamp {ts} where v > 0"),
    ] {
        let before = oracle.requests.load(Ordering::Acquire);
        for _ in 0..READS {
            assert_eq!(q(&mut tk, &sql), [["1"]]);
        }
        let asked = oracle.requests.load(Ordering::Acquire) - before;
        // The node's own background work asks for a few.
        assert!(asked < READS / 2, "{sql}: {asked} timestamps for {READS} reads");
    }
    let failure = error(&mut tk, "select v from test.t as of timestamp now() + interval 1 day");
    assert!(failure.message.contains("cannot set read timestamp to a future time"), "{}", failure.message);
    // A refused stale transaction leaves none behind.
    let failure = error(&mut tk, "start transaction read only as of timestamp now() + interval 1 day");
    assert!(failure.message.contains("cannot set read timestamp to a future time"), "{}", failure.message);
    assert!(!tk.in_transaction());
    exec_all(&mut tk, &["update test.t set v = 3", "rollback"]);
    assert_eq!(q(&mut tk, "select v from test.t"), [["3"]]);
}
