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

//! Go `pkg/session/test/meta/session_test.go`, and the statistics deltas and
//! transaction states a session records beside it.

use crate::support::testkit::*;
use tidb_metrics::session::TXN_STATE_ENTERING_COUNT;
use tidb_metrics::ttl::TTL_INSERT_ROWS_COUNT;

/// Go `TestRecordTTLRows`. Go drops nothing on ROLLBACK: the rows of the
/// rolled-back transaction count.
#[test]
fn test_record_ttl_rows() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(created_at datetime) TTL = created_at + INTERVAL 1 DAY");
    // simple insert should be recorded
    tk.must_exec("insert into t values (NOW())");
    assert_eq!(TTL_INSERT_ROWS_COUNT.get(), 1.0);

    // insert in a explicit transaction should be recorded
    tk.must_exec("begin");
    tk.must_exec("insert into t values (NOW())");
    tk.must_exec("commit");
    assert_eq!(TTL_INSERT_ROWS_COUNT.get(), 2.0);

    // insert multiple rows should be the same
    tk.must_exec("begin");
    tk.must_exec("insert into t values (NOW())");
    tk.must_exec("insert into t values (NOW())");
    tk.must_exec("commit");
    assert_eq!(TTL_INSERT_ROWS_COUNT.get(), 4.0);

    // rollback will remove all recorded TTL rows
    tk.must_exec("begin");
    tk.must_exec("insert into t values (NOW())");
    tk.must_exec("insert into t values (NOW())");
    tk.must_exec("rollback");
    assert_eq!(TTL_INSERT_ROWS_COUNT.get(), 6.0);

    // savepoint will save the recorded TTL rows
    tk.must_exec("begin");
    tk.must_exec("insert into t values (NOW())");
    tk.must_exec("savepoint insert1");
    tk.must_exec("insert into t values (NOW())");
    tk.must_exec("rollback to insert1");
    tk.must_exec("commit");
    assert_eq!(TTL_INSERT_ROWS_COUNT.get(), 7.0);
}

/// Go `txninfo.TxnStatusEnteringCounter`, with the numbers a Go server's
/// `/metrics` moves by.
#[test]
fn a_transaction_counts_the_states_it_enters() {
    let mut tk = TestKit::new();
    // A bootstrapped table: a DDL job's own transactions would count too.
    // The first write loads what the statements below would otherwise load
    // through SQL.
    tk.must_exec("use mysql");
    tk.must_exec("insert into tidb values ('t0', '', '')");
    let entered = || {
        ["idle", "executing_sql", "acquiring_lock", "committing", "rolling_back"]
            .map(|state| TXN_STATE_ENTERING_COUNT.with_label_values(&[state]).get() as u64)
    };
    // The counters are the process's: a background session's transaction adds
    // to them now and then, so each statement's own count is its smallest.
    let mut counted = [[u64::MAX; 5]; 6];
    for round in 0..5 {
        for (sql, counted) in [
            "begin".to_owned(),
            format!("insert into tidb values ('t1-{round}', '', '')"),
            "commit".to_owned(),
            "begin".to_owned(),
            format!("insert into tidb values ('t2-{round}', '', '')"),
            "rollback".to_owned(),
        ]
        .iter()
        .zip(&mut counted)
        {
            let before = entered();
            tk.must_exec(sql);
            let now = entered();
            *counted = std::array::from_fn(|state| counted[state].min(now[state] - before[state]));
        }
    }
    let (begin, insert) = ([1, 1, 0, 0, 0], [1, 2, 1, 0, 0]);
    assert_eq!(counted, [begin, insert, [0, 1, 0, 1, 0], begin, insert, [0, 1, 0, 0, 1]]);
}

/// Go `recordOnTransactionExecution`, `recordAbortTxnDuration` and
/// `ResourceGroupQueryTotalCounter`, with the numbers a Go server's
/// `/metrics` moves by. An autocommit statement's transaction counts, a read's
/// included; a statement that fails to compile counts nowhere.
#[test]
fn each_statement_moves_the_transaction_metrics_as_go_does() {
    use tidb_metrics::session::{RESOURCE_GROUP_QUERY_TOTAL, STATEMENT_PER_TRANSACTION, TRANSACTION_DURATION};
    // NextGen commits an autocommit write pessimistically by default.
    let _optimistic = tidb_session::testkit::update_global_config(|config| config.pessimistic_txn.pessimistic_auto_commit.0 = false);
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table mt (a int primary key, b int)");
    // Go counts every session's queries, the background ones' too: this
    // session has a group of its own.
    tk.must_exec("create resource group rg_mt ru_per_sec = 100000");
    tk.must_exec("set resource group rg_mt");
    // Load what the statements below would otherwise load through SQL.
    tk.must_exec("insert into mt values (1, 1)");
    tk.must_query("select * from mt").check(["1 1"]);
    let read = |mode: &str| {
        let duration = |kind: &str| TRANSACTION_DURATION.with_label_values(&[mode, kind, "general"]).get_sample_count();
        let statements = |kind: &str| {
            let series = STATEMENT_PER_TRANSACTION.with_label_values(&[mode, kind, "general"]);
            (series.get_sample_count(), series.get_sample_sum() as u64)
        };
        [
            duration("commit"),
            duration("abort"),
            duration("rollback"),
            statements("ok").0,
            statements("ok").1,
            statements("error").0,
            statements("error").1,
        ]
    };
    let queries = || RESOURCE_GROUP_QUERY_TOTAL.with_label_values(&["rg_mt", "rg_mt"]).get() as u64;
    let none = [0; 7];
    let one_commit = [1, 0, 0, 1, 1, 0, 0];
    for (sql, optimistic, pessimistic, counted) in [
        ("insert into mt values (2, 2)", one_commit, none, 1),
        ("select * from mt", one_commit, none, 1),
        ("select * from mt where a = 1", one_commit, none, 1),
        ("select 1", none, none, 1),
        ("update mt set b = 5 where a = 77", one_commit, none, 1),
        // The autocommit commit finds the duplicate.
        ("insert into mt values (1, 1)", [0, 1, 0, 0, 0, 1, 1], none, 1),
        ("select nope from mt", none, none, 0),
        ("select * from nope", none, none, 0),
        ("begin", none, none, 1),
        ("insert into mt values (3, 3)", none, none, 1),
        ("commit", none, [1, 0, 0, 1, 3, 0, 0], 1),
        ("begin", none, none, 1),
        ("rollback", none, [0, 0, 1, 0, 0, 0, 0], 1),
        ("begin", none, none, 1),
        ("insert into mt values (4, 4)", none, none, 1),
        ("rollback", none, [0, 0, 1, 0, 0, 0, 0], 1),
        ("begin optimistic", none, none, 1),
        ("insert into mt values (1, 1)", none, none, 1),
        ("commit", [0, 1, 0, 0, 0, 1, 3], none, 1),
    ] {
        let before = (read("optimistic"), read("pessimistic"), queries());
        if sql.starts_with("select") && counted == 1 {
            tk.must_query(sql);
        } else {
            let _ = tk.exec_to_err(sql);
        }
        let since = |now: [u64; 7], before: [u64; 7]| std::array::from_fn::<u64, 7, _>(|i| now[i] - before[i]);
        assert_eq!(since(read("optimistic"), before.0), optimistic, "optimistic, {sql}");
        assert_eq!(since(read("pessimistic"), before.1), pessimistic, "pessimistic, {sql}");
        assert_eq!(queries() - before.2, counted, "queries of the resource group, {sql}");
    }
}
