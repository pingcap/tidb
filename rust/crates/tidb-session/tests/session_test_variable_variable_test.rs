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

//! Go `pkg/session/test/variable/variable_test.go`, on the mock store
//! through the session, as Go's testkit runs it.

use crate::support::testkit::*;

/// Go `TestLastQueryInfo`: `mockRUConsumption` records the statement's
/// original SQL length as its RU consumption.
#[test]
fn test_last_query_info() {
    let _ru = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/mockRUConsumption",
        "return()",
    );
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t(a int, b int, index idx(a))");
    tk.must_exec("prepare stmt1 from 'select * from t'");
    tk.must_exec("execute stmt1");
    check_match(&mut tk, r#""ru_consumption":15"#);
    tk.must_exec("select a from t where a = 1");
    check_match(&mut tk, r#""ru_consumption":27"#);
    check_match(&mut tk, r#""ru_consumption":30"#);
}

fn check_match(tk: &mut TestKit, expected: &str) {
    let result = tk.must_query("select @@tidb_last_query_info;");
    let info = result.rows()[0][0].clone();
    assert!(info.contains(expected), "{info} has no {expected}");
}

/// Go `TestCoprocessorOOMAction`'s two tables: `t5` (non keep-order) and
/// `t6` (keep-order, with an index), each split into 10 regions and holding
/// `0..10`.
fn setup_coprocessor_oom_tables(tk: &mut TestKit) -> Vec<String> {
    tk.must_exec("use testoom");
    tk.must_exec("set @@tidb_wait_split_region_finish=1");
    // create table for non keep-order case
    tk.must_exec("drop table if exists t5");
    tk.must_exec("create table t5(id int)");
    tk.must_query("split table t5 between (0) and (10000) regions 10")
        .check(["9 1"]);
    // create table for keep-order case
    tk.must_exec("drop table if exists t6");
    tk.must_exec("create table t6(id int, index(id))");
    tk.must_query("split table t6 between (0) and (10000) regions 10")
        .check(["10 1"]);
    tk.must_query("split table t6 INDEX id between (0) and (10000) regions 10;")
        .check(["10 1"]);
    let count = 10;
    for i in 0..count {
        tk.must_exec(&format!("insert into t5 (id) values ({i})"));
        tk.must_exec(&format!("insert into t6 (id) values ({i})"));
    }
    (0..count).map(|i| i.to_string()).collect()
}

/// Go `exeerrors.ErrMemoryExceedForQuery`.
const ERR_MEMORY_EXCEED_FOR_QUERY: u16 = 8175;

/// Go `TestCoprocessorOOMAction`: with `tidb_enable_rate_limit_action` the
/// coprocessor's rate-limit action answers a quota of under five responses
/// by holding send tokens back, and the query completes past its quota;
/// without it (session or global) the CANCEL action kills the query.
#[test]
fn test_coprocessor_oom_action() {
    // Assert Coprocessor OOMAction
    let mut tk = TestKit::new();
    tk.must_exec("set @@tidb_enable_rate_limit_action=true");
    tk.must_exec("create database testoom");
    let expect = setup_coprocessor_oom_tables(&mut tk);
    let testcases = [
        ("keep Order", "select id from t6 order by id"),
        ("non keep Order", "select id from t5"),
    ];

    let _distsql = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/distsql/testRateLimitActionMockConsumeAndAssert",
        "return(true)",
    );
    let _copr = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/store/copr/testRateLimitActionMockConsumeAndAssert",
        "return(true)",
    );
    let mock = tidb_copr::cop_paging::MOCK_RESPONSE_SIZE_FOR_TEST;

    let enable_oom = |tk: &mut TestKit, name: &str, sql: &str| {
        // larger than 4 copResponse, smaller than 5 copResponse
        let quota = 5 * mock - 100;
        tk.must_exec("SET GLOBAL tidb_mem_oom_action='CANCEL'");
        tk.must_exec("use testoom");
        tk.must_exec("set @@tidb_enable_rate_limit_action=1");
        tk.must_exec("set @@tidb_distsql_scan_concurrency = 10");
        tk.must_exec(&format!("set @@tidb_mem_quota_query={quota};"));
        tk.must_query(sql).sort().check(&expect);
        // assert oom action worked by max consumed > memory quota
        let (memory, _) = tk
            .session()
            .stmt_ctx_trackers()
            .expect("the statement's trackers");
        assert!(
            memory.max_consumed() > quota,
            "{name}: {} <= {quota}",
            memory.max_consumed()
        );
        tk.must_exec("SET GLOBAL tidb_mem_oom_action = DEFAULT");
    };
    let disable_oom = |tk: &mut TestKit, name: &str, sql: &str| {
        let quota = 5 * mock - 100;
        tk.must_exec("SET GLOBAL tidb_mem_oom_action='CANCEL'");
        tk.must_exec("use testoom");
        tk.must_exec("set @@tidb_enable_rate_limit_action=0");
        tk.must_exec("set @@tidb_distsql_scan_concurrency = 10");
        tk.must_exec(&format!("set @@tidb_mem_quota_query={quota};"));
        let error = tk.exec_to_err(sql).unwrap_or_else(|| {
            let (memory, _) = tk.session().stmt_ctx_trackers().expect("trackers");
            panic!(
                "{name}: the query must exceed its quota: max {} limit {} quota {quota}",
                memory.max_consumed(),
                memory.get_bytes_limit()
            )
        });
        assert_eq!(error.code, ERR_MEMORY_EXCEED_FOR_QUERY, "{name}: {error:?}");
        tk.must_exec("SET GLOBAL tidb_mem_oom_action = DEFAULT");
    };

    {
        let _wait = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/store/copr/testRateLimitActionMockWaitMax",
            "return(true)",
        );
        // assert oom action and switch
        for (name, sql) in testcases {
            let mut se = tk.new_tk();
            enable_oom(&mut se, name, sql);
            se.must_exec("set @@tidb_enable_rate_limit_action = 0");
            disable_oom(&mut se, name, sql);
            se.must_exec("set @@tidb_enable_rate_limit_action = 1");
            enable_oom(&mut se, name, sql);
        }
        let mut globaltk = tk.new_tk();
        globaltk.must_exec("use testoom");
        globaltk.must_exec("set global tidb_enable_rate_limit_action= 0");
        for (name, sql) in testcases {
            let mut se = tk.new_tk();
            disable_oom(&mut se, name, sql);
        }
        globaltk.must_exec("set global tidb_enable_rate_limit_action= 1");
        for (name, sql) in testcases {
            let mut se = tk.new_tk();
            enable_oom(&mut se, name, sql);
        }
    }

    // assert oom fallback
    for (name, sql) in testcases {
        let mut se = tk.new_tk();
        se.must_exec("use testoom");
        se.must_exec("set tidb_distsql_scan_concurrency = 1");
        se.must_exec("set @@tidb_mem_quota_query=1;");
        se.must_exec("SET GLOBAL tidb_mem_oom_action='CANCEL'");
        let error = se.exec_to_err(sql).unwrap_or_else(|| {
            let (memory, _) = se.session().stmt_ctx_trackers().expect("trackers");
            panic!(
                "{name}: the query must exceed its quota: max {} limit {}",
                memory.max_consumed(),
                memory.get_bytes_limit()
            )
        });
        assert_eq!(error.code, ERR_MEMORY_EXCEED_FOR_QUERY, "{name}: {error:?}");
        se.must_exec("SET GLOBAL tidb_mem_oom_action = DEFAULT");
    }
}
