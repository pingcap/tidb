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

//! Go `pkg/executor/executor_failpoint_test.go` (`TestIssue21441`, `TestShuffleExit`,
//! `TestHandleForeignKeyCascadePanic`, `TestBuildProjectionForIndexJoinPanic`,
//! `TestPointGetRepeatableRead`, `TestBatchPointGetRepeatableRead`, `TestTSOFail`), on the
//! mock store through the session, as Go's testkit runs it.

use crate::support::testkit::*;

/// Go `TestIssue21441`: no more children are in flight than the union's
/// concurrency. Go enables the pre-move path `executor/union/issue21441`,
/// which no site reads; this enables the site's own path. Go's
/// `InitChunkSize = MaxChunkSize = 1` is the chunk-size failpoints here
/// (the variables' minimums are higher).
#[test]
fn test_issue21441() {
    let _issue = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/unionexec/issue21441",
        "return",
    );
    let _init_cap = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/internal/exec/initCap",
        "return(1)",
    );
    let _max_chunk_size = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/internal/exec/maxChunkSize",
        "return(1)",
    );
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t(a int)");
    tk.must_exec("insert into t values(1),(2),(3)");
    let sql = "select a from t union all select a from t union all select a from t union all select a from t \
               union all select a from t union all select a from t union all select a from t union all select a from t";
    let mut expected = Vec::new();
    for value in ["1", "2", "3"] {
        expected.extend(std::iter::repeat_n(value, 8));
    }
    tk.must_query(sql).sort().check(expected);
}

/// Go `TestShuffleExit`.
#[test]
fn test_shuffle_exit() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t1;");
    tk.must_exec("create table t1(i int, j int, k int);");
    tk.must_exec("insert into t1 VALUES (1,1,1),(2,2,2),(3,3,3),(4,4,4);");
    let _error = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/shuffleError",
        "return(true)",
    );
    let _split = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/shuffleExecFetchDataAndSplit",
        "return(true)",
    );
    let _run = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/shuffleWorkerRun",
        r#"panic("ShufflePanic")"#,
    );
    let err = tk
        .must_exec_to_err("SELECT SUM(i) OVER W FROM t1 WINDOW w AS (PARTITION BY j ORDER BY i) ORDER BY 1+SUM(i) OVER w;")
        .to_string();
    assert!(err.contains("ShuffleExec.Next error"), "{err}");
}

/// Go `TestHandleForeignKeyCascadePanic`.
#[test]
fn test_handle_foreign_key_cascade_panic() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t1, t2;");
    tk.must_exec("create table t1 (id int key, a int, index (a));");
    tk.must_exec("create table t2 (id int key, a int, index (a), constraint fk_1 foreign key (a) references t1(a));");
    tk.must_exec("alter table t2 drop foreign key fk_1;");
    tk.must_exec(
        "alter table t2 add constraint fk_1 foreign key (a) references t1(a) on delete set null;",
    );
    tk.must_exec("replace into t1 values (1, 1);");
    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/handleForeignKeyCascadeError",
        "return(true)",
    );
    let err = tk
        .must_exec_to_err("replace into t1 values (1, 2);")
        .to_string();
    assert!(err.contains("handleForeignKeyCascadeError"), "{err}");
}

/// Go `TestBuildProjectionForIndexJoinPanic`.
#[test]
fn test_build_projection_for_index_join_panic() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t1, t2;");
    tk.must_exec("create table t1(a int, b varchar(8));");
    tk.must_exec("insert into t1 values(1,'1');");
    tk.must_exec("create table t2(a int , b varchar(8) GENERATED ALWAYS AS (c) VIRTUAL, c varchar(8), PRIMARY KEY (a));");
    tk.must_exec("insert into t2(a) values(1);");
    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/buildProjectionForIndexJoinPanic",
        "return(true)",
    );
    let err = tk
        .must_exec_to_err("select /*+ tidb_inlj(t2) */ t2.b, t1.b from t1 join t2 ON t2.a=t1.a;")
        .to_string();
    assert!(err.contains("buildProjectionForIndexJoinPanic"), "{err}");
}

/// Go `TestPointGetRepeatableRead` / `TestBatchPointGetRepeatableRead`: a
/// point read paused between its index and row reads still returns the row
/// of its snapshot after another session updates it. Go's ctx channel is
/// step1's call.
fn point_get_repeatable_read(table: &str, create: &str, insert: &str, query: &str, update: &str) {
    let mut tk1 = TestKit::new();
    tk1.must_exec("use test");
    tk1.must_exec(create);
    tk1.must_exec(insert);
    let mut tk2 = tk1.new_tk();
    tk2.must_exec("use test");
    let step1 = format!("github.com/pingcap/tidb/pkg/executor/{table}RepeatableReadTest-step1");
    let step2 = format!("github.com/pingcap/tidb/pkg/executor/{table}RepeatableReadTest-step2");
    let (update_wait_tx, update_wait_ch) = std::sync::mpsc::sync_channel(1);
    let update_wait_tx = std::sync::Mutex::new(update_wait_tx);
    let step1_guard = tidb_failpoint::enable_call_for_test(&step1, move |_| {
        let _ = update_wait_tx.lock().unwrap().try_send(());
    });
    let step2_guard = tidb_failpoint::enable_for_test(&step2, "pause");
    std::thread::scope(|scope| {
        scope.spawn(move || {
            tk1.must_query(query).check(["1"]);
        });
        // Wait `POINT GET` first time `get`.
        update_wait_ch
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("the point read reaches step1");
        drop(step1_guard);
        tk2.must_exec(update);
        drop(step2_guard);
    });
}

/// Go `TestPointGetRepeatableRead`.
#[test]
fn test_point_get_repeatable_read() {
    point_get_repeatable_read(
        "pointGet",
        "create table point_get (a int, b int, c int,\n\t\t\tprimary key k_a(a),\n\t\t\tunique key k_b(b))",
        "insert into point_get values (1, 1, 1)",
        "select c from point_get where b = 1",
        "update point_get set b = 2, c = 2 where a = 1",
    );
}

/// Go `TestBatchPointGetRepeatableRead`.
#[test]
fn test_batch_point_get_repeatable_read() {
    point_get_repeatable_read(
        "batchPointGet",
        "create table batch_point_get (a int, b int, c int, unique key k_b(a, b, c))",
        "insert into batch_point_get values (1, 1, 1), (2, 3, 4), (3, 4, 5)",
        "select c from batch_point_get where (a, b, c) in ((1, 1, 1))",
        "update batch_point_get set b = 2, c = 2 where a = 1",
    );
}

/// Go `TestTSOFail`: a statement whose start timestamp cannot be fetched
/// fails.
#[test]
fn test_tso_fail() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t(a int)");
    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/session/mockGetTSFail",
        "return",
    );
    let err = tk.must_exec_to_err("select * from t").to_string();
    assert!(err.contains("mock get timestamp fail"), "{err}");
}

/// Go `TestTiKVClientReadTimeout`: under a 1ms `tikv_client_read_timeout`
/// unistore answers "Deadline is exceeded" (`unistoreRPCDeadlineExceeded`),
/// and each read retries once without the timeout.
#[test]
fn test_tikv_client_read_timeout() {
    // Go's test sets `tidb_replica_read='closest-replicas'`, which the NextGen
    // kernel refuses (Go `sysvar.go` `ErrNotSupportedInNextGen`): classic only.
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int primary key, b int)");
    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/store/mockstore/unistore/unistoreRPCDeadlineExceeded",
        "return(true)",
    );

    let wait_until_read_ts_safe = |tk: &mut TestKit, read_time: &str| {
        let unix_time: f64 = tk
            .must_query(&format!("select unix_timestamp({read_time})"))
            .rows()[0][0]
            .parse()
            .unwrap();
        let expected_physical = (unix_time * 1000.0) as i64 + 1;
        let expected_ts = tikv_client::oracle::compose_ts(expected_physical, 0);
        loop {
            tk.must_exec("begin");
            let current_ts: u64 = tk.must_query("select @@tidb_current_ts").rows()[0][0]
                .parse()
                .unwrap();
            tk.must_exec("rollback");
            if current_ts >= expected_ts {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    };
    let explain_row = |tk: &mut TestKit, sql: &str, len: usize| {
        let result = tk.must_query(sql);
        let rows = result.rows();
        assert_eq!(rows.len(), len, "{sql}");
        rows[0].join(" ")
    };
    let check_point = |explain: String| {
        assert!(
            explain.contains("Point_Get") && explain.contains(" Get:{num_rpc:2, total_time:"),
            "{explain}"
        );
    };
    let check_batch_point = |explain: String| {
        assert!(
            explain.contains("Batch_Point_Get")
                && explain.contains(" BatchGet:{num_rpc:2, total_time:"),
            "{explain}"
        );
    };
    let check_cop = |explain: String| {
        assert!(
            explain.contains("TableReader")
                && explain.contains("cop_task: {num: 1, ")
                && explain.contains("num_rpc:2"),
            "{explain}"
        );
    };

    // point_get, batch_point_get and cop requests.
    check_point(explain_row(
        &mut tk,
        "explain analyze select /*+ set_var(tikv_client_read_timeout=1) */ * from t where a = 1",
        1,
    ));
    check_batch_point(explain_row(&mut tk, "explain analyze select /*+ set_var(tikv_client_read_timeout=1) */ * from t where a in (1,2)", 1));
    check_cop(explain_row(
        &mut tk,
        "explain analyze select /*+ set_var(tikv_client_read_timeout=1) */ * from t where b > 1",
        3,
    ));

    // Stale read.
    tk.must_exec("set @a=now(6);");
    wait_until_read_ts_safe(&mut tk, "@a");
    tk.must_exec("set @@tidb_replica_read='closest-replicas';");
    check_cop(explain_row(&mut tk, "explain analyze select /*+ set_var(tikv_client_read_timeout=1) */ * from t as of timestamp(@a) where b > 1", 3));

    // The tikv_client_read_timeout session variable.
    tk.must_exec("set @@tikv_client_read_timeout=1;");
    check_point(explain_row(
        &mut tk,
        "explain analyze select * from t where a = 1",
        1,
    ));
    check_batch_point(explain_row(
        &mut tk,
        "explain analyze select * from t where a in (1,2)",
        1,
    ));
    check_cop(explain_row(
        &mut tk,
        "explain analyze select * from t where b > 1",
        3,
    ));

    // Stale read.
    tk.must_exec("set @a=now(6);");
    wait_until_read_ts_safe(&mut tk, "@a");
    tk.must_exec("set @@tidb_replica_read='closest-replicas';");
    check_cop(explain_row(
        &mut tk,
        "explain analyze select * from t as of timestamp(@a) where b > 1",
        3,
    ));
}

/// Go `TestCoprocessorOOMTicase`: `ticase-4169` charges the request's
/// tracker twice past the quota as each coprocessor worker ends, under the
/// LOG action; the query still answers every row and the tracker saw more
/// than the quota. (Go keeps its `ticase-4170`/`4171` cases commented out.)
#[test]
fn test_coprocessor_oom_ticase() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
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
    tk.must_exec("SET GLOBAL tidb_mem_oom_action='LOG'");
    let testcases = [
        ("keep Order", "select id from t6 order by id"),
        ("non keep Order", "select id from t5"),
    ];
    let expect: Vec<String> = (0..count).map(|i| i.to_string()).collect();
    let mock = tidb_copr::cop_paging::MOCK_RESPONSE_SIZE_FOR_TEST;
    let f = |tk: &TestKit| {
        for (name, sql) in testcases {
            // larger than one copResponse, smaller than 2 copResponse
            let quota = 2 * mock - 100;
            let mut se = tk.new_tk();
            se.must_exec("use test");
            se.must_exec(&format!("set @@tidb_mem_quota_query={quota};"));
            se.must_query(sql).sort().check(&expect);
            // assert oom action worked by max consumed > memory quota
            let (memory, _) = se
                .session()
                .stmt_ctx_trackers()
                .expect("the statement's trackers");
            assert!(
                memory.max_consumed() > quota,
                "{name}: {} <= {quota}",
                memory.max_consumed()
            );
        }
    };

    // ticase-4169, trigger oom action twice after workers consuming all the data
    {
        let _fp = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/store/copr/ticase-4169",
            "return(true)",
        );
        f(&tk);
    }
    tk.must_exec("SET GLOBAL tidb_mem_oom_action = DEFAULT");
}
