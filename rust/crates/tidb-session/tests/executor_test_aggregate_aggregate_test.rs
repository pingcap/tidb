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

//! Go `pkg/executor/test/aggregate/aggregate_test.go` (`TestAggInDisk`, `TestParallelStreamAggGroupConcat`, `TestIssue20658`, `TestParallelHashAgg`, `TestIssue50849`, `TestStreamAggPendingMemDeltaBatching`, `TestRandomPanicConsume`), on the mock store through the session, as Go's testkit
//! runs them.

use crate::support::testkit::*;

/// Go `TestAggInDisk`.
#[test]
fn test_agg_in_disk() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set tidb_hashagg_final_concurrency = 1;");
    tk.must_exec("set tidb_hashagg_partial_concurrency = 1;");
    tk.must_exec("set tidb_mem_quota_query = 4194304");
    tk.must_exec("drop table if exists t1");
    tk.must_exec("create table t(a int)");
    let mut sql = "insert into t values (0)".to_owned();
    for i in 1..=200 {
        sql += &format!(",({i})");
    }
    sql += ";";
    tk.must_exec(&sql);
    let rows = tk.must_query(
        "desc analyze select /*+ HASH_AGG() */ avg(t1.a) from t t1 join t t2 group by t1.a, t2.a;",
    );
    for row in rows {
        let line = go_v(&row);
        let disk = row[row.len() - 1].clone();
        if line.contains("HashAgg") {
            assert!(!disk.contains("0 Bytes"), "{line}");
            assert!(
                disk.contains("MB") || disk.contains("KB") || disk.contains("Bytes"),
                "{line}"
            );
        }
    }
    // Add code cover
    // Test spill chunk. Add a line to avoid tmp spill chunk is always full.
    tk.must_exec("insert into t values(0)");
    tk.must_query("select sum(tt.b) from ( select /*+ HASH_AGG() */ avg(t1.a) as b from t t1 join t t2 group by t1.a, t2.a) as tt")
        .check(["4040100.0000"]);
    tk.must_query("select sum_int(tt.b) from ( select /*+ HASH_AGG() */ sum_int(t1.a) as b from t t1 join t t2 group by t1.a, t2.a) as tt")
        .check(["4060200"]);
    tk.must_query("select sum(tt.b), sum_int(tt.b) from ( select /*+ HASH_AGG() */ sum_int(t1.a) as b from t t1 join t t2 group by t1.a, t2.a) as tt")
        .check(["4060200 4060200"]);
    // Test no groupby and no data.
    tk.must_exec("drop table t;");
    tk.must_exec("create table t(c int, c1 int);");
    tk.must_query("select /*+ HASH_AGG() */ count(c) from t;")
        .check(["0"]);
    tk.must_query("select /*+ HASH_AGG() */ count(c) from t group by c1;")
        .check_empty();
}

/// Go `reconstructParallelGroupConcatResult`.
fn reconstruct_parallel_group_concat_result(rows: TkResult) -> Vec<String> {
    let mut data = Vec::with_capacity(rows.len());
    for row in rows {
        // Go's `row[0].(string)` skips a NULL group.
        if row[0] != "<nil>" {
            let mut tokens: Vec<&str> = row[0].split(',').collect();
            tokens.sort();
            data.push(tokens.join(","));
        }
    }
    data.sort();
    data
}

/// Go `TestParallelStreamAggGroupConcat`.
#[test]
fn test_parallel_stream_agg_group_concat() {
    let mut tk = TestKit::new();
    tk.must_exec("use test;");
    tk.must_exec("drop table if exists t;");
    tk.must_exec("CREATE TABLE t(a bigint, b bigint);");
    tk.must_exec("set tidb_init_chunk_size=1;");
    tk.must_exec("set tidb_max_chunk_size=32;");
    let mut insert_sql = String::new();
    for i in 0..1000 {
        if i == 0 {
            insert_sql += &format!("({}, {})", rand_intn(100), rand_intn(100));
        } else {
            insert_sql += &format!(",({}, {})", rand_intn(100), rand_intn(100));
        }
    }
    tk.must_exec(&format!("insert into t values {insert_sql};"));
    let sql = "select /*+ stream_agg() */ group_concat(a, b) from t group by b;";
    let mut expected = Vec::new();
    for con in [1, 2, 4, 8] {
        tk.must_exec(&format!("set @@tidb_streamagg_concurrency={con}"));
        if con == 1 {
            expected = reconstruct_parallel_group_concat_result(tk.must_query(sql));
        } else {
            let er = tk.must_query(&format!("explain format = 'brief' {sql}"));
            let ok = er.rows().iter().any(|l| go_v(l).contains("Shuffle"));
            assert!(ok);
            let obtained = reconstruct_parallel_group_concat_result(tk.must_query(sql));
            assert_eq!(expected.len(), obtained.len());
            for i in 0..obtained.len() {
                assert_eq!(expected[i], obtained[i]);
            }
        }
    }
}

/// Go `TestIssue20658`.
#[test]
fn test_issue20658() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    let agg_funcs = [
        "count(a)",
        "sum(a)",
        "avg(a)",
        "max(a)",
        "min(a)",
        "bit_or(a)",
        "bit_xor(a)",
        "bit_and(a)",
        "var_pop(a)",
        "var_samp(a)",
        "stddev_pop(a)",
        "stddev_samp(a)",
        "approx_count_distinct(a)",
        "approx_percentile(a, 7)",
    ];
    let sqls: Vec<String> = agg_funcs
        .iter()
        .map(|af| format!("select /*+ stream_agg() */ {af} from t group by b;"))
        .collect();
    tk.must_exec("drop table if exists t;");
    tk.must_exec("CREATE TABLE t(a bigint, b bigint);");
    tk.must_exec("set tidb_init_chunk_size=1;");
    tk.must_exec("set tidb_max_chunk_size=32;");
    let mut insert_sql = String::new();
    for i in 0..1000 {
        insert_sql += &format!("({},{})", rand_intn(10), rand_intn(10));
        if i < 1000 - 1 {
            insert_sql += ",";
        }
    }
    tk.must_exec(&format!("insert into t values {insert_sql};"));
    let must_parse_and_sort = |rows: TkResult, cmt: &str| -> Vec<f64> {
        let mut ret: Vec<f64> = rows
            .rows()
            .iter()
            .map(|row| {
                if row[0] == "<nil>" {
                    0.0
                } else {
                    row[0]
                        .parse::<f64>()
                        .unwrap_or_else(|error| panic!("{cmt}: {error}"))
                }
            })
            .collect();
        ret.sort_by(f64::total_cmp);
        ret
    };
    for sql in &sqls {
        tk.must_exec("set @@tidb_streamagg_concurrency = 1;");
        let expected = must_parse_and_sort(tk.must_query(sql), &format!("sql: {sql}"));
        for con in [2, 4, 8] {
            let comment = format!("sql: {sql}; concurrency: {con}");
            tk.must_exec(&format!("set @@tidb_streamagg_concurrency={con};"));
            let er = tk.must_query(&format!("explain format = 'brief' {sql}"));
            let ok = er.rows().iter().any(|l| go_v(l).contains("Shuffle"));
            assert!(ok, "{comment}");
            let rows = must_parse_and_sort(tk.must_query(sql), &comment);
            assert_eq!(expected.len(), rows.len(), "{comment}");
            for i in 0..rows.len() {
                assert!((rows[i] - expected[i]).abs() < 1e-3, "{comment}");
            }
        }
    }
}

/// Go `checkResults`: every `(key, value)` row matches `expected_res`.
fn check_results(
    actual_res: &TkResult,
    expected_res: &std::collections::HashMap<&str, &str>,
) -> bool {
    if actual_res.len() != expected_res.len() {
        return false;
    }
    actual_res.rows().iter().all(|row| {
        row.len() == 2
            && expected_res
                .get(row[0].as_str())
                .is_some_and(|expect| *expect == row[1])
    })
}

/// Go `genListPartition`: `(begin, ..., end-1)`.
fn gen_list_partition(begin: i64, end: i64) -> String {
    let mut buf = "(".to_owned();
    for i in begin..end - 1 {
        buf += &format!("{i}, ");
    }
    buf += &format!("{})", end - 1);
    buf
}

/// Go `TestParallelHashAgg`.
#[test]
fn test_parallel_hash_agg() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists test.parallel_hash_agg;");
    tk.must_exec("create table test.parallel_hash_agg(k varchar(30), v int);");
    for _ in 0..20 {
        tk.must_exec("insert into test.parallel_hash_agg (k, v) values ('aa', 1), ('AA', 1), ('aA', 1), ('Aa', 1), ('bb', 1), ('BB', 1), ('bB', 1), ('Bb', 1), ('cc', 1), ('CC', 1), ('cC', 1), ('Cc', 1), ('dd', 1), ('DD', 1), ('dD', 1), ('Dd', 1), ('ee', 1), ('EE', 1), ('eE', 1), ('Ee', 1);");
    }
    tk.must_exec("set @@tidb_max_chunk_size=32;");
    let expected_result: std::collections::HashMap<&str, &str> = [
        "dd", "AA", "cc", "eE", "bb", "Cc", "EE", "Aa", "ee", "Bb", "dD", "aa", "cC", "DD", "BB",
        "Dd", "CC", "bB", "aA", "Ee",
    ]
    .into_iter()
    .map(|k| (k, "20"))
    .collect();
    let res = tk.must_query("select k, sum(v) from parallel_hash_agg group by k;");
    assert!(check_results(&res, &expected_result), "{:?}", res.rows());
    tk.must_exec("create database list_partition_agg");
    tk.must_exec("use list_partition_agg");
    tk.must_exec("drop table if exists tlist");
    tk.must_exec(&format!(
        "create table tlist (a int, b int) partition by list(a) ( partition p0 values in {}, partition p1 values in {}, partition p2 values in {}, partition p3 values in {}, partition p4 values in {})",
        gen_list_partition(0, 20),
        gen_list_partition(20, 40),
        gen_list_partition(40, 60),
        gen_list_partition(60, 80),
        gen_list_partition(80, 100),
    ));
    tk.must_exec("create table tnormal (a int, b int)");
    let mut vals = String::new();
    for _ in 0..100 {
        if !vals.is_empty() {
            vals += ", ";
        }
        vals += &format!("({}, {})", rand_intn(100), rand_intn(100));
    }
    tk.must_exec(&format!("insert into tnormal values {vals}"));
    tk.must_exec(&format!("insert into tlist values {vals}"));
    for agg_func in ["min", "max", "sum", "count"] {
        let (c1, c2) = ("a", "b");
        for _ in 0..2 {
            let rs = tk
                .must_query(&format!(
                    "select {c1}, {agg_func}({c2}) from tnormal group by {c1}"
                ))
                .sort();
            tk.must_exec("set @@tidb_partition_prune_mode = 'dynamic'");
            let rs_dynamic = tk
                .must_query(&format!(
                    "select {c1}, {agg_func}({c2}) from tlist group by {c1}"
                ))
                .sort();
            tk.must_exec("set @@tidb_partition_prune_mode = 'static'");
            let rs_static = tk
                .must_query(&format!(
                    "select {c1}, {agg_func}({c2}) from tlist group by {c1}"
                ))
                .sort();
            rs.check_result(&rs_dynamic);
            rs.check_result(&rs_static);
        }
    }
}

/// Go `TestIssue50849`: a panic in `HashAggExec.Close` is the statement's
/// error, not a crash.
#[test]
fn test_issue50849() {
    let mut tk = TestKit::new();
    tk.must_exec("use test;");
    tk.must_exec("drop table if exists t;");
    tk.must_exec("create table t(a int);");
    tk.must_exec("insert into t values(1);");
    tk.must_exec("insert into t select * from t;");

    let _close_panic = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/aggregate/injectHashAggClosePanic",
        "return(true)",
    );
    let err = tk.exec_to_err("select  /*+hash_agg()*/ sum(t1.a) from t t1 join t t2;");
    assert!(
        err.is_some(),
        "the Close panic must surface as the statement's error"
    );
}

/// Go `TestStreamAggPendingMemDeltaBatching`: the `pendingMemDelta` flush
/// runs only once a group's buffered delta crosses the threshold.
#[test]
fn test_stream_agg_pending_mem_delta_batching() {
    const FP_PATH: &str =
        "github.com/pingcap/tidb/pkg/executor/aggregate/streamAggMemDeltaFlushForTest";

    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set tidb_track_aggregate_memory_usage=ON");
    tk.must_exec("set tidb_init_chunk_size=1");
    tk.must_exec("set tidb_max_chunk_size=32");
    tk.must_exec("set group_concat_max_len = 1048576");
    tk.must_exec("drop table if exists t_stream_agg_mem");
    // No index: planner adds Sort->StreamAgg which is the standard stream-agg pattern.
    tk.must_exec("create table t_stream_agg_mem(a int, b varchar(512))");

    // 5-byte strings, 1 row per group: per-group GROUP_CONCAT buffer growth
    // is well below the 1 KB flush threshold.
    const N_SMALL_GROUPS: usize = 50;
    const SMALL_STR: &str = "xxxxx";
    // 20 rows per group, each 100 bytes: one group's buffer crosses the
    // 1 KB threshold mid-group.
    const N_LARGE_GROUPS: usize = 5;
    const ROWS_PER_GROUP: usize = 20;
    const LARGE_ROW_BYTES: usize = 100;

    let small_sql =
        "select /*+ stream_agg() */ a, group_concat(b) from t_stream_agg_mem group by a";
    let large_sql = small_sql;

    let insert_small = |tk: &mut TestKit| {
        tk.must_exec("delete from t_stream_agg_mem");
        let values: Vec<String> = (0..N_SMALL_GROUPS)
            .map(|i| format!("({i},'{SMALL_STR}')"))
            .collect();
        tk.must_exec(&format!(
            "insert into t_stream_agg_mem values {}",
            values.join(",")
        ));
    };
    let insert_large = |tk: &mut TestKit| {
        tk.must_exec("delete from t_stream_agg_mem");
        let mut values = Vec::new();
        for g in 0..N_LARGE_GROUPS {
            for _ in 0..ROWS_PER_GROUP {
                values.push(format!("({g},'{}')", "y".repeat(LARGE_ROW_BYTES)));
            }
        }
        tk.must_exec(&format!(
            "insert into t_stream_agg_mem values {}",
            values.join(",")
        ));
    };

    // --- Verify both queries actually use StreamAgg ---
    insert_small(&mut tk);
    tk.must_have_plan(small_sql, "StreamAgg");
    insert_large(&mut tk);
    tk.must_have_plan(large_sql, "StreamAgg");

    // --- No-flush path ---
    insert_small(&mut tk);
    let fp = tidb_failpoint::enable_for_test(FP_PATH, "panic");
    tk.must_query(small_sql);
    drop(fp);

    // --- Flush path ---
    insert_large(&mut tk);
    let fp = tidb_failpoint::enable_for_test(FP_PATH, "panic");
    assert!(
        tk.exec_to_err(large_sql).is_some(),
        "flush must be triggered for large per-group deltas"
    );
    drop(fp);

    // --- Correctness pass (no failpoint) ---
    insert_small(&mut tk);
    let rows = tk.must_query(small_sql).rows().to_vec();
    assert_eq!(rows.len(), N_SMALL_GROUPS);
    for row in &rows {
        assert_eq!(row[1], SMALL_STR);
    }

    insert_large(&mut tk);
    let rows = tk.must_query(large_sql).rows().to_vec();
    assert_eq!(rows.len(), N_LARGE_GROUPS);
    for row in &rows {
        // Each group has ROWS_PER_GROUP rows of LARGE_ROW_BYTES each, joined by ",".
        assert_eq!(
            row[1].len(),
            ROWS_PER_GROUP * LARGE_ROW_BYTES + (ROWS_PER_GROUP - 1)
        );
    }
}

/// Go `TestRandomPanicConsume`: a panic at any operator's memory consume
/// (`ConsumeRandomPanic` in aggregation, joins, projection and the
/// coprocessor iterator) surfaces as the statement's error instead of
/// hanging or crashing. Go repeats a statement until it fails; the cap only
/// turns a never-reached site into a failure instead of a spin.
#[test]
fn test_random_panic_consume() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set @@tidb_max_chunk_size=32");
    tk.must_exec("set @@tidb_init_chunk_size=1");
    tk.must_exec("drop table if exists t;");
    tk.must_exec("create table t(pk bigint primary key auto_random,a int, index idx(a));");
    tk.must_exec(
        "SPLIT TABLE t BETWEEN (-9223372036854775808) AND (9223372036854775807) REGIONS 50;",
    );
    for i in 0..=1000 {
        tk.must_exec(&format!("insert into t(a) values({i}),({i}),({i})"));
    }
    tk.must_exec("drop table if exists s;");
    tk.must_exec("create table s(pk bigint primary key auto_random,a int, b int, index idx(a));");
    tk.must_exec(
        "SPLIT TABLE s BETWEEN (-9223372036854775808) AND (9223372036854775807) REGIONS 50;",
    );
    for i in 0..=1000 {
        tk.must_exec(&format!(
            "insert into s(a,b) values({i},{i}),({i},{i}),({i},{i})"
        ));
    }

    let panic = r#"panic("ERROR 1105 (HY000): Out Of Memory Quota![conn=1]")"#;
    let _agg = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/aggregate/ConsumeRandomPanic",
        &format!("5%{panic}"),
    );
    let _copr = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/store/copr/ConsumeRandomPanic",
        &format!("3%{panic}"),
    );
    let _join = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic",
        &format!("3%{panic}"),
    );

    let sqls = [
        // Without index
        "select /*+ HASH_AGG() */ /*+ USE_INDEX(t) */ count(a) from t group by a",
        "select /*+ HASH_AGG() */ /*+ USE_INDEX(t) */ count(distinct a) from t",
        "select /*+ STREAM_AGG() */ /*+ USE_INDEX(t) */ count(a) from t group by a",
        "select /*+ USE_INDEX(t) */ a * a, a / a, a + a , a - a from t",
        "select /*+ HASH_JOIN(t1) */ /*+ USE_INDEX(t1) */ /*+ USE_INDEX(t2) */* from t t1 join t t2 on t1.a=t2.a",
        "select /*+ MERGE_JOIN(t1) */ /*+ USE_INDEX(t1) */ /*+ USE_INDEX(t2) */* from t t1 join t t2 on t1.a=t2.a",
        "select /*+ USE_INDEX(t) */ * from t",
        // With index
        "select /*+ HASH_AGG() */ /*+ USE_INDEX(t,idx) */ count(a) from t group by a",
        "select /*+ HASH_AGG() */ /*+ USE_INDEX(t,idx) */ count(distinct a) from t",
        "select /*+ STREAM_AGG() */ /*+ USE_INDEX(t,idx) */ count(a) from t group by a",
        "select /*+ USE_INDEX(t,idx) */ a * a, a / a, a + a , a - a from t",
        "select /*+ HASH_JOIN(t1) */ /*+ USE_INDEX(t1,idx) */ /*+ USE_INDEX(t2,idx) */ * from t t1 join t t2 on t1.a=t2.a",
        "select /*+ MERGE_JOIN(t1) */ /*+ USE_INDEX(t1,idx) */ /*+ USE_INDEX(t2,idx) */ * from t t1 join t t2 on t1.a=t2.a",
        "select /*+ INL_JOIN(t2) */ * from t t1 join t t2 on t1.a=t2.a;",
        "select /*+ INL_HASH_JOIN(t2) */ * from t t1 join t t2 on t1.a=t2.a;",
        "select /*+ USE_INDEX(t, idx) */ * from t",
        // With IndexLookUp
        "select /*+ MERGE_JOIN(t1) */ /*+ USE_INDEX(t1,idx) */ /*+ USE_INDEX(t2,idx) */ * from s t1 join s t2 on t1.a=t2.a",
        "select /*+ INL_JOIN(t2) */ * from s t1 join s t2 on t1.a=t2.a;",
        "select /*+ INL_HASH_JOIN(t2) */ * from s t1 join s t2 on t1.a=t2.a;",
        "select /*+ USE_INDEX(s, idx) */ * from s",
    ];

    // Test 10 times panic for each Executor.
    let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut random = |bound: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % bound
    };
    for sql in sqls {
        for _ in 1..=10 {
            let concurrency = random(4) + 1; // test 1~5 concurrency randomly
            tk.must_exec(&format!("set @@tidb_executor_concurrency={concurrency}"));
            tk.must_exec(&format!("set @@tidb_merge_join_concurrency={concurrency}"));
            tk.must_exec(&format!("set @@tidb_streamagg_concurrency={concurrency}"));
            let dist_concurrency = random(15) + 1;
            tk.must_exec(&format!(
                "set @@tidb_distsql_scan_concurrency={dist_concurrency}"
            ));
            let mut error = None;
            for _ in 0..1000 {
                if let Err(err) = tk.exec(sql) {
                    error = Some(err);
                    break;
                }
            }
            let error = error.unwrap_or_else(|| panic!("{sql}: no consume panicked in 1000 runs"));
            let message = error.message.clone();
            assert!(
                message == "failpoint panic: ERROR 1105 (HY000): Out Of Memory Quota![conn=1]"
                    || message == "context canceled",
                "{sql}: {message}"
            );
        }
    }
}
