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

//! What EXPLAIN ANALYZE counts for an operator Go's `executorBuilder` builds
//! no executor for, and which operators run workers. Every expected line is Go
//! master's.

use super::sql_kit::*;
use super::*;

/// `operator actRows concurrency` of each operator of an EXPLAIN ANALYZE.
fn operators(explained: Vec<Vec<String>>) -> Vec<String> {
    let line = |row: Vec<String>| {
        let operator = row[0].trim_start_matches(['│', '├', '└', '─', ' ']);
        let (name, id) = operator.split_once('_').expect("an operator id");
        let suffix = id.trim_start_matches(|c: char| c.is_ascii_digit());
        // `Point_Get_1` and `HashJoin_3(Build)`.
        let name = if name == "Point" { "Point_Get".to_owned() } else { format!("{name}{suffix}") };
        let workers = row[5].split(", ").find_map(|info| info.strip_prefix("Concurrency:"));
        [Some(name.as_str()), Some(row[2].as_str()), workers].into_iter().flatten().collect::<Vec<_>>().join(" ")
    };
    explained.into_iter().map(line).collect()
}

/// Go `buildSelectLock` answers its child outside a transaction, so the lock
/// counts no rows and the projections above it keep their workers;
/// `newProjectionExec` builds an index join's inner projection too; and
/// `ExpandExec` runs serially whatever its row count.
#[test]
fn what_an_operator_counts_and_how_many_workers_it_has() {
    let _classic = OptimisticAutoCommit::new();
    let (stack, ..) = cop_backed_stack();
    let mut tk = session(&stack, 911);
    exec_all(
        &mut tk,
        &[
            "set tidb_opt_projection_push_down=0",
            "create table t(a int primary key,b int,key ib(b))",
            "create table u(a int primary key,b int,key ib(b))",
            "insert into t values(1,1),(2,2),(3,3)",
            "insert into u select * from t",
        ],
    );
    let statements: &[(&str, &[&str])] = &[
        (
            "explain analyze select b,count(*) from t group by b with rollup",
            &["Projection 4 5", "HashAgg 4", "Expand 6 OFF", "IndexReader 3", "IndexFullScan 3"],
        ),
        (
            "explain analyze select a+1 from t for update",
            &["Projection 3 5", "SelectLock 0", "IndexReader 3", "IndexFullScan 3"],
        ),
        (
            "explain analyze select a+1 from t where a=1 for update",
            &["Projection 1 OFF", "Point_Get 1"],
        ),
        ("begin", &[]),
        (
            "explain analyze select a+1 from t for update",
            &["Projection 3 OFF", "SelectLock 3", "IndexReader 3", "IndexFullScan 3"],
        ),
        (
            "explain analyze select a+1 from t for share skip locked",
            &["Projection 3 OFF", "SelectLock 3", "IndexReader 3", "IndexFullScan 3"],
        ),
        (
            "explain analyze select a+1 from (select a from t for update) x join (select a+1 b from u) y",
            &["Projection 9 OFF", "HashJoin 9", "SelectLock(Build) 3", "IndexReader 3", "IndexFullScan 3", "IndexReader(Probe) 3", "IndexFullScan 3"],
        ),
        ("insert into t values(4,4)", &[]),
        (
            "explain analyze select a+1 from t",
            &["Projection 4 5", "UnionScan 4", "IndexReader 3", "IndexFullScan 3"],
        ),
        (
            "explain analyze select a+1 from t where a=4",
            &["Projection 1 OFF", "Point_Get 1"],
        ),
        ("rollback", &[]),
        (
            "explain analyze select /*+ inl_join(y) */ t.a,y.x from t join (select a,b+1 x from u) y on t.a=y.a",
            &["IndexJoin 3", "IndexReader(Build) 3", "IndexFullScan 3", "Projection(Probe) 3 OFF", "TableReader 3", "TableRangeScan 3"],
        ),
        ("set tidb_max_chunk_size=32", &[]),
        (
            "explain analyze select /*+ inl_join(y) */ t.a,y.x from t join (select a,b,b+1 x from u) y on t.b=y.b",
            &["IndexJoin 3", "IndexReader(Build) 3", "IndexFullScan 3", "Projection(Probe) 3 OFF", "IndexReader 3", "Selection 3", "IndexRangeScan 3"],
        ),
        (
            "explain analyze insert into u select a+10,b from t",
            &["Insert 0", "Projection 3 OFF", "IndexReader 3", "IndexFullScan 3"],
        ),
        (
            "explain analyze select row_number() over(partition by b order by a) from t",
            &["Projection 3 5", "Window 3", "IndexReader 3", "IndexFullScan 3"],
        ),
    ];
    for (sql, go) in statements {
        let answer = displayed(rows(&mut tk, sql));
        if sql.starts_with("explain") {
            assert_eq!(operators(answer), *go, "{sql}");
        }
    }
}
