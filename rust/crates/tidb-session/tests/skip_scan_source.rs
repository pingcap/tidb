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

//! Go 5d9691285f3 (skip index scan, planner part): with
//! `tidb_opt_enable_skip_scan`, a stream aggregate whose aggregates need one
//! row per grouping prefix plans its pushed-down partial aggregate over an
//! index scan marked `skip scan:true`, priced at the prefix NDV. The plans
//! are gorun-master's (Go 4e240b70eba).

use crate::support::testkit::TestKit;

fn explain(tk: &mut TestKit, sql: &str) -> Vec<String> {
    tk.must_query(&format!("explain {sql}"))
        .rows()
        .iter()
        .map(|row| format!("{}|{}|{}|{}", row[0], row[1], row[2], row[4]))
        .collect()
}

fn setup() -> TestKit {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(a int not null, b int not null, c int, key ab(a, b))");
    tk.must_exec(
        "insert into t values (1,1,1),(1,2,2),(2,1,3),(2,5,4),(3,3,3),(3,4,4),(4,4,4),(5,5,5)",
    );
    tk.must_exec("analyze table t");
    tk
}

#[test]
fn a_min_per_prefix_scans_one_row_per_prefix() {
    let mut tk = setup();
    tk.must_exec("set tidb_opt_enable_skip_scan = 1");
    assert_eq!(
        explain(&mut tk, "select a, min(b) from t group by a"),
        [
            "Projection_4|5.00|root|test.t.a, Column#6",
            "└─StreamAgg_24|5.00|root|group by:test.t.a, funcs:min(Column#11)->Column#6, funcs:firstrow(test.t.a)->test.t.a",
            "  └─IndexReader_25|5.00|root|index:StreamAgg_9",
            "    └─StreamAgg_9|5.00|cop[tikv]|group by:test.t.a, funcs:min(test.t.b)->Column#11",
            "      └─IndexFullScan_23|5.00|cop[tikv]|keep order:true, skip scan:true, prefix column count:1",
        ]
    );
    // MAX reads each prefix's last row: a descending skip scan.
    assert_eq!(
        explain(&mut tk, "select a, max(b) from t group by a")[4],
        "      └─IndexFullScan_23|5.00|cop[tikv]|keep order:true, desc, skip scan:true, prefix column count:1"
    );
    assert_eq!(
        explain(&mut tk, "select a from t group by a"),
        [
            "StreamAgg_24|5.00|root|group by:test.t.a, funcs:firstrow(test.t.a)->test.t.a",
            "└─IndexReader_25|5.00|root|index:StreamAgg_9",
            "  └─StreamAgg_9|5.00|cop[tikv]|group by:test.t.a, ",
            "    └─IndexFullScan_23|5.00|cop[tikv]|keep order:true, skip scan:true, prefix column count:1",
        ]
    );
    // The request carries SkipScan; unistore scans every row anyway, and
    // the answer is the aggregate's.
    assert_eq!(
        tk.must_query("select a, min(b) from t group by a").rows(),
        [["1", "1"], ["2", "1"], ["3", "3"], ["4", "4"], ["5", "5"]]
    );
}

/// Without the switch, with MIN and MAX on the target, under a filter, or
/// without ONLY_FULL_GROUP_BY, the scan is an ordinary ordered one.
#[test]
fn a_skip_scan_needs_the_switch_one_extremum_no_filter_and_full_group_by() {
    let mut tk = setup();
    assert_eq!(
        explain(&mut tk, "select a, min(b) from t group by a"),
        [
            "Projection_4|5.00|root|test.t.a, Column#6",
            "└─StreamAgg_19|5.00|root|group by:test.t.a, funcs:min(Column#9)->Column#6, funcs:firstrow(test.t.a)->test.t.a",
            "  └─IndexReader_20|5.00|root|index:StreamAgg_8",
            "    └─StreamAgg_8|5.00|cop[tikv]|group by:test.t.a, funcs:min(test.t.b)->Column#9",
            "      └─IndexFullScan_18|8.00|cop[tikv]|keep order:true",
        ]
    );
    tk.must_exec("set tidb_opt_enable_skip_scan = 1");
    assert_eq!(
        explain(&mut tk, "select a, min(b), max(b) from t group by a")[4],
        "      └─IndexFullScan_18|8.00|cop[tikv]|keep order:true"
    );
    assert_eq!(
        explain(&mut tk, "select a, min(b) from t where b > 1 group by a")[5],
        "        └─IndexFullScan_25|8.00|cop[tikv]|keep order:true"
    );
    tk.must_exec("set sql_mode = ''");
    assert_eq!(
        explain(&mut tk, "select a, min(b) from t group by a")[4],
        "      └─IndexFullScan_18|8.00|cop[tikv]|keep order:true"
    );
}

/// Go `TestStreamAggSkipScan` (5d9691285f3).
#[test]
fn test_stream_agg_skip_scan() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table skip_idx (g int, n int, key idx(g, n))");
    tk.must_exec("create table skip_pk (g int, n int, primary key(g, n) clustered, key idx(g, n))");
    tk.must_exec("create table skip_pk_only (g int, n int, primary key(g, n) clustered)");
    tk.must_exec("create table skip_pseudo (g int, n int, key idx(g, n))");
    tk.must_exec("insert into skip_pseudo values (0, 1), (0, 2), (1, 3)");
    tk.must_exec("create table skip_nullable (a int, b int, c int, d int, key idx(a, b, c, d))");
    for table in ["skip_idx", "skip_pk", "skip_pk_only"] {
        let values: Vec<String> = (0..120).map(|i| format!("({},{})", i % 3, i)).collect();
        tk.must_exec(&format!("insert into {table} values {}", values.join(",")));
        tk.must_exec(&format!("analyze table {table}"));
    }
    let mut values = Vec::new();
    for i in 0..40 {
        // The first group has a NULL key and a mix of NULL and non-NULL
        // targets; the second group has only NULL targets.
        let c = if i % 2 == 0 {
            "null".to_owned()
        } else {
            i.to_string()
        };
        values.push(format!("(null, 1, {c}, {i})"));
        values.push(format!("(1, 1, null, {i})"));
        values.push(format!("(2, null, {i}, {i})"));
    }
    tk.must_exec(&format!(
        "insert into skip_nullable values {}",
        values.join(",")
    ));
    tk.must_exec("analyze table skip_nullable");
    let explain_rows = |tk: &mut TestKit, sql: &str| -> Vec<Vec<String>> {
        tk.must_query(&format!("explain format='verbose' {sql}"))
            .rows()
            .to_vec()
    };
    let explain = |tk: &mut TestKit, sql: &str| format!("{:?}", explain_rows(tk, sql));
    let index_sql = "select /*+ stream_agg() */ g from skip_idx group by g";
    let table_sql = "select /*+ stream_agg() */ g from skip_pk_only group by g";
    tk.must_exec("set session sql_mode = 'ONLY_FULL_GROUP_BY'");
    assert!(!explain(&mut tk, index_sql).contains("skip scan:true"));
    assert!(!explain(&mut tk, table_sql).contains("skip scan:true"));

    tk.must_exec("set session tidb_opt_enable_skip_scan = ON");
    let scan_cost =
        |tk: &mut TestKit, sql: &str, name: &str, expect_skip: bool, desc: bool| -> f64 {
            let rows = explain_rows(tk, sql);
            let row = rows
                .iter()
                .find(|row| row[0].contains(name))
                .unwrap_or_else(|| panic!("missing scan {name} in {rows:?}"));
            let text = format!("{row:?}");
            if expect_skip {
                assert!(
                    text.contains("skip scan:true, prefix column count:1"),
                    "{sql}: {text}"
                );
                assert_eq!(
                    text.contains("keep order:true, desc"),
                    desc,
                    "{sql}: {text}"
                );
                assert_eq!(row[1], "3.00", "{sql}");
            } else {
                assert!(!text.contains("skip scan:true"), "{sql}: {text}");
                assert_eq!(row[1], "120.00", "{sql}");
            }
            row[2].parse().unwrap()
        };
    for version in [1, 2] {
        tk.must_exec(&format!("set tidb_cost_model_version = {version}"));
        for (sql, scan, desc) in [
            (index_sql, "IndexFullScan", false),
            (table_sql, "TableFullScan", false),
            (
                "select /*+ stream_agg() */ g, min(g) from skip_idx group by g",
                "IndexFullScan",
                false,
            ),
            (
                "select /*+ stream_agg() */ g, min(g), max(g) from skip_pk_only group by g",
                "TableFullScan",
                false,
            ),
            (
                "select /*+ stream_agg() */ g, min(n) from skip_idx group by g",
                "IndexFullScan",
                false,
            ),
            (
                "select /*+ stream_agg() */ g, max(n) from skip_idx group by g",
                "IndexFullScan",
                true,
            ),
            (
                "select /*+ stream_agg() */ g, min(n) from skip_pk_only group by g",
                "TableFullScan",
                false,
            ),
            (
                "select /*+ stream_agg() */ g, max(n) from skip_pk_only group by g",
                "TableFullScan",
                true,
            ),
        ] {
            let skip_cost = scan_cost(&mut tk, sql, scan, true, desc);
            tk.must_exec("set session tidb_opt_enable_skip_scan = OFF");
            let normal_cost = scan_cost(&mut tk, sql, scan, false, false);
            tk.must_exec("set session tidb_opt_enable_skip_scan = ON");
            assert!(
                skip_cost < normal_cost,
                "{sql}: {skip_cost} vs {normal_cost}"
            );
        }
    }
    for (select_list, desc) in [
        ("a, b", false),
        ("a, b, min(c)", false),
        ("a, b, max(c)", true),
        ("a, b, min(a), max(c)", true),
    ] {
        let rows = explain_rows(
            &mut tk,
            &format!("select /*+ stream_agg() */ {select_list} from skip_nullable group by a, b"),
        );
        let row = rows
            .iter()
            .find(|row| row[0].contains("IndexFullScan"))
            .unwrap_or_else(|| panic!("{rows:?}"));
        let text = format!("{row:?}");
        assert!(
            text.contains("skip scan:true, prefix column count:2"),
            "{select_list}: {text}"
        );
        assert_eq!(
            text.contains("keep order:true, desc"),
            desc,
            "{select_list}: {text}"
        );
        assert_eq!(row[1], "3.00", "{select_list}");
    }
    tk.must_exec("set session sql_mode = ''");
    assert!(!explain(&mut tk, index_sql).contains("skip scan:true"));
    assert!(!explain(&mut tk, table_sql).contains("skip scan:true"));
    assert!(!explain(
        &mut tk,
        "select /*+ stream_agg() */ a, b, c from skip_nullable group by a, b"
    )
    .contains("skip scan:true"));
    tk.must_exec("set session sql_mode = 'ONLY_FULL_GROUP_BY'");
    let ordered_max = explain(
        &mut tk,
        "select /*+ stream_agg() */ g, max(n) from skip_idx group by g order by g asc",
    );
    if ordered_max.contains("skip scan:true") {
        // A reverse skip scan needs an upper sort for ascending order.
        assert!(
            ordered_max.contains("keep order:true, desc"),
            "{ordered_max}"
        );
        assert!(ordered_max.contains("Sort"), "{ordered_max}");
    }
    // Apply keeps the outer aggregation at root, while its scan can skip.
    for (table, scan) in [
        ("skip_idx", "IndexFullScan"),
        ("skip_pk_only", "TableFullScan"),
    ] {
        let sql = format!(
            "select q.g, (select /*+ no_decorrelate() */ count(*) from skip_pseudo where n = q.n) \
             from (select /*+ stream_agg() */ g, min(n) as n from {table} group by g) q"
        );
        assert!(explain(&mut tk, &sql).contains("Apply"), "{sql}");
        scan_cost(&mut tk, &sql, scan, true, false);
    }
    let both_sql = "select /*+ stream_agg() */ g from skip_pk group by g";
    // Both paths satisfy the same required property and compete on cost.
    tk.must_exec("set tidb_opt_index_scan_cost_factor = 1000");
    let plan = explain(&mut tk, both_sql);
    assert!(
        plan.contains("TableFullScan") && plan.contains("skip scan:true"),
        "{plan}"
    );
    tk.must_exec("set tidb_opt_index_scan_cost_factor = 0.001");
    let plan = explain(&mut tk, both_sql);
    assert!(
        plan.contains("IndexFullScan") && plan.contains("skip scan:true"),
        "{plan}"
    );
    // timestamp extrema
    tk.must_exec("create table skip_timestamp (g int, ts timestamp null, key idx(g, ts))");
    let values: Vec<String> = (0..120)
        .map(|i| format!("({}, '2024-01-01 00:00:{:02}')", i % 3, i / 3))
        .collect();
    tk.must_exec(&format!(
        "insert into skip_timestamp values {}",
        values.join(",")
    ));
    tk.must_exec("analyze table skip_timestamp");
    assert!(explain(
        &mut tk,
        "select /*+ stream_agg() */ g from skip_timestamp group by g"
    )
    .contains("skip scan:true"));
    for agg in ["min", "max"] {
        let sql = format!("select /*+ stream_agg() */ g, {agg}(ts) from skip_timestamp group by g");
        assert!(!explain(&mut tk, &sql).contains("skip scan:true"), "{sql}");
    }
    for sql in [
        "select /*+ stream_agg() */ g from skip_idx where n > 0 group by g",
        "select /*+ stream_agg() */ g from skip_idx where g > 0 group by g",
        "select /*+ stream_agg() */ n from skip_idx group by n",
        "select /*+ stream_agg() */ g, min(n), max(n) from skip_idx group by g",
        "select /*+ stream_agg() */ a, b, min(d) from skip_nullable group by a, b",
        "select /*+ stream_agg() */ a, b, min(c), min(d) from skip_nullable group by a, b",
        "select /*+ stream_agg() */ b, c from skip_nullable group by b, c",
        "select /*+ stream_agg() */ g, count(*) from skip_idx group by g",
        "select /*+ stream_agg() */ a.g from skip_idx a join skip_idx b on a.g=b.g group by a.g",
        "select /*+ stream_agg() */ g from skip_pseudo group by g",
    ] {
        assert!(!explain(&mut tk, sql).contains("skip scan:true"), "{sql}");
    }
    tk.must_exec("set tidb_opt_stream_agg_cost_factor = 10000");
    let plan = explain(&mut tk, "select g from skip_pk group by g");
    assert!(
        plan.contains("HashAgg") && !plan.contains("skip scan:true"),
        "{plan}"
    );
}
