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
//! are Go master's (e237fcccf76).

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
    tk.must_exec("insert into t values (1,1,1),(1,2,2),(2,1,3),(2,5,4),(3,3,3),(3,4,4),(4,4,4),(5,5,5)");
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
            "└─StreamAgg_26|5.00|root|group by:test.t.a, funcs:min(Column#11)->Column#6, funcs:firstrow(test.t.a)->test.t.a",
            "  └─IndexReader_27|5.00|root|index:StreamAgg_9",
            "    └─StreamAgg_9|5.00|cop[tikv]|group by:test.t.a, funcs:min(test.t.b)->Column#11",
            "      └─IndexFullScan_25|5.00|cop[tikv]|keep order:true, skip scan:true, prefix column count:1",
        ]
    );
    // MAX reads each prefix's last row: a descending skip scan.
    assert_eq!(
        explain(&mut tk, "select a, max(b) from t group by a")[4],
        "      └─IndexFullScan_25|5.00|cop[tikv]|keep order:true, desc, skip scan:true, prefix column count:1"
    );
    assert_eq!(
        explain(&mut tk, "select a from t group by a"),
        [
            "StreamAgg_26|5.00|root|group by:test.t.a, funcs:firstrow(test.t.a)->test.t.a",
            "└─IndexReader_27|5.00|root|index:StreamAgg_9",
            "  └─StreamAgg_9|5.00|cop[tikv]|group by:test.t.a, ",
            "    └─IndexFullScan_25|5.00|cop[tikv]|keep order:true, skip scan:true, prefix column count:1",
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
        let c = if i % 2 == 0 { "null".to_owned() } else { i.to_string() };
        values.push(format!("(null, 1, {c}, {i})"));
        values.push(format!("(1, 1, null, {i})"));
        values.push(format!("(2, null, {i}, {i})"));
    }
    tk.must_exec(&format!("insert into skip_nullable values {}", values.join(",")));
    tk.must_exec("analyze table skip_nullable");
    let explain_rows = |tk: &mut TestKit, sql: &str| -> Vec<Vec<String>> {
        tk.must_query(&format!("explain format='verbose' {sql}")).rows().to_vec()
    };
    let explain = |tk: &mut TestKit, sql: &str| format!("{:?}", explain_rows(tk, sql));
    let index_sql = "select /*+ stream_agg() */ g from skip_idx group by g";
    let table_sql = "select /*+ stream_agg() */ g from skip_pk_only group by g";
    tk.must_exec("set session sql_mode = 'ONLY_FULL_GROUP_BY'");
    assert!(!explain(&mut tk, index_sql).contains("skip scan:true"));
    assert!(!explain(&mut tk, table_sql).contains("skip scan:true"));

    tk.must_exec("set session tidb_opt_enable_skip_scan = ON");
    let scan_cost = |tk: &mut TestKit, sql: &str, name: &str, expect_skip: bool, desc: bool| -> f64 {
        let rows = explain_rows(tk, sql);
        let row = rows
            .iter()
            .find(|row| row[0].contains(name))
            .unwrap_or_else(|| panic!("missing scan {name} in {rows:?}"));
        let text = format!("{row:?}");
        if expect_skip {
            assert!(text.contains("skip scan:true, prefix column count:1"), "{sql}: {text}");
            assert_eq!(text.contains("keep order:true, desc"), desc, "{sql}: {text}");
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
            ("select /*+ stream_agg() */ g, min(g) from skip_idx group by g", "IndexFullScan", false),
            ("select /*+ stream_agg() */ g, min(g), max(g) from skip_pk_only group by g", "TableFullScan", false),
            ("select /*+ stream_agg() */ g, min(n) from skip_idx group by g", "IndexFullScan", false),
            ("select /*+ stream_agg() */ g, max(n) from skip_idx group by g", "IndexFullScan", true),
            ("select /*+ stream_agg() */ g, min(n) from skip_pk_only group by g", "TableFullScan", false),
            ("select /*+ stream_agg() */ g, max(n) from skip_pk_only group by g", "TableFullScan", true),
        ] {
            let skip_cost = scan_cost(&mut tk, sql, scan, true, desc);
            tk.must_exec("set session tidb_opt_enable_skip_scan = OFF");
            let normal_cost = scan_cost(&mut tk, sql, scan, false, false);
            tk.must_exec("set session tidb_opt_enable_skip_scan = ON");
            assert!(skip_cost < normal_cost, "{sql}: {skip_cost} vs {normal_cost}");
        }
    }
    for (select_list, desc) in
        [("a, b", false), ("a, b, min(c)", false), ("a, b, max(c)", true), ("a, b, min(a), max(c)", true)]
    {
        let rows = explain_rows(
            &mut tk,
            &format!("select /*+ stream_agg() */ {select_list} from skip_nullable group by a, b"),
        );
        let row = rows.iter().find(|row| row[0].contains("IndexFullScan")).unwrap_or_else(|| panic!("{rows:?}"));
        let text = format!("{row:?}");
        assert!(text.contains("skip scan:true, prefix column count:2"), "{select_list}: {text}");
        assert_eq!(text.contains("keep order:true, desc"), desc, "{select_list}: {text}");
        assert_eq!(row[1], "3.00", "{select_list}");
    }
    tk.must_exec("set session sql_mode = ''");
    assert!(!explain(&mut tk, index_sql).contains("skip scan:true"));
    assert!(!explain(&mut tk, table_sql).contains("skip scan:true"));
    assert!(!explain(&mut tk, "select /*+ stream_agg() */ a, b, c from skip_nullable group by a, b").contains("skip scan:true"));
    tk.must_exec("set session sql_mode = 'ONLY_FULL_GROUP_BY'");
    let ordered_max = explain(&mut tk, "select /*+ stream_agg() */ g, max(n) from skip_idx group by g order by g asc");
    if ordered_max.contains("skip scan:true") {
        // A reverse skip scan needs an upper sort for ascending order.
        assert!(ordered_max.contains("keep order:true, desc"), "{ordered_max}");
        assert!(ordered_max.contains("Sort"), "{ordered_max}");
    }
    // Apply keeps the outer aggregation at root, while its scan can skip.
    for (table, scan) in [("skip_idx", "IndexFullScan"), ("skip_pk_only", "TableFullScan")] {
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
    assert!(plan.contains("TableFullScan") && plan.contains("skip scan:true"), "{plan}");
    tk.must_exec("set tidb_opt_index_scan_cost_factor = 0.001");
    let plan = explain(&mut tk, both_sql);
    assert!(plan.contains("IndexFullScan") && plan.contains("skip scan:true"), "{plan}");
    // timestamp extrema
    tk.must_exec("create table skip_timestamp (g int, ts timestamp null, key idx(g, ts))");
    let values: Vec<String> =
        (0..120).map(|i| format!("({}, '2024-01-01 00:00:{:02}')", i % 3, i / 3)).collect();
    tk.must_exec(&format!("insert into skip_timestamp values {}", values.join(",")));
    tk.must_exec("analyze table skip_timestamp");
    assert!(explain(&mut tk, "select /*+ stream_agg() */ g from skip_timestamp group by g").contains("skip scan:true"));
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
    assert!(plan.contains("HashAgg") && !plan.contains("skip scan:true"), "{plan}");
}


fn brief(tk: &mut TestKit, sql: &str) -> String {
    let rows = tk.must_query(&format!("explain format='brief' {sql}"));
    rows.rows().iter().map(|row| row.join(" ")).collect::<Vec<_>>().join("\n")
}

fn warnings(tk: &mut TestKit) -> String {
    let rows = tk.must_query("show warnings");
    rows.rows().iter().map(|row| row.join(" ")).collect::<Vec<_>>().join("\n")
}

fn assert_contains(text: &str, part: &str) {
    assert!(text.contains(part), "no {part:?} in:\n{text}");
}

fn assert_not_contains(text: &str, part: &str) {
    assert!(!text.contains(part), "{part:?} in:\n{text}");
}

/// The `skip_hints` table of Go `TestSkipScanHints`.
fn skip_hints() -> TestKit {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set sql_mode = 'ONLY_FULL_GROUP_BY'");
    tk.must_exec("set tidb_opt_enable_skip_scan = ON");
    tk.must_exec("create table skip_hints (g int, n int, primary key(g, n) clustered, key idx(g, n), key wrong_idx(n, g))");
    let values: Vec<String> = (0..120).map(|i| format!("({},{})", i % 3, i)).collect();
    tk.must_exec(&format!("insert into skip_hints values {}", values.join(",")));
    tk.must_exec("analyze table skip_hints");
    tk
}

const HINTED_QUERY: &str = " g, min(n) from skip_hints group by g";
const UNAVAILABLE: &str = "is inapplicable because the named index is unavailable";
const NO_PATTERN: &str = "skip_scan is inapplicable because the index cannot match the skip scan query pattern";

fn hinted(tk: &mut TestKit, hints: &str) -> String {
    brief(tk, &format!("select {hints}{HINTED_QUERY}"))
}

/// Go `TestSkipScanHints` (74ee836aa85), "partitioned index availability".
#[test]
fn skip_scan_hints_partitioned_index_availability() {
    let mut tk = skip_hints();
    tk.must_exec("create table skip_partitioned (g int, n int, key idx(g, n) invisible, unique key global_idx(n) global) partition by hash(g) partitions 2");
    tk.must_exec("insert into skip_partitioned select g, n from skip_hints");
    tk.must_exec("analyze table skip_partitioned");
    let explain =
        |tk: &mut TestKit, index: &str| brief(tk, &format!("select /*+ skip_scan(s, {index}) */ g, n from skip_partitioned s"));
    for (mode, operator) in [("static", "PartitionUnion"), ("dynamic", "partition:all")] {
        tk.must_exec(&format!("set tidb_partition_prune_mode = '{mode}', tidb_opt_use_invisible_indexes = OFF"));
        assert_contains(&explain(&mut tk, "idx"), operator);
        let shown = warnings(&mut tk);
        assert_eq!(shown.matches(&format!("skip_scan(test.s, idx) {UNAVAILABLE}")).count(), 1, "{mode}: {shown}");
        tk.must_exec("set tidb_opt_use_invisible_indexes = ON");
        explain(&mut tk, "idx");
        assert_not_contains(&warnings(&mut tk), "skip_scan");
    }
    // unavailable in both static partitions
    tk.must_exec("set tidb_partition_prune_mode = 'static'");
    assert_contains(&explain(&mut tk, "global_idx"), "PartitionUnion");
    let shown = warnings(&mut tk);
    assert_eq!(shown.matches(&format!("skip_scan(test.s, global_idx) {UNAVAILABLE}")).count(), 1, "{shown}");
}

/// Go `TestSkipScanHints`: the statement, table and index scopes, hints that
/// conflict with each other or with index hints, and inapplicable ones.
#[test]
fn skip_scan_hints_scopes_and_conflicts() {
    let mut tk = skip_hints();
    tk.must_exec("set tidb_opt_index_scan_cost_factor=1000");
    assert_contains(&hinted(&mut tk, "/*+ stream_agg() */"), "TableFullScan");
    tk.must_exec("set tidb_opt_stream_agg_cost_factor=10000");
    let plan = hinted(&mut tk, "/*+ skip_scan(skip_hints, idx) */");
    assert_contains(&plan, "index:idx");
    assert_contains(&plan, "skip scan:true");
    assert_not_contains(&warnings(&mut tk), "skip_scan");

    let plan = hinted(&mut tk, "/*+ skip_scan(skip_hints, wrong_idx) */");
    assert_contains(&plan, "HashAgg");
    assert_not_contains(&plan, "skip scan:true");
    assert_contains(&warnings(&mut tk), NO_PATTERN);

    tk.must_exec("set tidb_opt_stream_agg_cost_factor=default");
    let plan = hinted(&mut tk, "/*+ stream_agg() skip_scan(skip_hints, missing) */");
    assert_contains(&plan, "TableFullScan");
    assert_contains(&plan, "skip scan:true");
    assert_contains(&warnings(&mut tk), &format!("skip_scan(test.skip_hints, missing) {UNAVAILABLE}"));
    for hint in ["no_skip_scan()", "no_skip_scan(skip_hints)", "no_skip_scan(skip_hints, primary, idx)"] {
        assert_not_contains(&hinted(&mut tk, &format!("/*+ stream_agg() {hint} */")), "skip scan:true");
    }
    tk.must_exec("set tidb_opt_index_scan_cost_factor=0.001");
    let plan = hinted(&mut tk, "/*+ stream_agg() no_skip_scan(skip_hints, primary) */");
    assert_contains(&plan, "IndexFullScan");
    assert_contains(&plan, "skip scan:true");
    tk.must_exec("set tidb_opt_index_scan_cost_factor=1000");
    let plan = hinted(&mut tk, "/*+ stream_agg() skip_scan(skip_hints, idx) no_skip_scan() */");
    assert_contains(&plan, "TableFullScan");
    assert_not_contains(&plan, "skip scan:true");
    assert_contains(&warnings(&mut tk), "skip_scan(test.skip_hints, idx) conflicts with no_skip_scan()");
    let plan = hinted(&mut tk, "/*+ stream_agg() skip_scan(skip_hints, idx) skip_scan(skip_hints, primary) */");
    assert_contains(&plan, "TableFullScan");
    assert_contains(&warnings(&mut tk), "conflicting SKIP_SCAN");

    // Skip Scan hint scope conflicts
    let baseline = hinted(&mut tk, "/*+ stream_agg() */");
    for disable in ["no_skip_scan(skip_hints)", "no_skip_scan(skip_hints, idx, wrong_idx)"] {
        assert_eq!(hinted(&mut tk, &format!("/*+ stream_agg() skip_scan(skip_hints, idx) {disable} */")), baseline);
        assert_contains(&warnings(&mut tk), "skip_scan(test.skip_hints, idx) conflicts with no_skip_scan(test.skip_hints");
    }
    let disjoint = hinted(&mut tk, "/*+ stream_agg() skip_scan(skip_hints, idx) no_skip_scan(skip_hints, primary) */");
    assert_contains(&disjoint, "index:idx");
    assert_contains(&disjoint, "skip scan:true");
    let plan = brief(
        &mut tk,
        &format!("select /*+ no_skip_scan() */ * from (select /*+ stream_agg() skip_scan(skip_hints, idx) */{HINTED_QUERY}) q"),
    );
    assert_not_contains(&plan, "skip scan:true");

    let max = "select /*+ skip_scan(s, idx) */ g, max(n) from skip_hints s group by g order by g";
    let plan = brief(&mut tk, max);
    for part in ["index:idx", "skip scan:true", "keep order:true, desc", "Sort"] {
        assert_contains(&plan, part);
    }
    assert_not_contains(&warnings(&mut tk), "skip_scan");
    let plan = brief(&mut tk, &format!("{max} limit 1"));
    assert_contains(&plan, "index:idx");
    assert_contains(&plan, "skip scan:true");
    assert_not_contains(&warnings(&mut tk), "skip_scan");

    // conflicting index hints
    for (hints, warning) in [
        (
            "skip_scan(skip_hints, idx) use_index(skip_hints, wrong_idx)",
            "skip_scan(test.skip_hints, idx) conflicts with use_index(test.skip_hints, wrong_idx)",
        ),
        (
            "force_index(skip_hints, wrong_idx) skip_scan(skip_hints, idx)",
            "skip_scan(test.skip_hints, idx) conflicts with force_index(test.skip_hints, wrong_idx)",
        ),
        (
            "skip_scan(skip_hints, primary) ignore_index(skip_hints, primary)",
            "skip_scan(test.skip_hints, primary) conflicts with ignore_index(test.skip_hints, primary)",
        ),
        (
            "skip_scan(skip_hints, idx) use_index(skip_hints, id)",
            "skip_scan(test.skip_hints, idx) conflicts with use_index(test.skip_hints, id)",
        ),
    ] {
        assert_eq!(hinted(&mut tk, &format!("/*+ stream_agg() {hints} */")), baseline, "{hints}");
        assert_contains(&warnings(&mut tk), warning);
    }
    let plan = hinted(&mut tk, "/*+ skip_scan(skip_hints, idx) use_index(skip_hints, idx, wrong_idx) */");
    assert_contains(&plan, "index:idx");
    assert_contains(&plan, "skip scan:true");
    assert_not_contains(&warnings(&mut tk), "skip_scan");

    // removed data source
    for predicate in ["false", "g = 1 and g = 2"] {
        let plan = brief(&mut tk, &format!("select /*+ skip_scan(s, idx) */ g from skip_hints as s where {predicate}"));
        assert_contains(&plan, "TableDual");
        assert_not_contains(&warnings(&mut tk), "skip_scan");
    }

    // honor hint without estimated row reduction
    tk.must_exec("create table skip_unique_group(a int, n int, key idx(a,n))");
    tk.must_exec("insert into skip_unique_group select n, g from skip_hints");
    tk.must_exec("analyze table skip_unique_group");
    let plan = brief(&mut tk, "select /*+ skip_scan(s, idx) */ a,min(n) from skip_unique_group s group by a");
    assert_contains(&plan, "IndexFullScan 120.00 ");
    assert_contains(&plan, "index:idx(a, n)");
    assert_contains(&plan, "skip scan:true, prefix column count:1");
    assert_not_contains(&warnings(&mut tk), "skip_scan");

    let inner = format!(" (select /*+ stream_agg() skip_scan(skip_hints, primary) */{HINTED_QUERY}) q");
    assert_contains(&brief(&mut tk, &format!("select * from{inner}")), "skip scan:true");
    let plain = format!(" (select /*+ stream_agg() */{HINTED_QUERY}) q");
    assert_not_contains(&brief(&mut tk, &format!("select /*+ no_skip_scan() */ * from{plain}")), "skip scan:true");
    assert_contains(&brief(&mut tk, &format!("select /*+ no_skip_scan(skip_hints) */ * from{inner}")), "skip scan:true");

    tk.must_exec("set tidb_opt_enable_skip_scan=OFF");
    assert_not_contains(&hinted(&mut tk, "/*+ skip_scan(skip_hints, idx) */"), "skip scan:true");
    assert_not_contains(&warnings(&mut tk), "skip_scan");
    tk.must_exec("set tidb_opt_enable_skip_scan=ON");
    for hint in ["skip_scan(skip_hints)", "skip_scan(skip_hints, idx, primary)"] {
        assert_contains(&hinted(&mut tk, &format!("/*+ stream_agg() {hint} */")), "TableFullScan");
        assert_contains(&warnings(&mut tk), "specify exactly one index");
    }
}

/// Go `TestSkipScanHints`, "grouping order".
#[test]
fn skip_scan_hints_grouping_order() {
    let mut tk = skip_hints();
    tk.must_exec("create table skip_order(a int, b int, c int, d int, key idx_ab(a,b,c), key idx_ba(b,a,c), key idx_gap(b,a,d,c), key idx_wrong(a,c,b))");
    tk.must_exec("insert into skip_order select g, n % 5, n, n % 2 from skip_hints");
    tk.must_exec("analyze table skip_order");
    let ordered = |tk: &mut TestKit, hint: &str, agg: &str, order_by: &str| {
        brief(tk, &format!("select /*+ stream_agg() {hint} */ a,b,{agg}(c) from skip_order group by a,b{order_by}"))
    };
    for index in ["idx_ab", "idx_ba"] {
        for hint in ["use_index", "skip_scan"] {
            let plan = ordered(&mut tk, &format!("{hint}(skip_order, {index})"), "min", "");
            assert_contains(&plan, "StreamAgg");
            assert_contains(&plan, &format!("index:{index}("));
            assert_contains(&plan, "skip scan:true, prefix column count:2");
            assert_not_contains(&warnings(&mut tk), "skip_scan");
        }
    }
    let plan = ordered(&mut tk, "use_index(skip_order, idx_gap)", "min", "");
    for part in ["StreamAgg", "IndexFullScan", "index:idx_gap(", "keep order:true"] {
        assert_contains(&plan, part);
    }
    assert_not_contains(&plan, "skip scan:true");
    assert_not_contains(&ordered(&mut tk, "use_index(skip_order, idx_wrong)", "min", ""), "skip scan:true");
    for index in ["idx_gap", "idx_wrong"] {
        let plan = ordered(&mut tk, &format!("skip_scan(skip_order, {index})"), "min", "");
        for line in plan.lines().filter(|line| line.contains(&format!("index:{index}("))) {
            assert_not_contains(line, "skip scan:true");
        }
        assert_contains(&warnings(&mut tk), NO_PATTERN);
    }
    let plan = ordered(&mut tk, "use_index(skip_order, idx_ba)", "max", " order by b desc,a desc");
    assert_contains(&plan, "index:idx_ba(");
    assert_contains(&plan, "keep order:true, desc");
    assert_contains(&plan, "skip scan:true, prefix column count:2");
    let plan = ordered(&mut tk, "use_index(skip_order, idx_ba)", "max", " order by b,a");
    if plan.contains("skip scan:true") {
        assert_contains(&plan, "keep order:true, desc");
        assert_contains(&plan, "Sort");
    }
}

/// Go `TestSkipScanHints`, "pruned index falls back".
#[test]
fn skip_scan_hints_pruned_index_falls_back() {
    use std::sync::{Arc, Mutex};
    let mut tk = skip_hints();
    tk.must_exec("set tidb_opt_index_prune_threshold=1, tidb_opt_index_scan_cost_factor=0.001");
    tk.must_exec("create table skip_prune(g int, n int, a int, b int, key idx1(g, n, a), key idx2(g, n, b))");
    tk.must_exec("insert into skip_prune select g, n, n, n from skip_hints");
    tk.must_exec("analyze table skip_prune");
    // Whether pruning ran for the table, and whether it kept the named index.
    let seen: Arc<Mutex<(bool, bool)>> = Arc::default();
    let hook = Arc::clone(&seen);
    let _prune = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/planner/core/rule/InjectCheckForIndexPrune",
        move |paths| {
            let paths = paths.downcast_mut::<Vec<tidb_planner_util::path::SharedAccessPath>>().expect("the kept paths");
            let mut seen = hook.lock().unwrap();
            for index in paths.iter().filter_map(|path| path.index.as_ref()) {
                let name = index.read().name.lowercase().to_owned();
                seen.0 |= name == "idx1";
                seen.1 |= name == "idx2";
            }
        },
    );
    let explain = |tk: &mut TestKit, hint: &str| {
        brief(tk, &format!("select /*+ stream_agg() {hint} */ g, min(n) from skip_prune group by g"))
    };
    let baseline = explain(&mut tk, "");
    assert_contains(&baseline, "index:idx1");
    assert_contains(&baseline, "skip scan:true");
    let hint = "skip_scan(skip_prune, idx2)";
    tk.must_exec("set tidb_opt_enable_skip_scan=OFF");
    assert_not_contains(&explain(&mut tk, hint), "skip scan:true");
    assert_not_contains(&warnings(&mut tk), "skip_scan");
    tk.must_exec("set tidb_opt_enable_skip_scan=ON");
    *seen.lock().unwrap() = (false, false);
    let plan = explain(&mut tk, hint);
    assert_eq!(*seen.lock().unwrap(), (true, false));
    assert_eq!(plan, baseline);
    let shown = warnings(&mut tk);
    let missing = "skip_scan is inapplicable because the named index is missing from the remaining access paths";
    assert_eq!(shown.matches(missing).count(), 1, "{shown}");

    tk.must_exec("set tidb_opt_index_prune_threshold=-1");
    let plan = explain(&mut tk, hint);
    assert_contains(&plan, "index:idx2");
    assert_contains(&plan, "skip scan:true");
    assert_not_contains(&warnings(&mut tk), "skip_scan");
}

/// Go `TestSkipScanHints`' prepared statements: the plan cache keeps a plan
/// per switch value, and a hint's warning comes with the plan's build only.
#[test]
fn skip_scan_hints_in_prepared_statements() {
    let mut tk = skip_hints();
    tk.must_exec("set tidb_opt_index_scan_cost_factor=1000");
    tk.must_exec("set tidb_enable_prepared_plan_cache=ON");
    for (name, hints) in [
        ("forced_scan", "skip_scan(skip_hints, idx)"),
        ("missing_scan", "skip_scan(skip_hints, missing)"),
        ("wrong_scan", "stream_agg() skip_scan(skip_hints, wrong_idx)"),
    ] {
        tk.must_exec(&format!("prepare {name} from 'select /*+ {hints} */{HINTED_QUERY}'"));
    }
    let execute = |tk: &mut TestKit, name: &str| -> bool {
        let mut rows = tk.must_query(&format!("execute {name}")).rows().to_vec();
        rows.sort();
        assert_eq!(rows, [["0", "0"], ["1", "1"], ["2", "2"]], "{name}");
        tk.session().vars().found_in_plan_cache
    };
    for (switch, cached) in [("ON", false), ("ON", true), ("OFF", false), ("ON", true)] {
        tk.must_exec(&format!("set tidb_opt_enable_skip_scan={switch}"));
        assert_eq!(execute(&mut tk, "forced_scan"), cached, "{switch}");
    }
    for (name, warning) in [("missing_scan", "skip_scan(test.skip_hints, missing)"), ("wrong_scan", NO_PATTERN)] {
        assert!(!execute(&mut tk, name));
        assert_contains(&warnings(&mut tk), warning);
        assert!(execute(&mut tk, name));
        assert_not_contains(&warnings(&mut tk), warning);
    }
}

/// Go `TryFastPlan`: a `SKIP_SCAN` hint on a point get goes through the
/// builder, which reports that the hint does not apply.
#[test]
fn a_skip_scan_hint_on_a_point_get_is_reported() {
    let mut tk = skip_hints();
    let point = "select /*+ skip_scan(skip_hints, missing) */ * from skip_hints where g = 1 and n = 1";
    assert_contains(&brief(&mut tk, point), "Point_Get");
    assert_contains(&warnings(&mut tk), &format!("skip_scan(test.skip_hints, missing) {UNAVAILABLE}"));
    tk.must_exec("set tidb_opt_enable_skip_scan = OFF");
    assert_contains(&brief(&mut tk, point), "Point_Get");
    assert_not_contains(&warnings(&mut tk), "skip_scan");
}
