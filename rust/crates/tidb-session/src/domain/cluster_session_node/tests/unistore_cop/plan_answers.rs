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

//! Which plan a statement gets and what it then returns, against Go's answers
//! (`testdata/plan_answers_go.txt`, each section run on Go master).

use super::sql_kit::*;
use super::*;

go_answers! { "plan_answers_go.txt":
    a_correlated_row_id,
    a_dirty_global_index_of_one_partition,
    a_dirty_table_filter_that_cannot_be_pushed,
    a_failed_topn_estimate,
    a_filter_on_a_wide_unique_key,
    a_join_hint_on_a_correlated_subquery,
    a_partial_index_with_a_parameter,
    a_partial_multi_valued_index_is_not_cached,
    a_partition_expression_overflows,
    a_shuffle_inside_an_apply,
    a_statement_wide_straight_join,
    a_stream_agg_hint_that_cannot_apply,
    an_apply_keeps_one_row,
    an_index_that_ends_with_the_handle,
    batch_point_handles_are_signed,
    bindings_and_point_plans,
    bindings_of_hinted_and_prepared_statements,
    constant_join_conditions,
    cost_formulas,
    delete_from_an_alias,
    explain_import_into,
    failed_statements_and_their_warnings,
    generated_target_column_ids,
    hash_join_costs,
    hash_join_left_condition_text,
    index_merge_costs,
    index_merge_of_a_partial_index,
    isolation_read_names_the_alias,
    locks_of_a_subquery_over_partitions,
    nextval_keeps_a_real_start_timestamp,
    null_rejection_looks_through_coalesce,
    overflow_errors_name_the_column,
    parameters_that_decide_a_condition_are_not_cached,
    partial_index_predicates_and_global_indexes,
    point_plans_check_the_qualifier,
    point_plans_skip_prefix_primary_keys,
    prepare_reports_its_warnings,
    row_ids_in_point_plans,
    row_ids_read_by_point_plans,
    sixty_three_conditions_on_an_analyzed_table,
    truncate_of_a_null_supplied_scale,
    user_variables_in_point_plans,
    mv_index_single_point_range,
    union_index_merge_rows_are_capped,
    locking_reads_on_a_key_prefix,
    ordered_index_merge_with_root_filters,
    reversed_expressions_over_a_nullable_column,
    recommend_index_refuses_parameter_markers,
    alternative_plans_evaluate_once,
    semi_join_rewrite_keeps_outer_rows,
    like_fallback_search_strings,
    union_merge_row_counts,
    /// Go `TestCorrelateNotIn`.
    correlate_not_in,
    /// Go `TestCorrelateNotInOuterAggregation`.
    correlate_not_in_outer_aggregation,
    /// Go `TestCorrelateInVolatileSubquery`.
    correlate_in_volatile_subquery,
    /// Go `TestCorrelateNotInEligibility`.
    correlate_not_in_eligibility,
    /// Go `TestCorrelateInOuterAggregation`.
    correlate_in_outer_aggregation,
    /// Go `TestCorrelateInOrIn`.
    correlate_in_or_in,
    /// Go `r/planner/funcdep/only_full_group_by.result`, issue 74836.
    parenthesised_group_by,
}

/// Go `GetStatsTable` counts each table a statement plans from without
/// statistics (counts read from Go master's `/metrics`). The counter is the
/// process's: NextGen's task loop, whose own queries it counts too, is off.
#[test]
fn pseudo_estimates_are_counted() {
    let (stack, _users) = dxf_cop_backed_stack();
    let mut tk = session(&stack, 911);
    exec_all(&mut tk, &[
        "create table t(id int primary key, a int, b int)",
        "create table p(id int primary key, a int) partition by hash(id) partitions 3",
        "insert into t values (1,1,1),(2,2,2)",
    ]);
    let counter = tidb_planner_core_metrics::pseudo_estimation_not_available();
    for (sql, planned) in [
        ("select * from t where a>1", 1),
        ("select * from t where id=1", 0),
        ("select * from t x join t y on x.a=y.b", 2),
        ("explain select * from t where a>1", 1),
        ("select * from p where a>1", 1),
        ("set tidb_partition_prune_mode='static'", 0),
        ("select * from p where a>1", 3),
    ] {
        // A background session's query at the same moment only adds to the
        // count: the least of a few runs is the statement's own.
        let counted = (0..5).map(|_| {
            let before = counter.get();
            answer(&mut tk, sql);
            counter.get() - before
        });
        assert_eq!(counted.fold(f64::INFINITY, f64::min), planned as f64, "{sql}");
    }
}

/// Go computes a plan's digest before the executor prunes, so a point get's
/// does not name the partition.
#[test]
fn point_plan_digests_leave_out_the_partition() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 911);
    exec_all(&mut tk, &[
        "set global tidb_enable_stmt_summary=1",
        "create table pt(id int, a int, b int, primary key(id) clustered, key ia(a)) partition by hash(id) partitions 3",
        "insert into pt values (1,1,1),(2,2,2)",
        "update pt set a=5 where id=1",
    ]);
    q(&mut tk, "select * from pt where id=1");
    q(&mut tk, "select * from pt where id in (1,2)");
    let digest = |tk: &mut Session, text: &str| {
        q(tk, &format!("select plan_digest from information_schema.statements_summary where digest_text='{text}'"))
    };
    let point = "c79f2edeb50b3830be366687918ed43531403776c5fda5e6014b9910fc25a7d3";
    assert_eq!(digest(&mut tk, "select * from `pt` where `id` = ?"), [[point]]);
    assert_eq!(
        digest(&mut tk, "select * from `pt` where `id` in ( ... )"),
        [["326c4cfe0a085ca83a4833e443dfdcab711cec00f177bce59f835a1075ded385"]]
    );
    // NextGen runs an autocommit UPDATE pessimistically, which locks its row.
    if !tidb_config_kerneltype::is_next_gen() {
        assert_eq!(digest(&mut tk, "update `pt` set `a` = ? where `id` = ?"), [[point]]);
    }
}

/// `IN` handles read through one named partition keep every row of it. Go's
/// static prune mode reads fewer: its `BatchPointGetPlan` pairs the pruned
/// handles with the unpruned partition offsets.
#[test]
fn row_ids_of_one_partition_find_all_its_rows() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 912);
    exec_all(&mut tk, &[
        "create table p(a int, b int) partition by hash(a) partitions 3",
        "insert into p values (1,1),(2,2),(3,3),(4,4),(5,5),(6,6),(1,7),(1,8)",
    ]);
    for mode in ["dynamic", "static"] {
        exec_all(&mut tk, &[&format!("set tidb_partition_prune_mode='{mode}'")]);
        assert_eq!(
            answer(&mut tk, "select b from p partition(p1) where _tidb_rowid in (1,2,4,7,8) order by b"),
            "1;4;7;8",
            "{mode}"
        );
    }
}

/// Go `splitLargeInListFiltersForIndexJoinProbe`: a filter with an `IN` list
/// of more than 10000 values stays at root on an index join's probe side
/// (the end of Go's `TestJoinSimplifyCondition`, and the threshold itself).
#[test]
fn large_in_lists_stay_at_root_on_an_index_join_probe() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 913);
    exec_all(&mut tk, &[
        "create table t1(a int, b int, c int, key idx_a(a))",
        "create table t2(a int, b int, c int, key idx_a(a))",
    ]);
    for (values, root) in [(10000, false), (10001, true)] {
        let list = (1..=values).map(|value| value.to_string()).collect::<Vec<_>>().join(",");
        let plan = plan_lines(
            &mut tk,
            &format!("select /*+ inl_hash_join(t1, t2) */ * from t1 join t2 on t1.a=t2.a where t2.b=1 or t2.c in ({list})"),
        );
        assert!(plan.iter().any(|line| line.contains("IndexHashJoin")), "{values}: {}", plan[0]);
        let filter = plan.iter().find(|line| line.contains("or(eq(test.t2.b, 1), in(test.t2.c")).expect("the filter");
        let task = if root { "\troot\t" } else { "\tcop[tikv]\t" };
        assert!(filter.contains(task), "{values}: {}", &filter[..filter.len().min(120)]);
    }
}

/// Go `EncodeFlatPlan`, which the slow log and the statement summary keep: a
/// reader's partitions stay out of its info, the evaluated scalar subqueries
/// follow the plan, a shuffle's receiver is left out, and the CTEs come in the
/// flat plan's order.
#[test]
fn encoded_plans_have_the_rows_of_gos() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 914);
    exec_all(&mut tk, &[
        "set global tidb_redact_log=OFF",
        "set global tidb_enable_stmt_summary=1",
        "create table pt(id int primary key, a int, b int, key ia(a), key ib(b)) partition by hash(id) partitions 3",
        "create table a(a int, b int, key ia(a))",
        "create table b(a int, b int, key ia(a))",
        "insert into a values (1,1),(2,2),(3,3)",
        "insert into b values (1,1),(2,2)",
        "insert into pt values (1,1,1),(2,2,2),(3,3,3)",
    ]);
    let cases: [(&str, &[&str]); 4] = [
        ("select * from pt use index(ia) where a>1", &[
            "IndexLookUp_7|root|3333.33|",
            "├─IndexRangeScan_5(Build)|cop[tikv]|3333.33|table:pt, index:ia(a), range:(1,+inf], keep order:false, stats:pseudo",
            "└─TableRowIDScan_6(Probe)|cop[tikv]|3333.33|table:pt, keep order:false, stats:pseudo",
        ]),
        ("select (select max(b) from b) x, a.* from a where a>(select min(a) from b)", &[
            "Projection_92|root|3333.33|ScalarQueryCol#20(2)->Column#21, test.a.a, test.a.b",
            "└─TableReader_95|root|3333.33|data:Selection_94",
            "└─Selection_94|cop[tikv]|3333.33|gt(test.a.a, ScalarQueryCol#14(1))",
            "└─TableFullScan_93|cop[tikv]|10000|table:a, keep order:false, stats:pseudo",
            "ScalarSubQuery_49|root|0|Output: ScalarQueryCol#14",
            "└─MaxOneRow_12|root|1|",
            "└─StreamAgg_18|root|1|funcs:min(test.b.a)->Column#13",
            "└─Limit_42|root|1|offset:0, count:1",
            "└─IndexReader_48|root|1|index:Limit_47",
            "└─Limit_47|cop[tikv]|1|offset:0, count:1",
            "└─IndexFullScan_32|cop[tikv]|1|table:b, index:ia(a), keep order:true, stats:pseudo",
            "ScalarSubQuery_91|root|0|Output: ScalarQueryCol#20",
            "└─MaxOneRow_59|root|1|",
            "└─StreamAgg_65|root|1|funcs:max(test.b.b)->Column#19",
            "└─TopN_81|root|1|test.b.b:desc, offset:0, count:1",
            "└─TableReader_90|root|1|data:TopN_89",
            "└─TopN_89|cop[tikv]|1|test.b.b:desc, offset:0, count:1",
            "└─Selection_75|cop[tikv]|9990|not(isnull(test.b.b))",
            "└─TableFullScan_74|cop[tikv]|10000|table:b, keep order:false, stats:pseudo",
        ]),
        ("select *, row_number() over (partition by b order by a) from a", &[
            "Shuffle_11|root|10000|execution info: concurrency:5, data sources:[TableReader_9]",
            "└─Window_7|root|10000|row_number()->Column#6 over(partition by test.a.b order by test.a.a rows between current row and current row)",
            "└─Sort_10|root|10000|test.a.b, test.a.a",
            "└─TableReader_9|root|10000|data:TableFullScan_8",
            "└─TableFullScan_8|cop[tikv]|10000|table:a, keep order:false, stats:pseudo",
        ]),
        (
            "with x as (select a,b from a), y as (select x1.a from x x1 join x x2 on x1.a=x2.b) select * from y y1 join y y2 on y1.a=y2.a",
            &[
                "HashJoin_51|root|12500|inner join, equal:[eq(test.a.a, test.a.a)]",
                "├─Selection_71(Build)|root|8000|not(isnull(test.a.a))",
                "│ └─CTEFullScan_72|root|10000|CTE:y AS y2, data:CTE_1",
                "└─Selection_65(Probe)|root|8000|not(isnull(test.a.a))",
                "└─CTEFullScan_66|root|10000|CTE:y AS y1, data:CTE_1",
                "CTE_1|root|10000|Non-Recursive CTE",
                "└─HashJoin_26(Seed Part)|root|10000|inner join, equal:[eq(test.a.a, test.a.b)]",
                "├─Selection_46(Build)|root|8000|not(isnull(test.a.b))",
                "│ └─CTEFullScan_47|root|10000|CTE:x AS x2, data:CTE_0",
                "└─Selection_40(Probe)|root|8000|not(isnull(test.a.a))",
                "└─CTEFullScan_41|root|10000|CTE:x AS x1, data:CTE_0",
                "CTE_0|root|10000|Non-Recursive CTE",
                "└─TableReader_20(Seed Part)|root|10000|data:TableFullScan_19",
                "└─TableFullScan_19|cop[tikv]|10000|table:a, keep order:false, stats:pseudo",
            ],
        ),
    ];
    for (sql, expected) in cases {
        q(&mut tk, sql);
        let decoded = q(&mut tk, &format!(
            "select tidb_decode_plan(plan) from information_schema.statements_summary where query_sample_text='{sql}'"
        ));
        let rows: Vec<String> = decoded[0][0]
            .lines()
            .skip(1)
            .map(|line| line.split('\t').skip(1).take(4).map(str::trim).collect::<Vec<_>>().join("|"))
            .collect();
        assert_eq!(rows, expected, "{sql}");
    }
}
