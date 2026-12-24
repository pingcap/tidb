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

//! Rows of correlated subqueries, `IN` subqueries, aggregates over outer
//! columns and pushed-down filters. Every expected value is Go's.

use super::sql_kit::*;
use super::*;

/// Runs `cases` and compares each query's rows, columns joined by `|` and
/// rows by `;`.
fn check(tk: &mut Session, cases: &[(&str, &str)]) {
    for (sql, expected) in cases {
        let rows: Vec<String> = q(tk, sql).into_iter().map(|row| row.join("|")).collect();
        assert_eq!(rows.join(";"), *expected, "{sql}");
    }
}

/// Go `BasePhysicalJoin.ExtractCorrelatedCols`: an index join's other
/// conditions read the outer row too.
#[test]
fn index_join_other_conditions_read_the_outer_row() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 830);
    exec_all(&mut tk, &[
        "create table o(id int primary key,c int,d int)",
        "create table t1(id int primary key,a int,b int,key(a))",
        "create table t2(id int primary key,a int,b int,key(a))",
        "insert into o values(1,3,1),(2,5,2),(3,9,3),(4,null,4),(5,0,5)",
        "insert into t1 values(1,1,1),(2,1,2),(3,2,3),(4,3,4),(5,4,0)",
        "insert into t2 values(1,1,1),(2,2,2),(3,2,3),(4,3,4),(5,5,5)",
    ]);
    for hint in ["inl_join(t2)", "inl_hash_join(t2)", "merge_join(t2)", "hash_join(t2)"] {
        let from = format!("/*+ {hint} no_decorrelate() */ {{}} from t1 join t2 on t1.a=t2.a and t1.b+t2.b>o.c");
        let count = from.replace("{}", "count(*)");
        check(&mut tk, &[
            (&format!("select o.id,(select {count}) x from o order by o.id"), "1|3;2|2;3|0;4|0;5|5"),
            (&format!("select id from o where not exists (select {}) order by id", from.replace("{}", "1")), "3;4"),
        ]);
    }
    rows(&mut tk, "delete from o where not exists (select /*+ inl_join(t2) no_decorrelate() */ 1 from t1 join t2 on t1.a=t2.a and t1.b+t2.b>o.c)");
    check(&mut tk, &[("select id from o order by id", "1;2;5")]);
}

/// The source below a parallel window, stream aggregation or merge join is
/// part of the correlated plan (Go `buildShuffle` detaches it only when the
/// executor is built).
#[test]
fn shuffled_operators_read_the_outer_row() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 831);
    exec_all(&mut tk, &[
        "create table w(a int,b int,c int)",
        "insert into w values(1,1,1),(1,2,2),(2,1,3),(2,2,null),(null,3,1),(3,3,3)",
        "create table ox(x int)",
        "insert into ox values(1),(2),(3),(null)",
    ]);
    check(&mut tk, &[(
        "select x,(select count(*) from (select sum(c) over (partition by c) as a, c from w) w where w.c < ox.x) y from ox order by x",
        "NULL|0;1|0;2|2;3|3",
    )]);
    rows(&mut tk, "set tidb_streamagg_concurrency=4");
    check(&mut tk, &[(
        "select x,(select /*+ no_decorrelate() */ count(*) from (select /*+ stream_agg() */ c, count(*) n from w where w.c < ox.x group by c) g) y from ox order by x",
        "NULL|0;1|0;2|1;3|2",
    )]);
    exec_all(&mut tk, &["set tidb_streamagg_concurrency=1", "set tidb_merge_join_concurrency=4"]);
    check(&mut tk, &[(
        "select x,(select /*+ merge_join(w1,w2) no_decorrelate() */ count(*) from w w1 join w w2 on w1.a=w2.a where w1.c < ox.x) y from ox order by x",
        "NULL|0;1|0;2|2;3|4",
    )]);
}

/// A serial hash aggregation reopened for the next outer row starts with its
/// first group, wherever the last run stopped.
#[test]
fn reopened_hash_aggregation_starts_with_its_first_group() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 832);
    exec_all(&mut tk, &[
        "create table g(a int,b int,c int)",
        "insert into g values(1,1,1),(2,2,1),(3,3,1),(4,4,1),(5,5,1)",
        "set tidb_hashagg_partial_concurrency=1,tidb_hashagg_final_concurrency=1",
    ]);
    check(&mut tk, &[
        (
            "select a,(select /*+ hash_agg() */ group_concat(t2.b order by t2.b) from g t2 where t2.a>=t1.a group by t2.c limit 1) x from g t1 order by a",
            "1|1,2,3,4,5;2|2,3,4,5;3|3,4,5;4|4,5;5|5",
        ),
        (
            "select a,(select /*+ hash_agg() */ sum(t2.b) from g t2 where t2.a>=t1.a group by t2.c limit 1) x from g t1 order by a",
            "1|15;2|14;3|12;4|9;5|5",
        ),
    ]);
}

/// Go `extractCorrelatedAggFuncs`: an aggregate over columns of two outer
/// blocks belongs to the inner one of them.
#[test]
fn aggregate_over_two_outer_blocks_belongs_to_the_nearest() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 833);
    exec_all(&mut tk, &[
        "create table q0(id int,a int)",
        "create table q1(id int,b int)",
        "create table q2(id int,a int)",
        "insert into q0 values(1,1),(2,1),(3,2)",
        "insert into q1 values(1,5),(2,6),(3,7)",
        "insert into q2 values(1,1),(2,2)",
    ]);
    check(&mut tk, &[
        ("select id,(select (select sum(q1.b+q0.a) from q2 limit 1) from q1 where q1.id=1) x from q0 order by id", "1|6;2|6;3|7"),
        ("select id,(select (select max(q1.b+q0.a) from q2 where q2.a=99) from q1) x from q0 order by id", "1|NULL;2|NULL;3|NULL"),
        ("select id,(select q1.id from q1 having (select max(q1.b+q0.a) from q2 limit 1)>0) x from q0 where id=1", "1|1"),
    ]);
    let sql = "select id,(select (select sum(q1.b+q0.a) from q2) from q1 where q1.id=1) x from q0 order by id";
    assert_eq!(error(&mut tk, sql).code, 1242);
}

/// Go `adjustCTEPlanOutputName` keeps the source column's name, which
/// `DEFAULT()` reads.
#[test]
fn default_over_a_cte_column_list_reads_the_source_column() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 834);
    exec_all(&mut tk, &[
        "create table dc(id int primary key, c varchar(20) default 'cc', d int default 7)",
        "insert into dc(id) values(1)",
    ]);
    check(&mut tk, &[
        ("with x(d) as (select c from dc) select default(x.d) from x, x z", "cc"),
        ("with x(y) as (select c from dc) select default(x.y), default(z.y) from x, x z", "cc|cc"),
    ]);
}

/// Go `expressionRewriter.Enter`: `x IN ((SELECT ...))` is an IN subquery,
/// however many parentheses surround the query.
#[test]
fn parenthesized_in_subquery_is_an_in_subquery() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 835);
    exec_all(&mut tk, &[
        "create table n1(a int,b int)",
        "insert into n1 values(1,1),(2,2),(null,3)",
        "create table n2(a int)",
    ]);
    check(&mut tk, &[
        ("select b from n1 where a not in ((select a from n2 where false)) order by b", "1;2;3"),
        ("select b, a not in ((select a from n2)) from n1 order by b", "1|1;2|1;3|1"),
        ("select b from n1 where b in ((select b from n1)) order by b", "1;2;3"),
        ("select b from n1 where b not in (((select b from n1 where b>1))) order by b", "1"),
        ("select b, b in (((select b from n1 where b>1))) from n1 order by b", "1|0;2|1;3|1"),
        ("select b from n1 where (a,b) in ((select a,b from n1)) order by b", "1;2"),
    ]);
    exec_all(&mut tk, &[
        "update n1 set a=9 where b in ((select b from (select b from n1 where b>1) z))",
        "delete from n1 where b in ((select b from (select b from n1 where b<2) z))",
    ]);
    check(&mut tk, &[("select * from n1 order by b", "9|2;9|3")]);
}

/// Go `LogicalAggregation.pushDownPredicates` pushes nothing below an
/// aggregation without GROUP BY, which answers a row for no input.
#[test]
fn filter_without_columns_stays_above_an_ungrouped_aggregate() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 836);
    exec_all(&mut tk, &[
        "create table n1(a int,b int)",
        "create table n2(a int)",
        "create view cv as select count(*) c, sum(a) s from n2",
    ]);
    check(&mut tk, &[
        ("select * from cv where rand()>2", ""),
        ("select * from cv where sleep(0)", ""),
        ("select * from (select count(*) c from n2) z where rand()>2", ""),
    ]);
    rows(&mut tk, "insert into n1 select c,c from cv where rand()>2");
    check(&mut tk, &[("select count(*) from n1", "0")]);
}

/// `CONVERT(x USING cs)` in a policy is a function the masking projection
/// can build again, so a comparison never sees the unmasked value.
#[test]
fn masking_policy_may_convert_the_charset() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 837);
    exec_all(&mut tk, &[
        "create table u(id int primary key, s varchar(20))",
        "insert into u values(1,'abc')",
        "create masking policy p2 on u(s) as (convert(mask_full(s) using gbk)) enable",
    ]);
    check(&mut tk, &[
        ("select * from u", "1|XXX"),
        ("select id from u where 'abc' in (select s from u)", ""),
        ("select id from u where 'XXX' in (select s from u)", "1"),
    ]);
}

/// Go keeps a statement's CTE storages in one map (`StmtCtx.CTEStorageMap`),
/// which the executors an index join builds for each task use as well.
#[test]
fn index_join_tasks_read_the_statement_s_cte() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 838);
    exec_all(&mut tk, &[
        "create table t1(id int primary key, a int, b int, key ia(a))",
        "create table t2(id int primary key, x int, y int)",
        "create table o(k int, v int)",
        "insert into t1 values (1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5)",
        "insert into t2 values (1,1,1),(2,2,2),(3,3,3),(4,4,4)",
        "insert into o values (1,1),(2,2),(3,3),(9,9)",
        "set tidb_opt_hash_join_cost_factor=0.001",
        "set tidb_opt_index_join_cost_factor=0.00001",
    ]);
    for hint in ["inl_hash_join(t1, c)", "inl_join(t1, c)"] {
        check(&mut tk, &[
            (&format!("with recursive c as (select 1 n union all select /*+ leading(o, (t1, c)) {hint} */ o.k+1 from o, t1, c where o.k=t1.a and t1.b=c.n and c.n<4) select * from c"), "1;2;3;4"),
            (&format!("with c as (select /*+ no_merge() */ x, uuid() u from t2) select /*+ leading(o, (t1, c)) {hint} */ count(*), count(distinct c.u), sum(c.u=c2.u) from o, t1, c, c c2 where o.k=t1.a and t1.b=c.x and c2.x=c.x"), "3|3|3"),
        ]);
    }
}
