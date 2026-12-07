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

//! Go master dbbbaf900ca: several expression indexes (and virtual generated
//! columns) computing one expression are interchangeable for ordering --
//! `TestDuplicateExpressionIndexOrdering`, `TestExpressionIndexMergeSort`
//! and `integration_test.go`'s issue 67981 plans.

use crate::tests_support::*;
use crate::*;

fn plan(session: &mut Session, sql: &str) -> Vec<Vec<String>> {
    row_text(session.run(&format!("explain format='brief' {sql}")))
}

fn rows(session: &mut Session, sql: &str) -> Vec<Vec<String>> {
    row_text(session.run(sql))
}

/// `integration_test.go` issue 67981: `g` and the hidden column behind
/// `idx_exp_lower` both evaluate `lower(s)`, so the index order satisfies
/// `ORDER BY g` and the limit is pushed to the build side -- the plan the
/// index on `g` gets.
#[test]
fn expression_index_orders_an_equal_generated_column() {
    let mut session = Session::new();
    session
        .run("create table t_bug (id bigint primary key auto_increment, s varchar(20), g varchar(20) generated always as (lower(s)) virtual, key(g), key idx_exp_lower ((lower(s))))")
        .unwrap();
    session.run("insert into t_bug(s) values ('B'),('a')").unwrap();
    for (index, scan) in [
        ("idx_exp_lower", "table:t_bug, index:idx_exp_lower(lower(`s`)) range:[\"a\",+inf], keep order:true, stats:pseudo"),
        ("g", "table:t_bug, index:g(g) range:[\"a\",+inf], keep order:true, stats:pseudo"),
    ] {
        let sql = format!("select /* issue:67981 */ * from t_bug force index ({index}) where lower(s) >= 'a' order by g limit 1");
        let tree = row_text(session.run(&format!("explain format='plan_tree' {sql}")));
        let text: Vec<String> = tree.iter().map(|row| row.join(" ")).collect();
        assert!(text[1].contains("IndexLookUp") && text[1].contains("limit embedded(offset:0, count:1)"), "{index}: {text:#?}");
        assert!(text[2].contains("Limit(Build)") && text[2].contains("offset:0, count:1"), "{index}: {text:#?}");
        assert!(text[3].contains(scan), "{index}: {text:#?}");
        assert_eq!(rows(&mut session, &sql), [["2", "a", "a"]], "{index}");
    }
}

/// Go `TestDuplicateExpressionIndexOrdering`: with several expression
/// indexes repeating `lower(s)`, the index that orders by the expression
/// right after the bound columns supplies the order, every build.
#[test]
fn duplicate_expression_index_ordering() {
    let mut session = Session::new();
    session
        .run("create table t_dup_expr_idx (ns varchar(64) not null, s varchar(64), st int not null, k int not null, primary key (ns, st))")
        .unwrap();
    for ddl in [
        "create index idx_default on t_dup_expr_idx (ns, (lower(s)), st)",
        "create index idx_k on t_dup_expr_idx (ns, k, (lower(s)), st)",
        "create index idx_s on t_dup_expr_idx (ns, s, (lower(s)), st)",
        "create index idx_st on t_dup_expr_idx (ns, st, (lower(s)))",
    ] {
        session.run(ddl).unwrap();
    }
    let values: Vec<String> = (0..200).map(|i| format!("('ns{}', 'S{i}', {i}, {})", i % 4, i % 5)).collect();
    session.run(&format!("insert into t_dup_expr_idx values {}", values.join(","))).unwrap();
    session.run("analyze table t_dup_expr_idx").unwrap();

    // The index that supplies the ordering, or "sorted" when the plan sorts.
    let ordering_index = |session: &mut Session, sql: &str| -> String {
        let mut name = "no-index".to_owned();
        for row in plan(session, sql) {
            if row[0].contains("TopN") || row[0].contains("Sort") {
                return "sorted".to_owned();
            }
            if !row[0].contains("IndexRangeScan") || !row[4].contains("keep order:true") {
                continue;
            }
            let object = &row[3];
            let start = object.find("index:").expect("an index scan") + "index:".len();
            let end = object[start..].find('(').expect("index columns") + start;
            name = object[start..end].to_owned();
        }
        name
    };
    for (sql, index) in [
        ("select ns, st from t_dup_expr_idx where ns = 'ns0' order by lower(s), st limit 5", "idx_default"),
        ("select ns, st from t_dup_expr_idx where ns = 'ns0' and k = 1 order by lower(s), st limit 5", "idx_k"),
    ] {
        for _ in 0..3 {
            assert_eq!(ordering_index(&mut session, sql), index, "{sql}");
        }
        assert_eq!(ordering_index(&mut session, &format!("/* issue:70708 */ {sql}")), index, "{sql}");
    }
}

/// Go `TestExpressionIndexMergeSort/nullability`: INSERT IGNORE coerces NULL
/// to '' in a NOT NULL generated column, so equal expressions alone do not
/// make two generated columns order alike.
#[test]
fn expression_index_merge_sort_nullability() {
    let mut session = Session::new();
    session
        .run("create table t_order_null (id int primary key, s varchar(20), g varchar(20) as (lower(s)) virtual, gn varchar(20) as (lower(s)) virtual not null, key ig(g,id), key ign(gn,id))")
        .unwrap();
    session.run("insert ignore into t_order_null(id,s) values (1,''),(2,null),(3,'A')").unwrap();
    // gorun-master orders: `g` keeps id 2's NULL, `gn` coerced it to ''.
    for (sort_col, direction, ids) in [
        ("g", "asc", ["2", "1", "3"]),
        ("g", "desc", ["3", "1", "2"]),
        ("gn", "asc", ["1", "2", "3"]),
        ("gn", "desc", ["3", "1", "2"]),
    ] {
        for hint in ["ignore index(ig,ign)", "force index(ig)", "force index(ign)"] {
            for limit in [1, 3] {
                let sql = format!("select id,s,g,gn from t_order_null {hint} order by {sort_col} {direction},id limit {limit}");
                let got: Vec<String> = rows(&mut session, &sql).into_iter().map(|row| row[0].clone()).collect();
                assert_eq!(got, ids[..limit], "{sql}");
            }
        }
    }
}

/// Go `canPushDownToTiKV`'s `containVirtualColumn` half: a TopN whose
/// by-items name a virtual generated column of the cop plan stays at root
/// (gorun-master plan), even over a covering index that stores the column.
#[test]
fn topn_on_a_virtual_column_of_the_cop_plan_stays_at_root() {
    let mut session = Session::new();
    session
        .run("create table t_order_null (id int primary key, s varchar(20), g varchar(20) as (lower(s)) virtual, gn varchar(20) as (lower(s)) virtual not null, key ig(g,id), key ign(gn,id))")
        .unwrap();
    let shape: Vec<(String, String)> = plan(&mut session, "select g from t_order_null force index(ig) order by g, id desc limit 1")
        .into_iter()
        .map(|row| (row[0].clone(), row[2].clone()))
        .collect();
    assert_eq!(
        shape,
        [
            ("Projection".to_owned(), "root".to_owned()),
            ("└─TopN".to_owned(), "root".to_owned()),
            ("  └─IndexReader".to_owned(), "root".to_owned()),
            ("    └─IndexFullScan".to_owned(), "cop[tikv]".to_owned()),
        ]
    );
}

/// Go `TestExpressionIndexMergeSort/unionIndexMerge`: each partial index
/// sorts by its own hidden column.
#[test]
fn expression_index_merge_sort_union_index_merge() {
    for partitioned in [false, true] {
        let mut session = Session::new();
        session.run("set tidb_partition_prune_mode='dynamic'").unwrap();
        let mut ddl = "create table t_order_merge (id int primary key, a int, b int, s varchar(20), key ia(a,(lower(s))), key ib(b,(lower(s))))".to_owned();
        if partitioned {
            ddl.push_str(" partition by range(id) (partition p0 values less than (3), partition p1 values less than (maxvalue))");
        }
        session.run(&ddl).unwrap();
        // id=3 is returned by both partial paths and must still be deduplicated.
        session.run("insert into t_order_merge values (1,1,0,'B'),(2,0,1,'a'),(3,1,1,'C'),(4,2,0,'D'),(5,0,2,'e')").unwrap();
        for predicate in ["a=1 or b=1", "a in (1,2) or b in (1,2)"] {
            for direction in ["asc", "desc"] {
                for limit in [1, 5] {
                    let suffix = format!(" where {predicate} order by lower(s) {direction} limit {limit}");
                    let sql = format!("select /*+ use_index_merge(t_order_merge,ia,ib) */ id,s from t_order_merge{suffix}");
                    let want = rows(&mut session, &format!("select id,s from t_order_merge ignore index(ia,ib){suffix}"));
                    assert_eq!(rows(&mut session, &sql), want, "partitioned={partitioned}: {sql}");
                    let text = format!("{:?}", plan(&mut session, &sql));
                    assert!(text.contains("IndexMerge"), "partitioned={partitioned}: {sql}\n{text}");
                    assert!(text.contains("keep order:true"), "partitioned={partitioned}: {sql}\n{text}");
                    assert!(!text.contains("TopN") && !text.contains("Sort"), "partitioned={partitioned}: {sql}\n{text}");
                }
            }
        }
    }
}

/// Go `TestExpressionIndexMergeSort/prefixColumns`: `g1` is in the index
/// only as a prefix and `g3` not at all; both merge partitions on the
/// complete `g2` values.
#[test]
fn expression_index_merge_sort_prefix_columns() {
    let mut session = Session::new();
    session.run("set tidb_partition_prune_mode='dynamic'").unwrap();
    session
        .run("create table t_merge_prefix (id int primary key, s varchar(20), g1 varchar(20) as (lower(s)) virtual, g2 varchar(20) as (lower(s)) virtual, g3 varchar(20) as (lower(s)) virtual, key ix(g1(1), g2)) partition by range(id) (partition p0 values less than (10), partition p1 values less than (maxvalue))")
        .unwrap();
    session.run("insert into t_merge_prefix(id,s) values (1,'ab'),(11,'aa')").unwrap();
    for sort_col in ["g1", "g2", "g3"] {
        for order in ["asc", "desc"] {
            let mut want = vec![vec!["11", "aa", "aa"], vec!["1", "ab", "ab"]];
            if order == "desc" {
                want.reverse();
            }
            for limit in [1, 2] {
                let sql = format!(
                    "select id,s,g3 from t_merge_prefix force index(ix) where (g1='aa' and s='aa') or (g1='ab' and s='ab') order by {sort_col} {order} limit {limit}"
                );
                let text = format!("{:?}", plan(&mut session, &sql));
                assert!(text.contains("IndexLookUp"), "{sql}\n{text}");
                assert!(text.contains("keep order:true"), "{sql}\n{text}");
                assert!(!text.contains("TopN") && !text.contains("Sort"), "{sql}\n{text}");
                assert_eq!(rows(&mut session, &sql), want[..limit], "{sql}");
            }
        }
    }
}

/// Go `TestExpressionIndexMergeSort/partitioned=*`: `g` and the index's
/// hidden column have different IDs; covering scans merge output rows,
/// lookups merge index-side rows.
#[test]
fn expression_index_merge_sort_generated_column() {
    for partitioned in [false, true] {
        let mut session = Session::new();
        session.run("set tidb_partition_prune_mode='dynamic'").unwrap();
        let mut ddl = "create table t_merge_expr (id bigint primary key, ns int, s varchar(20), g varchar(20) generated always as (lower(s)) virtual, key ix(ns, (lower(s))))".to_owned();
        if partitioned {
            ddl.push_str(" partition by range(id) (partition p0 values less than (10), partition p1 values less than (maxvalue))");
        }
        session.run(&ddl).unwrap();
        session.run("insert into t_merge_expr(id,ns,s) values (1,1,'B'),(11,1,'a'),(2,2,'D'),(12,2,'c')").unwrap();
        for predicate in ["ns = 1", "ns in (1,2)"] {
            for fields in ["id, g", "id, s, g"] {
                for order in ["asc", "desc"] {
                    let suffix = format!(" where {predicate} order by g {order} limit 3");
                    let sql = format!("select {fields} from t_merge_expr force index(ix){suffix}");
                    let text = format!("{:?}", plan(&mut session, &sql));
                    assert!(!text.contains("TopN") && !text.contains("Sort"), "partitioned={partitioned}: {sql}\n{text}");
                    assert!(text.contains("keep order:true"), "partitioned={partitioned}: {sql}\n{text}");
                    let reader = if fields == "id, g" { "IndexReader" } else { "IndexLookUp" };
                    assert!(text.contains(reader), "partitioned={partitioned}: {sql}\n{text}");
                    let want = rows(&mut session, &format!("select {fields} from t_merge_expr ignore index(ix){suffix}"));
                    assert_eq!(rows(&mut session, &sql), want, "partitioned={partitioned}: {sql}");
                }
            }
        }
    }
}

