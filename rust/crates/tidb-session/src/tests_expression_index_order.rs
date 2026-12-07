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

//! Ordering over virtual generated columns and expression indexes: Go's
//! TopN pushdown guards (`containVirtualColumn`) and master dbbbaf900ca's
//! `TestExpressionIndexMergeSort`.

use crate::tests_support::*;
use crate::*;

fn plan(session: &mut Session, sql: &str) -> Vec<Vec<String>> {
    row_text(session.run(&format!("explain format='brief' {sql}")))
}

fn rows(session: &mut Session, sql: &str) -> Vec<Vec<String>> {
    row_text(session.run(sql))
}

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
