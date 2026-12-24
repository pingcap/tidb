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

use tidb_session::testkit::TestKit;

/// A hash aggregate that returns one real row is not an aggregate over an
/// empty input: Apply must run its correlated subquery for that row.
#[test]
fn apply_runs_its_subquery_for_a_single_row_hash_agg() {
    let mut tk = TestKit::new();
    tk.must_exec("create table sums (id int primary key, c int, d decimal(10,2))");
    tk.must_exec("insert into sums values (1,7,3.50),(2,7,5.50),(1001,9,null)");
    tk.must_exec("create table e2 (a int)");
    tk.must_exec("insert into e2 values (5),(8),(10),(12)");

    for concurrency in [5, 1] {
        tk.must_exec(&format!(
            "set tidb_hashagg_partial_concurrency={concurrency}, tidb_hashagg_final_concurrency={concurrency}"
        ));
        for (expr, expected) in [("distinct c", "3"), ("count(*)", "4"), ("sum(d)", "2")] {
            let sql = format!(
                "select (select count(1) from e2 where e2.a > x.s)
                 from (select /*+ HASH_AGG() */ {expr} as s from sums where id between 1 and 1000) x"
            );
            let plan = tk.must_query(&format!("explain {sql}"));
            let rows = plan.rows();
            assert!(rows.iter().any(|row| row[0].contains("Apply_")), "{rows:?}");
            assert!(
                rows.iter().any(|row| row[0].contains("HashAgg_") && row[0].contains("(Build)")),
                "{rows:?}"
            );
            assert_eq!(
                tk.must_query(&sql).rows(),
                [vec![expected.to_string()]],
                "concurrency {concurrency}: {sql}"
            );
        }
    }
}
