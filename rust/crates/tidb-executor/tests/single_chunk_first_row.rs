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

#[test]
fn single_chunk_first_row_matches_serial_across_types() {
    let mut tk = TestKit::new();
    tk.must_exec(
        "create table typed (id int primary key, s varchar(12) collate utf8mb4_general_ci,
        e enum('sky','red'), t set('blue','white'), b bit(4), d decimal(10,3)) charset=utf8mb4",
    );
    tk.must_exec(
        "insert into typed values
        (1,'Alpha','sky','blue',b'1001',12.150),
        (2,'ALPHA','red','white',b'0010',-1.003),
        (3,null,null,null,null,null),
        (4,'Beta','sky','white,blue',b'1001',12.150),
        (5,null,null,null,null,null),
        (6,'Alpha','sky','blue',b'1001',12.150)",
    );
    for (col, groups) in [("s", 3), ("e", 3), ("t", 4), ("b", 3), ("d", 3)] {
        let sql = format!("select distinct {col} from typed order by {col}");
        tk.must_exec("set tidb_hashagg_partial_concurrency=1, tidb_hashagg_final_concurrency=1");
        let serial = tk.must_query(&sql);
        assert_eq!(serial.rows().len(), groups, "{col}");
        tk.must_exec("set tidb_hashagg_partial_concurrency=3, tidb_hashagg_final_concurrency=3");
        let plan = tk.must_query(&format!("explain analyze {sql}"));
        // A coprocessor partial leaves a Final aggregate at the root.
        // SET stays at the root and exercises Complete instead.
        let partial = plan
            .rows()
            .iter()
            .any(|row| row[0].contains("HashAgg_") && row[3] == "cop[tikv]");
        assert_eq!(partial, col != "t", "{col}: {:?}", plan.rows());
        let root = plan
            .rows()
            .iter()
            .find(|row| row[0].contains("HashAgg_") && row[3] == "root")
            .expect("root hash aggregate");
        assert!(!root[5].contains("partial_worker:"), "{col}: {root:?}");
        assert_eq!(tk.must_query(&sql).rows(), serial.rows(), "{col}");
    }

    // Check the worker timing is observable when the aggregate stays parallel.
    let mixed =
        tk.must_query("explain analyze select s, count(*) from typed group by s order by s");
    assert!(
        mixed.rows().iter().any(|row| row[0].contains("HashAgg_")
            && row[3] == "root"
            && row[5].contains("partial_worker:")),
        "{:?}",
        mixed.rows()
    );
}

#[test]
fn apply_singleton_hashagg_runs_the_correlated_count() {
    let mut tk = TestKit::new();
    tk.must_exec("create table sums (id int primary key, c int, d decimal(10,2))");
    tk.must_exec("insert into sums values (1,7,3.50),(2,7,5.50),(1001,9,null)");
    tk.must_exec("create table e2 (a int)");
    tk.must_exec("insert into e2 values (5),(8),(10),(12)");

    // A single group from a short input and a builder-selected serial
    // aggregate are both real outer rows. A serial control alone can
    // mask the bug, so check the counts against the data.
    for concurrency in [5, 1] {
        tk.must_exec(&format!(
            "set tidb_hashagg_partial_concurrency={concurrency}, tidb_hashagg_final_concurrency={concurrency}"
        ));
        for (expr, expected) in [("distinct c", "3"), ("count(*)", "4"), ("sum(d)", "2")] {
            let sql = format!(
                "select (select count(1) from e2 where e2.a > x.s)
                 from (select /*+ HASH_AGG() */ {expr} as s from sums where id between 1 and 1000) x"
            );
            let plan = tk.must_query(&format!("explain analyze {sql}"));
            let rows = plan.rows();
            assert!(rows.iter().any(|r| r[0].contains("Apply_")), "{rows:?}");
            let outer = rows
                .iter()
                .find(|r| r[0].contains("HashAgg_") && r[0].contains("(Build)"))
                .unwrap_or_else(|| panic!("{rows:?}"));
            if expr == "distinct c" || concurrency == 1 {
                assert!(!outer[5].contains("partial_worker:"), "{rows:?}");
            }
            assert_eq!(
                tk.must_query(&sql).rows(),
                [vec![expected.to_string()]],
                "{concurrency}: {sql}"
            );
        }
    }
}
