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

//! A coprocessor request has a statement clock: Go's cop statement context
//! answers `StmtNowTsCacheKey` with `time.Now()`, so a pushed-down
//! TIME -> DATE cast (`ConvertToTimeWithTimestamp`) takes today's date.
//! Go master `tests/integrationtest/t/planner/core/casetest/integration.test`
//! (issue 62564).

use crate::testkit::TestKit;

#[test]
fn pushed_down_time_to_date_cast_reads_the_cop_statement_clock() {
    let mut tk = TestKit::new();
    tk.must_exec("CREATE TABLE test_62564(c0 DECIMAL)");
    tk.must_exec("INSERT INTO test_62564 VALUES (0)");
    let sql = "SELECT * FROM test_62564 WHERE CAST((CASE test_62564.c0 WHEN test_62564.c0 THEN CAST(test_62564.c0 AS TIME) ELSE NULL END ) AS DATE)";
    let explained = tk.must_query(&format!("explain format = 'brief' {sql}"));
    let plan = explained.rows();
    assert!(
        plan.iter().any(|row| row.iter().any(|cell| cell.contains("Selection")) && row.iter().any(|cell| cell == "cop[tikv]")),
        "the selection must reach the coprocessor: {plan:?}"
    );
    tk.must_query(sql).check(["0"]);
    tk.must_exec("SET @b = NULL");
    tk.must_exec("PREPARE prepare_query FROM 'SELECT * FROM test_62564 WHERE CAST((CASE test_62564.c0 WHEN test_62564.c0 THEN CAST(test_62564.c0 AS TIME) ELSE ? END ) AS DATE)'");
    tk.must_query("EXECUTE prepare_query USING @b").check(["0"]);
}
