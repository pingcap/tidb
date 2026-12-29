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

//! Go `pkg/planner/core/casetest/integration_test.go`.

use crate::support::testkit::TestKit;

/// Go `TestFixControl43817`: the optimizer refuses to evaluate an
/// uncorrelated subquery, which names no reason to skip the plan cache.
#[test]
fn test_fix_control43817() {
    const QUERY: &str = "select * from t1 where t1.a > (select max(a) from t2)";
    const REFUSED: &str =
        "evaluate non-correlated sub-queries during optimization phase is not allowed by fix-control 43817";
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t1 (a int)");
    tk.must_exec("create table t2 (a int)");
    tk.must_query(QUERY).check_empty();
    tk.must_exec(&format!("prepare p from '{QUERY}'"));
    tk.must_exec("set tidb_opt_fix_control='43817:on'");
    tk.must_contain_err_msg(QUERY, REFUSED);
    tk.must_contain_err_msg("execute p", REFUSED);
    let error = format!("Error 1105 {REFUSED}");
    tk.must_query("show warnings").check([error.as_str()]);
    tk.must_exec("set tidb_opt_fix_control='43817:off'");
    tk.must_query(QUERY).check_empty();
}
