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

//! Go `pkg/executor/executor_failpoint_test.go` (`TestIssue21441`), on the
//! mock store through the session, as Go's testkit runs it.

use crate::support::testkit::*;

/// Go `TestIssue21441`: no more children are in flight than the union's
/// concurrency. Go enables the pre-move path `executor/union/issue21441`,
/// which no site reads; this enables the site's own path. Go's
/// `InitChunkSize = MaxChunkSize = 1` is the chunk-size failpoints here
/// (the variables' minimums are higher).
#[test]
fn test_issue21441() {
    let _issue = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/unionexec/issue21441", "return");
    let _init_cap = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/internal/exec/initCap", "return(1)");
    let _max_chunk_size =
        tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/internal/exec/maxChunkSize", "return(1)");
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t(a int)");
    tk.must_exec("insert into t values(1),(2),(3)");
    let sql = "select a from t union all select a from t union all select a from t union all select a from t \
               union all select a from t union all select a from t union all select a from t union all select a from t";
    let mut expected = Vec::new();
    for value in ["1", "2", "3"] {
        expected.extend(std::iter::repeat_n(value, 8));
    }
    tk.must_query(sql).sort().check(expected);
}
