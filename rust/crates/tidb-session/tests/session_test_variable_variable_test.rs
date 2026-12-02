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

//! Go `pkg/session/test/variable/variable_test.go`, on the mock store
//! through the session, as Go's testkit runs it.

use crate::support::testkit::*;

/// Go `TestLastQueryInfo`: `mockRUConsumption` records the statement's
/// original SQL length as its RU consumption.
#[test]
fn test_last_query_info() {
    let _ru = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/executor/mockRUConsumption", "return()");
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t(a int, b int, index idx(a))");
    tk.must_exec("prepare stmt1 from 'select * from t'");
    tk.must_exec("execute stmt1");
    check_match(&mut tk, r#""ru_consumption":15"#);
    tk.must_exec("select a from t where a = 1");
    check_match(&mut tk, r#""ru_consumption":27"#);
    check_match(&mut tk, r#""ru_consumption":30"#);
}

fn check_match(tk: &mut TestKit, expected: &str) {
    let result = tk.must_query("select @@tidb_last_query_info;");
    let info = result.rows()[0][0].clone();
    assert!(info.contains(expected), "{info} has no {expected}");
}
