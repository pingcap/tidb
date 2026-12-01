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

//! Go `pkg/session/test/txn/txn_test.go` (Go master 727915525b9), the
//! tests on `tidb_session::testkit`.

use crate::testkit::TestKit;

/// Go `TestCommitTSOrderCheck`: a commit reported a minute in the future
/// (`mockFutureCommitTS`) makes the session's next transaction start before
/// its last commit, which `ActivateTxn` refuses.
#[test]
fn test_commit_ts_order_check() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(id int)");
    tk.must_exec("begin");
    let current_ts: u64 = tk.must_query("select @@tidb_current_ts").rows()[0][0].parse().unwrap();
    tk.must_exec("rollback");
    // Go `oracle.GoTimeToTS(oracle.GetTimeFromTS(currentTS).Add(time.Minute))`.
    let ts = ((current_ts >> 18) + 60_000) << 18;
    let _future = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/session/mockFutureCommitTS",
        &format!("return({ts})"),
    );
    tk.must_exec("insert into t values(123)");
    let error = tk.exec_to_err("select * from t").expect("the next transaction starts before the last commit");
    // Go `require.Regexp(..., "start_ts:\d+ is before session last_commit_ts:%d")`.
    let start = error.message.find("start_ts:").expect("a start_ts") + "start_ts:".len();
    let digits = error.message[start..].chars().take_while(char::is_ascii_digit).count();
    assert!(
        digits > 0 && error.message[start + digits..].starts_with(&format!(" is before session last_commit_ts:{ts}")),
        "{}",
        error.message
    );
}
