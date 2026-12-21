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

/// Sessions on goroutines committing across regions at once: a shard's
/// synchronous send parks its goroutine inside a scoped client future (the
/// prewrite fan-out's trace and cancellation scopes). Those scopes are the
/// goroutine's; as tokio task-locals they were left in the worker thread
/// for the next goroutine, whose statements then failed with "context
/// canceled" (another commit's cancelled fork) and whose commits wrapped
/// another commit's trace context, a chain that grew with every commit.
#[test]
fn goroutine_sessions_committing_across_regions_keep_their_own_client_scopes() {
    let store = crate::domain::mock_store::MockStoreDomain::create().unwrap();
    let mut setup = store.new_session().unwrap();
    setup.run("use test").unwrap();
    setup.run("create table t (id int primary key, k int, c int, key k (k))").unwrap();
    for id in 1..=50 {
        setup.run(&format!("insert into t values ({id}, {id}, {id})")).unwrap();
    }
    setup.run("split table t by (10),(20),(30),(40)").unwrap();
    setup.run("split table t index k between (0) and (100000) regions 5").unwrap();
    let workers: Vec<_> = (0..8i64)
        .map(|w| {
            let store = store.clone();
            tidb_goruntime::go::spawn(move || {
                let mut session = store.new_session().unwrap();
                session.run("use test").unwrap();
                let prepared = session.prepare_stmt("update t set k = k + 1 where id = ?").unwrap();
                let mut failures = 0;
                for i in 0..400i64 {
                    let values = [tidb_param::PreparedValue::SignedLongLong(1 + (i * 7 + w) % 10)];
                    if let Err(error) = session.execute_prepared_stmt(&prepared, &values) {
                        eprintln!("statement failed: {error}");
                        failures += 1;
                    }
                }
                failures
            })
        })
        .collect();
    let failures: i32 = workers.into_iter().map(|worker| worker.join().unwrap()).sum();
    assert_eq!(failures, 0);
}
