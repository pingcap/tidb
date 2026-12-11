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

//! Go `pkg/ddl/db_integration_test.go`.

use crate::support::testkit::TestKit;

/// Go `TestDDLLastInfo`: `@@tidb_last_ddl_info` carries the last DDL and
/// its sequence number, which an owner change resets.
#[test]
fn test_ddl_last_info() {
    let mut tk = TestKit::new();
    tk.must_exec("use test;");
    let last_ddl_sql = "select json_extract(@@tidb_last_ddl_info, '$.query'), json_extract(@@tidb_last_ddl_info, '$.seq_num')";
    tk.must_query(last_ddl_sql).check(["\"\" 0"]);
    tk.must_exec("create table t(a int)");
    let res = tk.must_query(last_ddl_sql);
    assert_eq!(res.rows().len(), 1);
    assert_eq!(res.rows()[0][0], "\"create table t(a int)\"");
    let first_sequence: i64 = res.rows()[0][1].parse().unwrap();

    let mut tk2 = tk.new_tk();
    tk2.must_exec("use test;");
    tk.must_exec("create table t2(a int)");
    tk.must_query(last_ddl_sql)
        .check([format!("\"create table t2(a int)\" {}", first_sequence + 1)]);

    tk.must_exec("drop table t, t2");
    tk.must_query(last_ddl_sql)
        .check([format!("\"drop table t, t2\" {}", first_sequence + 3)]);

    // owner change, sequence will be reset
    let (closed_tx, closed_rx) = std::sync::mpsc::channel();
    let closed_tx = std::sync::Mutex::new(Some(closed_tx));
    let _closed = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterSchedulerClose",
        move |_| {
            if let Some(tx) = closed_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
        },
    );
    let owner = tk
        .session()
        .ddl_for_test()
        .owner_manager()
        .expect("the DDL's owner manager");
    owner
        .resign_owner(&tidb_owner::Context::background())
        .unwrap();
    closed_rx.recv().unwrap();
    tk.must_exec("create table t(a int)");
    tk.must_query(last_ddl_sql)
        .check(["\"create table t(a int)\" 1"]);
}
