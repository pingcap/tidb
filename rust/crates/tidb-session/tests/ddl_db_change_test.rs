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

//! Go `pkg/ddl/db_change_test.go` (`TestParallelDDLBeforeRunDDLJob`), on
//! the mock store through the session, as Go's testkit runs it.

use crate::support::testkit::*;
use std::sync::Arc;
use tidb_goruntime::sync::Barrier;
use tidb_goruntime::sync::Mutex;

/// Go `TestParallelDDLBeforeRunDDLJob`: a session runs a DDL built on an
/// outdated information schema (another session's DDL finished after both
/// read the table) and is told the information schema changed.
#[test]
fn test_parallel_ddl_before_run_ddl_job() {
    let mut tk = TestKit::new_with_schema_lease(std::time::Duration::from_millis(200));
    tk.must_exec("create database test_db_state default charset utf8 default collate utf8_bin");
    tk.must_exec("use test_db_state");
    tk.must_exec("create table test_table (c1 int, c2 int default 1, index (c1))");

    // Create two sessions.
    let mut tk1 = tk.new_tk();
    tk1.must_exec("use test_db_state");
    let mut tk2 = tk.new_tk();
    tk2.must_exec("use test_db_state");

    // Make sure the two sessions get the same information schema before
    // executing DDL. After the first session executes its DDL, then the
    // second session executes its DDL.
    let session_to_start = Barrier::new(2);
    let (first_ddl_finished_tx, first_ddl_finished) = tidb_goruntime::chan::bounded::<()>(1);
    let first_ddl_finished = Mutex::new(first_ddl_finished);
    let first = tk1.connection_id();
    let hook: Arc<tidb_ddl::cluster_ddl::AfterGetSchemaAndTableByIdent> = Arc::new(move |ctx| {
        session_to_start.wait();
        if ctx.ddl_connection_id() != first {
            let _ = first_ddl_finished.lock().unwrap().recv();
        }
    });
    let _hook = tidb_failpoint::enable_call_ref_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterGetSchemaAndTableByIdent",
        hook,
    );

    tidb_goruntime::thread::scope(|scope| {
        scope.spawn(move || {
            tk1.must_exec("alter table test_table drop column c2");
            first_ddl_finished_tx.send(()).unwrap();
        });
        scope.spawn(move || {
            let err = tk2.must_exec_to_err("alter table test_table add column c2 int").to_string();
            assert!(err.contains("Information schema is changed"), "{err}");
        });
    });
}
