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

//! Go `pkg/ddl/index_modify_test.go` (`TestAnalyzeOwnerResignNoReRun`), on
//! the mock store through the session, as Go's testkit runs it.

use crate::support::testkit::*;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex};

/// Go `TestAnalyzeOwnerResignNoReRun`: a write conflict on the job row after
/// the ADD INDEX's analyze finished does not run the analyze again.
#[test]
fn test_analyze_owner_resign_no_re_run() {
    let mut tk = TestKit::new_with_schema_lease(std::time::Duration::from_millis(600));
    tk.must_exec("use test");
    tk.must_exec("set @@tidb_stats_update_during_ddl = 1");
    tk.must_exec("drop table if exists t_analyze_owner_resign");
    tk.must_exec("create table t_analyze_owner_resign (c1 int, c2 int, key(c2))");
    for i in 0..10 {
        tk.must_exec(&format!(
            "insert into t_analyze_owner_resign values ({i}, {i})"
        ));
    }

    let call_count = Arc::new(AtomicI32::new(0));
    let calls = call_count.clone();
    let _before = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeAnalyzeTable",
        move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
        },
    );
    let resigned_flag = Arc::new(AtomicI32::new(0));
    let resigned = resigned_flag.clone();
    let tk2 = Mutex::new(tk.new_tk());
    let done: Arc<tidb_ddl::cluster_ddl::AnalyzeTableDone> =
        Arc::new(move |job: &tidb_model::Job| {
            if resigned_flag
                .compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                let mut tk2 = tk2.lock().unwrap();
                tk2.must_exec("use test");
                // Simulate write-conflict on ddl job table.
                tk2.must_exec(&format!(
                    "update mysql.tidb_ddl_job set processing = 0 where job_id = {}",
                    job.id
                ));
                tk2.must_exec(&format!(
                    "update mysql.tidb_ddl_job set processing = 1 where job_id = {}",
                    job.id
                ));
            }
        });
    let _done = tidb_failpoint::enable_call_ref_for_test(
        "github.com/pingcap/tidb/pkg/ddl/analyzeTableDone",
        done,
    );

    tk.must_exec("alter table t_analyze_owner_resign add index idx_c2(c2)");
    assert_eq!(
        1,
        call_count.load(Ordering::SeqCst),
        "analyze should not be re-run after owner resigns"
    );
    // The write conflict was simulated (Go's test would pass without it).
    assert_eq!(1, resigned.load(Ordering::SeqCst));
}
