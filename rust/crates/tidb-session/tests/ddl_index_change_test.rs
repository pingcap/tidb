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

//! Go `pkg/ddl/index_change_test.go` (`TestAddIndexRowCountUpdate`), on the
//! mock store through the session, as Go's testkit runs it.

use crate::support::testkit::*;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Go `TestAddIndexRowCountUpdate`: while the txn backfill's last task is
/// held after it finished, `ADMIN SHOW DDL JOBS` already shows the job's
/// row count (the progress updater, every `updateProgressIntervalInMs`).
#[test]
fn test_add_index_row_count_update() {
    // Go `TestAddIndexRowCountUpdate` skips on the NextGen kernel (`if kerneltype.IsNextGen() {`).
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (c1 int primary key, c2 int)");
    tk.must_exec("insert t values (1, 1), (2, 2), (3, 3);");
    tk.must_exec("set @@tidb_ddl_reorg_worker_cnt = 1;");
    tk.must_exec("set global tidb_ddl_enable_fast_reorg = 0;");
    tk.must_exec("set global tidb_enable_dist_task = 0;");

    let job_id = Arc::new(AtomicI64::new(0));
    let (backfill_done_tx, backfill_done) = std::sync::mpsc::sync_channel::<()>(1);
    let (row_cnt_updated_tx, row_cnt_updated) = std::sync::mpsc::sync_channel::<()>(1);
    let backfill_done_tx = Mutex::new(backfill_done_tx);
    let row_cnt_updated = Mutex::new(row_cnt_updated);
    let _interval = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/updateProgressIntervalInMs",
        "return(50)",
    );
    let recorded = job_id.clone();
    let _handled = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterHandleBackfillTask",
        move |id| {
            recorded.store(
                *id.downcast_mut::<i64>().expect("the job ID"),
                Ordering::SeqCst,
            );
            let _ = backfill_done_tx.lock().unwrap().try_send(());
            let _ = row_cnt_updated.lock().unwrap().recv();
        },
    );
    let mut tk2 = tk.new_tk();
    let watcher = std::thread::spawn(move || {
        let _updated = OnDrop(Some(row_cnt_updated_tx));
        backfill_done.recv().unwrap();
        tk2.must_exec("use test");
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            let rs = tk2.must_query("admin show ddl jobs 1;");
            let row = &rs.rows()[0];
            assert_eq!(
                row[0].parse::<i64>().unwrap(),
                job_id.load(Ordering::SeqCst)
            );
            if row[7].parse::<i64>().unwrap() > 0 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the row count is never updated: {row:?}"
            );
            std::thread::sleep(Duration::from_millis(60));
        }
    });
    tk.must_exec("alter table t add index idx(c2);");
    watcher.join().unwrap();
    tk.must_exec("set global tidb_ddl_enable_fast_reorg = default;");
    tk.must_exec("set global tidb_enable_dist_task = default;");
}

/// Go's `defer func() { rowCntUpdated <- struct{}{} }()`.
struct OnDrop(Option<std::sync::mpsc::SyncSender<()>>);

impl Drop for OnDrop {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}
