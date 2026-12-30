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

//! Go `pkg/ddl/job_scheduler_testkit_test.go` (`TestDDLScheduling`,
//! `TestDDLReorgTaskConcurrencyLimit`), on the
//! mock store through the session, as Go's testkit runs it.

use crate::support::testkit::*;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

/// Go `TestDDLScheduling`: ten DDLs submitted while the scheduler waits,
/// delivered in an order that never interleaves two jobs over one table
/// (`mockRunJobTime` stretches every step so they overlap).
#[test]
fn test_ddl_scheduling() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("CREATE TABLE e (id INT NOT NULL) PARTITION BY RANGE (id) (PARTITION p1 VALUES LESS THAN (50), PARTITION p2 VALUES LESS THAN (100));");
    tk.must_exec("CREATE TABLE e2 (id INT NOT NULL);");
    tk.must_exec("CREATE TABLE e3 (id INT NOT NULL);");

    let ddl_jobs = [
        "alter table e2 add index idx(id)",
        "alter table e2 add index idx1(id)",
        "alter table e2 add index idx2(id)",
        "create table e5 (id int)",
        "ALTER TABLE e EXCHANGE PARTITION p1 WITH TABLE e2;",
        "alter table e add index idx(id)",
        "alter table e add partition (partition p3 values less than (150))",
        "create table e4 (id int)",
        "alter table e3 add index idx1(id)",
        "ALTER TABLE e EXCHANGE PARTITION p1 WITH TABLE e3;",
    ];

    let sessions = Mutex::new(Some((0..ddl_jobs.len()).map(|_| tk.new_tk()).collect::<Vec<_>>()));
    let counter = Mutex::new(tk.new_tk());
    let runs = Arc::new(Mutex::new(Vec::new()));
    let (done_tx, done_rx) = tidb_goruntime::chan::bounded(1);
    let done_tx = Mutex::new(Some(done_tx));
    let submitted = runs.clone();
    let _load = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeLoadAndDeliverJobs",
        move |_| {
            // Go `once.Do`.
            let Some(sessions) = sessions.lock().unwrap().take() else {
                return;
            };
            for (i, (mut tk, job)) in sessions.into_iter().zip(ddl_jobs).enumerate() {
                submitted.lock().unwrap().push(std::thread::spawn(move || {
                    tk.must_exec("use test");
                    tk.must_exec("set @@tidb_enable_exchange_partition=1");
                    let _ = tk.exec(job);
                }));
                loop {
                    tidb_goruntime::proc::sleep(std::time::Duration::from_millis(100));
                    let jobs = counter.lock().unwrap().must_query("select count(*) from mysql.tidb_ddl_job");
                    if jobs.rows()[0][0] == (i + 1).to_string() {
                        break;
                    }
                }
            }
            let _ = done_tx.lock().unwrap().take().unwrap().send(());
        },
    );

    let record = Arc::new(Mutex::new(Vec::new()));
    let recorded = record.clone();
    let _delivery = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeDeliveryJob", move |job| {
        // Record the job schedule order.
        recorded.lock().unwrap().push(job.downcast_mut::<tidb_model::Job>().unwrap().id);
    });
    let _run_time = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockRunJobTime", "return(true)");

    done_rx.recv_timeout(std::time::Duration::from_secs(300)).expect("every job is submitted");
    for run in std::mem::take(&mut *runs.lock().unwrap()) {
        run.join().unwrap();
    }

    let mut record = record.lock().unwrap().clone();
    // Sort all the job id: map the job id to the DDL sequence.
    let mut sorted_ids = record.clone();
    sorted_ids.sort_unstable();
    sorted_ids.dedup();
    assert_eq!(ddl_jobs.len(), sorted_ids.len(), "{record:?}");
    assert_eq!(ddl_jobs.len(), record.len(), "{record:?}");
    for id in &mut record {
        *id = sorted_ids.binary_search(id).unwrap() as i64;
    }

    check(&record, &[0, 1, 2]);
    check(&record, &[0, 4]);
    check(&record, &[1, 4]);
    check(&record, &[2, 4]);
    check(&record, &[4, 5]);
    check(&record, &[4, 6]);
    check(&record, &[4, 9]);
    check(&record, &[5, 6]);
    check(&record, &[5, 9]);
    check(&record, &[6, 9]);
    check(&record, &[8, 9]);
}

/// Go `check`: no cross between `ids` in `record`. E.g. for `[1, 2]`, every
/// `1` is before every `2`, or after.
fn check(record: &[i64], ids: &[i64]) {
    // `have` is true if an `i` is before any `j`, false if a `j` is before any `i`.
    let have = |i: i64, j: i64| -> bool {
        for &id in record {
            if id == i {
                return true;
            }
            if id == j {
                return false;
            }
        }
        panic!("should not reach here {record:?}");
    };
    // `all` checks that every `i` is before every `j`.
    let all = |i: i64, j: i64| {
        let mut meet = false;
        for &id in record {
            if id == j {
                meet = true;
            }
            assert!(!(meet && id == i), "{record:?}");
        }
    };
    for i in 0..ids.len() - 1 {
        for j in i + 1..ids.len() {
            if have(ids[i], ids[j]) {
                all(ids[i], ids[j]);
            } else {
                all(ids[j], ids[i]);
            }
        }
    }
}

/// Go `TestDDLReorgTaskConcurrencyLimit`.
#[test]
fn test_ddl_reorg_task_concurrency_limit() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
    if tidb_config_kerneltype::is_next_gen() {
        // Next-gen schedules add index jobs on the background worker pool.
        return;
    }
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    let default_limit = (std::thread::available_parallelism().map_or(1, |n| n.get()) / 4).clamp(1, 10);
    let total = default_limit + 2;
    for i in 0..total {
        tk.must_exec(&format!("create table t{i} (a int)"));
    }

    // Count dispatch synchronously in the scheduler and hold each worker
    // before its first transaction.
    let dispatched = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&dispatched);
    let _delivery = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeDeliveryJob", move |job| {
        if job.downcast_mut::<tidb_model::Job>().unwrap().type_ == tidb_model::ActionType::ACTION_ADD_INDEX {
            count.fetch_add(1, SeqCst);
        }
    });
    let (release, released) = tidb_goruntime::chan::bounded::<()>(1);
    let _transit = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep", move |arg| {
        let held = {
            let job = arg.downcast_mut::<tidb_model::JobW>().unwrap().job.as_ref().unwrap().read();
            job.type_ == tidb_model::ActionType::ACTION_ADD_INDEX && job.is_queueing()
        };
        if held {
            let _ = released.recv();
        }
    });
    let workers: Vec<_> = (0..total)
        .map(|i| {
            let mut worker = tk.new_tk();
            std::thread::spawn(move || worker.must_exec(&format!("alter table test.t{i} add index idx(a)")))
        })
        .collect();
    tidb_goruntime::testify::eventuallyf(|| {
        tk.must_query("select count(*) from mysql.tidb_ddl_job where reorg = 1").rows()[0][0] == total.to_string()
    }, std::time::Duration::from_secs(10), std::time::Duration::from_millis(10), "every index job is queued");
    // A later general DDL can finish only after the scheduler has considered
    // the earlier index jobs.
    tk.must_exec("create table at_default (a int)");
    assert_eq!(dispatched.load(SeqCst), default_limit);

    tk.must_exec(&format!("set global tidb_ddl_reorg_task_concurrency_limit = {}", default_limit + 1));
    tidb_goruntime::testify::eventuallyf(|| dispatched.load(SeqCst) == default_limit + 1, std::time::Duration::from_secs(10), std::time::Duration::from_millis(10), "a higher limit admits one more job");

    tk.must_exec("set global tidb_ddl_reorg_task_concurrency_limit = 0");
    tk.must_exec("create table after_reset (a int)");
    // The job leaves the queue before the worker returns. Wait for its slot
    // to be free.
    let returned = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&returned);
    let _returned = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterDDLWorkerReturned", move |reorg| {
        if *reorg.downcast_mut::<bool>().unwrap() {
            seen.store(true, SeqCst);
        }
    });
    release.send(()).unwrap();
    tidb_goruntime::testify::eventuallyf(|| returned.load(SeqCst), std::time::Duration::from_secs(10), std::time::Duration::from_millis(10), "the released worker returns");
    // The default number of jobs are still running, so the free slot must
    // stay idle.
    tk.must_exec("create table after_completion (a int)");
    assert_eq!(dispatched.load(SeqCst), default_limit + 1);
    // Dropping below the default limit must admit the last job without
    // another SET GLOBAL.
    release.send(()).unwrap();
    tidb_goruntime::testify::eventuallyf(|| dispatched.load(SeqCst) == total, std::time::Duration::from_secs(10), std::time::Duration::from_millis(10), "the last job is admitted");
    drop(release);
    for worker in workers {
        worker.join().unwrap();
    }
}

/// Go `TestLoadDDLDistributeVars`' task limits
/// (`pkg/executor/test/ddl/ddl_test.go`).
#[test]
fn test_load_ddl_distribute_vars() {
    use std::sync::atomic::Ordering::SeqCst;
    use tidb_vardef::{DDL_REORG_TASK_CONCURRENCY_LIMIT as DDL_LIMIT, DXF_TASK_CONCURRENCY_LIMIT as DXF_LIMIT};
    let names = ["tidb_ddl_reorg_task_concurrency_limit", "tidb_dxf_task_concurrency_limit"];
    if tidb_config_kerneltype::is_next_gen() {
        for name in names {
            assert!(tidb_variable::sysvar::get_sys_var(name).is_none(), "{name}");
        }
        return;
    }
    let mut tk = TestKit::new();
    let limits = "select @@global.tidb_ddl_reorg_task_concurrency_limit, @@global.tidb_dxf_task_concurrency_limit";
    assert_eq!(tk.must_query(limits).rows(), [["0", "0"]]);
    for name in names {
        tk.must_exec_to_err(&format!("set session {name} = 64"));
        tk.must_get_err_code(&format!("set global {name} = invalid_val"), 1232);
    }
    tk.must_exec("set global tidb_ddl_reorg_task_concurrency_limit = 128");
    assert_eq!((DDL_LIMIT.load(SeqCst), DXF_LIMIT.load(SeqCst)), (128, 0));
    tk.must_exec("set global tidb_dxf_task_concurrency_limit = 1000");
    assert_eq!(tk.must_query(limits).rows(), [["128", "1000"]]);
    tk.must_exec("set global tidb_ddl_reorg_task_concurrency_limit = 129");
    tk.must_exec("set global tidb_dxf_task_concurrency_limit = 1001");
    assert_eq!(tk.must_query(limits).rows(), [["128", "1000"]]);
    tk.must_exec("set global tidb_ddl_reorg_task_concurrency_limit = 0");
    assert_eq!((DDL_LIMIT.load(SeqCst), DXF_LIMIT.load(SeqCst)), (0, 1000));
    tk.must_exec("set global tidb_dxf_task_concurrency_limit = default");
    assert_eq!(DXF_LIMIT.load(SeqCst), 0);
}
