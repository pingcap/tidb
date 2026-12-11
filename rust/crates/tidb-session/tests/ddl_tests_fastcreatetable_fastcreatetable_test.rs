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

//! Go `pkg/ddl/tests/fastcreatetable/fastcreatetable_test.go`.

use std::sync::Mutex;
use std::time::Duration;

use crate::support::testkit::TestKit;

/// Go `TestSwitchFastCreateTable`.
#[test]
fn test_switch_fast_create_table() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    tk.must_query("show global variables like 'tidb_enable_fast_create_table'")
        .check(["tidb_enable_fast_create_table ON"]);

    tk.must_exec("create database db1;");
    tk.must_exec("create database db2;");
    tk.must_exec("create table db1.tb1(id int);");
    tk.must_exec("create table db1.tb2(id int);");
    tk.must_exec("create table db2.tb1(id int);");

    tk.must_exec("set global tidb_enable_fast_create_table=ON");
    tk.must_query("show global variables like 'tidb_enable_fast_create_table'")
        .check(["tidb_enable_fast_create_table ON"]);

    tk.must_exec("set global tidb_enable_fast_create_table=0");
    tk.must_query("show global variables like 'tidb_enable_fast_create_table'")
        .check(["tidb_enable_fast_create_table OFF"]);

    tk.must_get_err_msg(
        "set global tidb_enable_fast_create_table='wrong'",
        "[variable:1231]Variable 'tidb_enable_fast_create_table' can't be set to the value of 'wrong'",
    );
}

/// Go `TestDDL`.
#[test]
fn test_ddl() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    tk.must_exec("set global tidb_enable_fast_create_table=ON");

    tk.must_exec("create database db");
    // Create Table
    tk.must_exec("create table db.tb1(id int)");
    tk.must_exec("create table db.tb2(id int)");
    // create table twice
    tk.must_get_err_msg(
        "create table db.tb1(id int)",
        "[schema:1050]Table 'db.tb1' already exists",
    );

    // Truncate Table
    tk.must_exec("truncate table db.tb1");

    // Drop Table
    tk.must_exec("drop table db.tb1");

    // Rename Table
    tk.must_exec("rename table db.tb2 to db.tb3");

    // Drop Database
    tk.must_exec("drop database db");

    // create again
    tk.must_exec("create database db");
    // Create Table
    tk.must_exec("create table db.tb1(id int)");
    tk.must_exec("create table db.tb2(id int)");
}

/// Go `ddl.GetAllDDLJobs`: the queued jobs' types, in job order.
fn all_ddl_job_types(tk: &mut TestKit) -> Vec<tidb_model::ActionType> {
    tk.must_query("select job_meta from mysql.tidb_ddl_job order by job_id")
        .rows()
        .iter()
        .map(|row| {
            let mut job = tidb_model::Job::default();
            job.decode(row[0].as_bytes()).expect("a stored job");
            job.type_
        })
        .collect()
}

/// Go `require.Eventually` every 100ms for 10s.
fn eventually(mut condition: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(
            std::time::Instant::now() < deadline,
            "the condition never held"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Go `TestMergedJob`: CREATE TABLE jobs queued together are merged into
/// one CREATE TABLES job, which fails or succeeds as a whole.
#[test]
fn test_merged_job() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set global tidb_enable_fast_create_table=ON");

    let (start_tx, start_rx) = std::sync::mpsc::channel::<()>();
    let start_rx = Mutex::new(start_rx);
    let _schedule = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeLoadAndDeliverJobs",
        move |_| {
            // Go `<-startSchedule`: blocks until the channel is closed.
            let _ = start_rx.lock().unwrap().recv();
        },
    );

    std::thread::scope(|scope| {
        // this job will be run first.
        let mut tk1 = tk.new_tk();
        scope.spawn(move || {
            tk1.must_exec("use test");
            tk1.must_exec("create table t(a int)");
        });
        eventually(|| all_ddl_job_types(&mut tk).len() == 1);

        // below 2 jobs are merged into 1, they will fail together.
        let got_job = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/afterGetJobFromLimitCh",
            |ch| {
                let ch = ch
                    .downcast_mut::<tidb_ddl::LimitJobCh>()
                    .expect("the submit channel");
                let deadline = std::time::Instant::now() + Duration::from_secs(10);
                while ch.len() != 1 {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "the second job never queued"
                    );
                    std::thread::sleep(Duration::from_millis(100));
                }
            },
        );
        let mut tk1 = tk.new_tk();
        scope.spawn(move || {
            tk1.must_exec("use test");
            tk1.must_exec_to_err(
                "create table t1(id int AUTO_INCREMENT, c int) AUTO_INCREMENT 1000",
            );
        });
        let mut tk1 = tk.new_tk();
        scope.spawn(move || {
            tk1.must_exec("use test");
            tk1.must_exec_to_err("create table t(a int)");
        });
        eventually(|| {
            let types = all_ddl_job_types(&mut tk);
            types.len() == 2 && types[1] == tidb_model::ActionType::ACTION_CREATE_TABLES
        });
        drop(got_job);

        // below 2 jobs are merged into the third group, they will succeed together.
        let got_job = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/afterGetJobFromLimitCh",
            |ch| {
                let ch = ch
                    .downcast_mut::<tidb_ddl::LimitJobCh>()
                    .expect("the submit channel");
                let deadline = std::time::Instant::now() + Duration::from_secs(10);
                while ch.len() != 1 {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "the second job never queued"
                    );
                    std::thread::sleep(Duration::from_millis(100));
                }
            },
        );
        let mut tk1 = tk.new_tk();
        scope.spawn(move || {
            tk1.must_exec("use test");
            tk1.must_exec("create table t1(id int AUTO_INCREMENT, c int) AUTO_INCREMENT 100");
        });
        let mut tk1 = tk.new_tk();
        scope.spawn(move || {
            tk1.must_exec("use test");
            tk1.must_exec("create table t2(id int AUTO_INCREMENT, c int) AUTO_INCREMENT 100");
        });
        eventually(|| {
            let types = all_ddl_job_types(&mut tk);
            types.len() == 3 && types[2] == tidb_model::ActionType::ACTION_CREATE_TABLES
        });
        drop(got_job);

        // start to run the jobs
        drop(start_tx);
    });

    // Test the correctness of auto id after failed merge job 2
    tk.must_exec("insert into test.t1(c) values(1)");
    tk.must_query("select * from test.t1").check(["100 1"]);
}
