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

//! Go `pkg/ddl/tests/serial/serial_test.go` `TestRecoverTableByJobIDFail` /
//! `TestRecoverTableByTableNameFail` and
//! `pkg/executor/test/recovertest/recover_test.go` `TestFlashbackSchema`:
//! RECOVER and FLASHBACK over a failing step. Each test holds the serial
//! lock: the delete-range emulator switch is process-wide.

use crate::support::testkit::{serial, TestKit};

/// Go `mockGC`: the delete-range emulator stopped (a dropped table keeps its
/// rows), GC variables cleared; answers the safe point 48 hours back and the
/// statement that stores one, and restores the emulator on drop.
struct MockGc {
    origin: bool,
    time_before_drop: String,
}

const SAFE_POINT_SQL: &str =
    "INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('tikv_gc_safe_point', '{}', '') \
     ON DUPLICATE KEY UPDATE variable_value = '{}'";

impl MockGc {
    fn new(tk: &mut TestKit) -> Self {
        let origin = tidb_ddl_util::is_emulator_gc_enable();
        tidb_ddl_util::emulator_gc_disable();
        let time_before_drop = (chrono::Local::now() - chrono::Duration::hours(48))
            .format("%Y%m%d-%H:%M:%S %z")
            .to_string();
        tk.must_exec("delete from mysql.tidb where variable_name in ( 'tikv_gc_safe_point','tikv_gc_enable' )");
        Self {
            origin,
            time_before_drop,
        }
    }

    fn safe_point_sql(&self) -> String {
        SAFE_POINT_SQL.replace("{}", &self.time_before_drop)
    }
}

impl Drop for MockGc {
    fn drop(&mut self) {
        if self.origin {
            tidb_ddl_util::emulator_gc_enable();
        } else {
            tidb_ddl_util::emulator_gc_disable();
        }
    }
}

/// The recover step's commit fails once (`mockRecoverTableCommitErr` turns
/// on client-go's `mockCommitErrorOpt` after the table is back in meta); the
/// step runs again and the table comes back whole, with GC on again.
fn recover_with_a_commit_error(tk: &mut TestKit, recover_sql: impl FnOnce(&mut TestKit) -> String) {
    // Go `main_test.go`'s `tikv.EnableFailpoints()`: client-go evaluates
    // its own failpoints (`mockCommitError`) only once enabled.
    tikv_client::tikv::enable_failpoints();
    use std::sync::{Arc, Mutex};
    let steps = Arc::new(Mutex::new(Vec::new()));
    let counted = Arc::clone(&steps);
    let _hook = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep",
        move |arg| {
            let job = arg.downcast_mut::<tidb_model::Job>().unwrap();
            if job.type_ == tidb_model::ActionType::ACTION_RECOVER_TABLE {
                counted.lock().unwrap().push(job.schema_state);
                tidb_failpoint::enable("tikvclient/mockCommitError", "return(true)").unwrap();
                tidb_failpoint::enable(
                    "github.com/pingcap/tidb/pkg/ddl/mockRecoverTableCommitErr",
                    "return(true)",
                )
                .unwrap();
            }
        },
    );
    let sql = recover_sql(tk);
    tk.must_exec(&sql);
    tidb_failpoint::disable("tikvclient/mockCommitError");
    tidb_failpoint::disable("github.com/pingcap/tidb/pkg/ddl/mockRecoverTableCommitErr");
    // Not in Go's test: the step whose commit failed ran again from the
    // same schema state.
    let steps = steps.lock().unwrap().clone();
    assert!(
        steps.windows(2).any(|pair| pair[0] == pair[1]),
        "the recover step's commit failed once and the step ran again: {steps:?}"
    );

    // make sure enable GC after recover table.
    tk.must_query("select @@global.tidb_gc_enable").check(["1"]);
    // check recover table meta and data record.
    tk.must_query("select * from t_recover")
        .check(["1", "2", "3"]);
    // check recover table autoID.
    tk.must_exec("insert into t_recover values (4),(5),(6)");
    tk.must_query("select * from t_recover")
        .check(["1", "2", "3", "4", "5", "6"]);
}

/// Go `TestRecoverTableByJobIDFail`.
#[test]
fn test_recover_table_by_job_id_fail() {
    let _serial = serial();
    let mut tk = TestKit::new();
    tk.must_exec("create database if not exists test_recover");
    tk.must_exec("use test_recover");
    tk.must_exec("drop table if exists t_recover");
    tk.must_exec("create table t_recover (a int)");
    let gc = MockGc::new(&mut tk);

    tk.must_exec("insert into t_recover values (1),(2),(3)");
    tk.must_exec("drop table t_recover");

    let rows = tk.must_query("admin show ddl jobs").rows().to_vec();
    let row = &rows[0];
    assert_eq!(row[1], "test_recover");
    assert_eq!(row[3], "drop table");
    let job_id = row[0].clone();

    // enableGC first
    tk.must_exec("set @@global.tidb_gc_enable = 1");
    tk.must_exec(&gc.safe_point_sql());

    recover_with_a_commit_error(&mut tk, |_| format!("recover table by job {job_id}"));
}

/// Go `TestRecoverTableByTableNameFail`.
#[test]
fn test_recover_table_by_table_name_fail() {
    let _serial = serial();
    let mut tk = TestKit::new();
    tk.must_exec("create database if not exists test_recover");
    tk.must_exec("use test_recover");
    tk.must_exec("drop table if exists t_recover");
    tk.must_exec("create table t_recover (a int)");
    let gc = MockGc::new(&mut tk);

    tk.must_exec("insert into t_recover values (1),(2),(3)");
    tk.must_exec("drop table t_recover");

    // enableGC first
    tk.must_exec("set @@global.tidb_gc_enable = 1");
    tk.must_exec(&gc.safe_point_sql());

    recover_with_a_commit_error(&mut tk, |_| "recover table t_recover".to_owned());
}

/// Go `TestFlashbackSchema`.
#[test]
fn test_flashback_schema() {
    let _serial = serial();
    let _auto_id = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/meta/autoid/mockAutoIDChange",
        "return(true)",
    );
    let mut tk = TestKit::new();
    tk.must_exec("set @@global.tidb_ddl_error_count_limit = 2");
    tk.must_exec("create database if not exists test_flashback");
    tk.must_exec("use test_flashback");
    tk.must_exec("drop table if exists t_flashback");
    tk.must_exec("create table t_flashback (a int)");

    let gc = MockGc::new(&mut tk);

    // if GC safe point is not exists in mysql.tidb
    tk.must_get_err_msg(
        "flashback database db_not_exists",
        "can not get 'tikv_gc_safe_point'",
    );
    // Set GC safe point
    tk.must_exec(&gc.safe_point_sql());
    // Set GC enable.
    tk.must_exec("set @@global.tidb_gc_enable = 1");

    tk.must_exec("insert into t_flashback values (1),(2),(3)");
    tk.must_exec("drop database test_flashback");

    // even PD is down, the job can not be canceled for now.
    {
        let steps = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let counted = std::sync::Arc::clone(&steps);
        let _hook = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep",
            move |arg| {
                let job = arg.downcast_mut::<tidb_model::Job>().unwrap();
                if job.type_ == tidb_model::ActionType::ACTION_RECOVER_SCHEMA {
                    counted.lock().unwrap().push(job.schema_state);
                }
            },
        );
        let _clear = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/ddl/mockClearTablePlacementAndBundlesErr",
            "4*return()",
        );
        tk.must_exec("flashback database test_flashback");
        // Not in Go's test: the failing step ran again, four failures over
        // the error count limit of 2, and the job was not cancelled.
        let steps = steps.lock().unwrap().clone();
        assert!(
            steps
                .windows(5)
                .any(|run| run.iter().all(|state| *state == run[0])),
            "the step failed four times and ran a fifth: {steps:?}"
        );
    }

    // Test flashback database with db_not_exists name.
    tk.must_get_err_msg(
        "flashback database db_not_exists",
        "Can't find dropped database: db_not_exists in DDL history jobs",
    );
    tk.must_get_err_msg(
        "flashback database test_flashback to test_flashback2",
        "[schema:1007]Schema 'test_flashback' already been recover to 'test_flashback', can't be recover repeatedly",
    );

    // Test flashback database failed by there is already a new database with the same name.
    // If there is a new database with the same name, should return failed.
    tk.must_exec("create database db_flashback");
    tk.must_get_err_msg(
        "flashback schema db_flashback",
        "[schema:1007]Can't create database 'db_flashback'; database exists",
    );

    //  Test for flashback schema.
    tk.must_exec("drop database if exists test1");
    tk.must_exec("create database test1");
    tk.must_exec("use test1");
    tk.must_exec("create table t (a int)");
    tk.must_exec("create table t1 (a int)");
    tk.must_exec("insert into t values (1),(2),(3)");
    tk.must_exec("insert into t1 values (4),(5),(6)");
    tk.must_exec("drop database test1");
    tk.must_exec("flashback schema test1");
    tk.must_exec("use test1");
    tk.must_query("select a from t order by a")
        .check(["1", "2", "3"]);
    tk.must_query("select a from t1 order by a")
        .check(["4", "5", "6"]);
    tk.must_exec("drop database test1");
    tk.must_exec("flashback schema test1 to test2");
    tk.must_exec("use test2");
    tk.must_query("select a from t order by a")
        .check(["1", "2", "3"]);
    tk.must_query("select a from t1 order by a")
        .check(["4", "5", "6"]);

    tk.must_exec("drop database if exists t_recover");
    tk.must_exec("create database t_recover");
    tk.must_exec("drop database t_recover");

    // Recover without drop/create privilege.
    tk.must_exec("CREATE USER 'testflashbackschema'@'localhost';");
    let mut new_tk = tk.new_tk();
    new_tk.session().set_user(
        "testflashbackschema@localhost".to_owned(),
        "testflashbackschema@localhost".to_owned(),
    );
    // Go errno.ErrDBaccessDenied.
    new_tk.must_get_err_code("flashback database t_recover", 1044);

    // Got drop privilege, still failed.
    tk.must_exec("grant drop on *.* to 'testflashbackschema'@'localhost';");
    new_tk.must_get_err_code("flashback database t_recover", 1044);

    // Got create and drop privilege, execute success.
    tk.must_exec("grant create on *.* to 'testflashbackschema'@'localhost';");
    new_tk.must_exec("flashback schema t_recover");

    tk.must_exec("drop user 'testflashbackschema'@'localhost';");
}

/// Go `worker.removeRecoverGCDeleteRange` deletes the dropped table's
/// `mysql.gc_delete_range` rows in the step's own transaction
/// (`jobCtx.mustRollbackTxnOnError`): a recover step that fails after the
/// delete keeps them, so its retry still finds them. Not a Go test.
#[test]
fn a_failed_recover_step_keeps_the_delete_ranges() {
    use std::sync::{Arc, Mutex};
    let _serial = serial();
    let mut tk = TestKit::new();
    tk.must_exec("create database if not exists test_recover");
    tk.must_exec("use test_recover");
    tk.must_exec("drop table if exists t_recover");
    tk.must_exec("create table t_recover (a int)");
    let gc = MockGc::new(&mut tk);
    tk.must_exec("insert into t_recover values (1),(2),(3)");
    tk.must_exec("drop table t_recover");
    let job_id = tk.must_query("admin show ddl jobs").rows()[0][0].clone();
    let ranges = format!("select count(*) from mysql.gc_delete_range where job_id = {job_id}");
    assert_ne!(
        tk.must_query(&ranges).rows()[0][0],
        "0",
        "the drop left delete ranges"
    );
    tk.must_exec("set @@global.tidb_gc_enable = 1");
    tk.must_exec(&gc.safe_point_sql());

    let seen = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&seen);
    let observer = Mutex::new(tk.new_tk());
    let query = ranges.clone();
    let _hook = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep",
        move |arg| {
            let job = arg.downcast_mut::<tidb_model::Job>().unwrap();
            if job.type_ == tidb_model::ActionType::ACTION_RECOVER_TABLE {
                let count = observer.lock().unwrap().must_query(&query).rows()[0][0].clone();
                observed.lock().unwrap().push((job.schema_state, count));
            }
        },
    );
    {
        let _clear = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/ddl/mockClearTablePlacementAndBundlesErr",
            "1*return()",
        );
        tk.must_exec("recover table t_recover");
    }
    let seen = seen.lock().unwrap().clone();
    // The failed step and its retry both start with the ranges in place.
    let retried = seen
        .windows(2)
        .find(|pair| pair[0].0 == pair[1].0)
        .expect("the failed step ran again");
    assert_ne!(
        retried[1].1, "0",
        "the failed step's delete was rolled back: {seen:?}"
    );
    tk.must_query(&ranges).check(["0"]);
    tk.must_query("select * from t_recover")
        .check(["1", "2", "3"]);
}

/// Go `TestFlashbackClusterRejectedInNextGen` (`recover_test.go`, Go master
/// 872f496b83): next-gen refuses FLASHBACK CLUSTER before any job exists.
#[test]
fn test_flashback_cluster_rejected_in_next_gen() {
    if !tidb_config_kerneltype::is_next_gen() {
        // FLASHBACK CLUSTER is supported in classic
        return;
    }
    let mut tk = TestKit::new();
    let expected = tidb_variable::variable_errors::ERR_NOT_SUPPORTED_IN_NEXT_GEN
        .fast_gen_by_args(&["FLASHBACK CLUSTER".into()])
        .to_string();
    tk.must_get_err_msg("flashback cluster to timestamp ''", &expected);
    tk.must_get_err_msg("flashback cluster to tso 1", &expected);
    tk.must_query(&format!(
        "select job_id from mysql.tidb_ddl_job where type = {}",
        tidb_model::ActionType::ACTION_FLASHBACK_CLUSTER.0
    ))
    .check(std::iter::empty::<&str>());
    tk.must_query("admin show ddl jobs 100 where job_type = 'flashback cluster'")
        .check(std::iter::empty::<&str>());
}
