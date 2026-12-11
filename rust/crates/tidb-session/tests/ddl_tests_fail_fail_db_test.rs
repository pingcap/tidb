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

//! Go `pkg/ddl/tests/fail/fail_db_test.go` (`TestRunDDLJobPanic`,
//! `TestRunDDLJobPanicEnableFastCreateTable`), on the mock store through the
//! session, as Go's testkit runs them; and `runOneJobStep`'s
//! `onRunOneJobStep` (Go `TestMultiSchemaChangePollJobCount`'s counter).

use crate::support::testkit::*;

/// Go compares `err.Error()`, "[ddl:8214]Cancelled DDL job"; the client
/// receives the message without the class prefix.
fn run_ddl_job_panic(fast_create_table: bool) {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    if fast_create_table {
        tk.must_exec("set global tidb_enable_fast_create_table=ON");
    }
    let _panic = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockPanicInRunDDLJob",
        r#"1*panic("panic test")"#,
    );
    let err = tk.must_exec_to_err("create table t(c1 int, c2 int)");
    assert_eq!(err.to_string(), "Cancelled DDL job");
    assert_eq!(err.code, 8214);
    if fast_create_table {
        tk.must_exec("set global tidb_enable_fast_create_table=default");
    }
}

/// Go `TestRunDDLJobPanicEnableFastCreateTable`.
#[test]
fn test_run_ddl_job_panic_enable_fast_create_table() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    run_ddl_job_panic(true);
}

/// Go `TestRunDDLJobPanic`: a panic in a job step is recovered and the job
/// cancelled.
#[test]
fn test_run_ddl_job_panic() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    run_ddl_job_panic(false);
}

/// Go `runOneJobStep`'s `onRunOneJobStep`: twice per step of a job that is
/// not a multi-schema change, once per multi-schema step plus twice per
/// sub-job step it runs.
#[test]
fn on_run_one_job_step_counts_job_steps() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (a int)");
    let steps = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&steps);
    let _steps = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/onRunOneJobStep",
        move |_| {
            seen.fetch_add(1, Ordering::SeqCst);
        },
    );
    // ADD COLUMN: none -> delete only -> write only -> write reorg -> public.
    tk.must_exec("alter table t add column b int");
    assert_eq!(steps.swap(0, Ordering::SeqCst), 8);
    // Go master testkit probe: 25 (the parent's steps once each, its
    // sub-jobs' steps twice each).
    tk.must_exec("alter table t add column c int, add column d int");
    assert_eq!(steps.load(Ordering::SeqCst), 25);
}

/// Go `TestHalfwayCancelOperations`' exchange-partition case: an error
/// after the partition IDs are swapped (`exchangePartitionErr`), past
/// `tidb_ddl_error_count_limit` 3, leaves both tables as they were.
#[test]
fn test_halfway_cancel_exchange_partition() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    tk.must_exec("create database cancel_job_db");
    tk.must_exec("use cancel_job_db");
    tk.must_exec("set @@global.tidb_ddl_error_count_limit = 3");
    {
        let _fp = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/ddl/exchangePartitionErr",
            "return(true)",
        );
        tk.must_exec("create table pt(a int) partition by hash (a) partitions 2");
        tk.must_exec("insert into pt values(1), (3), (5)");
        tk.must_exec("create table nt(a int)");
        tk.must_exec("insert into nt values(7)");
        tk.must_exec_to_err("alter table pt exchange partition p1 with table nt");

        tk.must_query("select * from pt")
            .sort()
            .check(["1", "3", "5"]);
        tk.must_query("select * from nt").check(["7"]);
        // Execute ddl statement reload schema.
        tk.must_exec("alter table pt comment 'pt'");
    }
    tk.must_exec("set @@global.tidb_ddl_error_count_limit = default");

    let mut tk = tk.new_tk();
    tk.must_exec("use cancel_job_db");
    // Test schema is correct.
    tk.must_exec("select * from pt");

    // clean up
    tk.must_exec("drop database cancel_job_db");
}

/// Go `TestFailBeforeDecodeArgs` (`pkg/ddl/fail_test.go`): an ADD COLUMN
/// step that fails before decoding its arguments (`errorBeforeDecodeArgs`,
/// once at write reorganization) is retried, and every schema state still
/// appears once.
#[test]
fn test_fail_before_decode_args() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    const FP: &str = "github.com/pingcap/tidb/pkg/ddl/errorBeforeDecodeArgs";
    let mut tk = TestKit::new_with_schema_lease(std::time::Duration::from_secs(5));
    tk.must_exec("use test");
    tk.must_exec("create table t1 (c1 int, c2 int);");
    tk.must_exec("insert t1 values (1, 2);");
    let first = Arc::new(AtomicBool::new(true));
    let state_cnt = Arc::new(AtomicU64::new(0));
    let (seen_first, seen_cnt) = (Arc::clone(&first), Arc::clone(&state_cnt));
    let _step = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep",
        move |job| {
            let job = job.downcast_mut::<tidb_model::Job>().expect("a DDL job");
            // It can be other schema states except failed schema state.
            // This schema state can only appear once.
            if job.schema_state == tidb_model::SchemaState::WRITE_ONLY {
                seen_cnt.fetch_add(1, Ordering::SeqCst);
            } else if job.schema_state == tidb_model::SchemaState::WRITE_REORGANIZATION {
                if seen_first.swap(false, Ordering::SeqCst) {
                    tidb_failpoint::enable(FP, "return(true)").unwrap();
                } else {
                    tidb_failpoint::disable(FP);
                }
            }
        },
    );
    tk.must_exec("alter table t1 add column c3 int default 3");
    // Make sure the schema state only appears once.
    assert_eq!(state_cnt.load(Ordering::SeqCst), 1);
    assert!(!first.load(Ordering::SeqCst), "the failpoint was armed");
    tk.must_query("select * from t1").check(["1 2 3"]);
    let errors = tk.must_query(
        "select json_extract(convert(job_meta using utf8mb4), '$.err_count') from mysql.tidb_ddl_history order by job_id desc limit 1",
    );
    assert_ne!(
        errors.rows()[0][0],
        "0",
        "the step failed once before it was retried"
    );
    tidb_failpoint::disable(FP);
}

/// Go `TestCancelAddIndexJobError` (`pkg/ddl/rollingback_test.go`): an ADD
/// INDEX cancelled at delete only whose conversion to a rollback keeps
/// failing (`mockConvertAddIdxJob2RollbackJobError`) is cancelled once its
/// errors pass `tidb_ddl_error_count_limit`.
#[test]
fn test_cancel_add_index_job_error() {
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::sync::{Arc, Mutex};
    let mut tk = TestKit::new();
    let tk1 = Arc::new(Mutex::new(tk.new_tk()));
    tk.must_exec("use test");
    tk1.lock().unwrap().must_exec("use test");

    tk.must_exec("create table t_cancel_add_index (a int)");
    tk.must_exec("insert into t_cancel_add_index values(1),(2),(3)");
    tk.must_exec("set @@global.tidb_ddl_error_count_limit=3");

    let _convert = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockConvertAddIdxJob2RollbackJobError",
        "return(true)",
    );
    let table_id = match tk.get_table_by_name("test", "t_cancel_add_index") {
        tidb_infoschema::TableEntry::Kv(table) => table.meta().read().id,
        _ => panic!("a stored table"),
    };
    let job_id = Arc::new(AtomicI64::new(0));
    let check_err = Arc::new(Mutex::new(None));
    let (seen_job, seen_err, admin) = (
        Arc::clone(&job_id),
        Arc::clone(&check_err),
        Arc::clone(&tk1),
    );
    let _synced = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced",
        move |job| {
            let job = job.downcast_mut::<tidb_model::Job>().expect("a DDL job");
            if job.table_id != table_id || job.type_ != tidb_model::ActionType::ACTION_ADD_INDEX {
                return;
            }
            if job.schema_state == tidb_model::SchemaState::DELETE_ONLY
                && seen_job.load(Ordering::SeqCst) == 0
            {
                seen_job.store(job.id, Ordering::SeqCst);
                if let Some(error) = admin
                    .lock()
                    .unwrap()
                    .exec_to_err(&format!("admin cancel ddl jobs {}", job.id))
                {
                    *seen_err.lock().unwrap() = Some(error.to_string());
                }
            }
        },
    );

    // This will hang on stateDeleteOnly, and the job will be canceled.
    let err = tk.must_exec_to_err("alter table t_cancel_add_index add index idx(a)");
    assert_eq!(*check_err.lock().unwrap(), None);
    // Go compares `err.Error()`, its "[ddl:-1]" prefix included.
    assert_eq!(
        err.to_string(),
        "rollback DDL job error count exceed the limit 3, cancelled it now"
    );

    // Verification of the history job state.
    let job_id = job_id.load(Ordering::SeqCst);
    tk.must_query(&format!(
        "select json_extract(convert(job_meta using utf8mb4), '$.err_count'), json_unquote(json_extract(convert(job_meta using utf8mb4), '$.err.message')) from mysql.tidb_ddl_history where job_id = {job_id}"
    ))
    .check(["4 rollback DDL job error count exceed the limit 3, cancelled it now"]);
    tk.must_exec("set @@global.tidb_ddl_error_count_limit = default");
}

/// Go `TestUpdateHandleFailed`: an ADD INDEX whose reorg handle fails to
/// persist once (`errorUpdateReorgHandle`) retries and builds the index;
/// the failure is counted on the job (Go `countForError`; the count check
/// is not in Go).
#[test]
fn test_update_handle_failed() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/errorUpdateReorgHandle",
        "1*return",
    );
    tk.must_exec("create database if not exists test_handle_failed");
    tk.must_exec("use test_handle_failed");
    tk.must_exec("create table t(a int primary key, b int)");
    tk.must_exec("insert into t values(-1, 1)");
    tk.must_exec("alter table t add index idx_b(b)");
    tk.must_query("select count(*) from t use index(idx_b)")
        .check(["1"]);
    tk.must_exec("admin check index t idx_b");
    tk.must_query(
        "select json_extract(convert(job_meta using utf8mb4), '$.err_count') from mysql.tidb_ddl_history order by job_id desc limit 1",
    )
    .check(["1"]);
    tk.must_exec("drop database test_handle_failed");
}

/// A reorg handle that never persists fails the ADD INDEX once its errors
/// pass `tidb_ddl_error_count_limit`, as Go's `countForError` does (T34:
/// Rust retried it forever). Message and count from a Go master probe.
#[test]
fn update_handle_failed_past_the_error_limit_fails_the_job() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(a int primary key, b int)");
    tk.must_exec("insert into t values(-1, 1)");
    tk.must_exec("set @@global.tidb_ddl_error_count_limit = 3");
    {
        let _fp = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/ddl/errorUpdateReorgHandle",
            "return",
        );
        let err = tk
            .must_exec_to_err("alter table t add index idx_b(b)")
            .to_string();
        assert_eq!(
            err,
            "DDL job rollback, error msg: occur an error when update reorg handle"
        );
    }
    // Go master testkit probe: 5 (`countForError` past the limit of 3,
    // then the rollback's own count).
    tk.must_query(
        "select json_extract(convert(job_meta using utf8mb4), '$.err_count') from mysql.tidb_ddl_history order by job_id desc limit 1",
    )
    .check(["5"]);
    tk.must_exec("set @@global.tidb_ddl_error_count_limit = default");
    tk.must_exec("admin check table t");
    tk.must_exec("alter table t add index idx_b(b)");
}

/// Go `TestCancelAddIndexPanic` (`ddl/tests/serial`): a txn backfill worker
/// that panics (`errorMockPanic`) reports `ErrReorgPanic` instead of taking
/// the owner down, and the ADD INDEX cancelled in write reorganization ends
/// "Cancelled DDL job".
#[test]
fn test_cancel_add_index_panic() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    use std::sync::{Arc, Mutex};
    let mut tk = TestKit::new();
    let tk_cancel = Arc::new(Mutex::new(tk.new_tk()));
    let _panic = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/errorMockPanic",
        "return(true)",
    );
    tk.must_exec("use test");
    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t(c1 int, c2 int)");
    // The txn backfill path, where Go's `addIndexTxnWorker` runs (not in
    // Go's test, whose defaults take the ingest path).
    // NextGen refuses both settings; its mock store has no ingest
    // environment, so the job falls back to the txn-merge backfill as in Go.
    if !tidb_config_kerneltype::is_next_gen() {
        tk.must_exec("set @@global.tidb_enable_dist_task = 0");
        tk.must_exec("set @@global.tidb_ddl_enable_fast_reorg = 0");
    }
    for i in 0..5 {
        tk.must_exec(&format!("insert into t values ({i}, {i})"));
    }
    let cancel = Arc::clone(&tk_cancel);
    let _step = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep",
        move |job| {
            let job = job.downcast_mut::<tidb_model::Job>().expect("a DDL job");
            if job.type_ == tidb_model::ActionType::ACTION_ADD_INDEX
                && job.state == tidb_model::JobState::RUNNING
                && job.schema_state == tidb_model::SchemaState::WRITE_REORGANIZATION
                && job.snapshot_version != 0
            {
                cancel
                    .lock()
                    .unwrap()
                    .must_query(&format!("admin cancel ddl jobs {}", job.id));
            }
        },
    );
    let err = tk.must_exec_to_err("alter table t add index idx_c2(c2)");
    // Go: "[ddl:8214]Cancelled DDL job" prefixes `err.Error()`.
    assert_eq!(err.code, 8214, "{err}");
    assert!(err.to_string().starts_with("Cancelled DDL job"), "{err}");
    if !tidb_config_kerneltype::is_next_gen() {
        tk.must_exec("set @@global.tidb_ddl_enable_fast_reorg = default");
        tk.must_exec("set @@global.tidb_enable_dist_task = default");
    }
    tk.must_exec("drop table t");
}

/// A txn backfill worker's panic (`errorMockPanic`) is recovered as Go's
/// `backfillWorker.run` does, `ErrReorgPanic`, which rolls the ADD INDEX
/// back: error, count and state from a Go master testkit probe.
#[test]
fn backfill_worker_panic_rolls_the_add_index_back() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t(c1 int, c2 int)");
    // NextGen refuses both settings; its mock store has no ingest
    // environment, so the job takes the txn-merge backfill anyway.
    if !tidb_config_kerneltype::is_next_gen() {
        tk.must_exec("set @@global.tidb_enable_dist_task = 0");
        tk.must_exec("set @@global.tidb_ddl_enable_fast_reorg = 0");
    }
    for i in 0..5 {
        tk.must_exec(&format!("insert into t values ({i}, {i})"));
    }
    {
        let _panic = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/ddl/errorMockPanic",
            "return(true)",
        );
        let err = tk.must_exec_to_err("alter table t add index idx_c2(c2)");
        assert_eq!(
            (err.code, err.to_string()),
            (8211, "Reorg worker panic".to_owned())
        );
    }
    tk.must_query(
        "select json_extract(convert(job_meta using utf8mb4), '$.err_count'), json_extract(convert(job_meta using utf8mb4), '$.state') from mysql.tidb_ddl_history order by job_id desc limit 1",
    )
    .check(["1 3"]);
    if !tidb_config_kerneltype::is_next_gen() {
        tk.must_exec("set @@global.tidb_ddl_enable_fast_reorg = default");
        tk.must_exec("set @@global.tidb_enable_dist_task = default");
    }
    tk.must_exec("admin check table t");
}

/// Go `TestPartitionAddIndexGC`: the cached txn safe point moves to now
/// between partitions of an ADD INDEX (`mockUpdateCachedSafePoint`).
#[test]
fn test_partition_add_index_gc() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    if tk.must_query("select @@tidb_schema_cache_size > 0").rows() == [vec!["1".to_owned()]] {
        // This test mock GC expire time exceeded, it's ok for infoschema v1 because it does not visit the network.
        // While in infoschema v2, SchemaTable call meta.ListTables and fail.
        return;
    }
    tk.must_exec("use test");
    tk.must_exec(
        "create table partition_add_idx (
	id int not null,
	hired date not null
	)
	partition by range( year(hired) ) (
	partition p1 values less than (1991),
	partition p5 values less than (2008),
	partition p7 values less than (2018)
	);",
    );
    tk.must_exec("insert into partition_add_idx values(1, '2010-01-01'), (2, '1990-01-01'), (3, '2001-01-01')");

    let _safe_point = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/mockUpdateCachedSafePoint",
        "return(true)",
    );
    tk.must_exec("alter table partition_add_idx add index idx (id, hired)");
}

/// Go `TestPartitionAddPanic` (`pkg/ddl/tests/fail/fail_db_test.go`): the
/// RANGE check panicking (`CheckPartitionByRangeErr`) fails ADD PARTITION
/// with the recovered error, and the table keeps its partitions.
#[test]
fn test_partition_add_panic() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    tk.must_exec("use test;");
    tk.must_exec("drop table if exists t;");
    tk.must_exec(
        "create table t (a int) partition by range(a) (partition p0 values less than (10));",
    );
    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/CheckPartitionByRangeErr",
        "return(true)",
    );

    assert!(tk
        .exec("alter table t add partition (partition p1 values less than (20));")
        .is_err());
    let result = tk.must_query("show create table t").rows()[0][1].clone();
    assert!(
        result.contains("PARTITION `p0` VALUES LESS THAN (10)"),
        "{result}"
    );
    assert!(
        !result.contains("PARTITION `p0` VALUES LESS THAN (20)"),
        "{result}"
    );
}

/// Go `TestTiDBUpgradeToVer136`'s `reorgMetaRecordFastReorgDisabled`
/// assertion (`pkg/session/bootstrap_test.go`): an index reorganization on a
/// system database runs without fast reorg, which the failpoint records in
/// `LastReorgMetaFastReorgDisabled`.
#[test]
fn reorg_meta_record_fast_reorg_disabled_on_a_system_db() {
    // Sets `tidb_ddl_enable_fast_reorg` / `tidb_enable_dist_task`, which Go's
    // NextGen kernel refuses (add-index always runs on DXF with ingest there).
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let mut tk = TestKit::new();
    tk.must_exec("set global tidb_ddl_enable_fast_reorg = 1");
    tk.must_exec("create table mysql.fp_sys_t (a int)");
    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/reorgMetaRecordFastReorgDisabled",
        "return",
    );
    tk.must_exec("create table test.fp_user_t (a int)");
    tk.must_exec("alter table test.fp_user_t add index i(a)");
    assert!(
        !tidb_ddl::cluster_ddl::add_index::LAST_REORG_META_FAST_REORG_DISABLED
            .load(std::sync::atomic::Ordering::SeqCst)
    );
    tk.must_exec("alter table mysql.fp_sys_t add index i(a)");
    assert!(
        tidb_ddl::cluster_ddl::add_index::LAST_REORG_META_FAST_REORG_DISABLED
            .load(std::sync::atomic::Ordering::SeqCst)
    );
}
