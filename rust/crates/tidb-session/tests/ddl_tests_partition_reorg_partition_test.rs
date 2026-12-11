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

//! Go `pkg/ddl/tests/partition/reorg_partition_test.go`.

use crate::support::testkit::{enable_failpoint, TestKit};

/// Go `TestReorgPartitionHandleNotExistNoPanic` (#69302): a partition
/// reorganization whose reorg info cannot be read once retries the step
/// instead of using the missing info.
#[test]
fn test_reorg_partition_handle_not_exist_no_panic() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    let schema_name = "ReorgPartHandleNotExist";
    tk.must_exec(&format!("create database {schema_name}"));
    tk.must_exec(&format!("use {schema_name}"));
    tk.must_exec(
        "create table t (a int unsigned primary key, b varchar(255), c int, key (b), key (c,b)) \
         partition by range (a) \
         (partition p0 values less than (10), \
          partition p1 values less than (20), \
          partition pMax values less than (MAXVALUE))",
    );
    tk.must_exec(r#"insert into t values (1,"1",1), (10,"10",10),(23,"23",32),(34,"34",43),(45,"45",54),(56,"56",65)"#);

    let _failpoint = enable_failpoint(
        "github.com/pingcap/tidb/pkg/ddl/CheckReorgInfoEmptyErr",
        "1*return(true)",
    );

    tk.must_exec("alter table t reorganize partition p1 into (partition p1a values less than (15), partition p1b values less than (20))");
    tk.must_exec("admin check table t");
    tk.must_query("select a from t order by a")
        .check(["1", "10", "23", "34", "45", "56"]);
}

/// The table's metadata `testReorganizePartitionFailures` compares: its
/// partition definitions and the adding/dropping ones, and its index IDs.
#[derive(Debug, PartialEq)]
struct ReorgShape {
    definitions: Option<usize>,
    adding: usize,
    dropping: usize,
    index_ids: Vec<i64>,
}

fn reorg_shape(tk: &TestKit) -> ReorgShape {
    let tidb_infoschema::TableEntry::Kv(table) = tk.get_table_by_name("test", "t") else {
        panic!("test.t is a stored table");
    };
    let meta = table.meta();
    let meta = meta.read();
    let partition = meta
        .partition
        .as_ref()
        .map(|partition| partition.read().clone_like_go());
    ReorgShape {
        definitions: partition
            .as_ref()
            .map(|partition| partition.definitions.snapshot().len()),
        adding: partition
            .as_ref()
            .map_or(0, |partition| partition.adding_definitions.snapshot().len()),
        dropping: partition.as_ref().map_or(0, |partition| {
            partition.dropping_definitions.snapshot().len()
        }),
        index_ids: meta
            .indices
            .iter_deref()
            .map(|index| index.read().id)
            .collect(),
    }
}

/// Go `testReorganizePartitionFailures`: each `reorgPart{Cancel,Fail,Rollback}N`
/// failpoint either rolls the job back (the table as before, the alter
/// failing) or, from `rollForwardFrom` on, lets it finish; the DML before
/// and after gives the same rows either way. Narrowed: Go also runs the
/// mock GC worker's delete ranges and checks that no new table keys and no
/// new placement bundles are left behind.
fn test_reorganize_partition_failures(
    create_sql: &str,
    alter_sql: &str,
    before_dml: &[&str],
    before_result: &[&str],
    after_dml: &[&str],
    after_result: &[&str],
) {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    // Fail means we simply inject an error, and set the error count very high to see what happens
    //   we do expect to do best effort rollback here as well!
    // Cancel means we set job.State = JobStateCancelled, as in no need to do more
    // Rollback means we do full rollback before returning error.
    for (name, count, roll_forward_from) in [("Cancel", 1, -1), ("Fail", 5, 4), ("Rollback", 4, -1)]
    {
        for i in 1..=count {
            let suffix = format!("{name}{i}");
            let suffix_comment = format!(" /* {suffix} */");
            tk.must_exec(&format!("{create_sql}{suffix_comment}"));
            for sql in before_dml {
                tk.must_exec(&format!("{sql}{suffix_comment}"));
            }
            tk.must_query(&format!("select * from t {suffix_comment}"))
                .sort()
                .check(before_result.iter().copied());
            let original = reorg_shape(&tk);
            let old_create = tk.must_query(&format!("show create table t{suffix_comment}"));
            let fp = format!("github.com/pingcap/tidb/pkg/ddl/reorgPart{suffix}");
            let roll_forward = roll_forward_from > 0 && roll_forward_from <= i;
            let term = if roll_forward {
                "10*return(true)"
            } else {
                "return(true)"
            };
            let failpoint = enable_failpoint(&fp, term);
            let result = tk.exec_to_err(&format!("{alter_sql}{suffix_comment}"));
            let after = reorg_shape(&tk);
            let rollback = !roll_forward;
            if roll_forward {
                assert!(result.is_none(), "{suffix}: {result:?}");
                // Not in Go: the injected failures were retried, so the
                // finished job carries their count.
                let errors = tk.must_query(
                    "select json_extract(convert(job_meta using utf8mb4), '$.err_count') from mysql.tidb_ddl_history order by job_id desc limit 1",
                );
                assert_ne!(
                    errors.rows()[0][0],
                    "0",
                    "{suffix}: the failpoint never fired"
                );
            } else {
                assert!(result.is_some(), "failpoint reorgPart{suffix}");
                tk.must_query(&format!("show create table t{suffix_comment}"))
                    .check_result(&old_create);
                assert_eq!(after.definitions, original.definitions, "{suffix}");
                assert_eq!(after.adding, 0, "{suffix}");
                assert_eq!(after.dropping, 0, "{suffix}");
            }
            drop(failpoint);
            assert_eq!(after.index_ids.len(), original.index_ids.len(), "{suffix}");
            if rollback && !original.index_ids.is_empty() {
                assert_eq!(after.index_ids[0], original.index_ids[0], "{suffix}");
            }
            tk.must_exec(&format!("admin check table t{suffix_comment}"));
            for sql in after_dml {
                tk.must_exec(&format!("{sql}{suffix_comment}"));
            }
            tk.must_query(&format!("select * from t{suffix_comment}"))
                .sort()
                .check(after_result.iter().copied());
            tk.must_exec(&format!("drop table t{suffix_comment}"));
        }
    }
}

/// Go `TestReorgPartitionFailures` (its failure matrix).
#[test]
fn test_reorg_partition_failures() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let create = "create table t (a int unsigned PRIMARY KEY, b varchar(255), c int, key (b), key (c,b)) partition by range (a) (partition p0 values less than (10), partition p1 values less than (20), partition p2 values less than (30), partition pMax values less than (MAXVALUE))";
    let alter = "alter table t reorganize partition p1,p2 into (partition p1 values less than (17), partition p1b values less than (24), partition p2 values less than (30))";
    let before_dml = [
        r#"insert into t values (1,"1",1),(2,"2",2),(12,"12",21),(13,"13",13),(17,"17",17),(18,"18",18),(23,"23",32),(34,"34",43),(45,"45",54),(56,"56",65)"#,
        r#"update t set a = 11, b = "11", c = 11 where a = 17"#,
        r#"update t set b = "21", c = 12 where c = 12"#,
        "delete from t where a = 13",
        r#"delete from t where b = "56""#,
    ];
    let before_result = [
        "1 1 1", "11 11 11", "12 12 21", "18 18 18", "2 2 2", "23 23 32", "34 34 43", "45 45 54",
    ];
    let after_dml = [
        r#"insert into t values (5,"5",5),(13,"13",13)"#,
        r#"update t set a = 17, b = "17", c = 17 where a = 11"#,
        r#"update t set b = "12", c = 21 where c = 12"#,
        "delete from t where a = 34",
        r#"delete from t where b = "56""#,
    ];
    let after_result = [
        "1 1 1", "12 12 21", "13 13 13", "17 17 17", "18 18 18", "2 2 2", "23 23 32", "45 45 54",
        "5 5 5",
    ];
    test_reorganize_partition_failures(
        create,
        alter,
        &before_dml,
        &before_result,
        &after_dml,
        &after_result,
    );
}

const PARTITION_BY_BEFORE_DML: [&str; 5] = [
    "insert into t values (1,1,1),(2,2,2),(3,3,3),(101,101,101),(102,102,102),(103,103,103)",
    r#"update t set a = 11, b = "11", c = 11 where a = 1"#,
    r#"update t set b = "12", c = 12 where b = 2"#,
    "delete from t where a = 102",
    "delete from t where b = 103",
];
const PARTITION_BY_BEFORE: [&str; 4] = ["101 101 101", "11 11 11", "2 12 12", "3 3 3"];
const PARTITION_BY_AFTER_DML: [&str; 6] = [
    "insert into t values (4,4,4),(5,5,5),(104,104,104)",
    "update t set a = 1, b = 1, c = 1 where a = 11",
    "update t set b = 2, c = 2 where c = 12",
    "update t set a = 9, b = 9 where a = 104",
    "delete from t where a = 5",
    "delete from t where b = 102",
];
const PARTITION_BY_AFTER: [&str; 6] =
    ["1 1 1", "101 101 101", "2 2 2", "3 3 3", "4 4 4", "9 9 104"];

/// Go `TestRemovePartitionFailures`.
#[test]
fn test_remove_partition_failures() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let create = "create table t (a int unsigned primary key nonclustered, b int not null, c varchar(255)) partition by range(a) (partition p0 values less than (100), partition p1 values less than (200))";
    test_reorganize_partition_failures(
        create,
        "alter table t remove partitioning",
        &PARTITION_BY_BEFORE_DML,
        &PARTITION_BY_BEFORE,
        &PARTITION_BY_AFTER_DML,
        &PARTITION_BY_AFTER,
    );
}

/// Go `TestPartitionByFailures`.
#[test]
fn test_partition_by_failures() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let create = "create table t (a int unsigned primary key nonclustered, b int not null, c varchar(255)) partition by range(a) (partition p0 values less than (100), partition p1 values less than (200))";
    test_reorganize_partition_failures(
        create,
        "alter table t partition by range (b) (partition pNoneC values less than (150), partition p2 values less than (300)) update indexes (`primary` global)",
        &PARTITION_BY_BEFORE_DML,
        &PARTITION_BY_BEFORE,
        &PARTITION_BY_AFTER_DML,
        &PARTITION_BY_AFTER,
    );
}

const LIST_BEFORE_DML: [&str; 5] = [
    "insert into t values (1,1,1),(2,2,2),(4,4,4),(8,8,8),(9,9,9),(6,6,6)",
    "update t set a = 7, b = 7, c = 7 where a = 1",
    r#"update t set b = 3, c = 3 where c = "4""#,
    "delete from t where a = 8",
    "delete from t where b = 2",
];
const LIST_BEFORE: [&str; 4] = ["4 3 3", "6 6 6", "7 7 7", "9 9 9"];
const LIST_AFTER_DML: [&str; 6] = [
    "insert into t values (1,1,1),(5,5,5),(8,8,8)",
    "update t set a = 2, b = 2, c = 2 where a = 1",
    r#"update t set a = 1, b = 1, c = 1 where c = "6""#,
    "update t set a = 6, b = 6 where a = 9",
    "delete from t where a = 5",
    "delete from t where b = 3",
];
const LIST_AFTER: [&str; 5] = ["1 1 1", "2 2 2", "6 6 9", "7 7 7", "8 8 8"];

/// Go `TestReorganizePartitionListFailures` (its failure matrix).
#[test]
fn test_reorganize_partition_list_failures() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let create = "create table t (a int unsigned primary key nonclustered global, b int not null, c varchar(255), unique index (c) global) partition by list(b) (partition p0 values in (1,2,3), partition p1 values in (4,5,6), partition p2 values in (7,8,9))";
    test_reorganize_partition_failures(
        create,
        "alter table t reorganize partition p0,p2 into (partition pNone1 values in (1,9), partition pNone2 values in (2,8), partition pNone3 values in (3,7))",
        &LIST_BEFORE_DML,
        &LIST_BEFORE,
        &LIST_AFTER_DML,
        &LIST_AFTER,
    );
}

/// Go `TestPartitionByListFailures`.
#[test]
fn test_partition_by_list_failures() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let create = "create table t (a int unsigned primary key nonclustered global, b int not null, c varchar(255), unique index (b), unique index (c) global) partition by list(b) (partition p0 values in (1,2,3,4,5,6), partition p1 values in (11,10,9,8,7))";
    test_reorganize_partition_failures(
        create,
        "alter table t partition by list columns (c) (partition pNone1 values in (1,11,3,5,7,9), partition pNone2 values in (2,4,8,10,6)) update indexes (b global, c local)",
        &LIST_BEFORE_DML,
        &LIST_BEFORE,
        &LIST_AFTER_DML,
        &LIST_AFTER,
    );
}

/// Go `TestAddHashPartitionFailures`.
#[test]
fn test_add_hash_partition_failures() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let create = "create table t (a int unsigned primary key nonclustered global, b int not null, c varchar(255), unique index (c) global) partition by hash(b) partitions 3";
    test_reorganize_partition_failures(
        create,
        "alter table t add partition partitions 2",
        &LIST_BEFORE_DML,
        &LIST_BEFORE,
        &LIST_AFTER_DML,
        &LIST_AFTER,
    );
}

/// Go `TestCoalesceKeyPartitionFailures`.
#[test]
fn test_coalesce_key_partition_failures() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let create = "create table t (a int unsigned primary key nonclustered global, b int not null, c varchar(255), unique index (b) global, unique index (c)) partition by key(c) partitions 5";
    test_reorganize_partition_failures(
        create,
        "alter table t coalesce partition 2",
        &LIST_BEFORE_DML,
        &LIST_BEFORE,
        &LIST_AFTER_DML,
        &LIST_AFTER,
    );
}

/// Go `TestPartitionByNonPartitionedTable`.
#[test]
fn test_partition_by_non_partitioned_table() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    test_reorganize_partition_failures(
        "create table t (a int)",
        "alter table t partition by range (a) (partition p0 values less than (20))",
        &[],
        &[],
        &[],
        &[],
    );
}

/// Go `TestReorgPartitionRollback`: a schema-version failure and a panic
/// after the rows are copied (`reorgPartitionAfterDataCopy`, recovered as
/// `ErrCancelledDDLJob`) both roll the reorganization back. Narrowed: Go
/// also checks no new table keys are left (`noNewTablesAfter`).
#[test]
fn test_reorg_partition_rollback() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let mut tk = TestKit::new();
    let schema_name = "ReorgPartRollback";
    tk.must_exec(&format!("create database {schema_name}"));
    tk.must_exec(&format!("use {schema_name}"));
    tk.must_exec(
        "create table t (a int unsigned PRIMARY KEY, b varchar(255), c int, key (b), key (c,b)) \
         partition by range (a) \
         (partition p0 values less than (10), \
          partition p1 values less than (20), \
          partition pMax values less than (MAXVALUE))",
    );
    tk.must_exec(r#"insert into t values (1,"1",1), (12,"12",21),(23,"23",32),(34,"34",43),(45,"45",54),(56,"56",65)"#);
    {
        let _version = enable_failpoint(
            "github.com/pingcap/tidb/pkg/ddl/mockUpdateVersionAndTableInfoErr",
            "return(1)",
        );
        tk.must_exec_to_err("alter table t reorganize partition p1 into (partition p1a values less than (15), partition p1b values less than (20))");
        tk.must_exec("admin check table t");
    }
    let _copy = enable_failpoint(
        "github.com/pingcap/tidb/pkg/ddl/reorgPartitionAfterDataCopy",
        "return(true)",
    );
    tk.must_exec_to_err("alter table t reorganize partition p1 into (partition p1a values less than (15), partition p1b values less than (20))");
    tk.must_exec("admin check table t");
    // Go's testkit prints `int(10)` / `int(11)`; a server (and this
    // port) applies `deprecate-integer-display-length` and prints `int`.
    tk.must_query("show create table t").check([concat!(
        "t CREATE TABLE `t` (\n",
        "  `a` int unsigned NOT NULL,\n",
        "  `b` varchar(255) DEFAULT NULL,\n",
        "  `c` int DEFAULT NULL,\n",
        "  PRIMARY KEY (`a`) /*T![clustered_index] CLUSTERED */,\n",
        "  KEY `b` (`b`),\n",
        "  KEY `c` (`c`,`b`)\n",
        ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin\n",
        "PARTITION BY RANGE (`a`)\n",
        "(PARTITION `p0` VALUES LESS THAN (10),\n",
        " PARTITION `p1` VALUES LESS THAN (20),\n",
        " PARTITION `pMax` VALUES LESS THAN (MAXVALUE))"
    )]);
}

/// Go `TestReorgPartitionFailures` "notify after finalization retry": the
/// final metadata update fails once
/// (`updateVersionAndTableInfoErrInStateDeleteReorganization`), the step is
/// retried, and the statistics handle hears of the reorganization once, only
/// after the final update.
#[test]
fn test_reorg_partition_failures_notify_after_finalization_retry() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use tidb_model::{ActionType, SchemaState};
    let create = "create table t (a int unsigned PRIMARY KEY, b varchar(255), c int, key (b), key (c,b)) partition by range (a) (partition p0 values less than (10), partition p1 values less than (20), partition p2 values less than (30), partition pMax values less than (MAXVALUE))";
    let alter = "alter table t reorganize partition p1,p2 into (partition p1 values less than (17), partition p1b values less than (24), partition p2 values less than (30))";
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec(create);
    let events = tk.stats_ddl_event_ch();
    while events.try_recv().is_ok() {}
    let finalization_attempts = Arc::new(AtomicUsize::new(0));
    let final_updates = Arc::new(AtomicUsize::new(0));
    let notified_before_update = Arc::new(AtomicBool::new(false));
    let _step = {
        let (attempts, notified, events) = (
            Arc::clone(&finalization_attempts),
            Arc::clone(&notified_before_update),
            events.clone(),
        );
        tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep",
            move |arg| {
                let job = arg.downcast_mut::<tidb_model::Job>().unwrap();
                if job.type_ == ActionType::ACTION_REORGANIZE_PARTITION
                    && job.schema_state == SchemaState::PUBLIC
                {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    if !events.is_empty() {
                        notified.store(true, Ordering::SeqCst);
                    }
                }
            },
        )
    };
    // Fail once before publishing the final metadata, then let the job retry.
    let _fail = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/ddl/updateVersionAndTableInfoErrInStateDeleteReorganization",
        "1*return()",
    );
    let _update = {
        let (updates, notified, events) = (
            Arc::clone(&final_updates),
            Arc::clone(&notified_before_update),
            events.clone(),
        );
        tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/beforeUpdateSchemaVersion",
            move |arg| {
                let (job, _) = arg
                    .downcast_mut::<(tidb_model::Job, Option<String>)>()
                    .expect("Go's (job, &err)");
                if job.type_ == ActionType::ACTION_REORGANIZE_PARTITION
                    && job.schema_state == SchemaState::NONE
                {
                    updates.fetch_add(1, Ordering::SeqCst);
                    if !events.is_empty() {
                        notified.store(true, Ordering::SeqCst);
                    }
                }
            },
        )
    };
    tk.must_exec(alter);
    assert_eq!(finalization_attempts.load(Ordering::SeqCst), 2);
    assert_eq!(final_updates.load(Ordering::SeqCst), 1);
    assert!(
        !notified_before_update.load(Ordering::SeqCst),
        "statistics must not be notified before the final metadata update can fail"
    );
    assert_eq!(events.len(), 1);
    assert_eq!(
        events.try_recv().unwrap().action_type(),
        ActionType::ACTION_REORGANIZE_PARTITION
    );
    tk.must_exec("admin check table t");
}
