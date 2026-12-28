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

//! Statements about DDL whose answers differed from Go's
//! (`testdata/fix_a09_go.txt`, each section run on Go master).

use std::sync::atomic::{AtomicBool, Ordering};

use super::sql_kit::*;
use super::*;

go_answers! { "fix_a09_go.txt":
    ttl_interval_errors,
    add_column_current_timestamp_text,
    add_primary_key_generated_column,
    alter_sequence_restart,
    renamed_sequence_keeps_its_name,
    timestamp_default_current_date,
    added_column_with_current_date_default,
    wide_constant_product_reaches_the_store,
    range_constant_loses_digits,
    partition_by_key_without_columns,
    partition_expression_text,
    foreign_key_child_index,
    auto_random_allocation_note,
    interval_partition_messages,
    cut_decimal_default_warnings,
    materialized_view_needs_metadata_lock,
}

/// Go `DoDDLJobWrapper`'s wait: KILL QUERY of a statement that waits for its
/// job cancels the job, and the statement answers the job's error.
#[test]
fn killing_a_ddl_statement_cancels_its_job() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1001);
    exec_all(&mut tk, &["create table kt(a int)", "insert into kt values(1)"]);
    let killer = tk.sql_killer();
    let observer = tidb_goruntime::sync::Mutex::new(session(&stack, 1002));
    let killed = AtomicBool::new(false);
    let hook = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep",
        move |_| {
            if killed.swap(true, Ordering::SeqCst) {
                return;
            }
            killer.send_kill_signal(tidb_sqlkiller::KillSignal::QueryInterrupted);
            // The waiting statement notices the kill at its next check.
            let mut observer = observer.lock().unwrap();
            let deadline = std::time::Instant::now() + Duration::from_secs(20);
            while std::time::Instant::now() < deadline
                && answer(&mut observer, "select state from information_schema.ddl_jobs where table_name = 'kt' and job_type = 'add column'")
                    != "cancelling"
            {
                tidb_goruntime::proc::sleep(Duration::from_millis(20));
            }
        },
    );
    let failed = error(&mut tk, "alter table kt add column c int");
    drop(hook);
    assert_eq!((failed.code, failed.message.as_str()), (8214, "Cancelled DDL job"));
    let mut tk = session(&stack, 1003);
    assert_eq!(q(&mut tk, "select column_name from information_schema.columns where table_name = 'kt'"), [["a"]]);
}

/// The metadata a finished job keeps (Go `initJobReorgMetaFromVariables`,
/// `runReorgJob`, `checkAndBuildIndexInfo`): RENAME COLUMN asks for no
/// distributed reorganization, a partition job that cleans a global index
/// records the default reorganization settings, and an added index names no
/// table.
#[test]
fn a_finished_job_keeps_the_metadata_go_stores() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1001);
    let last = |tk: &mut Session, path: &str| {
        answer(
            tk,
            &format!("select json_extract(cast(job_meta as char), '{path}') from mysql.tidb_ddl_history order by job_id desc limit 1"),
        )
    };
    exec_all(&mut tk, &["create table c1 (a int, b varchar(20))", "alter table c1 rename column b to bb"]);
    assert_eq!(last(&mut tk, "$.reorg_meta.is_dist_reorg"), "false");
    assert_eq!(last(&mut tk, "$.reorg_meta.is_fast_reorg"), "false");
    assert_eq!(last(&mut tk, "$.reorg_meta.max_node_count"), "0");
    exec_all(&mut tk, &["alter table c1 add index ib(bb)"]);
    assert_eq!(last(&mut tk, "$.binlog.TableInfo.index_info[0].tbl_name.O"), "\"\"");
    exec_all(
        &mut tk,
        &[
            "create table g (a int, b int, unique key(b) global) partition by range(a) (partition p0 values less than (10), partition p1 values less than (20))",
            "insert into g values (1,1),(11,2)",
        ],
    );
    for sql in ["alter table g truncate partition p1", "alter table g drop partition p0"] {
        exec_all(&mut tk, &[sql]);
        assert_eq!(last(&mut tk, "$.reorg_meta.version"), "1", "{sql}");
        assert_eq!(last(&mut tk, "$.reorg_meta.location.name"), "\"UTC\"", "{sql}");
    }
}

/// What Go's history keeps of finished jobs (answers recorded from Go): Go
/// `finishDDLJob` encodes the arguments decoded since the job's last step, so
/// a one-step job stores none; the steps store the table they loaded, so a
/// list no statement wrote stays null, and `BinlogInfo` shows the `Revision`
/// the step stored.
#[test]
fn the_ddl_history_keeps_what_go_keeps() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1001);
    let last = |tk: &mut Session, path: &str| {
        answer(
            tk,
            &format!("select json_extract(cast(job_meta as char), '{path}') from mysql.tidb_ddl_history order by job_id desc limit 1"),
        )
    };
    let raw_args = |tk: &mut Session| {
        answer(
            tk,
            "select json_type(json_extract(cast(job_meta as char), '$.raw_args')) from mysql.tidb_ddl_history order by job_id desc limit 1",
        )
    };
    exec_all(&mut tk, &["create table h (a int, b int)"]);
    for (sql, args) in [
        ("create database hd", "NULL"),
        ("drop database hd", "OBJECT"),
        ("create view hv as select * from h", "NULL"),
        ("drop view hv", "NULL"),
        ("alter table h add column c int", "NULL"),
        ("alter table h add index ia(a)", "OBJECT"),
        ("alter table h rename index ia to ib", "NULL"),
        ("alter table h add column d int, add column e int", "NULL"),
        ("alter table h drop column d", "OBJECT"),
        ("truncate table h", "OBJECT"),
        ("rename table h to h1", "NULL"),
        ("drop table h1", "OBJECT"),
    ] {
        exec_all(&mut tk, &[sql]);
        assert_eq!(raw_args(&mut tk), args, "{sql}");
    }

    exec_all(&mut tk, &["create table p (a int) partition by hash(a) partitions 2"]);
    for path in ["index_info", "partition.columns", "partition.adding_definitions", "partition.dropping_definitions"] {
        assert_eq!(last(&mut tk, &format!("$.binlog.TableInfo.{path}")), "null", "{path}");
    }
    exec_all(
        &mut tk,
        &[
            "create table r (a int) partition by range(a) (partition p0 values less than (10), partition p1 values less than (20))",
            "alter table r add partition (partition p2 values less than (30))",
            "alter table r drop partition p0",
        ],
    );
    for path in ["index_info", "partition.adding_definitions", "partition.dropping_definitions"] {
        assert_eq!(last(&mut tk, &format!("$.binlog.TableInfo.{path}")), "null", "{path}");
    }

    exec_all(&mut tk, &["create table v (a int, b int)"]);
    let created: u64 = last(&mut tk, "$.binlog.TableInfo.update_timestamp").parse().unwrap();
    exec_all(&mut tk, &["alter table v comment 'x'"]);
    assert_eq!(last(&mut tk, "$.binlog.TableInfo.revision"), "1");
    assert!(last(&mut tk, "$.binlog.TableInfo.update_timestamp").parse::<u64>().unwrap() > created);
    // Go `CreatePrimaryKey` records neither the connection's charset nor the
    // ANALYZE settings.
    exec_all(&mut tk, &["alter table v add primary key (a) nonclustered"]);
    assert_eq!(last(&mut tk, "$.charset"), "\"\"");
    assert_eq!(last(&mut tk, "$.session_vars"), "{\"default_week_format\": \"0\"}");
    exec_all(&mut tk, &["alter table v add index ib(b)"]);
    assert_eq!(last(&mut tk, "$.charset"), "\"utf8mb4\"");
    // Only CREATE INDEX skips the reorganization of an empty table.
    assert_eq!(last(&mut tk, "$.snapshot_ver"), "0");
    exec_all(&mut tk, &["alter table v modify column b varchar(20)", "alter table v drop index ib"]);
    exec_all(&mut tk, &["alter table v modify column b int"]);
    assert_ne!(last(&mut tk, "$.snapshot_ver"), "0");
}

/// Go `runReorgJob`'s recovered `reorgFn`: a panic cancels the job with a
/// message that names what ran.
#[test]
fn a_reorganization_panic_names_its_index_or_column() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1001);
    exec_all(&mut tk, &["create table t (a int, b int)", "insert into t values (1,1)"]);
    for (sql, message) in [
        ("alter table t add index i(a)", "add table `t` index `i` panic"),
        ("alter table t modify column b varchar(10)", "modify table `t` column `b` panic"),
    ] {
        let hook = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/beforeWritePhysicalTableRecord",
            |_| panic!("mock panic"),
        );
        let failed = error(&mut tk, sql);
        drop(hook);
        assert_eq!((failed.code, failed.message.as_str()), (8214, message), "{sql}");
    }
}

/// Go `checkTempIndexKey` -> `ExtractKeyExistsErrFromIndex`: a duplicate the
/// temporary index's merge finds is reported with the key's values as the
/// table's columns read them. The texts are Go's.
#[test]
fn a_duplicate_found_by_the_merge_reads_as_the_column_does() {
    for (parts, text) in [
        ("d", "2000-01-01 16:39:59"),
        ("s", "Name59999"),
        ("d,s,e", "2000-01-01 16:39:59-Name59999-y"),
    ] {
        let (stack, _users) = cop_backed_stack();
        let mut tk = session(&stack, 1001);
        exec_all(
            &mut tk,
            &[
                "create table t (id int primary key, d datetime, s varchar(40) collate utf8mb4_general_ci, e enum('x','y','z'))",
                "insert into t values (1,'2000-01-01 16:39:59','Name59999','y')",
            ],
        );
        let other = tidb_goruntime::sync::Mutex::new(session(&stack, 1002));
        let inserted = AtomicBool::new(false);
        // After the backfill took its snapshot and before the merge.
        let hook = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep",
            move |job| {
                let job = job.downcast_ref::<tidb_model::Job>().expect("the step's job");
                if job.snapshot_version != 0 && !inserted.swap(true, Ordering::SeqCst) {
                    exec_all(&mut other.lock().unwrap(), &["insert into t values (2,'2000-01-01 16:39:59','Name59999','y')"]);
                }
            },
        );
        let failed = error(&mut tk, &format!("alter table t add unique index u({parts})"));
        drop(hook);
        let message = format!("Duplicate entry '{text}' for key 't.u'");
        assert_eq!((failed.code, failed.message), (1062, message), "{parts}");
    }
}

/// Go `buildColumnsAndConstraints`: every integer column with a length warns
/// 1681 under `deprecate-integer-display-length`, also one the statement did
/// not write itself. The counts are Go's.
#[test]
fn an_integer_display_width_warns_where_go_does() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1001);
    let warnings = |tk: &mut Session| q(tk, "show warnings").into_iter().filter(|row| row[1] == "1681").count();
    exec_all(&mut tk, &["set global tidb_mview_enable=on", "set tidb_mview_enable=on"]);
    tidb_datatype::set_strict_integer_display_width(false);
    exec_all(&mut tk, &["create table plain (a int(11))"]);
    assert_eq!(warnings(&mut tk), 0);
    tidb_datatype::set_strict_integer_display_width(true);
    exec_all(&mut tk, &["create table mt (id int primary key, a int, b int)"]);
    assert_eq!(warnings(&mut tk), 0);
    exec_all(&mut tk, &["create table wide (a int(11), b tinyint(1), c tinyint(4))"]);
    assert_eq!(warnings(&mut tk), 2);
    // ALTER TABLE does not warn.
    for alter in ["add column e int(11)", "modify column a bigint(20)", "change column b b2 tinyint(4)"] {
        exec_all(&mut tk, &[&format!("alter table wide {alter}")]);
        assert_eq!(warnings(&mut tk), 0, "{alter}");
    }
    exec_all(&mut tk, &["create materialized view log on mt (a,b)"]);
    assert_eq!(warnings(&mut tk), 3);
    exec_all(&mut tk, &["create materialized view mv1 (a, c) as select a, count(*) from mt group by a"]);
    assert_eq!(warnings(&mut tk), 2);
}

/// Go `PointGetExecutor.getAndLock` locks the row's key in the partition
/// `PrunePartitions` chose before it reads it, so a pessimistic transaction
/// reads the newest row: one another session inserted since BEGIN, and one a
/// DDL moved to a new partition.
#[test]
fn a_point_write_reads_the_newest_row_of_a_partition() {
    let reorganize = "alter table t reorganize partition p0 into \
                      (partition p00 values less than (50), partition p0 values less than (100))";
    let (stack, _users) = cop_backed_stack();
    for (other, statement, want) in [
        ("insert into t values (70, 70)", "update t set a = 71 where id = 70", "1:1 59:1 70:71 150:3"),
        ("insert into t values (70, 70)", "update t set a = a + 1 where b = 70", "1:1 59:1 70:71 150:3"),
        ("insert into t values (70, 70)", "delete from t where id = 70", "1:1 59:1 150:3"),
        ("update t set a = 5 where id = 59", "update t set a = a + 1 where id = 59", "1:1 59:6 150:3"),
        (reorganize, "update t set a = 10 where id = 59", "1:1 59:10 150:3"),
        (reorganize, "delete from t where id = 59", "1:1 150:3"),
        ("alter table t add partition (partition p2 values less than (300))", "insert into t values (250, 1)", "1:1 59:1 150:3 250:1"),
    ] {
        let (mut a, mut b) = (session(&stack, 1), session(&stack, 2));
        exec_all(
            &mut b,
            &[
                "drop table if exists s, t",
                "create table s (a int)",
                "create table t (id int primary key, a int, b int as (id), unique key (b, id)) partition by range (id) \
                 (partition p0 values less than (100), partition p1 values less than (200))",
                "insert into t (id, a) values (1, 1), (59, 1), (150, 3)",
            ],
        );
        let other = other.replace("into t values", "into t (id, a) values");
        let statement = statement.replace("into t values", "into t (id, a) values");
        exec_all(&mut a, &["begin pessimistic", "select * from s"]);
        exec_all(&mut b, &[&other]);
        exec_all(&mut a, &[&statement, "commit"]);
        let got: Vec<String> = q(&mut b, "select id, a from t order by id").iter().map(|row| row.join(":")).collect();
        assert_eq!(got.join(" "), want, "{other}; {statement}");
        exec_all(&mut b, &["admin check table t"]);
    }
    // A key that is not there is locked too.
    let (mut a, mut b) = (session(&stack, 1), session(&stack, 2));
    exec_all(&mut a, &["begin pessimistic", "select * from t where id = 80 for update"]);
    exec_all(&mut b, &["set innodb_lock_wait_timeout = 1"]);
    assert_eq!(error(&mut b, "insert into t (id, a) values (80, 1)").code, 1205);
    exec_all(&mut a, &["rollback"]);
}
