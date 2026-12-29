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

//! Geometry columns, against the answers a Go TiDB recorded in
//! `testdata/fix_a57_go.txt` (`pkg/ddl/db_integration_test.go`'s
//! `TestGeometryColumnDefault`, `TestGeometryColumnIndex`,
//! `TestGeometryColumnModify` and `TestGeometryGeneratedColumnCastAsJSON`,
//! `tiflash_replica_test.go`'s `TestSetTiFlashReplicaForGeometryColumn`).

use super::sql_kit::*;
use super::{cop_backed_stack, testkit};

go_answers! {
    "fix_a57_go.txt":
    a_geometry_column_keeps_its_subtype_and_srid,
    a_geometry_column_has_no_literal_default,
    a_geometry_column_takes_no_index,
    a_modified_geometry_column_keeps_its_values,
    a_geometry_cast_to_json_generates_no_column,
    a_table_with_a_geometry_column_takes_no_tiflash_replica,
}

const UNSUPPORTED_DDL_OPERATION: u16 = 8200;

/// Go `TestGeometryColumnModifyQueued`: a queued MODIFY is checked again on
/// the column it finds when it runs.
#[test]
fn test_geometry_column_modify_queued() {
    for (n, (column, modify, replacement, want)) in [
        ("a int", "alter table tq modify column a bigint", "a point", "`a` point DEFAULT NULL"),
        ("a int", "alter table tq change column a b bigint", "a geometry", "`a` geometry DEFAULT NULL"),
        ("a point srid 4326", "alter table tq modify column a point srid 4326 comment 'c'", "a point", "`a` point DEFAULT NULL"),
    ]
    .into_iter()
    .enumerate()
    {
        let (stack, _users) = cop_backed_stack();
        let mut tk = testkit(&stack, 2144 + n as u64 * 2);
        tk.must_exec("use test");
        tk.must_exec(&format!("create table tq (id int, {column})"));
        let mut other = testkit(&stack, 2145 + n as u64 * 2);
        other.must_exec("use test");
        let (prepared_tx, prepared) = tidb_goruntime::chan::unbounded::<()>();
        let (release_tx, release) = tidb_goruntime::chan::unbounded::<()>();
        let _hold = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/beforeSubmitModifyColumnJob",
            move |_| {
                prepared_tx.send(()).unwrap();
                let _ = release.recv();
            },
        );
        let done = std::thread::spawn(move || other.exec_to_err(modify));
        prepared.recv_timeout(std::time::Duration::from_secs(30)).expect("the job is built");
        tk.must_exec("alter table tq drop column a");
        tk.must_exec(&format!("alter table tq add column {replacement}"));
        release_tx.send(()).unwrap();
        let error = done.join().unwrap().unwrap_or_else(|| panic!("{modify} must fail"));
        assert_eq!(error.code, UNSUPPORTED_DDL_OPERATION, "{modify}: {}", error.message);
        assert!(error.message.starts_with("Unsupported modify column: "), "{modify}: {}", error.message);
        tk.must_query("show create table tq").check_contain(want);
    }
}

/// The job-side half of Go `TestSetTiFlashReplicaForGeometryColumn`: the job
/// checks the table again, for a statement that checked it before the column
/// was added.
#[test]
fn a_replica_job_finds_the_geometry_column_added_before_it() {
    let stack = super::tiflash_partition::tiflash_stack(1);
    let mut tk = testkit(&stack, 2150);
    tk.must_exec("use test");
    tk.must_exec("create table tgeo (id int)");
    let mut add = testkit(&stack, 2151);
    add.must_exec("use test");
    let mut replica = testkit(&stack, 2152);
    replica.must_exec("use test");
    let (reached_tx, reached) = tidb_goruntime::chan::unbounded::<()>();
    let (release_tx, release) = tidb_goruntime::chan::unbounded::<()>();
    let held = std::sync::Once::new();
    let _hold = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep",
        move |job| {
            let job = job.downcast_ref::<tidb_model::Job>().expect("the step's job");
            if job.type_ == tidb_model::ActionType::ACTION_ADD_COLUMN {
                held.call_once(|| {
                    reached_tx.send(()).unwrap();
                    let _ = release.recv();
                });
            }
        },
    );
    let adding = std::thread::spawn(move || add.must_exec("alter table tgeo add column g geometry"));
    reached.recv_timeout(std::time::Duration::from_secs(30)).expect("the column job runs");
    let setting = std::thread::spawn(move || replica.exec_to_err("alter table tgeo set tiflash replica 1"));
    while tk.must_query("select count(*) from mysql.tidb_ddl_job").rows()[0][0] != "2" {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    release_tx.send(()).unwrap();
    adding.join().unwrap();
    let error = setting.join().unwrap().expect("the replica is refused");
    assert_eq!(
        (error.code, error.message.as_str()),
        (
            UNSUPPORTED_DDL_OPERATION,
            "Unsupported `set TiFlash replica` settings for table contains geometry column 'g'"
        )
    );
}
