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

//! Go `pkg/ddl/modify_column_test.go` (`TestModifyColumnWithSkipReorg`,
//! `TestModifyColumnIndexReorgAllowsNull`), on
//! the mock store through the session, as Go's testkit runs it.

use crate::support::testkit::*;
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;
use tidb_infoschema::TableEntry;

/// The column's ID and whether it still carries a changing field type.
fn column_state(tk: &TestKit, column: usize) -> (i64, bool) {
    let TableEntry::Kv(table) = tk.get_table_by_name("test", "t") else {
        panic!("t is not a KV table");
    };
    let column = table.columns()[column].read();
    (column.id, column.changing_field_type.is_some())
}

/// Go `TestModifyColumnWithSkipReorg`.
#[test]
fn test_modify_column_with_skip_reorg() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");

    // INT -> MEDIUMINT
    tk.must_exec("create table t(a int, b int, index i1(a), index i2(b), index i3(a, b))");
    tk.must_exec("insert into t values (1, 1), (2, 2), (3, 3)");
    let (old_id, _) = column_state(&tk, 1);

    // insert should fail by new column type check
    let tk2 = Arc::new(Mutex::new(tk.new_tk()));
    let inserted = Arc::new(Mutex::new(Vec::new()));
    {
        let (tk2, inserted) = (tk2.clone(), inserted.clone());
        let _check = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/afterDoModifyColumnSkipReorgCheck",
            move |_| {
                let err = tk2.lock().unwrap().exec_to_err("insert into test.t values (2147483648, 2147483648)");
                inserted.lock().unwrap().push(err.is_some());
            },
        );
        tk.must_exec("alter table t modify column b mediumint not null");
    }
    assert_eq!(std::mem::take(&mut *inserted.lock().unwrap()), [true]);
    // ID should be the same.
    assert_eq!(column_state(&tk, 1), (old_id, false));
    tk.must_exec("admin check table t");

    // insert should succeed before adding flag, and this will make modify column fail.
    {
        let (tk2, inserted) = (tk2.clone(), inserted.clone());
        let _before = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/beforeDoModifyColumnSkipReorgCheck",
            move |_| {
                tk2.lock().unwrap().must_exec("insert into test.t values (512, 512)");
                inserted.lock().unwrap().push(true);
            },
        );
        tk.must_exec_to_err("alter table t modify column b tinyint not null");
    }
    assert!(!inserted.lock().unwrap().is_empty());

    // VARCHAR -> VARCHAR(0): a strict cast trims the space without an error,
    // and the check still refuses it.
    tk.must_exec("create table t_varchar (c varchar(4))");
    inserted.lock().unwrap().clear();
    {
        let (tk2, inserted) = (tk2.clone(), inserted.clone());
        let _check = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/afterDoModifyColumnSkipReorgCheck",
            move |_| {
                let mut tk2 = tk2.lock().unwrap();
                tk2.must_exec("insert into test.t_varchar values ('')");
                let err = tk2.exec_to_err("insert into test.t_varchar values (' ')");
                inserted.lock().unwrap().push(err.is_some());
            },
        );
        tk.must_exec("alter table t_varchar modify c varchar(0)");
    }
    assert_eq!(std::mem::take(&mut *inserted.lock().unwrap()), [true]);
    tk.must_query("select length(c) from t_varchar").check(["0"]);

    // VARCHAR -> CHAR
    let got_tp = Arc::new(Mutex::new(None::<u8>));
    let seen = got_tp.clone();
    let _tp = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/getModifyColumnType", move |tp| {
        *seen.lock().unwrap() = Some(*tp.downcast_mut::<u8>().expect("the modify column type"));
    });

    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t (a varchar(10))");
    tk.must_exec("insert into t values ('a '), ('b ')");
    {
        let tk2 = tk2.clone();
        let with_data: Arc<tidb_ddl::cluster_ddl::ModifyColumnTypeWithData> = Arc::new(move |_, _| {
            let mut tk2 = tk2.lock().unwrap();
            tk2.must_exec("use test");
            tk2.must_exec("insert into t values ('a ')");
        });
        let _data = tidb_failpoint::enable_call_ref_for_test(
            "github.com/pingcap/tidb/pkg/ddl/modifyColumnTypeWithData",
            with_data,
        );
        tk.must_exec("alter table t modify column a char(5)");
    }
    tk.must_exec("admin check table t");
    assert_eq!(*got_tp.lock().unwrap(), Some(tidb_model::job_enums::modify_type::REORG));

    tk.must_exec("drop table if exists t;");
    tk.must_exec("create table t (a varchar(10))");
    tk.must_exec("insert into t values ('a'), ('b')");
    inserted.lock().unwrap().clear();
    {
        let (tk2, inserted) = (tk2.clone(), inserted.clone());
        let _check = tidb_failpoint::enable_call_for_test(
            "github.com/pingcap/tidb/pkg/ddl/afterDoModifyColumnSkipReorgCheck",
            move |_| {
                let mut tk2 = tk2.lock().unwrap();
                tk2.must_exec("use test");
                let err = tk2.exec_to_err("insert into t values ('a ')");
                inserted.lock().unwrap().push(err.is_some());
            },
        );
        tk.must_exec("alter table t modify column a char(5)");
    }
    assert_eq!(*inserted.lock().unwrap(), [true]);
    tk.must_exec("admin check table t");
    assert_eq!(*got_tp.lock().unwrap(), Some(tidb_model::job_enums::modify_type::NO_REORG_WITH_CHECK));
}

/// Go `TestModifyColumnIndexReorgAllowsNull`: a MODIFY COLUMN that only
/// reorganizes indexes (CHAR(20) -> VARCHAR(10), no NOT NULL) never sets
/// `PreventNullInsertFlag`, so a NULL insert in delete-only succeeds.
#[test]
fn test_modify_column_index_reorg_allows_null() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (id int primary key, c char(20) collate utf8mb4_bin, index idx(c))");
    tk.must_exec("insert into t values (1, 'a')");
    let TableEntry::Kv(table) = tk.get_table_by_name("test", "t") else {
        panic!("t is not a KV table");
    };
    let table_id = table.meta().read().id;

    let got_tp = Arc::new(Mutex::new(None::<u8>));
    let seen = got_tp.clone();
    let _tp = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/getModifyColumnType", move |tp| {
        *seen.lock().unwrap() = Some(*tp.downcast_mut::<u8>().expect("the modify column type"));
    });
    let observed = Arc::new(Mutex::new(None::<(bool, Option<String>)>));
    let record = observed.clone();
    let tk2 = Mutex::new(tk.new_tk());
    let _step = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", move |job| {
        let job = job.downcast_mut::<tidb_model::Job>().unwrap();
        if job.table_id != table_id
            || job.type_ != tidb_model::ActionType::ACTION_MODIFY_COLUMN
            || job.schema_state != tidb_model::SchemaState::DELETE_ONLY
        {
            return;
        }
        let mut record = record.lock().unwrap();
        if record.is_some() {
            return;
        }
        let mut tk2 = tk2.lock().unwrap();
        let TableEntry::Kv(table) = tk2.get_table_by_name("test", "t") else {
            panic!("t is not a KV table");
        };
        let prevent_null_insert = table
            .columns()
            .iter()
            .map(|column| column.read())
            .find(|column| {
                column.state == tidb_model::SchemaState::PUBLIC && column.name.original().eq_ignore_ascii_case("c")
            })
            .is_some_and(|column| {
                column.get_flag() & u64::from(tidb_parser_types::field_type::FieldTypeFlags::PREVENT_NULL_INSERT) != 0
            });
        let insert_err = tk2.exec_to_err("insert into test.t values (2, null)").map(|error| error.to_string());
        *record = Some((prevent_null_insert, insert_err));
    });

    tk.must_exec("alter table t modify column c varchar(10) collate utf8mb4_bin");
    assert_eq!(*got_tp.lock().unwrap(), Some(tidb_model::job_enums::modify_type::INDEX_REORG));
    assert_eq!(*observed.lock().unwrap(), Some((false, None)));
    tk.must_query("select * from t order by id").check(["1 a", "2 <nil>"]);
    tk.must_exec("admin check table t");
}

/// Go `TestModifyColumnWithIndexesWriteConflict`: a DELETE that a
/// concurrent UPDATE conflicts with (`duringTableCommonRemoveRecord`) and an
/// INSERT after a schema reload, both during a MODIFY COLUMN's reorg, leave
/// the table consistent.
#[test]
fn test_modify_column_with_indexes_write_conflict() {
    use std::sync::{Arc, Once};
    use tidb_goruntime::sync::Mutex;
    let _lossy = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/disableLossyDDLOptimization", "return(true)");

    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set @@global.tidb_general_log=1;");
    tk.must_exec(
        "CREATE TABLE t (
            id int NOT NULL AUTO_INCREMENT,
            val0 varchar(16) NOT NULL,
            val1 int NOT NULL,
            padding varchar(256) NOT NULL DEFAULT '',
            PRIMARY KEY (id)
        );",
    );
    tk.must_exec("CREATE INDEX val0_idx ON t (val0)");
    tk.must_exec("insert into t (val0, val1, padding) values ('1', 1, 'a'), ('2', 2, 'b'), ('3', 3, 'c')");

    let conflict_once = Arc::new(Once::new());
    let (conflict_tx, conflict_rx) = tidb_goruntime::chan::unbounded::<()>();
    let conflict_tx = Mutex::new(Some(conflict_tx));
    let tk1 = Mutex::new(tk.new_tk());
    let _remove = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/table/tables/duringTableCommonRemoveRecord",
        move |tbl_info| {
            let tbl_info = tbl_info
                .downcast_mut::<tidb_model::GoShared<tidb_model::TableInfo>>()
                .expect("the table info");
            if tbl_info.read().name.lowercase() == "t" {
                conflict_once.call_once(|| {
                    let mut tk1 = tk1.lock().unwrap();
                    tk1.must_exec("use test");
                    // inject a write conflict for the delete DML.
                    tk1.must_exec("update t set val0 = '100' where id = 1;");
                    drop(conflict_tx.lock().unwrap().take());
                });
            }
        },
    );
    let delete_once = Once::new();
    let insert_once = Arc::new(Once::new());
    let tk2 = Arc::new(Mutex::new(Some(tk.new_tk())));
    let tk3 = Arc::new(Mutex::new(tk.new_tk()));
    let conflict_rx = Mutex::new(conflict_rx);
    let deleter = Arc::new(Mutex::new(None));
    let load_diffs = Arc::new(Mutex::new(None));
    let (spawned, enabled) = (Arc::clone(&deleter), Arc::clone(&load_diffs));
    let _reorg = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterReorgWorkForModifyColumn", move |_| {
        delete_once.call_once(|| {
            let mut tk2 = tk2.lock().unwrap().take().expect("one delete");
            *spawned.lock().unwrap() = Some(std::thread::spawn(move || {
                tk2.must_exec("use test");
                tk2.must_exec("delete from t where id = 1;");
            }));
            let (tk3, insert_once) = (Arc::clone(&tk3), Arc::clone(&insert_once));
            *enabled.lock().unwrap() = Some(tidb_failpoint::enable_call_for_test(
                "github.com/pingcap/tidb/pkg/infoschema/issyncer/afterLoadSchemaDiffs",
                move |_| {
                    insert_once.call_once(|| {
                        let mut tk3 = tk3.lock().unwrap();
                        tk3.must_exec("use test");
                        tk3.must_exec("insert into t (val0, val1, padding) values ('4', 4, 'd');");
                    });
                },
            ));
            let _ = conflict_rx.lock().unwrap().recv();
        });
    });
    tk.must_exec("alter table t modify column val0 varchar(8) not null;");
    tk.must_exec("admin check table t;");
    tk.must_query("select * from t order by id;").check(["2 2 2 b", "3 3 3 c", "4 4 4 d"]);
    if let Some(deleter) = deleter.lock().unwrap().take() {
        deleter.join().expect("the delete");
    }
    drop(load_diffs.lock().unwrap().take());
}

/// Go `isPointGetConvertableSchema`: a DML source reads the columns a running
/// MODIFY COLUMN has not published (`WritableCols` / `DeletableCols`), so a
/// point predicate stays a scan under its `SelectLock`, which locks only after
/// the statement has read its rows; a SELECT reads the public columns and
/// still gets a locking `Point_Get`. Expected plans: Go master (77d801c00b), a
/// testkit probe in the same callback, identical on the NextGen kernel.
#[test]
fn test_dml_point_reads_keep_their_select_lock_during_modify_column_reorg() {
    use std::sync::Arc;
    use tidb_goruntime::sync::Mutex;
    let _lossy = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/disableLossyDDLOptimization", "return(true)");
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (id int primary key, val0 varchar(16) not null, b int, unique key ub(b), key(val0))");
    tk.must_exec("insert into t values (1, '1', 1), (2, '2', 2)");
    let tk2 = Mutex::new(Some(tk.new_tk()));
    let plans = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&plans);
    let _reorg = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterReorgWorkForModifyColumn", move |_| {
        let Some(mut tk2) = tk2.lock().unwrap().take() else {
            return;
        };
        tk2.must_exec("use test");
        tk2.must_exec("begin pessimistic");
        for sql in [
            "explain format='brief' delete from t where id = 1",
            "explain format='brief' update t set b = 5 where id = 1",
            "explain format='brief' delete from t where b = 1",
            "explain format='brief' delete from t where id in (1, 2)",
            "explain format='brief' select * from t where id = 1 for update",
        ] {
            let result = tk2.must_query(sql);
            seen.lock().unwrap().push(result.rows().iter().map(|row| row.join(" ")).collect::<Vec<_>>());
        }
        tk2.must_exec("rollback");
    });
    tk.must_exec("alter table t modify column val0 varchar(8) not null");
    let plans = plans.lock().unwrap();
    assert_eq!(
        *plans,
        [
            vec![
                "Delete N/A root  N/A",
                "└─SelectLock 1.00 root  for update 0",
                "  └─TableReader 1.00 root  data:TableRangeScan",
                "    └─TableRangeScan 1.00 cop[tikv] table:t range:[1,1], keep order:false, stats:pseudo",
            ],
            vec![
                "Update N/A root  N/A",
                "└─SelectLock 1.00 root  for update 0",
                "  └─TableReader 1.00 root  data:TableRangeScan",
                "    └─TableRangeScan 1.00 cop[tikv] table:t range:[1,1], keep order:false, stats:pseudo",
            ],
            vec![
                "Delete N/A root  N/A",
                "└─SelectLock 1.00 root  for update 0",
                "  └─IndexLookUp 1.00 root  ",
                "    ├─IndexRangeScan(Build) 1.00 cop[tikv] table:t, index:ub(b) range:[1,1], keep order:false, stats:pseudo",
                "    └─TableRowIDScan(Probe) 1.00 cop[tikv] table:t keep order:false, stats:pseudo",
            ],
            vec![
                "Delete N/A root  N/A",
                "└─SelectLock 2.00 root  for update 0",
                "  └─TableReader 2.00 root  data:TableRangeScan",
                "    └─TableRangeScan 2.00 cop[tikv] table:t range:[1,1], [2,2], keep order:false, stats:pseudo",
            ],
            vec!["Point_Get 1.00 root table:t handle:1, lock"],
        ]
    );
}

/// The same Go rule across DROP COLUMN's states: an UPDATE reads
/// `WritableCols()`, so the write-only column keeps its point read a scan under
/// `SelectLock`; a DELETE prunes every column but the handle's and the
/// indexes', so the dropped column leaves its read and the point get stays.
/// Expected plans: Go master (77d801c00b), a testkit probe at
/// `beforeRunOneJobStep` (the schema the previous step published).
#[test]
fn test_dml_point_reads_follow_the_columns_they_read_during_drop_column() {
    use std::sync::Arc;
    use tidb_goruntime::sync::Mutex;
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (id int primary key, b int, c int)");
    tk.must_exec("insert into t values (1, 1, 1), (2, 2, 2)");
    let tk2 = Mutex::new(tk.new_tk());
    let plans = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&plans);
    let _step = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", move |job| {
        let job = job.downcast_mut::<tidb_model::Job>().unwrap();
        if job.type_ != tidb_model::ActionType::ACTION_DROP_COLUMN {
            return;
        }
        let state = job.schema_state;
        let mut seen = seen.lock().unwrap();
        if seen.iter().any(|(seen_state, _)| *seen_state == state) {
            return;
        }
        let mut tk2 = tk2.lock().unwrap();
        tk2.must_exec("use test");
        tk2.must_exec("begin pessimistic");
        let rows = ["delete from t where id = 1", "update t set b = 5 where id = 1"]
            .into_iter()
            .map(|sql| {
                let result = tk2.must_query(&format!("explain format='brief' {sql}"));
                result.rows().iter().map(|row| row.join(" ")).collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        tk2.must_exec("rollback");
        seen.push((state, rows));
    });
    tk.must_exec("alter table t drop column c");
    let point = |root: &str| vec![format!("{root} N/A root  N/A"), "└─Point_Get 1.00 root table:t handle:1, lock".to_owned()];
    let scan = vec![
        "Update N/A root  N/A".to_owned(),
        "└─SelectLock 1.00 root  for update 0".to_owned(),
        "  └─TableReader 1.00 root  data:TableRangeScan".to_owned(),
        "    └─TableRangeScan 1.00 cop[tikv] table:t range:[1,1], keep order:false, stats:pseudo".to_owned(),
    ];
    let plans = plans.lock().unwrap();
    assert_eq!(
        *plans,
        [
            (tidb_model::SchemaState::PUBLIC, vec![point("Delete"), point("Update")]),
            (tidb_model::SchemaState::WRITE_ONLY, vec![point("Delete"), scan]),
            (tidb_model::SchemaState::DELETE_ONLY, vec![point("Delete"), point("Update")]),
            (tidb_model::SchemaState::DELETE_REORGANIZATION, vec![point("Delete"), point("Update")]),
        ]
    );
}

/// Go `TestModifyColumnTypeWhenInterception`: a reorg timeout in one region
/// (`MockReorgTimeoutInOneRegion`) re-runs the job, and every row's warning
/// is still counted once.
#[test]
fn test_modify_column_type_when_interception() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");

    // Test normal warnings.
    tk.must_exec("create table t(a int primary key, b decimal(4,2))");

    let count = 1024 * 4;
    // Add some rows.
    let values = (1..=count).map(|i| format!("({i}, {:.6})", 11.22)).collect::<Vec<_>>().join(",");
    tk.must_exec(&format!("insert into t values{values}"));
    // Make the regions scale like: [1, 1024), [1024, 2048), [2048, 3072), [3072, 4096]
    tk.must_query("split table t between(0) and (4096) regions 4");

    let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/MockReorgTimeoutInOneRegion", "return(true)");
    tk.must_exec("alter table t modify column b decimal(3,1)");
    tk.must_query("show warnings").check([
        "Warning 1292 4096 warnings with this error code, first warning: Truncated incorrect DECIMAL value: '11.22'",
    ]);
    assert_eq!(tidb_ddl_build::table_backfill::TEST_CHECK_REORG_TIMEOUT.load(std::sync::atomic::Ordering::SeqCst), 1);
}

/// Go `writePhysicalTableRecord` ends when every task of the range is done:
/// the last rows of the recorded range may be gone by then.
#[test]
fn test_reorg_ends_when_the_last_rows_of_its_range_are_deleted() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for ddl in ["alter table t modify column b varchar(20)", "alter table t remove partitioning"] {
        let mut tk = TestKit::new();
        tk.must_exec("use test");
        tk.must_exec("create table t (id int primary key, b int) partition by hash (id) partitions 1");
        let values = (1..=100).map(|i| format!("({i}, {i})")).collect::<Vec<_>>().join(",");
        tk.must_exec(&format!("insert into t values {values}"));
        let tk2 = Mutex::new(tk.new_tk());
        let steps = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&steps);
        let _step = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", move |job| {
            let job = job.downcast_mut::<tidb_model::Job>().unwrap();
            if job.schema_state != tidb_model::SchemaState::WRITE_REORGANIZATION {
                return;
            }
            match seen.fetch_add(1, Ordering::SeqCst) {
                // The first step records the range, the next ones fill it.
                1 => tk2.lock().unwrap().must_exec("delete from test.t where id >= 90"),
                // It never ends: give up, so that the statement fails.
                200 => {
                    tk2.lock().unwrap().must_query(&format!("admin cancel ddl jobs {}", job.id));
                }
                _ => {}
            }
        });
        tk.must_exec(ddl);
        assert!(steps.load(Ordering::SeqCst) > 1, "{ddl}: the rows were deleted during the reorganization");
        tk.must_query("select count(*), max(id), max(b + 0) from t").check(["89 89 89"]);
        tk.must_exec("admin check table t");
    }
}

/// Go `doModifyColumnTypeWithData` moves a masking policy to the new column in
/// the step that makes it public: another session never reads it unmasked.
#[test]
fn test_masked_column_stays_masked_during_modify_column() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("create table t (id int primary key, s bigint)");
    tk.must_exec("insert into t values (1, 111111), (2, 222222)");
    tk.must_exec("create masking policy p on t(s) as case when s > 0 then 0 else s end enable");
    let tk2 = Mutex::new(tk.new_tk());
    let reads = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&reads);
    let _step = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", move |job| {
        let job = job.downcast_mut::<tidb_model::Job>().unwrap();
        if job.type_ == tidb_model::ActionType::ACTION_MODIFY_COLUMN {
            let result = tk2.lock().unwrap().must_query("select s from test.t order by id");
            seen.lock().unwrap().push(result.rows().concat());
        }
    });
    tk.must_exec("alter table t modify column s bigint unsigned");
    let reads = reads.lock().unwrap();
    assert!(reads.len() > 4, "{reads:?}");
    assert!(reads.iter().all(|read| read == &["0", "0"]), "{reads:?}");
}
