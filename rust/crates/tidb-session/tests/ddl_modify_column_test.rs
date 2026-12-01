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
use std::sync::{Arc, Mutex};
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
