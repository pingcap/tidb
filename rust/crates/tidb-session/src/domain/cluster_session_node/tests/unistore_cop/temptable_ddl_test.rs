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

//! Go `pkg/table/temptable/ddl_test.go`.

use std::sync::Arc;

use tidb_ast::CiString;
use tidb_infoschema::session_tables::{table_by_name, SessionTables};
use tidb_kv::kv_storage::Storage;
use tidb_kv::Key;
use tidb_model::db::DBInfo;
use tidb_model::{ColumnInfo, GoShared, GoSharedPointerSlice, SchemaState, TableInfo};
use tidb_temptable::{get_temporary_table_ddl, SessionData, TemporaryTableContext};

struct Sctx {
    store: Arc<dyn Storage>,
    local_temporary_tables: SessionTables,
    temporary_table_data: Option<SessionData>,
}

impl TemporaryTableContext for Sctx {
    fn local_temporary_tables(&mut self) -> &mut SessionTables {
        &mut self.local_temporary_tables
    }

    fn get_store(&self) -> Arc<dyn Storage> {
        Arc::clone(&self.store)
    }

    fn temporary_table_data(&mut self) -> &mut Option<SessionData> {
        &mut self.temporary_table_data
    }
}

impl Sctx {
    fn create(&mut self, db: &str, table: &str) -> Result<(), i32> {
        get_temporary_table_ddl(self)
            .create_local_temporary_table(&new_mock_schema(db), new_mock_table(table))
            .map_err(code)
    }

    fn drop(&mut self, db: &str, table: &str) -> Result<(), i32> {
        get_temporary_table_ddl(self).drop_local_temporary_table(db, table).map_err(code)
    }

    fn truncate(&mut self, db: &str, table: &str) -> Result<(), i32> {
        get_temporary_table_ddl(self).truncate_local_temporary_table(db, table).map_err(code)
    }

    /// The id of the table, `None` for one that does not exist.
    fn id(&self, db: &str, table: &str) -> Option<i64> {
        table_by_name(&self.local_temporary_tables, db, table).map(|table| {
            let meta = table.read_meta();
            assert_eq!(meta.state, SchemaState::PUBLIC);
            assert_eq!(meta.db_id, 10);
            assert_eq!(table.table_id(), meta.id);
            meta.id
        })
    }

    fn set(&self, table_id: i64, value: &[u8]) {
        let data = self.temporary_table_data.as_ref().unwrap();
        data.lock().unwrap().set_table_key(table_id, row_key(table_id), value.to_vec()).unwrap();
    }

    fn get(&self, table_id: i64) -> Vec<u8> {
        self.temporary_table_data.as_ref().unwrap().lock().unwrap().get(&row_key(table_id)).unwrap_or_default()
    }
}

fn code(error: tidb_driver_error::DriverError) -> i32 {
    i32::from(error.to_mysql_error().code)
}

fn row_key(table_id: i64) -> Key {
    Key::from_bytes(tidb_tablecodec::table_key::encode_row_key(table_id, &tidb_kv::IntHandle::new(1).encoded()))
}

fn create_test_suite() -> Sctx {
    let stack = tidb_ddl::embedded_store::in_process_stack(&tidb_pd_client::ClusterSecurity::plaintext()).unwrap();
    Sctx { store: Arc::new(stack.opener), local_temporary_tables: SessionTables::new(), temporary_table_data: None }
}

fn new_mock_table(name: &str) -> TableInfo {
    // Go's mock marks no column as the primary key; Rust loads no table whose
    // handle names none.
    let column = |id: i64, name: &str, tp, flags| {
        let mut field_type = tidb_datatype::FieldType::new(tp);
        field_type.add_flags(flags);
        Some(GoShared::new(ColumnInfo {
            id,
            name: CiString::new(name.to_owned()),
            state: SchemaState::PUBLIC,
            offset: id - 1,
            field_type,
            ..ColumnInfo::default()
        }))
    };
    TableInfo {
        name: CiString::new(name.to_owned()),
        columns: GoSharedPointerSlice::from_handles(vec![
            column(1, "c1", tidb_datatype::FieldTypeCode::LongLong, tidb_datatype::FieldTypeFlags::PRI_KEY),
            column(2, "c2", tidb_datatype::FieldTypeCode::Varchar, 0),
        ]),
        pk_is_handle: true,
        temp_table_type: tidb_model::TempTableType::LOCAL,
        ..TableInfo::default()
    }
}

fn new_mock_schema(name: &str) -> DBInfo {
    DBInfo { id: 10, name: CiString::new(name.to_owned()), state: SchemaState::PUBLIC, ..DBInfo::default() }
}

const ERR_TABLE_EXISTS: i32 = 1050;
const ERR_TABLE_NOT_EXISTS: i32 = 1146;

#[test]
fn test_add_local_temporary_table() {
    let mut sctx = create_test_suite();
    // insert t1
    sctx.create("db1", "t1").unwrap();
    assert!(sctx.temporary_table_data.is_some());
    assert_eq!(sctx.id("db1", "t1"), Some(1));
    // insert t2 with data
    sctx.create("db1", "t2").unwrap();
    assert_eq!(sctx.id("db1", "t2"), Some(2));
    // should success to set a key for a table
    sctx.set(1, b"v1");
    assert_eq!(sctx.get(1), b"v1");
    // insert dup table
    assert_eq!(sctx.create("db1", "t1"), Err(ERR_TABLE_EXISTS));
    assert_eq!(sctx.id("db1", "t1"), Some(1));
    // insert should be success for same table name in different db
    sctx.create("db2", "t1").unwrap();
    assert_eq!(sctx.id("db2", "t1"), Some(4));
    // tbl1 still exist
    assert_eq!(sctx.id("db1", "t1"), Some(1));
}

#[test]
fn test_remove_local_temporary_table() {
    let mut sctx = create_test_suite();
    // remove when empty
    assert_eq!(sctx.drop("db1", "t1"), Err(ERR_TABLE_NOT_EXISTS));
    // add one table
    sctx.create("db1", "t1").unwrap();
    assert_eq!(sctx.id("db1", "t1"), Some(1));
    sctx.set(1, b"v1");
    // remove failed when table not found
    assert_eq!(sctx.drop("db1", "t2"), Err(ERR_TABLE_NOT_EXISTS));
    // remove failed when table not found (same table name in different db)
    assert_eq!(sctx.drop("db2", "t1"), Err(ERR_TABLE_NOT_EXISTS));
    // check failed remove should have no effects
    assert_eq!(sctx.id("db1", "t1"), Some(1));
    assert_eq!(sctx.get(1), b"v1");
    // remove success
    sctx.drop("db1", "t1").unwrap();
    assert_eq!(sctx.id("db1", "t1"), None);
    assert!(sctx.get(1).is_empty());
}

#[test]
fn test_truncate_local_temporary_table() {
    let mut sctx = create_test_suite();
    // truncate when empty
    assert_eq!(sctx.truncate("db1", "t1"), Err(ERR_TABLE_NOT_EXISTS));
    assert!(sctx.local_temporary_tables.is_empty());
    assert!(sctx.temporary_table_data.is_none());
    // add one table
    sctx.create("db1", "t1").unwrap();
    assert_eq!(sctx.id("db1", "t1"), Some(1));
    sctx.set(1, b"v1");
    // truncate failed for table not exist
    assert_eq!(sctx.truncate("db1", "t2"), Err(ERR_TABLE_NOT_EXISTS));
    assert_eq!(sctx.truncate("db2", "t1"), Err(ERR_TABLE_NOT_EXISTS));
    // check failed should have no effects
    assert_eq!(sctx.id("db1", "t1"), Some(1));
    assert_eq!(sctx.get(1), b"v1");
    // insert a new tbl
    sctx.create("db1", "t2").unwrap();
    assert_eq!(sctx.id("db1", "t2"), Some(2));
    sctx.set(2, b"v2");
    // truncate success
    sctx.truncate("db1", "t1").unwrap();
    assert_eq!(sctx.id("db1", "t1"), Some(3));
    assert!(sctx.get(1).is_empty());
    // truncate just effect its own data
    assert_eq!(sctx.get(2), b"v2");
}
