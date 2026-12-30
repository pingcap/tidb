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

//! Go `pkg/table/temptable` (`ddl.go`): `TemporaryTableDDL` over the
//! session that runs it -- creating, dropping and truncating the session's LOCAL
//! temporary tables (Go `SessionVars.LocalTemporaryTables`).

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use tidb_driver_error::DriverError;
use tidb_infoschema::session_tables::{self, SessionTables};
use std::sync::Arc;
use tidb_goruntime::sync::Mutex;

use tidb_kv::storage::StorageError;
use tidb_kv::kv_storage::Storage;
use tidb_meta::transaction::{KvTransaction, Mutator};
use tidb_model::db::DBInfo;
use tidb_model::{SchemaState, TableInfo};
use tidb_table::tables::TableCommon;
use tidb_terror::MysqlError;
use tidb_tablecodec::table_key::encode_table_prefix;
use tidb_kv::Key;
use tidb_variable::temporary_table_data::TemporaryTableData;

pub mod interceptor;

/// What the DDL reads from the session that runs it (Go's `sctx`).
pub trait TemporaryTableContext {
    /// Go `SessionVars.LocalTemporaryTables`.
    fn local_temporary_tables(&mut self) -> &mut SessionTables;

    /// Go `sctx.GetStore()`.
    fn get_store(&self) -> Arc<dyn Storage>;

    /// Go `SessionVars.TemporaryTableData`.
    fn temporary_table_data(&mut self) -> &mut Option<SessionData>;
}

pub use tidb_variable::temporary_table_data::SessionData;

/// Go `temptable.TemporaryTableDDL`: the three DDL operations on the
/// session's LOCAL temporary tables.
pub struct TemporaryTableDdl<'a, C: TemporaryTableContext + ?Sized> {
    sctx: &'a mut C,
}

/// Go `temptable.GetTemporaryTableDDL(sctx)`.
pub fn get_temporary_table_ddl<C: TemporaryTableContext + ?Sized>(
    sctx: &mut C,
) -> TemporaryTableDdl<'_, C> {
    TemporaryTableDdl { sctx }
}

/// Go `checkLocalTemporaryExistsAndReturn`'s `ErrTableNotExists`.
fn local_temporary_not_exists(schema: &str, name: &str) -> DriverError {
    DriverError::from(
        tidb_infoschema::err_table_not_exists(&schema, &name),
    )
}

impl<C: TemporaryTableContext + ?Sized> TemporaryTableDdl<'_, C> {
    /// Go `CreateLocalTemporaryTable`: the table, in its database
    /// (`info.DBID = db.ID`), joins the session's LOCAL temporary tables.
    pub fn create_local_temporary_table(&mut self, db: &DBInfo, mut info: TableInfo) -> Result<(), DriverError> {
        ensure_session_data(self.sctx);
        info.db_id = db.id;
        let table = new_temporary_table_from_table_info(self.sctx, info)?;
        session_tables::add_table(self.sctx.local_temporary_tables(), db, table)
            .map_err(|error| DriverError::from(error))
    }

    /// Go `DropLocalTemporaryTable`: the table leaves the session, and its
    /// rows with it.
    pub fn drop_local_temporary_table(&mut self, schema: &str, name: &str) -> Result<(), DriverError> {
        let tables = self.sctx.local_temporary_tables();
        let position = session_tables::position(tables, schema, name)
            .ok_or_else(|| local_temporary_not_exists(schema, name))?;
        let (_, _, table) = tables.remove(position);
        self.clear_temporary_table_records(table.table_id())
    }

    /// Go `TruncateLocalTemporaryTable`: the same metadata under a new table
    /// id, with no rows and fresh allocators.
    pub fn truncate_local_temporary_table(
        &mut self,
        schema: &str,
        name: &str,
    ) -> Result<(), DriverError> {
        let position = session_tables::position(self.sctx.local_temporary_tables(), schema, name)
            .ok_or_else(|| local_temporary_not_exists(schema, name))?;
        let old_tbl_info = self.sctx.local_temporary_tables()[position].2.read_meta().clone();
        let old_id = old_tbl_info.id;
        let new_tbl = new_temporary_table_from_table_info(self.sctx, old_tbl_info)?;
        self.sctx.local_temporary_tables()[position].2 = new_tbl;
        self.clear_temporary_table_records(old_id)
    }

    /// Go `clearTemporaryTableRecords`: every key of table `tbl_id` leaves
    /// the session data.
    fn clear_temporary_table_records(&mut self, tbl_id: i64) -> Result<(), DriverError> {
        let Some(session_data) = self.sctx.temporary_table_data().as_ref() else {
            return Ok(());
        };
        let mut session_data = session_data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let tbl_prefix = Key::from_bytes(encode_table_prefix(tbl_id));
        let end_key = Key::from_bytes(encode_table_prefix(tbl_id + 1));
        let storage_error = |error: StorageError| DriverError::unsupported(format!("{error:?}"));
        let mut keys = Vec::new();
        let mut iter = session_data
            .iter(Some(&tbl_prefix), Some(&end_key))
            .map_err(storage_error)?;
        while iter.valid() {
            let key = iter.key().clone();
            if !key.as_bytes().starts_with(tbl_prefix.as_bytes()) {
                break;
            }
            keys.push(key);
            iter.next().map_err(storage_error)?;
        }
        iter.close();
        for key in keys {
            session_data.delete_table_key(tbl_id, key).map_err(storage_error)?;
        }
        Ok(())
    }
}

/// Go `newTemporaryTableFromTableInfo`: the session's table under a real
/// table id. "We could mock a table ID, but the mocked ID might be identical
/// to an existing real table, and then we'll get into trouble."
fn new_temporary_table_from_table_info<C: TemporaryTableContext + ?Sized>(
    sctx: &C,
    mut tb_info: TableInfo,
) -> Result<TableCommon, DriverError> {
    let ctx = tidb_kv::with_internal_source_type(
        &tidb_gocontext::Context::background(),
        tidb_kv::INTERNAL_TXN_CACHE_TABLE,
    );
    tidb_kv::run_in_new_txn(&ctx, &*sctx.get_store(), true, |_, txn| {
        tb_info.id = Mutator::new(KvTransaction::new(txn)).gen_global_id()?;
        tb_info.state = SchemaState::PUBLIC;
        Ok(())
    })
    .map_err(|error| MysqlError::of_cause(error.as_ref()))?;
    Ok(tidb_table::table_from_meta::local_temporary_table(&tb_info)?)
}

/// Go `ensureSessionData`.
fn ensure_session_data<C: TemporaryTableContext + ?Sized>(sctx: &mut C) {
    sctx.temporary_table_data()
        .get_or_insert_with(|| Arc::new(Mutex::new(TemporaryTableData::new())));
}

