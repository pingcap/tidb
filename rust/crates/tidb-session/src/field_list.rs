// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `session.FieldList` (`pkg/session/session.go`), which answers
//! `COM_FIELD_LIST`.

use tidb_executor::adapter::ResultFieldMetadata;
use tidb_model::{ColumnInfo, GoShared};

use crate::domain::pipeline_session::result_field_type;
use crate::{DriverError, Session};

impl Session {
    /// Go `session.FieldList`: the public columns of `table_name` in the
    /// current database, each with its `model.ColumnInfo`, whose default
    /// value the answer carries.
    pub fn field_list(
        &self,
        table_name: &str,
    ) -> Result<Vec<(ResultFieldMetadata, GoShared<ColumnInfo>)>, DriverError> {
        let db_name = self.current_database();
        if let Some((_, user, host)) = self.privilege_context() {
            if !self.has_any_scoped_privilege(db_name, table_name, tidb_privilege::all_priv_mask()) {
                return Err(DriverError::from(
                    tidb_plannererrors::ERR_TABLEACCESS_DENIED.gen_with_stack_by_args(&[
                        "SELECT".into(),
                        user.to_owned().into(),
                        host.to_owned().into(),
                        table_name.to_owned().into(),
                    ]),
                ));
            }
        }
        // Go `GetInfoSchema`: the SET-time snapshot, the transaction's
        // schema, then the latest, behind the local temporary tables.
        let table = match self.local_temporary_table(db_name, table_name) {
            Some(table) => Some(table.meta()),
            None => {
                let shared;
                let schema = match (&self.snapshot_schema, self.txn_ctx_stale_catalog()) {
                    (Some((_, schema)), _) | (None, Some(schema)) => schema,
                    (None, None) => {
                        shared = self.lock_catalog()?;
                        &*shared
                    }
                };
                schema
                    .try_table_info_by_name(db_name, table_name)
                    .map_err(|error| DriverError::from(tidb_terror::MysqlError::unknown(error.to_string())))?
                    .map(|(_, table)| table)
            }
        };
        let Some(table) = table else {
            return Err(DriverError::from(
                tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                    .gen_with_stack_by_args(&[db_name.into(), table_name.into()]),
            ));
        };
        let table = table.read();
        Ok(table
            .cols()
            .iter_deref()
            .map(|column| {
                let field = {
                    let info = column.read();
                    ResultFieldMetadata {
                        schema: db_name.into(),
                        table: table_name.into(),
                        org_table: table.name.original().into(),
                        name: info.name.original().into(),
                        org_name: info.name.original().into(),
                        empty_org_name: false,
                        field_type: result_field_type(&info.field_type),
                    }
                };
                (field, column)
            })
            .collect())
    }
}
