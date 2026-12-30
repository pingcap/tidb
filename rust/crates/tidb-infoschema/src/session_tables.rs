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

//! Go `infoschema.SessionTables` (`pkg/infoschema/sessiontables.go`): a
//! session's LOCAL temporary tables, keyed by the lowercased schema and
//! table names (`schemaMap[schema.L].tables[table.L]`). A table keeps the
//! name it was created with (`tbl.Meta().Name.O`).

use tidb_table::tables::TableCommon;

/// The session's LOCAL temporary tables: `(schema.L, table.L, table)`.
pub type SessionTables = Vec<(String, String, TableCommon)>;

/// Where `schema.name` is in `tables`; the lookup lowercases both names.
#[must_use]
pub fn position(tables: &[(String, String, TableCommon)], schema: &str, name: &str) -> Option<usize> {
    if tables.is_empty() {
        return None;
    }
    let (schema, name) = (tidb_hack::go_to_lower_cow(schema), tidb_hack::go_to_lower_cow(name));
    tables
        .iter()
        .position(|(db, table, _)| **db == *schema && **table == *name)
}

/// Go `SessionTables.TableByName`.
#[must_use]
pub fn table_by_name<'a>(
    tables: &'a [(String, String, TableCommon)],
    schema: &str,
    name: &str,
) -> Option<&'a TableCommon> {
    position(tables, schema, name).map(|index| &tables[index].2)
}

/// Go `SessionTables.AddTable`.
///
/// # Errors
///
/// `ErrTableExists` when the schema has a table of the name.
pub fn add_table(tables: &mut SessionTables, db: &tidb_model::db::DBInfo, tbl: TableCommon) -> Result<(), tidb_terror::TerrorError> {
    let (name, id) = {
        let meta = tbl.read_meta();
        (meta.name.clone(), meta.id)
    };
    if table_by_name(tables, db.name.lowercase(), name.lowercase()).is_some()
        || tables.iter().any(|(_, _, table)| table.table_id() == id)
    {
        return Err(crate::infoschema_errors::ERR_TABLE_EXISTS.gen_with_stack_by_args(&[name.original().into()]));
    }
    tables.push((db.name.lowercase().to_owned(), name.lowercase().to_owned(), tbl));
    Ok(())
}
