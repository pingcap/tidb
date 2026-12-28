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

//! The checks of the statements that move or remove a whole table, Go
//! `pkg/ddl/executor.go`'s `dropTableObject` and `renameTable` admission.

use tidb_terror::MysqlError;
use tidb_hack::GoToLower;

/// Go `isUndroppableTable` and `dropTableObject`'s refusal of such a table.
///
/// # Errors
///
/// `ErrForbiddenDDL` for a system table TiDB cannot run without.
pub fn check_undroppable_table(schema: &str, table: &str) -> Result<(), tidb_terror::TerrorError> {
    let (schema, table) = (schema.go_to_lower(), table.go_to_lower());
    if crate::ddl_executor::is_system_table_in_next_gen(&schema, &table)
        || schema == "workload_schema"
        || (schema == "mysql" && matches!(table.as_str(), "tidb" | "gc_delete_range" | "gc_delete_range_done"))
    {
        return Err(tidb_dbterror::ERR_FORBIDDEN_DDL
            .fast_gen_by_args(&[format!("Drop tidb system table '{schema}.{table}'").into()]));
    }
    Ok(())
}

/// Facts selected from the original catalog and the ordered rename overlay.
/// The source view flag comes from the original name, as Go ExtractTblInfos does.
pub struct RenameAdmission<'a> {
    /// Source database and table, preserving the submitting identifiers.
    pub source: (&'a str, &'a str),
    /// Destination database and table.
    pub target: (&'a str, &'a str),
    /// Source presence after earlier pairs in this statement.
    pub source_exists: bool,
    /// Destination database presence.
    pub target_schema_exists: bool,
    /// Destination presence after earlier pairs in this statement.
    pub target_exists: bool,
    /// Whether the original source name resolves to a view.
    pub source_is_view: bool,
    /// ALTER permits an identity rename and keeps missing-source precedence.
    pub is_alter: bool,
}

/// Go ExtractTblInfos admission in source order. False means ALTER's no-job
/// identity case; callers retain their existing staging and publication owner.
pub fn check_rename(admission: RenameAdmission<'_>) -> Result<bool, MysqlError> {
    let RenameAdmission {
        source: (from_db, from_name),
        target: (to_db, to_name),
        source_exists,
        target_schema_exists,
        target_exists,
        source_is_view,
        is_alter,
    } = admission;
    let occupied = || {
        tidb_terror::MysqlError::from_terror(
            &tidb_infoschema::infoschema_errors::ERR_TABLE_EXISTS
                .gen_with_stack_by_args(&[(&format!("{to_db}.{to_name}")).into()]),
        )
    };
    if !source_exists {
        if !is_alter && target_exists {
            return Err(occupied());
        }
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_infoschema::err_table_not_exists(&from_db, &from_name),
        ));
    }
    if is_alter
        && from_db.go_to_lower() == to_db.go_to_lower()
        && from_name.go_to_lower() == to_name.go_to_lower()
    {
        return Ok(false);
    }
    if source_is_view && from_db != to_db {
        return Err(MysqlError::from_terror(
            &tidb_infoschema::infoschema_errors::ERR_FORBID_SCHEMA_CHANGE
                .gen_with_stack_by_args(&[from_db.into(), to_db.into()]),
        ));
    }
    if !target_schema_exists {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_ERROR_ON_RENAME.gen_with_stack_by_args(&[
                (&format!("{from_db}.{from_name}")).into(),
                (&format!("{to_db}.{to_name}")).into(),
                168.into(),
                format!("Database `{}` doesn't exist", (to_db)).into(),
            ]),
        ));
    }
    if target_exists {
        return Err(occupied());
    }
    if to_name.go_to_lower().chars().count() > 64 {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_TOO_LONG_IDENT
                .gen_with_stack_by_args(&[to_name.to_string().into()]),
        ));
    }
    Ok(true)
}

/// Go DDLExec.Next removes local names backwards, preserving the persistent
/// order and dropping local names in reverse order after cluster success.
pub fn split_drop_table_targets(
    drop: &tidb_ast::DropTableStmt,
    mut is_local: impl FnMut(&[tidb_ast::Name]) -> bool,
) -> (tidb_ast::DropTableStmt, Vec<tidb_ast::NamePath>) {
    let mut persistent = drop.clone();
    let mut local = Vec::new();
    for index in (0..persistent.names.len()).rev() {
        if is_local(&persistent.names[index]) {
            local.push(persistent.names.remove(index));
        }
    }
    (persistent, local)
}
