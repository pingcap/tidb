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

//! Go `table.go`.

use std::fmt::Write as _;

use chrono::{DateTime, Days, Local};
use tidb_domain_core::sys_session::DomainSysSession;
use tidb_gocontext::Context;
use tidb_infoschema::{SessionExtendedInfoSchema, TableEntry};
use tidb_mysql::consts::WorkloadSchema;
use tidb_sqlescape::must_escape_sql_text;
use tidb_terror::MysqlError;

use crate::utils::{generate_partition_def, parse_partition_name, partition_names};
use crate::worker::{exec_retry, RepositoryTable, TableType, Worker};

/// Go `is.TableByName(ctx, schema, table)`.
pub(crate) fn table_by_name<'a>(is: &'a SessionExtendedInfoSchema, schema: &str, table: &str) -> Result<&'a TableEntry, String> {
    is.table_by_name(schema, table).map_err(|error| MysqlError::from_terror(&error).error_string())
}

/// What `each` writes for every one of `tbl.Cols()`.
fn write_cols(sb: &mut String, tbl: &TableEntry, each: impl Fn(&mut String, &tidb_model::ColumnInfo)) {
    for (_, column) in tbl.base_table().map(|table| table.visible_cols()).unwrap_or_default() {
        each(sb, &column.read());
    }
}

/// Go `buildCreateQuery`.
pub(crate) fn build_create_query(sess: &dyn DomainSysSession, rt: &RepositoryTable) -> Result<String, String> {
    let is = sess.get_txn_info_schema();
    let tbl = table_by_name(&is, rt.schema, rt.table)?;
    if rt.table_type == TableType::Metadata {
        return Err("buildCreateQuery invoked on metadataTable".to_owned());
    }

    let mut sb = must_escape_sql_text(
        "CREATE TABLE IF NOT EXISTS %n.%n (",
        &[WorkloadSchema.into(), rt.dest_table.as_str().into()],
    );
    if rt.table_type == TableType::Snapshot {
        sb.push_str("`SNAP_ID` INT UNSIGNED NOT NULL, ");
    }
    sb.push_str("`TS` DATETIME NOT NULL, ");
    sb.push_str("`INSTANCE_ID` VARCHAR(64) DEFAULT NULL");
    write_cols(&mut sb, tbl, |sb, v| {
        sb.push_str(&must_escape_sql_text(", %n ", &[v.name.original().into()]));
        let _ = write!(sb, "{} COMMENT ", v.field_type.type_desc(tidb_datatype::strict_integer_display_width()));
        sb.push_str(&must_escape_sql_text("%? ", &[v.comment.as_str().into()]));
    });
    sb.push_str(") DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin ");
    Ok(sb)
}

/// Go `buildInsertQuery`, whose callers first look for `rt.insertStmt`: the
/// statement is built once.
pub(crate) fn build_insert_query<'a>(sess: &dyn DomainSysSession, rt: &'a RepositoryTable) -> Result<&'a str, String> {
    if let Some(insert) = rt.insert_stmt.get() {
        return Ok(insert);
    }
    let is = sess.get_txn_info_schema();
    let tbl = table_by_name(&is, rt.schema, rt.table)?;
    let values = match rt.table_type {
        TableType::Metadata => return Err("buildInsertQuery invoked on metadataTable".to_owned()),
        TableType::Snapshot => "%?, now(), %?",
        TableType::Sampling => "now(), %?",
    };

    let write_names = |sb: &mut String| {
        write_cols(sb, tbl, |sb, v| sb.push_str(&must_escape_sql_text(", %n", &[v.name.original().into()])));
    };
    let mut sb = must_escape_sql_text("INSERT %n.%n (", &[WorkloadSchema.into(), rt.dest_table.as_str().into()]);
    if rt.table_type == TableType::Snapshot {
        sb.push_str("`SNAP_ID`, ");
    }
    sb.push_str("`TS`, ");
    sb.push_str("`INSTANCE_ID`");
    write_names(&mut sb);
    let _ = write!(sb, ") SELECT {values}");
    write_names(&mut sb);
    sb.push_str(&must_escape_sql_text(" FROM %n.%n", &[rt.schema.into(), rt.table.into()]));
    Ok(rt.insert_stmt.get_or_init(|| sb))
}

impl Worker {
    /// Go `createAllTables`.
    pub(crate) fn create_all_tables(&self, ctx: &Context, now: DateTime<Local>) -> Result<(), String> {
        self.with_session(|sess| {
            let is = sess.get_latest_info_schema();
            if !is.schema_exists(WorkloadSchema) {
                exec_retry(ctx, sess, &format!("create database if not exists {WorkloadSchema}"), &[])?;
            }

            for tbl in self.workload_tables().iter() {
                if check_table_exists_by_is(&is, &tbl.dest_table, None) {
                    continue;
                }
                let (mut create_stmt, col) = if tbl.table_type == TableType::Metadata {
                    (tbl.create_stmt.clone(), "BEGIN_TIME")
                } else {
                    (build_create_query(sess, tbl)?, "TS")
                };
                generate_partition_def(&mut create_stmt, col, now)?;
                exec_retry(ctx, sess, &create_stmt, &[])?;
            }

            let is = sess.get_latest_info_schema();
            self.create_all_partitions(ctx, sess, &is, now)
        })
    }

    /// Go `checkTablesExists`.
    pub(crate) fn check_tables_exists(&self, now: DateTime<Local>) -> bool {
        self.with_session(|sess| {
            let is = sess.get_latest_info_schema();
            Ok(self.workload_tables().iter().all(|table| check_table_exists_by_is(&is, &table.dest_table, Some(now))))
        })
        .unwrap_or_default()
    }
}

/// Go `checkTableExistsByIS`; `None` is Go's `zeroTime`.
pub(crate) fn check_table_exists_by_is(is: &SessionExtendedInfoSchema, tbl_name: &str, now: Option<DateTime<Local>>) -> bool {
    let Some(now) = now else {
        return is.table_exists(WorkloadSchema, tbl_name);
    };

    // check for partitions, too: the table must have one for tomorrow.
    let Ok(tb_schema) = is.table_by_name(WorkloadSchema, tbl_name) else {
        return false;
    };
    let last = partition_names(&tb_schema.meta().read()).pop();
    // It doesn't matter if now has a timestamp.
    let tomorrow = tidb_go_zoneinfo::date(&Local, now.naive_local() + Days::new(1));
    last.and_then(|last| parse_partition_name(&last).ok()).is_some_and(|ot| ot > tomorrow)
}
