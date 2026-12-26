// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The write privileges Go's `buildUpdate` and `buildDelete` append to
//! `b.visitInfo` after they built the read: `UpdatePriv` for each
//! assignment's table (`buildUpdateLists`, with no `authErr`, so a denial is
//! 8121), and `DeletePriv` for each table a DELETE removes rows from (with the
//! `ErrTableaccessDenied` `authErr`).

use tidb_ast::{DeleteKind, DeleteStmt, InsertStmt, UpdateStmt};
use tidb_exprctx::Columns;

use tidb_infoschema::table_source::TableSource;
use super::visit_info::{VisitAuthError, VisitInfo};
use super::PlanBuilder;
use tidb_planner_core_base::PlanError;

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `buildInsert`'s first appends to `b.visitInfo`, before it builds
    /// any value or source: `InsertPriv` on the target (with the
    /// `ErrTableaccessDenied` authErr), then `DeletePriv` for `REPLACE` or
    /// `UpdatePriv` for `ON DUPLICATE KEY UPDATE`.
    pub fn append_insert_target_visits(&mut self, insert: &InsertStmt, database: &str, table: &str) {
        let (database, table) = (
            tidb_mysql::to_lowercase(database),
            tidb_mysql::to_lowercase(table),
        );
        let named = |privilege, command: &'static str| VisitInfo {
            privilege,
            database: database.clone().into(),
            table: table.clone().into(),
            column: tidb_ast::Name::default(),
            error: VisitAuthError::TableAccessDenied {
                command,
                table: table.clone().into(),
            },
            dynamic_privs: Vec::new(),
            dynamic_with_grant: false,
            alter_writable: false,
        };
        self.visit_info.push(named(tidb_mysql::InsertPriv, "INSERT"));
        if insert.replace {
            self.visit_info.push(named(tidb_mysql::DeletePriv, "DELETE"));
        } else if !insert.on_duplicate.is_empty() {
            self.visit_info.push(named(tidb_mysql::UpdatePriv, "UPDATE"));
        }
    }

    /// Go `buildUpdateLists`'s `appendVisitInfo(UpdatePriv, dbName,
    /// name.OrigTblName.L, ...)` per assignment, each distinct table once
    /// (a repeat of the same lowered pair checks nothing new).
    pub fn update_write_visits(&mut self, update: &UpdateStmt) -> Result<Vec<VisitInfo>, PlanError> {
        let mut visits: Vec<VisitInfo> = Vec::new();
        // The read's own build reported the warnings of the table refs.
        let reported = self.ctx.warning_count();
        let targets = self.resolve_update_targets(update)?;
        self.ctx.truncate_warnings(reported);
        for target in targets {
            let database = tidb_mysql::to_lowercase(&target.database);
            let table = tidb_mysql::to_lowercase(&target.table);
            if visits
                .iter()
                .any(|visit| visit.database == database && visit.table == table)
            {
                continue;
            }
            visits.push(VisitInfo {
                privilege: tidb_mysql::UpdatePriv,
                database: database.into(),
                table: table.into(),
                column: tidb_ast::Name::default(),
                error: VisitAuthError::None,
                dynamic_privs: Vec::new(),
                dynamic_with_grant: false,
                alter_writable: false,
            });
        }
        Ok(visits)
    }

    /// Go `buildDelete`'s `appendVisitInfo(DeletePriv, ...)`: one per target
    /// of a multi-table DELETE (each distinct table once), or the only table
    /// of a single-table one -- a common table expression being
    /// `ErrNonUpdatableTable`.
    pub fn delete_write_visits(&self, delete: &DeleteStmt) -> Result<Vec<VisitInfo>, PlanError> {
        let tables: Vec<(String, String)> = match &delete.kind {
            DeleteKind::Multi { .. } => self
                .resolve_delete_targets(delete)?
                .into_iter()
                .map(|target| (target.database, target.table))
                .collect(),
            DeleteKind::Single(table) => {
                if let [name] = table.name.as_slice() {
                    if delete.with.as_ref().is_some_and(|with| {
                        with.ctes.iter().any(|cte| {
                            tidb_mysql::lowercase_equal(&cte.name, name)
                        })
                    }) {
                        return Err(PlanError::from(
                            tidb_plannererrors::ERR_NON_UPDATABLE_TABLE
                                .gen_with_stack_by_args(&[
                                    (table.name.join(".")).into(),
                                    "DELETE".into(),
                                ]),
                        ));
                    }
                }
                // Go `buildDelete`'s single-table arm: a view, then a
                // sequence, then `CheckMViewUpdatable`, by the name written.
                let (database, name) = self.update_table_path(table)?;
                let written = table.name.last().map_or("", |part| part.as_str());
                if self.source.try_find_view(&database, &name)?.is_some() {
                    return Err(PlanError::internal(format!(
                        "delete view {written} is not supported now"
                    )));
                }
                if self.source.find_sequence(&database, &name).is_some() {
                    return Err(PlanError::internal(format!(
                        "delete sequence {written} is not supported now"
                    )));
                }
                if let Some(info) = self
                    .source
                    .try_find_table(&database, &name)?
                    .and_then(|meta| meta.table_info.as_ref())
                {
                    crate::util::check_mview_updatable(
                        &crate::util::MViewSessionVars::of(self.ctx),
                        &info.read(),
                        written,
                        "DELETE",
                    )?;
                }
                vec![(database, name)]
            }
        };
        let mut visits: Vec<VisitInfo> = Vec::new();
        for (database, table) in tables {
            let database = tidb_mysql::to_lowercase(&database);
            let table = tidb_mysql::to_lowercase(&table);
            if visits
                .iter()
                .any(|visit| visit.database == database && visit.table == table)
            {
                continue;
            }
            visits.push(VisitInfo {
                privilege: tidb_mysql::DeletePriv,
                database: database.into(),
                table: table.clone().into(),
                column: tidb_ast::Name::default(),
                error: VisitAuthError::TableAccessDenied {
                    command: "DELETE",
                    table: table.into(),
                },
                dynamic_privs: Vec::new(),
                dynamic_with_grant: false,
                alter_writable: false,
            });
        }
        Ok(visits)
    }
}

