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

//! Go `buildUpdateLists`'s resolution of a single-table UPDATE's `SET`
//! columns: each is found among the table's names (an alias REPLACES the table
//! name as the only qualifier), `_tidb_rowid` is writable only under
//! `tidb_opt_write_row_id`, and a generated column accepts only `DEFAULT`
//! (`IsDefaultExprSameColumn`), which leaves it to its expression.

use tidb_model::TableInfoHolder;
use tidb_ast::{Expr, UpdateKind, UpdateStmt};
use tidb_datatype::{FieldName, FieldNameMetadata, IdentifierMetadata};
use tidb_exprctx::Columns;

use tidb_infoschema::table_source::TableSource;
use super::update_build::WRITE_ROW_ID_REFUSED;
use super::{find_field_name, PlanBuilder};
use tidb_planner_core_base::PlanError;

/// One resolved `SET` item of a single-table UPDATE.
#[derive(Clone, Debug)]
pub struct SingleUpdateAssignment {
    /// The target column's offset in the table's stored row (its place in
    /// `TableInfo.Columns`), or the stored width for `_tidb_rowid` -- the
    /// convention of the multi-table [`UpdateAssign::column`].
    ///
    /// [`UpdateAssign::column`]: tidb_planner_core_operator_physicalop::UpdateAssign::column
    pub column: usize,
    /// The value to rewrite: `None` for a generated column's own `DEFAULT`
    /// (the generation expression stays the value source); a bare `DEFAULT`
    /// is the assigned column's own default.
    pub value: Option<Expr>,
}

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// The `ColumnInfo.ID` of a single-table UPDATE's target column at
    /// `offset` in the table's stored row.
    pub(crate) fn single_update_target_column_id(&self, update: &UpdateStmt, offset: usize) -> Option<i64> {
        let UpdateKind::Single(table_ref) = &update.kind else {
            return None;
        };
        let (database, written) = self.update_table_path(table_ref).ok()?;
        let table = self.source.find_table(&database, &written)?;
        let info = table.table_info.as_ref()?;
        let info = info.read();
        info.columns.iter_deref().nth(offset).map(|column| column.read().id)
    }

    /// Resolves every assignment of a single-table UPDATE, in `SET` order.
    pub fn resolve_single_update_assignments(
        &self,
        update: &UpdateStmt,
        allow_write_row_id: bool,
    ) -> Result<Vec<SingleUpdateAssignment>, PlanError> {
        let UpdateKind::Single(table_ref) = &update.kind else {
            return Err(PlanError::internal(
                "single-table resolution is for a single-table UPDATE",
            ));
        };
        let (database, written) = self.update_table_path(table_ref)?;
        let visible = table_ref.alias.as_deref().unwrap_or(&written);
        // Go `buildUpdateLists`: each target is found among the read's output
        // names first; one of a view's makes that source the target, which is
        // not updatable.
        let not_updatable = || {
            PlanError::from(
                tidb_plannererrors::ERR_NON_UPDATABLE_TABLE
                    .gen_with_stack_by_args(&[visible.to_owned().into(), "UPDATE".into()]),
            )
        };
        let unknown_column = |assignment: &tidb_ast::Assignment| {
            PlanError::from(tidb_plannererrors::ERR_UNKNOWN_COLUMN.gen_with_stack_by_args(&[
                assignment.col.last().map_or("", |name| name.as_str()).into(),
                "field list".into(),
            ]))
        };
        let source_name = |column: &str| {
            FieldName::new(FieldNameMetadata {
                original_table: IdentifierMetadata::new(written.as_str()),
                original_column: IdentifierMetadata::new(column),
                database: IdentifierMetadata::new(database.as_str()),
                table: IdentifierMetadata::new(visible),
                column: IdentifierMetadata::new(column),
            })
        };
        // Go `buildDataSource`: a sequence reads as a TableDual, which has
        // no columns, so every assignment names an unknown column.
        let found = self.source.try_find_table(&database, &written)?;
        if self.source.find_sequence(&database, &written).is_some()
            || found.is_some_and(|table| {
                table.table_info.as_ref().is_some_and(|info| info.read().is_sequence())
            })
        {
            let assignment = update.assignments.first().ok_or_else(not_updatable)?;
            return Err(unknown_column(assignment));
        }
        let non_updatable_columns = match found {
            None => self.source.try_find_view(&database, &written)?.map(|view| &view.columns),
            Some(_) => None,
        };
        if let Some(columns) = non_updatable_columns {
            let names: Vec<FieldName> =
                columns.iter().map(|column| source_name(column.read().name.original())).collect();
            let assignment = update.assignments.first().ok_or_else(not_updatable)?;
            return Err(find_field_name(&names, &assignment.col)
                .ok()
                .flatten()
                .map_or_else(|| unknown_column(assignment), |_| not_updatable()));
        }
        let table = self.source.try_find_table(&database, &written)?.ok_or_else(|| {
            PlanError::from(
                tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                    .fast_gen_by_args(&[(&database).into(), (&written).into()]),
            )
        })?;
        let field = |column: &str| {
            FieldName::new(FieldNameMetadata {
                original_table: IdentifierMetadata::new(written.as_str()),
                original_column: IdentifierMetadata::new(column),
                database: IdentifierMetadata::new(table.db_name.as_str()),
                table: IdentifierMetadata::new(visible),
                column: IdentifierMetadata::new(column),
            })
        };
        let columns: Vec<&tidb_infoschema::table_source::SourceColumn> = table
            .columns
            .iter()
            .filter(|column| {
                let column = column.read();
                !column.hidden && column.state == tidb_model::SchemaState::PUBLIC
            })
            .collect();
        let mut names: Vec<FieldName> = columns.iter().map(|column| field(column.read().name.original())).collect();
        // Go exposes the heap handle to assignment admission, independently of
        // whether anything else names it.
        let extra_handle = !table.pk_is_handle() && !table.is_common_handle() && !table.is_memory_table;
        if extra_handle {
            names.push(field(tidb_model::column::EXTRA_HANDLE_NAME));
        }
        // A name's position counts the visible columns; the stored row also
        // holds the hidden ones, wherever DDL placed them.
        let stored_offset = |position: usize| {
            columns.get(position).map_or(table.columns.len(), |named| {
                table
                    .columns
                    .iter()
                    .position(|column| column.read().id == named.read().id)
                    .expect("a visible column is one of the table's columns")
            })
        };
        let mut resolved = Vec::with_capacity(update.assignments.len());
        for assignment in &update.assignments {
            let column = find_field_name(&names, &assignment.col).ok().flatten().ok_or_else(|| unknown_column(assignment))?;
            // Go master `buildUpdateLists`: the assignment's table, by its
            // visible name.
            if let Some(info) = &table.table_info {
                crate::util::check_mview_updatable(&crate::util::MViewSessionVars::of(self.ctx), &info.read(), visible, "UPDATE")?;
            }
            if extra_handle && column == columns.len() && !allow_write_row_id {
                return Err(PlanError::internal(WRITE_ROW_ID_REFUSED));
            }
            if columns.get(column).is_some_and(|column| column.read().is_generated()) {
                let own_default = match &assignment.value {
                    Expr::Default(None) => true,
                    Expr::Default(Some(path)) => find_field_name(&names, path) == Ok(Some(column)),
                    _ => false,
                };
                if !own_default {
                    return Err(PlanError::from(
                        tidb_plannererrors::ERR_BAD_GENERATED_COLUMN
                            .gen_with_stack_by_args(&[
                                (columns[column].read().name.original().to_owned()).into(),
                                written.into(),
                            ]),
                    ));
                }
                // Go `buildUpdateLists` rewrites the DEFAULT, which reads the
                // column's default value (1364 without one), before it drops
                // the generated column's assignment.
                if self.default_evaluator.is_some() {
                    self.eval_default_expr(&assignment.col, &names)?;
                }
                resolved.push(SingleUpdateAssignment {
                    column: stored_offset(column),
                    value: None,
                });
                continue;
            }
            let value = match &assignment.value {
                Expr::Default(None) => Expr::Default(Some(assignment.col.clone().into())),
                value => value.clone(),
            };
            resolved.push(SingleUpdateAssignment {
                column: stored_offset(column),
                value: Some(value),
            });
        }
        // Go `buildUpdate`: a memory table's read has no handle to update by.
        if table.is_memory_table {
            return Err(tidb_plannererrors::ERR_PRIVILEGE_CHECK_FAIL.gen_with_stack_by_args(&["UPDATE".into()]).into());
        }
        Ok(resolved)
    }
}
