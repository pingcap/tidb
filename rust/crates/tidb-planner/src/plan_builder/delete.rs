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

//! Go `buildDelete` (`logical_plan_builder.go:6502`): the read, the tables
//! rows are removed from (`collectTableName`, `resolveMultiDeleteTarget`) and
//! the columns the read keeps for them
//! (`pruneAndBuildColPositionInfoForDelete`), with where each written table's
//! columns sit in a row of the read (`physicalop.TblColPosInfo`), which an
//! UPDATE's layout shares.
//!
//! The columns DELETE reads are the handle's and every index's, because
//! removing a record needs nothing else; the rest is pruned from the read, so
//! `delete from t` scans the narrowest covering index. Go declines for a
//! partitioned table, a partial index, a table with an MV log, and
//! (statement-wide) a table another table's foreign key references.

use tidb_model::TableInfoHolder;
use std::collections::BTreeMap;

use tidb_ast::{DeleteKind, DeleteStmt, Join, JoinNode, Name, TableRef, WithClause};
use tidb_expr::schema::Schema;
use tidb_hack::go_to_lower;

use tidb_infoschema::table_source::{SourceTable, TableSource};
use super::dml_source::DmlWrite;
use super::visit_info::VisitAuthError;
use super::PlanBuilder;
use crate::point_get_plan::is_cte;
use tidb_planner_core_base::PlanError;
use tidb_planner_core_operator_logicalop::LogicalPlan;
use tidb_planner_core_operator_physicalop::physical_common_plans::{TblColPosInfo, WrittenTable};
use tidb_planner_core_operator_physicalop::{
    BasePhysicalPlan, FkTriggerNode, PhysicalDmlRoot, PhysicalPlan, PlanBox,
};
use tidb_planner_util::handle_cols::HandleCols;

/// Go prunes over `DeletableCols()` / `DeletableIndices()`, the columns its
/// DELETE read carries. This read carries Go `Cols()` (the public columns, a
/// column's position its offset); the two agree only while every column is
/// public. During a schema change (a MODIFY COLUMN's changing column, a
/// column being added or dropped) the whole row is kept instead.
fn has_non_public_column(table: &SourceTable) -> bool {
    table
        .table
        .as_ref()
        .is_some_and(|stored| stored.deletable_columns().len() != table.columns.len())
}

/// Go `buildDataSource` reads a DELETE's `DeletableCols()` -- every column
/// -- and `pruneAndBuildColPositionInfoForDelete` then leaves only the
/// handle's and the indexes' columns, unless the table declines pruning (a
/// partitioned table, an MV log, a partial index, or a foreign key in the
/// statement: [`keep_non_public_columns`]). Whether a column a running DDL
/// has not published survives that read, which this read (the public columns
/// only) cannot show; Go `isPointGetConvertableSchema` refuses a point read
/// over such a column.
pub(super) fn delete_read_keeps_non_public_column(table: &SourceTable) -> bool {
    let Some(info) = table.table_info.as_ref() else {
        return false;
    };
    let info = info.read();
    let non_public: Vec<usize> = info
        .columns
        .iter_deref()
        .enumerate()
        .filter(|(_, column)| column.read().state != tidb_model::SchemaState::PUBLIC)
        .map(|(offset, _)| offset)
        .collect();
    if non_public.is_empty() {
        return false;
    }
    if table.is_partitioned()
        || table.has_mlog()
        || info.indices.iter_deref().any(|index| !index.read().condition_expr_string.is_empty())
    {
        return true;
    }
    let handle = info
        .pk_is_handle
        .then(|| info.get_pk_col_info())
        .flatten()
        .map(|column| column.read().offset as usize);
    non_public.into_iter().any(|offset| {
        Some(offset) == handle
            || info.indices.iter_deref().any(|index| {
                index.read().columns.iter_deref().any(|column| column.read().offset as usize == offset)
            })
    })
}

/// A statement with a foreign key prunes no table's read
/// ([`delete_needed_columns`]), so each keeps the columns a running DDL has
/// not published.
fn keep_non_public_columns(plan: &mut LogicalPlan) {
    if let LogicalPlan::DataSource(source) = plan {
        source.dml_reads_non_public_columns = source.table_info.as_ref().is_some_and(|info| {
            info.read().columns.iter_deref().any(|column| column.read().state != tidb_model::SchemaState::PUBLIC)
        });
    }
    let mut children = plan.base_mut().take_children();
    children.iter_mut().for_each(keep_non_public_columns);
    plan.set_children(children);
}

/// One table a DELETE removes rows from, as the statement named it: the
/// base table, and the name (alias, else table name) its columns carry in the
/// read, in lower case.
#[derive(Clone, Debug)]
pub struct DeleteTarget {
    /// The base table's id.
    pub table_id: i64,
    /// The base table's schema.
    pub database: String,
    /// The base table's stored name.
    pub table: String,
    /// The alias, else the table name, lower-cased (Go `TblName.L`).
    pub visible: String,
}

/// The sources of a multi-table DELETE's `FROM` by name: Go's `updatableList`
/// and `tableNameByKey`.
pub(crate) struct DeleteSources<'a>(BTreeMap<String, DeleteSource<'a>>);

/// One source: the table its name stands for, unless it is a derived table,
/// and whether a write may name it.
#[derive(Clone, Copy)]
pub(crate) struct DeleteSource<'a> {
    table: Option<&'a TableRef>,
    can_update: bool,
}

impl<'a> DeleteSources<'a> {
    /// The sources of `from`; `current_db` is in lower case.
    pub(crate) fn of(with: Option<&WithClause>, from: &'a Join, current_db: &str) -> Self {
        let mut sources = Self(BTreeMap::new());
        sources.collect_join(with, current_db, from);
        sources
    }

    fn collect_join(&mut self, with: Option<&WithClause>, current_db: &str, join: &'a Join) {
        self.collect_table_name(with, current_db, &join.left);
        if let Some(right) = &join.right {
            self.collect_table_name(with, current_db, right);
        }
    }

    /// Go `collectTableName`.
    fn collect_table_name(&mut self, with: Option<&WithClause>, current_db: &str, node: &'a JoinNode) {
        match node {
            JoinNode::Join(join) => self.collect_join(with, current_db, join),
            JoinNode::Table(table) => {
                // Go's preprocessor has filled the schema of every base table;
                // a CTE reference has none and cannot be written.
                let cte = is_cte(with, table);
                let name = match (&table.alias, table.name.as_slice()) {
                    (Some(alias), _) => go_to_lower(alias),
                    (None, [name]) if !cte => format!("{current_db}.{}", go_to_lower(name)),
                    (None, path) => path.iter().map(|part| go_to_lower(part)).collect::<Vec<_>>().join("."),
                };
                self.0.insert(name, DeleteSource { table: Some(table), can_update: !cte });
            }
            JoinNode::Derived { alias, .. } => {
                if let Some(alias) = alias {
                    self.0.insert(go_to_lower(alias), DeleteSource { table: None, can_update: false });
                }
            }
        }
    }

    /// Whether a bare name is one of the sources by itself (an alias, a CTE).
    pub(crate) fn has(&self, name: &str) -> bool {
        self.0.contains_key(&go_to_lower(name))
    }

    /// Go `resolveMultiDeleteTarget`: an unqualified alias matches before
    /// `current_db.table`. Answers the table and whether it can be written.
    pub(crate) fn resolve_multi_delete_target(
        &self,
        target: &[Name],
        current_db: &str,
    ) -> Option<(Option<&'a TableRef>, bool)> {
        let source = match target {
            [name] => {
                let name = go_to_lower(name);
                self.0.get(&name).or_else(|| self.0.get(&format!("{current_db}.{name}")))
            }
            [schema, name] => self.0.get(&format!("{}.{}", go_to_lower(schema), go_to_lower(name))),
            _ => None,
        }?;
        Some((source.table, source.can_update))
    }
}

/// The column offsets a DELETE of `table` needs (Go
/// `pruneAndBuildSingleTableColPosInfoForDelete`): the handle's and the
/// indexes'. `None` where Go keeps every column
/// (`buildSingleTableColPosInfoForDelete`).
fn delete_needed_columns(table: &SourceTable, has_fk: bool) -> Option<Vec<bool>> {
    let indices = table.table_indices();
    if has_fk
        || table.is_partitioned()
        || table.has_mlog()
        || has_non_public_column(table)
        || indices.iter().any(|index| !index.read().condition_expr_string.is_empty())
    {
        return None;
    }
    let mut needed = vec![false; table.columns.len()];
    if table.pk_is_handle() {
        for offset in &table.handle_col_offsets() {
            needed[*offset] = true;
        }
    }
    for offset in &table.common_handle_col_offsets() {
        needed[*offset] = true;
    }
    for index in &indices {
        for column in index.read().columns.iter_deref() {
            needed[column.read().offset as usize] = true;
        }
    }
    Some(needed)
}

/// Go `initColPosInfo` and what follows it: where the columns of `table` and
/// its handle, at `run` in `schema`, sit in a row of the read once only the
/// columns in `keep` are left. `None` when the read does not carry the table's
/// handle or does not list its columns in order.
pub(super) fn tbl_col_pos_info(
    table: &SourceTable,
    schema: &Schema,
    run: &[usize],
    keep: &[bool],
) -> Option<TblColPosInfo> {
    let position_in_row = |position: usize| keep[position].then(|| keep[..position].iter().filter(|kept| **kept).count());
    let mut extra = None;
    let mut by_offset = vec![None; table.columns.len()];
    for &position in run {
        match schema.columns[position].id {
            tidb_model::column::EXTRA_HANDLE_ID => extra = Some(position),
            // Go always prunes `_tidb_commit_ts` and skips `_tidb_tid`
            // (attached by SelectLock on partitioned tables).
            super::EXTRA_COMMIT_TS_ID | tidb_model::column::EXTRA_PHYS_TBL_ID => {}
            id => {
                let offset = table.columns.iter().position(|column| column.read().id == id)?;
                by_offset[offset] = Some(position);
            }
        }
    }
    let handle = if table.pk_is_handle() {
        vec![by_offset[*table.handle_col_offsets().first()?]?]
    } else if table.is_common_handle() {
        table.common_handle_col_offsets().iter().map(|offset| by_offset[*offset]).collect::<Option<_>>()?
    } else {
        vec![extra?]
    };
    let handle = handle
        .into_iter()
        .map(|position| {
            let mut column = schema.columns[position].clone();
            column.index = position_in_row(position)? as i64;
            Some(column)
        })
        .collect::<Option<Vec<_>>>()?;
    let (kept, positions): (Vec<usize>, Vec<usize>) = by_offset
        .iter()
        .enumerate()
        .filter_map(|(offset, position)| Some((offset, position_in_row((*position)?)?)))
        .unzip();
    // A heap table without an index keeps `_tidb_rowid` alone.
    let start = positions.first().copied().unwrap_or(handle[0].index as usize);
    if !positions.iter().copied().eq(start..start + kept.len()) {
        return None;
    }
    Some(TblColPosInfo {
        tbl_id: table.table_id(),
        start,
        end: start + kept.len(),
        handle_cols: HandleCols::of_table(table.table_info.as_ref()?, handle.into())?,
        kept: (kept.len() < table.columns.len()).then(|| kept.into_boxed_slice()),
    })
}

impl<S: TableSource> PlanBuilder<'_, S> {
    /// Go `buildDelete`. The callbacks supply `DoOptimize` and
    /// `Delete.BuildOnDeleteFKTriggers`.
    pub fn build_delete(
        &mut self,
        delete: &DeleteStmt,
        pessimistic: bool,
        do_optimize: impl FnOnce(&Self, LogicalPlan, u64) -> Result<PhysicalPlan, PlanError>,
        build_fk_triggers: impl FnOnce(&[DeleteTarget]) -> Result<Vec<FkTriggerNode>, PlanError>,
    ) -> Result<PhysicalPlan, PlanError> {
        let select = DmlWrite::Delete(delete).read();
        self.in_delete_stmt = true;
        let lock = pessimistic && matches!(delete.kind, DeleteKind::Single(_));
        self.with_dml_scope(&select, |builder| {
            let (mut plan, schema, names) = builder.build_dml_read(&select, lock)?;
            // "Only an unqualified single-table delete can omit SELECT
            // privileges. Joined tables can be read by ON/USING even without
            // a WHERE clause."
            if delete.where_clause.is_none() && delete.order_by.is_empty() && super::reads_one_table(&select) {
                builder.visit_info.pop();
            }
            let base = BasePhysicalPlan::new(builder.plan_ids, "Delete", 0);
            let targets = builder.resolve_delete_targets(delete)?;
            builder.append_delete_visits(&targets);
            let fk_triggers = build_fk_triggers(&targets)?;
            let has_fk = !fk_triggers.is_empty();
            if has_fk {
                keep_non_public_columns(&mut plan);
            }
            let (keep, tbl_col_pos_infos) = builder
                .prune_and_build_col_position_info_for_delete(&targets, has_fk, &schema, &names)
                .unwrap_or_else(|| {
                    // A memory table, which no privilege admits a write to.
                    (schema.columns.iter().map(|column| column.id != super::EXTRA_COMMIT_TS_ID).collect(), Vec::new())
                });
            let plan = builder.project_dml_read(plan, &schema, &names, &keep);
            let select_plan = do_optimize(builder, plan, builder.get_opt_flag())?;
            Ok(PhysicalPlan::Dml(PlanBox::new(PhysicalDmlRoot {
                base,
                go_operator: "Delete".to_owned(),
                is_multi_table: matches!(delete.kind, DeleteKind::Multi { .. }),
                select_plan: Some(select_plan),
                fk_triggers,
                tbl_col_pos_infos: tbl_col_pos_infos.into(),
                plan_id: builder.plan_ids.current(),
                ..Default::default()
            })))
        })
    }

    /// The tables a DELETE removes rows from, in the order the statement
    /// names them, each once.
    ///
    /// `ErrUnknownTable` ("MULTI DELETE") for a name the `FROM` does not
    /// provide, `ErrNonUpdatableTable` for one it provides as a derived
    /// table or CTE, and Go's plain refusal of a view or a sequence.
    pub(super) fn resolve_delete_targets(&self, delete: &DeleteStmt) -> Result<Vec<DeleteTarget>, PlanError> {
        let (targets, from) = match &delete.kind {
            DeleteKind::Single(table) => {
                let written = table.name.last().map_or("", |name| name.as_str());
                let can_update = !is_cte(delete.with.as_ref(), table);
                let visible = table.alias.as_deref().unwrap_or(written);
                return Ok(vec![self.resolve_delete_target(table, written, visible, can_update)?]);
            }
            DeleteKind::Multi { targets, from, .. } => (targets, from),
        };
        let current_database = go_to_lower(self.source.current_database());
        let sources = DeleteSources::of(delete.with.as_ref(), from, &current_database);
        let mut resolved: Vec<DeleteTarget> = Vec::new();
        for target in targets {
            let written = target.last().map_or("", |name| name.as_str());
            let Some((table, can_update)) = sources.resolve_multi_delete_target(target, &current_database) else {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_UNKNOWN_TABLE
                        .gen_with_stack_by_args(&[written.into(), "MULTI DELETE".into()]),
                ));
            };
            let target = match table {
                Some(table) => self.resolve_delete_target(table, written, written, can_update)?,
                None => return Err(non_updatable(written)),
            };
            if !resolved.iter().any(|existing| {
                existing.table_id == target.table_id && existing.visible == target.visible
            }) {
                resolved.push(target);
            }
        }
        Ok(resolved)
    }

    /// One table of a DELETE, which the statement writes as `written` and
    /// whose columns the read calls `visible`.
    fn resolve_delete_target(
        &self,
        table: &TableRef,
        written: &str,
        visible: &str,
        can_update: bool,
    ) -> Result<DeleteTarget, PlanError> {
        if !can_update {
            return Err(non_updatable(written));
        }
        let (database, name) = self.update_table_path(table)?;
        if self.source.try_find_view(&database, &name)?.is_some() {
            return Err(PlanError::internal(format!("delete view {written} is not supported now")));
        }
        if self.source.find_sequence(&database, &name).is_some() {
            return Err(PlanError::internal(format!("delete sequence {written} is not supported now")));
        }
        let meta = self
            .source
            .try_find_table(&database, &name)?
            .ok_or_else(|| PlanError::from(tidb_infoschema::err_table_not_exists(&database, &name)))?;
        if let Some(info) = &meta.table_info {
            crate::util::check_mview_updatable(&crate::util::MViewSessionVars::of(self.ctx), &info.read(), written, "DELETE")?;
        }
        Ok(DeleteTarget {
            table_id: meta.table_id(),
            database: meta.db_name.clone(),
            table: meta.table_name().to_string(),
            visible: go_to_lower(visible),
        })
    }

    /// Go `buildDelete`'s `appendVisitInfo(b.visitInfo, mysql.DeletePriv,
    /// ...)`, each distinct table once.
    fn append_delete_visits(&mut self, targets: &[DeleteTarget]) {
        for (index, target) in targets.iter().enumerate() {
            if targets[..index].iter().any(|earlier| earlier.table_id == target.table_id) {
                continue;
            }
            let table = tidb_mysql::to_lowercase(&target.table);
            self.append_visit_info(
                tidb_mysql::DeletePriv,
                tidb_mysql::to_lowercase(&target.database),
                table.clone(),
                VisitAuthError::TableAccessDenied {
                    command: "DELETE",
                    table: table.into(),
                },
            );
        }
    }

    /// Go `pruneAndBuildColPositionInfoForDelete`: every target keeps the
    /// handle's and its indexes' columns while the other sources are read
    /// whole. Returns the per-column keep decision over `schema` and where
    /// each target sits in the pruned row.
    pub(super) fn prune_and_build_col_position_info_for_delete(
        &self,
        targets: &[DeleteTarget],
        has_fk: bool,
        schema: &Schema,
        names: &[tidb_datatype::FieldName],
    ) -> Option<(Vec<bool>, Vec<WrittenTable>)> {
        let mut keep: Vec<bool> = schema.columns.iter().map(|column| column.id != super::EXTRA_COMMIT_TS_ID).collect();
        let mut runs = Vec::with_capacity(targets.len());
        for target in targets {
            let table = self.source.find_table(&target.database, &target.table)?;
            if table.is_memory_table {
                return None;
            }
            let database = go_to_lower(&target.database);
            let run: Vec<usize> = names
                .iter()
                .take(schema.columns.len())
                .enumerate()
                .filter(|(_, name)| {
                    name.names.table.lower == target.visible
                        && (name.names.database.lower.is_empty() || name.names.database.lower == database)
                })
                .map(|(position, _)| position)
                .collect();
            if let Some(needed) = delete_needed_columns(table, has_fk) {
                for &position in &run {
                    let id = schema.columns[position].id;
                    if let Some(offset) = table.columns.iter().position(|column| column.read().id == id) {
                        keep[position] = needed[offset];
                    }
                }
            }
            runs.push((table, run));
        }
        let written = targets
            .iter()
            .zip(runs)
            .map(|(target, (table, run))| {
                Some(WrittenTable {
                    database: table.db_name.as_str().into(),
                    table: table.table_name().into(),
                    alias: (target.visible != *table.table_name()).then(|| target.visible.as_str().into()),
                    partitions: Vec::new(),
                    col_pos: tbl_col_pos_info(table, schema, &run, &keep)?,
                })
            })
            .collect::<Option<Vec<_>>>()?;
        Some((keep, written))
    }
}

/// 1288 for a source a DELETE cannot remove rows from.
fn non_updatable(written: &str) -> PlanError {
    PlanError::from(
        tidb_plannererrors::ERR_NON_UPDATABLE_TABLE.gen_with_stack_by_args(&[written.into(), "DELETE".into()]),
    )
}
