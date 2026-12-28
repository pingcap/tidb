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

//! Go `buildUpdate` (`logical_plan_builder.go:6067`), of one table or a join:
//! the read, every `SET` expression rewritten over it (`buildUpdateLists`),
//! the projection that prunes the columns of read-only sources, and the
//! layout of each updated table in a row of the pruned read
//! (`buildUpdateTblColPosInfos`).

use tidb_model::TableInfoHolder;
use std::collections::{BTreeMap, BTreeSet};

use tidb_ast::{Assignment, Expr, JoinNode, TableRef, UpdateKind, UpdateStmt};
use tidb_datatype::{FieldName, FieldNameMetadata, QualifiedColumnName};
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_exprctx::Columns;

use tidb_infoschema::table_source::{SourceTable, TableSource};
use super::delete::tbl_col_pos_info;
use super::dml_source::DmlWrite;
use super::marker::MarkerKind;
use super::visit_info::VisitAuthError;
use super::{
    check_not_multi_column_row, snapshot_schema_and_names, ClauseCode, PlanBuilder,
    EXTRA_COMMIT_TS_ID,
};
use crate::point_get_plan::is_cte;
use tidb_planner_core_operator_logicalop::LogicalPlan;
use tidb_planner_core_operator_physicalop::physical_common_plans::WrittenTable;
use tidb_planner_core_operator_physicalop::{
    BasePhysicalPlan, FkTriggerNode, PhysicalDmlRoot, PhysicalPlan, PlanBox, UpdateAssign,
};
use tidb_planner_core_base::PlanError;

/// Go's message for writing `_tidb_rowid` without `tidb_opt_write_row_id`,
/// raised as a plain error and so reaching the client as 1105.
pub const WRITE_ROW_ID_REFUSED: &str =
    "insert, update and replace statements for _tidb_rowid are not supported";

/// The base table a `SET` column belongs to, as the statement spelled it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct UpdateTarget {
    /// The base table's schema.
    database: String,
    /// The base table's name.
    table: String,
}

/// One `SET` assignment whose column was found in the read.
struct ResolvedAssignment {
    /// The column's position in the read.
    position: usize,
    /// The base table the column belongs to.
    target: UpdateTarget,
    /// The column's offset in its table, one past the last for `_tidb_rowid`.
    column: usize,
    /// A generated column assigned its own `DEFAULT`: no expression.
    own_default: bool,
}

/// The name an alias's columns carry in the read: Go keys the updated aliases
/// by `TblName.L`; a schema tells two unaliased tables of one name apart.
fn updated_alias(name: &FieldName) -> (&tidb_ast::Name, &tidb_ast::Name) {
    (&name.names.table.lower, &name.names.database.lower)
}

fn unknown_column(name: &str) -> PlanError {
    PlanError::from(
        tidb_plannererrors::ERR_UNKNOWN_COLUMN.gen_with_stack_by_args(&[name.into(), "field list".into()]),
    )
}

pub(super) fn collect_tables<'a>(node: &'a JoinNode, tables: &mut Vec<&'a TableRef>) {
    match node {
        JoinNode::Table(table) => tables.push(table),
        JoinNode::Join(join) => {
            collect_tables(&join.left, tables);
            if let Some(right) = &join.right {
                collect_tables(right, tables);
            }
        }
        JoinNode::Derived { .. } => {}
    }
}

/// The name a column path (`c`, `t.c` or `d.t.c`) is written with.
pub(super) fn path_column(path: &[tidb_ast::Name]) -> Result<QualifiedColumnName, PlanError> {
    match path {
        [column] => Ok(QualifiedColumnName::new("", "", column.as_str())),
        [table, column] => Ok(QualifiedColumnName::new("", table.as_str(), column.as_str())),
        [database, table, column] => Ok(QualifiedColumnName::new(database.as_str(), table.as_str(), column.as_str())),
        _ => Err(PlanError::from(
            tidb_plannererrors::ERR_UNKNOWN_COLUMN.gen_with_stack_by_args(&[
                path.join(".").into(),
                "field list".into(),
            ]),
        )),
    }
}

/// The name a `SET` column is written with.
pub(super) fn assignment_column(assignment: &Assignment) -> Result<QualifiedColumnName, PlanError> {
    path_column(&assignment.col)
}

/// An assignment's value: a bare `DEFAULT` is the assigned column's own (Go
/// `ExtractDefaultExpr`, whose name the caller fills).
pub(super) fn assignment_value(assignment: &Assignment) -> Expr {
    match &assignment.value {
        Expr::Default(None) => Expr::Default(Some(assignment.col.clone().into())),
        value => value.clone(),
    }
}

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `buildUpdate`. The callbacks supply `DoOptimize`, with the columns
    /// the assignments read (`StmtCtx.ColRefFromUpdatePlan`), and
    /// `Update.BuildOnUpdateFKTriggers`.
    pub fn build_update(
        &mut self,
        update: &UpdateStmt,
        allow_write_row_id: bool,
        pessimistic: bool,
        do_optimize: impl FnOnce(&Self, LogicalPlan, u64, &BTreeSet<i64>) -> Result<PhysicalPlan, PlanError>,
        build_fk_triggers: impl FnOnce(&[WrittenTable], &[UpdateAssign]) -> Result<Vec<FkTriggerNode>, PlanError>,
    ) -> Result<PhysicalPlan, PlanError> {
        let select = DmlWrite::Update(update).read();
        let mut from_tables = Vec::new();
        match &update.kind {
            UpdateKind::Single(table) => from_tables.push(table),
            UpdateKind::Multi { from, .. } => {
                collect_tables(&from.left, &mut from_tables);
                if let Some(right) = &from.right {
                    collect_tables(right, &mut from_tables);
                }
            }
        }
        // "When TableRefs.Right is nil, it is single table update."
        let lock = pessimistic && super::reads_one_table(&select);
        self.with_dml_scope(&select, |builder| {
            let (plan, schema, names) = builder.build_dml_read(&select, lock)?;
            // "Add project to freeze the order of output columns."
            let plan = builder.project_dml_read(plan, &schema, &names, &vec![true; schema.len()]);
            builder.cur_clause = ClauseCode::FieldList;
            let (frozen_schema, frozen_names) = snapshot_schema_and_names(&plan);
            let resolved = builder.resolve_update_list(update, &from_tables, &frozen_schema, &frozen_names)?;
            let (mut plan, mut expressions) =
                builder.build_update_lists(plan, update, &resolved, allow_write_row_id, &frozen_schema, &frozen_names)?;

            // The updated aliases, in the order the read lists them.
            let mut aliases: Vec<&ResolvedAssignment> = Vec::new();
            for assigned in &resolved {
                let alias = updated_alias(&frozen_names[assigned.position]);
                if !aliases.iter().any(|existing| updated_alias(&frozen_names[existing.position]) == alias) {
                    aliases.push(assigned);
                }
            }
            let run_of = |alias: &ResolvedAssignment| {
                let alias = updated_alias(&frozen_names[alias.position]);
                frozen_names
                    .iter()
                    .enumerate()
                    .filter_map(move |(position, name)| (updated_alias(name) == alias).then_some(position))
            };
            aliases.sort_by_key(|alias| run_of(alias).next());
            let index_of = |assigned: &ResolvedAssignment| {
                aliases
                    .iter()
                    .position(|alias| {
                        updated_alias(&frozen_names[alias.position]) == updated_alias(&frozen_names[assigned.position])
                    })
                    .expect("every assignment's alias is listed")
            };

            // Go keeps what an updated alias carries and what the SET
            // expressions read; every other column leaves the read. "The
            // commit timestamp is outside the writable row, but assignments
            // may read it."
            let referenced: BTreeSet<i64> = expressions
                .iter()
                .flatten()
                .flat_map(tidb_expr::simple_expr::extract_columns)
                .map(|column| column.unique_id)
                .collect();
            let (schema, names) = snapshot_schema_and_names(&plan);
            let mut used: Vec<bool> =
                schema.columns.iter().map(|column| referenced.contains(&column.unique_id)).collect();
            for position in aliases.iter().flat_map(|alias| run_of(alias)) {
                used[position] |= schema.columns[position].id != EXTRA_COMMIT_TS_ID;
            }
            if used.contains(&false) {
                plan = builder.prune_update_read(plan, &used, &schema, &names);
            }
            let tbl_col_pos_infos: std::sync::Arc<[WrittenTable]> = aliases
                .iter()
                .map(|alias| {
                    let run: Vec<usize> = run_of(alias).collect();
                    builder.build_update_tbl_col_pos_info(&alias.target, &from_tables, &frozen_schema, &frozen_names, &run, &used)
                })
                .collect::<Result<_, _>>()?;
            let update_assigns: Vec<UpdateAssign> = resolved
                .iter()
                .enumerate()
                .map(|(expr, assigned)| UpdateAssign { table: index_of(assigned), column: assigned.column, expr })
                .collect();

            let base = BasePhysicalPlan::new(builder.plan_ids, "Update", 0);
            // "We cannot apply projection elimination when building the
            // subplan, because columns in orderedList cannot be resolved."
            let flag = builder.get_opt_flag() & !tidb_planner_core_rule::flags::ELIMINATE_PROJECTION;
            let select_plan = do_optimize(builder, plan, flag, &referenced)?;
            // Go `Update.ResolveIndices`.
            let schema = select_plan
                .schema()
                .ok_or_else(|| PlanError::internal("an UPDATE's read has no schema"))?;
            for expression in expressions.iter_mut().flatten() {
                tidb_expr::simple_expr::resolve_indices_in_place(expression, schema)
                    .map_err(|_| PlanError::internal("an UPDATE's assignment does not resolve in its read"))?;
            }
            let fk_triggers = build_fk_triggers(&tbl_col_pos_infos, &update_assigns)?;
            Ok(PhysicalPlan::Dml(PlanBox::new(PhysicalDmlRoot {
                base,
                go_operator: "Update".to_owned(),
                select_plan: Some(select_plan),
                update_expressions: expressions,
                fk_triggers,
                tbl_col_pos_infos,
                update_assigns,
                plan_id: builder.plan_ids.current(),
                ..Default::default()
            })))
        })
    }

    /// A table reference's schema and name, the current database filling a
    /// missing schema.
    pub(super) fn update_table_path(&self, table: &TableRef) -> Result<(String, String), PlanError> {
        match table.name.as_slice() {
            [_] if self.source.current_database().is_empty() => Err(PlanError::from(
                tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]),
            )),
            [name] => Ok((self.source.current_database().to_owned(), name.to_string())),
            [database, name] => Ok((database.to_string(), name.to_string())),
            _ => Err(PlanError::internal("a table reference has no name")),
        }
    }

    /// Go `buildUpdateLists`'s `foundListItem` loop: the updatable table the
    /// output name `name` belongs to, among `tables`, the outer `FROM`'s
    /// table sources.
    fn updatable_table_of(
        &self,
        update: &UpdateStmt,
        tables: &[&TableRef],
        name: &FieldNameMetadata,
    ) -> Result<UpdateTarget, PlanError> {
        let mut target = None;
        for table in tables {
            // Go `buildUpdateLists`: `if isCTE(tlW) || IsView() ||
            // IsSequence()` is 1288. A CTE is no stored table, so it is
            // recognised before any schema is resolved for it.
            if is_cte(update.with.as_ref(), table) {
                let visible = table
                    .alias
                    .as_deref()
                    .or_else(|| table.name.last().map(|part| part.as_str()))
                    .unwrap_or_default();
                if tidb_mysql::lowercase_equal(visible, &name.table.lower) {
                    break;
                }
                continue;
            }
            let (database, original) = self.update_table_path(table)?;
            let visible = table.alias.as_deref().unwrap_or(&original);
            // Go `updatableTableListResolver.Leave` lists an aliased table
            // under its alias with `Schema` blanked, and `buildUpdateLists`
            // skips the schema check for a blank one.
            if !tidb_mysql::lowercase_equal(visible, &name.table.lower)
                || (table.alias.is_none() && !tidb_mysql::lowercase_equal(&database, &name.database.lower))
            {
                continue;
            }
            if let Some(found) = self.source.find_table(&database, &original) {
                if let Some(info) = &found.table_info {
                    crate::util::check_mview_updatable(&crate::util::MViewSessionVars::of(self.ctx), &info.read(), &name.table.original, "UPDATE")?;
                }
                target = Some(UpdateTarget {
                    database,
                    table: original,
                });
            }
            break;
        }
        target.ok_or_else(|| {
            PlanError::from(
                tidb_plannererrors::ERR_NON_UPDATABLE_TABLE.gen_with_stack_by_args(&[
                    name.table.original.as_str().into(),
                    "UPDATE".into(),
                ]),
            )
        })
    }

    /// `buildUpdateLists`' first two loops: every `SET` column is found in
    /// the read and belongs to an updatable table; a generated column accepts
    /// only DEFAULT, or DEFAULT of the same column.
    fn resolve_update_list(
        &self,
        update: &UpdateStmt,
        from_tables: &[&TableRef],
        schema: &Schema,
        names: &[FieldName],
    ) -> Result<Vec<ResolvedAssignment>, PlanError> {
        let mut resolved = Vec::with_capacity(update.assignments.len());
        for assignment in &update.assignments {
            let column = assignment_column(assignment)?;
            let position = tidb_expr::find_field_name(names, &column)
                .map_err(|_| {
                    PlanError::from(
                        tidb_plannererrors::ERR_AMBIGUOUS
                            .gen_with_stack_by_args(&[column.display_name().as_str().into(), "field list".into()]),
                    )
                })?
                .ok_or_else(|| unknown_column(&column.column.original))?;
            let target = self.updatable_table_of(update, from_tables, &names[position].names)?;
            resolved.push(ResolvedAssignment { position, target, column: 0, own_default: false });
        }
        for (assigned, assignment) in resolved.iter_mut().zip(&update.assignments) {
            let table = self.update_target_table(&assigned.target)?;
            let id = schema.columns[assigned.position].id;
            let Some(offset) = table.columns.iter().position(|column| column.read().id == id) else {
                assigned.column = table.columns.len();
                continue;
            };
            assigned.column = offset;
            let column = table.columns[offset].read();
            if !column.is_generated() {
                continue;
            }
            if column.hidden {
                return Err(unknown_column(column.name.original()));
            }
            assigned.own_default = match &assignment.value {
                Expr::Default(None) => true,
                Expr::Default(Some(path)) => {
                    let default_column = path_column(path)?;
                    tidb_expr::find_field_name(names, &default_column).ok().flatten() == Some(assigned.position)
                }
                _ => false,
            };
            if !assigned.own_default {
                return Err(PlanError::from(tidb_plannererrors::ERR_BAD_GENERATED_COLUMN.gen_with_stack_by_args(&[
                    column.name.original().to_owned().into(),
                    table.table_name().as_str().into(),
                ])));
            }
        }
        Ok(resolved)
    }

    /// `buildUpdateLists`' last loop: every value rewritten over the read,
    /// carrying each `Apply` a subquery inserts into the plan. The executor
    /// computes the generated columns itself, so no assignment is added for
    /// them.
    fn build_update_lists(
        &mut self,
        mut plan: LogicalPlan,
        update: &UpdateStmt,
        resolved: &[ResolvedAssignment],
        allow_write_row_id: bool,
        schema: &Schema,
        names: &[FieldName],
    ) -> Result<(LogicalPlan, Vec<Option<Expression>>), PlanError> {
        let mut expressions = Vec::with_capacity(resolved.len());
        for (assigned, assignment) in resolved.iter().zip(&update.assignments) {
            let target = &schema.columns[assigned.position];
            if target.id == tidb_model::column::EXTRA_HANDLE_ID && !allow_write_row_id {
                return Err(PlanError::internal(WRITE_ROW_ID_REFUSED));
            }
            if assigned.own_default {
                // Go rewrites the DEFAULT, which reads the column's default
                // value (1364 without one).
                self.eval_default_expr(&assignment.col, names)?;
                self.append_update_visit(&assigned.target);
                expressions.push(None);
                continue;
            }
            let value = assignment_value(assignment);
            let mut scratch = Self::clause_scratch(&value);
            // Go `buildUpdateLists`' `enterMaskedValueContext`: an
            // assignment stores its value.
            self.mask_scalar_subquery_value += 1;
            let lowered = self.lower_scalar_subqueries(plan, &mut scratch, &BTreeMap::new());
            self.mask_scalar_subquery_value -= 1;
            (plan, _) = lowered?;
            let (schema, names) = snapshot_schema_and_names(&plan);
            let mut markers = BTreeMap::new();
            markers.insert(MarkerKind::Column, schema.columns.clone());
            let rewritten = self.rewrite_scalar(&scratch, &schema, &names, &markers)?;
            self.check_masking_state_writes(&plan, None)?;
            check_not_multi_column_row(&rewritten)?;
            // Go `checkMaskingPolicyRestrictOnAssignment`: "Assigning a
            // column to itself writes nothing new."
            self.check_masking_policy_restrict_on_assignment(
                &plan,
                &|col| col.unique_id == target.unique_id,
                &rewritten,
            )?;
            self.append_update_visit(&assigned.target);
            expressions.push(Some(rewritten));
        }
        Ok((plan, expressions))
    }

    /// Go `appendVisitInfo(b.visitInfo, mysql.UpdatePriv, dbName,
    /// name.OrigTblName.L, "", nil)` after each assignment is rewritten; a
    /// table visited before checks nothing new.
    fn append_update_visit(&mut self, target: &UpdateTarget) {
        let database = tidb_mysql::to_lowercase(&target.database);
        let table = tidb_mysql::to_lowercase(&target.table);
        if self.visit_info.iter().any(|visit| {
            visit.privilege == tidb_mysql::UpdatePriv && visit.database == database && visit.table == table
        }) {
            return;
        }
        self.append_visit_info(tidb_mysql::UpdatePriv, &database, &table, VisitAuthError::None);
    }

    fn update_target_table(&self, target: &UpdateTarget) -> Result<&SourceTable, PlanError> {
        self.source
            .find_table(&target.database, &target.table)
            .ok_or_else(|| PlanError::from(tidb_infoschema::err_table_not_exists(&target.database, &target.table)))
    }

    /// Go `buildUpdateTblColPosInfos` for the alias whose columns sit at
    /// `run` in the read, of which the columns in `used` are kept.
    fn build_update_tbl_col_pos_info(
        &self,
        target: &UpdateTarget,
        from_tables: &[&TableRef],
        schema: &Schema,
        names: &[FieldName],
        run: &[usize],
        used: &[bool],
    ) -> Result<WrittenTable, PlanError> {
        let table = self.update_target_table(target)?;
        // Go: a memory table has no handle and so no position info. A read
        // without any handle is refused here, any other by the privilege
        // check, which admits no write to such a table.
        if table.is_memory_table {
            let any_handle = from_tables.iter().any(|reference| {
                self.update_table_path(reference).ok().is_none_or(|(database, name)| {
                    self.source.find_table(&database, &name).is_none_or(|table| !table.is_memory_table)
                })
            });
            let privilege = if any_handle { "Update" } else { "UPDATE" };
            return Err(tidb_plannererrors::ERR_PRIVILEGE_CHECK_FAIL.gen_with_stack_by_args(&[privilege.into()]).into());
        }
        let visible = &names[run[0]].names.table;
        let source_ref = from_tables.iter().find(|candidate| {
            let name = candidate.alias.as_deref().or_else(|| candidate.name.last().map(|part| part.as_str()));
            name.is_some_and(|name| tidb_mysql::lowercase_equal(name, &visible.lower))
        });
        Ok(WrittenTable {
            database: table.db_name.as_str().into(),
            table: table.table_name().into(),
            alias: (visible.original != *table.table_name()).then(|| visible.original.as_str().into()),
            partitions: source_ref.map(|reference| reference.partitions.clone()).unwrap_or_default(),
            col_pos: tbl_col_pos_info(table, schema, run, used)
                .ok_or_else(|| PlanError::internal("the read does not carry an updated table's row"))?,
        })
    }

    /// Go `buildUpdate`'s read-only-column pruning: a root projection keeps
    /// the columns in `used`; any other root gets a projection of its own.
    fn prune_update_read(&mut self, plan: LogicalPlan, used: &[bool], schema: &Schema, names: &[FieldName]) -> LogicalPlan {
        let LogicalPlan::Projection(mut projection) = plan else {
            return self.project_dml_read(plan, schema, names, used);
        };
        let mut kept = used.iter();
        projection.exprs.retain(|_| *kept.next().expect("one expression per column"));
        let (schema, names) = super::kept_output(schema, names, used);
        projection.base.base.set_schema(Some(schema));
        projection.base.base.set_output_names(names);
        LogicalPlan::Projection(projection)
    }
}
