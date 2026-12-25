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

//! Go `buildInsert`'s target and value lists (`planbuilder.go:4111-4405`):
//! the columns the statement names (`getAffectCols`), and each `VALUES` /
//! `SET` expression rewritten over `mockTablePlan` (`buildValuesListOfInsert`,
//! `getInsertColExpr`).

use std::collections::BTreeMap;

use tidb_ast::{Expr, InsertStmt};
use tidb_datatype::{FieldName, FieldNameMetadata, FieldType, FieldTypeCode, IdentifierMetadata};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_exprctx::Columns;

use tidb_infoschema::table_source::TableSource;
use super::marker::MarkerKind;
use super::{ClauseCode, PlanBuilder};
use tidb_planner_core_operator_logicalop::{LogicalPlan, LogicalTableDual};
use tidb_planner_core_base::PlanError;

/// The columns of an INSERT's target the statement writes, resolved as Go's
/// `getAffectCols` does over the table's visible columns.
#[derive(Clone, Debug)]
pub struct InsertTarget {
    /// The target's schema.
    pub database: String,
    /// The target's stored name.
    pub table: String,
    /// The visible columns in table order, then `_tidb_rowid` when the
    /// statement names it (Go gives that slot a synthetic `TypeLonglong`
    /// column, `NewExtraHandleColInfo`).
    pub columns: Vec<(String, FieldType)>,
    /// Whether each of [`Self::columns`] is a generated column.
    pub generated: Vec<bool>,
    /// The hidden columns' stored names, which no statement may assign.
    pub hidden: Vec<String>,
    /// For each column the statement lists (all of them when it lists none),
    /// its position in [`Self::columns`].
    pub offsets: Vec<usize>,
    /// Where `_tidb_rowid` sits in [`Self::columns`], when the statement
    /// named it.
    pub extra_handle_offset: Option<usize>,
}

/// Go `Insert.Lists`: the expressions of each `VALUES` list, in the order of
/// [`InsertTarget::offsets`]; a generated column's own `DEFAULT` has none.
#[derive(Clone, Debug, Default)]
pub struct InsertValues {
    /// One entry per `VALUES` list.
    pub lists: Vec<Vec<Option<Expression>>>,
}

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `getAffectCols` over `buildInsert`'s target: the columns a
    /// statement writes, by the names it lists or all visible ones.
    ///
    /// `_tidb_rowid` among the named columns is the extra handle, except in a
    /// table whose primary key is the integer handle (Go `FindColumns`'
    /// `pkIsHandle`), where it is an unknown column.
    pub fn resolve_insert_target(&self, insert: &InsertStmt) -> Result<InsertTarget, PlanError> {
        resolve_insert_target(self.source, self.ctx, insert)
    }

    /// Go `resolveGeneratedColumns`: each generated column's expression
    /// (`GeneratedExpr.Clone()`) rewritten over `mockTablePlan`, whose schema
    /// is the table's own, hidden and write-only columns included -- so a
    /// `Column` indexes the table's complete stored row. The answer has one
    /// entry per table column, `None` where the column is not generated.
    pub fn resolve_generated_columns(
        &mut self,
        target: &InsertTarget,
    ) -> Result<Vec<Option<Expression>>, PlanError> {
        let table = self
            .source
            .try_find_table(&target.database, &target.table)?
            .ok_or_else(|| {
                PlanError::from(
                    tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS.fast_gen_by_args(&[
                        tidb_hack::go_to_lower(&target.database).into(),
                        (&target.table).into(),
                    ]),
                )
            })?
            .clone();
        if !table.columns.iter().any(|column| column.read().is_generated()) {
            return Ok(Vec::new());
        }
        let mut schema = Schema::default();
        let mut names = Vec::with_capacity(table.columns.len());
        for column in table.columns.iter() {
            let mut built = Column::new(self.column_ids.alloc(), column.read().field_type.clone());
            built.orig_name = tidb_ast::format_name!("{}.{}.{}", table.db_name, table.table_name(), column.read().name);
            schema.columns.push(built);
            names.push(FieldName::new(FieldNameMetadata {
                original_table: IdentifierMetadata::new(table.table_name().as_str()),
                original_column: IdentifierMetadata::new(column.read().name.original()),
                database: IdentifierMetadata::new(table.db_name.as_str()),
                table: IdentifierMetadata::new(table.table_name().as_str()),
                column: IdentifierMetadata::new(column.read().name.original()),
            }));
        }
        let saved_clause = self.cur_clause;
        let saved_array = self.allow_build_cast_array.replace(true);
        let mut resolved = Vec::with_capacity(table.columns.len());
        let mut failure = None;
        for column in table.columns.iter() {
            if !column.read().is_generated() {
                resolved.push(None);
                continue;
            }
            let Some(expr) = column.generated_expr() else {
                failure = Some(PlanError::internal(
                    "a generated column has no expression to build",
                ));
                break;
            };
            let mut markers = BTreeMap::new();
            markers.insert(MarkerKind::Column, schema.columns.clone());
            match self.rewrite_scalar(&Self::clause_scratch(expr), &schema, &names, &markers) {
                Ok(expression) => resolved.push(Some(expression)),
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        self.allow_build_cast_array.set(saved_array);
        self.cur_clause = saved_clause;
        match failure {
            Some(error) => Err(error),
            None => Ok(resolved),
        }
    }

    /// Go `buildSelectPlanOfInsert`'s checks once the source is built: its
    /// width must equal the number of target columns, and only then is a
    /// generated target refused (`insert into t (b) select * from t` over a
    /// generated `b` is a count error, `insert into t select * from t` the
    /// generated-column one).
    pub fn check_insert_select(
        &self,
        target: &InsertTarget,
        select_width: usize,
    ) -> Result<(), PlanError> {
        if select_width != target.offsets.len() {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_WRONG_VALUE_COUNT_ON_ROW
                    .gen_with_stack_by_args(&[1.into()]),
            ));
        }
        for &offset in &target.offsets {
            if target.generated[offset] {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_BAD_GENERATED_COLUMN
                        .gen_with_stack_by_args(&[
                            (target.columns[offset].0.clone()).into(),
                            (target.table.clone()).into(),
                        ]),
                ));
            }
        }
        Ok(())
    }

    /// Go `buildValuesListOfInsert`: the arity checks and every value
    /// rewritten as `getInsertColExpr` does. An uncorrelated scalar subquery
    /// is evaluated here, while the INSERT is planned.
    pub fn build_values_list_of_insert(
        &mut self,
        insert: &InsertStmt,
        target: &InsertTarget,
    ) -> Result<InsertValues, PlanError> {
        // Go `buildValuesListOfInsert`'s `enterMaskedValueContext`.
        self.mask_scalar_subquery_value += 1;
        let built = self.build_values_list_of_insert_values(insert, target);
        self.mask_scalar_subquery_value -= 1;
        built
    }

    fn build_values_list_of_insert_values(
        &mut self,
        insert: &InsertStmt,
        target: &InsertTarget,
    ) -> Result<InsertValues, PlanError> {
        let names_a_column = insert.set_syntax || !insert.columns.is_empty();
        let table = self
            .source
            .try_find_table(&target.database, &target.table)?
            .ok_or_else(|| {
                PlanError::from(
                    tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS.fast_gen_by_args(&[
                        tidb_hack::go_to_lower(&target.database).into(),
                        (&target.table).into(),
                    ]),
                )
            })?
            .clone();
        let mut mock_table_plan = self.mock_table_plan.take().or_else(|| Some(self.new_mock_table_plan(target)));
        let mut values = InsertValues::default();
        values.lists.reserve_exact(insert.rows.len());
        let mut previous_width = target.offsets.len();
        for (index, row) in insert.rows.iter().enumerate() {
            // The first list answers to the column list, every later one to
            // the list before it; the first check is skipped when both the
            // column list and the first list are empty (`INSERT t VALUES ()`).
            let width = row.len();
            if (index > 0 || names_a_column || width > 0) && width != previous_width {
                return Err(PlanError::from(
                    tidb_plannererrors::ERR_WRONG_VALUE_COUNT_ON_ROW
                        .gen_with_stack_by_args(&[(index + 1).into()]),
                ));
            }
            previous_width = width;
            let mut list = Vec::with_capacity(width);
            for (position, value) in row.iter().enumerate() {
                let offset = target.offsets[position];
                list.push(self.get_insert_col_expr(target, &table, offset, value, &mut mock_table_plan)?);
            }
            values.lists.push(list);
        }
        Ok(values)
    }

    /// Go `TableInfo2SchemaAndNames`, as `mockTablePlan` carries it: drawn
    /// once per INSERT, every later use sharing it.
    pub(super) fn table_info_2_schema_and_names(&self, target: &InsertTarget) -> (std::sync::Arc<Schema>, std::sync::Arc<Vec<FieldName>>) {
        self.insert_target_schema
            .get_or_init(|| self.new_insert_target_schema(target))
            .clone()
    }

    fn new_insert_target_schema(&self, target: &InsertTarget) -> (std::sync::Arc<Schema>, std::sync::Arc<Vec<FieldName>>) {
        let mut schema = Schema::default();
        schema.columns.reserve_exact(target.columns.len());
        let mut names = Vec::with_capacity(target.columns.len());
        for (offset, (name, field_type)) in target.columns.iter().enumerate() {
            let id = self.column_ids.alloc();
            let mut column = Column::new(id, field_type.clone());
            column.orig_name = tidb_ast::format_name!("{}.{}.{name}", target.database, target.table);
            schema.columns.push(column);
            // Go's `TableInfo2SchemaAndNames` has the table's own columns.
            if Some(offset) == target.extra_handle_offset {
                names.push(FieldName::default());
                continue;
            }
            names.push(FieldName::new(FieldNameMetadata {
                original_table: IdentifierMetadata::new(target.table.as_str()),
                original_column: IdentifierMetadata::new(name.as_str()),
                database: IdentifierMetadata::new(target.database.as_str()),
                table: IdentifierMetadata::new(target.table.as_str()),
                column: IdentifierMetadata::new(name.as_str()),
            }));
        }
        (std::sync::Arc::new(schema), std::sync::Arc::new(names))
    }

    /// Go `getInsertColExpr`.
    fn get_insert_col_expr(
        &mut self,
        target: &InsertTarget,
        table: &tidb_infoschema::table_source::SourceTable,
        offset: usize,
        value: &Expr,
        mock_table_plan: &mut Option<LogicalPlan>,
    ) -> Result<Option<Expression>, PlanError> {
        let (column_name, _) = &target.columns[offset];
        let generated = target.generated[offset];
        let expression = match value {
            Expr::Default(path) => {
                let mut reference = column_name.clone();
                if let Some(path) = path {
                    let written = path
                        .last()
                        .ok_or_else(|| PlanError::internal("DEFAULT() needs a column"))?;
                    let found = table
                        .columns
                        .iter()
                        .find(|column| tidb_mysql::lowercase_equal(column.read().name.original(), written))
                        .ok_or_else(|| {
                            PlanError::from(
                                tidb_plannererrors::ERR_UNKNOWN_COLUMN
                                    .gen_with_stack_by_args(&[
                                        path.join(".").into(),
                                        "field list".into(),
                                    ]),
                            )
                        })?;
                    // `DEFAULT(generated column)` only for the same column.
                    let same = tidb_mysql::lowercase_equal(found.read().name.original(), column_name);
                    if !same && (generated || found.read().is_generated()) {
                        return Err(PlanError::from(
                            tidb_plannererrors::ERR_BAD_GENERATED_COLUMN
                                .gen_with_stack_by_args(&[
                                    (column_name.clone()).into(),
                                    (target.table.clone()).into(),
                                ]),
                        ));
                    }
                    if same && generated {
                        return Ok(None);
                    }
                    reference = found.read().name.original().to_owned();
                } else if generated {
                    // Only DEFAULT for a generated column is accepted: its
                    // expression fills the value.
                    return Ok(None);
                }
                let evaluator = self.insert_default_evaluator.ok_or_else(|| {
                    PlanError::internal("an INSERT default needs the default evaluator")
                })?;
                evaluator(&target.database, &target.table, &reference).map_err(PlanError::eval)?
            }
            // Go's `*driver.ValueExpr` and `*driver.ParamMarkerExpr` arms: a
            // constant, with no plan to rewrite it over.
            value if value.is_literal_or_marker() => {
                crate::expression_rewriter::leave::rewrite_leaf(value, &tidb_expr::column_resolver::ContextResolver(self.ctx))
                    .map_err(PlanError::from)?
            }
            _ => {
                let saved_clause = self.cur_clause;
                self.cur_clause = ClauseCode::FieldList;
                let result = self.rewrite_insert_value(value, mock_table_plan);
                self.cur_clause = saved_clause;
                result?
            }
        };
        // Go: a generated column written explicitly accepts only DEFAULT.
        if generated {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_BAD_GENERATED_COLUMN.gen_with_stack_by_args(&[
                    (column_name.clone()).into(),
                    (target.table.clone()).into(),
                ]),
            ));
        }
        Ok(Some(expression))
    }

    /// The default arm of `getInsertColExpr`: the value rewritten over
    /// `mockTablePlan` -- or over a fresh, column-less dual when the value IS
    /// a subquery ("subquery in insert values should not reference upper
    /// scope") -- and refused when the rewrite built anything but the dual.
    fn rewrite_insert_value(
        &mut self,
        value: &Expr,
        mock_table_plan: &mut Option<LogicalPlan>,
    ) -> Result<Expression, PlanError> {
        let own_scope = matches!(value, Expr::Subquery(_));
        let plan = if own_scope {
            let mut dual = LogicalTableDual::new(self.base(LogicalTableDual::TYPE), 0);
            dual.base.base.set_schema(Some(Schema::default()));
            LogicalPlan::TableDual(Box::new(dual))
        } else {
            mock_table_plan
                .take()
                .ok_or_else(|| PlanError::internal("an INSERT value is rewritten over the target's mock plan"))?
        };
        let mut scratch = Self::clause_scratch(value);
        let (plan, _) = self.lower_scalar_subqueries(plan, &mut scratch, &BTreeMap::new())?;
        if !matches!(plan, LogicalPlan::TableDual(_)) {
            return Err(PlanError::internal(
                "Insert's SET operation or VALUES_LIST doesn't support complex subqueries now",
            ));
        }
        let mut markers = BTreeMap::new();
        markers.insert(MarkerKind::Column, plan.schema().map_or_else(Vec::new, |schema| schema.columns.clone()));
        let rewritten = self.rewrite_scalar_with_plan(&scratch, &plan, &markers)?;
        self.check_masking_state_writes(&plan, None)?;
        if !own_scope {
            *mock_table_plan = Some(plan);
        }
        Ok(rewritten)
    }

    /// Go `buildInsert`'s `mockTablePlan`, which every value of the statement
    /// is rewritten over.
    pub(super) fn new_mock_table_plan(&self, target: &InsertTarget) -> LogicalPlan {
        let (schema, names) = self.table_info_2_schema_and_names(target);
        let mut dual = LogicalTableDual::new(self.base(LogicalTableDual::TYPE), 0);
        dual.base.base.set_schema_shared(Some(schema));
        dual.base.base.set_output_names_shared(Some(names));
        LogicalPlan::TableDual(Box::new(dual))
    }
}

/// Go `getAffectCols`: resolve the INSERT target layout without building a plan.
pub fn resolve_insert_target(
    source: &impl TableSource,
    sv: &impl Columns,
    insert: &InsertStmt,
) -> Result<InsertTarget, PlanError> {
    let (database, name) = match insert.table.as_slice() {
        [_] if source.current_database().is_empty() => {
            return Err(PlanError::from(
                tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]),
            ))
        }
        [name] => (source.current_database(), name.as_str()),
        [database, name] => (database.as_str(), name.as_str()),
        _ => return Err(PlanError::internal("an INSERT target has no name")),
    };
    let table = match source.try_find_table(database, name)? {
        Some(table) => table,
        None => {
            let verb = if insert.replace { "replace" } else { "insert" };
            let refused = |kind: &str| Err(PlanError::internal(format!("{verb} into {kind} {name} is not supported now")));
            if source.try_find_view(database, name)?.is_some() {
                return refused("view");
            }
            if source.find_sequence(database, name).is_some() {
                return refused("sequence");
            }
            return Err(PlanError::from(
                tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                    .fast_gen_by_args(&[tidb_hack::go_to_lower(database).into(), name.into()]),
            ));
        }
    };
    // Go master `buildInsert`: after the view and sequence refusals.
    if let Some(info) = &table.table_info {
        let op = if insert.replace { "REPLACE" } else { "INSERT" };
        crate::util::check_mview_updatable(&crate::util::MViewSessionVars::of(sv), &info.read(), name, op)?;
    }
    if !insert.partitions.is_empty() && !table.is_partitioned() {
        return Err(PlanError::from(
            tidb_plannererrors::ERR_PARTITION_CLAUSE_ON_NONPARTITIONED.gen_with_stack_by_args(&[]),
        ));
    }
    let mut columns: Vec<(String, FieldType)> = Vec::with_capacity(table.columns.len());
    let mut generated = Vec::with_capacity(table.columns.len());
    let mut hidden = Vec::new();
    for column in table.columns.iter() {
        let column = column.read();
        if column.state != tidb_model::SchemaState::PUBLIC {
            continue;
        }
        if column.hidden {
            hidden.push(column.name.original().to_owned());
        } else {
            columns.push((column.name.original().to_owned(), column.field_type.clone()));
            generated.push(column.is_generated());
        }
    }
    let written = if insert.set_syntax { &insert.set_columns } else { &insert.columns };
    let named = || written.iter().map(|path| path.last().map_or("", |name| name.as_ref()));
    let names_a_column = insert.set_syntax || !insert.columns.is_empty();
    let extra_handle_offset = (names_a_column
        && !table.pk_is_handle()
        && !table.is_memory_table
        && named()
            .any(|name| tidb_mysql::lowercase_equal(name, &tidb_model::column::EXTRA_HANDLE_NAME)))
    .then(|| {
        columns.push((
            tidb_model::column::EXTRA_HANDLE_NAME.to_owned(),
            FieldType::new(FieldTypeCode::LongLong),
        ));
        generated.push(false);
        columns.len() - 1
    });
    let offsets = if names_a_column {
        named()
            .map(|name| {
                columns
                    .iter()
                    .position(|(candidate, _)| tidb_mysql::lowercase_equal(candidate, name))
                    .ok_or_else(|| {
                        PlanError::from(
                            tidb_plannererrors::ERR_UNKNOWN_COLUMN
                                .gen_with_stack_by_args(&[
                                    name.into(),
                                    "field list".into(),
                                ]),
                        )
                    })
            })
            .collect::<Result<Vec<_>, _>>()?
    } else {
        (0..columns.len()).collect()
    };
    Ok(InsertTarget {
        database: table.db_name.clone(),
        table: table.table_name().to_string(),
        columns,
        generated,
        hidden,
        offsets,
        extra_handle_offset,
    })
}
