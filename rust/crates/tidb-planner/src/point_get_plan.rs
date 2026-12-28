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

//! Go `pkg/planner/core/point_get_plan.go`: `TryFastPlan` -- the point and
//! batch point plans a statement whose whole predicate is a key's equality
//! gets before the ordinary optimizer runs.

use std::collections::HashSet;

use tidb_ast::{JoinNode, SelectField};
use tidb_datatype::{Datum, FieldType};
use tidb_driver_error::DriverError;
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_hack::GoCaseCompare;
use tidb_infoschema::{split_table_path, SessionExtendedInfoSchema, TableEntry};
use tidb_planner_core_base::PlanIdAllocator;
use tidb_planner_core_operator_logicalop::lock::{is_select_for_update_lock_type, is_supported_select_lock_type, SelectLockInfo};
use tidb_planner_core_operator_logicalop::SelectLockType;
use tidb_planner_core_operator_physicalop::range_rebuild::{
    PointConstantsRebuild, PointKeyConstant, PointKeyKind, PointRangeRebuild,
};
use tidb_planner_core_operator_physicalop::{
    BasePhysicalPlan, BatchPointGetPlan, PhysicalPlan, PhysicalTableDual, PlanBox, PointGetPartition, PointGetPlan,
};
use tidb_planner_property::stats_info::StatsInfo;
use tidb_table::partition_routing::PartitionKind;
use tidb_table::tables::TableCommon;

use crate::expression_rewriter::leave::{int_literal_datum, rewrite_expr};
use crate::plan_builder::field_name::default_field_display_name;
use crate::point_get_value::NameValuePairValue;

/// One output column of a point plan.
struct PointOutputColumn {
    /// The column's offset in the table; the one past the stored columns is
    /// `_tidb_rowid`, and [`ROW_CHECKSUM_OUTPUT_OFFSET`] is the checksum.
    offset: usize,
    name: String,
    field_type: FieldType,
}

/// Go `ast.TiDBRowChecksum`.
const TIDB_ROW_CHECKSUM: &str = "tidb_row_checksum";

/// The [`PointOutputColumn::offset`] of the checksum column: it is no
/// stored column's offset, so every reader that requires one declines it.
const ROW_CHECKSUM_OUTPUT_OFFSET: usize = usize::MAX;

/// Go `tryExtractRowChecksumColumn`: a bare zero-argument
/// `TIDB_ROW_CHECKSUM()` is the point get's checksum column, of type
/// `TypeString` in the default charset and collation for that type,
/// `MaxBlobWidth` wide, no decimals. Its name is `FnName` plus "()", with the
/// function's name as written.
fn try_extract_row_checksum_column(
    fields: &tidb_ast::SelectFieldList,
    index: usize,
    expr: &tidb_ast::Expr,
    alias: Option<&str>,
) -> Option<PointOutputColumn> {
    let tidb_ast::Expr::Func { name, args, .. } = expr else {
        return None;
    };
    if !args.is_empty() || !name.eq_ignore_ascii_case(TIDB_ROW_CHECKSUM) {
        return None;
    }
    let name = alias.map(str::to_owned).unwrap_or_else(|| {
        let written = fields
            .original_text(index)
            .and_then(|text| text.split(|byte| *byte == b'(').next())
            .map(|text| String::from_utf8_lossy(text.trim_ascii_end()).into_owned())
            .unwrap_or_else(|| name.to_string());
        format!("{written}()")
    });
    Some(PointOutputColumn {
        offset: ROW_CHECKSUM_OUTPUT_OFFSET,
        name,
        field_type: FieldType::new(tidb_datatype::FieldTypeCode::String)
            .with_charset_name(tidb_mysql::charset::DefaultCharset)
            .with_collation_name(tidb_mysql::charset::DefaultCollationName)
            .with_flen(tidb_mysql::consts::MaxBlobWidth)
            .with_decimal(0),
    })
}

/// The one table a point plan reads: Go's `resolve.TableNameW` and the alias
/// `getSingleTableNameAndAlias` answers beside it.
struct PointGetTable<'a> {
    table_ref: &'a tidb_ast::TableRef,
    database: &'a str,
    /// The alias, or the name as written when the table has none.
    alias: &'a str,
    table: &'a TableCommon,
    /// The table's columns, by offset: a table with a generated or a
    /// non-public column takes no point plan.
    columns: std::sync::Arc<[(String, FieldType)]>,
}

impl<'a> PointGetTable<'a> {
    /// The checks Go `tryPointGetPlan` and `tryWhereIn2BatchPointGet` begin
    /// with: the statement names one stored table, and every column of it is
    /// public and none is generated. `locks` is a statement that writes or
    /// locks the table's rows.
    fn resolve(
        select: &'a tidb_ast::SelectStmt,
        catalog: &'a SessionExtendedInfoSchema,
        current_db: &'a str,
        ctx: &tidb_sessionctx::StmtContext,
        locks: bool,
    ) -> Result<Option<Self>, DriverError> {
        let Some(table_ref) = sole_table_ref(&select.from) else {
            return Ok(None);
        };
        // Go looks at no TABLESAMPLE clause here: a point read answers it whole.
        if table_ref.as_of.is_some() {
            return Ok(None);
        }
        // Go `handleTableName` leaves an unqualified name that is a usable CTE
        // unresolved -- no current database is demanded and no table of that
        // name is looked up -- so `tryPointGetPlan` finds no `TableNameW` for
        // it (`resolveCtx.GetTableName(tblName) == nil`) and declines; the
        // ordinary planner then reads the CTE.
        if is_cte(select.with.as_ref(), table_ref) {
            return Ok(None);
        }
        let (database, name) = split_table_path(&table_ref.name, current_db)?;
        let Some(entry @ TableEntry::Kv(table)) = catalog.get_in(database, name) else {
            return Ok(None);
        };
        // The ordinary planner refuses the clause on a plain table.
        if !table_ref.partitions.is_empty() && table.partition().is_none() {
            return Ok(None);
        }
        let alias = table_ref.alias.as_deref().unwrap_or(name);
        let info = table.read_meta();
        // `checkLockClauseTables` refuses a locking read of a materialized view
        // in `Preprocess`, before the point plan. The ordinary planner answers
        // each.
        let mview_vars = crate::util::MViewSessionVars::of(ctx);
        if crate::util::check_mview_readable(&mview_vars, &info, alias).is_err()
            || (locks && crate::util::check_mview_updatable(&mview_vars, &info, alias, "SELECT").is_err())
        {
            return Ok(None);
        }
        // "Do not handle generated columns. Only handle tables that all columns
        // are public." An expression index's hidden column is a generated one.
        if info.columns.iter_deref().any(|column| {
            let column = column.read();
            column.is_generated() || column.state != tidb_model::SchemaState::PUBLIC
        }) {
            return Ok(None);
        }
        Ok(Some(Self { table_ref, database, alias, table, columns: entry.shared_column_list() }))
    }

    /// The column name `path` ends in, when its table qualifier, if any, is
    /// this table (Go's `name != "" && name != tblAlias.L`). Like Go, a schema
    /// qualifier is never read: `SELECT nosuch.t.a FROM t WHERE id = 1` is a
    /// point get, where the ordinary planner refuses the name (1054).
    fn own_column<'p>(&self, path: &'p [tidb_ast::Name]) -> Option<&'p tidb_ast::Name> {
        let (name, qualifiers) = path.split_last()?;
        qualifiers.last().is_none_or(|table| self.alias.go_lower_eq(table)).then_some(name)
    }

    /// Go `findCol` / `FindColumnInfo`.
    fn find_col(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|(column, _)| column.go_lower_eq(name))
    }

    /// Whether `name` is this table's `_tidb_rowid`. Go also answers it for a
    /// clustered primary key, whose table has no such column.
    fn is_row_id(&self, name: &str) -> bool {
        name.go_lower_eq(tidb_model::column::EXTRA_HANDLE_NAME) && {
            let info = self.table.read_meta();
            !info.pk_is_handle && !info.is_common_handle
        }
    }

    /// The output entry of `_tidb_rowid` (Go `NewExtraHandleColInfo`); its
    /// offset follows the stored columns.
    fn row_id_output(&self, name: String) -> PointOutputColumn {
        PointOutputColumn {
            offset: self.columns.len(),
            name,
            field_type: FieldType::new(tidb_datatype::FieldTypeCode::LongLong)
                .with_flags(tidb_datatype::FieldTypeFlags::NOT_NULL),
        }
    }

    /// Go `buildSchemaFromFields`: the columns a point plan answers, `None`
    /// for a field that is not a column of the table. A write, whose SELECT
    /// has no fields in Go, reads the whole row and its handle.
    fn build_schema_from_fields(&self, select: &tidb_ast::SelectStmt, dml_source: bool) -> Option<Vec<PointOutputColumn>> {
        let stored = || {
            self.columns.iter().enumerate().map(|(offset, (name, field_type))| PointOutputColumn {
                offset,
                name: name.clone(),
                field_type: field_type.clone(),
            })
        };
        if dml_source {
            let row_id = tidb_model::column::EXTRA_HANDLE_NAME;
            return Some(stored().chain(self.is_row_id(row_id).then(|| self.row_id_output(row_id.to_owned()))).collect());
        }
        let fields = select.fields.fields();
        let mut output = Vec::with_capacity(fields.len());
        for (index, field) in fields.iter().enumerate() {
            match field {
                SelectField::Wildcard(qualifier) => {
                    if qualifier.last().is_some_and(|table| !self.alias.go_lower_eq(table)) {
                        return None;
                    }
                    output.extend(stored());
                }
                SelectField::Expr { expr, alias } => {
                    if let Some(column) = try_extract_row_checksum_column(&select.fields, index, expr, alias.as_deref()) {
                        output.push(column);
                        continue;
                    }
                    let tidb_ast::Expr::Column(path) = expr else {
                        return None;
                    };
                    let column = self.own_column(path)?;
                    let name = || {
                        alias
                            .as_deref()
                            .map_or_else(|| default_field_display_name(&select.fields, index, expr), str::to_owned)
                    };
                    output.push(if self.is_row_id(column) {
                        self.row_id_output(name())
                    } else {
                        let offset = self.find_col(column)?;
                        PointOutputColumn { offset, name: name(), field_type: self.columns[offset].1.clone() }
                    });
                }
            }
        }
        Some(output)
    }

    /// Gives a point plan the schema and names of its `output`. Most
    /// statements that ask for a point plan read a range and never need them,
    /// so they are built for a plan that was found.
    fn set_output(&self, base: &mut BasePhysicalPlan, output: &[PointOutputColumn]) {
        let info = self.table.read_meta();
        let columns = output.iter().enumerate().map(|(position, output)| {
            // Go `tryExtractRowChecksumColumn`: ID and UniqueID are both
            // `ExtraRowChecksumID`, and OrigName is the lowercase call text.
            let (id, orig_name) = if output.offset == ROW_CHECKSUM_OUTPUT_OFFSET {
                (tidb_model::column::EXTRA_ROW_CHECKSUM_ID, tidb_ast::format_name!("{TIDB_ROW_CHECKSUM}()"))
            } else {
                let id = self
                    .table
                    .columns()
                    .get(output.offset)
                    .map_or(tidb_model::column::EXTRA_HANDLE_ID, |column| column.read().id);
                (id, tidb_ast::Name::new(&output.name))
            };
            let mut column = Column::new(id, output.field_type.clone());
            column.id = id;
            column.index = position as i64;
            column.orig_name = orig_name;
            column
        });
        base.base.set_schema(Some(Schema::new(columns.collect())));
        // Each name gives the database, the visible table, the stored table
        // and column, and the column's own output name.
        let names = output.iter().map(|output| tidb_datatype::FieldName {
            names: tidb_datatype::FieldNameMetadata {
                database: tidb_datatype::IdentifierMetadata::new(self.database),
                table: tidb_datatype::IdentifierMetadata::new(self.alias),
                original_table: tidb_datatype::IdentifierMetadata::new(info.name.original()),
                column: tidb_datatype::IdentifierMetadata::new(&output.name),
                original_column: self.columns.get(output.offset).map_or_else(
                    tidb_datatype::IdentifierMetadata::default,
                    |(name, _)| tidb_datatype::IdentifierMetadata::new(name),
                ),
            },
            hidden: false,
            not_explicit_usable: false,
            redundant: false,
        });
        base.base.set_output_names(names.collect());
    }

    /// Go `checkFastPlanPrivilege` over the point plan's one table.
    fn passes(&self, check: &dyn Fn(&str, &str) -> bool) -> bool {
        check(&tidb_hack::go_to_lower(self.database), self.table.read_meta().name.lowercase())
    }

    /// Go `indexIsAvailableByHints`; `None` asks about the integer handle.
    fn index_is_available_by_hints(&self, select: &tidb_ast::SelectStmt, index_name: Option<&str>) -> bool {
        crate::access_path::index_is_available_by_hints(
            self.database,
            self.alias,
            index_name,
            &select.hints,
            &self.table_ref.hints,
        )
    }

    /// Whether a point plan may read through `index`: a public unique index
    /// the optimizer sees, which is not partial, and which the hints leave.
    /// Go checks this in both `newBatchPointGetPlan` and
    /// `checkTblIndexForPointPlan`.
    fn unique_index_is_available(
        &self,
        select: &tidb_ast::SelectStmt,
        ctx: &tidb_sessionctx::StmtContext,
        index: &tidb_model::IndexInfo,
    ) -> bool {
        index.unique
            && index.is_public()
            && !(index.invisible && !tidb_exprctx::Columns::optimizer_use_invisible_indexes(ctx))
            && !index.mv_index
            && !index.has_condition()
            && self.index_is_available_by_hints(select, Some(index.name.original()))
    }

    /// The plan's `index_id`: the clustered primary key is the record key
    /// itself, so it is read as a handle.
    fn plan_index_id(&self, index: &tidb_model::IndexInfo) -> Option<i64> {
        (!(index.primary && self.table.read_meta().is_common_handle)).then_some(index.id)
    }
}

/// Go `TryFastPlan` for a query statement, producing the same complete
/// physical root later consumed by `executorBuilder.build`. This is the
/// optimizer stage; it never drains a source or constructs a separate
/// executor pipeline.
pub fn try_fast_plan(
    select: &tidb_ast::SelectStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &tidb_sessionctx::StmtContext,
) -> Result<Option<PhysicalPlan>, DriverError> {
    try_fast_plan_checked(select, catalog, current_db, ctx, &|_, _| true)
}

/// [`try_fast_plan`] with Go's `checkFastPlanPrivilege(ctx, fp.DBName,
/// fp.TblInfo.Name.L, mysql.SelectPriv)`: `check` is asked about the point
/// plan's lowercase `(database, table)`, and a denial leaves no fast plan
/// (and no `sql_select_limit` warning), so the ordinary planner builds the
/// statement and its `CheckPrivilege` reports the denial.
pub fn try_fast_plan_checked(
    select: &tidb_ast::SelectStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &tidb_sessionctx::StmtContext,
    check: &dyn Fn(&str, &str) -> bool,
) -> Result<Option<PhysicalPlan>, DriverError> {
    if !fast_plan_is_allowed(select, ctx)
        || select.into_outfile.is_some()
        // "SQL_CALC_FOUND_ROWS must reach PlanBuilder to build the count
        // branch" (`shouldCalcFoundRows`).
        || (select.calc_found_rows && !ctx.ignore_calc_found_rows())
    {
        return Ok(None);
    }
    let Some(of_warnings) = fast_point_lock_of_warnings(select, current_db) else {
        return Ok(None);
    };
    let Some(target) = PointGetTable::resolve(select, catalog, current_db, ctx, select.lock.is_some())? else {
        return Ok(None);
    };
    let Some(output) = target.build_schema_from_fields(select, false) else {
        return Ok(None);
    };
    let lock = select.lock.as_ref().map(SelectLockInfo::from).unwrap_or_default();
    let plan_ids = tidb_planner_core_base::PlanIdAllocator::new();
    let plan = try_where_in_2_batch_point_get(select, &target, &output, ctx, &plan_ids).or_else(|| {
        // Go `isForUpdateReadSelectLock`.
        let for_update_read = is_select_for_update_lock_type(lock.lock_type);
        try_point_get_plan(select, &target, &output, ctx, &plan_ids, for_update_read)
    });
    let Some(mut plan) = plan else {
        return Ok(None);
    };
    // Go `maybeApplyPointGetMasking`, only for a real SELECT. Fail-closed:
    // when masking cannot be applied, the normal planner builds the statement.
    if apply_point_get_masking(&mut plan, &target, catalog, ctx).is_err() || !target.passes(check) {
        return Ok(None);
    }
    let lock = get_lock_wait_time(ctx.pessimistic_lock_eligible(), lock.lock_type, lock.wait_sec);
    match &mut plan {
        PhysicalPlan::PointGet(point) => (point.lock, point.select_lock) = (lock.is_some(), lock),
        PhysicalPlan::BatchPointGet(batch) => (batch.lock, batch.select_lock) = (lock.is_some(), lock),
        _ => {}
    }
    for warning in &of_warnings {
        ctx.append_warning_parts(1105, warning);
    }
    // Go's deferred check: a session `sql_select_limit` discards the fast plan
    // so the ordinary planner can apply the limit.
    if ctx.select_limit() != u64::MAX {
        ctx.append_warning_parts(
            1105,
            "sql_select_limit is set, so point get plan is not activated",
        );
        return Ok(None);
    }
    Ok(Some(plan))
}

/// The point read of Go `tryUpdatePointPlan` / `tryDeletePointPlan`, planned
/// from the SELECT the write's own clauses make; it answers the complete row
/// and its handle, and the writing statement locks what it reads. `check` is
/// their `checkFastPlanPrivilege(ctx, dbName, tbl.Name.L, mysql.SelectPriv,
/// mysql.UpdatePriv / DeletePriv)` over the point plan's lowercase
/// `(database, table)`; a denial leaves no fast plan.
pub fn try_dml_point_plan(
    select: &tidb_ast::SelectStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &tidb_sessionctx::StmtContext,
    plan_ids: &PlanIdAllocator,
    check: &dyn Fn(&str, &str) -> bool,
) -> Result<Option<PhysicalPlan>, DriverError> {
    if !fast_plan_is_allowed(select, ctx) {
        return Ok(None);
    }
    let Some(target) = PointGetTable::resolve(select, catalog, current_db, ctx, true)? else {
        return Ok(None);
    };
    let Some(output) = target.build_schema_from_fields(select, true) else {
        return Ok(None);
    };
    let plan = try_point_get_plan(select, &target, &output, ctx, plan_ids, true)
        .or_else(|| try_where_in_2_batch_point_get(select, &target, &output, ctx, plan_ids));
    // Go returns the `PhysicalTableDual` before the privileges are checked.
    Ok(plan.filter(|plan| matches!(plan, PhysicalPlan::TableDual(_)) || target.passes(check)))
}

/// Go `TryFastPlan`'s refusals for any statement.
fn fast_plan_is_allowed(select: &tidb_ast::SelectStmt, ctx: &tidb_sessionctx::StmtContext) -> bool {
    // "Fast plans return before the normal planner's table-mode check. A table
    // that is not in Normal mode must remain inaccessible on these paths too."
    if ctx.protected_table_mode().is_some() {
        return false;
    }
    // "Resolve the hint through the normal builder so it can report
    // inapplicability."
    if tidb_hint::contain_table_hint(&select.hints, "skip_scan") {
        tidb_variable::relevant_opt::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_ENABLE_SKIP_SCAN);
        if crate::optimizer::OptimizeContext::optimizer_cost_env(ctx).session.enable_skip_scan {
            return false;
        }
    }
    !ctx.stable_result_mode()
        && !ctx
            .optimizer_fix_control()
            .get_bool_with_default(tidb_fixcontrol::FIX_52592, false)
}

/// Go `checkLockClauseTables` runs in `Preprocess`, before `tryPointGetPlan`:
/// an `OF` target that names an aliased table by its base name is accepted
/// with warning 1105, and a target that names no FROM table is "Unknown table
/// ... in locking clause". The fast plan has no `SelectLock` to carry the
/// clause, so the targets are checked here; `None` hands an unresolvable target
/// to the ordinary planner, which raises the error.
fn fast_point_lock_of_warnings(
    select: &tidb_ast::SelectStmt,
    current_db: &str,
) -> Option<Vec<String>> {
    let Some(lock) = select.lock.as_ref().filter(|lock| !lock.of.is_empty()) else {
        return Some(Vec::new());
    };
    let table_ref = sole_table_ref(&select.from)?;
    let (database, name) = split_table_path(&table_ref.name, current_db).ok()?;
    let mut warned = std::collections::BTreeSet::new();
    let mut warnings = Vec::new();
    for target in &lock.of {
        let (target_database, target_table) = match target.as_slice() {
            [table] => (None, table),
            [target_database, table] => (Some(target_database), table),
            _ => return None,
        };
        if target_database.is_some_and(|target| !target.go_lower_eq(database)) {
            return None;
        }
        match table_ref.alias.as_deref() {
            Some(alias) if alias.go_lower_eq(target_table) => {}
            Some(alias) if name.go_lower_eq(target_table) => {
                if warned.insert(target.clone()) {
                    warnings.push(format!(
                        "FOR UPDATE OF references the base table name while the table is aliased. Use the alias '{alias}' in OF to make the lock target explicit."
                    ));
                }
            }
            None if name.go_lower_eq(target_table) => {}
            _ => return None,
        }
    }
    Some(warnings)
}

/// Go `getLockWaitTime`: the lock a point plan takes for a locking clause,
/// `None` when the clause's type locks nothing (SKIP LOCKED) or the
/// statement's locking reads do not (`PessimisticLockEligible`). The executor
/// turns the type into the time to wait.
pub(crate) fn get_lock_wait_time(
    pessimistic_lock_eligible: bool,
    lock_type: SelectLockType,
    wait_sec: u64,
) -> Option<(SelectLockType, u64)> {
    (pessimistic_lock_eligible && is_supported_select_lock_type(lock_type)).then_some((lock_type, wait_sec))
}

/// Go `maybeApplyPointGetMasking` (and `tryWhereIn2BatchPointGet`'s twin):
/// builds and assigns the masking expressions of a point plan's output columns.
fn apply_point_get_masking(
    plan: &mut PhysicalPlan,
    target: &PointGetTable<'_>,
    catalog: &SessionExtendedInfoSchema,
    ctx: &tidb_sessionctx::StmtContext,
) -> Result<(), ()> {
    let base = &plan.base().base;
    let Some(schema) = base.schema() else {
        return Ok(());
    };
    let masking_exprs =
        build_masking_exprs_for_point_get(ctx, catalog, schema, base.output_names(), &target.table.meta())?;
    match plan {
        PhysicalPlan::PointGet(point) => point.masking_exprs = masking_exprs,
        PhysicalPlan::BatchPointGet(batch) => batch.masking_exprs = masking_exprs,
        _ => {}
    }
    Ok(())
}

/// Go `buildMaskingExprsForPointGet`: the masking expressions of a
/// PointGetPlan / BatchPointGetPlan. Their result datums must fit the fast
/// executor's original column representation; `Err` is Go's error, which
/// sends the statement to the normal planner.
fn build_masking_exprs_for_point_get(
    ctx: &tidb_sessionctx::StmtContext,
    catalog: &SessionExtendedInfoSchema,
    schema: &Schema,
    names: &[tidb_datatype::FieldName],
    tbl: &tidb_model::GoShared<tidb_model::TableInfo>,
) -> Result<Option<Vec<Expression>>, ()> {
    if names.is_empty() || tbl.read().temp_table_type != tidb_model::TempTableType::NONE {
        return Ok(None);
    }
    if tidb_exprctx::context::Columns::in_restricted_sql(ctx) {
        return Ok(None);
    }
    if !catalog.masking_policies_loaded() {
        // Go: "masking policy cache requires normal planning".
        return Err(());
    }
    let background = tidb_gocontext::Context::background();
    if !catalog.has_masking_policies(&background).map_err(|_| ())? {
        return Ok(None);
    }
    let cols = &schema.columns;
    if cols.is_empty() || cols.len() != names.len() {
        return Ok(None);
    }
    let mut replace_exprs: Vec<Expression> = cols.iter().cloned().map(Expression::Column).collect();
    let column_ids = tidb_planner_core_base::ColumnIdAllocator::new();
    let builder = tidb_expr::expr_util::RealFunctionBuilder::new(ctx);
    let opts = tidb_expr::expr_util::SubstituteOptions::new(&builder);
    let mut has_mask = false;
    for (i, col) in cols.iter().enumerate() {
        // Go `findMaskingPolicyForColumn`.
        let col_name = if names[i].names.original_column.lower.is_empty() {
            &names[i].names.column.lower
        } else {
            &names[i].names.original_column.lower
        };
        let (table_id, col_info) = {
            let info = tbl.read();
            let col_info = info.columns.iter_deref().find(|column| {
                let column = column.read();
                column.state == tidb_model::SchemaState::PUBLIC && column.name.lowercase() == col_name.as_str()
            });
            (info.id, col_info)
        };
        let Some(col_info) = col_info else {
            continue;
        };
        let column_id = col_info.read().id;
        let Some(policy) = catalog
            .masking_policy_by_table_column(&background, table_id, column_id)
            .map_err(|_| ())?
        else {
            continue;
        };
        if policy.status != tidb_model::MaskingPolicyStatus::ENABLE {
            continue;
        }
        let (expr, placeholder) = crate::masking_policy_expr_cache::get_masking_policy_expr(
            ctx,
            &column_ids,
            ctx.session_zone(),
            &policy,
            tbl,
            &col_info,
        )
        .map_err(|_| ())?;
        let (failed, masked) = tidb_expr::expr_util::substitute::column_substitute_all(
            &expr,
            &Schema::new(vec![placeholder]),
            &[Expression::Column(col.clone())],
            &opts,
        );
        if failed {
            // Go: "masking policy cannot be preserved through expression substitution".
            return Err(());
        }
        // Go: "Fast executors retain both the original chunk layout and result
        // metadata, including integer width, string length/charset and temporal
        // precision. Scalar real expressions produce float64 datums even for
        // FLOAT columns."
        let (Some(masked_type), Some(col_type)) = (masked.static_type(), col.ret_type.as_deref()) else {
            return Err(());
        };
        let not_null = tidb_datatype::FieldTypeFlags::NOT_NULL;
        if !masked_type.equal(col_type)
            || col_type.code() == tidb_datatype::FieldTypeCode::Float
            || masked_type.has_flag(not_null) != col_type.has_flag(not_null)
        {
            // Go: "masking result requires a different column representation".
            return Err(());
        }
        replace_exprs[i] = masked;
        has_mask = true;
    }
    Ok(has_mask.then_some(replace_exprs))
}

/// Go `getSingleTableNameAndAlias`: the one table a `FROM` names, whether or not
/// the statement narrowed it with `PARTITION (...)`.
pub fn sole_table_ref(from: &Option<tidb_ast::Join>) -> Option<&tidb_ast::TableRef> {
    let join = from.as_ref()?;
    if join.right.is_some() {
        return None;
    }
    let JoinNode::Table(table_ref) = &join.left else {
        return None;
    };
    Some(table_ref)
}

/// The value a point plan keys by. Go's `getNameValuePairs` and
/// `newBatchPointGetPlan` accept only a literal (`ValueExpr`) or a marker
/// (`ParamMarkerExpr`), whose parameter order a cached plan reads again; the
/// ordinary planner keys by any other constant (`-1`, `1+1`, `NOW()`).
fn point_key_constant(expr: &tidb_ast::Expr) -> Option<(Datum, Option<usize>)> {
    match expr {
        tidb_ast::Expr::ParamMarker { order, state, .. } => state
            .read(|state| {
                state
                    .value
                    .as_ref()
                    .and_then(|value| value.downcast_ref::<Datum>())
                    .filter(|_| state.in_execute)
                    .cloned()
            })
            .map(|value| (value, Some(*order))),
        tidb_ast::Expr::Int(text) => int_literal_datum(text).ok().map(|value| (value, None)),
        literal if literal.is_value_expr() => match rewrite_expr(literal) {
            Ok(Expression::Constant(constant)) => Some((constant.value.clone(), None)),
            _ => None,
        },
        _ => None,
    }
}

/// `expr` without one pair of parentheses, which Go's batch point plan looks
/// through around its column and its IN-list items (`*ast.ParenthesesExpr`).
fn within_parentheses(expr: &tidb_ast::Expr) -> &tidb_ast::Expr {
    match expr {
        tidb_ast::Expr::Paren(inner) => inner,
        other => other,
    }
}

/// Go `tryWhereIn2BatchPointGet`: a single-table statement whose whole `WHERE`
/// is `column IN (constants)` over the handle or a unique index, or
/// `(a, b) IN ((1, 2), (3, 4))` over every column of a unique index, reads
/// those rows directly.
fn try_where_in_2_batch_point_get(
    select: &tidb_ast::SelectStmt,
    target: &PointGetTable<'_>,
    output: &[PointOutputColumn],
    ctx: &tidb_sessionctx::StmtContext,
    plan_ids: &PlanIdAllocator,
) -> Option<PhysicalPlan> {
    if !select.order_by.is_empty()
        || !select.group_by.is_empty()
        || select.limit.is_some()
        || select.having.is_some()
        || select.distinct
        || !select.windows.is_empty()
    {
        return None;
    }
    // "`expr1 in (1, 2) and expr2 in (1, 2)` isn't PatternInExpr."
    let Some(tidb_ast::Expr::In { expr, list, not: false }) = &select.where_clause else {
        return None;
    };
    // "Skip the optimization with partition selection."
    if list.is_empty() || !target.table_ref.partitions.is_empty() {
        return None;
    }
    let expr = within_parentheses(expr);
    let columns = match expr {
        tidb_ast::Expr::Row(columns) => columns.as_slice(),
        column => std::slice::from_ref(column),
    };
    // A name that is no column of the table is in no index.
    let mut where_columns = Vec::with_capacity(columns.len());
    for column in columns {
        let tidb_ast::Expr::Column(path) = column else {
            return None;
        };
        where_columns.push(target.find_col(target.own_column(path)?)?);
    }
    new_batch_point_get_plan(select, target, output, ctx, plan_ids, list, &where_columns)
}

/// Go `newBatchPointGetPlan`. A repeated key, and a key with a NULL, is left
/// out of the plan's ranges as Go `PrunePartitionsAndValues` does for each
/// execution; a cached plan keeps every key's constants and leaves its own out.
fn new_batch_point_get_plan(
    select: &tidb_ast::SelectStmt,
    target: &PointGetTable<'_>,
    output: &[PointOutputColumn],
    ctx: &tidb_sessionctx::StmtContext,
    plan_ids: &PlanIdAllocator,
    list: &[tidb_ast::Expr],
    where_columns: &[usize],
) -> Option<PhysicalPlan> {
    // Go requires a bare partition column (`PartitionExpr().Expr` is an
    // `*expression.Column`), which the COLUMNS and KEY forms do not carry.
    if target.table.partition().is_some_and(|partition| {
        !matches!(
            partition.kind,
            PartitionKind::Hash | PartitionKind::Range { .. } | PartitionKind::List { .. }
        ) || !matches!(partition.expr, Expression::Column(_))
    }) {
        return None;
    }
    let info = target.table.read_meta();
    // Each WHERE column's position in the key.
    let mut permutations = Vec::with_capacity(where_columns.len());
    let (index_id, kind) = if matches!(where_columns, [column] if target.table.pk_handle_offset() == Some(*column)) {
        permutations.push(0);
        (None, PointKeyKind::IntHandle)
    } else {
        let index = info.indices.iter_deref().find(|index| {
            let index = index.read();
            if !target.unique_index_is_available(select, ctx, &index)
                || index.columns.len() != where_columns.len()
                || index.has_prefix_index()
            {
                return false;
            }
            permutations.clear();
            for column in where_columns {
                let position = index
                    .columns
                    .iter_deref()
                    .position(|key| usize::try_from(key.read().offset) == Ok(*column));
                match position {
                    // Go takes a column named twice, `(a, a) IN ((1, 1))`, for
                    // both columns of an index over `(a, b)`.
                    Some(position) if !permutations.contains(&position) => permutations.push(position),
                    _ => return false,
                }
            }
            true
        })?;
        let index_id = target.plan_index_id(&index.read());
        (index_id, if index_id.is_none() { PointKeyKind::CommonHandle } else { PointKeyKind::UniqueIndex })
    };

    let mut keys = Vec::with_capacity(list.len());
    let mut batch_keys = BatchKeys::new(kind, list.len());
    let mut constants = Vec::with_capacity(list.len());
    for item in list {
        let values = match within_parentheses(item) {
            tidb_ast::Expr::Row(values) => values.as_slice(),
            value => std::slice::from_ref(value),
        };
        if values.len() != where_columns.len() {
            return None;
        }
        let mut row = vec![PointKeyConstant { marker: None, value: Datum::Null }; values.len()];
        for ((value, column), position) in values.iter().zip(where_columns).zip(&permutations) {
            let (value, marker) = point_key_constant(value)?;
            let value = crate::point_get_value::get_point_get_value(ctx, &target.columns[*column].1, &value)?;
            let value = match (kind, value) {
                (PointKeyKind::IntHandle, Datum::Int(handle)) => Datum::Int(handle),
                (PointKeyKind::IntHandle, Datum::UInt(handle)) => Datum::Int(handle as i64),
                (PointKeyKind::IntHandle, _) => return None,
                (_, value) => value,
            };
            row[*position] = PointKeyConstant { marker, value };
        }
        let key = row.iter().map(|part| part.value.clone()).collect::<Vec<_>>();
        constants.push(row);
        if batch_keys.admits(&key) {
            keys.push(key);
        }
    }
    let mut key_types = vec![None; where_columns.len()];
    for (column, position) in where_columns.iter().zip(&permutations) {
        key_types[*position] = Some(target.columns[*column].1.clone());
    }

    let mut base = BasePhysicalPlan::new(plan_ids, "Batch_Point_Get", 0);
    base.base.set_stats(Some(StatsInfo::new(list.len() as f64, [])));
    target.set_output(&mut base, output);
    Some(PhysicalPlan::BatchPointGet(PlanBox::new(BatchPointGetPlan {
        masking_exprs: None,
        exec_memo: Default::default(),
        base,
        table_id: info.id,
        index_id,
        access_cols: None,
        unsigned_handle: target.table.unsigned_pk_handle(),
        ranges: closed_point_ranges(keys),
        // The partitions are picked for each execution's keys.
        partition_ids: None,
        partition_names: Vec::new(),
        range_rebuild: constants_rebuild(constants, key_types.into_iter().flatten().collect(), kind),
        keep_order: false,
        desc: false,
        lock: false,
        select_lock: None,
    })))
}

/// What a cached point plan rebuilds its keys from; a plan that reads no
/// parameter needs none.
fn constants_rebuild(
    rows: Vec<Vec<PointKeyConstant>>,
    field_types: Vec<FieldType>,
    kind: PointKeyKind,
) -> Option<PointRangeRebuild> {
    let rebuild = PointConstantsRebuild { rows, field_types, kind };
    rebuild.has_parameters().then_some(PointRangeRebuild::Constants(rebuild))
}

/// The keys a batch reads: Go `PrunePartitionsAndValues` reads a repeated
/// handle once, and drops a key with a NULL, which no entry holds.
pub(crate) enum BatchKeys {
    /// The integer handles seen.
    IntHandle(HashSet<i64>),
    /// The clustered keys seen, encoded as their handles are: strings name one
    /// handle when their collation finds them equal.
    CommonHandle(HashSet<Vec<u8>>),
    UniqueIndex,
    /// A `PointGetPlan`'s one key.
    Single,
}

impl BatchKeys {
    pub(crate) fn new(kind: PointKeyKind, capacity: usize) -> Self {
        match kind {
            PointKeyKind::IntHandle => Self::IntHandle(HashSet::with_capacity(capacity)),
            PointKeyKind::CommonHandle => Self::CommonHandle(HashSet::with_capacity(capacity)),
            PointKeyKind::UniqueIndex => Self::UniqueIndex,
            PointKeyKind::Single => Self::Single,
        }
    }

    /// Whether the batch reads `key`, which the keys before it did not name.
    pub(crate) fn admits(&mut self, key: &[Datum]) -> bool {
        match self {
            Self::Single => true,
            Self::IntHandle(seen) => match key {
                [Datum::Int(handle)] => seen.insert(*handle),
                _ => true,
            },
            _ if key.iter().any(Datum::is_null) => false,
            Self::CommonHandle(seen) => tidb_codec::encode_key(key).map_or(true, |handle| seen.insert(handle)),
            Self::UniqueIndex => true,
        }
    }
}

/// The ranges that read exactly `keys`.
pub(crate) fn closed_point_ranges(keys: Vec<Vec<Datum>>) -> tidb_ranger::types::Ranges {
    keys.into_iter()
        .map(|values| tidb_ranger::types::Range {
            collators: tidb_ranger::types::Collators::from_elem(tidb_charset::Collation::Binary, values.len()),
            low_val: values.clone().into(),
            high_val: values.into(),
            low_exclude: false,
            high_exclude: false,
        })
        .collect()
}

/// What a pair's column is to the table.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PairColumn {
    /// The stored column at this offset.
    Stored(usize),
    /// `_tidb_rowid`, the handle of a table without another one.
    RowId,
    /// A name the ordinary planner reports; no key has it.
    Unknown,
}

/// One `column = constant` equality from a `WHERE`, Go's `nameValuePair`.
struct NameValuePair {
    column: PairColumn,
    value: Datum,
    /// Go `nameValuePair.con`: the EXECUTE parameter the value came from,
    /// which a cached plan reads again on every execution.
    marker: Option<usize>,
}

/// Go `getNameValuePairs`: flattens a `WHERE` that is a conjunction of
/// `column = constant` equalities into pairs. `Some(true)` is Go's
/// `isTableDual`: a constant overflows its column, so no row can match; the
/// pair stays only when the `WHERE` is that one equality. `None` is any other
/// shape, which includes a parenthesized conjunct or side
/// (`*ast.ParenthesesExpr`).
///
/// Each constant is converted when the walk reaches it, which is observable:
/// the conversion of an earlier pair reports its warnings even when a later
/// conjunct declines the point plan.
fn get_name_value_pairs(
    ctx: &tidb_sessionctx::StmtContext,
    target: &PointGetTable<'_>,
    pairs: &mut Vec<NameValuePair>,
    expr: &tidb_ast::Expr,
) -> Option<bool> {
    use tidb_ast::{BinaryOp, Expr};
    match expr {
        Expr::Binary(BinaryOp::LogicAnd, lhs, rhs) => {
            let is_table_dual =
                get_name_value_pairs(ctx, target, pairs, lhs)? || get_name_value_pairs(ctx, target, pairs, rhs)?;
            if is_table_dual {
                pairs.clear();
            }
            Some(is_table_dual)
        }
        Expr::Binary(BinaryOp::Eq, lhs, rhs) => {
            let (path, constant) = match (&**lhs, &**rhs) {
                (Expr::Column(path), other) | (other, Expr::Column(path)) => (path, other),
                _ => return None,
            };
            let (value, marker) = point_key_constant(constant).filter(|(value, _)| !value.is_null())?;
            let name = target.own_column(path)?;
            let Some(offset) = target.find_col(name) else {
                // "Partition table can't use `_tidb_rowid` to generate PointGet
                // Plan", not even with one partition named.
                let row_id = name.go_lower_eq(tidb_model::column::EXTRA_HANDLE_NAME);
                if row_id && target.table.partition().is_some() {
                    return None;
                }
                let (column, value) = if row_id && target.is_row_id(name) {
                    // Go reads the constant's integer field whatever its type,
                    // so `_tidb_rowid = '1'` looks for handle 0.
                    let handle = FieldType::new(tidb_datatype::FieldTypeCode::LongLong);
                    (PairColumn::RowId, crate::point_get_value::point_get_value(&handle, &value)?)
                } else {
                    (PairColumn::Unknown, value)
                };
                pairs.push(NameValuePair { column, value, marker });
                return Some(false);
            };
            let column = PairColumn::Stored(offset);
            match crate::point_get_value::name_value_pair_value(ctx, &target.columns[offset].1, &value) {
                NameValuePairValue::Key(value) => {
                    pairs.push(NameValuePair { column, value, marker });
                    Some(false)
                }
                NameValuePairValue::TableDual => {
                    pairs.push(NameValuePair { column, value, marker });
                    Some(true)
                }
                NameValuePairValue::Decline => None,
            }
        }
        _ => None,
    }
}

/// Go `findPKHandle`: the pair that names the integer handle.
fn find_pk_handle<'p>(target: &PointGetTable<'_>, pairs: &'p [NameValuePair]) -> Option<&'p NameValuePair> {
    find_in_pairs(target.table.pk_handle_offset().map_or(PairColumn::RowId, PairColumn::Stored), pairs)
}

/// Go `findInPairs`.
fn find_in_pairs(column: PairColumn, pairs: &[NameValuePair]) -> Option<&NameValuePair> {
    pairs.iter().find(|pair| pair.column == column)
}

/// Go `getIndexValues`: the pairs of `index`'s columns, when the pairs name
/// exactly them. An entry found by a prefix does not prove that the row
/// matches, so an index over one is not read.
fn get_index_values<'p>(index: &tidb_model::IndexInfo, pairs: &'p [NameValuePair]) -> Option<Vec<&'p NameValuePair>> {
    if index.columns.len() != pairs.len() || index.has_prefix_index() {
        return None;
    }
    index
        .columns
        .iter_deref()
        .map(|column| find_in_pairs(PairColumn::Stored(usize::try_from(column.read().offset).ok()?), pairs))
        .collect()
}

/// Go `tryPointGetPlan`: a single-table statement with no `HAVING` and no
/// `ORDER BY`, whose `WHERE` is a conjunction of equalities that pins either
/// the handle or every column of a unique index, reads one row directly.
/// `LIMIT` is allowed only when it cannot remove the row. `check` is Go's: the
/// statement reads the latest rows, whose indexes the latest schema describes.
fn try_point_get_plan(
    select: &tidb_ast::SelectStmt,
    target: &PointGetTable<'_>,
    output: &[PointOutputColumn],
    ctx: &tidb_sessionctx::StmtContext,
    plan_ids: &PlanIdAllocator,
    check: bool,
) -> Option<PhysicalPlan> {
    if select.having.is_some() || !select.order_by.is_empty() {
        return None;
    }
    if let Some(limit) = &select.limit {
        // A bound that is no such integer is refused by the ordinary plan.
        let count = get_uint_from_node(&limit.count);
        let offset = limit.offset.as_ref().map_or(Some(0), get_uint_from_node);
        if count.is_none_or(|count| count == 0) || offset != Some(0) {
            return None;
        }
    }
    let mut pairs = Vec::new();
    let is_table_dual = get_name_value_pairs(ctx, target, &mut pairs, select.where_clause.as_ref()?)?;
    let Some(handle) = find_pk_handle(target, &pairs) else {
        return check_tbl_index_for_point_plan(select, target, output, ctx, plan_ids, &pairs, is_table_dual, check);
    };
    // Another conjunct beside the handle needs the ordinary planner's filter.
    if pairs.len() != 1 || !target.index_is_available_by_hints(select, None) {
        return None;
    }
    Some(if is_table_dual {
        new_table_dual(target, output, plan_ids)
    } else {
        new_point_get_plan(target, output, plan_ids, None, &[handle])
    })
}

/// Go `checkTblIndexForPointPlan`: the first unique index whose columns the
/// pairs pin. A constant that overflows its column needs no index of its own:
/// any one the statement may use leads to the `TableDual`.
#[allow(clippy::too_many_arguments)]
fn check_tbl_index_for_point_plan(
    select: &tidb_ast::SelectStmt,
    target: &PointGetTable<'_>,
    output: &[PointOutputColumn],
    ctx: &tidb_sessionctx::StmtContext,
    plan_ids: &PlanIdAllocator,
    pairs: &[NameValuePair],
    is_table_dual: bool,
    check: bool,
) -> Option<PhysicalPlan> {
    let info = target.table.read_meta();
    let mut latest_indexes = LatestPublicIndexes::of_statement(ctx, info.id, check);
    // A global index is left alone while its table's partitions change.
    let repartitioning = info.get_partition_info().is_some_and(|partition| {
        let partition = partition.read();
        !partition.adding_definitions.is_empty()
            || !partition.new_partition_ids.is_empty()
            || !partition.dropping_definitions.is_empty()
    });
    for index in info.indices.iter_deref() {
        let index = index.read();
        if !target.unique_index_is_available(select, ctx, &index) || (index.global && repartitioning) {
            continue;
        }
        if is_table_dual {
            if latest_indexes.admits(index.id) {
                return Some(new_table_dual(target, output, plan_ids));
            }
            continue;
        }
        let Some(key) = get_index_values(&index, pairs) else {
            continue;
        };
        if latest_indexes.admits(index.id) {
            return Some(new_point_get_plan(target, output, plan_ids, target.plan_index_id(&index), &key));
        }
    }
    None
}

/// Go `newPointGetPlan` and the key its callers give it.
fn new_point_get_plan(
    target: &PointGetTable<'_>,
    output: &[PointOutputColumn],
    plan_ids: &PlanIdAllocator,
    index_id: Option<i64>,
    key: &[&NameValuePair],
) -> PhysicalPlan {
    let mut base = BasePhysicalPlan::new(plan_ids, "Point_Get", 0);
    base.base.set_stats(Some(StatsInfo::new(1.0, [])));
    target.set_output(&mut base, output);
    let values = key.iter().map(|pair| pair.value.clone()).collect::<Vec<_>>();
    let range_rebuild = key
        .iter()
        .any(|pair| pair.marker.is_some())
        .then(|| {
            let field_types = key
                .iter()
                .map(|pair| match pair.column {
                    PairColumn::Stored(offset) => target.columns[offset].1.clone(),
                    PairColumn::RowId | PairColumn::Unknown => FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
                })
                .collect();
            // Go `HandleConstant` / `IndexConstants`.
            let constants = key
                .iter()
                .map(|pair| PointKeyConstant { marker: pair.marker, value: pair.value.clone() })
                .collect();
            constants_rebuild(vec![constants], field_types, PointKeyKind::Single)
        })
        .flatten();
    PhysicalPlan::PointGet(PlanBox::new(PointGetPlan {
        masking_exprs: None,
        base,
        table_id: target.table.table_id(),
        tbl_info: Some(target.table.meta()),
        // Go `PointGetPlan.PartitionNames`: the key's partition is picked
        // at execution; a global index applies the names to the partition
        // its entry records.
        partition: target.table.partition().is_some().then(|| PointGetPartition {
            names: target.table_ref.partitions.clone(),
            partition_idx: None,
        }),
        index_id,
        access_cols: None,
        ranges: closed_point_ranges(vec![values]),
        range_rebuild,
        lock: false,
        select_lock: None,
        exec_memo: Default::default(),
    }))
}

/// The `PhysicalTableDual` of a predicate no stored row can equal: the answer
/// is empty and no read runs. Go inits the `PointGetPlan` that carries
/// `IsTableDual` first, so the dual takes the second plan id.
fn new_table_dual(target: &PointGetTable<'_>, output: &[PointOutputColumn], plan_ids: &PlanIdAllocator) -> PhysicalPlan {
    plan_ids.alloc();
    let mut base = BasePhysicalPlan::new(plan_ids, "TableDual", 0);
    base.base.set_stats(Some(StatsInfo::new(0.0, [])));
    target.set_output(&mut base, output);
    PhysicalPlan::TableDual(PlanBox::new(PhysicalTableDual::new(base, 0)))
}

/// The indexes `checkTblIndexForPointPlan` may use: a locking read, and any
/// read at READ COMMITTED, sees rows the transaction's own schema may not
/// describe, so its index must still be public in the latest schema.
pub struct LatestPublicIndexes<'a> {
    /// The statement to ask for the latest schema, while the check applies
    /// and no index was asked about yet.
    unread: Option<&'a tidb_sessionctx::StmtContext>,
    table_id: i64,
    /// `None`: every index of the statement's schema may be used.
    latest: Option<std::collections::BTreeMap<i64, tidb_model::GoShared<tidb_model::IndexInfo>>>,
}

impl<'a> LatestPublicIndexes<'a> {
    /// Go's `check`: a for-update read or READ COMMITTED, on a connection.
    fn of_statement(ctx: &'a tidb_sessionctx::StmtContext, table_id: i64, for_update_read: bool) -> Self {
        let check = (for_update_read || !ctx.index_lookup_push_down_session().repeatable_read)
            && tidb_exprctx::Columns::connection_id(ctx).is_some_and(|id| id > 0);
        Self { unread: check.then_some(ctx), table_id, latest: None }
    }

    fn admits(&mut self, index_id: i64) -> bool {
        if let Some(ctx) = self.unread.take() {
            let schema = crate::stmt_ctx::PlannerStmtCtx::latest_index_schema(ctx);
            // Go gives the point plan up when it has no domain to ask.
            self.latest = tidb_planner_util_domainmisc::get_latest_index_info(schema.as_deref(), self.table_id, 0)
                .map_or_else(|_| Some(Default::default()), |(indexes, _)| indexes);
        }
        self.latest
            .as_ref()
            .is_none_or(|latest| latest.get(&index_id).is_some_and(|index| index.read().is_public()))
    }
}

/// Go `getUintFromNode`: the value of a `LIMIT` bound, a non-negative integer
/// literal or parameter. `None` is Go's `isExpectedType == false`.
#[must_use]
pub fn get_uint_from_node(expr: &tidb_ast::Expr) -> Option<u64> {
    match expr {
        tidb_ast::Expr::Int(digits) => digits.parse().ok(),
        tidb_ast::Expr::ParamMarker { state, .. } => state.read(|state| {
            // Go: `if !v.InExecute { return 0, false, true }`.
            if !state.in_execute {
                return Some(0);
            }
            match state.value.as_ref().and_then(|value| value.downcast_ref::<Datum>()) {
                Some(Datum::Int(value)) => u64::try_from(*value).ok(),
                Some(Datum::UInt(value)) => Some(*value),
                _ => None,
            }
        }),
        _ => None,
    }
}

/// Go `isCTE(tblW)` for a write statement's table ref: `buildDataSource`
/// resolves an unqualified name to a CTE of the statement's `WITH` before any
/// table of that name.
pub fn is_cte(with: Option<&tidb_ast::WithClause>, table: &tidb_ast::TableRef) -> bool {
    let [name] = table.name.as_slice() else {
        return false;
    };
    with.is_some_and(|with| with.ctes.iter().any(|cte| cte.name.go_lower_eq(name)))
}

/// Go `plannercore.PointPlanVal`: the point plan a multi-statement query's
/// prefetch built for one statement (`None`: it has none), which that
/// statement's planning takes instead of trying `TryFastPlan` again.
pub struct PointPlanVal {
    /// The statement the plan was tried for.
    pub kind: PointPlanKind,
    /// Go's `TryFastPlan` result.
    pub plan: Option<tidb_planner_core_operator_physicalop::PhysicalPlan>,
    /// The plan ids the plan took; a DML statement allocates its root after
    /// them.
    pub plan_ids: i32,
}

/// Which planning step a [`PointPlanVal`] answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PointPlanKind {
    /// A SELECT: the query's `TryFastPlan`.
    Select,
    /// A single-table UPDATE or DELETE: its point read.
    Dml,
    /// A statement `TryFastPlan` answers nothing for.
    Other,
}

/// The [`PointPlanVal`] the statement context carries for `kind`, if any.
#[must_use]
pub fn handed_point_plan(ctx: &tidb_sessionctx::StmtContext, kind: PointPlanKind) -> Option<&PointPlanVal> {
    ctx.point_plan_val()
        .and_then(|value| value.downcast_ref::<PointPlanVal>())
        .filter(|value| value.kind == kind)
}

/// Go `getHashOrKeyPartitionColumnName`: the single column a HASH (whose
/// expression is a bare column) or KEY (on one column) partitioning names;
/// `None` for any other table.
#[must_use]
pub fn get_hash_or_key_partition_column_name(table: &tidb_model::TableInfo) -> Option<String> {
    let pi = table.partition.as_ref()?.read();
    if pi.partition_type == tidb_ast::PartitionType::KEY {
        // "used to judge whether the key partition contains only one field"
        return pi.columns.with_visible(|columns| match columns {
            [column] => Some(column.original().to_owned()),
            _ => None,
        });
    }
    if pi.partition_type != tidb_ast::PartitionType::HASH {
        return None;
    }
    match tidb_model::generated_expr::parse_expression(&pi.expr).ok()? {
        tidb_ast::Expr::Column(name) => name.last().map(ToString::to_string),
        _ => None,
    }
}

/// Go `convertToPointGet`'s partition guard (`find_best_task.go`): on a
/// partitioned table several ranges become a batch point get only under
/// static pruning ("partition table with dynamic prune not support
/// batchPointGet") and a HASH/KEY partitioning on one column (what
/// `BatchPointGetExec`'s `getPhysID` can route).
#[must_use]
pub fn partitioned_batch_point_get_allowed(
    table: &tidb_model::TableInfo,
    ranges: usize,
    dynamic_prune: bool,
) -> bool {
    table.partition.is_none()
        || ranges <= 1
        || (!dynamic_prune && get_hash_or_key_partition_column_name(table).is_some())
}

#[cfg(test)]
mod limit_bound_tests {
    use super::get_uint_from_node;
    use tidb_ast::Expr;
    use tidb_datatype::Datum;

    #[test]
    fn accepts_execute_time_integer_parameter() {
        let marker = Expr::ParamMarker {
            offset: 0,
            order: 0,
            state: tidb_ast::ParamSlot::bound(tidb_ast::ParamValue::new(Datum::Int(7))),
            projection_offset: 0,
        };
        assert_eq!(get_uint_from_node(&marker), Some(7));
    }

    #[test]
    fn refuses_a_null_or_negative_parameter() {
        let null = Expr::ParamMarker {
            offset: 0,
            order: 0,
            state: tidb_ast::ParamSlot::bound(tidb_ast::ParamValue::new(Datum::Null)),
            projection_offset: 0,
        };
        assert_eq!(get_uint_from_node(&null), None);
        let negative = Expr::ParamMarker {
            offset: 0,
            order: 0,
            state: tidb_ast::ParamSlot::bound(tidb_ast::ParamValue::new(Datum::Int(-1))),
            projection_offset: 0,
        };
        assert_eq!(get_uint_from_node(&negative), None);
    }
}

#[cfg(test)]
mod batch_keys_tests {
    use tidb_datatype::{Datum, StringDatum};

    use super::{BatchKeys, PointKeyKind};

    fn admitted(kind: PointKeyKind, keys: &[Datum]) -> Vec<bool> {
        let mut batch_keys = BatchKeys::new(kind, keys.len());
        keys.iter().map(|key| batch_keys.admits(std::slice::from_ref(key))).collect()
    }

    /// Go `PrunePartitionsAndValues`: a handle is read once, strings name one
    /// when their collation finds them equal, and a NULL names none.
    #[test]
    fn a_batch_reads_a_repeated_handle_once() {
        let text = |text: &str| Datum::String(StringDatum::new(text.as_bytes().to_vec(), tidb_charset::Collation::Utf8Mb4GeneralCi));
        assert_eq!(admitted(PointKeyKind::IntHandle, &[Datum::Int(1), Datum::Int(2), Datum::Int(1)]), [true, true, false]);
        assert_eq!(
            admitted(PointKeyKind::CommonHandle, &[text("a"), text("A "), Datum::Null, text("b")]),
            [true, false, false, true]
        );
        assert_eq!(admitted(PointKeyKind::UniqueIndex, &[text("a"), text("a"), Datum::Null]), [true, true, false]);
    }
}
