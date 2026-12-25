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

use tidb_ast::{JoinNode, SelectField};
use tidb_datatype::{Datum, FieldType};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use crate::expression_rewriter::leave::rewrite_expr_resolved;
use tidb_expr::column_resolver::ColumnResolver;
use tidb_expr::schema::Schema;
use tidb_infoschema::{split_table_path, SessionExtendedInfoSchema, TableEntry};
use crate::plan_builder::field_name::default_field_display_name;

use crate::from_scope::{single_table_scope, FromScope, ScopeResolver};
use crate::point_get_key::point_get_value;
use tidb_driver_error::DriverError;
use tidb_table::tables::{TableCommon, TableHandle};
use tidb_hack::GoCaseCompare;

/// The output of a fast point-get plan: which table columns it returns and
/// under what names.
#[derive(Clone, Debug)]
pub struct FastPointOutput {
    /// The returned columns' offsets in the table.
    pub offsets: Vec<usize>,
    /// The returned columns' names and types.
    pub columns: Vec<(String, FieldType)>,
    /// The table's visible name (its alias when it has one): every output
    /// column's `TableAsName`.
    pub table_alias: String,
}

/// Go `buildSchemaFromFields`' output names: each column names the
/// database, the visible table (its alias when it has one), the stored table
/// and column, and its own output name.
#[must_use]
pub fn fast_point_output_names(
    table: &TableCommon,
    output: &FastPointOutput,
    database: &str,
    table_name: &str,
) -> Vec<tidb_datatype::FieldName> {
    output
        .offsets
        .iter()
        .zip(&output.columns)
        .map(|(&offset, (name, _))| tidb_datatype::FieldName {
            names: tidb_datatype::FieldNameMetadata {
                database: tidb_datatype::IdentifierMetadata::new(database),
                table: tidb_datatype::IdentifierMetadata::new(&output.table_alias),
                original_table: tidb_datatype::IdentifierMetadata::new(table_name),
                column: tidb_datatype::IdentifierMetadata::new(name),
                original_column: table.columns().get(offset).map_or_else(
                    tidb_datatype::IdentifierMetadata::default,
                    |column| tidb_datatype::IdentifierMetadata::new(column.read().name.original()),
                ),
            },
            hidden: false,
            not_explicit_usable: false,
            redundant: false,
        })
        .collect()
}

/// Go `ast.TiDBRowChecksum`.
const TIDB_ROW_CHECKSUM: &str = "tidb_row_checksum";

/// The [`FastPointOutput::offsets`] entry of the checksum column: it is no
/// stored column's offset, so every reader that requires one declines it.
const ROW_CHECKSUM_OUTPUT_OFFSET: usize = usize::MAX;

/// Go `tryExtractRowChecksumColumn`'s type: `TypeString` in the default
/// charset and collation for that type, `MaxBlobWidth` wide, no decimals.
fn row_checksum_field_type() -> FieldType {
    FieldType::new(tidb_datatype::FieldTypeCode::String)
        .with_charset_name(tidb_mysql::charset::DefaultCharset)
        .with_collation_name(tidb_mysql::charset::DefaultCollationName)
        .with_flen(tidb_mysql::consts::MaxBlobWidth as i64)
        .with_decimal(0)
}

/// Go `planner.optimize` calls `TryFastPlan` before constructing the ordinary
/// logical plan. Keep that ordering for a complete point-read SELECT: only a
/// source-column projection whose whole predicate is owned by the point key is
/// returned here. Every residual operator or unsupported table shape declines
/// to the ordinary planner below.
pub fn fast_point_schema(table: &TableCommon, output: &FastPointOutput) -> Schema {
    let columns = output
        .offsets
        .iter()
        .zip(&output.columns)
        .enumerate()
        .map(|(position, (offset, (name, field_type)))| {
            // Go `tryExtractRowChecksumColumn`: ID and UniqueID are both
            // `ExtraRowChecksumID`, and OrigName is the lowercase call text.
            if *offset == ROW_CHECKSUM_OUTPUT_OFFSET {
                let id = tidb_model::column::EXTRA_ROW_CHECKSUM_ID;
                let mut column = Column::new(id, field_type.clone());
                column.id = id;
                column.index = position as i64;
                column.orig_name = tidb_ast::format_name!("{TIDB_ROW_CHECKSUM}()");
                return column;
            }
            let id = table
                .columns()
                .get(*offset)
                .map_or(tidb_model::column::EXTRA_HANDLE_ID, |column| column.read().id);
            let mut column = Column::new(id, field_type.clone());
            column.id = id;
            column.index = position as i64;
            column.orig_name = tidb_ast::Name::new(name);
            column
        })
        .collect();
    Schema::new(columns)
}

fn closed_point_ranges(keys: &[Vec<Datum>]) -> tidb_ranger::types::Ranges {
    keys.iter()
        .map(|values| tidb_ranger::types::Range {
            low_val: values.clone().into(),
            high_val: values.clone().into(),
            collators: tidb_ranger::types::Collators::from_elem(tidb_charset::Collation::Binary, values.len()),
            low_exclude: false,
            high_exclude: false,
        })
        .collect()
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
) -> Result<Option<tidb_planner_core_operator_physicalop::PhysicalPlan>, DriverError> {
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
) -> Result<Option<tidb_planner_core_operator_physicalop::PhysicalPlan>, DriverError> {
    // Go `TryFastPlan` (ff28966df4): "Fast plans return before the normal
    // planner's table-mode check. A table that is not in Normal mode must
    // remain inaccessible on these paths too."
    if ctx.protected_table_mode().is_some() {
        return Ok(None);
    }
    let plan = try_fast_point_physical_plan_with_allocator_mode(
        select,
        catalog,
        current_db,
        ctx,
        &tidb_planner_core_base::PlanIdAllocator::new(),
        false,
        check,
    )?;
    // Go `TryFastPlan`'s deferred check on a SELECT: a session
    // `sql_select_limit` discards the fast plan so the ordinary planner can
    // apply the limit.
    if plan.is_some() && ctx.select_limit() != u64::MAX {
        ctx.append_warning_parts(
            1105,
            "sql_select_limit is set, so point get plan is not activated",
        );
        return Ok(None);
    }
    Ok(plan)
}

/// Go's `tryUpdatePointPlan` / `tryDeletePointPlan` retain the complete table
/// row and its handle on the PointGet child instead of applying a SELECT-list
/// projection. `check` is their `checkFastPlanPrivilege(ctx, dbName,
/// tbl.Name.L, mysql.SelectPriv, mysql.UpdatePriv / DeletePriv)` over the
/// point plan's lowercase `(database, table)`; a denial leaves no fast plan.
pub fn try_fast_dml_point_physical_plan_with_allocator(
    select: &tidb_ast::SelectStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &tidb_sessionctx::StmtContext,
    plan_ids: &tidb_planner_core_base::PlanIdAllocator,
    check: &dyn Fn(&str, &str) -> bool,
) -> Result<Option<tidb_planner_core_operator_physicalop::PhysicalPlan>, DriverError> {
    try_fast_point_physical_plan_with_allocator_mode(
        select, catalog, current_db, ctx, plan_ids, true, check,
    )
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

fn try_fast_point_physical_plan_with_allocator_mode(
    select: &tidb_ast::SelectStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &tidb_sessionctx::StmtContext,
    plan_ids: &tidb_planner_core_base::PlanIdAllocator,
    dml_source: bool,
    check: &dyn Fn(&str, &str) -> bool,
) -> Result<Option<tidb_planner_core_operator_physicalop::PhysicalPlan>, DriverError> {
    // Go `TryFastPlan`: "Resolve the hint through the normal builder so it can
    // report inapplicability."
    if tidb_hint::contain_table_hint(&select.hints, "skip_scan") {
        tidb_variable::relevant_opt::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_ENABLE_SKIP_SCAN);
        if crate::optimizer::OptimizeContext::optimizer_cost_env(ctx).session.enable_skip_scan {
            return Ok(None);
        }
    }
    let Some(of_warnings) = fast_point_lock_of_warnings(select, current_db) else {
        return Ok(None);
    };
    let plan =
        build_fast_point_physical_plan(select, catalog, current_db, ctx, plan_ids, dml_source)?;
    // Go `checkFastPlanPrivilege` right after the point plan is built; a
    // point plan always reads the statement's one table.
    let plan = plan.filter(|_| {
        sole_table_ref(&select.from)
            .and_then(|table_ref| split_table_path(&table_ref.name, current_db).ok())
            .is_some_and(|(database, table)| {
                check(&tidb_hack::go_to_lower(database), &tidb_hack::go_to_lower(table))
            })
    });
    let mut plan = plan;
    // Go `maybeApplyPointGetMasking` (and `tryPointGetPlan`'s twin): only a
    // real SELECT masks its point read, never the synthetic SELECT of an
    // UPDATE / DELETE fast path. Fail-closed: when masking cannot be applied,
    // the fast path is not used and the normal planner builds the statement.
    if !dml_source {
        if let Some(point) = plan.as_mut() {
            if apply_point_get_masking(point, select, catalog, current_db, ctx).is_err() {
                return Ok(None);
            }
        }
    }
    if plan.is_some() {
        for warning in &of_warnings {
            ctx.append_warning_parts(1105, warning);
        }
    }
    Ok(plan)
}

/// Go `maybeApplyPointGetMasking`: builds and assigns the masking
/// expressions of a point plan's output columns.
fn apply_point_get_masking(
    plan: &mut tidb_planner_core_operator_physicalop::PhysicalPlan,
    select: &tidb_ast::SelectStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &tidb_sessionctx::StmtContext,
) -> Result<(), ()> {
    let Some((database, name)) = sole_table_ref(&select.from)
        .and_then(|table_ref| split_table_path(&table_ref.name, current_db).ok())
    else {
        return Ok(());
    };
    let Some(TableEntry::Kv(table)) = catalog.get_in(database, name) else {
        return Ok(());
    };
    let tbl = table.meta();
    let (schema, names) = (
        plan.base().base.schema().cloned().unwrap_or_default(),
        plan.base().base.output_names().to_vec(),
    );
    let masking_exprs = build_masking_exprs_for_point_get(ctx, catalog, &schema, &names, &tbl)?;
    match plan {
        tidb_planner_core_operator_physicalop::PhysicalPlan::PointGet(point) => point.masking_exprs = masking_exprs,
        tidb_planner_core_operator_physicalop::PhysicalPlan::BatchPointGet(batch) => batch.masking_exprs = masking_exprs,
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

fn build_fast_point_physical_plan(
    select: &tidb_ast::SelectStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &tidb_sessionctx::StmtContext,
    plan_ids: &tidb_planner_core_base::PlanIdAllocator,
    dml_source: bool,
) -> Result<Option<tidb_planner_core_operator_physicalop::PhysicalPlan>, DriverError> {
    if ctx.stable_result_mode()
        || ctx
            .optimizer_fix_control()
            .get_bool_with_default(tidb_fixcontrol::FIX_52592, false)
        || select.into_outfile.is_some()
        // Go `TryFastPlan`: SQL_CALC_FOUND_ROWS must reach PlanBuilder to
        // build the count branch (`shouldCalcFoundRows`).
        || (select.calc_found_rows && !ctx.ignore_calc_found_rows())
        // Go `tryPointGetPlan` accepts a locking read and `getLockWaitTime`
        // sets `Lock` only when `PessimisticLockEligible` (autocommit off, or
        // a transaction open): an autocommit `FOR UPDATE` is a plain
        // `Point_Get` with no `SelectLock` above it, and inside a transaction
        // the point plan itself carries `lock`. Shared locks and `SKIP
        // LOCKED` keep the ordinary plan.
        || select.lock.as_ref().is_some_and(|lock| {
            lock.kind != tidb_ast::LockKind::Update
                || lock.wait == tidb_ast::LockWait::SkipLocked
        })
    {
        return Ok(None);
    }
    // Go `getLockWaitTime`: the lock a locking SELECT takes inside a
    // transaction. A write's point plan locks its rows through the statement.
    let select_lock = (!dml_source
        && (ctx.pessimistic_transaction() || ctx.optimistic_transaction()))
    .then_some(select.lock.as_ref())
    .flatten()
    .map(|lock| match lock.wait {
        tidb_ast::LockWait::NoWait => (tidb_planner_core_operator_logicalop::SelectLockType::ForUpdateNoWait, 0),
        tidb_ast::LockWait::Wait(seconds) => {
            (tidb_planner_core_operator_logicalop::SelectLockType::ForUpdateWaitN, seconds)
        }
        _ => (tidb_planner_core_operator_logicalop::SelectLockType::ForUpdate, 0),
    });
    // The PARTITION clause is decided below, against the table and pin.
    let Some(table_ref) = sole_table_ref(&select.from) else {
        return Ok(None);
    };
    if table_ref.as_of.is_some() || table_ref.sample.is_some() {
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
    // A PARTITION clause survives only on a partitioned table's global-index
    // pin below (Go `PointGetPlan.PartitionNames`); the ordinary planner
    // answers every other shape, including the clause on a plain table.
    if !table_ref.partitions.is_empty() && table.partition().is_none() {
        return Ok(None);
    }
    let columns = entry.shared_column_list();
    let visible = table_ref.alias.as_deref().unwrap_or(name);
    // Go master `tryPointGetPlan` declines a table `CheckMViewReadable`
    // refuses, and an UPDATE / DELETE target `CheckMViewUpdatable` refuses;
    // `checkLockClauseTables` refuses a locking read of one in `Preprocess`,
    // before it. The ordinary planner answers each.
    {
        let info = table.meta();
        let info = info.read();
        if crate::util::check_mview_readable(&crate::util::MViewSessionVars::of(ctx), &info, visible).is_err()
            || ((dml_source || select.lock.is_some())
                && crate::util::check_mview_updatable(&crate::util::MViewSessionVars::of(ctx), &info, visible, "SELECT").is_err())
        {
            return Ok(None);
        }
    }
    // Go `tryPointGetPlan` ("Do not handle generated columns. Only handle
    // tables that all columns are public.") and `tryWhereIn2BatchPointGet`
    // decline a table with any generated or non-public column -- an
    // expression index's hidden column included; the ordinary planner builds
    // its point read.
    if table.read_meta().columns.iter_deref().any(|column| {
        let column = column.read();
        column.is_generated() || column.state != tidb_model::SchemaState::PUBLIC
    }) {
        return Ok(None);
    }
    let mut scope = single_table_scope(
        visible,
        table_ref.alias.is_none().then(|| database.to_owned()),
        columns,
    );
    scope.zone = ctx.session_zone();
    // The scope owns the one column list; the point checks read it there.
    let scope = scope;
    let columns = &scope.tables[0].columns;
    let output = if dml_source {
        fast_dml_point_output(table)
    } else {
        let Some(output) = fast_point_output(select, &scope, table) else {
            return Ok(None);
        };
        output
    };
    let schema = fast_point_schema(table, &output);
    // Go `buildSchemaFromFields`' names, which the point plan carries as its
    // `OutputNames` (the result set's field origins).
    let names = fast_point_output_names(table, &output, database, table.read_meta().name.original());

    let mut batch = try_where_in_2_batch_point_get(select, table, columns, &scope.zone, Some(ctx))?;
    if batch.as_ref().is_some_and(|batch| !batch.ignores_hints()) {
        batch = batch.filter(|batch| {
            let index_name = match batch.index.as_ref() {
                Some((index_id, _)) => match table
                    .plan_indexes()
                    .find(|index| index.read().id == *index_id)
                    .map(|index| index.read().name.original().to_owned())
                {
                    Some(name) => Some(name),
                    None => return false,
                },
                None => None,
            };
            crate::access_path::index_is_available_by_hints(
                database,
                visible,
                index_name.as_deref(),
                &select.hints,
                &table_ref.hints,
            )
        });
    }
    if let Some(mut batch) = batch {
        // Go `tryWhereIn2BatchPointGet`: "Skip the optimization with
        // partition selection", global index or not.
        if !table_ref.partitions.is_empty() {
            return Ok(None);
        }
        // Go `newBatchPointGetPlan` keeps a partitioned table's global unique
        // index: each entry records its row's partition.
        let global_index = batch
            .index
            .as_ref()
            .and_then(|(id, _)| table.plan_indexes().find(|index| index.read().id == *id))
            .is_some_and(|index| index.read().global);
        let partition_ids = if global_index {
            None
        } else if let Some(partition) = table.partition() {
            // The routed partitions follow this execution's keys; a cached
            // plan rebuilding parameter keys could not route them again.
            if batch.constants.is_some() {
                return Ok(None);
            }
            // Go newBatchPointGetPlan requires a bare partition column
            // (`PartitionExpr().Expr` is a `*expression.Column`), which the
            // COLUMNS and KEY forms do not carry.
            if !matches!(
                partition.kind,
                tidb_table::partition_routing::PartitionKind::Hash
                    | tidb_table::partition_routing::PartitionKind::Range { .. }
                    | tidb_table::partition_routing::PartitionKind::List { .. }
            ) || !matches!(partition.expr, Expression::Column(_))
            {
                return Ok(None);
            }
            // Go `PrunePartitionsAndValues`: an integer handle routes as the
            // handle column's value, a common handle or unique index by its
            // `IndexValues` placed at their columns (`getPartitionIdxs`).
            let routes = if batch.index.is_none() && !batch.common_handle {
                if table.pk_handle_offset().is_none() {
                    return Ok(None);
                }
                let handles = batch
                    .key_values
                    .iter()
                    .map(|values| match values.as_slice() {
                        [Datum::Int(value)] => Ok(TableHandle::Int(*value)),
                        [Datum::UInt(value)] => Ok(TableHandle::Int(*value as i64)),
                        _ => Err(DriverError::unsupported("invalid partition batch handle")),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                table
                    .handle_partition_routes(&handles, &scope.zone, ctx)
                    .map_err(tidb_driver_error::ExecError::from)?
            } else {
                let offsets = match &batch.index {
                    Some((index_id, _)) => {
                        let Some(index) = table.plan_indexes().find(|index| index.read().id == *index_id)
                        else {
                            return Ok(None);
                        };
                        index.column_offsets.clone()
                    }
                    None => table.common_handle_offsets().to_vec(),
                };
                batch
                    .key_values
                    .iter()
                    .map(|values| {
                        let mut row = vec![Datum::Null; table.columns().len()];
                        for (offset, value) in offsets.iter().zip(values) {
                            *row.get_mut(*offset)? = value.clone();
                        }
                        // Go `getPartitionIdxs` skips a key on any routing error.
                        table.row_partition_route(&row, ctx).ok().flatten()
                    })
                    .collect()
            };
            let mut ids = Vec::with_capacity(routes.len());
            let mut keys = Vec::with_capacity(routes.len());
            for (key, route) in batch.key_values.into_iter().zip(routes) {
                if let Some((_, id)) = route {
                    keys.push(key);
                    ids.push(id);
                }
            }
            batch.key_values = keys;
            Some(ids)
        } else {
            None
        };
        if batch.key_values.is_empty() {
            let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(plan_ids, "TableDual", 0);
            base.base
                .set_stats(Some(tidb_planner_property::stats_info::StatsInfo::new(0.0, [])));
            base.base.set_schema(Some(schema));
            base.base.set_output_names(names);
            return Ok(Some(tidb_planner_core_operator_physicalop::PhysicalPlan::TableDual(
                tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableDual::new(base, 0)),
            )));
        }
        let mut base =
            tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(plan_ids, "Batch_Point_Get", 0);
        base.base
            .set_stats(Some(tidb_planner_property::stats_info::StatsInfo::new(
                batch.plan_rows as f64,
                [],
            )));
        base.base.set_schema(Some(schema));
            base.base.set_output_names(names);
        let ranges = closed_point_ranges(&batch.key_values);
        return Ok(Some(tidb_planner_core_operator_physicalop::PhysicalPlan::BatchPointGet(
            tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::BatchPointGetPlan {
                masking_exprs: None,
                exec_memo: Default::default(),
                base,
                table_id: table.table_id(),
                index_id: batch.index.as_ref().map(|(id, _)| *id),
                access_cols: None,
                unsigned_handle: table.unsigned_pk_handle(),
                ranges,
                partition_ids,
                partition_names: Vec::new(),
                range_rebuild: batch
                    .constants
                    .map(tidb_planner_core_operator_physicalop::range_rebuild::PointRangeRebuild::Constants),
                keep_order: false,
                desc: false,
                lock: select_lock.is_some(),
                select_lock,
            }),
        )));
    }

    let mut table_dual = false;
    let mut latest_indexes = LatestPublicIndexes::of_statement(ctx, table.table_id(), dml_source || select.lock.is_some());
    let Some(point) = try_point_get(
        &PointPlanStmt::of_select(select),
        table,
        columns,
        &scope.zone,
        Some(ctx),
        &mut latest_indexes,
        &mut table_dual,
    )?
    else {
        if table_dual
            && overflow_plans_table_dual(
                select,
                table,
                columns,
                &scope.zone,
                database,
                visible,
                table_ref,
                &mut latest_indexes,
            )
        {
            // Go `tryPointGetPlan`'s `isTableDual` arm: the predicate can
            // equal no stored row, so the answer is empty and no read runs.
            let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(plan_ids, "TableDual", 0);
            base.base
                .set_stats(Some(tidb_planner_property::stats_info::StatsInfo::new(0.0, [])));
            base.base.set_schema(Some(schema));
            base.base.set_output_names(names);
            return Ok(Some(tidb_planner_core_operator_physicalop::PhysicalPlan::TableDual(
                tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PhysicalTableDual::new(base, 0)),
            )));
        }
        return Ok(None);
    };
    // Go `tryPointGetPlan` plans partitioned tables too. This fast path
    // keeps the global unique index, whose entry records the row's
    // partition, and an integer handle pin, which the executor routes by the
    // partition expression (`point_partition_id`); common-handle, local-index
    // and PARTITION-clause pins take the ordinary planner.
    let global_index = point
        .index_id
        .and_then(|index_id| table.plan_indexes().find(|index| index.read().id == index_id))
        .is_some_and(|index| index.read().global);
    let routed_int_handle = point.index_id.is_none()
        && table.common_handle_offsets().is_empty()
        && table_ref.partitions.is_empty();
    if table.partition().is_some() && !global_index && !routed_int_handle {
        return Ok(None);
    }
    let index_name = point.index_id.and_then(|index_id| {
        table
            .plan_indexes()
            .find(|index| index.read().id == index_id)
            .map(|index| index.read().name.original().to_owned())
    });
    if point.index_id.is_some() && index_name.is_none() {
        return Ok(None);
    }
    if !crate::access_path::index_is_available_by_hints(
        database,
        visible,
        index_name.as_deref(),
        &select.hints,
        &table_ref.hints,
    ) {
        return Ok(None);
    }
    let mut base = tidb_planner_core_operator_physicalop::BasePhysicalPlan::new(plan_ids, "Point_Get", 0);
    base.base
        .set_stats(Some(tidb_planner_property::stats_info::StatsInfo::new(1.0, [])));
    base.base.set_schema(Some(schema));
            base.base.set_output_names(names);
    // Go `PointGetPlan.HandleConstant` / `IndexConstants`.
    let constants = tidb_planner_core_operator_physicalop::range_rebuild::PointConstantsRebuild {
        rows: vec![point
            .key_markers
            .iter()
            .zip(&point.key_values)
            .map(
                |(marker, value)| tidb_planner_core_operator_physicalop::range_rebuild::PointKeyConstant {
                    marker: *marker,
                    value: value.clone(),
                },
            )
            .collect()],
        field_types: point.key_types.clone(),
        handle_batch: false,
    };
    let range_rebuild = constants
        .has_parameters()
        .then_some(tidb_planner_core_operator_physicalop::range_rebuild::PointRangeRebuild::Constants(constants));
    Ok(Some(tidb_planner_core_operator_physicalop::PhysicalPlan::PointGet(
        tidb_planner_core_operator_physicalop::PlanBox::new(tidb_planner_core_operator_physicalop::PointGetPlan {
            masking_exprs: None,
            base,
            table_id: table.table_id(),
            tbl_info: Some(table.meta()),
            // Go `PointGetPlan.PartitionNames`: a global index applies them
            // to the partition its entry records.
            partition: ((global_index && !table_ref.partitions.is_empty())
                || (routed_int_handle && table.partition().is_some()))
            .then(|| tidb_planner_core_operator_physicalop::PointGetPartition {
                names: table_ref.partitions.clone(),
                partition_idx: None,
            }),
            index_id: point.index_id,
            access_cols: None,
            ranges: closed_point_ranges(&[point.key_values]),
            range_rebuild,
            lock: select_lock.is_some(),
            select_lock,
            exec_memo: Default::default(),
        }),
    )))
}

/// Whether Go's `tryPointGetPlan` turns a `getNameValuePairs` walk that ended
/// on `isTableDual` (a constant overflowing its column) into a `TableDual`.
///
/// The walk keeps its pairs only when the `WHERE` is that one equality;
/// through an `AND` it returns no pairs at all. Go then plans the dual when
/// the single pair is the integer handle (`findPKHandle`, with
/// `len(pairs) == 1` and the hints admitting the handle), refuses outright
/// when the handle is pinned otherwise, and else hands the dual to the first
/// unique index `checkTblIndexForPointPlan` may use -- whatever its columns
/// -- declining when there is none. A declined statement is planned by the
/// ordinary planner.
#[allow(clippy::too_many_arguments)]
fn overflow_plans_table_dual(
    select: &tidb_ast::SelectStmt,
    table: &TableCommon,
    columns: &[(String, FieldType)],
    zone: &tidb_datatype::SessionTimeZone,
    database: &str,
    visible: &str,
    table_ref: &tidb_ast::TableRef,
    latest_indexes: &mut LatestPublicIndexes<'_>,
) -> bool {
    let index_available = |index_name: Option<&str>| {
        crate::access_path::index_is_available_by_hints(
            database,
            visible,
            index_name,
            &select.hints,
            &table_ref.hints,
        )
    };
    let mut where_clause = select.where_clause.as_ref();
    while let Some(tidb_ast::Expr::Paren(inner)) = where_clause {
        where_clause = Some(inner);
    }
    let mut pairs = Vec::new();
    let single_pair = where_clause.is_some_and(|expr| {
        matches!(expr, tidb_ast::Expr::Binary(tidb_ast::BinaryOp::Eq, _, _))
            && get_name_value_pairs(expr, &mut pairs, zone)
    });
    if let Some(handle_offset) = table.pk_handle_offset() {
        let handle_column = &columns[handle_offset].0;
        if single_pair && pairs[0].column.go_lower_eq(handle_column) {
            return index_available(None);
        }
    }
    (!table.common_handle_offsets().is_empty() && index_available(None))
        || table
            .point_get_indexes()
            .any(|index| {
                index.read().unique
                    && index_available(Some(index.read().name.original()))
                    && latest_indexes.admits(index.read().id)
            })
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

/// The output entry of `_tidb_rowid` (Go `NewExtraHandleColInfo`), which only
/// a table without another handle has; its offset follows the stored columns.
fn extra_handle_output(table: &TableCommon) -> Option<(usize, FieldType)> {
    (table.pk_handle_offset().is_none() && table.common_handle_offsets().is_empty()).then(|| {
        (
            table.columns().len(),
            FieldType::new(tidb_datatype::FieldTypeCode::LongLong)
                .with_flags(tidb_datatype::FieldTypeFlags::NOT_NULL),
        )
    })
}

fn fast_dml_point_output(table: &TableCommon) -> FastPointOutput {
    let mut offsets = (0..table.columns().len()).collect::<Vec<_>>();
    let mut columns = table
        .columns()
        .iter()
        .map(|column| {
            let column = column.read();
            (column.name.original().to_owned(), column.field_type.clone())
        })
        .collect::<Vec<_>>();
    if let Some((offset, field_type)) = extra_handle_output(table) {
        offsets.push(offset);
        columns.push((tidb_model::column::EXTRA_HANDLE_NAME.to_owned(), field_type));
    }
    FastPointOutput {
        offsets,
        columns,
        table_alias: table.name(),
    }
}

/// The part of a column name Go's point-get fast path reads:
/// `buildSchemaFromFields` / `getNameValuePairs` check only `Name.Table`
/// against the table and look the column up by `Name.Name`, never reading
/// `Name.Schema` -- so `SELECT nosuch.t.a FROM t WHERE id = 1` is a point get
/// that answers, where the ordinary planner would refuse the qualifier
/// (1054).
pub fn point_get_column_path(path: &[tidb_ast::Name]) -> &[tidb_ast::Name] {
    &path[path.len().saturating_sub(2)..]
}

/// The output a fast point-get of `select` returns, when its fields are
/// plain columns of the scope's table.
fn fast_point_output(
    select: &tidb_ast::SelectStmt,
    scope: &FromScope,
    table: &TableCommon,
) -> Option<FastPointOutput> {
    let resolver = ScopeResolver { scope };
    let fields = select.fields.fields();
    let width = fields.len()
        + fields
            .iter()
            .filter(|field| matches!(field, SelectField::Wildcard(_)))
            .count()
            * scope.width();
    let mut offsets = Vec::with_capacity(width);
    let mut columns = Vec::with_capacity(width);
    for (field_index, field) in fields.iter().enumerate() {
        match field {
            SelectField::Expr {
                expr: expr @ tidb_ast::Expr::Column(path),
                alias,
            } => {
                let path = point_get_column_path(path);
                // Go `findCol` answers `_tidb_rowid` before the stored columns.
                let row_id = path
                    .split_last()
                    .filter(|(name, _)| name.go_lower_eq(tidb_model::column::EXTRA_HANDLE_NAME))
                    .and_then(|(_, table_name)| {
                        table_name
                            .iter()
                            .all(|name| scope.tables[0].name.go_lower_eq(name))
                            .then(|| extra_handle_output(table))
                            .flatten()
                    });
                let (offset, field_type) = match row_id {
                    Some(row_id) => row_id,
                    None => resolver.resolve(path).map(|(offset, field_type, _)| (offset, field_type))?,
                };
                let name = alias.as_deref().map(str::to_owned).unwrap_or_else(|| {
                    default_field_display_name(&select.fields, field_index, expr)
                });
                offsets.push(offset);
                columns.push((name, field_type));
            }
            // Go `buildSchemaFromFields` asks `tryExtractRowChecksumColumn`
            // before requiring a column name: a bare zero-argument
            // `TIDB_ROW_CHECKSUM()` is the point get's checksum column.
            SelectField::Expr {
                expr: tidb_ast::Expr::Func { name, args, .. },
                alias,
            } if args.is_empty() && name.eq_ignore_ascii_case(TIDB_ROW_CHECKSUM) => {
                // `origName` is `FnName` plus "()", with the name as written.
                let written = select
                    .fields
                    .original_text(field_index)
                    .and_then(|text| text.split(|byte| *byte == b'(').next())
                    .map(|text| String::from_utf8_lossy(text.trim_ascii_end()).into_owned())
                    .unwrap_or_else(|| name.to_string());
                let name = alias.as_deref().map(str::to_owned).unwrap_or_else(|| format!("{written}()"));
                offsets.push(ROW_CHECKSUM_OUTPUT_OFFSET);
                columns.push((name, row_checksum_field_type()));
            }
            SelectField::Expr { .. } => return None,
            SelectField::Wildcard(qualifier) => {
                if qualifier.last().is_none() {
                    for (offset, name, field_type) in scope.star_columns() {
                        offsets.push(offset);
                        columns.push((name.clone(), field_type.clone()));
                    }
                    continue;
                }
                let table_name = qualifier.last()?;
                let mut matched = false;
                for table in scope
                    .tables
                    .iter()
                    .filter(|table| table.name.go_lower_eq(table_name))
                {
                    matched = true;
                    for (local_offset, (name, field_type)) in table.columns.iter().enumerate() {
                        offsets.push(table.offset + local_offset);
                        columns.push((name.clone(), field_type.clone()));
                    }
                }
                if !matched {
                    return None;
                }
            }
        }
    }
    Some(FastPointOutput {
        offsets,
        columns,
        table_alias: scope.tables.first()?.name.clone(),
    })
}

/// [`single_table_ref`] WITHOUT its fast-path refusal: the one table a `FROM`
/// names, whether or not the statement narrowed it with `PARTITION (...)`.
///
/// The refusal above is about which ACCESS PATHS may be chosen. Callers that
/// only want to know which table -- and which partitions of it -- the
/// statement reads want this one, so that a `PARTITION (p)` narrowing is
/// reported rather than silently read as "no single table".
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

/// Go `tryWhereIn2BatchPointGet`: a single-table `SELECT` whose whole `WHERE`
/// is `column IN (constants)` over the handle or a single-column unique index
/// reads those rows directly instead of scanning.
///
/// Go rejects the fast plan when `ORDER BY`, `GROUP BY`, `LIMIT`, `HAVING`,
/// `DISTINCT` or a window spec is present, when the `IN` is negated, and when
/// its list is empty. The handle path applies when the table's primary key IS
/// the handle and the column names it; otherwise a unique index whose only
/// column it is.
///
/// The row form, `(a, b) IN ((1, 2), (3, 4))`, is a composite-key
/// `Batch_Point_Get` when the tuples pin every column of a unique index or a
/// clustered common handle.
pub struct BatchPointLookup {
    index: Option<(i64, String)>,
    common_handle: bool,
    plan_rows: usize,
    key_values: Vec<Vec<Datum>>,
    /// Go `HandleParams` / `IndexValueParams`: every candidate key with the
    /// EXECUTE parameters it reads, present when any part is a parameter.
    constants: Option<tidb_planner_core_operator_physicalop::range_rebuild::PointConstantsRebuild>,
}

/// One IN-list item a batch point plan keys by. Go's `newBatchPointGetPlan`
/// accepts only a literal (`ValueExpr`) or a marker (`ParamMarkerExpr`),
/// whose parameter order a cached plan reads again.
fn batch_point_constant(
    item: &tidb_ast::Expr,
    zone: &tidb_datatype::SessionTimeZone,
) -> Option<(Datum, Option<usize>)> {
    let Ok(Expression::Constant(constant)) = rewrite_expr_resolved(
        item,
        &tidb_expr::column_resolver::ZonedNoResolver::new(zone.clone()),
    ) else {
        return None;
    };
    if constant.deferred_expr.is_some() {
        return None;
    }
    let marker = constant
        .param_marker
        .and_then(|marker| usize::try_from(marker.order).ok());
    // A marker's constant holds the value its parameter carried; evaluating
    // it would read the parameter again from a statement this has none of.
    let value = match marker {
        Some(_) => constant.value.clone(),
        None => constant.eval().ok()?,
    };
    Some((value, marker))
}

impl BatchPointLookup {
    fn handle(handles: Vec<TableHandle>, plan_rows: usize) -> Self {
        let key_values = handles
            .iter()
            .filter_map(|handle| match handle {
                TableHandle::Int(value) => Some(vec![Datum::Int(*value)]),
                TableHandle::Common(_) => None,
            })
            .collect();
        Self {
            index: None,
            common_handle: false,
            plan_rows,
            key_values,
            constants: None,
        }
    }

    fn common_handle(key_values: Vec<Vec<Datum>>, plan_rows: usize) -> Self {
        Self {
            index: None,
            common_handle: true,
            plan_rows,
            key_values,
            constants: None,
        }
    }

    /// Keeps the candidate keys a cached plan rebuilds, when any of them
    /// reads an EXECUTE parameter.
    fn with_constants(
        mut self,
        rows: Vec<Vec<tidb_planner_core_operator_physicalop::range_rebuild::PointKeyConstant>>,
        field_types: Vec<FieldType>,
        handle_batch: bool,
    ) -> Self {
        let rebuild = tidb_planner_core_operator_physicalop::range_rebuild::PointConstantsRebuild {
            rows,
            field_types,
            handle_batch,
        };
        self.constants = rebuild.has_parameters().then_some(rebuild);
        self
    }

    fn index(
        plan_rows: usize,
        table: &TableCommon,
        columns: &[(String, FieldType)],
        index: &tidb_table::tables::Index,
        key_values: Vec<Vec<Datum>>,
    ) -> Self {
        let index_columns = index
            .column_offsets
            .iter()
            .map(|offset| {
                columns.get(*offset).map_or_else(
                    || index_key_part_name(table, *offset),
                    |column| column.0.clone(),
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        Self {
            index: Some((index.read().id, format!("index:{}({index_columns})", index.read().name))),
            common_handle: false,
            plan_rows,
            key_values,
            constants: None,
        }
    }

    fn ignores_hints(&self) -> bool {
        self.index.is_none() && !self.common_handle
    }
}

/// Go `tryWhereIn2BatchPointGet`. `statement` is the statement whose type
/// context converts the list (see [`batch_key_value`]); `None` applies the
/// detached rule.
pub fn try_where_in_2_batch_point_get(
    select: &tidb_ast::SelectStmt,
    table: &TableCommon,
    columns: &[(String, FieldType)],
    zone: &tidb_datatype::SessionTimeZone,
    statement: Option<&dyn tidb_exprctx::Columns>,
) -> Result<Option<BatchPointLookup>, DriverError> {
    let stmt = PointPlanStmt::of_select(select);
    try_batch_point_get_stmt(&stmt, table, columns, zone, statement)
}

/// Go `newBatchPointGetPlan`'s `getPointGetValue` for one `IN` list element:
/// under the statement's type context while the fast plan is built, which
/// reports each element's conversion through the statement in list order
/// (`id IN ('a', 'b')` warns for `'a'` twice, then for `'b'` twice), or
/// silently by the detached rule for a caller outside planning.
fn batch_key_value(
    statement: Option<&dyn tidb_exprctx::Columns>,
    column: &FieldType,
    value: &Datum,
) -> Option<Datum> {
    match statement {
        Some(ctx) => crate::point_get_value::get_point_get_value(ctx, column, value),
        None => point_get_value(column, value),
    }
}

/// Go's `name != "" && name != tblAlias.L` test: a column qualified by another
/// name than the table's alias (or its name when it has none) declines the
/// fast plan, and the ordinary planner reports the unknown column (1054).
fn names_the_table(table_ref: Option<&tidb_ast::TableRef>, qualifier: Option<&str>) -> bool {
    let (Some(table_ref), Some(qualifier)) = (table_ref, qualifier) else {
        return true;
    };
    table_ref
        .alias
        .as_deref()
        .or_else(|| table_ref.name.last().map(|part| part.as_str()))
        .is_some_and(|visible| qualifier.go_lower_eq(visible))
}

/// The column `path` names, when it belongs to the statement's table.
fn own_column<'a>(
    table_ref: Option<&tidb_ast::TableRef>,
    path: &'a [tidb_ast::Name],
) -> Option<&'a tidb_ast::Name> {
    let (name, qualifiers) = path.split_last()?;
    names_the_table(table_ref, qualifiers.last().map(|part| part.as_str())).then_some(name)
}

/// Go `HasPrefixIndex()` of the clustered primary key: its handle holds only
/// the leading part of the value, so a value does not name a handle.
fn has_prefix_common_handle(table: &TableCommon) -> bool {
    table
        .common_handle_prefix_lengths()
        .iter()
        .any(|length| *length != tidb_datatype::UNSPECIFIED_LENGTH)
}

/// Go `tryWhereIn2BatchPointGet`: a batch point-get plan for `select` over
/// `table`, when its predicate is an IN over a unique key.
fn try_batch_point_get_stmt(
    select: &PointPlanStmt<'_>,
    table: &TableCommon,
    columns: &[(String, FieldType)],
    zone: &tidb_datatype::SessionTimeZone,
    statement: Option<&dyn tidb_exprctx::Columns>,
) -> Result<Option<BatchPointLookup>, DriverError> {
    if select.having.is_some()
        || !select.order_by.is_empty()
        || !select.group_by.is_empty()
        || select.limit.is_some()
        || select.distinct
    {
        return Ok(None);
    }
    let Some(where_clause) = select.where_clause else {
        return Ok(None);
    };
    // The WHERE must be exactly the IN, as Go requires a PatternInExpr.
    let tidb_ast::Expr::In { expr, list, not } = where_clause else {
        return Ok(None);
    };
    if *not || list.is_empty() {
        return Ok(None);
    }
    // The row form is Go's composite-key Batch_Point_Get. Each tuple value
    // is converted into the indexed column's domain before the key lookup;
    // any value that cannot round-trip exactly declines the fast path and
    // leaves the ordinary scan to preserve the written predicate's answer.
    if let tidb_ast::Expr::Row(left) = &**expr {
        let mut names = Vec::with_capacity(left.len());
        for column in left {
            let tidb_ast::Expr::Column(path) = column else {
                return Ok(None);
            };
            let Some(name) = own_column(select.table_ref, path) else {
                return Ok(None);
            };
            names.push(name);
        }
        // A clustered composite primary key is represented by the common
        // handle offsets, not by a Index. Its encoded datum key is the
        // record handle itself, so it can use the same direct lookup source as
        // a unique index without manufacturing a redundant index entry.
        let common_offsets = table.common_handle_offsets().to_vec();
        if common_offsets.len() == names.len() && !has_prefix_common_handle(table) {
            let mut positions = Vec::with_capacity(common_offsets.len());
            for offset in &common_offsets {
                let Some((column_name, _)) = columns.get(*offset) else {
                    positions.clear();
                    break;
                };
                let Some(position) = names.iter().position(|name| column_name.go_lower_eq(name))
                else {
                    positions.clear();
                    break;
                };
                positions.push(position);
            }
            if positions.len() == common_offsets.len() {
                let mut handles = Vec::with_capacity(list.len());
                let mut all_key_values = Vec::with_capacity(list.len());
                let mut constant_rows = Vec::with_capacity(list.len());
                for candidate in list {
                    let tidb_ast::Expr::Row(values) = candidate else {
                        return Ok(None);
                    };
                    if values.len() != left.len() {
                        return Ok(None);
                    }
                    let mut key_values = Vec::with_capacity(common_offsets.len());
                    let mut constant_row = Vec::with_capacity(common_offsets.len());
                    for (offset, position) in common_offsets.iter().zip(&positions) {
                        let Some((value, marker)) = batch_point_constant(&values[*position], zone)
                        else {
                            return Ok(None);
                        };
                        let Some(value) = batch_key_value(statement, &columns[*offset].1, &value)
                        else {
                            return Ok(None);
                        };
                        constant_row.push(tidb_planner_core_operator_physicalop::range_rebuild::PointKeyConstant {
                            marker,
                            value: value.clone(),
                        });
                        key_values.push(value);
                    }
                    constant_rows.push(constant_row);
                    let encoded =
                        tidb_codec::encode_key_in_timezone(zone, &key_values).map_err(|e| {
                            DriverError::from(tidb_util::misc::syntax_error(format!(
                                "common handle encode failed: {e:?}"
                            )))
                        })?;
                    let handle = tidb_kv::CommonHandle::new(encoded).map_err(|e| {
                        DriverError::from(tidb_util::misc::syntax_error(format!(
                            "common handle build failed: {e:?}"
                        )))
                    })?;
                    let handle = TableHandle::Common(handle.encoded().to_vec());
                    if !handles.contains(&handle) {
                        handles.push(handle);
                        all_key_values.push(key_values);
                    }
                }
                let key_types = common_offsets
                    .iter()
                    .map(|offset| columns[*offset].1.clone())
                    .collect();
                return Ok(Some(
                    BatchPointLookup::common_handle(all_key_values, list.len()).with_constants(
                        constant_rows,
                        key_types,
                        true,
                    ),
                ));
            }
        }
        for index in table.point_get_indexes().cloned().collect::<Vec<_>>() {
            if !index.read().unique || index.has_prefix() || index.column_offsets.len() != names.len() {
                continue;
            }
            let mut positions = Vec::with_capacity(index.column_offsets.len());
            for offset in &index.column_offsets {
                let Some((column_name, _)) = columns.get(*offset) else {
                    positions.clear();
                    break;
                };
                let Some(position) = names.iter().position(|name| column_name.go_lower_eq(name))
                else {
                    positions.clear();
                    break;
                };
                positions.push(position);
            }
            if positions.len() != index.column_offsets.len() {
                continue;
            }
            let mut index_values = Vec::with_capacity(list.len());
            let mut constant_rows = Vec::with_capacity(list.len());
            for candidate in list {
                let tidb_ast::Expr::Row(values) = candidate else {
                    return Ok(None);
                };
                if values.len() != left.len() {
                    return Ok(None);
                }
                let mut key_values = Vec::with_capacity(index.column_offsets.len());
                let mut constant_row = Vec::with_capacity(index.column_offsets.len());
                for (offset, position) in index.column_offsets.iter().zip(&positions) {
                    let Some((value, marker)) = batch_point_constant(&values[*position], zone)
                    else {
                        return Ok(None);
                    };
                    let Some(value) = batch_key_value(statement, &columns[*offset].1, &value)
                    else {
                        return Ok(None);
                    };
                    constant_row.push(tidb_planner_core_operator_physicalop::range_rebuild::PointKeyConstant {
                        marker,
                        value: value.clone(),
                    });
                    key_values.push(value);
                }
                index_values.push(key_values);
                constant_rows.push(constant_row);
            }
            let key_types = index
                .column_offsets
                .iter()
                .map(|offset| columns[*offset].1.clone())
                .collect();
            return Ok(Some(
                BatchPointLookup::index(list.len(), table, columns, &index, index_values)
                    .with_constants(constant_rows, key_types, false),
            ));
        }
        return Ok(None);
    }
    let tidb_ast::Expr::Column(path) = &**expr else {
        return Ok(None);
    };
    let Some(name) = own_column(select.table_ref, path) else {
        return Ok(None);
    };

    // Every list element must be a constant, or this is not a point plan.
    let mut values = Vec::with_capacity(list.len());
    let mut markers = Vec::with_capacity(list.len());
    for item in list {
        let Some((value, marker)) = batch_point_constant(item, zone) else {
            return Ok(None);
        };
        values.push(value);
        markers.push(marker);
    }

    // The handle path.
    if let Some(offset) = table.pk_handle_offset() {
        if columns[offset].0.go_lower_eq(name) {
            // Go `newBatchPointGetPlan` runs every list element through
            // `getPointGetValue` and returns `nil` -- no batch plan at all --
            // as soon as one of them is not exactly representable, so a list
            // mixing `1.0` with `1.5` still answers from a scan rather than
            // silently dropping the element it cannot key.
            let mut handles = Vec::with_capacity(values.len());
            let mut constant_rows = Vec::with_capacity(values.len());
            for (value, marker) in values.iter().zip(&markers) {
                let handle = match batch_key_value(statement, &columns[offset].1, value) {
                    Some(Datum::Int(v)) => v,
                    Some(Datum::UInt(v)) => v as i64,
                    _ => return Ok(None),
                };
                constant_rows.push(vec![tidb_planner_core_operator_physicalop::range_rebuild::PointKeyConstant {
                    marker: *marker,
                    value: Datum::Int(handle),
                }]);
                let handle = TableHandle::Int(handle);
                if !handles.contains(&handle) {
                    handles.push(handle);
                }
            }
            return Ok(Some(
                BatchPointLookup::handle(handles, list.len()).with_constants(
                    constant_rows,
                    vec![columns[offset].1.clone()],
                    true,
                ),
            ));
        }
    }

    // The unique-index path.
    for index in table.point_get_indexes().cloned().collect::<Vec<_>>() {
        if !index.read().unique || index.column_offsets.len() != 1 {
            continue;
        }
        // Go `point_get_plan.go` declines an index with `HasPrefixIndex()`:
        // an entry found by a CUT value does not prove the row matches, and a
        // point get has no residual predicate to catch that. Skipping the
        // index here is load-bearing, not defensive -- `lookup_unique` fails
        // closed with `None`, which this loop would otherwise read as "no
        // such row" and answer zero rows for a row that exists.
        if index.has_prefix() {
            continue;
        }
        // Resolved through `get` for the same reason the single point get
        // does: an EXPRESSION key part's hidden generated column sits past
        // the end of the scope's visible columns, and no `IN` list names it.
        let Some((index_column, field_type)) = columns.get(index.column_offsets[0]) else {
            continue;
        };
        if !index_column.go_lower_eq(name) {
            continue;
        }
        let mut converted = Vec::with_capacity(values.len());
        for value in &values {
            let Some(value) = batch_key_value(statement, field_type, value) else {
                return Ok(None);
            };
            converted.push(value);
        }
        let constant_rows = converted
            .iter()
            .zip(&markers)
            .map(|(value, marker)| {
                vec![tidb_planner_core_operator_physicalop::range_rebuild::PointKeyConstant {
                    marker: *marker,
                    value: value.clone(),
                }]
            })
            .collect();
        let index_values = converted
            .into_iter()
            .map(|value| vec![value])
            .collect::<Vec<_>>();
        let field_type = field_type.clone();
        return Ok(Some(
            BatchPointLookup::index(list.len(), table, columns, &index, index_values)
                .with_constants(constant_rows, vec![field_type], false),
        ));
    }
    Ok(None)
}

/// Moves every pair's constant into its column's domain, in place.
///
/// Returns false when any pair names an unknown column or holds a constant
/// the column cannot represent exactly, which is Go's "no point plan; let the
/// scan decide" answer.
pub fn convert_pairs_to_column_domain(
    pairs: &mut [NameValuePair],
    columns: &[(String, FieldType)],
) -> bool {
    convert_pairs_to_column_domain_by(pairs, |wanted| {
        columns
            .iter()
            .find(|(name, _)| name.go_lower_eq(wanted))
            .map(|(_, field_type)| field_type)
    })
}

/// [`convert_pairs_to_column_domain`] over any column lookup, so a caller
/// holding the table's own column list need not copy it first.
pub fn convert_pairs_to_column_domain_by<'a>(
    pairs: &mut [NameValuePair],
    field_type_of: impl Fn(&str) -> Option<&'a FieldType>,
) -> bool {
    for pair in pairs {
        let Some(field_type) = field_type_of(&pair.column) else {
            return false;
        };
        let Some(value) = point_get_value(field_type, &pair.value) else {
            return false;
        };
        pair.value = value;
    }
    true
}

/// One `column = constant` equality from a `WHERE`, Go's `nameValuePair`.
pub struct NameValuePair {
    column: String,
    /// The table qualifier the column was written with (`t` in `t.a = 1`).
    table: Option<String>,
    value: Datum,
    /// Go `nameValuePair.con`: the EXECUTE parameter the value came from,
    /// which a cached plan reads again on every execution.
    marker: Option<usize>,
}

impl NameValuePair {
    /// The column this equality pinned.
    pub fn column(&self) -> &str {
        &self.column
    }

    /// The value it pinned the column to, already moved into that column's
    /// domain by [`convert_pairs_to_column_domain`].
    pub const fn value(&self) -> &Datum {
        &self.value
    }
}

fn index_key_part_name(table: &TableCommon, offset: usize) -> String {
    let Some(column) = table.columns().get(offset) else {
        return String::new();
    };
    match &column.generated {
        Some(generated) if table.is_hidden(offset) => generated.expr_text.clone(),
        _ => column.read().name.original().to_owned(),
    }
}

/// Go `getNameValuePairs`: flattens a `WHERE` that is a conjunction of
/// `column = constant` equalities into pairs, returning `None` for any other
/// shape.
///
/// Go accepts the constant on either side of the `=`, and recurses only
/// through `AND`; anything else (an `OR`, a comparison, a function call)
/// makes the statement ineligible for a point get, which is what returning
/// `None` means here.
pub fn get_name_value_pairs(
    expr: &tidb_ast::Expr,
    pairs: &mut Vec<NameValuePair>,
    zone: &tidb_datatype::SessionTimeZone,
) -> bool {
    point_equal_pairs(expr, pairs, zone, &[])
}

/// [`Self::get_name_value_pairs`]-shaped walker that ALSO resolves `?` markers
/// against EXECUTE parameters, so one implementation decides the point-pin
/// rule for a bound tree and for a PREPARE template alike. A template whose
/// marker position is unfilled refuses, exactly like a non-literal.
pub fn point_equal_pairs(
    expr: &tidb_ast::Expr,
    pairs: &mut Vec<NameValuePair>,
    zone: &tidb_datatype::SessionTimeZone,
    params: &[Datum],
) -> bool {
    point_equal_pairs_visiting(expr, pairs, zone, params, &mut |_| true)
}

/// [`point_equal_pairs`] that hands each pair to `visit` as the walk reaches
/// it, before the next conjunct is looked at, and stops the walk when `visit`
/// refuses. This is the order Go's `getNameValuePairs` checks and converts a
/// pair in, which is observable: the conversion of an earlier pair reports
/// its warnings even when a later conjunct declines the point plan.
fn point_equal_pairs_visiting(
    expr: &tidb_ast::Expr,
    pairs: &mut Vec<NameValuePair>,
    zone: &tidb_datatype::SessionTimeZone,
    params: &[Datum],
    visit: &mut dyn FnMut(&mut NameValuePair) -> bool,
) -> bool {
    use tidb_ast::{BinaryOp, Expr};
    fn unparenthesized(expr: &Expr) -> &Expr {
        match expr {
            Expr::Paren(inner) => unparenthesized(inner),
            other => other,
        }
    }
    match expr {
        Expr::Paren(inner) => point_equal_pairs_visiting(inner, pairs, zone, params, visit),
        Expr::Binary(BinaryOp::LogicAnd, lhs, rhs) => {
            point_equal_pairs_visiting(lhs, pairs, zone, params, visit)
                && point_equal_pairs_visiting(rhs, pairs, zone, params, visit)
        }
        Expr::Binary(BinaryOp::Eq, lhs, rhs) => {
            // Stripped on both sides for the reason the arm above recurses
            // through `Expr::Paren`: parentheses are syntax, and Go has
            // unwrapped them before a point-get key is ever looked for, so
            // `(a)=1` names the same key that `a=1` does.
            let (column, value_expr) = match (unparenthesized(lhs), unparenthesized(rhs)) {
                (Expr::Column(path), other) => (path, other),
                (other, Expr::Column(path)) => (path, other),
                _ => return false,
            };
            let Some(name) = column.last() else {
                return false;
            };
            // A `?` marker IS a literal once its parameter arrived (Go
            // `ParamMarkerExpression` reads the value the marker carries);
            // every other shape must resolve to a constant exactly as
            // [`get_name_value_pairs`] demands — anything needing evaluation
            // against a row is not a point-get key.
            let (value, marker) = if let Expr::ParamMarker { order, state, .. } = unparenthesized(value_expr) {
                let datum = match params.get(*order) {
                    Some(datum) => datum.clone(),
                    None => match state.read(|state| {
                        state
                            .value
                            .as_ref()
                            .and_then(|value| value.downcast_ref::<Datum>())
                            .filter(|_| state.in_execute)
                            .cloned()
                    }) {
                        Some(datum) => datum,
                        None => return false,
                    },
                };
                (datum, Some(*order))
            } else {
                let Ok(value) = rewrite_expr_resolved(
                    value_expr,
                    &tidb_expr::column_resolver::ZonedNoResolver::new(zone.clone()),
                ) else {
                    return false;
                };
                let Expression::Constant(constant) = value else {
                    return false;
                };
                // Go keys only a literal or a marker: a constant built from a
                // parameter or a deferred function (`NOW()`) is an
                // expression, whose value a cached point plan cannot replay.
                if constant.param_marker.is_some() || constant.deferred_expr.is_some() {
                    return false;
                }
                let Ok(value) = constant.eval() else {
                    return false;
                };
                (value, None)
            };
            let mut pair = NameValuePair {
                column: name.to_string(),
                table: column
                    .len()
                    .checked_sub(2)
                    .map(|position| column[position].to_string()),
                value,
                marker,
            };
            if !visit(&mut pair) {
                return false;
            }
            pairs.push(pair);
            true
        }
        _ => false,
    }
}

/// The clauses [`try_point_get`] decides a point plan from.
///
/// This exists because Go decides a WRITE's point plan from the SAME
/// function as a read's: `tryUpdatePointPlan`/`tryDeletePointPlan`
/// (`pkg/planner/core/point_get_plan.go`) build an `ast.SelectStmt` out of
/// the write's own `TableRefs`/`Where`/`Order`/`Limit` and hand it to
/// `tryPointGetPlan`. This struct IS that synthesis, expressed as the field
/// copy Go performs rather than as a second point-plan builder -- there is
/// one rule here and one implementation of it, and a write cannot drift from
/// a read about which statements are point plans.
pub struct PointPlanStmt<'a> {
    where_clause: Option<&'a tidb_ast::Expr>,
    order_by: &'a [tidb_ast::OrderItem],
    limit: Option<&'a tidb_ast::Limit>,
    /// Go's synthesized statement carries no select list, so it has neither
    /// of these; only a real `SELECT` can.
    having: Option<&'a tidb_ast::Expr>,
    group_by: &'a [tidb_ast::GroupByItem],
    /// `DISTINCT` is present only on a real `SELECT`; writes set this false.
    distinct: bool,
    /// Go's `DataSource.PartitionNames`: the statement's own
    /// `PARTITION (p, ...)` list, EXACTLY as written and before any pruning.
    ///
    /// It is a point-plan input rather than a read restriction because
    /// `find_best_task.go`'s point-get conversion tests its LENGTH: "Partition
    /// table can't use `_tidb_rowid` to generate PointGet Plan unless one
    /// partition is explicitly specified" -- `len(ds.PartitionNames) != 1`
    /// disables the conversion. What the `WHERE` happened to prune is NOT
    /// that list, which is why the restricted `TableCommon` cannot answer this.
    named_partitions: &'a [String],
    /// The single write target Go copies into the SELECT-shaped fast-plan
    /// input. The ordinary write path uses the same table reference when it
    /// enters the shared logical planner, preserving alias, partition, and
    /// index-hint identity.
    table_ref: Option<&'a tidb_ast::TableRef>,
}

impl<'a> PointPlanStmt<'a> {
    /// A `SELECT`'s own clauses.
    pub fn of_select(select: &'a tidb_ast::SelectStmt) -> Self {
        PointPlanStmt {
            where_clause: select.where_clause.as_ref(),
            order_by: &select.order_by,
            limit: select.limit.as_ref(),
            having: select.having.as_ref(),
            group_by: &select.group_by,
            distinct: select.distinct,
            named_partitions: sole_table_ref(&select.from)
                .map_or(&[][..], |table_ref| table_ref.partitions.as_slice()),
            table_ref: sole_table_ref(&select.from),
        }
    }
}

/// The row a point get reads, when the statement qualifies for one.
///
/// Go `TryFastPlan`/`tryPointGetPlan`: a single-table statement with no
/// `HAVING` and no `ORDER BY`, whose `WHERE` is a conjunction of equalities
/// that pins either the handle or every column of a unique index, reads one
/// row directly instead of scanning. `LIMIT` is allowed only when it cannot
/// remove the row (`count > 0` and `offset == 0`), matching Go's check.
///
/// Returns `Ok(None)` when the statement does not qualify, so the caller
/// falls back to the ordinary scan.
/// What pinned a point get: Go `PointGetPlan`'s split between a HANDLE plan
/// and an INDEX plan, which is exactly what its `AccessObject` prints --
/// `table:t handle:N` for the first, `table:t, index:idx(cols)` for the
/// second, never both.
#[derive(Clone, Debug)]
pub struct PointGetPin {
    /// The exact handle or unique-index values retained by Go's point plan.
    pub key_values: Vec<Datum>,
    /// The selected unique-index id, or `None` for a record-handle lookup.
    pub index_id: Option<i64>,
    /// Go `HandleConstant` / `IndexConstants`: the EXECUTE parameter each
    /// key part came from, aligned with [`Self::key_values`].
    pub key_markers: Vec<Option<usize>>,
    /// The key columns' types, which a cached plan moves each execution's
    /// parameters into.
    pub key_types: Vec<FieldType>,
}

/// Go `tryPointGetPlan`'s pin (see the doc above [`PointGetPin`]).
///
/// With `statement`, the constants are converted the way Go's fast plan
/// converts them: under the statement's type context, pair by pair as
/// `getNameValuePairs` walks the `WHERE`, reporting through the statement
/// (see [`crate::point_get_value::name_value_pair_value`]), and
/// `table_dual` is set when that walk ended on Go's `isTableDual`
/// (`ErrOverflow`). Without it the detached rule converts every pair
/// silently.
pub fn try_point_get(
    select: &PointPlanStmt<'_>,
    table: &TableCommon,
    columns: &[(String, FieldType)],
    zone: &tidb_datatype::SessionTimeZone,
    statement: Option<&dyn tidb_exprctx::Columns>,
    latest_indexes: &mut LatestPublicIndexes<'_>,
    table_dual: &mut bool,
) -> Result<Option<PointGetPin>, DriverError> {
    // Go `tryPointGetPlan` refuses HAVING and ORDER BY only: a GROUP BY over
    // the plain columns `buildSchemaFromFields` admits groups the one row.
    if select.having.is_some() || !select.order_by.is_empty() {
        return Ok(None);
    }
    if let Some(limit) = select.limit {
        // A bound that is no such integer is refused by the ordinary plan.
        let count = get_uint_from_node(&limit.count);
        let offset = limit.offset.as_ref().map_or(Some(0), get_uint_from_node);
        if count.is_none_or(|count| count == 0) || offset != Some(0) {
            return Ok(None);
        }
    }
    let Some(where_clause) = select.where_clause else {
        return Ok(None);
    };
    let mut pairs = Vec::new();
    let walked = match statement {
        Some(ctx) => {
            point_equal_pairs_visiting(where_clause, &mut pairs, zone, &[], &mut |pair| {
                // Go declines a foreign qualifier before converting the pair.
                if !names_the_table(select.table_ref, pair.table.as_deref()) {
                    return false;
                }
                // A pair whose column Go does not find stays unconverted
                // (`types.NewFieldType(mysql.TypeLonglong)`); the handle arm
                // below reads `_tidb_rowid` from it, and any other unknown
                // column declines after the walk.
                let Some((_, field_type)) = columns
                    .iter()
                    .find(|(name, _)| name.go_lower_eq(&pair.column))
                else {
                    return true;
                };
                match crate::point_get_value::name_value_pair_value(
                    ctx,
                    field_type,
                    &pair.value,
                ) {
                    crate::point_get_value::NameValuePairValue::Key(value) => {
                        pair.value = value;
                        true
                    }
                    crate::point_get_value::NameValuePairValue::TableDual => {
                        *table_dual = true;
                        false
                    }
                    crate::point_get_value::NameValuePairValue::Decline => false,
                }
            })
        }
        None => get_name_value_pairs(where_clause, &mut pairs, zone),
    };
    if !walked || pairs.is_empty() {
        return Ok(None);
    }
    // Go `findPKHandle`'s `!tblInfo.PKIsHandle` branch: when the table has no
    // primary-key handle, the pair naming `_tidb_rowid` IS the handle pair,
    // and its type is `TypeLonglong` rather than any stored column's -- which
    // is why this runs BEFORE the column-domain conversion below, where
    // `_tidb_rowid` names nothing to convert against.
    //
    // Go refuses it for a PARTITIONED table (`point_get_plan.go`: "Partition
    // table can't use `_tidb_rowid` to generate PointGet Plan"), because a row
    // id alone does not say which partition holds the row -- UNLESS the
    // statement said which one. `find_best_task.go`'s point-get conversion
    // carries the exception verbatim:
    //
    // ```go
    // // Partition table can't use `_tidb_rowid` to generate PointGet Plan
    // // unless one partition is explicitly specified.
    // if canConvertPointGet && path.IsIntHandlePath &&
    //     !ds.Table.Meta().PKIsHandle && len(ds.PartitionNames) != 1 {
    //     canConvertPointGet = false
    // }
    // ```
    //
    // The test is on the WRITTEN list's length, not on how many partitions
    // survived: TiDB's own recording gives `Point_Get table:t, partition:p0`
    // for `select *,_tidb_rowid from t partition(p0) where _tidb_rowid=1`,
    // and a `TableRangeScan` for both the bare form and `partition(p0,p1)`.
    // The statement walk above already declined a foreign qualifier.
    if pairs
        .iter()
        .any(|pair| !names_the_table(select.table_ref, pair.table.as_deref()))
    {
        return Ok(None);
    }
    let single_named_partition = select.named_partitions.len() == 1;
    if table.pk_handle_offset().is_none()
        && table.common_handle_offsets().is_empty()
        && (table.partition().is_none() || single_named_partition)
        && pairs.len() == 1
        && pairs[0]
            .column
            .go_lower_eq(tidb_model::column::EXTRA_HANDLE_NAME)
    {
        let handle_type = FieldType::new(tidb_datatype::FieldTypeCode::LongLong);
        let Some(value) = point_get_value(&handle_type, &pairs[0].value) else {
            return Ok(None);
        };
        return Ok(Some(PointGetPin {
            key_values: vec![value],
            index_id: None,
            key_markers: vec![pairs[0].marker],
            key_types: vec![handle_type],
        }));
    }

    // Go `getNameValuePairs` moves every constant into its column's domain
    // before the pair is usable as a key, and abandons the whole point plan
    // when one of them will not survive the round trip. Doing it once for
    // every pair is what keeps the handle arm below dealing only in integers
    // and the unique-index arm dealing only in column-typed values; the
    // statement walk above already did it.
    if statement.is_some() {
        if pairs.iter().any(|pair| {
            !columns
                .iter()
                .any(|(name, _)| name.go_lower_eq(&pair.column))
        }) {
            return Ok(None);
        }
    } else if !convert_pairs_to_column_domain(&mut pairs, columns) {
        return Ok(None);
    }

    // The handle path: the primary key pinned by exactly one equality, which
    // is Go's `len(pairs) == 1` condition on the handle pair.
    if let Some(handle_offset) = table.pk_handle_offset() {
        let handle_column = &columns[handle_offset].0;
        if pairs.len() == 1 && pairs[0].column.go_lower_eq(handle_column) {
            return Ok(Some(PointGetPin {
                key_values: vec![pairs[0].value.clone()],
                index_id: None,
                key_markers: vec![pairs[0].marker],
                key_types: vec![columns[handle_offset].1.clone()],
            }));
        }
        // Go's `else if handlePair.value.Kind() != KindNull { return nil }`:
        // once a HANDLE pair exists among the conjuncts, the unique-index arm
        // is never tried -- the fast point plan is refused outright and the
        // ordinary planner takes over, whose `convertToPointGet` prints the
        // bare handle plan (`Point_Get table:t`) with the extra conjunct as a
        // filter. Falling through to the unique index here instead printed
        // `index:i(i, j)` where TiDB's recorded plan names no index.
        if pairs
            .iter()
            .any(|pair| pair.column.go_lower_eq(handle_column))
        {
            return Ok(None);
        }
    }

    // A clustered composite primary key is encoded directly as a common
    // handle rather than materialized as a secondary `Index`. When every
    // handle column is pinned, it is the same one-row lookup as an integer
    // point get. Like Go `getIndexValues`, a key matches only when it takes
    // every pair: nothing above the point get would test the others.
    let common_offsets = table.common_handle_offsets().to_vec();
    if common_offsets.len() == pairs.len() && !has_prefix_common_handle(table) {
        let mut values = Vec::with_capacity(common_offsets.len());
        let mut markers = Vec::with_capacity(common_offsets.len());
        let mut types = Vec::with_capacity(common_offsets.len());
        for offset in common_offsets {
            let Some((name, field_type)) = columns.get(offset) else {
                values.clear();
                break;
            };
            let Some(pair) = pairs.iter().find(|pair| pair.column.go_lower_eq(name)) else {
                values.clear();
                break;
            };
            values.push(pair.value.clone());
            markers.push(pair.marker);
            types.push(field_type.clone());
        }
        if values.len() == table.common_handle_offsets().len() {
            // A clustered common handle IS the record key, so it prints as
            // a handle plan, not an index one.
            return Ok(Some(PointGetPin {
                key_values: values,
                index_id: None,
                key_markers: markers,
                key_types: types,
            }));
        }
    }

    // Go `checkTblIndexForPointPlan` leaves a global index alone while its
    // table's partitions change.
    let repartitioning = table.read_meta().get_partition_info().is_some_and(|partition| {
        let partition = partition.read();
        !partition.adding_definitions.is_empty()
            || !partition.new_partition_ids.is_empty()
            || !partition.dropping_definitions.is_empty()
    });
    // The unique-index path: every column of some unique index is pinned.
    for index in table.point_get_indexes() {
        if repartitioning && index.read().global {
            continue;
        }
        if !index.read().unique || index.column_offsets.len() != pairs.len() {
            continue;
        }
        // Go `point_get_plan.go` declines an index with `HasPrefixIndex()`:
        // an entry found by a CUT value does not prove the row matches, and a
        // point get has no residual predicate to catch that. Skipping the
        // index here is load-bearing, not defensive -- `lookup_unique` fails
        // closed with `None`, which this loop would otherwise read as "no
        // such row" and answer zero rows for a row that exists.
        if index.has_prefix() {
            continue;
        }
        let mut values = Vec::with_capacity(index.column_offsets.len());
        let mut markers = Vec::with_capacity(index.column_offsets.len());
        let mut types = Vec::with_capacity(index.column_offsets.len());
        for offset in &index.column_offsets {
            // Go `getIndexValues` resolves each key part by NAME against the
            // `WHERE`'s pairs, so a key part the statement cannot name
            // declines the whole index. The hidden generated column an
            // EXPRESSION key part was rewritten into is exactly such a part:
            // it lives past the end of the scope's visible column list, and
            // `tidb_shard(a)` is not a name any `WHERE` writes. Resolving the
            // name through `get` makes "no visible column at that offset" and
            // "not pinned by the WHERE" the same answer -- without it the
            // offset indexes past the end and panics, which is what
            // `explain_shard_index`'s `where a=100` reached.
            let Some((pair, field_type)) = columns.get(*offset).and_then(|(name, field_type)| {
                pairs
                    .iter()
                    .find(|pair| pair.column.go_lower_eq(name))
                    .map(|pair| (pair, field_type))
            }) else {
                values.clear();
                break;
            };
            values.push(pair.value.clone());
            markers.push(pair.marker);
            types.push(field_type.clone());
        }
        if values.len() != index.column_offsets.len() || !latest_indexes.admits(index.read().id) {
            continue;
        }
        return Ok(Some(PointGetPin {
            key_values: values,
            index_id: Some(index.read().id),
            key_markers: markers,
            key_types: types,
        }));
    }
    Ok(None)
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

/// Go `TryFastPlan` runs before static partition processing, so a complete
/// unique GLOBAL-index point lookup can bypass the partition-union rewrite.
/// The ordinary Rust optimizer removes global-index paths when that rewrite
/// is enabled. Keep this bypass limited to a direct, single-table SELECT with
/// one complete integer-key equality/IN predicate; all other statements keep
/// the normal static-pruning path.
pub fn static_global_index_point_lookup(
    query: &tidb_ast::QueryStmt,
    catalog: &impl tidb_infoschema::table_source::TableSource,
    ctx: &tidb_sessionctx::StmtContext,
) -> bool {
    let tidb_ast::QueryStmt::Select(select) = query else {
        return false;
    };
    if select.kind != tidb_ast::SelectStatementKind::Select
        || select.is_in_braces
        || select.with.is_some()
        || select.distinct
        || select.calc_found_rows
        || !select.group_by.is_empty()
        || select.having.is_some()
        || !select.windows.is_empty()
        || !select.order_by.is_empty()
        || select.limit.is_some()
        || select.lock.is_some()
        || !select.hints.is_empty()
        || select.into_outfile.is_some()
        || ctx.select_limit() != u64::MAX
        || ctx
            .optimizer_fix_control()
            .get_bool_with_default(tidb_fixcontrol::FIX_52592, false)
    {
        return false;
    }
    let Some(from) = &select.from else {
        return false;
    };
    if from.right.is_some() {
        return false;
    }
    let tidb_ast::JoinNode::Table(table_ref) = &from.left else {
        return false;
    };
    if !table_ref.partitions.is_empty() || table_ref.as_of.is_some() {
        return false;
    }
    let (db_name, table_name) = match table_ref.name.as_slice() {
        [table_name] => (catalog.current_database(), table_name.as_str()),
        [db_name, table_name] => (db_name.as_str(), table_name.as_str()),
        _ => return false,
    };
    let Some(table) = catalog.find_table(db_name, table_name) else {
        return false;
    };
    if !table.is_partitioned() {
        return false;
    }
    if table.columns.is_empty()
        || table
            .columns
            .iter()
            .any(|column| {
                let column = column.read();
                column.state != tidb_model::SchemaState::PUBLIC || column.is_generated()
            })
        || select.fields.fields().is_empty()
        || !select.fields.fields().iter().all(|field| match field {
            tidb_ast::SelectField::Wildcard(names) => {
                table_wildcard_matches(names, table_ref, table_name)
            }
            tidb_ast::SelectField::Expr {
                expr: tidb_ast::Expr::Column(names),
                alias: None,
            } => {
                table_column_matches(names, table_ref, table_name)
                    && names.last().is_some_and(|column_name| {
                        table
                            .columns
                            .iter()
                            .any(|column| column.read().name.original().go_lower_eq(column_name))
                    })
            }
            _ => false,
        })
    {
        return false;
    }
    if table.partition_is_reorganizing() {
        return false;
    }

    let Some(where_clause) = select.where_clause.as_ref() else {
        return false;
    };
    let (column_name, column_names, batch): (&str, &[tidb_ast::Name], bool) =
        match unparen_expression(where_clause) {
            tidb_ast::Expr::Binary(tidb_ast::BinaryOp::Eq, left, right) => {
                let left = unparen_expression(left);
                let right = unparen_expression(right);
                match (left, right) {
                    (tidb_ast::Expr::Column(names), value) if integer_literal(value) => {
                        let Some(column) = names.last() else {
                            return false;
                        };
                        (column, names, false)
                    }
                    (value, tidb_ast::Expr::Column(names)) if integer_literal(value) => {
                        let Some(column) = names.last() else {
                            return false;
                        };
                        (column, names, false)
                    }
                    _ => return false,
                }
            }
            tidb_ast::Expr::In {
                expr,
                list,
                not: false,
            } if !list.is_empty() => {
                let tidb_ast::Expr::Column(names) = unparen_expression(expr) else {
                    return false;
                };
                if !list
                    .iter()
                    .all(|value| integer_literal(unparen_expression(value)))
                {
                    return false;
                }
                let Some(column) = names.last() else {
                    return false;
                };
                (column, names, true)
            }
            _ => return false,
        };
    if !table_column_matches(column_names, table_ref, table_name) {
        return false;
    }

    if batch && !table.partition_expression_is_column {
        return false;
    }

    table.table_indices().iter().any(|index| {
        let index = index.read();
        if !index.global
            || !index.unique
            || !index.is_public()
            || index.invisible
            || index.mv_index
            || !index.condition_expr_string.is_empty()
            || index.columns.len() != 1
            || !index_hint_allows(&table_ref.hints, index.name.original())
        {
            return false;
        }
        let Some(key) = index.columns.get(0) else {
            return false;
        };
        let key = key.read();
        key.length < 0
            && table.column_at(key.offset as usize).is_some_and(|column| {
                column.read().name.original().go_lower_eq(column_name) && column.read().field_type.code().is_type_integer()
            })
    })
}

// Go's fast path compares only `Name.Table` / `WildCard.Table` with the
// table (`buildSchemaFromFields`, `getNameValuePairs`); a schema qualifier is
// never read, whatever it names.
fn table_column_matches(
    names: &[tidb_ast::Name],
    table_ref: &tidb_ast::TableRef,
    table_name: &str,
) -> bool {
    let relation = table_ref.alias.as_deref().unwrap_or(table_name);
    match names {
        [_column] => true,
        [name, _column] | [_, name, _column] => name.go_lower_eq(relation),
        _ => false,
    }
}

fn table_wildcard_matches(
    names: &[String],
    table_ref: &tidb_ast::TableRef,
    table_name: &str,
) -> bool {
    let relation = table_ref.alias.as_deref().unwrap_or(table_name);
    match names {
        [] => true,
        [name] | [_, name] => name.go_lower_eq(relation),
        _ => false,
    }
}

fn index_hint_allows(hints: &[tidb_ast::IndexHint], index_name: &str) -> bool {
    let mut is_ignore = false;
    let mut has_scan_hint = false;
    for hint in hints
        .iter()
        .filter(|hint| hint.scope == tidb_ast::IndexHintScope::All)
    {
        has_scan_hint = true;
        let matches_index = hint.indexes.iter().any(|name| name.go_lower_eq(index_name));
        match hint.kind {
            tidb_ast::IndexHintKind::Ignore => {
                is_ignore = true;
                if matches_index {
                    return false;
                }
            }
            tidb_ast::IndexHintKind::Use | tidb_ast::IndexHintKind::Force if matches_index => {
                return true;
            }
            tidb_ast::IndexHintKind::Use | tidb_ast::IndexHintKind::Force => {}
        }
    }
    !has_scan_hint || is_ignore
}

fn integer_literal(expression: &tidb_ast::Expr) -> bool {
    matches!(expression, tidb_ast::Expr::Int(value) if value.parse::<i64>().is_ok())
}

fn unparen_expression(mut expression: &tidb_ast::Expr) -> &tidb_ast::Expr {
    while let tidb_ast::Expr::Paren(inner) = expression {
        expression = inner;
    }
    expression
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
