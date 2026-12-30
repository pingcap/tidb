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

//! Go `planner.Optimize` for an INSERT, UPDATE or DELETE
//! (`pkg/planner/optimize.go`, `buildInsert` in `planbuilder.go`,
//! `buildUpdate` / `buildDelete` in `logical_plan_builder.go`, the point plans of `point_get_plan.go`), `OptimizeForForeignKeyCascade` and the
//! foreign-key trigger plans (`foreign_key.go`).

use std::collections::BTreeMap;
use std::sync::Arc;

use tidb_driver_error::DriverError;
use tidb_hack::GoCaseCompare;
use tidb_infoschema::{SessionExtendedInfoSchema, TableEntry};
use tidb_planner_core_base::PlanIdAllocator;
use tidb_planner_core_operator_physicalop::fk_plan::{FkPlanError, ForeignKeyCatalog, parent_action, parent_change, touches};
use tidb_planner_core_operator_physicalop::physical_common_plans::{TblColPosInfo, WrittenTable};
use tidb_planner_core_operator_physicalop::{
    BasePhysicalPlan, FkTriggerNode, PhysicalDmlRoot, PhysicalPlan, PlanBox, UpdateAssign,
};
use tidb_planner_core_rule::flags;
use tidb_sessionctx::StmtContext;

use crate::catalog_ctx::statement_catalog;
use crate::optimize::{
    driver_error_to_plan, planner_error_to_driver, BuildVisits, BuilderParts, PlanState, PlanningHooks,
};
use crate::plan_builder::PlanBuilder;
use crate::plan_builder::delete::DeleteTarget;
use crate::plan_builder::visit_info::VisitInfo;
use crate::point_get_plan::{PointPlanKind, handed_point_plan};

pub use crate::plan_builder::dml_source::DmlWrite;
pub use tidb_planner_core_operator_physicalop::fk_plan::FkPlanSpec;

struct CatalogForeignKeys<'a>(&'a SessionExtendedInfoSchema, &'a StmtContext);

impl ForeignKeyCatalog for CatalogForeignKeys<'_> {
    fn table(
        &self,
        database: &str,
        table: &str,
    ) -> Option<tidb_model::GoShared<tidb_model::table_info::TableInfo>> {
        let Some(TableEntry::Kv(table)) = self.0.get_in(database, table) else {
            return None;
        };
        (!self.0.gone_foreign_key_tables().contains(&table.table_id())).then(|| table.meta())
    }

    fn get_table_referred_foreign_keys(
        &self,
        database: &str,
        table: &str,
    ) -> Vec<(
        String,
        String,
        tidb_model::GoShared<tidb_model::table::FKInfo>,
    )> {
        referring(self.0, database, table)
    }

    fn read_only_child_schema(&self, database: &str) -> Option<String> {
        let schema = self.0.schema_by_name(database)?;
        let schema = schema.read();
        (schema.read_only && !self.1.can_write_read_only_schema(Some(schema.name.lowercase())))
            .then(|| schema.name.original().to_owned())
    }

    fn lookup_index(
        &self,
        database: &str,
        table: &str,
        columns: &[usize],
    ) -> Option<Option<(i64, String)>> {
        let Some(TableEntry::Kv(table)) = self.0.get_in(database, table) else {
            return None;
        };
        table.foreign_key_lookup_index(columns).map(|index| {
            index.map(|id| {
                let found = table
                    .indexes()
                    .iter()
                    .find(|index| index.read().id == id)
                    .unwrap();
                (id, found.read().name.original().to_owned())
            })
        })
    }
}

/// `spec` with the updated columns of Go's write lists: the SET (or ON
/// DUPLICATE) assignments plus the generated assignments the planner appends
/// to them (`Update.OrderedList`, `Insert.OnDuplicate`).
fn with_generated_columns(catalog: &SessionExtendedInfoSchema, spec: &FkPlanSpec) -> FkPlanSpec {
    let mut spec = spec.clone();
    if let Some(TableEntry::Kv(table)) = catalog.get_in(&spec.database, &spec.table) {
        let columns: Vec<_> = table
            .meta()
            .read()
            .cols()
            .iter_handles()
            .flatten()
            .collect();
        use crate::plan_builder::generated_assignments::{
            on_duplicate_generated_columns, update_list_generated_columns,
        };
        if !spec.updated_cols.is_empty() {
            let generated = update_list_generated_columns(&columns, &spec.updated_cols);
            spec.updated_cols.extend(generated);
        }
        if !spec.on_duplicate_cols.is_empty() {
            let generated = on_duplicate_generated_columns(&columns, &spec.on_duplicate_cols);
            spec.on_duplicate_cols.extend(generated);
        }
    }
    spec
}

/// Select constraints once, following Go's BuildOn{Insert,Update,Delete}FKTriggers.
pub fn build_fk_triggers(
    catalog: &SessionExtendedInfoSchema,
    ctx: &StmtContext,
    operator: &str,
    spec: &FkPlanSpec,
    plan_ids: &PlanIdAllocator,
) -> Result<Vec<FkTriggerNode>, DriverError> {
    let spec = with_generated_columns(catalog, spec);
    tidb_planner_core_operator_physicalop::fk_plan::build_fk_triggers(
        &CatalogForeignKeys(catalog, ctx),
        ctx.foreign_key_checks(),
        operator,
        &spec,
        plan_ids,
    )
    .map_err(|error| match error {
        FkPlanError::NoReferencedRow(fk) => DriverError::from(
            tidb_plannererrors::ERR_NO_REFERENCED_ROW2.fast_gen_by_args(&[fk.into()]),
        ),
        FkPlanError::RowIsReferenced(fk) => DriverError::from(
            tidb_plannererrors::ERR_ROW_IS_REFERENCED2.gen_with_stack_by_args(&[fk.into()]),
        ),
        FkPlanError::ProtectedTableMode(table, mode) => DriverError::from(
            tidb_infoschema::check_table_mode_is_normal(&table, mode)
                .expect_err("the child table is not in TableModeNormal"),
        ),
        FkPlanError::SchemaInReadOnlyMode(name) => DriverError::from(
            tidb_dbterror::ERR_SCHEMA_IN_READ_ONLY_MODE.gen_with_stack_by_args(&[name.into()]),
        ),
        FkPlanError::Unsupported(message) => DriverError::unsupported(message),
    })
}

/// `BuildOnUpdateFKTriggers` / `BuildOnDeleteFKTriggers` over the tables a
/// statement writes, by table id: all the checks, then all the cascades.
fn build_statement_fk_triggers(
    catalog: &SessionExtendedInfoSchema,
    ctx: &StmtContext,
    operator: &str,
    specs: &BTreeMap<i64, FkPlanSpec>,
    plan_ids: &PlanIdAllocator,
) -> Result<Vec<FkTriggerNode>, DriverError> {
    let mut triggers = Vec::new();
    for spec in specs.values() {
        triggers.extend(build_fk_triggers(catalog, ctx, operator, spec, plan_ids)?);
    }
    triggers.sort_by_key(|node| node.operator == "Foreign_Key_Cascade");
    Ok(triggers)
}

/// Go `buildTbl2UpdateColumns`: the columns an UPDATE assigns, by table.
/// `_tidb_rowid` is no column of the table.
fn build_tbl_2_update_columns(
    catalog: &SessionExtendedInfoSchema,
    written: &[WrittenTable],
    assigns: &[UpdateAssign],
) -> BTreeMap<i64, FkPlanSpec> {
    let mut specs: BTreeMap<i64, FkPlanSpec> = BTreeMap::new();
    for assign in assigns {
        let target = &written[assign.table];
        let Some(TableEntry::Kv(table)) = catalog.get_in(&target.database, &target.table) else {
            continue;
        };
        let Some(column) = table.columns().get(assign.column) else {
            continue;
        };
        let spec = specs.entry(target.col_pos.tbl_id).or_insert_with(|| FkPlanSpec {
            database: target.database.to_string(),
            table: target.table.to_string(),
            ..FkPlanSpec::default()
        });
        let column = column.read().name.lowercase().to_owned();
        if !spec.updated_cols.contains(&column) {
            spec.updated_cols.push(column);
        }
    }
    specs
}

/// The tables a DELETE removes rows from, by id.
fn deleted_tables(targets: &[DeleteTarget]) -> BTreeMap<i64, FkPlanSpec> {
    targets
        .iter()
        .map(|target| {
            (target.table_id, FkPlanSpec {
                database: target.database.clone(),
                table: target.table.clone(),
                ..FkPlanSpec::default()
            })
        })
        .collect()
}

/// Go `planner.Optimize` for an INSERT, UPDATE or DELETE; `None` for any
/// other statement.
///
/// # Errors
///
/// [`optimize_insert`]'s or [`optimize_dml`]'s.
pub fn optimize_write(
    parts: &BuilderParts<'_>,
    dml: &tidb_ast::DmlStmt,
    visits: BuildVisits<'_>,
) -> Result<Option<PhysicalPlan>, DriverError> {
    match dml {
        tidb_ast::DmlStmt::Insert(insert) => optimize_insert(parts, insert, visits),
        tidb_ast::DmlStmt::Update(update) => optimize_dml(parts, DmlWrite::Update(update), visits),
        tidb_ast::DmlStmt::Delete(delete) => optimize_dml(parts, DmlWrite::Delete(delete), visits),
        _ => return Ok(None),
    }
    .map(Some)
}

/// Go `planner.Optimize` for an UPDATE or DELETE: its fast point plan, else
/// the plan its builder makes, whose privileges are then checked. The scalar
/// subqueries the read evaluated are in `parts.registry` for EXPLAIN. PREPARE,
/// which collects the visit infos, runs the plan builder alone (Go
/// `destBuilder.Build`).
///
/// # Errors
///
/// The build's refusal, the optimizer's or the privilege check's error.
pub fn optimize_dml(
    parts: &BuilderParts<'_>,
    write: DmlWrite<'_>,
    visits: BuildVisits<'_>,
) -> Result<PhysicalPlan, DriverError> {
    let ctx = parts.ctx;
    if !matches!(visits, BuildVisits::Collect(_)) {
        if let Some(mut plan) = try_fast_plan(parts, write) {
            parts.hooks.prepare_plan(&mut plan, ctx)?;
            return Ok(plan);
        }
        // Go `Optimize`'s warm-up (`optimize.go:361`).
        ctx.advise_txn_warmup();
    }
    // Go's preprocessor runs before the planner builds anything.
    match write {
        DmlWrite::Update(update) => crate::preprocess::validate_query_usage(update, ctx),
        DmlWrite::Delete(delete) => crate::preprocess::validate_query_usage(delete, ctx),
    }?;
    check_and_prepare(parts, build(parts, write)?, visits)
}

/// Go `planner.Optimize` for an INSERT or REPLACE, which has no fast plan.
/// Like [`optimize_dml`], PREPARE runs the plan builder alone.
///
/// # Errors
///
/// The build's refusal, the optimizer's or the privilege check's error.
pub fn optimize_insert(
    parts: &BuilderParts<'_>,
    insert: &tidb_ast::InsertStmt,
    visits: BuildVisits<'_>,
) -> Result<PhysicalPlan, DriverError> {
    if !matches!(visits, BuildVisits::Collect(_)) {
        // Go `Optimize`'s warm-up (`optimize.go:361`).
        parts.ctx.advise_txn_warmup();
    }
    check_and_prepare(parts, build_insert(parts, insert)?, visits)
}

/// A write's plan, its builder's visit infos and the tables its views
/// expanded to.
type BuiltWrite = (PhysicalPlan, Vec<VisitInfo>, Vec<(String, tidb_model::TableMode)>);

/// Go `buildAndOptimizeLogicalPlanRound` past a write's build, the read's
/// `DoOptimize` included: `CheckPrivilege`, then `CheckTableMode` with the
/// tables the read's views expanded to.
fn check_and_prepare(
    parts: &BuilderParts<'_>,
    (mut plan, visit_info, table_mode_check_tables): BuiltWrite,
    visits: BuildVisits<'_>,
) -> Result<PhysicalPlan, DriverError> {
    match visits {
        BuildVisits::Check => {
            crate::privilege_check::check_plan_privilege(parts.ctx, parts.catalog, &visit_info)?;
            crate::privilege_check::check_table_mode_check_tables(&table_mode_check_tables)?;
        }
        BuildVisits::Collect(collected) => collected.extend(visit_info),
        BuildVisits::Discard => {}
    }
    parts.hooks.prepare_plan(&mut plan, parts.ctx)?;
    Ok(plan)
}

/// Go `OptimizeForForeignKeyCascade`, the planning half of
/// `FKCascadeExec.buildFKCascadePlan`: the cascade's plan continues the plan
/// ids of the statement that runs it, tries no fast plan and checks no
/// privilege.
///
/// # Errors
///
/// The build's or the optimizer's error.
pub fn optimize_for_foreign_key_cascade(
    hooks: &dyn PlanningHooks,
    stmt: &FKCascadeStmt,
    catalog: &SessionExtendedInfoSchema,
    ctx: &StmtContext,
    plan_ids: &PlanIdAllocator,
) -> Result<PhysicalPlan, DriverError> {
    let write = match stmt {
        FKCascadeStmt::Delete(delete) => DmlWrite::Delete(delete),
        FKCascadeStmt::Update(update) => DmlWrite::Update(update),
    };
    // The child's schema, which the statement names (`genTableRefsAST`).
    let current_db = write
        .single_table()
        .and_then(|table| (table.name.len() == 2).then(|| table.name[0].to_string()))
        .ok_or_else(|| DriverError::unsupported("a cascade statement names no child table"))?;
    let state = PlanState::default();
    let parts = BuilderParts { plan_ids, ..state.parts(hooks, catalog, &current_db, ctx) };
    let mut plan = build(&parts, write)?.0;
    hooks.prepare_plan(&mut plan, ctx)?;
    Ok(plan)
}

/// Go `PlanBuilder.Build` of an UPDATE or DELETE, with the builder's visit
/// infos and the tables its views expanded to. It runs the read's
/// `DoOptimize` itself, so its `DurationRewrite` covers that too, and the
/// non-logical `Update`/`Delete` never starts `optimize`'s total clock.
fn build(
    parts: &BuilderParts<'_>,
    write: DmlWrite<'_>,
) -> Result<BuiltWrite, DriverError> {
    let BuilderParts { catalog, ctx, plan_ids, .. } = *parts;
    // Go `DoOptimize` of the read, with the columns an UPDATE's assignments
    // read (`StmtCtx.ColRefFromUpdatePlan`).
    let do_optimize = |builder: &PlanBuilder<'_, tidb_infoschema::PlannerCatalog>, plan, flags, update_refs: &_| {
        ctx.set_block_as_names(builder.statement_block_as_names());
        parts.do_optimize_with_update_refs(plan, flags, update_refs).map(|(_, physical, _)| physical)
    };
    let pessimistic = ctx.pessimistic_transaction();
    let built = crate::statement_plan::timed_build(ctx, || {
        parts.build(None, |builder| {
            let plan = match write {
                DmlWrite::Update(update) => builder.build_update(
                    update,
                    ctx.allow_write_row_id(),
                    pessimistic,
                    do_optimize,
                    |written, assigns| {
                        let specs = build_tbl_2_update_columns(catalog, written, assigns);
                        build_statement_fk_triggers(catalog, ctx, "Update", &specs, plan_ids)
                            .map_err(driver_error_to_plan)
                    },
                ),
                DmlWrite::Delete(delete) => builder.build_delete(
                    delete,
                    pessimistic,
                    |builder, plan, flags| do_optimize(builder, plan, flags, &Default::default()),
                    |targets| {
                        build_statement_fk_triggers(catalog, ctx, "Delete", &deleted_tables(targets), plan_ids)
                            .map_err(driver_error_to_plan)
                    },
                ),
            }?;
            Ok((plan, std::mem::take(&mut builder.visit_info), std::mem::take(&mut builder.table_mode_check_tables)))
        })
    })
    .map_err(planner_error_to_driver)?;
    parts.keep_scalar_subqueries();
    Ok(built)
}

/// Go `PlanBuilder.buildInsert`: one builder and one scalar subquery registry
/// for the target, SELECT, VALUES and ON DUPLICATE. Like [`build`], it
/// optimizes the source itself.
fn build_insert(parts: &BuilderParts<'_>, insert: &tidb_ast::InsertStmt) -> Result<BuiltWrite, DriverError> {
    let BuilderParts { catalog, ctx, plan_ids, column_ids, .. } = *parts;
    let built = crate::statement_plan::timed_build(ctx, || {
        parts.build(None, |builder| {
            let plan = builder.build_insert(
                insert,
                |builder, logical, opt_flag| {
                    ctx.set_block_as_names(builder.statement_block_as_names());
                    ctx.phase_durations().begin_optimize();
                    if ctx.enable_alternative_logical_plans()
                        && opt_flag & flags::PUSH_DOWN_TOPN != 0
                        && opt_flag & flags::JOIN_REORDER != 0
                    {
                        ctx.alternative_logical_plan_signals()
                            .order_aware_join_reorder
                            .store(true, std::sync::atomic::Ordering::Release);
                    }
                    parts.do_optimize(logical, opt_flag).map(|(_, physical, _)| physical)
                },
                |target, on_duplicate_columns| {
                    let spec = FkPlanSpec {
                        database: target.database.clone(),
                        table: target.table.clone(),
                        updated_cols: Vec::new(),
                        replace: insert.replace,
                        on_duplicate_cols: on_duplicate_columns.to_vec(),
                    };
                    build_fk_triggers(catalog, ctx, "Insert", &spec, plan_ids).map_err(driver_error_to_plan)
                },
            )?;
            ctx.set_block_as_names(builder.statement_block_as_names());
            // Go `buildInsert`: "The assignments are evaluated on the existing
            // row" -- `recordMaskingPolicyRowRead` over the target table.
            if !insert.on_duplicate.is_empty() {
                let target = builder.resolve_insert_target(insert)?;
                if let Some((_, tbl_info)) = catalog.table_info_by_name(&target.database, &target.table) {
                    crate::masking_policy_restrict::record_masking_policy_row_read(
                        catalog,
                        ctx,
                        column_ids,
                        &ctx.session_zone(),
                        &tbl_info,
                    )?;
                }
            }
            Ok((plan, std::mem::take(&mut builder.visit_info), std::mem::take(&mut builder.table_mode_check_tables)))
        })
    })
    .map_err(planner_error_to_driver)?;
    parts.keep_scalar_subqueries();
    Ok(built)
}

/// [`build_fast_plan`], which takes back the ids it handed out when it makes
/// no plan: the builder counts them from the start again.
fn try_fast_plan(parts: &BuilderParts<'_>, write: DmlWrite<'_>) -> Option<PhysicalPlan> {
    let (plan_id, column_id) = (parts.plan_ids.current(), parts.column_ids.current());
    let plan = build_fast_plan(parts, write);
    if plan.is_none() {
        parts.plan_ids.store(plan_id);
        parts.column_ids.store(column_id);
    }
    plan
}

/// Go `TryFastPlan` for an UPDATE or DELETE (`tryUpdatePointPlan`,
/// `tryDeletePointPlan`), which `Optimize` tries whether or not the plan
/// cache builds the plan: a cached point plan's key is rebuilt from the
/// EXECUTE parameters. Whatever such a plan cannot carry, a foreign key's
/// refusal included, leaves the statement to the builder.
fn build_fast_plan(parts: &BuilderParts<'_>, write: DmlWrite<'_>) -> Option<PhysicalPlan> {
    let BuilderParts { hooks, catalog, current_database: current_db, ctx, plan_ids, column_ids, .. } = *parts;
    // Go tries it only when TiKV is an isolation read engine, and never on a
    // table that is not in `TableModeNormal`.
    if !ctx.isolation_read_contains_tikv() || ctx.protected_table_mode().is_some() {
        return None;
    }
    let mut point = match handed_point_plan(ctx, PointPlanKind::Dml) {
        // The point plan a multi-statement query's prefetch already tried
        // (`PointPlanKey`); its plan ids come first.
        Some(handed) => {
            plan_ids.store(handed.plan_ids);
            handed.plan.clone()
        }
        None => try_dml_point_plan(write, catalog, current_db, ctx, plan_ids),
    }?;
    match &mut point {
        PhysicalPlan::PointGet(point) => point.lock = ctx.pessimistic_transaction(),
        PhysicalPlan::BatchPointGet(batch) => batch.lock = ctx.pessimistic_transaction(),
        // A predicate no row can satisfy is the statement's whole plan.
        _ => return Some(point),
    }
    let written: Arc<[WrittenTable]> = Arc::new([whole_row_of(write.single_table()?, catalog, current_db)?]);
    let (go_operator, base, update_assigns, update_expressions, specs) = match write {
        DmlWrite::Update(update) => {
            let source = statement_catalog(catalog, current_db, ctx);
            let defaults =
                |database: &str, table: &str, column: &str| hooks.field_default(ctx, database, table, column);
            let builder =
                PlanBuilder::new(&source, ctx, plan_ids, column_ids).with_default_evaluator(&defaults);
            let (assigns, expressions) =
                builder.build_ordered_list(point.schema()?, point.output_names(), &update.assignments)?;
            let specs = build_tbl_2_update_columns(catalog, &written, &assigns);
            ("Update", BasePhysicalPlan::new(plan_ids, "Update", 0), assigns, expressions, specs)
        }
        DmlWrite::Delete(_) => {
            let [table] = &*written else { unreachable!("one written table") };
            let specs = BTreeMap::from([(table.col_pos.tbl_id, FkPlanSpec {
                database: table.database.to_string(),
                table: table.table.to_string(),
                ..FkPlanSpec::default()
            })]);
            ("Delete", BasePhysicalPlan::new(plan_ids, "Delete", 0), Vec::new(), Vec::new(), specs)
        }
    };
    let fk_triggers = build_statement_fk_triggers(catalog, ctx, go_operator, &specs, plan_ids).ok()?;
    // Go `Optimize`: `core.RecordFastPlanMaskingPolicyReads`.
    if !crate::masking_policy_restrict::record_fast_plan_masking_policy_reads(
        catalog,
        ctx,
        column_ids,
        &ctx.session_zone(),
        &point,
        &update_expressions,
    ) {
        return None;
    }
    Some(PhysicalPlan::Dml(PlanBox::new(PhysicalDmlRoot {
        base,
        go_operator: go_operator.to_owned(),
        select_plan: Some(point),
        fast_update_list: matches!(write, DmlWrite::Update(_)),
        update_expressions,
        update_assigns,
        fk_triggers,
        tbl_col_pos_infos: written,
        plan_id: plan_ids.current(),
        ..PhysicalDmlRoot::default()
    })))
}

/// The point read of Go `tryUpdatePointPlan` / `tryDeletePointPlan`: `None`
/// for a statement that has none, and for one whose reader may not read and
/// write the table (`checkFastPlanPrivilege`).
#[must_use]
pub fn try_dml_point_plan(
    write: DmlWrite<'_>,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
    ctx: &StmtContext,
    plan_ids: &PlanIdAllocator,
) -> Option<PhysicalPlan> {
    write.single_table()?;
    let privilege = match write {
        DmlWrite::Update(update) => {
            // "avoid using the point_get when assignment_list contains the
            // sub-query in the UPDATE."
            if update.assignments.iter().any(|assignment| crate::plan_builder::window::has_subquery(&assignment.value)) {
                return None;
            }
            tidb_mysql::UpdatePriv
        }
        DmlWrite::Delete(_) => tidb_mysql::DeletePriv,
    };
    let select = write.read();
    let privileges = [tidb_mysql::SelectPriv, privilege];
    // Go answers no plan rather than an error.
    crate::point_get_plan::try_dml_point_plan(&select, catalog, current_db, ctx, plan_ids, &privileges).ok().flatten()
}

/// The one table a single-table write names, read whole; `None` where the
/// name is no stored table.
fn whole_row_of(
    table_ref: &tidb_ast::TableRef,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
) -> Option<WrittenTable> {
    let (database, name) = tidb_infoschema::split_table_path(&table_ref.name, current_db).ok()?;
    let Some(TableEntry::Kv(table)) = catalog.get_in(database, name) else {
        return None;
    };
    Some(WrittenTable {
        database: database.into(),
        table: name.into(),
        alias: table_ref.alias.clone(),
        partitions: table_ref.partitions.clone(),
        col_pos: TblColPosInfo::of_table(table)?,
    })
}

/// Every `(schema, table, foreign key)` of Go
/// `GetTableReferredForeignKeys(database, table)` the catalog still holds.
pub fn referring(
    catalog: &SessionExtendedInfoSchema,
    database: &str,
    table: &str,
) -> Vec<(
    String,
    String,
    tidb_model::GoShared<tidb_model::table::FKInfo>,
)> {
    let mut found = Vec::new();
    // Go buildOnDeleteOrUpdateFKTrigger resolves only indexed children
    // and deliberately ignores a TableByName error at this boundary.
    for referred in catalog.get_table_referred_foreign_keys(database, table) {
        let Some(TableEntry::Kv(child)) =
            catalog.get_in(referred.child_schema.original(), referred.child_table.original())
        else {
            continue;
        };
        if catalog.gone_foreign_key_tables().contains(&child.table_id()) {
            continue;
        }
        let fk = child.read_meta().foreign_keys.iter_deref().find(|fk| {
            let fk = fk.read();
            // Go `fkMatchesReferredParent`: the child may be a newer
            // definition than the index that found it.
            fk.name.lowercase() == referred.child_fk_name.lowercase()
                && fk.version >= tidb_model::table::FK_VERSION1
                && fk.ref_schema.original().go_lower_eq(database)
                && fk.ref_table.original().go_lower_eq(table)
        });
        if let Some(fk) = fk {
            found.push((
                referred.child_schema.lowercase().to_owned(),
                referred.child_table.lowercase().to_owned(),
                fk,
            ));
        }
    }
    found
}

/// One write of a table, as the foreign keys see it: the operator
/// [`build_fk_triggers`] takes and its target.
pub type FkWrite = (&'static str, FkPlanSpec);

/// The tables `statement` writes, resolved from its names alone: the
/// foreign-key tables they touch are refreshed before the statement is
/// planned.
#[must_use]
pub fn fk_writes(
    statement: &tidb_ast::DmlStmt,
    catalog: &SessionExtendedInfoSchema,
    current_db: &str,
) -> Vec<FkWrite> {
    match statement {
        tidb_ast::DmlStmt::Insert(insert) => tidb_infoschema::split_table_path(&insert.table, current_db)
            .map(|(database, table)| {
                ("Insert", FkPlanSpec {
                    database: database.to_owned(),
                    table: table.to_owned(),
                    updated_cols: Vec::new(),
                    replace: insert.replace,
                    on_duplicate_cols: insert
                        .on_duplicate
                        .iter()
                        .filter_map(|assignment| assignment.col.last().map(|name| name.to_string()))
                        .collect(),
                })
            })
            .into_iter()
            .collect(),
        tidb_ast::DmlStmt::Update(update) => match &update.kind {
            tidb_ast::UpdateKind::Single(table) => stored_table(table, current_db)
                .map(|source| {
                    let columns = update.assignments.iter().filter_map(|assignment| assignment.col.last());
                    ("Update", FkPlanSpec {
                        updated_cols: columns.map(ToString::to_string).collect(),
                        ..source.spec()
                    })
                })
                .into_iter()
                .collect(),
            tidb_ast::UpdateKind::Multi { from, .. } => {
                let sources = joined_tables(from, current_db);
                let mut writes: Vec<FkWrite> = Vec::new();
                for assignment in &update.assignments {
                    let Some((column, qualifier)) = assignment.col.split_last() else {
                        continue;
                    };
                    for source in sources.iter().filter(|source| source.is_named(qualifier)) {
                        let Some(TableEntry::Kv(table)) = catalog.get_in(source.database, source.table) else {
                            continue;
                        };
                        if table.read_meta().cols().iter_deref().any(|own| own.read().name.lowercase().go_lower_eq(column)) {
                            writes.push(("Update", FkPlanSpec {
                                updated_cols: vec![column.to_string()],
                                ..source.spec()
                            }));
                        }
                    }
                }
                writes
            }
        },
        tidb_ast::DmlStmt::Delete(delete) => match &delete.kind {
            tidb_ast::DeleteKind::Single(table) => stored_table(table, current_db)
                .map(|source| ("Delete", source.spec()))
                .into_iter()
                .collect(),
            tidb_ast::DeleteKind::Multi { targets, from, .. } => joined_tables(from, current_db)
                .iter()
                .filter(|source| targets.iter().any(|target| source.is_named(target)))
                .map(|source| ("Delete", source.spec()))
                .collect(),
        },
        _ => Vec::new(),
    }
}

/// A stored table a write names.
struct JoinedTable<'a> {
    database: &'a str,
    table: &'a str,
    alias: Option<&'a str>,
}

impl JoinedTable<'_> {
    /// Whether `qualifier` (`[]`, `[t]` or `[db, t]`) may name this table.
    fn is_named(&self, qualifier: &[tidb_ast::Name]) -> bool {
        match qualifier {
            [] => true,
            [name] => self.alias.unwrap_or(self.table).go_lower_eq(name),
            [database, name] => self.database.go_lower_eq(database) && self.table.go_lower_eq(name),
            _ => false,
        }
    }

    fn spec(&self) -> FkPlanSpec {
        FkPlanSpec {
            database: self.database.to_owned(),
            table: self.table.to_owned(),
            ..FkPlanSpec::default()
        }
    }
}

fn stored_table<'a>(table: &'a tidb_ast::TableRef, current_db: &'a str) -> Option<JoinedTable<'a>> {
    let (database, name) = tidb_infoschema::split_table_path(&table.name, current_db).ok()?;
    Some(JoinedTable { database, table: name, alias: table.alias.as_deref() })
}

fn joined_tables<'a>(join: &'a tidb_ast::Join, current_db: &'a str) -> Vec<JoinedTable<'a>> {
    let mut tables = Vec::new();
    for node in std::iter::once(&join.left).chain(&join.right) {
        match node {
            tidb_ast::JoinNode::Table(table) => tables.extend(stored_table(table, current_db)),
            tidb_ast::JoinNode::Join(join) => tables.extend(joined_tables(join, current_db)),
            tidb_ast::JoinNode::Derived { .. } => {}
        }
    }
    tables
}

/// The tables the foreign keys of one write read or write: the children of
/// the rows it deletes or updates and the parents of the rows it stores.
#[must_use]
pub fn fk_tables(catalog: &SessionExtendedInfoSchema, (operator, spec): &FkWrite) -> Vec<(String, String)> {
    let spec = with_generated_columns(catalog, spec);
    let mut tables: Vec<_> = changed_children(catalog, operator, &spec)
        .into_iter()
        .map(|(database, table, _, _)| (database, table))
        .collect();
    if let Some(TableEntry::Kv(table)) = catalog.get_in(&spec.database, &spec.table) {
        for fk in table.read_meta().foreign_keys.iter_deref() {
            let fk = fk.read();
            if fk.version >= tidb_model::table::FK_VERSION1
                && (*operator == "Insert" || (*operator == "Update" && touches(&spec.updated_cols, &fk.cols.snapshot())))
            {
                tables.push((fk.ref_schema.lowercase().to_owned(), fk.ref_table.lowercase().to_owned()));
            }
        }
    }
    tables
}

/// The writes one write's foreign keys cascade to.
#[must_use]
pub fn fk_cascades(catalog: &SessionExtendedInfoSchema, (operator, spec): &FkWrite) -> Vec<FkWrite> {
    let spec = with_generated_columns(catalog, spec);
    changed_children(catalog, operator, &spec)
        .into_iter()
        .filter_map(|(database, table, fk, on_delete)| {
            let fk = fk.read();
            let child = FkPlanSpec { database, table, ..FkPlanSpec::default() };
            match parent_action(&fk, on_delete) {
                tidb_ast::ReferOptionType::Cascade if on_delete => Some(("Delete", child)),
                tidb_ast::ReferOptionType::Cascade | tidb_ast::ReferOptionType::SetNull => Some(("Update", FkPlanSpec {
                    updated_cols: fk.cols.snapshot().iter().map(|column| column.lowercase().to_owned()).collect(),
                    ..child
                })),
                _ => None,
            }
        })
        .collect()
}

/// The foreign keys that refer to the rows a write deletes (`true`) or
/// updates.
fn changed_children(
    catalog: &SessionExtendedInfoSchema,
    operator: &str,
    spec: &FkPlanSpec,
) -> Vec<(String, String, tidb_model::GoShared<tidb_model::table::FKInfo>, bool)> {
    let Some((on_delete, updated)) = parent_change(operator, spec) else {
        return Vec::new();
    };
    referring(catalog, &spec.database, &spec.table)
        .into_iter()
        .filter(|(_, _, fk)| on_delete || touches(updated, &fk.read().ref_cols.snapshot()))
        .map(|(database, table, fk)| (database, table, fk, on_delete))
        .collect()
}

/// The cascade statement Go's `buildFKCascadePlan` generates.
pub enum FKCascadeStmt {
    /// `GenCascadeDeleteAST`.
    Delete(tidb_ast::DeleteStmt),
    /// `GenCascadeSetNullAST` / `GenCascadeUpdateAST`.
    Update(tidb_ast::UpdateStmt),
}
