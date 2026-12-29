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

//! ADD FOREIGN KEY as Go runs it: the executor's `CreateForeignKey` checks
//! the key against the original table and queues an `ActionAddForeignKey`
//! job, after a `createIndex` sub-job when no index covers the key's columns
//! (which makes even a single statement a multi-schema change). The owner's
//! `onCreateForeignKey` adds the key write-only, checks the existing rows,
//! and publishes it; rows that break it roll the job back through
//! `dropForeignKey`.

use super::add_index::{action_step, AddIndexReorg, ReorgOutcome, ReorgStageRequest};
use super::table::{finish_table_job, job_args, update_version_and_table_info};
use super::executor_alter::{Executor, ExecutorResult};
use super::multi_schema_change_planner::{MultiSchemaBuildCtx, MultiSchemaPlanner};
use super::*;
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;
use crate::executor::ExecutorStore;
use tidb_model::Ident;

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `executor.CreateForeignKey`: the `createIndex` job when no index
    /// covers the key's columns, then the key's own. A standalone key and its
    /// supporting index must commit together, as one multi-schema change.
    pub(super) fn create_foreign_key(
        &mut self,
        ident: &Ident,
        definition: &tidb_ast::ForeignKeyConstraintDefinition,
    ) -> ExecutorResult {
        let catalog = self.info_schema()?;
        let (schema, stored) = self.get_schema_and_table_by_ident(ident)?;
        let (schema_name, table_name) = (ident.schema.original(), ident.name.original());
        let created = create_foreign_key(
            &catalog,
            schema_name,
            &stored.read(),
            definition.name.as_deref().unwrap_or_default(),
            definition,
            self.context,
        )?;
        let fk = created.fk;
        let standalone = self.bctx.is_none();
        if created.needs_index {
            self.bctx
                .get_or_insert_with(|| MultiSchemaBuildCtx::new(MultiSchemaPlanner::new(stored.clone())));
            // Go `createIndex(ctx, ti, IndexKeyTypeNone, fkInfo.Name, ...)`, one
            // key part per key column without a prefix.
            self.create_index(&tidb_ast::CreateIndexStmt {
                kind: tidb_ast::IndexKind::Ordinary,
                if_not_exists: false,
                name: fk.name.original().to_owned(),
                table: tidb_ast::name_path([schema_name, table_name]),
                parts: fk
                    .cols
                    .snapshot()
                    .iter()
                    .map(|column| tidb_ast::IndexPart::column(column.original()))
                    .collect(),
                options: Default::default(),
                online: Default::default(),
            })?;
        }
        let mut job = self.table_job(ActionType::ACTION_ADD_FOREIGN_KEY, &schema, &stored.read());
        job.involving_schema_info = GoSharedSlice::from_vec(vec![
            tidb_model::InvolvingSchemaInfo {
                database: job.schema_name.clone(),
                table: job.table_name.clone(),
                ..tidb_model::InvolvingSchemaInfo::default()
            },
            tidb_model::InvolvingSchemaInfo {
                database: fk.ref_schema.lowercase().to_owned().into(),
                table: fk.ref_table.lowercase().to_owned().into(),
                mode: tidb_model::InvolvingSchemaInfoMode::SHARED,
                ..tidb_model::InvolvingSchemaInfo::default()
            },
        ]);
        let fk_check = self.context.foreign_key_checks();
        self.submit_or_collect(
            job,
            JobArgsValue::AddForeignKey(Some(GoShared::new(tidb_model::AddForeignKeyArgs {
                fk_info: Some(GoShared::new(fk)),
                fk_check,
            }))),
        )?;
        if standalone {
            self.submit_multi_schema_change(ident)?;
        }
        Ok(())
    }
}

/// Go `checkAddForeignKeyValidInOwner`.
fn check_add_foreign_key_valid_in_owner(
    catalog: &SessionExtendedInfoSchema,
    schema: &str,
    info: &TableInfo,
    fk: &tidb_model::table::FKInfo,
    fk_check: bool,
) -> Result<(), DdlPlanError> {
    // Go `checkFKDupName`.
    if info
        .foreign_keys
        .iter_deref()
        .any(|existing| existing.read().name.lowercase() == fk.name.lowercase())
    {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_FK_DUP_NAME,
            format!(
                "Duplicate foreign key constraint name '{}'",
                fk.name.original()
            ),
        ));
    }
    if !tidb_vardef::ENABLE_FOREIGN_KEY.load(std::sync::atomic::Ordering::SeqCst) {
        return Ok(());
    }
    crate::foreign_key_build::check_table_foreign_key_valid(catalog, schema, info, fk, fk_check, true)
        .map_err(DdlPlanError::Admission)?;
    // The key's columns need an index.
    let cols = fk.cols.snapshot();
    if cols.len() == 1 && info.pk_is_handle {
        if let Some(pk) = info.get_pk_col_info() {
            if pk.read().name.lowercase() == cols[0].lowercase() {
                return Ok(());
            }
        }
    }
    if tidb_model::index::find_index_by_columns_for_foreign_key(info, &info.indices, &cols)
        .is_none()
    {
        return Err(DdlPlanError::plain_refusal(format!(
                "Failed to add the foreign key constraint. Missing index for '{}' foreign key columns in the table '{}'",
                fk.name.original(),
                info.name.original()
            ),
        ));
    }
    Ok(())
}

/// Go `onCreateForeignKey`.
pub(super) fn on_create_foreign_key(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    outcome: Option<&ReorgOutcome>,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let mut info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    let args = job_args(active, tidb_model::get_add_foreign_key_args)?;
    let (fk, fk_check) = {
        let args = args.read();
        let fk = args
            .fk_info
            .clone()
            .ok_or_else(|| DdlPlanError::Encode("ADD FOREIGN KEY job has no key".to_owned()))?;
        (fk, args.fk_check)
    };
    if active.job.is_rollingback() {
        let name = fk.read().name.clone();
        return drop_foreign_key(txn, active, info, &name);
    }
    let schema = active.job.schema_name.to_string();
    let last = |info: &TableInfo| info.foreign_keys.len().checked_sub(1);
    match active.job.schema_state {
        SchemaState::NONE => {
            check_add_foreign_key_valid_in_owner(catalog, &schema, &info, &fk.read(), fk_check)
                .map_err(|error| cancel_ddl_job(active, error))?;
            // Go mutates the arguments' key and appends it, so the
            // re-encoded arguments carry its state and id.
            {
                let mut fk = fk.write();
                fk.state = SchemaState::WRITE_ONLY;
                // Go `allocateFKIndexID`.
                info.max_foreign_key_id += 1;
                fk.id = info.max_foreign_key_id;
            }
            info.foreign_keys.push_go(fk.read().clone_like_go());
            let write = update_version_and_table_info(txn, active, &mut info, true)?;
            active.job.schema_state = SchemaState::WRITE_ONLY;
            Ok(action_step(write))
        }
        SchemaState::WRITE_ONLY => {
            // Go `onCreateForeignKey`: `delayForAsyncCommit` before the
            // write-only constraint check, once per visit of this state.
            if outcome.is_none() {
                crate::delay_for_async_commit();
            }
            if fk_check {
                match ReorgOutcome::checked(outcome, active.job.id) {
                    None => {
                        let check = foreign_key_check(&schema, &info, &fk);
                        return Ok(check_request(active, &info, check));
                    }
                    Some(Some(error)) => {
                        active.job.state = JobState::ROLLINGBACK;
                        return Err(reorg_failure(error.code, &error.message, error.identity));
                    }
                    Some(None) => {}
                }
            }
            // Go `onCreateForeignKey`, after the write-only constraint check.
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterCheckForeignKeyConstrain", &mut ());
            if let Some(last) = last(&info) {
                info.foreign_keys.get(last).expect("in range").write().state =
                    SchemaState::WRITE_REORGANIZATION;
            }
            let write = update_version_and_table_info(txn, active, &mut info, true)?;
            active.job.schema_state = SchemaState::WRITE_REORGANIZATION;
            Ok(action_step(write))
        }
        SchemaState::WRITE_REORGANIZATION => {
            if active.job.is_revertible_sub_job() {
                active.job.mark_non_revertible();
                return Ok(action_step(job_only_write(active.job.id, Vec::new())));
            }
            // Other foreign keys may have been staged since this one was
            // added.
            let name = fk.read().name.clone();
            let Some(stored) = tidb_model::table::find_fk_info_by_name(&info.foreign_keys, name.lowercase()) else {
                return Err(cancel_ddl_job(active, foreign_key_not_exists(&name)));
            };
            stored.write().state = SchemaState::PUBLIC;
            let write = update_version_and_table_info(txn, active, &mut info, true)?;
            active.job.schema_state = SchemaState::PUBLIC;
            Ok(finish_table_job(active, JobState::DONE, SchemaState::PUBLIC, write, info))
        }
        state => Err(DdlPlanError::from(
            tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                FormatArg::from("foreign key"),
                schema_state_arg(state),
            ]),
        )),
    }
}

/// Go `checkForeignKeyConstrain`'s arguments: the job's schema, the child's
/// name and the key, as the table now holds it.
fn foreign_key_check(
    schema: &str,
    info: &TableInfo,
    fk: &GoShared<tidb_model::table::FKInfo>,
) -> ForeignKeyCheck {
    ForeignKeyCheck {
        schema: schema.to_owned(),
        table: info.name.lowercase().to_owned(),
        foreign_key: Box::new(fk.read().clone_like_go()),
    }
}

/// Go `checkForeignKeyConstrain`: one restricted query for a child row whose
/// key has no parent row.
///
/// # Errors
///
/// `ErrNoReferencedRow2` naming the key, or the query's own error.
pub fn check_foreign_key_constrain(
    pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    check: &ForeignKeyCheck,
) -> Result<(), tidb_terror::MysqlError> {
    use tidb_sqlescape::SqlArg;
    let fk = &check.foreign_key;
    let cols = fk.cols.snapshot();
    let ref_cols = fk.ref_cols.snapshot();
    let mut sql = String::from("select 1 from %n.%n as c where ");
    let mut params = vec![
        SqlArg::String(check.schema.as_bytes()),
        SqlArg::String(check.table.as_bytes()),
    ];
    for (i, col) in cols.iter().enumerate() {
        sql.push_str(if i == 0 { "c.%n is not null" } else { " and c.%n is not null" });
        params.push(SqlArg::String(col.lowercase().as_bytes()));
    }
    // Use a correlated NOT EXISTS anti-join instead of NOT IN. If the
    // referenced key contains NULL, NOT IN can evaluate to UNKNOWN for an
    // orphan child row, so the child row would not be reported as a
    // constraint violation.
    sql.push_str(" and not exists (select 1 from %n.%n as r where ");
    params.push(SqlArg::String(fk.ref_schema.lowercase().as_bytes()));
    params.push(SqlArg::String(fk.ref_table.lowercase().as_bytes()));
    for (i, ref_col) in ref_cols.iter().enumerate() {
        if i > 0 {
            sql.push_str(" and ");
        }
        sql.push_str("r.%n = c.%n");
        params.push(SqlArg::String(ref_col.lowercase().as_bytes()));
        params.push(SqlArg::String(cols[i].lowercase().as_bytes()));
    }
    sql.push_str(") limit 1");
    let rows = pool.exec_restricted_sql_with(&sql, &params)?;
    if !rows.is_empty() {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_NO_REFERENCED_ROW2
                .gen_with_stack_by_args(&[fk.string(&check.schema, &check.table).into()]),
        ));
    }
    Ok(())
}

fn check_request(
    active: &tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &TableInfo,
    check: ForeignKeyCheck,
) -> PersistedDdlActionStep {
    PersistedDdlActionStep {
        write: job_only_write(active.job.id, Vec::new()),
        update_raw_args: false,
        run_error: None,
        reorg: Some(AddIndexReorg {
            job_id: active.job.id,
            schema_name: active.job.schema_name.clone(),
            query: active.job.query.clone(),
            priority: active.job.priority,
            stage: ReorgStageRequest::CheckForeignKey(Box::new(check)),
            table: Box::new(info.clone_like_go()),
            index_ids: Vec::new(),
            merging: false,
            physical_ids: Vec::new(),
            batch_size: 1,
            concurrency: 1,
            session_vars: tidb_ddl_build::session_pool::ReorgSessionVars::of_job(&active.job),
            row_count: active.job.row_count,
            column: None,
            sub_job: add_index::reorg_sub_job(&active.job),
            clean_up_global_index: false,
            partition_phase: None,
            schema_id: active.job.schema_id,
            metric: crate::backfill_metrics::JobMetricInfo::of(&active.job),
        }),
    }
}

/// Go `infoschema.ErrForeignKeyNotExists`.
fn foreign_key_not_exists(name: &CiString) -> TerrorError {
    tidb_infoschema::infoschema_errors::ERR_FOREIGN_KEY_NOT_EXISTS.gen_with_stack_by_args(&[name.original().into()])
}

/// Go `cancelAddForeignKey`: a multi-schema change rolls back in reverse
/// order, so the staged key goes before its supporting index.
pub(super) fn cancel_add_foreign_key(active: &mut ActiveDdlJob) -> Result<PersistedDdlActionStep, DdlPlanError> {
    if active.job.multi_schema_info.is_some()
        && matches!(active.job.schema_state, SchemaState::WRITE_ONLY | SchemaState::WRITE_REORGANIZATION)
    {
        active.job.state = JobState::ROLLINGBACK;
        return Err(tidb_dbterror::ERR_CANCELLED_DDL_JOB.clone().into());
    }
    rollingback::cancel_only_not_handled_job(active, SchemaState::NONE)
}

/// Go `onDropForeignKey`.
pub(super) fn on_drop_foreign_key(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    let args = job_args(active, tidb_model::get_drop_foreign_key_args)?;
    let fk_name = args.read().foreign_key_name.get();
    drop_foreign_key(txn, active, info, &fk_name)
}

/// Go `dropForeignKey`, for DROP FOREIGN KEY and an ADD FOREIGN KEY rolling
/// back.
fn drop_foreign_key(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    mut info: TableInfo,
    fk_name: &CiString,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    if tidb_model::table::find_fk_info_by_name(&info.foreign_keys, fk_name.lowercase()).is_none() {
        return Err(cancel_ddl_job(active, foreign_key_not_exists(fk_name)));
    }
    if !active.job.is_rollingback() && active.job.is_revertible_sub_job() {
        active.job.mark_non_revertible();
        return Ok(action_step(job_only_write(active.job.id, Vec::new())));
    }
    let kept = info
        .foreign_keys
        .iter_deref()
        .filter(|fk| fk.read().name.lowercase() != fk_name.lowercase())
        .map(|fk| fk.read().clone())
        .collect::<Vec<_>>();
    info.foreign_keys = kept.into();
    let write = update_version_and_table_info(txn, active, &mut info, true)?;
    let state = if active.job.is_rollingback() { JobState::ROLLBACK_DONE } else { JobState::DONE };
    Ok(finish_table_job(active, state, SchemaState::NONE, write, info))
}

/// Go `ErrForeignKeyCannotDropParent` (3730): `table` (as the statement or
/// the schema names it) is cited by `referred`.
pub(super) fn err_foreign_key_cannot_drop_parent(
    table: &str,
    referred: &tidb_model::table::ReferredFKInfo,
) -> DdlPlanError {
    coded_refusal(
        &tidb_dbterror::ERR_FOREIGN_KEY_CANNOT_DROP_PARENT,
        format!(
            "Cannot drop table '{table}' referenced by a foreign key constraint '{}' on table '{}'.",
            referred.child_fk_name.original(),
            referred.child_table.original()
        ),
    )
}

/// Go `checkDatabaseHasForeignKeyReferred`: no table of `schema_name` is cited
/// by a key from outside it. Off when `fk_check` is.
pub(super) fn check_database_has_foreign_key_referred(
    catalog: &SessionExtendedInfoSchema,
    schema_name: &str,
    fk_check: bool,
) -> Result<(), DdlPlanError> {
    if !fk_check {
        return Ok(());
    }
    // Go `is.SchemaSimpleTableInfos`: names only, no table loads under V2.
    let tables: Vec<(String, String)> = catalog
        .schema_simple_table_infos(schema_name)
        .into_iter()
        .map(|table| (schema_name.to_owned(), table.table_name.original().to_owned()))
        .collect();
    for (_, table_name) in &tables {
        if let Some(referred) = crate::foreign_key_build::check_table_has_foreign_key_referred(
            catalog,
            schema_name,
            table_name,
            &tables,
            true,
        ) {
            return Err(err_foreign_key_cannot_drop_parent(table_name, &referred));
        }
    }
    Ok(())
}

/// Go `checkDatabaseHasForeignKeyReferredInOwner`.
pub(super) fn check_database_has_foreign_key_referred_in_owner(
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
) -> Result<(), DdlPlanError> {
    if !tidb_vardef::ENABLE_FOREIGN_KEY.load(Ordering::SeqCst) {
        return Ok(());
    }
    let args = job_args(active, tidb_model::get_drop_schema_args)?;
    let fk_check = args.read().fk_check.get();
    check_database_has_foreign_key_referred(catalog, &active.job.schema_name.to_string(), fk_check)
        .map_err(|error| cancel_ddl_job(active, error))
}

/// Go `checkDropTableHasForeignKeyReferredInOwner`.
pub(super) fn check_drop_table_has_foreign_key_referred_in_owner(
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
    args: &tidb_model::DropTableArgs,
) -> Result<(), DdlPlanError> {
    if !tidb_vardef::ENABLE_FOREIGN_KEY.load(Ordering::SeqCst) {
        return Ok(());
    }
    // DROP TABLE jobs commit independently. Only a self-reference is safe to
    // ignore; another table named in the statement may survive a later job.
    let (schema, table) = (active.job.schema_name.to_string(), active.job.table_name.to_string());
    let ignored = [(schema.clone(), table.clone())];
    let referred = crate::foreign_key_build::check_table_has_foreign_key_referred(
        catalog,
        &schema,
        &table,
        &ignored,
        args.fk_check,
    );
    let Some(referred) = referred else {
        return Ok(());
    };
    let message = format!(
        "`{}`.`{}` CONSTRAINT `{}`",
        referred.child_schema.original(),
        referred.child_table.original(),
        referred.child_fk_name.original()
    );
    let error = tidb_dbterror::ERR_TRUNCATE_ILLEGAL_FOREIGN_KEY.gen_with_stack_by_args(&[message.into()]);
    Err(cancel_ddl_job(active, error))
}

/// Go `CreateForeignKey` (`executor.go`) for one ADD FOREIGN KEY, as its
/// submitter checks it against the original table.
struct CreatedForeignKey {
    fk: tidb_model::table::FKInfo,
    /// No index covers the key's columns, so `CreateForeignKey` queues a
    /// `createIndex` named after the key ahead of the key's own job.
    needs_index: bool,
}

/// The checks of Go `CreateForeignKey`: `name` is already settled, as `AlterTable` names
/// an anonymous key `fk_{MaxForeignKeyID+n}` before any spec runs.
fn create_foreign_key(
    catalog: &SessionExtendedInfoSchema,
    schema: &str,
    stored: &TableInfo,
    name: &str,
    definition: &tidb_ast::ForeignKeyConstraintDefinition,
    context: &dyn DdlSessionContext,
) -> Result<CreatedForeignKey, DdlPlanError> {
    let admission = DdlPlanError::Admission;
    // A temporary table takes no foreign key.
    if stored.temp_table_type != tidb_model::TempTableType::NONE {
        return Err(coded_refusal(
            &tidb_infoschema::infoschema_errors::ERR_CANNOT_ADD_FOREIGN,
            "Cannot add foreign key constraint",
        ));
    }
    // Go `checkFKDupName`.
    if stored
        .foreign_keys
        .iter_deref()
        .any(|fk| fk.read().name.lowercase() == name.go_to_lower())
    {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_FK_DUP_NAME,
            format!("Duplicate foreign key constraint name '{name}'"),
        ));
    }
    let ref_schema = match definition.reference.table.as_deref() {
        Some([ref_schema, _]) => ref_schema.to_string(),
        _ => schema.to_owned(),
    };
    let fk = tidb_ddl_build::foreign_key::build_fk_info(
        name,
        &definition.parts,
        &definition.reference,
        &ref_schema,
        &stored.columns,
    )
    .map_err(admission)?;
    // Go `checkAddForeignKeyValid`.
    crate::foreign_key_build::check_table_foreign_key_valid(
        catalog,
        schema,
        stored,
        &fk,
        context.foreign_key_checks(),
        false,
    )
    .map_err(admission)?;
    let needs_index = tidb_model::index::find_index_by_columns_for_foreign_key(
        stored,
        &stored.indices,
        &fk.cols.snapshot(),
    )
    .is_none();
    // Go `createIndex`'s duplicate-name check for the key's index.
    if needs_index && find_index(stored, fk.name.original()).is_some() {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_DUP_KEY_NAME.gen_with_stack_by_args(&[(fk
                .name
                .original()
                .to_owned())
            .into()]),
        ));
    }
    Ok(CreatedForeignKey { fk, needs_index })
}
