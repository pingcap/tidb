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

//! Go `ddl/constraint.go`: adding, dropping and altering CHECK constraints.

use super::add_index::action_step;
use super::executor_alter::{Executor, ExecutorResult};
use super::rollingback::{rolling_back_add_constraint, rolling_back_alter_constraint};
use super::table::{
    finish_table_job, finish_without_version, job_args, update_table_and_finish_job,
    update_version_and_table_info, update_version_and_table_info_with_check,
};
use super::*;
use crate::executor::ExecutorStore;
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;
use tidb_ddl_build::check_constraint::{
    build_constraint_info, contains_auto_increment_col, find_dependent_cols_in_expr, has_foreign_key_ref_action,
    if_check_constraint_expr_bool_type, is_supported_expr,
};
use tidb_ddl_build::create_table::set_empty_check_constraint_name;
use tidb_model::table::ConstraintInfo;

type Constraint = GoShared<ConstraintInfo>;

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `executor.CreateCheckConstraint`.
    pub(super) fn create_check_constraint(
        &mut self,
        ident: &tidb_model::Ident,
        definition: &tidb_ast::CheckConstraintDefinition,
    ) -> ExecutorResult {
        let (schema, stored) = self.get_schema_and_table_by_ident(ident)?;
        let (mut job, constraint) = {
            let stored = stored.read();
            if let Some(name) = &definition.name {
                if stored.find_constraint_info_by_name(&name.go_to_lower()).is_some() {
                    return Err(tidb_dbterror::ERR_CHECK_CONSTRAINT_DUP_NAME
                        .gen_with_stack_by_args(&[name.go_to_lower().into()])
                        .into());
                }
            }
            // Allocate the temporary constraint name for
            // dependency-check-error-output below.
            let mut constr_names = stored
                .constraints
                .iter_deref()
                .map(|existing| existing.read().name.lowercase().to_owned())
                .collect();
            let mut name = std::borrow::Cow::Borrowed(definition.name.as_deref().unwrap_or_default());
            set_empty_check_constraint_name(stored.name.lowercase(), &mut constr_names, std::iter::once(&mut name));
            // Check expression if supported.
            let expr = &definition.expression;
            is_supported_expr(&name, expr)?;
            let depended_cols = find_dependent_cols_in_expr(expr);
            for col in &depended_cols {
                if stored.find_public_column_by_name(col).is_none() {
                    // The table constraint depended on a non-existed column.
                    return Err(tidb_dbterror::ERR_BAD_FIELD
                        .gen_with_stack_by_args(&[
                            col.as_str().into(),
                            format!("check constraint {name} expression").into(),
                        ])
                        .into());
                }
            }
            // Check auto-increment column.
            if contains_auto_increment_col(&depended_cols, &stored) {
                return Err(tidb_dbterror::ERR_CHECK_CONSTRAINT_REFERS_AUTO_INCREMENT_COLUMN
                    .gen_with_stack_by_args(&[name.as_ref().into()])
                    .into());
            }
            // Check foreign key.
            has_foreign_key_ref_action(&stored.foreign_keys, &[], &name, &depended_cols)?;
            let context = self.context.metabuild_context();
            let constraint = build_constraint_info(
                &context,
                &stored,
                &depended_cols,
                &name,
                expr,
                definition.enforced,
                false,
                SchemaState::NONE,
            )?;
            // Check if the expression is bool type.
            if_check_constraint_expr_bool_type(&context, &constraint, expr, &stored)?;
            (self.table_job(ActionType::ACTION_ADD_CHECK_CONSTRAINT, &schema, &stored), constraint)
        };
        job.priority = self.context.ddl_reorg_priority();
        self.do_ddl_job2(
            job,
            JobArgsValue::AddCheckConstraint(Some(GoShared::new(AddCheckConstraintArgs {
                constraint: GoField::new(Some(GoShared::new(constraint))),
            }))),
        )
    }

    /// Go `executor.DropCheckConstraint`.
    pub(super) fn drop_check_constraint(&mut self, ident: &tidb_model::Ident, name: &str) -> ExecutorResult {
        self.change_check_constraint(ident, name, ActionType::ACTION_DROP_CHECK_CONSTRAINT, false)
    }

    /// Go `executor.AlterCheckConstraint`.
    pub(super) fn alter_check_constraint(
        &mut self,
        ident: &tidb_model::Ident,
        name: &str,
        enforced: bool,
    ) -> ExecutorResult {
        self.change_check_constraint(ident, name, ActionType::ACTION_ALTER_CHECK_CONSTRAINT, enforced)
    }

    /// The job of `action` on the table's check constraint `name`.
    fn change_check_constraint(
        &mut self,
        ident: &tidb_model::Ident,
        name: &str,
        action: ActionType,
        enforced: bool,
    ) -> ExecutorResult {
        let (schema, stored) = self.get_schema_and_table_by_ident(ident)?;
        let (job, constraint_name) = {
            let stored = stored.read();
            let constraint = stored
                .constraints
                .iter_deref()
                .find(|constraint| constraint.read().name.lowercase() == name.go_to_lower())
                .ok_or_else(|| tidb_dbterror::ERR_CONSTRAINT_NOT_FOUND.gen_with_stack_by_args(&[name.into()]))?;
            let constraint_name = constraint.read().name.clone();
            (self.table_job(action, &schema, &stored), constraint_name)
        };
        self.do_ddl_job2(
            job,
            JobArgsValue::CheckConstraint(Some(GoShared::new(CheckConstraintArgs {
                constraint_name: GoField::new(constraint_name),
                enforced: GoField::new(enforced),
            }))),
        )
    }
}

/// Go `worker.onAddCheckConstraint`.
pub(super) fn on_add_check_constraint(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    // Handle the rolling back job.
    if active.job.is_rollingback() {
        return rolling_back_add_constraint(txn, active);
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/errorBeforeDecodeArgs").is_some_and(|val| val.bool()) {
        return Err(DdlPlanError::plain_refusal("occur an error before decode args"));
    }
    let (mut info, in_meta, in_job) = check_add_check_constraint(txn, active)?;
    let constraint = match in_meta {
        Some(constraint) => constraint,
        None => {
            // It's first time to run add constraint job, so there is no
            // constraint info in meta. The job's own object goes into the
            // table, so the state it gets there is encoded with the arguments.
            in_job.write().id = allocate_constraint_id(&mut info);
            // Reset constraint name according to real-time constraints name at
            // this point.
            set_name_for_constraint_info(&info, &in_job);
            // Double check the constraint dependency.
            {
                let constraint = in_job.read();
                for dependency in &constraint.constraint_cols {
                    if info.find_public_column_by_name(dependency.lowercase()).is_none() {
                        // The table constraint depended on a non-existed column.
                        return Err(tidb_dbterror::ERR_TABLE_CHECK_CONSTRAINT_REFER_UNKNOWN
                            .gen_with_stack_by_args(&[
                                constraint.name.original().into(),
                                dependency.original().into(),
                            ])
                            .into());
                    }
                }
            }
            info.constraints.push_handle_go(Some(in_job.clone()));
            in_job
        }
    };

    // If not enforced, add it directly.
    if !constraint.read().enforced {
        constraint.write().state = SchemaState::PUBLIC;
        return update_table_and_finish_job(txn, active, info);
    }
    let state = constraint.read().state;
    match state {
        SchemaState::NONE => {
            step_to(txn, active, info, &constraint, SchemaState::WRITE_ONLY)
        }
        SchemaState::WRITE_ONLY => {
            step_to(txn, active, info, &constraint, SchemaState::WRITE_REORGANIZATION)
        }
        SchemaState::WRITE_REORGANIZATION => {
            verify_or_roll_back(txn, active, &info, &constraint)?;
            constraint.write().state = SchemaState::PUBLIC;
            update_table_and_finish_job(txn, active, info)
        }
        state => Err(tidb_dbterror::ERR_INVALID_DDL_STATE
            .gen_with_stack_by_args(&["constraint".into(), schema_state_arg(state)])
            .into()),
    }
}

/// Go `checkAddCheckConstraint`: the table, the constraint it stores already,
/// and the job's.
pub(super) fn check_add_check_constraint(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
) -> Result<(TableInfo, Option<Constraint>, Constraint), DdlPlanError> {
    let info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    let args = job_args(active, tidb_model::get_add_check_constraint_args)?;
    let in_job = args
        .read()
        .constraint
        .get()
        .ok_or_else(|| DdlPlanError::Encode("ADD CHECK job has nil constraint".to_owned()))?;

    // Do the double-check with constraint existence.
    let in_meta = info.find_constraint_info_by_name(in_job.read().name.lowercase());
    if in_meta.as_ref().is_some_and(|constraint| constraint.read().state == SchemaState::PUBLIC) {
        // We already have a constraint with the same constraint name.
        let error = tidb_infoschema::infoschema_errors::ERR_COLUMN_EXISTS
            .gen_with_stack_by_args(&[in_job.read().name.original().into()]);
        return Err(cancel_ddl_job(active, error));
    }
    // If not, that means constraint was in intermediate state.
    table::check_constraint_names_not_exists(txn, active, std::slice::from_ref(&in_job))?;
    Ok((info, in_meta, in_job))
}

/// Go `onDropCheckConstraint`.
pub(super) fn on_drop_check_constraint(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let (mut info, constraint) = check_drop_check_constraint(txn, active)?;
    let state = constraint.read().state;
    match state {
        SchemaState::PUBLIC => step_to(txn, active, info, &constraint, SchemaState::WRITE_ONLY),
        SchemaState::WRITE_ONLY => {
            // A write-only constraint still checks the newly inserted data, so
            // the dependent column shouldn't be dropped even in this
            // intermediate state.
            constraint.write().state = SchemaState::NONE;
            remove_constraint(&mut info, &constraint);
            let write = update_version_and_table_info(txn, active, &mut info, true)?;
            Ok(finish_table_job(active, JobState::DONE, SchemaState::NONE, write, info))
        }
        _ => Err(tidb_dbterror::ERR_INVALID_DDL_JOB
            .gen_with_stack_by_args(&["constraint".into(), schema_state_arg(info.state)])
            .into()),
    }
}

/// Go `checkDropCheckConstraint`.
pub(super) fn check_drop_check_constraint(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
) -> Result<(TableInfo, Constraint), DdlPlanError> {
    let (info, constraint, _) = check_alter_check_constraint(txn, active)?;
    Ok((info, constraint))
}

/// Go `worker.onAlterCheckConstraint`.
pub(super) fn on_alter_check_constraint(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    if active.job.is_rollingback() {
        return rolling_back_alter_constraint(txn, active);
    }
    let (mut info, constraint, enforced) = check_alter_check_constraint(txn, active)?;
    let state = constraint.read().state;
    // Current State is desired.
    if state == SchemaState::PUBLIC && constraint.read().enforced == enforced {
        return Ok(finish_without_version(active, info));
    }
    if enforced {
        // Enforced will fetch table data and check the constraint.
        match state {
            SchemaState::PUBLIC => {
                constraint.write().enforced = enforced;
                return step_to(txn, active, info, &constraint, SchemaState::WRITE_REORGANIZATION);
            }
            SchemaState::WRITE_REORGANIZATION => {
                return step_to(txn, active, info, &constraint, SchemaState::WRITE_ONLY);
            }
            SchemaState::WRITE_ONLY => {
                verify_or_roll_back(txn, active, &info, &constraint)?;
                constraint.write().state = SchemaState::PUBLIC;
            }
            // Go's switch has no default: the job stays as it is.
            _ => return Ok(action_step(job_only_write(active.job.id, Vec::new()))),
        }
    } else {
        constraint.write().enforced = enforced;
    }
    let write = update_version_and_table_info_with_check(txn, active, &mut info, &mut [], true)?;
    Ok(finish_table_job(active, JobState::DONE, SchemaState::PUBLIC, write, info))
}

/// Go `checkAlterCheckConstraint`: the table, its constraint, and whether the
/// job enforces it.
pub(super) fn check_alter_check_constraint(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
) -> Result<(TableInfo, Constraint, bool), DdlPlanError> {
    let info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    let args = job_args(active, tidb_model::get_check_constraint_args)?;
    let args = args.read();
    let name = args.constraint_name.get();
    // Do the double check with constraint existence.
    let Some(constraint) = info.find_constraint_info_by_name(name.lowercase()) else {
        let error = tidb_dbterror::ERR_CONSTRAINT_NOT_FOUND.gen_with_stack_by_args(&[name.original().into()]);
        return Err(cancel_ddl_job(active, error));
    };
    Ok((info, constraint, args.enforced.get()))
}

/// Publishes the constraint in its next state, and the job with it.
fn step_to(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    mut info: TableInfo,
    constraint: &Constraint,
    state: SchemaState,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    active.job.schema_state = state;
    constraint.write().state = state;
    update_version_and_table_info_with_check(txn, active, &mut info, &mut [], true).map(action_step)
}

/// Takes `constraint` out of the table's.
pub(super) fn remove_constraint(info: &mut TableInfo, constraint: &Constraint) {
    let name = constraint.read().name.lowercase().to_owned();
    let mut kept = info.constraints.handles();
    kept.retain(|kept| kept.as_ref().is_none_or(|kept| kept.read().name.lowercase() != name));
    info.constraints = GoSharedPointerSlice::from_handles(kept);
}

/// Go `allocateConstraintID`.
fn allocate_constraint_id(info: &mut TableInfo) -> i64 {
    info.max_constraint_id += 1;
    info.max_constraint_id
}

/// Go `setNameForConstraintInfo`: a constraint without a name gets the first
/// free `<table>_chk_<n>`.
fn set_name_for_constraint_info(info: &TableInfo, constraint: &Constraint) {
    if !constraint.read().name.original().is_empty() {
        return;
    }
    let name = (1_u64..)
        .map(|n| format!("{}_chk_{n}", info.name.lowercase()))
        .find(|name| info.find_constraint_info_by_name(name).is_none())
        .expect("a table has a free constraint name");
    constraint.write().name = CiString::new(name);
}

/// The two steps that enforce a constraint over the stored rows: a row it
/// refuses rolls the job back.
fn verify_or_roll_back(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    info: &TableInfo,
    constraint: &Constraint,
) -> Result<(), DdlPlanError> {
    let verified = verify_remain_records_for_check_constraint(txn, active, info, constraint);
    if let Err(error) = &verified {
        if error.equal(&tidb_dbterror::ERR_CHECK_CONSTRAINT_IS_VIOLATED) {
            active.job.state = JobState::ROLLINGBACK;
        }
    }
    verified
}

/// Go `worker.verifyRemainRecordsForCheckConstraint`: one restricted query, on
/// a session of the worker's pool, for a stored row that the constraint's own
/// expression refuses.
fn verify_remain_records_for_check_constraint(
    txn: &mut JobTxn<'_>,
    active: &ActiveDdlJob,
    info: &TableInfo,
    constraint: &Constraint,
) -> Result<(), DdlPlanError> {
    // Inject a fail-point to skip the remaining records check.
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockVerifyRemainDataSuccess").is_some_and(|val| val.bool()) {
        return Ok(());
    }
    let database = job_schema(txn, active.job.schema_id)?.ok_or_else(table::err_database_not_exists)?;
    let sql = format!(
        "select 1 from `{}`.`{}` where not {} limit 1",
        database.read().name.lowercase(),
        info.name.lowercase(),
        constraint.read().expr_string,
    );
    let rows = txn
        .session()
        .pool
        .exec_restricted_sql(&sql)
        .map_err(|error| DdlPlanError::from(tidb_ddl_build::foreign_key::refusal(error)))?;
    if !rows.is_empty() {
        return Err(tidb_dbterror::ERR_CHECK_CONSTRAINT_IS_VIOLATED
            .gen_with_stack_by_args(&[constraint.read().name.lowercase().into()])
            .into());
    }
    Ok(())
}
