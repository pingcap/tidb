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

//! Placement policies as Go runs them: the executor checks the statement and
//! queues an `ActionCreatePlacementPolicy` (with an id from the policies' own
//! sequence, `genPlacementPolicyID`), `ActionAlterPlacementPolicy` or
//! `ActionDropPlacementPolicy` job. The owner's `onCreatePlacementPolicy`
//! creates (or, OR REPLACE, updates) it, `onAlterPlacementPolicy` updates it
//! and resends the bundles of every object that names it, and
//! `onDropPlacementPolicy` takes it through write-only and delete-only.

use super::add_index::action_step;
use super::executor_alter::{Executor, ExecutorResult};
use super::table::job_args;
use super::*;
use crate::executor::ExecutorStore;
use crate::OnExist;
use tidb_infoschema::infoschema_errors::{ERR_PLACEMENT_POLICY_EXISTS, ERR_PLACEMENT_POLICY_NOT_EXISTS};

/// Go `checkPolicyValidation`: the settings must build a bundle.
fn check_policy_validation(policy: &tidb_model::PolicyInfo) -> Result<(), DdlPlanError> {
    let settings = policy.placement_settings.as_ref().map(|settings| settings.read());
    tidb_placement::new_bundle_from_options(settings.as_deref())
        .map(|_| ())
        .map_err(|error| DdlPlanError::plain_refusal(error.to_string()))
}

/// Go `GetRangePlacementPolicyName`: the policy named by the first rule of
/// the range bundle `range_bundle_id` (`TiDB_GLOBAL` or `TiDB_META`), or
/// empty.
///
/// # Errors
/// The placement manager's.
pub fn get_range_placement_policy_name(range_bundle_id: &str) -> Result<String, String> {
    let bundle = tidb_domain_infosync::placement_manager::get_rule_bundle(range_bundle_id)?;
    let Some(rule) = bundle.rules.first() else {
        return Ok(String::new());
    };
    Ok(match rule.id.rfind("_rule_") {
        Some(pos) if pos > 0 => rule.id[..pos].to_owned(),
        _ => String::new(),
    })
}

/// Go `checkPlacementPolicyNotInUseFromRange`: neither special range uses
/// the policy.
fn check_placement_policy_not_in_use_from_range(policy: &tidb_model::PolicyInfo) -> Result<(), DdlPlanError> {
    for range_bundle_id in [
        tidb_placement::TIDB_BUNDLE_RANGE_PREFIX_FOR_GLOBAL,
        tidb_placement::TIDB_BUNDLE_RANGE_PREFIX_FOR_META,
    ] {
        let policy_name = get_range_placement_policy_name(range_bundle_id)
            .map_err(|error| DdlPlanError::Admission(DdlAdmissionError::plain(error)))?;
        if policy_name == policy.name.lowercase() {
            return Err(policy_in_use(policy));
        }
    }
    Ok(())
}

fn policy_in_use(policy: &tidb_model::PolicyInfo) -> DdlPlanError {
    coded_refusal(
        &tidb_dbterror::ERR_PLACEMENT_POLICY_IN_USE,
        format!("Placement policy '{}' is still in use", policy.name.original()),
    )
}

/// Whether a database, table or partition refers to `policy`, by its id.
fn refers(reference: &Option<GoShared<tidb_model::PolicyRefInfo>>, policy: &tidb_model::PolicyInfo) -> bool {
    reference.as_ref().is_some_and(|reference| reference.read().id == policy.id)
}

/// Go `CheckPlacementPolicyNotInUseFromInfoSchema`: no database, table or
/// partition may still refer to the policy.
fn check_placement_policy_not_in_use_from_info_schema(
    catalog: &SessionExtendedInfoSchema,
    policy: &tidb_model::PolicyInfo,
) -> Result<(), DdlPlanError> {
    if catalog.stored_schemas().iter().any(|database| refers(&database.read().placement_policy_ref, policy)) {
        return Err(policy_in_use(policy));
    }
    for (_, tables) in catalog.list_tables_with_special_attribute(super::placement_policy_attribute) {
        for table in tables {
            check_placement_policy_not_used_by_table(&table.read(), policy)?;
        }
    }
    Ok(())
}

/// Go `checkPlacementPolicyNotUsedByTable`.
fn check_placement_policy_not_used_by_table(
    table: &tidb_model::TableInfo,
    policy: &tidb_model::PolicyInfo,
) -> Result<(), DdlPlanError> {
    if refers(&table.placement_policy_ref, policy) {
        return Err(policy_in_use(policy));
    }
    let Some(partition) = &table.partition else { return Ok(()) };
    let definitions = partition.read().definitions.snapshot();
    if definitions.iter().any(|definition| refers(&definition.placement_policy_ref, policy)) {
        return Err(policy_in_use(policy));
    }
    Ok(())
}

/// Go `buildPolicyInfo`.
fn build_policy_info(
    name: CiString,
    options: &[tidb_ast::PlacementOption],
) -> Result<tidb_model::PolicyInfo, DdlAdmissionError> {
    Ok(tidb_model::PolicyInfo {
        placement_settings: Some(GoShared::new(placement_settings_from_options(options)?)),
        id: 0,
        name,
        state: SchemaState::NONE,
    })
}

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `checkIgnorePlacementDDL`: under `tidb_placement_mode = 'IGNORE'` a
    /// placement statement changes nothing and notes so.
    pub(super) fn check_ignore_placement_ddl(&self) -> bool {
        let ignored = self.context.placement_mode_ignore();
        if ignored {
            self.context.append_sql_warn(placement_ignored_note());
        }
        ignored
    }

    /// Go `handleTablePlacement`: the table's and its partitions' references
    /// resolved, or, under `tidb_placement_mode = 'IGNORE'`, removed with a
    /// note.
    pub(super) fn handle_table_placement(&mut self, info: &mut TableInfo) -> ExecutorResult {
        if self.context.placement_mode_ignore() {
            if remove_table_placement(info) {
                self.context.append_sql_warn(placement_ignored_note());
            }
            return Ok(());
        }
        let snapshot = self.snapshot()?;
        info.placement_policy_ref = check_and_normalize_placement_policy(snapshot, info.placement_policy_ref.take())?;
        if let Some(partition) = info.partition.as_ref() {
            let definitions = partition.read().definitions.snapshot();
            for (index, definition) in definitions.iter().enumerate() {
                let resolved =
                    check_and_normalize_placement_policy(snapshot, definition.placement_policy_ref.clone())?;
                partition.read().definitions.update(index, |definition| {
                    definition.placement_policy_ref = resolved;
                });
            }
        }
        Ok(())
    }

    /// Go `handleDatabasePlacement`: under `tidb_placement_mode = 'IGNORE'`
    /// the reference is dropped with a note; otherwise it is resolved.
    pub(super) fn handle_database_placement(&mut self, info: &mut DBInfo) -> ExecutorResult {
        if info.placement_policy_ref.is_some() && self.check_ignore_placement_ddl() {
            info.placement_policy_ref = None;
        }
        info.placement_policy_ref =
            check_and_normalize_placement_policy(self.snapshot()?, info.placement_policy_ref.take())?;
        Ok(())
    }

    /// The `action` job on the placement policy `name`.
    fn placement_policy_job(
        &mut self,
        action: ActionType,
        name: &CiString,
        args: tidb_model::PlacementPolicyArgs,
    ) -> ExecutorResult {
        let mut job = session_job(self.context, action);
        job.schema_id = args.policy_id;
        job.schema_name = name.lowercase().into();
        job.involving_schema_info = GoSharedSlice::from_vec(vec![tidb_model::InvolvingSchemaInfo {
            policy: name.lowercase().into(),
            ..tidb_model::InvolvingSchemaInfo::default()
        }]);
        self.do_ddl_job2(job, JobArgsValue::PlacementPolicy(Some(GoShared::new(args))))
    }

    /// Go `executor.CreatePlacementPolicy`.
    pub(crate) fn create_placement_policy(&mut self, stmt: &tidb_ast::CreatePlacementPolicyStmt) -> ExecutorResult {
        if self.check_ignore_placement_ddl() {
            return Ok(());
        }
        if stmt.or_replace && stmt.if_not_exists {
            return Err(tidb_dbterror::ERR_WRONG_USAGE
                .gen_with_stack_by_args(&["OR REPLACE".into(), "IF NOT EXISTS".into()])
                .into());
        }
        let policy = build_policy_info(CiString::new(stmt.name.as_str()), &stmt.options)?;
        let on_exist = if stmt.or_replace {
            OnExist::Replace
        } else {
            OnExist::if_not_exists(stmt.if_not_exists)
        };
        self.create_placement_policy_with_info(policy, on_exist)
    }

    /// Go `executor.CreatePlacementPolicyWithInfo`.
    pub(crate) fn create_placement_policy_with_info(
        &mut self,
        mut policy: tidb_model::PolicyInfo,
        on_exist: OnExist,
    ) -> ExecutorResult {
        if self.check_ignore_placement_ddl() {
            return Ok(());
        }
        let name = policy.name.clone();
        if name.lowercase() == "default" {
            return Err(tidb_infoschema::infoschema_errors::ERR_RESERVED_SYNTAX
                .gen_with_stack_by_args(&[name.original().into()])
                .into());
        }
        // Check policy existence.
        if on_exist != OnExist::Replace && find_policy(self.snapshot()?, name.original())?.is_some() {
            let error = ERR_PLACEMENT_POLICY_EXISTS.gen_with_stack_by_args(&[name.original().into()]);
            if on_exist == OnExist::Error {
                return Err(error.into());
            }
            self.context.append_sql_warn(crate::real_tikv_ddl::ddl_note(error));
            return Ok(());
        }
        check_policy_validation(&policy)?;
        // The id comes from the policies' own sequence at submission
        // (Go `genPlacementPolicyID`).
        policy.id = 0;
        self.placement_policy_job(
            ActionType::ACTION_CREATE_PLACEMENT_POLICY,
            &name,
            tidb_model::PlacementPolicyArgs {
                policy: Some(GoShared::new(policy)),
                replace_on_exist: on_exist == OnExist::Replace,
                ..tidb_model::PlacementPolicyArgs::default()
            },
        )
    }

    /// Go `executor.AlterPlacementPolicy`.
    pub(crate) fn alter_placement_policy(&mut self, stmt: &tidb_ast::AlterPlacementPolicyStmt) -> ExecutorResult {
        if self.check_ignore_placement_ddl() {
            return Ok(());
        }
        // Check policy existence.
        let found = find_policy(self.snapshot()?, &stmt.name)?
            .ok_or_else(|| ERR_PLACEMENT_POLICY_NOT_EXISTS.gen_with_stack_by_args(&[stmt.name.as_str().into()]))?;
        let policy = build_policy_info(found.name, &stmt.options)?;
        check_policy_validation(&policy)?;
        let name = policy.name.clone();
        self.placement_policy_job(
            ActionType::ACTION_ALTER_PLACEMENT_POLICY,
            &name,
            tidb_model::PlacementPolicyArgs {
                policy: Some(GoShared::new(policy)),
                policy_id: found.id,
                ..tidb_model::PlacementPolicyArgs::default()
            },
        )
    }

    /// Go `executor.DropPlacementPolicy`.
    pub(crate) fn drop_placement_policy(&mut self, stmt: &tidb_ast::DropPlacementPolicyStmt) -> ExecutorResult {
        if self.check_ignore_placement_ddl() {
            return Ok(());
        }
        // Check policy existence.
        let Some(found) = find_policy(self.snapshot()?, &stmt.name)? else {
            let error = ERR_PLACEMENT_POLICY_NOT_EXISTS.gen_with_stack_by_args(&[stmt.name.as_str().into()]);
            if !stmt.if_exists {
                return Err(error.into());
            }
            self.context.append_sql_warn(crate::real_tikv_ddl::ddl_note(error));
            return Ok(());
        };
        check_placement_policy_not_in_use_from_info_schema(&*self.info_schema()?, &found)?;
        let name = CiString::new(stmt.name.as_str());
        self.placement_policy_job(
            ActionType::ACTION_DROP_PLACEMENT_POLICY,
            &name,
            tidb_model::PlacementPolicyArgs {
                policy_name: name.clone(),
                policy_id: found.id,
                ..tidb_model::PlacementPolicyArgs::default()
            },
        )
    }
}

/// Go `genPlacementPolicyID`, set on a CREATE PLACEMENT POLICY job before
/// it is queued.
pub fn gen_placement_policy_id(spec: &tidb_ddl_jobsubmit::JobSpec, id: i64) {
    if let JobArgsValue::PlacementPolicy(Some(args)) = &spec.args {
        if let Some(policy) = &args.read().policy {
            policy.write().id = id;
        }
    }
}

/// Go `checkPlacementPolicyExistAndCancelNonExistJob`.
pub(super) fn check_placement_policy_exist_and_cancel_non_exist_job<S: MetaSnapshot>(
    snapshot: &mut S,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    policy_id: i64,
) -> Result<tidb_model::PolicyInfo, DdlPlanError> {
    let stored = snapshot
        .get(&key::policy_kv_key(policy_id))?
        .map(|bytes| value::parse_policy_info(&bytes))
        .transpose()
        .map_err(|error| DdlPlanError::Encode(error.to_string()))?;
    stored.ok_or_else(|| {
        cancel_ddl_job(
            active,
            coded_refusal(
                &tidb_infoschema::infoschema_errors::ERR_PLACEMENT_POLICY_NOT_EXISTS,
                format!("Unknown placement policy '(Policy ID {policy_id})'"),
            ),
        )
    })
}

/// Go `checkPlacementPolicyRefValidAndCanNonValidJob`: the policy a job
/// references, looked up by id, must still exist.
pub(super) fn check_placement_policy_ref_valid_and_can_non_valid_job<S: MetaSnapshot>(
    snapshot: &mut S,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    reference: &Option<GoShared<tidb_model::PolicyRefInfo>>,
) -> Result<Option<tidb_model::PolicyInfo>, DdlPlanError> {
    let Some(reference) = reference else {
        return Ok(None);
    };
    let id = reference.read().id;
    check_placement_policy_exist_and_cancel_non_exist_job(snapshot, active, id).map(Some)
}

/// Go `checkAllTablePlacementPoliciesExistAndCancelNonExistJob`.
pub(super) fn check_all_table_placement_policies_exist_and_cancel_non_exist_job<S: MetaSnapshot>(
    snapshot: &mut S,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &TableInfo,
) -> Result<(), DdlPlanError> {
    check_placement_policy_ref_valid_and_can_non_valid_job(snapshot, active, &info.placement_policy_ref)?;
    let Some(partition) = &info.partition else { return Ok(()) };
    for definition in partition.read().definitions.snapshot() {
        check_placement_policy_ref_valid_and_can_non_valid_job(snapshot, active, &definition.placement_policy_ref)?;
    }
    Ok(())
}

/// One step publishing a change of a schema-level object, a policy or a
/// resource group (`write`, through the step's mutator), under a new version
/// (Go `updateSchemaVersion` with the job's `SchemaID`).
pub(super) fn versioned_object_write(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    write: impl FnOnce(&JobMeta<'_, '_>) -> tidb_meta::Result<()>,
) -> Result<DdlWrite, DdlPlanError> {
    let meta = txn.meta();
    write(&meta).map_err(|error| job_meta_error(&meta, error))?;
    let diff = SchemaDiff {
        action_type: active.job.type_,
        schema_id: active.job.schema_id,
        ..SchemaDiff::default()
    };
    schema_version_write(txn, active, diff, Vec::new())
}

/// Go `updateExistPlacementPolicy`'s bundles: those of every object naming
/// the policy (its `UpdatePolicy` is the step's write).
fn update_exist_placement_policy(
    catalog: &SessionExtendedInfoSchema,
    policy: &tidb_model::PolicyInfo,
) -> Result<Vec<tidb_placement::Bundle>, DdlPlanError> {
    let settings = policy
        .placement_settings
        .as_ref()
        .map(|settings| settings.read().clone())
        .unwrap_or_default();
    let mut bundles = rebuilt_bundles_for_policy(catalog, &policy.name, &settings)?;
    // Go `updateExistPlacementPolicy`'s `resetRangeFn`: a special range on
    // this policy is rebuilt from the new settings too.
    let bundle = tidb_placement::new_bundle_from_options(Some(&settings))
        .map_err(|error| DdlPlanError::Admission(DdlAdmissionError::plain(error.to_string())))?;
    for (range_name, range_bundle_id) in [
        (tidb_placement::KEY_RANGE_GLOBAL, tidb_placement::TIDB_BUNDLE_RANGE_PREFIX_FOR_GLOBAL),
        (tidb_placement::KEY_RANGE_META, tidb_placement::TIDB_BUNDLE_RANGE_PREFIX_FOR_META),
    ] {
        let policy_name = get_range_placement_policy_name(range_bundle_id)
            .map_err(|error| DdlPlanError::Admission(DdlAdmissionError::plain(error)))?;
        if policy_name == policy.name.lowercase() {
            let mut copy = bundle.clone_bundle();
            copy.rebuild_for_range(range_name, &policy_name);
            bundles.push(copy);
        }
    }
    Ok(bundles)
}

/// Go `onCreatePlacementPolicy`.
pub(super) fn on_create_placement_policy(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_placement_policy_args)?;
    let (policy, or_replace) = {
        let args = args.read();
        let policy = args
            .policy
            .as_ref()
            .ok_or_else(|| DdlPlanError::Encode("CREATE POLICY has no policy".to_owned()))?
            .read()
            .clone();
        (policy, args.replace_on_exist)
    };
    check_policy_validation(&policy).map_err(|error| cancel_ddl_job(active, error))?;
    let existing = find_policy(txn, policy.name.original())?;
    if let Some(existing) = existing {
        if !or_replace {
            return Err(cancel_ddl_job(
                active,
                coded_refusal(
                    &tidb_infoschema::infoschema_errors::ERR_PLACEMENT_POLICY_EXISTS,
                    format!(
                        "Placement policy '{}' already exists",
                        existing.name.original()
                    ),
                ),
            ));
        }
        let mut replacement = existing.clone();
        replacement.placement_settings = policy.placement_settings;
        let bundles = update_exist_placement_policy(catalog, &replacement)
            .map_err(|error| cancel_ddl_job(active, error))?;
        active.job.schema_id = replacement.id;
        let mut write = versioned_object_write(txn, active, |meta| meta.update_policy(&replacement))?;
        write.placement_bundles = bundles;
        active.job.finish_db_job(
            JobState::DONE,
            SchemaState::PUBLIC,
            write.schema_version,
            None,
        );
        return Ok(action_step(write));
    }
    let mut created = policy;
    created.state = SchemaState::PUBLIC;
    active.job.schema_id = created.id;
    let write = versioned_object_write(txn, active, |meta| meta.create_policy(&created))?;
    active.job.finish_db_job(
        JobState::DONE,
        SchemaState::PUBLIC,
        write.schema_version,
        None,
    );
    Ok(action_step(write))
}

/// Go `onAlterPlacementPolicy`.
pub(super) fn on_alter_placement_policy(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_placement_policy_args)?;
    let (policy_id, settings) = {
        let args = args.read();
        let settings = args
            .policy
            .as_ref()
            .and_then(|policy| policy.read().placement_settings.clone())
            .map(|settings| settings.read().clone())
            .unwrap_or_default();
        (args.policy_id, settings)
    };
    let mut policy = check_placement_policy_exist_and_cancel_non_exist_job(txn, active, policy_id)?;
    policy.placement_settings = Some(GoShared::new(settings));
    // Go returns the validation error without cancelling: it is retried.
    check_policy_validation(&policy)?;
    let bundles = update_exist_placement_policy(catalog, &policy)
        .map_err(|error| cancel_ddl_job(active, error))?;
    let mut write = versioned_object_write(txn, active, |meta| meta.update_policy(&policy))?;
    write.placement_bundles = bundles;
    active.job.finish_db_job(
        JobState::DONE,
        SchemaState::PUBLIC,
        write.schema_version,
        None,
    );
    Ok(action_step(write))
}

/// Go `onDropPlacementPolicy`.
pub(super) fn on_drop_placement_policy(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let policy_id = job_args(active, tidb_model::get_placement_policy_args)?.read().policy_id;
    let mut policy = check_placement_policy_exist_and_cancel_non_exist_job(txn, active, policy_id)?;
    // Go `checkPlacementPolicyNotInUse`: the schema, then the ranges.
    check_placement_policy_not_in_use_from_info_schema(catalog, &policy)
        .and_then(|()| check_placement_policy_not_in_use_from_range(&policy))
        .map_err(|error| {
            if error.identity() == Some(tidb_dbterror::ERR_PLACEMENT_POLICY_IN_USE.identity()) {
                cancel_ddl_job(active, error)
            } else {
                error
            }
        })?;
    let finished = policy.state == SchemaState::DELETE_ONLY;
    let drop = match policy.state {
        SchemaState::PUBLIC | SchemaState::WRITE_ONLY => {
            policy.state = if policy.state == SchemaState::PUBLIC {
                SchemaState::WRITE_ONLY
            } else {
                SchemaState::DELETE_ONLY
            };
            false
        }
        SchemaState::DELETE_ONLY => true,
        state => {
            return Err(DdlPlanError::from(
                tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                    FormatArg::from("policy"),
                    schema_state_arg(state),
                ]),
            ))
        }
    };
    // Go `UpdatePolicy` on the way down, `DropPolicy` from delete-only.
    let policy_id = policy.id;
    let write = versioned_object_write(
        txn,
        active,
        |meta| {
            if drop {
                meta.drop_policy(policy_id)
            } else {
                meta.update_policy(&policy)
            }
        },
    )?;
    if finished {
        active.job.finish_db_job(
            JobState::DONE,
            SchemaState::NONE,
            write.schema_version,
            None,
        );
    } else {
        active.job.schema_state = policy.state;
    }
    Ok(action_step(write))
}
