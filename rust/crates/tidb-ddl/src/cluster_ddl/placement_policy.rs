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

use super::add_index::{action_step, AddIndexSubmission};
use super::*;
use tidb_hack::GoCaseCompare;

/// Go `ErrPlacementPolicyNotExists`.
fn policy_not_exists(name: &str) -> DdlPlanError {
    coded_refusal(
        &tidb_infoschema::infoschema_errors::ERR_PLACEMENT_POLICY_NOT_EXISTS,
        format!("Unknown placement policy '{name}'"),
    )
}

/// Go `checkPolicyValidation`: the settings must build a bundle.
fn check_policy_validation(settings: &tidb_model::PlacementSettings) -> Result<(), DdlPlanError> {
    tidb_placement::new_bundle_from_options(Some(settings))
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
    Ok(bundle_policy_name(&tidb_domain_infosync::info_syncer::get_rule_bundle(range_bundle_id)?))
}

/// The policy a range bundle's first rule names, or empty.
fn bundle_policy_name(bundle: &tidb_placement::Bundle) -> String {
    let Some(rule) = bundle.rules.first() else {
        return String::new();
    };
    match rule.id.rfind("_rule_") {
        Some(pos) if pos > 0 => rule.id[..pos].to_owned(),
        _ => String::new(),
    }
}

/// The policy of the unqualified global range bundle a Go or older node
/// left in PD, which on a next-generation kernel still places every
/// keyspace's keys ([`tidb_domain_infosync::info_syncer::get_legacy_range_bundle`]);
/// empty without one. A keyspace's `ALTER RANGE global` writes its own,
/// keyspace-qualified bundle and leaves this one: the operator removes it
/// from PD once each keyspace that wants global placement set its own
/// (multi-keyspace design §6.2).
///
/// # Errors
/// The placement manager's.
pub fn get_legacy_global_placement_policy_name() -> Result<String, String> {
    Ok(tidb_domain_infosync::info_syncer::get_legacy_range_bundle(tidb_placement::TIDB_BUNDLE_RANGE_PREFIX_FOR_GLOBAL)?
        .map(|bundle| bundle_policy_name(&bundle))
        .unwrap_or_default())
}

/// Go `checkPlacementPolicyNotInUseFromRange`: neither special range uses
/// the policy.
/// The legacy unqualified global bundle counts too: its policy still places
/// every keyspace's keys.
fn check_placement_policy_not_in_use_from_range(policy: &tidb_model::PolicyInfo) -> Result<(), DdlPlanError> {
    let admission = |error| DdlPlanError::Admission(DdlAdmissionError::plain(error));
    let mut policy_names = [
        tidb_placement::TIDB_BUNDLE_RANGE_PREFIX_FOR_GLOBAL,
        tidb_placement::TIDB_BUNDLE_RANGE_PREFIX_FOR_META,
    ]
    .into_iter()
    .map(get_range_placement_policy_name)
    .collect::<Result<Vec<_>, _>>()
    .map_err(admission)?;
    policy_names.push(get_legacy_global_placement_policy_name().map_err(admission)?);
    for policy_name in policy_names {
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

/// Go `executor.CreatePlacementPolicy`: the statement's policy
/// (`buildPolicyInfo`) and its `OnExist`, then `CreatePlacementPolicyWithInfo`.
pub fn create_placement_policy<S: MetaSnapshot>(
    snapshot: &mut S,
    name: &str,
    settings: &tidb_model::PlacementSettings,
    if_not_exists: bool,
    or_replace: bool,
    job_context: &dyn DdlSessionContext,
    start_ts: u64,
    upgrading: bool,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let policy = tidb_model::PolicyInfo {
        placement_settings: Some(GoShared::new(settings.clone())),
        id: 0,
        name: CiString::new(name.to_owned()),
        state: SchemaState::NONE,
    };
    let on_exist = if if_not_exists {
        crate::OnExist::Ignore
    } else if or_replace {
        crate::OnExist::Replace
    } else {
        crate::OnExist::Error
    };
    create_placement_policy_with_info(snapshot, policy, on_exist, job_context, start_ts, upgrading)
}

/// Go `executor.CreatePlacementPolicyWithInfo` up to `doDDLJob2` (the
/// caller has applied `checkIgnorePlacementDDL`).
pub fn create_placement_policy_with_info<S: MetaSnapshot>(
    snapshot: &mut S,
    mut policy: tidb_model::PolicyInfo,
    on_exist: crate::OnExist,
    job_context: &dyn DdlSessionContext,
    start_ts: u64,
    upgrading: bool,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let name = policy.name.original().to_owned();
    if name.go_lower_eq("default") {
        return Err(coded_refusal(
            &tidb_infoschema::infoschema_errors::ERR_RESERVED_SYNTAX,
            format!("The '{name}' syntax is reserved for purposes internal to the MySQL server"),
        ));
    }
    // Check policy existence.
    if find_policy(snapshot, &name)?.is_some() {
        match on_exist {
            crate::OnExist::Ignore => {
                return Ok(Some(AddIndexSubmission::AlreadySatisfied {
                    detail: format!("placement policy `{name}` already exists"),
                    warnings: vec![crate::real_tikv_ddl::ddl_note(
                        tidb_infoschema::infoschema_errors::ERR_PLACEMENT_POLICY_EXISTS
                            .gen_with_stack_by_args(&[name.as_str().into()]),
                    )],
                }));
            }
            crate::OnExist::Error => {
                return Err(coded_refusal(
                    &tidb_infoschema::infoschema_errors::ERR_PLACEMENT_POLICY_EXISTS,
                    format!("Placement policy '{name}' already exists"),
                ));
            }
            crate::OnExist::Replace => {}
        }
    }
    let settings = policy.placement_settings.as_ref().map(|settings| settings.read().clone()).unwrap_or_default();
    check_policy_validation(&settings)?;
    // The id comes from the policies' own sequence at submission
    // (Go `genPlacementPolicyID`).
    policy.id = 0;
    let policy_name = policy.name.clone();
    let mut job = session_job(job_context, ActionType::ACTION_CREATE_PLACEMENT_POLICY);
    job.schema_id = 0;
    job.schema_name = policy_name.lowercase().to_owned().into();
    job.involving_schema_info = GoSharedSlice::from_vec(vec![tidb_model::InvolvingSchemaInfo {
        policy: policy_name.lowercase().to_owned().into(),
        ..tidb_model::InvolvingSchemaInfo::default()
    }]);
    let args = tidb_model::PlacementPolicyArgs {
        policy: Some(GoShared::new(policy)),
        replace_on_exist: on_exist == crate::OnExist::Replace,
        ..tidb_model::PlacementPolicyArgs::default()
    };
    let built = AddIndexSubmission::Job(
        Box::new(tidb_ddl_jobsubmit::JobSpec {
            job,
            args: JobArgsValue::PlacementPolicy(Some(GoShared::new(args))),
            id_allocated: true,
        }),
        Vec::new(),
    );
    submit_built_job(snapshot, Some(built), start_ts, upgrading)
}

/// Go `executor.AlterPlacementPolicy`: validate and build its job.
pub fn alter_placement_policy<S: MetaSnapshot>(
    snapshot: &mut S,
    name: &str,
    settings: &tidb_model::PlacementSettings,
    job_context: &dyn DdlSessionContext,
    start_ts: u64,
    upgrading: bool,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let (action, policy_name, schema_id, args) = {
        let Some(found) = find_policy(snapshot, name)? else {
            return Err(policy_not_exists(name));
        };
        check_policy_validation(settings)?;
        let policy = tidb_model::PolicyInfo {
            placement_settings: Some(GoShared::new(settings.clone())),
            id: 0,
            name: found.name.to_owned(),
            state: SchemaState::NONE,
        };
        (
            ActionType::ACTION_ALTER_PLACEMENT_POLICY,
            found.name.to_owned(),
            found.id,
            tidb_model::PlacementPolicyArgs {
                policy: Some(GoShared::new(policy)),
                policy_id: found.id,
                ..tidb_model::PlacementPolicyArgs::default()
            },
        )
    };
    let mut job = session_job(job_context, action);
    job.schema_id = schema_id;
    job.schema_name = policy_name.lowercase().to_owned().into();
    job.involving_schema_info = GoSharedSlice::from_vec(vec![tidb_model::InvolvingSchemaInfo {
        policy: policy_name.lowercase().to_owned().into(),
        ..tidb_model::InvolvingSchemaInfo::default()
    }]);
    let built = AddIndexSubmission::Job(
        Box::new(tidb_ddl_jobsubmit::JobSpec {
            job,
            args: JobArgsValue::PlacementPolicy(Some(GoShared::new(args))),
            id_allocated: true,
        }),
        Vec::new(),
    );
    submit_built_job(snapshot, Some(built), start_ts, upgrading)
}

/// Go `executor.DropPlacementPolicy`: validate and build its job.
pub fn drop_placement_policy<S: MetaSnapshot>(
    snapshot: &mut S,
    name: &str,
    if_exists: bool,
    job_context: &dyn DdlSessionContext,
    start_ts: u64,
    upgrading: bool,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let catalog = tidb_infoschema::cluster_catalog::load_executor_info_schema(snapshot)?;
    let (action, policy_name, schema_id, args) = {
        let Some(found) = find_policy(snapshot, name)? else {
            if if_exists {
                return Ok(Some(AddIndexSubmission::AlreadySatisfied {
                    detail: format!("placement policy `{name}` does not exist"),
                    warnings: vec![crate::real_tikv_ddl::ddl_note(
                        tidb_infoschema::infoschema_errors::ERR_PLACEMENT_POLICY_NOT_EXISTS
                            .gen_with_stack_by_args(&[name.into()]),
                    )],
                }));
            }
            return Err(policy_not_exists(name));
        };
        check_placement_policy_not_in_use_from_info_schema(&catalog, &found)?;
        (
            ActionType::ACTION_DROP_PLACEMENT_POLICY,
            CiString::new(name.to_owned()),
            found.id,
            tidb_model::PlacementPolicyArgs {
                policy_name: CiString::new(name.to_owned()),
                policy_id: found.id,
                ..tidb_model::PlacementPolicyArgs::default()
            },
        )
    };
    let mut job = session_job(job_context, action);
    job.schema_id = schema_id;
    job.schema_name = policy_name.lowercase().to_owned().into();
    job.involving_schema_info = GoSharedSlice::from_vec(vec![tidb_model::InvolvingSchemaInfo {
        policy: policy_name.lowercase().to_owned().into(),
        ..tidb_model::InvolvingSchemaInfo::default()
    }]);
    let built = AddIndexSubmission::Job(
        Box::new(tidb_ddl_jobsubmit::JobSpec {
            job,
            args: JobArgsValue::PlacementPolicy(Some(GoShared::new(args))),
            id_allocated: true,
        }),
        Vec::new(),
    );
    submit_built_job(snapshot, Some(built), start_ts, upgrading)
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

fn policy_args(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<GoShared<tidb_model::PlacementPolicyArgs>, DdlPlanError> {
    tidb_model::get_placement_policy_args(&mut active.job)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?
        .ok_or_else(|| {
            cancel_ddl_job(
                active,
                DdlPlanError::Encode("placement policy job has nil args".to_owned()),
            )
        })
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

/// One step publishing a policy change under a new version (Go
/// `updateSchemaVersion` with the job's `SchemaID`).
fn policy_step(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    write: impl FnOnce(&JobMeta<'_, '_>) -> tidb_meta::Result<()>,
    bundles: Vec<tidb_placement::Bundle>,
) -> Result<DdlWrite, DdlPlanError> {
    let meta = txn.meta();
    write(&meta).map_err(|error| job_meta_error(&meta, error))?;
    let action_type = active.job.type_;
    let schema_id = active.job.schema_id;
    let (schema_version, diff) = update_schema_version(
        &meta,
        active,
        SchemaDiff {
            action_type,
            schema_id,
            ..SchemaDiff::default()
        },
    )?;
    let mut write = job_only_write(active.job.id, Vec::new());
    write.schema_version = schema_version;
    write.diff = diff;
    write.placement_bundles = bundles;
    Ok(write)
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
    let args = policy_args(active)?;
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
    let settings = policy
        .placement_settings
        .as_ref()
        .map(|settings| settings.read().clone())
        .unwrap_or_default();
    check_policy_validation(&settings).map_err(|error| cancel_ddl_job(active, error))?;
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
        replacement.placement_settings = Some(GoShared::new(settings));
        let bundles = update_exist_placement_policy(catalog, &replacement)
            .map_err(|error| cancel_ddl_job(active, error))?;
        active.job.schema_id = replacement.id;
        let write = policy_step(txn, active, |meta| meta.update_policy(&replacement), bundles)?;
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
    let write = policy_step(txn, active, |meta| meta.create_policy(&created), Vec::new())?;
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
    let args = policy_args(active)?;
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
    // Go returns the validation error without cancelling: it is retried.
    check_policy_validation(&settings)?;
    policy.placement_settings = Some(GoShared::new(settings));
    let bundles = update_exist_placement_policy(catalog, &policy)
        .map_err(|error| cancel_ddl_job(active, error))?;
    let write = policy_step(txn, active, |meta| meta.update_policy(&policy), bundles)?;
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
    let policy_id = policy_args(active)?.read().policy_id;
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
                    FormatArg::new(state.to_string(), state.0.to_string(), "model.SchemaState"),
                ]),
            ))
        }
    };
    // Go `UpdatePolicy` on the way down, `DropPolicy` from delete-only.
    let policy_id = policy.id;
    let write = policy_step(
        txn,
        active,
        |meta| {
            if drop {
                meta.drop_policy(policy_id)
            } else {
                meta.update_policy(&policy)
            }
        },
        Vec::new(),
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
