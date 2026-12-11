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

//! ADD, DROP and TRUNCATE PARTITION as Go runs them: the session's executor
//! (`AddTablePartitions`, `DropTablePartition`, `TruncateTablePartition`)
//! checks the statement and queues one job; the owner's
//! `onAddTablePartition` (none -> replica-only -> public),
//! `onDropTablePartition` and `onTruncateTablePartition` (public ->
//! write-only -> delete-only -> delete-reorganization -> none, the last
//! cleaning the global indexes of the old partitions' rows) step it, and the
//! old partitions' rows are left to the delete range.
//!
//! An ADD on a HASH or KEY table is a reorganization in Go
//! (`hashPartitionManagement`); it is not queued here.

use super::add_index::{
    action_step, get_ddl_reorg_handle, job_batch_size, job_concurrency, reorg_step, reorg_sub_job,
    table_step_with_diff, update_version_and_table_info, AddIndexReorg, AddIndexSubmission,
    ReorgOutcome, ReorgResult, ReorgStageRequest,
};
use super::*;
use tidb_ddl_build::session_pool::ReorgSessionVars;

/// Go `mysql.PartitionCountLimit`.
const PARTITION_COUNT_LIMIT: usize = 8192;

/// A refusal the shared partition implementation raised.
fn admission(error: tidb_terror::MysqlError) -> DdlPlanError {
    DdlPlanError::Admission(DdlAdmissionError::from_mysql_error(error))
}

/// The notes the shared partition implementation left on `context`.
fn partition_notes(context: &dyn DdlSessionContext) -> Vec<tidb_context::SqlWarn> {
    context.take_warnings()
}

/// The job every partition statement starts from, its query rewritten as
/// Go's FIRST / LAST PARTITION sugar rewrites `QueryString`.
fn partition_job(
    job_context: &dyn DdlSessionContext,
    action: ActionType,
    database_id: i64,
    schema: &str,
    stored: &TableInfo,
    rewrite: Option<&(String, String)>,
) -> Job {
    let mut job = session_job(job_context, action);
    job.schema_id = database_id;
    job.table_id = stored.id;
    job.schema_name = schema.go_to_lower().into();
    job.table_name = stored.name.lowercase().to_owned().into();
    job.query =
        tidb_ddl_build::partition_interval::rewritten_query(job_context.ddl_query(), rewrite)
            .into();
    job
}

/// Go's FIRST / LAST PARTITION sugar rewrite of `QueryString`: the clause
/// as the session wrote it (the shared implementation saw the restored
/// statement, whose text the query does not contain) becomes what the shared
/// implementation generated.
fn interval_query_rewrite(
    action: &tidb_ast::AlterPartitionAction,
    planned: Option<(String, String)>,
) -> Option<(String, String)> {
    let bound = match action {
        tidb_ast::AlterPartitionAction::LastPartitionLessThan { expr, .. }
        | tidb_ast::AlterPartitionAction::FirstPartitionLessThan { expr, .. } => expr,
        _ => return None,
    };
    let (_, replacement) = planned?;
    Some((
        String::from_utf8_lossy(bound.original_text()).into_owned(),
        replacement,
    ))
}

/// Go's `job.AddSystemVars(vardef.TiDBScatterRegion, ...)`.
fn scatter_region_vars(job: &mut Job, job_context: &dyn DdlSessionContext) {
    job.session_vars = Some(GoShared::new(std::collections::BTreeMap::from([(
        tidb_vardef::tidb_vars::TIDB_SCATTER_REGION.to_owned(),
        job_context.ddl_reorg_vars().scatter_region.clone().into(),
    )])));
}

/// Go `executor.AddTablePartitions` before `doDDLJob2`.
pub(crate) fn add_table_partitions_job<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    action: &Box<tidb_ast::AlterPartitionAction>,
    job_context: &dyn DdlSessionContext,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let built = {
        let (database_id, stored) = locate_table(&catalog, schema, table)?;
        let stored = stored.read();
        let Some(partitioning) = stored.get_partition_info() else {
            return Err(admission(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED.gen_with_stack_by_args(&[]),
            )));
        };
        let partitioning = partitioning.read().clone_like_go();
        // Go `AddTablePartitions` refuses a table with AFFINITY before
        // it hands a HASH/KEY table to `hashPartitionManagement`, which
        // takes only ADD PARTITION.
        if stored.affinity.is_none()
            && matches!(
                partitioning.partition_type,
                tidb_ast::PartitionType::HASH | tidb_ast::PartitionType::KEY
            )
        {
            if matches!(
                **action,
                tidb_ast::AlterPartitionAction::LastPartitionLessThan { .. }
            ) {
                return Err(admission(tidb_terror::MysqlError::from_terror(
                    &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL.gen_with_stack_by_args(&[
                        "LAST PARTITION of HASH/KEY partitioned table".into(),
                    ]),
                )));
            }
            return Ok(None);
        }
        // `BuildAddedPartitionInfo` and `CheckAndUpdateAddedPartitionDefinitions`
        // over the session's expression context (Go `ctx.GetExprCtx()`),
        // whose notes this statement reports.
        let context = job_context.with_isolated_warnings();
        let change = apply_partition_change(&stored, action, &*context)?;
        let transformed = change.definitions;
        let notes = partition_notes(&*context);
        let old_names = partitioning
            .definitions
            .snapshot()
            .iter()
            .map(|definition| definition.name.lowercase().to_owned())
            .collect::<std::collections::HashSet<_>>();
        // `assignGIDsForJobs` draws the new partitions' ids.
        let mut added = transformed
            .into_iter()
            .filter(|definition| !old_names.contains(definition.name.lowercase()))
            .map(|definition| tidb_model::partition::PartitionDefinition {
                id: 0,
                ..definition
            })
            .collect::<Vec<_>>();
        // `IF NOT EXISTS` over an existing name: Go's note, no job.
        if added.is_empty() {
            return Ok(Some(AddIndexSubmission::AlreadySatisfied {
                detail: format!("partitions of `{schema}`.`{table}` already exist"),
                warnings: notes,
            }));
        }
        // `handlePartitionPlacement`.
        let mut host = super::reorganize_partition::AdmissionReorgHost::new(snapshot, job_context)?;
        tidb_ddl_build::partition_ddl::ReorgHost::handle_partition_placement(&mut host, &mut added)
            .map_err(DdlPlanError::from_mysql_error)?;
        let mut notes = notes;
        notes.extend(host.placement_note());
        let part_info = tidb_model::partition::PartitionInfo {
            partition_type: partitioning.partition_type,
            expr: partitioning.expr.clone(),
            columns: partitioning.columns.clone(),
            enable: partitioning.enable,
            num: added.len() as u64,
            definitions: added.into(),
            ..tidb_model::partition::PartitionInfo::default()
        };
        let mut job = partition_job(
            job_context,
            ActionType::ACTION_ADD_TABLE_PARTITION,
            database_id,
            schema,
            &stored,
            interval_query_rewrite(action, change.query_rewrite).as_ref(),
        );
        scatter_region_vars(&mut job, job_context);
        let args = tidb_model::TablePartitionArgs {
            part_info: GoField::new(Some(GoShared::new(part_info))),
            ..tidb_model::TablePartitionArgs::default()
        };
        AddIndexSubmission::Job(
            Box::new(tidb_ddl_jobsubmit::JobSpec {
                job,
                args: JobArgsValue::TablePartition(Some(GoShared::new(args))),
                // `assignGIDsForJobs` draws the new partitions' ids.
                id_allocated: false,
            }),
            notes,
        )
    };
    Ok(Some(built))
}

/// Go `executor.DropTablePartition` before `doDDLJob2`.
pub(crate) fn drop_table_partition_job<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    action: &Box<tidb_ast::AlterPartitionAction>,
    job_context: &dyn DdlSessionContext,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let built = {
        let (database_id, stored) = locate_table(&catalog, schema, table)?;
        let stored = stored.read();
        // `CheckDropTablePartition`, and FIRST PARTITION's generated
        // names.
        let context = job_context.with_isolated_warnings();
        let change = apply_partition_change(&stored, action, &*context)?;
        let transformed = change.definitions;
        let notes = partition_notes(&*context);
        let remaining = transformed
            .iter()
            .map(|definition| definition.name.lowercase().to_owned())
            .collect::<std::collections::HashSet<_>>();
        let dropped = stored
            .get_partition_info()
            .map(|partitioning| partitioning.read().definitions.snapshot())
            .unwrap_or_default()
            .into_iter()
            .map(|definition| definition.name.lowercase().to_owned())
            .filter(|name| !remaining.contains(name))
            .collect::<Vec<_>>();
        // `IF EXISTS` over a missing partition: Go's note, no job.
        if dropped.is_empty() {
            return Ok(Some(AddIndexSubmission::AlreadySatisfied {
                detail: format!("no partition of `{schema}`.`{table}` to drop"),
                warnings: notes,
            }));
        }
        // Go's `PartNames`: the names as written, in statement order.
        let part_names = match action.as_ref() {
            tidb_ast::AlterPartitionAction::Drop { names, .. } => {
                names.iter().map(|name| name.go_to_lower()).collect()
            }
            _ => dropped,
        };
        let mut job = partition_job(
            job_context,
            ActionType::ACTION_DROP_TABLE_PARTITION,
            database_id,
            schema,
            &stored,
            interval_query_rewrite(action, change.query_rewrite).as_ref(),
        );
        job.schema_state = SchemaState::PUBLIC;
        let args = tidb_model::TablePartitionArgs {
            part_names: GoField::new(GoSharedSlice::from_vec(
                part_names.into_iter().map(Into::into).collect(),
            )),
            ..tidb_model::TablePartitionArgs::default()
        };
        AddIndexSubmission::Job(
            Box::new(tidb_ddl_jobsubmit::JobSpec {
                job,
                args: JobArgsValue::TablePartition(Some(GoShared::new(args))),
                id_allocated: true,
            }),
            notes,
        )
    };
    Ok(Some(built))
}

/// Go `executor.TruncateTablePartition` before `doDDLJob2`.
pub(crate) fn truncate_table_partition_job<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    action: &Box<tidb_ast::AlterPartitionAction>,
    job_context: &dyn DdlSessionContext,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let built = {
        let (database_id, stored) = locate_table(&catalog, schema, table)?;
        let stored = stored.read();
        let Some(partitioning) = stored.get_partition_info() else {
            return Err(admission(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED.gen_with_stack_by_args(&[]),
            )));
        };
        let definitions = partitioning.read().definitions.snapshot();
        // Go's `getTruncatedParts`: ALL, or each name once in statement
        // order (MySQL allows a name twice).
        let old_partition_ids = match action.as_ref() {
            tidb_ast::AlterPartitionAction::Truncate { all: true, .. } => definitions
                .iter()
                .map(|definition| definition.id)
                .collect::<Vec<_>>(),
            tidb_ast::AlterPartitionAction::Truncate { names, .. } => {
                let mut positions = Vec::new();
                for name in names {
                    let lower = name.go_to_lower();
                    let Some(position) = definitions
                        .iter()
                        .position(|definition| definition.name.lowercase() == lower)
                    else {
                        return Err(admission(tidb_terror::MysqlError::from_terror(
                            &tidb_table::table_errors::ERR_UNKNOWN_PARTITION
                                .gen_with_stack_by_args(&[
                                    (lower).to_string().into(),
                                    (table.clone()).to_string().into(),
                                ]),
                        )));
                    };
                    if !positions.contains(&position) {
                        positions.push(position);
                    }
                }
                positions
                    .into_iter()
                    .map(|position| definitions[position].id)
                    .collect()
            }
            other => unreachable!("lowered only for TRUNCATE PARTITION, got {other:?}"),
        };
        let mut job = partition_job(
            job_context,
            ActionType::ACTION_TRUNCATE_TABLE_PARTITION,
            database_id,
            schema,
            &stored,
            None,
        );
        job.schema_state = SchemaState::PUBLIC;
        scatter_region_vars(&mut job, job_context);
        let args = tidb_model::TruncateTableArgs {
            old_partition_ids: GoField::new(GoSharedSlice::from_vec(old_partition_ids)),
            ..tidb_model::TruncateTableArgs::default()
        };
        AddIndexSubmission::Job(
            Box::new(tidb_ddl_jobsubmit::JobSpec {
                job,
                args: JobArgsValue::TruncateTable(Some(GoShared::new(args))),
                // `assignGIDsForJobs` draws the new partition ids.
                id_allocated: false,
            }),
            Vec::new(),
        )
    };
    Ok(Some(built))
}

fn table_partition_args(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<GoShared<tidb_model::TablePartitionArgs>, DdlPlanError> {
    tidb_model::get_table_partition_args(&mut active.job)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?
        .ok_or_else(|| {
            cancel_ddl_job(
                active,
                DdlPlanError::Encode("partition job has nil args".to_owned()),
            )
        })
}

/// The table's partitioning, which a partition job's table must have.
fn job_partition(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &TableInfo,
) -> Result<GoShared<tidb_model::partition::PartitionInfo>, DdlPlanError> {
    info.partition.clone().ok_or_else(|| {
        cancel_ddl_job(
            active,
            admission(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED.gen_with_stack_by_args(&[]),
            )),
        )
    })
}

/// Go `dbterror.ErrInvalidDDLState.GenWithStackByArgs("partition", state)`.
fn invalid_partition_state(state: SchemaState) -> DdlPlanError {
    DdlPlanError::from(
        tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
            FormatArg::from("partition"),
            FormatArg::new(state.to_string(), state.0.to_string(), "model.SchemaState"),
        ]),
    )
}

/// The placement policies a bundle reads.
fn bundle_error(error: tidb_placement::PlacementError) -> DdlPlanError {
    DdlPlanError::Admission(DdlAdmissionError::plain(error.to_string()))
}

/// Go `alterTablePartitionBundles`: the table's bundle over its partitions
/// and `add_definitions`, and each of those partitions' own.
pub(super) fn alter_table_partition_bundles<S: MetaSnapshot>(
    snapshot: &mut S,
    info: &TableInfo,
    add_definitions: Vec<tidb_model::partition::PartitionDefinition>,
) -> Result<Vec<tidb_placement::Bundle>, DdlPlanError> {
    let info = info.clone_like_go();
    let mut definitions = add_definitions;
    if let Some(partition) = &info.partition {
        let mut partition = partition.write();
        let existing = partition.definitions.snapshot();
        // A table being partitioned has its own id on its only partition: no
        // rule for that range both as table and partition.
        if existing.first().is_some_and(|first| first.id != info.id) {
            let mut all = existing;
            all.extend(definitions);
            definitions = all;
        }
        partition.definitions = definitions.clone().into();
    }
    let policies = load_policies(snapshot)?;
    let mut bundles = Vec::new();
    if let Some(bundle) =
        tidb_placement::new_table_bundle(&policies, &info).map_err(bundle_error)?
    {
        bundles.push(bundle);
    }
    bundles.extend(
        tidb_placement::new_partition_list_bundles(&policies, &definitions)
            .map_err(bundle_error)?,
    );
    Ok(bundles)
}

/// Go `droppedPartitionBundles`: a dropped partition keeps its placement,
/// its own or the table's, until GC deletes its range.
fn dropped_partition_bundles<S: MetaSnapshot>(
    snapshot: &mut S,
    info: &TableInfo,
    dropped: &[tidb_model::partition::PartitionDefinition],
) -> Result<Vec<tidb_placement::Bundle>, DdlPlanError> {
    let definitions = dropped
        .iter()
        .map(|definition| {
            let mut definition = definition.clone_like_go();
            if definition.placement_policy_ref.is_none() {
                definition.placement_policy_ref = info.placement_policy_ref.clone();
            }
            definition
        })
        .filter(|definition| definition.placement_policy_ref.is_some())
        .collect::<Vec<_>>();
    let policies = load_policies(snapshot)?;
    tidb_placement::new_partition_list_bundles(&policies, &definitions).map_err(bundle_error)
}

/// Go `placement.NewTableBundle` over the table as the step leaves it.
fn table_bundle<S: MetaSnapshot>(
    snapshot: &mut S,
    info: &TableInfo,
) -> Result<Option<tidb_placement::Bundle>, DdlPlanError> {
    let policies = load_policies(snapshot)?;
    tidb_placement::new_table_bundle(&policies, info).map_err(bundle_error)
}

/// Go `buildPlacementAffects`.
pub(super) fn build_placement_affects(
    old_ids: &[i64],
    new_ids: &[i64],
) -> Vec<tidb_model::AffectedOption> {
    old_ids
        .iter()
        .zip(new_ids)
        .map(|(old, new)| tidb_model::AffectedOption {
            old_table_id: *old,
            table_id: *new,
            ..tidb_model::AffectedOption::default()
        })
        .collect()
}

/// Go `removeTiFlashAvailablePartitionIDs`.
fn remove_tiflash_available_partition_ids(info: &TableInfo, ids: &[i64]) {
    if let Some(replica) = &info.tiflash_replica {
        let mut replica = replica.write();
        replica.available_partition_ids = replica
            .available_partition_ids
            .iter()
            .copied()
            .filter(|id| !ids.contains(id))
            .collect::<Vec<_>>()
            .into();
    }
}

/// Go `hasGlobalIndex`.
fn has_global_index(info: &TableInfo) -> bool {
    info.indices.iter_deref().any(|index| index.read().global)
}

/// Go `getTableInfoWithDroppingPartitions`: the table with the partitions
/// being dropped among its definitions again.
fn table_info_with_dropping_partitions(info: &TableInfo) -> TableInfo {
    let mut table = info.clone_like_go();
    if let Some(partition) = &table.partition {
        let mut partition = partition.read().clone_like_go();
        let mut definitions = partition.definitions.snapshot();
        definitions.extend(partition.dropping_definitions.snapshot());
        partition.definitions = definitions.into();
        partition.dropping_definitions = Vec::new().into();
        table.partition = Some(GoShared::new(partition));
    }
    table
}

/// Go `cleanGlobalIndexEntriesFromDroppedPartitions`: the global-index
/// entries of the old partitions' rows go, through a reorganization the
/// owner runs between steps. `None` once it is done; otherwise the step that
/// asks for (or records) the next part of it.
fn clean_global_index_entries_from_dropped_partitions(
    snapshot: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    old_info: &TableInfo,
    old_ids: &[i64],
    outcome: Option<&ReorgOutcome>,
) -> Result<Option<PersistedDdlActionStep>, DdlPlanError> {
    let index_ids = old_info
        .indices
        .iter_deref()
        .filter_map(|index| {
            let index = index.read();
            index.global.then_some(index.id)
        })
        .collect::<Vec<_>>();
    if index_ids.is_empty() || old_ids.is_empty() {
        return Ok(None);
    }
    let outcome = outcome.filter(|outcome| outcome.job_id == active.job.id);
    let request = |active: &tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
                   stage: ReorgStageRequest| AddIndexReorg {
        job_id: active.job.id,
        query: active.job.query.clone(),
        stage,
        table: Box::new(old_info.clone_like_go()),
        index_ids: index_ids.clone(),
        merging: false,
        physical_ids: old_ids.to_vec(),
        batch_size: job_batch_size(&active.job),
        concurrency: job_concurrency(&active.job),
        session_vars: ReorgSessionVars::of_job(&active.job),
        row_count: active.job.row_count,
        column: None,
        sub_job: reorg_sub_job(&active.job),
        clean_up_global_index: true,
        partition_phase: None,
        schema_id: active.job.schema_id,
    };
    match outcome.map(|outcome| &outcome.result) {
        // Only an index reorganization answers an error.
        Some(ReorgResult::Error(error) | ReorgResult::StepError(error)) => Err(error.clone()),
        // Go `getReorgInfoFromPartitions`: the first visit persists the
        // snapshot.
        None if active.job.snapshot_version == 0 => {
            let reorg = request(active, ReorgStageRequest::Init);
            Ok(Some(reorg_step(&active.job, reorg)))
        }
        Some(ReorgResult::Initialized(version)) => {
            active.job.snapshot_version = *version;
            Ok(Some(action_step(job_only_write(active.job.id, Vec::new()))))
        }
        None | Some(ReorgResult::Interrupted) => {
            let handle = get_ddl_reorg_handle(snapshot, active)?;
            let reorg = request(active, ReorgStageRequest::Run(handle));
            Ok(Some(reorg_step(&active.job, reorg)))
        }
        // `ErrWaitReorgTimeout`: the job keeps its state.
        Some(ReorgResult::Progress(rows)) => {
            active.job.row_count = *rows;
            Ok(Some(action_step(job_only_write(active.job.id, Vec::new()))))
        }
        Some(ReorgResult::Skipped) => Ok(None),
        // Go `runReorgJob` records the entries cleaned.
        Some(ReorgResult::Done(rows)) => {
            active.job.row_count = *rows;
            Ok(None)
        }
        // The job retries with the error counted.
        Some(ReorgResult::Failed {
            code,
            message,
            identity,
            ..
        }) => Err(crate::cluster_ddl::reorg_failure(*code, message, *identity)),
        Some(ReorgResult::Checked(_) | ReorgResult::AutoPaused { .. } | ReorgResult::Built(_)) => {
            Err(DdlPlanError::Encode(
                "a global-index cleanup got a check's outcome".to_owned(),
            ))
        }
    }
}

/// Go `checkAddPartitionTooManyPartitions`.
fn check_add_partition_too_many_partitions(count: usize) -> Result<(), DdlPlanError> {
    if count > PARTITION_COUNT_LIMIT {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_TOO_MANY_PARTITIONS,
            "Too many partitions (including subpartitions) were defined",
        ));
    }
    Ok(())
}

/// Go `strconv.Atoi` of a stored bound, as `checkAddPartitionValue` reads
/// it.
fn atoi(text: &str) -> Result<i64, DdlPlanError> {
    text.parse::<i64>().map_err(|error| {
        let reason = match error.kind() {
            std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow => {
                "value out of range"
            }
            _ => "invalid syntax",
        };
        DdlPlanError::Encode(format!("strconv.Atoi: parsing {text:?}: {reason}"))
    })
}

/// Go `checkAddPartitionValue`: a RANGE table's new bounds keep increasing
/// past its last one, and a LIST table with a DEFAULT partition takes none.
fn check_add_partition_value(
    info: &TableInfo,
    part_info: &tidb_model::partition::PartitionInfo,
) -> Result<(), DdlPlanError> {
    let Some(partition) = info.get_partition_info() else {
        return Ok(());
    };
    let partition = partition.read();
    match partition.partition_type {
        tidb_ast::PartitionType::RANGE if partition.columns.len() == 0 => {
            let old = partition.definitions.snapshot();
            let Some(last) = old.last() else {
                return Ok(());
            };
            let range_value = last.less_than.get(0);
            if range_value.eq_ignore_ascii_case("MAXVALUE") {
                return Err(coded_refusal(
                    &tidb_dbterror::ERR_PARTITION_MAXVALUE,
                    "MAXVALUE can only be used in last partition definition",
                ));
            }
            let mut current = atoi(&range_value)?;
            let new = part_info.definitions.snapshot();
            for (offset, definition) in new.iter().enumerate() {
                let bound = definition.less_than.get(0);
                let max_value = bound.eq_ignore_ascii_case("MAXVALUE");
                if max_value && offset == new.len() - 1 {
                    return Ok(());
                }
                if max_value {
                    return Err(coded_refusal(
                        &tidb_dbterror::ERR_PARTITION_MAXVALUE,
                        "MAXVALUE can only be used in last partition definition",
                    ));
                }
                let next = atoi(&bound)?;
                if next <= current {
                    return Err(coded_refusal(
                        &tidb_dbterror::ERR_RANGE_NOT_INCREASING,
                        "VALUES LESS THAN value must be strictly increasing for each partition",
                    ));
                }
                current = next;
            }
            Ok(())
        }
        tidb_ast::PartitionType::LIST if partition.get_default_list_partition() != -1 => {
            Err(coded_refusal(
                &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL,
                "Unsupported ADD List partition, already contains DEFAULT partition. Please use REORGANIZE PARTITION instead",
            ))
        }
        _ => Ok(()),
    }
}

/// Go `checkAddPartitionNameUnique`.
fn check_add_partition_name_unique(
    info: &TableInfo,
    part_info: &tidb_model::partition::PartitionInfo,
) -> Result<(), DdlPlanError> {
    let mut names = info
        .get_partition_info()
        .map(|partition| partition.read().definitions.snapshot())
        .unwrap_or_default()
        .into_iter()
        .map(|definition| definition.name.lowercase().to_owned())
        .collect::<std::collections::HashSet<_>>();
    for definition in part_info.definitions.snapshot() {
        if !names.insert(definition.name.lowercase().to_owned()) {
            return Err(coded_refusal(
                &tidb_dbterror::ERR_SAME_NAME_PARTITION,
                format!("Duplicate partition name {}", definition.name.original()),
            ));
        }
    }
    Ok(())
}

/// Go `onAddTablePartition`.
pub(super) fn on_add_table_partition(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = table_partition_args(active)?;
    if active.job.is_rollingback() {
        return rollback_like_drop_partition(txn, active, start_ts);
    }
    let info = checked_job_table(txn, active, true)?.read().clone_like_go();
    let partition = job_partition(active, &info)?;
    let part_info = args
        .read()
        .part_info
        .get()
        .map(|info| info.read().clone_like_go())
        .unwrap_or_default();
    let database_id = active.job.schema_id;
    let schema = active.job.schema_name.to_string();
    match active.job.schema_state {
        SchemaState::NONE => {
            if info.affinity.is_some() {
                return Err(cancel_ddl_job(
                    active,
                    coded_refusal(
                        &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL,
                        "Unsupported ADD PARTITION of a table with AFFINITY option",
                    ),
                ));
            }
            let checked = check_add_partition_too_many_partitions(
                partition.read().definitions.len() + part_info.definitions.len(),
            )
            .and_then(|()| check_add_partition_value(&info, &part_info))
            .and_then(|()| check_add_partition_name_unique(&info, &part_info));
            if let Err(error) = checked {
                return Err(cancel_ddl_job(active, error));
            }
            let before = info.clone_like_go();
            let adding = part_info.definitions.snapshot();
            {
                let mut partition = partition.write();
                partition.adding_definitions = adding.clone().into();
                partition.ddl_state = SchemaState::REPLICA_ONLY;
                partition.ddl_action = active.job.type_;
            }
            // `updateVersionAndTableInfoWithCheck`.
            check_table_info_valid(&info)?;
            let mut write =
                update_version_and_table_info(txn, active, database_id, &info, true, start_ts)?;
            for definition in &adding {
                placement_policy::check_placement_policy_ref_valid_and_can_non_valid_job(
                    txn,
                    active,
                    &definition.placement_policy_ref,
                )?;
            }
            // Go: the new partitions' TiFlash PD rules must be set; a
            // refusal fails the step.
            if let Some((count, labels)) = tiflash_replica_spec(&info) {
                configure_tiflash_pd_for_partitions(true, &adding, count, &labels, info.id)?;
            }
            let bundles = alter_table_partition_bundles(txn, &info, adding.clone())
                .map_err(|error| cancel_ddl_job(active, error))?;
            // `alterTableLabelRule` over the table's ids and the adding ones.
            let mut spanning = info.clone_like_go();
            if let Some(partition) = &spanning.partition {
                let mut partition = partition.read().clone_like_go();
                let mut definitions = partition.definitions.snapshot();
                definitions.extend(adding);
                partition.definitions = definitions.into();
                spanning.partition = Some(GoShared::new(partition));
            }
            let mut label_rules = LabelRuleSteps::new();
            label_rules
                .partition(
                    &schema,
                    &before,
                    &spanning,
                    label_rules::PartitionLabelJob::AddOrReorganize,
                )
                .map_err(|error| cancel_ddl_job(active, error))?;
            active.job.schema_state = SchemaState::REPLICA_ONLY;
            write.placement_bundles = bundles;
            write.label_rules = label_rules.steps;
            Ok(action_step(write))
        }
        SchemaState::REPLICA_ONLY => {
            #[cfg(feature = "failpoints")]
            tidb_failpoint::inject(
                "github.com/pingcap/tidb/pkg/ddl/sleepBeforeReplicaOnly",
                |val| {
                    std::thread::sleep(std::time::Duration::from_secs(
                        u64::try_from(val.int()).unwrap_or(0),
                    ));
                },
            );
            // Here need do some tiflash replica complement check.
            if let Some(replica) = info.tiflash_replica.clone() {
                let (available, count) = {
                    let replica = replica.read();
                    (replica.available, replica.count)
                };
                if available {
                    // For available state, the new added partition should wait it's replica to
                    // be finished. Otherwise the query to this partition will be blocked.
                    let adding = partition.read().adding_definitions.snapshot();
                    let need_retry = match check_partition_replica(count, &adding, txn) {
                        Ok(need_retry) => need_retry,
                        Err(error) => {
                            return convert_add_table_partition_job2_rollback_job(
                                txn,
                                active,
                                database_id,
                                &info,
                                start_ts,
                                error,
                            );
                        }
                    };
                    if need_retry {
                        // The new added partition hasn't been replicated.
                        // Do nothing to the job this time, wait next worker round.
                        std::thread::sleep(TIFLASH_CHECK_TIDB_HTTP_API_HALF_INTERVAL);
                        // Set the error here which will lead this job exit when it's retry times beyond the limitation.
                        return Err(DdlPlanError::plain_refusal(
                            "[ddl] add partition wait for tiflash replica to complete",
                        ));
                    }
                }
            }

            // When TiFlash Replica is ready, we must move them into `AvailablePartitionIDs`.
            if let Some(replica) = &info.tiflash_replica {
                if replica.read().available {
                    for definition in part_info.definitions.snapshot().iter() {
                        // Go: a failed cache update only logs.
                        tidb_domain_infosync::tiflash_manager::update_tiflash_progress_cache(
                            definition.id,
                            1.0,
                        );
                    }
                    let mut replica = replica.write();
                    let mut ids = replica
                        .available_partition_ids
                        .iter()
                        .copied()
                        .collect::<Vec<_>>();
                    ids.extend(
                        part_info
                            .definitions
                            .snapshot()
                            .iter()
                            .map(|definition| definition.id),
                    );
                    replica.available_partition_ids = ids.into();
                }
            }
            // `updatePartitionInfo`: the adding definitions join the others.
            let adding_ids = {
                let mut partition = partition.write();
                let adding = partition.adding_definitions.snapshot();
                let mut definitions = partition.definitions.snapshot();
                definitions.extend(adding.iter().cloned());
                partition.definitions = definitions.into();
                partition.adding_definitions = Vec::new().into();
                adding
                    .iter()
                    .map(|definition| definition.id)
                    .collect::<Vec<_>>()
            };
            // Go `preSplitAndScatter(..., addingDefinitions, scatterScope)`.
            if let Some(store) = txn.region_store() {
                let scatter_scope = active
                    .job
                    .get_system_var(tidb_vardef::tidb_vars::TIDB_SCATTER_REGION)
                    .map(|scope| scope.to_utf8_lossy_go())
                    .unwrap_or_default();
                crate::pre_split::pre_split_and_scatter_parts(
                    store.as_ref(),
                    &info,
                    &adding_ids,
                    &scatter_scope,
                    &crate::pre_split::system_session_zone(),
                );
            }
            {
                let mut partition = partition.write();
                partition.ddl_state = SchemaState::NONE;
                partition.ddl_action = ActionType::ACTION_NONE;
            }
            let mut write =
                update_version_and_table_info(txn, active, database_id, &info, true, start_ts)?;
            if !tidb_metadef::is_mem_or_sys_db(&schema.go_to_lower()) {
                append_schema_change_mutations(
                    txn,
                    active.job.id,
                    &[(
                        -1,
                        SchemaChangeEvent::new_add_partition_event(
                            info.clone_like_go(),
                            event_partition_info(part_info.definitions.snapshot()),
                        ),
                    )],
                )?;
            }
            active.job.finish_table_job(
                JobState::DONE,
                SchemaState::PUBLIC,
                write.schema_version,
                Some(GoShared::new(info)),
            );
            Ok(action_step(write))
        }
        state => Err(invalid_partition_state(state)),
    }
}

/// Go `rollbackLikeDropPartition`, for an ADD PARTITION and a partition
/// reorganization: the adding definitions (never used) go with their label
/// rules, and the placement bundles are rebuilt without them.
pub(super) fn rollback_like_drop_partition(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = table_partition_args(active)?;
    let info = checked_job_table(txn, active, true)?.read().clone_like_go();
    let database_id = active.job.schema_id;
    // Like DROP INDEX, index copies stop taking writes for one schema version
    // before being removed: the rollback conversion moved every copy that is
    // not delete only to write only.
    let mut stop_writes = false;
    for index in info.indices.iter_deref() {
        let mut index = index.write();
        if index.state == SchemaState::WRITE_ONLY {
            index.state = SchemaState::DELETE_ONLY;
            stop_writes = true;
        }
    }
    if stop_writes {
        let write = update_version_and_table_info(txn, active, database_id, &info, true, start_ts)?;
        return Ok(action_step(write));
    }
    let partition = job_partition(active, &info)?;
    let schema = active.job.schema_name.to_string();
    // The table as the label rules know it: the adding partitions included.
    let before = {
        let mut before = info.clone_like_go();
        if let Some(partition) = &before.partition {
            let mut partition = partition.read().clone_like_go();
            let mut definitions = partition.definitions.snapshot();
            definitions.extend(partition.adding_definitions.snapshot());
            partition.definitions = definitions.into();
            before.partition = Some(GoShared::new(partition));
        }
        before
    };
    // `removePartitionAddingDefinitionsFromTableInfo`.
    let mut physical_table_ids = {
        let mut partition = partition.write();
        partition.dropping_definitions = Vec::new().into();
        let ids = partition
            .adding_definitions
            .snapshot()
            .iter()
            .map(|definition| definition.id)
            .collect::<Vec<_>>();
        partition.adding_definitions = Vec::new().into();
        ids
    };
    let mut label_rules = LabelRuleSteps::new();
    label_rules
        .partition(
            &schema,
            &before,
            &info,
            label_rules::PartitionLabelJob::Drop,
        )
        .map_err(|error| cancel_ddl_job(active, error))?;
    let mut info = info;
    // ALTER TABLE ... PARTITION BY: the new table id goes too, and a table
    // that was not partitioned before is again.
    let part_info = args
        .read()
        .part_info
        .get()
        .map(|info| info.read().clone_like_go())
        .unwrap_or_default();
    if part_info.partition_type != tidb_ast::PartitionType::NONE {
        if part_info.new_table_id != 0 {
            physical_table_ids.push(part_info.new_table_id);
        }
        let reset = {
            let partition = partition.read();
            partition.partition_type == tidb_ast::PartitionType::NONE
                || partition.ddl_type == tidb_ast::PartitionType::NONE
        };
        if reset {
            info.partition = None;
        }
    }
    // The index copies the job created (delete only by now) go with it, each
    // removal visible to the next one's column-flag and hidden-column cleanup.
    let mut old_global_indexes = Vec::new();
    let delete_only = info
        .indices
        .iter_deref()
        .filter(|index| index.read().state == SchemaState::DELETE_ONLY)
        .map(|index| index.read().clone_like_go())
        .collect::<Vec<_>>();
    for index in delete_only {
        super::add_index::remove_index_and_hidden_columns(&mut info, &index);
        if index.global {
            old_global_indexes.push(tidb_model::TableIDIndexID {
                table_id: info.id,
                index_id: index.id,
            });
        }
    }
    if let Some(partition) = &info.partition {
        partition.write().clear_reorg_intermediate_info();
    }
    let bundles = alter_table_partition_bundles(txn, &info, Vec::new())
        .map_err(|error| cancel_ddl_job(active, error))?;
    let mut write = update_version_and_table_info(txn, active, database_id, &info, true, start_ts)?;
    active.job.finish_table_job(
        JobState::ROLLBACK_DONE,
        SchemaState::NONE,
        write.schema_version,
        Some(GoShared::new(info)),
    );
    {
        let args = args.write();
        args.old_physical_table_ids
            .set(GoSharedSlice::from_vec(physical_table_ids));
        args.old_global_indexes
            .set(GoSharedSlice::from_vec(old_global_indexes));
    }
    active.job.fill_finished_args(Some(args));
    write.placement_bundles = bundles;
    write.label_rules = label_rules.steps;
    Ok(action_step(write))
}

/// Go `onDropTablePartition`'s `CheckDropTablePartition`, against the table
/// the job steps.
fn check_drop_table_partition(info: &TableInfo, names: &[String]) -> Result<(), DdlPlanError> {
    if info.get_partition_info().is_none() {
        return Err(admission(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED.gen_with_stack_by_args(&[]),
        )));
    }
    tidb_ddl_build::partition_ddl::check_drop_table_partition(info, names).map_err(admission)
}

/// Go `updateDroppingPartitionInfo`.
fn update_dropping_partition_info(
    partition: &GoShared<tidb_model::partition::PartitionInfo>,
    names: &[String],
) {
    let mut partition = partition.write();
    let (dropping, kept): (Vec<_>, Vec<_>) = partition
        .definitions
        .snapshot()
        .into_iter()
        .partition(|definition| names.iter().any(|name| definition.name.lowercase() == name));
    partition.definitions = kept.into();
    partition.dropping_definitions = dropping.into();
}

/// Go `onDropTablePartition`.
pub(super) fn on_drop_table_partition(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
    reorg_outcome: Option<&ReorgOutcome>,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = table_partition_args(active)?;
    let names = args
        .read()
        .part_names
        .get()
        .snapshot()
        .into_iter()
        .map(|name| name.to_string())
        .collect::<Vec<_>>();
    let info = checked_job_table(txn, active, true)?.read().clone_like_go();
    let database_id = active.job.schema_id;
    let schema = active.job.schema_name.to_string();
    match active.job.schema_state {
        SchemaState::PUBLIC => {
            check_drop_table_partition(&info, &names)
                .map_err(|error| cancel_ddl_job(active, error))?;
            let partition = job_partition(active, &info)?;
            // Only marked: the partitions are neither read nor written, but
            // stay in the definitions until every node knows it.
            let original = partition.read().definitions.snapshot();
            update_dropping_partition_info(&partition, &names);
            {
                let mut partition = partition.write();
                partition.definitions = original.into();
                partition.ddl_state = SchemaState::WRITE_ONLY;
                partition.ddl_action = active.job.type_;
            }
            active.job.schema_state = SchemaState::WRITE_ONLY;
            let write =
                update_version_and_table_info(txn, active, database_id, &info, true, start_ts)?;
            Ok(action_step(write))
        }
        SchemaState::WRITE_ONLY => {
            let partition = job_partition(active, &info)?;
            let before = info.clone_like_go();
            update_dropping_partition_info(&partition, &names);
            let mut label_rules = LabelRuleSteps::new();
            label_rules
                .partition(
                    &schema,
                    &before,
                    &info,
                    label_rules::PartitionLabelJob::Drop,
                )
                .map_err(|error| cancel_ddl_job(active, error))?;
            let dropping = partition.read().dropping_definitions.snapshot();
            let mut bundles = dropped_partition_bundles(txn, &info, &dropping)
                .map_err(|error| cancel_ddl_job(active, error))?;
            // The table's bundle loses the dropped partitions' rules.
            bundles
                .extend(table_bundle(txn, &info).map_err(|error| cancel_ddl_job(active, error))?);
            partition.write().ddl_state = SchemaState::DELETE_ONLY;
            active.job.schema_state = SchemaState::DELETE_ONLY;
            let mut write =
                update_version_and_table_info(txn, active, database_id, &info, true, start_ts)?;
            write.placement_bundles = bundles;
            write.label_rules = label_rules.steps;
            Ok(action_step(write))
        }
        // Not a real delete-only state: it makes sure no node still sees
        // the old partitions when the reorganization runs.
        SchemaState::DELETE_ONLY => {
            let partition = job_partition(active, &info)?;
            partition.write().ddl_state = SchemaState::DELETE_REORGANIZATION;
            active.job.schema_state = SchemaState::DELETE_REORGANIZATION;
            let write =
                update_version_and_table_info(txn, active, database_id, &info, true, start_ts)?;
            Ok(action_step(write))
        }
        SchemaState::DELETE_REORGANIZATION => {
            let partition = job_partition(active, &info)?;
            let dropped = partition.read().dropping_definitions.snapshot();
            let physical_table_ids = dropped
                .iter()
                .map(|definition| definition.id)
                .collect::<Vec<_>>();
            if has_global_index(&info) {
                let old_info = table_info_with_dropping_partitions(&info);
                if let Some(step) = clean_global_index_entries_from_dropped_partitions(
                    txn,
                    active,
                    &old_info,
                    &physical_table_ids,
                    reorg_outcome,
                )? {
                    return Ok(step);
                }
            }
            remove_tiflash_available_partition_ids(&info, &physical_table_ids);
            {
                let mut partition = partition.write();
                partition.dropping_definitions = Vec::new().into();
                partition.ddl_state = SchemaState::NONE;
                partition.ddl_action = ActionType::ACTION_NONE;
            }
            active.job.schema_state = SchemaState::NONE;
            // `SetSchemaDiffForDropTablePartition`.
            let affects = build_placement_affects(&physical_table_ids, &physical_table_ids);
            let mut write =
                table_step_with_diff(txn, active, database_id, &info, true, start_ts, |diff| {
                    diff.affected_options = affects.into()
                })?;
            if !tidb_metadef::is_mem_or_sys_db(&schema.go_to_lower()) {
                append_schema_change_mutations(
                    txn,
                    active.job.id,
                    &[(
                        -1,
                        SchemaChangeEvent::new_drop_partition_event(
                            info.clone_like_go(),
                            event_partition_info(dropped),
                        ),
                    )],
                )?;
            }
            active.job.finish_table_job(
                JobState::DONE,
                SchemaState::NONE,
                write.schema_version,
                Some(GoShared::new(info.clone_like_go())),
            );
            // The delete range reads the old partitions from the finished
            // args.
            args.write()
                .old_physical_table_ids
                .set(GoSharedSlice::from_vec(physical_table_ids));
            active.job.fill_finished_args(Some(args));
            Ok(action_step(write))
        }
        state => Err(invalid_partition_state(state)),
    }
}

/// Go `onTruncateTablePartition`.
pub(super) fn on_truncate_table_partition(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
    reorg_outcome: Option<&ReorgOutcome>,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    // Only the first step may still cancel the job on a fault.
    let can_cancel = active.job.schema_state == SchemaState::PUBLIC;
    let fault = |active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
                 error: DdlPlanError| {
        if can_cancel {
            cancel_ddl_job(active, error)
        } else {
            error
        }
    };
    let args = match tidb_model::get_truncate_table_args(&mut active.job) {
        Ok(Some(args)) => args,
        Ok(None) => {
            return Err(fault(
                active,
                DdlPlanError::Encode("TRUNCATE PARTITION has nil args".to_owned()),
            ))
        }
        Err(error) => return Err(fault(active, DdlPlanError::Encode(error.to_string()))),
    };
    let (old_ids, new_ids) = {
        let args = args.read();
        (
            args.old_partition_ids.get().snapshot(),
            args.new_partition_ids.get().snapshot(),
        )
    };
    if old_ids.len() != new_ids.len() {
        return Err(fault(
            active,
            DdlPlanError::Encode("len(oldIDs) must be the same as len(newIDs)".to_owned()),
        ));
    }
    // Go `GetTableInfoAndCancelFaultJob`: the decoded table itself, not a
    // `Clone` (which would turn its nil definition lists into empty ones).
    let info = checked_job_table(txn, active, true)?.read().clone();
    let Some(partition) = info.partition.clone() else {
        return Err(fault(
            active,
            admission(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED.gen_with_stack_by_args(&[]),
            )),
        ));
    };
    if active.job.is_rollingback() {
        // Go master 727915525b9: the error that started the rollback.
        let rollback_err = active
            .job
            .error
            .as_ref()
            .map_or_else(cancelled_ddl_job_error, |error| {
                DdlPlanError::from(error.read().clone())
            });
        return convert_truncate_table_partition_job2_rollback_job(
            txn,
            active,
            &info,
            start_ts,
            rollback_err,
        );
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/truncatePartCancel1")
        .is_some_and(|val| val.bool())
    {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::Encode("Injected error by truncatePartCancel1".to_owned()),
        ));
    }
    let database_id = active.job.schema_id;
    let schema = active.job.schema_name.to_string();
    match active.job.schema_state {
        SchemaState::PUBLIC => {
            // A queued job can still reference partitions a previous DDL has
            // replaced.
            let mut post_definitions = partition.read().definitions.snapshot();
            let (_, replacements) =
                replace_truncate_partitions(&mut post_definitions, &old_ids, &new_ids);
            // Prepare the full post-truncate affinity group set while
            // cancellation is still safe. Publishing new partition ids before
            // this succeeds can lose data if a later PD failure cancels the
            // job instead of finishing the truncate, and passing the post
            // definitions also backfills missing groups for untouched
            // partitions (e.g. tables created before PD supported affinity).
            if info.affinity.is_some() {
                let inherit_policy_from =
                    crate::ddl_affinity::affinity_policy_sources_of_truncate_partition(
                        &info, &old_ids, &new_ids,
                    );
                if let Err(error) = crate::ddl_affinity::create_replacement_affinity_groups_in_pd(
                    &info,
                    &inherit_policy_from,
                    &post_definitions,
                ) {
                    return convert_truncate_table_partition_job2_rollback_job(
                        txn,
                        active,
                        &info,
                        start_ts,
                        pd_step_error(None, error),
                    );
                }
                args.write().affinity_groups_prepared = GoField::new(true);
                active.job.fill_args(Some(args.clone()));
            }
            // `IDsInDDLToIgnore` uses these ids to filter global index entries.
            {
                let mut partition = partition.write();
                partition.new_partition_ids =
                    get_partition_ids_from_definitions(&replacements).into();
                partition.ddl_action = ActionType::ACTION_TRUNCATE_TABLE_PARTITION;
                partition.ddl_state = SchemaState::WRITE_ONLY;
            }
            active.job.schema_state = SchemaState::WRITE_ONLY;
            let write =
                update_version_and_table_info(txn, active, database_id, &info, true, start_ts)?;
            Ok(action_step(write))
        }
        SchemaState::WRITE_ONLY => {
            // Still reversible: nothing writes to the new partitions yet.
            // During a rolling upgrade, an older DDL owner can advance a job
            // to write-only without preparing affinity groups. Prepare them
            // here before publishing new partition ids so PD errors can
            // still roll back cleanly instead of retrying indefinitely in
            // delete-reorganization.
            if info.affinity.is_some() && !args.read().affinity_groups_prepared.get() {
                let mut post_definitions = partition.read().definitions.snapshot();
                replace_truncate_partitions(&mut post_definitions, &old_ids, &new_ids);
                let inherit_policy_from =
                    crate::ddl_affinity::affinity_policy_sources_of_truncate_partition(
                        &info, &old_ids, &new_ids,
                    );
                if let Err(error) = crate::ddl_affinity::create_replacement_affinity_groups_in_pd(
                    &info,
                    &inherit_policy_from,
                    &post_definitions,
                ) {
                    return convert_truncate_table_partition_job2_rollback_job(
                        txn,
                        active,
                        &info,
                        start_ts,
                        pd_step_error(None, error),
                    );
                }
                args.write().affinity_groups_prepared = GoField::new(true);
                active.job.fill_args(Some(args.clone()));
            }
            let before = info.clone_like_go();
            let (old_definitions, new_definitions) = {
                let partition = partition.read();
                let mut definitions = partition.definitions.snapshot();
                let replaced = replace_truncate_partitions(&mut definitions, &old_ids, &new_ids);
                for (ordinal, definition) in definitions.into_iter().enumerate() {
                    partition
                        .definitions
                        .update(ordinal, |current| current.id = definition.id);
                }
                replaced
            };
            let mut bundles = Vec::new();
            let mut label_rules = LabelRuleSteps::new();
            if !new_definitions.is_empty() {
                clear_truncate_partition_tiflash_status(
                    &info,
                    &new_definitions,
                    &get_partition_ids_from_definitions(&old_definitions),
                )?;
                // `publishTruncatePartitionPlacementBundles`.
                let policies = load_policies(txn)?;
                bundles = tidb_placement::new_partition_list_bundles(&policies, &new_definitions)
                    .map_err(bundle_error)?;
                bundles.extend(table_bundle(txn, &info)?);
                bundles.extend(dropped_partition_bundles(txn, &info, &old_definitions)?);
                // `updateTruncatePartitionLabelRules`.
                label_rules.partition(
                    &schema,
                    &before,
                    &info,
                    label_rules::PartitionLabelJob::Truncate,
                )?;
            }
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/truncatePartFail1")
                .is_some_and(|val| val.bool())
            {
                active.job.error_count += tidb_vardef::ddl_error_count_limit() / 2;
                return Err(DdlPlanError::Encode(
                    "Injected error by truncatePartFail1".to_owned(),
                ));
            }
            // Global-index reads skip entries of the old partitions now; the
            // new ones no longer need filtering.
            {
                let mut partition = partition.write();
                partition.dropping_definitions = old_definitions.into();
                partition.ddl_state = SchemaState::DELETE_ONLY;
            }
            active.job.schema_state = SchemaState::DELETE_ONLY;
            let mut write =
                update_version_and_table_info(txn, active, database_id, &info, true, start_ts)?;
            write.placement_bundles = bundles;
            write.label_rules = label_rules.steps;
            Ok(action_step(write))
        }
        SchemaState::DELETE_ONLY => {
            partition.write().ddl_state = SchemaState::DELETE_REORGANIZATION;
            active.job.schema_state = SchemaState::DELETE_REORGANIZATION;
            let write =
                update_version_and_table_info(txn, active, database_id, &info, true, start_ts)?;
            Ok(action_step(write))
        }
        SchemaState::DELETE_REORGANIZATION => {
            // The old partitions are no longer accessible but still referenced
            // by the global indexes: clear them.
            let old_definitions = partition.read().dropping_definitions.snapshot();
            let dropped_ids = get_partition_ids_from_definitions(&old_definitions);
            if !dropped_ids.is_empty() {
                if let Some(step) = clean_global_index_entries_from_dropped_partitions(
                    txn,
                    active,
                    &table_info_with_dropping_partitions(&info),
                    &dropped_ids,
                    reorg_outcome,
                )? {
                    return Ok(step);
                }
            }
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/truncatePartFail2")
                .is_some_and(|val| val.bool())
            {
                active.job.error_count += tidb_vardef::ddl_error_count_limit() / 2;
                return Err(DdlPlanError::Encode(
                    "Injected error by truncatePartFail2".to_owned(),
                ));
            }
            // The dropping definitions hold only the partitions replaced at
            // write-only; their replacements are found by old id, because
            // the queued ids can be stale.
            let new_id_by_old_id: std::collections::HashMap<i64, i64> = old_ids
                .iter()
                .copied()
                .zip(new_ids.iter().copied())
                .collect();
            let new_definitions = old_definitions
                .iter()
                .map(|definition| {
                    let mut definition = definition.clone_like_go();
                    definition.id = new_id_by_old_id
                        .get(&definition.id)
                        .copied()
                        .unwrap_or_default();
                    definition
                })
                .collect::<Vec<_>>();
            {
                let mut partition = partition.write();
                partition.dropping_definitions = Vec::new().into();
                partition.new_partition_ids = Vec::new().into();
                partition.ddl_state = SchemaState::NONE;
                partition.ddl_action = ActionType::ACTION_NONE;
            }
            // Backfill groups for all current partitions if an older owner
            // already published the replacement without preparing affinity
            // groups. Retry on failure because the replacement is already
            // visible.
            if info.affinity.is_some() && !args.read().affinity_groups_prepared.get() {
                let inherit_policy_from =
                    crate::ddl_affinity::affinity_policy_sources_of_truncate_partition(
                        &info, &old_ids, &new_ids,
                    );
                crate::ddl_affinity::create_replacement_affinity_groups_in_pd(
                    &info,
                    &inherit_policy_from,
                    &[],
                )
                .map_err(|error| pd_step_error(None, error))?;
            }
            // Keep old partition affinity groups until delete-range GC removes
            // them after the GC safe point, so flashback/recover can retain
            // them (Go master 6cc48a0c639).
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/truncatePartFail3")
                .is_some_and(|val| val.bool())
            {
                active.job.error_count += tidb_vardef::ddl_error_count_limit() / 2;
                return Err(DdlPlanError::Encode(
                    "Injected error by truncatePartFail3".to_owned(),
                ));
            }
            active.job.schema_state = SchemaState::NONE;
            // `SetSchemaDiffForTruncateTablePartition` with
            // `ShouldUpdateAffectedPartitions`, over the matched pairs; the
            // queued arguments stay for retries.
            let affects = build_placement_affects(
                &dropped_ids,
                &get_partition_ids_from_definitions(&new_definitions),
            );
            let mut write =
                table_step_with_diff(txn, active, database_id, &info, true, start_ts, |diff| {
                    diff.affected_options = affects.into()
                })?;
            if !tidb_metadef::is_mem_or_sys_db(&schema.go_to_lower()) {
                append_schema_change_mutations(
                    txn,
                    active.job.id,
                    &[(
                        -1,
                        SchemaChangeEvent::new_truncate_partition_event(
                            info.clone_like_go(),
                            event_partition_info(new_definitions),
                            event_partition_info(old_definitions),
                        ),
                    )],
                )?;
            }
            active.job.finish_table_job(
                JobState::DONE,
                SchemaState::NONE,
                write.schema_version,
                Some(GoShared::new(info)),
            );
            // The delete range reads the old partitions from the finished
            // args.
            active
                .job
                .fill_finished_args(Some(GoShared::new(tidb_model::TruncateTableArgs {
                    old_partition_ids: GoField::new(GoSharedSlice::from_vec(dropped_ids)),
                    ..tidb_model::TruncateTableArgs::default()
                })));
            Ok(action_step(write))
        }
        state => Err(invalid_partition_state(state)),
    }
}

/// Go `replaceTruncatePartitions`: each old id's definition takes its new
/// id; returns the replaced definitions as they were and as they are.
fn replace_truncate_partitions(
    definitions: &mut [tidb_model::PartitionDefinition],
    old_ids: &[i64],
    new_ids: &[i64],
) -> (
    Vec<tidb_model::PartitionDefinition>,
    Vec<tidb_model::PartitionDefinition>,
) {
    let mut old_definitions = Vec::with_capacity(old_ids.len());
    let mut new_definitions = Vec::with_capacity(old_ids.len());
    for (old_id, new_id) in old_ids.iter().zip(new_ids) {
        if let Some(definition) = definitions
            .iter_mut()
            .find(|definition| definition.id == *old_id)
        {
            old_definitions.push(definition.clone_like_go());
            definition.id = *new_id;
            new_definitions.push(definition.clone_like_go());
        }
    }
    (old_definitions, new_definitions)
}

/// Go `getPartitionIDsFromDefinitions`.
fn get_partition_ids_from_definitions(definitions: &[tidb_model::PartitionDefinition]) -> Vec<i64> {
    definitions.iter().map(|definition| definition.id).collect()
}

/// Go `clearTruncatePartitionTiflashStatus`: the new partitions' TiFlash PD
/// rules first, a refusal failing the step; then the replica is not
/// available and the old partitions leave its available list.
fn clear_truncate_partition_tiflash_status(
    info: &TableInfo,
    new_partitions: &[tidb_model::PartitionDefinition],
    old_ids: &[i64],
) -> Result<(), DdlPlanError> {
    let Some((count, labels)) = tiflash_replica_spec(info) else {
        return Ok(());
    };
    let mut result =
        configure_tiflash_pd_for_partitions(true, new_partitions, count, &labels, info.id);
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/FailTiFlashTruncatePartition")
        .is_some()
    {
        result = Err(DdlPlanError::Encode("enforced error".to_owned()));
    }
    if let Err(error) = result {
        tidb_ddl_logutil::ddl_logger().error(
            "ConfigureTiFlashPDForPartitions fails",
            &[tidb_log::Field::new(
                "error",
                tidb_log::Value::Str(error.to_string()),
            )],
        );
        return Err(error);
    }
    if let Some(replica) = &info.tiflash_replica {
        replica.write().available = false;
    }
    // Set partition replica become unavailable.
    remove_tiflash_available_partition_ids(info, old_ids);
    Ok(())
}

/// Go `rollingbackTruncateTablePartition`.
pub(super) fn rollingback_truncate_table_partition(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    // Go `GetTableInfoAndCancelFaultJob`, without a `Clone`.
    let info = checked_job_table(txn, active, true)?.read().clone();
    if info.partition.is_none() {
        return Err(cancelled_ddl_job(active));
    }
    convert_truncate_table_partition_job2_rollback_job(
        txn,
        active,
        &info,
        start_ts,
        cancelled_ddl_job_error(),
    )
}

/// Go `convertTruncateTablePartitionJob2RollbackJob`.
fn convert_truncate_table_partition_job2_rollback_job(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &TableInfo,
    start_ts: u64,
    otherwise_err: DdlPlanError,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    // Past write-only the new partitions may hold rows, which a rollback
    // would lose: roll on.
    if !active.job.is_rollbackable() {
        active.job.state = JobState::RUNNING;
        return Ok(job_control_step(&active.job));
    }
    let partition = info.partition.clone().expect("a partitioned table");
    let args = tidb_model::get_truncate_table_args(&mut active.job);
    if info
        .affinity
        .as_ref()
        .is_some_and(|affinity| affinity.read().level == "partition")
    {
        // PD may have created groups before the replacement ids reached the
        // table metadata.
        let delete_err = match &args {
            Ok(Some(args)) => {
                let new_ids = args.read().new_partition_ids.get().snapshot();
                if new_ids.is_empty() {
                    None
                } else {
                    crate::ddl_affinity::delete_table_affinity_groups_with_timeout(
                        info,
                        Some(&crate::ddl_affinity::partition_definitions_from_ids(
                            &new_ids,
                        )),
                    )
                    .err()
                }
            }
            Ok(None) => None,
            Err(error) => Some(error.to_string()),
        };
        if let Some(error) = delete_err {
            tidb_ddl_logutil::ddl_logger().warn(
                "failed to delete replacement partition affinity groups during rollback",
                &[
                    tidb_log::Field::new("error", tidb_log::Value::Str(error)),
                    tidb_log::Field::new("tableID", tidb_log::Value::I64(info.id)),
                ],
            );
        }
    }
    let changed = {
        let partition = partition.read();
        partition.new_partition_ids.len() != 0
            || partition.ddl_action != ActionType::ACTION_NONE
            || partition.ddl_state != SchemaState::NONE
    };
    if changed {
        // Only metadata to undo, since no new partition was used yet.
        {
            let mut partition = partition.write();
            partition.new_partition_ids = Vec::new().into();
            partition.ddl_action = ActionType::ACTION_NONE;
            partition.ddl_state = SchemaState::NONE;
        }
        // Go master 727915525b9: transitioning into rolling back makes the
        // step re-encode the job arguments, so refill the decoded args first
        // to keep the V1/V2 partition ids intact.
        if let Ok(Some(args)) = args {
            active.job.fill_args(Some(args));
        }
        let write =
            update_version_and_table_info(txn, active, active.job.schema_id, info, true, start_ts)?;
        active.job.state = JobState::ROLLINGBACK;
        super::step_savepoint::keep_rollback_transition(txn, write.schema_version);
        return Ok(PersistedDdlActionStep {
            write,
            update_raw_args: true,
            run_error: Some(otherwise_err),
            reorg: None,
        });
    }
    // No change yet: cancel the job.
    Err(cancel_ddl_job(active, otherwise_err))
}

/// Go `dbterror.ErrCancelledDDLJob`.
fn cancelled_ddl_job_error() -> DdlPlanError {
    DdlPlanError::from(
        tidb_dbterror::ERR_CANCELLED_DDL_JOB.generate(tidb_errno::errname::ErrCancelledDDLJob.raw),
    )
}

/// Go `tiflashCheckTiDBHTTPAPIHalfInterval`.
const TIFLASH_CHECK_TIDB_HTTP_API_HALF_INTERVAL: std::time::Duration =
    std::time::Duration::from_millis(2500);

/// Go `checkPartitionReplica`: whether the adding partitions must still wait
/// for a TiFlash peer on each of their regions.
pub(super) fn check_partition_replica(
    replica_count: u64,
    adding_definitions: &[tidb_model::PartitionDefinition],
    txn: &JobTxn<'_>,
) -> Result<bool, DdlPlanError> {
    #[cfg(feature = "failpoints")]
    {
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockWaitTiFlashReplica")
            .is_some_and(|val| val.bool())
        {
            return Ok(true);
        }
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockWaitTiFlashReplicaOK")
            .is_some_and(|val| val.bool())
        {
            return Ok(false);
        }
    }

    let tiflash_enabled = tidb_config::config_tree::config::get_global_config()
        .cse
        .is_tiflash_enabled();
    if !tiflash_enabled {
        return Ok(false);
    }

    let pd_cli = txn
        .region_store()
        .ok_or_else(|| DdlPlanError::plain_refusal("region cache unavailable"))?;
    let stores = pd_cli
        .pd_get_all_stores()
        .map_err(DdlPlanError::plain_refusal)?;
    // Check whether stores have `count` tiflash engines.
    let tiflash_store_count = stores
        .iter()
        .filter(|store| store_has_engine_tiflash_label(store))
        .count() as u64;
    if replica_count > tiflash_store_count {
        return Err(DdlPlanError::plain_refusal(format!(
            "[ddl] the tiflash replica count: {replica_count} should be less than the total tiflash server count: {tiflash_store_count}"
        )));
    }
    for p_def in adding_definitions {
        let (start_key, end_key) = tidb_tablecodec::table_key::get_table_handle_key_range(p_def.id);
        let regions = pd_cli
            .pd_batch_scan_regions(&start_key, &end_key)
            .map_err(DdlPlanError::plain_refusal)?;
        // For every region in the partition, if it has some corresponding peers and
        // no pending peers, that means the replication has completed.
        for region in regions {
            #[allow(unused_mut)]
            let mut tiflash_peer_at_least_one =
                check_tiflash_peer_store_at_least_one(&stores, &region.peers);
            #[cfg(feature = "failpoints")]
            tidb_failpoint::inject(
                "github.com/pingcap/tidb/pkg/ddl/ForceTiflashNotAvailable",
                |val| {
                    tiflash_peer_at_least_one = val.bool();
                },
            );
            // It's unnecessary to wait all tiflash peer to be replicated.
            // Here only make sure that tiflash peer count > 0 (at least one).
            if tiflash_peer_at_least_one {
                continue;
            }
            tidb_ddl_logutil::ddl_logger().info(
                "partition replicas check failed in replica-only DDL state",
                &[
                    tidb_log::Field::new("pID", tidb_log::Value::I64(p_def.id)),
                    tidb_log::Field::new("wait region ID", tidb_log::Value::U64(region.id)),
                    tidb_log::Field::new(
                        "tiflash peer at least one",
                        tidb_log::Value::Bool(tiflash_peer_at_least_one),
                    ),
                ],
            );
            return Ok(true);
        }
    }
    tidb_ddl_logutil::ddl_logger()
        .info("partition replicas check ok in replica-only DDL state", &[]);
    Ok(false)
}

/// Go `checkTiFlashPeerStoreAtLeastOne`.
fn check_tiflash_peer_store_at_least_one(
    stores: &[tidb_kv::region_map::PdStoreMeta],
    peers: &[tidb_kv::region_map::PdPeer],
) -> bool {
    peers.iter().any(|peer| {
        stores
            .iter()
            .any(|store| peer.store_id == store.id && store_has_engine_tiflash_label(store))
    })
}

/// Go `storeHasEngineTiFlashLabel`.
fn store_has_engine_tiflash_label(store: &tidb_kv::region_map::PdStoreMeta) -> bool {
    store.labels.iter().any(|(key, value)| {
        key == tidb_placement::ENGINE_LABEL_KEY && value == tidb_placement::ENGINE_LABEL_TIFLASH
    })
}

/// Go `convertAddTablePartitionJob2RollbackJob`: the job turns to roll back
/// its adding partitions, failing with `otherwise_err`.
fn convert_add_table_partition_job2_rollback_job(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    database_id: i64,
    tbl_info: &TableInfo,
    start_ts: u64,
    otherwise_err: DdlPlanError,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let adding_definitions = tbl_info
        .get_partition_info()
        .map(|partition| partition.read().adding_definitions.snapshot())
        .unwrap_or_default();
    let args = GoShared::new(tidb_model::TablePartitionArgs {
        part_names: GoField::new(GoSharedSlice::from_vec(
            adding_definitions
                .iter()
                .map(|definition| definition.name.lowercase().to_owned().into())
                .collect(),
        )),
        ..tidb_model::TablePartitionArgs::default()
    });
    tidb_model::fill_rollback_args_for_add_partition(&mut active.job, Some(&args));
    let write = update_version_and_table_info(txn, active, database_id, tbl_info, true, start_ts)?;
    active.job.state = JobState::ROLLINGBACK;
    super::step_savepoint::keep_rollback_transition(txn, write.schema_version);
    Ok(PersistedDdlActionStep {
        write,
        update_raw_args: true,
        run_error: Some(otherwise_err),
        reorg: None,
    })
}

/// Go `rollingbackAddTablePartition` and `rollingbackDropTablePartition`.
pub(super) fn rollingback_add_table_partition(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let info = checked_job_table(txn, active, true)?.read().clone_like_go();
    let database_id = active.job.schema_id;
    match active.job.type_ {
        ActionType::ACTION_ADD_TABLE_PARTITION => {
            let adding = info
                .get_partition_info()
                .map(|partition| partition.read().adding_definitions.snapshot())
                .unwrap_or_default();
            // Not yet replica-only: nothing to undo.
            if adding.is_empty() {
                return Err(cancelled_ddl_job(active));
            }
            convert_add_table_partition_job2_rollback_job(
                txn,
                active,
                database_id,
                &info,
                start_ts,
                DdlPlanError::from(
                    tidb_dbterror::ERR_CANCELLED_DDL_JOB
                        .generate(tidb_errno::errname::ErrCancelledDDLJob.raw),
                ),
            )
        }
        // `cancelOnlyNotHandledJob(job, model.StatePublic)`.
        ActionType::ACTION_DROP_TABLE_PARTITION => {
            if active.job.schema_state == SchemaState::PUBLIC {
                return Err(cancelled_ddl_job(active));
            }
            active.job.state = JobState::RUNNING;
            Ok(job_control_step(&active.job))
        }
        // Go `rollingbackTruncateTablePartition`; the job stays cancelling
        // after a metadata undo and is cancelled at its next visit.
        action => unreachable!("{action} is not an add or drop partition job"),
    }
}
