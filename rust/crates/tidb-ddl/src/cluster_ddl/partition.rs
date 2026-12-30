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
//! (`hashPartitionManagement`): `reorganize_partition.rs`.

use super::add_index::{action_step, job_batch_size, job_concurrency, get_ddl_reorg_handle, reorg_step, reorg_sub_job, AddIndexReorg, ReorgOutcome, ReorgResult, ReorgStageRequest};
use super::table::{finish_table_job, job_args, update_version_and_table_info, update_version_and_table_info_with_check};
use super::executor_alter::{Executor, ExecutorError, ExecutorResult};
use super::*;
use crate::executor::ExecutorStore;
use tidb_ddl_build::ddl_executor::{build_added_partition_info, PartitionSpec, PartitionSpecType};
use tidb_ddl_build::partition_interval::{
    generate_part_defs_from_interval, get_partition_interval_from_table, IntervalStatement,
};
use tidb_ddl_build::session_pool::ReorgSessionVars;
use tidb_model::Ident;

/// A refusal the shared partition implementation raised.
fn admission(error: tidb_terror::MysqlError) -> DdlPlanError {
    DdlPlanError::Admission(DdlAdmissionError::from_mysql_error(error))
}

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `executor.AddTablePartitions`.
    pub(super) fn add_table_partitions(
        &mut self,
        ident: &Ident,
        spec: &PartitionSpec<'_>,
        if_not_exists: bool,
    ) -> ExecutorResult {
        let (schema, stored) = self.get_schema_and_table_by_ident(ident)?;
        let meta = stored.read().clone();
        let Some(partition) = meta.get_partition_info() else {
            return Err(partition_mgmt_on_nonpartitioned());
        };
        let partition = partition.read().clone();
        refuse_affinity(&meta, "ADD PARTITION")?;
        if matches!(partition.partition_type, tidb_ast::PartitionType::HASH | tidb_ast::PartitionType::KEY) {
            // Add partition for hash/key is actually a reorganize partition
            // operation and not a metadata only change!
            if let PartitionSpecType::AddLastPartition(_) = spec.tp {
                return Err(general_unsupported("LAST PARTITION of HASH/KEY partitioned table"));
            }
            return self.hash_partition_management(ident, spec, &partition);
        }
        let ctx = self.context.metabuild_context();
        let mut part_info = build_added_partition_info(&ctx, &meta, spec)?;
        if partition.partition_type == tidb_ast::PartitionType::LIST && partition.get_default_list_partition() != -1 {
            return Err(general_unsupported(
                "ADD List partition, already contains DEFAULT partition. \
                 Please use REORGANIZE PARTITION instead",
            ));
        }
        if let Err(error) = tidb_ddl_build::partition::check_and_update_added_partition_definitions(
            &ctx,
            &meta,
            &mut part_info,
            partition.definitions.len(),
        ) {
            return self.ignore_job_error(
                Err(ExecutorError::Job(error)),
                if_not_exists,
                &tidb_dbterror::ERR_SAME_NAME_PARTITION,
            );
        }
        self.handle_partition_placement(&mut part_info)?;
        if let PartitionSpecType::AddLastPartition(bound) = spec.tp {
            let definitions = tidb_ddl_build::partition::append_partition_defs(
                &part_info.definitions.snapshot(),
                part_info.partition_type,
                self.context.sql_mode().ansi_quotes,
            );
            rewrite_query_string(
                self.context,
                MISSING_PARTITION,
                bound.original_text(),
                format!("ADD PARTITION {}", definitions.trim_start_matches('\n')),
            )?;
        }
        let mut job = self.table_job(ActionType::ACTION_ADD_TABLE_PARTITION, &schema, &meta);
        add_scatter_region(&mut job, self.context);
        let result = self.do_ddl_job2(
            job,
            JobArgsValue::TablePartition(Some(GoShared::new(tidb_model::TablePartitionArgs {
                part_info: GoField::new(Some(GoShared::new(part_info))),
                ..tidb_model::TablePartitionArgs::default()
            }))),
        );
        self.ignore_job_error(result, if_not_exists, &tidb_dbterror::ERR_SAME_NAME_PARTITION)
    }

    /// Go `executor.DropTablePartition`: the partitions `names`, or for
    /// FIRST PARTITION LESS THAN (`first`) those below its bound.
    pub(super) fn drop_table_partition(
        &mut self,
        ident: &Ident,
        names: &[String],
        first: Option<&tidb_ast::NodeBox<tidb_ast::Expr>>,
        if_exists: bool,
    ) -> ExecutorResult {
        let (schema, stored) = self.get_schema_and_table_by_ident(ident)?;
        let meta = stored.read().clone();
        if meta.get_partition_info().is_none() {
            return Err(partition_mgmt_on_nonpartitioned());
        }
        let part_names = match first {
            Some(bound) => self.first_partition_names(&meta, bound)?,
            None => names.iter().map(|name| name.go_to_lower()).collect(),
        };
        if let Err(error) = tidb_ddl_build::partition::check_drop_table_partition(&meta, &part_names) {
            return self.ignore_job_error(
                Err(ExecutorError::Job(error)),
                if_exists,
                &tidb_dbterror::ERR_DROP_PARTITION_NON_EXISTENT,
            );
        }
        let mut job = self.table_job(ActionType::ACTION_DROP_TABLE_PARTITION, &schema, &meta);
        job.schema_state = SchemaState::PUBLIC;
        let result = self.do_ddl_job2(
            job,
            JobArgsValue::TablePartition(Some(GoShared::new(tidb_model::TablePartitionArgs {
                part_names: GoField::new(GoSharedSlice::from_vec(
                    part_names.into_iter().map(Into::into).collect(),
                )),
                ..tidb_model::TablePartitionArgs::default()
            }))),
        );
        self.ignore_job_error(result, if_exists, &tidb_dbterror::ERR_DROP_PARTITION_NON_EXISTENT)
    }

    /// The part of Go `DropTablePartition` for `AlterTableDropFirstPartition`:
    /// the lower-case names of the partitions an INTERVAL partitioned table
    /// has below `bound`, which the job's query names instead.
    fn first_partition_names(&self, meta: &TableInfo, bound: &tidb_ast::NodeBox<tidb_ast::Expr>) -> ExecutorResult<Vec<String>> {
        let ctx = self.context.metabuild_context();
        let Some(interval) = get_partition_interval_from_table(&ctx, meta) else {
            return Err(general_unsupported("FIRST PARTITION, does not seem like an INTERVAL partitioned table"));
        };
        let generated =
            generate_part_defs_from_interval(&ctx, IntervalStatement::DropFirst(bound), meta, &interval, Vec::new())?;
        let definitions = meta
            .get_partition_info()
            .expect("the caller checked")
            .read()
            .definitions
            .snapshot();
        let null_offset = usize::from(interval.null_partition);
        if generated.is_empty() || generated.len() >= definitions.len() - null_offset {
            return Err(general_unsupported("FIRST PARTITION, number of partitions does not match"));
        }
        if generated.len() <= 1 {
            return Err(general_unsupported(
                "FIRST PARTITION, given value does not generate a list of partition names to be dropped",
            ));
        }
        // Use the last generated partition as First, i.e. do not drop it.
        let dropped = &definitions[null_offset..null_offset + generated.len() - 1];
        let ansi_quotes = self.context.sql_mode().ansi_quotes;
        let names = dropped
            .iter()
            .map(|definition| tidb_ddl_build::partition::escape_identifier(definition.name.original(), ansi_quotes))
            .collect::<Vec<_>>()
            .join(", ");
        rewrite_query_string(self.context, MISSING_PARTITION, bound.original_text(), format!("DROP PARTITION {names}"))?;
        Ok(dropped.iter().map(|definition| definition.name.lowercase().to_owned()).collect())
    }

    /// Go `executor.TruncateTablePartition`.
    pub(super) fn truncate_table_partition(
        &mut self,
        ident: &Ident,
        all: bool,
        names: &[String],
    ) -> ExecutorResult {
        let (schema, stored) = self.get_schema_and_table_by_ident(ident)?;
        let (mut job, old_partition_ids) = {
            let stored = stored.read();
            let Some(partitioning) = stored.get_partition_info() else {
                return Err(partition_mgmt_on_nonpartitioned());
            };
            let ids = truncated_partition_ids(
                &partitioning.read().definitions.snapshot(),
                all,
                names,
                ident.name.original(),
            )?;
            (self.table_job(ActionType::ACTION_TRUNCATE_TABLE_PARTITION, &schema, &stored), ids)
        };
        job.schema_state = SchemaState::PUBLIC;
        add_scatter_region(&mut job, self.context);
        self.do_ddl_job2(
            job,
            JobArgsValue::TruncateTable(Some(GoShared::new(tidb_model::TruncateTableArgs {
                old_partition_ids: GoField::new(GoSharedSlice::from_vec(old_partition_ids)),
                ..tidb_model::TruncateTableArgs::default()
            }))),
        )
    }

    /// Go `handlePartitionPlacement`: the policies the definitions name must
    /// exist; under `tidb_placement_mode = 'IGNORE'` they are dropped with a
    /// note.
    pub(super) fn handle_partition_placement(
        &mut self,
        part_info: &mut tidb_model::partition::PartitionInfo,
    ) -> ExecutorResult {
        if self.context.placement_mode_ignore() && placement_policy::remove_partition_placement(part_info) {
            self.context.append_sql_warn(placement_ignored_note());
            return Ok(());
        }
        let mut definitions = part_info.definitions.snapshot();
        for definition in &mut definitions {
            definition.placement_policy_ref = placement_policy::check_and_normalize_placement_policy(
                self.snapshot()?,
                definition.placement_policy_ref.take(),
            )?;
        }
        part_info.definitions = definitions.into();
        Ok(())
    }
}

/// `ErrGeneralUnsupportedDDL` (8200) with its message.
fn general_unsupported(message: &str) -> ExecutorError {
    DdlPlanError::from_mysql_error(tidb_ddl_build::ddl_executor::general_unsupported_ddl(message)).into()
}

/// Go's refusal of a partition statement on a table with AFFINITY.
pub(super) fn refuse_affinity(meta: &TableInfo, operation: &str) -> ExecutorResult {
    if meta.affinity.is_some() {
        return Err(general_unsupported(&format!("{operation} of a table with AFFINITY option")));
    }
    Ok(())
}

/// Go `AddTablePartitions` and `DropTablePartition` without their clause.
const MISSING_PARTITION: (&str, &str) =
    ("Can't find related PARTITION definition in prepare stmt", "PARTITION definition");

/// The job of a statement written with INTERVAL sugar records, as its query,
/// the statement with `replacement` where it has `sugar`. Without it the
/// statement fails with `missing`, which is logged with `field`.
fn rewrite_query_string(
    context: &dyn DdlSessionContext,
    (missing, field): (&str, &str),
    sugar: &[u8],
    replacement: String,
) -> Result<(), DdlAdmissionError> {
    let query = context.ddl_query();
    if query.is_empty() {
        return Ok(());
    }
    let sugar = String::from_utf8_lossy(sugar).into_owned();
    if !query.contains(sugar.as_str()) {
        tidb_ddl_logutil::ddl_logger().error(
            missing,
            &[
                tidb_log::Field::string(field, sugar.as_str()),
                tidb_log::Field::string("prepare stmt", query),
            ],
        );
        return Err(DdlAdmissionError::plain(missing.replace("prepare stmt", "PREPARE STMT")));
    }
    context.rewrite_ddl_job_query(sugar, replacement);
    Ok(())
}

/// Go `rewritePartitionQueryString`: the job of a table written with
/// INTERVAL sugar records, as its query, the partitions the sugar generated.
pub(super) fn rewrite_partition_query_string(
    context: &dyn DdlSessionContext,
    partitioning: Option<&tidb_ast::TablePartitioning>,
    info: &TableInfo,
) -> Result<(), DdlAdmissionError> {
    let (Some(interval), Some(partition)) =
        (partitioning.and_then(|partitioning| partitioning.method.interval.as_ref()), info.partition.as_ref())
    else {
        return Ok(());
    };
    let definitions = tidb_ddl_build::partition::append_partition_defs(
        &partition.read().definitions.snapshot(),
        partition.read().partition_type,
        context.sql_mode().ansi_quotes,
    );
    let definitions = definitions.trim_start_matches('\n').to_owned();
    rewrite_query_string(context, ("Can't find INTERVAL definition in prepare stmt", "INTERVAL definition"), interval.original_text(), definitions)
}

/// Go `dbterror.ErrPartitionMgmtOnNonpartitioned`.
pub(super) fn partition_mgmt_on_nonpartitioned() -> ExecutorError {
    tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED
        .gen_with_stack_by_args(&[])
        .into()
}

/// Go `TruncateTablePartition`'s ids: ALL, or each name once in statement
/// order (MySQL allows a name twice).
fn truncated_partition_ids(
    definitions: &[tidb_model::partition::PartitionDefinition],
    all: bool,
    names: &[String],
    table: &str,
) -> Result<Vec<i64>, TerrorError> {
    if all {
        return Ok(get_partition_ids_from_definitions(definitions));
    }
    let mut ids = Vec::with_capacity(names.len());
    for name in names {
        let lower = name.go_to_lower();
        let definition = definitions
            .iter()
            .find(|definition| definition.name.lowercase() == lower)
            .ok_or_else(|| {
                tidb_table::table_errors::ERR_UNKNOWN_PARTITION
                    .gen_with_stack_by_args(&[lower.into(), table.into()])
            })?;
        if !ids.contains(&definition.id) {
            ids.push(definition.id);
        }
    }
    Ok(ids)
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
                &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED
                    .gen_with_stack_by_args(&[]),
            )),
        )
    })
}

/// Go `dbterror.ErrInvalidDDLState.GenWithStackByArgs("partition", state)`.
fn invalid_partition_state(state: SchemaState) -> DdlPlanError {
    DdlPlanError::from(
        tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
            FormatArg::from("partition"),
            schema_state_arg(state),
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

/// Go `partitionBundlesForDroppedDefinitions`: a dropped partition keeps its
/// placement, its own or the table's, until GC deletes its range.
fn partition_bundles_for_dropped_definitions<S: MetaSnapshot>(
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
pub(super) fn build_placement_affects(old_ids: &[i64], new_ids: &[i64]) -> Vec<tidb_model::AffectedOption> {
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
fn get_table_info_with_dropping_partitions(info: &TableInfo) -> TableInfo {
    let mut table = info.clone_like_go();
    if let Some(partition) = &table.partition {
        let mut partition = partition.read().clone_like_go();
        let mut definitions = partition.definitions.snapshot();
        definitions.extend(partition.dropping_definitions.snapshot());
        partition.definitions = definitions.into();
        partition.dropping_definitions = Default::default();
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
    let request =
        |active: &tidb_ddl_systable::ddl_job_table::ActiveDdlJob, stage: ReorgStageRequest| AddIndexReorg {
            job_id: active.job.id,
            schema_name: active.job.schema_name.clone(),
            query: active.job.query.clone(),
            priority: active.job.priority,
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
            metric: crate::backfill_metrics::JobMetricInfo::of(&active.job),
        };
    match outcome.map(|outcome| &outcome.result) {
        // The job retries with the error counted.
        Some(ReorgResult::Failed { error, .. } | ReorgResult::StepError(error)) => Err(error.clone()),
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
            // Go `runReorgJob`: a job submitted without reorg settings runs
            // under the default ones.
            active.job.reorg_meta.get_or_insert_with(|| {
                let mut meta = tidb_model::DDLReorgMeta::new(0, tidb_model::TimeZoneLocation::new("UTC", 0), "");
                meta.use_new_collate = None;
                GoShared::new(meta)
            });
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
        Some(ReorgResult::Checked(_) | ReorgResult::AutoPaused { .. } | ReorgResult::Built(_)) => Err(DdlPlanError::Encode(
            "a global-index cleanup got a check's outcome".to_owned(),
        )),
    }
}

/// A stored bound as Go `checkAddPartitionValue` reads it.
fn atoi(text: &str) -> Result<i64, DdlPlanError> {
    tidb_go_strconv::atoi(text).map_err(|(_, error)| DdlPlanError::Encode(error.to_string()))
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

/// Go `updateAddingPartitionInfo`.
pub(super) fn update_adding_partition_info(
    part_info: &tidb_model::partition::PartitionInfo,
    partition: &GoShared<tidb_model::partition::PartitionInfo>,
) {
    partition.write().adding_definitions = part_info.definitions.snapshot().into();
}

/// Go `configureAddPartitionTiFlashRules`: the adding partitions' TiFlash PD
/// rules must be set.
pub(super) fn configure_add_partition_tiflash_rules(info: &TableInfo) -> Result<(), DdlPlanError> {
    let (Some((count, labels)), Some(partition)) = (tiflash_replica_spec(info), &info.partition) else {
        return Ok(());
    };
    let adding = partition.read().adding_definitions.snapshot();
    configure_tiflash_pd_for_partitions(true, &adding, count, &labels, info.id).inspect_err(|error| {
        tidb_ddl_logutil::ddl_logger()
            .error("ConfigureTiFlashPDForPartitions fails", &[tidb_logutil::zap_error(error)]);
    })
}

/// What a partition job sends PD with its step: placement bundles and label
/// rules.
pub(super) type PartitionRules = (Vec<tidb_placement::Bundle>, Vec<LabelRuleStep>);

/// Go `applyAddPartitionPlacementAndLabelRules`: the bundles of the table with
/// its adding partitions, and the table's label rule over them all.
pub(super) fn apply_add_partition_placement_and_label_rules(
    txn: &mut JobTxn<'_>,
    job: &Job,
    info: &TableInfo,
) -> Result<PartitionRules, DdlPlanError> {
    let adding = info
        .partition
        .as_ref()
        .map(|partition| partition.read().adding_definitions.snapshot())
        .unwrap_or_default();
    let mut ids = LabelRuleTable::from_table_info(info).ids();
    ids.extend(get_partition_ids_from_definitions(&adding));
    let bundles = alter_table_partition_bundles(txn, info, adding)?;
    let mut label_rules = LabelRuleSteps::new(txn.keyspace());
    label_rules.alter_table_label_rule(&job.schema_name.to_string(), info, &ids)?;
    Ok((bundles, label_rules.steps))
}

/// Go `applyDropPartitionLabelAndPlacementRules`.
fn apply_drop_partition_label_and_placement_rules(
    txn: &mut JobTxn<'_>,
    job: &Job,
    info: &TableInfo,
    part_names: &[String],
) -> Result<PartitionRules, DdlPlanError> {
    let schema = job.schema_name.to_string();
    let mut label_rules = LabelRuleSteps::new(txn.keyspace());
    label_rules.drop_label_rules(&schema, info, part_names)?;
    label_rules.alter_table_label_rule(&schema, info, &LabelRuleTable::from_table_info(info).ids())?;
    let dropping = info
        .partition
        .as_ref()
        .map(|partition| partition.read().dropping_definitions.snapshot())
        .unwrap_or_default();
    let mut bundles = partition_bundles_for_dropped_definitions(txn, info, &dropping)?;
    // The table's bundle loses the dropped partitions' rules.
    bundles.extend(table_bundle(txn, info)?);
    Ok((bundles, label_rules.steps))
}

/// Go `onAddTablePartition`.
pub(super) fn on_add_table_partition(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_table_partition_args)?;
    if active.job.is_rollingback() {
        return rollback_like_drop_partition(txn, active);
    }
    let mut info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    let partition = job_partition(active, &info)?;
    let part_info = args
        .read()
        .part_info
        .get()
        .map(|info| info.read().clone_like_go())
        .unwrap_or_default();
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
            let checked = tidb_ddl_build::partition::check_add_partition_too_many_partitions(
                (partition.read().definitions.len() + part_info.definitions.len()) as u64,
            )
            .map_err(admission)
            .and_then(|()| check_add_partition_value(&info, &part_info))
            .and_then(|()| check_add_partition_name_unique(&info, &part_info));
            if let Err(error) = checked {
                return Err(cancel_ddl_job(active, error));
            }
            update_adding_partition_info(&part_info, &partition);
            let adding = partition.read().adding_definitions.snapshot();
            {
                let mut partition = partition.write();
                partition.ddl_state = SchemaState::REPLICA_ONLY;
                partition.ddl_action = active.job.type_;
            }
            // `updateVersionAndTableInfoWithCheck`.
            let mut write = update_version_and_table_info_with_check(txn, active, &mut info, &mut [], true)?;
            for definition in &adding {
                placement_policy::check_placement_policy_ref_valid_and_can_non_valid_job(
                    txn,
                    active,
                    &definition.placement_policy_ref,
                )?;
            }
            configure_add_partition_tiflash_rules(&info)?;
            let rules = apply_add_partition_placement_and_label_rules(txn, &active.job, &info)
                .map_err(|error| cancel_ddl_job(active, error))?;
            active.job.schema_state = SchemaState::REPLICA_ONLY;
            (write.placement_bundles, write.label_rules) = rules;
            Ok(action_step(write))
        }
        SchemaState::REPLICA_ONLY => {
            #[cfg(feature = "failpoints")]
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/sleepBeforeReplicaOnly", |val| {
                tidb_goruntime::proc::sleep(std::time::Duration::from_secs(u64::try_from(val.int()).unwrap_or(0)));
            });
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
                            return convert_add_table_partition_job2_rollback_job(txn, active, &mut info, error);
                        }
                    };
                    if need_retry {
                        // The new added partition hasn't been replicated.
                        // Do nothing to the job this time, wait next worker round.
                        tidb_goruntime::proc::sleep(TIFLASH_CHECK_TIDB_HTTP_API_HALF_INTERVAL);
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
                partition.adding_definitions = Default::default();
                get_partition_ids_from_definitions(&adding)
            };
            crate::pre_split::pre_split_and_scatter_by_job(txn.region_store().as_ref(), &active.job, &info, Some(&adding_ids));
            {
                let mut partition = partition.write();
                partition.ddl_state = SchemaState::NONE;
                partition.ddl_action = ActionType::ACTION_NONE;
            }
            let write = update_version_and_table_info(txn, active, &mut info, true)?;
            async_notify_event(
                txn,
                SchemaChangeEvent::new_add_partition_event(
                    info.clone_like_go(),
                    event_partition_info(part_info.definitions.snapshot()),
                ),
                &active.job,
                NO_SUB_JOB,
            )?;
            Ok(finish_table_job(active, JobState::DONE, SchemaState::PUBLIC, write, info))
        }
        state => Err(invalid_partition_state(state)),
    }
}

/// Go `removePartitionAddingDefinitionsFromTableInfo`: the ids and names the
/// adding definitions had.
fn remove_partition_adding_definitions_from_table_info(
    partition: &GoShared<tidb_model::partition::PartitionInfo>,
) -> (Vec<i64>, Vec<String>) {
    let mut partition = partition.write();
    let adding = std::mem::take(&mut partition.adding_definitions).snapshot();
    adding
        .iter()
        .map(|definition| (definition.id, definition.name.lowercase().to_owned()))
        .unzip()
}

/// Go `removePartitionIndexes`: `indexes` leave the table. The global ones'
/// entries need a delete range of their own; a local one's go with its
/// partitions.
pub(super) fn remove_partition_indexes(
    info: &mut TableInfo,
    indexes: &[GoShared<IndexInfo>],
) -> Vec<tidb_model::TableIDIndexID> {
    let indexes = indexes.iter().map(|index| index.read().clone_like_go()).collect::<Vec<_>>();
    for index in &indexes {
        super::add_index::drop_index_column_flag(info, index);
        super::add_index::remove_dependent_hidden_columns(info, index);
    }
    let mut cleanup = Vec::new();
    for index in &indexes {
        super::add_index::remove_index_info(info, index.id);
        if index.global {
            cleanup.push(tidb_model::TableIDIndexID { table_id: info.id, index_id: index.id });
        }
    }
    cleanup
}

/// Go `rollbackLikeDropPartition`, for an ADD PARTITION and a partition
/// reorganization: the adding definitions (never used) go with their label
/// rules, and the placement bundles are rebuilt without them.
pub(super) fn rollback_like_drop_partition(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_table_partition_args)?;
    let mut info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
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
        let write = update_version_and_table_info(txn, active, &mut info, true)?;
        return Ok(action_step(write));
    }
    let partition = job_partition(active, &info)?;
    partition.write().dropping_definitions = Default::default();
    let (mut physical_table_ids, part_names) = remove_partition_adding_definitions_from_table_info(&partition);
    let schema = active.job.schema_name.to_string();
    let mut label_rules = LabelRuleSteps::new(txn.keyspace());
    label_rules
        .drop_label_rules(&schema, &info, &part_names)
        .and_then(|()| {
            label_rules.alter_table_label_rule(&schema, &info, &LabelRuleTable::from_table_info(&info).ids())
        })
        .map_err(|error| cancel_ddl_job(active, error))?;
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
    let drop_indices = info
        .indices
        .iter_deref()
        .filter(|index| index.read().state == SchemaState::DELETE_ONLY)
        .collect::<Vec<_>>();
    for index in drop_indices {
        old_global_indexes.extend(remove_partition_indexes(&mut info, &[index]));
    }
    if let Some(partition) = &info.partition {
        partition.write().clear_reorg_intermediate_info();
    }
    let bundles = alter_table_partition_bundles(txn, &info, Vec::new())
        .map_err(|error| cancel_ddl_job(active, error))?;
    let mut write = update_version_and_table_info(txn, active, &mut info, true)?;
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
    tidb_ddl_build::partition::check_drop_table_partition(info, names).map_err(admission)
}

/// Go `splitPartitionDefinitions`: the definitions that remain, and the ones
/// `part_lower_names` names.
pub(super) fn split_partition_definitions(
    definitions: &GoSharedSlice<tidb_model::partition::PartitionDefinition>,
    part_lower_names: &[String],
) -> (
    Vec<tidb_model::partition::PartitionDefinition>,
    Vec<tidb_model::partition::PartitionDefinition>,
) {
    definitions
        .snapshot()
        .into_iter()
        .partition(|definition| !part_lower_names.iter().any(|name| definition.name.lowercase() == name))
}

/// Go `onDropTablePartition`.
pub(super) fn on_drop_table_partition(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    reorg_outcome: Option<&ReorgOutcome>,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_table_partition_args)?;
    txn.set_job_args(&args);
    let names = args
        .read()
        .part_names
        .get()
        .snapshot()
        .into_iter()
        .map(|name| name.to_string())
        .collect::<Vec<_>>();
    let mut info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    match active.job.schema_state {
        SchemaState::PUBLIC => {
            check_drop_table_partition(&info, &names)
                .map_err(|error| cancel_ddl_job(active, error))?;
            let partition = job_partition(active, &info)?;
            // Only marked: the partitions are neither read nor written, but
            // stay in the definitions until every node knows it.
            {
                let mut partition = partition.write();
                let (_, dropping) = split_partition_definitions(&partition.definitions, &names);
                partition.dropping_definitions = dropping.into();
                partition.ddl_state = SchemaState::WRITE_ONLY;
                partition.ddl_action = active.job.type_;
            }
            active.job.schema_state = SchemaState::WRITE_ONLY;
            let write = update_version_and_table_info(txn, active, &mut info, true)?;
            Ok(action_step(write))
        }
        SchemaState::WRITE_ONLY => {
            let partition = job_partition(active, &info)?;
            {
                let mut partition = partition.write();
                let (remaining, dropping) = split_partition_definitions(&partition.definitions, &names);
                partition.definitions = remaining.into();
                partition.dropping_definitions = dropping.into();
            }
            let rules = apply_drop_partition_label_and_placement_rules(txn, &active.job, &info, &names)
                .map_err(|error| cancel_ddl_job(active, error))?;
            partition.write().ddl_state = SchemaState::DELETE_ONLY;
            active.job.schema_state = SchemaState::DELETE_ONLY;
            let mut write = update_version_and_table_info(txn, active, &mut info, true)?;
            (write.placement_bundles, write.label_rules) = rules;
            Ok(action_step(write))
        }
        // Not a real delete-only state: it makes sure no node still sees
        // the old partitions when the reorganization runs.
        SchemaState::DELETE_ONLY => {
            let partition = job_partition(active, &info)?;
            partition.write().ddl_state = SchemaState::DELETE_REORGANIZATION;
            active.job.schema_state = SchemaState::DELETE_REORGANIZATION;
            let write = update_version_and_table_info(txn, active, &mut info, true)?;
            Ok(action_step(write))
        }
        SchemaState::DELETE_REORGANIZATION => {
            let partition = job_partition(active, &info)?;
            let dropped = partition.read().dropping_definitions.snapshot();
            let physical_table_ids = get_partition_ids_from_definitions(&dropped);
            if has_global_index(&info) {
                let old_info = get_table_info_with_dropping_partitions(&info);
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
                partition.dropping_definitions = Default::default();
                partition.ddl_state = SchemaState::NONE;
                partition.ddl_action = ActionType::ACTION_NONE;
            }
            active.job.schema_state = SchemaState::NONE;
            // The delete range reads the old partitions from the finished
            // args.
            args.write()
                .old_physical_table_ids
                .set(GoSharedSlice::from_vec(physical_table_ids));
            let write = update_version_and_table_info(txn, active, &mut info, true)?;
            async_notify_event(
                txn,
                SchemaChangeEvent::new_drop_partition_event(
                    info.clone_like_go(),
                    event_partition_info(dropped),
                ),
                &active.job,
                NO_SUB_JOB,
            )?;
            active.job.finish_table_job(
                JobState::DONE,
                SchemaState::NONE,
                write.schema_version,
                Some(GoShared::new(info.clone())),
            );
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
    reorg_outcome: Option<&ReorgOutcome>,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    // Only the first step may still cancel the job on a fault.
    let can_cancel = active.job.schema_state == SchemaState::PUBLIC;
    let fault = |active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob, error: DdlPlanError| {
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
    txn.set_job_args(&args);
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
    let mut info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    let Some(partition) = info.partition.clone() else {
        return Err(fault(
            active,
            admission(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED
                    .gen_with_stack_by_args(&[]),
            )),
        ));
    };
    if active.job.is_rollingback() {
        // Go master 727915525b9: the error that started the rollback.
        let rollback_err = active
            .job
            .error
            .as_ref()
            .map_or_else(cancelled_ddl_job_error, |error| DdlPlanError::from(error.read().clone()));
        return convert_truncate_table_partition_job2_rollback_job(txn, active, &mut info, rollback_err);
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/truncatePartCancel1").is_some_and(|val| val.bool()) {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::Encode("Injected error by truncatePartCancel1".to_owned()),
        ));
    }
    let schema = active.job.schema_name.to_string();
    match active.job.schema_state {
        SchemaState::PUBLIC => {
            // A queued job can still reference partitions a previous DDL has
            // replaced.
            let mut post_definitions = partition.read().definitions.snapshot();
            let (_, replacements) = replace_truncate_partitions(&mut post_definitions, &old_ids, &new_ids);
            // Prepare the full post-truncate affinity group set while
            // cancellation is still safe. Publishing new partition ids before
            // this succeeds can lose data if a later PD failure cancels the
            // job instead of finishing the truncate, and passing the post
            // definitions also backfills missing groups for untouched
            // partitions (e.g. tables created before PD supported affinity).
            if info.affinity.is_some() {
                let inherit_policy_from =
                    crate::ddl_affinity::affinity_policy_sources_of_truncate_partition(txn.keyspace(), &info, &old_ids, &new_ids);
                if let Err(error) = crate::ddl_affinity::create_replacement_affinity_groups_in_pd(
                    txn.keyspace(),
                    &info,
                    &inherit_policy_from,
                    &post_definitions,
                ) {
                    return convert_truncate_table_partition_job2_rollback_job(
                        txn,
                        active,
                        &mut info,
                        pd_step_error(None, error),
                    );
                }
                args.write().affinity_groups_prepared = GoField::new(true);
                active.job.fill_args(Some(args.clone()));
            }
            // `IDsInDDLToIgnore` uses these ids to filter global index entries.
            {
                let mut partition = partition.write();
                partition.new_partition_ids = get_partition_ids_from_definitions(&replacements).into();
                partition.ddl_action = ActionType::ACTION_TRUNCATE_TABLE_PARTITION;
                partition.ddl_state = SchemaState::WRITE_ONLY;
            }
            active.job.schema_state = SchemaState::WRITE_ONLY;
            let write = update_version_and_table_info(txn, active, &mut info, true)?;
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
                    crate::ddl_affinity::affinity_policy_sources_of_truncate_partition(txn.keyspace(), &info, &old_ids, &new_ids);
                if let Err(error) = crate::ddl_affinity::create_replacement_affinity_groups_in_pd(
                    txn.keyspace(),
                    &info,
                    &inherit_policy_from,
                    &post_definitions,
                ) {
                    return convert_truncate_table_partition_job2_rollback_job(
                        txn,
                        active,
                        &mut info,
                        pd_step_error(None, error),
                    );
                }
                args.write().affinity_groups_prepared = GoField::new(true);
                active.job.fill_args(Some(args.clone()));
            }
            let (old_definitions, new_definitions) = {
                let partition = partition.read();
                let mut definitions = partition.definitions.snapshot();
                let replaced = replace_truncate_partitions(&mut definitions, &old_ids, &new_ids);
                for (ordinal, definition) in definitions.into_iter().enumerate() {
                    partition.definitions.update(ordinal, |current| current.id = definition.id);
                }
                replaced
            };
            let mut bundles = Vec::new();
            let mut label_rules = LabelRuleSteps::new(txn.keyspace());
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
                bundles.extend(partition_bundles_for_dropped_definitions(txn, &info, &old_definitions)?);
                let write = label_rules::update_truncate_partition_label_rules(
                    &label_rules.codec,
                    label_rules.manager(),
                    &schema.go_to_lower(),
                    &info,
                    &new_definitions,
                )
                .map_err(|error| pd_step_error(Some("failed to get label rules from PD"), error))?;
                label_rules.push(write, Some(LABEL_RULES_NOTIFY_ERROR))?;
                let ids = get_partition_ids_from_definitions(&new_definitions);
                crate::pre_split::pre_split_and_scatter_by_job(txn.region_store().as_ref(), &active.job, &info, Some(&ids));
            }
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/truncatePartFail1").is_some_and(|val| val.bool()) {
                active.job.error_count += tidb_vardef::ddl_error_count_limit() / 2;
                return Err(DdlPlanError::Encode("Injected error by truncatePartFail1".to_owned()));
            }
            // Global-index reads skip entries of the old partitions now; the
            // new ones no longer need filtering.
            {
                let mut partition = partition.write();
                partition.dropping_definitions = old_definitions.into();
                partition.ddl_state = SchemaState::DELETE_ONLY;
            }
            active.job.schema_state = SchemaState::DELETE_ONLY;
            let mut write = update_version_and_table_info(txn, active, &mut info, true)?;
            write.placement_bundles = bundles;
            write.label_rules = label_rules.steps;
            Ok(action_step(write))
        }
        SchemaState::DELETE_ONLY => {
            partition.write().ddl_state = SchemaState::DELETE_REORGANIZATION;
            active.job.schema_state = SchemaState::DELETE_REORGANIZATION;
            let write = update_version_and_table_info(txn, active, &mut info, true)?;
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
                    &get_table_info_with_dropping_partitions(&info),
                    &dropped_ids,
                    reorg_outcome,
                )? {
                    return Ok(step);
                }
            }
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/truncatePartFail2").is_some_and(|val| val.bool()) {
                active.job.error_count += tidb_vardef::ddl_error_count_limit() / 2;
                return Err(DdlPlanError::Encode("Injected error by truncatePartFail2".to_owned()));
            }
            // The dropping definitions hold only the partitions replaced at
            // write-only; their replacements are found by old id, because
            // the queued ids can be stale.
            let new_id_by_old_id: std::collections::HashMap<i64, i64> =
                old_ids.iter().copied().zip(new_ids.iter().copied()).collect();
            let new_definitions = old_definitions
                .iter()
                .map(|definition| {
                    let mut definition = definition.clone_like_go();
                    definition.id = new_id_by_old_id.get(&definition.id).copied().unwrap_or_default();
                    definition
                })
                .collect::<Vec<_>>();
            {
                let mut partition = partition.write();
                partition.dropping_definitions = Default::default();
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
                    crate::ddl_affinity::affinity_policy_sources_of_truncate_partition(txn.keyspace(), &info, &old_ids, &new_ids);
                crate::ddl_affinity::create_replacement_affinity_groups_in_pd(txn.keyspace(), &info, &inherit_policy_from, &[])
                    .map_err(|error| pd_step_error(None, error))?;
            }
            // Keep old partition affinity groups until delete-range GC removes
            // them after the GC safe point, so flashback/recover can retain
            // them (Go master 6cc48a0c639).
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/truncatePartFail3").is_some_and(|val| val.bool()) {
                active.job.error_count += tidb_vardef::ddl_error_count_limit() / 2;
                return Err(DdlPlanError::Encode("Injected error by truncatePartFail3".to_owned()));
            }
            active.job.schema_state = SchemaState::NONE;
            // The schema diff takes the matched pairs; the queued arguments
            // stay for retries.
            txn.set_job_args(&GoShared::new(tidb_model::TruncateTableArgs {
                old_partition_ids: GoField::new(GoSharedSlice::from_vec(dropped_ids.clone())),
                new_partition_ids: GoField::new(GoSharedSlice::from_vec(get_partition_ids_from_definitions(
                    &new_definitions,
                ))),
                should_update_affected_partitions: GoField::new(true),
                ..tidb_model::TruncateTableArgs::default()
            }));
            let write = update_version_and_table_info(txn, active, &mut info, true)?;
            async_notify_event(
                txn,
                SchemaChangeEvent::new_truncate_partition_event(
                    info.clone_like_go(),
                    event_partition_info(new_definitions),
                    event_partition_info(old_definitions),
                ),
                &active.job,
                NO_SUB_JOB,
            )?;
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
) -> (Vec<tidb_model::PartitionDefinition>, Vec<tidb_model::PartitionDefinition>) {
    let mut old_definitions = Vec::with_capacity(old_ids.len());
    let mut new_definitions = Vec::with_capacity(old_ids.len());
    for (old_id, new_id) in old_ids.iter().zip(new_ids) {
        if let Some(definition) = definitions.iter_mut().find(|definition| definition.id == *old_id) {
            old_definitions.push(definition.clone_like_go());
            definition.id = *new_id;
            new_definitions.push(definition.clone_like_go());
        }
    }
    (old_definitions, new_definitions)
}

/// Go `getPartitionDef`: the partition named `part_name` and its place.
pub(super) fn get_partition_def(
    tbl_info: &TableInfo,
    part_name: &str,
) -> Result<(usize, tidb_model::PartitionDefinition), TerrorError> {
    let definitions = tbl_info
        .get_partition_info()
        .map(|partition| partition.read().definitions.snapshot())
        .unwrap_or_default();
    let lower = part_name.go_to_lower();
    match definitions.iter().position(|definition| definition.name.lowercase() == lower) {
        Some(index) => Ok((index, definitions[index].clone())),
        None => Err(tidb_table::table_errors::ERR_UNKNOWN_PARTITION
            .gen_with_stack_by_args(&[part_name.into(), tbl_info.name.original().into()])),
    }
}

/// Go `getPartitionIDsFromDefinitions`.
pub(super) fn get_partition_ids_from_definitions(definitions: &[tidb_model::PartitionDefinition]) -> Vec<i64> {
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
    let mut result = configure_tiflash_pd_for_partitions(true, new_partitions, count, &labels, info.id);
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/FailTiFlashTruncatePartition").is_some() {
        result = Err(DdlPlanError::Encode("enforced error".to_owned()));
    }
    if let Err(error) = result {
        tidb_ddl_logutil::ddl_logger().error(
            "ConfigureTiFlashPDForPartitions fails",
            &[tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string()))],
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
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    // Go `GetTableInfoAndCancelFaultJob`, without a `Clone`.
    let mut info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    if info.partition.is_none() {
        return Err(cancelled_ddl_job(active));
    }
    convert_truncate_table_partition_job2_rollback_job(txn, active, &mut info, cancelled_ddl_job_error())
}

/// Go `convertTruncateTablePartitionJob2RollbackJob`.
fn convert_truncate_table_partition_job2_rollback_job(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &mut TableInfo,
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
                        txn.keyspace(),
                        info,
                        Some(&crate::ddl_affinity::partition_definitions_from_ids(&new_ids)),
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
            txn.set_job_args(&args);
            active.job.fill_args(Some(args));
        }
        let write = update_version_and_table_info(txn, active, info, true)?;
        active.job.state = JobState::ROLLINGBACK;
        super::step_savepoint::keep_rollback_transition(txn, write.schema_version);
        return Ok(PersistedDdlActionStep { write, update_raw_args: true, run_error: Some(otherwise_err), reorg: None });
    }
    // No change yet: cancel the job.
    Err(cancel_ddl_job(active, otherwise_err))
}

/// Go `tiflashCheckTiDBHTTPAPIHalfInterval`.
pub(super) const TIFLASH_CHECK_TIDB_HTTP_API_HALF_INTERVAL: std::time::Duration =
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
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockWaitTiFlashReplica").is_some_and(|val| val.bool()) {
            return Ok(true);
        }
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockWaitTiFlashReplicaOK").is_some_and(|val| val.bool()) {
            return Ok(false);
        }
    }

    let tiflash_enabled = tidb_config::config_tree::config::get_global_config()
        .cse
        .is_tiflash_enabled();
    if !tiflash_enabled {
        return Ok(false);
    }

    let ctx = tidb_gocontext::Context::background();
    let store = txn.region_store();
    let pd_cli = store
        .as_ref()
        .and_then(|store| store.pd_client())
        .ok_or_else(|| DdlPlanError::plain_refusal("region cache unavailable"))?;
    let pd_err = |error: tidb_kv::pd_client::Error| DdlPlanError::plain_refusal(error.to_string());
    let stores = pd_cli.get_all_stores(&ctx, false).map_err(pd_err)?;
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
            .batch_scan_regions(
                &ctx,
                &[tidb_proto::pdpb::KeyRange { start_key, end_key }],
                0,
                tikv_client::RegionScanOptions { allow_follower_handle: true, ..Default::default() },
            )
            .map_err(pd_err)?;
        // For every region in the partition, if it has some corresponding peers and
        // no pending peers, that means the replication has completed.
        for region in regions {
            #[allow(unused_mut)]
            let mut tiflash_peer_at_least_one =
                check_tiflash_peer_store_at_least_one(&stores, &region.meta.peers);
            #[cfg(feature = "failpoints")]
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/ForceTiflashNotAvailable", |val| {
                tiflash_peer_at_least_one = val.bool();
            });
            // It's unnecessary to wait all tiflash peer to be replicated.
            // Here only make sure that tiflash peer count > 0 (at least one).
            if tiflash_peer_at_least_one {
                continue;
            }
            tidb_ddl_logutil::ddl_logger().info(
                "partition replicas check failed in replica-only DDL state",
                &[
                    tidb_log::Field::new("pID", tidb_log::Value::I64(p_def.id)),
                    tidb_log::Field::new("wait region ID", tidb_log::Value::U64(region.meta.id)),
                    tidb_log::Field::new(
                        "tiflash peer at least one",
                        tidb_log::Value::Bool(tiflash_peer_at_least_one),
                    ),
                ],
            );
            return Ok(true);
        }
    }
    tidb_ddl_logutil::ddl_logger().info("partition replicas check ok in replica-only DDL state", &[]);
    Ok(false)
}

/// Go `checkTiFlashPeerStoreAtLeastOne`.
fn check_tiflash_peer_store_at_least_one(
    stores: &[tidb_proto::metapb::Store],
    peers: &[tidb_proto::metapb::Peer],
) -> bool {
    peers.iter().any(|peer| {
        stores
            .iter()
            .any(|store| peer.store_id == store.id && store_has_engine_tiflash_label(store))
    })
}

/// Go `storeHasEngineTiFlashLabel`.
fn store_has_engine_tiflash_label(store: &tidb_proto::metapb::Store) -> bool {
    store.labels.iter().any(|label| {
        label.key == tidb_placement::ENGINE_LABEL_KEY && label.value == tidb_placement::ENGINE_LABEL_TIFLASH
    })
}

/// Go `convertAddTablePartitionJob2RollbackJob`: the job turns to roll back
/// its adding partitions, failing with `otherwise_err`.
fn convert_add_table_partition_job2_rollback_job(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    tbl_info: &mut TableInfo,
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
    let write = update_version_and_table_info(txn, active, tbl_info, true)?;
    active.job.state = JobState::ROLLINGBACK;
    super::step_savepoint::keep_rollback_transition(txn, write.schema_version);
    Ok(PersistedDdlActionStep {
        write,
        update_raw_args: true,
        run_error: Some(otherwise_err),
        reorg: None,
    })
}

/// Go `rollingbackAddTablePartition`.
pub(super) fn rollingback_add_table_partition(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    job_args(active, tidb_model::get_table_partition_args)?;
    let mut info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    // Without definitions being added the job has not reached the replica-only
    // state.
    if info.get_partition_info().is_none_or(|partition| partition.read().adding_definitions.is_empty()) {
        return Err(cancelled_ddl_job(active));
    }
    let cancelled = tidb_dbterror::ERR_CANCELLED_DDL_JOB.generate(tidb_errno::errname::ErrCancelledDDLJob.raw);
    convert_add_table_partition_job2_rollback_job(txn, active, &mut info, cancelled.into())
}

/// Go `rollingbackDropTablePartition`.
pub(super) fn rollingback_drop_table_partition(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    super::rollingback::cancel_only_not_handled_job(active, SchemaState::PUBLIC)
}
