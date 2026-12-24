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

//! REORGANIZE PARTITION (and COALESCE PARTITION and ADD PARTITION on a HASH
//! or KEY table, Go's `hashPartitionManagement`), ALTER TABLE ... PARTITION
//! BY and REMOVE PARTITIONING as Go runs them: the executor checks the
//! statement and queues one job carrying the partitions it replaces and the
//! new definitions; the owner's `onReorganizePartition` steps it through
//! none -> delete-only -> write-only -> write-reorganization (the rows copied
//! into the new partitions and their indexes built) -> delete-reorganization
//! -> public -> none, DML double writing both partition sets meanwhile.

use super::add_index::{action_step, job_batch_size, job_concurrency, get_ddl_reorg_handle, reorg_step, reorg_sub_job, table_step_with_diff, AddIndexReorg, AddIndexSubmission, PartitionReorgPhase, ReorgOutcome, ReorgResult, ReorgStageRequest, COLUMN_ELEMENT_KEY};
use tidb_ddl_build::session_pool::ReorgSessionVars;
use super::*;
use tidb_hack::GoCaseCompare;
use tidb_hack::GoToLower;

/// The planner's ids at admission: placeholders the job submitter replaces
/// (Go draws them in `assignGIDsForJobs`, not in the executor).
pub(super) struct AdmissionReorgHost {
    next: i64,
    policies: Vec<tidb_model::PolicyInfo>,
    /// `tidb_placement_mode = 'IGNORE'`.
    placement_mode_ignore: bool,
    /// Go's `handlePartitionPlacement` note, once it removed a reference.
    placement_ignored: bool,
}

impl AdmissionReorgHost {
    pub(super) fn new<S: MetaSnapshot>(
        snapshot: &mut S,
        context: &dyn DdlSessionContext,
    ) -> Result<Self, DdlPlanError> {
        Ok(Self {
            next: 0,
            policies: load_policies(snapshot)?.policies,
            placement_mode_ignore: context.placement_mode_ignore(),
            placement_ignored: false,
        })
    }

    /// The note `handlePartitionPlacement` appended, if any.
    pub(super) fn placement_note(&self) -> Option<tidb_context::SqlWarn> {
        self.placement_ignored.then(placement_ignored_note)
    }
}

impl tidb_ddl_build::partition_ddl::ReorgHost for AdmissionReorgHost {
    fn allocate_table_id(&mut self) -> i64 {
        self.next -= 1;
        self.next
    }

    fn handle_partition_placement(
        &mut self,
        definitions: &mut [tidb_model::partition::PartitionDefinition],
    ) -> Result<(), tidb_terror::MysqlError> {
        if self.placement_mode_ignore {
            // `removePartitionPlacement`.
            for definition in definitions {
                self.placement_ignored |= definition.placement_policy_ref.take().is_some();
            }
            return Ok(());
        }
        for definition in definitions {
            if let Some(reference) = definition.placement_policy_ref.as_ref() {
                let mut reference = reference.write();
                let Some(found) = self
                    .policies
                    .iter()
                    .find(|policy| policy.name.lowercase() == reference.name.lowercase())
                else {
                    return Err(tidb_terror::MysqlError::from_terror(
                        &tidb_infoschema::infoschema_errors::ERR_PLACEMENT_POLICY_NOT_EXISTS
                            .gen_with_stack_by_args(&[(reference.name.original()).into()]),
                    ));
                };
                reference.id = found.id;
            }
        }
        Ok(())
    }
}

/// Go `getPartitionInfoTypeNone`: the single partition a table that is not
/// partitioned yet is seen as during ALTER TABLE ... PARTITION BY.
fn partition_info_type_none() -> tidb_model::partition::PartitionInfo {
    tidb_model::partition::PartitionInfo {
        partition_type: tidb_ast::PartitionType::NONE,
        enable: true,
        definitions: vec![tidb_model::partition::PartitionDefinition {
            name: CiString::new("pFullTable".to_owned()),
            comment: "Intermediate partition during ALTER TABLE ... PARTITION BY ...".to_owned(),
            ..tidb_model::partition::PartitionDefinition::default()
        }]
        .into(),
        num: 1,
        ..tidb_model::partition::PartitionInfo::default()
    }
}

/// Go `executor.ReorganizePartitions`, `hashPartitionManagement`, `AlterTablePartitioning`, `RemovePartitioning`.
pub(crate) fn reorganize_partitions_job<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &String,
    table: &String,
    action: &tidb_ast::AlterPartitionAction,
    context: &DdlContext,
    job_context: &dyn DdlSessionContext,
    reorg_store: crate::reorg_util::ReorgStore<'_>,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let (database_id, stored) = locate_table(&catalog, schema, table)?;
    let stored = stored.read();
    let mv_op = match action {
        tidb_ast::AlterPartitionAction::Repartition(_) => Some("ALTER TABLE ... PARTITION BY"),
        tidb_ast::AlterPartitionAction::RemovePartitioning => Some("ALTER TABLE ... REMOVE PARTITIONING"),
        _ => None,
    };
    if let Some(op) = mv_op {
        super::materialized_view::check_base_table_materialized_view_dependency_constraints(&stored, op)
            .map_err(DdlPlanError::from_mysql_error)?;
    }
    // Go `AlterTablePartitioning`.
    if matches!(action, tidb_ast::AlterPartitionAction::Repartition(_))
        && tidb_ddl_build::ddl_executor::is_system_table_in_next_gen(
            &schema.go_to_lower(),
            stored.name.lowercase(),
        )
    {
        return Err(DdlPlanError::from(tidb_dbterror::ERR_FORBIDDEN_DDL.fast_gen_by_args(&[
            format!(
                "Change system table '{}.{}' to partitioned table",
                schema.go_to_lower(),
                stored.name.lowercase()
            )
            .into(),
        ])));
    }
    let kv = tidb_ddl_build::partition_ddl::PartitionedTable::new(&stored)
        .map_err(|error| DdlPlanError::Admission(DdlAdmissionError::from_mysql_error(error)))?;
    let ctx = context.metabuild_context();
    let mut host = AdmissionReorgHost::new(snapshot, job_context)?;
    let planned = match action {
        tidb_ast::AlterPartitionAction::Reorganize {
            names, definitions, ..
        } => tidb_ddl_build::partition_ddl::reorganize_partitions(
            &kv,
            names,
            definitions,
            &ctx,
            &mut host,
        ),
        tidb_ast::AlterPartitionAction::Repartition(partitioning) => {
            tidb_ddl_build::partition_ddl::alter_table_partitioning(
                &kv,
                schema,
                partitioning,
                &ctx,
                &mut host,
            )
        }
        tidb_ast::AlterPartitionAction::RemovePartitioning => {
            tidb_ddl_build::partition_ddl::remove_partitioning(&kv)
        }
        tidb_ast::AlterPartitionAction::Coalesce { count, .. } => {
            tidb_ddl_build::partition_ddl::hash_partition_management(
                &kv,
                tidb_ddl_build::partition_ddl::HashPartitionManagement::Coalesce(*count),
                &ctx,
                &mut host,
            )
        }
        tidb_ast::AlterPartitionAction::Add { spec, .. } => {
            let change = match spec {
                tidb_ast::AddPartitionSpec::Definitions(definitions) => {
                    tidb_ddl_build::partition_ddl::HashPartitionManagement::Add {
                        count: 0,
                        definitions,
                    }
                }
                tidb_ast::AddPartitionSpec::Count(count) => {
                    tidb_ddl_build::partition_ddl::HashPartitionManagement::Add {
                        count: *count,
                        definitions: &[],
                    }
                }
            };
            tidb_ddl_build::partition_ddl::hash_partition_management(&kv, change, &ctx, &mut host)
        }
        _ => return Ok(None),
    }
    .map_err(DdlPlanError::from_mysql_error)?;
    let job_action = match action {
        tidb_ast::AlterPartitionAction::Repartition(_) => {
            ActionType::ACTION_ALTER_TABLE_PARTITIONING
        }
        tidb_ast::AlterPartitionAction::RemovePartitioning => {
            ActionType::ACTION_REMOVE_PARTITIONING
        }
        _ => ActionType::ACTION_REORGANIZE_PARTITION,
    };
    let old = stored
        .get_partition_info()
        .filter(|partition| partition.read().enable)
        .map(|partition| partition.read().clone_like_go());
    // Go's `PartNames`: the replaced partitions (every one for PARTITION
    // BY and REMOVE PARTITIONING, the intermediate one of a table that is
    // not partitioned yet).
    let part_names = match &old {
        Some(old) => old
            .definitions
            .snapshot()
            .into_iter()
            .filter(|definition| planned.source_ids.contains(&definition.id))
            .map(|definition| definition.name.lowercase().to_owned())
            .collect::<Vec<_>>(),
        None => vec![partition_info_type_none()
            .definitions
            .get(0)
            .name
            .lowercase()
            .to_owned()],
    };
    let old_ids = old
        .as_ref()
        .map(|old| {
            old.definitions
                .snapshot()
                .iter()
                .map(|definition| definition.id)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let mut part_info = match (&planned.stored, job_action) {
        (Some(final_metadata), ActionType::ACTION_ALTER_TABLE_PARTITIONING) => {
            let mut info = final_metadata.clone();
            info.ddl_type = old
                .as_ref()
                .map_or(tidb_ast::PartitionType::NONE, |old| old.partition_type);
            if let tidb_ast::AlterPartitionAction::Repartition(partitioning) = action {
                info.ddl_update_indexes = partitioning
                    .update_indexes
                    .iter()
                    .map(|update| tidb_model::partition::UpdateIndexInfo {
                        index_name: update.name.clone(),
                        global: update.global,
                    })
                    .collect::<Vec<_>>()
                    .into();
            }
            info
        }
        (Some(final_metadata), _) => {
            // Only the definitions the job adds, under the table's scheme.
            let rebuilt = final_metadata.clone();
            let old = old.as_ref().expect("a reorganized table is partitioned");
            let added = rebuilt
                .definitions
                .snapshot()
                .into_iter()
                .filter(|definition| !old_ids.contains(&definition.id))
                .collect::<Vec<_>>();
            tidb_model::partition::PartitionInfo {
                partition_type: old.partition_type,
                expr: old.expr.clone(),
                columns: old.columns.clone(),
                enable: old.enable,
                num: added.len() as u64,
                definitions: added.into(),
                ..tidb_model::partition::PartitionInfo::default()
            }
        }
        // Go `RemovePartitioning`: one `CollapsedPartitions` definition of a
        // NONE-typed partitioning.
        (None, _) => {
            let old = old
                .as_ref()
                .expect("REMOVE PARTITIONING needs partitioning");
            tidb_model::partition::PartitionInfo {
                partition_type: tidb_ast::PartitionType::NONE,
                expr: old.expr.clone(),
                columns: old.columns.clone(),
                enable: old.enable,
                num: 1,
                definitions: vec![tidb_model::partition::PartitionDefinition {
                    name: CiString::new("CollapsedPartitions".to_owned()),
                    ..tidb_model::partition::PartitionDefinition::default()
                }]
                .into(),
                ..tidb_model::partition::PartitionInfo::default()
            }
        }
    };
    // `assignGIDsForJobs` draws every new id.
    let placeholders = part_info
        .definitions
        .snapshot()
        .into_iter()
        .map(|mut definition| {
            definition.id = 0;
            definition
        })
        .collect::<Vec<_>>();
    part_info.definitions = placeholders.into();
    part_info.new_table_id = 0;
    let mut job = session_job(job_context, job_action);
    job.schema_id = database_id;
    job.table_id = stored.id;
    job.schema_name = schema.go_to_lower().into();
    job.table_name = stored.name.lowercase().to_owned().into();
    job.query = tidb_ddl_build::partition_interval::rewritten_query(
        job_context.ddl_query(),
        planned.interval_rewrite.as_ref(),
    )
    .into();
    // Go `initJobReorgMetaFromVariables` with `setReorgParam`.
    job.reorg_meta = Some(GoShared::new(
        super::add_index::init_job_reorg_meta_from_variables(
            job_context,
            &schema.go_to_lower(),
            &stored,
            reorg_store,
            true,
            false,
            false,
        )?,
    ));
    let args = tidb_model::TablePartitionArgs {
        part_names: GoField::new(GoSharedSlice::from_vec(
            part_names.into_iter().map(Into::into).collect(),
        )),
        part_info: GoField::new(Some(GoShared::new(part_info))),
        ..tidb_model::TablePartitionArgs::default()
    };
    let warnings = host
        .placement_note()
        .into_iter()
        .chain(planned.warning.map(|warning| {
            tidb_context::SqlWarn::with_code(WarningLevel::Warning, 1105, warning.to_owned())
        }))
        .collect();
    let built = AddIndexSubmission::Job(
        Box::new(tidb_ddl_jobsubmit::JobSpec {
            job,
            args: JobArgsValue::TablePartition(Some(GoShared::new(args))),
            id_allocated: false,
        }),
        warnings,
    );
    Ok(Some(built))
}

/// Go `checkReorgPartitionNames`.
fn check_reorg_partition_names(
    partition: &tidb_model::partition::PartitionInfo,
    dropped: &[String],
    part_info: &tidb_model::partition::PartitionInfo,
) -> Result<(), DdlPlanError> {
    let mut names = partition
        .definitions
        .snapshot()
        .into_iter()
        .map(|definition| definition.name.lowercase().to_owned())
        .collect::<std::collections::HashSet<_>>();
    let same_name = |name: &str| {
        coded_refusal(
            &tidb_dbterror::ERR_SAME_NAME_PARTITION,
            format!("Duplicate partition name {name}"),
        )
    };
    for name in dropped {
        if !names.remove(&name.go_to_lower()) {
            return Err(same_name(name));
        }
    }
    for definition in part_info.definitions.snapshot() {
        if !names.insert(definition.name.lowercase().to_owned()) {
            return Err(same_name(definition.name.original()));
        }
    }
    Ok(())
}

/// Go `getReplacedPartitionIDs`: the positions of the replaced partitions,
/// and the first and last of them.
fn get_replaced_partition_ids(
    names: &[String],
    partition: &tidb_model::partition::PartitionInfo,
) -> Result<(usize, usize, std::collections::BTreeSet<usize>), DdlPlanError> {
    let definitions = partition.definitions.snapshot();
    let mut positions = std::collections::BTreeSet::new();
    for name in names {
        let lower = name.go_to_lower();
        let Some(position) = definitions
            .iter()
            .position(|definition| definition.name.lowercase() == lower)
        else {
            return Err(coded_refusal(
                &tidb_dbterror::ERR_WRONG_PARTITION_NAME,
                "Incorrect partition name",
            ));
        };
        if !positions.insert(position) {
            return Err(coded_refusal(
                &tidb_dbterror::ERR_SAME_NAME_PARTITION,
                format!("Duplicate partition name {}", definitions[position].name),
            ));
        }
    }
    let first = positions.iter().next().copied().unwrap_or(0);
    let last = positions.iter().next_back().copied().unwrap_or(0);
    match partition.partition_type {
        tidb_ast::PartitionType::RANGE if positions.len() != last - first + 1 => {
            return Err(coded_refusal(
                &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL,
                "Unsupported REORGANIZE PARTITION of RANGE; not adjacent partitions",
            ))
        }
        tidb_ast::PartitionType::HASH | tidb_ast::PartitionType::KEY
            if positions.len() != definitions.len() =>
        {
            return Err(coded_refusal(
                &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL,
                "Unsupported REORGANIZE PARTITION of HASH/RANGE; must reorganize all partitions",
            ))
        }
        _ => {}
    }
    Ok((first, last, positions))
}

/// Go `getReorganizedDefinitions`: the definitions once the job is done.
fn get_reorganized_definitions(
    partition: &tidb_model::partition::PartitionInfo,
    first: usize,
    last: usize,
    replaced: &std::collections::BTreeSet<usize>,
) -> Vec<tidb_model::partition::PartitionDefinition> {
    let definitions = partition.definitions.snapshot();
    let adding = partition.adding_definitions.snapshot();
    let mut result = Vec::with_capacity(definitions.len() + adding.len());
    if partition.partition_type == tidb_ast::PartitionType::LIST {
        let mut placed = false;
        for (position, definition) in definitions.into_iter().enumerate() {
            if replaced.contains(&position) {
                if !placed {
                    result.extend(adding.iter().cloned());
                    placed = true;
                }
                continue;
            }
            result.push(definition);
        }
        if !placed {
            result.extend(adding);
        }
        return result;
    }
    result.extend(definitions[..first].iter().cloned());
    result.extend(adding);
    if definitions.len() > last + 1 {
        result.extend(definitions[last + 1..].iter().cloned());
    }
    result
}

/// Go `getNewGlobal`: an index's locality after the job, as `UPDATE
/// INDEXES` names it.
fn get_new_global(part_info: &tidb_model::partition::PartitionInfo, index: &IndexInfo) -> bool {
    part_info
        .ddl_update_indexes
        .snapshot()
        .into_iter()
        .find(|update| update.index_name.go_equal_fold(index.name.lowercase()))
        .map_or(index.global, |update| update.global)
}

fn changed_indexes(partition: &tidb_model::partition::PartitionInfo) -> BTreeMap<i64, bool> {
    partition
        .ddl_changed_index
        .as_ref()
        .map(|changed| changed.read().clone())
        .unwrap_or_default()
}

/// Go `getReorgPartitionInfo`: the table, and at the first step the DDL's
/// target scheme recorded on its partitioning.
fn reorg_partition_info(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    part_info: &tidb_model::partition::PartitionInfo,
) -> Result<TableInfo, DdlPlanError> {
    let mut info = checked_job_table(txn, active, true)?.read().clone_like_go();
    if active.job.schema_state == SchemaState::NONE {
        let partition = match &info.partition {
            Some(partition) => partition.clone(),
            None => {
                let none = partition_info_type_none();
                none.definitions
                    .update(0, |definition| definition.id = info.id);
                let partition = GoShared::new(none);
                info.partition = Some(partition.clone());
                partition
            }
        };
        let mut partition = partition.write();
        partition.new_table_id = part_info.new_table_id;
        partition.ddl_type = part_info.partition_type;
        partition.ddl_expr = part_info.expr.clone();
        partition.ddl_columns = part_info.columns.clone();
    }
    Ok(info)
}

/// Go `updateVersionAndTableInfo` for a reorganization step:
/// `SetSchemaDiffForPartitionModify` names the table as its own old table
/// for PARTITION BY and REMOVE PARTITIONING.
fn reorg_table_step(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    database_id: i64,
    info: &TableInfo,
    start_ts: u64,
) -> Result<DdlWrite, DdlPlanError> {
    let modifies = active.job.type_ != ActionType::ACTION_REORGANIZE_PARTITION;
    let job_table_id = active.job.table_id;
    table_step_with_diff(txn, active, database_id, info, true, start_ts, |diff| {
        if modifies {
            diff.old_table_id = job_table_id;
        }
    })
}

/// Go `onReorganizePartition`.
pub(super) fn on_reorganize_partition(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
    reorg_outcome: Option<&ReorgOutcome>,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = tidb_model::get_table_partition_args(&mut active.job)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?
        .ok_or_else(|| {
            cancel_ddl_job(
                active,
                DdlPlanError::Encode("partition reorganization has nil args".to_owned()),
            )
        })?;
    if active.job.is_rollingback() {
        return super::partition::rollback_like_drop_partition(txn, active, start_ts);
    }
    let (part_names, part_info) = {
        let args = args.read();
        (
            args.part_names
                .get()
                .snapshot()
                .into_iter()
                .map(|name| name.to_string())
                .collect::<Vec<_>>(),
            args.part_info
                .get()
                .map(|info| info.read().clone_like_go())
                .unwrap_or_default(),
        )
    };
    let mut info = reorg_partition_info(txn, active, &part_info)?;
    let partition = info
        .partition
        .clone()
        .expect("getReorgPartitionInfo gives the table a partitioning");
    let database_id = active.job.schema_id;
    let schema = active.job.schema_name.to_string();
    match active.job.schema_state {
        SchemaState::NONE => {
            // Go `validateReorganizePartition` (#73830).
            if active.job.type_ == ActionType::ACTION_ALTER_TABLE_PARTITIONING
                && (info
                    .foreign_keys
                    .iter_deref()
                    .any(|fk| fk.read().version >= tidb_model::table::FK_VERSION1)
                    || !crate::foreign_key_build::get_table_referred_foreign_keys(
                        catalog,
                        &schema,
                        info.name.lowercase(),
                    )
                    .is_empty())
            {
                return Err(cancel_ddl_job(
                    active,
                    DdlPlanError::from_mysql_error(tidb_terror::MysqlError::from_terror(
                        &tidb_infoschema::infoschema_errors::ERR_FOREIGN_KEY_ON_PARTITIONED
                            .gen_with_stack_by_args(&[]),
                    )),
                ));
            }
            // Go master (74567244061): the rules can change after the SQL
            // node checked them for the new key.
            if active.job.type_ == ActionType::ACTION_ALTER_TABLE_PARTITIONING {
                let mut new_info = info.clone_like_go();
                new_info.partition = Some(GoShared::new(part_info.clone_like_go()));
                tidb_ddl_build::storage_class_interval::check_storage_class_rules_for_new_partition_key(
                    &info, &new_info,
                )
                .map_err(|error| cancel_ddl_job(active, DdlPlanError::from_mysql_error(error)))?;
            }
            if info.affinity.is_some() {
                return Err(cancel_ddl_job(
                    active,
                    coded_refusal(
                        &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL,
                        "Unsupported REORGANIZE PARTITION of a table with AFFINITY option",
                    ),
                ));
            }
            partition.write().ddl_action = active.job.type_;
            let checked = {
                let current = partition.read();
                let count =
                    part_info.definitions.len() + current.definitions.len() - part_names.len();
                (if count > 8192 {
                    Err(coded_refusal(
                        &tidb_dbterror::ERR_TOO_MANY_PARTITIONS,
                        "Too many partitions (including subpartitions) were defined",
                    ))
                } else {
                    Ok(())
                })
                .and_then(|()| check_reorg_partition_names(&current, &part_names, &part_info))
                .and_then(|()| get_replaced_partition_ids(&part_names, &current).map(|_| ()))
            };
            // The shared partition implementation checked the new
            // definitions against the table at admission (Go
            // `checkReorgPartitionDefs`, `checkColumnsPartitionType` and
            // `checkPartitionFuncType` repeat that here).
            if let Err(error) = checked {
                return Err(cancel_ddl_job(active, error));
            }
            let before = info.clone_like_go();
            // `updateAddingPartitionInfo`, then the dropping partitions
            // marked while the definitions stay as they are.
            let adding = part_info.definitions.snapshot();
            {
                let mut partition = partition.write();
                partition.adding_definitions = adding.clone().into();
                let (dropping, _): (Vec<_>, Vec<_>) = partition
                    .definitions
                    .snapshot()
                    .into_iter()
                    .partition(|definition| {
                        part_names
                            .iter()
                            .any(|name| definition.name.lowercase() == name.go_to_lower())
                    });
                partition.dropping_definitions = dropping.into();
            }
            for definition in &adding {
                placement_policy::check_placement_policy_ref_valid_and_can_non_valid_job(
                    txn,
                    active,
                    &definition.placement_policy_ref,
                )?;
            }
            // Every global index, and every index the new scheme makes
            // global, is recreated under a new id: both partition id sets
            // must be in it at once.
            let mut changed = BTreeMap::new();
            let mut duplicates = Vec::new();
            for index in info.indices.iter_deref() {
                let index = index.read();
                let new_global = active.job.type_ != ActionType::ACTION_REMOVE_PARTITIONING
                    && get_new_global(&part_info, &index);
                if !index.global && !new_global {
                    continue;
                }
                let mut duplicate = index.clone_like_go();
                duplicate.state = SchemaState::DELETE_ONLY;
                info.max_index_id += 1;
                duplicate.id = info.max_index_id;
                changed.insert(index.id, false);
                changed.insert(duplicate.id, true);
                duplicate.global = new_global;
                duplicates.push(duplicate);
            }
            for mut duplicate in duplicates {
                set_global_index_version(&info, &mut duplicate);
                info.indices.push_go(duplicate);
            }
            if !changed.is_empty() {
                partition.write().ddl_changed_index = Some(GoShared::new(changed));
            }
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/reorgPartCancel1").is_some_and(|val| val.bool()) {
                return Err(cancel_ddl_job(active, DdlPlanError::plain_refusal("Injected error by reorgPartCancel1")));
            }
            // Go: the adding partitions' TiFlash PD rules must be set; a
            // refusal cancels.
            if let Some((count, labels)) = tiflash_replica_spec(&info) {
                configure_tiflash_pd_for_partitions(true, &adding, count, &labels, info.id)
                    .map_err(|error| cancel_ddl_job(active, error))?;
            }
            let bundles =
                super::partition::alter_table_partition_bundles(txn, &info, adding.clone())
                    .map_err(|error| cancel_ddl_job(active, error))?;
            let adding_ids: Vec<i64> = adding.iter().map(|definition| definition.id).collect();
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
            // Go: split the new partitions after validation and before
            // writes begin (`ScatterTable` waits for the scatter).
            if let Some(store) = txn.region_store() {
                crate::pre_split::split_partition_table_region(
                    store.as_ref(),
                    &info,
                    &adding_ids,
                    crate::pre_split::SCATTER_TABLE,
                    &crate::pre_split::system_session_zone(),
                );
            }
            if active.job.type_ == ActionType::ACTION_REORGANIZE_PARTITION {
                partition.write().set_original_partition_ids();
            }
            active.job.schema_state = SchemaState::DELETE_ONLY;
            partition.write().ddl_state = SchemaState::DELETE_ONLY;
            check_table_info_or_cancel(active, &mut info)?;
            let mut write = reorg_table_step(txn, active, database_id, &info, start_ts)?;
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/reorgPartRollback1").is_some_and(|val| val.bool()) {
                return rollback_reorganize_partition_with_err(
                    txn,
                    active,
                    &args,
                    start_ts,
                    DdlPlanError::plain_refusal("Injected error by reorgPartRollback1"),
                );
            }
            write.placement_bundles = bundles;
            write.label_rules = label_rules.steps;
            Ok(action_step(write))
        }
        SchemaState::DELETE_ONLY => {
            if let Some(replica) = info.tiflash_replica.clone() {
                let (available, count) = {
                    let replica = replica.read();
                    (replica.available, replica.count)
                };
                if available {
                    // For available state, the new added partition should wait its replica to
                    // be finished, otherwise the query to this partition will be blocked.
                    let adding = partition.read().adding_definitions.snapshot();
                    let need_retry = match super::partition::check_partition_replica(count, &adding, txn) {
                        Ok(need_retry) => need_retry,
                        Err(error) => {
                            return rollback_reorganize_partition_with_err(
                                txn, active, &args, start_ts, error,
                            );
                        }
                    };
                    if need_retry {
                        // The new added partition hasn't been replicated.
                        // Do nothing to the job this time, wait next worker round.
                        tidb_goruntime::proc::sleep(std::time::Duration::from_millis(2500));
                        // Set the error here which will lead this job exit when it's retry times beyond the limitation.
                        return Err(DdlPlanError::plain_refusal(
                            "[ddl] add partition wait for tiflash replica to complete",
                        ));
                    }

                    // When TiFlash Replica is ready, we must move them into `AvailablePartitionIDs`.
                    // Since onUpdateFlashReplicaStatus cannot see the partitions yet (not public)
                    let mut replica = replica.write();
                    let mut ids = replica
                        .available_partition_ids
                        .iter()
                        .copied()
                        .collect::<Vec<_>>();
                    ids.extend(
                        partition
                            .read()
                            .adding_definitions
                            .snapshot()
                            .iter()
                            .map(|definition| definition.id),
                    );
                    replica.available_partition_ids = ids.into();
                }
            }
            for index in info.indices.iter_deref() {
                let mut index = index.write();
                if index.state == SchemaState::DELETE_ONLY {
                    index.state = SchemaState::WRITE_ONLY;
                }
            }
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/reorgPartRollback2").is_some_and(|val| val.bool()) {
                return rollback_reorganize_partition_with_err(
                    txn,
                    active,
                    &args,
                    start_ts,
                    DdlPlanError::plain_refusal("Injected error by reorgPartRollback2"),
                );
            }
            active.job.schema_state = SchemaState::WRITE_ONLY;
            partition.write().ddl_state = SchemaState::WRITE_ONLY;
            let write = reorg_table_step(txn, active, database_id, &info, start_ts)?;
            Ok(action_step(write))
        }
        SchemaState::WRITE_ONLY => {
            active.job.snapshot_version = 0;
            for index in info.indices.iter_deref() {
                let mut index = index.write();
                if index.state == SchemaState::WRITE_ONLY {
                    index.state = SchemaState::WRITE_REORGANIZATION;
                }
            }
            active.job.schema_state = SchemaState::WRITE_REORGANIZATION;
            partition.write().ddl_state = SchemaState::WRITE_REORGANIZATION;
            let write = reorg_table_step(txn, active, database_id, &info, start_ts)?;
            Ok(action_step(write))
        }
        SchemaState::WRITE_REORGANIZATION => {
            if let Some(error) = reorg_part_fail(active, "github.com/pingcap/tidb/pkg/ddl/reorgPartFail1") {
                return Err(error);
            }
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/reorgPartRollback3").is_some_and(|val| val.bool()) {
                return rollback_reorganize_partition_with_err(
                    txn,
                    active,
                    &args,
                    start_ts,
                    DdlPlanError::plain_refusal("Injected error by reorgPartRollback3"),
                );
            }
            match do_partition_reorg_work(txn, active, &info, reorg_outcome)? {
                PartitionReorgWork::Step(step) => return Ok(step),
                PartitionReorgWork::Failed(error) => {
                    return rollback_reorganize_partition_with_err(
                        txn,
                        active, &args, start_ts, error,
                    )
                }
                PartitionReorgWork::Done => {}
            }
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/reorgPartRollback4").is_some_and(|val| val.bool()) {
                return rollback_reorganize_partition_with_err(
                    txn,
                    active,
                    &args,
                    start_ts,
                    DdlPlanError::plain_refusal("Injected error by reorgPartRollback4"),
                );
            }
            let changed = changed_indexes(&partition.read());
            for index in info.indices.iter_deref() {
                let mut index = index.write();
                match changed.get(&index.id) {
                    // The new index replaces the old one ...
                    Some(true) => index.state = SchemaState::PUBLIC,
                    // ... which is kept up to date in case of a rollback.
                    Some(false) => index.state = SchemaState::WRITE_ONLY,
                    None => {}
                }
            }
            let new_definitions = {
                let current = partition.read();
                let (first, last, replaced) = get_replaced_partition_ids(&part_names, &current)?;
                get_reorganized_definitions(&current, first, last, &replaced)
            };
            {
                let mut partition = partition.write();
                partition.num = new_definitions.len() as u64;
                partition.definitions = new_definitions.into();
                if active.job.type_ != ActionType::ACTION_REORGANIZE_PARTITION {
                    let partition = &mut *partition;
                    std::mem::swap(&mut partition.partition_type, &mut partition.ddl_type);
                    std::mem::swap(&mut partition.expr, &mut partition.ddl_expr);
                    std::mem::swap(&mut partition.columns, &mut partition.ddl_columns);
                }
            }
            if let Some(error) = reorg_part_fail(active, "github.com/pingcap/tidb/pkg/ddl/reorgPartFail2") {
                return Err(error);
            }
            // The copies are done, but other nodes still see the dropping
            // definitions as ordinary ones: one more version of double
            // writes.
            active.job.schema_state = SchemaState::DELETE_REORGANIZATION;
            partition.write().ddl_state = SchemaState::DELETE_REORGANIZATION;
            let write = reorg_table_step(txn, active, database_id, &info, start_ts)?;
            Ok(action_step(write))
        }
        SchemaState::DELETE_REORGANIZATION => {
            // The replaced indexes only take deletions from here on.
            let changed = changed_indexes(&partition.read());
            for index in info.indices.iter_deref() {
                let mut index = index.write();
                if changed.get(&index.id) == Some(&false) {
                    index.state = SchemaState::DELETE_ONLY;
                }
            }
            if let Some(error) = reorg_part_fail(active, "github.com/pingcap/tidb/pkg/ddl/reorgPartFail3") {
                return Err(error);
            }
            active.job.schema_state = SchemaState::PUBLIC;
            partition.write().ddl_state = SchemaState::PUBLIC;
            let write = reorg_table_step(txn, active, database_id, &info, start_ts)?;
            Ok(action_step(write))
        }
        SchemaState::PUBLIC => {
            let (dropped, added) = {
                let current = partition.read();
                (
                    current.dropping_definitions.snapshot(),
                    current.adding_definitions.snapshot(),
                )
            };
            let mut physical_table_ids = dropped
                .iter()
                .map(|definition| definition.id)
                .collect::<Vec<_>>();
            let new_ids = part_info
                .definitions
                .snapshot()
                .iter()
                .map(|definition| definition.id)
                .collect::<Vec<_>>();
            {
                let mut partition = partition.write();
                partition.dropping_definitions = Vec::new().into();
                partition.adding_definitions = Vec::new().into();
                partition.ddl_state = SchemaState::NONE;
                partition.ddl_action = ActionType::ACTION_NONE;
                partition.original_partition_ids_order = Vec::new().into();
            }
            // The replaced indexes go (Go `onDropIndex`'s last step); the
            // global ones' entries are left to the delete range.
            let mut old_global_indexes = Vec::new();
            let dropped_indexes = info
                .indices
                .iter_deref()
                .filter(|index| index.read().state == SchemaState::DELETE_ONLY)
                .map(|index| index.read().clone_like_go())
                .collect::<Vec<_>>();
            for index in &dropped_indexes {
                super::add_index::remove_index_and_hidden_columns(&mut info, index.id);
                if index.global {
                    old_global_indexes.push(tidb_model::TableIDIndexID {
                        table_id: info.id,
                        index_id: index.id,
                    });
                }
            }
            if let Some(error) = reorg_part_fail(active, "github.com/pingcap/tidb/pkg/ddl/reorgPartFail4") {
                return Err(error);
            }
            let mut old_table_id = 0;
            if active.job.type_ != ActionType::ACTION_REORGANIZE_PARTITION {
                // PARTITION BY / REMOVE PARTITIONING: the table is recreated
                // under its new id, its auto-ID counters carried across.
                old_table_id = info.id;
                let meta = txn.meta();
                let meta_error = |error| job_meta_error(&meta, error);
                let auto_ids = meta.auto_ids(database_id, old_table_id).get().map_err(meta_error)?;
                meta.drop_table_or_view(database_id, old_table_id).map_err(meta_error)?;
                info.id = part_info.new_table_id;
                if physical_table_ids.first() != Some(&old_table_id) {
                    physical_table_ids.push(old_table_id);
                }
                if active.job.type_ == ActionType::ACTION_REMOVE_PARTITIONING {
                    info.partition = None;
                } else if let Some(partition) = &info.partition {
                    partition.write().clear_reorg_intermediate_info();
                }
                meta.auto_ids(database_id, info.id).put(auto_ids).map_err(meta_error)?;
                meta.create_table_or_view(database_id, &info).map_err(meta_error)?;
                drop(meta);
                // Go master `updateMaskingPolicyTableID` (ff28966df44).
                super::masking_policy::update_masking_policy_table_id(txn, old_table_id, info.id)?;
            }
            // The bundles of the final partitions.
            let bundles =
                super::partition::alter_table_partition_bundles(txn, &info, Vec::new())?;
            if let Some(error) = reorg_part_fail(active, "github.com/pingcap/tidb/pkg/ddl/reorgPartFail5") {
                return Err(error);
            }
            if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/updateVersionAndTableInfoErrInStateDeleteReorganization").is_some() {
                return Err(DdlPlanError::plain_refusal("Injected error in StateDeleteReorganization"));
            }
            active.job.schema_state = SchemaState::NONE;
            // `SetSchemaDiffForReorganizePartition` /
            // `SetSchemaDiffForPartitionModify`.
            let width = physical_table_ids.len().max(new_ids.len());
            let affects = if new_ids.is_empty() {
                Vec::new()
            } else {
                (0..width)
                    .map(|offset| tidb_model::AffectedOption {
                        old_table_id: physical_table_ids.get(offset).copied().unwrap_or(0),
                        table_id: new_ids.get(offset).copied().unwrap_or(0),
                        ..tidb_model::AffectedOption::default()
                    })
                    .collect::<Vec<_>>()
            };
            let modifies = active.job.type_ != ActionType::ACTION_REORGANIZE_PARTITION;
            let job_table_id = active.job.table_id;
            let mut write = table_step_with_diff(txn,
                active,
                database_id,
                &info,
                true,
                start_ts,
                |diff| {
                    diff.affected_options = affects.into();
                    if modifies {
                        diff.old_table_id = job_table_id;
                    }
                },
            )?;
            if !tidb_metadef::is_mem_or_sys_db(&schema.go_to_lower()) {
                let event = match active.job.type_ {
                    ActionType::ACTION_REORGANIZE_PARTITION => {
                        SchemaChangeEvent::reorganize_partitions(
                            info.clone_like_go(),
                            event_partition_info(added),
                            event_partition_info(dropped),
                        )
                    }
                    ActionType::ACTION_ALTER_TABLE_PARTITIONING => {
                        SchemaChangeEvent::new_add_partitioning_event(
                            old_table_id,
                            info.clone_like_go(),
                            event_partition_info(added),
                        )
                    }
                    _ => SchemaChangeEvent::remove_partitioning(
                        old_table_id,
                        info.clone_like_go(),
                        event_partition_info(dropped),
                    ),
                };
                append_schema_change_mutations(txn, active.job.id, &[(-1, event)])?;
            }
            active.job.finish_table_job(
                JobState::DONE,
                SchemaState::NONE,
                write.schema_version,
                Some(GoShared::new(info)),
            );
            {
                let args = args.write();
                args.old_physical_table_ids
                    .set(GoSharedSlice::from_vec(physical_table_ids));
                args.new_partition_ids.set(GoSharedSlice::from_vec(new_ids));
                args.old_global_indexes
                    .set(GoSharedSlice::from_vec(old_global_indexes));
            }
            active.job.fill_finished_args(Some(args));
            write.placement_bundles = bundles;
            Ok(action_step(write))
        }
        state => Err(DdlPlanError::from(
            tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                FormatArg::from("partition"),
                FormatArg::new(state.to_string(), state.0.to_string(), "model.SchemaState"),
            ]),
        )),
    }
}

enum PartitionReorgWork {
    Step(PersistedDdlActionStep),
    Done,
    Failed(DdlPlanError),
}

/// The partitions and indexes each reorganization phase covers.
fn phase_scope(info: &TableInfo, phase: PartitionReorgPhase) -> (Vec<i64>, Vec<i64>) {
    let partition = info.partition.as_ref().expect("a reorganized table").read();
    let ids = |definitions: &GoSharedSlice<tidb_model::partition::PartitionDefinition>| {
        definitions
            .snapshot()
            .iter()
            .map(|definition| definition.id)
            .collect::<Vec<_>>()
    };
    let changed = changed_indexes(&partition);
    match phase {
        PartitionReorgPhase::CopyRows => (ids(&partition.dropping_definitions), Vec::new()),
        // Every index but the replaced ones (`DDLChangedIndex` false) and a
        // clustered PRIMARY KEY: "A clustered PRIMARY KEY has no index KV of
        // its own, the record written by the data copy phase is the index."
        PartitionReorgPhase::AddingIndexes => (
            ids(&partition.adding_definitions),
            info.indices
                .iter_deref()
                .filter(|index| !(index.read().primary && info.has_clustered_index()))
                .map(|index| index.read().id)
                .filter(|id| changed.get(id) != Some(&false))
                .collect(),
        ),
        // The new global indexes, over the partitions neither added nor
        // dropped.
        PartitionReorgPhase::UntouchedGlobalIndexes => {
            let adding = ids(&partition.adding_definitions);
            let dropping = ids(&partition.dropping_definitions);
            (
                ids(&partition.definitions)
                    .into_iter()
                    .filter(|id| !adding.contains(id) && !dropping.contains(id))
                    .collect(),
                info.indices
                    .iter_deref()
                    .filter(|index| {
                        let index = index.read();
                        !(index.primary && info.has_clustered_index())
                            && index.global
                            && index.state == SchemaState::WRITE_REORGANIZATION
                    })
                    .map(|index| index.read().id)
                    .collect(),
            )
        }
    }
}

/// Go `doPartitionReorgWork` (`reorgPartitionDataAndIndex`): the rows of the
/// dropping partitions copied into the adding ones, then every index built
/// on the adding partitions, then the new global indexes filled from the
/// untouched partitions, each a resumable reorganization the owner runs
/// between steps.
fn do_partition_reorg_work(
    snapshot: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &TableInfo,
    outcome: Option<&ReorgOutcome>,
) -> Result<PartitionReorgWork, DdlPlanError> {
    // Go's `job.ReorgMeta.ReorgTp = model.ReorgTypeTxn`.
    if let Some(meta) = &active.job.reorg_meta {
        meta.write().reorg_type = tidb_model::ReorgType::TXN;
    }
    let request = |active: &tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
                   phase: PartitionReorgPhase,
                   stage: ReorgStageRequest| {
        let (physical_ids, index_ids) = phase_scope(info, phase);
        AddIndexReorg {
            job_id: active.job.id,
            query: active.job.query.clone(),
            stage,
            table: Box::new(info.clone_like_go()),
            index_ids,
            merging: false,
            physical_ids,
            batch_size: job_batch_size(&active.job, &tidb_vardef::snapshot::current()),
            concurrency: job_concurrency(&active.job, &tidb_vardef::snapshot::current()),
            session_vars: ReorgSessionVars::of_job(&active.job),
            row_count: active.job.row_count,
            column: None,
            sub_job: reorg_sub_job(&active.job),
            clean_up_global_index: false,
            partition_phase: Some(phase),
            schema_id: active.job.schema_id,
        }
    };
    // A phase with nothing to cover is skipped.
    let has_work = |phase: PartitionReorgPhase| {
        let (physical_ids, index_ids) = phase_scope(info, phase);
        !physical_ids.is_empty()
            && (phase == PartitionReorgPhase::CopyRows || !index_ids.is_empty())
    };
    let next_phase = |phase: PartitionReorgPhase| match phase {
        PartitionReorgPhase::CopyRows => Some(PartitionReorgPhase::AddingIndexes),
        PartitionReorgPhase::AddingIndexes => Some(PartitionReorgPhase::UntouchedGlobalIndexes),
        PartitionReorgPhase::UntouchedGlobalIndexes => None,
    };
    let start_from = |active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
                      mut phase: Option<PartitionReorgPhase>| {
        while let Some(current) = phase {
            if has_work(current) {
                let reorg = request(active, current, ReorgStageRequest::Init);
                return Some(reorg_step(&active.job, reorg));
            }
            phase = next_phase(current);
        }
        None
    };
    let outcome = outcome
        .filter(|outcome| outcome.job_id == active.job.id && outcome.partition_phase.is_some());
    // Go `getReorgInfoFromPartitions`' failpoint: the reorg info is missing.
    let mut missing_reorg_info = false;
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/CheckReorgInfoEmptyErr", |value| {
        missing_reorg_info = value.as_bool() == Some(true);
    });
    if missing_reorg_info {
        return Err(DdlPlanError::from(
            tidb_meta::meta_errors::ERR_DDL_REORG_ELEMENT_NOT_EXIST.gen_with_stack_by_args(&[]),
        ));
    }
    match outcome.map(|outcome| (&outcome.result, outcome.partition_phase)) {
        // Only an index reorganization answers an error.
        Some((ReorgResult::Error(error) | ReorgResult::StepError(error), _)) => Err(error.clone()),
        // Go `getReorgInfoFromPartitions`: the first visit persists the
        // snapshot and the handle.
        None if active.job.snapshot_version == 0 => Ok(
            match start_from(active, Some(PartitionReorgPhase::CopyRows)) {
                Some(step) => PartitionReorgWork::Step(step),
                None => PartitionReorgWork::Done,
            },
        ),
        Some((ReorgResult::Initialized(version), _)) => {
            active.job.snapshot_version = *version;
            // The count of the phases before this one, not yet persisted.
            active.job.row_count =
                outcome.map_or(active.job.row_count, |outcome| outcome.row_count);
            Ok(PartitionReorgWork::Step(action_step(job_only_write(
                active.job.id,
                Vec::new(),
            ))))
        }
        None | Some((ReorgResult::Interrupted, _)) => {
            let handle = get_ddl_reorg_handle(snapshot, active)?;
            // The handle names the phase it is in.
            let adding = phase_scope(info, PartitionReorgPhase::AddingIndexes).0;
            let phase = if handle.element_type == COLUMN_ELEMENT_KEY {
                PartitionReorgPhase::CopyRows
            } else if adding.contains(&handle.physical_id) {
                PartitionReorgPhase::AddingIndexes
            } else {
                PartitionReorgPhase::UntouchedGlobalIndexes
            };
            let reorg = request(active, phase, ReorgStageRequest::Run(handle));
            Ok(PartitionReorgWork::Step(reorg_step(&active.job, reorg)))
        }
        Some((ReorgResult::Progress(rows), _)) => {
            active.job.row_count = *rows;
            Ok(PartitionReorgWork::Step(action_step(job_only_write(
                active.job.id,
                Vec::new(),
            ))))
        }
        Some((ReorgResult::Skipped | ReorgResult::Done(_), phase)) => {
            active.job.row_count = match outcome.map(|outcome| (&outcome.result, outcome.row_count))
            {
                Some((ReorgResult::Done(rows), _)) => *rows,
                Some((_, started)) => started,
                None => active.job.row_count,
            };
            let phase = phase.expect("filtered to partition phases");
            Ok(match start_from(active, next_phase(phase)) {
                Some(step) => PartitionReorgWork::Step(step),
                None => PartitionReorgWork::Done,
            })
        }
        Some((
            ReorgResult::Failed {
                code,
                message,
                rows,
                identity,
            },
            _,
        )) => {
            active.job.row_count = *rows;
            Ok(PartitionReorgWork::Failed(crate::cluster_ddl::reorg_failure(
                *code, message, *identity,
            )))
        }
        Some((ReorgResult::Checked(_) | ReorgResult::AutoPaused { .. } | ReorgResult::Built(_), _)) => Err(DdlPlanError::Encode(
            "a partition reorganization got a check's outcome".to_owned(),
        )),
    }
}

/// Go's `reorgPartFail*` failpoints: "Failures will retry, then do
/// rollback" -- the error counts half the error limit.
fn reorg_part_fail(active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob, path: &str) -> Option<DdlPlanError> {
    if !tidb_failpoint::eval(path).is_some_and(|val| val.bool()) {
        return None;
    }
    active.job.error_count += tidb_vardef::ddl_error_count_limit() / 2;
    let name = path.rsplit('/').next().unwrap_or(path);
    Some(DdlPlanError::plain_refusal(format!("Injected error by {name}")))
}

/// Go `rollbackReorganizePartitionWithErr` (`convertReorgPartitionJob2RollbackJob`):
/// the job turns to roll back, the adding partitions to be dropped by
/// `rollbackLikeDropPartition`.
fn rollback_reorganize_partition_with_err(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    args: &GoShared<tidb_model::TablePartitionArgs>,
    start_ts: u64,
    error: DdlPlanError,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    if active.job.schema_state == SchemaState::NONE {
        return Err(cancel_ddl_job(active, error));
    }
    let info = checked_job_table(txn, active, true)?.read().clone_like_go();
    let partition = info
        .partition
        .clone()
        .expect("a reorganizing table is partitioned");
    let (part_names, changed, ddl_state) = {
        let current = partition.read();
        (
            current
                .adding_definitions
                .snapshot()
                .iter()
                .map(|definition| definition.name.lowercase().to_owned())
                .collect::<Vec<_>>(),
            changed_indexes(&current),
            current.ddl_state,
        )
    };
    for index in info.indices.iter_deref() {
        let mut index = index.write();
        match changed.get(&index.id) {
            None => {}
            // `partitionIndexOld`: revert the non-public state.
            Some(false) => {
                if ddl_state == SchemaState::DELETE_REORGANIZATION {
                    index.state = SchemaState::PUBLIC;
                }
            }
            // `partitionIndexNew`: a copy may be public in delete
            // reorganization, so it keeps taking writes for one more schema
            // version; `rollbackLikeDropPartition` then moves it to delete
            // only and removes it. A copy still in delete only never took
            // writes and stays as is.
            Some(true) => {
                if index.state != SchemaState::DELETE_ONLY {
                    index.state = SchemaState::WRITE_ONLY;
                }
            }
        }
    }
    if ddl_state == SchemaState::DELETE_REORGANIZATION {
        let mut current = partition.write();
        if active.job.type_ == ActionType::ACTION_REORGANIZE_PARTITION {
            // Back to the original order, which only
            // `OriginalPartitionIDsOrder` records for a LIST table.
            let definitions = current.definitions.snapshot();
            let dropping = current.dropping_definitions.snapshot();
            let order = current.original_partition_ids_order.snapshot();
            let mut restored = Vec::with_capacity(order.len());
            for id in &order {
                if let Some(definition) = definitions
                    .iter()
                    .chain(dropping.iter())
                    .find(|definition| definition.id == *id)
                {
                    restored.push(definition.clone_like_go());
                }
            }
            if restored.len() != order.len() {
                return Err(DdlPlanError::Encode(
                    "Internal error, failed to find original partition definitions".to_owned(),
                ));
            }
            current.definitions = restored.into();
        } else {
            let current = &mut *current;
            std::mem::swap(&mut current.partition_type, &mut current.ddl_type);
            std::mem::swap(&mut current.expr, &mut current.ddl_expr);
            std::mem::swap(&mut current.columns, &mut current.ddl_columns);
            current.definitions = current.dropping_definitions.clone();
        }
        current.num = current.definitions.len() as u64;
        // One state back: other sessions may see the new partitions.
        active.job.schema_state = SchemaState::WRITE_REORGANIZATION;
        current.ddl_state = SchemaState::WRITE_REORGANIZATION;
    }
    args.read().part_names.set(GoSharedSlice::from_vec(
        part_names.into_iter().map(Into::into).collect(),
    ));
    active.job.fill_args(Some(args.clone()));
    let database_id = active.job.schema_id;
    let write = reorg_table_step(txn, active, database_id, &info, start_ts)?;
    active.job.state = JobState::ROLLINGBACK;
    super::step_savepoint::keep_rollback_transition(txn, write.schema_version);
    Ok(PersistedDdlActionStep {
        write,
        update_raw_args: true,
        run_error: Some(error),
        reorg: None,
    })
}

/// Go `onRollbackReorganizePartition`: past public the old indexes are being
/// destroyed, so the job rolls on.
pub(super) fn on_rollback_reorganize_partition(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = tidb_model::get_table_partition_args(&mut active.job)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?
        .ok_or_else(|| {
            cancel_ddl_job(
                active,
                DdlPlanError::Encode("partition reorganization has nil args".to_owned()),
            )
        })?;
    if active.job.schema_state == SchemaState::PUBLIC {
        active.job.state = JobState::RUNNING;
        return Ok(job_control_step(&active.job));
    }
    rollback_reorganize_partition_with_err(
        txn,
        active,
        &args,
        start_ts,
        DdlPlanError::from(
            tidb_dbterror::ERR_CANCELLED_DDL_JOB
                .generate(tidb_errno::errname::ErrCancelledDDLJob.raw),
        ),
    )
}
