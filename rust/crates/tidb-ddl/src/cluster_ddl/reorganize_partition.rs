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

use super::add_index::{action_step, job_batch_size, job_concurrency, get_ddl_reorg_handle, reorg_step, reorg_sub_job, AddIndexReorg, PartitionReorgPhase, ReorgOutcome, ReorgResult, ReorgStageRequest, COLUMN_ELEMENT_KEY};
use super::index::allocate_index_id;
use super::partition::{
    alter_table_partition_bundles, apply_add_partition_placement_and_label_rules,
    check_add_partition_too_many_partitions, configure_add_partition_tiflash_rules,
    get_partition_ids_from_definitions, remove_partition_indexes, split_partition_definitions,
    update_adding_partition_info, PartitionRules, TIFLASH_CHECK_TIDB_HTTP_API_HALF_INTERVAL,
};
use super::table::{job_args, update_version_and_table_info, update_version_and_table_info_with_check};
use super::executor_alter::{Executor, ExecutorResult};
use crate::executor::ExecutorStore;
use tidb_ddl_build::partition_ddl::{
    get_reorganized_definitions, get_replaced_partition_ids, recheck_reorg_partition, HashPartitionManagement,
    PartitionReorgPlan, PartitionedTable,
};
use tidb_model::Ident;
use tidb_ddl_build::session_pool::ReorgSessionVars;
use super::*;
use tidb_hack::GoCaseCompare;
use tidb_hack::GoToLower;
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;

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
        definitions: &mut [PartitionDefinition],
    ) -> Result<(), tidb_terror::MysqlError> {
        if self.placement_mode_ignore {
            // `removePartitionPlacement`.
            for definition in definitions {
                self.placement_ignored |= definition.placement_policy_ref.take().is_some();
            }
            return Ok(());
        }
        for definition in definitions {
            // Go `checkAndNormalizePlacementPolicy`: `default` removes the placement.
            if definition
                .placement_policy_ref
                .as_ref()
                .is_some_and(|reference| reference.read().name.lowercase() == "default")
            {
                definition.placement_policy_ref = None;
            }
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
fn partition_info_type_none() -> PartitionInfo {
    PartitionInfo {
        partition_type: tidb_ast::PartitionType::NONE,
        enable: true,
        definitions: vec![PartitionDefinition {
            name: CiString::new("pFullTable".to_owned()),
            comment: "Intermediate partition during ALTER TABLE ... PARTITION BY ...".to_owned(),
            ..PartitionDefinition::default()
        }]
        .into(),
        num: 1,
        ..PartitionInfo::default()
    }
}

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `executor.AlterTablePartitioning`.
    pub(super) fn alter_table_partitioning(
        &mut self,
        ident: &Ident,
        partitioning: &tidb_ast::TablePartitioning,
    ) -> ExecutorResult {
        let (schema, stored) = self.get_schema_and_table_by_ident(ident)?;
        {
            let stored = stored.read();
            super::materialized_view::check_base_table_materialized_view_dependency_constraints(
                &stored,
                "ALTER TABLE ... PARTITION BY",
            )?;
            let schema = schema.read();
            let (schema, table) = (schema.name.lowercase(), stored.name.lowercase());
            tidb_ddl_build::ddl_executor::check_system_table_in_next_gen(schema, table, || {
                format!("Change system table '{schema}.{table}' to partitioned table")
            })?;
        }
        let planned = self.plan_reorganization(&stored, |table, ctx, host| {
            tidb_ddl_build::partition_ddl::plan_table_partitioning(
                table,
                ident.schema.original(),
                partitioning,
                ctx,
                host,
            )
        })?;
        let old = partition_info(&stored).unwrap_or_else(partition_info_type_none);
        let mut part_info = planned.stored.expect("ALTER TABLE ... PARTITION BY leaves a partitioning");
        part_info.ddl_type = old.partition_type;
        self.reorganize_partition_job(
            ActionType::ACTION_ALTER_TABLE_PARTITIONING,
            (&schema, &stored),
            planned.interval_rewrite.as_ref(),
            partition_names(&old),
            part_info,
        )?;
        self.append_statistics_outdated("new");
        Ok(())
    }

    /// Go `executor.ReorganizePartitions` for a RANGE or LIST table.
    pub(super) fn reorganize_partitions(
        &mut self,
        ident: &Ident,
        names: &[String],
        definitions: &[tidb_ast::PartitionDefinition],
    ) -> ExecutorResult {
        self.do_reorganize_partitions(ident, |table, ctx, host| {
            tidb_ddl_build::partition_ddl::reorganize_partitions(table, names, definitions, ctx, host)
        })
    }

    /// Go `executor.CoalescePartitions`.
    pub(super) fn coalesce_partitions(&mut self, ident: &Ident, count: u64) -> ExecutorResult {
        self.hash_partition_management(ident, HashPartitionManagement::Coalesce(count))
    }

    /// Go `executor.hashPartitionManagement`: every partition of a HASH or
    /// KEY table is reorganized into the new number of partitions.
    pub(super) fn hash_partition_management(
        &mut self,
        ident: &Ident,
        change: HashPartitionManagement<'_>,
    ) -> ExecutorResult {
        self.do_reorganize_partitions(ident, |table, ctx, host| {
            tidb_ddl_build::partition_ddl::hash_partition_management(table, change, ctx, host)
        })
    }

    /// The part of Go `ReorganizePartitions` its two kinds of table share:
    /// the partitions `plan` replaces and the ones it adds, as one job.
    fn do_reorganize_partitions(
        &mut self,
        ident: &Ident,
        plan: impl FnOnce(
            &PartitionedTable<'_>,
            &tidb_metabuild::Context,
            &mut AdmissionReorgHost,
        ) -> Result<PartitionReorgPlan, tidb_terror::MysqlError>,
    ) -> ExecutorResult {
        let (schema, stored) = self.get_schema_and_table_by_ident(ident)?;
        let planned = self.plan_reorganization(&stored, plan)?;
        let old = partition_info(&stored).expect("a reorganized table is partitioned");
        let part_names = old
            .definitions
            .snapshot()
            .into_iter()
            .filter(|definition| planned.source_ids.contains(&definition.id))
            .map(|definition| definition.name.lowercase().to_owned())
            .collect();
        // Only the definitions the job adds, under the table's scheme.
        let added = planned
            .stored
            .expect("a reorganization leaves a partitioning")
            .definitions;
        let result = self.reorganize_partition_job(
            ActionType::ACTION_REORGANIZE_PARTITION,
            (&schema, &stored),
            planned.interval_rewrite.as_ref(),
            part_names,
            PartitionInfo {
                num: added.snapshot().len() as u64,
                definitions: added,
                ..partition_scheme(&old)
            },
        );
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterReorganizePartition", &mut ());
        result?;
        self.append_statistics_outdated("related");
        Ok(())
    }

    /// Go `executor.RemovePartitioning`: one `CollapsedPartitions` definition
    /// of a NONE-typed partitioning replaces every partition.
    pub(super) fn remove_partitioning(&mut self, ident: &Ident) -> ExecutorResult {
        let (schema, stored) = self.get_schema_and_table_by_ident(ident)?;
        super::materialized_view::check_base_table_materialized_view_dependency_constraints(
            &stored.read(),
            "ALTER TABLE ... REMOVE PARTITIONING",
        )?;
        self.plan_reorganization(&stored, |table, _, _| {
            tidb_ddl_build::partition_ddl::remove_partitioning(table)
        })?;
        let old = partition_info(&stored).expect("REMOVE PARTITIONING needs partitioning");
        self.reorganize_partition_job(
            ActionType::ACTION_REMOVE_PARTITIONING,
            (&schema, &stored),
            None,
            partition_names(&old),
            PartitionInfo {
                partition_type: tidb_ast::PartitionType::NONE,
                num: 1,
                definitions: vec![PartitionDefinition {
                    name: CiString::new("CollapsedPartitions".to_owned()),
                    ..PartitionDefinition::default()
                }]
                .into(),
                ..partition_scheme(&old)
            },
        )
    }

    /// Runs `plan` over the stored table, the note of its placement handling
    /// appended.
    fn plan_reorganization(
        &mut self,
        stored: &GoShared<TableInfo>,
        plan: impl FnOnce(
            &PartitionedTable<'_>,
            &tidb_metabuild::Context,
            &mut AdmissionReorgHost,
        ) -> Result<PartitionReorgPlan, tidb_terror::MysqlError>,
    ) -> ExecutorResult<PartitionReorgPlan> {
        let context = self.context;
        let mut host = AdmissionReorgHost::new(self.snapshot()?, context)?;
        let planned = plan(
            &PartitionedTable::new(&stored.read())?,
            &context.metabuild_context(),
            &mut host,
        )?;
        if let Some(note) = host.placement_note() {
            context.append_sql_warn(note);
        }
        Ok(planned)
    }

    /// The job every partition reorganization ends in; `assignGIDsForJobs`
    /// draws its ids.
    fn reorganize_partition_job(
        &mut self,
        action: ActionType,
        (schema, stored): (&GoShared<DBInfo>, &GoShared<TableInfo>),
        rewrite: Option<&(String, String)>,
        part_names: Vec<String>,
        mut part_info: PartitionInfo,
    ) -> ExecutorResult {
        let mut definitions = part_info.definitions.snapshot();
        for definition in &mut definitions {
            definition.id = 0;
        }
        part_info.definitions = definitions.into();
        part_info.new_table_id = 0;
        let job = {
            let stored = stored.read();
            let mut job = self.table_job(action, schema, &stored);
            job.query = self.rewritten_query(rewrite);
            self.init_job_reorg_meta_from_variables(&mut job, &stored)?;
            job
        };
        self.do_ddl_job2(
            job,
            JobArgsValue::TablePartition(Some(GoShared::new(tidb_model::TablePartitionArgs {
                part_names: GoField::new(GoSharedSlice::from_vec(
                    part_names.into_iter().map(Into::into).collect(),
                )),
                part_info: GoField::new(Some(GoShared::new(part_info))),
                ..tidb_model::TablePartitionArgs::default()
            }))),
        )
    }

    /// Go's warning once a reorganization of the table's partitions is done.
    fn append_statistics_outdated(&self, partitions: &str) {
        self.context.append_warning_parts(
            tidb_errno::errcode::ErrUnknown,
            &format!(
                "The statistics of {partitions} partitions will be outdated after reorganizing partitions. \
                 Please use 'ANALYZE TABLE' statement if you want to update it now"
            ),
        );
    }
}

/// Go `GetPartitionInfo().Clone()`.
fn partition_info(table: &GoShared<TableInfo>) -> Option<PartitionInfo> {
    Some(table.read().get_partition_info()?.read().clone_like_go())
}

/// The names of every partition of `partition`.
fn partition_names(partition: &PartitionInfo) -> Vec<String> {
    partition
        .definitions
        .snapshot()
        .iter()
        .map(|definition| definition.name.lowercase().to_owned())
        .collect()
}

/// The table's partitioning without its definitions, as Go
/// `BuildAddedPartitionInfo` starts from it.
fn partition_scheme(old: &PartitionInfo) -> PartitionInfo {
    PartitionInfo {
        partition_type: old.partition_type,
        expr: old.expr.clone(),
        columns: old.columns.clone(),
        enable: old.enable,
        ..PartitionInfo::default()
    }
}

/// Go `checkReorgPartitionNames`.
fn check_reorg_partition_names(
    partition: &PartitionInfo,
    dropped: &[String],
    part_info: &PartitionInfo,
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

/// Go `resolveIndexGlobal`: whether an index is global after the job, as
/// `UPDATE INDEXES` names it.
fn resolve_index_global(part_info: &PartitionInfo, index: &IndexInfo) -> bool {
    part_info
        .ddl_update_indexes
        .snapshot()
        .into_iter()
        .find(|update| update.index_name.go_equal_fold(index.name.lowercase()))
        .map_or(index.global, |update| update.global)
}

/// Go `partitionIndexRole`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PartitionIndexRole {
    Unchanged,
    /// Replaced by a new one.
    Old,
    New,
}

/// Go `getPartitionIndexRole`: what the reorganization does with the index.
fn get_partition_index_role(part_info: &PartitionInfo, index_id: i64) -> PartitionIndexRole {
    let changed = part_info.ddl_changed_index.as_ref().and_then(|changed| changed.read().get(&index_id).copied());
    match changed {
        None => PartitionIndexRole::Unchanged,
        Some(false) => PartitionIndexRole::Old,
        Some(true) => PartitionIndexRole::New,
    }
}

/// Go `updateReorgPartitionTableInfo`: the job's target partitioning recorded
/// on the table's own; a table without one gets `getPartitionInfoTypeNone`'s.
fn update_reorg_partition_table_info(info: &mut TableInfo, part_info: &PartitionInfo) {
    if info.partition.is_none() {
        let none = partition_info_type_none();
        none.definitions.update(0, |definition| definition.id = info.id);
        info.partition = Some(GoShared::new(none));
    }
    let mut partition = reorganized_partition(info).write();
    partition.new_table_id = part_info.new_table_id;
    partition.ddl_type = part_info.partition_type;
    partition.ddl_expr = part_info.expr.clone();
    partition.ddl_columns = part_info.columns.clone();
}

/// The partitioning a table has while it is reorganized.
fn reorganized_partition(info: &TableInfo) -> &GoShared<PartitionInfo> {
    info.partition.as_ref().expect("updateReorgPartitionTableInfo gives the table a partitioning")
}

/// Moves the job and the table's partitioning to `state`.
fn set_reorganize_partition_state(active: &mut ActiveDdlJob, info: &TableInfo, state: SchemaState) {
    active.job.schema_state = state;
    reorganized_partition(info).write().ddl_state = state;
}

/// Go's `getBackfillProgressByTableID(...).Set(tenths / 10 / MaxUint64)`: the
/// progress of the states before the backfill, which no count of rows reaches.
fn set_reorganize_partition_progress(job: &Job, info: &TableInfo, progress: f64) {
    tidb_metrics::ddl::get_backfill_progress_by_table_id(
        info.id,
        tidb_metrics::ddl::LBL_REORG_PARTITION,
        &job.schema_name.to_string(),
        info.name.original(),
        "",
    )
    .set(progress / u64::MAX as f64);
}

/// Go's `reorgPartRollback*` failpoints: the error the step rolls back with.
fn reorg_part_rollback(path: &str) -> Option<DdlPlanError> {
    tidb_failpoint::eval(path).is_some_and(|val| val.bool()).then(|| injected_error(path))
}

/// Go `onReorganizePartition`.
pub(super) fn on_reorganize_partition(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
    reorg_outcome: Option<&ReorgOutcome>,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_table_partition_args)?;
    txn.set_job_args(&args);
    if active.job.is_rollingback() {
        return super::partition::rollback_like_drop_partition(txn, active);
    }
    let (part_names, mut part_info) = {
        let args = args.read();
        (
            args.part_names.get().snapshot().into_iter().map(|name| name.to_string()).collect::<Vec<_>>(),
            args.part_info.get().map(|info| info.read().clone_like_go()).unwrap_or_default(),
        )
    };
    let mut info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    let write = match active.job.schema_state {
        SchemaState::NONE => {
            // The rules can change after the SQL node checked them for the
            // new key.
            if active.job.type_ == ActionType::ACTION_ALTER_TABLE_PARTITIONING {
                let mut new_info = info.clone_like_go();
                new_info.partition = Some(GoShared::new(part_info.clone_like_go()));
                tidb_ddl_build::storage_class_interval::check_storage_class_rules_for_new_partition_key(
                    &info, &new_info,
                )
                .map_err(|error| cancel_ddl_job(active, DdlPlanError::from_mysql_error(error)))?;
            }
            let rules = prepare_reorganize_partition(txn, catalog, active, &mut info, &part_names, &mut part_info)?;
            set_reorganize_partition_state(active, &info, SchemaState::DELETE_ONLY);
            let mut write = update_version_and_table_info_with_check(txn, active, &mut info, &mut [], true)?;
            if let Some(error) = reorg_part_rollback("github.com/pingcap/tidb/pkg/ddl/reorgPartRollback1") {
                return rollback_reorganize_partition_with_err(txn, active, error);
            }
            (write.placement_bundles, write.label_rules) = rules;
            write
        }
        SchemaState::DELETE_ONLY => {
            if let Err(error) = enable_reorganize_partition_writes(txn, active, &info)? {
                return rollback_reorganize_partition_with_err(txn, active, error);
            }
            set_reorganize_partition_state(active, &info, SchemaState::WRITE_ONLY);
            update_version_and_table_info(txn, active, &mut info, true)?
        }
        SchemaState::WRITE_ONLY => {
            start_reorganize_partition_backfill(&mut active.job, &info);
            set_reorganize_partition_state(active, &info, SchemaState::WRITE_REORGANIZATION);
            update_version_and_table_info(txn, active, &mut info, true)?
        }
        SchemaState::WRITE_REORGANIZATION => {
            match backfill_reorganize_partition(txn, active, &info, &part_names, reorg_outcome)? {
                PartitionReorgWork::Step(step) => return Ok(step),
                PartitionReorgWork::Failed(error) => {
                    return rollback_reorganize_partition_with_err(txn, active, error);
                }
                PartitionReorgWork::Done => {}
            }
            // The copies are done, but other nodes still see the dropping
            // definitions as ordinary ones: one more version of double
            // writes.
            set_reorganize_partition_state(active, &info, SchemaState::DELETE_REORGANIZATION);
            update_version_and_table_info(txn, active, &mut info, true)?
        }
        SchemaState::DELETE_REORGANIZATION => {
            retire_reorganize_partition_indexes(active, &info)?;
            set_reorganize_partition_state(active, &info, SchemaState::PUBLIC);
            update_version_and_table_info(txn, active, &mut info, true)?
        }
        SchemaState::PUBLIC => finish_reorganize_partition(txn, active, info, args, &part_info)?,
        state => {
            return Err(DdlPlanError::from(tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                FormatArg::from("partition"),
                schema_state_arg(state),
            ])))
        }
    };
    Ok(action_step(write))
}

/// Go `prepareReorganizePartition`: the job checked against the table as it is
/// now, and the new partitions and indexes staged in it before nodes delete
/// from them.
fn prepare_reorganize_partition(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
    info: &mut TableInfo,
    part_names: &[String],
    part_info: &mut PartitionInfo,
) -> Result<PartitionRules, DdlPlanError> {
    update_reorg_partition_table_info(info, part_info);
    validate_reorganize_partition(catalog, &active.job, info, part_names, part_info)
        .map_err(|error| cancel_ddl_job(active, error))?;
    let partition = reorganized_partition(info).clone();
    // Both partition sets are staged, the original definitions still visible.
    update_adding_partition_info(part_info, &partition);
    {
        let mut partition = partition.write();
        partition.ddl_action = active.job.type_;
        let (_, dropping) = split_partition_definitions(&partition.definitions, part_names);
        partition.dropping_definitions = dropping.into();
    }
    let adding = partition.read().adding_definitions.snapshot();
    for definition in &adding {
        placement_policy::check_placement_policy_ref_valid_and_can_non_valid_job(
            txn,
            active,
            &definition.placement_policy_ref,
        )?;
    }
    prepare_reorganize_partition_indexes(active, info, part_info)?;
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/reorgPartCancel1").is_some_and(|val| val.bool()) {
        return Err(cancel_ddl_job(active, DdlPlanError::plain_refusal("Injected error by reorgPartCancel1")));
    }
    // Go rolls back instead when a rule was already set, which in this state
    // cancels the job too.
    let rules = apply_reorganize_partition_external_effects(txn, &active.job, info)
        .map_err(|error| cancel_ddl_job(active, error))?;
    // Split the new partitions after validation and before writes begin;
    // `ScatterTable` waits for the scatter.
    if let Some(store) = txn.region_store() {
        crate::pre_split::split_partition_table_region(
            store.as_ref(),
            info,
            &get_partition_ids_from_definitions(&adding),
            crate::pre_split::SCATTER_TABLE,
            &tidb_timeutil::system_location().into(),
            crate::pre_split::SPLIT_REGION_TIMEOUT,
        );
    }
    if active.job.type_ == ActionType::ACTION_REORGANIZE_PARTITION {
        partition.write().set_original_partition_ids();
    }
    set_reorganize_partition_progress(&active.job, info, 0.1);
    Ok(rules)
}

/// Go `applyReorganizePartitionExternalEffects`: the TiFlash rules of the new
/// partitions, the placement bundles and the table's label rule.
fn apply_reorganize_partition_external_effects(
    txn: &mut JobTxn<'_>,
    job: &Job,
    info: &TableInfo,
) -> Result<PartitionRules, DdlPlanError> {
    configure_add_partition_tiflash_rules(info)?;
    apply_add_partition_placement_and_label_rules(txn, job, info)
}

/// Go `validateReorganizePartition`: the statement's checks again over the
/// table the job finds, `part_info`'s definitions as they are evaluated now.
fn validate_reorganize_partition(
    catalog: &SessionExtendedInfoSchema,
    job: &Job,
    info: &TableInfo,
    part_names: &[String],
    part_info: &mut PartitionInfo,
) -> Result<(), DdlPlanError> {
    let schema = job.schema_name.to_string();
    if job.type_ == ActionType::ACTION_ALTER_TABLE_PARTITIONING
        && (info.foreign_keys.iter_deref().any(|fk| fk.read().version >= tidb_model::table::FK_VERSION1)
            || !catalog.get_table_referred_foreign_keys(&schema, info.name.lowercase()).is_empty())
    {
        return Err(DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_FOREIGN_KEY_ON_PARTITIONED.gen_with_stack_by_args(&[]),
        ));
    }
    if info.affinity.is_some() {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL
                .gen_with_stack_by_args(&["REORGANIZE PARTITION of a table with AFFINITY option".into()]),
        ));
    }
    let partition = reorganized_partition(info);
    {
        let current = partition.read();
        // Go's `uint64(partCount)`: a table that lost partitions since the
        // statement can bring the count below zero, which is too many.
        let part_count =
            (part_info.definitions.len() + current.definitions.len()).wrapping_sub(part_names.len());
        check_add_partition_too_many_partitions(part_count)?;
        check_reorg_partition_names(&current, part_names, part_info)?;
    }
    recheck_reorg_partition(
        info,
        &schema,
        job.type_,
        part_names,
        part_info,
        &tidb_metabuild::Context::new([]),
    )
    .map_err(DdlPlanError::from_mysql_error)
}

/// Go `prepareReorganizePartitionIndexes`: every index that is global, or that
/// the new partitioning makes global, gets a copy under a new id, since the
/// entries of the old and the new partitions must coexist until the end.
fn prepare_reorganize_partition_indexes(
    active: &mut ActiveDdlJob,
    info: &mut TableInfo,
    part_info: &PartitionInfo,
) -> Result<(), DdlPlanError> {
    for index in info.indices.iter_deref().collect::<Vec<_>>() {
        let index = index.read();
        // A table without partitions has only local indexes.
        let target_index_is_global = active.job.type_ != ActionType::ACTION_REMOVE_PARTITIONING
            && resolve_index_global(part_info, &index);
        if !index.global && !target_index_is_global {
            continue;
        }
        let includes_all_part_columns =
            tidb_ddl_build::table_partition::check_partition_keys_constraint(part_info, &index.columns, info)
                .map_err(DdlPlanError::from_mysql_error)?;
        // Uniqueness cannot be enforced inside each partition alone.
        if index.unique && !includes_all_part_columns && !target_index_is_global {
            return Err(cancel_ddl_job(
                active,
                tidb_dbterror::ERR_GLOBAL_INDEX_NOT_EXPLICITLY_SET
                    .gen_with_stack_by_args(&[index.name.original().into()]),
            ));
        }
        let mut new_index = index.clone_like_go();
        new_index.state = SchemaState::DELETE_ONLY;
        new_index.global = target_index_is_global;
        new_index.id = allocate_index_id(info);
        set_global_index_version(info, &mut new_index);
        let mut partition = reorganized_partition(info).write();
        let changed = partition.ddl_changed_index.get_or_insert_with(|| GoShared::new(BTreeMap::new()));
        changed.write().extend([(index.id, false), (new_index.id, true)]);
        drop(partition);
        info.indices.push_go(new_index);
    }
    Ok(())
}

/// Go `enableReorganizePartitionWrites`: every node deletes from both partition
/// sets by now, so nodes may insert into both. Waits for the new partitions'
/// TiFlash replicas while they are still mostly empty. `Ok(Err(error))` rolls
/// the job back.
fn enable_reorganize_partition_writes(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    info: &TableInfo,
) -> Result<Result<(), DdlPlanError>, DdlPlanError> {
    let replica = info.tiflash_replica.as_ref().filter(|replica| replica.read().available);
    if let Some(replica) = replica {
        // For available state, the new added partition should wait its replica to
        // be finished, otherwise the query to this partition will be blocked.
        let adding = reorganized_partition(info).read().adding_definitions.snapshot();
        let count = replica.read().count;
        match super::partition::check_partition_replica(count, &adding, txn) {
            Err(error) => return Ok(Err(error)),
            Ok(true) => {
                // The new added partition hasn't been replicated.
                // Do nothing to the job this time, wait next worker round.
                tidb_goruntime::proc::sleep(TIFLASH_CHECK_TIDB_HTTP_API_HALF_INTERVAL);
                // Set the error here which will lead this job exit when it's retry times beyond the limitation.
                return Err(DdlPlanError::plain_refusal("[ddl] add partition wait for tiflash replica to complete"));
            }
            Ok(false) => {}
        }
        // When TiFlash Replica is ready, we must move them into `AvailablePartitionIDs`.
        // Since onUpdateFlashReplicaStatus cannot see the partitions yet (not public)
        let mut replica = replica.write();
        let mut ids = replica.available_partition_ids.iter().copied().collect::<Vec<_>>();
        ids.extend(get_partition_ids_from_definitions(&adding));
        replica.available_partition_ids = ids.into();
    }
    set_index_states(info, |index| {
        (index.state == SchemaState::DELETE_ONLY).then_some(SchemaState::WRITE_ONLY)
    });
    set_reorganize_partition_progress(&active.job, info, 0.2);
    Ok(reorg_part_rollback("github.com/pingcap/tidb/pkg/ddl/reorgPartRollback2").map_or(Ok(()), Err))
}

/// Gives each index `state` answers one for that state.
fn set_index_states(info: &TableInfo, state: impl Fn(&IndexInfo) -> Option<SchemaState>) {
    for index in info.indices.iter_deref() {
        let mut index = index.write();
        if let Some(state) = state(&index) {
            index.state = state;
        }
    }
}

/// Go `startReorganizePartitionBackfill`: every node writes the new partitions
/// before the snapshot the rows are copied from is taken.
fn start_reorganize_partition_backfill(job: &mut Job, info: &TableInfo) {
    job.snapshot_version = 0;
    set_index_states(info, |index| {
        (index.state == SchemaState::WRITE_ONLY).then_some(SchemaState::WRITE_REORGANIZATION)
    });
    set_reorganize_partition_progress(job, info, 0.3);
}

/// Go `backfillReorganizePartition`: the rows copied into the new partitions,
/// then the new definitions and indexes in place of the old, which stay for
/// double writes.
fn backfill_reorganize_partition(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    info: &TableInfo,
    part_names: &[String],
    reorg_outcome: Option<&ReorgOutcome>,
) -> Result<PartitionReorgWork, DdlPlanError> {
    reorg_part_fail(active, "github.com/pingcap/tidb/pkg/ddl/reorgPartFail1")?;
    if let Some(error) = reorg_part_rollback("github.com/pingcap/tidb/pkg/ddl/reorgPartRollback3") {
        return Ok(PartitionReorgWork::Failed(error));
    }
    let work = do_partition_reorg_work(txn, active, info, reorg_outcome)?;
    if !matches!(work, PartitionReorgWork::Done) {
        return Ok(work);
    }
    if let Some(error) = reorg_part_rollback("github.com/pingcap/tidb/pkg/ddl/reorgPartRollback4") {
        return Ok(PartitionReorgWork::Failed(error));
    }
    let mut partition = reorganized_partition(info).write();
    set_index_states(info, |index| match get_partition_index_role(&partition, index.id) {
        // Newly created index, replacing old unique/global index.
        PartitionIndexRole::New => Some(SchemaState::PUBLIC),
        // Not visible any longer, but kept up to date in case of a rollback.
        PartitionIndexRole::Old => Some(SchemaState::WRITE_ONLY),
        PartitionIndexRole::Unchanged => None,
    });
    let replaced = get_replaced_partition_ids(part_names, &partition).map_err(DdlPlanError::from_mysql_error)?;
    let reorganized = get_reorganized_definitions(
        partition.definitions.snapshot(),
        partition.adding_definitions.snapshot(),
        &replaced,
    );
    partition.num = reorganized.len() as u64;
    partition.definitions = reorganized.into();
    if active.job.type_ != ActionType::ACTION_REORGANIZE_PARTITION {
        swap_partitioning(&mut partition);
    }
    drop(partition);
    reorg_part_fail(active, "github.com/pingcap/tidb/pkg/ddl/reorgPartFail2")?;
    Ok(PartitionReorgWork::Done)
}

/// Go's three assignments that exchange a table's partitioning with the one
/// ALTER TABLE ... PARTITION BY or REMOVE PARTITIONING gives it.
fn swap_partitioning(partition: &mut PartitionInfo) {
    std::mem::swap(&mut partition.partition_type, &mut partition.ddl_type);
    std::mem::swap(&mut partition.expr, &mut partition.ddl_expr);
    std::mem::swap(&mut partition.columns, &mut partition.ddl_columns);
}

/// Go `retireReorganizePartitionIndexes`: the replaced indexes only take
/// deletions for one more version, so no node adds an entry behind the delete
/// range that clears them. From public on the job no longer rolls back.
fn retire_reorganize_partition_indexes(active: &mut ActiveDdlJob, info: &TableInfo) -> Result<(), DdlPlanError> {
    let partition = reorganized_partition(info).read();
    set_index_states(info, |index| {
        (get_partition_index_role(&partition, index.id) == PartitionIndexRole::Old)
            .then_some(SchemaState::DELETE_ONLY)
    });
    reorg_part_fail(active, "github.com/pingcap/tidb/pkg/ddl/reorgPartFail3")
}

/// Go `finishReorganizePartition`: the old partitions and indexes leave the
/// table, their ids kept for the delete range, and the job finishes.
fn finish_reorganize_partition(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    mut info: TableInfo,
    args: GoShared<tidb_model::TablePartitionArgs>,
    part_info: &PartitionInfo,
) -> Result<DdlWrite, DdlPlanError> {
    let (dropped, added) = {
        let mut partition = reorganized_partition(&info).write();
        partition.ddl_state = SchemaState::NONE;
        partition.ddl_action = ActionType::ACTION_NONE;
        partition.original_partition_ids_order = Default::default();
        (
            std::mem::take(&mut partition.dropping_definitions).snapshot(),
            std::mem::take(&mut partition.adding_definitions).snapshot(),
        )
    };
    let mut physical_table_ids = get_partition_ids_from_definitions(&dropped);
    let new_partition_ids = get_partition_ids_from_definitions(&part_info.definitions.snapshot());
    remove_replaced_partition_indexes(&mut info, &args);
    reorg_part_fail(active, "github.com/pingcap/tidb/pkg/ddl/reorgPartFail4")?;
    let mut old_table_id = 0;
    if active.job.type_ != ActionType::ACTION_REORGANIZE_PARTITION {
        // The statistics move from the old table id to the new one.
        old_table_id = info.id;
        recreate_table_for_partitioning_change(
            txn,
            &active.job,
            &mut info,
            part_info.new_table_id,
            &mut physical_table_ids,
        )?;
        super::masking_policy::update_masking_policy_table_id(txn, old_table_id, info.id)?;
    }
    // The bundles of the final partitions.
    let bundles = alter_table_partition_bundles(txn, &info, Vec::new())?;
    reorg_part_fail(active, "github.com/pingcap/tidb/pkg/ddl/reorgPartFail5")?;
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/updateVersionAndTableInfoErrInStateDeleteReorganization").is_some() {
        return Err(DdlPlanError::plain_refusal("Injected error in StateDeleteReorganization"));
    }
    {
        let args = args.write();
        args.old_physical_table_ids.set(GoSharedSlice::from_vec(physical_table_ids));
        args.new_partition_ids.set(GoSharedSlice::from_vec(new_partition_ids));
    }
    active.job.schema_state = SchemaState::NONE;
    let mut write = update_version_and_table_info(txn, active, &mut info, true)?;
    write.placement_bundles = bundles;
    let event = new_stats_ddl_event_for_job(active.job.type_, old_table_id, &info, added, dropped)?;
    async_notify_event(txn, event, &active.job, NO_SUB_JOB)?;
    active.job.finish_table_job(
        JobState::DONE,
        SchemaState::NONE,
        write.schema_version,
        Some(GoShared::new(info)),
    );
    // A delete range is enqueued when the job finishes.
    active.job.fill_finished_args(Some(args));
    Ok(write)
}

/// Go `removeReplacedPartitionIndexes`.
fn remove_replaced_partition_indexes(info: &mut TableInfo, args: &GoShared<tidb_model::TablePartitionArgs>) {
    let drop_indices = info
        .indices
        .iter_deref()
        .filter(|index| index.read().state == SchemaState::DELETE_ONLY)
        .collect::<Vec<_>>();
    let args = args.write();
    let mut old_global_indexes = args.old_global_indexes.get().snapshot();
    old_global_indexes.extend(remove_partition_indexes(info, &drop_indices));
    args.old_global_indexes.set(GoSharedSlice::from_vec(old_global_indexes));
}

/// Go `recreateTableForPartitioningChange`: the table under its new id, with
/// its auto-ID counters; the old id joins the ones the delete range clears.
fn recreate_table_for_partitioning_change(
    txn: &mut JobTxn<'_>,
    job: &Job,
    info: &mut TableInfo,
    new_table_id: i64,
    physical_table_ids: &mut Vec<i64>,
) -> Result<(), DdlPlanError> {
    let old_table_id = info.id;
    let meta = txn.meta();
    let meta_error = |error| job_meta_error(&meta, error);
    let auto_ids = meta.auto_ids(job.schema_id, old_table_id).get().map_err(meta_error)?;
    meta.drop_table_or_view(job.schema_id, old_table_id).map_err(meta_error)?;
    info.id = new_table_id;
    // A table without partitions was its own first partition.
    if physical_table_ids.first() != Some(&old_table_id) {
        physical_table_ids.push(old_table_id);
    }
    if job.type_ == ActionType::ACTION_REMOVE_PARTITIONING {
        info.partition = None;
    } else {
        reorganized_partition(info).write().clear_reorg_intermediate_info();
    }
    meta.auto_ids(job.schema_id, info.id).put(auto_ids).map_err(meta_error)?;
    meta.create_table_or_view(job.schema_id, info).map_err(meta_error)
}

/// Go `newStatsDDLEventForJob`.
fn new_stats_ddl_event_for_job(
    job_type: ActionType,
    old_table_id: i64,
    info: &TableInfo,
    added: Vec<PartitionDefinition>,
    dropped: Vec<PartitionDefinition>,
) -> Result<SchemaChangeEvent, DdlPlanError> {
    let info = info.clone_like_go();
    match job_type {
        ActionType::ACTION_REORGANIZE_PARTITION => Ok(SchemaChangeEvent::reorganize_partitions(
            info,
            event_partition_info(added),
            event_partition_info(dropped),
        )),
        ActionType::ACTION_ALTER_TABLE_PARTITIONING => {
            Ok(SchemaChangeEvent::new_add_partitioning_event(old_table_id, info, event_partition_info(added)))
        }
        ActionType::ACTION_REMOVE_PARTITIONING => {
            Ok(SchemaChangeEvent::remove_partitioning(old_table_id, info, event_partition_info(dropped)))
        }
        _ => Err(DdlPlanError::plain_refusal(format!("unknown job type: {job_type}"))),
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
    let ids = |definitions: &GoSharedSlice<PartitionDefinition>| {
        definitions
            .snapshot()
            .iter()
            .map(|definition| definition.id)
            .collect::<Vec<_>>()
    };
    match phase {
        PartitionReorgPhase::CopyRows => (ids(&partition.dropping_definitions), Vec::new()),
        // Every index but the replaced ones and a
        // clustered PRIMARY KEY: "A clustered PRIMARY KEY has no index KV of
        // its own, the record written by the data copy phase is the index."
        PartitionReorgPhase::AddingIndexes => (
            ids(&partition.adding_definitions),
            info.indices
                .iter_deref()
                .filter(|index| !(index.read().primary && info.has_clustered_index()))
                .map(|index| index.read().id)
                .filter(|id| get_partition_index_role(&partition, *id) != PartitionIndexRole::Old)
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
    active: &mut ActiveDdlJob,
    info: &TableInfo,
    outcome: Option<&ReorgOutcome>,
) -> Result<PartitionReorgWork, DdlPlanError> {
    // Go's `job.ReorgMeta.ReorgTp = model.ReorgTypeTxn`.
    if let Some(meta) = &active.job.reorg_meta {
        meta.write().reorg_type = tidb_model::ReorgType::TXN;
    }
    let request = |active: &ActiveDdlJob,
                   phase: PartitionReorgPhase,
                   stage: ReorgStageRequest| {
        let (physical_ids, index_ids) = phase_scope(info, phase);
        AddIndexReorg {
            job_id: active.job.id,
            schema_name: active.job.schema_name.clone(),
            query: active.job.query.clone(),
            priority: active.job.priority,
            stage,
            table: Box::new(info.clone_like_go()),
            index_ids,
            merging: false,
            physical_ids,
            batch_size: job_batch_size(&active.job),
            concurrency: job_concurrency(&active.job),
            session_vars: ReorgSessionVars::of_job(&active.job),
            row_count: active.job.row_count,
            column: None,
            sub_job: reorg_sub_job(&active.job),
            clean_up_global_index: false,
            partition_phase: Some(phase),
            schema_id: active.job.schema_id,
            metric: crate::backfill_metrics::JobMetricInfo::of(&active.job),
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
    let start_from = |active: &mut ActiveDdlJob,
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
        Some((ReorgResult::StepError(error), _)) => Err(error.clone()),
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
        Some((ReorgResult::Failed { error, rows }, _)) => {
            active.job.row_count = *rows;
            if crate::real_tikv_ddl::is_txn_retryable_job_error(error) {
                return Err(error.clone());
            }
            tidb_ddl_logutil::ddl_logger().warn(
                "reorg partition job failed, convert job to rollback",
                &[
                    tidb_log::Field::string("job", active.job.to_string()),
                    tidb_logutil::zap_error(error),
                ],
            );
            Ok(PartitionReorgWork::Failed(error.clone()))
        }
        Some((ReorgResult::Checked(_) | ReorgResult::AutoPaused { .. } | ReorgResult::Built(_), _)) => Err(DdlPlanError::Encode(
            "a partition reorganization got a check's outcome".to_owned(),
        )),
    }
}

/// Go's `reorgPartFail*` failpoints: "Failures will retry, then do
/// rollback" -- the error counts half the error limit.
fn reorg_part_fail(active: &mut ActiveDdlJob, path: &str) -> Result<(), DdlPlanError> {
    if !tidb_failpoint::eval(path).is_some_and(|val| val.bool()) {
        return Ok(());
    }
    active.job.error_count += tidb_vardef::ddl_error_count_limit() / 2;
    Err(injected_error(path))
}

/// `Injected error by <failpoint>`.
fn injected_error(path: &str) -> DdlPlanError {
    let name = path.rsplit('/').next().unwrap_or(path);
    DdlPlanError::plain_refusal(format!("Injected error by {name}"))
}

/// Go `rollbackReorganizePartitionWithErr`.
fn rollback_reorganize_partition_with_err(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    otherwise_err: DdlPlanError,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    if active.job.schema_state == SchemaState::NONE {
        return Err(cancel_ddl_job(active, otherwise_err));
    }
    let info = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    convert_reorg_partition_job_2_rollback_job(txn, active, otherwise_err, info)
}

/// Go `restoreOriginalPartitionDefinitions`: the original partitions in their
/// original order, which for a LIST table only the recorded ids give. A new
/// partition may have the name of an old one, so they are matched by id.
fn restore_original_partition_definitions(
    original_ids: &[i64],
    current: &[PartitionDefinition],
    dropping: &[PartitionDefinition],
) -> Result<Vec<PartitionDefinition>, DdlPlanError> {
    original_ids
        .iter()
        .map(|id| {
            dropping
                .iter()
                .chain(current)
                .find(|definition| definition.id == *id)
                .map(PartitionDefinition::clone_like_go)
                .ok_or_else(|| {
                    DdlPlanError::plain_refusal(format!(
                        "Internal error, failed to find original partition definitions: missing partition ID {id}"
                    ))
                })
        })
        .collect()
}

/// Go `convertReorgPartitionJob2RollbackJob`: the job turns to roll back, the
/// adding partitions to be dropped by `rollbackLikeDropPartition`.
fn convert_reorg_partition_job_2_rollback_job(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    otherwise_err: DdlPlanError,
    mut info: TableInfo,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let shared = reorganized_partition(&info).clone();
    let mut partition = shared.write();
    let part_names = partition
        .adding_definitions
        .snapshot()
        .iter()
        .map(|definition| definition.name.lowercase().into())
        .collect::<Vec<_>>();
    let new_is_public = partition.ddl_state == SchemaState::DELETE_REORGANIZATION;
    set_index_states(&info, |index| match get_partition_index_role(&partition, index.id) {
        PartitionIndexRole::Old if new_is_public => Some(SchemaState::PUBLIC),
        // A copy may be public in delete reorganization, so it keeps taking
        // writes for one more schema version; `rollbackLikeDropPartition` then
        // moves it to delete only and removes it. A copy still in delete only
        // never took writes and stays as is.
        PartitionIndexRole::New if index.state != SchemaState::DELETE_ONLY => Some(SchemaState::WRITE_ONLY),
        _ => None,
    });
    if new_is_public {
        // The old partitions are still double written: back to them.
        if active.job.type_ == ActionType::ACTION_REORGANIZE_PARTITION {
            let restored = restore_original_partition_definitions(
                &partition.original_partition_ids_order.snapshot(),
                &partition.definitions.snapshot(),
                &partition.dropping_definitions.snapshot(),
            )?;
            partition.definitions = restored.into();
        } else {
            swap_partitioning(&mut partition);
            partition.definitions = partition.dropping_definitions.clone();
        }
        partition.num = partition.definitions.len() as u64;
        // One state back: other sessions may see the new partitions.
        active.job.schema_state = SchemaState::WRITE_REORGANIZATION;
        partition.ddl_state = SchemaState::WRITE_REORGANIZATION;
    }
    drop(partition);
    let args = job_args(active, tidb_model::get_table_partition_args)?;
    args.read().part_names.set(GoSharedSlice::from_vec(part_names));
    active.job.fill_args(Some(args));
    let write = update_version_and_table_info(txn, active, &mut info, true)?;
    active.job.state = JobState::ROLLINGBACK;
    super::step_savepoint::keep_rollback_transition(txn, write.schema_version);
    Ok(PersistedDdlActionStep {
        write,
        update_raw_args: true,
        run_error: Some(otherwise_err),
        reorg: None,
    })
}

/// Go `onRollbackReorganizePartition`: past public the old indexes are being
/// destroyed, so the job rolls on.
pub(super) fn on_rollback_reorganize_partition(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_table_partition_args)?;
    if active.job.schema_state == SchemaState::PUBLIC {
        active.job.state = JobState::RUNNING;
        return Ok(job_control_step(&active.job));
    }
    txn.set_job_args(&args);
    rollback_reorganize_partition_with_err(txn, active, DdlPlanError::from(
            tidb_dbterror::ERR_CANCELLED_DDL_JOB
                .generate(tidb_errno::errname::ErrCancelledDDLJob.raw),
        ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table_info(sql: &str) -> TableInfo {
        let tidb_ast::Stmt::Ddl(ddl) = tidb_parser::parse(sql).unwrap() else { panic!("{sql} is DDL") };
        let tidb_ast::DdlStmt::CreateTable(create) = ddl.as_ref() else { panic!("{sql} creates a table") };
        tidb_ddl_build::table_info_build::build_table_info_from_ast(
            create,
            "utf8mb4",
            "utf8mb4_bin",
            &tidb_metabuild::Context::new([]),
            false,
        )
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"))
    }

    fn job(action: ActionType) -> ActiveDdlJob {
        let mut job = Job::default();
        job.type_ = action;
        ActiveDdlJob::from_job(job)
    }

    /// The index can have changed since the statement was admitted. A unique
    /// index that is to be LOCAL without every partition column could not keep
    /// its rows unique, so the owner refuses it.
    #[test]
    fn a_unique_index_without_the_partition_columns_must_be_global() {
        let hash_a = |global| PartitionInfo {
            partition_type: tidb_ast::PartitionType::HASH,
            expr: "`a`".to_owned(),
            enable: true,
            ddl_update_indexes: vec![tidb_model::partition::UpdateIndexInfo {
                index_name: "UK".to_owned(),
                global,
            }]
            .into(),
            ..PartitionInfo::default()
        };
        let table = |key: &str| {
            let mut info = table_info(&format!(
                "create table t (a int, b int, unique key uk({key}) global) partition by hash(a + b) partitions 2"
            ));
            info.max_index_id = 1;
            info
        };
        let states = |info: &TableInfo| {
            let partition = reorganized_partition(info).read();
            info.indices
                .iter_deref()
                .map(|index| {
                    let index = index.read();
                    (index.id, index.state, index.global, get_partition_index_role(&partition, index.id))
                })
                .collect::<Vec<_>>()
        };

        let mut info = table("b");
        let before = states(&info);
        let mut active = job(ActionType::ACTION_ALTER_TABLE_PARTITIONING);
        let error = prepare_reorganize_partition_indexes(&mut active, &mut info, &hash_a(false)).unwrap_err();
        assert!(error.to_string().contains("Global Index is needed for index 'uk'"), "{error}");
        assert_eq!(active.job.state, JobState::CANCELLED);
        assert_eq!(states(&info), before);

        for (action, key, part_info, global) in [
            (ActionType::ACTION_ALTER_TABLE_PARTITIONING, "b", hash_a(true), true),
            (ActionType::ACTION_ALTER_TABLE_PARTITIONING, "a, b", hash_a(false), false),
            (ActionType::ACTION_REMOVE_PARTITIONING, "b", PartitionInfo::default(), false),
        ] {
            let mut info = table(key);
            prepare_reorganize_partition_indexes(&mut job(action), &mut info, &part_info).unwrap();
            assert_eq!(
                states(&info),
                [
                    (1, SchemaState::PUBLIC, true, PartitionIndexRole::Old),
                    (2, SchemaState::DELETE_ONLY, global, PartitionIndexRole::New),
                ],
                "{action} {key}"
            );
        }
    }

    fn definition(id: i64, name: &str, value: &str) -> PartitionDefinition {
        PartitionDefinition {
            id,
            name: CiString::new(name.to_owned()),
            in_values: vec![vec![value.to_owned()].into()].into(),
            ..PartitionDefinition::default()
        }
    }

    /// Go `TestRestoreOriginalPartitionDefinitions`.
    #[test]
    fn test_restore_original_partition_definitions() {
        let current = [
            definition(100, "p1", "10"),
            definition(10, "p0", "0"),
            definition(30, "p2", "2"),
            definition(101, "p3", "30"),
            definition(50, "p4", "4"),
            definition(102, "p5", "50"),
        ];
        let dropping = [definition(20, "p1", "1"), definition(40, "p3", "3")];
        let restored = restore_original_partition_definitions(&[10, 20, 30, 40, 50], &current, &dropping).unwrap();
        let restored = restored
            .iter()
            .map(|def| (def.id, def.name.lowercase().to_owned(), def.in_values.snapshot()[0].snapshot()))
            .collect::<Vec<_>>();
        let expected = [(10, "p0", "0"), (20, "p1", "1"), (30, "p2", "2"), (40, "p3", "3"), (50, "p4", "4")]
            .map(|(id, name, value)| (id, name.to_owned(), vec![value.to_owned()]));
        assert_eq!(restored, expected);

        let error =
            restore_original_partition_definitions(&[1, 2, 3], &[definition(1, "", "")], &[definition(3, "", "")])
                .unwrap_err();
        assert!(error.to_string().contains("missing partition ID 2"), "{error}");
    }
}
