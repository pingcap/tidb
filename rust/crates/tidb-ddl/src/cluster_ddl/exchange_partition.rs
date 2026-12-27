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

//! EXCHANGE PARTITION as Go runs it: the executor's
//! `ExchangeTablePartition` checks the two tables and queues one job on the
//! standalone table; the owner's `onExchangeTablePartition` first marks the
//! standalone table (`ExchangePartitionInfo`, a schema version during which
//! its writes must fit the partition), then, after the optional row
//! validation, swaps the partition's and the table's physical ids.

use super::add_index::{action_step, AddIndexReorg, ReorgOutcome};
use super::add_index::{ReorgResult, ReorgStageRequest};
use super::executor_alter::{Executor, ExecutorResult};
use super::table::job_args;
use super::*;
use crate::executor::ExecutorStore;
use tidb_model::Ident;

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `executor.ExchangeTablePartition`.
    pub(super) fn exchange_table_partition(
        &mut self,
        ident: &Ident,
        partition: &str,
        standalone_ident: &Ident,
        with_validation: bool,
    ) -> ExecutorResult {
        let (partitioned_schema, partitioned) = self.get_schema_and_table_by_ident(ident)?;
        let (standalone_schema, standalone) = self.get_schema_and_table_by_ident(standalone_ident)?;
        let partition_name = partition.go_to_lower();
        let (mut job, args) = {
            let (partitioned, standalone) = (partitioned.read(), standalone.read());
            // Go: Classic also uses reserved IDs for DDL system tables.
            let standalone_schema_name = standalone_ident.schema.lowercase();
            if tidb_metadef::is_reserved_id(standalone.id)
                || tidb_ddl_build::ddl_executor::is_system_table_in_next_gen(
                    standalone_schema_name,
                    standalone.name.lowercase(),
                )
            {
                return Err(tidb_dbterror::ERR_FORBIDDEN_DDL
                    .fast_gen_by_args(&[format!(
                        "Exchange partition on system table '{standalone_schema_name}.{}'",
                        standalone.name.lowercase()
                    )
                    .into()])
                    .into());
            }
            check_exchange_partition(&partitioned, &standalone)?;
            // Go `tables.FindPartitionByName`.
            let partition_id = partitioned
                .get_partition_info()
                .and_then(|info| {
                    info.read()
                        .definitions
                        .snapshot()
                        .into_iter()
                        .find(|definition| definition.name.lowercase() == partition_name)
                        .map(|definition| definition.id)
                })
                .ok_or_else(|| {
                    exchange_refusal(
                        &tidb_table::table_errors::ERR_UNKNOWN_PARTITION,
                        format!(
                            "Unknown partition '{partition_name}' in table '{}'",
                            partitioned.name.original()
                        ),
                    )
                })?;
            check_exchange_partition_table_def_compatible(&partitioned, &standalone)?;
            (
                self.table_job(ActionType::ACTION_EXCHANGE_TABLE_PARTITION, &standalone_schema, &standalone),
                tidb_model::ExchangeTablePartitionArgs {
                    partition_id: GoField::new(partition_id),
                    partitioned_table_schema_id: GoField::new(partitioned_schema.read().id),
                    partitioned_table_id: GoField::new(partitioned.id),
                    partition_name: GoField::new(partition_name.into()),
                    with_validation: GoField::new(with_validation),
                },
            )
        };
        job.involving_schema_info = GoSharedSlice::from_vec(vec![
            tidb_model::InvolvingSchemaInfo {
                database: ident.schema.lowercase().to_owned().into(),
                table: partitioned.read().name.lowercase().to_owned().into(),
                ..tidb_model::InvolvingSchemaInfo::default()
            },
            tidb_model::InvolvingSchemaInfo {
                database: job.schema_name.clone(),
                table: job.table_name.clone(),
                ..tidb_model::InvolvingSchemaInfo::default()
            },
        ]);
        self.do_ddl_job2(job, JobArgsValue::ExchangeTablePartition(Some(GoShared::new(args))))?;
        self.context.append_warning_parts(
            tidb_errno::errcode::ErrUnknown,
            "after the exchange, please analyze related table of the exchange to update statistics",
        );
        Ok(())
    }
}

struct ExchangeArgs {
    partition_id: i64,
    pt_schema_id: i64,
    pt_table_id: i64,
    partition_name: String,
    with_validation: bool,
}

fn exchange_args(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<
    (
        GoShared<tidb_model::ExchangeTablePartitionArgs>,
        ExchangeArgs,
    ),
    DdlPlanError,
> {
    let args = job_args(active, tidb_model::get_exchange_table_partition_args)?;
    let read = {
        let args = args.read();
        ExchangeArgs {
            partition_id: args.partition_id.get(),
            pt_schema_id: args.partitioned_table_schema_id.get(),
            pt_table_id: args.partitioned_table_id.get(),
            partition_name: args.partition_name.get().to_string(),
            with_validation: args.with_validation.get(),
        }
    };
    Ok((args, read))
}

/// Go `checkExchangePartitionPlacementPolicy`: the standalone table's policy
/// and the partition's effective one (its own, else the table's) must both be
/// unset or name the same policy.
fn check_exchange_partition_placement_policy<S: MetaSnapshot>(
    snapshot: &mut S,
    standalone: Option<&GoShared<tidb_model::PolicyRefInfo>>,
    partitioned: Option<&GoShared<tidb_model::PolicyRefInfo>>,
    partition: Option<&GoShared<tidb_model::PolicyRefInfo>>,
) -> Result<(), DdlPlanError> {
    let different = || {
        exchange_refusal(
            &tidb_dbterror::ERR_TABLES_DIFFERENT_METADATA,
            "Tables have different definitions",
        )
    };
    let partition = partition.or(partitioned);
    let (standalone, partition) = match (standalone, partition) {
        (None, None) => return Ok(()),
        (Some(standalone), Some(partition)) => (standalone, partition),
        _ => return Err(different()),
    };
    let policies = load_policies(snapshot)?;
    let name = |reference: &GoShared<tidb_model::PolicyRefInfo>| {
        let id = reference.read().id;
        policies
            .policies
            .iter()
            .find(|policy| policy.id == id)
            .map(|policy| policy.name.lowercase().to_owned())
    };
    match (name(standalone), name(partition)) {
        (None, None) => Ok(()),
        (Some(left), Some(right)) if left == right => Ok(()),
        _ => Err(different()),
    }
}

/// The schema diff of an exchange step (Go
/// `SetSchemaDiffForExchangeTablePartition`).
fn exchange_diff(
    active: &tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    args: &ExchangeArgs,
    partitioned_written: bool,
    diff: &mut SchemaDiff,
) {
    diff.old_table_id = active.job.table_id;
    diff.old_schema_id = active.job.schema_id;
    let mut affected = tidb_model::AffectedOption {
        table_id: args.pt_table_id,
        ..tidb_model::AffectedOption::default()
    };
    if active.job.state == JobState::ROLLBACK_DONE || active.job.schema_state != SchemaState::PUBLIC
    {
        // Only the standalone table's ExchangePartitionInfo changed.
        diff.table_id = active.job.table_id;
        affected.schema_id = active.job.schema_id;
        // The partitioned table is reloaded too when it was written.
        if partitioned_written {
            affected.old_schema_id = args.pt_schema_id;
        }
    } else {
        diff.table_id = args.partition_id;
        affected.schema_id = args.pt_schema_id;
    }
    diff.affected_options = vec![affected].into();
}

fn changed_partition_fields(job: &Job, def_id: i64, actual_id: i64) -> [tidb_log::Field; 3] {
    [
        tidb_log::Field::string("job", job.to_string()),
        tidb_log::Field::new("defID", tidb_log::Value::I64(def_id)),
        tidb_log::Field::new("partDef.ID", tidb_log::Value::I64(actual_id)),
    ]
}

/// Go `updateVersionAndTableInfo` over the standalone table and, when
/// given, the partitioned one (`multiInfos`).
fn exchange_step(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    args: &ExchangeArgs,
    standalone: &mut TableInfo,
    partitioned: Option<&mut TableInfo>,
) -> Result<DdlWrite, DdlPlanError> {
    let mut diff = SchemaDiff {
        action_type: active.job.type_,
        schema_id: active.job.schema_id,
        ..SchemaDiff::default()
    };
    exchange_diff(active, args, partitioned.is_some(), &mut diff);
    let write = schema_version_write(txn, active, diff, Vec::new())?;
    let meta = txn.meta();
    let meta_error = |error| job_meta_error(&meta, error);
    // Go `updateTable` leaves `UpdateTS` alone under EXCHANGE PARTITION
    // (`needUpdateTs`).
    meta.update_table(active.job.schema_id, standalone).map_err(meta_error)?;
    if let Some(partitioned) = partitioned {
        meta.update_table(args.pt_schema_id, partitioned).map_err(meta_error)?;
    }
    Ok(write)
}

/// Go `onExchangeTablePartition`.
pub(super) fn on_exchange_table_partition(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    reorg_outcome: Option<&ReorgOutcome>,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let (raw_args, args) = exchange_args(active)?;
    check_schema_exist_and_cancel_not_exist_job(txn, active)?;
    if job_schema(txn, args.pt_schema_id)?.is_none() {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_dbterror::CLASS_SCHEMA
                    .new_std(tidb_errno::errcode::ErrBadDB)
                    .generate(format!(
                        "Unknown database '(Schema ID {})'",
                        args.pt_schema_id
                    )),
            ),
        ));
    }
    let mut standalone = checked_job_table(txn, active, true)?.read().clone();
    if active.job.is_rollingback() {
        return rollback_exchange_table_partition(txn, active, &args, standalone);
    }
    let Some(partitioned) = stored_table_by_ids(txn, args.pt_schema_id, args.pt_table_id)?
    else {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_dbterror::CLASS_SCHEMA
                    .new_std(tidb_errno::errcode::ErrNoSuchTable)
                    .generate(format!(
                        "Table '(Schema ID {}).(Table ID {})' doesn't exist",
                        args.pt_schema_id, args.pt_table_id
                    )),
            ),
        ));
    };
    let mut partitioned = partitioned.read().clone();
    // Go `getPartitionDef`.
    let Some(definition) = partitioned.get_partition_info().and_then(|info| {
        info.read()
            .definitions
            .snapshot()
            .into_iter()
            .find(|definition| definition.name.lowercase() == args.partition_name)
    }) else {
        return Err(exchange_refusal(
            &tidb_table::table_errors::ERR_UNKNOWN_PARTITION,
            format!(
                "Unknown partition '{}' in table '{}'",
                args.partition_name,
                partitioned.name.original()
            ),
        ));
    };
    if active.job.schema_state == SchemaState::NONE {
        if partitioned.state != SchemaState::PUBLIC {
            return Err(cancel_ddl_job(
                active,
                DdlPlanError::from(tidb_dbterror::ERR_INVALID_DDL_STATE.generate(format!(
                    "table {} is not in public, but {}",
                    partitioned.name, partitioned.state
                ))),
            ));
        }
        check_exchange_partition(&partitioned, &standalone)
            .and_then(|()| check_exchange_partition_table_def_compatible(&partitioned, &standalone))
            .and_then(|()| {
                check_exchange_partition_placement_policy(
                    txn,
                    standalone.placement_policy_ref.as_ref(),
                    partitioned.placement_policy_ref.as_ref(),
                    definition.placement_policy_ref.as_ref(),
                )
            })
            .map_err(|error| cancel_ddl_job(active, error))?;
        let mut args = args;
        if args.partition_id != definition.id {
            tidb_ddl_logutil::ddl_logger().info(
                "Exchange partition id changed, updating to actual id",
                &changed_partition_fields(&active.job, args.partition_id, definition.id),
            );
            args.partition_id = definition.id;
            raw_args.read().partition_id.set(definition.id);
            active.job.fill_args(Some(raw_args));
        }
        // The partitioned table carries the info only when the standalone
        // table has CHECK constraints its rows must meet.
        let constrained = !standalone.constraints.is_empty();
        if constrained {
            partitioned.exchange_partition_info =
                Some(GoShared::new(tidb_model::table::ExchangePartitionInfo {
                    exchange_partition_table_id: standalone.id,
                    exchange_partition_def_id: args.partition_id,
                    ..tidb_model::table::ExchangePartitionInfo::default()
                }));
        }
        standalone.exchange_partition_info =
            Some(GoShared::new(tidb_model::table::ExchangePartitionInfo {
                exchange_partition_table_id: args.pt_table_id,
                exchange_partition_def_id: args.partition_id,
                ..tidb_model::table::ExchangePartitionInfo::default()
            }));
        active.job.schema_state = SchemaState::WRITE_ONLY;
        if let Some(partition) = &partitioned.partition {
            let mut partition = partition.write();
            partition.ddl_state = SchemaState::WRITE_ONLY;
            partition.ddl_action = active.job.type_;
        }
        // `updateVersionAndTableInfoWithCheck`.
        check_table_info_or_cancel(active, &mut standalone)?;
        if constrained {
            check_table_info_or_cancel(active, &mut partitioned)?;
        }
        let write = exchange_step(
            txn,
            active,
            &args,
            &mut standalone,
            constrained.then_some(&mut partitioned),
        )?;
        return Ok(action_step(write));
    }
    // The standalone table restricts its writes from here on: a failure
    // rolls that back rather than cancelling.
    // Go `delayForAsyncCommit`, once per visit of this state.
    if reorg_outcome.filter(|outcome| outcome.job_id == active.job.id).is_none() {
        crate::delay_for_async_commit();
    }
    let mut args = args;
    if args.partition_id != definition.id {
        // The earlier state updated it: should never happen.
        tidb_ddl_logutil::ddl_logger().error(
            "Exchange partition id changed, updating to actual id",
            &changed_partition_fields(&active.job, args.partition_id, definition.id),
        );
        args.partition_id = definition.id;
        raw_args.read().partition_id.set(definition.id);
        active.job.fill_args(Some(raw_args));
    }
    if args.with_validation {
        // Go `checkExchangePartitionRecordValidation`, run by the owner
        // between steps.
        let outcome = reorg_outcome.filter(|outcome| outcome.job_id == active.job.id);
        match outcome.map(|outcome| &outcome.result) {
            None => {
                let mut schema_name = |id: i64| -> Result<String, DdlPlanError> {
                    Ok(job_schema(txn, id)?
                        .map(|database| database.read().name.lowercase().to_owned())
                        .unwrap_or_default())
                };
                let check = ExchangePartitionValidation {
                    partitioned: Box::new(partitioned.clone_like_go()),
                    standalone: Box::new(standalone.clone_like_go()),
                    partitioned_schema: schema_name(args.pt_schema_id)?,
                    standalone_schema: schema_name(active.job.schema_id)?,
                    partition_name: args.partition_name.clone(),
                    check_constraints: tidb_vardef::ENABLE_CHECK_CONSTRAINT
                        .load(std::sync::atomic::Ordering::Relaxed),
                };
                return Ok(PersistedDdlActionStep {
                    write: job_only_write(active.job.id, Vec::new()),
                    update_raw_args: false,
                    run_error: None,
                    reorg: Some(AddIndexReorg {
                        job_id: active.job.id,
                        schema_name: active.job.schema_name.clone(),
                        query: active.job.query.clone(),
                        priority: active.job.priority,
                        stage: ReorgStageRequest::CheckExchangePartition(Box::new(check)),
                        table: Box::new(standalone.clone_like_go()),
                        index_ids: Vec::new(),
                        merging: false,
                        physical_ids: Vec::new(),
                        batch_size: 0,
                        concurrency: 1,
                        session_vars: tidb_ddl_build::session_pool::ReorgSessionVars::of_job(&active.job),
                        row_count: active.job.row_count,
                        column: None,
                        sub_job: None,
                        clean_up_global_index: false,
                        partition_phase: None,
                        schema_id: active.job.schema_id,
                        metric: crate::backfill_metrics::JobMetricInfo::of(&active.job),
                    }),
                });
            }
            Some(ReorgResult::Checked(Some(error))) => {
                active.job.state = JobState::ROLLINGBACK;
                return Ok(PersistedDdlActionStep {
                    write: job_only_write(active.job.id, Vec::new()),
                    update_raw_args: false,
                    run_error: Some(reorg_failure(error.code, &error.message, error.identity)),
                    reorg: None,
                });
            }
            Some(ReorgResult::Checked(None)) => {}
            Some(_) => {
                return Err(DdlPlanError::Encode(
                    "an exchange validation got a reorganization's outcome".to_owned(),
                ))
            }
        }
    }
    let database_id = active.job.schema_id;
    let original_standalone_id = standalone.id;
    let original_partition_id = definition.id;
    // Go: both tables' auto-ID groups, read before the standalone table is
    // dropped; each table takes the larger of each counter after.
    let (partitioned_auto_ids, standalone_auto_ids) = {
        let meta = txn.meta();
        let meta_error = |error| job_meta_error(&meta, error);
        (
            meta.auto_ids(args.pt_schema_id, partitioned.id).get().map_err(meta_error)?,
            meta.auto_ids(database_id, original_standalone_id).get().map_err(meta_error)?,
        )
    };
    if let Some(replica) = &partitioned.tiflash_replica {
        let mut replica = replica.write();
        let mut ids = replica
            .available_partition_ids
            .iter()
            .copied()
            .collect::<Vec<_>>();
        if let Some(id) = ids.iter_mut().find(|id| **id == original_partition_id) {
            *id = original_standalone_id;
        }
        replica.available_partition_ids = ids.into();
    }
    let original_standalone = standalone.clone_like_go();
    partitioned.exchange_partition_info = None;
    let exchanged_definition = {
        let partition = partitioned
            .partition
            .as_ref()
            .expect("checked partitioned above");
        let mut partition = partition.write();
        let mut definitions = partition.definitions.snapshot();
        let exchanged = definitions
            .iter_mut()
            .find(|definition| definition.id == original_partition_id)
            .expect("the partition was found above");
        exchanged.id = original_standalone_id;
        let exchanged = exchanged.clone_like_go();
        partition.definitions = definitions.into();
        partition.ddl_state = SchemaState::NONE;
        partition.ddl_action = ActionType::ACTION_NONE;
        exchanged
    };
    standalone.id = original_partition_id;
    // Go master `updateMaskingPolicyTableID` (ff28966df44): the standalone
    // table's policies follow it to its new id.
    super::masking_policy::update_masking_policy_table_id(txn, original_standalone_id, standalone.id)?;
    standalone.exchange_partition_info = None;
    // Row and index keys carry column and index ids: dropped columns' values
    // stay in the rows, and dropped indexes' keys in the physical table, which
    // moves. The standalone table takes the partition's old counters; the
    // partitioned one keeps its other partitions, so its counters cover both.
    // Foreign key and constraint ids are no part of a key.
    let exchange_max_id = |partitioned: &mut i64, standalone: &mut i64| {
        (*partitioned, *standalone) = ((*partitioned).max(*standalone), *partitioned);
    };
    exchange_max_id(&mut partitioned.max_column_id, &mut standalone.max_column_id);
    exchange_max_id(&mut partitioned.max_index_id, &mut standalone.max_index_id);
    {
        // Go: `DropTableOrView` of the standalone table under its old id,
        // `UpdateTable` of the partitioned one, `CreateTableOrView` of the
        // standalone table under the partition's id, then both tables'
        // auto-ID groups.
        let meta = txn.meta();
        let meta_error = |error| job_meta_error(&meta, error);
        meta.drop_table_or_view(database_id, original_standalone_id).map_err(meta_error)?;
        meta.update_table(args.pt_schema_id, &mut partitioned).map_err(meta_error)?;
        meta.create_table_or_view(database_id, &standalone).map_err(meta_error)?;
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/exchangePartitionErr").is_some_and(|val| val.bool()) {
            return Err(DdlPlanError::plain_refusal("occur an error after updating partition id"));
        }
        let auto_ids = tidb_meta::transaction::AutoIdGroup {
            row_id: partitioned_auto_ids.row_id.max(standalone_auto_ids.row_id),
            increment_id: partitioned_auto_ids
                .increment_id
                .max(standalone_auto_ids.increment_id),
            random_id: partitioned_auto_ids.random_id.max(standalone_auto_ids.random_id),
        };
        meta.auto_ids(args.pt_schema_id, partitioned.id).put(auto_ids).map_err(meta_error)?;
        meta.auto_ids(database_id, standalone.id).put(auto_ids).map_err(meta_error)?;
    }
    // Go: another of the worker's sessions writes the partitioned table
    // while this step's transaction is open.
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/exchangePartitionAutoID").is_some_and(|val| val.bool()) {
        let pool = txn.session().pool;
        let se = pool.get().map_err(|error| DdlPlanError::plain_refusal(error.message))?;
        let kctx = tikv_client::util::with_internal_source_type(
            &tikv_client::trace::TraceContext::new(),
            tidb_kv::INTERNAL_TXN_DDL,
        );
        se.get_restricted_sql_executor()
            .exec_restricted_sql(
                &kctx,
                &[std::sync::Arc::new(tidb_sqlexec::exec_option_use_cur_session)],
                "insert ignore into test.pt values (40000000)",
                &[],
            )
            .map_err(|error| DdlPlanError::plain_refusal(error.to_string()))?;
    }
    // `bundlesForExchangeTablePartition`: the table, the exchanged
    // partition and the standalone table under their new ids; the side that
    // lost a policy is cleared.
    let policies = load_policies(txn)?;
    let placement = |error: tidb_placement::PlacementError| DdlPlanError::Encode(error.to_string());
    let mut bundles = Vec::new();
    bundles.extend(tidb_placement::new_table_bundle(&policies, &partitioned).map_err(placement)?);
    let partition_bundle = tidb_placement::new_partition_bundle(&policies, &exchanged_definition)
        .map_err(placement)?;
    let standalone_bundle =
        tidb_placement::new_table_bundle(&policies, &standalone).map_err(placement)?;
    bundles.extend(partition_bundle.clone());
    bundles.extend(standalone_bundle.clone());
    if partition_bundle.is_none() && standalone_bundle.is_some() {
        bundles.push(tidb_placement::new_bundle(exchanged_definition.id));
    }
    if partition_bundle.is_some() && standalone_bundle.is_none() {
        bundles.push(tidb_placement::new_bundle(standalone.id));
    }
    // The standalone table's label rule moves to the partition and the
    // partition's to the table.
    let mut label_rules = LabelRuleSteps::new(txn.keyspace());
    let partitioned_schema = job_schema(txn, args.pt_schema_id)?
        .map(|database| database.read().name.lowercase().to_owned())
        .unwrap_or_default();
    let swap = ExchangePartitionLabelSwap {
        partitioned_schema,
        partitioned_table: partitioned.name.lowercase().to_owned(),
        partition: exchanged_definition.name.lowercase().to_owned(),
        standalone_schema: active.job.schema_name.to_string(),
        standalone_table: standalone.name.lowercase().to_owned(),
        partition_id: original_standalone_id,
        standalone_id: original_partition_id,
    };
    let label_write = swap
        .label_write(&label_rules.codec, label_rules.manager())
        .map_err(|error| pd_step_error(Some("failed to get PD the label rules"), error))?;
    label_rules.push(label_write, Some(LABEL_RULES_NOTIFY_ERROR))?;
    active.job.schema_state = SchemaState::PUBLIC;
    check_table_info_or_cancel(active, &mut standalone)?;
    let mut write = exchange_step(txn, active, &args, &mut standalone, None)?;
    async_notify_event(
        txn,
        SchemaChangeEvent::exchange_partition(
            partitioned.clone_like_go(),
            event_partition_info(vec![definition]),
            original_standalone,
        ),
        &active.job,
        NO_SUB_JOB,
    )?;
    active.job.finish_table_job(
        JobState::DONE,
        SchemaState::NONE,
        write.schema_version,
        Some(GoShared::new(partitioned)),
    );
    write.placement_bundles = bundles;
    write.label_rules = label_rules.steps;
    Ok(action_step(write))
}

/// Go `rollbackExchangeTablePartition`: the standalone table (and the
/// partitioned one, if it was marked) loses its `ExchangePartitionInfo`.
fn rollback_exchange_table_partition(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    args: &ExchangeArgs,
    mut standalone: TableInfo,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    standalone.exchange_partition_info = None;
    active.job.state = JobState::ROLLBACK_DONE;
    active.job.schema_state = SchemaState::PUBLIC;
    let mut partitioned = if standalone.constraints.is_empty() {
        None
    } else {
        let mut partitioned = stored_table_by_ids(txn, args.pt_schema_id, args.pt_table_id)?
            .ok_or_else(|| {
                DdlPlanError::from(
                    tidb_dbterror::CLASS_SCHEMA
                        .new_std(tidb_errno::errcode::ErrNoSuchTable)
                        .generate(format!(
                            "Table '(Schema ID {}).(Table ID {})' doesn't exist",
                            args.pt_schema_id, args.pt_table_id
                        )),
                )
            })?
            .read()
            .clone();
        partitioned.exchange_partition_info = None;
        Some(partitioned)
    };
    let write = exchange_step(
        txn,
        active,
        args,
        &mut standalone,
        partitioned.as_mut(),
    )?;
    Ok(action_step(write))
}

/// Go `rollingbackExchangeTablePartition`.
pub(super) fn rollingback_exchange_table_partition(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    if active.job.schema_state == SchemaState::NONE {
        return Err(cancelled_ddl_job(active));
    }
    let (_, args) = exchange_args(active)?;
    let standalone = checked_job_table(txn, active, true)?.read().clone();
    rollback_exchange_table_partition(txn, active, &args, standalone)
}

/// Go `partitionMaxValue`.
const PARTITION_MAX_VALUE: &str = "MAXVALUE";

/// One `ExecRestrictedSQL` parameter Go appends (`any`).
enum CheckParam {
    Text(String),
    Unsigned(u64),
    Signed(i64),
}

impl CheckParam {
    fn arg(&self) -> tidb_sqlescape::SqlArg<'_> {
        match self {
            Self::Text(text) => tidb_sqlescape::SqlArg::String(text.as_bytes()),
            Self::Unsigned(value) => tidb_sqlescape::SqlArg::Unsigned(*value),
            Self::Signed(value) => tidb_sqlescape::SqlArg::Signed(*value),
        }
    }
}

/// Go `driver.UnwrapFromSingleQuotes` as a parameter.
fn unquoted(value: &str) -> CheckParam {
    CheckParam::Text(tidb_ddl_build::table_partition::unwrap_from_single_quotes(value))
}

/// Go `TableCommon.WritableConstraint` over `table.LoadCheckConstraint`: the
/// constraints whose columns are all public, enforced, and not being
/// dropped.
fn writable_constraint_exprs(table: &TableInfo) -> Vec<String> {
    table
        .constraints
        .iter_deref()
        .filter_map(|constraint| {
            let constraint = constraint.read();
            let valid = constraint.constraint_cols.iter().all(|column| {
                table.columns.iter_deref().any(|stored| {
                    let stored = stored.read();
                    stored.name.lowercase() == column.lowercase()
                        && stored.state == SchemaState::PUBLIC
                })
            });
            (valid
                && constraint.enforced
                && constraint.state.is_writable())
                .then(|| constraint.expr_string.clone())
        })
        .collect()
}

/// Go `checkExchangePartitionRecordValidation`'s `genConstraintCondition`.
fn gen_constraint_condition(exprs: &[String]) -> String {
    let mut buf = String::from("not (");
    for (i, expr) in exprs.iter().enumerate() {
        if i != 0 {
            buf.push_str(" and ");
        }
        buf.push('(');
        buf.push_str(expr);
        buf.push(')');
    }
    buf.push(')');
    buf
}

/// Go `checkExchangePartitionRecordValidation`: restricted queries for a
/// standalone row the partition would not hold (or the partitioned table's
/// constraints refuse), and a partition row the standalone table's
/// constraints refuse.
///
/// # Errors
///
/// `ErrRowDoesNotMatchPartition`, `ErrUnsupportedPartitionType`, or a
/// query's own error.
pub fn check_exchange_partition_record_validation(
    pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    plan: &ExchangePartitionValidation,
) -> Result<(), tidb_terror::MysqlError> {
    let verify = |sql: &str, params: &[CheckParam]| {
        let args: Vec<_> = params.iter().map(CheckParam::arg).collect();
        if pool.exec_restricted_sql_with(sql, &args)?.is_empty() {
            Ok(())
        } else {
            Err(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_ROW_DOES_NOT_MATCH_PARTITION.gen_with_stack_by_args(&[]),
            ))
        }
    };
    let pt = &plan.partitioned;
    let Some(pi) = pt.get_partition_info() else {
        return Err(tidb_terror::MysqlError::from_terror(
            &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED.gen_with_stack_by_args(&[]),
        ));
    };
    let pi = pi.read();
    // Go `getPartitionDef`.
    let definitions = pi.definitions.snapshot();
    let index = definitions
        .iter()
        .position(|definition| definition.name.lowercase() == plan.partition_name)
        .ok_or_else(|| {
            tidb_terror::MysqlError::from_terror(
                &tidb_table::table_errors::ERR_UNKNOWN_PARTITION.gen_with_stack_by_args(&[
                    plan.partition_name.as_str().into(),
                    pt.name.original().into(),
                ]),
            )
        })?;

    let mut buf = String::from("select 1 from %n.%n where ");
    let mut params = vec![
        CheckParam::Text(plan.standalone_schema.clone()),
        CheckParam::Text(plan.standalone.name.lowercase().to_owned()),
    ];
    let mut check_nt = true;
    match pi.partition_type {
        tidb_ast::PartitionType::HASH => {
            check_nt = pi.num > 1;
            if check_nt {
                // HASH routing uses a signed remainder, including for unsigned
                // operands, and routes NULL to p0. ABS after MOD, for the
                // least BIGINT.
                buf.push_str("ifnull(abs(mod(cast(");
                buf.push_str(&pi.expr);
                buf.push_str(" as signed), %?)), 0) != %?");
                params.push(CheckParam::Unsigned(pi.num));
                params.push(CheckParam::Signed(index as i64));
            }
            // Only a bare BIT column goes through the checked conversion to
            // BIGINT, and only BIT(64) holds a value above its maximum.
            let bare = pi.expr.strip_prefix('`').and_then(|name| name.strip_suffix('`')).unwrap_or(&pi.expr);
            let bare = bare.replace("``", "`").to_lowercase();
            let column = pt.columns.iter_deref().find(|column| column.read().name.lowercase() == bare);
            if let Some(column) = column {
                let column = column.read();
                if column.field_type.code() == tidb_datatype::FieldTypeCode::Bit && column.field_type.flen() == 64 {
                    if check_nt {
                        buf.push_str(" or ");
                    }
                    buf.push_str("cast(%n as signed) < 0");
                    params.push(CheckParam::Text(column.name.lowercase().to_owned()));
                    check_nt = true;
                }
            }
        }
        tidb_ast::PartitionType::RANGE => {
            let first_less_than = |at: usize| {
                definitions[at].less_than.snapshot().first().cloned().unwrap_or_default()
            };
            if definitions.len() == 1 && first_less_than(index).eq_ignore_ascii_case(PARTITION_MAX_VALUE) {
                check_nt = false;
            } else if pi.columns.is_empty() {
                build_check_sql_condition_for_range_expr_partition(&pi.expr, &definitions, index, &mut buf, &mut params);
            } else {
                let columns: Vec<String> =
                    pi.columns.snapshot().iter().map(|column| column.lowercase().to_owned()).collect();
                build_check_sql_condition_for_range_columns_partition(&columns, &definitions, index, &mut buf, &mut params);
            }
        }
        tidb_ast::PartitionType::LIST => {
            if pi.columns.is_empty() {
                build_check_sql_condition_for_list_partition(&pi.expr, &definitions[index], &mut buf);
            } else {
                let columns: Vec<String> =
                    pi.columns.snapshot().iter().map(|column| column.original().to_owned()).collect();
                build_check_sql_condition_for_list_columns_partition(&columns, &definitions[index], &mut buf);
            }
        }
        _ => {
            return Err(tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_UNSUPPORTED_PARTITION_TYPE
                    .gen_with_stack_by_args(&[pt.name.original().into()]),
            ));
        }
    }

    if plan.check_constraints {
        let p_cons = writable_constraint_exprs(pt);
        if !p_cons.is_empty() {
            if !check_nt {
                check_nt = true;
            } else {
                buf.push_str(" or ");
            }
            buf.push_str(&gen_constraint_condition(&p_cons));
        }
    }
    // Check non-partition table records.
    if check_nt {
        buf.push_str(" limit 1");
        verify(&buf, &params)?;
    }

    // Check partition table records.
    if plan.check_constraints {
        let n_cons = writable_constraint_exprs(&plan.standalone);
        if !n_cons.is_empty() {
            let sql = format!(
                "select 1 from %n.%n partition(%n) where {} limit 1",
                gen_constraint_condition(&n_cons)
            );
            verify(
                &sql,
                &[
                    CheckParam::Text(plan.partitioned_schema.clone()),
                    CheckParam::Text(pt.name.lowercase().to_owned()),
                    CheckParam::Text(plan.partition_name.clone()),
                ],
            )?;
        }
    }
    Ok(())
}

/// Go `buildCheckSQLConditionForRangeExprPartition`.
fn build_check_sql_condition_for_range_expr_partition(
    expr: &str,
    definitions: &[tidb_model::partition::PartitionDefinition],
    index: usize,
    buf: &mut String,
    params: &mut Vec<CheckParam>,
) {
    let less_than = |at: usize| {
        definitions[at].less_than.snapshot().first().cloned().unwrap_or_default()
    };
    if index == 0 {
        buf.push_str(expr);
        buf.push_str(" >= %?");
        params.push(unquoted(&less_than(index)));
    } else if index == definitions.len() - 1
        && less_than(index).eq_ignore_ascii_case(PARTITION_MAX_VALUE)
    {
        buf.push_str(expr);
        buf.push_str(" < %? or ");
        buf.push_str(expr);
        buf.push_str(" is null");
        params.push(unquoted(&less_than(index - 1)));
    } else {
        buf.push_str(expr);
        buf.push_str(" < %? or ");
        buf.push_str(expr);
        buf.push_str(" >= %? or ");
        buf.push_str(expr);
        buf.push_str(" is null");
        params.push(unquoted(&less_than(index - 1)));
        params.push(unquoted(&less_than(index)));
    }
}

/// Go `buildCheckSQLConditionForRangeColumnsPartition`, over the
/// partitioning columns' lowercase names.
fn build_check_sql_condition_for_range_columns_partition(
    columns: &[String],
    definitions: &[tidb_model::partition::PartitionDefinition],
    index: usize,
    buf: &mut String,
    params: &mut Vec<CheckParam>,
) {
    let has_lower_bound = index > 0;
    let mut need_or = false;

    // Lower bound check (for all partitions except first)
    if has_lower_bound {
        let curr_vals = definitions[index - 1].less_than.snapshot();
        for i in 0..columns.len() {
            let next_is_max = i < columns.len() - 1
                && curr_vals[i + 1].eq_ignore_ascii_case(PARTITION_MAX_VALUE);
            if need_or {
                buf.push_str(" OR ");
            }
            if i > 0 {
                buf.push('(');
                // All previous columns must be equal and non-NULL
                for j in 0..i {
                    if j > 0 {
                        buf.push_str(" AND ");
                    }
                    buf.push_str("(%n = %?)");
                    params.push(CheckParam::Text(columns[j].clone()));
                    params.push(unquoted(&curr_vals[j]));
                }
                buf.push_str(" AND ");
            }
            params.push(CheckParam::Text(columns[i].clone()));
            params.push(unquoted(&curr_vals[i]));
            params.push(CheckParam::Text(columns[i].clone()));
            if next_is_max {
                buf.push_str("(%n <= %? OR %n IS NULL)");
            } else {
                buf.push_str("(%n < %? OR %n IS NULL)");
            }
            if i > 0 {
                buf.push(')');
            }
            need_or = true;
            if next_is_max {
                break;
            }
        }
    }

    let curr_vals = definitions[index].less_than.snapshot();
    // Upper bound check (for all partitions)
    for i in 0..columns.len() {
        if curr_vals[i].eq_ignore_ascii_case(PARTITION_MAX_VALUE) {
            break;
        }
        if need_or {
            buf.push_str(" OR ");
        }
        if i > 0 {
            buf.push('(');
            // All previous columns must be equal
            for j in 0..i {
                if j > 0 {
                    buf.push_str(" AND ");
                }
                params.push(CheckParam::Text(columns[j].clone()));
                params.push(unquoted(&curr_vals[j]));
                buf.push_str("(%n = %?)");
            }
            buf.push_str(" AND ");
        }
        if i == columns.len() - 1 {
            buf.push_str("(%n >= %?)");
        } else {
            buf.push_str("(%n > %?)");
        }
        params.push(CheckParam::Text(columns[i].clone()));
        params.push(unquoted(&curr_vals[i]));
        if i > 0 {
            buf.push(')');
        }
        need_or = true;
    }
}

/// Go `buildCheckSQLConditionForListPartition`.
fn build_check_sql_condition_for_list_partition(
    expr: &str,
    definition: &tidb_model::partition::PartitionDefinition,
    buf: &mut String,
) {
    buf.push_str("not (");
    for (i, in_value) in definition.in_values.snapshot().iter().enumerate() {
        if i != 0 {
            buf.push_str(" OR ");
        }
        for (j, val) in in_value.snapshot().iter().enumerate() {
            if j != 0 {
                buf.push_str(" AND ");
            }
            // null-safe compare '<=>'
            buf.push_str(&format!("({expr}) <=> {val}"));
        }
    }
    buf.push(')');
}

/// Go `buildCheckSQLConditionForListColumnsPartition`, over the
/// partitioning columns' names as written.
fn build_check_sql_condition_for_list_columns_partition(
    columns: &[String],
    definition: &tidb_model::partition::PartitionDefinition,
    buf: &mut String,
) {
    buf.push_str("not (");
    let col_names: Vec<String> = columns
        .iter()
        .map(|column| tidb_ast::back_quote(column))
        .collect();
    for (i, col_values) in definition.in_values.snapshot().iter().enumerate() {
        if i != 0 {
            buf.push_str(" OR ");
        }
        for (j, val) in col_values.snapshot().iter().enumerate() {
            if j != 0 {
                buf.push_str(" AND ");
            }
            // null-safe compare '<=>'
            buf.push_str(&format!("{} <=> {val}", col_names[j]));
        }
    }
    buf.push(')');
}

fn exchange_refusal(proto: &'static TerrorError, message: impl Into<String>) -> DdlPlanError {
    DdlPlanError::Admission(DdlAdmissionError::from_terror(
        &proto.gen_with_stack(message.into()),
    ))
}

/// Pinned Go `checkFieldTypeCompatible`.
fn exchange_field_type_compatible(left: &FieldType, right: &FieldType) -> bool {
    const COMPARED_FLAGS: u32 = FieldTypeFlags::UNSIGNED
        | FieldTypeFlags::AUTO_INCREMENT
        | FieldTypeFlags::NOT_NULL
        | FieldTypeFlags::ZEROFILL
        | FieldTypeFlags::BINARY
        | FieldTypeFlags::PRI_KEY;
    // Integer display widths may differ; a BIT length may not, even when both
    // lengths take the same number of bytes.
    let length_compatible = left.flen() == right.flen()
        || (left.code() != tidb_datatype::FieldTypeCode::Bit && left.storage_length() != tidb_datatype::VAR_STORAGE_LEN);
    left.code() == right.code()
        && left.decimal() == right.decimal()
        && left.charset_name() == right.charset_name()
        && left.collation_name() == right.collation_name()
        && length_compatible
        && left.flags() & COMPARED_FLAGS == right.flags() & COMPARED_FLAGS
        && left.elems_snapshot() == right.elems_snapshot()
}

fn exchange_tiflash_compatible(left: &TableInfo, right: &TableInfo) -> bool {
    match (&left.tiflash_replica, &right.tiflash_replica) {
        (None, None) => true,
        (Some(left), Some(right)) => {
            let left = left.read();
            let right = right.read();
            left.count == right.count
                && left.available == right.available
                && left.location_labels == right.location_labels
        }
        _ => false,
    }
}

/// Go `checkExchangePartition`.
fn check_exchange_partition(
    partitioned: &TableInfo,
    standalone: &TableInfo,
) -> Result<(), DdlPlanError> {
    if standalone.is_view() || standalone.is_sequence() {
        return Err(exchange_refusal(
            &tidb_dbterror::ERR_CHECK_NO_SUCH_TABLE,
            "Can't open table",
        ));
    }
    if partitioned.partition.is_none() {
        return Err(exchange_refusal(
            &tidb_dbterror::ERR_PARTITION_MGMT_ON_NONPARTITIONED,
            "Partition management on a not partitioned table is not possible",
        ));
    }
    if standalone.partition.is_some() {
        return Err(exchange_refusal(
            &tidb_dbterror::ERR_PARTITION_EXCHANGE_PART_TABLE,
            format!(
                "Table to exchange with partition is partitioned: '{}'",
                standalone.name
            ),
        ));
    }
    if standalone.affinity.is_some() || partitioned.affinity.is_some() {
        return Err(exchange_refusal(
            &tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL,
            "Unsupported EXCHANGE PARTITION of a table with AFFINITY option",
        ));
    }
    if !standalone.foreign_keys.is_empty() {
        return Err(exchange_refusal(
            &tidb_dbterror::ERR_PARTITION_EXCHANGE_FOREIGN_KEY,
            format!(
                "Table to exchange with partition has foreign key references: '{}'",
                standalone.name
            ),
        ));
    }
    materialized_view::check_exchange_partition_materialized_view_constraints(partitioned, "partitioned table")
        .and_then(|()| {
            materialized_view::check_exchange_partition_materialized_view_constraints(standalone, "non-partitioned table")
        })
        .map_err(DdlPlanError::from_mysql_error)
}

/// Go `checkExchangePartitionTableDefCompatible`: whether a partitioned table
/// and a table without partitions can exchange a partition.
fn check_exchange_partition_table_def_compatible(partitioned: &TableInfo, standalone: &TableInfo) -> Result<(), DdlPlanError> {
    if standalone.temp_table_type != tidb_model::TempTableType::NONE {
        return Err(exchange_refusal(
            &tidb_dbterror::ERR_PARTITION_EXCHANGE_TEMP_TABLE,
            format!(
                "Table to exchange with partition is temporary: '{}'",
                standalone.name
            ),
        ));
    }
    let different_metadata = || exchange_refusal(
        &tidb_dbterror::ERR_TABLES_DIFFERENT_METADATA,
        "Tables have different definitions",
    );
    if partitioned.auto_random_bits != standalone.auto_random_bits
        || partitioned.auto_random_range_bits != standalone.auto_random_range_bits
        || partitioned.charset != standalone.charset
        || partitioned.collate != standalone.collate
        || partitioned.shard_row_id_bits != standalone.shard_row_id_bits
        || partitioned.max_shard_row_id_bits != standalone.max_shard_row_id_bits
        || partitioned.pk_is_handle != standalone.pk_is_handle
        || partitioned.is_common_handle != standalone.is_common_handle
        || !exchange_tiflash_compatible(partitioned, standalone)
        || partitioned.cols().len() != standalone.cols().len()
    {
        return Err(different_metadata());
    }
    for (source, target) in partitioned
        .cols()
        .iter_deref()
        .zip(standalone.cols().iter_deref())
    {
        let source = source.read();
        let target = target.read();
        if source.is_virtual_generated() != target.is_virtual_generated() {
            return Err(exchange_refusal(
                &tidb_dbterror::ERR_UNSUPPORTED_ON_GENERATED_COLUMN,
                "'Exchanging partitions for non-generated columns' is not supported for generated columns.",
            ));
        }
        if source.name.lowercase() != target.name.lowercase()
            || source.hidden != target.hidden
            || !exchange_field_type_compatible(&source.field_type, &target.field_type)
            || source.generated_expr_string != target.generated_expr_string
            || source.state != SchemaState::PUBLIC
            || target.state != SchemaState::PUBLIC
        {
            return Err(different_metadata());
        }
        if source.id != target.id {
            return Err(exchange_refusal(
                &tidb_dbterror::ERR_PARTITION_EXCHANGE_DIFFERENT_OPTION,
                format!(
                    "Non matching attribute 'column: {}' between partition and table",
                    source.name
                ),
            ));
        }
    }
    if partitioned.indices.len() != standalone.indices.len() {
        return Err(different_metadata());
    }
    for source in partitioned.indices.iter_deref() {
        let source = source.read();
        if source.global {
            return Err(exchange_refusal(
                &tidb_dbterror::ERR_PARTITION_EXCHANGE_DIFFERENT_OPTION,
                format!(
                    "Non matching attribute 'global index: {}' between partition and table",
                    source.name
                ),
            ));
        }
        let Some(target) = standalone
            .indices
            .iter_deref()
            .find(|candidate| candidate.read().name.lowercase() == source.name.lowercase())
        else {
            return Err(different_metadata());
        };
        let target = target.read();
        if source.tp != target.tp
            || source.unique != target.unique
            || source.primary != target.primary
            // A partitioned table has no partial index.
            || target.has_condition()
            || source.columns.len() != target.columns.len()
        {
            return Err(different_metadata());
        }
        for (source_column, target_column) in
            source.columns.iter_deref().zip(target.columns.iter_deref())
        {
            let source_column = source_column.read();
            let target_column = target_column.read();
            if source_column.length != target_column.length
                || source_column.name.lowercase() != target_column.name.lowercase()
            {
                return Err(different_metadata());
            }
        }
        if source.id != target.id {
            return Err(exchange_refusal(
                &tidb_dbterror::ERR_PARTITION_EXCHANGE_DIFFERENT_OPTION,
                format!(
                    "Non matching attribute 'index: {}' between partition and table",
                    source.name
                ),
            ));
        }
    }
    Ok(())
}
