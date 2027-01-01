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

//! The owner's side of ADD INDEX's transactional reorganization: Go
//! `getReorgInfo` (the handle's first persistence) and `runReorgJob` over the
//! txn / txn-merge backfill (`writePhysicalTableRecord`,
//! `addIndexTxnWorker`, `mergeIndexWorker`). Every batch runs in its own
//! optimistic transaction that locks the rows it indexed, and is retried on a
//! write conflict like Go's `kv.RunInNewTxn(..., retryable=true, ...)`.

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use tidb_model::JobState;
use tidb_ddl_build::table_backfill;
use tidb_gocontext::Context;
use tidb_kv::cluster_storage::ClusterSnapshot;
use tidb_kv::kv_storage::{Storage, Transaction};
use tidb_kv::transaction::BufferMutation;
use tidb_kv::Key;
use tidb_store_driver_txn::cluster_storage::{ClusterTableStorage, MutationBuffer};
use tikv_client::proto::kvrpcpb::DiskFullOpt;

use super::*;
use crate::cluster_ddl::add_index::{
    AddIndexReorg, ReorgHandle, ReorgOutcome, ReorgResult, ReorgStageRequest,
};
use tidb_meta::element::{Element, COLUMN_ELEMENT_KEY, INDEX_ELEMENT_KEY};
use tidb_tablecodec::table_key::TEMP_INDEX_PREFIX;
use super::backfilling::{hex_field, write_physical_table_record, BackfillExecutor, BatchStep, TableRecordOutcome};

#[path = "backfilling_ingest.rs"]
pub(crate) mod ingest;
#[path = "backfilling_operators.rs"]
pub mod operators;
#[path = "backfilling_dist.rs"]
pub(crate) mod dist;

/// Runs what `reorg` asks for and answers its outcome. A storage or owner
/// failure is the caller's error; a SQL failure of the reorganization itself
/// (a duplicate entry, a bad value) is the outcome Go's
/// `runReorgJobAndHandleErr` turns into a rollback.
pub(super) fn run_add_index_reorg<S>(
    opener: &Arc<TikvStorage<S>>,
    backfiller: &dyn IndexBackfiller,
    reorg: &AddIndexReorg,
    check_owner: &(dyn Fn() -> Result<(), String> + Sync),
    reorg_slot: &ReorgSlot,
) -> Result<ReorgOutcome, ClusterDdlError>
where
    S: StoreClient,
{
    // Go `w.sessPool`: every reorg-handle statement runs on its sessions.
    let sess_pool = super::sess_pool_of_worker(backfiller)?;
    let mut warnings = Vec::new();
    let result = match &reorg.stage {
        ReorgStageRequest::Init => match init_reorg(opener, sess_pool.as_ref(), reorg) {
            // Go `getReorgInfo`'s error is the job step's error, which
            // `countForError` counts, not a retry of this owner's.
            Err(error) if check_owner().is_ok() => ReorgResult::StepError(reorg_fn_error(error)),
            result => result?,
        },
        ReorgStageRequest::Run(handle) => {
            // Go `jobCtx.initStepCtx`: a step a reorg timeout ended leaves
            // its context to the next.
            let step_cancelled = reorg_slot.init_step_ctx();
            tidb_goruntime::thread::scope(|scope| {
                let (stop_checking_job_cancelled, stopped) = tidb_goruntime::chan::unbounded::<()>();
                let step_cancelled = &step_cancelled;
                let checker_pool = sess_pool.as_ref();
                scope.spawn(move || {
                    let cause = check_job_cancelled(
                        reorg.job_id,
                        || latest_job(checker_pool, reorg.job_id),
                        CHECK_JOB_CANCELLED_INTERVAL,
                        stopped,
                    );
                    if cause.is_some() {
                        step_cancelled.store(true, Ordering::SeqCst);
                    }
                });
                let result = run_reorg(
                    opener,
                    backfiller,
                    &sess_pool,
                    reorg,
                    handle,
                    step_cancelled,
                    reorg_slot,
                    &mut warnings,
                );
                drop(stop_checking_job_cancelled);
                result.or_else(|error| failed_reorg(error, reorg.row_count, &check_owner))
            })?
        }
        ReorgStageRequest::Check(check) => {
            // Go: a failure to run the check is retried, not the job's error.
            ReorgResult::Checked(check_column_data(sess_pool.as_ref(), check).map_err(|error| {
                ClusterDdlError::Backfill(crate::cluster_ddl::reorg_failure(error.code, &error.message, error.identity))
            })?)
        }
        ReorgStageRequest::CheckForeignKey(check) => {
            // Go `onCreateForeignKey` rolls the job back on any error the
            // check returns.
            ReorgResult::Checked(
                crate::cluster_ddl::foreign_key::check_foreign_key_constrain(sess_pool.as_ref(), check).err(),
            )
        }
        ReorgStageRequest::BuildMaterializedView(build) => {
            // Go `runReorgJob(..., buildCreateMaterializedViewData)`: an error
            // rolls the job back.
            // Go `w.isReorgRunnable(ctx, false)`, whose context the job's
            // cancellation (or pause) ends.
            let is_reorg_runnable = || -> Result<(), tidb_terror::MysqlError> {
                check_owner().map_err(|_| tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_NOT_OWNER))?;
                match latest_job(sess_pool.as_ref(), build.job_id) {
                    Ok(Some(job)) if matches!(job.state, JobState::CANCELLING | JobState::CANCELLED) => {
                        Err(tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_CANCELLED_DDL_JOB))
                    }
                    Ok(Some(job)) if matches!(job.state, JobState::PAUSING | JobState::PAUSED) => {
                        Err(tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_PAUSED_DDL_JOB))
                    }
                    _ => Ok(()),
                }
            };
            let built = with_step_ctx(sess_pool.as_ref(), build.job_id, check_owner, |ctx| {
                crate::cluster_ddl::materialized_view::build_create_materialized_view_data(ctx, sess_pool.as_ref(), build)
                    // Go `isCreateMaterializedViewCancelledErr` /
                    // `isCreateMaterializedViewPausedErr`: a build its step's
                    // context ended failed for that context's cause.
                    .map_err(|error| step_ctx_cause(ctx).unwrap_or(error))
            });
            match built
                .and_then(|read_ts| {
                    // Go master `finishCreateMaterializedViewBuild` (5c04db44fbc).
                    crate::cluster_ddl::materialized_view::finish_create_materialized_view_build(
                        sess_pool.as_ref(),
                        build,
                        read_ts,
                        &is_reorg_runnable,
                    )
                    .map(|()| read_ts)
                }) {
                Ok(read_ts) => ReorgResult::Built(read_ts),
                Err(error) => ReorgResult::Failed {
                    error: DdlPlanError::from_mysql_error(error),
                    rows: reorg.row_count,
                },
            }
        }
        ReorgStageRequest::CheckExchangePartition(check) => {
            // Go `onExchangeTablePartition` rolls the job back on any error
            // the validation returns.
            ReorgResult::Checked(
                crate::cluster_ddl::exchange_partition::check_exchange_partition_record_validation(
                    sess_pool.as_ref(),
                    check,
                )
                .err(),
            )
        }
    };
    Ok(ReorgOutcome {
        job_id: reorg.job_id,
        merging: reorg.merging,
        column: reorg.column.clone(),
        sub_job: reorg.sub_job,
        partition_phase: reorg.partition_phase,
        row_count: reorg.row_count,
        warnings,
        result,
    })
}

/// The element a reorganization's handle names: the changing column of a
/// row rewrite, else the first index.
fn reorg_element(reorg: &AddIndexReorg) -> Option<(i64, &'static [u8])> {
    // Go `BuildElements(tbl.Meta().Columns[0], indices)`: a partition
    // reorganization's row copy is its first column's element.
    if reorg.partition_phase == Some(crate::cluster_ddl::add_index::PartitionReorgPhase::CopyRows) {
        return reorg
            .table
            .columns
            .get(0)
            .map(|column| (column.read().id, COLUMN_ELEMENT_KEY));
    }
    match &reorg.column {
        Some(column) => Some((column.changing_column_id, COLUMN_ELEMENT_KEY)),
        None => reorg.index_ids.first().map(|id| (*id, INDEX_ELEMENT_KEY)),
    }
}

/// Go `cleanupDDLReorgHandles`: best effort, once a job finished.
pub(super) fn cleanup_ddl_reorg_handles(
    sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    job_id: i64,
) -> Result<(), ClusterDdlError> {
    let se = sess_pool.open_sql_session().map_err(DdlPlanError::from_mysql_error)?;
    crate::ddl_reorg_table::clean_ddl_reorg_handles(&se, job_id)
        .map_err(DdlPlanError::from_mysql_error)?;
    Ok(())
}

/// The column `check` changes, through Go `checkModifyColumnData` on a pooled
/// session: a found row is the change's error, any other failure the step's.
fn check_column_data(
    sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    check: &crate::cluster_ddl::add_index::ColumnDataCheck,
) -> Result<Option<MysqlError>, MysqlError> {
    let old_column = check
        .table
        .columns
        .iter_deref()
        .find(|column| column.read().id == check.old_column_id)
        .map(|column| column.read().clone_like_go())
        .ok_or_else(|| MysqlError::unknown("the modified column is absent"))?;
    match crate::cluster_ddl::modify_column::check_modify_column_data(
        sess_pool,
        &check.schema,
        check.table.name.original(),
        &old_column,
        &check.new_column,
        check.check_value_range,
    ) {
        Ok(()) => Ok(None),
        Err((true, error)) => Ok(Some(error)),
        Err((false, error)) => Err(error),
    }
}

/// Go `kv.RunInNewTxn(ctx, store, retryable, f)` of a DDL worker: `f`'s value
/// from the attempt that committed.
pub(super) fn run_in_new_txn<T>(
    ctx: &Context,
    store: &dyn Storage,
    retryable: bool,
    mut f: impl FnMut(&mut dyn Transaction) -> Result<T, ClusterDdlError>,
) -> Result<T, ClusterDdlError> {
    let mut answer = None;
    tidb_kv::run_in_new_txn(ctx, store, retryable, |_, txn| {
        answer = Some(f(txn)?);
        Ok(())
    })
    .map_err(|error| match error.downcast::<ClusterDdlError>() {
        Ok(error) => *error,
        Err(error) => classify_session_ddl_commit_error(0, MysqlError::of_cause(&*error)),
    })?;
    Ok(answer.expect("a committed attempt has its answer"))
}

/// Go `updateTxnEntrySizeLimitIfNeeded`: the GLOBAL limit, not the session's,
/// bounds a backfill transaction's entries. `vardef` holds the values of the
/// job's keyspace: a batch runs on a worker thread, which has not entered them.
fn update_txn_entry_size_limit_if_needed(txn: &mut dyn Transaction, vardef: &tidb_vardef::VardefSnapshot) {
    let entry_size_limit = vardef.txn_entry_size_limit().load(Ordering::SeqCst);
    if entry_size_limit > 0 {
        txn.set_entry_size_limit(entry_size_limit);
    }
}

/// The options Go's reorganization gives each snapshot and transaction of
/// `reorg`'s job: `kv.Priority`, `kv.ResourceGroupTagger` and
/// `kv.ResourceGroupName`.
fn set_job_options(store: &dyn Storage, txn: &mut dyn Transaction, reorg: &AddIndexReorg, disk_full_opt: DiskFullOpt) {
    let priority = tidb_kv::Priority::from_raw(reorg.priority as isize);
    txn.set_write_level(tidb_kv::TxnWriteLevel { priority, disk_full_opt });
    let job = crate::job_ctx::JobKey::new(store.keyspace_id(), reorg.job_id);
    let keyspace = std::sync::Arc::new(tidb_keyspace::KeyspaceContext::new(store.get_keyspace(), None));
    if let Some(tagger) = crate::job_ctx::get_resource_group_tagger_for_top_sql(job, Some(&keyspace)) {
        txn.set_resource_group_tagger(&tagger);
    }
    txn.set_resource_group_name(&crate::job_ctx::job_resource_group_name(job, None));
}

/// Go `store.GetSnapshot(ver)` with the options `iterateSnapshotKeys` and
/// `GetRangeEndKey` set.
fn reorg_snapshot(store: &dyn Storage, ver: u64, reorg: &AddIndexReorg) -> Arc<dyn ClusterSnapshot> {
    let snap = store.get_snapshot(ver);
    snap.set_priority(tidb_kv::Priority::from_raw(reorg.priority as isize));
    let job = crate::job_ctx::JobKey::new(store.keyspace_id(), reorg.job_id);
    let keyspace = std::sync::Arc::new(tidb_keyspace::KeyspaceContext::new(store.get_keyspace(), None));
    if let Some(tagger) = crate::job_ctx::get_resource_group_tagger_for_top_sql(job, Some(&keyspace)) {
        snap.set_resource_group_tagger(&tagger);
    }
    snap.set_resource_group_name(&crate::job_ctx::job_resource_group_name(job, None));
    snap.set_request_source(&crate::job_ctx::backfill_request_source(job));
    Arc::from(snap)
}

/// The rows of `snap` as the table layer reads them.
fn snapshot_tables(snap: Arc<dyn ClusterSnapshot>) -> ClusterTableStorage {
    ClusterTableStorage::new(MutationBuffer::new(), snap)
}

/// Go `tablecodec.TempIndexPrefix | id`'s seek key in `physical_id`.
fn temp_index_seek_key(physical_id: i64, index_id: i64) -> Vec<u8> {
    tidb_tablecodec::table_key::encode_index_seek_key(physical_id, TEMP_INDEX_PREFIX | index_id, &[])
}

/// Go `tablecodec.GetTableIndexKeyRange` of an index's temporary entries.
fn temp_index_range(physical_id: i64, index_id: i64) -> (Vec<u8>, Vec<u8>) {
    let start = temp_index_seek_key(physical_id, index_id);
    let end = tidb_kv::Key::from_bytes(start.clone())
        .prefix_next()
        .as_bytes()
        .to_vec();
    (start, end)
}

fn sql_failure(error: &MysqlError, rows: i64) -> ReorgResult {
    ReorgResult::Failed { error: reorg_sql_error(error), rows }
}

/// A SQL failure as the job's error, with the Go identity it was raised with.
pub(super) fn reorg_sql_error(error: &MysqlError) -> DdlPlanError {
    crate::cluster_ddl::reorg_failure(error.code, &error.message, error.identity)
}

/// The error of Go's `runReorgJob` is the job's to handle; one that a lost
/// ownership caused ends this owner's work.
fn failed_reorg(
    error: ClusterDdlError,
    rows: i64,
    check_owner: &dyn Fn() -> Result<(), String>,
) -> Result<ReorgResult, ClusterDdlError> {
    if check_owner().is_err() {
        return Err(error);
    }
    Ok(ReorgResult::Failed { error: reorg_fn_error(error), rows })
}

/// Go `ReorgWaitTimeout`: how long the owner waits on a reorganization
/// before recording its progress in the job.
const REORG_WAIT_TIMEOUT: Duration = Duration::from_secs(5);

/// Go `runReorgJob`'s `updateProgressInverval`: how long a step waits on the
/// reorganization before it returns the reorg timeout.
fn update_progress_interval() -> Duration {
    tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/updateProgressIntervalInMs")
        .and_then(|value| value.as_int())
        .map_or(REORG_WAIT_TIMEOUT, |ms| Duration::from_millis(ms as u64))
}

/// Go `getReorgInfo` with `SnapshotVer == 0`, after
/// `checkIfTableReorgWorkCanSkip` / `checkIfTempIndexReorgWorkCanSkip`.
fn init_reorg<S>(
    opener: &Arc<TikvStorage<S>>,
    sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    reorg: &AddIndexReorg,
) -> Result<ReorgResult, ClusterDdlError>
where
    S: StoreClient,
{
    let (first_index, element_type) = reorg_element(reorg)
        .ok_or_else(|| ClusterDdlError::backfill_message("ADD INDEX reorg names no index".to_owned()))?;
    let last_index = *reorg.index_ids.last().unwrap_or(&first_index);
    let first_physical = *reorg
        .physical_ids
        .first()
        .ok_or_else(|| ClusterDdlError::backfill_message("ADD INDEX reorg names no table".to_owned()))?;
    crate::job_ctx::attach_reorg_skip_check(&reorg.query.to_utf8_lossy_go());
    // Go `getReorgInfo` / `getReorgInfoFromPartitions`: `delayForAsyncCommit`
    // before the reorganization's version, which is this transaction's
    // start timestamp. The empty table of `checkIfTableReorgWorkCanSkip` is
    // looked for at that version too, so Go's second probe after its own
    // delay has nothing to add.
    if !reorg.merging && is_index_reorg(reorg) && !tidb_vardef::is_mdl_enabled() {
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ddl/beforeDelayForAsyncCommitInSkipCheck",
            &mut (),
        );
    }
    crate::delay_for_async_commit();
    let snap = reorg_snapshot(opener, opener.current_version()?, reorg);
    let handle = if reorg.merging {
        // Go `checkIfTempIndexReorgWorkCanSkip`.
        let empty = match tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/skipReorgWorkForTempIndex") {
            Some(value) => value.bool(),
            None => {
                let mut empty = true;
                for physical_id in &reorg.physical_ids {
                    for index_id in &reorg.index_ids {
                        let (start, end) = temp_index_range(*physical_id, *index_id);
                        // A failed probe only means the work is not skipped.
                        empty &= snap.scan(&Key::from_bytes(start), &Key::from_bytes(end), Some(1)).map(|found| found.is_empty()).unwrap_or_else(|error| {
                            tidb_ddl_logutil::ddl_logger()
                                .info("check if temp index is empty failed", &[zap_error(&error)]);
                            false
                        });
                    }
                }
                empty
            }
        };
        if empty {
            return Ok(ReorgResult::Skipped);
        }
        let mut end = temp_index_seek_key(first_physical, last_index);
        end.push(255);
        ReorgHandle {
            element: Element { id: first_index, type_key: INDEX_ELEMENT_KEY.to_vec() },
            start_key: temp_index_seek_key(first_physical, first_index),
            end_key: end,
            physical_id: first_physical,
        }
    } else {
        // Go `checkIfTableReorgWorkCanSkip`, which only CREATE INDEX asks:
        // the other reorganizations run over an empty table too.
        let skippable = is_index_reorg(reorg);
        let mut first_range = None;
        let mut empty = skippable;
        for (offset, physical_id) in reorg.physical_ids.iter().enumerate() {
            if offset > 0 && !empty {
                break;
            }
            let range = match table_backfill::get_table_range(&snapshot_tables(Arc::clone(&snap)), reorg.table.name.original(), *physical_id) {
                Ok(range) => range,
                Err(error) => {
                    if skippable {
                        tidb_ddl_logutil::ddl_logger()
                            .warn("check if table is empty failed", &[zap_error(&error.message)]);
                    }
                    return Err(ClusterDdlError::IndexBackfill(error));
                }
            };
            empty &= range.is_none();
            if offset == 0 {
                first_range = range;
            }
        }
        if empty {
            return Ok(ReorgResult::Skipped);
        }
        let (start_key, end_key) = first_range.unwrap_or_default();
        ReorgHandle {
            element: Element { id: first_index, type_key: element_type.to_vec() },
            start_key,
            end_key,
            physical_id: first_physical,
        }
    };
    log_initialized_handle(reorg, &handle);
    // Go `getReorgInfo`, before `InitDDLReorgHandle`.
    if !reorg.merging
        && reorg.partition_phase.is_none()
        && tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/errorUpdateReorgHandle").is_some()
    {
        return Err(ClusterDdlError::backfill_message("occur an error when update reorg handle".to_owned()));
    }
    let se = sess_pool
        .open_sql_session()
        .map_err(DdlPlanError::from_mysql_error)?;
    crate::ddl_reorg_table::init_ddl_reorg_handle(&se, reorg.job_id, &handle)
        .map_err(DdlPlanError::from_mysql_error)?;
    Ok(ReorgResult::Initialized(snap.start_ts()))
}

/// The line Go logs for a reorganization's first handle: `getReorgInfo`,
/// `getReorgInfoFromPartitions`, or a later phase of
/// `reorgPartitionDataAndIndex`.
fn log_initialized_handle(reorg: &AddIndexReorg, handle: &ReorgHandle) {
    use crate::cluster_ddl::add_index::PartitionReorgPhase;
    let logger = tidb_ddl_logutil::ddl_logger();
    let id = |name, id| tidb_log::Field::new(name, tidb_log::Value::I64(id));
    match reorg.partition_phase {
        Some(phase @ (PartitionReorgPhase::AddingIndexes | PartitionReorgPhase::UntouchedGlobalIndexes)) => {
            let mut fields = vec![
                id("jobID", reorg.job_id),
                tidb_log::Field::string("elementType", String::from_utf8_lossy(&handle.element.type_key)),
                id("elementID", handle.element.id),
            ];
            if phase == PartitionReorgPhase::AddingIndexes {
                fields.push(id("partitionTableId", handle.physical_id));
            }
            fields.push(hex_field("startHandle", &handle.start_key));
            fields.push(hex_field("endHandle", &handle.end_key));
            logger.info("update column and indexes", &fields);
        }
        Some(PartitionReorgPhase::CopyRows) | None if reorg.partition_phase.is_some() || reorg.clean_up_global_index => logger.info(
            "job get table range",
            &[
                id("job ID", reorg.job_id),
                id("physical table ID", handle.physical_id),
                hex_field("start key", &handle.start_key),
                hex_field("end key", &handle.end_key),
            ],
        ),
        _ => logger.info(
            "job get table range",
            &[
                id("jobID", reorg.job_id),
                id("physicalTableID", handle.physical_id),
                hex_field("startKey", &handle.start_key),
                hex_field("endKey", &handle.end_key),
            ],
        ),
    }
}

/// Go `backfillerType.String` of the workers `reorg` runs.
fn backfiller_type(reorg: &AddIndexReorg) -> &'static str {
    use crate::cluster_ddl::add_index::PartitionReorgPhase;
    if reorg.merging {
        "merge temporary index"
    } else if reorg.clean_up_global_index {
        "clean up index"
    } else if reorg.column.is_some() {
        "update column"
    } else if reorg.partition_phase == Some(PartitionReorgPhase::CopyRows) {
        "reorganize partition"
    } else {
        "add index"
    }
}

/// Go `reorgInfo.String`.
fn reorg_info_string(reorg: &AddIndexReorg, handle: &ReorgHandle) -> String {
    let is_enabled =
        tidb_ddl_ingest::env::LIT_INITIALIZED.load(Ordering::Acquire) && reorg.metric.is_fast_reorg;
    format!(
        "CurrElementType:{},CurrElementID:{},StartKey:{},EndKey:{},First:false,PhysicalTableID:{},Ingest mode:{is_enabled}",
        String::from_utf8_lossy(&handle.element.type_key),
        handle.element.id,
        hex::encode(&handle.start_key),
        hex::encode(&handle.end_key),
        handle.physical_id,
    )
}

/// The line Go logs before it writes a physical table's records
/// (`addPhysicalTableIndex`, `cleanupPhysicalTableIndex`); a column rewrite
/// logs one for the whole table (`updateColumn`), and
/// `reorgPartitionDataAndIndex` none for the rows it copies.
fn log_start_of_physical_table(reorg: &AddIndexReorg, handle: &ReorgHandle, first: bool) {
    let logger = tidb_ddl_logutil::ddl_logger();
    let fields = [
        tidb_log::Field::string("job", reorg.metric.job.as_str()),
        tidb_log::Field::string("reorgInfo", reorg_info_string(reorg, handle)),
    ];
    match backfiller_type(reorg) {
        "merge temporary index" => logger.info("start to merge temp index", &fields),
        "clean up index" => logger.info("start to clean up index", &fields),
        "update column" if first => logger.info("start to update table row", &fields),
        "add index" => logger.info("start to add table index", &fields),
        _ => {}
    }
}

/// The line Go's `updateReorgInfo` (or `updateReorgInfoForPartitions`, of a
/// global index clean-up) logs once the next partition is stored.
fn log_next_partition(reorg: &AddIndexReorg, next: &ReorgHandle, error: Option<tidb_terror::MysqlError>) {
    let logger = tidb_ddl_logutil::ddl_logger();
    let names = if reorg.clean_up_global_index {
        ["partition table ID", "start key", "end key"]
    } else {
        ["partitionTableID", "startKey", "endKey"]
    };
    let mut fields = vec![
        tidb_log::Field::new("jobID", tidb_log::Value::I64(reorg.job_id)),
        tidb_log::Field::string("element", next.element.to_string()),
        tidb_log::Field::new(names[0], tidb_log::Value::I64(next.physical_id)),
        hex_field(names[1], &next.start_key),
        hex_field(names[2], &next.end_key),
    ];
    fields.extend(error.map(zap_error));
    if reorg.clean_up_global_index {
        logger.info("job update reorg info", &fields);
    } else {
        logger.info("job update reorgInfo", &fields);
    }
}

/// An ADD INDEX reorganization (Go `addTableIndex`), not a column change,
/// a partition reorganization or a global index cleanup.
fn is_index_reorg(reorg: &AddIndexReorg) -> bool {
    reorg.column.is_none() && !reorg.clean_up_global_index && reorg.partition_phase.is_none()
}

/// The error a reorganization returns, as the job records it.
pub(super) fn reorg_fn_error(error: ClusterDdlError) -> DdlPlanError {
    match error {
        ClusterDdlError::Plan(error) => error,
        // The step's own error, as Go's `isRetryableError` reads its cause.
        ClusterDdlError::Backfill(error) => error,
        ClusterDdlError::Commit(error)
        | ClusterDdlError::IndexBackfill(error)
        | ClusterDdlError::ConcurrentSchemaChange { error, .. } => reorg_sql_error(&error),
        ClusterDdlError::Undetermined(_) => DdlPlanError::Source(tidb_terror::ERR_RESULT_UNDETERMINED.clone()),
        ClusterDdlError::SchemaSync(_) => DdlPlanError::Source(tidb_dbterror::ERR_NOT_OWNER.clone()),
        ClusterDdlError::Transaction(error) => DdlPlanError::from_cause(error.as_ref()),
        ClusterDdlError::NotCommitted(error) => DdlPlanError::Encode(error),
    }
}

/// Go `isReorgRunnable`: the step's context must not be cancelled and this
/// node must be the owner.
fn reorg_runnable(
    step_cancelled: &AtomicBool,
    check_owner: &(dyn Fn() -> Result<(), String> + Sync),
) -> Result<bool, ClusterDdlError> {
    if step_cancelled.load(Ordering::SeqCst) {
        return Ok(false);
    }
    check_owner().map_err(ClusterDdlError::SchemaSync)?;
    Ok(true)
}

/// Go `reorgCtx`: the reorganization's `reorgFn` (a local backfill or merge,
/// or `executeDistTask`) runs on its own thread, and each job step waits on
/// its `doneCh` until the progress tick (`ErrWaitReorgTimeout`), recording
/// the rows and warnings so far.
struct ReorgCtx {
    /// Go `jobContext.stepCtx`, which outlives the steps a reorg timeout
    /// ends.
    step_cancelled: Arc<AtomicBool>,
    /// Go `reorgCtx.doneCh`.
    done: tidb_goruntime::chan::Receiver<Result<ReorgResult, ClusterDdlError>>,
    /// Go `reorgCtx.rowCount`.
    row_count: Arc<AtomicI64>,
    /// Go `reorgCtx.mu.warnings`.
    warnings: Arc<Mutex<Vec<(u16, String, i64)>>>,
    /// Go `reorgCtx.maxProgress`.
    max_progress: f64,
}

/// The reorganization of one owner run of a job (Go `reorgContexts`, keyed
/// by the job). When the run ends, its step context is cancelled, as Go's
/// worker context is: the reorganization then pauses or cancels its task as
/// the job's state says, or just stops.
#[derive(Default)]
pub(crate) struct ReorgSlot(Mutex<Option<ReorgCtx>>);

impl ReorgSlot {
    fn lock(&self) -> tidb_goruntime::sync::MutexGuard<'_, Option<ReorgCtx>> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Go `jobContext.initStepCtx`: the running reorganization's step
    /// context, or a new one.
    fn init_step_ctx(&self) -> Arc<AtomicBool> {
        self.lock().as_ref().map_or_else(|| Arc::new(AtomicBool::new(false)), |ctx| Arc::clone(&ctx.step_cancelled))
    }

    /// Go `jobContext.cleanStepCtx(dbterror.ErrCancelledDDLJob)` of a job
    /// that turned to its rollback while a reorganization ran: the
    /// reorganization's step context is cancelled, and the job's next steps
    /// start their own.
    pub(crate) fn cancel_step(&self) {
        if let Some(ctx) = self.lock().take() {
            ctx.step_cancelled.store(true, Ordering::SeqCst);
        }
    }

    /// The start and the wait of Go `runReorgJob`: `reorg_fn` starts on its
    /// own thread unless the job's reorganization already runs, and this
    /// step waits for it at most one progress interval; a step the interval ends records the rows
    /// (`rc.getRowCount`) and the warnings so far (`mergeWarningsIntoJob`).
    fn run(
        &self,
        reorg: &AddIndexReorg,
        sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
        step_cancelled: &Arc<AtomicBool>,
        warnings: &mut Vec<(u16, String, i64)>,
        check_owner: &dyn Fn() -> Result<(), String>,
        reorg_fn: impl FnOnce(Arc<AtomicI64>, Arc<Mutex<Vec<(u16, String, i64)>>>) -> Result<ReorgResult, ClusterDdlError>
            + Send
            + 'static,
    ) -> Result<ReorgResult, ClusterDdlError> {
        let (done, rows, reorg_warnings) = {
            let mut slot = self.lock();
            let ctx = slot.get_or_insert_with(|| {
                let (done_tx, done) = tidb_goruntime::chan::bounded(1);
                let rows = Arc::new(AtomicI64::new(reorg.row_count));
                let reorg_warnings = Arc::new(Mutex::new(Vec::new()));
                let (thread_rows, thread_warnings) = (Arc::clone(&rows), Arc::clone(&reorg_warnings));
                // The reorganization reads the vardef values of the
                // keyspace whose DDL step starts it (design §6.3).
                tidb_goruntime::go::spawn_os_thread(tidb_cpuprofile::labels::inherit(tidb_vardef::snapshot::inherit(move || {
                    let _ = done_tx.send(reorg_fn(thread_rows, thread_warnings));
                })));
                ReorgCtx {
                    step_cancelled: Arc::clone(step_cancelled),
                    done,
                    row_count: rows,
                    warnings: reorg_warnings,
                    max_progress: 0.0,
                }
            });
            (ctx.done.clone(), Arc::clone(&ctx.row_count), Arc::clone(&ctx.warnings))
        };
        let take_warnings = |warnings: &mut Vec<(u16, String, i64)>| {
            let part = std::mem::take(&mut *reorg_warnings.lock().unwrap_or_else(std::sync::PoisonError::into_inner));
            super::backfilling::merge_warnings(warnings, part);
        };
        match done.recv_timeout(update_progress_interval()) {
            Ok(result) => {
                take_warnings(warnings);
                self.lock().take();
                let rows = rows.load(Ordering::SeqCst);
                let result = result.or_else(|error| failed_reorg(error, rows, check_owner));
                // Go returns a cancelled job's error before it looks at the
                // partial counts.
                if !matches!(result, Ok(ReorgResult::Interrupted)) {
                    log_reorg_job_done(reorg.job_id, rows, &result);
                    self.update_backfill_progress(sess_pool, reorg, rows);
                }
                // Go `runReorgJob` returns the reorganization's error as it
                // is, and every caller answers `ErrWaitReorgTimeout` as its
                // own wait timing out: the job keeps its state and re-runs.
                result.map(|result| match result {
                    ReorgResult::Failed { rows, error }
                        if error.equal(&tidb_dbterror::ERR_WAIT_REORG_TIMEOUT) =>
                    {
                        ReorgResult::Progress(rows)
                    }
                    result => result,
                })
            }
            Err(tidb_goruntime::chan::RecvTimeoutError::Timeout) => {
                let rows = rows.load(Ordering::SeqCst);
                self.update_backfill_progress(sess_pool, reorg, rows);
                take_warnings(warnings);
                tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/onRunReorgJobTimeout", &mut ());
                Ok(ReorgResult::Progress(rows))
            }
            Err(tidb_goruntime::chan::RecvTimeoutError::Disconnected) => {
                self.lock().take();
                Err(ClusterDdlError::backfill_message("the reorganization ended without a result".to_owned()))
            }
        }
    }

    /// Go `updateBackfillProgress`: the progress gauge of the job's backfill
    /// phase, which does not go back while the reorganization runs.
    fn update_backfill_progress(
        &self,
        sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
        reorg: &AddIndexReorg,
        added_row_count: i64,
    ) {
        let label = crate::backfill_metrics::backfill_progress_label(reorg.metric.job_type, reorg.merging);
        if label.is_empty() {
            return;
        }
        let mut progress = 0.0;
        if added_row_count != 0 {
            let total_count = get_table_estimated_count(sess_pool, &reorg.table);
            // Only update progress when the total is relatively precise.
            if total_count > 0 && total_count != tidb_stats::table::PSEUDO_ROW_COUNT {
                progress = (added_row_count as f64 / total_count as f64).min(1.0);
            }
            // Go `reorgCtx.setMaxProgress`.
            if let Some(ctx) = self.lock().as_mut() {
                ctx.max_progress = ctx.max_progress.max(progress);
                progress = ctx.max_progress;
            }
            tidb_ddl_logutil::ddl_logger().debug(
                "update backfill progress",
                &[
                    tidb_log::Field::new("progress", tidb_log::Value::F64(progress)),
                    tidb_log::Field::new("addedRowCount", tidb_log::Value::I64(added_row_count)),
                    tidb_log::Field::new("estimated totalCount", tidb_log::Value::I64(total_count)),
                ],
            );
        }
        // Go's `reorgInfo.PhysicalTableID` is the partition the handle is at.
        let physical_table_id = match &reorg.stage {
            ReorgStageRequest::Run(handle) => handle.physical_id,
            _ => reorg.table.id,
        };
        tidb_metrics::ddl::get_backfill_progress_by_table_id(
            reorg.metric.backfill_metrics_table_id(physical_table_id, label),
            label,
            &reorg.schema_name.to_utf8_lossy_go(),
            reorg.table.name.original(),
            &reorg.metric.col_or_idx_name,
        )
        .set(progress * 100.0);
    }
}

/// Go `runReorgJob`'s "run reorg job done".
fn log_reorg_job_done(job_id: i64, rows: i64, result: &Result<ReorgResult, ClusterDdlError>) {
    let error = match result {
        Err(error) => Some(error.to_string()),
        Ok(ReorgResult::Failed { error, .. }) => Some(error.to_string()),
        Ok(ReorgResult::AutoPaused { error, .. }) => {
            Some(error.as_ref().map_or_else(|| "paused".to_owned(), ToString::to_string))
        }
        Ok(_) => None,
    };
    let mut fields = vec![
        tidb_log::Field::new("jobID", tidb_log::Value::I64(job_id)),
        tidb_log::Field::new("handled rows", tidb_log::Value::I64(rows)),
    ];
    match error {
        Some(error) => {
            fields.push(zap_error(error));
            tidb_ddl_logutil::ddl_logger().warn("run reorg job done", &fields);
        }
        None => tidb_ddl_logutil::ddl_logger().info("run reorg job done", &fields),
    }
}

/// Go `getTableEstimatedCount`: the statistics' row count of the table, or
/// of the partitions a partition reorganization drops; the pseudo count
/// when it is not known.
fn get_table_estimated_count(
    sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    table: &tidb_model::TableInfo,
) -> i64 {
    let dropping: Vec<_> = table.get_partition_info().map_or_else(Vec::new, |partition| {
        partition.read().dropping_definitions.snapshot().iter().map(|def| def.id.to_string()).collect()
    });
    let rows = if dropping.is_empty() {
        sess_pool.exec_restricted_sql_with(
            &[],
            "select table_rows from information_schema.tables where tidb_table_id=%?",
            &[tidb_sqlescape::SqlArg::Signed(table.id)],
        )
    } else {
        // Go passes the IDs as one quoted string, which matches the first
        // partition only, and reads the DECIMAL sum as an integer.
        sess_pool.exec_restricted_sql_with(
            &[],
            &format!(
                "select cast(sum(table_rows) as signed) from information_schema.partitions where tidb_partition_id in ({})",
                dropping.join(",")
            ),
            &[],
        )
    };
    match rows.as_deref() {
        Ok([row]) => match row.first() {
            Some(count) if !count.is_null() && count.get_int64() != 0 => count.get_int64(),
            _ => tidb_stats::table::PSEUDO_ROW_COUNT,
        },
        _ => tidb_stats::table::PSEUDO_ROW_COUNT,
    }
}

impl Drop for ReorgSlot {
    fn drop(&mut self) {
        self.cancel_step();
    }
}

/// The interval of Go `runOneJobStep`'s job-cancelled ticker.
const CHECK_JOB_CANCELLED_INTERVAL: Duration = Duration::from_secs(2);

/// Go `runOneJobStep`'s job-cancelled checker: every two seconds it asks
/// `sysTblMgr.GetJobByID` for the job and cancels the step's context once
/// the job is cancelling, cancelled, pausing or paused; it ends with the
/// step, or when the job is gone. It answers the cause the step's context is
/// cancelled with, if it is.
fn check_job_cancelled(
    job_id: i64,
    get_job_by_id: impl Fn() -> Result<Option<tidb_model::Job>, ClusterDdlError>,
    interval: Duration,
    stopped: tidb_goruntime::chan::Receiver<()>,
) -> Option<tidb_terror::MysqlError> {
    while let Err(tidb_goruntime::chan::RecvTimeoutError::Timeout) = stopped.recv_timeout(interval) {
        match get_job_by_id() {
            Ok(Some(job)) => {
                // Go injects the step's job before it reads the latest; this
                // checker holds only the job's id, so it passes the job it
                // read.
                tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/checkJobCancelled", &mut job.clone());
                let fields = [
                    tidb_log::Field::new("job_id", tidb_log::Value::I64(job_id)),
                    tidb_log::Field::string("state", job.state.to_string()),
                ];
                match job.state {
                    JobState::CANCELLING | JobState::CANCELLED => {
                        tidb_ddl_logutil::ddl_logger().info("job is cancelled", &fields);
                        return Some(tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_CANCELLED_DDL_JOB));
                    }
                    JobState::PAUSING | JobState::PAUSED => {
                        tidb_ddl_logutil::ddl_logger().info("job is paused", &fields);
                        return Some(tidb_terror::MysqlError::from_terror(
                            &tidb_dbterror::ERR_PAUSED_DDL_JOB.gen_with_stack_by_args(&[job_id.into()]),
                        ));
                    }
                    _ => {}
                }
            }
            Ok(None) => return None,
            Err(error) => tidb_ddl_logutil::ddl_logger().error(
                "get job failed, will retry later",
                &[
                    tidb_log::Field::new("job_id", tidb_log::Value::I64(job_id)),
                    zap_error(error),
                ],
            ),
        }
    }
    None
}

/// Go `runOneJobStep`'s step context (`jobCtx.stepCtx`) around `work`, which
/// waits or runs SQL under it: cancelled with its cause when the job is
/// cancelled or paused, and when this node stops owning the DDL (the end of
/// the context's parent).
pub(crate) fn with_step_ctx<T>(
    sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    job_id: i64,
    check_owner: &(dyn Fn() -> Result<(), String> + Sync),
    work: impl FnOnce(&tidb_gocontext::Context) -> T,
) -> T {
    let (ctx, cancel) = tidb_gocontext::Context::with_cancel_cause(&tidb_gocontext::Context::background());
    tidb_goruntime::thread::scope(|scope| {
        let (_stop_checking_job_cancelled, stopped) = tidb_goruntime::chan::unbounded::<()>();
        scope.spawn(move || {
            let get_job = || {
                if check_owner().is_err() {
                    cancel.cancel(Some(Arc::new(tidb_terror::MysqlError::from_terror(&tidb_dbterror::ERR_NOT_OWNER))));
                    return Ok(None);
                }
                latest_job(sess_pool, job_id)
            };
            if let Some(cause) = check_job_cancelled(job_id, get_job, CHECK_JOB_CANCELLED_INTERVAL, stopped) {
                cancel.cancel(Some(Arc::new(cause)));
            }
        });
        work(&ctx)
    })
}

/// Go `context.Cause(jobCtx.stepCtx)` of a cancelled step.
pub(crate) fn step_ctx_cause(ctx: &tidb_gocontext::Context) -> Option<tidb_terror::MysqlError> {
    ctx.cause()?.downcast_ref::<tidb_terror::MysqlError>().cloned()
}

/// Go `sysTblMgr.GetJobByID` on a session of the DDL pool.
pub(crate) fn latest_job(
    sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    job_id: i64,
) -> Result<Option<tidb_model::Job>, ClusterDdlError> {
    let manager = crate::sys_tbl_mgr(sess_pool).map_err(|error| ClusterDdlError::backfill(&error))?;
    match tidb_ddl_systable::Manager::get_job_by_id(&manager, job_id) {
        Ok(job) => Ok(job.job.map(|job| job.read().clone())),
        Err(tidb_ddl_systable::SystemTableManagerError::NotFound) => Ok(None),
        Err(error) => Err(ClusterDdlError::backfill(&error)),
    }
}

/// The read of Go `reorgInfo.UpdateConfigFromSysTbl`: the job as its table has
/// it now, if it runs and `ADMIN ALTER DDL JOBS` may have changed it.
pub(super) fn latest_alterable_job(
    sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    job_id: i64,
) -> Option<tidb_model::Job> {
    let job = latest_job(sess_pool, job_id).and_then(|job| {
        job.ok_or_else(|| ClusterDdlError::backfill(&tidb_ddl_systable::SystemTableManagerError::NotFound))
    });
    match job {
        Ok(job) => Some(job).filter(|job| job.state == JobState::RUNNING && job.is_alterable()),
        Err(error) => {
            tidb_ddl_logutil::ddl_logger().warn(
                "failed to get latest job from system table",
                &[tidb_log::Field::new("jobID", tidb_log::Value::I64(job_id)), zap_error(error)],
            );
            None
        }
    }
}

/// Go `runReorgJob` from the persisted handle: every physical table from
/// the handle's on, each in batches of `batch_size` rows (or temporary
/// entries, for each index in turn while merging).
#[allow(clippy::too_many_arguments)]
fn run_reorg<S>(
    opener: &Arc<TikvStorage<S>>,
    backfiller: &dyn IndexBackfiller,
    sess_pool_arc: &Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
    reorg: &AddIndexReorg,
    handle: &ReorgHandle,
    step_cancelled_arc: &Arc<AtomicBool>,
    reorg_slot: &ReorgSlot,
    warnings: &mut Vec<(u16, String, i64)>,
) -> Result<ReorgResult, ClusterDdlError>
where
    S: StoreClient,
{
    let sess_pool = sess_pool_arc.as_ref();
    // Go `addTableIndex`: an ingest job with a distributed reorg runs both
    // its read step and its temp-index merge as a DXF task; a local ingest
    // reads through the backend and merges as the transactional path does.
    let ingest_job = if reorg.column.is_none() && !reorg.clean_up_global_index && reorg.partition_phase.is_none() {
        latest_job(sess_pool, reorg.job_id)?
            .map(|job| {
                reorg
                    .sub_job
                    .and_then(|sequence| {
                        job.multi_schema_info.as_ref().and_then(|multi| {
                            multi.read().sub_jobs.get(sequence as usize).map(|sub| sub.read().to_proxy_job(&job, sequence as i64))
                        })
                    })
                    .unwrap_or(job)
            })
            .filter(|job| job.reorg_meta.as_ref().is_some_and(|meta| meta.read().reorg_type == tidb_model::ReorgType::INGEST))
    } else {
        None
    };
    let request = reorg;
    let (opener, pool, reorg, step_cancelled) =
        (Arc::clone(opener), Arc::clone(sess_pool_arc), reorg.clone(), Arc::clone(step_cancelled_arc));
    if let Some(job) = ingest_job.clone().filter(|job| job.reorg_meta.as_ref().is_some_and(|m| m.read().is_dist_reorg)) {
        return reorg_slot.run(request, sess_pool, step_cancelled_arc, warnings, &|| backfiller.check_owner(), move |total, _| {
            // Go `isReorgRunnable(stepCtx, true)`: a distributed
            // reorganization does not check the ownership.
            dist::execute_dist_task(&opener, pool.as_ref(), &reorg, &job, &|| Ok(()), &step_cancelled, &total)
        });
    }
    // Go's local `reorgFn` (the txn backfill, the local ingest, the temp
    // index merge) on the job's `reorgCtx`; `isReorgRunnable(ctx, false)`
    // checks the worker's ownership.
    let (backfiller, handle) = (backfiller.shared(), handle.clone());
    let owner = backfiller.shared();
    reorg_slot.run(request, sess_pool, step_cancelled_arc, warnings, &|| owner.check_owner(), move |total, warnings| {
        let check_owner = || backfiller.check_owner();
        let reorg_fn = || {
            // Go `reorgPartitionDataAndIndex`: after the rows are copied,
            // before the indexes are built.
            if reorg.partition_phase == Some(crate::cluster_ddl::add_index::PartitionReorgPhase::AddingIndexes)
                && tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/reorgPartitionAfterDataCopy").is_some_and(|val| val.bool())
            {
                panic!("panic test in reorgPartitionAfterDataCopy");
            }
            // Go `modifyTableColumn`'s `mockInfiniteReorgLogic`: the
            // column rewrite signals it runs and waits for its step context
            // to be cancelled.
            if reorg.column.is_some()
                && tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockInfiniteReorgLogic").is_some()
            {
                let _ = TEST_REORG_GOROUTINE_RUNNING.0.send(());
                while !step_cancelled.load(Ordering::SeqCst) {
                    tidb_goruntime::proc::sleep(Duration::from_millis(10));
                }
                // Job is cancelled. So it can't be done.
                let error = tidb_terror::MysqlError::from_terror(
                    &tidb_dbterror::ERR_CANCELLED_DDL_JOB.gen_with_stack_by_args(&[]),
                );
                return Ok(sql_failure(&error, total.load(Ordering::SeqCst)));
            }
            LocalReorg {
                opener: &opener,
                backfiller: backfiller.as_ref(),
                sess_pool: pool.as_ref(),
                reorg: &reorg,
                ingest_job: ingest_job.filter(|_| !reorg.merging),
                check_owner: &check_owner,
                step_cancelled: &step_cancelled,
                total: &total,
                warnings: &warnings,
            }
            .run(&handle)
        };
        // Go's `reorgFn` of `runReorgJobAndHandleErr`, `doReorgWorkForModifyColumn`,
        // `onDropTablePartition` and `doPartitionReorgWork` recovers a panic as `ErrCancelledDDLJob`,
        // which rolls the job back.
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(reorg_fn)).unwrap_or_else(|panic| {
            tidb_util::misc::recover("ddl", reorg_panic_func_info(&reorg), panic);
            let error = tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_CANCELLED_DDL_JOB.gen_with_stack(reorg_panic_message(&reorg)),
            );
            Ok(sql_failure(&error, total.load(Ordering::SeqCst)))
        })
    })
}

/// The `funcInfo` of a recovered reorganization panic: the Go function whose
/// `reorgFn` recovers it.
fn reorg_panic_func_info(reorg: &AddIndexReorg) -> &'static str {
    if reorg.clean_up_global_index {
        "onDropTablePartition"
    } else if reorg.partition_phase.is_some() {
        "doPartitionReorgWork"
    } else if reorg.column.is_some() {
        "onModifyColumn"
    } else {
        "onCreateIndex"
    }
}

/// The message of a recovered reorganization panic: Go's `reorgFn` of each
/// kind of job.
fn reorg_panic_message(reorg: &AddIndexReorg) -> String {
    let table = &reorg.table;
    let name = table.name.original();
    if reorg.clean_up_global_index {
        return "drop partition panic".to_owned();
    }
    if reorg.partition_phase.is_some() {
        return format!("reorganize partition for table `{name}` panic");
    }
    if let Some(column) = &reorg.column {
        let old_column = table.columns.iter_deref().find(|stored| stored.read().id == column.old_column_id);
        let old_name = old_column.map(|stored| stored.read().name.original().to_owned()).unwrap_or_default();
        return format!("modify table `{name}` column `{old_name}` panic");
    }
    let index = table.indices.iter_deref().find(|stored| reorg.index_ids.first() == Some(&stored.read().id));
    let index_name = index.map(|stored| stored.read().name.original().to_owned()).unwrap_or_default();
    format!("add table `{name}` index `{index_name}` panic")
}

/// Go `TestReorgGoroutineRunning` (`ddl/column.go`): only used in test to
/// indicate the reorg goroutine has been started (an unbuffered channel).
pub static TEST_REORG_GOROUTINE_RUNNING: std::sync::LazyLock<(
    tidb_goruntime::chan::Sender<()>,
    tidb_goruntime::chan::Receiver<()>,
)> = std::sync::LazyLock::new(|| tidb_goruntime::chan::bounded(0));

/// Go `reorgInfo.UpdateConfigFromSysTbl`: the concurrency and batch size a
/// running job has now.
fn update_config_from_sys_tbl(
    sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    reorg: &AddIndexReorg,
    vardef: &tidb_vardef::VardefSnapshot,
) -> Option<(usize, usize)> {
    let job = latest_alterable_job(sess_pool, reorg.job_id)?;
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/checkReorgWorkerCnt", &mut job.clone());
    Some((crate::cluster_ddl::add_index::job_concurrency(&job, vardef), crate::cluster_ddl::add_index::job_batch_size(&job, vardef)))
}

/// Go's local `reorgFn` (`addTableIndex`, `updatePhysicalTableRow`,
/// `cleanupGlobalIndexes`): every physical table's backfill or temp-index
/// merge, `total` and `warnings` counting as it goes.
struct LocalReorg<'a, S: StoreClient> {
    opener: &'a Arc<TikvStorage<S>>,
    backfiller: &'a dyn IndexBackfiller,
    sess_pool: &'a dyn tidb_ddl_build::session_pool::DdlSessionPool,
    reorg: &'a AddIndexReorg,
    /// The job, when its rows are ingested locally.
    ingest_job: Option<tidb_model::Job>,
    check_owner: &'a (dyn Fn() -> Result<(), String> + Sync),
    step_cancelled: &'a AtomicBool,
    total: &'a Arc<AtomicI64>,
    warnings: &'a Mutex<Vec<(u16, String, i64)>>,
}

impl<S: StoreClient> LocalReorg<'_, S> {
    /// The physical tables from `handle`'s on.
    fn run(&self, handle: &ReorgHandle) -> Result<ReorgResult, ClusterDdlError> {
        let reorg = self.reorg;
        let first = reorg.physical_ids.iter().position(|id| *id == handle.physical_id).unwrap_or(0);
        for physical_id in reorg.physical_ids.iter().copied().skip(first) {
            let resuming = physical_id == reorg.physical_ids[first];
            let handle = if resuming {
                let element = Element { id: handle.element.id, type_key: self.element_type() };
                ReorgHandle { physical_id, element, ..handle.clone() }
            } else {
                match self.update_reorg_info(handle, physical_id)? {
                    Ok(handle) => handle,
                    Err(failed) => return Ok(failed),
                }
            };
            log_start_of_physical_table(reorg, &handle, resuming);
            match self.add_physical_table_index(&handle)? {
                ReorgResult::Done(_) => {}
                other => return Ok(other),
            }
        }
        if reorg.table.get_partition_info().is_some() {
            // Go's last `updateReorgInfo` finds no next partition and still
            // reaches `afterUpdatePartitionReorgInfo`.
            after_update_partition_reorg_info(self.sess_pool, reorg)?;
        }
        if reorg.partition_phase == Some(crate::cluster_ddl::add_index::PartitionReorgPhase::UntouchedGlobalIndexes) {
            tidb_ddl_logutil::ddl_logger().info(
                "Non touched partitions done",
                &[tidb_log::Field::new("jobID", tidb_log::Value::I64(reorg.job_id))],
            );
        }
        Ok(ReorgResult::Done(self.total.load(Ordering::SeqCst)))
    }

    /// Go `reorgInfo.currElement.TypeKey`.
    fn element_type(&self) -> Vec<u8> {
        reorg_element(self.reorg).map_or(INDEX_ELEMENT_KEY, |(_, kind)| kind).to_vec()
    }

    /// Go `updateReorgInfo` after the previous partition: the next partition
    /// (an empty one too) and its range, persisted, then
    /// `afterUpdatePartitionReorgInfo`.
    fn update_reorg_info(
        &self,
        previous: &ReorgHandle,
        physical_id: i64,
    ) -> Result<Result<ReorgHandle, ReorgResult>, ClusterDdlError> {
        let (start_key, end_key) = match self.next_partition_range(physical_id)? {
            Ok(range) => range,
            Err(error) => return Ok(Err(sql_failure(&error, self.total.load(Ordering::SeqCst)))),
        };
        let first_merged = if self.reorg.merging { self.reorg.index_ids.first() } else { None };
        let handle = ReorgHandle {
            element: Element {
                id: *first_merged.unwrap_or(&previous.element.id),
                type_key: self.element_type(),
            },
            start_key,
            end_key,
            physical_id,
        };
        let updated = update_reorg_meta(self.sess_pool, self.reorg, &handle);
        log_next_partition(self.reorg, &handle, updated.err());
        after_update_partition_reorg_info(self.sess_pool, self.reorg)?;
        Ok(Ok(handle))
    }

    /// Go `getNextPartitionInfo`'s range: the partition's rows, or the
    /// temporary entries of every index being merged. An empty table has no
    /// start and no end.
    #[allow(clippy::type_complexity)]
    fn next_partition_range(
        &self,
        physical_id: i64,
    ) -> Result<Result<(Vec<u8>, Vec<u8>), MysqlError>, ClusterDdlError> {
        // Go `getNextPartitionInfo`: a test moves the cached txn safe
        // point to now before the next partition is read.
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/mockUpdateCachedSafePoint", |val| {
            if val.bool() {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |since| since.as_millis() as u64);
                self.opener.store().store().update_txn_safe_point_cache(now << 18, std::time::Instant::now());
                tidb_goruntime::proc::sleep(Duration::from_secs(3));
            }
        });
        if let ([first, ..], [.., last], true) = (&self.reorg.index_ids[..], &self.reorg.index_ids[..], self.reorg.merging) {
            return Ok(Ok((temp_index_range(physical_id, *first).0, temp_index_range(physical_id, *last).1)));
        }
        let store = snapshot_tables(reorg_snapshot(self.opener, self.opener.current_version()?, self.reorg));
        let range = table_backfill::get_table_range(&store, self.reorg.table.name.original(), physical_id);
        Ok(range.map(Option::unwrap_or_default))
    }

    /// Go `addPhysicalTableIndex`: the whole row range for a backfill, each
    /// index's temporary range for a merge.
    fn add_physical_table_index(&self, handle: &ReorgHandle) -> Result<ReorgResult, ClusterDdlError> {
        if !self.reorg.merging {
            return self.write_physical_range(None, handle);
        }
        let index_ids = &self.reorg.index_ids;
        let first = index_ids.iter().position(|id| *id == handle.element.id).unwrap_or(0);
        for (offset, index_id) in index_ids[first..].iter().enumerate() {
            let (start, end_key) = temp_index_range(handle.physical_id, *index_id);
            let start_key = if offset == 0 { handle.start_key.clone().max(start) } else { start };
            let range = ReorgHandle {
                element: Element { id: *index_id, type_key: handle.element.type_key.clone() },
                start_key,
                end_key,
                ..handle.clone()
            };
            match self.write_physical_range(Some(*index_id), &range)? {
                ReorgResult::Done(_) => {}
                other => return Ok(other),
            }
        }
        Ok(ReorgResult::Done(self.total.load(Ordering::SeqCst)))
    }

    /// The rows of `handle`'s range, or one index's temporary entries, up to
    /// the executor that Go `writePhysicalTableRecord` starts.
    fn write_physical_range(&self, index_id: Option<i64>, handle: &ReorgHandle) -> Result<ReorgResult, ClusterDdlError> {
        if handle.start_key >= handle.end_key {
            return Ok(ReorgResult::Done(self.total.load(Ordering::SeqCst)));
        }
        // Go `writePhysicalTableRecord`'s `beforeWritePhysicalTableRecord`
        // call with `(reorgInfo.Job, startKey)` (40314ab235e).
        if tidb_failpoint::has_active_failpoints() {
            if let Some(job) = latest_job(self.sess_pool, self.reorg.job_id)? {
                tidb_failpoint::inject_call(
                    "github.com/pingcap/tidb/pkg/ddl/beforeWritePhysicalTableRecord",
                    &mut (job, handle.start_key.clone()),
                );
            }
        }
        // Go `writePhysicalTableRecord`, before it picks local ingest or
        // the txn backfill.
        if let Some(value) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/MockCaseWhenParseFailure") {
            if value.bool() {
                let error_count = latest_job(self.sess_pool, self.reorg.job_id)?.map_or(0, |job| job.error_count);
                return Err(ClusterDdlError::backfill_message(format!(
                    "job.ErrCount:{error_count}, mock unknown type: ast.whenClause."
                )));
            }
        }
        if let Some(job) = &self.ingest_job {
            let pool = self
                .backfiller
                .session_pool()
                .ok_or_else(|| ClusterDdlError::backfill_message("ingest requires the DDL session pool"))?;
            let _ = update_reorg_meta(self.sess_pool, self.reorg, handle);
            return ingest::add_index_with_local_ingest(
                self.opener,
                self.backfiller,
                pool,
                self.reorg,
                job,
                handle,
                self.check_owner,
                self.step_cancelled,
                self.total,
            );
        }
        let counters = crate::backfill_metrics::BackfillCounters::new(self.reorg, handle.physical_id);
        let vardef = tidb_vardef::snapshot::current();
        let backfill_data = |start: &[u8], end: &[u8], batch_size: usize| match index_id {
            Some(index_id) => merge_temp_index_batch(
                "AddIndexMergeDataInTxn",
                self.opener,
                self.backfiller,
                self.reorg,
                &vardef,
                handle.physical_id,
                index_id,
                start,
                end,
                batch_size,
                self.check_owner,
                self.step_cancelled,
                &counters.conflict,
            )
            // Go `AddIndexMergeDataInTxn`, after the batch.
            .inspect(|step| {
                if let BatchStep::Advanced { scanned, added, .. } = step {
                    tidb_metrics::ddl_ingest_collector::ddl_set_temp_index_scan_and_merge(
                        self.reorg.table.id,
                        *scanned,
                        *added,
                    );
                }
            }),
            None => run_batch(
                self.opener,
                self.backfiller,
                self.reorg,
                &vardef,
                handle.physical_id,
                start,
                end,
                batch_size,
                None,
                self.check_owner,
                self.step_cancelled,
            ),
        };
        let reload_config = || update_config_from_sys_tbl(self.sess_pool, self.reorg, &vardef);
        let range_end_key = |start: &[u8], end: &[u8]| {
            let snap = reorg_snapshot(self.opener, u64::MAX, self.reorg);
            table_backfill::get_range_end_key(&snapshot_tables(snap), start, end)
                .map_err(|error| ClusterDdlError::IndexBackfill(table_backfill::index_backfill_error(error)))
        };
        let update_reorg_meta = |next_key: &[u8]| {
            let next = ReorgHandle {
                start_key: next_key.to_vec(),
                ..handle.clone()
            };
            let _ = update_reorg_meta(self.sess_pool, self.reorg, &next);
        };
        let region_store = self.backfiller.region_store();
        let job_query = self.reorg.query.to_utf8_lossy_go();
        let exec = BackfillExecutor {
            job: crate::job_ctx::JobKey::new(self.opener.keyspace_id(), self.reorg.job_id),
            job_query: &job_query,
            worker_type: backfiller_type(self.reorg),
            region_store: region_store.as_deref(),
            physical_id: handle.physical_id,
            concurrency: self.reorg.concurrency,
            batch_size: self.reorg.batch_size,
            reload_config: &reload_config,
            // Go `getActualEndKey`: the temp-index merge keeps the region
            // end; the row workers stop at the rows the range has.
            shrink_end_key: index_id.is_none(),
            backfill_data: &backfill_data,
            range_end_key: &range_end_key,
            update_reorg_meta: &update_reorg_meta,
            metric_counter: counters.metric.clone(),
        };
        let mut warnings = Vec::new();
        let written = write_physical_table_record(&exec, &handle.start_key, &handle.end_key, self.total, &mut warnings);
        super::backfilling::merge_warnings(
            &mut self.warnings.lock().unwrap_or_else(std::sync::PoisonError::into_inner),
            warnings,
        );
        Ok(match written?.0 {
            TableRecordOutcome::Done => ReorgResult::Done(self.total.load(Ordering::SeqCst)),
            TableRecordOutcome::Interrupted => ReorgResult::Interrupted,
            TableRecordOutcome::Failed(error) => {
                ReorgResult::Failed { error, rows: self.total.load(Ordering::SeqCst) }
            }
        })
    }
}

/// Go `failpoint.InjectCall("afterUpdatePartitionReorgInfo", reorgInfo.Job)`;
/// the job is read only while the failpoint is enabled.
fn after_update_partition_reorg_info(
    sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    reorg: &AddIndexReorg,
) -> Result<(), ClusterDdlError> {
    const NAME: &str = "github.com/pingcap/tidb/pkg/ddl/afterUpdatePartitionReorgInfo";
    if tidb_failpoint::eval(NAME).is_some() {
        if let Some(mut job) = latest_job(sess_pool, reorg.job_id)? {
            tidb_failpoint::inject_call(NAME, &mut job);
        }
    }
    Ok(())
}

/// Go `BackfillData` for one batch of `[start, end)`, in its own
/// transaction, after Go's `isReorgRunnable`.
#[allow(clippy::too_many_arguments)]
fn run_batch(
    store: &dyn Storage,
    backfiller: &dyn IndexBackfiller,
    reorg: &AddIndexReorg,
    vardef: &tidb_vardef::VardefSnapshot,
    physical_id: i64,
    start: &[u8],
    end: &[u8],
    batch_size: usize,
    merge_index: Option<i64>,
    check_owner: &(dyn Fn() -> Result<(), String> + Sync),
    step_cancelled: &AtomicBool,
) -> Result<BatchStep, ClusterDdlError> {
    // Go's merge workers run each batch in `RunInNewTxn(..., false, ...)`
    // and retry a conflict themselves (`merge_temp_index_batch`); the other
    // backfill workers' transactions are retryable.
    // Go `addIndexTxnWorker.BackfillData` / `cleanUpIndexWorker.BackfillData`.
    if merge_index.is_none()
        && reorg.partition_phase.is_none()
        && reorg.column.is_none()
        && tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/errorMockPanic").is_some_and(|val| val.bool())
    {
        panic!("panic test");
    }
    let opr_start_time = std::time::Instant::now();
    let ctx = crate::job_ctx::backfill_ctx(crate::job_ctx::JobKey::new(store.keyspace_id(), reorg.job_id));
    let step = run_in_new_txn(&ctx, store, merge_index.is_none(), |txn| {
        if !reorg_runnable(step_cancelled, check_owner)? {
            return Ok(BatchStep::Interrupted);
        }
        update_txn_entry_size_limit_if_needed(txn, vardef);
        // Go `cleanUpIndexWorker.BackfillData`: it frees space.
        let disk_full_opt = match reorg.clean_up_global_index {
            true => DiskFullOpt::AllowedOnAlmostFull,
            false => DiskFullOpt::NotAllowedOnFull,
        };
        set_job_options(store, txn, reorg, disk_full_opt);
        // Go `updateColumnWorker.BackfillData`: TiCDC does not want a column
        // change's rewritten rows.
        if reorg.column.is_some() {
            let mut txn_source = 0;
            tidb_kv::set_lossy_ddl_reorg_source(&mut txn_source, tidb_kv::LOSSY_DDL_COLUMN_REORG_SOURCE)
                .expect("the column reorg source is in range");
            txn.set_txn_source(txn_source);
        }
        let work = match merge_index {
            Some(index_id) => AddIndexReorgWork::Merge {
                index_id,
                physical_id,
                start,
                end,
                batch_size,
            },
            None if reorg.partition_phase
                == Some(crate::cluster_ddl::add_index::PartitionReorgPhase::CopyRows) =>
            {
                AddIndexReorgWork::PartitionCopy { physical_id, start, end, batch_size }
            }
            None if reorg.clean_up_global_index => {
                AddIndexReorgWork::CleanUpGlobalIndex { physical_id, start, end, batch_size }
            }
            None if reorg.column.is_some() => {
                AddIndexReorgWork::UpdateColumn { physical_id, start, end, batch_size }
            }
            None => AddIndexReorgWork::Backfill { physical_id, start, end, batch_size },
        };
        let index_backfill = matches!(work, AddIndexReorgWork::Backfill { .. });
        let batch =
            backfiller.backfill_data(reorg, work, &*txn.table_storage()?).map_err(ClusterDdlError::IndexBackfill)?;
        // Go `handleBackfillTask` (455bee4611b): an index backfill's rows are
        // the ones it scanned, so a partial index whose predicate excludes
        // rows still reports them: one record per index, except that a
        // partition reorganization builds one element at a time.
        let row_count = if !index_backfill {
            batch.added
        } else if reorg.partition_phase.is_some() {
            batch.scanned
        } else {
            batch.scanned / reorg.index_ids.len() as u64
        };
        for key in batch.locks {
            txn.stage(BufferMutation::lock_only(key).map_err(|error| ClusterDdlError::backfill(&error))?)?;
        }
        Ok(BatchStep::Advanced {
            next_key: batch.next_key,
            done: batch.done,
            scanned: batch.scanned,
            added: batch.added,
            row_count,
            batch_warnings: batch.warnings,
        })
    });
    let step = match step {
        Err(ClusterDdlError::IndexBackfill(error)) => Ok(BatchStep::Failed(error)),
        step => step,
    };
    // Go's workers' `BackfillData`, after the batch's transaction.
    let log_slow = |slow_msg| tidb_ddl_build::backfilling::log_slow_operations(opr_start_time.elapsed(), slow_msg, 3000);
    if merge_index.is_none() {
        if reorg.partition_phase == Some(crate::cluster_ddl::add_index::PartitionReorgPhase::CopyRows) {
            // Go `reorgPartitionWorker.BackfillData`.
            log_slow("BackfillData");
        } else if reorg.clean_up_global_index {
            // Go `cleanUpIndexWorker.BackfillData`.
            log_slow("cleanUpIndexBackfillDataInTxn");
            crate::index::inject_mock_dml_execution();
        } else if reorg.column.is_some() {
            log_slow("BackfillData");
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/mockUpdateColumnWorkerStuck", &mut ());
        } else {
            // Go `addIndexTxnWorker.BackfillData`.
            log_slow("AddIndexBackfillData");
            crate::index::inject_mock_dml_execution();
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/mockAddIndexTxnWorkerStuck", &mut ());
        }
    }
    step
}

/// Go `mergeIndexWorker.BackfillData` and `mergeTempIndexWorker.handleOneRange`:
/// one batch of the temporary index `index_id` merged in its own
/// transaction; a retryable transaction error (Go `kv.IsTxnRetryableError`)
/// retries it with the batch halved after `kv.BackOff`. The halved size
/// lasts for this batch only (Go restores `batchCnt` on return).
#[allow(clippy::too_many_arguments)]
pub(super) fn merge_temp_index_batch(
    slow_msg: &str,
    store: &dyn Storage,
    backfiller: &dyn IndexBackfiller,
    reorg: &AddIndexReorg,
    vardef: &tidb_vardef::VardefSnapshot,
    physical_id: i64,
    index_id: i64,
    start: &[u8],
    end: &[u8],
    batch_size: usize,
    check_owner: &(dyn Fn() -> Result<(), String> + Sync),
    step_cancelled: &AtomicBool,
    conflict_counter: &prometheus::Counter,
) -> Result<BatchStep, ClusterDdlError> {
    let opr_start_time = std::time::Instant::now();
    let mut batch_cnt = batch_size;
    let mut attempts: u32 = 0;
    loop {
        attempts += 1;
        let step = run_batch(
            store,
            backfiller,
            reorg,
            vardef,
            physical_id,
            start,
            end,
            batch_cnt,
            Some(index_id),
            check_owner,
            step_cancelled,
        );
        let detail = match step {
            Err(ClusterDdlError::ConcurrentSchemaChange { error, .. }) => error.message,
            Ok(BatchStep::Failed(error)) if tidb_kv::is_txn_retryable_error(Some(&error)) => error.message,
            Ok(step) => {
                // Go `AddIndexMergeDataInTxn` /
                // `mergeTempIndexExecutorHandleOneRange`, after the batch.
                crate::index::inject_mock_dml_execution_merging();
                tidb_ddl_build::backfilling::log_slow_operations(opr_start_time.elapsed(), slow_msg, 3000);
                return Ok(step);
            }
            other => return other,
        };
        // Go `isReorgRunnable` before the retry.
        if !reorg_runnable(step_cancelled, check_owner)? {
            return Ok(BatchStep::Interrupted);
        }
        if batch_cnt > 1 {
            batch_cnt /= 2;
        }
        conflict_counter.inc();
        let backoff = tidb_kv::back_off(attempts);
        tidb_ddl_logutil::ddl_logger().warn(
            "temp index merge worker retry",
            &[
                tidb_log::Field::new("jobID", tidb_log::Value::I64(reorg.job_id)),
                tidb_log::Field::new("batchCnt", tidb_log::Value::I64(batch_cnt as i64)),
                tidb_log::Field::new("attempts", tidb_log::Value::I64(i64::from(attempts))),
                tidb_log::Field::new("backoff", tidb_log::Value::Str(format!("{backoff:?}"))),
                tidb_log::Field::new("error", tidb_log::Value::Str(detail)),
            ],
        );
    }
}

/// Go `reorgInfo.UpdateReorgMeta`: the handle's own pooled transaction;
/// failure is only logged.
fn update_reorg_meta(
    sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    reorg: &AddIndexReorg,
    next: &ReorgHandle,
) -> Result<(), tidb_terror::MysqlError> {
    let updated = sess_pool.open_sql_session()
        .and_then(|se| crate::ddl_reorg_table::update_reorg_meta(&se, reorg.job_id, next));
    if let Err(error) = &updated {
        tidb_ddl_logutil::ddl_logger().warn(
            "update reorg meta failed",
            &[
                tidb_log::Field::new("job ID", tidb_log::Value::I64(reorg.job_id)),
                tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string())),
            ],
        );
    }
    updated
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `RunInNewTxn`: an error of the work is retried when it is a
    /// retryable transaction error, as one of the commit is, and any other is
    /// the caller's.
    #[test]
    fn a_reorg_transaction_is_retried_as_go_run_in_new_txn() {
        const MOCK_COMMIT_ERROR: &str = "github.com/pingcap/tidb/pkg/kv/mockCommitErrorInNewTxn";
        let (_pd, opener) = crate::embedded_store::in_process_write_stack().unwrap();
        let opener = Arc::new(opener);
        let run = |retryable: bool, fail: &dyn Fn(u32) -> Result<(), ClusterDdlError>| {
            let ctx = crate::job_ctx::internal_ddl_ctx();
            let mut attempts = 0;
            let answer = run_in_new_txn(&ctx, &opener, retryable, |txn| {
                attempts += 1;
                fail(attempts)?;
                txn.set(b"t_reorg".to_vec(), b"v".to_vec()).unwrap();
                Ok(attempts)
            });
            (answer.map_err(|error| error.to_string()), attempts)
        };
        let conflict = |attempt: u32| match attempt {
            1 => Err(ClusterDdlError::Backfill(DdlPlanError::Source(tidb_kv::kv_errors::ERR_WRITE_CONFLICT.clone()))),
            _ => Ok(()),
        };
        assert_eq!(run(true, &conflict), (Ok(2), 2));
        let (answer, attempts) = run(false, &conflict);
        assert!(answer.is_err());
        assert_eq!(attempts, 1);
        let (answer, attempts) = run(true, &|_| Err(ClusterDdlError::backfill_message("not a transaction's")));
        assert!(answer.unwrap_err().contains("not a transaction's"));
        assert_eq!(attempts, 1);

        let retry_once = tidb_failpoint::enable_for_test(MOCK_COMMIT_ERROR, r#"return("retry_once")"#);
        assert_eq!(run(true, &|_| Ok(())), (Ok(2), 2));
        drop(retry_once);
        let _no_retry = tidb_failpoint::enable_for_test(MOCK_COMMIT_ERROR, r#"return("no_retry")"#);
        let (answer, attempts) = run(true, &|_| Ok(()));
        assert!(answer.unwrap_err().contains("mock commit error"));
        assert_eq!(attempts, 1);
    }

    /// Go `runOneJobStep`'s checker cancels the step's context for a job
    /// that is cancelling, cancelled, pausing or paused, keeps polling a
    /// job in any other state or one it failed to read, and ends when the
    /// job is gone or the step is; `isReorgRunnable` refuses a cancelled
    /// step before it asks for the owner.
    #[test]
    fn the_job_cancelled_checker_cancels_the_step_as_go() {
        let job_in = |state| {
            let mut job = tidb_model::Job::default();
            job.state = state;
            job
        };
        let run = |answers: Vec<Result<Option<tidb_model::Job>, ClusterDdlError>>| {
            let polls = std::cell::Cell::new(0);
            let answers = std::cell::RefCell::new(answers.into_iter());
            let (stop, stopped) = tidb_goruntime::chan::unbounded::<()>();
            let cause = check_job_cancelled(
                7,
                || {
                    polls.set(polls.get() + 1);
                    match answers.borrow_mut().next() {
                        Some(answer) => answer,
                        None => {
                            // The step ends.
                            let _ = stop.send(());
                            Ok(Some(job_in(JobState::RUNNING)))
                        }
                    }
                },
                Duration::from_millis(1),
                stopped,
            );
            (cause.is_some(), polls.get())
        };
        for state in [
            JobState::CANCELLING,
            JobState::CANCELLED,
            JobState::PAUSING,
            JobState::PAUSED,
        ] {
            let answers = vec![
                Ok(Some(job_in(JobState::RUNNING))),
                Err(ClusterDdlError::backfill_message("get job failed".to_owned())),
                Ok(Some(job_in(state))),
                Ok(Some(job_in(JobState::RUNNING))),
            ];
            assert_eq!(run(answers), (true, 3), "{state:?}");
        }
        for state in [
            JobState::QUEUEING,
            JobState::RUNNING,
            JobState::ROLLINGBACK,
            JobState::ROLLBACK_DONE,
            JobState::DONE,
            JobState::SYNCED,
        ] {
            assert_eq!(run(vec![Ok(Some(job_in(state)))]), (false, 2), "{state:?}");
        }
        assert_eq!(run(vec![Ok(None), Ok(Some(job_in(JobState::CANCELLING)))]), (false, 1));

        let owner_asked = std::sync::atomic::AtomicUsize::new(0);
        let check_owner = || {
            owner_asked.fetch_add(1, Ordering::SeqCst);
            Ok(())
        };
        let step_cancelled = AtomicBool::new(false);
        assert!(reorg_runnable(&step_cancelled, &check_owner).unwrap());
        step_cancelled.store(true, Ordering::SeqCst);
        assert!(!reorg_runnable(&step_cancelled, &check_owner).unwrap());
        assert_eq!(owner_asked.load(Ordering::SeqCst), 1);
    }

    /// A pool whose statistics say every table has 40 rows.
    struct FortyRows;

    impl tidb_ddl_build::session_pool::DdlSessionPool for FortyRows {
        fn keyspace_id(&self) -> u32 {
            u32::MAX
        }

        fn system_session(&self) -> Box<dyn tidb_ddl_build::session_context::DdlSessionContext> {
            unreachable!("only the estimated row count is read")
        }

        fn restricted_sql_executor(&self) -> Arc<dyn tidb_sqlexec::RestrictedSqlExecutor> {
            unreachable!("only the estimated row count is read")
        }

        fn exec_restricted_sql_with(
            &self,
            _: &[tidb_sqlexec::OptionFuncAlias],
            _: &str,
            _: &[tidb_sqlescape::SqlArg<'_>],
        ) -> Result<Vec<Vec<tidb_datatype::Datum>>, tidb_terror::MysqlError> {
            Ok(vec![vec![tidb_datatype::Datum::Int(40)]])
        }
    }

    /// Go `runReorgJob`: the reorganization starts once on its own thread;
    /// each step waits one progress interval and, while it still runs,
    /// answers its rows so far (`ErrWaitReorgTimeout`) with its warnings
    /// moved to the job; a later step answers its result.
    #[test]
    fn a_reorganization_outlives_the_steps_that_wait_for_it() {
        let _interval =
            tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/updateProgressIntervalInMs", "return(1000)");
        let slot = ReorgSlot::default();
        let step_cancelled = slot.init_step_ctx();
        let started = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (finish, finished) = tidb_goruntime::chan::bounded::<()>(0);
        let reorg_fn = {
            let started = Arc::clone(&started);
            move |rows: Arc<AtomicI64>, warnings: Arc<Mutex<Vec<(u16, String, i64)>>>| {
                started.fetch_add(1, Ordering::SeqCst);
                rows.fetch_add(7, Ordering::SeqCst);
                warnings.lock().unwrap().push((1366, "bad value".to_owned(), 2));
                let _ = finished.recv();
                rows.fetch_add(3, Ordering::SeqCst);
                Ok(ReorgResult::Done(rows.load(Ordering::SeqCst)))
            }
        };
        let mut warnings = Vec::new();
        let mut meta = crate::backfilling_dist_executor::BackfillTaskMeta::default();
        meta.job.schema_name = "progress".into();
        let mut table = tidb_model::TableInfo::default();
        table.id = 8801;
        table.name = "t".into();
        let mut reorg = dist::reorg_for_task(&meta, table);
        reorg.row_count = 10;
        reorg.metric.job_type = tidb_model::ActionType::ACTION_ADD_INDEX;
        reorg.metric.col_or_idx_name = "i".to_owned();
        let progress = || {
            tidb_metrics::ddl::get_backfill_progress_by_table_id(8801, "add_index", "progress", "t", "i").get()
        };
        let first = slot.run(&reorg, &FortyRows, &step_cancelled, &mut warnings, &|| Ok(()), reorg_fn.clone()).unwrap();
        assert_eq!(progress(), 42.5);
        assert!(matches!(first, ReorgResult::Progress(17)), "{first:?}");
        assert_eq!(warnings, [(1366, "bad value".to_owned(), 2)]);
        // The next step joins the running reorganization: no second start.
        let finish_later = finish.clone();
        std::thread::spawn(move || {
            tidb_goruntime::proc::sleep(Duration::from_millis(10));
            let _ = finish_later.send(());
        });
        let second = slot.run(&reorg, &FortyRows, &step_cancelled, &mut warnings, &|| Ok(()), reorg_fn).unwrap();
        assert!(matches!(second, ReorgResult::Done(20)), "{second:?}");
        assert_eq!(progress(), 50.0);
        assert_eq!(started.load(Ordering::SeqCst), 1);
        assert!(slot.lock().is_none(), "a finished reorganization leaves the slot");
    }
}
