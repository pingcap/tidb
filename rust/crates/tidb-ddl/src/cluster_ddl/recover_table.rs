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

//! Go `pkg/ddl/table.go`'s `onRecoverTable` / `recoverTable`,
//! `schema.go`'s `onRecoverSchema`, and `job_worker.go`'s
//! `finishRecoverTable` / `finishRecoverSchema`: RECOVER / FLASHBACK TABLE
//! and FLASHBACK DATABASE.

use super::*;
use std::sync::Arc;

/// Go `recoverCheckFlagEnableGC`: GC was on when the job began.
const RECOVER_CHECK_FLAG_ENABLE_GC: i64 = 1;
/// Go `recoverCheckFlagDisableGC`.
const RECOVER_CHECK_FLAG_DISABLE_GC: i64 = 2;

/// What a step reaches through Go's `*worker` beyond its job transaction:
/// `w.sessPool` (GC, `mysql.gc_delete_range`) and `w.store`'s snapshots
/// (a dropped schema's tables).
#[derive(Clone)]
pub struct DdlStepWorker {
    /// Go `w.sessPool`.
    pub sess_pool: Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
    /// The step's staged writes (Go `w.sess`'s membuffer): the step's
    /// session statements stage into it, and the step commits it.
    pub step_buffer: tidb_store_driver_txn::cluster_storage::MutationBuffer,
    /// Where the step's writes start in `step_buffer`: a step that discards
    /// its mutations (Go `w.sess.Rollback` / `w.sess.Reset`) rolls back to
    /// it, still inside the step's transaction.
    pub step_start: tidb_store_driver_txn::cluster_storage::BufferCheckpoint,
    /// The step's one session over `step_buffer` (Go `w.sess`).
    pub step_sql: crate::job_txn::StepSqlSlot,
    /// Go `meta.NewReader(w.store.GetSnapshot(kv.NewVersion(ts)))`.
    pub store: Option<Arc<dyn SnapshotMetaAt>>,
    /// Go `jobCtx.store`'s region cache and PD client.
    pub region_store: Option<Arc<dyn tidb_kv::region_map::RegionStore>>,
    /// Go `jobCtx.autoidCli`.
    pub auto_ids: Option<Arc<dyn tidb_autoid::service_rpc::AutoIdServiceRpc>>,
    /// Go `jobCtx.oldDDLCtx.startMode`.
    pub start_mode: crate::StartMode,
    /// Go `jobContext`'s per-step state (`mustRollbackTxnOnError`,
    /// `multiSchemaDiff`). Fresh for each step.
    pub step_ctx: crate::job_txn::JobStepContextRef,
    /// Go `jobContext.schemaVersionManager`, the DDL's one.
    pub schema_ver: Arc<crate::SchemaVersionManager>,
    /// Go `worker.seqAllocator` (the job scheduler's).
    pub seq_allocator: Arc<std::sync::atomic::AtomicU64>,
    /// The advisory locks `w.sess` holds for this delivery (Go
    /// `GetAdvisoryLock`); dropping the worker at the end of the delivery
    /// releases them (Go `deliveryJob`'s `ReleaseAllAdvisoryLocks`).
    /// Shared by the worker's clones, as Go's one `*worker` is.
    pub advisory_locks: Arc<
        std::sync::Mutex<
            std::collections::HashMap<
                String,
                Box<dyn tidb_sessionctx::advisory_lock_state::AdvisoryLockLease>,
            >,
        >,
    >,
}

impl DdlStepWorker {
    /// Go `w.sess.GetAdvisoryLock(name, timeout)`: a lock this delivery
    /// already holds is held again.
    pub fn get_advisory_lock(
        &self,
        name: &str,
        timeout_secs: u64,
    ) -> Result<(), tidb_sessionctx::advisory_lock_state::AdvisoryLockError> {
        let mut locks = self
            .advisory_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if locks.contains_key(name) {
            return Ok(());
        }
        let service = self.sess_pool.advisory_lock_service().ok_or_else(|| {
            tidb_sessionctx::advisory_lock_state::AdvisoryLockError::Internal(
                "the DDL session pool has no advisory lock service".to_owned(),
            )
        })?;
        let lease = service.acquire(name, std::time::Duration::from_secs(timeout_secs))?;
        locks.insert(name.to_owned(), lease);
        Ok(())
    }

    /// Go `w.sess.ReleaseAllAdvisoryLocks()`.
    pub fn release_all_advisory_locks(&self) {
        let locks = std::mem::take(
            &mut *self
                .advisory_locks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        for (_, lease) in locks {
            lease.release();
        }
    }
}

impl std::fmt::Debug for DdlStepWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DdlStepWorker")
    }
}

/// Go `gcutil` over one of the worker's sessions, and that session's
/// `GetRestrictedSQLExecutor()`.
pub(super) struct WorkerGcContext<'a>(
    &'a dyn tidb_ddl_build::session_pool::DdlSessionPool,
    Arc<dyn tidb_sqlexec::RestrictedSqlExecutor>,
);

impl<'a> WorkerGcContext<'a> {
    pub(super) fn new(pool: &'a dyn tidb_ddl_build::session_pool::DdlSessionPool) -> Self {
        Self(pool, pool.restricted_sql_executor())
    }
}

fn datum_text(datum: &tidb_datatype::Datum) -> String {
    match datum {
        tidb_datatype::Datum::String(text) => String::from_utf8_lossy(text.bytes()).into_owned(),
        tidb_datatype::Datum::Bytes(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        tidb_datatype::Datum::Int(value) => value.to_string(),
        tidb_datatype::Datum::UInt(value) => value.to_string(),
        _ => String::new(),
    }
}

impl tidb_gcutil::Context for WorkerGcContext<'_> {
    type Error = tidb_terror::MysqlError;

    fn get_global_sys_var(&mut self, name: &str) -> Result<String, Self::Error> {
        let rows = self
            .0
            .exec_restricted_sql(&format!("SELECT @@global.{name}"))?;
        Ok(rows
            .first()
            .and_then(|row| row.first())
            .map(datum_text)
            .unwrap_or_default())
    }

    fn set_global_sys_var(&mut self, name: &str, value: &str) -> Result<(), Self::Error> {
        self.0
            .exec_restricted_sql_with(
                &format!("SET @@global.{name} = %?"),
                &[tidb_sqlescape::SqlArg::String(value.as_bytes())],
            )
            .map(drop)
    }

    fn get_restricted_sql_executor(&self) -> &dyn tidb_sqlexec::RestrictedSqlExecutor {
        self.1.as_ref()
    }
}

pub(super) fn gc_error(error: tidb_gcutil::Error<tidb_terror::MysqlError>) -> DdlPlanError {
    match error {
        tidb_gcutil::Error::Context(error) => DdlPlanError::from_mysql_error(error),
        tidb_gcutil::Error::Sql(error) => DdlPlanError::from_mysql_error(
            tidb_store_driver_error::sql_query_error::mysql_error_of(error),
        ),
        tidb_gcutil::Error::SnapshotTooOld { safe_point_time } => DdlPlanError::from(
            tidb_variable::variable_errors::ERR_SNAPSHOT_TOO_OLD
                .gen_with_stack_by_args(&[safe_point_time.into()]),
        ),
        other => {
            DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(other.to_string()))
        }
    }
}

/// Go `onRecoverTable`.
/// Go `recoverGCBarrierTTL` (d2d8d42b916).
const RECOVER_GC_BARRIER_TTL: std::time::Duration = std::time::Duration::from_secs(3600);

/// Go `recoverGCBarrierRenewInterval`, in milliseconds (a test shortens it).
static RECOVER_GC_BARRIER_RENEW_INTERVAL_MS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(RECOVER_GC_BARRIER_TTL.as_millis() as u64 / 2);

/// Go `recoverGCBarrierID`.
fn recover_gc_barrier_id(keyspace_id: u32, job_id: i64) -> String {
    format!("ddl-recover-{keyspace_id}-{job_id}")
}

/// Go `isGCBarrierUnimplementedErr`.
fn is_gc_barrier_unimplemented_err(error: &str) -> bool {
    error.contains("Unimplemented")
}

/// Go `setRecoverGCBarrier`: pins PD's GC safe point at `snapshot_ts` for the
/// store's keyspace, so Unified GC (which ignores `tikv_gc_enable`) cannot
/// collect the ranges being recovered. A store without PD sets none.
fn set_recover_gc_barrier(
    store: Option<&dyn tidb_kv::region_map::RegionStore>,
    job_id: i64,
    snapshot_ts: u64,
) -> Result<(), String> {
    let Some((store, keyspace_id)) =
        store.and_then(|store| Some((store, store.gc_states_keyspace_id()?)))
    else {
        return Ok(());
    };
    let barrier_id = recover_gc_barrier_id(keyspace_id, job_id);
    match store.set_gc_barrier(
        keyspace_id,
        &barrier_id,
        snapshot_ts,
        RECOVER_GC_BARRIER_TTL,
    ) {
        Err(error)
            if !tidb_config_kerneltype::is_next_gen()
                && is_gc_barrier_unimplemented_err(&error) =>
        {
            tidb_ddl_logutil::ddl_logger().warn(
                "PD does not support SetGCBarrier, skip setting recover GC barrier",
                &[
                    tidb_log::Field::new("jobID", tidb_log::Value::I64(job_id)),
                    tidb_logutil::zap_error(&error),
                ],
            );
            Ok(())
        }
        result => result,
    }
}

/// Go `deleteRecoverGCBarrier`.
fn delete_recover_gc_barrier(
    store: Option<&dyn tidb_kv::region_map::RegionStore>,
    job_id: i64,
) -> Result<(), String> {
    let Some((store, keyspace_id)) =
        store.and_then(|store| Some((store, store.gc_states_keyspace_id()?)))
    else {
        return Ok(());
    };
    match store.delete_gc_barrier(keyspace_id, &recover_gc_barrier_id(keyspace_id, job_id)) {
        Err(error)
            if !tidb_config_kerneltype::is_next_gen()
                && is_gc_barrier_unimplemented_err(&error) =>
        {
            Ok(())
        }
        result => result,
    }
}

/// Go `startRecoverGCBarrierRenewer`: renews the recovery GC barrier in the
/// background, so long preparation or metadata scans cannot outlive
/// [`RECOVER_GC_BARRIER_TTL`]. Dropping it stops the renewal before the
/// barrier can be deleted.
struct RecoverGcBarrierRenewer {
    stop: Option<std::sync::mpsc::Sender<()>>,
    worker: Option<std::thread::JoinHandle<()>>,
    renew_err: Arc<std::sync::Mutex<Option<String>>>,
}

impl RecoverGcBarrierRenewer {
    fn start(
        store: Option<Arc<dyn tidb_kv::region_map::RegionStore>>,
        job_id: i64,
        snapshot_ts: u64,
    ) -> Self {
        let renew_err = Arc::new(std::sync::Mutex::new(None));
        let Some(store) = store.filter(|store| store.gc_states_keyspace_id().is_some()) else {
            return Self {
                stop: None,
                worker: None,
                renew_err,
            };
        };
        let interval = std::time::Duration::from_millis(
            RECOVER_GC_BARRIER_RENEW_INTERVAL_MS.load(std::sync::atomic::Ordering::Relaxed),
        );
        let (stop, stopped) = std::sync::mpsc::channel::<()>();
        let slot = Arc::clone(&renew_err);
        let worker = std::thread::spawn(move || loop {
            match stopped.recv_timeout(interval) {
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                _ => return,
            }
            if let Err(error) = set_recover_gc_barrier(Some(store.as_ref()), job_id, snapshot_ts) {
                if stopped.try_recv() != Err(std::sync::mpsc::TryRecvError::Empty) {
                    return;
                }
                let mut slot = slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                slot.get_or_insert(error);
                return;
            }
        });
        Self {
            stop: Some(stop),
            worker: Some(worker),
            renew_err,
        }
    }

    /// Go `barrierRenewErr`.
    fn renew_err(&self) -> Option<String> {
        self.renew_err
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl Drop for RecoverGcBarrierRenewer {
    fn drop(&mut self) {
        drop(self.stop.take());
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

/// Go `cancelOnRecoverBarrierRenewErr`: a failed renewal cancels the job
/// with its own error, else `result` stands.
fn cancel_on_recover_barrier_renew_err<T>(
    result: Result<T, DdlPlanError>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    renewer: &RecoverGcBarrierRenewer,
) -> Result<T, DdlPlanError> {
    match renewer.renew_err() {
        Some(error) => Err(cancel_ddl_job(
            active,
            DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(error)),
        )),
        None => result,
    }
}

/// Go `setRecoverGCBarrier` then `startRecoverGCBarrierRenewer` for a
/// recover job's step; a barrier that cannot be set cancels the job.
fn start_recover_gc_barrier(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    sessions: &DdlStepWorker,
    snapshot_ts: u64,
) -> Result<RecoverGcBarrierRenewer, DdlPlanError> {
    let job_id = active.job.id;
    set_recover_gc_barrier(sessions.region_store.as_deref(), job_id, snapshot_ts).map_err(
        |error| {
            cancel_ddl_job(
                active,
                DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(error)),
            )
        },
    )?;
    Ok(RecoverGcBarrierRenewer::start(
        sessions.region_store.clone(),
        job_id,
        snapshot_ts,
    ))
}

pub(super) fn on_recover_table(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
    sessions: &DdlStepWorker,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = match tidb_model::get_recover_args(&mut active.job) {
        Ok(Some(args)) => args,
        // Invalid arguments: cancel the job.
        Ok(None) => {
            return Err(cancel_ddl_job(
                active,
                DdlPlanError::Encode("RECOVER TABLE job has nil args".to_owned()),
            ))
        }
        Err(error) => {
            return Err(cancel_ddl_job(
                active,
                DdlPlanError::Encode(error.to_string()),
            ))
        }
    };
    let recover_info = args
        .read()
        .recover_table_infos()
        .into_iter()
        .next()
        .ok_or_else(|| DdlPlanError::Encode("RECOVER TABLE job has no table".to_owned()))?;
    let (schema_id, table, snapshot_ts) = {
        let info = recover_info.read();
        let table = info.table_info.clone().ok_or_else(|| {
            DdlPlanError::Encode("RECOVER TABLE job has nil table_info".to_owned())
        })?;
        (info.schema_id, table, info.snapshot_ts)
    };
    // Force-disable the TTL job schedule of the recovered table.
    if let Some(ttl) = table.read().ttl_info.as_ref() {
        ttl.write().enable = false;
    }

    // Check GC and the safe point.
    let gc_enable =
        tidb_gcutil::check_gc_enable(&mut WorkerGcContext::new(sessions.sess_pool.as_ref()))
            .map_err(|error| cancel_ddl_job(active, gc_error(error)))?;

    // Go `checkTableNotExists` against the info cache, then
    // `checkTableIDNotExists` against meta.
    let name = table.read().name.clone();
    let Some(database) = catalog.schema_by_id(schema_id) else {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                    .gen_with_stack_by_args(&[format!("(Schema ID {schema_id})").into()]),
            ),
        ));
    };
    let schema_name = database.read().name.original().to_owned();
    if catalog.table_exists(&schema_name, name.original()) {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_infoschema::infoschema_errors::ERR_TABLE_EXISTS
                    .gen_with_stack_by_args(&[format!("{schema_name}.{}", name.original()).into()]),
            ),
        ));
    }
    let table_id = table.read().id;
    let meta = txn.meta();
    let existing = meta
        .table(schema_id, table_id)
        .map_err(|error| job_meta_error(&meta, error))?;
    if let Some(existing) = existing {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_infoschema::infoschema_errors::ERR_TABLE_EXISTS
                    .gen_with_stack_by_args(&[existing.name.original().into()]),
            ),
        ));
    }
    // Go `onRecoverTable`: the foreign keys checked again by the owner, a
    // transient snapshot failure staying retryable.
    if let Some(store) = sessions.store.as_ref() {
        let info = recover_info.read().clone();
        // A test may replace the snapshot reader.
        let mut hook = (info.clone(), Arc::clone(store));
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ddl/recoverTableForeignKeySnapshot",
            &mut hook,
        );
        let store = hook.1;
        let get_table = snapshot_get_table(&*store, snapshot_ts);
        let checked = crate::foreign_key_build::check_recover_table_foreign_keys(
            catalog,
            &active.job.schema_name.to_string(),
            &info,
            &get_table,
        );
        if let Err(error) = checked {
            if crate::foreign_key_build::is_permanent_recover_table_foreign_key_error(&error) {
                return Err(cancel_ddl_job(active, error));
            }
            return Err(error);
        }
    }

    // Recovering is two steps: the first records whether GC was on (so the
    // job enables it again once done, however many times a step retries);
    // the second disables GC, checks the safe point, and recovers.
    let state = table.read().state;
    match state {
        SchemaState::NONE => {
            // none -> write only
            args.write().check_flag = if gc_enable {
                RECOVER_CHECK_FLAG_ENABLE_GC
            } else {
                RECOVER_CHECK_FLAG_DISABLE_GC
            };
            // Go `job.FillArgs(args)`: a V1 job's decoded args are not the
            // object above, so the flag reaches `RawArgs` only through them.
            active.job.fill_args(Some(args.clone()));
            active.job.schema_state = SchemaState::WRITE_ONLY;
            table.write().state = SchemaState::WRITE_ONLY;
            Ok(PersistedDdlActionStep {
                write: job_only_write(active.job.id, Vec::new()),
                update_raw_args: true,
                run_error: None,
                reorg: None,
            })
        }
        SchemaState::WRITE_ONLY => {
            // write only -> public
            if gc_enable {
                tidb_gcutil::disable_gc(&mut WorkerGcContext::new(sessions.sess_pool.as_ref()))
                    .map_err(|error| {
                        cancel_ddl_job(
                            active,
                            DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(
                                format!(
                                    "disable gc failed, try again later. err: {}",
                                    gc_error(error)
                                ),
                            )),
                        )
                    })?;
            }
            let renewer = start_recover_gc_barrier(active, sessions, snapshot_ts)?;
            // check GC safe point
            let checked = tidb_gcutil::validate_snapshot(
                &mut WorkerGcContext::new(sessions.sess_pool.as_ref()),
                snapshot_ts,
            )
            .map_err(|error| cancel_ddl_job(active, gc_error(error)));
            cancel_on_recover_barrier_renew_err(checked, active, &renewer)?;
            let removed = remove_recover_gc_delete_range(txn, recover_info.read().drop_job_id);
            cancel_on_recover_barrier_renew_err(removed, active, &renewer)?;
            let mut placement_bundles = Vec::new();
            let mut label_rules = LabelRuleSteps::new();
            let recovered = recover_table(
                txn,
                active,
                &recover_info,
                sessions,
                &mut placement_bundles,
                &mut label_rules,
                start_ts,
            );
            cancel_on_recover_barrier_renew_err(recovered, active, &renewer)?;
            drop(renewer);
            let mut table_info = table.read().clone_like_go();
            table_info.state = SchemaState::PUBLIC;
            table_info.update_ts = start_ts;
            let mut tids = add_index::partition_ids(&table_info);
            tids.push(table_info.id);
            if table_info.partition.is_none() {
                tids = vec![table_info.id];
            }
            args.write().affected_physical_ids = tids.clone();
            let mut write = add_index::table_step_with_diff(
                txn,
                active,
                schema_id,
                &table_info,
                true,
                start_ts,
                // Go `SetSchemaDiffForRecoverTable`: the placement rule cache
                // is updated for every physical table.
                |diff| {
                    diff.affected_options = partition::build_placement_affects(&tids, &tids).into()
                },
            )?;
            {
                let mut table = table.write();
                table.state = SchemaState::PUBLIC;
                table.update_ts = start_ts;
            }
            active.job.finish_table_job(
                JobState::DONE,
                SchemaState::PUBLIC,
                write.schema_version,
                Some(GoShared::new(table.read().clone_like_go())),
            );
            write.created_id = Some(table_info.id);
            write.placement_bundles = placement_bundles;
            write.label_rules = label_rules.steps;
            Ok(PersistedDdlActionStep {
                write,
                update_raw_args: true,
                run_error: None,
                reorg: None,
            })
        }
        state => Err(DdlPlanError::from(
            tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                FormatArg::from("table"),
                FormatArg::new(state.to_string(), state.0.to_string(), "model.SchemaState"),
            ]),
        )),
    }
}

/// Go `onRecoverSchema`: the same two steps as [`on_recover_table`], over
/// the dropped schema and every table it had at its drop's snapshot.
pub(super) fn on_recover_schema(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
    sessions: &DdlStepWorker,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = match tidb_model::get_recover_args(&mut active.job) {
        Ok(Some(args)) => args,
        // Invalid arguments: cancel the job.
        Ok(None) => {
            return Err(cancel_ddl_job(
                active,
                DdlPlanError::Encode("RECOVER SCHEMA job has nil args".to_owned()),
            ))
        }
        Err(error) => {
            return Err(cancel_ddl_job(
                active,
                DdlPlanError::Encode(error.to_string()),
            ))
        }
    };
    let recover_schema_info = args.read().recover_info.clone().ok_or_else(|| {
        DdlPlanError::Encode("RECOVER SCHEMA job has nil recover_info".to_owned())
    })?;
    let schema_info = recover_schema_info
        .read()
        .db_info
        .clone()
        .ok_or_else(|| DdlPlanError::Encode("RECOVER SCHEMA job has nil DBInfo".to_owned()))?;
    // Check GC and the safe point.
    let gc_enable =
        tidb_gcutil::check_gc_enable(&mut WorkerGcContext::new(sessions.sess_pool.as_ref()))
            .map_err(|error| cancel_ddl_job(active, gc_error(error)))?;
    let state = schema_info.read().state;
    match state {
        SchemaState::NONE => {
            // none -> write only: record whether GC was on.
            args.write().check_flag = if gc_enable {
                RECOVER_CHECK_FLAG_ENABLE_GC
            } else {
                RECOVER_CHECK_FLAG_DISABLE_GC
            };
            // Go `job.FillArgs(args)` (see `on_recover_table`).
            active.job.fill_args(Some(args.clone()));
            schema_info.write().state = SchemaState::WRITE_ONLY;
            active.job.schema_state = SchemaState::WRITE_ONLY;
            Ok(PersistedDdlActionStep {
                write: job_only_write(active.job.id, Vec::new()),
                update_raw_args: true,
                run_error: None,
                reorg: None,
            })
        }
        SchemaState::WRITE_ONLY => {
            // write only -> public: recover the schema and its tables.
            if gc_enable {
                tidb_gcutil::disable_gc(&mut WorkerGcContext::new(sessions.sess_pool.as_ref()))
                    .map_err(|error| {
                        cancel_ddl_job(
                            active,
                            DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(
                                format!(
                                    "disable gc failed, try again later. err: {}",
                                    gc_error(error)
                                ),
                            )),
                        )
                    })?;
            }
            let renewer =
                start_recover_gc_barrier(active, sessions, recover_schema_info.read().snapshot_ts)?;
            let (snapshot_ts, load_tables_on_execute, drop_job_id, old_schema_name) = {
                let info = recover_schema_info.read();
                (
                    info.snapshot_ts,
                    info.load_tables_on_execute,
                    info.drop_job_id,
                    info.old_schema_name.lowercase().to_owned(),
                )
            };
            let mut recover_tables = recover_schema_info
                .read()
                .recover_table_infos
                .clone()
                .unwrap_or_default();
            if load_tables_on_execute {
                let schema_id = schema_info.read().id;
                let store = sessions.store.as_ref().ok_or_else(|| {
                    DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(
                        "the DDL worker has no store to read the dropped schema's tables from",
                    ))
                })?;
                let tables = store
                    .tables_at(snapshot_ts, schema_id)
                    .map_err(|error| cancel_ddl_job(active, error));
                let tables = cancel_on_recover_barrier_renew_err(tables, active, &renewer)?;
                recover_tables = Vec::with_capacity(tables.len());
                for table_info in tables {
                    cancel_on_recover_barrier_renew_err(Ok(()), active, &renewer)?;
                    let auto_ids = store
                        .auto_ids_at(snapshot_ts, schema_id, table_info.id)
                        .map_err(|error| cancel_ddl_job(active, error));
                    let auto_ids = cancel_on_recover_barrier_renew_err(auto_ids, active, &renewer)?;
                    let old_table_name = table_info.name.lowercase().to_owned();
                    recover_tables.push(GoShared::new(tidb_model::RecoverTableInfo {
                        schema_id,
                        table_info: Some(GoShared::new(table_info)),
                        drop_job_id,
                        snapshot_ts,
                        auto_ids,
                        old_schema_name: old_schema_name.clone(),
                        old_table_name,
                    }));
                }
            }

            let new_schema_name = schema_info.read().name.clone();
            if new_schema_name.lowercase() != old_schema_name {
                let old_name = recover_schema_info.read().old_schema_name.clone();
                for recover_info in &recover_tables {
                    let Some(table) = recover_info.read().table_info.clone() else {
                        continue;
                    };
                    cancel_on_recover_barrier_renew_err(Ok(()), active, &renewer)?;
                    let rewritten = rewrite_recovered_view_schema(
                        &mut *table.write(),
                        &old_name,
                        &new_schema_name,
                    )
                    .map_err(|error| cancel_ddl_job(active, error));
                    cancel_on_recover_barrier_renew_err(rewritten, active, &renewer)?;
                }
            }

            cancel_on_recover_barrier_renew_err(Ok(()), active, &renewer)?;
            let mut db_info = schema_info.read().clone();
            db_info.state = SchemaState::PUBLIC;
            let meta = txn.meta();
            let created = meta
                .create_database(&db_info)
                .map_err(|error| job_meta_error(&meta, error));
            drop(meta);
            cancel_on_recover_barrier_renew_err(created, active, &renewer)?;
            // Check the GC safe point.
            let checked = tidb_gcutil::validate_snapshot(
                &mut WorkerGcContext::new(sessions.sess_pool.as_ref()),
                snapshot_ts,
            )
            .map_err(|error| cancel_ddl_job(active, gc_error(error)));
            cancel_on_recover_barrier_renew_err(checked, active, &renewer)?;
            let removed = remove_recover_schema_gc_delete_range(txn, drop_job_id, &recover_tables);
            cancel_on_recover_barrier_renew_err(removed, active, &renewer)?;

            let mut placement_bundles = Vec::new();
            let mut label_rules = LabelRuleSteps::new();
            for recover_info in &recover_tables {
                cancel_on_recover_barrier_renew_err(Ok(()), active, &renewer)?;
                // Force-disable the TTL job schedule of each recovered table.
                if let Some(table) = recover_info.read().table_info.as_ref() {
                    if let Some(ttl) = table.read().ttl_info.as_ref() {
                        ttl.write().enable = false;
                    }
                }
                let recovered = recover_table(
                    txn,
                    active,
                    recover_info,
                    sessions,
                    &mut placement_bundles,
                    &mut label_rules,
                    start_ts,
                );
                cancel_on_recover_barrier_renew_err(recovered, active, &renewer)?;
            }
            if let Err(error) =
                recover_schema_materialized_view_infos(txn, sessions, &recover_tables, snapshot_ts)
            {
                if error.equal(&tidb_dbterror::ERR_INVALID_DDL_JOB) {
                    return Err(cancel_ddl_job(active, error));
                }
                return Err(error);
            }
            schema_info.write().state = SchemaState::PUBLIC;
            // Use to update the InfoSchema.
            let schema_id = schema_info.read().id;
            active.job.schema_id = schema_id;
            // Go `SetSchemaDiffForRecoverSchema`: one option per table the
            // job ARGS name (none when the tables were loaded on execute),
            // and the reload reads the tables from meta.
            let affected_options = args
                .read()
                .recover_table_infos()
                .iter()
                .filter_map(|info| info.read().table_info.as_ref().map(|table| table.read().id))
                .map(|table_id| tidb_model::AffectedOption {
                    schema_id,
                    old_schema_id: schema_id,
                    table_id,
                    old_table_id: table_id,
                })
                .collect::<Vec<_>>();
            let meta = txn.meta();
            let action_type = active.job.type_;
            let (schema_version, diff) = update_schema_version(
                &meta,
                active,
                SchemaDiff {
                    action_type,
                    schema_id,
                    affected_options: affected_options.into(),
                    read_table_from_meta: true,
                    ..SchemaDiff::default()
                },
            )?;
            active.job.finish_db_job(
                JobState::DONE,
                SchemaState::PUBLIC,
                schema_version,
                Some(GoShared::new(schema_info.read().clone())),
            );
            let mut write = job_only_write(active.job.id, Vec::new());
            write.schema_version = schema_version;
            write.diff = diff;
            write.created_id = Some(schema_id);
            write.placement_bundles = placement_bundles;
            write.label_rules = label_rules.steps;
            Ok(PersistedDdlActionStep {
                write,
                update_raw_args: true,
                run_error: None,
                reorg: None,
            })
        }
        // We can't enter here.
        state => Err(unknown(format!("invalid db state {state}"))),
    }
}

/// Go master `materializedViewInfoDeleteBatchSize`.
const MATERIALIZED_VIEW_INFO_DELETE_BATCH_SIZE: usize = 1000;

/// A maintenance row's value as Go's `row.GetDatum(i, ...).GetValue()`
/// hands it to `sqlescape`: these tables hold only integers.
fn maintenance_datum_arg(
    datum: &tidb_datatype::Datum,
) -> Result<tidb_sqlescape::SqlArg<'static>, DdlPlanError> {
    match datum {
        tidb_datatype::Datum::Null => Ok(tidb_sqlescape::SqlArg::Null),
        tidb_datatype::Datum::Int(value) => Ok(tidb_sqlescape::SqlArg::Signed(*value)),
        tidb_datatype::Datum::UInt(value) => Ok(tidb_sqlescape::SqlArg::Unsigned(*value)),
        other => Err(unknown(format!(
            "unexpected materialized view maintenance value {other:?}"
        ))),
    }
}

/// Go master `recoverSchemaMaterializedViewInfos`: restores the persisted
/// maintenance baselines in the same transaction that makes the recovered
/// database public.
fn recover_schema_materialized_view_infos(
    txn: &JobTxn<'_>,
    sessions: &DdlStepWorker,
    tables: &[GoShared<tidb_model::RecoverTableInfo>],
    snapshot_ts: u64,
) -> Result<(), DdlPlanError> {
    let mut mview_ids = Vec::new();
    let mut mlog_ids = Vec::new();
    for info in tables {
        let Some(table) = info.read().table_info.clone() else {
            continue;
        };
        let table = table.read();
        if table.materialized_view.is_some() {
            mview_ids.push(table.id);
        }
        if table.materialized_view_log.is_some() {
            mlog_ids.push(table.id);
        }
    }
    if mview_ids.is_empty() && mlog_ids.is_empty() {
        return Ok(());
    }
    let read_ctx = sessions.sess_pool.restricted_sql_executor();
    let ctx = tikv_client::util::with_internal_source_type(
        &tikv_client::trace::TraceContext::new(),
        tidb_kv::INTERNAL_TXN_DDL,
    );
    let read_opts = [tidb_sqlexec::exec_option_with_snapshot(snapshot_ts)];
    for (table_name, id_column, columns, ids) in [
        (
            "tidb_mview_refresh_info",
            "MVIEW_ID",
            &[
                "MVIEW_ID",
                "LAST_SUCCESS_READ_TSO",
                "LAST_SUCCESS_REFRESH_END_UNIX_SECONDS",
                "NEXT_REFRESH_UNIX_SECONDS",
            ][..],
            &mview_ids,
        ),
        (
            "tidb_mlog_purge_info",
            "MLOG_ID",
            &["MLOG_ID", "NEXT_PURGE_UNIX_SECONDS", "LAST_PURGED_TSO"][..],
            &mlog_ids,
        ),
        (
            "tidb_mview_fast_refresh_source_info",
            "MVIEW_ID",
            &["MVIEW_ID", "MLOG_ID"][..],
            &mview_ids,
        ),
    ] {
        for batch in ids.chunks(MATERIALIZED_VIEW_INFO_DELETE_BATCH_SIZE) {
            let mut read_args = Vec::with_capacity(batch.len() + 3);
            read_args.push(tidb_sqlescape::SqlArg::String(table_name.as_bytes()));
            read_args.push(tidb_sqlescape::SqlArg::String(id_column.as_bytes()));
            read_args.extend(batch.iter().map(|id| tidb_sqlescape::SqlArg::Signed(*id)));
            read_args.push(tidb_sqlescape::SqlArg::String(id_column.as_bytes()));
            let query = format!(
                "SELECT {} FROM mysql.%n WHERE %n IN ({}%?) ORDER BY %n",
                columns.join(", "),
                "%?,".repeat(batch.len() - 1)
            );
            let rows = read_ctx
                .exec_restricted_sql(&ctx, &read_opts, &query, &read_args)
                .map(|(rows, _)| rows)
                .map_err(tidb_store_driver_error::sql_query_error::mysql_error_of)
                .map_err(|error| {
                    unknown(format!(
                        "flashback database: read mysql.{table_name} at TSO {snapshot_ts}: {error}"
                    ))
                })?;
            let mut seen = std::collections::HashSet::with_capacity(batch.len());
            let mut write_args = Vec::with_capacity(rows.len() * columns.len() + 1);
            write_args.push(tidb_sqlescape::SqlArg::String(table_name.as_bytes()));
            for row in &rows {
                seen.insert(row.first().map_or(0, tidb_datatype::Datum::get_int64));
                for datum in row {
                    write_args.push(maintenance_datum_arg(datum)?);
                }
            }
            if seen.len() != batch.len() {
                return Err(DdlPlanError::from(tidb_dbterror::ERR_INVALID_DDL_JOB.generate(format!(
                    "flashback database: maintenance records missing from mysql.{table_name} at TSO {snapshot_ts}"
                ))));
            }
            let values = format!("({}%?)", "%?,".repeat(columns.len() - 1));
            let insert_sql = format!(
                "INSERT INTO mysql.%n ({}) VALUES {}{values}",
                columns.join(", "),
                format!("{values},").repeat(rows.len() - 1)
            );
            let mut result = txn
                .execute(&insert_sql, "recover-schema-mview-info", &write_args)
                .map(|_| ());
            if let Some(value) = tidb_failpoint::eval(
                "github.com/pingcap/tidb/pkg/ddl/mockRecoverSchemaMaterializedViewInfoError",
            ) {
                result = Err(tidb_terror::MysqlError::unknown(value.string()));
            }
            result.map_err(|error| {
                unknown(format!(
                    "flashback database: restore mysql.{table_name}: {error}"
                ))
            })?;
        }
    }
    Ok(())
}

/// Go master `rewriteRecoveredViewSchema`: a view's or materialized view's
/// definition naming the dropped schema names the recovered one.
fn rewrite_recovered_view_schema(
    info: &mut TableInfo,
    old_name: &tidb_ast::CiString,
    new_name: &tidb_ast::CiString,
) -> Result<(), DdlPlanError> {
    let (definition, sql_mode, restore_flags) = if let Some(mview) = &info.materialized_view {
        let mview = mview.read();
        (
            mview.sql_content.clone(),
            // "Canonical SQL escapes backslashes regardless of the creation
            // SQL mode."
            tidb_mysql::SqlMode(mview.definition_sql_mode & !tidb_mysql::ModeNoBackslashEscapes.0),
            // "Match the canonical form used when materialized views are
            // created."
            tidb_parser_format::RestoreFlags::DEFAULT
                | tidb_parser_format::RestoreFlags::STRING_WITHOUT_CHARSET,
        )
    } else if let Some(view) = &info.view {
        // "Ordinary views preserve charset introducers, as BuildViewInfo
        // does."
        (
            view.read().select_stmt.clone(),
            tidb_mysql::ModeNone,
            tidb_parser_format::RestoreFlags::DEFAULT,
        )
    } else {
        return Ok(());
    };
    let mut stmt = tidb_parser::parse_with_sql_mode_and_connection(
        &definition,
        tidb_sessionctx::scanner_sql_mode(sql_mode),
        &info.charset,
        &info.collate,
    )
    .map_err(|error| {
        unknown(format!(
            "flashback database: parse definition of view {}: {}",
            info.name.original(),
            error.compatibility_message(&definition)
        ))
    })?;
    tidb_ast::Visitable::accept(
        &mut stmt,
        &mut RecoveredViewSchemaRewriter {
            old_name: old_name.lowercase().to_owned(),
            new_name: new_name.original().to_owned(),
        },
    );
    let restored = stmt.restore_with_flags(restore_flags);
    if let Some(mview) = &info.materialized_view {
        mview.write().sql_content = restored;
    } else if let Some(view) = &info.view {
        view.write().select_stmt = restored;
    }
    Ok(())
}

/// Go master `recoveredViewSchemaRewriter`.
struct RecoveredViewSchemaRewriter {
    old_name: String,
    new_name: String,
}

impl RecoveredViewSchemaRewriter {
    /// A `schema.name` path's schema, when it names the old schema.
    fn rewrite_qualified(&self, path: &mut [String], qualified_len: usize) {
        if path.len() == qualified_len && path[0].go_to_lower() == self.old_name {
            path[0] = self.new_name.clone();
        }
    }
}

impl tidb_ast::Visitor for RecoveredViewSchemaRewriter {
    fn enter(&mut self, node: &mut dyn std::any::Any) -> bool {
        if let Some(table) = node.downcast_mut::<tidb_ast::TableRef>() {
            // Go `*ast.TableName`.
            self.rewrite_qualified(&mut table.name, 2);
        } else if let Some(expr) = node.downcast_mut::<tidb_ast::Expr>() {
            // Go `*ast.ColumnName`.
            match expr {
                tidb_ast::Expr::Column(path) | tidb_ast::Expr::Default(Some(path)) => {
                    self.rewrite_qualified(path, 3)
                }
                tidb_ast::Expr::MatchAgainst { columns, .. } => {
                    columns
                        .iter_mut()
                        .for_each(|path| self.rewrite_qualified(path, 3));
                }
                _ => {}
            }
        } else if let Some(tidb_ast::SelectField::Wildcard(path)) =
            node.downcast_mut::<tidb_ast::SelectField>()
        {
            // Go `*ast.SelectField`'s wildcard.
            self.rewrite_qualified(path, 2);
        } else if let Some(table) = node.downcast_mut::<tidb_ast::HintTable>() {
            // Go `*ast.TableOptimizerHint`'s tables.
            if table
                .db_name
                .as_deref()
                .is_some_and(|db| db.go_to_lower() == self.old_name)
            {
                table.db_name = Some(self.new_name.clone());
            }
        }
        false
    }

    fn leave(&mut self, _: &mut dyn std::any::Any) -> bool {
        true
    }
}

/// Go `recoverTable`: the table's placement cleared, the table and its
/// allocators back in meta, its label rules re-keyed (its delete ranges are
/// removed before, by `remove_recover_gc_delete_range`).
fn recover_table(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    recover_info: &GoShared<tidb_model::RecoverTableInfo>,
    sessions: &DdlStepWorker,
    placement_bundles: &mut Vec<tidb_placement::Bundle>,
    label_rules: &mut LabelRuleSteps,
    start_ts: u64,
) -> Result<(), DdlPlanError> {
    // Go master `restoreMaskingPoliciesForRecoveredTable` (ff28966df44):
    // read on a separate session at the snapshot, leaving the step's
    // transaction for the policy writes.
    {
        let info = recover_info.read();
        let snapshot_ts = info.snapshot_ts;
        let read_ctx = sessions.sess_pool.restricted_sql_executor();
        let ctx = tikv_client::util::with_internal_source_type(
            &tikv_client::trace::TraceContext::new(),
            tidb_kv::INTERNAL_TXN_DDL,
        );
        let read_opts = [tidb_sqlexec::exec_option_with_snapshot(snapshot_ts)];
        super::masking_policy::restore_masking_policies_for_recovered_table(
            txn,
            &info,
            &|query, args| {
                read_ctx
                    .exec_restricted_sql(&ctx, &read_opts, query, args)
                    .map(|(rows, _)| rows)
                    .map_err(tidb_store_driver_error::sql_query_error::mysql_error_of)
            },
        )?;
    }
    let (schema_id, table, auto_ids, old_schema_name, old_table_name) = {
        let info = recover_info.read();
        (
            info.schema_id,
            info.table_info.clone().expect("checked by onRecoverTable"),
            info.auto_ids,
            info.old_schema_name.clone(),
            info.old_table_name.clone(),
        )
    };
    let label_table = LabelRuleTable::from_table_info(&table.read());
    let old_rules = label_rules::get_old_label_rules(
        label_rules.manager(),
        &label_table,
        &old_schema_name,
        &old_table_name,
    )
    .map_err(|error| {
        cancel_ddl_job(
            active,
            pd_step_error(Some("failed to get old label rules from PD"), error),
        )
    })?;
    clear_table_placement_and_bundles(&table, placement_bundles)?;
    let mut table_info = table.read().clone_like_go();
    table_info.state = SchemaState::PUBLIC;
    table_info.update_ts = start_ts;
    let meta = txn.meta();
    meta.create_table_and_set_auto_id(schema_id, &table_info, auto_ids)
        .map_err(|error| job_meta_error(&meta, error))?;

    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockRecoverTableCommitErr")
        .is_some_and(|val| val.bool())
        && MOCK_RECOVER_TABLE_COMMIT_ERR_ONCE
            .compare_exchange(
                0,
                1,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok()
    {
        // Go ignores an Enable error here: the step's error is the label
        // rule update's.
        let _ = tidb_failpoint::enable("tikvclient/mockCommitErrorOpt", "return(true)");
    }

    label_rules
        .push(
            label_rules::update_label_rules(
                &active.job.schema_name.to_string(),
                &label_table,
                &old_rules,
                old_rules.old_rule_ids(),
                table_info.id,
            ),
            Some("failed to update the label rule to PD"),
        )
        .map_err(|error| cancel_ddl_job(active, error))
}

/// Go `worker.removeRecoverGCDeleteRange`: the dropped job's delete ranges
/// go, in the step's own transaction (`jobCtx.mustRollbackTxnOnError`), so a
/// step that fails keeps them. Go's `w.sess == nil` branch
/// (`delRange.removeFromGCDeleteRange` over the pool) has no counterpart: a
/// step here always runs with its session.
fn remove_recover_gc_delete_range(
    txn: &mut JobTxn<'_>,
    drop_job_id: i64,
) -> Result<(), DdlPlanError> {
    if drop_job_id == 0 {
        return Ok(());
    }
    // Go `util.RemoveMultiFromGCDeleteRange`.
    txn.execute(
        "DELETE FROM mysql.gc_delete_range WHERE job_id = %?",
        "recover_table",
        &[tidb_sqlescape::SqlArg::Signed(drop_job_id)],
    )
    .map_err(DdlPlanError::from_mysql_error)?;
    Ok(())
}

/// Go `worker.removeRecoverSchemaGCDeleteRange`: the delete ranges of the
/// schema's drop job, else of each table's distinct drop job, once.
fn remove_recover_schema_gc_delete_range(
    txn: &mut JobTxn<'_>,
    schema_drop_job_id: i64,
    recover_tables: &[GoShared<tidb_model::RecoverTableInfo>],
) -> Result<(), DdlPlanError> {
    if schema_drop_job_id != 0 {
        return remove_recover_gc_delete_range(txn, schema_drop_job_id);
    }
    let mut seen_drop_job_ids = std::collections::HashSet::new();
    for recover_info in recover_tables {
        let drop_job_id = recover_info.read().drop_job_id;
        if drop_job_id == 0 || !seen_drop_job_ids.insert(drop_job_id) {
            continue;
        }
        remove_recover_gc_delete_range(txn, drop_job_id)?;
    }
    Ok(())
}

/// Go `clearTablePlacementAndBundles`: the recovered table and its
/// partitions lose their placement references, and each one cleared gets an
/// empty bundle. Go's `PutRuleBundlesWithDefaultRetry` here is the step's
/// `deliver_placement_bundles`, which puts these with the step's other
/// bundles before the step commits.
fn clear_table_placement_and_bundles(
    table: &GoShared<tidb_model::TableInfo>,
    placement_bundles: &mut Vec<tidb_placement::Bundle>,
) -> Result<(), DdlPlanError> {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockClearTablePlacementAndBundlesErr")
        .is_some()
    {
        return Err(DdlPlanError::plain_refusal(
            "mock error for clearTablePlacementAndBundles",
        ));
    }
    let mut table = table.write();
    if table.placement_policy_ref.take().is_some() {
        placement_bundles.push(tidb_placement::new_bundle(table.id));
    }
    if let Some(partition) = table.partition.as_ref() {
        for ordinal in 0..partition.read().definitions.len() {
            let mut cleared = None;
            partition.read().definitions.update(ordinal, |definition| {
                if definition.placement_policy_ref.take().is_some() {
                    cleared = Some(definition.id);
                }
            });
            if let Some(id) = cleared {
                placement_bundles.push(tidb_placement::new_bundle(id));
            }
        }
    }
    Ok(())
}

/// Go `mockRecoverTableCommitErrOnce`: `mockRecoverTableCommitErr` mocks the
/// commit error once.
static MOCK_RECOVER_TABLE_COMMIT_ERR_ONCE: std::sync::atomic::AtomicU32 =
    std::sync::atomic::AtomicU32::new(0);

/// Go `finishRecoverTable` / `finishRecoverSchema`: a recover job that found
/// GC on enables it again, however it ended.
pub(super) fn finish_recover(job: &mut Job, sessions: &DdlStepWorker) -> Result<(), DdlPlanError> {
    if !matches!(
        job.type_,
        ActionType::ACTION_RECOVER_TABLE | ActionType::ACTION_RECOVER_SCHEMA
    ) {
        return Ok(());
    }
    // Go `finishRecoverTable` (d2d8d42b916): the barrier goes first, and its
    // error is reported after GC is re-enabled.
    let first_err = delete_recover_gc_barrier(sessions.region_store.as_deref(), job.id)
        .err()
        .map(|error| DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(error)));
    let check_flag = match tidb_model::get_recover_args(job) {
        Ok(args) => args.map_or(0, |args| args.read().check_flag),
        Err(error) => {
            return Err(first_err.unwrap_or_else(|| DdlPlanError::Encode(error.to_string())))
        }
    };
    if check_flag == RECOVER_CHECK_FLAG_ENABLE_GC {
        tidb_gcutil::enable_gc(&mut WorkerGcContext::new(sessions.sess_pool.as_ref()))
            .map_err(gc_error)?;
    }
    first_err.map_or(Ok(()), Err)
}

/// Go `gcutil.GetGCSafePoint(sctx)` over one of the pool's sessions.
pub fn get_gc_safe_point(
    sess_pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
) -> Result<u64, DdlPlanError> {
    tidb_gcutil::get_gc_safe_point(&mut WorkerGcContext::new(sess_pool)).map_err(gc_error)
}

/// Meta reads at a past timestamp (Go `dom.GetSnapshotMeta(ts)` /
/// `meta.NewReader(store.GetSnapshot(kv.NewVersion(ts)))`).
pub trait SnapshotMetaAt {
    /// Go `snapMeta.GetTable(schemaID, tableID)`; `None` also when the
    /// schema does not exist at that timestamp.
    fn table_at(
        &self,
        ts: u64,
        schema_id: i64,
        table_id: i64,
    ) -> Result<Option<TableInfo>, DdlPlanError>;
    /// Go `GetAutoIDAccessors(schemaID, tableID).Get()`.
    fn auto_ids_at(
        &self,
        ts: u64,
        schema_id: i64,
        table_id: i64,
    ) -> Result<tidb_model::AutoIdGroup, DdlPlanError>;
    /// Go `snapMeta.GetDatabase(schemaID)`.
    fn database_at(
        &self,
        ts: u64,
        schema_id: i64,
    ) -> Result<Option<tidb_model::db::DBInfo>, DdlPlanError>;
    /// Go `snapMeta.ListTables(ctx, schemaID)`.
    fn tables_at(&self, ts: u64, schema_id: i64) -> Result<Vec<TableInfo>, DdlPlanError>;
    /// Go `snapMeta.GetSchemaVersion()`.
    fn schema_version_at(&self, ts: u64) -> Result<i64, DdlPlanError>;
    /// Go master `meta.GetSchemaDiffCommitTS(m, store, version, startTS)`:
    /// the commit timestamp of an existing schema diff, read through the
    /// store's MVCC info as of `start_ts`.
    fn schema_diff_commit_ts(&self, version: i64, start_ts: u64) -> Result<u64, DdlPlanError>;
    /// Go `snapMeta.ListDatabases()`.
    fn databases_at(&self, ts: u64) -> Result<Vec<tidb_model::db::DBInfo>, DdlPlanError>;
}

fn unknown(message: String) -> DdlPlanError {
    DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(message))
}

/// Go `executor.RecoverTable` and its DDLExec history lookup.
pub(crate) fn recover_table_by_job_or_name<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    by_name: &Option<(String, String)>,
    job_id: &i64,
    new_name: &String,
    flashback: &bool,
    job_context: &dyn DdlSessionContext,
    gc_safe_point: u64,
    at: &dyn SnapshotMetaAt,
) -> Result<tidb_ddl_jobsubmit::JobSpec, DdlPlanError> {
    let (job, mut table_info) = match by_name {
        Some((schema, table)) => recover_table_by_name(
            snapshot,
            catalog,
            schema,
            table,
            gc_safe_point,
            at,
            *flashback,
        )?,
        None => {
            // Go `getRecoverTableByJobID`.
            let job = tidb_infoschema::cluster_catalog::with_meta_reader(snapshot, |reader| {
                reader.get_history_ddl_job::<Job>(*job_id)
            })
            .map_err(DdlPlanError::Meta)?
            .ok_or_else(|| {
                DdlPlanError::from(
                    tidb_dbterror::ERR_DDL_JOB_NOT_FOUND
                        .gen_with_stack_by_args(&[(*job_id).into()]),
                )
            })?;
            if !matches!(
                job.type_,
                ActionType::ACTION_DROP_TABLE | ActionType::ACTION_TRUNCATE_TABLE
            ) {
                return Err(unknown(format!(
                    "Job {} type is {}, not dropped/truncated table",
                    job.id, job.type_
                )));
            }
            let snapshot_ts = get_recover_snapshot_ts(&job);
            tidb_gcutil::validate_snapshot_with_gc_safe_point(snapshot_ts, gc_safe_point).map_err(
                |error| {
                    gc_error(match error {
                        tidb_gcutil::Error::SnapshotTooOld { safe_point_time } => {
                            tidb_gcutil::Error::SnapshotTooOld { safe_point_time }
                        }
                        other => tidb_gcutil::Error::Context(tidb_terror::MysqlError::unknown(
                            other.to_string(),
                        )),
                    })
                },
            )?;
            let table = at
                .table_at(snapshot_ts, job.schema_id, job.table_id)?
                .ok_or_else(|| {
                    DdlPlanError::from(
                        tidb_infoschema::infoschema_errors::ERR_TABLE_NOT_EXISTS
                            .gen_with_stack_by_args(&[
                                format!("(Schema ID {})", job.schema_id).into(),
                                format!("(Table ID {})", job.table_id).into(),
                            ]),
                    )
                })?;
            (job, table)
        }
    };
    let old_table_name = match by_name {
        // Go `executeFlashbackTable`: `s.Table.Name.L`.
        Some((_, table)) if *flashback => table.go_to_lower(),
        _ => table_info.name.lowercase().to_owned(),
    };
    if !new_name.is_empty() {
        let old_name = table_info.name.lowercase().to_owned();
        table_info.name = tidb_ast::CiString::new(new_name);
        // A self-reference follows the rename.
        let old_schema = job.schema_name.to_string().go_to_lower();
        for fk in table_info.foreign_keys.iter_deref() {
            let mut fk = fk.write();
            if fk.version >= tidb_model::table::FK_VERSION1
                && fk.ref_schema.lowercase() == old_schema
                && fk.ref_table.lowercase() == old_name
            {
                fk.ref_table = table_info.name.clone();
            }
        }
    }
    // Check that the table ID does not exist (Go `is.TableByID`, over the
    // metadata this catalog image holds).
    let existing = catalog
        .table_info_by_id(table_info.id)
        .map(|table| table.read().name.original().to_owned());
    if let Some(existing) = existing {
        let action = if *flashback { "flashback" } else { "recover" };
        let name = match by_name {
            Some((_, table)) if *flashback => table.clone(),
            _ => table_info.name.original().to_owned(),
        };
        return Err(DdlPlanError::from(
            tidb_dbterror::CLASS_SCHEMA
                .new_std(tidb_errno::errcode::ErrTableExists)
                .generate(format!(
                    "Table '{name}' already been {action} to '{existing}', can't be {action} repeatedly"
                )),
        ));
    }
    let snapshot_ts = get_recover_snapshot_ts(&job);
    let auto_ids = at.auto_ids_at(snapshot_ts, job.schema_id, job.table_id)?;

    // Go `executor.RecoverTable`.
    let schema_id = job.schema_id;
    let Some(schema) = catalog.schema_by_id(schema_id) else {
        return Err(DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                .gen_with_stack_by_args(&[format!("(Schema ID {schema_id})").into()]),
        ));
    };
    let schema_name = schema.read().name.clone();
    if catalog.table_exists(schema_name.original(), table_info.name.original()) {
        return Err(DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_TABLE_EXISTS
                .gen_with_stack_by_args(&[table_info.name.original().into()]),
        ));
    }
    // FLASHBACK TABLE ... TO renames within the same schema.
    let involving_schema_info = if old_table_name != table_info.name.lowercase() {
        vec![
            tidb_model::InvolvingSchemaInfo {
                database: schema_name.lowercase().into(),
                table: old_table_name.as_str().into(),
                ..Default::default()
            },
            tidb_model::InvolvingSchemaInfo {
                database: schema_name.lowercase().into(),
                table: table_info.name.lowercase().into(),
                ..Default::default()
            },
        ]
    } else {
        Vec::new()
    };
    table_info.state = SchemaState::NONE;
    let mut recover_job = session_job(job_context, ActionType::ACTION_RECOVER_TABLE);
    recover_job.schema_id = schema_id;
    recover_job.table_id = table_info.id;
    recover_job.schema_name = schema_name.lowercase().into();
    recover_job.table_name = table_info.name.lowercase().into();
    recover_job.involving_schema_info = involving_schema_info.into();
    let recover_info = tidb_model::RecoverTableInfo {
        schema_id,
        table_info: Some(GoShared::new(table_info)),
        drop_job_id: job.id,
        snapshot_ts,
        auto_ids,
        old_schema_name: job.schema_name.to_string(),
        old_table_name,
    };
    // Go `executor.RecoverTable`: `checkRecoverTableForeignKeys` against the
    // table at the recovery's snapshot.
    crate::foreign_key_build::check_recover_table_foreign_keys(
        catalog,
        schema_name.lowercase(),
        &recover_info,
        &snapshot_get_table(at, recover_info.snapshot_ts),
    )?;
    tidb_failpoint::inject_call(
        "github.com/pingcap/tidb/pkg/ddl/afterCheckRecoverTableForeignKeys",
        &mut recover_info.clone(),
    );
    let args = tidb_model::RecoverArgs {
        recover_info: Some(GoShared::new(tidb_model::RecoverSchemaInfo {
            recover_table_infos: Some(vec![GoShared::new(recover_info)]),
            ..Default::default()
        })),
        check_flag: 0,
        affected_physical_ids: Vec::new(),
    };
    Ok(tidb_ddl_jobsubmit::JobSpec {
        job: recover_job,
        args: tidb_model::JobArgsValue::Recover(Some(GoShared::new(args))),
        id_allocated: false,
    })
}

/// Go `meta.NewReader(store.GetSnapshot(ts)).GetTable`: `ErrDBNotExists`
/// for a missing schema, `None` for a missing table.
fn snapshot_get_table(
    at: &dyn SnapshotMetaAt,
    ts: u64,
) -> impl Fn(i64, i64) -> Result<Option<TableInfo>, DdlPlanError> + '_ {
    move |schema_id, table_id| {
        if at.database_at(ts, schema_id)?.is_none() {
            return Err(DdlPlanError::from(
                tidb_meta::meta_errors::ERR_DB_NOT_EXISTS.gen_with_stack("database doesn't exist"),
            ));
        }
        at.table_at(ts, schema_id, table_id)
    }
}

/// Go `GetRecoverSnapshotTS`.
pub fn get_recover_snapshot_ts(job: &Job) -> u64 {
    if job.real_start_ts != 0 {
        job.real_start_ts
    } else {
        job.start_ts
    }
}

/// Go `GetDropOrTruncateTableInfoFromJobsByStore`: each drop or truncate
/// of `jobs`, inside the GC safe point, with its table read at the job's
/// snapshot, handed to `f` until it finishes. A snapshot older than the
/// safe point fails with `ErrSnapshotTooOld`. `extra_job_types` lets
/// callers inspect additional candidates to explicitly reject unsupported
/// objects.
pub fn get_drop_or_truncate_table_info_from_jobs_by_store(
    jobs: &[Job],
    gc_safe_point: u64,
    get_table: &dyn Fn(u64, i64, i64) -> Result<Option<TableInfo>, DdlPlanError>,
    f: &mut dyn FnMut(&Job, TableInfo) -> Result<bool, DdlPlanError>,
    extra_job_types: &[ActionType],
) -> Result<bool, DdlPlanError> {
    for job in jobs {
        if job.type_ != ActionType::ACTION_DROP_TABLE
            && job.type_ != ActionType::ACTION_TRUNCATE_TABLE
            && !extra_job_types.contains(&job.type_)
        {
            continue;
        }

        let snapshot_ts = get_recover_snapshot_ts(job);
        // Check GC safe point for getting snapshot infoSchema.
        tidb_gcutil::validate_snapshot_with_gc_safe_point(snapshot_ts, gc_safe_point).map_err(
            |error| {
                gc_error(match error {
                    tidb_gcutil::Error::SnapshotTooOld { safe_point_time } => {
                        tidb_gcutil::Error::SnapshotTooOld { safe_point_time }
                    }
                    other => tidb_gcutil::Error::Context(tidb_terror::MysqlError::unknown(
                        other.to_string(),
                    )),
                })
            },
        )?;

        // The dropped/truncated DDL maybe execute failed that caused by the
        // parallel DDL execution, then can't find the table from the snapshot
        // info-schema. Should just ignore it here (`meta.ErrDBNotExists` is
        // `None` too), see more in TestParallelDropSchemaAndDropTable.
        let Some(tbl) = get_table(snapshot_ts, job.schema_id, job.table_id)? else {
            continue;
        };
        let finish = f(job, tbl)?;
        if finish {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Go master `checkFlashbackTableMaterializedView`.
fn check_flashback_table_materialized_view(tbl_info: &TableInfo) -> Result<(), DdlPlanError> {
    let object_type = if tbl_info.materialized_view.is_some() {
        "materialized view table"
    } else if tbl_info.materialized_view_log.is_some() {
        "materialized view log table"
    } else if tbl_info.materialized_view_shadow.is_some() {
        "materialized view shadow table"
    } else {
        return Ok(());
    };
    Err(DdlPlanError::from(
        tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL
            .gen_with_stack_by_args(&[format!("FLASHBACK TABLE on {object_type}").into()]),
    ))
}

/// Go `getRecoverTableByTableName` over `IterHistoryDDLJobs` and
/// `GetDropOrTruncateTableInfoFromJobs`; `for_flashback` refuses a
/// materialized view, its log or its shadow (Go master).
fn recover_table_by_name<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    schema: &str,
    table: &str,
    gc_safe_point: u64,
    at: &dyn SnapshotMetaAt,
    for_flashback: bool,
) -> Result<(Job, TableInfo), DdlPlanError> {
    let schema_name = schema.go_to_lower();
    let table_name = table.go_to_lower();
    if for_flashback {
        if let Some((_, current_table)) = catalog.table_info_by_name(schema, table) {
            check_flashback_table_materialized_view(&current_table.read())?;
        }
    }
    let mut found = None;
    let mut handle_job_and_table_info = |job: &Job, tbl_info: TableInfo| {
        if tbl_info.name.lowercase() != table_name {
            return Ok(false);
        }
        let Some(job_schema) = catalog.schema_by_id(job.schema_id) else {
            return Ok(false);
        };
        if job_schema.read().name.lowercase() == schema_name {
            if for_flashback {
                check_flashback_table_materialized_view(&tbl_info)?;
            }
            found = Some((job.clone(), tbl_info));
            return Ok(true);
        }
        Ok(false)
    };
    // "Inspect MV drops in history order so they cannot be skipped in favor
    // of an older ordinary table with the same name. The callback rejects
    // them."
    let extra_job_types: &[ActionType] = if for_flashback {
        &[
            ActionType::ACTION_DROP_MATERIALIZED_VIEW,
            ActionType::ACTION_DROP_MATERIALIZED_VIEW_LOG,
            ActionType::ACTION_DROP_MATERIALIZED_VIEW_SHADOW,
        ]
    } else {
        &[]
    };
    let get_table = |ts: u64, schema_id: i64, table_id: i64| at.table_at(ts, schema_id, table_id);
    if let Err(error) = get_drop_or_truncate_table_info_from_jobs_by_store(
        &history_ddl_jobs(snapshot)?,
        gc_safe_point,
        &get_table,
        &mut handle_job_and_table_info,
        extra_job_types,
    ) {
        if error.equal(&tidb_variable::variable_errors::ERR_SNAPSHOT_TOO_OLD) {
            return Err(unknown(format!(
                "Can't find dropped/truncated table '{table}' in GC safe point {}",
                ts_convert2_time_string(gc_safe_point)
            )));
        }
        return Err(error);
    }
    let Some((job, table_info)) = found else {
        return Err(unknown(format!(
            "Can't find localTemporary/dropped/truncated table: {table} in DDL history jobs"
        )));
    };
    // Dropping local temporary tables won't appear in DDL jobs.
    if table_info.temp_table_type == tidb_model::TempTableType::GLOBAL {
        return Err(DdlPlanError::from(
            tidb_exeerrors::ERR_UNSUPPORTED_FLASHBACK_TMP_TABLE.gen_with_stack_by_args(&[]),
        ));
    }
    Ok((job, table_info))
}

/// Go `model.TSConvert2Time(ts).String()`.
fn ts_convert2_time_string(ts: u64) -> String {
    tidb_go_time_layout::go_unix_milli_string(tidb_model::GoTime::from_tso(ts).unix_milli())
}

/// Go `executor.RecoverSchema` and its DDLExec history lookup.
pub(crate) fn recover_schema<S: MetaSnapshot>(
    snapshot: &mut S,
    catalog: &SessionExtendedInfoSchema,
    name: &String,
    new_name: &String,
    job_context: &dyn DdlSessionContext,
    gc_safe_point: u64,
    at: &dyn SnapshotMetaAt,
) -> Result<tidb_ddl_jobsubmit::JobSpec, DdlPlanError> {
    let db_name = if new_name.is_empty() { name } else { new_name };
    // Check the schema name does not exist.
    if super::find_database(catalog, db_name).is_some() {
        return Err(DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_DATABASE_EXISTS
                .gen_with_stack_by_args(&[db_name.as_str().into()]),
        ));
    }
    let mut recover_schema_info = recover_schema_by_name(snapshot, name, gc_safe_point, at)?;
    let db_info = recover_schema_info
        .db_info
        .clone()
        .expect("getRecoverDBByName fills DBInfo");
    // Check the schema ID does not exist.
    let schema_id = db_info.read().id;
    if let Some(schema) = catalog.schema_by_id(schema_id) {
        return Err(DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_DATABASE_EXISTS.generate(format!(
                "Schema '{name}' already been recover to '{}', can't be recover repeatedly",
                schema.read().name.original()
            )),
        ));
    }
    db_info.write().name = tidb_ast::CiString::new(db_name);

    // Go `executor.RecoverSchema`.
    let db_lower = db_info.read().name.lowercase().to_owned();
    let mut involving_schema_info = vec![tidb_model::InvolvingSchemaInfo {
        database: db_lower.as_str().into(),
        table: tidb_model::job::INVOLVING_ALL.into(),
        ..Default::default()
    }];
    if recover_schema_info.old_schema_name.lowercase() != db_lower {
        involving_schema_info.push(tidb_model::InvolvingSchemaInfo {
            database: recover_schema_info.old_schema_name.lowercase().into(),
            table: tidb_model::job::INVOLVING_ALL.into(),
            ..Default::default()
        });
    }
    db_info.write().state = SchemaState::NONE;
    recover_schema_info.db_info = Some(db_info);
    let mut recover_job = session_job(job_context, ActionType::ACTION_RECOVER_SCHEMA);
    recover_job.involving_schema_info = involving_schema_info.into();
    let args = tidb_model::RecoverArgs {
        recover_info: Some(GoShared::new(recover_schema_info)),
        check_flag: 0,
        affected_physical_ids: Vec::new(),
    };
    Ok(tidb_ddl_jobsubmit::JobSpec {
        job: recover_job,
        args: tidb_model::JobArgsValue::Recover(Some(GoShared::new(args))),
        id_allocated: false,
    })
}

/// Go `getRecoverDBByName`: the newest `DROP DATABASE` of `schema_name` in
/// the DDL history, inside the GC safe point, read at its snapshot.
fn recover_schema_by_name<S: MetaSnapshot>(
    snapshot: &mut S,
    schema_name: &str,
    gc_safe_point: u64,
    at: &dyn SnapshotMetaAt,
) -> Result<tidb_model::RecoverSchemaInfo, DdlPlanError> {
    let lower = schema_name.go_to_lower();
    for job in history_ddl_jobs(snapshot)? {
        if job.type_ != ActionType::ACTION_DROP_SCHEMA {
            continue;
        }
        let snapshot_ts = get_recover_snapshot_ts(&job);
        // Check the GC safe point for reading the snapshot.
        if let Err(error) =
            tidb_gcutil::validate_snapshot_with_gc_safe_point(snapshot_ts, gc_safe_point)
        {
            let tidb_gcutil::Error::SnapshotTooOld { safe_point_time } = error else {
                return Err(unknown(error.to_string()));
            };
            return Err(unknown(format!(
                "Can't find dropped database '{schema_name}' in GC safe point {safe_point_time}"
            )));
        }
        // A drop that failed under a parallel DDL leaves no schema at its
        // snapshot; it is skipped.
        let Some(schema_info) = at.database_at(snapshot_ts, job.schema_id)? else {
            continue;
        };
        if schema_info.name.lowercase() != lower {
            continue;
        }
        // Go master: the job's submission snapshot can precede the last
        // refresh/purge. Recover both metadata and maintenance state
        // immediately before the transaction that removed the database and
        // its maintenance records.
        let schema_version = job
            .binlog_info
            .as_ref()
            .map_or(0, |info| info.read().schema_version);
        if schema_version <= 0 {
            return Err(unknown(
                "flashback database: dropped database has no final schema version".to_owned(),
            ));
        }
        let start_ts = snapshot.start_ts();
        let diff = tidb_infoschema::cluster_catalog::with_meta_reader(snapshot, |reader| {
            reader.schema_diff(schema_version)
        })
        .map_err(DdlPlanError::Meta)?;
        if !diff.as_ref().is_some_and(|diff| {
            diff.version == schema_version
                && diff.action_type == ActionType::ACTION_DROP_SCHEMA
                && diff.schema_id == job.schema_id
        }) {
            return Err(unknown(
                "flashback database: final drop schema diff is missing or inconsistent".to_owned(),
            ));
        }
        let commit_ts = at
            .schema_diff_commit_ts(schema_version, start_ts)
            .map_err(|error| {
                unknown(format!(
                    "flashback database: cannot determine drop commit timestamp: {error}"
                ))
            })?;
        if commit_ts <= job.start_ts {
            return Err(unknown(
                "flashback database: invalid drop commit timestamp".to_owned(),
            ));
        }
        let snapshot_ts = commit_ts - 1;
        let Some(schema_info) = at
            .database_at(snapshot_ts, job.schema_id)?
            .filter(|schema_info| schema_info.name.lowercase() == lower)
        else {
            return Err(unknown(
                "flashback database: schema metadata missing before drop commit".to_owned(),
            ));
        };
        return Ok(tidb_model::RecoverSchemaInfo {
            db_info: Some(GoShared::new(schema_info)),
            recover_table_infos: None,
            load_tables_on_execute: true,
            drop_job_id: job.id,
            snapshot_ts,
            old_schema_name: tidb_ast::CiString::new(schema_name),
        });
    }
    Err(unknown(format!(
        "Can't find dropped database: {schema_name} in DDL history jobs"
    )))
}

/// Go `IterHistoryDDLJobs`' order: the history newest first, in batches of
/// `DefNumHistoryJobs`.
fn history_ddl_jobs<S: MetaSnapshot>(snapshot: &mut S) -> Result<Vec<Job>, DdlPlanError> {
    tidb_infoschema::cluster_catalog::with_meta_reader(snapshot, |reader| {
        let mut iterator = reader.get_last_history_ddl_jobs_iterator::<Job>()?;
        let mut jobs = Vec::new();
        loop {
            let mut batch = Vec::new();
            tidb_meta::transaction::LastJobIterator::get_last_jobs(&mut iterator, 10, &mut batch)?;
            if batch.is_empty() {
                return Ok(jobs);
            }
            jobs.extend(batch);
        }
    })
    .map_err(DdlPlanError::Meta)
}

#[cfg(test)]
mod recover_gc_barrier_tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use tidb_kv::region_map::RegionStore;

    use super::*;

    /// A PD-backed store whose codec names keyspace 42, recording barriers;
    /// `fail_set_after` fails every `SetGCBarrier` after that many calls.
    #[derive(Debug, Default)]
    struct BarrierStore {
        barriers: Mutex<Vec<(u32, String, u64)>>,
        sets: Mutex<usize>,
        fail_set_after: Option<usize>,
        unimplemented: bool,
    }

    impl RegionStore for BarrierStore {
        fn split_regions(
            &self,
            _: Vec<Vec<u8>>,
            _: bool,
            _: Option<i64>,
        ) -> (Vec<u64>, Option<String>) {
            (Vec::new(), None)
        }
        fn wait_scatter_region_finish(&self, _: u64, _: i64) -> Result<(), String> {
            Ok(())
        }
        fn check_region_in_scattering(&self, _: u64) -> Result<bool, String> {
            Ok(false)
        }
        fn load_regions_in_key_range(
            &self,
            _: &[u8],
            _: &[u8],
        ) -> Result<Vec<tidb_kv::region_map::RegionMeta>, String> {
            Ok(Vec::new())
        }
        fn gc_states_keyspace_id(&self) -> Option<u32> {
            Some(42)
        }
        fn set_gc_barrier(
            &self,
            keyspace_id: u32,
            barrier_id: &str,
            barrier_ts: u64,
            ttl: Duration,
        ) -> Result<(), String> {
            assert_eq!(ttl, RECOVER_GC_BARRIER_TTL);
            if self.unimplemented {
                return Err("Unimplemented feature".to_owned());
            }
            let mut sets = self.sets.lock().unwrap();
            *sets += 1;
            if self.fail_set_after.is_some_and(|after| *sets > after) {
                return Err("injected renew failure".to_owned());
            }
            let mut barriers = self.barriers.lock().unwrap();
            barriers.retain(|(_, id, _)| id != barrier_id);
            barriers.push((keyspace_id, barrier_id.to_owned(), barrier_ts));
            Ok(())
        }
        fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> Result<(), String> {
            if self.unimplemented {
                return Err("Unimplemented feature".to_owned());
            }
            self.barriers
                .lock()
                .unwrap()
                .retain(|(ks, id, _)| !(*ks == keyspace_id && id == barrier_id));
            Ok(())
        }
    }

    fn with_renew_interval<T>(interval: Duration, body: impl FnOnce() -> T) -> T {
        let previous = RECOVER_GC_BARRIER_RENEW_INTERVAL_MS.swap(
            interval.as_millis() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
        let result = body();
        RECOVER_GC_BARRIER_RENEW_INTERVAL_MS.store(previous, std::sync::atomic::Ordering::Relaxed);
        result
    }

    fn eventually(mut condition: impl FnMut() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while !condition() {
            assert!(std::time::Instant::now() < deadline, "condition never held");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// Go `TestRecoverGCBarrierUsesActualKeyspaceAndRenews` (d2d8d42b916):
    /// the barrier is set in the store's keyspace, renewed in the
    /// background, and deleted.
    #[test]
    fn recover_gc_barrier_uses_actual_keyspace_and_renews() {
        let store = Arc::new(BarrierStore::default());
        let job_id = 1001;
        set_recover_gc_barrier(Some(store.as_ref()), job_id, 100).unwrap();
        assert_eq!(
            *store.barriers.lock().unwrap(),
            [(42, recover_gc_barrier_id(42, job_id), 100)]
        );
        assert_eq!(recover_gc_barrier_id(42, job_id), "ddl-recover-42-1001");

        // Background renewer updates the barrier independently while work runs.
        with_renew_interval(Duration::from_millis(15), || {
            let renewer = RecoverGcBarrierRenewer::start(
                Some(store.clone() as Arc<dyn RegionStore>),
                job_id,
                150,
            );
            eventually(|| {
                store
                    .barriers
                    .lock()
                    .unwrap()
                    .first()
                    .is_some_and(|barrier| barrier.2 == 150)
            });
            assert_eq!(renewer.renew_err(), None);
        });
        assert_eq!(store.barriers.lock().unwrap().len(), 1);

        delete_recover_gc_barrier(Some(store.as_ref()), job_id).unwrap();
        assert!(store.barriers.lock().unwrap().is_empty());
        // A store without PD sets and deletes nothing.
        set_recover_gc_barrier(None, job_id, 100).unwrap();
        delete_recover_gc_barrier(None, job_id).unwrap();
    }

    /// Go `TestRecoverSchemaRenewsGCBarrierWhilePreparationBlocked`'s
    /// "cancels preparation and job when renewal fails": the renewal error is
    /// kept, and the renewer stops on drop.
    #[test]
    fn recover_gc_barrier_renewal_failure_is_reported() {
        let store = Arc::new(BarrierStore {
            fail_set_after: Some(1),
            ..BarrierStore::default()
        });
        set_recover_gc_barrier(Some(store.as_ref()), 7, 100).unwrap();
        with_renew_interval(Duration::from_millis(15), || {
            let renewer =
                RecoverGcBarrierRenewer::start(Some(store.clone() as Arc<dyn RegionStore>), 7, 100);
            eventually(|| renewer.renew_err().is_some());
            assert_eq!(
                renewer.renew_err().as_deref(),
                Some("injected renew failure")
            );
        });
    }

    /// Go `setRecoverGCBarrier` / `deleteRecoverGCBarrier`: a classic PD
    /// without GC barriers is skipped, NextGen fails.
    #[test]
    fn recover_gc_barrier_unimplemented_pd() {
        let store = BarrierStore {
            unimplemented: true,
            ..BarrierStore::default()
        };
        let set = set_recover_gc_barrier(Some(&store), 7, 100);
        let delete = delete_recover_gc_barrier(Some(&store), 7);
        if tidb_config_kerneltype::is_next_gen() {
            assert!(set.is_err() && delete.is_err());
        } else {
            assert_eq!((set, delete), (Ok(()), Ok(())));
        }
    }
}
