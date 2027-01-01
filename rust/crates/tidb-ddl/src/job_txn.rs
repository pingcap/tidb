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

//! The DDL job step's transaction, as Go's `runOneJobStep` writes through
//! `meta.NewMutator(txn)`: reads see the step's own writes over the job's
//! snapshot, and the writes are what the worker commits.

use std::collections::BTreeMap;

use tidb_infoschema::cluster_catalog::{ClusterCatalogError, MetaPairs, MetaSnapshot};
use tidb_structure::transaction::{RawRangeVisitor, RawTransaction};
use tidb_kv::transaction::{BufferMutation, BufferMutationOp};

/// Go's job transaction: the snapshot's keys with this step's writes over
/// them (Go's `MemBuffer`). It is the snapshot every handler reads (a
/// multi-schema change's sub-jobs read the writes of the ones before them)
/// and the transaction `meta()` writes through.
pub struct JobTxn<'a> {
    inner: &'a mut dyn MetaSnapshot,
    start_ts: u64,
    /// Go `w.sess`: the session whose transaction the step is, through which
    /// the step's system-table statements run.
    session: StepSession,
    /// Go `jobCtx.store`'s region cache and PD client; `None` for a run
    /// without one.
    region_store: Option<std::sync::Arc<dyn tidb_kv::region_map::RegionStore>>,
    /// Each written key's value; `None` deletes it.
    writes: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    /// The snapshot's own error for a read the meta reader made that failed,
    /// so a storage error keeps its SQL identity.
    failed: Option<ClusterCatalogError>,
}

/// Go `meta.Mutator` over a job step's transaction (`jobCtx.metaMut`).
pub type JobMeta<'t, 'a> = tidb_meta::transaction::Mutator<&'t mut JobTxn<'a>>;

impl<'a> JobTxn<'a> {
    /// The transaction of one step over `inner` (the job's snapshot, or a
    /// multi-schema change's transaction for one of its sub-jobs).
    pub fn new(inner: &'a mut dyn MetaSnapshot, start_ts: u64, session: StepSession) -> Self {
        Self {
            inner,
            start_ts,
            session,
            region_store: None,
            writes: BTreeMap::new(),
            failed: None,
        }
    }

    /// The step's region store (see [`Self::region_store`]).
    #[must_use]
    pub fn with_region_store(
        mut self,
        region_store: Option<std::sync::Arc<dyn tidb_kv::region_map::RegionStore>>,
    ) -> Self {
        self.region_store = region_store;
        self
    }

    /// Go `jobCtx.store`'s region cache and PD client.
    #[must_use]
    pub fn region_store(&self) -> Option<std::sync::Arc<dyn tidb_kv::region_map::RegionStore>> {
        self.region_store.clone()
    }

    /// Go `jobCtx.store.GetCodec()` for the current DDL step.
    #[must_use]
    pub fn keyspace(&self) -> &tikv_client::request::Keyspace {
        &self.session.keyspace
    }

    /// The step's session, for a transaction nested in this one.
    #[must_use]
    pub fn session(&self) -> StepSession {
        self.session.clone()
    }

    /// Go `jobCtx.oldDDLCtx.startMode`.
    #[must_use]
    pub fn start_mode(&self) -> crate::StartMode {
        self.session.start_mode
    }

    /// Go `w.sess.Execute(ctx, sql, label)` in the step's transaction.
    ///
    /// # Errors
    ///
    /// The statement's own error.
    pub fn execute(
        &self,
        sql: &str,
        label: &str,
        args: &[tidb_sqlescape::SqlArg<'_>],
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, tidb_terror::MysqlError> {
        self.session.execute(self.start_ts, sql, label, args)
    }

    /// Go `w.sess`, opened at the step's start timestamp.
    ///
    /// # Errors
    ///
    /// The session's failure to open.
    pub fn sess(&self) -> Result<tidb_ddl_session::DdlSession, tidb_terror::MysqlError> {
        self.session.sess(self.start_ts)
    }

    /// The transaction's start timestamp.
    #[must_use]
    pub fn start_ts(&self) -> u64 {
        self.start_ts
    }

    /// Go `jobCtx.jobArgs = args`.
    pub(crate) fn set_job_args<T: tidb_model::JobArgs>(&self, args: &tidb_model::GoShared<T>) {
        *self.session.step_ctx.job_args.lock().unwrap() = Some(T::into_job_args_value(Some(args.clone())));
    }

    /// Go `jobCtx.jobArgs.(*T)`.
    pub(crate) fn job_args<T: tidb_model::JobArgs>(
        &self,
    ) -> Result<tidb_model::GoShared<T>, tidb_ddl_build::plan_error::DdlPlanError> {
        let args = self.session.step_ctx.job_args.lock().unwrap();
        args.as_ref().and_then(T::from_job_args_value).flatten().ok_or_else(|| {
            tidb_ddl_build::plan_error::DdlPlanError::Encode(format!(
                "the step recorded no {}",
                std::any::type_name::<T>()
            ))
        })
    }

    /// Go `updateVersionAndTableInfo`'s `if jobCtx.multiSchemaDiff != nil {
    /// SetSchemaDiffForMultiInfos(jobCtx.multiSchemaDiff, multiInfos...) }`.
    pub fn record_multi_schema_infos(&self, infos: &[(i64, i64)]) {
        if let Some(collected) = self.session.step_ctx.multi_schema_diff.lock().unwrap().as_mut() {
            collected.extend_from_slice(infos);
        }
    }

    /// [`Self::execute`] in materialized view maintenance.
    pub fn execute_in_mview_maintenance(
        &self,
        sql: &str,
        label: &str,
        args: &[tidb_sqlescape::SqlArg<'_>],
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, tidb_terror::MysqlError> {
        self.session.execute_in_mview_maintenance(self.start_ts, sql, label, args)
    }

    /// Go `meta.NewMutator(txn)`.
    pub fn meta(&mut self) -> JobMeta<'_, 'a> {
        tidb_meta::transaction::Mutator::new(self)
    }

    /// Writes a handler planned as raw mutations, so the reads after them see
    /// them.
    pub fn stage(&mut self, mutations: &[BufferMutation]) {
        for mutation in mutations {
            match mutation.kind() {
                BufferMutationOp::Set => {
                    self.writes
                        .insert(mutation.key().to_vec(), Some(mutation.value().to_vec()));
                }
                BufferMutationOp::Delete => {
                    self.writes.insert(mutation.key().to_vec(), None);
                }
                BufferMutationOp::Lock => {}
            }
        }
    }

    /// This step's writes in key order, as the worker commits them.
    pub fn into_mutations(self) -> Result<Vec<BufferMutation>, ClusterCatalogError> {
        self.writes
            .into_iter()
            .map(|(key, value)| match value {
                Some(value) => BufferMutation::set(key, value),
                None => BufferMutation::delete(key),
            })
            .collect::<Result<_, _>>()
            .map_err(|error| ClusterCatalogError::Decode(error.to_string()))
    }

    fn read<R>(&mut self, result: Result<R, ClusterCatalogError>) -> tidb_meta::Result<R> {
        tidb_infoschema::cluster_catalog::keep_storage_error(&mut self.failed, result)
    }

    /// The pairs `inner` returned for `[start, end)` with this step's writes
    /// over them, in key order; a write without a value is a deletion.
    fn overlay(&self, stored: MetaPairs, start: &[u8], end: &[u8]) -> MetaPairs {
        let mut merged: BTreeMap<_, _> = stored.into_iter().collect();
        for (key, write) in self.writes.range(start.to_vec()..).take_while(|(key, _)| key.as_slice() < end) {
            match write {
                Some(value) => merged.insert(key.clone(), value.clone()),
                None => merged.remove(key),
            };
        }
        merged.into_iter().collect()
    }
}

/// Go `w.sess` for one step: the worker's session pool and the step's
/// staged writes, which every statement of the step stages into and the
/// step commits with its meta writes.
#[derive(Clone)]
pub struct StepSession {
    /// The DDL owner's transaction codec, shared with nested and rollback steps.
    pub keyspace: tikv_client::request::Keyspace,
    /// Go `w.sessPool`.
    pub pool: std::sync::Arc<dyn tidb_ddl_build::session_pool::DdlSessionPool>,
    /// Go `w.sess`'s membuffer.
    pub buffer: tidb_store_driver_txn::cluster_storage::MutationBuffer,
    /// Go `w.sess` itself: the step's one session, opened at its first
    /// statement and shared by every statement of the step.
    pub sql: StepSqlSlot,
    /// Go `jobCtx.oldDDLCtx.startMode`.
    pub start_mode: crate::StartMode,
    /// Go `jobContext`'s per-step state.
    pub step_ctx: JobStepContextRef,
    /// Go `jobContext.schemaVersionManager`, the DDL's one.
    pub schema_ver: std::sync::Arc<crate::SchemaVersionManager>,
    /// Go `worker.seqAllocator`: the owner's job scheduler's counter of
    /// finished jobs (`job.SeqNum`).
    pub seq_allocator: std::sync::Arc<std::sync::atomic::AtomicU64>,
    /// Go `w.ctx`, which ends with the ownership or the DDL.
    pub check_owner: std::sync::Arc<dyn Fn() -> Result<(), String> + Send + Sync>,
}

/// What ended [`StepSession::wait`].
pub(crate) enum StepWait<T> {
    /// The wait's own event.
    Ready(T),
    /// Go `<-w.ctx.Done()`, with its error.
    Stopped(String),
    /// The interval.
    Timeout,
}

/// Go `jobContext`'s per-step state, shared by a step's worker and every
/// session (nested sub-job transactions included) of the step.
#[derive(Debug, Default)]
pub struct JobStepContext {
    /// Go `jobCtx.multiSchemaDiff`: the related tables (`(schema ID, table
    /// ID)`) sub-jobs update while they cross the non-revertible boundary in
    /// the same transaction; `None` outside such a batch.
    pub multi_schema_diff: tidb_goruntime::sync::Mutex<Option<Vec<(i64, i64)>>>,
    /// Go `jobCtx.stepOutcome` (2098c6222d2): the outcome a handler chose
    /// for the step; `None` lets the transit resolve it from the result.
    pub(crate) step_outcome: tidb_goruntime::sync::Mutex<Option<crate::cluster_ddl::step_savepoint::StepOutcome>>,
    /// Go `jobCtx.jobArgs`: the arguments a handler hands to
    /// `updateSchemaVersion`.
    job_args: tidb_goruntime::sync::Mutex<Option<tidb_model::JobArgsValue>>,
    /// Go `jobCtx.storageClassTransitionManager`.
    pub(crate) storage_class_transition_manager: Option<std::sync::Arc<crate::storage_class_transition::StorageClassTransitionManager>>,
    /// The explicit storage-class operations of a multi-schema change.
    pub(crate) storage_class_transitions: tidb_goruntime::sync::Mutex<PendingStorageClassTransitions>,
}

impl JobStepContext {
    /// A step's state under the owner's transition manager.
    pub(crate) fn new(
        storage_class_transition_manager: Option<std::sync::Arc<crate::storage_class_transition::StorageClassTransitionManager>>,
    ) -> Self {
        Self { storage_class_transition_manager, ..Self::default() }
    }
}

/// Go `jobContext`'s `deferStorageClassTransitionStaging`,
/// `pendingStorageClassTransitions` and `sharedMultiSchemaVersion`.
#[derive(Debug, Default)]
pub(crate) struct PendingStorageClassTransitions {
    /// Whether a sub-job leaves its operation in `pending` for the batch to
    /// stage once every sub-job has stepped.
    pub(crate) defer_staging: bool,
    pub(crate) pending: Vec<crate::storage_class_transition::PendingStorageClassTransition>,
    /// The version the batch's first sub-job published.
    pub(crate) shared_multi_schema_version: i64,
}

/// A shared [`JobStepContext`].
pub type JobStepContextRef = std::sync::Arc<JobStepContext>;

/// The slot of a step's one session (see [`StepSession::sql`]).
pub type StepSqlSlot = std::sync::Arc<tidb_goruntime::sync::Mutex<Option<tidb_ddl_session::DdlSession>>>;

impl StepSession {
    /// Go's `select` over an event, `<-w.ctx.Done()` and
    /// `<-time.After(interval)`: `event` waits up to the time it is given.
    pub(crate) fn wait<T>(
        &self,
        interval: std::time::Duration,
        mut event: impl FnMut(std::time::Duration) -> Option<T>,
    ) -> StepWait<T> {
        const CHECK_INTERVAL: std::time::Duration = std::time::Duration::from_millis(100);
        let started = std::time::Instant::now();
        loop {
            let left = interval.saturating_sub(started.elapsed());
            if let Some(value) = event(left.min(CHECK_INTERVAL)) {
                return StepWait::Ready(value);
            }
            if let Err(error) = (self.check_owner)() {
                return StepWait::Stopped(error);
            }
            if left.is_zero() {
                return StepWait::Timeout;
            }
        }
    }

    /// Go `w.sess`: the step's one session, opened at its first statement.
    ///
    /// # Errors
    ///
    /// The session's failure to open.
    pub fn sess(&self, start_ts: u64) -> Result<tidb_ddl_session::DdlSession, tidb_terror::MysqlError> {
        let mut slot = self
            .sql
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if slot.is_none() {
            *slot = Some(self.pool.open_step_session(start_ts, &self.buffer)?);
        }
        Ok(slot.as_ref().expect("just opened").clone())
    }

    /// Go `flushPendingStorageClassTransitions`: stages what the sub-jobs of a
    /// multi-schema change left for the end of their batch.
    pub(crate) fn flush_pending_storage_class_transitions(&self, start_ts: u64) -> Result<(), tidb_terror::MysqlError> {
        let pending = {
            let mut transitions =
                self.step_ctx.storage_class_transitions.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            transitions.defer_staging = false;
            std::mem::take(&mut transitions.pending)
        };
        pending.iter().try_for_each(|pending| {
            pending.stage(&self.sess(start_ts)?, self.step_ctx.storage_class_transition_manager.as_deref())
        })
    }

    /// Go `w.sess.Execute(ctx, sql, label)` in the step's transaction.
    ///
    /// # Errors
    ///
    /// The session's failure to open, or the statement's error.
    pub fn execute(
        &self,
        start_ts: u64,
        sql: &str,
        label: &str,
        args: &[tidb_sqlescape::SqlArg<'_>],
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, tidb_terror::MysqlError> {
        tidb_ddl_build::session_pool::execute(&self.sess(start_ts)?, sql, label, args)
    }

    /// [`Self::execute`] in materialized view maintenance (Go master's
    /// `vars.InMViewMaintenance = true` around `w.sess.Execute`).
    ///
    /// # Errors
    ///
    /// As [`Self::execute`].
    pub fn execute_in_mview_maintenance(
        &self,
        start_ts: u64,
        sql: &str,
        label: &str,
        args: &[tidb_sqlescape::SqlArg<'_>],
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, tidb_terror::MysqlError> {
        let se = self.sess(start_ts)?;
        use tidb_syssession::GetSessionVars as _;
        let sctx = se.session();
        let swap_in_maintenance = |enabled| {
            sctx.session_vars(|vars| Ok::<_, tidb_sqlexec::SqlExecError>(std::mem::replace(&mut vars.in_mview_maintenance, enabled)))
                .map_err(|error| tidb_terror::MysqlError::of_cause(error.as_ref()))
        };
        let original = swap_in_maintenance(true)?;
        let result = tidb_ddl_build::session_pool::execute(&se, sql, label, args);
        // A closed session has nothing to restore.
        let _ = swap_in_maintenance(original);
        result
    }
}

/// A meta error of a step: the snapshot's own when a read failed, else
/// the meta error itself, as the Go `*terror.Error` it is raised as when it
/// is one (`errors.Trace(meta.ErrDBNotExists...)`).
pub fn job_meta_error(meta: &JobMeta<'_, '_>, error: tidb_meta::MetaError) -> tidb_ddl_build::plan_error::DdlPlanError {
    use tidb_ddl_build::plan_error::DdlPlanError;
    if let Some(failed) = meta.inspect(|txn| txn.failed.clone()).ok().flatten() {
        return DdlPlanError::Meta(failed);
    }
    match error.to_terror() {
        Some(terror) => DdlPlanError::Source(terror),
        None => DdlPlanError::Meta(ClusterCatalogError::Decode(error.to_string())),
    }
}

impl MetaSnapshot for JobTxn<'_> {
    /// Go `Loader.LoadWithTS(startTS)`: the timestamp used by the schema load.
    fn start_ts(&self) -> u64 {
        self.start_ts
    }

    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, ClusterCatalogError> {
        match self.writes.get(key) {
            Some(written) => Ok(written.clone()),
            None => self.inner.get(key),
        }
    }

    fn scan_prefix(&mut self, prefix: &[u8]) -> Result<MetaPairs, ClusterCatalogError> {
        let stored = self.inner.scan_prefix(prefix)?;
        // Go `structure`'s `[prefix, prefix.PrefixNext())`.
        let end = Vec::from(tidb_kv::Key::from(prefix.to_vec()).prefix_next());
        Ok(self.overlay(stored, prefix, &end))
    }

    fn scan_range(&mut self, start: &[u8], end: &[u8]) -> Result<MetaPairs, ClusterCatalogError> {
        let stored = self.inner.scan_range(start, end)?;
        Ok(self.overlay(stored, start, end))
    }

    fn auto_id_client(&self) -> Option<&std::sync::Arc<dyn tidb_autoid::service_rpc::AutoIdServiceRpc>> {
        self.inner.auto_id_client()
    }
}

impl RawTransaction for JobTxn<'_> {
    type Error = tidb_meta::MetaError;

    fn get(&mut self, key: &[u8]) -> tidb_meta::Result<Option<Vec<u8>>> {
        let result = MetaSnapshot::get(self, key);
        self.read(result)
    }

    fn set(&mut self, key: Vec<u8>, value: Vec<u8>) -> tidb_meta::Result<()> {
        self.writes.insert(key, Some(value));
        Ok(())
    }

    fn delete(&mut self, key: &[u8]) -> tidb_meta::Result<()> {
        self.writes.insert(key.to_vec(), None);
        Ok(())
    }

    fn scan_prefix(&mut self, prefix: &[u8]) -> tidb_meta::Result<MetaPairs> {
        let result = MetaSnapshot::scan_prefix(self, prefix);
        self.read(result)
    }

    fn iterate_range(
        &mut self,
        start: &[u8],
        end: &[u8],
        visit: &mut RawRangeVisitor<'_, tidb_meta::MetaError>,
    ) -> tidb_meta::Result<()> {
        let result = MetaSnapshot::scan_range(self, start, end);
        for (key, value) in self.read(result)? {
            visit(&key, &value)?;
        }
        Ok(())
    }
}

impl tidb_meta::transaction::MetaTransaction for JobTxn<'_> {
    /// Go `Loader.LoadWithTS(startTS)`: the timestamp used by the schema load.
    fn start_ts(&self) -> u64 {
        self.start_ts
    }

    /// Go `NewMutator`'s priority and disk-full options are the worker
    /// transaction's own here.
    fn configure_meta_mutator(&mut self) {}
}

/// A store without any metadata.
#[cfg(test)]
pub(crate) struct EmptySnapshot;

#[cfg(test)]
impl tidb_infoschema::cluster_catalog::MetaSnapshot for EmptySnapshot {
    fn get(&mut self, _: &[u8]) -> Result<Option<Vec<u8>>, tidb_infoschema::cluster_catalog::ClusterCatalogError> {
        Ok(None)
    }

    fn scan_prefix(
        &mut self,
        _: &[u8],
    ) -> Result<tidb_infoschema::cluster_catalog::MetaPairs, tidb_infoschema::cluster_catalog::ClusterCatalogError> {
        Ok(Vec::new())
    }
}

/// The store of a test that opens no transaction on it.
#[cfg(test)]
pub(crate) struct UnusedStore;

#[cfg(test)]
impl tidb_kv::kv_storage::Storage for UnusedStore {
    fn begin(&self) -> Result<Box<dyn tidb_kv::kv_storage::Transaction>, tidb_kv::Error> {
        unreachable!("the test opens no transaction")
    }

    fn get_snapshot(&self, _: u64) -> std::sync::Arc<dyn tidb_kv::cluster_storage::ClusterSnapshot> {
        unreachable!("the test reads no snapshot")
    }
}

/// A step session over a pool no statement reaches, for a test that drives a
/// step's meta writes alone (Go `kv.RunInNewTxn` + `meta.NewMutator`).
#[cfg(test)]
pub(crate) fn unused_step_session(start_mode: crate::StartMode) -> StepSession {
    struct UnusedPool;

    impl tidb_ddl_build::session_pool::DdlSessionPool for UnusedPool {
        fn system_session(&self) -> Box<dyn tidb_ddl_build::session_context::DdlSessionContext> {
            unreachable!("the test's step runs no statement")
        }

        fn restricted_sql_executor(&self) -> std::sync::Arc<dyn tidb_sqlexec::RestrictedSqlExecutor> {
            unreachable!("the test's step runs no statement")
        }
    }

    StepSession {
        keyspace: tikv_client::request::Keyspace::Disable,
        pool: std::sync::Arc::new(UnusedPool),
        buffer: Default::default(),
        sql: Default::default(),
        start_mode,
        step_ctx: Default::default(),
        schema_ver: std::sync::Arc::new(crate::SchemaVersionManager::new(std::sync::Arc::new(UnusedStore))),
        seq_allocator: Default::default(),
        check_owner: std::sync::Arc::new(|| Ok(())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    /// Go's `select` over an event, `<-w.ctx.Done()` and `<-time.After`: a
    /// step that waits ends at the event, soon after its worker stops, or
    /// after the interval.
    #[test]
    fn a_waiting_step_ends_when_its_worker_stops() {
        let stopped = std::sync::Arc::new(AtomicBool::new(false));
        let mut session = unused_step_session(crate::StartMode::Normal);
        session.check_owner = {
            let stopped = std::sync::Arc::clone(&stopped);
            std::sync::Arc::new(move || {
                if stopped.load(Ordering::SeqCst) { Err("DDL worker stopped".to_owned()) } else { Ok(()) }
            })
        };
        let pause = |left: Duration| {
            std::thread::sleep(left);
            None::<()>
        };
        assert!(matches!(session.wait(Duration::from_secs(10), |_| Some(1)), StepWait::Ready(1)));
        assert!(matches!(session.wait(Duration::from_millis(5), pause), StepWait::Timeout));
        stopped.store(true, Ordering::SeqCst);
        let started = Instant::now();
        assert!(matches!(session.wait(Duration::from_secs(30), pause), StepWait::Stopped(error) if error == "DDL worker stopped"));
        assert!(started.elapsed() < Duration::from_secs(10), "{:?}", started.elapsed());
    }
}
