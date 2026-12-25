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

//! Go `ddl.go`'s per-job context map (`ddlCtx.jobCtx.jobCtxMap`) and
//! `job_worker.go`'s `ReorgContext`: the analyze state a reorganizing job
//! keeps between steps, and the Top SQL attachment its workers label their
//! threads with.

use std::collections::HashMap;
use std::sync::{LazyLock, PoisonError};
use tidb_goruntime::chan as mpsc;
use tidb_goruntime::sync::Mutex;
use std::time::{Duration, Instant};

use tidb_cpuprofile::labels::LabelSet;
use tidb_model::ActionType;
use tidb_parser::Digest;

/// Go `ReorgContext`.
#[derive(Default)]
pub(crate) struct ReorgContext {
    /// Go `ddlJobCtx`: the labels the job's SQL attached.
    ddl_job_ctx: Option<LabelSet>,
    /// Go `cacheSQL`.
    cache_sql: String,
    /// Go `cacheNormalizedSQL`.
    cache_normalized_sql: String,
    /// Go `cacheDigest`.
    cache_digest: Option<Digest>,
    /// Go `tp`: the job's request source (`setDDLLabelForDiagnosis`).
    tp: String,
    /// Go `resourceGroupName`.
    resource_group_name: String,
    /// Go `cloudStorageURI`: the URI `loadCloudStorageURI` read for the job.
    pub(crate) cloud_storage_uri: String,
    /// Go `analyzeDone`: the running ANALYZE's report, an error or none.
    pub(crate) analyze_done: Option<mpsc::Receiver<Option<String>>>,
    /// Go `analyzeStartTime`.
    pub(crate) analyze_start_time: Option<Instant>,
    /// Go `analyzeCumulativeTimeout`.
    pub(crate) analyze_cumulative_timeout: Option<Duration>,
}

impl ReorgContext {
    /// Go `ReorgContext.attachTopProfilingInfo`: labels the calling thread
    /// with the job's SQL digest and registers its normalized SQL, keeping
    /// both for the job's next attach.
    fn attach_top_profiling_info(&mut self, job_query: &str) {
        if !tidb_topsql_state::top_profiling_enabled() || job_query.is_empty() {
            return;
        }
        if job_query != self.cache_sql || self.cache_digest.is_none() {
            let (normalized_sql, digest) = tidb_parser::normalize_digest(job_query);
            self.cache_normalized_sql = normalized_sql;
            self.cache_digest = Some(digest);
            self.cache_sql = job_query.to_owned();
            self.ddl_job_ctx = tidb_topsql::attach_and_register_sql_info(
                None,
                &self.cache_normalized_sql,
                self.cache_digest.as_ref(),
                false,
            );
        } else {
            tidb_topsql::attach_and_register_sql_info(
                self.ddl_job_ctx.clone(),
                &self.cache_normalized_sql,
                self.cache_digest.as_ref(),
                false,
            );
        }
    }
}

/// Go `DDLBackfillers`: the jobs whose requests carry a backfill source.
fn ddl_backfiller(job_type: ActionType) -> Option<&'static str> {
    match job_type {
        ActionType::ACTION_ADD_INDEX => Some("add_index"),
        ActionType::ACTION_MODIFY_COLUMN => Some("modify_column"),
        ActionType::ACTION_DROP_INDEX => Some("drop_index"),
        ActionType::ACTION_REORGANIZE_PARTITION => Some("reorganize_partition"),
        _ => None,
    }
}

/// Go `getDDLRequestSource`.
fn get_ddl_request_source(job_type: ActionType) -> String {
    match ddl_backfiller(job_type) {
        Some(tp) => format!("{}{tp}", tidb_kv::INTERNAL_TXN_BACKFILL_DDL_PREFIX),
        None => tidb_kv::INTERNAL_TXN_DDL.to_owned(),
    }
}

impl ReorgContext {
    /// Go `ReorgContext.setDDLLabelForDiagnosis`: the job's request source,
    /// fixed by its first step.
    fn set_ddl_label_for_diagnosis(&mut self, job_type: ActionType) {
        if self.tp.is_empty() {
            self.tp = get_ddl_request_source(job_type);
        }
    }

    /// Go `ReorgContext.getResourceGroupTaggerForTopSQL`: the tag the job's
    /// requests carry, its SQL digest, while Top SQL is on.
    fn get_resource_group_tagger_for_top_sql(
        &self,
        keyspace: std::sync::Arc<tidb_keyspace::KeyspaceContext>,
    ) -> Option<tidb_kv::StatementResourceGroupTagger> {
        if !tidb_topsql_state::top_sql_enabled() {
            return None;
        }
        let digest = self.cache_digest.as_ref()?.as_bytes().to_vec();
        Some(tidb_kv::StatementTaggers::shared(std::sync::Arc::new(tidb_kv::KeyspaceSqlDigestTagger {
            keyspace,
            sql_digest: digest,
        })))
    }
}

/// A job's key in the process. Job IDs are per keyspace, so on a node
/// serving several keyspaces two tenants' jobs share IDs (design §6.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct JobKey {
    /// The keyspace ID of the store the job's DDL runs on (`u32::MAX` for
    /// an API-V1 store).
    keyspace_id: u32,
    pub(crate) job_id: i64,
}

impl JobKey {
    pub(crate) const fn new(keyspace_id: u32, job_id: i64) -> Self {
        Self { keyspace_id, job_id }
    }
}

/// Go `ddlCtx.jobCtx.jobCtxMap`: Go's is the DDL's own; this process-wide
/// map is keyed by keyspace and job.
static JOB_CTX_MAP: LazyLock<Mutex<HashMap<JobKey, ReorgContext>>> = LazyLock::new(Mutex::default);

/// The job's context, created on first use as Go's setters do
/// (`NewReorgContext`).
pub(crate) fn with_job_ctx<T>(job: JobKey, f: impl FnOnce(&mut ReorgContext) -> T) -> T {
    let mut map = JOB_CTX_MAP.lock().unwrap_or_else(PoisonError::into_inner);
    f(map.entry(job).or_default())
}

/// Go `ddlCtx.attachTopProfilingInfo`.
pub(crate) fn attach_top_profiling_info(job: JobKey, job_query: &str) {
    with_job_ctx(job, |ctx| ctx.attach_top_profiling_info(job_query));
}

/// Go `checkIfTableReorgWorkCanSkip` / `checkIfTempIndexReorgWorkCanSkip`:
/// the emptiness check runs under a context of its own (`NewReorgContext`)
/// attached to the job's SQL.
pub(crate) fn attach_reorg_skip_check(job_query: &str) {
    ReorgContext::default().attach_top_profiling_info(job_query);
}

/// Go `ddlCtx.setDDLSourceForDiagnosis`, returning Go `ddlJobSourceType`:
/// the request source the job's step transaction carries.
pub(crate) fn set_ddl_source_for_diagnosis(job: JobKey, job_type: ActionType) -> String {
    with_job_ctx(job, |ctx| {
        ctx.set_ddl_label_for_diagnosis(job_type);
        ctx.tp.clone()
    })
}

/// Go's DDL scheduler context, `kv.WithInternalSourceType(ctx,
/// kv.InternalTxnDDL)`: the source of a DDL transaction that reads or
/// writes the job's metadata.
pub(crate) fn internal_ddl_source() -> tidb_kv::RequestSource {
    tidb_kv::RequestSource {
        internal: true,
        source_type: std::borrow::Cow::Borrowed(tidb_kv::INTERNAL_TXN_DDL),
        explicit_source_type: String::new(),
    }
}

/// Go `kv.WithInternalSourceAndTaskType(ctx, jobContext.ddlJobSourceType(),
/// kvutil.ExplicitTypeDDL)`: the source of the job's backfill reads and
/// writes (`BackfillData`, `GetRangeEndKey`, `getTableRange`).
pub(crate) fn backfill_request_source(job: JobKey) -> tidb_kv::RequestSource {
    tidb_kv::RequestSource {
        internal: true,
        // Go `ddlCtx.jobContext(jobID).ddlJobSourceType()`.
        source_type: JOB_CTX_MAP
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&job)
            .map(|ctx| ctx.tp.clone())
            .unwrap_or_default()
            .into(),
        explicit_source_type: tikv_client::util::EXPLICIT_TYPE_DDL.to_owned(),
    }
}

/// Go `ddlCtx.jobContext(jobID, reorgMeta).resourceGroupName`: the job's
/// context's group, which a context without one takes from the job's reorg
/// meta.
pub(crate) fn job_resource_group_name(job: JobKey, reorg_meta_group: Option<&str>) -> String {
    let mut map = JOB_CTX_MAP.lock().unwrap_or_else(PoisonError::into_inner);
    match map.get_mut(&job) {
        Some(ctx) => {
            if let (Some(group), true) = (reorg_meta_group, ctx.resource_group_name.is_empty()) {
                group.clone_into(&mut ctx.resource_group_name);
            }
            ctx.resource_group_name.clone()
        }
        None => reorg_meta_group.unwrap_or_default().to_owned(),
    }
}

/// Go `ddlCtx.getResourceGroupTaggerForTopSQL`: none for a job with no
/// context. The tag names `keyspace`, the keyspace of the DDL that runs the
/// job (Go `keyspace.GetKeyspaceNameBytesBySettings()`); `None` is the
/// process's configured keyspace.
pub(crate) fn get_resource_group_tagger_for_top_sql(
    job: JobKey,
    keyspace: Option<&std::sync::Arc<tidb_keyspace::KeyspaceContext>>,
) -> Option<tidb_kv::StatementResourceGroupTagger> {
    let keyspace = keyspace.map_or_else(
        || std::sync::Arc::new(tidb_keyspace::KeyspaceContext::unbound()),
        std::sync::Arc::clone,
    );
    JOB_CTX_MAP
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&job)
        .and_then(|ctx| ctx.get_resource_group_tagger_for_top_sql(keyspace))
}

/// Go `removeJobCtx`: the job is done with its context.
pub(crate) fn remove_job_ctx(job: JobKey) {
    JOB_CTX_MAP
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&job);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(job_id: i64) -> JobKey {
        JobKey::new(u32::MAX, job_id)
    }

    /// Design §6.4: two keyspaces' jobs with the same ID keep contexts of
    /// their own: one's request source, resource group and removal leave
    /// the other's alone.
    #[test]
    fn jobs_of_two_keyspaces_with_one_id_keep_their_own_contexts() {
        let (a, b) = (JobKey::new(1, 9_200), JobKey::new(101, 9_200));
        assert_eq!(set_ddl_source_for_diagnosis(a, ActionType::ACTION_ADD_INDEX), "ddl_add_index");
        assert_eq!(set_ddl_source_for_diagnosis(b, ActionType::ACTION_REORGANIZE_PARTITION), "ddl_reorganize_partition");
        assert_eq!(job_resource_group_name(a, Some("rg_a")), "rg_a");
        assert_eq!(job_resource_group_name(b, Some("rg_b")), "rg_b");
        assert_eq!(backfill_request_source(a).source_type, "ddl_add_index");
        assert_eq!(backfill_request_source(b).source_type, "ddl_reorganize_partition");
        remove_job_ctx(a);
        assert_eq!(backfill_request_source(a).source_type, "");
        assert_eq!(backfill_request_source(b).source_type, "ddl_reorganize_partition");
        assert_eq!(job_resource_group_name(b, None), "rg_b");
        remove_job_ctx(b);
    }

    /// Go `getDDLRequestSource` / `setDDLLabelForDiagnosis`: a backfilling
    /// job's requests carry `ddl_<backfiller>`, any other `ddl`, and the
    /// first step fixes it.
    #[test]
    fn a_jobs_request_source_names_its_backfill() {
        assert_eq!(set_ddl_source_for_diagnosis(key(9_100), ActionType::ACTION_ADD_INDEX), "ddl_add_index");
        assert_eq!(set_ddl_source_for_diagnosis(key(9_100), ActionType::ACTION_CREATE_TABLE), "ddl_add_index");
        assert_eq!(
            set_ddl_source_for_diagnosis(key(9_101), ActionType::ACTION_REORGANIZE_PARTITION),
            "ddl_reorganize_partition"
        );
        assert_eq!(set_ddl_source_for_diagnosis(key(9_102), ActionType::ACTION_CREATE_TABLE), "ddl");
        // Go `WithInternalSourceAndTaskType(ctx, ddlJobSourceType(),
        // ExplicitTypeDDL)` for the job's backfill.
        assert_eq!(
            backfill_request_source(key(9_100)),
            tidb_kv::RequestSource {
                internal: true,
                source_type: std::borrow::Cow::Borrowed("ddl_add_index"),
                explicit_source_type: "ddl".to_owned(),
            }
        );
        // Go `jobContext(jobID, reorgMeta)`: a context without a group takes
        // the reorg meta's, and keeps it.
        assert_eq!(job_resource_group_name(key(9_100), Some("rg1")), "rg1");
        assert_eq!(job_resource_group_name(key(9_100), Some("rg2")), "rg1");
        assert_eq!(job_resource_group_name(key(9_103), Some("rg3")), "rg3");
        assert_eq!(job_resource_group_name(key(9_103), None), "");
        for job_id in [9_100, 9_101, 9_102] {
            remove_job_ctx(key(job_id));
        }
    }

    fn labelled_digest() -> Option<String> {
        tidb_cpuprofile::labels::goroutine_labels()
            .and_then(|labels| labels.values().find(|value| value.len() == 64).cloned())
    }

    /// Go `attachTopProfilingInfo` labels the calling thread with the job's
    /// SQL digest only while Top SQL profiles, recomputing it when the job's
    /// query changes and reusing the cached one otherwise.
    #[test]
    fn attach_labels_the_thread_with_the_jobs_sql_digest() {
        let job_id = key(9_001);
        std::thread::spawn(move || {
            tidb_topsql_state::disable_top_sql();
            attach_top_profiling_info(job_id, "ALTER TABLE t ADD INDEX i (a)");
            assert_eq!(labelled_digest(), None);

            tidb_topsql_state::enable_top_sql();
            assert!(get_resource_group_tagger_for_top_sql(job_id, None).is_none(), "no digest yet");
            attach_top_profiling_info(job_id, "ALTER TABLE t ADD INDEX i (a)");
            let (_, add_index) = tidb_parser::normalize_digest("ALTER TABLE t ADD INDEX i (a)");
            assert_eq!(labelled_digest().as_deref(), Some(add_index.as_str()));
            assert!(get_resource_group_tagger_for_top_sql(job_id, None).is_some());
            // Go `getResourceGroupTaggerForTopSQL`: no tagger while Top SQL
            // is off, though the digest is cached.
            tidb_topsql_state::disable_top_sql();
            assert!(get_resource_group_tagger_for_top_sql(job_id, None).is_none());
            tidb_topsql_state::enable_top_sql();

            // Another thread of the same job reuses the cached digest.
            std::thread::spawn(move || {
                attach_top_profiling_info(job_id, "ALTER TABLE t ADD INDEX i (a)");
                assert_eq!(labelled_digest().as_deref(), Some(add_index.as_str()));
            })
            .join()
            .unwrap();

            attach_top_profiling_info(job_id, "ALTER TABLE t ADD INDEX j (b)");
            let (_, other) = tidb_parser::normalize_digest("ALTER TABLE t ADD INDEX j (b)");
            assert_eq!(labelled_digest().as_deref(), Some(other.as_str()));

            // The reorg skip check's own context attaches the same way and
            // leaves the job's cached digest alone.
            attach_reorg_skip_check("ALTER TABLE t ADD INDEX k (c)");
            let (_, skip) = tidb_parser::normalize_digest("ALTER TABLE t ADD INDEX k (c)");
            assert_eq!(labelled_digest().as_deref(), Some(skip.as_str()));
            attach_top_profiling_info(job_id, "ALTER TABLE t ADD INDEX j (b)");
            assert_eq!(labelled_digest().as_deref(), Some(other.as_str()));
            tidb_topsql_state::disable_top_sql();
            remove_job_ctx(job_id);
        })
        .join()
        .unwrap();
    }
}

/// Go `schemaVersionManager` (`ddl.go`): the info schema cache loads only
/// the differences between its version and the current one, so a version's
/// increment and its diff must land as one change. One job at a time holds
/// the lock from generating its version (in a transaction of its own) until
/// its step commits; a multi-schema change generating several versions in
/// one step takes it once.
pub struct SchemaVersionManager {
    /// Go `schemaVersionMu`: `Some(lock start)` while a job holds it.
    schema_version_mu: Mutex<Option<Instant>>,
    unlocked: tidb_goruntime::sync::Condvar,
    /// Go `lockOwner`: the job ID holding the lock.
    lock_owner: std::sync::atomic::AtomicI64,
    store: std::sync::Arc<dyn tidb_meta::MetaStore>,
}

impl SchemaVersionManager {
    /// Go `newSchemaVersionManager`.
    pub fn new(store: std::sync::Arc<dyn tidb_meta::MetaStore>) -> Self {
        Self {
            schema_version_mu: Mutex::new(None),
            unlocked: tidb_goruntime::sync::Condvar::new(),
            lock_owner: std::sync::atomic::AtomicI64::new(0),
            store,
        }
    }

    /// Go `setSchemaVersion`: the next schema version, generated under the
    /// lock in a transaction of its own.
    pub fn set_schema_version(&self, job_id: i64) -> Result<i64, String> {
        self.lock_schema_version(job_id);
        let start = Instant::now();
        let mut schema_version = 0;
        let result = self.store.run_in_new_txn(
            &tidb_gocontext::Context::background(),
            tidb_kv::INTERNAL_TXN_DDL,
            true,
            &mut |txn| {
                schema_version = tidb_meta::transaction::Mutator::new(txn).gen_schema_version()?;
                Ok(())
            },
        );
        tidb_metrics::ddl::DDL_WORKER_OPERATION_DURATION
            .with_label_values(&["incr_schema_ver", "*", "*"])
            .observe(start.elapsed().as_secs_f64());
        result.map(|()| schema_version)
    }

    /// Go `lockSchemaVersion`: a job that already holds the lock (a
    /// multi-schema change updating the version several times) does not
    /// take it again.
    pub fn lock_schema_version(&self, job_id: i64) {
        use std::sync::atomic::Ordering;
        if self.lock_owner.load(Ordering::SeqCst) == job_id {
            return;
        }
        let start = Instant::now();
        let mut held = self.schema_version_mu.lock().unwrap_or_else(PoisonError::into_inner);
        while held.is_some() {
            held = self.unlocked.wait(held).unwrap_or_else(PoisonError::into_inner);
        }
        tidb_metrics::ddl::DDL_WORKER_OPERATION_DURATION
            .with_label_values(&["lock_schema_ver", "*", "*"])
            .observe(start.elapsed().as_secs_f64());
        *held = Some(Instant::now());
        self.lock_owner.store(job_id, Ordering::SeqCst);
    }

    /// Go `unlockSchemaVersion`: releases the lock `job_id` holds, if any.
    pub fn unlock_schema_version(&self, job_id: i64) {
        use std::sync::atomic::Ordering;
        if self.lock_owner.load(Ordering::SeqCst) != job_id {
            return;
        }
        self.lock_owner.store(0, Ordering::SeqCst);
        let mut held = self.schema_version_mu.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(lock_start) = held.take() {
            tidb_metrics::ddl::DDL_WORKER_OPERATION_DURATION
                .with_label_values(&["lock_ver_duration", "*", "*"])
                .observe(lock_start.elapsed().as_secs_f64());
        }
        drop(held);
        self.unlocked.notify_one();
    }
}

impl std::fmt::Debug for SchemaVersionManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SchemaVersionManager")
    }
}

#[cfg(test)]
mod schema_version_manager_tests {
    use super::SchemaVersionManager;
    use std::sync::atomic::{AtomicI64, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    /// A store whose every transaction sees one counter (Go's
    /// `GenSchemaVersion` in `kv.RunInNewTxn`).
    struct CounterStore(AtomicI64);

    impl tidb_meta::MetaStore for CounterStore {
        fn run_in_new_txn(
            &self,
            _: &tidb_gocontext::Context,
            _: &str,
            _: bool,
            _: &mut dyn FnMut(&mut dyn tidb_meta::transaction::MetaTransaction) -> Result<(), tidb_meta::MetaError>,
        ) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    /// Go `lockSchemaVersion` / `unlockSchemaVersion`: a second job waits
    /// until the first unlocks; the holder takes it again freely (a
    /// multi-schema change), and an unlock by a non-holder does nothing.
    #[test]
    fn one_job_holds_the_schema_version_until_it_unlocks() {
        let manager = Arc::new(SchemaVersionManager::new(Arc::new(CounterStore(AtomicI64::new(0)))));
        manager.lock_schema_version(1);
        manager.lock_schema_version(1);
        let (tx, rx) = tidb_goruntime::chan::unbounded();
        let waiter = std::thread::spawn({
            let manager = Arc::clone(&manager);
            move || {
                manager.lock_schema_version(2);
                tx.send(()).unwrap();
                manager.unlock_schema_version(2);
            }
        });
        assert!(rx.recv_timeout(Duration::from_millis(200)).is_err(), "job 2 must wait for job 1");
        manager.unlock_schema_version(2);
        assert!(rx.recv_timeout(Duration::from_millis(200)).is_err(), "only the holder unlocks");
        manager.unlock_schema_version(1);
        rx.recv_timeout(Duration::from_secs(10)).expect("job 2 takes the lock after job 1");
        waiter.join().unwrap();
    }
}
