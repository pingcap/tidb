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

//! Go `pkg/ddl/affinity_reconcile.go`: the DDL owner's background loop that
//! makes PD's affinity groups agree with the schema. It deletes the groups
//! of no table and creates the ones PD lost.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use tidb_ddl_build::session_pool::{execute, session_error, DdlSessionPool};
use tidb_ddl_label::LabelCodec;
use tidb_ddl_logutil::ddl_logger;
use tidb_ddl_session::DdlSession;
use tidb_domain_affinity::{AffinityGroups, PdHttpError};
use tidb_gocontext::{Context, GoContext as _};
use tidb_goruntime::chan::{bounded, Receiver, Sender};
use tidb_goruntime::sync::{Mutex, MutexGuard};
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_infoschema_issyncer::catalog_watch::InfoCache;
use tidb_kv::kv_storage::Storage;
use tidb_log::{Field, Value};
use tidb_model::ActionType;

use crate::ddl_affinity::{affinity_group_id_prefix, build_affinity_group_definitions, parse_affinity_group_id};
use crate::worker::zap_error;

const AFFINITY_RECONCILE_INTERVAL: Duration = Duration::from_secs(5 * 60);
const AFFINITY_RECONCILE_TIMEOUT: Duration = Duration::from_secs(30);
const AFFINITY_RECONCILE_BATCH_SIZE: usize = 100;
const LOAD_ALL_GC_DELETE_RANGE_QUERY: &str = "SELECT HIGH_PRIORITY start_key, end_key FROM mysql.gc_delete_range";

/// Go `parsedPDGroup`.
struct ParsedPdGroup {
    table_id: i64,
    /// The partition of a partition's group.
    partition_id: Option<i64>,
    range_count: i64,
}

/// Go `expectedGroupOwner`.
#[derive(Clone, Copy)]
struct ExpectedGroupOwner {
    schema_id: i64,
    table_id: i64,
}

/// Go `inFlightAffinityProtection`.
#[derive(Default)]
struct InFlightAffinityProtection {
    skip_round: bool,
    skip_deletion: bool,
    active_table_ids: HashSet<i64>,
    mutating_schema_ids: HashSet<i64>,
}

impl InFlightAffinityProtection {
    /// Go `isOwnerMutating`.
    fn is_owner_mutating(&self, owner: ExpectedGroupOwner) -> bool {
        self.active_table_ids.contains(&owner.table_id)
            || (owner.schema_id > 0 && self.mutating_schema_ids.contains(&owner.schema_id))
    }
}

/// Go `reconcileSnapshot` of a synchronized schema.
struct ReconcileSnapshot {
    schema_version: i64,
    in_flight: InFlightAffinityProtection,
    expected_groups: AffinityGroups,
    expected_owners: BTreeMap<String, ExpectedGroupOwner>,
    pending_gc: HashSet<i64>,
}

/// What Go `loadReconcileSnapshot` found.
enum LoadedSnapshot {
    /// Go `inFlight.skipRound`.
    SkipRound,
    /// Go `!schemaSynced`.
    SchemaNotSynced,
    Ready(ReconcileSnapshot),
}

/// Go `isGroupProtectedFromDeletion`.
fn is_group_protected_from_deletion(
    id: &str,
    group: &ParsedPdGroup,
    expected: &AffinityGroups,
    in_flight: &InFlightAffinityProtection,
    pending_gc: &HashSet<i64>,
) -> bool {
    expected.contains_key(id)
        || in_flight.active_table_ids.contains(&group.table_id)
        || pending_gc.contains(&group.table_id)
        || group.partition_id.is_some_and(|partition_id| pending_gc.contains(&partition_id))
}

/// Go `hasAffinityTables`.
fn has_affinity_tables(is: &SessionExtendedInfoSchema) -> bool {
    !is.list_tables_with_special_attribute(|table| table.affinity.is_some()).is_empty()
}

fn group_ids_field(ids: &[String]) -> Field {
    Field::new("groupIDs", Value::Array(ids.iter().cloned().map(Value::Str).collect()))
}

/// The round that holds the gate; dropping it is Go `releaseRoundGate`.
struct RoundGuard<'a>(&'a Receiver<()>);

impl Drop for RoundGuard<'_> {
    fn drop(&mut self) {
        let _ = self.0.try_recv();
    }
}

/// Go `affinityReconciler` periodically reconciles PD affinity groups against
/// TiDB schema metadata on the DDL owner.
#[derive(Clone)]
pub struct AffinityReconciler {
    store: Arc<dyn Storage>,
    /// Go `store.GetCodec()`.
    codec: Arc<dyn LabelCodec + Send + Sync>,
    info_cache: Option<Arc<InfoCache>>,
    is_owner: Arc<dyn Fn() -> bool + Send + Sync>,
    min_job_id: Arc<dyn Fn() -> i64 + Send + Sync>,
    interval: Duration,
    round_gate: (Sender<()>, Receiver<()>),
    /// Go `bgMu` and `bgDisabled`.
    bg_disabled: Arc<Mutex<bool>>,
}

impl AffinityReconciler {
    /// Go `newAffinityReconciler`.
    pub(crate) fn new(
        store: Arc<dyn Storage>,
        codec: Arc<dyn LabelCodec + Send + Sync>,
        info_cache: Option<Arc<InfoCache>>,
        is_owner: Arc<dyn Fn() -> bool + Send + Sync>,
        min_job_id: Arc<dyn Fn() -> i64 + Send + Sync>,
    ) -> Self {
        Self {
            store,
            codec,
            info_cache,
            is_owner,
            min_job_id,
            interval: AFFINITY_RECONCILE_INTERVAL,
            round_gate: bounded(1),
            bg_disabled: Arc::default(),
        }
    }

    /// Go `acquireRoundGate`.
    fn acquire_round_gate(&self, ctx: &Context) -> Result<RoundGuard<'_>, String> {
        ctx.check().map_err(|error| error.to_string())?;
        tidb_goruntime::select! {
            send(self.round_gate.0, ()) -> _ => Ok(RoundGuard(&self.round_gate.1)),
            recv(ctx.done()) -> _ => Err(ctx.err().map(|error| error.to_string()).unwrap_or_default()),
        }
    }

    /// Go `waitIdle` waits until any in-flight reconciliation round on this
    /// DDL owner has finished its PD mutations, without holding the gate
    /// during the caller's execution.
    ///
    /// # Errors
    ///
    /// The context's end.
    pub fn wait_idle(&self, ctx: &Context) -> Result<(), String> {
        self.acquire_round_gate(ctx).map(drop)
    }

    fn bg_disabled(&self) -> MutexGuard<'_, bool> {
        self.bg_disabled.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Go `run`.
    pub(crate) fn run(&self, ctx: &Context, session_pool: &dyn DdlSessionPool) {
        loop {
            if ctx.sleep(self.interval) {
                return;
            }
            self.run_background_tick(ctx, session_pool);
        }
    }

    /// Go `runBackgroundTick`.
    fn run_background_tick(&self, ctx: &Context, session_pool: &dyn DdlSessionPool) {
        let disabled = self.bg_disabled();
        if !*disabled {
            self.run_one_tick(ctx, session_pool);
        }
    }

    /// Go `runOneTick`.
    fn run_one_tick(&self, ctx: &Context, session_pool: &dyn DdlSessionPool) {
        let tick = std::panic::AssertUnwindSafe(|| {
            if !(self.is_owner)() || ctx.err().is_some() {
                return;
            }
            let Some(pool) = session_pool.sess_pool() else {
                ddl_logger().warn("session pool is unavailable for affinity reconcile", &[]);
                return;
            };
            let session = match tidb_ddl_session::PooledSession::get(pool) {
                Ok(session) => session,
                Err(error) => {
                    if ctx.err().is_none() {
                        ddl_logger().warn("get session for affinity reconcile failed", &[zap_error(error)]);
                    }
                    return;
                }
            };
            let (round_ctx, cancel) = Context::with_timeout(ctx, AFFINITY_RECONCILE_TIMEOUT);
            let reconciled = self.reconcile_once(&round_ctx, &session.session());
            cancel.cancel();
            if let (Err(error), None) = (reconciled, ctx.err()) {
                ddl_logger().warn("affinity reconcile failed", &[zap_error(error)]);
            }
        });
        if let Err(panic) = std::panic::catch_unwind(tick) {
            tidb_util::misc::recover("ddl", "affinityReconciler.runOneTick", panic);
        }
    }

    /// Go `reconcileOnce` runs one stateless reconciliation pass. It holds the
    /// round gate for the whole round, so same-owner FLASHBACK CLUSTER and
    /// ALTER TABLE ... AFFINITY jobs can wait for in-flight PD mutations. It
    /// reads the PD groups first (T1), then the in-flight DDL jobs, the
    /// schema and the pending `gc_delete_range` at a single start timestamp
    /// S > T1, so that neither forward (CREATE, DROP, GC) nor backward
    /// (RECOVER, FLASHBACK) transitions can tear across sources. Orphans are
    /// deleted before the repair, which releases stale key ranges before PD
    /// checks a new group for overlaps. Before each PD write batch it checks
    /// that the local schema version is still the one of S, and otherwise
    /// leaves the remaining writes to the next round.
    ///
    /// # Errors
    ///
    /// The failed read, the failed PD requests, or the context's end.
    pub fn reconcile_once(&self, ctx: &Context, se: &DdlSession) -> Result<(), String> {
        if !(self.is_owner)() || ctx.err().is_some() {
            return Ok(());
        }
        let _round = self.acquire_round_gate(ctx)?;
        if !(self.is_owner)() {
            return Ok(());
        }

        let codec = &*self.codec;
        // Classic TiDB using an API V2 keyspace writes unprefixed _tidb_t_* group IDs
        // that are indistinguishable from other Classic keyspaces sharing PD.
        // Mixing an un-keyspaced Classic TiDB with Classic API V2 keyspace tenants on
        // the same PD is an unsupported topology.
        if codec.has_keyspace_meta() && !tidb_ddl_label::use_keyspace_aware_rules(codec) {
            ddl_logger().info("skip affinity reconcile on Classic TiDB with API V2 keyspace", &[]);
            return Ok(());
        }

        // T1: Read all affinity groups from PD in this TiDB instance's namespace.
        let all_pd_groups = match tidb_domain_affinity::get_existing_groups_by_prefix(&affinity_group_id_prefix(codec)) {
            Ok(groups) => groups,
            Err(error @ PdHttpError::ApiNotSupported(_)) => {
                ddl_logger().debug(
                    "skip affinity reconcile because PD does not support affinity API",
                    &[zap_error(error)],
                );
                return Ok(());
            }
            Err(error) => return Err(error.to_string()),
        };
        let pd_groups: HashMap<String, ParsedPdGroup> = all_pd_groups
            .into_iter()
            .filter_map(|(id, state)| {
                let (table_id, partition_id, is_partition) = parse_affinity_group_id(codec, &id)?;
                let partition_id = is_partition.then_some(partition_id);
                Some((id, ParsedPdGroup { table_id, partition_id, range_count: state.range_count }))
            })
            .collect();
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileReadPD", &mut ());

        if pd_groups.is_empty()
            && self.info_cache.as_ref().is_some_and(|info_cache| !has_affinity_tables(&info_cache.get_latest()))
        {
            return Ok(());
        }

        let snap = match self.load_reconcile_snapshot(ctx, se, &pd_groups)? {
            LoadedSnapshot::Ready(snap) => snap,
            LoadedSnapshot::SkipRound => {
                ddl_logger().info("skip affinity reconcile round due to in-flight cluster flashback", &[]);
                return Ok(());
            }
            LoadedSnapshot::SchemaNotSynced => {
                ddl_logger().debug(
                    "skip affinity reconcile round because InfoCache has not synced snapshot schema version",
                    &[],
                );
                return Ok(());
            }
        };

        let mut errors = Vec::new();
        if !pd_groups.is_empty() {
            if snap.in_flight.skip_deletion {
                ddl_logger()
                    .info("skip affinity orphan deletion due to in-flight schema-level or batch-create DDL", &[]);
            } else {
                let orphans: Vec<String> = pd_groups
                    .iter()
                    .filter(|(id, group)| {
                        !is_group_protected_from_deletion(
                            id,
                            group,
                            &snap.expected_groups,
                            &snap.in_flight,
                            &snap.pending_gc,
                        )
                    })
                    .map(|(id, _)| id.clone())
                    .collect();
                if !orphans.is_empty() {
                    errors.extend(self.delete_orphan_groups(ctx, orphans, snap.schema_version).err());
                }
            }
        }

        match self.check_write_preconditions(ctx, snap.schema_version, "repair") {
            Ok(true) => {
                let missing =
                    collect_missing_groups(&snap.expected_groups, &snap.expected_owners, &pd_groups, &snap.in_flight);
                if !missing.is_empty() {
                    errors.extend(self.repair_missing_groups(ctx, &missing, snap.schema_version).err());
                }
            }
            Ok(false) => {}
            Err(error) => errors.push(error),
        }
        tidb_util::misc::join_errors(errors).map_or(Ok(()), Err)
    }

    /// Go `resolveSnapshotInfoSchema`: the cached schema of the version at
    /// `start_ts`, `None` while the cache has not synchronized it.
    fn resolve_snapshot_info_schema(
        &self,
        ctx: &Context,
        start_ts: u64,
        info_cache: &InfoCache,
    ) -> Result<Option<Arc<SessionExtendedInfoSchema>>, String> {
        let reader = tidb_meta::transaction::new_reader(self.store.get_snapshot(start_ts));
        let cached = |version: i64| {
            info_cache.get_by_version(version).filter(|is| is.schema_meta_version() == version)
        };
        let has_diff =
            |version: i64| reader.schema_diff(version).map(|diff| diff.is_some()).map_err(|error| error.to_string());
        let mut version = reader.get_schema_version().map_err(|error| error.to_string())?;
        if version <= 0 || has_diff(version)? {
            return Ok(cached(version));
        }
        // The diff of the current schema version is not committed at the start
        // timestamp. Earlier versions have deterministic diffs; walk past the
        // consecutive empty versions left by failed or cancelled DDLs until an
        // exact cached version or a non-empty diff.
        loop {
            version -= 1;
            ctx.check().map_err(|error| error.to_string())?;
            let is = cached(version);
            if is.is_some() || version == 0 || has_diff(version)? {
                return Ok(is);
            }
        }
    }

    /// Go `loadReconcileSnapshot`.
    fn load_reconcile_snapshot(
        &self,
        ctx: &Context,
        se: &DdlSession,
        pd_groups: &HashMap<String, ParsedPdGroup>,
    ) -> Result<LoadedSnapshot, String> {
        let Some(info_cache) = &self.info_cache else {
            return Err("infoCache is nil during affinity reconcile".to_owned());
        };
        // Sample minJobID before establishing the snapshot StartTS so any job with
        // ID < minJobID is guaranteed to have committed before StartTS.
        let min_job_id = (self.min_job_id)();
        se.begin(&tidb_sqlexec::BackgroundContext).map_err(|error| session_error(error).to_string())?;
        let _rollback = RollbackOnDrop(se);
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileBeginTxn", &mut ());

        let txn = se.txn().map_err(|error| session_error(error).to_string())?;
        let start_ts = txn.ok_or("affinity reconcile has no transaction")?.start_ts();

        let mut in_flight = load_in_flight_affinity_protection(se, min_job_id)?;
        if in_flight.skip_round {
            return Ok(LoadedSnapshot::SkipRound);
        }
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterAffinityReconcileReadDDLJobs", &mut ());

        let Some(is) = self.resolve_snapshot_info_schema(ctx, start_ts, info_cache)? else {
            return Ok(LoadedSnapshot::SchemaNotSynced);
        };

        let mut expected_groups = AffinityGroups::new();
        let mut expected_owners = BTreeMap::new();
        for (db_name, tables) in is.list_tables_with_special_attribute(|table| table.affinity.is_some()) {
            let schema_id = is.schema_by_name(db_name.original()).map_or(0, |db| db.read().id);
            for table in tables {
                let table = table.read();
                match build_affinity_group_definitions(&*self.codec, &table, None) {
                    Ok(groups) => {
                        for (group_id, ranges) in groups {
                            expected_owners
                                .insert(group_id.clone(), ExpectedGroupOwner { schema_id, table_id: table.id });
                            expected_groups.insert(group_id, ranges);
                        }
                    }
                    Err(error) => {
                        ddl_logger().warn(
                            "failed to build expected affinity groups during reconcile; protecting table ID",
                            &[zap_error(error), Field::int("tableID", table.id)],
                        );
                        in_flight.active_table_ids.insert(table.id);
                    }
                }
            }
        }

        // Go `hasUnmatchedPDGroups`.
        let no_gc = HashSet::new();
        let has_unmatched_pd_groups = || {
            pd_groups
                .iter()
                .any(|(id, group)| !is_group_protected_from_deletion(id, group, &expected_groups, &in_flight, &no_gc))
        };
        let pending_gc = if !in_flight.skip_deletion && has_unmatched_pd_groups() {
            load_pending_gc_physical_ids(se)?
        } else {
            HashSet::new()
        };

        Ok(LoadedSnapshot::Ready(ReconcileSnapshot {
            schema_version: is.schema_meta_version(),
            in_flight,
            expected_groups,
            expected_owners,
            pending_gc,
        }))
    }

    /// Go `checkWritePreconditions`: whether the round may go on writing to
    /// PD. Go's `stop` is the opposite.
    fn check_write_preconditions(&self, ctx: &Context, snapshot_schema_version: i64, phase: &str) -> Result<bool, String> {
        if !(self.is_owner)() {
            ddl_logger().info(&format!("abort affinity reconcile {phase} because DDL ownership was lost"), &[]);
            return Ok(false);
        }
        ctx.check().map_err(|error| error.to_string())?;
        // Go `schemaVersionChanged`.
        if self
            .info_cache
            .as_ref()
            .is_some_and(|info_cache| info_cache.get_latest().schema_meta_version() != snapshot_schema_version)
        {
            ddl_logger().info(
                &format!("defer affinity reconcile {phase} because schema version changed since snapshot"),
                &[Field::int("snapshotSchemaVersion", snapshot_schema_version)],
            );
            return Ok(false);
        }
        Ok(true)
    }

    /// Go `repairMissingGroups`.
    fn repair_missing_groups(
        &self,
        ctx: &Context,
        missing: &AffinityGroups,
        snapshot_schema_version: i64,
    ) -> Result<(), String> {
        let ids: Vec<String> = missing.keys().cloned().collect();
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileRepair", &mut ());
        let mut errors = Vec::new();
        let mut failed_chunks = Vec::new();

        // Pass 1: attempt every chunk once so healthy chunks converge before any
        // per-group fallback spends round budget on conflicting chunks.
        for chunk_ids in ids.chunks(AFFINITY_RECONCILE_BATCH_SIZE) {
            match self.check_write_preconditions(ctx, snapshot_schema_version, "repair") {
                Ok(true) => {}
                Ok(false) => return tidb_util::misc::join_errors(errors).map_or(Ok(()), Err),
                Err(error) => {
                    errors.push(error);
                    return tidb_util::misc::join_errors(errors).map_or(Ok(()), Err);
                }
            }
            let Err(error) = create_affinity_group_batch(chunk_ids, missing) else {
                continue;
            };
            // HTTP 400 (such as an overlapping key range with an existing PD group)
            // rejects the entire batch atomically. Defer to pass 2 so one conflicting
            // group cannot block healthy chunks or healthy peers in the same chunk.
            // `create_groups_if_not_exists` sets skip_exist_check, so an existing group
            // is not a 409. 408, 429, and other 4xx statuses stay with this batch and
            // are retried on the next round.
            if chunk_ids.len() > 1
                && ctx.err().is_none()
                && (self.is_owner)()
                && is_non_retryable_pd_create_error(&error)
            {
                failed_chunks.push(chunk_ids);
                continue;
            }
            errors.push(warn_create_failed(chunk_ids, &error));
        }

        // Pass 2: retry HTTP 400 chunks one group at a time. Each chunk is bounded
        // by the batch size and the round timeout, so every healthy group in a
        // conflicting chunk converges in the same round without cross-round state.
        for chunk_ids in failed_chunks {
            let mut failed_ids = Vec::new();
            let mut first_err = None;
            let mut stopped = None;
            for id in chunk_ids {
                match self.check_write_preconditions(ctx, snapshot_schema_version, "repair") {
                    Ok(true) => {}
                    checked => {
                        stopped = Some(checked.err());
                        break;
                    }
                }
                if let Err(error) = create_affinity_group_batch(std::slice::from_ref(id), missing) {
                    failed_ids.push(id.clone());
                    first_err.get_or_insert(error);
                    if let Some(error) = ctx.err() {
                        stopped = Some(Some(error.to_string()));
                        break;
                    }
                }
            }
            errors.extend(first_err.map(|error| warn_create_failed(&failed_ids, &error)));
            if let Some(stop_error) = stopped {
                errors.extend(stop_error);
                break;
            }
        }
        tidb_util::misc::join_errors(errors).map_or(Ok(()), Err)
    }

    /// Go `deleteOrphanGroups`.
    fn delete_orphan_groups(
        &self,
        ctx: &Context,
        mut orphans: Vec<String>,
        snapshot_schema_version: i64,
    ) -> Result<(), String> {
        orphans.sort();
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/beforeAffinityReconcileDelete", &mut ());
        let mut errors = Vec::new();
        for chunk in orphans.chunks(AFFINITY_RECONCILE_BATCH_SIZE) {
            match self.check_write_preconditions(ctx, snapshot_schema_version, "delete") {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    errors.push(error);
                    break;
                }
            }
            ddl_logger().info("reconcile deleting orphan affinity groups from PD", &[group_ids_field(chunk)]);
            if let Err(error) = tidb_domain_affinity::delete_groups(chunk) {
                ddl_logger().warn(
                    "reconcile failed to delete orphan affinity groups from PD",
                    &[group_ids_field(chunk), zap_error(&error)],
                );
                errors.push(error.to_string());
            }
        }
        tidb_util::misc::join_errors(errors).map_or(Ok(()), Err)
    }
}

/// What Go's tests change about a reconciler.
impl AffinityReconciler {
    /// Go `DisableAffinityReconcileBackgroundForTest` stops background timer
    /// ticks, waiting for any in-flight tick to finish.
    #[doc(hidden)]
    pub fn disable_background_for_test(&self) {
        *self.bg_disabled() = true;
    }

    /// Go `ConfigureAffinityReconcilerForTest`: this reconciler, sharing its
    /// round gate, with another codec, ownership or minimum job ID.
    #[doc(hidden)]
    #[must_use]
    pub fn configured_for_test(
        &self,
        codec: Option<Arc<dyn LabelCodec + Send + Sync>>,
        is_owner: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
        min_job_id: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
    ) -> Self {
        let mut reconciler = self.clone();
        reconciler.codec = codec.unwrap_or(reconciler.codec);
        reconciler.is_owner = is_owner.unwrap_or(reconciler.is_owner);
        reconciler.min_job_id = min_job_id.unwrap_or(reconciler.min_job_id);
        reconciler
    }

    /// Go's `run` of a reconciler with this `interval`, whether or not this
    /// one's background rounds are disabled.
    #[doc(hidden)]
    pub fn run_for_test(&self, ctx: &Context, session_pool: &dyn DdlSessionPool, interval: Duration) {
        Self { interval, bg_disabled: Arc::default(), ..self.clone() }.run(ctx, session_pool);
    }

    /// Go `RepairMissingAffinityGroupsForTest`: a repair of no schema.
    ///
    /// # Errors
    ///
    /// The failed creations.
    #[doc(hidden)]
    pub fn repair_missing_groups_for_test(&self, missing: &AffinityGroups) -> Result<(), String> {
        let mut reconciler = self.configured_for_test(None, Some(Arc::new(|| true)), None);
        reconciler.info_cache = None;
        reconciler.repair_missing_groups(&Context::background(), missing, 0)
    }
}

/// Go `defer se.Rollback()`.
struct RollbackOnDrop<'a>(&'a DdlSession);

impl Drop for RollbackOnDrop<'_> {
    fn drop(&mut self) {
        self.0.rollback();
    }
}

/// Go `collectMissingGroups`.
fn collect_missing_groups(
    expected_groups: &AffinityGroups,
    expected_owners: &BTreeMap<String, ExpectedGroupOwner>,
    pd_groups: &HashMap<String, ParsedPdGroup>,
    in_flight: &InFlightAffinityProtection,
) -> AffinityGroups {
    let mut missing = AffinityGroups::new();
    for (group_id, ranges) in expected_groups {
        let owner = expected_owners[group_id];
        if let Some(group) = pd_groups.get(group_id) {
            if group.range_count <= 0 {
                ddl_logger().warn(
                    "existing affinity group in PD has no key ranges",
                    &[Field::string("groupID", group_id), Field::int("tableID", owner.table_id)],
                );
            }
        } else if !in_flight.is_owner_mutating(owner) {
            missing.insert(group_id.clone(), ranges.clone());
        }
    }
    missing
}

/// The warning of groups PD did not create; the error's text is the answer.
fn warn_create_failed(ids: &[String], error: &PdHttpError) -> String {
    ddl_logger().warn(
        "reconcile failed to create missing affinity groups in PD",
        &[group_ids_field(ids), zap_error(error)],
    );
    error.to_string()
}

/// Go `createAffinityGroupBatch`.
fn create_affinity_group_batch(chunk_ids: &[String], missing: &AffinityGroups) -> Result<(), PdHttpError> {
    let batch: AffinityGroups = chunk_ids.iter().map(|id| (id.clone(), missing[id].clone())).collect();
    ddl_logger().info(
        "reconcile creating missing affinity groups in PD",
        &[Field::int("count", batch.len()), group_ids_field(chunk_ids)],
    );
    tidb_domain_affinity::create_groups_if_not_exists(&batch)
}

/// Go `isNonRetryablePDCreateError`.
fn is_non_retryable_pd_create_error(error: &PdHttpError) -> bool {
    tidb_domain_affinity::is_pd_http_status_error(error, 400)
}

/// Go `loadInFlightAffinityProtection`.
fn load_in_flight_affinity_protection(se: &DdlSession, min_job_id: i64) -> Result<InFlightAffinityProtection, String> {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileGetDDLJobsErr").is_some() {
        return Err("injected error reading tidb_ddl_job".to_owned());
    }
    let query = format!("SELECT type, schema_ids, table_ids FROM mysql.tidb_ddl_job WHERE job_id >= {min_job_id}");
    let rows = execute(se, &query, "reconcile_load_ddl_jobs", &[]).map_err(|error| error.to_string())?;

    let mut prot = InFlightAffinityProtection::default();
    for row in rows {
        if row[0].is_null() {
            return Err("null job type in mysql.tidb_ddl_job".to_owned());
        }
        let ids = |column: usize| if row[column].is_null() { Default::default() } else { row[column].get_string() };
        let job_type = u8::try_from(row[0].get_int64()).map(ActionType).map_err(|error| error.to_string())?;
        apply_in_flight_job_row(job_type, &ids(1), &ids(2), &mut prot)?;
        if prot.skip_round {
            break;
        }
    }
    Ok(prot)
}

/// Go `applyInFlightJobRow`.
fn apply_in_flight_job_row(
    job_type: ActionType,
    schema_ids_raw: &str,
    table_ids_raw: &str,
    prot: &mut InFlightAffinityProtection,
) -> Result<(), String> {
    if job_type == ActionType::ACTION_FLASHBACK_CLUSTER {
        prot.skip_round = true;
        return Ok(());
    }
    let schema_ids = parse_positive_ddl_job_ids(schema_ids_raw)?;
    prot.active_table_ids.extend(parse_positive_ddl_job_ids(table_ids_raw)?);
    // Only actions that can create, drop, or recover affinity tables without
    // listing all affected table IDs in mysql.tidb_ddl_job.table_ids disable
    // orphan deletion cluster-wide. Unrelated zero-table-ID actions (such as a
    // paused CREATE DATABASE or resource group DDL) must not block cleanup.
    if matches!(
        job_type,
        ActionType::ACTION_CREATE_TABLES | ActionType::ACTION_DROP_SCHEMA | ActionType::ACTION_RECOVER_SCHEMA
    ) {
        prot.skip_deletion = true;
        prot.mutating_schema_ids.extend(schema_ids);
    }
    Ok(())
}

/// Go `parsePositiveDDLJobIDs`.
fn parse_positive_ddl_job_ids(raw: &str) -> Result<Vec<i64>, String> {
    if raw.is_empty() {
        return Ok(Vec::new());
    }
    let mut ids = Vec::new();
    for part in raw.split(',') {
        let id = tidb_go_strconv::parse_int(part.trim(), 10, 64).map_err(|(_, error)| {
            format!("invalid ID list {} in mysql.tidb_ddl_job: {error}", tidb_go_strconv::quote_bytes(raw.as_bytes()))
        })?;
        if id > 0 {
            ids.push(id);
        }
    }
    Ok(ids)
}

/// Go `loadPendingGCPhysicalIDs`.
fn load_pending_gc_physical_ids(se: &DdlSession) -> Result<HashSet<i64>, String> {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockAffinityReconcileLoadGCRangesErr").is_some() {
        return Err("injected error reading gc_delete_range".to_owned());
    }
    let rows = execute(se, LOAD_ALL_GC_DELETE_RANGE_QUERY, "reconcile_load_gc_delete_range", &[])
        .map_err(|error| error.to_string())?;

    let mut pending_ids = HashSet::with_capacity(rows.len());
    for row in rows {
        let key = |column: usize, name: &str| {
            let text = row[column].get_bytes();
            let key = tidb_goruntime::go_hex::decode_string(&text).map_err(|error| error.to_string())?;
            let id = tidb_tablecodec::table_key::decode_table_id(&key);
            if id <= 0 {
                return Err(format!(
                    "failed to decode physical table ID from gc_delete_range {name} {}",
                    tidb_go_strconv::quote_bytes(&text)
                ));
            }
            Ok((key, id))
        };
        let (start_key, start_id) = key(0, "start_key")?;
        let (end_key, end_id) = key(1, "end_key")?;
        // A pure index range is the prefix of (id, indexID) through the one of
        // (id, indexID+1). It does not protect the table. A table range is the
        // prefix of id through the one of id+1 and does. GC can advance the start
        // key into an index key while the end key is still the next table prefix;
        // that end decodes to a different table, so the row still protects startID.
        let index_range = start_id == end_id
            && tidb_tablecodec::table_key::is_index_key(&start_key)
            && tidb_tablecodec::table_key::is_index_key(&end_key);
        if !index_range {
            pending_ids.insert(start_id);
        }
    }
    Ok(pending_ids)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn apply(job_type: ActionType, schema_ids: &str, table_ids: &str) -> Result<InFlightAffinityProtection, String> {
        let mut prot = InFlightAffinityProtection::default();
        apply_in_flight_job_row(job_type, schema_ids, table_ids, &mut prot).map(|()| prot)
    }

    /// Go `TestAffinityApplyInFlightJobRow`.
    #[test]
    fn test_affinity_apply_in_flight_job_row() {
        // FLASHBACK CLUSTER skips the entire round.
        assert!(apply(ActionType::ACTION_FLASHBACK_CLUSTER, "0", "0").unwrap().skip_round);

        // Comma-separated table_ids protect all objects and suppress the repair.
        let prot = apply(ActionType::ACTION_TRUNCATE_TABLE, "10", "300,301").unwrap();
        assert!(!prot.skip_round && !prot.skip_deletion);
        assert_eq!(prot.active_table_ids, HashSet::from([300, 301]));
        for (table_id, mutating) in [(300, true), (301, true), (302, false)] {
            assert_eq!(prot.is_owner_mutating(ExpectedGroupOwner { schema_id: 10, table_id }), mutating);
        }

        // Multi-table actions without table_ids skip the deletion and mark the schema.
        for (job_type, schema_ids, table_ids, mutating) in [
            (ActionType::ACTION_DROP_SCHEMA, "60", "0", true),
            (ActionType::ACTION_CREATE_TABLES, "60,61", "", true),
            (ActionType::ACTION_RECOVER_SCHEMA, "0", "0", false),
        ] {
            let prot = apply(job_type, schema_ids, table_ids).unwrap();
            assert!(prot.skip_deletion);
            assert_eq!(prot.is_owner_mutating(ExpectedGroupOwner { schema_id: 60, table_id: 999 }), mutating);
        }

        // Unrelated zero-table-ID and partitioning actions do not skip the deletion.
        for (job_type, schema_ids, table_ids, active) in [
            (ActionType::ACTION_CREATE_SCHEMA, "70", "0", None),
            (ActionType::ACTION_CREATE_RESOURCE_GROUP, "0", "0", None),
            (ActionType::ACTION_CREATE_PLACEMENT_POLICY, "0", "0", None),
            (ActionType::ACTION_MODIFY_SCHEMA_CHARSET_AND_COLLATE, "70", "0", None),
            (ActionType::ACTION_ALTER_TABLE_PARTITIONING, "70", "700", Some(700)),
            (ActionType::ACTION_REMOVE_PARTITIONING, "70", "700", Some(700)),
        ] {
            let prot = apply(job_type, schema_ids, table_ids).unwrap();
            assert!(!prot.skip_deletion && prot.mutating_schema_ids.is_empty());
            assert_eq!(prot.active_table_ids, active.into_iter().collect());
        }

        // Malformed schema_ids or table_ids fail closed.
        for (schema_ids, table_ids) in [("1", "abc"), ("1", "100,"), ("bad", "100")] {
            assert!(apply(ActionType::ACTION_CREATE_TABLE, schema_ids, table_ids).is_err());
        }
    }
}
