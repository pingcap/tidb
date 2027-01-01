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

//! Go `ddl/storage_class_transition.go`: the explicit storage-class
//! operations. A DDL step stages a RUNNING row for the tables and partitions
//! it moves, and the DDL owner polls the TiKV stores until every replica has
//! moved.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Local, Utc};
use tidb_datatype::Datum;
use tidb_ddl_build::session_pool::{execute, DdlSessionPool};
use tidb_ddl_session::DdlSession;
use tidb_gocontext::GoContext as _;
use tidb_infoschema_issyncer::catalog_watch::InfoCache;
use tidb_log::Field;
use tidb_model::engine_attribute::{STORAGE_CLASS_TIER_DEFAULT, STORAGE_CLASS_TIER_IA, STORAGE_CLASS_TIER_STANDARD};
use tidb_model::{SchemaState, TableInfo};
use tidb_sqlescape::SqlArg;
use tidb_terror::MysqlError;

const STORAGE_CLASS_DIRECTION_TO_IA: &str = "TO_IA";
const STORAGE_CLASS_DIRECTION_TO_STANDARD: &str = "TO_STANDARD";
const STORAGE_CLASS_TRANSITION_STATE_RUNNING: &str = "RUNNING";
const STORAGE_CLASS_TRANSITION_STATE_COMPLETED: &str = "COMPLETED";
const STORAGE_CLASS_TRANSITION_STATE_SUPERSEDED: &str = "SUPERSEDED";

const STORAGE_CLASS_TRANSITION_POLL_INTERVAL: Duration = Duration::from_secs(10);
const STORAGE_CLASS_TRANSITION_PRUNE_INTERVAL: Duration = Duration::from_secs(60);
const STORAGE_CLASS_TRANSITION_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Go `StorageClassTransitionStatus`: the SQL-visible status of one explicit
/// storage-class operation. Multiple physical partitions can belong to one
/// operation. In that case the partition fields are empty and the replica
/// counters are aggregated.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct StorageClassTransitionStatus {
    /// The current schema name.
    pub table_schema: String,
    /// The current table name.
    pub table_name: String,
    /// The logical table.
    pub table_id: i64,
    /// The one partition the operation moves, or empty.
    pub partition_name: String,
    /// The one partition the operation moves, or zero.
    pub partition_id: i64,
    /// `TO_IA` or `TO_STANDARD`.
    pub direction: &'static str,
    /// The replicas the stores hold of the targets.
    pub total_replicas: u64,
    /// Those that reached the target class.
    pub completed_replicas: u64,
    /// `completed_replicas` over `total_replicas`.
    pub progress: f64,
    /// Whether every target has been observed.
    pub progress_valid: bool,
    /// When the DDL started.
    pub start_time: DateTime<Utc>,
    /// The time since `start_time`.
    pub duration: Duration,
    /// The last successful observation.
    pub last_update_time: DateTime<Utc>,
    /// Whether the stores have been observed.
    pub status_valid: bool,
    /// The tables and partitions the operation moves.
    pub physical_table_ids: Vec<i64>,
    pub(crate) schema_version: i64,
    pub(crate) start_ts: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct StorageClassTransitionKey {
    table_id: i64,
    direction: &'static str,
    start_ts: u64,
}

impl StorageClassTransitionKey {
    fn log_fields(&self, error: &MysqlError) -> [Field; 4] {
        [
            Field::int("tableID", self.table_id),
            Field::uint("startTS", self.start_ts),
            Field::string("direction", self.direction),
            Field::string("error", error.to_string()),
        ]
    }
}

fn is_zero(id: &i64) -> bool {
    *id == 0
}

/// Go `storageClassTransitionTarget`, serialized in the internal bookkeeping
/// column `physical_targets` and not exposed through SHOW or InfoSchema.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub(crate) struct StorageClassTransitionTarget {
    pub(crate) physical_id: i64,
    #[serde(skip_serializing_if = "is_zero")]
    pub(crate) partition_id: i64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub(crate) partition_name: String,
}

/// Go `physicalStorageClass`.
#[derive(Clone, Debug)]
pub(crate) struct PhysicalStorageClass {
    target: StorageClassTransitionTarget,
    tier: String,
}

/// The storage class of each physical table of a table, by physical ID.
pub(crate) type PhysicalStorageClasses = BTreeMap<i64, PhysicalStorageClass>;

#[derive(Clone, Debug)]
struct StorageClassTransitionOperation {
    status: StorageClassTransitionStatus,
    /// The tier the targets move to.
    target: &'static str,
    targets: Vec<StorageClassTransitionTarget>,
}

#[derive(Debug, Default)]
struct StorageClassTransitions {
    active: BTreeMap<StorageClassTransitionKey, StorageClassTransitionStatus>,
    observed: HashMap<StorageClassTransitionKey, StorageClassTransitionStatus>,
}

/// Go `storageClassTransitionManager`.
#[derive(Default)]
pub struct StorageClassTransitionManager {
    info_cache: Option<Arc<InfoCache>>,
    mu: tidb_goruntime::sync::RwLock<StorageClassTransitions>,
}

impl std::fmt::Debug for StorageClassTransitionManager {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("StorageClassTransitionManager").field("mu", &self.mu).finish_non_exhaustive()
    }
}

/// Go `normalizedStorageClassTransitionTarget`.
pub(crate) fn normalized_storage_class_transition_target(tier: &str) -> &str {
    if tier.is_empty() {
        STORAGE_CLASS_TIER_DEFAULT
    } else {
        tier
    }
}

/// Go `storageClassTransitionDirection`, with the tier's own constant.
fn storage_class_transition_direction(target: &str) -> Result<(&'static str, &'static str), MysqlError> {
    match target {
        STORAGE_CLASS_TIER_IA => Ok((STORAGE_CLASS_DIRECTION_TO_IA, STORAGE_CLASS_TIER_IA)),
        STORAGE_CLASS_TIER_STANDARD => Ok((STORAGE_CLASS_DIRECTION_TO_STANDARD, STORAGE_CLASS_TIER_STANDARD)),
        _ => Err(MysqlError::unknown(format!("invalid storage class transition target {target:?}"))),
    }
}

/// Go `storageClassTransitionTargetForDirection`, with the direction's own
/// constant.
fn storage_class_transition_target_for_direction(direction: &str) -> Result<(&'static str, &'static str), MysqlError> {
    match direction {
        STORAGE_CLASS_DIRECTION_TO_IA => Ok((STORAGE_CLASS_DIRECTION_TO_IA, STORAGE_CLASS_TIER_IA)),
        STORAGE_CLASS_DIRECTION_TO_STANDARD => Ok((STORAGE_CLASS_DIRECTION_TO_STANDARD, STORAGE_CLASS_TIER_STANDARD)),
        _ => Err(MysqlError::unknown(format!("invalid storage class transition direction {direction:?}"))),
    }
}

/// Go `snapshotPhysicalStorageClasses`.
pub(crate) fn snapshot_physical_storage_classes(tbl_info: &TableInfo) -> PhysicalStorageClasses {
    let mut physical = PhysicalStorageClasses::new();
    physical.insert(
        tbl_info.id,
        PhysicalStorageClass {
            target: StorageClassTransitionTarget { physical_id: tbl_info.id, ..Default::default() },
            tier: tbl_info.storage_class_tier.clone(),
        },
    );
    if let Some(partition) = tbl_info.partition.as_ref() {
        for partition in partition.read().definitions.snapshot() {
            physical.insert(
                partition.id,
                PhysicalStorageClass {
                    target: StorageClassTransitionTarget {
                        physical_id: partition.id,
                        partition_id: partition.id,
                        partition_name: partition.name.original().to_owned(),
                    },
                    tier: partition.storage_class_tier.clone(),
                },
            );
        }
    }
    physical
}

/// Go `changedStorageClassPhysicalIDs`.
fn changed_storage_class_physical_ids(old: &PhysicalStorageClasses, current: &PhysicalStorageClasses) -> HashSet<i64> {
    current
        .iter()
        .filter(|(physical_id, state)| {
            old.get(physical_id).is_some_and(|old| {
                normalized_storage_class_transition_target(&old.tier)
                    != normalized_storage_class_transition_target(&state.tier)
            })
        })
        .map(|(physical_id, _)| *physical_id)
        .collect()
}

fn ts_to_utc(ts: u64) -> DateTime<Utc> {
    tidb_model::ts_convert_2_time(ts).to_chrono_utc().unwrap_or_default()
}

/// Go `buildStorageClassTransitionOperations`.
fn build_storage_class_transition_operations(
    tbl_info: &TableInfo,
    physical_ids: &HashSet<i64>,
    schema_version: i64,
    start_ts: u64,
    schema_name: &str,
    table_name: &str,
) -> Result<Vec<StorageClassTransitionOperation>, MysqlError> {
    if schema_version <= 0 {
        return Err(MysqlError::unknown("storage class transition schema version is unavailable"));
    }
    if start_ts == 0 {
        return Err(MysqlError::unknown("storage class transition start TSO is unavailable"));
    }
    let physical = snapshot_physical_storage_classes(tbl_info);
    let mut ids = physical_ids.iter().copied().collect::<Vec<_>>();
    ids.sort_unstable();

    // One operation per direction, in the order of the directions.
    let mut by_direction = BTreeMap::<&'static str, StorageClassTransitionOperation>::new();
    for physical_id in ids {
        let Some(state) = physical.get(&physical_id) else {
            return Err(MysqlError::unknown(format!("physical table {physical_id} is missing from table {}", tbl_info.id)));
        };
        let (direction, target) =
            storage_class_transition_direction(normalized_storage_class_transition_target(&state.tier))
                .map_err(|error| MysqlError::unknown(format!("physical table {physical_id}: {error}")))?;
        by_direction
            .entry(direction)
            .or_insert_with(|| StorageClassTransitionOperation {
                status: StorageClassTransitionStatus {
                    table_schema: schema_name.to_owned(),
                    table_name: table_name.to_owned(),
                    table_id: tbl_info.id,
                    direction,
                    start_time: ts_to_utc(start_ts),
                    schema_version,
                    start_ts,
                    ..Default::default()
                },
                target,
                targets: Vec::new(),
            })
            .targets
            .push(state.target.clone());
    }
    let mut operations = by_direction.into_values().collect::<Vec<_>>();
    operations.iter_mut().for_each(set_storage_class_transition_targets);
    Ok(operations)
}

/// Go `setStorageClassTransitionTargets`.
fn set_storage_class_transition_targets(operation: &mut StorageClassTransitionOperation) {
    operation.targets.sort_by_key(|target| target.physical_id);
    operation.status.physical_table_ids = operation.targets.iter().map(|target| target.physical_id).collect();
    if let [target] = operation.targets.as_slice() {
        if target.partition_id != 0 {
            operation.status.partition_id = target.partition_id;
            operation.status.partition_name.clone_from(&target.partition_name);
        }
    }
}

/// Go `pendingStorageClassTransition`: an explicit operation a DDL step
/// stages in its own transaction.
#[derive(Debug)]
pub(crate) struct PendingStorageClassTransition {
    pub(crate) tbl_info: TableInfo,
    pub(crate) old: PhysicalStorageClasses,
    pub(crate) schema_version: i64,
    pub(crate) start_ts: u64,
    pub(crate) schema_name: String,
}

impl PendingStorageClassTransition {
    /// Go `pendingStorageClassTransition.stage`.
    pub(crate) fn stage(
        &self,
        se: &DdlSession,
        manager: Option<&StorageClassTransitionManager>,
    ) -> Result<(), MysqlError> {
        stage_storage_class_transitions(
            se,
            manager,
            &self.tbl_info,
            &self.old,
            self.schema_version,
            self.start_ts,
            &self.schema_name,
            self.tbl_info.name.original(),
        )
    }
}

/// Go `stageStorageClassTransitions`.
#[allow(clippy::too_many_arguments)]
fn stage_storage_class_transitions(
    se: &DdlSession,
    manager: Option<&StorageClassTransitionManager>,
    tbl_info: &TableInfo,
    old: &PhysicalStorageClasses,
    schema_version: i64,
    start_ts: u64,
    schema_name: &str,
    table_name: &str,
) -> Result<(), MysqlError> {
    let current = snapshot_physical_storage_classes(tbl_info);
    let mut changed = changed_storage_class_physical_ids(old, &current);
    if changed.is_empty() {
        return Ok(());
    }

    let finish_time = Utc::now();
    for operation in load_running_storage_class_transitions_for_table(se, tbl_info.id)? {
        if !storage_class_transition_touches(&operation, &changed)
            || !supersede_storage_class_transition(se, manager, &operation, finish_time)?
        {
            continue;
        }
        // Restart every surviving member of a superseded logical operation
        // under the latest start TSO. This prevents one operation from being
        // partly RUNNING and partly SUPERSEDED without reviving dropped targets.
        add_current_storage_class_transition_targets(&mut changed, &current, &operation.targets);
    }

    for operation in
        build_storage_class_transition_operations(tbl_info, &changed, schema_version, start_ts, schema_name, table_name)?
    {
        insert_running_storage_class_transition(se, &operation)?;
    }
    Ok(())
}

/// Go `addCurrentStorageClassTransitionTargets`.
fn add_current_storage_class_transition_targets(
    physical_ids: &mut HashSet<i64>,
    current: &PhysicalStorageClasses,
    targets: &[StorageClassTransitionTarget],
) {
    physical_ids.extend(targets.iter().map(|target| target.physical_id).filter(|id| current.contains_key(id)));
}

/// Go `storageClassTransitionTouches`.
fn storage_class_transition_touches(operation: &StorageClassTransitionOperation, physical_ids: &HashSet<i64>) -> bool {
    operation.targets.iter().any(|target| physical_ids.contains(&target.physical_id))
}

/// The time from `start` to `end`, zero when the clock moved back.
fn elapsed(start: DateTime<Utc>, end: DateTime<Utc>) -> Duration {
    (end - start).to_std().unwrap_or_default()
}

/// The UPDATE Go's `supersedeStorageClassTransition` and
/// `completeStorageClassTransition` share: moves a RUNNING operation to its
/// terminal state, and reports whether it was still RUNNING.
fn finish_storage_class_transition(
    se: &DdlSession,
    operation: &StorageClassTransitionOperation,
    label: &str,
    state: &'static str,
    replicas: Option<(u64, u64)>,
    finish_time: DateTime<Utc>,
) -> Result<bool, MysqlError> {
    let status = &operation.status;
    let count = |count: Option<u64>| count.map_or(SqlArg::Null, SqlArg::Unsigned);
    execute(
        se,
        "UPDATE mysql.tidb_storage_class_transition_history
		 SET state = %?, total_replicas = %?, completed_replicas = %?, finish_time = %?, duration = %?
		 WHERE table_id = %? AND start_ts = %? AND direction = %? AND state = %?",
        label,
        &[
            SqlArg::string(state.as_bytes()),
            count(replicas.map(|(total, _)| total)),
            count(replicas.map(|(_, completed)| completed)),
            SqlArg::from(finish_time.with_timezone(&Local)),
            SqlArg::Unsigned(elapsed(status.start_time, finish_time).as_secs()),
            SqlArg::Signed(status.table_id),
            SqlArg::Unsigned(status.start_ts),
            SqlArg::string(status.direction.as_bytes()),
            SqlArg::string(STORAGE_CLASS_TRANSITION_STATE_RUNNING.as_bytes()),
        ],
    )?;
    Ok(se.session().affected_rows() > 0)
}

/// Go `supersedeStorageClassTransition`.
fn supersede_storage_class_transition(
    se: &DdlSession,
    manager: Option<&StorageClassTransitionManager>,
    operation: &StorageClassTransitionOperation,
    finish_time: DateTime<Utc>,
) -> Result<bool, MysqlError> {
    // Persist the owner's last successful observation with the terminal state.
    // Unknown counts stay NULL, including after an owner change. Leave the
    // cache intact because the surrounding DDL transaction can still roll back.
    let replicas = manager
        .and_then(|manager| manager.cached_observation(operation))
        .map(|observed| (observed.total_replicas, observed.completed_replicas));
    finish_storage_class_transition(
        se,
        operation,
        "supersede-storage-class-transition",
        STORAGE_CLASS_TRANSITION_STATE_SUPERSEDED,
        replicas,
        finish_time,
    )
}

/// Go `completeStorageClassTransition`.
fn complete_storage_class_transition(
    se: &DdlSession,
    operation: &StorageClassTransitionOperation,
) -> Result<bool, MysqlError> {
    finish_storage_class_transition(
        se,
        operation,
        "complete-storage-class-transition",
        STORAGE_CLASS_TRANSITION_STATE_COMPLETED,
        Some((operation.status.total_replicas, operation.status.completed_replicas)),
        Utc::now(),
    )
}

/// Go `insertRunningStorageClassTransition`.
fn insert_running_storage_class_transition(
    se: &DdlSession,
    operation: &StorageClassTransitionOperation,
) -> Result<(), MysqlError> {
    let status = &operation.status;
    if status.schema_version <= 0 {
        return Err(MysqlError::unknown("storage class transition schema version is unavailable"));
    }
    let targets = serde_json::to_vec(&operation.targets).map_err(|error| MysqlError::unknown(error.to_string()))?;
    let (partition_name, partition_id) = if status.partition_id == 0 {
        (SqlArg::Null, SqlArg::Null)
    } else {
        (SqlArg::string(status.partition_name.as_bytes()), SqlArg::Signed(status.partition_id))
    };
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockInsertStorageClassTransitionError").is_some() {
        return Err(MysqlError::unknown("injected storage class transition history insertion failure"));
    }
    execute(
        se,
        "INSERT INTO mysql.tidb_storage_class_transition_history
		 (table_schema, table_name, table_id, partition_name, partition_id, direction, state,
		  schema_version, start_ts, start_time, physical_targets)
		 VALUES (%?, %?, %?, %?, %?, %?, %?, %?, %?, %?, %?)",
        "insert-storage-class-transition",
        &[
            SqlArg::string(status.table_schema.as_bytes()),
            SqlArg::string(status.table_name.as_bytes()),
            SqlArg::Signed(status.table_id),
            partition_name,
            partition_id,
            SqlArg::string(status.direction.as_bytes()),
            SqlArg::string(STORAGE_CLASS_TRANSITION_STATE_RUNNING.as_bytes()),
            SqlArg::Signed(status.schema_version),
            SqlArg::Unsigned(status.start_ts),
            SqlArg::from(status.start_time.with_timezone(&Local)),
            SqlArg::Bytes(Some(targets.into())),
        ],
    )
    .map(|_| ())
}

/// Go `loadRunningStorageClassTransitionsForTable`.
fn load_running_storage_class_transitions_for_table(
    se: &DdlSession,
    table_id: i64,
) -> Result<Vec<StorageClassTransitionOperation>, MysqlError> {
    let rows = execute(
        se,
        "SELECT table_schema, table_name, table_id, direction, schema_version, start_ts, physical_targets
		 FROM mysql.tidb_storage_class_transition_history
		 WHERE state = %? AND table_id = %?
		 ORDER BY start_ts, direction",
        "load-table-storage-class-transitions",
        &[SqlArg::string(STORAGE_CLASS_TRANSITION_STATE_RUNNING.as_bytes()), SqlArg::Signed(table_id)],
    )?;
    decode_running_storage_class_transitions(&rows)
}

/// Go `loadRunningStorageClassTransitions`.
fn load_running_storage_class_transitions(se: &DdlSession) -> Result<Vec<StorageClassTransitionOperation>, MysqlError> {
    let rows = execute(
        se,
        "SELECT table_schema, table_name, table_id, direction, schema_version, start_ts, physical_targets
		 FROM mysql.tidb_storage_class_transition_history
		 WHERE state = %?
		 ORDER BY table_id, start_ts, direction",
        "load-storage-class-transitions",
        &[SqlArg::string(STORAGE_CLASS_TRANSITION_STATE_RUNNING.as_bytes())],
    )?;
    decode_running_storage_class_transitions(&rows)
}

/// Go `decodeRunningStorageClassTransitions`.
fn decode_running_storage_class_transitions(
    rows: &[Vec<Datum>],
) -> Result<Vec<StorageClassTransitionOperation>, MysqlError> {
    let mut operations = Vec::with_capacity(rows.len());
    for row in rows {
        let (direction, target) = storage_class_transition_target_for_direction(&row[3].get_string())?;
        let table_id = row[2].get_int64();
        let schema_version = row[4].get_int64();
        if schema_version <= 0 {
            return Err(MysqlError::unknown(format!(
                "invalid storage class transition schema version for table {table_id}"
            )));
        }
        let start_ts = row[5].get_uint64();
        if start_ts == 0 {
            return Err(MysqlError::unknown(format!("invalid storage class transition start TSO for table {table_id}")));
        }
        let targets = serde_json::from_slice::<Option<Vec<StorageClassTransitionTarget>>>(&row[6].get_bytes())
            .map_err(|error| {
                MysqlError::unknown(format!("decode storage class transition targets for table {table_id}: {error}"))
            })?
            .unwrap_or_default();
        validate_storage_class_transition_targets(&targets)
            .map_err(|error| MysqlError::unknown(format!("table {table_id} at start TSO {start_ts}: {error}")))?;

        let mut operation = StorageClassTransitionOperation {
            status: StorageClassTransitionStatus {
                table_schema: row[0].get_string().into_owned(),
                table_name: row[1].get_string().into_owned(),
                table_id,
                direction,
                start_time: ts_to_utc(start_ts),
                schema_version,
                start_ts,
                ..Default::default()
            },
            target,
            targets,
        };
        set_storage_class_transition_targets(&mut operation);
        operations.push(operation);
    }
    Ok(operations)
}

/// Go `validateStorageClassTransitionTargets`.
fn validate_storage_class_transition_targets(targets: &[StorageClassTransitionTarget]) -> Result<(), MysqlError> {
    if targets.is_empty() {
        return Err(MysqlError::unknown("storage class transition has no physical targets"));
    }
    let mut seen = HashSet::with_capacity(targets.len());
    for target in targets {
        if target.physical_id == 0 {
            return Err(MysqlError::unknown("storage class transition has a zero physical table ID"));
        }
        if !seen.insert(target.physical_id) {
            return Err(MysqlError::unknown(format!(
                "duplicate physical table {} in storage class transition",
                target.physical_id
            )));
        }
    }
    Ok(())
}

/// Go `storageClassTransitionTargetsExist`.
fn storage_class_transition_targets_exist(tbl_info: &TableInfo, operation: &StorageClassTransitionOperation) -> bool {
    let physical = snapshot_physical_storage_classes(tbl_info);
    operation.targets.iter().all(|target| {
        physical
            .get(&target.physical_id)
            .is_some_and(|current| normalized_storage_class_transition_target(&current.tier) == operation.target)
    })
}

/// Go `replacementStorageClassTransitionPhysicalIDs`.
fn replacement_storage_class_transition_physical_ids(
    tbl_info: &TableInfo,
    operation: &StorageClassTransitionOperation,
    claimed: &HashSet<i64>,
) -> HashSet<i64> {
    // A table-wide operation contains the logical table ID. A partition-only
    // operation must not grow to include that parent range after reconciliation.
    let tracks_table = operation.targets.iter().any(|target| target.physical_id == tbl_info.id);
    snapshot_physical_storage_classes(tbl_info)
        .into_iter()
        .filter(|(physical_id, current)| {
            (*physical_id != tbl_info.id || tracks_table)
                // Another RUNNING row already owns this current physical target.
                && !claimed.contains(physical_id)
                && normalized_storage_class_transition_target(&current.tier) == operation.target
        })
        .map(|(physical_id, _)| physical_id)
        .collect()
}

/// Go `storageClassTransitionTopologyIsStable`.
fn storage_class_transition_topology_is_stable(tbl_info: &TableInfo) -> bool {
    tbl_info.partition.as_ref().is_none_or(|partition| partition.read().ddl_state == SchemaState::NONE)
}

fn session_error(error: tidb_ddl_session::Error) -> MysqlError {
    MysqlError::of_cause(error.source_error())
}

/// Go `reconcileStorageClassTransitionTopology`.
fn reconcile_storage_class_transition_topology(
    se: &DdlSession,
    manager: &StorageClassTransitionManager,
    tbl_info: &TableInfo,
    operation: &StorageClassTransitionOperation,
    schema_version: i64,
) -> Result<(), MysqlError> {
    se.begin(&tidb_sqlexec::BackgroundContext).map_err(session_error)?;
    let replaced = (|| {
        if !supersede_storage_class_transition(se, Some(manager), operation, Utc::now())? {
            // The conditional update is the reconciliation ownership fence. A
            // concurrent poller or explicit DDL already handled this operation.
            return Ok(false);
        }
        let claimed = load_running_storage_class_transitions_for_table(se, tbl_info.id)?
            .iter()
            .filter(|current| current.target == operation.target)
            .flat_map(|current| current.status.physical_table_ids.iter().copied())
            .collect();
        let start_ts = se.txn().map_err(session_error)?.map_or(0, |txn| txn.start_ts());
        let physical_ids = replacement_storage_class_transition_physical_ids(tbl_info, operation, &claimed);
        for replacement in build_storage_class_transition_operations(
            tbl_info,
            &physical_ids,
            schema_version,
            start_ts,
            &operation.status.table_schema,
            &operation.status.table_name,
        )? {
            insert_running_storage_class_transition(se, &replacement)?;
        }
        Ok(true)
    })();
    match replaced {
        Ok(true) => se.commit(&tidb_sqlexec::BackgroundContext).map_err(session_error).inspect_err(|_| se.rollback()),
        Ok(false) => {
            se.rollback();
            Ok(())
        }
        Err(error) => {
            se.rollback();
            Err(error)
        }
    }
}

/// Go `setCurrentStorageClassTransitionNames`.
fn set_current_storage_class_transition_names(
    status: &mut StorageClassTransitionStatus,
    db_name: &str,
    tbl_info: &TableInfo,
) -> bool {
    if tbl_info.id != status.table_id {
        return false;
    }
    status.table_schema = db_name.to_owned();
    status.table_name = tbl_info.name.original().to_owned();
    if status.partition_id == 0 {
        status.partition_name.clear();
        return true;
    }
    let Some(partition) = tbl_info.partition.as_ref() else {
        return false;
    };
    let name = partition.read().get_name_by_id(status.partition_id);
    if name.is_empty() {
        return false;
    }
    status.partition_name = name;
    true
}

/// Go `storageClassTransitionSchemaPublished`.
fn storage_class_transition_schema_published(latest_schema_version: i64, required_schema_version: i64) -> bool {
    required_schema_version > 0 && latest_schema_version >= required_schema_version
}

/// Go `discoverStorageClassTransitions`.
fn discover_storage_class_transitions(
    se: &DdlSession,
) -> Result<BTreeMap<StorageClassTransitionKey, StorageClassTransitionOperation>, MysqlError> {
    let mut active = BTreeMap::new();
    for operation in load_running_storage_class_transitions(se)? {
        let key = operation.key();
        if active.insert(key, operation).is_some() {
            return Err(MysqlError::unknown(format!(
                "duplicate storage class transition for table {} at start TSO {} in direction {}",
                key.table_id, key.start_ts, key.direction,
            )));
        }
    }
    Ok(active)
}

/// Go `sameStorageClassTransitionStatus`.
fn same_storage_class_transition_status(a: &StorageClassTransitionStatus, b: &StorageClassTransitionStatus) -> bool {
    a.table_id == b.table_id
        && a.schema_version == b.schema_version
        && a.start_ts == b.start_ts
        && a.partition_id == b.partition_id
        && a.direction == b.direction
        && a.start_time == b.start_time
        && a.physical_table_ids == b.physical_table_ids
}

/// Go `updateStorageClassTransitionProgress`.
fn update_storage_class_transition_progress(
    status: &mut StorageClassTransitionStatus,
    ready: u64,
    total: u64,
    all_targets_observed: bool,
) -> bool {
    status.completed_replicas = ready;
    status.total_replicas = total;
    status.progress_valid = all_targets_observed && total > 0;
    status.progress = if status.progress_valid { ready as f64 / total as f64 } else { 0.0 };
    status.progress_valid && ready == total
}

impl StorageClassTransitionOperation {
    /// Go `storageClassTransitionOperation.key`.
    fn key(&self) -> StorageClassTransitionKey {
        StorageClassTransitionKey {
            table_id: self.status.table_id,
            direction: self.status.direction,
            start_ts: self.status.start_ts,
        }
    }
}

/// Go `pruneStorageClassTransitionHistory`.
fn prune_storage_class_transition_history(se: &DdlSession) -> Result<(), MysqlError> {
    use tidb_syssession::GetSessionVars as _;

    let value = se
        .session()
        .session_vars(|vars| {
            vars.global_sysvars().get(tidb_vardef::tidb_vars::TIDB_STORAGE_CLASS_TRANSITION_HISTORY_SIZE)
        })
        .map_err(|error| MysqlError::of_cause(error.as_ref()))?;
    let limit = value.parse::<i64>().map_err(|error| MysqlError::unknown(error.to_string()))?;
    let completed = || SqlArg::string(STORAGE_CLASS_TRANSITION_STATE_COMPLETED.as_bytes());
    let superseded = || SqlArg::string(STORAGE_CLASS_TRANSITION_STATE_SUPERSEDED.as_bytes());
    let rows = execute(
        se,
        "SELECT finish_time, table_id, start_ts, direction
		 FROM mysql.tidb_storage_class_transition_history
		 WHERE state IN (%?, %?)
		 ORDER BY finish_time DESC, table_id DESC, start_ts DESC, direction DESC
		 LIMIT %?, 1",
        "find-storage-class-transition-history-prune-boundary",
        &[completed(), superseded(), SqlArg::Signed(limit)],
    )?;
    let row = match rows.as_slice() {
        [] => return Ok(()),
        [row] => row,
        _ => {
            return Err(MysqlError::unknown(format!(
                "unexpected storage class transition history boundary rows: {}",
                rows.len()
            )))
        }
    };
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterStorageClassTransitionHistoryPruneSnapshot", &mut ());
    let Datum::Time(finish_time) = &row[0] else {
        return Err(MysqlError::unknown("storage class transition history boundary has no finish time"));
    };
    let finish_time_text = finish_time.to_string();
    let finish_time = || SqlArg::string(finish_time_text.as_bytes());
    let table_id = || SqlArg::Signed(row[1].get_int64());
    let start_ts = || SqlArg::Unsigned(row[2].get_uint64());
    let direction = row[3].get_string();
    // The complete primary key makes this a stable retained-row boundary. An
    // old owner repeating the delete can only revisit the same old key range;
    // it cannot consume another batch from the retained history.
    execute(
        se,
        "DELETE FROM mysql.tidb_storage_class_transition_history
		 WHERE state IN (%?, %?)
		   AND (finish_time < %?
		     OR (finish_time = %? AND table_id < %?)
		     OR (finish_time = %? AND table_id = %? AND start_ts < %?)
		     OR (finish_time = %? AND table_id = %? AND start_ts = %? AND direction <= %?))",
        "prune-storage-class-transition-history",
        &[
            completed(),
            superseded(),
            finish_time(),
            finish_time(),
            table_id(),
            finish_time(),
            table_id(),
            start_ts(),
            finish_time(),
            table_id(),
            start_ts(),
            SqlArg::string(direction.as_bytes()),
        ],
    )
    .map(|_| ())
}

fn warn(message: &str, fields: &[Field]) {
    tidb_ddl_logutil::ddl_logger().warn(message, fields);
}

impl StorageClassTransitionManager {
    /// Go `newStorageClassTransitionManager`.
    #[must_use]
    pub fn new(info_cache: Option<Arc<InfoCache>>) -> Self {
        Self { info_cache, mu: Default::default() }
    }

    fn read(&self) -> tidb_goruntime::sync::RwLockReadGuard<'_, StorageClassTransitions> {
        self.mu.read().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn write(&self) -> tidb_goruntime::sync::RwLockWriteGuard<'_, StorageClassTransitions> {
        self.mu.write().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Go `snapshot`.
    fn snapshot(&self) -> Vec<StorageClassTransitionStatus> {
        let now = Utc::now();
        let mut result = self
            .read()
            .active
            .values()
            .map(|transition| StorageClassTransitionStatus {
                duration: elapsed(transition.start_time, now),
                ..transition.clone()
            })
            .collect::<Vec<_>>();
        result.sort_by(|a, b| (a.start_time, a.table_id, a.direction).cmp(&(b.start_time, b.table_id, b.direction)));
        result
    }

    /// Go `StorageClassTransitionStatuses`: the owner-maintained active
    /// status snapshot.
    #[must_use]
    pub fn storage_class_transition_statuses(&self) -> Vec<StorageClassTransitionStatus> {
        let mut statuses = self.snapshot();
        let Some(is) = self.info_cache.as_ref().map(|info_cache| info_cache.get_latest()) else {
            return Vec::new();
        };
        let latest_schema_version = is.schema_meta_version();
        statuses.retain_mut(|status| {
            storage_class_transition_schema_published(latest_schema_version, status.schema_version)
                && is.table_by_id(status.table_id).is_some_and(|(_, table)| {
                    let table = table.meta();
                    let table = table.read();
                    is.schema_by_table(&table).is_some_and(|db_info| {
                        set_current_storage_class_transition_names(status, db_info.read().name.original(), &table)
                    })
                })
        });
        statuses
    }

    /// Go `clear`.
    fn clear(&self) {
        *self.write() = StorageClassTransitions::default();
    }

    /// Go `cachedObservation`.
    fn cached_observation(&self, operation: &StorageClassTransitionOperation) -> Option<StorageClassTransitionStatus> {
        self.read()
            .observed
            .get(&operation.key())
            .filter(|observed| {
                observed.status_valid && same_storage_class_transition_status(observed, &operation.status)
            })
            .cloned()
    }

    /// Go `setActive`.
    fn set_active(&self, active_operations: &BTreeMap<StorageClassTransitionKey, StorageClassTransitionOperation>) {
        let mut mu = self.write();
        let active = active_operations
            .iter()
            .map(|(key, operation)| {
                let mut transition = operation.status.clone();
                if let Some(previous) = mu.observed.get(key).filter(|previous| {
                    previous.status_valid
                        && !transition.status_valid
                        && same_storage_class_transition_status(previous, &transition)
                }) {
                    transition.total_replicas = previous.total_replicas;
                    transition.completed_replicas = previous.completed_replicas;
                    transition.progress = previous.progress;
                    transition.progress_valid = previous.progress_valid;
                    transition.last_update_time = previous.last_update_time;
                    transition.status_valid = true;
                }
                (*key, transition)
            })
            .collect();
        mu.active = active;
        mu.observed.retain(|key, _| active_operations.contains_key(key));
    }

    /// Go `observe`.
    fn observe(
        &self,
        ctx: &tidb_gocontext::Context,
        operation: &mut StorageClassTransitionOperation,
        tikv_stores: &[tikv_client::pd_http::StoreInfo],
    ) -> Result<bool, MysqlError> {
        let (mut ready, mut total) = (0, 0);
        let mut all_targets_observed = true;
        for target in &operation.targets {
            let statuses = tidb_domain_infosync::tiflash_manager::collect_storage_class_status(
                ctx,
                STORAGE_CLASS_TRANSITION_REQUEST_TIMEOUT,
                target.physical_id,
                operation.target,
                tikv_stores,
            )
            .map_err(MysqlError::unknown)?;
            let mut target_total = 0;
            for status in statuses {
                ready += status.ready;
                target_total += status.total;
            }
            total += target_total;
            all_targets_observed &= target_total != 0;
        }
        let complete =
            update_storage_class_transition_progress(&mut operation.status, ready, total, all_targets_observed);
        operation.status.last_update_time = Utc::now();
        operation.status.status_valid = true;
        self.write().observed.insert(operation.key(), operation.status.clone());
        Ok(complete)
    }

    /// Go `poll`; the first answer reports whether the history was pruned,
    /// successfully or not.
    pub fn poll(
        &self,
        ctx: &tidb_gocontext::Context,
        se: &DdlSession,
        prune_history: bool,
    ) -> (bool, Result<(), MysqlError>) {
        let mut active = match discover_storage_class_transitions(se) {
            Ok(active) => active,
            Err(error) => return (false, Err(error)),
        };
        self.set_active(&active);
        if prune_history {
            if let Err(error) = prune_storage_class_transition_history(se) {
                warn(
                    "prune storage class transition history failed",
                    &[Field::string("error", error.to_string())],
                );
            }
        }
        (prune_history, self.poll_active(ctx, se, &mut active))
    }

    /// The rest of Go `poll`: reconciles the active operations with the
    /// current schema and asks the stores for the progress of the others.
    fn poll_active(
        &self,
        ctx: &tidb_gocontext::Context,
        se: &DdlSession,
        active: &mut BTreeMap<StorageClassTransitionKey, StorageClassTransitionOperation>,
    ) -> Result<(), MysqlError> {
        if active.is_empty() {
            return Ok(());
        }
        let check_ctx = || ctx.err().map_or(Ok(()), |error| Err(MysqlError::unknown(error.to_string())));
        let Some(is) = self.info_cache.as_ref().map(|info_cache| info_cache.get_latest()) else {
            return Err(MysqlError::unknown("latest information schema is unavailable"));
        };
        let latest_schema_version = is.schema_meta_version();
        let mut eligible = Vec::with_capacity(active.len());
        for key in active.keys().copied().collect::<Vec<_>>() {
            check_ctx()?;
            let operation = &active[&key];
            if !storage_class_transition_schema_published(latest_schema_version, operation.status.schema_version) {
                continue;
            }
            let Some((_, table)) = is.table_by_id(key.table_id) else {
                match supersede_storage_class_transition(se, Some(self), operation, Utc::now()) {
                    Ok(_) => {
                        active.remove(&key);
                    }
                    Err(error) => warn("supersede orphaned storage class transition failed", &key.log_fields(&error)),
                }
                continue;
            };
            let table = table.meta().read().clone_like_go();
            if storage_class_transition_targets_exist(&table, operation) {
                eligible.push(key);
                continue;
            }
            // Obsolete physical ranges cannot prove completion, even while the
            // partition topology is changing or reconciliation needs to retry.
            if !storage_class_transition_topology_is_stable(&table) {
                continue;
            }
            match reconcile_storage_class_transition_topology(se, self, &table, operation, latest_schema_version) {
                Ok(()) => {
                    active.remove(&key);
                }
                Err(error) => warn("reconcile storage class transition topology failed", &key.log_fields(&error)),
            }
        }
        self.set_active(active);
        if eligible.is_empty() {
            return Ok(());
        }

        let (_, tikv_stores) =
            tidb_domain_infosync::tiflash_manager::get_tiflash_progress_stores().map_err(MysqlError::unknown)?;
        for key in eligible {
            check_ctx()?;
            let operation = active.get_mut(&key).expect("an eligible operation is active");
            match self.observe(ctx, operation, &tikv_stores) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(error) => {
                    warn("storage class transition status poll failed", &key.log_fields(&error));
                    continue;
                }
            }
            if let Err(error) = complete_storage_class_transition(se, operation) {
                warn("complete storage class transition failed", &key.log_fields(&error));
                continue;
            }
            // A zero-row update means a newer DDL already superseded this row.
            // In both cases this observation is no longer active.
            active.remove(&key);
        }
        self.set_active(active);
        Ok(())
    }

    /// Go `run`: polls on the DDL owner until `ctx` ends.
    pub(crate) fn run(&self, ctx: &tidb_gocontext::Context, session_pool: &dyn DdlSessionPool) {
        let mut next_history_prune = Instant::now() + STORAGE_CLASS_TRANSITION_PRUNE_INTERVAL;
        loop {
            tidb_goruntime::select! {
                recv(ctx.done()) -> _ => break,
                default(STORAGE_CLASS_TRANSITION_POLL_INTERVAL) => {}
            }
            let session = match tidb_ddl_build::session_pool::pooled_session(session_pool) {
                Ok(session) => session,
                Err(error) => {
                    warn(
                        "get session for storage class transition poll failed",
                        &[Field::string("error", error.to_string())],
                    );
                    continue;
                }
            };
            let (history_prune_attempted, polled) =
                self.poll(ctx, &session.session(), Instant::now() >= next_history_prune);
            drop(session);
            if history_prune_attempted {
                next_history_prune = Instant::now() + STORAGE_CLASS_TRANSITION_PRUNE_INTERVAL;
            }
            if let (Err(error), None) = (polled, ctx.err()) {
                warn("storage class transition poll failed", &[Field::string("error", error.to_string())]);
            }
        }
        self.clear();
    }
}

/// Go `pkg/ddl/storage_class_transition_test.go`.
#[cfg(test)]
mod tests {
    use super::*;
    use tidb_infoschema::mock_info_schema_with_schema_ver;
    use tidb_model::engine_attribute::{STORAGE_CLASS_TIER_IA, STORAGE_CLASS_TIER_STANDARD};
    use tidb_goruntime::go_runtime::GoSharedSlice;
    use tidb_model::{GoShared, PartitionDefinition, PartitionInfo, SchemaState};

    const TO_IA: &str = STORAGE_CLASS_DIRECTION_TO_IA;

    fn definitions(definitions: &[(i64, &str, &str)]) -> GoSharedSlice<PartitionDefinition> {
        GoSharedSlice::from_vec(
            definitions
                .iter()
                .map(|(id, name, tier)| PartitionDefinition {
                    id: *id,
                    name: tidb_ast::CiString::new(*name),
                    storage_class_tier: (*tier).to_owned(),
                    ..Default::default()
                })
                .collect(),
        )
    }

    fn partitioned(tier: &str, partitions: &[(i64, &str, &str)]) -> TableInfo {
        TableInfo {
            id: 10,
            name: tidb_ast::CiString::new("orders"),
            storage_class_tier: tier.to_owned(),
            partition: Some(GoShared::new(PartitionInfo { definitions: definitions(partitions), ..Default::default() })),
            ..Default::default()
        }
    }

    fn ids(ids: &[i64]) -> HashSet<i64> {
        ids.iter().copied().collect()
    }

    fn target(physical_id: i64) -> StorageClassTransitionTarget {
        StorageClassTransitionTarget { physical_id, ..Default::default() }
    }

    fn running(partition_id: i64, physical_table_ids: &[i64], schema_version: i64) -> StorageClassTransitionStatus {
        StorageClassTransitionStatus {
            table_id: 10,
            partition_id,
            direction: TO_IA,
            start_time: ts_to_utc(1234),
            physical_table_ids: physical_table_ids.to_vec(),
            schema_version,
            start_ts: 1234,
            ..Default::default()
        }
    }

    fn operation(status: StorageClassTransitionStatus) -> StorageClassTransitionOperation {
        StorageClassTransitionOperation { status, target: STORAGE_CLASS_TIER_IA, targets: Vec::new() }
    }

    #[test]
    fn test_build_storage_class_transition_operations() {
        let ia = STORAGE_CLASS_TIER_IA;
        let table = partitioned("", &[(11, "p0", ia), (12, "p1", ia), (13, "p2", STORAGE_CLASS_TIER_STANDARD)]);
        let operations =
            build_storage_class_transition_operations(&table, &ids(&[11, 12, 13]), 9, 1234, "test", "orders").unwrap();
        let [ia, standard] = operations.as_slice() else { panic!("{operations:?}") };
        assert_eq!((ia.status.direction, ia.status.schema_version), (TO_IA, 9));
        assert_eq!(ia.status.physical_table_ids, [11, 12]);
        assert_eq!((ia.status.partition_id, ia.status.partition_name.as_str()), (0, ""));
        assert_eq!(standard.status.direction, STORAGE_CLASS_DIRECTION_TO_STANDARD);
        assert_eq!(standard.status.physical_table_ids, [13]);
        assert_eq!((standard.status.partition_id, standard.status.partition_name.as_str()), (13, "p2"));
    }

    #[test]
    fn test_storage_class_transition_tracks_partitioned_table_parent() {
        let ia = STORAGE_CLASS_TIER_IA;
        let table = partitioned(ia, &[(11, "p0", ia), (12, "p1", ia)]);
        let operations =
            build_storage_class_transition_operations(&table, &ids(&[10, 11, 12]), 9, 1234, "test", "orders").unwrap();
        let [operation] = operations.as_slice() else { panic!("{operations:?}") };
        assert_eq!(operation.status.physical_table_ids, [10, 11, 12]);
        assert_eq!((operation.status.partition_id, operation.status.partition_name.as_str()), (0, ""));
    }

    #[test]
    fn test_changed_storage_class_physical_ids() {
        let ia = STORAGE_CLASS_TIER_IA;
        let old = snapshot_physical_storage_classes(&partitioned("", &[(11, "p0", ia), (12, "p1", ia)]));
        let current = partitioned("", &[(11, "p0", STORAGE_CLASS_TIER_STANDARD), (12, "p1", ia)]);
        assert_eq!(changed_storage_class_physical_ids(&old, &snapshot_physical_storage_classes(&current)), ids(&[11]));
    }

    #[test]
    fn test_add_current_storage_class_transition_targets_skips_removed_targets() {
        let class = PhysicalStorageClass { target: target(0), tier: String::new() };
        let current = BTreeMap::from([(11, class.clone()), (13, class)]);
        let mut physical_ids = ids(&[13]);
        add_current_storage_class_transition_targets(&mut physical_ids, &current, &[target(11), target(12)]);
        assert_eq!(physical_ids, ids(&[11, 13]));
    }

    #[test]
    fn test_storage_class_transition_completes_on_one_full_observation() {
        let mut status = StorageClassTransitionStatus::default();
        assert!(!update_storage_class_transition_progress(&mut status, 0, 0, false));
        assert!(!status.progress_valid);

        // An unobserved 0/0 target must not be hidden by another target's 3/3.
        assert!(!update_storage_class_transition_progress(&mut status, 3, 3, false));
        assert!(!status.progress_valid);
        assert_eq!((status.completed_replicas, status.total_replicas), (3, 3));

        assert!(!update_storage_class_transition_progress(&mut status, 1, 2, true));
        assert!(status.progress_valid);
        assert_eq!(status.progress, 0.5);

        assert!(update_storage_class_transition_progress(&mut status, 2, 2, true));
        assert_eq!(status.progress, 1.0);
    }

    #[test]
    fn test_storage_class_transition_cache_keeps_last_observation() {
        let operation = operation(running(0, &[11, 12], 9));
        let key = operation.key();
        let observed = StorageClassTransitionStatus {
            total_replicas: 4,
            completed_replicas: 3,
            progress: 0.75,
            progress_valid: true,
            status_valid: true,
            ..operation.status.clone()
        };
        let manager = StorageClassTransitionManager::default();
        manager.write().observed.insert(key, observed.clone());

        manager.set_active(&BTreeMap::from([(key, operation.clone())]));
        let transition = manager.snapshot().remove(0);
        assert!(transition.status_valid);
        assert_eq!((transition.total_replicas, transition.completed_replicas, transition.progress), (4, 3, 0.75));

        assert_eq!(manager.cached_observation(&operation), Some(observed.clone()));
        let changes: [(&str, fn(&mut StorageClassTransitionStatus)); 7] = [
            ("table", |status| status.table_id += 1),
            ("start TSO", |status| status.start_ts += 1),
            ("direction", |status| status.direction = STORAGE_CLASS_DIRECTION_TO_STANDARD),
            ("schema version", |status| status.schema_version += 1),
            ("partition", |status| status.partition_id += 1),
            ("start time", |status| status.start_time += chrono::Duration::nanoseconds(1)),
            ("physical targets", |status| status.physical_table_ids = vec![11, 13]),
        ];
        for (name, change) in changes {
            let mut other = operation.clone();
            change(&mut other.status);
            assert_eq!(manager.cached_observation(&other), None, "{name}");
        }

        let observe = |observed: &StorageClassTransitionStatus| manager.write().observed.insert(key, observed.clone());
        observe(&StorageClassTransitionStatus { status_valid: false, ..observed.clone() });
        assert_eq!(manager.cached_observation(&operation), None);

        // A successful 0/0 observation is distinct from an unknown observation.
        let zero = StorageClassTransitionStatus {
            total_replicas: 0,
            completed_replicas: 0,
            progress: 0.0,
            progress_valid: false,
            ..observed
        };
        observe(&zero);
        assert_eq!(manager.cached_observation(&operation), Some(zero));

        manager.clear();
        assert_eq!(manager.cached_observation(&operation), None);
    }

    #[test]
    fn test_storage_class_transition_statuses_use_current_names() {
        let mut table = partitioned("", &[(11, "renamed_p0", "")]);
        table.name = tidb_ast::CiString::new("renamed_orders");
        let info_cache = InfoCache::new(mock_info_schema_with_schema_ver(&[&table], 10));
        let manager = StorageClassTransitionManager::new(Some(Arc::new(info_cache)));
        let activate = |status: StorageClassTransitionStatus| {
            let operation = operation(status);
            manager.set_active(&BTreeMap::from([(operation.key(), operation)]));
        };
        activate(StorageClassTransitionStatus {
            table_schema: "old_schema".to_owned(),
            table_name: "old_orders".to_owned(),
            partition_name: "old_p0".to_owned(),
            ..running(11, &[11], 10)
        });
        let names = |status: &StorageClassTransitionStatus| {
            [status.table_schema.clone(), status.table_name.clone(), status.partition_name.clone()]
        };
        assert_eq!(names(&manager.storage_class_transition_statuses()[0]), ["test", "renamed_orders", "renamed_p0"]);
        assert_eq!(names(&manager.snapshot()[0]), ["old_schema", "old_orders", "old_p0"]);

        // Do not expose stale names when a stable identity cannot be resolved
        // from the current InfoSchema.
        activate(running(12, &[], 10));
        assert_eq!(manager.storage_class_transition_statuses(), []);
        activate(running(11, &[], 11));
        assert_eq!(manager.storage_class_transition_statuses(), []);
        assert!(!storage_class_transition_schema_published(10, 11));
        assert!(storage_class_transition_schema_published(11, 11));
    }

    #[test]
    fn test_validate_storage_class_transition_targets() {
        assert!(validate_storage_class_transition_targets(&[]).is_err());
        assert!(validate_storage_class_transition_targets(&[target(0)]).is_err());
        assert!(validate_storage_class_transition_targets(&[target(1), target(1)]).is_err());
        assert!(validate_storage_class_transition_targets(&[target(1), target(2)]).is_ok());
    }

    #[test]
    fn test_storage_class_transition_targets_exist() {
        let (ia, standard) = (STORAGE_CLASS_TIER_IA, STORAGE_CLASS_TIER_STANDARD);
        let mut operation = operation(StorageClassTransitionStatus::default());
        operation.targets = vec![target(11), target(12)];
        let table = partitioned(ia, &[(11, "p0", ia), (12, "p1", ia), (13, "p2", standard)]);
        assert!(storage_class_transition_targets_exist(&table, &operation));

        let table = partitioned(ia, &[(11, "p0", ia), (14, "p1", ia), (13, "p2", standard)]);
        assert!(!storage_class_transition_targets_exist(&table, &operation));
        let replacements = |operation: &StorageClassTransitionOperation, claimed: &[i64]| {
            replacement_storage_class_transition_physical_ids(&table, operation, &ids(claimed))
        };
        assert_eq!(replacements(&operation, &[]), ids(&[11, 14]));
        assert_eq!(replacements(&operation, &[14]), ids(&[11]));

        operation.targets.push(target(table.id));
        assert_eq!(replacements(&operation, &[]), ids(&[10, 11, 14]));
        table.partition.as_ref().unwrap().write().ddl_state = SchemaState::WRITE_ONLY;
        assert!(!storage_class_transition_topology_is_stable(&table));
    }
}
