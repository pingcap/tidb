// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Writing the catalog: `CREATE`/`DROP` for databases, tables and indexes,
//! planned as one set of meta-key mutations over one snapshot.
//!
//! Go source of truth for every published schema is the DDL worker's meta
//! mutation:
//!
//! * `pkg/meta/meta.go` `GenGlobalIDs` — `Inc(NextGlobalID, n)` returns the new
//!   maximum, and the allocated IDs are `old+1 ..= new`. The key holds the max
//!   USED id, so a fresh allocation is always `read + n`.
//! * `pkg/ddl/create_table.go` `createTable` — the new `TableInfo` is stamped
//!   `StatePublic` with `UpdateTS = metaMut.StartTS`, then `CreateTableOrView`
//!   writes it as the `Table:<id>` field of the `DB:<dbID>` hash.
//! * `pkg/ddl/schema_version.go` `updateSchemaVersion` — `GenSchemaVersion`
//!   (`Inc(SchemaVersionKey, 1)`) then `SetSchemaDiff` writes `Diff:<version>`
//!   describing exactly what that version changed.
//!
//! DDL actions follow Go's durable path: submission first inserts the full
//! job envelope in `mysql.tidb_ddl_job`, each owner transaction reloads that
//! envelope and publishes one state transition, and terminal handling moves
//! the job to both Go history stores.
//!
//! Go's executor methods (`crate::executor`) admit statements and call the
//! typed job builders here.

use tidb_ddl_build::plan_error::{unknown_ddl_job_error, DdlPlanError};
use tidb_ddl_build::session_context::DdlSessionContext;
use tidb_ddl_build::index::{add_index_column_flag, set_global_index_version};
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use tidb_ast::CiString;
use tidb_ast::{
    AlterTableStmt, CreateIndexStmt, CreateTableStmt, DatabaseOption,
    IndexConstraintDefinition, IndexConstraintKind,
};
use tidb_datatype::{Datum, FieldType, FieldTypeCode, FieldTypeFlags};
use tidb_ddl_notifier::SchemaChangeEvent;
use tidb_mysql::errors::FormatArg;
use tidb_terror::TerrorError;
use tidb_hack::GoCaseCompare;
use tidb_meta::{key, value};
use tidb_model::action_type::ActionType;
use tidb_model::db::DBInfo;
use tidb_model::index::{IndexInfo};
use tidb_model::partition::{PartitionDefinition, PartitionInfo};
use tidb_model::schema_diff::{AffectedOption, SchemaDiff};
use tidb_model::schema_state::SchemaState;
use tidb_model::table_info::TableInfo;
use tidb_model::{get_job_ver_in_use, AddCheckConstraintArgs, CheckConstraintArgs, GoField, GoShared, GoSharedPointerSlice, HistoryInfo, Job, JobArgsValue, JobState, TraceInfo};
use tidb_goruntime::go_runtime::GoSharedSlice;
use tidb_kv::transaction::BufferMutation;

use crate::job_txn::{job_meta_error, JobMeta, JobTxn};
use tidb_infoschema::cluster_catalog::{load_info_schema, MetaSnapshot};
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_context::WarningLevel;
use tidb_hack::GoToLower;
use tidb_ddl_build::column_types::resolve_charset_collation;

use tidb_ddl_build::table_info_build::DdlAdmissionError;



/// One column sub-action of a multi-action `ALTER TABLE`.
/// A vector, inverted (columnar) or full-text index as Go
/// `createColumnarIndex` receives it: the statement's name, key parts and
/// index option, checked against the stored table by the plan.
#[derive(Clone, Debug)]
pub struct ColumnarIndexSpec {
    /// Go `indexName`; empty is anonymous.
    pub index_name: String,
    /// Go `indexPartSpecifications`.
    pub parts: Vec<tidb_ast::IndexPart>,
    /// Go `indexOption`, its `Tp` as `checkIndexGrammar` leaves it.
    pub option: tidb_ast::IndexOption,
}

/// The session a DDL statement runs in (Go's `sessionctx.Context` as
/// `pkg/ddl` reads it), shared by the jobs the statement builds.
pub type DdlContext = std::sync::Arc<dyn DdlSessionContext>;

/// A reorganization's failure as the job's error: its own Go identity when
/// it carried one, else [`checked_refusal`]'s code table.
pub(crate) fn reorg_failure(
    code: u16,
    message: &str,
    identity: Option<tidb_terror::TerrorIdentity>,
) -> DdlPlanError {
    match identity {
        Some(identity) => DdlPlanError::from(tidb_terror::TerrorError::synthesize(
            identity.class(),
            identity.code(),
            message.to_owned(),
        )),
        None => checked_refusal(code, message.to_owned()),
    }
}

/// The Go error one of the reorganization's own checks raises under `code`; any
/// other number stays a plain refusal.
fn checked_refusal(code: u16, message: impl Into<String>) -> DdlPlanError {
    use tidb_table::table_errors as table;
    use tidb_kv::kv_errors as kv;
    use tidb_datatype::types_errors as types;
    let proto: Option<&'static TerrorError> = match code {
        1062 => Some(&kv::ERR_KEY_EXISTS),
        1048 => Some(&table::ERR_COLUMN_CANT_NULL),
        1264 => Some(&types::ERR_WARN_DATA_OUT_OF_RANGE),
        1265 => Some(&types::ERR_TRUNCATED),
        1292 => Some(&types::ERR_TRUNCATED_WRONG_VAL),
        1366 => Some(&table::ERR_TRUNCATED_WRONG_VALUE_FOR_FIELD),
        1406 => Some(&types::ERR_DATA_TOO_LONG),
        1690 => Some(&types::ERR_OVERFLOW),
        1365 => Some(&tidb_expr::expression_errors::ERR_DIVISION_BY_ZERO),
        1451 => Some(&tidb_plannererrors::ERR_ROW_IS_REFERENCED2),
        1452 => Some(&tidb_dbterror::ERR_NO_REFERENCED_ROW2),
        3819 => Some(&tidb_dbterror::ERR_CHECK_CONSTRAINT_IS_VIOLATED),
        3903 => Some(&tidb_expr::expression_errors::ERR_INVALID_JSON_FOR_FUNC_INDEX),
        _ => None,
    };
    match proto {
        Some(proto) => coded_refusal(proto, message),
        None => DdlPlanError::from_mysql_error(tidb_terror::MysqlError::sql_error(code, message)),
    }
}

fn coded_refusal(proto: &'static TerrorError, message: impl Into<String>) -> DdlPlanError {
    DdlPlanError::Admission(DdlAdmissionError::from_terror(
        &proto.gen_with_stack(message.into()),
    ))
}

/// A statement's `[schema.]name` as `(schema, name)`, the schema defaulting
/// to `default_schema` (Go `preprocess`'s `handleTableName`).
pub fn split_name(
    path: &[tidb_ast::Name],
    default_schema: &str,
    what: &str,
) -> Result<(String, String), DdlAdmissionError> {
    match path {
        // Go `preprocess.go handleTableName`, the ONE pass every statement's
        // table names go through:
        //
        //     if tn.Schema.L == "" {
        //         currentDB := p.sctx.GetSessionVars().CurrentDB
        //         if currentDB == "" { p.err = ErrNoDB; return }
        //         tn.Schema = ast.NewCIStr(currentDB)
        //     }
        //
        // The refusal comes BEFORE the `inCreateOrDropTable` handling there,
        // so `CREATE` is not exempt. Filling an EMPTY schema in instead left
        // this tier looking a table up in the database called `""`, which
        // answered `1049 Unknown database ''` where TiDB answers 1046 -- and
        // on a node that defaulted its sessions into `test`, the same
        // statement had silently created the table in the wrong schema.
        [object] if default_schema.is_empty() => Err(DdlAdmissionError::from_terror(
            &tidb_plannererrors::ERR_NO_DB.gen_with_stack_by_args(&[]),
        )),
        [object] => Ok((default_schema.to_owned(), object.to_string())),
        [schema, object] => Ok((schema.to_string(), object.to_string())),
        _ => Err(DdlAdmissionError::plain(format!(
            "{what} name `{}` is not a `[schema.]name` path",
            path.join(".")
        ))),
    }
}

/// One worker transaction decoded from a persisted active DDL job.
#[derive(Clone, Debug)]
pub struct PersistedDdlJobStep {
    /// The job as the step left it, which Go's `afterWaitSchemaSynced`
    /// call receives once the step's schema version is synchronized.
    pub job: Box<tidb_model::Job>,
    /// SessionExtendedInfoSchema and active-job mutations committed atomically by the worker.
    pub write: DdlWrite,
    /// Whether this transaction removes the job from the active table.
    pub terminal: bool,
    /// Action error for the worker's post-commit retry policy. SQL results
    /// come from durable history, not this step's return value.
    pub run_error: Option<DdlPlanError>,
    /// Error count saved in this checkpoint, including the current action.
    pub error_count: i64,
}

// Action handlers only plan metadata and update the in-memory job. The worker
// owns durable queue updates and cancellation. A handled rollback error may
// accompany metadata that Go deliberately keeps rather than resetting.
struct PersistedDdlActionStep {
    write: DdlWrite,
    update_raw_args: bool,
    run_error: Option<DdlPlanError>,
    /// A reorganization the owner must run before the job moves on; the
    /// step then commits nothing.
    reorg: Option<add_index::AddIndexReorg>,
}

/// The note Go's placement handlers append under `tidb_placement_mode =
/// 'IGNORE'` (`checkIgnorePlacementDDL`, `handleXxxPlacement`).
pub(crate) const PLACEMENT_IGNORED: &str = "Placement is ignored when TIDB_PLACEMENT_MODE is 'IGNORE'";

/// Go's `if tblInfo.TableCacheStatusType != model.TableCacheStatusDisable`.
fn check_not_cached(table: &TableInfo, operation: &str) -> Result<(), TerrorError> {
    if table.table_cache_status_type != tidb_model::TableCacheStatusType::DISABLE {
        return Err(tidb_dbterror::ERR_OPT_ON_CACHE_TABLE.gen_with_stack_by_args(&[operation.into()]));
    }
    Ok(())
}

/// Schema acknowledgements belong to one owner run, like Go jobContext. A new
/// owner starts without acknowledgements and recovers durable schema state.
#[derive(Clone, Debug)]
pub struct DdlJobSchemaState {
    /// Go `deliveryJob`'s `jobW`, refreshed by the scheduler between steps.
    pub delivered_job: tidb_model::JobW,
    /// Go IsMDLEnabled, including the next-generation kernel override.
    pub mdl_enabled: bool,
    /// Last version acknowledged by this owner run.
    pub synced_version: Option<i64>,
    /// Version committed by this run that still needs acknowledgement.
    pub pending_version: Option<i64>,
    /// The reorganizations and checks this owner run finished since the
    /// job's last committed step, oldest first (Go `reorgCtx.doneCh`, and the
    /// checks Go runs inside the step: a multi-schema step that publishes
    /// every sub-job needs each one's); a new owner reruns them.
    pub reorg: Vec<add_index::ReorgOutcome>,
    /// What a step reaches through Go's `*worker` (its session pool and
    /// store snapshots), which RECOVER needs. Bootstrap and tests supply
    /// the same session pool as ordinary delivery.
    pub worker: DdlStepWorker,
    /// The statement kv context of the step's transaction, which Go's
    /// `prepareTxn` tags with the job's SQL (`kv.ResourceGroupTagger`).
    /// `None` for a run without a transaction of its own.
    pub step_kv_context: Option<tidb_kv::StatementKvContextCell>,
    /// The keyspace of the store the step runs on, whose name the step's
    /// resource-group tags carry (design §6.1). `None` for a run without a
    /// store of its own, which tags the process's configured keyspace.
    pub keyspace: Option<std::sync::Arc<tidb_keyspace::KeyspaceContext>>,
    /// The vardef values of the keyspace the DDL serves (design §6.3), which
    /// the step reads; `None` for a DDL without a domain (the process
    /// statics).
    pub vardef: Option<std::sync::Arc<tidb_vardef::VardefSnapshot>>,
    /// Go `jobContext.infoCache`: the schema a step reads beside its job's
    /// own schemas, which it reads from meta (`jobCtx.metaMut`). `None` reads
    /// the whole schema from the snapshot.
    pub info_cache: Option<std::sync::Arc<tidb_infoschema_issyncer::catalog_watch::InfoCache>>,
    /// Go `stepOutcome.panicked` of the step that ran last: the job waits
    /// before its next step, whether or not this one could be saved.
    pub(crate) step_panicked: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// When the step began, for Go's `DDLWorkerHistogram`.
    pub(crate) step_started: std::time::Instant,
}

impl DdlJobSchemaState {
    /// Go `jobScheduler.deliveryJob`: start an owner run with its job and worker.
    pub fn new(mdl_enabled: bool, delivered_job: tidb_model::JobW, worker: DdlStepWorker) -> Self {
        Self {
            delivered_job,
            mdl_enabled,
            synced_version: None,
            pending_version: None,
            reorg: Vec::new(),
            worker,
            step_kv_context: None,
            keyspace: None,
            vardef: None,
            info_cache: None,
            step_panicked: Default::default(),
            step_started: std::time::Instant::now(),
        }
    }
}

/// A persisted job cannot advance while its previous schema publication is
/// unacknowledged. Go's scheduler recovers this barrier before calling a worker.
#[derive(Clone, Debug)]
pub enum PersistedDdlJobPlan {
    /// Release the worker without finishing the job or rewriting its row.
    Paused,
    /// Resume schema synchronization before another action or history write.
    SchemaSync {
        /// Committed version, or the latest nonempty diff on non-MDL recovery.
        version: i64,
        /// MDL-only durable table scope to clean after acknowledgement.
        mdl_info: Option<MdlInfoUpdate>,
        /// Non-MDL recovery republishes the latest version before waiting.
        publish_version: bool,
        /// The job as its last step left it, which Go's
        /// `afterWaitSchemaSynced` call receives.
        job: Box<tidb_model::Job>,
    },
    /// One action or history transaction, planned from the current active row.
    Step(PersistedDdlJobStep),
    /// A reorganization the owner runs in its own transactions before it
    /// plans the job again (Go `runReorgJob`).
    Reorg(add_index::AddIndexReorg),
}

mod action_spec;
pub mod add_column;
pub mod add_index;
pub(crate) mod analyze;
pub mod alter_table;
mod column;
mod constraint;
pub mod create_table;
pub mod drop_column;
pub mod drop_index;
pub mod drop_object;
mod ddl_algorithm;
mod engine_attribute;
pub mod exchange_partition;
pub mod foreign_key;
mod generated_column;
mod index;
mod job_worker;
pub mod modify_column;
pub mod multi_schema;
pub mod partition;
pub mod flashback_cluster;
pub mod masking_policy;
pub mod materialized_view;
pub mod placement_policy;
pub mod rename_table;
pub(crate) mod step_savepoint;
pub mod repair_table;
pub mod reorganize_partition;
pub mod resource_group;
pub mod schema;
mod schema_version;
pub mod sequence;
mod table;
pub mod table_lock;
pub mod table_mode;
pub mod truncate;
mod ttl;
mod rollingback;
pub use job_worker::transit_one_job_step;
use schema_version::{set_schema_diff_for_multi_infos, update_schema_version};
pub(crate) mod recover_table;
pub use recover_table::{
    get_drop_or_truncate_table_info_from_jobs_by_store, get_gc_safe_point, get_recover_snapshot_ts, DdlStepWorker,
    SnapshotMetaAt,
};

/// Go `transitOneJobStepAndWaitSync`: recover the schema barrier before
/// entering `worker.transitOneJobStep` and opening its transaction.
pub fn schema_sync_before_step<S: MetaSnapshot>(
    snapshot: &mut S,
    schema_state: &DdlJobSchemaState,
    job: &tidb_model::Job,
) -> Result<Option<PersistedDdlJobPlan>, DdlPlanError> {
    // Go's barrier reads no schema at the step's snapshot.
    let active = tidb_ddl_systable::ddl_job_table::ActiveDdlJob::from_job(job.clone());
    recover_schema_before_step(snapshot, &active, schema_state, true).map(|(_, sync)| sync)
}

fn recover_schema_before_step<S: MetaSnapshot>(
    snapshot: &mut S,
    active: &tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    schema_state: &DdlJobSchemaState,
    check_barrier: bool,
) -> Result<(Option<MdlInfoUpdate>, Option<PersistedDdlJobPlan>), DdlPlanError> {
    let ddl_job_id = active.job.id;
    let mdl_info = if schema_state.mdl_enabled {
        let info = MdlInfoUpdate {
            omit_owner_id: tidb_metadef::is_system_related_db(&active.job.schema_name.to_string().go_to_lower()),
        };
        if !check_barrier { return Ok((Some(info), None)); }
        // Go `sysTblMgr.GetMDLVer` on the scheduler's session pool.
        let pool = schema_state.worker.sess_pool.sess_pool().ok_or_else(||
            DdlPlanError::Encode("the DDL session pool has no sessions".to_owned()))?;
        let mdl_ver = tidb_ddl_systable::Manager::get_mdl_ver(
            &tidb_ddl_systable::SystemTableManager::new(pool), ddl_job_id,
        );
        match mdl_ver {
            Ok(version) if Some(version) != schema_state.synced_version => {
                return Ok((None, Some(PersistedDdlJobPlan::SchemaSync {
                    version,
                    mdl_info: Some(info),
                    publish_version: false,
                    job: Box::new(active.job.clone()),
                })));
            }
            Ok(_) => {}
            Err(tidb_ddl_systable::SystemTableManagerError::NotFound) => {}
            Err(error) => {
                tidb_ddl_logutil::ddl_logger()
                    .with_fields(&[tidb_log::Field::new("jobID", tidb_log::Value::I64(ddl_job_id))])
                    .warn("check MDL info failed", &[tidb_logutil::zap_error(&error)]);
                return Err(DdlPlanError::Encode(error.to_string()));
            }
        }
        Some(info)
    } else {
        if !check_barrier { return Ok((None, None)); }
        // Go waitVersionSyncedWithoutMDL recovers from a fresh snapshot, not
        // from an MDL row or merely the job's possibly older LastSchemaVersion.
        let can_sync = matches!(
            active.job.state,
            JobState::RUNNING | JobState::ROLLINGBACK | JobState::DONE | JobState::ROLLBACK_DONE
        );
        if can_sync {
            if let Some(version) = schema_state.pending_version {
                return Ok((None, Some(PersistedDdlJobPlan::SchemaSync {
                    version,
                    mdl_info: None,
                    publish_version: false,
                    job: Box::new(active.job.clone()),
                })));
            }
            if schema_state.synced_version.is_none() && active.job.last_schema_version > 0 {
                // Go `waitVersionSyncedWithoutMDL`: the fresh snapshot's
                // `GetSchemaVersionWithNonEmptyDiff`.
                let version =
                    tidb_infoschema_issyncer::catalog_reload::get_schema_version_with_non_empty_diff(snapshot)?;
                if version > 0 {
                    return Ok((None, Some(PersistedDdlJobPlan::SchemaSync {
                        version,
                        mdl_info: None,
                        publish_version: true,
                        job: Box::new(active.job.clone()),
                    })));
                }
            }
        }
        None
    };
    Ok((mdl_info, None))
}

/// Go `jobCtx.logger`: `DDLLogger().With(zap.Int64("jobID", jobID))`.
pub(crate) fn job_logger(job_id: i64) -> tidb_log::Logger {
    tidb_ddl_logutil::ddl_logger()
        .with_fields(&[tidb_log::Field::new("jobID", tidb_log::Value::I64(job_id))])
}

pub(crate) use tidb_ddl_jobsubmit::wrap_key_2_string;

/// Go's `afterUpdateJobToTable` call-failpoint: the job and the error of its
/// row update, which the test may replace (Go `job, &err`).
pub type AfterUpdateJobToTable = dyn Fn(&Job, &mut Option<DdlPlanError>) + Send + Sync;

/// Go `failpoint.InjectCall("modifyColumnTypeWithData", job, args)`'s
/// function.
pub type ModifyColumnTypeWithData = dyn Fn(&Job, &tidb_model::ModifyColumnArgs) + Send + Sync;

/// Go `failpoint.InjectCall("afterGetSchemaAndTableByIdent", ctx)`'s
/// function: the statement's session.
pub type AfterGetSchemaAndTableByIdent = dyn Fn(&dyn DdlSessionContext) + Send + Sync;

/// Go `failpoint.InjectCall("analyzeTableDone", job)`'s function.
pub type AnalyzeTableDone = dyn Fn(&Job) + Send + Sync;

// Action handlers select cancellation; the shared worker records this fresh
// error, discards action writes, and finalizes the job in the same transaction.
/// Go's wrapping of a `createTable` affinity failure.
const CREATE_TABLE_AFFINITY_ERROR: &str = "failed to create table affinity groups in PD";

/// A PD-side step of a job that failed -- an affinity group definition it
/// cannot build, or a label-rule read -- as Go's `errors.Errorf` /
/// `errors.Wrapf`, wrapped by its caller when it wraps one. The info
/// syncer's `ErrHTTPServiceError` stays that coded error: Go reports a
/// wrapped error by its cause.
fn pd_step_error(context: Option<&str>, error: String) -> DdlPlanError {
    if let Some(coded) = tidb_domain_infosync::pd_http::http_service_error(&error) {
        return DdlPlanError::Source(coded);
    }
    DdlPlanError::Admission(DdlAdmissionError::plain(match context {
            Some(context) => format!("{context}: {error}"),
            None => error,
        },
    ))
}

/// What a job step on a multi-keyspace node does with a PD write its action
/// makes directly (TiFlash rules, TiFlash schema sync, affinity groups): set around the
/// action by [`plan_persisted_ddl_job_step`] (design §10 phase 2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StepPdWrites {
    /// A single-keyspace node: the write is made.
    Allow,
    /// The step can still be cancelled: the write refuses the step.
    Refuse,
    /// The step is past its cancel point: the write is skipped.
    Skip,
}

tidb_goruntime::goroutine_local! {
    static STEP_PD_WRITES: std::cell::Cell<StepPdWrites> = const { std::cell::Cell::new(StepPdWrites::Allow) };
}

/// The 1235 a multi-keyspace node answers for `feature`.
fn multi_keyspace_refusal(feature: &str) -> DdlPlanError {
    DdlPlanError::Source(tidb_plannererrors::ERR_NOT_SUPPORTED_YET.gen_with_stack_by_args(&[
        format!("{feature} on a multi-keyspace node").into(),
    ]))
}

/// Whether `error` is a step's [`multi_keyspace_refusal`].
fn is_multi_keyspace_refusal(error: &DdlPlanError) -> bool {
    error.equal(&tidb_plannererrors::ERR_NOT_SUPPORTED_YET) && error.to_string().ends_with("on a multi-keyspace node'")
}

/// Gate for a PD write a job step's action makes itself: `Ok(true)` to
/// make it, `Ok(false)` to skip it, or the step's refusal.
pub(crate) fn step_pd_write(feature: &str) -> Result<bool, DdlPlanError> {
    match STEP_PD_WRITES.with(std::cell::Cell::get) {
        StepPdWrites::Allow => Ok(true),
        StepPdWrites::Skip => {
            tidb_ddl_logutil::ddl_logger().warn(
                "multi-keyspace node skips a DDL step's PD writes",
                &[tidb_log::Field::new("feature", tidb_log::Value::Str(feature.to_owned()))],
            );
            Ok(false)
        }
        StepPdWrites::Refuse => Err(multi_keyspace_refusal(feature)),
    }
}

/// Go `infosync.ConfigureTiFlashPDForTable` in a job step; a PD refusal is
/// the step's error.
pub(crate) fn configure_tiflash_pd_for_table(id: i64, count: u64, labels: &[String]) -> Result<(), DdlPlanError> {
    tidb_domain_infosync::info_syncer::configure_tiflash_pd_for_table(id, count, labels)
        .map_err(|error| pd_step_error(None, error))
}

/// Go `infosync.ConfigureTiFlashPDForPartitions` in a job step.
pub(crate) fn configure_tiflash_pd_for_partitions(
    accel: bool,
    definitions: &[tidb_model::PartitionDefinition],
    count: u64,
    labels: &[String],
    table_id: i64,
) -> Result<(), DdlPlanError> {
    let ids: Vec<i64> = definitions.iter().map(|definition| definition.id).collect();
    tidb_domain_infosync::info_syncer::configure_tiflash_pd_for_partitions(accel, &ids, count, labels, table_id)
        .map_err(|error| pd_step_error(None, error))
}

/// A table's TiFlash replica count and location labels.
pub(crate) fn tiflash_replica_spec(info: &TableInfo) -> Option<(u64, Vec<String>)> {
    info.tiflash_replica.as_ref().map(|replica| {
        let replica = replica.read();
        (replica.count, replica.location_labels.iter().cloned().collect())
    })
}

fn cancel_ddl_job(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    error: impl Into<DdlPlanError>,
) -> DdlPlanError {
    active.job.state = JobState::CANCELLED;
    error.into()
}

/// A step's write that changes `mutations` and nothing a schema version
/// publishes.
#[must_use]
pub fn job_only_write(ddl_job_id: i64, mutations: Vec<BufferMutation>) -> DdlWrite {
    DdlWrite {
        ddl_job_id,
        mutations,
        schema_version: 0,
        diff: SchemaDiff::default(),
        created_id: None,
        mdl_info_update: None,
        label_rules: Vec::new(),
        warnings: Vec::new(),
        placement_bundles: Vec::new(),
        resource_group_update: None,
    }
}

fn job_control_step(job: &Job) -> PersistedDdlActionStep {
    PersistedDdlActionStep {
        write: job_only_write(job.id, Vec::new()),
        update_raw_args: false,
        run_error: None,
        reorg: None,
    }
}

fn cancelled_ddl_job(active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob) -> DdlPlanError {
    cancel_ddl_job(
        active,
        DdlPlanError::from(
            tidb_dbterror::ERR_CANCELLED_DDL_JOB
                .generate(tidb_errno::errname::ErrCancelledDDLJob.raw),
        ),
    )
}

// Go GetTableInfoAndCancelFaultJob/checkTableExistAndCancelNonExistJob over
// `jobCtx.metaMut`. Keep the same object checks on forward CHECK and
// cancellation paths.
/// One catalog change's complete write set.
#[derive(Clone, Debug)]
pub struct DdlWrite {
    /// Go `model.Job.ID`, allocated after IDs owned by the job.
    pub ddl_job_id: i64,
    /// Every meta-key mutation, in a deterministic order.
    pub mutations: Vec<BufferMutation>,
    /// The schema version this change produces.
    pub schema_version: i64,
    /// The diff stored under `Diff:<schema_version>`.
    pub diff: SchemaDiff,
    /// The object the change created, if it created one.
    pub created_id: Option<i64>,
    /// The `mysql.tidb_mdl_info` row that must be replaced atomically with
    /// this schema phase before the owner waits for acknowledgements.
    pub mdl_info_update: Option<MdlInfoUpdate>,
    /// The region-label rule writes the job step makes (Go
    /// `infosync.PutLabelRule` / `UpdateLabelRules`), in order, delivered
    /// to the node's label manager before the commit and failing the change.
    pub label_rules: Vec<LabelRuleStep>,
    /// The warnings the change raises, if any.
    ///
    /// Go carries these as `job.Warning` (and, for the same adjustments made
    /// at admission time, `StmtCtx.AppendWarning`); the client reads them
    /// back with `SHOW WARNINGS`. A change that silently did something other
    /// than what was written would otherwise look like it did exactly what
    /// was written.
    pub warnings: Vec<tidb_context::SqlWarn>,
    /// The placement rule bundles PD has to be told about before this change
    /// becomes visible.
    ///
    /// Go sends these inside the DDL job, BEFORE the schema version is
    /// published, and fails the job when PD refuses
    /// (`PutRuleBundlesWithDefaultRetry`). The transactional analogue is to
    /// deliver before the commit and abort the statement on failure: a
    /// catalog that claims placement PD never accepted is a table whose rows
    /// live somewhere other than where it says they do.
    pub placement_bundles: Vec<tidb_placement::Bundle>,
    /// The resource-manager write a resource-group job makes before its
    /// version is published (Go `infosync.AddResourceGroup` and its
    /// siblings), failing the change when it fails.
    pub resource_group_update: Option<ResourceGroupUpdate>,
}

/// Go's `infosync` resource-group writes from the resource-group jobs.
#[derive(Clone, Debug)]
pub enum ResourceGroupUpdate {
    /// `onCreateResourceGroup`'s `infosync.AddResourceGroup`.
    Add(Box<tidb_proto::resource_manager::ResourceGroup>),
    /// `onAlterResourceGroup`'s `infosync.ModifyResourceGroup`.
    Modify(Box<tidb_proto::resource_manager::ResourceGroup>),
    /// `onDropResourceGroup`'s `infosync.DeleteResourceGroup`.
    Delete(String),
}

impl ResourceGroupUpdate {
    /// The group the write names.
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Add(group) | Self::Modify(group) => &group.name,
            Self::Delete(name) => name,
        }
    }

    /// Makes the write; the error is the job's.
    pub fn apply(&self) -> Result<(), String> {
        match self {
            Self::Add(group) => {
                let added = tidb_domain_infosync::info_syncer::add_resource_group((**group).clone());
                if let Err(error) = &added {
                    tidb_ddl_logutil::ddl_logger().warn(
                        "create resource group failed",
                        &[tidb_log::Field::string("group-name", group.name.as_str()), tidb_logutil::zap_error(error)],
                    );
                }
                match added {
                    // Go: TiDB adds the default group when it bootstraps, so a
                    // keyspace-mode TiDB skips that one's "already exists".
                    Err(error)
                        if error.contains("already exists")
                            && group.name == tidb_model::DEFAULT_RESOURCE_GROUP_NAME =>
                    {
                        Ok(())
                    }
                    added => added,
                }
            }
            Self::Modify(group) => tidb_domain_infosync::info_syncer::modify_resource_group((**group).clone())
                .inspect_err(|error| {
                    tidb_ddl_logutil::ddl_logger()
                        .warn("update resource group failed", &[tidb_logutil::zap_error(error)]);
                }),
            Self::Delete(name) => tidb_domain_infosync::info_syncer::delete_resource_group(name),
        }
    }
}

/// Go `checkExchangePartitionRecordValidation` expressed as a data obligation
/// on the final metadata write.
#[derive(Clone, Debug)]
pub struct ExchangePartitionValidation {
    /// Partitioned table before the physical-ID swap (Go `ptbl`).
    pub partitioned: Box<TableInfo>,
    /// Standalone table whose existing rows must all fit the partition (Go
    /// `ntbl`).
    pub standalone: Box<TableInfo>,
    /// Go `pschemaName`: the partitioned table's database, lowercase.
    pub partitioned_schema: String,
    /// Go `nschemaName`: the standalone table's database, lowercase.
    pub standalone_schema: String,
    /// Go `partitionName`.
    pub partition_name: String,
    /// Go `vardef.EnableCheckConstraint`: whether each table's writable
    /// CHECK constraints are applied to the other's rows.
    pub check_constraints: bool,
}

/// One Go `registerMDLInfo` replacement associated with a committed CHECK
/// schema phase.
#[derive(Clone, Debug)]
pub struct MdlInfoUpdate {
    /// System-table upgrades must not depend on the owner_id column.
    pub omit_owner_id: bool,
}

impl MdlInfoUpdate {
    /// Go `registerMDLInfo` on the step's session: the job's `table_ids`
    /// read back from `mysql.tidb_ddl_job`, then `replace into
    /// mysql.tidb_mdl_info` (without `owner_id` for a system database).
    ///
    /// # Errors
    ///
    /// A statement's error, or Go's "can't find ddl job" for a missing row.
    pub fn register(
        &self,
        session: &crate::job_txn::StepSession,
        start_ts: u64,
        ddl_job_id: i64,
        schema_version: i64,
        owner_id: &str,
    ) -> Result<(), DdlPlanError> {
        let rows = session
            .execute(
                start_ts,
                &format!("select table_ids from mysql.tidb_ddl_job where job_id = {ddl_job_id}"),
                "register-mdl-info",
                &[],
            )
            .map_err(DdlPlanError::from_mysql_error)?;
        let Some(ids) = rows.first().and_then(|row| row.first()) else {
            return Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(format!(
                "can't find ddl job {ddl_job_id}"
            ))));
        };
        let ids = match ids {
            Datum::Bytes(bytes) => String::from_utf8_lossy(bytes).into_owned(),
            Datum::String(text) => String::from_utf8_lossy(text.bytes()).into_owned(),
            _ => String::new(),
        };
        let sql = if self.omit_owner_id {
            format!(
                "replace into mysql.tidb_mdl_info (job_id, version, table_ids) values ({ddl_job_id}, {schema_version}, '{ids}')"
            )
        } else {
            format!(
                "replace into mysql.tidb_mdl_info (job_id, version, table_ids, owner_id) values ({ddl_job_id}, {schema_version}, '{ids}', '{owner_id}')"
            )
        };
        session
            .execute(start_ts, &sql, "register-mdl-info", &[])
            .map_err(DdlPlanError::from_mysql_error)?;
        Ok(())
    }

    /// Go `jobScheduler.cleanMDLInfo`'s statement (without `owner_id` for a
    /// system database).
    #[must_use]
    pub fn clean_sql(&self, ddl_job_id: i64, owner_id: &str) -> String {
        if self.omit_owner_id {
            format!("delete from mysql.tidb_mdl_info where job_id = {ddl_job_id}")
        } else {
            format!(
                "delete from mysql.tidb_mdl_info where job_id = {ddl_job_id} and owner_id = '{owner_id}'"
            )
        }
    }

}

/// The names and post-exchange physical IDs Go uses to swap the standalone
/// table and partition label rules in PD; shared with the in-process tier.
use tidb_ddl_build::label_rules::ExchangePartitionLabelSwap;
use tidb_ddl_build::label_rules::{self, LabelRuleTable, LabelRuleWrite};

/// Go's wrapping of a failed label-rule write.
const LABEL_RULES_NOTIFY_ERROR: &str = "failed to notify PD the label rules";

/// One region-label rule write of a job step, with the context Go wraps its
/// failure in (none when Go returns the error as is).
#[derive(Clone, Debug)]
pub struct LabelRuleStep {
    /// The call.
    pub write: LabelRuleWrite,
    /// Go's `errors.Wrapf` context for a failed call.
    pub error_context: Option<&'static str>,
}

/// The label-rule writes of one job step, staged over its keyspace's manager
/// so the step's later reads see its earlier writes, as Go's step, which
/// writes PD call by call, does.
pub(crate) struct LabelRuleSteps {
    staged: tidb_domain_infosync::label_manager::StagedLabelRules,
    /// The job's DDL's info syncer (design §6.2), whose codec is Go's
    /// `jobCtx.store.GetCodec()`.
    info_syncer: std::sync::Arc<tidb_domain_infosync::info_syncer::InfoSyncer>,
    steps: Vec<LabelRuleStep>,
}

impl LabelRuleSteps {
    fn new() -> Self {
        let info_syncer = tidb_domain_infosync::info_syncer::get();
        Self {
            staged: tidb_domain_infosync::label_manager::StagedLabelRules::new(info_syncer.label_rule_manager()),
            info_syncer,
            steps: Vec::new(),
        }
    }

    /// The rules as the step sees them.
    fn manager(&self) -> &dyn tidb_domain_infosync::label_manager::LabelRuleManager {
        &self.staged
    }

    /// Go `jobCtx.store.GetCodec()`: the keyspace the rule IDs and ranges
    /// carry.
    fn codec(&self) -> &dyn tidb_ddl_label::LabelCodec {
        self.info_syncer.label_codec()
    }

    fn push(
        &mut self,
        write: LabelRuleWrite,
        error_context: Option<&'static str>,
    ) -> Result<(), DdlPlanError> {
        write
            .apply(&self.staged)
            .map_err(|error| pd_step_error(error_context, error))?;
        self.steps.push(LabelRuleStep {
            write,
            error_context,
        });
        Ok(())
    }

    /// Go `dropLabelRules`, with the context both its callers wrap it in.
    fn drop_label_rules(&mut self, schema: &str, table: &TableInfo, part_names: &[String]) -> Result<(), DdlPlanError> {
        let write = label_rules::drop_label_rules(
            self.codec(),
            &schema.go_to_lower(),
            table.name.lowercase(),
            part_names,
        );
        self.push(write, Some(LABEL_RULES_NOTIFY_ERROR))
    }

    /// Go `alterTableLabelRule`: the table's rule, when it has one, over
    /// `ids`.
    fn alter_table_label_rule(&mut self, schema: &str, table: &TableInfo, ids: &[i64]) -> Result<(), DdlPlanError> {
        let write = label_rules::alter_table_label_rule(
            self.manager(),
            self.codec(),
            &schema.go_to_lower(),
            &LabelRuleTable::from_table_info(table),
            ids,
        )
        .map_err(|error| pd_step_error(None, error))?;
        match write {
            Some(write) => self.push(write, Some("failed to notify PD label rule")),
            None => Ok(()),
        }
    }
}

use tidb_ddl_build::session_pool::ForeignKeyCheck;


fn read_auto_id<S: MetaSnapshot>(snapshot: &mut S, key: &[u8]) -> Result<i64, DdlPlanError> {
    match snapshot.get(key)? {
        Some(encoded) => value::parse_int_value(&encoded)
            .map_err(|error| DdlPlanError::Encode(error.to_string())),
        None => Ok(0),
    }
}

/// A lock job's refusal as the planner reports it.
fn lock_plan_error(error: tidb_terror::MysqlError) -> DdlPlanError {
    DdlPlanError::Admission(DdlAdmissionError::from_mysql_error(error))
}

fn refuse_non_base_table(
    stored: &TableInfo,
    schema: &str,
    table: &str,
) -> Result<(), DdlPlanError> {
    if stored.is_view() || stored.is_sequence() {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_WRONG_OBJECT,
            format!("'{schema}.{table}' is not BASE TABLE"),
        ));
    }
    Ok(())
}

pub(crate) fn locate_table<'catalog>(
    catalog: &'catalog SessionExtendedInfoSchema,
    schema: &str,
    table: &str,
) -> Result<(i64, GoShared<TableInfo>), DdlPlanError> {
    let (database, stored) = crate::executor::get_schema_and_table_by_ident(catalog, schema, table)?;
    let db_id = database.read().id;
    Ok((db_id, stored))
}

/// A schema state as an error's argument.
fn schema_state_arg(state: SchemaState) -> FormatArg {
    FormatArg::new(state.to_string(), state.0.to_string(), "model.SchemaState")
}

/// Go `noSubJob`: the event belongs to the job itself.
const NO_SUB_JOB: i64 = -1;

/// The payload of Go's failpoint `afterAsyncNotifyEvent`: the job, and the
/// publication's error, which it may set.
pub type AfterAsyncNotifyEvent = dyn Fn(&Job, &mut Option<DdlPlanError>) + Send + Sync;

/// Go `asyncNotifyEvent`: publishes `event` in the step's transaction, under
/// the sub-job's id, or a multi-schema sub-job's own sequence.
fn async_notify_event(
    txn: &JobTxn<'_>,
    event: SchemaChangeEvent,
    job: &Job,
    mut sub_job_id: i64,
) -> Result<(), DdlPlanError> {
    // Skip notify for system databases, system databases are expected to
    // change at bootstrap and other nodes can also handle the changing in its
    // bootstrap rather than be notified.
    if tidb_metadef::is_mem_or_sys_db(&job.schema_name.to_string().go_to_lower()) {
        return Ok(());
    }
    // In test environments, we use a channel-based approach to handle DDL
    // events. This maintains compatibility with existing test cases that
    // expect events to be delivered through channels. In production, DDL
    // events are handled by the notifier system instead.
    if tidb_intest::in_test() {
        if let Some(ch) = txn.session().pool.ddl_event_ch() {
            // Try sending the event to the channel with a backoff strategy to
            // avoid blocking indefinitely. Since most unit tests don't consume
            // events, we make a few attempts and then give up rather than
            // blocking the DDL job forever on a full channel.
            for _ in 0..3 {
                if ch.try_send(event.clone()).is_ok() {
                    break;
                }
                tidb_goruntime::proc::sleep(std::time::Duration::from_micros(2));
            }
            // Go logs this after its loop whether or not the send succeeded.
            tidb_ddl_logutil::ddl_logger().warn(
                "fail to notify DDL event",
                &[tidb_log::Field::new("event", tidb_log::Value::Str(event.to_string()))],
            );
        }
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/asyncNotifyEventError").is_some() {
        return Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown("mock publish event error")));
    }
    if sub_job_id == NO_SUB_JOB {
        if let Some(info) = &job.multi_schema_info {
            sub_job_id = i64::from(info.read().seq);
        }
    }
    // Go `notifier.PubSchemeChangeToStore` over `eventPublishStore`.
    let mut err = serde_json::to_vec(&event)
        .map_err(|error| DdlPlanError::Encode(error.to_string()))
        .and_then(|event| {
            use tidb_sqlescape::SqlArg;
            let args = [SqlArg::Signed(job.id), SqlArg::Signed(sub_job_id), SqlArg::Bytes(Some(&event))];
            txn.execute(tidb_ddl_notifier::TABLE_STORE_INSERT, "ddl_notifier", &args)
                .map_err(DdlPlanError::from_mysql_error)
        })
        .err();
    tidb_failpoint::inject_call_ref::<AfterAsyncNotifyEvent>(
        "github.com/pingcap/tidb/pkg/ddl/afterAsyncNotifyEvent",
        |f| f(job, &mut err),
    );
    let Some(error) = err else { return Ok(()) };
    tidb_ddl_logutil::ddl_logger().error(
        "Error publish schema change event",
        &[
            tidb_log::Field::new("jobID", tidb_log::Value::I64(job.id)),
            tidb_log::Field::new("subJobID", tidb_log::Value::I64(sub_job_id)),
            tidb_log::Field::string("event", event.to_string()),
            tidb_logutil::zap_error(&error),
        ],
    );
    Err(error)
}

fn event_partition_info(definitions: Vec<PartitionDefinition>) -> PartitionInfo {
    PartitionInfo {
        definitions: definitions.into(),
        ..PartitionInfo::default()
    }
}

#[cfg(test)]
mod global_index_version_tests {
    use super::*;

    #[test]
    fn set_global_index_version_matches_go_shape_rules() {
        let previous = tidb_model::index::get_global_index_v_1_supported();
        tidb_model::index::set_global_index_v_1_supported(true);

        let nullable_column = tidb_model::column::ColumnInfo {
            id: 1,
            offset: 0,
            field_type: FieldType::new(FieldTypeCode::LongLong),
            state: SchemaState::PUBLIC,
            ..Default::default()
        };
        let mut not_null_type = FieldType::new(FieldTypeCode::LongLong);
        not_null_type.add_flags(FieldTypeFlags::NOT_NULL);
        let not_null_column = tidb_model::column::ColumnInfo {
            id: 1,
            offset: 0,
            field_type: not_null_type,
            state: SchemaState::PUBLIC,
            ..Default::default()
        };
        let table = |column| TableInfo {
            columns: vec![column].into(),
            ..TableInfo::default()
        };
        let index = |unique| IndexInfo {
            global: true,
            unique,
            columns: vec![tidb_model::IndexColumn {
                offset: 0,
                ..tidb_model::IndexColumn::default()
            }]
            .into(),
            ..IndexInfo::default()
        };

        // Go assigns V1 to non-unique global indexes even when their columns
        // are NOT NULL, and to unique global indexes whenever a nullable key
        // can contain multiple NULL values across partitions.
        let mut non_unique = index(false);
        set_global_index_version(&table(not_null_column.clone()), &mut non_unique);
        assert_eq!(
            non_unique.global_index_version,
            tidb_model::index::GLOBAL_INDEX_VERSION_V1
        );
        let mut unique_nullable = index(true);
        set_global_index_version(&table(nullable_column.clone()), &mut unique_nullable);
        assert_eq!(
            unique_nullable.global_index_version,
            tidb_model::index::GLOBAL_INDEX_VERSION_V1
        );

        // A unique global index over only NOT NULL columns needs no partition
        // component, and clustered tables use the legacy key format.
        let mut unique_not_null = index(true);
        set_global_index_version(&table(not_null_column.clone()), &mut unique_not_null);
        assert_eq!(
            unique_not_null.global_index_version,
            tidb_model::index::GLOBAL_INDEX_VERSION_LEGACY
        );
        let mut clustered = index(false);
        let clustered_table = TableInfo {
            columns: vec![not_null_column].into(),
            pk_is_handle: true,
            ..TableInfo::default()
        };
        set_global_index_version(&clustered_table, &mut clustered);
        assert_eq!(
            clustered.global_index_version,
            tidb_model::index::GLOBAL_INDEX_VERSION_LEGACY
        );

        tidb_model::index::set_global_index_v_1_supported(false);
        let mut unsupported = index(false);
        set_global_index_version(&table(nullable_column), &mut unsupported);
        assert_eq!(
            unsupported.global_index_version,
            tidb_model::index::GLOBAL_INDEX_VERSION_LEGACY
        );
        tidb_model::index::set_global_index_v_1_supported(previous);
    }
}

mod executor_alter;
use column::{check_add_column_too_many_columns, is_droppable_column, locate_offset_to_move};
use create_table::{check_table_info_valid, check_table_info_valid_extra, table_column_count_limit};
pub(crate) use create_table::handle_auto_inc_id;
use ddl_algorithm::resolve_alter_algorithm;
use executor_alter::{
    add_ddl_analyze_vars, check_and_warn_missing_region_split_policy,
    check_column_referenced_by_partial_condition, check_drop_column_with_partition_constraint,
    check_is_droppable_column, check_visible_column_cnt, involving_schema, public_column_count,
};
pub use executor_alter::resolve_alter_table_spec;
pub(crate) use executor_alter::{add_scatter_region, session_job, table_job};
use generated_column::{check_modify_generated_column, is_generated_related_column};
use index::{allocate_index_id, find_index};
use modify_column::check_and_mark_non_revertible;
use multi_schema::{go_unsupported_multi_schema_change, skips_version};
use placement_policy::{
    check_and_normalize_placement_policy, load_policies, partition_has_placement,
    placement_policy_attribute, policy_ref_named,
};
pub(crate) use placement_policy::placement_ignored_note;
pub use schema::database_charset_collation;
use schema::{check_schema_exist_and_cancel_not_exist_job, job_schema};
use table::{
    check_table_exist_and_cancel_non_exist_job, check_table_info_or_cancel, get_table_info,
    get_table_info_and_cancel_fault_job, get_table_info_and_cancel_non_exist_job, is_not_exists, stored_table_by_ids,
    update_table, update_version_and_table_info_with_check, update_version_and_table_infos,
};
use ttl::check_drop_column_with_ttl_config;
pub(crate) use executor_alter::Executor;
