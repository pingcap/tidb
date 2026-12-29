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

//! Constants and mode enums from `pkg/sessionctx/vardef/tidb_vars.go`.
//!
//! [`tidb_vars`] holds the system-variable **name** constants -- the string
//! identifiers used to reference session/global system variables throughout
//! parse -> plan -> execute. [`defaults`] holds the `Def*` **default-value**
//! constants for those variables. [`modes`] holds the small
//! `ClusteredIndexDefMode` / `ExchangeCompressionMode` enums and their helpers.
//! [`is_mdl_enabled`] and [`set_enable_mdl`] retain the source's exceptional
//! runtime MDL switch: NextGen always reports enabled even if the mutable
//! classic-kernel backing value is false.
//!
//! System-variable registry metadata, validation and hooks live in
//! `tidb-session::sysvar`; this crate owns their shared names, defaults, mode
//! conversion and process-wide runtime values. Global initialization policy
//! lives in [`global_sysvar_initial`]. The complete Go `vardef` and `variable`
//! package obligations remain tracked in the structural parity audit.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU32, AtomicU64, AtomicU8, Ordering};

// Go's `vardef.DefTiDBEnableMDL` defaults to true.  Keep the process flag at
// that effective value from the first instruction: startup may begin the
// schema-ack loop before the persisted global-variable image has been
// published, and a false transient makes a Rust peer report on the legacy
// per-node key while a Go owner waits on the MDL per-job key.
static ENABLE_MDL: AtomicBool = AtomicBool::new(defaults::DEF_TIDB_ENABLE_MDL);


static DDL_FLASHBACK_CONCURRENCY: std::sync::atomic::AtomicI32 =
    std::sync::atomic::AtomicI32::new(defaults::DEF_TIDB_DDL_FLASHBACK_CONCURRENCY as i32);

/// Go `GetDDLFlashbackConcurrency`.
pub fn get_ddl_flashback_concurrency() -> i32 {
    DDL_FLASHBACK_CONCURRENCY.load(Ordering::SeqCst)
}

/// Go `SetDDLFlashbackConcurrency`; validation belongs to the sysvar registry.
pub fn set_ddl_flashback_concurrency(cnt: i32) {
    DDL_FLASHBACK_CONCURRENCY.store(cnt, Ordering::SeqCst);
}

static DDL_REORG_WORKER_COUNTER: std::sync::atomic::AtomicI32 =
    std::sync::atomic::AtomicI32::new(defaults::DEF_TIDB_DDL_REORG_WORKER_COUNT as i32);

/// Go `GetDDLReorgWorkerCounter`.
pub fn get_ddl_reorg_worker_counter() -> i32 {
    DDL_REORG_WORKER_COUNTER.load(Ordering::SeqCst)
}

/// Go `disableLegacyECDSASessionToken`: rejects legacy raw-input ECDSA
/// session-token signatures, which leave token timestamps unauthenticated
/// because ECDSA truncates the JSON input. Classic keeps this false until the
/// cluster upgrade gate is durably completed; NextGen disables legacy ECDSA
/// tokens immediately (Go's `init`) because it uses RSA tokens.
static DISABLE_LEGACY_ECDSA_SESSION_TOKEN: std::sync::LazyLock<std::sync::atomic::AtomicBool> =
    std::sync::LazyLock::new(|| std::sync::atomic::AtomicBool::new(tidb_config_kerneltype::is_next_gen()));

/// Go `IsLegacyECDSASessionTokenDisabled`: whether legacy raw-input ECDSA
/// session-token signatures are rejected.
pub fn is_legacy_ecdsa_session_token_disabled() -> bool {
    DISABLE_LEGACY_ECDSA_SESSION_TOKEN.load(std::sync::atomic::Ordering::SeqCst)
}

/// Go `SetLegacyECDSASessionTokenDisabled`: controls whether legacy raw-input
/// ECDSA session-token signatures are rejected.
pub fn set_legacy_ecdsa_session_token_disabled(disabled: bool) {
    DISABLE_LEGACY_ECDSA_SESSION_TOKEN.store(disabled, std::sync::atomic::Ordering::SeqCst);
}

/// Go `SetDDLReorgWorkerCounter`; validation belongs to the sysvar registry.
pub fn set_ddl_reorg_worker_counter(cnt: i32) {
    DDL_REORG_WORKER_COUNTER.store(cnt, Ordering::SeqCst);
}

static DDL_REORG_BATCH_SIZE: std::sync::atomic::AtomicI32 =
    std::sync::atomic::AtomicI32::new(defaults::DEF_TIDB_DDL_REORG_BATCH_SIZE as i32);

/// Go `GetDDLReorgBatchSize`.
pub fn get_ddl_reorg_batch_size() -> i32 {
    DDL_REORG_BATCH_SIZE.load(Ordering::SeqCst)
}

/// Go `SetDDLReorgBatchSize`; validation belongs to the sysvar registry.
pub fn set_ddl_reorg_batch_size(cnt: i32) {
    DDL_REORG_BATCH_SIZE.store(cnt, Ordering::SeqCst);
}

static DDL_ERROR_COUNT_LIMIT: AtomicI64 = AtomicI64::new(defaults::DEF_TIDB_DDL_ERROR_COUNT_LIMIT);

/// Go `GetDDLErrorCountLimit`, retained when a worker cannot refresh
/// globals: the value of the keyspace whose DDL the thread runs
/// ([`snapshot::current`], multi-keyspace design §6.3).
pub fn ddl_error_count_limit() -> i64 {
    snapshot::current().ddl_error_count_limit().load(Ordering::SeqCst)
}

/// Go `SetDDLErrorCountLimit` for the keyspace whose DDL the thread runs;
/// validation belongs to the sysvar registry.
pub fn set_ddl_error_count_limit(limit: i64) {
    snapshot::current().ddl_error_count_limit().store(limit, Ordering::SeqCst);
}

/// Go `vardef.MaxAutoAnalyzeTime`: the seconds an auto-analyze job may run
/// before the expensive-query watchdog kills it; zero disables the limit.
pub static MAX_AUTO_ANALYZE_TIME: AtomicI64 =
    AtomicI64::new(defaults::DEF_TIDB_MAX_AUTO_ANALYZE_TIME);

/// Go `vardef.EnableWorkloadBasedLearning`. Go registers no system variable
/// for it.
pub static ENABLE_WORKLOAD_BASED_LEARNING: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(defaults::DEF_TIDB_ENABLE_WORKLOAD_BASED_LEARNING);

/// Go `vardef.WorkloadBasedLearningInterval`, nanoseconds. Go registers no
/// system variable for it.
pub static WORKLOAD_BASED_LEARNING_INTERVAL: AtomicI64 =
    AtomicI64::new(defaults::DEF_TIDB_WORKLOAD_BASED_LEARNING_INTERVAL);

/// Go `vardef.DDLReorgTaskConcurrencyLimit`.
pub static DDL_REORG_TASK_CONCURRENCY_LIMIT: std::sync::atomic::AtomicI32 =
    std::sync::atomic::AtomicI32::new(0);

/// Go `vardef.DXFTaskConcurrencyLimit`.
pub static DXF_TASK_CONCURRENCY_LIMIT: std::sync::atomic::AtomicI32 =
    std::sync::atomic::AtomicI32::new(0);

/// Go `vardef.EnableFastCreateTable`: the DDL submitter merges CREATE TABLE
/// jobs.
pub static ENABLE_FAST_CREATE_TABLE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(defaults::DEF_TIDB_ENABLE_FAST_CREATE_TABLE);

/// Go `vardef.IsSandBoxModeEnabled`: a login whose password expired enters
/// sandbox mode instead of being refused. `main.go` stores
/// `!security.disconnect-on-expired-password` at startup.
pub static IS_SAND_BOX_MODE_ENABLED: AtomicBool = AtomicBool::new(false);

/// Go master `StorageClassIntervalRecalcPeriod` (74567244061): the value of
/// `tidb_storage_class_interval_recalc_period` in nanoseconds.
pub static STORAGE_CLASS_INTERVAL_RECALC_PERIOD: AtomicI64 =
    AtomicI64::new(defaults::DEF_TIDB_STORAGE_CLASS_INTERVAL_RECALC_PERIOD);

/// Go master `SysVarCacheLoaded` (74567244061): this node has loaded the
/// global system variable cache once. Before that, atomics kept by SetGlobal
/// hooks hold their defaults instead of the values saved for the cluster.
pub static SYS_VAR_CACHE_LOADED: AtomicBool = AtomicBool::new(false);

/// Go `vardef.TableCacheLease`: the read lease of a cached table, in seconds.
pub static TABLE_CACHE_LEASE: AtomicI64 = AtomicI64::new(defaults::DEF_TIDB_TABLE_CACHE_LEASE);

/// Go `vardef.AnalyzeDefaultNumBuckets`.
pub static ANALYZE_DEFAULT_NUM_BUCKETS: AtomicU64 =
    AtomicU64::new(defaults::DEF_TIDB_ANALYZE_DEFAULT_NUM_BUCKETS as u64);

/// Go `vardef.AnalyzeSampledNDVThreshold`.
pub static ANALYZE_SAMPLED_NDV_THRESHOLD: AtomicI64 =
    AtomicI64::new(defaults::DEF_TIDB_ANALYZE_SAMPLED_NDV_THRESHOLD);

/// Go `vardef.AnalyzeDefaultNumTopN`.
pub static ANALYZE_DEFAULT_NUM_TOP_N: AtomicU64 =
    AtomicU64::new(defaults::DEF_TIDB_ANALYZE_DEFAULT_NUM_TOP_N as u64);

/// Go `vardef.StatsCacheMemQuota`.
pub static STATS_CACHE_MEM_QUOTA: AtomicI64 =
    AtomicI64::new(defaults::DEF_TIDB_STATS_CACHE_MEM_QUOTA);

/// Go `vardef.MemoryUsageAlarmRatio`, stored as the IEEE-754 bit pattern.
pub static MEMORY_USAGE_ALARM_RATIO: AtomicU64 =
    AtomicU64::new(defaults::DEF_MEMORY_USAGE_ALARM_RATIO.to_bits());

/// Go `vardef.ForcePriority`: the `mysql.PriorityEnum` every statement runs
/// at when not `NoPriority` (0).
pub static FORCE_PRIORITY: AtomicI32 = AtomicI32::new(defaults::DEF_TIDB_FORCE_PRIORITY as i32);

/// Go `vardef.MemoryUsageAlarmKeepRecordNum`.
pub static MEMORY_USAGE_ALARM_KEEP_RECORD_NUM: AtomicI64 =
    AtomicI64::new(defaults::DEF_MEMORY_USAGE_ALARM_KEEP_RECORD_NUM);

/// Go `vardef`'s process-wide plan-replayer file retention duration.
///
/// The Go API uses `time.Duration`, whose underlying representation is a
/// signed number of nanoseconds. Keeping the same representation here lets
/// callers preserve the source setter/getter contract without silently
/// clamping or converting values at this package boundary.
pub static PLAN_REPLAYER_FILE_RETENTION_TIME: AtomicI64 =
    AtomicI64::new(defaults::DEF_TIDB_PLAN_REPLAYER_FILE_RETENTION_TIME);

/// Go `vardef.ConnectAttrsSize`: the max aggregate byte size of connection
/// attributes allowed per connection
/// (`performance_schema_session_connect_attrs_size`).
pub static CONNECT_ATTRS_SIZE: AtomicI64 = AtomicI64::new(defaults::DEF_CONNECT_ATTRS_SIZE);

/// Go `vardef.ConnectAttrsLongestSeen`: the largest connection attribute
/// aggregate size seen so far.
pub static CONNECT_ATTRS_LONGEST_SEEN: AtomicI64 = AtomicI64::new(0);

/// Go `vardef.ConnectAttrsLost`: the number of connections whose attributes
/// were truncated.
pub static CONNECT_ATTRS_LOST: AtomicI64 = AtomicI64::new(0);

/// Go `vardef.MaxDeltaSchemaCount` (`tidb_max_delta_schema_count`): how many
/// schema deltas the schema validator keeps.
static MAX_DELTA_SCHEMA_COUNT: AtomicI64 = AtomicI64::new(defaults::DEF_TIDB_MAX_DELTA_SCHEMA_COUNT);

/// Go `vardef.SetMaxDeltaSchemaCount`.
pub fn set_max_delta_schema_count(count: i64) {
    MAX_DELTA_SCHEMA_COUNT.store(count, Ordering::SeqCst);
}

/// Go `vardef.GetMaxDeltaSchemaCount`.
pub fn get_max_delta_schema_count() -> i64 {
    MAX_DELTA_SCHEMA_COUNT.load(Ordering::SeqCst)
}

/// Go `vardef.EnableRowLevelChecksum` (`tidb_enable_row_level_checksum`):
/// new sessions and column backfills read it.
pub static ENABLE_ROW_LEVEL_CHECKSUM: AtomicBool =
    AtomicBool::new(defaults::DEF_TIDB_ENABLE_ROW_LEVEL_CHECKSUM);

/// Go `vardef.EnableForeignKey`: DDL feature policy, independent of session row checks.
pub static ENABLE_FOREIGN_KEY: AtomicBool = AtomicBool::new(true);

/// Go `vardef.EnableCheckConstraint` (`tidb_enable_check_constraint`), which
/// the DDL owner reads.
pub static ENABLE_CHECK_CONSTRAINT: AtomicBool =
    AtomicBool::new(defaults::DEF_TIDB_ENABLE_CHECK_CONSTRAINT);

/// Go `vardef.EnableFastReorg` (`tidb_ddl_enable_fast_reorg`), which a DDL job
/// copies into `ReorgMeta.IsFastReorg`.
pub static ENABLE_FAST_REORG: AtomicBool = AtomicBool::new(defaults::DEF_TIDB_ENABLE_FAST_REORG);

/// Go `vardef.ServiceScope` (`tidb_service_scope`), lowercase: the DXF
/// target scope of the tasks this instance submits.
pub static SERVICE_SCOPE: tidb_goruntime::sync::RwLock<String> = tidb_goruntime::sync::RwLock::new(String::new());

/// Go `vardef.CloudStorageURI`. SQL getters redact this value.
pub static CLOUD_STORAGE_URI: tidb_goruntime::sync::RwLock<String> = tidb_goruntime::sync::RwLock::new(String::new());

/// Go `vardef.ServiceScope.Load()`.
#[must_use]
pub fn service_scope() -> String {
    SERVICE_SCOPE.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
}

/// Go `vardef.ServiceScope.Store(scope)`.
pub fn set_service_scope(scope: String) {
    *SERVICE_SCOPE.write().unwrap_or_else(std::sync::PoisonError::into_inner) = scope;
}

/// Go `vardef.DDLDiskQuota` (`tidb_ddl_disk_quota`): the disk quota of
/// Lightning add index, and the DXF node's disk when the temp dir's size is
/// unknown.
pub static DDL_DISK_QUOTA: AtomicU64 = AtomicU64::new(defaults::DEF_TIDB_DDL_DISK_QUOTA as u64);
/// Go `vardef.EnableTTLJob`, the process-wide switch used by the TTL worker.
pub static ENABLE_TTL_JOB: AtomicBool = AtomicBool::new(defaults::DEF_TIDB_TTL_JOB_ENABLE);
/// Go `vardef.TTLScanBatchSize`.
pub static TTL_SCAN_BATCH_SIZE: AtomicI64 = AtomicI64::new(defaults::DEF_TIDB_TTL_SCAN_BATCH_SIZE);
/// Go `vardef.TTLDeleteBatchSize`.
pub static TTL_DELETE_BATCH_SIZE: AtomicI64 =
    AtomicI64::new(defaults::DEF_TIDB_TTL_DELETE_BATCH_SIZE);
/// Go `vardef.TTLDeleteRateLimit`.
pub static TTL_DELETE_RATE_LIMIT: AtomicI64 =
    AtomicI64::new(defaults::DEF_TIDB_TTL_DELETE_RATE_LIMIT);
/// Go `vardef.TTLJobScheduleWindowStartTime`.
pub static TTL_JOB_SCHEDULE_WINDOW_START_TIME: tidb_goruntime::sync::RwLock<DayTime> =
    tidb_goruntime::sync::RwLock::new(DayTime::new(0, 0, 0));
/// Go `vardef.TTLJobScheduleWindowEndTime`.
pub static TTL_JOB_SCHEDULE_WINDOW_END_TIME: tidb_goruntime::sync::RwLock<DayTime> =
    tidb_goruntime::sync::RwLock::new(DayTime::new(23, 59, 0));
/// Go `vardef.TTLScanWorkerCount`.
pub static TTL_SCAN_WORKER_COUNT: AtomicI32 =
    AtomicI32::new(defaults::DEF_TIDB_TTL_SCAN_WORKER_COUNT as i32);
/// Go `vardef.TTLDeleteWorkerCount`.
pub static TTL_DELETE_WORKER_COUNT: AtomicI32 =
    AtomicI32::new(defaults::DEF_TIDB_TTL_DELETE_WORKER_COUNT as i32);
/// Go `vardef.TTLRunningTasks`.
pub static TTL_RUNNING_TASKS: AtomicI32 = AtomicI32::new(defaults::DEF_TIDB_TTL_RUNNING_TASKS as i32);
/// Go master `TTLEnableIndexScan` (c5c97d97a64).
pub static TTL_ENABLE_INDEX_SCAN: AtomicBool = AtomicBool::new(defaults::DEF_TIDB_TTL_ENABLE_INDEX_SCAN);

/// The `time.Time` Go's `time.ParseInLocation(FullDayTimeFormat, s, time.UTC)`
/// yields for a TTL schedule-window variable: a wall clock on Go's zero date
/// in a fixed zone. Only the clock and the zone are observable -- `Format`
/// prints them and `timeutil.WithinDayTimePeriod` compares them in UTC.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DayTime {
    /// The wall-clock hour.
    pub hour: u32,
    /// The wall-clock minute.
    pub minute: u32,
    /// The zone's offset east of UTC, in seconds.
    pub offset_secs: i32,
}

impl DayTime {
    /// A day time from its fields.
    pub const fn new(hour: u32, minute: u32, offset_secs: i32) -> Self {
        Self {
            hour,
            minute,
            offset_secs,
        }
    }

    /// Go `time.ParseInLocation(vardef.FullDayTimeFormat, s, time.UTC)`.
    pub fn parse(value: &str) -> Result<Self, String> {
        let clock = tidb_go_time_layout::parse_clock(tidb_vars::FULL_DAY_TIME_FORMAT, value)?;
        Ok(Self::new(clock.hour, clock.minute, clock.zone_offset.unwrap_or(0)))
    }

    /// Go `t.Format(vardef.FullDayTimeFormat)`.
    pub fn format(&self) -> String {
        let offset_minutes = self.offset_secs / 60;
        let sign = if offset_minutes < 0 { '-' } else { '+' };
        let absolute = offset_minutes.unsigned_abs();
        format!(
            "{:02}:{:02} {sign}{:02}{:02}",
            self.hour,
            self.minute,
            absolute / 60,
            absolute % 60
        )
    }

    /// Go `t.UTC()`'s hour and minute, as minutes since midnight.
    pub fn utc_minutes(&self) -> i64 {
        (i64::from(self.hour) * 60 + i64::from(self.minute) - i64::from(self.offset_secs / 60))
            .rem_euclid(24 * 60)
    }
}

/// Go instance plan-cache process switches, published only from committed GLOBAL values.
pub static ENABLE_INSTANCE_PLAN_CACHE: AtomicBool = AtomicBool::new(false);
/// Go InstancePlanCacheMaxMemSize.
pub static INSTANCE_PLAN_CACHE_MAX_MEM_SIZE: AtomicI64 =
    AtomicI64::new(defaults::DEF_TIDB_INSTANCE_PLAN_CACHE_MAX_MEM_SIZE);
/// Go InstancePlanCacheReservedPercentage, stored as IEEE-754 bits.
pub static INSTANCE_PLAN_CACHE_RESERVED_PERCENTAGE: AtomicU64 =
    AtomicU64::new(defaults::DEF_TIDB_INSTANCE_PLAN_CACHE_RESERVED_PERCENTAGE.to_bits());

/// Go `vardef.TxnEntrySizeLimit`: the GLOBAL `tidb_txn_entry_size_limit`,
/// which DDL backfill transactions take (`updateTxnEntrySizeLimitIfNeeded`).
pub static TXN_ENTRY_SIZE_LIMIT: AtomicU64 =
    AtomicU64::new(defaults::DEF_TIDB_TXN_ENTRY_SIZE_LIMIT as u64);

/// Go `vardef.SchemaCacheSize`, the process-wide byte count used by the
/// infoschema cache after a GLOBAL/INSTANCE update.
pub static SCHEMA_CACHE_SIZE: AtomicU64 =
    AtomicU64::new(defaults::DEF_TIDB_SCHEMA_CACHE_SIZE as u64);

/// Go `vardef.EnableTSOFollowerProxy`, stored by the domain's
/// `setPDClientDynamicOption`.
pub static ENABLE_TSO_FOLLOWER_PROXY: AtomicBool =
    AtomicBool::new(defaults::DEF_TIDB_ENABLE_TSO_FOLLOWER_PROXY);

/// Go `vardef.EnablePDFollowerHandleRegion`.
pub static ENABLE_PD_FOLLOWER_HANDLE_REGION: AtomicBool =
    AtomicBool::new(defaults::DEF_PD_ENABLE_FOLLOWER_HANDLE_REGION);

/// Go `vardef.EnableBatchQueryRegion`.
pub static ENABLE_BATCH_QUERY_REGION: AtomicBool =
    AtomicBool::new(defaults::DEF_TIDB_ENABLE_BATCH_QUERY_REGION);

/// Go `vardef.MaxTSOBatchWaitInterval` (milliseconds), as `f64` bits.
pub static MAX_TSO_BATCH_WAIT_INTERVAL: AtomicU64 =
    AtomicU64::new(defaults::DEF_TIDB_TSO_CLIENT_BATCH_MAX_WAIT_TIME.to_bits());

/// Go `vardef.LowResolutionTSOUpdateInterval` (milliseconds).
pub static LOW_RESOLUTION_TSO_UPDATE_INTERVAL: AtomicU32 =
    AtomicU32::new(defaults::DEF_TIDB_LOW_RESOLUTION_TSO_UPDATE_INTERVAL as u32);

/// Go `vardef.SchemaCacheSizeOriginText`: the value text `tidb_schema_cache_size`
/// was set with, which its `GetGlobal` reads back.
pub static SCHEMA_CACHE_SIZE_ORIGIN_TEXT: std::sync::LazyLock<tidb_goruntime::sync::Mutex<String>> =
    std::sync::LazyLock::new(|| tidb_goruntime::sync::Mutex::new(defaults::DEF_TIDB_SCHEMA_CACHE_SIZE.to_string()));

/// Go `vardef.CircuitBreakerPDMetadataErrorRateThresholdRatio`, stored as
/// the IEEE-754 bit pattern for lock-free process-wide reads by the PD
/// circuit breaker.
pub static CIRCUIT_BREAKER_PD_METADATA_ERROR_RATE_THRESHOLD_RATIO: AtomicU64 =
    AtomicU64::new(defaults::DEF_TIDB_CIRCUIT_BREAKER_PD_META_ERROR_RATE_RATIO.to_bits());

/// Go `vardef.RunAutoAnalyze`, the process-wide auto-analyze enable switch.
pub static RUN_AUTO_ANALYZE: AtomicBool = AtomicBool::new(defaults::DEF_TIDB_ENABLE_AUTO_ANALYZE);

/// Go `vardef.GCMaxWaitTime`, in seconds, stored by `tidb_gc_max_wait_time`'s
/// `SetGlobal`.
pub static GC_MAX_WAIT_TIME: AtomicI64 = AtomicI64::new(defaults::DEF_TIDB_GC_MAX_WAIT_TIME);

/// Go `vardef.AutoAnalyzeConcurrency`, the process-wide concurrency value.
pub static AUTO_ANALYZE_CONCURRENCY: AtomicI64 =
    AtomicI64::new(defaults::DEF_TIDB_AUTO_ANALYZE_CONCURRENCY);

/// Go `vardef.EnableDistTaskAutoAnalyze`, set by
/// `tidb_enable_dist_task_auto_analyze`.
pub static ENABLE_DIST_TASK_AUTO_ANALYZE: AtomicBool =
    AtomicBool::new(defaults::DEF_TIDB_ENABLE_DIST_TASK_AUTO_ANALYZE);

/// Go `vardef.EnableResourceControl`. The classic server initializes this
/// process switch only when its global-variable cache is rebuilt, so the
/// zero-value is intentionally disabled even though the SQL default is ON.
pub static ENABLE_RESOURCE_CONTROL: AtomicBool = AtomicBool::new(false);

/// Go `vardef.MaxUserConnectionsValue`: the global `max_user_connections`,
/// the connection limit of an account without its own.
pub static MAX_USER_CONNECTIONS_VALUE: std::sync::atomic::AtomicU32 =
    std::sync::atomic::AtomicU32::new(defaults::DEF_MAX_USER_CONNECTIONS as u32);

/// Go `vardef.AccelerateUserCreationUpdate`: whether the privilege handle
/// loads only the users in use (`tidb_accelerate_user_creation_update`).
pub static ACCELERATE_USER_CREATION_UPDATE: AtomicBool =
    AtomicBool::new(defaults::DEF_TIDB_ACCELERATE_USER_CREATION_UPDATE);

/// Go `vardef.EnableResourceControlStrictMode`.
pub static ENABLE_RESOURCE_CONTROL_STRICT_MODE: AtomicBool =
    AtomicBool::new(defaults::DEF_TIDB_RESOURCE_CONTROL_STRICT_MODE);

const OOM_ACTION_CANCEL: u8 = 0;
const OOM_ACTION_LOG: u8 = 1;

/// Go `vardef.OOMAction`'s typed process-wide value.
static OOM_ACTION: AtomicU8 = AtomicU8::new(OOM_ACTION_CANCEL);

/// Go `vardef.GOGCTunerThreshold`.
static GOGC_TUNER_THRESHOLD: AtomicU64 = AtomicU64::new(defaults::DEF_TIDB_GOGC_TUNER_THRESHOLD.to_bits());

/// Loads Go `vardef.GOGCTunerThreshold`.
#[must_use]
pub fn gogc_tuner_threshold() -> f64 {
    f64::from_bits(GOGC_TUNER_THRESHOLD.load(Ordering::SeqCst))
}

/// Stores Go `vardef.GOGCTunerThreshold`.
pub fn set_gogc_tuner_threshold(value: f64) {
    GOGC_TUNER_THRESHOLD.store(value.to_bits(), Ordering::SeqCst);
}

/// Loads Go `vardef.MemoryUsageAlarmRatio`.
#[must_use]
pub fn memory_usage_alarm_ratio() -> f64 {
    f64::from_bits(MEMORY_USAGE_ALARM_RATIO.load(Ordering::SeqCst))
}

/// Stores Go `vardef.MemoryUsageAlarmRatio`.
pub fn set_memory_usage_alarm_ratio(value: f64) {
    MEMORY_USAGE_ALARM_RATIO.store(value.to_bits(), Ordering::SeqCst);
}

/// Loads Go's PD metadata circuit-breaker error-rate threshold ratio.
#[must_use]
pub fn circuit_breaker_pd_metadata_error_rate_threshold_ratio() -> f64 {
    f64::from_bits(CIRCUIT_BREAKER_PD_METADATA_ERROR_RATE_THRESHOLD_RATIO.load(Ordering::SeqCst))
}

/// Stores Go's PD metadata circuit-breaker error-rate threshold ratio after
/// sysvar validation.
pub fn set_circuit_breaker_pd_metadata_error_rate_threshold_ratio(value: f64) {
    CIRCUIT_BREAKER_PD_METADATA_ERROR_RATE_THRESHOLD_RATIO.store(value.to_bits(), Ordering::SeqCst);
}

/// Go `planReplayerGCLease` (`runtime.go`), in nanoseconds.
static PLAN_REPLAYER_GC_LEASE: AtomicI64 = AtomicI64::new(10 * 60 * 1_000_000_000);

/// Go `SetPlanReplayerGCLease`, in nanoseconds.
pub fn set_plan_replayer_gc_lease(nanoseconds: i64) {
    PLAN_REPLAYER_GC_LEASE.store(nanoseconds, Ordering::SeqCst);
}

/// Go `GetPlanReplayerGCLease`, in nanoseconds.
pub fn get_plan_replayer_gc_lease() -> i64 {
    PLAN_REPLAYER_GC_LEASE.load(Ordering::SeqCst)
}

/// Loads Go `vardef.GetPlanReplayerFileRetentionTime` as nanoseconds.
pub fn plan_replayer_file_retention_time() -> i64 {
    PLAN_REPLAYER_FILE_RETENTION_TIME.load(Ordering::SeqCst)
}

/// Stores Go `vardef.SetPlanReplayerFileRetentionTime` as nanoseconds.
pub fn set_plan_replayer_file_retention_time(nanoseconds: i64) {
    PLAN_REPLAYER_FILE_RETENTION_TIME.store(nanoseconds, Ordering::SeqCst);
}

/// Loads Go `vardef.OOMAction`.
#[must_use]
pub fn oom_action() -> &'static str {
    oom_action_of(&OOM_ACTION)
}

/// Stores Go `vardef.OOMAction` after sysvar validation.
pub fn set_oom_action(value: &str) {
    store_oom_action(&OOM_ACTION, value);
}

/// The `OOMAction` an `OOM_ACTION` cell holds.
fn oom_action_of(cell: &AtomicU8) -> &'static str {
    if cell.load(Ordering::SeqCst) == OOM_ACTION_LOG {
        tidb_vars::OOM_ACTION_LOG
    } else {
        tidb_vars::OOM_ACTION_CANCEL
    }
}

/// Stores `value` into an `OOM_ACTION` cell.
fn store_oom_action(cell: &AtomicU8, value: &str) {
    cell.store(
        if value.eq_ignore_ascii_case(tidb_vars::OOM_ACTION_LOG) {
            OOM_ACTION_LOG
        } else {
            OOM_ACTION_CANCEL
        },
        Ordering::SeqCst,
    );
}

/// Go `IsMDLEnabled` with the process-global kernel selection made explicit.
///
/// NextGen cannot disable metadata locking; classic mode reads the mutable
/// value changed by [`set_enable_mdl`].
pub fn is_mdl_enabled(next_gen: bool) -> bool {
    next_gen || ENABLE_MDL.load(Ordering::SeqCst)
}

/// Go `SetEnableMDL`: changes the classic-kernel MDL backing value.
pub fn set_enable_mdl(enabled: bool) {
    ENABLE_MDL.store(enabled, Ordering::SeqCst);
}

/// Go `IsReadOnlyVarInNextGen`: checks whether a system variable name is
/// read-only in the next-generation kernel.
pub fn is_read_only_var_in_next_gen(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        tidb_vars::TIDB_ENABLE_MDL
            | tidb_vars::TIDB_MAX_DIST_TASK_NODES
            | tidb_vars::TIDB_DDL_REORG_MAX_WRITE_SPEED
            | tidb_vars::TIDB_DDL_DISK_QUOTA
            | tidb_vars::TIDB_ENABLE_DIST_TASK
            | tidb_vars::TIDB_DDL_ENABLE_FAST_REORG
    )
}

pub mod bounds;
pub mod classification;
pub mod defaults;
/// One function from `sessionctx/variable/sysvar.go` rather than from
/// `vardef`: `GlobalSystemVariableInitialValue`, which decides the value a
/// `Def*` constant above actually takes on a real install. It lives here
/// because both tiers that need it -- the bootstrap writer above this crate
/// and `SET <var> = DEFAULT` in `tidb-session` -- can only share it from a
/// leaf, and because it is pure policy over those same constants.
pub mod global_sysvar_initial;
pub mod modes;
pub mod snapshot;
pub use snapshot::VardefSnapshot;
pub mod option_values;
pub mod runtime_slot;
pub mod sysvar;
pub mod tidb_vars;
pub mod txn_mode;

/// `tidb_mem_oom_action`: what a statement that exceeds
/// `tidb_mem_quota_query` does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OomAction {
    /// `CANCEL`, Go's `vardef.DefTiDBMemOOMAction` -- the PRODUCTION default.
    /// The statement fails with errno 8175.
    ///
    /// Go's own test builds report `LOG` instead, but only because
    /// `GlobalSystemVariableInitialValue` rewrites the initial value when
    /// `intest.InTest` is set; the shipped default is this one (captured).
    #[default]
    Cancel,
    /// `LOG`. The statement RUNS TO COMPLETION and the overrun is logged --
    /// no error, and no `SHOW WARNINGS` row either (captured).
    Log,
}

impl OomAction {
    /// Parses `@@tidb_mem_oom_action`. Go's sysvar is a `TypeEnum` over
    /// exactly `CANCEL`/`LOG`, so an unrecognized string cannot come from a
    /// validated `SET`; treating it as the default keeps the protective
    /// action rather than silently downgrading to logging.
    #[must_use]
    pub fn parse(value: &str) -> Self {
        if value.eq_ignore_ascii_case("LOG") {
            OomAction::Log
        } else {
            OomAction::Cancel
        }
    }
}

/// Go `vardef.TiFlashEnablePipelineMode` (`tidb_enable_tiflash_pipeline_model`).
pub static TI_FLASH_ENABLE_PIPELINE_MODE: AtomicBool = AtomicBool::new(defaults::DEF_TIDB_ENABLE_TIFLASH_PIPELINE_MODE);

/// Go `vardef.ProcessGeneralLog` (`tidb_general_log`).
pub static PROCESS_GENERAL_LOG: AtomicBool = AtomicBool::new(false);

/// Go `vardef.EnableRCReadCheckTS` (`tidb_rc_read_check_ts`).
pub static ENABLE_RC_READ_CHECK_TS: AtomicBool = AtomicBool::new(false);

/// Go `vardef.PersistAnalyzeOptions` (`tidb_persist_analyze_options`).
pub static PERSIST_ANALYZE_OPTIONS: AtomicBool = AtomicBool::new(defaults::DEF_TIDB_PERSIST_ANALYZE_OPTIONS);

/// Go `vardef.StatsLoadPseudoTimeout` (`tidb_stats_load_pseudo_timeout`).
pub static STATS_LOAD_PSEUDO_TIMEOUT: AtomicBool = AtomicBool::new(defaults::DEF_TIDB_STATS_LOAD_PSEUDO_TIMEOUT);

/// Go `vardef.EnableBatchDML` (`tidb_enable_batch_dml`).
pub static ENABLE_BATCH_DML: AtomicBool = AtomicBool::new(false);


/// Go `vardef.EnableNoopVariables` (`tidb_enable_noop_variables`).
pub static ENABLE_NOOP_VARIABLES: AtomicBool = AtomicBool::new(defaults::DEF_TIDB_ENABLE_NOOP_VARIABLES);

/// Go `vardef.EnableTmpStorageOnOOM` (`tidb_enable_tmp_storage_on_oom`).
pub static ENABLE_TMP_STORAGE_ON_OOM: AtomicBool = AtomicBool::new(defaults::DEF_TIDB_ENABLE_TMP_STORAGE_ON_OOM);

/// Go `vardef.EnableBindingUsage` (`tidb_enable_binding_usage`).
pub static ENABLE_BINDING_USAGE: AtomicBool = AtomicBool::new(defaults::DEF_TIDB_ENABLE_BINDING_USAGE);

/// Go `vardef.MLogLogSlowPurge` (`tidb_mlog_log_slow_purge`).
pub static M_LOG_LOG_SLOW_PURGE: AtomicBool = AtomicBool::new(defaults::DEF_TIDB_MLOG_LOG_SLOW_PURGE);

/// Go `vardef.IgnoreInlistPlanDigest` (`tidb_ignore_inlist_plan_digest`).
pub static IGNORE_INLIST_PLAN_DIGEST: AtomicBool = AtomicBool::new(defaults::DEF_TIDB_IGNORE_INLIST_PLAN_DIGEST);

/// Go `vardef.EnableConnectionEventLog` (`tidb_enable_connection_event_log`).
pub static ENABLE_CONNECTION_EVENT_LOG: AtomicBool = AtomicBool::new(defaults::DEF_TIDB_ENABLE_CONNECTION_EVENT_LOG);
/// Go `vardef.EnableAffinityTableGroup` (`tidb_enable_affinity_table_group`).
pub static ENABLE_AFFINITY_TABLE_GROUP: AtomicBool = AtomicBool::new(defaults::DEF_TIDB_ENABLE_AFFINITY_TABLE_GROUP);
/// Go `vardef.AffinityTableGroupMaxGlobalID` (`tidb_affinity_table_group_max_global_id`).
pub static AFFINITY_TABLE_GROUP_MAX_GLOBAL_ID: AtomicI64 =
    AtomicI64::new(defaults::DEF_TIDB_AFFINITY_TABLE_GROUP_MAX_GLOBAL_ID);

/// Go `vardef.EnableDistTask` (`tidb_enable_dist_task`).
pub static ENABLE_DIST_TASK: AtomicBool = AtomicBool::new(defaults::DEF_TIDB_ENABLE_DIST_TASK);

/// Go `vardef.PasswordValidationLength` (`validate_password.length`).
pub static PASSWORD_VALIDATION_LENGTH: AtomicI32 = AtomicI32::new(8);

/// Go `vardef.PasswordValidationMixedCaseCount` (`validate_password.mixed_case_count`).
pub static PASSWORD_VALIDATION_MIXED_CASE_COUNT: AtomicI32 = AtomicI32::new(1);

/// Go `vardef.PasswordValidtaionNumberCount` (`validate_password.number_count`).
pub static PASSWORD_VALIDTAION_NUMBER_COUNT: AtomicI32 = AtomicI32::new(1);

/// Go `vardef.PasswordValidationSpecialCharCount` (`validate_password.special_char_count`).
pub static PASSWORD_VALIDATION_SPECIAL_CHAR_COUNT: AtomicI32 = AtomicI32::new(1);

/// Go `vardef.PasswordHistory` (`password_history`).
pub static PASSWORD_HISTORY: AtomicI64 = AtomicI64::new(defaults::DEF_PASSWORD_REUSE_HISTORY);

/// Go `vardef.PasswordReuseInterval` (`password_reuse_interval`).
pub static PASSWORD_REUSE_INTERVAL: AtomicI64 = AtomicI64::new(defaults::DEF_PASSWORD_REUSE_TIME);

/// Go `vardef.MemQuotaBindingCache` (`tidb_mem_quota_binding_cache`).
pub static MEM_QUOTA_BINDING_CACHE: AtomicI64 = AtomicI64::new(defaults::DEF_TIDB_MEM_QUOTA_BINDING_CACHE);

/// Go `vardef.StatsLoadSyncWait` (`tidb_stats_load_sync_wait`).
pub static STATS_LOAD_SYNC_WAIT: AtomicI64 = AtomicI64::new(defaults::DEF_TIDB_STATS_LOAD_SYNC_WAIT);

/// Go `vardef.QueryLogMaxLen` (`tidb_query_log_max_len`).
pub static QUERY_LOG_MAX_LEN: AtomicI32 = AtomicI32::new(defaults::DEF_TIDB_QUERY_LOG_MAX_LEN as i32);

/// Go `vardef.PagingSizeBytes` (`tidb_paging_size_bytes`).
pub static PAGING_SIZE_BYTES: AtomicI64 = AtomicI64::new(defaults::DEF_PAGING_SIZE_BYTES);

/// Go `vardef.ExpensiveQueryTimeThreshold` (`tidb_expensive_query_time_threshold`).
pub static EXPENSIVE_QUERY_TIME_THRESHOLD: AtomicU64 = AtomicU64::new(defaults::DEF_TIDB_EXPENSIVE_QUERY_TIME_THRESHOLD as u64);

/// Go `vardef.ExpensiveTxnTimeThreshold` (`tidb_expensive_txn_time_threshold`).
pub static EXPENSIVE_TXN_TIME_THRESHOLD: AtomicU64 = AtomicU64::new(defaults::DEF_TIDB_EXPENSIVE_TXN_TIME_THRESHOLD as u64);

/// Go `vardef.EnablePProfSQLCPU` (`tidb_pprof_sql_cpu`).
pub static ENABLE_P_PROF_SQLCPU: AtomicBool = AtomicBool::new(false);

/// Go `vardef.PreparedPlanCacheMemoryGuardRatio`, as its `f64` bits.
pub static PREPARED_PLAN_CACHE_MEMORY_GUARD_RATIO: AtomicU64 =
    AtomicU64::new(defaults::DEF_TIDB_PREP_PLAN_CACHE_MEMORY_GUARD_RATIO.to_bits());

/// Go `vardef.AnalyzeColumnOptions`; empty reads as the default.
pub static ANALYZE_COLUMN_OPTIONS: tidb_goruntime::sync::RwLock<String> = tidb_goruntime::sync::RwLock::new(String::new());

/// Go `vardef.AdvancerCheckPointLagLimit`, in nanoseconds.
pub static ADVANCER_CHECK_POINT_LAG_LIMIT: AtomicI64 =
    AtomicI64::new(defaults::DEF_TIDB_ADVANCER_CHECK_POINT_LAG_LIMIT);

/// Go `vardef.GlobalLogMaxDays` (`tidb_log_file_max_days`), which the server
/// starts at `log.file.max-days`.
pub static GLOBAL_LOG_MAX_DAYS: std::sync::atomic::AtomicI32 = std::sync::atomic::AtomicI32::new(0);

/// Go `vardef.EnableLocalTxn`.
pub static ENABLE_LOCAL_TXN: AtomicBool = AtomicBool::new(defaults::DEF_TIDB_ENABLE_LOCAL_TXN);

/// Go `vardef.DDLReorgMaxWriteSpeed` (`tidb_ddl_reorg_max_write_speed`), in
/// bytes per second; zero is unlimited.
pub static DDL_REORG_MAX_WRITE_SPEED: std::sync::atomic::AtomicI64 =
    std::sync::atomic::AtomicI64::new(defaults::DEF_TIDB_DDL_REORG_MAX_WRITE_SPEED);

/// Go `vardef.DDLSlowOprThreshold` (`ddl_slow_threshold`), in milliseconds.
pub static DDL_SLOW_OPR_THRESHOLD: AtomicU32 = AtomicU32::new(300);
