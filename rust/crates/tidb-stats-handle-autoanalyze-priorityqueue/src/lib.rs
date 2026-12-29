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

//! Go `pkg/statistics/handle/autoanalyze/priorityqueue`.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use chrono::{DateTime, FixedOffset, Timelike, Utc};
use serde::{Serialize, Serializer};
use std::collections::{HashMap, HashSet};
use std::fmt;
use tidb_goruntime::chan::{Receiver, RecvTimeoutError, Sender};
use tidb_goruntime::chan as mpsc;
use std::sync::{Arc, LazyLock};
use tidb_goruntime::sync::{Condvar, Mutex};
use tidb_goruntime::proc::JoinHandle;
use std::time::{Duration, Instant};
use tidb_ddl_notifier::SchemaChangeEvent;
use tidb_log::Field;
use tidb_logutil::{sample_logger_factory, zap_error, SampledLogger, LOG_FIELD_CATEGORY};
use tidb_model::go_runtime::GoShared;
use tidb_model::{ActionType, PartitionDefinition, PartitionInfo, SchemaState, TableInfo};
use tidb_stats::Table;
use tidb_stats_handle_logutil::{stats_err_verbose_sample_logger, stats_logger, stats_sample_logger};

/// Go `EventNone`.
pub const EVENT_NONE: f64 = 0.0;
/// Go `EventNewIndex`.
pub const EVENT_NEW_INDEX: f64 = 2.0;
/// Go `NoRecord` represented as a duration sentinel.
pub const NO_RECORD: i64 = -1;
/// Go `defaultFailedAnalysisWaitTime`.
pub const DEFAULT_FAILED_ANALYSIS_WAIT_TIME: i64 = 30 * 60 * 1_000_000_000;
/// Go `justFailed`.
pub const JUST_FAILED: i64 = 0;

const CHANGE_RATIO_WEIGHT: f64 = 0.6;
const SIZE_WEIGHT: f64 = 0.1;
const ANALYSIS_INTERVAL_WEIGHT: f64 = 0.3;
const UNANALYZED_LAST_ANALYSIS_DURATION: i64 = 30 * 60 * 1_000_000_000;
const LAST_ANALYSIS_DURATION_REFRESH_INTERVAL: Duration = Duration::from_secs(10 * 60);
const DML_CHANGES_FETCH_INTERVAL: Duration = Duration::from_secs(2 * 60);
const MUST_RETRY_JOB_REQUEUE_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// Go `Indicators`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Indicators {
    /// Modified rows divided by the last analyzed count.
    pub change_percentage: f64,
    /// Realtime rows multiplied by the number of columns.
    pub table_size: f64,
    /// Time since the last successful analysis.
    pub last_analysis_duration: i64,
}

/// Go `IndicatorsJSON`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct IndicatorsJson {
    /// Percentage formatted with two fractional digits.
    pub change_percentage: String,
    /// Table size formatted with two fractional digits.
    pub table_size: String,
    /// Go-duration rendering.
    pub last_analysis_duration: String,
}

/// Go `AnalysisJobJSON`. A job type leaves the targets of the other types at
/// Go's nil slice or map, which JSON writes as `null`.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct AnalysisJobJson {
    /// Concrete analysis type.
    #[serde(rename = "type")]
    pub kind: String,
    /// Logical or physical table identity used by the queue.
    pub table_id: i64,
    /// Calculated priority.
    #[serde(serialize_with = "serialize_go_json_f64")]
    pub weight: f64,
    /// Dynamic partition targets.
    pub partition_ids: Option<Vec<i64>>,
    /// Ordinary/static newly added index targets.
    pub index_ids: Option<Vec<i64>>,
    /// Dynamic newly added index targets.
    #[serde(serialize_with = "serialize_partition_index_ids")]
    pub partition_index_ids: Option<HashMap<i64, Vec<i64>>>,
    /// Ranking inputs.
    pub indicators: IndicatorsJson,
    /// Whether index creation supplies the special-event weight.
    pub has_newly_added_index: bool,
}

fn serialize_partition_index_ids<S: Serializer>(
    values: &Option<HashMap<i64, Vec<i64>>>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match values {
        None => serializer.serialize_none(),
        Some(values) => tidb_model::serde_helpers::go_int_key_map(values, serializer),
    }
}

fn serialize_go_json_f64<S>(value: &f64, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    if !value.is_finite() {
        return Err(serde::ser::Error::custom(format!(
            "json: unsupported value: {}",
            if value.is_nan() {
                "NaN"
            } else if value.is_sign_positive() {
                "+Inf"
            } else {
                "-Inf"
            }
        )));
    }
    tidb_stringutil::serialize_go_float(value, serializer)
}

/// Rust ownership form of Go's three concrete `AnalysisJob` implementations.
#[derive(Clone, Debug)]
pub enum AnalysisJob {
    /// Go `NonPartitionedTableAnalysisJob`.
    NonPartitioned(NonPartitionedTableAnalysisJob),
    /// Go `StaticPartitionedTableAnalysisJob`.
    StaticPartitioned(StaticPartitionedTableAnalysisJob),
    /// Go `DynamicPartitionedTableAnalysisJob`.
    DynamicPartitioned(DynamicPartitionedTableAnalysisJob),
}

/// Go `NonPartitionedTableAnalysisJob`.
#[derive(Clone, Debug, Default)]
pub struct NonPartitionedTableAnalysisJob {
    /// Physical table ID.
    pub table_id: i64,
    /// Missing public indexes.
    pub index_ids: HashSet<i64>,
    /// Ranking inputs.
    pub indicators: Indicators,
    /// Requested statistics version.
    pub table_stats_version: i32,
    /// Whether a v1-to-v2 rewrite warning is required.
    pub need_version_rewrite_warning: bool,
    /// Priority score.
    pub weight: f64,
    /// Lazily resolved schema name.
    pub schema_name: String,
    /// Lazily resolved table name.
    pub table_name: String,
    /// Lazily resolved index names.
    pub index_names: Vec<String>,
}

/// Go `StaticPartitionedTableAnalysisJob`.
#[derive(Clone, Debug, Default)]
pub struct StaticPartitionedTableAnalysisJob {
    /// Logical table ID.
    pub global_table_id: i64,
    /// Physical partition ID, also the queue key.
    pub static_partition_id: i64,
    /// Missing public indexes.
    pub index_ids: HashSet<i64>,
    /// Ranking inputs.
    pub indicators: Indicators,
    /// Requested statistics version.
    pub table_stats_version: i32,
    /// Whether a v1-to-v2 rewrite warning is required.
    pub need_version_rewrite_warning: bool,
    /// Priority score.
    pub weight: f64,
    /// Lazily resolved schema name.
    pub schema_name: String,
    /// Lazily resolved logical-table name.
    pub global_table_name: String,
    /// Lazily resolved partition name.
    pub static_partition_name: String,
    /// Lazily resolved index names.
    pub index_names: Vec<String>,
}

/// Go `DynamicPartitionedTableAnalysisJob`.
#[derive(Clone, Debug, Default)]
pub struct DynamicPartitionedTableAnalysisJob {
    /// Logical table ID, also the queue key.
    pub global_table_id: i64,
    /// Partitions needing full analysis.
    pub partition_ids: HashSet<i64>,
    /// Missing index ID to physical partition IDs.
    pub partition_index_ids: HashMap<i64, Vec<i64>>,
    /// Ranking inputs.
    pub indicators: Indicators,
    /// Requested statistics version.
    pub table_stats_version: i32,
    /// Whether a v1-to-v2 rewrite warning is required.
    pub need_version_rewrite_warning: bool,
    /// Priority score.
    pub weight: f64,
    /// Lazily resolved schema name.
    pub schema_name: String,
    /// Lazily resolved logical-table name.
    pub global_table_name: String,
    /// Lazily resolved full-analysis partition names.
    pub partition_names: Vec<String>,
    /// Lazily resolved index name to partition names.
    pub partition_index_names: HashMap<String, Vec<String>>,
}

/// Current metadata lookup result consumed by Go `ValidateAndPrepare`.
#[derive(Clone, Debug)]
pub enum TableLookup {
    /// `InfoSchema.TableInfoByID` did not find the table.
    TableMissing,
    /// The table exists but `InfoSchema.SchemaByID` did not find its schema.
    SchemaMissing,
    /// Both current table and schema metadata exist.
    Found {
        /// Original-case schema name.
        schema_name: String,
        /// Current logical table metadata.
        table: Arc<TableInfo>,
    },
}

/// Rust ownership boundary for Go's session, statistics handle, and process
/// tracker arguments used by `ValidateAndPrepare` and `Analyze`.
pub trait AnalysisJobContext {
    /// Resolve the current logical table and schema.
    fn lookup_table(&self, table_id: i64) -> TableLookup;

    /// Execute Go `GetLastFailedAnalysisDuration`.
    fn last_failed_analysis_duration(
        &self,
        schema: &str,
        table: &str,
        partitions: &[String],
    ) -> Result<i64, String>;

    /// Execute Go `GetAverageAnalysisDuration`.
    fn average_analysis_duration(
        &self,
        schema: &str,
        table: &str,
        partitions: &[String],
    ) -> Result<i64, String>;

    /// Go `Runner.AutoAnalyze`: runs one generated statement of table
    /// `table_id` and reports whether it succeeded.
    fn auto_analyze(
        &self,
        stats_version: i32,
        need_version_rewrite_warning: bool,
        table_id: i64,
        sql: &str,
        arguments: &[String],
    ) -> bool;

    /// Live Go `vardef.AutoAnalyzePartitionBatchSize` read when a dynamic
    /// partition job begins execution.
    fn auto_analyze_partition_batch_size(&self) -> usize;
}

/// What an [`AnalysisPriorityQueue`] reads: Go's `pool`, `tables`,
/// `statsCache` and `tableStats` arguments of `NewAnalysisPriorityQueue`.
pub trait PriorityQueueSource: AnalysisJobContext + Send + Sync {
    /// Go `StatsCache.GetNextCheckVersionWithOffset`. Queue operations call
    /// this before scanning the cache so DML committed during a long scan is
    /// observed again rather than missed.
    fn get_next_check_version_with_offset(&self) -> u64;

    /// What an operation that makes jobs reads inside
    /// `statsutil.CallWithSCtx(pq.pool.SPool(), ..., FlagWrapTxn)`.
    fn queue_session(&self) -> Result<QueueSession, String>;

    /// Go `statsutil.GetStartTS` of such a session.
    fn get_start_ts(&self) -> Result<u64, String>;

    /// Go `meta.IterAllTables` at `current_ts`, without the tables of memory
    /// and system databases. It calls `visit` serially and keeps no table.
    fn iter_user_tables(
        &self,
        current_ts: u64,
        visit: &mut (dyn FnMut(&TableInfo) + Send),
    ) -> Result<(), String>;

    /// Go `StatsCache.Values`.
    fn stats_cache_values(&self) -> Vec<Arc<Table>>;

    /// Go `StatsCache.Get`.
    fn stats_cache_get(&self, table_id: i64) -> Option<Arc<Table>>;

    /// Go `NonPseudoPhysicalTableStatsGetter.GetNonPseudoPhysicalTableStats`.
    fn get_non_pseudo_physical_table_stats(&self, physical_id: i64) -> Option<Arc<Table>>;

    /// Go `TableInfoGetter.TableInfoByID` in the latest schema: a
    /// partition's is its parent table.
    fn table_info_by_id(&self, physical_id: i64) -> Option<GoShared<TableInfo>>;
}

/// What a queue operation reads from its session.
#[derive(Clone, Debug)]
pub struct QueueSession {
    /// Go `lockstats.QueryLockedTables`.
    pub locked_tables: HashSet<i64>,
    /// Go `SessionVars.PartitionPruneMode`.
    pub prune_mode: PartitionPruneMode,
    /// `tidb_auto_analyze_ratio` of Go `exec.GetAutoAnalyzeParameters`.
    pub auto_analyze_ratio: f64,
    /// Go `SessionVars.AnalyzeVersion`.
    pub analyze_version: i32,
    /// Go `statsutil.GetStartTS`.
    pub current_ts: u64,
}

impl QueueSession {
    fn job_factory(&self) -> AnalysisJobFactory {
        AnalysisJobFactory::new(self.auto_analyze_ratio, self.current_ts, self.analyze_version)
    }

    /// The definitions of `partition_info` that are not locked.
    fn unlocked(&self, partition_info: &PartitionInfo) -> Vec<PartitionDefinition> {
        let mut definitions = partition_info.definitions.snapshot();
        definitions.retain(|definition| !self.locked_tables.contains(&definition.id));
        definitions
    }
}

/// Go `ValidateAndPrepare` result plus its failure-hook retry decision.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ValidationResult {
    /// Whether the prepared job may execute.
    pub valid: bool,
    /// Go's exact skip reason, empty on success.
    pub reason: String,
    /// Argument passed to Go's failure hook.
    pub must_retry: bool,
}

impl ValidationResult {
    fn valid() -> Self {
        Self {
            valid: true,
            reason: String::new(),
            must_retry: false,
        }
    }

    fn invalid(reason: impl Into<String>, must_retry: bool) -> Self {
        Self {
            valid: false,
            reason: reason.into(),
            must_retry,
        }
    }
}

impl AnalysisJob {
    fn analyze_type(&self) -> &'static str {
        match self {
            Self::NonPartitioned(job) if job.index_ids.is_empty() => "analyzeTable",
            Self::NonPartitioned(_) => "analyzeIndex",
            Self::StaticPartitioned(job) if job.index_ids.is_empty() => "analyzeStaticPartition",
            Self::StaticPartitioned(_) => "analyzeStaticPartitionIndex",
            Self::DynamicPartitioned(job) if job.partition_index_ids.is_empty() => {
                "analyzeDynamicPartition"
            }
            Self::DynamicPartitioned(_) => "analyzeDynamicPartitionIndex",
        }
    }

    /// Go `GetTableID`.
    pub const fn table_id(&self) -> i64 {
        match self {
            Self::NonPartitioned(job) => job.table_id,
            Self::StaticPartitioned(job) => job.static_partition_id,
            Self::DynamicPartitioned(job) => job.global_table_id,
        }
    }

    /// Go `GetWeight`.
    pub const fn weight(&self) -> f64 {
        match self {
            Self::NonPartitioned(job) => job.weight,
            Self::StaticPartitioned(job) => job.weight,
            Self::DynamicPartitioned(job) => job.weight,
        }
    }

    /// Go `SetWeight`.
    pub fn set_weight(&mut self, weight: f64) {
        match self {
            Self::NonPartitioned(job) => job.weight = weight,
            Self::StaticPartitioned(job) => job.weight = weight,
            Self::DynamicPartitioned(job) => job.weight = weight,
        }
    }

    /// Go `GetIndicators`.
    pub const fn indicators(&self) -> Indicators {
        match self {
            Self::NonPartitioned(job) => job.indicators,
            Self::StaticPartitioned(job) => job.indicators,
            Self::DynamicPartitioned(job) => job.indicators,
        }
    }

    /// Go `SetIndicators`.
    pub fn set_indicators(&mut self, indicators: Indicators) {
        match self {
            Self::NonPartitioned(job) => job.indicators = indicators,
            Self::StaticPartitioned(job) => job.indicators = indicators,
            Self::DynamicPartitioned(job) => job.indicators = indicators,
        }
    }

    /// Go `HasNewlyAddedIndex`.
    pub fn has_newly_added_index(&self) -> bool {
        match self {
            Self::NonPartitioned(job) => !job.index_ids.is_empty(),
            Self::StaticPartitioned(job) => !job.index_ids.is_empty(),
            Self::DynamicPartitioned(job) => !job.partition_index_ids.is_empty(),
        }
    }

    /// Go `IsDynamicPartitionedTableAnalysisJob`.
    pub const fn is_dynamic_partitioned_table_analysis_job(&self) -> bool {
        matches!(self, Self::DynamicPartitioned(_))
    }

    /// Go `AsJSON`.
    pub fn as_json(&self) -> AnalysisJobJson {
        let indicators = self.indicators();
        let common =
            |kind: &str,
             table_id: i64,
             partition_ids: Option<Vec<i64>>,
             index_ids: Option<Vec<i64>>,
             partition_index_ids: Option<HashMap<i64, Vec<i64>>>| AnalysisJobJson {
                kind: kind.to_owned(),
                table_id,
                weight: self.weight(),
                partition_ids,
                index_ids,
                partition_index_ids,
                indicators: IndicatorsJson {
                    change_percentage: format!("{:.2}%", indicators.change_percentage * 100.0),
                    table_size: format!("{:.2}", indicators.table_size),
                    last_analysis_duration: tidb_goruntime::go_duration::format_go_duration(indicators.last_analysis_duration),
                },
                has_newly_added_index: self.has_newly_added_index(),
            };
        match self {
            Self::NonPartitioned(job) => common(
                self.analyze_type(),
                job.table_id,
                None,
                Some(job.index_ids.iter().copied().collect()),
                None,
            ),
            Self::StaticPartitioned(job) => common(
                self.analyze_type(),
                job.static_partition_id,
                None,
                Some(job.index_ids.iter().copied().collect()),
                None,
            ),
            Self::DynamicPartitioned(job) => common(
                self.analyze_type(),
                job.global_table_id,
                Some(job.partition_ids.iter().copied().collect()),
                None,
                Some(job.partition_index_ids.clone()),
            ),
        }
    }

    /// Go `ValidateAndPrepare` for all three concrete job types.
    pub fn validate_and_prepare<C: AnalysisJobContext + ?Sized>(
        &mut self,
        context: &C,
    ) -> ValidationResult {
        match self {
            Self::NonPartitioned(job) => job.validate_and_prepare(context),
            Self::StaticPartitioned(job) => job.validate_and_prepare(context),
            Self::DynamicPartitioned(job) => job.validate_and_prepare(context),
        }
    }

    /// Go `Analyze` for all three concrete job types.
    pub fn analyze<C: AnalysisJobContext + ?Sized>(&self, context: &C) -> bool {
        match self {
            Self::NonPartitioned(job) => job.analyze(context),
            Self::StaticPartitioned(job) => job.analyze(context),
            Self::DynamicPartitioned(job) => job.analyze(context),
        }
    }
}

impl fmt::Display for AnalysisJob {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NonPartitioned(job) => write!(
                formatter,
                "NonPartitionedTableAnalysisJob:\n\tAnalyzeType: {}\n\tIndexes: {}\n\tSchema: {}\n\tTable: {}\n\tTableID: {}\n\tTableStatsVer: {}\n\tChangePercentage: {:.6}\n\tTableSize: {:.2}\n\tLastAnalysisDuration: {}\n\tWeight: {:.6}\n",
                self.analyze_type(),
                job.index_names.join(", "),
                job.schema_name,
                job.table_name,
                job.table_id,
                job.table_stats_version,
                job.indicators.change_percentage,
                job.indicators.table_size,
                tidb_goruntime::go_duration::format_go_duration(job.indicators.last_analysis_duration),
                job.weight,
            ),
            Self::StaticPartitioned(job) => write!(
                formatter,
                "StaticPartitionedTableAnalysisJob:\n\tAnalyzeType: {}\n\tIndexes: {}\n\tSchema: {}\n\tGlobalTable: {}\n\tGlobalTableID: {}\n\tStaticPartition: {}\n\tStaticPartitionID: {}\n\tTableStatsVer: {}\n\tChangePercentage: {:.6}\n\tTableSize: {:.2}\n\tLastAnalysisDuration: {}\n\tWeight: {:.6}\n",
                self.analyze_type(),
                job.index_names.join(", "),
                job.schema_name,
                job.global_table_name,
                job.global_table_id,
                job.static_partition_name,
                job.static_partition_id,
                job.table_stats_version,
                job.indicators.change_percentage,
                job.indicators.table_size,
                tidb_goruntime::go_duration::format_go_duration(job.indicators.last_analysis_duration),
                job.weight,
            ),
            Self::DynamicPartitioned(job) => write!(
                formatter,
                "DynamicPartitionedTableAnalysisJob:\n\tAnalyzeType: {}\n\tPartitions: {}\n\tPartitionIndexes: {}\n\tSchema: {}\n\tGlobal Table: {}\n\tGlobal TableID: {}\n\tTableStatsVer: {}\n\tChangePercentage: {:.6}\n\tTableSize: {:.2}\n\tLastAnalysisDuration: {}\n\tWeight: {:.6}\n",
                self.analyze_type(),
                job.partition_names.join(", "),
                format_go_string_slice_map(&job.partition_index_names),
                job.schema_name,
                job.global_table_name,
                job.global_table_id,
                job.table_stats_version,
                job.indicators.change_percentage,
                job.indicators.table_size,
                tidb_goruntime::go_duration::format_go_duration(job.indicators.last_analysis_duration),
                job.weight,
            ),
        }
    }
}

fn format_go_string_slice_map(values: &HashMap<String, Vec<String>>) -> String {
    let mut entries = values.iter().collect::<Vec<_>>();
    entries.sort_by(|left, right| left.0.cmp(right.0));
    format!(
        "map[{}]",
        entries
            .into_iter()
            .map(|(key, values)| format!("{key}:[{}]", values.join(" ")))
            .collect::<Vec<_>>()
            .join(" ")
    )
}

/// Go `PriorityCalculator`.
#[derive(Clone, Copy, Debug, Default)]
pub struct PriorityCalculator;

impl PriorityCalculator {
    /// Go `CalculateWeight`.
    pub fn calculate_weight(self, job: &AnalysisJob) -> f64 {
        let indicators = job.indicators();
        let change_ratio = 100.0 * indicators.change_percentage;
        CHANGE_RATIO_WEIGHT * (1.0 + change_ratio).log10()
            + SIZE_WEIGHT * (1.0 - (1.0 + indicators.table_size).log10())
            + ANALYSIS_INTERVAL_WEIGHT
                * (1.0 + ((indicators.last_analysis_duration as f64) / 1_000_000_000.0).sqrt())
                    .log10()
            + self.get_special_event(job)
    }

    /// Go `GetSpecialEvent`.
    pub fn get_special_event(self, job: &AnalysisJob) -> f64 {
        if job.has_newly_added_index() {
            EVENT_NEW_INDEX
        } else {
            EVENT_NONE
        }
    }
}

/// Go `pqHeapImpl`, a keyed max heap.
#[derive(Debug, Default)]
pub struct PqHeapImpl {
    // A table ID points to a job slot for its entire stay in the heap.
    index: hashbrown::HashMap<i64, usize>,
    jobs: Vec<Option<HeapJob>>,
    free: Vec<usize>,
    // Sifts read weights directly and only move these small entries.
    queue: Vec<HeapEntry>,
}

#[derive(Debug)]
struct HeapJob {
    job: AnalysisJob,
    position: usize,
}

#[derive(Debug)]
struct HeapEntry {
    slot: usize,
    weight: f64,
}

/// Errors exposed by Go's heap and queue initialization gates.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueueError {
    /// Go `ErrHeapIsEmpty`.
    HeapIsEmpty,
    /// Go `errors.New("object not found")`.
    ObjectNotFound,
    /// Go `notInitializedErrMsg`.
    NotInitialized,
}

/// Errors returned by queue operations that read the owned production source.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueueRuntimeError {
    /// Queue lifecycle/heap API error.
    Queue(QueueError),
    /// Session, cache, or InfoSchema snapshot failure.
    Source(String),
}

impl fmt::Display for QueueRuntimeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Queue(error) => error.fmt(formatter),
            Self::Source(error) => formatter.write_str(error),
        }
    }
}

impl std::error::Error for QueueRuntimeError {}

impl From<QueueError> for QueueRuntimeError {
    fn from(error: QueueError) -> Self {
        Self::Queue(error)
    }
}

impl fmt::Display for QueueError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::HeapIsEmpty => "heap is empty",
            Self::ObjectNotFound => "object not found",
            Self::NotInitialized => "priority queue not initialized",
        })
    }
}

impl std::error::Error for QueueError {}

impl PqHeapImpl {
    /// Go `newHeap`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `addOrUpdate`/`update`.
    pub fn add_or_update(&mut self, job: AnalysisJob) {
        use hashbrown::hash_map::Entry;

        let weight = job.weight();
        match self.index.entry(job.table_id()) {
            Entry::Occupied(entry) => {
                let item = self.jobs[*entry.get()]
                    .as_mut()
                    .expect("indexed job exists");
                item.job = job;
                let position = item.position;
                self.queue[position].weight = weight;
                self.fix(position);
            }
            Entry::Vacant(entry) => {
                let position = self.queue.len();
                let item = Some(HeapJob { job, position });
                let slot = if let Some(slot) = self.free.pop() {
                    self.jobs[slot] = item;
                    slot
                } else {
                    self.jobs.push(item);
                    self.jobs.len() - 1
                };
                entry.insert(slot);
                self.queue.push(HeapEntry { slot, weight });
                self.sift_up(position);
            }
        }
    }

    /// Go `delete`.
    pub fn delete(&mut self, table_id: i64) -> Result<AnalysisJob, QueueError> {
        let slot = *self
            .index
            .get(&table_id)
            .ok_or(QueueError::ObjectNotFound)?;
        let position = self.heap_job(slot).position;
        Ok(self.remove_at(position))
    }

    /// Go `peek`.
    pub fn peek(&self) -> Result<&AnalysisJob, QueueError> {
        self.queue
            .first()
            .map(|entry| &self.heap_job(entry.slot).job)
            .ok_or(QueueError::HeapIsEmpty)
    }

    /// Go `pop`.
    pub fn pop(&mut self) -> Result<AnalysisJob, QueueError> {
        if self.queue.is_empty() {
            return Err(QueueError::HeapIsEmpty);
        }
        Ok(self.remove_at(0))
    }

    /// Go `getByKey`.
    #[must_use]
    pub fn get(&self, table_id: i64) -> Option<&AnalysisJob> {
        self.index
            .get(&table_id)
            .map(|&slot| &self.heap_job(slot).job)
    }

    /// Go `list`.
    pub fn list(&self) -> impl Iterator<Item = &AnalysisJob> {
        self.index.values().map(|&slot| &self.heap_job(slot).job)
    }

    /// Go `ListKeys`.
    pub fn keys(&self) -> impl Iterator<Item = i64> + '_ {
        self.index.keys().copied()
    }

    /// Go `isEmpty`.
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// Go `len`.
    pub fn len(&self) -> usize {
        self.queue.len()
    }

    fn remove_at(&mut self, position: usize) -> AnalysisJob {
        let last = self.queue.len() - 1;
        if position != last {
            self.swap(position, last);
        }
        let slot = self.queue.pop().expect("heap position exists").slot;
        let item = self.jobs[slot].take().expect("indexed job exists");
        self.index.remove(&item.job.table_id());
        self.free.push(slot);
        if position < last {
            self.fix(position);
        }
        item.job
    }

    fn fix(&mut self, position: usize) {
        if !self.sift_down(position) {
            self.sift_up(position);
        }
    }

    fn sift_up(&mut self, mut position: usize) {
        while position > 0 {
            let parent = (position - 1) / 2;
            if !self.greater(position, parent) {
                break;
            }
            self.swap(position, parent);
            position = parent;
        }
    }

    fn sift_down(&mut self, start: usize) -> bool {
        let mut position = start;
        loop {
            let left = position * 2 + 1;
            if left >= self.queue.len() {
                break;
            }
            let right = left + 1;
            let larger = if right < self.queue.len() && self.greater(right, left) {
                right
            } else {
                left
            };
            if !self.greater(larger, position) {
                break;
            }
            self.swap(position, larger);
            position = larger;
        }
        position != start
    }

    fn greater(&self, left: usize, right: usize) -> bool {
        self.queue[left].weight > self.queue[right].weight
    }

    fn swap(&mut self, left: usize, right: usize) {
        self.queue.swap(left, right);
        for position in [left, right] {
            let slot = self.queue[position].slot;
            self.jobs[slot]
                .as_mut()
                .expect("indexed job exists")
                .position = position;
        }
    }

    fn heap_job(&self, slot: usize) -> &HeapJob {
        self.jobs[slot].as_ref().expect("indexed job exists")
    }
}

/// Go `variable.PartitionPruneMode` as consumed by this package.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PartitionPruneMode {
    /// One queue job per physical partition.
    Static,
    /// One queue job per logical partitioned table.
    Dynamic,
}

/// Go notifier's only externally returned queue-handler error.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DdlHandleError {
    /// Go `notifier.ErrNotReadyRetryLater`.
    NotReadyRetryLater,
}

impl fmt::Display for DdlHandleError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("not ready, retry later")
    }
}

impl std::error::Error for DdlHandleError {}

#[derive(Debug, Default)]
struct QueueState {
    initialized: bool,
    heap: PqHeapImpl,
    running_jobs: HashSet<i64>,
    must_retry_jobs: HashSet<i64>,
    last_dml_update_fetch_timestamp: u64,
}

/// Go `AnalysisPriorityQueue` synchronized state and APIs.
pub struct AnalysisPriorityQueue {
    vardef: Arc<tidb_vardef::VardefSnapshot>,
    source: Arc<dyn PriorityQueueSource>,
    state: Mutex<QueueState>,
    stopped: Condvar,
    worker: Mutex<Option<QueueWorker>>,
    calculator: PriorityCalculator,
}

/// One popped job carrying Go's registered success/failure hooks.
pub struct RunningAnalysisJob {
    job: AnalysisJob,
    queue: std::sync::Weak<AnalysisPriorityQueue>,
}

/// Go `AnalysisJob.String`.
impl fmt::Display for RunningAnalysisJob {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.job.fmt(formatter)
    }
}

impl RunningAnalysisJob {
    /// Go `GetTableID`.
    pub fn table_id(&self) -> i64 {
        self.job.table_id()
    }

    /// Go `HasNewlyAddedIndex`.
    pub fn has_newly_added_index(&self) -> bool {
        self.job.has_newly_added_index()
    }

    /// Go `ValidateAndPrepare`, including its failure-hook side effect.
    pub fn validate_and_prepare(&mut self) -> ValidationResult {
        let Some(queue) = self.queue.upgrade() else {
            return ValidationResult::invalid("priority queue not initialized", false);
        };
        let result = self.job.validate_and_prepare(queue.source.as_ref());
        if !result.valid {
            queue.finish_failure(self.job.table_id(), result.must_retry);
        }
        result
    }

    /// Go `Analyze`, including the registered success/failure hook, which
    /// Go defers: it also runs when the job panics.
    pub fn analyze(self) -> bool {
        let Some(queue) = self.queue.upgrade() else {
            return false;
        };
        let analyzed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.job.analyze(queue.source.as_ref())
        }));
        let success = matches!(analyzed, Ok(true));
        if success {
            queue.finish_success(self.job.table_id());
        } else {
            queue.finish_failure(self.job.table_id(), true);
        }
        if let Err(panic) = analyzed {
            std::panic::resume_unwind(panic);
        }
        success
    }
}

struct QueueWorker {
    stop: Sender<()>,
    join: JoinHandle<()>,
}

impl AnalysisPriorityQueue {
    /// Go `NewAnalysisPriorityQueue` without starting `Initialize`.
    pub fn new(source: Arc<dyn PriorityQueueSource>) -> Arc<Self> {
        Self::new_for_keyspace(source, tidb_vardef::snapshot::process())
    }

    /// Bind the queue to its domain. Notifier callbacks may run on another
    /// thread and must see later changes to this domain's auto-analyze flag.
    pub fn new_for_keyspace(
        source: Arc<dyn PriorityQueueSource>,
        vardef: Arc<tidb_vardef::VardefSnapshot>,
    ) -> Arc<Self> {
        Arc::new(Self {
            vardef,
            source,
            state: Mutex::new(QueueState::default()),
            stopped: Condvar::new(),
            worker: Mutex::new(None),
            calculator: PriorityCalculator,
        })
    }

    /// Go `Initialize`.
    pub fn initialize(self: &Arc<Self>) -> Result<(), QueueRuntimeError> {
        let mut state = self.lock_state();
        if state.initialized {
            stats_logger().warn("Priority queue already initialized", &[]);
            return Ok(());
        }
        let start = Instant::now();
        if let Err(error) = self.rebuild_without_lock(&mut state) {
            stats_logger().error(
                "Failed to initialize priority queue",
                &[zap_error(&error), Field::duration("duration", start.elapsed())],
            );
            return Err(error);
        }
        state.running_jobs = HashSet::new();
        state.must_retry_jobs = HashSet::new();
        state.initialized = true;
        let (stop, receiver) = mpsc::unbounded();
        let queue = Arc::downgrade(self);
        let join = tidb_goruntime::go::spawn(move || {
            let Some(queue) = queue.upgrade() else {
                return;
            };
            // Go `pq.wg.RunWithRecover(pq.run, nil)`.
            if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| queue.run(receiver))) {
                tidb_logutil::log_wait_group_panic(panic.as_ref());
            }
            queue.reset_sync_fields();
        });
        *self.lock_worker() = Some(QueueWorker { stop, join });
        stats_logger().info("Priority queue initialized", &[Field::duration("duration", start.elapsed())]);
        Ok(())
    }

    /// Go `Rebuild`, replacing the heap while retaining lifecycle state.
    pub fn rebuild(&self) -> Result<(), QueueRuntimeError> {
        let mut state = self.lock_state();
        Self::require_initialized(&state)?;
        self.rebuild_without_lock(&mut state)
    }

    /// Go `rebuildWithoutLock`.
    fn rebuild_without_lock(&self, state: &mut QueueState) -> Result<(), QueueRuntimeError> {
        state.heap = PqHeapImpl::new();
        // Read before the scan, which can take a minute: the changes made
        // during it are processed again rather than missed.
        let next_check_version = self.source.get_next_check_version_with_offset();
        self.fetch_all_tables_and_build_analysis_jobs(state)
            .map_err(QueueRuntimeError::Source)?;
        state.last_dml_update_fetch_timestamp = next_check_version;
        Ok(())
    }

    /// Go `fetchAllTablesAndBuildAnalysisJobs`: the jobs are made during the
    /// scan, since keeping every table until its end can use up the memory.
    fn fetch_all_tables_and_build_analysis_jobs(&self, state: &mut QueueState) -> Result<(), String> {
        let session = self.source.queue_session()?;
        let factory = session.job_factory();
        let start = Instant::now();
        let mut table_count = 0;
        self.source.iter_user_tables(session.current_ts, &mut |table| {
            table_count += 1;
            self.push_jobs_for_table(state, &session, factory, table);
        })?;
        stats_logger().info(
            "Fetched all tables",
            &[
                Field::new("tableCount", tidb_log::Value::I64(table_count)),
                Field::duration("duration", start.elapsed()),
            ],
        );
        Ok(())
    }

    /// Go `fetchAllTablesAndBuildAnalysisJobs`' `pushJobsForTable`.
    fn push_jobs_for_table(
        &self,
        state: &mut QueueState,
        session: &QueueSession,
        factory: AnalysisJobFactory,
        table: &TableInfo,
    ) {
        if session.locked_tables.contains(&table.id) || !is_table_handled_by_priority_queue(table) {
            return;
        }
        let Some(partition_info) = table.get_partition_info() else {
            let job = self
                .source
                .get_non_pseudo_physical_table_stats(table.id)
                .and_then(|stats| factory.create_non_partitioned_table_analysis_job(table, &stats));
            return self.push_without_lock(state, job);
        };
        let partition_stats = get_partition_stats(self.source.as_ref(), &session.unlocked(&partition_info.read()));
        match session.prune_mode {
            PartitionPruneMode::Static => {
                for (partition, stats) in &partition_stats {
                    let job = factory.create_static_partition_analysis_job(table, partition.id, stats);
                    self.push_without_lock(state, job);
                }
            }
            PartitionPruneMode::Dynamic => {
                let job = self
                    .source
                    .get_non_pseudo_physical_table_stats(table.id)
                    .and_then(|stats| {
                        factory.create_dynamic_partitioned_table_analysis_job(table, &stats, &partition_stats)
                    });
                self.push_without_lock(state, job);
            }
        }
    }

    /// Go `ProcessDMLChanges`: the tables whose statistics changed since the
    /// last call.
    pub fn process_dml_changes(&self) {
        let mut state = self.lock_state();
        if !state.initialized {
            return;
        }
        let start = Instant::now();
        // Read before the cache, so that changes made meanwhile are processed
        // again rather than missed.
        let new_max_version = self.source.get_next_check_version_with_offset();
        let session = match self.source.queue_session() {
            Ok(session) => session,
            Err(error) => {
                stats_err_verbose_sample_logger().error("Failed to process DML changes", &[zap_error(&error)]);
                return;
            }
        };
        let last_fetch_timestamp = state.last_dml_update_fetch_timestamp;
        for stats in self.source.stats_cache_values() {
            if stats.version > last_fetch_timestamp {
                self.process_table_stats(&mut state, &session, &stats);
            }
        }
        if new_max_version > last_fetch_timestamp {
            queue_sampler_logger().info(
                "Updating last fetch timestamp",
                &[Field::new("new_max_version", tidb_log::Value::U64(new_max_version))],
            );
            state.last_dml_update_fetch_timestamp = new_max_version;
        }
        log_slow("DML changes processed", start);
    }

    /// Go `processTableStats`.
    fn process_table_stats(&self, state: &mut QueueState, session: &QueueSession, stats: &Table) {
        if !stats.is_eligible_for_analysis() {
            return;
        }
        let factory = session.job_factory();
        let physical_id = stats.hist_coll.physical_id;
        // The changes of a dynamic partitioned table's partitions always take
        // the first branch, which makes the whole table's job again.
        let job = match state.heap.get(physical_id).cloned() {
            None => self.try_create_job(session, factory, stats),
            Some(_) if session.locked_tables.contains(&physical_id) => {
                let _ = state.heap.delete(physical_id);
                return;
            }
            Some(old_job) => self.try_update_job(factory, stats, old_job),
        };
        self.push_without_lock(state, job);
    }

    /// Go `tryCreateJob`.
    fn try_create_job(
        &self,
        session: &QueueSession,
        factory: AnalysisJobFactory,
        stats: &Table,
    ) -> Option<AnalysisJob> {
        let physical_id = stats.hist_coll.physical_id;
        let Some(table_info) = self.source.table_info_by_id(physical_id) else {
            stats_logger().warn(
                "Table info not found for table id",
                &[Field::new("tableID", tidb_log::Value::I64(physical_id))],
            );
            return None;
        };
        let table = table_info.read();
        if !is_table_handled_by_priority_queue(&table) {
            return None;
        }
        let Some(partition_info) = table.get_partition_info() else {
            if session.locked_tables.contains(&table.id) {
                return None;
            }
            return factory.create_non_partitioned_table_analysis_job(&table, stats);
        };
        let partition_info = partition_info.read();
        match session.prune_mode {
            PartitionPruneMode::Static => {
                // The statistics of the parent table find no definition: it
                // is not analyzed in static mode.
                let is_partition = partition_info
                    .definitions
                    .with_visible(|definitions| definitions.iter().any(|definition| definition.id == physical_id));
                if !is_partition || session.locked_tables.contains(&physical_id) {
                    return None;
                }
                factory.create_static_partition_analysis_job(&table, physical_id, stats)
            }
            PartitionPruneMode::Dynamic => {
                if session.locked_tables.contains(&table.id) {
                    return None;
                }
                let global_stats = self.source.get_non_pseudo_physical_table_stats(table.id)?;
                let partition_stats = get_partition_stats(self.source.as_ref(), &session.unlocked(&partition_info));
                factory.create_dynamic_partitioned_table_analysis_job(&table, &global_stats, &partition_stats)
            }
        }
    }

    /// Go `tryUpdateJob`.
    fn try_update_job(
        &self,
        factory: AnalysisJobFactory,
        stats: &Table,
        mut old_job: AnalysisJob,
    ) -> Option<AnalysisJob> {
        // One changed partition cannot be updated alone, so the job of a
        // dynamic partitioned table is made again.
        if matches!(old_job, AnalysisJob::DynamicPartitioned(_)) {
            let physical_id = stats.hist_coll.physical_id;
            let Some(table_info) = self.source.table_info_by_id(physical_id) else {
                stats_logger().warn(
                    "Table info not found during updating job",
                    &[
                        Field::new("tableID", tidb_log::Value::I64(physical_id)),
                        Field::string("job", old_job.to_string()),
                    ],
                );
                return None;
            };
            let table = table_info.read();
            let definitions = table.get_partition_info()?.read().definitions.snapshot();
            let partition_stats = get_partition_stats(self.source.as_ref(), &definitions);
            return factory.create_dynamic_partitioned_table_analysis_job(&table, stats, &partition_stats);
        }
        let mut indicators = old_job.indicators();
        indicators.change_percentage = factory.change_percentage(stats);
        indicators.table_size = factory.table_size(stats);
        old_job.set_indicators(indicators);
        Some(old_job)
    }

    /// Go `RequeueMustRetryJobs`.
    pub fn requeue_must_retry_jobs(&self) {
        let mut state = self.lock_state();
        if !state.initialized {
            return;
        }
        let start = Instant::now();
        // Taken out first, so that the tables can be added to the queue again.
        for table_id in std::mem::take(&mut state.must_retry_jobs) {
            let field = Field::new("tableID", tidb_log::Value::I64(table_id));
            let Some(table_info) = self.source.table_info_by_id(table_id) else {
                stats_logger().warn("Table info not found during requeueing must retry jobs", &[field]);
                continue;
            };
            let table = table_info.read().clone();
            if let Err(error) = self.recreate_and_push_job_for_table(&mut state, &table) {
                stats_err_verbose_sample_logger()
                    .error("Failed to recreate and push job for table", &[zap_error(&error), field]);
            }
        }
        log_slow("Must retry jobs requeued", start);
    }

    /// Go `RefreshLastAnalysisDuration`.
    pub fn refresh_last_analysis_duration(&self) {
        let mut state = self.lock_state();
        if !state.initialized {
            return;
        }
        let start = Instant::now();
        let current_ts = match self.source.get_start_ts() {
            Ok(current_ts) => current_ts,
            Err(error) => {
                stats_err_verbose_sample_logger()
                    .error("Failed to refresh last analysis duration", &[zap_error(&error)]);
                return;
            }
        };
        let factory = AnalysisJobFactory::new(0.0, current_ts, 0);
        for mut job in state.heap.list().cloned().collect::<Vec<_>>() {
            let table_id = job.table_id();
            let Some(stats) = self.source.stats_cache_get(table_id) else {
                stats_logger().warn(
                    "Table stats not found during refreshing last analysis duration",
                    &[
                        Field::new("tableID", tidb_log::Value::I64(table_id)),
                        Field::string("job", job.to_string()),
                    ],
                );
                // A safeguard: the DDL event of a dropped table has already
                // deleted its jobs.
                let _ = state.heap.delete(table_id);
                continue;
            };
            let mut indicators = job.indicators();
            indicators.last_analysis_duration = factory.last_analysis_duration(&stats);
            job.set_indicators(indicators);
            job.set_weight(self.calculator.calculate_weight(&job));
            state.heap.add_or_update(job);
        }
        log_slow("Last analysis duration refreshed", start);
    }

    /// Go `HandleDDLEvent`. A panic would stop the DDL notifier, and a new
    /// stats owner would replay the same event, so it is logged and the event
    /// skipped, as an error is.
    pub fn handle_ddl_event(&self, event: &SchemaChangeEvent) -> Result<(), DdlHandleError> {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.handle_ddl_event_unrecovered(event)
        }))
        .unwrap_or_else(|payload| {
            tidb_util::misc::recover("stats", "AnalysisPriorityQueue.HandleDDLEvent", payload);
            Ok(())
        })
    }

    fn handle_ddl_event_unrecovered(&self, event: &SchemaChangeEvent) -> Result<(), DdlHandleError> {
        let mut state = self.lock_state();
        if !state.initialized {
            // With auto analyze enabled the initialization is not finished
            // yet. With it disabled the events can be ignored: a later
            // initialization makes the jobs of all tables.
            return if self.vardef.run_auto_analyze().load(std::sync::atomic::Ordering::SeqCst) {
                Err(DdlHandleError::NotReadyRetryLater)
            } else {
                Ok(())
            };
        }
        let handled = match event.get_type() {
            ActionType::ACTION_ADD_INDEX => self.handle_add_index_event(&mut state, event),
            ActionType::ACTION_TRUNCATE_TABLE => {
                let (_, dropped_table) = event.get_truncate_table_info();
                Self::delete_jobs_of_table(&mut state, dropped_table);
                Ok(())
            }
            ActionType::ACTION_DROP_TABLE => {
                Self::delete_jobs_of_table(&mut state, event.get_drop_table_info());
                Ok(())
            }
            ActionType::ACTION_TRUNCATE_TABLE_PARTITION => {
                let (global_table, _, dropped) = event.get_truncate_partition_info();
                self.replace_jobs(&mut state, global_table.id, dropped, global_table)
            }
            ActionType::ACTION_DROP_TABLE_PARTITION => {
                let (global_table, dropped) = event.get_drop_partition_info();
                self.replace_jobs(&mut state, global_table.id, dropped, global_table)
            }
            ActionType::ACTION_EXCHANGE_TABLE_PARTITION => {
                self.handle_exchange_table_partition_event(&mut state, event)
            }
            ActionType::ACTION_REORGANIZE_PARTITION => {
                let (global_table, _, dropped) = event.get_reorganize_partition_info();
                self.replace_jobs(&mut state, global_table.id, dropped, global_table)
            }
            ActionType::ACTION_ALTER_TABLE_PARTITIONING => {
                let (old_single_table_id, new_global_table, _) = event.get_add_partitioning_info();
                Self::get_and_delete_job(&mut state, old_single_table_id);
                Self::get_and_delete_job(&mut state, new_global_table.id);
                self.recreate_and_push_job_for_table(&mut state, new_global_table)
            }
            ActionType::ACTION_REMOVE_PARTITIONING => {
                let (old_table_id, new_single_table, dropped) = event.get_remove_partitioning_info();
                self.replace_jobs(&mut state, old_table_id, dropped, new_single_table)
            }
            ActionType::ACTION_DROP_SCHEMA => {
                for table in &event.get_drop_schema_info().tables {
                    for partition in &table.partitions {
                        Self::get_and_delete_job(&mut state, partition.id);
                    }
                    Self::get_and_delete_job(&mut state, table.id);
                }
                Ok(())
            }
            _ => Ok(()),
        };
        // Go keeps no error, since the notifier has no retry limit.
        if let Err(error) = handled {
            stats_err_verbose_sample_logger().error(
                &format!("Failed to handle {} event", event.get_type()),
                &[zap_error(&error), Field::string("event", event.to_string())],
            );
        }
        Ok(())
    }

    /// Go `getAndDeleteJob`; a missing job is no error.
    fn get_and_delete_job(state: &mut QueueState, table_id: i64) {
        let _ = state.heap.delete(table_id);
    }

    /// The jobs of a dropped table: its own, and in static mode those of its
    /// partitions.
    fn delete_jobs_of_table(state: &mut QueueState, table: &TableInfo) {
        for physical_id in table.physical_table_ids() {
            Self::get_and_delete_job(state, physical_id);
        }
        Self::get_and_delete_job(state, table.id);
    }

    /// The common part of Go's handlers of dropped partitions: the jobs of
    /// the partitions (static mode) and of the table `global_table_id`
    /// (dynamic mode) go, and those of `table` are made again, since it may
    /// have other partitions.
    fn replace_jobs(
        &self,
        state: &mut QueueState,
        global_table_id: i64,
        dropped: &PartitionInfo,
        table: &TableInfo,
    ) -> Result<(), String> {
        for definition in dropped.definitions.snapshot() {
            Self::get_and_delete_job(state, definition.id);
        }
        Self::get_and_delete_job(state, global_table_id);
        self.recreate_and_push_job_for_table(state, table)
    }

    /// Go `handleAddIndexEvent`.
    fn handle_add_index_event(&self, state: &mut QueueState, event: &SchemaChangeEvent) -> Result<(), String> {
        let (table, indexes, analyzed) = event.get_add_index_info();
        if analyzed {
            return Ok(());
        }
        // Columnar indexes have their own job type.
        tidb_intest::assert_func(Some(|| indexes.iter().all(|index| !index.is_columnar_index())));
        self.recreate_and_push_job_for_table(state, table)
    }

    /// Go `handleExchangeTablePartitionEvent`.
    fn handle_exchange_table_partition_event(
        &self,
        state: &mut QueueState,
        event: &SchemaChangeEvent,
    ) -> Result<(), String> {
        let (global_table, partition_info, non_partitioned_table) = event.get_exchange_partition_info();
        let partition_id = partition_info
            .definitions
            .with_visible(|definitions| definitions[0].id);
        Self::get_and_delete_job(state, partition_id);
        Self::get_and_delete_job(state, non_partitioned_table.id);
        Self::get_and_delete_job(state, global_table.id);
        self.recreate_and_push_job_for_table(state, global_table)?;
        // The exchanged-out table now has the partition's ID.
        match self.source.table_info_by_id(partition_id) {
            Some(table_info) => {
                let table = table_info.read().clone();
                self.recreate_and_push_job_for_table(state, &table)
            }
            None => Ok(()),
        }
    }

    /// Go `recreateAndPushJobForTable`: one job for the table, or one for
    /// each partition in static mode.
    fn recreate_and_push_job_for_table(&self, state: &mut QueueState, table: &TableInfo) -> Result<(), String> {
        let session = self.source.queue_session()?;
        let physical_ids = match table.get_partition_info() {
            Some(partition_info) if session.prune_mode == PartitionPruneMode::Static => partition_info
                .read()
                .definitions
                .with_visible(|definitions| definitions.iter().map(|definition| definition.id).collect()),
            _ => vec![table.id],
        };
        for physical_id in physical_ids {
            let Some(stats) = self.source.get_non_pseudo_physical_table_stats(physical_id) else {
                return Ok(());
            };
            let job = self.try_create_job(&session, session.job_factory(), &stats);
            self.push_without_lock(state, job);
        }
        Ok(())
    }

    /// Go `IsInitialized`.
    pub fn is_initialized(&self) -> bool {
        self.lock_state().initialized
    }

    /// Go `pushWithoutLock`, including running/must-retry suppression.
    pub fn push(&self, job: Option<AnalysisJob>) -> Result<(), QueueError> {
        let mut state = self.lock_state();
        Self::require_initialized(&state)?;
        self.push_without_lock(&mut state, job);
        Ok(())
    }

    /// Go `Pop`: removes the highest-priority job and marks its identity running.
    pub fn pop(self: &Arc<Self>) -> Result<RunningAnalysisJob, QueueError> {
        let mut state = self.lock_state();
        Self::require_initialized(&state)?;
        let job = state.heap.pop()?;
        state.running_jobs.insert(job.table_id());
        Ok(RunningAnalysisJob {
            job,
            queue: Arc::downgrade(self),
        })
    }

    fn finish_success(&self, table_id: i64) {
        let mut state = self.lock_state();
        if state.initialized {
            state.running_jobs.remove(&table_id);
        }
    }

    fn finish_failure(&self, table_id: i64, must_retry: bool) {
        let mut state = self.lock_state();
        if !state.initialized {
            return;
        }
        state.running_jobs.remove(&table_id);
        if must_retry {
            state.must_retry_jobs.insert(table_id);
        }
    }

    /// Go `getAndDeleteJob`; a missing identity is a successful no-op.
    pub fn delete(&self, table_id: i64) -> Result<(), QueueError> {
        let mut state = self.lock_state();
        Self::require_initialized(&state)?;
        if state.heap.get(table_id).is_some() {
            state.heap.delete(table_id)?;
        }
        Ok(())
    }

    /// Go `PeekForTest`.
    pub fn peek(&self) -> Result<AnalysisJob, QueueError> {
        let state = self.lock_state();
        Self::require_initialized(&state)?;
        state.heap.peek().cloned()
    }

    /// Go `IsEmptyForTest`.
    pub fn is_empty(&self) -> Result<bool, QueueError> {
        let state = self.lock_state();
        Self::require_initialized(&state)?;
        Ok(state.heap.is_empty())
    }

    /// Go `Len`.
    pub fn len(&self) -> Result<usize, QueueError> {
        let state = self.lock_state();
        Self::require_initialized(&state)?;
        Ok(state.heap.len())
    }

    /// Go `GetRunningJobs`; deliberately not initialization-gated.
    pub fn running_jobs(&self) -> HashSet<i64> {
        self.lock_state().running_jobs.clone()
    }

    /// Go `Snapshot`, sorting only current jobs by descending weight.
    pub fn snapshot(&self) -> Result<PriorityQueueSnapshot, QueueError> {
        let state = self.lock_state();
        Self::require_initialized(&state)?;
        let mut current_jobs = state
            .heap
            .list()
            .map(AnalysisJob::as_json)
            .collect::<Vec<_>>();
        current_jobs.sort_by(|left, right| {
            right
                .weight
                .partial_cmp(&left.weight)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        Ok(PriorityQueueSnapshot {
            current_jobs,
            must_retry_tables: state.must_retry_jobs.iter().copied().collect(),
        })
    }

    /// Go `Close`: cancel under the lock, then wait outside it.
    pub fn close(&self) {
        let worker = {
            let state = self.lock_state();
            if !state.initialized {
                return;
            }
            self.lock_worker().take()
        };
        if let Some(worker) = worker {
            let _ = worker.stop.send(());
            let _ = worker.join.join();
        } else {
            let mut state = self.lock_state();
            while state.initialized {
                state = self
                    .stopped
                    .wait(state)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        }
    }

    fn run(&self, receiver: Receiver<()>) {
        let started = Instant::now();
        let mut next_dml = started + DML_CHANGES_FETCH_INTERVAL;
        let mut next_duration = started + LAST_ANALYSIS_DURATION_REFRESH_INTERVAL;
        let mut next_retry = started + MUST_RETRY_JOB_REQUEUE_INTERVAL;

        // Go: processes DML changes every 10ms for 5s without watching for
        // Close, so a Close that held the lock while waiting for `run` would
        // deadlock.
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/statistics/handle/autoanalyze/priorityqueue/tryBlockCloseAnalysisPriorityQueue",
            |_| {
                let wait_for = Instant::now() + Duration::from_secs(5);
                while Instant::now() < wait_for {
                    tidb_goruntime::proc::sleep(Duration::from_millis(10));
                    self.process_dml_changes();
                }
            },
        );

        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/statistics/handle/autoanalyze/priorityqueue/panicInAnalysisPriorityQueueRun",
            |_| panic!("panic injected in AnalysisPriorityQueue.run"),
        );

        loop {
            let next = next_dml.min(next_duration).min(next_retry);
            match receiver.recv_timeout(next.saturating_duration_since(Instant::now())) {
                Ok(()) | Err(RecvTimeoutError::Disconnected) => {
                    stats_logger().info("Priority queue stopped", &[]);
                    return;
                }
                Err(RecvTimeoutError::Timeout) => {}
            }
            let now = Instant::now();
            if now >= next_dml {
                queue_sampler_logger().info("Start to fetch DML changes of tables", &[]);
                self.process_dml_changes();
                while next_dml <= now {
                    next_dml += DML_CHANGES_FETCH_INTERVAL;
                }
            }
            if now >= next_duration {
                queue_sampler_logger().info("Start to refresh last analysis durations of jobs", &[]);
                self.refresh_last_analysis_duration();
                while next_duration <= now {
                    next_duration += LAST_ANALYSIS_DURATION_REFRESH_INTERVAL;
                }
            }
            if now >= next_retry {
                queue_sampler_logger().info("Start to requeue must retry jobs", &[]);
                self.requeue_must_retry_jobs();
                while next_retry <= now {
                    next_retry += MUST_RETRY_JOB_REQUEUE_INTERVAL;
                }
            }
        }
    }

    fn reset_sync_fields(&self) {
        *self.lock_state() = QueueState::default();
        self.stopped.notify_all();
    }

    /// Go `pushWithoutLock`.
    fn push_without_lock(&self, state: &mut QueueState, job: Option<AnalysisJob>) {
        let Some(mut job) = job else {
            return;
        };
        let table_id = job.table_id();
        // It waits for the next requeue interval.
        if state.must_retry_jobs.contains(&table_id) {
            return;
        }
        // The same table is not analyzed twice at a time; it may need another
        // analysis soon, such as for an index added meanwhile.
        if state.running_jobs.contains(&table_id) {
            state.must_retry_jobs.insert(table_id);
            return;
        }
        let weight = self.calculator.calculate_weight(&job);
        if weight <= 0.0 {
            stats_sample_logger().warn(
                "Table gets a negative weight",
                &[
                    Field::new("weight", tidb_log::Value::F64(weight)),
                    Field::string("job", job.to_string()),
                ],
            );
        }
        job.set_weight(weight);
        state.heap.add_or_update(job);
    }

    fn require_initialized(state: &QueueState) -> Result<(), QueueError> {
        if state.initialized {
            Ok(())
        } else {
            Err(QueueError::NotInitialized)
        }
    }

    fn lock_state(&self) -> tidb_goruntime::sync::MutexGuard<'_, QueueState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn lock_worker(&self) -> tidb_goruntime::sync::MutexGuard<'_, Option<QueueWorker>> {
        self.worker
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Go `PriorityQueueSnapshot`.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct PriorityQueueSnapshot {
    /// Waiting jobs in descending priority order.
    pub current_jobs: Vec<AnalysisJobJson>,
    /// Identities deferred by a running job.
    pub must_retry_tables: Vec<i64>,
}

/// Go `AnalysisJobFactory` over the package's canonical metadata/statistics objects.
#[derive(Clone, Copy, Debug)]
pub struct AnalysisJobFactory {
    auto_analyze_ratio: f64,
    current_ts: u64,
    requested_version: i32,
}

impl AnalysisJobFactory {
    /// Go `NewAnalysisJobFactory`.
    pub const fn new(auto_analyze_ratio: f64, current_ts: u64, requested_version: i32) -> Self {
        Self {
            auto_analyze_ratio,
            current_ts,
            requested_version,
        }
    }

    /// Go `CreateNonPartitionedTableAnalysisJob`.
    #[must_use]
    pub fn create_non_partitioned_table_analysis_job(self, table: &TableInfo, stats: &Table) -> Option<AnalysisJob> {
        if !stats.is_eligible_for_analysis() {
            return None;
        }
        let change_percentage = self.change_percentage(stats);
        let index_ids = indexes_needing_analyze(table, stats);
        if change_percentage == 0.0 && index_ids.is_empty() {
            return None;
        }
        Some(AnalysisJob::NonPartitioned(
            NonPartitionedTableAnalysisJob {
                table_id: table.id,
                index_ids,
                indicators: Indicators {
                    change_percentage,
                    table_size: table_size(stats),
                    last_analysis_duration: self.last_analysis_duration(stats),
                },
                table_stats_version: self.requested_version,
                need_version_rewrite_warning: !analyze_version_matches(
                    stats,
                    self.requested_version,
                ),
                ..NonPartitionedTableAnalysisJob::default()
            },
        ))
    }

    /// Go `CreateStaticPartitionAnalysisJob`.
    #[must_use]
    pub fn create_static_partition_analysis_job(
        self,
        table: &TableInfo,
        partition_id: i64,
        stats: &Table,
    ) -> Option<AnalysisJob> {
        let AnalysisJob::NonPartitioned(job) = self.create_non_partitioned_table_analysis_job(table, stats)? else {
            unreachable!()
        };
        Some(AnalysisJob::StaticPartitioned(
            StaticPartitionedTableAnalysisJob {
                global_table_id: table.id,
                static_partition_id: partition_id,
                index_ids: job.index_ids,
                indicators: job.indicators,
                table_stats_version: job.table_stats_version,
                need_version_rewrite_warning: job.need_version_rewrite_warning,
                ..StaticPartitionedTableAnalysisJob::default()
            },
        ))
    }

    /// Go `CreateDynamicPartitionedTableAnalysisJob`.
    #[must_use]
    pub fn create_dynamic_partitioned_table_analysis_job(
        self,
        table: &TableInfo,
        global_stats: &Table,
        partition_stats: &HashMap<PartitionIdAndName, Arc<Table>>,
    ) -> Option<AnalysisJob> {
        if !global_stats.is_eligible_for_analysis() {
            return None;
        }
        let (indicators, partition_ids) =
            self.calculate_indicators_for_partitions(global_stats, partition_stats);
        let partition_index_ids =
            partition_indexes_needing_analyze(table, partition_stats);
        if partition_ids.is_empty() && partition_index_ids.is_empty() {
            return None;
        }
        let versions_match = analyze_version_matches(global_stats, self.requested_version)
            && partition_stats
                .values()
                .all(|stats| analyze_version_matches(stats, self.requested_version));
        Some(AnalysisJob::DynamicPartitioned(
            DynamicPartitionedTableAnalysisJob {
                global_table_id: table.id,
                partition_ids,
                partition_index_ids,
                indicators,
                table_stats_version: self.requested_version,
                need_version_rewrite_warning: !versions_match,
                ..DynamicPartitionedTableAnalysisJob::default()
            },
        ))
    }

    /// Go `CalculateChangePercentage`.
    pub fn change_percentage(self, stats: &Table) -> f64 {
        if !stats.is_analyzed() {
            return 1.0;
        }
        if self.auto_analyze_ratio == 0.0 {
            return 0.0;
        }
        let analyzed = stats.hist_coll.analyze_row_count();
        let count = if analyzed > 0.0 {
            analyzed
        } else {
            stats.hist_coll.realtime_count as f64
        };
        let change = stats.hist_coll.modify_count as f64 / count;
        if change > self.auto_analyze_ratio {
            change
        } else {
            0.0
        }
    }

    /// Go `GetTableLastAnalyzeDuration`.
    pub fn last_analysis_duration(self, stats: &Table) -> i64 {
        if !stats.is_analyzed() {
            return UNANALYZED_LAST_ANALYSIS_DURATION;
        }
        // Go `oracle.GetTimeFromTS` of both versions.
        let current_ms = tikv_client::oracle::extract_physical(self.current_ts);
        let analyzed_ms = tikv_client::oracle::extract_physical(stats.last_analyze_version);
        let milliseconds = i128::from(current_ms) - i128::from(analyzed_ms);
        i64::try_from(milliseconds.saturating_mul(1_000_000)).unwrap_or_else(|_| {
            if milliseconds.is_negative() {
                i64::MIN
            } else {
                i64::MAX
            }
        })
    }

    /// Go `CalculateTableSize`.
    pub fn table_size(self, stats: &Table) -> f64 {
        table_size(stats)
    }

    /// Go `CalculateIndicatorsForPartitions`.
    pub fn calculate_indicators_for_partitions(
        self,
        global_stats: &Table,
        partition_stats: &HashMap<PartitionIdAndName, Arc<Table>>,
    ) -> (Indicators, HashSet<i64>) {
        tidb_intest::assert_with_message(
            global_stats.existence_map.is_some(),
            "ColAndIdxExistenceMap should not be nil",
        );
        // Go 128073829d4: the map is empty if the stats were loaded before
        // the DDL event wrote the column records; fall back to the row count
        // only, so that the size does not need table info.
        let columns = match existence_column_count(global_stats) {
            0 => 1,
            columns => columns,
        };

        let mut total_change = 0.0;
        let mut total_size = 0.0;
        let mut total_duration = 0_i64;
        let mut partition_ids = HashSet::with_capacity(partition_stats.len());
        for (partition, stats) in partition_stats {
            let change = self.change_percentage(stats);
            if change == 0.0 {
                continue;
            }
            total_change += change;
            total_size += stats.hist_coll.realtime_count as f64 * columns as f64;
            total_duration = total_duration.wrapping_add(self.last_analysis_duration(stats));
            partition_ids.insert(partition.id);
        }
        if partition_ids.is_empty() {
            return (Indicators::default(), partition_ids);
        }
        let count = partition_ids.len();
        (
            Indicators {
                change_percentage: total_change / count as f64,
                table_size: total_size / count as f64,
                last_analysis_duration: total_duration / count as i64,
            },
            partition_ids,
        )
    }
}

/// Go `PartitionIDAndName`.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct PartitionIdAndName {
    /// Original-case partition name.
    pub name: String,
    /// Physical partition ID.
    pub id: i64,
}

/// Go `GetPartitionStats`: the statistics of the partitions that are ready to
/// analyze.
fn get_partition_stats(
    table_stats: &dyn PriorityQueueSource,
    definitions: &[PartitionDefinition],
) -> HashMap<PartitionIdAndName, Arc<Table>> {
    let mut partition_stats = HashMap::with_capacity(definitions.len());
    for definition in definitions {
        let Some(stats) = table_stats
            .get_non_pseudo_physical_table_stats(definition.id)
            .filter(|stats| stats.is_eligible_for_analysis())
        else {
            continue;
        };
        partition_stats.insert(PartitionIdAndName::new(definition.name.original(), definition.id), stats);
    }
    partition_stats
}

/// Go `AutoAnalysisTimeWindow`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct AutoAnalysisTimeWindow {
    start: Option<DateTime<FixedOffset>>,
    end: Option<DateTime<FixedOffset>>,
}

impl AutoAnalysisTimeWindow {
    /// Go `NewAutoAnalysisTimeWindow`.
    pub const fn new(start: DateTime<FixedOffset>, end: DateTime<FixedOffset>) -> Self {
        Self {
            start: Some(start),
            end: Some(end),
        }
    }

    /// Go `IsWithinTimeWindow`, comparing inclusive UTC hour/minute values.
    pub fn is_within_time_window(&self, current: DateTime<Utc>) -> bool {
        let (Some(start), Some(end)) = (self.start, self.end) else {
            return false;
        };
        let minute = |time: DateTime<Utc>| time.hour() * 60 + time.minute();
        let start = minute(start.with_timezone(&Utc));
        let end = minute(end.with_timezone(&Utc));
        let current = minute(current);
        if end >= start {
            current >= start && current <= end
        } else {
            current <= end || current >= start
        }
    }
}

impl PartitionIdAndName {
    /// Go `NewPartitionIDAndName`.
    pub fn new(name: impl Into<String>, id: i64) -> Self {
        Self {
            name: name.into(),
            id,
        }
    }
}

fn table_size(stats: &Table) -> f64 {
    let count = stats.hist_coll.realtime_count as f64;
    tidb_intest::assert_with_message(count >= 0.0, "Table count should not be negative");
    tidb_intest::assert_with_message(
        stats.existence_map.is_some(),
        "ColAndIdxExistenceMap should not be nil",
    );
    // Go 128073829d4: an empty map (stats loaded before the DDL event wrote
    // the column records) falls back to the row count only.
    match existence_column_count(stats) {
        0 => count,
        columns => count * columns as f64,
    }
}

/// `ColAndIdxExistenceMap.ColNum()`, 0 for a nil map.
fn existence_column_count(stats: &Table) -> usize {
    stats.existence_map.as_ref().map_or(0, |map| {
        map.read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .column_count()
    })
}

fn analyze_version_matches(stats: &Table, requested_version: i32) -> bool {
    tidb_stats::analyze_version_matches(
        Some(i64::from(stats.hist_coll.stats_version)),
        stats.hist_coll.pseudo,
        i64::from(requested_version),
    )
}

/// Go `slowLogThreshold`: an operation that takes longer is logged.
const SLOW_LOG_THRESHOLD: Duration = Duration::from_millis(150);

/// Go `queueSamplerLogger`: at most one log of a message in 15 minutes.
fn queue_sampler_logger() -> SampledLogger {
    static LOGGER: LazyLock<SampledLogger> = LazyLock::new(|| {
        let category = Field::string(LOG_FIELD_CATEGORY, "stats");
        sample_logger_factory(Duration::from_secs(15 * 60), 1, vec![category])()
    });
    LOGGER.clone()
}

fn log_slow(message: &str, start: Instant) {
    let duration = start.elapsed();
    if duration > SLOW_LOG_THRESHOLD {
        queue_sampler_logger().info(message, &[Field::duration("duration", duration)]);
    }
}

/// Go `isTableHandledByPriorityQueue`: a view has no rows, and the
/// materialized view service analyzes the materialized view logs.
fn is_table_handled_by_priority_queue(table: &TableInfo) -> bool {
    !table.is_view() && table.materialized_view_log.is_none()
}

fn indexes_needing_analyze(table: &TableInfo, stats: &Table) -> HashSet<i64> {
    if !stats.is_analyzed() {
        return HashSet::new();
    }
    let Some(existence) = &stats.existence_map else {
        return HashSet::new();
    };
    let existence = existence
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    table
        .indices
        .iter_deref()
        .filter(|index| {
            let index = index.read();
            index.state == SchemaState::PUBLIC
                && !index.is_columnar_index()
                && stats.hist_coll.get_index(index.id).is_none()
                && !existence.has_analyzed(index.id, true)
        })
        .map(|index| index.read().id)
        .collect()
}

fn partition_indexes_needing_analyze(
    table: &TableInfo,
    partition_stats: &HashMap<PartitionIdAndName, Arc<Table>>,
) -> HashMap<i64, Vec<i64>> {
    let mut result = HashMap::with_capacity(table.indices.len());
    for shared_index in table.indices.iter_deref() {
        let index = shared_index.read();
        if index.state != SchemaState::PUBLIC
            || index.is_columnar_index()
            || tidb_stats_handle_util::is_special_global_index(&index, table)
        {
            continue;
        }
        let mut partition_ids = Vec::with_capacity(partition_stats.len());
        for (partition, stats) in partition_stats {
            let analyzed = stats.existence_map.as_ref().is_some_and(|map| {
                map.read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .has_analyzed(index.id, true)
            });
            if stats.hist_coll.get_index(index.id).is_none() && !analyzed {
                partition_ids.push(partition.id);
            }
        }
        if !partition_ids.is_empty() {
            result.insert(index.id, partition_ids);
        }
    }
    result
}

/// Converts Go's successful-analysis AVG query result to `time.Duration`.
pub fn average_analysis_duration(seconds: Option<f64>) -> i64 {
    let Some(seconds) = seconds else {
        return NO_RECORD;
    };
    if seconds < 0.0 {
        return NO_RECORD;
    }
    (seconds as i64).wrapping_mul(1_000_000_000)
}

/// Converts Go's latest-failure TIMESTAMPDIFF result to `time.Duration`.
pub fn last_failed_analysis_duration(seconds: Option<i64>) -> i64 {
    match seconds {
        None => NO_RECORD,
        Some(0) => JUST_FAILED,
        Some(value) if value < 0 => DEFAULT_FAILED_ANALYSIS_WAIT_TIME,
        Some(value) => value.wrapping_mul(1_000_000_000),
    }
}

/// The decision half of Go `isValidToAnalyze` after its two SQL reads.
pub fn valid_to_analyze(last_failed: i64, average: i64) -> (bool, String) {
    if last_failed == JUST_FAILED {
        return (false, "last analysis just failed".to_owned());
    }
    if last_failed != NO_RECORD
        && average == NO_RECORD
        && last_failed < DEFAULT_FAILED_ANALYSIS_WAIT_TIME
    {
        return (
            false,
            format!(
                "last failed analysis duration is less than {}",
                tidb_goruntime::go_duration::format_go_duration(DEFAULT_FAILED_ANALYSIS_WAIT_TIME)
            ),
        );
    }
    if last_failed != NO_RECORD && last_failed < average.wrapping_mul(2) {
        return (
            false,
            "last failed analysis duration is less than 2 times the average analysis duration"
                .to_owned(),
        );
    }
    (true, String::new())
}

/// Go `checkTableReadyForAnalyze` (b98174386ec): a materialized view whose
/// initial build is not ready is not analyzed yet; the job is retried.
fn check_table_ready_for_analyze(table: &TableInfo) -> Option<ValidationResult> {
    let view = table.materialized_view.as_ref()?;
    let state = tidb_model::table::MaterializedViewInfo::get_init_build_state(Some(&view.read()));
    if state.is_ready() {
        return None;
    }
    Some(ValidationResult::invalid(state.access_error_message(table.name.original()), true))
}

impl NonPartitionedTableAnalysisJob {
    fn validate_and_prepare<C: AnalysisJobContext + ?Sized>(
        &mut self,
        context: &C,
    ) -> ValidationResult {
        let (schema_name, table) = match context.lookup_table(self.table_id) {
            TableLookup::TableMissing => {
                return ValidationResult::invalid("table does not exist", false);
            }
            TableLookup::SchemaMissing => {
                return ValidationResult::invalid("schema does not exist", false);
            }
            TableLookup::Found { schema_name, table } => (schema_name, table),
        };
        if let Some(result) = check_table_ready_for_analyze(&table) {
            return result;
        }
        self.schema_name = schema_name;
        self.table_name = table.name.original().to_owned();
        self.index_names = current_index_names(&table, &self.index_ids);
        validate_analysis_interval(context, &self.schema_name, &self.table_name, &[])
    }

    fn analyze<C: AnalysisJobContext + ?Sized>(&self, context: &C) -> bool {
        if self.index_ids.is_empty() {
            let (sql, arguments) = self.gen_sql_for_analyze_table();
            return context.auto_analyze(
                self.table_stats_version,
                self.need_version_rewrite_warning,
                self.table_id,
                sql,
                &arguments,
            );
        }
        let Some(index) = self.index_names.first() else {
            return true;
        };
        let (sql, arguments) = self.gen_sql_for_analyze_index(index);
        context.auto_analyze(
            self.table_stats_version,
            self.need_version_rewrite_warning,
            self.table_id,
            sql,
            &arguments,
        )
    }

    /// Go `GenSQLForAnalyzeTable`.
    pub fn gen_sql_for_analyze_table(&self) -> (&'static str, Vec<String>) {
        (
            "analyze table %n.%n",
            vec![self.schema_name.clone(), self.table_name.clone()],
        )
    }

    /// Go `GenSQLForAnalyzeIndex`.
    pub fn gen_sql_for_analyze_index(&self, index: &str) -> (&'static str, Vec<String>) {
        (
            "analyze table %n.%n index %n",
            vec![
                self.schema_name.clone(),
                self.table_name.clone(),
                index.to_owned(),
            ],
        )
    }
}

impl StaticPartitionedTableAnalysisJob {
    fn validate_and_prepare<C: AnalysisJobContext + ?Sized>(
        &mut self,
        context: &C,
    ) -> ValidationResult {
        let (schema_name, table) = match context.lookup_table(self.global_table_id) {
            TableLookup::TableMissing => {
                return ValidationResult::invalid("table does not exist", false);
            }
            TableLookup::SchemaMissing => {
                return ValidationResult::invalid("schema does not exist", false);
            }
            TableLookup::Found { schema_name, table } => (schema_name, table),
        };
        if let Some(result) = check_table_ready_for_analyze(&table) {
            return result;
        }
        let Some(partition) = table.get_partition_info() else {
            return ValidationResult::invalid("table is not a partitioned table", false);
        };
        let partition_name = partition
            .read()
            .definitions
            .snapshot()
            .into_iter()
            .find_map(|partition| {
                (partition.id == self.static_partition_id)
                    .then(|| partition.name.original().to_owned())
            });
        let Some(partition_name) = partition_name else {
            return ValidationResult::invalid("partition does not exist", false);
        };
        self.schema_name = schema_name;
        self.global_table_name = table.name.original().to_owned();
        self.static_partition_name = partition_name;
        self.index_names = current_index_names(&table, &self.index_ids);
        validate_analysis_interval(
            context,
            &self.schema_name,
            &self.global_table_name,
            std::slice::from_ref(&self.static_partition_name),
        )
    }

    fn analyze<C: AnalysisJobContext + ?Sized>(&self, context: &C) -> bool {
        if self.index_ids.is_empty() {
            let (sql, arguments) = self.gen_sql_for_analyze_static_partition();
            return context.auto_analyze(
                self.table_stats_version,
                self.need_version_rewrite_warning,
                self.global_table_id,
                sql,
                &arguments,
            );
        }
        let Some(index) = self.index_names.first() else {
            return true;
        };
        let (sql, arguments) = self.gen_sql_for_analyze_static_partition_index(index);
        context.auto_analyze(
            self.table_stats_version,
            self.need_version_rewrite_warning,
            self.global_table_id,
            sql,
            &arguments,
        )
    }

    /// Go `GenSQLForAnalyzeStaticPartition`.
    pub fn gen_sql_for_analyze_static_partition(&self) -> (&'static str, Vec<String>) {
        (
            "analyze table %n.%n partition %n",
            vec![
                self.schema_name.clone(),
                self.global_table_name.clone(),
                self.static_partition_name.clone(),
            ],
        )
    }

    /// Go `GenSQLForAnalyzeStaticPartitionIndex`.
    pub fn gen_sql_for_analyze_static_partition_index(&self, index: &str) -> (&'static str, Vec<String>) {
        (
            "analyze table %n.%n partition %n index %n",
            vec![
                self.schema_name.clone(),
                self.global_table_name.clone(),
                self.static_partition_name.clone(),
                index.to_owned(),
            ],
        )
    }
}

impl DynamicPartitionedTableAnalysisJob {
    fn validate_and_prepare<C: AnalysisJobContext + ?Sized>(
        &mut self,
        context: &C,
    ) -> ValidationResult {
        let (schema_name, table) = match context.lookup_table(self.global_table_id) {
            TableLookup::TableMissing => {
                return ValidationResult::invalid("table does not exist", false);
            }
            TableLookup::SchemaMissing => {
                return ValidationResult::invalid("schema does not exist", false);
            }
            TableLookup::Found { schema_name, table } => (schema_name, table),
        };
        if let Some(result) = check_table_ready_for_analyze(&table) {
            return result;
        }
        let Some(partition) = table.get_partition_info() else {
            return ValidationResult::invalid("table is not a partitioned table", false);
        };
        let definitions = partition.read().definitions.snapshot();
        let partition_names_by_id = definitions
            .iter()
            .map(|partition| (partition.id, partition.name.original().to_owned()))
            .collect::<HashMap<_, _>>();
        self.partition_names = definitions
            .iter()
            .filter(|partition| self.partition_ids.contains(&partition.id))
            .map(|partition| partition.name.original().to_owned())
            .collect();
        self.partition_index_names = HashMap::with_capacity(self.partition_index_ids.len());
        for shared_index in table.indices.iter_deref() {
            let index = shared_index.read();
            let Some(partition_ids) = self.partition_index_ids.get(&index.id) else {
                continue;
            };
            let names = partition_ids
                .iter()
                .filter_map(|partition_id| partition_names_by_id.get(partition_id).cloned())
                .collect::<Vec<_>>();
            if !names.is_empty() {
                self.partition_index_names
                    .insert(index.name.original().to_owned(), names);
            }
        }
        self.schema_name = schema_name;
        self.global_table_name = table.name.original().to_owned();
        if self.partition_names.is_empty() && self.partition_index_names.is_empty() {
            return ValidationResult::valid();
        }
        let mut all_partitions = self.partition_names.clone();
        all_partitions.extend(self.partition_index_names.values().flatten().cloned());
        validate_analysis_interval(
            context,
            &self.schema_name,
            &self.global_table_name,
            &all_partitions,
        )
    }

    fn analyze<C: AnalysisJobContext + ?Sized>(&self, context: &C) -> bool {
        let partition_batch_size = context.auto_analyze_partition_batch_size();
        assert_ne!(partition_batch_size, 0, "auto analyze partition batch size");
        if self.partition_index_ids.is_empty() {
            for partitions in self.partition_names.chunks(partition_batch_size) {
                let sql = get_partition_sql("analyze table %n.%n partition", "", partitions.len());
                let mut arguments = vec![self.schema_name.clone(), self.global_table_name.clone()];
                arguments.extend_from_slice(partitions);
                if !context.auto_analyze(
                    self.table_stats_version,
                    self.need_version_rewrite_warning,
                    self.global_table_id,
                    &sql,
                    &arguments,
                ) {
                    return false;
                }
            }
            return true;
        }
        let Some((index, partitions)) = self.partition_index_names.iter().next() else {
            return false;
        };
        for partitions in partitions.chunks(partition_batch_size) {
            let sql = get_partition_sql(
                "analyze table %n.%n partition",
                " index %n",
                partitions.len(),
            );
            let mut arguments = vec![self.schema_name.clone(), self.global_table_name.clone()];
            arguments.extend_from_slice(partitions);
            arguments.push(index.clone());
            if !context.auto_analyze(
                self.table_stats_version,
                self.need_version_rewrite_warning,
                self.global_table_id,
                &sql,
                &arguments,
            ) {
                return false;
            }
        }
        true
    }
}

fn current_index_names(table: &TableInfo, index_ids: &HashSet<i64>) -> Vec<String> {
    table
        .indices
        .iter_deref()
        .filter_map(|index| {
            let index = index.read();
            index_ids
                .contains(&index.id)
                .then(|| index.name.original().to_owned())
        })
        .collect()
}

fn validate_analysis_interval<C: AnalysisJobContext + ?Sized>(
    context: &C,
    schema: &str,
    table: &str,
    partitions: &[String],
) -> ValidationResult {
    let last_failed = match context.last_failed_analysis_duration(schema, table, partitions) {
        Ok(duration) => duration,
        Err(error) => {
            return ValidationResult::invalid(
                format!("fail to get last failed analysis duration: {error}"),
                true,
            );
        }
    };
    let average = match context.average_analysis_duration(schema, table, partitions) {
        Ok(duration) => duration,
        Err(error) => {
            return ValidationResult::invalid(
                format!("fail to get average analysis duration: {error}"),
                true,
            );
        }
    };
    let (valid, reason) = valid_to_analyze(last_failed, average);
    if valid {
        ValidationResult::valid()
    } else {
        ValidationResult::invalid(reason, true)
    }
}

/// Go `getPartitionSQL`.
pub fn get_partition_sql(prefix: &str, suffix: &str, partition_count: usize) -> String {
    let mut sql = prefix.to_owned();
    for index in 0..partition_count {
        if index != 0 {
            sql.push(',');
        }
        sql.push_str(" %n");
    }
    sql.push_str(suffix);
    sql
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt::Write as _;
    use tidb_goruntime::sync::RwLock;
    use tidb_ast::CiString;
    use tidb_model::go_runtime::GoSharedPointerSlice;
    use tidb_goruntime::go_runtime::GoSharedSlice;
    use tidb_model::IndexInfo;
    use tidb_stats::{ColAndIdxExistenceMap, HistColl};

    fn job(table_id: i64, weight: f64) -> AnalysisJob {
        AnalysisJob::NonPartitioned(NonPartitionedTableAnalysisJob {
            table_id,
            weight,
            ..NonPartitionedTableAnalysisJob::default()
        })
    }

    fn partitions(definitions: &[(i64, &str)]) -> PartitionInfo {
        table_info(0, "", definitions).get_partition_info().unwrap().read().clone()
    }

    fn table_info(id: i64, name: &str, partitions: &[(i64, &str)]) -> Arc<TableInfo> {
        let mut table = TableInfo {
            id,
            name: CiString::new(name),
            ..TableInfo::default()
        };
        if !partitions.is_empty() {
            table.partition = Some(GoShared::new(PartitionInfo {
                enable: true,
                definitions: GoSharedSlice::from_vec(
                    partitions
                        .iter()
                        .map(|(id, name)| PartitionDefinition {
                            id: *id,
                            name: CiString::new(*name),
                            ..PartitionDefinition::default()
                        })
                        .collect(),
                ),
                ..PartitionInfo::default()
            }));
        }
        Arc::new(table)
    }

    fn stats(physical_id: i64, version: u64, count: i64, modify: i64) -> Table {
        let mut existence = ColAndIdxExistenceMap::new(1, 0);
        existence.insert_column(1, true);
        Table {
            existence_map: Some(Arc::new(RwLock::new(existence))),
            hist_coll: HistColl::new(physical_id, count, modify, 0, 0),
            version,
            last_analyze_version: 1,
            last_stats_hist_version: 1,
            table_info_update_ts: 0,
            is_pk_handle: false,
        }
    }

    /// One table of the schema and its cached statistics.
    #[derive(Clone)]
    struct InventoryTable {
        table: Arc<TableInfo>,
        global_stats: Option<Table>,
        partition_stats: HashMap<PartitionIdAndName, Table>,
    }

    /// The schema, the statistics cache and the session [`MockJobContext`]
    /// answers from.
    #[derive(Clone)]
    struct QueueInventory {
        tables: Vec<InventoryTable>,
        locked_table_ids: HashSet<i64>,
        prune_mode: PartitionPruneMode,
        auto_analyze_ratio: f64,
        requested_version: i32,
        current_ts: u64,
    }

    impl QueueInventory {
        fn stats(&self) -> impl Iterator<Item = &Table> {
            self.tables
                .iter()
                .flat_map(|table| table.global_stats.iter().chain(table.partition_stats.values()))
        }
    }

    /// As Go's tests, which set `statistics.AutoAnalyzeMinCnt = 0`.
    fn analyze_tables_of_any_size() {
        tidb_stats::AUTO_ANALYZE_MIN_CNT.store(0, std::sync::atomic::Ordering::SeqCst);
    }

    fn inventory(tables: Vec<InventoryTable>, prune_mode: PartitionPruneMode) -> QueueInventory {
        analyze_tables_of_any_size();
        QueueInventory {
            tables,
            locked_table_ids: HashSet::new(),
            prune_mode,
            auto_analyze_ratio: 0.5,
            requested_version: 2,
            current_ts: 10 << 18,
        }
    }

    struct MockJobContext {
        inventory: Mutex<Option<QueueInventory>>,
        next_check_version: std::sync::atomic::AtomicU64,
        lookup: Mutex<Option<TableLookup>>,
        last_failed: Mutex<Result<i64, String>>,
        average: Mutex<Result<i64, String>>,
        calls: Mutex<Vec<(i32, bool, String, Vec<String>)>>,
        succeed: Mutex<bool>,
        source_calls: Mutex<Vec<&'static str>>,
    }

    impl Default for MockJobContext {
        fn default() -> Self {
            Self {
                inventory: Mutex::new(None),
                next_check_version: std::sync::atomic::AtomicU64::new(10),
                lookup: Mutex::new(None),
                last_failed: Mutex::new(Ok(NO_RECORD)),
                average: Mutex::new(Ok(NO_RECORD)),
                calls: Mutex::new(Vec::new()),
                succeed: Mutex::new(false),
                source_calls: Mutex::new(Vec::new()),
            }
        }
    }

    impl MockJobContext {
        fn inventory(&self) -> Result<QueueInventory, String> {
            self.inventory
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
                .ok_or_else(|| "inventory unavailable".to_owned())
        }

        fn called(&self, call: &'static str) {
            self.source_calls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(call);
        }

        fn take_calls(&self) -> Vec<&'static str> {
            std::mem::take(&mut *self.source_calls.lock().unwrap_or_else(std::sync::PoisonError::into_inner))
        }
    }

    impl PriorityQueueSource for MockJobContext {
        fn get_next_check_version_with_offset(&self) -> u64 {
            self.called("version");
            self.next_check_version
                .load(std::sync::atomic::Ordering::Relaxed)
        }

        fn queue_session(&self) -> Result<QueueSession, String> {
            self.called("session");
            let inventory = self.inventory()?;
            Ok(QueueSession {
                locked_tables: inventory.locked_table_ids,
                prune_mode: inventory.prune_mode,
                auto_analyze_ratio: inventory.auto_analyze_ratio,
                analyze_version: inventory.requested_version,
                current_ts: inventory.current_ts,
            })
        }

        fn get_start_ts(&self) -> Result<u64, String> {
            self.called("start ts");
            Ok(self.inventory()?.current_ts)
        }

        fn iter_user_tables(
            &self,
            _current_ts: u64,
            visit: &mut (dyn FnMut(&TableInfo) + Send),
        ) -> Result<(), String> {
            self.called("all tables");
            for table in self.inventory()?.tables {
                visit(&table.table);
            }
            Ok(())
        }

        fn stats_cache_values(&self) -> Vec<Arc<Table>> {
            self.called("all statistics");
            self.inventory()
                .map(|inventory| inventory.stats().cloned().map(Arc::new).collect())
                .unwrap_or_default()
        }

        fn stats_cache_get(&self, table_id: i64) -> Option<Arc<Table>> {
            self.inventory()
                .ok()?
                .stats()
                .find(|stats| stats.hist_coll.physical_id == table_id)
                .cloned()
                .map(Arc::new)
        }

        fn get_non_pseudo_physical_table_stats(&self, physical_id: i64) -> Option<Arc<Table>> {
            self.stats_cache_get(physical_id).filter(|stats| !stats.hist_coll.pseudo)
        }

        fn table_info_by_id(&self, physical_id: i64) -> Option<GoShared<TableInfo>> {
            self.called("table");
            self.inventory()
                .ok()?
                .tables
                .iter()
                .find(|table| {
                    table.table.id == physical_id
                        || table.partition_stats.keys().any(|partition| partition.id == physical_id)
                })
                .map(|table| GoShared::new((*table.table).clone()))
        }
    }

    impl AnalysisJobContext for MockJobContext {
        fn lookup_table(&self, _table_id: i64) -> TableLookup {
            self.lookup
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
                .unwrap_or(TableLookup::TableMissing)
        }

        fn last_failed_analysis_duration(
            &self,
            _schema: &str,
            _table: &str,
            _partitions: &[String],
        ) -> Result<i64, String> {
            self.last_failed
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        }

        fn average_analysis_duration(
            &self,
            _schema: &str,
            _table: &str,
            _partitions: &[String],
        ) -> Result<i64, String> {
            self.average
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        }

        fn auto_analyze(
            &self,
            stats_version: i32,
            warning: bool,
            _table_id: i64,
            sql: &str,
            arguments: &[String],
        ) -> bool {
            self.calls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((stats_version, warning, sql.to_owned(), arguments.to_vec()));
            *self
                .succeed
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        }

        fn auto_analyze_partition_batch_size(&self) -> usize {
            2
        }
    }

    #[test]
    fn source_heap_add_update_delete_peek_and_pop() {
        let mut heap = PqHeapImpl::new();
        for item in [job(1, 10.0), job(2, 1.0), job(3, 11.0), job(4, 30.0)] {
            heap.add_or_update(item);
        }
        heap.add_or_update(job(1, 13.0));
        assert_eq!(heap.peek().unwrap().table_id(), 4);
        assert_eq!(heap.pop().unwrap().table_id(), 4);
        assert_eq!(heap.pop().unwrap().table_id(), 1);
        heap.delete(3).unwrap();
        heap.add_or_update(job(1, 14.0));
        assert_eq!(heap.pop().unwrap().table_id(), 1);
        assert_eq!(heap.pop().unwrap().table_id(), 2);
        assert_eq!(heap.pop().unwrap_err(), QueueError::HeapIsEmpty);
        assert_eq!(heap.delete(99).unwrap_err(), QueueError::ObjectNotFound);
    }

    #[test]
    fn source_heap_fixes_down_first_when_replacing_nan_weight() {
        let mut heap = PqHeapImpl::new();
        for item in [job(1, 10.0), job(2, f64::NAN), job(3, -1.0), job(4, 100.0)] {
            heap.add_or_update(item);
        }
        heap.add_or_update(job(2, 20.0));
        for table_id in [1, 4, 2, 3] {
            assert_eq!(heap.pop().unwrap().table_id(), table_id);
        }
    }

    #[test]
    fn source_priority_calculator_orders_each_indicator() {
        let calculator = PriorityCalculator;
        let weight = |change, size, duration: i64| {
            let mut value = job(1, 0.0);
            value.set_indicators(Indicators {
                change_percentage: change,
                table_size: size,
                last_analysis_duration: duration,
            });
            calculator.calculate_weight(&value)
        };
        let hour = 3_600_000_000_000;
        assert!(weight(0.6, 1_000.0, hour) < weight(1.0, 1_000.0, hour));
        assert!(weight(0.6, 100_000.0, hour) < weight(0.6, 1_000.0, hour));
        assert!(weight(0.6, 1_000.0, hour) < weight(0.6, 1_000.0, 24 * hour));
    }

    /// Pinned `calculatoranalysis.TestPriorityCalculatorWithGeneratedData`:
    /// all 690 realistic size/change/elapsed-time combinations are stable
    /// sorted and byte-compared with the original package fixture.
    #[test]
    fn source_priority_calculator_matches_complete_golden_matrix() {
        const BASE_CHANGE_RATE: f64 = 0.001;
        const CHANGE_RATE_DECAY_LOG: f64 = 3.0;
        const SMALL_TABLE_THRESHOLD: i64 = 100_000;
        const MAX_CHANGE_PERCENTAGE: f64 = 3.0;

        let table_sizes = [
            1_000_i64,
            5_000,
            10_000,
            50_000,
            100_000,
            500_000,
            1_000_000,
            5_000_000,
            10_000_000,
            50_000_000,
            100_000_000,
        ];
        let analyze_times = [
            10_i64, 60, 300, 900, 1_800, 3_600, 7_200, 14_400, 28_800, 43_200, 86_400, 172_800,
            259_200,
        ];
        let mut rows = Vec::new();
        let mut id = 1_i64;
        for table_size in table_sizes {
            for elapsed_seconds in analyze_times {
                let change_rate = if table_size < SMALL_TABLE_THRESHOLD {
                    BASE_CHANGE_RATE
                } else {
                    BASE_CHANGE_RATE
                        * 0.5_f64.powf((table_size as f64).log10() / CHANGE_RATE_DECAY_LOG)
                };
                let max_change = ((table_size as f64) * change_rate * (elapsed_seconds as f64))
                    .min((table_size as f64) * MAX_CHANGE_PERCENTAGE)
                    as i64;
                for changes in [
                    max_change / 10,
                    max_change / 5,
                    max_change / 2,
                    max_change,
                    max_change * 2,
                    max_change * 3,
                ] {
                    if changes <= 0 || changes > table_size * 3 {
                        continue;
                    }
                    let mut analysis_job = job(id, 0.0);
                    analysis_job.set_indicators(Indicators {
                        change_percentage: (changes as f64) / (table_size as f64),
                        table_size: table_size as f64,
                        last_analysis_duration: elapsed_seconds * 1_000_000_000,
                    });
                    rows.push((
                        id,
                        PriorityCalculator.calculate_weight(&analysis_job),
                        table_size,
                        changes,
                        elapsed_seconds,
                    ));
                    id += 1;
                }
            }
        }
        rows.sort_by(|left, right| right.1.total_cmp(&left.1));

        let mut actual = String::from(
            "ID,CalculatedPriority,TableSize,Changes,TimeSinceLastAnalyze,ChangeRatio\n",
        );
        for (id, priority, table_size, changes, elapsed_seconds) in rows {
            writeln!(
                actual,
                "{id},{priority:.4},{table_size},{changes},{elapsed_seconds},{:.4}",
                (changes as f64) / (table_size as f64)
            )
            .expect("writing to a String cannot fail");
        }
        assert_eq!(
            actual,
            include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../../pkg/statistics/handle/autoanalyze/priorityqueue/",
                "calculatoranalysis/testdata/calculated_priorities.golden.csv"
            ))
        );
    }

    #[test]
    fn source_sql_and_json_shapes() {
        let ordinary = NonPartitionedTableAnalysisJob {
            table_id: 1,
            schema_name: "test".to_owned(),
            table_name: "t".to_owned(),
            indicators: Indicators {
                change_percentage: 0.5,
                table_size: 100.0,
                last_analysis_duration: 1_800_000_000_000,
            },
            ..NonPartitionedTableAnalysisJob::default()
        };
        assert_eq!(
            ordinary.gen_sql_for_analyze_table(),
            (
                "analyze table %n.%n",
                vec!["test".to_owned(), "t".to_owned()]
            )
        );
        let json = AnalysisJob::NonPartitioned(ordinary).as_json();
        assert_eq!(json.kind, "analyzeTable");
        assert_eq!(json.indicators.change_percentage, "50.00%");
        assert_eq!(json.indicators.last_analysis_duration, "30m0s");
        let json_value = |weight| {
            let mut partition_index_ids = HashMap::new();
            partition_index_ids.insert(2, vec![22]);
            partition_index_ids.insert(10, vec![101]);
            AnalysisJobJson {
                kind: "analyzeTable".to_owned(),
                table_id: 1,
                weight,
                partition_ids: None,
                index_ids: None,
                partition_index_ids: Some(partition_index_ids),
                indicators: IndicatorsJson {
                    change_percentage: "0.00%".to_owned(),
                    table_size: "0.00".to_owned(),
                    last_analysis_duration: "0s".to_owned(),
                },
                has_newly_added_index: true,
            }
        };
        for _ in 0..64 {
            let encoded = serde_json::to_string(&json_value(1.0)).unwrap();
            assert_eq!(
                encoded,
                "{\"type\":\"analyzeTable\",\"table_id\":1,\"weight\":1,\"partition_ids\":null,\"index_ids\":null,\"partition_index_ids\":{\"10\":[101],\"2\":[22]},\"indicators\":{\"change_percentage\":\"0.00%\",\"table_size\":\"0.00\",\"last_analysis_duration\":\"0s\"},\"has_newly_added_index\":true}",
                "Go encoding/json preserves declaration order, writes a nil slice as null, emits integral floats without `.0`, and sorts integer map keys by decimal text"
            );
        }
        let encoded_weight = |weight| {
            let encoded = serde_json::to_string(&json_value(weight)).unwrap();
            encoded
                .split_once("\"weight\":")
                .unwrap()
                .1
                .split_once(',')
                .unwrap()
                .0
                .to_owned()
        };
        for (weight, expected) in [
            (-0.0, "-0"),
            (0.0, "0"),
            (1e-6, "0.000001"),
            (1e-7, "1e-7"),
            (1e20, "100000000000000000000"),
            (1e21, "1e+21"),
            (f64::MAX, "1.7976931348623157e+308"),
        ] {
            assert_eq!(encoded_weight(weight), expected);
        }
        for weight in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(serde_json::to_string(&json_value(weight)).is_err());
        }
        assert_eq!(
            get_partition_sql("analyze table %n.%n partition", " index %n", 2),
            "analyze table %n.%n partition %n, %n index %n"
        );
    }

    #[test]
    fn source_interval_sentinels_and_failure_gate() {
        assert_eq!(average_analysis_duration(None), NO_RECORD);
        assert_eq!(average_analysis_duration(Some(-1.0)), NO_RECORD);
        assert_eq!(average_analysis_duration(Some(1.75)), 1_000_000_000);
        assert_eq!(last_failed_analysis_duration(None), NO_RECORD);
        assert_eq!(last_failed_analysis_duration(Some(0)), JUST_FAILED);
        assert_eq!(
            last_failed_analysis_duration(Some(-1)),
            DEFAULT_FAILED_ANALYSIS_WAIT_TIME
        );
        assert_eq!(
            valid_to_analyze(JUST_FAILED, NO_RECORD),
            (false, "last analysis just failed".to_owned())
        );
        assert_eq!(
            valid_to_analyze(60_000_000_000, NO_RECORD).1,
            "last failed analysis duration is less than 30m0s"
        );
        assert_eq!(
            valid_to_analyze(60_000_000_000, 40_000_000_000).1,
            "last failed analysis duration is less than 2 times the average analysis duration"
        );
        assert_eq!(
            valid_to_analyze(NO_RECORD, NO_RECORD),
            (true, String::new())
        );
    }

    fn initialized_queue() -> Arc<AnalysisPriorityQueue> {
        let source = Arc::new(MockJobContext {
            inventory: Mutex::new(Some(inventory(Vec::new(), PartitionPruneMode::Dynamic))),
            succeed: Mutex::new(true),
            ..MockJobContext::default()
        });
        let queue = AnalysisPriorityQueue::new(source);
        queue.initialize().unwrap();
        queue
    }

    /// Go `TestConcurrentCloseAndBackgroundOperations`: Close does not
    /// deadlock while `run` keeps processing DML changes.
    #[test]
    fn close_does_not_deadlock_with_background_dml_processing() {
        let _guard = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/statistics/handle/autoanalyze/priorityqueue/tryBlockCloseAnalysisPriorityQueue",
            "return(true)",
        );
        let queue = initialized_queue();
        let (done, closed) = mpsc::unbounded();
        let closer = Arc::clone(&queue);
        std::thread::spawn(move || {
            closer.close();
            let _ = done.send(());
        });
        closed
            .recv_timeout(Duration::from_secs(20))
            .expect("Close() timed out - likely deadlock detected");
        assert!(!queue.is_initialized());
    }

    /// Go `TestPanicAndRecoverInQueueRun`: a panic in `run` resets the queue,
    /// and Close returns.
    #[test]
    fn a_panic_in_run_resets_the_queue() {
        let _guard = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/statistics/handle/autoanalyze/priorityqueue/panicInAnalysisPriorityQueueRun",
            "return(true)",
        );
        let queue = initialized_queue();
        // The recovered panic resets the queue before anyone closes it.
        let deadline = Instant::now() + Duration::from_secs(5);
        while queue.is_initialized() {
            assert!(Instant::now() < deadline, "the run panic did not reset the queue");
            tidb_goruntime::proc::sleep(Duration::from_millis(5));
        }
        queue.close();
        assert!(!queue.is_initialized());
    }

    #[test]
    fn source_queue_initialization_dml_retry_and_ddl_gate() {
        let table = table_info(1, "t", &[]);
        let mut image = inventory(
            vec![InventoryTable {
                table: Arc::clone(&table),
                global_stats: Some(stats(1, 5, 100, 60)),
                partition_stats: HashMap::new(),
            }],
            PartitionPruneMode::Dynamic,
        );
        let source = Arc::new(MockJobContext {
            inventory: Mutex::new(Some(image.clone())),
            next_check_version: std::sync::atomic::AtomicU64::new(10),
            succeed: Mutex::new(true),
            ..MockJobContext::default()
        });
        let queue = AnalysisPriorityQueue::new(source.clone());
        assert_eq!(queue.len().unwrap_err(), QueueError::NotInitialized);
        let any_event = SchemaChangeEvent::new_flashback_cluster_event();
        assert_eq!(
            queue.handle_ddl_event(&any_event).unwrap_err(),
            DdlHandleError::NotReadyRetryLater
        );
        let enabled = tidb_vardef::RUN_AUTO_ANALYZE.swap(false, std::sync::atomic::Ordering::SeqCst);
        assert!(queue.handle_ddl_event(&any_event).is_ok());
        tidb_vardef::RUN_AUTO_ANALYZE.store(enabled, std::sync::atomic::Ordering::SeqCst);

        queue.initialize().unwrap();
        assert_eq!(queue.len().unwrap(), 1);
        let running = queue.pop().unwrap();
        assert_eq!(running.table_id(), 1);
        assert_eq!(queue.running_jobs(), HashSet::from([1]));

        image.tables[0].global_stats = Some(stats(1, 11, 100, 70));
        source
            .next_check_version
            .store(12, std::sync::atomic::Ordering::Relaxed);
        *source
            .inventory
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(image.clone());
        queue.process_dml_changes();
        assert!(queue.is_empty().unwrap());
        assert_eq!(queue.snapshot().unwrap().must_retry_tables, vec![1]);

        assert!(running.analyze());
        queue.requeue_must_retry_jobs();
        assert_eq!(queue.len().unwrap(), 1);
        queue
            .handle_ddl_event(&SchemaChangeEvent::new_drop_table_event((*table).clone()))
            .unwrap();
        assert!(queue.is_empty().unwrap());
        queue.close();
        assert_eq!(queue.len().unwrap_err(), QueueError::NotInitialized);
    }

    /// Go `isTableHandledByPriorityQueue` at both of its call sites: a
    /// materialized view log gets no job when the queue is built, when its
    /// row counts change, or when a must-retry table is queued again.
    #[test]
    fn materialized_view_log_tables_get_no_job() {
        let mut log = (*table_info(40, "$mlog$t", &[])).clone();
        log.materialized_view_log = Some(GoShared::new(Default::default()));
        let mut image = inventory(
            vec![InventoryTable {
                table: Arc::new(log),
                global_stats: Some(stats(40, 5, 100, 60)),
                partition_stats: HashMap::new(),
            }],
            PartitionPruneMode::Dynamic,
        );
        let source = Arc::new(MockJobContext {
            inventory: Mutex::new(Some(image.clone())),
            next_check_version: std::sync::atomic::AtomicU64::new(10),
            ..MockJobContext::default()
        });
        let queue = AnalysisPriorityQueue::new(source.clone());
        queue.initialize().unwrap();
        assert!(queue.is_empty().unwrap());

        image.tables[0].global_stats = Some(stats(40, 11, 100, 70));
        *source.inventory.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(image);
        queue.process_dml_changes();
        assert!(queue.is_empty().unwrap());

        queue.lock_state().must_retry_jobs.insert(40);
        queue.requeue_must_retry_jobs();
        assert!(queue.is_empty().unwrap());
        queue.close();
    }

    /// Go master `GET /stats/priority-queue` for each job type: the targets
    /// a type does not have are nil in Go, so `null`; its own empty slice
    /// stays `[]`, and its own empty map `{}`.
    #[test]
    fn job_json_writes_the_targets_of_other_job_types_as_null() {
        let targets = |job: AnalysisJob| {
            let json = serde_json::to_value(job.as_json()).unwrap();
            ["partition_ids", "index_ids", "partition_index_ids"].map(|key| json[key].to_string())
        };
        assert_eq!(targets(job(1, 1.0)), ["null", "[]", "null"]);
        assert_eq!(
            targets(AnalysisJob::StaticPartitioned(Default::default())),
            ["null", "[]", "null"]
        );
        assert_eq!(
            targets(AnalysisJob::DynamicPartitioned(Default::default())),
            ["[]", "null", "{}"]
        );
    }

    #[test]
    fn source_queue_static_lock_and_view_filters() {
        let partitioned = table_info(10, "pt", &[(11, "p0"), (12, "p1")]);
        let mut view = (*table_info(20, "v", &[])).clone();
        view.view = Some(GoShared::new(Default::default()));
        let mut image = inventory(
            vec![
                InventoryTable {
                    table: partitioned,
                    global_stats: Some(stats(10, 5, 200, 150)),
                    partition_stats: HashMap::from([
                        (PartitionIdAndName::new("p0", 11), stats(11, 5, 100, 60)),
                        (PartitionIdAndName::new("p1", 12), stats(12, 5, 100, 60)),
                    ]),
                },
                InventoryTable {
                    table: Arc::new(view),
                    global_stats: Some(stats(20, 5, 100, 60)),
                    partition_stats: HashMap::new(),
                },
            ],
            PartitionPruneMode::Static,
        );
        image.locked_table_ids.insert(10);
        let source = Arc::new(MockJobContext {
            inventory: Mutex::new(Some(image.clone())),
            ..MockJobContext::default()
        });
        let queue = AnalysisPriorityQueue::new(source.clone());
        queue.initialize().unwrap();
        assert!(queue.is_empty().unwrap());
        queue.close();

        image.locked_table_ids = HashSet::from([12]);
        *source
            .inventory
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(image);
        queue.initialize().unwrap();
        assert_eq!(queue.len().unwrap(), 1);
        assert_eq!(queue.peek().unwrap().table_id(), 11);
    }

    /// Go `TestNonPartitionedTableValidateAndPrepareRetriesNotReadyMV`
    /// (b98174386ec): a materialized view whose initial build is not ready
    /// is not analyzed, and the job is retried; a ready one is analyzed.
    #[test]
    fn not_ready_materialized_view_is_retried_not_analyzed() {
        let mut table = (*table_info(20, "mv_not_ready", &[])).clone();
        table.partition = None;
        table.materialized_view = Some(GoShared::new(tidb_model::table::MaterializedViewInfo {
            init_build_state: tidb_model::table::MViewInitBuildState::BUILDING,
            ..tidb_model::table::MaterializedViewInfo::default()
        }));
        let context = MockJobContext {
            lookup: Mutex::new(Some(TableLookup::Found {
                schema_name: "test".to_owned(),
                table: Arc::new(table.clone()),
            })),
            last_failed: Mutex::new(Ok(NO_RECORD)),
            average: Mutex::new(Ok(NO_RECORD)),
            ..MockJobContext::default()
        };
        let mut job = AnalysisJob::NonPartitioned(NonPartitionedTableAnalysisJob {
            table_id: 20,
            ..NonPartitionedTableAnalysisJob::default()
        });
        let result = job.validate_and_prepare(&context);
        assert!(!result.valid);
        assert!(result.must_retry);
        assert!(result.reason.contains("initial build is in progress"), "{}", result.reason);

        table.materialized_view = Some(GoShared::new(tidb_model::table::MaterializedViewInfo::default()));
        *context.lookup.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(TableLookup::Found {
            schema_name: "test".to_owned(),
            table: Arc::new(table),
        });
        assert_eq!(job.validate_and_prepare(&context), ValidationResult::valid());
    }

    #[test]
    fn source_validate_prepare_and_dynamic_batch_execution() {
        let mut table = (*table_info(10, "pt", &[(11, "p0"), (12, "p1"), (13, "p2")])).clone();
        table.indices = GoSharedPointerSlice::from_handles(vec![Some(GoShared::new(IndexInfo {
            id: 7,
            name: CiString::new("idx"),
            state: SchemaState::PUBLIC,
            ..IndexInfo::default()
        }))]);
        let context = MockJobContext {
            lookup: Mutex::new(Some(TableLookup::Found {
                schema_name: "test".to_owned(),
                table: Arc::new(table),
            })),
            last_failed: Mutex::new(Ok(NO_RECORD)),
            average: Mutex::new(Ok(NO_RECORD)),
            succeed: Mutex::new(true),
            ..MockJobContext::default()
        };
        let mut job = AnalysisJob::DynamicPartitioned(DynamicPartitionedTableAnalysisJob {
            global_table_id: 10,
            partition_ids: HashSet::from([11, 12, 13]),
            table_stats_version: 2,
            need_version_rewrite_warning: true,
            ..DynamicPartitionedTableAnalysisJob::default()
        });
        assert_eq!(
            job.validate_and_prepare(&context),
            ValidationResult::valid()
        );
        assert!(job.analyze(&context));
        let calls = context
            .calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].2, "analyze table %n.%n partition %n, %n");
        assert_eq!(calls[0].3, ["test", "pt", "p0", "p1"]);
        assert_eq!(calls[1].3, ["test", "pt", "p2"]);
    }

    #[test]
    fn source_auto_analysis_time_window_is_utc_minute_inclusive() {
        let start = DateTime::parse_from_rfc3339("1970-01-01T22:00:00+00:00").unwrap();
        let end = DateTime::parse_from_rfc3339("1970-01-01T06:00:00+00:00").unwrap();
        let window = AutoAnalysisTimeWindow::new(start, end);
        let at = |hour| {
            DateTime::parse_from_rfc3339(&format!("2026-01-01T{hour:02}:00:00+00:00"))
                .unwrap()
                .with_timezone(&Utc)
        };
        assert!(window.is_within_time_window(at(22)));
        assert!(window.is_within_time_window(at(6)));
        assert!(!window.is_within_time_window(at(12)));
        assert!(!AutoAnalysisTimeWindow::default().is_within_time_window(at(1)));
    }

    #[test]
    fn source_captures_dml_watermark_before_each_scan() {
        let source = Arc::new(MockJobContext {
            inventory: Mutex::new(Some(inventory(Vec::new(), PartitionPruneMode::Dynamic))),
            ..MockJobContext::default()
        });
        let queue = AnalysisPriorityQueue::new(source.clone());
        queue.initialize().unwrap();
        assert_eq!(source.take_calls(), ["version", "session", "all tables"]);
        queue.process_dml_changes();
        assert_eq!(source.take_calls(), ["version", "session", "all statistics"]);
        queue.close();
    }

    /// Only the initialization and a rebuild scan the schema; every other
    /// operation reads the tables it is about.
    #[test]
    fn an_operation_reads_only_the_tables_it_is_about() {
        let table = |id: i64, modified: i64| InventoryTable {
            table: table_info(id, &format!("t{id}"), &[]),
            global_stats: Some(stats(id, 5, 100, modified)),
            partition_stats: HashMap::new(),
        };
        let mut image = inventory((1..=20).map(|id| table(id, 60)).collect(), PartitionPruneMode::Dynamic);
        let source = Arc::new(MockJobContext {
            inventory: Mutex::new(Some(image.clone())),
            ..MockJobContext::default()
        });
        let queue = AnalysisPriorityQueue::new(source.clone());
        queue.initialize().unwrap();
        assert_eq!(queue.len().unwrap(), 20);
        source.take_calls();

        // A dropped table's jobs are deleted without a read.
        let dropped = (*image.tables[0].table).clone();
        queue.handle_ddl_event(&SchemaChangeEvent::new_drop_table_event(dropped)).unwrap();
        assert_eq!(queue.len().unwrap(), 19);
        assert!(source.take_calls().is_empty());

        // A changed table that has a job keeps it, with a new weight.
        image.tables[1].global_stats = Some(stats(2, 15, 100, 90));
        // A changed table that has none, such as the one just dropped, is
        // looked up alone.
        image.tables[0].global_stats = Some(stats(1, 15, 100, 90));
        *source.inventory.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(image);
        queue.process_dml_changes();
        assert_eq!(source.take_calls(), ["version", "session", "all statistics", "table"]);
        assert_eq!(queue.len().unwrap(), 20);

        let running = queue.pop().unwrap();
        assert!(!running.analyze());
        source.take_calls();
        queue.requeue_must_retry_jobs();
        assert_eq!(source.take_calls(), ["table", "session", "table"]);

        queue.refresh_last_analysis_duration();
        assert_eq!(source.take_calls(), ["start ts"]);
        assert_eq!(queue.len().unwrap(), 20);
        queue.close();
    }

    #[test]
    fn source_static_retry_recreates_the_whole_table() {
        let table = table_info(10, "pt", &[(11, "p0"), (12, "p1")]);
        let image = inventory(
            vec![InventoryTable {
                table,
                global_stats: Some(stats(10, 5, 200, 150)),
                partition_stats: HashMap::from([
                    (PartitionIdAndName::new("p0", 11), stats(11, 5, 100, 60)),
                    (PartitionIdAndName::new("p1", 12), stats(12, 5, 100, 70)),
                ]),
            }],
            PartitionPruneMode::Static,
        );
        let source = Arc::new(MockJobContext {
            inventory: Mutex::new(Some(image)),
            ..MockJobContext::default()
        });
        let queue = AnalysisPriorityQueue::new(source.clone());
        queue.initialize().unwrap();
        let failed = queue.pop().unwrap();
        let completed = queue.pop().unwrap();
        assert!(!failed.analyze());
        *source
            .succeed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
        assert!(completed.analyze());
        assert!(queue.is_empty().unwrap());
        queue.requeue_must_retry_jobs();
        assert_eq!(queue.len().unwrap(), 2);
        assert_eq!(
            queue
                .snapshot()
                .unwrap()
                .current_jobs
                .iter()
                .map(|job| job.table_id)
                .collect::<HashSet<_>>(),
            HashSet::from([11, 12])
        );
        queue.close();
    }

    #[test]
    fn source_concurrent_close_waits_for_one_worker_reset() {
        let source = Arc::new(MockJobContext {
            inventory: Mutex::new(Some(inventory(Vec::new(), PartitionPruneMode::Dynamic))),
            ..MockJobContext::default()
        });
        let queue = AnalysisPriorityQueue::new(source);
        queue.initialize().unwrap();
        let threads = (0..8)
            .map(|_| {
                let queue = Arc::clone(&queue);
                std::thread::spawn(move || queue.close())
            })
            .collect::<Vec<_>>();
        for thread in threads {
            thread.join().unwrap();
        }
        assert!(!queue.is_initialized());
        assert_eq!(queue.len().unwrap_err(), QueueError::NotInitialized);
    }

    #[test]
    fn source_rebuild_failure_keeps_go_empty_initialized_queue() {
        let source = Arc::new(MockJobContext {
            inventory: Mutex::new(Some(inventory(
                vec![InventoryTable {
                    table: table_info(1, "t", &[]),
                    global_stats: Some(stats(1, 5, 100, 60)),
                    partition_stats: HashMap::new(),
                }],
                PartitionPruneMode::Dynamic,
            ))),
            ..MockJobContext::default()
        });
        let queue = AnalysisPriorityQueue::new(source.clone());
        queue.initialize().unwrap();
        assert_eq!(queue.len().unwrap(), 1);
        *source
            .inventory
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        assert_eq!(
            queue.rebuild().unwrap_err(),
            QueueRuntimeError::Source("inventory unavailable".to_owned())
        );
        assert!(queue.is_initialized());
        assert!(queue.is_empty().unwrap());
        queue.close();
    }

    #[test]
    fn source_ddl_partition_and_table_event_matrix() {
        let table = table_info(10, "pt", &[(11, "p0"), (12, "p1")]);
        let source = Arc::new(MockJobContext {
            inventory: Mutex::new(Some(inventory(
                vec![InventoryTable {
                    table: Arc::clone(&table),
                    global_stats: Some(stats(10, 5, 200, 150)),
                    partition_stats: HashMap::from([
                        (PartitionIdAndName::new("p0", 11), stats(11, 5, 100, 60)),
                        (PartitionIdAndName::new("p1", 12), stats(12, 5, 100, 60)),
                    ]),
                }],
                PartitionPruneMode::Dynamic,
            ))),
            ..MockJobContext::default()
        });
        let queue = AnalysisPriorityQueue::new(source.clone());
        queue.initialize().unwrap();
        assert_eq!(queue.peek().unwrap().table_id(), 10);
        queue
            .handle_ddl_event(
                &SchemaChangeEvent::new_drop_partition_event((*table).clone(), partitions(&[(11, "p0")])),
            )
            .unwrap();
        assert_eq!(queue.len().unwrap(), 1);
        queue
            .handle_ddl_event(
                &SchemaChangeEvent::new_truncate_partition_event(
                    (*table).clone(),
                    partitions(&[(13, "p1")]),
                    partitions(&[(12, "p1")]),
                ),
            )
            .unwrap();
        assert_eq!(queue.len().unwrap(), 1);
        queue
            .handle_ddl_event(
                &SchemaChangeEvent::new_drop_schema_event(
                    &tidb_model::db::DBInfo::default(),
                    &[tidb_ddl_notifier::MiniTableInfoForSchemaEvent::new(&table)],
                ),
            )
            .unwrap();
        assert!(queue.is_empty().unwrap());

        queue.rebuild().unwrap();
        let mut running = queue.pop().unwrap();
        if let AnalysisJob::DynamicPartitioned(job) = &mut running.job {
            job.schema_name = "test".to_owned();
            job.global_table_name = "pt".to_owned();
            job.partition_names = vec!["p0".to_owned()];
        }
        queue
            .handle_ddl_event(
                &SchemaChangeEvent::new_add_index_event((*table).clone(), Vec::new(), false),
            )
            .unwrap();
        assert_eq!(queue.snapshot().unwrap().must_retry_tables, [10]);
        assert!(!running.analyze());
        queue.close();
    }

    #[test]
    fn source_factory_matches_ratio_index_version_and_partition_rules() {
        analyze_tables_of_any_size();
        let mut table = (*table_info(1, "t", &[])).clone();
        table.indices = GoSharedPointerSlice::from_handles(vec![Some(GoShared::new(IndexInfo {
            id: 7,
            name: CiString::new("idx"),
            state: SchemaState::PUBLIC,
            ..IndexInfo::default()
        }))]);
        let mut table_stats = stats(1, 5, 100, 40);
        table_stats.hist_coll.stats_version = 1;
        let disabled = AnalysisJobFactory::new(0.0, 10 << 18, 2);
        let job = disabled
            .create_non_partitioned_table_analysis_job(&table, &table_stats)
            .unwrap();
        assert_eq!(job.indicators().change_percentage, 0.0);
        assert_eq!(job.as_json().index_ids, Some(vec![7]));
        assert!(matches!(
            job,
            AnalysisJob::NonPartitioned(NonPartitionedTableAnalysisJob {
                need_version_rewrite_warning: true,
                table_stats_version: 2,
                ..
            })
        ));

        table.indices = GoSharedPointerSlice::default();
        assert!(disabled
            .create_non_partitioned_table_analysis_job(&table, &table_stats)
            .is_none());
        table_stats.last_analyze_version = 0;
        let unanalyzed = disabled
            .create_non_partitioned_table_analysis_job(&table, &table_stats)
            .unwrap();
        assert_eq!(unanalyzed.indicators().change_percentage, 1.0);
        assert_eq!(
            unanalyzed.indicators().last_analysis_duration,
            UNANALYZED_LAST_ANALYSIS_DURATION
        );

        let threshold = AnalysisJobFactory::new(0.4, 10 << 18, 2);
        table_stats.last_analyze_version = 1;
        assert!(threshold
            .create_non_partitioned_table_analysis_job(&table, &table_stats)
            .is_none());
        table_stats.hist_coll.modify_count = 41;
        assert_eq!(
            threshold
                .create_non_partitioned_table_analysis_job(&table, &table_stats)
                .unwrap()
                .indicators()
                .change_percentage,
            0.41
        );
    }

    #[test]
    fn source_validation_reasons_and_retry_flags_match_go() {
        let context = MockJobContext::default();
        let mut ordinary = job(1, 0.0);
        assert_eq!(
            ordinary.validate_and_prepare(&context),
            ValidationResult::invalid("table does not exist", false)
        );
        *context
            .lookup
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(TableLookup::SchemaMissing);
        assert_eq!(
            ordinary.validate_and_prepare(&context),
            ValidationResult::invalid("schema does not exist", false)
        );

        let plain = table_info(1, "t", &[]);
        *context
            .lookup
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(TableLookup::Found {
            schema_name: "test".to_owned(),
            table: plain,
        });
        let mut static_job = AnalysisJob::StaticPartitioned(StaticPartitionedTableAnalysisJob {
            global_table_id: 1,
            static_partition_id: 2,
            ..StaticPartitionedTableAnalysisJob::default()
        });
        assert_eq!(
            static_job.validate_and_prepare(&context),
            ValidationResult::invalid("table is not a partitioned table", false)
        );

        let partitioned = table_info(1, "pt", &[(2, "p0")]);
        *context
            .lookup
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(TableLookup::Found {
            schema_name: "test".to_owned(),
            table: partitioned,
        });
        if let AnalysisJob::StaticPartitioned(job) = &mut static_job {
            job.static_partition_id = 3;
        }
        assert_eq!(
            static_job.validate_and_prepare(&context),
            ValidationResult::invalid("partition does not exist", false)
        );

        *context
            .last_failed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Err("read failed".to_owned());
        let mut ordinary = job(1, 0.0);
        assert_eq!(
            ordinary.validate_and_prepare(&context),
            ValidationResult::invalid(
                "fail to get last failed analysis duration: read failed",
                true,
            )
        );
    }

    #[test]
    fn source_analysis_stops_on_failure_and_uses_only_first_index() {
        let context = MockJobContext::default();
        let ordinary = AnalysisJob::NonPartitioned(NonPartitionedTableAnalysisJob {
            index_ids: HashSet::from([1, 2]),
            schema_name: "test".to_owned(),
            table_name: "t".to_owned(),
            index_names: vec!["i1".to_owned(), "i2".to_owned()],
            table_stats_version: 2,
            ..NonPartitionedTableAnalysisJob::default()
        });
        assert!(!ordinary.analyze(&context));
        let calls = context
            .calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].3, ["test", "t", "i1"]);
        drop(calls);

        context
            .calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        let dynamic = AnalysisJob::DynamicPartitioned(DynamicPartitionedTableAnalysisJob {
            partition_ids: HashSet::from([1, 2, 3]),
            schema_name: "test".to_owned(),
            global_table_name: "pt".to_owned(),
            partition_names: vec!["p0".to_owned(), "p1".to_owned(), "p2".to_owned()],
            table_stats_version: 2,
            ..DynamicPartitionedTableAnalysisJob::default()
        });
        assert!(!dynamic.analyze(&context));
        assert_eq!(
            context
                .calls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .len(),
            1
        );
    }

    #[test]
    fn source_stringer_and_duration_units_match_go() {
        let value = AnalysisJob::NonPartitioned(NonPartitionedTableAnalysisJob {
            table_id: 1,
            index_ids: HashSet::from([7]),
            indicators: Indicators {
                change_percentage: 0.5,
                table_size: 12.0,
                last_analysis_duration: 1_500_000,
            },
            table_stats_version: 2,
            weight: 3.25,
            schema_name: "test".to_owned(),
            table_name: "t".to_owned(),
            index_names: vec!["idx".to_owned()],
            ..NonPartitionedTableAnalysisJob::default()
        });
        assert_eq!(tidb_goruntime::go_duration::format_go_duration(1_500), "1.5µs");
        assert_eq!(tidb_goruntime::go_duration::format_go_duration(1_500_000), "1.5ms");
        assert_eq!(tidb_goruntime::go_duration::format_go_duration(-1_500_000), "-1.5ms");
        assert_eq!(
            value.to_string(),
            "NonPartitionedTableAnalysisJob:\n\tAnalyzeType: analyzeIndex\n\tIndexes: idx\n\tSchema: test\n\tTable: t\n\tTableID: 1\n\tTableStatsVer: 2\n\tChangePercentage: 0.500000\n\tTableSize: 12.00\n\tLastAnalysisDuration: 1.5ms\n\tWeight: 3.250000\n"
        );
    }
}
