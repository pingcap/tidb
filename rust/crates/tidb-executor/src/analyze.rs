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

//! What `ANALYZE TABLE` COMPUTES: which columns and indexes it covers, how a
//! scanned row contributes to the sample, and the histogram/TopN pair each
//! one ends up with.
//!
//! Everything here is independent of where the rows came from and of where
//! the result is stored: the cluster analyzer (`crate::cluster_analyze`)
//! scans a table's record range through a transaction's snapshot, drives the
//! [`AnalyzePlan`] and [`AnalyzeRun`] here, and writes the `mysql.stats_*`
//! rows a Go TiDB reads back. The Go source of truth is
//! `pkg/executor/analyze_col_sampling.go` (the sampling) and
//! `pkg/statistics/builder.go` (the histogram), reached through
//! [`tidb_stats::row_sample_collector`] and [`tidb_stats::builder`].
//!
//! # What a caller still owns
//!
//! The row source, and the storage. A caller opens the scan, hands each row's
//! analyzed-column values to [`AnalyzeRun::push`], and decides what to do
//! with the [`AnalyzedTable`] that [`AnalyzeRun::finish`] returns. Its own
//! transport failures retain their tier-specific owner. Expression evaluation
//! and local table-read errors retain the shared execution error until SQL delivery.
//!
//! # What is refused, and why refusing is the honest answer
//!
//! A value this engine cannot reproduce exactly is refused by name rather
//! than approximated: a wrong histogram is worse than no histogram, because
//! the planner trusts it and a missing one falls back to the pseudo rates
//! that are visibly labelled `stats:pseudo`.

pub mod exec;
pub mod panic_recovery;

use std::borrow::{Borrow, Cow};

use tidb_charset::Collation;
#[cfg(test)]
use tidb_codec::encode_value;
use tidb_codec::{append_value_refs_in_timezone, estimate_value_size};
use tidb_datatype::{CollationCollator, Datum, EvalType, FieldType, FieldTypeCode};
use tidb_stats::builder::{
    build_hist_and_topn, BuildOptions, SampleCollector, SampleItem, EMPTY_SAMPLE_ITEM_SIZE,
};
use tidb_stats::cmsketch::TopN;
use tidb_stats::histogram::Histogram;
use tidb_stats::row_sample_collector::{
    get_adjusted_sample_rate, HashedSlotValue, RowSampleCollector, SamplePolicy, SlotValue,
};
use tidb_stats::sample_bytes::MAX_SAMPLE_VALUE_LENGTH;

/// `statistics.Version2`, the only generation this engine writes.
pub const STATS_VERSION_2: i64 = 2;

/// Pinned Go `CMSketchSizeLimit`: legacy CMS width/depth are still parsed and
/// validated even though Analyze v2 does not build a CMSketch.

/// Why one `ANALYZE TABLE` could not be computed.
///
/// Execution errors retain their shared owner; cluster transport errors remain
/// in the caller's error type (see the module doc).
#[derive(Debug)]
pub enum AnalyzeError {
    /// A sampled expression or table read failed with its original SQL identity.
    Execution(Box<crate::DriverError>),
    /// A sampled value could not be encoded into the domain the builder
    /// compares in.
    Encode(String),
    /// A table or statement shape whose statistics this engine does not
    /// produce. The detail names it.
    Unsupported(String),
}

impl std::fmt::Display for AnalyzeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Execution(error) => write!(formatter, "{error}"),
            Self::Encode(detail) => write!(formatter, "a sampled value did not encode: {detail}"),
            Self::Unsupported(detail) => formatter.write_str(detail),
        }
    }
}

impl std::error::Error for AnalyzeError {}

impl From<crate::DriverError> for AnalyzeError {
    fn from(error: crate::DriverError) -> Self {
        Self::Execution(Box::new(error))
    }
}

impl From<tidb_table::tables::KvTableError> for AnalyzeError {
    fn from(error: tidb_table::tables::KvTableError) -> Self {
        crate::DriverError::from(crate::ExecError::from(error)).into()
    }
}

impl From<AnalyzeError> for crate::DriverError {
    fn from(error: AnalyzeError) -> Self {
        match error {
            AnalyzeError::Execution(error) => *error,
            other @ (AnalyzeError::Encode(_) | AnalyzeError::Unsupported(_)) => {
                Self::unsupported(other.to_string())
            }
        }
    }
}

/// The knobs one `ANALYZE TABLE ... WITH ...` statement set.
///
/// Every field is already the *effective* value: the statement's, or the
/// session default when the statement named none.
#[derive(Clone, Copy, Debug)]
pub struct AnalyzeOptions {
    /// `WITH n BUCKETS`.
    pub num_buckets: isize,
    /// `WITH m TOPN`.
    pub num_topn: isize,
    /// `WITH k SAMPLES`; `0` leaves the rate in charge.
    pub num_samples: usize,
    /// `WITH r SAMPLERATE`; `None` derives it from the table's row count.
    pub sample_rate: Option<f64>,
    /// Go `opts[ast.AnalyzeOptNDVRate]`: the NDVRATE the statement or the
    /// saved options ask for, or a non-positive value for none.
    pub requested_ndv_rate: f64,
    /// Go `AnalyzeColumnsReq.NdvRate`: the rate `chooseNDVRate` sends.
    pub ndv_rate: Option<f64>,
}

impl Default for AnalyzeOptions {
    fn default() -> Self {
        Self {
            num_buckets: tidb_vardef::ANALYZE_DEFAULT_NUM_BUCKETS
                .load(std::sync::atomic::Ordering::SeqCst) as isize,
            num_topn: tidb_vardef::ANALYZE_DEFAULT_NUM_TOP_N
                .load(std::sync::atomic::Ordering::SeqCst) as isize,
            num_samples: 0,
            sample_rate: None,
            requested_ndv_rate: -1.0,
            ndv_rate: None,
        }
    }
}

impl AnalyzeOptions {
    /// The subset the histogram builder reads.
    #[must_use]
    pub const fn build_options(&self) -> BuildOptions {
        BuildOptions {
            num_buckets: self.num_buckets,
            num_topn: self.num_topn,
        }
    }
}

/// Shared statement authority retained by ANALYZE without formatting its internals.
#[derive(Clone)]
pub struct AnalyzeEvalContext(crate::StmtContext);

impl std::fmt::Debug for AnalyzeEvalContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AnalyzeEvalContext").finish_non_exhaustive()
    }
}

impl std::ops::Deref for AnalyzeEvalContext {
    type Target = crate::StmtContext;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl From<crate::StmtContext> for AnalyzeEvalContext {
    fn from(context: crate::StmtContext) -> Self {
        Self(context)
    }
}

/// One table an `ANALYZE TABLE` statement names, with the knobs it carries.
#[derive(Clone, Debug)]
pub struct AnalyzeStatement {
    /// The schema the table lives in, already resolved against the session's
    /// current database.
    pub schema: String,
    /// The table's name.
    pub table: String,
    /// Whether Go's restricted auto-analyze wrapper submitted this statement.
    /// The ordinary executor path is shared; this marker only affects the
    /// analyze-job identity exposed through `mysql.analyze_jobs`.
    pub auto_analyze: bool,
    /// Live global gate for reading and saving `mysql.analyze_options`.
    pub persist_options: bool,
    /// Whether this statement uses Go's dynamic partition-pruning mode.
    pub dynamic_partition_prune: bool,
    /// Pinned `tidb_skip_missing_partition_stats` value for global merging.
    pub skip_missing_partition_stats: bool,
    /// Go `SessionVars.EnableDDLAnalyzeExecOpt`: the DDL's own ANALYZE also
    /// covers the indexes still in write-reorganization.
    pub enable_ddl_analyze_exec_opt: bool,
    /// Pinned `tidb_enable_analyze_snapshot` count-reconciliation policy.
    pub analyze_snapshot: bool,
    /// Session ANALYZE coprocessor concurrency; nonpositive selects adaptive sizing.
    pub scan_concurrency: i64,
    /// Go `SessionVars.AnalyzeStoreBatchSize`: the full-sampling request's
    /// store batch size; zero disables store batching.
    pub store_batch_size: i64,
    /// Go `tidb_build_stats_concurrency`: the analyze workers.
    pub build_stats_concurrency: usize,
    /// Go `SessionVars.AnalyzePartitionConcurrency`: the save workers.
    pub analyze_partition_concurrency: usize,
    /// Go `tidb_build_sampling_stats_concurrency`: the merge and build
    /// workers of one column task (`samplingStatsConcurrency`).
    pub sampling_stats_concurrency: usize,
    /// Shared statement evaluation and warning context for virtual sample values.
    pub eval_context: AnalyzeEvalContext,
    /// The effective knobs.
    pub options: AnalyzeOptions,
    /// Go `e.ctx.GetDistSQLCtx()`'s `RuntimeStatsColl` and `e.planID`.
    pub runtime_stats: AnalyzeRuntimeStats,
}

/// Go `distsql.Analyze`'s `dctx` collector and `planID`: where the
/// statement's analyze requests record their statistics and scan bytes.
#[derive(Clone, Default)]
pub struct AnalyzeRuntimeStats {
    /// Go `DistSQLContext.RuntimeStatsColl`, `None` when the statement
    /// collects no execution info.
    pub source:
        Option<std::sync::Arc<dyn tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource>>,
    /// Go `Analyze.ID()`.
    pub plan_id: i64,
}

impl std::fmt::Debug for AnalyzeRuntimeStats {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AnalyzeRuntimeStats")
            .field("collects", &self.source.is_some())
            .field("plan_id", &self.plan_id)
            .finish()
    }
}

impl AnalyzeStatement {
    /// The session's analyze variables before
    /// `analyze_statement_with_session_options` reads them; the executor
    /// builder fills in each task's table and options.
    #[must_use]
    pub fn session_vars() -> Self {
        Self {
            schema: String::new(),
            table: String::new(),
            auto_analyze: false,
            persist_options: true,
            dynamic_partition_prune: true,
            skip_missing_partition_stats: true,
            enable_ddl_analyze_exec_opt: false,
            analyze_snapshot: false,
            scan_concurrency: tidb_vardef::defaults::DEF_ANALYZE_DIST_SQL_SCAN_CONCURRENCY,
            store_batch_size: tidb_vardef::defaults::DEF_TIDB_ANALYZE_STORE_BATCH_SIZE,
            build_stats_concurrency: tidb_vardef::defaults::DEF_BUILD_STATS_CONCURRENCY as usize,
            analyze_partition_concurrency:
                tidb_vardef::defaults::DEF_TIDB_ANALYZE_PARTITION_CONCURRENCY as usize,
            sampling_stats_concurrency: tidb_vardef::defaults::DEF_BUILD_SAMPLING_STATS_CONCURRENCY
                as usize,
            eval_context: crate::StmtContext::for_query().into(),
            options: AnalyzeOptions::default(),
            runtime_stats: AnalyzeRuntimeStats::default(),
        }
    }
}

/// One column this `ANALYZE` builds a histogram for.
#[derive(Clone, Debug)]
pub struct AnalyzedColumn {
    /// Go `ColumnInfo.ID`, the `hist_id` the built histogram is stored under.
    pub id: i64,
    /// The column's lowercase name, for a row source that addresses columns
    /// by name.
    pub name: String,
    /// The declared type, used by Go's prefix-index truncation rule.
    pub field_type: FieldType,
    /// What a row with no entry for this column at all reads as.
    ///
    /// Not NULL: a row written before an `ALTER TABLE ... ADD COLUMN` carries
    /// nothing for the added column, and TiDB substitutes the column's
    /// `OriginDefaultValue` on read -- Go encodes it into the analyze scan
    /// request itself (`pkg/executor/builder.go:3246`
    /// `tables.SetPBColumnsDefaultValue`). Reading those rows as NULL would
    /// give the column a `null_count` of every old row and no bucket covering
    /// the default, so `WHERE c = <default>` would estimate ~0 rows.
    pub absent_value: Datum,
    /// The collation whose sort key replaces the value, when the column has
    /// one. `None` covers every non-string column and `ENUM`/`SET`, whose
    /// order is their declaration order rather than any collation's.
    pub collation: Option<Collation>,
}

impl AnalyzedColumn {
    /// The collation a column of this type is sampled under, or the refusal
    /// its collation earns.
    ///
    /// Under new collation, string columns are stored and compared by their
    /// collation KEY. Legacy collation stores the original string bytes.
    /// A new-collation key without a generator cannot be sampled here.
    pub fn sampling_collation(
        field_type: &FieldType,
        qualified_name: &str,
    ) -> Result<Option<Collation>, AnalyzeError> {
        if !tidb_datatype::new_collation_enabled() {
            return Ok(None);
        }
        if field_type.eval_type() != EvalType::String
            || field_type.code() == FieldTypeCode::Enum
            || field_type.code() == FieldTypeCode::Set
        {
            return Ok(None);
        }
        let collation = field_type.collation();
        if matches!(collation, Collation::Utf8Mb4ZhPinyinTiDbAsCs) {
            return Err(AnalyzeError::Unsupported(format!(
                "this node does not analyze {qualified_name}: it has no sort key for \
                 utf8mb4_zh_pinyin_tidb_as_cs"
            )));
        }
        Ok(Some(collation))
    }

    /// The value the histogram stores and compares.
    ///
    /// Under a new collation only the collation key orders the column
    /// correctly, so it -- not the text -- is what Go samples, stores and
    /// compares. That is also why Go's `histogramFromStorageWithParams` reads a
    /// string bound back as raw bytes rather than at the column's declared
    /// type: the stored bound may not even be valid in the column's charset.
    fn stored_value<'a>(&self, value: &'a Datum) -> Cow<'a, Datum> {
        match (self.collation, value) {
            (Some(collation), Datum::String(string)) => {
                Cow::Owned(Datum::Bytes(collation.key(string.bytes())))
            }
            (Some(collation), Datum::Bytes(bytes)) => match collation.immutable_key(bytes) {
                Cow::Borrowed(key) if key.len() == bytes.len() => Cow::Borrowed(value),
                key => Cow::Owned(Datum::Bytes(key.into_owned())),
            },
            _ => Cow::Borrowed(value),
        }
    }
}

/// One index this `ANALYZE` builds a histogram for.
#[derive(Clone, Debug)]
pub struct AnalyzedIndex {
    /// Go `IndexInfo.ID`, the `hist_id` the built histogram is stored under.
    pub id: i64,
    /// Offsets into [`AnalyzePlan::columns`], in index-key order.
    pub column_positions: Vec<usize>,
    /// Go `IndexColumn.Length`, in key-part order.
    pub prefix_lengths: Vec<i64>,
    /// Go `UniqueBySchema(tableInfo, true, id)`: the index's key is distinct
    /// (a one-column key, or a composite NOT NULL key), which switches its
    /// TopN off, and a one-column key's column's too, because a value that
    /// occurs at most once has no "top" to list.
    pub single_column_unique: bool,
}

/// Which columns and indexes one table's `ANALYZE` covers, decided once.
#[derive(Clone, Debug)]
pub struct AnalyzePlan {
    time_zone: tidb_datatype::SessionTimeZone,
    columns: Vec<AnalyzedColumn>,
    indexes: Vec<AnalyzedIndex>,
    /// Column positions covered by a single-column unique index, which is
    /// what switches a column's TopN off.
    unique_covered: Vec<bool>,
    virtual_columns: std::collections::HashSet<i64>,
}

impl AnalyzePlan {
    /// The plan over an already-vetted column and index list.
    ///
    /// Each tier derives the two lists from its own schema representation;
    /// everything downstream of them -- which slots exist, which TopNs are
    /// suppressed, how a row contributes -- is decided here, once.
    pub fn new(
        columns: Vec<AnalyzedColumn>,
        indexes: Vec<AnalyzedIndex>,
        table_name: &str,
    ) -> Result<Self, AnalyzeError> {
        let mut unique_covered = vec![false; columns.len()];
        for index in &indexes {
            for position in &index.column_positions {
                if *position >= columns.len() {
                    return Err(AnalyzeError::Unsupported(format!(
                        "an index of `{table_name}` covers a column that is not analyzable"
                    )));
                }
            }
            // Only a one-column key proves its column distinct (Go
            // `uniqueBySchema`'s `len(idx.Columns) == 1`).
            if let (true, [first]) = (
                index.single_column_unique,
                index.column_positions.as_slice(),
            ) {
                unique_covered[*first] = true;
            }
        }
        Ok(Self {
            time_zone: tidb_datatype::SessionTimeZone::utc(),
            columns,
            indexes,
            unique_covered,
            virtual_columns: Default::default(),
        })
    }

    /// Retains schema-proven column uniqueness even if the covering index is
    /// not itself part of this ANALYZE task.
    #[must_use]
    pub fn with_unique_columns(mut self, ids: impl IntoIterator<Item = i64>) -> Self {
        for id in ids {
            if let Some(position) = self.columns.iter().position(|column| column.id == id) {
                self.unique_covered[position] = true;
            }
        }
        self
    }

    /// Uses the statement timezone to encode sampled timestamp statistics.
    #[must_use]
    pub fn with_time_zone(mut self, time_zone: tidb_datatype::SessionTimeZone) -> Self {
        self.time_zone = time_zone;
        self
    }

    /// Retains virtual values in samples and index keys while suppressing their
    /// column-histogram build tasks, as Go's sampling builder does.
    #[must_use]
    pub fn with_virtual_columns(mut self, ids: impl IntoIterator<Item = i64>) -> Self {
        self.virtual_columns = ids.into_iter().collect();
        self
    }

    /// The analyzed columns, in the order [`AnalyzeRun::push`] expects a
    /// row's values in.
    #[must_use]
    pub fn columns(&self) -> &[AnalyzedColumn] {
        &self.columns
    }

    /// The analyzed indexes, in the order [`AnalyzedTable::indexes`] reports
    /// them.
    #[must_use]
    pub fn indexes(&self) -> &[AnalyzedIndex] {
        &self.indexes
    }

    /// Go's collector counts one slot per column and per column group. An
    /// ordinary single-column index reuses its column's facts; a prefix index
    /// is special and needs the separately cut key's facts.
    pub fn slot_count(&self) -> usize {
        self.columns.len()
            + self
                .indexes
                .iter()
                .filter(|index| index.needs_own_slot())
                .count()
    }

    pub fn index_slot(&self, index_position: usize) -> usize {
        let index = &self.indexes[index_position];
        if !index.needs_own_slot() {
            return index.column_positions[0];
        }
        self.columns.len()
            + self.indexes[..index_position]
                .iter()
                .filter(|earlier| earlier.needs_own_slot())
                .count()
    }

    /// Prepares a complete row's contributions before updating the collector.
    fn prepare_slots(
        &self,
        columns: &[Datum],
        slots: &mut Vec<HashedSlotValue>,
        encoded: &mut Vec<u8>,
    ) -> Result<(), AnalyzeError> {
        slots.clear();
        let needs_keyed_columns = self
            .indexes
            .iter()
            .any(|index| index.needs_own_slot() && !index.has_prefix());
        let mut keyed_columns = Vec::new();
        if needs_keyed_columns {
            keyed_columns.reserve_exact(columns.len());
        }
        for (position, value) in columns.iter().enumerate() {
            let keyed = self.columns[position].stored_value(value);
            encoded.clear();
            append_value_refs_in_timezone(&self.time_zone, encoded, std::slice::from_ref(&keyed))
                .map_err(|error| AnalyzeError::Encode(error.to_string()))?;
            // The size is deliberately the ORIGINAL value's, not the
            // collation key's: Go computes it before the substitution and
            // says so, because `tot_col_size` describes what the table
            // stores.
            let size = match value {
                Datum::String(_) | Datum::Bytes(_) | Datum::Json(_) | Datum::VectorFloat32(_) => {
                    estimate_value_size(value)
                        .map_err(|error| AnalyzeError::Encode(error.to_string()))?
                }
                _ => encoded.len(),
            } as i64
                - 1;
            slots.push(
                SlotValue {
                    encoded_value: encoded,
                    size,
                    is_null: value.is_null(),
                }
                .into_hashed(),
            );
            if needs_keyed_columns {
                keyed_columns.push(keyed);
            }
        }
        for index in self.indexes.iter().filter(|index| index.needs_own_slot()) {
            // Ordinary column groups use the collector's collation-keyed
            // values. A prefix index is a special index in Go: its NDV is
            // collected from the cut index key instead of that column group.
            let group = if index.has_prefix() {
                self.index_values(index, columns)
            } else {
                self.index_values(index, &keyed_columns)
            };
            encoded.clear();
            append_value_refs_in_timezone(&self.time_zone, encoded, &group)
                .map_err(|error| AnalyzeError::Encode(error.to_string()))?;
            let size = index
                .column_positions
                .iter()
                .filter(|position| !columns[**position].is_null())
                .map(|position| slots[*position].size)
                .sum();
            slots.push(
                SlotValue {
                    encoded_value: encoded,
                    size,
                    is_null: group.len() == 1 && group[0].is_null(),
                }
                .into_hashed(),
            );
        }
        Ok(())
    }

    fn index_values<'a>(
        &self,
        index: &AnalyzedIndex,
        sampled: &'a [impl Borrow<Datum>],
    ) -> Vec<Cow<'a, Datum>> {
        index
            .column_positions
            .iter()
            .enumerate()
            .map(|(key_position, column_position)| {
                let value = sampled[*column_position].borrow();
                let length = index.prefix_length(key_position);
                if length == tidb_datatype::UNSPECIFIED_LENGTH {
                    Cow::Borrowed(value)
                } else {
                    Cow::Owned(tidb_tablecodec::clone_datum_by_prefix_len(
                        value,
                        length,
                        &self.columns[*column_position].field_type,
                    ))
                }
            })
            .collect()
    }

    /// One index sample: the index key the histogram is built over.
    ///
    /// `None` when Go would skip the row -- a single-column index whose
    /// column is NULL, or any member past the sample length gate.
    fn index_sample(
        &self,
        index: &AnalyzedIndex,
        sampled: &[Datum],
    ) -> Result<Option<Vec<u8>>, AnalyzeError> {
        if index.column_positions.len() == 1 && sampled[index.column_positions[0]].is_null() {
            return Ok(None);
        }
        for position in &index.column_positions {
            let value = &sampled[*position];
            if value_length(value) > MAX_SAMPLE_VALUE_LENGTH {
                return Ok(None);
            }
        }
        let mut key = Vec::new();
        for value in self.index_values(index, sampled) {
            key.extend_from_slice(&encode_key_of(&value, &self.time_zone)?);
        }
        Ok(Some(key))
    }
}

impl AnalyzedIndex {
    fn prefix_length(&self, position: usize) -> i64 {
        self.prefix_lengths
            .get(position)
            .copied()
            .unwrap_or(tidb_datatype::UNSPECIFIED_LENGTH)
    }

    fn has_prefix(&self) -> bool {
        self.prefix_lengths
            .iter()
            .any(|length| *length != tidb_datatype::UNSPECIFIED_LENGTH)
    }

    /// Whether this index needs distinct collector facts rather than its column slot.
    pub fn needs_own_slot(&self) -> bool {
        self.column_positions.len() > 1 || self.has_prefix()
    }
}

/// One built histogram, before either tier decides where to keep it.
#[derive(Clone, Debug)]
pub struct AnalyzedHistogram {
    /// The column id, or the index id: `mysql.stats_histograms.hist_id`.
    pub id: i64,
    /// `stats_ver`, always [`STATS_VERSION_2`] here.
    pub stats_ver: i64,
    /// The histogram, with cumulative bucket counts.
    pub histogram: Histogram,
    /// The TopN, when this histogram has one.
    pub topn: Option<TopN>,
    /// The full-scan FM sketch used to merge partition NDVs.
    pub fm_sketch: Option<tidb_stats::FmSketch>,
}

/// Everything one `ANALYZE TABLE` computed about one table.
#[derive(Clone, Debug)]
pub struct AnalyzedTable {
    /// Rows read: Go's new `mysql.stats_meta.count`.
    pub scanned_rows: i64,
    /// Rows the sampler kept.
    pub sampled_rows: i64,
    /// The Bernoulli rate in force, or `1.0` under `WITH n SAMPLES`.
    pub sample_rate: f64,
    /// One per [`AnalyzePlan::columns`] entry, in the same order.
    pub columns: Vec<AnalyzedHistogram>,
    /// One per [`AnalyzePlan::indexes`] entry, in the same order.
    pub indexes: Vec<AnalyzedHistogram>,
}

/// One `ANALYZE TABLE` in progress: the caller pushes rows, then finishes.
///
/// Splitting the scan from the computation is what lets the two tiers share
/// it: one pushes rows decoded from a transaction's snapshot, the other rows
/// decoded from an in-process store, and neither of their read failures has
/// to be a variant of [`AnalyzeError`].
pub struct AnalyzeRun<'a> {
    plan: &'a AnalyzePlan,
    options: AnalyzeOptions,
    collector: RowSampleCollector,
    slots: Vec<HashedSlotValue>,
    encoded_slot: Vec<u8>,
    sample_rate: f64,
    /// Both native callers scan one record-key range in ascending KV-handle
    /// order. Carry that order through the sampler so its heap layout cannot
    /// replace Go's post-merge `Handle.Compare` order.
    next_handle_order: i64,
}

impl<'a> AnalyzeRun<'a> {
    /// Opens the run.
    ///
    /// `realtime_count` is the table's current `mysql.stats_meta.count` --
    /// what Go's `getAdjustedSampleRate` reads -- and `None` means nothing
    /// has ever counted this table, which is Go's read-all-of-it case.
    pub fn start(
        plan: &'a AnalyzePlan,
        options: &AnalyzeOptions,
        realtime_count: Option<i64>,
    ) -> Result<Self, AnalyzeError> {
        let sample_rate = options
            .sample_rate
            .unwrap_or_else(|| get_adjusted_sample_rate(realtime_count, None));
        let policy = SamplePolicy::new_row_sample_collector(options.num_samples, sample_rate)
            .ok_or_else(|| {
                AnalyzeError::Unsupported(
                    "ANALYZE TABLE needs a positive SAMPLES count or a positive SAMPLERATE"
                        .to_owned(),
                )
            })?;
        let slot_count = plan.slot_count();
        Ok(Self {
            plan,
            options: *options,
            collector: RowSampleCollector::new(slot_count, policy),
            slots: Vec::with_capacity(slot_count),
            encoded_slot: Vec::new(),
            sample_rate,
            next_handle_order: 0,
        })
    }

    /// Feeds one scanned row, its values in [`AnalyzePlan::columns`] order.
    /// Rows must arrive in ascending record-key/handle order; both native
    /// production scanners satisfy that contract.
    pub fn push(&mut self, columns: &[Datum]) -> Result<(), AnalyzeError> {
        self.plan
            .prepare_slots(columns, &mut self.slots, &mut self.encoded_slot)?;
        // Go's sample row contains the handle columns and rebuilds a Handle
        // after collectors merge. This engine has one ordered record-range
        // scan rather than region collectors, so the scan position is an
        // exact monotone handle-order key even for an implicit `_tidb_rowid`.
        // It travels as an internal final Datum and is never a stats slot.
        let handle_order = self.next_handle_order;
        self.next_handle_order = self.next_handle_order.wrapping_add(1);
        self.collector.collect_hashed(&self.slots, || {
            let mut sampled = Vec::with_capacity(columns.len() + 1);
            sampled.extend_from_slice(columns);
            sampled.push(Datum::Int(handle_order));
            sampled
        });
        Ok(())
    }

    /// Builds every histogram from the rows pushed so far.
    pub fn finish(self) -> Result<AnalyzedTable, AnalyzeError> {
        let plan = self.plan;
        let (scanned_rows, slot_stats, sampled) =
            self.collector.into_parts(|columns| match columns.last() {
                Some(Datum::Int(order)) => {
                    Ok::<_, AnalyzeError>(tidb_kv::IntHandle::new(*order).into())
                }
                _ => Err(AnalyzeError::Unsupported(
                    "an internal sampled row lost its handle-order key".to_owned(),
                )),
            })?;

        Self::build_collector_parts(
            plan,
            self.options,
            self.sample_rate,
            scanned_rows,
            slot_stats,
            sampled,
            1,
            None,
        )
    }

    /// Builds statistics from merged TiKV region collectors without sampling
    /// their rows again. The schema owner decodes values and reconstructs the
    /// integer or common handle before the collector assigns correlation order.
    pub fn finish_collector(
        self,
        collector: RowSampleCollector,
        concurrency: usize,
        mem_tracker: Option<&std::sync::Arc<tidb_memory::Tracker>>,
        decode_and_build_handle: impl FnMut(&mut Vec<Datum>) -> Result<tidb_kv::Handle, AnalyzeError>,
    ) -> Result<AnalyzedTable, AnalyzeError> {
        let (count, slots, samples) = collector.into_decoded_parts(decode_and_build_handle)?;
        if slots.len() != self.plan.slot_count()
            || samples
                .iter()
                .any(|row| row.columns.len() < self.plan.columns.len())
        {
            return Err(AnalyzeError::Unsupported(
                "ANALYZE collector does not match its schema".to_owned(),
            ));
        }
        Self::build_collector_parts(
            self.plan,
            self.options,
            self.sample_rate,
            count,
            slots,
            samples,
            concurrency,
            mem_tracker,
        )
    }

    fn build_collector_parts(
        plan: &AnalyzePlan,
        options: AnalyzeOptions,
        sample_rate: f64,
        scanned_rows: i64,
        slot_stats: Vec<tidb_stats::row_sample_collector::SlotStats>,
        sampled: Vec<tidb_stats::row_sample_collector::SampledRow>,
        concurrency: usize,
        mem_tracker: Option<&std::sync::Arc<tidb_memory::Tracker>>,
    ) -> Result<AnalyzedTable, AnalyzeError> {
        // Go `buildSamplingStats`' build half: one `samplingBuildTask` per
        // column, then per index, run by `subBuildWorker`s.
        let column_count = plan.columns.len();
        let total = column_count + plan.indexes.len();
        let build = |slice_pos: usize| -> Result<Option<AnalyzedHistogram>, AnalyzeError> {
            let mut memory = CollectorMemory::new(mem_tracker);
            let built = if slice_pos < column_count {
                Self::build_column(
                    plan,
                    options,
                    scanned_rows,
                    &slot_stats,
                    &sampled,
                    slice_pos,
                    &mut memory,
                )
            } else {
                Self::build_index(
                    plan,
                    options,
                    scanned_rows,
                    &slot_stats,
                    &sampled,
                    slice_pos - column_count,
                    &mut memory,
                )
                .map(Some)
            };
            // Go `releaseCollectorMemory`, after the build or its error.
            memory.release_collector();
            built
        };
        let built = (0..total)
            .map(|_| std::sync::Mutex::new(None))
            .collect::<Vec<_>>();
        let (task_tx, task_rx) = crossbeam_channel::bounded::<usize>(total.max(1));
        for slice_pos in 0..total {
            let _ = task_tx.send(slice_pos);
        }
        drop(task_tx);
        let failure = std::sync::Mutex::new(None);
        std::thread::scope(|scope| {
            for _ in 0..concurrency.clamp(1, total.max(1)) {
                let (task_rx, built, failure, build) = (task_rx.clone(), &built, &failure, &build);
                scope.spawn(tidb_cpuprofile::labels::inherit(move || {
                    // Go `subBuildWorker`.
                    let outcome = panic_recovery::recover_analyze_panic(|| {
                        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockAnalyzeSamplingBuildWorkerPanic")
                            .is_some()
                        {
                            panic!("failpoint triggered");
                        }
                        for slice_pos in task_rx.iter() {
                            match build(slice_pos) {
                                Ok(histogram) => *built[slice_pos].lock().expect("built slot") = histogram,
                                Err(error) => {
                                    failure.lock().expect("build failure").replace(error);
                                }
                            }
                        }
                    });
                    if let Err(panic) = outcome {
                        failure
                            .lock()
                            .expect("build failure")
                            .replace(AnalyzeError::Unsupported(panic.rendered_message().to_owned()));
                    }
                }));
            }
        });
        if let Some(error) = failure.into_inner().expect("build failure") {
            return Err(error);
        }
        let mut built = built
            .into_iter()
            .map(|slot| slot.into_inner().expect("built slot"));
        let columns = built.by_ref().take(column_count).flatten().collect();
        let indexes = built.flatten().collect();
        Ok(AnalyzedTable {
            scanned_rows,
            sampled_rows: sampled.len() as i64,
            sample_rate,
            columns,
            indexes,
        })
    }

    /// One column's `samplingBuildTask`; a virtual column has no histogram.
    fn build_column(
        plan: &AnalyzePlan,
        options: AnalyzeOptions,
        scanned_rows: i64,
        slot_stats: &[tidb_stats::row_sample_collector::SlotStats],
        sampled: &[tidb_stats::row_sample_collector::SampledRow],
        position: usize,
        memory: &mut CollectorMemory<'_>,
    ) -> Result<Option<AnalyzedHistogram>, AnalyzeError> {
        let column = &plan.columns[position];
        if plan.virtual_columns.contains(&column.id) {
            return Ok(None);
        }
        // Go: "consume mandatory memory at the beginning, including empty
        // SampleItems of all sample rows"; 8 is the slice's pointer.
        memory.consume_collector(sampled.len() as i64 * (8 + EMPTY_SAMPLE_ITEM_SIZE));
        let slot = &slot_stats[position];
        let mut collected = SampleCollector {
            samples: Vec::new(),
            null_count: slot.null_count,
            // Go's per-column count is `Count - NullCount`: a histogram and a
            // TopN describe values, and NULLs travel beside them.
            count: scanned_rows - slot.null_count,
            ndv: slot.ndv,
            unique: plan.unique_covered[position],
            total_size: slot.total_size,
        };
        for row in sampled {
            let sampled_value = &row.columns[position];
            if sampled_value.is_null() {
                continue;
            }
            // Go's length gate: a value this long is not one that occurs many
            // times, and storing it would put half a `LONGTEXT` in
            // `mysql.stats_buckets`.
            if value_length(sampled_value) > MAX_SAMPLE_VALUE_LENGTH {
                continue;
            }
            let value = column.stored_value(sampled_value);
            // Go: a collation key is new bytes (`collator.Key`), charged as
            // its capacity.
            if let Cow::Owned(Datum::Bytes(key)) = &value {
                memory.consume_buffered(key.capacity() as i64);
            }
            let value = value.into_owned();
            collected.samples.push(SampleItem {
                encoded: encode_key_of(&value, &plan.time_zone)?,
                value,
                ordinal: row.ordinal,
            });
        }
        let mut built_with = options.build_options();
        // A column a single-column unique index covers has no repeated value
        // to put in a TopN, so Go asks for none rather than storing a list of
        // ones.
        if plan.unique_covered[position] {
            built_with.num_topn = 0;
        }
        memory.flush_buffered();
        let built = build_hist_and_topn(column.id, &collected, built_with, true);
        memory.consume_final(&built.histogram, built.topn.as_ref());
        Ok(Some(AnalyzedHistogram {
            id: column.id,
            stats_ver: STATS_VERSION_2,
            histogram: built.histogram,
            topn: built.topn,
            fm_sketch: slot.fm_sketch.clone(),
        }))
    }

    /// One index's `samplingBuildTask`.
    fn build_index(
        plan: &AnalyzePlan,
        options: AnalyzeOptions,
        scanned_rows: i64,
        slot_stats: &[tidb_stats::row_sample_collector::SlotStats],
        sampled: &[tidb_stats::row_sample_collector::SampledRow],
        position: usize,
        memory: &mut CollectorMemory<'_>,
    ) -> Result<AnalyzedHistogram, AnalyzeError> {
        let index = &plan.indexes[position];
        // Go: "8 is size of reference, 8 is the size of
        // `b := make([]byte, 0, 8)`".
        memory.consume_collector(sampled.len() as i64 * (8 + EMPTY_SAMPLE_ITEM_SIZE + 8));
        let slot = &slot_stats[plan.index_slot(position)];
        let mut collected = SampleCollector {
            samples: Vec::new(),
            null_count: slot.null_count,
            count: scanned_rows - slot.null_count,
            ndv: slot.ndv,
            unique: index.single_column_unique,
            total_size: slot.total_size,
        };
        for row in sampled {
            let Some(encoded) = plan.index_sample(index, &row.columns)? else {
                continue;
            };
            // Go: "We already accounted 8 bytes before the loop started".
            if encoded.capacity() > 8 {
                memory.consume_buffered(encoded.capacity() as i64 - 8);
            }
            collected.samples.push(SampleItem {
                value: Datum::Bytes(encoded.clone()),
                encoded,
                // Go leaves an index sample's ordinal at zero: correlation is
                // a column-only statistic, and the builder does not read the
                // ordinal when `isColumn` is false.
                ordinal: 0,
            });
        }
        let mut built_with = options.build_options();
        if index.single_column_unique {
            built_with.num_topn = 0;
        }
        memory.flush_buffered();
        let built = build_hist_and_topn(index.id, &collected, built_with, false);
        memory.consume_final(&built.histogram, built.topn.as_ref());
        Ok(AnalyzedHistogram {
            id: index.id,
            stats_ver: STATS_VERSION_2,
            histogram: built.histogram,
            topn: built.topn,
            fm_sketch: slot.fm_sketch.clone(),
        })
    }
}

/// Go `subBuildWorker`'s accounting of one build task on the columns
/// executor's tracker: the collector's mandatory and buffered bytes
/// (`collector.MemSize`), released after the build, and the built
/// histogram's and TopN's bytes, kept.
struct CollectorMemory<'a> {
    tracker: Option<&'a std::sync::Arc<tidb_memory::Tracker>>,
    /// Go `collector.MemSize`.
    collector_mem_size: i64,
    /// Go `curBufferedMemSize`: charges not yet sent to the tracker.
    cur_buffered: i64,
    /// Go `totalBuffered`: bytes that become part of `collector.MemSize`.
    total_buffered: i64,
}

impl<'a> CollectorMemory<'a> {
    fn new(tracker: Option<&'a std::sync::Arc<tidb_memory::Tracker>>) -> Self {
        Self {
            tracker,
            collector_mem_size: 0,
            cur_buffered: 0,
            total_buffered: 0,
        }
    }

    fn consume_collector(&mut self, bytes: i64) {
        self.collector_mem_size = bytes;
        if let Some(tracker) = self.tracker {
            let _ = tracker.consume(bytes);
        }
    }

    /// Go `consumeBuffered`.
    fn consume_buffered(&mut self, bytes: i64) {
        self.total_buffered += bytes;
        if let Some(tracker) = self.tracker {
            let _ = tracker.buffered_consume(&mut self.cur_buffered, bytes);
        }
    }

    /// Go `flushBuffered(&collectorMemSize)`.
    fn flush_buffered(&mut self) {
        if self.cur_buffered != 0 {
            if let Some(tracker) = self.tracker {
                let _ = tracker.consume(self.cur_buffered);
            }
            self.cur_buffered = 0;
        }
        self.collector_mem_size += self.total_buffered;
        self.total_buffered = 0;
    }

    /// Go `finalMemSize := hist.MemoryUsage() + topn.MemoryUsage()`.
    fn consume_final(&self, histogram: &Histogram, topn: Option<&TopN>) {
        if let Some(tracker) = self.tracker {
            let final_mem_size =
                histogram.memory_usage() + topn.map_or(0, |topn| topn.memory_usage() as i64);
            let _ = tracker.consume(final_mem_size);
        }
    }

    /// Go `releaseCollectorMemory`.
    fn release_collector(&mut self) {
        let Some(tracker) = self.tracker else {
            return;
        };
        let collector_mem_size = self.collector_mem_size;
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/executor/analyzeSamplingBuildBeforeReleaseCollectorMemory",
            &mut (collector_mem_size, tracker.bytes_consumed()),
        );
        debug_assert!(
            collector_mem_size >= 0,
            "collector memory size should be non-negative"
        );
        tracker.release(collector_mem_size);
        self.collector_mem_size = 0;
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/executor/analyzeSamplingBuildAfterReleaseCollectorMemory",
            &mut (collector_mem_size, tracker.bytes_consumed()),
        );
    }
}

/// Go's `len(datum.GetBytes())` length gate, which only ever fires for the
/// byte-valued domains.
pub(crate) fn value_length(value: &Datum) -> usize {
    match value {
        Datum::Bytes(bytes) => bytes.len(),
        Datum::String(string) => string.bytes().len(),
        _ => 0,
    }
}

fn encode_key_of(
    value: &Datum,
    time_zone: &tidb_datatype::SessionTimeZone,
) -> Result<Vec<u8>, AnalyzeError> {
    tidb_codec::encode_key_in_timezone(time_zone, std::slice::from_ref(value))
        .map_err(|error| AnalyzeError::Encode(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn execution_errors_retain_column_and_storage_identity() {
        let original = crate::MysqlError::from_terror(
            &tidb_datatype::types_errors::ERR_TRUNCATED_WRONG_VAL
                .gen_with_stack("Truncated incorrect date value: '0000-00-00'"),
        )
        .from_evaluation();
        for error in [
            tidb_table::tables::KvTableError::Mysql(original.clone()),
            tidb_table::tables::KvTableError::Storage(tidb_kv::storage::StorageError::Sql(
                original.clone(),
            )),
        ] {
            let error = AnalyzeError::from(error);
            assert_eq!(error.to_string(), original.message);
            let delivered = crate::DriverError::from(error).to_mysql_error();
            assert_eq!(delivered, original);
            assert!(delivered.is_from_evaluation());
        }
        for error in [
            AnalyzeError::Unsupported("unsupported table shape".to_owned()),
            AnalyzeError::Encode("invalid key".to_owned()),
        ] {
            let message = error.to_string();
            let delivered = crate::DriverError::from(error).to_mysql_error();
            assert_eq!((delivered.code, delivered.state), (1105, *b"HY000"));
            assert_eq!(delivered.message, message);
        }
    }

    fn one_int_column_plan() -> AnalyzePlan {
        AnalyzePlan::new(
            vec![AnalyzedColumn {
                id: 1,
                name: "a".to_owned(),
                field_type: FieldType::new(FieldTypeCode::LongLong),
                absent_value: Datum::Null,
                collation: None,
            }],
            Vec::new(),
            "t",
        )
        .unwrap()
    }

    #[test]
    fn analyze_sizes_use_original_bytes_before_collation() {
        let values = [
            Datum::new_string_datum("A        "),
            Datum::Bytes(vec![0xff; 128]),
            Datum::Json(tidb_datatype::BinaryJSON::parse(r#"{"key":[1,2]}"#).unwrap()),
            Datum::VectorFloat32(tidb_datatype::VectorFloat32::must_create(vec![1.0, -2.0])),
        ];
        let columns = [
            FieldTypeCode::VarString,
            FieldTypeCode::Blob,
            FieldTypeCode::Json,
            FieldTypeCode::VectorFloat32,
        ]
        .into_iter()
        .enumerate()
        .map(|(position, code)| AnalyzedColumn {
            id: position as i64 + 1,
            name: format!("c{position}"),
            field_type: FieldType::new(code),
            absent_value: Datum::Null,
            collation: (position == 0).then_some(Collation::Utf8Mb4GeneralCi),
        })
        .collect();
        let plan = AnalyzePlan::new(columns, Vec::new(), "t").unwrap();
        let mut slots = Vec::new();
        let mut encoded = Vec::new();
        plan.prepare_slots(&values, &mut slots, &mut encoded)
            .unwrap();

        for (position, (slot, value)) in slots.iter().zip(&values).enumerate() {
            let original = encode_value(std::slice::from_ref(value)).unwrap();
            assert_eq!(slot.size, original.len() as i64 - 1);
            let keyed = plan.columns[position].stored_value(value);
            let keyed_bytes = encode_value(std::slice::from_ref(keyed.as_ref())).unwrap();
            assert_eq!(slot.hash, tidb_stats::hash_bytes(&keyed_bytes).h1);
            if position == 0 {
                assert_ne!(slot.size, keyed_bytes.len() as i64 - 1);
            }
        }
    }

    #[test]
    fn analyze_failed_row_does_not_commit_any_slots() {
        let mut columns = one_int_column_plan().columns;
        let mut second = columns[0].clone();
        second.id = 2;
        columns.push(second);
        let plan = AnalyzePlan::new(columns, Vec::new(), "t").unwrap();
        let mut run = AnalyzeRun::start(
            &plan,
            &AnalyzeOptions {
                sample_rate: Some(1.0),
                requested_ndv_rate: -1.0,
                ndv_rate: None,
                ..AnalyzeOptions::default()
            },
            None,
        )
        .unwrap();

        let rejected = [Datum::Int(50), Datum::Raw(vec![0xff])];
        assert!(matches!(run.push(&rejected), Err(AnalyzeError::Encode(_))));
        assert_eq!(run.next_handle_order, 0);

        let accepted = [Datum::Null, Datum::Int(30)];
        run.push(&accepted).unwrap();
        let result = run.finish().unwrap();
        assert_eq!((result.scanned_rows, result.sampled_rows), (1, 1));
        assert_eq!(result.columns[0].histogram.null_count, 1);
        assert_eq!(result.columns[0].fm_sketch.as_ref().unwrap().ndv(), 0);
        assert_eq!(result.columns[1].fm_sketch.as_ref().unwrap().ndv(), 1);
    }

    #[test]
    fn stats_ndv_batch_unique_columns_and_indexes_use_non_null_count() {
        for unique in [false, true] {
            let mut plan = one_int_column_plan();
            plan.indexes.push(AnalyzedIndex {
                id: 2,
                column_positions: vec![0],
                prefix_lengths: vec![-1],
                single_column_unique: unique,
            });
            plan.unique_covered[0] = unique;
            for null_count in [0, 2, 5] {
                let slots = vec![
                    tidb_stats::row_sample_collector::SlotStats {
                        null_count,
                        total_size: 40,
                        ndv: 1,
                        fm_sketch: None,
                    };
                    2
                ];
                let built = AnalyzeRun::build_collector_parts(
                    &plan,
                    AnalyzeOptions::default(),
                    0.1,
                    5,
                    slots,
                    Vec::new(),
                    1,
                    None,
                )
                .unwrap();
                let expected = if unique {
                    5 - null_count
                } else {
                    1.min(5 - null_count)
                };
                assert_eq!(built.columns[0].histogram.ndv, expected);
                assert_eq!(built.indexes[0].histogram.ndv, expected);
                assert_eq!(built.columns[0].histogram.null_count, null_count);
                assert!(built.columns[0].topn.is_none());
                assert!(built.indexes[0].topn.is_none());
            }
        }
    }

    #[test]
    fn merged_region_collector_builds_statistics_without_resampling() {
        let plan = one_int_column_plan();
        let full_options = AnalyzeOptions {
            sample_rate: Some(1.0),
            requested_ndv_rate: -1.0,
            ndv_rate: None,
            ..AnalyzeOptions::default()
        };
        let mut region = AnalyzeRun::start(&plan, &full_options, None).unwrap();
        for value in 0..100 {
            region.push(&[Datum::Int(value)]).unwrap();
        }
        let mut proto = region.collector.to_proto();
        proto.samples = (0..10)
            .map(|value| tidb_stats::row_sample_collector::RowSampleProto {
                row: vec![
                    encode_value(&[Datum::Int(value)]).unwrap(),
                    encode_value(&[Datum::Int(value)]).unwrap(),
                ],
                weight: 0,
            })
            .collect();
        let collector = RowSampleCollector::from_proto(
            &proto,
            SamplePolicy::Bernoulli { sample_rate: 0.1 },
            &tidb_memory::Tracker::new(tidb_memory::LABEL_FOR_ANALYZE_MEMORY, -1),
        );
        let options = AnalyzeOptions {
            sample_rate: Some(0.1),
            requested_ndv_rate: -1.0,
            ndv_rate: None,
            ..full_options
        };
        let run = AnalyzeRun::start(&plan, &options, Some(100)).unwrap();
        let built = run
            .finish_collector(collector, 2, None, |row| {
                for datum in row.iter_mut() {
                    let Datum::Bytes(bytes) = datum else {
                        panic!("expected encoded sample")
                    };
                    *datum = tidb_codec::decode_value(bytes)
                        .unwrap()
                        .1
                        .decode_datum()
                        .unwrap();
                }
                let Datum::Int(handle) = row[1] else {
                    panic!("expected handle")
                };
                Ok(tidb_kv::IntHandle::new(handle).into())
            })
            .unwrap();
        assert_eq!(built.scanned_rows, 100);
        assert_eq!(built.sampled_rows, 10);
        assert_eq!(built.columns[0].histogram.ndv, 100);
    }

    #[test]
    fn stats_builder_options_preserve_the_signed_go_integer_domain() {
        let options = AnalyzeOptions {
            num_buckets: -1,
            num_topn: -2,
            ..AnalyzeOptions::default()
        };
        let built = options.build_options();
        assert_eq!(built.num_buckets, -1);
        assert_eq!(built.num_topn, -2);
    }

    #[test]
    fn reservoir_heap_order_does_not_replace_physical_handle_order() {
        let plan = one_int_column_plan();
        let options = AnalyzeOptions {
            num_buckets: 3,
            num_topn: 0,
            num_samples: 3,
            ..AnalyzeOptions::default()
        };
        let mut run = AnalyzeRun::start(&plan, &options, None).unwrap();
        // Both production row sources call `push` in record-key/handle order.
        // The value order is intentionally different, making correlation pin
        // the sample ordinals rather than merely the chosen row set.
        run.push(&[Datum::Int(3)]).unwrap();
        run.push(&[Datum::Int(1)]).unwrap();
        run.push(&[Datum::Int(2)]).unwrap();
        let analyzed = run.finish().unwrap();
        assert_eq!(analyzed.sampled_rows, 3);
        assert_eq!(analyzed.columns[0].histogram.correlation, -0.5);
    }
}

/// go `getAdjustedSampleRate`'s reason strings, branch for branch
/// (`pkg/executor/builder.go:3270`).
pub fn sample_rate_reason(
    realtime_count: Option<i64>,
    approximate_count: Option<f64>,
    rate: f64,
) -> String {
    let realtime = realtime_count.unwrap_or(0);
    if realtime_count.is_none() && approximate_count.is_none() {
        return format!(
            "TiDB cannot get the row count of the table, use the default-rate={}",
            0.001
        );
    }
    if realtime == 0 && approximate_count.is_none() {
        return "TiDB assumes that the table is empty and cannot get row count from PD, \
                use sample-rate=1"
            .to_owned();
    }
    if let Some(approximate) = approximate_count {
        if (realtime as f64) * 5.0 < approximate {
            return format!(
                "Row count in stats_meta is much smaller compared with the row count got by PD, \
                 use min(1, 150000/{approximate}) as the sample-rate={rate}"
            );
        }
    }
    if realtime == 0 {
        return "TiDB assumes that the table is empty, use sample-rate=1".to_owned();
    }
    format!("use min(1, 110000/{realtime}) as the sample-rate={rate}")
}
