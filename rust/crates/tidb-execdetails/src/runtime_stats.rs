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

//! Go `pkg/util/execdetails` runtime statistics and utility surface,
//! covering `runtime_stats.go` and
//! `util.go`: the `Tp*` runtime-stats kind constants, the [`RuntimeStats`]
//! interface, `basicCopRuntimeStats`/[`CopRuntimeStats`]/
//! [`StmtCopRuntimeStats`]/[`BasicRuntimeStats`]/[`RootRuntimeStats`]/
//! [`RuntimeStatsColl`]/
//! [`ConcurrencyInfo`]/[`RuntimeStatsWithConcurrencyInfo`]/
//! [`RuntimeStatsWithCommit`] with their byte-exact
//! `String()` renderings, `getPlanIDFromExecutionSummary`, and `util.go`'s
//! `canGetFloat64`/[`Int64`]/[`Duration`]/[`DurationWithAddr`]/
//! [`Percentile`]/[`format_duration`] (`FormatDuration`) surface.
//!
//! TiFlash runtime-statistics entry points consume the generated `tipb`
//! `ExecutorExecutionSummary` message directly.
//! - client-go `util.ScanDetail` and `util.TimeDetail` reuse the complete
//!   shared [`crate::exec_details::ScanDetail`] and
//!   [`crate::exec_details::TimeDetail`] representations.
//! - client-go `*util.CommitDetails`/`*util.LockKeysDetails` reuse
//!   [`crate::exec_details::CommitDetails`]/[`crate::exec_details::LockKeysDetails`];
//!   their native client `Merge` methods own detail accumulation.
//! - `kv.StoreType` → [`StoreType`] with the `Name()` spellings from
//!   `pkg/kv/kv.go`.
//!
//! The TiFlash arms — `basicCopRuntimeStats.tiflashStats` with the TiFlash
//! sub-blocks of `basicCopRuntimeStats.String`/`Clone`/`Merge`/
//! `mergeExecSummary` and `CopRuntimeStats.String`'s
//! `printTiFlashSpecificInfo`, plus [`StmtCopRuntimeStats`] and
//! `RuntimeStatsColl.stmtCopStats`/`GetStmtCopRuntimeStats` — are wired
//! against the [`crate::tiflash_stats`] types. Their Go tests
//! (`TestCopRuntimeStatsForTiFlash`, `TestVectorSearchStats`,
//! `TestColumnarScanContextStats`) live in [`crate::tiflash_stats`]'s test
//! module and drive these production types.
//!
//! The detached execution-context wrapper is retired; Go `RURuntimeStats`
//! is [`RuRuntimeStats`]. Percentile aggregation uses
//! the algorithm and defaults of the pinned `github.com/influxdata/tdigest`
//! dependency. Shared runtime-statistics
//! state retains Go's mutex/atomic synchronization.

use tidb_kv::store_type::StoreType;
use std::any::Any;
use std::collections::HashMap;

/// A statement's per-plan-ID records, read on every cop response: foldhash.
type PlanMap<V> = HashMap<i64, V, foldhash::fast::RandomState>;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicI32, AtomicI64, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::{Mutex, MutexGuard};
use std::time::Duration as StdDuration;

use tidb_proto::tipb::executor_execution_summary::DetailInfo as ExecutionSummaryDetailInfo;
use tidb_proto::ExecutorExecutionSummary;
use tidb_model::go_duration::append_explain_duration;

use crate::exec_details::{
    format_go_duration, format_seconds_3, CommitDetails, LockKeysDetails, ScanDetail, TimeDetail,
};
use crate::tiflash_stats::{TiFlashNetworkTrafficSummary, TiflashStats};

// Go `RuntimeStats`, its kind constants, `FormatDuration` and the
// concurrency-info stats live with the executors that register them.
pub use crate::{
    format_duration, ConcurrencyInfo, RuntimeStats, RuntimeStatsWithConcurrencyInfo,
    TP_BASIC_COP_RUN_TIME_STATS, TP_BASIC_RUNTIME_STATS, TP_FK_CASCADE_RUNTIME_STATS,
    TP_FK_CHECK_RUNTIME_STATS, TP_HASH_AGG_RUNTIME_STAT, TP_HASH_JOIN_RUNTIME_STATS,
    TP_HASH_JOIN_RUNTIME_STATS_V2, TP_INDEX_LOOK_UP_JOIN_RUNTIME_STATS,
    TP_INDEX_LOOK_UP_RUN_TIME_STATS, TP_INDEX_MERGE_RUN_TIME_STATS, TP_INSERT_RUNTIME_STAT,
    TP_JOIN_RUNTIME_STATS, TP_RUNTIME_STATS_WITH_COMMIT,
    TP_RUNTIME_STATS_WITH_CONCURRENCY_INFO, TP_RUNTIME_STATS_WITH_SNAPSHOT, TP_RU_RUNTIME_STATS,
    TP_SELECT_RESULT_RUNTIME_STATS, TP_SLOW_QUERY_RUNTIME_STAT, TP_SNAPSHOT_RUNTIME_STATS,
    TP_UPDATE_RUNTIME_STATS,
};


/// Go `execdetails.MaxDetailsNumsForOneQuery` (`execdetails.go`): the max
/// number of details kept exactly before [`Percentile`] switches to the
/// digest.
pub const MAX_DETAILS_NUMS_FOR_ONE_QUERY: usize = 1000;

/// Go `util.go`'s `canGetFloat64`: a value that can be read as `float64`.
pub trait CanGetFloat64 {
    /// Go `GetFloat64`.
    fn get_float64(&self) -> f64;
}

/// Go `execdetails.Int64`: an `int64` wrapper implementing
/// [`CanGetFloat64`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Int64(pub i64);

impl CanGetFloat64 for Int64 {
    #[expect(clippy::cast_precision_loss, reason = "Go float64(int64) conversion")]
    fn get_float64(&self) -> f64 {
        self.0 as f64
    }
}

/// Go `execdetails.Duration`: a `time.Duration` (nanoseconds as `int64`)
/// wrapper implementing [`CanGetFloat64`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Duration(pub i64);

impl CanGetFloat64 for Duration {
    #[expect(
        clippy::cast_precision_loss,
        reason = "Go float64(time.Duration) conversion"
    )]
    fn get_float64(&self) -> f64 {
        self.0 as f64
    }
}

/// Go `execdetails.DurationWithAddr`: a duration paired with the store
/// address it was observed at.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DurationWithAddr {
    /// Go `DurationWithAddr.D` (nanoseconds as `int64`).
    pub d: i64,
    /// Go `DurationWithAddr.Addr`.
    pub addr: String,
}

impl CanGetFloat64 for DurationWithAddr {
    #[expect(
        clippy::cast_precision_loss,
        reason = "Go float64(time.Duration) conversion"
    )]
    fn get_float64(&self) -> f64 {
        self.d as f64
    }
}

/// One weighted centroid of pinned `github.com/influxdata/tdigest v0.0.1`.
#[derive(Clone, Copy, Debug)]
struct Centroid {
    mean: f64,
    weight: f64,
}

impl Centroid {
    fn add(&mut self, other: Self) {
        if self.weight != 0.0 {
            self.weight += other.weight;
            self.mean += other.weight * (other.mean - self.mean) / self.weight;
        } else {
            *self = other;
        }
    }
}

/// Exact transcreation of the subset of pinned
/// `github.com/influxdata/tdigest v0.0.1` used by `Percentile`.
#[derive(Clone, Debug)]
struct TDigest {
    compression: f64,
    max_processed: usize,
    max_unprocessed: usize,
    processed: Vec<Centroid>,
    unprocessed: Vec<Centroid>,
    cumulative: Vec<f64>,
    processed_weight: f64,
    unprocessed_weight: f64,
    min: f64,
    max: f64,
}

impl Default for TDigest {
    fn default() -> Self {
        let compression = 1000.0;
        Self {
            compression,
            max_processed: (2.0_f64 * compression.ceil()) as usize,
            max_unprocessed: (8.0_f64 * compression.ceil()) as usize,
            processed: Vec::with_capacity((2.0_f64 * compression.ceil()) as usize),
            unprocessed: Vec::with_capacity((8.0_f64 * compression.ceil()) as usize + 1),
            cumulative: Vec::new(),
            processed_weight: 0.0,
            unprocessed_weight: 0.0,
            min: f64::MAX,
            max: -f64::MAX,
        }
    }
}

impl TDigest {
    fn add(&mut self, mean: f64, weight: f64) {
        if mean.is_nan() {
            return;
        }
        self.add_centroid(Centroid { mean, weight });
    }

    fn add_centroid(&mut self, centroid: Centroid) {
        self.unprocessed.push(centroid);
        self.unprocessed_weight += centroid.weight;
        if self.processed.len() > self.max_processed
            || self.unprocessed.len() > self.max_unprocessed
        {
            self.process();
        }
    }

    fn process(&mut self) {
        if self.unprocessed.is_empty() && self.processed.len() <= self.max_processed {
            return;
        }
        self.unprocessed.append(&mut self.processed);
        self.unprocessed
            .sort_by(|left, right| left.mean.total_cmp(&right.mean));

        self.processed.push(self.unprocessed[0]);
        self.processed_weight += self.unprocessed_weight;
        self.unprocessed_weight = 0.0;
        let mut so_far = self.unprocessed[0].weight;
        let mut limit = self.processed_weight * self.integrated_q(1.0);
        for centroid in self.unprocessed.iter().copied().skip(1) {
            let projected = so_far + centroid.weight;
            if projected <= limit {
                so_far = projected;
                self.processed
                    .last_mut()
                    .expect("processed contains the first centroid")
                    .add(centroid);
            } else {
                let k1 = self.integrated_location(so_far / self.processed_weight);
                limit = self.processed_weight * self.integrated_q(k1 + 1.0);
                so_far += centroid.weight;
                self.processed.push(centroid);
            }
        }
        self.min = self.min.min(self.processed[0].mean);
        self.max = self
            .max
            .max(self.processed.last().expect("processed is non-empty").mean);
        self.update_cumulative();
        self.unprocessed.clear();
    }

    fn update_cumulative(&mut self) {
        self.cumulative.resize(self.processed.len() + 1, 0.0);
        let mut previous = 0.0;
        for (index, centroid) in self.processed.iter().enumerate() {
            self.cumulative[index] = previous + centroid.weight / 2.0;
            previous += centroid.weight;
        }
        self.cumulative[self.processed.len()] = previous;
    }

    fn add_centroid_list(&mut self, centroids: &[Centroid]) {
        for centroid in centroids {
            self.add_centroid(*centroid);
        }
    }

    fn quantile(&mut self, q: f64) -> f64 {
        self.process();
        if !(0.0..=1.0).contains(&q) || self.processed.is_empty() {
            return f64::NAN;
        }
        if self.processed.len() == 1 {
            return self.processed[0].mean;
        }
        let index = q * self.processed_weight;
        if index <= self.processed[0].weight / 2.0 {
            return self.min
                + 2.0 * index / self.processed[0].weight * (self.processed[0].mean - self.min);
        }
        let lower = self.cumulative.partition_point(|value| *value < index);
        if lower + 1 != self.cumulative.len() {
            let z1 = index - self.cumulative[lower - 1];
            let z2 = self.cumulative[lower] - index;
            return weighted_average(
                self.processed[lower - 1].mean,
                z2,
                self.processed[lower].mean,
                z1,
            );
        }
        let z1 = index - self.processed_weight - self.processed[lower - 1].weight / 2.0;
        let z2 = self.processed[lower - 1].weight / 2.0 - z1;
        weighted_average(
            self.processed.last().expect("processed is non-empty").mean,
            z1,
            self.max,
            z2,
        )
    }

    fn integrated_q(&self, k: f64) -> f64 {
        ((k.min(self.compression) * std::f64::consts::PI / self.compression
            - std::f64::consts::PI / 2.0)
            .sin()
            + 1.0)
            / 2.0
    }

    fn integrated_location(&self, q: f64) -> f64 {
        self.compression * ((2.0 * q - 1.0).asin() + std::f64::consts::PI / 2.0)
            / std::f64::consts::PI
    }
}

fn weighted_average(x1: f64, w1: f64, x2: f64, w2: f64) -> f64 {
    if x1 <= x2 {
        weighted_average_sorted(x1, w1, x2, w2)
    } else {
        weighted_average_sorted(x2, w2, x1, w1)
    }
}

fn weighted_average_sorted(x1: f64, w1: f64, x2: f64, w2: f64) -> f64 {
    let value = (x1 * w1 + x2 * w2) / (w1 + w2);
    x1.max(value.min(x2))
}

#[derive(Clone, Debug)]
struct PercentileSamples<T> {
    values: Vec<T>,
    is_sorted: bool,
    dt: Option<TDigest>,
}

impl<T: CanGetFloat64> PercentileSamples<T> {
    fn push(&mut self, value: T) {
        if self.values.capacity() == 0 {
            // A scan's tasks usually number more than the 4 a vector starts at.
            self.values.reserve(16);
        }
        self.values.push(value);
    }

    #[expect(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "Go int(float64(len(p.values)) * f) index arithmetic"
    )]
    fn get_percentile(&mut self, f: f64) -> f64 {
        match &mut self.dt {
            None => {
                if !self.is_sorted {
                    self.is_sorted = true;
                    self.values
                        .sort_by(|i, j| i.get_float64().total_cmp(&j.get_float64()));
                }
                self.values[(self.values.len() as f64 * f) as usize].get_float64()
            }
            Some(dt) => dt.quantile(f),
        }
    }
}

/// Go `execdetails.Percentile`: percentile calculation over a series of
/// values, exact up to [`MAX_DETAILS_NUMS_FOR_ONE_QUERY`] values and
/// digest-backed beyond.
#[derive(Debug)]
pub struct Percentile<T> {
    // Rendering and merging through shared references can prepare these
    // samples. Recording has exclusive access and does not take the mutex.
    samples: Mutex<PercentileSamples<T>>,
    size: usize,
    min_val: T,
    max_val: T,
    sum_val: f64,
}

impl<T> Percentile<T> {
    fn lock_samples(&self) -> MutexGuard<'_, PercentileSamples<T>> {
        self.samples.lock().expect("Percentile samples mutex poisoned")
    }
}

impl<T: Clone> Clone for Percentile<T> {
    fn clone(&self) -> Self {
        Self {
            samples: Mutex::new(self.lock_samples().clone()),
            size: self.size,
            min_val: self.min_val.clone(),
            max_val: self.max_val.clone(),
            sum_val: self.sum_val,
        }
    }
}

impl<T: Default> Default for Percentile<T> {
    fn default() -> Self {
        Percentile {
            samples: Mutex::new(PercentileSamples {
                values: Vec::new(),
                is_sorted: false,
                dt: None,
            }),
            size: 0,
            min_val: T::default(),
            max_val: T::default(),
            sum_val: 0.0,
        }
    }
}

impl<T: CanGetFloat64 + Clone + Default> Percentile<T> {
    /// Go `Percentile.Add`: adds a value to calculate the percentile.
    pub fn add(&mut self, value: T) {
        let samples = self.samples.get_mut().expect("Percentile samples mutex poisoned");
        samples.is_sorted = false;
        self.sum_val += value.get_float64();
        self.size += 1;
        if samples.dt.is_none() && samples.values.is_empty() {
            self.min_val = value.clone();
            self.max_val = value.clone();
        } else {
            if value.get_float64() < self.min_val.get_float64() {
                self.min_val = value.clone();
            }
            if value.get_float64() > self.max_val.get_float64() {
                self.max_val = value.clone();
            }
        }
        match &mut samples.dt {
            None => {
                samples.push(value);
                if samples.values.len() >= MAX_DETAILS_NUMS_FOR_ONE_QUERY {
                    let mut dt = TDigest::default();
                    for v in &samples.values {
                        dt.add(v.get_float64(), 1.0);
                    }
                    samples.values = Vec::new();
                    samples.dt = Some(dt);
                }
            }
            Some(dt) => dt.add(value.get_float64(), 1.0),
        }
    }

    /// Go `Percentile.GetPercentile`: the percentile `f` of the values.
    pub fn get_percentile(&mut self, f: f64) -> f64 {
        self.samples
            .get_mut()
            .expect("Percentile samples mutex poisoned")
            .get_percentile(f)
    }

    /// Go `Percentile.GetMax`: the max value.
    #[must_use]
    pub fn get_max(&self) -> T {
        self.max_val.clone()
    }

    /// Go `Percentile.GetMin`: the min value.
    #[must_use]
    pub fn get_min(&self) -> T {
        self.min_val.clone()
    }

    /// Go `Percentile.MergePercentile`: merges two `Percentile`s. As in Go,
    /// the digest-to-digest branch leaves `minVal`/`maxVal` untouched.
    pub fn merge_percentile(&mut self, p2: &Percentile<T>) {
        let samples = self.samples.get_mut().expect("Percentile samples mutex poisoned");
        samples.is_sorted = false;
        let mut other = p2.lock_samples();
        let Some(other_dt) = &mut other.dt else {
            let had_values = self.size > 0;
            let prev_min = self.min_val.get_float64();
            let prev_max = self.max_val.get_float64();
            for v in &other.values {
                self.add(v.clone());
            }
            if p2.size > 0 {
                if !had_values || p2.min_val.get_float64() < prev_min {
                    self.min_val = p2.min_val.clone();
                }
                if !had_values || p2.max_val.get_float64() > prev_max {
                    self.max_val = p2.max_val.clone();
                }
            }
            return;
        };
        self.sum_val += p2.sum_val;
        self.size += p2.size;
        if samples.dt.is_none() {
            let mut dt = TDigest::default();
            for v in &samples.values {
                dt.add(v.get_float64(), 1.0);
            }
            samples.values = Vec::new();
            samples.dt = Some(dt);
        }
        if let Some(dt) = &mut samples.dt {
            other_dt.process();
            dt.add_centroid_list(&other_dt.processed);
        }
    }

    /// Go `Percentile.Size`: the number of values.
    #[must_use]
    pub fn size(&self) -> usize {
        self.size
    }

    /// Go `Percentile.Sum`: the sum of the values.
    #[must_use]
    pub fn sum(&self) -> f64 {
        self.sum_val
    }
}

impl Percentile<DurationWithAddr> {
    /// Adds a `(duration_ns, addr)` sample without allocating `addr` for
    /// intermediate percentile samples that only contribute their numeric
    /// duration; `min_val.addr` and `max_val.addr` reuse their existing string
    /// buffers in place on new extremes.
    pub fn add_duration_with_addr(&mut self, d: i64, addr: &str) {
        let samples = self.samples.get_mut().expect("Percentile samples mutex poisoned");
        samples.is_sorted = false;
        let f = d as f64;
        self.sum_val += f;
        self.size += 1;
        if samples.dt.is_none() && samples.values.is_empty() {
            self.min_val.d = d;
            self.min_val.addr.clear();
            self.min_val.addr.push_str(addr);
            self.max_val.d = d;
            self.max_val.addr.clear();
            self.max_val.addr.push_str(addr);
        } else {
            if f < self.min_val.get_float64() {
                self.min_val.d = d;
                if self.min_val.addr != addr {
                    self.min_val.addr.clear();
                    self.min_val.addr.push_str(addr);
                }
            }
            if f > self.max_val.get_float64() {
                self.max_val.d = d;
                if self.max_val.addr != addr {
                    self.max_val.addr.clear();
                    self.max_val.addr.push_str(addr);
                }
            }
        }
        match &mut samples.dt {
            None => {
                samples.push(DurationWithAddr {
                    d,
                    addr: String::new(),
                });
                if samples.values.len() >= MAX_DETAILS_NUMS_FOR_ONE_QUERY {
                    let mut dt = TDigest::default();
                    for v in &samples.values {
                        dt.add(v.get_float64(), 1.0);
                    }
                    samples.values = Vec::new();
                    samples.dt = Some(dt);
                }
            }
            Some(dt) => dt.add(f, 1.0),
        }
    }
}


/// Compatibility name for the one client-go `util.ScanDetail` type.
pub type CopScanDetail = ScanDetail;

/// Compatibility name for the one client-go `util.TimeDetail` type.
pub type CopTimeDetail = TimeDetail;

/// Go `basicCopRuntimeStats` (package-private): the per-executor cop task
/// accumulator.
#[derive(Clone, Debug, Default)]
pub struct BasicCopRuntimeStats {
    /// Go `basicCopRuntimeStats.loop`.
    loops: i32,
    /// Go `basicCopRuntimeStats.rows`.
    rows: i64,
    /// Go `basicCopRuntimeStats.threads`.
    threads: i32,
    /// Go `basicCopRuntimeStats.procTimes`.
    proc_times: Percentile<Duration>,
    /// Go `basicCopRuntimeStats.tiflashStats` ("executor extra infos").
    tiflash_stats: Option<TiflashStats>,
}

impl BasicCopRuntimeStats {
    /// Go `basicCopRuntimeStats.mergeExecSummary`: merges an
    /// `ExecutorExecutionSummary` directly.
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        reason = "Go int32/int64(uint64) conversions"
    )]
    fn merge_exec_summary(&mut self, summary: &ExecutorExecutionSummary) {
        self.loops += summary.num_iterations.unwrap_or_default() as i32;
        self.rows += summary.num_produced_rows.unwrap_or_default() as i64;
        self.threads += summary.concurrency.unwrap_or_default() as i32;
        self.proc_times.add(Duration(
            summary.time_processed_ns.unwrap_or_default() as i64
        ));
        match &summary.detail_info {
            Some(ExecutionSummaryDetailInfo::TiflashScanContext(tiflash_scan_context)) => {
                self.tiflash_stats
                    .get_or_insert_with(TiflashStats::default)
                    .scan_context
                    .merge_exec_summary(Some(tiflash_scan_context));
            }
            Some(ExecutionSummaryDetailInfo::ColumnarScanContext(columnar_scan_context)) => {
                self.tiflash_stats
                    .get_or_insert_with(TiflashStats::default)
                    .columnar_scan_context
                    .merge_exec_summary(Some(columnar_scan_context));
            }
            None => {}
        }
        if let Some(tiflash_wait_summary) = &summary.tiflash_wait_summary {
            self.tiflash_stats
                .get_or_insert_with(TiflashStats::default)
                .wait_summary
                .merge_exec_summary(
                    Some(tiflash_wait_summary),
                    summary.time_processed_ns.unwrap_or_default(),
                );
        }
        if let Some(tiflash_network_summary) = &summary.tiflash_network_summary {
            self.tiflash_stats
                .get_or_insert_with(TiflashStats::default)
                .network_summary
                .merge_exec_summary(Some(tiflash_network_summary));
        }
    }
}

impl RuntimeStats for BasicCopRuntimeStats {
    /// Go `basicCopRuntimeStats.String`.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "Go time.Duration(float64) conversion"
    )]
    fn string(&self) -> String {
        let mut buf = String::with_capacity(16);
        buf.push_str("time:");
        buf.push_str(&format_duration(StdDuration::from_nanos(
            (self.proc_times.sum_val as i64).max(0) as u64,
        )));
        buf.push_str(", loops:");
        buf.push_str(&self.loops.to_string());
        if let Some(tiflash_stats) = &self.tiflash_stats {
            buf.push_str(", threads:");
            buf.push_str(&self.threads.to_string());
            if !tiflash_stats.wait_summary.can_be_ignored() {
                buf.push_str(", ");
                buf.push_str(&tiflash_stats.wait_summary.string());
            }
            if !tiflash_stats.network_summary.empty() {
                buf.push_str(", ");
                buf.push_str(&tiflash_stats.network_summary.string());
            }
            buf.push_str(", ");
            buf.push_str(&tiflash_stats.scan_context.string());
        }
        buf
    }

    fn merge(&mut self, other: &dyn RuntimeStats) {
        let Some(tmp) = other.as_any().downcast_ref::<BasicCopRuntimeStats>() else {
            return;
        };
        self.loops += tmp.loops;
        self.rows += tmp.rows;
        self.threads += tmp.threads;
        if tmp.proc_times.size() > 0 {
            self.proc_times.merge_percentile(&tmp.proc_times);
        }
        if let Some(tmp_tiflash_stats) = &tmp.tiflash_stats {
            let tiflash_stats = self.tiflash_stats.get_or_insert_with(TiflashStats::default);
            tiflash_stats
                .scan_context
                .merge(&tmp_tiflash_stats.scan_context);
            tiflash_stats
                .columnar_scan_context
                .merge(&tmp_tiflash_stats.columnar_scan_context);
            tiflash_stats
                .wait_summary
                .merge(&tmp_tiflash_stats.wait_summary);
            tiflash_stats
                .network_summary
                .merge(&tmp_tiflash_stats.network_summary);
        }
    }

    fn clone_box(&self) -> Box<dyn RuntimeStats> {
        Box::new(BasicCopRuntimeStats {
            loops: self.loops,
            rows: self.rows,
            threads: self.threads,
            proc_times: self.proc_times.clone(),
            tiflash_stats: self.tiflash_stats.clone(),
        })
    }

    fn tp(&self) -> i32 {
        TP_BASIC_COP_RUN_TIME_STATS
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Go `StmtCopRuntimeStats`: stores the cop runtime stats of the total
/// statement.
#[derive(Clone, Debug, Default)]
pub struct StmtCopRuntimeStats {
    /// Go `StmtCopRuntimeStats.TiflashNetworkStats`: stats all mpp tasks'
    /// network traffic info, `None` if no any mpp tasks' network traffic.
    pub tiflash_network_stats: Option<Arc<Mutex<TiFlashNetworkTrafficSummary>>>,
}

impl StmtCopRuntimeStats {
    /// Go `StmtCopRuntimeStats.mergeExecSummary`: merges an
    /// `ExecutorExecutionSummary` into stmt cop runtime stats directly.
    fn merge_exec_summary(&mut self, summary: &ExecutorExecutionSummary) {
        if let Some(tiflash_network_summary) = &summary.tiflash_network_summary {
            self.tiflash_network_stats
                .get_or_insert_with(|| {
                    Arc::new(Mutex::new(TiFlashNetworkTrafficSummary::default()))
                })
                .lock()
                .expect("TiFlashNetworkTrafficSummary mutex poisoned")
                .merge_exec_summary(Some(tiflash_network_summary));
        }
    }
}

/// Go `CopRuntimeStats`: collects cop tasks' execution info for one plan.
/// The fields are Go-package-private; `pub(crate)` is the Go
/// same-package-test seam for [`crate::tiflash_stats`]'s test module.
#[derive(Clone, Debug, Default)]
pub struct CopRuntimeStats {
    /// Go `CopRuntimeStats.stats`.
    pub(crate) stats: BasicCopRuntimeStats,
    /// Go `CopRuntimeStats.scanDetail`.
    pub(crate) scan_detail: CopScanDetail,
    /// Go `CopRuntimeStats.timeDetail`.
    pub(crate) time_detail: CopTimeDetail,
    /// Go `CopRuntimeStats.readPoolTaskDetails`.
    read_pool_task_details: Option<tikv_client::util::PoolTaskDetails>,
    /// Go `CopRuntimeStats.storeType`.
    store_type: StoreType,
    /// Go `CopRuntimeStats.summaryRows`: a checked evidence path for
    /// consumers that must tell a missing execution summary from an observed
    /// zero; the basic stats stay unchanged for EXPLAIN formatting.
    summary_rows: i64,
    /// Go `CopRuntimeStats.summaryCount`.
    summary_count: u64,
}

impl CopRuntimeStats {
    /// Go `CopRuntimeStats.recordSummaryEvidence`. The response owner
    /// validates every required summary field before recording any plan in
    /// the response; `merge_exec_summary` relies on the same contract.
    #[expect(clippy::cast_possible_wrap, reason = "Go int64(summary.GetNumProducedRows())")]
    fn record_summary_evidence(&mut self, summary: &ExecutorExecutionSummary) {
        self.summary_rows = self
            .summary_rows
            .wrapping_add(summary.num_produced_rows.unwrap_or_default() as i64);
        self.summary_count = self.summary_count.wrapping_add(1);
    }

    /// Go `CopRuntimeStats.GetActRows`: total rows.
    #[must_use]
    pub fn get_act_rows(&self) -> i64 {
        self.stats.rows
    }

    /// Go `CopRuntimeStats.GetTasks`: total tasks.
    #[must_use]
    #[expect(clippy::cast_possible_truncation, reason = "Go int32(size) conversion")]
    pub fn get_tasks(&self) -> i32 {
        self.stats.proc_times.size as i32
    }

    /// Go `CopRuntimeStats.String`.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "Go time.Duration(float64) and int64 division conversions"
    )]
    pub fn string(&self) -> String {
        let proc_times = &self.stats.proc_times;
        let total_tasks = proc_times.size();
        let is_tiflash_cop = self.store_type == StoreType::TiFlash;
        let mut buf = String::with_capacity(if total_tasks > 1 { 128 } else { 48 });
        let print_tiflash_specific_info = |buf: &mut String| {
            if is_tiflash_cop {
                buf.push_str(", ");
                buf.push_str("threads:");
                buf.push_str(&self.stats.threads.to_string());
                buf.push('}');
                if let Some(tiflash_stats) = &self.stats.tiflash_stats {
                    if !tiflash_stats.wait_summary.can_be_ignored() {
                        buf.push_str(", ");
                        buf.push_str(&tiflash_stats.wait_summary.string());
                    }
                    if !tiflash_stats.network_summary.empty() {
                        buf.push_str(", ");
                        buf.push_str(&tiflash_stats.network_summary.string());
                    }
                    if !tiflash_stats.columnar_scan_context.empty() {
                        buf.push_str(", ");
                        buf.push_str(&tiflash_stats.columnar_scan_context.string());
                    } else if !tiflash_stats.scan_context.empty() {
                        buf.push_str(", ");
                        buf.push_str(&tiflash_stats.scan_context.string());
                    }
                }
            } else {
                buf.push('}');
            }
        };
        if total_tasks == 1 {
            buf.push_str(self.store_type.name());
            buf.push_str("_task:{time:");
            append_explain_duration(&mut buf, (proc_times.get_min().get_float64() as i64).max(0));
            write!(buf, ", loops:{}", self.stats.loops).expect("writing to String");
            print_tiflash_specific_info(&mut buf);
        } else if total_tasks > 0 {
            let (p80, p95) = {
                let mut samples = proc_times.lock_samples();
                (samples.get_percentile(0.8), samples.get_percentile(0.95))
            };
            buf.push_str(self.store_type.name());
            buf.push_str("_task:{proc max:");
            append_explain_duration(&mut buf, (proc_times.get_max().get_float64() as i64).max(0));
            buf.push_str(", min:");
            append_explain_duration(&mut buf, (proc_times.get_min().get_float64() as i64).max(0));
            buf.push_str(", avg: ");
            append_explain_duration(
                &mut buf,
                ((proc_times.sum() as i64) / (total_tasks as i64)).max(0),
            );
            buf.push_str(", p80:");
            append_explain_duration(&mut buf, (p80 as i64).max(0));
            buf.push_str(", p95:");
            append_explain_duration(&mut buf, (p95 as i64).max(0));
            write!(buf, ", iters:{}, tasks:{total_tasks}", self.stats.loops)
                .expect("writing to String");
            print_tiflash_specific_info(&mut buf);
        }
        if !is_tiflash_cop {
            let detail = self.scan_detail.to_string();
            if !detail.is_empty() {
                buf.push_str(", ");
                buf.push_str(&detail);
            }
            if self.time_detail != CopTimeDetail::default() {
                let time_detail_str = self.time_detail.to_string();
                if !time_detail_str.is_empty() {
                    buf.push_str(", ");
                    buf.push_str(&time_detail_str);
                }
            }
            if let Some(details) = self.read_pool_task_details.as_ref().filter(|details| !details.is_empty()) {
                write!(buf, ", read_pool:{details}").expect("writing to String");
            }
        }
        buf
    }
}

/// Go `BasicRuntimeStats`: the basic runtime stats. All executors with the
/// same executor id share one instance (through [`Arc`] here), so the
/// counters stay real atomics as in Go (SeqCst).
#[derive(Debug, Default)]
pub struct BasicRuntimeStats {
    /// Go `BasicRuntimeStats.executorCount`.
    executor_count: AtomicI32,
    /// Go `BasicRuntimeStats.loop`: executor's `Next()` called times.
    loops: AtomicI32,
    /// Go `BasicRuntimeStats.consume`: total consume time (open + next +
    /// close), in nanoseconds.
    consume: AtomicI64,
    /// Go `BasicRuntimeStats.open`: executor open time, in nanoseconds.
    open: AtomicI64,
    /// Go `BasicRuntimeStats.close`: executor close time, in nanoseconds.
    close: AtomicI64,
    /// Go `BasicRuntimeStats.rows`: executor returned row count.
    rows: AtomicI64,
}

impl BasicRuntimeStats {
    /// Resets all counters in place for reuse on the next statement when
    /// uniquely owned.
    pub(crate) fn reset_in_place(&self) {
        self.executor_count.store(0, Ordering::Relaxed);
        self.loops.store(0, Ordering::Relaxed);
        self.consume.store(0, Ordering::Relaxed);
        self.open.store(0, Ordering::Relaxed);
        self.close.store(0, Ordering::Relaxed);
        self.rows.store(0, Ordering::Relaxed);
    }

    /// Go `BasicRuntimeStats.GetActRows`: total rows.
    #[must_use]
    pub fn get_act_rows(&self) -> i64 {
        self.rows.load(Ordering::SeqCst)
    }

    /// Go `BasicRuntimeStats.Record`: records one executor round.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "Go int64(time.Duration) conversion"
    )]
    pub fn record(&self, d: StdDuration, row_num: i64) {
        self.loops.fetch_add(1, Ordering::SeqCst);
        self.consume
            .fetch_add(d.as_nanos() as i64, Ordering::SeqCst);
        self.rows.fetch_add(row_num, Ordering::SeqCst);
    }

    /// Go `BasicRuntimeStats.RecordOpen`: records executor open time.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "Go int64(time.Duration) conversion"
    )]
    pub fn record_open(&self, d: StdDuration) {
        self.consume
            .fetch_add(d.as_nanos() as i64, Ordering::SeqCst);
        self.open.fetch_add(d.as_nanos() as i64, Ordering::SeqCst);
    }

    /// Go `BasicRuntimeStats.RecordClose`: records executor close time.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "Go int64(time.Duration) conversion"
    )]
    pub fn record_close(&self, d: StdDuration) {
        self.consume
            .fetch_add(d.as_nanos() as i64, Ordering::SeqCst);
        self.close.fetch_add(d.as_nanos() as i64, Ordering::SeqCst);
    }

    /// Go `BasicRuntimeStats.SetRowNum`: sets the row num.
    pub fn set_row_num(&self, row_num: i64) {
        self.rows.store(row_num, Ordering::SeqCst);
    }

    /// Go `BasicRuntimeStats.GetTime`: the total consume time in
    /// nanoseconds.
    #[must_use]
    pub fn get_time(&self) -> i64 {
        self.consume.load(Ordering::SeqCst)
    }
}

impl RuntimeStats for BasicRuntimeStats {
    /// Go `BasicRuntimeStats.String` (Go's nil-receiver `""` branch is the
    /// caller's `Option` here).
    #[expect(clippy::cast_sign_loss, reason = "Go time.Duration(int64) conversion")]
    fn string(&self) -> String {
        let mut s = String::new();
        let time_prefix = if self.executor_count.load(Ordering::SeqCst) > 1 {
            "total_"
        } else {
            ""
        };
        let total_time = self.consume.load(Ordering::SeqCst);
        let open_time = self.open.load(Ordering::SeqCst);
        let close_time = self.close.load(Ordering::SeqCst);
        s.push_str(time_prefix);
        s.push_str("time:");
        s.push_str(&format_duration(StdDuration::from_nanos(
            total_time.max(0) as u64
        )));
        s.push_str(", ");
        s.push_str(time_prefix);
        s.push_str("open:");
        s.push_str(&format_duration(StdDuration::from_nanos(
            open_time.max(0) as u64
        )));
        s.push_str(", ");
        s.push_str(time_prefix);
        s.push_str("close:");
        s.push_str(&format_duration(StdDuration::from_nanos(
            close_time.max(0) as u64
        )));
        s.push_str(", loops:");
        s.push_str(&self.loops.load(Ordering::SeqCst).to_string());
        s
    }

    fn merge(&mut self, other: &dyn RuntimeStats) {
        let Some(tmp) = other.as_any().downcast_ref::<BasicRuntimeStats>() else {
            return;
        };
        self.loops
            .fetch_add(tmp.loops.load(Ordering::SeqCst), Ordering::SeqCst);
        self.consume
            .fetch_add(tmp.consume.load(Ordering::SeqCst), Ordering::SeqCst);
        self.open
            .fetch_add(tmp.open.load(Ordering::SeqCst), Ordering::SeqCst);
        self.close
            .fetch_add(tmp.close.load(Ordering::SeqCst), Ordering::SeqCst);
        self.rows
            .fetch_add(tmp.rows.load(Ordering::SeqCst), Ordering::SeqCst);
    }

    /// Go panics here: all executors with the same executor id must share
    /// one `BasicRuntimeStats`.
    fn clone_box(&self) -> Box<dyn RuntimeStats> {
        panic!("BasicRuntimeStats should not implement Clone function");
    }

    fn tp(&self) -> i32 {
        TP_BASIC_RUNTIME_STATS
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Go `RootRuntimeStats`: combines the shared basic stats with the
/// registered per-kind group stats.
#[derive(Default)]
pub struct RootRuntimeStats {
    /// Go `RootRuntimeStats.basic` (shared across same-id executors).
    basic: Option<Arc<BasicRuntimeStats>>,
    /// Go `RootRuntimeStats.groupRss`.
    group_rss: Vec<Box<dyn RuntimeStats>>,
}

impl RootRuntimeStats {
    /// Go `NewRootRuntimeStats`.
    #[must_use]
    pub fn new() -> RootRuntimeStats {
        RootRuntimeStats::default()
    }

    /// Go `RootRuntimeStats.GetActRows`: total rows.
    #[must_use]
    pub fn get_act_rows(&self) -> i64 {
        match &self.basic {
            None => 0,
            Some(basic) => basic.rows.load(Ordering::SeqCst),
        }
    }

    /// Go `RootRuntimeStats.MergeStats`: the stats suitable for display.
    #[must_use]
    pub fn merge_stats(&self) -> (Option<&Arc<BasicRuntimeStats>>, &[Box<dyn RuntimeStats>]) {
        (self.basic.as_ref(), &self.group_rss)
    }

    /// Go `RootRuntimeStats.String`.
    #[must_use]
    pub fn string(&self) -> String {
        let (basic, groups) = self.merge_stats();
        let mut strs = Vec::with_capacity(groups.len() + 1);
        if let Some(basic) = basic {
            strs.push(basic.string());
        }
        for group in groups {
            let s = group.string();
            if !s.is_empty() {
                strs.push(s);
            }
        }
        strs.join(", ")
    }
}

#[derive(Default)]
pub(crate) struct RuntimeStatsCollInner {
    /// Inline fast slots for up to 8 root executors registered on a statement
    /// (PointGet, Projection, Sort, HashAgg, Limit, TableReader, DML), avoiding
    /// `HashMap` hashing and per-statement `Arc<Mutex<RootRuntimeStats>>` allocations.
    fast_roots: Vec<(i64, Arc<Mutex<RootRuntimeStats>>)>,
    /// Uniquely-owned root stats recycled by `reset()` for the next statement.
    spare_roots: Vec<Arc<Mutex<RootRuntimeStats>>>,
    /// Uniquely-owned basic stats recycled separately so unopened plan nodes
    /// keep `RootRuntimeStats.basic == None`.
    spare_basics: Vec<Arc<BasicRuntimeStats>>,
    /// Go `RuntimeStatsColl.rootStats` (overflow map when >8 root operators exist).
    root_stats: PlanMap<Arc<Mutex<RootRuntimeStats>>>,
    /// Go `RuntimeStatsColl.copStats`.
    cop_stats: PlanMap<Arc<Mutex<CopRuntimeStats>>>,
    /// Uniquely-owned cop stats recycled by `reset()`: a statement's cop
    /// reads fill these instead of allocating.
    spare_cops: Vec<Arc<Mutex<CopRuntimeStats>>>,
    /// Go `RuntimeStatsColl.analyzeScanBytes`.
    analyze_scan_bytes: PlanMap<f64>,
    /// Go `RuntimeStatsColl.indexJoinRangeRows`.
    index_join_range_rows: PlanMap<i64>,
    /// Go `RuntimeStatsColl.tiFlashExecutionUnits`.
    pub(crate) tiflash_execution_units: PlanMap<crate::tiflash_execution_units::TiFlashExecutionUnits>,
    /// Go `RuntimeStatsColl.copResponseSummaryExpected`.
    cop_response_summary_expected: PlanMap<CopResponseSummaryExpectation>,
    /// Go `RuntimeStatsColl.stmtCopStats`.
    stmt_cop_stats: StmtCopRuntimeStats,
}

impl RuntimeStatsCollInner {
    const INLINE_ROOT_LIMIT: usize = 8;

    fn get_root(&self, plan_id: i64) -> Option<&Arc<Mutex<RootRuntimeStats>>> {
        for (id, stats) in &self.fast_roots {
            if *id == plan_id {
                return Some(stats);
            }
        }
        if self.root_stats.is_empty() {
            None
        } else {
            self.root_stats.get(&plan_id)
        }
    }

    fn contains_root(&self, plan_id: i64) -> bool {
        self.fast_roots.iter().any(|(id, _)| *id == plan_id)
            || (!self.root_stats.is_empty() && self.root_stats.contains_key(&plan_id))
    }

    fn get_or_insert_root(&mut self, plan_id: i64) -> &Arc<Mutex<RootRuntimeStats>> {
        if let Some(index) = self.fast_roots.iter().position(|(id, _)| *id == plan_id) {
            return &self.fast_roots[index].1;
        }
        let spare_roots = &mut self.spare_roots;
        let mut new_root =
            || spare_roots.pop().unwrap_or_else(|| Arc::new(Mutex::new(RootRuntimeStats::default())));
        if self.fast_roots.len() < Self::INLINE_ROOT_LIMIT && self.root_stats.is_empty() {
            self.fast_roots.push((plan_id, new_root()));
            return &self.fast_roots[self.fast_roots.len() - 1].1;
        }
        self.root_stats.entry(plan_id).or_insert_with(new_root)
    }

    fn recycle_root(
        spare_roots: &mut Vec<Arc<Mutex<RootRuntimeStats>>>,
        spare_basics: &mut Vec<Arc<BasicRuntimeStats>>,
        mut stats: Arc<Mutex<RootRuntimeStats>>,
    ) {
        if spare_roots.len() < Self::INLINE_ROOT_LIMIT {
            if let Some(mutex) = Arc::get_mut(&mut stats) {
                if let Ok(guard) = mutex.get_mut() {
                    guard.group_rss.clear();
                    if let Some(mut basic) = guard.basic.take() {
                        if spare_basics.len() < Self::INLINE_ROOT_LIMIT
                            && Arc::get_mut(&mut basic).is_some()
                        {
                            basic.reset_in_place();
                            spare_basics.push(basic);
                        }
                    }
                    spare_roots.push(stats);
                }
            }
        }
    }

    /// A cop record holding `value`, from the spares when there is one.
    fn new_cop(spare: &mut Vec<Arc<Mutex<CopRuntimeStats>>>, value: CopRuntimeStats) -> Arc<Mutex<CopRuntimeStats>> {
        match spare.pop() {
            Some(mut kept) => {
                match Arc::get_mut(&mut kept) {
                    Some(mutex) => *mutex.get_mut().expect("CopRuntimeStats mutex poisoned") = value,
                    None => return Arc::new(Mutex::new(value)),
                }
                kept
            }
            None => Arc::new(Mutex::new(value)),
        }
    }

    /// Empties the cop records, keeping the ones nothing else holds.
    fn reset_cops(&mut self) {
        for (_, mut stats) in self.cop_stats.drain() {
            if self.spare_cops.len() < Self::INLINE_ROOT_LIMIT && Arc::get_mut(&mut stats).is_some() {
                self.spare_cops.push(stats);
            }
        }
    }

    fn reset_roots(&mut self) {
        for (_, stats) in self.fast_roots.drain(..) {
            Self::recycle_root(&mut self.spare_roots, &mut self.spare_basics, stats);
        }
        if !self.root_stats.is_empty() {
            for (_, stats) in self.root_stats.drain() {
                Self::recycle_root(&mut self.spare_roots, &mut self.spare_basics, stats);
            }
        }
    }
}

/// Go `copResponseSummaryExpectation`.
#[derive(Clone, Copy, Debug, Default)]
struct CopResponseSummaryExpectation {
    count: u64,
    invalid: bool,
}

/// Go `RootRowsSnapshot`: a value-only copy of one root operator's row
/// evidence.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RootRowsSnapshot {
    /// Go `RootRowsSnapshot.Rows`.
    pub rows: i64,
    observed: bool,
    invalid: bool,
}

impl RootRowsSnapshot {
    /// Go `RootRowsSnapshot.Observed`: at least one executor `Next` call
    /// recorded rows.
    #[must_use]
    pub fn observed(&self) -> bool {
        !self.invalid && self.rows >= 0 && self.observed
    }

    /// Go `RootRowsSnapshot.Invalid`: malformed row or record counters.
    #[must_use]
    pub fn invalid(&self) -> bool {
        self.invalid || self.rows < 0
    }
}

/// Go `CopRowsSnapshot`: a value-only copy of TiKV execution-summary
/// evidence. `expected_summaries` counts received responses that should
/// contain this plan's summary; it is response-summary coverage, not
/// physical-attempt coverage.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CopRowsSnapshot {
    /// Go `CopRowsSnapshot.Rows`.
    pub rows: i64,
    /// Go `CopRowsSnapshot.ObservedSummaries`.
    pub observed_summaries: u64,
    /// Go `CopRowsSnapshot.ExpectedSummaries`.
    pub expected_summaries: u64,
    /// Go `CopRowsSnapshot.Invalid`.
    pub invalid: bool,
}

impl CopRowsSnapshot {
    /// Go `CopRowsSnapshot.Complete`: every received-response expectation
    /// has one valid execution summary. A real zero has equal positive
    /// counts and `rows == 0`.
    #[must_use]
    pub fn complete(&self) -> bool {
        self.observed() && self.observed_summaries == self.expected_summaries
    }

    /// Go `CopRowsSnapshot.Observed`: at least one valid response summary
    /// can contribute rows. Missing summary slots stay visible through
    /// [`Self::complete`] and are skipped; contradictory counts and negative
    /// rows are not usable.
    #[must_use]
    pub fn observed(&self) -> bool {
        !self.invalid
            && self.rows >= 0
            && self.expected_summaries > 0
            && self.observed_summaries > 0
            && self.observed_summaries <= self.expected_summaries
    }
}

/// Go `EstimateScanBytes`: prefers backend-reported total bytes for one
/// logical scan request and falls back to the processed-byte ratio when the
/// total is zero. Run it before merging independent requests: the fallback
/// is not linear.
#[must_use]
#[expect(clippy::cast_precision_loss, reason = "Go float64(int64) conversions")]
pub fn estimate_scan_bytes(
    total_keys: i64,
    processed_keys: i64,
    processed_bytes: i64,
    total_bytes: i64,
) -> Option<f64> {
    if total_keys < 0 || processed_keys < 0 || processed_bytes < 0 || total_bytes < 0 {
        return None;
    }
    if total_bytes > 0 {
        return Some(total_bytes as f64);
    }
    if processed_keys == 0 {
        return (processed_bytes == 0).then_some(0.0);
    }
    if total_keys == 0 || processed_bytes == 0 {
        return None;
    }
    let scan_bytes = processed_bytes as f64 / processed_keys as f64 * total_keys as f64;
    (scan_bytes >= 0.0 && scan_bytes.is_finite()).then_some(scan_bytes)
}

/// Go `RuntimeStatsColl`: mutex-protected executor runtime statistics.
#[derive(Default)]
pub struct RuntimeStatsColl {
    inner: Mutex<RuntimeStatsCollInner>,
}

impl RuntimeStatsColl {
    /// Go `NewRuntimeStatsColl`: creates a new collector, clearing and
    /// reusing `reuse`'s maps when given one.
    #[must_use]
    pub fn new(reuse: Option<RuntimeStatsColl>) -> RuntimeStatsColl {
        match reuse {
            Some(reuse) => {
                let mut inner = reuse
                    .inner
                    .into_inner()
                    .expect("RuntimeStatsColl mutex poisoned");
                inner.reset_roots();
                inner.cop_stats.clear();
                inner.tiflash_execution_units.clear();
                inner.analyze_scan_bytes.clear();
                inner.index_join_range_rows.clear();
                inner.cop_response_summary_expected.clear();
                RuntimeStatsColl {
                    inner: Mutex::new(inner),
                }
            }
            None => RuntimeStatsColl::default(),
        }
    }

    /// Clears all collected stats in place so a uniquely owned `Arc<RuntimeStatsColl>`
    /// can be reused by the next statement on the same session.
    pub fn reset(&self) {
        let mut inner = self.inner.lock().expect("RuntimeStatsColl mutex poisoned");
        inner.reset_roots();
        if !inner.cop_stats.is_empty() {
            inner.reset_cops();
        }
        if !inner.tiflash_execution_units.is_empty() {
            inner.tiflash_execution_units.clear();
        }
        if !inner.analyze_scan_bytes.is_empty() {
            inner.analyze_scan_bytes.clear();
        }
        if !inner.index_join_range_rows.is_empty() {
            inner.index_join_range_rows.clear();
        }
        if !inner.cop_response_summary_expected.is_empty() {
            inner.cop_response_summary_expected.clear();
        }
        inner.stmt_cop_stats = StmtCopRuntimeStats::default();
    }

    /// Go's `e.mu.Lock()` for same-package files.
    pub(crate) fn lock_inner(&self) -> MutexGuard<'_, RuntimeStatsCollInner> {
        self.inner.lock().expect("RuntimeStatsColl mutex poisoned")
    }

    /// Go `RuntimeStatsColl.RecordAnalyzeScanBytes`: adds one logical
    /// ANALYZE request's scan-byte estimate.
    pub fn record_analyze_scan_bytes(&self, plan_id: i64, scan_bytes: f64) {
        if plan_id <= 0 || scan_bytes < 0.0 || !scan_bytes.is_finite() {
            return;
        }
        *self
            .inner
            .lock()
            .expect("RuntimeStatsColl mutex poisoned")
            .analyze_scan_bytes
            .entry(plan_id)
            .or_default() += scan_bytes;
    }

    /// Go `RuntimeStatsColl.GetAnalyzeScanBytes`: the statement total
    /// accumulated from logical ANALYZE requests before their scan-detail
    /// fields were flattened together.
    #[must_use]
    pub fn get_analyze_scan_bytes(&self, plan_id: i64) -> Option<f64> {
        self.inner
            .lock()
            .expect("RuntimeStatsColl mutex poisoned")
            .analyze_scan_bytes
            .get(&plan_id)
            .copied()
    }

    /// Go `RuntimeStatsColl.RecordIndexJoinRangeRows`: counts a batch of outer
    /// keys entering `BuildRangesByRow`. The same keys may be evaluated
    /// separately for multiple partitions.
    pub fn record_index_join_range_rows(&self, plan_id: i64, rows: usize) {
        if rows == 0 {
            return;
        }
        let mut inner = self.inner.lock().expect("RuntimeStatsColl mutex poisoned");
        let total = inner.index_join_range_rows.entry(plan_id).or_default();
        *total = i64::try_from(rows)
            .ok()
            .filter(|_| *total >= 0)
            .and_then(|rows| total.checked_add(rows))
            .unwrap_or(-1);
    }

    /// Go `RuntimeStatsColl.GetIndexJoinRangeRows`: zero without evidence and
    /// a negative value on overflow.
    #[must_use]
    pub fn get_index_join_range_rows(&self, plan_id: i64) -> i64 {
        self.inner
            .lock()
            .expect("RuntimeStatsColl mutex poisoned")
            .index_join_range_rows
            .get(&plan_id)
            .copied()
            .unwrap_or_default()
    }

    /// Go `RuntimeStatsColl.RegisterStats`: registers a group stat for an
    /// executor, merging into an existing group of the same tp.
    pub fn register_stats(&self, plan_id: i64, info: Box<dyn RuntimeStats>) {
        let mut inner = self.inner.lock().expect("RuntimeStatsColl mutex poisoned");
        let mut stats =
            inner.get_or_insert_root(plan_id).lock().expect("RootRuntimeStats mutex poisoned");
        let tp = info.tp();
        for rss in &mut stats.group_rss {
            if rss.tp() == tp {
                rss.merge(info.as_ref());
                return;
            }
        }
        stats.group_rss.push(info);
    }

    /// Go `RuntimeStatsColl.GetBasicRuntimeStats`: the shared basic stats
    /// for an executor. With `init_new_executor_stats` it creates missing
    /// state and counts the executor; otherwise missing state yields
    /// `None`.
    pub fn get_basic_runtime_stats(
        &self,
        plan_id: i64,
        init_new_executor_stats: bool,
    ) -> Option<Arc<BasicRuntimeStats>> {
        // The root is locked under the collector, as every reader of both does.
        let mut inner = self.inner.lock().expect("RuntimeStatsColl mutex poisoned");
        let inner = &mut *inner;
        if !init_new_executor_stats {
            let root = inner.get_root(plan_id)?.lock().expect("RootRuntimeStats mutex poisoned");
            return root.basic.clone();
        }
        let spare = inner.spare_basics.pop();
        let mut root =
            inner.get_or_insert_root(plan_id).lock().expect("RootRuntimeStats mutex poisoned");
        let kept = root.basic.is_some();
        let (basic, unused) = if kept {
            (root.basic.as_ref().expect("checked above"), spare)
        } else {
            (&*root.basic.insert(spare.unwrap_or_default()), None)
        };
        basic.executor_count.fetch_add(1, Ordering::SeqCst);
        let basic = Arc::clone(basic);
        drop(root);
        inner.spare_basics.extend(unused);
        Some(basic)
    }

    /// Go `RuntimeStatsColl.GetStmtCopRuntimeStats`: gets execStat for a
    /// executor. The returned value shares Go's network-statistics pointer.
    #[must_use]
    pub fn get_stmt_cop_runtime_stats(&self) -> StmtCopRuntimeStats {
        self.inner
            .lock()
            .expect("RuntimeStatsColl mutex poisoned")
            .stmt_cop_stats
            .clone()
    }

    /// Go `RuntimeStatsColl.GetRootStats`: the root stats for an executor,
    /// created when missing.
    pub fn get_root_stats(&self, plan_id: i64) -> Arc<Mutex<RootRuntimeStats>> {
        self.inner
            .lock()
            .expect("RuntimeStatsColl mutex poisoned")
            .get_or_insert_root(plan_id)
            .clone()
    }

    /// Go `RuntimeStatsColl.GetRootStatsIfExists`: the existing root stats,
    /// without creating an empty entry.
    #[must_use]
    pub fn get_root_stats_if_exists(&self, plan_id: i64) -> Option<Arc<Mutex<RootRuntimeStats>>> {
        self.inner
            .lock()
            .expect("RuntimeStatsColl mutex poisoned")
            .get_root(plan_id)
            .cloned()
    }

    /// Go `RuntimeStatsColl.GetRootRowsSnapshot`: scalar evidence, without
    /// creating a root-stats entry or exposing the live basic stats.
    #[must_use]
    pub fn get_root_rows_snapshot(&self, plan_id: i64) -> RootRowsSnapshot {
        let inner = self.inner.lock().expect("RuntimeStatsColl mutex poisoned");
        let Some(root) = inner.get_root(plan_id) else {
            return RootRowsSnapshot::default();
        };
        let root = root.lock().expect("RootRuntimeStats mutex poisoned");
        let Some(basic) = &root.basic else {
            return RootRowsSnapshot::default();
        };
        let rows = basic.rows.load(Ordering::SeqCst);
        let records = basic.loops.load(Ordering::SeqCst);
        RootRowsSnapshot {
            rows,
            observed: records > 0,
            invalid: rows < 0 || records < 0,
        }
    }

    /// Go `RuntimeStatsColl.RecordExpectedCopResponseSummaries`: the summary
    /// slots owned by one consumed TiKV response. It runs before the returned
    /// summary slice is validated, so missing or mismatched summaries stay
    /// observable.
    pub fn record_expected_cop_response_summaries(&self, plan_ids: &[i64]) {
        let mut inner = self.inner.lock().expect("RuntimeStatsColl mutex poisoned");
        for &plan_id in plan_ids {
            if plan_id <= 0 {
                continue;
            }
            let expectation = inner.cop_response_summary_expected.entry(plan_id).or_default();
            expectation.count = expectation.count.wrapping_add(1);
        }
    }

    /// Go `RuntimeStatsColl.InvalidateCopResponseSummaries`: marks every
    /// summary slot of one malformed response vector unusable.
    pub fn invalidate_cop_response_summaries(&self, plan_ids: &[i64]) {
        let mut inner = self.inner.lock().expect("RuntimeStatsColl mutex poisoned");
        for &plan_id in plan_ids {
            if plan_id <= 0 {
                continue;
            }
            inner
                .cop_response_summary_expected
                .entry(plan_id)
                .or_default()
                .invalid = true;
        }
    }

    /// Go `RuntimeStatsColl.GetCopRowsSnapshot`: checked row and
    /// response-summary evidence for one cop plan.
    #[must_use]
    pub fn get_cop_rows_snapshot(&self, plan_id: i64) -> CopRowsSnapshot {
        let inner = self.inner.lock().expect("RuntimeStatsColl mutex poisoned");
        let expectation = inner
            .cop_response_summary_expected
            .get(&plan_id)
            .copied()
            .unwrap_or_default();
        let mut snapshot = CopRowsSnapshot {
            expected_summaries: expectation.count,
            invalid: expectation.invalid,
            ..CopRowsSnapshot::default()
        };
        if let Some(stats) = inner.cop_stats.get(&plan_id) {
            let stats = stats.lock().expect("CopRuntimeStats mutex poisoned");
            snapshot.rows = stats.summary_rows;
            snapshot.observed_summaries = stats.summary_count;
            snapshot.invalid =
                snapshot.invalid || snapshot.observed_summaries > snapshot.expected_summaries;
        }
        snapshot
    }

    /// The first registered group stat of type `T` for `plan_id`.
    fn root_group<T: RuntimeStats, R>(&self, plan_id: i64, read: impl FnOnce(&T) -> R) -> Option<R> {
        let inner = self.inner.lock().expect("RuntimeStatsColl mutex poisoned");
        let root = inner.get_root(plan_id)?;
        let root = root.lock().expect("RootRuntimeStats mutex poisoned");
        root.group_rss
            .iter()
            .find_map(|stats| stats.as_any().downcast_ref::<T>())
            .map(read)
    }

    /// Go `RuntimeStatsColl.GetRootWriteCPUWork`: a scalar snapshot; `None`
    /// is missing evidence, unlike zero work.
    #[must_use]
    pub fn get_root_write_cpu_work(&self, plan_id: i64) -> Option<f64> {
        self.root_group(plan_id, |stats: &WriteRuntimeStats| stats.cpu_work)
    }

    /// Go `RuntimeStatsColl.GetRootJoinedRows`: candidate pairs; `None` is
    /// missing evidence, unlike zero.
    #[must_use]
    pub fn get_root_joined_rows(&self, plan_id: i64) -> Option<i64> {
        self.root_group(plan_id, |stats: &JoinedRowsRuntimeStats| stats.rows)
    }

    /// Go `RuntimeStatsColl.GetRootHashStateRowsSnapshot`: the typed
    /// hash-state provider's scalar snapshot.
    #[must_use]
    pub fn get_root_hash_state_rows_snapshot(&self, plan_id: i64) -> Option<HashStateRowsSnapshot> {
        self.root_group(plan_id, HashStateRuntimeStats::hash_state_rows_snapshot)
    }

    /// Go `RuntimeStatsColl.GetCopScanDetail`: a value snapshot of the scan
    /// detail collected for one cop plan.
    #[must_use]
    pub fn get_cop_scan_detail(&self, plan_id: i64) -> Option<CopScanDetail> {
        let inner = self.inner.lock().expect("RuntimeStatsColl mutex poisoned");
        let stats = inner.cop_stats.get(&plan_id)?;
        let scan_detail = stats.lock().expect("CopRuntimeStats mutex poisoned").scan_detail.clone();
        Some(scan_detail)
    }

    /// Go `RuntimeStatsColl.GetPlanActRows`: the actual rows of the plan.
    #[must_use]
    pub fn get_plan_act_rows(&self, plan_id: i64) -> i64 {
        let inner = self.inner.lock().expect("RuntimeStatsColl mutex poisoned");
        match inner.get_root(plan_id) {
            None => 0,
            Some(stats) => stats
                .lock()
                .expect("RootRuntimeStats mutex poisoned")
                .get_act_rows(),
        }
    }

    /// Go `RuntimeStatsColl.GetCopStats`: the `CopRuntimeStats` for
    /// `plan_id`, `None` when absent. The returned value shares Go's live
    /// pointer semantics.
    pub fn get_cop_stats(&self, plan_id: i64) -> Option<Arc<Mutex<CopRuntimeStats>>> {
        self.inner
            .lock()
            .expect("RuntimeStatsColl mutex poisoned")
            .cop_stats
            .get(&plan_id)
            .cloned()
    }

    /// Go `RuntimeStatsColl.GetCopCountAndRows`: total cop-task count and
    /// rows.
    #[must_use]
    pub fn get_cop_count_and_rows(&self, plan_id: i64) -> (i32, i64) {
        let inner = self.inner.lock().expect("RuntimeStatsColl mutex poisoned");
        match inner.cop_stats.get(&plan_id) {
            None => (0, 0),
            Some(cop) => {
                let cop = cop.lock().expect("CopRuntimeStats mutex poisoned");
                (cop.get_tasks(), cop.get_act_rows())
            }
        }
    }

    /// Records one TiKV coprocessor response's expected summaries, root scan/time
    /// details, and per-operator execution summaries under a single `RuntimeStatsColl`
    /// mutex acquisition and without heap-allocating a temporary `plan_ids` buffer.
    ///
    /// Returns `false` if the summary vector was non-empty and malformed (length
    /// mismatch or missing required summary fields), after marking expectations invalid.
    pub fn record_tikv_cop_response(
        &self,
        plan_ids: &[isize],
        store_type: StoreType,
        scan: Option<&CopScanDetail>,
        time: &CopTimeDetail,
        read_pool_task_details: Option<&tikv_client::util::PoolTaskDetails>,
        execution_summaries: &[ExecutorExecutionSummary],
    ) -> bool {
        let mut inner = self.inner.lock().expect("RuntimeStatsColl mutex poisoned");
        for &plan_id in plan_ids {
            if plan_id <= 0 {
                continue;
            }
            let expectation = inner
                .cop_response_summary_expected
                .entry(plan_id as i64)
                .or_default();
            expectation.count = expectation.count.wrapping_add(1);
        }
        let merge_root = |inner: &mut RuntimeStatsCollInner,
                          summary: Option<&ExecutorExecutionSummary>| {
            let Some(&root_plan_id) = plan_ids.last().filter(|plan_id| **plan_id > 0) else {
                return;
            };
            let mut plan_id = root_plan_id as i64;
            if let Some(existing) = inner.cop_stats.get_mut(&plan_id) {
                let mut locked_guard = None;
                let cop: &mut CopRuntimeStats = if let Some(mutex) = Arc::get_mut(existing) {
                    mutex.get_mut().expect("CopRuntimeStats mutex poisoned")
                } else {
                    locked_guard = Some(existing.lock().expect("CopRuntimeStats mutex poisoned"));
                    locked_guard.as_mut().expect("just inserted")
                };
                if let Some(scan) = scan {
                    cop.scan_detail.merge(scan);
                }
                cop.time_detail.merge(time);
                crate::exec_details::merge_read_pool_task_details(
                    &mut cop.read_pool_task_details,
                    read_pool_task_details,
                );
                if let Some(summary) = summary {
                    let override_id = get_plan_id_from_execution_summary(summary);
                    if override_id.is_none_or(|id| id == plan_id) {
                        cop.record_summary_evidence(summary);
                        cop.stats.merge_exec_summary(summary);
                        drop(locked_guard);
                        inner.stmt_cop_stats.merge_exec_summary(summary);
                        return;
                    }
                    drop(locked_guard);
                    plan_id = override_id.unwrap();
                } else {
                    return;
                }
            } else {
                let mut cop_val = CopRuntimeStats {
                    time_detail: time.clone(),
                    scan_detail: scan.cloned().unwrap_or_default(),
                    store_type,
                    ..CopRuntimeStats::default()
                };
                crate::exec_details::merge_read_pool_task_details(
                    &mut cop_val.read_pool_task_details,
                    read_pool_task_details,
                );
                if let Some(summary) = summary {
                    let override_id = get_plan_id_from_execution_summary(summary);
                    if override_id.is_none_or(|id| id == plan_id) {
                        cop_val.record_summary_evidence(summary);
                        cop_val.stats.merge_exec_summary(summary);
                        let cop = RuntimeStatsCollInner::new_cop(&mut inner.spare_cops, cop_val);
                        inner.cop_stats.insert(plan_id, cop);
                        inner.stmt_cop_stats.merge_exec_summary(summary);
                        return;
                    }
                    let cop = RuntimeStatsCollInner::new_cop(&mut inner.spare_cops, cop_val);
                    inner.cop_stats.insert(plan_id, cop);
                    plan_id = override_id.unwrap();
                } else {
                    let cop = RuntimeStatsCollInner::new_cop(&mut inner.spare_cops, cop_val);
                    inner.cop_stats.insert(plan_id, cop);
                    return;
                }
            }
            if let Some(summary) = summary {
                let spare = &mut inner.spare_cops;
                let entry = inner.cop_stats.entry(plan_id).or_insert_with(|| {
                    RuntimeStatsCollInner::new_cop(spare, CopRuntimeStats { store_type, ..CopRuntimeStats::default() })
                });
                let mut cop = entry.lock().expect("CopRuntimeStats mutex poisoned");
                cop.record_summary_evidence(summary);
                cop.stats.merge_exec_summary(summary);
                drop(cop);
                inner.stmt_cop_stats.merge_exec_summary(summary);
            }
        };
        if execution_summaries.is_empty() {
            merge_root(&mut inner, None);
            return true;
        }
        let valid = |summary: &ExecutorExecutionSummary| {
            summary.time_processed_ns.is_some()
                && summary.num_produced_rows.is_some()
                && summary.num_iterations.is_some()
        };
        if execution_summaries.len() != plan_ids.len() || !execution_summaries.iter().all(valid) {
            for &plan_id in plan_ids {
                if plan_id <= 0 {
                    continue;
                }
                inner
                    .cop_response_summary_expected
                    .entry(plan_id as i64)
                    .or_default()
                    .invalid = true;
            }
            return false;
        }
        for (index, (summary, &plan_id)) in execution_summaries.iter().zip(plan_ids).enumerate() {
            if index + 1 == plan_ids.len() {
                merge_root(&mut inner, Some(summary));
            } else if plan_id > 0 {
                let resolved_id = get_plan_id_from_execution_summary(summary)
                    .unwrap_or_else(|| plan_id as i64);
                let state = &mut *inner;
                let spare = &mut state.spare_cops;
                let entry = state.cop_stats.entry(resolved_id).or_insert_with(|| {
                    RuntimeStatsCollInner::new_cop(spare, CopRuntimeStats { store_type, ..CopRuntimeStats::default() })
                });
                let mut cop = entry.lock().expect("CopRuntimeStats mutex poisoned");
                cop.record_summary_evidence(summary);
                cop.stats.merge_exec_summary(summary);
                drop(cop);
                inner.stmt_cop_stats.merge_exec_summary(summary);
            }
        }
        true
    }

    /// Go `RuntimeStatsColl.RecordCopStats`: records one cop task's
    /// execution detail, returning the (possibly executor-id-overridden)
    /// plan id.
    pub fn record_cop_stats(
        &self,
        mut plan_id: i64,
        store_type: StoreType,
        scan: Option<&CopScanDetail>,
        time: CopTimeDetail,
        read_pool_task_details: Option<&tikv_client::util::PoolTaskDetails>,
        summary: Option<&ExecutorExecutionSummary>,
    ) -> i64 {
        let mut inner = self.inner.lock().expect("RuntimeStatsColl mutex poisoned");
        let mut cop_stats = if let Some(existing) = inner.cop_stats.get(&plan_id).cloned() {
            {
                let mut cop = existing.lock().expect("CopRuntimeStats mutex poisoned");
                if let Some(scan) = scan {
                    cop.scan_detail.merge(scan);
                }
                cop.time_detail.merge(&time);
            }
            existing
        } else {
            let created = Arc::new(Mutex::new(CopRuntimeStats {
                time_detail: time.clone(),
                scan_detail: scan.cloned().unwrap_or_default(),
                store_type,
                ..CopRuntimeStats::default()
            }));
            inner.cop_stats.insert(plan_id, created.clone());
            created
        };
        crate::exec_details::merge_read_pool_task_details(
            &mut cop_stats.lock().expect("CopRuntimeStats mutex poisoned").read_pool_task_details,
            read_pool_task_details,
        );
        if let Some(summary) = summary {
            // For a TiFlash cop response the summary carries an executor
            // id; a valid one overwrites the plan id.
            if let Some(id) = get_plan_id_from_execution_summary(summary) {
                if id != plan_id {
                    plan_id = id;
                    cop_stats = inner
                        .cop_stats
                        .entry(plan_id)
                        .or_insert_with(|| {
                            Arc::new(Mutex::new(CopRuntimeStats {
                                store_type,
                                ..CopRuntimeStats::default()
                            }))
                        })
                        .clone();
                }
            }
            {
                let mut cop = cop_stats.lock().expect("CopRuntimeStats mutex poisoned");
                cop.record_summary_evidence(summary);
                cop.stats.merge_exec_summary(summary);
            }
            inner.stmt_cop_stats.merge_exec_summary(summary);
        }
        plan_id
    }

    /// Go `RuntimeStatsColl.RecordOneCopTask`: records one cop task's
    /// execution summary, returning the (possibly executor-id-overridden)
    /// plan id.
    pub fn record_one_cop_task(
        &self,
        mut plan_id: i64,
        store_type: StoreType,
        summary: &ExecutorExecutionSummary,
    ) -> i64 {
        if let Some(id) = get_plan_id_from_execution_summary(summary) {
            plan_id = id;
        }
        let mut inner = self.inner.lock().expect("RuntimeStatsColl mutex poisoned");
        let cop_stats = inner
            .cop_stats
            .entry(plan_id)
            .or_insert_with(|| {
                Arc::new(Mutex::new(CopRuntimeStats {
                    store_type,
                    ..CopRuntimeStats::default()
                }))
            })
            .clone();
        {
            let mut cop = cop_stats.lock().expect("CopRuntimeStats mutex poisoned");
            cop.record_summary_evidence(summary);
            cop.stats.merge_exec_summary(summary);
        }
        inner.stmt_cop_stats.merge_exec_summary(summary);
        plan_id
    }

    /// Go `RuntimeStatsColl.ExistsRootStats`.
    #[must_use]
    pub fn exists_root_stats(&self, plan_id: i64) -> bool {
        self.inner
            .lock()
            .expect("RuntimeStatsColl mutex poisoned")
            .contains_root(plan_id)
    }

    /// Go `RuntimeStatsColl.ExistsCopStats`.
    #[must_use]
    pub fn exists_cop_stats(&self, plan_id: i64) -> bool {
        self.inner
            .lock()
            .expect("RuntimeStatsColl mutex poisoned")
            .cop_stats
            .contains_key(&plan_id)
    }
}

impl RuntimeStatsColl {
    /// The root runtime info text of one plan, empty answered as `None`.
    pub fn root_runtime_info(&self, plan_id: i64) -> Option<String> {
        let stats = {
            let inner = self.inner.lock().expect("RuntimeStatsColl mutex poisoned");
            inner.get_root(plan_id)?.clone()
        };
        let text = stats.lock().expect("RootRuntimeStats mutex poisoned").string();
        (!text.is_empty()).then_some(text)
    }

    /// The registered group stats' texts of one plan, joined.
    pub fn root_group_runtime_info(&self, plan_id: i64) -> Option<String> {
        let stats = {
            let inner = self.inner.lock().expect("RuntimeStatsColl mutex poisoned");
            inner.get_root(plan_id)?.clone()
        };
        let stats = stats.lock().expect("RootRuntimeStats mutex poisoned");
        let groups: Vec<String> = stats
            .group_rss
            .iter()
            .map(|group| group.string())
            .filter(|text| !text.is_empty())
            .collect();
        (!groups.is_empty()).then(|| groups.join(", "))
    }

    /// Go `CopRuntimeStats.GetActRows` and `String` of one plan.
    pub fn cop_runtime_info(&self, plan_id: i64) -> Option<crate::CopRuntimeInfo> {
        let stats = self.get_cop_stats(plan_id)?;
        let stats = stats.lock().expect("CopRuntimeStats mutex poisoned");
        Some(crate::CopRuntimeInfo {
            act_rows: stats.get_act_rows(),
            info: stats.string(),
        })
    }
}

/// Go `getPlanIDFromExecutionSummary`: parses the plan id off the summary's
/// executor id (the digits after the last `_`).
pub(crate) fn get_plan_id_from_execution_summary(summary: &ExecutorExecutionSummary) -> Option<i64> {
    let executor_id = summary.executor_id.as_deref().unwrap_or_default();
    if executor_id.is_empty() {
        return None;
    }
    executor_id
        .split('_')
        .next_back()
        .and_then(|last| last.parse::<i64>().ok())
}

/// Go `RuntimeStatsWithCommit`: the runtime stats with commit and lock-keys
/// detail.
#[derive(Clone, Debug, Default)]
pub struct RuntimeStatsWithCommit {
    /// Go `RuntimeStatsWithCommit.Commit`.
    pub commit: Option<CommitDetails>,
    /// Go `RuntimeStatsWithCommit.LockKeys`.
    pub lock_keys: Option<Arc<LockKeysDetails>>,
    /// Go `RuntimeStatsWithCommit.SharedLockKeys`.
    pub shared_lock_keys: Option<Arc<LockKeysDetails>>,
    /// Go `RuntimeStatsWithCommit.TxnCnt`.
    pub txn_cnt: i64,
}

impl RuntimeStatsWithCommit {
    /// Go `MergeCommitDetails`: merges the commit details.
    pub fn merge_commit_details(&mut self, detail: Option<&CommitDetails>) {
        let Some(detail) = detail else {
            return;
        };
        match &mut self.commit {
            None => {
                self.commit = Some(detail.clone());
                self.txn_cnt = 1;
            }
            Some(commit) => {
                commit.merge(detail);
                self.txn_cnt += 1;
            }
        }
    }

    /// Go `formatBackoff`: dedupes, sorts, and renders backoff types as
    /// `[a b]`.
    fn format_backoff(buf: &mut String, backoff_types: &[String]) {
        if backoff_types.is_empty() {
            return;
        }
        let mut tp_array: Vec<&String> = Vec::new();
        for tp_str in backoff_types {
            if !tp_array.contains(&tp_str) {
                tp_array.push(tp_str);
            }
        }
        tp_array.sort();
        buf.push('[');
        for (i, tp) in tp_array.iter().enumerate() {
            if i > 0 {
                buf.push(' ');
            }
            buf.push_str(tp);
        }
        buf.push(']');
    }

    /// Go `formatLockKeysDetails`: one `lock_keys`/`shared_lock_keys`
    /// block.
    #[expect(clippy::cast_sign_loss, reason = "Go time.Duration(int64) conversions")]
    fn format_lock_keys_details(
        buf: &mut String,
        label: &str,
        lock_keys: Option<&LockKeysDetails>,
    ) {
        let Some(lock_keys) = lock_keys else {
            return;
        };
        if !buf.is_empty() {
            buf.push_str(", ");
        }
        buf.push_str(label);
        buf.push_str(": {");
        if lock_keys.total_time > StdDuration::ZERO {
            buf.push_str("time:");
            buf.push_str(&format_duration(lock_keys.total_time));
        }
        if lock_keys.region_num > 0 {
            buf.push_str(", region:");
            buf.push_str(&lock_keys.region_num.to_string());
        }
        if lock_keys.lock_keys > 0 {
            buf.push_str(", keys:");
            buf.push_str(&lock_keys.lock_keys.to_string());
        }
        if lock_keys.resolve_lock.resolve_lock_time_ns > 0 {
            buf.push_str(", resolve_lock:");
            buf.push_str(&format_duration(StdDuration::from_nanos(
                lock_keys.resolve_lock.resolve_lock_time_ns as u64,
            )));
        }
        if lock_keys.backoff_time_ns > 0 {
            buf.push_str(", backoff: {time: ");
            buf.push_str(&format_duration(StdDuration::from_nanos(
                lock_keys.backoff_time_ns as u64,
            )));
            if !lock_keys.detail.backoff_types.is_empty() {
                buf.push_str(", type: ");
                Self::format_backoff(buf, &lock_keys.detail.backoff_types);
            }
            buf.push('}');
        }
        if lock_keys.detail.slowest_request_total_time > StdDuration::ZERO {
            buf.push_str(", slowest_rpc: {total: ");
            buf.push_str(&format_seconds_3(
                lock_keys.detail.slowest_request_total_time,
            ));
            buf.push_str("s, region_id: ");
            buf.push_str(&lock_keys.detail.slowest_region.to_string());
            buf.push_str(", store: ");
            buf.push_str(&lock_keys.detail.slowest_store_address);
            buf.push_str(", ");
            buf.push_str(&lock_keys.detail.slowest_exec_details.to_string());
            buf.push('}');
        }
        if lock_keys.lock_rpc_time_ns > 0 {
            buf.push_str(", lock_rpc:");
            buf.push_str(&format_go_duration(StdDuration::from_nanos(
                lock_keys.lock_rpc_time_ns as u64,
            )));
        }
        if lock_keys.lock_rpc_count > 0 {
            buf.push_str(", rpc_count:");
            buf.push_str(&lock_keys.lock_rpc_count.to_string());
        }
        if lock_keys.retry_count > 0 {
            buf.push_str(", retry_count:");
            buf.push_str(&lock_keys.retry_count.to_string());
        }
        buf.push('}');
    }
}

impl RuntimeStats for RuntimeStatsWithCommit {
    #[expect(clippy::cast_sign_loss, reason = "Go time.Duration(int64) conversions")]
    fn string(&self) -> String {
        let mut buf = String::with_capacity(32);
        if let Some(commit) = &self.commit {
            buf.push_str("commit_txn: {");
            // Only print out when there are more than 1 transaction.
            if self.txn_cnt > 1 {
                buf.push_str("count: ");
                buf.push_str(&self.txn_cnt.to_string());
                buf.push_str(", ");
            }
            if commit.prewrite_time > StdDuration::ZERO {
                buf.push_str("prewrite:");
                buf.push_str(&format_duration(commit.prewrite_time));
            }
            if commit.wait_prewrite_binlog_time > StdDuration::ZERO {
                buf.push_str(", wait_prewrite_binlog:");
                buf.push_str(&format_duration(commit.wait_prewrite_binlog_time));
            }
            if commit.get_commit_ts_time > StdDuration::ZERO {
                buf.push_str(", get_commit_ts:");
                buf.push_str(&format_duration(commit.get_commit_ts_time));
            }
            if commit.commit_time > StdDuration::ZERO {
                buf.push_str(", commit:");
                buf.push_str(&format_duration(commit.commit_time));
            }
            // Go takes commit.Mu here; the guarded fields are flattened.
            let commit_backoff_time = commit.detail.commit_backoff_time_ns;
            if commit_backoff_time > 0 {
                buf.push_str(", backoff: {time: ");
                buf.push_str(&format_duration(StdDuration::from_nanos(
                    commit_backoff_time as u64,
                )));
                if !commit.detail.prewrite_backoff_types.is_empty() {
                    buf.push_str(", prewrite type: ");
                    Self::format_backoff(&mut buf, &commit.detail.prewrite_backoff_types);
                }
                if !commit.detail.commit_backoff_types.is_empty() {
                    buf.push_str(", commit type: ");
                    Self::format_backoff(&mut buf, &commit.detail.commit_backoff_types);
                }
                buf.push('}');
            }
            if commit.detail.slowest_prewrite.request_total_time > StdDuration::ZERO {
                buf.push_str(", slowest_prewrite_rpc: {total: ");
                buf.push_str(&format_seconds_3(
                    commit.detail.slowest_prewrite.request_total_time,
                ));
                buf.push_str("s, region_id: ");
                buf.push_str(&commit.detail.slowest_prewrite.region.to_string());
                buf.push_str(", store: ");
                buf.push_str(&commit.detail.slowest_prewrite.store_address);
                buf.push_str(", ");
                buf.push_str(&commit.detail.slowest_prewrite.exec_details.to_string());
                buf.push('}');
            }
            if commit.detail.commit_primary.request_total_time > StdDuration::ZERO {
                buf.push_str(", commit_primary_rpc: {total: ");
                buf.push_str(&format_seconds_3(
                    commit.detail.commit_primary.request_total_time,
                ));
                buf.push_str("s, region_id: ");
                buf.push_str(&commit.detail.commit_primary.region.to_string());
                buf.push_str(", store: ");
                buf.push_str(&commit.detail.commit_primary.store_address);
                buf.push_str(", ");
                buf.push_str(&commit.detail.commit_primary.exec_details.to_string());
                buf.push('}');
            }
            if commit.resolve_lock.resolve_lock_time_ns > 0 {
                buf.push_str(", resolve_lock: ");
                buf.push_str(&format_duration(StdDuration::from_nanos(
                    commit.resolve_lock.resolve_lock_time_ns as u64,
                )));
            }
            if commit.prewrite_region_num > 0 {
                buf.push_str(", region_num:");
                buf.push_str(&commit.prewrite_region_num.to_string());
            }
            if commit.write_keys > 0 {
                buf.push_str(", write_keys:");
                buf.push_str(&commit.write_keys.to_string());
            }
            if commit.write_size > 0 {
                buf.push_str(", write_byte:");
                buf.push_str(&commit.write_size.to_string());
            }
            if commit.transaction_retry > 0 {
                buf.push_str(", txn_retry:");
                buf.push_str(&commit.transaction_retry.to_string());
            }
            buf.push('}');
        }
        Self::format_lock_keys_details(&mut buf, "lock_keys", self.lock_keys.as_deref());
        Self::format_lock_keys_details(
            &mut buf,
            "shared_lock_keys",
            self.shared_lock_keys.as_deref(),
        );
        buf
    }

    fn merge(&mut self, other: &dyn RuntimeStats) {
        let Some(tmp) = other.as_any().downcast_ref::<RuntimeStatsWithCommit>() else {
            return;
        };
        self.txn_cnt += tmp.txn_cnt;
        if let Some(src) = &tmp.commit {
            self.commit
                .get_or_insert_with(CommitDetails::default)
                .merge(src);
        }
        if let Some(src) = &tmp.lock_keys {
            match &mut self.lock_keys {
                Some(existing) => Arc::make_mut(existing).merge(src),
                None => self.lock_keys = Some(Arc::clone(src)),
            }
        }
        if let Some(src) = &tmp.shared_lock_keys {
            match &mut self.shared_lock_keys {
                Some(existing) => Arc::make_mut(existing).merge(src),
                None => self.shared_lock_keys = Some(Arc::clone(src)),
            }
        }
    }

    fn clone_box(&self) -> Box<dyn RuntimeStats> {
        Box::new(self.clone())
    }

    fn tp(&self) -> i32 {
        TP_RUNTIME_STATS_WITH_COMMIT
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec_details::{ReqDetailInfo, ResolveLockDetail, TiKVExecDetails, WriteDetail};

    #[test]
    fn executor_runtime_source_shares_go_basic_stats_with_statement_collector() {
        let collector = RuntimeStatsColl::new(None);
        let stats = collector
            .get_basic_runtime_stats(17, true)
            .expect("executor registration creates Go basic stats");
        stats.record_open(StdDuration::from_nanos(2));
        stats.record(StdDuration::from_nanos(3), 4);
        stats.record_close(StdDuration::from_nanos(5));

        let basic = collector
            .get_basic_runtime_stats(17, false)
            .expect("registered basic stats remain in the collector");
        assert_eq!(basic.get_act_rows(), 4);
        assert_eq!(basic.get_time(), 10);
        assert_eq!(
            collector.get_root_stats(17).lock().unwrap().string(),
            "time:10ns, open:2ns, close:5ns, loops:1"
        );
    }

    /// Go `mockExecutorExecutionSummary`.
    fn mock_executor_execution_summary(
        time_processed_ns: u64,
        num_produced_rows: u64,
        num_iterations: u64,
    ) -> ExecutorExecutionSummary {
        ExecutorExecutionSummary {
            time_processed_ns: Some(time_processed_ns),
            num_produced_rows: Some(num_produced_rows),
            num_iterations: Some(num_iterations),
            ..ExecutorExecutionSummary::default()
        }
    }

    #[test]
    fn rendering_processes_the_digest_and_keeps_later_samples() {
        let stats = RuntimeStatsColl::new(None);
        for index in 0..MAX_DETAILS_NUMS_FOR_ONE_QUERY {
            stats.record_one_cop_task(
                1,
                StoreType::TiKv,
                &mock_executor_execution_summary(index as u64 + 1, 1, 1),
            );
        }
        let pending_samples = || {
            let stats = stats.get_cop_stats(1).unwrap();
            let stats = stats.lock().unwrap();
            let samples = stats.stats.proc_times.lock_samples();
            samples.dt.as_ref().unwrap().unprocessed.len()
        };
        assert_eq!(pending_samples(), MAX_DETAILS_NUMS_FOR_ONE_QUERY);
        let first = stats.cop_runtime_info(1).unwrap();
        assert_eq!(stats.cop_runtime_info(1).unwrap(), first);
        assert_eq!(pending_samples(), 0);

        stats.record_one_cop_task(
            1,
            StoreType::TiKv,
            &mock_executor_execution_summary(20_000, 1, 1),
        );
        assert_eq!(pending_samples(), 1);
        let updated = stats.cop_runtime_info(1).unwrap();
        assert_eq!(updated.act_rows, first.act_rows + 1);
        assert!(updated.info.contains("proc max:20µs"));
        assert_eq!(pending_samples(), 0);
    }

    /// Port of Go `TestCopRuntimeStats` (`execdetails_test.go`), expected
    /// strings byte for byte.
    // Go `TestRootRuntimeStats` "index join range rows".
    #[test]
    fn index_join_range_rows() {
        let coll = RuntimeStatsColl::new(None);
        coll.record_index_join_range_rows(1, 3);
        coll.record_index_join_range_rows(1, 5);
        assert_eq!(coll.get_index_join_range_rows(1), 8);
        assert_eq!(coll.get_index_join_range_rows(2), 0);
        coll.record_index_join_range_rows(1, i64::MAX as usize);
        assert_eq!(coll.get_index_join_range_rows(1), -1);
        coll.record_index_join_range_rows(1, 1);
        assert_eq!(coll.get_index_join_range_rows(1), -1);
        coll.reset();
        assert_eq!(coll.get_index_join_range_rows(1), 0);
        coll.record_index_join_range_rows(1, 3);
        assert_eq!(RuntimeStatsColl::new(Some(coll)).get_index_join_range_rows(1), 0);
    }

    #[test]
    fn cop_runtime_stats() {
        let stats = RuntimeStatsColl::new(None);
        let table_scan_id = 1;
        let agg_id = 2;
        let table_reader_id = 3;
        stats.record_one_cop_task(
            table_scan_id,
            StoreType::TiKv,
            &mock_executor_execution_summary(1, 1, 1),
        );
        stats.record_one_cop_task(
            table_scan_id,
            StoreType::TiKv,
            &mock_executor_execution_summary(2, 2, 2),
        );
        stats.record_one_cop_task(
            agg_id,
            StoreType::TiKv,
            &mock_executor_execution_summary(3, 3, 3),
        );
        stats.record_one_cop_task(
            agg_id,
            StoreType::TiKv,
            &mock_executor_execution_summary(4, 4, 4),
        );
        let scan_detail = CopScanDetail {
            total_keys: 15,
            processed_keys: 10,
            rocksdb_delete_skipped_count: 5,
            rocksdb_key_skipped_count: 1,
            rocksdb_block_cache_hit_count: 10,
            rocksdb_block_read_count: 20,
            rocksdb_block_read_bytes: 100,
            processed_keys_size: 10,
            ..ScanDetail::default()
        };
        stats.record_cop_stats(
            table_scan_id,
            StoreType::TiKv,
            Some(&scan_detail),
            CopTimeDetail::default(),
            None,
            None,
        );
        assert!(stats.exists_cop_stats(table_scan_id));

        let cop = stats.get_cop_stats(table_scan_id).unwrap();
        let mut cop = cop.lock().expect("CopRuntimeStats mutex poisoned");
        let expected = "tikv_task:{proc max:2ns, min:1ns, avg: 1ns, p80:2ns, p95:2ns, iters:3, tasks:2}, \
            scan_detail: {total_process_keys: 10, total_process_keys_size: 10, total_keys: 15, rocksdb: {delete_skipped_count: 5, key_skipped_count: 1, block: {cache_hit_count: 10, read_count: 20, read_byte: 100 Bytes}}}";
        assert_eq!(expected, cop.string());

        assert_eq!("time:3ns, loops:3", cop.stats.string());
        assert_eq!(
            "tikv_task:{proc max:4ns, min:3ns, avg: 3ns, p80:4ns, p95:4ns, iters:7, tasks:2}",
            stats
                .get_cop_stats(agg_id)
                .unwrap()
                .lock()
                .expect("CopRuntimeStats mutex poisoned")
                .string()
        );

        let root_stats = stats.get_root_stats(table_reader_id);
        let _ = root_stats;
        assert!(stats.exists_root_stats(table_reader_id));

        cop.scan_detail.processed_keys = 0;
        cop.scan_detail.processed_keys_size = 0;
        cop.scan_detail.rocksdb_key_skipped_count = 0;
        cop.scan_detail.rocksdb_block_read_count = 0;
        // Print all fields even though the value of some fields is 0.
        let s = "tikv_task:{proc max:2ns, min:1ns, avg: 1ns, p80:2ns, p95:2ns, iters:3, tasks:2}, scan_detail: {total_keys: 15, rocksdb: {delete_skipped_count: 5, block: {cache_hit_count: 10, read_byte: 100 Bytes}}}";
        assert_eq!(s, cop.string());
        let zero_scan_detail = CopScanDetail::default();
        let zero_cop_stats = CopRuntimeStats::default();
        assert_eq!("", zero_scan_detail.to_string());
        assert_eq!("", CopTimeDetail::default().to_string());
        assert_eq!("", zero_cop_stats.string());

        // checked summary rows and coverage
        {
            let coverage = RuntimeStatsColl::new(None);
            coverage.record_expected_cop_response_summaries(&[agg_id]);
            coverage.record_expected_cop_response_summaries(&[agg_id]);
            assert!(!coverage.get_cop_rows_snapshot(agg_id).observed());
            coverage.record_one_cop_task(agg_id, StoreType::TiKv, &mock_executor_execution_summary(1, 0, 1));
            let snapshot = coverage.get_cop_rows_snapshot(agg_id);
            assert_eq!(snapshot.observed_summaries, 1);
            assert_eq!(snapshot.expected_summaries, 2);
            assert!(snapshot.observed());
            assert!(!snapshot.complete());

            coverage.record_one_cop_task(agg_id, StoreType::TiKv, &mock_executor_execution_summary(1, 0, 1));
            let snapshot = coverage.get_cop_rows_snapshot(agg_id);
            assert!(snapshot.observed());
            assert!(snapshot.complete());
            assert_eq!(snapshot.rows, 0);

            coverage.record_expected_cop_response_summaries(&[agg_id]);
            coverage.record_one_cop_task(agg_id, StoreType::TiKv, &mock_executor_execution_summary(1, 7, 1));
            let snapshot = coverage.get_cop_rows_snapshot(agg_id);
            assert!(snapshot.complete());
            assert_eq!(snapshot.rows, 7);
            assert_eq!(snapshot.observed_summaries, 3);
        }

        // reported scan bytes
        for counts in [[10, 2, 6], [10, 0, 0], [0, 0, 0]] {
            assert_eq!(super::estimate_scan_bytes(counts[0], counts[1], counts[2], 123), Some(123.0));
        }
        assert_eq!(super::estimate_scan_bytes(10, 2, 6, -1), None);

        let first_estimate = super::estimate_scan_bytes(10, 1, 100, 0).unwrap();
        let second_estimate = super::estimate_scan_bytes(9, 9, 9, 0).unwrap();
        assert_eq!(super::estimate_scan_bytes(10, 0, 0, 0), Some(0.0));
        assert_eq!(super::estimate_scan_bytes(10, 0, 1, 0), None);
        stats.record_analyze_scan_bytes(table_reader_id, first_estimate);
        stats.record_analyze_scan_bytes(table_reader_id, second_estimate);
        let total_estimate = stats.get_analyze_scan_bytes(table_reader_id).unwrap();
        assert!((total_estimate - 1009.0).abs() < 1e-9);
        assert_eq!(stats.get_analyze_scan_bytes(999), None);
    }

    /// Port of Go `TestCopRuntimeStats2` (`execdetails_test.go`): the
    /// digest path past `MaxDetailsNumsForOneQuery`, expected string byte
    /// for byte.
    #[test]
    fn cop_runtime_stats2() {
        let stats = RuntimeStatsColl::new(None);
        let table_scan_id = 1;
        let scan_detail = CopScanDetail {
            total_keys: 15,
            processed_keys: 10,
            rocksdb_delete_skipped_count: 5,
            rocksdb_key_skipped_count: 1,
            rocksdb_block_cache_hit_count: 10,
            rocksdb_block_read_count: 20,
            rocksdb_block_read_bytes: 100,
            processed_keys_size: 10,
            ..ScanDetail::default()
        };
        let time_detail = CopTimeDetail {
            process_time: StdDuration::from_millis(10),
            wait_time: StdDuration::from_millis(30),
            total_rpc_wall_time: StdDuration::from_millis(50),
            suspend_time: StdDuration::from_millis(20),
            kv_read_wall_time: StdDuration::from_millis(5),
            ..TimeDetail::default()
        };
        stats.record_cop_stats(
            table_scan_id,
            StoreType::TiKv,
            Some(&scan_detail),
            CopTimeDetail::default(),
            None,
            None,
        );
        for _ in 0..1005 {
            stats.record_cop_stats(
                table_scan_id,
                StoreType::TiKv,
                Some(&scan_detail),
                time_detail.clone(),
                None,
                Some(&mock_executor_execution_summary(2, 2, 2)),
            );
        }

        let cop = stats.get_cop_stats(table_scan_id).unwrap();
        let cop = cop.lock().expect("CopRuntimeStats mutex poisoned");
        let expected = "tikv_task:{proc max:2ns, min:2ns, avg: 2ns, p80:2ns, p95:2ns, iters:2010, tasks:1005}, \
            scan_detail: {total_process_keys: 10060, total_process_keys_size: 10060, total_keys: 15090, \
            rocksdb: {delete_skipped_count: 5030, key_skipped_count: 1006, \
            block: {cache_hit_count: 10060, read_count: 20120, read_byte: 98.2 KB}}}, \
            time_detail: {total_process_time: 10.1s, total_suspend_time: 20.1s, total_wait_time: 30.2s, \
            total_kv_read_wall_time: 5.03s, tikv_wall_time: 50.3s}";
        assert_eq!(expected, cop.string());
        assert_eq!(expected, cop.string());
    }

    /// Port of Go `TestRuntimeStatsWithCommit` (`execdetails_test.go`).
    ///
    /// Divergence from the Go literal, in the commit fixture only: the
    /// reused [`crate::exec_details::TimeDetail`]/[`WriteDetail`] carry
    /// Port of Go `TestRuntimeStatsWithCommit` (`execdetails_test.go`).
    #[test]
    fn runtime_stats_with_commit() {
        let commit_detail = CommitDetails {
            get_commit_ts_time: StdDuration::from_secs(1),
            prewrite_time: StdDuration::from_secs(1),
            commit_time: StdDuration::from_secs(1),
            detail: crate::exec_details::CommitDetailsInner {
                commit_backoff_time_ns: 1_000_000_000,
                prewrite_backoff_types: vec![
                    "backoff1".to_owned(),
                    "backoff2".to_owned(),
                    "backoff1".to_owned(),
                ],
                commit_backoff_types: vec![],
                slowest_prewrite: ReqDetailInfo {
                    request_total_time: StdDuration::from_secs(1),
                    region: 1000,
                    store_address: "tikv-1:20160".to_owned(),
                    exec_details: TiKVExecDetails {
                        time_detail: Some(Arc::new(TimeDetail {
                            total_rpc_wall_time: StdDuration::from_millis(500),
                            kv_grpc_wait_time: StdDuration::from_millis(100),
                            kv_grpc_process_time: StdDuration::from_millis(200),
                            ..TimeDetail::default()
                        })),
                        scan_detail: Some(Arc::new(ScanDetail {
                            processed_keys: 10,
                            total_keys: 100,
                            rocksdb_delete_skipped_count: 1,
                            rocksdb_key_skipped_count: 1,
                            rocksdb_block_cache_hit_count: 1,
                            rocksdb_block_read_count: 1,
                            rocksdb_block_read_bytes: 100,
                            rocksdb_block_read_duration: StdDuration::from_millis(20),
                            ..ScanDetail::default()
                        })),
                        write_detail: Some(Arc::new(WriteDetail {
                            store_batch_wait_duration: StdDuration::from_micros(10),
                            propose_send_wait_duration: StdDuration::from_micros(20),
                            persist_log_duration: StdDuration::from_micros(30),
                            raft_db_write_leader_wait_duration: StdDuration::from_micros(40),
                            raft_db_sync_log_duration: StdDuration::from_micros(45),
                            raft_db_write_memtable_duration: StdDuration::from_micros(50),
                            commit_log_duration: StdDuration::from_micros(60),
                            apply_batch_wait_duration: StdDuration::from_micros(70),
                            apply_log_duration: StdDuration::from_micros(80),
                            apply_mutex_lock_duration: StdDuration::from_micros(90),
                            apply_write_leader_wait_duration: StdDuration::from_micros(100),
                            apply_write_wal_duration: StdDuration::from_micros(101),
                            apply_write_memtable_duration: StdDuration::from_micros(102),
                            scheduler_process_duration: StdDuration::from_micros(104),
                            scheduler_latch_wait_duration: StdDuration::from_micros(103),
                            scheduler_pessimistic_lock_wait_duration: StdDuration::from_micros(106),
                            scheduler_throttle_duration: StdDuration::from_micros(105),
                            ..WriteDetail::default()
                        })),
                    },
                },
                commit_primary: ReqDetailInfo::default(),
            },
            write_keys: 3,
            write_size: 66,
            prewrite_region_num: 5,
            transaction_retry: 2,
            resolve_lock: ResolveLockDetail {
                resolve_lock_time_ns: 1_000_000_000,
            },
            ..CommitDetails::default()
        };
        let stats = RuntimeStatsWithCommit {
            commit: Some(commit_detail),
            ..RuntimeStatsWithCommit::default()
        };
        let expect = "commit_txn: {prewrite:1s, get_commit_ts:1s, commit:1s, backoff: {time: 1s, prewrite type: [backoff1 backoff2]}, \
            slowest_prewrite_rpc: {total: 1.000s, region_id: 1000, store: tikv-1:20160, \
            time_detail: {tikv_grpc_process_time: 200ms, tikv_grpc_wait_time: 100ms, tikv_wall_time: 500ms}, \
            scan_detail: {total_process_keys: 10, total_keys: 100, rocksdb: {delete_skipped_count: 1, key_skipped_count: 1, \
            block: {cache_hit_count: 1, read_count: 1, read_byte: 100 Bytes, read_time: 20ms}}}, \
            write_detail: {store_batch_wait: 10µs, propose_send_wait: 20µs, persist_log: {total: 30µs, write_leader_wait: 40µs, \
            sync_log: 45µs, write_memtable: 50µs}, commit_log: 60µs, apply_batch_wait: 70µs, apply: {total:80µs, mutex_lock: 90µs, \
            write_leader_wait: 100µs, write_wal: 101µs, write_memtable: 102µs}, scheduler: {process: 104µs, latch_wait: 103µs, pessimistic_lock_wait: 106µs, throttle: 105µs}}}, resolve_lock: 1s, region_num:5, write_keys:3\
            , write_byte:66, txn_retry:2}";
        assert_eq!(expect, stats.string());

        let lock_detail = LockKeysDetails {
            total_time: StdDuration::from_secs(1),
            region_num: 2,
            lock_keys: 10,
            backoff_time_ns: 3_000_000_000,
            detail: crate::exec_details::LockKeysDetailsInner {
                backoff_types: vec![
                    "backoff4".to_owned(),
                    "backoff5".to_owned(),
                    "backoff5".to_owned(),
                ],
                slowest_request_total_time: StdDuration::from_secs(1),
                slowest_region: 1000,
                slowest_store_address: "tikv-1:20160".to_owned(),
                slowest_exec_details: TiKVExecDetails {
                    time_detail: Some(Arc::new(TimeDetail {
                        total_rpc_wall_time: StdDuration::from_millis(500),
                        ..TimeDetail::default()
                    })),
                    scan_detail: Some(Arc::new(ScanDetail {
                        processed_keys: 10,
                        total_keys: 100,
                        rocksdb_delete_skipped_count: 1,
                        rocksdb_key_skipped_count: 1,
                        rocksdb_block_cache_hit_count: 1,
                        rocksdb_block_read_count: 1,
                        rocksdb_block_read_bytes: 100,
                        rocksdb_block_read_duration: StdDuration::from_millis(20),
                        ..ScanDetail::default()
                    })),
                    write_detail: Some(Arc::new(WriteDetail {
                        store_batch_wait_duration: StdDuration::from_micros(10),
                        propose_send_wait_duration: StdDuration::from_micros(20),
                        persist_log_duration: StdDuration::from_micros(30),
                        raft_db_write_leader_wait_duration: StdDuration::from_micros(40),
                        raft_db_sync_log_duration: StdDuration::from_micros(45),
                        raft_db_write_memtable_duration: StdDuration::from_micros(50),
                        commit_log_duration: StdDuration::from_micros(60),
                        apply_batch_wait_duration: StdDuration::from_micros(70),
                        apply_log_duration: StdDuration::from_micros(80),
                        apply_mutex_lock_duration: StdDuration::from_micros(90),
                        apply_write_leader_wait_duration: StdDuration::from_micros(100),
                        apply_write_wal_duration: StdDuration::from_micros(101),
                        apply_write_memtable_duration: StdDuration::from_micros(102),
                        scheduler_process_duration: StdDuration::ZERO,
                        ..WriteDetail::default()
                    })),
                },
            },
            lock_rpc_time_ns: 5_000_000_000,
            lock_rpc_count: 50,
            retry_count: 2,
            resolve_lock: ResolveLockDetail {
                resolve_lock_time_ns: 2_000_000_000,
            },
            ..LockKeysDetails::default()
        };
        let lock_detail = Arc::new(lock_detail);
        let mut stats = RuntimeStatsWithCommit {
            lock_keys: Some(Arc::clone(&lock_detail)),
            ..RuntimeStatsWithCommit::default()
        };
        let expect = "lock_keys: {time:1s, region:2, keys:10, resolve_lock:2s, backoff: {time: 3s, type: [backoff4 backoff5]}, \
            slowest_rpc: {total: 1.000s, region_id: 1000, store: tikv-1:20160, time_detail: {tikv_wall_time: 500ms}, scan_detail: \
            {total_process_keys: 10, total_keys: 100, rocksdb: {delete_skipped_count: 1, key_skipped_count: 1, block: \
            {cache_hit_count: 1, read_count: 1, read_byte: 100 Bytes, read_time: 20ms}}}, write_detail: \
            {store_batch_wait: 10µs, propose_send_wait: 20µs, persist_log: {total: 30µs, write_leader_wait: 40µs, sync_log: 45µs, write_memtable: 50µs}, \
            commit_log: 60µs, apply_batch_wait: 70µs, apply: {total:80µs, mutex_lock: 90µs, write_leader_wait: 100µs, write_wal: 101µs, write_memtable: 102µs}, \
            scheduler: {process: 0s}}}, lock_rpc:5s, rpc_count:50, retry_count:2}";
        assert_eq!(expect, stats.string());

        stats.shared_lock_keys = Some(lock_detail);
        assert_eq!(format!("{expect}, shared_{expect}"), stats.string());

        // Test Clone with SharedLockKeys.
        let cloned = stats.clone_box();
        let cloned_stats = cloned
            .as_any()
            .downcast_ref::<RuntimeStatsWithCommit>()
            .unwrap();
        assert_eq!(stats.string(), cloned_stats.string());
        assert!(cloned_stats.shared_lock_keys.is_some());
        assert_eq!(
            stats.shared_lock_keys.as_ref().unwrap().lock_keys,
            cloned_stats.shared_lock_keys.as_ref().unwrap().lock_keys
        );

        // Test Merge with SharedLockKeys.
        let stats2 = RuntimeStatsWithCommit {
            shared_lock_keys: Some(Arc::new(LockKeysDetails {
                total_time: StdDuration::from_secs(1),
                region_num: 3,
                lock_keys: 5,
                ..LockKeysDetails::default()
            })),
            ..RuntimeStatsWithCommit::default()
        };
        stats.merge(&stats2);
        assert_eq!(5, stats.shared_lock_keys.as_ref().unwrap().region_num);
        assert_eq!(15, stats.shared_lock_keys.as_ref().unwrap().lock_keys);

        // Test Merge into empty SharedLockKeys.
        let mut stats3 = RuntimeStatsWithCommit::default();
        stats3.merge(&stats2);
        assert!(stats3.shared_lock_keys.is_some());
        assert_eq!(3, stats3.shared_lock_keys.as_ref().unwrap().region_num);
        assert_eq!(5, stats3.shared_lock_keys.as_ref().unwrap().lock_keys);
    }

    /// Port of Go `TestRootRuntimeStats` (`execdetails_test.go`), expected
    /// string byte for byte.
    #[test]
    fn root_runtime_stats() {
        let pid = 1;
        let stmt_stats = RuntimeStatsColl::new(None);
        let basic1 = stmt_stats.get_basic_runtime_stats(pid, true).unwrap();
        let basic2 = stmt_stats.get_basic_runtime_stats(pid, true).unwrap();
        basic1.record_open(StdDuration::from_millis(10));
        basic1.record(StdDuration::from_secs(1), 20);
        basic2.record(StdDuration::from_secs(2), 30);
        basic2.record_close(StdDuration::from_millis(100));
        let concurrency = RuntimeStatsWithConcurrencyInfo::default();
        concurrency.set_concurrency_info(vec![ConcurrencyInfo::new("worker", 15)]);
        let commit_detail = CommitDetails {
            get_commit_ts_time: StdDuration::from_secs(1),
            prewrite_time: StdDuration::from_secs(1),
            commit_time: StdDuration::from_secs(1),
            write_keys: 3,
            write_size: 66,
            prewrite_region_num: 5,
            transaction_retry: 2,
            ..CommitDetails::default()
        };
        stmt_stats.register_stats(pid, Box::new(concurrency));
        stmt_stats.register_stats(
            pid,
            Box::new(RuntimeStatsWithCommit {
                commit: Some(commit_detail),
                ..RuntimeStatsWithCommit::default()
            }),
        );
        let stats = stmt_stats.get_root_stats(1);
        let expect = "total_time:3.11s, total_open:10ms, total_close:100ms, loops:2, worker:15, commit_txn: {prewrite:1s, get_commit_ts:1s, commit:1s, region_num:5, write_keys:3, write_byte:66, txn_retry:2}";
        assert_eq!(
            expect,
            stats
                .lock()
                .expect("RootRuntimeStats mutex poisoned")
                .string()
        );

        let rows = stmt_stats.get_root_rows_snapshot(pid);
        assert!(rows.observed());
        assert_eq!(rows.rows, 50);

        // zero versus missing root rows
        {
            let coll = RuntimeStatsColl::new(None);
            let basic = coll.get_basic_runtime_stats(99, true).unwrap();
            assert!(!coll.get_root_rows_snapshot(99).observed());
            basic.set_row_num(0);
            assert!(!coll.get_root_rows_snapshot(99).observed());
            basic.record(StdDuration::ZERO, 0);
            let zero_rows = coll.get_root_rows_snapshot(99);
            assert!(zero_rows.observed());
            assert_eq!(zero_rows.rows, 0);
        }

        // write CPU work snapshot
        {
            let coll = RuntimeStatsColl::new(None);
            assert_eq!(coll.get_root_write_cpu_work(99), None);
            let stats = WriteRuntimeStats::default();
            coll.register_stats(99, Box::new(stats));
            assert_eq!(coll.get_root_write_cpu_work(99), Some(0.0));
            let mut cloned = stats;
            cloned.cpu_work = 6.0;
            assert_eq!(stats.cpu_work, 0.0);
            coll.register_stats(99, Box::new(cloned));
            coll.register_stats(99, Box::new(WriteRuntimeStats { cpu_work: 3.0 }));
            assert_eq!(coll.get_root_write_cpu_work(99), Some(9.0));
            assert!(stats.string().is_empty());
        }

        // joined rows across workers and opens
        {
            let coll = RuntimeStatsColl::new(None);
            assert_eq!(coll.get_root_joined_rows(1), None);
            let first = JoinedRowsRuntimeStats::default();
            coll.register_stats(1, Box::new(first));
            assert_eq!(coll.get_root_joined_rows(1), Some(0));
            let mut second = JoinedRowsRuntimeStats::default();
            second.add_rows(3);
            let cloned = second;
            second.add_rows(2);
            assert_eq!(cloned.rows, 3);
            coll.register_stats(1, Box::new(second));
            coll.register_stats(1, Box::new(cloned));
            coll.register_stats(1, Box::new(JoinedRowsRuntimeStats::default()));
            assert_eq!(coll.get_root_joined_rows(1), Some(8));
            assert!(first.string().is_empty());
            assert_ne!(first.tp(), HashStateRuntimeStats::new().tp());

            let mut overflow = JoinedRowsRuntimeStats { rows: i64::MAX };
            overflow.add_rows(1);
            overflow.add_rows(1);
            assert_eq!(overflow.rows, -1);
            coll.register_stats(1, Box::new(overflow));
            coll.register_stats(1, Box::new(JoinedRowsRuntimeStats { rows: 1 }));
            assert_eq!(coll.get_root_joined_rows(1), Some(-1));
        }

        // accumulated hash construction
        {
            let state = HashStateRuntimeStats::new();
            assert!(!state.hash_state_rows_snapshot().invalid());
            assert_eq!(state.hash_state_rows_snapshot().rows, 0);
            assert!(state.string().is_empty());

            let mut merged = state.clone_box();
            let second = HashStateRuntimeStats::new();
            second.add_rows(3);
            second.add_rows(2);
            merged.merge(&second);
            let merged_rows = |merged: &Box<dyn RuntimeStats>| {
                merged.as_any().downcast_ref::<HashStateRuntimeStats>().unwrap().hash_state_rows_snapshot()
            };
            assert_eq!(merged_rows(&merged).rows, 5);
            assert_eq!(state.hash_state_rows_snapshot().rows, 0, "Clone must not share the counter");

            // A later execution that builds nothing must retain earlier work.
            merged.merge(&HashStateRuntimeStats::new());
            assert_eq!(merged_rows(&merged).rows, 5);
            assert!(!merged_rows(&merged).invalid());

            let concurrent = Arc::new(HashStateRuntimeStats::new());
            let workers: Vec<_> = (0..32)
                .map(|_| {
                    let concurrent = Arc::clone(&concurrent);
                    std::thread::spawn(move || concurrent.add_rows(1))
                })
                .collect();
            for worker in workers {
                worker.join().unwrap();
            }
            assert_eq!(concurrent.hash_state_rows_snapshot().rows, 32);

            // Overflow must stay invalid through further additions and merges.
            concurrent.add_rows(1 << 63);
            concurrent.add_rows(u64::MAX);
            assert!(concurrent.hash_state_rows_snapshot().invalid());
            merged.merge(concurrent.as_ref());
            merged.merge(&second);
            assert!(merged_rows(&merged).invalid());

            let max_rows = HashStateRuntimeStats::new();
            max_rows.add_rows((1 << 63) - 1);
            assert!(!max_rows.hash_state_rows_snapshot().invalid());
            max_rows.add_rows(1);
            assert!(max_rows.hash_state_rows_snapshot().invalid());
        }
    }

    /// Port of Go `TestFormatDurationForExplain` (`execdetails_test.go`):
    /// every case, with the Go `time.ParseDuration` inputs precomputed to
    /// nanoseconds.
    #[test]
    fn format_duration_for_explain() {
        let cases: &[(u64, &str)] = &[
            (0, "0s"),                           // 0s
            (1, "1ns"),                          // 1ns
            (9, "9ns"),                          // 9ns
            (10, "10ns"),                        // 10ns
            (999, "999ns"),                      // 999ns
            (1_000, "1µs"),                      // 1µs
            (1_123, "1.12µs"),                   // 1.123µs
            (1_023, "1.02µs"),                   // 1.023µs
            (1_003, "1µs"),                      // 1.003µs
            (10_456, "10.5µs"),                  // 10.456µs
            (10_956, "11µs"),                    // 10.956µs
            (999_056, "999.1µs"),                // 999.056µs
            (999_988, "1ms"),                    // 999.988µs
            (1_123_000, "1.12ms"),               // 1.123ms
            (1_023_000, "1.02ms"),               // 1.023ms
            (1_003_000, "1ms"),                  // 1.003ms
            (10_456_000, "10.5ms"),              // 10.456ms
            (10_956_000, "11ms"),                // 10.956ms
            (999_056_000, "999.1ms"),            // 999.056ms
            (999_988_000, "1s"),                 // 999.988ms
            (1_123_000_000, "1.12s"),            // 1.123s
            (1_023_000_000, "1.02s"),            // 1.023s
            (1_003_000_000, "1s"),               // 1.003s
            (10_456_000_000, "10.5s"),           // 10.456s
            (10_956_000_000, "11s"),             // 10.956s
            (999_056_000_000, "16m39.1s"),       // 16m39.056s
            (999_988_000_000, "16m40s"),         // 16m39.988s
            (87_399_388_662_000, "24h16m39.4s"), // 24h16m39.388662s
            (9_412_345, "9.41ms"),               // 9.412345ms
            (10_412_345, "10.4ms"),              // 10.412345ms
            (5_999_000_000, "6s"),               // 5.999s
            (100_450, "100.5µs"),                // 100.45µs
        ];
        for (ns, expected) in cases {
            assert_eq!(
                *expected,
                format_duration(StdDuration::from_nanos(*ns)),
                "input: {ns}ns"
            );
        }
    }

}

/// Go `exec.BaseExecutorV2`'s per-operator runtime-stat handle. The physical
/// builder installs one handle on each retained operator only when TiDB's
/// execution-info collector is enabled; the hot `Next` path then updates the
/// shared atomics directly without looking the plan up in a collector map.
pub trait ExecutorRuntimeStats: Send + Sync {
    /// Go `BasicRuntimeStats.RecordOpen`.
    fn record_open(&self, elapsed: std::time::Duration);
    /// Go `BasicRuntimeStats.Record`.
    fn record_next(&self, elapsed: std::time::Duration, rows: i64);
    /// Go `BasicRuntimeStats.RecordClose`.
    fn record_close(&self, elapsed: std::time::Duration);
}

/// Go `RootRuntimeStats.MergeStats` and `GetActRows`, as text.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RootRuntimeStatsParts {
    /// The basic stats' `String()`, when the plan has them.
    pub basic: Option<String>,
    /// Each group's non-empty `String()`, in registration order.
    pub groups: Vec<String>,
    /// Go `RootRuntimeStats.GetActRows`.
    pub act_rows: i64,
}

/// Creates the shared runtime-stat handle for one constructed physical
/// executor, matching Go `RuntimeStatsColl.GetBasicRuntimeStats(id, true)`.
pub trait ExecutorRuntimeStatsSource: std::any::Any + Send + Sync {
    /// Registers one executor for `plan_id` and returns its shared counters.
    fn for_executor(&self, plan_id: i64) -> Option<Arc<dyn ExecutorRuntimeStats>>;

    /// Go `RuntimeStatsColl.GetCopCountAndRows`: the cop tasks and rows
    /// recorded for `plan_id` so far.
    fn get_cop_count_and_rows(&self, _plan_id: i64) -> (i32, i64) {
        (0, 0)
    }

    /// Go `getRuntimeInfo`'s `GetCopStats(explainID)` arm: the rows and
    /// `String()` of the coprocessor stats recorded for `plan_id`, `None`
    /// when no cop task reported for it.
    fn cop_runtime_info(&self, _plan_id: i64) -> Option<crate::CopRuntimeInfo> {
        None
    }

    /// Go `RootRuntimeStats.String()` without its basic stats: the group
    /// stats (a select result's, a join's, ...) registered on `plan_id`,
    /// joined by `, `. `None` when nothing is registered.
    fn root_group_runtime_info(&self, _plan_id: i64) -> Option<String> {
        None
    }

    /// Go `RootRuntimeStats.String()` of `plan_id`: its basic stats, then
    /// its group stats. `None` when nothing is registered on it.
    fn root_runtime_info(&self, _plan_id: i64) -> Option<String> {
        None
    }

    /// Go `RuntimeStatsColl.RegisterStats`: an executor's own stats (a
    /// join's, a reader's, ...), merged into the group of the same kind.
    fn register_stats(&self, _plan_id: i64, _stats: Box<dyn crate::RuntimeStats>) {}

    /// Go `RuntimeStatsColl.RecordOneCopTask`: one cop task's execution
    /// summary, recorded on the plan its executor ID names (`plan_id`
    /// otherwise); returns that plan ID.
    fn record_one_cop_task(
        &self,
        plan_id: i64,
        _store_type: StoreType,
        _summary: &ExecutorExecutionSummary,
    ) -> i64 {
        plan_id
    }

    /// Go `RuntimeStatsColl.RecordTiFlashExecutionSummaries`: one consumed
    /// MPP response's or one task report's raw statement-RU evidence.
    fn record_tiflash_execution_summaries(&self, _plan_ids: &[i64], _summaries: &[ExecutorExecutionSummary]) {}

    /// The statement's `*RuntimeStatsColl` itself, which statement RU reads
    /// its evidence from; `None` for other sources.
    fn runtime_stats_coll(&self) -> Option<&RuntimeStatsColl> {
        None
    }

    /// Go `RuntimeStatsColl.GetPlanActRows`: the rows the root executors of
    /// `plan_id` returned, `None` when the source keeps no root stats.
    fn plan_act_rows(&self, _plan_id: i64) -> Option<i64> {
        None
    }

    /// Go `RootRuntimeStats.MergeStats` and `GetActRows` of `plan_id`, as
    /// `binaryOpFromFlatOp` encodes them; `None` when no root stats exist.
    fn root_runtime_stats_parts(&self, _plan_id: i64) -> Option<RootRuntimeStatsParts> {
        None
    }

    /// Go `RuntimeStatsColl.GetBasicRuntimeStats(planID, true)` for a plan
    /// whose basic stats another executor records (an index lookup's
    /// pushed index plan, `indexScanBasicStats`).
    fn basic_runtime_stats(&self, plan_id: i64) -> Option<Arc<dyn ExecutorRuntimeStats>> {
        self.for_executor(plan_id)
    }
}

impl ExecutorRuntimeStats for BasicRuntimeStats {
    fn record_open(&self, elapsed: std::time::Duration) {
        BasicRuntimeStats::record_open(self, elapsed);
    }

    fn record_next(&self, elapsed: std::time::Duration, rows: i64) {
        BasicRuntimeStats::record(self, elapsed, rows);
    }

    fn record_close(&self, elapsed: std::time::Duration) {
        BasicRuntimeStats::record_close(self, elapsed);
    }
}

impl ExecutorRuntimeStatsSource for RuntimeStatsColl {
    fn get_cop_count_and_rows(&self, plan_id: i64) -> (i32, i64) {
        RuntimeStatsColl::get_cop_count_and_rows(self, plan_id)
    }

    fn record_one_cop_task(
        &self,
        plan_id: i64,
        store_type: StoreType,
        summary: &ExecutorExecutionSummary,
    ) -> i64 {
        RuntimeStatsColl::record_one_cop_task(self, plan_id, store_type, summary)
    }

    fn record_tiflash_execution_summaries(&self, plan_ids: &[i64], summaries: &[ExecutorExecutionSummary]) {
        RuntimeStatsColl::record_tiflash_execution_summaries(self, plan_ids, summaries);
    }

    fn runtime_stats_coll(&self) -> Option<&RuntimeStatsColl> {
        Some(self)
    }

    fn for_executor(&self, plan_id: i64) -> Option<Arc<dyn ExecutorRuntimeStats>> {
        self.get_basic_runtime_stats(plan_id, true)
            .map(|stats| stats as Arc<dyn ExecutorRuntimeStats>)
    }

    fn plan_act_rows(&self, plan_id: i64) -> Option<i64> {
        self.exists_root_stats(plan_id).then(|| self.get_plan_act_rows(plan_id))
    }

    fn root_runtime_stats_parts(&self, plan_id: i64) -> Option<RootRuntimeStatsParts> {
        if !self.exists_root_stats(plan_id) {
            return None;
        }
        let root = self.get_root_stats(plan_id);
        let root = root.lock().expect("RootRuntimeStats mutex poisoned");
        let (basic, groups) = root.merge_stats();
        Some(RootRuntimeStatsParts {
            basic: basic.map(|basic| basic.string()),
            groups: groups
                .iter()
                .map(|group| group.string())
                .filter(|text| !text.is_empty())
                .collect(),
            act_rows: root.get_act_rows(),
        })
    }

    fn register_stats(
        &self,
        plan_id: i64,
        stats: Box<dyn crate::RuntimeStats>,
    ) {
        RuntimeStatsColl::register_stats(
            self, plan_id, stats,
        );
    }

    fn root_runtime_info(&self, plan_id: i64) -> Option<String> {
        RuntimeStatsColl::root_runtime_info(self, plan_id)
    }

    fn root_group_runtime_info(&self, plan_id: i64) -> Option<String> {
        RuntimeStatsColl::root_group_runtime_info(
            self, plan_id,
        )
    }

    fn cop_runtime_info(&self, plan_id: i64) -> Option<crate::CopRuntimeInfo> {
        RuntimeStatsColl::cop_runtime_info(self, plan_id)
    }
}


/// Go `WriteRuntimeStats`: processed DML work for one executor `Open`
/// lifecycle. The executor owns it until `Close` registers it.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct WriteRuntimeStats {
    /// Go `WriteRuntimeStats.CPUWork`.
    pub cpu_work: f64,
}

impl RuntimeStats for WriteRuntimeStats {
    /// Go `WriteRuntimeStats.String`: the typed accounting evidence stays
    /// out of textual execution details.
    fn string(&self) -> String {
        String::new()
    }

    fn merge(&mut self, other: &dyn RuntimeStats) {
        if let Some(other) = other.as_any().downcast_ref::<Self>() {
            self.cpu_work += other.cpu_work;
        }
    }

    fn clone_box(&self) -> Box<dyn RuntimeStats> {
        Box::new(*self)
    }

    fn tp(&self) -> i32 {
        crate::TP_WRITE_RUNTIME_STATS
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Go `JoinedRowsRuntimeStats`: candidate pairs processed before other
/// conditions. Null-extension rows and pairs a semi join short-circuits
/// past are excluded.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct JoinedRowsRuntimeStats {
    /// Go `JoinedRowsRuntimeStats.Rows`; negative is the overflow sentinel.
    pub rows: i64,
}

impl JoinedRowsRuntimeStats {
    /// Go `JoinedRowsRuntimeStats.AddRows`: keeps a negative overflow
    /// sentinel through later updates.
    pub fn add_rows(&mut self, rows: i64) {
        if self.rows < 0 || rows < 0 || rows > i64::MAX - self.rows {
            self.rows = -1;
            return;
        }
        self.rows += rows;
    }
}

impl RuntimeStats for JoinedRowsRuntimeStats {
    /// Go `JoinedRowsRuntimeStats.String`: accounting evidence stays out of
    /// EXPLAIN runtime-stat rendering.
    fn string(&self) -> String {
        String::new()
    }

    fn merge(&mut self, other: &dyn RuntimeStats) {
        if let Some(other) = other.as_any().downcast_ref::<Self>() {
            self.add_rows(other.rows);
        }
    }

    fn clone_box(&self) -> Box<dyn RuntimeStats> {
        Box::new(*self)
    }

    fn tp(&self) -> i32 {
        crate::TP_JOINED_ROWS_RUNTIME_STATS
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Go `HashStateRowsSnapshot`: a value-only snapshot of entries admitted to
/// lookup/group structures, read after statement teardown.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HashStateRowsSnapshot {
    /// Go `HashStateRowsSnapshot.Rows`.
    pub rows: i64,
}

impl HashStateRowsSnapshot {
    /// Go `HashStateRowsSnapshot.Invalid`: an overflowed row count.
    #[must_use]
    pub fn invalid(&self) -> bool {
        self.rows < 0
    }
}

/// Go `HashStateRuntimeStats`: constructed hash entries for one root
/// executor `Open`; display-neutral, merged across repeated executions.
#[derive(Debug, Default)]
pub struct HashStateRuntimeStats {
    rows: AtomicI64,
}

impl HashStateRuntimeStats {
    /// Go `NewHashStateRuntimeStats`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `HashStateRuntimeStats.AddRows`: records constructed lookup/group
    /// entries, spill/restore rounds included; a negative sentinel keeps
    /// overflow through later updates.
    #[expect(clippy::cast_possible_wrap, clippy::cast_sign_loss, reason = "Go uint64/int64 conversions after the range check")]
    pub fn add_rows(&self, rows: u64) {
        let mut current = self.rows.load(Ordering::SeqCst);
        loop {
            if current < 0 {
                return;
            }
            let next = if rows <= (i64::MAX - current) as u64 { current + rows as i64 } else { -1 };
            match self.rows.compare_exchange(current, next, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => return,
                Err(actual) => current = actual,
            }
        }
    }

    /// Go `HashStateRuntimeStats.HashStateRowsSnapshot`.
    #[must_use]
    pub fn hash_state_rows_snapshot(&self) -> HashStateRowsSnapshot {
        HashStateRowsSnapshot { rows: self.rows.load(Ordering::SeqCst) }
    }
}

impl RuntimeStats for HashStateRuntimeStats {
    /// Go `HashStateRuntimeStats.String`: typed evidence stays out of
    /// EXPLAIN runtime-stat rendering.
    fn string(&self) -> String {
        String::new()
    }

    #[expect(clippy::cast_sign_loss, reason = "Go uint64(snapshot.Rows) of a valid snapshot")]
    fn merge(&mut self, other: &dyn RuntimeStats) {
        if let Some(other) = other.as_any().downcast_ref::<Self>() {
            let snapshot = other.hash_state_rows_snapshot();
            if snapshot.invalid() {
                self.rows.store(-1, Ordering::SeqCst);
            } else {
                self.add_rows(snapshot.rows as u64);
            }
        }
    }

    fn clone_box(&self) -> Box<dyn RuntimeStats> {
        Box::new(Self { rows: AtomicI64::new(self.rows.load(Ordering::SeqCst)) })
    }

    fn tp(&self) -> i32 {
        crate::TP_HASH_STATE_RUNTIME_STATS
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Go `ExplainRURuntimeStats`: per-operator RU values for
/// `EXPLAIN ANALYZE FORMAT='ru'`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct ExplainRuRuntimeStats {
    /// Go `ExplainRURuntimeStats.SelfRU`.
    pub self_ru: f64,
    /// Go `ExplainRURuntimeStats.CumRU`.
    pub cum_ru: f64,
}

impl RuntimeStats for ExplainRuRuntimeStats {
    /// Go `ExplainRURuntimeStats.String`.
    fn string(&self) -> String {
        if self.self_ru == 0.0 && self.cum_ru == 0.0 {
            return String::new();
        }
        format!(
            "selfRU:{}, cumRU:{}",
            tidb_goruntime::go_strconv::format_float(self.self_ru, b'f', 2, 64),
            tidb_goruntime::go_strconv::format_float(self.cum_ru, b'f', 2, 64)
        )
    }

    fn merge(&mut self, other: &dyn RuntimeStats) {
        if let Some(other) = other.as_any().downcast_ref::<Self>() {
            self.self_ru += other.self_ru;
            self.cum_ru += other.cum_ru;
        }
    }

    fn clone_box(&self) -> Box<dyn RuntimeStats> {
        Box::new(*self)
    }

    fn tp(&self) -> i32 {
        crate::TP_EXPLAIN_RU_RUNTIME_STATS
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Go `RURuntimeStats`: wraps RU v1 details for EXPLAIN output.
#[derive(Debug, Default)]
pub struct RuRuntimeStats {
    /// Go's embedded `*util.RUDetails`.
    pub ru_details: Option<tikv_client::RuDetails>,
}

impl RuRuntimeStats {
    /// Go `RURuntimeStats.String`.
    #[must_use]
    pub fn string(&self) -> String {
        let Some(details) = &self.ru_details else {
            return String::new();
        };
        format!(
            "RU:{}",
            tidb_goruntime::go_strconv::format_float(details.read_ru() + details.write_ru(), b'f', 2, 64)
        )
    }

    /// Go `RURuntimeStats.Clone`.
    #[must_use]
    pub fn clone_stats(&self) -> Self {
        Self { ru_details: self.ru_details.as_ref().map(tikv_client::RuDetails::cloned) }
    }

    /// Go `RURuntimeStats.Merge`.
    pub fn merge(&mut self, other: &Self) {
        match (&self.ru_details, &other.ru_details) {
            (Some(details), Some(other)) => details.merge(other),
            (None, Some(other)) => self.ru_details = Some(other.cloned()),
            _ => {}
        }
    }
}

#[cfg(test)]
mod ru_runtime_stats_tests {
    use super::RuRuntimeStats;

    // Go TestRURuntimeStatsStringV1.
    #[test]
    fn test_ru_runtime_stats_string_v1() {
        let stats = RuRuntimeStats {
            ru_details: Some(tikv_client::RuDetails::new_with(10.5, 20.3, std::time::Duration::ZERO)),
        };
        // v1: shows RRU + WRU
        assert_eq!(stats.string(), "RU:30.80");
    }

    // Go TestRURuntimeStatsStringV1NilDetails.
    #[test]
    fn test_ru_runtime_stats_string_v1_nil_details() {
        let stats = RuRuntimeStats::default();
        // v1 with nil RUDetails returns empty
        assert_eq!(stats.string(), "");
    }

    #[test]
    fn test_merge_percentile_preserves_extreme_addrs_and_tie_breaking() {
        use super::{DurationWithAddr, Percentile};

        // Non-empty self merged with p2 having strictly smaller min and larger max
        // must preserve p2's store addresses (not overwrite them with empty addr from values).
        let mut p1 = Percentile::<DurationWithAddr>::default();
        p1.add_duration_with_addr(100, "store-a");
        p1.add_duration_with_addr(200, "store-b");

        let mut p2 = Percentile::<DurationWithAddr>::default();
        p2.add_duration_with_addr(50, "store-min");
        p2.add_duration_with_addr(300, "store-max");

        p1.merge_percentile(&p2);
        assert_eq!(p1.get_min().d, 50);
        assert_eq!(p1.get_min().addr, "store-min");
        assert_eq!(p1.get_max().d, 300);
        assert_eq!(p1.get_max().addr, "store-max");

        // Tie case keeps self's existing min/max addresses.
        let mut p3 = Percentile::<DurationWithAddr>::default();
        p3.add_duration_with_addr(100, "store-a");
        p3.add_duration_with_addr(200, "store-b");

        let mut p4 = Percentile::<DurationWithAddr>::default();
        p4.add_duration_with_addr(100, "store-c");
        p4.add_duration_with_addr(200, "store-d");

        p3.merge_percentile(&p4);
        assert_eq!(p3.get_min().d, 100);
        assert_eq!(p3.get_min().addr, "store-a");
        assert_eq!(p3.get_max().d, 200);
        assert_eq!(p3.get_max().addr, "store-b");

        // Empty self takes p2's min/max addresses.
        let mut p5 = Percentile::<DurationWithAddr>::default();
        p5.merge_percentile(&p2);
        assert_eq!(p5.get_min().d, 50);
        assert_eq!(p5.get_min().addr, "store-min");
        assert_eq!(p5.get_max().d, 300);
        assert_eq!(p5.get_max().addr, "store-max");
    }

    #[test]
    fn test_recycle_root_blocks_basic_reuse_when_weak_ref_exists() {
        use std::sync::Arc;
        use super::RuntimeStatsColl;

        let coll = RuntimeStatsColl::new(None);
        let basic1 = coll.get_basic_runtime_stats(1, true).unwrap();
        basic1.record(std::time::Duration::from_nanos(10), 5);
        let weak = Arc::downgrade(&basic1);
        drop(basic1);

        // Weak handle prevents recycling basic1 into spare_basics.
        coll.reset();
        assert!(
            weak.upgrade().is_none(),
            "downgraded Weak<BasicRuntimeStats> must not upgrade into recycled stats"
        );

        let basic2 = coll.get_basic_runtime_stats(1, true).unwrap();
        assert!(weak.upgrade().is_none());
        let ptr2 = Arc::as_ptr(&basic2);
        drop(basic2);

        // Without any Weak or extra strong handle, basic2 is recycled cleanly.
        coll.reset();
        let basic3 = coll.get_basic_runtime_stats(1, true).unwrap();
        assert_eq!(Arc::as_ptr(&basic3), ptr2);
    }
}
