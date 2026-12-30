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

//! Choosing which of a table's rows `ANALYZE TABLE` builds its histograms
//! from, and counting the facts that are true of *every* row while doing it.
//! From `pkg/statistics/row_sampler.go`.
//!
//! # Two samplers, and which one runs
//!
//! Go's `NewRowSampleCollector` picks between them by which knob the
//! statement set (`row_sampler.go:135`):
//!
//! * `WITH n SAMPLES` -> the **reservoir** collector, A-Res over a min-heap
//!   keyed on a per-row random weight, keeping the `n` largest;
//! * otherwise -> the **Bernoulli** collector, which keeps each row
//!   independently with probability `sample_rate`.
//!
//! Analyze v2's default is the Bernoulli one, because `AnalyzeOptionDefault`
//! sets `AnalyzeOptNumSamples` to `0` and lets the rate be derived from the
//! table's row count ([`get_adjusted_sample_rate`]). Both are ported, because
//! `WITH n SAMPLES` is a statement a user writes.
//!
//! # What is counted over every row, not every sample
//!
//! `count`, `null_count`, `total_sizes` and the FM sketches are accumulated
//! in `collectColumns`, which runs *before* the sampling decision
//! (`row_sampler.go:206`). That is the difference between an NDV that
//! describes the table and one that describes the sample, and getting it
//! backwards would understate every column's distinct-value count by exactly
//! the sample rate.
//!
//! # The memory bound
//!
//! Neither sampler bounds its kept rows by memory on its own: the reservoir
//! is bounded by `WITH n SAMPLES`, and the Bernoulli one only by
//! `sample_rate * table_rows`, so `WITH 1.0 SAMPLERATE` on a large table
//! materialises every row. Go bounds it the same way for both, from the
//! outside: the analyze executors consume every sample item into
//! `GlobalAnalyzeMemoryTracker`, whose limit is `tidb_mem_quota_analyze`
//! (`pkg/executor/select.go:141`). Exceeding it aborts the statement --
//! `globalPanicOnExceed` panics and `getAnalyzePanicErr` turns that into
//! `errAnalyzeOOM` -- rather than quietly sampling less, because a silently
//! smaller sample is a wrong histogram. [`RowSampleCollector::from_proto`]
//! consumes into that tracker as Go's `FromProto` does; the collector itself
//! holds no bound, and Go's default (`-1`) is no bound at all.
//!
//! # Slots, and why they are not just columns
//!
//! Go's collector counts one slot per analyzed column *plus* one per
//! multi-column "column group" -- which is how a composite index gets an NDV
//! over its whole key rather than over each column separately
//! (`collectColumnGroups`). A single-column group is deliberately skipped and
//! its facts copied from the column afterwards, because they are the same
//! facts. This type owns the slots; deciding what a slot means is the
//! caller's, exactly as it is `analyze_col_sampling.go`'s.

use tidb_goruntime::go_heap;
use std::ops::Range;

use tidb_datatype::{CollationCollator, Datum, EvalType, FieldType, SessionTimeZone};
use tidb_kv::Handle;
use tidb_fastrand as fastrand;
use tidb_murmur3::{sum64, Hasher128};
use tidb_tablecodec::TableRowError;

use crate::fmsketch::{FmSketch, MAX_SKETCH_SIZE};
use crate::{fm_sketch_from_proto, fm_sketch_to_proto, FmSketchProto};

/// Go `config.DefRowsForSampleRate`: roughly how many rows an `ANALYZE` aims
/// to look at.
pub const DEF_ROWS_FOR_SAMPLE_RATE: f64 = 110_000.0;

/// One scanned row: Go `RowSampleBuilder.Collect`'s `newCols`, `datums` and
/// `sizes`, as ranges of one reused buffer. `None` is NULL.
#[derive(Default)]
struct EncodedRow {
    bytes: Vec<u8>,
    /// Each column's `tablecodec.EncodeValue` bytes, which a sample keeps and
    /// whose length is the column's size.
    original: Vec<Option<Range<usize>>>,
    /// What the FM sketch hashes: `codec.EncodeValue` of the bytes datum that
    /// holds the encoded value, or a string's encoded collation key.
    keyed: Vec<Option<Range<usize>>>,
}

impl EncodedRow {
    fn encode(
        &mut self,
        columns: &[Datum],
        cols_field_type: &[FieldType],
        time_zone: &SessionTimeZone,
    ) -> Result<(), TableRowError> {
        self.bytes.clear();
        self.original.clear();
        self.keyed.clear();
        for (value, field_type) in columns.iter().zip(cols_field_type) {
            if value.is_null() {
                self.original.push(None);
                self.keyed.push(None);
                continue;
            }
            let original = self.append(value, time_zone)?;
            let mut key = original.clone();
            if field_type.eval_type() == EvalType::String {
                let collation_key = field_type.collation().immutable_key(value.go_bytes());
                key = self.append(&Datum::Bytes(collation_key.into_owned()), time_zone)?;
            }
            let start = self.bytes.len();
            self.bytes.push(tidb_codec::COMPACT_BYTES_FLAG);
            tidb_codec::encode_varint(&mut self.bytes, key.len() as i64);
            self.bytes.extend_from_within(key);
            self.original.push(Some(original));
            self.keyed.push(Some(start..self.bytes.len()));
        }
        Ok(())
    }

    fn append(&mut self, value: &Datum, time_zone: &SessionTimeZone) -> Result<Range<usize>, TableRowError> {
        let start = self.bytes.len();
        self.bytes.extend_from_slice(&tidb_tablecodec::encode_value(Some(time_zone), value)?);
        Ok(start..self.bytes.len())
    }

    /// Go `sizes[i] - 1`: the encoded length without the flag byte.
    fn size(&self, column: usize) -> i64 {
        self.original[column].as_ref().map_or(0, |range| range.len() as i64 - 1)
    }

    fn keyed(&self, column: usize) -> &[u8] {
        match &self.keyed[column] {
            Some(range) => &self.bytes[range.clone()],
            None => &[tidb_codec::NIL_FLAG],
        }
    }

    /// The sample row, Go `newCols`.
    fn to_columns(&self) -> Vec<Datum> {
        self.original
            .iter()
            .map(|range| match range {
                Some(range) => Datum::Bytes(self.bytes[range.clone()].to_vec()),
                None => Datum::Null,
            })
            .collect()
    }
}

/// Go `RowSampleBuilder`: reads a record set into a [`RowSampleCollector`]
/// with one slot per column and then one per column group.
pub struct RowSampleBuilder<'a, R> {
    pub rng: R,
    /// Go `ColsFieldType`, and with it `Collators`.
    pub cols_field_type: &'a [FieldType],
    /// Go `Sc.TimeZone()`.
    pub time_zone: &'a SessionTimeZone,
    /// Go `ColGroups`: the column offsets of every group.
    pub col_groups: &'a [&'a [i64]],
    /// Go `MaxSampleSize` and `SampleRate`.
    pub policy: SamplePolicy,
    /// Go `MaxFMSketchSize`.
    pub max_fm_sketch_size: usize,
}

impl<R: RowSampleRng> RowSampleBuilder<'_, R> {
    /// Go `Collect`: maintains the null count, FM sketch and data size of each
    /// column and column group, and samples the rows. `record_set` hands every
    /// row's decoded values to the function it is given; Go's hands them over
    /// encoded and decodes the strings again for their collation keys.
    pub fn collect<E: From<TableRowError>>(
        mut self,
        record_set: impl FnOnce(&mut dyn FnMut(&[Datum]) -> Result<(), E>) -> Result<(), E>,
    ) -> Result<RowSampleCollector, E> {
        let col_len = self.cols_field_type.len();
        let mut collector = RowSampleCollector::with_fm_sketch_size(
            col_len + self.col_groups.len(),
            self.policy,
            self.max_fm_sketch_size,
        );
        let mut row = EncodedRow::default();
        record_set(&mut |columns| {
            row.encode(columns, self.cols_field_type, self.time_zone)?;
            collector.count += 1;
            collector.collect_columns(&row);
            collector.collect_column_groups(&row, self.col_groups);
            collector.sample_row(|| row.to_columns(), &mut self.rng);
            Ok(())
        })?;
        for (i, group) in self.col_groups.iter().enumerate() {
            // A single-column group's facts are its column's, copied once
            // here instead of being maintained row by row.
            let [column] = group else {
                continue;
            };
            let (column, slot) = (*column as usize, col_len + i);
            collector.sketches[slot] = collector.sketches[column].clone();
            collector.null_counts[slot] = collector.null_counts[column];
            collector.total_sizes[slot] = collector.total_sizes[column];
        }
        Ok(collector)
    }
}

/// Which rows to keep, Go's `NewRowSampleCollector` choice.
#[derive(Clone, Copy, Debug)]
pub enum SamplePolicy {
    /// `WITH n SAMPLES`: keep the `n` rows with the largest random weights.
    Reservoir {
        /// Go `MaxSampleSize`.
        max_sample_size: usize,
    },
    /// Keep each row independently with this probability.
    Bernoulli {
        /// Go `SampleRate`, in `[0, 1]`.
        sample_rate: f64,
    },
}

/// The only randomness Go's row samplers consume.
///
/// `RowSampleBuilder.Rng` is caller-owned, so deterministic/distributed
/// callers must be able to provide the same `math/rand.Rand.Int63` stream.
/// The default [`float64`](Self::float64) is Go's exact `Rand.Float64`
/// construction, including its retry when the conversion rounds to `1.0`.
pub trait RowSampleRng {
    /// Returns one non-negative 63-bit word, as Go `Rand.Int63` does.
    fn int63(&mut self) -> i64;

    /// Returns Go `Rand.Float64` from this source's `Int63` stream.
    fn float64(&mut self) -> f64 {
        loop {
            let value = self.int63() as f64 / (1_u64 << 63) as f64;
            if value != 1.0 {
                return value;
            }
        }
    }
}

/// The process's random stream, for a caller without its own.
pub struct GlobalRowSampleRng;

impl RowSampleRng for GlobalRowSampleRng {
    fn int63(&mut self) -> i64 {
        fastrand::uint64_n(1 << 63) as i64
    }
}

impl SamplePolicy {
    /// Go `NewRowSampleCollector`: a positive `WITH n SAMPLES` wins, a
    /// positive rate is the fallback, and neither is Go's `nil` collector.
    #[must_use]
    pub fn new_row_sample_collector(max_sample_size: usize, sample_rate: f64) -> Option<Self> {
        if max_sample_size > 0 {
            return Some(Self::Reservoir { max_sample_size });
        }
        if sample_rate > 0.0 {
            return Some(Self::Bernoulli { sample_rate });
        }
        None
    }
}

/// Go `getAdjustedSampleRate`, reduced to its two count inputs.
///
/// `realtime_count` is `mysql.stats_meta.count` for the table, `None` when it
/// has no row there at all; `approximate_count` is PD's region-derived
/// estimate, `None` when PD/storage could not provide one. The branches are
/// Go's, in Go's order.
pub fn get_adjusted_sample_rate(realtime_count: Option<i64>, approximate_count: Option<f64>) -> f64 {
    if realtime_count.is_none() && approximate_count.is_none() {
        return 0.001;
    }
    let realtime = realtime_count.unwrap_or(0);
    if realtime == 0 && approximate_count.is_none() {
        return 1.0;
    }
    // Go's workaround for issue 29216: a `stats_meta` count far below what PD
    // sees is a stale count, and sampling by it would read a fraction of the
    // rows it believed it was reading.
    if let Some(approximate) = approximate_count {
        if (realtime as f64) * 5.0 < approximate {
            return 1.0_f64.min(150_000.0 / approximate);
        }
    }
    if realtime == 0 {
        return 1.0;
    }
    1.0_f64.min(DEF_ROWS_FOR_SAMPLE_RATE / realtime as f64)
}

#[cfg(test)]
mod adjusted_sample_rate_tests {
    use super::get_adjusted_sample_rate;

    #[test]
    fn follows_go_row_count_fallbacks_and_stale_stats_rule() {
        assert_eq!(get_adjusted_sample_rate(None, None), 0.001);
        assert_eq!(get_adjusted_sample_rate(Some(0), None), 1.0);
        assert_eq!(get_adjusted_sample_rate(Some(10_000), Some(1_000_000.0)), 0.15);
        assert_eq!(get_adjusted_sample_rate(Some(10_000), Some(40_000.0)), 1.0);
    }
}


/// What one collector slot counted over the whole scan.
#[derive(Clone, Debug, Default)]
pub struct SlotStats {
    /// Rows whose value was NULL.
    pub null_count: i64,
    /// Summed encoded payload size of the non-NULL values.
    pub total_size: i64,
    /// The FM sketch's distinct-value estimate.
    pub ndv: i64,
    /// The full FM sketch retained for partition statistics/global merging.
    pub fm_sketch: Option<FmSketch>,
}

/// One row the sampler kept.
#[derive(Clone, Debug)]
pub struct SampledRow {
    /// The analyzed columns' values, in the caller's column order.
    pub columns: Vec<Datum>,
    /// The executor-built row handle used to restore physical row order.
    pub handle: Handle,
    /// The row's position after the executor sorts samples by KV handle.
    pub ordinal: isize,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RowSampleProto<B = Vec<u8>> {
    pub row: Vec<B>,
    pub weight: i64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RowSampleCollectorProto<B = Vec<u8>> {
    pub samples: Vec<RowSampleProto<B>>,
    pub null_counts: Vec<i64>,
    pub count: i64,
    /// Go protobuf uses `[]*tipb.FMSketch`, so an individual repeated entry
    /// can be nil even though generated wire decoding normally creates it.
    pub fm_sketches: Vec<Option<FmSketchProto>>,
    pub total_sizes: Vec<i64>,
    /// tipb `ndv_sample_count`: set only when TiKV sampled rows for NDV.
    pub ndv_sample_count: Option<i64>,
}

/// Go's `baseCollector` plus whichever of its two sampling policies is in
/// force.
///
/// The caller drives the scan and hands over one row at a time; nothing here
/// reads storage.
#[derive(Clone)]
pub struct RowSampleCollector {
    policy: SamplePolicy,
    /// Rows scanned, sampled or not.
    count: i64,
    // These are deliberately independent vectors. Go `FromProto` assigns
    // each repeated protobuf field without requiring the lengths to match.
    null_counts: Vec<i64>,
    total_sizes: Vec<i64>,
    sketches: Vec<Option<FmSketch>>,
    /// The reservoir's min-heap on weight. The Bernoulli policy leaves every
    /// weight at zero and never evicts, exactly as Go's does.
    samples: Vec<(i64, Vec<Datum>)>,
    /// Go `baseCollector.MemSize`, maintained by protobuf restoration and
    /// collector merge; the analyze executor consumes it into its tracker.
    go_mem_size: i64,
}

impl RowSampleCollector {
    /// Go's sampling builder replaces prefix/virtual index NDV and NULL
    /// facts with their independent index scan, retaining the shared samples.
    pub fn replace_special_index_stats(&mut self, slot: usize, null_count: i64, sketch: FmSketch) {
        self.null_counts[slot] = null_count;
        self.sketches[slot] = Some(sketch);
    }

    /// Creates a collector with `slot_count` slots under `policy`.
    #[must_use]
    pub fn new(slot_count: usize, policy: SamplePolicy) -> Self {
        Self::with_fm_sketch_size(slot_count, policy, MAX_SKETCH_SIZE)
    }

    /// Creates a collector with Go `RowSampleBuilder.MaxFMSketchSize`.
    #[must_use]
    pub fn with_fm_sketch_size(slot_count: usize, policy: SamplePolicy, max_fm_sketch_size: usize) -> Self {
        Self {
            policy,
            count: 0,
            null_counts: vec![0; slot_count],
            total_sizes: vec![0; slot_count],
            sketches: (0..slot_count)
                .map(|_| Some(FmSketch::new(max_fm_sketch_size)))
                .collect(),
            samples: Vec::new(),
            go_mem_size: 0,
        }
    }

    /// Rows scanned so far.
    #[must_use]
    pub const fn count(&self) -> i64 {
        self.count
    }

    /// The configured Go `MaxFMSketchSize` for each present slot sketch.
    #[must_use]
    pub fn fm_sketch_max_sizes(&self) -> Vec<Option<usize>> {
        self.sketches
            .iter()
            .map(|sketch| sketch.as_ref().map(FmSketch::max_size))
            .collect()
    }

    /// Go `collectColumns`.
    fn collect_columns(&mut self, row: &EncodedRow) {
        for column in 0..row.keyed.len() {
            if row.keyed[column].is_none() {
                self.null_counts[column] += 1;
                continue;
            }
            self.total_sizes[column] += row.size(column);
            self.insert_hash(column, sum64(row.keyed(column)));
        }
    }

    /// Go `collectColumnGroups`: a multi-column group has no null count.
    fn collect_column_groups(&mut self, row: &EncodedRow, col_groups: &[&[i64]]) {
        for (i, group) in col_groups.iter().enumerate().filter(|(_, group)| group.len() != 1) {
            let slot = row.keyed.len() + i;
            let mut hash = Hasher128::default();
            for column in group.iter().map(|column| *column as usize) {
                hash.write(row.keyed(column));
                self.total_sizes[slot] += row.size(column);
            }
            self.insert_hash(slot, hash.finish().h1);
        }
    }

    fn insert_hash(&mut self, slot: usize, hash: u64) {
        self.sketches[slot]
            .as_mut()
            .expect("RowSampleBuilder installs one FM sketch per slot")
            .insert_hash(hash);
    }

    /// Go `MergeCollector` for both reservoir and Bernoulli collectors.
    /// Whole-scan facts merge independently of which rows survive sampling.
    pub fn merge(&mut self, mut other: Self) {
        self.merge_base(
            other.count,
            &other.sketches,
            &other.null_counts,
            &other.total_sizes,
        );

        // The dynamic Go interface dispatches on the destination receiver.
        // The source collector's policy/rate/capacity is never inspected.
        match self.policy {
            SamplePolicy::Reservoir { max_sample_size } => {
                let old_sample_count = self.samples.len() as i64;
                let source_sample_count = other.samples.len() as i64;
                let room = max_sample_size.saturating_sub(self.samples.len());
                if other.samples.len() <= room {
                    let fills_reservoir = room != 0 && other.samples.len() == room;
                    self.append_samples(&mut other.samples);
                    if fills_reservoir {
                        go_heap::init(&mut self.samples, &mut lighter_sample);
                    }
                } else {
                    let mut incoming = other.samples.into_iter();
                    if room != 0 {
                        // Build the heap at the same point as Go's per-row
                        // merge, before testing any weight against its root.
                        self.samples.extend(incoming.by_ref().take(room));
                        go_heap::init(&mut self.samples, &mut lighter_sample);
                    }
                    self.merge_reservoir_samples(incoming, std::convert::identity);
                }
                self.merge_reservoir_memory(old_sample_count, source_sample_count, other.go_mem_size);
            }
            SamplePolicy::Bernoulli { .. } => {
                self.append_samples(&mut other.samples);
                self.go_mem_size = self.go_mem_size.wrapping_add(other.go_mem_size);
            }
        }
    }

    /// Go `baseCollector.mergeBase` (518bfd82dcf): the whole-scan facts.
    fn merge_base(
        &mut self,
        count: i64,
        sketches: &[Option<FmSketch>],
        null_counts: &[i64],
        total_sizes: &[i64],
    ) {
        self.count = self.count.wrapping_add(count);
        for (position, other_sketch) in sketches.iter().enumerate() {
            // Go indexes each destination field at every source position.
            if let (Some(sketch), Some(other_sketch)) = (&mut self.sketches[position], other_sketch)
            {
                sketch.merge(other_sketch);
            }
        }
        for (position, count) in null_counts.iter().enumerate() {
            self.null_counts[position] = self.null_counts[position].wrapping_add(*count);
        }
        for (position, size) in total_sizes.iter().enumerate() {
            self.total_sizes[position] = self.total_sizes[position].wrapping_add(*size);
        }
    }

    fn merge_reservoir_samples<R>(
        &mut self,
        incoming: impl Iterator<Item = (i64, R)>,
        into_columns: impl Fn(R) -> Vec<Datum>,
    ) {
        for (weight, row) in incoming {
            if self.samples[0].0 < weight {
                self.samples[0] = (weight, into_columns(row));
                go_heap::fix(&mut self.samples, 0, &mut lighter_sample);
            }
        }
    }

    fn merge_reservoir_memory(&mut self, old_count: i64, source_count: i64, source_size: i64) {
        let total = old_count.wrapping_add(source_count);
        self.go_mem_size = if total == 0 {
            0
        } else {
            self.go_mem_size
                .wrapping_add(source_size)
                .wrapping_mul(self.samples.len() as i64)
                / total
        };
    }

    fn append_samples(&mut self, incoming: &mut Vec<(i64, Vec<Datum>)>) {
        if self.samples.is_empty() {
            std::mem::swap(&mut self.samples, incoming);
        } else {
            self.samples.append(incoming);
        }
    }

    /// Go `DestroyAndPutToPool`: release only the FM-sketch slice.
    ///
    /// Despite its name, the source deliberately leaves rows, counts, sizes,
    /// memory accounting, and sampling configuration untouched.
    pub fn destroy_and_put_to_pool(&mut self) {
        self.sketches.clear();
    }

    /// Go `baseCollector.ToProto` and `RowSamplesToProto`, moving the samples'
    /// encoded bytes.
    pub fn to_proto(self) -> RowSampleCollectorProto {
        RowSampleCollectorProto {
            samples: self
                .samples
                .into_iter()
                .map(|(weight, columns)| RowSampleProto {
                    row: columns
                        .into_iter()
                        .map(|column| match column {
                            Datum::Bytes(bytes) => bytes,
                            Datum::Null => vec![tidb_codec::NIL_FLAG],
                            other => unreachable!("a sample holds encoded values, not {other:?}"),
                        })
                        .collect(),
                    weight,
                })
                .collect(),
            null_counts: self.null_counts,
            count: self.count,
            // `FMSketchToProto(nil)` returns a non-nil empty message.
            fm_sketches: self.sketches.iter().map(|sketch| Some(fm_sketch_to_proto(sketch.as_ref()))).collect(),
            total_sizes: self.total_sizes,
            ndv_sample_count: None,
        }
    }

    /// Go `baseCollector.FromProto`, including independent repeated fields:
    /// the sample items' mandatory memory is consumed into `mem_tracker`
    /// first (a fast failure when it alone exceeds the analyze quota), then
    /// each item's payload.
    pub fn from_proto<B: AsRef<[u8]> + Into<Vec<u8>>>(
        proto: RowSampleCollectorProto<B>,
        policy: SamplePolicy,
        mem_tracker: &std::sync::Arc<tidb_memory::Tracker>,
    ) -> Self {
        let (sketches, go_mem_size) = restore_proto_facts(&proto, mem_tracker);
        Self {
            policy,
            count: proto.count,
            null_counts: proto.null_counts,
            total_sizes: proto.total_sizes,
            sketches,
            samples: proto
                .samples
                .into_iter()
                .map(|sample| (sample.weight, sample_columns(sample.row)))
                .collect(),
            go_mem_size,
        }
    }

    /// Whether every incoming sample must compete with the current minimum.
    #[must_use]
    pub fn reservoir_is_full(&self) -> bool {
        matches!(self.policy, SamplePolicy::Reservoir { max_sample_size }
            if max_sample_size != 0 && self.samples.len() >= max_sample_size)
    }

    /// Restores and merges one response while materializing only admitted rows
    /// when the receiver is a full reservoir.
    pub fn merge_owned_proto<B>(
        &mut self,
        proto: RowSampleCollectorProto<B>,
        mem_tracker: &std::sync::Arc<tidb_memory::Tracker>,
    )
    where
        B: AsRef<[u8]> + Into<Vec<u8>>,
    {
        let original_size = self.go_mem_size;
        let source_size;
        if self.reservoir_is_full() {
            let (sketches, size) = restore_proto_facts(&proto, mem_tracker);
            source_size = size;
            let (old_count, source_count) = (self.samples.len() as i64, proto.samples.len() as i64);
            self.merge_base(
                proto.count,
                &sketches,
                &proto.null_counts,
                &proto.total_sizes,
            );
            let incoming = proto.samples.into_iter().map(|sample| (sample.weight, sample.row));
            self.merge_reservoir_samples(incoming, sample_columns);
            self.merge_reservoir_memory(old_count, source_count, source_size);
        } else {
            let source = Self::from_proto(proto, self.policy, mem_tracker);
            source_size = source.go_mem_size;
            self.merge(source);
        }
        let _ = mem_tracker.consume(self.go_mem_size - original_size - source_size);
    }

    /// Go `baseCollector.FMSketches`.
    #[must_use]
    pub fn fm_sketches(&self) -> &[Option<FmSketch>] {
        &self.sketches
    }

    /// Go `baseCollector.MemSize` after protobuf restoration/merge.
    #[must_use]
    pub const fn go_mem_size(&self) -> i64 {
        self.go_mem_size
    }

    /// Go `sampleRow`: `into_columns` builds the row only when it is kept.
    pub fn sample_row(&mut self, into_columns: impl FnOnce() -> Vec<Datum>, rng: &mut impl RowSampleRng) {
        match self.policy {
            SamplePolicy::Bernoulli { sample_rate } => {
                if rng.float64() > sample_rate {
                    return;
                }
                self.samples.push((0, into_columns()));
            }
            SamplePolicy::Reservoir { max_sample_size } => {
                // Go draws the weight before checking capacity. A direct
                // zero-capacity collector consequently indexes Samples[0]
                // below and panics; `NewRowSampleCollector` normally makes
                // that state unreachable by selecting no reservoir policy.
                let weight = rng.int63();
                if self.samples.len() < max_sample_size {
                    self.samples.push((weight, into_columns()));
                    if self.samples.len() == max_sample_size {
                        go_heap::init(&mut self.samples, &mut lighter_sample);
                    }
                    return;
                }
                // Keeping the `max_sample_size` largest of uniformly drawn
                // weights is a uniform sample of the rows. An eviction leaves
                // the sample's size where it was.
                if self.samples[0].0 < weight {
                    self.samples[0] = (weight, into_columns());
                    go_heap::fix(&mut self.samples, 0, &mut lighter_sample);
                }
            }
        }
    }

    /// Answers the scan totals after reproducing the executor-owned handle
    /// phase: build every sampled row's KV handle, sort by `Handle.Compare`,
    /// then assign `SampleItem.Ordinal = j`.
    ///
    /// Decodes merged wire samples and builds their handles before sorting.
    /// Counts, sketches and reservoir weights have already been merged; this
    /// phase must not feed the sampled rows through the sampler again.
    pub fn into_decoded_parts<E>(
        mut self,
        mut decode_and_build_handle: impl FnMut(&mut Vec<Datum>) -> Result<Handle, E>,
    ) -> Result<(i64, Vec<SlotStats>, Vec<SampledRow>), E> {
        assert_eq!(
            self.null_counts.len(),
            self.total_sizes.len(),
            "building stats requires one null/size entry per slot"
        );
        assert_eq!(
            self.null_counts.len(),
            self.sketches.len(),
            "building stats requires one FM entry per slot"
        );
        let slots = self
            .null_counts
            .into_iter()
            .zip(self.total_sizes)
            .zip(self.sketches)
            .map(|((null_count, total_size), sketch)| {
                let ndv = sketch.as_ref().map_or(0, FmSketch::ndv);
                SlotStats {
                    null_count,
                    total_size,
                    ndv,
                    fm_sketch: sketch,
                }
            })
            .collect();
        let mut rows_with_handles = Vec::with_capacity(self.samples.len());
        for (_, mut columns) in self.samples.drain(..) {
            let handle = decode_and_build_handle(&mut columns)?;
            rows_with_handles.push((columns, handle));
        }
        rows_with_handles.sort_unstable_by(|left, right| {
            left.1.compare(&right.1).unwrap_or_else(|error| {
                panic!("Go Handle.Compare rejected mixed handle domains: {error}")
            })
        });
        let rows = rows_with_handles
            .into_iter()
            .enumerate()
            .map(|(position, (columns, handle))| SampledRow {
                columns,
                handle,
                ordinal: position as isize,
            })
            .collect();
        Ok((self.count, slots, rows))
    }
}

/// Go `WeightedRowSampleHeap.Less`.
fn lighter_sample<R>(a: &(i64, R), b: &(i64, R)) -> bool {
    a.0 < b.0
}

/// Go `FromProto`'s `initMemSize`: every empty sample item, its reference
/// and its empty datums, sized from the first row's width.
fn proto_mandatory_memory<B>(proto: &RowSampleCollectorProto<B>) -> i64 {
    const EMPTY_RESERVOIR_SAMPLE_ITEM_SIZE: i64 = 48;
    const REFERENCE_SIZE: i64 = 8;
    let Some(first) = proto.samples.first() else {
        return 0;
    };
    (proto.samples.len() as i64).wrapping_mul(
        (first.row.len() as i64)
            .wrapping_mul(tidb_datatype::EMPTY_DATUM_SIZE)
            .wrapping_add(EMPTY_RESERVOIR_SAMPLE_ITEM_SIZE)
            .wrapping_add(REFERENCE_SIZE),
    )
}

fn proto_row_payload<B: AsRef<[u8]>>(row: &[B]) -> i64 {
    // NewBytesDatum sets binary collation and Go's Unmarshal allocates
    // each byte slice with capacity equal to its wire length.
    let collation_bytes = tidb_charset::Collation::Binary.name().len() as i64;
    row.iter().fold(
        (row.len() as i64).wrapping_mul(collation_bytes),
        |sum, column| sum.wrapping_add(column.as_ref().len() as i64),
    )
}

fn sample_columns<B: Into<Vec<u8>>>(row: Vec<B>) -> Vec<Datum> {
    row.into_iter().map(|value| Datum::Bytes(value.into())).collect()
}

fn restore_proto_facts<B: AsRef<[u8]>>(
    proto: &RowSampleCollectorProto<B>,
    mem_tracker: &std::sync::Arc<tidb_memory::Tracker>,
) -> (Vec<Option<FmSketch>>, i64) {
    let sketches = proto
        .fm_sketches
        .iter()
        .enumerate()
        .map(|(i, sketch)| match proto.ndv_sample_count {
            // TiKV sends the sample count only when it sampled rows for NDV
            // (Go c765e5bb969).
            Some(samples) => sketch.as_ref().map(|pb| {
                FmSketch::new_sampled(
                    pb.mask,
                    &pb.hashset,
                    &pb.multi_hashset,
                    crate::NdvCounts { rows: proto.count, samples, nulls: proto.null_counts[i] },
                )
            }),
            None => fm_sketch_from_proto(sketch.as_ref()),
        })
        .collect();
    let mut size = proto_mandatory_memory(proto);
    let mut buffered = 0;
    if !proto.samples.is_empty() {
        let _ = mem_tracker.consume(size);
    }
    for sample in &proto.samples {
        let payload = proto_row_payload(&sample.row);
        let _ = mem_tracker.buffered_consume(&mut buffered, payload);
        size = size.wrapping_add(payload);
    }
    let _ = mem_tracker.consume(buffered);
    (sketches, size)
}

#[cfg(test)]
mod special_index_tests {
    use super::*;
    #[test]
    fn special_index_overrides_only_ndv_and_nulls() {
        let mut collector = RowSampleCollector::new(1, SamplePolicy::new_row_sample_collector(10, 0.0).unwrap());
        let mut sketch = FmSketch::new(1000);
        sketch.insert_hash(17);
        collector.replace_special_index_stats(0, 2, sketch);
        let proto = collector.to_proto();
        assert_eq!(proto.null_counts, [2]);
        assert_eq!(proto.total_sizes, [0]);
        assert_eq!(proto.fm_sketches[0].as_ref().unwrap().hashset, [17]);
        assert_eq!(proto.count, 0);
    }
}
