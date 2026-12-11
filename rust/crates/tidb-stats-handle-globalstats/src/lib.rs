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

//! Go `pkg/statistics/handle/globalstats`: partition stats merged into global
//! stats.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod global_stats;

use std::fmt;

use chrono::TimeZone;
use tidb_datatype::{DatumValueError, FieldType};
use tidb_mysql::errors::SqlError;
use tidb_sqlkiller::SqlKiller;

use tidb_stats::cmsketch::{CmsSketch, MergeError, TopN};
use tidb_stats::fm_sketch_ndv;
use tidb_stats::histogram::{
    merge_part_top_n_and_hist_to_global, GlobalMergeError, Histogram, HistogramMergeError,
};
use tidb_stats::merge_fm_sketch;
use tidb_stats::FmSketch;

/// One partition's payload for a single column or index.
#[derive(Clone, Debug)]
pub struct PartitionStatsItem {
    /// Partition histogram.
    pub histogram: Histogram,
    /// Partition CMSketch.
    pub cmsketch: Option<CmsSketch>,
    /// Partition TopN.
    pub topn: Option<TopN>,
    /// Partition FM sketch.
    pub fm_sketch: Option<FmSketch>,
}

/// The merged payload Go writes for one global column or index.
#[derive(Clone, Debug)]
pub struct GlobalStatsItem {
    /// Global histogram, absent only when no partition item was supplied.
    pub histogram: Option<Histogram>,
    /// Merged CMSketch.
    pub cmsketch: Option<CmsSketch>,
    /// Global TopN.
    pub topn: Option<TopN>,
}

/// A failure while partition stats are merged into global stats.
#[derive(Debug)]
pub enum GlobalStatsMergeError {
    /// The statement was killed while merging.
    Killed(SqlError),
    /// Go `MergePartTopNAndHistToGlobal`'s other failures.
    Merge(GlobalMergeError),
    /// The decoded value could not be compared.
    Datum(DatumValueError),
    /// Partition CMSketch dimensions differ.
    Cms(MergeError),
    /// Partition histograms could not be merged.
    Histogram(HistogramMergeError),
}

impl fmt::Display for GlobalStatsMergeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Killed(error) => error.message.fmt(formatter),
            Self::Merge(error) => error.fmt(formatter),
            Self::Datum(error) => error.fmt(formatter),
            Self::Cms(error) => error.fmt(formatter),
            Self::Histogram(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for GlobalStatsMergeError {}

impl From<GlobalMergeError> for GlobalStatsMergeError {
    fn from(error: GlobalMergeError) -> Self {
        match error {
            GlobalMergeError::Killed(error) => Self::Killed(error.to_sql_error()),
            GlobalMergeError::Datum(error) => Self::Datum(error),
            other => Self::Merge(other),
        }
    }
}

impl From<DatumValueError> for GlobalStatsMergeError {
    fn from(error: DatumValueError) -> Self {
        Self::Datum(error)
    }
}

impl From<MergeError> for GlobalStatsMergeError {
    fn from(error: MergeError) -> Self {
        Self::Cms(error)
    }
}

impl From<HistogramMergeError> for GlobalStatsMergeError {
    fn from(error: HistogramMergeError) -> Self {
        Self::Histogram(error)
    }
}

/// Pinned Go's per-column/per-index merge after partition payload collection.
pub fn merge_partition_stats_item<TZ: TimeZone + 'static>(
    timezone: Option<&TZ>,
    requested_topn: u32,
    expected_buckets: usize,
    total_count: i64,
    field_type: &FieldType,
    is_index: bool,
    partitions: Vec<PartitionStatsItem>,
    killer: &SqlKiller,
) -> Result<GlobalStatsItem, GlobalStatsMergeError> {
    if partitions.is_empty() {
        return Ok(GlobalStatsItem {
            histogram: None,
            cmsketch: None,
            topn: None,
        });
    }

    let global_ndv = merge_partition_fm_sketches(
        total_count,
        partitions
            .iter()
            .map(|partition| partition.fm_sketch.as_ref()),
    );
    let cmsketch = merge_partition_cmsketches(
        partitions
            .iter()
            .map(|partition| partition.cmsketch.as_ref()),
    )?;
    let histograms: Vec<Option<&Histogram>> = partitions
        .iter()
        .map(|partition| Some(&partition.histogram))
        .collect();
    let topns: Vec<Option<&TopN>> = partitions
        .iter()
        .map(|partition| partition.topn.as_ref())
        .collect();
    // Go's combined TopN + histogram merge; it leaves bucket NDV = 0 and the
    // caller sets the table-level NDV.
    let (topn, mut histogram) = merge_part_top_n_and_hist_to_global(
        timezone,
        killer,
        &topns,
        &histograms,
        field_type,
        requested_topn,
        expected_buckets as i64,
        is_index,
    )?;
    histogram.ndv = global_ndv;
    Ok(GlobalStatsItem {
        histogram: Some(histogram),
        cmsketch,
        topn,
    })
}

/// Pinned Go FM-worker reduction, including nil receiver NDV zero.
pub fn merge_partition_fm_sketches<'a>(
    total_count: i64,
    sketches: impl IntoIterator<Item = Option<&'a FmSketch>>,
) -> i64 {
    let mut fm_sketch = None;
    for sketch in sketches {
        match (&mut fm_sketch, sketch) {
            (None, Some(source)) => fm_sketch = Some(source.clone()),
            (Some(destination), Some(source)) => {
                merge_fm_sketch(Some(destination), Some(source));
            }
            _ => {}
        }
    }
    fm_sketch_ndv(fm_sketch.as_ref()).min(total_count)
}

/// Go's CMS-worker reduction (`AsyncMergePartitionStats2GlobalStats`): it
/// adopts the first non-nil sketch it receives.
pub fn merge_partition_cmsketches<'a>(
    sketches: impl IntoIterator<Item = Option<&'a CmsSketch>>,
) -> Result<Option<CmsSketch>, GlobalStatsMergeError> {
    let mut cmsketch = None;
    for source in sketches {
        match (&mut cmsketch, source) {
            (None, Some(source)) => cmsketch = Some(source.clone()),
            (Some(destination), Some(source)) => destination.merge(source)?,
            _ => {}
        }
    }
    Ok(cmsketch)
}

/// Go `uniqueGlobalNDV`: absent/empty partition histograms contribute zero;
/// current rows bound old partition NDVs retained after deletes.
#[must_use]
pub fn unique_global_ndv<'a>(
    histograms: impl IntoIterator<Item = &'a Histogram>,
    count: i64,
) -> i64 {
    histograms
        .into_iter()
        .fold(0_i64, |ndv, hist| ndv.wrapping_add(hist.ndv))
        .min(count)
}
