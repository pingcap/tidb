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

//! Go `pkg/statistics/analyze.go`: the resolved options of an ANALYZE.

/// Go `NonPartitionTableID`.
pub const NON_PARTITION_TABLE_ID: i64 = -1;

/// Go `AnalyzeTableID`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct AnalyzeTableID {
    /// Go `TableID`: the logical table.
    pub table_id: i64,
    /// Go `PartitionID`, [`NON_PARTITION_TABLE_ID`] for the table itself.
    pub partition_id: i64,
}

impl AnalyzeTableID {
    /// Go `IsPartitionTable`.
    #[must_use]
    pub const fn is_partition_table(self) -> bool {
        self.partition_id != NON_PARTITION_TABLE_ID
    }

    /// Go `GetStatisticsID`.
    #[must_use]
    pub const fn get_statistics_id(self) -> i64 {
        if self.is_partition_table() {
            self.partition_id
        } else {
            self.table_id
        }
    }
}

/// Go `HistogramOptions`: the limits and the adjustments allowed for one
/// physical target. Workers must not infer the policy from process globals:
/// the statement may belong to another keyspace or predate a settings change.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HistogramOptions {
    /// Go `NumBuckets`.
    pub num_buckets: u64,
    /// Go `NumTopN`.
    pub num_top_n: u64,
    /// Go `AllowTopNPruning`.
    pub allow_top_n_pruning: bool,
    /// Go `AllowBucketReduction`.
    pub allow_bucket_reduction: bool,
}

/// Go `AnalyzeOptions`: the resolved execution options for a table or
/// partition. A negative rate requests automatic selection. `num_samples`
/// takes precedence over `sample_rate` when nonzero.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct AnalyzeOptions {
    /// Go `Histogram`.
    pub histogram: HistogramOptions,
    /// Go `NumSamples`.
    pub num_samples: u64,
    /// Go `SampleRate`.
    pub sample_rate: f64,
    /// Go `NDVRate`.
    pub ndv_rate: f64,
    /// Go `CMSketchWidth`.
    pub cm_sketch_width: u64,
    /// Go `CMSketchDepth`.
    pub cm_sketch_depth: u64,
}
