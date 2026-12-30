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

//! Go `canSkipIndexEstimation`
//! (`pkg/planner/cardinality/row_count_index.go`): a true full range that
//! includes NULLs over an ordinary (non-partial, non-MV) index reads every
//! row, so its histogram need not be asked.

use tidb_datatype::Datum;
use tidb_planner_property::stats_info::IndexRangePolicy;
use tidb_ranger::types::Range;

/// Go `canSkipIndexEstimation`.
#[must_use]
pub fn can_skip_index_estimation(policy: IndexRangePolicy, index_ranges: &[Range]) -> bool {
    !policy.has_condition && !policy.is_multi_value && index_ranges.iter().any(is_full_range_including_nulls)
}

/// Go `isFullRangeIncludingNulls`: whether the range covers every value,
/// NULL included. The low bound is NULL itself, not the first value after
/// it, and neither bound is exclusive.
fn is_full_range_including_nulls(range: &Range) -> bool {
    !range.low_val.is_empty()
        && range.low_val.len() == range.high_val.len()
        && !range.low_exclude
        && !range.high_exclude
        && range.low_val.iter().all(Datum::is_null)
        && range.high_val.iter().all(|value| matches!(value, Datum::MaxValue))
}
