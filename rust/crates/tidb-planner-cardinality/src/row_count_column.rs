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

//! The partial-statistics arithmetic of
//! `pkg/planner/cardinality/row_count_column.go`; the rest of that file is in
//! `row_count_estimator`.

/// Source-shaped result of partial index statistics estimation.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PartialStatsRowCount {
    /// Product-selectivity estimate for all index ranges.
    pub total_count: f64,
    /// Correlated-column upper estimate for all index ranges.
    pub max_count: f64,
}

/// One index range represented by per-column row estimates.
#[derive(Clone, Debug, PartialEq)]
pub struct PartialStatsRange {
    /// Column estimates in index order, already produced by the column
    /// statistics owner.
    pub column_row_counts: Vec<f64>,
    /// The `(selectivity, max selectivity)` exponential backoff answered
    /// when every column of the range has statistics; it replaces the
    /// per-column product.
    pub exp_backoff: Option<(f64, f64)>,
}

impl PartialStatsRange {
    /// Creates a source-shaped partial-statistics range.
    #[must_use]
    pub fn new(column_row_counts: Vec<f64>) -> Self {
        Self { column_row_counts, exp_backoff: None }
    }
}

fn clamp_value(value: f64, lower: f64, upper: f64) -> f64 {
    if value >= upper {
        upper
    } else if value <= lower {
        lower
    } else {
        value
    }
}

// Go's built-in min propagates NaN and preserves a deterministic signed-zero
// result. Keep this helper local so primitive f64::min cannot silently
// alter the source arithmetic.
fn go_min(left: f64, right: f64) -> f64 {
    if left.is_nan() || right.is_nan() {
        return f64::NAN;
    }
    if left == 0.0 && left == right {
        return if left.is_sign_negative() { left } else { right };
    }
    if left < right {
        left
    } else {
        right
    }
}

/// Combines per-column estimates when an index has no histogram but column
/// statistics are available.
///
/// This ports the arithmetic body of Go's `getPseudoRowCountWithPartialStats`.
/// Callers provide normalized per-column row counts; no expression columns,
/// histogram collection, or planner/session context is synthesized.
#[must_use]
pub fn pseudo_row_count_with_partial_stats(
    ranges: &[PartialStatsRange],
    table_row_count: f64,
    single_column_index: bool,
) -> PartialStatsRowCount {
    if table_row_count == 0.0 {
        return PartialStatsRowCount {
            total_count: 0.0,
            max_count: 0.0,
        };
    }
    if single_column_index {
        let count = ranges
            .iter()
            .flat_map(|range| range.column_row_counts.first().copied())
            .sum();
        return PartialStatsRowCount {
            total_count: count,
            max_count: 0.0,
        };
    }

    let mut total_count = 0.0;
    let mut max_count = 0.0;
    for range in ranges {
        if let Some((selectivity, max_selectivity)) = range.exp_backoff {
            total_count += selectivity * table_row_count;
            max_count += max_selectivity * table_row_count;
            continue;
        }
        let mut selectivity = 1.0;
        let mut correlated_selectivity = 1.0;
        for count in &range.column_row_counts {
            let temp_selectivity = *count / table_row_count;
            selectivity *= temp_selectivity;
            correlated_selectivity = go_min(correlated_selectivity, temp_selectivity);
        }
        total_count += selectivity * table_row_count;
        max_count += correlated_selectivity * table_row_count;
    }
    total_count = clamp_value(total_count, 1.0, table_row_count);
    // Go master 2698c93765f: disjoint ranges can share a histogram bucket's
    // skew allowance.
    PartialStatsRowCount {
        total_count,
        max_count: go_min(max_count, table_row_count),
    }
}
