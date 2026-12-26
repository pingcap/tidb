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

//! Row-count estimate arithmetic from `pkg/statistics/histogram.go`.
//!
//! The value object is independent of Datum encoding, histograms, planner
//! contexts, and statistics handles.  Callers own the estimates' source and
//! decide which SQL/cardinality operation each arithmetic method represents.

use tidb_mathutil::clamp;

/// The minimum, default, and maximum estimate for a row-count operation.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct RowEstimate {
    /// Default estimate used for normal planning.
    pub est: f64,
    /// Lower estimate used for risk bounds.
    pub min_est: f64,
    /// Upper estimate used for risk bounds.
    pub max_est: f64,
}

/// Creates an estimate with the same value in all three fields.
pub const fn default_row_est(est: f64) -> RowEstimate {
    RowEstimate {
        est,
        min_est: est,
        max_est: est,
    }
}

/// Calculates the default/min/max skew estimates used by TiDB.
pub fn calculate_skew_ratio_counts(
    estimate: f64,
    skew_estimate: f64,
    skew_ratio: f64,
) -> RowEstimate {
    let skew_diff = skew_estimate - estimate;
    let skew_amount = tidb_mathutil::float_max(0.0, skew_diff * skew_ratio);
    let max_skew_amount = tidb_mathutil::float_min(skew_diff, 2.0 * skew_amount);
    RowEstimate {
        est: estimate + skew_amount,
        min_est: estimate,
        max_est: estimate + max_skew_amount,
    }
}

impl RowEstimate {
    /// An estimate from its three bounds (Go's `RowEstimate{Est, MinEst, MaxEst}`).
    #[must_use]
    pub const fn new(est: f64, min_est: f64, max_est: f64) -> Self {
        Self {
            est,
            min_est,
            max_est,
        }
    }

    /// Adds another estimate field by field.
    pub fn add(&mut self, other: Self) {
        self.est += other.est;
        self.min_est += other.min_est;
        self.max_est += other.max_est;
    }

    /// Adds one scalar to every estimate field.
    pub fn add_all(&mut self, value: f64) {
        self.est += value;
        self.min_est += value;
        self.max_est += value;
    }

    /// Subtracts another estimate field by field.
    pub fn subtract(&mut self, other: Self) {
        self.est -= other.est;
        self.min_est -= other.min_est;
        self.max_est -= other.max_est;
    }

    /// Multiplies every estimate field by one scalar.
    pub fn multiply_all(&mut self, value: f64) {
        self.est *= value;
        self.min_est *= value;
        self.max_est *= value;
    }

    /// Divides every estimate field by one scalar.
    pub fn divide_all(&mut self, value: f64) {
        self.est /= value;
        self.min_est /= value;
        self.max_est /= value;
    }

    /// Clamps all fields and preserves the source min/default/max ordering.
    pub fn clamp(&mut self, lower: f64, upper: f64) {
        self.est = clamp(self.est, lower, upper);
        self.min_est = tidb_mathutil::float_min(self.min_est, self.est);
        self.min_est = clamp(self.min_est, lower, upper);
        self.max_est = tidb_mathutil::float_max(self.max_est, self.est);
        self.max_est = clamp(self.max_est, lower, upper);
    }
}

