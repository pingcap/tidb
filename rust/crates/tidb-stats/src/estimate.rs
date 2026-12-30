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

//! Go `pkg/statistics/estimate.go`: how many distinct values a column holds,
//! estimated from a sample.

use tidb_intest::assert_with_message;

/// Go `calculateEstimateNDV`: the sampled NDV and scale ratio of
/// the fields Go reads from its `topNHelper`.
pub(crate) fn calculate_estimate_ndv(
    sample_size: u64,
    sample_ndv: u64,
    singleton_items: u64,
    row_count: u64,
) -> (u64, u64) {
    let scale_ratio = row_count / sample_size;

    if singleton_items == sample_size {
        // The sample is unique, so the source does not scale singleton count.
        (row_count, 1)
    } else if singleton_items == 0 {
        // The source assumes the data consists only of sampled values.
        (sample_ndv, scale_ratio)
    } else {
        (
            estimate_ndv_by_gee(sample_ndv, singleton_items, sample_size, row_count),
            scale_ratio,
        )
    }
}

/// Go `EstimateNDVByGEE`: the GEE estimator, `sqrt(N/n) * f1 + d - f1`, with
/// `d` the sample's NDV, `f1` its singletons, `n` its size and `N` the row
/// count; rounded half up and kept between the sample's NDV and the row count.
pub fn estimate_ndv_by_gee(
    sample_ndv: u64,
    singleton_items: u64,
    sample_size: u64,
    row_count: u64,
) -> u64 {
    assert_with_message(sample_size > 0, "sampleSize should be greater than 0");
    assert_with_message(sample_ndv > 0, "sampleNDV should be greater than 0");
    if sample_size == 0 || sample_ndv == 0 {
        return 0;
    }
    assert_with_message(
        row_count >= sample_ndv,
        "rowCount should be greater than or equal to sampleNDV",
    );

    let estimate = sample_ndv as f64
        + (f64::sqrt(row_count as f64 / sample_size as f64) - 1.0) * singleton_items as f64;
    let ndv = ((estimate + 0.5) as u64).max(sample_ndv);
    if row_count > 0 {
        ndv.min(row_count)
    } else {
        ndv
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_calculate_estimate_ndv_covers_every_branch_and_ordering_boundary() {
        assert_eq!(calculate_estimate_ndv(3, 3, 3, 12), (12, 1));
        assert_eq!(calculate_estimate_ndv(4, 2, 0, 12), (2, 3));
        assert_eq!(calculate_estimate_ndv(20, 10, 3, 80), (13, 4));

        let panic = std::panic::catch_unwind(|| calculate_estimate_ndv(0, 0, 0, 12));
        assert!(
            panic.is_err(),
            "Go divides rowCount by sampleSize before either singleton branch"
        );
    }
}
