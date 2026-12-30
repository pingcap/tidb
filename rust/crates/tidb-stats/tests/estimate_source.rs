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

//! Exact source assertions for `pkg/statistics/estimate.go` and the claimed
//! `TestEstimateNDVByGEE` test in `cmsketch_test.go`.

use tidb_stats::estimate_ndv_by_gee;

#[test]
fn test_estimate_ndv_by_gee() {
    let cases = [
        ("applies singleton correction", 10, 3, 20, 80, 13),
        ("rounds half up", 10, 7, 20, 45, 14),
        ("keeps sample ndv as lower bound", 10, 7, 20, 10, 10),
    ];
    for (name, sample_ndv, singleton_items, sample_size, row_count, expected) in cases {
        assert_eq!(
            estimate_ndv_by_gee(sample_ndv, singleton_items, sample_size, row_count),
            expected,
            "source case {name}"
        );
    }
}

#[test]
fn test_estimate_ndv_by_gee_invalid_input_assertions() {
    assert_panic_equals(
        || {
            let _ = estimate_ndv_by_gee(1, 1, 0, 1);
        },
        "assert failed, sampleSize should be greater than 0",
    );
    assert_panic_equals(
        || {
            let _ = estimate_ndv_by_gee(0, 0, 1, 1);
        },
        "assert failed, sampleNDV should be greater than 0",
    );
    assert_panic_equals(
        || {
            let _ = estimate_ndv_by_gee(10, 3, 20, 9);
        },
        "assert failed, rowCount should be greater than or equal to sampleNDV",
    );
}

fn assert_panic_equals(function: impl FnOnce() + std::panic::UnwindSafe, expected: &str) {
    let payload = std::panic::catch_unwind(function).expect_err("source assertion must panic");
    let message = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .expect("panic payload is a string");
    assert_eq!(message, expected);
}
