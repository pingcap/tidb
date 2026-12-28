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

//! Tests for `pkg/planner/cardinality/join.go`.

use tidb_datatype::{FieldType, FieldTypeCode};
use tidb_expr::column::Column;
use tidb_planner_cardinality::join::estimate_full_join_row_count;
use tidb_planner_property::stats_info::{GroupNdv, StatsInfo};

fn keys(ids: &[i64]) -> Vec<Column> {
    ids.iter().map(|id| Column::new(*id, FieldType::new(FieldTypeCode::LongLong))).collect()
}

/// The estimate over a left side of columns 1 (NDV 10), 2 (2), 3 (3) and a
/// right side of columns 11 (NDV 20), 12 (4), with 100 and 50 rows.
fn estimate(is_cartesian: bool, equal: [&[i64]; 2], null_aware: [&[i64]; 2], threshold: i32) -> f64 {
    let left = StatsInfo::new(100.0, [(1, 10.0), (2, 2.0), (3, 3.0)]);
    let right = StatsInfo::new(50.0, [(11, 20.0), (12, 4.0)])
        .with_group_ndvs(vec![GroupNdv { columns: vec![11, 12], ndv: 25.0 }]);
    let [left_keys, right_keys] = equal.map(keys);
    let [left_na_keys, right_na_keys] = null_aware.map(keys);
    estimate_full_join_row_count(
        is_cartesian,
        &left,
        &right,
        &left_keys,
        &right_keys,
        &left_na_keys,
        &right_na_keys,
        0.0,
        threshold,
    )
}

#[test]
fn a_cartesian_product_asks_no_ndv() {
    assert_eq!(estimate(true, [&[1], &[11]], [&[], &[]], 5), 5000.0);
}

#[test]
fn the_larger_ndv_of_the_equal_keys_divides_the_product() {
    assert_eq!(estimate(false, [&[1], &[11]], [&[2], &[12]], 0), 250.0);
    // One side's equal keys are enough to leave the null-aware ones out.
    assert_eq!(estimate(false, [&[1], &[]], [&[2], &[11]], 0), 500.0);
}

#[test]
fn null_aware_keys_serve_when_there_are_no_equal_ones() {
    assert_eq!(estimate(false, [&[], &[]], [&[2], &[12]], 0), 1250.0);
}

#[test]
fn a_reorder_threshold_correlates_the_remaining_keys() {
    // The right side's group covers two of the three keys.
    let got = estimate(false, [&[1, 2, 3], &[11, 12]], [&[], &[]], 1);
    assert!((got - 5000.0 / 25.0 * 0.9).abs() < 1e-9);
    // Go counts the equal keys, of which there are none here.
    let got = estimate(false, [&[], &[]], [&[2], &[12]], 1);
    assert!((got - 1250.0 / 0.9).abs() < 1e-9);
}
