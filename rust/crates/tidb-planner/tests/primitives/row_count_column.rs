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

//! Dependency-closed tests for `pkg/planner/cardinality/row_count_column.go`.

use tidb_planner_cardinality::row_count_column::{pseudo_row_count_with_partial_stats, PartialStatsRange};

#[test]
fn partial_stats_preserve_product_and_correlated_bounds() {
    let ranges = [
        PartialStatsRange::new(vec![10.0, 20.0]),
        PartialStatsRange::new(vec![50.0, 10.0]),
    ];
    assert_eq!(
        pseudo_row_count_with_partial_stats(&ranges, 100.0, false),
        tidb_planner_cardinality::row_count_column::PartialStatsRowCount {
            total_count: 7.0,
            max_count: 20.0,
        }
    );
    assert_eq!(
        pseudo_row_count_with_partial_stats(&ranges, 100.0, true),
        tidb_planner_cardinality::row_count_column::PartialStatsRowCount {
            total_count: 60.0,
            max_count: 0.0,
        }
    );
    assert_eq!(
        pseudo_row_count_with_partial_stats(&[], 0.0, false),
        tidb_planner_cardinality::row_count_column::PartialStatsRowCount {
            total_count: 0.0,
            max_count: 0.0,
        }
    );
}

/// Go master 2698c93765f: disjoint ranges can each use a bucket's skew
/// allowance, but their combined maximum cannot exceed the table row count.
#[test]
fn partial_stats_max_count_is_capped_by_the_table() {
    let ranges = [
        PartialStatsRange::new(vec![90.0, 95.0]),
        PartialStatsRange::new(vec![95.0, 90.0]),
    ];
    let estimate = pseudo_row_count_with_partial_stats(&ranges, 100.0, false);
    assert_eq!(estimate.max_count, 100.0);
}
