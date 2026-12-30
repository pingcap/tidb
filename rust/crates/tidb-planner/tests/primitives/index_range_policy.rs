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

//! Go `TestCanSkipIndexEstimation`: the ranges and indexes whose estimate is
//! the table's realtime row count.

use tidb_datatype::Datum;
use tidb_planner_cardinality::index_range_policy::can_skip_index_estimation;
use tidb_planner_property::stats_info::IndexRangePolicy;
use tidb_ranger::types::Range;

fn range(low: &[Datum], high: &[Datum], low_exclude: bool, high_exclude: bool) -> Range {
    Range { low_val: low.to_vec().into(), high_val: high.to_vec().into(), low_exclude, high_exclude, ..Range::default() }
}

fn full_range() -> Range {
    range(&[Datum::Null], &[Datum::MaxValue], false, false)
}

fn skips(range: Range) -> bool {
    can_skip_index_estimation(IndexRangePolicy::default(), &[range])
}

#[test]
fn full_range_including_nulls_is_the_only_fast_path_range() {
    let composite_full = range(&[Datum::Null, Datum::Null], &[Datum::MaxValue, Datum::MaxValue], false, false);
    let bounded = range(&[Datum::Int(1)], &[Datum::Int(10)], false, false);
    assert!(skips(full_range()));
    assert!(can_skip_index_estimation(IndexRangePolicy::default(), &[bounded.clone(), composite_full]));
    assert!(!skips(bounded));
    assert!(!skips(range(&[Datum::MinNotNull], &[Datum::MaxValue], false, false)), "NULL is left out");
    assert!(!skips(range(&[Datum::Null], &[Datum::MaxValue], true, false)), "NULL is excluded");
    assert!(!skips(range(&[Datum::Null], &[Datum::MaxValue], false, true)));
    assert!(!skips(range(&[], &[], false, false)));
    assert!(!skips(range(&[Datum::Null, Datum::Null], &[Datum::MaxValue], false, false)), "unequal widths");
    assert!(!can_skip_index_estimation(IndexRangePolicy::default(), &[]));
}

#[test]
fn index_metadata_disables_the_full_range_fast_path() {
    for (has_condition, is_multi_value) in [(true, false), (false, true)] {
        let policy = IndexRangePolicy { has_condition, is_multi_value };
        assert!(!can_skip_index_estimation(policy, &[full_range()]));
    }
}
