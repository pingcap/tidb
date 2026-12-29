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

//! Go `pkg/planner/cardinality/join.go`.

use tidb_expr::column::Column;
use tidb_planner_property::stats_info::StatsInfo;

/// Go `EstimateFullJoinRowCount`: the row count of a full join.
/// `group_ndv_skew_ratio` and `join_reorder_threshold` are the session's
/// `RiskGroupNDVSkewRatio` and `TiDBOptJoinReorderThreshold`.
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn estimate_full_join_row_count(
    is_cartesian: bool,
    left_profile: &StatsInfo,
    right_profile: &StatsInfo,
    left_join_keys: &[Column],
    right_join_keys: &[Column],
    left_na_join_keys: &[Column],
    right_na_join_keys: &[Column],
    group_ndv_skew_ratio: f64,
    join_reorder_threshold: i32,
) -> f64 {
    let product = left_profile.row_count() * right_profile.row_count();
    if is_cartesian {
        return product;
    }
    let (left_keys, right_keys) = if left_join_keys.is_empty() && right_join_keys.is_empty() {
        (left_na_join_keys, right_na_join_keys)
    } else {
        (left_join_keys, right_join_keys)
    };
    let ndv = |keys: &[Column], profile| {
        let ids: Vec<i64> = keys.iter().map(|column| column.unique_id).collect();
        crate::ndv::estimate_cols_ndv_with_stats(&ids, profile, group_ndv_skew_ratio)
    };
    let (left_key_ndv, left_col_cnt) = ndv(left_keys, left_profile);
    let (right_key_ndv, right_col_cnt) = ndv(right_keys, right_profile);
    let count = product / tidb_mathutil::float_max(left_key_ndv, right_key_ndv);
    // The length is that of the equal keys even when the null-aware ones gave
    // the NDVs, so it can be negative: with no join keys each side still
    // reports a matched length of one.
    let remained_keys = left_join_keys.len() as f64 - left_col_cnt.max(right_col_cnt) as f64;
    if remained_keys != 0.0 {
        // A positive threshold also turns on the correction below, whatever
        // the join type and whether or not the join is reordered.
        tidb_variable::relevant_opt::record_relevant_opt_var(tidb_vardef::tidb_vars::TIDB_OPT_JOIN_REORDER_THRESHOLD);
    }
    if join_reorder_threshold <= 0 {
        return count;
    }
    // Every remaining join key multiplies by 0.9, supposing that is the
    // correlation between them (Presto's estimate).
    count * 0.9_f64.powf(remained_keys)
}
