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

//! The skip-scan half of Go `find_best_task.go` and `task.go`
//! (5d9691285f3): a stream aggregate whose aggregates need one row per
//! grouping prefix asks for an ordered, predicate-free TiKV scan that skips
//! duplicate prefixes. The planner marks the scan and prices it at the
//! prefix NDV; the scan's `ToPB` sends the request to TiKV (0c55bd87c60).

use tidb_planner_core_operator_logicalop::data_source::DataSource;
use tidb_planner_core_operator_physicalop::task::CopTask;
use tidb_planner_core_operator_physicalop::PhysicalPlan;
use tidb_planner_property::stats_info::StatsInfo;
use tidb_planner_property::{PhysicalProperty, SortItem};
use tidb_planner_util::path::AccessPath;

/// Go `types.UnspecifiedLength`.
const UNSPECIFIED_LENGTH: i64 = -1;

/// Go `estimateSkipScanNDV`: the number of distinct grouping prefixes across
/// the table. A prefix can span several regions and yield a representative
/// row in each, so the global estimate can undercount both the scan's and
/// the partial aggregation's rows.
pub(super) fn estimate_skip_scan_ndv(
    ds: &DataSource,
    sort_items: &[SortItem],
    group_ndv_skew_ratio: f64,
) -> f64 {
    let (Some(stats), Some(table)) = (ds.table_stats.as_ref(), ds.statistic_table.as_ref()) else {
        return 0.0;
    };
    if sort_items.is_empty() || stats.stats_version() == tidb_stats::PSEUDO_VERSION {
        return 0.0;
    }
    let cols: Vec<tidb_expr::column::Column> =
        sort_items.iter().map(|item| item.col.clone()).collect();
    let mut prefix_stats = stats.clone();
    if stats.get_group_ndv_4_cols(&cols).is_none() {
        if stats.col_ndvs().is_empty() {
            return 0.0;
        }
        let mut ndvs = stats.col_ndvs().clone();
        for col in &cols {
            let Some(hist) = table.hist_coll.get_column(col.id) else {
                return 0.0;
            };
            let hist = hist
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !hist.is_stats_initialized() {
                return 0.0;
            }
            // Column histograms count NULL apart, while GROUP BY needs one
            // representative for the NULL group too.
            let ndv = ndvs.entry(col.unique_id).or_insert(0.0);
            if hist.histogram.null_count > 0 {
                *ndv += 1.0;
            }
            if *ndv <= 0.0 {
                return 0.0;
            }
        }
        let mut copy = StatsInfo::new(stats.row_count(), ndvs)
            .with_group_ndvs(stats.group_ndvs().to_vec())
            .with_stats_version(stats.stats_version());
        if let Some(hist_coll) = stats.hist_coll() {
            copy = copy.with_hist_coll(std::sync::Arc::clone(hist_coll));
        }
        prefix_stats = copy;
    }
    let ids: Vec<i64> = cols.iter().map(|col| col.unique_id).collect();
    tidb_planner_cardinality::derive_stats::estimate_cols_ndv_with_matched_len_and_skew_ratio(
        &ids,
        &prefix_stats,
        group_ndv_skew_ratio,
    )
    .0
}

/// Go `matchesSkipScanPath`: a full-range, filter-free TiKV path whose
/// leading full-length key columns are the grouping key, then the target.
pub(super) fn matches_skip_scan_path(
    ds: &DataSource,
    path: &AccessPath,
    prop: &PhysicalProperty,
) -> bool {
    let Some(skip) = &prop.skip_scan_info else {
        return false;
    };
    if path.store_type != tidb_kv::store_type::StoreType::TiKv
        || path.force_no_keep_order
        || !path.partial_index_paths.is_empty()
        || !path.partial_alternative_index_paths.is_empty()
        || !path.access_conds.is_empty()
        || !path.index_filters.is_empty()
        || !path.table_filters.is_empty()
        || !tidb_ranger::types::has_full_range(&path.ranges, false)
    {
        return false;
    }
    let Some(index) = path.index.as_ref() else {
        return false;
    };
    let index = index.read();
    if index.global
        || index.mv_index
        || !index.condition_expr_string.is_empty()
        || index.tp != tidb_ast::IndexType::BTREE
        || index.has_prefix_index()
    {
        return false;
    }
    let key: Vec<(Option<&tidb_expr::column::Column>, i64)> = if path.is_table_path() {
        if !path.is_common_handle_path {
            // An integer handle is a complete unique key.
            return false;
        }
        ds.common_handle_cols
            .iter()
            .zip(ds.common_handle_lens.iter())
            .map(|(col, len)| (Some(col), *len))
            .collect()
    } else {
        if !path.is_single_scan.unwrap_or(false) {
            return false;
        }
        path.idx_cols
            .iter()
            .map(|(col, len)| (Some(col), *len))
            .collect()
    };
    let n = prop.sort_items.len();
    let required_cols = n + usize::from(skip.target_col.is_some());
    if n == 0 || required_cols > index.columns.len() || required_cols > key.len() {
        return false;
    }
    let full_length_key = |position: usize, col: &tidb_expr::column::Column| {
        let (key_col, len) = key[position];
        key_col.is_some_and(|key_col| key_col.unique_id == col.unique_id)
            && len == UNSPECIFIED_LENGTH
            && col.virtual_expr.is_none()
    };
    if !prop
        .sort_items
        .iter()
        .enumerate()
        .all(|(i, item)| full_length_key(i, &item.col))
    {
        return false;
    }
    if let Some(target) = &skip.target_col {
        if !full_length_key(n, target) {
            return false;
        }
    }
    if n == index.columns.len() && index.unique {
        // A secondary unique key can still repeat NULL prefixes.
        return index.columns.iter_deref().any(|col| {
            let col = col.read();
            ds.table_info.as_ref().is_some_and(|table| {
                table
                    .read()
                    .columns
                    .get(usize::try_from(col.offset).unwrap_or(usize::MAX))
                    .is_some_and(|info| {
                        info.read().get_flag() & tidb_mysql::NotNullFlag as u64 == 0
                    })
            })
        });
    }
    true
}

/// Go `setSkipScanRows`: the row estimate, with every NDV capped at it.
/// DataSource and partial aggregation can both emit more rows than the
/// estimate when one grouping prefix appears in several regions.
pub(crate) fn set_skip_scan_rows(plan: &mut PhysicalPlan, rows: f64) {
    let Some(stats) = plan.stats_info().cloned() else {
        return;
    };
    let mut capped = StatsInfo::new(
        rows,
        stats
            .col_ndvs()
            .iter()
            .map(|(id, ndv)| (*id, ndv.min(rows))),
    )
    .with_group_ndvs(
        stats
            .group_ndvs()
            .iter()
            .map(|group| tidb_planner_property::stats_info::GroupNdv {
                columns: group.columns.clone(),
                ndv: group.ndv.min(rows),
            })
            .collect(),
    )
    .with_stats_version(stats.stats_version());
    if let Some(hist_coll) = stats.hist_coll() {
        capped = capped.with_hist_coll(std::sync::Arc::clone(hist_coll));
    }
    plan.set_stats(Some(capped));
}

/// Go `applySkipScanToCopTask`: marks the scan of a skip-scan candidate and
/// prices it at the prefix NDV, before the reader inherits its statistics.
/// A task that cannot carry the skip scan is refused.
pub(super) fn apply_skip_scan_to_cop_task(
    prefix_count: usize,
    ndv: f64,
    cop: &mut CopTask,
) -> bool {
    if prefix_count == 0 {
        return true;
    }
    if !cop.keep_order || !cop.root_task_conds.is_empty() {
        return false;
    }
    let scan = if cop.index_plan_finished {
        cop.table_plan.as_deref_mut()
    } else {
        cop.index_plan.as_deref_mut()
    };
    let Some(scan) = scan else {
        return false;
    };
    let original_rows = scan.stats_count().unwrap_or(0.0);
    let rows = ndv.min(original_rows);
    match scan {
        PhysicalPlan::IndexScan(scan) => {
            scan.skip_scan = true;
            scan.skip_scan_prefix_column_count = prefix_count;
        }
        PhysicalPlan::TableScan(scan) => {
            scan.skip_scan = true;
            scan.skip_scan_prefix_column_count = prefix_count;
        }
        _ => return false,
    }
    set_skip_scan_rows(scan, rows);
    cop.skip_scan = true;
    true
}
