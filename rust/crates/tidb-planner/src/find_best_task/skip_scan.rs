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
use tidb_planner_core_operator_physicalop::enforce::MppWarningSink;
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
pub(super) fn estimate_skip_scan_ndv(ds: &DataSource, sort_items: &[SortItem], group_ndv_skew_ratio: f64) -> f64 {
    let (Some(stats), Some(table)) = (ds.table_stats.as_ref(), ds.statistic_table.as_ref()) else {
        return 0.0;
    };
    if sort_items.is_empty() || stats.stats_version() == tidb_stats::PSEUDO_VERSION {
        return 0.0;
    }
    let cols: Vec<tidb_expr::column::Column> = sort_items.iter().map(|item| item.col.clone()).collect();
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

/// Go `skipScanSkylineChecking`: whether the data source and the required
/// property allow skip-scan paths. A skip scan reads TiKV without predicates,
/// sampling or FOR UPDATE, and serves neither a TiFlash request or preference
/// nor a partial order. [`matches_skip_scan`] checks each access path.
pub(super) fn skip_scan_skyline_checking(ds: &DataSource, prop: &PhysicalProperty, reads_tikv: bool) -> bool {
    !ds.no_skip_scan
        && !prop.is_flash_prop()
        && prop.partial_order_info.is_none()
        && !ds.is_for_update_read
        && ds.sample_info.is_none()
        && ds.prefer_store_type & tidb_planner_core_operator_logicalop::data_source::PREFER_TIFLASH == 0
        && ds.all_conds.is_empty()
        && ds.pushed_down_conds.is_empty()
        && reads_tikv
}

/// Go `warnSkipScanBeforePathMatching`: reports the early rejection of a
/// bound hint, once however many physical properties are evaluated for it.
pub(super) fn warn_skip_scan_before_path_matching(ds: &DataSource, reason: &str, sink: Option<&dyn MppWarningSink>) {
    let Some(sink) = sink else {
        return;
    };
    if ds.skip_scan_hint.is_empty() || !ds.possible_paths_or_all_iter().any(|path| path.force_skip_scan) {
        return;
    }
    let message = ds.skip_scan_hint_inapplicable(reason);
    if !sink.has_warning(&message) {
        sink.set_hint_warning(&message);
    }
}

/// The skip-scan half of Go `skylinePruning`'s path loop: keeps the paths
/// that match the request, and only the one a `SKIP_SCAN` hint marked when it
/// matches, which the answer reports.
pub(super) fn retain_skip_scan_paths(
    ds: &DataSource,
    paths: &mut super::candidate_preparation::CostedPaths<'_>,
    prop: &PhysicalProperty,
    sink: Option<&dyn MppWarningSink>,
) -> bool {
    let mut kept = super::candidate_preparation::CostedPaths::new();
    for &path in paths.iter() {
        let (matched, matches_ignoring_order) = matches_skip_scan(ds, path, prop);
        if !matched {
            if path.force_skip_scan && !matches_ignoring_order {
                if let Some(sink) = sink {
                    sink.set_hint_warning(
                        "skip_scan is inapplicable because the index cannot match the skip scan query pattern",
                    );
                }
            }
            continue;
        }
        if path.force_skip_scan {
            kept.clear();
            kept.push(path);
            *paths = kept;
            return true;
        }
        kept.push(path);
    }
    *paths = kept;
    false
}

/// Go `matchesSkipScan`: whether a path can satisfy a property with
/// `SkipScanInfo`. A match requires all of the following:
///
/// - The path is an ordered TiKV full scan without access conditions or
///   filters. It uses a clustered common handle or a covering index scan, and
///   is neither an index merge path nor excluded by a `NO_SKIP_SCAN` hint.
/// - The index is a local B-tree without multi-valued keys, a partial-index
///   predicate, or prefix-indexed columns.
/// - The sort items are nonempty and use one scan direction. Their
///   non-virtual grouping columns match the full-length columns of the
///   declared leftmost key prefix one-to-one. The prefix must provide the
///   order directly, without range grouping.
/// - A target column is non-virtual and is the full-length declared key
///   column immediately after the grouping prefix. If there is no target and
///   the grouping prefix covers the entire unique key, at least one key
///   column must be nullable.
///
/// The first answer requires the prefix to follow the sort items' order; the
/// second is also true for matches that only permute the grouping columns.
pub(super) fn matches_skip_scan(ds: &DataSource, path: &AccessPath, prop: &PhysicalProperty) -> (bool, bool) {
    const NO: (bool, bool) = (false, false);
    let (Some(skip), Some(index_handle)) = (&prop.skip_scan_info, path.index.as_ref()) else {
        return NO;
    };
    let index = index_handle.read();
    if path.store_type != tidb_kv::store_type::StoreType::TiKv
        || path.force_no_keep_order
        || !path.partial_index_paths.is_empty()
        || !path.partial_alternative_index_paths.is_empty()
        || !path.access_conds.is_empty()
        || !path.index_filters.is_empty()
        || !path.table_filters.is_empty()
        || !tidb_ranger::types::has_full_range(&path.ranges, false)
        || index.global
        || index.mv_index
        || !index.condition_expr_string.is_empty()
        || index.tp != tidb_ast::IndexType::BTREE
        || index.has_prefix_index()
        || ds.no_skip_scan_indexes.iter().any(|name| name == index.name.lowercase())
    {
        return NO;
    }
    let key: Vec<(&tidb_expr::column::Column, i64)> = if path.is_table_path() {
        if !path.is_common_handle_path {
            return NO;
        }
        ds.common_handle_cols.iter().zip(ds.common_handle_lens.iter().copied()).collect()
    } else {
        if !path.is_single_scan.unwrap_or(false) {
            return NO;
        }
        path.idx_cols.iter().map(|(col, len)| (col, *len)).collect()
    };
    let n = prop.sort_items.len();
    if !prop.all_same_order().0 || n == 0 || n > index.columns.len() || n > key.len() {
        return NO;
    }
    if let Some(target) = &skip.target_col {
        let is_next_key_column = n < index.columns.len()
            && key.get(n).is_some_and(|(col, len)| *len == UNSPECIFIED_LENGTH && col.unique_id == target.unique_id);
        if !is_next_key_column || target.virtual_expr.is_some() {
            return NO;
        }
    } else if n == index.columns.len() && index.unique {
        // A secondary unique key can still have repeated NULL prefixes.
        let nullable = index.columns.iter_deref().any(|col| {
            let offset = usize::try_from(col.read().offset).unwrap_or(usize::MAX);
            ds.table_info.as_ref().is_some_and(|table| {
                table
                    .read()
                    .columns
                    .get(offset)
                    .is_some_and(|info| info.read().get_flag() & tidb_mysql::NotNullFlag as u64 == 0)
            })
        });
        if !nullable {
            return NO;
        }
    }
    drop(index);

    if prop.sort_items.iter().any(|item| item.col.virtual_expr.is_some()) {
        return NO;
    }
    // Each grouping column holds one place of the prefix.
    let mut unplaced: Vec<&SortItem> = prop.sort_items.iter().collect();
    let mut reordered = Vec::with_capacity(n);
    for (col, len) in &key[..n] {
        let position = unplaced.iter().position(|item| item.col.unique_id == col.unique_id);
        match position {
            Some(position) if *len == UNSPECIFIED_LENGTH => reordered.push(unplaced.remove(position).clone()),
            _ => return NO,
        }
    }
    let in_order = reordered
        .iter()
        .zip(&prop.sort_items)
        .all(|(prefix, item)| prefix.col.unique_id == item.col.unique_id);
    let reordered_prop;
    let sort_prop = if in_order {
        prop
    } else {
        let mut essential = prop.clone_essential_fields();
        essential.sort_items = reordered.into();
        essential.skip_scan_info = prop.skip_scan_info.clone();
        reordered_prop = essential;
        &reordered_prop
    };
    let order = super::match_property::match_property(ds, path, sort_prop);
    // The normal sort matcher can skip constant columns or use implicit handles.
    // A skip scan requires the matched columns to be the declared leftmost prefix.
    if order.result != tidb_planner_property::PhysicalPropMatchResult::Matched
        || order.matched_cols.len() != n
        || !order.matched_cols.iter().zip(&key).all(|(matched, (col, _))| matched.unique_id == col.unique_id)
    {
        return NO;
    }
    (in_order, true)
}

/// Go `hasHintedSkipScan`: whether the plan reads through a scan a
/// `SKIP_SCAN` hint chose.
pub(super) fn has_hinted_skip_scan(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::IndexScan(scan) => scan.skip_scan_hinted,
        PhysicalPlan::TableScan(scan) => scan.skip_scan_hinted,
        PhysicalPlan::IndexReader(reader) => reader.index_plan.as_deref().is_some_and(has_hinted_skip_scan),
        PhysicalPlan::TableReader(reader) => reader.table_plan.as_deref().is_some_and(has_hinted_skip_scan),
        PhysicalPlan::CTE(cte) => {
            has_hinted_skip_scan(&cte.seed_plan) || cte.recur_plan.as_deref().is_some_and(has_hinted_skip_scan)
        }
        _ => plan.children().iter().any(has_hinted_skip_scan),
    }
}

/// Go `setSkipScanRows`: the row estimate, with every NDV capped at it.
/// DataSource and partial aggregation can both emit more rows than the
/// estimate when one grouping prefix appears in several regions.
pub(crate) fn set_skip_scan_rows(plan: &mut PhysicalPlan, rows: f64) {
    let Some(stats) = plan.stats_info().cloned() else {
        return;
    };
    let mut capped = StatsInfo::new(rows, stats.col_ndvs().iter().map(|(id, ndv)| (*id, ndv.min(rows))))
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
pub(super) fn apply_skip_scan_to_cop_task(prefix_count: usize, ndv: f64, hinted: bool, cop: &mut CopTask) -> bool {
    if prefix_count == 0 {
        return true;
    }
    if !cop.keep_order || !cop.root_task_conds.is_empty() {
        return false;
    }
    let scan = if cop.index_plan_finished { cop.table_plan.as_deref_mut() } else { cop.index_plan.as_deref_mut() };
    let Some(scan) = scan else {
        return false;
    };
    let original_rows = scan.stats_count().unwrap_or(0.0);
    let rows = ndv.min(original_rows);
    match scan {
        PhysicalPlan::IndexScan(scan) => {
            scan.skip_scan = true;
            scan.skip_scan_prefix_column_count = prefix_count;
            scan.skip_scan_hinted = hinted;
        }
        PhysicalPlan::TableScan(scan) => {
            scan.skip_scan = true;
            scan.skip_scan_prefix_column_count = prefix_count;
            scan.skip_scan_hinted = hinted;
        }
        _ => return false,
    }
    set_skip_scan_rows(scan, rows);
    cop.skip_scan = true;
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_datatype::{FieldType, FieldTypeCode};
    use tidb_expr::column::Column;
    use tidb_planner_property::SkipScanInfo;

    fn column(id: i64) -> Column {
        let mut column = Column::new(id, FieldType::new(FieldTypeCode::LongLong));
        column.id = id;
        column
    }

    /// A covering index path over `keys`, whose last `implicit` columns the
    /// index does not declare.
    fn index_path(keys: &[i64], implicit: usize) -> AccessPath {
        let index = tidb_model::GoShared::new(tidb_model::IndexInfo {
            tp: tidb_ast::IndexType::BTREE,
            columns: keys[..keys.len() - implicit]
                .iter()
                .map(|id| tidb_model::IndexColumn {
                    name: tidb_ast::CiString::new(&id.to_string()),
                    offset: id - 1,
                    length: -1,
                    ..tidb_model::IndexColumn::default()
                })
                .collect::<Vec<_>>()
                .into(),
            ..tidb_model::IndexInfo::default()
        });
        let mut path = AccessPath::index_path(index);
        path.idx_cols = keys.iter().map(|id| (column(*id), -1)).collect();
        path.is_single_scan = Some(true);
        path.ranges = tidb_ranger::points::full_range().into();
        path
    }

    /// Go `TestSkipScanCandidateProperties`' path matrix (74ee836aa85): the
    /// first answer needs the grouping order, the second only the prefix.
    #[test]
    fn matches_skip_scan_by_prefix_target_and_order() {
        let prop = |groups: &[i64], target: Option<i64>| PhysicalProperty {
            sort_items: groups.iter().map(|id| SortItem::new(column(*id), false)).collect(),
            skip_scan_info: Some(Box::new(SkipScanInfo { target_col: target.map(column) })),
            ..PhysicalProperty::default()
        };
        let mut ds = DataSource {
            common_handle_cols: [1, 2, 3].map(column).into(),
            common_handle_lens: vec![-1; 3],
            columns: (1..=4)
                .map(|id: i64| {
                    tidb_model::GoShared::new(tidb_model::ColumnInfo {
                        id,
                        name: tidb_ast::CiString::new(&id.to_string()),
                        ..tidb_model::ColumnInfo::default()
                    })
                })
                .collect(),
            ..DataSource::default()
        };
        ds.base.base.set_schema(Some(tidb_expr::schema::Schema::new((1..=4).map(column).collect())));
        let index = index_path(&[1, 2, 3], 0);
        let mut clustered = index_path(&[1, 2, 3], 0);
        clustered.is_common_handle_path = true;
        let mut prefix_target = index_path(&[1, 2, 3], 0);
        prefix_target.idx_cols[1].1 = 4;
        let mut no_keep_order = index_path(&[1, 2, 3], 0);
        no_keep_order.force_no_keep_order = true;
        let two = prop(&[1, 2], Some(3));
        for (name, path, prop, want) in [
            ("exact order", &index, &two, (true, true)),
            ("other order", &index_path(&[2, 1, 3], 0), &two, (false, true)),
            ("exact reversed order", &index_path(&[2, 1, 3], 0), &prop(&[2, 1], Some(3)), (true, true)),
            ("target separated by another key", &index_path(&[2, 1, 4, 3], 0), &two, (false, false)),
            ("noncontiguous grouping prefix", &index_path(&[1, 3, 2], 0), &two, (false, false)),
            ("implicit target", &index_path(&[1, 2, 3], 1), &two, (false, false)),
            ("missing leading key", &index, &prop(&[2], None), (false, false)),
            ("other target", &index, &prop(&[1], Some(3)), (false, false)),
            ("prefix-indexed target", &prefix_target, &prop(&[1], Some(2)), (false, false)),
            ("no keep order", &no_keep_order, &two, (false, false)),
            ("clustered index", &clustered, &two, (true, true)),
            ("no target", &index, &prop(&[1], None), (true, true)),
        ] {
            assert_eq!(matches_skip_scan(&ds, path, prop), want, "{name}");
        }
        let excluded = DataSource { no_skip_scan_indexes: vec![String::new()], ..DataSource::default() };
        assert_eq!(matches_skip_scan(&excluded, &index, &two), (false, false));
    }
}
