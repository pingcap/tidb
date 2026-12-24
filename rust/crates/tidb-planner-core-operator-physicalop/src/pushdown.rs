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

//! The physical scans' filter splits over Go's push-down admission
//! (`expression.CanExprsPushDown` / `PushDownExprs`, which are
//! [`tidb_expr::infer_pushdown`]'s): `physicalop.SplitSelCondsWithVirtualColumn`
//! and `extractFiltersForIndexMerge`.

use tidb_expr::expression::{Expression, SharedConditions};
use tidb_expr::infer_pushdown::can_exprs_push_down_reporting;

/// Go SplitSelCondsWithVirtualColumn followed by PushDownExprs for scan filters.
/// The second list remains on the root task until reader conversion.
pub fn split_scan_filters(
    filters: SharedConditions,
    store: tidb_kv::store_type::StoreType,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    report: &dyn Fn(String),
) -> (SharedConditions, Vec<Expression>) {
    let (ordinary, mut root) = split_virtual_column_filters(filters);
    let (pushed, rejected) = split_pushable_filters(ordinary, store, blacklist, report);
    root.extend(rejected);
    (pushed, root)
}

/// Go `indexJoinProbeSideLargeInNotInThreshold`.
const INDEX_JOIN_PROBE_SIDE_LARGE_IN_NOT_IN_THRESHOLD: usize = 10_000;

/// Go `splitLargeInListFiltersForIndexJoinProbe`: a filter holding a long IN
/// list stays in TiDB, because an index join would send it with every probe
/// batch.
pub fn split_large_in_list_filters_for_index_join_probe(filters: SharedConditions) -> (SharedConditions, Vec<Expression>) {
    split_off(filters, contains_large_in_list)
}

/// Go `containsLargeInList`.
fn contains_large_in_list(filter: &Expression) -> bool {
    let Expression::ScalarFunction(function) = filter else {
        return false;
    };
    let args = function.get_args();
    (function.func_name.lowercase() == "in" && args.len() > INDEX_JOIN_PROBE_SIDE_LARGE_IN_NOT_IN_THRESHOLD + 1)
        || args.iter().any(contains_large_in_list)
}

/// Go `PushDownExprs`: the filters `store` evaluates, then the rest.
pub fn split_pushable_filters(
    filters: SharedConditions,
    store: tidb_kv::store_type::StoreType,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    report: &dyn Fn(String),
) -> (SharedConditions, Vec<Expression>) {
    split_off(filters, |filter| {
        !can_exprs_push_down_reporting(std::slice::from_ref(filter), store, blacklist, report)
    })
}

/// Moves the filters `leaves` picks into the second list; when none leaves,
/// the first is still the list every other holder shares. `leaves` is asked
/// once per filter, in order: it reports what it refuses.
fn split_off(filters: SharedConditions, leaves: impl Fn(&Expression) -> bool) -> (SharedConditions, Vec<Expression>) {
    let picked: smallvec::SmallVec<[bool; 16]> = filters.iter().map(leaves).collect();
    if !picked.contains(&true) {
        return (filters, Vec::new());
    }
    let side = |want: bool| filters.iter().zip(&picked).filter(move |(_, left)| **left == want).map(|(filter, _)| filter.clone());
    (side(false).collect(), side(true).collect())
}

/// Go `extractFiltersForIndexMerge`: a filter TiKV can evaluate is pushed,
/// one only another engine can evaluate stays for the root task, and one no
/// engine can evaluate is dropped -- predicate push-down's `kv.UnSpecified`
/// split left it in the Selection above the DataSource, which evaluates it.
pub fn extract_filters_for_index_merge(
    filters: Vec<Expression>,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    report: &dyn Fn(String),
) -> (Vec<Expression>, Vec<Expression>) {
    use tidb_kv::store_type::StoreType;

    let mut pushed = Vec::new();
    let mut remaining = Vec::new();
    for expr in filters {
        if can_exprs_push_down_reporting(std::slice::from_ref(&expr), StoreType::TiKv, blacklist, report) {
            pushed.push(expr);
        } else if can_exprs_push_down_reporting(
            std::slice::from_ref(&expr),
            StoreType::Unspecified,
            blacklist,
            report,
        ) {
            remaining.push(expr);
        }
    }
    (pushed, remaining)
}

/// Go `BuildIndexMergeTableScan`'s filter split: `extractFiltersForIndexMerge`,
/// then `SplitSelCondsWithVirtualColumn` over the pushed filters, whose
/// virtual-column conditions join the root ones after the engine residue.
pub fn split_index_merge_table_filters(
    filters: Vec<Expression>,
    blacklist: &tidb_expr::infer_pushdown::ExprPushDownBlacklist,
    report: &dyn Fn(String),
) -> (Vec<Expression>, Vec<Expression>) {
    let (pushed, mut remaining) = extract_filters_for_index_merge(filters, blacklist, report);
    let (pushed, virtual_remaining) = split_virtual_column_filters(pushed.into());
    remaining.extend(virtual_remaining);
    (pushed.into(), remaining)
}

/// Go SplitSelCondsWithVirtualColumn, kept separate for index/table phase order.
pub fn split_virtual_column_filters(filters: SharedConditions) -> (SharedConditions, Vec<Expression>) {
    split_off(filters, has_virtual_column)
}

fn has_virtual_column(condition: &Expression) -> bool {
    tidb_expr::simple_expr::any_column(condition, &|column| column.virtual_expr.is_some())
}
