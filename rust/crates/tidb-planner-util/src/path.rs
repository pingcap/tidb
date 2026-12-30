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

//! Go `pkg/planner/util/path.go`: an access path's state as the planner
//! derives it -- the newborn candidate (`AccessPath`), the filled table and
//! index paths with their detached ranges and counts, and the index-merge
//! paths. Deriving them from a `DataSource` is core's (`stats.go`,
//! `indexmerge_path.go`), the planner's `access_path`.

use tidb_expr::column::Column;
use tidb_expr::expression::Expression;


/// Go `*util.AccessPath`, as its lists hold it: pruning and derivation hand
/// the same path on, and a writer gets its own copy of one still shared.
pub type SharedAccessPath = tidb_hack::shared::Shared<AccessPath>;

/// Go `util.AccessPath`: one candidate way of reading a `DataSource`, born
/// at enumeration (`getPossibleAccessPaths`) with its store, index and handle
/// kind, and grown in place by plan building and statistics derivation.
/// Index-merge paths are `AccessPath`s too, with partial paths.
#[derive(Clone, Debug, Default)]
pub struct AccessPath {
    /// Go `Index`: the index the path reads, or a common-handle table path's
    /// PRIMARY index (`fillContentForTablePath`).
    pub index: Option<tidb_model::GoShared<tidb_model::IndexInfo>>,
    /// Go `StoreType`.
    pub store_type: tidb_kv::store_type::StoreType,
    /// Go `IsIntHandlePath`.
    pub is_int_handle_path: bool,
    /// Go `IsCommonHandlePath`.
    pub is_common_handle_path: bool,
    /// Go `FullIdxCols` / `FullIdxColLens`: declared by `buildDataSource`,
    /// then replaced by `fillIndexPath` with the handle suffix appended. None
    /// until declared; unresolved positions remain None instead of
    /// shortening the key.
    pub full_idx_cols: Option<Vec<Option<(Column, i64)>>>,
    /// Go `IdxCols` / `IdxColLens`: the usable key prefix `fillIndexPath`
    /// derives (eligible handles included), or a common-handle table path's
    /// PRIMARY key columns, which ranges are built over.
    pub idx_cols: Vec<(Column, i64)>,
    /// Go `IsUkShardIndexPath`: a unique secondary index of more than one
    /// column led by a `tidb_shard()` generated column.
    pub is_uk_shard_index_path: bool,
    /// Go `IsSingleScan`, evaluated during pruning and refreshed at the first
    /// logical statistics derivation, before final column pruning.
    /// None means the covering decision has not been derived yet.
    pub is_single_scan: Option<bool>,
    /// Go `CountAfterAccess` with its `MinCountAfterAccess` /
    /// `MaxCountAfterAccess` skyline bounds, adjusted together.
    pub row_estimate: Option<tidb_stats::RowEstimate>,
    /// Go `Ranges`, set by `fillIndexPath` or `deriveTablePathStats`.
    pub ranges: tidb_ranger::types::SharedRanges,
    /// Go `AccessConds`.
    pub access_conds: tidb_expr::expression::SharedConditions,
    /// Go `EqCondCount`.
    pub eq_cond_count: usize,
    /// Go `EqOrInCondCount`.
    pub eq_or_in_cond_count: usize,
    /// Go `IsDNFCond`.
    pub is_dnf_cond: bool,
    /// Go `MinAccessCondsForDNFCond`.
    pub min_access_conds_for_dnf_cond: i64,
    /// Go `IndexFilters`: filters evaluated before the table lookup.
    pub index_filters: tidb_expr::expression::SharedConditions,
    /// Go `CountAfterIndex`; None until `fillIndexPath`'s caller estimates it
    /// (Go leaves 0 on a path it never filled).
    pub count_after_index: Option<f64>,
    /// How many trailing `AccessConds` `SplitCorColAccessCondFromFilters`
    /// moved from the filters: `index_col = correlated_col` equalities, at
    /// most one closing range, whose ranges are rebuilt per execution.
    pub correlated_access_count: usize,
    /// Go `ConstCols`: per `IdxCols` entry, whether it holds one value -- the
    /// ranger's `ColumnValues` pins it (`detachCondAndBuildRangeForPath`), or a
    /// full-length `index_col = correlated_col` access equality does at
    /// execution time (`markConstCol`) -- so the columns after it stay sorted.
    pub const_cols: Vec<bool>,
    /// Go `Forced`: a USE/FORCE INDEX hint names this path.
    pub forced: bool,
    /// Go `ForceKeepOrder` (`ORDER_INDEX` hint).
    pub force_keep_order: bool,
    /// Go `ForceNoKeepOrder` (`NO_ORDER_INDEX` hint).
    pub force_no_keep_order: bool,
    /// Go `ForceSkipScan`: a bound `SKIP_SCAN` hint names this path.
    pub force_skip_scan: bool,
    /// Go `IndexLookUpPushDownBy`.
    pub index_lookup_push_down_by: IndexLookUpPushDownByType,
    /// Go `NoncacheableReason`: why a plan reading this path may not enter
    /// the plan cache.
    pub noncacheable_reason: Option<String>,    /// Go `KeepIndexMergeORSourceFilter`: an OR-branch alternative holding
    /// this path still needs the source OR filter above the merge.
    pub keep_index_merge_or_source_filter: bool,    /// Go `PartialIndexPaths`: a finished index merge's partial paths -- the
    /// hinted normal intersection and the multi-valued index paths.
    pub partial_index_paths: Vec<SharedAccessPath>,
    /// Go `PartialAlternativeIndexPaths`: a union index merge's OR branches,
    /// their alternatives, each a list of partial paths -- one table or
    /// index path, or one path per value over a multi-valued index. They
    /// converge only when physical properties are known.
    pub partial_alternative_index_paths: Vec<Vec<Vec<SharedAccessPath>>>,
    /// Go `IndexMergeORSourceFilter`: the OR condition a union merge was
    /// built from.
    pub index_merge_or_source_filter: Option<Expression>,
    /// Go `TableFilters`: a table path's residual, an index path's filters
    /// that need the table row or a full prefix-index value, or an index
    /// merge's filters above the partial paths.
    pub table_filters: tidb_expr::expression::SharedConditions,
    /// Go `NotNullPredicate` (15c040c615d): an explicit query filter the
    /// index's `WHERE col IS NOT NULL` also guarantees.
    pub not_null_predicate: Option<Expression>,
    /// Go `IndexMergeIsIntersection`.
    pub index_merge_is_intersection: bool,
    /// Go `IndexMergeAccessMVIndex`.
    pub index_merge_access_mv_index: bool,
    /// Go `IndexMergeMVCoveredConds`: the JSON predicates (MEMBER OF,
    /// JSON_CONTAINS, JSON_OVERLAPS) on an MV index array column that a
    /// single-MV-index IndexMerge path turned into exact index ranges. Every
    /// row this path returns satisfies them, so a parent Selection that
    /// holds them (because they cannot be pushed down to TiKV) need not
    /// evaluate them again.
    pub index_merge_mv_covered_conds: Vec<Expression>,
}

impl AccessPath {
    /// Go `fillContentForTablePath` over a path of `store_type`: a
    /// common-handle table's path carries its PRIMARY index.
    #[must_use]
    pub fn fill_content_for_table_path(
        store_type: tidb_kv::store_type::StoreType,
        is_common_handle: bool,
        primary_index: Option<tidb_model::GoShared<tidb_model::IndexInfo>>,
    ) -> Self {
        Self {
            index: if is_common_handle { primary_index } else { None },
            store_type,
            is_int_handle_path: !is_common_handle,
            is_common_handle_path: is_common_handle,
            ..Self::default()
        }
    }

    /// An index path (`&util.AccessPath{Index: index}`).
    #[must_use]
    pub fn index_path(index: tidb_model::GoShared<tidb_model::IndexInfo>) -> Self {
        Self {
            index: Some(index),
            ..Self::default()
        }
    }

    /// Go `CountAfterAccess`, from the same estimate as its uncertainty bounds.
    #[must_use]
    pub fn count_after_access(&self) -> Option<f64> {
        self.row_estimate.map(|estimate| estimate.est)
    }

    /// Go `OnlyPointRange`: whether every range is a point on the complete
    /// key. A common-handle path's ranges are over the primary key, also when
    /// its `index` is a columnar one; `table_info` is read for such a path
    /// only.
    #[must_use]
    pub fn only_point_range(&self, table_info: &tidb_model::GoShared<tidb_model::TableInfo>) -> bool {
        if self.is_int_handle_path {
            return self.ranges.iter().all(tidb_ranger::Range::is_point_nullable);
        }
        let primary = self.is_common_handle_path.then(|| table_info.read().get_primary_key()).flatten();
        let columns = primary.as_ref().or(self.index.as_ref()).map_or(0, |index| index.read().columns.len());
        self.ranges
            .iter()
            .all(|range| range.is_point_non_nullable() && range.high_val.len() == columns)
    }

    /// Go `IsTablePath`: a handle path, or a TiFlash path over an index.
    #[must_use]
    pub fn is_table_path(&self) -> bool {
        self.is_int_handle_path
            || self.is_common_handle_path
            || (self.index.is_some() && self.is_tiflash_path())
    }

    /// Go `IsTiKVTablePath`.
    #[must_use]
    pub fn is_tikv_table_path(&self) -> bool {
        (self.is_int_handle_path || self.is_common_handle_path)
            && self.store_type == tidb_kv::store_type::StoreType::TiKv
    }

    /// Go `IsTiFlashSimpleTablePath`.
    #[must_use]
    pub fn is_tiflash_simple_table_path(&self) -> bool {
        self.is_tiflash_path() && self.index.is_none()
    }

    /// Go `IsUndetermined`: a multi-valued or partial index path, whose
    /// usability is only known later.
    #[must_use]
    pub fn is_undetermined(&self) -> bool {
        if self.is_table_path() {
            return false;
        }
        self.index.as_ref().is_some_and(|index| {
            let index = index.read();
            index.mv_index || !index.condition_expr_string.is_empty()
        })
    }

    /// A path served by TiFlash (Go `StoreType == kv.TiFlash`).
    #[must_use]
    pub fn is_tiflash_path(&self) -> bool {
        self.store_type == tidb_kv::store_type::StoreType::TiFlash
    }

    /// An index path's `IndexInfo` (`!IsTablePath()`'s `Index`).
    #[must_use]
    pub fn index_info(&self) -> Option<&tidb_model::GoShared<tidb_model::IndexInfo>> {
        if self.is_table_path() {
            None
        } else {
            self.index.as_ref()
        }
    }
}

/// Go compares `AccessPath.Index` by pointer: two paths over the same index,
/// store and handle kind are the same path.
impl PartialEq for AccessPath {
    fn eq(&self, other: &Self) -> bool {
        self.store_type == other.store_type
            && self.is_int_handle_path == other.is_int_handle_path
            && self.is_common_handle_path == other.is_common_handle_path
            && match (&self.index, &other.index) {
                (Some(left), Some(right)) => left.ptr_eq(right),
                (None, None) => true,
                _ => false,
            }
    }
}

impl Eq for AccessPath {}

/// Go `util.IndexLookUpPushDownByType`.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum IndexLookUpPushDownByType {
    /// Go `IndexLookUpPushDownNone`.
    #[default]
    None,
    /// Go `IndexLookUpPushDownByHint`.
    Hint,
    /// Go `IndexLookUpPushDownBySysVar`.
    SysVar,
}

#[cfg(test)]
mod tests {
    use tidb_datatype::Datum;
    use tidb_model::{GoShared, IndexColumn, IndexInfo, TableInfo};
    use tidb_ranger::Range;

    use super::AccessPath;

    fn range(low: &[Datum], high: &[Datum]) -> Range {
        Range {
            collators: tidb_ranger::types::Collators::from_elem(tidb_charset::Collation::Binary, low.len()),
            low_val: low.to_vec().into(),
            high_val: high.to_vec().into(),
            low_exclude: false,
            high_exclude: false,
        }
    }

    fn index(columns: usize, primary: bool) -> IndexInfo {
        IndexInfo {
            primary,
            unique: primary,
            columns: (0..columns).map(|_| IndexColumn::default()).collect::<Vec<_>>().into(),
            ..IndexInfo::default()
        }
    }

    /// Go `TestOnlyPointRange` (`pkg/planner/util/path_test.go`).
    #[test]
    fn only_point_range() {
        let null_point = range(&[Datum::Null], &[Datum::Null]);
        let one_point = range(&[Datum::Int(1)], &[Datum::Int(1)]);
        let one_to_two = range(&[Datum::Int(1)], &[Datum::Int(2)]);
        let check = |path: &AccessPath, ranges: &[&Range], table: &GoShared<TableInfo>| {
            let mut path = path.clone();
            path.ranges = ranges.iter().map(|range| (*range).clone()).collect::<Vec<_>>().into();
            path.only_point_range(table)
        };
        let table = GoShared::new(TableInfo::default());

        let int_handle = AccessPath { is_int_handle_path: true, ..AccessPath::default() };
        assert!(check(&int_handle, &[&null_point, &one_point], &table));
        assert!(!check(&int_handle, &[&one_point, &one_to_two], &table));

        let one_column = AccessPath::index_path(GoShared::new(index(1, false)));
        assert!(check(&one_column, &[&one_point], &table));
        assert!(!check(&one_column, &[&null_point, &one_point], &table));
        assert!(!check(&one_column, &[&one_point, &one_to_two], &table));
        assert!(!check(&AccessPath::index_path(GoShared::new(index(2, false))), &[&one_point], &table));

        // The attached columnar index has one column, but the table range is
        // encoded by a two-column clustered primary key.
        let table = GoShared::new(TableInfo {
            is_common_handle: true,
            indices: vec![index(2, true)].into(),
            ..TableInfo::default()
        });
        let common_handle =
            AccessPath { is_common_handle_path: true, index: Some(GoShared::new(index(1, false))), ..AccessPath::default() };
        let point = range(&[Datum::Int(1), Datum::Int(10)], &[Datum::Int(1), Datum::Int(10)]);
        assert!(!check(&common_handle, &[&one_point], &table));
        assert!(check(&common_handle, &[&point], &table));
        assert!(!check(&common_handle, &[&point, &one_point], &table));
    }
}
