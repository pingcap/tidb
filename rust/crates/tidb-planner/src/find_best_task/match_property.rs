//! Go `matchProperty` and `GroupRangesByCols` (`find_best_task.go`): whether
//! an access path delivers a required order, and the range groups a merge sort
//! over it reads.

use tidb_datatype::{Datum, FieldTypeCode, FieldTypeFlags, UNSPECIFIED_LENGTH};
use tidb_expr::column::Column;
use tidb_planner_core_operator_logicalop::DataSource;
use tidb_planner_property::{PhysicalPropMatchResult, PhysicalProperty};
use tidb_planner_util::path::AccessPath;
use tidb_ranger::types::{Range, Ranges};

/// Go `matchProperty`'s answer for one access path. Go leaves the range groups
/// on the path (`AccessPath.GroupedRanges`, `GroupByColIdxs`,
/// `NullsHighColIdxs`), where the next match overwrites them; here they travel
/// with the verdict they belong to.
#[derive(Clone, Debug)]
pub(super) struct OrderMatch {
    pub result: PhysicalPropMatchResult,
    /// Go `AccessPath.GroupByColIdxs`: the index columns whose per-range
    /// constants force the reader to merge-sort the range groups.
    pub group_by_col_idxs: Vec<usize>,
    /// Go `AccessPath.NullsHighColIdxs`: the index columns whose NULL ranges
    /// are split into groups of their own, so the merge sort puts them last.
    pub nulls_high_col_idxs: Vec<usize>,
    /// Go `AccessPath.GroupedRanges`.
    pub grouped_ranges: Vec<Ranges>,
    /// Go `matchProperty`'s second answer (dbbbaf900ca): the index columns
    /// satisfying the sort items, in sort-item order; empty for a failed
    /// match and for the integer-handle path.
    pub matched_cols: Vec<Column>,
}

impl OrderMatch {
    pub(super) const NOT_MATCHED: Self = Self {
        result: PhysicalPropMatchResult::NotMatched,
        group_by_col_idxs: Vec::new(),
        nulls_high_col_idxs: Vec::new(),
        grouped_ranges: Vec::new(),
        matched_cols: Vec::new(),
    };

    /// The path delivers the order as it is read.
    fn in_order(matched_cols: Vec<Column>) -> Self {
        Self { result: PhysicalPropMatchResult::Matched, matched_cols, ..Self::NOT_MATCHED }
    }

    pub(super) fn matched(&self) -> bool {
        self.result.matched()
    }

    /// Go `convertToBatchPointGet`: "we don't try to satisfy the sort
    /// property with an extra merge sort", which more than one point needs.
    pub(super) fn allows_point_get(&self, points: usize) -> bool {
        points == 1 || self.result != PhysicalPropMatchResult::MatchedNeedMergeSort
    }
}

fn not_null(column: &Column) -> bool {
    column.ret_type.as_deref().is_some_and(|field_type| field_type.has_flag(FieldTypeFlags::NOT_NULL))
}

/// Go `matchProperty`: whether reading `path` satisfies the order `prop`
/// requires, outright or through a merge sort over groups of its ranges.
pub(super) fn match_property(ds: &DataSource, path: &AccessPath, prop: &PhysicalProperty) -> OrderMatch {
    if ds.is_cluster_table && !prop.is_sort_item_empty() {
        // TableScan with cluster table can't keep order.
        return OrderMatch::NOT_MATCHED;
    }
    if let (Some(search), Some(index)) = (&prop.vector_prop.search_info, &path.index) {
        let index = index.read();
        if let Some(vector) = index.vector_info.as_ref() {
            let column_id = index.columns.get(0).and_then(|column| {
                let offset = usize::try_from(column.read().offset).ok()?;
                ds.table_info.as_ref()?.read().columns.get(offset).map(|column| column.read().id)
            });
            let matched = column_id == Some(search.column.id)
                && tidb_model::indexable_fn_name_to_distance_metric(&search.distance_fn_name.to_lowercase())
                    == Some(&*vector.read().distance_metric);
            return if matched { OrderMatch::in_order(Vec::new()) } else { OrderMatch::NOT_MATCHED };
        }
    }
    if path.is_int_handle_path {
        let (Some(pk_col), [item]) = (
            ds.base.base.schema().and_then(|schema| ds.get_pk_is_handle_col(schema)),
            prop.sort_items.as_slice(),
        ) else {
            return OrderMatch::NOT_MATCHED;
        };
        if item.col.unique_id != pk_col.unique_id || (path.is_tiflash_path() && item.desc) {
            return OrderMatch::NOT_MATCHED;
        }
        return OrderMatch::in_order(Vec::new());
    }

    // Match SortItems physical property.
    // When the prop is empty or `all` is false, `matchProperty` is better to be `PropNotMatched` because
    // it needs not to keep order for index scan.
    let (all, _) = prop.all_same_order();
    if prop.is_sort_item_empty() || !all {
        return OrderMatch::NOT_MATCHED;
    }

    // For non-unique secondary indexes on CommonHandle tables, the index physically
    // stores (index_cols, PK_cols). Build an effective column list that includes the
    // PK suffix so that ORDER BY on PK columns can be recognised.
    //
    // Skip this when CommonHandleVersion == 0 with new collation enabled and
    // the handle contains non-binary string columns. In v0, string handle columns
    // are stored as sortKey bytes (collation weight), not original values. If we
    // extend idxCols and the query triggers PropMatchedNeedMergeSort (e.g. IN
    // predicate), the merge-sort comparator would apply the column's collation to
    // sortKey bytes, producing incorrect ordering.
    let mut idx_cols: smallvec::SmallVec<[(&Column, i64); 8]> =
        path.idx_cols.iter().map(|(column, length)| (column, *length)).collect();
    let stores_common_handle = path.index.as_ref().is_some_and(|index| {
        let index = index.read();
        !index.unique && !index.primary && index.columns.len() == path.idx_cols.len()
    });
    if stores_common_handle
        && ds.is_common_handle()
        && ds.common_handle_lens.len() == ds.common_handle_cols.len()
        && !ds.has_v0_new_collation_string_handle()
    {
        for (handle, length) in ds.common_handle_cols.iter().zip(&ds.common_handle_lens) {
            if !idx_cols.iter().any(|(column, _)| column.unique_id == handle.unique_id) {
                idx_cols.push((handle, *length));
            }
        }
    }
    if idx_cols.len() < prop.sort_items.len() {
        return OrderMatch::NOT_MATCHED;
    }

    // Basically, if `prop.SortItems` is the prefix of `idxCols`, then the property is matched.
    // However, some columns of `path.IdxCols` may be evaluated as constant (Case 2: `path.ConstCols`), or be a
    // list of constant values (Case 3): for `SELECT * FROM t WHERE a IN (1,2,3) ORDER BY b, c`, `idx_a_b_c`
    // answers with 3 ranges and a merge sort.
    //
    // A sort item with NullsHigh on a nullable column is special: the index returns NULLs first. For the first
    // matched sort item, we split the ranges into a NULL part and a non-NULL part and merge sort them, which puts
    // the NULLs last. See GroupRangesByCols.
    let mut matched_cols = Vec::with_capacity(prop.sort_items.len());
    let mut group_by_col_idxs = Vec::new();
    let mut nulls_high_col_idxs = Vec::new();
    let mut col_idx = 0;
    for (i, item) in prop.sort_items.iter().enumerate() {
        loop {
            let Some(&(column, length)) = idx_cols.get(col_idx) else {
                return OrderMatch::NOT_MATCHED;
            };
            // Case 1: this sort item is satisfied by the index column, go to match the next sort item.
            if length == UNSPECIFIED_LENGTH && sort_item_matches_index_column(&item.col, column) {
                if item.nulls_high && !not_null(column) {
                    // Splitting only works when the index columns before this one are constant in each range,
                    // and the merge sort only supports index scans.
                    if i > 0 || path.index.is_none() || path.is_common_handle_path {
                        return OrderMatch::NOT_MATCHED;
                    }
                    nulls_high_col_idxs.push(col_idx);
                }
                matched_cols.push(column.clone());
                col_idx += 1;
                break;
            }
            // Below: this sort item is not satisfied by the index column.
            // Case 2: the accessed range on this index column is a single constant value, so we can skip this
            // column and try to use the next index column to satisfy this sort item.
            if !path.const_cols.get(col_idx).copied().unwrap_or(false) {
                // Case 4: cannot satisfy this sort item, the path cannot match the required property.
                if !path.ranges.iter().all(|range| range_col_is_point(range, col_idx)) {
                    return OrderMatch::NOT_MATCHED;
                }
                // Case 3: the accessed range on this index column is a constant value in each range respectively,
                // we can also skip this column and try the next index column. But we need to record this column
                // as a "group by" column, because we need to do a merge sort on these ranges later.
                group_by_col_idxs.push(col_idx);
            }
            col_idx += 1;
        }
    }
    if group_by_col_idxs.is_empty() && nulls_high_col_idxs.is_empty() {
        return OrderMatch::in_order(matched_cols);
    }
    // A skip scan reads the prefix in order; it cannot merge-sort range groups.
    if prop.skip_scan_info.is_some() {
        return OrderMatch::NOT_MATCHED;
    }
    // Ranges on correlated columns are placeholders here and are not single values yet. They are rebuilt
    // from the outer row, and checked by GroupRangesByCols, when the executor opens the scan.
    let mut check_points = true;
    for cond in path.access_conds.iter() {
        if !tidb_expr::expr_util::predicates::contain_correlated_column(std::slice::from_ref(cond)) {
            continue;
        }
        check_points = false;
        // A correlated TIMESTAMP bound can be calendar-invalid for some outer rows. The rebuilt range then
        // falls back to a wider one with the predicate kept as a filter (see
        // SplitCorColAccessCondFromFilters), so the columns before a NULLs-high column are no longer
        // single values and the NULLs cannot be split off.
        let cond_cols = tidb_expr::simple_expr::extract_columns(cond);
        let widened = nulls_high_col_idxs.iter().flat_map(|&idx| &idx_cols[..idx]).any(|(column, _)| {
            column.ret_type.as_deref().is_some_and(|ft| ft.code() == FieldTypeCode::Timestamp)
                && cond_cols.iter().any(|cond_col| cond_col.unique_id == column.unique_id)
        });
        if widened {
            return OrderMatch::NOT_MATCHED;
        }
    }
    let Ok(grouped_ranges) = group_ranges(&path.ranges, &group_by_col_idxs, &nulls_high_col_idxs, check_points) else {
        return OrderMatch::NOT_MATCHED;
    };
    // Multiple ranges can be put into one cop task. But when we group them, they are forced to be split into
    // multiple cop tasks. This can cause large overhead besides the merge sort operation itself.
    // After some performance tests, we set a threshold here to limit the max number of groups to prevent this
    // overhead becomes too large unexpectedly.
    const MAX_GROUP_COUNT: usize = 2048;
    if grouped_ranges.len() > MAX_GROUP_COUNT {
        return OrderMatch::NOT_MATCHED;
    }
    // With nullsHighColIdxs we always merge sort, even when the ranges contain no NULLs, because rebuilt
    // ranges (plan cache, correlated columns) may contain them.
    if grouped_ranges.is_empty() && nulls_high_col_idxs.is_empty() {
        return OrderMatch::in_order(matched_cols);
    }
    OrderMatch {
        result: PhysicalPropMatchResult::MatchedNeedMergeSort,
        group_by_col_idxs,
        nulls_high_col_idxs,
        grouped_ranges,
        matched_cols,
    }
}

/// Go `matchProperty`'s Case 1 test (dbbbaf900ca): the index column is the
/// sort column, or -- `EqualByExprAndID`, since several expression indexes
/// repeating one expression each own a hidden generated column and the sort
/// item was substituted with only one of them -- a generated column of the
/// same expression with the same nullability (INSERT IGNORE can coerce NULL
/// to a zero value in a NOT NULL generated column, so equal expressions
/// alone do not guarantee equal ordering).
pub(super) fn sort_item_matches_index_column(sort_col: &Column, index_col: &Column) -> bool {
    sort_col.unique_id == index_col.unique_id
        || (not_null(sort_col) == not_null(index_col) && sort_col.equal_by_expr_and_id_column(index_col))
}

/// Go `GroupRangesByCols`: groups the ranges by the values of the columns
/// `group_by_col_idxs`. Then, for each column in `nulls_high_col_idxs`, every
/// group is split into the ranges where that column is NULL and the ranges
/// where it is not. A keep-order scan returns NULLs first, so a merge sort that
/// orders NULLs high needs them in separate groups. The index columns before a
/// `nulls_high_col_idxs` column must be constant within each range.
///
/// Empty without any such column: the scan has no groups.
///
/// The grouping is only valid when those columns hold a single value in each
/// range. That is checked when the plan is built, but ranges rebuilt later
/// (plan cache parameters, correlated columns) can lose it: `c = ? OR c = ?`
/// gives two point ranges for (1, 3) and one range [1,2] for (1, 2).
///
/// # Errors
/// Such a range, with which a cached plan is abandoned and the statement
/// planned again; or a value that does not encode.
pub fn group_ranges_by_cols(
    ranges: &[Range],
    group_by_col_idxs: &[usize],
    nulls_high_col_idxs: &[usize],
) -> Result<Vec<Ranges>, String> {
    if group_by_col_idxs.is_empty() && nulls_high_col_idxs.is_empty() {
        return Ok(Vec::new());
    }
    group_ranges(ranges, group_by_col_idxs, nulls_high_col_idxs, true)
}

/// Go `groupRangesByCols`: `GroupRangesByCols` with the single-value check made
/// optional. Only `matchProperty` turns it off, for the placeholder ranges of
/// correlated columns.
fn group_ranges(
    ranges: &[Range],
    group_by_col_idxs: &[usize],
    nulls_high_col_idxs: &[usize],
    check_points: bool,
) -> Result<Vec<Ranges>, String> {
    if check_points {
        for range in ranges {
            if let Some(index) = group_by_col_idxs.iter().find(|&&index| !range_col_is_point(range, index)) {
                return Err(format!("unexpected range {} when grouping by index column {index}", range.to_display_string()));
            }
            if let Some(index) = nulls_high_col_idxs
                .iter()
                .find(|&&index| !(0..index).all(|prefix| range_col_is_point(range, prefix)))
            {
                return Err(unexpected_null_split(range, *index));
            }
        }
    }
    let mut groups = if group_by_col_idxs.is_empty() {
        vec![ranges.to_vec()]
    } else {
        group_ranges_by_col_values(ranges, group_by_col_idxs)?
    };
    for &index in nulls_high_col_idxs {
        let mut split = Vec::with_capacity(2 * groups.len());
        for group in groups {
            let (non_null, null) = split_ranges_by_null(group, index)?;
            split.extend([non_null, null].into_iter().filter(|part| !part.is_empty()));
        }
        groups = split;
    }
    Ok(groups)
}

/// Go `groupRangesByColValues`: ranges that agree on the group-by columns form
/// one group. Go collects a map's values, so its group order is unspecified;
/// the first-appearance order used here is one valid order.
fn group_ranges_by_col_values(ranges: &[Range], group_by_col_idxs: &[usize]) -> Result<Vec<Ranges>, String> {
    let mut positions: hashbrown::HashMap<Vec<u8>, usize> = hashbrown::HashMap::new();
    let mut groups: Vec<Ranges> = Vec::new();
    for range in ranges {
        let datums: Vec<Datum> = group_by_col_idxs.iter().map(|&index| range.low_val[index].clone()).collect();
        // We just use it to group the values, so any time zone is ok.
        let key = tidb_codec::encode_value(&datums).map_err(|error| format!("{error:?}"))?;
        let position = *positions.entry(key).or_insert_with(|| {
            groups.push(Vec::new());
            groups.len() - 1
        });
        groups[position].push(range.clone());
    }
    Ok(groups)
}

/// Go `rangeColIsPoint`: whether the range restricts index column `index` to
/// one value.
fn range_col_is_point(range: &Range, index: usize) -> bool {
    let (Some(low), Some(high)) = (range.low_val.get(index), range.high_val.get(index)) else {
        return false;
    };
    let collation = range.collators.get(index).copied().unwrap_or(tidb_charset::Collation::Binary);
    matches!(low.compare(high, collation), Ok(std::cmp::Ordering::Equal))
}

fn unexpected_null_split(range: &Range, index: usize) -> String {
    format!("unexpected range {} when splitting NULLs of index column {index}", range.to_display_string())
}

/// Go `splitRangesByNull`: splits the ranges into the parts where the index
/// column `index` is not NULL and is NULL. The columns before `index` must be
/// constant within each range.
fn split_ranges_by_null(ranges: Ranges, index: usize) -> Result<(Ranges, Ranges), String> {
    let (mut non_null, mut null) = (Ranges::new(), Ranges::new());
    for range in ranges {
        let width = range.low_val.len();
        if range.high_val.len() != width || width < index {
            return Err(unexpected_null_split(&range, index));
        }
        if width > index && !matches!(range.low_val[index], Datum::Null) {
            non_null.push(range);
            continue;
        }
        if width > index && matches!(range.high_val[index], Datum::Null) {
            null.push(range);
            continue;
        }
        // The range spans NULL and non-NULL values of the column: either the column is not constrained
        // (width == index), or the range is [NULL, x] on the last column.
        if width > index + 1 || (width == index && (range.low_exclude || range.high_exclude)) {
            return Err(unexpected_null_split(&range, index));
        }
        let bound = |last: Datum| range.low_val[..index].iter().cloned().chain([last]).collect();
        let mut collators = tidb_ranger::types::Collators::from_slice(&range.collators[..index]);
        collators.push(tidb_charset::Collation::Binary);
        if !range.low_exclude {
            null.push(Range {
                low_val: bound(Datum::Null),
                high_val: bound(Datum::Null),
                collators: collators.clone(),
                low_exclude: false,
                high_exclude: false,
            });
        }
        let (mut high, mut high_exclude) = (Datum::MaxValue, false);
        if width > index {
            high = range.high_val[index].clone();
            high_exclude = range.high_exclude;
            collators[index] = range.collators[index];
        }
        non_null.push(Range {
            low_val: bound(Datum::MinNotNull),
            high_val: bound(high),
            collators,
            low_exclude: false,
            high_exclude,
        });
    }
    Ok((non_null, null))
}
