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

//! The multi-valued index half of Go `pkg/planner/core/indexmerge_path.go`.
//!
//! A multi-valued (MV) index files one entry per array element, so a scan of
//! it can return one row several times and misses every row whose array is
//! empty. Go therefore reads it only through an IndexMerge whose partial
//! paths each scan ONE element value: `v MEMBER OF (a)` is one partial,
//! `json_overlaps(a, '[1,2]')` a union of two, `json_contains(a, '[1,2]')` an
//! intersection of two. These are the function boundaries Go draws, under
//! their Go names.
//!
//! One representation difference: Go's expression tree carries the implicit
//! `cast(x, json BINARY)` that `newBaseBuiltinFuncWithTp` wraps around a JSON
//! function's non-JSON argument, and `unwrapJSONCast` strips it again. This
//! port's tree holds the argument itself, so [`unwrap_json_argument`] reads a
//! non-JSON argument as that cast's operand, and [`json_array_expr_to_exprs`]
//! builds the cast Go would have built before evaluating it.

use std::collections::{BTreeMap, HashMap};

use super::index_merge::{
    enumerated_indexes, estimate_partial_index_ranges, is_in_index_merge_hints,
};

use super::AccessPathDerivationContext;
use tidb_datatype::{Datum, EvalType, FieldType, FieldTypeCode};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_planner_core_base::PlanError;
use tidb_planner_core_operator_logicalop::DataSource;
use tidb_planner_util::path::AccessPath;
use tidb_ranger::points::ExpressionEvaluator;

/// Go's access-filter types (`unspecifiedFilterTp` is the absent value).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AccessFilterType {
    /// Go `eqOrInOnNonMVColTp`.
    EqOrInOnNonMvCol,
    /// Go `multiValuesOROnMVColTp`: `json_overlaps` with several values.
    MultiValuesOrOnMvCol,
    /// Go `multiValuesANDOnMVColTp`: `json_contains` with several values.
    MultiValuesAndOnMvCol,
    /// Go `singleValueOnMVColTp`.
    SingleValueOnMvCol,
    /// Go `rangeOnNonMVColTp`: a comparison (>, >=, <, <=) between a
    /// non-array index column and a constant. It can only be the last access
    /// filter of a path: every column before it must be a point, and no
    /// column after it can be used.
    RangeOnNonMvCol,
}

/// Go `PrepareIdxColsAndUnwrapArrayType`: the index's columns from the
/// table's `TblColsByID`, an ARRAY column replaced by a clone typed as its
/// element (with the binary collation). `check_only_1_array` refuses an
/// index without exactly one ARRAY column.
pub(crate) fn prepare_idx_cols_and_unwrap_array_type(
    ds: &DataSource,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    check_only_1_array: bool,
) -> Option<Vec<Column>> {
    let mut array_columns = 0;
    let mut columns = Vec::with_capacity(index.read().columns.len());
    for key in index.read().columns.iter_deref() {
        let column = ds.table_columns.get(key.read().offset as usize)?.clone();
        if column.get_static_type().is_some_and(FieldType::is_array) {
            array_columns += 1;
        }
        columns.push(unwrap_array_column(column));
    }
    if check_only_1_array && array_columns != 1 {
        return None;
    }
    Some(columns)
}

/// `PrepareIdxColsAndUnwrapArrayType`'s per-column step: an ARRAY column
/// becomes a clone typed as its element, with the binary collation (`JSON-
/// ARRAY(INT) --> INT`); any other column is returned as is. A partial scan
/// over an MV index reads and decodes its keys with this type.
pub(crate) fn unwrap_array_column(mut column: Column) -> Column {
    if let Some(mut element) = column
        .get_static_type()
        .filter(|field| field.is_array())
        .map(FieldType::array_type)
    {
        element.set_charset_name("binary");
        element.set_collation_name("binary");
        column.ret_type = Some(element);
    }
    column
}

/// Go `unwrapJSONCast`: the operand of a cast with a JSON result.
fn unwrap_json_cast(expr: &Expression) -> Option<&Expression> {
    let Expression::ScalarFunction(function) = expr else {
        return None;
    };
    if !function.is_cast() || function.get_static_type()?.eval_type() != EvalType::Json {
        return None;
    }
    function.args.first()
}

/// Go `jsonArrayExpr2Exprs`: `cast('[1, 2, 3]' as JSON)` as the constants
/// `1, 2, 3` of `target_type`; a scalar is one constant. `None` when the
/// argument is not an immutable JSON value or an element does not convert.
fn json_array_expr_to_exprs(
    evaluate: &ExpressionEvaluator<'_>,
    expr: &Expression,
    target_type: &FieldType,
) -> Option<Vec<Expression>> {
    if !tidb_expr::expr_util::predicates::is_immutable_func(expr)
        || expr.static_type()?.eval_type() != EvalType::Json
    {
        return None;
    }
    let Ok(Datum::Json(json)) = evaluate.eval(expr) else {
        return None;
    };
    if json.type_code() != tidb_datatype::JSON_TYPE_CODE_ARRAY {
        return json_value_to_expr(&json, target_type).map(|single| vec![single]);
    }
    let count = json.element_count().ok()?;
    (0..count)
        .map(|position| json_value_to_expr(&json.array_get(position).ok()??, target_type))
        .collect()
}

/// Go `jsonValue2Expr`.
fn json_value_to_expr(
    value: &tidb_datatype::BinaryJSON,
    target_type: &FieldType,
) -> Option<Expression> {
    let datum = tidb_expr::convert_json_2_tp(value, target_type).ok()?;
    Some(Expression::Constant(tidb_expr::constant::Constant::new(
        datum,
        target_type.clone(),
    )))
}

/// Go `isSafeTypeConversion4MVIndexRange`: no conversion is trusted when
/// building ranges over an MV index ("converting '1' to 1 to access INT
/// MVIndex may cause some wrong result").
fn is_safe_type_conversion_for_mv_index_range(value: &Expression, index_type: &FieldType) -> bool {
    value
        .static_type()
        .is_some_and(|field| field.eval_type() == index_type.eval_type())
}

/// The JSON document a `json_contains`/`json_overlaps`/`json_memberof` call
/// on the MV column reads, and the values it tests, with Go's filter type.
fn mv_column_values(
    evaluate: &ExpressionEvaluator<'_>,
    function: &tidb_expr::scalar_function::ScalarFunction,
    target_json_path: &Expression,
    json_type: &FieldType,
) -> Option<(Vec<Expression>, AccessFilterType)> {
    match function.func_name.lowercase() {
        // (1 member of a)
        "json_memberof" => {
            if !target_json_path.equal(function.args.get(1)?) {
                return None;
            }
            let value = unwrap_json_cast(function.args.first()?)?;
            Some((vec![value.clone()], AccessFilterType::SingleValueOnMvCol))
        }
        // json_contains(a, '1')
        "json_contains" => {
            if !target_json_path.equal(function.args.first()?) {
                return None;
            }
            let values = json_array_expr_to_exprs(evaluate, function.args.get(1)?, json_type)?;
            (!values.is_empty()).then_some((values, AccessFilterType::MultiValuesAndOnMvCol))
        }
        // json_overlaps(a, '1') or json_overlaps('1', a)
        "json_overlaps" => {
            let other = if function.args.first()?.equal(target_json_path) {
                function.args.get(1)?
            } else if function.args.get(1)?.equal(target_json_path) {
                function.args.first()?
            } else {
                return None;
            };
            let values = json_array_expr_to_exprs(evaluate, other, json_type)?;
            // Forbid an empty array for safety.
            (!values.is_empty()).then_some((values, AccessFilterType::MultiValuesOrOnMvCol))
        }
        _ => None,
    }
}

/// Go `checkAccessFilter4IdxCol`: whether `filter` can access `idx_col`, and
/// how.
pub(crate) fn check_access_filter_4_idx_col(
    evaluate: &ExpressionEvaluator<'_>,
    filter: &Expression,
    idx_col: &Column,
) -> Option<AccessFilterType> {
    let Expression::ScalarFunction(function) = filter else {
        return None;
    };
    // The virtual column on the MV index.
    if let Some(virtual_expr) = idx_col.virtual_expr.as_deref() {
        let target_json_path = unwrap_json_cast(virtual_expr)?;
        let json_type = idx_col.get_static_type()?.array_type();
        let (values, filter_type) =
            mv_column_values(evaluate, function, target_json_path, &json_type)?;
        let index_type = idx_col.get_static_type()?;
        if !values
            .iter()
            .all(|value| is_safe_type_conversion_for_mv_index_range(value, index_type))
        {
            return None;
        }
        // A one-value json_contains/json_overlaps is `1 member of (a)`.
        return Some(
            if matches!(
                filter_type,
                AccessFilterType::MultiValuesOrOnMvCol | AccessFilterType::MultiValuesAndOnMvCol
            ) && values.len() == 1
            {
                AccessFilterType::SingleValueOnMvCol
            } else {
                filter_type
            },
        );
    }
    let is_idx_col = |expr: &Expression| matches!(expr, Expression::Column(column) if column.unique_id == idx_col.unique_id);
    match function.func_name.lowercase() {
        "in" => {
            let [first, rest @ ..] = function.args.as_slice() else {
                return None;
            };
            (!rest.is_empty()
                && is_idx_col(first)
                && rest
                    .iter()
                    .all(|arg| matches!(arg, Expression::Constant(_))))
            .then_some(AccessFilterType::EqOrInOnNonMvCol)
        }
        name @ ("eq" | "gt" | "ge" | "lt" | "le") => {
            let tp = if name == "eq" {
                AccessFilterType::EqOrInOnNonMvCol
            } else {
                AccessFilterType::RangeOnNonMvCol
            };
            let [left, right] = function.args.as_slice() else {
                return None;
            };
            let column = match (left, right) {
                (Expression::Column(_), Expression::Constant(_)) => left,
                (Expression::Constant(_), Expression::Column(_)) => right,
                _ => return None,
            };
            is_idx_col(column).then_some(tp)
        }
        _ => None,
    }
}

/// Go `idxInfo.Columns[i].Length` for each index column.
pub(crate) fn declared_lengths(index: &tidb_model::GoShared<tidb_model::IndexInfo>) -> Vec<i64> {
    index
        .read()
        .columns
        .iter_deref()
        .map(|column| column.read().length)
        .collect()
}

fn is_mv_virtual_column(column: &Column) -> bool {
    column
        .virtual_expr
        .as_deref()
        .and_then(Expression::static_type)
        .is_some_and(FieldType::is_array)
}

/// Go `arrayColOffset`: the position of the array column in `idx_cols`,
/// or `idx_cols.len()` if there is none.
fn array_col_offset(idx_cols: &[Column]) -> usize {
    idx_cols
        .iter()
        .position(is_mv_virtual_column)
        .unwrap_or(idx_cols.len())
}

/// Go `isPrefixIdxCol`: whether the `i`-th index column is a prefix
/// column (its declared length, Go `idxInfo.Columns[i].Length`, neither
/// unspecified nor the column's own). A range on a prefix column cannot be
/// fully resolved by the index range, so it is not taken as an access filter
/// for a multi-valued index path. `None` is Go's nil index info.
fn is_prefix_idx_col(declared_lengths: Option<&[i64]>, i: usize, col: &Column) -> bool {
    let Some(&length) = declared_lengths.and_then(|lengths| lengths.get(i)) else {
        return false;
    };
    length != i64::from(tidb_datatype::UNSPECIFIED_LENGTH)
        && length
            != col
                .ret_type
                .as_ref()
                .map_or(i64::from(tidb_datatype::UNSPECIFIED_LENGTH), |tp| {
                    i64::from(tp.flen())
                })
}

/// Go `collectFilters4MVIndex`: for `idx(x, cast(a as array), z)`, the
/// leading run of index columns each matched by one filter becomes the
/// access filters; the rest remain. Ranges on a non-array column (`z1>1`,
/// `z1>1 and z1<10`) are only taken as the last access filters, the same
/// way ranger stops building ranges after the first non-point column of a
/// normal index; a range on a column before the array column is never an
/// access filter. `declared_lengths` are the index columns' declared
/// lengths (Go `idxInfo`).
pub(crate) fn collect_filters_4_mv_index(
    evaluate: &ExpressionEvaluator<'_>,
    filters: &[Expression],
    idx_cols: &[Column],
    declared_lengths: Option<&[i64]>,
) -> (Vec<Expression>, Vec<Expression>, Option<AccessFilterType>) {
    let mut access_type = None;
    let mut used_as_access = vec![false; filters.len()];
    let mut access_filters = Vec::new();
    let mv_col_idx = array_col_offset(idx_cols);
    for (z, column) in idx_cols.iter().enumerate() {
        let mut found = false;
        let mut stop = false;
        for (position, filter) in filters.iter().enumerate() {
            if used_as_access[position] {
                continue;
            }
            if let Some(filter_type) = check_access_filter_4_idx_col(evaluate, filter, column) {
                if filter_type == AccessFilterType::RangeOnNonMvCol {
                    if z < mv_col_idx || is_prefix_idx_col(declared_lengths, z, column) {
                        continue;
                    }
                    stop = true;
                } else if stop {
                    // a range has been taken on this column, only more ranges on it (`c>1 and c<10`) can join it.
                    continue;
                }
                access_filters.push(filter.clone());
                used_as_access[position] = true;
                found = true;
                // An access filter on the MV column overrides a normal one.
                if matches!(
                    access_type,
                    None | Some(
                        AccessFilterType::EqOrInOnNonMvCol | AccessFilterType::RangeOnNonMvCol
                    )
                ) {
                    access_type = Some(filter_type);
                }
                if !stop {
                    break;
                }
            }
        }
        if !found || stop {
            break;
        }
    }
    let remaining = filters
        .iter()
        .zip(&used_as_access)
        .filter(|(_, used)| !**used)
        .map(|(filter, _)| filter.clone())
        .collect();
    (access_filters, remaining, access_type)
}

/// Go `CollectFilters4MVIndexMutations`: like
/// [`collect_filters_4_mv_index`], but every filter on the MV column is a
/// separate mutation of its access slot (`(2 member of a) and (1 member of
/// a)` can only be combined at run time by intersecting handles).
fn collect_filters_for_mv_index_mutations(
    evaluate: &ExpressionEvaluator<'_>,
    filters: &[Expression],
    idx_cols: &[Column],
    declared_lengths: Option<&[i64]>,
) -> (Vec<Expression>, Option<usize>, Vec<Expression>) {
    let mut used_as_access = vec![false; filters.len()];
    let mut mutations = Vec::new();
    let mut mv_col_offset = None;
    let mut access_filters = Vec::new();
    let mv_col_idx = array_col_offset(idx_cols);
    for (offset, column) in idx_cols.iter().enumerate() {
        let mut found = false;
        let mut stop = false;
        for (position, filter) in filters.iter().enumerate() {
            if used_as_access[position] {
                continue;
            }
            let Some(filter_type) = check_access_filter_4_idx_col(evaluate, filter, column) else {
                continue;
            };
            if is_mv_virtual_column(column) {
                mutations.push(filter.clone());
                if mv_col_offset.is_none() {
                    mv_col_offset = Some(offset);
                    access_filters.push(filter.clone());
                }
                used_as_access[position] = true;
                found = true;
                continue;
            }
            if filter_type == AccessFilterType::RangeOnNonMvCol {
                if offset < mv_col_idx || is_prefix_idx_col(declared_lengths, offset, column) {
                    continue;
                }
                // ranges can only be the last access filters, see collect_filters_4_mv_index.
                stop = true;
            } else if stop {
                continue;
            }
            // Go keeps collecting (no break) so every MV mutation is seen.
            access_filters.push(filter.clone());
            used_as_access[position] = true;
            found = true;
        }
        if !found || stop {
            break;
        }
    }
    (access_filters, mv_col_offset, mutations)
}

/// Go `buildPartialPath4MVIndex`: one partial path over the MV index whose
/// access filters must ALL become access conditions.
fn build_partial_path_for_mv_index(
    ds: &DataSource,
    ctx: &AccessPathDerivationContext<'_>,
    access_filters: &[Expression],
    idx_cols: &[Column],
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
) -> Result<Option<AccessPath>, PlanError> {
    let declared_lengths = index
        .read()
        .columns
        .iter_deref()
        .map(|key| key.read().length)
        .collect::<Vec<_>>();
    let columns = idx_cols
        .iter()
        .cloned()
        .zip(mv_index_column_lengths(idx_cols, &declared_lengths))
        .collect::<Vec<_>>();
    let (cols, lengths): (Vec<_>, Vec<_>) = columns.iter().cloned().unzip();
    let detached = ctx
        .detach_index_range(access_filters, &cols, &lengths)
        .map_err(|error| match error {
            tidb_ranger::points::PointBuilderError::Eval(error) => error.into(),
            tidb_ranger::points::PointBuilderError::Value(error) => PlanError::from(
                tidb_plannererrors::ERR_INTERNAL
                    .gen_with_stack_by_args(&[(error.to_string()).into()]),
            ),
            tidb_ranger::points::PointBuilderError::Unsupported(message) => {
                PlanError::from(tidb_plannererrors::ERR_UNSUPPORTED_TYPE.gen_with_stack(message))
            }
            // Go returns `ConvertTo`'s typed error as it is.
            tidb_ranger::points::PointBuilderError::Terror(error) => PlanError::from(error),
            // Go's `errInvalidTimestampRange` never leaves the ranger: it becomes
            // a range fallback there.
            error @ tidb_ranger::points::PointBuilderError::InvalidTimestampRange => {
                PlanError::from(
                    tidb_plannererrors::ERR_INTERNAL
                        .gen_with_stack_by_args(&[error.to_string().into()]),
                )
            }
        })?;
    // Not all filters are used in this case.
    if detached.access_conds.len() != access_filters.len() || !detached.remained_conds.is_empty() {
        return Ok(None);
    }
    let full_idx_cols = columns.iter().cloned().map(Some).collect();
    let mut path = AccessPath {
        full_idx_cols: Some(full_idx_cols),
        idx_cols: columns,
        ranges: detached.ranges,
        access_conds: detached.access_conds,
        eq_cond_count: detached.eq_cond_count,
        eq_or_in_cond_count: detached.eq_or_in_count,
        is_dnf_cond: detached.is_dnf_cond,
        min_access_conds_for_dnf_cond: detached.min_access_conds_for_dnf_cond,
        // Go never sets CountAfterIndex on an MV partial path.
        count_after_index: Some(0.0),
        is_single_scan: Some(false),
        ..AccessPath::index_path(index.clone())
    };
    let rows = estimate_partial_index_ranges(ds, &path, ctx)?;
    path.row_estimate = Some(tidb_stats::RowEstimate::new(rows, rows, rows));
    Ok(Some(path))
}

/// Go `buildPartialPaths4MVIndex`: one partial path per value the MV
/// column's access filter tests, and whether they intersect
/// (`json_contains`) rather than unite.
fn build_partial_paths_for_mv_index(
    ds: &DataSource,
    ctx: &AccessPathDerivationContext<'_>,
    access_filters: &[Expression],
    idx_cols: &[Column],
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    use_plan_cache: bool,
    noncacheable: &mut Option<String>,
) -> Result<Option<(Vec<AccessPath>, bool)>, PlanError> {
    // Go `jsonArrayExpr2Exprs(..., checkForSkipPlanCache = true)`: the plan
    // depends on the array's VALUES, so it must not be reused for others.
    if let Some(Expression::ScalarFunction(function)) = idx_cols
        .iter()
        .position(is_mv_virtual_column)
        .and_then(|vir_col_id| access_filters.get(vir_col_id))
    {
        if matches!(
            function.func_name.lowercase(),
            "json_contains" | "json_overlaps"
        ) && tidb_expr::expr_util::predicates::maybe_over_optimized_4_plan_cache(
            use_plan_cache,
            &function.args,
        ) {
            *noncacheable = Some(format!(
                "{} function with immutable parameters can affect index selection",
                function.func_name.lowercase()
            ));
        }
    }
    let Some((filter_sets, is_intersection)) =
        mv_index_partial_access_filters(ctx.expression_evaluator, access_filters, idx_cols)?
    else {
        return Ok(None);
    };
    let mut partials = Vec::with_capacity(filter_sets.len());
    for access in filter_sets {
        let Some(partial) = build_partial_path_for_mv_index(ds, ctx, &access, idx_cols, index)?
        else {
            return Ok(None);
        };
        partials.push(partial);
    }
    Ok(Some((partials, is_intersection)))
}

/// The value half of Go `buildPartialPaths4MVIndex`, which the access paths
/// and `cardinality.getMaskAndSelectivityForMVIndex` share: one copy of
/// `access_filters` per value the MV column's filter tests, that filter
/// rewritten to `virtual_col = value` (`(1 member of j)` -> `j = 1`), and
/// whether the partials intersect. `None` where Go returns `ok == false`.
pub(crate) fn mv_index_partial_access_filters(
    evaluate: &ExpressionEvaluator<'_>,
    access_filters: &[Expression],
    idx_cols: &[Column],
) -> Result<Option<(Vec<Vec<Expression>>, bool)>, tidb_exprctx::EvalError> {
    let Some(vir_col_id) = idx_cols.iter().position(is_mv_virtual_column) else {
        return Ok(None);
    };
    // Without a filter on the virtual column a scan would lose every row
    // whose array is empty.
    let Some(Expression::ScalarFunction(function)) = access_filters.get(vir_col_id) else {
        return Ok(None);
    };
    let vir_col = &idx_cols[vir_col_id];
    let Some(json_type) = vir_col.get_static_type().map(FieldType::array_type) else {
        return Ok(None);
    };
    let Some(target_json_path) = vir_col.virtual_expr.as_deref().and_then(unwrap_json_cast) else {
        return Ok(None);
    };
    let Some((values, filter_type)) =
        mv_column_values(evaluate, function, target_json_path, &json_type)
    else {
        return Ok(None);
    };
    let is_intersection = filter_type == AccessFilterType::MultiValuesAndOnMvCol;
    let Some(index_type) = vir_col.get_static_type() else {
        return Ok(None);
    };
    if !values
        .iter()
        .all(|value| is_safe_type_conversion_for_mv_index_range(value, index_type))
    {
        return Ok(None);
    }
    let mut filter_sets = Vec::with_capacity(values.len());
    for value in values {
        let eq = tidb_expr::new_function::new_function(
            &tidb_exprctx::NoColumns,
            "eq",
            FieldType::new(FieldTypeCode::Tiny),
            vec![Expression::Column(vir_col.clone()), value],
        )?;
        let mut access = access_filters.to_vec();
        access[vir_col_id] = eq;
        filter_sets.push(access);
    }
    Ok(Some((filter_sets, is_intersection)))
}

/// Go `buildPartialPath4MVIndex`'s column lengths: a full-length prefix is
/// no prefix, as in `IndexInfo2Cols`.
pub(crate) fn mv_index_column_lengths(idx_cols: &[Column], declared_lengths: &[i64]) -> Vec<i64> {
    idx_cols
        .iter()
        .zip(declared_lengths)
        .map(|(column, &length)| {
            if column
                .get_static_type()
                .is_some_and(|field| field.flen() == length)
            {
                tidb_datatype::UNSPECIFIED_LENGTH
            } else {
                length
            }
        })
        .collect()
}

/// Go `cardinality.CalcTotalSelectivityForMVIdxPath`. Every partial these
/// generators build reads the virtual column (or is an ordinary index), so
/// each selectivity is over the table's realtime count -- Go's "case 1".
fn calc_total_selectivity_for_mv_idx_path(
    ds: &DataSource,
    partials: &[AccessPath],
    is_intersection: bool,
) -> f64 {
    let realtime_count = ds
        .table_stats
        .as_ref()
        .map_or(0.0, |stats| stats.row_count());
    let selectivities = partials.iter().map(|partial| {
        let rows = partial.count_after_access().unwrap_or(0.0);
        if realtime_count > 0.0 {
            (rows / realtime_count).clamp(0.0, 1.0)
        } else {
            0.0
        }
    });
    if is_intersection {
        selectivities.product()
    } else {
        selectivities.fold(0.0, |total, sel| (sel + total) - total * sel)
    }
}

/// Go `buildPartialPathUp4MVIndex`.
fn build_partial_path_up_for_mv_index(
    ds: &DataSource,
    partials: Vec<AccessPath>,
    is_intersection: bool,
    table_filters: Vec<Expression>,
    noncacheable_reason: Option<String>,
) -> AccessPath {
    let realtime_count = ds
        .table_stats
        .as_ref()
        .map_or(0.0, |stats| stats.row_count());
    let count_after_access =
        realtime_count * calc_total_selectivity_for_mv_idx_path(ds, &partials, is_intersection);
    AccessPath {
        partial_index_paths: partials,
        row_estimate: Some(tidb_stats::RowEstimate::new(
            count_after_access,
            count_after_access,
            count_after_access,
        )),
        table_filters,
        index_merge_is_intersection: is_intersection,
        index_merge_access_mv_index: true,
        noncacheable_reason,
        ..AccessPath::default()
    }
}

/// Go `splitIndexFilterConditions` over an MV index's columns.
fn split_index_filter_conditions(
    ds: &DataSource,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    conditions: Vec<Expression>,
    ctx: &AccessPathDerivationContext<'_>,
) -> (Vec<Expression>, Vec<Expression>) {
    conditions.into_iter().partition(|condition| {
        tidb_planner_core_operator_logicalop::data_source::index_covers_condition(
            ds,
            index,
            condition,
            ctx.opt_prefix_index_single_scan,
        )
    })
}

/// The enumerated MV indexes an IndexMerge may read, in path order.
fn possible_mv_indexes(ds: &DataSource) -> Vec<&tidb_model::GoShared<tidb_model::IndexInfo>> {
    enumerated_indexes(ds)
        .filter(|index| {
            index.read().mv_index && is_in_index_merge_hints(ds, index.read().name.original())
        })
        .collect()
}

/// Go `generateANDIndexMerge4MVIndex`: an IndexMerge over ONE MV index for
/// `json_memberof` / `json_overlaps` / `json_contains` filters.
///
/// ```text
/// select * from t where json_contains(a, '[1, 2, 3]')
///   IndexMerge(AND)
///     IndexRangeScan(a, [1,1])
///     IndexRangeScan(a, [2,2])
///     IndexRangeScan(a, [3,3])
///     TableRowIdScan(t)
/// ```
pub(crate) fn generate_and_index_merge_4_mv_index(
    ds: &DataSource,
    ctx: &AccessPathDerivationContext<'_>,
    filters: &[Expression],
    use_plan_cache: bool,
) -> Result<Vec<AccessPath>, PlanError> {
    let mut paths = Vec::new();
    for index in possible_mv_indexes(ds) {
        let Some(idx_cols) = prepare_idx_cols_and_unwrap_array_type(ds, index, true) else {
            continue;
        };
        let lengths = declared_lengths(index);
        let (access_filters, remaining, _) = collect_filters_4_mv_index(
            ctx.expression_evaluator,
            filters,
            &idx_cols,
            Some(&lengths),
        );
        if access_filters.is_empty() {
            continue;
        }
        let mut noncacheable = None;
        let Some((mut partials, is_intersection)) = build_partial_paths_for_mv_index(
            ds,
            ctx,
            &access_filters,
            &idx_cols,
            index,
            use_plan_cache,
            &mut noncacheable,
        )?
        else {
            continue;
        };
        // All partials read the same index, so the first one's columns
        // classify the remaining filters; a union needs the index filters on
        // every partial for correctness.
        let (index_filters, table_filters) =
            split_index_filter_conditions(ds, index, remaining, ctx);
        for partial in &mut partials {
            partial.index_filters.extend(index_filters.iter().cloned());
        }
        let covers = mv_index_range_covers_json_predicates(ds, index, &partials);
        let mut index_merge_path = build_partial_path_up_for_mv_index(
            ds,
            partials,
            is_intersection,
            table_filters,
            noncacheable,
        );
        if covers {
            index_merge_path.index_merge_mv_covered_conds =
                collect_mv_covered_json_conds(&access_filters);
        }
        paths.push(index_merge_path);
    }
    Ok(paths)
}

/// Go `mvIndexRangeCoversJSONPredicates`: whether the ranges built for this
/// MV index enforce the JSON predicates exactly. Ranges for floating-point
/// array elements are built from float values, which cannot represent every
/// JSON number (integers above 2^53), so they only over-approximate the
/// predicate and the recheck stays. So does a predicate whose range on the
/// array column is not a single point: it was not turned into an exact
/// index range.
fn mv_index_range_covers_json_predicates(
    ds: &DataSource,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    partial_paths: &[AccessPath],
) -> bool {
    let Some(table_info) = ds.table_info.as_ref() else {
        return false;
    };
    let col_infos = table_info.read().cols();
    for (i, key) in index.read().columns.iter_deref().enumerate() {
        let Some(col_meta) = col_infos.get(key.read().offset as usize) else {
            return false;
        };
        let col_meta = col_meta.read();
        if !col_meta.field_type.is_array() {
            continue;
        }
        if matches!(
            col_meta.field_type.array_type().code(),
            FieldTypeCode::Float | FieldTypeCode::Double
        ) {
            return false;
        }
        if !partial_paths
            .iter()
            .all(|partial_path| ranges_restrict_column_to_point(&partial_path.ranges, i))
        {
            return false;
        }
    }
    true
}

/// Go `rangesRestrictColumnToPoint`: whether every range restricts the
/// column at `col_idx` to a single value. A full range means the predicate
/// was not turned into an exact index range, so the recheck stays.
fn ranges_restrict_column_to_point(ranges: &tidb_ranger::types::Ranges, col_idx: usize) -> bool {
    if ranges.is_empty() {
        return false;
    }
    ranges.iter().all(|range| {
        if range.low_val.len() != range.high_val.len()
            || range.low_val.len() <= col_idx
            || range.collators.len() <= col_idx
        {
            return false;
        }
        let (lo, hi) = (&range.low_val[col_idx], &range.high_val[col_idx]);
        if matches!(lo, Datum::MinNotNull) || matches!(hi, Datum::MaxValue) {
            return false;
        }
        lo.compare(hi, range.collators[col_idx])
            .is_ok_and(|cmp| cmp == std::cmp::Ordering::Equal)
            && !range.low_exclude
            && !range.high_exclude
    })
}

/// Go `collectMVCoveredJSONConds`: the JSON predicates among the access
/// filters. The ranges a single MV index builds enforce them exactly (unsafe
/// type conversions and empty arrays are refused while building them), so
/// the rows the path returns satisfy them. The caller makes sure the MV
/// index ranges are exact.
fn collect_mv_covered_json_conds(access_filters: &[Expression]) -> Vec<Expression> {
    access_filters
        .iter()
        .filter(|filter| {
            matches!(filter, Expression::ScalarFunction(function)
                if matches!(function.func_name.lowercase(), "json_memberof" | "json_contains" | "json_overlaps"))
        })
        .cloned()
        .collect()
}

/// Go `generateMVAccessPathPaths4And`: the partial paths of every MV
/// index whose filters can join an intersection, with the access conditions
/// they consumed. Two MV indexes whose access filters are the same keep only
/// the one with the lower count.
fn generate_mv_index_merge_partial_paths_for_and(
    ds: &DataSource,
    ctx: &AccessPathDerivationContext<'_>,
    filters: &[Expression],
    use_plan_cache: bool,
    noncacheable: &mut Option<String>,
) -> Result<(Vec<AccessPath>, HashMap<Vec<u8>, Expression>), PlanError> {
    struct Record {
        origin_offset: usize,
        paths: Vec<AccessPath>,
        count_after_access: f64,
    }
    let mut used_access_conds = HashMap::new();
    let mut by_access_filters: BTreeMap<Vec<u8>, Record> = BTreeMap::new();
    for (origin_offset, index) in possible_mv_indexes(ds).into_iter().enumerate() {
        let Some(idx_cols) = prepare_idx_cols_and_unwrap_array_type(ds, index, true) else {
            continue;
        };
        let (mut access_filters, mv_col_offset, mutations) = collect_filters_for_mv_index_mutations(
            ctx.expression_evaluator,
            filters,
            &idx_cols,
            Some(&declared_lengths(index)),
        );
        if access_filters.is_empty() {
            continue;
        }
        // Every hash code, before the access filters are mutated.
        let mut all_hash_codes = access_filters
            .iter()
            .map(Expression::canonical_hash_code)
            .chain(
                mutations
                    .iter()
                    .skip(1)
                    .map(Expression::canonical_hash_code),
            )
            .collect::<Vec<_>>();
        let mut paths_for_index = Vec::new();
        for mutation in &mutations {
            if let Some(offset) = mv_col_offset {
                access_filters[offset] = mutation.clone();
            }
            let Some((partials, is_intersection)) = build_partial_paths_for_mv_index(
                ds,
                ctx,
                &access_filters,
                &idx_cols,
                index,
                use_plan_cache,
                noncacheable,
            )?
            else {
                continue;
            };
            // One partial, or an intersection, merges into the outer
            // intersection: And(p1, p2, Or(p3)) => And(p1, p2, p3).
            if partials.len() == 1 || is_intersection {
                for filter in &access_filters {
                    used_access_conds.insert(filter.canonical_hash_code(), filter.clone());
                }
                paths_for_index.extend(partials);
            }
        }
        all_hash_codes.sort();
        let key = all_hash_codes.concat();
        let count_after_access = ds
            .table_stats
            .as_ref()
            .map_or(0.0, |stats| stats.row_count())
            * calc_total_selectivity_for_mv_idx_path(ds, &paths_for_index, true);
        let replace = by_access_filters
            .get(&key)
            .is_none_or(|record| record.count_after_access > count_after_access);
        if replace {
            by_access_filters.insert(
                key,
                Record {
                    origin_offset,
                    paths: paths_for_index,
                    count_after_access,
                },
            );
        }
    }
    let mut records = by_access_filters.into_values().collect::<Vec<_>>();
    records.sort_by_key(|record| record.origin_offset);
    Ok((
        records
            .into_iter()
            .flat_map(|record| record.paths)
            .collect(),
        used_access_conds,
    ))
}

/// Go `generateANDIndexMerge4ComposedIndex`: one intersection over several
/// MV indexes, or MV and ordinary indexes together.
///
/// ```text
/// IndexMerge(AND-INTERSECTION)
///   IndexRangeScan(mv-index-a)(1)
///   IndexRangeScan(mv-index-a)(2)
///   IndexRangeScan(non-mv-index-if-any)(?)
///   TableRowIdScan(t)
/// ```
pub(crate) fn generate_and_index_merge_4_composed_index(
    ds: &DataSource,
    ctx: &AccessPathDerivationContext<'_>,
    filters: &[Expression],
    use_plan_cache: bool,
    possible_path_count: usize,
) -> Result<Option<AccessPath>, PlanError> {
    // Go `len(ds.PossibleAccessPaths) > 1`, the index merges generated so far
    // included.
    if filters.is_empty() || possible_path_count <= 1 {
        return Ok(None);
    }
    // At least one hinted MV index path.
    let has_mv = !possible_mv_indexes(ds).is_empty();
    if !has_mv {
        return Ok(None);
    }
    let mut noncacheable = None;
    let (mv_partials, mut used_access) = generate_mv_index_merge_partial_paths_for_and(
        ds,
        ctx,
        filters,
        use_plan_cache,
        &mut noncacheable,
    )?;
    if mv_partials.is_empty() {
        return Ok(None);
    }
    let normal_partials =
        super::index_merge::generate_normal_index_partial_path_4_and(ds, ctx, &mut used_access);
    // A multi-normal-index merge was handled before; this is a multi-MV or a
    // mixed one.
    let composed = mv_partials.len() > 1 || (mv_partials.len() == 1 && !normal_partials.is_empty());
    if !composed {
        return Ok(None);
    }
    let mut combined = normal_partials;
    combined.extend(mv_partials);
    let remained = filters
        .iter()
        .filter(|filter| !used_access.contains_key(&filter.canonical_hash_code()))
        .cloned()
        .collect::<Vec<_>>();
    // Index filters for each path; an intersection needs a filter on only
    // one path, so a filter some path evaluates leaves the table filters.
    let mut in_index_filter = std::collections::HashSet::new();
    for partial in &mut combined {
        let (index_filters, _) = split_index_filter_conditions(
            ds,
            &partial
                .index
                .clone()
                .expect("an index merge partial reads an index"),
            remained.clone(),
            ctx,
        );
        for filter in &index_filters {
            in_index_filter.insert(filter.canonical_hash_code());
        }
        partial.index_filters.extend(index_filters);
    }
    let table_filters = remained
        .into_iter()
        .filter(|filter| !in_index_filter.contains(&filter.canonical_hash_code()))
        .collect();
    Ok(Some(build_partial_path_up_for_mv_index(
        ds,
        combined,
        true,
        table_filters,
        noncacheable,
    )))
}

/// Go `cleanAccessPathForMVIndexHint`: once a forced MV index has an
/// IndexMerge path, every path not reading it is dropped.
pub(crate) fn clean_access_path_for_mv_index_hint(
    ds: &DataSource,
    paths: &mut Vec<tidb_planner_core_operator_logicalop::data_source::PossibleAccessPath>,
) {
    use tidb_planner_core_operator_logicalop::data_source::PossibleAccessPath;
    // Go reads `ds.PossibleAccessPaths`: the paths the heuristics kept and
    // the index merges just added.
    let forced: std::collections::BTreeSet<i64> = paths
        .iter()
        .map(|path| match path {
            PossibleAccessPath::Shared(position) => &ds.all_possible_access_paths[*position],
            PossibleAccessPath::IndexMerge(path) => path,
        })
        .filter(|path| path.forced)
        .filter_map(tidb_planner_util::path::AccessPath::index_info)
        .filter(|index| index.read().mv_index)
        .map(|index| index.read().id)
        .collect();
    if forced.is_empty() {
        return;
    }
    let reads_forced =
        |path: &tidb_planner_core_operator_logicalop::data_source::PossibleAccessPath| {
            matches!(
                path,
                tidb_planner_core_operator_logicalop::data_source::PossibleAccessPath::IndexMerge(path)
                    if path.partial_index_paths.iter().any(|partial| {
                        partial.index.as_ref().is_some_and(|index| forced.contains(&index.read().id))
                    })
            )
        };
    if paths.iter().any(reads_forced) {
        paths.retain(reads_forced);
    }
}

/// Go `buildIntoAccessPath`'s MV arm: the alternative's partial paths (one
/// per value, uniting) and whether filters remain (`needSelection`).
pub(crate) fn build_mv_alternative(
    ds: &DataSource,
    ctx: &AccessPathDerivationContext<'_>,
    index: &tidb_model::GoShared<tidb_model::IndexInfo>,
    usable_filters: &[Expression],
    use_plan_cache: bool,
) -> Result<Option<(Vec<AccessPath>, bool)>, PlanError> {
    let Some(idx_cols) = prepare_idx_cols_and_unwrap_array_type(ds, index, true) else {
        return Ok(None);
    };
    let (access, remaining, _) = collect_filters_4_mv_index(
        ctx.expression_evaluator,
        usable_filters,
        &idx_cols,
        Some(&declared_lengths(index)),
    );
    if access.is_empty() {
        return Ok(None);
    }
    let mut noncacheable = None;
    let Some((partials, is_intersection)) = build_partial_paths_for_mv_index(
        ds,
        ctx,
        &access,
        &idx_cols,
        index,
        use_plan_cache,
        &mut noncacheable,
    )?
    else {
        return Ok(None);
    };
    if is_intersection && partials.len() > 1 {
        return Ok(None);
    }
    Ok(Some((partials, !remaining.is_empty())))
}

/// Go `CalcTotalSelectivityForMVIdxPath(..., isIntersection = false)` over
/// the decided partial paths of an OR IndexMerge, as row counts.
pub(crate) fn union_selectivity(ds: &DataSource, rows: impl Iterator<Item = f64>) -> f64 {
    let realtime_count = ds
        .table_stats
        .as_ref()
        .map_or(0.0, |stats| stats.row_count());
    rows.map(|rows| {
        if realtime_count > 0.0 {
            (rows / realtime_count).clamp(0.0, 1.0)
        } else {
            0.0
        }
    })
    .fold(0.0, |total, sel| (sel + total) - total * sel)
}

/// This package's MV-index matching as the estimator reaches it (Go
/// `core_init.go`'s `cardinality.CollectFilters4MVIndex` and
/// `BuildPartialPaths4MVIndex`).
pub struct PlannerMvIndexFilters;

impl tidb_planner_cardinality::selectivity::MvIndexFilters for PlannerMvIndexFilters {
    fn collect_access_filters(
        &self,
        evaluate: &ExpressionEvaluator<'_>,
        filters: &[Expression],
        idx_cols: &[Column],
        declared_lengths: &[i64],
    ) -> Vec<Expression> {
        collect_filters_4_mv_index(evaluate, filters, idx_cols, Some(declared_lengths)).0
    }

    fn partial_access_filters(
        &self,
        evaluate: &ExpressionEvaluator<'_>,
        access_filters: &[Expression],
        idx_cols: &[Column],
    ) -> Result<Option<(Vec<Vec<Expression>>, bool)>, tidb_exprctx::EvalError> {
        mv_index_partial_access_filters(evaluate, access_filters, idx_cols)
    }

    fn column_lengths(&self, idx_cols: &[Column], declared_lengths: &[i64]) -> Vec<i64> {
        mv_index_column_lengths(idx_cols, declared_lengths)
    }
}
