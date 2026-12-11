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

//! Go `pkg/planner/cardinality/virtual_column.go` (e55756b2312): conditions
//! on a virtual generated column, which ANALYZE builds no statistics for,
//! estimated from the statistics of the one stored column its generation
//! expression reads.

use std::collections::{HashMap, HashSet};

use tidb_datatype::{Datum, EvalType, FieldTypeCode, FieldTypeFlags};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_planner_property::stats_info::HistCollExt as _;
use tidb_stats::table::HistColl;

use crate::row_count_estimator::{ColumnRange, EstimationError};
use crate::selectivity::SelectivityContext;
use crate::selectivity_greedy::{StatsNode, StatsNodeType};

/// Go `VirtualColumnBaseColumn`: the only stored column that the generation
/// expression of the virtual generated column `col` reads, when conditions on
/// `col` can be estimated from that column's statistics. `None` otherwise:
/// hidden columns of expression indexes are estimated with the index
/// statistics, a base column whose statistics values can't be restored for
/// evaluation (see [`has_restorable_stats_values`]) is of no use, and so is a
/// column whose value a CAST can't reproduce (see
/// [`cast_matches_column_value`]).
#[must_use]
pub fn virtual_column_base_column(col: &Column) -> Option<Column> {
    let virtual_expr = col.virtual_expr.as_deref()?;
    if col.is_hidden || !cast_matches_column_value(col) {
        return None;
    }
    let cols = tidb_expr::simple_expr::extract_columns(virtual_expr);
    let [base] = cols.as_slice() else {
        return None;
    };
    let base_type = base.ret_type.as_ref()?;
    if base.virtual_expr.is_some() || !has_restorable_stats_values(base_type) {
        return None;
    }
    if pads_trailing_spaces(base_type) && !keeps_trailing_space_equivalence(col, base) {
        return None;
    }
    Some(base.clone())
}

/// Go `padsTrailingSpaces`: `tp` is a string type with a PAD SPACE
/// collation. The statistics values of such a column are its collation keys,
/// which have no trailing spaces: 'a ' is analyzed as 'a'.
fn pads_trailing_spaces(tp: &tidb_datatype::FieldType) -> bool {
    tp.eval_type() == EvalType::String && tidb_datatype::is_pad_space_collation(tp.collation_name())
}

/// Go `keepsTrailingSpaceEquivalence`: trailing spaces of the base column
/// can't change how conditions on the virtual column `col` compare: `col` is
/// the base column, or LOWER or UPPER of it, in a PAD SPACE collation.
fn keeps_trailing_space_equivalence(col: &Column, base: &Column) -> bool {
    if !col.ret_type.as_ref().is_some_and(pads_trailing_spaces) {
        return false;
    }
    let mut expr = col.virtual_expr.as_deref();
    while let Some(current) = expr {
        match current {
            Expression::Column(column) => return column.unique_id == base.unique_id,
            Expression::ScalarFunction(function)
                if matches!(
                    function.func_name.lowercase(),
                    "lower" | "lcase" | "upper" | "ucase"
                ) =>
            {
                expr = function.args.first();
            }
            _ => return false,
        }
    }
    false
}

/// Go `ignoresTrailingSpaces`: `expr` only compares columns with constants
/// (=, <=>, <>, <, <=, >, >=, IN, IS NULL, combined with AND, OR and NOT) in
/// a PAD SPACE collation, or matches them with a LIKE or ILIKE pattern that
/// can't tell trailing spaces apart either.
fn ignores_trailing_spaces(expr: &Expression) -> bool {
    let Expression::ScalarFunction(function) = expr else {
        return false;
    };
    let args = &function.args;
    match function.func_name.lowercase() {
        "and" | "or" | "not" => args.iter().all(ignores_trailing_spaces),
        "like" | "ilike" => {
            let (_, collation) = function.collation.charset_and_collation();
            like_ignores_trailing_spaces(args, collation)
        }
        name @ ("eq" | "nulleq" | "ne" | "lt" | "le" | "gt" | "ge" | "in" | "isnull") => {
            if !args
                .iter()
                .all(|arg| matches!(arg, Expression::Column(_) | Expression::Constant(_)))
            {
                return false;
            }
            if name == "isnull"
                || args[0]
                    .static_type()
                    .is_none_or(|tp| tp.eval_type() != EvalType::String)
            {
                return true;
            }
            let (_, collation) = function.collation.charset_and_collation();
            tidb_datatype::is_pad_space_collation(collation)
        }
        _ => false,
    }
}

/// Go `likeIgnoresTrailingSpaces`: `args` of `column LIKE pattern` match a
/// value with or without trailing spaces alike.
fn like_ignores_trailing_spaces(args: &[Expression], collation: &str) -> bool {
    if args.len() < 2 || !matches!(args[0], Expression::Column(_)) {
        return false;
    }
    let Expression::Constant(pattern) = &args[1] else {
        return false;
    };
    if pattern.deferred_expr.is_some()
        || pattern.param_marker.is_some()
        || !matches!(pattern.value, Datum::String(_) | Datum::Bytes(_))
    {
        return false;
    }
    let mut escape = b'\\';
    if let Some(arg) = args.get(2) {
        let Expression::Constant(e) = arg else {
            return false;
        };
        let Datum::Int(value) = e.value else {
            return false;
        };
        if e.deferred_expr.is_some() || e.param_marker.is_some() {
            return false;
        }
        escape = value as u8;
    }
    let p = pattern.value.go_bytes();
    if !p.ends_with(b"%") || p.iter().any(|b| matches!(b, b' ' | b'_')) || p.contains(&escape) {
        return false;
    }
    // Followed by another character, so that a PAD SPACE collation doesn't
    // drop the space compared with.
    let collator = tidb_datatype::get_collator(collation);
    let Ok(text) = std::str::from_utf8(p) else {
        return false;
    };
    for c in text.chars() {
        let candidate = format!("{c}a");
        if collator.compare(candidate.as_bytes(), b" a") == std::cmp::Ordering::Equal {
            return false;
        }
    }
    true
}

/// Go `castMatchesColumnValue`: CAST(generation expression AS col's type) is
/// the value a read of `col` returns (`table.CastColumnValue`), which differs
/// from a plain CAST in several ways; only the cases where both agree are
/// accepted.
fn cast_matches_column_value(col: &Column) -> bool {
    let (Some(tp), Some(expr_tp)) = (
        col.ret_type.as_ref(),
        col.virtual_expr
            .as_deref()
            .and_then(Expression::static_type),
    ) else {
        return false;
    };
    if tp.has_flag(FieldTypeFlags::UNSIGNED) {
        return false;
    }
    if (tp.has_flag(FieldTypeFlags::NOT_NULL) || tp.has_flag(FieldTypeFlags::PREVENT_NULL_INSERT))
        && !expr_tp.has_flag(FieldTypeFlags::NOT_NULL)
    {
        return false;
    }
    match tp.code() {
        FieldTypeCode::Varchar
        | FieldTypeCode::VarString
        | FieldTypeCode::TinyBlob
        | FieldTypeCode::Blob
        | FieldTypeCode::MediumBlob
        | FieldTypeCode::LongBlob => {
            // A string expression in the column's charset, or any string as
            // bytes.
            expr_tp.eval_type() == EvalType::String
                && (tp.charset_name() == "binary" || tp.charset_name() == expr_tp.charset_name())
        }
        FieldTypeCode::Tiny
        | FieldTypeCode::Short
        | FieldTypeCode::Int24
        | FieldTypeCode::Long
        | FieldTypeCode::LongLong => {
            // A signed integer expression no wider than the column: nothing
            // to clamp or parse.
            expr_tp.eval_type() == EvalType::Int
                && !expr_tp.has_flag(FieldTypeFlags::UNSIGNED)
                && int_type_rank(expr_tp.code()) > 0
                && int_type_rank(expr_tp.code()) <= int_type_rank(tp.code())
        }
        FieldTypeCode::Double => {
            // Not over DECIMAL: a CAST of a decimal expression to DOUBLE
            // changes the type of the expression in place.
            let et = expr_tp.eval_type();
            tp.decimal() == tidb_datatype::UNSPECIFIED_LENGTH
                && (et == EvalType::Int || et == EvalType::Real)
        }
        _ => false,
    }
}

/// Go `intTypeRank`: the integer types ordered by range, 0 for other types.
fn int_type_rank(tp: FieldTypeCode) -> i32 {
    match tp {
        FieldTypeCode::Tiny => 1,
        FieldTypeCode::Short => 2,
        FieldTypeCode::Int24 => 3,
        FieldTypeCode::Long => 4,
        FieldTypeCode::LongLong => 5,
        _ => 0,
    }
}

/// Go `virtualColumnStatsNodes`: [`StatsNode`]s, from the statistics of a
/// stored column c, for the conditions in `exprs` on `col` and the other
/// virtual generated columns over c that have no statistics of their own.
/// `handled` is true when the returned nodes, or those of an earlier call for
/// c (recorded in `covered_bases`), cover the conditions on `col`.
///
/// Each virtual column is replaced by its generation expression cast to its
/// type, and the conditions are evaluated together over c's TopN, histogram
/// bounds and NULL count. With point conditions on c as well, the virtual
/// columns' conditions are evaluated at each of those points instead (see
/// [`fraction_of_base_points`]).
pub(crate) fn virtual_column_stats_nodes(
    ctx: &SelectivityContext<'_>,
    coll: &HistColl,
    col: &Column,
    exprs: &[Expression],
    covered_bases: &mut HashMap<i64, bool>,
) -> (Vec<StatsNode>, bool) {
    if !can_estimate_from_base_column(coll, col) {
        return (Vec::new(), false);
    }
    let Some(base) = virtual_column_base_column(col) else {
        return (Vec::new(), false);
    };
    if let Some(covered) = covered_bases.get(&base.unique_id) {
        return (Vec::new(), *covered);
    }
    // For each column referenced by the conditions, whether it is a virtual
    // column over base estimated from base.
    let mut eligible: HashMap<i64, bool> = HashMap::from([(base.unique_id, false)]);
    let mut vcols: Vec<Column> = Vec::new();
    let mut virtual_mask = 0_i64;
    let mut virtual_conds: Vec<Expression> = Vec::new();
    let mut base_conds: Vec<Expression> = Vec::new();
    // The conditions on exactly one of vcols, by the column's position in
    // vcols.
    let mut groups: HashMap<usize, (i64, Vec<Expression>)> = HashMap::new();
    let str_match_topn = ctx.options.enable_eval_top_n_estimation_for_str_match();
    // The statistics values of c lose their trailing spaces with a PAD SPACE
    // collation.
    let pads_base = base.ret_type.as_ref().is_some_and(pads_trailing_spaces);
    for (i, expr) in exprs.iter().enumerate() {
        let cols = tidb_expr::simple_expr::extract_columns(expr);
        // With TopN estimation of string matches disabled, they keep the
        // configured default selectivity.
        let mut usable = !cols.is_empty()
            && (str_match_topn || !contains_string_match(expr))
            && is_safe_to_evaluate(expr)
            && (!pads_base || ignores_trailing_spaces(expr));
        let mut on_virtual = false;
        let mut vcol_idx: Option<usize> = None;
        for c in &cols {
            if c.unique_id == base.unique_id {
                continue;
            }
            let is_virtual = match eligible.get(&c.unique_id) {
                Some(is_virtual) => *is_virtual,
                None => {
                    let is_virtual = virtual_column_base_column(c)
                        .is_some_and(|b| b.unique_id == base.unique_id)
                        && can_estimate_from_base_column(coll, c);
                    eligible.insert(c.unique_id, is_virtual);
                    if is_virtual {
                        vcols.push(c.clone());
                    }
                    is_virtual
                }
            };
            if !is_virtual {
                usable = false;
                break;
            }
            let mut idx = vcols.iter().position(|v| v.unique_id == c.unique_id);
            if on_virtual && idx != vcol_idx {
                idx = None;
            }
            on_virtual = true;
            vcol_idx = idx;
        }
        if !usable {
            continue;
        }
        if on_virtual {
            virtual_mask |= 1 << i;
            virtual_conds.push(expr.clone());
            if let Some(idx) = vcol_idx {
                let group = groups.entry(idx).or_default();
                group.0 |= 1 << i;
                group.1.push(expr.clone());
            }
        } else if is_point_condition(expr, &base) {
            base_conds.push(expr.clone());
        }
    }
    if virtual_conds.is_empty() {
        return (Vec::new(), false);
    }
    // With point conditions on c, the conditions on the virtual columns are
    // estimated given them: c's own node estimates the point conditions.
    let estimate = |vcols: &[Column], conds: &[Expression]| {
        if base_conds.is_empty() {
            selectivity_over_base_column(ctx, coll, vcols, conds)
        } else {
            fraction_of_base_points(ctx, coll, &base, vcols, conds, &base_conds)
        }
    };
    let sel = estimate(&vcols, &virtual_conds);
    if sel < 0.0 {
        covered_bases.insert(base.unique_id, false);
        return (Vec::new(), false);
    }
    let mut nodes = vec![StatsNode {
        selectivity: sel,
        ..StatsNode::new(StatsNodeType::Column, col.unique_id, virtual_mask, 1)
    }];
    // A node for the conditions on each virtual column alone, for when an
    // index covers the conditions on some of them: the greedy choice then
    // drops the node above, which overlaps it only partially.
    for (idx, vcol) in vcols.iter().enumerate() {
        let Some((mask, conds)) = groups.get(&idx) else {
            continue;
        };
        if *mask == virtual_mask {
            continue;
        }
        let sel = estimate(std::slice::from_ref(vcol), conds);
        if sel >= 0.0 {
            nodes.push(StatsNode {
                selectivity: sel,
                ..StatsNode::new(StatsNodeType::Column, vcol.unique_id, *mask, 1)
            });
        }
    }
    covered_bases.insert(base.unique_id, true);
    (nodes, true)
}

/// Evaluates `filter`, which reads only `base`, at `value` of base's type:
/// `None` for NULL (Go `VectorizedFilter` keeps no NULL row), an error when
/// the evaluation fails.
fn filter_keeps(
    ctx: &SelectivityContext<'_>,
    filter: &Expression,
    base: &Column,
    base_type: &tidb_datatype::FieldType,
    value: &Datum,
) -> Result<bool, ()> {
    let substituted =
        crate::selectivity::substitute_column(filter, base.unique_id, value, base_type);
    let result = ctx.evaluate.eval(&substituted).map_err(|_| ())?;
    if result.is_null() {
        return Ok(false);
    }
    Ok(result.to_bool().map_err(|_| ())?.value != 0)
}

/// Go `fractionOfBasePoints`: the fraction of the rows whose base value
/// satisfies the point conditions `base_conds` that also satisfy `conds`,
/// with each of `vcols` substituted: the row count base's statistics
/// estimate for the points satisfying both, over that for the points
/// satisfying `base_conds`. -1 when no point satisfies `base_conds` or the
/// conditions can't be evaluated. Warnings raised here are dropped.
fn fraction_of_base_points(
    ctx: &SelectivityContext<'_>,
    coll: &HistColl,
    base: &Column,
    vcols: &[Column],
    conds: &[Expression],
    base_conds: &[Expression],
) -> f64 {
    let bookmark = ctx.evaluate.warning_count();
    let fraction = fraction_of_base_points_inner(ctx, coll, base, vcols, conds, base_conds);
    ctx.evaluate.truncate_warnings(bookmark);
    fraction
}

fn fraction_of_base_points_inner(
    ctx: &SelectivityContext<'_>,
    coll: &HistColl,
    base: &Column,
    vcols: &[Column],
    conds: &[Expression],
    base_conds: &[Expression],
) -> f64 {
    let Some(base_type) = base.ret_type.as_ref() else {
        return -1.0;
    };
    let location = ctx.evaluate.location();
    let warnings = DroppedWarnings;
    let conversion = tidb_datatype::ConversionContext::new(
        ctx.evaluate.type_flags(),
        tidb_datatype::ConversionLocation::from_time_zone(&location),
        &warnings,
    );
    let mut points: Vec<Datum> = Vec::with_capacity(base_conds.len());
    for cond in base_conds {
        let Expression::ScalarFunction(function) = cond else {
            return -1.0;
        };
        if function.func_name.lowercase() == "isnull" {
            points.push(Datum::Null);
            continue;
        }
        for arg in &function.args {
            if !matches!(arg, Expression::Constant(_)) {
                continue;
            }
            let Ok(datum) = ctx.evaluate.eval(arg) else {
                return -1.0;
            };
            let Ok(converted) = datum.convert_to_in_context(base_type, &conversion, &location)
            else {
                return -1.0;
            };
            if converted.error.is_some() {
                return -1.0;
            }
            points.push(converted.value);
        }
    }
    let mut all = conds.to_vec();
    all.extend(base_conds.iter().cloned());
    let Some(filter) = tidb_expr::simple_expr::compose_cnf_condition(all)
        .and_then(|composed| substitute_virtual_columns(vcols, &composed))
    else {
        return -1.0;
    };
    let Some(point_filter) = tidb_expr::simple_expr::compose_cnf_condition(base_conds.to_vec())
    else {
        return -1.0;
    };
    // Each set of points is estimated in one call, as c's own node estimates
    // the point conditions. A value in several point conditions is a single
    // point, and so are the strings that base's collation doesn't tell
    // apart.
    let collator = tidb_datatype::get_collator(base_type.collation_name());
    let mut point_ranges: Vec<ColumnRange> = Vec::with_capacity(points.len());
    let mut matched_ranges: Vec<ColumnRange> = Vec::with_capacity(points.len());
    let mut seen: HashSet<Vec<u8>> = HashSet::with_capacity(points.len());
    for value in &points {
        let Ok(is_point) = filter_keeps(ctx, &point_filter, base, base_type, value) else {
            return -1.0;
        };
        let Ok(matches) = filter_keeps(ctx, &filter, base, base_type, value) else {
            return -1.0;
        };
        if !is_point {
            continue;
        }
        let key = point_key(value, base_type, &collator);
        if !seen.insert(key) {
            continue;
        }
        let range = ColumnRange::new(value.clone(), value.clone(), false, false);
        if matches {
            matched_ranges.push(range.clone());
        }
        point_ranges.push(range);
    }
    if point_ranges.is_empty() {
        return -1.0;
    }
    let Ok(total) = base_row_count(ctx, coll, base, base_type, &point_ranges) else {
        return -1.0;
    };
    if total <= 0.0 {
        return -1.0;
    }
    if matched_ranges.is_empty() {
        return 0.0;
    }
    let Ok(matched) = base_row_count(ctx, coll, base, base_type, &matched_ranges) else {
        return -1.0;
    };
    (matched / total).min(1.0)
}

/// Go's dedup key in `fractionOfBasePoints`: the value's kind and text, the
/// collation key for a string.
fn point_key(
    value: &Datum,
    base_type: &tidb_datatype::FieldType,
    collator: &tidb_datatype::Collator,
) -> Vec<u8> {
    let mut key = format!("{:?}", std::mem::discriminant(value)).into_bytes();
    key.push(0);
    if value.is_null() {
        return key;
    }
    if base_type.eval_type() == EvalType::String {
        key.extend(collator.key(value.go_bytes()));
    } else {
        key.extend(format!("{value:?}").into_bytes());
    }
    key
}

/// Go `GetRowCountByColumnRanges(ctx, coll, base.UniqueID, ranges, false)`.
fn base_row_count(
    ctx: &SelectivityContext<'_>,
    coll: &HistColl,
    base: &Column,
    base_type: &tidb_datatype::FieldType,
    ranges: &[ColumnRange],
) -> Result<f64, EstimationError> {
    let stats = coll.histogram_for_estimation(base.unique_id);
    let stats = stats.as_ref().map(|stats| crate::read(stats));
    let estimate = crate::row_count_estimator::get_row_count_by_column_ranges(
        stats.as_deref(),
        ranges,
        base_type.collation(),
        coll.realtime_count,
        coll.modify_count,
        crate::selectivity::column_is_handle(coll, base),
        ctx.options,
    )?;
    Ok(estimate.est)
}

/// A conversion's warnings dropped, as Go truncates them.
struct DroppedWarnings;

impl tidb_context::ConversionWarningAppender for DroppedWarnings {
    fn append_conversion_warning(&self, _: tidb_terror::TerrorError) {}
}

/// Go `isSafeToEvaluate`: evaluating `expr` while planning can't change
/// session state or depend on it.
fn is_safe_to_evaluate(expr: &Expression) -> bool {
    if !tidb_expr::expr_util::predicates::is_immutable_func(expr)
        || tidb_expr::expr_util::predicates::is_mutable_effects_expr(expr)
    {
        return false;
    }
    match expr {
        Expression::ScalarFunction(function) => {
            !tidb_expr::expr_util::predicates::is_illegal_function_4_generated_columns(
                function.func_name.lowercase(),
            ) && function.args.iter().all(is_safe_to_evaluate)
        }
        Expression::Constant(constant) => constant
            .deferred_expr
            .as_deref()
            .is_none_or(is_safe_to_evaluate),
        _ => true,
    }
}

/// Go `isPointCondition`: `expr` is `col = constant`, `col IN (constants)`
/// or `col IS NULL`, comparing strings in a collation compatible with col's.
fn is_point_condition(expr: &Expression, col: &Column) -> bool {
    let Expression::ScalarFunction(function) = expr else {
        return false;
    };
    let name = function.func_name.lowercase();
    let (_, collation) = function.collation.charset_and_collation();
    let Some(col_type) = col.ret_type.as_ref() else {
        return false;
    };
    if name != "isnull"
        && col_type.eval_type() == EvalType::String
        && !tidb_datatype::compatible_collate(col_type.collation_name(), collation)
    {
        return false;
    }
    let is_col =
        |e: &Expression| matches!(e, Expression::Column(c) if c.unique_id == col.unique_id);
    let is_const = |e: &Expression| matches!(e, Expression::Constant(_));
    let args = &function.args;
    match name {
        "eq" => {
            args.len() == 2
                && ((is_col(&args[0]) && is_const(&args[1]))
                    || (is_const(&args[0]) && is_col(&args[1])))
        }
        "in" => args.len() >= 2 && is_col(&args[0]) && args[1..].iter().all(is_const),
        "isnull" => args.len() == 1 && is_col(&args[0]),
        _ => false,
    }
}

/// Go `containsStringMatch`: `expr` has a LIKE, ILIKE or REGEXP.
fn contains_string_match(expr: &Expression) -> bool {
    let Expression::ScalarFunction(function) = expr else {
        return false;
    };
    matches!(
        function.func_name.lowercase(),
        "like" | "ilike" | "regexp" | "regexp_like"
    ) || function.args.iter().any(contains_string_match)
}

/// Go `selectivityOverBaseColumn`: `conds`, with each of `vcols`
/// substituted, evaluated over the statistics of the base column; -1 when
/// they can't be estimated that way. Warnings raised by the evaluation are
/// dropped: they are not about the statement.
fn selectivity_over_base_column(
    ctx: &SelectivityContext<'_>,
    coll: &HistColl,
    vcols: &[Column],
    conds: &[Expression],
) -> f64 {
    let Some(filter) = tidb_expr::simple_expr::compose_cnf_condition(conds.to_vec())
        .and_then(|composed| substitute_virtual_columns(vcols, &composed))
    else {
        return -1.0;
    };
    let bookmark = ctx.evaluate.warning_count();
    let selectivity = crate::selectivity::get_selectivity_by_filter(ctx, coll, &filter);
    ctx.evaluate.truncate_warnings(bookmark);
    match selectivity {
        Ok(Some(selectivity)) => selectivity,
        _ => -1.0,
    }
}

/// Go `canEstimateFromBaseColumn`: `col` is a virtual generated column over a
/// single stored column, it has no usable statistics of its own (neither
/// column statistics nor an index that it leads), and the base column has
/// full column statistics whose values can be restored for evaluation.
fn can_estimate_from_base_column(coll: &HistColl, col: &Column) -> bool {
    let Some(base) = virtual_column_base_column(col) else {
        return false;
    };
    if coll.histogram_for_estimation(col.unique_id).is_some()
        && coll.column_is_full_load(col.unique_id)
    {
        return false;
    }
    if virtual_column_leads_index_with_stats(coll, col.unique_id) {
        return false;
    }
    // Only the base column's own statistics: the histogram bounds of an
    // index are encoded keys, not values of the column's type.
    crate::selectivity::find_available_column_stats(coll, base.unique_id)
}

/// Go `hasRestorableStatsValues`: the TopN and histogram values of a column
/// of type `tp` decode to values of that type, so expressions over the
/// column can be evaluated on them.
fn has_restorable_stats_values(tp: &tidb_datatype::FieldType) -> bool {
    if matches!(
        tp.code(),
        FieldTypeCode::Enum | FieldTypeCode::Set | FieldTypeCode::Bit | FieldTypeCode::Float
    ) {
        return false;
    }
    if tp.code().is_string()
        && tidb_datatype::new_collation_enabled()
        && !tidb_datatype::is_bin_collation(tp.collation_name())
    {
        return false;
    }
    matches!(
        tp.eval_type(),
        EvalType::String | EvalType::Int | EvalType::Real | EvalType::Decimal
    )
}

/// Go `virtualColumnLeadsIndexWithStats`: an index with usable statistics
/// has the column as its first column, and estimates it directly.
fn virtual_column_leads_index_with_stats(coll: &HistColl, unique_id: i64) -> bool {
    coll.index_ids().into_iter().any(|index_id| {
        coll.index_columns(index_id).first() == Some(&unique_id)
            && !coll.pseudo
            && coll
                .index_histogram(index_id)
                .is_some_and(|index| crate::read(&index).total_row_count() != 0.0)
    })
}

/// Go `substituteVirtualColumns`: each of `cols` in `expr` replaced with its
/// generation expression cast to the column's type, which is the value the
/// column holds. `None` when a column can't be replaced everywhere.
fn substitute_virtual_columns(cols: &[Column], expr: &Expression) -> Option<Expression> {
    let mut values = Vec::with_capacity(cols.len());
    for col in cols {
        let virtual_expr = col.virtual_expr.as_deref()?.clone();
        let tp = col.ret_type.clone()?;
        let value = tidb_expr::builtin_cast::build_cast_function(
            &tidb_expr::builtin::UnfoldedBuildContext,
            virtual_expr,
            tp,
        )
        .ok()?;
        values.push(value);
    }
    let builder = tidb_expr::expr_util::builder::RealFunctionBuilder::new(&tidb_exprctx::NoColumns);
    let options = tidb_expr::expr_util::substitute::SubstituteOptions::new(&builder);
    let schema = tidb_expr::schema::Schema::new(cols.to_vec());
    let (has_fail, result) =
        tidb_expr::expr_util::substitute::column_substitute_all(expr, &schema, &values, &options);
    (!has_fail).then_some(result)
}
