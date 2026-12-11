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

//! Go `pkg/util/ranger/ranger.go`, the single-column assembly half: points
//! validate (`validInterval` — an interval survives only if its ENCODED
//! low key sorts before its high key), convert into the range's working
//! type, and assemble into [`Ranges`] for a column
//! (`points2Ranges`) or an int-handle table (`points2TableRanges`, whose
//! bounds must be concrete integers). `UnionRanges` re-sorts and merges by
//! the same encoded-key order the storage layer scans in.
//!
//! The multi-column append family (`appendPoints2Ranges`,
//! `AppendRanges2PointRanges`) and the `rangeDetacher` methods land with
//! `detacher.go`, their only caller.
//!
//! `rangeMaxSize` fallback: Go sizes its estimate with `unsafe.Sizeof`
//! layouts. The MECHANISM (fall back to the full range when the estimate
//! exceeds the quota) is the observable semantic and is ported; the
//! estimate itself uses this port's datum sizes, so the boundary sits at
//! slightly different byte counts. Every current caller passes 0 (no
//! limit).

use crate::types::prefix_next;
use tidb_datatype::{Datum, FieldType, FieldTypeCode};
use tidb_expr::expression::Expression;

use super::checker::UNSPECIFIED_LENGTH;
use super::points::{
    convert_point_in_place, get_full_range, Builder, ExpressionEvaluator, Point, PointBuilderError,
};
use super::types::{Range, Ranges};

/// Go `validInterval`: encode both ends the way [`Range::encode`] does and
/// keep the interval only when `low < high`.
fn valid_interval(low: &Point, high: &Point) -> Result<bool, PointBuilderError> {
    // Fast path for same-kind integer bounds: `encode_key` maps `Int(v)` to
    // `[INT_FLAG, (v as u64 ^ (1 << 63)).to_be_bytes()]` and `UInt(v)` to
    // `[UINT_FLAG, v.to_be_bytes()]`, and `prefix_next` increments the 9-byte
    // big-endian value by 1, matching unsigned 128-bit ordering without heap
    // allocation or codec work.
    match (&low.value, &high.value) {
        (Datum::Int(a), Datum::Int(b)) => {
            let l = u128::from((*a as u64) ^ (1u64 << 63)) + u128::from(low.excl);
            let r = u128::from((*b as u64) ^ (1u64 << 63)) + u128::from(!high.excl);
            return Ok(l < r);
        }
        (Datum::UInt(a), Datum::UInt(b)) => {
            let l = u128::from(*a) + u128::from(low.excl);
            let r = u128::from(*b) + u128::from(!high.excl);
            return Ok(l < r);
        }
        _ => {}
    }
    valid_interval_encoded(low, high)
}

fn valid_interval_encoded(low: &Point, high: &Point) -> Result<bool, PointBuilderError> {
    let mut l = tidb_codec::encode_key(std::slice::from_ref(&low.value))
        .map_err(|error| PointBuilderError::Unsupported(error.to_string()))?;
    if low.excl {
        prefix_next(&mut l);
    }
    let mut r = tidb_codec::encode_key(std::slice::from_ref(&high.value))
        .map_err(|error| PointBuilderError::Unsupported(error.to_string()))?;
    if !high.excl {
        prefix_next(&mut r);
    }
    Ok(l < r)
}

/// Go `convertPointsInPlace`: convert each pair into `new_tp`, apply the
/// table-range sentinel substitutions, drop null-ended pairs when asked,
/// and compact the surviving pairs to the front.
fn convert_points_in_place(
    mut range_points: Vec<Point>,
    new_tp: &FieldType,
    skip_null: bool,
    table_range: bool,
    evaluator: &ExpressionEvaluator<'_>,
    skip_plan_cache_reason: &mut Option<String>,
) -> Result<Vec<Point>, PointBuilderError> {
    let (min_value, max_value) = if new_tp.is_unsigned() {
        (Datum::UInt(0), Datum::UInt(u64::MAX))
    } else {
        (Datum::Int(i64::MIN), Datum::Int(i64::MAX))
    };
    let len = range_points.len();
    let mut read = 0;
    let mut write = 0;
    while read + 1 < len {
        convert_point_in_place(
            &mut range_points[read],
            new_tp,
            evaluator,
            skip_plan_cache_reason,
        )?;
        if table_range {
            if matches!(range_points[read].value, Datum::Null) {
                range_points[read].value = min_value.clone();
                range_points[read].excl = false;
            } else if matches!(range_points[read].value, Datum::MinNotNull) {
                range_points[read].value = min_value.clone();
            }
        }
        convert_point_in_place(
            &mut range_points[read + 1],
            new_tp,
            evaluator,
            skip_plan_cache_reason,
        )?;
        if table_range && matches!(range_points[read + 1].value, Datum::MaxValue) {
            range_points[read + 1].value = max_value.clone();
        }
        let keep = !(skip_null && matches!(range_points[read + 1].value, Datum::Null))
            && valid_interval(&range_points[read], &range_points[read + 1])?;
        if keep {
            if write != read {
                range_points.swap(write, read);
                range_points.swap(write + 1, read + 1);
            }
            write += 2;
        }
        read += 2;
    }
    range_points.truncate(write);
    Ok(range_points)
}

/// This port's stand-in for Go's `unsafe.Sizeof`-based point estimate
/// (module header): a coarse per-datum size.
fn points_total_datum_size(points: &[Point]) -> i64 {
    points.iter().map(|p| p.value.mem_usage()).sum()
}

fn ranges_total_datum_size(ranges: &super::types::Ranges) -> i64 {
    ranges
        .iter()
        .map(|range| {
            range
                .low_val
                .iter()
                .chain(range.high_val.iter())
                .map(Datum::mem_usage)
                .sum::<i64>()
        })
        .sum()
}

/// Go `estimateMemUsageForPoints2Ranges` over this port's sizes.
fn estimate_mem_usage_for_points_to_ranges(range_points: &[Point]) -> i64 {
    (super::types::EMPTY_RANGE_SIZE + 16) * range_points.len() as i64 / 2
        + points_total_datum_size(range_points)
}

/// Go's second return of `points2Ranges` / `appendPoints2Ranges` /
/// `points2TableRanges`: whether, and why, the ranges fell back. Go records
/// the memory fallback (`RecordRangeFallback`) itself; an invalid TIMESTAMP
/// endpoint is a semantic fallback and records nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RangeFallback {
    /// The ranges are exact.
    None,
    /// The estimated memory exceeded `range_max_size`.
    Memory,
    /// A calendar-invalid date endpoint of a TIMESTAMP column.
    InvalidTimestamp,
}

impl RangeFallback {
    /// Go's boolean: the conditions remain as filters.
    #[must_use]
    pub fn fell_back(self) -> bool {
        self != Self::None
    }
}

/// Go `points2Ranges`: one column's points into ranges. The second return
/// says the memory fallback fired and the FULL range came back instead.
pub fn points_2_ranges(
    range_points: Vec<Point>,
    new_tp: &FieldType,
    range_max_size: i64,
    evaluator: &ExpressionEvaluator<'_>,
    skip_plan_cache_reason: &mut Option<String>,
) -> Result<(Ranges, RangeFallback), PointBuilderError> {
    // Go `newFieldType` (`ranger.go:779`): the ranger never converts an
    // endpoint into the column's DECLARED length -- string/blob and float
    // targets are cloned with `types.UnspecifiedLength` first, so a fixed
    // `CHAR(n)` binary-collated target cannot NUL-pad a shorter endpoint
    // (the pad compared above the original, the exclusivity repair closed
    // the high bound, `valid_interval` then rejected the equal pair and
    // `eq(cd_education_status, 'Primary')` estimated 1.00 instead of
    // 276934.43 -- the whole plan's row counts collapsed).
    let widened;
    let new_tp = if matches!(
        new_tp.code(),
        tidb_datatype::FieldTypeCode::Float
            | tidb_datatype::FieldTypeCode::Double
            | tidb_datatype::FieldTypeCode::TinyBlob
            | tidb_datatype::FieldTypeCode::MediumBlob
            | tidb_datatype::FieldTypeCode::LongBlob
            | tidb_datatype::FieldTypeCode::Blob
            | tidb_datatype::FieldTypeCode::String
            | tidb_datatype::FieldTypeCode::Varchar
            | tidb_datatype::FieldTypeCode::VarString
    ) && new_tp.flen() != tidb_datatype::UNSPECIFIED_LENGTH
    {
        widened = {
            let mut clone = new_tp.clone();
            clone.set_flen(tidb_datatype::UNSPECIFIED_LENGTH);
            clone
        };
        &widened
    } else {
        new_tp
    };
    let has_not_null = new_tp.flags() & tidb_datatype::FieldTypeFlags::NOT_NULL != 0;
    let range_points = match convert_points_in_place(
        range_points,
        new_tp,
        has_not_null,
        false,
        evaluator,
        skip_plan_cache_reason,
    ) {
        Err(PointBuilderError::InvalidTimestampRange) => {
            return Ok((super::points::full_range(), RangeFallback::InvalidTimestamp));
        }
        converted => converted?,
    };
    if range_max_size > 0 && estimate_mem_usage_for_points_to_ranges(&range_points) > range_max_size
    {
        let full = if has_not_null {
            super::points::full_not_null_range()
        } else {
            super::points::full_range()
        };
        return Ok((full, RangeFallback::Memory));
    }
    let mut ranges = Ranges::with_capacity(range_points.len() / 2);
    let collator = new_tp.collation();
    let mut iter = range_points.into_iter();
    while let (Some(low), Some(high)) = (iter.next(), iter.next()) {
        ranges.push(Range {
            low_val: vec![low.value].into(),
            low_exclude: low.excl,
            high_val: vec![high.value].into(),
            high_exclude: high.excl,
            collators: vec![collator],
        });
    }
    Ok((ranges, RangeFallback::None))
}

/// Go `points2TableRanges`: nulls drop, sentinels become the concrete int
/// bounds a table's kv range needs.
pub fn points_2_table_ranges(
    range_points: Vec<Point>,
    new_tp: &FieldType,
    range_max_size: i64,
    evaluator: &ExpressionEvaluator<'_>,
    skip_plan_cache_reason: &mut Option<String>,
) -> Result<(Ranges, RangeFallback), PointBuilderError> {
    let range_points = convert_points_in_place(
        range_points,
        new_tp,
        true,
        true,
        evaluator,
        skip_plan_cache_reason,
    )?;
    if range_max_size > 0 && estimate_mem_usage_for_points_to_ranges(&range_points) > range_max_size
    {
        return Ok((
            super::points::full_int_range(new_tp.is_unsigned()),
            RangeFallback::Memory,
        ));
    }
    let mut ranges = Ranges::with_capacity(range_points.len() / 2);
    let collator = new_tp.collation();
    let mut iter = range_points.into_iter();
    while let (Some(low), Some(high)) = (iter.next(), iter.next()) {
        ranges.push(Range {
            low_val: vec![low.value].into(),
            low_exclude: low.excl,
            high_val: vec![high.value].into(),
            high_exclude: high.excl,
            collators: vec![collator],
        });
    }
    Ok((ranges, RangeFallback::None))
}

/// Go `newFieldType`: the RANGE-BUILDING type — ints widen to LONGLONG (no
/// overflow error), string/blob/float kinds drop their length (no truncate
/// error), everything else passes through.
#[must_use]
pub fn new_field_type(tp: &FieldType) -> FieldType {
    match tp.code() {
        FieldTypeCode::Tiny
        | FieldTypeCode::Short
        | FieldTypeCode::Int24
        | FieldTypeCode::Long
        | FieldTypeCode::LongLong => {
            let mut new_tp = FieldType::new(FieldTypeCode::LongLong);
            new_tp.set_flag(tp.flags());
            new_tp.set_charset_name(tp.charset_name());
            new_tp
        }
        FieldTypeCode::Float
        | FieldTypeCode::Double
        | FieldTypeCode::Blob
        | FieldTypeCode::TinyBlob
        | FieldTypeCode::MediumBlob
        | FieldTypeCode::LongBlob
        | FieldTypeCode::String
        | FieldTypeCode::Varchar
        | FieldTypeCode::VarString => {
            let mut new_tp = FieldType::new(tp.code());
            new_tp.set_collation_name(tp.collation_name());
            new_tp.set_collation(tp.collation());
            new_tp.set_flen(UNSPECIFIED_LENGTH);
            new_tp.set_charset_name(tp.charset_name());
            new_tp
        }
        _ => tp.clone(),
    }
}

/// Go `convertStringFTToBinaryCollate`: sort-key ranges compare as raw
/// bytes, so the assembled type's collation becomes binary (enums/sets and
/// non-strings keep their own).
#[must_use]
pub fn convert_string_ft_to_binary_collate(ft: &FieldType) -> FieldType {
    if ft.eval_type() != tidb_datatype::EvalType::String
        || matches!(ft.code(), FieldTypeCode::Enum | FieldTypeCode::Set)
    {
        return ft.clone();
    }
    let mut new_tp = ft.clone();
    new_tp.set_charset_name("binary");
    new_tp.set_collation_name("binary");
    new_tp.set_collation(tidb_charset::Collation::Binary);
    new_tp
}

/// Go `hasPrefix`.
#[must_use]
pub fn has_prefix(lengths: &[i64]) -> bool {
    lengths.iter().any(|l| *l != UNSPECIFIED_LENGTH)
}

/// Why [`intersect_sorted_ranges`] declined to intersect.
#[derive(Debug)]
pub enum IntersectRangesError {
    /// Go `errors.New(...)`: an input breaks the sweep invariant.
    Invalid(&'static str),
    /// A bound comparison failed.
    Compare(tidb_datatype::DatumValueError),
    /// A bound could not be encoded.
    Codec(tidb_codec::CodecError),
}

/// Go `IntersectSortedRanges` (master #72802): intersects sorted,
/// non-overlapping index ranges in one O(N+M) sweep, coalescing adjacent
/// results by the same encoded-key rule as [`union_ranges`]. `Ok((_, true))`
/// reports that the output exceeded `range_max_size` (zero means unlimited);
/// an unsorted or overlapping input is an error, and callers keep their
/// original ranges.
pub fn intersect_sorted_ranges(
    left: &Ranges,
    right: &Ranges,
    range_max_size: i64,
    merge_consecutive: bool,
) -> Result<(Ranges, bool), IntersectRangesError> {
    use super::types::{check_collators, compare_lexicographically};
    use IntersectRangesError::{Codec, Compare, Invalid};
    let wider = |a: &Range, b: &Range| {
        if b.collators.len() > a.collators.len() {
            b.collators.clone()
        } else {
            a.collators.clone()
        }
    };
    // Check the sweep invariant before narrowing any range.
    for ranges in [left, right] {
        for pair in ranges.windows(2) {
            let (prev, next) = (&pair[0], &pair[1]);
            if !check_collators(prev, next, prev.low_val.len().min(next.low_val.len())) {
                return Err(Invalid("incompatible range collators"));
            }
            let cmp = compare_lexicographically(
                &prev.high_val,
                &next.low_val,
                &wider(prev, next),
                prev.high_exclude,
                next.low_exclude,
                false,
                true,
            )
            .map_err(Compare)?;
            if cmp != std::cmp::Ordering::Less {
                return Err(Invalid(
                    "intersection requires sorted, non-overlapping ranges",
                ));
            }
        }
    }
    let mut intersection = Ranges::new();
    let mut mem_usage = 0_i64;
    let mut last_end: Vec<u8> = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < left.len() && j < right.len() {
        let (l, r) = (&left[i], &right[j]);
        if !check_collators(l, r, l.low_val.len().min(r.low_val.len())) {
            return Err(Invalid("incompatible range collators"));
        }
        let cmp = compare_lexicographically(
            &l.high_val,
            &r.high_val,
            &wider(l, r),
            l.high_exclude,
            r.high_exclude,
            false,
            false,
        )
        .map_err(Compare)?;
        let x = l.intersect_range(r).map_err(Compare)?;
        // The interval ending first cannot intersect any later interval in
        // the opposite input. Advancing both on equal ends bounds visits by
        // N+M.
        if cmp != std::cmp::Ordering::Greater {
            i += 1;
        }
        if cmp != std::cmp::Ordering::Less {
            j += 1;
        }
        let Some(x) = x else { continue };
        mem_usage += x.mem_usage();
        if range_max_size > 0 && mem_usage > range_max_size {
            return Ok((Ranges::new(), true));
        }
        let (start, end) = x.encode().map_err(Codec)?;
        // Intersections arrive in order: coalesce with the previous one.
        if !intersection.is_empty()
            && (last_end > start || (merge_consecutive && last_end == start))
        {
            if end > last_end {
                let last = intersection.last_mut().expect("checked non-empty");
                last.high_val = x.high_val;
                last.high_exclude = x.high_exclude;
                last_end = end;
            }
        } else {
            intersection.push(x);
            last_end = end;
        }
    }
    Ok((intersection, false))
}

/// Go `UnionRanges`: sort by encoded start key and merge overlapping (or,
/// with `merge_consecutive`, touching) ranges. Returns the original codec
/// error when either bound cannot be encoded.
pub fn union_ranges(
    ranges: Ranges,
    merge_consecutive: bool,
) -> Result<Ranges, tidb_codec::CodecError> {
    if ranges.is_empty() {
        return Ok(Ranges::new());
    }
    struct SortRange {
        original: Range,
        encoded_start: Vec<u8>,
        encoded_end: Vec<u8>,
    }
    let mut objects = Vec::with_capacity(ranges.len());
    for ran in ranges {
        let (left, right) = ran.encode()?;
        objects.push(SortRange {
            original: ran,
            encoded_start: left,
            encoded_end: right,
        });
    }
    objects.sort_by(|a, b| a.encoded_start.cmp(&b.encoded_start));
    let mut result = Ranges::new();
    let mut iter = objects.into_iter();
    let mut last_range = iter.next().expect("checked non-empty");
    for object in iter {
        let overlaps = if merge_consecutive {
            last_range.encoded_end >= object.encoded_start
        } else {
            last_range.encoded_end > object.encoded_start
        };
        if overlaps {
            if last_range.encoded_end < object.encoded_end {
                last_range.encoded_end = object.encoded_end;
                last_range.original.high_val = object.original.high_val;
                last_range.original.high_exclude = object.original.high_exclude;
            }
        } else {
            result.push(last_range.original);
            last_range = object;
        }
    }
    result.push(last_range.original);
    Ok(result)
}

/// Go `appendPoints2IndexRange`: widen one POINT range by one more
/// column's points.
fn append_points_to_index_range(origin: &Range, range_points: &[Point], ft: &FieldType) -> Ranges {
    let mut new_ranges = Ranges::with_capacity(range_points.len() / 2);
    let extra_collator = ft.collation();
    let mut i = 0;
    while i + 1 < range_points.len() {
        let start_point = &range_points[i];
        let end_point = &range_points[i + 1];
        let mut low_val = origin.low_val.clone();
        low_val.push(start_point.value.clone());
        let mut high_val = origin.high_val.clone();
        high_val.push(end_point.value.clone());
        let mut collators = origin.collators.clone();
        collators.push(extra_collator);
        new_ranges.push(Range {
            low_val,
            low_exclude: start_point.excl,
            high_val,
            high_exclude: end_point.excl,
            collators,
        });
        i += 2;
    }
    new_ranges
}

/// Go `appendPoints2Ranges`: the additional column's points append only to
/// POINT ranges — `(a > 1, b = 2)` cannot conjoin on an index `(a, b)` —
/// non-point ranges pass through unchanged.
pub fn append_points_2_ranges(
    origin: Ranges,
    range_points: Vec<Point>,
    new_tp: &FieldType,
    range_max_size: i64,
    regard_null_as_point: bool,
    evaluator: &ExpressionEvaluator<'_>,
    skip_plan_cache_reason: &mut Option<String>,
) -> Result<(Ranges, RangeFallback), PointBuilderError> {
    let range_points = match convert_points_in_place(
        range_points,
        new_tp,
        false,
        false,
        evaluator,
        skip_plan_cache_reason,
    ) {
        Err(PointBuilderError::InvalidTimestampRange) => {
            return Ok((origin, RangeFallback::InvalidTimestamp))
        }
        converted => converted?,
    };
    if range_max_size > 0 {
        // Go `estimateMemUsageForAppendPoints2Ranges`.
        let len1 = origin.len() as i64;
        let len2 = range_points.len() as i64 / 2;
        let estimate = (super::types::EMPTY_RANGE_SIZE
            + (origin.first().map_or(0, |r| r.low_val.len() as i64) + 1) * 16)
            * len1
            * len2
            + ranges_total_datum_size(&origin) * len2
            + points_total_datum_size(&range_points) * len1;
        if estimate > range_max_size {
            return Ok((origin, RangeFallback::Memory));
        }
    }
    let mut new_index_ranges = Ranges::new();
    for o_range in origin {
        if !o_range.is_point(regard_null_as_point) {
            new_index_ranges.push(o_range);
        } else {
            new_index_ranges.extend(append_points_to_index_range(
                &o_range,
                &range_points,
                new_tp,
            ));
        }
    }
    Ok((new_index_ranges, RangeFallback::None))
}

/// Go `AppendRanges2PointRanges`: the tail ranges appended to every point
/// range, or the point ranges UNCHANGED with `true` when Go's estimate
/// (`estimateMemUsageForAppendRanges2PointRanges`) exceeds the quota.
#[must_use]
pub fn append_ranges_2_point_ranges(
    point_ranges: super::types::Ranges,
    ranges: &super::types::Ranges,
    range_max_size: i64,
) -> (super::types::Ranges, bool) {
    if ranges.is_empty() {
        return (point_ranges, false);
    }
    if range_max_size > 0 {
        let len1 = point_ranges.len() as i64;
        let len2 = ranges.len() as i64;
        let collator_size = (point_ranges.first().map_or(0, |r| r.low_val.len() as i64)
            + ranges.first().map_or(0, |r| r.low_val.len() as i64))
            * 16;
        let estimate = (super::types::EMPTY_RANGE_SIZE + collator_size) * len1 * len2
            + ranges_total_datum_size(&point_ranges) * len2
            + ranges_total_datum_size(ranges) * len1;
        if estimate > range_max_size {
            return (point_ranges, true);
        }
    }
    let mut new_ranges = super::types::Ranges::with_capacity(point_ranges.len() * ranges.len());
    for point_range in &point_ranges {
        for tail in ranges {
            let mut low_val = point_range.low_val.clone();
            low_val.extend(tail.low_val.iter().cloned());
            let mut high_val = point_range.high_val.clone();
            high_val.extend(tail.high_val.iter().cloned());
            let mut collators = point_range.collators.clone();
            collators.extend(tail.collators.iter().copied());
            new_ranges.push(super::types::Range {
                low_val,
                low_exclude: tail.low_exclude,
                high_val,
                high_exclude: tail.high_exclude,
                collators,
            });
        }
    }
    (new_ranges, false)
}

/// The product of one column-range build: the ranges plus which conditions
/// were CONSUMED and which REMAIN as filters (Go's trailing return pair).
/// The conditions borrow the original slice, as Go returns `accessConditions`
/// unchanged in either position. `E` permits both owned expressions and the
/// borrowed references selected by column extraction without copying trees.
#[derive(Debug)]
pub struct ColumnRangeResult<'a, E = Expression> {
    /// The built ranges.
    pub ranges: Ranges,
    /// Go's second return: the conditions the ranges absorbed.
    pub access_conds: &'a [E],
    /// Go's third return: the conditions that stay as filters (non-empty
    /// only on the memory fallback).
    pub remained_conds: &'a [E],
    /// What Go's builder passed to `sctx.SetSkipPlanCache` (a point the
    /// column's type could not hold); the caller forwards it.
    pub skip_plan_cache_reason: Option<String>,
}

/// Go `buildColumnRange`.
fn build_column_range_impl<'a, E: std::borrow::Borrow<Expression>>(
    access_conditions: &'a [E],
    tp: &FieldType,
    table_range: bool,
    col_len: i64,
    range_max_size: i64,
    eval_expression: &super::points::ExpressionEvaluator<'_>,
) -> Result<ColumnRangeResult<'a, E>, PointBuilderError> {
    let mut builder = Builder::new(eval_expression);
    let new_tp = new_field_type(tp);
    let mut range_points = get_full_range();
    for cond in access_conditions {
        let built = builder.build(cond.borrow(), &new_tp, col_len, true);
        range_points =
            super::points::intersection(&range_points, &built, tidb_charset::Collation::Binary)?;
        if let Some(error) = builder.err.take() {
            return Err(error);
        }
    }
    let new_tp = convert_string_ft_to_binary_collate(&new_tp);
    let mut skip_reason = builder.skip_plan_cache_reason.take();
    let (ranges, range_fallback) = if table_range {
        points_2_table_ranges(
            range_points,
            &new_tp,
            range_max_size,
            eval_expression,
            &mut skip_reason,
        )?
    } else {
        points_2_ranges(
            range_points,
            &new_tp,
            range_max_size,
            eval_expression,
            &mut skip_reason,
        )?
    };
    if range_fallback.fell_back() {
        // The conditions all REMAIN as filters.
        return Ok(ColumnRangeResult {
            ranges,
            access_conds: &[],
            remained_conds: access_conditions,
            skip_plan_cache_reason: skip_reason,
        });
    }
    let ranges = if col_len != UNSPECIFIED_LENGTH {
        union_ranges(ranges, true)?
    } else {
        ranges
    };
    Ok(ColumnRangeResult {
        ranges,
        access_conds: access_conditions,
        remained_conds: &[],
        skip_plan_cache_reason: skip_reason,
    })
}

/// Go `BuildTableRange`: the int-handle PK's scan range.
pub fn build_table_range<'a>(
    access_conditions: &'a [Expression],
    tp: &FieldType,
    range_max_size: i64,
) -> Result<ColumnRangeResult<'a>, PointBuilderError> {
    build_table_range_in(
        access_conditions,
        tp,
        range_max_size,
        &crate::points::evaluate_static,
    )
}

/// Build an integer-handle range from retained conditions in this execution.
pub fn build_table_range_in<'a>(
    access_conditions: &'a [Expression],
    tp: &FieldType,
    range_max_size: i64,
    eval_expression: &super::points::ExpressionEvaluator<'_>,
) -> Result<ColumnRangeResult<'a>, PointBuilderError> {
    build_column_range_impl(
        access_conditions,
        tp,
        true,
        UNSPECIFIED_LENGTH,
        range_max_size,
        eval_expression,
    )
}

/// Go `BuildColumnRange`: a general column's range (a column path or a
/// prefix-index column via `col_len`).
pub fn build_column_range<'a, E: std::borrow::Borrow<Expression>>(
    conds: &'a [E],
    tp: &FieldType,
    col_len: i64,
    range_mem_quota: i64,
) -> Result<ColumnRangeResult<'a, E>, PointBuilderError> {
    build_column_range_in(
        conds,
        tp,
        col_len,
        range_mem_quota,
        &crate::points::evaluate_static,
    )
}

/// Build a column range using current parameters and deferred expressions.
pub fn build_column_range_in<'a, E: std::borrow::Borrow<Expression>>(
    conds: &'a [E],
    tp: &FieldType,
    col_len: i64,
    range_mem_quota: i64,
    eval_expression: &super::points::ExpressionEvaluator<'_>,
) -> Result<ColumnRangeResult<'a, E>, PointBuilderError> {
    if conds.is_empty() {
        return Ok(ColumnRangeResult {
            ranges: super::points::full_range(),
            access_conds: &[],
            remained_conds: &[],
            skip_plan_cache_reason: None,
        });
    }
    build_column_range_impl(conds, tp, false, col_len, range_mem_quota, eval_expression)
}

/// Go `RangesToString` (`pkg/util/ranger/ranger.go`) rendered as a native
/// Rust helper.  The statement-context argument in Go only supplies datum
/// comparison policy; this port's typed [`Datum`] comparison has no mutable
/// warning sink, so callers provide the range list and column names directly.
///
/// Each range is an OR arm, and each column in a composite range is an AND
/// arm.  As in Go, exclusion flags apply only to the final column and all
/// preceding columns must be point-equal.
pub fn ranges_to_string(ranges: &[Range], col_names: &[&str]) -> Result<String, String> {
    for range in ranges {
        if range.low_val.len() != range.high_val.len() {
            return Err("range length mismatch".to_owned());
        }
        if range.low_val.len() > col_names.len() {
            return Err("column name length mismatch".to_owned());
        }
        if range.collators.len() < range.low_val.len() {
            return Err("collator length mismatch".to_owned());
        }
    }

    let mut arms = Vec::with_capacity(ranges.len());
    for range in ranges {
        let mut columns = Vec::with_capacity(range.low_val.len());
        for (index, (low, high)) in range.low_val.iter().zip(&range.high_val).enumerate() {
            if index + 1 < range.low_val.len()
                && low
                    .compare(high, range.collators[index])
                    .map_err(|error| format!("comparing values error: {error}"))?
                    != std::cmp::Ordering::Equal
            {
                return Err("unexpected form of range".to_owned());
            }
            let low_exclude = range.low_exclude && index + 1 == range.low_val.len();
            let high_exclude = range.high_exclude && index + 1 == range.low_val.len();
            columns.push(format!(
                "({})",
                range_single_col_to_string(
                    low,
                    high,
                    low_exclude,
                    high_exclude,
                    col_names[index],
                    range.collators[index],
                )?
            ));
        }
        arms.push(format!("({})", columns.join(" and ")));
    }

    let result = arms.join(" or ");
    if !result.is_empty() && !result.contains(" or ") && !result.contains(" and ") {
        let trimmed = result.trim_matches('(').trim_matches(')');
        if trimmed == "true" {
            return Ok("true".to_owned());
        }
    }
    Ok(result)
}

/// Go `RangeSingleColToString` rendered without the mutable statement
/// context.  The returned text is valid SQL for the supported value kinds;
/// Go's `ValueExpr.Restore` deliberately rejects ENUM/SET/BIT/JSON/RAW and
/// range sentinels, so those same unsupported kinds return an error here.
pub fn range_single_col_to_string(
    low: &Datum,
    high: &Datum,
    low_exclude: bool,
    high_exclude: bool,
    col_name: &str,
    collator: tidb_charset::Collation,
) -> Result<String, String> {
    let low_special = matches!(low, Datum::Null | Datum::MinNotNull | Datum::MaxValue);
    let high_special = matches!(high, Datum::Null | Datum::MinNotNull | Datum::MaxValue);
    if low_special && high_special {
        return Ok(match (low, high, low_exclude, high_exclude) {
            (Datum::Null, Datum::Null, false, false) => format!("{col_name} is null"),
            (Datum::Null, Datum::MaxValue, false, _) => "true".to_owned(),
            (Datum::MinNotNull, Datum::MaxValue, _, _) => {
                format!("{col_name} is not null")
            }
            _ => "false".to_owned(),
        });
    }

    let comparison = low
        .compare(high, collator)
        .map_err(|error| error.to_string())?;
    if comparison == std::cmp::Ordering::Equal
        && !low_exclude
        && !high_exclude
        && !matches!(low, Datum::Null)
    {
        return Ok(format!("{col_name} = {}", restore_range_literal(low)?));
    }

    let mut parts = Vec::with_capacity(2);
    match low {
        Datum::Null => parts.push(format!("{col_name} is null")),
        Datum::MinNotNull => {}
        _ => parts.push(format!(
            "{col_name} {} {}",
            if low_exclude { ">" } else { ">=" },
            restore_range_literal(low)?
        )),
    }
    match high {
        Datum::MaxValue => parts.push("true".to_owned()),
        _ => parts.push(format!(
            "{col_name} {} {}",
            if high_exclude { "<" } else { "<=" },
            restore_range_literal(high)?
        )),
    }
    Ok(parts.join(if matches!(low, Datum::Null) {
        " or "
    } else if parts.len() == 1 {
        ""
    } else {
        " and "
    }))
}

fn restore_range_literal(value: &Datum) -> Result<String, String> {
    match value {
        Datum::Null => Ok("NULL".to_owned()),
        Datum::Int(value) => Ok(value.to_string()),
        Datum::UInt(value) => Ok(value.to_string()),
        Datum::Decimal(value) => Ok(value.to_string()),
        Datum::Real(value) => Ok(format_go_scientific(format!("{value:e}"))),
        Datum::Float32(value) => Ok(format_go_scientific(format!("{:e}", *value as f32))),
        Datum::String(value) => quote_range_bytes(value.bytes()),
        Datum::Bytes(value) => quote_range_bytes(value),
        Datum::BinaryLiteral(value) => Ok(value.to_bit_literal_string(true)),
        Datum::Duration(value) => Ok(format!("'{value}'")),
        Datum::Time(value) => Ok(format!("'{value}'")),
        Datum::MinNotNull | Datum::MaxValue => {
            Err("Not implemented: range sentinel cannot be restored".to_owned())
        }
        Datum::Enum(_, _)
        | Datum::Bit(_)
        | Datum::Set(_, _)
        | Datum::Json(_)
        | Datum::Raw(_)
        | Datum::VectorFloat32(_) => Err("Not implemented".to_owned()),
    }
}

fn quote_range_bytes(bytes: &[u8]) -> Result<String, String> {
    let text = std::str::from_utf8(bytes)
        .map_err(|error| format!("invalid UTF-8 string literal: {error}"))?;
    Ok(format!(
        "'{}'",
        text.replace('\\', "\\\\").replace('\'', "''")
    ))
}

fn format_go_scientific(rendered: String) -> String {
    match rendered.as_str() {
        "NaN" => return "NaN".to_owned(),
        "inf" => return "+Inf".to_owned(),
        "-inf" => return "-Inf".to_owned(),
        _ => {}
    }
    let Some((mantissa, exponent)) = rendered.split_once('e') else {
        return rendered;
    };
    let exponent = exponent.parse::<i32>().unwrap_or(0);
    let sign = if exponent < 0 { '-' } else { '+' };
    format!("{mantissa}e{sign}{:02}", exponent.abs())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_expr::scalar_function::ScalarFunction;

    fn int_col(unique_id: i64) -> Expression {
        Expression::Column(tidb_expr::column::Column::new(
            unique_id,
            FieldType::new(FieldTypeCode::LongLong),
        ))
    }

    fn int_const(v: i64) -> Expression {
        Expression::Constant(tidb_expr::constant::Constant::new(
            Datum::Int(v),
            FieldType::new(FieldTypeCode::LongLong),
        ))
    }

    fn func(name: &str, args: Vec<Expression>) -> Expression {
        tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            name,
            FieldType::new(FieldTypeCode::LongLong),
            args,
        )
        .unwrap()
    }

    fn shown(result: &ColumnRangeResult) -> Vec<String> {
        result.ranges.iter().map(Range::to_display_string).collect()
    }

    #[test]
    fn range_single_column_sql_rendering_matches_go() {
        let binary = tidb_charset::Collation::Binary;
        assert_eq!(
            range_single_col_to_string(&Datum::Int(7), &Datum::Int(7), false, false, "a", binary,)
                .unwrap(),
            "a = 7"
        );
        assert_eq!(
            range_single_col_to_string(&Datum::Null, &Datum::Int(5), false, true, "a", binary,)
                .unwrap(),
            "a is null or a < 5"
        );
        assert_eq!(
            range_single_col_to_string(
                &Datum::MinNotNull,
                &Datum::MaxValue,
                false,
                false,
                "a",
                binary,
            )
            .unwrap(),
            "a is not null"
        );
        assert_eq!(
            range_single_col_to_string(
                &Datum::new_string_datum("a\\b'c"),
                &Datum::new_string_datum("a\\b'c"),
                false,
                false,
                "a",
                binary,
            )
            .unwrap(),
            "a = 'a\\\\b''c'"
        );
    }

    #[test]
    fn ranges_to_string_renders_composite_and_full_ranges() {
        let binary = tidb_charset::Collation::Binary;
        let composite = Range {
            low_val: vec![Datum::Int(1), Datum::Int(2)].into(),
            high_val: vec![Datum::Int(1), Datum::Int(5)].into(),
            collators: vec![binary, binary],
            low_exclude: false,
            high_exclude: true,
        };
        assert_eq!(
            ranges_to_string(&[composite], &["a", "b"]).unwrap(),
            "((a = 1) and (b >= 2 and b < 5))"
        );

        let full = Range {
            low_val: vec![Datum::Null].into(),
            high_val: vec![Datum::MaxValue].into(),
            collators: vec![binary],
            ..Range::default()
        };
        assert_eq!(ranges_to_string(&[full], &["a"]).unwrap(), "true");
    }

    #[test]
    fn ranges_to_string_rejects_malformed_composite_ranges() {
        let binary = tidb_charset::Collation::Binary;
        let mismatched = Range {
            low_val: vec![Datum::Int(1)].into(),
            high_val: vec![].into(),
            collators: vec![binary],
            ..Range::default()
        };
        assert_eq!(
            ranges_to_string(&[mismatched], &["a"]).unwrap_err(),
            "range length mismatch"
        );

        let unexpected = Range {
            low_val: vec![Datum::Int(1), Datum::Int(2)].into(),
            high_val: vec![Datum::Int(3), Datum::Int(4)].into(),
            collators: vec![binary, binary],
            ..Range::default()
        };
        assert_eq!(
            ranges_to_string(&[unexpected], &["a", "b"]).unwrap_err(),
            "unexpected form of range"
        );
    }

    /// `BuildTableRange` end to end: `a > 1 AND a < 5` over the int-handle
    /// PK — sentinels become concrete ints, nulls drop.
    #[test]
    fn table_ranges_assemble_with_concrete_bounds() {
        let tp = FieldType::new(FieldTypeCode::LongLong);
        let a = int_col(1);
        let conds = vec![
            func("gt", vec![a.clone(), int_const(1)]),
            func("lt", vec![a.clone(), int_const(5)]),
        ];
        let result = build_table_range(&conds, &tp, 0).expect("builds");
        assert_eq!(shown(&result), ["(1,5)"]);
        assert_eq!(result.access_conds.len(), 2);
        assert!(result.remained_conds.is_empty());

        // No conditions on a COLUMN range answers the full range.
        let empty =
            build_column_range::<Expression>(&[], &tp, UNSPECIFIED_LENGTH, 0).expect("builds");
        assert_eq!(shown(&empty), ["[NULL,+inf]"]);

        // `a != 3` over the table: two int-bounded ranges.
        let ne = vec![func("ne", vec![a.clone(), int_const(3)])];
        let result = build_table_range(&ne, &tp, 0).expect("builds");
        assert_eq!(shown(&result), ["[-inf,3)", "(3,+inf]"]);
    }

    /// `points2TableRanges` drops NULL point pairs (a table's kv range has
    /// no null row): `a IS NULL` over the PK is EMPTY, over a column it is
    /// the null point.
    #[test]
    fn null_points_drop_from_table_ranges() {
        let tp = FieldType::new(FieldTypeCode::LongLong);
        let is_null = vec![func("isnull", vec![int_col(1)])];
        let table = build_table_range(&is_null, &tp, 0).expect("builds");
        assert!(table.ranges.is_empty(), "{:?}", shown(&table));
        let column = build_column_range(&is_null, &tp, UNSPECIFIED_LENGTH, 0).expect("builds");
        assert_eq!(shown(&column), ["[NULL,NULL]"]);
    }

    /// `UnionRanges` merges by encoded-key order: overlapping merges
    /// always, touching merges only with `merge_consecutive`.
    fn ranges_text(ranges: &Ranges) -> String {
        ranges
            .iter()
            .map(Range::to_display_string)
            .collect::<Vec<_>>()
            .join(" ")
    }

    fn binary(n: usize) -> Vec<tidb_charset::Collation> {
        vec![tidb_charset::Collation::Binary; n]
    }

    fn point(bound: Vec<Datum>) -> Range {
        Range {
            low_val: bound.clone().into(),
            high_val: bound.clone().into(),
            collators: binary(bound.len()),
            low_exclude: false,
            high_exclude: false,
        }
    }

    /// Go master `TestIntersectionSubset` "nullable suffix" (#72802): a
    /// one-column prefix bound equal to a point's first column intersects
    /// to the point when closed and to nothing when open, either way round.
    #[test]
    fn intersect_range_with_a_nullable_suffix() {
        let point = point(vec![Datum::Int(1), Datum::Null]);
        for exclude in [false, true] {
            for lower in [false, true] {
                let mut prefix = Range {
                    low_val: vec![Datum::Int(0)].into(),
                    high_val: vec![Datum::Int(2)].into(),
                    collators: binary(1),
                    low_exclude: false,
                    high_exclude: false,
                };
                if lower {
                    prefix.low_val[0] = Datum::Int(1);
                    prefix.low_exclude = exclude;
                } else {
                    prefix.high_val[0] = Datum::Int(1);
                    prefix.high_exclude = exclude;
                }
                for reverse in [false, true] {
                    let (left, right) = if reverse {
                        (&point, &prefix)
                    } else {
                        (&prefix, &point)
                    };
                    let got = left.intersect_range(right).unwrap();
                    if exclude {
                        assert!(got.is_none(), "{exclude} {lower} {reverse}");
                    } else {
                        assert_eq!(got.unwrap().to_display_string(), point.to_display_string());
                    }
                }
            }
        }
    }

    /// Go master `TestIntersectSortedRanges` (#72802): the sweep against
    /// pairwise intersection, index-order edge cases and invalid inputs.
    #[test]
    fn intersect_sorted_ranges() {
        // ENUM and SET bounds follow their numeric index order, not names.
        for values in [
            vec![
                Datum::Enum(
                    tidb_datatype::MysqlEnum::new("a", 1),
                    tidb_charset::Collation::Binary,
                ),
                Datum::Enum(
                    tidb_datatype::MysqlEnum::new("z", 2),
                    tidb_charset::Collation::Binary,
                ),
                Datum::Enum(
                    tidb_datatype::MysqlEnum::new("b", 3),
                    tidb_charset::Collation::Binary,
                ),
            ],
            vec![
                Datum::Set(
                    tidb_datatype::MysqlSet::new("a", 1),
                    tidb_charset::Collation::Binary,
                ),
                Datum::Set(
                    tidb_datatype::MysqlSet::new("z", 2),
                    tidb_charset::Collation::Binary,
                ),
                Datum::Set(
                    tidb_datatype::MysqlSet::new("a,z", 3),
                    tidb_charset::Collation::Binary,
                ),
            ],
        ] {
            let bound = |v: &Datum| vec![Datum::Int(0), v.clone()];
            let wide = Range {
                low_val: bound(&values[0]).into(),
                high_val: bound(&values[2]).into(),
                collators: binary(2),
                low_exclude: false,
                high_exclude: false,
            };
            let points: Ranges = values.iter().map(|v| point(bound(v))).collect();
            for reverse in [false, true] {
                for right in [points[1..2].to_vec(), points.clone()] {
                    let want = ranges_text(&right);
                    let mut left = vec![wide.clone()];
                    let mut right = right;
                    if reverse {
                        std::mem::swap(&mut left, &mut right);
                    }
                    let (got, fallback) =
                        super::intersect_sorted_ranges(&left, &right, 0, false).unwrap();
                    assert!(!fallback);
                    assert_eq!(ranges_text(&got), want);
                }
            }
        }

        // BIT bounds follow their numeric order whatever the literal width.
        for mysql_bit in [false, true] {
            for width in [None, Some(2), Some(8)] {
                let bit = |value: u64| {
                    let literal = tidb_datatype::BinaryLiteral::from_uint(
                        value,
                        width.map(|w: u8| tidb_datatype::BinaryLiteralWidth::try_from(w).unwrap()),
                    );
                    if mysql_bit {
                        Datum::Bit(literal)
                    } else {
                        Datum::BinaryLiteral(literal)
                    }
                };
                let bound = |d: Datum| vec![Datum::Int(1), d];
                let wide = vec![Range {
                    low_val: bound(Datum::MinNotNull).into(),
                    high_val: bound(bit(512)).into(),
                    collators: binary(2),
                    low_exclude: false,
                    high_exclude: true,
                }];
                let points: Ranges = [255, 256, 511, 512]
                    .into_iter()
                    .map(|v| point(bound(bit(v))))
                    .collect();
                for reverse in [false, true] {
                    let (left, right) = if reverse {
                        (&points, &wide)
                    } else {
                        (&wide, &points)
                    };
                    let (got, fallback) =
                        super::intersect_sorted_ranges(left, right, 0, false).unwrap();
                    assert!(!fallback);
                    assert_eq!(ranges_text(&got), ranges_text(&points[..3].to_vec()));
                }
            }
        }

        // An overflowing BIT literal is refused, as codec.EncodeKey refuses it.
        for mysql_bit in [false, true] {
            for overflow in [false, true] {
                let mut bytes = vec![0, 0, 0, 0, 0, 0, 0, 0, 255];
                if overflow {
                    bytes[0] = 1;
                }
                let literal = tidb_datatype::BinaryLiteral::from(bytes);
                let datum = if mysql_bit {
                    Datum::Bit(literal)
                } else {
                    Datum::BinaryLiteral(literal)
                };
                let one = point(vec![datum]);
                let wide = Range {
                    low_val: vec![Datum::MinNotNull].into(),
                    high_val: vec![Datum::UInt(512)].into(),
                    collators: binary(1),
                    low_exclude: false,
                    high_exclude: true,
                };
                for reverse in [false, true] {
                    let (left, right) = if reverse {
                        (vec![one.clone()], vec![wide.clone()])
                    } else {
                        (vec![wide.clone()], vec![one.clone()])
                    };
                    let result = super::intersect_sorted_ranges(&left, &right, 0, false);
                    if overflow {
                        assert!(result.is_err());
                    } else {
                        let (got, fallback) = result.unwrap();
                        assert!(!fallback);
                        assert_eq!(ranges_text(&got), ranges_text(&vec![one.clone()]));
                    }
                }
            }
        }

        // Open/closed endpoints, nullable suffixes and unequal widths.
        for open in [false, true] {
            let mut left = Ranges::new();
            let mut right = Ranges::new();
            for i in 0..32_i64 {
                left.push(Range {
                    low_val: vec![Datum::Int(i * 3)].into(),
                    high_val: vec![Datum::Int(i * 3 + 1)].into(),
                    collators: binary(1),
                    low_exclude: open,
                    high_exclude: false,
                });
                right.push(Range {
                    low_val: vec![Datum::Int(i * 3), Datum::Null].into(),
                    high_val: vec![Datum::Int(i * 3 + 2), Datum::Int(2)].into(),
                    collators: binary(2),
                    low_exclude: false,
                    high_exclude: open,
                });
            }
            for merge in [false, true] {
                let want = union_ranges(
                    crate::types::intersect_ranges(&left, &right).unwrap(),
                    merge,
                )
                .unwrap();
                for reverse in [false, true] {
                    let (l, r) = if reverse {
                        (&right, &left)
                    } else {
                        (&left, &right)
                    };
                    let (got, fallback) = super::intersect_sorted_ranges(l, r, 0, merge).unwrap();
                    assert!(!fallback);
                    assert_eq!(ranges_text(&got), ranges_text(&want));
                    let (_, fallback) = super::intersect_sorted_ranges(l, r, 1, merge).unwrap();
                    assert!(fallback);
                }
            }
        }

        let make_range = |low: i64, high: i64| Range {
            low_val: vec![Datum::Int(low)].into(),
            high_val: vec![Datum::Int(high)].into(),
            collators: binary(1),
            low_exclude: false,
            high_exclude: false,
        };
        // One interval can intersect many on the opposite side; adjacent
        // encoded keys coalesce only when requested.
        let left = vec![make_range(0, 10)];
        let right = vec![make_range(0, 1), make_range(2, 3), make_range(4, 10)];
        for merge in [false, true] {
            for reverse in [false, true] {
                let (l, r) = if reverse {
                    (&right, &left)
                } else {
                    (&left, &right)
                };
                let want =
                    union_ranges(crate::types::intersect_ranges(l, r).unwrap(), merge).unwrap();
                let (got, fallback) = super::intersect_sorted_ranges(l, r, 0, merge).unwrap();
                assert!(!fallback);
                assert_eq!(ranges_text(&got), ranges_text(&want));
            }
        }
        for right in [Vec::new(), vec![make_range(11, 12)]] {
            let (got, fallback) = super::intersect_sorted_ranges(&left, &right, 0, true).unwrap();
            assert!(!fallback);
            assert!(got.is_empty());
        }
        for invalid in [
            vec![make_range(3, 4), make_range(0, 1)],
            vec![make_range(0, 3), make_range(2, 4)],
        ] {
            assert!(super::intersect_sorted_ranges(&left, &invalid, 0, true).is_err());
        }
    }

    #[test]
    fn union_ranges_merges_by_encoded_order() {
        let int_range = |low: i64, high: i64, high_exclude: bool| Range {
            low_val: vec![Datum::Int(low)].into(),
            high_val: vec![Datum::Int(high)].into(),
            collators: vec![tidb_charset::Collation::Binary],
            low_exclude: false,
            high_exclude,
        };
        // [1, 4] and [3, 6] overlap: one range.
        let merged = union_ranges(vec![int_range(3, 6, false), int_range(1, 4, false)], false)
            .expect("unions");
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].to_display_string(), "[1,6]");
        // [1, 3) and [3, 6]: touching. Without consecutive-merge they stay
        // apart; with it they fuse.
        let apart = union_ranges(vec![int_range(1, 3, true), int_range(3, 6, false)], false)
            .expect("unions");
        assert_eq!(apart.len(), 2);
        let fused = union_ranges(vec![int_range(1, 3, true), int_range(3, 6, false)], true)
            .expect("unions");
        assert_eq!(fused.len(), 1);
        assert_eq!(fused[0].to_display_string(), "[1,6]");
    }

    #[test]
    fn union_ranges_preserves_bound_encoding_errors() {
        for (low, high) in [
            (Datum::Raw(vec![1]), Datum::Int(2)),
            (Datum::Int(1), Datum::Raw(vec![2])),
        ] {
            for merge_consecutive in [false, true] {
                let result = union_ranges(
                    vec![Range {
                        low_val: vec![low.clone()].into(),
                        high_val: vec![high.clone()].into(),
                        collators: vec![tidb_charset::Collation::Binary],
                        low_exclude: false,
                        high_exclude: false,
                    }],
                    merge_consecutive,
                );
                assert!(matches!(
                    result,
                    Err(tidb_codec::CodecError::InvalidEncoding(
                        "unsupported raw datum"
                    ))
                ));
            }
        }
    }

    /// `newFieldType`: ints widen to LONGLONG keeping flags, strings drop
    /// their length, others pass through.
    #[test]
    fn range_building_types_widen_like_go() {
        let mut tiny = FieldType::new(FieldTypeCode::Tiny);
        tiny.set_flag(tiny.flags() | tidb_datatype::FieldTypeFlags::UNSIGNED);
        let widened = new_field_type(&tiny);
        assert_eq!(widened.code(), FieldTypeCode::LongLong);
        assert!(widened.is_unsigned());

        let mut varchar = FieldType::new(FieldTypeCode::Varchar);
        varchar.set_flen(10);
        varchar.set_collation_name("utf8mb4_bin");
        let widened = new_field_type(&varchar);
        assert_eq!(widened.code(), FieldTypeCode::Varchar);
        assert_eq!(widened.flen(), UNSPECIFIED_LENGTH);

        let year = FieldType::new(FieldTypeCode::Year);
        assert_eq!(new_field_type(&year).code(), FieldTypeCode::Year);
    }
}

#[cfg(test)]
mod valid_interval_fast_path_tests {
    use super::*;

    #[test]
    fn valid_interval_int_and_uint_match_key_encoding() {
        let int_vals = [
            i64::MIN,
            i64::MIN + 1,
            -2,
            -1,
            0,
            1,
            2,
            i64::MAX - 1,
            i64::MAX,
        ];
        for &a in &int_vals {
            for &b in &int_vals {
                for low_excl in [false, true] {
                    for high_excl in [false, true] {
                        let low = Point {
                            value: Datum::Int(a),
                            excl: low_excl,
                            start: true,
                        };
                        let high = Point {
                            value: Datum::Int(b),
                            excl: high_excl,
                            start: false,
                        };
                        assert_eq!(
                            valid_interval(&low, &high).unwrap(),
                            valid_interval_encoded(&low, &high).unwrap(),
                            "Int({a})..Int({b}) excl=({low_excl},{high_excl})"
                        );
                    }
                }
            }
        }

        let uint_vals = [
            0u64,
            1,
            2,
            i64::MAX as u64,
            (i64::MAX as u64) + 1,
            u64::MAX - 1,
            u64::MAX,
        ];
        for &a in &uint_vals {
            for &b in &uint_vals {
                for low_excl in [false, true] {
                    for high_excl in [false, true] {
                        let low = Point {
                            value: Datum::UInt(a),
                            excl: low_excl,
                            start: true,
                        };
                        let high = Point {
                            value: Datum::UInt(b),
                            excl: high_excl,
                            start: false,
                        };
                        assert_eq!(
                            valid_interval(&low, &high).unwrap(),
                            valid_interval_encoded(&low, &high).unwrap(),
                            "UInt({a})..UInt({b}) excl=({low_excl},{high_excl})"
                        );
                    }
                }
            }
        }
    }
}
