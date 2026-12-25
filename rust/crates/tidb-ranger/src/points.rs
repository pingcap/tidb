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

//! Go `pkg/util/ranger/points.go`, on the whole-file track: the interval
//! END-POINT model ranges are assembled from, its ordering (where the
//! open/closed and start/end flags break value ties), the canonical
//! full/null range constructors, and the constant-fixup pair
//! (`handleUnsignedCol`, `handleBoundCol`) that keeps `col op constant`
//! ranges valid when the constant sits outside the column's domain.
//!
//! The `builder` (Go's `build` dispatch over comparison/IN/LIKE/NOT
//! expressions) continues in this file next; nothing lands as a stub.

use tidb_datatype::{Datum, EvalType, FieldType, FieldTypeCode};
use tidb_charset::Collation;

use super::types::Ranges;

/// Go `RangeType`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RangeType {
    /// Go `IntRangeType`.
    Int,
    /// Go `ColumnRangeType`.
    Column,
    /// Go `IndexRangeType`.
    Index,
}

/// Go `point`: one end of an interval.
#[derive(Clone, Debug, Default)]
pub struct Point {
    /// Go `value`.
    pub value: Datum,
    /// Go `excl`.
    pub excl: bool,
    /// Go `start`.
    pub start: bool,
}

/// Go `[]*point`. One interval, which is what most conditions build, stays
/// in place.
pub type Points = smallvec::SmallVec<[Point; 2]>;

impl Point {
    /// Go `point.String`.
    #[must_use]
    pub fn to_display_string(&self) -> String {
        let val = match &self.value {
            Datum::MinNotNull => "-inf".to_owned(),
            Datum::MaxValue => "+inf".to_owned(),
            Datum::Null => "<nil>".to_owned(),
            Datum::Int(v) => v.to_string(),
            Datum::UInt(v) => v.to_string(),
            Datum::Bytes(bytes) => String::from_utf8_lossy(bytes).into_owned(),
            Datum::String(s) => String::from_utf8_lossy(s.bytes()).into_owned(),
            other => format!("{other:?}"),
        };
        if self.start {
            let symbol = if self.excl { "(" } else { "[" };
            format!("{symbol}{val}")
        } else {
            let symbol = if self.excl { ")" } else { "]" };
            format!("{val}{symbol}")
        }
    }
}

/// Go `rangePointCmp`: value order first (enums by their numeric value),
/// then the flag tie-break.
pub fn range_point_cmp(
    a: &Point,
    b: &Point,
    collator: Collation,
) -> Result<std::cmp::Ordering, tidb_datatype::DatumValueError> {
    if let (Datum::Enum(left, _), Datum::Enum(right, _)) = (&a.value, &b.value) {
        return Ok(range_point_enum_cmp(a, b, left.value(), right.value()));
    }
    let cmp = a.value.compare(&b.value, collator)?;
    if cmp != std::cmp::Ordering::Equal {
        return Ok(cmp);
    }
    Ok(range_point_equal_value_cmp(a, b))
}

/// Go `rangePointEnumCmp`: enums order by NUMBER, not collation.
fn range_point_enum_cmp(a: &Point, b: &Point, left: u64, right: u64) -> std::cmp::Ordering {
    let cmp = left.cmp(&right);
    if cmp != std::cmp::Ordering::Equal {
        return cmp;
    }
    range_point_equal_value_cmp(a, b)
}

/// Go `rangePointEqualValueCmp`, the flag tie-table: at equal values, a
/// closed start sorts before an open start, an end before a start when
/// either is open, and a closed end before an open end's shadow.
fn range_point_equal_value_cmp(a: &Point, b: &Point) -> std::cmp::Ordering {
    let less = if a.start && b.start {
        !a.excl && b.excl
    } else if a.start {
        !a.excl && !b.excl
    } else if b.start {
        a.excl || b.excl
    } else {
        a.excl && !b.excl
    };
    if less {
        std::cmp::Ordering::Less
    } else {
        std::cmp::Ordering::Equal
    }
}

/// Go `getFullRange`: `[null, +inf]` as points.
#[must_use]
pub fn get_full_range() -> Points {
    smallvec::smallvec![
        Point {
            start: true,
            ..Point::default()
        },
        Point {
            value: Datum::MaxValue,
            ..Point::default()
        },
    ]
}

/// Go `getNotNullFullRange`: `[-inf, +inf]` as points.
#[must_use]
pub fn get_not_null_full_range() -> Points {
    smallvec::smallvec![
        Point {
            value: Datum::MinNotNull,
            start: true,
            ..Point::default()
        },
        Point {
            value: Datum::MaxValue,
            ..Point::default()
        },
    ]
}

/// Go `FullIntRange`: the TABLE range, whose max must be a concrete int
/// (a table range cannot carry `MaxValueDatum`).
#[must_use]
pub fn full_int_range(is_unsigned: bool) -> Ranges {
    if is_unsigned {
        return vec![super::types::Range {
            low_val: crate::types::RangeBound::one(Datum::UInt(0)),
            high_val: crate::types::RangeBound::one(Datum::UInt(u64::MAX)),
            collators: smallvec::smallvec![Collation::Binary],
            ..super::types::Range::default()
        }];
    }
    vec![super::types::Range {
        low_val: crate::types::RangeBound::one(Datum::Int(i64::MIN)),
        high_val: crate::types::RangeBound::one(Datum::Int(i64::MAX)),
        collators: smallvec::smallvec![Collation::Binary],
        ..super::types::Range::default()
    }]
}

/// Go `FullRange`: `[null, +inf]`.
#[must_use]
pub fn full_range() -> Ranges {
    vec![super::types::Range {
        low_val: crate::types::RangeBound::one(Datum::Null),
        high_val: crate::types::RangeBound::one(Datum::MaxValue),
        collators: smallvec::smallvec![Collation::Binary],
        ..super::types::Range::default()
    }]
}

/// Go `FullNotNullRange`: `(-inf, +inf)`.
#[must_use]
pub fn full_not_null_range() -> Ranges {
    vec![super::types::Range {
        low_val: crate::types::RangeBound::one(Datum::MinNotNull),
        high_val: crate::types::RangeBound::one(Datum::MaxValue),
        collators: smallvec::smallvec![Collation::Binary],
        ..super::types::Range::default()
    }]
}

/// Go `NullRange`: `[null, null]`.
#[must_use]
pub fn null_range() -> Ranges {
    vec![super::types::Range {
        low_val: crate::types::RangeBound::one(Datum::Null),
        high_val: crate::types::RangeBound::one(Datum::Null),
        collators: smallvec::smallvec![Collation::Binary],
        ..super::types::Range::default()
    }]
}

/// Go's comparison-operator spellings, as `FuncName.L` carries them.
pub const OP_EQ: &str = "eq";
/// `ast.NE`.
pub const OP_NE: &str = "ne";
/// `ast.LT`.
pub const OP_LT: &str = "lt";
/// `ast.LE`.
pub const OP_LE: &str = "le";
/// `ast.GT`.
pub const OP_GT: &str = "gt";
/// `ast.GE`.
pub const OP_GE: &str = "ge";
/// `ast.NullEQ`.
pub const OP_NULL_EQ: &str = "nulleq";

/// Go `handleUnsignedCol`: an unsigned column compared with a NEGATIVE
/// constant. GT/GE/NE clamp to `>= 0`; every other operator has no valid
/// range.
#[must_use]
pub fn handle_unsigned_col<'a>(ft: &FieldType, mut val: Datum, op: &'a str) -> (Datum, &'a str, bool) {
    let is_unsigned = ft.flags() & tidb_datatype::FieldTypeFlags::UNSIGNED != 0;
    let is_negative = match &val {
        Datum::Int(v) => *v < 0,
        Datum::Float32(v) | Datum::Real(v) => *v < 0.0,
        Datum::Decimal(d) => d.signum() < 0,
        _ => false,
    };
    if !is_unsigned || !is_negative {
        return (val, op, true);
    }
    if op == OP_GT || op == OP_GE || op == OP_NE {
        val = match &val {
            Datum::Int(_) => Datum::UInt(0),
            Datum::Float32(_) => Datum::Float32(0.0),
            Datum::Real(_) => Datum::Real(0.0),
            Datum::Decimal(_) => Datum::Decimal(tidb_datatype::Decimal::from_int(0)),
            other => other.clone(),
        };
        return (val, OP_GE, true);
    }
    (val, op, false)
}

/// Go `handleBoundCol`: a SIGNED int column against a beyond-`MaxInt64`
/// unsigned constant clamps NE/LE/LT to `<= MaxInt64` and invalidates
/// GT/GE; a `FLOAT` column clamps at the `f32` domain the same way.
#[must_use]
pub fn handle_bound_col<'a>(ft: &FieldType, mut val: Datum, mut op: &'a str) -> (Datum, &'a str, bool) {
    let is_unsigned = ft.flags() & tidb_datatype::FieldTypeFlags::UNSIGNED != 0;
    if is_unsigned {
        return (val, op, true);
    }
    match ft.code() {
        FieldTypeCode::Tiny
        | FieldTypeCode::Short
        | FieldTypeCode::Int24
        | FieldTypeCode::Long
        | FieldTypeCode::LongLong => {
            if let Datum::UInt(v) = &val {
                if *v > i64::MAX as u64 {
                    match op {
                        OP_GT | OP_GE => return (val, op, false),
                        OP_NE | OP_LE | OP_LT => {
                            op = OP_LE;
                            val = Datum::Int(i64::MAX);
                        }
                        _ => {}
                    }
                }
            }
        }
        FieldTypeCode::Float => {
            if let Datum::Real(v) = &val {
                if *v > f64::from(f32::MAX) {
                    match op {
                        OP_GT | OP_GE => return (val, op, false),
                        OP_NE | OP_LE | OP_LT => {
                            op = OP_LE;
                            val = Datum::Float32(f64::from(f32::MAX));
                        }
                        _ => {}
                    }
                } else if *v < f64::from(-f32::MAX) {
                    match op {
                        OP_LE | OP_LT => return (val, op, false),
                        OP_GT | OP_GE | OP_NE => {
                            op = OP_GE;
                            val = Datum::Float32(f64::from(-f32::MAX));
                        }
                        _ => {}
                    }
                }
            }
        }
        _ => {}
    }
    (val, op, true)
}

/// Go `CutDatumByPrefixLen` (`ranger.go:737`) and `ReachPrefixLen`
/// (`ranger.go:763`): the same cut as `tablecodec.TruncateIndexValue`.
use tidb_tablecodec::{cut_datum_by_prefix_len, reach_prefix_len};

/// Go `cutPrefixForPoints` (`ranger.go:714`): cut every point to the
/// prefix length; a CUT point — or a START point already AT the length —
/// turns inclusive, else `col > 'xx'` over a length-2 prefix would scan
/// `(xx, +inf)` and miss `'xxx'`.
pub fn cut_prefix_for_points(points: &mut [Point], length: i64, tp: &FieldType) {
    if length == super::checker::UNSPECIFIED_LENGTH {
        return;
    }
    for p in points {
        let cut = cut_datum_by_prefix_len(&mut p.value, length, tp);
        if cut || (p.start && reach_prefix_len(&p.value, length, tp)) {
            p.excl = false;
        }
    }
}

/// Go `builder.merge`: sweep two sorted point slices in one streaming pass
/// without materializing an intermediate merged buffer. A union keeps stretches
/// covered by AT LEAST one input, an intersection stretches covered by BOTH.
fn merge_points(
    a: &[Point],
    b: &[Point],
    union: bool,
    collator: Collation,
) -> Result<Points, tidb_datatype::DatumValueError> {
    let required_in_range_count = if union { 1 } else { 2 };
    let mut in_range_count = 0usize;
    let mut result = Points::with_capacity(if union { a.len() + b.len() } else { a.len().min(b.len()) });
    let (mut i, mut j) = (0usize, 0usize);
    let mut step = |val: &Point| {
        if val.start {
            in_range_count += 1;
            if in_range_count == required_in_range_count {
                result.push(val.clone());
            }
        } else {
            if in_range_count == required_in_range_count {
                result.push(val.clone());
            }
            in_range_count -= 1;
        }
    };
    while i < a.len() && j < b.len() {
        let less = range_point_cmp(&a[i], &b[j], collator)?;
        if less == std::cmp::Ordering::Less {
            step(&a[i]);
            i += 1;
        } else {
            step(&b[j]);
            j += 1;
        }
    }
    for val in &a[i..] {
        step(val);
    }
    for val in &b[j..] {
        step(val);
    }
    Ok(result)
}

/// Go `builder.intersection`. The collator must be the SORT-KEY binary
/// collator when the points were converted to sort keys.
pub fn intersection(
    a: &[Point],
    b: &[Point],
    collator: Collation,
) -> Result<Points, tidb_datatype::DatumValueError> {
    merge_points(a, b, false, collator)
}

/// Go `builder.union`.
pub fn union(
    a: &[Point],
    b: &[Point],
    collator: Collation,
) -> Result<Points, tidb_datatype::DatumValueError> {
    merge_points(a, b, true, collator)
}

/// Why the builder failed (Go `builder.err`).
#[derive(Debug, Clone, PartialEq)]
pub enum PointBuilderError {
    /// Go `plannererrors.ErrUnsupportedType` shapes.
    Unsupported(String),
    /// A datum comparison/conversion failure.
    Value(tidb_datatype::DatumValueError),
    /// Failure evaluating a parameter or deferred endpoint in this statement.
    Eval(tidb_exprctx::EvalError),
    /// Go `ConvertTo`'s typed error that `convertPointInPlace` does not
    /// tolerate.
    Terror(tidb_terror::TerrorError),
    /// Go `errInvalidTimestampRange`: a calendar-invalid date endpoint of a
    /// TIMESTAMP column, which asks for a wider range with the original
    /// conditions retained as filters.
    InvalidTimestampRange,
}

impl std::fmt::Display for PointBuilderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unsupported(message) => f.write_str(message),
            Self::Value(error) => error.fmt(f),
            Self::Eval(error) => f.write_str(&tidb_expr::EvalErrorSql::to_mysql_error(error).error_string()),
            Self::Terror(error) => f.write_str(error.message()),
            Self::InvalidTimestampRange => f.write_str("invalid TIMESTAMP range endpoint"),
        }
    }
}

impl std::error::Error for PointBuilderError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Value(error) => Some(error),
            Self::Unsupported(_) | Self::Eval(_) | Self::Terror(_) | Self::InvalidTimestampRange => None,
        }
    }
}

impl From<tidb_codec::CodecError> for PointBuilderError {
    fn from(error: tidb_codec::CodecError) -> Self {
        Self::Unsupported(error.to_string())
    }
}

impl From<tidb_datatype::DatumValueError> for PointBuilderError {
    fn from(error: tidb_datatype::DatumValueError) -> Self {
        Self::Value(error)
    }
}

/// Go `builder`: the range-point builder. `err` carries the first failure
/// exactly as Go's field does; `skip_plan_cache_reason` carries what Go
/// pushes through `sctx.SetSkipPlanCache`, for the plan-cache caller to
/// consume when that surface wires in.
pub struct Builder<'a> {
    eval_expression: &'a ExpressionEvaluator<'a>,
    /// Go `builder.err`.
    pub err: Option<PointBuilderError>,
    /// Go `SetSkipPlanCache`'s reason, recorded not applied.
    pub skip_plan_cache_reason: Option<String>,
}

/// The current statement's evaluation of an already-built expression. Like
/// Go's ranger expression context, this never rewrites an AST or captures a
/// prepared parameter's planning-time value.
pub type ExpressionEvaluator<'a> = dyn RangerEvaluator + 'a;

/// Go `RangerContext`'s expression and type contexts: how the ranger
/// evaluates a constant, and the location and warning sink of the
/// `sctx.TypeCtx` its point conversions (`Datum.ConvertTo`) run under. A
/// bare evaluator closure converts in UTC and drops warnings.
pub trait RangerEvaluator {
    /// Evaluates one constant-foldable expression.
    fn eval(&self, expression: &Expression) -> Result<Datum, tidb_exprctx::EvalError>;

    /// Go `RangerContext.ExprCtx`: the context conditions are built under. A
    /// comparison built without the statement's takes a parameter's value for
    /// good, and a cached plan would read that value again.
    fn expr_ctx(&self) -> &dyn tidb_exprctx::Columns {
        &tidb_exprctx::NoColumns
    }

    /// Go `TypeCtx.Location()`.
    fn location(&self) -> tidb_datatype::SessionTimeZone {
        tidb_datatype::SessionTimeZone::utc()
    }

    /// Go `TypeCtx.Flags()`.
    fn type_flags(&self) -> tidb_datatype::ConversionFlags {
        tidb_datatype::ConversionFlags::default()
    }

    /// Go `TypeCtx.AppendWarning`.
    fn append_warning(&self, _code: u16, _message: &str) {}

    /// Go `TypeCtx.AppendWarning(err)` of the Go error `proto` with
    /// `message`.
    fn append_go_warning(&self, proto: &tidb_terror::TerrorError, message: &str) {
        let error = proto.generate(message.to_owned()).to_sql_error();
        self.append_warning(error.code, &error.message);
    }

    /// Go `StmtCtx.WarnHandler.WarningCount()`: the bookmark a caller that
    /// drops its evaluation's warnings takes first.
    fn warning_count(&self) -> usize {
        0
    }

    /// Go `StmtCtx.WarnHandler.TruncateWarnings(bookmark)`.
    fn truncate_warnings(&self, _bookmark: usize) {}
}

impl<F> RangerEvaluator for F
where
    F: Fn(&Expression) -> Result<Datum, tidb_exprctx::EvalError>,
{
    fn eval(&self, expression: &Expression) -> Result<Datum, tidb_exprctx::EvalError> {
        self(expression)
    }
}

/// Go `TypeCtx`'s warning sink over a ranger context.
struct RangerWarnings<'a>(&'a ExpressionEvaluator<'a>);

impl tidb_context::ConversionWarningAppender for RangerWarnings<'_> {
    fn append_conversion_warning(&self, warning: tidb_terror::TerrorError) {
        let error = warning.to_sql_error();
        self.0.append_warning(error.code, &error.message);
    }
}

/// A ranger context that evaluates and converts as `inner` does but
/// publishes no warnings: for a range set Go builds once and reuses -- an
/// access path's ranges, which `fillIndexPath` builds (and warns for) and
/// `getMaskAndRanges` takes from the cached path -- where this port derives
/// the same ranges a second time.
pub struct QuietRangerEvaluator<'a>(pub &'a ExpressionEvaluator<'a>);

impl RangerEvaluator for QuietRangerEvaluator<'_> {
    fn eval(&self, expression: &Expression) -> Result<Datum, tidb_exprctx::EvalError> {
        self.0.eval(expression)
    }

    fn expr_ctx(&self) -> &dyn tidb_exprctx::Columns {
        self.0.expr_ctx()
    }

    fn location(&self) -> tidb_datatype::SessionTimeZone {
        self.0.location()
    }

    fn type_flags(&self) -> tidb_datatype::ConversionFlags {
        self.0.type_flags()
    }
}

/// The ranger context of one statement: its expressions evaluate, and its
/// points convert, under the statement's own evaluation context (session
/// location and warnings).
pub struct StatementRangerEvaluator<'a>(pub &'a dyn tidb_exprctx::Columns);

impl RangerEvaluator for StatementRangerEvaluator<'_> {
    fn eval(&self, expression: &Expression) -> Result<Datum, tidb_exprctx::EvalError> {
        tidb_expr::eval_expression_once(expression, self.0)
    }

    fn expr_ctx(&self) -> &dyn tidb_exprctx::Columns {
        self.0
    }

    fn location(&self) -> tidb_datatype::SessionTimeZone {
        self.0.time_zone()
    }

    fn type_flags(&self) -> tidb_datatype::ConversionFlags {
        self.0.type_flags()
    }

    fn append_warning(&self, code: u16, message: &str) {
        self.0.append_warning(code, message);
    }

    fn append_go_warning(&self, proto: &tidb_terror::TerrorError, message: &str) {
        self.0.append_go_warning(proto, message);
    }

    fn warning_count(&self) -> usize {
        self.0.warning_count()
    }

    fn truncate_warnings(&self, bookmark: usize) {
        self.0.truncate_warnings(bookmark);
    }
}

/// Evaluate an expression without execution bindings.
pub fn evaluate_static(expression: &Expression) -> Result<Datum, tidb_exprctx::EvalError> {
    expression.eval(&tidb_exprctx::NoColumns, tidb_chunk::row::Row::empty())
}

impl Default for Builder<'_> {
    fn default() -> Self {
        Self::new(&crate::points::evaluate_static)
    }
}

impl std::fmt::Debug for Builder<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Builder")
            .field("err", &self.err)
            .field("skip_plan_cache_reason", &self.skip_plan_cache_reason)
            .finish_non_exhaustive()
    }
}

use tidb_expr::expression::Expression;
use tidb_expr::scalar_function::ScalarFunction;

impl<'a> Builder<'a> {
    /// Build ranges using this execution's parameters, flags and warnings.
    pub fn new(eval_expression: &'a ExpressionEvaluator<'a>) -> Self {
        Self {
            eval_expression,
            err: None,
            skip_plan_cache_reason: None,
        }
    }

    /// Go `builder.build`: one column-bound expression into points.
    pub fn build(
        &mut self,
        expr: &Expression,
        new_tp: &FieldType,
        prefix_len: i64,
        convert_to_sort_key: bool,
    ) -> Points {
        match expr {
            Expression::Column(_) => Self::build_from_column(),
            Expression::ScalarFunction(scalar) => {
                self.build_from_scalar_func(scalar, new_tp, prefix_len, convert_to_sort_key)
            }
            Expression::Constant(_) => self.build_from_constant(expr),
            Expression::CorrelatedColumn(_) | Expression::ScalarSubQuery(_) => get_full_range(),
        }
    }

    /// Go `buildFromConstant`: NULL is an empty range, falsy is empty,
    /// truthy is full.
    fn build_from_constant(&mut self, constant: &Expression) -> Points {
        let dt = match self.eval_expression.eval(constant) {
            Ok(value) => value,
            Err(error) => {
                self.err = Some(PointBuilderError::Eval(error));
                return Points::new();
            }
        };
        if matches!(dt, Datum::Null) {
            return Points::new();
        }
        match dt.to_bool() {
            Err(error) => {
                self.err = Some(error.into());
                Points::new()
            }
            Ok(converted) if converted.value == 0 => Points::new(),
            Ok(_) => get_full_range(),
        }
    }

    /// Go `buildFromColumn`: "column" is "column is true" —
    /// `[-inf, 0) (0, +inf]`.
    fn build_from_column() -> Points {
        smallvec::smallvec![
            Point {
                value: Datum::MinNotNull,
                start: true,
                ..Point::default()
            },
            Point {
                value: Datum::Int(0),
                excl: true,
                ..Point::default()
            },
            Point {
                value: Datum::Int(0),
                excl: true,
                start: true,
            },
            Point {
                value: Datum::MaxValue,
                ..Point::default()
            },
        ]
    }

    /// Go `refineValueAndOp`: re-collate a string constant to the column's
    /// collation, and adjust 2-digit/overflowed YEAR constants together
    /// with the operator.
    fn refine_value_and_op<'b>(
        col_type: &FieldType,
        value: &mut Datum,
        op: &mut &'b str,
        evaluator: &ExpressionEvaluator<'_>,
    ) -> Result<(), ()> {
        if col_type.eval_type() == EvalType::String {
            // Go `value.SetString(value.GetString(), ft.GetCollate())` for a
            // string or a binary literal: the literal's bytes, untrimmed,
            // become a string under the column's collation.
            let bytes = match value {
                Datum::String(s) => Some(s.bytes().to_vec()),
                Datum::BinaryLiteral(literal) => Some(literal.as_bytes().to_vec()),
                _ => None,
            };
            if let Some(bytes) = bytes {
                *value =
                    Datum::String(tidb_datatype::StringDatum::new(bytes, col_type.collation()));
            }
        }
        if col_type.code() == FieldTypeCode::Year && !matches!(value, Datum::Null) {
            // `col op MaxUint` behaves as `col op MaxInt` (max year 2155).
            if let Datum::UInt(v) = value {
                if *v > i64::MAX as u64 {
                    *value = Datum::Int(i64::MAX);
                }
            }
            let pre_value = match value.to_i64() {
                Ok(converted) => converted.value,
                Err(_) => return Err(()),
            };
            // Go `value.ConvertToMysqlYear(tc, col.RetType)` under the
            // statement's `TypeCtx`.
            let location = evaluator.location();
            let warnings = RangerWarnings(evaluator);
            let ctx = tidb_datatype::ConversionContext::new(
                evaluator.type_flags(),
                tidb_datatype::ConversionLocation::from_time_zone(&location),
                &warnings,
            );
            match value.convert_to_in_context(col_type, &ctx, &location) {
                Ok(converted) => {
                    let out_of_range = match &converted.error {
                        None => false,
                        Some(error)
                            if tidb_datatype::types_errors::ERR_WARN_DATA_OUT_OF_RANGE
                                .equal(Some(error)) =>
                        {
                            true
                        }
                        Some(_) => return Err(()),
                    };
                    let new_value = converted.value;
                    let new_int = match new_value.to_i64() {
                        Ok(converted) => converted.value,
                        Err(_) => pre_value,
                    };
                    *value = new_value;
                    if out_of_range {
                        // The adjusted constant may need the operator to
                        // move with it (`col < 2156` becomes `col <= 2155`).
                        match *op {
                            OP_GT => {
                                if new_int > pre_value {
                                    *op = OP_GE;
                                }
                            }
                            OP_LT => {
                                if new_int < pre_value {
                                    *op = OP_LE;
                                }
                            }
                            OP_GE | OP_LE => {}
                            // Keep the error for EQ and NE.
                            _ => return Err(()),
                        }
                    }
                }
                Err(_) => return Err(()),
            }
        }
        Ok(())
    }

    /// Go `buildFromBinOp`.
    fn build_from_bin_op(
        &mut self,
        scalar: &ScalarFunction,
        new_tp: &FieldType,
        prefix_len: i64,
        convert_to_sort_key: bool,
    ) -> Points {
        let (column, constant, mut op): (_, _, &str) =
            if let Expression::Column(col) = &scalar.args[0] {
                let constant = &scalar.args[1];
                (col, constant, scalar.func_name.lowercase())
            } else if let Expression::Column(col) = &scalar.args[1] {
                let constant = &scalar.args[0];
                // The mirrored operand order flips the inequality.
                let op = match scalar.func_name.lowercase() {
                    "ge" => OP_LE,
                    "gt" => OP_LT,
                    "lt" => OP_GT,
                    "le" => OP_GE,
                    other => other,
                };
                (col, constant, op)
            } else {
                return Points::new();
            };
        let Some(ft) = column.ret_type.as_deref() else {
            return Points::new();
        };
        // Go evaluates either non-column operand using the current statement
        // context and an empty row, including scalar functions of parameters.
        let Ok(mut value) = self.eval_expression.eval(constant) else {
            return Points::new();
        };
        if op != OP_NULL_EQ && matches!(value, Datum::Null) {
            return Points::new();
        }
        if Self::refine_value_and_op(ft, &mut value, &mut op, self.eval_expression).is_err() {
            if op == OP_NE {
                // col != an impossible value (not a valid year).
                return get_not_null_full_range();
            }
            // col = an impossible value.
            return Points::new();
        }

        let (value, op, valid) = handle_unsigned_col(ft, value, op);
        if !valid {
            return Points::new();
        }
        let (value, op, valid) = handle_bound_col(ft, value, op);
        if !valid {
            return Points::new();
        }

        if ft.code() == FieldTypeCode::Enum && ft.eval_type() == EvalType::String {
            return handle_enum_from_bin_op(ft, &value, op);
        }

        let mut res = match op {
            OP_NULL_EQ if matches!(value, Datum::Null) => smallvec::smallvec![
                Point {
                    start: true,
                    ..Point::default()
                },
                Point::default(),
            ],
            OP_NULL_EQ | OP_EQ => smallvec::smallvec![
                Point {
                    value: value.clone(),
                    start: true,
                    ..Point::default()
                },
                Point {
                    value,
                    ..Point::default()
                },
            ],
            OP_NE => smallvec::smallvec![
                Point {
                    value: Datum::MinNotNull,
                    start: true,
                    ..Point::default()
                },
                Point {
                    value: value.clone(),
                    excl: true,
                    ..Point::default()
                },
                Point {
                    value,
                    start: true,
                    excl: true,
                },
                Point {
                    value: Datum::MaxValue,
                    ..Point::default()
                },
            ],
            OP_LT => smallvec::smallvec![
                Point {
                    value: Datum::MinNotNull,
                    start: true,
                    ..Point::default()
                },
                Point {
                    value,
                    excl: true,
                    ..Point::default()
                },
            ],
            OP_LE => smallvec::smallvec![
                Point {
                    value: Datum::MinNotNull,
                    start: true,
                    ..Point::default()
                },
                Point {
                    value,
                    ..Point::default()
                },
            ],
            OP_GT => smallvec::smallvec![
                Point {
                    value,
                    start: true,
                    excl: true,
                },
                Point {
                    value: Datum::MaxValue,
                    ..Point::default()
                },
            ],
            OP_GE => smallvec::smallvec![
                Point {
                    value,
                    start: true,
                    ..Point::default()
                },
                Point {
                    value: Datum::MaxValue,
                    ..Point::default()
                },
            ],
            _ => return Points::new(),
        };
        cut_prefix_for_points(&mut res, prefix_len, ft);
        if convert_to_sort_key {
            if let Err(error) =
                convert_points_to_sort_key_in_place(&mut res, new_tp, self.eval_expression)
            {
                self.err = Some(error);
                return get_full_range();
            }
        }
        res
    }

    /// Go `buildFromIsTrue`.
    fn build_from_is_true(is_not: bool, keep_null: bool) -> Points {
        if is_not {
            if keep_null {
                // Range is {[0, 0]}.
                return smallvec::smallvec![
                    Point {
                        value: Datum::Int(0),
                        start: true,
                        ..Point::default()
                    },
                    Point {
                        value: Datum::Int(0),
                        ..Point::default()
                    },
                ];
            }
            // NOT TRUE is {[null, null], [0, 0]}.
            return smallvec::smallvec![
                Point {
                    start: true,
                    ..Point::default()
                },
                Point::default(),
                Point {
                    value: Datum::Int(0),
                    start: true,
                    ..Point::default()
                },
                Point {
                    value: Datum::Int(0),
                    ..Point::default()
                },
            ];
        }
        // TRUE is {[-inf, 0), (0, +inf]}.
        Self::build_from_column()
    }

    /// Go `buildFromIsFalse`.
    fn build_from_is_false(is_not: bool) -> Points {
        if is_not {
            // NOT FALSE is {[null, 0), (0, +inf]}.
            return smallvec::smallvec![
                Point {
                    start: true,
                    ..Point::default()
                },
                Point {
                    value: Datum::Int(0),
                    excl: true,
                    ..Point::default()
                },
                Point {
                    value: Datum::Int(0),
                    start: true,
                    excl: true,
                },
                Point {
                    value: Datum::MaxValue,
                    ..Point::default()
                },
            ];
        }
        // FALSE is {[0, 0]}.
        smallvec::smallvec![
            Point {
                value: Datum::Int(0),
                start: true,
                ..Point::default()
            },
            Point {
                value: Datum::Int(0),
                ..Point::default()
            },
        ]
    }

    /// Go `buildFromIn`: `(points, has_null)`.
    fn build_from_in(
        &mut self,
        scalar: &ScalarFunction,
        new_tp: &FieldType,
        prefix_len: i64,
        convert_to_sort_key: bool,
    ) -> (Points, bool) {
        let mut has_null = false;
        let Some(ft) = scalar.args[0].static_type().cloned() else {
            return (get_full_range(), has_null);
        };
        let mut range_points = Points::with_capacity((scalar.args.len() - 1) * 2);
        for e in &scalar.args[1..] {
            let Expression::Constant(_) = e else {
                self.err = Some(PointBuilderError::Unsupported(format!(
                    "expr:{e:?} is not constant"
                )));
                return (get_full_range(), has_null);
            };
            let mut dt = match self.eval_expression.eval(e) {
                Ok(value) => value,
                Err(_) => {
                    // Go buildFromIn reports unsupported evaluation here,
                    // while scalar comparisons simply produce no points.
                    self.err = Some(PointBuilderError::Unsupported(format!(
                        "expr:{e:?} is not evaluated"
                    )));
                    return (get_full_range(), has_null);
                }
            };
            if matches!(dt, Datum::Null) {
                has_null = true;
                continue;
            }
            // Go's `tc`: the statement's `TypeCtx`.
            let location = self.eval_expression.location();
            let warnings = RangerWarnings(self.eval_expression);
            let tc = tidb_datatype::ConversionContext::new(
                self.eval_expression.type_flags(),
                tidb_datatype::ConversionLocation::from_time_zone(&location),
                &warnings,
            );
            let convert = |dt: &Datum| {
                dt.convert_to_in_context(&ft, &tc, &location)
                    .ok()
                    .and_then(|converted| converted.error.is_none().then_some(converted.value))
            };
            if ft.code() == FieldTypeCode::Enum {
                let converted = match &dt {
                    Datum::String(_) | Datum::Bytes(_) | Datum::BinaryLiteral(_) => {
                        // "Can't use ConvertTo directly": a numerical string
                        // must not become an enum ORDINAL in a select.
                        let text = match &dt {
                            Datum::String(s) => s.bytes().to_vec(),
                            Datum::Bytes(b) => b.to_vec(),
                            Datum::BinaryLiteral(b) => b.as_bytes().to_vec(),
                            _ => unreachable!("the arm matched string kinds"),
                        };
                        ft.with_elems_visible(|elems| {
                            tidb_datatype::parse_enum_name(elems, text.as_slice(), ft.collation())
                        })
                        .ok()
                        .map(|member| Datum::Enum(member, ft.collation()))
                    }
                    _ => convert(&dt),
                };
                // in (..., an impossible enum, ...): the member is empty —
                // skip it.
                let Some(converted) = converted else { continue };
                dt = converted;
            }
            if ft.code() == FieldTypeCode::Year {
                // Go `ConvertToMysqlYear`: in (..., an impossible year, ...)
                // the range is empty, so skip it.
                let Some(converted) = convert(&dt) else { continue };
                dt = converted;
            }
            // "refine the string like what we did in builder.buildFromBinOp":
            // a string or binary literal's untrimmed bytes, re-collated.
            if ft.eval_type() == EvalType::String {
                let bytes = match &dt {
                    Datum::String(s) => Some(s.bytes().to_vec()),
                    Datum::BinaryLiteral(literal) => Some(literal.as_bytes().to_vec()),
                    _ => None,
                };
                if let Some(bytes) = bytes {
                    dt = Datum::String(tidb_datatype::StringDatum::new(bytes, ft.collation()));
                }
            }
            range_points.push(Point {
                value: dt.clone(),
                start: true,
                ..Point::default()
            });
            range_points.push(Point {
                value: dt,
                ..Point::default()
            });
        }
        let collator = ft.collation();
        let mut sort_err = None;
        range_points.sort_by(|a, b| match range_point_cmp(a, b, collator) {
            Ok(order) => order,
            Err(error) => {
                sort_err = Some(error);
                std::cmp::Ordering::Equal
            }
        });
        if let Some(error) = sort_err {
            self.err = Some(error.into());
        }
        // Check and remove duplicates: Go's two-cursor sweep keeps the
        // first point of each equal start/end run.
        let mut cur_pos = 0;
        let mut front_pos = 0;
        while front_pos < range_points.len() {
            if range_points[cur_pos].start == range_points[front_pos].start {
                front_pos += 1;
            } else {
                cur_pos += 1;
                range_points.swap(cur_pos, front_pos);
                front_pos += 1;
            }
        }
        if cur_pos > 0 {
            cur_pos += 1;
        }
        range_points.truncate(cur_pos);
        cut_prefix_for_points(&mut range_points, prefix_len, &ft);
        if convert_to_sort_key {
            if let Err(error) =
                convert_points_to_sort_key_in_place(&mut range_points, new_tp, self.eval_expression)
            {
                self.err = Some(error);
                return (get_full_range(), false);
            }
        }
        (range_points, has_null)
    }

    /// Go `newBuildFromPatternLike`.
    fn new_build_from_pattern_like(
        &mut self,
        scalar: &ScalarFunction,
        new_tp: &FieldType,
        prefix_len: i64,
        convert_to_sort_key: bool,
    ) -> Points {
        let (_, collation) = scalar.collation.charset_and_collation();
        let Some(tp_of_pattern) = scalar.args[0].static_type().cloned() else {
            return get_full_range();
        };
        if !tidb_datatype::compatible_collate(tp_of_pattern.collation_name(), collation) {
            return get_full_range();
        }
        let Expression::Constant(_) = &scalar.args[1] else {
            return get_full_range();
        };
        let pattern_value = match self.eval_expression.eval(&scalar.args[1]) {
            Ok(value) => value,
            Err(error) => {
                self.err = Some(PointBuilderError::Eval(error));
                return get_full_range();
            }
        };
        let Ok(pattern) = pattern_value.sql_string() else {
            self.err = Some(PointBuilderError::Unsupported(
                "pattern is not printable".to_owned(),
            ));
            return get_full_range();
        };
        // Case 1: the empty pattern matches only the empty string.
        if pattern.is_empty() {
            let empty = || {
                Datum::String(tidb_datatype::StringDatum::new(
                    Vec::new(),
                    tp_of_pattern.collation(),
                ))
            };
            let mut res = smallvec::smallvec![
                Point {
                    value: empty(),
                    start: true,
                    ..Point::default()
                },
                Point {
                    value: empty(),
                    ..Point::default()
                },
            ];
            if convert_to_sort_key {
                if let Err(error) =
                    convert_points_to_sort_key_in_place(&mut res, new_tp, self.eval_expression)
                {
                    self.err = Some(error);
                    return get_full_range();
                }
            }
            return res;
        }
        let Expression::Constant(_) = &scalar.args[2] else {
            return get_full_range();
        };
        let escape_value = match self.eval_expression.eval(&scalar.args[2]) {
            Ok(value) => value,
            Err(error) => {
                self.err = Some(PointBuilderError::Eval(error));
                return get_full_range();
            }
        };
        let Datum::Int(escape) = escape_value else {
            return get_full_range();
        };
        let escape = escape as u8;
        let pattern_bytes = pattern.as_bytes();
        let mut low_value: Vec<u8> = Vec::with_capacity(pattern_bytes.len());
        let mut exclude = false;
        let mut is_exact_match = true;
        let mut i = 0;
        while i < pattern_bytes.len() {
            if pattern_bytes[i] == escape {
                i += 1;
                if i < pattern_bytes.len() {
                    low_value.push(pattern_bytes[i]);
                } else {
                    low_value.push(escape);
                }
                i += 1;
                continue;
            }
            if pattern_bytes[i] == b'%' {
                is_exact_match = false;
                break;
            } else if pattern_bytes[i] == b'_' {
                // Exclude the prefix — but a PAD SPACE collation would then
                // miss 'xxx   ' (trailing spaces trim in index keys).
                if !tidb_datatype::is_pad_space_collation(collation) {
                    exclude = true;
                }
                is_exact_match = false;
                break;
            }
            low_value.push(pattern_bytes[i]);
            i += 1;
        }
        // Case 2: nothing before the wildcard — full not-null range.
        if low_value.is_empty() {
            return get_not_null_full_range();
        }
        // Case 3: no wildcard at all — a point.
        if is_exact_match {
            let val = Datum::String(tidb_datatype::StringDatum::new(
                low_value,
                tp_of_pattern.collation(),
            ));
            let mut res = smallvec::smallvec![
                Point {
                    value: val.clone(),
                    start: true,
                    ..Point::default()
                },
                Point {
                    value: val,
                    ..Point::default()
                },
            ];
            cut_prefix_for_points(&mut res, prefix_len, &tp_of_pattern);
            if convert_to_sort_key {
                if let Err(error) =
                    convert_points_to_sort_key_in_place(&mut res, new_tp, self.eval_expression)
                {
                    self.err = Some(error);
                    return get_full_range();
                }
            }
            return res;
        }
        // Case 4-1: not a _bin/binary collation and no sort-key conversion —
        // no range for the wildcard.
        if !convert_to_sort_key && !tidb_datatype::is_bin_collation(tp_of_pattern.collation_name())
        {
            return get_not_null_full_range();
        }
        // Case 4-2: the wildcard range — end key is sortKey(start) + 1.
        let mut original_start_point = Point {
            value: Datum::String(tidb_datatype::StringDatum::new(
                low_value,
                tp_of_pattern.collation(),
            )),
            start: true,
            excl: exclude,
        };
        {
            let mut single = [original_start_point.clone()];
            cut_prefix_for_points(&mut single, prefix_len, &tp_of_pattern);
            original_start_point = single[0].clone();
        }
        let should_trim_trailing_space = tidb_datatype::is_pad_space_collation(collation);
        let mut start_point = original_start_point.clone();
        if let Err(error) = convert_point_to_sort_key_in_place(
            &mut start_point,
            new_tp,
            should_trim_trailing_space,
            self.eval_expression,
        ) {
            self.err = Some(error);
            return get_full_range();
        }
        let mut sort_key_point_without_trim = original_start_point;
        if let Err(error) = convert_point_to_sort_key_in_place(
            &mut sort_key_point_without_trim,
            new_tp,
            false,
            self.eval_expression,
        ) {
            self.err = Some(error);
            return get_full_range();
        }
        let mut sort_key_without_trim = match &sort_key_point_without_trim.value {
            Datum::Bytes(bytes) => bytes.clone(),
            Datum::String(s) => s.bytes().to_vec(),
            _ => Vec::new(),
        };
        let mut end_point = Point {
            value: Datum::MaxValue,
            excl: true,
            ..Point::default()
        };
        for i in (0..sort_key_without_trim.len()).rev() {
            // Increment the last byte: "abc" ends at "abd".
            sort_key_without_trim[i] = sort_key_without_trim[i].wrapping_add(1);
            if sort_key_without_trim[i] != 0 {
                end_point.value = Datum::Bytes(sort_key_without_trim);
                break;
            }
            if i == 0 {
                end_point.value = Datum::MaxValue;
            }
        }
        smallvec::smallvec![start_point, end_point]
    }

    /// Go `buildFromNot`.
    fn build_from_not(
        &mut self,
        scalar: &ScalarFunction,
        new_tp: &FieldType,
        prefix_len: i64,
        convert_to_sort_key: bool,
    ) -> Points {
        match scalar.func_name.lowercase() {
            "istrue" => Self::build_from_is_true(true, false),
            "istrue_with_null" => Self::build_from_is_true(true, true),
            "isfalse" => Self::build_from_is_false(true),
            "in" => {
                // Cutting the prefix INSIDE buildFromIn would make the
                // inversion wrong ('ab' between 'a' and 'b' would be
                // missed): cut and convert HERE, after inverting.
                let (mut range_points, has_null) =
                    self.build_from_in(scalar, new_tp, super::checker::UNSPECIFIED_LENGTH, false);
                if has_null {
                    return Points::new();
                }
                let Some(ft) = scalar.args[0].static_type().cloned() else {
                    return get_full_range();
                };
                // Negative members are unreachable for an unsigned int
                // column: drop them before inverting.
                if let Expression::Column(column) = &scalar.args[0] {
                    let is_unsigned_int_col = column.ret_type.as_deref().is_some_and(|ret| {
                        ret.flags() & tidb_datatype::FieldTypeFlags::UNSIGNED != 0
                            && matches!(
                                ret.code(),
                                FieldTypeCode::Tiny
                                    | FieldTypeCode::Short
                                    | FieldTypeCode::Int24
                                    | FieldTypeCode::Long
                                    | FieldTypeCode::LongLong
                            )
                    });
                    if is_unsigned_int_col {
                        let mut non_negative_pos = 0;
                        while non_negative_pos < range_points.len() {
                            let value = &range_points[non_negative_pos].value;
                            let non_negative = match value {
                                Datum::UInt(_) => true,
                                Datum::Int(v) => *v >= 0,
                                _ => true,
                            };
                            if non_negative {
                                break;
                            }
                            non_negative_pos += 2;
                        }
                        range_points.drain(..non_negative_pos.min(range_points.len()));
                    }
                }
                let mut ret = Points::with_capacity(2 + range_points.len());
                let mut previous_value = Datum::Null;
                let mut i = 0;
                while i < range_points.len() {
                    ret.push(Point {
                        value: previous_value.clone(),
                        start: true,
                        excl: true,
                    });
                    ret.push(Point {
                        value: range_points[i].value.clone(),
                        excl: true,
                        ..Point::default()
                    });
                    previous_value = range_points[i].value.clone();
                    i += 2;
                }
                // The tail interval (last member, +inf].
                ret.push(Point {
                    value: previous_value,
                    start: true,
                    excl: true,
                });
                ret.push(Point {
                    value: Datum::MaxValue,
                    ..Point::default()
                });
                cut_prefix_for_points(&mut ret, prefix_len, &ft);
                if convert_to_sort_key {
                    if let Err(error) =
                        convert_points_to_sort_key_in_place(&mut ret, new_tp, self.eval_expression)
                    {
                        self.err = Some(error);
                        return get_full_range();
                    }
                }
                ret
            }
            "like" => {
                self.err = Some(PointBuilderError::Unsupported(
                    "NOT LIKE is not supported.".to_owned(),
                ));
                get_full_range()
            }
            "isnull" => get_not_null_full_range(),
            // Go's TODO: unhandled NOT shapes answer the full range for
            // correctness.
            _ => get_full_range(),
        }
    }

    /// Go `buildFromScalarFunc`.
    fn build_from_scalar_func(
        &mut self,
        scalar: &ScalarFunction,
        new_tp: &FieldType,
        prefix_len: i64,
        convert_to_sort_key: bool,
    ) -> Points {
        match scalar.func_name.lowercase() {
            "ge" | "gt" | "lt" | "le" | "eq" | "ne" | "nulleq" => {
                self.build_from_bin_op(scalar, new_tp, prefix_len, convert_to_sort_key)
            }
            "and" => {
                let collator = if convert_to_sort_key {
                    Collation::Binary
                } else {
                    new_tp.collation()
                };
                let a = self.build(&scalar.args[0], new_tp, prefix_len, convert_to_sort_key);
                let b = self.build(&scalar.args[1], new_tp, prefix_len, convert_to_sort_key);
                match intersection(&a, &b, collator) {
                    Ok(points) => points,
                    Err(error) => {
                        self.err = Some(error.into());
                        Points::new()
                    }
                }
            }
            "or" => {
                let collator = if convert_to_sort_key {
                    Collation::Binary
                } else {
                    new_tp.collation()
                };
                let a = self.build(&scalar.args[0], new_tp, prefix_len, convert_to_sort_key);
                let b = self.build(&scalar.args[1], new_tp, prefix_len, convert_to_sort_key);
                match union(&a, &b, collator) {
                    Ok(points) => points,
                    Err(error) => {
                        self.err = Some(error.into());
                        Points::new()
                    }
                }
            }
            "istrue" => Self::build_from_is_true(false, false),
            "istrue_with_null" => Self::build_from_is_true(false, true),
            "isfalse" => Self::build_from_is_false(false),
            "in" => {
                self.build_from_in(scalar, new_tp, prefix_len, convert_to_sort_key)
                    .0
            }
            "like" => {
                self.new_build_from_pattern_like(scalar, new_tp, prefix_len, convert_to_sort_key)
            }
            "isnull" => smallvec::smallvec![
                Point {
                    start: true,
                    ..Point::default()
                },
                Point::default(),
            ],
            "not" => {
                if let Expression::ScalarFunction(inner) = &scalar.args[0] {
                    self.build_from_not(inner, new_tp, prefix_len, convert_to_sort_key)
                } else {
                    Points::new()
                }
            }
            _ => Points::new(),
        }
    }
}

/// Go `handleEnumFromBinOp`: walk EVERY member (plus the empty zero enum)
/// and keep the members satisfying the comparison — enum ranges are point
/// sets.
fn handle_enum_from_bin_op(ft: &FieldType, val: &Datum, op: &str) -> Points {
    ft.with_elems_visible(|elems| {
        let mut res = Points::with_capacity((elems.len() + 1) * 2);
        if op == OP_NULL_EQ && matches!(val, Datum::Null) {
            res.push(Point {
                start: true,
                ..Point::default()
            });
            res.push(Point::default());
        }
        for i in 0..=elems.len() {
            let member = if i == 0 {
                tidb_datatype::MysqlEnum::new("", 0)
            } else {
                tidb_datatype::MysqlEnum::new(elems[i - 1].clone(), i as u64)
            };
            let d = Datum::Enum(member, ft.collation());
            let Ok(cmp) = d.compare(val, ft.collation()) else {
                continue;
            };
            use std::cmp::Ordering;
            let keep = match op {
                OP_LT => cmp == Ordering::Less,
                OP_LE => cmp != Ordering::Greater,
                OP_GT => cmp == Ordering::Greater,
                OP_GE => cmp != Ordering::Less,
                OP_EQ | OP_NULL_EQ => cmp == Ordering::Equal,
                OP_NE => cmp != Ordering::Equal,
                _ => false,
            };
            if keep {
                res.push(Point {
                    value: d.clone(),
                    start: true,
                    ..Point::default()
                });
                res.push(Point {
                    value: d,
                    ..Point::default()
                });
            }
        }
        res
    })
}

/// Go `convertPointInPlace` (`ranger.go:177`): convert the point's value
/// into the range's working type, TOLERATING the conversion events Go
/// tolerates, and adjust the exclusion when the cast MOVED the value.
pub fn convert_point_in_place(
    p: &mut Point,
    new_tp: &FieldType,
    evaluator: &ExpressionEvaluator<'_>,
    skip_plan_cache_reason: &mut Option<String>,
) -> Result<(), PointBuilderError> {
    if matches!(p.value, Datum::MaxValue | Datum::MinNotNull) {
        return Ok(());
    }
    if let Datum::Time(t) = &p.value {
        // Check before the conversion can adjust an invalid date near a DST
        // transition; UTC checks calendar validity without rejecting valid
        // local DST-gap times.
        if new_tp.code() == FieldTypeCode::Timestamp && !t.is_zero() {
            if let Err(error) = t.go_time(&chrono::Utc) {
                *skip_plan_cache_reason = Some(format!("{error} when converting {:?}", p.value));
                return Err(PointBuilderError::InvalidTimestampRange);
            }
        }
    }
    let location = evaluator.location();
    let warnings = RangerWarnings(evaluator);
    // Go `p.value.ConvertTo(sctx.TypeCtx, newTp)`: truncations and the DST
    // adjustment reach the statement through the context; the error is what
    // the ladder below tolerates.
    let ctx = tidb_datatype::ConversionContext::new(
        evaluator.type_flags(),
        tidb_datatype::ConversionLocation::from_time_zone(&location),
        &warnings,
    );
    let casted = match p.value.convert_to_in_context(new_tp, &ctx, &location) {
        Ok(converted) => match converted.error {
            None => converted.value,
            Some(error) => {
                // skip plan cache in this case for safety.
                *skip_plan_cache_reason =
                    Some(format!("{} when converting {:?}", error.message(), p.value));
                let is = |proto: &tidb_terror::TerrorError| proto.equal(Some(&error));
                if (new_tp.code() == FieldTypeCode::Year
                    && is(&tidb_datatype::types_errors::ERR_WARN_DATA_OUT_OF_RANGE))
                    || (new_tp.code() == FieldTypeCode::Bit
                        && is(&tidb_datatype::types_errors::ERR_DATA_TOO_LONG))
                    || (matches!(
                        new_tp.code(),
                        FieldTypeCode::NewDecimal
                            | FieldTypeCode::Tiny
                            | FieldTypeCode::Short
                            | FieldTypeCode::Int24
                            | FieldTypeCode::Long
                            | FieldTypeCode::LongLong
                            | FieldTypeCode::Float
                    ) && is(&tidb_datatype::types_errors::ERR_OVERFLOW))
                    || (matches!(p.value, Datum::Time(_))
                        && new_tp.code() == FieldTypeCode::Timestamp
                        && is(&tidb_datatype::types_errors::ERR_WRONG_VALUE))
                {
                    // A trimmed valid boundary point value is returned and
                    // the `excl` adjusted below (issues #20101, #19067,
                    // #28424); impossible ranges are skipped later.
                    converted.value
                } else if new_tp.code() == FieldTypeCode::Enum
                    && is(&tidb_datatype::types_errors::ERR_TRUNCATED)
                {
                    // "We should cover Enum upper overflow, and convert to
                    // the biggest value."
                    if go_datum_int64_field(&p.value) > 0 {
                        let upper = new_tp.with_elems_visible(|elems| {
                            elems.last().map(|last| {
                                tidb_datatype::MysqlEnum::new(last.clone(), elems.len() as u64)
                            })
                        });
                        let Some(upper) = upper else {
                            return Err(PointBuilderError::Unsupported(
                                "an enum without members has no upper value".to_owned(),
                            ));
                        };
                        Datum::Enum(upper, new_tp.collation())
                    } else {
                        converted.value
                    }
                } else if is(&tidb_charset::charset_errors::ERR_INVALID_CHARACTER_STRING) {
                    // The invalid string can be produced by changing datum's
                    // underlying bytes directly; skip it.
                    return Ok(());
                } else {
                    return Err(PointBuilderError::Terror(error));
                }
            }
        },
        Err(error) => {
            *skip_plan_cache_reason = Some(format!("{error} when converting {:?}", p.value));
            match error {
                // Go issue #28424: a DATE[TIME] point outside TIMESTAMP's
                // range (or an impossible date) cannot match a point select,
                // so `ErrWrongValue` is ignored and the value Go's
                // `convertToMysqlTimestamp` returns -- the same time, retyped
                // -- still compares by its representation.
                tidb_datatype::DatumValueError::IncorrectTemporal(fallback)
                    if matches!(p.value, Datum::Time(_))
                        && new_tp.code() == FieldTypeCode::Timestamp =>
                {
                    Datum::Time(fallback)
                }
                // The hard-failure arms Go tolerates end in `return nil` with
                // the point untouched (invalid character strings); everything
                // else surfaces.
                error => {
                    return match new_tp.code() {
                        FieldTypeCode::String
                        | FieldTypeCode::VarString
                        | FieldTypeCode::Varchar => Ok(()),
                        _ => Err(error.into()),
                    };
                }
            }
        }
    };
    let cmp = p.value.compare(&casted, new_tp.collation())?;
    p.value = casted;
    if cmp == std::cmp::Ordering::Equal {
        return Ok(());
    }
    let val_cmp_casted = cmp;
    if p.start {
        if p.excl {
            if val_cmp_casted == std::cmp::Ordering::Less {
                // "a > 1.9" converts to "a >= 2".
                p.excl = false;
            }
        } else if val_cmp_casted == std::cmp::Ordering::Greater {
            // "a >= 1.1" converts to "a > 1".
            p.excl = true;
        }
    } else if p.excl {
        if val_cmp_casted == std::cmp::Ordering::Greater {
            // "a < 1.1" converts to "a <= 1".
            p.excl = false;
        }
    } else if val_cmp_casted == std::cmp::Ordering::Less {
        // "a <= 1.9" converts to "a < 2".
        p.excl = true;
    }
    Ok(())
}

/// Go `Datum.GetInt64()` -- the raw `i` field -- for the kinds a point
/// converted to an ENUM can hold: the value of an integer, the bits of a
/// float, the ordinal of an enum or set; zero for the kinds that keep `i`
/// unused (strings, decimals).
fn go_datum_int64_field(value: &Datum) -> i64 {
    match value {
        Datum::Int(value) => *value,
        Datum::UInt(value) => *value as i64,
        Datum::Real(value) | Datum::Float32(value) => value.to_bits() as i64,
        Datum::Enum(value, _) => value.value() as i64,
        Datum::Set(value, _) => value.value() as i64,
        _ => 0,
    }
}

/// Go `convertPointsToSortKeyInPlace` (`points.go:110`).
fn convert_points_to_sort_key_in_place(
    points: &mut [Point],
    new_tp: &FieldType,
    evaluator: &ExpressionEvaluator<'_>,
) -> Result<(), PointBuilderError> {
    if new_tp.eval_type() != EvalType::String
        || matches!(new_tp.code(), FieldTypeCode::Enum | FieldTypeCode::Set)
    {
        return Ok(());
    }
    for p in points {
        convert_point_to_sort_key_in_place(p, new_tp, true, evaluator)?;
    }
    Ok(())
}

/// Go `convertPointToSortKeyInPlace` (`points.go:128`).
fn convert_point_to_sort_key_in_place(
    p: &mut Point,
    new_tp: &FieldType,
    trim_trailing_space: bool,
    evaluator: &ExpressionEvaluator<'_>,
) -> Result<(), PointBuilderError> {
    let mut skip_reason = None;
    convert_point_in_place(p, new_tp, evaluator, &mut skip_reason)?;
    let Datum::String(s) = &p.value else {
        return Ok(());
    };
    if new_tp.collation_name() == "binary" || !tidb_datatype::new_collation_enabled() {
        return Ok(());
    }
    let collator = tidb_datatype::get_collator(new_tp.collation_name());
    let sort_key = if trim_trailing_space {
        collator.key(s.bytes())
    } else {
        collator.key_without_trim_right_space(s.bytes())
    };
    p.value = Datum::Bytes(sort_key);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn start(value: Datum, excl: bool) -> Point {
        Point {
            value,
            excl,
            start: true,
        }
    }

    fn end(value: Datum, excl: bool) -> Point {
        Point {
            value,
            excl,
            start: false,
        }
    }

    /// The point display strings Go's `point.String` writes.
    #[test]
    fn points_display_like_go() {
        assert_eq!(start(Datum::Int(3), false).to_display_string(), "[3");
        assert_eq!(start(Datum::Int(3), true).to_display_string(), "(3");
        assert_eq!(end(Datum::Int(3), false).to_display_string(), "3]");
        assert_eq!(end(Datum::Int(3), true).to_display_string(), "3)");
        assert_eq!(start(Datum::MinNotNull, false).to_display_string(), "[-inf");
        assert_eq!(end(Datum::MaxValue, false).to_display_string(), "+inf]");
    }

    /// Go `rangePointEqualValueCmp`'s tie-table, case by case: the four
    /// start/end combinations with their exclusion outcomes.
    #[test]
    fn equal_value_points_order_by_their_flags() {
        use std::cmp::Ordering::{Equal, Less};
        let cmp =
            |a: &Point, b: &Point| range_point_cmp(a, b, Collation::Binary).expect("compares");
        let v = || Datum::Int(5);
        // Two starts: closed before open.
        assert_eq!(cmp(&start(v(), false), &start(v(), true)), Less);
        assert_eq!(cmp(&start(v(), true), &start(v(), false)), Equal);
        // Start vs end: a closed start is less than a closed end?? No —
        // Go: start && !end -> less when both closed.
        assert_eq!(cmp(&start(v(), false), &end(v(), false)), Less);
        assert_eq!(cmp(&start(v(), true), &end(v(), false)), Equal);
        // End vs start: less when either is open.
        assert_eq!(cmp(&end(v(), true), &start(v(), false)), Less);
        assert_eq!(cmp(&end(v(), false), &start(v(), true)), Less);
        assert_eq!(cmp(&end(v(), false), &start(v(), false)), Equal);
        // Two ends: open before closed.
        assert_eq!(cmp(&end(v(), true), &end(v(), false)), Less);
        assert_eq!(cmp(&end(v(), false), &end(v(), true)), Equal);
        // Different values order by value regardless of flags.
        assert_eq!(
            cmp(&end(Datum::Int(4), true), &start(Datum::Int(5), true)),
            Less
        );
    }

    /// Go `handleUnsignedCol`'s table: negative constants against an
    /// unsigned column clamp GT/GE/NE to `>= 0` and invalidate the rest.
    #[test]
    fn unsigned_columns_clamp_negative_constants() {
        let mut unsigned_ft = FieldType::new(FieldTypeCode::LongLong);
        unsigned_ft.set_flag(unsigned_ft.flags() | tidb_datatype::FieldTypeFlags::UNSIGNED);

        let (val, op, valid) = handle_unsigned_col(&unsigned_ft, Datum::Int(-1), OP_GT);
        assert!(valid);
        assert_eq!(op, OP_GE);
        assert!(matches!(val, Datum::UInt(0)));

        let (_, _, valid) = handle_unsigned_col(&unsigned_ft, Datum::Int(-1), OP_LT);
        assert!(!valid, "unsigned < negative has no range");
        let (_, _, valid) = handle_unsigned_col(&unsigned_ft, Datum::Int(-1), OP_EQ);
        assert!(!valid);

        // A signed column, or a non-negative value, passes through.
        let signed_ft = FieldType::new(FieldTypeCode::LongLong);
        let (val, op, valid) = handle_unsigned_col(&signed_ft, Datum::Int(-1), OP_LT);
        assert!(valid);
        assert_eq!(op, OP_LT);
        assert!(matches!(val, Datum::Int(-1)));
    }

    /// Go `handleBoundCol`'s table: a beyond-MaxInt64 constant against a
    /// signed int column, and the f32 domain clamp for FLOAT columns.
    #[test]
    fn bound_columns_clamp_out_of_domain_constants() {
        let signed_ft = FieldType::new(FieldTypeCode::LongLong);
        let big = Datum::UInt(u64::MAX);
        let (_, _, valid) = handle_bound_col(&signed_ft, big.clone(), OP_GT);
        assert!(!valid, "signed > MaxUint has no range");
        let (val, op, valid) = handle_bound_col(&signed_ft, big, OP_LT);
        assert!(valid);
        assert_eq!(op, OP_LE);
        assert!(matches!(val, Datum::Int(i64::MAX)));

        let float_ft = FieldType::new(FieldTypeCode::Float);
        let (val, op, valid) =
            handle_bound_col(&float_ft, Datum::Real(f64::from(f32::MAX) * 2.0), OP_NE);
        assert!(valid);
        assert_eq!(op, OP_LE);
        assert!(matches!(val, Datum::Float32(v) if v == f64::from(f32::MAX)));
        let (val, op, valid) =
            handle_bound_col(&float_ft, Datum::Real(f64::from(-f32::MAX) * 2.0), OP_GE);
        assert!(valid);
        assert_eq!(op, OP_GE);
        assert!(matches!(val, Datum::Float32(v) if v == f64::from(-f32::MAX)));
        let (_, _, valid) =
            handle_bound_col(&float_ft, Datum::Real(f64::from(-f32::MAX) * 2.0), OP_LT);
        assert!(!valid);
    }

    /// The full-range constructors' shapes.
    #[test]
    fn full_range_constructors_match_go() {
        assert_eq!(full_int_range(false)[0].to_display_string(), "[-inf,+inf]");
        assert_eq!(full_int_range(true)[0].to_display_string(), "[0,+inf]");
        assert_eq!(full_range()[0].to_display_string(), "[NULL,+inf]");
        assert_eq!(full_not_null_range()[0].to_display_string(), "[-inf,+inf]");
        assert_eq!(null_range()[0].to_display_string(), "[NULL,NULL]");
        assert!(full_int_range(false)[0].is_full_range(false));
        assert!(full_int_range(true)[0].is_full_range(true));
        assert!(full_range()[0].is_full_range(false));

        let points = get_full_range();
        assert!(points[0].start && matches!(points[0].value, Datum::Null));
        assert!(matches!(points[1].value, Datum::MaxValue));
        let points = get_not_null_full_range();
        assert!(matches!(points[0].value, Datum::MinNotNull));
    }

    /// Go `cutPrefixForPoints`' worked example: `col > 'xx'` over a
    /// length-2 prefix becomes INCLUSIVE `[xx, +inf)`; longer values cut
    /// and turn inclusive; short values keep their exclusion.
    #[test]
    fn prefix_cutting_adjusts_exclusion_like_go() {
        let mut ft = FieldType::new(FieldTypeCode::Varchar);
        ft.set_flen(20);
        ft.set_charset_name("utf8mb4");
        ft.set_collation_name("utf8mb4_bin");
        let string_point = |text: &str, excl: bool, start_flag: bool| Point {
            value: Datum::String(tidb_datatype::StringDatum::new(
                text.as_bytes().to_vec(),
                Collation::Utf8Mb4Bin,
            )),
            excl,
            start: start_flag,
        };

        // `col > 'xx'`: the start point reaches the length and turns
        // inclusive.
        let mut points = vec![string_point("xx", true, true)];
        cut_prefix_for_points(&mut points, 2, &ft);
        assert!(!points[0].excl);

        // `col > 'xxx'`: the value cuts to 'xx' and turns inclusive.
        let mut points = vec![string_point("xxx", true, true)];
        cut_prefix_for_points(&mut points, 2, &ft);
        assert!(!points[0].excl);
        assert!(
            matches!(&points[0].value, Datum::String(s) if s.bytes() == b"xx"),
            "{:?}",
            points[0].value
        );

        // `col > 'x'`: below the length — untouched.
        let mut points = vec![string_point("x", true, true)];
        cut_prefix_for_points(&mut points, 2, &ft);
        assert!(points[0].excl);
        // An END point at the length keeps its exclusion (only starts
        // convert on the reach case).
        let mut points = vec![string_point("xx", true, false)];
        cut_prefix_for_points(&mut points, 2, &ft);
        assert!(points[0].excl);

        // Multi-byte characters cut by RUNES under utf8: '你好世界' at
        // length 2 cuts to '你好'.
        let mut points = vec![string_point("你好世界", false, true)];
        cut_prefix_for_points(&mut points, 2, &ft);
        assert!(matches!(&points[0].value, Datum::String(s) if s.bytes() == "你好".as_bytes()));

        // A binary charset cuts by BYTES.
        let mut bin_ft = FieldType::new(FieldTypeCode::Varchar);
        bin_ft.set_charset_name("binary");
        let mut points = vec![Point {
            value: Datum::Bytes("你好".as_bytes().to_vec()),
            excl: false,
            start: true,
        }];
        cut_prefix_for_points(&mut points, 2, &bin_ft);
        assert!(
            matches!(&points[0].value, Datum::Bytes(b) if b.len() == 2),
            "{:?}",
            points[0].value
        );
        // Non-string datums never cut.
        let mut points = vec![Point {
            value: Datum::Int(5),
            excl: true,
            start: true,
        }];
        cut_prefix_for_points(&mut points, 2, &ft);
        assert!(points[0].excl);
    }

    /// Go `merge`'s sweep: `(a < 2 OR a > 5)` unioned/intersected with
    /// `(a < 4)`, as point lists.
    #[test]
    fn point_merge_union_and_intersection() {
        // (-inf, 2) OR (5, +inf]
        let disjoint = vec![
            start(Datum::MinNotNull, false),
            end(Datum::Int(2), true),
            start(Datum::Int(5), true),
            end(Datum::MaxValue, false),
        ];
        // [-inf, 4)
        let below_four = vec![start(Datum::MinNotNull, false), end(Datum::Int(4), true)];
        let show = |points: &[Point]| -> Vec<String> {
            points.iter().map(Point::to_display_string).collect()
        };
        let met = intersection(&disjoint, &below_four, Collation::Binary).expect("compares");
        assert_eq!(show(&met), ["[-inf", "2)"]);
        let joined = union(&disjoint, &below_four, Collation::Binary).expect("compares");
        assert_eq!(show(&joined), ["[-inf", "4)", "(5", "+inf]"]);
    }

    fn show(points: &[Point]) -> String {
        points
            .iter()
            .map(Point::to_display_string)
            .collect::<Vec<_>>()
            .join(" ")
    }

    fn int_col_expr(unique_id: i64) -> Expression {
        Expression::Column(tidb_expr::column::Column::new(
            unique_id,
            FieldType::new(FieldTypeCode::LongLong),
        ))
    }

    fn int_const_expr(v: i64) -> Expression {
        Expression::Constant(tidb_expr::constant::Constant::new(
            Datum::Int(v),
            FieldType::new(FieldTypeCode::LongLong),
        ))
    }

    fn func_expr(name: &str, args: Vec<Expression>) -> Expression {
        tidb_expr::new_function_base(
            &tidb_exprctx::PlanCacheParams(&[tidb_datatype::Datum::Int(0), tidb_datatype::Datum::Int(0)]),
            name,
            FieldType::new(FieldTypeCode::LongLong),
            args,
        ).unwrap()
    }

    fn build_points(expr: &Expression) -> Points {
        let mut builder = Builder::default();
        let points = build_on_long(expr, &mut builder);
        assert!(builder.err.is_none(), "{:?}", builder.err);
        points
    }

    fn build_on_long(expr: &Expression, builder: &mut Builder) -> Points {
        builder.build(
            expr,
            &FieldType::new(FieldTypeCode::LongLong),
            super::super::checker::UNSPECIFIED_LENGTH,
            false,
        )
    }

    #[test]
    fn compiled_range_endpoints_use_current_parameters() {
        use tidb_expr::constant::{Constant, ParamMarker};
        struct Params(Vec<Datum>);
        impl tidb_exprctx::Columns for Params {
            fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
                None
            }
            fn param_value(&self, order: usize) -> Result<Datum, tidb_exprctx::EvalError> {
                self.0
                    .get(order)
                    .cloned()
                    .ok_or(tidb_exprctx::EvalError::Unsupported(
                        "unbound prepared parameter",
                    ))
            }
        }
        let parameter = |order, value| {
            let mut constant = Constant::new(value, FieldType::new(FieldTypeCode::LongLong));
            constant.param_marker = Some(ParamMarker { order });
            Expression::Constant(constant)
        };
        let bound = parameter(0, Datum::Int(1));
        let col = int_col_expr(1);
        let cases = [
            (bound.clone(), Datum::Int(0), ""),
            (bound.clone(), Datum::Int(2), "[<nil> +inf]"),
            (
                func_expr("eq", vec![col.clone(), bound.clone()]),
                Datum::Int(9),
                "[9 9]",
            ),
            (
                func_expr("lt", vec![bound.clone(), col.clone()]),
                Datum::Int(9),
                "(9 +inf]",
            ),
            (
                func_expr("in", vec![col.clone(), bound.clone(), int_const_expr(4)]),
                Datum::Int(9),
                "[4 4] [9 9]",
            ),
            (
                func_expr(
                    "not",
                    vec![func_expr("in", vec![col.clone(), bound.clone()])],
                ),
                Datum::Int(9),
                "(<nil> 9) (9 +inf]",
            ),
            (
                func_expr(
                    "not",
                    vec![func_expr("in", vec![col.clone(), bound.clone()])],
                ),
                Datum::Null,
                "",
            ),
            (
                func_expr("eq", vec![col.clone(), bound.clone()]),
                Datum::Null,
                "",
            ),
            (
                func_expr("nulleq", vec![col.clone(), bound.clone()]),
                Datum::Null,
                "[<nil> <nil>]",
            ),
        ];
        for (expression, value, expected) in cases {
            let ctx = Params(vec![value]);
            let evaluate =
                |expression: &Expression| expression.eval(&ctx, tidb_chunk::row::Row::empty());
            let mut builder = Builder::new(&evaluate);
            assert_eq!(show(&build_on_long(&expression, &mut builder)), expected);
            assert!(builder.err.is_none(), "{:?}", builder.err);
        }
        let mut deferred = Constant::new(Datum::Int(1), FieldType::new(FieldTypeCode::LongLong));
        deferred.deferred_expr = Some(Box::new(bound.clone()));
        let expression = func_expr("eq", vec![col, Expression::Constant(deferred)]);
        for value in [9, 2] {
            let ctx = Params(vec![Datum::Int(value)]);
            let evaluate =
                |expression: &Expression| expression.eval(&ctx, tidb_chunk::row::Row::empty());
            let mut builder = Builder::new(&evaluate);
            assert_eq!(
                show(&build_on_long(&expression, &mut builder)),
                format!("[{value} {value}]")
            );
            assert!(builder.err.is_none());
        }
        // An unbound value must fail, not silently use the saved 1.
        let mut builder = Builder::default();
        let _ = build_on_long(&bound, &mut builder);
        assert!(matches!(builder.err, Some(PointBuilderError::Eval(_))));
        let mut builder = Builder::default();
        let _ = build_on_long(&func_expr("in", vec![int_col_expr(1), bound]), &mut builder);
        assert!(matches!(
            builder.err,
            Some(PointBuilderError::Unsupported(_))
        ));
    }

    /// `buildFromBinOp`'s six operators plus the mirrored-operand flip.
    #[test]
    fn bin_op_points_match_go() {
        let a = int_col_expr(1);
        let c3 = || int_const_expr(3);
        let case = |name: &str, args: Vec<Expression>| show(&build_points(&func_expr(name, args)));
        assert_eq!(case("eq", vec![a.clone(), c3()]), "[3 3]");
        assert_eq!(case("gt", vec![a.clone(), c3()]), "(3 +inf]");
        assert_eq!(case("ge", vec![a.clone(), c3()]), "[3 +inf]");
        assert_eq!(case("lt", vec![a.clone(), c3()]), "[-inf 3)");
        assert_eq!(case("le", vec![a.clone(), c3()]), "[-inf 3]");
        assert_eq!(case("ne", vec![a.clone(), c3()]), "[-inf 3) (3 +inf]");
        // `3 < a` flips to `a > 3`.
        assert_eq!(case("lt", vec![c3(), a.clone()]), "(3 +inf]");
        // NULL against a non-nulleq comparison is the empty set; NULLEQ
        // NULL is the null point.
        let null = Expression::Constant(tidb_expr::constant::Constant::new(
            Datum::Null,
            FieldType::new(FieldTypeCode::LongLong),
        ));
        assert_eq!(case("eq", vec![a.clone(), null.clone()]), "");
        assert_eq!(case("nulleq", vec![a.clone(), null]), "[<nil> <nil>]");
    }

    /// Go's `buildFromBinOp` evaluates a strict constant expression operand,
    /// not only a bare `*expression.Constant`. This matters for the unsigned
    /// domain fixup: `a > CAST(-1 AS DECIMAL)` is rewritten to `a >= 0`, while
    /// the mirrored less-than predicate has no valid range.
    #[test]
    fn bin_op_points_evaluate_wrapped_strict_constants() {
        let mut unsigned_decimal = FieldType::new(FieldTypeCode::NewDecimal);
        unsigned_decimal.add_flags(tidb_datatype::FieldTypeFlags::UNSIGNED);
        let column =
            Expression::Column(tidb_expr::column::Column::new(1, unsigned_decimal.clone()));
        let mut decimal_result = FieldType::new(FieldTypeCode::NewDecimal);
        decimal_result.set_flen(1);
        decimal_result.set_decimal(0);
        let wrapped_negative = tidb_expr::wrap_cast::build_cast_function(
            &tidb_expr::wrap_cast::UnfoldedBuildContext,
            func_expr("unaryminus", vec![int_const_expr(1)]),
            decimal_result,
        )
        .unwrap();
        let compare = |name: &str| {
            let expression = func_expr(name, vec![column.clone(), wrapped_negative.clone()]);
            let mut builder = Builder::default();
            builder.build(
                &expression,
                &unsigned_decimal,
                super::super::checker::UNSPECIFIED_LENGTH,
                false,
            )
        };

        let greater = compare("gt");
        assert_eq!(
            greater.len(),
            2,
            "a > -1 should clamp to [0,+inf]: {greater:?}"
        );
        assert!(matches!(greater[0].value, Datum::Decimal(_)));
        assert!(matches!(greater[1].value, Datum::MaxValue));
        assert!(compare("lt").is_empty(), "a < -1 has no unsigned range");
    }

    /// AND intersects, OR unions — `a > 1 AND a < 5`, `a < 2 OR a > 5`.
    #[test]
    fn logic_ops_compose_points() {
        let a = int_col_expr(1);
        let and = func_expr(
            "and",
            vec![
                func_expr("gt", vec![a.clone(), int_const_expr(1)]),
                func_expr("lt", vec![a.clone(), int_const_expr(5)]),
            ],
        );
        assert_eq!(show(&build_points(&and)), "(1 5)");
        let or = func_expr(
            "or",
            vec![
                func_expr("lt", vec![a.clone(), int_const_expr(2)]),
                func_expr("gt", vec![a.clone(), int_const_expr(5)]),
            ],
        );
        assert_eq!(show(&build_points(&or)), "[-inf 2) (5 +inf]");
    }

    /// `buildFromIn` sorts and dedups; `NOT IN` inverts with the null-start
    /// head interval and the +inf tail.
    #[test]
    fn in_and_not_in_points_match_go() {
        let a = int_col_expr(1);
        let in_expr = func_expr(
            "in",
            vec![
                a.clone(),
                int_const_expr(3),
                int_const_expr(1),
                int_const_expr(3),
            ],
        );
        assert_eq!(show(&build_points(&in_expr)), "[1 1] [3 3]");
        let not_in = func_expr("not", vec![in_expr]);
        assert_eq!(show(&build_points(&not_in)), "(<nil> 1) (1 3) (3 +inf]");
    }

    /// Go `convertPointInPlace`'s tolerance ladder: an integer overflow
    /// trims the point to the type's boundary and moves its exclusion
    /// (`a < 300` on TINYINT is `a <= 127`); an ENUM ordinal past the members
    /// is the biggest member; any other error surfaces.
    #[test]
    fn convert_point_tolerates_go_s_conversion_errors() {
        let evaluator = evaluate_static;
        let mut skip = None;
        let mut point = end(Datum::Int(300), true);
        convert_point_in_place(&mut point, &FieldType::new(FieldTypeCode::Tiny), &evaluator, &mut skip)
            .expect("an overflow is tolerated");
        assert_eq!(point.value, Datum::Int(127));
        assert!(!point.excl);
        assert!(skip.is_some(), "a tolerated error skips the plan cache");

        let mut enum_ft = FieldType::new(FieldTypeCode::Enum);
        enum_ft.set_elems(vec!["a".into(), "b".into()]);
        let mut point = end(Datum::Int(5), false);
        convert_point_in_place(&mut point, &enum_ft, &evaluator, &mut skip)
            .expect("an enum truncation is tolerated");
        let Datum::Enum(upper, _) = &point.value else {
            panic!("an enum point: {:?}", point.value);
        };
        assert_eq!(upper.name(), "b");

        let mut point = end(Datum::new_string_datum("1x"), false);
        assert!(
            convert_point_in_place(&mut point, &FieldType::new(FieldTypeCode::LongLong), &evaluator, &mut skip)
                .is_err(),
            "a truncation under strict flags surfaces"
        );
    }

    /// The YEAR refinement: `y < 2156` clamps to `y <= 2155` (Go's
    /// worked example), and `y != invalid` answers the not-null full range.
    #[test]
    fn year_constants_refine_with_their_operator() {
        let year_col = Expression::Column(tidb_expr::column::Column::new(
            1,
            FieldType::new(FieldTypeCode::Year),
        ));
        let lt = func_expr("lt", vec![year_col.clone(), int_const_expr(2156)]);
        assert_eq!(show(&build_points(&lt)), "[-inf 2155]");
        // `y > 2156` clamps the CONSTANT to 2155 but keeps GT (the value
        // moved down, not up): Go answers `(2155, +inf]`, empty only at
        // execution over the YEAR domain.
        let gt = func_expr("gt", vec![year_col.clone(), int_const_expr(2156)]);
        assert_eq!(show(&build_points(&gt)), "(2155 +inf]");
    }

    /// `LIKE 'abc%'` on a _bin column: the sort-key range `[abc, abd)`
    /// (Go's increment-last-byte end key).
    #[test]
    fn like_prefix_builds_the_increment_range() {
        let mut str_ft = FieldType::new(FieldTypeCode::Varchar);
        str_ft.set_flen(20);
        str_ft.set_charset_name("utf8mb4");
        str_ft.set_collation_name("utf8mb4_bin");
        let col = Expression::Column(tidb_expr::column::Column::new(1, str_ft.clone()));
        let pattern = Expression::Constant(tidb_expr::constant::Constant::new(
            Datum::String(tidb_datatype::StringDatum::new(
                b"abc%".to_vec(),
                Collation::Utf8Mb4Bin,
            )),
            str_ft.clone(),
        ));
        let escape = int_const_expr(i64::from(b'\\'));
        let mut like = tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "like",
            FieldType::new(FieldTypeCode::LongLong),
            vec![col, pattern, escape],
        ).unwrap().into_scalar_function().unwrap();
        like.collation
            .set_charset_and_collation("utf8mb4", "utf8mb4_bin");
        let mut builder = Builder::default();
        let points = builder.build(
            &Expression::ScalarFunction(like.into()),
            &str_ft,
            super::super::checker::UNSPECIFIED_LENGTH,
            true,
        );
        assert!(builder.err.is_none(), "{:?}", builder.err);
        assert_eq!(points.len(), 2, "{}", show(&points));
        assert!(points[0].start && !points[0].excl);
        assert!(
            matches!(&points[0].value, Datum::Bytes(b) if b.as_slice() == b"abc"),
            "{:?}",
            points[0].value
        );
        assert!(!points[1].start && points[1].excl);
        assert!(
            matches!(&points[1].value, Datum::Bytes(b) if b.as_slice() == b"abd"),
            "{:?}",
            points[1].value
        );

        // The SAME compiled LIKE uses this execution's pattern AND escape.
        let like = like_for_parameters(&str_ft);
        let evaluate = |expression: &Expression| match expression {
            Expression::Constant(constant) => {
                match constant.param_marker.map(|marker| marker.order) {
                    Some(0) => Ok(Datum::new_collation_string_datum(
                        b"new!_%".to_vec(),
                        Collation::Utf8Mb4Bin,
                    )),
                    Some(1) => Ok(Datum::Int(i64::from(b'!'))),
                    _ => constant.eval(),
                }
            }
            _ => evaluate_static(expression),
        };
        let mut builder = Builder::new(&evaluate);
        let points = builder.build(
            &like,
            &str_ft,
            super::super::checker::UNSPECIFIED_LENGTH,
            true,
        );
        assert!(builder.err.is_none(), "{:?}", builder.err);
        assert!(matches!(&points[0].value, Datum::Bytes(b) if b == b"new_"));
        assert!(matches!(&points[1].value, Datum::Bytes(b) if b == b"new`"));
        // Keep the compiler-owned snapshots unchanged between executions.
        let Expression::ScalarFunction(function) = like else {
            unreachable!()
        };
        let Expression::Constant(pattern) = &function.args[1] else {
            unreachable!()
        };
        assert_eq!(pattern.value.sql_string().unwrap(), "old%");
    }

    fn like_for_parameters(str_ft: &FieldType) -> Expression {
        let mut pattern = tidb_expr::constant::Constant::new(
            Datum::new_collation_string_datum(b"old%".to_vec(), Collation::Utf8Mb4Bin),
            str_ft.clone(),
        );
        pattern.param_marker = Some(tidb_expr::constant::ParamMarker { order: 0 });
        let mut escape = tidb_expr::constant::Constant::new(
            Datum::Int(i64::from(b'\\')),
            FieldType::new(FieldTypeCode::LongLong),
        );
        escape.param_marker = Some(tidb_expr::constant::ParamMarker { order: 1 });
        let mut function = tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "like",
            FieldType::new(FieldTypeCode::LongLong),
            vec![
                Expression::Column(tidb_expr::column::Column::new(1, str_ft.clone())),
                Expression::Constant(pattern),
                Expression::Constant(escape),
            ],
        ).unwrap().into_scalar_function().unwrap();
        function
            .collation
            .set_charset_and_collation("utf8mb4", "utf8mb4_bin");
        Expression::ScalarFunction(function.into())
    }

    /// Constants and bare columns: truthy/falsy/NULL constants, and the
    /// is-true shape of a bare column.
    #[test]
    fn constants_and_columns_build_like_go() {
        assert_eq!(show(&build_points(&int_const_expr(1))), "[<nil> +inf]");
        assert_eq!(show(&build_points(&int_const_expr(0))), "");
        assert_eq!(show(&build_points(&int_col_expr(1))), "[-inf 0) (0 +inf]");
        let is_null = func_expr("isnull", vec![int_col_expr(1)]);
        assert_eq!(show(&build_points(&is_null)), "[<nil> <nil>]");
    }
}
