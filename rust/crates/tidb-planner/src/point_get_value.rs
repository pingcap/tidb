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

//! Go `getPointGetValue` and `checkCanConvertInPointGet`
//! (`pkg/planner/core/point_get_plan.go`): the constant a point plan looks a
//! key up by, moved into the key column's domain.
//!
//! A point plan replaces the comparison with a KEY LOOKUP, so the constant
//! written in the `WHERE` has to be moved into the COLUMN's domain first --
//! `pk = 1.0` looks up handle `1`, not "no handle at all". Go's rule is one
//! for every column type and every point plan (`PointGet`,
//! `Batch_Point_Get`, handle or unique index):
//!
//!  1. convert the constant to the column's field type, and
//!  2. require the converted value to compare EQUAL to the original.
//!
//! When either step fails the point plan is ABANDONED and the statement falls
//! back to an ordinary scan, whose comparison then decides the rows. A cached
//! fast plan applies the same rule to each execution's parameter
//! (`convertConstant2Datum`), and a parameter that fails it rebuilds no plan.

use std::borrow::Cow;

use tidb_datatype::{Datum, FieldType, FieldTypeCode};
use tidb_exprctx::Columns;

/// Go `checkCanConvertInPointGet`: pairings whose conversion is meaningful
/// for storage but wrong for key equality, so no point plan may be built.
#[must_use]
pub fn check_can_convert_in_point_get(column: &FieldType, value: &Datum) -> bool {
    if column.eval_type() == tidb_datatype::EvalType::String
        && matches!(
            value,
            Datum::Int(_) | Datum::UInt(_) | Datum::Float32(_) | Datum::Real(_) | Datum::Decimal(_)
        )
    {
        // Column type is String and constant type is numeric.
        return false;
    }
    if column.code() == FieldTypeCode::Bit && matches!(value, Datum::String(_)) {
        // Column type is Bit and constant type is string.
        return false;
    }
    true
}

/// Go `getPointGetValue`'s rule detached from any statement: the constant in
/// the column's domain, or `None` when this statement may not use a point
/// plan at all.
///
/// Conversion runs under strict flags with no warning sink, so a truncated
/// string keeps its best-effort value silently. The fast-plan builders use
/// [`name_value_pair_value`] and [`get_point_get_value`], which apply
/// the statement's type context as Go does; this one serves callers that
/// reuse the rule outside planning (join probe keys).
#[must_use]
pub fn point_get_value(column: &FieldType, value: &Datum) -> Option<Datum> {
    if value.is_null() {
        return None;
    }
    if !check_can_convert_in_point_get(column, value) {
        return None;
    }
    let value = &*in_column_collation(column, value);
    let converted = value
        .convert_to_in_context(
            column,
            &tidb_datatype::ConversionContext::strict(),
            tidb_datatype::SessionTimeZone::utc_ref(),
        )
        // The best-effort value even beside an error: the equality check
        // below decides.
        .ok()?
        .value;
    // "The converted result must be same as original datum." A comparison in
    // the ORIGINAL datum's domain, exactly as Go's `dVal.Compare(&d)`: this
    // is what separates `1.0` (equal to `1`, so a point get on handle 1) from
    // `1.5` (not equal to `2`, so no point plan).
    match converted.compare(value, column.collation()) {
        Ok(std::cmp::Ordering::Equal) => Some(converted),
        _ => None,
    }
}

/// "As in buildFromBinOp in util/ranger ... we should set the collation of
/// the string datum to collation of the column": a string or binary-literal
/// constant against a string column is read as a string of the column's
/// collation, so bytes that are not valid in the column's charset (`0xC4E3`
/// against a `gbk` column, read as text) abandon the point plan.
fn in_column_collation<'a>(column: &FieldType, value: &'a Datum) -> Cow<'a, Datum> {
    match value {
        Datum::BinaryLiteral(literal) if column.eval_type() == tidb_datatype::EvalType::String => {
            Cow::Owned(Datum::String(tidb_datatype::StringDatum::new(
                literal.as_bytes().to_vec(),
                column.collation(),
            )))
        }
        Datum::String(text) if column.eval_type() == tidb_datatype::EvalType::String => {
            Cow::Owned(Datum::String(tidb_datatype::StringDatum::new(
                text.bytes().to_vec(),
                column.collation(),
            )))
        }
        other => Cow::Borrowed(other),
    }
}

/// What Go `getNameValuePairs` (`pkg/planner/core/point_get_plan.go`) makes
/// of one `column = constant` pair whose column it found.
#[derive(Clone, Debug, PartialEq)]
pub enum NameValuePairValue {
    /// The constant moved into the column's domain: the pair's key value.
    Key(Datum),
    /// `d.ConvertTo` reported `ErrOverflow`: no stored value can equal the
    /// constant, so Go returns the pair with `isTableDual`.
    TableDual,
    /// `return nil, false`: no point plan for this statement.
    Decline,
}

/// Go `getNameValuePairs`'s conversion of one pair's constant, under the
/// statement's own type context (`evalCtx.TypeCtx()`).
///
/// It differs from [`get_point_get_value`] exactly where Go's two
/// functions differ: a `CHAR`/`BINARY` column of the binary collation keeps
/// the constant unconverted, `ErrOverflow` is
/// [`NameValuePairValue::TableDual`], and `ErrTruncatedWrongVal` -- what the
/// statement's flags return when truncation is not a warning (a strict
/// `UPDATE`/`DELETE`) -- keeps the best-effort value, while every other
/// conversion error declines.
///
/// Both of Go's calls report through the statement: `ConvertTo` and the
/// round-trip `Compare` each read a string constant as a number, so
/// `id = 'abc'` against an integer key warns `Truncated incorrect DOUBLE
/// value: 'abc'` twice in a `SELECT` (captured), whether or not the point
/// plan is finally used. Where truncation is an error the `Compare` fails
/// and the pair declines, leaving the statement to the ordinary planner.
pub fn name_value_pair_value(
    ctx: &dyn Columns,
    column: &FieldType,
    value: &Datum,
) -> NameValuePairValue {
    if value.is_null() {
        return NameValuePairValue::Decline;
    }
    let value = in_column_collation(column, value);
    if !check_can_convert_in_point_get(column, &value) {
        return NameValuePairValue::Decline;
    }
    // "This type we needn't to pad `\0` in here": Go keeps the constant as
    // written and converts nothing, so nothing can be reported. The detached
    // rule answers the same key without a diagnostic.
    if column.code() == FieldTypeCode::String
        && column.collation() == tidb_charset::Collation::Binary
    {
        return match point_get_value(column, &value) {
            Some(key) => NameValuePairValue::Key(key),
            None => NameValuePairValue::Decline,
        };
    }
    let warnings = tidb_expr::constant::ConversionWarnings(ctx);
    let zone = ctx.time_zone();
    let context = tidb_datatype::ConversionContext::new(
        ctx.type_flags(),
        tidb_datatype::ConversionLocation::from_time_zone(&zone),
        &warnings,
    );
    let Ok(converted) = value.convert_to_in_context(column, &context, &zone) else {
        return NameValuePairValue::Decline;
    };
    if let Some(error) = &converted.error {
        if tidb_datatype::types_errors::ERR_OVERFLOW.equal(Some(error)) {
            return NameValuePairValue::TableDual;
        }
        // "Some scenarios cast to int with error, but we may use this value
        // in point get."
        if !tidb_parser_types::parser_types_errors::ERR_TRUNCATED_WRONG_VALUE.equal(Some(error)) {
            return NameValuePairValue::Decline;
        }
    }
    if compares_equal(ctx, &converted.value, &value, column, &context, &zone) {
        NameValuePairValue::Key(converted.value)
    } else {
        NameValuePairValue::Decline
    }
}

/// Go `getPointGetValue` under the statement's type context
/// (`stmtCtx.TypeCtx()`): the conversion `newBatchPointGetPlan` applies to
/// every `IN` list element. Any conversion error declines, and so does a
/// value that does not survive the round trip; diagnostics are reported as
/// in [`name_value_pair_value`].
pub fn get_point_get_value(
    ctx: &dyn Columns,
    column: &FieldType,
    value: &Datum,
) -> Option<Datum> {
    convert_constant_to_datum(ctx, column, value).ok()
}

/// Why a constant is no key of a point plan.
#[derive(Clone, Debug)]
pub enum ConvertConstantError {
    /// The conversion to the column's type failed under the statement's flags.
    Conversion(tidb_terror::TerrorError),
    /// The converted value is not the constant any more.
    Changed,
}

/// [`get_point_get_value`] with the reason of a refusal, which a cached
/// plan's rebuild reports (Go `convertConstant2Datum`).
pub fn convert_constant_to_datum(
    ctx: &dyn Columns,
    column: &FieldType,
    value: &Datum,
) -> Result<Datum, ConvertConstantError> {
    // Go's `ConvertTo` keeps a NULL, and two NULLs compare equal.
    if value.is_null() {
        return Ok(Datum::Null);
    }
    if !check_can_convert_in_point_get(column, value) {
        return Err(ConvertConstantError::Changed);
    }
    let value = in_column_collation(column, value);
    let warnings = tidb_expr::constant::ConversionWarnings(ctx);
    let zone = ctx.time_zone();
    let context = tidb_datatype::ConversionContext::new(
        ctx.type_flags(),
        tidb_datatype::ConversionLocation::from_time_zone(&zone),
        &warnings,
    );
    let converted = value
        .convert_to_in_context(column, &context, &zone)
        .map_err(|_| ConvertConstantError::Changed)?;
    if let Some(error) = converted.error {
        return Err(ConvertConstantError::Conversion(error));
    }
    if compares_equal(ctx, &converted.value, &value, column, &context, &zone) {
        Ok(converted.value)
    } else {
        Err(ConvertConstantError::Changed)
    }
}

/// [`convert_constant_to_datum`] for a lookup that has no statement yet:
/// `None` when the answer depends on one, because the conversion reports
/// something a statement ignores, warns about or fails with, or because it
/// reads the session time zone.
pub fn convert_constant_without_statement(
    column: &FieldType,
    value: &Datum,
) -> Option<Result<Datum, ConvertConstantError>> {
    if value.is_null() {
        return Some(Ok(Datum::Null));
    }
    if !check_can_convert_in_point_get(column, value) {
        return Some(Err(ConvertConstantError::Changed));
    }
    if column.code() == FieldTypeCode::Timestamp {
        return None;
    }
    let value = &*in_column_collation(column, value);
    let converted = value
        .convert_to_in_context(
            column,
            &tidb_datatype::ConversionContext::strict(),
            tidb_datatype::SessionTimeZone::utc_ref(),
        )
        .ok()
        .filter(|converted| converted.error.is_none())?
        .value;
    Some(match converted.compare(value, column.collation()) {
        Ok(std::cmp::Ordering::Equal) => Ok(converted),
        _ => Err(ConvertConstantError::Changed),
    })
}

/// Go's `dVal.Compare(tc, &d, collate.GetCollator(col.GetCollate()))` and its
/// `err != nil || cmp != 0` refusal.
///
/// `compare_with_context` hands the comparison's own truncation -- the string
/// operand read as a number -- back for the caller's policy, which in Go is
/// the `HandleTruncate` inside `StrToFloat`: a warning, nothing, or the error
/// that refuses the pair. Any other comparison error, a time or duration text
/// that does not parse among them, refuses it directly.
fn compares_equal(
    ctx: &dyn Columns,
    converted: &Datum,
    original: &Datum,
    column: &FieldType,
    context: &tidb_datatype::ConversionContext<'_>,
    zone: &tidb_datatype::SessionTimeZone,
) -> bool {
    let (ordering, error) =
        converted.compare_with_context(original, column.collation(), context, zone);
    match error {
        None => {}
        Some(tidb_datatype::DatumValueError::Comparison(message))
            if message.starts_with("Truncated incorrect DOUBLE value")
                || message.starts_with("Truncated incorrect DECIMAL value") =>
        {
            if tidb_expr::expression_errors::handle_truncate(ctx, &message).is_err() {
                return false;
            }
        }
        Some(_) => return false,
    }
    ordering == std::cmp::Ordering::Equal
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_datatype::{Decimal, FieldTypeCode};

    fn int_column() -> FieldType {
        FieldType::new(FieldTypeCode::LongLong)
    }

    fn decimal(text: &str) -> Datum {
        Datum::Decimal(Decimal::from_literal(text))
    }

    #[test]
    fn a_decimal_constant_with_a_zero_fraction_names_the_integer_handle() {
        assert_eq!(
            point_get_value(&int_column(), &decimal("1.0")),
            Some(Datum::Int(1))
        );
        assert_eq!(
            point_get_value(&int_column(), &decimal("1.00")),
            Some(Datum::Int(1))
        );
    }

    #[test]
    fn a_non_representable_constant_abandons_the_point_plan() {
        // NOT "handle 2" and NOT "no rows": `None` means "use a scan", whose
        // own comparison returns the empty result Go returns.
        assert_eq!(point_get_value(&int_column(), &decimal("1.5")), None);
        assert_eq!(point_get_value(&int_column(), &decimal("0.5")), None);
        assert_eq!(point_get_value(&int_column(), &Datum::Real(1.5)), None);
    }

    #[test]
    fn float_and_string_constants_name_the_integer_handle() {
        assert_eq!(
            point_get_value(&int_column(), &Datum::Real(1.0)),
            Some(Datum::Int(1))
        );
        assert_eq!(
            point_get_value(&int_column(), &Datum::new_string_datum("1")),
            Some(Datum::Int(1))
        );
        assert_eq!(
            point_get_value(&int_column(), &Datum::new_string_datum("1.5")),
            None
        );
    }

    #[test]
    fn an_integer_constant_passes_through_unchanged() {
        assert_eq!(
            point_get_value(&int_column(), &Datum::Int(7)),
            Some(Datum::Int(7))
        );
    }

    #[test]
    fn a_negative_constant_never_names_an_unsigned_handle() {
        let mut unsigned = FieldType::new(FieldTypeCode::LongLong);
        unsigned.add_flags(tidb_datatype::FieldTypeFlags::UNSIGNED);
        // Saturation to 0 is not equal to -1, so the point plan is abandoned
        // and the scan decides -- Go's same `cmp != 0` rejection.
        assert_eq!(point_get_value(&unsigned, &Datum::Int(-1)), None);
        assert_eq!(point_get_value(&unsigned, &decimal("-1.5")), None);
    }

    #[test]
    fn a_numeric_constant_never_keys_a_string_column() {
        let column = FieldType::new(FieldTypeCode::Varchar);
        assert_eq!(point_get_value(&column, &Datum::Int(1)), None);
        assert_eq!(point_get_value(&column, &decimal("1.0")), None);
    }

    #[test]
    fn a_null_constant_is_never_a_point_key() {
        assert_eq!(point_get_value(&int_column(), &Datum::Null), None);
    }
}
