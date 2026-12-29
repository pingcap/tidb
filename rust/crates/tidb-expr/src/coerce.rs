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

//! Shared scalar coercion helpers.
//!
//! Representation remains owned exclusively by `tidb-datatype`; this module
//! owns only evaluator operations over that representation.

use std::borrow::Cow;
use std::cmp::Ordering;

use tidb_datatype::{BinaryLiteralIntOutcome, Datum};

use tidb_exprctx::context::EvalError;

/// The integral portion of a datum, retaining signedness.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Integer {
    Signed(i64),
    Unsigned(u64),
}

pub(crate) fn integer_of(value: &Datum) -> Result<Option<Integer>, EvalError> {
    Ok(match value {
        Datum::Int(value) => Some(Integer::Signed(*value)),
        Datum::UInt(value) => Some(Integer::Unsigned(*value)),
        Datum::BinaryLiteral(value) | Datum::Bit(value) => {
            Some(Integer::Unsigned(binary_literal_value(value)))
        }
        Datum::Enum(value, _) => Some(Integer::Unsigned(value.value())),
        Datum::Set(value, _) => Some(Integer::Unsigned(value.value())),
        Datum::String(_)
        | Datum::Bytes(_)
        | Datum::Decimal(_)
        | Datum::Real(_)
        | Datum::Float32(_)
        | Datum::Duration(_)
        | Datum::Time(_)
        | Datum::Json(_)
        | Datum::Raw(_)
        | Datum::VectorFloat32(_)
        | Datum::Null => None,
        Datum::MinNotNull | Datum::MaxValue => {
            return Err(EvalError::Unsupported("range sentinel integer coercion"));
        }
    })
}

pub(crate) fn integer_cmp(lhs: Integer, rhs: Integer) -> Ordering {
    match (lhs, rhs) {
        (Integer::Signed(a), Integer::Signed(b)) => a.cmp(&b),
        (Integer::Unsigned(a), Integer::Unsigned(b)) => a.cmp(&b),
        (Integer::Signed(a), Integer::Unsigned(_)) if a < 0 => Ordering::Less,
        (Integer::Signed(a), Integer::Unsigned(b)) => (a as u64).cmp(&b),
        (Integer::Unsigned(_), Integer::Signed(b)) if b < 0 => Ordering::Greater,
        (Integer::Unsigned(a), Integer::Signed(b)) => a.cmp(&(b as u64)),
    }
}

/// A value's truth in SQL boolean context: source `Datum.ToBool`, which is the
/// single conversion `expression.EvalBool` applies to every `WHERE`/`ON`/`IF`
/// condition.
///
/// `NULL` is the only unknown ([`None`]); every other kind converts, including
/// the ones a type-native reading would call "not a number":
///
/// * a string or byte string takes MySQL's numeric prefix, so `'1abc'` and
///   `'.5'` are true while `'abc'`, `''` and `'0.0'` are false -- a reading
///   that returned "unknown" here dropped every row a `WHERE varchar_col`
///   should have returned;
/// * a JSON value compares against JSON `0` (Go `BinaryJSON.IsZero`), so JSON
///   `false`, `[]` and `null` are all *true*;
/// * a float32 vector is true unless it is the zero vector.
///
/// A string's truncation is dropped here. A row's condition goes through
/// [`truthy_in`], which warns or fails as the statement context decides.
pub fn truthy_of(value: &Datum) -> Result<Option<bool>, EvalError> {
    if matches!(value, Datum::Null) {
        return Ok(None);
    }
    match value.to_bool() {
        Ok(converted) => Ok(Some(converted.value != 0)),
        // `Datum::Raw` and the range sentinels have no Go `Datum` kind, so
        // Go's own `default` arm errors on them too rather than guessing a
        // truth value that would silently keep or drop a row.
        Err(_) => Err(EvalError::Unsupported("truth coercion of a non-SQL datum")),
    }
}

/// Go `toBool` (`expression.go:503`): the truth `VecEvalBool` gives a value
/// by the condition's TYPE. Only its hybrid arm differs from [`truthy_of`]: a
/// string-typed ENUM or SET is true when its NAME is non-empty, and an empty
/// name is true when '' is one of the column's members (the empty-string
/// error value of such a column), whatever its ordinal.
///
/// # Errors
///
/// As [`truthy_in`].
pub fn vec_truthy_of(
    value: &Datum,
    field_type: Option<&tidb_datatype::FieldType>,
    ctx: &dyn crate::Columns,
) -> Result<Option<bool>, EvalError> {
    let hybrid = field_type.filter(|ft| {
        matches!(
            ft.code(),
            tidb_datatype::FieldTypeCode::Enum | tidb_datatype::FieldTypeCode::Set
        ) && ft.eval_type() == tidb_datatype::EvalType::String
    });
    if let Some(field_type) = hybrid {
        // Go `toBool`'s hybrid arm reads the column's string (`GetString`):
        // a row datum carries the enum/set itself, a column cell its name.
        let name = match value {
            Datum::Enum(value, _) => Some(value.name_bytes()),
            Datum::Set(value, _) => Some(value.name_bytes()),
            Datum::String(value) => Some(value.bytes()),
            Datum::Bytes(value) => Some(value.as_slice()),
            _ => None,
        };
        if let Some(name) = name {
            return Ok(Some(
                !name.is_empty()
                    || field_type
                        .elems_snapshot()
                        .iter()
                        .any(|elem| elem.as_bytes().is_empty()),
            ));
        }
    }
    truthy_in(value, ctx)
}

/// Go `Datum.ToBool(typeCtx)` under the statement context, which
/// `expression.EvalBool` applies to a condition: a string's numeric prefix
/// decides it, and its truncation is the context's to warn about or refuse.
pub fn truthy_in(value: &Datum, ctx: &dyn crate::Columns) -> Result<Option<bool>, EvalError> {
    let bytes = match value {
        Datum::String(value) => Some(value.bytes()),
        Datum::Bytes(value) => Some(value.as_slice()),
        _ => None,
    };
    if let Some(bytes) = bytes {
        // `StrToFloat(ctx, s, false)`: not a function cast, so even the
        // empty string is a truncated DOUBLE.
        if tidb_datatype::str_to_float(bytes, false).event.is_some() {
            crate::expression_errors::handle_truncate(ctx, &tidb_datatype::types_errors::truncated_wrong_value_text("DOUBLE", tidb_datatype::float_warning_input(bytes)))?;
        }
    }
    truthy_of(value)
}

/// Coerces a scalar to text, preserving NULL. Go strings are byte strings:
/// an invalid UTF-8 value reaches the parsing builtins unchanged and simply
/// fails to parse, so invalid bytes become U+FFFD here (which no parser
/// accepts) instead of aborting the statement.
pub(crate) fn coerce_str(value: &Datum) -> Result<Option<String>, EvalError> {
    match value {
        Datum::String(value) => Ok(Some(
            String::from_utf8_lossy(value.bytes()).into_owned(),
        )),
        Datum::Bytes(value) => Ok(Some(String::from_utf8_lossy(value).into_owned())),
        Datum::Int(value) => Ok(Some(value.to_string())),
        Datum::UInt(value) => Ok(Some(value.to_string())),
        Datum::Decimal(value) => Ok(Some(value.to_string())),
        Datum::Real(value) => Ok(Some(value.to_string())),
        Datum::Float32(value) => Ok(Some((*value as f32).to_string())),
        Datum::BinaryLiteral(value) | Datum::Bit(value) => Ok(Some(
            String::from_utf8_lossy(value.as_bytes()).into_owned(),
        )),
        Datum::Duration(value) => Ok(Some(value.to_string())),
        Datum::Enum(value, _) => value
            .name()
            .as_utf8()
            .map(|text| Some(text.to_owned()))
            .map_err(|_| EvalError::Unsupported("invalid UTF-8 ENUM name")),
        Datum::Set(value, _) => value
            .name()
            .as_utf8()
            .map(|text| Some(text.to_owned()))
            .map_err(|_| EvalError::Unsupported("invalid UTF-8 SET name")),
        Datum::Time(value) => Ok(Some(value.to_string())),
        Datum::Json(value) => Ok(Some(value.to_string())),
        Datum::Raw(value) => std::str::from_utf8(value)
            .map(|text| Some(text.to_owned()))
            .map_err(|_| EvalError::Unsupported("invalid UTF-8 raw datum")),
        Datum::VectorFloat32(value) => Ok(Some(value.to_string())),
        Datum::Null => Ok(None),
        Datum::MinNotNull | Datum::MaxValue => {
            Err(EvalError::Unsupported("range sentinel string coercion"))
        }
    }
}

/// Coerces a scalar through Go TiDB's `EvalString` byte boundary.
///
/// `CONCAT` and `CONCAT_WS` operate on Go strings, which are byte sequences
/// rather than UTF-8 values.  Their source signatures therefore preserve an
/// invalid UTF-8 suffix from a binary argument instead of raising the checked
/// decoding error used by character-semantic functions.  Keep this helper
/// separate from [`coerce_str`] so callers that actually need Unicode text do
/// not silently acquire replacement or lossy-decoding behavior.
pub(crate) fn coerce_str_bytes(value: &Datum) -> Result<Option<Vec<u8>>, EvalError> {
    Ok(match value {
        Datum::String(value) => Some(value.bytes().to_vec()),
        Datum::Bytes(value) => Some(value.clone()),
        Datum::Int(value) => Some(value.to_string().into_bytes()),
        Datum::UInt(value) => Some(value.to_string().into_bytes()),
        Datum::Decimal(value) => Some(value.to_string().into_bytes()),
        Datum::Real(value) => Some(value.to_string().into_bytes()),
        Datum::Float32(value) => Some((*value as f32).to_string().into_bytes()),
        Datum::BinaryLiteral(value) | Datum::Bit(value) => Some(value.as_bytes().to_vec()),
        Datum::Duration(value) => Some(value.to_string().into_bytes()),
        Datum::Enum(value, _) => Some(value.name_bytes().to_vec()),
        Datum::Set(value, _) => Some(value.name_bytes().to_vec()),
        Datum::Time(value) => Some(value.to_string().into_bytes()),
        Datum::Json(value) => Some(value.to_string().into_bytes()),
        Datum::Raw(value) => Some(value.clone()),
        Datum::VectorFloat32(value) => Some(value.to_string().into_bytes()),
        Datum::Null => None,
        Datum::MinNotNull | Datum::MaxValue => {
            return Err(EvalError::Unsupported("range sentinel byte coercion"));
        }
    })
}

/// Borrows an existing byte payload or uses the ordinary string conversion.
pub(crate) fn borrow_str_bytes(value: &Datum) -> Result<Option<Cow<'_, [u8]>>, EvalError> {
    if let Some(bytes) = value.as_raw_bytes() {
        return Ok(Some(Cow::Borrowed(bytes)));
    }
    Ok(coerce_str_bytes(value)?.map(Cow::Owned))
}

pub(crate) fn binary_literal_value(value: &tidb_datatype::BinaryLiteral) -> u64 {
    match value.to_int() {
        BinaryLiteralIntOutcome::Exact(value) | BinaryLiteralIntOutcome::Truncated { value } => {
            value
        }
    }
}

/// Coerces a scalar to the `ETReal` comparison/function domain used by TiDB
/// when a string and a number meet.  The string case ports the numeric-prefix
/// consumption performed by `types.StrToFloat`: leading ASCII whitespace and
/// sign, digits, an optional fractional component, and a complete optional
/// exponent are accepted; everything after that prefix is ignored.  No prefix
/// is zero.  A string cut short raises `1292 Truncated incorrect DOUBLE
/// value` ([`raise_truncated_double`]).  A kind with no numeric value (`Raw`,
/// a vector, NULL) is an error, as Go `Datum.ToFloat64` answers.
pub(crate) fn to_f64_with_mysql_string(
    v: &Datum,
    ctx: &dyn tidb_exprctx::context::Columns,
) -> Result<f64, EvalError> {
    match v {
        Datum::String(s) => bytes_to_f64(s.bytes(), ctx),
        Datum::Bytes(s) => bytes_to_f64(s, ctx),
        other => other
            .to_f64()
            .map(|converted| converted.value)
            .map_err(|_| EvalError::Unsupported("numeric argument conversion")),
    }
}

/// `types.StrToFloat` over the RAW BYTES of a SQL string.
///
/// Go strings are byte slices, so `StrToFloat` scans a `latin1`/`binary`
/// payload exactly as it scans a UTF-8 one: `ABS(0x3132FF)` is 12, not 0.
/// Decoding lossily is equivalent AND total here, because every byte an
/// invalid sequence can hold is a byte the numeric-prefix scan stops on
/// anyway -- so U+FFFD ends the prefix precisely where the raw byte would.
/// That leaves one implementation of the prefix rule instead of a decode
/// that can fail and a fallback that has to guess.
///
/// `is_function_cast` is TRUE because that is the flag the expression engine
/// reaches this conversion with: a string operand of a real-typed builtin or
/// comparison is wrapped in `WrapWithCastAsReal`, and
/// `builtinCastStringAsRealSig.evalReal` calls `types.StrToFloat(ctx, val,
/// true)`. The flag changes nothing about the VALUE, only whether the EMPTY
/// string counts as truncated -- and captured, an empty string raises no
/// warning at all where `'abc' + 1` raises 1292.
pub(crate) fn bytes_to_f64(
    bytes: &[u8],
    ctx: &dyn tidb_exprctx::context::Columns,
) -> Result<f64, EvalError> {
    let converted = tidb_datatype::str_to_float(bytes, true);
    if converted.event.is_some() {
        raise_truncated_double(ctx, &tidb_datatype::float_warning_input(bytes))?;
    }
    Ok(converted.value)
}

/// Go `ErrTruncatedWrongVal.GenWithStackByArgs("DOUBLE", s)` at warning
/// level: `1292 Truncated incorrect DOUBLE value: '<s>'`.
///
/// `s` is the string AFTER `strings.TrimSpace`, because `StrToFloat` trims
/// before handing the value to `getValidFloatPrefix`, and both of that
/// function's raise sites name the trimmed form (captured: a padded
/// `' 12abc '` warns about `'12abc'`, and a padded `' 12 '` does not warn).
///
/// Go raises this ONCE PER EVALUATION, so a query with three rows and two
/// coercing sites records six warnings, not one (captured:
/// `SELECT ABS(a), a+0 FROM t` over three rows lists all six). Nothing here
/// deduplicates, for the same reason.
pub(crate) fn raise_truncated_double(
    ctx: &dyn tidb_exprctx::context::Columns,
    text: &str,
) -> Result<(), EvalError> {
    crate::expression_errors::handle_truncate(ctx, &tidb_datatype::types_errors::truncated_wrong_value_text("DOUBLE", &text))
}
