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

//! Scalar conversion primitives transcreated from `pkg/types/convert.go`.

use std::borrow::Cow;
use std::fmt;

use tidb_goruntime::go_unicode::trim_space;

use crate::datum_convert::diagnostics::Diagnostics;

use crate::{
    parse_mysql_duration, parse_time_from_num, round_float, BinaryJSON, BinaryLiteral,
    ConversionFlags, Decimal, FieldTypeCode, MySqlDuration, MysqlEnum, MysqlSet, Time, TimeType,
    JSON_LITERAL_FALSE, JSON_LITERAL_NULL, JSON_TYPE_CODE_ARRAY, JSON_TYPE_CODE_DATE,
    JSON_TYPE_CODE_DATETIME, JSON_TYPE_CODE_DURATION, JSON_TYPE_CODE_FLOAT64, JSON_TYPE_CODE_INT64,
    JSON_TYPE_CODE_LITERAL, JSON_TYPE_CODE_OBJECT, JSON_TYPE_CODE_OPAQUE, JSON_TYPE_CODE_STRING,
    JSON_TYPE_CODE_TIMESTAMP, JSON_TYPE_CODE_UINT64,
};

/// Failure returned with the source-compatible saturated conversion result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScalarConversionError {
    /// The input is outside the target MySQL integer domain.
    Overflow {
        /// The value rendered for the source `ErrOverflow` argument.
        value: String,
        /// Target MySQL field type.
        target: FieldTypeCode,
    },
    /// The exponent following `e` or `E` is not a signed decimal integer.
    InvalidScientificExponent(String),
    /// The integral part is not an unsigned decimal integer.
    InvalidUnsignedInteger(String),
}

impl fmt::Display for ScalarConversionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Overflow { value, target } => {
                write!(formatter, "{value} is out of range for {target:?}")
            }
            Self::InvalidScientificExponent(value) => {
                write!(formatter, "invalid scientific exponent in {value:?}")
            }
            Self::InvalidUnsignedInteger(value) => {
                write!(formatter, "invalid unsigned integer {value:?}")
            }
        }
    }
}

impl std::error::Error for ScalarConversionError {}

/// Non-fatal source event normally routed through `Context.HandleTruncate`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScalarConversionEvent {
    /// The accepted numeric prefix did not consume the input.
    Truncated,
    /// `ProduceDecWithSpecifiedTp` rounded a well-formed value to the target
    /// scale. Go appends this to the warning list directly rather than
    /// returning it, so it never becomes a statement error even in strict
    /// mode -- unlike [`Self::Truncated`], which does.
    RoundedToScale,
    /// Conversion saturated at a target boundary.
    Overflow(ScalarConversionError),
    /// A TIMESTAMP wall clock fell in a daylight-saving gap and was adjusted
    /// to Go's closest valid transition boundary. The statement layer keeps
    /// this diagnostic distinct from ordinary truncation because Go reports
    /// errno 8179 while still storing the adjusted value.
    TimestampInDSTTransition,
}

/// A best-effort source conversion result and its warning/error event.
#[derive(Debug, Clone, PartialEq)]
pub struct Converted<T> {
    /// Value returned by Go beside the error.
    pub value: T,
    /// Event whose final error/warning policy belongs to the caller context.
    pub event: Option<ScalarConversionEvent>,
}

impl<T> Converted<T> {
    fn exact(value: T) -> Self {
        Self { value, event: None }
    }

    fn truncated(value: T) -> Self {
        Self {
            value,
            event: Some(ScalarConversionEvent::Truncated),
        }
    }
}

/// Result of `StrToDuration`, which deliberately accepts datetime syntax.
#[derive(Debug, Clone, PartialEq)]
pub enum DurationOrTime {
    /// Ordinary MySQL TIME input.
    Duration(MySqlDuration),
    /// Twelve-or-more-digit datetime input accepted by the source fallback.
    Time(Time),
}

fn overflow(value: impl ToString, target: FieldTypeCode) -> ScalarConversionError {
    ScalarConversionError::Overflow {
        value: value.to_string(),
        target,
    }
}

/// `IntegerUnsignedUpperBound`.
pub const fn integer_unsigned_upper_bound(target: FieldTypeCode) -> u64 {
    match target {
        FieldTypeCode::Tiny => u8::MAX as u64,
        FieldTypeCode::Short => u16::MAX as u64,
        FieldTypeCode::Int24 => 0x00ff_ffff,
        FieldTypeCode::Long => u32::MAX as u64,
        FieldTypeCode::LongLong | FieldTypeCode::Bit | FieldTypeCode::Set => u64::MAX,
        FieldTypeCode::Enum => u16::MAX as u64,
        _ => panic!("input is not a MySQL integer type"),
    }
}

/// `IntegerSignedUpperBound`.
pub const fn integer_signed_upper_bound(target: FieldTypeCode) -> i64 {
    match target {
        FieldTypeCode::Tiny => i8::MAX as i64,
        FieldTypeCode::Short => i16::MAX as i64,
        FieldTypeCode::Int24 => 0x007f_ffff,
        FieldTypeCode::Long => i32::MAX as i64,
        FieldTypeCode::LongLong => i64::MAX,
        FieldTypeCode::Enum => u16::MAX as i64,
        _ => panic!("input is not a MySQL signed integer type"),
    }
}

/// `IntegerSignedLowerBound`.
pub const fn integer_signed_lower_bound(target: FieldTypeCode) -> i64 {
    match target {
        FieldTypeCode::Tiny => i8::MIN as i64,
        FieldTypeCode::Short => i16::MIN as i64,
        FieldTypeCode::Int24 => -0x0080_0000,
        FieldTypeCode::Long => i32::MIN as i64,
        FieldTypeCode::LongLong => i64::MIN,
        FieldTypeCode::Enum => 0,
        _ => panic!("input is not a MySQL integer type"),
    }
}

/// `ConvertFloatToInt`, including MySQL half-away-from-zero rounding.
pub fn convert_float_to_int(
    value: f64,
    lower_bound: i64,
    upper_bound: i64,
    target: FieldTypeCode,
) -> Result<i64, (i64, ScalarConversionError)> {
    let rounded = round_float(value);
    if rounded < lower_bound as f64 {
        return Err((lower_bound, overflow(rounded, target)));
    }
    if rounded >= upper_bound as f64 {
        if rounded == upper_bound as f64 {
            return Ok(upper_bound);
        }
        return Err((upper_bound, overflow(rounded, target)));
    }
    Ok(rounded as i64)
}

/// `ConvertIntToInt`.
pub fn convert_int_to_int(
    value: i64,
    lower_bound: i64,
    upper_bound: i64,
    target: FieldTypeCode,
) -> Result<i64, (i64, ScalarConversionError)> {
    if value < lower_bound {
        Err((lower_bound, overflow(value, target)))
    } else if value > upper_bound {
        Err((upper_bound, overflow(value, target)))
    } else {
        Ok(value)
    }
}

/// `ConvertUintToInt`.
pub fn convert_uint_to_int(
    value: u64,
    upper_bound: i64,
    target: FieldTypeCode,
) -> Result<i64, (i64, ScalarConversionError)> {
    if value > upper_bound as u64 {
        Err((upper_bound, overflow(value, target)))
    } else {
        Ok(value as i64)
    }
}

/// `ConvertIntToUint`.
pub fn convert_int_to_uint(
    flags: ConversionFlags,
    value: i64,
    upper_bound: u64,
    target: FieldTypeCode,
) -> Result<u64, (u64, ScalarConversionError)> {
    if value < 0 && !flags.allow_negative_to_unsigned() {
        return Err((0, overflow(value, target)));
    }
    let converted = value as u64;
    if converted > upper_bound {
        Err((upper_bound, overflow(value, target)))
    } else {
        Ok(converted)
    }
}

/// `ConvertUintToUint`.
pub fn convert_uint_to_uint(
    value: u64,
    upper_bound: u64,
    target: FieldTypeCode,
) -> Result<u64, (u64, ScalarConversionError)> {
    if value > upper_bound {
        Err((upper_bound, overflow(value, target)))
    } else {
        Ok(value)
    }
}

/// `ConvertFloatToUint`.
///
/// Go's `big.Float.SetFloat64` panics for NaN; infinities remain accepted and
/// are reported as out-of-range by the subsequent `Uint64` conversion.
pub fn convert_float_to_uint(
    flags: ConversionFlags,
    value: f64,
    upper_bound: u64,
    target: FieldTypeCode,
) -> Result<u64, (u64, ScalarConversionError)> {
    let rounded = round_float(value);
    assert!(!rounded.is_nan(), "Float.SetFloat64(NaN)");
    if rounded < 0.0 {
        if !flags.allow_negative_to_unsigned() {
            return Err((0, overflow(rounded, target)));
        }
        let converted = (rounded as i64) as u64;
        return Err((converted, overflow(rounded, target)));
    }
    if !rounded.is_finite() || rounded >= (u64::MAX as f64) {
        return Err((upper_bound, overflow(rounded, target)));
    }
    let converted = rounded as u64;
    if converted > upper_bound {
        Err((upper_bound, overflow(rounded, target)))
    } else {
        Ok(converted)
    }
}

/// Expands the scientific notation accepted by `convertScientificNotation`.
pub fn convert_scientific_notation(input: &str) -> Result<String, ScalarConversionError> {
    let Some(exponent_index) = input.find(['e', 'E']) else {
        return Ok(input.to_owned());
    };
    let exponent = input[exponent_index + 1..]
        .parse::<i64>()
        .map_err(|_| ScalarConversionError::InvalidScientificExponent(input.to_owned()))?;
    let mantissa = &input[..exponent_index];
    if exponent == 0 {
        return Ok(mantissa.to_owned());
    }

    let point = mantissa.find('.').unwrap_or(mantissa.len());
    let mut digits = mantissa.to_owned();
    if point < digits.len() {
        digits.remove(point);
    }
    let new_point = point as i128 + exponent as i128;
    if new_point <= 0 {
        return Ok(format!("0.{}{}", "0".repeat((-new_point) as usize), digits));
    }
    if new_point >= digits.len() as i128 {
        digits.push_str(&"0".repeat((new_point - digits.len() as i128) as usize));
        return Ok(digits);
    }
    digits.insert(new_point as usize, '.');
    Ok(digits)
}

/// `convertDecimalStrToUint`, kept public because decimal conversion delegates
/// through this exact string path to avoid float precision loss.
pub fn convert_decimal_str_to_uint(
    input: &str,
    upper_bound: u64,
    target: FieldTypeCode,
) -> Result<u64, (u64, ScalarConversionError)> {
    let expanded = convert_scientific_notation(input).map_err(|error| (0, error))?;
    let (mut integer, fraction) = expanded.split_once('.').unwrap_or((expanded.as_str(), ""));
    integer = integer.trim_start_matches('0');
    if integer.is_empty() {
        integer = "0";
    }
    if integer.starts_with('-') {
        return Err((0, overflow(&expanded, target)));
    }
    let round = u64::from(
        fraction
            .as_bytes()
            .first()
            .is_some_and(|digit| *digit >= b'5'),
    );
    let largest_integer = upper_bound - round;
    let upper_text = largest_integer.to_string();
    if integer.len() > upper_text.len()
        || (integer.len() == upper_text.len() && integer > upper_text.as_str())
    {
        return Err((upper_bound, overflow(&expanded, target)));
    }
    let value = integer.parse::<u64>().map_err(|_| {
        (
            0,
            ScalarConversionError::InvalidUnsignedInteger(integer.to_owned()),
        )
    })?;
    Ok(value + round)
}

/// `ConvertDecimalToUint`.
pub fn convert_decimal_to_uint(
    value: &Decimal,
    upper_bound: u64,
    target: FieldTypeCode,
) -> Result<u64, (u64, ScalarConversionError)> {
    convert_decimal_str_to_uint(&value.storage_string(), upper_bound, target)
}

/// A source numeric prefix plus the truncation event that `Context` decides
/// whether to return, ignore, or publish as a warning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NumericPrefix {
    value: String,
    truncated: bool,
}

/// Returns the subject Go includes in a `Truncated incorrect DOUBLE value`
/// diagnostic. `StrToFloat` trims Unicode whitespace before
/// `getValidFloatPrefix`, and that helper shortens the same subject to the
/// number it has read when it meets a NUL byte.
pub fn float_warning_input(input: &(impl AsRef<[u8]> + ?Sized)) -> Cow<'_, str> {
    let input = trim_space(input.as_ref());
    let nul_cut = &input[..scan_float_prefix(input).effective_len];
    // An input that is not UTF-8 is decoded after the cut, and only then grows.
    match String::from_utf8_lossy(nul_cut) {
        Cow::Borrowed(text) => Cow::Borrowed(warning_subject_byte_cap(text)),
        Cow::Owned(_) => String::from_utf8_lossy(&nul_cut[..nul_cut.len().min(128)]),
    }
}

/// Go's `ErrTruncatedWrongVal` template caps the quoted subject at 128 bytes
/// (`"Truncated incorrect %-.64s value: '%-.128s'"`). The cut rounds down to
/// a char boundary: identical for ASCII, multi-byte input loses the partial
/// rune Go's byte cut would have split.
pub fn warning_subject_byte_cap(input: &str) -> &str {
    let end = input.len().min(128);
    let mut cut = end;
    while cut > 0 && !input.is_char_boundary(cut) {
        cut -= 1;
    }
    &input[..cut]
}

impl NumericPrefix {
    /// Prefix accepted by Go's `strconv` call.
    pub fn value(&self) -> &str {
        &self.value
    }

    /// Whether source `Context.HandleTruncate` is invoked.
    pub const fn truncated(&self) -> bool {
        self.truncated
    }
}

/// What the loop of Go `getValidFloatPrefix` finds.
struct FloatPrefix {
    /// `validLen`.
    valid_len: usize,
    /// The length `s` is left with: a NUL byte cuts it to the valid part.
    effective_len: usize,
    /// The exponent is the last byte, which Go accepts and drops.
    ends_with_exponent: bool,
}

fn scan_float_prefix(bytes: &[u8]) -> FloatPrefix {
    let mut saw_dot = false;
    let mut saw_digit = false;
    let mut exponent_index: Option<usize> = None;
    let mut prefix =
        FloatPrefix { valid_len: 0, effective_len: bytes.len(), ends_with_exponent: false };
    for (index, byte) in bytes.iter().copied().enumerate() {
        match byte {
            b'+' | b'-'
                if index == 0 || exponent_index.is_some_and(|exponent| index == exponent + 1) => {}
            b'+' | b'-' => break,
            b'.' if saw_dot || exponent_index.is_some_and(|exponent| exponent > 0) => break,
            b'.' => {
                saw_dot = true;
                if saw_digit {
                    prefix.valid_len = index + 1;
                }
            }
            b'e' | b'E' if !saw_digit || exponent_index.is_some() => break,
            b'e' | b'E' => {
                exponent_index = Some(index);
                prefix.ends_with_exponent = index + 1 == bytes.len();
            }
            0 => {
                prefix.effective_len = prefix.valid_len;
                break;
            }
            b'0'..=b'9' => {
                saw_digit = true;
                prefix.valid_len = index + 1;
            }
            _ => break,
        }
    }
    prefix
}

/// `getValidFloatPrefix` without hiding its truncation event in an error.
pub fn valid_float_prefix(input: impl AsRef<[u8]>, is_function_cast: bool) -> NumericPrefix {
    let bytes = input.as_ref();
    let text = |length: usize| {
        std::str::from_utf8(&bytes[..length]).expect("a numeric prefix is ASCII").to_owned()
    };
    if is_function_cast && bytes.is_empty() {
        return NumericPrefix {
            value: "0".to_owned(),
            truncated: false,
        };
    }

    let FloatPrefix { valid_len, effective_len, ends_with_exponent } = scan_float_prefix(bytes);
    if ends_with_exponent {
        return NumericPrefix {
            value: text(bytes.len() - 1),
            truncated: false,
        };
    }
    NumericPrefix {
        value: if valid_len == 0 {
            "0".to_owned()
        } else {
            text(valid_len)
        },
        truncated: valid_len == 0 || valid_len != effective_len,
    }
}

/// `roundIntStr`.
pub fn round_integer_string(next_fraction_digit: u8, integer: &str) -> String {
    if next_fraction_digit < b'5' {
        return integer.to_owned();
    }
    let mut result = integer.as_bytes().to_vec();
    let mut index = result.len() - 1;
    while index >= 1 {
        if result[index] != b'9' {
            result[index] += 1;
            return String::from_utf8(result).expect("integer input is ASCII");
        }
        result[index] = b'0';
        index -= 1;
    }
    match result[0] {
        b'9' => {
            result[0] = b'1';
            result.push(b'0');
        }
        b'0'..=b'8' => result[0] += 1,
        b'+' | b'-' => {
            result[1] = b'1';
            result.push(b'0');
        }
        _ => unreachable!("integer input is valid"),
    }
    String::from_utf8(result).expect("integer input is ASCII")
}

/// `floatStrToIntStr`. The error carries the same saturated BIGINT text used
/// by the Go caller for an exponent too large to materialize.
pub fn float_string_to_integer_string(
    valid_float: &str,
    original: impl AsRef<[u8]>,
) -> Result<String, (String, ScalarConversionError)> {
    let bytes = valid_float.as_bytes();
    let dot_index = bytes.iter().position(|byte| *byte == b'.');
    let exponent_index = bytes.iter().position(|byte| matches!(byte, b'e' | b'E'));

    let Some(exponent_index) = exponent_index else {
        let Some(mut dot_index) = dot_index else {
            return Ok(valid_float.to_owned());
        };
        let signed = matches!(bytes.first(), Some(b'+' | b'-'));
        let digits = if signed {
            dot_index -= 1;
            &bytes[1..]
        } else {
            bytes
        };
        let mut integer = if dot_index == 0 {
            "0".to_owned()
        } else {
            String::from_utf8(digits[..dot_index].to_vec()).expect("numeric input is ASCII")
        };
        if digits.len() > dot_index + 1 {
            integer = round_integer_string(digits[dot_index + 1], &integer);
        }
        if (integer.len() > 1 || integer.as_bytes()[0] != b'0') && bytes.first() == Some(&b'-') {
            integer.insert(0, '-');
        }
        return Ok(integer);
    };

    let mut digits = Vec::with_capacity(valid_float.len());
    let mut integer_count;
    if let Some(dot_index) = dot_index {
        digits.extend_from_slice(&bytes[..dot_index]);
        integer_count = digits.len() as i128;
        digits.extend_from_slice(&bytes[dot_index + 1..exponent_index]);
    } else {
        digits.extend_from_slice(&bytes[..exponent_index]);
        integer_count = digits.len() as i128;
    }
    let exponent = valid_float[exponent_index + 1..]
        .parse::<i128>()
        .map_err(|_| {
            let saturated = if digits.first() == Some(&b'-') {
                i64::MIN.to_string()
            } else {
                u64::MAX.to_string()
            };
            (saturated, overflow(String::from_utf8_lossy(original.as_ref()), FieldTypeCode::LongLong))
        })?;
    integer_count += exponent;
    if exponent >= 0 && !(0..=21).contains(&integer_count) {
        let saturated = if digits.first() == Some(&b'-') {
            i64::MIN.to_string()
        } else {
            u64::MAX.to_string()
        };
        return Err((saturated, overflow(String::from_utf8_lossy(original.as_ref()), FieldTypeCode::LongLong)));
    }
    if integer_count <= 0 {
        let mut integer = "0".to_owned();
        if integer_count == 0 && digits.first().is_some_and(u8::is_ascii_digit) {
            integer = round_integer_string(digits[0], &integer);
        }
        return Ok(integer);
    }
    if integer_count == 1 && matches!(digits.first(), Some(b'+' | b'-')) {
        let mut integer = "0".to_owned();
        if digits.len() > 1 {
            integer = round_integer_string(digits[1], &integer);
        }
        if integer.starts_with('1') {
            integer.insert(0, digits[0] as char);
        }
        return Ok(integer);
    }
    if integer_count <= digits.len() as i128 {
        let count = integer_count as usize;
        let mut integer =
            String::from_utf8(digits[..count].to_vec()).expect("numeric input is ASCII");
        if count < digits.len() {
            integer = round_integer_string(digits[count], &integer);
        }
        Ok(integer)
    } else {
        let mut integer = String::from_utf8(digits).expect("numeric input is ASCII");
        integer.push_str(&"0".repeat(integer_count as usize - integer.len()));
        Ok(integer)
    }
}

/// `getValidIntPrefix`.
///
/// `truncate_as_warning` mirrors the source `Context` truncation flag, and it
/// is a parameter rather than a caller-side policy because the two policies
/// return DIFFERENT VALUES. Go returns early with the *float* prefix when
/// `HandleTruncate` turns the truncation into a statement error, and otherwise
/// falls through to `floatStrToIntStr` and returns the *integer* prefix beside
/// a warning: `"123..34"` is `"123."` in strict mode and `"123"` in warning
/// mode. Handing the caller one prefix plus an error would make one of those
/// two answers unreachable.
pub fn valid_integer_prefix(
    input: &str,
    is_function_cast: bool,
    truncate_as_warning: bool,
) -> Result<Converted<String>, (String, ScalarConversionError)> {
    if !is_function_cast {
        let float = valid_float_prefix(input, false);
        if float.truncated && !truncate_as_warning {
            return Err((
                float.value,
                ScalarConversionError::InvalidUnsignedInteger(input.to_owned()),
            ));
        }
        let event = float.truncated.then_some(ScalarConversionEvent::Truncated);
        return float_string_to_integer_string(float.value(), input)
            .map(|value| Converted { value, event });
    }

    let mut valid_len = 0;
    for (index, byte) in input.bytes().enumerate() {
        if matches!(byte, b'+' | b'-') && index == 0 {
            continue;
        }
        if byte.is_ascii_digit() {
            valid_len = index + 1;
            continue;
        }
        break;
    }
    let value = if valid_len == 0 {
        "0".to_owned()
    } else {
        input[..valid_len].to_owned()
    };
    if valid_len == 0 || valid_len != input.len() {
        if truncate_as_warning {
            return Ok(Converted::truncated(value));
        }
        return Err((
            value,
            ScalarConversionError::InvalidUnsignedInteger(input.to_owned()),
        ));
    }
    Ok(Converted::exact(value))
}

/// `getValidIntPrefix`'s `isFuncCast` arm, byte for byte.
///
/// Go advances the valid length ONLY on a digit, so a leading `+`/`-` that no
/// digit follows leaves the length at zero and the prefix becomes `"0"` -- the
/// sign is never the accepted prefix on its own. Returns the prefix and
/// whether the scan consumed the whole input, which is the `validLen == 0 ||
/// validLen != len(str)` condition Go hands to `Context.HandleTruncate`.
fn function_cast_integer_prefix(input: &[u8]) -> (String, bool) {
    let mut valid_len = 0;
    for (index, byte) in input.iter().copied().enumerate() {
        if matches!(byte, b'+' | b'-') && index == 0 {
            continue;
        }
        if byte.is_ascii_digit() {
            valid_len = index + 1;
            continue;
        }
        break;
    }
    let consumed_all = valid_len != 0 && valid_len == input.len();
    let prefix = if valid_len == 0 {
        "0".to_owned()
    } else {
        std::str::from_utf8(&input[..valid_len]).expect("a numeric prefix is ASCII").to_owned()
    };
    (prefix, consumed_all)
}

/// `StrToInt`, preserving the best-effort value and truncation/overflow event.
pub fn str_to_int(input: impl AsRef<[u8]>, is_function_cast: bool) -> Converted<i64> {
    str_to_int_with_truncate_policy(input, is_function_cast, true)
}

/// `StrToInt` with the source context's `HandleTruncate` decision.
///
/// When truncation is an error, Go returns the float prefix directly from
/// `getValidIntPrefix`; `strconv.ParseInt` then turns a prefix containing a
/// decimal point or exponent into the BIGINT overflow result. When truncation
/// is ignored or becomes a warning, Go continues through `floatStrToIntStr`.
pub(crate) fn str_to_int_with_truncate_policy(
    input: impl AsRef<[u8]>,
    is_function_cast: bool,
    truncate_as_warning: bool,
) -> Converted<i64> {
    str_to_int_reported(
        input.as_ref(),
        is_function_cast,
        truncate_as_warning,
        &mut crate::datum_convert::diagnostics::Diagnostics::new(None),
    )
}

pub(crate) fn str_to_int_reported(
    input: &[u8],
    is_function_cast: bool,
    truncate_as_warning: bool,
    diagnostics: &mut crate::datum_convert::diagnostics::Diagnostics<'_, '_>,
) -> Converted<i64> {
    let input = trim_space(input);
    let float = valid_float_prefix(input, is_function_cast);
    if float.truncated() {
        diagnostics.truncated_numeric_input(input);
    }
    let mut function_cast_consumed_all = true;
    let mut prefix_error = None;
    let integer = if is_function_cast {
        let (prefix, consumed_all) = function_cast_integer_prefix(input);
        function_cast_consumed_all = consumed_all;
        prefix
    } else if float.truncated() && !truncate_as_warning {
        float.value().to_owned()
    } else {
        match float_string_to_integer_string(float.value(), input) {
            Ok(value) => value,
            Err((value, error)) => {
                // Go still ParseInts the bounded prefix. If that fails, its
                // overflow replaces floatStrToIntStr's original-input error.
                prefix_error = Some(ScalarConversionEvent::Overflow(error));
                value
            }
        }
    };
    match integer.parse::<i64>() {
        Ok(value) if prefix_error.is_some() => {
            diagnostics.parsed_integer(prefix_error.as_ref());
            Converted {
                value,
                event: prefix_error,
            }
        }
        Ok(value) if float.truncated() || (is_function_cast && !function_cast_consumed_all) => {
            Converted::truncated(value)
        }
        Ok(value) => Converted::exact(value),
        Err(error) => {
            let value = match error.kind() {
                std::num::IntErrorKind::PosOverflow => i64::MAX,
                std::num::IntErrorKind::NegOverflow => i64::MIN,
                _ => 0,
            };
            let event = Some(ScalarConversionEvent::Overflow(overflow(
                &integer,
                FieldTypeCode::LongLong,
            )));
            diagnostics.parsed_integer(event.as_ref());
            Converted { value, event }
        }
    }
}

/// `StrToUint`, including the source rule that only negative zero is valid.
pub fn str_to_uint(input: impl AsRef<[u8]>, is_function_cast: bool) -> Converted<u64> {
    str_to_uint_with_truncate_policy(input, is_function_cast, true)
}

/// `StrToUint` with the source context's `HandleTruncate` decision. See
/// [`str_to_int_with_truncate_policy`] for why strict truncation keeps the
/// unrounded float prefix.
pub(crate) fn str_to_uint_with_truncate_policy(
    input: impl AsRef<[u8]>,
    is_function_cast: bool,
    truncate_as_warning: bool,
) -> Converted<u64> {
    str_to_uint_reported(
        input.as_ref(),
        is_function_cast,
        truncate_as_warning,
        &mut crate::datum_convert::diagnostics::Diagnostics::new(None),
    )
}

pub(crate) fn str_to_uint_reported(
    input: &[u8],
    is_function_cast: bool,
    truncate_as_warning: bool,
    diagnostics: &mut crate::datum_convert::diagnostics::Diagnostics<'_, '_>,
) -> Converted<u64> {
    let input = trim_space(input);
    let float = valid_float_prefix(input, is_function_cast);
    if float.truncated() {
        diagnostics.truncated_numeric_input(input);
    }
    let mut function_cast_consumed_all = true;
    let mut prefix_error = None;
    let integer = if is_function_cast {
        let (prefix, consumed_all) = function_cast_integer_prefix(input);
        function_cast_consumed_all = consumed_all;
        prefix
    } else if float.truncated() && !truncate_as_warning {
        float.value().to_owned()
    } else {
        match float_string_to_integer_string(float.value(), input) {
            Ok(value) => value,
            Err((value, error)) => {
                diagnostics.error(|| {
                    crate::types_errors::ERR_OVERFLOW
                        .generate(crate::types_errors::overflow_text("BIGINT", String::from_utf8_lossy(input)))
                });
                prefix_error = Some(ScalarConversionEvent::Overflow(error));
                value
            }
        }
    };
    let unsigned = integer.strip_prefix('+').unwrap_or(&integer);
    if let Some(magnitude) = unsigned.strip_prefix('-') {
        if magnitude.bytes().any(|byte| byte != b'0') {
            diagnostics.replace_error(|| {
                crate::types_errors::ERR_OVERFLOW.generate(crate::types_errors::overflow_text("BIGINT UNSIGNED", &integer))
            });
            return Converted {
                value: 0,
                event: Some(ScalarConversionEvent::Overflow(overflow(
                    &integer,
                    FieldTypeCode::LongLong,
                ))),
            };
        }
        return if float.truncated() {
            Converted::truncated(0)
        } else {
            Converted::exact(0)
        };
    }
    match unsigned.parse::<u64>() {
        Ok(value) if float.truncated() || (is_function_cast && !function_cast_consumed_all) => {
            Converted {
                value,
                event: prefix_error.or(Some(ScalarConversionEvent::Truncated)),
            }
        }
        Ok(value) => Converted {
            value,
            event: prefix_error,
        },
        Err(error) => {
            diagnostics.replace_error(|| {
                crate::types_errors::ERR_OVERFLOW.generate(crate::types_errors::overflow_text("BIGINT UNSIGNED", &unsigned))
            });
            Converted {
                value: if matches!(error.kind(), std::num::IntErrorKind::PosOverflow) {
                    u64::MAX
                } else {
                    0
                },
                event: Some(ScalarConversionEvent::Overflow(overflow(
                    &integer,
                    FieldTypeCode::LongLong,
                ))),
            }
        }
    }
}

/// `StrToFloat`.
pub fn str_to_float(input: impl AsRef<[u8]>, is_function_cast: bool) -> Converted<f64> {
    str_to_float_reported(
        input.as_ref(),
        is_function_cast,
        &mut crate::datum_convert::diagnostics::Diagnostics::new(None),
    )
}

pub(crate) fn str_to_float_reported(
    input: &[u8],
    is_function_cast: bool,
    diagnostics: &mut crate::datum_convert::diagnostics::Diagnostics<'_, '_>,
) -> Converted<f64> {
    let input = trim_space(input);
    let prefix = valid_float_prefix(input, is_function_cast);
    if prefix.truncated() {
        diagnostics.truncated_numeric_input(input);
    }
    match prefix.value().parse::<f64>() {
        Ok(value) if value.is_infinite() => {
            // StrToFloat routes its range error independently of the prefix
            // error. Warning mode must retain both in their original order.
            diagnostics.numeric_input_out_of_range(input);
            Converted::truncated(if value.is_sign_positive() {
                f64::MAX
            } else {
                -f64::MAX
            })
        }
        Ok(value) if prefix.truncated() => Converted::truncated(value),
        Ok(value) => Converted::exact(value),
        Err(_) => {
            diagnostics.unhandled(Some(&ScalarConversionEvent::Truncated));
            Converted::truncated(0.0)
        }
    }
}

/// `StrToDateTime`.
pub fn str_to_datetime<TZ: chrono::TimeZone>(
    input: impl AsRef<[u8]>,
    fsp: i64,
    timezone: &TZ,
) -> Result<Converted<Time>, crate::TimeError> {
    crate::parse_time(input, TimeType::DateTime, fsp, false, true, false, timezone).map(|parsed| {
        if parsed.truncated {
            Converted::truncated(parsed.time)
        } else {
            Converted::exact(parsed.time)
        }
    })
}

/// Go ParseDuration's value and truncation result with the caller's date policy.
/// Unlike StrToDuration, this always produces TIME and rounds after extracting
/// a datetime fallback's clock. The caller owns warning/error and NULL policy.
pub fn parse_duration_with_flags<TZ: chrono::TimeZone>(
    input: impl AsRef<[u8]>,
    fsp: i64,
    flags: ConversionFlags,
    timezone: &TZ,
) -> Result<Converted<MySqlDuration>, crate::DurationValueError> {
    parse_duration_in_context(input, fsp, flags, timezone, |_| {})
}

/// Go `types.ParseDuration(ctx, str, fsp)` with the warning its datetime
/// fallback appends through `ctx`: `ParseDatetime` reports the text it had to
/// drop as "Truncated incorrect datetime value" and the duration still
/// parses. `append_warning` receives that message.
pub fn parse_duration_in_context<TZ: chrono::TimeZone>(
    input: impl AsRef<[u8]>,
    fsp: i64,
    flags: ConversionFlags,
    timezone: &TZ,
    append_warning: impl FnOnce(&str),
) -> Result<Converted<MySqlDuration>, crate::DurationValueError> {
    let input = input.as_ref();
    let parsed = parse_mysql_duration(
        input,
        fsp,
        timezone,
        flags.ignore_zero_in_date_err(),
        flags.ignore_invalid_date_err(),
    )?;
    if parsed.datetime_truncated() {
        append_warning(&crate::types_errors::truncated_wrong_value_text("datetime", String::from_utf8_lossy(trim_space(input))));
    }
    let value = MySqlDuration::from_nanoseconds(parsed.nanoseconds(), parsed.fsp())
        .map_err(crate::DurationParseError::InvalidFsp)
        .map_err(crate::DurationValueError::Duration)?;
    Ok(Converted {
        value,
        event: parsed.event().map(|_| ScalarConversionEvent::Truncated),
    })
}

/// `StrToDuration`.
pub fn str_to_duration<TZ: chrono::TimeZone>(
    input: impl AsRef<[u8]>,
    fsp: i64,
    timezone: &TZ,
) -> Result<Converted<DurationOrTime>, crate::DurationValueError> {
    let input = trim_space(input.as_ref());
    let unsigned = input.strip_prefix(b"-").unwrap_or(input);
    let integer_length =
        unsigned.iter().position(|byte| *byte == b'.').unwrap_or(unsigned.len());
    if integer_length >= 12 {
        if let Ok(parsed) = str_to_datetime(input, fsp, timezone) {
            return Ok(Converted {
                value: DurationOrTime::Time(parsed.value),
                event: parsed.event,
            });
        }
    }
    let parsed = parse_mysql_duration(input, fsp, timezone, true, false)?;
    let duration = MySqlDuration::from_nanoseconds(parsed.nanoseconds(), parsed.fsp())
        .map_err(crate::DurationParseError::InvalidFsp)
        .map_err(crate::DurationValueError::Duration)?;
    Ok(Converted {
        value: DurationOrTime::Duration(duration),
        event: parsed.event().and_then(|event| match event {
            crate::DurationParseEvent::Truncated => Some(ScalarConversionEvent::Truncated),
            crate::DurationParseEvent::Overflow(_) => Some(ScalarConversionEvent::Overflow(
                overflow(String::from_utf8_lossy(input), FieldTypeCode::Duration),
            )),
            crate::DurationParseEvent::DateTimeFallback(_) => None,
        }),
    })
}

/// `NumberToDuration`.
pub fn number_to_duration(
    mut number: i64,
    fsp: i64,
) -> Result<Converted<MySqlDuration>, crate::TimeError> {
    const TIME_MAX_VALUE: i64 = 8_385_959;
    // Go tests the two bounds separately, so it never negates a value it has
    // not already ruled in range. `number.abs()` here made `i64::MIN` panic in
    // debug and wrap to a negative "magnitude" in release, whose hour/minute
    // fields then read false against the `> 838` / `>= 60` guards below.
    if !(-TIME_MAX_VALUE..=TIME_MAX_VALUE).contains(&number) {
        if number >= 10_000_000_000 {
            if let Ok(parsed) = parse_time_from_num(
                number,
                TimeType::DateTime,
                fsp,
                false,
                false,
                true,
                &tidb_go_zoneinfo::Location::UTC,
            ) {
                return parsed.time.to_duration().map(Converted::exact);
            }
        }
        let mut duration = MySqlDuration::maximum(fsp).map_err(crate::TimeError::InvalidFsp)?;
        if number < 0 {
            duration = MySqlDuration::from_nanoseconds(-duration.nanoseconds(), fsp)
                .map_err(crate::TimeError::InvalidFsp)?;
        }
        return Ok(Converted {
            value: duration,
            event: Some(ScalarConversionEvent::Overflow(overflow(
                number,
                FieldTypeCode::Duration,
            ))),
        });
    }
    let negative = number < 0;
    number = number.abs();
    let hour = number / 10_000;
    let minute = (number / 100) % 100;
    let second = number % 100;
    if hour > 838 || minute >= 60 || second >= 60 {
        // Go returns `ZeroDuration`, whose fsp is 0 -- NOT a zero of the
        // requested fsp -- so the printed value is `00:00:00`, never
        // `00:00:00.0`.
        return Ok(Converted::truncated(
            MySqlDuration::from_nanoseconds(0, 0).map_err(crate::TimeError::InvalidFsp)?,
        ));
    }
    let sign = if negative { -1 } else { 1 };
    let nanoseconds = sign * (hour * 3_600 + minute * 60 + second) * 1_000_000_000;
    Ok(Converted::exact(
        MySqlDuration::from_nanoseconds(nanoseconds, fsp).map_err(crate::TimeError::InvalidFsp)?,
    ))
}

fn converted_result<T>(result: Result<T, (T, ScalarConversionError)>) -> Converted<T> {
    match result {
        Ok(value) => Converted::exact(value),
        Err((value, error)) => Converted {
            value,
            event: Some(ScalarConversionEvent::Overflow(error)),
        },
    }
}

fn json_non_numeric(type_code: u8) -> bool {
    matches!(
        type_code,
        JSON_TYPE_CODE_OBJECT
            | JSON_TYPE_CODE_ARRAY
            | JSON_TYPE_CODE_OPAQUE
            | JSON_TYPE_CODE_DATE
            | JSON_TYPE_CODE_DATETIME
            | JSON_TYPE_CODE_TIMESTAMP
            | JSON_TYPE_CODE_DURATION
    )
}

/// `ConvertJSONToInt`.
pub fn json_to_int(
    json: &BinaryJSON,
    unsigned: bool,
    target: FieldTypeCode,
    flags: ConversionFlags,
) -> Converted<i64> {
    json_to_int_reported(json, unsigned, target, flags, &mut Diagnostics::new(None))
}

pub(crate) fn json_to_int_reported(
    json: &BinaryJSON,
    unsigned: bool,
    target: FieldTypeCode,
    flags: ConversionFlags,
    diagnostics: &mut Diagnostics<'_, '_>,
) -> Converted<i64> {
    if json_non_numeric(json.type_code())
        || (json.type_code() == JSON_TYPE_CODE_LITERAL
            && json.value().first() == Some(&JSON_LITERAL_NULL))
    {
        diagnostics.truncate(|| {
            tidb_parser_types::parser_types_errors::ERR_TRUNCATED_WRONG_VALUE
                .generate(crate::types_errors::truncated_wrong_value_text("INTEGER", &json))
        });
        return Converted::truncated(0);
    }
    let converted = match json.type_code() {
        JSON_TYPE_CODE_LITERAL => match json.value().first().copied() {
            Some(JSON_LITERAL_FALSE) => Converted::exact(0),
            Some(JSON_LITERAL_NULL) | None => Converted::truncated(0),
            Some(_) => Converted::exact(1),
        },
        JSON_TYPE_CODE_INT64 => {
            let value = json.as_i64().expect("validated binary JSON integer");
            if unsigned {
                let converted = converted_result(convert_int_to_uint(
                    flags,
                    value,
                    integer_unsigned_upper_bound(target),
                    target,
                ));
                Converted {
                    value: converted.value as i64,
                    event: converted.event,
                }
            } else {
                converted_result(convert_int_to_int(
                    value,
                    integer_signed_lower_bound(target),
                    integer_signed_upper_bound(target),
                    target,
                ))
            }
        }
        JSON_TYPE_CODE_UINT64 => {
            let value = json.as_u64().expect("validated binary JSON integer");
            if unsigned {
                let converted = converted_result(convert_uint_to_uint(
                    value,
                    integer_unsigned_upper_bound(target),
                    target,
                ));
                Converted {
                    value: converted.value as i64,
                    event: converted.event,
                }
            } else {
                converted_result(convert_uint_to_int(
                    value,
                    integer_signed_upper_bound(target),
                    target,
                ))
            }
        }
        JSON_TYPE_CODE_FLOAT64 => {
            let value = json.as_f64().expect("validated binary JSON float");
            if unsigned {
                let converted = converted_result(convert_float_to_uint(
                    flags,
                    value,
                    integer_unsigned_upper_bound(target),
                    target,
                ));
                Converted {
                    value: converted.value as i64,
                    event: converted.event,
                }
            } else {
                converted_result(convert_float_to_int(
                    value,
                    integer_signed_lower_bound(target),
                    integer_signed_upper_bound(target),
                    target,
                ))
            }
        }
        JSON_TYPE_CODE_STRING => {
            let text = json.as_string().expect("validated binary JSON string");
            let warn = flags.truncate_as_warning() || flags.ignore_truncate_err();
            return if text.len() > 1 && text.starts_with(b"-") {
                str_to_int_reported(text, false, warn, diagnostics)
            } else {
                let converted = str_to_uint_reported(text, false, warn, diagnostics);
                Converted {
                    value: converted.value as i64,
                    event: converted.event,
                }
            };
        }
        _ => Converted::truncated(0),
    };
    diagnostics.numeric_overflow(converted.event.as_ref());
    converted
}

/// `ConvertJSONToInt64`.
pub fn json_to_int64(json: &BinaryJSON, unsigned: bool, flags: ConversionFlags) -> Converted<i64> {
    json_to_int(json, unsigned, FieldTypeCode::LongLong, flags)
}

/// `ConvertJSONToFloat`.
pub fn json_to_float(json: &BinaryJSON) -> Converted<f64> {
    json_to_float_reported(json, &mut Diagnostics::new(None))
}

pub(crate) fn json_to_float_reported(
    json: &BinaryJSON,
    diagnostics: &mut Diagnostics<'_, '_>,
) -> Converted<f64> {
    if json_non_numeric(json.type_code())
        || (json.type_code() == JSON_TYPE_CODE_LITERAL
            && json.value().first() == Some(&JSON_LITERAL_NULL))
    {
        diagnostics.truncate(|| {
            tidb_parser_types::parser_types_errors::ERR_TRUNCATED_WRONG_VALUE
                .generate(crate::types_errors::truncated_wrong_value_text("FLOAT", &json))
        });
        return Converted::truncated(0.0);
    }
    match json.type_code() {
        JSON_TYPE_CODE_LITERAL => match json.value().first().copied() {
            Some(JSON_LITERAL_FALSE) => Converted::exact(0.0),
            Some(JSON_LITERAL_NULL) | None => Converted::truncated(0.0),
            Some(_) => Converted::exact(1.0),
        },
        JSON_TYPE_CODE_INT64 => {
            Converted::exact(json.as_i64().expect("validated binary JSON integer") as f64)
        }
        JSON_TYPE_CODE_UINT64 => {
            Converted::exact(json.as_u64().expect("validated binary JSON integer") as f64)
        }
        JSON_TYPE_CODE_FLOAT64 => {
            Converted::exact(json.as_f64().expect("validated binary JSON float"))
        }
        JSON_TYPE_CODE_STRING => {
            let text = json.as_string().expect("validated binary JSON string");
            str_to_float_reported(text, false, diagnostics)
        }
        _ => Converted::truncated(0.0),
    }
}

/// `MyDecimal.FromString`, which is prefix-accepting: it keeps the longest
/// leading `[space|tab]* [sign] digits [. digits] [eE exponent]` it can read
/// and reports `ErrTruncated` for whatever follows. Go returns that partial
/// value beside the error, so `'1,999.00'` converts to `1`, not to `0`.
///
/// The whole rule -- prefix acceptance, the fixed word buffer, and the
/// `MaxInt32/2` exponent clamp -- lives in [`Decimal::parse_mysql`], which is
/// the byte-for-byte transcreation of `FromString`. This function only maps its
/// error disposition onto the conversion event. It deliberately does NOT expand
/// the exponent into a digit string first: `convert_scientific_notation` is the
/// transcreation of a DIFFERENT Go function (`convertScientificNotation`, used
/// only by `convertDecimalStrToUint`) and materializes the exponent as literal
/// zeros, so routing decimals through it turned `'1e9223372036854775807'` into a
/// 9.2-exabyte allocation instead of Go's clamped 81 nines plus `ErrOverflow`.
pub(crate) fn decimal_from_text(text: impl AsRef<[u8]>) -> Converted<Decimal> {
    let text = text.as_ref();
    let (value, error) = Decimal::parse_mysql(text);
    let event = match error {
        None => None,
        Some(crate::DecimalParseError::Overflow) => Some(ScalarConversionEvent::Overflow(
            overflow(String::from_utf8_lossy(text), FieldTypeCode::NewDecimal),
        )),
        Some(_) => Some(ScalarConversionEvent::Truncated),
    };
    Converted { value, event }
}

/// `ConvertJSONToDecimal`.
pub fn json_to_decimal(json: &BinaryJSON) -> Converted<Decimal> {
    json_to_decimal_reported(json, &mut Diagnostics::new(None))
}

pub(crate) fn json_to_decimal_reported(
    json: &BinaryJSON,
    diagnostics: &mut Diagnostics<'_, '_>,
) -> Converted<Decimal> {
    // Go ConvertJSONToDecimal applies HandleTruncate to the original
    // MyDecimal error, before a caller performs destination production.
    let (value, error) = match json.type_code() {
        JSON_TYPE_CODE_INT64 => (Decimal::from_int(json.as_i64().unwrap()), None),
        JSON_TYPE_CODE_UINT64 => (Decimal::from_uint(json.as_u64().unwrap()), None),
        JSON_TYPE_CODE_FLOAT64 => {
            let value = json.as_f64().unwrap();
            let (decimal, error) = crate::MyDecimal::from_float64(value);
            (
                Decimal::from_my_decimal(&decimal),
                error.map(|error| {
                    decimal_conversion_error(
                        error,
                        crate::format_float_g_shortest(value).as_bytes(),
                    )
                }),
            )
        }
        JSON_TYPE_CODE_STRING => {
            let bytes = json.as_string().unwrap();
            let (decimal, error) = crate::MyDecimal::from_string(bytes);
            (
                Decimal::from_my_decimal(&decimal),
                error.map(|error| decimal_conversion_error(error, bytes)),
            )
        }
        JSON_TYPE_CODE_LITERAL if json.value()[0] != JSON_LITERAL_NULL => (
            Decimal::from_int(i64::from(json.value()[0] != JSON_LITERAL_FALSE)),
            None,
        ),
        _ => (
            Decimal::from_int(0),
            Some(
                tidb_parser_types::parser_types_errors::ERR_TRUNCATED_WRONG_VALUE
                    .generate(crate::types_errors::truncated_wrong_value_text("DECIMAL", &json)),
            ),
        ),
    };
    let event = error.as_ref().map(|error| {
        if error.to_sql_error().code == 1690 {
            ScalarConversionEvent::Overflow(overflow(&json.to_string(), FieldTypeCode::NewDecimal))
        } else {
            ScalarConversionEvent::Truncated
        }
    });
    if let Some(error) = error {
        diagnostics.truncate(|| error);
    }
    Converted { value, event }
}

pub(crate) fn decimal_conversion_error(
    error: crate::DecimalError,
    input: &[u8],
) -> tidb_terror::TerrorError {
    match error {
        crate::DecimalError::Truncated => crate::types_errors::ERR_TRUNCATED.clone(),
        crate::DecimalError::Overflow => crate::types_errors::ERR_OVERFLOW.clone(),
        crate::DecimalError::BadNumber => crate::types_errors::ERR_BAD_NUMBER.clone(),
        crate::DecimalError::TruncatedWrongValue => {
            let input = &input[input
                .iter()
                .position(|byte| !matches!(byte, b' ' | b'\t'))
                .unwrap_or(0)..];
            let input = if matches!(input.first(), Some(b'+' | b'-')) {
                &input[1..]
            } else {
                input
            };
            tidb_parser_types::parser_types_errors::ERR_TRUNCATED_WRONG_VALUE.generate(crate::types_errors::truncated_wrong_value_text("DECIMAL", String::from_utf8_lossy(input)))
        }
    }
}

/// Typed replacement for Go `ToString(any)`.
pub enum ScalarStringValue<'a> {
    /// Boolean renders as `1` or `0`.
    Bool(bool),
    /// Signed integer.
    Int(i64),
    /// Unsigned integer.
    Uint(u64),
    /// Source float32 formatting.
    Float32(f32),
    /// Source float64 formatting.
    Float64(f64),
    /// UTF-8 string.
    String(&'a str),
    /// Raw byte string.
    Bytes(&'a [u8]),
    /// MySQL temporal.
    Time(Time),
    /// MySQL duration.
    Duration(MySqlDuration),
    /// Exact decimal.
    Decimal(&'a Decimal),
    /// Binary literal.
    BinaryLiteral(&'a BinaryLiteral),
    /// MySQL enum.
    Enum(&'a MysqlEnum),
    /// MySQL set.
    Set(&'a MysqlSet),
    /// Binary JSON.
    Json(&'a BinaryJSON),
}

/// `ToString`.
pub fn scalar_to_string(value: ScalarStringValue<'_>) -> Result<String, std::str::Utf8Error> {
    match value {
        ScalarStringValue::Bool(value) => Ok(if value { "1" } else { "0" }.to_owned()),
        ScalarStringValue::Int(value) => Ok(value.to_string()),
        ScalarStringValue::Uint(value) => Ok(value.to_string()),
        ScalarStringValue::Float32(value) => Ok(value.to_string()),
        ScalarStringValue::Float64(value) => Ok(value.to_string()),
        ScalarStringValue::String(value) => Ok(value.to_owned()),
        ScalarStringValue::Bytes(value) => std::str::from_utf8(value).map(str::to_owned),
        ScalarStringValue::Time(value) => Ok(value.to_string()),
        ScalarStringValue::Duration(value) => Ok(value.to_string()),
        ScalarStringValue::Decimal(value) => Ok(value.storage_string()),
        ScalarStringValue::BinaryLiteral(value) => {
            std::str::from_utf8(value.as_bytes()).map(str::to_owned)
        }
        ScalarStringValue::Enum(value) => value.name().as_utf8().map(str::to_owned),
        ScalarStringValue::Set(value) => value.name().as_utf8().map(str::to_owned),
        ScalarStringValue::Json(value) => Ok(value.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_integer_bounds_and_conversions() {
        assert_eq!(integer_unsigned_upper_bound(FieldTypeCode::Tiny), 255);
        assert_eq!(
            integer_unsigned_upper_bound(FieldTypeCode::Int24),
            16_777_215
        );
        assert_eq!(integer_signed_lower_bound(FieldTypeCode::Int24), -8_388_608);
        assert_eq!(integer_signed_upper_bound(FieldTypeCode::Int24), 8_388_607);

        assert_eq!(
            convert_float_to_int(1.5, i8::MIN.into(), i8::MAX.into(), FieldTypeCode::Tiny),
            Ok(2)
        );
        assert_eq!(
            convert_float_to_int(-1.5, i8::MIN.into(), i8::MAX.into(), FieldTypeCode::Tiny),
            Ok(-2)
        );
        assert_eq!(
            convert_int_to_int(256, 0, 255, FieldTypeCode::Tiny)
                .unwrap_err()
                .0,
            255
        );
        assert_eq!(
            convert_uint_to_int(u64::MAX, i64::MAX, FieldTypeCode::LongLong)
                .unwrap_err()
                .0,
            i64::MAX
        );
        assert_eq!(
            convert_int_to_uint(
                ConversionFlags::from_bits(0),
                -1,
                u64::MAX,
                FieldTypeCode::LongLong
            )
            .unwrap_err()
            .0,
            0
        );
    }

    #[test]
    #[should_panic(expected = "Float.SetFloat64(NaN)")]
    fn convert_float_to_uint_nan_panics_like_go() {
        let _ = convert_float_to_uint(
            ConversionFlags::from_bits(0),
            f64::NAN,
            u64::MAX,
            FieldTypeCode::LongLong,
        );
    }

    /// Source: `pkg/types/convert_test.go::TestConvertScientificNotation`.
    #[test]
    fn test_convert_scientific_notation() {
        for (input, expected) in [
            ("123.456e0", "123.456"),
            ("123.456e1", "1234.56"),
            ("123.456e3", "123456"),
            ("123.456e4", "1234560"),
            ("123.456e5", "12345600"),
            ("123.456e6", "123456000"),
            ("123.456e7", "1234560000"),
            ("123.456e-1", "12.3456"),
            ("123.456e-2", "1.23456"),
            ("123.456e-3", "0.123456"),
            ("123.456e-4", "0.0123456"),
            ("123.456e-5", "0.00123456"),
            ("123.456e-6", "0.000123456"),
            ("123.456e-7", "0.0000123456"),
        ] {
            assert_eq!(
                convert_scientific_notation(input).unwrap(),
                expected,
                "{input}"
            );
        }
        for input in ["123.456e-", "123.456e-7.5", "123.456e"] {
            assert!(convert_scientific_notation(input).is_err(), "{input}");
        }
    }

    #[test]
    fn convert_scientific_notation_supplemental_rows() {
        for (input, expected) in [(".12345E+5", "12345"), ("1E6", "1000000")] {
            assert_eq!(convert_scientific_notation(input).unwrap(), expected);
        }
    }

    /// Source: `pkg/types/convert_test.go::TestConvertDecimalStrToUint`.
    #[test]
    fn test_convert_decimal_str_to_uint() {
        for (input, expected) in [
            ("0.", 0),
            ("72.40", 72),
            ("072.40", 72),
            ("123.456e2", 12_346),
            ("123.456e-2", 1),
            ("072.50000000001", 73),
            (".5757", 1),
            (".12345E+4", 1_235),
            ("9223372036854775807.5", 9_223_372_036_854_775_808),
            ("9223372036854775807.4999", 9_223_372_036_854_775_807),
            ("18446744073709551614.55", u64::MAX),
            ("18446744073709551615.344", u64::MAX),
        ] {
            assert_eq!(
                convert_decimal_str_to_uint(input, u64::MAX, FieldTypeCode::LongLong).unwrap(),
                expected,
                "{input}"
            );
        }
        for (input, expected) in [
            ("18446744073709551615.544", u64::MAX),
            ("-111.111", 0),
            ("-10000000000000000000.0", 0),
        ] {
            assert_eq!(
                convert_decimal_str_to_uint(input, u64::MAX, FieldTypeCode::LongLong)
                    .unwrap_err()
                    .0,
                expected,
                "{input}"
            );
        }
        for input in ["-99.0", "-100.0"] {
            assert_eq!(
                convert_decimal_str_to_uint(input, u64::from(u8::MAX), FieldTypeCode::Tiny)
                    .unwrap_err()
                    .0,
                0,
                "{input}"
            );
        }
    }

    /// `pkg/types/convert_test.go:921` `TestGetValidFloat`, first table.
    #[test]
    fn test_get_valid_float() {
        for (input, expected, cast, truncated) in [
            ("-100", "-100", false, false),
            ("1abc", "1", false, true),
            ("-1-1", "-1", false, true),
            ("+1+1", "+1", false, true),
            ("123..34", "123.", false, true),
            ("123.23E-10", "123.23E-10", false, false),
            ("1.1e1.3", "1.1e1", false, true),
            ("11e1.3", "11e1", false, true),
            ("1.1e-13a", "1.1e-13", false, true),
            ("1.", "1.", false, false),
            (".1", ".1", false, false),
            ("", "0", false, true),
            ("", "0", true, false),
            ("123e+", "123", false, true),
            ("0-123", "0", false, true),
            ("9-3", "9", false, true),
            ("1001001\0\0\0", "1001001", false, false),
            ("5e", "5", false, false),
            ("+.e", "0", false, true),
            ("1e5e", "1e5", false, true),
            ("e", "0", false, true),
            ("e123", "0", false, true),
            ("e+", "0", false, true),
        ] {
            let actual = valid_float_prefix(input, cast);
            assert_eq!(actual.value(), expected, "{input:?}");
            assert_eq!(actual.truncated(), truncated, "{input:?}");
        }
        assert_source_float_string_to_integer_rows();
    }

    #[test]
    fn float_warning_input_truncates_at_nul_like_go() {
        assert_eq!(float_warning_input("\0 12"), "");
        assert_eq!(float_warning_input(" 12\0suffix "), "12");
        assert_eq!(float_warning_input(" 12abc "), "12abc");
        // Only a NUL byte that the scan reaches cuts the text.
        assert_eq!(float_warning_input("12x\0y"), "12x\0y");
        assert_eq!(float_warning_input("+\0y"), "");
    }

    /// `pkg/types/convert_test.go:843` `TestGetValidInt`, first table: the
    /// `Context` turns a truncation into a WARNING, so Go falls through to
    /// `floatStrToIntStr` and the answer is an integer prefix. `signed` in the
    /// Go row only selects which `strconv.Parse*` re-parses the prefix; both
    /// succeed for every row, so the obligation it carries is that the prefix
    /// is a parseable integer literal, asserted here directly.
    #[test]
    fn test_get_valid_int() {
        for (input, expected, signed, warned) in [
            ("100", "100", true, false),
            ("-100", "-100", true, false),
            ("9223372036854775808", "9223372036854775808", false, false),
            ("1abc", "1", true, true),
            ("-1-1", "-1", true, true),
            ("+1+1", "+1", true, true),
            ("123..34", "123", true, true),
            ("123.23E-10", "0", true, false),
            ("1.1e1.3", "11", true, true),
            ("11e1.3", "110", true, true),
            ("1.", "1", true, false),
            (".1", "0", true, false),
            ("", "0", true, true),
            ("123e+", "123", true, true),
            ("123de", "123", true, true),
        ] {
            let actual = valid_integer_prefix(input, false, true)
                .unwrap_or_else(|error| panic!("{input:?} must not error: {error:?}"));
            assert_eq!(actual.value, expected, "{input:?}");
            assert_eq!(
                actual.event == Some(ScalarConversionEvent::Truncated),
                warned,
                "{input:?}"
            );
            if signed {
                assert!(actual.value.parse::<i64>().is_ok(), "{input:?}");
            } else {
                assert!(actual.value.parse::<u64>().is_ok(), "{input:?}");
            }
        }
        assert_source_valid_integer_prefix_strict_rows();
    }

    /// `pkg/types/convert_test.go:889` `TestGetValidInt`, second table: the
    /// same inputs under `DefaultStmtFlags`, where a truncation IS the
    /// statement error. Go stops at the float prefix, so `"123..34"` answers
    /// `"123."` here and `"123"` above -- the reason the policy is a parameter
    /// of `valid_integer_prefix` rather than something its caller applies.
    ///
    /// The Rust helper keeps the source value boundary while representing the
    /// numeric error as a typed event. Caller-level tests separately verify
    /// that strict conversion keeps the unrounded float prefix and therefore
    /// reaches the BIGINT overflow path:
    ///
    /// | input       | strict result          | warning result |
    /// | ----------- | ---------------------- | -------------- |
    /// | `"123..34"` | `0`, overflow `"123."` | `123`, truncate |
    /// | `"1.1e1.3"` | `0`, overflow `"1.1e1"`| `11`, truncate  |
    fn assert_source_valid_integer_prefix_strict_rows() {
        for (input, expected, errored) in [
            ("100", "100", false),
            ("-100", "-100", false),
            ("1abc", "1", true),
            ("-1-1", "-1", true),
            ("+1+1", "+1", true),
            ("123..34", "123.", true),
            ("123.23E-10", "0", false),
            ("1.1e1.3", "1.1e1", true),
            ("11e1.3", "11e1", true),
            ("1.", "1", false),
            (".1", "0", false),
            ("", "0", true),
            ("123e+", "123", true),
            ("123de", "123", true),
        ] {
            match valid_integer_prefix(input, false, false) {
                Ok(prefix) => {
                    assert!(!errored, "{input:?} must error");
                    assert_eq!(prefix.value, expected, "{input:?}");
                    assert_eq!(prefix.event, None, "{input:?}");
                }
                Err((value, _)) => {
                    assert!(errored, "{input:?} must not error");
                    assert_eq!(value, expected, "{input:?}");
                }
            }
        }
    }

    #[test]
    fn test_get_valid_int_strict_and_warning_source_rows() {
        for (input, strict_value, warning_value) in [("123..34", 0, 123), ("1.1e1.3", 0, 11)] {
            let strict = str_to_int_with_truncate_policy(input, false, false);
            assert_eq!(strict.value, strict_value, "strict {input:?}");
            assert!(matches!(
                strict.event,
                Some(ScalarConversionEvent::Overflow(_))
            ));

            let warning = str_to_int_with_truncate_policy(input, false, true);
            assert_eq!(warning.value, warning_value, "warning {input:?}");
            assert_eq!(warning.event, Some(ScalarConversionEvent::Truncated));
        }

        for (input, expected, truncated) in [
            ("123abc", 123, true),
            ("-1-1", -1, true),
            ("  12  ", 12, false),
            ("", 0, true),
        ] {
            let strict = str_to_int_with_truncate_policy(input, false, false);
            assert_eq!(strict.value, expected, "{input:?}");
            assert_eq!(
                strict.event == Some(ScalarConversionEvent::Truncated),
                truncated,
                "{input:?}"
            );
        }

        let strict = str_to_uint_with_truncate_policy("123..34", false, false);
        assert_eq!(strict.value, 0);
        assert!(matches!(
            strict.event,
            Some(ScalarConversionEvent::Overflow(_))
        ));
        let warning = str_to_uint_with_truncate_policy("123..34", false, true);
        assert_eq!(warning.value, 123);
        assert_eq!(warning.event, Some(ScalarConversionEvent::Truncated));
    }

    /// `pkg/types/convert_test.go:828` `TestRoundIntStr`. Three rows, and all
    /// three take the all-nines carry that grows the string, including the
    /// signed forms where the carry must land after the sign byte.
    #[test]
    fn test_round_int_str() {
        for (integer, next_fraction_digit, expected) in [
            ("+999", b'5', "+1000"),
            ("999", b'5', "1000"),
            ("-999", b'5', "-1000"),
        ] {
            assert_eq!(
                round_integer_string(next_fraction_digit, integer),
                expected,
                "{integer}"
            );
        }
    }

    /// `pkg/types/convert_test.go:965` `TestGetValidFloat`, second table
    /// (`floatStrToIntStr`), including every saturating-exponent row.
    fn assert_source_float_string_to_integer_rows() {
        for (input, expected) in [
            ("1e5", "100000"),
            ("-123.45678e5", "-12345678"),
            ("+0.5", "1"),
            ("-0.5", "-1"),
            (".5e0", "1"),
            ("+.5e0", "+1"),
            ("-.5e0", "-1"),
            (".5", "1"),
            ("123.456789e5", "12345679"),
            ("123.456784e5", "12345678"),
            ("+999.9999e2", "+100000"),
        ] {
            assert_eq!(
                float_string_to_integer_string(input, input).unwrap(),
                expected,
                "{input}"
            );
        }
        for (input, expected) in [
            ("1e29223372036854775807", u64::MAX.to_string()),
            ("1e9223372036854775807", u64::MAX.to_string()),
            ("125e342", u64::MAX.to_string()),
            ("1e21", u64::MAX.to_string()),
            ("-1e29223372036854775807", i64::MIN.to_string()),
            ("-1e9223372036854775807", i64::MIN.to_string()),
        ] {
            assert_eq!(
                float_string_to_integer_string(input, input).unwrap_err().0,
                expected,
                "{input}"
            );
        }
    }

    /// `getValidIntPrefix`'s `isFuncCast` arm (`CAST(<string> AS
    /// SIGNED/UNSIGNED)`): the scan advances the valid length only on a DIGIT,
    /// so an operand whose accepted prefix is a bare sign has prefix `"0"`,
    /// value `0`, and a truncation event -- not a parse failure saturating to
    /// an `i64`/`u64` endpoint.
    #[test]
    fn function_cast_integer_prefix_needs_a_digit() {
        for (input, expected, truncated) in [
            ("-", 0, true),
            ("+", 0, true),
            ("-abc", 0, true),
            ("+-1", 0, true),
            ("", 0, true),
            ("12abc", 12, true),
            ("12", 12, false),
            ("-12", -12, false),
            ("  12  ", 12, false),
        ] {
            let actual = str_to_int(input, true);
            assert_eq!(actual.value, expected, "{input:?}");
            assert_eq!(
                actual.event == Some(ScalarConversionEvent::Truncated),
                truncated,
                "{input:?}"
            );
        }

        for (input, expected, truncated) in [
            ("-", 0, true),
            ("+", 0, true),
            ("+abc", 0, true),
            ("", 0, true),
            ("12abc", 12, true),
            ("12", 12, false),
            ("-000", 0, false),
        ] {
            let actual = str_to_uint(input, true);
            assert_eq!(actual.value, expected, "{input:?}");
            assert_eq!(
                actual.event == Some(ScalarConversionEvent::Truncated),
                truncated,
                "{input:?}"
            );
        }

        // Go `StrToUint`: only `-000*` is a valid unsigned negative, every
        // other negative prefix is `ErrOverflow` with value zero.
        let negative = str_to_uint("-12", true);
        assert_eq!(negative.value, 0);
        assert!(matches!(
            negative.event,
            Some(ScalarConversionEvent::Overflow(_))
        ));
    }

    /// Source: `pkg/types/convert_test.go::TestStrToNum`.
    #[test]
    fn test_str_to_num() {
        for (input, expected, truncated) in [
            ("0", 0, false),
            ("-1", -1, false),
            ("100", 100, false),
            ("65.0", 65, false),
            ("65.0", 65, false),
            ("", 0, true),
            ("", 0, true),
            ("xx", 0, true),
            ("xx", 0, true),
            ("11xx", 11, true),
            ("11xx", 11, true),
            ("xx11", 0, true),
        ] {
            let actual = str_to_int(input, false);
            assert_eq!(actual.value, expected, "{input:?}");
            assert_eq!(
                actual.event == Some(ScalarConversionEvent::Truncated),
                truncated,
                "{input:?}"
            );
        }

        for (input, expected, event_kind) in [
            ("0", Some(0), 0),
            ("", Some(0), 1),
            ("", Some(0), 1),
            // Go asserts only ErrOverflow for this row, not the value.
            ("-1", None, 2),
            ("100", Some(100), 0),
            ("+100", Some(100), 0),
            ("65.0", Some(65), 0),
            ("xx", Some(0), 1),
            ("11xx", Some(11), 1),
            ("xx11", Some(0), 1),
            ("-00", Some(0), 0),
        ] {
            let actual = str_to_uint(input, false);
            if let Some(expected) = expected {
                assert_eq!(actual.value, expected, "{input:?}");
            }
            match event_kind {
                0 => assert_eq!(actual.event, None, "{input:?}"),
                1 => assert_eq!(
                    actual.event,
                    Some(ScalarConversionEvent::Truncated),
                    "{input:?}"
                ),
                2 => assert!(
                    matches!(actual.event, Some(ScalarConversionEvent::Overflow(_))),
                    "{input:?}"
                ),
                _ => unreachable!(),
            }
        }

        for (input, expected, truncated) in [
            ("", 0.0, true),
            ("-1", -1.0, false),
            ("1.11", 1.11, false),
            ("1.11.00", 1.11, true),
            ("1.11.00", 1.11, true),
            ("xx", 0.0, true),
            ("0x00", 0.0, true),
            ("11.xx", 11.0, true),
            ("11.xx", 11.0, true),
            ("xx.11", 0.0, true),
            ("1e649", f64::MAX, true),
            ("1e649", f64::MAX, true),
            ("-1e649", -f64::MAX, true),
            ("-1e649", -f64::MAX, true),
        ] {
            let actual = str_to_float(input, false);
            assert_eq!(actual.value, expected, "{input:?}");
            assert_eq!(
                actual.event == Some(ScalarConversionEvent::Truncated),
                truncated,
                "{input:?}"
            );
        }

        // `testSelectUpdateDeleteEmptyStringError` repeats the empty input
        // under `TruncateAsWarning`. The scalar result still carries the
        // recoverable event; the statement context consumes it as a warning.
        assert_eq!(str_to_int("", false).value, 0);
        assert_eq!(str_to_uint("", false).value, 0);
        assert_eq!(str_to_float("", false).value, 0.0);
        for event in [
            str_to_int("", false).event,
            str_to_uint("", false).event,
            str_to_float("", false).event,
        ] {
            assert_eq!(event, Some(ScalarConversionEvent::Truncated));
        }
    }

    /// Source: `pkg/types/convert_test.go::TestNumberToDuration`.
    #[test]
    fn test_number_to_duration() {
        for (number, fsp, has_error, hour, minute, second) in [
            (20_171_222, 0, true, 0, 0, 0),
            (171_222, 0, false, 17, 12, 22),
            (20_171_222_020_005, 0, false, 2, 0, 5),
            (10_000_000_000, 0, true, 0, 0, 0),
            (171_222, 1, false, 17, 12, 22),
            (176_022, 1, true, 0, 0, 0),
            (8_391_222, 1, true, 0, 0, 0),
            (8_381_222, 0, false, 838, 12, 22),
            (1_001_222, 0, false, 100, 12, 22),
            (171_260, 1, true, 0, 0, 0),
        ] {
            let actual = number_to_duration(number, fsp).unwrap();
            assert_eq!(actual.event.is_some(), has_error, "{number} fsp={fsp}");
            if !has_error {
                assert_eq!(actual.value.hour(), hour, "{number} fsp={fsp}");
                assert_eq!(actual.value.minute(), minute, "{number} fsp={fsp}");
                assert_eq!(actual.value.second(), second, "{number} fsp={fsp}");
            }
        }

        let positive = number_to_duration(171_222, 0).unwrap().value;
        let negative = number_to_duration(-171_222, 0).unwrap().value;
        assert_eq!(positive.nanoseconds(), -negative.nanoseconds());
    }

    #[test]
    fn number_to_duration_supplemental_extremes() {
        // `i64::MIN` must not be negated before its range is ruled out.
        for (number, expected) in [(i64::MIN, "-838:59:59"), (i64::MAX, "838:59:59")] {
            let actual = number_to_duration(number, 0).unwrap();
            assert_eq!(actual.value.to_string(), expected, "{number}");
            assert!(actual.event.is_some(), "{number}");
        }
    }

    /// Source: `pkg/types/convert_test.go::TestStrToDuration`.
    #[test]
    fn test_str_to_duration() {
        for (input, fsp, is_duration) in [
            ("20190412120000", 4, false),
            ("20190101180000", 6, false),
            ("20190101180000", 1, false),
            ("20190101181234", 3, false),
            ("00:00:00.000000", 6, true),
            ("00:00:00", 0, true),
        ] {
            let actual = str_to_duration(input, fsp, &tidb_go_zoneinfo::Location::UTC).unwrap();
            assert_eq!(
                matches!(actual.value, DurationOrTime::Duration(_)),
                is_duration,
                "{input}"
            );
        }
    }

    /// Source: `pkg/types/convert_test.go::TestConvertJSONToInt`.
    #[test]
    fn test_convert_json_to_int() {
        for (input, expected, truncated) in [
            ("{}", 0, true),
            ("[]", 0, true),
            ("3", 3, false),
            ("-3", -3, false),
            ("4.5", 4, false),
            ("true", 1, false),
            ("false", 0, false),
            ("null", 0, true),
            ("\"hello\"", 0, true),
            ("\"123hello\"", 123, true),
            ("\"1234\"", 1234, false),
        ] {
            let json = BinaryJSON::parse(input).unwrap();
            let actual = json_to_int64(&json, false, ConversionFlags::from_bits(0));
            assert_eq!(actual.value, expected, "{input}");
            assert_eq!(actual.event.is_some(), truncated, "{input}");
        }
    }

    /// Source: `pkg/types/convert_test.go::TestConvertJSONToFloat`.
    #[test]
    fn test_convert_json_to_float() {
        for (input, expected, type_code, truncated) in [
            ("{}", 0.0, JSON_TYPE_CODE_OBJECT, true),
            ("[]", 0.0, JSON_TYPE_CODE_ARRAY, true),
            ("3", 3.0, JSON_TYPE_CODE_INT64, false),
            ("-3", -3.0, JSON_TYPE_CODE_INT64, false),
            (
                "9223372036854775808",
                9_223_372_036_854_775_808.0,
                JSON_TYPE_CODE_UINT64,
                false,
            ),
            ("4.5", 4.5, JSON_TYPE_CODE_FLOAT64, false),
            ("true", 1.0, JSON_TYPE_CODE_LITERAL, false),
            ("false", 0.0, JSON_TYPE_CODE_LITERAL, false),
            ("null", 0.0, JSON_TYPE_CODE_LITERAL, true),
            ("\"hello\"", 0.0, JSON_TYPE_CODE_STRING, true),
            ("\"123.456hello\"", 123.456, JSON_TYPE_CODE_STRING, true),
            ("\"1234\"", 1234.0, JSON_TYPE_CODE_STRING, false),
        ] {
            let json = BinaryJSON::parse(input).unwrap();
            assert_eq!(json.type_code(), type_code, "{input}");
            let actual = json_to_float(&json);
            assert_eq!(actual.value, expected, "{input}");
            assert_eq!(actual.event.is_some(), truncated, "{input}");
        }
    }

    /// Source: `pkg/types/convert_test.go::TestConvertJSONToDecimal`.
    #[test]
    fn test_convert_json_to_decimal() {
        for (input, expected, truncated) in [
            ("3", "3", false),
            ("-3", "-3", false),
            ("4.5", "4.5", false),
            ("\"1234\"", "1234", false),
            (
                "\"1234567890123456789012345678901234567890123456789012345\"",
                "1234567890123456789012345678901234567890123456789012345",
                false,
            ),
            ("true", "1", false),
            ("false", "0", false),
            ("null", "0", true),
        ] {
            let json = BinaryJSON::parse(input).unwrap();
            let actual = json_to_decimal(&json);
            assert_eq!(actual.value.to_string(), expected, "{input}");
            assert_eq!(actual.event.is_some(), truncated, "{input}");
        }
    }

    #[test]
    fn source_to_string_rows() {
        for (value, expected) in [
            (ScalarStringValue::String("0"), "0"),
            (ScalarStringValue::Bool(true), "1"),
            (ScalarStringValue::String("false"), "false"),
            (ScalarStringValue::Int(0), "0"),
            (ScalarStringValue::Uint(0), "0"),
            (ScalarStringValue::Float32(1.6), "1.6"),
            (ScalarStringValue::Float64(-0.6), "-0.6"),
        ] {
            assert_eq!(scalar_to_string(value).unwrap(), expected);
        }
        assert_eq!(
            scalar_to_string(ScalarStringValue::Bytes(&[1])).unwrap(),
            "\u{1}"
        );

        let mysql = BinaryLiteral::from_uint(0x004d_7953_514c, None);
        assert_eq!(
            scalar_to_string(ScalarStringValue::BinaryLiteral(&mysql)).unwrap(),
            "MySQL"
        );
        let time = crate::parse_time(
            "2011-11-10 11:11:11.999999",
            TimeType::Timestamp,
            6,
            false,
            true,
            false,
            &tidb_go_zoneinfo::Location::UTC,
        )
        .unwrap()
        .time;
        assert_eq!(
            scalar_to_string(ScalarStringValue::Time(time)).unwrap(),
            "2011-11-10 11:11:11.999999"
        );
        let duration = MySqlDuration::new(11, 11, 11, 999_999, 6).unwrap();
        assert_eq!(
            scalar_to_string(ScalarStringValue::Duration(duration)).unwrap(),
            "11:11:11.999999"
        );
        let decimal = Decimal::from_signed_literal("3.14159");
        assert_eq!(
            scalar_to_string(ScalarStringValue::Decimal(&decimal)).unwrap(),
            "3.14159"
        );
    }
}

#[cfg(test)]
mod decimal_from_text_source_rows {
    use super::*;

    /// Captured from Go in this checkout with a throwaway
    /// `MyDecimal.FromString` probe. The first row used to abort the process:
    /// the old `decimal_text` expanded the exponent into literal zeros, so
    /// `1e9223372036854775807` asked for a 9.2-exabyte `String`.
    #[test]
    fn source_from_string_exponent_rows() {
        let nines = "9".repeat(81);
        for (input, expected, event) in [
            ("1e9223372036854775807", nines.as_str(), "overflow"),
            ("1e2147483647", nines.as_str(), "overflow"),
            ("1e15", "1000000000000000", "exact"),
            ("1e-9223372036854775808", "0", "truncated"),
            ("1.5e3", "1500", "exact"),
            ("123abc", "123", "truncated"),
            ("1,999.00", "1", "truncated"),
        ] {
            let actual = decimal_from_text(input);
            assert_eq!(actual.value.to_string(), expected, "{input:?}");
            let kind = match actual.event {
                None => "exact",
                Some(ScalarConversionEvent::Truncated) => "truncated",
                Some(ScalarConversionEvent::Overflow(_)) => "overflow",
                Some(ScalarConversionEvent::RoundedToScale) => "rounded",
                Some(ScalarConversionEvent::TimestampInDSTTransition) => "timestamp-dst",
            };
            assert_eq!(kind, event, "{input:?}");
        }
        let negative = decimal_from_text("-1e9223372036854775807");
        assert_eq!(negative.value.to_string(), format!("-{nines}"));
    }

    /// `ConvertJSONToDecimal`'s string arm is Go's `FromString`, so it accepts
    /// a numeric prefix instead of collapsing the value to `0`.
    #[test]
    fn source_json_string_decimal_is_prefix_accepting() {
        for (literal, expected) in [
            (r#""123abc""#, "123"),
            (r#""1,999.00""#, "1"),
            (r#""12""#, "12"),
        ] {
            let json = BinaryJSON::parse(literal).unwrap();
            let actual = json_to_decimal(&json);
            assert_eq!(actual.value.to_string(), expected, "{literal:?}");
        }
    }
}
