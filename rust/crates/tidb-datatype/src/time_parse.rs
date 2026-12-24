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

//! Temporal string parsing, ported from Go `pkg/types`.

use std::ops::Range;

use chrono::{FixedOffset, TimeZone};
use smallvec::SmallVec;

use tidb_goruntime::go_unicode::trim_space;

use crate::mysql_time::{get_timezone_parts, TimezoneParts};
use crate::{
    check_fsp, core_time_from_datetime, get_frac_index, parse_frac, Converted,
    CoreTime, FieldTypeCode, ScalarConversionError, ScalarConversionEvent, Time,
    TimeError, TimeType, TimestampInterval,
};

/// Result metadata emitted while parsing a temporal literal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParsedTime {
    /// Parsed temporal value.
    pub time: Time,
    /// Whether TiDB would append a truncation warning.
    pub truncated: bool,
    /// Whether a TIMESTAMP wall clock fell in a DST gap and was adjusted to
    /// Go's closest valid transition boundary.
    pub dst_adjusted: bool,
}

/// Parsed `INTERVAL` value before it is applied to a date or duration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParsedInterval {
    /// Calendar years.
    pub years: i64,
    /// Calendar months.
    pub months: i64,
    /// Whole days.
    pub days: i64,
    /// Signed sub-day nanoseconds.
    pub nanoseconds: i64,
    /// Fractional-seconds precision.
    pub fsp: u8,
    /// Whether TiDB returns the value together with a truncation diagnostic.
    pub truncated: bool,
    /// Whether TiDB returns the value together with `ErrWrongValue`: the text
    /// has too many fields (the value is zero) or a field no int64 holds (the
    /// field is the nearest int64). A caller that ignores the error uses the
    /// value.
    pub invalid: bool,
}

/// A source return value paired with the error Go returns beside it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct TemporalOutcome<T> {
    pub(crate) value: T,
    pub(crate) error: Option<TimeError>,
}

impl<T> TemporalOutcome<T> {
    fn from_result(result: Result<T, TimeError>, fallback: T) -> Self {
        match result {
            Ok(value) => Self { value, error: None },
            Err(error) => Self {
                value: fallback,
                error: Some(error),
            },
        }
    }

    fn into_result(self) -> Result<T, TimeError> {
        match self.error {
            Some(error) => Err(error),
            None => Ok(self.value),
        }
    }
}

/// Go `isDigit`.
const fn is_digit(c: u8) -> bool {
    c.is_ascii_digit()
}

/// Go `isPunctuation`: an ASCII punctuation character (printable, non-alnum).
const fn is_punctuation(c: u8) -> bool {
    matches!(c, 0x21..=0x2F | 0x3A..=0x40 | 0x5B..=0x60 | 0x7B..=0x7E)
}

/// Go `isValidSeparator`: punctuation is a valid separator anywhere; space and
/// `T` (and the other ASCII whitespace) separate only between the date and time
/// (`prevParts == 2`); after five parts any non-digit ends the field.
const fn is_valid_separator(c: u8, prev_parts: usize) -> bool {
    if is_punctuation(c) {
        return true;
    }
    if prev_parts == 2 && matches!(c, b'T' | b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r') {
        return true;
    }
    prev_parts > 4 && !is_digit(c)
}

/// Go `types.ParseDateFormat`: splits a date/time literal into its numeric
/// fields, or returns `None` (Go's `nil`) when the literal does not begin with
/// a digit or contains an out-of-place non-digit.
///
/// The literal must start with a digit; punctuation separators are consumed
/// (including runs), a single space/`T` splits date from time, and the trailing
/// field is taken verbatim (so `"2011-11-11x"` yields `["2011","11","11x"]`,
/// exactly as Go leaves the last byte unexamined).
#[must_use]
pub fn parse_date_format(format: &(impl AsRef<[u8]> + ?Sized)) -> Option<Vec<&[u8]>> {
    let format = trim_space(format.as_ref());
    let mut parts = Vec::with_capacity(6);
    visit_date_format_parts(format, |part| {
        parts.push(&format[part]);
        true
    })
    .then_some(parts)
}

fn visit_date_format_parts(bytes: &[u8], mut visit: impl FnMut(Range<usize>) -> bool) -> bool {
    if !bytes.first().is_some_and(u8::is_ascii_digit) {
        return false;
    }

    let mut start = 0;
    let mut i = 1;
    let mut prev_parts = 0;
    // Go: `for i := 1; i < len(format)-1; i++` — the final byte is never
    // examined and always joins the trailing field.
    while i + 1 < bytes.len() {
        if is_digit(bytes[i]) {
            i += 1;
            continue;
        }
        if !is_valid_separator(bytes[i], prev_parts) || !visit(start..i) {
            return false;
        }
        i += 1;
        while i < bytes.len() && is_valid_separator(bytes[i], prev_parts) {
            i += 1;
        }
        start = i;
        prev_parts += 1;
    }
    visit(start..bytes.len())
}

fn with_uppercase_unit<T>(unit: &str, use_unit: impl FnOnce(&[u8]) -> T) -> T {
    // MINUTE_MICROSECOND and SECOND_MICROSECOND are the longest unit names.
    // Go uppercases one rune at a time. Each input rune takes up to four bytes.
    const MAX_UNIT_LEN: usize = b"MINUTE_MICROSECOND".len();
    if unit.len() > 4 * MAX_UNIT_LEN {
        return use_unit(b"");
    }
    let bytes = unit.as_bytes();
    // Short units often arrive in uppercase from the SQL parser.
    if bytes.len() <= 7
        && bytes
            .iter()
            .all(|byte| byte.is_ascii() && !byte.is_ascii_lowercase())
    {
        return use_unit(bytes);
    }
    if !bytes.is_ascii() {
        return use_unit(tidb_mysql::to_uppercase(unit).as_bytes());
    }
    let mut buffer = [0; MAX_UNIT_LEN];
    let Some(uppercase) = buffer.get_mut(..unit.len()) else {
        return use_unit(b"");
    };
    uppercase.copy_from_slice(bytes);
    uppercase.make_ascii_uppercase();
    use_unit(uppercase)
}

/// Returns whether the interval unit contains a clock component.
pub fn is_clock_unit(unit: &str) -> bool {
    with_uppercase_unit(unit, |unit| {
        matches!(
            unit,
            b"MICROSECOND"
                | b"SECOND"
                | b"MINUTE"
                | b"HOUR"
                | b"SECOND_MICROSECOND"
                | b"MINUTE_MICROSECOND"
                | b"HOUR_MICROSECOND"
                | b"DAY_MICROSECOND"
                | b"MINUTE_SECOND"
                | b"HOUR_SECOND"
                | b"DAY_SECOND"
                | b"HOUR_MINUTE"
                | b"DAY_MINUTE"
                | b"DAY_HOUR"
        )
    })
}

/// Returns whether the interval unit contains a calendar component.
pub fn is_date_unit(unit: &str) -> bool {
    with_uppercase_unit(unit, |unit| {
        matches!(
            unit,
            b"DAY"
                | b"WEEK"
                | b"MONTH"
                | b"QUARTER"
                | b"YEAR"
                | b"DAY_MICROSECOND"
                | b"DAY_SECOND"
                | b"DAY_MINUTE"
                | b"DAY_HOUR"
                | b"YEAR_MONTH"
        )
    })
}

/// Returns whether the interval unit contains microseconds.
pub fn is_microsecond_unit(unit: &str) -> bool {
    with_uppercase_unit(unit, |unit| {
        matches!(
            unit,
            b"MICROSECOND"
                | b"SECOND_MICROSECOND"
                | b"MINUTE_MICROSECOND"
                | b"HOUR_MICROSECOND"
                | b"DAY_MICROSECOND"
        )
    })
}

/// Returns whether the accepted literal shape can contain only a date.
pub fn is_date_format(format: impl AsRef<[u8]>) -> bool {
    let format = trim_space(format.as_ref());
    let mut count = 0;
    if !visit_date_format_parts(format, |_| {
        count += 1;
        count <= 3
    }) {
        return false;
    }
    match count {
        1 => matches!(format.len(), 5 | 6 | 8),
        3 => true,
        _ => false,
    }
}

/// Parses MySQL's one-, two-, or four-digit YEAR representation.
pub fn parse_year(input: &str) -> Result<i16, TimeError> {
    let year = input.parse::<i64>().map_err(|_| TimeError::InvalidDate)?;
    if !matches!(input.len(), 1 | 2 | 4) {
        return Err(TimeError::InvalidDate);
    }
    i16::try_from(adjust_year(year, true)?).map_err(|_| TimeError::OutOfRange("year"))
}

/// Applies MySQL's two-digit YEAR window and validates the YEAR domain.
pub fn adjust_year(year: i64, adjust_zero: bool) -> Result<i64, TimeError> {
    let converted = adjust_year_with_event(year, adjust_zero);
    if converted.event.is_some() {
        return Err(TimeError::OutOfRange("year"));
    }
    Ok(converted.value)
}

pub(crate) fn adjust_year_with_event(year: i64, adjust_zero: bool) -> Converted<i64> {
    if year == 0 && !adjust_zero {
        return Converted {
            value: 0,
            event: None,
        };
    }
    let adjusted = match year {
        0..=69 => 2000 + year,
        70..=99 => 1900 + year,
        _ => year,
    };
    let value = if adjusted < 0 {
        0
    } else {
        adjusted.clamp(1901, 2155)
    };
    Converted {
        value,
        event: (value != adjusted).then(|| {
            ScalarConversionEvent::Overflow(ScalarConversionError::Overflow {
                value: year.to_string(),
                target: FieldTypeCode::Year,
            })
        }),
    }
}

/// Converts a MySQL day number to a DATE.
#[must_use]
pub fn time_from_days(day_number: i64) -> Time {
    let (year, month, day) = crate::get_date_from_daynr(day_number as u64);
    let core = CoreTime::from_date(year as u16, month as u8, day as u8, 0, 0, 0, 0);
    Time::new(core, TimeType::Date, 0).expect("zero FSP is valid")
}

/// Converts a YEAR value to TiDB's temporal representation.
pub fn parse_time_from_year(year: i64) -> Result<Time, TimeError> {
    if year == 0 {
        return Time::new(CoreTime::default(), TimeType::Date, 0);
    }
    // Go `CoreTime.setYear` keeps 14 bits.
    Time::new(
        CoreTime::from_date((year & 0x3fff) as u16, 0, 0, 0, 0, 0, 0),
        TimeType::DateTime,
        0,
    )
}

/// Applies TiDB's string-named `TIMESTAMPDIFF` unit.
pub fn timestamp_diff(unit: &str, start: Time, end: Time) -> Result<i64, TimeError> {
    let interval = match unit.to_ascii_uppercase().as_str() {
        "YEAR" => TimestampInterval::Year,
        "QUARTER" => TimestampInterval::Quarter,
        "MONTH" => TimestampInterval::Month,
        "WEEK" => TimestampInterval::Week,
        "DAY" => TimestampInterval::Day,
        "HOUR" => TimestampInterval::Hour,
        "MINUTE" => TimestampInterval::Minute,
        "SECOND" => TimestampInterval::Second,
        "MICROSECOND" => TimestampInterval::Microsecond,
        _ => return Err(TimeError::InvalidUnit(unit.to_owned())),
    };
    Ok(start.core_time().timestamp_diff(end.core_time(), interval))
}

/// Extracts the integer representation for a datetime interval unit.
pub fn extract_datetime_num(time: Time, unit: &str) -> Result<i64, TimeError> {
    extract_datetime_num_with_error(time, unit).into_result()
}

pub(crate) fn extract_datetime_num_with_error(time: Time, unit: &str) -> TemporalOutcome<i64> {
    with_uppercase_unit(unit, |uppercase| {
        let core = time.core_time();
        let hour = i64::from(core.hour());
        let minute = i64::from(core.minute());
        let second = i64::from(core.second());
        let day = i64::from(core.day());
        let value = match uppercase {
            b"DAY" => day,
            b"WEEK" => i64::from(core.week(0)),
            b"MONTH" => i64::from(core.month()),
            b"QUARTER" => (i64::from(core.month()) + 2) / 3,
            b"YEAR" => i64::from(core.year()),
            b"DAY_MICROSECOND" => {
                (day * 1_000_000 + hour * 10_000 + minute * 100 + second) * 1_000_000
                    + i64::from(core.microsecond())
            }
            b"DAY_SECOND" => day * 1_000_000 + hour * 10_000 + minute * 100 + second,
            b"DAY_MINUTE" => day * 10_000 + hour * 100 + minute,
            b"DAY_HOUR" => day * 100 + hour,
            b"YEAR_MONTH" => i64::from(core.year()) * 100 + i64::from(core.month()),
            _ => {
                return TemporalOutcome {
                    value: 0,
                    error: Some(TimeError::InvalidUnit(unit.to_owned())),
                };
            }
        };
        TemporalOutcome { value, error: None }
    })
}

/// Extracts the integer representation for a duration interval unit.
pub fn extract_duration_num(duration: crate::MySqlDuration, unit: &str) -> Result<i64, TimeError> {
    extract_duration_num_with_error(duration, unit).into_result()
}

pub(crate) fn extract_duration_num_with_error(
    duration: crate::MySqlDuration,
    unit: &str,
) -> TemporalOutcome<i64> {
    with_uppercase_unit(unit, |uppercase| {
        let hour = duration.hour();
        let minute = duration.minute();
        let second = duration.second();
        let microsecond = duration.microsecond();
        let mut value = match uppercase {
            b"MICROSECOND" => microsecond,
            b"SECOND" => second,
            b"MINUTE" => minute,
            b"HOUR" => hour,
            b"SECOND_MICROSECOND" => second * 1_000_000 + microsecond,
            b"MINUTE_MICROSECOND" => minute * 100_000_000 + second * 1_000_000 + microsecond,
            b"MINUTE_SECOND" => minute * 100 + second,
            b"HOUR_MICROSECOND" => {
                hour * 10_000_000_000 + minute * 100_000_000 + second * 1_000_000 + microsecond
            }
            b"HOUR_SECOND" | b"DAY_SECOND" => hour * 10_000 + minute * 100 + second,
            b"HOUR_MINUTE" | b"DAY_MINUTE" => hour * 100 + minute,
            b"DAY_MICROSECOND" => (hour * 10_000 + minute * 100 + second) * 1_000_000 + microsecond,
            b"DAY_HOUR" => hour,
            _ => {
                return TemporalOutcome {
                    value: 0,
                    error: Some(TimeError::InvalidUnit(unit.to_owned())),
                };
            }
        };
        if duration.nanoseconds() < 0 {
            value = -value;
        }
        TemporalOutcome { value, error: None }
    })
}

/// Parses a MySQL interval literal into calendar and sub-day components.
pub fn parse_duration_value(unit: &str, format: &str) -> Result<ParsedInterval, TimeError> {
    parse_interval_value(unit, format, false)
}

fn parse_interval_value(
    unit: &str,
    format: &str,
    normalize_second: bool,
) -> Result<ParsedInterval, TimeError> {
    with_uppercase_unit(unit, |uppercase| match uppercase {
        b"MICROSECOND" | b"SECOND" | b"MINUTE" | b"HOUR" | b"DAY" | b"WEEK" | b"MONTH"
        | b"QUARTER" | b"YEAR" => {
            // Go's extractor uppercases the unit before checking for fractional SECOND.
            let allows_fraction = uppercase == b"SECOND" && (normalize_second || unit == "SECOND");
            parse_single_interval(uppercase, format, allows_fraction)
        }
        b"SECOND_MICROSECOND" => parse_composite_interval(format, 6, 2),
        b"MINUTE_MICROSECOND" => parse_composite_interval(format, 6, 3),
        b"MINUTE_SECOND" => parse_composite_interval(format, 5, 2),
        b"HOUR_MICROSECOND" => parse_composite_interval(format, 6, 4),
        b"HOUR_SECOND" => parse_composite_interval(format, 5, 3),
        b"HOUR_MINUTE" => parse_composite_interval(format, 4, 2),
        b"DAY_MICROSECOND" => parse_composite_interval(format, 6, 5),
        b"DAY_SECOND" => parse_composite_interval(format, 5, 4),
        b"DAY_MINUTE" => parse_composite_interval(format, 4, 3),
        b"DAY_HOUR" => parse_composite_interval(format, 3, 2),
        b"YEAR_MONTH" => parse_composite_interval(format, 1, 2),
        _ => Err(TimeError::InvalidUnit(unit.to_ascii_uppercase())),
    })
}

/// Parses a MySQL interval and validates that it fits the TIME domain.
pub fn extract_duration_value(unit: &str, format: &str) -> Result<crate::MySqlDuration, TimeError> {
    let parsed = parse_interval_value(unit, format, true)?;
    // Go `parseSingleTimeValue`'s strict checks come before its parse error.
    // Its MICROSECOND bound is `TimeMaxValueSeconds * 1000`, as written there.
    let single_out_of_range = with_uppercase_unit(unit, |unit| {
        unit == b"MICROSECOND"
            && parsed.days.wrapping_mul(86_400_000_000).wrapping_add(parsed.nanoseconds / 1_000).unsigned_abs()
                > 3_020_399_000
    });
    if single_out_of_range {
        return Err(TimeError::OutOfRange("time"));
    }
    if parsed.invalid {
        return Err(TimeError::InvalidDate);
    }
    if parsed.truncated {
        return Err(TimeError::Truncated);
    }
    if parsed.years != 0 {
        return Err(TimeError::OutOfRange("time"));
    }
    let total_days = parsed
        .days
        .checked_add(parsed.months.saturating_mul(30))
        .ok_or(TimeError::OutOfRange("time"))?;
    let total = total_days
        .checked_mul(86_400_000_000_000)
        .and_then(|days| days.checked_add(parsed.nanoseconds))
        .ok_or(TimeError::OutOfRange("time"))?;
    if unit.eq_ignore_ascii_case("YEAR_MONTH") || total.unsigned_abs() > 3_020_399_999_999_999 {
        return Err(TimeError::OutOfRange("time"));
    }
    crate::MySqlDuration::from_nanoseconds(total, i64::from(parsed.fsp))
        .map_err(TimeError::InvalidFsp)
}

fn parse_single_interval(
    unit: &[u8],
    format: &str,
    allows_fraction: bool,
) -> Result<ParsedInterval, TimeError> {
    let format = format.trim();
    let (integer_text, fraction_text) = format.split_once('.').unwrap_or((format, ""));
    let (integer, invalid) = parse_int_saturating(integer_text);
    let sign = if format.starts_with('-') { -1 } else { 1 };
    let mut fraction = 0;
    let mut fraction_len = 0;
    for digit in fraction_text.bytes().take(6).take_while(u8::is_ascii_digit) {
        fraction = fraction * 10 + i64::from(digit - b'0');
        fraction_len += 1;
    }
    fraction *= sign * [1_000_000, 100_000, 10_000, 1_000, 100, 10, 1][fraction_len];
    let rounded = integer.wrapping_add(if fraction.unsigned_abs() >= 500_000 { sign } else { 0 });
    let truncated = !fraction_text.is_empty() && !allows_fraction;
    let mut parsed = ParsedInterval {
        years: 0,
        months: 0,
        days: 0,
        nanoseconds: 0,
        fsp: 0,
        // Go keeps the first error, and a bad integer comes first.
        truncated: truncated && !invalid,
        invalid,
    };
    match unit {
        b"MICROSECOND" => {
            parsed.days = rounded / 86_400_000_000;
            parsed.nanoseconds = rounded % 86_400_000_000 * 1_000;
            parsed.fsp = 6;
        }
        b"SECOND" => {
            parsed.days = integer / 86_400;
            parsed.nanoseconds = integer % 86_400 * 1_000_000_000 + fraction * 1_000;
            parsed.fsp = fraction_len as u8;
        }
        b"MINUTE" => {
            parsed.days = rounded / 1_440;
            parsed.nanoseconds = rounded % 1_440 * 60_000_000_000;
        }
        b"HOUR" => {
            parsed.days = rounded / 24;
            parsed.nanoseconds = rounded % 24 * 3_600_000_000_000;
        }
        b"DAY" => parsed.days = rounded,
        b"WEEK" => parsed.days = rounded.wrapping_mul(7),
        b"MONTH" => parsed.months = rounded,
        b"QUARTER" => parsed.months = rounded.wrapping_mul(3),
        b"YEAR" => parsed.years = rounded,
        _ => unreachable!("single interval unit was matched by caller"),
    }
    Ok(parsed)
}

fn parse_composite_interval(
    format: &str,
    final_index: usize,
    maximum_fields: usize,
) -> Result<ParsedInterval, TimeError> {
    let negative = format.trim_start().starts_with('-');
    let matches = numeric_fields_in_text(format);
    if matches.len() > maximum_fields {
        return Ok(ParsedInterval {
            years: 0,
            months: 0,
            days: 0,
            nanoseconds: 0,
            fsp: 0,
            truncated: false,
            invalid: true,
        });
    }
    let mut invalid = false;
    let mut fields = [0_i64; 7];
    let mut index = final_index;
    for value in matches.iter().rev() {
        let (parsed, bad) = parse_signed(negative, value);
        invalid |= bad;
        fields[index] = parsed;
        if index == 0 {
            break;
        }
        index -= 1;
    }
    if final_index == 6 {
        let mut value = matches.last().copied().unwrap_or("0").to_owned();
        while value.len() < 6 {
            value.push('0');
        }
        let (value, bad) = parse_signed(negative, &value);
        invalid |= bad;
        fields[6] = value;
    }
    let seconds = fields[3]
        .wrapping_mul(3_600)
        .wrapping_add(fields[4].wrapping_mul(60))
        .wrapping_add(fields[5]);
    Ok(ParsedInterval {
        years: fields[0],
        months: fields[1],
        days: fields[2].wrapping_add(seconds / 86_400),
        nanoseconds: (seconds % 86_400 * 1_000_000_000).wrapping_add(fields[6].wrapping_mul(1_000)),
        fsp: if final_index == 6 { 6 } else { 0 },
        truncated: false,
        invalid,
    })
}

/// Go `strconv.ParseInt(text, 10, 64)`: the value it returns, and whether it
/// returns an error beside it (the nearest int64 out of range, else 0).
fn parse_int_saturating(text: &str) -> (i64, bool) {
    match text.parse::<i64>() {
        Ok(value) => (value, false),
        Err(error) => (
            match error.kind() {
                std::num::IntErrorKind::PosOverflow => i64::MAX,
                std::num::IntErrorKind::NegOverflow => i64::MIN,
                _ => 0,
            },
            true,
        ),
    }
}

/// Go puts the sign before the digits, so the smallest integer is a value.
fn parse_signed(negative: bool, digits: &str) -> (i64, bool) {
    if negative {
        parse_int_saturating(&format!("-{digits}"))
    } else {
        parse_int_saturating(digits)
    }
}

fn numeric_fields_in_text(input: &str) -> Vec<&str> {
    let mut fields = Vec::new();
    let mut start = None;
    for (index, byte) in input.bytes().enumerate() {
        if byte.is_ascii_digit() {
            start.get_or_insert(index);
        } else if let Some(start) = start.take() {
            fields.push(&input[start..index]);
        }
    }
    if let Some(start) = start {
        fields.push(&input[start..]);
    }
    fields
}

/// Parses TiDB's accepted DATE, DATETIME, and TIMESTAMP string forms.
pub fn parse_time<TZ: TimeZone>(
    input: impl AsRef<[u8]>,
    kind: TimeType,
    fsp: i64,
    is_float: bool,
    allow_zero_in_date: bool,
    allow_invalid_date: bool,
    timezone: &TZ,
) -> Result<ParsedTime, TimeError> {
    parse_time_with_flags(
        input,
        kind,
        fsp,
        is_float,
        crate::STRICT_FLAGS
            .with_ignore_zero_date_err(true)
            .with_ignore_zero_in_date_err(allow_zero_in_date)
            .with_ignore_invalid_date_err(allow_invalid_date),
        timezone,
    )
}

/// Parses a temporal value with the caller's Go conversion flags.
/// Float strings apply the numeric zero-date policy before applying the fraction.
pub fn parse_time_with_flags<TZ: TimeZone>(
    input: impl AsRef<[u8]>,
    kind: TimeType,
    fsp: i64,
    is_float: bool,
    flags: crate::ConversionFlags,
    timezone: &TZ,
) -> Result<ParsedTime, TimeError> {
    let input = input.as_ref();
    let allow_zero_in_date = flags.ignore_zero_in_date_err();
    let allow_invalid_date = flags.ignore_invalid_date_err();
    if is_float && input.starts_with(b"0.0") {
        return Ok(ParsedTime {
            time: Time::new(CoreTime::default(), kind, 0)?,
            truncated: false,
            dst_adjusted: false,
        });
    }
    let fsp = check_fsp(fsp).map_err(TimeError::InvalidFsp)?;
    let (core, truncated) = parse_datetime_core(input, fsp, is_float, flags, timezone)?;
    let mut time = Time::new(core, kind, fsp)?;
    let mut dst_adjusted = false;
    match time.validate(allow_zero_in_date, allow_invalid_date, timezone) {
        Ok(()) => {}
        // Go's parseTime keeps the adjusted value beside
        // ErrTimestampInDSTTransition; carry both, so expression and write
        // callers can apply their own policy.
        Err(TimeError::TimestampInDSTTransition(adjusted)) => {
            time.set_core_time(adjusted);
            dst_adjusted = true;
        }
        Err(error) => return Err(error),
    }
    Ok(ParsedTime {
        time,
        truncated,
        dst_adjusted,
    })
}

/// Whether Go's `parseDatetime` warns that it cut `input`, for a call of
/// [`parse_time_with_flags`] that failed afterwards.
#[cold]
pub fn truncates_datetime<TZ: TimeZone>(
    input: &[u8],
    is_float: bool,
    flags: crate::ConversionFlags,
    timezone: &TZ,
) -> bool {
    match parse_datetime_fields(input, 0, is_float, flags, timezone) {
        Ok(fields) => fields.truncated,
        Err(_) => datetime_parts(input, is_float).3,
    }
}

/// The text of the `ErrWrongValue` Go's `ParseTime` refuses `input` with, for
/// a call of [`parse_time_with_flags`] that failed: the part that is wrong
/// where the fields were read, and the whole input where they were not.
#[cold]
pub fn parse_time_error_text<TZ: TimeZone>(
    input: impl AsRef<[u8]>,
    kind: TimeType,
    fsp: i64,
    is_float: bool,
    flags: crate::ConversionFlags,
    timezone: &TZ,
) -> String {
    use crate::types_errors::wrong_value_text;
    let input = input.as_ref();
    let shown = String::from_utf8_lossy(input);
    let Ok(fields) = parse_datetime_fields(input, fsp, is_float, flags, timezone) else {
        // Go `parseDatetime`: only a digit string of an unknown length is a
        // wrong "time".
        let (parts, ..) = datetime_parts(input, is_float);
        let unknown_length = !is_float && parts.len() == 1 && !matches!(parts[0].len(), 5..=12 | 14);
        return wrong_value_text(if unknown_length { "time" } else { "datetime" }, shown);
    };
    let core = match fields.instant(timezone) {
        Ok(core) => core,
        // Go `CoreTime.GoTime` names the fields that are no instant.
        Err(TimeError::Conversion(_)) => return wrong_value_text("time", fields.core),
        Err(_) => return wrong_value_text("datetime", shown),
    };
    check_error_text(core, kind, flags)
}

/// The same for Go's `ParseTimeFromNum`, for a call of
/// [`parse_time_from_num`] that failed.
#[cold]
pub fn parse_time_num_error_text<TZ: TimeZone>(
    number: i64,
    kind: TimeType,
    flags: crate::ConversionFlags,
    timezone: &TZ,
) -> String {
    let Ok(time) = numeric_datetime(number) else {
        return crate::types_errors::wrong_value_text("time", number);
    };
    // `getTime` checks the fields as a DATETIME before the target's own check.
    let datetime = time.validate(flags.ignore_zero_in_date_err(), flags.ignore_invalid_date_err(), timezone);
    let kind = if datetime.is_err() { TimeType::DateTime } else { kind };
    check_error_text(time.core_time(), kind, flags)
}

/// The DATETIME fields of `number`, unchecked.
fn numeric_datetime(number: i64) -> Result<Time, TimeError> {
    let (normalized, _) = normalize_numeric_datetime(number)?;
    let [year, month, day, hour, minute, second] = numeric_fields(normalized);
    Time::from_date_checked(year, month, day, hour, minute, second, 0, TimeType::DateTime, 0)
}

/// How Go's `ErrTimestampInDSTTransition` names the clock of `number`:
/// `ParseTimeFromNum` has only the parsed fields at hand.
#[cold]
pub fn numeric_dst_clock_text(number: i64) -> String {
    numeric_datetime(number).map_or_else(|_| number.to_string(), |time| time.core_time().to_string())
}

/// The text of the `ErrWrongValue` Go's `Time.Check` refuses `core` with.
fn check_error_text(core: CoreTime, kind: TimeType, flags: crate::ConversionFlags) -> String {
    use crate::types_errors::wrong_value_text;
    let (year, month, day) = (core.year(), core.month(), core.day());
    if kind == TimeType::Timestamp || year > 9999 {
        // `checkTimestampType` and `checkDateRange` print the fields.
        return wrong_value_text("time", core);
    }
    if (year, month, day) != (0, 0, 0) {
        if !flags.ignore_zero_in_date_err() && (month == 0 || day == 0) {
            return wrong_value_text("datetime", format_args!("{year:04}-{month:02}-{day:02}"));
        }
        let last_day = match month {
            1..=12 if !flags.ignore_invalid_date_err() => crate::get_last_day(year, month),
            _ => 31,
        };
        if month > 12 || day > last_day {
            return wrong_value_text("datetime", format_args!("{year}-{month}-{day}"));
        }
    }
    let clock = [(core.hour(), 24), (core.minute(), 60), (core.second(), 60)];
    match clock.into_iter().find(|(value, limit)| value >= limit) {
        Some((value, _)) => wrong_value_text("time", value),
        None => wrong_value_text("time", core),
    }
}

/// Parses a DATETIME using the fractional precision present in the literal.
pub fn parse_datetime<TZ: TimeZone>(
    input: impl AsRef<[u8]>,
    timezone: &TZ,
    allow_zero_in_date: bool,
    allow_invalid_date: bool,
) -> Result<ParsedTime, TimeError> {
    let input = input.as_ref();
    parse_time(
        input,
        TimeType::DateTime,
        i64::from(crate::get_fsp(input)),
        false,
        allow_zero_in_date,
        allow_invalid_date,
        timezone,
    )
}

/// The fields Go's `parseDatetime` reads, before the fraction's carry and the
/// input's own timezone move them.
struct DatetimeFields<'a> {
    core: CoreTime,
    carry: bool,
    timezone_suffix: Option<TimezoneParts<'a>>,
    hhmmss: bool,
    truncated: bool,
}

fn parse_datetime_core<TZ: TimeZone>(
    input: &[u8],
    fsp: i64,
    is_float: bool,
    flags: crate::ConversionFlags,
    timezone: &TZ,
) -> Result<(CoreTime, bool), TimeError> {
    let fields = parse_datetime_fields(input, fsp, is_float, flags, timezone)?;
    Ok((fields.instant(timezone)?, fields.truncated))
}

fn parse_datetime_fields<'a, TZ: TimeZone>(
    input: &'a [u8],
    fsp: i64,
    is_float: bool,
    flags: crate::ConversionFlags,
    timezone: &TZ,
) -> Result<DatetimeFields<'a>, TimeError> {
    let (parts, fraction, timezone_suffix, mut truncated) = datetime_parts(input, is_float);

    let mut fields = [0_i32; 6];
    let hhmmss;
    match parts.len() {
        0 => return Err(TimeError::InvalidDate),
        1 if is_float => {
            let number = parse_digits::<i64>(parts[0]).ok_or(TimeError::InvalidDate)?;
            let numeric = parse_time_from_num(
                number,
                TimeType::DateTime,
                0,
                flags.ignore_zero_in_date_err(),
                flags.ignore_invalid_date_err(),
                flags.ignore_zero_date_err(),
                timezone,
            )?;
            let core = numeric.time.core_time();
            fields = [
                core.year(),
                i32::from(core.month()),
                i32::from(core.day()),
                i32::from(core.hour()),
                i32::from(core.minute()),
                i32::from(core.second()),
            ];
            let length = parts[0].len();
            hhmmss = parts[0] == b"0" || (9..=14).contains(&length);
        }
        1 => {
            let compact = parts[0];
            parse_compact(compact, &mut fields)?;
            let length = compact.len();
            hhmmss = matches!(length, 11 | 12 | 14);
            if matches!(length, 5 | 6 | 8) && !is_float {
                parse_compact_clock(fraction, &mut fields[3..]);
                truncated |= fraction.len() > 6;
            } else if matches!(length, 9 | 10) {
                fields[5] = parse_prefix(fraction, 2).unwrap_or(0);
                truncated |= fraction.len() > 2;
            }
        }
        2 => return Err(TimeError::InvalidDate),
        3..=6 => {
            for (field, part) in fields.iter_mut().zip(&parts) {
                *field = scan_time_arg(part)?;
            }
            hhmmss = parts.len() == 6;
        }
        _ => {
            truncated = true;
            for (field, part) in fields.iter_mut().zip(parts.iter().take(6)) {
                *field = scan_time_arg(part)?;
            }
            hhmmss = true;
        }
    }

    if !is_float && parts[0].len() <= 2 {
        let all_zero = fields.iter().all(|field| *field == 0) && fraction.is_empty();
        if !all_zero {
            fields[0] = adjust_two_digit_year(fields[0]);
        }
    }

    let (microsecond, overflow) = if hhmmss {
        parse_frac(fraction, fsp).map_err(TimeError::InvalidFsp)?
    } else {
        (0, false)
    };
    Ok(DatetimeFields {
        core: checked_core(fields, microsecond)?,
        carry: overflow,
        timezone_suffix,
        hhmmss,
        truncated,
    })
}

impl DatetimeFields<'_> {
    fn instant<TZ: TimeZone>(&self, timezone: &TZ) -> Result<CoreTime, TimeError> {
        let mut core = self.core;
        if self.carry {
            // Go: `t1, err := tmp.GoTime(ctx.Location()); tmp = FromGoTime(t1.Add(gotime.Second))`
            // (pkg/types/time.go::parseDatetime). The fractional carry is applied
            // to the INSTANT in the session zone, not to the calendar fields, so
            // when it crosses a DST transition the wall clock moves by the offset
            // change as well: `"20110313015959.999999"` at fsp=0 parses to
            // `2011-03-13 02:00:00` under UTC but `2011-03-13 03:00:00` under
            // America/Los_Angeles. Field arithmetic silently produced the UTC
            // answer for every session.
            let carried = core.to_datetime(timezone)? + chrono::Duration::seconds(1);
            core = core_time_from_datetime(timezone.from_utc_datetime(&carried.naive_utc()));
        }

        if let Some(suffix) = &self.timezone_suffix {
            if !self.hhmmss {
                return Err(TimeError::InvalidDate);
            }
            let hour = suffix
                .hour
                .unwrap_or("0")
                .parse::<i32>()
                .map_err(|_| TimeError::InvalidDate)?;
            let minute = suffix
                .minute
                .unwrap_or("0")
                .parse::<i32>()
                .map_err(|_| TimeError::InvalidDate)?;
            if hour > 14
                || minute > 59
                || (hour == 14 && minute != 0)
                || (suffix.sign == Some('-') && hour == 0 && minute == 0)
            {
                return Err(TimeError::InvalidDate);
            }
            let mut offset = hour * 3_600 + minute * 60;
            if suffix.sign == Some('-') {
                offset = -offset;
            }
            let fixed = FixedOffset::east_opt(offset).ok_or(TimeError::InvalidDate)?;
            let source = core.to_datetime(&fixed)?;
            core = core_time_from_datetime(source.with_timezone(timezone));
        }
        Ok(core)
    }
}

/// One part of Go `scanTimeArgs`' `strconv.Atoi`: a part that is not an
/// integer fails with the strconv error itself ([`TimeError::Syntax`]); an
/// integer too wide for a field fails the later `FromDateChecked` range check.
fn scan_time_arg(part: &[u8]) -> Result<i32, TimeError> {
    let out_of_range = || std::str::from_utf8(part).is_ok_and(|text| {
        matches!(
            text.parse::<i64>().map_err(|error| error.kind().clone()),
            Err(std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow)
        )
    });
    let value = parse_digits::<i64>(part).ok_or_else(|| {
        let reason = if out_of_range() { "value out of range" } else { "invalid syntax" };
        TimeError::Syntax(format!("strconv.Atoi: parsing {}: {reason}", tidb_go_strconv::quote_bytes(part)))
    })?;
    i32::try_from(value).map_err(|_| TimeError::InvalidDate)
}

/// Go `strconv.Atoi` for a part whose error the caller drops.
fn parse_digits<T: std::str::FromStr>(part: &[u8]) -> Option<T> {
    std::str::from_utf8(part).ok()?.parse().ok()
}

type DateParts<'a> = SmallVec<[&'a [u8]; 7]>;

/// Go `parseDatetime`'s parts: a fraction or a timezone the date and time are
/// too short for is one more part of them.
fn datetime_parts(
    input: &[u8],
    is_float: bool,
) -> (DateParts<'_>, &[u8], Option<TimezoneParts<'_>>, bool) {
    let (mut parts, mut fraction, mut timezone_suffix, truncated) = split_datetime(input);
    let no_absorb = |parts: &[&[u8]]| parts.len() > 5 || (parts.len() == 1 && parts[0].len() > 4);

    if !fraction.is_empty() && !is_float && !no_absorb(&parts) {
        parts.push(std::mem::take(&mut fraction));
    }
    if let Some(suffix) = &timezone_suffix {
        if suffix.sign.is_some()
            && !no_absorb(&parts)
            && !(suffix.minute.is_some() && !suffix.has_colon)
        {
            if let Some(hour) = suffix.hour {
                parts.push(hour.as_bytes());
            }
            if let Some(minute) = suffix.minute {
                parts.push(minute.as_bytes());
            }
            timezone_suffix = None;
        }
    }
    (parts, fraction, timezone_suffix, truncated)
}

fn split_datetime(input: &[u8]) -> (DateParts<'_>, &[u8], Option<TimezoneParts<'_>>, bool) {
    let mut value = input;
    let mut suffix = get_timezone_parts(value);
    if let Some(timezone) = &suffix {
        if timezone.index > 0 {
            let mut index = timezone.index;
            while index > 0 && is_punctuation(value[index - 1]) {
                index -= 1;
            }
            value = &value[..index];
        } else {
            suffix = None;
        }
    }

    let mut fraction: &[u8] = b"";
    let mut truncated = false;
    let fraction_index = get_frac_index(value);
    if fraction_index > 0 {
        let mut end = fraction_index as usize + 1;
        while end < value.len() && value[end].is_ascii_digit() {
            end += 1;
        }
        truncated = end != value.len();
        fraction = &value[fraction_index as usize + 1..end];
        let mut start = fraction_index as usize;
        while start > 0 && is_punctuation(value[start - 1]) {
            start -= 1;
        }
        value = &value[..start];
    }
    let value = trim_space(value);
    let mut parts = DateParts::new();
    let complete = visit_date_format_parts(value, |part| {
        parts.push(&value[part]);
        // The seventh field is enough to report truncation. After five
        // fields, any non-digit is accepted as a separator.
        parts.len() <= 6
    });
    if !complete && parts.len() <= 6 {
        parts.clear();
    }
    (parts, fraction, suffix, truncated)
}

fn parse_compact(input: &[u8], fields: &mut [i32; 6]) -> Result<(), TimeError> {
    let widths: &[usize] = match input.len() {
        14 => &[4, 2, 2, 2, 2, 2],
        12 => &[2, 2, 2, 2, 2, 2],
        11 => &[2, 2, 2, 2, 2, 1],
        10 => &[2, 2, 2, 2, 2],
        9 => &[2, 2, 2, 2, 1],
        8 => &[4, 2, 2],
        7 => &[2, 2, 2, 1],
        6 => &[2, 2, 2],
        5 => &[2, 2, 1],
        _ => return Err(TimeError::InvalidDate),
    };
    let mut offset = 0;
    for (field, width) in fields.iter_mut().zip(widths) {
        *field = parse_digits(&input[offset..offset + width]).ok_or(TimeError::InvalidDate)?;
        offset += width;
    }
    if !matches!(input.len(), 8 | 14) {
        fields[0] = adjust_two_digit_year(fields[0]);
    }
    Ok(())
}

fn parse_compact_clock(fraction: &[u8], clock: &mut [i32]) {
    match fraction.len() {
        0 => {}
        1..=2 => clock[0] = parse_prefix(fraction, 2).unwrap_or(0),
        3..=4 => {
            clock[0] = parse_prefix(fraction, 2).unwrap_or(0);
            clock[1] = parse_digits(&fraction[2..]).unwrap_or(0);
        }
        _ => {
            clock[0] = parse_prefix(fraction, 2).unwrap_or(0);
            clock[1] = parse_prefix(&fraction[2..], 2).unwrap_or(0);
            clock[2] = parse_prefix(&fraction[4..], 2).unwrap_or(0);
        }
    }
}

fn parse_prefix(input: &[u8], width: usize) -> Option<i32> {
    parse_digits(&input[..input.len().min(width)])
}

fn checked_core(fields: [i32; 6], microsecond: i64) -> Result<CoreTime, TimeError> {
    Time::from_date_checked(
        fields[0],
        fields[1],
        fields[2],
        fields[3],
        fields[4],
        fields[5],
        microsecond as i32,
        TimeType::DateTime,
        0,
    )
    .map(Time::core_time)
}

const fn adjust_two_digit_year(year: i32) -> i32 {
    match year {
        0..=69 => 2000 + year,
        70..=99 => 1900 + year,
        _ => year,
    }
}

/// Parses TiDB's numeric datetime representation.
///
/// `ignore_zero_date_err` is Go `FlagIgnoreZeroDateErr`; the default statement
/// context sets it, while strict/DDL contexts clear it under `NO_ZERO_DATE`.
pub fn parse_time_from_num<TZ: TimeZone>(
    number: i64,
    kind: TimeType,
    fsp: i64,
    allow_zero_in_date: bool,
    allow_invalid_date: bool,
    ignore_zero_date_err: bool,
    timezone: &TZ,
) -> Result<ParsedTime, TimeError> {
    parse_time_from_num_with_error(
        number,
        kind,
        fsp,
        allow_zero_in_date,
        allow_invalid_date,
        ignore_zero_date_err,
        timezone,
    )
    .into_result()
}

fn parse_time_from_num_with_error<TZ: TimeZone>(
    number: i64,
    kind: TimeType,
    fsp: i64,
    allow_zero_in_date: bool,
    allow_invalid_date: bool,
    ignore_zero_date_err: bool,
    timezone: &TZ,
) -> TemporalOutcome<ParsedTime> {
    let fallback = ParsedTime {
        time: Time::new(CoreTime::default(), kind, 0)
            .expect("zero target time is a valid MySQL error-side value"),
        truncated: false,
        dst_adjusted: false,
    };
    let result = (|| {
        if number == 0 {
            if !ignore_zero_date_err {
                return Err(TimeError::ZeroDate);
            }
            return Ok(fallback);
        }
        let (normalized, _) = normalize_numeric_datetime(number)?;
        let fields = numeric_fields(normalized);
        let time = Time::from_date_checked(
            fields[0], fields[1], fields[2], fields[3], fields[4], fields[5], 0, kind, fsp,
        )?;
        time.validate(allow_zero_in_date, allow_invalid_date, timezone)?;
        Ok(ParsedTime {
            time,
            truncated: false,
            dst_adjusted: false,
        })
    })();
    TemporalOutcome::from_result(result, fallback)
}

/// Parses an integer using TiDB's native DATE-versus-DATETIME classification.
pub fn parse_time_from_int64<TZ: TimeZone>(
    number: i64,
    allow_zero_in_date: bool,
    allow_invalid_date: bool,
    timezone: &TZ,
) -> Result<Time, TimeError> {
    if number == 0 {
        return Time::new(CoreTime::default(), TimeType::Date, 0);
    }
    let (normalized, kind) = normalize_numeric_datetime(number)?;
    let fields = numeric_fields(normalized);
    let time = Time::from_date_checked(
        fields[0], fields[1], fields[2], fields[3], fields[4], fields[5], 0, kind, 0,
    )?;
    time.validate(allow_zero_in_date, allow_invalid_date, timezone)?;
    Ok(time)
}

/// Parses a floating-point temporal number with Go's microsecond rounding.
pub fn parse_time_from_float64<TZ: TimeZone>(
    value: f64,
    allow_zero_in_date: bool,
    allow_invalid_date: bool,
    timezone: &TZ,
) -> Result<Time, TimeError> {
    parse_time_from_float64_with_error(value, allow_zero_in_date, allow_invalid_date, timezone)
        .into_result()
}

pub(crate) fn parse_time_from_float64_with_error<TZ: TimeZone>(
    value: f64,
    allow_zero_in_date: bool,
    allow_invalid_date: bool,
    timezone: &TZ,
) -> TemporalOutcome<Time> {
    let result = (|| {
        let integer = value as i64;
        let mut time =
            parse_time_from_int64(integer, allow_zero_in_date, allow_invalid_date, timezone)?;
        if time.kind() == TimeType::DateTime {
            let microsecond = ((value - integer as f64) * 1_000_000.0).round() as u32;
            let core = time.core_time();
            time.set_core_time(CoreTime::from_date(
                core.year() as u16,
                core.month(),
                core.day(),
                core.hour(),
                core.minute(),
                core.second(),
                microsecond,
            ));
        }
        Ok(time)
    })();
    TemporalOutcome::from_result(result, zero_datetime())
}

/// Parses an exact decimal temporal number without floating-point rounding.
pub fn parse_time_from_decimal<TZ: TimeZone>(
    value: &crate::Decimal,
    allow_zero_in_date: bool,
    allow_invalid_date: bool,
    timezone: &TZ,
) -> Result<Time, TimeError> {
    parse_time_from_decimal_with_error(value, allow_zero_in_date, allow_invalid_date, timezone)
        .into_result()
}

pub(crate) fn parse_time_from_decimal_with_error<TZ: TimeZone>(
    value: &crate::Decimal,
    allow_zero_in_date: bool,
    allow_invalid_date: bool,
    timezone: &TZ,
) -> TemporalOutcome<Time> {
    let result = (|| {
        let text = value.to_string();
        let (integer_text, fraction) = text.split_once('.').unwrap_or((&text, ""));
        let integer = integer_text
            .parse::<i64>()
            .map_err(|_| TimeError::InvalidDate)?;
        let mut time =
            parse_time_from_int64(integer, allow_zero_in_date, allow_invalid_date, timezone)?;
        let fsp = fraction.len().min(6) as i64;
        time.set_fsp(fsp)?;
        if fsp > 0 && time.kind() == TimeType::DateTime {
            let mut microsecond_text = fraction[..fsp as usize].to_owned();
            while microsecond_text.len() < 6 {
                microsecond_text.push('0');
            }
            let microsecond = microsecond_text
                .parse::<u32>()
                .map_err(|_| TimeError::InvalidDate)?;
            let core = time.core_time();
            time.set_core_time(CoreTime::from_date(
                core.year() as u16,
                core.month(),
                core.day(),
                core.hour(),
                core.minute(),
                core.second(),
                microsecond,
            ));
        }
        Ok(time)
    })();
    TemporalOutcome::from_result(result, zero_datetime())
}

fn zero_datetime() -> Time {
    Time::new(CoreTime::default(), TimeType::DateTime, 0)
        .expect("zero DATETIME is a valid MySQL error-side value")
}

fn normalize_numeric_datetime(mut number: i64) -> Result<(i64, TimeType), TimeError> {
    // Go has no upper limit here: the packed fields refuse a year past 16383,
    // `Time.Check` one past 9999.
    if !(0..=163_839_999_999_999).contains(&number) {
        return Err(TimeError::InvalidDate);
    }
    if number >= 10_000_101_000_000 {
        return Ok((number, TimeType::DateTime));
    }
    if number < 101 {
        return Err(TimeError::InvalidDate);
    }
    if number <= 691_231 {
        return Ok(((number + 20_000_000) * 1_000_000, TimeType::Date));
    }
    if number < 700_101 {
        return Err(TimeError::InvalidDate);
    }
    if number <= 991_231 {
        return Ok(((number + 19_000_000) * 1_000_000, TimeType::Date));
    }
    if number <= 99_991_231 {
        return Ok((number * 1_000_000, TimeType::Date));
    }
    if number < 101_000_000 {
        return Err(TimeError::InvalidDate);
    }
    if number <= 691_231_235_959 {
        number += 20_000_000_000_000;
    } else if number < 700_101_000_000 {
        return Err(TimeError::InvalidDate);
    } else if number <= 991_231_235_959 {
        number += 19_000_000_000_000;
    }
    Ok((number, TimeType::DateTime))
}

fn numeric_fields(number: i64) -> [i32; 6] {
    let mut remainder = number;
    let second = (remainder % 100) as i32;
    remainder /= 100;
    let minute = (remainder % 100) as i32;
    remainder /= 100;
    let hour = (remainder % 100) as i32;
    remainder /= 100;
    let day = (remainder % 100) as i32;
    remainder /= 100;
    let month = (remainder % 100) as i32;
    let year = (remainder / 100) as i32;
    [year, month, day, hour, minute, second]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parts<'a>(items: &[&'a str]) -> Option<Vec<&'a [u8]>> {
        Some(items.iter().map(|item| item.as_bytes()).collect())
    }

    /// The fractional-seconds carry runs on the INSTANT in the caller's zone
    /// (Go `parseDatetime`: `tmp.GoTime(ctx.Location()).Add(time.Second)`),
    /// so a carry that crosses a DST transition moves the wall clock by the
    /// offset change too — and it does so BEFORE the value's type is set,
    /// which makes `DATE` zone-sensitive as well as `DATETIME`.
    ///
    /// Both pairs are captured from TiDB, inserting the same literal into the
    /// same column under two `time_zone` settings and reading back at UTC.
    /// Every write-path caller must therefore pass the session zone; passing
    /// `Utc` unconditionally silently stores the first column of each pair.
    #[test]
    fn go_fractional_carry_follows_the_session_zone() {
        let cases: &[(&str, TimeType, tidb_go_zoneinfo::Location, &str)] = &[
            // 2011-03-13 02:00 does not exist in Los Angeles: the clock jumps
            // 01:59:59 PST -> 03:00:00 PDT.
            (
                "2011-03-13 01:59:59.9999999",
                TimeType::DateTime,
                tidb_go_zoneinfo::Location::UTC,
                "2011-03-13 02:00:00",
            ),
            (
                "2011-03-13 01:59:59.9999999",
                TimeType::DateTime,
                tidb_go_zoneinfo::Location::load("America/Los_Angeles").unwrap(),
                "2011-03-13 03:00:00",
            ),
            // Apia skipped 2011-12-30 entirely when it crossed the date line,
            // so the one-second carry lands a whole DAY later.
            (
                "2011-12-29 23:59:59.9999999",
                TimeType::Date,
                tidb_go_zoneinfo::Location::UTC,
                "2011-12-30",
            ),
            (
                "2011-12-29 23:59:59.9999999",
                TimeType::Date,
                tidb_go_zoneinfo::Location::load("Pacific/Apia").unwrap(),
                "2011-12-31",
            ),
        ];
        for (input, kind, timezone, want) in cases {
            let parsed = parse_time(input, *kind, 0, false, false, false, timezone)
                .unwrap_or_else(|error| panic!("parse_time({input}, {timezone}): {error}"));
            assert_eq!(
                parsed.time.to_string(),
                *want,
                "parse_time({input}, {timezone})"
            );
        }
    }

    /// Go `parseTime` returns the adjusted TIMESTAMP value beside
    /// `ErrTimestampInDSTTransition` when the input wall clock is in a spring
    /// forward gap. The parser exposes the same value and an explicit marker
    /// so expression/write callers can apply the source warning policy.
    #[test]
    fn timestamp_string_in_dst_gap_is_adjusted_with_marker() {
        let parsed = parse_time(
            "2018-03-11 02:00:16",
            TimeType::Timestamp,
            0,
            false,
            true,
            false,
            &tidb_go_zoneinfo::Location::load("America/Los_Angeles").unwrap(),
        )
        .expect("Go keeps the adjusted timestamp beside the transition warning");
        assert_eq!(parsed.time.to_string(), "2018-03-11 03:00:00");
        assert!(!parsed.truncated);
        assert!(parsed.dst_adjusted);

        // Go `ParseTimeFromNum` has the zero time beside the error.
        let packed = parse_time_from_num(
            20180311020016,
            TimeType::Timestamp,
            0,
            false,
            true,
            true,
            &tidb_go_zoneinfo::Location::load("America/Los_Angeles").unwrap(),
        );
        assert!(matches!(packed, Err(TimeError::TimestampInDSTTransition(_))));
    }

    /// Complete translation of `pkg/types/time_test.go::TestParseDateFormat`.
    #[test]
    fn test_parse_date_format() {
        let cases: &[(&str, Option<Vec<&[u8]>>)] = &[
            (
                "2011-11-11 10:10:10.123456",
                parts(&["2011", "11", "11", "10", "10", "10", "123456"]),
            ),
            (
                "  2011-11-11 10:10:10.123456  ",
                parts(&["2011", "11", "11", "10", "10", "10", "123456"]),
            ),
            ("2011-11-11 10", parts(&["2011", "11", "11", "10"])),
            (
                "2011-11-11T10:10:10.123456",
                parts(&["2011", "11", "11", "10", "10", "10", "123456"]),
            ),
            (
                "2011:11:11T10:10:10.123456",
                parts(&["2011", "11", "11", "10", "10", "10", "123456"]),
            ),
            (
                "2011-11-11  10:10:10",
                parts(&["2011", "11", "11", "10", "10", "10"]),
            ),
            ("xx2011-11-11 10:10:10", None),
            ("T10:10:10", None),
            ("2011-11-11x", parts(&["2011", "11", "11x"])),
            ("xxx 10:10:10", None),
            (
                "2022-02-01\n16:33:00",
                parts(&["2022", "02", "01", "16", "33", "00"]),
            ),
            (
                "2022-02-01\x0c16:33:00",
                parts(&["2022", "02", "01", "16", "33", "00"]),
            ),
            (
                "2022-02-01\x0b16:33:00",
                parts(&["2022", "02", "01", "16", "33", "00"]),
            ),
            (
                "2022-02-01\r16:33:00",
                parts(&["2022", "02", "01", "16", "33", "00"]),
            ),
            (
                "2022-02-01\t16:33:00",
                parts(&["2022", "02", "01", "16", "33", "00"]),
            ),
        ];
        for (input, expected) in cases {
            assert_eq!(
                parse_date_format(input),
                *expected,
                "parse_date_format({input:?})"
            );
        }
    }

    #[test]
    fn test_is_clock_unit() {
        for (unit, expected) in [
            ("MICROSECOND", true),
            ("SECOND", true),
            ("MINUTE", true),
            ("HOUR", true),
            ("SECOND_MICROSECOND", true),
            ("MINUTE_MICROSECOND", true),
            ("MINUTE_SECOND", true),
            ("HOUR_MICROSECOND", true),
            ("HOUR_SECOND", true),
            ("HOUR_MINUTE", true),
            ("DAY_MICROSECOND", true),
            ("DAY_SECOND", true),
            ("DAY_MINUTE", true),
            ("DAY_HOUR", true),
            ("TEST", false),
            ("SOME_MICROSECOND", false),
        ] {
            assert_eq!(is_clock_unit(unit), expected, "{unit}");
        }
    }

    #[test]
    fn test_is_date_unit() {
        for (unit, expected) in [
            ("Day", true),
            ("Week", true),
            ("month", true),
            ("quarter", true),
            ("YEAR", true),
            ("DAY_MICROSECOND", true),
            ("DAY_SECOND", true),
            ("DAY_MINUTE", true),
            ("DAY_HOUR", true),
            ("YEAR_MONTH", true),
            ("MICROSECOND", false),
            ("SECOND", false),
            ("MINUTE", false),
            ("HOUR", false),
            ("TEST", false),
            ("SOME_DAY", false),
        ] {
            assert_eq!(is_date_unit(unit), expected, "{unit}");
        }
    }

    #[test]
    fn test_is_microsecond_unit() {
        for (unit, expected) in [
            ("Microsecond", true),
            ("Second_microsecond", true),
            ("minute_microsecond", true),
            ("hour_microsecond", true),
            ("DAY_MICROSECOND", true),
            ("SECOND", false),
            ("MINUTE", false),
            ("HOUR", false),
            ("DAY_SECOND", false),
            ("DAY_MINUTE", false),
            ("DAY_HOUR", false),
            ("DAY", false),
            ("WEEK", false),
            ("MONTH", false),
            ("QUARTER", false),
            ("YEAR", false),
            ("TEST", false),
            ("SOME_MICROSECOND", false),
        ] {
            assert_eq!(is_microsecond_unit(unit), expected, "{unit}");
        }
    }

    #[test]
    fn interval_units_use_go_simple_uppercase() {
        assert!(is_clock_unit("MıNUTE"));
        assert!(is_date_unit("DAY_ſECOND"));
        assert!(is_microsecond_unit("MıCROſECOND"));
        assert!(!is_clock_unit("MİNUTE"));
        assert!(!is_microsecond_unit("MICROﬆECOND"));
        assert_eq!(
            parse_duration_value("MıNUTE", "125").unwrap().nanoseconds,
            7_500_000_000_000,
        );
        assert!(parse_duration_value("ſECOND", "1.2").unwrap().truncated);
        assert!(parse_duration_value("second", "1.2").unwrap().truncated);
        assert!(!parse_duration_value("SECOND", "1.2").unwrap().truncated);
        assert_eq!(
            extract_duration_value("ſECOND", "1.2").unwrap().nanoseconds(),
            1_200_000_000,
        );
    }

    /// Complete translation of `pkg/types/time_test.go::TestIsDateFormat`.
    #[test]
    fn test_is_date_format() {
        assert!(!is_date_format("1234:321"));
        assert!(is_date_format("2019-04-01"));
        assert!(is_date_format("2019-4-1"));
        assert!(is_date_format("20129"));
        assert!(is_date_format("2019-04-01x"));
        assert!(!is_date_format("2019-04-01xx"));
        assert!(!is_date_format("2019-04-01 23:59:59"));
        assert!(!is_date_format(&"1/".repeat(8192)));
    }

    #[test]
    fn test_year() {
        for (input, expected) in [("1990", 1990), ("10", 2010), ("0", 2000), ("99", 1999)] {
            assert_eq!(parse_year(input).unwrap(), expected);
        }
        assert_eq!(adjust_year(2000, false).unwrap(), 2000);
        assert!(adjust_year(20_000, false).is_err());
        assert_eq!(adjust_year(0, false).unwrap(), 0);
        assert!(adjust_year(-1, false).is_err());
        assert_eq!(adjust_year(0, true).unwrap(), 2000);
        assert!(parse_year("100").is_err());
    }

    /// Complete translation of `pkg/types/time_test.go::TestTimestampDiff`.
    #[test]
    fn test_timestamp_diff() {
        for (unit, start, end, expected) in [
            (
                "MONTH",
                CoreTime::from_date(2002, 5, 30, 0, 0, 0, 0),
                CoreTime::from_date(2001, 1, 1, 0, 0, 0, 0),
                -16,
            ),
            (
                "YEAR",
                CoreTime::from_date(2002, 5, 1, 0, 0, 0, 0),
                CoreTime::from_date(2001, 1, 1, 0, 0, 0, 0),
                -1,
            ),
            (
                "MINUTE",
                CoreTime::from_date(2003, 2, 1, 0, 0, 0, 0),
                CoreTime::from_date(2003, 5, 1, 12, 5, 55, 0),
                128_885,
            ),
            (
                "MICROSECOND",
                CoreTime::from_date(2002, 5, 30, 0, 0, 0, 0),
                CoreTime::from_date(2002, 5, 30, 0, 13, 25, 0),
                805_000_000,
            ),
            (
                "MICROSECOND",
                CoreTime::from_date(2000, 1, 1, 0, 0, 0, 12_345),
                CoreTime::from_date(2000, 1, 1, 0, 0, 45, 32),
                44_987_687,
            ),
            (
                "QUARTER",
                CoreTime::from_date(2000, 1, 12, 0, 0, 0, 0),
                CoreTime::from_date(2016, 1, 1, 0, 0, 0, 0),
                63,
            ),
            (
                "QUARTER",
                CoreTime::from_date(2016, 1, 1, 0, 0, 0, 0),
                CoreTime::from_date(2000, 1, 12, 0, 0, 0, 0),
                -63,
            ),
        ] {
            let start = Time::new(start, TimeType::DateTime, 6).unwrap();
            let end = Time::new(end, TimeType::DateTime, 6).unwrap();
            assert_eq!(timestamp_diff(unit, start, end).unwrap(), expected);
        }
    }

    #[test]
    fn test_extract_datetime_num() {
        let value = Time::new(
            CoreTime::from_date(2019, 4, 12, 14, 0, 0, 0),
            TimeType::Timestamp,
            0,
        )
        .unwrap();
        for (unit, expected) in [
            ("day", 12),
            ("week", 14),
            ("MONTH", 4),
            ("QUARTER", 2),
            ("YEAR", 2019),
            ("DAY_MICROSECOND", 12_140_000_000_000),
            ("DAY_SECOND", 12_140_000),
            ("DAY_MINUTE", 121_400),
            ("DAY_HOUR", 1_214),
            ("YEAR_MONTH", 201_904),
        ] {
            assert_eq!(
                extract_datetime_num(value, unit).unwrap(),
                expected,
                "{unit}"
            );
        }
        // Go returns 0 together with the invalid-unit error. Result cannot preserve both.
        let invalid = extract_datetime_num_with_error(value, "TEST_ERROR");
        assert_eq!(invalid.value, 0);
        assert_eq!(
            invalid.error,
            Some(TimeError::InvalidUnit("TEST_ERROR".to_owned()))
        );

        let zero = Time::new(CoreTime::default(), TimeType::Timestamp, 0).unwrap();
        for unit in ["day", "week", "MONTH", "QUARTER", "YEAR"] {
            assert_eq!(extract_datetime_num(zero, unit).unwrap(), 0, "{unit}");
        }
    }

    #[test]
    fn test_extract_duration_num() {
        let positive = crate::MySqlDuration::from_nanoseconds(3_600 * 24 * 365, 0).unwrap();
        for (unit, expected) in [
            ("MICROSECOND", 31_536),
            ("SECOND", 0),
            ("MINUTE", 0),
            ("HOUR", 0),
            ("SECOND_MICROSECOND", 31_536),
            ("MINUTE_MICROSECOND", 31_536),
            ("MINUTE_SECOND", 0),
            ("HOUR_MICROSECOND", 31_536),
            ("HOUR_SECOND", 0),
            ("HOUR_MINUTE", 0),
            ("DAY_MICROSECOND", 31_536),
            ("DAY_SECOND", 0),
            ("DAY_MINUTE", 0),
            ("DAY_HOUR", 0),
        ] {
            assert_eq!(
                extract_duration_num(positive, unit).unwrap(),
                expected,
                "{unit}"
            );
        }
        // Go returns 0 together with the invalid-unit error. Result cannot preserve both.
        let invalid = extract_duration_num_with_error(positive, "TEST_ERROR");
        assert_eq!(invalid.value, 0);
        assert_eq!(
            invalid.error,
            Some(TimeError::InvalidUnit("TEST_ERROR".to_owned()))
        );

        let negative = crate::MySqlDuration::from_nanoseconds(-39_541_000_000_000, 0).unwrap();
        for (unit, expected) in [
            ("MICROSECOND", 0),
            ("SECOND", -1),
            ("MINUTE", -59),
            ("HOUR", -10),
            ("SECOND_MICROSECOND", -1_000_000),
            ("MINUTE_MICROSECOND", -5_901_000_000),
            ("MINUTE_SECOND", -5_901),
            ("HOUR_MICROSECOND", -105_901_000_000),
            ("HOUR_SECOND", -105_901),
            ("HOUR_MINUTE", -1_059),
            ("DAY_MICROSECOND", -105_901_000_000),
            ("DAY_SECOND", -105_901),
            ("DAY_MINUTE", -1_059),
            ("DAY_HOUR", -10),
        ] {
            assert_eq!(
                extract_duration_num(negative, unit).unwrap(),
                expected,
                "{unit}"
            );
        }
        // Go returns 0 together with the invalid-unit error. Result cannot preserve both.
        let invalid = extract_duration_num_with_error(negative, "TEST_ERROR");
        assert_eq!(invalid.value, 0);
        assert_eq!(
            invalid.error,
            Some(TimeError::InvalidUnit("TEST_ERROR".to_owned()))
        );
    }

    /// Complete translation of `pkg/types/time_test.go::TestParseDurationValue`.
    #[test]
    fn test_parse_duration_value() {
        for (format, unit, expected) in [
            ("52", "WEEK", (0, 0, 364, 0, 0, false)),
            ("12", "DAY", (0, 0, 12, 0, 0, false)),
            ("04", "MONTH", (0, 4, 0, 0, 0, false)),
            ("1", "QUARTER", (0, 3, 0, 0, 0, false)),
            ("2019", "YEAR", (2019, 0, 0, 0, 0, false)),
            (
                "10567890",
                "SECOND_MICROSECOND",
                (0, 0, 0, 10_567_890_000, 6, false),
            ),
            (
                "10.567890",
                "SECOND_MICROSECOND",
                (0, 0, 0, 10_567_890_000, 6, false),
            ),
            (
                "-10.567890",
                "SECOND_MICROSECOND",
                (0, 0, 0, -10_567_890_000, 6, false),
            ),
            (
                "35:10567890",
                "MINUTE_SECOND",
                (0, 0, 122, 29_190_000_000_000, 0, false),
            ),
            (
                "3510567890",
                "MINUTE_SECOND",
                (0, 0, 40_631, 49_490_000_000_000, 0, false),
            ),
            (
                "11:35:10.567890",
                "HOUR_MICROSECOND",
                (0, 0, 0, 41_710_567_890_000, 6, false),
            ),
            (
                "567890",
                "HOUR_MICROSECOND",
                (0, 0, 0, 567_890_000, 6, false),
            ),
            (
                "14:00",
                "HOUR_MINUTE",
                (0, 0, 0, 50_400_000_000_000, 0, false),
            ),
            ("14", "HOUR_MINUTE", (0, 0, 0, 840_000_000_000, 0, false)),
            (
                "12 14:00:00.345",
                "DAY_MICROSECOND",
                (0, 0, 12, 50_400_345_000_000, 6, false),
            ),
            (
                "12 14:00:00",
                "DAY_SECOND",
                (0, 0, 12, 50_400_000_000_000, 0, false),
            ),
            (
                "12 14:00",
                "DAY_MINUTE",
                (0, 0, 12, 50_400_000_000_000, 0, false),
            ),
            (
                "12 14",
                "DAY_HOUR",
                (0, 0, 12, 50_400_000_000_000, 0, false),
            ),
            ("1:1", "DAY_HOUR", (0, 0, 1, 3_600_000_000_000, 0, false)),
            ("aa1bb1", "DAY_HOUR", (0, 0, 1, 3_600_000_000_000, 0, false)),
            ("-1:1", "DAY_HOUR", (0, 0, -1, -3_600_000_000_000, 0, false)),
            (
                "-aa1bb1",
                "DAY_HOUR",
                (0, 0, -1, -3_600_000_000_000, 0, false),
            ),
            ("2019-12", "YEAR_MONTH", (2019, 12, 0, 0, 0, false)),
            ("1 1", "YEAR_MONTH", (1, 1, 0, 0, 0, false)),
            ("aa1bb1", "YEAR_MONTH", (1, 1, 0, 0, 0, false)),
            ("-1 1", "YEAR_MONTH", (-1, -1, 0, 0, 0, false)),
            ("-aa1bb1", "YEAR_MONTH", (-1, -1, 0, 0, 0, false)),
            (
                " \t\n\r\n - aa1bb1 \t\n ",
                "YEAR_MONTH",
                (-1, -1, 0, 0, 0, false),
            ),
            ("1.111", "MICROSECOND", (0, 0, 0, 1_000, 6, true)),
            ("1.111", "DAY", (0, 0, 1, 0, 0, true)),
        ] {
            let parsed = parse_duration_value(unit, format).unwrap();
            assert_eq!(
                (
                    parsed.years,
                    parsed.months,
                    parsed.days,
                    parsed.nanoseconds,
                    parsed.fsp,
                    parsed.truncated,
                ),
                expected,
                "{unit} {format}"
            );
        }
    }

    /// Complete translation of `pkg/types/time_test.go::TestExtractDurationValue`.
    #[test]
    fn test_extract_duration_value() {
        for (unit, format, expected) in [
            ("MICROSECOND", "50", "00:00:00.000050"),
            ("SECOND", "50", "00:00:50"),
            ("MINUTE", "10", "00:10:00"),
            ("HOUR", "10", "10:00:00"),
            ("DAY", "1", "24:00:00"),
            ("WEEK", "2", "336:00:00"),
            ("SECOND_MICROSECOND", "61.01", "00:01:01.010000"),
            ("MINUTE_MICROSECOND", "01:61.01", "00:02:01.010000"),
            ("MINUTE_SECOND", "61:61", "01:02:01"),
            ("HOUR_MICROSECOND", "01:61:01.01", "02:01:01.010000"),
            ("HOUR_SECOND", "01:61:01", "02:01:01"),
            ("HOUr_MINUTE", "2:2", "02:02:00"),
            ("DAY_MICRoSECOND", "1 1:1:1.02", "25:01:01.020000"),
            ("DAY_SeCOND", "1 02:03:04", "26:03:04"),
            ("DAY_MINUTE", "1 1:2", "25:02:00"),
            ("DAY_HOUr", "1 1", "25:00:00"),
            ("day", "34", "816:00:00"),
            ("SECOND", "50.-2", "00:00:50"),
            ("MONTH", "1", "720:00:00"),
        ] {
            assert_eq!(
                extract_duration_value(unit, format).unwrap().to_string(),
                expected,
                "{unit} {format}"
            );
        }
        for (unit, format) in [
            ("DAY", "-35"),
            ("SECOND", "-3020400"),
            ("MONTH", "-2"),
            ("DAY_second", "34 23:59:59"),
            ("DAY_hOUR", "-34 23"),
        ] {
            assert!(
                extract_duration_value(unit, format).is_err(),
                "{unit} {format}"
            );
        }
    }

    fn datetime(input: &str) -> Result<ParsedTime, TimeError> {
        parse_datetime(input, &tidb_go_zoneinfo::Location::UTC, true, false)
    }

    /// Complete translation of `pkg/types/time_test.go::TestDateTime`.
    #[test]
    fn test_date_time() {
        assert_date_time_source_rows();
        assert_date_time_fsp_source_rows();
        let input = format!("2024-02-29 15:04:05{}", ":06".repeat(8192));
        let parsed = datetime(&input).unwrap();
        assert_eq!(parsed.time.to_string(), "2024-02-29 15:04:05");
        assert!(parsed.truncated);
        assert_date_time_source_errors_or_warnings();
    }

    fn assert_date_time_source_rows() {
        for (input, expected) in [
            ("2012-12-31 11:30:45", "2012-12-31 11:30:45"),
            ("0000-00-00 00:00:00", "0000-00-00 00:00:00"),
            ("0001-01-01 00:00:00", "0001-01-01 00:00:00"),
            ("00-12-31 11:30:45", "2000-12-31 11:30:45"),
            ("12-12-31 11:30:45", "2012-12-31 11:30:45"),
            ("2012-12-31", "2012-12-31 00:00:00"),
            ("20121231", "2012-12-31 00:00:00"),
            ("121231", "2012-12-31 00:00:00"),
            ("2012^12^31 11+30+45", "2012-12-31 11:30:45"),
            ("2012^12^31T11+30+45", "2012-12-31 11:30:45"),
            ("2012-2-1 11:30:45", "2012-02-01 11:30:45"),
            ("12-2-1 11:30:45", "2012-02-01 11:30:45"),
            ("20121231113045", "2012-12-31 11:30:45"),
            ("121231113045", "2012-12-31 11:30:45"),
            ("2012-02-29", "2012-02-29 00:00:00"),
            ("00-00-00", "0000-00-00 00:00:00"),
            ("00-00-00 00:00:00.123", "2000-00-00 00:00:00.123"),
            ("11111111111", "2011-11-11 11:11:01"),
            ("1701020301.", "2017-01-02 03:01:00"),
            ("1701020304.1", "2017-01-02 03:04:01.0"),
            ("1701020302.11", "2017-01-02 03:02:11.00"),
            ("170102036", "2017-01-02 03:06:00"),
            ("170102039.", "2017-01-02 03:09:00"),
            ("170102037.11", "2017-01-02 03:07:11.00"),
            ("2018-01-01 18", "2018-01-01 18:00:00"),
            ("18-01-01 18", "2018-01-01 18:00:00"),
            ("2018.01.01", "2018-01-01 00:00:00.00"),
            ("2020.10.10 10.10.10", "2020-10-10 10:10:10.00"),
            ("2020-10-10 10-10.10", "2020-10-10 10:10:10.00"),
            ("2020-10-10 10.10", "2020-10-10 10:10:00.00"),
            ("2018.01.01", "2018-01-01 00:00:00.00"),
            ("2018.01.01 00:00:00", "2018-01-01 00:00:00"),
            ("2018/01/01-00:00:00", "2018-01-01 00:00:00"),
            ("4710072", "2047-10-07 02:00:00"),
            ("2016-06-01 00:00:00 00:00:00", "2016-06-01 00:00:00"),
            ("2020-06-01 00:00:00ads!,?*da;dsx", "2020-06-01 00:00:00"),
            ("2020-05-28 23:59:59 00:00:00", "2020-05-28 23:59:59"),
            ("2020-05-28 23:59:59-00:00:00", "2020-05-28 23:59:59"),
            ("2020-05-28 23:59:59T T00:00:00", "2020-05-28 23:59:59"),
            ("2020-10-22 10:31-10:12", "2020-10-22 10:31:10"),
            ("2018.01.01 01:00:00", "2018-01-01 01:00:00"),
            (
                "2020-01-01 12:00:00.123456+05:00",
                "2020-01-01 07:00:00.123456",
            ),
            (
                "2020-01-01 12:00:00.123456-05:00",
                "2020-01-01 17:00:00.123456",
            ),
        ] {
            assert_eq!(
                datetime(input).unwrap().time.to_string(),
                expected,
                "{input}"
            );
        }
    }

    fn assert_date_time_fsp_source_rows() {
        for (input, fsp, expected) in [
            ("20170118.123", 6, "2017-01-18 12:03:00.000000"),
            ("121231113045.123345", 6, "2012-12-31 11:30:45.123345"),
            ("20121231113045.123345", 6, "2012-12-31 11:30:45.123345"),
            ("121231113045.9999999", 6, "2012-12-31 11:30:46.000000"),
            ("170105084059.575601", 0, "2017-01-05 08:41:00"),
            ("2017-01-05 23:59:59.575601", 0, "2017-01-06 00:00:00"),
            ("2017-01-31 23:59:59.575601", 0, "2017-02-01 00:00:00"),
            ("2017-00-05 23:59:58.575601", 3, "2017-00-05 23:59:58.576"),
            ("2017.00.05 23:59:58.575601", 3, "2017-00-05 23:59:58.576"),
            ("2017/00/05 23:59:58.575601", 3, "2017-00-05 23:59:58.576"),
            ("2017/00/05-23:59:58.575601", 3, "2017-00-05 23:59:58.576"),
            ("1710-10:00", 0, "1710-10-00 00:00:00"),
            ("1710.10+00", 0, "1710-10-00 00:00:00"),
            ("2020-10:15", 0, "2020-10-15 00:00:00"),
            ("2020.09-10:15", 0, "2020-09-10 15:00:00"),
            ("2.0.8 hotfix", 6, "2002-00-08 00:00:00.000000"),
        ] {
            let parsed = parse_time(
                input,
                TimeType::DateTime,
                fsp,
                false,
                true,
                false,
                &tidb_go_zoneinfo::Location::UTC,
            )
            .unwrap();
            assert_eq!(parsed.time.to_string(), expected, "{input}");
        }
    }

    fn assert_date_time_source_errors_or_warnings() {
        for input in [
            "1000-01-01 00:00:70",
            "1000-13-00 00:00:00",
            "1201012736.0000",
            "1201012736",
            "10000-01-01 00:00:00",
            "1000-09-31 00:00:00",
            "1001-02-29 00:00:00",
            "20170118.999",
            "1701020304.111",
            "1101010101.111",
            "2018-01",
            "2018.01",
            "20170118-12:34",
            "20170118-1234",
            "170118-1234",
            "170118-12",
            "1710-10",
            "1710-1000",
        ] {
            match datetime(input) {
                Err(_) => {}
                Ok(parsed) => assert!(parsed.truncated, "{input}"),
            }
        }
    }

    /// Complete translation of `pkg/types/time_test.go::TestParseTimeFromNum`.
    #[test]
    fn test_parse_time_from_num() {
        let rows = [
            (
                20_101_010_111_111,
                Some("2010-10-10 11:11:11"),
                Some("2010-10-10 11:11:11"),
                Some("2010-10-10"),
            ),
            (
                2_010_101_011_111,
                Some("0201-01-01 01:11:11"),
                None,
                Some("0201-01-01"),
            ),
            (
                201_010_101_111,
                Some("2020-10-10 10:11:11"),
                Some("2020-10-10 10:11:11"),
                Some("2020-10-10"),
            ),
            (
                20_101_010_111,
                Some("2002-01-01 01:01:11"),
                Some("2002-01-01 01:01:11"),
                Some("2002-01-01"),
            ),
            (2_010_101_011, None, None, None),
            (
                201_010_101,
                Some("2000-02-01 01:01:01"),
                Some("2000-02-01 01:01:01"),
                Some("2000-02-01"),
            ),
            (
                20_101_010,
                Some("2010-10-10 00:00:00"),
                Some("2010-10-10 00:00:00"),
                Some("2010-10-10"),
            ),
            (
                2_010_101,
                Some("0201-01-01 00:00:00"),
                None,
                Some("0201-01-01"),
            ),
            (
                201_010,
                Some("2020-10-10 00:00:00"),
                Some("2020-10-10 00:00:00"),
                Some("2020-10-10"),
            ),
            (
                20_101,
                Some("2002-01-01 00:00:00"),
                Some("2002-01-01 00:00:00"),
                Some("2002-01-01"),
            ),
            (2_010, None, None, None),
            (
                201,
                Some("2000-02-01 00:00:00"),
                Some("2000-02-01 00:00:00"),
                Some("2000-02-01"),
            ),
            (20, None, None, None),
            (2, None, None, None),
            (
                0,
                Some("0000-00-00 00:00:00"),
                Some("0000-00-00 00:00:00"),
                Some("0000-00-00"),
            ),
            (-1, None, None, None),
            (99_999_999_999_999, None, None, None),
            (100_000_000_000_000, None, None, None),
            (
                10_000_102_000_000,
                Some("1000-01-02 00:00:00"),
                None,
                Some("1000-01-02"),
            ),
            (
                19_690_101_000_000,
                Some("1969-01-01 00:00:00"),
                None,
                Some("1969-01-01"),
            ),
            (
                991_231_235_959,
                Some("1999-12-31 23:59:59"),
                Some("1999-12-31 23:59:59"),
                Some("1999-12-31"),
            ),
            (
                691_231_235_959,
                Some("2069-12-31 23:59:59"),
                None,
                Some("2069-12-31"),
            ),
            (
                370_119_031_407,
                Some("2037-01-19 03:14:07"),
                Some("2037-01-19 03:14:07"),
                Some("2037-01-19"),
            ),
            (
                380_120_031_407,
                Some("2038-01-20 03:14:07"),
                None,
                Some("2038-01-20"),
            ),
            (
                11_111_111_111,
                Some("2001-11-11 11:11:11"),
                Some("2001-11-11 11:11:11"),
                Some("2001-11-11"),
            ),
        ];
        assert_eq!(rows.len(), 25, "one entry per Go source row");

        for (input, datetime, timestamp, date) in rows {
            for (kind, expected, zero) in [
                (TimeType::DateTime, datetime, "0000-00-00 00:00:00"),
                (TimeType::Timestamp, timestamp, "0000-00-00 00:00:00"),
                (TimeType::Date, date, "0000-00-00"),
            ] {
                let outcome = parse_time_from_num_with_error(
                    input,
                    kind,
                    0,
                    false,
                    false,
                    true,
                    &tidb_go_zoneinfo::Location::UTC,
                );
                assert_eq!(
                    outcome.error.is_some(),
                    expected.is_none(),
                    "{input} {kind:?}: error expectation"
                );
                assert_eq!(outcome.value.time.kind(), kind, "{input} {kind:?}");
                assert_eq!(
                    outcome.value.time.to_string(),
                    expected.unwrap_or(zero),
                    "{input} {kind:?}"
                );
            }
        }
    }

    /// Go `pkg/types/time.go::ParseTimeFromNum` refuses an all-zero number
    /// when `FlagIgnoreZeroDateErr` is clear, but keeps the zero value beside
    /// that error. Expression callers pass the default flag and retain the
    /// historical zero result.
    #[test]
    fn parse_time_from_num_zero_honors_zero_date_error_flag() {
        for kind in [TimeType::Date, TimeType::DateTime, TimeType::Timestamp] {
            let refused = parse_time_from_num(0, kind, 0, true, false, false, &tidb_go_zoneinfo::Location::UTC);
            assert_eq!(refused, Err(TimeError::ZeroDate), "{kind:?}");

            let accepted = parse_time_from_num(0, kind, 0, true, false, true, &tidb_go_zoneinfo::Location::UTC)
                .expect("default statement flags ignore all-zero numeric dates");
            assert!(accepted.time.is_zero(), "{kind:?}");
        }
    }

    /// Complete translation of `pkg/types/time_test.go::TestParseTimeFromFloatString`.
    #[test]
    fn test_parse_time_from_float_string() {
        for (input, fsp, expected) in [
            ("20170118.123", 3, "2017-01-18 00:00:00.000"),
            ("121231113045.123345", 6, "2012-12-31 11:30:45.123345"),
            ("20121231113045.123345", 6, "2012-12-31 11:30:45.123345"),
            ("121231113045.9999999", 6, "2012-12-31 11:30:46.000000"),
            ("170105084059.575601", 6, "2017-01-05 08:40:59.575601"),
        ] {
            let parsed = parse_time(
                input,
                TimeType::DateTime,
                fsp,
                true,
                true,
                false,
                &tidb_go_zoneinfo::Location::UTC,
            )
            .unwrap();
            assert_eq!(parsed.time.to_string(), expected, "{input}");
        }
        for (input, fsp) in [
            ("201705051315111.22", 2),
            ("2011110859.1111", 4),
            ("2011110859.1111", 4),
            ("191203081.1111", 4),
            ("43128.121105", 6),
        ] {
            assert!(
                parse_time(
                    input,
                    TimeType::DateTime,
                    fsp,
                    true,
                    true,
                    false,
                    &tidb_go_zoneinfo::Location::UTC
                )
                .is_err(),
                "{input}"
            );
        }
    }

    #[test]
    fn float_string_numeric_path_preserves_allow_invalid_date() {
        // Go's ParseTimeFromFloatString routes its numeric branch through
        // ParseTimeFromNum, whose Check(ctx) honors ALLOW_INVALID_DATES.
        assert!(parse_time(
            "20200231",
            TimeType::DateTime,
            0,
            true,
            true,
            false,
            &tidb_go_zoneinfo::Location::UTC,
        )
        .is_err());
        let relaxed = parse_time(
            "20200231",
            TimeType::DateTime,
            0,
            true,
            true,
            true,
            &tidb_go_zoneinfo::Location::UTC,
        )
        .unwrap();
        assert_eq!(relaxed.time.to_string(), "2020-02-31 00:00:00");
    }

    #[test]
    fn test_parse_time_from_int64() {
        let integer =
            parse_time_from_int64(20_190_412_140_000, true, false, &tidb_go_zoneinfo::Location::UTC).unwrap();
        assert_eq!(integer.kind(), TimeType::DateTime);
        assert_eq!(integer.fsp(), 0);
        assert_eq!(
            integer.core_time(),
            CoreTime::from_date(2019, 4, 12, 14, 0, 0, 0)
        );
    }

    #[test]
    fn test_parse_time_from_float64() {
        for (input, kind, core) in [
            (
                20_000_102.0,
                TimeType::Date,
                CoreTime::from_date(2000, 1, 2, 0, 0, 0, 0),
            ),
            (
                20_000_102.9,
                TimeType::Date,
                CoreTime::from_date(2000, 1, 2, 0, 0, 0, 0),
            ),
            (0.0, TimeType::Date, CoreTime::default()),
            (
                20_000_102_030_405.0,
                TimeType::DateTime,
                CoreTime::from_date(2000, 1, 2, 3, 4, 5, 0),
            ),
            (
                20_000_102_030_405.016,
                TimeType::DateTime,
                CoreTime::from_date(2000, 1, 2, 3, 4, 5, 15_625),
            ),
            (
                20_000_102_030_405.008,
                TimeType::DateTime,
                CoreTime::from_date(2000, 1, 2, 3, 4, 5, 7_813),
            ),
            (
                121_212_131_313.999_98,
                TimeType::DateTime,
                CoreTime::from_date(2012, 12, 12, 13, 13, 13, 999_985),
            ),
            (
                20_000_000_000_000.0,
                TimeType::DateTime,
                CoreTime::from_date(2000, 0, 0, 0, 0, 0, 0),
            ),
        ] {
            let parsed = parse_time_from_float64(input, true, false, &tidb_go_zoneinfo::Location::UTC).unwrap();
            assert_eq!(parsed.kind(), kind, "{input}");
            assert_eq!(parsed.fsp(), 0, "{input}");
            assert_eq!(parsed.core_time(), core, "{input}");
        }
        // Go returns a zero DATETIME beside ErrTruncatedWrongVal.
        let invalid = parse_time_from_float64_with_error(2_000.0, true, false, &tidb_go_zoneinfo::Location::UTC);
        assert_eq!(invalid.value.kind(), TimeType::DateTime);
        assert_eq!(invalid.value.core_time(), CoreTime::default());
        assert_eq!(invalid.error, Some(TimeError::OutOfRange("month")));
    }

    /// Complete translation of `pkg/types/time_test.go::TestParseTimeFromDecimal`.
    #[test]
    fn test_parse_time_from_decimal() {
        for (input, kind, expected, microsecond, fsp) in [
            ("20000102", TimeType::Date, "2000-01-02", 0, 0),
            ("20000102.9", TimeType::Date, "2000-01-02", 0, 0),
            ("0.0", TimeType::Date, "0000-00-00", 0, 0),
            (
                "20000102030405",
                TimeType::DateTime,
                "2000-01-02 03:04:05",
                0,
                0,
            ),
            (
                "20000102030405.015625",
                TimeType::DateTime,
                "2000-01-02 03:04:05.015625",
                15_625,
                6,
            ),
            (
                "20000102030405.0078125",
                TimeType::DateTime,
                "2000-01-02 03:04:05.007812",
                7_812,
                6,
            ),
            (
                "20000000000000",
                TimeType::DateTime,
                "2000-00-00 00:00:00",
                0,
                0,
            ),
        ] {
            let decimal = crate::Decimal::from_literal(input);
            let parsed = parse_time_from_decimal(&decimal, true, false, &tidb_go_zoneinfo::Location::UTC).unwrap();
            assert_eq!(parsed.kind(), kind, "{input}");
            assert_eq!(parsed.to_string(), expected, "{input}");
            assert_eq!(parsed.core_time().microsecond(), microsecond, "{input}");
            assert_eq!(parsed.fsp(), fsp, "{input}");
        }
        // Go returns a zero DATETIME beside ErrTruncatedWrongVal.
        let invalid = parse_time_from_decimal_with_error(
            &crate::Decimal::from_literal("2000"),
            true,
            false,
            &tidb_go_zoneinfo::Location::UTC,
        );
        assert_eq!(invalid.value.kind(), TimeType::DateTime);
        assert_eq!(invalid.value.core_time(), CoreTime::default());
        assert_eq!(invalid.error, Some(TimeError::OutOfRange("month")));
    }

    /// Complete translation of `pkg/types/time_test.go::TestTimestamp`.
    #[test]
    fn test_timestamp() {
        assert!(parse_time(
            "2012-12-31 11:30:45",
            TimeType::Timestamp,
            0,
            false,
            false,
            false,
            &tidb_go_zoneinfo::Location::UTC
        )
        .is_ok());
        for input in ["2048-12-31 11:30:45", "1969-12-31 11:30:45"] {
            assert!(
                parse_time(
                    input,
                    TimeType::Timestamp,
                    0,
                    false,
                    false,
                    false,
                    &tidb_go_zoneinfo::Location::UTC
                )
                .is_err(),
                "{input}"
            );
        }
    }

    #[test]
    fn test_date() {
        for (input, expected) in [
            ("0001-12-13", "0001-12-13"),
            ("2011-12-13", "2011-12-13"),
            ("2011-12-13 10:10:10", "2011-12-13"),
            ("2015-06-01 12:12:12", "2015-06-01"),
            ("0001-01-01 00:00:00", "0001-01-01"),
            ("00-12-31", "2000-12-31"),
            ("2011\"12\"13", "2011-12-13"),
            ("2011#12#13", "2011-12-13"),
            ("2011$12$13", "2011-12-13"),
            ("2011%12%13", "2011-12-13"),
            ("2011&12&13", "2011-12-13"),
            ("2011'12'13", "2011-12-13"),
            ("2011(12(13", "2011-12-13"),
            ("2011)12)13", "2011-12-13"),
            ("2011*12*13", "2011-12-13"),
            ("2011+12+13", "2011-12-13"),
            ("2011,12,13", "2011-12-13"),
            ("2011.12.13", "2011-12-13"),
            ("2011/12/13", "2011-12-13"),
            ("2011:12:13", "2011-12-13"),
            ("2011;12;13", "2011-12-13"),
            ("2011<12<13", "2011-12-13"),
            ("2011=12=13", "2011-12-13"),
            ("2011>12>13", "2011-12-13"),
            ("2011?12?13", "2011-12-13"),
            ("2011@12@13", "2011-12-13"),
            ("2011[12[13", "2011-12-13"),
            ("2011\\12\\13", "2011-12-13"),
            ("2011]12]13", "2011-12-13"),
            ("2011^12^13", "2011-12-13"),
            ("2011_12_13", "2011-12-13"),
            ("2011`12`13", "2011-12-13"),
            ("2011{12{13", "2011-12-13"),
            ("2011|12|13", "2011-12-13"),
            ("2011}12}13", "2011-12-13"),
            ("2011~12~13", "2011-12-13"),
            ("2011~12~13 12~12~12", "2011-12-13"),
            ("2011~12~13T12~12~12", "2011-12-13"),
            ("2011~12~13~12~12~12", "2011-12-13"),
            ("20111213", "2011-12-13"),
            ("111213", "2011-12-13"),
            (" 2011-12-13", "2011-12-13"),
            ("2011-12-13 ", "2011-12-13"),
            ("   2011-12-13    ", "2011-12-13"),
            ("2011-12--13", "2011-12-13"),
            ("2011--12-13", "2011-12-13"),
            ("2011-12..13", "2011-12-13"),
            ("2011----12----13", "2011-12-13"),
            ("2011~/.12)_#13T T.12~)12[~12", "2011-12-13"),
            ("   2011----12----13    ", "2011-12-13"),
        ] {
            let parsed = parse_time(
                input,
                TimeType::Date,
                0,
                false,
                true,
                false,
                &tidb_go_zoneinfo::Location::UTC,
            )
            .unwrap();
            assert_eq!(parsed.time.to_string(), expected, "{input}");
        }
        for input in [
            "0121231",
            "1201012736.0000",
            "1201012736",
            "2019.01",
            "2019 01 02",
            "2019A01A02",
            "2019-01T02",
            "2011-12-13 10:10T10",
            "2019–01–02",
            "2019—01—02",
        ] {
            assert!(
                parse_time(
                    input,
                    TimeType::Date,
                    0,
                    false,
                    true,
                    false,
                    &tidb_go_zoneinfo::Location::UTC
                )
                .is_err(),
                "{input}"
            );
        }
    }

    /// Complete translation of `pkg/types/time_test.go::TestParseWithTimezone`.
    #[test]
    fn test_parse_with_timezone() {
        for (literal, fsp, system_offset, expected_timestamp) in [
            ("2006-01-02T15:04:05Z", 0, 0, 1_136_214_245),
            ("2006-01-02T15:04:05Z", 0, 10 * 3_600, 1_136_214_245),
            ("2020-10-21T16:05:10.50Z", 2, -10 * 3_600, 1_603_296_310),
            ("2020-10-21T16:05:10.50+08", 2, -10 * 3_600, 1_603_267_510),
            ("2020-10-21T16:05:10.50-0700", 2, -10 * 3_600, 1_603_321_510),
            (
                "2020-10-21T16:05:10.50+09:00",
                2,
                -10 * 3_600,
                1_603_263_910,
            ),
            ("2006-01-02T15:04:05+09:00", 0, 8 * 3_600, 1_136_181_845),
            ("2006-01-02T15:04:05-02:00", 0, 3 * 3_600, 1_136_221_445),
            ("2006-01-02T15:04:05-14:00", 0, 14 * 3_600, 1_136_264_645),
        ] {
            let system = FixedOffset::east_opt(system_offset).unwrap();
            let parsed = parse_time(
                literal,
                TimeType::Timestamp,
                fsp,
                false,
                false,
                false,
                &system,
            )
            .unwrap();
            let instant = parsed.time.core_time().to_datetime(&system).unwrap();
            assert_eq!(instant.timestamp(), expected_timestamp, "{literal}");
        }
    }
}
