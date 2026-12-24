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

//! MySQL `TIME` duration range policy from `pkg/types/time.go`.

use std::{cmp::Ordering, error::Error, fmt};

use chrono::{DateTime, Datelike, Duration as ChronoDuration, TimeZone};

use tidb_goruntime::go_unicode::{is_punct_byte, is_space_byte, trim_space};

use crate::mysql_time::{push_time_clock, push_time_number};
use crate::time_parse::adjust_year_with_event;
use crate::{
    check_fsp, core_time_from_datetime, parse_frac, Converted, Decimal, FspError, Time, TimeError,
    TimeType,
};

/// The maximum SQL `TIME` hour component accepted by TiDB.
pub const TIME_MAX_HOUR: i64 = 838;
/// The maximum SQL `TIME` minute component accepted by TiDB.
pub const TIME_MAX_MINUTE: i64 = 59;
/// The maximum SQL `TIME` second component accepted by TiDB.
pub const TIME_MAX_SECOND: i64 = 59;
/// The largest representable MySQL duration in nanoseconds.
pub const MAX_TIME_NANOS: i64 =
    (TIME_MAX_HOUR * 60 * 60 + TIME_MAX_MINUTE * 60 + TIME_MAX_SECOND) * 1_000_000_000;
/// The smallest representable MySQL duration in nanoseconds.
pub const MIN_TIME_NANOS: i64 = -MAX_TIME_NANOS;

/// MySQL `TIME` value with signed nanoseconds and fractional precision.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub struct MySqlDuration {
    nanoseconds: i64,
    fsp: i64,
}

impl MySqlDuration {
    /// Returns the maximum representable MySQL TIME value at `fsp`.
    pub fn maximum(fsp: i64) -> Result<Self, FspError> {
        Self::new(TIME_MAX_HOUR, TIME_MAX_MINUTE, TIME_MAX_SECOND, 0, fsp)
    }

    /// Constructs a duration from source clock fields.
    pub fn new(
        hour: i64,
        minute: i64,
        second: i64,
        microsecond: i64,
        fsp: i64,
    ) -> Result<Self, FspError> {
        let fsp = check_fsp(fsp)?;
        Ok(Self {
            nanoseconds: (hour * 3_600 + minute * 60 + second) * 1_000_000_000
                + microsecond * 1_000,
            fsp,
        })
    }

    /// Constructs from an existing signed nanosecond count.
    pub fn from_nanoseconds(nanoseconds: i64, fsp: i64) -> Result<Self, FspError> {
        Ok(Self::from_raw_parts(nanoseconds, check_fsp(fsp)?))
    }

    /// Constructs the source `types.Duration` value without normalizing its
    /// metadata. Chunk cells store only nanoseconds; Go's `GetDuration`
    /// stamps the caller-provided `fillFsp` integer verbatim, including
    /// `UnspecifiedFsp` and values outside SQL's validated 0..=6 domain.
    #[must_use]
    pub const fn from_raw_parts(nanoseconds: i64, fsp: i64) -> Self {
        Self { nanoseconds, fsp }
    }

    /// Returns the signed nanosecond count.
    pub const fn nanoseconds(self) -> i64 {
        self.nanoseconds
    }

    /// Returns fractional-seconds precision.
    pub const fn fsp(self) -> i64 {
        self.fsp
    }

    /// Returns the negated duration.
    pub const fn negated(self) -> Self {
        Self {
            nanoseconds: -self.nanoseconds,
            fsp: self.fsp,
        }
    }

    /// Returns the absolute hour component, including values beyond 24.
    pub const fn hour(self) -> i64 {
        (self.nanoseconds.unsigned_abs() / 3_600_000_000_000) as i64
    }

    /// Returns the absolute minute component.
    pub const fn minute(self) -> i64 {
        (self.nanoseconds.unsigned_abs() / 60_000_000_000 % 60) as i64
    }

    /// Returns the absolute second component.
    pub const fn second(self) -> i64 {
        (self.nanoseconds.unsigned_abs() / 1_000_000_000 % 60) as i64
    }

    /// Returns the absolute microsecond component.
    pub const fn microsecond(self) -> i64 {
        (self.nanoseconds.unsigned_abs() / 1_000 % 1_000_000) as i64
    }

    /// Adds two durations while preserving the larger FSP.
    pub fn checked_add(self, other: Self) -> Result<Self, DurationRoundError> {
        let nanoseconds = self
            .nanoseconds
            .checked_add(other.nanoseconds)
            .ok_or(DurationRoundError::Overflow)?;
        Ok(Self {
            nanoseconds,
            fsp: self.fsp.max(other.fsp),
        })
    }

    /// Subtracts two durations while preserving the larger FSP.
    pub fn checked_sub(self, other: Self) -> Result<Self, DurationRoundError> {
        let nanoseconds = self
            .nanoseconds
            .checked_sub(other.nanoseconds)
            .ok_or(DurationRoundError::Overflow)?;
        Ok(Self {
            nanoseconds,
            fsp: self.fsp.max(other.fsp),
        })
    }

    /// Formats this duration with MySQL's `TIME_FORMAT` conversion rules.
    pub fn duration_format(self, layout: &str) -> String {
        let mut output = String::with_capacity(layout.len());
        self.append_duration_format(layout, &mut output);
        output
    }

    /// Appends TiDB's formatted duration to a reusable output buffer.
    pub fn append_duration_format(self, mut layout: &str, output: &mut String) {
        while let Some(percent) = layout.find('%') {
            output.push_str(&layout[..percent]);
            layout = &layout[percent + 1..];
            let Some(conversion) = layout.chars().next() else {
                break;
            };
            self.push_duration_format(conversion, output);
            layout = &layout[conversion.len_utf8()..];
        }
        output.push_str(layout);
    }

    fn push_duration_format(self, conversion: char, output: &mut String) {
        // Even an i64-wide nanosecond duration has fewer than 2^31 hours.
        // Go's splitDuration negates the signed nanoseconds in place.
        let nanos = self.nanoseconds.wrapping_abs();
        let hour = (nanos / 3_600_000_000_000) as i32;
        let minute = (nanos / 60_000_000_000 % 60) as i32;
        let second = (nanos / 1_000_000_000 % 60) as i32;
        match conversion {
            'H' => push_time_number(output, hour, 2),
            'k' => push_time_number(output, hour, 0),
            'h' | 'I' | 'l' => {
                let twelve_hour = hour % 12;
                let twelve_hour = if twelve_hour == 0 { 12 } else { twelve_hour };
                let width = if conversion == 'l' { 0 } else { 2 };
                push_time_number(output, twelve_hour, width);
            }
            'i' => push_time_number(output, minute, 2),
            'p' => output.push_str(if hour / 12 % 2 == 0 { "AM" } else { "PM" }),
            'r' => {
                let normalized = hour % 24;
                let twelve_hour = match normalized {
                    0 | 12 => 12,
                    h if h < 12 => h,
                    _ => normalized - 12,
                };
                push_time_clock(output, twelve_hour, minute, second);
                output.push_str(if normalized < 12 { " AM" } else { " PM" });
            }
            'T' => push_time_clock(output, hour, minute, second),
            'S' | 's' => push_time_number(output, second, 2),
            'f' => push_time_number(output, (nanos / 1_000 % 1_000_000) as i32, 6),
            _ => output.push(conversion),
        }
    }

    /// Returns TiDB's numeric TIME representation.
    pub fn to_number(self) -> Decimal {
        let literal = if self.fsp == 0 {
            format!("{:02}{:02}{:02}", self.hour(), self.minute(), self.second())
        } else {
            let fraction = format!("{:06}", self.microsecond());
            format!(
                "{:02}{:02}{:02}.{}",
                self.hour(),
                self.minute(),
                self.second(),
                &fraction[..usize::try_from(self.fsp).expect("nonnegative duration FSP")]
            )
        };
        let value = Decimal::from_literal(&literal);
        if self.nanoseconds < 0 {
            value.negate()
        } else {
            value
        }
    }

    /// Rounds fractional seconds with Go's nearest-value `Time.Round` rule.
    pub fn round_frac(self, fsp: i64) -> Result<Self, DurationRoundError> {
        let rounded = round_duration_fsp(self.nanoseconds, self.fsp, fsp)?;
        Ok(Self {
            nanoseconds: rounded.nanoseconds(),
            fsp: rounded.fsp(),
        })
    }

    /// Compares signed duration values.
    pub const fn compare(self, other: Self) -> Ordering {
        if self.nanoseconds < other.nanoseconds {
            Ordering::Less
        } else if self.nanoseconds > other.nanoseconds {
            Ordering::Greater
        } else {
            Ordering::Equal
        }
    }

    /// Parses and compares a duration string at maximum FSP.
    pub fn compare_string(self, input: &str) -> Result<Ordering, DurationParseError> {
        let parsed = parse_duration(input.as_bytes(), 6)?;
        Ok(self.nanoseconds.cmp(&parsed.nanoseconds()))
    }

    /// Adds this duration to the calendar date containing `timestamp`.
    pub fn convert_to_time<TZ: TimeZone>(
        self,
        timestamp: DateTime<TZ>,
        kind: TimeType,
        allow_zero_in_date: bool,
        allow_invalid_date: bool,
    ) -> Result<Time, TimeError> {
        let timezone = timestamp.timezone();
        let midnight = timezone
            .with_ymd_and_hms(
                timestamp.year(),
                timestamp.month(),
                timestamp.day(),
                0,
                0,
                0,
            )
            .single()
            .ok_or(TimeError::InvalidDate)?;
        let value = midnight
            .checked_add_signed(ChronoDuration::nanoseconds(self.nanoseconds))
            .ok_or(TimeError::OutOfRange("time"))?;
        let datetime = Time::new(core_time_from_datetime(value), TimeType::DateTime, self.fsp)?;
        datetime
            .convert_kind(kind, allow_zero_in_date, allow_invalid_date, &timezone)
            .map(|result| result.0)
    }

    /// Converts a TIME value to YEAR using TiDB's two source modes.
    pub fn convert_to_year<TZ: TimeZone>(
        self,
        now: DateTime<TZ>,
        through_concat: bool,
    ) -> Result<i64, TimeError> {
        let converted = self.convert_to_year_with_event(now, through_concat)?;
        if converted.event.is_some() {
            return Err(TimeError::OutOfRange("year"));
        }
        Ok(converted.value)
    }

    pub(crate) fn convert_to_year_with_event<TZ: TimeZone>(
        self,
        now: DateTime<TZ>,
        through_concat: bool,
    ) -> Result<Converted<i64>, TimeError> {
        if through_concat {
            let rounded = self
                .round_frac(0)
                .map_err(|_| TimeError::OutOfRange("year"))?;
            let numeric = rounded.hour() * 10_000 + rounded.minute() * 100 + rounded.second();
            let numeric = if rounded.nanoseconds < 0 {
                -numeric
            } else {
                numeric
            };
            return Ok(adjust_year_with_event(numeric, false));
        }
        let value = self.convert_to_time(now, TimeType::DateTime, false, false)?;
        Ok(adjust_year_with_event(
            i64::from(value.core_time().year()),
            false,
        ))
    }
}

impl fmt::Display for MySqlDuration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.nanoseconds < 0 {
            formatter.write_str("-")?;
        }
        write!(
            formatter,
            "{:02}:{:02}:{:02}",
            self.hour(),
            self.minute(),
            self.second()
        )?;
        if self.fsp > 0 {
            let fraction = format!("{:06}", self.microsecond());
            write!(
                formatter,
                ".{}",
                &fraction[..usize::try_from(self.fsp).expect("positive duration FSP")]
            )?;
        }
        Ok(())
    }
}

/// A duration value after source `RoundFrac` normalization.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RoundedDuration {
    nanoseconds: i64,
    fsp: i64,
}

/// A successfully parsed MySQL duration literal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParsedDuration {
    nanoseconds: i64,
    fsp: i64,
    overflow: Option<DurationOverflow>,
    truncated: bool,
    datetime_truncated: bool,
}

impl ParsedDuration {
    /// Returns the signed nanosecond value after FSP rounding and range clamp.
    pub const fn nanoseconds(self) -> i64 {
        self.nanoseconds
    }

    /// Returns the normalized fractional-seconds precision.
    pub const fn fsp(self) -> i64 {
        self.fsp
    }

    /// Returns the range overflow direction, if the source would warn/error.
    pub const fn overflow(self) -> Option<DurationOverflow> {
        self.overflow
    }

    /// Returns whether the source reported `ErrTruncatedWrongVal`.
    pub const fn truncated(self) -> bool {
        self.truncated
    }

    /// Returns whether the datetime fallback's `ParseDatetime` appended its
    /// own "Truncated incorrect datetime value" warning.
    pub const fn datetime_truncated(self) -> bool {
        self.datetime_truncated
    }

    /// Returns the pure source-side event for this parsed duration.
    pub const fn event(self) -> Option<DurationParseEvent> {
        match self.overflow {
            Some(direction) => Some(DurationParseEvent::Overflow(direction)),
            None if self.truncated => Some(DurationParseEvent::Truncated),
            None => None,
        }
    }
}

impl RoundedDuration {
    /// Returns the rounded signed nanosecond count.
    pub const fn nanoseconds(self) -> i64 {
        self.nanoseconds
    }

    /// Returns the normalized fractional-seconds precision.
    pub const fn fsp(self) -> i64 {
        self.fsp
    }
}

/// Direction of a source `ErrTruncatedWrongVal` duration clamp.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DurationOverflow {
    /// The input was above [`MAX_TIME_NANOS`].
    Positive,
    /// The input was below [`MIN_TIME_NANOS`].
    Negative,
}

/// An error from source-compatible duration FSP rounding.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DurationRoundError {
    /// The target precision follows `CheckFsp`'s invalid-negative path.
    InvalidFsp(FspError),
    /// The rounded nanosecond value does not fit an `i64` duration.
    Overflow,
}

impl fmt::Display for DurationRoundError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFsp(error) => error.fmt(formatter),
            Self::Overflow => formatter.write_str("rounded duration is out of range"),
        }
    }
}

impl Error for DurationRoundError {}

/// An error or routing signal produced while parsing a duration literal.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DurationParseError {
    /// The requested target FSP is invalid.
    InvalidFsp(FspError),
    /// The duration grammar rejected an input that the source routes to its
    /// datetime parser. The calendar conversion and session policy belong to
    /// a higher layer; this typed signal preserves that routing decision.
    DateTimeFallback(DurationDateTimeFallbackKind),
    /// The literal does not match the dependency-closed duration grammar.
    InvalidFormat,
    /// The value rounded to its precision does not fit a duration.
    NumericOverflow,
    /// The fractional byte parser rejected its input.
    Fraction(FspError),
}

/// Error from complete duration parsing, including datetime fallback.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DurationValueError {
    /// The duration grammar failed.
    Duration(DurationParseError),
    /// The datetime fallback failed.
    Time(TimeError),
}

impl fmt::Display for DurationValueError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Duration(error) => error.fmt(formatter),
            Self::Time(error) => error.fmt(formatter),
        }
    }
}

impl Error for DurationValueError {}

impl fmt::Display for DurationParseError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFsp(error) | Self::Fraction(error) => error.fmt(formatter),
            Self::DateTimeFallback(_) => {
                formatter.write_str("duration literal requires datetime fallback")
            }
            Self::InvalidFormat => formatter.write_str("invalid duration format"),
            Self::NumericOverflow => formatter.write_str("duration component is out of range"),
        }
    }
}

impl Error for DurationParseError {}

/// Shape selected by Go `canFallbackToDateTime` after duration parsing fails.
///
/// This enum intentionally carries no calendar values. A higher-level parser
/// must perform the actual date/datetime conversion and attach SQL warning or
/// session context policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DurationDateTimeFallbackKind {
    /// A contiguous twelve-digit datetime literal.
    Compact12,
    /// A contiguous fourteen-digit datetime literal.
    Compact14,
    /// Three digit fields separated by source punctuation, followed by a
    /// space or `T` time separator.
    Separated,
}

/// Pure source-side event classification for duration parsing and range
/// handling.
///
/// These events intentionally contain no warning text, SQL mode, or session
/// mutation. The owning session/executor layer decides whether an event is a
/// warning, statement error, or fallback route.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DurationParseEvent {
    /// The duration was clamped to a MySQL `TIME` endpoint.
    Overflow(DurationOverflow),
    /// The source selected datetime parsing after duration parsing failed.
    DateTimeFallback(DurationDateTimeFallbackKind),
    /// The source returned `ErrTruncatedWrongVal` for malformed/trailing
    /// duration input.
    Truncated,
}

impl DurationParseError {
    /// Returns the source-side event represented by this parse result.
    ///
    /// Invalid FSP is a direct parameter error, not an
    /// `ErrTruncatedWrongVal` warning. Other parse-shape and fraction errors
    /// follow the source's truncation branch.
    pub const fn event(&self) -> Option<DurationParseEvent> {
        match self {
            Self::InvalidFsp(_) => None,
            Self::DateTimeFallback(kind) => Some(DurationParseEvent::DateTimeFallback(*kind)),
            Self::InvalidFormat | Self::NumericOverflow | Self::Fraction(_) => {
                Some(DurationParseEvent::Truncated)
            }
        }
    }
}

/// Result of Go `TruncateOverflowMySQLTime`'s clamp operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DurationRangeResult {
    value: i64,
    overflow: Option<DurationOverflow>,
}

impl DurationRangeResult {
    /// Returns the clamped or unchanged duration in nanoseconds.
    pub const fn value(self) -> i64 {
        self.value
    }

    /// Returns the overflow direction, if the source would return an error.
    pub const fn overflow(self) -> Option<DurationOverflow> {
        self.overflow
    }

    /// Returns the pure source-side event for this range result.
    pub const fn event(self) -> Option<DurationParseEvent> {
        match self.overflow {
            Some(direction) => Some(DurationParseEvent::Overflow(direction)),
            None => None,
        }
    }

    const fn unchanged(value: i64) -> Self {
        Self {
            value,
            overflow: None,
        }
    }
}

/// Clamps a duration to TiDB's MySQL `TIME` range.
///
/// This is the value/error part of Go `TruncateOverflowMySQLTime`: callers
/// receive the endpoint value together with an explicit overflow direction.
/// Turning that direction into a warning or statement error remains outside
/// this dependency-leaf API.
pub const fn truncate_overflow_mysql_time(value: i64) -> DurationRangeResult {
    if value > MAX_TIME_NANOS {
        return DurationRangeResult {
            value: MAX_TIME_NANOS,
            overflow: Some(DurationOverflow::Positive),
        };
    }
    if value < MIN_TIME_NANOS {
        return DurationRangeResult {
            value: MIN_TIME_NANOS,
            overflow: Some(DurationOverflow::Negative),
        };
    }
    DurationRangeResult::unchanged(value)
}

/// Go `ParseDuration` up to its datetime fallback.
///
/// Text the duration grammar refuses, or accepts only by cutting or clamping,
/// is a datetime when it is shaped like one: the caller parses it, see
/// [`DurationParseError::DateTimeFallback`]. Otherwise a cut or clamped value
/// comes with its [`ParsedDuration::event`].
pub fn parse_duration(input: &[u8], target_fsp: i64) -> Result<ParsedDuration, DurationParseError> {
    let fsp = check_fsp(target_fsp).map_err(DurationParseError::InvalidFsp)?;
    let input = trim_space(input);
    let matched = match_duration(input, fsp);
    if !matches!(&matched, Ok(parsed) if parsed.event().is_none()) {
        if let Some(kind) = can_fallback_to_date_time(input) {
            return Err(DurationParseError::DateTimeFallback(kind));
        }
    }
    matched
}

/// Go `matchDuration`.
fn match_duration(input: &[u8], fsp: i64) -> Result<ParsedDuration, DurationParseError> {
    let (negative, rest) = match input.strip_prefix(b"-") {
        Some(rest) => (true, rest),
        None => (false, input),
    };
    let rest = space0(rest);
    let chars_len = rest.len();
    let (mut hhmmss, rest) = match_day_hhmmss(rest)
        .or_else(|| match_hhmmss_delimited(rest, true))
        .or_else(|| match_hhmmss_compact(rest))
        .ok_or(DurationParseError::InvalidFormat)?;
    let (overflow, microseconds, rest) = match_frac(space0(rest), fsp)?;
    if !rest.is_empty() && chars_len >= 12 {
        return Err(DurationParseError::InvalidFormat);
    }
    if overflow {
        hhmmss_add_overflow(&mut hhmmss);
    }
    let [hours, minutes, seconds] = hhmmss;
    if minutes >= 60 || seconds >= 60 {
        return Err(DurationParseError::InvalidFormat);
    }
    let range = if hours > TIME_MAX_HOUR {
        truncate_overflow_mysql_time(if negative { i64::MIN } else { i64::MAX })
    } else {
        // Go's `int` and `time.Duration` wrap.
        let nanoseconds = hours
            .wrapping_mul(3_600)
            .wrapping_add(minutes * 60 + seconds)
            .wrapping_mul(1_000_000_000)
            .wrapping_add(microseconds * 1_000);
        truncate_overflow_mysql_time(if negative {
            nanoseconds.wrapping_neg()
        } else {
            nanoseconds
        })
    };
    Ok(ParsedDuration {
        nanoseconds: range.value,
        fsp,
        overflow: range.overflow,
        truncated: !rest.is_empty(),
        datetime_truncated: false,
    })
}

/// Go `parser.Space0`.
fn space0(input: &[u8]) -> &[u8] {
    let spaces = input.iter().take_while(|&&byte| is_space_byte(byte)).count();
    &input[spaces..]
}

/// Go `parser.Digit(input, 0)`: the leading digits and the rest.
fn digits(input: &[u8]) -> (&[u8], &[u8]) {
    let digits = input.iter().take_while(|byte| byte.is_ascii_digit()).count();
    input.split_at(digits)
}

/// Go `parser.Number`: at least one digit, and a value that fits an `int`.
fn number(input: &[u8]) -> Option<(i64, &[u8])> {
    let (digits, rest) = digits(input);
    let number = std::str::from_utf8(digits).ok()?.parse().ok()?;
    Some((number, rest))
}

/// Go `matchColon`: a colon with spaces on either side.
fn match_colon(input: &[u8]) -> Option<&[u8]> {
    space0(input).strip_prefix(b":").map(space0)
}

/// Go `matchDayHHMMSS`, the days already in the hours.
fn match_day_hhmmss(input: &[u8]) -> Option<([i64; 3], &[u8])> {
    let (day, rest) = number(input)?;
    let after_space = space0(rest);
    if after_space.len() == rest.len() {
        return None;
    }
    let (mut hhmmss, rest) = match_hhmmss_delimited(after_space, false)?;
    hhmmss[0] = hhmmss[0].wrapping_add(day.wrapping_mul(24));
    Some((hhmmss, rest))
}

/// Go `matchHHMMSSDelimited`.
fn match_hhmmss_delimited(input: &[u8], require_colon: bool) -> Option<([i64; 3], &[u8])> {
    let (hour, mut rest) = number(input)?;
    let mut hhmmss = [hour, 0, 0];
    for index in 1..3 {
        let Some(after_colon) = match_colon(rest) else {
            if index == 1 && require_colon {
                return None;
            }
            break;
        };
        (hhmmss[index], rest) = number(after_colon)?;
    }
    Some((hhmmss, rest))
}

/// Go `matchHHMMSSCompact`: one number read as `HHMMSS`.
fn match_hhmmss_compact(input: &[u8]) -> Option<([i64; 3], &[u8])> {
    let (number, rest) = number(input)?;
    Some(([number / 10_000, number / 100 % 100, number % 100], rest))
}

/// Go `matchFrac`: whether the rounded fraction carries into the seconds, its
/// microseconds, and the rest.
fn match_frac(input: &[u8], fsp: i64) -> Result<(bool, i64, &[u8]), DurationParseError> {
    let Some(fraction) = input.strip_prefix(b".") else {
        return Ok((false, 0, input));
    };
    let (digits, rest) = digits(fraction);
    let (microseconds, overflow) =
        parse_frac(digits, fsp).map_err(DurationParseError::Fraction)?;
    Ok((overflow, microseconds, rest))
}

/// Go `hhmmssAddOverflow`: one more second.
fn hhmmss_add_overflow(hhmmss: &mut [i64; 3]) {
    for index in [2, 1] {
        hhmmss[index] += 1;
        if hhmmss[index] != 60 {
            return;
        }
        hhmmss[index] = 0;
    }
    hhmmss[0] = hhmmss[0].wrapping_add(1);
}

/// Parses the complete Go `ParseDuration` surface, including datetime fallback.
pub fn parse_mysql_duration<TZ: TimeZone>(
    input: impl AsRef<[u8]>,
    target_fsp: i64,
    timezone: &TZ,
    allow_zero_in_date: bool,
    allow_invalid_date: bool,
) -> Result<ParsedDuration, DurationValueError> {
    let input = input.as_ref();
    match parse_duration(input, target_fsp) {
        Ok(parsed) => Ok(parsed),
        Err(DurationParseError::DateTimeFallback(_)) => {
            // Go ParseDuration parses at the input's precision, extracts the
            // clock, then rounds TIME. Rounding the calendar first loses a
            // carry such as 23:59:59.999999 -> 24:00:00.
            let datetime =
                crate::parse_datetime(input, timezone, allow_zero_in_date, allow_invalid_date)
                    .map_err(DurationValueError::Time)?;
            let duration = datetime.time.to_duration().map_err(DurationValueError::Time)?;
            let duration = duration.round_frac(target_fsp).map_err(|error| {
                DurationValueError::Duration(match error {
                    DurationRoundError::InvalidFsp(error) => DurationParseError::InvalidFsp(error),
                    DurationRoundError::Overflow => DurationParseError::NumericOverflow,
                })
            })?;
            Ok(ParsedDuration {
                nanoseconds: duration.nanoseconds(),
                fsp: duration.fsp(),
                overflow: None,
                truncated: false,
                datetime_truncated: datetime.truncated,
            })
        }
        // Source `ParseDuration` has exactly two malformed-input outcomes:
        // leftover bytes after a successful grammar match keep the parsed
        // value and warn (handled inside `parse_duration`), and every other
        // rejection is NULL plus `ErrTruncatedWrongVal`. There is no
        // leading-digit re-parse.
        Err(error) => Err(DurationValueError::Duration(error)),
    }
}

/// Classifies the exact shape accepted by Go `canFallbackToDateTime`.
///
/// The input must already have the outer whitespace removed, as it is at the
/// call site in Go `ParseDuration`. The source parser treats each byte as a
/// Unicode code point; for the 0..255 range that means ASCII digits and the
/// Latin-1 punctuation code points listed by [`is_punct_byte`].
pub fn can_fallback_to_date_time(input: &[u8]) -> Option<DurationDateTimeFallbackKind> {
    let first_len = digits(input).0.len();
    if first_len == 0 {
        return None;
    }
    match first_len {
        12 => return Some(DurationDateTimeFallbackKind::Compact12),
        14 => return Some(DurationDateTimeFallbackKind::Compact14),
        _ => {}
    }

    let mut index = first_len;
    if !consume_source_punctuation(input, &mut index) {
        return None;
    }
    let second_len = digits(&input[index..]).0.len();
    if second_len == 0 {
        return None;
    }
    index += second_len;
    if !consume_source_punctuation(input, &mut index) {
        return None;
    }
    let third_len = digits(&input[index..]).0.len();
    if third_len == 0 {
        return None;
    }
    index += third_len;
    match input.get(index) {
        Some(b' ' | b'T') => Some(DurationDateTimeFallbackKind::Separated),
        _ => None,
    }
}

/// Boolean form of [`classify_duration_datetime_fallback`] for callers that
/// only need the source `canFallbackToDateTime` predicate.
pub fn can_fallback_to_datetime(input: &[u8]) -> bool {
    can_fallback_to_date_time(input).is_some()
}

fn consume_source_punctuation(input: &[u8], index: &mut usize) -> bool {
    if input
        .get(*index)
        .is_some_and(|byte| is_punct_byte(*byte))
    {
        *index += 1;
        true
    } else {
        false
    }
}

/// Rounds duration nanoseconds using Go `Duration.RoundFrac`'s nearest-value
/// rule and returns normalized FSP metadata. Non-halfway values round away
/// from zero when their magnitude is past the midpoint; an exact negative
/// halfway value rounds toward zero because Go delegates to `Time.Round`,
/// whose tie rule is toward positive infinity.
///
/// The target FSP is normalized first, then compared with `current_fsp`,
/// matching Go's early return. A target FSP above six is clamped by
/// [`check_fsp`]; invalid negative values are returned as a typed error. The
/// function does not apply MySQL range clamping or statement warning policy.
pub fn round_duration_fsp(
    nanoseconds: i64,
    current_fsp: i64,
    target_fsp: i64,
) -> Result<RoundedDuration, DurationRoundError> {
    let fsp = check_fsp(target_fsp).map_err(DurationRoundError::InvalidFsp)?;
    if current_fsp == fsp {
        return Ok(RoundedDuration { nanoseconds, fsp });
    }
    let unit = 10_i128.pow((9 - fsp) as u32);
    let half = unit / 2;
    let value = i128::from(nanoseconds);
    let rounded_units = if value >= 0 {
        (value + half) / unit
    } else {
        // Rust integer division truncates toward zero. Subtracting one from
        // the positive magnitude before division makes an exact half round
        // toward zero while any remainder strictly above half rounds away.
        let magnitude = -value;
        -((magnitude + half - 1) / unit)
    };
    let rounded = rounded_units * unit;
    let nanoseconds = i64::try_from(rounded).map_err(|_| DurationRoundError::Overflow)?;
    Ok(RoundedDuration { nanoseconds, fsp })
}
