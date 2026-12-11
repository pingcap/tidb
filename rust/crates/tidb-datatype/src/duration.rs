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
    /// A numeric component does not fit the parser's unsigned accumulator.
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

/// Parses the source's dependency-closed `[-]HH:MM[:SS][.fraction]` and
/// compact `[-]HHMMSS[.fraction]` grammars.
///
/// A day prefix (`D HH[:MM[:SS]]`) is also accepted because Go's
/// `matchDayHHMMSS` feeds it through the same duration path. Date/datetime
/// calendar conversion, statement warnings, and session context are
/// deliberately not included. Date-shaped input returns a typed
/// [`DurationParseError::DateTimeFallback`] signal. Values beyond MySQL's
/// `TIME` range are clamped and exposed via [`ParsedDuration::overflow`],
/// matching the source value/error split; callers can consume
/// [`ParsedDuration::event`] without importing SQL warning policy.
pub fn parse_duration(input: &[u8], target_fsp: i64) -> Result<ParsedDuration, DurationParseError> {
    let fsp = check_fsp(target_fsp).map_err(DurationParseError::InvalidFsp)?;
    let input = trim_ascii_space(input);
    if input.is_empty() {
        return Err(DurationParseError::InvalidFormat);
    }
    if let Some(kind) = can_fallback_to_date_time(input) {
        return Err(DurationParseError::DateTimeFallback(kind));
    }
    let mut index = 0;
    let negative = input.first() == Some(&b'-');
    if negative {
        index += 1;
        skip_ascii_space(input, &mut index);
    }

    // Source `matchDuration` measures `charsLen` after the sign and its
    // padding, and later uses it to decide whether trailing bytes are a
    // warning or a NULL.
    let chars_len = input.len() - index;

    let first = parse_duration_number(input, &mut index)?;
    let before_space = index;
    skip_ascii_space(input, &mut index);
    let day_form =
        index != before_space && input.get(index).is_some_and(|byte| byte.is_ascii_digit());
    let (mut hours, mut minutes, mut seconds) = if day_form {
        let day = first;
        let hour = parse_duration_number(input, &mut index)?;
        let hours = day
            .checked_mul(24)
            .and_then(|value| value.checked_add(hour))
            .ok_or(DurationParseError::NumericOverflow)?;
        (hours, 0, 0)
    } else {
        (first, 0, 0)
    };

    if consume_duration_colon(input, &mut index) {
        minutes = parse_duration_number(input, &mut index)?;
        if consume_duration_colon(input, &mut index) {
            seconds = parse_duration_number(input, &mut index)?;
        }
    } else if !day_form {
        // Source `matchHHMMSSCompact` derives HH/MM/SS from the complete
        // numeric token, preserving short forms such as `1`, `12`, and `112`.
        hours = first / 10_000;
        minutes = (first / 100) % 100;
        seconds = first % 100;
    }

    // Source `matchDuration` applies `parser.Space0` before the fraction and
    // never again afterwards, so trailing padding is part of the leftover.
    skip_ascii_space(input, &mut index);
    let mut microseconds = 0_i64;
    if input.get(index) == Some(&b'.') {
        index += 1;
        let start = index;
        while input.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
        // Source `matchFrac` reads `parser.Digit(rest, 0)`, so an empty digit
        // run is legal and `ParseFrac("")` yields a zero fraction.
        let (fraction, overflow) =
            parse_frac(&input[start..index], fsp).map_err(DurationParseError::Fraction)?;
        microseconds = fraction;
        if overflow {
            seconds = seconds
                .checked_add(1)
                .ok_or(DurationParseError::NumericOverflow)?;
            if seconds == 60 {
                seconds = 0;
                minutes = minutes
                    .checked_add(1)
                    .ok_or(DurationParseError::NumericOverflow)?;
                if minutes == 60 {
                    minutes = 0;
                    // Carrying into hours is source `hhmmssAddOverflow`.
                    hours = hours
                        .checked_add(1)
                        .ok_or(DurationParseError::NumericOverflow)?;
                }
            }
        }
    }
    // Source order: the leftover verdict runs before `checkHHMMSS`. Long
    // literals (`charsLen >= 12`) with leftover bytes are NULL; shorter ones
    // keep the parsed value and only raise `ErrTruncatedWrongVal`.
    let leftover = index != input.len();
    if leftover && chars_len >= 12 {
        return Err(DurationParseError::InvalidFormat);
    }
    if minutes > 59 || seconds > 59 {
        return Err(DurationParseError::InvalidFormat);
    }
    let mut parsed =
        parsed_duration_from_parts(negative, hours, minutes, seconds, microseconds, fsp)?;
    parsed.truncated |= leftover;
    Ok(parsed)
}

/// Parses the complete Go `ParseDuration` surface, including datetime fallback.
pub fn parse_mysql_duration<TZ: TimeZone>(
    input: &str,
    target_fsp: i64,
    timezone: &TZ,
    allow_zero_in_date: bool,
    allow_invalid_date: bool,
) -> Result<ParsedDuration, DurationValueError> {
    match parse_duration(input.as_bytes(), target_fsp) {
        Ok(parsed) => Ok(parsed),
        Err(DurationParseError::DateTimeFallback(_)) => {
            // Go ParseDuration parses at the input's precision, extracts the
            // clock, then rounds TIME. Rounding the calendar first loses a
            // carry such as 23:59:59.999999 -> 24:00:00.
            let datetime =
                crate::parse_datetime(input, timezone, allow_zero_in_date, allow_invalid_date)
                    .map_err(DurationValueError::Time)?;
            let duration = datetime
                .time
                .to_duration()
                .map_err(DurationValueError::Time)?;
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
/// Latin-1 punctuation code points listed by [`is_source_punctuation`].
pub fn can_fallback_to_date_time(input: &[u8]) -> Option<DurationDateTimeFallbackKind> {
    let first_len = source_digit_prefix(input);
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
    let second_len = source_digit_prefix(&input[index..]);
    if second_len == 0 {
        return None;
    }
    index += second_len;
    if !consume_source_punctuation(input, &mut index) {
        return None;
    }
    let third_len = source_digit_prefix(&input[index..]);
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

fn source_digit_prefix(input: &[u8]) -> usize {
    input
        .iter()
        .take_while(|byte| byte.is_ascii_digit())
        .count()
}

fn consume_source_punctuation(input: &[u8], index: &mut usize) -> bool {
    if input
        .get(*index)
        .is_some_and(|byte| is_source_punctuation(*byte))
    {
        *index += 1;
        true
    } else {
        false
    }
}

fn is_source_punctuation(byte: u8) -> bool {
    matches!(
        byte,
        b'!' | b'"'
            | b'#'
            | b'%'
            | b'&'
            | b'\''
            | b'('
            | b')'
            | b'*'
            | b','
            | b'-'
            | b'.'
            | b'/'
            | b':'
            | b';'
            | b'?'
            | b'@'
            | b'['
            | b'\\'
            | b']'
            | b'_'
            | b'{'
            | b'}'
            | 0xA1
            | 0xA7
            | 0xAB
            | 0xB6
            | 0xB7
            | 0xBB
            | 0xBF
    )
}

fn parsed_duration_from_parts(
    negative: bool,
    hours: u64,
    minutes: u64,
    seconds: u64,
    microseconds: i64,
    fsp: i64,
) -> Result<ParsedDuration, DurationParseError> {
    let magnitude = i128::from(hours) * 3_600 * 1_000_000_000
        + i128::from(minutes) * 60 * 1_000_000_000
        + i128::from(seconds) * 1_000_000_000
        + i128::from(microseconds) * 1_000;
    let signed = if negative { -magnitude } else { magnitude };
    let range = if signed > i128::from(i64::MAX) {
        DurationRangeResult {
            value: MAX_TIME_NANOS,
            overflow: Some(DurationOverflow::Positive),
        }
    } else if signed < i128::from(i64::MIN) {
        DurationRangeResult {
            value: MIN_TIME_NANOS,
            overflow: Some(DurationOverflow::Negative),
        }
    } else {
        truncate_overflow_mysql_time(signed as i64)
    };
    Ok(ParsedDuration {
        nanoseconds: range.value,
        fsp,
        overflow: range.overflow,
        truncated: false,
        datetime_truncated: false,
    })
}

fn parse_duration_number(input: &[u8], index: &mut usize) -> Result<u64, DurationParseError> {
    let start = *index;
    let mut value = 0_u64;
    while let Some(byte) = input.get(*index).copied() {
        if !byte.is_ascii_digit() {
            break;
        }
        value = value
            .checked_mul(10)
            .and_then(|value| value.checked_add(u64::from(byte - b'0')))
            .ok_or(DurationParseError::NumericOverflow)?;
        *index += 1;
    }
    if *index == start {
        return Err(DurationParseError::InvalidFormat);
    }
    Ok(value)
}

fn consume_duration_colon(input: &[u8], index: &mut usize) -> bool {
    skip_ascii_space(input, index);
    if input.get(*index) != Some(&b':') {
        return false;
    }
    *index += 1;
    skip_ascii_space(input, index);
    true
}

fn skip_ascii_space(input: &[u8], index: &mut usize) {
    while input.get(*index).is_some_and(u8::is_ascii_whitespace) {
        *index += 1;
    }
}

fn trim_ascii_space(input: &[u8]) -> &[u8] {
    let mut start = 0;
    let mut end = input.len();
    while input.get(start).is_some_and(u8::is_ascii_whitespace) {
        start += 1;
    }
    while end > start && input.get(end - 1).is_some_and(u8::is_ascii_whitespace) {
        end -= 1;
    }
    &input[start..end]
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
