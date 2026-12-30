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

use std::cmp::Ordering;
use std::fmt;

use chrono::{DateTime, Datelike, Duration as ChronoDuration, Local, TimeZone, Timelike, Utc};

use crate::{
    check_fsp, get_last_day, CoreTime, Decimal, FspError, MySqlDuration,
    TimeConversionError,
};

const MONTH_NAMES: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];

/// MySQL temporal type carried by [`Time`].
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum TimeType {
    /// `DATE`.
    Date,
    /// `DATETIME`.
    DateTime,
    /// `TIMESTAMP`.
    Timestamp,
}

impl From<crate::FieldTypeCode> for TimeType {
    /// The time type of a DATE, DATETIME or TIMESTAMP column, which Go keeps
    /// as the column type byte itself (`Time.SetType`).
    fn from(code: crate::FieldTypeCode) -> Self {
        match code {
            crate::FieldTypeCode::Date => Self::Date,
            crate::FieldTypeCode::Timestamp => Self::Timestamp,
            _ => Self::DateTime,
        }
    }
}

/// TiDB date/datetime/timestamp value.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct Time {
    core: CoreTime,
    kind: TimeType,
    fsp: u8,
}

/// Parsed trailing timezone fields from a temporal literal.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TimezoneSuffix {
    /// Byte index at which the suffix begins.
    pub index: usize,
    /// `+` or `-`, absent for `Z`.
    pub sign: Option<char>,
    /// Two-digit hour, absent for `Z`.
    pub hour: Option<String>,
    /// Whether the source used `:`.
    pub has_colon: bool,
    /// Two-digit minute when present.
    pub minute: Option<String>,
}

/// Temporal construction or conversion failure.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TimeError {
    /// Fractional-seconds precision was outside TiDB's accepted domain.
    InvalidFsp(FspError),
    /// One calendar field exceeded its representable or valid range.
    OutOfRange(&'static str),
    /// Calendar-to-timezone conversion failed.
    Conversion(TimeConversionError),
    /// A zero month or day is forbidden by the conversion flags.
    ZeroInDate,
    /// An all-zero numeric date is forbidden by `FlagIgnoreZeroDateErr`.
    ZeroDate,
    /// Month/day fields do not form an accepted MySQL date.
    InvalidDate,
    /// An interval amount has a fraction its unit drops (Go
    /// `ErrTruncatedWrongVal`).
    Truncated,
    /// A delimited date part is not an integer: the `strconv.Atoi` error Go's
    /// `scanTimeArgs` returns as is (its text, `strconv.Atoi: parsing "01x":
    /// invalid syntax`), which a string-to-time cast reports as
    /// `ErrIncorrectDatetimeValue` with the raw text.
    Syntax(String),
    /// Hour/minute/second fields exceed MySQL's clock range.
    InvalidClock,
    /// TIMESTAMP falls outside TiDB's UTC storage range.
    TimestampOutOfRange,
    /// A TIMESTAMP clock that daylight saving skips (Go
    /// `ErrTimestampInDSTTransition`), with the clock of the transition.
    TimestampInDSTTransition(CoreTime),
    /// A temporal operation received an unsupported interval unit.
    InvalidUnit(String),
}

impl fmt::Display for TimeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFsp(error) => error.fmt(formatter),
            Self::OutOfRange(field) => write!(formatter, "time {field} is out of range"),
            Self::Conversion(error) => error.fmt(formatter),
            Self::ZeroInDate => formatter.write_str("zero month or day in date"),
            Self::ZeroDate => formatter.write_str("zero date"),
            Self::InvalidDate => formatter.write_str("invalid MySQL date"),
            Self::Truncated => formatter.write_str("truncated interval amount"),
            Self::Syntax(message) => formatter.write_str(message),
            Self::InvalidClock => formatter.write_str("invalid MySQL clock"),
            Self::TimestampOutOfRange => formatter.write_str("timestamp is out of range"),
            Self::TimestampInDSTTransition(_) => {
                formatter.write_str("timestamp is in a daylight saving transition")
            }
            Self::InvalidUnit(unit) => write!(formatter, "invalid unit {unit}"),
        }
    }
}

impl std::error::Error for TimeError {}

impl From<TimeConversionError> for TimeError {
    fn from(error: TimeConversionError) -> Self {
        Self::Conversion(error)
    }
}

/// Go `types.FromGoTime`: the wall clock of an instant in its own time zone,
/// rounded to the microsecond.
pub fn from_go_time<TZ: TimeZone>(value: DateTime<TZ>) -> CoreTime {
    let value = value + ChronoDuration::nanoseconds(500);
    CoreTime::from_date(
        value.year() as u16,
        value.month() as u8,
        value.day() as u8,
        value.hour() as u8,
        value.minute() as u8,
        value.second() as u8,
        value.nanosecond() / 1_000,
    )
}

/// Go `types.RoundFrac`: `value` rounded half up to `fsp` fractional digits.
pub fn round_frac<TZ: TimeZone>(
    value: DateTime<TZ>,
    fsp: i64,
) -> Result<DateTime<TZ>, TimeError> {
    let fsp = check_fsp(fsp).map_err(TimeError::InvalidFsp)?;
    let quantum = 10_i64.pow((9 - fsp) as u32);
    let nanosecond = i64::from(value.nanosecond());
    let rounded = (nanosecond + quantum / 2) / quantum * quantum;
    value
        .checked_add_signed(ChronoDuration::nanoseconds(rounded - nanosecond))
        .ok_or(TimeError::OutOfRange("rounded value"))
}

/// Go `types.TruncateFrac`: `value` cut to `fsp` fractional digits.
pub fn truncate_frac<TZ: TimeZone>(
    value: DateTime<TZ>,
    fsp: i64,
) -> Result<DateTime<TZ>, TimeError> {
    let fsp = check_fsp(fsp).map_err(TimeError::InvalidFsp)?;
    let quantum = 10_i64.pow((9 - fsp) as u32);
    let nanosecond = i64::from(value.nanosecond());
    value
        .checked_sub_signed(ChronoDuration::nanoseconds(nanosecond % quantum))
        .ok_or(TimeError::OutOfRange("truncated value"))
}

impl Time {
    /// Go's repeated rule "Truncate hh:mm:ss part if the type is Date": this
    /// time as a value of `kind`.
    #[must_use]
    pub fn truncated_for(mut self, kind: TimeType) -> Self {
        if kind == TimeType::Date {
            let core = self.core_time();
            self.set_core_time(CoreTime::from_date(core.year() as u16, core.month(), core.day(), 0, 0, 0, 0));
        }
        self
    }

    /// Constructs a temporal value from its internal calendar fields.
    pub fn new(core: CoreTime, kind: TimeType, fsp: i64) -> Result<Self, TimeError> {
        let fsp = if kind == TimeType::Date {
            0
        } else {
            check_fsp(fsp).map_err(TimeError::InvalidFsp)? as u8
        };
        Ok(Self { core, kind, fsp })
    }

    /// Constructs and bit-width-checks all calendar fields.
    #[allow(clippy::too_many_arguments)]
    pub fn from_date_checked(
        year: i32,
        month: i32,
        day: i32,
        hour: i32,
        minute: i32,
        second: i32,
        microsecond: i32,
        kind: TimeType,
        fsp: i64,
    ) -> Result<Self, TimeError> {
        for (name, value, limit) in [
            ("year", year, 1 << 14),
            ("month", month, 1 << 4),
            ("day", day, 1 << 5),
            ("hour", hour, 1 << 5),
            ("minute", minute, 1 << 6),
            ("second", second, 1 << 6),
            ("microsecond", microsecond, 1 << 20),
        ] {
            if !(0..limit).contains(&value) {
                return Err(TimeError::OutOfRange(name));
            }
        }
        Self::new(
            CoreTime::from_date(
                year as u16,
                month as u8,
                day as u8,
                hour as u8,
                minute as u8,
                second as u8,
                microsecond as u32,
            ),
            kind,
            fsp,
        )
    }

    /// Go `Time.GoTime(loc)`: the wall-clock fields in `timezone`, refusing
    /// a value `gotime.Date` would normalize (a zero month or day, a day past
    /// the month's end, a local time in a transition gap).
    ///
    /// # Errors
    /// The fields do not name one instant in `timezone`.
    pub fn go_time<TZ: TimeZone>(self, timezone: &TZ) -> Result<DateTime<TZ>, TimeError> {
        Ok(self.core.to_datetime(timezone)?)
    }

    /// Returns the internal calendar fields.
    pub const fn core_time(self) -> CoreTime {
        self.core
    }

    /// Replaces the internal calendar fields.
    pub fn set_core_time(&mut self, core: CoreTime) {
        self.core = core;
    }

    /// Returns `DATE`, `DATETIME`, or `TIMESTAMP`.
    pub const fn kind(self) -> TimeType {
        self.kind
    }

    /// Changes the temporal type; DATE forces FSP zero.
    pub fn set_kind(&mut self, kind: TimeType) {
        self.kind = kind;
        if kind == TimeType::Date {
            self.fsp = 0;
        }
    }

    /// Returns fractional-seconds precision.
    pub const fn fsp(self) -> u8 {
        self.fsp
    }

    /// Changes fractional-seconds precision; DATE remains zero.
    pub fn set_fsp(&mut self, fsp: i64) -> Result<(), TimeError> {
        if self.kind == TimeType::Date {
            return Ok(());
        }
        self.fsp = check_fsp(fsp).map_err(TimeError::InvalidFsp)? as u8;
        Ok(())
    }

    /// Returns hour, minute, and second.
    pub const fn clock(self) -> (u8, u8, u8) {
        (self.core.hour(), self.core.minute(), self.core.second())
    }

    /// Returns whether all calendar/time fields are zero.
    pub fn is_zero(self) -> bool {
        self.core == CoreTime::default()
    }

    /// Returns whether month or day is zero.
    pub const fn invalid_zero(self) -> bool {
        self.core.month() == 0 || self.core.day() == 0
    }

    /// Compares calendar fields and microseconds.
    #[inline]
    pub fn compare(self, other: Self) -> Ordering {
        self.core.compare(other.core)
    }

    /// Parses and compares a temporal string with TiDB's maximum FSP.
    pub fn compare_string<TZ: TimeZone>(
        self,
        input: impl AsRef<[u8]>,
        allow_zero_in_date: bool,
        allow_invalid_date: bool,
        timezone: &TZ,
    ) -> Result<Ordering, TimeError> {
        let other = crate::parse_time(
            input,
            self.kind,
            6,
            false,
            allow_zero_in_date,
            allow_invalid_date,
            timezone,
        )?
        .time;
        Ok(self.compare(other))
    }

    /// Returns the exact packed `uint64` representation of Go `types.Time`.
    pub const fn go_raw(self) -> u64 {
        let metadata = match self.kind {
            TimeType::Date => 0b1110,
            TimeType::DateTime => (self.fsp as u64) << 1,
            TimeType::Timestamp => ((self.fsp as u64) << 1) | 1,
        };
        self.core.raw() | metadata
    }

    /// Decodes the exact packed `uint64` representation of Go `types.Time`.
    pub fn from_go_raw(raw: u64) -> Result<Self, TimeError> {
        let metadata = raw & 0b1111;
        let core = CoreTime::from_raw(raw & !0b1111);
        if metadata == 0b1110 {
            return Self::new(core, TimeType::Date, 0);
        }
        let kind = if metadata & 1 == 1 {
            TimeType::Timestamp
        } else {
            TimeType::DateTime
        };
        Self::new(core, kind, (metadata >> 1) as i64)
    }

    /// Decodes Go's unchecked in-memory representation without validating
    /// calendar fields or FSP metadata.
    #[must_use]
    pub const fn from_go_raw_like_go(raw: u64) -> Self {
        let metadata = raw & 0b1111;
        let core = CoreTime::from_raw(raw & !0b1111);
        if metadata == 0b1110 {
            return Self {
                core,
                kind: TimeType::Date,
                fsp: 0,
            };
        }
        Self {
            core,
            kind: if metadata & 1 == 1 {
                TimeType::Timestamp
            } else {
                TimeType::DateTime
            },
            fsp: (metadata >> 1) as u8,
        }
    }

    /// Returns the current local wall-clock value with FSP zero.
    pub fn current(kind: TimeType) -> Self {
        Self {
            core: from_go_time(Local::now()),
            kind,
            fsp: 0,
        }
    }

    /// Converts this wall-clock value between two timezone authorities.
    pub fn convert_time_zone<FromTZ: TimeZone, ToTZ: TimeZone>(
        &mut self,
        from: &FromTZ,
        to: &ToTZ,
    ) -> Result<(), TimeError> {
        if self.is_zero() {
            return Ok(());
        }
        let source = self.core.to_datetime(from)?;
        self.core = from_go_time(source.with_timezone(to));
        Ok(())
    }

    /// Converts the temporal type, adjusting a TIMESTAMP DST gap exactly once.
    ///
    /// The boolean is true when TiDB would return the adjusted value together
    /// with its DST-transition diagnostic.
    pub fn convert_kind<TZ: TimeZone>(
        self,
        kind: TimeType,
        allow_zero_in_date: bool,
        allow_invalid_date: bool,
        timezone: &TZ,
    ) -> Result<(Self, bool), TimeError> {
        let mut converted = self;
        converted.set_kind(kind);
        if self.kind == kind || self.is_zero() {
            return Ok((converted, false));
        }
        match converted.validate(allow_zero_in_date, allow_invalid_date, timezone) {
            Ok(()) => Ok((converted, false)),
            Err(TimeError::TimestampInDSTTransition(adjusted)) => {
                converted.core = adjusted;
                // Go returns `Time{FromGoTime(tAdj)}` (time.go:467): the
                // composite literal zeroes the type and fsp fields, so the
                // adjusted value reverts to DATETIME with fsp 0.
                converted.set_kind(TimeType::DateTime);
                converted.set_fsp(0)?;
                Ok((converted, true))
            }
            Err(error) => Err(error),
        }
    }

    /// Returns whether this value lies outside TiDB's temporal storage bounds.
    pub fn is_overflow<TZ: TimeZone>(self, timezone: &TZ) -> Result<bool, TimeError> {
        if self.kind == TimeType::Timestamp {
            let instant = self.core.adjusted_datetime(timezone)?.with_timezone(&Utc);
            let lower = Utc.timestamp_opt(1, 0).single().expect("valid timestamp");
            let upper = Utc
                .timestamp_opt(2_147_483_647, 999_999_000)
                .single()
                .expect("valid timestamp");
            return Ok(instant < lower || instant > upper);
        }
        let minimum = CoreTime::from_date(1, 1, 1, 0, 0, 0, 0);
        let maximum = CoreTime::from_date(9999, 12, 31, 23, 59, 59, 999_999);
        Ok(self.core.compare(minimum) == Ordering::Less
            || self.core.compare(maximum) == Ordering::Greater)
    }

    /// Serializes the exact JSON number emitted by Go `types.Time`.
    pub fn to_go_json(self) -> String {
        self.go_raw().to_string()
    }

    /// Parses the exact JSON number emitted by Go `types.Time`.
    pub fn from_go_json(input: &str) -> Result<Self, TimeError> {
        let raw = input.parse().map_err(|_| TimeError::InvalidDate)?;
        Self::from_go_raw(raw)
    }

    /// Returns TiDB's numeric DATE/DATETIME representation.
    pub fn to_number(self) -> Decimal {
        if self.is_zero() {
            return Decimal::from_int(0);
        }
        let mut text = if self.kind == TimeType::Date {
            format!(
                "{:04}{:02}{:02}",
                self.core.year(),
                self.core.month(),
                self.core.day()
            )
        } else {
            format!(
                "{:04}{:02}{:02}{:02}{:02}{:02}",
                self.core.year(),
                self.core.month(),
                self.core.day(),
                self.core.hour(),
                self.core.minute(),
                self.core.second()
            )
        };
        if self.kind != TimeType::Date && self.fsp > 0 {
            let fraction = format!("{:06}", self.core.microsecond());
            text.push('.');
            text.push_str(&fraction[..usize::from(self.fsp)]);
        }
        Decimal::from_literal(&text)
    }

    /// Converts DATE/DATETIME/TIMESTAMP clock fields to a MySQL duration.
    pub fn to_duration(self) -> Result<MySqlDuration, TimeError> {
        if self.is_zero() {
            return MySqlDuration::from_nanoseconds(0, 0).map_err(TimeError::InvalidFsp);
        }
        MySqlDuration::new(
            i64::from(self.core.hour()),
            i64::from(self.core.minute()),
            i64::from(self.core.second()),
            i64::from(self.core.microsecond()),
            i64::from(self.fsp),
        )
        .map_err(TimeError::InvalidFsp)
    }

    /// Rounds fractional seconds with TiDB's half-up rule.
    pub fn round_frac<TZ: TimeZone>(self, fsp: i64, timezone: &TZ) -> Result<Self, TimeError> {
        if self.kind == TimeType::Date || self.is_zero() {
            return Ok(self);
        }
        let fsp = check_fsp(fsp).map_err(TimeError::InvalidFsp)? as u8;
        if fsp == self.fsp {
            return Ok(self);
        }
        let quantum = 10_i64.pow(u32::from(6 - fsp));
        let microsecond = i64::from(self.core.microsecond());
        let rounded = ((microsecond + quantum / 2) / quantum) * quantum;
        let core = match self.core.to_datetime(timezone) {
            Ok(value) => {
                let shifted = value + ChronoDuration::microseconds(rounded - microsecond);
                // Go's `roundTime` hands back a `time.Time` still bound to
                // `ctx.Location()`, so every wall-clock field is re-derived
                // from the ZONE at the rounded instant. chrono's `Add` instead
                // keeps the offset cached from before the shift, which pins
                // the stale offset when the carry crosses a DST transition:
                // `2011-03-13 01:59:59.999999` in America/Los_Angeles rounds
                // to the instant 02:00:00 PST, and reading it at the cached
                // PST offset yields 02:00:00 -- a wall clock that does not
                // exist there. Re-resolving through the zone yields Go's
                // 03:00:00 PDT.
                from_go_time(timezone.from_utc_datetime(&shifted.naive_utc()))
            }
            Err(_) => {
                let clock_micros = (i64::from(self.core.hour()) * 3_600
                    + i64::from(self.core.minute()) * 60
                    + i64::from(self.core.second()))
                    * 1_000_000
                    + rounded;
                if clock_micros >= 86_400 * 1_000_000 {
                    return Err(TimeError::OutOfRange("rounded value"));
                }
                let seconds = clock_micros / 1_000_000;
                CoreTime::from_date(
                    self.core.year() as u16,
                    self.core.month(),
                    self.core.day(),
                    (seconds / 3_600) as u8,
                    (seconds % 3_600 / 60) as u8,
                    (seconds % 60) as u8,
                    (clock_micros % 1_000_000) as u32,
                )
            }
        };
        Self::new(core, self.kind, i64::from(fsp))
    }

    /// Subtracts two temporal values using instant semantics for TIMESTAMP and
    /// calendar-field semantics for DATE/DATETIME.
    #[inline]
    pub fn sub<TZ: TimeZone>(self, other: Self, timezone: &TZ) -> Result<MySqlDuration, TimeError> {
        let nanoseconds = if self.kind == TimeType::Timestamp && other.kind == TimeType::Timestamp {
            let left = self.core.go_datetime(timezone);
            let right = other.core.go_datetime(timezone);
            let nonnegative = left >= right;
            left.signed_duration_since(right)
                .num_nanoseconds()
                .unwrap_or(if nonnegative { i64::MAX } else { i64::MIN })
        } else {
            // Go Time.Sub converts the civil difference to time.Duration
            // before the caller applies the SQL TIME range limit.
            (self.core.calendar_micros() - other.core.calendar_micros()).wrapping_mul(1_000)
        };
        MySqlDuration::from_nanoseconds(nanoseconds, i64::from(self.fsp.max(other.fsp)))
            .map_err(TimeError::InvalidFsp)
    }

    /// Adds a MySQL duration to the calendar fields.
    #[inline]
    pub fn add_duration(self, duration: MySqlDuration) -> Result<Self, TimeError> {
        let mut core = self.core.add_duration(duration.nanoseconds());
        if self.kind == TimeType::Date {
            core = CoreTime::from_date(core.year() as u16, core.month(), core.day(), 0, 0, 0, 0);
        }
        Self::new(core, self.kind, i64::from(self.fsp).max(duration.fsp()))
    }

    /// Formats this value with TiDB's MySQL `DATE_FORMAT` conversion rules.
    pub fn date_format(self, layout: &str) -> Result<String, TimeError> {
        let mut output = String::with_capacity(layout.len());
        self.append_date_format(layout, &mut output)?;
        Ok(output)
    }

    /// Appends MySQL `DATE_FORMAT` text to a reusable buffer.
    pub fn append_date_format(self, mut layout: &str, output: &mut String) -> Result<(), TimeError> {
        while let Some(percent) = layout.find('%') {
            output.push_str(&layout[..percent]);
            layout = &layout[percent + 1..];
            let Some(conversion) = layout.chars().next() else {
                break;
            };
            self.push_date_format(conversion, output)?;
            layout = &layout[conversion.len_utf8()..];
        }
        output.push_str(layout);
        Ok(())
    }

    fn push_date_format(self, conversion: char, output: &mut String) -> Result<(), TimeError> {
        let hour = i32::from(self.core.hour());
        let minute = i32::from(self.core.minute());
        let second = i32::from(self.core.second());
        match conversion {
            'b' | 'M' => {
                let month = self.core.month();
                if !(1..=12).contains(&month) {
                    return Err(TimeError::InvalidDate);
                }
                let name = MONTH_NAMES[usize::from(month - 1)];
                output.push_str(if conversion == 'b' { &name[..3] } else { name });
            }
            'm' => push_time_number(output, i32::from(self.core.month()), 2),
            'c' => push_time_number(output, i32::from(self.core.month()), 0),
            'D' => {
                let day = self.core.day();
                push_time_number(output, i32::from(day), 0);
                output.push_str(day_suffix(day));
            }
            'd' => push_time_number(output, i32::from(self.core.day()), 2),
            'e' => push_time_number(output, i32::from(self.core.day()), 0),
            'j' => push_time_number(output, self.core.year_day(), 3),
            'H' => push_time_number(output, hour, 2),
            'k' => push_time_number(output, hour, 0),
            'h' | 'I' | 'l' => {
                let twelve_hour = hour % 12;
                let twelve_hour = if twelve_hour == 0 { 12 } else { twelve_hour };
                let width = if conversion == 'l' { 0 } else { 2 };
                push_time_number(output, twelve_hour, width);
            }
            'i' => push_time_number(output, minute, 2),
            'p' => output.push_str(if hour % 24 < 12 {
                "AM"
            } else {
                "PM"
            }),
            'r' => {
                let normalized = hour % 24;
                let twelve_hour = match normalized {
                    0 | 12 => 12,
                    1..=11 => normalized,
                    _ => normalized - 12,
                };
                push_time_clock(output, twelve_hour, minute, second);
                output.push_str(if normalized < 12 { " AM" } else { " PM" });
            }
            'T' => push_time_clock(output, hour, minute, second),
            'S' | 's' => push_time_number(output, second, 2),
            'f' => push_time_number(output, self.core.microsecond() as i32, 6),
            'U' | 'u' | 'V' => {
                let mode = match conversion {
                    'U' => 0,
                    'u' => 1,
                    _ => 2,
                };
                push_time_number(output, self.core.week(mode), 2);
            }
            'v' => push_time_number(output, self.core.year_week(3).1, 2),
            'a' => output.push_str(self.core.weekday().abbreviated_name()),
            'W' => output.push_str(self.core.weekday().name()),
            'w' => push_time_number(output, i32::from(self.core.weekday().sunday_index()), 0),
            'X' | 'x' => {
                let mode = if conversion == 'X' { 2 } else { 3 };
                let year = self.core.year_week(mode).0;
                if year < 0 {
                    output.push_str("4294967295");
                } else {
                    push_time_number(output, year, 4);
                }
            }
            'Y' => push_time_number(output, self.core.year(), 4),
            'y' => {
                let year = self.core.year();
                if year < 10_000 {
                    push_time_number(output, year % 100, 2);
                } else {
                    // Go drops the first two digits even for a five-digit year.
                    output.push_str(&itoa::Buffer::new().format(year)[2..]);
                }
            }
            _ => output.push(conversion),
        }
        Ok(())
    }

    /// Validates DATE/DATETIME/TIMESTAMP using TiDB's conversion flags.
    pub fn validate<TZ: TimeZone>(
        self,
        allow_zero_in_date: bool,
        allow_invalid_date: bool,
        timezone: &TZ,
    ) -> Result<(), TimeError> {
        if self.kind == TimeType::Timestamp {
            if self.is_zero() {
                return Ok(());
            }
            let in_range = |seconds| (1..=2_147_483_647).contains(&seconds);
            return match self.core.to_datetime(timezone) {
                Ok(instant) if in_range(instant.timestamp()) => Ok(()),
                Ok(_) => Err(TimeError::TimestampOutOfRange),
                // Go `adjustTimestampErrForDST`: only a gap within the range
                // of the type has a value beside the error.
                Err(error @ TimeConversionError::NonexistentLocalTime) => {
                    Err(match self.core.adjusted_datetime(timezone) {
                        Ok(instant) if in_range(instant.timestamp()) => {
                            TimeError::TimestampInDSTTransition(from_go_time(instant))
                        }
                        _ => error.into(),
                    })
                }
                Err(error) => Err(error.into()),
            };
        }

        let year = self.core.year();
        let month = self.core.month();
        let day = self.core.day();
        if year == 0 && month == 0 && day == 0 {
            return self.validate_clock();
        }
        if !allow_zero_in_date && (month == 0 || day == 0) {
            return Err(TimeError::ZeroInDate);
        }
        if year > 9999 || month > 12 {
            return Err(TimeError::InvalidDate);
        }
        let maximum_day = if allow_invalid_date || month == 0 {
            31
        } else {
            get_last_day(year, month)
        };
        if day > maximum_day {
            return Err(TimeError::InvalidDate);
        }
        // Go's `checkDateRange` compares the complete CoreTime against
        // `MaxDatetime` (`9999-12-31 23:59:59.999999`), not just the year and
        // month fields.  The packed microsecond field can represent values
        // through 1,048,575, so the exact upper-bound second needs the same
        // final precision check.  Earlier dates remain valid even when their
        // synthetic microsecond field is above one million, matching Go's
        // lexicographic `compareTime` ordering.
        if year == 9999
            && month == 12
            && day == 31
            && self.core.hour() == 23
            && self.core.minute() == 59
            && self.core.second() == 59
            && self.core.microsecond() > 999_999
        {
            return Err(TimeError::InvalidDate);
        }
        self.validate_clock()
    }

    fn validate_clock(self) -> Result<(), TimeError> {
        if self.core.hour() >= 24 || self.core.minute() >= 60 || self.core.second() >= 60 {
            Err(TimeError::InvalidClock)
        } else {
            Ok(())
        }
    }

    /// Encodes TiDB's packed temporal storage representation.
    pub fn to_packed_uint(self) -> Result<u64, TimeError> {
        // Go's `Time.ToPackedUint` is a raw bit-pack and deliberately does
        // not revalidate calendar or clock fields; validation belongs to
        // `Time.Check`/conversion callers. Keep this storage boundary
        // infallible for synthetic CoreTime values as well.
        let ymd = ((self.core.year() as u64 * 13 + self.core.month() as u64) << 5)
            | self.core.day() as u64;
        let hms = (self.core.hour() as u64) << 12
            | (self.core.minute() as u64) << 6
            | self.core.second() as u64;
        Ok(((ymd << 17 | hms) << 24) | self.core.microsecond() as u64)
    }

    /// Go `Time.FromPackedUint`: extracts the bit fields alone. Calendar
    /// validity is checked by the operation that needs it.
    ///
    /// # Errors
    /// An invalid `fsp`.
    pub fn from_packed_uint(packed: u64, kind: TimeType, fsp: i64) -> Result<Self, TimeError> {
        let ymdhms = packed >> 24;
        let ymd = ymdhms >> 17;
        let ym = ymd >> 5;
        let hms = ymdhms & 0x1ffff;
        let core = CoreTime::from_date(
            (ym / 13) as u16,
            (ym % 13) as u8,
            (ymd & 0x1f) as u8,
            (hms >> 12) as u8,
            ((hms >> 6) & 0x3f) as u8,
            (hms & 0x3f) as u8,
            (packed & 0x00ff_ffff) as u32,
        );
        Self::new(core, kind, fsp)
    }
}

pub(crate) fn push_time_number(output: &mut String, value: i32, width: usize) {
    let mut buffer = itoa::Buffer::new();
    let mut digits = buffer.format(value);
    let padding = width.saturating_sub(digits.len());
    if padding != 0 {
        if let Some(unsigned) = digits.strip_prefix('-') {
            output.push('-');
            digits = unsigned;
        }
        output.push_str(&"000000"[..padding]);
    }
    output.push_str(digits);
}

pub(crate) fn push_time_clock(output: &mut String, hour: i32, minute: i32, second: i32) {
    push_time_number(output, hour, 2);
    output.push(':');
    push_time_number(output, minute, 2);
    output.push(':');
    push_time_number(output, second, 2);
}

const fn day_suffix(day: u8) -> &'static str {
    match day {
        1 | 21 | 31 => "st",
        2 | 22 => "nd",
        3 | 23 => "rd",
        _ => "th",
    }
}

impl fmt::Display for Time {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{:04}-{:02}-{:02}",
            self.core.year(),
            self.core.month(),
            self.core.day()
        )?;
        if self.kind == TimeType::Date {
            return Ok(());
        }
        write!(
            formatter,
            " {:02}:{:02}:{:02}",
            self.core.hour(),
            self.core.minute(),
            self.core.second()
        )?;
        if self.fsp > 0 {
            let fraction = format!("{:06}", self.core.microsecond());
            write!(formatter, ".{}", &fraction[..usize::from(self.fsp)])?;
        }
        Ok(())
    }
}

/// Returns Go `GetFsp`'s byte count after the selected fraction dot, capped at
/// six. The source deliberately includes trailing text and timezone bytes.
pub fn get_fsp(value: impl AsRef<[u8]>) -> u8 {
    let value = value.as_ref();
    let index = get_frac_index(value);
    if index < 0 {
        return 0;
    }
    (value.len() - index as usize - 1).min(6) as u8
}

/// Returns the byte index of the fraction dot, or `-1`.
pub fn get_frac_index(value: impl AsRef<[u8]>) -> isize {
    let bytes = value.as_ref();
    let end = get_timezone_parts(bytes).map_or(bytes.len(), |timezone| timezone.index);
    for index in (0..end).rev() {
        let byte = bytes[index];
        if byte != b'+' && byte != b'-' && is_ascii_punctuation(byte) {
            return if byte == b'.' { index as isize } else { -1 };
        }
    }
    -1
}

/// Parses TiDB's supported trailing `Z`, `+HH`, `+HHMM`, and `+HH:MM` forms.
pub fn get_timezone(value: impl AsRef<[u8]>) -> Option<TimezoneSuffix> {
    get_timezone_parts(value.as_ref()).map(|suffix| TimezoneSuffix {
        index: suffix.index,
        sign: suffix.sign,
        hour: suffix.hour.map(str::to_owned),
        has_colon: suffix.has_colon,
        minute: suffix.minute.map(str::to_owned),
    })
}

pub(crate) struct TimezoneParts<'a> {
    pub(crate) index: usize,
    pub(crate) sign: Option<char>,
    pub(crate) hour: Option<&'a str>,
    pub(crate) has_colon: bool,
    pub(crate) minute: Option<&'a str>,
}

/// Go `GetTimezone`: the zone a literal ends with. A `Z` may be followed by
/// an offset (`10:11:12Z+08:00`), which then is the zone.
pub(crate) fn get_timezone_parts(bytes: &[u8]) -> Option<TimezoneParts<'_>> {
    let length = bytes.len();
    // Distances from the end, of the last `Z` and, after it, of the last
    // sign and the last colon.
    let (mut z, mut sign, mut colon) = (None, None, None);
    for (from_end, byte) in (1..).zip(bytes.iter().rev()) {
        match byte {
            b'Z' => {
                z = Some(from_end);
                break;
            }
            b'+' | b'-' if sign.is_none() => sign = Some(from_end),
            b':' if colon.is_none() => colon = Some(from_end),
            _ => {}
        }
    }
    let has_colon = colon == Some(3);
    // Go `validIdxCombinations`: where the hour and the minute start.
    let (hour, minute) = match (z == Some(1), sign, has_colon) {
        (true, None, false) => (None, None),
        (false, Some(3), false) => (Some(2), None),
        (false, Some(5), false) => (Some(4), Some(2)),
        (false, Some(6), true) => (Some(5), Some(2)),
        _ => return None,
    };
    let digits = |from_end: usize| {
        let start = length - from_end;
        bytes
            .get(start..start + 2)
            .filter(|field| field.iter().all(u8::is_ascii_digit))
            .and_then(|field| std::str::from_utf8(field).ok())
    };
    let hour = hour.map(digits).map_or(Some(None), |field| field.map(Some))?;
    let minute = minute.map(digits).map_or(Some(None), |field| field.map(Some))?;
    Some(TimezoneParts {
        index: length - z.or(sign)?,
        sign: sign.map(|from_end| bytes[length - from_end] as char),
        hour,
        has_colon,
        minute,
    })
}

const fn is_ascii_punctuation(byte: u8) -> bool {
    matches!(byte, 0x21..=0x2f | 0x3a..=0x40 | 0x5b..=0x60 | 0x7b..=0x7e)
}

/// Returns the uncapped suffix length after the last decimal point.
pub fn date_fsp(value: &str) -> usize {
    value
        .rsplit_once('.')
        .map_or(0, |(_, fraction)| fraction.len())
}

/// Formats an integer with at least `width` decimal digits.
pub fn format_int_width(value: i32, width: usize) -> String {
    format!("{value:0width$}")
}

#[cfg(test)]
mod tests {
    /// Go `CoreTime.GoTime`: fields `gotime.Date` keeps convert, a zero day
    /// (which it would normalize into the previous month) does not.
    #[test]
    fn go_time_refuses_fields_go_would_normalize() {
        let at = |day| Time::new(CoreTime::from_date(2026, 11, day, 1, 2, 3, 4), TimeType::DateTime, 6).unwrap();
        let converted = at(5).go_time(&chrono::Utc).unwrap();
        assert_eq!(converted.to_rfc3339(), "2026-11-05T01:02:03.000004+00:00");
        assert!(at(0).go_time(&chrono::Utc).is_err());
    }

    use super::*;

    #[test]
    fn test_codec() {
        let parse = |input, kind, fsp| {
            crate::parse_time(input, kind, fsp, false, false, false, &tidb_go_zoneinfo::Location::UTC)
                .map(|parsed| parsed.time)
        };

        assert!(parse("2016-12-00 00:00:00", TimeType::Timestamp, 0).is_err());
        assert!(parse("2010-10-10 10:11:11", TimeType::Timestamp, 0)
            .unwrap()
            .to_packed_uint()
            .is_ok());

        let current = Time::current(TimeType::Timestamp);
        let packed = current.to_packed_uint().unwrap();
        assert_eq!(
            Time::from_packed_uint(packed, TimeType::Timestamp, 0).unwrap(),
            current
        );

        let zero = Time::new(CoreTime::default(), TimeType::DateTime, 0).unwrap();
        let packed = zero.to_packed_uint().unwrap();
        assert_eq!(
            Time::from_packed_uint(packed, TimeType::DateTime, 0).unwrap(),
            zero
        );

        let year_one = parse("0001-01-01 00:00:00", TimeType::DateTime, 0).unwrap();
        let packed = year_one.to_packed_uint().unwrap();
        assert_eq!(
            Time::from_packed_uint(packed, TimeType::DateTime, 0).unwrap(),
            year_one
        );

        for input in [
            "2000-01-01 00:00:00.000000",
            "2000-01-01 00:00:00.123456",
            "0001-01-01 00:00:00.123456",
            "2000-06-01 00:00:00.999999",
        ] {
            let time = parse(input, TimeType::DateTime, 6).unwrap();
            let packed = time.to_packed_uint().unwrap();
            assert_eq!(
                Time::from_packed_uint(packed, TimeType::DateTime, 6).unwrap(),
                time,
                "{input}"
            );
        }
    }

    /// Complete translation of `pkg/types/time_test.go::TestTimeEncoding`.
    #[test]
    fn test_time_encoding() {
        for (core, kind, fsp, expected) in [
            (
                CoreTime::from_date(2019, 9, 16, 0, 0, 0, 0),
                TimeType::DateTime,
                0,
                0b1111110001110011000000000000000000000000000000000000000000000,
            ),
            (
                CoreTime::from_date(2019, 12, 31, 23, 59, 59, 999_999),
                TimeType::Timestamp,
                3,
                0b1111110001111001111110111111011111011111101000010001111110111,
            ),
            (
                CoreTime::from_date(2020, 1, 5, 0, 0, 0, 0),
                TimeType::Date,
                0,
                0b1111110010000010010100000000000000000000000000000000000001110,
            ),
        ] {
            let time = Time::new(core, kind, fsp).unwrap();
            assert_eq!(time.go_raw(), expected);
            assert_eq!(Time::from_go_raw(expected).unwrap(), time);
        }
    }

    /// Complete translation of `pkg/types/time_test.go::TestCompare`.
    #[test]
    fn test_compare() {
        for (left, right, expected) in [
            (
                "2011-10-10 11:11:11",
                "2011-10-10 11:11:11",
                Ordering::Equal,
            ),
            (
                "2011-10-10 11:11:11.123456",
                "2011-10-10 11:11:11.1",
                Ordering::Greater,
            ),
            (
                "2011-10-10 11:11:11",
                "2011-10-10 11:11:11.123",
                Ordering::Less,
            ),
            ("0000-00-00 00:00:00", "2011-10-10 11:11:11", Ordering::Less),
            (
                "0000-00-00 00:00:00",
                "0000-00-00 00:00:00",
                Ordering::Equal,
            ),
        ] {
            let left = crate::parse_time(
                left,
                TimeType::DateTime,
                6,
                false,
                true,
                false,
                &tidb_go_zoneinfo::Location::UTC,
            )
            .unwrap()
            .time;
            assert_eq!(
                left.compare_string(right, true, false, &tidb_go_zoneinfo::Location::UTC)
                    .unwrap(),
                expected
            );
        }
        let value = Time::new(
            CoreTime::from_date(2011, 10, 10, 11, 11, 11, 0),
            TimeType::DateTime,
            6,
        )
        .unwrap();
        assert!(value
            .compare_string("Test should error", true, false, &tidb_go_zoneinfo::Location::UTC)
            .is_err());

        for (left, right, expected) in [
            ("11:11:11", "11:11:11", Ordering::Equal),
            ("11:11:11.123456", "11:11:11.1", Ordering::Greater),
            ("11:11:11", "11:11:11.123", Ordering::Less),
        ] {
            let left_text = left;
            let parsed = crate::parse_duration(left_text.as_bytes(), 6).unwrap();
            let left = MySqlDuration::from_nanoseconds(parsed.nanoseconds(), parsed.fsp()).unwrap();
            assert_eq!(
                left.compare_string(right).unwrap(),
                expected,
                "{left_text} compared with {right}"
            );
        }
    }

    #[test]
    fn test_convert_kind_dst_gap_source_row() {
        let los_angeles: tidb_go_zoneinfo::Location = "America/Los_Angeles".parse().unwrap();
        let datetime = Time::new(
            CoreTime::from_date(2018, 3, 11, 2, 0, 16, 0),
            TimeType::DateTime,
            0,
        )
        .unwrap();
        let (timestamp, adjusted) = datetime
            .convert_kind(TimeType::Timestamp, false, false, &los_angeles)
            .unwrap();
        assert!(adjusted);
        assert_eq!(timestamp.to_string(), "2018-03-11 03:00:00");
    }

    /// Go `Convert`'s DST-transition branch returns
    /// `Time{FromGoTime(tAdj)}` (time.go:467) whose composite literal zeroes
    /// the type and fsp fields: the adjusted value reverts to DATETIME with
    /// fsp 0, regardless of the source fsp.
    #[test]
    fn dst_adjusted_convert_reverts_to_datetime_with_zero_fsp() {
        let los: tidb_go_zoneinfo::Location = "America/Los_Angeles".parse().unwrap();
        let source = Time::new(
            CoreTime::from_date(2018, 3, 11, 2, 0, 16, 567_000),
            TimeType::DateTime,
            3,
        )
        .unwrap();
        let (converted, adjusted) = source
            .convert_kind(TimeType::Timestamp, false, false, &los)
            .unwrap();
        assert!(adjusted);
        assert_eq!(converted.kind(), TimeType::DateTime);
        assert_eq!(converted.fsp(), 0);
        assert_eq!(converted.to_string(), "2018-03-11 03:00:00");
    }

    /// Complete translation of `pkg/types/time_test.go::TestConvert`.
    #[test]
    fn test_convert() {
        let los_angeles = tidb_go_zoneinfo::Location::load("America/Los_Angeles").unwrap();
        for (input, fsp, expected) in [
            ("2012-12-31 11:30:45.123456", 4, "11:30:45.1235"),
            ("2012-12-31 11:30:45.123456", 6, "11:30:45.123456"),
            ("2012-12-31 11:30:45.123456", 0, "11:30:45"),
            ("2012-12-31 11:30:45.999999", 0, "11:30:46"),
            ("2017-01-05 08:40:59.575601", 0, "08:41:00"),
            ("2017-01-05 23:59:59.575601", 0, "00:00:00"),
            ("0000-00-00 00:00:00", 6, "00:00:00"),
        ] {
            let time = crate::parse_time(
                input,
                TimeType::DateTime,
                fsp,
                false,
                true,
                false,
                &los_angeles,
            )
            .unwrap()
            .time;
            assert_eq!(time.to_duration().unwrap().to_string(), expected, "{input}");
        }

        let now = Utc.with_ymd_and_hms(2026, 1, 15, 12, 0, 0).unwrap();
        let midnight = Utc.with_ymd_and_hms(2026, 1, 15, 0, 0, 0).unwrap();
        for (input, fsp) in [
            ("11:30:45.123456", 4),
            ("11:30:45.123456", 6),
            ("11:30:45.123456", 0),
            ("1 11:30:45.999999", 0),
        ] {
            let parsed = crate::parse_duration(input.as_bytes(), fsp).unwrap();
            let duration =
                MySqlDuration::from_nanoseconds(parsed.nanoseconds(), parsed.fsp()).unwrap();
            let converted = duration
                .convert_to_time(now, TimeType::DateTime, true, false)
                .unwrap();
            let converted = converted.core_time().to_datetime(&Utc).unwrap();
            assert_eq!(
                converted
                    .signed_duration_since(midnight)
                    .num_nanoseconds()
                    .unwrap(),
                duration.nanoseconds(),
                "{input} fsp={fsp}"
            );
        }
    }

    /// Complete translation of `pkg/types/time_test.go::TestTimeOverflow`.
    #[test]
    fn test_time_overflow() {
        for (input, overflow) in [
            ("2012-12-31 11:30:45", false),
            ("12-12-31 11:30:45", false),
            ("2012-12-31", false),
            ("20121231", false),
            ("2012-02-29", false),
            ("2018-01-01 18", false),
            ("18-01-01 18", false),
            ("2018.01.01", false),
            ("2018.01.01 00:00:00", false),
            ("2018/01/01-00:00:00", false),
            ("0999-12-31 22:00:00", false),
            ("9999-12-31 23:59:59", false),
            ("0001-01-01 00:00:00", false),
            ("0001-01-01 23:59:59", false),
            ("0000-01-01 00:00:00", true),
        ] {
            let value = crate::parse_datetime(input, &tidb_go_zoneinfo::Location::UTC, true, false)
                .unwrap()
                .time;
            assert_eq!(
                value.is_overflow(&tidb_go_zoneinfo::Location::UTC).unwrap(),
                overflow,
                "{input}"
            );
        }
    }

    #[test]
    fn test_marshal_time() {
        let original = Time::new(
            CoreTime::from_date(2017, 1, 18, 1, 1, 1, 123_456),
            TimeType::DateTime,
            6,
        )
        .unwrap();
        let json = original.to_go_json();
        assert_eq!(Time::from_go_json(&json).unwrap(), original);
        assert!(Time::from_go_json("\"invalid\"").is_err());
    }

    #[test]
    fn date_time_type_and_fsp_supplemental() {
        let core = CoreTime::from_date(2012, 12, 12, 10, 10, 10, 123_456);
        let mut datetime = Time::new(core, TimeType::DateTime, 3).unwrap();
        assert_eq!(datetime.to_string(), "2012-12-12 10:10:10.123");
        datetime.set_kind(TimeType::Timestamp);
        assert_eq!(datetime.kind(), TimeType::Timestamp);
        datetime.set_kind(TimeType::Date);
        assert_eq!(datetime.to_string(), "2012-12-12");
        assert_eq!(datetime.fsp(), 0);
        datetime.set_fsp(6).unwrap();
        assert_eq!(datetime.fsp(), 0);
    }

    /// Complete translation of `pkg/types/time_test.go::TestDateFSP`.
    #[test]
    fn test_date_fsp() {
        for (input, expected) in [
            ("2004-01-01 12:00:00.111", 3),
            ("2004-01-01 12:00:00.11", 2),
            ("2004-01-01 12:00:00.111111", 6),
            ("2004-01-01 12:00:00", 0),
        ] {
            assert_eq!(date_fsp(input), expected, "{input}");
        }
    }

    #[test]
    fn test_time_format_method() {
        let full_layout =
            "%b %M %m %c %D %d %e %j %k %h %i %p %r %T %s %f %U %u %V %v %a %W %w %X %x %Y %y %%";
        for (core, layout, expected) in [
            (
                CoreTime::from_date(2010, 1, 7, 23, 12, 34, 123_450),
                full_layout,
                "Jan January 01 1 7th 07 7 007 23 11 12 PM 11:12:34 PM 23:12:34 34 123450 01 01 01 01 Thu Thursday 4 2010 2010 2010 10 %",
            ),
            (
                CoreTime::from_date(2012, 12, 21, 23, 12, 34, 123_456),
                full_layout,
                "Dec December 12 12 21st 21 21 356 23 11 12 PM 11:12:34 PM 23:12:34 34 123456 51 51 51 51 Fri Friday 5 2012 2012 2012 12 %",
            ),
            (
                CoreTime::from_date(0, 1, 1, 0, 0, 0, 123_456),
                "%b %M %m %c %D %d %e %j %k %h %i %p %r %T %s %f %v %Y %y %%",
                "Jan January 01 1 1st 01 1 001 0 12 00 AM 12:00:00 AM 00:00:00 00 123456 52 0000 00 %",
            ),
            (
                CoreTime::from_date(2016, 9, 3, 0, 59, 59, 123_456),
                "abc%b %M %m %c %D %d %e %j %k %h %i %p %r %T %s %f %U %u %V %v %a %W %w %X %x %Y %y!123 %%xyz %z",
                "abcSep September 09 9 3rd 03 3 247 0 12 59 AM 12:59:59 AM 00:59:59 59 123456 35 35 35 35 Sat Saturday 6 2016 2016 2016 16!123 %xyz z",
            ),
            (
                CoreTime::from_date(2012, 10, 1, 0, 0, 0, 0),
                "%b %M %m %c %D %d %e %j %k %H %i %p %r %T %s %f %v %x %Y %y %%",
                "Oct October 10 10 1st 01 1 275 0 00 00 AM 12:00:00 AM 00:00:00 00 000000 40 2012 2012 12 %",
            ),
            (
                CoreTime::from_date(0, 1, 0, 0, 0, 0, 123_456),
                full_layout,
                "Jan January 01 1 0th 00 0 000 0 12 00 AM 12:00:00 AM 00:00:00 00 123456 00 00 00 52 Fri Friday 5 4294967295 4294967295 0000 00 %",
            ),
            (
                CoreTime::from_date(12034, 1, 1, 0, 0, 0, 0),
                "年%Y/%y %雪%%%",
                "年12034/034 雪%",
            ),
        ] {
            let time = Time::new(core, TimeType::DateTime, 6).unwrap();
            assert_eq!(time.date_format(layout).unwrap(), expected);
        }

        let invalid_month = Time::new(
            CoreTime::from_date(2010, 0, 1, 0, 0, 0, 0),
            TimeType::DateTime,
            0,
        )
        .unwrap();
        assert_eq!(invalid_month.date_format("%b"), Err(TimeError::InvalidDate));
        assert_eq!(invalid_month.date_format("%M"), Err(TimeError::InvalidDate));
        assert_eq!(invalid_month.date_format("trailing%").unwrap(), "trailing");
    }

    #[test]
    fn get_fsp_and_frac_index_supplemental() {
        for (value, index, fsp) in [
            ("2012-01-01 00:00:00", -1, 0),
            ("2012-01-01 00:00:00.1", 19, 1),
            ("00:00:00.1234567", 8, 6),
            ("1.2e3", 1, 3),
            ("2019.01.01 00:00:00", -1, 0),
            ("2019.01.01 00:00:00.1", 19, 1),
            ("12345.6", 5, 1),
            ("2020-01-01 12:00:00.123456 +0600 PST", 19, 6),
            ("2020-01-01 12:00:00.123456 -0600 PST", 19, 6),
        ] {
            assert_eq!(get_frac_index(value), index);
            assert_eq!(get_fsp(value), fsp);
        }
    }

    /// Go `GetFsp` counts every byte after the selected dot, including a time
    /// zone suffix or trailing text, before capping the result at six.
    #[test]
    fn get_fsp_counts_source_suffix_bytes() {
        assert_eq!(get_fsp("2020-01-01 12:00:00.1+05:00"), 6);
        assert_eq!(get_fsp("2020-01-01 12:00:00.5xyz"), 4);

        let parsed =
            crate::parse_datetime("2020-01-01 12:00:00.1+05:00", &tidb_go_zoneinfo::Location::UTC, true, false)
                .unwrap();
        assert_eq!(parsed.time.fsp(), 6);
    }

    /// Complete translation of `pkg/types/time_test.go::TestGetFsp`.
    #[test]
    fn test_get_fsp() {
        for (input, expected) in [
            ("2019:04:12 14:00:00.123456", 6),
            ("2019:04:12 14:00:00.1234567890", 6),
            ("2019:04:12 14:00:00.1", 1),
            ("2019:04:12 14:00:00", 0),
        ] {
            assert_eq!(get_fsp(input), expected, "{input}");
        }
    }

    /// Complete translation of `pkg/types/time_test.go::TestGetFracIndex`.
    #[test]
    fn test_get_frac_index() {
        for (input, expected) in [
            ("2019.01.01 00:00:00", -1),
            ("2019.01.01 00:00:00.1", 19),
            ("12345.6", 5),
            ("2020-01-01 12:00:00.123456 +0600 PST", 19),
            ("2020-01-01 12:00:00.123456 -0600 PST", 19),
        ] {
            assert_eq!(get_frac_index(input), expected, "{input}");
        }
    }

    /// Complete translation of `pkg/types/time_test.go::TestGetTimezone`.
    #[test]
    fn test_get_timezone() {
        for (input, expected) in [
            ("2020-10-10T10:10:10Z", Some((19, None, None, false, None))),
            ("2020-10-10T10:10:10", None),
            (
                "2020-10-10T10:10:10-08",
                Some((19, Some('-'), Some("08"), false, None)),
            ),
            (
                "2020-10-10T10:10:10-0700",
                Some((19, Some('-'), Some("07"), false, Some("00"))),
            ),
            (
                "2020-10-10T10:10:10+08:20",
                Some((19, Some('+'), Some("08"), true, Some("20"))),
            ),
            (
                "2020-10-10T10:10:10+08:10",
                Some((19, Some('+'), Some("08"), true, Some("10"))),
            ),
            ("2020-10-10T10:10:10+8:00", None),
            ("2020-10-10T10:10:10+082:10", None),
            ("2020-10-10T10:10:10+08:101", None),
            ("2020-10-10T10:10:10+T8:11", None),
            (
                "2020-09-06T05:49:13.293Z",
                Some((23, None, None, false, None)),
            ),
            ("2020-09-06T05:49:13.293", None),
        ] {
            let actual = get_timezone(input);
            let actual = actual.as_ref().map(|timezone| {
                (
                    timezone.index,
                    timezone.sign,
                    timezone.hour.as_deref(),
                    timezone.has_colon,
                    timezone.minute.as_deref(),
                )
            });
            assert_eq!(actual, expected, "{input}");
        }
    }

    #[test]
    fn invalid_zero_and_format_width_supplemental() {
        assert!(Time::new(CoreTime::default(), TimeType::DateTime, 0)
            .unwrap()
            .is_zero());
        assert!(Time::new(
            CoreTime::from_date(2020, 0, 1, 0, 0, 0, 0),
            TimeType::Date,
            0
        )
        .unwrap()
        .invalid_zero());
        assert_eq!(format_int_width(12, 4), "0012");
        assert_eq!(format_int_width(12345, 4), "12345");
    }

    /// Complete translation of `pkg/types/time_test.go::TestInvalidZero`.
    #[test]
    fn test_invalid_zero() {
        for (core, invalid) in [
            (CoreTime::default(), true),
            (CoreTime::from_date(2019, 0, 0, 0, 0, 0, 0), true),
            (CoreTime::from_date(2019, 4, 12, 12, 0, 0, 0), false),
        ] {
            let value = Time::new(core, TimeType::Timestamp, 0).unwrap();
            assert_eq!(value.invalid_zero(), invalid, "{core}");
        }
    }

    /// Complete translation of `pkg/types/time_test.go::TestFormatIntWidthN`.
    #[test]
    fn test_format_int_width_n() {
        for (value, width, expected) in [
            (0, 0, "0"),
            (1, 0, "1"),
            (1, 1, "1"),
            (1, 2, "01"),
            (10, 2, "10"),
            (99, 3, "099"),
            (100, 3, "100"),
            (999, 3, "999"),
            (1000, 3, "1000"),
        ] {
            assert_eq!(format_int_width(value, width), expected);
        }
    }

    /// Complete translation of `pkg/types/time_test.go::TestFromGoTime`.
    #[test]
    fn test_from_go_time() {
        for (input, expected) in [
            (
                "2006-01-02T15:04:05.999999999Z",
                CoreTime::from_date(2006, 1, 2, 15, 4, 6, 0),
            ),
            (
                "2006-01-02T15:04:05.999999000Z",
                CoreTime::from_date(2006, 1, 2, 15, 4, 5, 999_999),
            ),
            (
                "2006-01-02T15:04:05.999999499Z",
                CoreTime::from_date(2006, 1, 2, 15, 4, 5, 999_999),
            ),
            (
                "2006-01-02T15:04:05.999999500Z",
                CoreTime::from_date(2006, 1, 2, 15, 4, 6, 0),
            ),
            (
                "2006-01-02T15:04:05.000000501Z",
                CoreTime::from_date(2006, 1, 2, 15, 4, 5, 1),
            ),
        ] {
            let value = DateTime::parse_from_rfc3339(input).unwrap();
            assert_eq!(from_go_time(value), expected, "{input}");
        }
    }

    /// Complete translation of `pkg/types/time_test.go::TestConvertTimeZone`.
    #[test]
    fn test_convert_time_zone() {
        let utc = tidb_go_zoneinfo::Location::UTC;
        let shanghai: tidb_go_zoneinfo::Location = "Asia/Shanghai".parse().unwrap();
        for (input, from_shanghai, expected) in [
            (
                CoreTime::from_date(2017, 1, 1, 0, 0, 0, 0),
                false,
                CoreTime::from_date(2017, 1, 1, 8, 0, 0, 0),
            ),
            (
                CoreTime::from_date(2017, 1, 1, 8, 0, 0, 0),
                true,
                CoreTime::from_date(2017, 1, 1, 0, 0, 0, 0),
            ),
        ] {
            let mut value = Time::new(input, TimeType::DateTime, 0).unwrap();
            if from_shanghai {
                value.convert_time_zone(&shanghai, &utc).unwrap();
            } else {
                value.convert_time_zone(&utc, &shanghai).unwrap();
            }
            assert_eq!(value.core_time(), expected);
        }

        let mut zero = Time::new(CoreTime::default(), TimeType::DateTime, 0).unwrap();
        zero.convert_time_zone(&shanghai, &utc).unwrap();
        assert!(zero.is_zero());
    }

    /// Complete translation of `pkg/types/time_test.go::TestCurrentTime`.
    #[test]
    fn test_current_time() {
        let value = Time::current(TimeType::Timestamp);
        assert_eq!(value.kind(), TimeType::Timestamp);
        assert_eq!(value.fsp(), 0);
    }

    /// Complete translation of `pkg/types/time_test.go::TestToNumber`.
    #[test]
    fn test_to_number() {
        let los_angeles = tidb_go_zoneinfo::Location::load("America/Los_Angeles").unwrap();
        for (input, fsp, expected) in [
            ("12-12-31 11:30:45", 0, "20121231113045"),
            ("12-12-31 11:30:45", 6, "20121231113045.000000"),
            ("12-12-31 11:30:45.123", 6, "20121231113045.123000"),
            ("12-12-31 11:30:45.123345", 0, "20121231113045"),
            ("12-12-31 11:30:45.123345", 3, "20121231113045.123"),
            ("12-12-31 11:30:45.123345", 5, "20121231113045.12335"),
            ("12-12-31 11:30:45.123345", 6, "20121231113045.123345"),
            ("12-12-31 11:30:45.1233457", 6, "20121231113045.123346"),
            ("12-12-31 11:30:45.823345", 0, "20121231113046"),
        ] {
            let time = crate::parse_time(
                input,
                TimeType::DateTime,
                fsp,
                false,
                true,
                false,
                &los_angeles,
            )
            .unwrap()
            .time;
            assert_eq!(time.to_number().to_string(), expected, "{input} fsp={fsp}");
        }

        for input in [
            "12-12-31 11:30:45",
            "12-12-31 11:30:45",
            "12-12-31 11:30:45.123",
            "12-12-31 11:30:45.123345",
            "12-12-31 11:30:45.123345",
            "12-12-31 11:30:45.123345",
            "12-12-31 11:30:45.123345",
            "12-12-31 11:30:45.1233457",
            "12-12-31 11:30:45.823345",
        ] {
            let time =
                crate::parse_time(input, TimeType::Date, 0, false, true, false, &los_angeles)
                    .unwrap()
                    .time;
            assert_eq!(time.to_number().to_string(), "20121231", "{input}");
        }

        for (input, fsp, expected) in [
            ("11:30:45", 0, "113045"),
            ("11:30:45", 6, "113045.000000"),
            ("11:30:45.123", 6, "113045.123000"),
            ("11:30:45.123345", 0, "113045"),
            ("11:30:45.123345", 3, "113045.123"),
            ("11:30:45.123345", 5, "113045.12335"),
            ("11:30:45.123345", 6, "113045.123345"),
            ("11:30:45.1233456", 6, "113045.123346"),
            ("11:30:45.9233456", 0, "113046"),
            ("-11:30:45.9233456", 0, "-113046"),
        ] {
            let parsed = crate::parse_duration(input.as_bytes(), fsp).unwrap();
            let duration =
                MySqlDuration::from_nanoseconds(parsed.nanoseconds(), parsed.fsp()).unwrap();
            assert_eq!(
                duration.to_number().to_string(),
                expected,
                "{input} fsp={fsp}"
            );
        }
    }

    /// Complete translation of `pkg/types/time_test.go::TestRoundFrac`.
    #[test]
    fn test_round_frac() {
        let timezone = tidb_go_zoneinfo::Location::UTC;
        for (core, fsp, expected) in [
            (
                CoreTime::from_date(2012, 12, 31, 11, 30, 45, 123_456),
                4,
                "2012-12-31 11:30:45.1235",
            ),
            (
                CoreTime::from_date(2012, 12, 31, 11, 30, 45, 123_456),
                6,
                "2012-12-31 11:30:45.123456",
            ),
            (
                CoreTime::from_date(2012, 12, 31, 11, 30, 45, 123_456),
                0,
                "2012-12-31 11:30:45",
            ),
            (
                CoreTime::from_date(2012, 12, 31, 11, 30, 45, 123_456),
                1,
                "2012-12-31 11:30:45.1",
            ),
            (
                CoreTime::from_date(2012, 12, 31, 11, 30, 45, 999_999),
                4,
                "2012-12-31 11:30:46.0000",
            ),
            (
                CoreTime::from_date(2012, 12, 31, 11, 30, 45, 999_999),
                0,
                "2012-12-31 11:30:46",
            ),
            (
                CoreTime::from_date(2012, 0, 0, 11, 30, 45, 999_999),
                3,
                "2012-00-00 11:30:46.000",
            ),
            (
                CoreTime::from_date(2011, 11, 11, 10, 10, 10, 888_888),
                0,
                "2011-11-11 10:10:11",
            ),
            (
                CoreTime::from_date(2011, 11, 11, 10, 10, 10, 111_111),
                0,
                "2011-11-11 10:10:10",
            ),
        ] {
            let time = Time::new(core, TimeType::DateTime, 6).unwrap();
            assert_eq!(
                time.round_frac(fsp, &timezone).unwrap().to_string(),
                expected
            );
        }

        let los_angeles = tidb_go_zoneinfo::Location::load("America/Los_Angeles").unwrap();
        for (input, fsp, expected) in [
            ("2019-11-25 07:25:45.123456", 4, "2019-11-25 07:25:45.1235"),
            ("2019-11-25 07:25:45.123456", 5, "2019-11-25 07:25:45.12346"),
            ("2019-11-25 07:25:45.123456", 0, "2019-11-25 07:25:45"),
            ("2019-11-25 07:25:45.123456", 2, "2019-11-25 07:25:45.12"),
            ("2019-11-26 11:30:45.999999", 4, "2019-11-26 11:30:46.0000"),
            ("2019-11-26 11:30:45.999999", 0, "2019-11-26 11:30:46"),
            ("2019-11-26 11:30:45.999999", 3, "2019-11-26 11:30:46.000"),
        ] {
            let time = crate::parse_time(
                input,
                TimeType::DateTime,
                6,
                false,
                true,
                false,
                &los_angeles,
            )
            .unwrap()
            .time;
            assert_eq!(
                time.round_frac(fsp, &los_angeles).unwrap().to_string(),
                expected,
                "{input} fsp={fsp}"
            );
        }

        for (input, fsp, expected) in [
            ("11:30:45.123456", 4, "11:30:45.1235"),
            ("11:30:45.123456", 6, "11:30:45.123456"),
            ("11:30:45.123456", 0, "11:30:45"),
            ("1 11:30:45.123456", 1, "35:30:45.1"),
            ("1 11:30:45.999999", 4, "35:30:46.0000"),
            ("-1 11:30:45.999999", 0, "-35:30:46"),
        ] {
            let parsed = crate::parse_duration(input.as_bytes(), 6).unwrap();
            let duration =
                MySqlDuration::from_nanoseconds(parsed.nanoseconds(), parsed.fsp()).unwrap();
            assert_eq!(
                duration.round_frac(fsp).unwrap().to_string(),
                expected,
                "{input} fsp={fsp}"
            );
        }

        for (nanosecond, expected_second) in [(888_888, 10), (111_111, 10)] {
            let value = Utc
                .with_ymd_and_hms(2011, 11, 11, 10, 10, 10)
                .unwrap()
                .with_nanosecond(nanosecond)
                .unwrap();
            assert_eq!(
                round_frac(value, 0).unwrap().second(),
                expected_second
            );
        }
    }

    #[test]
    fn standalone_fraction_helpers_supplemental() {
        let first = Utc
            .with_ymd_and_hms(2011, 11, 11, 10, 10, 10)
            .unwrap()
            .with_nanosecond(888_888)
            .unwrap();
        let second = Utc
            .with_ymd_and_hms(2011, 11, 11, 10, 10, 10)
            .unwrap()
            .with_nanosecond(111_111)
            .unwrap();
        assert_eq!(round_frac(first, 0).unwrap().second(), 10);
        assert_eq!(round_frac(second, 0).unwrap().second(), 10);
        assert_eq!(truncate_frac(first, 0).unwrap().second(), 10);
        assert_eq!(truncate_frac(second, 0).unwrap().second(), 10);
        assert_eq!(date_fsp("2004-01-01 12:00:00.1111111"), 7);
    }

    /// Complete translation of `pkg/types/time_test.go::TestTruncateFrac`.
    #[test]
    fn test_truncate_frac() {
        for (nanosecond, expected_second) in [(888_888, 10), (111_111, 10)] {
            let value = Utc
                .with_ymd_and_hms(2011, 11, 11, 10, 10, 10)
                .unwrap()
                .with_nanosecond(nanosecond)
                .unwrap();
            assert_eq!(
                truncate_frac(value, 0).unwrap().second(),
                expected_second
            );
        }
    }

    /// Complete translation of `pkg/types/time_test.go::TestTimeSub`.
    #[test]
    fn test_time_sub() {
        let timezone = tidb_go_zoneinfo::Location::UTC;
        for (left, right, expected) in [
            (
                CoreTime::from_date(2017, 1, 18, 1, 1, 1, 0),
                CoreTime::from_date(2017, 1, 18, 0, 0, 1, 0),
                "01:01:00.000000",
            ),
            (
                CoreTime::from_date(2017, 1, 18, 1, 1, 1, 0),
                CoreTime::from_date(2017, 1, 18, 1, 1, 1, 0),
                "00:00:00.000000",
            ),
            (
                CoreTime::from_date(2019, 4, 12, 18, 20, 0, 0),
                CoreTime::from_date(2019, 4, 12, 14, 0, 0, 0),
                "04:20:00.000000",
            ),
        ] {
            let left = Time::new(left, TimeType::DateTime, 6).unwrap();
            let right = Time::new(right, TimeType::DateTime, 6).unwrap();
            assert_eq!(left.sub(right, &timezone).unwrap().to_string(), expected);
        }
    }

    /// Complete translation of `pkg/types/time_test.go::TestTimeAdd`.
    #[test]
    fn test_time_add() {
        for (time, duration, expected) in [
            (
                CoreTime::from_date(2017, 1, 18, 0, 0, 0, 0),
                MySqlDuration::new(12, 30, 59, 0, 0).unwrap(),
                "2017-01-18 12:30:59",
            ),
            (
                CoreTime::from_date(2017, 1, 18, 1, 1, 1, 0),
                MySqlDuration::new(12, 30, 59, 0, 0).unwrap(),
                "2017-01-18 13:32:00",
            ),
            (
                CoreTime::from_date(2017, 1, 18, 1, 1, 1, 123_457),
                MySqlDuration::new(12, 30, 59, 0, 6).unwrap(),
                "2017-01-18 13:32:00.123457",
            ),
            (
                CoreTime::from_date(2017, 1, 18, 1, 1, 1, 0),
                MySqlDuration::new(838, 59, 59, 0, 0).unwrap(),
                "2017-02-22 00:01:00",
            ),
            (
                CoreTime::from_date(2017, 8, 21, 15, 34, 42, 0),
                MySqlDuration::new(-838, -59, -59, 0, 0).unwrap(),
                "2017-07-17 16:34:43",
            ),
            (
                CoreTime::from_date(2017, 8, 21, 0, 0, 0, 0),
                MySqlDuration::new(1, 1, 1, 1_000, 3).unwrap(),
                "2017-08-21 01:01:01.001",
            ),
        ] {
            let time = Time::new(time, TimeType::DateTime, duration.fsp()).unwrap();
            assert_eq!(time.add_duration(duration).unwrap().to_string(), expected);
        }
    }

    #[test]
    fn test_check_month_day() {
        for (core, valid) in [
            (CoreTime::from_date(1900, 2, 29, 0, 0, 0, 0), false),
            (CoreTime::from_date(1900, 2, 28, 0, 0, 0, 0), true),
            (CoreTime::from_date(2000, 2, 29, 0, 0, 0, 0), true),
            (CoreTime::from_date(2000, 1, 1, 0, 0, 0, 0), true),
            (CoreTime::from_date(1900, 1, 1, 0, 0, 0, 0), true),
            (CoreTime::from_date(1900, 1, 31, 0, 0, 0, 0), true),
            (CoreTime::from_date(1900, 4, 1, 0, 0, 0, 0), true),
            (CoreTime::from_date(1900, 4, 31, 0, 0, 0, 0), false),
            (CoreTime::from_date(1900, 4, 30, 0, 0, 0, 0), true),
            (CoreTime::from_date(2000, 2, 30, 0, 0, 0, 0), false),
            (CoreTime::from_date(2000, 13, 1, 0, 0, 0, 0), false),
            (CoreTime::from_date(4000, 2, 29, 0, 0, 0, 0), true),
            (CoreTime::from_date(3200, 2, 29, 0, 0, 0, 0), true),
        ] {
            let value = Time::new(core, TimeType::Date, 0).unwrap();
            assert_eq!(
                value.validate(false, false, &tidb_go_zoneinfo::Location::UTC).is_ok(),
                valid,
                "{core}"
            );
        }
    }

    #[test]
    fn test_validate_date_mode_boundaries() {
        let invalid_leap = Time::new(
            CoreTime::from_date(1900, 2, 29, 0, 0, 0, 0),
            TimeType::Date,
            0,
        )
        .unwrap();
        assert!(invalid_leap.validate(false, true, &tidb_go_zoneinfo::Location::UTC).is_ok());
        let zero_in_date = Time::new(
            CoreTime::from_date(2020, 0, 1, 0, 0, 0, 0),
            TimeType::Date,
            0,
        )
        .unwrap();
        assert_eq!(
            zero_in_date.validate(false, false, &tidb_go_zoneinfo::Location::UTC),
            Err(TimeError::ZeroInDate)
        );
        assert!(zero_in_date.validate(true, false, &tidb_go_zoneinfo::Location::UTC).is_ok());
    }

    /// Go `checkDateRange` rejects only a DATETIME beyond `MaxDatetime`.
    /// Earlier dates still compare below the ceiling even with a synthetic
    /// packed microsecond value above one million.
    #[test]
    fn test_validate_datetime_max_precision_boundary() {
        let at_max = Time::new(
            CoreTime::from_date(9999, 12, 31, 23, 59, 59, 999_999),
            TimeType::DateTime,
            6,
        )
        .unwrap();
        assert!(at_max.validate(false, false, &tidb_go_zoneinfo::Location::UTC).is_ok());

        let beyond_max = Time::new(
            CoreTime::from_date(9999, 12, 31, 23, 59, 59, 1_000_000),
            TimeType::DateTime,
            6,
        )
        .unwrap();
        assert_eq!(
            beyond_max.validate(false, false, &tidb_go_zoneinfo::Location::UTC),
            Err(TimeError::InvalidDate)
        );

        let earlier_date = Time::new(
            CoreTime::from_date(2020, 1, 1, 0, 0, 0, 1_000_000),
            TimeType::DateTime,
            6,
        )
        .unwrap();
        assert!(earlier_date.validate(false, false, &tidb_go_zoneinfo::Location::UTC).is_ok());
    }

    /// Go `Time.ToPackedUint` is a raw bit-pack and does not call `Check`.
    #[test]
    fn test_to_packed_uint_preserves_raw_fields_without_validation() {
        let time = Time::new(
            CoreTime::from_date(2020, 1, 1, 24, 60, 60, 1_000_000),
            TimeType::DateTime,
            6,
        )
        .unwrap();
        let expected_ymd = ((2020_u64 * 13 + 1) << 5) | 1;
        let expected_hms = (24_u64 << 12) | (60_u64 << 6) | 60;
        let expected = ((expected_ymd << 17 | expected_hms) << 24) | 1_000_000;
        assert_eq!(time.to_packed_uint(), Ok(expected));
    }

    /// Go `Time.FromPackedUint` undoes `Time.ToPackedUint`.
    #[test]
    fn a_packed_time_unpacks_to_its_fields() {
        for (core, packed) in [
            (CoreTime::from_date(0, 0, 0, 0, 0, 0, 0), 0),
            (CoreTime::from_date(2011, 1, 1, 0, 0, 0, 0), 0x1988_0200_0000_0000),
            (CoreTime::from_date(2000, 6, 1, 10, 11, 12, 999_999), 0x1965_82a2_cc0f_423f),
        ] {
            let time = Time::new(core, TimeType::DateTime, 6).unwrap();
            assert_eq!(time.to_packed_uint(), Ok(packed));
            assert_eq!(Time::from_packed_uint(packed, TimeType::DateTime, 6), Ok(time));
        }
    }

    /// Complete translation of `pkg/types/time_test.go::TestCheckTimestamp`.
    #[test]
    fn test_check_timestamp() {
        let shanghai: tidb_go_zoneinfo::Location = "Asia/Shanghai".parse().unwrap();
        let los_angeles: tidb_go_zoneinfo::Location = "America/Los_Angeles".parse().unwrap();
        let london: tidb_go_zoneinfo::Location = "Europe/London".parse().unwrap();
        for (timezone, core, valid) in [
            (
                shanghai,
                CoreTime::from_date(2038, 1, 19, 11, 14, 7, 0),
                true,
            ),
            (shanghai, CoreTime::from_date(1970, 1, 1, 8, 1, 1, 0), true),
            (
                shanghai,
                CoreTime::from_date(2038, 1, 19, 12, 14, 7, 0),
                false,
            ),
            (shanghai, CoreTime::from_date(1970, 1, 1, 7, 1, 1, 0), false),
            (
                tidb_go_zoneinfo::Location::UTC,
                CoreTime::from_date(2038, 1, 19, 3, 14, 7, 0),
                true,
            ),
            (
                tidb_go_zoneinfo::Location::UTC,
                CoreTime::from_date(1970, 1, 1, 0, 1, 1, 0),
                true,
            ),
            (
                tidb_go_zoneinfo::Location::UTC,
                CoreTime::from_date(2038, 1, 19, 4, 14, 7, 0),
                false,
            ),
            (
                tidb_go_zoneinfo::Location::UTC,
                CoreTime::from_date(1969, 1, 1, 0, 0, 0, 0),
                false,
            ),
            (
                los_angeles,
                CoreTime::from_date(2018, 3, 11, 1, 0, 50, 0),
                true,
            ),
            (
                los_angeles,
                CoreTime::from_date(2018, 3, 11, 2, 0, 16, 0),
                false,
            ),
            (
                los_angeles,
                CoreTime::from_date(2018, 3, 11, 3, 0, 20, 0),
                true,
            ),
            (
                shanghai,
                CoreTime::from_date(2018, 3, 11, 1, 0, 50, 0),
                true,
            ),
            (
                shanghai,
                CoreTime::from_date(2018, 3, 11, 2, 0, 16, 0),
                true,
            ),
            (
                shanghai,
                CoreTime::from_date(2018, 3, 11, 3, 0, 20, 0),
                true,
            ),
            (london, CoreTime::from_date(2019, 3, 31, 0, 0, 20, 0), true),
            (london, CoreTime::from_date(2019, 3, 31, 1, 0, 20, 0), false),
            (london, CoreTime::from_date(2019, 3, 31, 2, 0, 20, 0), true),
        ] {
            let value = Time::new(core, TimeType::Timestamp, 0).unwrap();
            assert_eq!(
                value.validate(false, false, &timezone).is_ok(),
                valid,
                "{timezone} {core}"
            );
        }
        assert!(Time::new(CoreTime::default(), TimeType::Timestamp, 0)
            .unwrap()
            .validate(false, false, &tidb_go_zoneinfo::Location::UTC)
            .is_ok());
    }
}
