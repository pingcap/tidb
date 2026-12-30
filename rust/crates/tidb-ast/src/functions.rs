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

//! Go `pkg/parser/ast/functions.go`'s time units.

/// Go `ast.TimeUnitType`, by the number `TTLInfo.IntervalTimeUnit` stores.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[repr(i64)]
pub enum TimeUnitType {
    /// Go `TimeUnitInvalid`.
    #[default]
    Invalid = 0,
    /// Go `TimeUnitMicrosecond`.
    Microsecond = 1,
    /// Go `TimeUnitSecond`.
    Second = 2,
    /// Go `TimeUnitMinute`.
    Minute = 3,
    /// Go `TimeUnitHour`.
    Hour = 4,
    /// Go `TimeUnitDay`.
    Day = 5,
    /// Go `TimeUnitWeek`.
    Week = 6,
    /// Go `TimeUnitMonth`.
    Month = 7,
    /// Go `TimeUnitQuarter`.
    Quarter = 8,
    /// Go `TimeUnitYear`.
    Year = 9,
    /// Go `TimeUnitSecondMicrosecond`.
    SecondMicrosecond = 10,
    /// Go `TimeUnitMinuteMicrosecond`.
    MinuteMicrosecond = 11,
    /// Go `TimeUnitMinuteSecond`.
    MinuteSecond = 12,
    /// Go `TimeUnitHourMicrosecond`.
    HourMicrosecond = 13,
    /// Go `TimeUnitHourSecond`.
    HourSecond = 14,
    /// Go `TimeUnitHourMinute`.
    HourMinute = 15,
    /// Go `TimeUnitDayMicrosecond`.
    DayMicrosecond = 16,
    /// Go `TimeUnitDaySecond`.
    DaySecond = 17,
    /// Go `TimeUnitDayMinute`.
    DayMinute = 18,
    /// Go `TimeUnitDayHour`.
    DayHour = 19,
    /// Go `TimeUnitYearMonth`.
    YearMonth = 20,
}

impl TimeUnitType {
    /// Every unit but `Invalid`, by its number less one.
    const ALL: [Self; 20] = [
        Self::Microsecond,
        Self::Second,
        Self::Minute,
        Self::Hour,
        Self::Day,
        Self::Week,
        Self::Month,
        Self::Quarter,
        Self::Year,
        Self::SecondMicrosecond,
        Self::MinuteMicrosecond,
        Self::MinuteSecond,
        Self::HourMicrosecond,
        Self::HourSecond,
        Self::HourMinute,
        Self::DayMicrosecond,
        Self::DaySecond,
        Self::DayMinute,
        Self::DayHour,
        Self::YearMonth,
    ];

    /// Go's `ast.TimeUnitType(i)` conversion. A number that names no unit is
    /// `Invalid`: Go keeps it, and prints it as the empty string too.
    #[must_use]
    pub fn from_i64(value: i64) -> Self {
        usize::try_from(value.wrapping_sub(1))
            .ok()
            .and_then(|index| Self::ALL.get(index).copied())
            .unwrap_or_default()
    }

    /// The unit `name` spells, in any letter case.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|unit| unit.as_str().eq_ignore_ascii_case(name))
    }

    /// Go `TimeUnitType.String`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Invalid => "",
            Self::Microsecond => "MICROSECOND",
            Self::Second => "SECOND",
            Self::Minute => "MINUTE",
            Self::Hour => "HOUR",
            Self::Day => "DAY",
            Self::Week => "WEEK",
            Self::Month => "MONTH",
            Self::Quarter => "QUARTER",
            Self::Year => "YEAR",
            Self::SecondMicrosecond => "SECOND_MICROSECOND",
            Self::MinuteMicrosecond => "MINUTE_MICROSECOND",
            Self::MinuteSecond => "MINUTE_SECOND",
            Self::HourMicrosecond => "HOUR_MICROSECOND",
            Self::HourSecond => "HOUR_SECOND",
            Self::HourMinute => "HOUR_MINUTE",
            Self::DayMicrosecond => "DAY_MICROSECOND",
            Self::DaySecond => "DAY_SECOND",
            Self::DayMinute => "DAY_MINUTE",
            Self::DayHour => "DAY_HOUR",
            Self::YearMonth => "YEAR_MONTH",
        }
    }

    /// Go `TimeUnitType.Duration`.
    ///
    /// # Errors
    /// A unit whose length varies or that names two fields.
    pub fn duration(self) -> Result<std::time::Duration, String> {
        let microseconds = match self {
            Self::Microsecond => 1,
            Self::Second => 1_000_000,
            Self::Minute => 60_000_000,
            Self::Hour => 3_600_000_000,
            Self::Day => 86_400_000_000,
            Self::Week => 604_800_000_000,
            Self::Month | Self::Quarter | Self::Year => {
                return Err(format!("{self} is not a constant time interval and cannot be used here"))
            }
            _ => return Err(format!("{self} is a composite time unit and is not supported yet")),
        };
        Ok(std::time::Duration::from_micros(microseconds))
    }
}

impl std::fmt::Display for TimeUnitType {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

crate::visitable!(leaf TimeUnitType);
