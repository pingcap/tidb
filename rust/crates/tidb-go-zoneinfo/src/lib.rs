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

//! Go `time.Location` (`time/zoneinfo.go`): a named time zone and the offset
//! in force at an instant.
//!
//! The rules come from the host's zone files, as Go's do, so that a node
//! follows an update of the system's tzdata, and agrees with the Go nodes and
//! with TiKV beside it. The table inside the binary is only the last resort,
//! as Go's is.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub mod format;
mod zoneinfo_read;

use std::collections::HashMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::str::FromStr;
use std::sync::LazyLock;

use chrono::{
    DateTime, Datelike as _, FixedOffset, LocalResult, NaiveDate, NaiveDateTime, NaiveTime, Offset,
    TimeDelta, TimeZone,
};
use tidb_goruntime::sync::RwLock;

const SECONDS_PER_DAY: i64 = 86_400;

/// Go `time.LoadLocation` failed: no source has a zone of this name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnknownZone(pub String);

impl fmt::Display for UnknownZone {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unknown time zone {}", self.0)
    }
}

impl std::error::Error for UnknownZone {}

/// Go's `zone`: one of the offsets a location uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Zone {
    /// The abbreviation (`CET`).
    name: &'static str,
    /// Seconds east of UTC.
    offset: i32,
    is_dst: bool,
}

/// Go's `zoneTrans`: from `when` on, `zone` is in force.
#[derive(Clone, Copy, Debug)]
struct ZoneTrans {
    when: i64,
    zone: Zone,
}

/// The time during which one offset is in force: `start <= instant < end`.
#[derive(Clone, Copy, Debug)]
struct Period {
    zone: Zone,
    start: i64,
    end: i64,
}

/// The rules of one zone.
#[derive(Debug)]
struct Rules {
    name: &'static str,
    /// The zone before the first transition (Go `lookupFirstZone`).
    first_zone: Zone,
    tx: Vec<ZoneTrans>,
    /// What follows the last transition, when the file says so.
    extend: Option<Extend>,
    /// The period in force when the zone was loaded: nearly every lookup.
    cache: Period,
}

/// Go `Location.extend`, the POSIX `TZ` text that ends a zone file, parsed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Extend {
    /// One offset for good.
    Standard(Zone),
    /// Two offsets that alternate every year.
    Alternating {
        standard: Zone,
        daylight: Zone,
        start: Rule,
        end: Rule,
    },
}

/// Go's `rule`: a day of the year and the second of that day.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Rule {
    day: RuleDay,
    time: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RuleDay {
    /// `Jn`: day 1 to 365; February 29 is never counted.
    Julian(i64),
    /// `n`: day 0 to 365; February 29 is counted.
    DayOfYear(i64),
    /// `Mm.w.d`: weekday `d` of week `w` (5 is the last one) of month `m`.
    MonthWeekDay { month: u32, week: u32, day: u32 },
}

/// A time zone with its rules (Go `*time.Location`): two are equal when they
/// are the same zone, loaded once per name.
#[derive(Clone, Copy)]
pub struct Location(&'static Rules);

const UTC_ZONE: Zone = Zone {
    name: "UTC",
    offset: 0,
    is_dst: false,
};

static UTC_RULES: Rules = Rules {
    name: "UTC",
    first_zone: UTC_ZONE,
    tx: Vec::new(),
    extend: None,
    cache: Period {
        zone: UTC_ZONE,
        start: i64::MIN,
        end: i64::MAX,
    },
};

/// Go timeutil's `locCache`: every zone used in the life of the process.
static LOCATIONS: LazyLock<RwLock<HashMap<String, Location>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

impl Location {
    /// Go `time.UTC`.
    pub const UTC: Self = Self(&UTC_RULES);

    /// Loads a zone by its name (Go `time.LoadLocation`, behind timeutil's
    /// `locCache`): from the directory `$ZONEINFO`, from the system's zone
    /// directories, or else from the table in the binary.
    ///
    /// # Errors
    ///
    /// [`UnknownZone`] when no source has a readable zone of this name.
    pub fn load(name: &str) -> Result<Self, UnknownZone> {
        if name == "UTC" {
            return Ok(Self::UTC);
        }
        if let Some(location) = LOCATIONS.read().unwrap().get(name) {
            return Ok(*location);
        }
        let rules = zoneinfo_read::load(name).ok_or_else(|| UnknownZone(name.to_owned()))?;
        // The first one stored stays, so that a zone has one identity.
        Ok(*LOCATIONS
            .write()
            .unwrap()
            .entry(name.to_owned())
            .or_insert_with(|| Self(Box::leak(Box::new(rules)))))
    }

    /// The name the zone was loaded by (Go `Location.String`).
    #[must_use]
    pub fn name(self) -> &'static str {
        self.0.name
    }

    fn offset_at(self, instant: i64) -> LocationOffset {
        LocationOffset {
            location: self,
            zone: self.0.lookup(instant).zone,
        }
    }
}

impl Rules {
    /// Go `Location.lookup`: the period that holds `instant`.
    fn lookup(&self, instant: i64) -> Period {
        if self.cache.start <= instant && instant < self.cache.end {
            return self.cache;
        }
        self.search(instant)
    }

    fn search(&self, instant: i64) -> Period {
        let next = self.tx.partition_point(|tx| tx.when <= instant);
        let end = self.tx.get(next).map_or(i64::MAX, |tx| tx.when);
        let Some(last) = next.checked_sub(1).map(|index| self.tx[index]) else {
            return Period {
                zone: self.first_zone,
                start: i64::MIN,
                end,
            };
        };
        // Past the last transition the text at the end of the file decides.
        let extend = self.extend.as_ref().filter(|_| next == self.tx.len());
        if let Some(period) = extend.and_then(|extend| extend.lookup(last.when, instant)) {
            return period;
        }
        Period {
            zone: last.zone,
            start: last.when,
            end,
        }
    }
}

impl Extend {
    /// Go `tzset`: the period that holds `instant`, which is not before
    /// `last`, the last transition of the file. A period ends with the year at
    /// the latest.
    fn lookup(&self, last: i64, instant: i64) -> Option<Period> {
        let (standard, daylight, start, end) = match *self {
            Self::Standard(zone) => {
                return Some(Period {
                    zone,
                    start: last,
                    end: i64::MAX,
                });
            }
            Self::Alternating {
                standard,
                daylight,
                start,
                end,
            } => (standard, daylight, start, end),
        };
        let day = DateTime::from_timestamp(instant, 0)?.date_naive();
        let year = day.year();
        let year_start = NaiveDate::from_yo_opt(year, 1)?
            .and_time(NaiveTime::MIN)
            .and_utc()
            .timestamp();
        let days = if day.leap_year() { 366 } else { 365 };

        let mut start = year_start + start.seconds(year, standard.offset);
        let mut end = year_start + end.seconds(year, daylight.offset);
        let (mut outer, mut inner) = (standard, daylight);
        // South of the equator the daylight time spans the new year.
        if end < start {
            (start, end) = (end, start);
            (outer, inner) = (inner, outer);
        }
        Some(if instant < start {
            Period {
                zone: outer,
                start: year_start,
                end: start,
            }
        } else if instant >= end {
            Period {
                zone: outer,
                start: end,
                end: year_start + days * SECONDS_PER_DAY,
            }
        } else {
            Period {
                zone: inner,
                start,
                end,
            }
        })
    }
}

impl Rule {
    /// Go `tzruleTime`: seconds from the start of `year`, in UTC, at which the
    /// rule takes effect under `offset`, the offset in force before it.
    fn seconds(self, year: i32, offset: i32) -> i64 {
        let leap = NaiveDate::from_yo_opt(year, 366).is_some();
        let day = match self.day {
            RuleDay::Julian(day) => day - 1 + i64::from(leap && day >= 60),
            RuleDay::DayOfYear(day) => day,
            RuleDay::MonthWeekDay { month, week, day } => {
                let first = NaiveDate::from_ymd_opt(year, month, 1).expect("a parsed month");
                let to_weekday = (day + 7 - first.weekday().num_days_from_sunday()) % 7;
                let mut day = to_weekday + (week - 1) * 7;
                // Week 5 is the last one that the month has.
                if first.with_day(day + 1).is_none() {
                    day -= 7;
                }
                i64::from(first.ordinal0() + day)
            }
        };
        day * SECONDS_PER_DAY + self.time - i64::from(offset)
    }
}

impl PartialEq for Location {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self.0, other.0)
    }
}

impl Eq for Location {}

impl Hash for Location {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name().hash(state);
    }
}

impl fmt::Debug for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for Location {
    type Err = UnknownZone;

    fn from_str(name: &str) -> Result<Self, UnknownZone> {
        Self::load(name)
    }
}

/// The offset of a [`Location`] at one instant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocationOffset {
    location: Location,
    zone: Zone,
}

impl LocationOffset {
    /// The zone's abbreviation at the instant (Go `Time.Zone`): `CET`, or a
    /// numeric `-03`.
    #[must_use]
    pub fn abbreviation(&self) -> &'static str {
        self.zone.name
    }
}

impl Offset for LocationOffset {
    fn fix(&self) -> FixedOffset {
        FixedOffset::east_opt(self.zone.offset).expect("checked when the zone was read")
    }
}

impl fmt::Display for LocationOffset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.zone.name)
    }
}

impl TimeZone for Location {
    type Offset = LocationOffset;

    fn from_offset(offset: &LocationOffset) -> Self {
        offset.location
    }

    fn offset_from_local_date(&self, local: &NaiveDate) -> LocalResult<LocationOffset> {
        self.offset_from_local_datetime(&local.and_time(NaiveTime::MIN))
    }

    /// The offsets under which some instant shows this clock: none in a gap,
    /// two (the earlier instant first) where a clock is set back.
    fn offset_from_local_datetime(&self, local: &NaiveDateTime) -> LocalResult<LocationOffset> {
        let clock = local.and_utc().timestamp();
        // Every offset is shorter than a day, so the instant lies in here.
        let (first, last) = (clock - SECONDS_PER_DAY, clock + SECONDS_PER_DAY);
        let mut period = self.0.lookup(first);
        let mut found = LocalResult::None;
        loop {
            let instant = clock - i64::from(period.zone.offset);
            if period.start <= instant && instant < period.end {
                let offset = LocationOffset {
                    location: *self,
                    zone: period.zone,
                };
                found = match found {
                    LocalResult::None => LocalResult::Single(offset),
                    LocalResult::Single(earliest) | LocalResult::Ambiguous(earliest, _) => {
                        LocalResult::Ambiguous(earliest, offset)
                    }
                };
            }
            if period.end > last {
                return found;
            }
            period = self.0.lookup(period.end);
        }
    }

    fn offset_from_utc_date(&self, utc: &NaiveDate) -> LocationOffset {
        self.offset_from_utc_datetime(&utc.and_time(NaiveTime::MIN))
    }

    fn offset_from_utc_datetime(&self, utc: &NaiveDateTime) -> LocationOffset {
        self.offset_at(utc.and_utc().timestamp())
    }
}

/// Go `time.Date`: the instant at which the clocks of `zone` show `clock`.
///
/// A clock that is shown twice names either instant, as Go's rule has it, and
/// one that is skipped names an instant whose clock is another one.
pub fn date<Tz: TimeZone>(zone: &Tz, clock: NaiveDateTime) -> DateTime<Tz> {
    let offset_at = |instant: NaiveDateTime| {
        TimeDelta::seconds(zone.offset_from_utc_datetime(&instant).fix().local_minus_utc().into())
    };
    // Reads the offset at the clock taken as UTC, and once more at the instant
    // which that offset gives, in case a transition lies between the two.
    zone.from_utc_datetime(&(clock - offset_at(clock - offset_at(clock))))
}

#[cfg(test)]
mod tests;
