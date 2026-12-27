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

//! Go's `time.Parse` with its exact error text (`tidb_go_zoneinfo::format`).
//!
//! TiDB returns `time.ParseInLocation`'s error verbatim from several system
//! variables (`checkTimeSystemVar` with `15:04` and `15:04 -0700`), so the
//! client sees Go's `parsing time "x" as "15:04": cannot parse "x" as "15"`.
//!
//! It also renders `time.Time.String()`, the layout `%v` prints a time with
//! (Go errors such as `ErrTxnAbortedByGC` and `ErrSnapshotTooOld` embed it).

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

pub use tidb_go_zoneinfo::format::{
    format_rfc3339_nano, go_time_quote, parse, parse_clock, parse_rfc3339, ParsedClock, ParsedTime, ParsedZone, RFC3339, UNIX_DATE,
};

use std::fmt::Write as _;
use std::sync::LazyLock;

use chrono::{Datelike as _, Offset as _, TimeZone as _, Timelike as _};

/// Go's zero `time.Time`.
#[must_use]
pub fn go_zero_time() -> chrono::DateTime<chrono::FixedOffset> {
    chrono::DateTime::<chrono::Utc>::from_timestamp(-62_135_596_800, 0)
        .expect("Go's zero time is representable")
        .fixed_offset()
}

/// Go `time.Time.String()` of a time in `location` without a monotonic
/// reading: the layout `2006-01-02 15:04:05.999999999 -0700 MST`, the
/// fraction without trailing zeros and the zone named by its abbreviation
/// (`PST`, or a numeric `-03` for a zone the database names that way).
#[must_use]
pub fn go_time_string_in(time: chrono::DateTime<tidb_go_zoneinfo::Location>) -> String {
    let offset = time.offset();
    let mut out = format_time(time.naive_utc(), offset.fix());
    out.push(' ');
    out.push_str(offset.abbreviation());
    out
}

// Like Go's time.Local, resolve the process zone once, on first use.
static LOCAL_ZONE: LazyLock<Option<tidb_go_zoneinfo::Location>> =
    LazyLock::new(|| tidb_timeutil::infer_system_tz().parse().ok());

/// [`go_time_string_in`] in the process's local zone, which is what Go's
/// `%v` of a `time.Local` value prints (`oracle.GetTimeFromTS`,
/// `time.Now()`).
#[must_use]
pub fn go_time_string(time: chrono::DateTime<chrono::Local>) -> String {
    if let Some(zone) = *LOCAL_ZONE {
        return go_time_string_in(time.with_timezone(&zone));
    }
    // Go repeats the numeric offset when the zone is unnamed.
    let offset = *time.offset();
    let mut out = format_time(time.naive_utc(), offset);
    out.push(' ');
    push_offset(&mut out, offset);
    out
}

/// Go `time.Now().Format(time.RFC3339)`, in the local zone.
#[must_use]
pub fn now_rfc3339() -> String {
    chrono::Local::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// Go `time.UnixMilli(millis).String()`: a Unix millisecond instant as a
/// `time.Local` value (`oracle.GetTimeFromTS`, `model.TSConvert2Time`).
#[must_use]
pub fn go_unix_milli_string(millis: i64) -> String {
    if let Some(zone) = *LOCAL_ZONE {
        let time = zone
            .timestamp_millis_opt(millis)
            .single()
            .expect("Unix milliseconds fit Chrono");
        return go_time_string_in(time);
    }
    let time = chrono::Local
        .timestamp_millis_opt(millis)
        .single()
        .expect("Unix milliseconds fit Chrono");
    go_time_string(time)
}

/// Go `time.Time.String()` of a time parsed from RFC 3339: `time.Parse` puts
/// it in UTC for `Z`, in `time.Local` when the offset is the local one, and in
/// an unnamed zone, printed as its offset again, otherwise.
#[must_use]
pub fn go_parsed_time_string(time: &chrono::DateTime<chrono::FixedOffset>) -> String {
    let offset = *time.offset();
    let mut out = format_time(time.naive_utc(), offset);
    out.push(' ');
    if offset.local_minus_utc() == 0 {
        out.push_str("UTC");
    } else {
        let local = time.with_timezone(&chrono::Local);
        if *local.offset() == offset {
            return go_time_string(local);
        }
        push_offset(&mut out, offset);
    }
    out
}

/// `encoding/json` of a Go `time.Time` field (`#[serde(with = ...)]`).
pub mod go_time_json {
    use chrono::{DateTime, Datelike as _, FixedOffset, TimeZone};
    use serde::{Deserialize as _, Deserializer, Serializer};

    /// Go `Time.MarshalJSON`.
    ///
    /// # Errors
    /// A year JSON cannot carry.
    pub fn marshal<Tz: TimeZone>(time: &DateTime<Tz>) -> Result<String, &'static str> {
        if !(0..=9999).contains(&time.year()) {
            return Err("Time.MarshalJSON: year outside of range [0,9999]");
        }
        Ok(super::format_rfc3339_nano(time))
    }

    /// # Errors
    /// [`marshal`]'s and the serializer's.
    pub fn serialize<Tz: TimeZone, S: Serializer>(time: &DateTime<Tz>, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&marshal(time).map_err(serde::ser::Error::custom)?)
    }

    /// Go `Time.UnmarshalJSON`; `null` leaves the zero time.
    ///
    /// # Errors
    /// A text that is no RFC 3339 time.
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<DateTime<FixedOffset>, D::Error> {
        let text = Option::<String>::deserialize(deserializer)?;
        super::parse_rfc3339(text.as_deref().unwrap_or("0001-01-01T00:00:00Z"))
            .map_err(serde::de::Error::custom)
    }
}

fn format_time(utc: chrono::NaiveDateTime, offset: chrono::FixedOffset) -> String {
    let mut out = String::with_capacity(40);
    if let Some(local) = utc.checked_add_offset(offset) {
        push_year(&mut out, local.year());
        out.push('-');
        push_two_digits(&mut out, local.month());
        out.push('-');
        push_two_digits(&mut out, local.day());
        out.push(' ');
        push_two_digits(&mut out, local.hour());
        out.push(':');
        push_two_digits(&mut out, local.minute());
        out.push(':');
        let second = local.second() + local.nanosecond() / 1_000_000_000;
        push_two_digits(&mut out, second);
    } else {
        // Chrono can display a local date outside the NaiveDateTime range.
        let time = chrono::DateTime::<chrono::FixedOffset>::from_naive_utc_and_offset(utc, offset);
        push_year(&mut out, time.year());
        write!(out, "{}", time.format("-%m-%d %H:%M:%S")).expect("writing to a String succeeds");
    }
    let nanos = utc.nanosecond();
    if nanos != 0 {
        write!(out, ".{nanos:09}").expect("writing to a String succeeds");
        out.truncate(out.trim_end_matches('0').len());
    }
    out.push(' ');
    push_offset(&mut out, offset);
    out
}

fn push_year(out: &mut String, year: i32) {
    if year < 0 {
        out.push('-');
    }
    let year = year.unsigned_abs();
    if year < 10_000 {
        push_two_digits(out, year / 100);
        push_two_digits(out, year % 100);
    } else {
        write!(out, "{year}").expect("writing to a String succeeds");
    }
}

fn push_offset(out: &mut String, offset: chrono::FixedOffset) {
    // Go truncates historical offsets with a sub-minute component.
    let minutes = offset.local_minus_utc() / 60;
    out.push(if minutes < 0 { '-' } else { '+' });
    let minutes = minutes.unsigned_abs();
    push_two_digits(out, minutes / 60);
    push_two_digits(out, minutes % 60);
}

fn push_two_digits(out: &mut String, value: u32) {
    out.push(char::from(b'0' + (value / 10) as u8));
    out.push(char::from(b'0' + (value % 10) as u8));
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `Time.Format(time.RFC3339Nano)` and `Time.MarshalJSON`.
    #[test]
    fn rfc3339_nano_as_go() {
        let at = |seconds: i32, nanos: u32| {
            chrono::FixedOffset::east_opt(seconds)
                .unwrap()
                .with_ymd_and_hms(2026, 8, 8, 12, 0, 0)
                .unwrap()
                + chrono::Duration::nanoseconds(i64::from(nanos))
        };
        for (time, text) in [
            (at(0, 0), "2026-08-08T12:00:00Z"),
            (at(0, 500_000_000), "2026-08-08T12:00:00.5Z"),
            (at(19_800, 123_456_789), "2026-08-08T12:00:00.123456789+05:30"),
            (at(-12_600, 10), "2026-08-08T12:00:00.00000001-03:30"),
            // Shanghai's mean time: Go drops the 43 seconds, it does not round.
            (at(29_143, 0), "2026-08-08T12:00:00+08:05"),
        ] {
            assert_eq!(super::format_rfc3339_nano(&time), text);
            assert_eq!(super::go_time_json::marshal(&time).as_deref(), Ok(text));
        }
        let late = chrono::Utc.with_ymd_and_hms(10_000, 1, 1, 0, 0, 0).unwrap();
        assert_eq!(
            super::go_time_json::marshal(&late),
            Err("Time.MarshalJSON: year outside of range [0,9999]")
        );
    }

    /// Go prints a time parsed at a foreign offset with that offset twice.
    #[test]
    fn a_parsed_time_prints_its_zone_as_go() {
        let text = |value: &str| super::go_parsed_time_string(&chrono::DateTime::parse_from_rfc3339(value).unwrap());
        assert_eq!(text("2026-08-08T12:00:00.5Z"), "2026-08-08 12:00:00.5 +0000 UTC");
        assert_eq!(text("2026-08-08T12:00:00+05:43"), "2026-08-08 12:00:00 +0543 +0543");
    }

    /// Go `time.Time.String()`: the same instants Go's 9006 error printed on
    /// a `America/Los_Angeles` host, in standard and in daylight time.
    #[test]
    fn time_string_matches_go_in_a_named_zone() {
        use chrono::TimeZone as _;
        let zone = tidb_go_zoneinfo::Location::load("America/Los_Angeles").unwrap();
        assert_eq!(
            go_time_string_in(zone.timestamp_millis_opt(946_713_600_000).unwrap()),
            "2000-01-01 00:00:00 -0800 PST"
        );
        assert_eq!(
            go_time_string_in(zone.timestamp_millis_opt(1_792_512_051_740).unwrap()),
            "2026-10-20 09:00:51.74 -0700 PDT"
        );
        assert_eq!(
            go_time_string_in(
                tidb_go_zoneinfo::Location::UTC
                    .timestamp_millis_opt(946_684_800_001)
                    .unwrap()
            ),
            "2000-01-01 00:00:00.001 +0000 UTC"
        );
        assert_eq!(
            go_time_string_in(
                tidb_go_zoneinfo::Location::load("America/Sao_Paulo").unwrap()
                    .timestamp_millis_opt(946_684_800_000)
                    .unwrap()
            ),
            "1999-12-31 22:00:00 -0200 -02"
        );
    }

    #[test]
    fn time_string_uses_go_year_and_offset_formatting() {
        use chrono::TimeZone as _;
        let dates = [
            (
                tidb_go_zoneinfo::Location::UTC,
                253_402_300_800,
                "10000-01-01 00:00:00.000000001 +0000 UTC",
            ),
            (
                tidb_go_zoneinfo::Location::UTC,
                -62_198_755_200,
                "-0001-01-01 00:00:00.000000001 +0000 UTC",
            ),
            (
                tidb_go_zoneinfo::Location::load("America/Los_Angeles").unwrap(),
                -2_840_140_800,
                "1879-12-31 16:07:02.000000001 -0752 LMT",
            ),
        ];
        for (zone, seconds, expected) in dates {
            let time = zone.timestamp_opt(seconds, 1).unwrap();
            assert_eq!(go_time_string_in(time), expected);
        }
    }

}
