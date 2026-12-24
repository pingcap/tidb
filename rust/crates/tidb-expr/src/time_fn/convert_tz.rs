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
// See the License for the specific language governing permissions and
// limitations under the License.

//! `CONVERT_TZ(dt, from_tz, to_tz)`, transcreated from `builtinConvertTzSig`
//! (`pkg/expression/builtin_time.go`) and `expression.timeZone2int`
//! (`util.go`).
//!
//! - A clock that the daylight saving fall-back repeats names the instant that
//!   Go's `time.Date` picks: the earlier one in `US/Eastern`, the later one in
//!   `Europe/Paris`.
//! - A clock inside a spring-forward gap is the transition itself, without the
//!   fraction (`AdjustedGoTime`); in a gap wider than four hours it is NULL,
//!   like every other failure here: unknown zones, offsets out of range
//!   (`+14:01`, `+13:60`), and zero or invalid dates.
//! - `SYSTEM` is the process-local zone, as Go's `time.Local`.

use std::sync::LazyLock;

use regex::Regex;
use tidb_datatype::{core_time_from_datetime, SessionTimeZone, Time, TimeType};
use tidb_go_zoneinfo::Location;

/// Go `convertTzFunctionClass`'s `tzRegex`.
static TZ_OFFSET_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(^[-+](0?[0-9]|1[0-3]):[0-5]?[0-9]$)|(^\+14:00?$)").unwrap());

/// Resolves a CONVERT_TZ zone argument; `None` means the Go evaluator would
/// return NULL.
pub(crate) fn parse_conv_tz(s: &str) -> Option<SessionTimeZone> {
    if s.is_empty() {
        return None;
    }
    if TZ_OFFSET_RE.is_match(s) {
        // Go `timeZone2int`.
        let sign = if s.starts_with('-') { -1 } else { 1 };
        let body = &s[1..];
        let (h, m) = body.split_once(':').expect("regex guarantees a colon");
        let h: i32 = h.parse().expect("regex guarantees digits");
        let m: i32 = m.parse().expect("regex guarantees digits");
        return Some(SessionTimeZone::Fixed {
            name: "".into(),
            offset_secs: sign * (h * 3600 + m * 60),
        });
    }
    if s == "Local" || s.eq_ignore_ascii_case("SYSTEM") {
        return Some(SessionTimeZone::Local);
    }
    Location::load(s).ok().map(SessionTimeZone::Named)
}

/// Go `builtinConvertTzSig.convertTz`.
pub(crate) fn convert_tz(
    time: Time,
    from: &SessionTimeZone,
    to: &SessionTimeZone,
    fsp: i64,
) -> Option<Time> {
    let instant = time.core_time().adjusted_datetime(from).ok()?;
    let core = core_time_from_datetime(instant.with_timezone(to));
    Time::new(core, TimeType::DateTime, fsp).ok()
}

#[cfg(test)]
mod tests {
    use crate::Datum;
    use chrono::{Local, NaiveDateTime, TimeZone as _};
    use tidb_go_zoneinfo::Location;

    fn s(v: &str) -> Datum {
        Datum::new_string_datum(v.to_string())
    }

    /// The function's answer as text; `Datum::Null` is NULL.
    fn convert_tz(args: &[Datum]) -> Datum {
        let answer = crate::tests::builtin("convert_tz", args).unwrap();
        match answer {
            Datum::Null => Datum::Null,
            answer => s(&answer.sql_string().unwrap()),
        }
    }

    fn call(dt: &str, from: &str, to: &str) -> Datum {
        convert_tz(&[s(dt), s(from), s(to)])
    }

    /// Exact Go `TestConvertTz` scalar matrix. The two `SYSTEM` rows below
    /// are computed separately from the process-local zone, just as the Go
    /// test computes them with `time.LoadLocation("Local")`.
    #[test]
    fn test_convert_tz() {
        let rows = [
            (
                s("2004-01-01 12:00:00.111"),
                s("-00:00"),
                s("+12:34"),
                Some("2004-01-02 00:34:00.111"),
            ),
            (
                s("2004-01-01 12:00:00.11"),
                s("+00:00"),
                s("+12:34"),
                Some("2004-01-02 00:34:00.11"),
            ),
            (
                s("2004-01-01 12:00:00.11111111111"),
                s("-00:00"),
                s("+12:34"),
                Some("2004-01-02 00:34:00.111111"),
            ),
            (
                s("2004-01-01 12:00:00"),
                s("GMT"),
                s("MET"),
                Some("2004-01-01 13:00:00"),
            ),
            (
                s("2004-01-01 12:00:00"),
                s("-01:00"),
                s("-12:00"),
                Some("2004-01-01 01:00:00"),
            ),
            (
                s("2004-01-01 12:00:00"),
                s("-00:00"),
                s("+13:00"),
                Some("2004-01-02 01:00:00"),
            ),
            (
                s("2004-01-01 12:00:00"),
                s("-00:00"),
                s("-13:00"),
                Some("2003-12-31 23:00:00"),
            ),
            (s("2004-01-01 12:00:00"), s("-00:00"), s("-12:88"), None),
            (s("2004-01-01 12:00:00"), s("+10:82"), s("GMT"), None),
            (
                s("2004-01-01 12:00:00"),
                s("+00:00"),
                s("GMT"),
                Some("2004-01-01 12:00:00"),
            ),
            (
                s("2004-01-01 12:00:00"),
                s("GMT"),
                s("+00:00"),
                Some("2004-01-01 12:00:00"),
            ),
            (
                Datum::Int(20_040_101),
                s("+00:00"),
                s("+10:32"),
                Some("2004-01-01 10:32:00"),
            ),
            (
                Datum::Real(314_159.0 / 100_000.0),
                s("+00:00"),
                s("+10:32"),
                None,
            ),
            (s("2004-01-01 12:00:00"), s(""), s("GMT"), None),
            (s("2004-01-01 12:00:00"), s("GMT"), s(""), None),
            (s("2004-01-01 12:00:00"), s("a"), s("GMT"), None),
            (s("2004-01-01 12:00:00"), s("0"), s("GMT"), None),
            (s("2004-01-01 12:00:00"), s("GMT"), s("a"), None),
            (s("2004-01-01 12:00:00"), s("GMT"), s("0"), None),
            (Datum::Null, s("GMT"), s("+00:00"), None),
            (s("2004-01-01 12:00:00"), Datum::Null, s("+00:00"), None),
            (s("2004-01-01 12:00:00"), s("GMT"), Datum::Null, None),
            (
                s("2004-01-01 12:00:00"),
                s("GMT"),
                s("+10:00"),
                Some("2004-01-01 22:00:00"),
            ),
            (
                s("2004-01-01 12:00:00"),
                s("+00:00"),
                s("MET"),
                Some("2004-01-01 13:00:00"),
            ),
            (
                s("2004-01-01 12:00:00"),
                s("+00:00"),
                s("+14:00"),
                Some("2004-01-02 02:00:00"),
            ),
            (
                s("2021-10-31 02:59:59"),
                s("+02:00"),
                s("Europe/Amsterdam"),
                Some("2021-10-31 02:59:59"),
            ),
            (
                s("2021-10-31 03:00:00"),
                s("+01:00"),
                s("Europe/Amsterdam"),
                Some("2021-10-31 03:00:00"),
            ),
            (
                s("2021-10-31 02:00:00"),
                s("+02:00"),
                s("Europe/Amsterdam"),
                Some("2021-10-31 02:00:00"),
            ),
            (
                s("2021-10-31 02:59:59"),
                s("+02:00"),
                s("Europe/Amsterdam"),
                Some("2021-10-31 02:59:59"),
            ),
            (
                s("2021-10-31 03:00:00"),
                s("+02:00"),
                s("Europe/Amsterdam"),
                Some("2021-10-31 02:00:00"),
            ),
            (
                s("2021-10-31 02:30:00"),
                s("+01:00"),
                s("Europe/Amsterdam"),
                Some("2021-10-31 02:30:00"),
            ),
            (
                s("2021-10-31 03:00:00"),
                s("+01:00"),
                s("Europe/Amsterdam"),
                Some("2021-10-31 03:00:00"),
            ),
            (
                s("2021-10-31 02:00:00"),
                s("Europe/Amsterdam"),
                s("+02:00"),
                Some("2021-10-31 03:00:00"),
            ),
            (
                s("2021-10-31 02:59:59"),
                s("Europe/Amsterdam"),
                s("+02:00"),
                Some("2021-10-31 03:59:59"),
            ),
            (
                s("2021-10-31 02:00:00"),
                s("Europe/Amsterdam"),
                s("+01:00"),
                Some("2021-10-31 02:00:00"),
            ),
            (
                s("2021-10-31 03:00:00"),
                s("Europe/Amsterdam"),
                s("+01:00"),
                Some("2021-10-31 03:00:00"),
            ),
            (
                s("2021-03-28 02:30:00"),
                s("Europe/Amsterdam"),
                s("UTC"),
                Some("2021-03-28 01:00:00"),
            ),
            (
                s("2007-03-11 2:00:00"),
                s("America/New_York"),
                s("America/Chicago"),
                Some("2007-03-11 01:00:00"),
            ),
            (
                s("2007-03-11 3:00:00"),
                s("America/New_York"),
                s("America/Chicago"),
                Some("2007-03-11 01:00:00"),
            ),
            (s("2004-10-00 12:00:00"), s("GMT"), s("MET"), None),
            (s("2004-00-01 12:00:00"), s("GMT"), s("MET"), None),
        ];
        for (date, from, to, expected) in rows {
            let actual = convert_tz(&[date, from, to]);
            assert_eq!(
                actual,
                expected.map_or(Datum::Null, s),
                "expected {expected:?}"
            );
        }

        let wall =
            NaiveDateTime::parse_from_str("2021-10-22 10:00:00", "%Y-%m-%d %H:%M:%S").unwrap();
        let tallinn: Location = "Europe/Tallinn".parse().unwrap();
        let tallinn_instant = tallinn.from_local_datetime(&wall).single().unwrap();
        let to_system = tallinn_instant
            .with_timezone(&Local)
            .format("%Y-%m-%d %H:%M:%S")
            .to_string();
        assert_eq!(
            call("2021-10-22 10:00:00", "Europe/Tallinn", "SYSTEM"),
            s(&to_system)
        );

        let local_instant = tidb_go_zoneinfo::date(&Local, wall);
        let from_system = local_instant
            .with_timezone(&tallinn)
            .format("%Y-%m-%d %H:%M:%S")
            .to_string();
        assert_eq!(
            call("2021-10-22 10:00:00", "SYSTEM", "Europe/Tallinn"),
            s(&from_system)
        );
    }

    /// Every vector here is goeval output from TiDB's production engine.
    #[test]
    fn goeval_pinned_vectors() {
        let cases: &[(&str, &str, &str, &str)] = &[
            (
                "2004-01-01 12:00:00",
                "+00:00",
                "+10:00",
                "2004-01-01 22:00:00",
            ),
            (
                "2004-01-01 12:00:00",
                "-01:00",
                "-10:32",
                "2004-01-01 02:28:00",
            ),
            (
                "2004-01-01 12:00:00.25",
                "+00:00",
                "+10:00",
                "2004-01-01 22:00:00.25",
            ),
            (
                "2004-01-01 12:00:00.123456",
                "+00:00",
                "+00:30",
                "2004-01-01 12:30:00.123456",
            ),
            // Spring-forward gap resolves to the transition instant.
            (
                "2007-03-11 02:30:00",
                "US/Eastern",
                "UTC",
                "2007-03-11 07:00:00",
            ),
            // A repeated wall clock: `time.Date` answers the EARLIER of the
            // two instants here...
            (
                "2007-11-04 01:30:00",
                "US/Eastern",
                "UTC",
                "2007-11-04 05:30:00",
            ),
            (
                "2021-11-07 01:30:00",
                "America/Los_Angeles",
                "UTC",
                "2021-11-07 08:30:00",
            ),
            // ...and the LATER one here, which is why "take the earliest"
            // is not the rule. Zones east of UTC read the wall clock as UTC
            // into the post-transition period and land on the second pass.
            (
                "2025-10-26 02:30:00",
                "Europe/Paris",
                "UTC",
                "2025-10-26 01:30:00",
            ),
            (
                "2025-10-26 02:30:00.5",
                "Europe/Paris",
                "UTC",
                "2025-10-26 01:30:00.5",
            ),
            (
                "2021-10-31 01:30:00",
                "Europe/London",
                "UTC",
                "2021-10-31 01:30:00",
            ),
            (
                "2021-04-04 02:30:00",
                "Australia/Sydney",
                "UTC",
                "2021-04-03 16:30:00",
            ),
            // Controls: unrepeated wall clocks either side of that same
            // Paris fall-back, and one nowhere near a transition.
            (
                "2025-10-26 01:30:00",
                "Europe/Paris",
                "UTC",
                "2025-10-25 23:30:00",
            ),
            (
                "2025-10-26 03:00:00",
                "Europe/Paris",
                "UTC",
                "2025-10-26 02:00:00",
            ),
            (
                "2025-06-15 02:30:00",
                "Europe/Paris",
                "UTC",
                "2025-06-15 00:30:00",
            ),
            // Spring-forward gaps in both hemispheres.
            (
                "2025-03-30 02:30:00",
                "Europe/Paris",
                "UTC",
                "2025-03-30 01:00:00",
            ),
            (
                "2025-03-30 02:30:00.987654",
                "Europe/Paris",
                "UTC",
                "2025-03-30 01:00:00.000000",
            ),
            (
                "2021-10-03 02:30:00",
                "Australia/Sydney",
                "UTC",
                "2021-10-02 16:00:00",
            ),
            (
                "2004-07-01 12:00:00",
                "Europe/Berlin",
                "Asia/Shanghai",
                "2004-07-01 18:00:00",
            ),
            (
                "2004-01-01 12:00:00",
                "+14:00",
                "+00:00",
                "2003-12-31 22:00:00",
            ),
            ("2004-01-01", "+00:00", "+10:00", "2004-01-01 10:00:00"),
            ("2004-01-01 12:00:00", "MET", "UTC", "2004-01-01 11:00:00"),
            (
                "2004-01-01 12:00:00",
                "+0:9",
                "+00:00",
                "2004-01-01 11:51:00",
            ),
        ];
        for (dt, from, to, want) in cases {
            assert_eq!(
                call(dt, from, to),
                s(want),
                "CONVERT_TZ({dt}, {from}, {to})"
            );
        }
    }

    #[test]
    fn goeval_pinned_nulls() {
        for (dt, from, to) in [
            ("2004-01-01 12:00:00", "+14:01", "+00:00"),
            ("2004-01-01 12:00:00", "+13:60", "+00:00"),
            ("2004-01-01 12:00:00", "", "UTC"),
            ("2004-01-01 12:00:00", "bogus/zone", "UTC"),
            ("0000-00-00", "+00:00", "+10:00"),
            ("not-a-date", "+00:00", "+10:00"),
        ] {
            assert_eq!(
                call(dt, from, to),
                Datum::Null,
                "CONVERT_TZ({dt}, {from}, {to})"
            );
        }
        assert_eq!(
            convert_tz(&[Datum::Null, s("+00:00"), s("+10:00")]),
            Datum::Null
        );
    }
}
