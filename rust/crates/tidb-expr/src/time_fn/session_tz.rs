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

//! The session-timezone time builtins: `FROM_UNIXTIME`, `UNIX_TIMESTAMP`,
//! and `TIDB_PARSE_TSO`, transcreated from `evalFromUnixTime`,
//! `builtinUnixTimestamp*Sig`/`goTimeToMysqlUnixTimestamp`, and
//! `builtinTidbParseTsoSig` in `pkg/expression/builtin_time.go`.
//!
//! These render or interpret wall-clock time in the session `time_zone`
//! ([`Columns::time_zone`]); the trait's default is the goeval oracle's
//! pinned `UTC+11`, keeping the golden corpus deterministic.
//!
//! Contracts pinned against goeval, not assumed:
//! - `FROM_UNIXTIME`'s fsp comes from the argument's type: integers 0,
//!   decimals their (capped) scale, strings/floats 6; the value is ROUNDED
//!   half-up at fsp (`.1234567` → `.123457`), the range is
//!   `[0, 32536771199]`, and out-of-range is NULL.
//! - `UNIX_TIMESTAMP`'s fsp comes from the argument's fractional digits;
//!   the value is TRUNCATED after Go's six-digit input rounding; datetimes
//!   outside `['1970-01-01 00:00:01', '3001-01-18 23:59:59.999999']` UTC are
//!   0, and so is a date Go's time cannot hold (`2017-00-02`); fsp 0 yields
//!   an integer, otherwise a decimal.
//! - `TIDB_PARSE_TSO` renders `tso >> 18` milliseconds since epoch at full
//!   (6-digit) precision; a non-positive tso is NULL.
//! - The zero-argument `UNIX_TIMESTAMP()` needs the statement clock and
//!   declines when [`Columns::now`] is absent.

use chrono::{Datelike, NaiveDateTime, Offset as _, TimeZone as _, Timelike, Utc};

use tidb_datatype::SessionTimeZone;
use crate::{Columns, Datum, Decimal, EvalError};
use tidb_datatype::{CoreTime, Time, TimeType};

/// MySQL 8.0.28's maximum unix timestamp: '3001-01-18 23:59:59' UTC.
pub(crate) const MAX_UNIX_SECS: i64 = 32_536_771_199;
const MAX_UNIX_MICROS: i64 = 32_536_771_199_999_999;

/// Renders the instant `secs`+`micros` (unix epoch) as a local wall clock in
/// the session zone.
fn instant_to_local(secs: i64, micros: u32, zone: &SessionTimeZone) -> Option<NaiveDateTime> {
    let utc = chrono::DateTime::<Utc>::from_timestamp(secs, micros * 1000)?.naive_utc();
    Some(utc + zone.offset_from_utc_datetime(&utc).fix())
}

/// Builds the packed result of Go `evalFromUnixTime` after decimal conversion.
pub(crate) fn time_from_epoch(
    secs: i64,
    nanos: i64,
    fsp: i64,
    zone: &SessionTimeZone,
) -> Option<Time> {
    if !(0..=MAX_UNIX_SECS).contains(&secs) {
        return None;
    }
    let instant = chrono::DateTime::<Utc>::from_timestamp(secs, u32::try_from(nanos).ok()?)?;
    let instant = tidb_datatype::round_frac(instant, fsp).ok()?;
    let local = instant_to_local(instant.timestamp(), instant.timestamp_subsec_micros(), zone)?;
    Time::new(
        tidb_datatype::from_go_time(local.and_utc()),
        TimeType::DateTime,
        fsp,
    )
    .ok()
}

/// Go `builtinUnixTimestampCurrentSig.evalInt`: the statement clock.
pub(crate) fn unix_timestamp_current(_: &[Datum], cols: &dyn Columns) -> Result<Datum, EvalError> {
    // The statement clock; absent outside a session.
    let Some((utc_secs, nanos, _)) = cols.now() else {
        return Err(EvalError::Unsupported("session clock"));
    };
    let micros = i64::from(nanos / 1000) + utc_secs * 1_000_000;
    Ok(unix_result(micros, 0))
}

/// The epoch microseconds of a datetime, as Go `goTimeToMysqlUnixTimestamp`
/// reads them; 0 is a value outside the range or one no Go time can hold.
/// `adjust_gap` is `AdjustedGoTime` (the integer signature) against `GoTime`.
pub(crate) fn unix_micros(core: CoreTime, zone: &SessionTimeZone, adjust_gap: bool) -> i64 {
    if let SessionTimeZone::Fixed { offset_secs, .. } = zone {
        return fixed_unix_micros(core, *offset_secs);
    }
    let instant = if adjust_gap { core.adjusted_datetime(zone) } else { core.to_datetime(zone) };
    in_unix_range(instant.map_or(0, |instant| instant.timestamp_micros()))
}

fn in_unix_range(micros: i64) -> i64 {
    if (1_000_000..=MAX_UNIX_MICROS).contains(&micros) {
        micros
    } else {
        0
    }
}

/// Go's strict packed datetime conversion in a zone with a fixed offset.
fn fixed_unix_micros(core: tidb_datatype::CoreTime, offset_secs: i32) -> i64 {
    let year = core.year();
    let month = core.month();
    let day = core.day();
    let hour = core.hour();
    let minute = core.minute();
    let second = core.second();
    let micros = core.microsecond();
    if !(1..=12).contains(&month)
        || day == 0
        || day > tidb_datatype::get_last_day(year, month)
        || hour > 23
        || minute > 59
        || second > 59
        || micros > 999_999
    {
        return 0;
    }
    const UNIX_DAY_NUMBER: i64 = tidb_datatype::calc_daynr(1970, 1, 1);
    let days = tidb_datatype::calc_daynr(i64::from(year), i64::from(month), i64::from(day))
        - UNIX_DAY_NUMBER;
    let seconds = days * 86_400 + i64::from(hour) * 3600 + i64::from(minute) * 60
        + i64::from(second)
        - i64::from(offset_secs);
    in_unix_range(seconds * 1_000_000 + i64::from(micros))
}

/// Builds `UNIX_TIMESTAMP`'s result from epoch microseconds, truncating at fsp.
/// A value without a timestamp is Go's `new(MyDecimal)`: `0`, with no scale.
pub(crate) fn unix_result(micros: i64, fsp: usize) -> Datum {
    let micros = in_unix_range(micros);
    if fsp == 0 {
        return Datum::Int(micros / 1_000_000);
    }
    if micros == 0 {
        return Datum::Decimal(Decimal::from_literal("0"));
    }
    let secs = micros / 1_000_000;
    // A scale past the sixth digit, which a DECIMAL widened for a DOUBLE
    // context asks for, only pads zeros.
    let digits = fsp.min(6);
    let frac = (micros % 1_000_000) / 10_i64.pow(6 - digits as u32);
    Datum::Decimal(Decimal::from_literal(&format!("{secs}.{frac:0digits$}{:0<1$}", "", fsp - digits)))
}

/// `TIDB_PARSE_TSO(tso)`: the physical half as a full-precision native
/// DATETIME in the session zone.
pub(crate) fn tidb_parse_tso(vals: &[Datum], cols: &dyn Columns) -> Result<Datum, EvalError> {
    if vals.len() != 1 {
        return Err(EvalError::Unsupported("bad function arity"));
    }
    let Some(tso) = crate::arg_eval_type::eval_int(&vals[0])? else {
        return Ok(Datum::Null);
    };
    if tso <= 0 {
        return Ok(Datum::Null);
    }
    Ok(get_time_from_ts(tso as u64, cols)?.map_or(Datum::Null, Datum::Time))
}

/// Go `oracle.GetTimeFromTS(ts).In(timeZone)` as a full-precision DATETIME
/// (`types.FromGoTime`): the TSO's physical milliseconds as the session
/// zone's wall clock. `None` is an instant chrono cannot place.
pub(crate) fn get_time_from_ts(ts: u64, cols: &dyn Columns) -> Result<Option<Time>, EvalError> {
    let physical_ms = tikv_client::oracle::extract_physical(ts);
    let secs = physical_ms.div_euclid(1000);
    let micros = (physical_ms.rem_euclid(1000) * 1000) as u32;
    let Some(local) = instant_to_local(secs, micros, &cols.time_zone()) else {
        return Ok(None);
    };
    Time::from_date_checked(
        local.year(),
        local.month() as i32,
        local.day() as i32,
        local.hour() as i32,
        local.minute() as i32,
        local.second() as i32,
        local.and_utc().timestamp_subsec_micros() as i32,
        TimeType::DateTime,
        6,
    )
    .map(Some)
    .map_err(|_| EvalError::Unsupported("TSO datetime exceeds the native temporal domain"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::NoColumns;

    fn call(f: fn(&[Datum], &dyn Columns) -> Result<Datum, EvalError>, vals: &[Datum]) -> Datum {
        f(vals, &NoColumns).unwrap()
    }

    fn s(v: &str) -> Datum {
        Datum::new_string_datum(v.to_string())
    }

    fn dec(v: &str) -> Datum {
        Datum::Decimal(Decimal::from_literal(v))
    }

    /// Every vector is goeval output under its pinned UTC+11 session zone.
    #[test]
    fn from_unixtime_goeval_vectors() {
        let from_unixtime = |args: &[Datum]| {
            crate::tests::from_unixtime(args, &tidb_exprctx::context::NoColumns).unwrap()
        };
        let cases: &[(Datum, &str)] = &[
            (Datum::Int(0), "1970-01-01 11:00:00"),
            (Datum::Int(1), "1970-01-01 11:00:01"),
            (Datum::Int(1_447_430_881), "2015-11-14 03:08:01"),
            (dec("1447430881.123456"), "2015-11-14 03:08:01.123456"),
            (dec("1447430881.999999"), "2015-11-14 03:08:01.999999"),
            // Literal scale 7 rounds half-up into fsp 6.
            (dec("1447430881.1234567"), "2015-11-14 03:08:01.123457"),
            // `datumsToConstants` leaves a decimal constant's scale
            // unspecified, so the class types the result at MaxFsp.
            (dec("1447430881.12"), "2015-11-14 03:08:01.120000"),
            (Datum::Int(MAX_UNIX_SECS), "3001-01-19 10:59:59"),
            // A string argument carries MaxFsp.
            (s("1447430881.5"), "2015-11-14 03:08:01.500000"),
            (s("-0.0"), "1970-01-01 11:00:00.000000"),
        ];
        for (arg, want) in cases {
            assert_eq!(
                from_unixtime(std::slice::from_ref(arg)).sql_string().unwrap(),
                *want,
                "FROM_UNIXTIME({arg:?})"
            );
        }
        assert_eq!(from_unixtime(&[Datum::Int(-1)]), Datum::Null);
        assert_eq!(from_unixtime(&[dec("-0.5")]), Datum::Null);
        assert_eq!(from_unixtime(&[dec("-0.0000000001")]), Datum::Null);
        assert_eq!(
            from_unixtime(&[Datum::Int(MAX_UNIX_SECS + 1)]),
            Datum::Null
        );
        assert_eq!(from_unixtime(&[Datum::Null]), Datum::Null);

        // A decimal literal carries its own scale.
        assert_eq!(
            crate::tests::v("from_unixtime(1447430881.12)").sql_string().unwrap(),
            "2015-11-14 03:08:01.12"
        );

        // Two-argument form composes with DATE_FORMAT.
        assert_eq!(
            from_unixtime(&[Datum::Int(1_447_430_881), s("%H")]),
            s("03")
        );
    }

    #[test]
    fn unix_timestamp_goeval_vectors() {
        let cases: &[(&str, Datum)] = &[
            ("2015-11-13 10:20:19", Datum::Int(1_447_370_419)),
            ("2015-11-13 10:20:19.012", dec("1447370419.012")),
            ("1970-01-01 00:00:00", Datum::Int(0)),
            ("1969-12-31 23:59:59", Datum::Int(0)),
            ("3001-01-18 23:59:59", Datum::Int(32_536_731_599)),
            ("2038-01-19 03:14:07", Datum::Int(2_147_444_047)),
        ];
        for (arg, want) in cases {
            assert_eq!(
                crate::tests::builtin("unix_timestamp", &[s(arg)]).unwrap(),
                *want,
                "UNIX_TIMESTAMP({arg})"
            );
        }
        assert_eq!(
            crate::tests::builtin("unix_timestamp", &[s("0000-00-00 00:00:00")]).unwrap(),
            Datum::Null
        );
        assert_eq!(crate::tests::builtin("unix_timestamp", &[s("not-a-date")]).unwrap(), Datum::Null);
        assert_eq!(crate::tests::builtin("unix_timestamp", &[Datum::Null]).unwrap(), Datum::Null);
        // The zero-argument form needs the statement clock.
        assert!(crate::tests::builtin("unix_timestamp", &[]).is_err());
    }

    /// A session in a NAMED zone. `NoColumns` reports a fixed offset, where a
    /// daylight-saving transition cannot occur at all, so the transition
    /// behaviour is unreachable without one of these.
    struct ParisSession;

    impl Columns for ParisSession {
        fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
            None
        }

        fn time_zone(&self) -> SessionTimeZone {
            SessionTimeZone::Named(tidb_go_zoneinfo::Location::load("Europe/Paris").unwrap())
        }
    }

    /// Captured from a real TiDB session (`gorun`, `set @@time_zone =
    /// 'Europe/Paris'`). Paris skips 02:00 -> 03:00 on 2025-03-30, so every
    /// wall clock in the gap names no instant at all; TiDB answers the
    /// transition rather than failing, which is `types.CoreTime.AdjustedGoTime`.
    ///
    /// The autumn case is the CONTROL: 02:30 occurs TWICE that day, which is
    /// the ambiguous arm and not the gap arm, and it must keep answering the
    /// earlier of the two instants however the gap arm changes.
    #[test]
    fn unix_timestamp_in_a_daylight_saving_gap_answers_the_transition() {
        for (arg, want) in [
            ("2025-03-30 01:59:59", 1_743_296_399),
            ("2025-03-30 02:00:00", 1_743_296_400),
            ("2025-03-30 02:30:00", 1_743_296_400),
            ("2025-03-30 02:59:59", 1_743_296_400),
            ("2025-03-30 03:00:00", 1_743_296_400),
            ("2025-10-26 02:30:00", 1_761_442_200),
        ] {
            assert_eq!(
                crate::tests::builtin_in("unix_timestamp", &[s(arg)], &ParisSession).unwrap(),
                Datum::Int(want),
                "UNIX_TIMESTAMP({arg}) in Europe/Paris"
            );
        }
    }

    #[test]
    fn tidb_parse_tso_goeval_vectors() {
        assert_eq!(
            call(tidb_parse_tso, &[Datum::Int(424_930_234_047_906_595)])
                .sql_string()
                .unwrap(),
            "2021-05-14 19:16:41.903000"
        );
        assert_eq!(call(tidb_parse_tso, &[Datum::Int(0)]), Datum::Null);
        assert_eq!(call(tidb_parse_tso, &[Datum::Null]), Datum::Null);
    }
}
