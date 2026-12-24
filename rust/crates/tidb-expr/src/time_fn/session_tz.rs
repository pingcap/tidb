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
//!   0. An all-zero date or syntactically invalid value is NULL, while a
//!   partially zero date (for example `2017-00-02`) returns numeric 0; fsp 0
//!   yields an integer, otherwise a decimal.
//! - `TIDB_PARSE_TSO` renders `tso >> 18` milliseconds since epoch at full
//!   (6-digit) precision; a non-positive tso is NULL.
//! - The zero-argument `UNIX_TIMESTAMP()` needs the statement clock and
//!   declines when [`Columns::now`] is absent.

use chrono::{Datelike, NaiveDate, NaiveDateTime, Timelike, Utc};

use super::calendar::date_format;
use crate::coerce::coerce_str;
use tidb_datatype::SessionTimeZone;
use crate::scalar_function::ScalarFunction;
use crate::{Columns, Datum, Decimal, EvalError};
use tidb_datatype::{CoreTime, Time, TimeType};

/// MySQL 8.0.28's maximum unix timestamp: '3001-01-18 23:59:59' UTC.
pub(crate) const MAX_UNIX_SECS: i64 = 32_536_771_199;
const MAX_UNIX_MICROS: i64 = 32_536_771_199_999_999;

/// Renders the instant `secs`+`micros` (unix epoch) as a local wall clock in
/// the session zone.
fn instant_to_local(secs: i64, micros: u32, tz: &SessionTimeZone) -> Option<NaiveDateTime> {
    let utc = chrono::DateTime::<Utc>::from_timestamp(secs, micros * 1000)?;
    Some(match tz {
        SessionTimeZone::Local => utc.with_timezone(&chrono::Local).naive_local(),
        SessionTimeZone::Fixed { offset_secs, .. } => {
            (utc + chrono::Duration::seconds(i64::from(*offset_secs))).naive_utc()
        }
        SessionTimeZone::Named(tz) => named_to_local(tz, utc),
    })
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
    let factor = 10_i64.pow((9 - fsp) as u32);
    let nanos = (nanos + factor / 2) / factor * factor;
    let local = instant_to_local(
        secs + nanos / 1_000_000_000,
        (nanos % 1_000_000_000 / 1000) as u32,
        zone,
    )?;
    Time::new(
        tidb_datatype::core_time_from_datetime(local.and_utc()),
        TimeType::DateTime,
        fsp,
    )
    .ok()
}

fn format_local(local: NaiveDateTime, fsp: usize) -> String {
    let mut out = format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
        local.year(),
        local.month(),
        local.day(),
        local.hour(),
        local.minute(),
        local.second()
    );
    if fsp > 0 {
        let micros = local.and_utc().timestamp_subsec_micros();
        let shown = micros / 10_u32.pow(6 - fsp as u32);
        out.push('.');
        out.push_str(&format!("{shown:0fsp$}"));
    }
    out
}

/// The unix-seconds argument as `(total_nanoseconds, fsp)`; `None` is NULL.
/// Go derives fsp from the argument TYPE: int 0, decimal its capped scale,
/// real/string `MaxFsp`; real values first pass through
/// `MyDecimal.FromFloat64`'s shortest `%g` spelling. The nanoseconds keep the
/// full written fraction so rounding at fsp happens on the complete value, as
/// in `evalFromUnixTime`.
fn unix_arg_nanos(value: &Datum, cols: &dyn Columns) -> Result<Option<(i128, usize)>, EvalError> {
    let (text, fsp) = match value {
        Datum::Null => return Ok(None),
        Datum::Int(v) => (v.to_string(), 0),
        Datum::UInt(v) => (v.to_string(), 0),
        Datum::Decimal(d) => {
            let text = d.to_string();
            let scale = text.split_once('.').map_or(0, |(_, f)| f.len()).min(6);
            (text, scale)
        }
        Datum::Real(v) | Datum::Float32(v) => {
            let Some(decimal) = Decimal::from_f64(*v) else {
                return Ok(None);
            };
            (decimal.to_string(), 6)
        }
        other => {
            let Some(text) = coerce_str(other)? else {
                return Ok(None);
            };
            // go's `builtinFromUnixTimeSig` takes an ETDecimal argument, so a
            // textual source was already cast: a wholly non-numeric string
            // (`'a'`) casts to 0 and answers the epoch, while a numeric
            // spelling keeps its own scale.
            let trimmed = text.trim();
            let (int_part, _) = trimmed.split_once('.').unwrap_or((trimmed, ""));
            if int_part.parse::<i64>().is_err() {
                // go's ETDecimal argument cast runs `StrToDecimal` through
                // `HandleTruncate`: a wholly non-numeric string warns
                // "Truncated incorrect DECIMAL value: 'a'" on its way to the
                // epoch answer (captured on the oracle).
                crate::expression_errors::handle_truncate(cols, &format!(
                    "Truncated incorrect DECIMAL value: '{}'",
                    tidb_datatype::warning_subject_byte_cap(trimmed)
                ))?;
                return Ok(Some((0_i128, 0)));
            }
            (text, 6)
        }
    };

    let text = text.trim();
    let (int_part, frac_part) = text.split_once('.').unwrap_or((text, ""));
    let Ok(int_part): Result<i64, _> = int_part.parse() else {
        return Ok(None);
    };
    // Test the whole magnitude before discarding fractional precision. A
    // negative zero still denotes the epoch, as after Go's decimal conversion.
    if text.starts_with('-') && text.bytes().any(|byte| matches!(byte, b'1'..=b'9')) {
        return Ok(None);
    }
    let frac_digits: String = frac_part.chars().take(9).collect();
    if !frac_digits.bytes().all(|b| b.is_ascii_digit()) {
        return Ok(None);
    }
    let frac_nanos: i128 = if frac_digits.is_empty() {
        0
    } else {
        format!("{frac_digits:0<9}").parse().unwrap()
    };
    Ok(Some((
        i128::from(int_part) * 1_000_000_000 + frac_nanos,
        fsp,
    )))
}

/// Go evalFromUnixTime rounds once at the builtin's result precision. The
/// untyped entry retains its inferred precision for value-only callers.
pub(crate) fn from_unixtime_with_precision(
    vals: &[Datum],
    cols: &dyn Columns,
    precision: Option<i64>,
) -> Result<Datum, EvalError> {
    if !(1..=2).contains(&vals.len()) {
        return Err(EvalError::Unsupported("bad function arity"));
    }
    let Some((total_nanos, fsp)) = unix_arg_nanos(&vals[0], cols)? else {
        return Ok(Datum::Null);
    };
    let fsp = precision.map_or(
        fsp,
        |value| if value < 0 { 6 } else { value.min(6) as usize },
    );
    let integral = total_nanos / 1_000_000_000;
    if integral > i128::from(MAX_UNIX_SECS) {
        return Ok(Datum::Null);
    }

    // Round half-up at fsp over the complete value (convertTimeToMysqlTime
    // with ModeHalfUp), carrying into the seconds when the fraction rolls.
    let factor = 10_i128.pow(9 - fsp as u32);
    let rounded = (total_nanos + factor / 2) / factor * factor;
    let secs = (rounded / 1_000_000_000) as i64;
    let micros = ((rounded % 1_000_000_000) / 1000) as u32;

    let Some(local) = instant_to_local(secs, micros, &cols.time_zone()) else {
        return Ok(Datum::Null);
    };
    let formatted = format_local(local, fsp);
    if vals.len() == 2 {
        return date_format(&Datum::new_string_datum(formatted), &vals[1]);
    }
    Ok(Datum::new_string_datum(formatted))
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

/// Go `builtinUnixTimestampIntSig.evalInt` / `builtinUnixTimestampDecSig
/// .evalDecimal`: `goTimeToMysqlUnixTimestamp(t, b.tp.GetDecimal())`, whose
/// scale is the one `unixTimestampFunctionClass.getFunction` gave the
/// signature -- never the argument value's own.
pub(crate) fn unix_timestamp(
    function: &ScalarFunction,
    vals: &[Datum],
    cols: &dyn Columns,
) -> Result<Datum, EvalError> {
    let fsp = function
        .ret_type
        .as_deref()
        .expect("getFunction types the signature")
        .decimal() as usize;
    // A temporal argument reaches Go's `GoTime` uncast, and a zero date
    // fails it: the answer is 0.
    if let Datum::Time(time) = &vals[0] {
        if time.is_zero() {
            return Ok(unix_result(0, fsp));
        }
    }
    let Some(text) = coerce_str(&vals[0])? else {
        return Ok(Datum::Null);
    };
    // Go's `UNIX_TIMESTAMP` receives a DATETIME after its argument-cast
    // layer. Numeric and DECIMAL source values therefore use the packed
    // float-string parser, while textual/temporal values use the ordinary
    // string parser. The AST value tier has no static FieldType, so preserve
    // the distinction from the runtime Datum kind here.
    let is_float = matches!(
        vals[0],
        Datum::Int(_) | Datum::UInt(_) | Datum::Decimal(_) | Datum::Real(_) | Datum::Float32(_)
    );
    let parsed = tidb_datatype::parse_time(
        &text,
        tidb_datatype::TimeType::DateTime,
        i64::from(tidb_datatype::get_fsp(&text)),
        is_float,
        true,
        false,
        &cols.time_zone(),
    );
    let Ok(parsed) = parsed else {
        // go's argument-cast layer warns `Incorrect datetime value: '<text>'`
        // before answering NULL (oracle-captured on g-fsp).
        let shown = super::calendar::go_parse_time_error_value(&text, cols);
        cols.append_go_warning(
            &tidb_datatype::types_errors::ERR_WRONG_VALUE,
            &format!("Incorrect datetime value: '{shown}'"),
        );
        return Ok(Datum::Null);
    };
    let core = parsed.time.core_time();
    // Go's IgnoreZeroInDate mode lets month/day-zero values through parsing,
    // but `GoTime` cannot represent them and the unix conversion returns the
    // out-of-range zero sentinel rather than attempting calendar arithmetic.
    // An all-zero date is the separate invalid-date case: under
    // `NO_ZERO_DATE` Go's cast to DATETIME refuses it (a warning and NULL),
    // which is distinct from a partially zero date such as `2017-00-02`
    // returning the numeric zero sentinel. Without the mode the zero date
    // casts and fails `GoTime` like any other.
    if core.year() == 0 && core.month() == 0 && core.day() == 0 {
        if !cols.date_modes().no_zero_date {
            return Ok(unix_result(0, fsp));
        }
        cols.append_go_warning(
            &tidb_datatype::types_errors::ERR_WRONG_VALUE,
            &format!("Incorrect datetime value: '{}'", parsed.time),
        );
        return Ok(Datum::Null);
    }
    if core.month() == 0 || core.day() == 0 {
        return Ok(unix_result(0, fsp));
    }
    let Some(date) =
        NaiveDate::from_ymd_opt(core.year(), u32::from(core.month()), u32::from(core.day()))
    else {
        return Ok(unix_result(0, fsp));
    };
    let Some(naive) = date.and_hms_micro_opt(
        u32::from(core.hour()),
        u32::from(core.minute()),
        u32::from(core.second()),
        core.microsecond(),
    ) else {
        return Ok(unix_result(0, fsp));
    };

    let instant = match &cols.time_zone() {
        SessionTimeZone::Local => local_to_instant(&chrono::Local, &naive),
        SessionTimeZone::Fixed { offset_secs, .. } => {
            Some(naive.and_utc() - chrono::Duration::seconds(i64::from(*offset_secs)))
        }
        SessionTimeZone::Named(tz) => named_wall_clock(tz, naive, fsp == 0),
    };
    let Some(instant) = instant else {
        return Ok(unix_result(0, fsp));
    };
    Ok(unix_result(instant.timestamp_micros(), fsp))
}

/// Go `time.Date` for a NAMED zone: the instant a wall clock names.
///
/// chrono answers this as a three-way `LocalResult`, and mapping those three
/// onto Go's answer case by case gets the AMBIGUOUS case wrong. On the autumn
/// transition 02:30 occurs twice, and Go takes the SECOND occurrence --
/// captured from a real session, `UNIX_TIMESTAMP('2025-10-26 02:30:00')` in
/// `Europe/Paris` is 1761442200, an hour after chrono's `earliest`.
///
/// Go never chooses between occurrences at all, which is why a case analysis
/// mis-models it: `time.Date` reads the offset in force at the wall clock
/// READ AS UTC and subtracts it, re-reading the offset once if the result
/// crossed a transition. The second occurrence is simply what that arithmetic
/// produces. Doing the same here leaves one rule and no cases -- try that
/// offset, then the offset at the instant it names, and take the first that
/// renders back to the wall clock we started from.
///
/// A wall clock that renders back from NEITHER exists in no offset at all: it
/// is inside a spring-forward gap, which is [`dst_gap_bound`]'s subject.
pub(super) fn local_to_instant<TZ: chrono::TimeZone>(
    tz: &TZ,
    naive: &NaiveDateTime,
) -> Option<chrono::DateTime<Utc>> {
    let first = *naive - chrono::Duration::seconds(i64::from(offset_at(tz, naive)));
    let second = *naive - chrono::Duration::seconds(i64::from(offset_at(tz, &first)));
    for candidate in [first, second] {
        if candidate.and_utc().with_timezone(tz).naive_local() == *naive {
            return Some(candidate.and_utc());
        }
    }
    dst_gap_bound(tz, naive)
}

fn go_wall_clock_guess(tz: &chrono_tz::Tz, naive: NaiveDateTime) -> chrono::DateTime<Utc> {
    let first = naive - chrono::Duration::seconds(i64::from(offset_at(tz, &naive)));
    (naive - chrono::Duration::seconds(i64::from(offset_at(tz, &first)))).and_utc()
}

/// Resolves a local clock with Go Date's overlap choice. AdjustedGoTime is
/// the variant that snaps a nonexistent clock to a nearby transition.
pub(super) fn named_wall_clock(
    tz: &chrono_tz::Tz,
    naive: NaiveDateTime,
    adjust_gap: bool,
) -> Option<chrono::DateTime<Utc>> {
    use chrono::{LocalResult, TimeZone as _};
    if let Some(rules) = extended_zone(tz, naive.year()) {
        return extended_wall_clock(&rules, naive, adjust_gap);
    }
    match tz.from_local_datetime(&naive) {
        LocalResult::Single(value) => Some(value.with_timezone(&Utc)),
        LocalResult::Ambiguous(_, _) => Some(go_wall_clock_guess(tz, naive)),
        LocalResult::None if adjust_gap => {
            let bound = chrono_tz::GapInfo::new(&naive, tz)?
                .end?
                .with_timezone(&Utc);
            let normalized = go_wall_clock_guess(tz, naive);
            ((bound - normalized).abs() <= chrono::Duration::hours(4)).then_some(bound)
        }
        LocalResult::None => None,
    }
}

/// chrono-tz's generated recurring transitions stop after 2099. TZif's
/// POSIX footer continues those rules and is also used by Go's time package.
fn extended_zone(tz: &chrono_tz::Tz, year: i32) -> Option<jiff::tz::TimeZone> {
    if year < 2100 {
        return None;
    }
    jiff::tz::TimeZone::get(tz.name()).ok()
}

pub(super) fn named_to_local(tz: &chrono_tz::Tz, instant: chrono::DateTime<Utc>) -> NaiveDateTime {
    if let Some(rules) = extended_zone(tz, instant.year()) {
        if let Ok(stamp) =
            jiff::Timestamp::new(instant.timestamp(), instant.timestamp_subsec_nanos() as i32)
        {
            let offset = rules.to_offset(stamp).seconds();
            return (instant + chrono::Duration::seconds(i64::from(offset))).naive_utc();
        }
    }
    instant.with_timezone(tz).naive_local()
}

fn extended_wall_clock(
    tz: &jiff::tz::TimeZone,
    wall: NaiveDateTime,
    adjust_gap: bool,
) -> Option<chrono::DateTime<Utc>> {
    let wall = wall.and_utc();
    let nanos = wall.timestamp_subsec_nanos();
    let stamp = |second| jiff::Timestamp::new(second, nanos as i32).ok();
    let secs = wall.timestamp();
    let offset = |stamp| i64::from(tz.to_offset(stamp).seconds());
    let first = stamp(secs - offset(stamp(secs)?))?;
    let second = stamp(secs - offset(first))?;
    if second.as_second() + offset(second) == secs {
        return chrono::DateTime::from_timestamp(second.as_second(), nanos);
    }
    if !adjust_gap {
        return None;
    }
    // AdjustedGoTime chooses the nearest end of the active zone period and
    // rejects values farther than four hours away. Ties choose its start.
    let before = tz.preceding(second).next().map(|t| t.timestamp());
    let after = tz.following(second).next().map(|t| t.timestamp());
    let bound = before
        .into_iter()
        .chain(after)
        .min_by_key(|bound| (bound.as_nanosecond() - second.as_nanosecond()).abs())?;
    if (bound.as_nanosecond() - second.as_nanosecond()).abs() > 14_400_000_000_000 {
        return None;
    }
    chrono::DateTime::from_timestamp(bound.as_second(), bound.subsec_nanosecond() as u32)
}

/// The UNIX_TIMESTAMP vector signatures differ in their gap policy.
pub(crate) fn named_unix_micros(core: CoreTime, tz: &chrono_tz::Tz, adjust_gap: bool) -> i64 {
    let micros = core
        .to_datetime(&Utc)
        .ok()
        .and_then(|wall| named_wall_clock(tz, wall.naive_utc(), adjust_gap))
        .map_or(0, |instant| instant.timestamp_micros());
    if (1_000_000..=MAX_UNIX_MICROS).contains(&micros) {
        micros
    } else {
        0
    }
}

/// The zone's offset east of UTC at a UTC instant (Go's `Location.lookup`).
fn offset_at<TZ: chrono::TimeZone>(tz: &TZ, instant: &NaiveDateTime) -> i32 {
    use chrono::Offset as _;
    tz.offset_from_utc_datetime(instant).fix().local_minus_utc()
}

/// Go `types.CoreTime.AdjustedGoTime` (`pkg/types/core_time.go`), reached
/// from `adjustTimestampErrForDST` whenever a TIMESTAMP's wall clock falls in
/// a daylight-saving gap.
///
/// Go does not reject such a value. `time.Date` normalizes it into the new
/// offset, `ZoneBounds` then names the transition either side of that
/// instant, and the CLOSER bound becomes the answer -- unless both are more
/// than four hours away, which is Go's own guard against a zone whose
/// transition this heuristic would not really be describing.
///
/// `2025-03-30 02:30:00` in `Europe/Paris` is the recorded case: the clock
/// jumps 02:00 -> 03:00, so the value lands on the transition itself and
/// `UNIX_TIMESTAMP` answers 1743296400 rather than 0.
///
/// The transition is found by bisecting the UTC offset over the day either
/// side of the value, because chrono-tz publishes offsets rather than the
/// transition table itself. Within a gap the PRECEDING bound is always the
/// nearer one -- the following transition is a season away -- so the bisection
/// only has to find that one.
fn dst_gap_bound<TZ: chrono::TimeZone>(
    tz: &TZ,
    naive: &NaiveDateTime,
) -> Option<chrono::DateTime<Utc>> {
    use chrono::Offset as _;
    let offset_at =
        |instant: &NaiveDateTime| tz.offset_from_utc_datetime(instant).fix().local_minus_utc();
    let mut before = *naive - chrono::Duration::hours(24);
    let mut after = *naive + chrono::Duration::hours(24);
    let (offset_before, offset_after) = (offset_at(&before), offset_at(&after));
    if offset_before == offset_after {
        return None;
    }
    while after - before > chrono::Duration::seconds(1) {
        let middle = before + (after - before) / 2;
        if offset_at(&middle) == offset_before {
            before = middle;
        } else {
            after = middle;
        }
    }
    // Go's own normalization of the nonexistent wall clock: the instant it
    // names using the offset still in force before the transition.
    let normalized = *naive - chrono::Duration::seconds(i64::from(offset_before));
    if (after - normalized).abs() > chrono::Duration::hours(4) {
        return None;
    }
    Some(after.and_utc())
}

/// Go's strict packed datetime conversion in a zone with a fixed offset.
pub(crate) fn fixed_unix_micros(core: tidb_datatype::CoreTime, offset_secs: i32) -> i64 {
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
    let micros = seconds * 1_000_000 + i64::from(micros);
    if (1_000_000..=MAX_UNIX_MICROS).contains(&micros) {
        micros
    } else {
        0
    }
}

/// Builds `UNIX_TIMESTAMP`'s result from epoch microseconds, truncating at fsp.
fn unix_result(micros: i64, fsp: usize) -> Datum {
    let micros = if (1_000_000..=MAX_UNIX_MICROS).contains(&micros) {
        micros
    } else {
        0
    };
    if fsp == 0 {
        return Datum::Int(micros / 1_000_000);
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
    let Some(tso) = super::int_arg(&vals[0])? else {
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
            SessionTimeZone::Named(chrono_tz::Europe::Paris)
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
