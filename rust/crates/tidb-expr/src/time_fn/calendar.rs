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

//! Calendar arithmetic shared by the source-owned time family and the
//! remaining generic date syntax in `crate::func`.

use crate::cast::to_i64_signed;
use crate::coerce::coerce_str;
use crate::{Columns, Datum, EvalError};

/// The calendar `(year, month, day)` a *component* date-part function
/// (`YEAR`/`MONTH`/`DAYOFMONTH`/`QUARTER`) reads, which in Go is the whole of
/// the function body: `builtinYearSig`/`MonthSig`/`DayOfMonthSig`/`QuarterSig`
/// return `date.Year()` / `date.Month()` / `date.Day()` off the value
/// `EvalTime` handed them, with NO parsing and NO `InvalidZero` check -- so a
/// zero datetime yields the stored `0` (confirmed against real TiDB's
/// recorded `r/executor/executor.result` `TestZeroDateTimeCompatibility`:
/// `YEAR(v1)`/`MONTH(v1)`/`DAYOFMONTH(v1)`/`QUARTER(v1)` over a zero-datetime
/// column are all `0`).
///
/// Go can be that short because all four classes declare their argument
/// `types.ETDatetime` (`builtin_time.go:1116`, `:1284`, `:1620`, `:5833`),
/// which makes `newBaseBuiltinFuncWithTp` wrap it in `WrapWithCastAsTime`
/// before the signature ever runs. [`crate::arg_eval_type`] is that wrap, so
/// this function is now equally short: a temporal value or `NULL` is ALL that
/// can arrive, and a string is decided by the cast -- one rule, in one place,
/// instead of one per call site.
pub(crate) fn component_date(vals: &[Datum]) -> Result<Option<(i64, u32, u32)>, EvalError> {
    let [value] = vals else {
        return Err(EvalError::Unsupported("bad function arity"));
    };
    match value {
        Datum::Time(time) => {
            let core = time.core_time();
            Ok(Some((
                i64::from(core.year()),
                u32::from(core.month()),
                u32::from(core.day()),
            )))
        }
        Datum::Null => Ok(None),
        // Unreachable through either evaluator: both apply the ETDatetime
        // argument cast first. Refusing loudly keeps a future caller that
        // forgets it from silently re-deriving a date of its own.
        _ => Err(EvalError::Unsupported(
            "a date-part argument reached the signature without its ETDatetime cast",
        )),
    }
}

/// The calendar `(year, month, day)` parsed from a single-argument
/// date-part function's argument, honoring an already-typed `Datum::Time`
/// (including a zero datetime) via [`component_date`]: `NULL` only if it does
/// not coerce/parse as a valid date (see [`parse_date_ymd`]).
pub(crate) fn date_part(
    vals: &[Datum],
    f: impl Fn((i64, u32, u32)) -> i64,
) -> Result<Datum, EvalError> {
    Ok(component_date(vals)?.map_or(Datum::Null, |ymd| Datum::Int(f(ymd))))
}

/// The value Go `types.ParseTime` names when `text` fails to parse.
/// `checkMonthDay` names the parsed fields, `"%d-%d-%d"` (unpadded, a
/// two-digit year adjusted as `adjustYear` does, the clock dropped), for a
/// month past 12 or a day within 1..=31 past its month's length; every other
/// failure -- a malformed clock, a day of 32, a year out of range -- fails
/// earlier and names the input itself (captured from Go TiDB:
/// `'2020-2-30'`, `'2020-13-1'`, but `'2020-01-32'`, `'99999999999-01-01'`,
/// `'2020-01-01 xx:10:10'`).
pub(crate) fn go_parse_time_error_value(text: &str, cols: &dyn Columns) -> String {
    let parsed = tidb_datatype::parse_time(
        text,
        tidb_datatype::TimeType::DateTime,
        i64::from(tidb_datatype::get_fsp(text)),
        false,
        true,
        false,
        &cols.time_zone(),
    );
    if parsed.is_ok() {
        return text.to_owned();
    }
    let mut parts = text.trim().splitn(2, |c: char| c.is_whitespace() || c == 'T');
    let date = parts.next().unwrap_or("");
    if parts.next().is_some_and(|clock| {
        !clock.trim().bytes().all(|b| b.is_ascii_digit() || matches!(b, b':' | b'.'))
    }) {
        return text.to_owned();
    }
    let fields: Vec<&str> = date.split('-').collect();
    let [year, month, day] = fields.as_slice() else {
        return text.to_owned();
    };
    if [year, month, day].iter().any(|field| field.is_empty() || !field.bytes().all(|b| b.is_ascii_digit())) {
        return text.to_owned();
    }
    let (Ok(mut y), Ok(m), Ok(d)) = (year.parse::<i64>(), month.parse::<u32>(), day.parse::<u32>()) else {
        return text.to_owned();
    };
    if year.len() <= 2 {
        y += if y < 70 { 2000 } else { 1900 };
    }
    let past_month_length = (1..=12).contains(&m) && (1..=31).contains(&d) && d > days_in_month(y, m);
    if m > 12 || past_month_length {
        format!("{y}-{m}-{d}")
    } else {
        text.to_owned()
    }
}

/// Parses a date or datetime string's calendar date into `(year, month,
/// day)`, calendar-validated (month 1-12, day valid for that specific
/// month/year, including leap years) — `None` if it doesn't look like one.
/// Mirrors MySQL's lenient separator handling (any run of non-digit
/// characters between the numeric components, confirmed via `goeval` to
/// accept `-`, `/`, and `.`) and leading/trailing whitespace tolerance. A
/// trailing time-of-day component (space-separated) is accepted but
/// ignored here — this function is deliberately scoped to the DATE part
/// only; see [`parse_hms_extended`] for `HOUR`/`MINUTE`/`SECOND`
/// extraction, which needs a GENUINELY different algorithm (real TiDB's
/// behavior on a string with no time component is non-obvious — e.g.
/// `MINUTE('2021-01-01')` is NOT `0` — so it does not simply call this
/// function and default a missing time to midnight).
///
/// A bare, separator-less digit run of EXACTLY 6 or 8 digits (e.g.
/// `20240315` — including from an integer literal argument like
/// `YEAR(20240315)`, `Datum::Int` already coerces to this same decimal
/// string form) is a SEPARATE, positional `YYMMDD`/`YYYYMMDD` reading —
/// confirmed via `goeval`, not assumed, and NOT limited to `HOUR`/
/// `MINUTE`/`SECOND`'s own colon-less path, which this function does not
/// share (that path decodes an ELAPSED-time magnitude via modulo
/// arithmetic; this one slices fixed-width calendar fields). See
/// [`expand_year`] for the 2-digit-year century pivot this shares with
/// the separator-based path below.
pub(crate) fn parse_date_ymd(s: &str) -> Option<(i64, u32, u32)> {
    let input = s.trim();
    let date = input
        .split_once(char::is_whitespace)
        .map_or(input, |(date, _)| date);
    let bare = matches!(date.len(), 6 | 8) && date.bytes().all(|byte| byte.is_ascii_digit());
    let (year, month, day) = if bare {
        let year_digits = date.len() - 4;
        let (year, rest) = date.split_at(year_digits);
        let (month, day) = rest.split_at(2);
        (
            expand_year(year.parse().ok()?, year_digits),
            month.parse().ok()?,
            day.parse().ok()?,
        )
    } else {
        let parts = split_numeric_components(date)?;
        let [(year, year_digits), (month, _), (day, _)] = parts.as_slice() else {
            return None;
        };
        (expand_year(*year, *year_digits), *month, *day)
    };
    if !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
        return None;
    }
    Some((year, month, day))
}

/// The `(hour, minute, second)` extracted from a single-argument time-part
/// function's argument (`HOUR`/`MINUTE`/`SECOND`): `NULL` if it doesn't
/// coerce to a string or doesn't parse (see [`parse_hms_extended`]).
pub(crate) fn time_part(
    vals: &[Datum],
    f: impl Fn((u32, u32, u32)) -> i64,
) -> Result<Datum, EvalError> {
    if vals.len() != 1 {
        return Err(EvalError::Unsupported("bad function arity"));
    }
    let Some(s) = coerce_str(&vals[0])? else {
        return Ok(Datum::Null);
    };
    match parse_hms_extended(&s) {
        Some(hms) => Ok(Datum::Int(f(hms))),
        None => Ok(Datum::Null),
    }
}

/// Parses `HOUR`/`MINUTE`/`SECOND`'s single argument into `(hour, minute,
/// second)`, following real TiDB's own two-path algorithm (confirmed via
/// `goeval`, not assumed) depending on whether the value contains a `:`:
///
/// - WITH a `:`: an optional `[DATE ]` prefix (validated the SAME way
///   [`parse_date_ymd`] validates a DATE, split on the FIRST whitespace —
///   `'junk 10:30:45'`'s `junk` prefix makes the WHOLE value invalid, not
///   just ignored) followed by a REQUIRED `H:M[:S]` time-of-day (`S`
///   defaults to `0` if omitted). `H` may be MULTI-DIGIT and exceed 23 —
///   TiDB's `TIME` domain is an ELAPSED-time range, not a wall-clock
///   hour, confirmed up to its real documented maximum `838:59:59` (a
///   larger `H`, even with `M`/`S` individually valid, clamps the WHOLE
///   value to exactly `838:59:59` — not just the hour component,
///   confirmed via `goeval`: `HOUR('900:30:15')` is `838` but
///   `MINUTE('900:30:15')` is `59`, not `30`). `M`/`S` must each be
///   `0..=59` or the WHOLE value is invalid (`NULL`), regardless of `H`'s
///   own magnitude.
/// - WITHOUT a `:` (including a bare `DATE`-only value — confirmed via
///   `goeval` this is NOT `(0, 0, 0)`, a genuinely surprising real TiDB
///   behavior, not a theoretical corner case this executor invented):
///   the value's OWN leading contiguous run of ASCII digits (after
///   trimming whitespace and an optional leading `-`, sign otherwise
///   irrelevant since `HOUR`/`MINUTE`/`SECOND` always return a
///   non-negative magnitude) is parsed as a plain integer `N` and
///   reinterpreted as a right-aligned `HHMMSS`-style number: `SECOND = N
///   % 100`, `MINUTE = (N / 100) % 100`, `HOUR = N / 10000` — the SAME
///   rule an integer-literal argument like `HOUR(103045)` already uses,
///   applied UNIFORMLY regardless of how many digits `N` has (so
///   `HOUR('2024-01-15')` takes ONLY the leading `'2024'` — stopping at
///   the first non-digit `-` — decoding to `HOUR=0, MINUTE=20,
///   SECOND=24`, NOT the calendar date's own values at all). The SAME
///   `0..=59`-for-`M`/`S`-or-invalid and clamp-to-`838:59:59` rules apply
///   identically to the decoded `N`.
fn parse_hms_extended(s: &str) -> Option<(u32, u32, u32)> {
    let s = s.trim();
    let s = s.strip_prefix('-').unwrap_or(s);
    if s.contains(':') {
        let time_str = match s.split_once(char::is_whitespace) {
            Some((date_str, time_str)) => {
                parse_date_ymd(date_str)?;
                time_str.trim_start()
            }
            None => s,
        };
        let mut fields = time_str.splitn(3, ':');
        let h: i64 = fields.next()?.parse().ok()?;
        let m: u32 = fields.next()?.parse().ok()?;
        let sec: u32 = match fields.next() {
            Some(field) => {
                let (whole, fraction) = field
                    .split_once('.')
                    .map_or((field, None), |(whole, fraction)| (whole, Some(fraction)));
                if fraction.is_some_and(|digits| !digits.bytes().all(|byte| byte.is_ascii_digit()))
                {
                    return None;
                }
                whole.parse().ok()?
            }
            None => 0,
        };
        clamp_hms(h, m, sec)
    } else {
        let digits: String = s.chars().take_while(char::is_ascii_digit).collect();
        if digits.is_empty() {
            return None;
        }
        let n: i64 = digits.parse().ok()?;
        clamp_hms(n / 10_000, ((n / 100) % 100) as u32, (n % 100) as u32)
    }
}

/// Shared by both of [`parse_hms_extended`]'s paths: rejects an
/// out-of-range `m`/`sec`, else clamps `h` (and, if clamped, `m`/`sec`
/// TOO) to TiDB's real documented `TIME` maximum, `838:59:59` (confirmed
/// via `goeval`, not assumed, that an overflowing `h` clamps the WHOLE
/// value, not just `h` alone).
fn clamp_hms(h: i64, m: u32, sec: u32) -> Option<(u32, u32, u32)> {
    if h < 0 || m > 59 || sec > 59 {
        return None;
    }
    if h > 838 {
        return Some((838, 59, 59));
    }
    Some((h as u32, m, sec))
}

/// Splits a string into the `(value, digit count)` of its maximal runs of
/// ASCII digits, treating every other character as a separator — `None`
/// if any component is empty (a leading, trailing, or doubled separator)
/// or if there are not exactly 3 components. The digit count (not just
/// the parsed value) is preserved for [`expand_year`]'s own century-pivot
/// rule, which depends on how many digits the year was actually WRITTEN
/// with, not on its numeric value alone.
fn split_numeric_components(input: &str) -> Option<Vec<(u32, usize)>> {
    let mut parts = Vec::new();
    let mut current = String::new();
    for character in input.chars() {
        if character.is_ascii_digit() {
            current.push(character);
        } else {
            if current.is_empty() {
                return None;
            }
            parts.push((current.parse().ok()?, current.len()));
            current.clear();
        }
    }
    if current.is_empty() {
        return None;
    }
    parts.push((current.parse().ok()?, current.len()));
    (parts.len() == 3).then_some(parts)
}

/// Expands a calendar-date component's own YEAR value per real MySQL/
/// TiDB's century-pivot rule, confirmed via `goeval` to depend on the
/// value's ORIGINAL WRITTEN digit count, not its numeric magnitude: a
/// 1- or 2-digit year (`'1-03-15'` and `'01-03-15'` are indistinguishable
/// once parsed to a plain integer, and both pivot identically) is
/// EXPANDED — `0..=69` becomes `2000..=2069`, `70..=99` becomes
/// `1970..=1999` — while a 3-or-more-digit year is taken LITERALLY, even
/// when its own value happens to be under 100 (`'099-03-15'` is year
/// `99`, NOT pivoted to `1999`/`2099` — confirmed via `goeval`, a real
/// asymmetry from the 2-digit case that could not be guessed from the
/// value alone).
fn expand_year(value: u32, digits: usize) -> i64 {
    if digits > 2 {
        return i64::from(value);
    }
    if value <= 69 {
        2000 + i64::from(value)
    } else {
        1900 + i64::from(value)
    }
}

/// Go `calcDaynr` for `TIMEDIFF` datetime arithmetic, which permits zero
/// month/day components under `IgnoreZeroInDate`.
pub(crate) fn time_diff_daynr(year: i64, month: u32, day: u32) -> i64 {
    tidb_datatype::calc_daynr(year, i64::from(month), i64::from(day))
}

/// Go `GetLastDay`: the days in `month` of `year`, `0` for an out-of-range
/// month so a range check against it always fails.
fn days_in_month(year: i64, month: u32) -> u32 {
    match u8::try_from(month) {
        Ok(month) => u32::from(tidb_datatype::get_last_day(year as i32, month)),
        Err(_) => 0,
    }
}

/// Go `CoreTime` of a calendar date, for `DATE_FORMAT`'s week fields
/// (`t.Week(mode)` / `t.YearWeek(mode)`).
pub(crate) fn week_core(y: i64, m: u32, d: u32) -> tidb_datatype::CoreTime {
    tidb_datatype::CoreTime::from_date(y as u16, m as u8, d as u8, 0, 0, 0, 0)
}

/// Days since an arbitrary fixed epoch (1970-01-01) for a Gregorian
/// calendar date — Howard Hinnant's well-known `days_from_civil` algorithm
/// (<http://howardhinnant.github.io/date_algorithms.html>), correct for the
/// proleptic Gregorian calendar. Only used for the RELATIVE difference
/// `DATEDIFF` computes, so matching MySQL's own internal epoch exactly
/// doesn't matter — any consistent day-numbering gives the same difference.
pub(crate) fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (i64::from(m) + 9) % 12;
    let doy = (153 * mp + 2) / 5 + i64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

/// The inverse of [`days_from_civil`]: the Gregorian calendar date for a day
/// count `z` since the same 1970-01-01 epoch — Howard Hinnant's
/// `civil_from_days` algorithm, from the same public source. Used by
/// [`from_days`] (which converts through [`days_from_civil`]'s own epoch —
/// see `TO_DAYS`'s `719_528` offset, so the exact epoch choice is internal
/// and doesn't need to match MySQL's) and, unlike `from_days`, directly on
/// its OWN public epoch by `crate::time_fn`'s `NOW()`/`CURRENT_TIMESTAMP()`
/// (a true Unix timestamp's day count IS already `z` in this function's own
/// terms, since both anchor to 1970-01-01).
pub(crate) fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32; // [1, 12]
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// `FROM_DAYS`: the inverse of `TO_DAYS` — an absolute day number back to a
/// `YYYY-MM-DD` date string. The source signature is `ETInt`, so strings use
/// TiDB's integer-prefix coercion (`"z550z"` becomes zero and `"6500z"`
/// becomes 6500), while decimal/float inputs round through the shared
/// `to_i64_signed` path. Outside the valid range (`366` to `3_652_424`,
/// i.e. year `0001` through `9999`), values normally return the literal
/// string `"0000-00-00"` (MySQL's "zero date"). Real TiDB also has a narrow,
/// clearly-anomalous `NULL` sub-band immediately ABOVE the valid range
/// (`3_652_425` to `3_652_499`), which is source-visible in `TestFromDays`
/// and therefore retained here before the zero-date fallback resumes beyond
/// it.
pub(crate) fn from_days(vals: &[Datum]) -> Result<Datum, EvalError> {
    if vals.len() != 1 {
        return Err(EvalError::Unsupported("bad function arity"));
    }
    let n = match &vals[0] {
        Datum::Null => return Ok(Datum::Null),
        value => to_i64_signed(value),
    };
    // Go `builtinFromDaysSig.evalTime`: `types.TimeFromDays(n)`, NULL past
    // year 9999 ("the maximum date value is 9999-12-31 in mysql 5.8").
    let ret = tidb_datatype::time_from_days(n);
    if ret.core_time().year() > 9999 {
        return Ok(Datum::Null);
    }
    Ok(Datum::new_time(ret))
}

/// `DATEDIFF(date1, date2)`, ported from `builtinDateDiffSig.evalInt` in
/// `pkg/expression/builtin_time.go`.  Both arguments are parsed as calendar
/// dates; any time-of-day suffix is deliberately ignored, matching TiDB's
/// `types.DateDiff` contract.  The value-only boundary returns `NULL` for a
/// failed temporal conversion and has no warning/SQLMode state.
pub(crate) fn date_diff(vals: &[Datum]) -> Result<Datum, EvalError> {
    if vals.len() != 2 {
        return Err(EvalError::Unsupported("bad function arity"));
    }
    let (Some(left), Some(right)) = (coerce_str(&vals[0])?, coerce_str(&vals[1])?) else {
        return Ok(Datum::Null);
    };
    let (Some((ly, lm, ld)), Some((ry, rm, rd))) = (parse_date_ymd(&left), parse_date_ymd(&right))
    else {
        return Ok(Datum::Null);
    };
    // Go `types.DateDiff`: `calcDaynr(t1) - calcDaynr(t2)`.
    Ok(Datum::Int(
        time_diff_daynr(ly, lm, ld) - time_diff_daynr(ry, rm, rd),
    ))
}

#[derive(Clone, Copy)]
struct TimestampDiffDateTime {
    year: i64,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
    microsecond: u32,
}

/// Parses a strict DATE/DATETIME string for `TIMESTAMPDIFF`.
fn parse_timestamp_diff_datetime(input: &str) -> Option<TimestampDiffDateTime> {
    let input = input.trim();
    let (date, time) = input
        .split_once(char::is_whitespace)
        .or_else(|| input.split_once('T'))
        .map_or((input, "00:00:00"), |(date, time)| (date, time.trim()));
    let (year, month, day) = parse_date_ymd(date)?;
    let (hour, minute, second, fraction) = parse_time_with_fraction(time)?;
    let fsp = fraction.len();
    let microsecond = fraction.parse::<u32>().ok().unwrap_or(0) * 10u32.pow(6 - fsp as u32);
    Some(TimestampDiffDateTime {
        year,
        month,
        day,
        hour,
        minute,
        second,
        microsecond,
    })
}

/// `TIMESTAMPDIFF(unit, datetime_expr1, datetime_expr2)`, ported from
/// `builtinTimestampDiffSig.evalInt` and `types.TimestampDiff`.  The Rust
/// value boundary accepts scalar DATE/DATETIME strings and returns the exact
/// integer result; typed temporal conversion, warning state, and SQL-mode
/// handling remain at the caller boundary.
pub(crate) fn timestamp_diff(vals: &[Datum]) -> Result<Datum, EvalError> {
    if vals.len() != 3 {
        return Err(EvalError::Unsupported("bad function arity"));
    }
    let (Some(unit), Some(left), Some(right)) = (
        coerce_str(&vals[0])?,
        coerce_str(&vals[1])?,
        coerce_str(&vals[2])?,
    ) else {
        return Ok(Datum::Null);
    };
    let Some(left) = parse_timestamp_diff_datetime(&left) else {
        return Ok(Datum::Null);
    };
    let Some(right) = parse_timestamp_diff_datetime(&right) else {
        return Ok(Datum::Null);
    };

    // Go `calcTimeTimeDiff` counts days with `calcDaynr`.
    let left_day = time_diff_daynr(left.year, left.month, left.day);
    let right_day = time_diff_daynr(right.year, right.month, right.day);
    let left_clock = i64::from(left.hour) * 3_600_000_000
        + i64::from(left.minute) * 60_000_000
        + i64::from(left.second) * 1_000_000
        + i64::from(left.microsecond);
    let right_clock = i64::from(right.hour) * 3_600_000_000
        + i64::from(right.minute) * 60_000_000
        + i64::from(right.second) * 1_000_000
        + i64::from(right.microsecond);
    let delta = (right_day - left_day) * 86_400_000_000 + right_clock - left_clock;
    let negative = delta < 0;
    let absolute = delta.unsigned_abs();
    let seconds = absolute / 1_000_000;
    let microseconds = absolute % 1_000_000;
    let sign = if negative { -1 } else { 1 };

    let (begin, end) = if negative {
        (right, left)
    } else {
        (left, right)
    };
    let months = if matches!(
        unit.to_ascii_uppercase().as_str(),
        "YEAR" | "QUARTER" | "MONTH"
    ) {
        let mut years = end.year - begin.year;
        let date_before =
            end.month < begin.month || (end.month == begin.month && end.day < begin.day);
        if date_before {
            years -= 1;
        }
        let mut months = 12 * years;
        if date_before {
            months += 12 - (i64::from(begin.month) - i64::from(end.month));
        } else {
            months += i64::from(end.month) - i64::from(begin.month);
        }
        if end.day < begin.day
            || (end.day == begin.day
                && (end.hour * 3_600 + end.minute * 60 + end.second
                    < begin.hour * 3_600 + begin.minute * 60 + begin.second
                    || (end.hour * 3_600 + end.minute * 60 + end.second
                        == begin.hour * 3_600 + begin.minute * 60 + begin.second
                        && end.microsecond < begin.microsecond)))
        {
            months -= 1;
        }
        months
    } else {
        0
    };

    let unit = unit.to_ascii_uppercase();
    let result = match unit.as_str() {
        "YEAR" => months / 12 * sign,
        "QUARTER" => months / 3 * sign,
        "MONTH" => months * sign,
        "WEEK" => (seconds / 86_400 / 7) as i64 * sign,
        "DAY" => (seconds / 86_400) as i64 * sign,
        "HOUR" => (seconds / 3_600) as i64 * sign,
        "MINUTE" => (seconds / 60) as i64 * sign,
        "SECOND" => seconds as i64 * sign,
        "MICROSECOND" => (seconds * 1_000_000 + microseconds) as i64 * sign,
        _ => 0,
    };
    Ok(Datum::Int(result))
}

/// `TO_DAYS(date)`, implemented through the same zero-date day number used by
/// `types.TimestampDiff("DAY", types.ZeroDate, date)`.  This preserves the
/// source's year-zero `0000-01-01 -> 1` behavior; an invalid zero date, or a
/// date with no day number, warns and is NULL (`builtinToDaysSig`).
pub(crate) fn to_days(vals: &[Datum], cols: &dyn Columns) -> Result<Datum, EvalError> {
    let [value] = vals else {
        return Err(EvalError::Unsupported("bad function arity"));
    };
    let Some(time) = super::checked_date_arg(value, cols, tidb_datatype::Time::invalid_zero)?
    else {
        return Ok(Datum::Null);
    };
    let core = time.core_time();
    let days = time_diff_daynr(
        i64::from(core.year()),
        u32::from(core.month()),
        u32::from(core.day()),
    );
    if days == 0 {
        crate::expression_errors::handle_truncate(cols, &format!("Incorrect datetime value: '{time}'"))?;
        return Ok(Datum::Null);
    }
    Ok(Datum::Int(days))
}

/// `TO_SECONDS(date)`, implemented through the same zero-date timestamp
/// arithmetic as the Go builtin (`builtinToSecondsSig`).  Fractional seconds
/// are deliberately ignored because the source's `SECOND` unit returns whole
/// seconds; an invalid zero date, or a zero result, warns and is NULL.
pub(crate) fn to_seconds(vals: &[Datum], cols: &dyn Columns) -> Result<Datum, EvalError> {
    let [value] = vals else {
        return Err(EvalError::Unsupported("bad function arity"));
    };
    let Some(time) = super::checked_date_arg(value, cols, tidb_datatype::Time::invalid_zero)?
    else {
        return Ok(Datum::Null);
    };
    let core = time.core_time();
    let seconds = time_diff_daynr(
        i64::from(core.year()),
        u32::from(core.month()),
        u32::from(core.day()),
    ) * 86_400
        + i64::from(core.hour()) * 3_600
        + i64::from(core.minute()) * 60
        + i64::from(core.second());
    if seconds == 0 {
        crate::expression_errors::handle_truncate(cols, &format!("Incorrect datetime value: '{time}'"))?;
        return Ok(Datum::Null);
    }
    Ok(Datum::Int(seconds))
}

/// Go determines a temporal `DATE_ADD` result's FSP from the argument
/// `FieldType`s while building the function. A string/numeric date result is
/// different: its string signature prints no fraction for a whole-second
/// answer and six digits otherwise, so it returns `None` here and lets the
/// value choose that final rendering.
pub(crate) fn date_add_result_fsp(
    unit: &str,
    date_type: Option<&tidb_datatype::FieldType>,
    amount_type: Option<&tidb_datatype::FieldType>,
) -> Option<u32> {
    use tidb_datatype::EvalType;

    let date_type = date_type?;
    if !matches!(
        date_type.eval_type(),
        EvalType::Datetime | EvalType::Timestamp | EvalType::Duration
    ) {
        return None;
    }
    let field_fsp = |field_type: &tidb_datatype::FieldType| {
        u32::try_from(field_type.decimal().clamp(0, 6)).unwrap_or(0)
    };
    if matches!(
        unit.to_ascii_uppercase().as_str(),
        "MICROSECOND"
            | "SECOND_MICROSECOND"
            | "MINUTE_MICROSECOND"
            | "HOUR_MICROSECOND"
            | "DAY_MICROSECOND"
    ) {
        return Some(6);
    }
    let interval_fsp = if unit.eq_ignore_ascii_case("SECOND") {
        match amount_type.map(tidb_datatype::FieldType::eval_type) {
            Some(EvalType::String | EvalType::Real | EvalType::Json) => 6,
            Some(EvalType::Decimal) => amount_type.map_or(0, field_fsp),
            _ => 0,
        }
    } else {
        0
    };
    Some(field_fsp(date_type).max(interval_fsp))
}

// Go baseDateArithmetical.addDate sends out-of-range calendar results
// through handleInvalidTimeError (the statement's truncation error group).
pub(crate) fn date_arithmetic_overflow(ctx: &dyn Columns) -> Result<Datum, EvalError> {
    field_overflow("datetime", ctx)
}

/// Go `handleInvalidTimeError(ErrDatetimeFunctionOverflow(field))`, then NULL.
pub(crate) fn field_overflow(field: &str, ctx: &dyn Columns) -> Result<Datum, EvalError> {
    ctx.handle_truncate_error(
        tidb_datatype::types_errors::ERR_DATETIME_FUNCTION_OVERFLOW
            .generate(format!("Datetime function: {field} field overflow")),
    )?;
    Ok(Datum::Null)
}

/// Whether `unit` is one of the composite `INTERVAL` units (`MINUTE_SECOND`,
/// `YEAR_MONTH`, ...), whose amount is a delimited string.
pub(crate) fn is_composite_unit(unit: &str) -> bool {
    composite_spec(unit).is_some()
}

/// Composite-unit field indices, mirroring `pkg/types/time.go`'s
/// `YearIndex`..`MicrosecondIndex` constants (`0..=6`), and the `(index,
/// cnt)` pair `ParseDurationValue` passes to `parseTimeValue` for each
/// composite `INTERVAL` unit name — the field the LAST numeric group in the
/// string lands on, and the max number of numeric groups accepted.
/// `None` for a non-composite (single) unit name.
pub(super) fn composite_spec(unit: &str) -> Option<(usize, usize)> {
    const MONTH: usize = 1;
    const HOUR: usize = 3;
    const MINUTE: usize = 4;
    const SECOND: usize = 5;
    const MICROSECOND: usize = 6;
    Some(match unit.to_ascii_uppercase().as_str() {
        "YEAR_MONTH" => (MONTH, 2),
        "DAY_HOUR" => (HOUR, 2),
        "DAY_MINUTE" => (MINUTE, 3),
        "DAY_SECOND" => (SECOND, 4),
        "DAY_MICROSECOND" => (MICROSECOND, 5),
        "HOUR_MINUTE" => (MINUTE, 2),
        "HOUR_SECOND" => (SECOND, 3),
        "HOUR_MICROSECOND" => (MICROSECOND, 4),
        "MINUTE_SECOND" => (SECOND, 2),
        "MINUTE_MICROSECOND" => (MICROSECOND, 3),
        "SECOND_MICROSECOND" => (MICROSECOND, 2),
        _ => return None,
    })
}

/// Formats a DECIMAL amount for a composite `INTERVAL` unit exactly like
/// Go's `baseDateArithmetical.getIntervalFromDecimal`. The apparent padding
/// is significant at this boundary: it makes the decimal point land on the
/// unit-specific field separator before `parse_composite_value` right-aligns
/// the resulting numeric groups.
pub(crate) fn format_decimal_composite_interval(unit: &str, decimal: &crate::Decimal) -> String {
    let interval = decimal.to_string();
    let (negative, magnitude) = interval
        .strip_prefix('-')
        .map_or((false, interval.as_str()), |value| (true, value));
    let formatted = match unit.to_ascii_uppercase().as_str() {
        "HOUR_MINUTE" | "MINUTE_SECOND" => magnitude.replace('.', ":"),
        "YEAR_MONTH" => magnitude.replace('.', "-"),
        "DAY_HOUR" => magnitude.replace('.', " "),
        "DAY_MINUTE" => format!("0 {}", magnitude.replace('.', ":")),
        "DAY_SECOND" => format!("0 00:{}", magnitude.replace('.', ":")),
        "DAY_MICROSECOND" => format!("0 00:00:{magnitude}"),
        "HOUR_MICROSECOND" => format!("00:00:{magnitude}"),
        "HOUR_SECOND" => format!("00:{}", magnitude.replace('.', ":")),
        "MINUTE_MICROSECOND" => format!("00:{magnitude}"),
        "SECOND_MICROSECOND" => magnitude.to_string(),
        _ => magnitude.to_string(),
    };
    if negative {
        format!("-{formatted}")
    } else {
        formatted
    }
}

/// `ExtractDatetimeNum`'s composite formulas: `DAY_*` variants use the
/// actual day-of-month, and `YEAR_MONTH` is `year * 100 + month`.
#[allow(
    clippy::too_many_arguments,
    reason = "mirrors Go's composite-unit extraction signature"
)]
/// Parses a `HH:MM:SS` time-of-day string into `(hour, minute, second)`,
/// each range-validated (`0..=23`/`0..=59`/`0..=59`) — `None` if malformed
/// or out of range. Strict about the `:` separator, unlike
/// [`parse_date_ymd`]'s lenient date-separator handling: every date/
/// datetime value this crate itself ever produces is `HH:MM:SS` exactly,
/// and every corpus/test input uses the same well-formed shape, so
/// leniency here has not been demonstrated as necessary the way the DATE
/// separator's was (confirmed via `goeval` to matter for real inputs).
pub(crate) fn parse_time_hms(s: &str) -> Option<(u32, u32, u32)> {
    let mut parts = s.splitn(3, ':');
    let h: u32 = parts.next()?.parse().ok()?;
    let mi: u32 = parts.next()?.parse().ok()?;
    let sec: u32 = parts.next()?.parse().ok()?;
    if h > 23 || mi > 59 || sec > 59 {
        return None;
    }
    Some((h, mi, sec))
}

/// `DATE_FORMAT`'s time-of-day parser extends [`parse_time_hms`] with the
/// optional fractional seconds which `%f` renders. The Go source delegates
/// this to `types.Time.DateFormat` (`pkg/types/time.go`); retaining the
/// written fraction here is enough for the evaluator's string-only domain.
pub(crate) fn parse_time_with_fraction(s: &str) -> Option<(u32, u32, u32, String)> {
    if !s.contains('.') {
        let (hour, minute, second) = parse_time_hms(s)?;
        return Some((hour, minute, second, String::new()));
    }
    let mut parts = s.splitn(3, ':');
    let h: u32 = parts.next()?.parse().ok()?;
    let mi: u32 = parts.next()?.parse().ok()?;
    let sec_part = parts.next()?;
    let (sec_part, fraction) = sec_part.split_once('.').unwrap_or((sec_part, ""));
    let sec: u32 = sec_part.parse().ok()?;
    if h > 23 || mi > 59 || sec > 59 || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some((h, mi, sec, fraction.chars().take(6).collect()))
}

#[cfg(test)]
mod clock_source_tests {
    use super::parse_hms_extended;

    /// Go `TestClock` gives HOUR, MINUTE and SECOND all three fractional
    /// source inputs. The fraction does not change those fields, but it must
    /// not make the ETDuration cast NULL; the double-dot row stays invalid.
    #[test]
    fn test_clock_time_parts() {
        for (input, expected) in [
            ("10:10:10.123456", (10, 10, 10)),
            ("11:11:11.11", (11, 11, 11)),
            ("2010-10-10 11:11:11.11", (11, 11, 11)),
        ] {
            assert_eq!(parse_hms_extended(input), Some(expected));
        }
        assert_eq!(parse_hms_extended("2011-11-11 10:10:10.11.12"), None);
    }
}

#[cfg(test)]
mod composite_interval_tests {
    use super::format_decimal_composite_interval;
    use tidb_datatype::Decimal;

    /// Exact port of Go `TestGetIntervalFromDecimal` in
    /// `pkg/expression/builtin_time_test.go`. These are the intermediate
    /// strings produced before `ParseDurationValue`, not merely equivalent
    /// final dates that could conceal a misplaced decimal field.
    #[test]
    fn test_get_interval_from_decimal() {
        for (param, expected, unit) in [
            ("1.100", "1:100", "MINUTE_SECOND"),
            ("1.10000", "1-10000", "YEAR_MONTH"),
            ("1.10000", "1 10000", "DAY_HOUR"),
            ("11000", "0 00:00:11000", "DAY_MICROSECOND"),
            ("11000", "00:00:11000", "HOUR_MICROSECOND"),
            ("11.1000", "00:11:1000", "HOUR_SECOND"),
            ("1000", "00:1000", "MINUTE_MICROSECOND"),
        ] {
            let decimal = Decimal::from_literal(param);
            assert_eq!(
                format_decimal_composite_interval(unit, &decimal),
                expected,
                "{unit} {param}"
            );
        }
    }

}

#[cfg(test)]
mod week_tests {
    use super::week_core;

    /// DATE_FORMAT's %U/%u/%V/%v/%X/%x read Go `CoreTime.Week` /
    /// `YearWeek` (`core_time.go` calcWeek/weekMode).
    /// Vectors are authoritative goeval `DATE_FORMAT(d,'%U %u %V %v %X %x')` on
    /// boundary dates that stress week 0/52/53 and the week-year transition.
    #[test]
    fn week_of_year_matches_go_for_boundary_dates() {
        // y, m, d, %U, %u, %V, %v, %X, %x
        for &(y, m, d, uu, ul, vu, vl, xu, xl) in &[
            (2000i64, 1u32, 1u32, 0i32, 0i32, 52i32, 52i32, 1999i32, 1999i32),
            (2001, 1, 1, 0, 1, 53, 1, 2000, 2001),
            (1999, 12, 31, 52, 52, 52, 52, 1999, 1999),
            (2000, 12, 31, 53, 52, 53, 52, 2000, 2000),
            (2004, 1, 1, 0, 1, 52, 1, 2003, 2004),
            (2005, 1, 1, 0, 0, 52, 53, 2004, 2004),
            (2015, 12, 31, 52, 53, 52, 53, 2015, 2015),
            (2016, 1, 1, 0, 0, 52, 53, 2015, 2015),
        ] {
            let t = week_core(y, m, d);
            assert_eq!(t.week(0), uu, "%U {y}-{m}-{d}");
            assert_eq!(t.week(1), ul, "%u {y}-{m}-{d}");
            assert_eq!(t.week(2), vu, "%V {y}-{m}-{d}");
            assert_eq!(t.year_week(3).1, vl, "%v {y}-{m}-{d}");
            assert_eq!(t.year_week(2).0, xu, "%X {y}-{m}-{d}");
            assert_eq!(t.year_week(3).0, xl, "%x {y}-{m}-{d}");
        }
    }
}

#[cfg(test)]
mod composite_extract_tests {
    use super::*;

    /// Go `ExtractDatetimeNum`/`ExtractDurationNum` per composite unit
    /// (`pkg/types/time.go`): the compound extraction concatenates the fields
    /// WITHOUT separators — the fractional-second compounds retain six-digit
    /// microseconds from string inputs, and a negative duration applies its sign
    /// to the WHOLE composite result rather than per-field.
    #[test]
    fn composite_extracts_concatenate_fields_like_go() {
        // DAY_MICROSECOND over a datetime: day 1 + 01:02:03.456700.
        let date = Datum::new_string_datum("2023-03-14 01:02:03.4567".to_string());
        assert_eq!(
            crate::tests::builtin_in("extract", &[Datum::new_string_datum("DAY_MICROSECOND".to_string()), date], &tidb_exprctx::context::NoColumns).unwrap(),
            Datum::Int(14_010_203_456_700)
        );
        // HOUR_MICROSECOND over a duration string.
        assert_eq!(
            crate::tests::builtin_in("extract", &[Datum::new_string_datum("HOUR_MICROSECOND".to_string()), Datum::new_string_datum("01:02:03.4567".to_string())],
                &tidb_exprctx::context::NoColumns,
            )
            .unwrap(),
            Datum::Int(102_034_567_00)
        );
        // `extractFunctionClass` casts a string argument to a duration first:
        // `02:03.4567` is the duration `02:03:00.4567`, so MINUTE_MICROSECOND
        // reads 03:00.456700 and HOUR_MICROSECOND 02:03:00.456700.
        assert_eq!(
            crate::tests::builtin_in("extract", &[Datum::new_string_datum("MINUTE_MICROSECOND".to_string()), Datum::new_string_datum("02:03.4567".to_string())],
                &tidb_exprctx::context::NoColumns,
            )
            .unwrap(),
            Datum::Int(300_456_700)
        );
        // SECOND_MICROSECOND.
        assert_eq!(
            crate::tests::builtin_in("extract", &[Datum::new_string_datum("SECOND_MICROSECOND".to_string()), Datum::new_string_datum("03.4567".to_string())],
                &tidb_exprctx::context::NoColumns,
            )
            .unwrap(),
            Datum::Int(3_456_700)
        );
        assert_eq!(
            crate::tests::builtin_in("extract", &[Datum::new_string_datum("HOUR_MICROSECOND".to_string()), Datum::new_string_datum("02:03.4567".to_string())],
                &tidb_exprctx::context::NoColumns,
            )
            .unwrap(),
            Datum::Int(20_300_456_700)
        );
        // A negative duration applies its sign to the WHOLE composite result.
        let dur = Datum::new_string_datum("-01:02:03.4567".to_string());
        assert_eq!(
            crate::tests::builtin_in("extract", &[Datum::new_string_datum("DAY_MICROSECOND".to_string()), dur], &tidb_exprctx::context::NoColumns).unwrap(),
            // A Duration has no day field: DAY_MICROSECOND degenerates to the
            // h/mi/s/us composite, sign applied to the whole result.
            Datum::Int(-10_203_456_700)
        );
    }
}
