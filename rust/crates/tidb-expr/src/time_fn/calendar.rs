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
use crate::{Columns, Datum, ErrorLevel, EvalError};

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

/// Splits numeric date components for the `TIMEDIFF` parser.
pub(crate) fn split_numeric_components_for_time_diff(input: &str) -> Option<Vec<(u32, usize)>> {
    split_numeric_components(input)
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

/// Expands a two-digit year using TiDB's date parsing window.
pub(crate) fn expand_year_for_time_diff(value: u32, digits: usize) -> i64 {
    expand_year(value, digits)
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

/// Returns the Gregorian month length for the `TIMEDIFF` parser.
pub(crate) fn days_in_month_for_time_diff(year: i64, month: u32) -> u32 {
    days_in_month(year, month)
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

#[derive(Default)]
struct ParsedDateTime {
    year: i64,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
    microsecond: u32,
    saw_date: bool,
    saw_time: bool,
    saw_fraction: bool,
    saw_24_hour: bool,
    saw_12_hour: bool,
    am_pm: Option<bool>,
}

/// `STR_TO_DATE(date, format)`, ported from `types.Time.StrToDate` and the
/// `builtinStrToDate*Sig` family in `pkg/expression/builtin_time.go`.
///
/// The surrounding evaluator has no typed `Time`/`Duration` datum yet, so a
/// successful parse is rendered as the canonical string representation that
/// the source's typed value exposes (`YYYY-MM-DD`, `YYYY-MM-DD HH:MM:SS`, or
/// `HH:MM:SS`).  The parser intentionally keeps the source's useful scalar
/// grammar: numeric date/time directives, `%r`/`%T`, fractional seconds,
/// case-insensitive AM/PM, and `%@`/`%#`/`%.` skip directives.
///
/// # The zero-component rule is the SQL mode's, not the parser's
///
/// A fully-parsed date with a zero YEAR, MONTH or DAY -- what a PARTIAL
/// format like `'%m'` alone produces -- is a VALUE in Go, not a parse
/// failure. `types.Time.StrToDate` ends at `t.Check(typeCtx)`, whose
/// `checkDateType` returns `nil` for an all-zero date outright and skips
/// the zero-month/zero-day rejection entirely when `allowZeroInDate` --
/// which `ResetContextOfStmt`'s `*ast.SelectStmt` arm sets UNCONDITIONALLY
/// (`WithIgnoreZeroInDate(true)`), in every SQL mode. The rejection that
/// does fire lives one level up, in the SIGNATURE, and reads a DIFFERENT
/// mode bit:
///
/// ```text
/// if sqlMode(ctx).HasNoZeroDateMode() && (t.Year() == 0 || t.Month() == 0 || t.Day() == 0) {
/// ```
///
/// (`builtinStrToDateDateSig.evalTime` and `builtinStrToDateDatetimeSig`,
/// `pkg/expression/builtin_time.go`.) So `NO_ZERO_DATE` -- NOT
/// `NO_ZERO_IN_DATE` -- decides, and it decides for the DATE and DATETIME
/// signatures ONLY: `builtinStrToDateDurationSig.evalDuration` carries no
/// such check at all (its source comment marks the omission as a TODO), so
/// a time-only format keeps its value in every mode. `expression/issues`
/// records both halves: under the default mode `str_to_date(1, '%m')` is
/// NULL, and with `NO_ZERO_DATE` dropped from `sql_mode` the SAME call is
/// `0000-01-00`, while `str_to_date(substr(dest,1,6),'%H%i%s')` is
/// `20:23:10` under a mode that has `NO_ZERO_DATE` set.
///
/// Rejecting a zero component unconditionally here was therefore wrong in
/// BOTH directions -- it answered NULL for every value TiDB returns under a
/// relaxed mode, and answered `0000-05-01` for `str_to_date('01,5','%d,%m')`
/// where the default mode's TiDB answers NULL.
pub(crate) fn str_to_date(vals: &[Datum], cols: &dyn crate::Columns) -> Result<Datum, EvalError> {
    str_to_date_with(vals, true, cols)
}

/// [`str_to_date`] for Go's row form (`row_form`, `builtinStrToDate*Sig.eval*`)
/// or its vector form (`vecEval*`), which differ in one place: the DATE
/// signature's `NO_ZERO_DATE` rejection names the input text (1411) in the
/// row form and the parsed time (1292) in the vector form.
pub(crate) fn str_to_date_with(
    vals: &[Datum],
    row_form: bool,
    cols: &dyn crate::Columns,
) -> Result<Datum, EvalError> {
    if vals.len() != 2 {
        return Err(EvalError::Unsupported("bad function arity"));
    }
    // A NULL operand answers NULL silently; go's StrToDate FAILURE lands on
    // the zero time whose cast warns `Incorrect datetime value:
    // '0000-00-00 00:00:00'` (1292) — handled by the wrapper below.
    if matches!(vals[0], Datum::Null) || matches!(vals[1], Datum::Null) {
        return Ok(Datum::Null);
    }
    let result = str_to_date_inner(vals, row_form, cols)?;
    // Every failure goes through Go's `handleInvalidTimeError`: an error
    // under a strict write's truncate level, a warning otherwise.
    match result {
        // The DATE signature's `NO_ZERO_DATE` rejection of a zero year,
        // month or day: ErrWrongValueForType (1411) naming the INPUT text and
        // the function (`builtin_time.go:2068`).
        Datum::Bytes(bytes) if bytes.is_empty() => {
            if let Ok(Some(input)) = coerce_str(&vals[0]) {
                handle_invalid_time(
                    cols,
                    1411,
                    format!("Incorrect datetime value: '{input}' for function str_to_date"),
                )?;
            }
            Ok(Datum::Null)
        }
        // The DATETIME signature's own rejection names the parsed time
        // (`ErrWrongValue`, `builtin_time.go:2105`).
        Datum::Bytes(bytes) => {
            handle_invalid_time(
                cols,
                1292,
                format!(
                    "Incorrect datetime value: '{}'",
                    String::from_utf8_lossy(&bytes)
                ),
            )?;
            Ok(Datum::Null)
        }
        // The token-parse failures (`str_to_date('a', '%d')`,
        // `'2020-99-99'` with the month 99) land on the ZERO time, which Go
        // names (oracle-captured on m1-errors/g-tz).
        Datum::Null => {
            handle_invalid_time(
                cols,
                1292,
                "Incorrect datetime value: '0000-00-00 00:00:00'".to_owned(),
            )?;
            Ok(Datum::Null)
        }
        other => Ok(other),
    }
}

/// Go `handleInvalidTimeError` for an error of the truncate group: the
/// statement's truncate level decides whether it fails the statement, warns,
/// or is ignored.
fn handle_invalid_time(cols: &dyn Columns, code: u16, message: String) -> Result<(), EvalError> {
    match cols.truncate_level() {
        ErrorLevel::Ignore => Ok(()),
        ErrorLevel::Warn => {
            cols.append_warning(code, &message);
            Ok(())
        }
        ErrorLevel::Error => Err(EvalError::WrongTemporalLiteral { code, message }),
    }
}

fn str_to_date_inner(
    vals: &[Datum],
    row_form: bool,
    cols: &dyn crate::Columns,
) -> Result<Datum, EvalError> {
    let (Some(date), Some(format)) = (coerce_str(&vals[0])?, coerce_str(&vals[1])?) else {
        return Ok(Datum::Null);
    };
    let date: Vec<char> = date.chars().collect();
    let format: Vec<char> = format.chars().collect();
    let mut value = ParsedDateTime::default();
    let mut date_pos = 0;
    let mut format_pos = 0;
    while format_pos < format.len() {
        skip_parser_whitespace(&date, &mut date_pos);
        skip_parser_whitespace(&format, &mut format_pos);
        if format_pos >= format.len() {
            break;
        }
        let token = format[format_pos];
        format_pos += 1;
        if token != '%' {
            // Go `strToDate`: an exhausted input succeeds, the remaining
            // tokens zero.
            if date_pos >= date.len() {
                break;
            }
            if date.get(date_pos) != Some(&token) {
                return Ok(Datum::Null);
            }
            date_pos += 1;
            continue;
        }
        let Some(specifier) = format.get(format_pos).copied() else {
            return Ok(Datum::Null);
        };
        format_pos += 1;
        if date_pos >= date.len() {
            // Go's `strToDate` records the current token with value zero and
            // stops when the input is exhausted. `mysqlTimeFix` relies on the
            // presence of `%p` and `%H` to reject that pairing; an absent `%p`
            // after a 12-hour clock is treated as AM.
            match specifier {
                'p' => {
                    value.am_pm = Some(false);
                    break;
                }
                'H' | 'k' => {
                    value.saw_24_hour = true;
                    break;
                }
                'h' | 'I' | 'l' => {
                    value.saw_12_hour = true;
                    break;
                }
                // `%f` accepts an empty digit run, and the skip classes are
                // no-ops on an exhausted input; retain their source behavior.
                'f' | '@' | '#' | '.' => {}
                _ => break,
            }
        }
        match specifier {
            'Y' => {
                let Some((raw, consumed)) = parse_ascii_digits(&date[date_pos..], 4) else {
                    return Ok(Datum::Null);
                };
                value.year = expand_year(raw, consumed);
                value.saw_date = true;
                date_pos += consumed;
            }
            'y' => {
                let Some((raw, consumed)) = parse_ascii_digits(&date[date_pos..], 2) else {
                    return Ok(Datum::Null);
                };
                value.year = expand_year(raw, consumed);
                value.saw_date = true;
                date_pos += consumed;
            }
            'm' | 'c' => {
                let Some((month, consumed)) = parse_ascii_digits(&date[date_pos..], 2) else {
                    return Ok(Datum::Null);
                };
                // Assign BEFORE the range check: a parsed-but-out-of-range
                // month (99) is the zero-time failure (1292), while an
                // ABSENT month (0) is the ErrWrongValueForFunction sentinel
                // (1411) -- distinct oracle behaviors.
                value.month = month;
                value.saw_date = true;
                date_pos += consumed;
                if month > 12 {
                    return Ok(Datum::Null);
                }
            }
            'd' | 'e' => {
                let Some((day, consumed)) = parse_ascii_digits(&date[date_pos..], 2) else {
                    return Ok(Datum::Null);
                };
                if day > 31 {
                    return Ok(Datum::Null);
                }
                value.day = day;
                value.saw_date = true;
                date_pos += consumed;
            }
            'j' => {
                // go `strToDate`'s %j: the day-of-year lands in the DAY slot
                // and the month stays unset, so under `NO_ZERO_DATE` the
                // month-0 result is the 1411 rejection
                // (oracle: `STR_TO_DATE('2020 13 02', '%Y %j %d')`).
                let Some((doy, consumed)) = parse_ascii_digits(&date[date_pos..], 3) else {
                    return Ok(Datum::Null);
                };
                value.day = doy;
                value.saw_date = true;
                date_pos += consumed;
            }
            'H' | 'k' => {
                let Some((hour, consumed)) = parse_ascii_digits(&date[date_pos..], 2) else {
                    return Ok(Datum::Null);
                };
                if hour > 23 {
                    return Ok(Datum::Null);
                }
                value.hour = hour;
                value.saw_time = true;
                value.saw_24_hour = true;
                date_pos += consumed;
            }
            'h' | 'I' | 'l' => {
                let Some((hour, consumed)) = parse_ascii_digits(&date[date_pos..], 2) else {
                    return Ok(Datum::Null);
                };
                if hour == 0 || hour > 12 {
                    return Ok(Datum::Null);
                }
                value.hour = hour;
                value.saw_time = true;
                value.saw_12_hour = true;
                date_pos += consumed;
            }
            'i' => {
                let Some((minute, consumed)) = parse_ascii_digits(&date[date_pos..], 2) else {
                    return Ok(Datum::Null);
                };
                if minute > 59 {
                    return Ok(Datum::Null);
                }
                value.minute = minute;
                value.saw_time = true;
                date_pos += consumed;
            }
            's' | 'S' => {
                let Some((second, consumed)) = parse_ascii_digits(&date[date_pos..], 2) else {
                    return Ok(Datum::Null);
                };
                if second > 59 {
                    return Ok(Datum::Null);
                }
                value.second = second;
                value.saw_time = true;
                date_pos += consumed;
            }
            'f' => {
                let (microsecond, consumed) = parse_ascii_digits(&date[date_pos..], 6)
                    .map_or((0, 0), |(raw, consumed)| {
                        (raw * 10u32.pow(6 - consumed as u32), consumed)
                    });
                value.microsecond = microsecond;
                value.saw_fraction = true;
                value.saw_time = true;
                date_pos += consumed;
            }
            'p' => {
                let Some(am_pm) = parse_am_pm(&date[date_pos..]) else {
                    return Ok(Datum::Null);
                };
                if value.saw_24_hour {
                    return Ok(Datum::Null);
                }
                value.am_pm = Some(am_pm);
                date_pos += 2;
            }
            'r' => {
                let Some((hour, minute, second, am_pm, consumed)) =
                    parse_time_12(&date[date_pos..])
                else {
                    return Ok(Datum::Null);
                };
                value.hour = hour;
                value.minute = minute;
                value.second = second;
                value.saw_time = true;
                value.saw_12_hour = true;
                value.am_pm = am_pm;
                date_pos += consumed;
            }
            'T' => {
                let Some((hour, minute, second, consumed)) = parse_time_24(&date[date_pos..])
                else {
                    return Ok(Datum::Null);
                };
                value.hour = hour;
                value.minute = minute;
                value.second = second;
                value.saw_time = true;
                value.saw_24_hour = true;
                date_pos += consumed;
            }
            '@' => skip_parser_class(&date, &mut date_pos, |c| c.is_ascii_alphabetic()),
            '#' => skip_parser_class(&date, &mut date_pos, |c| c.is_ascii_digit()),
            '.' => skip_parser_class(&date, &mut date_pos, tidb_datatype::is_go_punctuation),
            _ => return Ok(Datum::Null),
        }
    }

    if let Some(am_pm) = value.am_pm {
        if value.saw_24_hour || !value.saw_12_hour {
            return Ok(Datum::Null);
        }
        value.hour = if value.hour == 12 {
            if am_pm {
                12
            } else {
                0
            }
        } else if am_pm {
            value.hour + 12
        } else {
            value.hour
        };
    }
    let (is_duration, is_date) = format_type(&format);
    if is_duration && !is_date {
        // `builtinStrToDateDurationSig`: no `NO_ZERO_DATE` rejection.
        return Ok(Datum::new_string_datum(if value.saw_fraction {
            format!(
                "{:02}:{:02}:{:02}.{:06}",
                value.hour, value.minute, value.second, value.microsecond
            )
        } else {
            format!("{:02}:{:02}:{:02}", value.hour, value.minute, value.second)
        }));
    }
    // `builtinStrToDate{Date,Datetime}Sig`. `Time.Check` under the SELECT's
    // `allowZeroInDate`: `checkMonthDay` keeps `maxDay = 31` for a zero month
    // (and for every month under `ALLOW_INVALID_DATES`); its failure is the
    // zero time (1292).
    let modes = cols.date_modes();
    let max_day = if modes.allow_invalid_dates || value.month == 0 {
        31
    } else {
        days_in_month(value.year, value.month)
    };
    if value.month > 12 || value.day > max_day {
        return Ok(Datum::Null);
    }
    let date = format!("{:04}-{:02}-{:02}", value.year, value.month, value.day);
    // DATETIME, with Go's `MaxFsp` when the format names `%f`.
    let datetime = if format_names_fraction(&format) {
        format!(
            "{date} {:02}:{:02}:{:02}.{:06}",
            value.hour, value.minute, value.second, value.microsecond
        )
    } else {
        format!(
            "{date} {:02}:{:02}:{:02}",
            value.hour, value.minute, value.second
        )
    };
    // `Time.Check` without `allowZeroInDate` -- a strict write's flags, not
    // the SELECT's -- fails a zero month or day of a non-zero date, so
    // `StrToDate` reports failure while `t` keeps the parsed time, and both
    // signatures then name that time (`ErrWrongValue`).
    if !cols.type_flags().ignore_zero_in_date_err()
        && (value.month == 0 || value.day == 0)
        && !(value.year == 0 && value.month == 0 && value.day == 0)
    {
        return Ok(Datum::Bytes(datetime.into_bytes()));
    }
    // The signatures' own `NO_ZERO_DATE` rejection, as sentinels the wrapper
    // reports: empty bytes for the DATE signature's row form (1411 naming the
    // input), the parsed time otherwise (1292 naming it).
    if modes.no_zero_date && (value.year == 0 || value.month == 0 || value.day == 0) {
        return Ok(Datum::Bytes(if is_date && !is_duration && row_form {
            Vec::new()
        } else {
            datetime.into_bytes()
        }));
    }
    if is_date && !is_duration {
        return Ok(Datum::new_string_datum(date));
    }
    Ok(Datum::new_string_datum(datetime))
}

/// Go `types.GetFormatType`: whether the format names time and date
/// tokens, which decides `STR_TO_DATE`'s TIME, DATE or DATETIME signature.
fn format_type(format: &[char]) -> (bool, bool) {
    let mut position = 0;
    while format.get(position).is_some_and(|c| c.is_whitespace()) {
        position += 1;
    }
    let (mut is_duration, mut is_date) = (false, false);
    while position < format.len() {
        if format[position] != '%' {
            position += 1;
            continue;
        }
        let Some(specifier) = format.get(position + 1) else {
            // `getFormatToken` fails on a trailing `%`.
            return (false, false);
        };
        match specifier {
            'h' | 'H' | 'i' | 'I' | 's' | 'S' | 'k' | 'l' | 'f' | 'r' | 'T' => is_duration = true,
            'y' | 'Y' | 'm' | 'M' | 'c' | 'b' | 'D' | 'd' | 'e' => is_date = true,
            _ => {}
        }
        if is_duration && is_date {
            break;
        }
        position += 2;
    }
    (is_duration, is_date)
}

/// Go `strings.Contains(format, "%f")` in `getRetTp`.
fn format_names_fraction(format: &[char]) -> bool {
    format.windows(2).any(|pair| pair == ['%', 'f'])
}

fn skip_parser_whitespace(input: &[char], position: &mut usize) {
    while input
        .get(*position)
        .is_some_and(|character| character.is_whitespace())
    {
        *position += 1;
    }
}

fn parse_ascii_digits(input: &[char], limit: usize) -> Option<(u32, usize)> {
    let mut value = 0u32;
    let mut consumed = 0;
    while consumed < limit {
        let Some(character) = input.get(consumed) else {
            break;
        };
        let Some(digit) = character.to_digit(10).filter(|_| character.is_ascii()) else {
            break;
        };
        value = value.checked_mul(10)?.checked_add(digit)?;
        consumed += 1;
    }
    (consumed > 0).then_some((value, consumed))
}

fn skip_parser_class(input: &[char], position: &mut usize, predicate: fn(char) -> bool) {
    while input
        .get(*position)
        .is_some_and(|character| predicate(*character))
    {
        *position += 1;
    }
}

fn parse_am_pm(input: &[char]) -> Option<bool> {
    let [first, second, ..] = input else {
        return None;
    };
    match (first.to_ascii_lowercase(), second.to_ascii_lowercase()) {
        ('a', 'm') => Some(false),
        ('p', 'm') => Some(true),
        _ => None,
    }
}

fn parse_time_24(input: &[char]) -> Option<(u32, u32, u32, usize)> {
    let mut position = 0;
    let (hour, consumed) = parse_ascii_digits(&input[position..], 2)?;
    if hour > 23 {
        return None;
    }
    position += consumed;
    skip_parser_whitespace(input, &mut position);
    if input.get(position) != Some(&':') {
        return None;
    }
    position += 1;
    skip_parser_whitespace(input, &mut position);
    let (minute, consumed) = parse_ascii_digits(&input[position..], 2)?;
    if minute > 59 {
        return None;
    }
    position += consumed;
    skip_parser_whitespace(input, &mut position);
    if input.get(position) != Some(&':') {
        return None;
    }
    position += 1;
    skip_parser_whitespace(input, &mut position);
    let (second, consumed) = parse_ascii_digits(&input[position..], 2)?;
    if second > 59 {
        return None;
    }
    position += consumed;
    Some((hour, minute, second, position))
}

fn parse_time_12(input: &[char]) -> Option<(u32, u32, u32, Option<bool>, usize)> {
    let mut position = 0;
    let (hour, consumed) = parse_ascii_digits(&input[position..], 2)?;
    if hour == 0 || hour > 12 {
        return None;
    }
    position += consumed;
    skip_parser_whitespace(input, &mut position);
    if input.get(position) != Some(&':') {
        return None;
    }
    position += 1;
    skip_parser_whitespace(input, &mut position);
    let (minute, consumed) = parse_ascii_digits(&input[position..], 2)?;
    if minute > 59 {
        return None;
    }
    position += consumed;
    skip_parser_whitespace(input, &mut position);
    if input.get(position) != Some(&':') {
        return None;
    }
    position += 1;
    skip_parser_whitespace(input, &mut position);
    let (second, consumed) = parse_ascii_digits(&input[position..], 2)?;
    if second > 59 {
        return None;
    }
    position += consumed;
    skip_parser_whitespace(input, &mut position);
    let am_pm = if let Some(am_pm) = parse_am_pm(&input[position..]) {
        position += 2;
        Some(am_pm)
    } else if position == input.len() {
        None
    } else {
        return None;
    };
    Some((hour, minute, second, am_pm, position))
}

/// `DATE_FORMAT(date, fmt)`: renders a date/datetime string per a MySQL
/// format string. The date argument is parsed as `Y-M-D[ H:M:S]` (a missing
/// time is midnight); `NULL` if either argument is `NULL` or the date
/// doesn't parse. Supported specifiers cover the common set (verified via
/// `gorun`): `%Y`/`%y` year, `%m`/`%c` month, `%d`/`%e` day, `%H`/`%k`/
/// `%h`/`%I`/`%l` hour, `%i` minute, `%S`/`%s` second, `%p` AM/PM, `%T`/`%r`
/// time, `%W`/`%a`/`%w` weekday renderings, `%M`/`%b` month name, `%j` day-of-year,
/// `%D` day-with-ordinal-suffix, and `%%` a literal `%`. An unknown `%X`
/// emits `X` verbatim (matching MySQL).
pub(crate) fn date_format(date: &Datum, fmt: &Datum) -> Result<Datum, EvalError> {
    date_format_in(date, fmt, None)
}

/// [`date_format`] with the statement context Go's `builtinDateFormatSig`
/// reports its invalid-time warning through.
pub(crate) fn date_format_in(
    date: &Datum,
    fmt: &Datum,
    cols: Option<&dyn Columns>,
) -> Result<Datum, EvalError> {
    let (Some(s), Some(fmt)) = (coerce_str(date)?, coerce_str(fmt)?) else {
        return Ok(Datum::Null);
    };
    // Go (MySQL compatibility, #11203): the format mask "0" answers "0" for
    // any time that evaluated, before the zero-date check below.
    if fmt == "0" {
        return Ok(Datum::new_string_datum("0"));
    }
    if let Datum::Time(time) = date {
        let core = time.core_time();
        if core.month() == 0 || core.day() == 0 {
            // `InvalidZero`: a zero month or day. An integer/decimal zero
            // (all fields zero, no fractional digits) is NULL without a
            // warning; any other zero-in-date value warns 1292.
            let all_zero = core.year() == 0
                && core.hour() == 0
                && core.minute() == 0
                && core.second() == 0
                && core.microsecond() == 0;
            if !(all_zero && time.fsp() == 0) {
                if let Some(cols) = cols {
                    handle_invalid_time(
                        cols,
                        1292,
                        format!("Incorrect datetime value: '{s}'"),
                    )?;
                }
            }
            return Ok(Datum::Null);
        }
    }
    // Split off an optional time-of-day component.
    let (date_part, time_part) = match s.split_once(' ') {
        Some((d, t)) => (d, Some(t)),
        None => (s.as_str(), None),
    };
    // Go `builtinDateFormatSig` (MySQL compatibility, #11203): the format
    // mask "0" answers "0" for any time that evaluated, the zero time
    // included, before the zero-date check can turn the row into NULL.
    if fmt == "0" && (date_part == "0000-00-00" || parse_date_ymd(date_part).is_some()) {
        return Ok(Datum::new_string_datum("0"));
    }
    let Some((y, m, d)) = parse_date_ymd(date_part) else {
        return Ok(Datum::Null);
    };
    let (h, mi, sec, fraction) =
        time_part
            .and_then(parse_time_with_fraction)
            .unwrap_or((0, 0, 0, String::new()));

    const MONTHS: [&str; 12] = [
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
    const WEEKDAYS: [&str; 7] = [
        "Sunday",
        "Monday",
        "Tuesday",
        "Wednesday",
        "Thursday",
        "Friday",
        "Saturday",
    ];
    // `days_from_civil + 4 (mod 7)` gives 0=Sunday .. 6=Saturday (the same
    // offset `DAYOFWEEK` uses, verified against real TiDB).
    let wd = (days_from_civil(y, m, d) + 4).rem_euclid(7) as usize;
    // Go `%j`: `t.YearDay()`.
    let doy = i64::from(week_core(y, m, d).year_day());
    let h12 = ((h + 11) % 12) + 1;
    let suffix = |n: u32| -> &'static str {
        match (n % 100, n % 10) {
            (11..=13, _) => "th",
            (_, 1) => "st",
            (_, 2) => "nd",
            (_, 3) => "rd",
            _ => "th",
        }
    };
    // Go's `convertDateFormat` writes a negative week-year through
    // `uint32`, exposing MaxUint32 rather than a signed year such as `-001`.
    let format_week_year = |year: i64| {
        if year < 0 {
            u32::MAX.to_string()
        } else {
            format!("{year:04}")
        }
    };

    let mut out = String::new();
    let mut chars = fmt.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '%' {
            out.push(c);
            continue;
        }
        match chars.next() {
            None => out.push('%'),
            Some('Y') => out.push_str(&format!("{y:04}")),
            Some('y') => out.push_str(&format!("{:02}", y.rem_euclid(100))),
            Some('m') => out.push_str(&format!("{m:02}")),
            Some('c') => out.push_str(&m.to_string()),
            Some('d') => out.push_str(&format!("{d:02}")),
            Some('e') => out.push_str(&d.to_string()),
            Some('H') => out.push_str(&format!("{h:02}")),
            Some('k') => out.push_str(&h.to_string()),
            Some('h' | 'I') => out.push_str(&format!("{h12:02}")),
            Some('l') => out.push_str(&h12.to_string()),
            Some('i') => out.push_str(&format!("{mi:02}")),
            Some('S' | 's') => out.push_str(&format!("{sec:02}")),
            Some('f') => out.push_str(&format!("{fraction:0<6}")),
            Some('p') => out.push_str(if h < 12 { "AM" } else { "PM" }),
            Some('T') => out.push_str(&format!("{h:02}:{mi:02}:{sec:02}")),
            Some('r') => out.push_str(&format!(
                "{h12:02}:{mi:02}:{sec:02} {}",
                if h < 12 { "AM" } else { "PM" }
            )),
            Some('W') => out.push_str(WEEKDAYS[wd]),
            Some('a') => out.push_str(&WEEKDAYS[wd][..3]),
            Some('w') => out.push_str(&wd.to_string()),
            Some('M') => out.push_str(MONTHS[(m - 1) as usize]),
            Some('b') => out.push_str(&MONTHS[(m - 1) as usize][..3]),
            Some('j') => out.push_str(&format!("{doy:03}")),
            Some('D') => out.push_str(&format!("{d}{}", suffix(d))),
            // Go's `types.Time.DateFormat` maps these to `CoreTime.Week` /
            // `YearWeek`, whose exact mode handling is ported in
            // `week_of_year` above. `%U`/`%u` retain the week number's
            // possible zero; `%V`/`%v` force the corresponding year-week
            // mode and `%X`/`%x` render its possibly adjacent calendar year.
            Some('U') => out.push_str(&format!("{:02}", week_core(y, m, d).week(0))),
            Some('u') => out.push_str(&format!("{:02}", week_core(y, m, d).week(1))),
            Some('V') => out.push_str(&format!("{:02}", week_core(y, m, d).week(2))),
            Some('v') => out.push_str(&format!("{:02}", week_core(y, m, d).year_week(3).1)),
            Some('X') => out.push_str(&format_week_year(i64::from(week_core(y, m, d).year_week(2).0))),
            Some('x') => out.push_str(&format_week_year(i64::from(week_core(y, m, d).year_week(3).0))),
            Some('%') => out.push('%'),
            // An unknown specifier emits the letter verbatim (MySQL rule).
            Some(other) => out.push(other),
        }
    }
    Ok(Datum::new_string_datum(out))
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
