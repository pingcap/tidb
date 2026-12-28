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
use crate::{Columns, Datum, EvalError};
use tidb_datatype::TimestampInterval;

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

/// Parses a date or datetime string's calendar date into `(year, month,
/// day)`, calendar-validated (month 1-12, day valid for that specific
/// month/year, including leap years) — `None` if it doesn't look like one.
/// Mirrors MySQL's lenient separator handling (any run of non-digit
/// characters between the numeric components, confirmed via `goeval` to
/// accept `-`, `/`, and `.`) and leading/trailing whitespace tolerance. A
/// trailing time-of-day component (space-separated) is accepted but
/// ignored here — this function is deliberately scoped to the DATE part
/// only; `HOUR`/`MINUTE`/`SECOND` read their argument as a duration.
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

/// The Gregorian calendar date of the day `z` days after 1970-01-01: Howard
/// Hinnant's `civil_from_days`
/// (<http://howardhinnant.github.io/date_algorithms.html>).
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

/// Go `builtinToDaysSig.evalInt`.
pub(crate) fn to_days(vals: &[Datum], cols: &dyn Columns) -> Result<Datum, EvalError> {
    since_zero_date(vals, cols, TimestampInterval::Day)
}

/// Go `builtinToSecondsSig.evalInt`.
pub(crate) fn to_seconds(vals: &[Datum], cols: &dyn Columns) -> Result<Datum, EvalError> {
    since_zero_date(vals, cols, TimestampInterval::Second)
}

/// `types.TimestampDiff(unit, types.ZeroDate, arg)`: an invalid zero date, or
/// a zero result, warns and is NULL.
fn since_zero_date(vals: &[Datum], cols: &dyn Columns, unit: TimestampInterval) -> Result<Datum, EvalError> {
    let [value] = vals else {
        return Err(EvalError::Unsupported("bad function arity"));
    };
    let Some(time) = super::checked_date_arg(value, cols, tidb_datatype::Time::invalid_zero)?
    else {
        return Ok(Datum::Null);
    };
    let ret = tidb_datatype::CoreTime::default().timestamp_diff(time.core_time(), unit);
    if ret == 0 {
        crate::expression_errors::handle_truncate(cols, &tidb_datatype::types_errors::wrong_value_text("datetime", &time))?;
        return Ok(Datum::Null);
    }
    Ok(Datum::Int(ret))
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
