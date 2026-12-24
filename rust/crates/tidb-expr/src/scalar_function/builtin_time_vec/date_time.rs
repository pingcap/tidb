// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

use super::{
    arithmetic::{check_error, shift_datetime},
    text, vec_eval, ScalarFunction};
use crate::expression::Expression;
use crate::scalar_function::Kernel;
use crate::time_fn::add_sub;
use crate::{Columns, EvalError, EvalErrorSql};
use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, Offset, TimeZone};
use tidb_chunk::{chunk::Chunk, column::Column};
use tidb_datatype::{
    types_errors, ConversionFlags, CoreTime, Datum, EvalType, FieldTypeCode, MySqlDuration,
    SessionTimeZone, Time, TimeError, TimeType,
};
use tidb_proto::tipb::ScalarFuncSig;

pub(super) fn arithmetic(
    function: &ScalarFunction,
    ctx: &dyn Columns,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), EvalError> {
    use ScalarFuncSig::{AddDateAndDuration, SubDateAndDuration, SubDateAndString};
    let sig = function.pb_code();
    let is_duration = matches!(sig, AddDateAndDuration | SubDateAndDuration);
    let subtract = matches!(sig, SubDateAndDuration | SubDateAndString);
    let left = vec_eval::read_argument(&function.args[0], EvalType::Datetime, ctx, input)?;
    let right = vec_eval::read_argument(
        &function.args[1],
        if is_duration {
            EvalType::Duration
        } else {
            EvalType::String
        },
        ctx,
        input,
    )?;
    let (left, right) = (left.cells(), right.cells());
    let left = left.fixed::<8>();
    let fsp = function.args[1]
        .static_type()
        .expect("typed DATE arithmetic argument")
        .decimal();
    let rows = input.num_rows();
    let mut scratch = String::new();
    result.reserve_string(rows);
    result.try_append_byte_rows(rows, |row, output| {
        let (Some(&packed), Some(right)) = (left(row), right.bytes(row)) else {
            return Ok(false);
        };
        let date = Time::from_go_raw_like_go(u64::from_ne_bytes(packed));
        if date.is_zero() {
            return Ok(false);
        }
        let delta = if is_duration {
            MySqlDuration::from_raw_parts(
                i64::from_ne_bytes(right.try_into().expect("TIME cell width")),
                fsp,
            )
        } else {
            let Some(delta) = parse_operand(right, ctx) else {
                return Ok(false);
            };
            delta
        };
        let nanos = if subtract {
            delta.nanoseconds().wrapping_neg()
        } else {
            delta.nanoseconds()
        };
        scratch.clear();
        let delta = MySqlDuration::from_raw_parts(nanos, delta.fsp());
        match shift_date(date, delta, &mut scratch, ctx) {
            Ok(()) => {
                output.append(scratch.as_bytes());
                Ok(true)
            }
            Err(error) => {
                ctx.append_error_warning(&error.to_sql_error());
                Ok(false)
            }
        }
    })
}

/// The string operand of `builtin{Add,Sub}DateAndStringSig`.
pub(super) fn parse_operand(text: &[u8], ctx: &dyn Columns) -> Option<MySqlDuration> {
    if !add_sub::is_duration(text) {
        return None;
    }
    let text = std::str::from_utf8(text).expect("duration pattern is ASCII");
    let fsp = i64::from(add_sub::get_fsp_4_time_add_sub(text));
    text::parse_text_duration(text, fsp, ctx)
}

/// The DATE signatures add to the date's midnight and print the datetime.
pub(super) fn shift_date(
    date: Time,
    delta: MySqlDuration,
    output: &mut String,
    ctx: &dyn Columns,
) -> Result<(), EvalError> {
    let date = Time::new(date.core_time(), TimeType::DateTime, 0).expect("zero FSP is valid");
    let time = shift_datetime(date, delta, ctx)?;
    text::append_datetime(time, time.fsp(), output);
    Ok(())
}

/// Go `builtinTimestamp{1Arg,2Args}Sig.evalTime`.
pub(in crate::scalar_function) fn timestamp_row(
    function: &ScalarFunction,
    values: &[Datum],
    ctx: &dyn Columns,
) -> Result<Datum, EvalError> {
    use crate::arg_eval_type::eval_string_bytes;
    let is_float = function.sig == crate::builtin::SigFields::Timestamp { is_float: true };
    let Some(first) = eval_string_bytes(&values[0])? else {
        return Ok(Datum::Null);
    };
    let zone = ctx.time_zone();
    let flags = ctx.type_flags();
    let time = parse_timestamp(first, EvalType::String, is_float, flags, &zone, ctx)?;
    let time = match (time, values.get(1)) {
        (Some(time), Some(second)) => match eval_string_bytes(second)? {
            Some(second) => add_clock_text(time, second, ctx)?,
            None => None,
        },
        (time, _) => time,
    };
    Ok(time.map_or(Datum::Null, Datum::Time))
}

/// The second argument of `TIMESTAMP`, added to the first.
fn add_clock_text(
    time: Time,
    text: &[u8],
    ctx: &dyn Columns,
) -> Result<Option<Time>, EvalError> {
    if time.core_time().year() == 0 || !add_sub::is_duration(text) {
        return Ok(None);
    }
    let text = std::str::from_utf8(text).expect("duration pattern is ASCII");
    let fsp = i64::from(tidb_datatype::get_fsp(text));
    let Some(delta) = text::read_duration_text(text, fsp, ctx) else {
        ctx.handle_truncate_error(text::duration_parse_error(text))?;
        return Ok(None);
    };
    shift_datetime(time, delta, ctx).map(Some)
}

/// Go `builtinTimestampAddSig.evalString`.
pub(in crate::scalar_function) fn timestamp_add(values: &[Datum], ctx: &dyn Columns) -> Result<Datum, EvalError> {
    use crate::arg_eval_type::{eval_real, eval_string_bytes, eval_time};
    let [unit, amount, time] = values else {
        return Err(EvalError::Unsupported("bad function arity"));
    };
    let Some(unit) = eval_string_bytes(unit)? else {
        return Ok(Datum::Null);
    };
    let (Some(amount), Some(time)) = (eval_real(amount, ctx)?, eval_time(time)?) else {
        return Ok(Datum::Null);
    };
    let unit = String::from_utf8_lossy(unit).to_ascii_uppercase();
    // Go computes in the zone of the machine (`time.Local`), not the session's.
    let Ok(start) = time.go_time(&chrono::Local) else {
        ctx.append_error_warning(
            &types_errors::ERR_WRONG_VALUE
                .generate(tidb_datatype::types_errors::wrong_value_text("time", time.core_time()))
                .to_sql_error(),
        );
        return Ok(Datum::Null);
    };
    let Some(sum) = add_unit_to_time(&unit, start, amount)? else {
        return crate::time_fn::calendar::date_arithmetic_overflow(ctx);
    };
    // Go `resolveType`: a DATE stays one unless the unit is a part of a day.
    let kind = if time.kind() == TimeType::Date
        && matches!(unit.as_str(), "HOUR" | "MINUTE" | "SECOND" | "MICROSECOND")
    {
        TimeType::DateTime
    } else {
        time.kind()
    };
    let fsp = if sum.microsecond() == 0 { 0 } else { 6 };
    let sum = Time::new(sum, kind, fsp).expect("valid precision");
    let flags = ctx.type_flags();
    let zone = ctx.time_zone();
    if sum
        .validate(
            flags.ignore_zero_in_date_err(),
            flags.ignore_invalid_date_err(),
            &zone,
        )
        .is_err()
    {
        let error = check_error(sum, &zone);
        if error.code() == types_errors::ERR_TIMESTAMP_IN_DST_TRANSITION.code() {
            // `handleInvalidTimeError` returns this one whatever the mode.
            return Err(EvalError::Conversion(error));
        }
        ctx.handle_truncate_error(error)?;
        return Ok(Datum::Null);
    }
    Ok(Datum::new_string_datum(sum.to_string()))
}

/// Go `addUnitToTime`. `None` is its overflow answer.
fn add_unit_to_time<TZ: TimeZone>(
    unit: &str,
    start: DateTime<TZ>,
    amount: f64,
) -> Result<Option<CoreTime>, EvalError> {
    // SECOND keeps the microseconds of the amount; every other unit rounds it.
    let truncated_micros = (amount * 1_000_000.0).trunc();
    let amount = amount.round();
    let zone = start.timezone();
    let wall = start.naive_local();
    let nanos_of = |time: NaiveDateTime| {
        let time = time.and_utc();
        time.timestamp() as f64 * 1e9 + f64::from(time.timestamp_subsec_nanos())
    };
    let bound = |year, month, day, hour, minute, second, micro| {
        let wall = NaiveDate::from_ymd_opt(year, month, day)
            .and_then(|date| date.and_hms_micro_opt(hour, minute, second, micro))
            .expect("a calendar time");
        nanos_of(go_date(&zone, wall))
    };
    // Go `validAddTime`: the sum must stay within MySQL's calendar.
    let valid_time = |nanos: f64| {
        let sum = nanos + nanos_of(start.naive_utc());
        sum >= bound(1, 1, 1, 0, 0, 0, 0) && sum <= bound(9999, 12, 31, 23, 59, 59, 999_999)
    };
    // Go `validAddMonth`.
    let valid_month = |months: f64| {
        let sum = months + f64::from(wall.year() * 12 + wall.month0() as i32);
        (12.0..=f64::from(9999 * 12 + 11)).contains(&sum)
    };
    // The product is an `int64` count of nanoseconds, which wraps past 292
    // years as `time.Duration` does.
    let add_clock = |count: f64, unit: i64| {
        start.naive_utc() + chrono::Duration::nanoseconds((count as i64).wrapping_mul(unit))
    };
    // `time.Time.AddDate`: a day past the month's end runs into the next one.
    let add_date = |months: i64, days: i64| {
        let total = i64::from(wall.year()) * 12 + i64::from(wall.month0()) + months;
        let first = NaiveDate::from_ymd_opt((total.div_euclid(12)) as i32, total.rem_euclid(12) as u32 + 1, 1)
            .expect("checked by valid_time and valid_month");
        let date = first + chrono::Duration::days(i64::from(wall.day()) - 1 + days);
        go_date(&zone, date.and_time(wall.time()))
    };
    let of = |seconds: f64| amount * seconds * 1e9;
    let sum = match unit {
        "MICROSECOND" => valid_time(amount * 1e3).then(|| add_clock(amount, 1_000)),
        "SECOND" => valid_time(truncated_micros * 1e3).then(|| add_clock(truncated_micros, 1_000)),
        "MINUTE" => valid_time(of(60.0)).then(|| add_clock(amount, 60_000_000_000)),
        "HOUR" => valid_time(of(3600.0)).then(|| add_clock(amount, 3_600_000_000_000)),
        "DAY" => valid_time(of(86_400.0)).then(|| add_date(0, amount as i64)),
        "WEEK" => valid_time(of(604_800.0)).then(|| add_date(0, 7 * amount as i64)),
        "MONTH" => valid_month(amount).then(|| {
            // Go `types.AddDate` keeps the last day of a shorter month.
            let total = wall.year() * 12 + wall.month0() as i32 + amount as i32;
            let last = tidb_datatype::get_last_day(total / 12, (total % 12 + 1) as u8);
            add_date(amount as i64, (i64::from(last) - i64::from(wall.day())).min(0))
        }),
        "QUARTER" => valid_month(amount * 3.0).then(|| add_date(3 * amount as i64, 0)),
        "YEAR" => valid_month(amount * 12.0).then(|| add_date(12 * amount as i64, 0)),
        _ => {
            return Err(EvalError::Conversion(
                types_errors::ERR_WRONG_VALUE.generate(tidb_datatype::types_errors::wrong_value_text("time", &unit)),
            ))
        }
    };
    Ok(sum.map(|sum| tidb_datatype::core_time_from_datetime(zone.from_utc_datetime(&sum))))
}

/// Go `time.Date`: the UTC time a wall clock names in `zone`. One that a
/// transition skips moves by the length of the gap.
fn go_date<TZ: TimeZone>(zone: &TZ, wall: NaiveDateTime) -> NaiveDateTime {
    let offset = |utc: &NaiveDateTime| {
        chrono::Duration::seconds(i64::from(
            zone.offset_from_utc_datetime(utc).fix().local_minus_utc(),
        ))
    };
    wall - offset(&(wall - offset(&wall)))
}

pub(super) fn timestamp(
    function: &ScalarFunction,
    ctx: &dyn Columns,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), EvalError> {
    let is_float = function.sig == crate::builtin::SigFields::Timestamp { is_float: true };
    let (arg, domain) = timestamp_source(&function.args[0], is_float);
    let first = vec_eval::read_argument(arg, domain, ctx, input)?;
    let second = function
        .args
        .get(1)
        .map(|arg| vec_eval::read_argument(arg, EvalType::String, ctx, input))
        .transpose()?;
    let first = first.cells();
    let second = second.as_ref().map(|arg| arg.cells());
    let zone = ctx.time_zone();
    let flags = ctx.type_flags();
    result.resize_time(input.num_rows(), false);
    result.with_fixed_cells_mut(|output, bitmap| {
        for (row, output) in output.iter_mut().enumerate() {
            let convert = || -> Result<Option<Time>, EvalError> {
                let Some(first) = first.bytes(row) else {
                    return Ok(None);
                };
                let delta = match &second {
                    Some(second) => match second.bytes(row) {
                        Some(second) => Some(second),
                        None => return Ok(None),
                    },
                    None => None,
                };
                let Some(time) = parse_timestamp(first, domain, is_float, flags, &zone, ctx)?
                else {
                    return Ok(None);
                };
                let Some(delta) = delta else {
                    return Ok(Some(time));
                };
                add_clock_text(time, delta, ctx)
            };
            if let Some(time) = convert()? {
                *output = time.go_raw().to_ne_bytes();
            } else {
                bitmap[row / 8] &= !(1 << (row % 8));
            }
        }
        Ok(())
    })
}

/// Skip only casts whose full source representation fits in the string.
fn timestamp_source(arg: &Expression, is_float: bool) -> (&Expression, EvalType) {
    if let Expression::ScalarFunction(cast) = arg {
        if let Kernel::Cast {
            source,
            target: EvalType::String,
            in_union: false,
        } = cast.pb_builtin.kernel
        {
            let input = &cast.args[0];
            let field = input.static_type().expect("typed TIMESTAMP cast input");
            let target = cast.get_static_type().expect("typed TIMESTAMP cast");
            if target.code() == FieldTypeCode::String && target.is_binary_string() {
                return (arg, EvalType::String);
            }
            let width = match (source, field.code()) {
                (EvalType::Datetime, FieldTypeCode::Datetime) if !is_float => 26,
                (EvalType::Int, FieldTypeCode::LongLong) if is_float && !field.is_unsigned() => 20,
                _ => return (arg, EvalType::String),
            };
            let length = target.flen();
            if length < 0 || length >= width {
                return (input, source);
            }
        }
    }
    (arg, EvalType::String)
}

fn parse_timestamp(
    bytes: &[u8],
    domain: EvalType,
    is_float: bool,
    flags: ConversionFlags,
    zone: &SessionTimeZone,
    ctx: &dyn Columns,
) -> Result<Option<Time>, EvalError> {
    let text = match domain {
        EvalType::Datetime => {
            let time = Time::from_go_raw_like_go(u64::from_ne_bytes(
                bytes.try_into().expect("DATETIME cell width"),
            ));
            if time.kind() == TimeType::DateTime
                && time.core_time().microsecond() <= 999_999
                && time
                    .validate(
                        flags.ignore_zero_in_date_err(),
                        flags.ignore_invalid_date_err(),
                        zone,
                    )
                    .is_ok()
            {
                let core = time.core_time();
                let precision = 10_u32.pow(6 - u32::from(time.fsp()));
                let micros = core.microsecond() / precision * precision;
                if micros == core.microsecond() {
                    return Ok(Some(time));
                }
                let core = CoreTime::from_date(
                    core.year() as u16,
                    core.month(),
                    core.day(),
                    core.hour(),
                    core.minute(),
                    core.second(),
                    micros,
                );
                return Ok(Time::new(core, TimeType::DateTime, i64::from(time.fsp())).ok());
            }
            std::borrow::Cow::Owned(time.to_string())
        }
        EvalType::Int => {
            let value = i64::from_ne_bytes(bytes.try_into().expect("BIGINT cell width"));
            if let Ok(parsed) = tidb_datatype::parse_time_from_num(
                value,
                TimeType::DateTime,
                0,
                flags.ignore_zero_in_date_err(),
                flags.ignore_invalid_date_err(),
                flags.ignore_zero_date_err(),
                zone,
            ) {
                return Ok(Some(parsed.time));
            }
            std::borrow::Cow::Owned(value.to_string())
        }
        _ => String::from_utf8_lossy(bytes),
    };
    let fsp = i64::from(tidb_datatype::get_fsp(&text));
    match tidb_datatype::parse_time_with_flags(
        &text,
        TimeType::DateTime,
        fsp,
        is_float,
        flags,
        zone,
    ) {
        Ok(parsed) => {
            if parsed.truncated {
                ctx.append_go_warning(
                    &types_errors::ERR_TRUNCATED_WRONG_VAL,
                    &tidb_datatype::types_errors::truncated_wrong_value_text("datetime", &text),
                );
            }
            Ok(Some(parsed.time))
        }
        Err(TimeError::Syntax(error)) => Err(EvalError::Raw(error)),
        Err(_) => {
            ctx.handle_truncate_error(text::datetime_parse_error(
                &text, fsp, is_float, flags, zone,
            ))?;
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        column::Column as ExpressionColumn, evaluator::EvaluatorSuite,
        new_function::new_function_base, NoColumns,
    };
    use tidb_datatype::FieldType;

    fn run(name: &str, fields: &[FieldType], input: &mut Chunk, output_type: FieldType) -> Chunk {
        let args = fields
            .iter()
            .enumerate()
            .map(|(index, field)| {
                let mut column = ExpressionColumn::new(index as i64 + 1, field.clone());
                column.index = index as i64;
                Expression::Column(column)
            })
            .collect();
        let function = new_function_base(&NoColumns, name, output_type.clone(), args).unwrap();
        let mut output = Chunk::new_chunk_with_capacity(&[output_type], input.num_rows());
        EvaluatorSuite::new(vec![function], false)
            .run(&NoColumns, input, &mut output)
            .unwrap();
        output
    }

    #[test]
    fn date_arithmetic_keeps_go_zero_calendar_with_nonzero_clock() {
        let mut duration = FieldType::new(FieldTypeCode::Duration);
        duration.set_decimal(6);
        let fields = [FieldType::new(FieldTypeCode::Date), duration];
        let mut input = Chunk::new_chunk_with_capacity(&fields, 1);
        let date = CoreTime::from_date(1, 1, 1, 0, 0, 0, 0);
        input.append_time(0, Time::new(date, TimeType::Date, 0).unwrap());
        input.append_duration(1, MySqlDuration::from_raw_parts(-1_000, 6));
        let output = run(
            "addtime",
            &fields,
            &mut input,
            FieldType::new(FieldTypeCode::VarString),
        );
        assert_eq!(output.column(0).get_raw(0), b"0000-00-00 23:59:59.999999");
    }

    #[test]
    fn timestamp_accepts_numeric_zero_without_losing_packed_metadata() {
        let fields = [FieldType::new(FieldTypeCode::LongLong)];
        let mut input = Chunk::new_chunk_with_capacity(&fields, 2);
        input.append_int64(0, 0);
        input.append_null(0);
        input.set_sel(Some(vec![1, 0, 0]));
        let output = run(
            "timestamp",
            &fields,
            &mut input,
            FieldType::new(FieldTypeCode::Datetime),
        );
        let result = output.column(0);
        assert!(result.is_null(0));
        assert!(!result.is_null(1));
        assert_eq!(result.get_raw(1), [0; 8]);
        assert_eq!(result.get_raw(2), [0; 8]);
    }

    #[test]
    fn timestamp_keeps_the_go_numeric_zero_policy_in_strict_mode() {
        struct Strict;
        impl Columns for Strict {
            fn get(&self, _: &[tidb_ast::Name]) -> Option<tidb_datatype::Datum> {
                None
            }

            fn truncate_level(&self) -> crate::ErrorLevel {
                crate::ErrorLevel::Error
            }
        }
        let error = parse_timestamp(
            &0_i64.to_ne_bytes(),
            EvalType::Int,
            true,
            tidb_datatype::STRICT_FLAGS,
            SessionTimeZone::utc_ref(),
            &Strict,
        )
        .unwrap_err()
        .to_sql_error();
        assert_eq!(error.code, 1292);
        assert_eq!(error.message, "Incorrect datetime value: '0'");
    }

    #[test]
    fn timestamp_preserves_explicit_string_casts_with_distinct_conversion_rules() {
        let column = |code| Expression::Column(ExpressionColumn::new(1, FieldType::new(code)));
        let mut binary = FieldType::new(FieldTypeCode::String);
        binary.set_charset_name("binary");
        binary.set_collation_name("binary");
        binary.set_flen(32);
        let padded = crate::builtin_cast::build_cast_function(
            &crate::builtin::UnfoldedBuildContext,
            column(FieldTypeCode::Datetime),
            binary,
        )
        .unwrap();
        let mut string = FieldType::new(FieldTypeCode::VarString);
        string.set_flen(32);
        let explicit_text = crate::builtin_cast::build_cast_function(
            &crate::builtin::UnfoldedBuildContext,
            column(FieldTypeCode::LongLong),
            string,
        )
        .unwrap();
        assert_eq!(timestamp_source(&padded, false).1, EvalType::String);
        assert_eq!(timestamp_source(&explicit_text, false).1, EvalType::String);
    }

    #[test]
    fn timestamp_of_datetime_matches_the_source_string_precision() {
        let mut datetime = FieldType::new(FieldTypeCode::Datetime);
        datetime.set_decimal(2);
        let fields = [datetime.clone()];
        let mut input = Chunk::new_chunk_with_capacity(&fields, 1);
        let core = CoreTime::from_date(2024, 2, 29, 0, 0, 0, 123_456);
        input.append_time(0, Time::new(core, TimeType::DateTime, 2).unwrap());
        let output = run("timestamp", &fields, &mut input, datetime);
        let time = output.column(0).get_time(0);
        assert_eq!(time.fsp(), 2);
        assert_eq!(time.core_time().microsecond(), 120_000);
    }
}
