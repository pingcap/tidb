// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

//! Go `baseDateArithmetical.vecGetInterval*` / `vecGetDate*` and ADD/SUB kernels.

use super::{ScalarFunction, vec_eval};
use crate::{Columns, EvalError};
use std::fmt::Write;
use tidb_chunk::{chunk::Chunk, column::Column, row::Row};
use tidb_datatype::{Datum, EvalType, FieldType, Time, TimeType};

/// Go `builtinAddSubDate{AsString,DatetimeAny,DurationAny}Sig.eval*`: the date
/// is read, then the interval, then the operation runs.
pub(in crate::scalar_function) fn eval_row(
    function: &ScalarFunction,
    unit: &str,
    subtract: bool,
    ctx: &dyn Columns,
    row: Row<'_>,
) -> Result<Datum, EvalError> {
    let date_field = function.args[0].static_type().expect("date input type");
    let value = super::super::eval_numeric_row(&function.args[0], ctx, row, date_field.eval_type())?;
    let date = date(unit, value, ctx)?;
    if date.is_null() {
        return Ok(Datum::Null);
    }
    // Only the row body of `builtinAddSubDateAsStringSig` checks this.
    let as_string = function.get_static_type().is_some_and(|field| field.eval_type() == EvalType::String);
    if let Datum::Time(time) = &date {
        if as_string && time.invalid_zero() {
            crate::expression_errors::handle_truncate(
                ctx,
                &tidb_datatype::types_errors::wrong_value_text("datetime", time),
            )?;
            return Ok(Datum::Null);
        }
    }
    let amount_field = function.args[1].static_type().expect("interval type");
    let mut amount = super::super::eval_numeric_row(&function.args[1], ctx, row, amount_field.eval_type())?;
    if amount_field.is_unsigned() {
        if let Datum::Int(bits) = amount {
            amount = Datum::UInt(bits as u64);
        }
    }
    let interval = interval(unit, amount, amount_field.decimal(), ctx)?;
    operation(function, unit, subtract, date, interval, ctx)
}

/// Go `builtinAddSubDate{AsString,DatetimeAny,DurationAny}Sig.vecEval*`.
pub(super) fn eval(
    function: &ScalarFunction,
    subtract: bool,
    ctx: &dyn Columns,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), EvalError> {
    let unit = {
        super::super::eval_numeric_row(&function.args[2], ctx, Row::empty(), EvalType::String)?
    };
    let target = function
        .get_static_type()
        .expect("date arithmetic type")
        .eval_type();
    let Some(unit) = crate::arg_eval_type::eval_string(&unit)? else {
        crate::chunk_executor::allocate(target, input.num_rows(), result);
        for row in 0..input.num_rows() {
            vec_eval::put(result, row, target, &Datum::Null)?;
        }
        return Ok(());
    };
    let unit = tidb_goruntime::GoString::from_bytes(unit).to_utf8_lossy_go();
    let amount_field = function.args[1].static_type().expect("interval type");
    let date_field = function.args[0].static_type().expect("date input type");
    let domain = date_field.eval_type();
    if amount_field.eval_type() == EvalType::Int
        && matches!(domain, EvalType::Datetime | EvalType::Timestamp)
        && matches!(target, EvalType::Datetime | EvalType::Timestamp)
    {
        return datetime_integer(
            function,
            subtract,
            &unit,
            domain,
            amount_field,
            ctx,
            input,
            result,
        );
    }
    let amounts = vec_eval::argument(&function.args[1], amount_field.eval_type(), ctx, input)?;
    let mut intervals = Column::default();
    intervals.reserve_string(input.num_rows());
    for row in 0..input.num_rows() {
        let mut amount =
            vec_eval::value(&amounts, row, amount_field.eval_type(), Some(amount_field));
        // Go's decimal single-unit amendment explicitly reads EvalDecimal again.
        if amount_field.eval_type() == EvalType::Decimal
            && !amount.is_null()
            && !crate::time_fn::calendar::is_composite_unit(&unit)
            && !unit.eq_ignore_ascii_case("SECOND")
        {
            amount = super::super::eval_numeric_row(
                &function.args[1],
                ctx,
                input.get_row(row),
                EvalType::Decimal,
            )?;
        }
        let interval = interval(&unit, amount, amount_field.decimal(), ctx)?;
        vec_eval::put(&mut intervals, row, EvalType::String, &interval)?;
    }
    let reuse = matches!(domain, EvalType::Datetime | EvalType::Timestamp)
        || (domain == EvalType::Duration && target == EvalType::Duration);
    let mut dates = Column::default();
    if reuse {
        // Go `vecGetDateFromDatetime` / the duration kernel: `result.Resize
        // {Time,GoDuration}(n, false)` before the date column is copied in.
        crate::chunk_executor::allocate(domain, input.num_rows(), result);
    }
    vec_eval::eval_into(
        &function.args[0],
        domain,
        ctx,
        input,
        if reuse { &mut *result } else { &mut dates },
    )?;
    if !reuse {
        crate::chunk_executor::allocate(target, input.num_rows(), result);
    }
    // Date parsing is a complete column step before any date arithmetic.
    let mut parsed = Vec::with_capacity(input.num_rows());
    for row in 0..input.num_rows() {
        let value = vec_eval::value(
            if reuse { &*result } else { &dates },
            row,
            domain,
            Some(date_field),
        );
        parsed.push(date(&unit, value, ctx)?);
    }
    for (row, date) in parsed.into_iter().enumerate() {
        let amount = vec_eval::value(&intervals, row, EvalType::String, None);
        let value = operation(function, &unit, subtract, date, amount, ctx)?;
        vec_eval::put(result, row, target, &value)?;
    }
    Ok(())
}

/// Go reads the interval argument before writing the date argument into result.
fn datetime_integer(
    function: &ScalarFunction,
    subtract: bool,
    unit: &str,
    domain: EvalType,
    amount_field: &FieldType,
    ctx: &dyn Columns,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), EvalError> {
    let amounts = vec_eval::read_argument(&function.args[1], EvalType::Int, ctx, input)?;
    crate::chunk_executor::allocate(domain, input.num_rows(), result);
    vec_eval::eval_into(&function.args[0], domain, ctx, input, result)?;
    let amounts = amounts.cells();
    let clock = tidb_datatype::is_clock_unit(unit);
    let unsigned = amount_field.is_unsigned();
    let fsp = function
        .get_static_type()
        .expect("date result type")
        .decimal();
    let mut interval = String::with_capacity(20);
    result.with_fixed_cells_mut::<8, _>(|cells, bitmap| {
        for (row, cell) in cells.iter_mut().enumerate() {
            let present = &mut bitmap[row / 8];
            let bit = 1 << (row % 8);
            if *present & bit == 0 {
                continue;
            }
            let Some(amount) = amounts.int64(row) else {
                *present &= !bit;
                continue;
            };
            interval.clear();
            if unsigned {
                write!(&mut interval, "{}", amount as u64).expect("format interval into String");
            } else {
                write!(&mut interval, "{amount}").expect("format interval into String");
            }
            let mut time = Time::from_go_raw(u64::from_ne_bytes(*cell))
                .expect("chunk Time cell holds a valid packed types.Time");
            if clock || time.kind() == TimeType::Timestamp {
                time.set_kind(TimeType::DateTime);
            }
            if let Some(time) = shift_time(time, unit, subtract, &interval, fsp, ctx)? {
                *cell = time.go_raw().to_ne_bytes();
            } else {
                *present &= !bit;
            }
        }
        Ok(())
    })
}

/// Go `intervalReformatString`, `intervalDecimalToString`, and numeric formatting.
fn interval(unit: &str, value: Datum, decimal: i64, ctx: &dyn Columns) -> Result<Datum, EvalError> {
    let text = match value {
        Datum::Null => return Ok(Datum::Null),
        Datum::Int(value) => value.to_string(),
        Datum::UInt(value) => value.to_string(),
        Datum::Real(value) => tidb_go_strconv::format_float(
            value,
            b'f',
            i32::try_from(decimal).unwrap_or(-1),
            64,
        ),
        Datum::Decimal(value) if crate::time_fn::calendar::is_composite_unit(unit) => {
            crate::time_fn::calendar::format_decimal_composite_interval(unit, &value)
        }
        Datum::Decimal(value) if unit.eq_ignore_ascii_case("SECOND") => value.to_string(),
        Datum::Decimal(value) => {
            let rounded = value.round_to_i64();
            if rounded.is_none() {
                crate::expression_errors::handle_truncate(
                    ctx,
                    &tidb_datatype::types_errors::truncated_wrong_value_text("DECIMAL", &value),
                )?;
            }
            rounded
                .unwrap_or_else(|| value.round_to_i64_saturating())
                .to_string()
        }
        value => {
            let text = tidb_goruntime::GoString::from_bytes(
                crate::arg_eval_type::eval_string(&value)?.expect("non-null interval"),
            )
            .to_utf8_lossy_go();
            if crate::time_fn::calendar::is_composite_unit(unit) {
                text
            } else if unit.eq_ignore_ascii_case("SECOND") {
                let (decimal, error) = tidb_datatype::MyDecimal::from_string(text.as_bytes());
                if error.is_some() {
                    crate::expression_errors::handle_truncate(
                        ctx,
                        &tidb_datatype::types_errors::truncated_wrong_value_text("DECIMAL", &text),
                    )?;
                }
                String::from_utf8_lossy(&decimal.to_string_bytes()).into_owned()
            } else {
                let text = text.trim();
                let bytes = text.as_bytes();
                let start = usize::from(bytes.first().is_some_and(|b| matches!(b, b'+' | b'-')));
                let digits = bytes[start..]
                    .iter()
                    .take_while(|b| b.is_ascii_digit())
                    .count();
                let integer = if digits == 0 {
                    "0"
                } else {
                    &text[..start + digits]
                };
                if integer != text {
                    crate::expression_errors::handle_truncate(
                        ctx,
                        &tidb_datatype::types_errors::truncated_wrong_value_text("DECIMAL", &text),
                    )?;
                }
                integer.to_owned()
            }
        }
    };
    Ok(Datum::new_string_datum(text))
}

/// Go `vecGetDateFrom{Int,Real,Decimal,String,Datetime}` before `timeOp`.
fn date(unit: &str, value: Datum, ctx: &dyn Columns) -> Result<Datum, EvalError> {
    if value.is_null() || matches!(value, Datum::Duration(_)) {
        return Ok(value);
    }
    let zone = ctx.time_zone();
    let zero = ctx.type_flags().ignore_zero_in_date_err();
    let invalid = ctx.type_flags().ignore_invalid_date_err();
    let clock = tidb_datatype::is_clock_unit(unit);
    let result = match &value {
        Datum::Time(time) => Ok(*time),
        Datum::Int(number) => tidb_datatype::parse_time_from_int64(*number, zero, invalid, &zone),
        Datum::UInt(number) => {
            tidb_datatype::parse_time_from_int64(*number as i64, zero, invalid, &zone)
        }
        Datum::Real(number) => {
            tidb_datatype::parse_time_from_float64(*number, zero, invalid, &zone)
        }
        Datum::Decimal(number) => {
            tidb_datatype::parse_time_from_decimal(number, zero, invalid, &zone)
        }
        value => {
            let text = crate::arg_eval_type::eval_string(value)?.expect("date string");
            let kind = if !clock && tidb_datatype::is_date_format(&text) {
                TimeType::Date
            } else {
                TimeType::DateTime
            };
            tidb_datatype::parse_time(&text, kind, 6, false, zero, invalid, &zone)
                .map(|parsed| parsed.time)
        }
    };
    let mut time = match result {
        Ok(time) => time,
        Err(tidb_datatype::TimeError::Syntax(message)) => return Err(EvalError::Raw(message)),
        Err(_) => {
            let wrong_number = |number: i64| {
                tidb_datatype::parse_time_num_error_text(
                    number,
                    TimeType::DateTime,
                    ctx.type_flags(),
                    &zone,
                )
            };
            let message = match &value {
                Datum::Int(number) => wrong_number(*number),
                Datum::UInt(number) => wrong_number(*number as i64),
                Datum::Real(number) => wrong_number(*number as i64),
                Datum::Decimal(number) => {
                    let text = number.to_string();
                    let integer = text.split('.').next().unwrap_or("");
                    match integer.parse() {
                        Ok(integer) => wrong_number(integer),
                        // Go `ParseTimeFromDecimal` returns the error of
                        // `MyDecimal.ToInt` as it is.
                        Err(_) => {
                            return Err(crate::constant::constant_decimal_error(
                                tidb_datatype::DecimalError::Overflow,
                            ))
                        }
                    }
                }
                _ => {
                    let text = crate::arg_eval_type::eval_string(&value)?.expect("date string");
                    crate::cast::report_datetime_truncation(&text, false, ctx);
                    tidb_datatype::parse_time_error_text(
                        &text,
                        TimeType::DateTime,
                        6,
                        false,
                        ctx.type_flags(),
                        &zone,
                    )
                }
            };
            crate::expression_errors::handle_truncate(ctx, &message)?;
            return Ok(Datum::Null);
        }
    };
    if matches!(value, Datum::String(_) | Datum::Bytes(_))
        && ctx.date_modes().no_zero_date
        && (time.core_time().year() == 0 || time.invalid_zero())
    {
        crate::expression_errors::handle_truncate(
            ctx,
            &tidb_datatype::types_errors::wrong_value_text("datetime", value.sql_string().unwrap_or_default()),
        )?;
        return Ok(Datum::Null);
    }
    if clock || time.kind() == TimeType::Timestamp {
        time.set_kind(TimeType::DateTime);
    }
    Ok(Datum::Time(time))
}

/// Go `baseDateArithmetical.add`, `sub`, `addDate`, and `opDuration`.
fn operation(
    function: &ScalarFunction,
    unit: &str,
    subtract: bool,
    mut date: Datum,
    amount: Datum,
    ctx: &dyn Columns,
) -> Result<Datum, EvalError> {
    if date.is_null() || amount.is_null() {
        return Ok(Datum::Null);
    }
    let field = function.get_static_type().expect("date result type");
    let interval = amount
        .sql_string()
        .map_err(|_| EvalError::Unsupported("interval string"))?;
    if field.eval_type() == EvalType::Duration {
        let Datum::Duration(duration) = date else {
            unreachable!("duration signature");
        };
        let interval_value = match tidb_datatype::extract_duration_value(unit, &interval) {
            Ok(value) => value,
            Err(tidb_datatype::TimeError::OutOfRange(_)) => {
                return crate::time_fn::calendar::field_overflow("time", ctx);
            }
            Err(tidb_datatype::TimeError::Truncated) => {
                truncated(&interval, ctx)?;
                return Ok(Datum::Null);
            }
            Err(_) => {
                crate::expression_errors::handle_truncate(
                    ctx,
                    &tidb_datatype::types_errors::wrong_value_text("datetime", &interval),
                )?;
                return Ok(Datum::Null);
            }
        };
        let value = if subtract {
            duration.checked_sub(interval_value)
        } else {
            duration.checked_add(interval_value)
        }
        .map_err(|_| EvalError::IntOverflow)?;
        return Ok(Datum::Duration(
            tidb_datatype::MySqlDuration::from_raw_parts(value.nanoseconds(), field.decimal()),
        ));
    }
    if let Datum::Duration(duration) = date {
        // Go `Duration.ConvertToTime`: today by the clock, whatever
        // `@@timestamp` says.
        let today = chrono::Utc::now().with_timezone(&ctx.time_zone());
        let flags = ctx.type_flags();
        date = duration
            .convert_to_time(
                today,
                TimeType::DateTime,
                flags.ignore_zero_in_date_err(),
                flags.ignore_invalid_date_err(),
            )
            .map(Datum::Time)
            .map_err(|error| EvalError::Raw(error.to_string()))?;
    }
    let Datum::Time(time) = date else {
        return Ok(Datum::Null);
    };
    let Some(mut time) = shift_time(time, unit, subtract, &interval, field.decimal(), ctx)? else {
        return Ok(Datum::Null);
    };
    if field.eval_type() == EvalType::String {
        time.set_fsp(if time.core_time().microsecond() == 0 {
            0
        } else {
            6
        })
        .expect("valid fsp");
        Ok(Datum::new_string_datum(time.to_string()))
    } else {
        Ok(Datum::Time(time))
    }
}

fn shift_time(
    mut time: Time,
    unit: &str,
    subtract: bool,
    interval: &str,
    fsp: i64,
    ctx: &dyn Columns,
) -> Result<Option<Time>, EvalError> {
    let parts = tidb_datatype::parse_duration_value(unit, interval)
        .map_err(|error| EvalError::Raw(error.to_string()))?;
    // Once the error is a warning, Go goes on with the value beside it.
    if parts.invalid {
        crate::expression_errors::handle_truncate(
            ctx,
            &tidb_datatype::types_errors::wrong_value_text("datetime", &interval),
        )?;
    }
    if parts.truncated {
        truncated(interval, ctx)?;
    }
    let base = match time.go_time(&chrono::Utc) {
        Ok(base) => base,
        Err(_) => {
            crate::expression_errors::handle_truncate(
                ctx,
                &tidb_datatype::types_errors::wrong_value_text("time", time.core_time()),
            )?;
            return Ok(None);
        }
    };
    let sign: i64 = if subtract { -1 } else { 1 };
    let nanos = parts.nanoseconds.wrapping_mul(sign);
    let Some(shifted) = base.checked_add_signed(chrono::Duration::nanoseconds(nanos)) else {
        return overflow(ctx);
    };
    let core = tidb_datatype::core_time_from_datetime(shifted);
    let core = match core.add_date(
        parts.years.wrapping_mul(sign),
        parts.months.wrapping_mul(sign),
        parts.days.wrapping_mul(sign),
    ) {
        Ok(core) => core,
        Err(_) => return overflow(ctx),
    };
    let core = if core.year() == 0 {
        tidb_datatype::CoreTime::from_date(
            0,
            0,
            0,
            core.hour(),
            core.minute(),
            core.second(),
            core.microsecond(),
        )
    } else {
        core
    };
    time.set_core_time(core);
    time.set_fsp(fsp)
        .map_err(|error| EvalError::Raw(error.to_string()))?;
    Ok(Some(time))
}

/// Go `handleInvalidTimeError(ErrTruncatedWrongVal(format))`: an interval
/// amount with a fraction its unit drops.
fn truncated(interval: &str, ctx: &dyn Columns) -> Result<(), EvalError> {
    let error = tidb_datatype::types_errors::ERR_TRUNCATED_WRONG_VAL
        .gen_with_stack_by_args(&[tidb_mysql::errors::FormatArg::from(interval)]);
    crate::expression_errors::handle_truncate(ctx, error.message())
}

/// Go `handleInvalidTimeError(ErrDatetimeFunctionOverflow("datetime"))`.
fn overflow(ctx: &dyn Columns) -> Result<Option<Time>, EvalError> {
    crate::time_fn::calendar::date_arithmetic_overflow(ctx).map(|_| None)
}
