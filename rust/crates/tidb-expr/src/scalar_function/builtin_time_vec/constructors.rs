// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.

use super::{vec_eval, ScalarFunction};
use crate::arg_eval_type::eval_time;
use crate::eval_error_sql::EvalErrorSql as _;
use crate::expression::Expression;
use crate::{time_fn, Columns, Decimal, EvalError};
use tidb_chunk::{chunk::Chunk, column::Column};
use tidb_datatype::{Datum, EvalType, FieldTypeCode, MyDecimal, RoundMode, Time};
use tidb_proto::tipb::ScalarFuncSig;

pub(super) fn from_days(
    function: &ScalarFunction,
    ctx: &dyn Columns,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), EvalError> {
    vec_eval::with_argument_column(
        &function.args[0],
        EvalType::Int,
        ctx,
        input,
        |column, selection| {
            let cells = column.raw_cells();
            let values = cells.fixed_cells::<8>();
            let convert = |row| {
                (!cells.is_null(row)).then(|| {
                    let day = i64::from_ne_bytes(values[row]);
                    // Go's vector signature accepts the whole TimeFromDays
                    // interval, including the narrow band in year 10000.
                    tidb_datatype::time_from_days(day).go_raw() as i64
                })
            };
            if let Some(selection) = selection {
                result.write_int64_rows(selection.iter().copied().map(convert));
            } else {
                result.write_int64_rows((0..column.rows()).map(convert));
            }
        },
    )
}

pub(super) fn makedate(
    function: &ScalarFunction,
    ctx: &dyn Columns,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), EvalError> {
    binary_int(function, ctx, input, result, |year, day| {
        Ok(time_fn::makedate_int(year, day).map(|time| time.go_raw().to_ne_bytes()))
    })
}

pub(super) fn unix_timestamp(
    function: &ScalarFunction,
    ctx: &dyn Columns,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), EvalError> {
    let zone = ctx.time_zone();
    let first = &function.args[0];
    // A DATETIME argument is a DATETIME, DATE or TIMESTAMP expression.
    let domain = first
        .static_type()
        .expect("typed temporal argument")
        .eval_type();
    // A DECIMAL widened for a DOUBLE context asks for more than six digits.
    let fsp = function
        .get_static_type()
        .expect("UNIX_TIMESTAMP type")
        .decimal() as u32;
    let integer_result = function.pb_code() == ScalarFuncSig::UnixTimestampInt;
    let decoded = vec_eval::with_argument_column(
        first,
        domain,
        ctx,
        input,
        |column, selection| {
            let cells = column.raw_cells();
            let values = cells.fixed_cells::<8>();
            let micros = |row| {
                let core = Time::from_go_raw_like_go(u64::from_ne_bytes(values[row])).core_time();
                time_fn::session_tz::unix_micros(core, &zone, integer_result)
            };
            if integer_result {
                let convert = |row| (!cells.is_null(row)).then(|| micros(row) / 1_000_000);
                if let Some(selection) = selection {
                    result.write_int64_rows(selection.iter().copied().map(convert));
                } else {
                    result.write_int64_rows((0..column.rows()).map(convert));
                }
            } else {
                let divisor = 10_i64.pow(6_u32.saturating_sub(fsp));
                result.resize_decimal(input.num_rows(), false);
                result.with_fixed_cells_mut(|output, bitmap| {
                    for (row, output) in output.iter_mut().enumerate() {
                        let source = selection.map_or(row, |selection| selection[row]);
                        if cells.is_null(source) {
                            bitmap[row / 8] &= !(1 << (row % 8));
                        } else {
                            let micros = micros(source);
                            if micros != 0 {
                                let mut decimal = if fsp <= 6 && micros % divisor == 0 {
                                    MyDecimal::from_scaled_i128(
                                        i128::from(micros / divisor),
                                        fsp,
                                        fsp,
                                    )
                                } else {
                                    MyDecimal::from_scaled_i128(i128::from(micros), 6, 6)
                                }
                                .expect("valid Unix timestamp fits MyDecimal");
                                // Shift discards trailing zeroes before Go's Round.
                                // When truncating significant digits, Round also
                                // updates the packed integer digit count.
                                if fsp > 6 || micros % divisor != 0 {
                                    let error =
                                        decimal.round_in_place(fsp as i32, RoundMode::Truncate);
                                    debug_assert!(error.is_none());
                                }
                                *output = decimal.to_raw_bytes();
                            }
                        }
                    }
                });
            }
        },
    );
    // Go falls back to scalar evaluation only when the first argument fails.
    decoded.or_else(|_| super::super::builtin_control_vec::fallback(function, ctx, input, result))
}

/// Go `builtinUnixTimestampIntSig.evalInt` / `builtinUnixTimestampDecSig
/// .evalDecimal`: an argument that fails to become a time does not fail the
/// statement. The integer signature answers 0 for a wrong time value.
pub(in crate::scalar_function) fn unix_timestamp_row(
    function: &ScalarFunction,
    ctx: &dyn Columns,
    row: tidb_chunk::row::Row<'_>,
) -> Result<Datum, EvalError> {
    let integer_result = function.pb_code() == ScalarFuncSig::UnixTimestampInt;
    // Go `builtinCastVectorFloat32AsUnsupportedSig.evalTime` fails without the
    // NULL flag, which `builtinUnixTimestampDecSig` turns into a bare zero.
    if let Expression::ScalarFunction(cast) = &function.args[0] {
        let vector = |arg: &Expression| {
            arg.static_type().is_some_and(|tp| tp.code() == FieldTypeCode::VectorFloat32)
        };
        if cast.args.first().is_some_and(vector) {
            return Ok(Datum::Decimal(Decimal::from_int(0)));
        }
    }
    let time = match function.args[0].eval_arg(ctx, row).and_then(|value| eval_time(&value)) {
        Ok(Some(time)) => time,
        // `types.ErrWrongValue`.
        Err(error) if integer_result && error.to_sql_error().code == 1292 => {
            return Ok(Datum::Int(0));
        }
        Ok(None) | Err(_) => return Ok(Datum::Null),
    };
    let micros =
        time_fn::session_tz::unix_micros(time.core_time(), &ctx.time_zone(), integer_result);
    let fsp = function
        .get_static_type()
        .expect("UNIX_TIMESTAMP type")
        .decimal();
    Ok(time_fn::session_tz::unix_result(micros, fsp as usize))
}

pub(super) fn period(
    function: &ScalarFunction,
    ctx: &dyn Columns,
    input: &Chunk,
    result: &mut Column,
) -> Result<(), EvalError> {
    if function.pb_code() == ScalarFuncSig::PeriodAdd
        || function.func_name.lowercase() == "period_add"
    {
        binary_int(function, ctx, input, result, |left, right| {
            time_fn::period_add_int(left, right).map(|value| Some(value.to_ne_bytes()))
        })
    } else {
        binary_int(function, ctx, input, result, |left, right| {
            time_fn::period_diff_int(left, right).map(|value| Some(value.to_ne_bytes()))
        })
    }
}

fn binary_int(
    function: &ScalarFunction,
    ctx: &dyn Columns,
    input: &Chunk,
    result: &mut Column,
    map: impl Fn(i64, i64) -> Result<Option<[u8; 8]>, EvalError>,
) -> Result<(), EvalError> {
    vec_eval::with_argument_pair(
        &function.args[0],
        &function.args[1],
        EvalType::Int,
        ctx,
        input,
        |left, right| vec_eval::write_fixed_pair(left, right, result, input.num_rows(), map),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        column::Column as ExpressionColumn, evaluator::EvaluatorSuite,
        new_function::new_function_base, NoColumns,
    };
    use tidb_datatype::SessionTimeZone;
    use tidb_datatype::{CoreTime, FieldType, TimeType};

    #[test]
    fn from_days_preserves_go_vector_year_10000() {
        let integer = FieldType::new(FieldTypeCode::LongLong);
        let date = FieldType::new(FieldTypeCode::Date);
        let mut input = Chunk::new_chunk_with_capacity(std::slice::from_ref(&integer), 3);
        input.append_int64(0, 3_652_425);
        input.append_int64(0, 3_652_500);
        input.append_null(0);
        input.set_sel(Some(vec![2, 0, 1, 0]));
        let mut arg = ExpressionColumn::new(1, integer);
        arg.index = 0;
        let expr = new_function_base(
            &NoColumns,
            "from_days",
            date.clone(),
            vec![Expression::Column(arg)],
        )
        .unwrap();
        let mut output = Chunk::new_chunk_with_capacity(&[date], 4);
        EvaluatorSuite::new(vec![expr], false)
            .run(&NoColumns, &mut input, &mut output)
            .unwrap();
        let result = output.column(0);
        assert!(result.is_null(0));
        let date = CoreTime::from_date(10_000, 1, 1, 0, 0, 0, 0);
        assert_eq!(result.get_time(1).core_time(), date);
        assert_eq!(result.get_time(2).core_time(), CoreTime::default());
        assert_eq!(result.get_time(3).core_time(), date);
    }

    #[test]
    fn unix_timestamp_decimal_packs_go_zero_and_applies_fixed_offset() {
        struct FixedOffset;
        impl Columns for FixedOffset {
            fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
                None
            }

            fn time_zone(&self) -> SessionTimeZone {
                SessionTimeZone::Fixed {
                    name: "+05:30".into(),
                    offset_secs: 19_800,
                }
            }
        }

        for (fsp, coefficient, digits_int) in [(6, 1_123_456, 1), (3, 1_123, 2)] {
            let mut datetime = FieldType::new(FieldTypeCode::Datetime);
            datetime.set_decimal(fsp);
            let decimal = FieldType::new(FieldTypeCode::NewDecimal);
            let mut input = Chunk::new_chunk_with_capacity(std::slice::from_ref(&datetime), 3);
            for second in [0, 1] {
                let core = CoreTime::from_date(1970, 1, 1, 5, 30, second, 123_456);
                input.append_time(0, Time::new(core, TimeType::DateTime, fsp).unwrap());
            }
            input.append_null(0);
            let mut arg = ExpressionColumn::new(1, datetime);
            arg.index = 0;
            let expr = new_function_base(
                &FixedOffset,
                "unix_timestamp",
                decimal.clone(),
                vec![Expression::Column(arg)],
            )
            .unwrap();
            let mut output = Chunk::new_chunk_with_capacity(&[decimal], 3);
            EvaluatorSuite::new(vec![expr], false)
                .run(&FixedOffset, &mut input, &mut output)
                .unwrap();
            let result = output.column(0);
            assert_eq!(result.get_raw(0), [0; 40]);
            let mut expected = MyDecimal::from_scaled_i128(coefficient, fsp as u32, fsp as u32)
                .unwrap()
                .to_raw_bytes();
            expected[0] = digits_int;
            assert_eq!(result.get_raw(1), expected);
            assert!(result.is_null(2));
        }
    }
}
