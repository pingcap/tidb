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

//! Go `pkg/expression/builtin_masking.go` (83866d9bd59): `MASK_FULL`,
//! `MASK_NULL`, `MASK_PARTIAL` and `MASK_DATE`, the functions column masking
//! policies are written with. None of them has a `pbCode`: they evaluate in
//! TiDB only.

use crate::builtin::{
    new_base_builtin_func_with_field_types, new_base_builtin_func_with_tp, BaseBuiltinFunc,
    BuildContext, FunctionClass,
};
use crate::builtin_control::is_binary_str;
use crate::expression::Expression;
use crate::scalar_function::{Kernel, ScalarFunction};
use crate::wrap_cast::type_of;
use crate::{Columns, EvalError};
use tidb_datatype::{
    CoreTime, Datum, EvalType, FieldType, FieldTypeCode, FieldTypeFlags, MySqlDuration, Time,
    TimeType,
};

/// Go `errIncorrectArgs.GenWithStackByArgs(name)`.
fn incorrect_args(name: &str) -> EvalError {
    EvalError::Conversion(
        crate::expression_errors::ERR_INCORRECT_ARGS.gen_with_stack_by_args(&[name.into()]),
    )
}

/// Go `types.IsTypeTime`.
fn is_type_time(code: FieldTypeCode) -> bool {
    matches!(
        code,
        FieldTypeCode::Date | FieldTypeCode::Datetime | FieldTypeCode::Timestamp
    )
}

fn time_type(code: FieldTypeCode) -> TimeType {
    match code {
        FieldTypeCode::Date => TimeType::Date,
        FieldTypeCode::Timestamp => TimeType::Timestamp,
        _ => TimeType::DateTime,
    }
}

fn ret_type(function: &ScalarFunction) -> FieldType {
    function
        .get_static_type()
        .cloned()
        .unwrap_or_else(|| FieldType::new(FieldTypeCode::VarString))
}

/// The input as Go `EvalString` reads it.
fn string_arg(value: &Datum) -> Result<Option<Vec<u8>>, EvalError> {
    Ok(crate::arg_eval_type::eval_string_bytes(value)?.map(<[u8]>::to_vec))
}

fn string_datum(function: &ScalarFunction, bytes: Vec<u8>) -> Datum {
    if is_binary_str(&ret_type(function)) {
        Datum::new_bytes_datum(bytes)
    } else {
        Datum::new_string_datum(
            String::from_utf8(bytes)
                .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned()),
        )
    }
}

fn int_arg(value: &Datum) -> Option<i64> {
    match value {
        Datum::Int(value) => Some(*value),
        Datum::UInt(value) => Some(*value as i64),
        _ => None,
    }
}

/// Go `maskFullFunctionClass`.
pub(crate) struct MaskFullFunctionClass {
    pub(crate) func_name: &'static str,
}

impl FunctionClass for MaskFullFunctionClass {
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<Expression>,
    ) -> Result<BaseBuiltinFunc, EvalError> {
        let arg_type = type_of(&args[0]);
        let eval_tp = arg_type.eval_type();
        let mut bf = new_base_builtin_func_with_tp(ctx, self.func_name, args, eval_tp, &[eval_tp])?;
        bf.tp = arg_type.clone();
        match eval_tp {
            EvalType::String => {}
            EvalType::Datetime | EvalType::Timestamp if is_type_time(arg_type.code()) => {}
            EvalType::Duration if arg_type.code() == FieldTypeCode::Duration => {}
            EvalType::Int if arg_type.code() == FieldTypeCode::Year => {}
            EvalType::Real | EvalType::Decimal => {}
            _ => return Err(incorrect_args("mask_full")),
        }
        Ok(bf.evaluated_by(Kernel::Method(mask_full)))
    }
}

/// Go `builtinMaskFull*Sig`: the type's fixed redaction of a non-NULL value.
fn mask_full(
    function: &ScalarFunction,
    values: &[Datum],
    _: &dyn Columns,
) -> Result<Datum, EvalError> {
    if values[0].is_null() {
        return Ok(Datum::Null);
    }
    let tp = ret_type(function);
    Ok(match tp.eval_type() {
        EvalType::String => {
            let Some(bytes) = string_arg(&values[0])? else {
                return Ok(Datum::Null);
            };
            // Go: one X per byte of a binary string, per rune of a text one.
            let count = if is_binary_str(&tp) {
                bytes.len()
            } else {
                String::from_utf8_lossy(&bytes).chars().count()
            };
            string_datum(function, vec![b'X'; count])
        }
        EvalType::Datetime | EvalType::Timestamp => {
            let kind = time_type(tp.code());
            let fsp = if kind == TimeType::Date {
                0
            } else {
                tp.decimal()
            };
            Datum::Time(
                Time::new(CoreTime::from_date(1970, 1, 1, 0, 0, 0, 0), kind, fsp)
                    .map_err(|error| EvalError::Raw(error.to_string()))?,
            )
        }
        EvalType::Duration => {
            let fsp = if tp.decimal() == tidb_datatype::UNSPECIFIED_FSP {
                tidb_datatype::DEFAULT_FSP
            } else {
                tp.decimal()
            };
            Datum::Duration(
                MySqlDuration::new(0, 0, 0, 0, fsp)
                    .map_err(|error| EvalError::Raw(error.to_string()))?,
            )
        }
        EvalType::Int => Datum::Int(0),
        EvalType::Real => Datum::Real(0.0),
        EvalType::Decimal => Datum::Decimal(tidb_datatype::Decimal::from_int(0)),
        _ => return Err(incorrect_args("mask_full")),
    })
}

/// Go `maskNullFunctionClass`.
pub(crate) struct MaskNullFunctionClass {
    pub(crate) func_name: &'static str,
}

impl FunctionClass for MaskNullFunctionClass {
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<Expression>,
    ) -> Result<BaseBuiltinFunc, EvalError> {
        let arg_type = type_of(&args[0]);
        let eval_tp = arg_type.eval_type();
        let mut bf = new_base_builtin_func_with_field_types(
            ctx,
            self.func_name,
            args,
            eval_tp,
            &[arg_type.clone()],
        )?;
        bf.tp = arg_type.clone();
        bf.tp.del_flag(FieldTypeFlags::NOT_NULL);
        match eval_tp {
            EvalType::String | EvalType::Int | EvalType::Real | EvalType::Decimal => {}
            EvalType::Datetime | EvalType::Timestamp if is_type_time(arg_type.code()) => {}
            EvalType::Duration if arg_type.code() == FieldTypeCode::Duration => {}
            _ => return Err(incorrect_args("mask_null")),
        }
        Ok(bf.evaluated_by(Kernel::Method(mask_null)))
    }
}

/// Go `builtinMaskNull*Sig`: NULL once the input evaluated without error.
fn mask_null(_: &ScalarFunction, _: &[Datum], _: &dyn Columns) -> Result<Datum, EvalError> {
    Ok(Datum::Null)
}

/// Go `maskPartialFunctionClass`.
pub(crate) struct MaskPartialFunctionClass {
    pub(crate) func_name: &'static str,
}

impl FunctionClass for MaskPartialFunctionClass {
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<Expression>,
    ) -> Result<BaseBuiltinFunc, EvalError> {
        // mask_partial is a string operation: partial redaction (preserve
        // left/right characters) has no well-defined meaning for non-string
        // types.
        let arg_type = type_of(&args[0]);
        if arg_type.eval_type() != EvalType::String {
            return Err(incorrect_args("mask_partial"));
        }
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            self.func_name,
            args,
            EvalType::String,
            &[
                EvalType::String,
                EvalType::Int,
                EvalType::Int,
                EvalType::String,
            ],
        )?;
        bf.tp = arg_type.clone();
        bf.tp.del_flag(FieldTypeFlags::NOT_NULL);
        // The result keeps the type of the input, so only a binary input may
        // be masked by bytes: a binary pad must not cut the characters of a
        // text value.
        Ok(bf.evaluated_by(Kernel::Method(mask_partial)))
    }
}

/// Go `builtinMaskPartialSig` (binary input, by bytes) and
/// `builtinMaskPartialUTF8Sig` (by runes).
fn mask_partial(
    function: &ScalarFunction,
    values: &[Datum],
    _: &dyn Columns,
) -> Result<Datum, EvalError> {
    let Some(input) = string_arg(&values[0])? else {
        return Ok(Datum::Null);
    };
    let Some(preserve_left) = int_arg(&values[1]) else {
        return Ok(Datum::Null);
    };
    let Some(preserve_right) = int_arg(&values[2]) else {
        return Ok(Datum::Null);
    };
    let Some(pad) = string_arg(&values[3])? else {
        return Ok(Datum::Null);
    };
    if preserve_left < 0 || preserve_right < 0 {
        return Err(incorrect_args("mask_partial"));
    }
    let binary = function
        .args
        .first()
        .is_some_and(|arg| is_binary_str(&type_of(arg)));
    if binary {
        if pad.len() != 1 {
            return Err(incorrect_args("mask_partial"));
        }
        let total = input.len() as i64;
        if preserve_left >= total
            || preserve_right >= total
            || preserve_left > total - preserve_right
        {
            return Ok(string_datum(function, input));
        }
        let (left_end, right_start) = (preserve_left as usize, (total - preserve_right) as usize);
        let mut out = input[..left_end].to_vec();
        out.extend(std::iter::repeat_n(pad[0], right_start - left_end));
        out.extend_from_slice(&input[right_start..]);
        return Ok(string_datum(function, out));
    }
    let pad = String::from_utf8_lossy(&pad).into_owned();
    let mut pad_chars = pad.chars();
    let (Some(mask_char), None) = (pad_chars.next(), pad_chars.next()) else {
        return Err(incorrect_args("mask_partial"));
    };
    let text = String::from_utf8_lossy(&input).into_owned();
    let runes: Vec<char> = text.chars().collect();
    let total = runes.len() as i64;
    if preserve_left >= total || preserve_right >= total || preserve_left > total - preserve_right {
        return Ok(string_datum(function, input));
    }
    let (left_end, right_start) = (preserve_left as usize, (total - preserve_right) as usize);
    let mut out: String = runes[..left_end].iter().collect();
    out.extend(std::iter::repeat_n(mask_char, right_start - left_end));
    out.extend(&runes[right_start..]);
    Ok(string_datum(function, out.into_bytes()))
}

/// Go `maskDateFunctionClass`.
pub(crate) struct MaskDateFunctionClass {
    pub(crate) func_name: &'static str,
}

impl FunctionClass for MaskDateFunctionClass {
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<Expression>,
    ) -> Result<BaseBuiltinFunc, EvalError> {
        let arg_type = type_of(&args[0]);
        if !is_type_time(arg_type.code()) {
            return Err(incorrect_args("mask_date"));
        }
        let eval_tp = arg_type.eval_type();
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            self.func_name,
            args,
            eval_tp,
            &[eval_tp, EvalType::String],
        )?;
        bf.tp = arg_type.clone();
        bf.tp.del_flag(FieldTypeFlags::NOT_NULL);
        Ok(bf.evaluated_by(Kernel::Method(mask_date)))
    }
}

/// Go `builtinMaskDateSig.evalTime`.
fn mask_date(
    function: &ScalarFunction,
    values: &[Datum],
    ctx: &dyn Columns,
) -> Result<Datum, EvalError> {
    let Datum::Time(input) = &values[0] else {
        return Ok(Datum::Null);
    };
    let Some(template) = string_arg(&values[1])? else {
        return Ok(Datum::Null);
    };
    let date = apply_mask_date_template(ctx, *input, &String::from_utf8_lossy(&template))?;
    let tp = ret_type(function);
    if tp.code() == FieldTypeCode::Date {
        return Ok(Datum::Time(date));
    }
    let core = date.core_time();
    let kind = time_type(tp.code());
    Ok(Datum::Time(
        Time::new(
            CoreTime::from_date(core.year() as u16, core.month(), core.day(), 0, 0, 0, 0),
            kind,
            tp.decimal(),
        )
        .map_err(|error| EvalError::Raw(error.to_string()))?,
    ))
}

/// Go `applyMaskDateTemplate`: `Y` / `M` / `D` keep the input's component,
/// digits redact it; a reassembled date that is out of range or not on the
/// calendar is an argument error, which sql_mode never softens.
pub(crate) fn apply_mask_date_template(
    ctx: &dyn Columns,
    input: Time,
    template: &str,
) -> Result<Time, EvalError> {
    let parts: Vec<&str> = template.split('-').collect();
    if parts.len() != 3 || parts.iter().any(|part| part.is_empty()) {
        return Err(incorrect_args("mask_date"));
    }
    let core = input.core_time();
    let year = resolve_date_component(parts[0], i64::from(core.year()), "Y")?;
    let month = resolve_date_component(parts[1], i64::from(core.month()), "M")?;
    let day = resolve_date_component(parts[2], i64::from(core.day()), "D")?;
    let formatted = format!("{year:04}-{month:02}-{day:02}");
    // Go `types.ParseTime(typeCtx(ctx), formatted, mysql.TypeDate, 0)`. A
    // template that reassembles into an out-of-range or calendar-invalid date
    // is an argument error, not a runtime data error.
    let flags = ctx.type_flags();
    tidb_datatype::parse_time(
        &formatted,
        TimeType::Date,
        0,
        false,
        flags.ignore_zero_in_date_err(),
        flags.ignore_invalid_date_err(),
        &ctx.time_zone(),
    )
    .map(|parsed| parsed.time)
    .map_err(|_| incorrect_args("mask_date"))
}

/// Go `resolveDateComponent`.
fn resolve_date_component(part: &str, preserve: i64, placeholder: &str) -> Result<i64, EvalError> {
    if part == placeholder {
        return Ok(preserve);
    }
    if !part.bytes().all(|ch| ch.is_ascii_digit()) {
        return Err(incorrect_args("mask_date"));
    }
    part.parse::<i64>().map_err(|_| incorrect_args("mask_date"))
}

#[cfg(test)]
#[path = "builtin_masking_tests.rs"]
mod tests;
