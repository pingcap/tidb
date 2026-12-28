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

//! `pkg/expression/builtin_arithmetic.go`: the arithmetic function classes'
//! result-type derivation (`getFunction` on `arithmeticPlus/Minus/Multiply/
//! Divide/IntDivide/ModFunctionClass`), transcreated as
//! [`infer_arithmetic_type`].
//!
//! Go's classes pick a signature (Int/Real/Decimal) from the operands'
//! numeric-context types and derive the result `FieldType` (type code,
//! flen/decimal, unsigned flag). [`eval_arithmetic`] and the functions below
//! it are the signatures' `eval*` methods over arguments read in the
//! signature's domain.
//!
//! `newReturnFieldTypeForBaseBuiltinFunc`'s boolean flag is irrelevant because
//! none of these six functions is boolean.

use crate::builtin::{
    new_base_builtin_func_with_tp, BaseBuiltinFunc, BuildContext, FunctionClass,
};
use crate::expression::Expression;
use crate::wrap_cast::type_of;
use crate::scalar_function::{string_with_ctx, ScalarFunction};
use crate::EvalError;
use tidb_ast::BinaryOp;
use tidb_chunk::row::Row;
use tidb_exprctx::context::Columns;
use tidb_mysql::consts::{MaxDecimalWidth, MaxRealWidth};
use tidb_proto::tipb::ScalarFuncSig;
use tidb_datatype::{
    Datum, Decimal, DecimalCodecWarning, DecimalIntegerWarning, EvalType, FieldType, FieldTypeCode,
    FieldTypeFlags, UNSPECIFIED_LENGTH, VectorFloat32,
};
use tidb_vardef::defaults::DEF_DIV_PRECISION_INCREMENT;


/// Go `isConstantBinaryLiteral`: a constant whose value is a binary literal
/// (like `0x1234`) with a binary string type.
fn is_constant_binary_literal(expr: &Expression) -> bool {
    let Some(ft) = expr.static_type() else {
        return false;
    };
    // Go types.IsBinaryStr: a string-family type whose collation is binary.
    let is_binary_str = ft.collation_name() == "binary"
        && matches!(
            ft.code(),
            FieldTypeCode::Varchar
                | FieldTypeCode::VarString
                | FieldTypeCode::String
                | FieldTypeCode::Blob
                | FieldTypeCode::TinyBlob
                | FieldTypeCode::MediumBlob
                | FieldTypeCode::LongBlob
        );
    if !is_binary_str {
        return false;
    }
    match expr {
        Expression::Constant(c) => {
            matches!(c.value, Datum::BinaryLiteral(_))
        }
        _ => false,
    }
}

/// Go `numericContextResultType`: the numeric evaluation type an operand takes
/// in an arithmetic context.
pub(crate) fn numeric_context_result_type(expr: &Expression) -> EvalType {
    let Some(ft) = expr.static_type() else {
        // A missing type cannot happen in Go (RetType is always set); treat it
        // as real, the most general numeric context.
        return EvalType::Real;
    };
    if ft.code().is_type_temporal() {
        if ft.decimal() > 0 {
            return EvalType::Decimal;
        }
        return EvalType::Int;
    }
    // Constant binary literals (0x1234) and BIT operands act as integers.
    if is_constant_binary_literal(expr) || ft.code() == FieldTypeCode::Bit {
        return EvalType::Int;
    }
    let mut eval_tp = EvalType::Real;
    if !ft.is_hybrid() {
        eval_tp = ft.eval_type();
        if eval_tp != EvalType::Decimal && eval_tp != EvalType::Int {
            eval_tp = EvalType::Real;
        }
    }
    eval_tp
}

/// Go `newReturnFieldTypeForBaseBuiltinFunc` for a numeric signature, which
/// reads neither the function name (no arithmetic class is a boolean
/// function) nor the collation.
pub(crate) fn numeric_return_field_type(ret: EvalType) -> FieldType {
    crate::builtin::new_return_field_type_for_base_builtin_func(
        "",
        ret,
        &crate::expr_collation::ExprCollation::default(),
    )
}

/// Go `WrapWithCastAsReal`: a non-real argument gets the cast signature's
/// type before an arithmetic class derives its result width and scale.
pub(crate) fn real_argument_type(source: &FieldType) -> std::borrow::Cow<'_, FieldType> {
    if source.eval_type() == EvalType::Real {
        return std::borrow::Cow::Borrowed(source);
    }
    std::borrow::Cow::Owned(
        numeric_return_field_type(EvalType::Real).with_added_flags(
            source.flags() & (FieldTypeFlags::UNSIGNED | FieldTypeFlags::NOT_NULL),
        ),
    )
}

/// Go `setFlenDecimal4RealOrDecimal`.
fn set_flen_decimal4_real_or_decimal(
    ret: &mut FieldType,
    a: &FieldType,
    b: &FieldType,
    is_real: bool,
    is_multiply: bool,
) {
    if a.decimal() != UNSPECIFIED_LENGTH && b.decimal() != UNSPECIFIED_LENGTH {
        ret.set_decimal_under_limit(a.decimal() + b.decimal());
        if !is_multiply {
            ret.set_decimal_under_limit(a.decimal().max(b.decimal()));
        }
        if !is_real && ret.decimal() > tidb_mysql::consts::MaxDecimalScale {
            ret.set_decimal(tidb_mysql::consts::MaxDecimalScale);
        }
        if a.flen() == UNSPECIFIED_LENGTH || b.flen() == UNSPECIFIED_LENGTH {
            ret.set_flen(UNSPECIFIED_LENGTH);
            return;
        }
        if is_multiply {
            let digits_int = a.flen() - a.decimal() + b.flen() - b.decimal();
            ret.set_flen_under_limit(digits_int + ret.decimal());
        } else {
            let digits_int = (a.flen() - a.decimal()).max(b.flen() - b.decimal());
            ret.set_flen_under_limit(digits_int + ret.decimal() + 1);
        }
        if is_real {
            ret.set_flen(ret.flen().min(MaxRealWidth));
            return;
        }
        ret.set_flen_under_limit(ret.flen().min(MaxDecimalWidth));
        return;
    }
    if is_real {
        ret.set_flen(UNSPECIFIED_LENGTH);
        ret.set_decimal(UNSPECIFIED_LENGTH);
    } else {
        ret.set_flen(MaxDecimalWidth);
        ret.set_decimal(tidb_mysql::consts::MaxDecimalScale);
    }
}

/// Go `types.DecimalLength2Precision`.
fn decimal_length2_precision(mut length: i64, scale: i64, has_unsigned_flag: bool) -> i64 {
    if scale > 0 {
        length -= 1;
    }
    if has_unsigned_flag || length > 0 {
        length -= 1;
    }
    length
}

/// Go `types.Precision2LengthNoTruncation`.
fn precision2_length_no_truncation(mut length: i64, scale: i64, has_unsigned_flag: bool) -> i64 {
    if scale > 0 {
        length += 1;
    }
    if has_unsigned_flag || length > 0 {
        length += 1;
    }
    length
}

/// Go `arithmeticDivideFunctionClass.setType4DivReal`.
fn set_type4_div_real(ret: &mut FieldType) {
    ret.set_decimal(UNSPECIFIED_LENGTH);
    ret.set_flen(MaxRealWidth);
}

/// Go `arithmeticDivideFunctionClass.setType4DivDecimal`.
fn set_type4_div_decimal(ret: &mut FieldType, a: &FieldType, b: &FieldType, div_prec_inc: i64) {
    // Go UnspecifiedFsp == UnspecifiedLength == -1.
    let deca = if a.decimal() == UNSPECIFIED_LENGTH {
        0
    } else {
        a.decimal()
    };
    let decb = if b.decimal() == UNSPECIFIED_LENGTH {
        0
    } else {
        b.decimal()
    };
    ret.set_decimal_under_limit(deca + div_prec_inc);
    if a.flen() == UNSPECIFIED_LENGTH {
        ret.set_flen(MaxDecimalWidth);
        return;
    }
    let a_prec = decimal_length2_precision(a.flen(), a.decimal(), a.is_unsigned());
    ret.set_flen_under_limit(a_prec + decb + div_prec_inc);
    let no_trunc = precision2_length_no_truncation(ret.flen(), ret.decimal(), ret.is_unsigned());
    ret.set_flen_under_limit(no_trunc);
}

/// Go `arithmeticModFunctionClass.setType4ModRealOrDecimal`.
fn set_type4_mod_real_or_decimal(
    ret: &mut FieldType,
    a: &FieldType,
    b: &FieldType,
    is_decimal: bool,
) {
    if a.decimal() == UNSPECIFIED_LENGTH || b.decimal() == UNSPECIFIED_LENGTH {
        ret.set_decimal(UNSPECIFIED_LENGTH);
    } else {
        ret.set_decimal_under_limit(a.decimal().max(b.decimal()));
    }
    if a.flen() == UNSPECIFIED_LENGTH || b.flen() == UNSPECIFIED_LENGTH {
        ret.set_flen(UNSPECIFIED_LENGTH);
    } else {
        ret.set_flen(a.flen().max(b.flen()));
        if is_decimal {
            ret.set_flen_under_limit(ret.flen());
            return;
        }
        ret.set_flen(ret.flen().min(MaxRealWidth));
    }
}

fn unsigned(ft: Option<&FieldType>) -> bool {
    ft.is_some_and(FieldType::is_unsigned)
}

/// The result `FieldType` the Go arithmetic function classes derive in
/// `getFunction`, for the operator scalar-function `name`
/// (`plus`/`minus`/`mul`/`div`/`intdiv`/`mod`). Returns `None` for any other
/// function name.
#[must_use]
pub fn infer_arithmetic_type(name: &str, lhs: &Expression, rhs: &Expression) -> Option<FieldType> {
    infer_arithmetic_type_with_context(name, lhs, rhs, false, DEF_DIV_PRECISION_INCREMENT as u32)
}

/// [`infer_arithmetic_type`] under the statement's
/// `NO_UNSIGNED_SUBTRACTION` mode.
#[must_use]
pub fn infer_arithmetic_type_with_mode(
    name: &str,
    lhs: &Expression,
    rhs: &Expression,
    no_unsigned_subtraction: bool,
) -> Option<FieldType> {
    infer_arithmetic_type_with_context(
        name,
        lhs,
        rhs,
        no_unsigned_subtraction,
        DEF_DIV_PRECISION_INCREMENT as u32,
    )
}

/// [`infer_arithmetic_type`] with the statement's arithmetic settings.
#[must_use]
pub fn infer_arithmetic_type_with_context(
    name: &str,
    lhs: &Expression,
    rhs: &Expression,
    no_unsigned_subtraction: bool,
    div_precision_increment: u32,
) -> Option<FieldType> {
    let lhs_tp = numeric_context_result_type(lhs);
    let rhs_tp = numeric_context_result_type(rhs);
    let a = lhs.static_type();
    let b = rhs.static_type();
    // Go's `arithmeticPlus/Minus/MultiplyFunctionClass.getFunction` select
    // `ETVectorFloat32` for BOTH arguments and the result as soon as either
    // operand is vector. The other classes have no vector signature: they
    // type a vector operand as `numericContextResultType` does, `ETReal`.
    if matches!(name, "plus" | "minus" | "mul")
        && (a.is_some_and(|field_type| field_type.eval_type().is_vector_kind())
            || b.is_some_and(|field_type| field_type.eval_type().is_vector_kind()))
    {
        return Some(numeric_return_field_type(EvalType::VectorFloat32));
    }
    let real_or_decimal = |is_multiply: bool| -> FieldType {
        if lhs_tp == EvalType::Real || rhs_tp == EvalType::Real {
            let mut ret = numeric_return_field_type(EvalType::Real);
            if let (Some(a), Some(b)) = (a, b) {
                let a = real_argument_type(a);
                let b = real_argument_type(b);
                set_flen_decimal4_real_or_decimal(&mut ret, &a, &b, true, is_multiply);
            }
            ret
        } else {
            let mut ret = numeric_return_field_type(EvalType::Decimal);
            if let (Some(a), Some(b)) = (a, b) {
                set_flen_decimal4_real_or_decimal(&mut ret, a, b, false, is_multiply);
            }
            ret
        }
    };
    let int_result = lhs_tp != EvalType::Real
        && rhs_tp != EvalType::Real
        && lhs_tp != EvalType::Decimal
        && rhs_tp != EvalType::Decimal;

    Some(match name {
        "plus" | "minus" => {
            if int_result {
                let mut ret = numeric_return_field_type(EvalType::Int);
                if (name != "minus" || !no_unsigned_subtraction) && (unsigned(a) || unsigned(b)) {
                    ret.add_flags(FieldTypeFlags::UNSIGNED);
                }
                ret
            } else {
                real_or_decimal(false)
            }
        }
        "mul" => {
            if int_result {
                let mut ret = numeric_return_field_type(EvalType::Int);
                if unsigned(a) || unsigned(b) {
                    ret.add_flags(FieldTypeFlags::UNSIGNED);
                }
                ret
            } else {
                real_or_decimal(true)
            }
        }
        "div" => {
            // `/` never yields Int: Real if either side is real, else Decimal.
            if lhs_tp == EvalType::Real || rhs_tp == EvalType::Real {
                let mut ret = numeric_return_field_type(EvalType::Real);
                set_type4_div_real(&mut ret);
                ret
            } else {
                let mut ret = numeric_return_field_type(EvalType::Decimal);
                if let (Some(a), Some(b)) = (a, b) {
                    set_type4_div_decimal(&mut ret, a, b, i64::from(div_precision_increment));
                }
                if unsigned(a) {
                    // Note: Go sets no flag here; division result keeps default.
                }
                ret
            }
        }
        "intdiv" => {
            // `DIV` always yields Int; unsigned if either side is unsigned.
            let mut ret = numeric_return_field_type(EvalType::Int);
            if unsigned(a) || unsigned(b) {
                ret.add_flags(FieldTypeFlags::UNSIGNED);
            }
            ret
        }
        "mod" => {
            if lhs_tp == EvalType::Real || rhs_tp == EvalType::Real {
                let mut ret = numeric_return_field_type(EvalType::Real);
                if let (Some(a), Some(b)) = (a, b) {
                    set_type4_mod_real_or_decimal(&mut ret, a, b, false);
                }
                if unsigned(a) {
                    ret.add_flags(FieldTypeFlags::UNSIGNED);
                }
                ret
            } else if lhs_tp == EvalType::Decimal || rhs_tp == EvalType::Decimal {
                let mut ret = numeric_return_field_type(EvalType::Decimal);
                if let (Some(a), Some(b)) = (a, b) {
                    set_type4_mod_real_or_decimal(&mut ret, a, b, true);
                }
                if unsigned(a) {
                    ret.add_flags(FieldTypeFlags::UNSIGNED);
                }
                ret
            } else {
                // Mod's int result is unsigned iff the LHS is unsigned.
                let mut ret = numeric_return_field_type(EvalType::Int);
                if unsigned(a) {
                    ret.add_flags(FieldTypeFlags::UNSIGNED);
                }
                ret
            }
        }
        _ => return None,
    })
}

/// Go `expr.GetType(ctx).EvalType().IsVectorKind()`.
fn is_vector_kind(expr: &Expression) -> bool {
    type_of(expr).eval_type().is_vector_kind()
}

/// Go `mysql.HasUnsignedFlag(expr.GetType(ctx).GetFlag())`.
fn has_unsigned_flag(expr: &Expression) -> bool {
    type_of(expr).is_unsigned()
}

/// Go `arithmeticPlusFunctionClass`.
pub(crate) struct ArithmeticPlusFunctionClass;

impl FunctionClass for ArithmeticPlusFunctionClass {
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<Expression>,
    ) -> Result<BaseBuiltinFunc, EvalError> {
        const FUNC_NAME: &str = "plus";
        if is_vector_kind(&args[0]) || is_vector_kind(&args[1]) {
            // `builtinArithmeticPlusVectorFloat32Sig` sets no pb code.
            return new_base_builtin_func_with_tp(
                ctx,
                FUNC_NAME,
                args,
                EvalType::VectorFloat32,
                &[EvalType::VectorFloat32, EvalType::VectorFloat32],
            )
            .map(|bf| bf.evaluated_by(crate::scalar_function::Kernel::Row(plus_vector_float32)));
        }
        let (lhs_eval_tp, rhs_eval_tp) =
            (numeric_context_result_type(&args[0]), numeric_context_result_type(&args[1]));
        if lhs_eval_tp == EvalType::Real || rhs_eval_tp == EvalType::Real {
            let mut bf = new_base_builtin_func_with_tp(
                ctx,
                FUNC_NAME,
                args,
                EvalType::Real,
                &[EvalType::Real, EvalType::Real],
            )?;
            let (a, b) = (type_of(&bf.args[0]), type_of(&bf.args[1]));
            set_flen_decimal4_real_or_decimal(&mut bf.tp, &a, &b, true, false);
            bf.pb_code = ScalarFuncSig::PlusReal;
            return Ok(bf);
        } else if lhs_eval_tp == EvalType::Decimal || rhs_eval_tp == EvalType::Decimal {
            let mut bf = new_base_builtin_func_with_tp(
                ctx,
                FUNC_NAME,
                args,
                EvalType::Decimal,
                &[EvalType::Decimal, EvalType::Decimal],
            )?;
            let (a, b) = (type_of(&bf.args[0]), type_of(&bf.args[1]));
            set_flen_decimal4_real_or_decimal(&mut bf.tp, &a, &b, false, false);
            bf.pb_code = ScalarFuncSig::PlusDecimal;
            return Ok(bf);
        }
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            FUNC_NAME,
            args,
            EvalType::Int,
            &[EvalType::Int, EvalType::Int],
        )?;
        if has_unsigned_flag(&bf.args[0]) || has_unsigned_flag(&bf.args[1]) {
            bf.tp.add_flags(FieldTypeFlags::UNSIGNED);
        }
        bf.pb_code = ScalarFuncSig::PlusInt;
        Ok(bf)
    }
}

/// Go `arithmeticMinusFunctionClass`.
pub(crate) struct ArithmeticMinusFunctionClass;

impl FunctionClass for ArithmeticMinusFunctionClass {
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<Expression>,
    ) -> Result<BaseBuiltinFunc, EvalError> {
        const FUNC_NAME: &str = "minus";
        if is_vector_kind(&args[0]) || is_vector_kind(&args[1]) {
            // `builtinArithmeticMinusVectorFloat32Sig` sets no pb code.
            return new_base_builtin_func_with_tp(
                ctx,
                FUNC_NAME,
                args,
                EvalType::VectorFloat32,
                &[EvalType::VectorFloat32, EvalType::VectorFloat32],
            )
            .map(|bf| bf.evaluated_by(crate::scalar_function::Kernel::Row(minus_vector_float32)));
        }
        let (lhs_eval_tp, rhs_eval_tp) =
            (numeric_context_result_type(&args[0]), numeric_context_result_type(&args[1]));
        if lhs_eval_tp == EvalType::Real || rhs_eval_tp == EvalType::Real {
            let mut bf = new_base_builtin_func_with_tp(
                ctx,
                FUNC_NAME,
                args,
                EvalType::Real,
                &[EvalType::Real, EvalType::Real],
            )?;
            let (a, b) = (type_of(&bf.args[0]), type_of(&bf.args[1]));
            set_flen_decimal4_real_or_decimal(&mut bf.tp, &a, &b, true, false);
            bf.pb_code = ScalarFuncSig::MinusReal;
            return Ok(bf);
        } else if lhs_eval_tp == EvalType::Decimal || rhs_eval_tp == EvalType::Decimal {
            let mut bf = new_base_builtin_func_with_tp(
                ctx,
                FUNC_NAME,
                args,
                EvalType::Decimal,
                &[EvalType::Decimal, EvalType::Decimal],
            )?;
            let (a, b) = (type_of(&bf.args[0]), type_of(&bf.args[1]));
            set_flen_decimal4_real_or_decimal(&mut bf.tp, &a, &b, false, false);
            bf.pb_code = ScalarFuncSig::MinusDecimal;
            return Ok(bf);
        }
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            FUNC_NAME,
            args,
            EvalType::Int,
            &[EvalType::Int, EvalType::Int],
        )?;
        if (has_unsigned_flag(&bf.args[0]) || has_unsigned_flag(&bf.args[1]))
            && !ctx.no_unsigned_subtraction()
        {
            bf.tp.add_flags(FieldTypeFlags::UNSIGNED);
        }
        bf.pb_code = ScalarFuncSig::MinusInt;
        Ok(bf)
    }
}

/// Go `arithmeticMultiplyFunctionClass`.
pub(crate) struct ArithmeticMultiplyFunctionClass;

impl FunctionClass for ArithmeticMultiplyFunctionClass {
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<Expression>,
    ) -> Result<BaseBuiltinFunc, EvalError> {
        const FUNC_NAME: &str = "mul";
        if is_vector_kind(&args[0]) || is_vector_kind(&args[1]) {
            // `builtinArithmeticMultiplyVectorFloat32Sig` sets no pb code.
            return new_base_builtin_func_with_tp(
                ctx,
                FUNC_NAME,
                args,
                EvalType::VectorFloat32,
                &[EvalType::VectorFloat32, EvalType::VectorFloat32],
            )
            .map(|bf| bf.evaluated_by(crate::scalar_function::Kernel::Row(multiply_vector_float32)));
        }
        // The types of the arguments as given, before their casts.
        let (lhs_unsigned, rhs_unsigned) =
            (has_unsigned_flag(&args[0]), has_unsigned_flag(&args[1]));
        let (lhs_eval_tp, rhs_eval_tp) =
            (numeric_context_result_type(&args[0]), numeric_context_result_type(&args[1]));
        if lhs_eval_tp == EvalType::Real || rhs_eval_tp == EvalType::Real {
            let mut bf = new_base_builtin_func_with_tp(
                ctx,
                FUNC_NAME,
                args,
                EvalType::Real,
                &[EvalType::Real, EvalType::Real],
            )?;
            let (a, b) = (type_of(&bf.args[0]), type_of(&bf.args[1]));
            set_flen_decimal4_real_or_decimal(&mut bf.tp, &a, &b, true, true);
            bf.pb_code = ScalarFuncSig::MultiplyReal;
            return Ok(bf);
        } else if lhs_eval_tp == EvalType::Decimal || rhs_eval_tp == EvalType::Decimal {
            let mut bf = new_base_builtin_func_with_tp(
                ctx,
                FUNC_NAME,
                args,
                EvalType::Decimal,
                &[EvalType::Decimal, EvalType::Decimal],
            )?;
            let (a, b) = (type_of(&bf.args[0]), type_of(&bf.args[1]));
            set_flen_decimal4_real_or_decimal(&mut bf.tp, &a, &b, false, true);
            bf.pb_code = ScalarFuncSig::MultiplyDecimal;
            return Ok(bf);
        }
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            FUNC_NAME,
            args,
            EvalType::Int,
            &[EvalType::Int, EvalType::Int],
        )?;
        if lhs_unsigned || rhs_unsigned {
            bf.tp.add_flags(FieldTypeFlags::UNSIGNED);
            bf.pb_code = ScalarFuncSig::MultiplyIntUnsigned;
            return Ok(bf);
        }
        bf.pb_code = ScalarFuncSig::MultiplyInt;
        Ok(bf)
    }
}

/// Go `arithmeticDivideFunctionClass`.
pub(crate) struct ArithmeticDivideFunctionClass;

impl FunctionClass for ArithmeticDivideFunctionClass {
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<Expression>,
    ) -> Result<BaseBuiltinFunc, EvalError> {
        const FUNC_NAME: &str = "div";
        let (lhs_eval_tp, rhs_eval_tp) =
            (numeric_context_result_type(&args[0]), numeric_context_result_type(&args[1]));
        if lhs_eval_tp == EvalType::Real || rhs_eval_tp == EvalType::Real {
            let mut bf = new_base_builtin_func_with_tp(
                ctx,
                FUNC_NAME,
                args,
                EvalType::Real,
                &[EvalType::Real, EvalType::Real],
            )?;
            set_type4_div_real(&mut bf.tp);
            bf.pb_code = ScalarFuncSig::DivideReal;
            return Ok(bf);
        }
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            FUNC_NAME,
            args,
            EvalType::Decimal,
            &[EvalType::Decimal, EvalType::Decimal],
        )?;
        // The types of the arguments after their casts.
        let (lhs_tp, rhs_tp) = (type_of(&bf.args[0]), type_of(&bf.args[1]));
        set_type4_div_decimal(&mut bf.tp, &lhs_tp, &rhs_tp, ctx.div_precision_increment());
        bf.pb_code = ScalarFuncSig::DivideDecimal;
        Ok(bf)
    }
}

/// Go `arithmeticIntDivideFunctionClass`.
pub(crate) struct ArithmeticIntDivideFunctionClass;

impl FunctionClass for ArithmeticIntDivideFunctionClass {
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<Expression>,
    ) -> Result<BaseBuiltinFunc, EvalError> {
        const FUNC_NAME: &str = "intdiv";
        // The types of the arguments as given, before their casts.
        let (lhs_unsigned, rhs_unsigned) =
            (has_unsigned_flag(&args[0]), has_unsigned_flag(&args[1]));
        let (lhs_eval_tp, rhs_eval_tp) =
            (numeric_context_result_type(&args[0]), numeric_context_result_type(&args[1]));
        if lhs_eval_tp == EvalType::Int && rhs_eval_tp == EvalType::Int {
            let mut bf = new_base_builtin_func_with_tp(
                ctx,
                FUNC_NAME,
                args,
                EvalType::Int,
                &[EvalType::Int, EvalType::Int],
            )?;
            if lhs_unsigned || rhs_unsigned {
                bf.tp.add_flags(FieldTypeFlags::UNSIGNED);
            }
            bf.pb_code = ScalarFuncSig::IntDivideInt;
            return Ok(bf);
        }
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            FUNC_NAME,
            args,
            EvalType::Int,
            &[EvalType::Decimal, EvalType::Decimal],
        )?;
        if lhs_unsigned || rhs_unsigned {
            bf.tp.add_flags(FieldTypeFlags::UNSIGNED);
        }
        bf.pb_code = ScalarFuncSig::IntDivideDecimal;
        Ok(bf)
    }
}

/// Go `arithmeticModFunctionClass`.
pub(crate) struct ArithmeticModFunctionClass;

impl FunctionClass for ArithmeticModFunctionClass {
    fn get_function(
        &self,
        ctx: &dyn BuildContext,
        args: Vec<Expression>,
    ) -> Result<BaseBuiltinFunc, EvalError> {
        const FUNC_NAME: &str = "mod";
        // The types of the arguments as given, before their casts.
        let (lhs_tp, rhs_tp) = (type_of(&args[0]).clone(), type_of(&args[1]).clone());
        let (lhs_eval_tp, rhs_eval_tp) =
            (numeric_context_result_type(&args[0]), numeric_context_result_type(&args[1]));
        if lhs_eval_tp == EvalType::Real || rhs_eval_tp == EvalType::Real {
            let mut bf = new_base_builtin_func_with_tp(
                ctx,
                FUNC_NAME,
                args,
                EvalType::Real,
                &[EvalType::Real, EvalType::Real],
            )?;
            set_type4_mod_real_or_decimal(&mut bf.tp, &lhs_tp, &rhs_tp, false);
            if lhs_tp.is_unsigned() {
                bf.tp.add_flags(FieldTypeFlags::UNSIGNED);
            }
            bf.pb_code = ScalarFuncSig::ModReal;
            return Ok(bf);
        } else if lhs_eval_tp == EvalType::Decimal || rhs_eval_tp == EvalType::Decimal {
            let mut bf = new_base_builtin_func_with_tp(
                ctx,
                FUNC_NAME,
                args,
                EvalType::Decimal,
                &[EvalType::Decimal, EvalType::Decimal],
            )?;
            set_type4_mod_real_or_decimal(&mut bf.tp, &lhs_tp, &rhs_tp, true);
            if lhs_tp.is_unsigned() {
                bf.tp.add_flags(FieldTypeFlags::UNSIGNED);
            }
            bf.pb_code = ScalarFuncSig::ModDecimal;
            return Ok(bf);
        }
        let mut bf = new_base_builtin_func_with_tp(
            ctx,
            FUNC_NAME,
            args,
            EvalType::Int,
            &[EvalType::Int, EvalType::Int],
        )?;
        if lhs_tp.is_unsigned() {
            bf.tp.add_flags(FieldTypeFlags::UNSIGNED);
        }
        // The signature reads the arguments after their casts.
        bf.pb_code = match (has_unsigned_flag(&bf.args[0]), has_unsigned_flag(&bf.args[1])) {
            (true, true) => ScalarFuncSig::ModIntUnsignedUnsigned,
            (true, false) => ScalarFuncSig::ModIntUnsignedSigned,
            (false, true) => ScalarFuncSig::ModIntSignedUnsigned,
            (false, false) => ScalarFuncSig::ModIntSignedSigned,
        };
        Ok(bf)
    }
}

/// Go `types.ErrOverflow` for `(lhs symbol rhs)`, the arguments as
/// `StringWithCtx(ctx, errors.RedactLogDisable)` prints them.
pub(crate) fn overflow_error(
    function: &ScalarFunction,
    value: &'static str,
    symbol: &str,
    ctx: &dyn Columns,
) -> EvalError {
    let [lhs, rhs] = [0, 1].map(|i| string_with_ctx(&function.get_args()[i], ctx).unwrap_or_default());
    EvalError::DataOutOfRange {
        value,
        expression: format!("({lhs} {symbol} {rhs})"),
    }
}

/// The unsigned flags of the two arguments' types.
pub(crate) fn unsigned_args(function: &ScalarFunction) -> [bool; 2] {
    [0, 1].map(|i| has_unsigned_flag(&function.get_args()[i]))
}

/// The name of the BIGINT type an integer signature overflows.
pub(crate) const fn bigint(unsigned: bool) -> &'static str {
    if unsigned {
        "BIGINT UNSIGNED"
    } else {
        "BIGINT"
    }
}

/// Go `builtinArithmetic*Sig.eval*` once both arguments are read: `op` over
/// two values of `domain`, neither NULL. DIV and MOD over integers and the
/// integer multiplication have signatures of their own.
pub(crate) fn eval_arithmetic(
    function: &ScalarFunction,
    op: BinaryOp,
    domain: EvalType,
    ctx: &dyn Columns,
    lhs: &Datum,
    rhs: &Datum,
) -> Result<Datum, EvalError> {
    use crate::arg_eval_type::{eval_int, eval_real};
    match domain {
        EvalType::Int => {
            let [a, b] = [eval_int(lhs)?, eval_int(rhs)?].map(Option::unwrap_or_default);
            match op {
                BinaryOp::Plus => plus_int(function, ctx, a, b),
                BinaryOp::Minus => minus_int(function, ctx, a, b),
                BinaryOp::IntDiv => int_divide_int(function, ctx, a, b),
                _ => Ok(Datum::UInt(crate::scalar_function::bit_operation(op, a as u64, b as u64))),
            }
        }
        EvalType::Real => {
            let [a, b] = [eval_real(lhs, ctx)?, eval_real(rhs, ctx)?].map(Option::unwrap_or_default);
            match op {
                BinaryOp::Plus => plus_real(function, ctx, a, b),
                BinaryOp::Minus => minus_real(function, ctx, a, b),
                BinaryOp::Mul => multiply_real(function, ctx, a, b),
                BinaryOp::Div => divide_real(function, ctx, a, b),
                BinaryOp::Mod => mod_real(ctx, a, b),
                _ => Err(EvalError::Unsupported("real arithmetic signature")),
            }
        }
        EvalType::Decimal => {
            let (Datum::Decimal(a), Datum::Decimal(b)) = (lhs, rhs) else {
                return Err(EvalError::Unsupported("un-cast types.ETDecimal argument"));
            };
            match op {
                BinaryOp::Plus => plus_decimal(function, ctx, a, b),
                BinaryOp::Minus => minus_decimal(function, ctx, a, b),
                BinaryOp::Mul => multiply_decimal(function, ctx, a, b),
                BinaryOp::Div => divide_decimal(function, ctx, a, b),
                BinaryOp::IntDiv => int_divide_decimal(function, ctx, a, b),
                BinaryOp::Mod => mod_decimal(ctx, a, b),
                _ => Err(EvalError::Unsupported("decimal arithmetic signature")),
            }
        }
        _ => Err(EvalError::Unsupported("arithmetic signature domain")),
    }
}

/// Go `builtinArithmeticPlusIntSig`.
fn plus_int(function: &ScalarFunction, ctx: &dyn Columns, a: i64, b: i64) -> Result<Datum, EvalError> {
    let unsigned = unsigned_args(function);
    match unsigned {
        [false, false] => a.checked_add(b).map(Datum::Int),
        [true, true] => (a as u64).checked_add(b as u64).map(Datum::UInt),
        [true, false] => (a as u64).checked_add_signed(b).map(Datum::UInt),
        [false, true] => (b as u64).checked_add_signed(a).map(Datum::UInt),
    }
    .ok_or_else(|| overflow_error(function, bigint(unsigned != [false, false]), "+", ctx))
}

/// Go `builtinArithmeticMinusIntSig`.
fn minus_int(function: &ScalarFunction, ctx: &dyn Columns, a: i64, b: i64) -> Result<Datum, EvalError> {
    let [lhs_unsigned, rhs_unsigned] = unsigned_args(function);
    let signed = ctx.no_unsigned_subtraction() || (!lhs_unsigned && !rhs_unsigned);
    if minus_overflow_check(lhs_unsigned, rhs_unsigned, signed, a, b) {
        return Err(overflow_error(function, bigint(!signed), "-", ctx));
    }
    let difference = a.wrapping_sub(b);
    Ok(if signed {
        Datum::Int(difference)
    } else {
        Datum::UInt(difference as u64)
    })
}

/// Go `builtinArithmeticMinusIntSig.overflowCheck`.
pub(crate) fn minus_overflow_check(
    lhs_unsigned: bool,
    rhs_unsigned: bool,
    signed: bool,
    a: i64,
    b: i64,
) -> bool {
    let res = a.wrapping_sub(b);
    let (ua, ub) = (a as u64, b as u64);
    let mut res_unsigned = false;
    if lhs_unsigned {
        if rhs_unsigned {
            if ua < ub {
                if res >= 0 {
                    return true;
                }
            } else {
                res_unsigned = true;
            }
        } else if b >= 0 {
            if ua > ub {
                res_unsigned = true;
            }
        } else if ua > u64::MAX - b.unsigned_abs() {
            // Go `testIfSumOverflowsUll(ua, uint64(-b))`.
            return true;
        } else {
            res_unsigned = true;
        }
    } else if rhs_unsigned {
        // Go `uint64(a - math.MinInt64) < ub`.
        if (a.wrapping_sub(i64::MIN) as u64) < ub {
            return true;
        }
    } else if a > 0 && b < 0 {
        res_unsigned = true;
    } else if a < 0 && b > 0 && res >= 0 {
        return true;
    }
    (!signed && !res_unsigned && res < 0)
        || (signed && res_unsigned && (res as u64) > i64::MAX as u64)
}

/// Go `builtinArithmeticMultiplyIntSig`, and
/// `builtinArithmeticMultiplyIntUnsignedSig` when `unsigned`.
pub(crate) fn multiply_int(
    function: &ScalarFunction,
    ctx: &dyn Columns,
    unsigned: bool,
    a: i64,
    b: i64,
) -> Result<Datum, EvalError> {
    if unsigned {
        (a as u64).checked_mul(b as u64).map(Datum::UInt)
    } else {
        a.checked_mul(b).map(Datum::Int)
    }
    .ok_or_else(|| overflow_error(function, bigint(unsigned), "*", ctx))
}

/// Go `builtinArithmeticIntDivideIntSig`. `types.DivInt64`, `DivUintWithInt`
/// and `DivIntWithUint` name the two values in their overflow error.
fn int_divide_int(function: &ScalarFunction, ctx: &dyn Columns, a: i64, b: i64) -> Result<Datum, EvalError> {
    use tidb_datatype::{div_int64, div_int_with_uint, div_uint_with_int};
    if b == 0 {
        crate::expression_errors::handle_division_by_zero(ctx)?;
        return Ok(Datum::Null);
    }
    let unsigned = unsigned_args(function);
    match unsigned {
        [true, true] => Ok(Datum::UInt(a as u64 / b as u64)),
        [true, false] => div_uint_with_int(a as u64, b).map(Datum::UInt),
        [false, true] => div_int_with_uint(a, b as u64).map(Datum::UInt),
        [false, false] => div_int64(a, b).map(Datum::Int),
    }
    .map_err(|_| {
        let text = |value: i64, unsigned| if unsigned { (value as u64).to_string() } else { value.to_string() };
        EvalError::DataOutOfRange {
            value: bigint(unsigned != [false, false]),
            expression: format!("({}, {})", text(a, unsigned[0]), text(b, unsigned[1])),
        }
    })
}

/// Go `builtinArithmeticModIntUnsignedUnsignedSig`, `…UnsignedSignedSig`,
/// `…SignedUnsignedSig` and `…SignedSignedSig`, by the signs of the arguments.
/// The remainder has the dividend's sign.
pub(crate) fn mod_int(ctx: &dyn Columns, unsigned: [bool; 2], a: i64, b: i64) -> Result<Datum, EvalError> {
    if b == 0 {
        crate::expression_errors::handle_division_by_zero(ctx)?;
        return Ok(Datum::Null);
    }
    Ok(match unsigned {
        [true, true] => Datum::UInt(a as u64 % b as u64),
        [true, false] => Datum::UInt(a as u64 % b.unsigned_abs()),
        [false, true] => {
            let remainder = (a.unsigned_abs() % b as u64) as i64;
            Datum::Int(if a < 0 { remainder.wrapping_neg() } else { remainder })
        }
        [false, false] => Datum::Int(a.wrapping_rem(b)),
    })
}

/// Go `builtinArithmeticPlusRealSig`.
fn plus_real(function: &ScalarFunction, ctx: &dyn Columns, a: f64, b: f64) -> Result<Datum, EvalError> {
    let sum = a + b;
    if !sum.is_finite() {
        return Err(overflow_error(function, "DOUBLE", "+", ctx));
    }
    Ok(Datum::Real(sum))
}

/// Go `builtinArithmeticMinusRealSig`.
fn minus_real(function: &ScalarFunction, ctx: &dyn Columns, a: f64, b: f64) -> Result<Datum, EvalError> {
    let difference = a - b;
    if !difference.is_finite() {
        return Err(overflow_error(function, "DOUBLE", "-", ctx));
    }
    Ok(Datum::Real(difference))
}

/// Go `builtinArithmeticMultiplyRealSig`.
fn multiply_real(function: &ScalarFunction, ctx: &dyn Columns, a: f64, b: f64) -> Result<Datum, EvalError> {
    let product = a * b;
    if product.is_infinite() {
        return Err(overflow_error(function, "DOUBLE", "*", ctx));
    }
    Ok(Datum::Real(product))
}

/// Go `builtinArithmeticDivideRealSig`.
fn divide_real(function: &ScalarFunction, ctx: &dyn Columns, a: f64, b: f64) -> Result<Datum, EvalError> {
    if b == 0.0 {
        crate::expression_errors::handle_division_by_zero(ctx)?;
        return Ok(Datum::Null);
    }
    let quotient = a / b;
    if quotient.is_infinite() {
        return Err(overflow_error(function, "DOUBLE", "/", ctx));
    }
    Ok(Datum::Real(quotient))
}

/// Go `builtinArithmeticModRealSig`.
fn mod_real(ctx: &dyn Columns, a: f64, b: f64) -> Result<Datum, EvalError> {
    if b == 0.0 {
        crate::expression_errors::handle_division_by_zero(ctx)?;
        return Ok(Datum::Null);
    }
    Ok(Datum::Real(a % b))
}

/// The value of a decimal `+` or `-`, or its error.
fn decimal_sum(
    function: &ScalarFunction,
    ctx: &dyn Columns,
    symbol: &str,
    (value, warning): (Decimal, Option<DecimalCodecWarning>),
) -> Result<Datum, EvalError> {
    match warning {
        None => Ok(Datum::Decimal(value)),
        Some(DecimalCodecWarning::Overflow) => Err(overflow_error(function, "DECIMAL", symbol, ctx)),
        Some(DecimalCodecWarning::Truncated) => {
            Err(crate::constant::constant_decimal_error(tidb_datatype::DecimalError::Truncated))
        }
    }
}

/// Go `builtinArithmeticPlusDecimalSig`.
fn plus_decimal(function: &ScalarFunction, ctx: &dyn Columns, a: &Decimal, b: &Decimal) -> Result<Datum, EvalError> {
    decimal_sum(function, ctx, "+", a.add_mysql(b))
}

/// Go `builtinArithmeticMinusDecimalSig`.
fn minus_decimal(function: &ScalarFunction, ctx: &dyn Columns, a: &Decimal, b: &Decimal) -> Result<Datum, EvalError> {
    decimal_sum(function, ctx, "-", a.sub_mysql(b))
}

/// Go `builtinArithmeticMultiplyDecimalSig`, which ignores `ErrTruncated`.
fn multiply_decimal(function: &ScalarFunction, ctx: &dyn Columns, a: &Decimal, b: &Decimal) -> Result<Datum, EvalError> {
    let (product, warning) = a.mul_mysql(b);
    if warning == Some(DecimalCodecWarning::Overflow) {
        return Err(overflow_error(function, "DECIMAL", "*", ctx));
    }
    Ok(Datum::Decimal(product))
}

/// Go `builtinArithmeticDivideDecimalSig`.
fn divide_decimal(function: &ScalarFunction, ctx: &dyn Columns, a: &Decimal, b: &Decimal) -> Result<Datum, EvalError> {
    if b.is_zero() {
        crate::expression_errors::handle_division_by_zero(ctx)?;
        return Ok(Datum::Null);
    }
    let overflow = || overflow_error(function, "DECIMAL", "/", ctx);
    let scale = a.scale() + effective_div_precision_increment(ctx.div_precision_increment());
    let (quotient, warning) = a.true_div_with_warning(b, scale).ok_or_else(overflow)?;
    let (precision, fraction) = quotient.precision_and_frac();
    match warning {
        Some(DecimalCodecWarning::Truncated) => handle_decimal_truncate(ctx, &quotient)?,
        // Go's nine-word buffer holds an integer part of 81 digits.
        Some(DecimalCodecWarning::Overflow) => return Err(overflow()),
        None if precision - fraction > 81 => return Err(overflow()),
        None => {
            let decimal = function.get_static_type().map_or(UNSPECIFIED_LENGTH, FieldType::decimal);
            if i64::from(fraction) < decimal {
                return Ok(Datum::Decimal(quotient.round_to_scale(decimal as i32)));
            }
        }
    }
    Ok(Datum::Decimal(quotient))
}

/// `HandleTruncate(errTruncatedWrongValue("DECIMAL", quotient))`.
fn handle_decimal_truncate(ctx: &dyn Columns, quotient: &Decimal) -> Result<(), EvalError> {
    ctx.handle_truncate_error(
        crate::expression_errors::ERR_TRUNCATED_WRONG_VALUE
            .generate(tidb_datatype::types_errors::truncated_wrong_value_text("DECIMAL", quotient)),
    )
}

/// Go `builtinArithmeticIntDivideDecimalSig`: `types.DecimalDiv`, whose
/// warning precedes any integer error, then `ToUint` when either argument is
/// unsigned, else `ToInt`.
fn int_divide_decimal(function: &ScalarFunction, ctx: &dyn Columns, a: &Decimal, b: &Decimal) -> Result<Datum, EvalError> {
    if b.is_zero() {
        crate::expression_errors::handle_division_by_zero(ctx)?;
        return Ok(Datum::Null);
    }
    let unsigned = unsigned_args(function) != [false, false];
    let overflow = || overflow_error(function, bigint(unsigned), "DIV", ctx);
    let increment = effective_div_precision_increment(ctx.div_precision_increment());
    // With matching scales <= 3 and i128 coefficients, the quotient has at
    // most 39 integer digits (five words). Go's division increment <= 30
    // needs at most four fraction words here, so DecimalDiv cannot truncate
    // or overflow its nine-word buffer. ToInt/ToUint therefore equal exact
    // coefficient division truncated toward zero, including (-1, 0] -> 0.
    if a.storage_scale() <= 3 && a.storage_scale() == b.storage_scale() && increment <= 30 {
        if let (Some((left, _)), Some((right, _))) = (a.coefficient_i128(), b.coefficient_i128()) {
            return left
                .checked_div(right)
                .and_then(|quotient| {
                    if unsigned {
                        u64::try_from(quotient).ok().map(Datum::UInt)
                    } else {
                        i64::try_from(quotient).ok().map(Datum::Int)
                    }
                })
                .ok_or_else(overflow);
        }
    }
    let (mut quotient, warning) = a
        .div_mysql_with_warning(b, increment)
        .expect("nonzero decimal divisor was checked");
    if warning == Some(DecimalCodecWarning::Truncated) {
        // MyDecimal.String cannot pad resultFrac beyond the remaining nine-word
        // buffer after DecimalDiv truncated its fractional storage.
        let (precision, fraction) = quotient.precision_and_frac();
        let integer_words = (precision - fraction + 8) / 9;
        quotient = quotient.truncate_to_scale(((9 - integer_words).max(0) * 9).min(quotient.scale() as i32));
    }
    if warning.is_some() {
        handle_decimal_truncate(ctx, &quotient)?;
    }
    if unsigned {
        match quotient.to_u64_trunc() {
            // A quotient in (-1, 0] is 0 instead of the error.
            (_, Some(DecimalIntegerWarning::Overflow))
                if quotient.to_i64_trunc() == (0, Some(DecimalIntegerWarning::Truncated)) =>
            {
                Ok(Datum::UInt(0))
            }
            (_, Some(DecimalIntegerWarning::Overflow)) => Err(overflow()),
            (value, _) => Ok(Datum::UInt(value)),
        }
    } else {
        match quotient.to_i64_trunc() {
            (_, Some(DecimalIntegerWarning::Overflow)) => Err(overflow()),
            (value, _) => Ok(Datum::Int(value)),
        }
    }
}

/// Go `builtinArithmeticModDecimalSig`.
fn mod_decimal(ctx: &dyn Columns, a: &Decimal, b: &Decimal) -> Result<Datum, EvalError> {
    if let Some(remainder) = a.rem_mysql(b) {
        return Ok(Datum::Decimal(remainder));
    }
    crate::expression_errors::handle_division_by_zero(ctx)?;
    Ok(Datum::Null)
}

/// TiDB preserves a declared decimal division result scale when the session
/// value is zero: `SET div_precision_increment = 0; SELECT 8 / 7` still
/// renders `1.1429`, while values 1 through 30 use their exact increment.
/// This comes from the source divide builtin's result-type construction plus
/// its runtime `DecimalDiv` call (`builtin_arithmetic.go:745,810`), not from
/// treating the stored TypeUnsigned value as anything other than zero.
const fn effective_div_precision_increment(raw: u32) -> u32 {
    if raw == 0 {
        4
    } else {
        raw
    }
}

/// Both vector arguments, or `None` when either is NULL.
fn vector_args(
    function: &ScalarFunction,
    ctx: &dyn Columns,
    row: Row<'_>,
) -> Result<Option<[VectorFloat32; 2]>, EvalError> {
    let [lhs, rhs] = function.get_args() else {
        return Err(EvalError::Unsupported("vector arithmetic arity"));
    };
    match (lhs.eval_arg(ctx, row)?, rhs.eval_arg(ctx, row)?) {
        (Datum::Null, _) | (_, Datum::Null) => Ok(None),
        (Datum::VectorFloat32(a), Datum::VectorFloat32(b)) => Ok(Some([a, b])),
        _ => Err(EvalError::Unsupported("un-cast types.ETVectorFloat32 argument")),
    }
}

/// A vector signature's result.
fn vector_result<E: std::fmt::Display>(result: Result<VectorFloat32, E>) -> Result<Datum, EvalError> {
    result
        .map(Datum::new_vector_float32)
        .map_err(|error| EvalError::Vector(error.to_string()))
}

/// Go `builtinArithmeticPlusVectorFloat32Sig`.
fn plus_vector_float32(function: &ScalarFunction, ctx: &dyn Columns, row: Row<'_>) -> Result<Datum, EvalError> {
    vector_args(function, ctx, row)?.map_or(Ok(Datum::Null), |[a, b]| vector_result(a.add(&b)))
}

/// Go `builtinArithmeticMinusVectorFloat32Sig`.
fn minus_vector_float32(function: &ScalarFunction, ctx: &dyn Columns, row: Row<'_>) -> Result<Datum, EvalError> {
    vector_args(function, ctx, row)?.map_or(Ok(Datum::Null), |[a, b]| vector_result(a.sub(&b)))
}

/// Go `builtinArithmeticMultiplyVectorFloat32Sig`.
fn multiply_vector_float32(function: &ScalarFunction, ctx: &dyn Columns, row: Row<'_>) -> Result<Datum, EvalError> {
    vector_args(function, ctx, row)?.map_or(Ok(Datum::Null), |[a, b]| vector_result(a.mul(&b)))
}

#[cfg(test)]
mod tests {
    use tidb_mysql::consts::MaxIntWidth;
    use tidb_datatype::FieldTypeBuilder;
    use super::*;
    use crate::constant::Constant;
    use tidb_datatype::VectorFloat32;

    fn int_expr(v: i64) -> Expression {
        Expression::Constant(Constant::new(
            Datum::Int(v),
            FieldTypeBuilder::new()
                .with_code(FieldTypeCode::LongLong)
                .flen_set(MaxIntWidth)
                .decimal_set(0)
                .build(),
        ))
    }

    fn uint_expr(v: u64) -> Expression {
        Expression::Constant(Constant::new(
            Datum::UInt(v),
            FieldTypeBuilder::new()
                .with_code(FieldTypeCode::LongLong)
                .add_flags(FieldTypeFlags::UNSIGNED)
                .flen_set(MaxIntWidth)
                .decimal_set(0)
                .build(),
        ))
    }

    fn real_expr(v: f64) -> Expression {
        Expression::Constant(Constant::new(
            Datum::Real(v),
            FieldTypeBuilder::new()
                .with_code(FieldTypeCode::Double)
                .flen_set(MaxRealWidth)
                .decimal_set(UNSPECIFIED_LENGTH)
                .build(),
        ))
    }

    fn vector_expr(v: Vec<f32>) -> Expression {
        Expression::Constant(Constant::new(
            Datum::new_vector_float32(VectorFloat32::must_create(v)),
            FieldTypeBuilder::new()
                .with_code(FieldTypeCode::VectorFloat32)
                .build(),
        ))
    }

    #[test]
    fn vector_arithmetic_keeps_the_vector_return_type() {
        for name in ["plus", "minus", "mul"] {
            let result = infer_arithmetic_type(name, &vector_expr(vec![1.0]), &int_expr(1))
                .expect("vector signature");
            // Go newReturnFieldTypeForBaseBuiltinFunc(ETVectorFloat32),
            // not the zero-value FieldTypeBuilder used to construct it.
            assert_eq!(result.code(), FieldTypeCode::VectorFloat32, "{name}");
            assert_eq!((result.flen(), result.decimal()), (-1, 0), "{name}");
            assert_eq!(result.flags(), FieldTypeFlags::BINARY, "{name}");
            assert_eq!(
                (result.charset_name(), result.collation_name()),
                ("binary", "binary")
            );
        }
        // Go `arithmeticDivideFunctionClass` / `arithmeticModFunctionClass`:
        // `numericContextResultType` reads a vector as `ETReal`.
        for name in ["div", "mod"] {
            let result = infer_arithmetic_type(name, &vector_expr(vec![1.0]), &int_expr(1))
                .expect("real signature");
            assert_eq!(result.code(), FieldTypeCode::Double, "{name}");
        }
    }

    // Go TestSetFlenDecimal4RealOrDecimal.
    #[test]
    fn test_set_flen_decimal4_real_or_decimal() {
        let field_type = |flen, decimal| {
            FieldTypeBuilder::new()
                .with_code(FieldTypeCode::NewDecimal)
                .flen_set(flen)
                .decimal_set(decimal)
                .build()
        };

        let a = field_type(3, 1);
        let mut b = field_type(0, 0);
        let mut ret = field_type(0, 0);

        set_flen_decimal4_real_or_decimal(&mut ret, &a, &b, true, false);
        assert_eq!((ret.flen(), ret.decimal()), (4, 1));

        b.set_flen(65);
        set_flen_decimal4_real_or_decimal(&mut ret, &a, &b, true, false);
        assert_eq!((ret.flen(), ret.decimal()), (MaxRealWidth, 1));
        set_flen_decimal4_real_or_decimal(&mut ret, &a, &b, false, false);
        assert_eq!((ret.flen(), ret.decimal()), (MaxDecimalWidth, 1));

        b.set_flen(UNSPECIFIED_LENGTH);
        set_flen_decimal4_real_or_decimal(&mut ret, &a, &b, true, false);
        assert_eq!((ret.flen(), ret.decimal()), (UNSPECIFIED_LENGTH, 1));

        b.set_decimal(UNSPECIFIED_LENGTH);
        set_flen_decimal4_real_or_decimal(&mut ret, &a, &b, true, false);
        assert_eq!(
            (ret.flen(), ret.decimal()),
            (UNSPECIFIED_LENGTH, UNSPECIFIED_LENGTH)
        );

        let mut b = field_type(2, 0);
        let mut ret = field_type(0, 0);
        set_flen_decimal4_real_or_decimal(&mut ret, &a, &b, true, true);
        assert_eq!((ret.flen(), ret.decimal()), (5, 1));

        b.set_flen(65);
        set_flen_decimal4_real_or_decimal(&mut ret, &a, &b, true, true);
        assert_eq!((ret.flen(), ret.decimal()), (MaxRealWidth, 1));
        set_flen_decimal4_real_or_decimal(&mut ret, &a, &b, false, true);
        assert_eq!((ret.flen(), ret.decimal()), (MaxDecimalWidth, 1));

        b.set_flen(UNSPECIFIED_LENGTH);
        set_flen_decimal4_real_or_decimal(&mut ret, &a, &b, true, true);
        assert_eq!((ret.flen(), ret.decimal()), (UNSPECIFIED_LENGTH, 1));

        b.set_decimal(UNSPECIFIED_LENGTH);
        set_flen_decimal4_real_or_decimal(&mut ret, &a, &b, true, true);
        assert_eq!(
            (ret.flen(), ret.decimal()),
            (UNSPECIFIED_LENGTH, UNSPECIFIED_LENGTH)
        );
    }

    #[test]
    fn int_plus_int_is_longlong() {
        let ret = infer_arithmetic_type("plus", &int_expr(1), &int_expr(2)).unwrap();
        assert_eq!(ret.code(), FieldTypeCode::LongLong);
        assert!(!ret.is_unsigned());
    }

    #[test]
    fn real_operand_promotes_to_double() {
        for op in ["plus", "minus", "mul", "mod"] {
            let ret = infer_arithmetic_type(op, &real_expr(1.5), &int_expr(1)).unwrap();
            assert_eq!(ret.code(), FieldTypeCode::Double, "op {op}");
        }
    }

    #[test]
    fn div_is_decimal_for_ints_real_for_reals() {
        let dec = infer_arithmetic_type("div", &int_expr(1), &int_expr(2)).unwrap();
        assert_eq!(dec.code(), FieldTypeCode::NewDecimal);
        // int/int: decimal = 0 + div_precision_increment(4).
        assert_eq!(dec.decimal(), 4);

        let real = infer_arithmetic_type("div", &real_expr(1.0), &int_expr(2)).unwrap();
        assert_eq!(real.code(), FieldTypeCode::Double);
        assert_eq!(real.decimal(), UNSPECIFIED_LENGTH);
        assert_eq!(real.flen(), MaxRealWidth);
    }

    #[test]
    fn div_uses_the_statement_precision_increment() {
        let field_type = FieldTypeBuilder::new()
            .with_code(FieldTypeCode::NewDecimal)
            .flen_set(10)
            .decimal_set(2)
            .build();
        let lhs = Expression::Column(crate::column::Column::new(0, field_type));
        let ret = infer_arithmetic_type_with_context("div", &lhs, &int_expr(2), false, 10).unwrap();
        assert_eq!((ret.flen(), ret.decimal()), (20, 12));
    }

    #[test]
    fn intdiv_is_always_int() {
        let ret = infer_arithmetic_type("intdiv", &real_expr(1.5), &int_expr(2)).unwrap();
        assert_eq!(ret.code(), FieldTypeCode::LongLong);
    }

    #[test]
    fn unsigned_propagation() {
        let mut u_ft = FieldTypeBuilder::new()
            .with_code(FieldTypeCode::LongLong)
            .add_flags(FieldTypeFlags::UNSIGNED)
            .flen_set(MaxIntWidth)
            .decimal_set(0)
            .build();
        u_ft.set_flen(MaxIntWidth);
        let u = Expression::Constant(Constant::new(Datum::UInt(1), u_ft));

        // plus/mul/intdiv: unsigned if either side is unsigned.
        for op in ["plus", "mul", "intdiv"] {
            let ret = infer_arithmetic_type(op, &int_expr(1), &u).unwrap();
            assert!(ret.is_unsigned(), "op {op}");
        }
        // mod: unsigned iff the LHS is unsigned.
        assert!(!infer_arithmetic_type("mod", &int_expr(1), &u)
            .unwrap()
            .is_unsigned());
        assert!(infer_arithmetic_type("mod", &u, &int_expr(1))
            .unwrap()
            .is_unsigned());
    }

    #[test]
    fn no_unsigned_subtraction_removes_the_unsigned_result_flag() {
        let unsigned = uint_expr(0);
        let signed = int_expr(1);
        assert!(infer_arithmetic_type("minus", &unsigned, &signed)
            .unwrap()
            .is_unsigned());
        assert!(
            !infer_arithmetic_type_with_mode("minus", &unsigned, &signed, true)
                .unwrap()
                .is_unsigned()
        );
    }

    #[test]
    fn non_arithmetic_name_is_none() {
        assert!(infer_arithmetic_type("eq", &int_expr(1), &int_expr(1)).is_none());
    }
}
