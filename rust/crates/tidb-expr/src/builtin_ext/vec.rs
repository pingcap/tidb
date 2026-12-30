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

//! Vector SQL functions from `pkg/expression/builtin_vec.go`.

use tidb_datatype::{DatumValueError, FieldType, FieldTypeCode, VectorFloat32};

use crate::{Datum, EvalError};

/// Go `castAsVectorFloat32FunctionClass`: text and vectors become a vector of
/// `dimensions`, any other `source` type is refused. A binary literal is text
/// here (`EvalString`), though a column refuses one (`Datum.ConvertTo`).
pub(crate) fn cast_as_vector_float32(
    value: &Datum,
    source: Option<&FieldType>,
    dimensions: Option<i64>,
) -> Result<Datum, EvalError> {
    let mut target = FieldType::new(FieldTypeCode::VectorFloat32);
    if let Some(dimensions) = dimensions {
        target.set_flen(dimensions);
    }
    let text;
    let value = if let Datum::BinaryLiteral(literal) = value {
        text = Datum::Bytes(literal.as_bytes().to_vec());
        &text
    } else {
        value
    };
    let converted = value
        .convert_to_in_context(&target, &tidb_datatype::ConversionContext::strict(), tidb_datatype::SessionTimeZone::utc_ref())
        .map_err(|error| match error {
            DatumValueError::Unsupported(_, _) => EvalError::Vector(format!(
                "cannot cast from {} to vector",
                source.map_or_else(
                    || tidb_datatype::type_str(tidb_datatype::infer_param_type_from_datum(value).code()),
                    |source| tidb_datatype::type_str(source.code()),
                )
            )),
            error => EvalError::Vector(error.to_string()),
        })?;
    match converted.error {
        None => Ok(converted.value),
        Some(error) => Err(EvalError::Vector(error.message().to_owned())),
    }
}

/// Go `WrapWithCastAsVectorFloat32` of an argument.
pub(super) fn vector(value: &Datum) -> Result<Option<VectorFloat32>, EvalError> {
    if matches!(value, Datum::Null) {
        return Ok(None);
    }
    match cast_as_vector_float32(value, None, None)? {
        Datum::VectorFloat32(value) => Ok(Some(value)),
        _ => unreachable!("a VectorFloat32 conversion returns a vector datum"),
    }
}

pub(crate) fn dims(value: &Datum) -> Result<Datum, EvalError> {
    Ok(vector(value)?.map_or(Datum::Null, |value| Datum::Int(value.len() as i64)))
}

pub(crate) fn distance(
    left: &Datum,
    right: &Datum,
    operation: impl FnOnce(&VectorFloat32, &VectorFloat32) -> Result<f64, tidb_datatype::VectorError>,
) -> Result<Datum, EvalError> {
    let Some(left) = vector(left)? else {
        return Ok(Datum::Null);
    };
    let Some(right) = vector(right)? else {
        return Ok(Datum::Null);
    };
    let result = operation(&left, &right).map_err(|error| EvalError::Vector(error.to_string()))?;
    Ok(if result.is_nan() {
        Datum::Null
    } else {
        Datum::Real(result)
    })
}

pub(crate) fn l2_norm(value: &Datum) -> Result<Datum, EvalError> {
    let Some(value) = vector(value)? else {
        return Ok(Datum::Null);
    };
    let norm = value.l2_norm();
    Ok(if norm.is_nan() {
        Datum::Null
    } else {
        Datum::Real(norm)
    })
}

pub(crate) fn from_text(value: &Datum) -> Result<Datum, EvalError> {
    let Some(bytes) = crate::arg_eval_type::eval_string(value)? else {
        return Ok(Datum::Null);
    };
    let text = std::str::from_utf8(&bytes).map_err(|error| EvalError::Vector(error.to_string()))?;
    VectorFloat32::parse(text)
        .map(Datum::new_vector_float32)
        .map_err(|error| EvalError::Vector(error.to_string()))
}

pub(crate) fn as_text(value: &Datum) -> Result<Datum, EvalError> {
    Ok(vector(value)?.map_or(Datum::Null, |value| Datum::new_string_datum(value.to_string())))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go's builtin test door over a context-free session.
    fn eval_builtin_func(name: &str, vals: &[Datum]) -> Option<Result<Datum, crate::EvalError>> {
        crate::tests::eval_builtin_func(name, vals, &crate::NoColumns)
    }

    fn vector(values: Vec<f32>) -> Datum {
        Datum::new_vector_float32(VectorFloat32::must_create(values))
    }

    #[test]
    fn vector_functions_follow_the_scalar_go_signatures() {
        assert_eq!(
            eval_builtin_func("VEC_DIMS", &[vector(vec![1.0, 2.0])]),
            Some(Ok(Datum::Int(2)))
        );
        assert_eq!(
            eval_builtin_func(
                "VEC_L1_DISTANCE",
                &[vector(vec![1.0, 2.0]), vector(vec![3.0, 5.0])]
            ),
            Some(Ok(Datum::Real(5.0)))
        );
        assert_eq!(
            eval_builtin_func(
                "VEC_L2_DISTANCE",
                &[vector(vec![0.0, 0.0]), vector(vec![3.0, 4.0])]
            ),
            Some(Ok(Datum::Real(5.0)))
        );
        assert_eq!(
            eval_builtin_func(
                "VEC_NEGATIVE_INNER_PRODUCT",
                &[vector(vec![1.0, 2.0]), vector(vec![3.0, 4.0])]
            ),
            Some(Ok(Datum::Real(-11.0)))
        );
        assert_eq!(
            eval_builtin_func("VEC_L2_NORM", &[vector(vec![3.0, 4.0])]),
            Some(Ok(Datum::Real(5.0)))
        );
        assert_eq!(
            eval_builtin_func("VEC_AS_TEXT", &[vector(vec![1.0, 2.0])]),
            Some(Ok(Datum::new_string_datum("[1,2]")))
        );
        assert_eq!(
            eval_builtin_func("VEC_FROM_TEXT", &[Datum::new_string_datum("[1,2]")]),
            Some(Ok(vector(vec![1.0, 2.0])))
        );
    }

    #[test]
    fn vector_functions_propagate_null_and_source_domain_errors() {
        assert_eq!(eval_builtin_func("VEC_DIMS", &[Datum::Null]), Some(Ok(Datum::Null)));
        assert_eq!(
            eval_builtin_func(
                "VEC_COSINE_DISTANCE",
                &[vector(vec![0.0]), vector(vec![1.0])]
            ),
            Some(Ok(Datum::Null))
        );
        assert!(matches!(
            eval_builtin_func("VEC_L2_DISTANCE", &[vector(vec![1.0]), vector(vec![1.0, 2.0])]),
            Some(Err(EvalError::Vector(message))) if message == "vectors have different dimensions: 1 and 2"
        ));
    }

    #[test]
    fn vector_functions_are_reachable_from_the_sql_expression_path() {
        let expression = tidb_ast::Expr::Func {
            name: "vec_l2_distance".into(),
            args: vec![
                tidb_ast::Expr::Func {
                    name: "vec_from_text".into(),
                    args: vec![tidb_ast::Expr::String("[0,0]".to_owned())],
                    origin_position: 0,
                },
                tidb_ast::Expr::Func {
                    name: "vec_from_text".into(),
                    args: vec![tidb_ast::Expr::String("[3,4]".to_owned())],
                    origin_position: 0,
                },
            ],
            origin_position: 0,
        };
        assert_eq!(
            crate::eval_in(&expression, &crate::NoColumns),
            Ok(Datum::Real(5.0))
        );
        let rewritten = crate::column_resolver::rewrite_expr(&expression).expect("vector rewrite");
        assert_eq!(
            rewritten.static_type().expect("vector result type").code(),
            FieldTypeCode::Double
        );
    }

    /// `builtinCastStringAsVectorFloat32Sig` reads its argument by
    /// `EvalString`, so `x'5b312c325d'` is the text `[1,2]`.
    #[test]
    fn a_binary_literal_is_vector_text() {
        let literal = Datum::BinaryLiteral(b"[1,2]".to_vec().into());
        assert_eq!(eval_builtin_func("VEC_DIMS", &[literal.clone()]), Some(Ok(Datum::Int(2))));
        assert_eq!(super::cast_as_vector_float32(&literal, None, Some(2)), Ok(vector(vec![1.0, 2.0])));
    }
}
