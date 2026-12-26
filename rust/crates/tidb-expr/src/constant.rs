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

//! `pkg/expression/constant.go`: the `Constant` expression node and its
//! `ParamMarker`.
//!
//! Includes structural methods, canonical hash bytes and contextual datum
//! evaluation with current parameters, deferred expressions, statement
//! conversion flags and warnings. Typed evaluation, contextual type inference,
//! comparison, display and memory accounting remain incomplete.

use tidb_datatype::RuntimeCollator;
use std::hash::{Hash, Hasher};

use tidb_exprctx::context::EvalError;
use crate::expr_collation::CollationInfo;
use crate::expression::{ConstLevel, Expression, CONSTANT_FLAG, PARAMETER_FLAG};
use tidb_codec::{encode_int, hash_code};
use tidb_datatype::{Datum, FieldType, FieldTypeCode};

/// Go `ParamMarker`: a reference to a placeholder parameter in a prepared
/// statement, by its position in `sessionVars.PreparedParams`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ParamMarker {
    /// Go `order`: the parameter's index.
    pub order: i64,
}

/// Go `Constant`: a literal (or deferred/parameter) constant value.
#[derive(Clone, Debug, Default)]
pub struct Constant {
    /// Go `Value`: the constant's datum.
    pub value: Datum,

    /// Go `RetType` (a `*types.FieldType`; `None` mirrors a nil pointer).
    pub ret_type: Option<tidb_datatype::SharedFieldType>,

    /// Go `DeferredExpr`: a deferred non-deterministic function, evaluated
    /// lazily when a plan-cache entry is reused.
    pub deferred_expr: Option<Box<Expression>>,

    /// Go `ParamMarker`: set when this constant references an `EXECUTE`
    /// parameter / user variable.
    pub param_marker: Option<ParamMarker>,

    /// Lazily-filled `HashCode` cache (Go `hashcode`).
    hashcode: Box<[u8]>,

    /// Go `SubqueryRefID`: the id of the original subquery column, for display.
    pub subquery_ref_id: i64,

    /// Go embedded `collationInfo`.
    pub collation: CollationInfo,
}

impl Constant {
    /// Go `cap(c.hashcode)`, for `MemoryUsage`.
    pub(crate) fn hashcode_capacity(&self) -> usize {
        self.hashcode.len()
    }

    /// Builds a plain literal constant with the given value and type.
    #[must_use]
    pub fn new(value: Datum, ret_type: FieldType) -> Self {
        Constant {
            value,
            ret_type: Some(tidb_datatype::SharedFieldType::new(ret_type)),
            ..Default::default()
        }
    }

    /// Replaces the execute-time value of a cached parameter/deferred
    /// constant and invalidates the value-derived hash.
    ///
    /// Go evaluates `ParamMarker`/`DeferredExpr` again when
    /// `RebuildPlan4CachedPlan` reuses a physical plan.  A Rust cached plan
    /// performs the same mutation on its private clone; retaining the old
    /// `HashCode` would make expression equality disagree with the rebound
    /// datum.
    pub fn replace_cached_value(&mut self, value: Datum) {
        self.value = value;
        self.hashcode = Box::default();
    }

    /// Go `NewOne`: the unsigned `TINYINT(1)` constant used by boolean
    /// rewrites without triggering integral promotion.
    #[must_use]
    pub fn new_one() -> Self {
        Self::new(Datum::Int(1), specific_tiny_int_type(true))
    }

    /// Go `NewZero`: the unsigned `TINYINT(0)` constant used by boolean
    /// rewrites without triggering integral promotion.
    #[must_use]
    pub fn new_zero() -> Self {
        Self::new(Datum::Int(0), specific_tiny_int_type(true))
    }

    /// Go `NewNull`: a NULL constant declared as signed `TINYINT(1)`.
    #[must_use]
    pub fn new_null() -> Self {
        Self::new(Datum::Null, specific_tiny_int_type(false))
    }

    /// Go `GetStaticType`: the declared result type (`None` for a nil pointer).
    /// The context-dependent `GetType` param-type inference is deferred.
    #[must_use]
    pub fn get_static_type(&self) -> Option<&FieldType> {
        self.ret_type.as_deref()
    }

    /// Go `Constant.GetType`: parameters derive their type from this execution.
    pub fn get_type(
        &self,
        ctx: &dyn crate::Columns,
    ) -> Result<std::borrow::Cow<'_, FieldType>, EvalError> {
        if let Some(marker) = self.param_marker {
            let order = usize::try_from(marker.order)
                .map_err(|_| EvalError::Unsupported("unbound prepared parameter"))?;
            return Ok(std::borrow::Cow::Owned(
                tidb_datatype::infer_param_type_from_datum(&ctx.param_value(order)?),
            ));
        }
        self.ret_type
            .as_deref()
            .map(std::borrow::Cow::Borrowed)
            .ok_or(EvalError::Unsupported("constant has no result type"))
    }

    /// Evaluates Go's typed Constant entrypoint in its current result domain.
    /// Typed evaluation reads the raw deferred value; generic Eval's ConvertTo
    /// would incorrectly fit decimal shape and alter conversion diagnostics.
    pub fn eval_typed_on_row(
        &self,
        ctx: &dyn crate::Columns,
        row: tidb_chunk::row::Row<'_>,
    ) -> Result<Datum, EvalError> {
        self.eval_typed_as_on_row(ctx, row, self.get_type(ctx)?.eval_type())
    }

    /// Calls the requested typed entrypoint, which can differ from this
    /// constant's own type when a deferred parent forwards vector evaluation.
    pub fn eval_typed_as_on_row(
        &self,
        ctx: &dyn crate::Columns,
        row: tidb_chunk::row::Row<'_>,
        target: tidb_datatype::EvalType,
    ) -> Result<Datum, EvalError> {
        use tidb_datatype::EvalType;
        // A parameter's type is inferred from the value read here (Go
        // `GetType` over `ParamMarker.GetUserVar`), so it is read once.
        let (field, value) = if let Some(marker) = self.param_marker {
            let order = usize::try_from(marker.order)
                .map_err(|_| EvalError::Unsupported("unbound prepared parameter"))?;
            let value = ctx.param_value(order)?;
            (std::borrow::Cow::Owned(tidb_datatype::infer_param_type_from_datum(&value)), value)
        } else {
            let field = self.get_type(ctx)?;
            let value = match self.deferred_expr.as_deref() {
                Some(deferred) => deferred.eval(ctx, row)?,
                None => self.value.clone(),
            };
            (field, value)
        };
        if field.code() == FieldTypeCode::Null || value.is_null() {
            return Ok(Datum::Null);
        }
        // An integer constant's value is its `EvalInt`; the conversions below
        // read the statement's flags and zone.
        if target == EvalType::Int && matches!(value, Datum::Int(_) | Datum::UInt(_)) && !field.is_hybrid() {
            return Ok(Datum::Int(value.get_int64()));
        }
        let warnings = ConversionWarnings(ctx);
        let zone = ctx.time_zone();
        let context = tidb_datatype::ConversionContext::new(
            ctx.type_flags(),
            tidb_datatype::ConversionLocation::from_time_zone(&zone),
            &warnings,
        );
        let convert = |value: &Datum, code| -> Result<Datum, EvalError> {
            let converted = value
                .convert_to_in_context(&FieldType::new(code), &context, &zone)
                .map_err(|_| {
                    EvalError::Unsupported("typed constant conversion cannot be represented")
                })?;
            if let Some(error) = converted.error {
                return Err(EvalError::Conversion(error));
            }
            Ok(converted.value)
        };
        match target {
            EvalType::Int => match value {
                Datum::Bit(value) | Datum::BinaryLiteral(value) => {
                    let (value, error) = value.to_int_with_context(&context);
                    if let Some(error) = error {
                        return Err(EvalError::Conversion(error));
                    }
                    Ok(Datum::Int(value as i64))
                }
                value if field.is_hybrid() || matches!(value, Datum::String(_)) => {
                    convert(&value, FieldTypeCode::LongLong)
                }
                value => Ok(Datum::Int(value.get_int64())),
            },
            EvalType::Real => match value {
                Datum::BinaryLiteral(value) => {
                    let (value, error) = value.to_int_with_context(&context);
                    if let Some(error) = error {
                        return Err(EvalError::Conversion(error));
                    }
                    Ok(Datum::Real(value as f64))
                }
                value if field.is_hybrid() || matches!(value, Datum::String(_)) => {
                    convert(&value, FieldTypeCode::Double)
                }
                Datum::Real(value) | Datum::Float32(value) => Ok(Datum::Real(value)),
                _ => Err(EvalError::Unsupported("constant is not in its real domain")),
            },
            EvalType::String => Ok(Datum::String(tidb_datatype::StringDatum::new(
                value.sql_bytes().map_err(|_| {
                    EvalError::Unsupported("constant cannot be converted to string")
                })?,
                field
                    .runtime_collator_with_mode(true)
                    .new_collation()
                    .unwrap_or(tidb_charset::Collation::Binary),
            ))),
            EvalType::Decimal => {
                let (value, error) = value.to_decimal_with_context(&context).map_err(|_| {
                    EvalError::Unsupported("constant cannot be converted to decimal")
                })?;
                if let Some(error) = error {
                    return Err(EvalError::Conversion(error));
                }
                adjust_decimal(Datum::Decimal(value), Some(&field))
            }
            EvalType::Datetime | EvalType::Timestamp if matches!(value, Datum::Time(_)) => {
                Ok(value)
            }
            EvalType::Duration if matches!(value, Datum::Duration(_)) => Ok(value),
            EvalType::Json if matches!(value, Datum::Json(_)) => Ok(value),
            EvalType::VectorFloat32 if matches!(value, Datum::VectorFloat32(_)) => Ok(value),
            _ => Err(EvalError::Unsupported(
                "constant is not in its declared evaluation domain",
            )),
        }
    }

    /// Go `IsCorrelated`: a constant is never correlated.
    #[must_use]
    pub fn is_correlated(&self) -> bool {
        false
    }

    /// Go `ConstLevel`: a deferred or parameter constant is constant only within
    /// one context; a plain literal is strictly constant.
    #[must_use]
    pub fn const_level(&self) -> ConstLevel {
        if self.deferred_expr.is_some() || self.param_marker.is_some() {
            ConstLevel::ONLY_IN_CONTEXT
        } else {
            ConstLevel::STRICT
        }
    }

    /// A context-independent literal value. Parameter snapshots are not
    /// literals: using them for specialization would freeze one execution.
    #[must_use]
    pub fn literal_value(&self) -> Option<&Datum> {
        (self.const_level() == ConstLevel::STRICT).then_some(&self.value)
    }

    /// Evaluates without prepared parameters. Dynamic constants fail rather
    /// than silently returning the saved planning-time value.
    pub fn eval(&self) -> Result<Datum, EvalError> {
        self.eval_in(&crate::NoColumns)
    }

    /// Go `Constant.getLazyDatum/Eval`: lazy values come from this execution,
    /// while the planning value and expression remain immutable.
    /// A stored value comes back as it is; only the typed `EvalDecimal` gives a
    /// decimal its result type's scale.
    pub fn eval_in(&self, ctx: &dyn crate::Columns) -> Result<Datum, EvalError> {
        self.eval_lazy_in(ctx, |expression| {
            crate::eval_expression_once(expression, ctx)
        })
        .map_err(|(_, error)| error)
    }

    /// Go Constant.Eval returns a saved or unconverted Datum alongside an error.
    /// Rewrites that mutate Value must retain it without evaluating twice.
    /// Keep the caller's row, avoiding a new empty chunk at every deferred node.
    pub(crate) fn eval_on_row_with_error_value(
        &self,
        ctx: &dyn crate::Columns,
        row: tidb_chunk::row::Row<'_>,
    ) -> Result<Datum, (Datum, EvalError)> {
        let value = self.eval_lazy_in(ctx, |expression| expression.eval(ctx, row))?;
        if self.param_marker.is_some() || self.deferred_expr.is_some() {
            return Ok(value);
        }
        // A stored value is read here as Go's typed `EvalDecimal` reads it:
        // through `adjustDecimal`.
        let target = self
            .ret_type
            .as_deref()
            .filter(|target| target.code() == tidb_datatype::FieldTypeCode::NewDecimal);
        adjust_decimal(value, target).map_err(|error| (self.value.clone(), error))
    }

    /// What a function reads of a constant argument: Go's typed `EvalInt`,
    /// `EvalString` and their kin over `getLazyDatum`, which take a deferred
    /// value as it is. Only the generic [`Self::eval_in`] converts it to the
    /// constant's own type.
    pub(crate) fn eval_arg(
        &self,
        ctx: &dyn crate::Columns,
        row: tidb_chunk::row::Row<'_>,
    ) -> Result<Datum, EvalError> {
        match self.deferred_expr.as_deref() {
            Some(deferred) if self.param_marker.is_none() => deferred
                .eval_arg(ctx, row)
                .and_then(|value| adjust_decimal(value, self.ret_type.as_deref())),
            _ => self
                .eval_on_row_with_error_value(ctx, row)
                .map_err(|(_, error)| error),
        }
    }

    fn eval_lazy_in(
        &self,
        ctx: &dyn crate::Columns,
        evaluate_deferred: impl FnOnce(&Expression) -> Result<Datum, EvalError>,
    ) -> Result<Datum, (Datum, EvalError)> {
        let value = if let Some(marker) = self.param_marker {
            let order = usize::try_from(marker.order).map_err(|_| {
                (
                    self.value.clone(),
                    EvalError::Unsupported("unbound prepared parameter"),
                )
            })?;
            ctx.param_value(order)
                .map_err(|error| (self.value.clone(), error))?
        } else if let Some(deferred) = self.deferred_expr.as_deref() {
            evaluate_deferred(deferred).map_err(|error| (self.value.clone(), error))?
        } else {
            return Ok(self.value.clone());
        };
        if self.deferred_expr.is_none() || value.is_null() {
            return Ok(value);
        }
        let target = self.ret_type.as_deref().ok_or_else(|| {
            (
                value.clone(),
                EvalError::Unsupported("deferred constant has no result type"),
            )
        })?;
        if matches!(value, Datum::Decimal(_)) {
            return adjust_decimal(value, Some(target)).map_err(|error| (self.value.clone(), error));
        }
        let warnings = ConversionWarnings(ctx);
        let zone = ctx.time_zone();
        let context = tidb_datatype::ConversionContext::new(
            ctx.type_flags(),
            tidb_datatype::ConversionLocation::from_time_zone(&zone),
            &warnings,
        );
        let converted = value
            .convert_to_in_context(target, &context, &zone)
            .map_err(|_| {
                (
                    value.clone(),
                    EvalError::Unsupported(
                        "deferred conversion diagnostic routing is not yet ported",
                    ),
                )
            })?;
        if let Some(error) = converted.error {
            return Err((value, EvalError::Conversion(error)));
        }
        Ok(converted.value)
    }

    /// Go `HashCode` (= `getHashCode(false)`), cached on first call:
    /// - a deferred constant hashes as its deferred expression;
    /// - a parameter hashes as `[parameterFlag, EncodeInt(order)]`;
    /// - a plain literal hashes as `[constantFlag, HashCode(Value)]`.
    pub fn hash_code(&mut self) -> &[u8] {
        if self.hashcode.is_empty() {
            let mut code = Vec::new();
            self.write_hash_code(&mut code);
            self.hashcode = code.into();
        }
        &self.hashcode
    }

    /// Writes the exact same bytes as [`Self::hash_code`] into `out` without
    /// requiring `&mut self` or cloning the constant.
    pub fn write_hash_code(&self, out: &mut Vec<u8>) {
        if !self.hashcode.is_empty() {
            out.extend_from_slice(&self.hashcode);
            return;
        }
        if let Some(deferred) = &self.deferred_expr {
            deferred.write_hash_code(out);
        } else if let Some(param) = self.param_marker {
            out.push(PARAMETER_FLAG);
            encode_int(out, param.order);
        } else {
            out.push(CONSTANT_FLAG);
            out.extend_from_slice(&hash_code(&self.value));
        }
    }

    /// Go `Constant.CanonicalHashCode`: use canonical child bytes for a
    /// deferred expression and the ordinary value hash for literals and
    /// parameters. Constants have no commutative rewrite of their own.
    #[must_use]
    pub fn canonical_hash_code(&self) -> Vec<u8> {
        if let Some(deferred) = &self.deferred_expr {
            return deferred.canonical_hash_code();
        }
        if let Some(param) = self.param_marker {
            let mut bytes = Vec::with_capacity(9);
            bytes.push(PARAMETER_FLAG);
            encode_int(&mut bytes, param.order);
            return bytes;
        }
        let mut bytes = Vec::with_capacity(1 + 9);
        bytes.push(CONSTANT_FLAG);
        bytes.extend_from_slice(&hash_code(&self.value));
        bytes
    }

    /// Go `Constant.Hash64`: hashes every field that participates in
    /// [`Self::equals`] while deliberately ignoring the byte-cache and
    /// `SubqueryRefID`, as the source does.
    #[must_use]
    pub fn hash64(&self) -> u64 {
        let mut hasher = Fnv64::default();
        hash_constant(self, &mut hasher);
        hasher.finish()
    }

    /// Go `Constant.Equals`: structural equality for plan hash/equality keys.
    /// This is distinct from Go `Constant.Equal(ctx, expr)`, which evaluates
    /// values through an `EvalContext` and remains deferred.
    #[must_use]
    pub fn equals(&self, other: &Self) -> bool {
        self.ret_type == other.ret_type
            && self.collation == other.collation
            && optional_expression_equals(&self.deferred_expr, &other.deferred_expr)
            && self.param_marker == other.param_marker
            && datum_equals(&self.value, &other.value)
    }
}

pub(crate) fn constant_decimal_error(error: tidb_datatype::DecimalError) -> EvalError {
    use tidb_datatype::DecimalError;
    EvalError::Conversion(match error {
        DecimalError::Truncated => tidb_datatype::types_errors::ERR_TRUNCATED.clone(),
        DecimalError::Overflow => tidb_datatype::types_errors::ERR_OVERFLOW.clone(),
        DecimalError::BadNumber => tidb_datatype::types_errors::ERR_BAD_NUMBER.clone(),
        DecimalError::TruncatedWrongValue => tidb_parser_types::parser_types_errors::ERR_TRUNCATED_WRONG_VALUE.clone(),
    })
}

/// Go `Constant.adjustDecimal`: a decimal whose fraction is shorter than its
/// result type's scale is padded to it. It neither narrows precision nor
/// rounds away existing fractional digits.
fn adjust_decimal(value: Datum, target: Option<&FieldType>) -> Result<Datum, EvalError> {
    match (value, target) {
        (Datum::Decimal(value), Some(target)) if i64::from(value.precision_and_frac().1) < target.decimal() => {
            round_decimal(&value, target.decimal() as i32, true).map(Datum::Decimal)
        }
        (value, _) => Ok(value),
    }
}

/// [`tidb_datatype::Decimal::round_with_error`] with its error as the
/// expression's.
pub(crate) fn round_decimal(value: &tidb_datatype::Decimal, scale: i32, round: bool) -> Result<tidb_datatype::Decimal, EvalError> {
    use tidb_datatype::{DecimalCodecWarning, DecimalError};
    value.round_with_error(scale, round).map_err(|error| {
        constant_decimal_error(match error {
            DecimalCodecWarning::Truncated => DecimalError::Truncated,
            DecimalCodecWarning::Overflow => DecimalError::Overflow,
        })
    })
}

/// Borrow the active evaluator's warning sink; no per-conversion warning store.
pub struct ConversionWarnings<'a, C: ?Sized>(pub &'a C);

impl<C: crate::Columns + ?Sized> tidb_context::ConversionWarningAppender
    for ConversionWarnings<'_, C>
{
    fn append_conversion_warning(&self, warning: tidb_terror::TerrorError) {
        let warning = warning.to_sql_error();
        self.0.append_sql_warn(tidb_context::SqlWarn::from_error(
            tidb_context::WarningLevel::Warning,
            warning.code,
            warning.message.clone(),
            warning.identity,
        ));
    }
}

const FNV_OFFSET_64: u64 = 14_695_981_039_346_656_037;
const FNV_PRIME_64: u64 = 1_099_511_628_211;

struct Fnv64(u64);

impl Default for Fnv64 {
    fn default() -> Self {
        Self(FNV_OFFSET_64)
    }
}

impl Hasher for Fnv64 {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 ^= u64::from(*byte);
            self.0 = self.0.wrapping_mul(FNV_PRIME_64);
        }
    }
}

fn hash_constant(constant: &Constant, hasher: &mut Fnv64) {
    hash_optional_field_type(constant.ret_type.as_deref(), hasher);
    hash_collation(&constant.collation, hasher);
    if let Some(deferred) = &constant.deferred_expr {
        1_u8.hash(hasher);
        hash_expression(deferred, hasher);
    } else if let Some(param) = constant.param_marker {
        PARAMETER_FLAG.hash(hasher);
        param.order.hash(hasher);
    } else {
        CONSTANT_FLAG.hash(hasher);
        hash_code(&constant.value).hash(hasher);
    }
}

fn hash_expression(expression: &Expression, hasher: &mut Fnv64) {
    match expression {
        Expression::Constant(constant) => {
            0_u8.hash(hasher);
            hash_constant(constant, hasher);
        }
        Expression::Column(column) => {
            1_u8.hash(hasher);
            hash_column(column, hasher);
        }
        Expression::CorrelatedColumn(column) => {
            2_u8.hash(hasher);
            hash_column(&column.column, hasher);
        }
        Expression::ScalarFunction(function) => {
            3_u8.hash(hasher);
            function.func_name.lowercase().hash(hasher);
            hash_optional_field_type(function.ret_type.as_deref(), hasher);
            function.args.len().hash(hasher);
            for argument in &function.args {
                hash_expression(argument, hasher);
            }
        }
        Expression::ScalarSubQuery(subquery) => {
            crate::expression::SCALAR_SUB_Q_FLAG.hash(hasher);
            subquery.scalar_subquery_col_id.hash(hasher);
        }
    }
}

fn hash_column(column: &crate::column::Column, hasher: &mut Fnv64) {
    hash_optional_field_type(column.ret_type.as_deref(), hasher);
    column.id.hash(hasher);
    column.unique_id.hash(hasher);
    column.index.hash(hasher);
    match &column.virtual_expr {
        Some(expression) => {
            1_u8.hash(hasher);
            hash_expression(expression, hasher);
        }
        None => 0_u8.hash(hasher),
    }
    column.orig_name.hash(hasher);
    column.is_hidden.hash(hasher);
    column.is_prefix.hash(hasher);
    column.in_operand.hash(hasher);
    hash_collation(&column.collation, hasher);
    column.correlated_col_unique_id.hash(hasher);
}

fn hash_optional_field_type(field_type: Option<&FieldType>, hasher: &mut Fnv64) {
    match field_type {
        Some(field_type) => {
            1_u8.hash(hasher);
            field_type.hash(hasher);
        }
        None => 0_u8.hash(hasher),
    }
}

fn hash_collation(collation: &CollationInfo, hasher: &mut Fnv64) {
    collation.coercibility().0.hash(hasher);
    collation.has_coercibility().hash(hasher);
    collation.repertoire().0.hash(hasher);
    let (charset, name) = collation.charset_and_collation();
    charset.hash(hasher);
    name.hash(hasher);
    collation.is_explicit_charset().hash(hasher);
}

pub(crate) fn optional_expression_equals(
    left: &Option<Box<Expression>>,
    right: &Option<Box<Expression>>,
) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => expression_equals(left, right),
        (None, None) => true,
        _ => false,
    }
}

pub(crate) fn expression_equals(left: &Expression, right: &Expression) -> bool {
    match (left, right) {
        (Expression::Constant(left), Expression::Constant(right)) => left.equals(right),
        (Expression::Column(left), Expression::Column(right)) => column_equals(left, right),
        (Expression::CorrelatedColumn(left), Expression::CorrelatedColumn(right)) => {
            column_equals(&left.column, &right.column)
        }
        (Expression::ScalarFunction(left), Expression::ScalarFunction(right)) => {
            left.func_name.lowercase() == right.func_name.lowercase()
                && left.ret_type == right.ret_type
                && left.args.len() == right.args.len()
                && left
                    .args
                    .iter()
                    .zip(&right.args)
                    .all(|(left, right)| expression_equals(left, right))
        }
        _ => false,
    }
}

fn column_equals(left: &crate::column::Column, right: &crate::column::Column) -> bool {
    left.ret_type == right.ret_type
        && optional_expression_equals(&left.virtual_expr, &right.virtual_expr)
        && left.id == right.id
        && left.unique_id == right.unique_id
        && left.index == right.index
        && left.orig_name == right.orig_name
        && left.is_hidden == right.is_hidden
        && left.is_prefix == right.is_prefix
        && left.in_operand == right.in_operand
        && left.collation == right.collation
        && left.correlated_col_unique_id == right.correlated_col_unique_id
}

fn datum_equals(left: &Datum, right: &Datum) -> bool {
    match (left, right) {
        (Datum::Real(left), Datum::Real(right)) | (Datum::Float32(left), Datum::Float32(right)) => {
            left.to_bits() == right.to_bits()
        }
        _ => left == right,
    }
}

fn specific_tiny_int_type(unsigned: bool) -> FieldType {
    FieldType::new(FieldTypeCode::Tiny)
        .with_unsigned(unsigned)
        .with_flen(1)
        .with_decimal(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_datatype::{Datum, FieldType, FieldTypeFlags};

    fn ft() -> FieldType {
        FieldType::new(FieldTypeCode::Long)
    }

    struct Parameters(Vec<Datum>);

    impl crate::Columns for Parameters {
        fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
            None
        }

        fn param_value(&self, order: usize) -> Result<Datum, EvalError> {
            self.0
                .get(order)
                .cloned()
                .ok_or(EvalError::Unsupported("unbound prepared parameter"))
        }
    }

    fn parameter(order: i64) -> Expression {
        let mut constant = Constant::new(Datum::Int(99), ft());
        constant.param_marker = Some(ParamMarker { order });
        Expression::Constant(constant)
    }

    fn scalar(name: &str, args: Vec<Expression>) -> Expression {
        crate::new_function::new_function_base(
            &crate::NoColumns,
            name,
            ft(),
            args,
        ).unwrap()
    }

    fn int(value: i64) -> Expression {
        Expression::Constant(Constant::new(Datum::Int(value), ft()))
    }

    #[test]
    fn prepared_constant_reads_current_typed_value_not_saved_literal() {
        let expression = parameter(0);
        for value in [
            Datum::Null,
            Datum::Int(-7),
            Datum::UInt(u64::MAX),
            Datum::Real(1.25),
            Datum::new_bytes_datum(vec![0, 255, 1]),
            Datum::Decimal(tidb_datatype::Decimal::from_scaled_i128(12340, 3)),
        ] {
            assert_eq!(
                crate::eval_expression_once(&expression, &Parameters(vec![value.clone()])).unwrap(),
                value,
            );
        }
        assert!(crate::eval_expression_once(&expression, &crate::NoColumns).is_err());
        assert!(
            crate::eval_expression_once(&parameter(-1), &Parameters(vec![Datum::Int(3)])).is_err()
        );
        assert!(
            crate::eval_expression_once(&parameter(1), &Parameters(vec![Datum::Int(3)])).is_err()
        );
        let Expression::Constant(saved) = expression else {
            unreachable!()
        };
        assert_eq!(saved.value, Datum::Int(99));
    }

    #[test]
    fn prepared_deferred_constant_converts_current_value_without_mutation() {
        let mut constant = Constant::new(Datum::Real(100.0), FieldType::new(FieldTypeCode::Double));
        constant.deferred_expr = Some(Box::new(scalar("plus", vec![parameter(0), int(1)])));
        for (value, expected) in [
            (Datum::Int(1), Datum::Real(2.0)),
            (Datum::Int(9), Datum::Real(10.0)),
            (Datum::Null, Datum::Null),
        ] {
            assert_eq!(
                constant.eval_in(&Parameters(vec![value])).unwrap(),
                expected
            );
        }
        assert_eq!(constant.value, Datum::Real(100.0));
        assert!(constant.literal_value().is_none());

        // getLazyDatum prioritizes ParamMarker; Eval still applies the
        // declared result conversion whenever DeferredExpr is present.
        constant.param_marker = Some(ParamMarker { order: 0 });
        assert_eq!(
            constant.eval_in(&Parameters(vec![Datum::Int(7)])).unwrap(),
            Datum::Real(7.0),
        );
    }

    #[test]
    fn prepared_deferred_decimal_only_extends_declared_fraction() {
        let mut constant = Constant::new(
            Datum::Null,
            FieldType::new(FieldTypeCode::NewDecimal).with_decimal(2),
        );
        constant.deferred_expr = Some(Box::new(parameter(0)));
        let context = Parameters(vec![Datum::Decimal(
            tidb_datatype::Decimal::from_scaled_i128(12345, 3),
        )]);
        assert_eq!(
            constant.eval_in(&context).unwrap().sql_string().unwrap(),
            "12.345",
        );
        constant.ret_type.as_deref_mut().unwrap().set_decimal(5);
        let Datum::Decimal(value) = constant.eval_in(&context).unwrap() else {
            panic!("deferred decimal lost its datum kind");
        };
        assert_eq!(value.to_string(), "12.34500");
        assert_eq!(value.precision_and_frac().1, 5);
    }

    #[test]
    fn prepared_folding_preserves_parameter_dependencies_in_lazy_functions() {
        let mut expression = crate::new_function::new_function_base(
            &crate::NoColumns,
            "if",
            ft(),
            vec![
                parameter(0),
                Expression::Constant(Constant::new(Datum::Int(7), ft())),
                Expression::Constant(Constant::new(Datum::Int(11), ft())),
            ],
        ).unwrap();
        crate::fold_constant_in_mode(
            &mut expression,
            &Parameters(vec![Datum::Int(1)]),
            crate::ConstantFoldMode::Normal,
        );
        for (input, expected) in [(Datum::Int(1), 7), (Datum::Int(0), 11), (Datum::Null, 11)] {
            assert_eq!(
                crate::eval_expression_once(&expression, &Parameters(vec![input])).unwrap(),
                Datum::Int(expected),
            );
        }
    }

    #[test]
    fn prepared_public_folding_keeps_nested_lazy_branches_live() {
        let ctx = Parameters(vec![Datum::Int(1)]);
        let builder = crate::expr_util::RealFunctionBuilder::new(&ctx);
        // Go EXECUTE results for parameters [0, 1, NULL, -2]. Compare with
        // those answers as well as the unfurled tree, not just two Rust paths.
        for (original, answers) in [
            (
                scalar("if", vec![parameter(0), int(7), int(11)]),
                [Some(11), Some(7), Some(11), Some(7)],
            ),
            (
                scalar("ifnull", vec![parameter(0), int(11)]),
                [Some(0), Some(1), Some(11), Some(-2)],
            ),
            (
                scalar("isnull", vec![parameter(0)]),
                [Some(0), Some(0), Some(1), Some(0)],
            ),
            (
                scalar("case", vec![parameter(0), int(7), int(11)]),
                [Some(11), Some(7), Some(11), Some(7)],
            ),
            (
                scalar("plus", vec![parameter(0), int(11)]),
                [Some(11), Some(12), None, Some(9)],
            ),
            (
                scalar(
                    "plus",
                    vec![scalar("if", vec![parameter(0), int(7), int(11)]), int(3)],
                ),
                [Some(14), Some(10), Some(14), Some(10)],
            ),
        ] {
            let folded = crate::expr_util::fold_constant(&original, &builder);
            for (value, expected) in [Datum::Int(0), Datum::Int(1), Datum::Null, Datum::Int(-2)]
                .into_iter()
                .zip(answers)
            {
                let ctx = Parameters(vec![value]);
                let expected = expected.map_or(Datum::Null, Datum::Int);
                assert_eq!(
                    crate::eval_expression_once(&original, &ctx).unwrap(),
                    expected
                );
                assert_eq!(
                    crate::eval_expression_once(&folded, &ctx).unwrap(),
                    expected,
                    "{original:?}",
                );
            }
        }
    }

    #[test]
    fn prepared_overflow_reports_current_operands() {
        let expression = scalar("plus", vec![parameter(0), int(1)]);
        let literal = scalar("plus", vec![int(i64::MAX), int(1)]);
        let expected = crate::eval_expression_once(&literal, &crate::NoColumns);
        assert!(expected.is_err());
        assert_eq!(
            crate::eval_expression_once(&expression, &Parameters(vec![Datum::Int(i64::MAX)])),
            expected,
        );
    }

    #[test]
    fn prepared_decimal_batch_specialization_does_not_use_saved_parameter() {
        use crate::column::Column;
        use tidb_chunk::chunk::Chunk;
        use tidb_datatype::Decimal;

        let mut decimal = FieldType::new(FieldTypeCode::NewDecimal);
        decimal.set_decimal(2);
        let column = |index: i64| {
            let mut column = Column::new(index + 1, decimal.clone());
            column.index = index;
            Expression::Column(column)
        };
        let mut marker = Constant::new(Datum::Int(1), ft());
        marker.param_marker = Some(ParamMarker { order: 0 });
        let minus = crate::new_function::new_function_base(
            &crate::NoColumns,
            "minus",
            decimal.clone(),
            vec![Expression::Constant(marker), column(1)],
        ).unwrap();
        let expression = crate::new_function::new_function_base(
            &crate::NoColumns,
            "mul",
            decimal.clone(),
            vec![column(0), minus],
        ).unwrap();
        let suite = crate::evaluator::EvaluatorSuite::new(vec![expression.clone()], false);
        for (value, coefficient) in [
            (Datum::Int(2), Some(175000)),
            (Datum::Null, None),
            (Datum::Int(1), Some(75000)),
            (Datum::Int(-2), Some(-225000)),
        ] {
            let ctx = Parameters(vec![value]);
            let mut input = Chunk::new_chunk_with_capacity(&[decimal.clone(), decimal.clone()], 1);
            input.append_datum(0, &Datum::Decimal(Decimal::from_scaled_i128(1000, 2)));
            input.append_datum(1, &Datum::Decimal(Decimal::from_scaled_i128(25, 2)));
            let expected = coefficient.map_or(Datum::Null, |value| {
                Datum::Decimal(Decimal::from_scaled_i128(value, 4))
            });
            assert_eq!(expression.eval(&ctx, input.get_row(0)).unwrap(), expected);
            let mut output = Chunk::new_chunk_with_capacity(std::slice::from_ref(&decimal), 1);
            suite.run(&ctx, &mut input, &mut output).unwrap();
            assert_eq!(output.get_row(0).get_datum(0, &decimal), expected);
        }
    }

    #[test]
    fn const_level_reflects_deferred_and_param() {
        let lit = Constant::new(Datum::Int(1), ft());
        assert_eq!(lit.const_level(), ConstLevel::STRICT);
        assert!(!lit.is_correlated());

        let mut param = Constant::new(Datum::Null, ft());
        param.param_marker = Some(ParamMarker { order: 3 });
        assert_eq!(param.const_level(), ConstLevel::ONLY_IN_CONTEXT);
    }

    #[test]
    fn literal_hash_code_is_flag_plus_value_encoding() {
        let mut c = Constant::new(Datum::Int(1), ft());
        let mut expected = vec![CONSTANT_FLAG];
        expected.extend_from_slice(&hash_code(&Datum::Int(1)));
        assert_eq!(c.hash_code(), expected.as_slice());
        // Cached.
        assert_eq!(c.hash_code(), expected.as_slice());
    }

    #[test]
    fn param_hash_code_is_flag_plus_order() {
        let mut c = Constant::new(Datum::Null, ft());
        c.param_marker = Some(ParamMarker { order: 5 });
        let mut expected = vec![PARAMETER_FLAG];
        encode_int(&mut expected, 5);
        assert_eq!(c.hash_code(), expected.as_slice());
    }

    #[test]
    fn parameter_evaluates_the_current_context_value() {
        let mut parameter = Constant::new(Datum::Int(7), ft());
        parameter.param_marker = Some(ParamMarker { order: 2 });
        for value in [Datum::Int(7), Datum::Int(11), Datum::Null] {
            let context = Parameters(vec![Datum::Null, Datum::Null, value.clone()]);
            assert_eq!(parameter.eval_in(&context).unwrap(), value);
        }
    }

    #[test]
    fn distinct_literals_hash_differently() {
        let mut a = Constant::new(Datum::Int(1), ft());
        let mut b = Constant::new(Datum::Int(2), ft());
        assert_ne!(a.hash_code(), b.hash_code());
    }

    #[test]
    fn clone_is_deep() {
        let mut c = Constant::new(Datum::Int(9), ft());
        c.subquery_ref_id = 7;
        let d = c.clone();
        assert_eq!(d.value, Datum::Int(9));
        assert_eq!(d.subquery_ref_id, 7);
    }

    /// Source: `pkg/expression/constant_test.go::TestSpecificConstant`.
    #[test]
    fn specific_constant_matches_source() {
        let cases = [
            (Constant::new_one(), Datum::Int(1), true),
            (Constant::new_zero(), Datum::Int(0), true),
            (Constant::new_null(), Datum::Null, false),
        ];

        for (constant, expected_value, expected_unsigned) in cases {
            assert_eq!(constant.value, expected_value);
            let ret_type = constant.ret_type.expect("specific constants have a type");
            assert_eq!(ret_type.code(), FieldTypeCode::Tiny);
            assert_eq!(ret_type.flen(), 1);
            assert_eq!(ret_type.decimal(), 0);
            assert_eq!(ret_type.is_unsigned(), expected_unsigned);
        }
    }

    /// Source: `pkg/expression/constant_test.go::TestConstantHashEquals`.
    #[test]
    fn constant_hash_equals_matches_source() {
        let int_type = FieldType::new(FieldTypeCode::LongLong)
            .with_added_flags(FieldTypeFlags::BINARY)
            .with_flen(20);
        let cst1 = Constant::new(Datum::Int(2333), int_type.clone());
        let mut cst2 = Constant::new(Datum::Int(2333), int_type);

        assert_eq!(cst1.hash64(), cst2.hash64());
        assert!(cst1.equals(&cst2));

        cst2.value = Datum::Int(2334);
        assert_ne!(cst1.hash64(), cst2.hash64());
        assert!(!cst1.equals(&cst2));

        cst2.value = Datum::Int(2333);
        cst2.ret_type = Some(tidb_datatype::SharedFieldType::new(FieldType::new(FieldTypeCode::VarString)));
        assert_ne!(cst1.hash64(), cst2.hash64());
        assert!(!cst1.equals(&cst2));
    }
}
