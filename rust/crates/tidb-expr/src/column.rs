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

//! `pkg/expression/column.go`: the `Column` expression node.
//!
//! Ported: the struct and its structural, context-free methods (static type,
//! column identity/equality, lazily-cached hash code, correlation/const-level).
//! `MemoryUsage` lives in `crate::memory_usage` with Go's struct sizes.
//! Includes row evaluation and correlated typed evaluation. Separate plain
//! column typed/vectorized entrypoints and the remaining display/index-remap
//! contracts still need a complete source audit.
//! Correlated columns share an execution-owned datum cell, matching Go's
//! pointer-sharing Clone contract.

use tidb_datatype::RuntimeCollator;
use std::hash::{Hash, Hasher};

use tidb_exprctx::context::EvalError;
use crate::expr_collation::CollationInfo;
use crate::expression::{ConstLevel, Expression, COLUMN_FLAG};
use crate::schema::Schema;
use std::sync::Arc;
use tidb_goruntime::sync::RwLock;
use tidb_chunk::row::Row;
use tidb_datatype::{Datum, FieldType};

/// Go `Column`: a reference to a column, by unique id, within a plan.
#[derive(Clone, Debug, Default)]
pub struct Column {
    /// The column's result type (Go `RetType`, a `*types.FieldType`; `None`
    /// mirrors a nil pointer, though a valid column always carries a type).
    pub ret_type: Option<tidb_datatype::SharedFieldType>,

    /// Go `ID`: distinguishes `ExtraHandleColumn` and indexes histograms; legacy.
    pub id: i64,

    /// Go `UniqueID`: the identity of this column reference (equality key).
    pub unique_id: i64,

    /// Go `Index`: the column's position in the evaluated row (may be unset/-1).
    pub index: i64,


    /// Go `VirtualExpr`: the generating expression for a virtual column.
    pub virtual_expr: Option<Box<Expression>>,

    /// Go `OrigName`.
    pub orig_name: tidb_ast::Name,

    /// Go `IsHidden`.
    pub is_hidden: bool,

    /// Go `IsPrefix`: whether this is a prefix column in an index.
    pub is_prefix: bool,

    /// Go `InOperand`: inner operand of a column-equal condition rewritten from
    /// `[not] in (subq)`.
    pub in_operand: bool,

    /// Lazily-filled `HashCode` cache (Go `hashcode`): nine bytes that start
    /// with the column flag, all zero before the first call.
    hashcode: [u8; 9],

    /// Go embedded `collationInfo`.
    pub collation: CollationInfo,

    /// Go `CorrelatedColUniqueID`.
    pub correlated_col_unique_id: i64,
}

/// Go `Column.String`, but for a hidden column's virtual expression.
impl std::fmt::Display for Column {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.orig_name.is_empty() {
            write!(f, "Column#{}", self.unique_id)
        } else {
            f.write_str(&self.orig_name)
        }
    }
}

impl Column {
    /// Go `cap(col.hashcode)`, for `MemoryUsage`.
    pub(crate) fn hashcode_capacity(&self) -> usize {
        if self.has_hash_code() { self.hashcode.len() } else { 0 }
    }

    /// Builds a column with the given `UniqueID` and result type; all other
    /// fields take their defaults. (The `hashcode` cache is private, so columns
    /// outside this crate are built through constructors like this rather than
    /// struct literals.)
    #[must_use]
    pub fn new(unique_id: i64, ret_type: FieldType) -> Self {
        Self::new_shared(unique_id, tidb_datatype::SharedFieldType::new(ret_type))
    }

    /// [`Self::new`] over a type another holder shares (Go points
    /// `RetType` at the table column's `FieldType`).
    #[must_use]
    pub fn new_shared(unique_id: i64, ret_type: tidb_datatype::SharedFieldType) -> Self {
        Column {
            unique_id,
            ret_type: Some(ret_type),
            ..Default::default()
        }
    }

    /// Go `ToInfo`: the column as a `model.ColumnInfo` holding its id and type.
    #[must_use]
    pub fn to_info(&self) -> tidb_model::ColumnInfo {
        let mut info = tidb_model::ColumnInfo {
            id: self.id,
            ..tidb_model::ColumnInfo::default()
        };
        if let Some(ret_type) = &self.ret_type {
            info.field_type = ret_type.clone().into_inner();
        }
        info
    }

    /// Go `RetType`, which is never nil there; bigint for a column without one.
    pub fn ret_type_or_bigint(&self) -> tidb_datatype::SharedFieldType {
        self.ret_type.clone().unwrap_or_else(|| {
            tidb_datatype::SharedFieldType::new(tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong))
        })
    }

    /// Go `GetStaticType` / `GetType` (the latter ignores its `EvalContext`),
    /// returning the column's result type (`None` for a nil `RetType`).
    #[must_use]
    pub fn get_static_type(&self) -> Option<&FieldType> {
        self.ret_type.as_deref()
    }

    /// Go `EqualColumn`: two columns are equal iff they share a `UniqueID`; any
    /// non-column expression is unequal.
    #[must_use]
    pub fn equal_column(&self, expr: &Expression) -> bool {
        match expr.as_column() {
            Some(other) => other.unique_id == self.unique_id,
            None => false,
        }
    }

    /// Go `EqualByExprAndID`: identity by `UniqueID`, or for generated columns,
    /// equality by matching scalar virtual expression plus result type.
    #[must_use]
    pub fn equal_by_expr_and_id(&self, expr: &Expression) -> bool {
        let Expression::Column(other) = expr else {
            return false;
        };
        self.equal_by_expr_and_id_column(other)
    }

    /// [`Self::equal_by_expr_and_id`] against a column: two expression
    /// indexes on the same expression own different hidden columns, and this
    /// treats them as one.
    #[must_use]
    pub fn equal_by_expr_and_id_column(&self, other: &Column) -> bool {
        other.unique_id == self.unique_id || self.same_virtual_expression(other)
    }

    /// Whether the two generated columns have the same scalar expression and Go result type.
    #[must_use]
    pub fn same_virtual_expression(&self, other: &Column) -> bool {
        // Go `col.RetType.Equal(newCol.RetType)`, which ignores every flag but
        // UNSIGNED: an expression index's hidden column carries the key flag
        // of its POSITION (`MultipleKeyFlag` when it leads a key), so the
        // hidden columns of one expression in two indexes differ in flags.
        let same_type = match (&self.ret_type, &other.ret_type) {
            (Some(left), Some(right)) => left.equal(right),
            (left, right) => left == right,
        };
        match (self.virtual_expr.as_deref(), other.virtual_expr.as_deref()) {
            (Some(left @ Expression::ScalarFunction(_)), Some(right)) => {
                same_type && left.equal(right)
            }
            _ => false,
        }
    }

    /// Go `Column.CleanHashCode`: drops the cached hash code, which a change
    /// of `UniqueID` leaves stale.
    pub fn clean_hash_code(&mut self) {
        self.hashcode = [0; 9];
    }

    /// Go `HashCode`: `[columnFlag, EncodeInt(UniqueID)]`, cached on first call.
    pub fn hash_code(&mut self) -> &[u8] {
        if !self.has_hash_code() {
            self.hashcode = Self::hash_code_of(self.unique_id);
        }
        &self.hashcode
    }

    const fn has_hash_code(&self) -> bool {
        self.hashcode[0] == COLUMN_FLAG
    }

    fn hash_code_of(unique_id: i64) -> [u8; 9] {
        let mut code = [COLUMN_FLAG; 9];
        code[1..].copy_from_slice(&tidb_codec::encode_int_to_cmp_uint(unique_id).to_be_bytes());
        code
    }

    /// [`Self::hash_code`] without `&mut self`: the cached code (Go
    /// `col.hashcode`, kept even after the unique id changes), else the code
    /// of this unique id.
    #[must_use]
    pub fn hash_code_array(&self) -> [u8; 9] {
        if self.has_hash_code() { self.hashcode } else { Self::hash_code_of(self.unique_id) }
    }

    /// Writes the exact same bytes as [`Self::hash_code`] into `out` without
    /// requiring `&mut self` or cloning the column.
    pub fn write_hash_code(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.hash_code_array());
    }

    /// Returns the exact same bytes as [`Self::hash_code`] without cloning `self`.
    #[must_use]
    pub fn hash_code_bytes(&self) -> Vec<u8> {
        self.hash_code_array().to_vec()
    }

    /// Go `Column.Hash64`: structural plan-key hash over every source field
    /// except the lazy `HashCode` cache.
    #[must_use]
    pub fn hash64(&self) -> u64 {
        let mut hasher = Fnv64::default();
        hash_column(self, &mut hasher);
        hasher.finish()
    }

    /// Go `Column.Equals`: structural plan-key equality. This is deliberately
    /// stricter than [`Self::equal_column`], whose execution identity is only
    /// `UniqueID`.
    #[must_use]
    pub fn equals(&self, other: &Self) -> bool {
        self.ret_type == other.ret_type
            && optional_expression_equals(&self.virtual_expr, &other.virtual_expr)
            && self.id == other.id
            && self.unique_id == other.unique_id
            && self.index == other.index
            && self.orig_name == other.orig_name
            && self.is_hidden == other.is_hidden
            && self.is_prefix == other.is_prefix
            && self.in_operand == other.in_operand
            && self.collation == other.collation
            && self.correlated_col_unique_id == other.correlated_col_unique_id
    }

    /// Go `IsCorrelated`: a plain column is never correlated.
    #[must_use]
    pub fn is_correlated(&self) -> bool {
        false
    }

    /// Go `ConstLevel`: a column is not constant.
    #[must_use]
    pub fn const_level(&self) -> ConstLevel {
        ConstLevel::NONE
    }

    /// Go `Column.Decorrelate`: a plain column is already decorrelated.
    #[must_use]
    pub fn decorrelate(&self) -> Expression {
        Expression::Column(self.clone())
    }

    /// Go `InColumnArray`: membership is column identity (`UniqueID`), not
    /// pointer identity or the legacy table-column `ID`.
    #[must_use]
    pub fn in_column_array(&self, columns: &[Column]) -> bool {
        columns
            .iter()
            .any(|column| column.unique_id == self.unique_id)
    }

    /// Go `ResolveIndicesByVirtualExpr`: resolve to an exact schema column by
    /// `UniqueID`; if no exact match exists, fall back to a matching generated
    /// column virtual expression.
    #[must_use]
    pub fn resolve_indices_by_virtual_expr(&self, schema: &Schema) -> Option<Column> {
        let mut resolved = self.clone();
        if resolved.resolve_indices_by_virtual_expr_in_place(schema) {
            Some(resolved)
        } else {
            None
        }
    }

    fn resolve_indices_by_virtual_expr_in_place(&mut self, schema: &Schema) -> bool {
        let mut fallback_idx = None;
        for (idx, schema_column) in schema.columns.iter().enumerate() {
            if schema_column.unique_id == self.unique_id {
                self.index = idx as i64;
                return true;
            }
            if fallback_idx.is_none() && schema_column.same_virtual_expression(self) {
                fallback_idx = Some(idx as i64);
            }
        }
        if let Some(idx) = fallback_idx {
            self.index = idx;
            true
        } else {
            false
        }
    }

    /// Go `Column.Eval`: read this column's cell (`row.GetDatum(Index, RetType)`).
    /// The `EvalContext` is unused, as in Go. A NULL-typed column evaluates as
    /// a string (`FieldType.EvalType`), so its non-NULL cell reads as Go
    /// `Column.EvalString` does.
    pub fn eval(&self, row: Row<'_>) -> Result<Datum, EvalError> {
        let ret_type = self
            .ret_type
            .as_deref()
            .ok_or(EvalError::Unsupported("column has no result type"))?;
        let index = usize::try_from(self.index)
            .map_err(|_| EvalError::Unsupported("column index is negative"))?;
        if index >= row.len() {
            return Err(EvalError::Unsupported(
                "column index is outside the input row",
            ));
        }
        let datum = row.get_datum(index, ret_type);
        if datum.is_null() && ret_type.code() == tidb_datatype::FieldTypeCode::Null && !row.is_null(index) {
            return Ok(Datum::new_collation_string_datum(row.get_bytes(index).to_vec(), ret_type.collation()));
        }
        Ok(datum)
    }
}

pub(crate) const FNV_OFFSET_64: u64 = 14_695_981_039_346_656_037;
pub(crate) const FNV_PRIME_64: u64 = 1_099_511_628_211;

pub(crate) struct Fnv64(u64);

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

fn hash_column(column: &Column, hasher: &mut Fnv64) {
    column.ret_type.hash(hasher);
    column.id.hash(hasher);
    column.unique_id.hash(hasher);
    column.index.hash(hasher);
    match &column.virtual_expr {
        Some(expression) => {
            1_u8.hash(hasher);
            expression_hash64(expression).hash(hasher);
        }
        None => 0_u8.hash(hasher),
    }
    column.orig_name.hash(hasher);
    column.is_hidden.hash(hasher);
    column.is_prefix.hash(hasher);
    column.in_operand.hash(hasher);
    column.collation.hash64().hash(hasher);
    column.correlated_col_unique_id.hash(hasher);
}

pub(crate) fn expression_hash64(expression: &Expression) -> u64 {
    match expression {
        Expression::Constant(constant) => constant.hash64(),
        Expression::Column(column) => column.hash64(),
        Expression::CorrelatedColumn(column) => {
            let mut hasher = Fnv64::default();
            6_u8.hash(&mut hasher);
            hash_column(&column.column, &mut hasher);
            hasher.finish()
        }
        Expression::ScalarFunction(function) => {
            let mut hasher = Fnv64::default();
            3_u8.hash(&mut hasher);
            function.func_name.lowercase().hash(&mut hasher);
            function.ret_type.hash(&mut hasher);
            function.args.len().hash(&mut hasher);
            for argument in &function.args {
                expression_hash64(argument).hash(&mut hasher);
            }
            hasher.finish()
        }
        // Go `ScalarSubQueryExpr.Hash64`: the flag and the output column id.
        Expression::ScalarSubQuery(subquery) => {
            let mut hasher = Fnv64::default();
            crate::expression::SCALAR_SUB_Q_FLAG.hash(&mut hasher);
            subquery.scalar_subquery_col_id.hash(&mut hasher);
            hasher.finish()
        }
    }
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
        (Expression::Column(left), Expression::Column(right)) => left.equals(right),
        (Expression::CorrelatedColumn(left), Expression::CorrelatedColumn(right)) => {
            left.column.equals(&right.column)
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
        // Go `ScalarSubQueryExpr.Equals`.
        (Expression::ScalarSubQuery(left), Expression::ScalarSubQuery(right)) => {
            left.equal(right)
        }
        _ => false,
    }
}

/// Go `Column2Exprs`: widen a column slice to the expression domain. Rust's
/// expression enum owns its variants, so this is the source operation with
/// the pointer-sharing detail translated into a clone.
#[must_use]
pub fn column_2_exprs(columns: &[Column]) -> Vec<Expression> {
    columns.iter().cloned().map(Expression::Column).collect()
}

/// The identity operation inside Go `ColInfo2Col`, separated from the model
/// wrapper: return the first plan column whose legacy table-column `ID`
/// equals the requested `ColumnInfo.ID`.
#[must_use]
pub fn column_by_id(columns: &[Column], id: i64) -> Option<&Column> {
    columns.iter().find(|column| column.id == id)
}

/// Go `GcColumnExprIsTidbShard`: whether a generated-column virtual expression
/// is exactly a `tidb_shard(...)` scalar function.
#[must_use]
pub fn gc_column_expr_is_tidb_shard(virtual_expr: Option<&Expression>) -> bool {
    match virtual_expr {
        Some(Expression::ScalarFunction(function)) => {
            function.func_name.lowercase() == "tidb_shard"
        }
        _ => false,
    }
}

/// Go `CorrelatedColumn`: a column reference bound to a value supplied by an
/// outer query (the correlated value lives in `Data`).
#[derive(Clone, Debug, Default)]
pub struct CorrelatedColumn {
    /// Go embedded `Column`.
    pub column: Column,
    /// Go `Data` (a `*types.Datum`): the shared current bound value, if any.
    ///
    /// Cloning a correlated column must clone the pointer, not the datum:
    /// `NestedLoopApplyExec` writes through `OuterSchema`, while expressions
    /// in the retained inner plan read through their own cloned column.
    pub data: Option<Arc<RwLock<Datum>>>,
}

impl CorrelatedColumn {
    /// Allocate the binding cell Go creates for a correlated expression.
    #[must_use]
    pub fn binding() -> Arc<RwLock<Datum>> {
        Arc::new(RwLock::new(Datum::Null))
    }

    /// Construct a correlated column with a live, initially-NULL binding.
    #[must_use]
    pub fn new(column: Column) -> Self {
        Self {
            column,
            data: Some(Self::binding()),
        }
    }

    /// Construct a correlated column whose binding starts with `value`.
    #[must_use]
    pub fn with_value(column: Column, value: Datum) -> Self {
        Self {
            column,
            data: Some(Arc::new(RwLock::new(value))),
        }
    }

    /// Write the current outer-row value through Go's shared `Data` pointer.
    pub fn bind(&self, value: Datum) {
        if let Some(data) = &self.data {
            *data
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = value;
        }
    }

    /// Go `IsCorrelated`: always true.
    #[must_use]
    pub fn is_correlated(&self) -> bool {
        true
    }

    /// Go `ConstLevel`: a correlated column is not constant.
    #[must_use]
    pub fn const_level(&self) -> ConstLevel {
        ConstLevel::NONE
    }

    /// Go `CorrelatedColumn.EqualColumn`: equal only to another correlated
    /// column whose embedded [`Column`] has the same `UniqueID`.
    #[must_use]
    pub fn equal_column(&self, expr: &Expression) -> bool {
        match expr {
            Expression::CorrelatedColumn(other) => self.column.unique_id == other.column.unique_id,
            _ => false,
        }
    }

    /// Go promoted `Column.HashCode`: hashes as the embedded column.
    pub fn hash_code(&mut self) -> &[u8] {
        self.column.hash_code()
    }

    /// Go promoted `Column.GetStaticType`.
    #[must_use]
    pub fn get_static_type(&self) -> Option<&FieldType> {
        self.column.get_static_type()
    }

    /// Go `CorrelatedColumn.Decorrelate`: replace with the embedded plain
    /// column only when the outer schema contains that column.
    #[must_use]
    pub fn decorrelate(&self, schema: &Schema) -> Expression {
        if schema.contains(&self.column) {
            Expression::Column(self.column.clone())
        } else {
            Expression::CorrelatedColumn(self.clone())
        }
    }

    /// Go `CorrelatedColumn.Eval`: returns the bound outer value (`*Data`).
    /// Go dereferences the `Data` pointer; a not-yet-bound column yields NULL.
    #[must_use]
    pub fn eval(&self) -> Datum {
        self.data.as_ref().map_or(Datum::Null, |data| {
            data.read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        })
    }

    /// Go's correlated typed entrypoints read the live binding. Only hybrid
    /// integer values and strings convert; decimal scale belongs to the bound
    /// datum and is not adjusted like a Constant's declared result scale.
    pub fn eval_typed(
        &self,
        ctx: &dyn crate::Columns,
        target: tidb_datatype::EvalType,
    ) -> Result<Datum, EvalError> {
        use tidb_datatype::{EvalType, FieldTypeCode, StringDatum};
        let value = self.eval();
        if value.is_null() {
            return Ok(value);
        }
        let field = self.get_static_type().ok_or(EvalError::Unsupported(
            "correlated column has no result type",
        ))?;
        if target == EvalType::Int && field.is_hybrid() {
            let warnings = crate::constant::ConversionWarnings(ctx);
            let zone = ctx.time_zone();
            let context = tidb_datatype::ConversionContext::new(
                ctx.type_flags(),
                tidb_datatype::ConversionLocation::from_time_zone(&zone),
                &warnings,
            );
            // ToInt64's MysqlBit case reinterprets the unsigned result. Other
            // hybrids use the signed conversion's normal bounds and errors.
            if let Datum::Bit(value) = value {
                let (integer, error) = value.to_int_with_context(&context);
                return error.map_or(Ok(Datum::Int(integer as i64)), |error| {
                    Err(EvalError::Conversion(error))
                });
            }
            let converted = value
                .convert_to_in_context(&FieldType::new(FieldTypeCode::LongLong), &context, &zone)
                .map_err(|_| EvalError::Unsupported("correlated integer conversion failed"))?;
            return converted.error.map_or(Ok(converted.value), |error| {
                Err(EvalError::Conversion(error))
            });
        }
        match (target, value) {
            (EvalType::Int, Datum::Int(value)) => Ok(Datum::Int(value)),
            (EvalType::Int, Datum::UInt(value)) => Ok(Datum::Int(value as i64)),
            (EvalType::Real, Datum::Real(value) | Datum::Float32(value)) => Ok(Datum::Real(value)),
            (EvalType::String, value) => Ok(Datum::String(StringDatum::new(
                value.sql_bytes().map_err(|_| {
                    EvalError::Unsupported("correlated value cannot be converted to string")
                })?,
                field
                    .runtime_collator_with_mode(true)
                    .new_collation()
                    .unwrap_or(tidb_charset::Collation::Binary),
            ))),
            (EvalType::Decimal, value @ Datum::Decimal(_))
            | (EvalType::Datetime | EvalType::Timestamp, value @ Datum::Time(_))
            | (EvalType::Duration, value @ Datum::Duration(_))
            | (EvalType::Json, value @ Datum::Json(_))
            | (EvalType::VectorFloat32, value @ Datum::VectorFloat32(_)) => Ok(value),
            _ => Err(EvalError::Unsupported(
                "correlated value is not in its requested evaluation domain",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use tidb_chunk::chunk::Chunk;
    use tidb_datatype::{
        from_go_time, parse_bit_str, Decimal, FieldType, FieldTypeCode, MySqlDuration,
        MysqlEnum, MysqlSet, Time, TimeType,
    };

    fn col(unique_id: i64) -> Column {
        Column {
            unique_id,
            ret_type: Some(tidb_datatype::SharedFieldType::new(FieldType::new(FieldTypeCode::Long))),
            ..Default::default()
        }
    }

    /// Go `ScalarSubQueryExpr.Equals`.
    #[test]
    fn a_scalar_subquery_equals_itself() {
        #[derive(Debug)]
        struct NoSubquery;
        impl crate::scalar_subquery::ScalarSubqueryEval for NoSubquery {
            fn get_col_val(&self, _: i64) -> Result<Datum, crate::EvalError> {
                Ok(Datum::Null)
            }
        }
        let subquery = |id| {
            Expression::ScalarSubQuery(Box::new(crate::scalar_subquery::ScalarSubQueryExpr::new(
                id,
                std::sync::Arc::new(NoSubquery),
                FieldType::new(FieldTypeCode::Long),
            )))
        };
        assert!(expression_equals(&subquery(1), &subquery(1)));
        assert!(!expression_equals(&subquery(1), &subquery(2)));
    }

    #[test]
    fn equality_is_by_unique_id() {
        let a = col(7);
        let a2 = col(7);
        let b = col(8);
        assert!(a.equal_column(&Expression::Column(a2)));
        assert!(!a.equal_column(&Expression::Column(b)));
    }

    /// Exact Go `TestColumnHashCode` vectors from `column_test.go`.
    #[test]
    fn test_column_hash_code() {
        for (unique_id, expected) in [
            (12, [0x01, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0c]),
            (2, [0x01, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02]),
        ] {
            let mut column = col(unique_id);
            assert_eq!(column.hash_code(), expected.as_slice());
            // Go caches the encoded bytes; a second call must be unchanged.
            assert_eq!(column.hash_code(), expected.as_slice());
        }
    }

    /// Exact Go `TestColumn2Expr`: five columns preserve their position and
    /// `EqualColumn` identity when widened to the expression domain.
    #[test]
    fn test_column2_expr() {
        let columns: Vec<_> = (0..5).map(col).collect();
        let expressions = column_2_exprs(&columns);
        assert_eq!(expressions.len(), columns.len());
        for (column, expression) in columns.iter().zip(&expressions) {
            assert!(column.equal_column(expression));
        }
    }

    /// Go `TestColInfo2Col`: lookup uses `ColumnInfo.ID` and returns the first
    /// matching plan column; an unknown ID returns nil/None.
    #[test]
    fn test_col_info2_col() {
        let columns = [
            Column {
                id: 0,
                unique_id: 10,
                ..Default::default()
            },
            Column {
                id: 1,
                unique_id: 11,
                ..Default::default()
            },
        ];
        let found = column_by_id(&columns, 0).expect("ID 0 must exist");
        assert!(std::ptr::eq(found, &columns[0]));
        assert!(column_by_id(&columns, 3).is_none());
    }

    /// Source: `pkg/expression/column_test.go::TestColumn` virtual-expression
    /// resolution branch.
    #[test]
    fn resolve_indices_by_virtual_expr_prefers_exact_unique_id() {
        let string_type = FieldType::new(FieldTypeCode::Varchar);
        let base = Column::new(10, string_type.clone());
        let virtual_expr = crate::new_function::new_function_base(
            &crate::NoColumns,
            "lower",
            string_type.clone(),
            vec![Expression::Column(base.clone())],
        ).unwrap();

        let expr_only = Column {
            unique_id: 12,
            ret_type: Some(tidb_datatype::SharedFieldType::new(string_type.clone())),
            virtual_expr: Some(Box::new(virtual_expr.clone())),
            ..Default::default()
        };
        let exact = Column {
            unique_id: 11,
            ret_type: Some(tidb_datatype::SharedFieldType::new(string_type.clone())),
            virtual_expr: Some(Box::new(virtual_expr.clone())),
            ..Default::default()
        };

        let target = Column {
            unique_id: 11,
            ret_type: Some(tidb_datatype::SharedFieldType::new(string_type.clone())),
            virtual_expr: Some(Box::new(virtual_expr.clone())),
            ..Default::default()
        };
        let resolved = target
            .resolve_indices_by_virtual_expr(&Schema::new(vec![expr_only.clone(), exact.clone()]))
            .expect("exact column id must resolve");
        assert_eq!(resolved.index, 1);

        let ambiguous = Column {
            unique_id: 13,
            ret_type: Some(tidb_datatype::SharedFieldType::new(string_type)),
            virtual_expr: Some(Box::new(virtual_expr)),
            ..Default::default()
        };
        let resolved = ambiguous
            .resolve_indices_by_virtual_expr(&Schema::new(vec![expr_only, exact]))
            .expect("virtual expr fallback must resolve");
        assert_eq!(resolved.index, 0);
    }

    /// Source: `pkg/expression/column_test.go::TestColHybird`.
    #[test]
    fn column_eval_preserves_hybrid_datums_from_rows() {
        fn eval_one(field_type: FieldType, datum: &Datum) -> Datum {
            let fields = [field_type.clone()];
            let mut chunk = Chunk::new(&fields, 1, 1);
            chunk.append_datum(0, datum);

            let mut column = Column::new(1, field_type);
            column.index = 0;
            column.eval(chunk.get_row(0)).expect("column eval")
        }

        let bit_type = FieldType::new(FieldTypeCode::Bit);
        for value in [0, 1, 7, 255, 1023] {
            let literal = parse_bit_str(&format!("0b{value:b}")).expect("source bit literal");
            let datum = Datum::new_mysql_bit(literal);
            assert_eq!(eval_one(bit_type.clone(), &datum), datum, "bit {value}");
        }

        let enum_type = FieldType::new(FieldTypeCode::Enum);
        for value in [0, 1, 7, 255, 1023] {
            let datum = Datum::new_enum(
                MysqlEnum::new(value.to_string(), value),
                enum_type.collation(),
            );
            assert_eq!(eval_one(enum_type.clone(), &datum), datum, "enum {value}");
        }

        let set_type = FieldType::new(FieldTypeCode::Set);
        for value in [0, 1, 7, 255, 1023] {
            let datum = Datum::new_set(
                MysqlSet::new(value.to_string(), value),
                set_type.collation(),
            );
            assert_eq!(eval_one(set_type.clone(), &datum), datum, "set {value}");
        }
    }

    /// Exact Go `TestInColumnArray`: present, absent and empty/nil shapes.
    #[test]
    fn test_in_column_array() {
        let column0 = Column {
            id: 0,
            unique_id: 0,
            ..Default::default()
        };
        let column1 = Column {
            id: 1,
            unique_id: 1,
            ..Default::default()
        };
        assert!(column0.in_column_array(&[column0.clone(), column1.clone()]));
        assert!(!column0.in_column_array(&[column1]));
        assert!(!column0.in_column_array(&[]));
    }

    /// Source: `pkg/expression/column_test.go::TestGcColumnExprIsTidbShard`.
    #[test]
    fn gc_column_expr_is_tidb_shard_matches_source() {
        let field_type = FieldType::new(FieldTypeCode::LongLong);
        let column = Expression::Column(Column::new(1, field_type.clone()));

        assert!(!gc_column_expr_is_tidb_shard(None));
        assert!(!gc_column_expr_is_tidb_shard(Some(&column)));

        let eq = crate::new_function::new_function_base(
            &crate::NoColumns,
            "eq",
            field_type.clone(),
            vec![column.clone(), column.clone()],
        ).unwrap();
        assert!(!gc_column_expr_is_tidb_shard(Some(&eq)));

        let shard = crate::new_function::new_function_base(
            &crate::NoColumns,
            "tidb_shard",
            field_type,
            vec![column],
        ).unwrap();
        assert!(gc_column_expr_is_tidb_shard(Some(&shard)));
    }

    #[test]
    fn distinct_unique_ids_hash_differently() {
        let mut c1 = col(1);
        let mut c2 = col(2);
        assert_ne!(c1.hash_code(), c2.hash_code());
    }

    /// Source: `pkg/expression/column_test.go::TestColumnHashEquals`.
    #[test]
    fn column_hash_equals_matches_source() {
        let col1 = Column {
            unique_id: 1,
            ..Default::default()
        };
        let mut col2 = col1.clone();
        assert_eq!(col1.hash64(), col2.hash64());
        assert!(col1.equals(&col2));

        col2.unique_id = 2;
        assert_ne!(col1.hash64(), col2.hash64());
        assert!(!col1.equals(&col2));

        col2.unique_id = col1.unique_id;
        col2.id = 2;
        assert_ne!(col1.hash64(), col2.hash64());
        assert!(!col1.equals(&col2));

        col2.id = col1.id;
        col2.ret_type = Some(tidb_datatype::SharedFieldType::new(FieldType::new(FieldTypeCode::LongLong)));
        assert_ne!(col1.hash64(), col2.hash64());
        assert!(!col1.equals(&col2));

        col2.ret_type = col1.ret_type.clone();
        col2.index = 1;
        assert_ne!(col1.hash64(), col2.hash64());
        assert!(!col1.equals(&col2));

        col2.index = col1.index;
        col2.orig_name = "a".into();
        assert_ne!(col1.hash64(), col2.hash64());
        assert!(!col1.equals(&col2));

        col2.orig_name.clone_from(&col1.orig_name);
        col2.is_hidden = true;
        assert_ne!(col1.hash64(), col2.hash64());
        assert!(!col1.equals(&col2));

        col2.is_hidden = col1.is_hidden;
        col2.is_prefix = true;
        assert_ne!(col1.hash64(), col2.hash64());
        assert!(!col1.equals(&col2));

        col2.is_prefix = col1.is_prefix;
        col2.in_operand = true;
        assert_ne!(col1.hash64(), col2.hash64());
        assert!(!col1.equals(&col2));

        col2.in_operand = col1.in_operand;
        col2.collation.set_charset_and_collation("", "aa");
        assert_ne!(col1.hash64(), col2.hash64());
        assert!(!col1.equals(&col2));

        col2.collation = col1.collation.clone();
        col2.correlated_col_unique_id = 1;
        assert_ne!(col1.hash64(), col2.hash64());
        assert!(!col1.equals(&col2));
    }

    /// Source: `pkg/expression/column_test.go::TestColumnHashEuqals4VirtualExpr`.
    #[test]
    fn column_virtual_expression_hash_equals_matches_source() {
        let zero = || Box::new(Expression::Constant(crate::constant::Constant::new_zero()));
        let mut col1 = Column {
            unique_id: 1,
            virtual_expr: Some(zero()),
            ..Default::default()
        };
        let mut col2 = Column {
            unique_id: 1,
            ..Default::default()
        };

        assert_ne!(col1.hash64(), col2.hash64());
        assert!(!col1.equals(&col2));

        col2.virtual_expr = Some(zero());
        assert_eq!(col1.hash64(), col2.hash64());
        assert!(col1.equals(&col2));

        col1.virtual_expr = None;
        col2.virtual_expr = None;
        assert_eq!(col1.hash64(), col2.hash64());
        assert!(col1.equals(&col2));
    }

    #[test]
    fn plain_column_is_not_correlated_or_const() {
        let c = col(1);
        assert!(!c.is_correlated());
        assert_eq!(c.const_level(), ConstLevel::NONE);
        assert!(matches!(c.decorrelate(), Expression::Column(column) if column.unique_id == 1));
    }

    #[test]
    fn correlated_column_decorrelates_and_is_correlated() {
        let mut cc = CorrelatedColumn::with_value(col(5), Datum::Int(3));
        assert!(cc.is_correlated());
        assert_eq!(cc.const_level(), ConstLevel::NONE);
        // Equal only to another correlated column with the same UniqueID.
        assert!(
            cc.equal_column(&Expression::CorrelatedColumn(CorrelatedColumn {
                column: col(5),
                data: Default::default(),
            }))
        );
        assert!(!cc.equal_column(&Expression::Column(col(5))));
        assert!(
            !cc.equal_column(&Expression::CorrelatedColumn(CorrelatedColumn {
                column: col(6),
                data: Default::default(),
            }))
        );
        let contained = Schema::new(vec![col(5)]);
        assert!(
            matches!(cc.decorrelate(&contained), Expression::Column(column) if column.unique_id == 5)
        );
        let missing = Schema::new(vec![col(6)]);
        assert!(matches!(
            cc.decorrelate(&missing),
            Expression::CorrelatedColumn(_)
        ));
        // HashCode matches the embedded column's.
        let mut plain = col(5);
        assert_eq!(cc.hash_code(), plain.hash_code());
    }

    /// Source: `pkg/expression/column_test.go::TestColumn`.
    #[test]
    fn correlated_column_eval_matches_source_datum_kinds() {
        let datetime = Time::new(
            from_go_time(chrono::Utc.with_ymd_and_hms(2017, 1, 18, 1, 1, 1).unwrap()),
            TimeType::DateTime,
            0,
        )
        .expect("valid source datetime");
        let cases = [
            (FieldTypeCode::LongLong, Datum::Int(1)),
            (FieldTypeCode::Double, Datum::Real(1.2)),
            (
                FieldTypeCode::NewDecimal,
                Datum::Decimal(Decimal::from_literal("1.2")),
            ),
            (FieldTypeCode::Varchar, Datum::new_string_datum("abc")),
            (
                FieldTypeCode::Duration,
                Datum::Duration(MySqlDuration::new(0, 0, 0, 0, 0).expect("valid zero duration")),
            ),
            (FieldTypeCode::Datetime, Datum::Time(datetime)),
        ];

        for (code, datum) in cases {
            let correlated =
                CorrelatedColumn::with_value(Column::new(1, FieldType::new(code)), datum.clone());
            assert_eq!(correlated.eval(), datum, "{code:?}");
        }
    }

    #[test]
    fn correlated_column_clone_shares_the_outer_binding() {
        let outer = CorrelatedColumn::new(Column::new(1, FieldType::new(FieldTypeCode::LongLong)));
        let inner_expression = outer.clone();

        outer.bind(Datum::Int(42));

        assert_eq!(inner_expression.eval(), Datum::Int(42));
    }
}
