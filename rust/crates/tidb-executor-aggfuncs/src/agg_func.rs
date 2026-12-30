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

//! Go `pkg/executor/aggfuncs/aggfuncs.go`: the `AggFunc` interface an
//! aggregate executor drives, its partial result and the sizes the
//! functions report as `memDelta`.
//!
//! The sizes are Go's `unsafe.Sizeof` of each partial-result struct on a
//! 64-bit build, because they are what the executors charge their memory
//! trackers: a Rust layout would charge different bytes.

use std::any::Any;

use tidb_chunk::chunk::Chunk;
use tidb_chunk::row::Row;
use tidb_datatype::{Datum, EvalType, FieldType, FieldTypeCode, MyDecimal, RoundMode};
use tidb_driver_error::ExecError;
use tidb_expr::expression::Expression;
use tidb_exprctx::Columns;
use tidb_mysql::consts::MaxDecimalScale;
use tidb_serialization::Cursor;

use crate::spill_deserialize_helper::DeserializeHelper;
use crate::spill_serialize_helper::SerializeHelper;

/// Go `DefUint32Size`.
pub const DEF_UINT32_SIZE: i64 = 4;
/// Go `DefUint64Size`.
pub const DEF_UINT64_SIZE: i64 = 8;
/// Go `DefInt64Size`.
pub const DEF_INT64_SIZE: i64 = 8;
/// Go `DefFloat64Size`.
pub const DEF_FLOAT64_SIZE: i64 = 8;
/// Go `DefTimeSize`: `unsafe.Sizeof(types.Time{})`.
pub const DEF_TIME_SIZE: i64 = 8;
/// Go `DefRowSize`: `unsafe.Sizeof(chunk.Row{})`.
pub const DEF_ROW_SIZE: i64 = 16;
/// Go `DefBoolSize`.
pub const DEF_BOOL_SIZE: i64 = 1;
/// Go `DefInterfaceSize`.
pub const DEF_INTERFACE_SIZE: i64 = 16;
/// Go `DefMyDecimalSize`: `unsafe.Sizeof(types.MyDecimal{})`.
pub const DEF_MY_DECIMAL_SIZE: i64 = 40;
/// Go `DefDurationSize`: `unsafe.Sizeof(types.Duration{})`.
pub const DEF_DURATION_SIZE: i64 = 16;

/// Go `PartialResult`: one group's state of one aggregate function, which
/// only the function that allocated it reads (Go casts the
/// `unsafe.Pointer` back to its own struct).
pub type PartialResult = Box<dyn Any + Send>;

pub(crate) type PartialResultString = smallvec::SmallVec<[u8; 64]>;

/// Go's cast of a `PartialResult` to the struct its function allocated.
pub(crate) fn partial<T: 'static>(pr: &mut PartialResult) -> &mut T {
    pr.downcast_mut::<T>()
        .expect("a partial result is read by the function that allocated it")
}

/// Go `AggFuncUpdateContext` (`exprctx.EvalContext`).
pub type AggFuncUpdateContext = dyn Columns;

/// Go `EvalInt` of an aggregate's argument: an unsigned value's bit pattern,
/// and, as `Column.EvalInt` reads a hybrid type, the number of a BIT, ENUM or
/// SET. `None` is Go's NULL.
pub(crate) fn eval_int(value: &Datum, sctx: &AggFuncUpdateContext) -> Result<Option<i64>, ExecError> {
    Ok(match value {
        Datum::Null => None,
        Datum::Int(value) => Some(*value),
        Datum::UInt(value) => Some(*value as i64),
        Datum::Bit(_) | Datum::BinaryLiteral(_) | Datum::Enum(..) | Datum::Set(..) => Some(
            value
                .to_i64_in(&sctx.time_zone())
                .map_err(|error| ExecError::internal(format!("{error:?}")))?
                .value,
        ),
        _ => return Err(ExecError::internal("an integer aggregate read a non-integer argument")),
    })
}

/// Go `AggFunc`.
pub trait AggFunc: Send + Sync {
    /// Go `AllocPartialResult`: a new partial result and the bytes it holds.
    fn alloc_partial_result(&self) -> (PartialResult, i64);

    /// Go `ResetPartialResult`.
    fn reset_partial_result(&self, pr: &mut PartialResult);

    /// Go `UpdatePartialResult`: folds `rows_in_group` into `pr`, returning
    /// the bytes the partial result grew by.
    fn update_partial_result(
        &self,
        sctx: &AggFuncUpdateContext,
        rows_in_group: &[Row<'_>],
        pr: &mut PartialResult,
    ) -> Result<i64, ExecError>;

    /// Go `MergePartialResult`: folds `src` into `dst`. Go's `baseAggFunc`
    /// panics for a function that cannot merge.
    fn merge_partial_result(
        &self,
        _sctx: &AggFuncUpdateContext,
        _src: &mut PartialResult,
        _dst: &mut PartialResult,
    ) -> Result<i64, ExecError> {
        panic!("Not implemented")
    }

    /// Go `AppendFinalResult2Chunk`.
    fn append_final_result_2_chunk(
        &self,
        sctx: &AggFuncUpdateContext,
        pr: &mut PartialResult,
        chk: &mut Chunk,
    ) -> Result<(), ExecError>;

    /// Go `serializer.SerializePartialResult`.
    fn serialize_partial_result(
        &self,
        _partial_result: &mut PartialResult,
        _chk: &mut Chunk,
        _spill_helper: &mut SerializeHelper,
    ) {
        panic!("Not implemented")
    }

    /// Go `serializer.DeserializePartialResult`.
    fn deserialize_partial_result(&self, _src: &Chunk) -> (Vec<PartialResult>, i64) {
        panic!("Not implemented")
    }

    /// Go's `aggFunc.(SlidingWindowAggFunc)` assertion.
    fn as_sliding_window(&self) -> Option<&dyn SlidingWindowAggFunc> {
        None
    }

    /// Go's `aggFunc.(MaxMinSlidingWindowAggFunc)` assertion.
    fn as_max_min_sliding_window(&self) -> Option<&dyn MaxMinSlidingWindowAggFunc> {
        None
    }

    /// Go's duck-typed `GetTruncated` of a `GROUP_CONCAT`, whose partial
    /// and final functions share one truncation sentinel.
    fn get_truncated(&self) -> Option<std::sync::Arc<std::sync::atomic::AtomicI32>> {
        None
    }

    /// Go's duck-typed `SetTruncated` of a `GROUP_CONCAT`.
    fn set_truncated(&mut self, _t: std::sync::Arc<std::sync::atomic::AtomicI32>) {}
}

/// One group's partial results (Go `[]aggfuncs.PartialResult`), the first
/// two in place: a group of one or two functions (`DISTINCT`, a `COUNT`, a
/// `SUM`...) is the common case, and a hash aggregation makes one per group
/// on each side of its workers.
#[derive(Default)]
pub struct GroupPartialResults(pub smallvec::SmallVec<[PartialResult; 2]>);

impl GroupPartialResults {
    /// Room for `capacity` results, in place up to two.
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        Self(smallvec::SmallVec::with_capacity(capacity))
    }
}

impl std::ops::Deref for GroupPartialResults {
    type Target = smallvec::SmallVec<[PartialResult; 2]>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for GroupPartialResults {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl FromIterator<PartialResult> for GroupPartialResults {
    fn from_iter<I: IntoIterator<Item = PartialResult>>(iter: I) -> Self {
        Self(iter.into_iter().collect())
    }
}

impl From<Vec<PartialResult>> for GroupPartialResults {
    fn from(results: Vec<PartialResult>) -> Self {
        Self(smallvec::SmallVec::from_vec(results))
    }
}

impl IntoIterator for GroupPartialResults {
    type Item = PartialResult;
    type IntoIter = smallvec::IntoIter<[PartialResult; 2]>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

/// Go's memory accounting sees the slice header it allocates.
impl tidb_hack::MapValueLayout for GroupPartialResults {
    const SOURCE_SIZE: usize = <Vec<PartialResult> as tidb_hack::MapValueLayout>::SOURCE_SIZE;
    const SOURCE_ALIGN: usize = <Vec<PartialResult> as tidb_hack::MapValueLayout>::SOURCE_ALIGN;
}

/// Go `AggPartialResultMapper`: each group key's partial results.
pub type AggPartialResultMapper = tidb_hack::MemAwareMap<tidb_goruntime::GoString, GroupPartialResults>;

/// Go `NewAggPartialResultMapper`.
#[must_use]
pub fn new_agg_partial_result_mapper() -> AggPartialResultMapper {
    tidb_hack::MemAwareMap::new(0)
}

/// Go `MaxMinSlidingWindowAggFunc`: a sliding MAX/MIN, which keys its
/// deque by absolute row positions from the window's start.
pub trait MaxMinSlidingWindowAggFunc {
    /// Go `SetWindowStart`: the absolute start position of the window.
    fn set_window_start(&self, start: u64);
}

/// Go `baseAggFunc`.
#[derive(Clone, Debug)]
pub struct BaseAggFunc {
    /// Go `args`: the input expressions.
    pub args: tidb_hack::shared::SharedList<Expression>,
    /// Go `ordinal`: the output column of the final result.
    pub ordinal: usize,
    /// Go `retTp`.
    pub ret_tp: FieldType,
}

impl BaseAggFunc {
    /// Returns the first argument's column index for a directly stored integer.
    pub(crate) fn integer_column_index(&self) -> Option<usize> {
        let Expression::Column(column) = self.args.first()? else {
            return None;
        };
        match column.ret_type.as_deref()?.code() {
            FieldTypeCode::Tiny | FieldTypeCode::Short | FieldTypeCode::Int24
            | FieldTypeCode::Long | FieldTypeCode::LongLong | FieldTypeCode::Year => {
                usize::try_from(column.index).ok()
            }
            _ => None,
        }
    }

    /// Returns the first argument's column index for a directly stored string/bytes column.
    pub(crate) fn string_column_index(&self) -> Option<usize> {
        let Expression::Column(column) = self.args.first()? else {
            return None;
        };
        match column.ret_type.as_deref()?.code() {
            FieldTypeCode::String
            | FieldTypeCode::VarString
            | FieldTypeCode::Varchar
            | FieldTypeCode::Blob
            | FieldTypeCode::TinyBlob
            | FieldTypeCode::MediumBlob
            | FieldTypeCode::LongBlob => usize::try_from(column.index).ok(),
            _ => None,
        }
    }
}

/// Go `SlidingWindowAggFunc`: a window function that updates its partial
/// result as the frame slides instead of recomputing it.
pub trait SlidingWindowAggFunc {
    /// Go `Slide`: removes `shift_start` rows from `last_start` and adds
    /// `shift_end` rows from `last_end`.
    #[allow(clippy::too_many_arguments)]
    fn slide<'a>(
        &self,
        sctx: &AggFuncUpdateContext,
        get_row: &dyn Fn(u64) -> Result<Row<'a>, ExecError>,
        last_start: u64,
        last_end: u64,
        shift_start: u64,
        shift_end: u64,
        pr: &mut PartialResult,
    ) -> Result<(), ExecError>;
}

/// Go `deserializePartialResultCommon`.
pub(crate) fn deserialize_partial_result_common(
    src: &Chunk,
    ordinal: usize,
    deserialize_func_impl: impl Fn(&mut DeserializeHelper<'_>) -> Option<(PartialResult, i64)>,
) -> (Vec<PartialResult>, i64) {
    let mut total_mem_delta = 0;
    let rows = src.num_rows();
    if rows == 0 {
        return (Vec::new(), 0);
    }
    let mut spill_helper = DeserializeHelper::new(src.column_ref(ordinal), rows);
    let partial_results = (0..rows)
        .map(|_| {
            let (pr, mem_delta) =
                deserialize_func_impl(&mut spill_helper).expect("Fail to deserialize partial result");
            total_mem_delta += mem_delta;
            pr
        })
        .collect();
    (partial_results, total_mem_delta)
}

/// Restores a column of typed states with a fixed charge per row.
pub(crate) fn deserialize_typed_partial_results<T: Any + Send>(
    src: &Chunk,
    ordinal: usize,
    row_charge: i64,
    decode: impl Fn(&mut Cursor<'_>) -> T,
) -> (Vec<PartialResult>, i64) {
    let rows = src.num_rows();
    if rows == 0 {
        return (Vec::new(), 0);
    }
    let column = src.column_ref(ordinal);
    let Some(cells) = column.try_borrow_stable().and_then(|column| column.try_variable_cells()) else {
        return deserialize_partial_result_common(src, ordinal, |helper| {
            Some((Box::new(helper.read_row(&decode)?), row_charge))
        });
    };
    // As in Go, selections supply the logical count and cells stay in physical order.
    let states = (0..rows)
        .map(|row| Box::new(decode(&mut Cursor::new(cells.get(row)))) as PartialResult)
        .collect();
    (states, rows as i64 * row_charge)
}

/// Rounds the stored decimal in place and appends its native chunk value.
pub(crate) fn append_rounded_decimal(
    base: &BaseAggFunc,
    value: &mut MyDecimal,
    output: &mut Chunk,
) -> Result<(), ExecError> {
    let scale = match base.ret_tp.decimal() {
        -1 => MaxDecimalScale as i32,
        scale => scale as i32,
    };
    if let Some(error) = value.round_in_place(scale, RoundMode::HalfUp) {
        return Err(ExecError::internal(format!("{error:?}")));
    }
    output.append_my_decimal(base.ordinal, value);
    Ok(())
}

/// Go `expr.GetType(ctx)` of an aggregate argument.
pub(crate) fn get_type(expr: &tidb_expr::expression::Expression, ctx: &dyn Columns) -> Result<tidb_datatype::FieldType, ExecError> {
    match expr {
        tidb_expr::expression::Expression::Constant(c) => c.get_type(ctx).map(std::borrow::Cow::into_owned).map_err(ExecError::Eval),
        other => other.static_type().cloned().ok_or_else(|| ExecError::internal("an aggregate argument has no type")),
    }
}

/// The value type Go's `firstRow4X`, `maxMin4X` and `value4X` are written for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueKind {
    /// `Int`.
    Int,
    /// `Uint`.
    Uint,
    /// `Float32`.
    Float32,
    /// `Float64`.
    Float64,
    /// `Decimal`.
    Decimal,
    /// `String`.
    String,
    /// `Time`.
    Time,
    /// `Duration`.
    Duration,
    /// `JSON`.
    JSON,
    /// `VectorFloat32`.
    VectorFloat32,
    /// `Enum`.
    Enum,
    /// `Set`.
    Set,
}

impl ValueKind {
    /// The type switch of Go's `buildFirstRow`, `buildMaxMin`,
    /// `buildMaxMinCount` and `buildValueEvaluator`; `None` for a real that is
    /// neither a `FLOAT` nor a `DOUBLE`.
    #[must_use]
    pub fn of(field_type: &FieldType) -> Option<Self> {
        let eval_type = match field_type.code() {
            FieldTypeCode::Enum => return Some(Self::Enum),
            FieldTypeCode::Set => return Some(Self::Set),
            FieldTypeCode::Bit => EvalType::String,
            _ => field_type.eval_type(),
        };
        Some(match eval_type {
            EvalType::Int if field_type.is_unsigned() => Self::Uint,
            EvalType::Int => Self::Int,
            EvalType::Real => match field_type.code() {
                FieldTypeCode::Float => Self::Float32,
                FieldTypeCode::Double => Self::Float64,
                _ => return None,
            },
            EvalType::Decimal => Self::Decimal,
            EvalType::String => Self::String,
            EvalType::Datetime | EvalType::Timestamp => Self::Time,
            EvalType::Duration => Self::Duration,
            EvalType::Json => Self::JSON,
            EvalType::VectorFloat32 => Self::VectorFloat32,
        })
    }

    /// Whether Go keeps the value as an integer.
    pub(crate) fn is_integer(self) -> bool {
        matches!(self, Self::Int | Self::Uint)
    }

    /// The bytes Go counts for a stored variable-size value (`len(val)`,
    /// `len(val.Value)`, `EstimatedMemUsage()`, `len(val.Name)`).
    pub(crate) fn value_bytes(self, value: &Datum) -> i64 {
        match (self, value) {
            (Self::String, Datum::String(text)) => text.bytes().len() as i64,
            (Self::String, Datum::Bytes(bytes)) => bytes.len() as i64,
            (Self::JSON, Datum::Json(json)) => json.value().len() as i64,
            (Self::VectorFloat32, Datum::VectorFloat32(vector)) => vector.estimated_mem_usage() as i64,
            (Self::Enum, Datum::Enum(value, _)) => value.name().len() as i64,
            (Self::Set, Datum::Set(value, _)) => value.name().len() as i64,
            _ => 0,
        }
    }

    /// Go's typed value: a `FLOAT` keeps a `float32`, an unsigned integer
    /// its `uint64`.
    pub(crate) fn store(self, value: Datum) -> Datum {
        match (self, value) {
            (Self::Float32, Datum::Real(value) | Datum::Float32(value)) => Datum::Float32(value as f32 as f64),
            (Self::Uint, Datum::Int(value)) => Datum::UInt(value as u64),
            (_, value) => value,
        }
    }
}
