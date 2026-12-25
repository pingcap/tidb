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

//! Adjacent-key grouping for sorted executor batches.
//!
//! This is the observable contract of Go's
//! `pkg/executor/internal/vecgroupchecker`: evaluate each grouping expression,
//! split a non-empty chunk into equal adjacent runs, remember whether the next
//! chunk starts with the previous chunk's last key, and expose those runs in
//! order. Bare columns can compare chunk cells directly, and other grouping
//! expressions use the expression evaluator.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use tidb_datatype::RuntimeCollator;
use tidb_datatype::CollationCollator;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::column::RawCells;
use tidb_datatype::{BinaryJSON, Datum, FieldTypeCode, MyDecimal, StringDatum, MYDECIMAL_STRUCT_SIZE};
use tidb_charset::Collation;
use tidb_expr::{collation_derive::collation_of_node, expression::Expression};
use tidb_exprctx::Columns;
use tidb_exprctx::EvalError;

mod boundary;
use boundary::BoundaryColumn;

/// Splits sorted chunks into adjacent equal-key groups.
#[derive(Clone, Debug)]
pub struct VecGroupChecker {
    group_by_items: Vec<Expression>,
    boundary_columns: Option<Vec<BoundaryColumn>>,
    collations: Vec<Collation>,
    first_row_datums: Vec<Datum>,
    last_row_datums: Vec<Datum>,
    first_group_key: Vec<u8>,
    last_group_key: Vec<u8>,
    previous_last_key: Option<Vec<u8>>,
    group_offsets: Vec<usize>,
    same_group: Vec<bool>,
    next_group_id: usize,
}

impl VecGroupChecker {
    /// Creates a checker for `group_by_items`.
    #[must_use]
    pub fn new(group_by_items: Vec<Expression>) -> Self {
        let collations = group_by_items
            .iter()
            .map(|item| {
                // GetCollator uses the exact FieldType spelling, including its
                // binary fallback for unknown or differently-cased names.
                item.static_type().map_or_else(
                    || collation_of_node(item),
                    |field| {
                        field
                            .runtime_collator_with_mode(true)
                            .new_collation()
                            .unwrap_or(Collation::Binary)
                    },
                )
            })
            .collect();
        let boundary_columns = group_by_items.iter().map(BoundaryColumn::prepare).collect();
        Self {
            group_by_items,
            boundary_columns,
            collations,
            first_row_datums: Vec::new(),
            last_row_datums: Vec::new(),
            first_group_key: Vec::new(),
            last_group_key: Vec::new(),
            previous_last_key: None,
            group_offsets: Vec::new(),
            same_group: Vec::new(),
            next_group_id: 0,
        }
    }

    /// Evaluates the grouping expressions and splits `chunk` into runs.
    ///
    /// The caller, like the upstream stream/window/merge executors, must not
    /// pass an empty chunk.
    pub fn split_into_groups(
        &mut self,
        ctx: &impl Columns,
        chunk: &Chunk,
    ) -> Result<bool, EvalError> {
        let rows = chunk.num_rows();
        assert!(rows != 0, "VecGroupChecker requires a non-empty chunk");
        self.reset();

        // No grouping expressions means the entire input is the single global
        // group, continuing every preceding chunk including the first one.
        if self.group_by_items.is_empty() {
            self.group_offsets.push(rows);
            return Ok(true);
        }

        // A prepared parameter's collation follows its current value, just
        // like Constant.GetType(ctx); it must not retain planning metadata.
        for (item, collation) in self.group_by_items.iter().zip(&mut self.collations) {
            if let Expression::Constant(constant) = item {
                if constant.param_marker.is_some() {
                    *collation = constant
                        .get_type(ctx)?
                        .runtime_collator_with_mode(true)
                        .new_collation()
                        .unwrap_or(Collation::Binary);
                }
            }
        }

        // Go evaluates each item's first and last row before considering
        // any interior row. Equal encoded boundaries skip the vector pass.
        let (continues_previous, one_group) = self.check_boundaries(ctx, chunk)?;
        if one_group {
            self.group_offsets.push(rows);
            return Ok(continues_previous);
        }

        // Resolve one key column at a time, retaining only the prior datum
        // and a reusable row mask instead of allocating a key Vec per row.
        self.same_group.resize(rows, true);
        self.same_group[0] = false;
        for (item, collation) in self.group_by_items.iter().zip(&self.collations) {
            let target = match item {
                Expression::Constant(constant) => constant.get_type(ctx)?.eval_type(),
                _ => item
                    .static_type()
                    .ok_or(EvalError::Unsupported(
                        "group expression has no result type",
                    ))?
                    .eval_type(),
            };
            let item = if ctx.enable_vectorized_expression() {
                vectorized_group_source(item, target)
            } else {
                item
            };
            if ctx.enable_vectorized_expression() {
                let repeated = match item {
                    Expression::Constant(constant) if constant.deferred_expr.is_none() => {
                        Some(constant.eval_typed_as_on_row(ctx, chunk.get_row(0), target)?)
                    }
                    Expression::CorrelatedColumn(column) => Some(column.eval_typed(ctx, target)?),
                    _ => None,
                };
                if let Some(value) = repeated {
                    // genVecFromConstExpr evaluates once and repeats the
                    // value. Still compare it with itself: NaN is unequal.
                    if !same_group_value(&value, &value, *collation)? {
                        self.same_group.fill(false);
                    }
                    continue;
                }
                if let Some(values) =
                    tidb_expr::scalar_function::try_eval_numeric_batch(item, ctx, chunk)?
                {
                    for (row, pair) in values.windows(2).enumerate() {
                        if self.same_group[row + 1]
                            && !same_group_value(&pair[0], &pair[1], *collation)?
                        {
                            self.same_group[row + 1] = false;
                        }
                    }
                    continue;
                }
            }
            if resolve_fixed_column(item, chunk, &mut self.same_group)
                || resolve_string_column(item, chunk, *collation, &mut self.same_group)
                || resolve_json_column(item, chunk, &mut self.same_group)
            {
                continue;
            }
            let mut previous = eval_group_item(item, ctx, chunk.get_row(0), *collation)?;
            for row in 1..rows {
                let current = eval_group_item(item, ctx, chunk.get_row(row), *collation)?;
                if self.same_group[row] && !same_group_value(&previous, &current, *collation)? {
                    self.same_group[row] = false;
                }
                previous = current;
            }
        }
        self.group_offsets.extend(
            self.same_group
                .iter()
                .enumerate()
                .skip(1)
                .filter_map(|(row, same)| (!same).then_some(row)),
        );
        self.group_offsets.push(rows);
        Ok(continues_previous)
    }

    fn check_boundaries(
        &mut self,
        ctx: &impl Columns,
        chunk: &Chunk,
    ) -> Result<(bool, bool), EvalError> {
        let first = chunk.get_row(0);
        let last = chunk.get_row(chunk.num_rows() - 1);
        if self.try_native_boundaries(chunk, first.idx(), last.idx()) {
            return Ok(self.record_boundary_keys());
        }
        let result = (|| {
            for (item, collation) in self.group_by_items.iter().zip(&self.collations) {
                self.first_row_datums
                    .push(eval_group_item(item, ctx, first, *collation)?);
                self.last_row_datums
                    .push(eval_group_item(item, ctx, last, *collation)?);
            }
            append_boundary_key(
                ctx,
                &mut self.first_group_key,
                &mut self.first_row_datums,
                &self.collations,
            )?;
            append_boundary_key(
                ctx,
                &mut self.last_group_key,
                &mut self.last_row_datums,
                &self.collations,
            )?;
            Ok(self.record_boundary_keys())
        })();
        // Datums can share chunk storage. Keep the vector capacity without
        // retaining a reference to the chunk between calls, including errors.
        self.first_row_datums.clear();
        self.last_row_datums.clear();
        result
    }

    fn try_native_boundaries(&mut self, chunk: &Chunk, first: usize, last: usize) -> bool {
        let Some(columns) = &self.boundary_columns else {
            return false;
        };
        self.first_group_key.clear();
        self.last_group_key.clear();
        let new_collation = tidb_datatype::new_collation_enabled();
        columns
            .iter()
            .zip(&self.collations)
            .all(|(&column, &collation)| {
                column.append_pair(
                    chunk,
                    first,
                    last,
                    &mut self.first_group_key,
                    &mut self.last_group_key,
                    collation,
                    new_collation,
                )
            })
    }

    fn record_boundary_keys(&mut self) -> (bool, bool) {
        let previous = self.previous_last_key.get_or_insert_with(Vec::new);
        let continues_previous = !previous.is_empty() && *previous == self.first_group_key;
        let one_group = self.first_group_key == self.last_group_key;
        std::mem::swap(previous, &mut self.last_group_key);
        (continues_previous, one_group)
    }

    /// Splits already-evaluated adjacent keys for source-contract fixtures.
    #[cfg(test)]
    pub fn split_evaluated(
        &mut self,
        keys: &[Vec<Datum>],
        collations: &[Collation],
    ) -> Result<bool, EvalError> {
        self.split_key_iter(keys.iter().map(Vec::as_slice), collations)
    }

    #[cfg(test)]
    fn split_key_iter<'a, I>(
        &mut self,
        keys: I,
        collations: &[Collation],
    ) -> Result<bool, EvalError>
    where
        I: Clone + DoubleEndedIterator<Item = &'a [Datum]> + ExactSizeIterator,
    {
        assert!(
            keys.len() != 0,
            "VecGroupChecker requires at least one evaluated key"
        );
        if keys.clone().any(|key| key.len() != collations.len()) {
            return Err(EvalError::Unsupported(
                "group key width does not match its collations",
            ));
        }

        self.reset();
        let first = keys
            .clone()
            .next()
            .expect("the non-empty iterator has a first key");
        let last = keys
            .clone()
            .next_back()
            .expect("the non-empty iterator has a last key");
        append_boundary_key(
            &tidb_exprctx::NoColumns,
            &mut self.first_group_key,
            &mut first.to_vec(),
            collations,
        )?;
        append_boundary_key(
            &tidb_exprctx::NoColumns,
            &mut self.last_group_key,
            &mut last.to_vec(),
            collations,
        )?;
        let (continues_previous, one_group) = self.record_boundary_keys();

        // Upstream has this fast path and its callers guarantee sorted input.
        // Besides avoiding work, preserving it keeps that precondition exact.
        if one_group {
            self.group_offsets.push(keys.len());
            return Ok(continues_previous);
        }

        let mut adjacent = keys.clone();
        let mut previous = adjacent
            .next()
            .expect("the non-empty iterator has a first key");
        for (index, current) in adjacent.enumerate() {
            if !keys_equal(previous, current, collations)? {
                let position = index + 1;
                self.group_offsets.push(position);
            }
            previous = current;
        }
        self.group_offsets.push(keys.len());
        Ok(continues_previous)
    }

    /// Returns the next half-open group range.
    ///
    /// As in the upstream internal API, callers must check [`Self::is_exhausted`]
    /// before calling this method.
    pub fn get_next_group(&mut self) -> (usize, usize) {
        let begin = if self.next_group_id == 0 {
            0
        } else {
            self.group_offsets[self.next_group_id - 1]
        };
        let end = self.group_offsets[self.next_group_id];
        self.next_group_id += 1;
        (begin, end)
    }

    /// Whether every group in the current chunk has been consumed.
    #[must_use]
    pub fn is_exhausted(&self) -> bool {
        self.next_group_id >= self.group_offsets.len()
    }

    /// Clears current-chunk state while retaining the previous chunk's key.
    pub fn reset(&mut self) {
        self.group_offsets.clear();
        self.same_group.clear();
        self.next_group_id = 0;
    }

    /// Number of groups in the current chunk.
    #[must_use]
    pub fn group_count(&self) -> usize {
        self.group_offsets.len()
    }
}

/// Compare bare fixed-width columns in their evaluation domain without
/// constructing a datum or borrowing the column buffer for every row.
fn resolve_fixed_column(expr: &Expression, chunk: &Chunk, same_group: &mut [bool]) -> bool {
    let Expression::Column(column) = expr else {
        return false;
    };
    let Some(field) = column.get_static_type() else {
        return false;
    };
    let Ok(index) = usize::try_from(column.index) else {
        return false;
    };
    if index >= chunk.num_cols() {
        return false;
    }
    let cells = chunk.column(index);
    let selection = chunk.sel();
    match (field.code(), cells.type_size()) {
        (
            FieldTypeCode::Tiny
            | FieldTypeCode::Short
            | FieldTypeCode::Int24
            | FieldTypeCode::Long
            | FieldTypeCode::LongLong
            | FieldTypeCode::Year
            | FieldTypeCode::Duration,
            8,
        ) => compare_fixed_cells(
            &cells.raw_cells(),
            selection,
            same_group,
            |bytes: [u8; 8]| bytes,
            PartialEq::eq,
        ),
        (FieldTypeCode::Float, 4) => compare_fixed_cells(
            &cells.raw_cells(),
            selection,
            same_group,
            f32::from_ne_bytes,
            PartialEq::eq,
        ),
        (FieldTypeCode::Double, 8) => compare_fixed_cells(
            &cells.raw_cells(),
            selection,
            same_group,
            f64::from_ne_bytes,
            PartialEq::eq,
        ),
        (FieldTypeCode::NewDecimal, size) if size == MYDECIMAL_STRUCT_SIZE as i64 => {
            compare_fixed_cells(
                &cells.raw_cells(),
                selection,
                same_group,
                |bytes| {
                    MyDecimal::from_raw_bytes(bytes).expect("chunk decimal cell holds a valid MyDecimal")
                },
                |left, right| left.compare(right).is_eq(),
            );
        }
        _ => return false,
    }
    true
}

fn compare_fixed_cells<const N: usize, T>(
    view: &RawCells<'_>,
    selection: Option<&[usize]>,
    same_group: &mut [bool],
    decode: impl Fn([u8; N]) -> T,
    equal: impl Fn(&T, &T) -> bool,
) {
    let cells = view.fixed_cells::<N>();
    let value = |row| {
        let physical = selection.map_or(row, |rows| rows[row]);
        (!view.is_null(physical)).then(|| decode(cells[physical]))
    };
    let mut previous = value(0);
    for (row, same) in same_group.iter_mut().enumerate().skip(1) {
        let current = value(row);
        if *same {
            *same = match (&previous, &current) {
                (Some(left), Some(right)) => equal(left, right),
                (None, None) => true,
                _ => false,
            };
        }
        previous = current;
    }
}

/// Constant.VecEvalXxx delegates directly through deferred wrappers. Constant
/// and correlated leaves generate a repeated value; a column copies its cells.
/// Keep scalar-function wrappers intact until their vector evaluator is used.
fn vectorized_group_source(item: &Expression, target: tidb_datatype::EvalType) -> &Expression {
    let mut source = item;
    while let Expression::Constant(constant) = source {
        let Some(deferred) = constant.deferred_expr.as_deref() else {
            return source;
        };
        source = deferred;
    }
    match source {
        Expression::CorrelatedColumn(_) => source,
        Expression::Column(column)
            if column
                .get_static_type()
                .is_some_and(|field| field.eval_type() == target) =>
        {
            source
        }
        _ => item,
    }
}

/// Ordinary string columns can borrow their cells for the whole pass. Keep
/// one collation key per row, as Go's string loop does, without Datum clones.
fn resolve_string_column(
    expr: &Expression,
    chunk: &Chunk,
    collation: Collation,
    same_group: &mut [bool],
) -> bool {
    use tidb_datatype::FieldTypeCode;
    let Expression::Column(column) = expr else {
        return false;
    };
    if !column.get_static_type().is_some_and(|field| {
        matches!(
            field.code(),
            FieldTypeCode::String
                | FieldTypeCode::Varchar
                | FieldTypeCode::VarString
                | FieldTypeCode::TinyBlob
                | FieldTypeCode::MediumBlob
                | FieldTypeCode::LongBlob
                | FieldTypeCode::Blob
        )
    }) {
        return false;
    }
    let Some(index) = usize::try_from(column.index)
        .ok()
        .filter(|index| *index < chunk.num_cols())
    else {
        return false;
    };
    let cells = chunk.column(index);
    if cells.is_fixed() {
        return false;
    }
    let view = cells.raw_cells();
    let key = |physical| {
        let bytes = view.get(physical);
        if tidb_datatype::new_collation_enabled() {
            collation.immutable_key(bytes)
        } else {
            std::borrow::Cow::Borrowed(bytes)
        }
    };
    let mut previous_row = chunk.get_row(0).idx();
    let mut previous_key = key(previous_row);
    for (row, same) in same_group.iter_mut().enumerate().skip(1) {
        let physical = chunk.get_row(row).idx();
        let current_key = key(physical);
        if *same
            && (view.is_null(previous_row) != view.is_null(physical) || previous_key != current_key)
        {
            *same = false;
        }
        previous_row = physical;
        previous_key = current_key;
    }
    true
}

/// Compares adjacent JSON cells without constructing owned JSON values.
fn resolve_json_column(expr: &Expression, chunk: &Chunk, same_group: &mut [bool]) -> bool {
    let Expression::Column(column) = expr else {
        return false;
    };
    if !column
        .get_static_type()
        .is_some_and(|field| field.code() == FieldTypeCode::Json)
    {
        return false;
    }
    let Some(index) = usize::try_from(column.index)
        .ok()
        .filter(|&index| index < chunk.num_cols())
    else {
        return false;
    };
    let cells = chunk.column(index);
    if cells.is_fixed() {
        return false;
    }
    let view = cells.raw_cells();
    let payload = view.variable_cells();
    let value = |row| {
        (!view.is_null(row)).then(|| {
            let bytes = payload(row);
            assert!(!bytes.is_empty(), "a JSON cell always carries its type code");
            bytes
        })
    };
    let selection = chunk.sel();
    let physical = |row| selection.map_or(row, |indices| indices[row]);
    let mut previous_row = physical(0);
    let mut previous = value(previous_row);
    for (row, same) in same_group.iter_mut().enumerate().skip(1) {
        let current_row = physical(row);
        let current = value(current_row);
        if *same {
            *same = match (previous, current) {
                (Some(left), Some(right)) => {
                    left == right
                        || BinaryJSON::compare_encoded_with_validation(
                            left,
                            right,
                            || Some(view.checked_json_cell_layout(previous_row).is_canonical()),
                            || Some(view.checked_json_cell_layout(current_row).is_canonical()),
                        )
                        .is_some_and(std::cmp::Ordering::is_eq)
                }
                (None, None) => true,
                _ => false,
            };
        }
        previous = current;
        previous_row = current_row;
    }
    true
}

/// The Go checker calls EvalInt/EvalReal/EvalString, not the generic Eval.
/// Hybrid values therefore enter the key's declared evaluation domain before
/// either boundary encoding or adjacent comparison.
fn eval_group_item(
    item: &Expression,
    ctx: &impl Columns,
    row: tidb_chunk::row::Row<'_>,
    collation: Collation,
) -> Result<Datum, EvalError> {
    if let Expression::Constant(constant) = item {
        return constant.eval_typed_on_row(ctx, row);
    }
    if let Expression::CorrelatedColumn(column) = item {
        let target = column
            .get_static_type()
            .ok_or(EvalError::Unsupported(
                "correlated column has no result type",
            ))?
            .eval_type();
        return column.eval_typed(ctx, target);
    }
    let value = item.eval(ctx, row)?;
    Ok(
        match (item.static_type().map(|field| field.eval_type()), value) {
            (Some(tidb_datatype::EvalType::Int), Datum::UInt(value)) => Datum::Int(value as i64),
            (
                Some(tidb_datatype::EvalType::Int),
                Datum::Bit(value) | Datum::BinaryLiteral(value),
            ) => {
                let warnings = GroupWarnings(ctx);
                let zone = ctx.time_zone();
                let context = tidb_datatype::ConversionContext::new(
                    ctx.type_flags(),
                    tidb_datatype::ConversionLocation::from_time_zone(&zone),
                    &warnings,
                );
                let (integer, error) = value.to_int_with_context(&context);
                if let Some(error) = error {
                    return Err(EvalError::Conversion(error));
                }
                Datum::Int(integer as i64)
            }
            (Some(tidb_datatype::EvalType::Real), Datum::Float32(value)) => Datum::Real(value),
            (Some(tidb_datatype::EvalType::String), value @ (Datum::Enum(..) | Datum::Set(..))) => {
                Datum::String(StringDatum::new(value.go_bytes(), collation))
            }
            (_, value) => value,
        },
    )
}

struct GroupWarnings<'a, C>(&'a C);

impl<C: Columns> tidb_context::ConversionWarningAppender for GroupWarnings<'_, C> {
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

/// Go compares evaluated columns in their own domains. Avoid scalar SQL
/// coercion (and its temporary datum clones) when only equality is needed.
fn same_group_value(left: &Datum, right: &Datum, collation: Collation) -> Result<bool, EvalError> {
    if let (Some(left), Some(right)) = (left.as_raw_bytes(), right.as_raw_bytes()) {
        return Ok(if tidb_datatype::new_collation_enabled() {
            collation.immutable_key(left) == collation.immutable_key(right)
        } else {
            left == right
        });
    }
    Ok(match (left, right) {
        (Datum::Null, Datum::Null) => true,
        (Datum::Null, _) | (_, Datum::Null) => false,
        (Datum::Int(left), Datum::Int(right)) => left == right,
        (Datum::Real(left), Datum::Real(right)) => left == right,
        (Datum::Decimal(left), Datum::Decimal(right)) => left.cmp(right).is_eq(),
        (Datum::Time(left), Datum::Time(right)) => left.compare(*right).is_eq(),
        (Datum::Duration(left), Datum::Duration(right)) => {
            left.nanoseconds() == right.nanoseconds()
        }
        (Datum::Json(left), Datum::Json(right)) => {
            tidb_datatype::compare_binary_json(left, right).is_eq()
        }
        (Datum::VectorFloat32(left), Datum::VectorFloat32(right)) => left.compare(right).is_eq(),
        _ => tidb_expr::compare_datums_with_collation(left, right, collation)?.is_eq(),
    })
}

fn append_boundary_key(
    ctx: &impl Columns,
    output: &mut Vec<u8>,
    values: &mut [Datum],
    collations: &[Collation],
) -> Result<(), EvalError> {
    for (value, collation) in values.iter_mut().zip(collations) {
        *value = match value {
            Datum::String(_) | Datum::Bytes(_) | Datum::Enum(_, _) | Datum::Set(_, _) => {
                Datum::String(StringDatum::new(value.go_bytes(), *collation))
            }
            // Go creates fresh boundary decimals through ToString/FromString,
            // dropping Datum.Length/Frac from the source column. ToString
            // writes every stored fraction digit, not only the shown ones.
            Datum::Decimal(value) => {
                Datum::Decimal(tidb_datatype::Decimal::from_literal(&value.storage_string()))
            }
            _ => continue,
        };
    }
    output.clear();
    let encoder = tidb_codec::Encoder::new(tidb_datatype::new_collation_enabled());
    let zone = ctx.time_zone();
    let mut truncated = false;
    // One value at a time: a truncated decimal leaves the digits that fit in
    // the key, and the values after it still belong to the key.
    let encoded = values.iter().try_for_each(|value| {
        match encoder.append_key_in_timezone(&zone, output, std::slice::from_ref(value)) {
            Err(tidb_codec::CodecError::DecimalTruncated) => {
                truncated = true;
                Ok(())
            }
            result => result,
        }
    });
    match encoded {
        // Go `ec.HandleError(err)`, once for the key.
        Ok(()) if truncated => ctx.handle_truncate_error(
            tidb_datatype::types_errors::ERR_TRUNCATED.gen_with_stack_by_args(&[]),
        ),
        Ok(()) => Ok(()),
        Err(tidb_codec::CodecError::InvalidMysqlTimestamp(value)) => {
            tidb_expr::expression_errors::handle_truncate(ctx, &tidb_datatype::types_errors::wrong_value_text("time", value.core_time()))?;
            // EncodeMySQLTime returns nil on conversion failure, discarding
            // even an already encoded prefix. ErrCtx may keep the statement.
            output.clear();
            Ok(())
        }
        Err(_) => Err(EvalError::Unsupported(
            "group boundary key cannot be encoded",
        )),
    }
}

#[cfg(test)]
fn keys_equal(
    left: &[Datum],
    right: &[Datum],
    collations: &[Collation],
) -> Result<bool, EvalError> {
    debug_assert_eq!(left.len(), right.len());
    debug_assert_eq!(left.len(), collations.len());
    for ((left, right), collation) in left.iter().zip(right).zip(collations) {
        if !tidb_expr::compare_datums_with_collation(left, right, *collation)?.is_eq() {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_datatype::{BinaryJSON, Decimal, FieldType, FieldTypeCode, MysqlEnum};
    use tidb_expr::column::Column;
use tidb_exprctx::NoColumns;

    fn column(index: usize, field_type: FieldType) -> Expression {
        let mut column = Column::new(index as i64 + 1, field_type);
        column.index = index as i64;
        Expression::Column(column)
    }

    fn ranges(checker: &mut VecGroupChecker) -> Vec<(usize, usize)> {
        let mut ranges = Vec::new();
        while !checker.is_exhausted() {
            ranges.push(checker.get_next_group());
        }
        ranges
    }

    #[test]
    fn string_column_groups_follow_selected_rows_and_nulls() {
        for code in [
            FieldTypeCode::String,
            FieldTypeCode::Varchar,
            FieldTypeCode::VarString,
            FieldTypeCode::TinyBlob,
            FieldTypeCode::MediumBlob,
            FieldTypeCode::LongBlob,
            FieldTypeCode::Blob,
        ] {
            let field = FieldType::new(code).with_collation(Collation::Utf8Mb4GeneralCi);
            let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field), 6);
            for value in [Some("b"), None, Some("a "), Some("A"), None, Some("c")] {
                if let Some(value) = value {
                    chunk.append_string(0, value);
                } else {
                    chunk.append_null(0);
                }
            }
            chunk.set_sel(Some(vec![1, 4, 2, 3, 0, 5]));
            let mut checker = VecGroupChecker::new(vec![column(0, field)]);
            assert!(!checker.split_into_groups(&NoColumns, &chunk).unwrap());
            assert_eq!(
                ranges(&mut checker),
                [(0, 2), (2, 4), (4, 5), (5, 6)],
                "{code:?}"
            );
            chunk.set_sel(Some(vec![5]));
            assert!(checker.split_into_groups(&NoColumns, &chunk).unwrap());
            assert_eq!(ranges(&mut checker), [(0, 1)]);
        }
    }

    #[test]
    fn constant_interior_warnings_follow_vectorization_mode() {
        use tidb_expr::constant::Constant;
        for vectorized in [false, true] {
            let ctx = tidb_sessionctx::StmtContext::default()
                .with_enable_vectorized_expression(vectorized)
                .with_truncate_level(tidb_exprctx::ErrorLevel::Warn);
            let field = FieldType::new(FieldTypeCode::LongLong);
            let constant =
                Expression::Constant(Constant::new(Datum::new_string_datum("12tail"), field.clone()));
            let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field), 4);
            for value in [1, 1, 2, 2] {
                chunk.append_int64(0, value);
            }
            let mut checker = VecGroupChecker::new(vec![constant, column(0, field)]);
            assert!(!checker.split_into_groups(&ctx, &chunk).unwrap());
            assert_eq!(ranges(&mut checker), [(0, 2), (2, 4)]);
            let warnings = ctx.take_warnings();
            assert_eq!(warnings.len(), if vectorized { 3 } else { 6 });
            assert!(warnings.iter().map(tidb_context::SqlWarn::parts).all(|(_, code, message)| code == 1292
                && message == "Truncated incorrect DOUBLE value: '12tail'"));
        }
    }

    #[test]
    fn arithmetic_grouping_preserves_go_scalar_and_batch_error_order() {
        use tidb_expr::constant::Constant;
        let mut mismatches = Vec::new();
        for code in [
            FieldTypeCode::LongLong,
            FieldTypeCode::Double,
            FieldTypeCode::NewDecimal,
        ] {
            for name in ["plus", "minus", "mul", "div", "intdiv", "mod"] {
                for vectorized in [false, true] {
                    let field = FieldType::new(code);
                    let value = |number: i64| match code {
                        FieldTypeCode::Double => Datum::Real(number as f64),
                        FieldTypeCode::NewDecimal => Datum::Decimal(Decimal::from_int(number)),
                        _ => Datum::Int(number),
                    };
                    let max = match code {
                        FieldTypeCode::Double => Datum::Real(f64::MAX),
                        FieldTypeCode::NewDecimal => {
                            Datum::Decimal(Decimal::from_literal(&"9".repeat(81)))
                        }
                        _ => Datum::Int(i64::MAX),
                    };
                    let right = tidb_expr::new_function_base(
                        &tidb_exprctx::NoColumns,
                        "mul",
                        field.clone(),
                        vec![
                            column(1, field.clone()),
                            Expression::Constant(Constant::new(value(2), field.clone())),
                        ],
                    ).unwrap();
                    let result_type = match name {
                        "intdiv" => FieldType::new(FieldTypeCode::LongLong),
                        "div" if code == FieldTypeCode::LongLong => {
                            FieldType::new(FieldTypeCode::NewDecimal)
                        }
                        _ => field.clone(),
                    };
                    let expression = tidb_expr::new_function_base(
                        &tidb_exprctx::NoColumns,
                        name,
                        result_type,
                        vec![column(0, field.clone()), right],
                    ).unwrap();
                    let integer = FieldType::new(FieldTypeCode::LongLong);
                    let mut chunk =
                        Chunk::new_chunk_with_capacity(&[field.clone(), field, integer.clone()], 3);
                    for i in 0..3 {
                        if i == 1 {
                            chunk.append_null(0);
                            chunk.append_datum(1, &max);
                        } else {
                            chunk.append_datum(0, &value(i + 1));
                            chunk.append_datum(1, &value(i + 1));
                        }
                        chunk.append_int64(2, i);
                    }
                    let ctx = tidb_sessionctx::StmtContext::default()
                        .with_enable_vectorized_expression(vectorized);
                    let mut checker = VecGroupChecker::new(vec![expression, column(2, integer)]);
                    let result = checker.split_into_groups(&ctx, &chunk);
                    let want_error = vectorized
                        || (code == FieldTypeCode::Double && name == "plus")
                        || (code != FieldTypeCode::NewDecimal && name == "mod");
                    if want_error {
                        let class = match code {
                            FieldTypeCode::Double => "DOUBLE",
                            FieldTypeCode::NewDecimal => "DECIMAL",
                            _ => "BIGINT",
                        };
                        if result
                            != Err(EvalError::DataOutOfRange {
                                value: class,
                                expression: "(Column#2 * 2)".to_owned(),
                            })
                        {
                            mismatches.push(format!(
                                "{code:?}/{name}/{vectorized}: expected overflow, got {result:?}"
                            ));
                        }
                    } else if let Err(error) = result {
                        mismatches.push(format!("{code:?}/{name}/{vectorized}: expected NULL short circuit, got {error:?}"));
                    } else {
                        assert_eq!(ranges(&mut checker), [(0, 1), (1, 2), (2, 3)]);
                    }
                    assert!(ctx.take_warnings().is_empty());
                }
            }
        }
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    }

    #[test]
    fn integer_division_matches_go_values_diagnostics_and_warnings() {
        use tidb_datatype::FieldTypeFlags;
        use tidb_expr::scalar_function::try_eval_numeric_batch;
        let max = "9".repeat(81);
        let cases = [
            (
                FieldTypeCode::LongLong,
                "-9223372036854775808",
                "-1",
                false,
                false,
            ),
            (
                FieldTypeCode::LongLong,
                "18446744073709551615",
                "-1",
                true,
                false,
            ),
            (FieldTypeCode::LongLong, "-13", "11", false, true),
            (
                FieldTypeCode::NewDecimal,
                "9223372036854775808",
                "1",
                false,
                false,
            ),
            (FieldTypeCode::NewDecimal, "-0.5", "1", true, false),
            (FieldTypeCode::Double, "0.3", "0.1", false, false),
            (FieldTypeCode::Double, "1e100", "1", false, false),
            (
                FieldTypeCode::NewDecimal,
                max.as_str(),
                "0.000000001",
                false,
                false,
            ),
            (FieldTypeCode::Double, "0.39", "0.1", false, false),
        ];
        let mut mismatches = Vec::new();
        for (case, &(code, a, b, lu, ru)) in cases.iter().enumerate() {
            for vectorized in [false, true] {
                let field = |unsigned| {
                    let mut field = FieldType::new(code);
                    if case == 8 {
                        field.set_flen(10);
                        field.set_decimal(1);
                    }
                    if unsigned {
                        field.add_flags(FieldTypeFlags::UNSIGNED);
                    }
                    field
                };
                let value = |text: &str, unsigned| match code {
                    FieldTypeCode::Double => Datum::Real(text.parse().unwrap()),
                    FieldTypeCode::NewDecimal => Datum::Decimal(Decimal::from_literal(text)),
                    _ if unsigned => Datum::UInt(text.parse().unwrap()),
                    _ => Datum::Int(text.parse().unwrap()),
                };
                let (left, right) = (field(lu), field(ru));
                let mut output = FieldType::new(FieldTypeCode::LongLong);
                if lu || ru {
                    output.add_flags(FieldTypeFlags::UNSIGNED);
                }
                let ctx = tidb_sessionctx::StmtContext::default();
                let expression = tidb_expr::new_function(
                    &ctx,
                    "intdiv",
                    output,
                    vec![column(0, left.clone()), column(1, right.clone())],
                )
                .unwrap();
                let mut chunk = Chunk::new_chunk_with_capacity(&[left, right], 1);
                chunk.append_datum(0, &value(a, lu));
                chunk.append_datum(1, &value(b, ru));
                let result = if vectorized {
                    try_eval_numeric_batch(&expression, &ctx, &chunk)
                        .map(|values| values.unwrap().remove(0))
                } else {
                    expression.eval(&ctx, chunk.get_row(0))
                };
                let expected = match case {
                    4 => Ok(Datum::UInt(0)),
                    5 => Ok(Datum::Int(3)),
                    8 => Ok(Datum::Int(4)),
                    _ => Err(EvalError::DataOutOfRange {
                        value: if lu || ru {
                            "BIGINT UNSIGNED"
                        } else {
                            "BIGINT"
                        },
                        expression: if code == FieldTypeCode::LongLong {
                            format!("({a}, {b})")
                        } else if vectorized {
                            format!("({} DIV {b})", if case == 6 { max.as_str() } else { a })
                        } else if case == 6 {
                            "(cast(Column#1, decimal(65,0) BINARY) DIV cast(Column#2, decimal(65,0) BINARY))".to_owned()
                        } else {
                            "(Column#1 DIV Column#2)".to_owned()
                        },
                    }),
                };
                if result != expected {
                    mismatches.push(format!(
                        "case {case}/{vectorized}: {result:?}, want {expected:?}"
                    ));
                }
                let warnings: Vec<_> = ctx
                    .take_warnings()
                    .iter()
                    .map(|warning| (warning.code(), warning.message().to_owned()))
                    .collect();
                let expected_warnings = match case {
                    6 => vec![
                        (
                            1292,
                            "Truncated incorrect DECIMAL value: 'Column#1'".to_owned(),
                        ),
                        (1292, format!("Truncated incorrect DECIMAL value: '{max}'")),
                    ],
                    7 => vec![(1292, format!("Truncated incorrect DECIMAL value: '{max}'"))],
                    8 => vec![(1292, "Truncated incorrect DECIMAL value: '0.39'".to_owned())],
                    _ => vec![],
                };
                if warnings != expected_warnings {
                    mismatches.push(format!(
                        "warnings {case}/{vectorized}: {warnings:?}, want {expected_warnings:?}"
                    ));
                }
            }
        }
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    }

    #[test]
    fn arithmetic_constant_warnings_follow_batch_evaluation() {
        use tidb_expr::constant::Constant;
        for name in ["plus", "minus", "mul"] {
            for vectorized in [false, true] {
                let field = FieldType::new(FieldTypeCode::LongLong);
                let expression = tidb_expr::new_function_base(
                    &tidb_exprctx::NoColumns,
                    name,
                    field.clone(),
                    vec![
                        column(0, field.clone()),
                        Expression::Constant(Constant::new(
                            Datum::new_string_datum("2tail"),
                            field.clone(),
                        )),
                    ],
                ).unwrap();
                let ctx = tidb_sessionctx::StmtContext::default()
                    .with_enable_vectorized_expression(vectorized)
                    .with_truncate_level(tidb_exprctx::ErrorLevel::Warn);
                let mut input = Chunk::new_chunk_with_capacity(&[field], 4);
                for value in [1, 1, 2, 2] {
                    input.append_int64(0, value);
                }
                let mut checker = VecGroupChecker::new(vec![expression]);
                assert!(!checker.split_into_groups(&ctx, &input).unwrap());
                assert_eq!(ranges(&mut checker), [(0, 2), (2, 4)]);
                let warnings = ctx
                    .take_warnings()
                    .iter()
                    .map(|warning| (warning.code(), warning.message().to_owned()))
                    .collect::<Vec<_>>();
                assert_eq!(
                    warnings,
                    vec![
                        (1292, "Truncated incorrect DOUBLE value: '2tail'".to_owned());
                        if vectorized { 3 } else { 6 }
                    ],
                    "{name}/{vectorized}"
                );
            }
        }
    }

    #[test]
    fn lazy_batch_grouping_matches_go_warning_counts_and_types() {
        use tidb_expr::column::CorrelatedColumn;
        use tidb_expr::constant::Constant;
        let mut mismatches = Vec::new();
        for vectorized in [false, true] {
            for kind in [
                "deferred",
                "nested",
                "correlated_bit",
                "correlated_string",
                "correlated_decimal",
            ] {
                let field = FieldType::new(FieldTypeCode::LongLong);
                let item = match kind {
                    "deferred" | "nested" => {
                        let child = Expression::Constant(Constant::new(
                            Datum::new_string_datum("12tail"),
                            FieldType::new(FieldTypeCode::VarString),
                        ));
                        let mut outer = Constant::new(Datum::Int(0), field.clone());
                        outer.deferred_expr = Some(Box::new(child));
                        if kind == "nested" {
                            let mut wrapper = Constant::new(Datum::Int(0), field.clone());
                            wrapper.deferred_expr = Some(Box::new(Expression::Constant(outer)));
                            outer = wrapper;
                        }
                        Expression::Constant(outer)
                    }
                    "correlated_bit" => Expression::CorrelatedColumn(CorrelatedColumn::with_value(
                        tidb_expr::column::Column::new(
                            1,
                            FieldType::new(FieldTypeCode::Bit).with_flen(72),
                        ),
                        Datum::Bit(tidb_datatype::BinaryLiteral::from(vec![1; 9])),
                    )),
                    "correlated_string" => {
                        Expression::CorrelatedColumn(CorrelatedColumn::with_value(
                            tidb_expr::column::Column::new(
                                1,
                                FieldType::new(FieldTypeCode::VarString)
                                    .with_collation(Collation::Utf8Mb4GeneralCi),
                            ),
                            Datum::Int(42),
                        ))
                    }
                    _ => Expression::CorrelatedColumn(CorrelatedColumn::with_value(
                        tidb_expr::column::Column::new(
                            1,
                            FieldType::new(FieldTypeCode::NewDecimal).with_decimal(1),
                        ),
                        Datum::Decimal(Decimal::from_literal("1.234")),
                    )),
                };
                let ctx = tidb_sessionctx::StmtContext::default()
                    .with_enable_vectorized_expression(vectorized)
                    .with_truncate_level(tidb_exprctx::ErrorLevel::Warn);
                let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field), 4);
                for value in [1, 1, 2, 2] {
                    chunk.append_int64(0, value);
                }
                let mut checker = VecGroupChecker::new(vec![item, column(0, field)]);
                assert!(!checker.split_into_groups(&ctx, &chunk).unwrap());
                assert_eq!(ranges(&mut checker), [(0, 2), (2, 4)]);
                let prefix = match kind {
                    "correlated_bit" => "037fffffffffffffff",
                    "correlated_string" => "010034003200000000fb",
                    "correlated_decimal" => "0604038100ea",
                    _ => "03800000000000000c",
                };
                let key = checker
                    .previous_last_key
                    .as_ref()
                    .unwrap()
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>();
                let expected_key = format!("{prefix}038000000000000002");
                if key != expected_key {
                    mismatches.push(format!(
                        "{kind}/{vectorized}: key {key}, expected {expected_key}"
                    ));
                }
                let message = match kind {
                    "correlated_bit" => {
                        Some("Truncated incorrect BINARY value: '0x010101010101010101'")
                    }
                    "deferred" | "nested" => Some("Truncated incorrect DOUBLE value: '12tail'"),
                    _ => None,
                };
                let expected = message
                    .map(|message| vec![(1292, message.to_owned()); if vectorized { 3 } else { 6 }])
                    .unwrap_or_default();
                let warnings = ctx
                    .take_warnings()
                    .iter()
                    .map(|warning| (warning.code(), warning.message().to_owned()))
                    .collect::<Vec<_>>();
                if warnings != expected {
                    mismatches.push(format!(
                        "{kind}/{vectorized}: warnings {warnings:?}, expected {expected:?}"
                    ));
                }
            }
        }
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    }

    #[test]
    fn deferred_decimal_column_vectorization_preserves_child_scale() {
        use tidb_expr::constant::Constant;
        let child_type = FieldType::new(FieldTypeCode::NewDecimal);
        let mut constant = Constant::new(Datum::Null, child_type.clone().with_decimal(3));
        constant.deferred_expr = Some(Box::new(column(0, child_type.clone())));
        let mut chunk = Chunk::new_chunk_with_capacity(&[child_type], 3);
        for text in ["0", &"9".repeat(81), "1"] {
            chunk.append_datum(0, &Datum::Decimal(Decimal::from_literal(text)));
        }
        for vectorized in [false, true] {
            let ctx = tidb_sessionctx::StmtContext::default()
                .with_enable_vectorized_expression(vectorized);
            let mut checker = VecGroupChecker::new(vec![Expression::Constant(constant.clone())]);
            let result = checker.split_into_groups(&ctx, &chunk);
            if vectorized {
                assert!(!result.unwrap());
                assert_eq!(ranges(&mut checker), [(0, 1), (1, 2), (2, 3)]);
            } else {
                let Err(EvalError::Conversion(error)) = result else {
                    panic!("expected Go rounding error: {result:?}");
                };
                assert_eq!(error.to_sql_error().code, 1265);
                assert_eq!(checker.group_count(), 0);
            }
            assert!(ctx.take_warnings().is_empty());
        }
    }

    #[test]
    fn vectorized_nan_constant_keeps_unequal_adjacent_rows() {
        use tidb_expr::constant::Constant;
        for vectorized in [false, true] {
            let ctx = tidb_sessionctx::StmtContext::default()
                .with_enable_vectorized_expression(vectorized);
            let field = FieldType::new(FieldTypeCode::LongLong);
            let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field), 4);
            for value in [1, 1, 2, 2] {
                chunk.append_int64(0, value);
            }
            let constant = Expression::Constant(Constant::new(
                Datum::Real(f64::NAN),
                FieldType::new(FieldTypeCode::Double),
            ));
            let mut checker = VecGroupChecker::new(vec![constant, column(0, field)]);
            assert!(!checker.split_into_groups(&ctx, &chunk).unwrap());
            assert_eq!(ranges(&mut checker), [(0, 1), (1, 2), (2, 3), (3, 4)]);
        }
    }

    #[test]
    fn constant_decimal_conversion_preserves_error_order() {
        use tidb_expr::constant::Constant;
use tidb_exprctx::ErrorLevel;
        let truncated = (1265, "Data truncated for column '%s' at row %d");
        let overflow = (1690, "%s value is out of range in '%s'");
        let cases = [
            (
                "prefix",
                Datum::new_string_datum("1.2tail"),
                truncated,
                "0604038100c8",
            ),
            (
                "invalid",
                Datum::new_string_datum(" +abc"),
                (1292, "Truncated incorrect DECIMAL value: 'abc'"),
                "0603038000",
            ),
            ("overflow", Datum::new_string_datum("1e9999"), overflow, ""),
            ("float_overflow", Datum::Real(1e308), overflow, ""),
            (
                "float_nan",
                Datum::Real(f64::NAN),
                (1292, "Truncated incorrect DECIMAL value: 'NaN'"),
                "",
            ),
            (
                "float_inf",
                Datum::Real(f64::INFINITY),
                (1292, "Truncated incorrect DECIMAL value: 'Inf'"),
                "",
            ),
            (
                "json_object",
                Datum::Json(BinaryJSON::parse("{}").unwrap()),
                (1292, "Truncated incorrect DECIMAL value: '{}'"),
                "0603038000",
            ),
            (
                "json_string",
                Datum::Json(BinaryJSON::parse("\"1.2tail\"").unwrap()),
                truncated,
                "0604038100c8",
            ),
        ];
        let mut chunk = Chunk::new_chunk_with_capacity(&[FieldType::new(FieldTypeCode::LongLong)], 2);
        chunk.append_int64(0, 1);
        chunk.append_int64(0, 2);
        for level in [ErrorLevel::Error, ErrorLevel::Warn, ErrorLevel::Ignore] {
            for (name, value, diagnostic, key) in &cases {
                let ctx = tidb_sessionctx::StmtContext::default().with_truncate_level(level);
                let constant = Constant::new(
                    value.clone(),
                    FieldType::new(FieldTypeCode::NewDecimal).with_decimal(3),
                );
                let mut checker = VecGroupChecker::new(vec![Expression::Constant(constant)]);
                let result = checker.split_into_groups(&ctx, &chunk);
                let fatal = if level == ErrorLevel::Error || name.starts_with("float_") {
                    Some(*diagnostic)
                } else if *name == "overflow" {
                    Some(truncated)
                } else {
                    None
                };
                if let Some((code, message)) = fatal {
                    let Err(EvalError::Conversion(error)) = result else {
                        panic!("{name}/{level:?}: expected typed error, got {result:?}");
                    };
                    let error = error.to_sql_error();
                    assert_eq!(
                        (error.code, error.message.as_str()),
                        (code, message),
                        "{name}/{level:?}"
                    );
                } else {
                    assert!(!result.unwrap());
                    let encoded = checker
                        .previous_last_key
                        .as_ref()
                        .unwrap()
                        .iter()
                        .map(|b| format!("{b:02x}"))
                        .collect::<String>();
                    assert_eq!(encoded, *key, "{name}/{level:?}");
                }
                let expected = if level == ErrorLevel::Warn && !name.starts_with("float_") {
                    vec![
                        (diagnostic.0, diagnostic.1.to_owned());
                        if *name == "overflow" { 1 } else { 2 }
                    ]
                } else {
                    vec![]
                };
                let actual = ctx
                    .take_warnings()
                    .iter()
                    .map(|warning| (warning.code(), warning.message().to_owned()))
                    .collect::<Vec<_>>();
                assert_eq!(actual, expected, "{name}/{level:?}");
            }
        }
    }

    #[test]
    fn constant_group_domains_match_go_literals_deferred_and_parameters() {
        use tidb_expr::constant::{Constant, ParamMarker};
        struct Context {
            parameter: Datum,
            warnings: std::cell::RefCell<Vec<(u16, String)>>,
        }
        impl Columns for Context {
            fn get(&self, _: &[tidb_exprctx::Name]) -> Option<Datum> {
                None
            }
            fn param_value(&self, _: usize) -> Result<Datum, EvalError> {
                Ok(self.parameter.clone())
            }
            fn append_warning(&self, code: u16, message: &str) {
                self.warnings.borrow_mut().push((code, message.to_owned()));
            }
        }
        // Captured with both Go vectorization modes. Each constant has the
        // same value at both endpoints, so no interior evaluation is needed.
        let cases = [
            (
                "int_string",
                FieldTypeCode::LongLong,
                -1,
                Datum::new_string_datum("12.4tail"),
                "03800000000000000c",
                "0131322e347461696cff0000000000000000f7",
                Some((1292, "Truncated incorrect DOUBLE value: '12.4tail'")),
            ),
            (
                "real_string",
                FieldTypeCode::Double,
                -1,
                Datum::new_string_datum("1.5tail"),
                "05bff8000000000000",
                "01312e357461696c00fe",
                Some((1292, "Truncated incorrect DOUBLE value: '1.5tail'")),
            ),
            (
                "string_int",
                FieldTypeCode::VarString,
                -1,
                Datum::Int(42),
                "010034003200000000fb",
                "03800000000000002a",
                None,
            ),
            (
                "string_json",
                FieldTypeCode::VarString,
                -1,
                Datum::Json(BinaryJSON::parse("42").unwrap()),
                "010034003200000000fb",
                "0a092a00000000000000",
                None,
            ),
            (
                "decimal_int",
                FieldTypeCode::NewDecimal,
                3,
                Datum::Int(12),
                "0605038c0000",
                "03800000000000000c",
                None,
            ),
            (
                "decimal_string",
                FieldTypeCode::NewDecimal,
                3,
                Datum::new_string_datum("1.2tail"),
                "0604038100c8",
                "01312e327461696c00fe",
                Some((1265, "Data truncated for column '%s' at row %d")),
            ),
            (
                "decimal_pad",
                FieldTypeCode::NewDecimal,
                3,
                Datum::Decimal(Decimal::from_literal("1.2")),
                "0604038100c8",
                "0602018102",
                None,
            ),
            (
                "decimal_preserve",
                FieldTypeCode::NewDecimal,
                1,
                Datum::Decimal(Decimal::from_literal("1.234")),
                "0604038100ea",
                "0604038100ea",
                None,
            ),
            (
                "null_type",
                FieldTypeCode::Null,
                -1,
                Datum::new_string_datum("present"),
                "00",
                "0170726573656e7400fe",
                None,
            ),
        ];
        let mut chunk = Chunk::new_chunk_with_capacity(&[FieldType::new(FieldTypeCode::LongLong)], 2);
        chunk.append_int64(0, 0);
        chunk.append_int64(0, 1);
        let mut mismatches = Vec::new();
        for mode in ["literal", "deferred", "parameter"] {
            for (name, code, scale, value, literal_key, parameter_key, warning) in &cases {
                let field = FieldType::new(*code)
                    .with_flen(2)
                    .with_decimal(*scale)
                    .with_collation(Collation::Utf8Mb4GeneralCi);
                let mut constant = Constant::new(value.clone(), field);
                if mode == "deferred" {
                    constant.deferred_expr = Some(Box::new(Expression::Constant(Constant::new(
                        value.clone(),
                        FieldType::new(FieldTypeCode::VarString),
                    ))));
                }
                if mode == "parameter" {
                    constant.param_marker = Some(ParamMarker { order: 0 });
                }
                let ctx = Context {
                    parameter: value.clone(),
                    warnings: Default::default(),
                };
                let mut checker = VecGroupChecker::new(vec![Expression::Constant(constant)]);
                match checker.split_into_groups(&ctx, &chunk) {
                    Ok(continues) => {
                        assert!(!continues);
                        assert_eq!(ranges(&mut checker), [(0, 2)]);
                    }
                    Err(error) => {
                        mismatches.push(format!("{mode}/{name}: {error:?}"));
                        continue;
                    }
                }
                let key = checker
                    .previous_last_key
                    .as_ref()
                    .unwrap()
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>();
                let expected = if mode == "parameter" {
                    parameter_key
                } else {
                    literal_key
                };
                if key != *expected {
                    mismatches.push(format!("{mode}/{name}: key {key}, expected {expected}"));
                }
                let expected_warnings = if mode == "parameter" {
                    vec![]
                } else {
                    warning
                        .map(|(code, message)| vec![(code, message.to_owned()); 2])
                        .unwrap_or_default()
                };
                if *ctx.warnings.borrow() != expected_warnings {
                    mismatches.push(format!(
                        "{mode}/{name}: warnings {:?}, expected {expected_warnings:?}",
                        ctx.warnings.borrow()
                    ));
                }
            }
        }
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    }

    #[test]
    fn runtime_collation_mode_and_exact_names_match_go() {
        // This switch is process-global; run the fixture alone in a child
        // test process so concurrent executor tests cannot observe it.
        const CHILD: &str = "TIDB_GROUP_CHECKER_COLLATION_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let name = std::thread::current().name().expect("named test thread").to_owned();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", &name, "--nocapture"])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).contains("1 passed; 0 failed"),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        for enabled in [false, true] {
            tidb_datatype::set_new_collation_enabled_for_test(enabled);
            for name in [
                "utf8mb4_general_ci",
                "UTF8MB4_GENERAL_CI",
                "unknown_collation",
                "utf8mb4_bin",
            ] {
                let field = FieldType::new(FieldTypeCode::VarString).with_collation_name(name);
                let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field), 4);
                for value in ["A", "A ", "a", "b"] {
                    chunk.append_string(0, value);
                }
                let mut checker = VecGroupChecker::new(vec![column(0, field)]);
                assert!(!checker.split_into_groups(&NoColumns, &chunk).unwrap());
                let ci = enabled && name == "utf8mb4_general_ci";
                let expected = if !enabled {
                    vec![(0, 1), (1, 2), (2, 3), (3, 4)]
                } else if ci {
                    vec![(0, 3), (3, 4)]
                } else {
                    vec![(0, 2), (2, 3), (3, 4)]
                };
                assert_eq!(
                    ranges(&mut checker),
                    expected,
                    "enabled={enabled}, name={name}"
                );
                let expected_key: &[u8] = if ci {
                    &[1, 0, 66, 0, 0, 0, 0, 0, 0, 249]
                } else {
                    &[1, 98, 0, 0, 0, 0, 0, 0, 0, 248]
                };
                assert_eq!(checker.previous_last_key.as_deref(), Some(expected_key));
                chunk.reset();
                chunk.append_string(0, "B ");
                assert_eq!(checker.split_into_groups(&NoColumns, &chunk).unwrap(), ci);
            }
        }
    }

    #[test]
    fn timestamp_boundary_errors_follow_statement_policy() {
        use tidb_datatype::{CoreTime, Time, TimeType};
        use tidb_exprctx::ErrorLevel;
        use tidb_datatype::SessionTimeZone;
        struct Context {
            level: ErrorLevel,
            zone: SessionTimeZone,
            warnings: std::cell::RefCell<Vec<(u16, String)>>,
        }
        impl Columns for Context {
            fn get(&self, _: &[tidb_exprctx::Name]) -> Option<Datum> {
                None
            }
            fn truncate_level(&self) -> ErrorLevel {
                self.level
            }
            fn time_zone(&self) -> SessionTimeZone {
                self.zone.clone()
            }
            fn append_warning(&self, code: u16, message: &str) {
                self.warnings.borrow_mut().push((code, message.to_owned()));
            }
        }
        for zone in [
            SessionTimeZone::utc(),
            SessionTimeZone::Fixed {
                name: "+08:00".into(),
                offset_secs: 8 * 3600,
            },
        ] {
            for level in [ErrorLevel::Error, ErrorLevel::Warn, ErrorLevel::Ignore] {
                let context = Context {
                    level,
                    zone: zone.clone(),
                    warnings: Default::default(),
                };
                let field = FieldType::new(FieldTypeCode::Timestamp);
                let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field), 2);
                for day in [1, 2] {
                    chunk.append_datum(
                        0,
                        &Datum::Time(
                            Time::new(
                                CoreTime::from_date(2020, 0, day, 0, 0, 0, 0),
                                TimeType::Timestamp,
                                0,
                            )
                            .unwrap(),
                        ),
                    );
                }
                let mut checker = VecGroupChecker::new(vec![column(0, field)]);
                let result = checker.split_into_groups(&context, &chunk);
                let first_message = "Incorrect time value: '{2020 0 1 0 0 0 0}'";
                if !zone.is_utc() && level == ErrorLevel::Error {
                    assert_eq!(
                        result,
                        Err(EvalError::TruncatedWrongValue(first_message.to_owned()))
                    );
                    assert_eq!(checker.group_count(), 0);
                    assert!(checker.previous_last_key.is_none());
                } else {
                    assert!(!result.as_ref().unwrap());
                    assert_eq!(
                        ranges(&mut checker),
                        if zone.is_utc() {
                            vec![(0, 1), (1, 2)]
                        } else {
                            vec![(0, 2)]
                        }
                    );
                    let expected_key: &[u8] = if zone.is_utc() {
                        &[4, 25, 165, 4, 0, 0, 0, 0, 0]
                    } else {
                        &[]
                    };
                    assert_eq!(checker.previous_last_key.as_deref(), Some(expected_key));
                }
                let expected_warnings = if !zone.is_utc() && level == ErrorLevel::Warn {
                    vec![
                        (1292, first_message.to_owned()),
                        (
                            1292,
                            "Incorrect time value: '{2020 0 2 0 0 0 0}'".to_owned(),
                        ),
                    ]
                } else {
                    vec![]
                };
                assert_eq!(*context.warnings.borrow(), expected_warnings);
                if result.is_ok() {
                    // Go treats a zero-length previous key as no prior group.
                    assert!(!checker.split_into_groups(&context, &chunk).unwrap());
                }
            }
        }
    }

    #[test]
    fn typed_group_boundaries_match_go_evaluation_domains() {
        use tidb_datatype::{
            BinaryLiteral, CoreTime, FieldTypeFlags, MySqlDuration, MysqlSet, Time, TimeType,
            VectorFloat32,
        };
        let time = |day, kind| {
            Datum::Time(Time::new(CoreTime::from_date(2020, 1, day, 12, 0, 0, 0), kind, 0).unwrap())
        };
        let string = |value: &str| {
            Datum::String(StringDatum::new(
                value.as_bytes(),
                Collation::Utf8Mb4GeneralCi,
            ))
        };
        let enum_value =
            |name, value| Datum::new_enum(MysqlEnum::new(name, value), Collation::Utf8Mb4GeneralCi);
        let set_value =
            |name, value| Datum::new_set(MysqlSet::new(name, value), Collation::Utf8Mb4GeneralCi);
        // Endpoint bytes and ranges captured from all Go evaluation domains,
        // with both vectorized evaluation modes and a +08:00 session zone.
        let cases = [
            (
                "int",
                FieldTypeCode::LongLong,
                0,
                [Datum::Int(1), Datum::Int(1), Datum::Int(2)],
                "038000000000000002",
            ),
            (
                "uint",
                FieldTypeCode::LongLong,
                FieldTypeFlags::UNSIGNED,
                [Datum::UInt(1), Datum::UInt(1), Datum::UInt(u64::MAX)],
                "037fffffffffffffff",
            ),
            (
                "bit",
                FieldTypeCode::Bit,
                0,
                [
                    Datum::Bit(BinaryLiteral::from(vec![1])),
                    Datum::Bit(BinaryLiteral::from(vec![0, 1])),
                    Datum::Bit(BinaryLiteral::from(vec![2])),
                ],
                "038000000000000002",
            ),
            (
                "float",
                FieldTypeCode::Float,
                0,
                [
                    Datum::Float32(1.0),
                    Datum::Float32(1.0),
                    Datum::Float32(2.0),
                ],
                "05c000000000000000",
            ),
            (
                "double",
                FieldTypeCode::Double,
                0,
                [Datum::Real(1.0), Datum::Real(1.0), Datum::Real(2.0)],
                "05c000000000000000",
            ),
            (
                "decimal",
                FieldTypeCode::NewDecimal,
                0,
                [
                    Datum::Decimal(Decimal::from_literal("1.0")),
                    Datum::Decimal(Decimal::from_literal("1.00")),
                    Datum::Decimal(Decimal::from_literal("2.00")),
                ],
                "0603028200",
            ),
            (
                "date",
                FieldTypeCode::Date,
                0,
                [
                    time(1, TimeType::Date),
                    time(1, TimeType::Date),
                    time(2, TimeType::Date),
                ],
                "0419a544c000000000",
            ),
            (
                "datetime",
                FieldTypeCode::Datetime,
                0,
                [
                    time(1, TimeType::DateTime),
                    time(1, TimeType::DateTime),
                    time(2, TimeType::DateTime),
                ],
                "0419a544c000000000",
            ),
            (
                "timestamp",
                FieldTypeCode::Timestamp,
                0,
                [
                    time(1, TimeType::Timestamp),
                    time(1, TimeType::Timestamp),
                    time(2, TimeType::Timestamp),
                ],
                "0419a5444000000000",
            ),
            (
                "duration",
                FieldTypeCode::Duration,
                0,
                [
                    Datum::Duration(MySqlDuration::new(0, 0, 1, 0, 0).unwrap()),
                    Datum::Duration(MySqlDuration::new(0, 0, 1, 0, 0).unwrap()),
                    Datum::Duration(MySqlDuration::new(0, 0, 2, 0, 0).unwrap()),
                ],
                "078000000077359400",
            ),
            (
                "json",
                FieldTypeCode::Json,
                0,
                [
                    Datum::Json(BinaryJSON::parse("1").unwrap()),
                    Datum::Json(BinaryJSON::parse("1.0").unwrap()),
                    Datum::Json(BinaryJSON::parse("2").unwrap()),
                ],
                "0a090200000000000000",
            ),
            (
                "vector",
                FieldTypeCode::VectorFloat32,
                0,
                [
                    Datum::VectorFloat32(VectorFloat32::parse("[1]").unwrap()),
                    Datum::VectorFloat32(VectorFloat32::parse("[1]").unwrap()),
                    Datum::VectorFloat32(VectorFloat32::parse("[2]").unwrap()),
                ],
                "140100000000000040",
            ),
            (
                "string",
                FieldTypeCode::VarString,
                0,
                [string("a"), string("A"), string("b")],
                "010042000000000000f9",
            ),
            (
                "enum",
                FieldTypeCode::Enum,
                0,
                [enum_value("a", 1), enum_value("A", 2), enum_value("b", 3)],
                "010042000000000000f9",
            ),
            (
                "enum_int",
                FieldTypeCode::Enum,
                FieldTypeFlags::ENUM_SET_AS_INT,
                [enum_value("a", 1), enum_value("a", 1), enum_value("b", 2)],
                "038000000000000002",
            ),
            (
                "set",
                FieldTypeCode::Set,
                0,
                [set_value("a", 1), set_value("A", 2), set_value("b", 4)],
                "010042000000000000f9",
            ),
        ];
        let ctx = tidb_sessionctx::StmtContext::default().with_time_zone(
            tidb_datatype::SessionTimeZone::Fixed {
                name: "+08:00".into(),
                offset_secs: 8 * 3600,
            },
        );
        let mut mismatches = Vec::new();
        for (name, code, flags, values, expected_key) in cases {
            let mut field = FieldType::new(code);
            field.add_flags(flags);
            field.set_collation(Collation::Utf8Mb4GeneralCi);
            let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field), 4);
            chunk.append_null(0);
            for value in &values {
                chunk.append_datum(0, value);
            }
            let mut checker = VecGroupChecker::new(vec![column(0, field.clone())]);
            match checker.split_into_groups(&ctx, &chunk) {
                Ok(continues) => assert!(!continues, "{name}"),
                Err(error) => {
                    mismatches.push(format!("{name}: {error:?}"));
                    continue;
                }
            }
            let actual_ranges = ranges(&mut checker);
            if actual_ranges != [(0, 1), (1, 3), (3, 4)] {
                mismatches.push(format!("{name}: ranges {actual_ranges:?}"));
            }
            let encoded = checker
                .previous_last_key
                .as_ref()
                .unwrap()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>();
            if encoded != expected_key {
                mismatches.push(format!(
                    "{name}: boundary {encoded}, expected {expected_key}"
                ));
            }
            chunk.reset();
            chunk.append_datum(0, &values[2]);
            assert!(checker.split_into_groups(&ctx, &chunk).unwrap(), "{name}");
            assert_eq!(ranges(&mut checker), [(0, 1)], "{name}");
            for vectorized in [false, true] {
                use tidb_expr::column::CorrelatedColumn;
                let ctx = ctx.clone().with_enable_vectorized_expression(vectorized);
                let correlated = CorrelatedColumn::with_value(
                    tidb_expr::column::Column::new(1, field.clone()),
                    values[2].clone(),
                );
                let integer = FieldType::new(FieldTypeCode::LongLong);
                let mut input = Chunk::new_chunk_with_capacity(std::slice::from_ref(&integer), 4);
                for value in [1, 1, 2, 2] {
                    input.append_int64(0, value);
                }
                let mut checker = VecGroupChecker::new(vec![
                    Expression::CorrelatedColumn(correlated.clone()),
                    column(0, integer),
                ]);
                assert!(
                    !checker.split_into_groups(&ctx, &input).unwrap(),
                    "{name}/{vectorized}"
                );
                assert_eq!(
                    ranges(&mut checker),
                    [(0, 2), (2, 4)],
                    "{name}/{vectorized}"
                );
                let encoded = checker
                    .previous_last_key
                    .as_ref()
                    .unwrap()
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>();
                assert_eq!(
                    encoded,
                    format!("{expected_key}038000000000000002"),
                    "{name}/{vectorized}"
                );
                input.set_sel(Some(vec![3]));
                assert!(checker.split_into_groups(&ctx, &input).unwrap());
                correlated.bind(Datum::Null);
                assert!(!checker.split_into_groups(&ctx, &input).unwrap());
                correlated.bind(values[2].clone());
                assert!(!checker.split_into_groups(&ctx, &input).unwrap());
            }
        }
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    }

    #[test]
    fn bit_boundary_overflow_preserves_go_error_policy() {
        use tidb_exprctx::ErrorLevel;
        struct Context {
            level: ErrorLevel,
            warnings: std::cell::RefCell<Vec<(u16, String)>>,
        }
        impl Columns for Context {
            fn get(&self, _: &[tidb_exprctx::Name]) -> Option<Datum> {
                None
            }
            fn truncate_level(&self) -> ErrorLevel {
                self.level
            }
            fn append_warning(&self, code: u16, message: &str) {
                self.warnings.borrow_mut().push((code, message.to_owned()));
            }
        }
        let message = "Truncated incorrect BINARY value: '0x010000000000000000'";
        for level in [ErrorLevel::Error, ErrorLevel::Warn, ErrorLevel::Ignore] {
            let context = Context {
                level,
                warnings: Default::default(),
            };
            let field = FieldType::new(FieldTypeCode::Bit);
            let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field), 2);
            let value = Datum::Bit(tidb_datatype::BinaryLiteral::from(vec![
                1, 0, 0, 0, 0, 0, 0, 0, 0,
            ]));
            chunk.append_datum(0, &value);
            chunk.append_datum(0, &value);
            let mut checker = VecGroupChecker::new(vec![column(0, field)]);
            let result = checker.split_into_groups(&context, &chunk);
            if level == ErrorLevel::Error {
                let Err(EvalError::Conversion(error)) = result else {
                    panic!("expected Go's conversion error, got {result:?}");
                };
                let error = error.to_sql_error();
                assert_eq!((error.code, error.message.as_str()), (1292, message));
                assert!(checker.previous_last_key.is_none());
                assert_eq!(checker.group_count(), 0);
            } else {
                assert!(!result.unwrap());
                assert_eq!(ranges(&mut checker), [(0, 2)]);
                assert_eq!(
                    checker.previous_last_key.as_deref(),
                    Some(&[3, 127, 255, 255, 255, 255, 255, 255, 255][..])
                );
            }
            let expected = if level == ErrorLevel::Warn {
                vec![(1292, message.to_owned()); 2]
            } else {
                vec![]
            };
            assert_eq!(*context.warnings.borrow(), expected);
        }
    }

    #[test]
    fn integer_column_groups_follow_selected_rows_and_nulls() {
        for code in [
            FieldTypeCode::Tiny,
            FieldTypeCode::Short,
            FieldTypeCode::Int24,
            FieldTypeCode::Long,
            FieldTypeCode::LongLong,
            FieldTypeCode::Year,
        ] {
            let field = FieldType::new(code);
            let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field), 7);
            for value in [Some(7), None, Some(2), Some(2), None, Some(1), Some(1)] {
                match value {
                    Some(value) => chunk.append_int64(0, value),
                    None => chunk.append_null(0),
                }
            }
            chunk.set_sel(Some(vec![4, 1, 5, 6, 2, 3, 0]));
            let mut checker = VecGroupChecker::new(vec![column(0, field)]);
            assert!(!checker.split_into_groups(&NoColumns, &chunk).unwrap());
            assert_eq!(ranges(&mut checker), vec![(0, 2), (2, 4), (4, 6), (6, 7)]);
            chunk.set_sel(Some(vec![0]));
            assert!(checker.split_into_groups(&NoColumns, &chunk).unwrap());
            assert_eq!(ranges(&mut checker), vec![(0, 1)]);
        }
    }

    #[test]
    fn groups_continue_across_chunk_boundaries() {
        let field = FieldType::new(FieldTypeCode::LongLong);
        let mut checker = VecGroupChecker::new(vec![column(0, field.clone())]);
        let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field), 4);
        for value in [1, 1, 2, 2] {
            chunk.append_int64(0, value);
        }
        assert!(!checker.split_into_groups(&NoColumns, &chunk).unwrap());
        assert_eq!(checker.group_count(), 2);
        assert_eq!(ranges(&mut checker), [(0, 2), (2, 4)]);

        let mut next = Chunk::new_chunk_with_capacity(&[field], 3);
        for value in [2, 3, 3] {
            next.append_int64(0, value);
        }
        assert!(checker.split_into_groups(&NoColumns, &next).unwrap());
        assert_eq!(ranges(&mut checker), [(0, 1), (1, 3)]);
    }

    #[test]
    fn equal_boundary_keys_skip_interior_evaluation_warnings() {
        #[derive(Default)]
        struct Warnings(std::cell::RefCell<Vec<(u16, String)>>);
        impl Columns for Warnings {
            fn get(&self, _: &[tidb_exprctx::Name]) -> Option<Datum> {
                None
            }
            fn append_warning(&self, code: u16, message: &str) {
                self.0.borrow_mut().push((code, message.to_owned()));
            }
        }
        let field = FieldType::new(FieldTypeCode::Varchar);
        let expr = tidb_expr::wrap_cast::build_cast_function(
            &tidb_expr::wrap_cast::UnfoldedBuildContext,
            column(0, field.clone()),
            FieldType::new(FieldTypeCode::LongLong),
        )
        .unwrap();
        let mut chunk = Chunk::new_chunk_with_capacity(&[field], 32);
        for _ in 0..32 {
            chunk.append_string(0, "1bad");
        }
        let context = Warnings::default();
        let mut checker = VecGroupChecker::new(vec![expr]);
        assert!(!checker.split_into_groups(&context, &chunk).unwrap());
        assert_eq!(ranges(&mut checker), [(0, 32)]);
        assert_eq!(context.0.borrow().len(), 2);
        assert!(context.0.borrow().iter().all(|(code, _)| *code == 1292));

        // Different boundaries require a complete column evaluation after
        // the two endpoint evaluations, including rows already compared.
        context.0.borrow_mut().clear();
        chunk.append_string(0, "2bad");
        assert!(checker.split_into_groups(&context, &chunk).unwrap());
        assert_eq!(ranges(&mut checker), [(0, 32), (32, 33)]);
        assert_eq!(context.0.borrow().len(), 35);
    }

    #[test]
    fn source_group_count_matrix() {
        let cases = [
            (&[1024, 1][..], 1, 1025, &[false, false][..]),
            (&[1024, 1][..], 1025, 1, &[false, true][..]),
            (&[1, 1][..], 2, 1, &[false, true][..]),
            (&[1, 1][..], 1, 2, &[false, false][..]),
            (&[2, 2][..], 2, 2, &[false, false][..]),
            (&[2, 2][..], 4, 1, &[false, true][..]),
        ];
        let field = FieldType::new(FieldTypeCode::LongLong);

        for (chunk_rows, same_rows, expected_groups, expected_flags) in cases {
            let mut checker = VecGroupChecker::new(vec![column(0, field.clone())]);
            let mut global_row = 0usize;
            let mut groups = 0usize;
            for (chunk_index, rows) in chunk_rows.iter().copied().enumerate() {
                let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field), rows);
                for _ in 0..rows {
                    chunk.append_int64(0, (global_row / same_rows) as i64);
                    global_row += 1;
                }
                let continues = checker.split_into_groups(&NoColumns, &chunk).unwrap();
                assert_eq!(continues, expected_flags[chunk_index]);
                groups += checker.group_count() - usize::from(continues);
            }
            assert_eq!(groups, expected_groups);
        }
    }

    #[test]
    fn collation_and_padding_define_string_groups() {
        let keys = ["aaa", "AAA", "😜", "😃", "À", "A"]
            .into_iter()
            .map(|value| vec![Datum::new_string_datum(value)])
            .collect::<Vec<_>>();
        let mut checker = VecGroupChecker::new(Vec::new());

        checker
            .split_evaluated(&keys, &[Collation::Binary])
            .unwrap();
        assert_eq!(ranges(&mut checker).len(), 6);

        checker = VecGroupChecker::new(Vec::new());
        checker
            .split_evaluated(&keys, &[Collation::Utf8Mb4GeneralCi])
            .unwrap();
        assert_eq!(ranges(&mut checker), [(0, 2), (2, 4), (4, 6)]);

        checker = VecGroupChecker::new(Vec::new());
        checker
            .split_evaluated(&keys, &[Collation::Utf8Mb4UnicodeCi])
            .unwrap();
        assert_eq!(ranges(&mut checker), [(0, 2), (2, 4), (4, 6)]);

        let padded = ["a", "a  ", "a    "]
            .into_iter()
            .map(|value| vec![Datum::new_string_datum(value)])
            .collect::<Vec<_>>();
        checker = VecGroupChecker::new(Vec::new());
        checker
            .split_evaluated(&padded, &[Collation::Utf8Mb4Bin])
            .unwrap();
        assert_eq!(ranges(&mut checker), [(0, 3)]);
    }

    #[test]
    fn previous_key_owns_variable_length_values() {
        let field = FieldType::new(FieldTypeCode::VarString);
        let mut checker = VecGroupChecker::new(vec![column(0, field.clone())]);
        let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field), 1);
        chunk.append_string(0, "abc");
        checker.split_into_groups(&NoColumns, &chunk).unwrap();

        chunk.reset();
        chunk.append_string(0, "replacement that grows the source buffer");

        let mut next = Chunk::new_chunk_with_capacity(&[field], 1);
        next.append_string(0, "abc");
        assert!(checker.split_into_groups(&NoColumns, &next).unwrap());
    }

    #[test]
    fn previous_key_deep_clones_decimal_and_json_values() {
        let originals = [
            Datum::Decimal(Decimal::from_int(123)),
            Datum::Json(BinaryJSON::parse(r#"{"123":123}"#).unwrap()),
        ];
        let replacements = [
            Datum::Decimal(Decimal::from_int(456)),
            Datum::Json(BinaryJSON::parse(r#"{"456":456}"#).unwrap()),
        ];

        for (original, replacement) in originals.into_iter().zip(replacements) {
            let mut checker = VecGroupChecker::new(Vec::new());
            let mut first = vec![vec![original.clone()]];
            checker
                .split_evaluated(&first, &[Collation::Binary])
                .unwrap();
            first[0][0] = replacement;
            assert!(checker
                .split_evaluated(&[vec![original]], &[Collation::Binary])
                .unwrap());
        }
    }

    #[test]
    fn nulls_are_equal_only_to_adjacent_nulls() {
        let keys = vec![
            vec![Datum::Int(1), Datum::Null],
            vec![Datum::Int(1), Datum::Null],
            vec![Datum::Int(1), Datum::Int(2)],
            vec![Datum::Int(2), Datum::Null],
        ];
        let mut checker = VecGroupChecker::new(Vec::new());
        checker
            .split_evaluated(&keys, &[Collation::Binary, Collation::Binary])
            .unwrap();
        assert_eq!(ranges(&mut checker), [(0, 2), (2, 3), (3, 4)]);
    }

    #[test]
    fn enum_grouping_uses_the_member_name_in_the_string_domain() {
        let keys = vec![
            vec![Datum::new_enum(
                MysqlEnum::new("same", 1),
                Collation::Utf8Mb4GeneralCi,
            )],
            vec![Datum::new_enum(
                MysqlEnum::new("same", 2),
                Collation::Utf8Mb4GeneralCi,
            )],
            vec![Datum::new_enum(
                MysqlEnum::new("other", 3),
                Collation::Utf8Mb4GeneralCi,
            )],
        ];
        let mut checker = VecGroupChecker::new(Vec::new());
        checker
            .split_evaluated(&keys, &[Collation::Utf8Mb4GeneralCi])
            .unwrap();
        assert_eq!(ranges(&mut checker), [(0, 2), (2, 3)]);
    }

    #[test]
    fn cross_chunk_float_identity_uses_the_source_encoded_key() {
        let field = FieldType::new(FieldTypeCode::Double);
        let chunk = |values: &[f64]| {
            let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field), values.len());
            for value in values {
                chunk.append_float64(0, *value);
            }
            chunk
        };
        let mut checker = VecGroupChecker::new(vec![column(0, field.clone())]);
        checker
            .split_into_groups(&NoColumns, &chunk(&[-0.0]))
            .unwrap();
        assert!(checker
            .split_into_groups(&NoColumns, &chunk(&[0.0]))
            .unwrap());

        let nan = f64::from_bits(0x7ff8_0000_0000_0001);
        checker = VecGroupChecker::new(vec![column(0, field.clone())]);
        checker
            .split_into_groups(&NoColumns, &chunk(&[nan]))
            .unwrap();
        assert!(checker
            .split_into_groups(&NoColumns, &chunk(&[nan]))
            .unwrap());
        assert!(!checker
            .split_into_groups(&NoColumns, &chunk(&[f64::from_bits(0x7ff8_0000_0000_0002)]),)
            .unwrap());

        checker = VecGroupChecker::new(vec![column(0, field.clone())]);
        checker
            .split_into_groups(&NoColumns, &chunk(&[-0.0, 0.0, nan, nan]))
            .unwrap();
        assert_eq!(ranges(&mut checker), [(0, 2), (2, 3), (3, 4)]);
    }

    #[test]
    fn selected_float_column_grouping_handles_nulls_signed_zero_and_nan() {
        for code in [FieldTypeCode::Float, FieldTypeCode::Double] {
            let field = FieldType::new(code);
            let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field), 6);
            for value in [
                Some(f64::NAN),
                None,
                Some(0.0),
                Some(f64::NAN),
                Some(-0.0),
                None,
            ] {
                match value {
                    None => chunk.append_null(0),
                    Some(value) if code == FieldTypeCode::Float => {
                        chunk.append_float32(0, value as f32);
                    }
                    Some(value) => chunk.append_float64(0, value),
                }
            }
            chunk.set_sel(Some(vec![5, 1, 4, 2, 0, 3]));
            let mut checker = VecGroupChecker::new(vec![column(0, field)]);
            assert!(!checker.split_into_groups(&NoColumns, &chunk).unwrap());
            assert_eq!(ranges(&mut checker), [(0, 2), (2, 4), (4, 5), (5, 6)]);
        }
    }

    #[test]
    fn native_boundaries_match_datum_keys_for_selected_composite_rows() {
        use tidb_datatype::FieldTypeFlags;

        let mut unsigned = FieldType::new(FieldTypeCode::LongLong);
        unsigned.add_flags(FieldTypeFlags::UNSIGNED);
        let fields = [
            unsigned,
            FieldType::new(FieldTypeCode::Varchar).with_collation(Collation::Utf8Mb4GeneralCi),
            FieldType::new(FieldTypeCode::NewDecimal),
            FieldType::new(FieldTypeCode::Json),
        ];
        let mut chunk = Chunk::new_chunk_with_capacity(&fields, 4);
        for (integer, string, decimal, json) in [
            (u64::MAX, "a ", "-1234567890123456789.000100", "[1.0]"),
            (u64::MAX, "A", "-1234567890123456789.000100", "[1]"),
            (0, "z", "0.000000000", "null"),
        ] {
            chunk.append_uint64(0, integer);
            chunk.append_string(1, string);
            let decimal = Decimal::from_literal(decimal).to_my_decimal().unwrap();
            chunk.append_my_decimal(2, &decimal);
            chunk.append_json(3, &BinaryJSON::parse(json).unwrap());
        }
        for index in 0..fields.len() {
            chunk.append_null(index);
        }

        let items: Vec<_> = fields
            .into_iter()
            .enumerate()
            .map(|(i, field)| column(i, field))
            .collect();
        let mut native = VecGroupChecker::new(items.clone());
        let mut generic = VecGroupChecker::new(items);
        generic.boundary_columns = None;
        for indices in [vec![3, 2, 0, 1], vec![1, 0, 2, 3], vec![3, 3], vec![0]] {
            chunk.set_sel(Some(indices));
            let first = chunk.get_row(0).idx();
            let last = chunk.get_row(chunk.num_rows() - 1).idx();
            assert!(native.try_native_boundaries(&chunk, first, last));
            assert_eq!(
                native.split_into_groups(&NoColumns, &chunk).unwrap(),
                generic.split_into_groups(&NoColumns, &chunk).unwrap(),
            );
            assert_eq!(native.first_group_key, generic.first_group_key);
            assert_eq!(native.previous_last_key, generic.previous_last_key);
            assert_eq!(ranges(&mut native), ranges(&mut generic));
        }
    }

    #[test]
    fn selected_json_rows_group_by_value_across_numeric_encodings() {
        let field = FieldType::new(FieldTypeCode::Json);
        let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field), 6);
        for value in [Some("[2]"), None, Some("[1.0]"), Some("[1]"), None, Some("[3]")] {
            match value {
                Some(value) => chunk.append_json(0, &BinaryJSON::parse(value).unwrap()),
                None => chunk.append_null(0),
            }
        }
        chunk.set_sel(Some(vec![0, 2, 3, 1, 4, 5]));
        let mut checker = VecGroupChecker::new(vec![column(0, field)]);
        assert!(!checker.split_into_groups(&NoColumns, &chunk).unwrap());
        assert_eq!(ranges(&mut checker), [(0, 1), (1, 3), (3, 5), (5, 6)]);
    }

    #[test]
    fn empty_items_and_reset_match_the_internal_contract() {
        let field = FieldType::new(FieldTypeCode::LongLong);
        let mut chunk = Chunk::new_chunk_with_capacity(&[field], 2);
        chunk.append_int64(0, 1);
        chunk.append_int64(0, 2);
        let mut checker = VecGroupChecker::new(Vec::new());
        assert!(checker.split_into_groups(&NoColumns, &chunk).unwrap());
        assert_eq!(checker.get_next_group(), (0, 2));
        assert!(checker.is_exhausted());

        checker
            .split_evaluated(
                &[vec![Datum::Int(1)], vec![Datum::Int(2)]],
                &[Collation::Binary],
            )
            .unwrap();
        assert_eq!(checker.get_next_group(), (0, 1));
        assert!(!checker.is_exhausted());
        checker.reset();
        assert!(checker.is_exhausted());
        assert_eq!(checker.group_count(), 0);
    }
    /// Go `getFirstAndLastRowDatum` / `SplitIntoGroups`: a quotient holds more
    /// fraction digits than it shows, so encoding its key gives `ErrTruncated`,
    /// which `HandleError` turns into one warning per key.
    #[test]
    fn quotient_boundary_keys_warn_and_keep_their_digits() {
        struct Warnings(std::cell::RefCell<Vec<u16>>);
        impl Columns for Warnings {
            fn get(&self, _: &[tidb_exprctx::Name]) -> Option<Datum> {
                None
            }
            fn truncate_level(&self) -> tidb_exprctx::ErrorLevel {
                tidb_exprctx::ErrorLevel::Warn
            }
            fn append_warning(&self, code: u16, _: &str) {
                self.0.borrow_mut().push(code);
            }
        }
        let mut field = FieldType::new(FieldTypeCode::NewDecimal);
        field.set_flen(24);
        field.set_decimal(14);
        let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field), 3);
        for dividend in [1, 2, 2] {
            let value = Decimal::parse_mysql(&format!("{dividend}.0000000000")).0;
            let value = value.decimal_div(&Decimal::parse_mysql("3.0000000000").0, 4).unwrap();
            chunk.append_datum(0, &Datum::Decimal(value));
        }
        let warnings = Warnings(Default::default());
        let mut checker = VecGroupChecker::new(vec![column(0, field)]);
        assert!(!checker.split_into_groups(&warnings, &chunk).unwrap());
        assert_eq!(ranges(&mut checker), [(0, 1), (1, 3)]);
        assert_eq!(*warnings.0.borrow(), [1265, 1265]);
    }
}
