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

//! `pkg/expression/evaluator.go`: evaluate a projection's calculated
//! expressions before transferring any direct input-column owners.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_chunk::chunk_util::ColumnSwapHelper;
use tidb_datatype::Datum;

use crate::expression::Expression;
use tidb_exprctx::context::{Columns, EvalError};
use tidb_exprctx::optional::{OptionalEvalPropKey, OptionalEvalPropKeySet};

/// Go `HasGetSetVarFunc`: whether an expression contains a user-variable read
/// or assignment at any depth.
#[must_use]
pub fn has_get_set_var_func(expression: &Expression) -> bool {
    let Expression::ScalarFunction(function) = expression else {
        return false;
    };

    let name = function.func_name.lowercase();
    name == "setvar" || name == "getvar" || function.get_args().iter().any(has_get_set_var_func)
}

/// Go `Vectorizable`: whether expressions may be evaluated column by column.
///
/// User-variable functions require select-list order for every row. Sequence
/// functions also require row-major order when a top-level `nextval` is mixed
/// with `lastval`/`setval`, or when more than one top-level `nextval` appears.
#[must_use]
pub fn vectorizable(expressions: &[Expression]) -> bool {
    if expressions.iter().any(has_get_set_var_func) {
        return false;
    }

    let mut nextval = 0;
    let mut lastval = 0;
    let mut setval = 0;
    for expression in expressions {
        let Expression::ScalarFunction(function) = expression else {
            continue;
        };
        match function.func_name.lowercase() {
            "nextval" => nextval += 1,
            "lastval" => lastval += 1,
            "setval" => setval += 1,
            _ => {}
        }
    }

    !((nextval > 0 && (lastval > 0 || setval > 0)) || nextval > 1)
}

/// Go `expression.VecEvalBool`/`VectorizedFilterConsiderNull`.
///
/// The returned mask is indexed by the physical rows of `input`, just like
/// Go's `selected` slice. The caller-supplied `selected` and `nulls` vectors
/// are output buffers (their previous contents are discarded); the input
/// chunk's selection vector is reapplied after evaluating physical rows.
/// As in Go, the vector path preserves NULL from equality rewritten from IN
/// until later conjuncts reject the row; ordinary NULL rejects it immediately.
///
/// Each filter selects its signature's typed column kernel when both the
/// session flag and `Expression.Vectorized` allow it. Go's non-vectorized
/// signatures use row evaluation over the surviving input selection.
pub fn vectorized_filter_consider_null<C: Columns>(
    ctx: &C,
    vec_enabled: bool,
    filters: &[Expression],
    input: &Chunk,
    selected: Vec<bool>,
    nulls: Vec<bool>,
) -> Result<(Vec<bool>, Vec<bool>), EvalError> {
    let (mut selected, nulls) = filter_physical_rows(
        ctx,
        vec_enabled,
        filters,
        input,
        selected,
        nulls,
        !vec_enabled || !vectorizable(filters),
    )?;
    apply_input_selection(input, &mut selected);
    Ok((selected, nulls))
}

/// Go `VectorizedFilterConsiderNull` on a uniquely held chunk: installs and
/// restores the temporary selection vector in place without cloning input
/// columns.
pub fn vectorized_filter_consider_null_in_place<C: Columns>(
    ctx: &C,
    vec_enabled: bool,
    filters: &[Expression],
    input: &mut Chunk,
    selected: Vec<bool>,
    nulls: Vec<bool>,
) -> Result<(Vec<bool>, Vec<bool>), EvalError> {
    let (mut selected, nulls) = filter_physical_rows_in_place_with_eval(
        ctx,
        vec_enabled,
        filters,
        input,
        selected,
        nulls,
        !vec_enabled || !vectorizable(filters),
        |filter, field, ctx, chunk, result| {
            crate::scalar_function::vec_eval::eval_into(
                filter,
                field.eval_type(),
                ctx,
                chunk,
                result,
            )
        },
    )?;
    apply_input_selection(input, &mut selected);
    Ok((selected, nulls))
}

/// Go `VectorizedFilter` on a uniquely held chunk without cloning input columns.
pub fn vectorized_filter_in_place<C: Columns>(
    ctx: &C,
    vec_enabled: bool,
    filters: &[Expression],
    input: &mut Chunk,
    selected: Vec<bool>,
) -> Result<Vec<bool>, EvalError> {
    vectorized_filter_consider_null_in_place(ctx, vec_enabled, filters, input, selected, Vec::new())
        .map(|(selected, _)| selected)
}

/// Go VecEvalBool: filter-major three-valued evaluation of physical rows.
/// Unlike VectorizedFilterConsiderNull, disabling typed vector evaluation
/// does not switch to rowBasedFilter's NULL handling or intersect input Sel.
pub fn vec_eval_bool<C: Columns>(
    ctx: &C,
    vec_enabled: bool,
    filters: &[Expression],
    input: &Chunk,
    selected: Vec<bool>,
    nulls: Vec<bool>,
) -> Result<(Vec<bool>, Vec<bool>), EvalError> {
    filter_physical_rows(ctx, vec_enabled, filters, input, selected, nulls, false)
}

/// Go `VecEvalBool` on a uniquely held chunk without cloning input columns.
pub fn vec_eval_bool_in_place<C: Columns>(
    ctx: &C,
    vec_enabled: bool,
    filters: &[Expression],
    input: &mut Chunk,
    selected: Vec<bool>,
    nulls: Vec<bool>,
) -> Result<(Vec<bool>, Vec<bool>), EvalError> {
    filter_physical_rows_in_place_with_eval(
        ctx,
        vec_enabled,
        filters,
        input,
        selected,
        nulls,
        false,
        |filter, field, ctx, chunk, result| {
            crate::scalar_function::vec_eval::eval_into(
                filter,
                field.eval_type(),
                ctx,
                chunk,
                result,
            )
        },
    )
}

/// Restores the caller's original selection vector on every exit path
/// (normal return, error, or panic), mirroring Go `VecEvalBool`'s
/// `defer input.SetSel(oldSel)`.
struct TempSelGuard<'a> {
    chunk: &'a mut Chunk,
    saved_sel: Option<Vec<usize>>,
}

impl<'a> TempSelGuard<'a> {
    fn new(chunk: &'a mut Chunk) -> Self {
        let saved_sel = chunk.take_sel();
        Self { chunk, saved_sel }
    }
}

impl Drop for TempSelGuard<'_> {
    fn drop(&mut self) {
        self.chunk.set_sel(self.saved_sel.take());
    }
}

#[allow(clippy::too_many_arguments)]
fn filter_physical_rows_in_place_with_eval<C: Columns>(
    ctx: &C,
    vec_enabled: bool,
    filters: &[Expression],
    input: &mut Chunk,
    mut selected: Vec<bool>,
    mut nulls: Vec<bool>,
    row_based: bool,
    mut eval_column_wise: impl FnMut(
        &Expression,
        &tidb_datatype::FieldType,
        &C,
        &Chunk,
        &mut tidb_chunk::column::Column,
    ) -> Result<(), EvalError>,
) -> Result<(Vec<bool>, Vec<bool>), EvalError> {
    let physical_rows = input.physical_rows();
    selected.clear();
    selected.resize(physical_rows, true);
    nulls.clear();
    nulls.resize(physical_rows, false);
    if filters.is_empty() {
        return Ok((selected, nulls));
    }
    if row_based {
        for filter in filters {
            let int_type = filter
                .static_type()
                .is_some_and(|ty| ty.eval_type() == tidb_datatype::EvalType::Int);
            for row_index in 0..physical_rows {
                if !selected[row_index] {
                    continue;
                }
                let value = filter.eval(ctx, input.physical_row(row_index))?;
                let truth = crate::truthy_of(&value)?;
                if truth.is_none() && int_type {
                    nulls[row_index] = true;
                }
                selected[row_index] = truth == Some(true);
            }
        }
        return Ok((selected, nulls));
    }
    // Go `VecEvalBool`: install the shrinking physical row set `sel` directly
    // onto `input` via `TempSelGuard` without cloning input columns.
    let guard = TempSelGuard::new(input);
    let mut sel: Vec<usize> = (0..physical_rows).collect();
    let mut is_zero: Vec<i8> = Vec::with_capacity(physical_rows);
    let typed_truth_code = |value: &Datum, filter: &Expression| -> Result<i8, EvalError> {
        Ok(
            match crate::coerce::vec_truthy_of(value, filter.static_type())? {
                None => -1,
                Some(false) => 0,
                Some(true) => 1,
            },
        )
    };
    for filter in filters {
        if sel.is_empty() {
            break;
        }
        let column_wise = vec_enabled && crate::chunk_executor::vectorized(filter);
        is_zero.clear();
        if column_wise {
            let field = filter.static_type().expect("typed filter");
            let mut result = tidb_chunk::column::Column::default();
            guard.chunk.set_sel(Some(std::mem::take(&mut sel)));
            let eval_result = eval_column_wise(filter, field, ctx, guard.chunk, &mut result);
            sel = guard.chunk.take_sel().unwrap_or_default();
            eval_result?;
            for i in 0..sel.len() {
                let value = crate::scalar_function::vec_eval::value(
                    &result,
                    i,
                    field.eval_type(),
                    Some(field),
                );
                let value = crate::scalar_function::can_implicit_eval_int(
                    filter,
                    &value,
                    tidb_datatype::EvalType::Real,
                )
                .unwrap_or(value);
                is_zero.push(typed_truth_code(&value, filter)?);
            }
        } else {
            if vec_enabled && matches!(filter, Expression::ScalarSubQuery(_)) {
                return Err(crate::scalar_subquery::vec_eval_error());
            }
            for &physical in &sel {
                is_zero.push(typed_truth_code(
                    &filter.eval(ctx, guard.chunk.physical_row(physical))?,
                    filter,
                )?);
            }
        }
        let mut kept = 0;
        let eq_from_in = crate::expression::is_eq_cond_from_in(filter);
        for index in 0..sel.len() {
            let physical = sel[index];
            match is_zero[index] {
                -1 if !eq_from_in => continue,
                0 => {
                    nulls[physical] = false;
                    continue;
                }
                _ => {
                    if is_zero[index] == -1 {
                        nulls[physical] = true;
                    }
                    sel[kept] = physical;
                    kept += 1;
                }
            }
        }
        sel.truncate(kept);
    }
    drop(guard);
    selected.fill(false);
    for &physical in &sel {
        selected[physical] = !nulls[physical];
    }
    Ok((selected, nulls))
}

fn filter_physical_rows<C: Columns>(
    ctx: &C,
    vec_enabled: bool,
    filters: &[Expression],
    input: &Chunk,
    mut selected: Vec<bool>,
    mut nulls: Vec<bool>,
    row_based: bool,
) -> Result<(Vec<bool>, Vec<bool>), EvalError> {
    // `Chunk::num_rows` is selection-aware in Rust. Go's VecEvalBool instead
    // clears the input selection while evaluating and returns a mask sized to
    // all physical rows, then reapplies the original selection. Derive that
    // physical width without mutating the caller's chunk.
    let physical_rows = input.physical_rows();
    selected.clear();
    selected.resize(physical_rows, true);
    nulls.clear();
    nulls.resize(physical_rows, false);
    if filters.is_empty() {
        return Ok((selected, nulls));
    }

    // Go falls back to rowBasedFilter when vectorization is disabled or any
    // filter is not vectorizable. Keep the same filter-major order and
    // three-valued truth handling in that branch.
    if row_based {
        for filter in filters {
            let int_type = filter
                .static_type()
                .is_some_and(|ty| ty.eval_type() == tidb_datatype::EvalType::Int);
            for row_index in 0..physical_rows {
                if !selected[row_index] {
                    continue;
                }
                let value = filter.eval(ctx, input.physical_row(row_index))?;
                let truth = crate::truthy_of(&value)?;
                if truth.is_none() && int_type {
                    nulls[row_index] = true;
                }
                selected[row_index] = truth == Some(true);
            }
        }
        return Ok((selected, nulls));
    }

    // Go `VecEvalBool`: `sel` is the live physical row set. Each filter runs
    // over it and removes the rows it rejects, so a later filter never
    // evaluates a row an earlier one dropped.
    let mut sel: Vec<usize> = (0..physical_rows).collect();
    // Go's `isZero`: -1 NULL, 0 false, 1 true, one entry per row of `sel`.
    let mut is_zero: Vec<i8> = Vec::new();
    // Go `toBool` decides by the filter's type: see `vec_truthy_of`.
    let typed_truth_code = |value: &Datum, filter: &Expression| -> Result<i8, EvalError> {
        Ok(
            match crate::coerce::vec_truthy_of(value, filter.static_type())? {
                None => -1,
                Some(false) => 0,
                Some(true) => 1,
            },
        )
    };
    let mut cloned_input: Option<Chunk> = None;
    for filter in filters {
        if sel.is_empty() {
            break;
        }
        let column_wise = vec_enabled && crate::chunk_executor::vectorized(filter);
        is_zero.clear();
        if column_wise {
            let selected_input = cloned_input.get_or_insert_with(|| input.clone());
            selected_input.set_sel(Some(std::mem::take(&mut sel)));
            let field = filter.static_type().expect("typed filter");
            let mut result = tidb_chunk::column::Column::default();
            let eval_result = crate::scalar_function::vec_eval::eval_into(
                filter,
                field.eval_type(),
                ctx,
                selected_input,
                &mut result,
            );
            sel = selected_input.take_sel().unwrap_or_default();
            eval_result?;
            for i in 0..sel.len() {
                let value = crate::scalar_function::vec_eval::value(
                    &result,
                    i,
                    field.eval_type(),
                    Some(field),
                );
                // Go `VecEvalBool`: `CanImplicitEvalReal` (DAYNAME) takes
                // the expression's REAL value, its weekday index.
                let value = crate::scalar_function::can_implicit_eval_int(
                    filter,
                    &value,
                    tidb_datatype::EvalType::Real,
                )
                .unwrap_or(value);
                is_zero.push(typed_truth_code(&value, filter)?);
            }
        } else {
            if vec_enabled && matches!(filter, Expression::ScalarSubQuery(_)) {
                return Err(crate::scalar_subquery::vec_eval_error());
            }
            for &physical in &sel {
                is_zero.push(typed_truth_code(
                    &filter.eval(ctx, input.physical_row(physical))?,
                    filter,
                )?);
            }
        }
        let mut kept = 0;
        // Go: `eType != types.ETInt || !isEQCondFromIn` drops a NULL row.
        let eq_from_in = crate::expression::is_eq_cond_from_in(filter)
            && filter
                .static_type()
                .is_some_and(|ty| ty.eval_type() == tidb_datatype::EvalType::Int);
        for index in 0..sel.len() {
            let physical = sel[index];
            match is_zero[index] {
                -1 if !eq_from_in => continue,
                0 => {
                    nulls[physical] = false;
                    continue;
                }
                _ => {
                    if is_zero[index] == -1 {
                        nulls[physical] = true;
                    }
                    sel[kept] = physical;
                    kept += 1;
                }
            }
        }
        sel.truncate(kept);
    }
    selected.fill(false);
    for &physical in &sel {
        selected[physical] = !nulls[physical];
    }
    Ok((selected, nulls))
}

fn apply_input_selection(input: &Chunk, selected: &mut [bool]) {
    if let Some(sel) = input.sel() {
        let mut in_selection = vec![false; selected.len()];
        for &physical in sel {
            in_selection[physical] = true;
        }
        for (kept, present) in selected.iter_mut().zip(in_selection) {
            *kept &= present;
        }
    }
}

/// Convenience form matching Go `VectorizedFilter` when the caller does not
/// need the per-row NULL mask.
pub fn vectorized_filter<C: Columns>(
    ctx: &C,
    vec_enabled: bool,
    filters: &[Expression],
    input: &Chunk,
    selected: Vec<bool>,
) -> Result<Vec<bool>, EvalError> {
    vectorized_filter_consider_null(ctx, vec_enabled, filters, input, selected, Vec::new())
        .map(|(selected, _)| selected)
}

/// A failure from [`EvaluatorSuite::run`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EvaluatorError {
    /// A calculated expression failed.
    Eval(EvalError),
    /// The chunk ownership transfer rejected an invalid chunk state.
    Chunk(&'static str),
}

impl From<EvalError> for EvaluatorError {
    fn from(error: EvalError) -> Self {
        EvaluatorError::Eval(error)
    }
}

/// Immutable projection expressions and logical column mapping. Actual input
/// column ownership is discovered separately by each execution's suite.
pub struct EvaluatorProgram {
    calculated_outputs: Vec<(usize, bool)>,
    calculated: Vec<Expression>,
    vectorizable: bool,
    column_mapping: HashMap<usize, Vec<usize>>,
}

impl EvaluatorProgram {
    /// Compile the context-independent part of Go `NewEvaluatorSuite`.
    ///
    /// When `avoid_column_evaluator` is true, direct columns are calculated
    /// cell by cell like any other expression. Otherwise their resolved input
    /// indexes are grouped into one [`ColumnSwapHelper`].
    #[must_use]
    pub fn new(exprs: Vec<Expression>, avoid_column_evaluator: bool) -> Self {
        let mut calculated = Vec::with_capacity(exprs.len());
        let mut calculated_outputs = Vec::with_capacity(exprs.len());
        let mut column_mapping = HashMap::<usize, Vec<usize>>::new();

        for (output_index, expression) in exprs.into_iter().enumerate() {
            if !avoid_column_evaluator {
                if let Expression::Column(column) = &expression {
                    let input_index = usize::try_from(column.index)
                        .expect("projection column index must be resolved");
                    column_mapping
                        .entry(input_index)
                        .or_default()
                        .push(output_index);
                    continue;
                }
            }
            calculated_outputs.push((output_index, crate::chunk_executor::vectorized(&expression)));
            calculated.push(expression);
        }

        let vectorizable = vectorizable(&calculated);
        Self {
            calculated_outputs,
            calculated,
            vectorizable,
            column_mapping,
        }
    }
}

impl EvaluatorProgram {
    /// Go `defaultEvaluator.RequiredOptionalEvalProps`: every optional
    /// evaluation property the calculated (non-column) expressions require.
    #[must_use]
    pub fn required_optional_eval_props(&self) -> OptionalEvalPropKeySet {
        self.calculated
            .iter()
            .fold(OptionalEvalPropKeySet::default(), |props, expr| {
                OptionalEvalPropKeySet(props.0 | get_optional_eval_props_for_expr(expr).0)
            })
    }
}

/// Go `GetOptionalEvalPropsForExpr`: the optional evaluation properties an
/// expression requires, its scalar function's own set joined with every
/// argument's. Columns and constants require none.
#[must_use]
pub fn get_optional_eval_props_for_expr(expr: &Expression) -> OptionalEvalPropKeySet {
    match expr {
        Expression::ScalarFunction(function) => function.get_args().iter().fold(
            builtin_required_optional_eval_props(&function.func_name.lowercase()),
            |props, arg| OptionalEvalPropKeySet(props.0 | get_optional_eval_props_for_expr(arg).0),
        ),
        _ => OptionalEvalPropKeySet::default(),
    }
}

/// Go `builtinFunc.RequiredOptionalEvalProps`, keyed by the function name
/// that selects the signature: the `RequiredOptionalEvalProps` override of
/// each Go signature that reads an optional property through a
/// `*PropReader` (`builtin_info.go`, `builtin_miscellaneous.go`,
/// `builtin_other.go`, `builtin_time.go`, `builtin_encryption.go`). Every
/// other signature inherits `baseBuiltinFunc`'s empty set.
fn builtin_required_optional_eval_props(name: &str) -> OptionalEvalPropKeySet {
    use OptionalEvalPropKey::{
        AdvisoryLock, CurrentUser, DdlOwnerInfo, InfoSchema, KvStore, PrivilegeChecker,
        SequenceOperator, SessionVars, SqlExecutor,
    };
    let set = OptionalEvalPropKeySet::default();
    match name {
        // builtinCurrentUserSig, builtinCurrentRoleSig, builtinUserSig
        // (`user`, `session_user`, `system_user`).
        "current_user" | "current_role" | "user" | "session_user" | "system_user" => {
            set.add(CurrentUser)
        }
        // builtinFoundRowsSig, builtinCurrentResourceGroupSig,
        // builtinConnectionIDSig, builtinLastInsertID(WithID)Sig,
        // builtinRowCountSig, builtinSleepSig, builtinSet*VarSig,
        // builtinValues*Sig, builtinTiDBCurrentTsoSig.
        "found_rows"
        | "current_resource_group"
        | "connection_id"
        | "last_insert_id"
        | "row_count"
        | "sleep"
        | "setvar"
        | "values"
        | "tidb_current_tso" => set.add(SessionVars),
        // builtinTiDBIsDDLOwnerSig.
        "tidb_is_ddl_owner" => set.add(DdlOwnerInfo),
        // builtinTiDBMVCCInfoSig.
        "tidb_mvcc_info" => set.add(KvStore).add(PrivilegeChecker),
        // builtinTiDBEncodeRecordKeySig, builtinTiDBEncodeIndexKeySig.
        "tidb_encode_record_key" | "tidb_encode_index_key" => {
            set.add(InfoSchema).add(SessionVars).add(PrivilegeChecker)
        }
        // builtinTiDBDecodeKeySig.
        "tidb_decode_key" => set.add(InfoSchema),
        // builtinTiDBDecodeSQLDigestsSig.
        "tidb_decode_sql_digests" => set.add(SessionVars).add(SqlExecutor).add(PrivilegeChecker),
        // builtinNextValSig, builtinLastValSig, builtinSetValSig.
        "nextval" | "lastval" | "setval" => set
            .add(SequenceOperator)
            .add(SessionVars)
            .add(PrivilegeChecker),
        // builtinLockSig, builtinReleaseLockSig, builtinFreeLockSig,
        // builtinUsedLockSig, builtinReleaseAllLocksSig.
        "get_lock" | "release_lock" | "is_free_lock" | "is_used_lock" | "release_all_locks" => {
            set.add(AdvisoryLock)
        }
        // builtinTiDBBoundedStalenessSig.
        "tidb_bounded_staleness" => set.add(SessionVars).add(KvStore),
        // builtinValidatePasswordStrengthSig.
        "validate_password_strength" => set.add(SessionVars).add(CurrentUser),
        _ => set,
    }
}

/// Go `EvaluatorSuite`: executes a projection program with an execution-local
/// column ownership cache. Calculated expressions finish before owner moves,
/// so an evaluation error cannot leave the input chunk half-consumed.
pub struct EvaluatorSuite {
    program: Arc<EvaluatorProgram>,
    column_swap_helper: Option<ColumnSwapHelper>,
}

impl EvaluatorSuite {
    /// Go `NewEvaluatorSuite`: compile and instantiate a fresh program.
    #[must_use]
    pub fn new(exprs: Vec<Expression>, avoid_column_evaluator: bool) -> Self {
        Self::from_program(Arc::new(EvaluatorProgram::new(
            exprs,
            avoid_column_evaluator,
        )))
    }

    /// Instantiate without cloning or reclassifying expression trees. Go's
    /// merged column mapping depends on the first input chunk of this execution.
    #[must_use]
    pub fn from_program(program: Arc<EvaluatorProgram>) -> Self {
        let column_swap_helper = (!program.column_mapping.is_empty())
            .then(|| ColumnSwapHelper::from_mapping(program.column_mapping.clone()));
        Self {
            program,
            column_swap_helper,
        }
    }

    /// Go `EvaluatorSuite.Vectorizable`.
    #[must_use]
    pub fn vectorizable(&self) -> bool {
        self.program.vectorizable
    }

    /// Go `EvaluatorSuite.RequiredOptionalEvalProps`.
    #[must_use]
    pub fn required_optional_eval_props(&self) -> OptionalEvalPropKeySet {
        self.program.required_optional_eval_props()
    }

    /// Go `EvaluatorSuite.Run`.
    ///
    /// Safe expressions are evaluated column by column. Expressions with
    /// order-sensitive side effects are evaluated in select-list order for
    /// each row. Both modes finish before the helper transfers the first
    /// direct-column owner.
    pub fn run<C: Columns>(
        &self,
        ctx: &C,
        input: &mut Chunk,
        output: &mut Chunk,
    ) -> Result<(), EvaluatorError> {
        let rows = input.num_rows();
        let program = &self.program;
        if program.vectorizable {
            let vec_enabled = ctx.enable_vectorized_expression();
            for (&(output_index, vectorized), expression) in
                program.calculated_outputs.iter().zip(&program.calculated)
            {
                // Go `defaultEvaluator.run`: each expression independently
                // selects its signature's typed vector kernel or row evaluation.
                if vec_enabled && vectorized {
                    crate::scalar_function::vec_eval::eval_one(
                        expression,
                        ctx,
                        input,
                        output,
                        output_index,
                    )?;
                    continue;
                }
                for row_index in 0..rows {
                    let value = expression.eval(ctx, input.get_row(row_index))?;
                    output.append_datum(output_index, &value);
                }
            }
        } else {
            for row_index in 0..rows {
                for (&(output_index, _), expression) in
                    program.calculated_outputs.iter().zip(&program.calculated)
                {
                    let value = expression.eval(ctx, input.get_row(row_index))?;
                    output.append_datum(output_index, &value);
                }
            }
        }

        if let Some(helper) = &self.column_swap_helper {
            helper
                .swap_columns(input, output)
                .map_err(EvaluatorError::Chunk)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;
    use tidb_ast::CiString;
    use tidb_datatype::{Datum, Decimal, FieldType, FieldTypeCode};

    use crate::column::Column;
    use crate::constant::{Constant, ParamMarker};
    use crate::expression::ScalarFunction;
    use crate::NoColumns;

    fn long() -> FieldType {
        FieldType::new(FieldTypeCode::Long)
    }

    fn string() -> FieldType {
        FieldType::new(FieldTypeCode::VarString)
    }

    fn input_column(index: i64) -> Expression {
        let mut column = Column::new(index + 1, long());
        column.index = index;
        Expression::Column(column)
    }

    fn decimal_column(index: i64, field_type: &FieldType) -> Expression {
        let mut column = Column::new(index + 1, field_type.clone());
        column.index = index;
        Expression::Column(column)
    }

    fn int_const(value: i64) -> Expression {
        Expression::Constant(Constant::new(Datum::Int(value), long()))
    }

    fn string_const(value: &str) -> Expression {
        Expression::Constant(Constant::new(
            Datum::Bytes(value.as_bytes().to_vec()),
            string(),
        ))
    }

    fn scalar(name: &str, args: Vec<Expression>) -> Expression {
        crate::new_function::new_function_base(&crate::NoColumns, name, long(), args).unwrap()
    }

    #[test]
    fn vectorized_builtin_arithmetic_evaluates_rhs_before_merging_nulls() {
        // Go builtin_arithmetic_vec.go builtinArithmeticMultiplyIntSig.vecEvalInt
        // evaluates both argument columns before MergeNulls. The vec-vs-eval
        // harness in TestVectorizedBuiltinArithmeticFunc only uses safe ranges;
        // this boundary deliberately distinguishes its two evaluation paths.
        let expression = scalar(
            "mul",
            vec![input_column(0), scalar("abs", vec![input_column(1)])],
        );
        let mut input = Chunk::new_chunk_with_capacity(&[long(), long()], 1);
        input.append_null(0);
        input.append_int64(1, i64::MIN);
        assert!(expression
            .eval(&NoColumns, input.get_row(0))
            .unwrap()
            .is_null());
        let suite = EvaluatorSuite::new(vec![expression], false);
        let mut output = Chunk::new_chunk_with_capacity(&[long()], 1);
        let error = suite
            .run(&NoColumns, &mut input, &mut output)
            .expect_err("Go's vector kernel evaluates ABS even for a NULL left operand");
        assert!(matches!(error, EvaluatorError::Eval(_)), "{error:?}");
    }

    struct CountedParameter {
        value: Result<Datum, EvalError>,
        reads: Cell<usize>,
    }

    impl Columns for CountedParameter {
        fn get(&self, _: &[String]) -> Option<Datum> {
            None
        }

        fn param_value(&self, order: usize) -> Result<Datum, EvalError> {
            assert_eq!(order, 0);
            self.reads.set(self.reads.get() + 1);
            self.value.clone()
        }
    }

    fn parameter(field_type: FieldType) -> Expression {
        let mut constant = Constant::new(Datum::Null, field_type);
        constant.param_marker = Some(ParamMarker { order: 0 });
        Expression::Constant(constant)
    }

    #[test]
    fn vector_filter_reads_current_parameter_once_per_nonempty_chunk() {
        let filters = vec![parameter(long())];
        for value in [Datum::Null, Datum::Int(0), Datum::Int(1), Datum::Int(-1)] {
            for rows in [0, 1, 8] {
                let ctx = CountedParameter {
                    value: Ok(value.clone()),
                    reads: Cell::new(0),
                };
                let mut input = Chunk::new(&[], rows, rows.max(1));
                input.set_num_virtual_rows(rows);
                let (selected, nulls) = vectorized_filter_consider_null(
                    &ctx,
                    true,
                    &filters,
                    &input,
                    Vec::new(),
                    Vec::new(),
                )
                .unwrap();
                assert_eq!(
                    selected,
                    vec![crate::truthy_of(&value).unwrap() == Some(true); rows]
                );
                assert_eq!(nulls, vec![false; rows]);
                assert_eq!(ctx.reads.get(), usize::from(rows > 0));
            }
        }
    }

    #[test]
    fn constant_batch_reads_current_parameter_once_per_nonempty_chunk() {
        // Go Constant.VecEval* -> genVecFromConstExpr evaluates once, not
        // once per row. Reusing the suite must not freeze that execution.
        for (field_type, values) in [
            (long(), vec![Datum::Int(7), Datum::Null, Datum::Int(-9)]),
            (
                string(),
                vec![
                    Datum::Bytes(b"abc".to_vec()),
                    Datum::Bytes(vec![]),
                    Datum::Null,
                ],
            ),
        ] {
            let suite = EvaluatorSuite::new(vec![parameter(field_type.clone())], false);
            for value in values {
                for rows in [0, 1, 1024] {
                    let ctx = CountedParameter {
                        value: Ok(value.clone()),
                        reads: Cell::new(0),
                    };
                    let mut input = Chunk::new_chunk_with_capacity(&[], rows);
                    input.set_num_virtual_rows(rows);
                    let mut output =
                        Chunk::new_chunk_with_capacity(std::slice::from_ref(&field_type), rows);
                    suite.run(&ctx, &mut input, &mut output).unwrap();
                    assert_eq!(ctx.reads.get(), usize::from(rows != 0));
                    assert_eq!(output.num_rows(), rows);
                    for row in 0..rows {
                        let row = output.get_row(row);
                        match &value {
                            Datum::Null => assert!(row.is_null(0)),
                            Datum::Bytes(bytes) => assert_eq!(row.get_bytes(0), bytes.as_slice()),
                            _ => assert_eq!(row.get_datum(0, &field_type), value),
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn constant_batch_preserves_deferred_rows_and_side_effect_ordering() {
        // A deferred constant delegates to its expression in Go; its saved
        // value is not permission to broadcast the first input row.
        let mut deferred = Constant::new(Datum::Int(99), long());
        deferred.deferred_expr = Some(Box::new(input_column(0)));
        let suite = EvaluatorSuite::new(vec![Expression::Constant(deferred)], false);
        let mut input = Chunk::new_chunk_with_capacity(&[long()], 3);
        for value in [3, 7, 11] {
            input.append_int64(0, value);
        }
        let mut output = Chunk::new_chunk_with_capacity(&[long()], 3);
        suite.run(&NoColumns, &mut input, &mut output).unwrap();
        for (row, expected) in [3, 7, 11].into_iter().enumerate() {
            assert_eq!(output.get_row(row).get_int64(0), expected);
        }

        let suite = EvaluatorSuite::new(
            vec![parameter(long()), scalar("getvar", vec![string_const("v")])],
            false,
        );
        assert!(!suite.vectorizable());
        let ctx = CountedParameter {
            value: Ok(Datum::Int(8)),
            reads: Cell::new(0),
        };
        let mut output = Chunk::new_chunk_with_capacity(&[long(), long()], 3);
        suite.run(&ctx, &mut input, &mut output).unwrap();
        assert_eq!(ctx.reads.get(), 3);
        for row in 0..3 {
            assert_eq!(output.get_row(row).get_int64(0), 8);
            assert!(output.get_row(row).is_null(1));
        }
    }

    #[test]
    fn constant_batch_error_preserves_input_owners_and_skips_empty_input() {
        let suite = EvaluatorSuite::new(vec![input_column(0), parameter(long())], false);
        for rows in [0, 3] {
            let error = EvalError::Unsupported("unbound prepared parameter");
            let ctx = CountedParameter {
                value: Err(error.clone()),
                reads: Cell::new(0),
            };
            let mut input = Chunk::new_chunk_with_capacity(&[long()], rows);
            for _ in 0..rows {
                input.append_int64(0, 7);
            }
            let input_owner = input.column_handle(0);
            let mut output = Chunk::new_chunk_with_capacity(&[long(), long()], rows);
            let result = suite.run(&ctx, &mut input, &mut output);
            assert_eq!(ctx.reads.get(), usize::from(rows != 0));
            if rows == 0 {
                assert_eq!(result, Ok(()));
            } else {
                assert_eq!(result, Err(EvaluatorError::Eval(error)));
                assert!(input_owner.same_identity(&input.column_handle(0)));
                assert_eq!(input.num_rows(), rows);
            }
            assert_eq!(output.num_rows(), 0);
        }
    }

    #[test]
    fn numeric_batch_selection_signedness_and_preflight() {
        use tidb_datatype::FieldTypeFlags;
        for name in ["plus", "minus", "mul"] {
            for left_unsigned in [false, true] {
                for right_unsigned in [false, true] {
                    let field = |unsigned| {
                        let mut field = long();
                        if unsigned {
                            field.add_flags(FieldTypeFlags::UNSIGNED);
                        }
                        field
                    };
                    let left_type = field(left_unsigned);
                    let right_type = field(right_unsigned);
                    let out_type = field(left_unsigned || right_unsigned);
                    let mut left = Column::new(1, left_type.clone());
                    left.index = 0;
                    let mut right = Column::new(2, right_type.clone());
                    right.index = 1;
                    let expression = crate::new_function::new_function_base(
                        &crate::NoColumns,
                        name,
                        out_type.clone(),
                        vec![Expression::Column(left), Expression::Column(right)],
                    )
                    .unwrap();
                    let mut input = Chunk::new_chunk_with_capacity(&[left_type, right_type], 3);
                    for (left, right) in [(5, 2), (6, 3), (7, 4)] {
                        input.append_int64(0, left);
                        input.append_int64(1, right);
                    }
                    input.set_sel(Some(vec![2, 0]));
                    let mut output = Chunk::new_chunk_with_capacity(&[out_type.clone()], 2);
                    EvaluatorSuite::new(vec![expression], false)
                        .run(&crate::NoColumns, &mut input, &mut output)
                        .unwrap();
                    let expected = match name {
                        "plus" => [11, 7],
                        "minus" => [3, 3],
                        _ => [28, 10],
                    };
                    for (index, value) in expected.into_iter().enumerate() {
                        let expected = if left_unsigned || right_unsigned {
                            Datum::UInt(value)
                        } else {
                            Datum::Int(value as i64)
                        };
                        assert_eq!(output.get_row(index).get_datum(0, &out_type), expected);
                    }
                }
            }
        }
        let ctx = CountedParameter {
            value: Err(EvalError::Unsupported("unbound prepared parameter")),
            reads: Cell::new(0),
        };
        let unsupported = crate::new_function::new_function_base(
            &crate::NoColumns,
            "abs",
            long(),
            vec![input_column(0)],
        )
        .unwrap();
        let expression = crate::new_function::new_function_base(
            &crate::NoColumns,
            "plus",
            long(),
            vec![parameter(long()), unsupported],
        )
        .unwrap();
        let mut input = Chunk::new_chunk_with_capacity(&[long()], 1);
        input.append_int64(0, 1);
        assert_eq!(
            crate::scalar_function::try_eval_numeric_batch(&expression, &ctx, &input).unwrap(),
            None
        );
        assert_eq!(
            ctx.reads.get(),
            0,
            "declining a shape must not evaluate its earlier operand"
        );
        let expression = crate::new_function::new_function_base(
            &crate::NoColumns,
            "plus",
            long(),
            vec![parameter(long()), input_column(0)],
        )
        .unwrap();
        input.reset();
        assert_eq!(
            crate::scalar_function::try_eval_numeric_batch(&expression, &ctx, &input).unwrap(),
            Some(vec![])
        );
        assert_eq!(
            ctx.reads.get(),
            0,
            "empty batches must not evaluate parameters"
        );
    }

    #[test]
    fn numeric_batch_casts_unsigned_arguments_before_arithmetic() {
        use tidb_datatype::{Decimal, FieldTypeFlags};
        let mut unsigned = FieldType::new(FieldTypeCode::LongLong);
        unsigned.add_flags(FieldTypeFlags::UNSIGNED);
        let mut column = Column::new(1, unsigned.clone());
        column.index = 0;
        let mut input = Chunk::new_chunk_with_capacity(&[unsigned], 2);
        input.append_int64(0, -1); // UINT64_MAX, not signed -1.
        input.append_null(0);
        input.set_sel(Some(vec![1, 0]));
        for code in [FieldTypeCode::Double, FieldTypeCode::NewDecimal] {
            for name in ["plus", "minus", "mul"] {
                let field = FieldType::new(code);
                let one = if code == FieldTypeCode::Double {
                    Datum::Real(1.0)
                } else {
                    Datum::Decimal(Decimal::from_int(1))
                };
                let expression = crate::new_function::new_function_base(
                    &crate::NoColumns,
                    name,
                    field.clone(),
                    vec![
                        Expression::Column(column.clone()),
                        Expression::Constant(Constant::new(one, field)),
                    ],
                )
                .unwrap();
                let expected = if code == FieldTypeCode::Double {
                    Datum::Real(u64::MAX as f64)
                } else {
                    let value = match name {
                        "plus" => "18446744073709551616",
                        "minus" => "18446744073709551614",
                        _ => "18446744073709551615",
                    };
                    Datum::Decimal(Decimal::from_literal(value))
                };
                let batch = crate::scalar_function::try_eval_numeric_batch(
                    &expression,
                    &crate::NoColumns,
                    &input,
                )
                .unwrap()
                .unwrap();
                assert_eq!(
                    batch,
                    vec![Datum::Null, expected.clone()],
                    "{code:?}/{name}"
                );
                assert_eq!(
                    expression
                        .eval(&crate::NoColumns, input.get_row(1))
                        .unwrap(),
                    expected
                );
            }
        }
    }

    #[test]
    fn numeric_batch_does_not_suppress_nested_errors_on_null_rows() {
        struct Context(bool);
        impl Columns for Context {
            fn get(&self, _: &[String]) -> Option<Datum> {
                None
            }
            fn enable_vectorized_expression(&self) -> bool {
                self.0
            }
        }
        let nested = crate::new_function::new_function_base(
            &crate::NoColumns,
            "mul",
            long(),
            vec![input_column(1), int_const(2)],
        )
        .unwrap();
        let expression = crate::new_function::new_function_base(
            &crate::NoColumns,
            "plus",
            long(),
            vec![input_column(0), nested],
        )
        .unwrap();
        for vectorized in [false, true] {
            let mut input = Chunk::new_chunk_with_capacity(&[long(), long()], 1);
            input.append_null(0);
            input.append_int64(1, i64::MAX);
            let mut output = Chunk::new_chunk_with_capacity(&[long()], 1);
            let result = EvaluatorSuite::new(vec![expression.clone()], false).run(
                &Context(vectorized),
                &mut input,
                &mut output,
            );
            if vectorized {
                assert!(result.is_err());
            } else {
                assert!(result.is_ok());
                assert!(output.get_row(0).is_null(0));
            }
        }
    }

    /// Go `SessionVars.SetUserVarVal` over a test's variable map.
    #[derive(Clone, Default)]
    struct VarMap(std::sync::Arc<std::sync::Mutex<std::collections::BTreeMap<String, Datum>>>);

    impl tidb_expropt::SessionVars for VarMap {
        fn set_user_var_val(&self, name: &str, value: Datum) {
            self.0.lock().unwrap().insert(name.to_owned(), value);
        }
    }

    impl tidb_expropt::SessionVarsProvider for VarMap {
        fn get_session_vars(&self) -> std::sync::Arc<dyn tidb_expropt::SessionVars> {
            std::sync::Arc::new(self.clone())
        }
    }

    impl VarMap {
        fn get(&self, name: &str) -> Option<Datum> {
            self.0.lock().unwrap().get(name).cloned()
        }

        /// Go `sessionexpr`'s session-vars provider over the map.
        fn provider(
            &self,
            key: tidb_exprctx::OptionalEvalPropKey,
        ) -> Option<std::sync::Arc<dyn tidb_exprctx::DynOptionalEvalPropProvider>> {
            (key == tidb_exprctx::OptionalEvalPropKey::SessionVars).then(|| {
                std::sync::Arc::new(tidb_expropt::new_session_vars_provider(
                    std::sync::Arc::new(self.clone()),
                )) as std::sync::Arc<dyn tidb_exprctx::DynOptionalEvalPropProvider>
            })
        }
    }

    #[derive(Default)]
    struct UserVariables(VarMap);

    impl Columns for UserVariables {
        fn get(&self, _: &[String]) -> Option<Datum> {
            None
        }

        fn get_uservar(&self, name: &str) -> Option<Datum> {
            self.0.get(&name.to_ascii_lowercase())
        }

        fn get_optional_prop_provider(
            &self,
            key: tidb_exprctx::OptionalEvalPropKey,
        ) -> Option<std::sync::Arc<dyn tidb_exprctx::DynOptionalEvalPropProvider>> {
            self.0.provider(key)
        }
    }

    #[test]
    fn user_variable_side_effects_follow_select_list_order_for_each_row() {
        let mut column = Column::new(1, string());
        column.index = 0;
        let setvar = crate::new_function::new_function_base(
            &crate::NoColumns,
            "setvar",
            string(),
            vec![string_const("v"), Expression::Column(column)],
        )
        .unwrap();
        let getvar = crate::new_function::new_function_base(
            &crate::NoColumns,
            "getvar",
            string(),
            vec![string_const("v")],
        )
        .unwrap();
        let suite = EvaluatorSuite::new(vec![setvar, getvar], false);
        assert!(!suite.vectorizable());

        let mut input = Chunk::new_chunk_with_capacity(std::slice::from_ref(&string()), 3);
        input.append_string(0, "a");
        input.append_string(0, "b");
        input.append_string(0, "c");
        let mut output = Chunk::new_chunk_with_capacity(&[string(), string()], 3);

        suite
            .run(&UserVariables::default(), &mut input, &mut output)
            .unwrap();

        assert_eq!(output.num_rows(), 3);
        for (row_index, expected) in [b"a", b"b", b"c"].into_iter().enumerate() {
            let row = output.get_row(row_index);
            assert_eq!(row.get_bytes(0), expected);
            assert_eq!(row.get_bytes(1), expected);
        }
    }

    #[test]
    fn vectorizable_matches_user_variable_and_sequence_ordering_rules() {
        let nested_getvar = scalar(
            "plus",
            vec![scalar("getvar", vec![string_const("v")]), int_const(1)],
        );
        assert!(has_get_set_var_func(&nested_getvar));
        assert!(!vectorizable(&[nested_getvar]));
        assert!(!vectorizable(&[scalar("getvar", vec![string_const("v")])]));

        assert!(vectorizable(&[scalar("nextval", vec![string_const("s")])]));
        assert!(vectorizable(&[
            scalar("lastval", vec![string_const("s")]),
            scalar("setval", vec![string_const("s"), int_const(1)]),
        ]));
        assert!(!vectorizable(&[
            scalar("nextval", vec![string_const("s")]),
            scalar("lastval", vec![string_const("s")]),
        ]));
        assert!(!vectorizable(&[
            scalar("nextval", vec![string_const("s")]),
            scalar("setval", vec![string_const("s"), int_const(1)]),
        ]));
        assert!(!vectorizable(&[
            scalar("nextval", vec![string_const("s")]),
            scalar("nextval", vec![string_const("s")]),
        ]));

        let nested_nextval = scalar(
            "plus",
            vec![scalar("nextval", vec![string_const("s")]), int_const(1)],
        );
        assert!(vectorizable(&[nested_nextval]));
    }

    #[test]
    fn vectorized_filter_preserves_selection_and_null_mask() {
        for incomplete in [false, true] {
            let mut input =
                Chunk::new_chunk_with_capacity(&if incomplete { vec![long()] } else { vec![] }, 5);
            input.set_in_complete_chunk(incomplete);
            input.set_num_virtual_rows(5);
            input.set_sel(Some(vec![4, 2]));
            for vectorized in [false, true] {
                let (selected, nulls) = vectorized_filter_consider_null(
                    &NoColumns,
                    vectorized,
                    &[int_const(1)],
                    &input,
                    Vec::new(),
                    Vec::new(),
                )
                .unwrap();
                assert_eq!(selected, [false, false, true, false, true]);
                assert_eq!(nulls, [false; 5]);
                assert_eq!(input.sel(), Some([4, 2].as_slice()));
            }
        }
        // Go TestVectorizedFilterConsiderNull: evaluate physical rows first,
        // then intersect the output with the original selection. Even an empty
        // selection must not suppress an expression error in a physical row.
        for vectorized in [false, true] {
            let mut input = Chunk::new_chunk_with_capacity(&[long()], 1);
            input.append_int64(0, 1);
            input.set_sel(Some(vec![]));
            let ctx = CountedParameter {
                value: Err(EvalError::ParamIndexExceedParamCounts),
                reads: Cell::new(0),
            };
            assert_eq!(
                vectorized_filter_consider_null(
                    &ctx,
                    vectorized,
                    &[parameter(long())],
                    &input,
                    Vec::new(),
                    Vec::new()
                ),
                Err(EvalError::ParamIndexExceedParamCounts)
            );
            assert_eq!(input.sel(), Some([].as_slice()));
        }
        let mut input = Chunk::new_chunk_with_capacity(std::slice::from_ref(&long()), 5);
        for value in [0, 1, 2, 3] {
            input.append_int64(0, value);
        }
        input.append_null(0);
        // Go evaluates physical rows, then intersects with this selection.
        input.set_sel(Some(vec![3, 2, 1]));
        let filter = scalar("gt", vec![input_column(0), int_const(1)]);
        let (selected, nulls) = vectorized_filter_consider_null(
            &NoColumns,
            true,
            &[filter],
            &input,
            Vec::new(),
            Vec::new(),
        )
        .unwrap();
        assert_eq!(selected, vec![false, false, true, true, false]);
        assert_eq!(nulls, vec![false, false, false, false, false]);

        input.set_sel(Some(vec![3, 4, 1]));
        let filter = scalar("gt", vec![input_column(0), int_const(1)]);
        let (selected, nulls) = vectorized_filter_consider_null(
            &NoColumns,
            true,
            &[filter],
            &input,
            Vec::new(),
            Vec::new(),
        )
        .unwrap();
        assert_eq!(selected, vec![false, false, false, true, false]);
        assert_eq!(nulls, vec![false; 5]);

        // Go VecEvalBool keeps an IN-derived equality's NULL alive until
        // later predicates run. False clears that NULL; true preserves it.
        let mut operand = Column::new(1, long());
        operand.index = 0;
        operand.in_operand = true;
        let eq = scalar("eq", vec![Expression::Column(operand), int_const(1)]);
        for tail in [0, 1] {
            let (selected, nulls) = vectorized_filter_consider_null(
                &NoColumns,
                true,
                &[eq.clone(), int_const(tail)],
                &input,
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
            assert_eq!(selected, vec![false, tail == 1, false, false, false]);
            assert_eq!(nulls, vec![false, false, false, false, tail == 1]);
        }
    }

    #[test]
    fn calculated_columns_finish_before_direct_owners_move() {
        let mut input = Chunk::new_chunk_with_capacity(&[long(), long()], 2);
        input.append_int64(0, 10);
        input.append_int64(1, 20);
        input.append_int64(0, 30);
        input.append_int64(1, 40);
        let original_input_owner = input.column_handle(0);

        let plus_one = crate::new_function::new_function_base(
            &crate::NoColumns,
            "plus",
            long(),
            vec![input_column(1), int_const(1)],
        )
        .unwrap();
        let suite = EvaluatorSuite::new(vec![input_column(0), plus_one, input_column(0)], false);
        let mut output = Chunk::new_chunk_with_capacity(&[long(), long(), long()], 2);

        suite.run(&NoColumns, &mut input, &mut output).unwrap();

        assert_eq!(output.num_rows(), 2);
        assert_eq!(output.get_row(0).get_int64(0), 10);
        assert_eq!(output.get_row(0).get_int64(1), 21);
        assert_eq!(output.get_row(0).get_int64(2), 10);
        assert_eq!(output.get_row(1).get_int64(0), 30);
        assert_eq!(output.get_row(1).get_int64(1), 41);
        assert_eq!(output.get_row(1).get_int64(2), 30);
        assert!(output.columns_share_identity(0, &output, 2));
        assert!(original_input_owner.same_identity(&output.column_handle(0)));
        assert_eq!(input.num_rows(), 0);
    }

    #[test]
    fn expression_error_does_not_move_a_direct_column_owner() {
        let mut input = Chunk::new_chunk_with_capacity(std::slice::from_ref(&long()), 1);
        input.append_int64(0, 7);
        let mut output = Chunk::new_chunk_with_capacity(&[long(), long()], 1);
        let input_before = input.column_handle(0);
        let output_before = output.column_handle(0);
        let unsupported = crate::new_function::new_function_base(
            &crate::NoColumns,
            "plus",
            long(),
            vec![
                Expression::Constant(Constant::new(Datum::Int(i64::MAX), long())),
                Expression::Constant(Constant::new(Datum::Int(1), long())),
            ],
        )
        .unwrap();
        let suite = EvaluatorSuite::new(vec![input_column(0), unsupported], false);

        assert!(matches!(
            suite.run(&NoColumns, &mut input, &mut output),
            Err(EvaluatorError::Eval(_))
        ));

        assert!(input_before.same_identity(&input.column_handle(0)));
        assert!(output_before.same_identity(&output.column_handle(0)));
        assert!(!input_before.same_identity(&output.column_handle(0)));
        assert_eq!(input.get_row(0).get_int64(0), 7);
        assert_eq!(output.num_rows(), 0);
    }

    #[test]
    fn avoiding_column_evaluator_copies_without_transferring() {
        let mut input = Chunk::new_chunk_with_capacity(std::slice::from_ref(&long()), 1);
        input.append_int64(0, 9);
        let mut output = Chunk::new_chunk_with_capacity(std::slice::from_ref(&long()), 1);
        let input_before = input.column_handle(0);
        let suite = EvaluatorSuite::new(vec![input_column(0)], true);

        suite.run(&NoColumns, &mut input, &mut output).unwrap();

        assert_eq!(output.get_row(0).get_int64(0), 9);
        assert!(input_before.same_identity(&input.column_handle(0)));
        assert!(!input_before.same_identity(&output.column_handle(0)));
    }

    #[test]
    fn decimal_revenue_expression_uses_the_general_expression_evaluator() {
        let mut decimal = FieldType::new(FieldTypeCode::NewDecimal);
        decimal.set_flen(15);
        decimal.set_decimal(2);
        let one = Expression::Constant(Constant::new(Datum::Int(1), long()));
        let discount = decimal_column(1, &decimal);
        let discounted_fraction = crate::new_function::new_function_base(
            &crate::NoColumns,
            "minus",
            decimal.clone(),
            vec![one, discount],
        )
        .unwrap();
        let revenue = crate::new_function::new_function_base(
            &crate::NoColumns,
            "mul",
            decimal.clone(),
            vec![decimal_column(0, &decimal), discounted_fraction],
        )
        .unwrap();
        let suite = EvaluatorSuite::new(vec![revenue], false);

        let mut input = Chunk::new_chunk_with_capacity(&[decimal.clone(), decimal.clone()], 3);
        for (price, discount) in [("100.00", "0.10"), ("12.50", "0.20")] {
            input.append_datum(0, &Datum::Decimal(Decimal::from_literal(price)));
            input.append_datum(1, &Datum::Decimal(Decimal::from_literal(discount)));
        }
        input.append_null(0);
        input.append_datum(1, &Datum::Decimal(Decimal::from_literal("0.15")));
        let mut output = Chunk::new_chunk_with_capacity(std::slice::from_ref(&decimal), 3);

        suite.run(&NoColumns, &mut input, &mut output).unwrap();

        assert_eq!(
            output.get_row(0).get_datum(0, &decimal),
            Datum::Decimal(Decimal::from_literal("90.00"))
        );
        assert_eq!(
            output.get_row(1).get_datum(0, &decimal),
            Datum::Decimal(Decimal::from_literal("10.00"))
        );
        assert!(output.get_row(2).is_null(0));
    }

    fn unsigned_long() -> FieldType {
        let mut field_type = long();
        field_type.add_flags(tidb_datatype::FieldTypeFlags::UNSIGNED);
        field_type
    }

    fn typed_input_column(index: i64, field_type: FieldType) -> Expression {
        let mut column = Column::new(index + 1, field_type);
        column.index = index;
        Expression::Column(column)
    }

    /// Go `builtinGTIntSig.vecEvalInt`: the integer comparison runs over the
    /// column cells, NULL when either side is NULL, and reads each side's
    /// signedness from its argument type (`VecCompareUI`: an unsigned value
    /// above `MaxInt64` is greater than any signed one).
    #[test]
    fn vector_filter_compares_integer_columns_column_wise() {
        let mut input = Chunk::new_chunk_with_capacity(&[long(), unsigned_long()], 4);
        for value in [1, 5, 7] {
            input.append_int64(0, value);
            input.append_uint64(1, u64::MAX);
        }
        input.append_null(0);
        input.append_null(1);
        let ctx = NoColumns;

        let filters = vec![scalar("gt", vec![input_column(0), int_const(4)])];
        let (selected, nulls) =
            vectorized_filter_consider_null(&ctx, true, &filters, &input, Vec::new(), Vec::new())
                .unwrap();
        assert_eq!(selected, vec![false, true, true, false]);
        assert_eq!(nulls, vec![false; 4]);

        // The same bits read through a signed type are -1, through an
        // unsigned type 18446744073709551615.
        let unsigned = vec![scalar(
            "gt",
            vec![typed_input_column(1, unsigned_long()), int_const(-1)],
        )];
        let (selected, _) =
            vectorized_filter_consider_null(&ctx, true, &unsigned, &input, Vec::new(), Vec::new())
                .unwrap();
        assert_eq!(selected, vec![true, true, true, false]);
        let signed = vec![scalar(
            "gt",
            vec![typed_input_column(1, long()), int_const(-1)],
        )];
        let (selected, _) =
            vectorized_filter_consider_null(&ctx, true, &signed, &input, Vec::new(), Vec::new())
                .unwrap();
        assert_eq!(selected, vec![false, false, false, false]);

        // A second filter sees only the rows the first kept, and an input
        // selection is honored.
        let both = vec![
            scalar("gt", vec![input_column(0), int_const(4)]),
            scalar("lt", vec![input_column(0), int_const(7)]),
        ];
        input.set_sel(Some(vec![0, 2, 3]));
        let (selected, _) =
            vectorized_filter_consider_null(&ctx, true, &both, &input, Vec::new(), Vec::new())
                .unwrap();
        assert_eq!(selected, vec![false, false, false, false]);
        input.set_sel(Some(vec![1, 3]));
        let (selected, _) =
            vectorized_filter_consider_null(&ctx, true, &both, &input, Vec::new(), Vec::new())
                .unwrap();
        assert_eq!(selected, vec![false, true, false, false]);
    }

    /// Go `builtinArithmetic*DecimalSig.vecEvalDecimal`: the projection's
    /// column-wise decimal arithmetic appends exactly the cells the row
    /// evaluator appends, for nested `+`/`-`/`*` over decimal and integer
    /// columns and constants, NULLs included.
    #[test]
    fn projection_decimal_arithmetic_matches_the_row_evaluator_cell_for_cell() {
        let mut price_type = FieldType::new(FieldTypeCode::NewDecimal);
        price_type.set_flen(15);
        price_type.set_decimal(2);
        let mut result_type = FieldType::new(FieldTypeCode::NewDecimal);
        result_type.set_flen(21);
        result_type.set_decimal(4);
        let mut input =
            Chunk::new_chunk_with_capacity(&[price_type.clone(), price_type.clone(), long()], 8);
        let rows: [(Option<&str>, Option<&str>, Option<i64>); 8] = [
            (Some("36901.00"), Some("0.04"), Some(17)),
            (Some("-9999999.99"), Some("1.00"), Some(-3)),
            (Some("0.01"), Some("0.99"), Some(0)),
            (Some("999999999.99"), Some("-0.10"), Some(1_000_000_000)),
            (None, Some("0.05"), Some(1)),
            (Some("12.34"), None, Some(2)),
            (Some("0.00"), Some("0.00"), None),
            (Some("123456789012.34"), Some("0.30"), Some(7)),
        ];
        for (price, discount, quantity) in rows {
            match price {
                Some(text) => input
                    .append_my_decimal(0, &Decimal::from_literal(text).to_my_decimal().unwrap()),
                None => input.append_null(0),
            }
            match discount {
                Some(text) => input
                    .append_my_decimal(1, &Decimal::from_literal(text).to_my_decimal().unwrap()),
                None => input.append_null(1),
            }
            match quantity {
                Some(value) => input.append_int64(2, value),
                None => input.append_null(2),
            }
        }
        let typed = |name: &str, args: Vec<Expression>, ty: &FieldType| {
            crate::new_function::new_function(&crate::NoColumns, name, ty.clone(), args).unwrap()
        };
        let revenue = typed(
            "mul",
            vec![
                decimal_column(0, &price_type),
                typed(
                    "minus",
                    vec![int_const(1), decimal_column(1, &price_type)],
                    &price_type,
                ),
            ],
            &result_type,
        );
        let expressions = vec![
            revenue.clone(),
            typed(
                "minus",
                vec![
                    revenue,
                    typed(
                        "mul",
                        vec![decimal_column(1, &price_type), input_column(2)],
                        &price_type,
                    ),
                ],
                &result_type,
            ),
            typed(
                "plus",
                vec![decimal_column(0, &price_type), int_const(-5)],
                &price_type,
            ),
            typed(
                "mul",
                vec![input_column(2), decimal_column(0, &price_type)],
                &result_type,
            ),
        ];
        let ctx = NoColumns;
        for expression in &expressions {
            let Expression::ScalarFunction(function) = expression else {
                unreachable!()
            };
            let mut expected = Chunk::new_chunk_with_capacity(
                std::slice::from_ref(function.get_static_type().unwrap()),
                8,
            );
            for row in 0..input.num_rows() {
                expected.append_datum(0, &expression.eval(&ctx, input.get_row(row)).unwrap());
            }
            let mut output = Chunk::new_chunk_with_capacity(
                std::slice::from_ref(function.get_static_type().unwrap()),
                8,
            );
            assert!(function
                .vec_eval_decimal_arithmetic(&input, &mut output, 0)
                .unwrap());
            assert_eq!(output, expected);
            // A selection on the input is honored.
            input.set_sel(Some(vec![1, 3, 6]));
            let mut expected = Chunk::new_chunk_with_capacity(
                std::slice::from_ref(function.get_static_type().unwrap()),
                3,
            );
            for row in 0..input.num_rows() {
                expected.append_datum(0, &expression.eval(&ctx, input.get_row(row)).unwrap());
            }
            let mut output = Chunk::new_chunk_with_capacity(
                std::slice::from_ref(function.get_static_type().unwrap()),
                3,
            );
            assert!(function
                .vec_eval_decimal_arithmetic(&input, &mut output, 0)
                .unwrap());
            assert_eq!(output, expected);
            input.set_sel(None);
        }
        // Go `builtinCastIntAsDecimalSig.vecEvalDecimal`: an integer column
        // cast to a DECIMAL wide enough for every integer is the padded
        // integer, at scale 0 and at a positive scale.
        let mut wide = FieldType::new(FieldTypeCode::NewDecimal);
        wide.set_flen(20);
        wide.set_decimal(0);
        let mut wide_scaled = FieldType::new(FieldTypeCode::NewDecimal);
        wide_scaled.set_flen(22);
        wide_scaled.set_decimal(2);
        for target in [&wide, &wide_scaled] {
            let product = typed(
                "mul",
                vec![
                    decimal_column(0, &price_type),
                    Expression::ScalarFunction(crate::builtin_cast::cast_function_for_test(
                        input_column(2),
                        target.clone(),
                    )),
                ],
                &result_type,
            );
            let Expression::ScalarFunction(function) = &product else {
                unreachable!()
            };
            let mut expected = Chunk::new_chunk_with_capacity(
                std::slice::from_ref(function.get_static_type().unwrap()),
                8,
            );
            for row in 0..input.num_rows() {
                expected.append_datum(0, &product.eval(&ctx, input.get_row(row)).unwrap());
            }
            let mut output = Chunk::new_chunk_with_capacity(
                std::slice::from_ref(function.get_static_type().unwrap()),
                8,
            );
            assert!(function
                .vec_eval_decimal_arithmetic(&input, &mut output, 0)
                .unwrap());
            assert_eq!(output, expected);
        }
        // A target that can clamp (`ProduceDecWithSpecifiedTp`) keeps the
        // row path.
        let mut narrow = FieldType::new(FieldTypeCode::NewDecimal);
        narrow.set_flen(9);
        narrow.set_decimal(0);
        let Expression::ScalarFunction(clamping) = typed(
            "mul",
            vec![
                decimal_column(0, &price_type),
                Expression::ScalarFunction(crate::builtin_cast::cast_function_for_test(
                    input_column(2),
                    narrow.clone(),
                )),
            ],
            &result_type,
        ) else {
            unreachable!()
        };
        let mut output = Chunk::new_chunk_with_capacity(&[result_type.clone()], 8);
        assert!(!clamping
            .vec_eval_decimal_arithmetic(&input, &mut output, 0)
            .unwrap());
        assert_eq!(output.num_rows(), 0);
        // Two integers stay integer arithmetic: not covered.
        let Expression::ScalarFunction(ints) =
            typed("plus", vec![input_column(2), int_const(1)], &result_type)
        else {
            unreachable!()
        };
        let mut output = Chunk::new_chunk_with_capacity(&[result_type.clone()], 8);
        assert!(!ints
            .vec_eval_decimal_arithmetic(&input, &mut output, 0)
            .unwrap());
        assert_eq!(output.num_rows(), 0);
    }

    /// Go `builtinGTDecimalSig.vecEvalInt`: a decimal column against an
    /// integer or decimal constant, and an integer column against a decimal
    /// constant, compare exactly in the decimal domain.
    #[test]
    fn vector_filter_compares_decimals_column_wise() {
        let mut decimal_type = FieldType::new(FieldTypeCode::NewDecimal);
        decimal_type.set_flen(15);
        decimal_type.set_decimal(2);
        let mut input = Chunk::new_chunk_with_capacity(&[decimal_type.clone(), long()], 4);
        for (value, int_value) in [("313.99", 313), ("314.00", 314), ("314.01", 315)] {
            input.append_my_decimal(0, &Decimal::from_literal(value).to_my_decimal().unwrap());
            input.append_int64(1, int_value);
        }
        input.append_null(0);
        input.append_null(1);
        let ctx = NoColumns;
        let decimal_const = |text: &str| {
            Expression::Constant(Constant::new(
                Datum::Decimal(Decimal::from_literal(text)),
                decimal_type.clone(),
            ))
        };

        let cases: [(&str, Expression, Expression, [bool; 4]); 5] = [
            (
                "gt",
                decimal_column(0, &decimal_type),
                int_const(314),
                [false, false, true, false],
            ),
            (
                "ge",
                decimal_column(0, &decimal_type),
                int_const(314),
                [false, true, true, false],
            ),
            (
                "lt",
                decimal_column(0, &decimal_type),
                decimal_const("314.005"),
                [true, true, false, false],
            ),
            (
                "eq",
                input_column(1),
                decimal_const("314.00"),
                [false, true, false, false],
            ),
            (
                "ne",
                decimal_const("314.00"),
                decimal_column(0, &decimal_type),
                [true, false, true, false],
            ),
        ];
        for (name, lhs, rhs, expected) in cases {
            let filters = vec![scalar(name, vec![lhs, rhs])];
            let (selected, nulls) = vectorized_filter_consider_null(
                &ctx,
                true,
                &filters,
                &input,
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
            assert_eq!(selected, expected, "{name}");
            assert_eq!(nulls, vec![false; 4], "{name}");
        }
    }

    /// Go `builtinUnaryNotIntSig.vecEvalInt` and `builtin*IsNullSig.vecEvalInt`:
    /// `NOT` over a covered node and `IS NULL` over a column run column-wise
    /// and select exactly the rows the row evaluator selects, NULL rows
    /// included; a `NOT` over an uncovered node keeps the row evaluator.
    #[test]
    fn vector_filter_evaluates_not_and_isnull_column_wise() {
        let mut decimal_type = FieldType::new(FieldTypeCode::NewDecimal);
        decimal_type.set_flen(15);
        decimal_type.set_decimal(2);
        let mut input = Chunk::new_chunk_with_capacity(&[decimal_type.clone(), long()], 5);
        for (value, int_value) in [
            (Some("0.00"), Some(0)),
            (None, Some(5)),
            (Some("2.50"), None),
            (None, None),
            (Some("7.00"), Some(7)),
        ] {
            match value {
                Some(text) => input
                    .append_my_decimal(0, &Decimal::from_literal(text).to_my_decimal().unwrap()),
                None => input.append_null(0),
            }
            match int_value {
                Some(int_value) => input.append_int64(1, int_value),
                None => input.append_null(1),
            }
        }
        let ctx = NoColumns;
        let cases: [(&str, Expression, [bool; 5], [bool; 5]); 4] = [
            (
                "isnull",
                scalar("isnull", vec![decimal_column(0, &decimal_type)]),
                [false, true, false, true, false],
                [false; 5],
            ),
            (
                "not isnull",
                scalar(
                    "not",
                    vec![scalar("isnull", vec![decimal_column(0, &decimal_type)])],
                ),
                [true, false, true, false, true],
                [false; 5],
            ),
            (
                "not gt",
                scalar(
                    "not",
                    vec![scalar("gt", vec![input_column(1), int_const(4)])],
                ),
                [true, false, false, false, false],
                [false, false, true, true, false],
            ),
            (
                "not column",
                scalar("not", vec![input_column(1)]),
                [true, false, false, false, false],
                [false, false, true, true, false],
            ),
        ];
        for (name, filter, expected_selected, expected_nulls) in cases {
            let filters = vec![filter];
            let (selected, nulls) = vectorized_filter_consider_null(
                &ctx,
                true,
                &filters,
                &input,
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
            assert_eq!(selected, expected_selected, "{name}");
            assert_eq!(nulls, [false; 5], "{name}");
            let (row_selected, row_nulls) = vectorized_filter_consider_null(
                &ctx,
                false,
                &filters,
                &input,
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
            assert_eq!(selected, row_selected, "{name} against the row evaluator");
            // Go rowBasedFilter records EvalInt NULL directly; VecEvalBool
            // exposes NULL only for equality rewritten from IN.
            assert_eq!(row_nulls, expected_nulls, "{name} row evaluator");
        }
    }

    #[test]
    fn vectorized_filter_in_place_avoids_input_clone_and_restores_sel() {
        let int_ft = FieldType::new(FieldTypeCode::LongLong);
        let str_ft = FieldType::new(FieldTypeCode::Varchar);
        let mut input = Chunk::new(&[int_ft.clone(), str_ft.clone()], 4, 4);
        let payload = "x".repeat(4096);
        for v in [10_i64, 20, 30, 40] {
            input.append_int64(0, v);
            input.append_string(1, &payload);
        }
        input.set_sel(Some(vec![2, 0, 2]));

        let input_ptr = &input as *const Chunk as usize;
        let payload_ptr = input.column(1).get_bytes(0).as_ref().as_ptr() as usize;

        let mut col0 = Column::new(1, int_ft.clone());
        col0.index = 0;
        let gt_filter = crate::new_function_base(
            &NoColumns,
            "gt",
            int_ft.clone(),
            vec![
                Expression::Column(col0.clone()),
                Expression::Constant(Constant::new(Datum::Int(5), int_ft.clone())),
            ],
        )
        .unwrap();
        let lt_filter = crate::new_function_base(
            &NoColumns,
            "lt",
            int_ft.clone(),
            vec![
                Expression::Column(col0),
                Expression::Constant(Constant::new(Datum::Int(35), int_ft)),
            ],
        )
        .unwrap();
        let filters = vec![gt_filter, lt_filter];

        let mut observed_chunk_ptrs = Vec::new();
        let mut observed_payload_ptrs = Vec::new();
        let (selected, nulls) = super::filter_physical_rows_in_place_with_eval(
            &NoColumns,
            true,
            &filters,
            &mut input,
            Vec::new(),
            Vec::new(),
            false,
            |filter, field, ctx, chunk, result| {
                observed_chunk_ptrs.push(chunk as *const Chunk as usize);
                observed_payload_ptrs.push(chunk.column(1).get_bytes(0).as_ref().as_ptr() as usize);
                crate::scalar_function::vec_eval::eval_into(
                    filter,
                    field.eval_type(),
                    ctx,
                    chunk,
                    result,
                )
            },
        )
        .unwrap();
        assert_eq!(observed_chunk_ptrs.len(), 2);
        assert!(
            observed_chunk_ptrs.iter().all(|&p| p == input_ptr),
            "typed filter must evaluate directly over caller's Chunk without cloning"
        );
        assert!(
            observed_payload_ptrs.iter().all(|&p| p == payload_ptr),
            "unreferenced 4 KiB payload column must not be cloned during filtering"
        );
        assert_eq!(input.sel(), Some([2, 0, 2].as_slice()));
        assert_eq!(selected, vec![true, true, true, false]);
        assert_eq!(nulls, vec![false, false, false, false]);

        // Error path must also restore caller's original selection.
        let err = super::filter_physical_rows_in_place_with_eval(
            &NoColumns,
            true,
            &filters,
            &mut input,
            Vec::new(),
            Vec::new(),
            false,
            |_, _, _, _, _| Err(EvalError::Unsupported("injected eval error")),
        )
        .unwrap_err();
        assert!(format!("{err:?}").contains("injected eval error"));
        assert_eq!(
            input.sel(),
            Some([2, 0, 2].as_slice()),
            "caller sel must be restored on error"
        );

        // Full in-place wrapper must still intersect caller's selection and handle empty/vec=false.
        for vec_enabled in [true, false] {
            let (sel_mask, _) = super::vectorized_filter_consider_null_in_place(
                &NoColumns,
                vec_enabled,
                &filters,
                &mut input,
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
            assert_eq!(sel_mask, vec![true, false, true, false]);
            assert_eq!(input.sel(), Some([2, 0, 2].as_slice()));
        }
    }

    #[test]
    #[ignore]
    fn bench_vectorized_filter_matrix() {
        let int_ft = FieldType::new(FieldTypeCode::LongLong);
        let str_ft = FieldType::new(FieldTypeCode::Varchar);
        let make_gt = |threshold: i64| {
            let mut col0 = Column::new(1, int_ft.clone());
            col0.index = 0;
            crate::new_function_base(
                &NoColumns,
                "gt",
                int_ft.clone(),
                vec![
                    Expression::Column(col0),
                    Expression::Constant(Constant::new(Datum::Int(threshold), int_ft.clone())),
                ],
            )
            .unwrap()
        };
        let payload_4k = "p".repeat(4096);
        for &with_payload in &[false, true] {
            for &rows in &[32usize, 1024] {
                for &(sel_name, threshold_base) in &[("dense", 10_i64), ("sparse", 970_i64)] {
                    for &pred_count in &[1usize, 4] {
                        let fts = if with_payload {
                            vec![int_ft.clone(), str_ft.clone()]
                        } else {
                            vec![int_ft.clone()]
                        };
                        let mut input = Chunk::new(&fts, rows, rows);
                        for i in 0..rows {
                            let val = ((i * 1000) / rows.max(1)) as i64;
                            input.append_int64(0, val);
                            if with_payload {
                                input.append_string(1, &payload_4k);
                            }
                        }
                        let filters: Vec<Expression> = (0..pred_count)
                            .map(|p| make_gt(threshold_base + (p as i64)))
                            .collect();
                        let iters = if with_payload && rows == 1024 {
                            40
                        } else {
                            400
                        };
                        let mut selected = Vec::with_capacity(rows);
                        let mut nulls = Vec::with_capacity(rows);
                        let mut kept_total = 0usize;
                        let t0 = std::time::Instant::now();
                        for _ in 0..iters {
                            let (s, n) = super::vectorized_filter_consider_null_in_place(
                                &NoColumns, true, &filters, &mut input, selected, nulls,
                            )
                            .unwrap();
                            kept_total += s.iter().filter(|&&b| b).count();
                            selected = s;
                            nulls = n;
                        }
                        let elapsed_ns = t0.elapsed().as_nanos() as f64;
                        let us_per_chunk = elapsed_ns / (iters as f64) / 1000.0;
                        let ns_per_row = elapsed_ns / ((iters * rows) as f64);
                        println!(
                            "M4B_BENCH payload={} rows={} sel={} preds={} us_chunk={:.2} ns_row={:.2} kept={}",
                            with_payload,
                            rows,
                            sel_name,
                            pred_count,
                            us_per_chunk,
                            ns_per_row,
                            kept_total / iters
                        );
                    }
                }
            }
        }
    }
}
