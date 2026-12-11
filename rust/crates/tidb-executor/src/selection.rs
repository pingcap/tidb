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

//! `pkg/executor` `SelectionExec`: keeps the child rows for which every filter
//! evaluates to true -- the `WHERE`/`HAVING` operator.
//!
//! A row passes when every filter is truthy; a filter that is false OR NULL
//! rejects the row (MySQL's three-valued logic, via [`truthy_of`]).
//!
//! The executor retains its position in the current child chunk across calls,
//! stops when the output chunk is full, and returns one row at a time when a
//! filter has order-sensitive side effects. Its cached child chunk is charged
//! to the statement memory budget for its whole open lifetime. Pure filters
//! are evaluated once into a reusable selection mask (with direct null and
//! string-IN kernels); expression kinds without a Rust vector kernel retain
//! the scalar evaluator as a correctness-preserving fallback.

use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_datatype::{Datum, FieldType};
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::evaluator::{vectorizable, vectorized_filter_consider_null_in_place};
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_expr::truthy_of;
use tidb_exprctx::Columns;
use tidb_memory::Tracker;

use crate::StatementMemory;

/// Go `SelectionExec`: filters its child's rows by a conjunction of predicates.
pub struct SelectionExec<C: Columns> {
    meta: ExecutorMeta,
    filters: Vec<Expression>,
    fast_filters: Vec<Option<FastSelectionFilter>>,
    batched: bool,
    child: Box<dyn Executor>,
    ctx: C,
    child_chunk: Option<Chunk>,
    tracker: Arc<Tracker>,
    memory: StatementMemory,
    input_row: usize,
    selected: Vec<bool>,
    nulls: Vec<bool>,
}

/// Context-independent row predicates: null tests, string-column `IN` with
/// strict non-NULL literals, and complete conjunctions of those predicates.
/// Casts, diagnostics and execution-dependent values use the expression evaluator.
#[derive(Clone, Debug)]
enum FastSelectionFilter {
    NullTest {
        column_offset: usize,
        negated: bool,
    },
    StringIn {
        column_offset: usize,
        collator: tidb_datatype::Collator,
        keys: Vec<Vec<u8>>,
    },
    And(Vec<Self>),
}

impl<C: Columns> SelectionExec<C> {
    /// Builds a selection of `child`'s rows satisfying every filter in
    /// `filters`, evaluated with `ctx`.
    #[must_use]
    pub fn new(
        meta: ExecutorMeta,
        filters: Vec<Expression>,
        child: Box<dyn Executor>,
        ctx: C,
        memory: StatementMemory,
    ) -> Self {
        let tracker = memory.operator_tracker(meta.id());
        let batched = vectorizable(&filters);
        let fast_filters = filters
            .iter()
            .map(FastSelectionFilter::from_expression)
            .collect();
        SelectionExec {
            meta,
            filters,
            fast_filters,
            batched,
            child,
            ctx,
            child_chunk: None,
            tracker,
            memory,
            input_row: 0,
            selected: Vec::new(),
            nulls: Vec::new(),
        }
    }

    /// Whether a row satisfies every filter (all truthy). A false or NULL filter
    /// rejects the row.
    fn row_passes(&self, row: tidb_chunk::row::Row<'_>) -> Result<bool, ExecError> {
        for (filter, fast_filter) in self.filters.iter().zip(&self.fast_filters) {
            if let Some(fast_filter) = fast_filter {
                if !fast_filter.matches(row) {
                    return Ok(false);
                }
                continue;
            }
            let value = filter.eval(&self.ctx, row)?;
            if truthy_of(&value)? != Some(true) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Evaluates all pure filters into the physical-row mask used by the
    /// batched path. This mirrors Go's `VectorizedFilter` contract: filters
    /// are applied filter-major, already rejected rows are skipped, and a
    /// false or NULL result clears the row. The expression evaluator currently
    /// has no typed `VecEval*` interface, so non-specialized expressions use
    /// the same row evaluator while still avoiding interleaving evaluation
    /// with output production.
    fn evaluate_selection_mask(&mut self) -> Result<(), ExecError> {
        let child_chunk = self
            .child_chunk
            .as_mut()
            .expect("selection child chunk exists while open");
        // Go `selectionExecutorContext.enableVectorizedExpression`.
        let vec_enabled = self.ctx.enable_vectorized_expression();
        let (selected, nulls) = vectorized_filter_consider_null_in_place(
            &self.ctx,
            vec_enabled,
            &self.filters,
            child_chunk,
            std::mem::take(&mut self.selected),
            std::mem::take(&mut self.nulls),
        )?;
        self.selected = selected;
        self.nulls = nulls;
        Ok(())
    }

    fn release_child_chunk(&mut self) {
        self.child_chunk = None;
        self.selected.clear();
        self.nulls.clear();
        let _ = self.tracker.replace_bytes_used(0);
    }
}

impl FastSelectionFilter {
    fn from_expression(expression: &Expression) -> Option<Self> {
        let Expression::ScalarFunction(function) = expression else {
            return None;
        };
        if function.func_name.lowercase() == "and" && function.args.len() == 2 {
            // A later fast predicate must not skip an earlier assignment,
            // warning or error. Replace only a fully supported conjunction.
            return function
                .args
                .iter()
                .map(Self::from_expression)
                .collect::<Option<Vec<_>>>()
                .map(Self::And);
        }
        let function_name = function.func_name.lowercase();
        if function.args.len() == 1 && (function_name == "isnull" || function_name == "not") {
            let (argument, negated) = if function_name == "isnull" {
                (&function.args[0], false)
            } else {
                let Expression::ScalarFunction(inner) = &function.args[0] else {
                    return None;
                };
                if inner.func_name.lowercase() != "isnull" || inner.args.len() != 1 {
                    return None;
                }
                (&inner.args[0], true)
            };
            let column = argument.as_column()?;
            let column_offset = usize::try_from(column.index).ok()?;
            return Some(Self::NullTest {
                column_offset,
                negated,
            });
        }
        if function.func_name.lowercase() != "in" || function.args.len() < 2 {
            return None;
        }
        let column = function.args.first()?.as_column()?;
        let field_type = column.get_static_type()?;
        if !field_type.is_string() {
            return None;
        }
        let column_offset = usize::try_from(column.index).ok()?;
        // The comparison's own derived collation, not the column's. Go's
        // `deriveCollation` for `ast.In` (`expression/collation.go:290`) runs
        // over ALL the arguments, so an explicit `COLLATE` on any one of them
        // decides it -- and the evaluator this fast path stands in for
        // already keys its hash set that way
        // (`ScalarFunction::prepare_in_string_hash_set`). Re-deriving from the
        // column makes the two disagree on exactly the rows the explicit
        // collation was written to catch.
        let collator = tidb_datatype::get_collator(function.derived_collation().name());
        let mut keys = function
            .args
            .iter()
            .skip(1)
            .map(|argument| match argument {
                Expression::Constant(constant) => match constant.literal_value()? {
                    value @ (Datum::String(_) | Datum::Bytes(_)) => {
                        Some(value.as_raw_bytes()?.to_vec())
                    }
                    _ => None,
                },
                _ => None,
            })
            .collect::<Option<Vec<_>>>()?
            .into_iter()
            .map(|bytes| collator.key(&bytes))
            .collect::<Vec<_>>();
        keys.sort_unstable();
        keys.dedup();
        Some(Self::StringIn {
            column_offset,
            collator,
            keys,
        })
    }

    fn matches(&self, row: tidb_chunk::row::Row<'_>) -> bool {
        match self {
            Self::NullTest {
                column_offset,
                negated,
            } => row.is_null(*column_offset) != *negated,
            Self::StringIn {
                column_offset,
                collator,
                keys,
            } => {
                if row.is_null(*column_offset) {
                    return false;
                }
                let key = collator.key(row.get_string(*column_offset).as_bytes());
                keys.binary_search(&key).is_ok()
            }
            Self::And(filters) => filters.iter().all(|filter| filter.matches(row)),
        }
    }
}

impl<C: Columns + Send> SelectionExec<C> {
    /// Go `SelectionExec.open`: the executor's own state over a child that
    /// is already open (`buildExecutorForIndexJoinInternal`).
    pub(crate) fn open_self(&mut self) -> Result<(), ExecError> {
        self.release_child_chunk();
        let child_chunk = self.child.new_chunk();
        self.tracker
            .replace_bytes_used(child_chunk.memory_usage())?;
        self.child_chunk = Some(child_chunk);
        self.input_row = 0;
        self.selected.clear();
        Ok(())
    }
}

impl<C: Columns + Send> Executor for SelectionExec<C> {
    /// Go `SelectionExec.Detach`: not when a filter requires any optional
    /// evaluation property, then its child.
    fn detach(&mut self) -> bool {
        self.filters
            .iter()
            .all(|filter| tidb_expr::evaluator::get_optional_eval_props_for_expr(filter).is_empty())
            && self.child.detach()
    }

    fn open(&mut self) -> Result<(), ExecError> {
        self.release_child_chunk();
        self.child.open()?;
        let mut injected = Ok(());
        tidb_failpoint::inject(
            "github.com/pingcap/tidb/pkg/executor/mockSelectionExecBaseExecutorOpenReturnedError",
            |value| {
                if value.bool() {
                    injected = Err(ExecError::internal(
                        "mock SelectionExec.baseExecutor.Open returned error",
                    ));
                }
            },
        );
        injected?;
        let child_chunk = self.child.new_chunk();
        self.tracker
            .replace_bytes_used(child_chunk.memory_usage())?;
        self.child_chunk = Some(child_chunk);
        self.input_row = 0;
        self.selected.clear();
        Ok(())
    }

    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.grow_and_reset(self.max_chunk_size());
        // Go keeps no end-of-input state: a call after the child ran dry
        // asks the child again, which answers empty again. The kill check
        // before the call is `exec.Next`'s; the ones below stand for Go's
        // `memTracker.Consume`, which panics on a kill signal.
        if self.batched {
            loop {
                // Go `SelectionExec.Next` (`pkg/executor/select.go:753-784`):
                // iterate logical rows of `child_chunk` and test the physical
                // truth mask at each row's physical index `row.idx()`.
                {
                    let child_chunk = self
                        .child_chunk
                        .as_ref()
                        .expect("selection child chunk exists while open");
                    let rows = child_chunk.num_rows();
                    while self.input_row < rows {
                        if req.is_full() {
                            return Ok(());
                        }
                        let row = child_chunk.get_row(self.input_row);
                        if self.selected.get(row.idx()).copied().unwrap_or(false) {
                            req.append_row(row);
                        }
                        self.input_row += 1;
                    }
                }

                let child_chunk = self
                    .child_chunk
                    .as_mut()
                    .expect("selection child chunk exists while open");
                let before = child_chunk.memory_usage();
                let result = self.child.next(child_chunk);
                self.tracker.consume(child_chunk.memory_usage() - before)?;
                result?;
                self.memory.check()?;
                if child_chunk.num_rows() == 0 {
                    self.selected.clear();
                    self.input_row = 0;
                    return Ok(());
                }
                self.evaluate_selection_mask()?;
                self.input_row = 0;
            }
        }
        loop {
            let child_chunk = self
                .child_chunk
                .as_ref()
                .expect("selection child chunk exists while open");
            let rows = child_chunk.num_rows();
            while self.input_row < rows {
                if req.is_full() {
                    return Ok(());
                }
                let row = child_chunk.get_row(self.input_row);
                let selected = self.row_passes(row)?;
                if selected {
                    req.append_row(row);
                }
                self.input_row += 1;
                if selected && !self.batched {
                    return Ok(());
                }
            }

            let child_chunk = self
                .child_chunk
                .as_mut()
                .expect("selection child chunk exists while open");
            let before = child_chunk.memory_usage();
            let result = self.child.next(child_chunk);
            self.tracker.consume(child_chunk.memory_usage() - before)?;
            result?;
            self.memory.check()?;
            self.input_row = 0;
            if child_chunk.num_rows() == 0 {
                return Ok(());
            }
        }
    }

    fn close(&mut self) -> Result<(), ExecError> {
        self.release_child_chunk();
        self.child.close()
    }

    fn schema(&self) -> &Schema {
        self.meta.schema()
    }

    fn ret_field_types(&self) -> &[FieldType] {
        self.meta.ret_field_types()
    }

    fn init_cap(&self) -> usize {
        self.meta.init_cap()
    }

    fn max_chunk_size(&self) -> usize {
        self.meta.max_chunk_size()
    }

    fn new_chunk(&self) -> Chunk {
        self.meta.new_chunk()
    }

    /// Negotiate through this filter, not through its unfiltered child.
    fn table_access(
        &mut self,
    ) -> Option<&mut dyn tidb_executor_internal_exec::table_access::TableAccess> {
        Some(self)
    }

    /// Go `UnionScanExec.open`: "If the push-downed condition contains
    /// virtual column, we may build a selection upon reader" -- the reader
    /// is the selection's child.
    fn union_scan_reader(&mut self) -> Option<&mut dyn std::any::Any> {
        self.child.union_scan_reader()
    }
}

// A Selection is not a transparent wrapper. Its bound expressions and schema
// still describe the input row, and its cardinality is the filtered row count.
// Schema-changing offers and row cuts therefore retain TableAccess's refusal:
// aggregation/projection would invalidate the bindings, while Limit/TopN could
// discard qualifying rows. Go's LogicalSelection.PruneColumns keeps predicate
// columns and its base PushDownTopN retains the cut above the Selection.
// Predicate/range negotiation remains available to reordered joins without
// allowing them to bypass this operator's obligations.
impl<C: Columns> tidb_executor_internal_exec::table_access::TableAccess for SelectionExec<C> {
    fn accept_scan_filter(
        &mut self,
        filter: &tidb_executor_internal_exec::predicate_pushdown::PushedScanFilter,
        ctx: &crate::StmtContext,
    ) -> bool {
        self.child
            .table_access()
            .is_some_and(|access| access.accept_scan_filter(filter, ctx))
    }
}

impl<C: Columns> Drop for SelectionExec<C> {
    fn drop(&mut self) {
        self.release_child_chunk();
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::HashMap;

    use super::*;
    use tidb_ast::CiString;
    use tidb_datatype::{Datum, FieldType, FieldTypeCode};
    use tidb_expr::column::Column;
    use tidb_expr::constant::Constant;
    use tidb_expr::expression::ScalarFunction;
    use tidb_exprctx::NoColumns;

    use crate::OomAction;
    use crate::StatementMemory;

    fn long() -> FieldType {
        FieldType::new(FieldTypeCode::Long)
    }

    fn string() -> FieldType {
        FieldType::new(FieldTypeCode::VarString)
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

    /// A test-only source that emits one prebuilt chunk, then EOF.
    struct OneChunkSource {
        meta: ExecutorMeta,
        data: Option<Chunk>,
    }

    impl Executor for OneChunkSource {
        fn open(&mut self) -> Result<(), ExecError> {
            Ok(())
        }
        fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
            req.reset();
            if let Some(data) = self.data.take() {
                for r in 0..data.num_rows() {
                    req.append_row(data.get_row(r));
                }
            }
            Ok(())
        }
        fn close(&mut self) -> Result<(), ExecError> {
            Ok(())
        }
        fn schema(&self) -> &Schema {
            self.meta.schema()
        }
        fn ret_field_types(&self) -> &[FieldType] {
            self.meta.ret_field_types()
        }
        fn init_cap(&self) -> usize {
            self.meta.init_cap()
        }
        fn max_chunk_size(&self) -> usize {
            self.meta.max_chunk_size()
        }
        fn new_chunk(&self) -> Chunk {
            self.meta.new_chunk()
        }
    }

    fn one_long_col_schema() -> Schema {
        let mut c = Column::new(1, long());
        c.index = 0;
        Schema::new(vec![c])
    }

    /// Go `SelectionExec.Next` keeps no end-of-input state: every call that
    /// has no buffered rows left asks its child again, also after the child
    /// answered empty -- which is the extra `MaxOneRowExec.Next` Go's TRACE
    /// shows under an Apply's second `SelectionExec.Next` per outer row.
    #[test]
    fn next_after_exhaustion_asks_the_child_again() {
        struct Counting {
            inner: OneChunkSource,
            nexts: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        }
        impl Executor for Counting {
            fn open(&mut self) -> Result<(), ExecError> {
                self.inner.open()
            }
            fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
                self.nexts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.inner.next(req)
            }
            fn close(&mut self) -> Result<(), ExecError> {
                self.inner.close()
            }
            fn schema(&self) -> &Schema {
                self.inner.schema()
            }
            fn ret_field_types(&self) -> &[FieldType] {
                self.inner.ret_field_types()
            }
            fn init_cap(&self) -> usize {
                self.inner.init_cap()
            }
            fn max_chunk_size(&self) -> usize {
                self.inner.max_chunk_size()
            }
            fn new_chunk(&self) -> Chunk {
                self.inner.new_chunk()
            }
        }
        let not_null = tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "not",
            long(),
            vec![tidb_expr::new_function_base(
                &tidb_exprctx::NoColumns,
                "isnull",
                long(),
                vec![Expression::Column(one_long_col_schema().columns[0].clone())],
            )
            .unwrap()],
        )
        .unwrap();
        let mut data = Chunk::new_chunk_with_capacity(&[long()], 1);
        data.append_int64(0, 1);
        let nexts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = || nexts.load(std::sync::atomic::Ordering::SeqCst);
        let source = Counting {
            inner: OneChunkSource {
                meta: ExecutorMeta::new(one_long_col_schema(), 0, 1, 8),
                data: Some(data),
            },
            nexts: std::sync::Arc::clone(&nexts),
        };
        let mut selection = SelectionExec::new(
            ExecutorMeta::new(one_long_col_schema(), 1, 1, 8),
            vec![not_null],
            Box::new(source),
            NoColumns,
            StatementMemory::default(),
        );
        selection.open().unwrap();
        let mut result = selection.new_chunk();
        // The batched filter drains the child: its row, then the empty chunk.
        selection.next(&mut result).unwrap();
        assert_eq!((result.num_rows(), count()), (1, 2));
        selection.next(&mut result).unwrap();
        assert_eq!((result.num_rows(), count()), (0, 3));
        selection.next(&mut result).unwrap();
        assert_eq!((result.num_rows(), count()), (0, 4));
        selection.close().unwrap();
    }

    #[test]
    fn partial_fast_filter_preserves_assignment_order() {
        for fast_first in [false, true] {
            for is_null in [false, true] {
                let column = Expression::Column(one_long_col_schema().columns[0].clone());
                let assignment = tidb_expr::new_function_base(
                    &tidb_exprctx::NoColumns,
                    "setvar",
                    long(),
                    vec![
                        Expression::Constant(Constant::new(Datum::Bytes(b"v".to_vec()), string())),
                        Expression::Constant(Constant::new(Datum::Int(1), long())),
                    ],
                )
                .unwrap();
                let null_test = tidb_expr::new_function_base(
                    &tidb_exprctx::NoColumns,
                    "isnull",
                    long(),
                    vec![column],
                )
                .unwrap();
                let args = if fast_first {
                    vec![null_test, assignment]
                } else {
                    vec![assignment, null_test]
                };
                let filter =
                    tidb_expr::new_function_base(&tidb_exprctx::NoColumns, "and", long(), args)
                        .unwrap();
                let mut data = Chunk::new_chunk_with_capacity(&[long()], 1);
                if is_null {
                    data.append_null(0);
                } else {
                    data.append_int64(0, 1);
                }
                let source = OneChunkSource {
                    meta: ExecutorMeta::new(one_long_col_schema(), 0, 1, 8),
                    data: Some(data),
                };
                let mut selection = SelectionExec::new(
                    ExecutorMeta::new(one_long_col_schema(), 1, 1, 8),
                    vec![filter],
                    Box::new(source),
                    UserVariables::default(),
                    StatementMemory::default(),
                );
                selection.open().unwrap();
                let mut result = selection.new_chunk();
                selection.next(&mut result).unwrap();
                assert_eq!(result.num_rows(), usize::from(is_null));
                assert_eq!(
                    selection.ctx.get_uservar("v"),
                    (!fast_first || is_null).then_some(Datum::Int(1)),
                    "fast_first={fast_first}, is_null={is_null}"
                );
                selection.close().unwrap();
            }
        }
    }

    #[test]
    fn partial_fast_filter_preserves_warning_and_error_order() {
        let integer = |value| Expression::Constant(Constant::new(Datum::Int(value), long()));
        for (name, left, right) in [("intdiv", 1, 0), ("plus", i64::MAX, 1)] {
            for fast_first in [false, true] {
                let diagnostic = tidb_expr::new_function_base(
                    &tidb_exprctx::NoColumns,
                    name,
                    long(),
                    vec![integer(left), integer(right)],
                )
                .unwrap();
                let null_test = tidb_expr::new_function_base(
                    &tidb_exprctx::NoColumns,
                    "isnull",
                    long(),
                    vec![Expression::Column(one_long_col_schema().columns[0].clone())],
                )
                .unwrap();
                let args = if fast_first {
                    vec![null_test, diagnostic]
                } else {
                    vec![diagnostic, null_test]
                };
                let filter =
                    tidb_expr::new_function_base(&tidb_exprctx::NoColumns, "and", long(), args)
                        .unwrap();
                let mut data = Chunk::new_chunk_with_capacity(&[long()], 1);
                data.append_int64(0, 1);
                let source = OneChunkSource {
                    meta: ExecutorMeta::new(one_long_col_schema(), 0, 1, 8),
                    data: Some(data),
                };
                let ctx = crate::StmtContext::for_query();
                let mut selection = SelectionExec::new(
                    ExecutorMeta::new(one_long_col_schema(), 1, 1, 8),
                    vec![filter],
                    Box::new(source),
                    ctx.clone(),
                    ctx.statement_memory(),
                );
                selection.open().unwrap();
                let mut result = selection.new_chunk();
                let outcome = selection.next(&mut result);
                if name == "plus" && !fast_first {
                    let error = crate::DriverError::from(outcome.unwrap_err()).to_mysql_error();
                    assert_eq!(error.code, 1690);
                } else {
                    outcome.unwrap();
                    assert_eq!(result.num_rows(), 0);
                }
                let warnings = ctx.take_warnings();
                assert_eq!(
                    warnings.len(),
                    usize::from(name == "intdiv" && !fast_first),
                    "{name}, fast_first={fast_first}"
                );
                if let Some(warning) = warnings.first() {
                    assert_eq!(warning.code(), 1365);
                }
                selection.close().unwrap();
                assert_eq!(ctx.statement_memory().bytes_consumed(), 0);
            }
        }
    }

    #[test]
    fn selection_keeps_rows_passing_predicate() {
        // Source rows: col0 in {1, 2, 3}.
        let mut data = Chunk::new_chunk_with_capacity(std::slice::from_ref(&long()), 3);
        for v in [1, 2, 3] {
            data.append_int64(0, v);
        }
        let source = OneChunkSource {
            meta: ExecutorMeta::new(one_long_col_schema(), 0, 3, 1024),
            data: Some(data),
        };

        // Filter: col0 > 1 (gt(col0, 1)).
        let mut col = Column::new(1, long());
        col.index = 0;
        let filter = tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "gt",
            long(),
            vec![
                Expression::Column(col),
                Expression::Constant(Constant::new(Datum::Int(1), long())),
            ],
        )
        .unwrap();

        let mut sel = SelectionExec::new(
            ExecutorMeta::new(one_long_col_schema(), 1, 3, 1024),
            vec![filter],
            Box::new(source),
            NoColumns,
            StatementMemory::default(),
        );

        sel.open().unwrap();
        let mut req = sel.new_chunk();
        sel.next(&mut req).unwrap();
        assert_eq!(req.num_rows(), 2);
        assert_eq!(req.get_row(0).get_int64(0), 2);
        assert_eq!(req.get_row(1).get_int64(0), 3);

        // Exhausted.
        sel.next(&mut req).unwrap();
        assert_eq!(req.num_rows(), 0);
        sel.close().unwrap();
    }

    #[test]
    fn null_and_false_filters_reject_rows() {
        let mut data = Chunk::new_chunk_with_capacity(std::slice::from_ref(&long()), 2);
        data.append_int64(0, 5);
        data.append_null(0); // col0 IS NULL -> gt is NULL -> rejected
        let source = OneChunkSource {
            meta: ExecutorMeta::new(one_long_col_schema(), 0, 2, 1024),
            data: Some(data),
        };
        let mut col = Column::new(1, long());
        col.index = 0;
        // col0 > 10  -> false for 5, NULL for the null row: both rejected.
        let filter = tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "gt",
            long(),
            vec![
                Expression::Column(col),
                Expression::Constant(Constant::new(Datum::Int(10), long())),
            ],
        )
        .unwrap();
        let mut sel = SelectionExec::new(
            ExecutorMeta::new(one_long_col_schema(), 1, 2, 1024),
            vec![filter],
            Box::new(source),
            NoColumns,
            StatementMemory::default(),
        );
        sel.open().unwrap();
        let mut req = sel.new_chunk();
        sel.next(&mut req).unwrap();
        assert_eq!(req.num_rows(), 0);
    }

    #[test]
    fn selection_preserves_filtered_rows_across_requested_batches() {
        let mut data = Chunk::new_chunk_with_capacity(std::slice::from_ref(&long()), 8);
        for value in 1..=8 {
            data.append_int64(0, value);
        }
        let source = OneChunkSource {
            meta: ExecutorMeta::new(one_long_col_schema(), 0, 8, 8),
            data: Some(data),
        };
        let mut column = Column::new(1, long());
        column.index = 0;
        let filter = tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "gt",
            long(),
            vec![
                Expression::Column(column),
                Expression::Constant(Constant::new(Datum::Int(0), long())),
            ],
        )
        .unwrap();
        let mut selection = SelectionExec::new(
            ExecutorMeta::new(one_long_col_schema(), 1, 3, 3),
            vec![filter],
            Box::new(source),
            NoColumns,
            StatementMemory::default(),
        );

        selection.open().unwrap();
        let mut req = selection.new_chunk();
        req.set_required_rows(2, 3);
        let mut batches = Vec::new();
        loop {
            selection.next(&mut req).unwrap();
            if req.num_rows() == 0 {
                break;
            }
            batches.push(
                (0..req.num_rows())
                    .map(|row| req.get_row(row).get_int64(0))
                    .collect::<Vec<_>>(),
            );
        }

        assert_eq!(
            batches,
            vec![vec![1, 2], vec![3, 4], vec![5, 6], vec![7, 8]]
        );
    }

    #[test]
    fn selection_accounts_cached_child_chunk_against_query_quota() {
        let mut data = Chunk::new_chunk_with_capacity(std::slice::from_ref(&long()), 64);
        for value in 0..64 {
            data.append_int64(0, value);
        }
        let source = OneChunkSource {
            meta: ExecutorMeta::new(one_long_col_schema(), 0, 0, 64),
            data: Some(data),
        };
        let mut column = Column::new(1, long());
        column.index = 0;
        let filter = tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "gt",
            long(),
            vec![
                Expression::Column(column),
                Expression::Constant(Constant::new(Datum::Int(-1), long())),
            ],
        )
        .unwrap();
        let memory = StatementMemory::new(200, OomAction::Cancel, 71);
        let mut selection = SelectionExec::new(
            ExecutorMeta::new(one_long_col_schema(), 1, 0, 64),
            vec![filter],
            Box::new(source),
            NoColumns,
            memory.clone(),
        );

        selection.open().unwrap();
        let mut req = selection.new_chunk();
        assert!(matches!(
            selection.next(&mut req),
            Err(ExecError::MemoryExceedForQuery { conn_id: 71 })
        ));
        selection.close().unwrap();
        assert_eq!(memory.bytes_consumed(), 0);
    }

    #[test]
    fn side_effecting_filter_returns_one_row_before_projection_observes_it() {
        let mut data = Chunk::new_chunk_with_capacity(std::slice::from_ref(&long()), 3);
        for value in 1..=3 {
            data.append_int64(0, value);
        }
        let source = OneChunkSource {
            meta: ExecutorMeta::new(one_long_col_schema(), 0, 3, 3),
            data: Some(data),
        };
        let mut column = Column::new(1, long());
        column.index = 0;
        let variable_name =
            Expression::Constant(Constant::new(Datum::Bytes(b"v".to_vec()), string()));
        let filter = tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "setvar",
            long(),
            vec![variable_name, Expression::Column(column)],
        )
        .unwrap();
        let mut selection = SelectionExec::new(
            ExecutorMeta::new(one_long_col_schema(), 1, 3, 3),
            vec![filter],
            Box::new(source),
            UserVariables::default(),
            StatementMemory::default(),
        );

        selection.open().unwrap();
        let mut req = selection.new_chunk();
        for expected in 1..=3 {
            selection.next(&mut req).unwrap();
            assert_eq!(req.num_rows(), 1);
            assert_eq!(req.get_row(0).get_int64(0), expected);
            assert_eq!(selection.ctx.get_uservar("v"), Some(Datum::Int(expected)));
        }
        selection.next(&mut req).unwrap();
        assert_eq!(req.num_rows(), 0);
    }

    struct TransferChunkSource {
        meta: ExecutorMeta,
        data: Option<Chunk>,
    }

    impl Executor for TransferChunkSource {
        fn open(&mut self) -> Result<(), ExecError> {
            Ok(())
        }
        fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
            match self.data.take() {
                Some(data) => *req = data,
                None => req.reset(),
            }
            Ok(())
        }
        fn close(&mut self) -> Result<(), ExecError> {
            Ok(())
        }
        fn schema(&self) -> &Schema {
            self.meta.schema()
        }
        fn ret_field_types(&self) -> &[FieldType] {
            self.meta.ret_field_types()
        }
        fn init_cap(&self) -> usize {
            self.meta.init_cap()
        }
        fn max_chunk_size(&self) -> usize {
            self.meta.max_chunk_size()
        }
        fn new_chunk(&self) -> Chunk {
            self.meta.new_chunk()
        }
    }

    #[test]
    fn selection_preserves_selected_child_logical_order_and_duplicates() {
        let make_filter = |threshold: i64| {
            let mut col = Column::new(1, long());
            col.index = 0;
            tidb_expr::new_function_base(
                &tidb_exprctx::NoColumns,
                "gt",
                long(),
                vec![
                    Expression::Column(col),
                    Expression::Constant(Constant::new(Datum::Int(threshold), long())),
                ],
            )
            .unwrap()
        };

        let cases: &[(&str, Vec<usize>, i64, &[i64])] = &[
            ("execplan_repro_dup_order", vec![2, 0, 2], 1, &[30, 10, 30]),
            ("shorter_sel_than_physical", vec![2], 1, &[30]),
            (
                "longer_sel_than_physical",
                vec![2, 0, 2, 0, 1],
                15,
                &[30, 30, 20],
            ),
        ];

        for &(label, ref sel_vec, threshold, expected) in cases {
            for batch_cap in [1024usize, 1usize] {
                let mut data = Chunk::new_chunk_with_capacity(std::slice::from_ref(&long()), 3);
                data.append_int64(0, 10);
                data.append_int64(0, 20);
                data.append_int64(0, 30);
                data.set_sel(Some(sel_vec.clone()));
                let source = TransferChunkSource {
                    meta: ExecutorMeta::new(one_long_col_schema(), 0, 3, 1024),
                    data: Some(data),
                };
                let mut exec = SelectionExec::new(
                    ExecutorMeta::new(one_long_col_schema(), 1, batch_cap, batch_cap),
                    vec![make_filter(threshold)],
                    Box::new(source),
                    NoColumns,
                    StatementMemory::default(),
                );
                exec.open().unwrap();
                let mut req =
                    Chunk::new_chunk_with_capacity(std::slice::from_ref(&long()), batch_cap);
                let mut actual = Vec::new();
                loop {
                    exec.next(&mut req).unwrap();
                    if req.num_rows() == 0 {
                        break;
                    }
                    assert!(req.num_rows() <= batch_cap);
                    for i in 0..req.num_rows() {
                        actual.push(req.get_row(i).get_int64(0));
                    }
                }
                exec.close().unwrap();
                assert_eq!(
                    actual.as_slice(),
                    expected,
                    "case={label} batch_cap={batch_cap}"
                );
            }
        }
    }

    #[test]
    fn selection_exec_reuses_mask_capacity_across_chunks() {
        struct MultiChunkSource {
            meta: ExecutorMeta,
            chunks: std::collections::VecDeque<Chunk>,
        }
        impl Executor for MultiChunkSource {
            fn open(&mut self) -> Result<(), ExecError> {
                Ok(())
            }
            fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
                match self.chunks.pop_front() {
                    Some(chunk) => *req = chunk,
                    None => req.reset(),
                }
                Ok(())
            }
            fn close(&mut self) -> Result<(), ExecError> {
                Ok(())
            }
            fn schema(&self) -> &Schema {
                self.meta.schema()
            }
            fn ret_field_types(&self) -> &[FieldType] {
                self.meta.ret_field_types()
            }
            fn init_cap(&self) -> usize {
                self.meta.init_cap()
            }
            fn max_chunk_size(&self) -> usize {
                self.meta.max_chunk_size()
            }
            fn new_chunk(&self) -> Chunk {
                self.meta.new_chunk()
            }
        }

        let mut chunks = std::collections::VecDeque::new();
        for batch in 0..3 {
            let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&long()), 8);
            for i in 0..8 {
                chunk.append_int64(0, batch * 10 + i);
            }
            chunks.push_back(chunk);
        }
        let source = MultiChunkSource {
            meta: ExecutorMeta::new(one_long_col_schema(), 0, 8, 8),
            chunks,
        };
        let mut col = Column::new(1, long());
        col.index = 0;
        let filter = tidb_expr::new_function_base(
            &tidb_exprctx::NoColumns,
            "gt",
            long(),
            vec![
                Expression::Column(col),
                Expression::Constant(Constant::new(Datum::Int(-1), long())),
            ],
        )
        .unwrap();
        let mut exec = SelectionExec::new(
            ExecutorMeta::new(one_long_col_schema(), 1, 8, 8),
            vec![filter],
            Box::new(source),
            NoColumns,
            StatementMemory::default(),
        );
        exec.open().unwrap();
        let mut req = Chunk::new_chunk_with_capacity(std::slice::from_ref(&long()), 8);
        exec.next(&mut req).unwrap();
        assert_eq!(req.num_rows(), 8);
        let first_selected_ptr = exec.selected.as_ptr() as usize;
        let first_nulls_ptr = exec.nulls.as_ptr() as usize;
        for _ in 0..2 {
            exec.next(&mut req).unwrap();
            assert_eq!(req.num_rows(), 8);
            assert_eq!(exec.selected.as_ptr() as usize, first_selected_ptr);
            assert_eq!(exec.nulls.as_ptr() as usize, first_nulls_ptr);
        }
        exec.close().unwrap();
    }
}
