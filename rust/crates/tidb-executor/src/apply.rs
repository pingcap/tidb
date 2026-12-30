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

//! Apply: the operator a CORRELATED subquery becomes.
//!
//! Go's `NestedLoopApplyExec` re-runs the inner plan once per outer row, after
//! writing that row's values into the correlated columns the inner plan
//! references (`for _, col := range e.OuterSchema { *col.Data = ... }`). This
//! physical loop is [`NestedLoopApplyExec`], implemented in [`native`]: it
//! retains outer chunks and inner Lists and passes their iterators to Joiner.

pub mod native;
pub(crate) mod parallel;
pub use native::NestedLoopApplyExec;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tidb_chunk::chunk::Chunk;
    use tidb_datatype::{Datum, FieldType};
    use tidb_driver_error::ExecError;
    use tidb_executor_internal_exec::{Executor, ExecutorMeta, RowCount};
    use tidb_expr::schema::Schema;
    use tidb_variable::mem_quota::StatementMemory;
    use tidb_executor_join::joiner::JoinType;
    use tidb_datatype::FieldTypeCode;
    use tidb_expr::column::Column;
    use tidb_expr::expression::Expression;
    use tidb_exprctx::Columns;

    fn long() -> FieldType {
        FieldType::new(FieldTypeCode::Long)
    }

    fn schema_of(width: usize) -> Schema {
        Schema::new(
            (0..width)
                .map(|i| {
                    let mut column = Column::new(i as i64 + 1, long());
                    column.index = i as i64;
                    column
                })
                .collect(),
        )
    }

    struct Rows {
        meta: ExecutorMeta,
        rows: Vec<Vec<Datum>>,
        cursor: usize,
        selection: Option<Vec<usize>>,
        fail_open: bool,
        closes: RowCount,
    }

    impl Rows {
        fn new(rows: Vec<Vec<Datum>>) -> Self {
            let width = rows.first().map_or(1, Vec::len);
            assert!(rows.iter().all(|row| row.len() == width));
            Self {
                meta: ExecutorMeta::new(schema_of(width), 0, 8, 8),
                rows,
                cursor: 0,
                selection: None,
                fail_open: false,
                closes: RowCount::default(),
            }
        }

        fn ints(values: Vec<i64>) -> Self {
            Self::new(
                values
                    .into_iter()
                    .map(|value| vec![Datum::Int(value)])
                    .collect(),
            )
        }
    }

    impl Executor for Rows {
        fn open(&mut self) -> Result<(), ExecError> {
            if self.fail_open {
                return Err(ExecError::internal("inner open failed"));
            }
            self.cursor = 0;
            Ok(())
        }

        fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
            req.reset();
            while self.cursor < self.rows.len() && req.num_rows() < self.meta.max_chunk_size() {
                for (column, value) in self.rows[self.cursor].iter().enumerate() {
                    req.append_datum(column, value);
                }
                self.cursor += 1;
            }
            if req.num_rows() > 0 {
                req.set_sel(self.selection.clone());
            }
            Ok(())
        }

        fn close(&mut self) -> Result<(), ExecError> {
            self.closes.set(self.closes.get() + 1);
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
    fn native_apply_closes_failed_inner_open_and_stops() {
        let context = crate::StmtContext::for_query();
        let joiner = tidb_executor_join::joiner::new_joiner(
            context.clone(),
            JoinType::Inner,
            false,
            &[Datum::Null],
            vec![],
            &[long()],
            &[long()],
            None,
            false,
            tidb_executor_join::joiner::JoinerChunkSizes {
                vectorized: true,
                init_chunk_size: 2,
                max_chunk_size: 8,
            },
        );
        let mut inner = Rows::ints(vec![1]);
        inner.fail_open = true;
        let closes = inner.closes.clone();
        let mut apply = NestedLoopApplyExec::new(
            ExecutorMeta::new(schema_of(2), 1, 2, 8),
            Box::new(Rows::ints(vec![1])),
            Box::new(inner),
            vec![],
            vec![],
            vec![],
            joiner,
            false,
            false,
            context,
        );
        apply.open().unwrap();
        let mut output = apply.new_chunk();
        assert!(format!("{:?}", apply.next(&mut output).unwrap_err()).contains("inner open failed"));
        // Go fetchAllInners defers Close even when Open fails.
        assert_eq!(closes.get(), 1);
        apply.next(&mut output).unwrap();
        assert_eq!(output.num_rows(), 0);
        apply.close().unwrap();
        assert_eq!(closes.get(), 1);
    }

    #[test]
    fn nested_loop_apply_filtered_correlation_source() {
        use tidb_expr::constant::Constant;
        // Go pkg/executor/pkg_test.go::TestNestedLoopApply: both child
        // filters are col < 6, and the join condition is outer = inner.
        let column = |index| {
            let mut column = Column::new(index + 1, long());
            column.index = index;
            Expression::Column(column)
        };
        let comparison = |name, args| {
            tidb_expr::new_function_base(
                &tidb_exprctx::NoColumns,
                name,
                long(),
                args,
            ).unwrap()
        };
        let child_filter = comparison(
            "lt",
            vec![
                column(0),
                Expression::Constant(Constant::new(Datum::Int(6), long())),
            ],
        );
        for (vectorized, cache, selected) in [false, true].into_iter().flat_map(|v| {
            [false, true]
                .into_iter()
                .flat_map(move |c| [false, true].map(|s| (v, c, s)))
        }) {
            let context =
                crate::StmtContext::for_query().with_vars(|vars| vars.enable_vectorized_expression = vectorized);
            let joiner = tidb_executor_join::joiner::new_joiner(
                context.clone(),
                JoinType::Inner,
                false,
                &[Datum::Null],
                vec![comparison("eq", vec![column(0), column(1)])],
                &[long()],
                &[long()],
                None,
                false,
                tidb_executor_join::joiner::JoinerChunkSizes {
                    vectorized,
                    init_chunk_size: 2,
                    max_chunk_size: 8,
                },
            );
            let mut outer = Rows::ints((1..=6).collect());
            let mut inner = Rows::ints((1..=6).collect());
            if selected {
                // Go filter masks are indexed by physical row, while the
                // iterator preserves selection order and excludes row 6.
                outer.selection = Some(vec![4, 2, 0, 5]);
                inner.selection = outer.selection.clone();
            }
            let mut apply = NestedLoopApplyExec::new(
                ExecutorMeta::new(schema_of(2), 1, 2, 8),
                Box::new(outer),
                Box::new(inner),
                vec![child_filter.clone()],
                vec![child_filter.clone()],
                vec![],
                joiner,
                false,
                cache,
                context,
            );
            // Reopening must discard both retained iterators and cached rows.
            for _ in 0..2 {
                apply.open().unwrap();
                let mut output = apply.new_chunk();
                output.set_required_rows(2, 8);
                let mut rows = Vec::new();
                loop {
                    apply.next(&mut output).unwrap();
                    assert!(output.num_rows() <= 2);
                    if output.num_rows() == 0 {
                        break;
                    }
                    rows.extend(
                        (0..output.num_rows())
                            .map(|i| output.get_row(i).get_datum_row(apply.ret_field_types())),
                    );
                }
                let expected = if selected {
                    vec![5, 3, 1]
                } else {
                    (1..=5).collect()
                };
                assert_eq!(
                    rows,
                    expected
                        .into_iter()
                        .map(|i| vec![Datum::Int(i), Datum::Int(i)])
                        .collect::<Vec<_>>()
                );
                apply.close().unwrap();
            }
        }
    }

    #[test]
    fn nested_loop_apply_passes_candidate_batches_to_joiner() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tidb_expr::constant::{Constant, ParamMarker};
        #[derive(Clone)]
        struct Parameters(Arc<AtomicUsize>);
        impl Columns for Parameters {
            fn get(&self, _: &[tidb_ast::Name]) -> Option<Datum> {
                None
            }
            fn get_param_value(&self, _: usize) -> Result<Datum, tidb_exprctx::EvalError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(Datum::Int(1))
            }
        }
        // Go NestedLoopApplyExec.Next passes the retained List iterator to
        // TryToMatchInners, so Constant.VecEval reads once per candidate chunk.
        for vectorized in [true, false] {
            let reads = Arc::new(AtomicUsize::new(0));
            let mut condition = Constant::new(Datum::Int(1), long());
            condition.param_marker = Some(ParamMarker { order: 0 });
            let joiner = tidb_executor_join::joiner::new_joiner(
                Parameters(Arc::clone(&reads)),
                JoinType::Inner,
                false,
                &[Datum::Null],
                vec![Expression::Constant(condition)],
                &[long()],
                &[long()],
                None,
                false,
                tidb_executor_join::joiner::JoinerChunkSizes {
                    vectorized,
                    init_chunk_size: 2,
                    max_chunk_size: 8,
                },
            );
            let mut apply = NestedLoopApplyExec::new(
                ExecutorMeta::new(schema_of(2), 1, 2, 8),
                Box::new(Rows::ints(vec![7])),
                Box::new(Rows::ints((1..=6).collect())),
                vec![],
                vec![],
                vec![],
                joiner,
                false,
                false,
                crate::StmtContext::for_query().with_vars(|vars| vars.enable_vectorized_expression = vectorized),
            );
            apply.open().unwrap();
            let mut output = apply.new_chunk();
            output.set_required_rows(3, 8);
            apply.next(&mut output).unwrap();
            assert_eq!(output.num_rows(), 3);
            assert_eq!(reads.load(Ordering::SeqCst), if vectorized { 1 } else { 3 });
            apply.next(&mut output).unwrap();
            assert_eq!(output.num_rows(), 3);
            assert_eq!(reads.load(Ordering::SeqCst), if vectorized { 2 } else { 6 });
            apply.next(&mut output).unwrap();
            assert_eq!(output.num_rows(), 0);
            apply.close().unwrap();
        }
    }

    /// An inner join of the outer rows 1, 1, 1 with the inner rows 1..=6 on no
    /// condition, whose statement charges `memory`.
    fn cross_apply(memory: &StatementMemory, cache: bool) -> NestedLoopApplyExec {
        let context = crate::StmtContext::for_query_with_memory(memory.clone());
        let joiner = tidb_executor_join::joiner::new_joiner(
            context.clone(),
            JoinType::Inner,
            false,
            &[Datum::Null],
            vec![],
            &[long()],
            &[long()],
            None,
            false,
            tidb_executor_join::joiner::JoinerChunkSizes {
                vectorized: true,
                init_chunk_size: 2,
                max_chunk_size: 2,
            },
        );
        NestedLoopApplyExec::new(
            ExecutorMeta::new(schema_of(2), 1, 2, 2),
            Box::new(Rows::ints(vec![1, 1, 1])),
            Box::new(Rows::ints((1..=6).collect())),
            vec![],
            vec![],
            vec![],
            joiner,
            false,
            cache,
            context,
        )
    }

    /// Go `NestedLoopApplyExec.Open` attaches the inner list's and the cache's
    /// trackers to the apply's, and `Close` gives everything back.
    #[test]
    fn the_inner_rows_and_the_cache_are_charged_until_close() {
        let consumed_after_one_chunk = |cache: bool| {
            let memory = StatementMemory::default();
            let mut apply = cross_apply(&memory, cache);
            apply.open().unwrap();
            let mut output = apply.new_chunk();
            apply.next(&mut output).unwrap();
            assert_eq!(output.num_rows(), 2);
            let consumed = memory.bytes_consumed();
            apply.close().unwrap();
            assert_eq!(memory.bytes_consumed(), 0);
            consumed
        };
        let uncached = consumed_after_one_chunk(false);
        assert!(uncached > 0);
        assert!(consumed_after_one_chunk(true) > uncached);
    }

    /// The inner rows count against `tidb_mem_quota_query`.
    #[test]
    fn an_inner_relation_past_the_quota_is_cancelled() {
        let memory = StatementMemory::new(1, tidb_vardef::OomAction::Cancel, 0);
        let mut apply = cross_apply(&memory, false);
        apply.open().unwrap();
        let mut output = apply.new_chunk();
        let error = apply.next(&mut output).expect_err("a one-byte quota must cancel");
        assert!(format!("{error:?}").contains("Memory"), "expected the quota error, got {error:?}");
    }
}
