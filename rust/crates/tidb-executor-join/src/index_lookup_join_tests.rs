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

use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_datatype::{Datum, FieldType, FieldTypeCode};
use tidb_driver_error::ExecError;
use tidb_executor_internal_exec::adaptive_limit_controller::{AdaptiveLimitConfig, AdaptiveLimitController};
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_expr::schema::Schema;
use tidb_memory::Tracker;
use tidb_variable::mem_quota::StatementMemory;

use super::{AdaptiveOuter, HashKeys, IndexTaskShared, InnerCtx, OuterCtx, OuterWorker};
use crate::index_lookup::{IndexJoinProbes, IndexJoinReaderBuilder};
use crate::test_kit::{eq_on, fixture, long, schema_with_types, NoColumns, RowSource};

struct NoReader;

impl IndexJoinReaderBuilder for NoReader {
    fn build_executor_for_index_join(&self, _: IndexJoinProbes) -> Result<Box<dyn Executor>, ExecError> {
        Err(ExecError::internal("no reader"))
    }
}

/// The state of a join whose outer side has `row_types` and `filter`, and
/// whose inner side is one integer column.
fn shared(row_types: Vec<FieldType>, filter: Vec<tidb_expr::expression::Expression>) -> IndexTaskShared<NoColumns> {
    let no_keys = || HashKeys { cols: Vec::new(), types: Vec::new() };
    IndexTaskShared {
        build_lookup_map: false,
        vectorized: true,
        outer_ctx: OuterCtx { row_types, hash: no_keys(), filter },
        inner_ctx: InnerCtx {
            reader_builder: Arc::new(NoReader),
            row_types: vec![FieldType::new(FieldTypeCode::LongLong)],
            hash: no_keys(),
            hash_is_null_eq: Vec::new(),
            key_cols: Vec::new(),
            col_lens: Vec::new(),
            last_col_helper: Vec::new(),
        },
        ctx: NoColumns,
        init_cap: 32,
        max_chunk_size: 32,
        tracker: Tracker::new(-1, -1),
        memory: StatementMemory::default(),
        stats: None,
    }
}

fn outer_worker(shared: IndexTaskShared<NoColumns>, adaptive: Option<AdaptiveOuter>) -> OuterWorker<NoColumns> {
    OuterWorker {
        adaptive,
        shared: Arc::new(shared),
        batch_size: 3,
        max_batch_size: 3,
        is_outer_join: true,
        required_rows: Arc::new(AtomicUsize::new(0)),
        finished: Arc::new(AtomicBool::new(false)),
    }
}

/// An executor whose `Next` is the test's, and whose closes are counted: Go
/// `innerResultExecutor` and `oversizedOuterReader`.
struct FuncExecutor<F> {
    meta: ExecutorMeta,
    next: F,
    close_count: usize,
}

impl<F: FnMut(&mut Chunk) -> Result<(), ExecError> + Send> FuncExecutor<F> {
    fn new(next: F) -> Self {
        let schema = schema_with_types(&[FieldType::new(FieldTypeCode::LongLong)]);
        Self { meta: ExecutorMeta::new(schema, 0, 32, 32), next, close_count: 0 }
    }
}

impl<F: FnMut(&mut Chunk) -> Result<(), ExecError> + Send> Executor for FuncExecutor<F> {
    fn open(&mut self) -> Result<(), ExecError> {
        Ok(())
    }
    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        (self.next)(req)
    }
    fn close(&mut self) -> Result<(), ExecError> {
        self.close_count += 1;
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

/// Go `TestAdaptiveLimitOuterWorkerOversizedChunk` (33bdc22d43d): an outer
/// chunk larger than the admitted window is admitted a window at a time from
/// one read, charged while pending, and released once drained; a canceled
/// worker keeps no pending chunk.
#[test]
fn test_adaptive_limit_outer_worker_oversized_chunk() {
    let calls = Arc::new(AtomicUsize::new(0));
    let new_worker = || {
        calls.store(0, std::sync::atomic::Ordering::SeqCst);
        let reader_calls = Arc::clone(&calls);
        // One chunk of eight rows, whatever the rows required, then the end.
        let reader = FuncExecutor::new(move |req: &mut Chunk| {
            if reader_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                (0..8).rev().for_each(|row| req.append_int64(0, row));
            }
            Ok(())
        });
        let controller = Arc::new(AdaptiveLimitController::new_outer_join(AdaptiveLimitConfig {
            demand_rows: 3,
            initial_outer_window: 3,
            max_outer_window: 3,
            ..AdaptiveLimitConfig::default()
        }));
        let (ctx, cancel) = tidb_gocontext::Context::with_cancel(&tidb_gocontext::Context::background());
        let shared = shared(vec![FieldType::new(FieldTypeCode::LongLong)], Vec::new());
        let tracker = Arc::clone(&shared.tracker);
        let adaptive = AdaptiveOuter { controller: Arc::clone(&controller), ctx, pending: None };
        (reader, outer_worker(shared, Some(adaptive)), controller, tracker, cancel)
    };

    // drain
    let (mut reader, mut worker, controller, tracker, _cancel) = new_worker();
    let mut actual = Vec::new();
    for (i, rows) in [3, 3, 2].into_iter().enumerate() {
        let task = worker.build_task(&mut reader).unwrap().unwrap();
        assert_eq!(task.rows.len(), rows, "task {i}");
        for chk in task.rows.chunks() {
            actual.extend((0..chk.num_rows()).map(|row| chk.get_row(row).get_int64(0)));
        }
        controller.observe_join_progress(rows, 0);
        if i < 2 {
            assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1, "task {i}");
            assert!(tracker.bytes_consumed() > 0, "task {i}");
        }
    }
    assert_eq!(actual, [7, 6, 5, 4, 3, 2, 1, 0]);
    assert_eq!(controller.snapshot().outer_fetched, 8);
    assert!(worker.build_task(&mut reader).unwrap().is_none());
    assert_eq!(tracker.bytes_consumed(), 0);

    // cancel
    let (mut reader, mut worker, _controller, tracker, cancel) = new_worker();
    assert_eq!(worker.build_task(&mut reader).unwrap().unwrap().rows.len(), 3);
    assert!(tracker.bytes_consumed() > 0);
    cancel.cancel();
    assert!(worker.build_task(&mut reader).is_err());
    // Go `defer ow.releasePendingOuterChunk()`: the worker's exit.
    drop(worker);
    assert_eq!(tracker.bytes_consumed(), 0);
}

/// Go `buildTask` marks the rows its filter refuses, and charges each
/// chunk's `outerMatch`, one byte per row.
#[test]
fn an_outer_task_marks_and_charges_its_filtered_rows() {
    // key = value, of rows (0, 0), (1, 1), (0, 2).
    let mut worker = outer_worker(shared(vec![long(); 2], vec![eq_on(0, 1, 0)]), None);
    let mut child = RowSource::new(fixture(3, 2, false), 2);
    let task = worker.build_task(&mut child).unwrap().unwrap();
    assert_eq!(task.ptrs().map(|ptr| task.outer_matched(ptr)).collect::<Vec<_>>(), [true, true, false]);
    let chunks: i64 = task.rows.chunks().iter().map(Chunk::memory_usage).sum();
    assert_eq!(task.memory_usage(), chunks + 3);
}

/// Go `TestIndexJoinInnerResultCleanup` (a2fb1922c5d): the inner executor
/// is closed once whether the fetch panics on OOM, fails or reaches EOF; a
/// bounded window keeps it open for the next batch until EOF. (Go's
/// `canceled` case has no counterpart: this fetch has no context.)
#[test]
fn test_index_join_inner_result_cleanup() {
    for mode in ["oom", "error", "eof", "batch"] {
        let shared = shared(Vec::new(), Vec::new());
        let tracker = Arc::clone(&shared.tracker);
        let mut next_calls = 0;
        let mut inner = FuncExecutor::new(move |chk: &mut Chunk| {
            next_calls += 1;
            if mode == "error" {
                return Err(ExecError::internal("inner next failed"));
            }
            if next_calls == 1 {
                chk.append_datum(0, &Datum::Int(1));
                if mode == "oom" {
                    let killer = Arc::new(tidb_sqlkiller::SqlKiller::default());
                    tracker.set_bytes_limit(1);
                    tracker.set_action_on_exceed(Some(Arc::new(tidb_memory::PanicOnExceed::new(killer))));
                }
            }
            Ok(())
        });
        let max_rows = (mode == "batch").then_some(1);
        match mode {
            "oom" => {
                // The real List.add -> Tracker.consume -> PanicOnExceed path.
                let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let _ = shared.fetch_inner_results(&mut inner, max_rows, None);
                }));
                assert!(panicked.is_err(), "{mode}");
            }
            "error" => {
                let error = shared.fetch_inner_results(&mut inner, max_rows, None).err().unwrap();
                assert!(error.error_string().contains("inner next failed"), "{mode}: {error:?}");
            }
            "batch" => {
                let (window, done) = shared.fetch_inner_results(&mut inner, max_rows, None).unwrap();
                assert!(!done, "{mode}");
                assert_eq!(inner.close_count, 0, "{mode}");
                assert_eq!(window.rows.len(), 1, "{mode}");
                // A bounded fetch retains the reader for the next batch until EOF.
                let (window, done) = shared.fetch_inner_results(&mut inner, max_rows, Some(window)).unwrap();
                assert!(done, "{mode}");
                assert_eq!(window.rows.len(), 0, "{mode}");
            }
            _ => {
                let (window, done) = shared.fetch_inner_results(&mut inner, max_rows, None).unwrap();
                assert!(done, "{mode}");
                assert_eq!(window.rows.len(), 1, "{mode}");
            }
        }
        assert_eq!(inner.close_count, 1, "{mode}");
    }
}
