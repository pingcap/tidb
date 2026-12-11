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

//! Go `pkg/executor/windows/window.go`: `WindowExec` and its processors.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_chunk::row::Row;
use tidb_datatype::FieldType;
use tidb_driver_error::ExecError;
use tidb_executor_aggfuncs::agg_func::{AggFunc, AggFuncUpdateContext, PartialResult};
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_executor_internal_vecgroupchecker::VecGroupChecker;
use tidb_expr::column::Column;
use tidb_exprctx::Columns;
use tidb_planner_core_operator_logicalop::window::{BoundType, FrameBound};

use crate::range_compare::RangeComparison;

/// The error Go's executor recovers a runtime panic into
/// (`util.GetRecoverError`): `runtime error: <message>`.
/// Go `chunkPointerSize`.
pub(crate) const CHUNK_POINTER_SIZE: i64 = 8;
/// Go `intSize`.
pub(crate) const INT_SIZE: i64 = 8;

/// Go `windowMemoryTracker` (f5cf8f63376): the window executor's tracker,
/// shared with its processor, and each window function's partial-result
/// bytes.
pub struct WindowMemoryTracker {
    tracker: Option<Arc<tidb_memory::Tracker>>,
    stmt_tracker: Option<Arc<tidb_memory::Tracker>>,
    initial_partial_result_mem_usage: i64,
    /// Go `partialResultMemUsage`: one executor goroutine updates it; the
    /// slots are atomics only because the processor shares the tracker.
    partial_result_mem_usage: Vec<AtomicI64>,
}

impl WindowMemoryTracker {
    /// Go `newWindowMemoryTracker`; `tracker` is the executor's (labelled
    /// with its plan ID) and `stmt_tracker` the statement's.
    pub(crate) fn new(
        tracker: Option<Arc<tidb_memory::Tracker>>,
        stmt_tracker: Option<Arc<tidb_memory::Tracker>>,
        initial_partial_result_mem_usage: i64,
        num_window_funcs: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            tracker,
            stmt_tracker,
            initial_partial_result_mem_usage,
            partial_result_mem_usage: (0..num_window_funcs).map(|_| AtomicI64::new(0)).collect(),
        })
    }

    /// Go `open`.
    pub(crate) fn open(&self) -> Result<(), ExecError> {
        let Some(tracker) = &self.tracker else {
            return Ok(());
        };
        tracker.reset();
        self.partial_result_mem_usage
            .iter()
            .for_each(|usage| usage.store(0, Relaxed));
        if let Some(stmt_tracker) = &self.stmt_tracker {
            tracker.attach_to(stmt_tracker);
        }
        tracker.consume(self.initial_partial_result_mem_usage)?;
        Ok(())
    }

    /// Go `close`.
    pub(crate) fn close(&self) {
        if let Some(tracker) = &self.tracker {
            tracker.replace_bytes_used_for_cleanup(0);
        }
    }

    /// Go `consume`.
    pub(crate) fn consume(&self, bytes: i64) -> Result<(), ExecError> {
        match &self.tracker {
            Some(tracker) if bytes != 0 => tracker.consume(bytes).map_err(ExecError::from),
            _ => Ok(()),
        }
    }

    /// Go `consumePartialResultMemDelta`.
    fn consume_partial_result_mem_delta(
        &self,
        idx: usize,
        mem_delta: i64,
    ) -> Result<(), ExecError> {
        self.partial_result_mem_usage[idx].fetch_add(mem_delta, Relaxed);
        self.consume(mem_delta)
    }

    /// Go `releasePartialResultMemUsage`.
    fn release_partial_result_mem_usage(&self, idx: usize) {
        let used = self.partial_result_mem_usage[idx].swap(0, Relaxed);
        let _ = self.consume(-used);
    }
}

/// Go `updatePartialResultAndTrackMemory`.
pub(crate) fn update_partial_result_and_track_memory(
    t: &WindowMemoryTracker,
    idx: usize,
    window_func: &dyn AggFunc,
    ctx: &AggFuncUpdateContext,
    rows: &[Row<'_>],
    partial_result: &mut PartialResult,
) -> Result<(), ExecError> {
    let mem_delta = window_func.update_partial_result(ctx, rows, partial_result)?;
    t.consume_partial_result_mem_delta(idx, mem_delta)
}

/// Go `resetPartialResultAndReleaseMemory`.
pub(crate) fn reset_partial_result_and_release_memory(
    t: &WindowMemoryTracker,
    idx: usize,
    window_func: &dyn AggFunc,
    partial_result: &mut PartialResult,
) {
    window_func.reset_partial_result(partial_result);
    t.release_partial_result_mem_usage(idx);
}

/// Go `resetPartialResultsAndReleaseMemory`.
pub(crate) fn reset_partial_results_and_release_memory(
    t: &WindowMemoryTracker,
    window_funcs: &[Box<dyn AggFunc>],
    partial_results: &mut [PartialResult],
) {
    for (i, window_func) in window_funcs.iter().enumerate() {
        reset_partial_result_and_release_memory(
            t,
            i,
            window_func.as_ref(),
            &mut partial_results[i],
        );
    }
}

pub(crate) fn go_runtime_error(message: String) -> ExecError {
    ExecError::internal(format!("runtime error: {message}"))
}

/// Go `rows[u]` over a partition's `[]chunk.Row`, whose out-of-range index is
/// the runtime panic Go recovers.
fn index_row<'a>(rows: &[Row<'a>], u: u64) -> Result<Row<'a>, ExecError> {
    usize::try_from(u)
        .ok()
        .and_then(|index| rows.get(index))
        .copied()
        .ok_or_else(|| {
            go_runtime_error(format!(
                "index out of range [{u}] with length {}",
                rows.len()
            ))
        })
}

/// Go `WindowExec`: the executor for window functions.
pub struct WindowExec<C: Columns> {
    pub(crate) meta: ExecutorMeta,
    pub(crate) ctx: C,
    pub(crate) child: Box<dyn Executor>,

    pub(crate) group_checker: VecGroupChecker,
    /// Go `childResult`: the child chunk.
    pub(crate) child_result: Arc<Chunk>,
    /// Go `executed`: the child executor is drained or something unexpected
    /// happened.
    pub(crate) executed: bool,
    /// Go `resultChunks`: the chunks to return.
    pub(crate) result_chunks: VecDeque<Chunk>,
    /// Go `remainingRowsInChunk`: how many rows of `result_chunks[i]` are
    /// not prepared.
    pub(crate) remaining_rows_in_chunk: VecDeque<usize>,

    pub(crate) num_window_funcs: usize,
    pub(crate) processor: Box<dyn WindowProcessor>,
    /// Go `resultChunksMemUsage`.
    pub(crate) result_chunks_mem_usage: i64,
    /// Go `remainingRowsMemUsage`.
    pub(crate) remaining_rows_mem_usage: i64,
    pub(crate) mem_tracker: Arc<WindowMemoryTracker>,
}

impl<C: Columns + 'static> WindowExec<C> {
    fn prepared_chunk_available(&self) -> bool {
        self.result_chunks.front().is_some() && self.remaining_rows_in_chunk[0] == 0
    }

    fn consume_one_group(&mut self) -> Result<(), ExecError> {
        if self.group_checker.is_exhausted() {
            let eof = self.fetch_child()?;
            if eof {
                self.executed = true;
                return Ok(());
            }
            self.group_checker
                .split_into_groups(&self.ctx, &self.child_result)?;
        }
        let (begin, mut end) = self.group_checker.get_next_group();
        let child_rows = self.child_result.num_rows();
        if end - begin == 1 && end < child_rows {
            // This row can be borrowed directly because no more input is needed.
            // Go charges its one-row groupRows while the group is consumed.
            let group_rows_mem_usage = tidb_executor_aggfuncs::agg_func::DEF_ROW_SIZE;
            self.mem_tracker.consume(group_rows_mem_usage)?;
            let result = Self::consume_group_rows(
                &self.ctx,
                self.processor.as_mut(),
                &self.mem_tracker,
                &mut self.result_chunks,
                &mut self.remaining_rows_in_chunk,
                &[self.child_result.get_row(begin)],
            );
            let _ = self.mem_tracker.consume(-group_rows_mem_usage);
            return result;
        }
        let first_span = (Arc::clone(&self.child_result), begin..end);
        let mut other_spans = Vec::new();
        let mut num_rows = end - begin;

        let mut meet_last_group = end == child_rows;
        while meet_last_group {
            meet_last_group = false;
            let eof = self.fetch_child()?;
            if eof {
                self.executed = true;
                break;
            }

            let is_first_group_same_as_prev = self
                .group_checker
                .split_into_groups(&self.ctx, &self.child_result)?;

            if is_first_group_same_as_prev {
                let begin;
                (begin, end) = self.group_checker.get_next_group();
                other_spans.push((Arc::clone(&self.child_result), begin..end));
                num_rows += end - begin;
                meet_last_group = end == self.child_result.num_rows();
            }
        }
        // Keep one chunk owner per span and build row cursors once for the partition.
        // The processors can then pass frame slices directly to the window functions.
        let mut group_rows = Vec::with_capacity(num_rows);
        for (chunk, span) in std::iter::once(&first_span).chain(&other_spans) {
            group_rows.extend(span.clone().map(|index| chunk.get_row(index)));
        }
        // Go `appendGroupRows`: the group's row slice, released when the
        // group is consumed.
        let group_rows_mem_usage =
            group_rows.capacity() as i64 * tidb_executor_aggfuncs::agg_func::DEF_ROW_SIZE;
        self.mem_tracker.consume(group_rows_mem_usage)?;
        let result = Self::consume_group_rows(
            &self.ctx,
            self.processor.as_mut(),
            &self.mem_tracker,
            &mut self.result_chunks,
            &mut self.remaining_rows_in_chunk,
            &group_rows,
        );
        let _ = self.mem_tracker.consume(-group_rows_mem_usage);
        result
    }

    fn consume_group_rows(
        ctx: &AggFuncUpdateContext,
        processor: &mut dyn WindowProcessor,
        mem_tracker: &WindowMemoryTracker,
        result_chunks: &mut VecDeque<Chunk>,
        remaining_rows_in_chunk: &mut VecDeque<usize>,
        mut group_rows: &[Row<'_>],
    ) -> Result<(), ExecError> {
        let mut remaining_rows_in_group = group_rows.len();
        if remaining_rows_in_group == 0 {
            return Ok(());
        }
        for (chunk, current_remaining) in result_chunks.iter_mut().zip(remaining_rows_in_chunk) {
            let remained = (*current_remaining).min(remaining_rows_in_group);
            *current_remaining -= remained;
            remaining_rows_in_group -= remained;

            // Go: "The old implementation needs the processor has these
            // three methods but now it does not have to."
            let old_mem_usage = chunk.memory_usage();
            processor.consume_group_rows(ctx, &mut group_rows)?;
            let appended = processor.append_result_2_chunk(ctx, group_rows, chunk, remained);
            mem_tracker.consume(chunk.memory_usage() - old_mem_usage)?;
            appended?;
            if remaining_rows_in_group == 0 {
                processor.reset_partial_result();
                break;
            }
        }
        Ok(())
    }

    /// Go `fetchChild`: whether the child is drained.
    fn fetch_child(&mut self) -> Result<bool, ExecError> {
        let mut child_result = self.child.new_chunk();
        self.child.next(&mut child_result)?;
        // No more data.
        let num_rows = child_result.num_rows();
        if num_rows == 0 {
            return Ok(true);
        }

        let mut result_chk =
            self.meta
                .new_chunk_with_capacity(self.meta.ret_field_types(), 0, num_rows);
        copy_chk(
            &self.meta,
            self.num_window_funcs,
            &mut child_result,
            &mut result_chk,
        )?;
        // result_chk references the input columns in child_result. Charge
        // only the retained result chunk so shared column buffers are not
        // counted twice.
        let result_chk_mem_usage = result_chk.memory_usage();
        let (old_result_chunks_cap, old_remaining_rows_cap) = (
            self.result_chunks.capacity(),
            self.remaining_rows_in_chunk.capacity(),
        );
        self.result_chunks.push_back(result_chk);
        self.remaining_rows_in_chunk.push_back(num_rows);
        self.mem_tracker.consume(result_chk_mem_usage)?;
        if self.result_chunks.capacity() != old_result_chunks_cap {
            let new_mem_usage = self.result_chunks.capacity() as i64 * CHUNK_POINTER_SIZE;
            self.mem_tracker
                .consume(new_mem_usage - self.result_chunks_mem_usage)?;
            self.result_chunks_mem_usage = new_mem_usage;
        }
        if self.remaining_rows_in_chunk.capacity() != old_remaining_rows_cap {
            let new_mem_usage = self.remaining_rows_in_chunk.capacity() as i64 * INT_SIZE;
            self.mem_tracker
                .consume(new_mem_usage - self.remaining_rows_mem_usage)?;
            self.remaining_rows_mem_usage = new_mem_usage;
        }

        self.child_result = Arc::new(child_result);
        Ok(false)
    }
}

/// Go `copyChk`: the output's passthrough columns reference the child's.
pub(crate) fn copy_chk(
    meta: &ExecutorMeta,
    num_window_funcs: usize,
    src: &mut Chunk,
    dst: &mut Chunk,
) -> Result<(), ExecError> {
    let columns = &meta.schema().columns[..meta.schema().columns.len() - num_window_funcs];
    for (i, col) in columns.iter().enumerate() {
        let index = usize::try_from(col.index)
            .map_err(|_| ExecError::internal("a window output column has no child index"))?;
        dst.make_ref_to(i, src, index)
            .map_err(ExecError::internal)?;
    }
    Ok(())
}

impl<C: Columns + Send + 'static> Executor for WindowExec<C> {
    fn open(&mut self) -> Result<(), ExecError> {
        self.child.open()?;
        self.executed = false;
        self.child_result = Arc::new(Chunk::new(&[], 0, 0));
        self.result_chunks = VecDeque::new();
        self.remaining_rows_in_chunk = VecDeque::new();
        self.result_chunks_mem_usage = 0;
        self.remaining_rows_mem_usage = 0;
        self.group_checker.reset();
        self.processor.reset_partial_result();
        self.mem_tracker.open()
    }

    fn next(&mut self, chk: &mut Chunk) -> Result<(), ExecError> {
        chk.reset();
        while !self.executed && !self.prepared_chunk_available() {
            if let Err(error) = self.consume_one_group() {
                self.executed = true;
                return Err(error);
            }
        }
        if let Some(mut result) = self.result_chunks.pop_front() {
            // The output chunk takes ownership of the referenced input
            // columns here. Stop charging them to Window before swapping.
            let _ = self.mem_tracker.consume(-result.memory_usage());
            chk.swap_columns(&mut result);
            self.remaining_rows_in_chunk.pop_front();
            if self.result_chunks.is_empty() {
                self.result_chunks = VecDeque::new();
                self.remaining_rows_in_chunk = VecDeque::new();
                let _ = self
                    .mem_tracker
                    .consume(-self.result_chunks_mem_usage - self.remaining_rows_mem_usage);
                self.result_chunks_mem_usage = 0;
                self.remaining_rows_mem_usage = 0;
            }
        }
        Ok(())
    }

    fn close(&mut self) -> Result<(), ExecError> {
        self.child_result = Arc::new(Chunk::new(&[], 0, 0));
        self.result_chunks = VecDeque::new();
        self.remaining_rows_in_chunk = VecDeque::new();
        self.result_chunks_mem_usage = 0;
        self.remaining_rows_mem_usage = 0;
        self.group_checker.reset();
        self.mem_tracker.close();
        self.child.close()
    }

    fn schema(&self) -> &tidb_expr::schema::Schema {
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

/// Go `windowProcessor`: processing for the different kinds of windows.
pub(crate) trait WindowProcessor: Send {
    /// Go `consumeGroupRows`: updates the result for a window function using
    /// the input rows which belong to the same partition.
    fn consume_group_rows(
        &mut self,
        ctx: &AggFuncUpdateContext,
        rows: &mut &[Row<'_>],
    ) -> Result<(), ExecError>;
    /// Go `appendResult2Chunk`: appends the final results to chunk. It is
    /// called when there are no more rows in current partition.
    fn append_result_2_chunk(
        &mut self,
        ctx: &AggFuncUpdateContext,
        rows: &[Row<'_>],
        chk: &mut Chunk,
        remained: usize,
    ) -> Result<(), ExecError>;
    /// Go `resetPartialResult`: resets the partial result to the original
    /// state for a specific window function.
    fn reset_partial_result(&mut self);
}

/// Go `aggWindowProcessor`.
pub(crate) struct AggWindowProcessor {
    pub(crate) window_funcs: Vec<Box<dyn AggFunc>>,
    pub(crate) partial_results: Vec<PartialResult>,
    pub(crate) mem_tracker: Arc<WindowMemoryTracker>,
}

impl WindowProcessor for AggWindowProcessor {
    fn consume_group_rows(
        &mut self,
        ctx: &AggFuncUpdateContext,
        rows: &mut &[Row<'_>],
    ) -> Result<(), ExecError> {
        for (i, window_func) in self.window_funcs.iter().enumerate() {
            update_partial_result_and_track_memory(
                &self.mem_tracker,
                i,
                window_func.as_ref(),
                ctx,
                rows,
                &mut self.partial_results[i],
            )?;
        }
        *rows = &[];
        Ok(())
    }

    fn append_result_2_chunk(
        &mut self,
        ctx: &AggFuncUpdateContext,
        _rows: &[Row<'_>],
        chk: &mut Chunk,
        mut remained: usize,
    ) -> Result<(), ExecError> {
        while remained > 0 {
            for (i, window_func) in self.window_funcs.iter().enumerate() {
                window_func.append_final_result_2_chunk(ctx, &mut self.partial_results[i], chk)?;
            }
            remained -= 1;
        }
        Ok(())
    }

    fn reset_partial_result(&mut self) {
        reset_partial_results_and_release_memory(
            &self.mem_tracker,
            &self.window_funcs,
            &mut self.partial_results,
        );
    }
}

/// Go `rowFrameWindowProcessor`.
pub(crate) struct RowFrameWindowProcessor {
    pub(crate) window_funcs: Vec<Box<dyn AggFunc>>,
    pub(crate) partial_results: Vec<PartialResult>,
    pub(crate) mem_tracker: Arc<WindowMemoryTracker>,
    pub(crate) start: FrameBound,
    pub(crate) end: FrameBound,
    pub(crate) cur_row_idx: u64,
}

impl RowFrameWindowProcessor {
    fn get_start_offset(&self, num_rows: u64) -> u64 {
        if self.start.unbounded {
            return 0;
        }
        match self.start.bound_type {
            BoundType::Preceding => self.cur_row_idx.checked_sub(self.start.num).unwrap_or(0),
            BoundType::Following => {
                let offset = self.cur_row_idx.wrapping_add(self.start.num);
                if offset >= num_rows {
                    return num_rows;
                }
                offset
            }
            BoundType::CurrentRow => self.cur_row_idx,
        }
    }

    fn get_end_offset(&self, num_rows: u64) -> u64 {
        if self.end.unbounded {
            return num_rows;
        }
        match self.end.bound_type {
            BoundType::Preceding => {
                if self.cur_row_idx >= self.end.num {
                    return self.cur_row_idx - self.end.num + 1;
                }
                0
            }
            BoundType::Following => {
                let offset = self.cur_row_idx.wrapping_add(self.end.num);
                if offset >= num_rows {
                    return num_rows;
                }
                offset + 1
            }
            BoundType::CurrentRow => self.cur_row_idx + 1,
        }
    }
}

impl WindowProcessor for RowFrameWindowProcessor {
    fn consume_group_rows(
        &mut self,
        _ctx: &AggFuncUpdateContext,
        _rows: &mut &[Row<'_>],
    ) -> Result<(), ExecError> {
        Ok(())
    }

    fn append_result_2_chunk(
        &mut self,
        ctx: &AggFuncUpdateContext,
        rows: &[Row<'_>],
        chk: &mut Chunk,
        remained: usize,
    ) -> Result<(), ExecError> {
        let num_rows = rows.len() as u64;
        let window_funcs = std::mem::take(&mut self.window_funcs);
        let mut partial_results = std::mem::take(&mut self.partial_results);
        let mem_tracker = Arc::clone(&self.mem_tracker);
        let result = append_frame_results(
            &mem_tracker,
            &window_funcs,
            &mut partial_results,
            ctx,
            rows,
            chk,
            remained,
            |_| {
                let start = self.get_start_offset(num_rows);
                let end = self.get_end_offset(num_rows);
                self.cur_row_idx += 1;
                Ok((start, end))
            },
        );
        self.window_funcs = window_funcs;
        self.partial_results = partial_results;
        result
    }

    fn reset_partial_result(&mut self) {
        self.cur_row_idx = 0;
        reset_partial_results_and_release_memory(
            &self.mem_tracker,
            &self.window_funcs,
            &mut self.partial_results,
        );
    }
}

/// Go `rangeFrameWindowProcessor`.
pub(crate) struct RangeFrameWindowProcessor {
    pub(crate) window_funcs: Vec<Box<dyn AggFunc>>,
    pub(crate) partial_results: Vec<PartialResult>,
    pub(crate) mem_tracker: Arc<WindowMemoryTracker>,
    pub(crate) start: FrameBound,
    pub(crate) end: FrameBound,
    pub(crate) start_cmp: Vec<RangeComparison>,
    pub(crate) end_cmp: Vec<RangeComparison>,
    pub(crate) reuse_peer_bounds: bool,
    pub(crate) cur_row_idx: u64,
    pub(crate) last_start_offset: u64,
    pub(crate) last_end_offset: u64,
    pub(crate) order_by_cols: Vec<Column>,
    /// Go `expectedCmpResult`: decides if one value is included in the
    /// frame.
    pub(crate) expected_cmp_result: i64,
}

impl RangeFrameWindowProcessor {
    fn get_start_offset(
        &mut self,
        ctx: &AggFuncUpdateContext,
        rows: &[Row<'_>],
    ) -> Result<u64, ExecError> {
        if self.start.unbounded {
            return Ok(0);
        }
        if self.reuse_peer_bounds {
            // Input is ordered. The previous end is the first row of the
            // next peer group, so its start cannot precede the current row.
            if self.cur_row_idx >= self.last_end_offset {
                self.last_start_offset = self.cur_row_idx;
            }
            return Ok(self.last_start_offset);
        }
        let num_rows = rows.len() as u64;
        while self.last_start_offset < num_rows {
            let mut res = 0;
            for i in 0..self.order_by_cols.len() {
                res = self.start_cmp[i].compare(
                    ctx,
                    &self.start.compare_cols[i],
                    &self.start.calc_funcs[i],
                    index_row(rows, self.last_start_offset)?,
                    index_row(rows, self.cur_row_idx)?,
                )?;
                if res != 0 {
                    break;
                }
            }
            // For asc, break when the current value is greater or equal to the
            // calculated result; for desc, break when the current value is
            // less or equal to the calculated result.
            if res != self.expected_cmp_result {
                break;
            }
            self.last_start_offset += 1;
        }
        Ok(self.last_start_offset)
    }

    fn get_end_offset(
        &mut self,
        ctx: &AggFuncUpdateContext,
        rows: &[Row<'_>],
    ) -> Result<u64, ExecError> {
        let num_rows = rows.len() as u64;
        if self.end.unbounded {
            return Ok(num_rows);
        }
        if self.reuse_peer_bounds && self.cur_row_idx < self.last_end_offset {
            return Ok(self.last_end_offset);
        }
        while self.last_end_offset < num_rows {
            let mut res = 0;
            for i in 0..self.order_by_cols.len() {
                res = self.end_cmp[i].compare(
                    ctx,
                    &self.end.calc_funcs[i],
                    &self.end.compare_cols[i],
                    index_row(rows, self.cur_row_idx)?,
                    index_row(rows, self.last_end_offset)?,
                )?;
                if res != 0 {
                    break;
                }
            }
            // For asc, break when the calculated result is greater than the
            // current value; for desc, break when the calculated result is
            // less than the current value.
            if res == self.expected_cmp_result {
                break;
            }
            self.last_end_offset += 1;
        }
        Ok(self.last_end_offset)
    }
}

impl WindowProcessor for RangeFrameWindowProcessor {
    fn consume_group_rows(
        &mut self,
        _ctx: &AggFuncUpdateContext,
        _rows: &mut &[Row<'_>],
    ) -> Result<(), ExecError> {
        Ok(())
    }

    fn append_result_2_chunk(
        &mut self,
        ctx: &AggFuncUpdateContext,
        rows: &[Row<'_>],
        chk: &mut Chunk,
        remained: usize,
    ) -> Result<(), ExecError> {
        let window_funcs = std::mem::take(&mut self.window_funcs);
        let mut partial_results = std::mem::take(&mut self.partial_results);
        let mem_tracker = Arc::clone(&self.mem_tracker);
        let result = append_frame_results(
            &mem_tracker,
            &window_funcs,
            &mut partial_results,
            ctx,
            rows,
            chk,
            remained,
            |_| {
                let start = self.get_start_offset(ctx, rows)?;
                let end = self.get_end_offset(ctx, rows)?;
                self.cur_row_idx += 1;
                Ok((start, end))
            },
        );
        self.window_funcs = window_funcs;
        self.partial_results = partial_results;
        result
    }

    fn reset_partial_result(&mut self) {
        self.cur_row_idx = 0;
        self.last_start_offset = 0;
        self.last_end_offset = 0;
        reset_partial_results_and_release_memory(
            &self.mem_tracker,
            &self.window_funcs,
            &mut self.partial_results,
        );
    }
}

/// The shared body of Go's `rowFrameWindowProcessor.appendResult2Chunk` and
/// `rangeFrameWindowProcessor.appendResult2Chunk`; `next_frame` is each
/// one's `getStartOffset` / `getEndOffset` followed by `p.curRowIdx++`.
fn append_frame_results(
    mem_tracker: &WindowMemoryTracker,
    window_funcs: &[Box<dyn AggFunc>],
    partial_results: &mut [PartialResult],
    ctx: &AggFuncUpdateContext,
    rows: &[Row<'_>],
    chk: &mut Chunk,
    mut remained: usize,
    mut next_frame: impl FnMut(&[Row<'_>]) -> Result<(u64, u64), ExecError>,
) -> Result<(), ExecError> {
    let mut initialized_sliding_window = false;
    let (mut last_start, mut last_end) = (0_u64, 0_u64);
    let get_row = |u: u64| index_row(rows, u);
    while remained > 0 {
        let (start, end) = next_frame(rows)?;
        remained -= 1;
        let shift_start = start.wrapping_sub(last_start);
        let shift_end = end.wrapping_sub(last_end);
        if start >= end {
            for (i, window_func) in window_funcs.iter().enumerate() {
                if let Some(sliding) = window_func
                    .as_sliding_window()
                    .filter(|_| initialized_sliding_window)
                {
                    sliding.slide(
                        ctx,
                        &get_row,
                        last_start,
                        last_end,
                        shift_start,
                        shift_end,
                        &mut partial_results[i],
                    )?;
                }
                window_func.append_final_result_2_chunk(ctx, &mut partial_results[i], chk)?;
            }
            (last_start, last_end) = (start, end);
            continue;
        }

        for (i, window_func) in window_funcs.iter().enumerate() {
            let sliding = window_func.as_sliding_window();
            match sliding.filter(|_| initialized_sliding_window) {
                Some(sliding) => {
                    sliding.slide(
                        ctx,
                        &get_row,
                        last_start,
                        last_end,
                        shift_start,
                        shift_end,
                        &mut partial_results[i],
                    )?;
                }
                None => {
                    // For MinMaxSlidingWindowAggFuncs, it needs the absolute
                    // value of each start of window, to compare whether
                    // elements inside deque are out of current window.
                    if let Some(min_max) = window_func.as_max_min_sliding_window() {
                        // Store start inside MaxMinSlidingWindowAggFunc.windowInfo.
                        min_max.set_window_start(start);
                    }
                    let frame = &rows[start as usize..end as usize];
                    update_partial_result_and_track_memory(
                        mem_tracker,
                        i,
                        window_func.as_ref(),
                        ctx,
                        frame,
                        &mut partial_results[i],
                    )?;
                }
            }
            window_func.append_final_result_2_chunk(ctx, &mut partial_results[i], chk)?;
            if sliding.is_none() {
                reset_partial_result_and_release_memory(
                    mem_tracker,
                    i,
                    window_func.as_ref(),
                    &mut partial_results[i],
                );
            }
        }
        initialized_sliding_window = true;
        (last_start, last_end) = (start, end);
    }
    // Go f5cf8f63376: only the sliding functions still hold a partial result.
    for (i, window_func) in window_funcs.iter().enumerate() {
        if window_func.as_sliding_window().is_some() {
            reset_partial_result_and_release_memory(
                mem_tracker,
                i,
                window_func.as_ref(),
                &mut partial_results[i],
            );
        }
    }
    Ok(())
}
