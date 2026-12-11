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

//! Go `pkg/executor/windows/pipelined_window.go`: `PipelinedWindowExec` and
//! `OrderedWindowExec`.

use std::cell::Cell;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_chunk::row::Row;
use tidb_datatype::FieldType;
use tidb_driver_error::ExecError;
use tidb_executor_aggfuncs::agg_func::{AggFunc, PartialResult};
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_executor_internal_vecgroupchecker::VecGroupChecker;
use tidb_expr::column::Column;
use tidb_exprctx::Columns;
use tidb_planner_core_operator_logicalop::window::{BoundType, FrameBound};

use crate::range_compare::RangeComparison;
use crate::window::{
    copy_chk, go_runtime_error, reset_partial_result_and_release_memory,
    reset_partial_results_and_release_memory, update_partial_result_and_track_memory,
    WindowMemoryTracker,
};

/// Go `dataInfoSize`: a chunk pointer and two counters.
const DATA_INFO_SIZE: i64 = 24;

/// Live row positions and the child chunks that own them. Chunk indexes are
/// assigned in input order so dropping a prefix never renumbers the live rows.
#[derive(Default)]
pub(crate) struct RetainedRows {
    positions: VecDeque<(usize, usize)>,
    chunks: VecDeque<Arc<Chunk>>,
    first_chunk: usize,
}

impl RetainedRows {
    fn push(&mut self, chunk: &Arc<Chunk>, rows: Range<usize>) {
        if rows.is_empty() {
            return;
        }
        if self
            .chunks
            .back()
            .is_none_or(|last| !Arc::ptr_eq(last, chunk))
        {
            self.chunks.push_back(Arc::clone(chunk));
        }
        let chunk_index = self.first_chunk + self.chunks.len() - 1;
        self.positions.extend(rows.map(|row| (chunk_index, row)));
    }

    fn row(&self, (chunk, row): (usize, usize)) -> Row<'_> {
        self.chunks[chunk - self.first_chunk].get_row(row)
    }

    fn drop_prefix(&mut self, count: usize) {
        if count == 0 {
            return;
        }
        self.positions.drain(..count);
        let drop_chunks = self
            .positions
            .front()
            .map_or(self.chunks.len(), |(chunk, _)| chunk - self.first_chunk);
        if drop_chunks != 0 {
            self.chunks.drain(..drop_chunks);
            self.first_chunk += drop_chunks;
        }
    }
}

/// Go `dataInfo`.
pub(crate) struct DataInfo {
    chk: Chunk,
    remaining: u64,
    accumulated: u64,
}

/// Go `PipelinedWindowExec`: the executor for window functions.
pub struct PipelinedWindowExec<C: Columns> {
    pub(crate) meta: ExecutorMeta,
    pub(crate) ctx: C,
    pub(crate) child: Box<dyn Executor>,
    pub(crate) num_window_funcs: usize,
    pub(crate) window_funcs: Vec<Box<dyn AggFunc>>,
    pub(crate) partial_results: Vec<PartialResult>,
    pub(crate) start: FrameBound,
    pub(crate) end: FrameBound,
    pub(crate) start_cmp: Vec<RangeComparison>,
    pub(crate) end_cmp: Vec<RangeComparison>,
    pub(crate) group_checker: VecGroupChecker,

    /// Go `childResult`. Even if `remaining` is 0, `rows` might still
    /// reference rows in `data[0].chk` after it was returned to the upper
    /// executor, so `data_idx`, `accumulated` and `dropped` ensure a chunk is
    /// returned only once no row references it.
    pub(crate) child_result: Arc<Chunk>,
    pub(crate) data: VecDeque<DataInfo>,
    pub(crate) data_idx: usize,

    /// Go `done`: the child executor is drained or something unexpected
    /// happened.
    pub(crate) done: bool,
    pub(crate) accumulated: u64,
    pub(crate) dropped: u64,
    pub(crate) row_to_consume: u64,
    pub(crate) new_partition: bool,

    pub(crate) cur_row_idx: u64,
    /// Go `lastStartRow` / `lastEndRow`: the current frame range.
    pub(crate) last_start_row: u64,
    pub(crate) last_end_row: u64,
    pub(crate) staged_start_row: Cell<u64>,
    pub(crate) staged_end_row: Cell<u64>,
    pub(crate) row_start: u64,
    pub(crate) order_by_cols: Vec<Column>,
    /// Go `expectedCmpResult`: decides if one value is included in the
    /// frame.
    pub(crate) expected_cmp_result: i64,

    /// Go `rows`: the rows starting from `row_start`.
    pub(crate) rows: RetainedRows,
    pub(crate) row_cnt: u64,
    pub(crate) whole: bool,
    pub(crate) is_range_frame: bool,
    pub(crate) reuse_peer_bounds: bool,
    pub(crate) empty_frame: bool,
    pub(crate) initialized_sliding_window: bool,
    /// Go `dataMemUsage`.
    pub(crate) data_mem_usage: i64,
    /// Go `rowsMemUsage`.
    pub(crate) rows_mem_usage: i64,
    pub(crate) mem_tracker: Arc<WindowMemoryTracker>,
}

impl<C: Columns + 'static> PipelinedWindowExec<C> {
    /// Go `OpenSelf`: initializes the executor state without opening
    /// children.
    pub fn open_self(&mut self) {
        (
            self.done,
            self.new_partition,
            self.whole,
            self.initialized_sliding_window,
        ) = (false, false, false, false);
        (
            self.data_idx,
            self.cur_row_idx,
            self.dropped,
            self.row_to_consume,
            self.accumulated,
        ) = (0, 0, 0, 0, 0);
        (self.last_start_row, self.last_end_row) = (0, 0);
        self.staged_start_row.set(0);
        self.staged_end_row.set(0);
        (self.row_start, self.row_cnt) = (0, 0);
        self.rows = RetainedRows::default();
        self.data = VecDeque::new();
        (self.rows_mem_usage, self.data_mem_usage) = (0, 0);
        self.child_result = Arc::new(Chunk::new(&[], 0, 0));
        // A reopened executor starts from a fresh partition.
        self.empty_frame = false;
        self.group_checker.reset();
        reset_partial_results_and_release_memory(
            &self.mem_tracker,
            &self.window_funcs,
            &mut self.partial_results,
        );
    }

    fn first_result_chunk_not_ready(&self) -> bool {
        if !self.done && self.data.is_empty() {
            return true;
        }
        // A chunk can't be ready unless 1. all of the rows in the chunk are
        // filled, 2. `rows` doesn't contain rows in the chunk.
        self.data
            .front()
            .is_some_and(|data| data.remaining != 0 || data.accumulated > self.dropped)
    }

    fn get_rows_in_partition(&mut self) -> Result<(), ExecError> {
        self.new_partition = true;
        if self.rows.positions.is_empty() {
            // The first call is not a new partition.
            self.new_partition = false;
        }

        if self.group_checker.is_exhausted() {
            let drained = self.fetch_child()?;
            // A true new_partition with 0 row_to_consume says the data source
            // is drained.
            if drained {
                self.done = true;
                return Ok(());
            }
            let same_partition = self
                .group_checker
                .split_into_groups(&self.ctx, &self.child_result)?;
            if same_partition {
                // The only case where this is not a new partition.
                self.new_partition = false;
            }
        }
        let (begin, end) = self.group_checker.get_next_group();
        self.row_to_consume += (end - begin) as u64;
        let old_rows_cap = self.rows.positions.capacity();
        self.rows.push(&self.child_result, begin..end);
        if self.rows.positions.capacity() != old_rows_cap {
            let new_mem_usage = self.rows.positions.capacity() as i64
                * tidb_executor_aggfuncs::agg_func::DEF_ROW_SIZE;
            self.mem_tracker
                .consume(new_mem_usage - self.rows_mem_usage)?;
            self.rows_mem_usage = new_mem_usage;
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
        self.accumulated += num_rows as u64;
        // result_chk references the input columns in child_result. Charge
        // only the retained result chunk so shared column buffers are not
        // counted twice.
        let result_chk_mem_usage = result_chk.memory_usage();
        let old_data_cap = self.data.capacity();
        self.data.push_back(DataInfo {
            chk: result_chk,
            remaining: num_rows as u64,
            accumulated: self.accumulated,
        });
        self.mem_tracker.consume(result_chk_mem_usage)?;
        if self.data.capacity() != old_data_cap {
            let new_mem_usage = self.data.capacity() as i64 * DATA_INFO_SIZE;
            self.mem_tracker
                .consume(new_mem_usage - self.data_mem_usage)?;
            self.data_mem_usage = new_mem_usage;
        }

        self.child_result = Arc::new(child_result);
        Ok(false)
    }

    /// Go `finish`: a whole partition is consumed.
    fn finish(&mut self) {
        self.whole = true;
    }

    fn get_start(&self, native: &mut bool) -> Result<u64, ExecError> {
        if self.start.unbounded {
            return Ok(0);
        }
        if self.is_range_frame {
            if self.reuse_peer_bounds {
                return Ok(if self.cur_row_idx < self.last_end_row {
                    self.last_start_row
                } else {
                    self.cur_row_idx
                });
            }
            let mut start = self.last_start_row.max(self.staged_start_row.get());
            while start < self.row_cnt {
                let mut res = 0;
                for i in 0..self.order_by_cols.len() {
                    res = self.start_cmp[i].compare_tracked(
                        &self.ctx,
                        &self.start.compare_cols[i],
                        &self.start.calc_funcs[i],
                        self.get_row(start)?,
                        self.get_row(self.cur_row_idx)?,
                        native,
                    )?;
                    if res != 0 {
                        break;
                    }
                }
                // For asc, break when the calculated result is greater than
                // the current value; for desc, when it is less.
                if res != self.expected_cmp_result {
                    break;
                }
                start += 1;
            }
            self.staged_start_row.set(start);
            return Ok(start);
        }
        Ok(match self.start.bound_type {
            BoundType::Preceding => {
                if self.cur_row_idx > self.start.num {
                    self.cur_row_idx - self.start.num
                } else {
                    0
                }
            }
            BoundType::Following => self.cur_row_idx.wrapping_add(self.start.num),
            BoundType::CurrentRow => self.cur_row_idx,
        })
    }

    fn get_end(&self, native: &mut bool) -> Result<u64, ExecError> {
        if self.end.unbounded {
            return Ok(self.row_cnt);
        }
        if self.is_range_frame {
            if self.reuse_peer_bounds && self.cur_row_idx < self.last_end_row {
                return Ok(self.last_end_row);
            }
            let mut end = self.last_end_row.max(self.staged_end_row.get());
            while end < self.row_cnt {
                let mut res = 0;
                for i in 0..self.order_by_cols.len() {
                    res = self.end_cmp[i].compare_tracked(
                        &self.ctx,
                        &self.end.calc_funcs[i],
                        &self.end.compare_cols[i],
                        self.get_row(self.cur_row_idx)?,
                        self.get_row(end)?,
                        native,
                    )?;
                    if res != 0 {
                        break;
                    }
                }
                // For asc, break when the calculated result is greater than
                // the current value; for desc, when it is less.
                if res == self.expected_cmp_result {
                    break;
                }
                end += 1;
            }
            self.staged_end_row.set(end);
            return Ok(end);
        }
        Ok(match self.end.bound_type {
            BoundType::Preceding => {
                if self.cur_row_idx >= self.end.num {
                    self.cur_row_idx - self.end.num + 1
                } else {
                    0
                }
            }
            BoundType::Following => self.cur_row_idx.wrapping_add(self.end.num).wrapping_add(1),
            BoundType::CurrentRow => self.cur_row_idx + 1,
        })
    }

    fn get_row(&self, i: u64) -> Result<Row<'_>, ExecError> {
        get_row(&self.rows, self.row_start, i)
    }

    fn bounds_for_output(&self) -> Result<Option<(u64, u64)>, ExecError> {
        if self.cur_row_idx >= self.row_cnt {
            return Ok(None);
        }
        let mut native = true;
        let (start, end) = (self.get_start(&mut native)?, self.get_end(&mut native)?);
        if self.whole {
            return Ok(Some((start, end)));
        }
        if start >= self.row_cnt || end >= self.row_cnt {
            return Ok(None);
        }
        // A fallback expression may produce a warning. Preserve Go's second
        // evaluation whenever finding these bounds used the regular evaluator.
        if !native {
            return Ok(Some((
                self.get_start(&mut native)?,
                self.get_end(&mut native)?,
            )));
        }
        Ok(Some((start, end)))
    }

    /// Go `produce`: appends rows to `chk`, answering how many it appended.
    fn produce(&mut self, chk: &mut Chunk, mut remained: u64) -> Result<u64, ExecError> {
        let mut produced = 0;
        let mut row_cursors = None;
        while remained > 0 {
            let Some((mut start, mut end)) = self.bounds_for_output()? else {
                break;
            };
            if end > self.row_cnt {
                end = self.row_cnt;
            }
            if start >= self.row_cnt {
                start = self.row_cnt;
            }
            // A start at or past the end answers a default value, and resets
            // the frame to empty.
            if start >= end {
                for (i, wf) in self.window_funcs.iter().enumerate() {
                    if !self.empty_frame {
                        reset_partial_result_and_release_memory(
                            &self.mem_tracker,
                            i,
                            wf.as_ref(),
                            &mut self.partial_results[i],
                        );
                    }
                    wf.append_final_result_2_chunk(&self.ctx, &mut self.partial_results[i], chk)?;
                }
                if !self.empty_frame {
                    self.empty_frame = true;
                    self.initialized_sliding_window = false;
                }
            } else {
                self.empty_frame = false;
                let (rows, row_start) = (&self.rows, self.row_start);
                let get_row = |u: u64| get_row(rows, row_start, u);
                for (i, wf) in self.window_funcs.iter().enumerate() {
                    if self.last_start_row != start || self.last_end_row != end {
                        match wf
                            .as_sliding_window()
                            .filter(|_| self.initialized_sliding_window)
                        {
                            Some(sliding) => sliding.slide(
                                &self.ctx,
                                &get_row,
                                self.last_start_row,
                                self.last_end_row,
                                start.wrapping_sub(self.last_start_row),
                                end.wrapping_sub(self.last_end_row),
                                &mut self.partial_results[i],
                            )?,
                            None => {
                                // For MinMaxSlidingWindowAggFuncs, it needs the
                                // absolute value of each start of window, to
                                // compare whether elements inside deque are out
                                // of current window.
                                if let Some(min_max) = wf.as_max_min_sliding_window() {
                                    // Store start inside MaxMinSlidingWindowAggFunc.windowInfo.
                                    min_max.set_window_start(start);
                                }
                                reset_partial_result_and_release_memory(
                                    &self.mem_tracker,
                                    i,
                                    wf.as_ref(),
                                    &mut self.partial_results[i],
                                );
                                let range =
                                    frame_range(rows.positions.len(), row_start, start, end)?;
                                let singleton;
                                let frame = if range.len() == 1 {
                                    singleton = [rows.row(rows.positions[range.start])];
                                    &singleton[..]
                                } else {
                                    let cursors = row_cursors.get_or_insert_with(|| {
                                        rows.positions
                                            .iter()
                                            .map(|&position| rows.row(position))
                                            .collect::<Vec<_>>()
                                    });
                                    &cursors[range]
                                };
                                update_partial_result_and_track_memory(
                                    &self.mem_tracker,
                                    i,
                                    wf.as_ref(),
                                    &self.ctx,
                                    frame,
                                    &mut self.partial_results[i],
                                )?;
                            }
                        }
                    }
                    wf.append_final_result_2_chunk(&self.ctx, &mut self.partial_results[i], chk)?;
                }
                self.initialized_sliding_window = true;
            }
            self.cur_row_idx += 1;
            (self.last_start_row, self.last_end_row) = (start, end);

            produced += 1;
            remained -= 1;
        }
        let extend = self
            .cur_row_idx
            .min(self.last_end_row)
            .min(self.last_start_row);
        if extend > self.row_start {
            let num_drop = extend - self.row_start;
            self.dropped += num_drop;
            self.rows.drop_prefix(num_drop as usize);
            self.row_start = extend;
        }
        Ok(produced)
    }

    fn enough_to_produce(&self) -> Result<bool, ExecError> {
        if self.cur_row_idx >= self.row_cnt {
            return Ok(false);
        }
        if self.whole {
            return Ok(true);
        }
        let start = self.get_start(&mut true)?;
        let end = self.get_end(&mut true)?;
        Ok(end < self.row_cnt && start < self.row_cnt)
    }

    /// Go `reset`: resets the processor.
    fn reset(&mut self) {
        self.last_start_row = 0;
        self.last_end_row = 0;
        self.staged_start_row.set(0);
        self.staged_end_row.set(0);
        self.empty_frame = false;
        self.cur_row_idx = 0;
        self.whole = false;
        let num_drop = self.row_cnt - self.row_start;
        self.dropped += num_drop;
        self.rows.drop_prefix(num_drop as usize);
        self.row_start = 0;
        self.row_cnt = 0;
        self.initialized_sliding_window = false;
        reset_partial_results_and_release_memory(
            &self.mem_tracker,
            &self.window_funcs,
            &mut self.partial_results,
        );
    }
}

impl<C: Columns + Send + 'static> Executor for PipelinedWindowExec<C> {
    fn open(&mut self) -> Result<(), ExecError> {
        self.child.open()?;
        self.open_self();
        self.mem_tracker.open()
    }

    fn next(&mut self, chk: &mut Chunk) -> Result<(), ExecError> {
        chk.reset();

        while self.first_result_chunk_not_ready() {
            // Gather enough rows and consume them until able to produce. An
            // unbounded frame consumes the whole partition first.
            let mut enough = self.enough_to_produce()?;
            if !enough {
                if !self.done && self.row_to_consume == 0 {
                    self.get_rows_in_partition()?;
                }
                if self.done || self.new_partition {
                    self.finish();
                    // A continue leaves the rows unconsumed, so the next
                    // round consumes them instead of fetching more.
                    enough = self.enough_to_produce()?;
                    if enough {
                        continue;
                    }
                    self.new_partition = false;
                    self.reset();
                    if self.row_to_consume == 0 {
                        // No more data.
                        break;
                    }
                }
                self.row_cnt += self.row_to_consume;
                self.row_to_consume = 0;
            }

            // An unbounded ROWS end waits for the partition boundary. There
            // is no result to write yet and no RANGE expression to evaluate.
            if !self.whole && self.end.unbounded && !self.is_range_frame {
                continue;
            }
            // Ready to produce data.
            if self.data.len() > self.data_idx && self.data[self.data_idx].remaining != 0 {
                let remaining = self.data[self.data_idx].remaining;
                let mut out = std::mem::take(&mut self.data[self.data_idx].chk);
                let old_mem_usage = out.memory_usage();
                let produced = self.produce(&mut out, remaining);
                let grown = self.mem_tracker.consume(out.memory_usage() - old_mem_usage);
                self.data[self.data_idx].chk = out;
                grown?;
                let produced = produced?;
                self.data[self.data_idx].remaining -= produced;
                if self.data[self.data_idx].remaining == 0 {
                    self.data_idx += 1;
                }
            }
        }
        if let Some(mut data) = self.data.pop_front() {
            // The output chunk takes ownership of the referenced input
            // columns here. Stop charging them to Window before swapping.
            let _ = self.mem_tracker.consume(-data.chk.memory_usage());
            chk.swap_columns(&mut data.chk);
            self.data_idx -= 1;
            if self.data.is_empty() {
                self.data = VecDeque::new();
                let _ = self.mem_tracker.consume(-self.data_mem_usage);
                self.data_mem_usage = 0;
            }
        }
        Ok(())
    }

    fn close(&mut self) -> Result<(), ExecError> {
        self.child_result = Arc::new(Chunk::new(&[], 0, 0));
        self.data = VecDeque::new();
        self.rows = RetainedRows::default();
        (self.data_mem_usage, self.rows_mem_usage) = (0, 0);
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

/// Go `OrderedWindowExec`: executes windows whose input already satisfies
/// the required partition/order property.
pub struct OrderedWindowExec<C: Columns>(pub PipelinedWindowExec<C>);

impl<C: Columns + Send + 'static> Executor for OrderedWindowExec<C> {
    fn open(&mut self) -> Result<(), ExecError> {
        self.0.open()
    }

    fn next(&mut self, chk: &mut Chunk) -> Result<(), ExecError> {
        self.0.next(chk)
    }

    fn close(&mut self) -> Result<(), ExecError> {
        self.0.close()
    }

    fn schema(&self) -> &tidb_expr::schema::Schema {
        self.0.schema()
    }

    fn ret_field_types(&self) -> &[FieldType] {
        self.0.ret_field_types()
    }

    fn init_cap(&self) -> usize {
        self.0.init_cap()
    }

    fn max_chunk_size(&self) -> usize {
        self.0.max_chunk_size()
    }

    fn new_chunk(&self) -> Chunk {
        self.0.new_chunk()
    }
}

/// Go `getRow`: `e.rows[i-e.rowStart]`, a `uint64` subtraction that wraps,
/// whose out-of-range index is the runtime panic Go recovers.
fn get_row(rows: &RetainedRows, row_start: u64, i: u64) -> Result<Row<'_>, ExecError> {
    let index = i.wrapping_sub(row_start);
    usize::try_from(index)
        .ok()
        .and_then(|index| rows.positions.get(index).copied())
        .map(|position| rows.row(position))
        .ok_or_else(|| {
            go_runtime_error(format!(
                "index out of range [{index}] with length {}",
                rows.positions.len()
            ))
        })
}

/// Go `getRows`: `e.rows[start-e.rowStart : end-e.rowStart]`, whose bounds
/// wrap as `uint64` and fail as Go's slice expression does.
fn frame_range(
    len: usize,
    row_start: u64,
    start: u64,
    end: u64,
) -> Result<Range<usize>, ExecError> {
    let (low, high) = (start.wrapping_sub(row_start), end.wrapping_sub(row_start));
    let len = len as u64;
    if high > len {
        return Err(go_runtime_error(format!(
            "slice bounds out of range [:{high}] with capacity {len}"
        )));
    }
    if low > high {
        return Err(go_runtime_error(format!(
            "slice bounds out of range [{low}:{high}]"
        )));
    }
    Ok(low as usize..high as usize)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_datatype::FieldTypeCode;

    #[test]
    fn retains_each_input_chunk_until_its_last_live_row_is_dropped() {
        let make_chunk = |first, second| {
            let mut chunk =
                Chunk::new_chunk_with_capacity(&[FieldType::new(FieldTypeCode::LongLong)], 2);
            chunk.append_int64(0, first);
            chunk.append_int64(0, second);
            Arc::new(chunk)
        };
        let first = make_chunk(1, 2);
        let second = make_chunk(3, 4);
        let mut rows = RetainedRows::default();
        rows.push(&first, 0..2);
        rows.push(&second, 0..1);
        rows.push(&second, 1..2);
        assert_eq!(Arc::strong_count(&first), 2);
        assert_eq!(Arc::strong_count(&second), 2);

        rows.drop_prefix(1);
        assert_eq!(Arc::strong_count(&first), 2);
        assert_eq!(get_row(&rows, 1, 1).unwrap().get_int64(0), 2);
        rows.drop_prefix(2);
        assert_eq!(Arc::strong_count(&first), 1);
        assert_eq!(Arc::strong_count(&second), 2);
        assert_eq!(get_row(&rows, 3, 3).unwrap().get_int64(0), 4);
        rows.drop_prefix(1);
        assert_eq!(Arc::strong_count(&second), 1);
        assert!(rows.positions.is_empty());

        rows.push(&second, 1..2);
        assert_eq!(get_row(&rows, 0, 0).unwrap().get_int64(0), 4);
    }
}
