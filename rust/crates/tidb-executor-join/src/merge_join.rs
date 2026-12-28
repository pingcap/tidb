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

//! Go `pkg/executor/join/merge_join.go`: `MergeJoinExec`.

use std::cmp::Ordering;
use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_chunk::iterator::{ChunkIterator, Iterator4Chunk, LendingIterator, LendingMultiIterator};
use tidb_chunk::row::Row;
use tidb_chunk::row_container::{Iterator4RowContainer, RowContainer};
use tidb_datatype::FieldType;
use tidb_driver_error::ExecError;
use tidb_execdetails::runtime_stats::ExecutorRuntimeStatsSource;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_executor_internal_vecgroupchecker::VecGroupChecker;
use tidb_expr::builtin_compare::CompareFunc;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_exprctx::Columns;
use tidb_memory::{ArcAction, Tracker, LABEL_FOR_INNER_TABLE, LABEL_FOR_OUTER_TABLE};
use tidb_variable::mem_quota::StatementMemory;

use crate::joiner::{iterator_error, Joiner, NAAJType};

/// Go `MergeJoinExec`: joins two children that both deliver the join keys'
/// order, holding one group of equal inner keys at a time.
pub struct MergeJoinExec<C: Columns> {
    meta: ExecutorMeta,
    /// Go `Children`: left, then right.
    children: [Box<dyn Executor>; 2],
    ctx: C,
    memory: StatementMemory,
    vectorized: bool,
    compare_funcs: Vec<CompareFunc>,
    joiner: Box<dyn Joiner>,
    is_outer_join: bool,
    desc: bool,
    inner_table: MergeJoinTable,
    outer_table: MergeJoinTable,
    has_match: bool,
    has_null: bool,
    mem_tracker: Arc<Tracker>,
    disk_tracker: Arc<tidb_disk::Tracker>,
    /// Go `StmtCtx.RuntimeStatsColl` and the plan the stats register on.
    runtime_stats: Option<(Arc<dyn ExecutorRuntimeStatsSource>, i64)>,
}

/// What [`MergeJoinExec::new`] takes from the physical join.
pub struct MergeJoinBuild<C: Columns> {
    /// The join's executor metadata.
    pub meta: ExecutorMeta,
    /// The left child, then the right one.
    pub children: [Box<dyn Executor>; 2],
    /// Go `CompareFuncs`, one per pair of join keys.
    pub compare_funcs: Vec<CompareFunc>,
    /// Go `Joiner`.
    pub joiner: Box<dyn Joiner>,
    /// Go `IsOuterJoin`.
    pub is_outer_join: bool,
    /// Go `Desc`: whether both children run descending.
    pub desc: bool,
    /// Go `InnerTable`.
    pub inner_table: MergeJoinTable,
    /// Go `OuterTable`.
    pub outer_table: MergeJoinTable,
    /// The statement's evaluation context.
    pub ctx: C,
    /// The statement's memory.
    pub memory: StatementMemory,
    /// Go `EnableVectorizedExpression`.
    pub vectorized: bool,
    /// Where the join's runtime stats go, with its plan id.
    pub runtime_stats: Option<(Arc<dyn ExecutorRuntimeStatsSource>, i64)>,
}

/// Go `MergeJoinTable`: one side of the join and its current group of equal
/// keys.
pub struct MergeJoinTable {
    inited: bool,
    is_inner: bool,
    child_index: usize,
    join_keys: Vec<Expression>,
    filters: Vec<Expression>,
    /// The child has returned its last, empty chunk.
    executed: bool,
    /// The child's chunk, whose selection is the group's rows in it (Go
    /// `groupRowsSelected`).
    child_chunk: Chunk,
    /// The selection the child itself returned the chunk with, if any.
    child_sel: Option<Vec<usize>>,
    group_checker: VecGroupChecker,
    /// Go `groupRowsIter`, kept between calls as the number of rows before its
    /// `Current` and the number it iterates.
    group_position: usize,
    group_len: usize,
    /// The inner side's: the chunks of a group that outgrew the child's chunk.
    row_container: Option<RowContainer>,
    /// The row container's spill action, on the session's tracker while the
    /// join is open.
    spill_action: Option<ArcAction>,
    /// The outer side's: which rows of the child's chunk pass the filters.
    filters_selected: Vec<bool>,
    mem_tracker: Arc<Tracker>,
}

impl MergeJoinTable {
    /// Go `&MergeJoinTable{ChildIndex, JoinKeys, Filters}`.
    #[must_use]
    pub fn new(child_index: usize, join_keys: Vec<Expression>, filters: Vec<Expression>) -> Self {
        Self {
            inited: false,
            is_inner: false,
            child_index,
            join_keys,
            filters,
            executed: false,
            child_chunk: Chunk::default(),
            child_sel: None,
            group_checker: VecGroupChecker::new(Vec::new()),
            group_position: 0,
            group_len: 0,
            row_container: None,
            spill_action: None,
            filters_selected: Vec::new(),
            mem_tracker: Tracker::new(LABEL_FOR_OUTER_TABLE, -1),
        }
    }

    /// Go `init`.
    fn init(
        &mut self,
        child: &dyn Executor,
        memory: &StatementMemory,
        mem_tracker: &Arc<Tracker>,
        disk_tracker: &Arc<tidb_disk::Tracker>,
    ) -> Result<(), ExecError> {
        self.child_chunk = child.new_chunk();
        self.child_sel = None;
        self.executed = false;
        self.group_checker = VecGroupChecker::new(self.join_keys.clone());
        (self.group_position, self.group_len) = (0, 0);
        if self.is_inner {
            // Go sizes the container by the child chunk's capacity, which
            // would have the reads after a group's first chunk return 32 rows.
            let mut rows =
                RowContainer::new(child.ret_field_types(), child.max_chunk_size(), memory.spill_storage());
            rows.mem_tracker().attach_to(mem_tracker);
            rows.mem_tracker().set_label(LABEL_FOR_INNER_TABLE);
            rows.disk_tracker().attach_to(disk_tracker);
            rows.disk_tracker().set_label(LABEL_FOR_INNER_TABLE);
            if memory.tmp_storage_on_oom() {
                // Go takes `ActionSpillForTest` here, which differs by a wait
                // group for the asynchronous spill; this spill is synchronous.
                tidb_failpoint::inject(
                    "github.com/pingcap/tidb/pkg/executor/join/testMergeJoinRowContainerSpill",
                    |_| {},
                );
                let action: ArcAction = rows.action_spill();
                memory.session_tracker().fallback_old_and_set_new_action(Arc::clone(&action));
                self.spill_action = Some(action);
            }
            self.row_container = Some(rows);
            self.mem_tracker = Tracker::new(LABEL_FOR_INNER_TABLE, -1);
        } else {
            self.filters_selected = Vec::with_capacity(child.max_chunk_size());
            self.mem_tracker = Tracker::new(LABEL_FOR_OUTER_TABLE, -1);
        }
        self.mem_tracker.attach_to(mem_tracker);
        self.inited = true;
        self.mem_tracker.consume(self.child_chunk.memory_usage())?;
        Ok(())
    }

    /// Go `finish`.
    fn finish(&mut self, memory: &StatementMemory) -> Result<(), ExecError> {
        if !self.inited {
            return Ok(());
        }
        self.inited = false;
        self.mem_tracker.consume(-self.child_chunk.memory_usage())?;
        self.mem_tracker.detach();
        if let Some(mut rows) = self.row_container.take() {
            tidb_failpoint::inject(
                "github.com/pingcap/tidb/pkg/executor/join/testMergeJoinRowContainerSpill",
                |_| {},
            );
            rows.close();
        }
        if let Some(action) = self.spill_action.take() {
            memory.session_tracker().unbind_action_from_hard_limit(&action);
        }
        self.executed = false;
        self.child_chunk = Chunk::default();
        self.child_sel = None;
        self.filters_selected = Vec::new();
        (self.group_position, self.group_len) = (0, 0);
        Ok(())
    }

    /// Whether Go's `groupRowsIter` is at its end.
    fn group_consumed(&self) -> bool {
        self.group_position >= self.group_len
    }

    /// How many of the group's rows the child's chunk holds.
    fn child_group_len(&self) -> usize {
        self.child_chunk.sel().map_or(0, <[usize]>::len)
    }

    /// Go `groupRowsIter`.
    fn group_rows_iter(&self) -> LendingIterator<'_> {
        let child = LendingIterator::Chunk(Iterator4Chunk::new(&self.child_chunk));
        let mut rows = match &self.row_container {
            Some(rows) if rows.num_chunks() != 0 => {
                let stored = LendingIterator::RowContainer(Iterator4RowContainer::new(rows));
                if self.child_group_len() == 0 {
                    stored
                } else {
                    LendingIterator::Multi(LendingMultiIterator::new(vec![stored, child]))
                }
            }
            _ => child,
        };
        rows.seek(self.group_position);
        rows
    }

    /// Go `selectNextGroup`; whether the group has rows.
    fn select_next_group(&mut self) -> bool {
        let (begin, end) = self.group_checker.get_next_group();
        let mut selected = self.child_chunk.take_sel().unwrap_or_default();
        selected.clear();
        match &self.child_sel {
            Some(child_sel) => selected.extend_from_slice(&child_sel[begin..end]),
            None => selected.extend(begin..end),
        }
        if self.is_inner && self.has_null_in_join_key(self.child_chunk.get_row(selected[0])) {
            selected.clear();
        }
        let has_rows = !selected.is_empty();
        self.child_chunk.set_sel(Some(selected));
        has_rows
    }

    /// Go `fetchNextChunk`.
    fn fetch_next_chunk(
        &mut self,
        child: &mut dyn Executor,
        memory: &StatementMemory,
    ) -> Result<(), ExecError> {
        let old_mem_usage = self.child_chunk.memory_usage();
        let result = child.next(&mut self.child_chunk);
        self.mem_tracker.consume(self.child_chunk.memory_usage() - old_mem_usage)?;
        result?;
        memory.check()?;
        self.executed = self.child_chunk.num_rows() == 0;
        Ok(())
    }

    /// Go `groupChecker.SplitIntoGroups(childChunk)`; whether the first group
    /// continues the one before.
    fn split_into_groups(&mut self, ctx: &impl Columns) -> Result<bool, ExecError> {
        let same_as_prev = self.group_checker.split_into_groups(ctx, &self.child_chunk)?;
        self.child_sel = self.child_chunk.take_sel();
        Ok(same_as_prev)
    }

    /// Go `fetchNextInnerGroup`.
    fn fetch_next_inner_group(
        &mut self,
        child: &mut dyn Executor,
        ctx: &impl Columns,
        memory: &StatementMemory,
    ) -> Result<(), ExecError> {
        (self.group_position, self.group_len) = (0, 0);
        let rows = self.row_container.as_mut().expect("an open inner table has a row container");
        if rows.num_chunks() != 0 || rows.already_spilled() {
            rows.reset();
        }
        let mut has_rows = false;
        while !has_rows {
            if self.executed && self.group_checker.is_exhausted() {
                return Ok(());
            }
            // Rows with a NULL join key are skipped by `select_next_group`.
            while !has_rows && !self.group_checker.is_exhausted() {
                has_rows = self.select_next_group();
            }
            // All the rows with the same join keys belong to one group.
            while !self.executed && self.group_checker.is_exhausted() {
                if has_rows {
                    self.hand_over_child_chunk()?;
                }
                self.fetch_next_chunk(child, memory)?;
                if self.executed {
                    break;
                }
                if self.split_into_groups(ctx)? && has_rows {
                    self.select_next_group();
                }
            }
        }
        let stored = self.row_container.as_ref().map_or(0, RowContainer::num_row);
        self.group_len = stored + self.child_group_len();
        Ok(())
    }

    /// The group goes on after the child's chunk: Go "hand over the management
    /// of childChunk to t.RowContainer".
    fn hand_over_child_chunk(&mut self) -> Result<(), ExecError> {
        let rows = self.row_container.as_mut().expect("an open inner table has a row container");
        let chunk = std::mem::take(&mut self.child_chunk);
        let mem_usage = chunk.memory_usage();
        rows.add(chunk).map_err(|error| ExecError::SpillFailed(error.to_string()))?;
        self.mem_tracker.consume(-mem_usage)?;
        self.child_chunk = rows.alloc_chunk();
        self.mem_tracker.consume(self.child_chunk.memory_usage())?;
        Ok(())
    }

    /// Go `fetchNextOuterGroup`. `required_rows` is what an outer join without
    /// outer filters asks its child for: each outer row yields one at least.
    fn fetch_next_outer_group(
        &mut self,
        child: &mut dyn Executor,
        ctx: &impl Columns,
        memory: &StatementMemory,
        vectorized: bool,
        required_rows: Option<(usize, usize)>,
    ) -> Result<(), ExecError> {
        if self.group_checker.is_exhausted() {
            if self.executed {
                return Ok(());
            }
            if let (Some((required_rows, max_chunk_size)), true) = (required_rows, self.filters.is_empty()) {
                self.child_chunk.set_required_rows(required_rows as isize, max_chunk_size);
            }
            self.fetch_next_chunk(child, memory)?;
            if self.executed {
                return Ok(());
            }
            self.filters_selected = tidb_expr::evaluator::vectorized_filter_in_place(
                ctx,
                vectorized,
                &self.filters,
                &mut self.child_chunk,
                std::mem::take(&mut self.filters_selected),
            )?;
            self.split_into_groups(ctx)?;
        }
        self.select_next_group();
        self.group_position = 0;
        self.group_len = self.child_group_len();
        Ok(())
    }

    /// Go `hasNullInJoinKey`.
    fn has_null_in_join_key(&self, row: Row<'_>) -> bool {
        self.join_keys.iter().any(|key| match key {
            Expression::Column(column) => row.is_null(column.index as usize),
            _ => false,
        })
    }
}

impl<C: Columns + Clone + Send + Sync + 'static> MergeJoinExec<C> {
    /// Go `buildMergeJoin`'s `&MergeJoinExec{…}`.
    #[must_use]
    pub fn new(build: MergeJoinBuild<C>) -> Self {
        let MergeJoinBuild {
            meta,
            children,
            compare_funcs,
            joiner,
            is_outer_join,
            desc,
            mut inner_table,
            outer_table,
            ctx,
            memory,
            vectorized,
            runtime_stats,
        } = build;
        inner_table.is_inner = true;
        Self {
            mem_tracker: memory.operator_tracker(meta.id()),
            disk_tracker: memory.operator_disk_tracker(meta.id()),
            meta,
            children,
            ctx,
            memory,
            vectorized,
            compare_funcs,
            joiner,
            is_outer_join,
            desc,
            inner_table,
            outer_table,
            has_match: false,
            has_null: false,
            runtime_stats,
        }
    }

    /// Go `compare`.
    fn compare(&self, outer_row: Row<'_>, inner_row: Row<'_>) -> Result<Ordering, ExecError> {
        let keys = self.outer_table.join_keys.iter().zip(&self.inner_table.join_keys);
        for (compare_func, (outer_key, inner_key)) in self.compare_funcs.iter().zip(keys) {
            let (order, _) = compare_func.compare(&self.ctx, outer_key, inner_key, outer_row, inner_row)?;
            if order != Ordering::Equal {
                return Ok(order);
            }
        }
        Ok(Ordering::Equal)
    }

    /// Go `Next`'s loop body once both groups are read: compares the groups'
    /// keys, and skips the inner group, misses the outer one, or joins them.
    fn join_groups(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        let mut outer_rows = Iterator4Chunk::new(&self.outer_table.child_chunk);
        outer_rows.seek(self.outer_table.group_position);
        let mut inner_rows = self.inner_table.group_rows_iter();
        // An exhausted inner side comes after every outer row.
        let mut order = if self.desc { Ordering::Greater } else { Ordering::Less };
        if let (Some(outer_row), Some(inner_row)) = (outer_rows.current(), inner_rows.current()) {
            order = self.compare(outer_row, inner_row)?;
        }
        iterator_error(&inner_rows)?;
        match if self.desc { order.reverse() } else { order } {
            // The inner group falls behind.
            Ordering::Greater => inner_rows.reach_end(),
            // The outer group falls behind.
            Ordering::Less => {
                while let (Some(row), false) = (outer_rows.current(), req.is_full()) {
                    self.joiner.on_miss_match(false, row, req);
                    outer_rows.next_row();
                }
            }
            Ordering::Equal => {
                while let (Some(row), false) = (outer_rows.current(), req.is_full()) {
                    if !self.outer_table.filters_selected[row.idx()] {
                        self.joiner.on_miss_match(false, row, req);
                        outer_rows.next_row();
                        continue;
                    }
                    // The inner rows may not all fit in one result chunk.
                    while inner_rows.current().is_some() && !req.is_full() {
                        let (matched, is_null) =
                            self.joiner.try_to_match_inners(row, &mut inner_rows, req, NAAJType::Unknown)?;
                        self.has_match |= matched;
                        self.has_null |= is_null;
                    }
                    if inner_rows.current().is_some() {
                        break;
                    }
                    if !self.has_match {
                        self.joiner.on_miss_match(self.has_null, row, req);
                    }
                    (self.has_match, self.has_null) = (false, false);
                    inner_rows.begin();
                    iterator_error(&inner_rows)?;
                    outer_rows.next_row();
                }
            }
        }
        let positions = (outer_rows.position(), inner_rows.position());
        (self.outer_table.group_position, self.inner_table.group_position) = positions;
        Ok(())
    }

    /// The chunks the inner group moved to its row container.
    #[cfg(test)]
    fn inner_container_chunks(&self) -> usize {
        self.inner_table.row_container.as_ref().map_or(0, RowContainer::num_chunks)
    }
}

impl<C: Columns + Clone + Send + Sync + 'static> Executor for MergeJoinExec<C> {
    /// Go `Open`.
    fn open(&mut self) -> Result<(), ExecError> {
        self.joiner.reset_joined_rows(self.runtime_stats.is_some());
        for child in &mut self.children {
            child.open()?;
        }
        (self.has_match, self.has_null) = (false, false);
        self.inner_table.init(
            &*self.children[self.inner_table.child_index],
            &self.memory,
            &self.mem_tracker,
            &self.disk_tracker,
        )?;
        self.outer_table.init(
            &*self.children[self.outer_table.child_index],
            &self.memory,
            &self.mem_tracker,
            &self.disk_tracker,
        )?;
        Ok(self.memory.check()?)
    }

    /// Go `Next`. The inner group collects all rows of one key across chunks;
    /// the outer group covers those of one chunk, so one key may take several.
    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        req.reset();
        while !req.is_full() {
            tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/join/ConsumeRandomPanic");
            if self.inner_table.group_consumed() {
                let child = &mut *self.children[self.inner_table.child_index];
                self.inner_table.fetch_next_inner_group(child, &self.ctx, &self.memory)?;
            }
            if self.outer_table.group_consumed() {
                // It is hard to estimate the selectivity of a filter or an
                // inner join, so only an outer join without filters passes the
                // required rows down.
                let required_rows = self
                    .is_outer_join
                    .then(|| (req.required_rows() - req.num_rows(), self.meta.max_chunk_size()));
                let child = &mut *self.children[self.outer_table.child_index];
                self.outer_table.fetch_next_outer_group(
                    child,
                    &self.ctx,
                    &self.memory,
                    self.vectorized,
                    required_rows,
                )?;
                if self.outer_table.executed {
                    return Ok(());
                }
            }
            self.join_groups(req)?;
        }
        Ok(())
    }

    /// Go `Close`.
    fn close(&mut self) -> Result<(), ExecError> {
        let mut closed = self
            .inner_table
            .finish(&self.memory)
            .and_then(|()| self.outer_table.finish(&self.memory));
        for child in &mut self.children {
            let child_closed = child.close();
            closed = closed.and(child_closed);
        }
        if let Some((stats, plan_id)) = &self.runtime_stats {
            self.joiner.register_joined_rows(Some(stats.as_ref()), *plan_id);
        }
        closed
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

#[cfg(test)]
#[path = "merge_join_tests.rs"]
pub(crate) mod tests;
