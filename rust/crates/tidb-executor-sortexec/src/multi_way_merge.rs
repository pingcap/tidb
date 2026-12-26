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

//! Go `pkg/executor/sortexec/multi_way_merge.go`: the merge of sorted runs
//! that a sort and a TopN share.

use std::cmp::Ordering;

use tidb_datatype::Datum;
use tidb_exprctx::Columns;
use tidb_expression_aggregation::ByItems;

use crate::{less_row, ExecError};

/// Go `multiWayMergeSource`, one run of it.
pub(crate) trait MultiWayMergeSource {
    /// Go `next`: the sort key of the run's next unread row, `None` past the
    /// last one. The row stays in the run until the merge's caller takes it.
    fn next_key<C: Columns>(&mut self, by_items: &[ByItems], ctx: &C) -> Result<Option<Vec<Datum>>, ExecError>;
}

/// Go `rowWithPartition`, the row by its key.
struct RowWithPartition {
    key: Vec<Datum>,
    partition_id: usize,
}

/// Go `multiWayMerger`: the next row of each run in a min-heap. It is kept
/// when a result chunk fills, so that a later `Next` goes on from there.
#[derive(Default)]
pub(crate) struct MultiWayMerger {
    elements: Vec<RowWithPartition>,
    initialized: bool,
}

impl MultiWayMerger {
    /// Go `init`; nothing once done.
    pub(crate) fn init<S: MultiWayMergeSource, C: Columns>(
        &mut self,
        runs: &mut [S],
        by_items: &[ByItems],
        ctx: &C,
    ) -> Result<(), ExecError> {
        if self.initialized {
            return Ok(());
        }
        self.elements.clear();
        for (partition_id, run) in runs.iter_mut().enumerate() {
            if let Some(key) = run.next_key(by_items, ctx)? {
                self.elements.push(RowWithPartition { key, partition_id });
            }
        }
        heap_step(by_items, |less| tidb_goruntime::go_heap::init(&mut self.elements, less))?;
        self.initialized = true;
        Ok(())
    }

    /// The run that holds the smallest row left.
    pub(crate) fn first(&self) -> Option<usize> {
        self.elements.first().map(|element| element.partition_id)
    }

    /// Go `next` after its caller took the row of `run`, the [`Self::first`].
    pub(crate) fn advance<S: MultiWayMergeSource, C: Columns>(
        &mut self,
        run: &mut S,
        by_items: &[ByItems],
        ctx: &C,
    ) -> Result<(), ExecError> {
        match run.next_key(by_items, ctx)? {
            Some(key) => {
                self.elements[0].key = key;
                heap_step(by_items, |less| tidb_goruntime::go_heap::fix(&mut self.elements, 0, less))
            }
            None => heap_step(by_items, |less| {
                tidb_goruntime::go_heap::remove(&mut self.elements, 0, less);
            }),
        }
    }
}

/// Runs one heap operation under Go `Less`; the first comparison that fails
/// is its error.
fn heap_step(
    by_items: &[ByItems],
    step: impl FnOnce(&mut dyn FnMut(&RowWithPartition, &RowWithPartition) -> bool),
) -> Result<(), ExecError> {
    let mut failed = None;
    step(&mut |left, right| match less_row(by_items, &left.key, &right.key) {
        Ok(ordering) => ordering == Ordering::Less,
        Err(error) => {
            failed.get_or_insert(error);
            false
        }
    });
    failed.map_or(Ok(()), Err)
}
