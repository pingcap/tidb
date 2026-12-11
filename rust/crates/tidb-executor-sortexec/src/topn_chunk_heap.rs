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

//! Go `pkg/executor/sortexec`, covering `topn_chunk_heap.go` -- the BOUNDED
//! max-heap a `TopN` keeps its survivors in, plus the Go stdlib
//! `container/heap` sift rules both this file and `multi_way_merge.go` import.
//!
//! This crate ports `pkg/executor/sortexec` in pieces. COVERED here:
//! `topn_chunk_heap.go`. Covered elsewhere: `sort.go` -> [`crate`],
//! `sort_util.go` -> [`tidb_driver_error::panic_recovery`], `sort_partition.go` ->
//! [`crate::sort_partition`], `topn.go` -> [`crate::topn`], `topn_spill.go` ->
//! [`crate::topn_spill`], `parallel_sort_worker.go`,
//! `parallel_sort_spill_helper.go` and `sort_spill.go`'s parallel action ->
//! [`crate::parallel_sort`], `sort_spill.go`'s partition action ->
//! [`crate::sort_partition`], `topn_worker.go` -> [`crate::topn`]'s spill
//! workers. Sort and TopN own their active result heaps.
//!
//! [`TopNChunkHeap`] is the row store AND the heap over it, exactly as Go's
//! `topNChunkHeap` is: rows land in a chunk list, `rowPtrs` index them, and the
//! heap orders the pointers by [`ByItems`] with the MAX at the root, so the
//! worst retained row is the one a new row is measured against.
//!
//! SOLE IMPLEMENTATION. [`crate::topn::TopNExec`] once carried its own
//! executor-fused copy of this store and these sift rules; it was folded onto
//! this type and now holds a [`TopNChunkHeap`] field, so `topn.rs` keeps only
//! what `topn.go` keeps (the phase order, the compaction trigger, the memory
//! accounting, the spill segmentation, the merge). The spill path that
//! motivated the fused copy reads [`TopNChunkHeap::chunks`] and
//! [`TopNChunkHeap::row_ptrs`] straight into
//! [`crate::topn_spill::SpilledRun::write`] rather than keeping a second store.
//! `TopNExec`'s suite -- including its recorded probe of Go's own
//! `container/heap` -- therefore now pins `tidb_goruntime::go_heap`, unchanged.
//!
//! Why the sift rules are ported rather than delegated to [`std::collections::BinaryHeap`]:
//! [`TopNChunkHeap::greater_row`] returns FALSE for equal keys, so a tie never
//! evicts the incumbent, and WHICH of several tied rows survives at the `count`
//! boundary depends on the heap's exact shape. Reproducing Go's `down`/`up`
//! makes a query with ties at the boundary return the rows Go returns.
//!
//! NARROWINGS, by name:
//!
//! * `memTracker` is NOT a field here. Go attaches the chunk list's own tracker
//!   to the TopN's; this port has the heap report [`TopNChunkHeap::memory_usage`]
//!   and lets [`crate::topn::TopNExec`] replace the tracked total, which is the
//!   only place the total moves and so cannot drift. `doCompaction`'s
//!   `ReplaceChild` bookkeeping disappears with it.
//! * `init` takes the CHILD's field types, `initCap`, and `maxChunkSize`
//!   directly instead of a `*TopNExec` to read them off. Go's comment explains
//!   the values must come from the child (inline projection changes the TopN's
//!   own schema); the port passes exactly those values.
//! * Keys are the chunk cells, as Go's: a TopN's by-items are plain child
//!   columns (the executor rejects any other expression, like Go's
//!   `buildKeyColumns`), so `keyColumnsCompare` compares the stored rows'
//!   cells through `chunk.GetCompareFunc`, and a constant by-item never
//!   orders.
//! * `TestKillSignalInTopN` is a Go test helper exported from the production
//!   file so an external test package can reach unexported fields; its test is
//!   `crate::topn`'s `test_kill_signal_in_topn`.

use std::cmp::Ordering;
use tidb_goruntime::go_heap;

use tidb_chunk::chunk::Chunk;
use tidb_chunk::column::RawCells;
use tidb_chunk::compare::ColumnCompareFunc;
use tidb_chunk::list::ROW_PTR_SIZE;
use tidb_chunk::row::Row;
use tidb_chunk::ColumnRead;
use tidb_datatype::{FieldType, FieldTypeCode};

use crate::{compare_rows, compile_compare_funcs};
use tidb_driver_error::ExecError;
use tidb_expr::expression::Expression;
use tidb_expression_aggregation::ByItems;

/// Go `chunk.RowPtr`: `(chunk index, row index)` into the heap's row store.
pub type RowPtr = (usize, usize);

/// Go compiles column indices and comparators when the executor is opened.
struct SortColumn {
    index: usize,
    compare: ColumnCompareFunc,
    desc: bool,
    integer_sign_bit: Option<u64>,
}

enum RowOrder {
    Columns(Vec<SortColumn>),
    Expressions {
        items: Vec<ByItems>,
        compare_funcs: Vec<Option<ColumnCompareFunc>>,
    },
}

impl RowOrder {
    fn new(items: Vec<ByItems>) -> Self {
        let compare_funcs = compile_compare_funcs(&items);
        let column_index = |item: &ByItems| usize::try_from(item.expr.as_column()?.index).ok();
        if items.iter().zip(&compare_funcs).all(|(item, compare)| {
            matches!(item.expr, Expression::Constant(_))
                || (compare.is_some() && column_index(item).is_some())
        }) {
            let keys = items
                .iter()
                .zip(compare_funcs)
                .filter_map(|(item, compare)| {
                    Some(SortColumn {
                        index: column_index(item)?,
                        compare: compare?,
                        desc: item.desc,
                        integer_sign_bit: item.expr.as_column()?.get_static_type().and_then(
                            |field| match field.code() {
                                FieldTypeCode::Tiny
                                | FieldTypeCode::Short
                                | FieldTypeCode::Int24
                                | FieldTypeCode::Long
                                | FieldTypeCode::LongLong
                                | FieldTypeCode::Year => {
                                    Some(if field.is_unsigned() { 0 } else { 1 << 63 })
                                }
                                _ => None,
                            },
                        ),
                    })
                })
                .collect();
            Self::Columns(keys)
        } else {
            Self::Expressions {
                items,
                compare_funcs,
            }
        }
    }

    fn compare(&self, left: Row<'_>, right: Row<'_>) -> Result<Ordering, ExecError> {
        match self {
            Self::Columns(keys) => {
                for key in keys {
                    if key.index >= left.len() || key.index >= right.len() {
                        return Err(tidb_exprctx::EvalError::Unsupported(
                            "column index is outside the input row",
                        )
                        .into());
                    }
                    let left_column = left
                        .chunk()
                        .expect("a non-empty row has a chunk")
                        .column(key.index);
                    let right_column = right
                        .chunk()
                        .expect("a non-empty row has a chunk")
                        .column(key.index);
                    let cmp = (key.compare)(&left_column, left.idx(), &right_column, right.idx());
                    if cmp != Ordering::Equal {
                        return Ok(if key.desc { cmp.reverse() } else { cmp });
                    }
                }
                Ok(Ordering::Equal)
            }
            Self::Expressions {
                items,
                compare_funcs,
            } => compare_rows(
                items,
                compare_funcs,
                &tidb_exprctx::context::NoColumns,
                left,
                right,
            ),
        }
    }

    // Hold column reads for the bulk operation just as SortPartition does.
    // Checking column indices up front lets this comparator sort the pointers
    // directly. The fallback still preserves the original pointers on error.
    fn bind<'a>(
        &'a self,
        chunks: &'a [Chunk],
        retained: usize,
    ) -> Option<Vec<BoundSortColumn<'a>>> {
        let Self::Columns(keys) = self else {
            return None;
        };
        if retained < 32 || chunks.iter().any(|chunk| chunk.sel().is_some()) {
            // Small inputs need little comparison work. The row comparator
            // also resolves logical row indices through chunk selections.
            return None;
        }

        let stored: usize = chunks.iter().map(Chunk::num_rows).sum();
        let integer_keys = keys
            .iter()
            .filter(|key| key.integer_sign_bit.is_some())
            .count();
        // Limit the temporary ranks to 1 MiB and skip them when most stored
        // rows have been evicted from the heap.
        let pack_integers = retained >= 128
            && stored <= retained.saturating_mul(2)
            && stored.saturating_mul(integer_keys) <= 65_536;

        keys.iter()
            .map(|key| {
                if chunks.iter().any(|chunk| key.index >= chunk.num_cols()) {
                    return None;
                }
                let columns: Vec<_> = chunks
                    .iter()
                    .map(|chunk| chunk.try_column(key.index))
                    .collect::<Option<_>>()?;
                if let Some(sign_bit) = key.integer_sign_bit.filter(|_| pack_integers) {
                    if columns.iter().zip(chunks).all(|(column, chunk)| {
                        column.rows() >= chunk.num_rows()
                            && column.is_fixed()
                            && (column.rows() == 0 || column.get_raw_length(0) == 8)
                    }) {
                        let values = columns
                            .iter()
                            .zip(chunks)
                            .map(|(column, chunk)| {
                                let cells = column.raw_cells();
                                (0..chunk.num_rows())
                                    .map(|row| integer_rank(&cells, row, sign_bit, key.desc))
                                    .collect()
                            })
                            .collect();
                        return Some(BoundSortColumn::Integer(values));
                    }
                }
                Some(BoundSortColumn::Borrowed { key, columns })
            })
            .collect()
    }
}

// The extra bit preserves every u64 value and gives NULL its own rank.
#[inline]
fn integer_rank(cells: &RawCells<'_>, row: usize, sign_bit: u64, desc: bool) -> u128 {
    let rank = if cells.is_null(row) {
        0
    } else {
        let bytes = cells.get(row).try_into().expect("integer chunk cell");
        u128::from(u64::from_ne_bytes(bytes) ^ sign_bit) + 1
    };
    if desc {
        !rank
    } else {
        rank
    }
}

#[derive(Clone, Copy)]
struct IntegerKey {
    index: usize,
    sign_bit: u64,
    desc: bool,
}

impl IntegerKey {
    fn new(key: &SortColumn) -> Option<Self> {
        Some(Self {
            index: key.index,
            sign_bit: key.integer_sign_bit?,
            desc: key.desc,
        })
    }

    fn column(self, chunk: &Chunk) -> Option<ColumnRead<'_>> {
        if self.index >= chunk.num_cols() {
            return None;
        }
        let column = chunk.try_column(self.index)?;
        (column.is_fixed() && column.rows() > 0 && column.get_raw_length(0) == 8).then_some(column)
    }
}

enum BoundSortColumn<'a> {
    Integer(Vec<Vec<u128>>),
    Borrowed {
        key: &'a SortColumn,
        columns: Vec<ColumnRead<'a>>,
    },
}

fn compare_bound_rows(keys: &[BoundSortColumn<'_>], left: RowPtr, right: RowPtr) -> Ordering {
    for key in keys {
        let cmp = match key {
            BoundSortColumn::Integer(values) => {
                values[left.0][left.1].cmp(&values[right.0][right.1])
            }
            BoundSortColumn::Borrowed { key, columns } => {
                let cmp = (key.compare)(&columns[left.0], left.1, &columns[right.0], right.1);
                if key.desc {
                    cmp.reverse()
                } else {
                    cmp
                }
            }
        };
        if cmp != Ordering::Equal {
            return cmp;
        }
    }
    Ordering::Equal
}

/// Go `topNChunkHeap`: the retained rows of a `TopN` and the max-heap over
/// them.
pub struct TopNChunkHeap {
    row_order: RowOrder,
    /// The CHILD's output types -- see the module narrowings for why they are
    /// not the TopN's own.
    field_types: Vec<FieldType>,
    init_cap: usize,
    max_chunk_size: usize,
    /// Go `rowChunks`: the chunk list holding row values.
    row_chunks: Vec<Chunk>,
    /// Go chunk.List's last chunk is appendable only while not consumed.
    /// Whole chunks accepted by Add may contain aliased output columns.
    appendable_tail: bool,
    /// Go `rowPtrs`.
    row_ptrs: Vec<RowPtr>,
    /// The pointer bytes Go's heap has charged its tracker: `initPtrs` adds
    /// `RowPtrSize` per stored row, `doCompaction` the change in count and
    /// `clear` takes the retained ones back.
    row_ptr_bytes: i64,
    /// Go `isInitialized`.
    is_initialized: bool,
    /// Go `isRowPtrsInit`.
    is_row_ptrs_init: bool,
    /// Go `totalLimit` = `Limit.Offset + Limit.Count`.
    total_limit: u64,
    /// Go `idx`: the emit cursor, seeded with `Limit.Offset`.
    idx: usize,
    /// The first comparison error a sift or a sort saw. Go's `keyCmpFuncs`
    /// reject unorderable key types up front, so an error here likewise
    /// invalidates the whole result and the executor returns it from `Next`.
    cmp_err: Option<ExecError>,
}

impl Default for TopNChunkHeap {
    fn default() -> Self {
        TopNChunkHeap::new()
    }
}

impl TopNChunkHeap {
    /// Go's zero value `&topNChunkHeap{}`, before `init`.
    #[must_use]
    pub fn new() -> Self {
        TopNChunkHeap {
            row_order: RowOrder::Columns(Vec::new()),
            field_types: Vec::new(),
            init_cap: 0,
            max_chunk_size: 0,
            row_chunks: Vec::new(),
            appendable_tail: false,
            row_ptrs: Vec::new(),
            row_ptr_bytes: 0,
            is_initialized: false,
            is_row_ptrs_init: false,
            total_limit: 0,
            idx: 0,
            cmp_err: None,
        }
    }

    /// Go `init`: binds the comparison, the child-shaped chunk list, the bound,
    /// and the emit cursor.
    pub fn init(
        &mut self,
        by_items: Vec<ByItems>,
        field_types: Vec<FieldType>,
        init_cap: usize,
        max_chunk_size: usize,
        total_limit: u64,
        idx: usize,
    ) {
        self.row_order = RowOrder::new(by_items);
        self.field_types = field_types;
        self.init_cap = init_cap;
        self.max_chunk_size = max_chunk_size;
        self.total_limit = total_limit;
        self.idx = idx;
        self.is_initialized = true;
    }

    /// Go `isInitialized`.
    #[must_use]
    pub fn is_initialized(&self) -> bool {
        self.is_initialized
    }

    /// Go `isRowPtrsInit`.
    #[must_use]
    pub fn is_row_ptrs_init(&self) -> bool {
        self.is_row_ptrs_init
    }

    /// Go `totalLimit`.
    #[must_use]
    pub fn total_limit(&self) -> u64 {
        self.total_limit
    }

    /// Go `initPtrs`/`initPtrsImpl`: charges `RowPtrSize` per stored row, then
    /// one pointer per stored row, in store order.
    pub fn init_ptrs(&mut self) {
        self.row_ptr_bytes += (ROW_PTR_SIZE * self.stored_len()) as i64;
        self.row_ptrs = (0..self.row_chunks.len())
            .flat_map(|c| (0..self.row_chunks[c].num_rows()).map(move |r| (c, r)))
            .collect();
        self.is_row_ptrs_init = true;
    }

    /// Go `clear`: drops every stored row and un-initializes the heap.
    pub fn clear(&mut self) {
        self.row_chunks.clear();
        self.appendable_tail = false;
        self.row_ptr_bytes -= (ROW_PTR_SIZE * self.row_ptrs.len()) as i64;
        self.row_ptrs.clear();
        self.is_row_ptrs_init = false;
        self.is_initialized = false;
        self.idx = 0;
    }

    /// Go `chunk.List.Add`: takes a whole chunk into the store.
    pub fn add_chunk(&mut self, chunk: Chunk) {
        self.row_chunks.push(chunk);
        self.appendable_tail = false;
    }

    /// Go `chunk.List.AppendRow`: appends into the last chunk while it has
    /// capacity, else allocates one, and returns the row's pointer.
    pub fn append_row(&mut self, row: Row<'_>) -> RowPtr {
        let need_new = match self.row_chunks.last() {
            None => true,
            Some(last) => !self.appendable_tail || last.num_rows() >= last.capacity(),
        };
        if need_new {
            self.row_chunks.push(Chunk::new(
                &self.field_types,
                self.init_cap,
                self.max_chunk_size,
            ));
            self.appendable_tail = true;
        }
        let chk_idx = self.row_chunks.len() - 1;
        let row_idx = self.row_chunks[chk_idx].num_rows();
        self.row_chunks[chk_idx].append_row(row);
        (chk_idx, row_idx)
    }

    /// Go `chunk.List.Len`: how many rows the store holds, retained or not.
    #[must_use]
    pub fn stored_len(&self) -> usize {
        self.row_chunks.iter().map(Chunk::num_rows).sum()
    }

    /// Go `Len`: how many rows the heap retains.
    #[must_use]
    pub fn len(&self) -> usize {
        self.row_ptrs.len()
    }

    /// Whether the heap retains nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.row_ptrs.is_empty()
    }

    /// The retained pointers, in heap order (or, after
    /// [`TopNChunkHeap::sort_row_ptrs_ascending`], in output order).
    #[must_use]
    pub fn row_ptrs(&self) -> &[RowPtr] {
        &self.row_ptrs
    }

    /// The row store, for the spill writer.
    #[must_use]
    pub fn chunks(&self) -> &[Chunk] {
        &self.row_chunks
    }

    /// The row a retained pointer names.
    #[must_use]
    pub fn row_at(&self, i: usize) -> Row<'_> {
        let (c, r) = self.row_ptrs[i];
        self.row_chunks[c].get_row(r)
    }

    /// Go `idx`: the emit cursor.
    #[must_use]
    pub fn idx(&self) -> usize {
        self.idx
    }

    /// Moves the emit cursor forward one row.
    pub fn advance_idx(&mut self) {
        self.idx += 1;
    }

    fn stored_row(&self, ptr: RowPtr) -> Row<'_> {
        self.row_chunks[ptr.0].get_row(ptr.1)
    }

    /// Go `compareRow`: the by-item order of two rows, from their cells.
    fn compare(&self, a: Row<'_>, b: Row<'_>) -> Result<Ordering, ExecError> {
        self.row_order.compare(a, b)
    }

    /// Captures a comparison error (see [`TopNChunkHeap::take_cmp_err`]) and
    /// reports it as `Equal`, so the sift routines stay total.
    fn recorded(&mut self, compared: Result<Ordering, ExecError>) -> Ordering {
        compared.unwrap_or_else(|err| {
            if self.cmp_err.is_none() {
                self.cmp_err = Some(err);
            }
            Ordering::Equal
        })
    }

    /// Go `keyColumnsCompare`: the by-item order of two stored rows.
    pub fn key_columns_compare(&mut self, i: RowPtr, j: RowPtr) -> Ordering {
        let compared = self.compare(self.stored_row(i), self.stored_row(j));
        self.recorded(compared)
    }

    /// Go `TopNExec.greaterRow`: strictly greater in by-item order. EQUAL is
    /// FALSE, which is what keeps a tie from evicting the incumbent.
    pub fn greater_row(&mut self, a: Row<'_>, b: Row<'_>) -> bool {
        let compared = self.compare(a, b);
        self.recorded(compared) == Ordering::Greater
    }

    /// Go `Less`: the heap is a MAX-heap, so "less" means "greater row".
    pub fn less(&mut self, i: usize, j: usize) -> bool {
        let a = self.row_ptrs[i];
        let b = self.row_ptrs[j];
        self.key_columns_compare(a, b) == Ordering::Greater
    }

    /// Runs `f` with the pointer slice detached, so the closure can hold the
    /// heap mutably for its comparisons.
    fn with_ptrs<R>(&mut self, f: impl FnOnce(&mut Self, &mut Vec<RowPtr>) -> R) -> R {
        let mut ptrs = std::mem::take(&mut self.row_ptrs);
        let out = f(self, &mut ptrs);
        self.row_ptrs = ptrs;
        out
    }

    /// Go's cop `topNHeap` (`store/mockstore/unistore/cophandler/topn.go`):
    /// the heap grows by sequential `heap.Push` -- sift-UP only, never
    /// `heap.Init`. Which of several tied rows sits where differs from the
    /// heapify build, and the replay's stable sort preserves that layout, so
    /// a TopN executed AS the cop layer must build its heap this way to
    /// return go's tie order (oracle g-group: `ORDER BY g LIMIT 100`).
    pub fn build_by_pushes(&mut self) {
        let n = self.row_ptrs.len();
        self.with_ptrs(|heap, ptrs| {
            for i in 1..n {
                go_heap::up(ptrs, i, &mut |a, b| {
                    heap.key_columns_compare(*a, *b) == Ordering::Greater
                });
            }
        });
    }

    /// Go's cop `topNHeap.tryToAddRow` while the heap is not yet full:
    /// `heap.Push`, one row at a time (append, then sift up).
    pub fn push_row(&mut self, row: Row<'_>) {
        let ptr = self.append_row(row);
        self.row_ptrs.push(ptr);
        self.is_row_ptrs_init = true;
        let last = self.row_ptrs.len() - 1;
        self.with_ptrs(|heap, ptrs| {
            go_heap::up(ptrs, last, &mut |a, b| {
                heap.key_columns_compare(*a, *b) == Ordering::Greater
            });
        });
    }

    /// Go `heap.Init(h)`.
    pub fn heap_init(&mut self) {
        if let Some(keys) = self.row_order.bind(&self.row_chunks, self.row_ptrs.len()) {
            go_heap::init(&mut self.row_ptrs, &mut |&a, &b| {
                compare_bound_rows(&keys, a, b) == Ordering::Greater
            });
            return;
        }

        self.with_ptrs(|heap, ptrs| {
            go_heap::init(ptrs, &mut |a, b| {
                heap.key_columns_compare(*a, *b) == Ordering::Greater
            });
        });
    }

    /// Go `heap.Pop(h)`: drops the heap's MAX row from the retained set.
    pub fn heap_pop(&mut self) -> Option<RowPtr> {
        self.with_ptrs(|heap, ptrs| {
            go_heap::pop(ptrs, &mut |a, b| {
                heap.key_columns_compare(*a, *b) == Ordering::Greater
            })
        })
    }

    /// Go `heap.Fix(h, 0)`.
    pub fn heap_fix_root(&mut self) {
        self.with_ptrs(|heap, ptrs| {
            go_heap::fix(ptrs, 0, &mut |a, b| {
                heap.key_columns_compare(*a, *b) == Ordering::Greater
            });
        });
    }

    /// Go `heap.Pop` until the heap holds at most `totalLimit` rows.
    pub fn trim_to_total_limit(&mut self) {
        while self.row_ptrs.len() as u64 > self.total_limit {
            self.heap_pop();
        }
    }

    /// Go `update`: a row strictly smaller than the heap's max evicts it, and
    /// the root is sifted back down.
    pub fn update(&mut self, new_row: Row<'_>) {
        let compared = self.compare(self.stored_row(self.row_ptrs[0]), new_row);
        if self.recorded(compared) == Ordering::Greater {
            // Evict heap max, keep the next row.
            let ptr = self.append_row(new_row);
            self.row_ptrs[0] = ptr;
            self.heap_fix_root();
        }
    }

    /// Go `processChk`: every row of `chk`, one at a time, against the heap's
    /// max.
    pub fn process_chk(&mut self, chk: &Chunk) {
        let rows = chk.num_rows();
        let mut start = 0;
        if rows != 0 && !self.row_ptrs.is_empty() {
            if rows < 32 {
                start = self.first_better_integer_row(chk).unwrap_or(0);
            } else {
                if self.process_ranked_rows(chk).is_some() {
                    return;
                }
                start = self.first_better_row(chk).unwrap_or(0);
            }
        }
        for i in start..rows {
            self.update(chk.get_row(i));
        }
    }

    fn first_better_integer_row(&self, input: &Chunk) -> Option<usize> {
        let RowOrder::Columns(keys) = &self.row_order else {
            return None;
        };
        let [key] = keys.as_slice() else {
            return None;
        };
        let key = IntegerKey::new(key)?;
        let [worst] = Self::integer_row_key([key], self.row_at(0))?;
        let column = key.column(input)?;
        let cells = column.raw_cells();
        let rows = input.num_rows();
        Some(
            (0..rows)
                .find(|&i| {
                    integer_rank(&cells, input.get_row(i).idx(), key.sign_bit, key.desc) < worst
                })
                .unwrap_or(rows),
        )
    }

    // The worst row stays at the root until a better key arrives. Borrow the
    // two chunks' key columns once for that initial run of rejected rows.
    fn first_better_row(&self, input: &Chunk) -> Option<usize> {
        let RowOrder::Columns(keys) = &self.row_order else {
            return None;
        };
        let root = self.row_at(0);
        let chunk = root.chunk()?;
        let columns: Vec<_> = keys
            .iter()
            .map(|key| {
                if key.index >= chunk.num_cols() || key.index >= input.num_cols() {
                    return None;
                }
                Some((
                    key,
                    chunk.try_column(key.index)?,
                    input.try_column(key.index)?,
                ))
            })
            .collect::<Option<_>>()?;

        for i in 0..input.num_rows() {
            let row = input.get_row(i).idx();
            for (key, worst, next) in &columns {
                let cmp = (key.compare)(worst, root.idx(), next, row);
                let cmp = if key.desc { cmp.reverse() } else { cmp };
                if cmp == Ordering::Greater {
                    return Some(i);
                }
                if cmp == Ordering::Less {
                    break;
                }
            }
        }
        Some(input.num_rows())
    }

    fn process_ranked_rows(&mut self, input: &Chunk) -> Option<()> {
        let RowOrder::Columns(keys) = &self.row_order else {
            return None;
        };
        let key = IntegerKey::new;
        match keys.as_slice() {
            [a] => self.process_integer_keys(input, [key(a)?]),
            [a, b] => self.process_integer_keys(input, [key(a)?, key(b)?]),
            [a, b, c] => self.process_integer_keys(input, [key(a)?, key(b)?, key(c)?]),
            [a, b, c, d] => self.process_integer_keys(input, [key(a)?, key(b)?, key(c)?, key(d)?]),
            _ => None,
        }
    }

    fn integer_row_key<const N: usize>(keys: [IntegerKey; N], row: Row<'_>) -> Option<[u128; N]> {
        let chunk = row.chunk()?;
        let mut ranks = [0; N];
        for (slot, key) in ranks.iter_mut().zip(keys) {
            let column = key.column(chunk)?;
            let cells = column.raw_cells();
            *slot = integer_rank(&cells, row.idx(), key.sign_bit, key.desc);
        }
        Some(ranks)
    }

    fn process_integer_keys<const N: usize>(
        &mut self,
        input: &Chunk,
        keys: [IntegerKey; N],
    ) -> Option<()> {
        let retained = self.row_ptrs.len();
        let rows = input.num_rows();
        // Bound the scratch needed for input and retained ranks, plus the
        // temporary retained pointers, to at most one MiB.
        if retained.saturating_add(rows).saturating_mul(N) > 32_768 {
            return None;
        }
        let root = Self::integer_row_key(keys, self.row_at(0))?;
        let mut inputs = vec![[0; N]; rows];
        for (index, key) in keys.into_iter().enumerate() {
            let column = key.column(input)?;
            let cells = column.raw_cells();
            for (i, ranks) in inputs.iter_mut().enumerate() {
                ranks[index] = integer_rank(&cells, input.get_row(i).idx(), key.sign_bit, key.desc);
            }
            if N > 1 && index == 0 && inputs.iter().all(|rank| rank[0] > root[0]) {
                return Some(());
            }
        }
        let Some(first) = inputs.iter().position(|rank| *rank < root) else {
            return Some(());
        };

        // Preserve the original heap layout. Fix compares the same keys and
        // follows the same swaps as the row-based path, including ties.
        let mut heap = Vec::with_capacity(retained);
        for &ptr in &self.row_ptrs {
            heap.push((ptr, Self::integer_row_key(keys, self.stored_row(ptr))?));
        }
        for (row_index, rank) in inputs.into_iter().enumerate().skip(first) {
            if rank < heap[0].1 {
                let ptr = self.append_row(input.get_row(row_index));
                heap[0] = (ptr, rank);
                go_heap::fix(&mut heap, 0, &mut |a, b| a.1 > b.1);
            }
        }
        for (ptr, entry) in self.row_ptrs.iter_mut().zip(heap) {
            *ptr = entry.0;
        }
        Some(())
    }

    /// Go `doCompaction`: rebuild the chunks and row pointers from the retained
    /// rows only, releasing the evicted ones.
    ///
    /// Without it, an input that is already ascending while the query wants a
    /// descending TopN would keep every row in memory. On randomly distributed
    /// data this runs `log(n)` times.
    pub fn do_compaction(&mut self) {
        let old_chunks = std::mem::take(&mut self.row_chunks);
        self.appendable_tail = false;
        let old_ptrs = std::mem::take(&mut self.row_ptrs);
        let mut new_ptrs = Vec::with_capacity(old_ptrs.len());
        for &(c, r) in &old_ptrs {
            let ptr = self.append_row(old_chunks[c].get_row(r));
            new_ptrs.push(ptr);
        }
        self.row_ptr_bytes +=
            (ROW_PTR_SIZE as i64) * (new_ptrs.len() as i64 - old_ptrs.len() as i64);
        self.row_ptrs = new_ptrs;
    }

    /// The ASCENDING order of `generateTopNResults`' first step, and of
    /// `spillHeap` before it writes a run.
    ///
    /// The emit cursor is re-seeded with `offset`, as Go seeds `chkHeap.idx`.
    pub fn sort_row_ptrs_ascending(&mut self, offset: usize) -> Result<(), ExecError> {
        if let Some(keys) = self.row_order.bind(&self.row_chunks, self.row_ptrs.len()) {
            tidb_goruntime::go_pdqsort::go_sort_func_by(&mut self.row_ptrs, |&a, &b| {
                compare_bound_rows(&keys, a, b)
            });
            self.idx = offset;
            return Ok(());
        }

        let ptrs = std::mem::take(&mut self.row_ptrs);
        let mut order: Vec<usize> = (0..ptrs.len()).collect();
        // The comparison error is captured as in `SortExec`.
        let mut sort_err: Option<ExecError> = None;
        // Go `slices.SortFunc(rowPtrs, keyColumnsCompare)`: the unstable
        // pdqsort, whose tie layout beyond 12 rows is its own.
        tidb_goruntime::go_pdqsort::go_sort_func_by(&mut order, |&a, &b| {
            match self.compare(self.stored_row(ptrs[a]), self.stored_row(ptrs[b])) {
                Ok(cmp) => cmp,
                Err(err) => {
                    if sort_err.is_none() {
                        sort_err = Some(err);
                    }
                    Ordering::Equal
                }
            }
        });
        if let Some(err) = sort_err {
            self.row_ptrs = ptrs;
            return Err(err);
        }
        self.row_ptrs = order.into_iter().map(|i| ptrs[i]).collect();
        self.idx = offset;
        Ok(())
    }

    /// What the store currently holds, as bytes.
    ///
    /// Go tracks this incrementally through `chunk.List`'s own tracker and
    /// `ReplaceChild` on compaction; recomputing the total and REPLACING the
    /// tracker's value has the same effect at the only points where the total
    /// moves, and cannot drift.
    #[must_use]
    pub fn memory_usage(&self) -> i64 {
        // Go's chunk list tracker (each chunk's `MemoryUsage`) plus the
        // pointer bytes the heap charged beside it.
        self.row_chunks.iter().map(Chunk::memory_usage).sum::<i64>() + self.row_ptr_bytes
    }

    /// Surfaces the first comparison error a sift or sort captured.
    pub fn take_cmp_err(&mut self) -> Result<(), ExecError> {
        match self.cmp_err.take() {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    //! NEW COVERAGE. Go has no direct unit test for `topNChunkHeap`; it is
    //! exercised through `TopNExec` (`rank_topn_test.go`,
    //! `topn_spill_test.go`), and [`crate::topn`]'s suite covers that path
    //! including a recorded probe of Go's own heap. These tests pin the data
    //! structure's own contracts: the bound, replacement, tie behavior, null
    //! and collation ordering, and compaction.

    use super::*;
    use tidb_charset::Collation;
    use tidb_datatype::FieldTypeCode;
    use tidb_expr::column::Column;
    use tidb_expr::expression::Expression;
    use tidb_goruntime::GoString;

    fn long() -> FieldType {
        FieldType::new(FieldTypeCode::Long)
    }

    fn col(idx: usize, ft: FieldType) -> Expression {
        let mut c = Column::new(idx as i64 + 1, ft);
        c.index = idx as i64;
        Expression::Column(c)
    }

    fn asc(idx: usize, ft: FieldType) -> Vec<ByItems> {
        vec![ByItems {
            expr: col(idx, ft),
            desc: false,
        }]
    }

    /// A heap bounded at `limit`, ordered by the first column.
    fn heap_of(limit: u64, fields: Vec<FieldType>, by: Vec<ByItems>) -> TopNChunkHeap {
        let mut heap = TopNChunkHeap::new();
        heap.init(by, fields, 32, 32, limit, 0);
        heap
    }

    #[test]
    fn append_after_added_chunk_uses_a_fresh_row_buffer() {
        let fields = vec![long(), long()];
        let mut heap = heap_of(2, fields.clone(), asc(0, long()));
        let mut input = Chunk::new(&fields, 8, 8);
        input.append_int64(0, 9);
        input.append_int64(0, 8);
        input.make_ref(0, 1);
        heap.add_chunk(input);
        let mut incoming = Chunk::new(&fields, 8, 8);
        incoming.append_int64(0, 1);
        incoming.append_int64(1, 1);
        let ptr = heap.append_row(incoming.get_row(0));
        // Go chunk.List's consumedIdx marks an Add chunk as closed to appends.
        assert_eq!(ptr, (1, 0));
        assert_eq!(heap.stored_len(), 3);
        heap.init_ptrs();
        heap.sort_row_ptrs_ascending(0).unwrap();
        assert_eq!(heap.row_at(0).get_int64(0), 1);
        assert_eq!(heap.row_at(0).get_int64(1), 1);
    }

    /// Feeds `vals` through the Go phase order: fill to the bound, heapify,
    /// trim, then stream the rest through `process_chk`.
    fn run_ints(limit: u64, vals: &[i64], desc: bool) -> Vec<i64> {
        let fields = vec![long()];
        let by = vec![ByItems {
            expr: col(0, long()),
            desc,
        }];
        let mut heap = heap_of(limit, fields.clone(), by);

        let split = (limit as usize).min(vals.len());
        let mut first = Chunk::new(&fields, 32, 32);
        for &v in &vals[..split] {
            first.append_int64(0, v);
        }
        heap.add_chunk(first);
        heap.init_ptrs();
        heap.heap_init();
        heap.trim_to_total_limit();

        if split < vals.len() {
            let mut rest = Chunk::new(&fields, 1024, 1024);
            for &v in &vals[split..] {
                rest.append_int64(0, v);
            }
            heap.process_chk(&rest);
        }

        heap.sort_row_ptrs_ascending(0).expect("no compare error");
        heap.take_cmp_err().expect("no compare error");
        (0..heap.len())
            .map(|i| heap.row_at(i).get_int64(0))
            .collect()
    }

    #[test]
    fn the_heap_keeps_exactly_the_bound_and_the_smallest_rows() {
        assert_eq!(run_ints(3, &[9, 1, 8, 2, 7, 3], false), vec![1, 2, 3]);
    }

    #[test]
    fn a_descending_heap_keeps_the_largest_rows() {
        assert_eq!(run_ints(3, &[9, 1, 8, 2, 7, 3], true), vec![9, 8, 7]);
    }

    #[test]
    fn a_bound_wider_than_the_input_keeps_everything() {
        assert_eq!(run_ints(10, &[3, 1, 2], false), vec![1, 2, 3]);
    }

    #[test]
    fn a_worse_row_never_replaces_the_heap_max() {
        // 1,2,3 fill the heap; every later row is worse, so none is stored
        // beyond the fill and the store never grows.
        let fields = vec![long()];
        let mut heap = heap_of(3, fields.clone(), asc(0, long()));
        let mut chk = Chunk::new(&fields, 32, 32);
        for v in [1_i64, 2, 3] {
            chk.append_int64(0, v);
        }
        heap.add_chunk(chk);
        heap.init_ptrs();
        heap.heap_init();
        heap.trim_to_total_limit();
        let stored_before = heap.stored_len();

        let mut rest = Chunk::new(&fields, 32, 32);
        for v in [4_i64, 5, 6] {
            rest.append_int64(0, v);
        }
        heap.process_chk(&rest);

        assert_eq!(heap.stored_len(), stored_before);
        assert_eq!(heap.len(), 3);
    }

    #[test]
    fn an_equal_row_does_not_evict_the_incumbent() {
        // `greater_row` is FALSE on ties, so a duplicate of the current max is
        // dropped rather than stored.
        let fields = vec![long()];
        let mut heap = heap_of(2, fields.clone(), asc(0, long()));
        let mut chk = Chunk::new(&fields, 32, 32);
        chk.append_int64(0, 1);
        chk.append_int64(0, 5);
        heap.add_chunk(chk);
        heap.init_ptrs();
        heap.heap_init();
        heap.trim_to_total_limit();
        let stored_before = heap.stored_len();

        let mut rest = Chunk::new(&fields, 32, 32);
        rest.append_int64(0, 5);
        heap.process_chk(&rest);
        assert_eq!(heap.stored_len(), stored_before);

        // A strictly smaller row does replace it.
        let mut better = Chunk::new(&fields, 32, 32);
        better.append_int64(0, 4);
        heap.process_chk(&better);
        heap.sort_row_ptrs_ascending(0).expect("no compare error");
        let out: Vec<i64> = (0..heap.len())
            .map(|i| heap.row_at(i).get_int64(0))
            .collect();
        assert_eq!(out, vec![1, 4]);
    }

    #[test]
    fn nulls_order_below_every_value_and_desc_negates_that() {
        let fields = vec![long()];
        let by_asc = asc(0, long());
        let by_desc = vec![ByItems {
            expr: col(0, long()),
            desc: true,
        }];
        // The bound is wide enough to keep all three rows, so the whole order
        // is visible: NULL first ascending, NULL last descending.
        for (by, want) in [
            (by_asc, vec![None, Some(1), Some(7)]),
            (by_desc, vec![Some(7), Some(1), None]),
        ] {
            let mut heap = heap_of(3, fields.clone(), by);
            let mut chk = Chunk::new(&fields, 32, 32);
            chk.append_null(0);
            chk.append_int64(0, 1);
            chk.append_int64(0, 7);
            heap.add_chunk(chk);
            heap.init_ptrs();
            heap.heap_init();
            heap.trim_to_total_limit();
            heap.sort_row_ptrs_ascending(0).expect("no compare error");
            let out: Vec<Option<i64>> = (0..heap.len())
                .map(|i| {
                    let row = heap.row_at(i);
                    if row.is_null(0) {
                        None
                    } else {
                        Some(row.get_int64(0))
                    }
                })
                .collect();
            assert_eq!(out, want);
        }
    }

    #[test]
    fn a_case_insensitive_key_orders_by_its_own_collation() {
        // `ORDER BY ci_col` must give a, A, b -- not the byte order A, a, b.
        let ft =
            FieldType::new(FieldTypeCode::VarString).with_collation(Collation::Utf8Mb4GeneralCi);
        let fields = vec![ft.clone()];
        let by = asc(0, ft);
        let mut heap = heap_of(2, fields.clone(), by);
        let mut chk = Chunk::new(&fields, 32, 32);
        let vals = ["b", "A", "a"];
        for v in vals {
            chk.append_string(0, GoString::from(v));
        }
        heap.add_chunk(chk);
        heap.init_ptrs();
        heap.heap_init();
        heap.trim_to_total_limit();
        heap.sort_row_ptrs_ascending(0).expect("no compare error");
        // "A" and "a" tie under the CI collation, so both survive and "b" is
        // the row the bound drops.
        let out: Vec<String> = (0..heap.len())
            .map(|i| heap.row_at(i).get_string(0).to_string())
            .collect();
        assert_eq!(out.len(), 2);
        assert!(out.iter().all(|s| s.eq_ignore_ascii_case("a")), "{out:?}");
    }

    #[test]
    fn compaction_keeps_the_retained_rows_and_drops_the_rest() {
        // A descending TopN over ascending input evicts on every row, which is
        // the case `doCompaction` exists for.
        let fields = vec![long()];
        let by = vec![ByItems {
            expr: col(0, long()),
            desc: true,
        }];
        let mut heap = heap_of(2, fields.clone(), by);
        let mut chk = Chunk::new(&fields, 32, 32);
        chk.append_int64(0, 1);
        chk.append_int64(0, 2);
        heap.add_chunk(chk);
        heap.init_ptrs();
        heap.heap_init();
        heap.trim_to_total_limit();

        let mut rest = Chunk::new(&fields, 32, 32);
        for v in 3_i64..=20 {
            rest.append_int64(0, v);
        }
        heap.process_chk(&rest);
        assert!(heap.stored_len() > heap.len());

        heap.do_compaction();
        assert_eq!(heap.stored_len(), heap.len());
        heap.sort_row_ptrs_ascending(0).expect("no compare error");
        let out: Vec<i64> = (0..heap.len())
            .map(|i| heap.row_at(i).get_int64(0))
            .collect();
        assert_eq!(out, vec![20, 19]);
    }

    #[test]
    fn clear_forgets_the_store_and_the_initialization() {
        let fields = vec![long()];
        let mut heap = heap_of(2, fields.clone(), asc(0, long()));
        let mut chk = Chunk::new(&fields, 32, 32);
        chk.append_int64(0, 1);
        heap.add_chunk(chk);
        heap.init_ptrs();
        assert!(heap.is_initialized() && heap.is_row_ptrs_init());
        assert!(heap.memory_usage() > 0);

        heap.clear();
        assert_eq!(heap.stored_len(), 0);
        assert_eq!(heap.len(), 0);
        assert_eq!(heap.idx(), 0);
        assert!(!heap.is_initialized());
        assert!(!heap.is_row_ptrs_init());
    }

    #[test]
    fn go_heap_pop_drains_in_max_first_order() {
        let mut data = vec![3_i32, 1, 4, 1, 5, 9, 2, 6];
        let mut less = |a: &i32, b: &i32| a > b;
        go_heap::init(&mut data, &mut less);
        let mut out = Vec::new();
        while let Some(v) = go_heap::pop(&mut data, &mut less) {
            out.push(v);
        }
        assert_eq!(out, vec![9, 6, 5, 4, 3, 2, 1, 1]);
    }

    #[test]
    fn go_heap_remove_takes_an_interior_element_and_keeps_the_invariant() {
        let mut data = vec![5_i32, 4, 3, 2, 1];
        let mut less = |a: &i32, b: &i32| a < b;
        go_heap::init(&mut data, &mut less);
        assert_eq!(data[0], 1);
        let removed = go_heap::remove(&mut data, 1, &mut less);
        assert!(removed.is_some());
        let mut out = Vec::new();
        while let Some(v) = go_heap::pop(&mut data, &mut less) {
            out.push(v);
        }
        assert_eq!(out.len(), 4);
        let mut sorted = out.clone();
        sorted.sort_unstable();
        assert_eq!(out, sorted, "pop order must be ascending");
    }
}
