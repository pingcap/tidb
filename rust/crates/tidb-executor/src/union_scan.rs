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

//! `pkg/executor/union_scan.go`: `UnionScanExec` -- the operator that makes a
//! transaction see its own uncommitted writes.
//!
//! `open` asks [`crate::mem_reader`] for the reader of the transaction's own
//! rows that fits the reader below ([`BuildAddedRows`], Go's type switch at
//! :117-130).
//!
//! # What the merge actually is
//!
//! Two sources, merged one row at a time by `getOneRow` (:201):
//!
//! * the **snapshot** side: the child executor's rows, i.e. what committed
//!   data says;
//! * the **added** side: `addedRowsIter`, the rows THIS transaction wrote,
//!   already decoded by [`crate::mem_reader`].
//!
//! ## Row ordering
//!
//! `getOneRow` (:201-240) is a two-way merge step, not a concatenation. It
//! peeks the head of each side and picks one:
//!
//! * added side exhausted (:213) -> take the snapshot row;
//! * snapshot side exhausted (:216) -> take the added row;
//! * both present (:219) -> `compare(snapshotRow, addedRow)`, and
//!   `isSnapshotRow := isSnapshotRowInt < 0` (:223). **Strictly less** -- so on
//!   a TIE the ADDED row is emitted first. That asymmetry is load-bearing and
//!   is reproduced exactly.
//!
//! Only the chosen side advances: `cursor4SnapshotRows++` (:235) or
//! `cursor4AddRows = nil` (:237). A snapshot row that tied is NOT consumed; it
//! is compared again against the NEXT added row.
//!
//! The order the merge PRESERVES is whatever `compareExec.compare` (:310)
//! defines: the index columns listed in `usedIndex`, in that order, compared
//! with `collators[colOff]` (note: indexed by the COLUMN offset, not by the
//! position within `usedIndex`), then the handle columns via
//! `handleCols.Compare`, with every result negated when `desc`. Both sides
//! must already be sorted that way; that is exactly what
//! `keepOrder && needExtraSorting` buys on the added side (see
//! `mem_reader.go` :100/:406) and what the child's `keepOrder` buys on the
//! snapshot side.
//!
//! ## Dirty-row merge, and where shadowing really happens
//!
//! A committed row that this transaction has UPDATEd or DELETEd must not
//! appear. That suppression is NOT done by the comparison above -- it is done
//! by KEY, in `getSnapshotRow` (:259-278):
//!
//! 1. build the snapshot row's handle (`handleCols.BuildHandle`, :261);
//! 2. encode its record key -- under the row's own `_tidb_tid` value when the
//!    chunk carries one (`physTblIDIdx >= 0`, :266-268, dynamic partition
//!    prune), else under the table's record prefix (:270);
//! 3. `memBufSnap.Get(checkKey)`; if it returns WITHOUT error the snapshot row
//!    is DROPPED (`continue`, :275).
//!
//! So a handle the transaction touched at all -- insert-over-existing, update
//! or delete -- loses its committed row, and whatever the transaction wrote
//! for that handle comes back through `addedRowsIter` instead (a DELETE wrote
//! a tombstone there, which the mem readers skip, so the row simply
//! disappears). Go's own comment at :273 records the deliberate gap: an
//! insert colliding with a committed handle "means there is conflict and the
//! transaction will fail to commit, but for simplicity, we don't handle it
//! here."
//!
//! `cacheTable != nil` short-circuits the snapshot side entirely (:243-246):
//! a cached-table read has no storage half, so `getSnapshotRow` returns
//! nothing and the added side is the whole answer.
//!
//! ## Batch refill, and the loop that must not spin
//!
//! `getSnapshotRow` refills `snapshotRows` from the child (:253-279) in a
//! `for len(us.snapshotRows) == 0` loop, because a whole child chunk can be
//! filtered away by step 3 above. It stops on error or on an EMPTY child
//! chunk. Reproduced exactly, including that an empty chunk from the child --
//! not an empty `snapshotRows` -- is what ends the scan.
//!
//! # Sequential here, sequential there
//!
//! `union_scan.go` contains no `go` statement. `Next` (:139) calls
//! `getOneRow` (:149), which calls `getSnapshotRow` (:202) -- which pulls the
//! child with `exec.Next(ctx, us.Children(0), ...)` (:254) -- and
//! `getAddedRow` (:206), which pulls `addedRowsIter` (:286). All on the
//! caller's goroutine. The only concurrency anywhere near this operator lives
//! INSIDE the child (a `TableReader`'s coprocessor workers), whose ordering
//! contract is the child's own and is unchanged by this file. A sequential
//! Rust port therefore loses nothing: the emitted order is fully determined by
//! the child's order, the added iterator's order, and `compare`.
//!
//! `memBuf.RLock()`/`RUnlock()` (:109, :140) guard the membuffer against a
//! concurrent writer on the same transaction. The [`MemBufferSnapshot`] read
//! here is the statement's own copy, so there is nothing to lock.

use std::cmp::Ordering;
use std::sync::Arc;

use tidb_chunk::chunk::Chunk;
use tidb_chunk::mutrow::MutRow;
use tidb_datatype::{Datum, FieldType, FieldTypeFlags};
use tidb_charset::Collation;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_exprctx::Columns;
use tidb_tablecodec::table_key::encode_row_key_with_handle;
use tidb_kv::mem_buffer::MemBufferSnapshot;

use crate::bad_null::get_zero_value;
use tidb_table::column::cast_value;
use tidb_executor_internal_exec::{Executor, ExecutorMeta};
use tidb_driver_error::ExecError;
use tidb_executor_join::joiner::eval_bool;
use tidb_table::tables::TableHandle;
use crate::mem_reader::{DefaultRowsIter, MemRowsIter};
use crate::StmtContext;

/// Go `compareExec` (`union_scan.go:294`): the order a union scan must merge
/// in.
pub struct CompareExec {
    /// Go `collators`, indexed by COLUMN OFFSET in the row (not by position in
    /// [`Self::used_index`]) -- see `compare` :315.
    pub collators: Vec<Collation>,
    /// Go `usedIndex`: "the column offsets of the index which Src executor has
    /// used."
    pub used_index: Vec<usize>,
    /// Go `desc`.
    pub desc: bool,
    /// Go `needExtraSorting`: whether the added side needs a sort of its own
    /// to satisfy `keepOrder`, because the required order is not the order of
    /// the kv ranges (partitioned `keepOrder`, or the planner's
    /// `PropMatchedNeedMergeSort`). READ by `mem_reader.go`, not by this file.
    pub need_extra_sorting: bool,
    /// Go `handleCols`: "the handle's position of the below scan plan."
    pub handle_cols: tidb_planner_util::handle_cols::HandleCols,
}

impl CompareExec {
    /// Go `compareExec.compare` (:310).
    ///
    /// Index columns first, in `used_index` order; the first non-equal one
    /// decides. Then the handle columns. `desc` negates whichever answer wins,
    /// including the handle one (:322, :330).
    pub fn compare(&self, left: &[Datum], right: &[Datum]) -> Result<Ordering, ExecError> {
        for &col_off in &self.used_index {
            let left_column = left.get(col_off).ok_or_else(|| {
                ExecError::internal("union scan compare: used index offset out of row")
            })?;
            let right_column = right.get(col_off).ok_or_else(|| {
                ExecError::internal("union scan compare: used index offset out of row")
            })?;
            let collator = self.collators.get(col_off).copied().ok_or_else(|| {
                ExecError::internal("union scan compare: no collator for used index offset")
            })?;
            let ordering = left_column
                .compare(right_column, collator)
                .map_err(|error| ExecError::internal(format!("union scan compare: {error:?}")))?;
            if ordering == Ordering::Equal {
                continue;
            }
            if self.desc {
                return Ok(ordering.reverse());
            }
            return Ok(ordering);
        }
        let ordering = self
            .handle_cols
            .compare(left, right, &self.collators)
            .map_err(ExecError::internal)?;
        if self.desc {
            return Ok(ordering.reverse());
        }
        Ok(ordering)
    }
}

/// Go `*model.ColumnInfo` as `UnionScanExec.columns` (:46) uses it: the column
/// id that identifies `ExtraPhysTblID`, and the type/flags/name that the
/// virtual-column cast at :167-174 needs.
#[derive(Clone, Debug)]
pub struct UnionScanColumn {
    /// Go `ColumnInfo.ID`, compared against `model.ExtraPhysTblID` at :103.
    pub id: i64,
    /// Go `ColumnInfo.Name.O`, only used to name a cast failure.
    pub name: String,
    /// Go `ColumnInfo.FieldType`, carrying the flags read at :172.
    pub field_type: FieldType,
}

/// Go `UnionScanExec` (:38): "merges the rows from dirty table and the rows
/// from distsql request."
pub struct UnionScanExec<C: Columns> {
    /// Go embedded `exec.BaseExecutor`.
    meta: ExecutorMeta,
    /// Go `Children(0)`, the snapshot side.
    child: Box<dyn Executor>,
    /// Go `memBufSnap` (:42). A deleted key's entry is an empty value, which
    /// drops the committed row as an updated one does.
    mem_buf_snap: Arc<MemBufferSnapshot>,
    /// Go `addedRowsIter` (:49), which `open` builds.
    added_rows_iter: Box<dyn MemRowsIter>,
    build_added_rows: BuildAddedRows,
    /// Go `conditionsWithVirCol` (:45), evaluated at :178.
    ///
    /// Go `conditions` (:44) is handed to the mem readers instead and is never
    /// read by this file; it belongs to the cursor above.
    conditions_with_vir_col: Vec<Expression>,
    /// Go `columns` (:46).
    columns: Vec<UnionScanColumn>,
    /// Go `table` (:47), narrowed to the physical id its `RecordPrefix()`
    /// encodes.
    table_record_id: i64,
    /// Go `virtualColumnIndex` (:57): "all the indices of virtual columns
    /// [...] sorted in definition to make sure we can compute the virtual
    /// column in right order."
    virtual_column_index: Vec<usize>,
    /// Go `cacheTable != nil` (:60): the read has no storage half.
    cache_table: bool,
    /// Go `physTblIDIdx` (:65), `-1` when unused.
    phys_tbl_id_idx: i64,
    /// Go embedded `compareExec` (:71).
    compare_exec: Arc<CompareExec>,
    /// Go `cursor4AddRows` (:50). `None` is Go's nil.
    cursor4_add_rows: Option<Vec<Datum>>,
    /// Go `snapshotRows` (:51).
    snapshot_rows: Vec<Vec<Datum>>,
    /// Go `cursor4SnapshotRows` (:52).
    cursor4_snapshot_rows: usize,
    /// Go `snapshotChunkBuffer` (:53), allocated by `open` at :134.
    snapshot_chunk_buffer: Option<Chunk>,
    /// The evaluation context for the virtual columns and
    /// `conditionsWithVirCol`; Go reads it off the session
    /// (`us.Ctx().GetExprCtx().GetEvalCtx()`).
    ctx: C,
    /// Go `us.Ctx().GetSessionVars().StmtCtx`, needed by the virtual-column
    /// cast at :167.
    stmt: StmtContext,
}

/// Go `UnionScanExec.open`'s `buildMem*Reader(us, x).getMemRowsIter(ctx)`
/// over the reader `x` below the union scan.
pub type BuildAddedRows =
    Box<dyn FnMut(&mut dyn Executor, &Arc<CompareExec>) -> Result<Box<dyn MemRowsIter>, ExecError> + Send>;

/// What `UnionScanExec` is built from (Go `executorBuilder.buildUnionScanFromReader`).
pub struct UnionScanSpec<C: Columns> {
    /// Go `exec.NewBaseExecutor(sctx, v.Schema(), v.ID(), reader)`.
    pub meta: ExecutorMeta,
    /// Go `Children(0)`.
    pub child: Box<dyn Executor>,
    /// Go `us.memBufSnap`.
    pub mem_buf_snap: Arc<MemBufferSnapshot>,
    /// Go `open`'s `buildMem*Reader(us, reader)`: the added rows built from
    /// the reader below once it is open.
    pub build_added_rows: BuildAddedRows,
    /// Go `us.conditionsWithVirCol`.
    pub conditions_with_vir_col: Vec<Expression>,
    /// Go `us.columns`.
    pub columns: Vec<UnionScanColumn>,
    /// The physical id behind Go `us.table.RecordPrefix()`.
    pub table_record_id: i64,
    /// Go `us.virtualColumnIndex`.
    pub virtual_column_index: Vec<usize>,
    /// Go `us.cacheTable != nil`.
    pub cache_table: bool,
    /// Go the embedded `compareExec`.
    pub compare_exec: CompareExec,
    /// The expression evaluation context.
    pub ctx: C,
    /// Go `us.Ctx().GetSessionVars().StmtCtx`.
    pub stmt: StmtContext,
}

impl<C: Columns> UnionScanExec<C> {
    /// Builds the operator. `physTblIDIdx` is NOT set here: Go computes it in
    /// `open` (:101-107), and so does [`Executor::open`] below.
    #[must_use]
    pub fn new(spec: UnionScanSpec<C>) -> Self {
        UnionScanExec {
            meta: spec.meta,
            child: spec.child,
            mem_buf_snap: spec.mem_buf_snap,
            added_rows_iter: Box::new(DefaultRowsIter::default()),
            build_added_rows: spec.build_added_rows,
            conditions_with_vir_col: spec.conditions_with_vir_col,
            columns: spec.columns,
            table_record_id: spec.table_record_id,
            virtual_column_index: spec.virtual_column_index,
            cache_table: spec.cache_table,
            phys_tbl_id_idx: -1,
            compare_exec: Arc::new(spec.compare_exec),
            cursor4_add_rows: None,
            snapshot_rows: Vec::new(),
            cursor4_snapshot_rows: 0,
            snapshot_chunk_buffer: None,
            ctx: spec.ctx,
            stmt: spec.stmt,
        }
    }

    /// Go `us.physTblIDIdx` (:65), as computed by `open` (:101-107).
    #[must_use]
    pub fn phys_tbl_id_idx(&self) -> i64 {
        self.phys_tbl_id_idx
    }

    /// Go `getOneRow` (:201): "gets one result row from dirty table or child."
    ///
    /// `Ok(None)` is Go's `nil, nil` -- both sides exhausted.
    fn get_one_row(&mut self) -> Result<Option<Vec<Datum>>, ExecError> {
        self.get_snapshot_row()?;
        self.get_added_row()?;

        // :211-229. Strictly less keeps the snapshot row; a TIE emits the
        // added row.
        let snapshot_row = self.snapshot_rows.get_mut(self.cursor4_snapshot_rows);
        let is_snapshot_row = match (&snapshot_row, &self.cursor4_add_rows) {
            (_, None) => true,
            (None, Some(_)) => false,
            (Some(snapshot), Some(added)) => self.compare_exec.compare(snapshot, added)? == Ordering::Less,
        };

        // :234-238: only the side that won advances.
        if !is_snapshot_row {
            return Ok(self.cursor4_add_rows.take());
        }
        Ok(snapshot_row.map(|row| {
            self.cursor4_snapshot_rows += 1;
            std::mem::take(row)
        }))
    }

    /// Go `getSnapshotRow` (:242): puts the next snapshot row, if any, at
    /// `cursor4_snapshot_rows`.
    fn get_snapshot_row(&mut self) -> Result<(), ExecError> {
        // :243-246. A cached table read has no storage half at all.
        if self.cache_table {
            return Ok(());
        }
        // :247-249. Still inside the current batch.
        if self.cursor4_snapshot_rows < self.snapshot_rows.len() {
            return Ok(());
        }
        // :251-252.
        self.cursor4_snapshot_rows = 0;
        self.snapshot_rows.clear();

        let mut buffer = self
            .snapshot_chunk_buffer
            .take()
            .ok_or_else(|| ExecError::internal("union scan read before open"))?;

        // :253. Refill until a batch survives the dirty-key filter, or the
        // child runs dry.
        let result = loop {
            if let Err(error) = self.child.next(&mut buffer) {
                break Err(error);
            }
            // :255. An EMPTY CHILD CHUNK ends the scan -- not an empty
            // `snapshotRows`, which only means this batch was fully shadowed.
            if buffer.num_rows() == 0 {
                break Ok(());
            }
            match self.collect_visible_snapshot_rows(&buffer) {
                Err(error) => break Err(error),
                Ok(()) => {
                    if !self.snapshot_rows.is_empty() {
                        break Ok(());
                    }
                }
            }
        };

        self.snapshot_chunk_buffer = Some(buffer);
        result
    }

    /// Go's inner `for row := iter.Begin(); ...` loop (:258-278): the
    /// key-based suppression that IS the dirty-row merge.
    fn collect_visible_snapshot_rows(&mut self, buffer: &Chunk) -> Result<(), ExecError> {
        let child_types = self.child.ret_field_types().to_vec();
        for index in 0..buffer.num_rows() {
            let row = buffer.get_row(index);
            // :261.
            let snapshot_handle = TableHandle::from(
                &self
                .compare_exec
                .handle_cols
                .build_handle(&self.ctx.time_zone(), row)
                .map_err(|error| ExecError::internal(format!("{error:?}")))?,
            );
            // :265-271.
            let table_id = if self.phys_tbl_id_idx >= 0 {
                row.get_int64(usize::try_from(self.phys_tbl_id_idx).map_err(|_| {
                    ExecError::internal("union scan: negative physical table id index")
                })?)
            } else {
                self.table_record_id
            };
            let check_key = encode_row_key_with_handle(table_id, &snapshot_handle.record_handle());
            // :272-276. Present in the membuffer -> this transaction owns the
            // handle, so the COMMITTED row is dropped.
            if self.mem_buf_snap.get(&check_key).is_some() {
                continue;
            }
            // :277.
            self.snapshot_rows.push(row.get_datum_row(&child_types));
        }
        Ok(())
    }

    /// Go `getAddedRow` (:283): one-slot lookahead over `addedRowsIter`.
    fn get_added_row(&mut self) -> Result<(), ExecError> {
        if self.cursor4_add_rows.is_none() {
            self.cursor4_add_rows = self.added_rows_iter.next()?;
        }
        Ok(())
    }

    /// Go's virtual-column block inside `Next` (:160-176).
    fn fill_virtual_columns(&self, mutable_row: &mut MutRow) -> Result<(), ExecError> {
        for &index in &self.virtual_column_index {
            let column = self.meta.schema().columns.get(index).ok_or_else(|| {
                ExecError::internal("union scan: virtual column index outside schema")
            })?;
            // :161. Go's `EvalVirtualColumn` is `VirtualExpr.Eval(ctx, row)`;
            // a nil `VirtualExpr` would panic there, so an absent one is a
            // planning bug and is reported rather than skipped.
            let virtual_expr = column.virtual_expr.as_ref().ok_or_else(|| {
                ExecError::internal("union scan: virtual column has no generating expression")
            })?;
            let datum = virtual_expr.eval(&self.ctx, mutable_row.to_row())?;
            let info = self.columns.get(index).ok_or_else(|| {
                ExecError::internal("union scan: virtual column index outside column list")
            })?;
            // :167. Go passes `returnErr=false, forceIgnoreTruncate=true`.
            let mut cast_datum =
                cast_value(datum, &info.field_type, &info.name, &self.stmt, true)
                    .map_err(|error| ExecError::Mysql(error.to_mysql_error()))?;
            // :172-174. A NOT NULL (or PreventNullInsert) column that cast to
            // NULL takes its type's zero value instead.
            let flags = info.field_type.flags();
            let not_null = flags & FieldTypeFlags::NOT_NULL != 0
                || flags & FieldTypeFlags::PREVENT_NULL_INSERT != 0;
            if not_null && matches!(cast_datum, Datum::Null) {
                cast_datum = get_zero_value(&info.field_type);
            }
            // :175.
            mutable_row.set_datum(index, &cast_datum);
        }
        Ok(())
    }
}

impl<C: Columns + Send> UnionScanExec<C> {
    /// Go `open` (:85) over the open reader below (Go's reader type switch
    /// is [`UnionScanSpec::build_added_rows`]), which an index join's
    /// `buildUnionScanForIndexJoin` calls on its task's reader.
    ///
    /// # Errors
    /// The added rows could not be built.
    pub fn open_self(&mut self) -> Result<(), ExecError> {
        // :117-131. The added rows of the reader below, over its ranges.
        self.added_rows_iter = (self.build_added_rows)(self.child.as_mut(), &self.compare_exec)?;

        // :101-107. LAST matching column wins, because Go walks backwards and
        // breaks.
        self.phys_tbl_id_idx = -1;
        for (index, column) in self.columns.iter().enumerate().rev() {
            if column.id == tidb_model::column::EXTRA_PHYS_TBL_ID {
                self.phys_tbl_id_idx = i64::try_from(index).map_err(|_| {
                    ExecError::internal("union scan: physical table id column index overflow")
                })?;
                break;
            }
        }

        // :134.
        self.snapshot_chunk_buffer = Some(Chunk::new(
            self.child.ret_field_types(),
            self.meta.init_cap(),
            self.meta.max_chunk_size(),
        ));
        Ok(())
    }
}

impl<C: Columns + Send> Executor for UnionScanExec<C> {
    /// Go `Open` (:75): the reader below, then [`UnionScanExec::open_self`].
    fn open(&mut self) -> Result<(), ExecError> {
        self.child.open()?;
        self.open_self()
    }

    /// Go `Next` (:139).
    fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
        // :145. Go's own comment: "Assume req.Capacity() > 0 after
        // GrowAndReset(), if this assumption fail, the for-loop may exit
        // without read one single row!"
        req.grow_and_reset(self.meta.max_chunk_size());

        // :147. One scratch row per Next call, over THIS operator's types.
        let mut mutable_row = MutRow::mut_row_from_types(self.meta.ret_field_types());
        let batch_size = req.capacity();
        while req.num_rows() < batch_size {
            // :149-156.
            let Some(row) = self.get_one_row()? else {
                return Ok(());
            };
            // :157.
            mutable_row.set_datums(&row);
            self.fill_virtual_columns(&mut mutable_row)?;
            // :178-184. A row failing the conditions is skipped, not emitted.
            let (matched, _) = eval_bool(
                &self.ctx,
                &self.conditions_with_vir_col,
                mutable_row.to_row(),
            )?;
            if matched {
                req.append_row(mutable_row.to_row());
            }
        }
        Ok(())
    }

    /// Go `Close` (:190).
    fn close(&mut self) -> Result<(), ExecError> {
        self.cursor4_add_rows = None;
        self.cursor4_snapshot_rows = 0;
        self.snapshot_rows.clear();
        self.added_rows_iter = Box::new(DefaultRowsIter::default());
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
}

#[cfg(test)]
mod tests {

    use super::*;
    use tidb_datatype::FieldTypeCode;
    use tidb_expr::column::Column;
    use tidb_exprctx::NoColumns;

    fn long() -> FieldType {
        FieldType::new(FieldTypeCode::Long)
    }

    /// A two-column `(handle, payload)` schema, which is all these tests need.
    fn meta() -> ExecutorMeta {
        let mut schema = Schema::default();
        schema.columns.push(Column::new(1, long()));
        schema.columns.push(Column::new(2, long()));
        ExecutorMeta::new(schema, 1, 4, 32)
    }

    fn row(handle: i64, payload: i64) -> Vec<Datum> {
        vec![Datum::Int(handle), Datum::Int(payload)]
    }

    /// A child that hands out one prebuilt BATCH per `next` call, then empty
    /// chunks -- the shape `getSnapshotRow`'s refill loop (:253) reacts to.
    struct BatchSource {
        types: Vec<FieldType>,
        batches: Vec<Vec<Vec<Datum>>>,
        cursor: usize,
        closed: bool,
    }

    impl BatchSource {
        fn new(batches: Vec<Vec<Vec<Datum>>>) -> Self {
            BatchSource {
                types: vec![long(), long()],
                batches,
                cursor: 0,
                closed: false,
            }
        }
    }

    impl Executor for BatchSource {
        fn open(&mut self) -> Result<(), ExecError> {
            Ok(())
        }

        fn next(&mut self, req: &mut Chunk) -> Result<(), ExecError> {
            req.reset();
            if self.cursor < self.batches.len() {
                for datums in &self.batches[self.cursor] {
                    req.append_row(MutRow::mut_row_from_datums(datums).to_row());
                }
                self.cursor += 1;
            }
            Ok(())
        }

        fn close(&mut self) -> Result<(), ExecError> {
            self.closed = true;
            Ok(())
        }

        fn schema(&self) -> &Schema {
            unreachable!("union scan never asks its child for a schema")
        }

        fn ret_field_types(&self) -> &[FieldType] {
            &self.types
        }

        fn init_cap(&self) -> usize {
            4
        }

        fn max_chunk_size(&self) -> usize {
            32
        }

        fn new_chunk(&self) -> Chunk {
            Chunk::new(&self.types, 4, 32)
        }
    }

    /// Column 0 is the handle: Go's `PKIsHandle` shape.
    fn first_column_handle() -> tidb_planner_util::handle_cols::HandleCols {
        let mut col = tidb_expr::column::Column::new(0, FieldType::new(tidb_datatype::FieldTypeCode::LongLong));
        col.index = 0;
        tidb_planner_util::handle_cols::HandleCols::Int(tidb_planner_util::handle_cols::IntHandleCols { col })
    }

    /// The entries a transaction wrote for `handles`: tombstones, each an
    /// empty value, which is what makes a DELETEd committed row vanish.
    fn dirty_keys(table_id: i64, handles: &[i64]) -> Arc<MemBufferSnapshot> {
        let key = |handle: &i64| encode_row_key_with_handle(table_id, &TableHandle::Int(*handle).record_handle());
        Arc::new(MemBufferSnapshot::new(
            handles.iter().map(|handle| (tidb_kv::Key::from_bytes(key(handle)), Vec::new())).collect(),
        ))
    }

    fn added_rows(rows: Vec<Vec<Datum>>) -> BuildAddedRows {
        Box::new(move |_, _| Ok(Box::new(DefaultRowsIter::new(rows.clone()))))
    }

    fn compare_exec(desc: bool) -> CompareExec {
        CompareExec {
            collators: vec![Collation::Binary, Collation::Binary],
            used_index: vec![0],
            desc,
            need_extra_sorting: false,
            handle_cols: first_column_handle(),
        }
    }

    struct Case {
        snapshot: Vec<Vec<Vec<Datum>>>,
        added: Vec<Vec<Datum>>,
        dirty: Vec<i64>,
        cache_table: bool,
        desc: bool,
    }

    impl Case {
        fn new(snapshot: Vec<Vec<Vec<Datum>>>, added: Vec<Vec<Datum>>) -> Self {
            Case {
                snapshot,
                added,
                dirty: Vec::new(),
                cache_table: false,
                desc: false,
            }
        }

        /// Drives the operator to exhaustion and returns every emitted row.
        fn run(self) -> Vec<Vec<Datum>> {
            const TABLE_ID: i64 = 77;
            let meta = meta();
            let mut exec = UnionScanExec::new(UnionScanSpec {
                meta: meta.clone(),
                child: Box::new(BatchSource::new(self.snapshot)),
                mem_buf_snap: dirty_keys(TABLE_ID, &self.dirty),
                build_added_rows: added_rows(self.added),
                conditions_with_vir_col: Vec::new(),
                columns: vec![
                    UnionScanColumn {
                        id: 1,
                        name: "h".to_owned(),
                        field_type: long(),
                    },
                    UnionScanColumn {
                        id: 2,
                        name: "v".to_owned(),
                        field_type: long(),
                    },
                ],
                table_record_id: TABLE_ID,
                virtual_column_index: Vec::new(),
                cache_table: self.cache_table,
                compare_exec: compare_exec(self.desc),
                ctx: NoColumns,
                stmt: StmtContext::for_query(),
            });
            exec.open().expect("open");
            let mut emitted = Vec::new();
            loop {
                let mut chunk = meta.new_chunk();
                exec.next(&mut chunk).expect("next");
                if chunk.num_rows() == 0 {
                    break;
                }
                for index in 0..chunk.num_rows() {
                    emitted.push(chunk.get_row(index).get_datum_row(meta.ret_field_types()));
                }
            }
            exec.close().expect("close");
            emitted
        }
    }

    /// `getOneRow` :223 -- `isSnapshotRow := isSnapshotRowInt < 0`. On a TIE
    /// the ADDED row is emitted, and the snapshot row is NOT consumed, so it
    /// is re-compared against the next added row.
    #[test]
    fn a_tie_emits_the_added_row_and_keeps_the_snapshot_row() {
        let emitted = Case::new(vec![vec![row(1, 100)]], vec![row(1, 900), row(2, 901)]).run();
        assert_eq!(
            emitted,
            vec![row(1, 900), row(1, 100), row(2, 901)],
            "added row wins the tie; the snapshot row survives to the next step"
        );
    }

    /// `getSnapshotRow` :272-276 -- a handle present in the membuffer drops
    /// the COMMITTED row. This is where dirty rows shadow, not in `compare`.
    #[test]
    fn a_dirty_key_suppresses_the_committed_row() {
        let mut case = Case::new(
            vec![vec![row(1, 100), row(2, 200), row(3, 300)]],
            vec![row(2, 222)],
        );
        // Handle 2 was updated in this transaction; handle 3 was deleted, so
        // its buffer entry is a tombstone and the added side has nothing.
        case.dirty = vec![2, 3];
        assert_eq!(case.run(), vec![row(1, 100), row(2, 222)]);
    }

    /// `getSnapshotRow` :253-255 -- a batch entirely shadowed does NOT end the
    /// scan; only an EMPTY CHILD CHUNK does.
    #[test]
    fn a_fully_shadowed_batch_does_not_end_the_scan() {
        let mut case = Case::new(
            vec![vec![row(1, 100), row(2, 200)], vec![row(3, 300)]],
            Vec::new(),
        );
        case.dirty = vec![1, 2];
        assert_eq!(case.run(), vec![row(3, 300)]);
    }

    /// `getSnapshotRow` :243-246 -- a cached table has no storage half at all.
    #[test]
    fn a_cache_table_read_never_touches_the_snapshot_side() {
        let mut case = Case::new(vec![vec![row(1, 100)]], vec![row(5, 500)]);
        case.cache_table = true;
        assert_eq!(case.run(), vec![row(5, 500)]);
    }

    /// The merge itself: both sides ascending, one interleaved result.
    #[test]
    fn the_two_sides_interleave_in_compare_order() {
        let emitted = Case::new(
            vec![vec![row(1, 100), row(4, 400)], vec![row(6, 600)]],
            vec![row(2, 200), row(5, 500), row(7, 700)],
        )
        .run();
        assert_eq!(
            emitted,
            vec![
                row(1, 100),
                row(2, 200),
                row(4, 400),
                row(5, 500),
                row(6, 600),
                row(7, 700)
            ]
        );
    }

    /// `desc` negates the answer (:322/:330), so a descending merge needs both
    /// sides descending and emits them descending.
    #[test]
    fn a_desc_merge_interleaves_the_other_way() {
        let mut case = Case::new(
            vec![vec![row(6, 600), row(4, 400)]],
            vec![row(5, 500), row(3, 300)],
        );
        case.desc = true;
        assert_eq!(
            case.run(),
            vec![row(6, 600), row(5, 500), row(4, 400), row(3, 300)]
        );
    }

    /// `compareExec.compare` :310-332 directly: index column first, handle as
    /// the tiebreak, every answer negated under `desc`.
    #[test]
    fn compare_orders_by_used_index_then_handle_and_negates_when_desc() {
        let ascending = CompareExec {
            collators: vec![Collation::Binary, Collation::Binary],
            used_index: vec![1],
            desc: false,
            need_extra_sorting: false,
            handle_cols: first_column_handle(),
        };
        // Column 1 decides.
        assert_eq!(
            ascending.compare(&row(9, 1), &row(2, 5)).expect("compare"),
            Ordering::Less
        );
        // Column 1 ties, so the handle in column 0 decides.
        assert_eq!(
            ascending.compare(&row(9, 5), &row(2, 5)).expect("compare"),
            Ordering::Greater
        );

        let descending = CompareExec {
            collators: vec![Collation::Binary, Collation::Binary],
            used_index: vec![1],
            desc: true,
            need_extra_sorting: false,
            handle_cols: first_column_handle(),
        };
        assert_eq!(
            descending.compare(&row(9, 1), &row(2, 5)).expect("compare"),
            Ordering::Greater
        );
        // The HANDLE answer is negated too (:330).
        assert_eq!(
            descending.compare(&row(9, 5), &row(2, 5)).expect("compare"),
            Ordering::Less
        );
    }

    /// `open` :101-107 walks the column list BACKWARDS and breaks, so the LAST
    /// `ExtraPhysTblID` column wins.
    #[test]
    fn open_finds_the_last_extra_phys_tbl_id_column() {
        let meta = meta();
        let mut exec = UnionScanExec::new(UnionScanSpec {
            meta: meta.clone(),
            child: Box::new(BatchSource::new(Vec::new())),
            mem_buf_snap: dirty_keys(1, &[]),
            build_added_rows: added_rows(Vec::new()),
            conditions_with_vir_col: Vec::new(),
            columns: vec![
                UnionScanColumn {
                    id: tidb_model::column::EXTRA_PHYS_TBL_ID,
                    name: "_tidb_tid".to_owned(),
                    field_type: long(),
                },
                UnionScanColumn {
                    id: 2,
                    name: "v".to_owned(),
                    field_type: long(),
                },
                UnionScanColumn {
                    id: tidb_model::column::EXTRA_PHYS_TBL_ID,
                    name: "_tidb_tid".to_owned(),
                    field_type: long(),
                },
            ],
            table_record_id: 1,
            virtual_column_index: Vec::new(),
            cache_table: false,
            compare_exec: compare_exec(false),
            ctx: NoColumns,
            stmt: StmtContext::for_query(),
        });
        assert_eq!(exec.phys_tbl_id_idx(), -1, "not set before open");
        exec.open().expect("open");
        assert_eq!(exec.phys_tbl_id_idx(), 2);
    }
}
